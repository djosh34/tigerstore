package wl

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// testOp is an op of testBatch.
type testOp struct {
	kind uint8
	msg  []byte
}

// testBatch is a batch of ops as a node proposes it.
func testBatch(ops ...testOp) []byte {
	b := make([]byte, batchHdr)
	binary.LittleEndian.PutUint32(b[0:], 1)
	binary.LittleEndian.PutUint64(b[4:], 1)
	binary.LittleEndian.PutUint32(b[12:], uint32(len(ops)))
	copy(b[17:], magic)
	for _, o := range ops {
		var h [opHdr]byte
		h[0] = o.kind
		binary.LittleEndian.PutUint32(h[1:], uint32(len(o.msg)))
		b = append(append(b, h[:]...), o.msg...)
	}
	return b
}

// txnOf is a Txn whose success branch holds ops and failure branch fail,
// each a RequestOp's put (2) or Txn (4) as (field, message).
func txnOf(success, fail []testOp) []byte {
	var b []byte
	for _, o := range success {
		b = appendBytesField(b, 2, appendBytesField(nil, int(o.kind), o.msg))
	}
	for _, o := range fail {
		b = appendBytesField(b, 3, appendBytesField(nil, int(o.kind), o.msg))
	}
	return b
}

// A batch's puts are counted as the history its apply may push at most and
// at least (#1038's margin ruling): a put one; a Txn with a compare its
// branch with more and its branch with fewer, a nested Txn's too; a Txn
// with no compare its success branch, which runs for sure; a delete none.
func TestABatchsPutsAreCounted(t *testing.T) {
	put := testOp{2, putOf("/k", "v")}
	compared := func(success, fail []testOp) []byte {
		return append(appendBytesField(nil, 1, appendBytesField(nil, 3, []byte("/k"))), txnOf(success, fail)...)
	}
	nested := compared([]testOp{put, put}, []testOp{put, put, put, put, put})
	for _, c := range []struct {
		name        string
		data        []byte
		most, least int64
	}{
		{"a put", testBatch(testOp{kPut, putOf("/k", "v")}), 1, 1},
		{"a delete", testBatch(testOp{kDel, []byte{0x0a, 1, 'k'}}), 0, 0},
		{"a Txn with a compare", testBatch(testOp{kTxn, compared([]testOp{put, put, put}, []testOp{put})}), 3, 1},
		{"a Txn with no compare, its success branch", testBatch(testOp{kTxn, txnOf([]testOp{put, put, put}, []testOp{put, put, put, put})}), 3, 3},
		{"a nested Txn with compares", testBatch(testOp{kTxn, compared([]testOp{put, {4, nested}}, nil)}), 6, 0},
		{"puts and a Txn with a compare", testBatch(testOp{kPut, putOf("/a", "v")}, testOp{kPut, putOf("/b", "v")}, testOp{kTxn, compared(nil, []testOp{put, put})}), 4, 2},
		{"not a batch", []byte("not a batch at all, longer than a header"), 0, 0},
	} {
		if most, least := batchPutCounts(c.data); most != c.most || least != c.least {
			t.Errorf("%s: %d puts counted at most and %d at least, want %d and %d", c.name, most, least, c.most, c.least)
		}
	}
}

// The history of the entries committed and not yet applied is counted
// from their batches' puts: entries past the commit are not, entries a new
// leader's replace are counted anew, and applied entries leave the count.
func TestTheBacklogCountsTheCommittedPutsNotYetApplied(t *testing.T) {
	n, _, _ := capNode(t, 0)
	entry := func(index uint64, puts int) *pb.Entry {
		var ops []testOp
		for range puts {
			ops = append(ops, testOp{kPut, putOf("/k", "v")})
		}
		return &pb.Entry{Index: new(index), Type: pb.EntryNormal.Enum(), Data: testBatch(ops...)}
	}
	n.noteBacklog([]*pb.Entry{entry(1, 10), entry(2, 10), entry(3, 10), entry(4, 10), entry(5, 10)})
	n.applied, n.commit = 1, 2
	if got := n.backlogPushes(); got != 10 {
		t.Fatalf("entry 2 committed, not applied: %d pushes counted, want 10", got)
	}
	// A new leader replaces entries not yet committed (#1039's Astra
	// review: the test replaced a committed one, which no leader does).
	n.noteBacklog([]*pb.Entry{entry(3, 1), entry(4, 1)})
	n.commit = 4
	if got := n.backlogPushes(); got != 12 {
		t.Fatalf("entries 3 and 4 replaced, of one put each: %d pushes counted, want 12", got)
	}
	n.applied = 4
	if got := n.backlogPushes(); got != 0 {
		t.Fatalf("every committed entry applied: %d pushes counted, want none", got)
	}
}

// A member refuses a write as too many requests once the growth it holds
// for its writes in flight would pass what it may hold: far from its line,
// its share of the room left; near it, its share of the margin. It takes a
// write alone whatever its growth, and one that grows nothing.
func TestAWritePastTheShareInFlightIsTooManyRequests(t *testing.T) {
	n, _, _ := capNode(t, 64<<20)
	share := n.tablesShare()
	// A voter a ConfChange added, its budget not announced: the share
	// alone (#1039's ruling on Opus's check).
	n.members = []member{{id: n.id}}
	if got := n.inFlightAllowance(); got != share {
		t.Fatalf("with an added voter's budget unannounced, %d may be in flight, want the share %d", got, share)
	}
	// One of the bootstrap conf state: the room below the line of the
	// least budget its start was checked for (#1039's bench).
	n.members[0].seed = true
	least, ok := n.seedLine()
	if !ok || least >= n.tablesLine() || least <= n.st.tableBytes()+share {
		t.Fatalf("the setup's bootstrap line %d (%v) is not between the tables %d and the line %d", least, ok, n.st.tableBytes(), n.tablesLine())
	}
	if got, want := n.inFlightAllowance(), least-n.st.tableBytes(); got != want {
		t.Fatalf("with a bootstrap voter's budget unannounced, %d may be in flight, want the room below its least line %d", got, want)
	}
	n.members[0].seed = false
	n.members[0].budget = n.st.budget
	room := n.tablesLine() - n.st.tableBytes()
	if got := n.inFlightAllowance(); got != room || room <= share {
		t.Fatalf("far from the line (%d bytes of room, a share of %d), %d may be in flight, want the room", room, share, got)
	}
	if n.tooManyInFlight(capHold{bytes: 10 * room}) {
		t.Fatal("a write alone, with nothing held, was refused")
	}
	n.holdCap(capHold{bytes: room - 10}) // the open batch's
	if !n.tooManyInFlight(capHold{bytes: 20}) {
		t.Fatalf("a write past the room with %d bytes in flight was taken", n.heldInFlight())
	}
	if n.tooManyInFlight(capHold{bytes: 10}) || n.tooManyInFlight(capHold{bytes: 0}) {
		t.Fatal("a write within the room, or growing nothing, was refused")
	}
	// Near the line, the share.
	n.linePinned = n.st.tableBytes() + share/2
	if got := n.inFlightAllowance(); got != share {
		t.Fatalf("near the line, %d may be in flight, want the share %d", got, share)
	}
	if !n.tooManyInFlight(capHold{bytes: share}) {
		t.Fatal("near the line, a write past the share was taken")
	}
}

// A member refuses writes as too many requests once its commit runs more
// than maxApplyGap entries ahead of its applied index, as etcd does, or
// once its committed entries not yet applied push history past its share.
func TestAnApplyLagRefusesWrites(t *testing.T) {
	n, _, _ := capNode(t, 0)
	n.applied, n.commit = 100, 100+maxApplyGap
	if n.applyLags() {
		t.Fatalf("a gap of %d entries refused writes", maxApplyGap)
	}
	n.commit++
	if !n.applyLags() {
		t.Fatalf("a gap of %d entries took writes", maxApplyGap+1)
	}
	n.applied, n.commit = 0, 1
	puts := int(n.inFlightAllowance()/histEntSize) + 1
	var ops []testOp
	for range puts {
		ops = append(ops, testOp{kPut, putOf("/k", "v")})
	}
	n.noteBacklog([]*pb.Entry{{Index: new(uint64(1)), Type: pb.EntryNormal.Enum(), Data: testBatch(ops...)}})
	if !n.applyLags() {
		t.Fatalf("one entry of %d puts committed and not applied took writes", puts)
	}
}

// A refusal as too many requests clears once the batches it waits on time
// out, whether they apply or not (#1039's ci): a batch whose hold fills the
// share is proposed and times out without applying. Its hold stays for the
// key cap, but the share takes the next write. Counted in the share, the
// hold refused every write after it, and with them the later batch whose
// apply would have let it go.
func TestARefusalInFlightClearsOnceItsBatchesTimeOut(t *testing.T) {
	n, _, _ := capNode(t, 0)
	n.now = time.Now()
	share := n.inFlightAllowance()
	n.holdCap(capHold{bytes: share})
	n.proposeCap(7)
	n.proposed = append(n.proposed, proposal{seq: 7, at: n.now})
	if !n.tooManyInFlight(capHold{bytes: histEntSize}) {
		t.Fatal("a write past the share held by a batch in flight was taken")
	}
	n.now = n.now.Add(requestTimeout)
	n.expireProposals()
	if n.capHeld != share {
		t.Fatalf("the timed-out batch's hold is %d bytes, want %d kept for the key cap", n.capHeld, share)
	}
	if n.tooManyInFlight(capHold{bytes: histEntSize}) {
		t.Fatal("a write was refused for a batch that timed out")
	}
}

// What the members may hold in flight together stays within the room left
// or v shares of the margin, whichever is more, and v shares fit the
// margin (#1038's ruling on the margin, the scaling #1039's bench asked
// for): for clusters of 1 to 7 voters, and rooms from past the line to
// far from it, v times a member's allowance is at most max(room, v·share),
// and v·share at most tablesMargin.
func TestTheMembersInFlightStayWithinTheRoomOrTheMargin(t *testing.T) {
	n, _, _ := capNode(t, 0)
	tables := n.st.tableBytes()
	for v := 1; v <= 7; v++ {
		n.members = make([]member, v)
		for i := range n.members {
			// Announced budgets whose line is past every room the test
			// pins, so that the pinned line is the one admitted against.
			n.members[i].budget = 64 << 30
		}
		share := n.tablesShare()
		if int64(v)*share > tablesMargin {
			t.Fatalf("%d voters: %d shares of %d bytes pass tablesMargin %d", v, v, share, int64(tablesMargin))
		}
		for _, room := range []int64{-1 << 20, 0, share / 2, share, int64(v) * share, 4 << 20, 64 << 20, 1 << 30} {
			n.linePinned = tables + room
			if room+tables <= 0 {
				continue
			}
			all := int64(v) * n.inFlightAllowance()
			if limit := max(room, int64(v)*share); all > limit {
				t.Errorf("%d voters, %d bytes of room: together they may hold %d bytes, past max(room, v·share) = %d", v, room, all, limit)
			}
		}
	}
}

// A learner added with a smaller budget it has not announced yet holds
// the voters to their share (#1039's review, and the ruling on Opus's
// check): it applies every write they admit, its start was checked for no
// learner, and with the room taken from their own line they ran past its
// unknown one, 7.6 MiB at 137 MiB. With its budget announced, they scale
// again, against its line.
func TestALearnerWithItsBudgetUnannouncedHoldsTheVotersToTheShare(t *testing.T) {
	n, _, _ := capNode(t, 64<<20)
	n.members = []member{{id: n.id, budget: n.st.budget, seed: true}, {id: 2, budget: n.st.budget, seed: true}, {id: 3, learner: true}}
	share := n.tablesShare() // of the two voters
	if got := n.inFlightAllowance(); got != share {
		t.Fatalf("with a learner's budget unannounced, %d may be in flight, want the share %d", got, share)
	}
	n.members[2].budget = n.st.budget
	if got, want := n.inFlightAllowance(), (n.tablesLine()-n.st.tableBytes())/2; got != want || want <= share {
		t.Fatalf("with every budget announced, %d may be in flight, want the room's share %d, past the share %d", got, want, share)
	}
}

// While the NOSPACE alarm is up, a write the share or the apply lag holds
// back is answered with the alarm's NOSPACE, not too many requests, at
// each of the four places they refuse (refuseBusy; #1039's review): the
// lag and the share, for a Txn and for a put. Answered as busy, a client
// learned NOSPACE only as a share of doomed writes went through: 615 of
// 4,096 clients waited past 30 s. Without the alarm, each is refused as
// too many requests, which its own counter counts.
func TestTheAlarmAnswersBeforeTheShareAndTheLag(t *testing.T) {
	txn := txnOf([]testOp{{2, putOf("/k", "v")}}, nil)
	for _, c := range []struct {
		name string
		kind uint8
		msg  []byte
		lag  bool // the apply lag, else the share
	}{
		{"a Txn the apply lag holds back", kTxn, txn, true},
		{"a Txn the share holds back", kTxn, txn, false},
		{"a put the apply lag holds back", kPut, putOf("/k", "v"), true},
		{"a put the share holds back", kPut, putOf("/k", "v"), false},
	} {
		for _, alarmed := range []bool{false, true} {
			n, cl, l := capNode(t, 64<<20)
			putValue(t, n.st, l, "/k", "v")
			if c.lag {
				n.commit = n.applied + maxApplyGap + 1
			} else {
				n.holdCap(capHold{bytes: n.inFlightAllowance()}) // the open batch's
			}
			if alarmed {
				n.alarms = []alarm{{member: n.id, typ: alarmNoSpace}}
				n.alarmsChanged()
			}
			busy := &n.stats.shareRefusals
			if c.lag {
				busy = &n.stats.lagRefusals
			}
			before, ops, refused := *busy, n.batchOps, n.gs.calls[c.kind].handled[codeResourceExhausted]
			s := cl.newStream(1, c.kind)
			if err := n.request(cl, s, c.msg); err != nil {
				t.Fatal(err)
			}
			if n.batchOps != ops || n.gs.calls[c.kind].handled[codeResourceExhausted] != refused+1 {
				t.Fatalf("%s, alarm %v: not refused as ResourceExhausted", c.name, alarmed)
			}
			switch counted := *busy - before; {
			case alarmed && counted != 0:
				t.Errorf("%s, with the NOSPACE alarm up: answered too many requests, want the alarm's NOSPACE", c.name)
			case !alarmed && counted != 1:
				t.Errorf("%s, with no alarm: not answered too many requests", c.name)
			}
		}
	}
}

// A voter's pushes in flight count against its share even where its own
// freed history slots take them at no bytes: other voters' writes take the
// same slots, and three voters at the line with 3 MiB of freed history
// could each admit 3 MiB of updates, 6 MiB past the tables together, past
// the 4 MiB margin (#1039's Astra review).
func TestPushesInFlightCountAgainstTheShareWithSlotsFree(t *testing.T) {
	n, _, _ := capNode(t, 64<<20)
	n.linePinned = n.st.tableBytes() // at the line: the share alone
	share := n.tablesShare()
	n.holdCap(capHold{pushes: share / histEntSize})
	if !n.tooManyInFlight(capHold{pushes: 1}) {
		t.Fatalf("with %d pushes in flight, %d bytes of history at no bytes each, an update past the share %d was taken", share/histEntSize, share, share)
	}
}

// aheadNode is a node whose next update, with no backlog, takes its
// tables to their line and no further: one more push passes it.
func aheadNode(t *testing.T) *node {
	t.Helper()
	n, _, l := capNode(t, 0)
	st := n.st
	n.id, n.applied, n.commit = 1, 1, 1
	putValue(t, st, l, "/k", "v")
	n.linePinned = st.tablesAfter(0, 1, 0)
	if st.tablesAfter(0, 2, 0) <= n.linePinned {
		t.Fatalf("the setup's updates grow nothing: %d and %d bytes", st.tablesAfter(0, 1, 0), st.tablesAfter(0, 2, 0))
	}
	return n
}

// The ops of aheadNode's backlog: a Txn whose compare may fail, with an
// update on success and nothing on failure, and an update for sure.
var (
	maybePut = testOp{kTxn, append(appendBytesField(nil, 1, appendBytesField(nil, 3, []byte("/k"))), txnOf([]testOp{{2, putOf("/k", "w")}}, nil)...)}
	surePut  = testOp{kPut, putOf("/k", "w")}
)

// noteAt notes entries from index on, one batch of an op each, as the
// node's log appended them.
func noteAt(n *node, index uint64, ops ...testOp) {
	var ents []*pb.Entry
	for i, o := range ops {
		ents = append(ents, &pb.Entry{Index: new(index + uint64(i)), Type: pb.EntryNormal.Enum(), Data: testBatch(o)})
	}
	n.noteBacklog(ents)
}

// askedAlarm returns the last alarm request n put in its open batch, and
// empties the batch: what it asked the log for.
func askedAlarm(n *node) ([]byte, alarmReq, bool) {
	var last []byte
	for p := batchHdr; n.batch != nil && p+opHdr <= len(n.batch); {
		l := int(binary.LittleEndian.Uint32(n.batch[p+1:]))
		if n.batch[p] == kAlarm {
			last = n.batch[p+opHdr : p+opHdr+l]
		}
		p += opHdr + l
	}
	n.batch, n.batchOps, n.batchOwn, n.batchFlags = nil, 0, n.batchOwn[:0], n.batchFlags[:0]
	if last == nil {
		return nil, alarmReq{}, false
	}
	r, _ := parseAlarm(last)
	return slices.Clone(last), r, true
}

// applyAt applies the alarm request req as the entry at index, and the
// node's applied index moves there.
func applyAt(t *testing.T, n *node, req []byte, index uint64) {
	t.Helper()
	n.applied = index - 1
	n.commit = max(n.commit, index)
	if err := n.applyAlarm(req, index, nil, nil); err != nil {
		t.Fatal(err)
	}
	n.applied = index
}

// A committed Txn whose compare may fail raises the alarm ahead: the
// alarm counts the backlog's branch with more, and its entry is marked as
// raised ahead. Once its compare failed and the alarm's entry applied,
// the next update fits, and the node that raised it disarms it by itself
// (#1039's ruling). Counted at its branch with more and held until a
// disarm, such an alarm refused writes for room the next update still
// fits (#1039's Astra review); counted at its branch with fewer, a
// lagging member let compare-and-swaps 69 MB past its line (#1039's Opus
// re-check).
func TestAFalseComparesAlarmRaisedAheadClearsItself(t *testing.T) {
	n := aheadNode(t)
	n.commit = 2
	noteAt(n, 2, maybePut)
	n.checkTables()
	req, r, ok := askedAlarm(n)
	if !ok || r.action != alarmActivate || r.member != n.id || r.ahead != n.id {
		t.Fatalf("a committed Txn whose compare may fail, with the next update past the line at its branch with more, asked for %+v (asked %v), want its NOSPACE raised ahead", r, ok)
	}
	// Entry 2 applies, its compare fails and pushes nothing; the alarm's
	// entry is 3.
	applyAt(t, n, req, 3)
	if !n.noSpaceRaised() {
		t.Fatal("the alarm raised ahead did not rise")
	}
	n.checkTables()
	req, r, ok = askedAlarm(n)
	if !ok || r.action != alarmDeactivate || r.member != n.id || r.typ != alarmNoSpace {
		t.Fatalf("once the false compare and the alarm's entry applied, with the next update fitting, the node asked for %+v (asked %v), want its own disarm", r, ok)
	}
	applyAt(t, n, req, 4)
	n.checkTables()
	if _, r, ok := askedAlarm(n); n.noSpaceRaised() || ok {
		t.Fatalf("after its disarm, the alarm is up %v, and the node asked for %+v", n.noSpaceRaised(), r)
	}
}

// A certain alarm, raised on the history the backlog pushes for sure,
// does not clear itself: it holds until a disarm, as etcd's, though the
// next update fits once its entry applied, as after a compaction's trim
// (#1039's ruling). Nor does one raised ahead that the sure count then
// passed, and the node made certain.
func TestACertainAlarmDoesNotClearItself(t *testing.T) {
	n := aheadNode(t)
	n.commit = 2
	noteAt(n, 2, surePut)
	n.checkTables()
	req, r, ok := askedAlarm(n)
	if !ok || r.action != alarmActivate || r.ahead != 0 {
		t.Fatalf("a committed put with the next update past the line asked for %+v (asked %v), want a certain NOSPACE", r, ok)
	}
	// The test's store is left as it is: the put's entry 2 applies to no
	// tables, which the next update fits, as after a compaction's trim.
	applyAt(t, n, req, 3)
	n.checkTables()
	if _, r, ok := askedAlarm(n); ok || !n.noSpaceRaised() {
		t.Fatalf("a certain alarm, the next update fitting after its entry, is up %v, and the node asked for %+v", n.noSpaceRaised(), r)
	}

	n = aheadNode(t)
	n.commit = 2
	noteAt(n, 2, maybePut)
	n.checkTables()
	req, r, ok = askedAlarm(n)
	if !ok || r.ahead != n.id {
		t.Fatalf("a Txn whose compare may fail asked for %+v (asked %v), want its NOSPACE raised ahead", r, ok)
	}
	// A put for sure is committed past the alarm's entry: the sure count
	// passes the line once that entry applied.
	noteAt(n, 3, testOp{kAlarm, req}, surePut)
	n.commit = 4
	applyAt(t, n, req, 3)
	n.checkTables()
	req, r, ok = askedAlarm(n)
	if !ok || r.action != alarmActivate || r.ahead != 0 {
		t.Fatalf("an alarm raised ahead with the sure count past the line asked for %+v (asked %v), want it made certain", r, ok)
	}
	applyAt(t, n, req, 5)
	n.commit = 5
	n.checkTables()
	if _, r, ok := askedAlarm(n); ok || !n.noSpaceRaised() {
		t.Fatalf("an alarm made certain, the next update fitting, is up %v, and the node asked for %+v", n.noSpaceRaised(), r)
	}
}

// An alarm raised ahead does not flap: once its entry applied, it stays
// raised while the backlog past it still takes the next update past the
// line at its branch with more, though not for sure. Disarmed on the
// sure count, its disarm would be raised again straight away on the same
// backlog (#1039's ruling). It clears once that backlog applied with
// nothing pushed.
func TestAnAlarmRaisedAheadDoesNotFlap(t *testing.T) {
	n := aheadNode(t)
	n.commit = 2
	noteAt(n, 2, maybePut)
	n.checkTables()
	req, r, ok := askedAlarm(n)
	if !ok || r.ahead != n.id {
		t.Fatalf("a Txn whose compare may fail asked for %+v (asked %v), want its NOSPACE raised ahead", r, ok)
	}
	noteAt(n, 3, testOp{kAlarm, req}, maybePut)
	n.commit = 4
	applyAt(t, n, req, 3)
	n.checkTables()
	if _, r, ok := askedAlarm(n); ok || !n.noSpaceRaised() {
		t.Fatalf("with a Txn whose compare may fail committed past its entry, the alarm raised ahead is up %v, and the node asked for %+v", n.noSpaceRaised(), r)
	}
	n.applied = 4
	n.checkTables()
	if _, r, ok := askedAlarm(n); !ok || r.action != alarmDeactivate {
		t.Fatalf("once the backlog past its entry applied with nothing pushed, the node asked for %+v (asked %v), want its own disarm", r, ok)
	}
}

// raisedAhead is aheadNode with its NOSPACE alarm raised ahead on a Txn
// whose compare may fail, the alarm's entry applied at 3.
func raisedAhead(t *testing.T) *node {
	t.Helper()
	n := aheadNode(t)
	n.commit = 2
	noteAt(n, 2, maybePut)
	n.checkTables()
	req, r, ok := askedAlarm(n)
	if !ok || r.ahead != n.id {
		t.Fatalf("a Txn whose compare may fail asked for %+v (asked %v), want its NOSPACE raised ahead", r, ok)
	}
	applyAt(t, n, req, 3)
	return n
}

// Another cause that raises NOSPACE while the alarm is up, raised ahead,
// makes it certain: a member has one NOSPACE alarm, and its quota, full
// arenas, a short log ring or a checkpoint dropped for room found it up
// and left it to the tables' self-disarm, which cleared it though the
// quota still needed it (#1039's Opus check). So does a member that
// holds the mark of another member's raising.
func TestAnotherNoSpaceCauseMakesAnAlarmRaisedAheadCertain(t *testing.T) {
	n := raisedAhead(t)
	n.applied = 4 // the quota's refusal comes after the alarm's entry
	n.raiseNoSpace()
	req, r, ok := askedAlarm(n)
	if !ok || r.action != alarmActivate || r.ahead != 0 {
		t.Fatalf("the quota's raise onto an alarm raised ahead asked for %+v (asked %v), want it made certain", r, ok)
	}
	n.checkTables()
	if _, r, ok := askedAlarm(n); ok {
		t.Fatalf("with the alarm being made certain for the quota, the check asked for %+v", r)
	}
	applyAt(t, n, req, 5)
	n.checkTables()
	if _, r, ok := askedAlarm(n); ok || !n.noSpaceRaised() || len(n.ahead) != 0 {
		t.Fatalf("once made certain for the quota, the alarm is up %v, marks %v, and the node asked for %+v", n.noSpaceRaised(), n.ahead, r)
	}

	// Member 2 raised member 1's alarm ahead: member 1 holds the mark
	// too, and its quota makes the alarm certain.
	n = aheadNode(t)
	var req2 []byte
	req2 = appendVarintField(req2, 1, alarmActivate)
	req2 = appendVarintField(req2, 2, n.id)
	req2 = appendVarintField(req2, 3, alarmNoSpace)
	req2 = appendVarintField(req2, 4, 2)
	applyAt(t, n, req2, 2)
	n.raiseNoSpace()
	if _, r, ok := askedAlarm(n); !ok || r.action != alarmActivate || r.ahead != 0 {
		t.Fatalf("the quota's raise onto an alarm another member raised ahead asked for %+v (asked %v), want it made certain", r, ok)
	}
}

// An activate of another source onto an alarm raised ahead, an
// operator's or another member's certain one, makes it certain: no
// self-disarm follows it (#1039's Opus check).
func TestAnActivateOntoAnAlarmRaisedAheadMakesItCertain(t *testing.T) {
	n := raisedAhead(t)
	var op []byte
	op = appendVarintField(op, 1, alarmActivate)
	op = appendVarintField(op, 2, n.id)
	op = appendVarintField(op, 3, alarmNoSpace)
	applyAt(t, n, op, 4)
	n.checkTables()
	if _, r, ok := askedAlarm(n); ok || !n.noSpaceRaised() || len(n.ahead) != 0 {
		t.Fatalf("after an operator's activate, the alarm is up %v, marks %v, and the node asked for %+v", n.noSpaceRaised(), n.ahead, r)
	}
}

// An alarm raised ahead that its raiser asked to make certain is not
// disarmed while that ask is on its way, though the next update fits by
// then (#1039's Opus check).
func TestAnAlarmBeingMadeCertainIsNotDisarmed(t *testing.T) {
	n := aheadNode(t)
	n.commit = 2
	noteAt(n, 2, maybePut)
	n.checkTables()
	req, _, _ := askedAlarm(n)
	noteAt(n, 3, testOp{kAlarm, req}, surePut)
	n.commit = 4
	applyAt(t, n, req, 3)
	n.checkTables()
	if _, r, ok := askedAlarm(n); !ok || r.action != alarmActivate || r.ahead != 0 {
		t.Fatalf("with the sure count past the line, the node asked for %+v (asked %v), want the alarm made certain", r, ok)
	}
	// Entry 4 applies, pushing nothing in the test's store: the next
	// update fits before the certain ask applies.
	n.applied = 4
	n.checkTables()
	if _, r, ok := askedAlarm(n); ok {
		t.Fatalf("with the certain ask on its way, the node asked for %+v", r)
	}
}

// A voter that joined, its budget not announced, holds the others to the
// share: the most they may hold in flight together keeps the tables within
// tablesMargin of its own line. Its start was checked for one follower
// fewer than the bootstrap's members, with no learner
// (startFollowers(3, true)), and two adds at once lower still; counted at
// the bootstrap's floor, the others could take the tables 9,287,415 bytes
// past its alarm's line (#1039's Opus check).
func TestAJoinedVotersUnannouncedBudgetHoldsTheOthersWithinItsLine(t *testing.T) {
	n, _, _ := capNode(t, 64<<20)
	n.members = []member{{id: n.id, budget: n.st.budget}, {id: 2, budget: n.st.budget}, {id: 3}}
	joiner := alarmLineOf(leastBudget(startFollowers(3, true)), n.lineFollowers())
	tables := n.st.tablesAfter(0, n.backlogPushes(), 0)
	if tables >= joiner {
		t.Fatalf("the setup's tables %d are past the joiner's line %d", tables, joiner)
	}
	if worst := tables + int64(n.voters())*n.inFlightAllowance(); worst > joiner+tablesMargin {
		t.Fatalf("with a joined voter's budget unannounced, the voters may hold %d bytes in flight each, taking the tables to %d, %+d past its line %d, past tablesMargin %d",
			n.inFlightAllowance(), worst, worst-joiner, joiner, int64(tablesMargin))
	} else {
		t.Logf("the voters may hold %d bytes in flight each, taking the tables to %d, %+d past the joiner's line %d", n.inFlightAllowance(), worst, worst-joiner, joiner)
	}
}

// A member of the bootstrap conf state is marked as one as its ConfChange
// of no origin applies, raft.Bootstrap's; one a client's ConfChange adds is
// not. A checkpoint keeps the mark, and a member's announcement cannot set
// it.
func TestABootstrapMemberIsMarkedAndAnAddedOneIsNot(t *testing.T) {
	n := gateNode(t)
	n.rn = newTestRawNode(t)
	st, _ := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st // the add's budget check reads it
	add := func(id, origin uint64, index uint64) {
		t.Helper()
		m := member{id: id, peerURLs: []string{fmt.Sprintf("https://127.0.0.1:%d", 1000+id)}}
		cc := &pb.ConfChange{Type: pb.ConfChangeAddNode.Enum(), NodeId: new(id), Context: ccContext(origin, 1, &m)}
		if err := n.applyConfChange(cc, index); err != nil {
			t.Fatal(err)
		}
	}
	add(4, 0, 11)
	add(5, 2, 12)
	seedOf := func(ms []member, id uint64) bool {
		for _, m := range ms {
			if m.id == id {
				return m.seed
			}
		}
		t.Fatalf("no member %d", id)
		return false
	}
	if !seedOf(n.members, 4) || seedOf(n.members, 5) {
		t.Fatalf("member 4, of no origin, marked %v; member 5, a client's add, marked %v; want true and false", seedOf(n.members, 4), seedOf(n.members, 5))
	}
	b := n.encodeMembers(nil)
	cm, err := (&ckptReader{r: bufio.NewReader(bytes.NewReader(b))}).readMembers()
	if err != nil {
		t.Fatal(err)
	}
	if !seedOf(cm.members, 4) || seedOf(cm.members, 5) {
		t.Fatalf("read back from a checkpoint: member 4 marked %v, member 5 %v", seedOf(cm.members, 4), seedOf(cm.members, 5))
	}
	a := appendAnnouncement(&member{id: 5, format: baseFormat, run: 2}, n.formatEpoch)
	a = appendVarintField(a, fieldSeed, 1)
	if err := n.applyMemberAttrs(a, 13); err != nil {
		t.Fatal(err)
	}
	if seedOf(n.members, 5) {
		t.Fatal("member 5's announcement marked it as of the bootstrap")
	}
}

// A start counts the backlog of the entries its log holds past its applied
// index: entries durable before the restart, which the leader may commit
// without sending again. Counted only as they were appended, a restart
// left them out until they applied (#1039's Astra review).
func TestAStartCountsTheBacklogItsLogHolds(t *testing.T) {
	n, _, _ := capNode(t, 0)
	n.storage = newLogStorage(nil)
	var ents []*pb.Entry
	var offs []int64
	for i := uint64(1); i <= 4; i++ {
		ents = append(ents, &pb.Entry{Index: new(i), Term: new(uint64(1)), Type: pb.EntryNormal.Enum(), Data: testBatch(testOp{kPut, putOf("/k", "v")}, testOp{kPut, putOf("/k", "w")})})
		offs = append(offs, int64(i)*100)
	}
	if err := n.storage.append(ents, offs); err != nil {
		t.Fatal(err)
	}
	n.applied, n.commit = 1, 3
	if err := n.seedBacklog(); err != nil {
		t.Fatal(err)
	}
	if got := n.backlogPushes(); got != 4 {
		t.Fatalf("after a start, entries 2 and 3 committed and not applied count %d pushes, want 4", got)
	}
}

// The apply lag holds back writes, not a Txn of reads alone, which etcd
// serves on its read-only path whatever the lag (#1039's Astra review).
func TestAnApplyLagRefusesNoTxnOfReads(t *testing.T) {
	n, _, _ := capNode(t, 0)
	n.applied, n.commit = 100, 101+maxApplyGap
	reads := txnOf([]testOp{{1, appendBytesField(nil, 1, []byte("/k"))}}, nil)
	writes := txnOf([]testOp{{2, putOf("/k", "v")}}, nil)
	if n.lagRefuses(kTxn, reads) {
		t.Fatal("a Txn of reads alone was refused for the apply lag")
	}
	if !n.lagRefuses(kTxn, writes) || !n.lagRefuses(kPut, putOf("/k", "v")) {
		t.Fatal("a write was taken past the apply lag")
	}
}
