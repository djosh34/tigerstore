package wl

import (
	"encoding/binary"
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
	// A voter with no budget announced: the share alone.
	n.members = []member{{id: n.id}}
	if got := n.inFlightAllowance(); got != share {
		t.Fatalf("with a voter's budget unannounced, %d may be in flight, want the share %d", got, share)
	}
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
// the voters to their share (#1039's review): it applies every write they
// admit, and with the room taken from their own line they ran past its
// unknown one, 7.6 MiB at 137 MiB. With its budget announced, they scale
// again, against its line.
func TestALearnerWithItsBudgetUnannouncedHoldsTheVotersToTheShare(t *testing.T) {
	n, _, _ := capNode(t, 64<<20)
	n.members = []member{{id: n.id, budget: n.st.budget}, {id: 2, budget: n.st.budget}, {id: 3, learner: true}}
	share := n.tablesShare() // of the two voters
	if got := n.inFlightAllowance(); got != share {
		t.Fatalf("with a learner's budget unannounced, %d may be in flight, want the share %d", got, share)
	}
	n.members[2].budget = n.st.budget
	if got := n.inFlightAllowance(); got <= share {
		t.Fatalf("with every budget announced, %d may be in flight, want the room's share, past the share %d", got, share)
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
	n.members = []member{{id: n.id}} // the share alone
	share := n.tablesShare()
	n.holdCap(capHold{pushes: share / histEntSize})
	if !n.tooManyInFlight(capHold{pushes: 1}) {
		t.Fatalf("with %d pushes in flight, %d bytes of history at no bytes each, an update past the share %d was taken", share/histEntSize, share, share)
	}
}

// The alarm counts ahead only the history the backlog pushes for sure: of a
// Txn with a compare, its branch with fewer puts, not its branch with
// more, which only holds writes back (applyLags); of a Txn with none, its
// success branch, which runs for sure. A Txn whose compare fails pushes
// nothing, and counted at its success branch it raised the alarm, which
// holds until a disarm, for room the next update still fits (#1039's
// Astra review).
func TestTheAlarmCountsOnlyTheBacklogsSurePushes(t *testing.T) {
	n, _, l := capNode(t, 0)
	st := n.st
	n.id, n.applied, n.commit = 1, 1, 2
	putValue(t, st, l, "/k", "v")
	n.linePinned = st.tablesAfter(0, 1, 0)
	if st.tablesAfter(0, 2, 0) <= n.linePinned {
		t.Fatalf("the setup's updates grow nothing: %d and %d bytes", st.tablesAfter(0, 1, 0), st.tablesAfter(0, 2, 0))
	}
	put := testOp{2, putOf("/k", "w")}
	compared := append(appendBytesField(nil, 1, appendBytesField(nil, 3, []byte("/k"))), txnOf([]testOp{put}, nil)...)
	n.noteBacklog([]*pb.Entry{{Index: new(uint64(2)), Type: pb.EntryNormal.Enum(), Data: testBatch(testOp{kTxn, compared})}})
	n.checkTables()
	if n.noSpaceAsked != 0 {
		t.Fatal("a committed Txn with a compare that may fail, pushing nothing, and the next update, which fits, raised the alarm")
	}
	for _, sure := range []testOp{{kTxn, txnOf([]testOp{put}, nil)}, {kPut, putOf("/k", "w")}} {
		n.noSpaceAsked = 0
		n.noteBacklog([]*pb.Entry{{Index: new(uint64(2)), Type: pb.EntryNormal.Enum(), Data: testBatch(sure)}})
		n.checkTables()
		if n.noSpaceAsked != n.applied {
			t.Fatalf("a committed write of kind %d that pushes for sure, a Txn with no compare or a put, and the next update past the line raised no alarm", sure.kind)
		}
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
