package wl

import (
	"encoding/binary"
	"sync/atomic"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Writes in flight and the tables' line (#1034, #1038's ruling on the
// margin). The alarm's line (alarmLineOf), tablesMargin below the
// tables' line (tablesLineOf), holds this node's own admissions exactly
// (tablesFull), but
// the history of writes other members admitted at once, and of entries
// committed and not yet applied here, lands past it: with a slow quorum,
// some 3.4 MiB with every budget announced, and 12.55 MiB where a
// member's own alarm alone stops the writes, past the 4 MiB margin. So:
//   - Each member refuses a write as etcd refuses too many requests once
//     the growth it holds for its own writes admitted and not yet applied
//     (capHeld) would pass its share of the margin (tablesShare). A write
//     alone is always taken: it is only delayed, never refused for good.
//   - It refuses writes so too once its commit index runs more than
//     maxApplyGap entries ahead of its applied one, as etcd v3.7.2 does,
//     and once the history the committed entries it has not applied push
//     (backlogHistory) passes its share: an entry is a batch of writes,
//     and 5,000 of them can push tens of MiB.
//   - Its own check (checkTables) counts that backlog's history ahead, so
//     a member that lags in applying raises its alarm as the crossing is
//     committed, not once it applies it: the alarm's entry then lands
//     past only the writes in flight, which the others' shares hold.
// With v voters, near the line the others hold at most (v-1) shares and
// the backlog one more: v shares of tablesMargin/(v+1), within the margin.
// Far from it a member may hold its share of the room left instead
// (inFlightAllowance), so that bulk loads go on.

// maxApplyGap is etcd v3.7.2's maxGapBetweenApplyAndCommitIndex: how
// many entries a node's commit index may run ahead of its applied one
// before it refuses writes as too many requests.
const maxApplyGap = 5000

// tablesShare is the growth of the tables a member's writes in flight, and
// the history of its committed entries not yet applied, may each hold:
// tablesMargin over the voters and one more.
func (n *node) tablesShare() int64 {
	if n.sharePinned > 0 {
		return n.sharePinned
	}
	return tablesMargin / int64(max(n.voters(), 1)+1)
}

// tooManyInFlight reports whether a write growing the tables by grow is
// refused as too many requests: the growth this node holds for its writes
// in flight (heldInFlight), with grow, would pass what it may hold
// (inFlightAllowance). With nothing in flight, a write is taken whatever
// its growth.
func (n *node) tooManyInFlight(h capHold) bool {
	grow := inFlightBytes(h)
	if n.tablesLine() == 0 || grow <= 0 {
		return false
	}
	held := n.heldInFlight()
	return held > 0 && held+grow > n.inFlightAllowance()
}

// inFlightAllowance is the growth this node's writes in flight may hold:
// its share of the margin, or, far from the line it admits against, its
// share of the room left there, the line less the tables with the history
// committed and not yet applied, whichever is more. Far from the line
// the members together hold at most the room; near it, v shares of the
// margin. The share alone, 1 MiB with three voters, refused the k8s
// bench's bulk load as too many requests (#1039's quick bench).
//
// A member whose budget is not announced, at a start until the
// announcements commit, is counted by how it entered the membership
// (#1039's rulings on the bench and on Opus's check):
//   - A member of the bootstrap conf state (member.seed), a restored
//     cluster's too, at the line of the least budget its own start was
//     checked for, leastBudget(startFollowers(seeds, false))
//     (Config.check): its line is no lower. Held to the share alone, 1 MiB
//     with three voters, a bulk load at a cold start was refused as too
//     many requests until every budget was announced: each new key of
//     Kubernetes' shape holds some 1 KiB with its directories (#1039's
//     bench, run 46857860272).
//   - A member a ConfChange added, a joiner catching up: the share alone.
//     Its own start was checked for its cluster then, with no learner,
//     and two adds at once, or a budget smaller than the others' that an
//     add let through (budgetKeeps), go lower still: no floor the others
//     can see bounds its line, and the least line of all members (c00da70d)
//     let the others take the tables 9,287,415 bytes past a joiner's
//     alarm's line (#1039's Opus check). Its line no one knows is not the
//     line the room is left below: with the room the others held in
//     flight past it, 7.6 MiB at 137 MiB (#1039's slow quorum).
func (n *node) inFlightAllowance() int64 {
	share := n.tablesShare()
	line, _ := n.admitLine()
	if !n.everyBudgetKnown() {
		least, ok := n.seedLine()
		if !ok {
			return share
		}
		if line == 0 || least < line {
			line = least
		}
	}
	room := line - n.st.tablesAfter(0, n.backlogPushes(), 0)
	return max(share, room/int64(max(n.voters(), 1)))
}

// seedLine is the line a member whose budget is not announced is counted
// at, while every such member is of the bootstrap conf state: the alarm's
// line at the least budget the bootstrap's members were checked for, of
// those still members (a member removed since lowers it). It is not ok
// while one a ConfChange added has no budget announced, or no member is
// known. The line is kept for the counts it was found for: leastBudget
// tries each MiB up, too slow for every admission. A member started by a
// build before #958, whose leastBudget took the first MiB that kept, may
// run on less than this least: with 95 followers, the one count that
// changed, on 3052 to 3084 MiB against 3085 MiB, whose line is 326,263,592
// bytes. On 3052 to 3061 MiB, which keep, its line is lower by up to
// 3,599,345 bytes; on 3072 to 3084 MiB, which do not keep (#786), by up
// to 5,525,568; 3062 to 3071 MiB are higher (#958's review, Astra 1, and
// its re-check).
func (n *node) seedLine() (int64, bool) {
	seeds := 0
	for i := range n.members {
		m := &n.members[i]
		if m.seed {
			seeds++
		} else if m.budget <= 0 {
			return 0, false
		}
	}
	if seeds == 0 {
		return 0, false
	}
	key := [2]int{seeds, n.lineFollowers()}
	if n.seedLineOf != key {
		n.seedLineOf, n.seedLineAt = key, alarmLineOf(leastBudget(startFollowers(seeds, false)), key[1])
	}
	return n.seedLineAt, true
}

// everyBudgetKnown reports whether every member announced its budget,
// learners too: a learner applies every write the voters admit, so one
// added with a smaller budget not yet announced must hold them to the
// share, as a voter added would (#1039's review). Learners admit no
// writes, so the voters alone are v.
func (n *node) everyBudgetKnown() bool {
	for i := range n.members {
		if n.members[i].budget <= 0 {
			return false
		}
	}
	return len(n.members) > 0
}

// heldInFlight is the growth this node holds for its writes in flight: the
// open batch's, and that of each batch proposed and not yet applied,
// failed or timed out. A batch that timed out keeps its hold in capHeld,
// for the key cap, as it may still apply after a leader change; it leaves
// the share. Counted there, it held the share until a later batch of this
// node applied, which the share it held refused: under -race in CI, a
// follower's first batches timed out, and every client of it after was
// refused for good (#1039's ci). So a refusal here clears within
// requestTimeout of the batches it waits on, whether they apply or not.
func (n *node) heldInFlight() int64 {
	held := inFlightBytes(n.capBatch)
	i := 0
	for _, h := range n.capHolds {
		for i < len(n.proposed) && n.proposed[i].seq < h.seq {
			i++
		}
		if i < len(n.proposed) && n.proposed[i].seq == h.seq {
			held += inFlightBytes(h)
		}
	}
	return held
}

// inFlightBytes is the growth h holds against the share: its bytes, or
// its pushes' history if more. Its own node's freed history slots take the
// pushes at no bytes, but the other voters' writes in flight take the same
// slots: three voters at the line with 3 MiB of freed history could each
// admit 3 MiB of updates at no bytes, 6 MiB past the tables together,
// past the 4 MiB margin (#1039's Astra review).
func inFlightBytes(h capHold) int64 { return max(h.bytes, h.pushes*histEntSize) }

// applyLags reports whether this node's applies lag so far behind its
// commit that it refuses writes as too many requests: by maxApplyGap
// entries, as etcd does, or, with a line, by history past what it may
// hold in flight (inFlightAllowance): near the line its share, far from
// it its share of the room left, so that a bulk load's backlog goes on.
func (n *node) applyLags() bool {
	if n.commit > n.applied+maxApplyGap {
		return true
	}
	return n.tablesLine() != 0 && n.backlogPushes()*histEntSize > n.inFlightAllowance()
}

// refuseBusy refuses a write of kind the share or the apply lag holds
// back: with the alarm's own error while an alarm forbids the write, as
// ringRefuses does (#818's rule), and else as too many requests, which
// count adds one to. Refused as busy under the alarm, a client learned
// NOSPACE only as a share of doomed writes went through each member, 146
// or 292 a second, and 732 of 4,096 clients waited past 30 s (#1039's
// review).
func (n *node) refuseBusy(c *client, s *stream, kind uint8, msg []byte, count *int, path string) {
	if err := n.alarmRefusal(kind, msg); err != nil {
		n.reject(c, s, err)
		return
	}
	*count++
	n.toldBusy(path, kind, msg)
	n.reject(c, s, errTooManyRequests)
}

// The paths that refuse a write as too many requests (testBusy).
const (
	busyLag     = "lag"     // the apply lag (refuseBusy)
	busyShare   = "share"   // the share of the writes in flight (refuseBusy)
	busyRing    = "ring"    // the log ring short (logring.go)
	busyForward = "forward" // a forwarded batch the leader refused (refused)
	busyBuffer  = "buffer"  // the client buffers full
)

// testBusy, set only by tests and nil otherwise, is told of each write a
// node refuses as too many requests: the path that refused it, and
// whether an alarm the node applied forbids it, whose error the answer
// then should have been (#1138; #1039's review).
var testBusy atomic.Pointer[func(n *node, path string, forbidden bool)]

// toldBusy tells testBusy of a refusal as too many requests on path of a
// write of kind, msg. With msg nil, as for a request taken in part, the
// alarm is not looked at, and the write counts as not forbidden: whether
// it was is not known.
func (n *node) toldBusy(path string, kind uint8, msg []byte) {
	if f := testBusy.Load(); f != nil {
		(*f)(n, path, msg != nil && n.alarmRefusal(kind, msg) != nil)
	}
}

// histEntSize is a history entry's size.
const histEntSize = 56

// backlogEnt is an entry appended and not yet applied, and the puts its
// batch holds.
type backlogEnt struct {
	index uint64
	// puts is the most history its batch may push, sure the least: a
	// Txn's branch with more and its branch with fewer.
	puts, sure int64
}

// noteBacklog counts the puts of the entries just appended, each entry
// once, for backlogPushes; entries a new leader's replace are counted
// anew. Only with a line: no other check reads them.
func (n *node) noteBacklog(ents []*pb.Entry) {
	if len(ents) == 0 || n.tablesLine() == 0 {
		return
	}
	first := ents[0].GetIndex()
	k := len(n.backlog)
	for k > 0 && n.backlog[k-1].index >= first {
		k--
		n.backlogPuts -= n.backlog[k].puts
		n.backlogSure -= n.backlog[k].sure
	}
	n.backlog = n.backlog[:k]
	for _, e := range ents {
		if e.GetType() != pb.EntryNormal {
			continue
		}
		if most, least := batchPutCounts(e.GetData()); most > 0 {
			n.backlog = append(n.backlog, backlogEnt{index: e.GetIndex(), puts: most, sure: least})
			n.backlogPuts += most
			n.backlogSure += least
		}
	}
}

// backlogPushes is how many history entries the entries committed and
// not yet applied may push at most: each put one, of a Txn its branch with
// more.
func (n *node) backlogPushes() int64 {
	puts, _ := n.backlogCounts()
	return puts
}

// backlogSurePushes is how many history entries the entries committed and
// not yet applied push for sure: each put one, of a Txn its branch with
// fewer. An alarm the sure count raises is certain, and holds until a
// disarm; one only the most raises is raised ahead (nextUpdateSurelyPasses,
// #1039's ruling).
func (n *node) backlogSurePushes() int64 {
	_, sure := n.backlogCounts()
	return sure
}

// backlogCounts lets the applied entries go from the backlog and returns
// the most and the least history the committed rest pushes.
func (n *node) backlogCounts() (puts, sure int64) {
	k := 0
	for k < len(n.backlog) && n.backlog[k].index <= n.applied {
		n.backlogPuts -= n.backlog[k].puts
		n.backlogSure -= n.backlog[k].sure
		k++
	}
	n.backlog = n.backlog[k:]
	puts, sure = n.backlogPuts, n.backlogSure
	for i := len(n.backlog) - 1; i >= 0 && n.backlog[i].index > n.commit; i-- {
		puts -= n.backlog[i].puts
		sure -= n.backlog[i].sure
	}
	return puts, sure
}

// clearBacklog forgets the backlog: a snapshot's install discards the log
// it was counted from (#1039's Astra review).
func (n *node) clearBacklog() {
	n.backlog, n.backlogPuts, n.backlogSure = nil, 0, 0
}

// batchPutCounts counts the puts in batch data at most and at least: a put
// one, a Txn the puts of its branch with more and of its branch with
// fewer, a nested Txn's alike.
func batchPutCounts(data []byte) (most, least int64) {
	if !isBatch(data) {
		return 0, 0
	}
	nops := int(binary.LittleEndian.Uint32(data[12:]))
	for p := batchHdr; nops > 0 && p+opHdr <= len(data); nops-- {
		kind := data[p]
		l := int(binary.LittleEndian.Uint32(data[p+1:]))
		if p+opHdr+l > len(data) {
			break
		}
		switch kind {
		case kPut:
			most++
			least++
		case kTxn:
			m, l := txnPutCounts(data[p+opHdr : p+opHdr+l])
			most += m
			least += l
		}
		p += opHdr + l
	}
	return most, least
}

// txnPutCounts counts the puts of txn at most and at least. With no
// compare, its success branch runs for sure: a Txn of updates and no
// compare pushes them all, and counted at its empty failure branch, a
// lagging member's alarm saw none of 4,096 clients' Txns of 128 updates
// (TestALaggingMembersAlarmHoldsTheLogAheadWithinTheMargin). With a
// compare, either branch may run: the more and the fewer.
func txnPutCounts(txn []byte) (most, least int64) {
	m2, l2 := txnPuts(txn, 2)
	if !txnCompares(txn) {
		return m2, l2
	}
	m3, l3 := txnPuts(txn, 3)
	return max(m2, m3), min(l2, l3)
}

// txnCompares reports whether txn holds a compare (TxnRequest field 1).
func txnCompares(txn []byte) bool {
	for m := txn; len(m) > 0; {
		num, _, _, _, rest, err := field(m)
		if err != nil {
			return false
		}
		if num == 1 {
			return true
		}
		m = rest
	}
	return false
}

// txnPuts counts the puts in branch (2, success; 3, failure) of txn at
// most and at least: of a nested Txn its branch with more and with fewer.
func txnPuts(txn []byte, branch int) (most, least int64) {
	for m := txn; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return most, least
		}
		m = rest
		if num != branch {
			continue
		}
		onum, _, _, op, _, err := field(p)
		if err != nil {
			continue
		}
		switch onum {
		case 2:
			most++
			least++
		case 4:
			m, l := txnPutCounts(op)
			most += m
			least += l
		}
	}
	return most, least
}

// lagRefuses reports whether a request of kind is refused for the apply
// lag (applyLags): a write. A Txn of reads alone etcd serves on its
// read-only path whatever the lag (#1039's Astra review).
func (n *node) lagRefuses(kind uint8, msg []byte) bool {
	if kind == kTxn && !txnWrites(msg, false) {
		return false
	}
	return n.applyLags()
}

// seedBacklog counts the backlog of the entries a start's log holds past
// its applied index, 1 MiB of entries at a time: they were durable before the
// restart, and the leader may commit them without sending them again.
// Counted only as entries were appended, a restart left them out until
// they applied (#1039's Astra review).
func (n *node) seedBacklog() error {
	if n.tablesLine() == 0 {
		return nil
	}
	lo, hi := max(n.applied, n.storage.snapIndex)+1, n.storage.lastIndex()+1
	for lo < hi {
		ents, err := n.storage.Entries(lo, hi, 1<<20)
		if err != nil {
			return err
		}
		if len(ents) == 0 {
			return nil
		}
		n.noteBacklog(ents)
		lo += uint64(len(ents))
	}
	return nil
}
