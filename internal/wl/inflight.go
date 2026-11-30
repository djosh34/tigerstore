package wl

import (
	"encoding/binary"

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
func (n *node) tooManyInFlight(grow int64) bool {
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
// Only with every voter's budget announced: a member's line no one knows
// is not the line the room is left below, and with the room the others
// held in flight past it, 7.6 MiB at 137 MiB (#1039's slow quorum). The
// share alone holds them then.
func (n *node) inFlightAllowance() int64 {
	share := n.tablesShare()
	if !n.everyBudgetKnown() {
		return share
	}
	line, _ := n.admitLine()
	room := line - n.st.tablesAfter(0, n.backlogPushes(), 0)
	return max(share, room/int64(max(n.voters(), 1)))
}

// everyBudgetKnown reports whether every member announced its budget,
// learners too: a learner applies every write the voters admit, so one
// added with a smaller budget not yet announced must hold them to the
// share, as a voter would (#1039's review). Learners admit no writes, so
// the voters alone are v.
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
	held := n.capBatch.bytes
	i := 0
	for _, h := range n.capHolds {
		for i < len(n.proposed) && n.proposed[i].seq < h.seq {
			i++
		}
		if i < len(n.proposed) && n.proposed[i].seq == h.seq {
			held += h.bytes
		}
	}
	return held
}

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
func (n *node) refuseBusy(c *client, s *stream, kind uint8, msg []byte, count *int) {
	if err := n.alarmRefusal(kind, msg); err != nil {
		n.reject(c, s, err)
		return
	}
	*count++
	n.reject(c, s, errTooManyRequests)
}

// histEntSize is a history entry's size.
const histEntSize = 56

// backlogEnt is an entry appended and not yet applied, and the puts its
// batch holds.
type backlogEnt struct {
	index uint64
	puts  int64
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
	}
	n.backlog = n.backlog[:k]
	for _, e := range ents {
		if e.GetType() != pb.EntryNormal {
			continue
		}
		if c := batchPutCount(e.GetData()); c > 0 {
			n.backlog = append(n.backlog, backlogEnt{index: e.GetIndex(), puts: c})
			n.backlogPuts += c
		}
	}
}

// backlogPushes is how many history entries the entries committed and
// not yet applied may push at most: each put one, of a Txn its branch with
// more.
func (n *node) backlogPushes() int64 {
	k := 0
	for k < len(n.backlog) && n.backlog[k].index <= n.applied {
		n.backlogPuts -= n.backlog[k].puts
		k++
	}
	n.backlog = n.backlog[k:]
	puts := n.backlogPuts
	for i := len(n.backlog) - 1; i >= 0 && n.backlog[i].index > n.commit; i-- {
		puts -= n.backlog[i].puts
	}
	return puts
}

// batchPutCount counts the puts in batch data: a put one, a Txn the puts of
// its branch with more, a nested Txn's too.
func batchPutCount(data []byte) int64 {
	if !isBatch(data) {
		return 0
	}
	nops := int(binary.LittleEndian.Uint32(data[12:]))
	var puts int64
	for p := batchHdr; nops > 0 && p+opHdr <= len(data); nops-- {
		kind := data[p]
		l := int(binary.LittleEndian.Uint32(data[p+1:]))
		if p+opHdr+l > len(data) {
			break
		}
		switch kind {
		case kPut:
			puts++
		case kTxn:
			req := data[p+opHdr : p+opHdr+l]
			puts += max(txnPuts(req, 2), txnPuts(req, 3))
		}
		p += opHdr + l
	}
	return puts
}

// txnPuts counts the puts in branch (2, success; 3, failure) of txn, of a
// nested Txn its branch with more.
func txnPuts(txn []byte, branch int) int64 {
	var puts int64
	for m := txn; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return puts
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
			puts++
		case 4:
			puts += max(txnPuts(op, 2), txnPuts(op, 3))
		}
	}
	return puts
}
