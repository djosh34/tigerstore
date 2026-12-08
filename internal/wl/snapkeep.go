package wl

import (
	"math"
	"sync/atomic"
	"time"
	"unsafe"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/tracker"
)

// A leader keeps the entries after a snapshot it sent a follower until
// the follower holds them (#866), as etcd v3.7.2 holds its log compaction
// while a snapshot is in flight and for 30 s after it
// (inflightSnapshots, releaseDelayAfterSnapshot). Else a follower whose
// snapshot took longer to stream than the leader's catch-up window of
// entries found the entries after it compacted away, and took snapshot
// after snapshot.
//
// The kept entries hold log segments, which etcd's in-memory storage
// does not, so they are kept only while the ring is not low: a low ring
// lets them go before its first cut, and the low ring's path, its
// refusals and NOSPACE are as they were (#814, #815).

// snapKeep is the index the storage may compact to at most for the
// followers sent a snapshot, math.MaxUint64 if none: each one's position
// in Raft's tracker, its snapshot's index while that is in flight. A
// follower goes from the set once it holds the newest checkpoint's index
// (not while that is the snapshot in flight: it needs the entries after
// it once a newer checkpoint comes), is no longer a member, or was not
// recently active for an election timeout: CheckQuorum clears
// RecentActive at every election timeout until the follower's next
// message, so one look at it dropped a follower that streamed its
// snapshot. Every one goes once the node does not lead or its ring is
// low.
func (n *node) snapKeep() uint64 {
	keep := uint64(math.MaxUint64)
	if len(n.snapSent) == 0 {
		return keep
	}
	if !n.leading() || n.wal.ringLow() || n.storage.snap == nil || snapKeepOff.Load() {
		clear(n.snapSent)
		return keep
	}
	newest := n.storage.snap.GetMetadata().GetIndex()
	sent, members := len(n.snapSent), 0
	n.rn.WithProgress(func(id uint64, _ raft.ProgressType, pr tracker.Progress) {
		seen, ok := n.snapSent[id]
		if !ok {
			return
		}
		members++
		at, seen, still := keepFor(pr, seen, n.now, newest)
		if !still {
			delete(n.snapSent, id)
			return
		}
		n.snapSent[id] = seen
		keep = min(keep, at)
	})
	if members < sent {
		// A member removed since: Raft's tracker has it no more.
		for id := range n.snapSent {
			if _, ok := n.rn.Status().Progress[id]; !ok {
				delete(n.snapSent, id)
			}
		}
	}
	return keep
}

// snapKeepMax is the most entries a leader keeps below its catch-up
// window for the followers sent a snapshot. A follower that stays active
// and behind held the compaction back for as long as the ring was not
// low, and each kept entry's record in Raft's storage (storedEnt, 40
// bytes) stays on the heap though its data is let go: on a large ring of
// small entries, hundreds of MiB outside the budget's worst case (#866's
// review). Past the bound the follower takes a fresh snapshot, as before
// #866. The budget counts the records (sizes.worst).
const snapKeepMax = 1 << 14

// keptRecordBytes is what snapKeepMax entries' records take in Raft's
// storage.
const keptRecordBytes = snapKeepMax * int64(unsafe.Sizeof(storedEnt{}))

// keepBound is the index the storage compacts to at most for the
// followers sent a snapshot: keep (snapKeep), and no lower than
// snapKeepMax entries below the catch-up window of a node that applied
// to applied.
func keepBound(keep, applied, catchup uint64) uint64 {
	if applied > catchup+snapKeepMax {
		return max(keep, applied-catchup-snapKeepMax)
	}
	return keep
}

// keepFor is what a follower sent a snapshot still needs kept, by its
// progress pr in Raft's tracker, last seen active at seen: the index from
// which on (its snapshot's while that is in flight, else its match), when
// it was last seen now, and whether it needs any. It needs none once it
// holds the newest checkpoint's index out of StateSnapshot (caught up), or
// was not seen active for an election timeout.
func keepFor(pr tracker.Progress, seen, now time.Time, newest uint64) (at uint64, seenNow time.Time, still bool) {
	if pr.RecentActive {
		seen = now
	}
	at = pr.Match
	if pr.State == tracker.StateSnapshot {
		at = pr.PendingSnapshot
	}
	caughtUp := pr.State != tracker.StateSnapshot && pr.Match >= newest
	if caughtUp || now.Sub(seen) > electionTicks*tickEvery {
		return 0, seen, false
	}
	return at, seen, true
}

// releaseSnapKeep lets the kept entries go once the ring is low, and cuts
// the log behind them: before a write is refused or NOSPACE raised for a
// short ring, the ring is as it would be without them.
func (n *node) releaseSnapKeep() {
	if len(n.snapSent) > 0 && n.wal.ringLow() {
		n.logf("the ring is low: let go of the entries kept for %d followers' snapshots", len(n.snapSent))
		clear(n.snapSent)
		n.cutLog()
	}
}

// snapKeepOff turns snapKeep off, for tests only (SetSnapKeepOffForTest).
var snapKeepOff atomic.Bool

// SetSnapKeepOffForTest turns off, for every node of the process, keeping
// the entries after a snapshot sent (snapKeep), as main did before #866:
// for a test that runs the same load with and without it, only. It is set
// before any node runs.
func SetSnapKeepOffForTest(off bool) { snapKeepOff.Store(off) }
