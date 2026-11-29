package wl

import (
	"math"
	"sync/atomic"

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
		if pr.RecentActive {
			seen = n.now
			n.snapSent[id] = seen
		}
		at := pr.Match
		if pr.State == tracker.StateSnapshot {
			at = pr.PendingSnapshot
		}
		holds := pr.State != tracker.StateSnapshot && pr.Match >= newest
		if holds || n.now.Sub(seen) > electionTicks*tickEvery {
			delete(n.snapSent, id)
			return
		}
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

// releaseSnapKeep lets the kept entries go once the ring is low, and cuts
// the log behind them: before a write is refused or NOSPACE raised for a
// short ring, the ring is as it would be without them.
func (n *node) releaseSnapKeep() {
	if len(n.snapSent) > 0 && n.wal.ringLow() {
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
