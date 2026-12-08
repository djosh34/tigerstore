package wl

import (
	"testing"
	"time"

	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

// What a follower sent a snapshot still needs kept, by its progress: the
// snapshot's index while it is in flight, its match once out of it, none
// once caught up with the newest checkpoint, and none once not seen
// active for an election timeout (#1003's review).
func TestKeepForAFollowerSentASnapshot(t *testing.T) {
	now := time.Unix(1000, 0)
	recent, stale := now.Add(-tickEvery), now.Add(-2*electionTicks*tickEvery)
	for _, c := range []struct {
		name  string
		pr    tracker.Progress
		seen  time.Time
		at    uint64
		still bool
	}{
		{"its snapshot in flight", tracker.Progress{State: tracker.StateSnapshot, PendingSnapshot: 40, Match: 7}, recent, 40, true},
		{"in flight, the newest checkpoint itself", tracker.Progress{State: tracker.StateSnapshot, PendingSnapshot: 50, Match: 7}, recent, 50, true},
		{"catching up after it", tracker.Progress{State: tracker.StateReplicate, Match: 45}, recent, 45, true},
		{"caught up", tracker.Progress{State: tracker.StateReplicate, Match: 50}, recent, 0, false},
		{"not seen for an election timeout", tracker.Progress{State: tracker.StateSnapshot, PendingSnapshot: 40}, stale, 0, false},
		{"active now, though not seen before", tracker.Progress{State: tracker.StateSnapshot, PendingSnapshot: 40, RecentActive: true}, stale, 40, true},
	} {
		at, _, still := keepFor(c.pr, c.seen, now, 50)
		if at != c.at || still != c.still {
			t.Errorf("%s: keeps from %d, %v; want %d, %v", c.name, at, still, c.at, c.still)
		}
	}
}

// A leader keeps nothing for a follower no longer a member, and nothing
// at all once it no longer leads (#1003's review).
func TestSnapKeepLetsGoOfARemovedFollowerAndOnLosingTheLead(t *testing.T) {
	n, _ := leaderNode(t)
	n.storage.snap = &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: new(uint64(50))}}
	n.snapSent = map[uint64]time.Time{7: n.now}
	n.snapKeep()
	if _, ok := n.snapSent[7]; ok {
		t.Fatal("member 7, not in Raft's tracker, is still kept for")
	}
	n.snapSent[n.id] = n.now
	n.lead = 0
	n.snapKeep()
	if len(n.snapSent) != 0 {
		t.Fatalf("a node that no longer leads keeps for %d followers", len(n.snapSent))
	}
}

// A ring that runs low while a leader keeps entries for a follower's
// snapshot lets them go at the admission of the next write, before it
// judges whether the ring is short (releaseSnapKeep in ringRefuses): the
// write is then judged on the ring as it would be without them, and the
// cut behind them runs (#866's review, 1c).
func TestALowRingLetsGoOfKeptEntriesBeforeItJudgesAWrite(t *testing.T) {
	n, _, _ := lowRingCheckpoint(t)
	n.id, n.lead = 1, 1
	n.snapSent = map[uint64]time.Time{2: n.now}
	if !n.wal.ringLow() {
		t.Fatal("the test needs a low ring")
	}
	put, err := proto.Marshal(&etcdpb.PutRequest{Key: []byte("/k"), Value: []byte("v")})
	if err != nil {
		t.Fatal(err)
	}
	n.ringRefuses(nil, &stream{kind: kPut}, put)
	if len(n.snapSent) != 0 {
		t.Fatalf("a low ring judged a write with entries kept for %d followers' snapshots", len(n.snapSent))
	}
}

// The entries kept for followers sent a snapshot are bounded (#866's
// review): a follower that stays active and behind holds the compaction
// at most snapKeepMax entries below the catch-up window, whose records
// the budget counts; before, they grew with the ring.
func TestTheEntriesKeptForASnapshotAreBounded(t *testing.T) {
	const catchup = 5000
	for _, c := range []struct {
		name                string
		keep, applied, want uint64
	}{
		{"a follower close behind", 990_000, 1_000_000, 990_000},
		{"a follower far behind", 40, 1_000_000, 1_000_000 - catchup - snapKeepMax},
		{"a short log", 40, 9000, 40},
		{"no follower kept for", 1<<64 - 1, 1_000_000, 1<<64 - 1},
	} {
		if got := keepBound(c.keep, c.applied, catchup); got != c.want {
			t.Errorf("%s: compacts to %d at most, want %d", c.name, got, c.want)
		}
	}
	if keptRecordBytes > 1<<20 {
		t.Errorf("the kept entries' records take %d bytes, past the 1 MiB the budget counts them within", keptRecordBytes)
	}
}
