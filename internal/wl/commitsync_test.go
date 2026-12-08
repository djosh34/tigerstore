package wl

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// TestASurvivorOfARemovalRecoversItsCommit is #821's review: of two voters
// with no ring, the follower is removed, MemberRemove answers and the
// follower stops, and the survivor starts again cleanly. Its log holds the
// removal; it must also hold the commit that covers it, so that its replay
// applies the removal and it elects itself alone. A node rebuilds what it
// applied from the log up to the durable commit, so a commit that moved
// over a change of members is synced, never skipped (mustSyncCommit). With
// the commit skipped, the survivor replayed the two voters' members and
// waited for the removed one's vote for good.
func TestASurvivorOfARemovalRecoversItsCommit(t *testing.T) {
	tc := newTestClusterOf(t, 2, nil)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	all := tc.clientOf(t, tc.endpoints...)
	// The leader survives; the follower is removed.
	lead := -1
	for deadline := time.Now().Add(30 * time.Second); lead < 0; time.Sleep(50 * time.Millisecond) {
		for i, ep := range tc.endpoints {
			if s, err := all.Status(ctx, ep); err == nil && s.Leader == s.Header.MemberId {
				lead = i
			}
		}
		if lead < 0 && time.Now().After(deadline) {
			t.Fatal("no leader in 30 s")
		}
	}
	gone := 1 - lead
	c := tc.clientOf(t, tc.endpoints[lead])
	if _, err := c.Put(ctx, "/before", "x"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.MemberRemove(ctx, tc.ids[gone]); err != nil {
		t.Fatalf("remove the follower: %v", err)
	}
	select {
	case err := <-tc.stopped[gone]:
		if !errors.Is(err, ErrRemoved) {
			t.Fatalf("the removed node stopped with %v", err)
		}
		tc.cancels[gone]()
		tc.cancels[gone] = nil
	case <-ctx.Done():
		t.Fatal("the removed node did not stop")
	}
	// The survivor starts again, cleanly, and leads alone.
	tc.stopNode(t, lead)
	tc.startNode(t, lead)
	c = tc.rawClient(t, tc.endpoints[lead])
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		pctx, pcancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := c.Put(pctx, "/after", "x")
		pcancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the survivor of the removal took no put in 30 s after its restart: %v", err)
		}
	}
	r, err := c.MemberList(ctx, clientv3.WithSerializable())
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Members) != 1 || r.Members[0].ID != tc.ids[lead] {
		t.Fatalf("after the restart the members are %v, want the survivor alone", r.Members)
	}
}

// TestAProtectedCommitIsNeitherSkippedNorHeld checks commitMove, which
// decides both whether a commit's sync is skipped (owing no response) and
// whether it is held (owing some): a commit that moves over a change of
// members, an auth op, or an entry the node recovered at its start is
// neither, so its sync starts at once, as every append's did before
// (#821's ruling). The entry's apply waits for that sync
// (waitsForDurable, #823).
func TestAProtectedCommitIsNeitherSkippedNorHeld(t *testing.T) {
	durable := &pb.HardState{Term: new(uint64(2)), Vote: new(uint64(1)), Commit: new(uint64(5))}
	moveTo := func(commit uint64) (*pb.Message, *pb.HardState) {
		st := &pb.HardState{Term: new(uint64(2)), Vote: new(uint64(1)), Commit: new(commit)}
		return &pb.Message{Type: pb.MsgStorageAppend.Enum(), Term: st.Term, Vote: st.Vote, Commit: st.Commit}, st
	}
	auth := make([]byte, batchHdr, batchHdr+opHdr+1)
	copy(auth[17:], magic)
	auth = append(auth, kAuthOp, 1, 0, 0, 0, 'x')
	put := make([]byte, batchHdr, batchHdr+opHdr+1)
	copy(put[17:], magic)
	put = append(put, kPut, 1, 0, 0, 0, 'x')
	for _, c := range []struct {
		name      string
		ents      []*pb.Entry
		recovered uint64
		move      bool
	}{
		{"over a put", []*pb.Entry{{Index: new(uint64(6)), Type: pb.EntryNormal.Enum(), Data: put}}, 0, true},
		{"over a change of members", []*pb.Entry{{Index: new(uint64(6)), Type: pb.EntryConfChange.Enum()}}, 0, false},
		{"over a change of members, v2", []*pb.Entry{{Index: new(uint64(7)), Type: pb.EntryConfChangeV2.Enum()}}, 0, false},
		{"over an auth op", []*pb.Entry{{Index: new(uint64(6)), Type: pb.EntryNormal.Enum(), Data: auth}}, 0, false},
		{"over an entry recovered at the start", nil, 6, false},
		{"over a change of members past it", []*pb.Entry{{Index: new(uint64(9)), Type: pb.EntryConfChange.Enum()}}, 0, true},
	} {
		n := &node{wal: &wal{durableHS: durable}, recoveredLast: c.recovered}
		n.noteMustSync(c.ents)
		m, st := moveTo(7)
		if got := n.commitMove(m, st); got != c.move {
			t.Errorf("a commit from 5 to 7 %s: commitMove %v, want %v", c.name, got, c.move)
		}
	}
}

// TestAHeldApplyKeepsItsEntriesWhenTheRingIsReused is #933's review: a
// follower's entries lie in the receive ring, and the sweep lets their
// spans go once they are stable, applied or not. An apply held for the
// durable commit (waitsForDurable), and one queued behind it, must still
// apply the entries' own bytes after the ring wrote over those spans:
// they read them back from the log as they resume (reload, #936).
func TestAHeldApplyKeepsItsEntriesWhenTheRingIsReused(t *testing.T) {
	n, l := testNode(t)
	n.members = []member{{id: 1}, {id: 2}, {id: 3}}
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	want := []string{emptyBatch(1), emptyBatch(2)}
	var ents []*pb.Entry
	for i, w := range want {
		d, _ := put(n.rx, w)
		e := &pb.Entry{Index: new(uint64(i + 1)), Term: new(uint64(1)), Data: d}
		if err := n.storage.append([]*pb.Entry{e}, []int64{addRecord(l, &pb.Entry{Index: e.Index, Term: e.Term, Data: []byte(w)})}); err != nil {
			t.Fatal(err)
		}
		n.nameEntries([]*pb.Entry{e}, spanStored)
		ents = append(ents, e)
	}
	n.wal.stable = int64(len(l.b))
	n.wal.durableHS = &pb.HardState{}
	n.mustSync = []uint64{1} // entry 1's commit is not durable yet
	for _, e := range ents {
		if err := n.storageApply(&pb.Message{Entries: []*pb.Entry{e}}); err != nil {
			t.Fatal(err)
		}
	}
	if len(n.notDurable) != 2 || n.applied != 0 {
		t.Fatalf("%d applies held, %d applied: want both held", len(n.notDurable), n.applied)
	}
	for i, h := range n.notDurable {
		if k := len(h.m.GetEntries()); k != 0 {
			t.Fatalf("held apply %d keeps %d entries while it waits, which the budget's worst case leaves out (#936)", i, k)
		}
	}
	// The sweep lets the stable entries' spans go, and the ring wraps over
	// them.
	pushBehind(t, n.rx)
	n.sweepRings(time.Now())
	if n.rx.head != 2 {
		t.Fatalf("the sweep let %d spans go, want the 2 entries'", n.rx.head)
	}
	put(n.rx, string(bytes.Repeat([]byte("f"), len(n.rx.mem)-n.rx.pos)))
	if d, ok := put(n.rx, "XXXXXXXXXXXXXXXXXX"); !ok || n.rx.offset(d) != 0 {
		t.Fatal("the ring did not write over the entries' spans")
	}
	// The commit's sync lands: the applies resume, each reading its
	// entries back as it runs.
	var held []*pb.Message
	for _, h := range n.notDurable {
		held = append(held, h.m)
	}
	n.wal.durableHS = &pb.HardState{Commit: new(uint64(2))}
	if err := n.resumeApplies(); err != nil {
		t.Fatal(err)
	}
	if len(n.notDurable) != 0 || n.applied != 2 {
		t.Fatalf("%d applies held, %d applied: want both applied", len(n.notDurable), n.applied)
	}
	for i, m := range held {
		if got := string(m.GetEntries()[0].GetData()); got != want[i] {
			t.Errorf("held apply %d ran with %q, want %q", i, got, want[i])
		}
	}
}

// A snapshot that installs past the applies testHoldApply holds lets them
// go, as it lets go of those held for the durable commit: released after
// it, they read entries the snapshot compacted away.
func TestASnapshotLetsGoOfTheAppliesTheTestHookHolds(t *testing.T) {
	n, _ := testNode(t)
	hold := func(*node) bool { return true }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })
	m := &pb.Message{Entries: []*pb.Entry{{Index: new(uint64(1)), Term: new(uint64(1))}}}
	if err := n.storageApply(m); err != nil {
		t.Fatal(err)
	}
	if len(n.heldApplies) != 1 {
		t.Fatalf("the hook holds %d applies, want 1", len(n.heldApplies))
	}
	n.dropHeldApplies()
	if len(n.heldApplies) != 0 {
		t.Fatalf("a snapshot's install left %d applies the hook holds, which would read compacted entries once released", len(n.heldApplies))
	}
}
