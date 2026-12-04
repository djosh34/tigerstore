package wl

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// A member whose applies testHoldApply holds while its receive ring comes
// round applies them whole once they run: each reads its entries back
// as it runs, as a held apply does (reload). Run with the data it was
// handed (#1042), the ring's sweep let
// their spans go, stable but not applied, the writes after them took the
// room, and the member skipped them as no batch: it held 876 Txns fewer
// than its peers at the same applied index, in 2 of 5 runs of #1039's
// lagging-member test. Here a follower's applies are held while four
// times its receive ring is written through the leader, so the ring
// comes round over them in every run; then every member applies the log
// to the same index, and the cluster's stop compares their states
// (testCluster.checkStates).
func TestAHeldMembersAppliesComeWholeOnceItsRingCameRound(t *testing.T) {
	budget := leastBudget(startFollowers(3, false))
	ring := int64(sizeFor(budget).ring)
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 3, func(tc *testCluster) { tc.budget = budget })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cli := tc.clientOf(t, tc.endpoints[0])
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		pctx, pcancel := context.WithTimeout(ctx, time.Second)
		_, err := cli.Put(pctx, "/held/leader", "v")
		pcancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	onLoop := func(id uint64, f func(n *node)) {
		done := make(chan struct{})
		loopOf(id).post(func() error {
			f(loopOf(id).n)
			close(done)
			return nil
		})
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatalf("node %d ran no call on its loop: %v", id, ctx.Err())
		}
	}
	// A follower is held, and the writes go through the leader: a leader
	// whose applies are held answers no write.
	var lead uint64
	onLoop(tc.ids[0], func(n *node) { lead = n.lead })
	held, through := uint64(0), ""
	for i, id := range tc.ids {
		switch {
		case id == lead:
			through = tc.endpoints[i]
		case held == 0:
			held = id
		}
	}
	if held == 0 || through == "" {
		t.Fatalf("no leader among %v: %d", tc.ids, lead)
	}
	cli = tc.clientOf(t, through)
	var holding atomic.Bool
	hold := func(n *node) bool { return n.id == held && holding.Load() }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })
	holding.Store(true)

	// The writes go on until the held follower holds a data entry and its
	// own receive ring has come round past where it stood then: a leader
	// that commits the writes shows only that the other follower took
	// them, not that the held one did (#1045's review).
	value := strings.Repeat("v", 256<<10)
	heldData := func(n *node) (k int) {
		// A held apply keeps its entries' indexes: the storage knows
		// their kinds and sizes.
		s := n.storage
		for _, h := range n.heldApplies {
			for i := max(h.first, s.snapIndex+1); h.first > 0 && i <= min(h.last, s.lastIndex()); i++ {
				if e := s.ents[i-s.snapIndex-1]; e.typ == pb.EntryNormal && e.n > 0 {
					k++
				}
			}
		}
		return k
	}
	var start, pos, lapLen int64 = -1, 0, 0
	var heldApplies, puts int
	for ; start < 0 || pos-start <= lapLen; puts++ {
		if puts == 64*int(ring/int64(len(value))) {
			t.Fatalf("%d Puts of %d KiB went through, and the held follower holds %d applies, its receive ring at %d of a lap of %d from %d: it did not come round", puts, len(value)>>10, heldApplies, pos, lapLen, start)
		}
		if _, err := cli.Put(ctx, fmt.Sprintf("/held/%02d", puts%64), value); err != nil {
			t.Fatal(err)
		}
		var data int
		onLoop(held, func(n *node) {
			pos, lapLen = n.rx.lap+int64(n.rx.pos), int64(len(n.rx.mem))
			heldApplies, data = len(n.heldApplies), heldData(n)
		})
		if start < 0 && data > 0 {
			start = pos
		}
	}
	holding.Store(false)

	// Every member applies the log to the same index.
	applied := func() [3]uint64 {
		var a [3]uint64
		for i, id := range tc.ids {
			onLoop(id, func(n *node) { a[i] = n.applied })
		}
		return a
	}
	var a [3]uint64
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if a = applied(); a[0] == a[1] && a[1] == a[2] {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the members did not apply the log to the same index in 30 s: %v", a)
		}
	}
	// Their states compare at that index now, before a stop could move
	// it; the stop compares them again (testCluster.checkStates).
	// Each member's index and hash are read in one call, and only members
	// at the same index compare: an entry committed between two calls
	// moves one member on (#1045's re-check).
	var hash, at [3]uint64
	for i, id := range tc.ids {
		onLoop(id, func(n *node) { at[i], hash[i] = n.applied, n.st.stateHash() })
	}
	for i := 1; i < 3; i++ {
		if at[i] == at[0] && hash[i] != hash[0] {
			t.Errorf("members 1 and %d applied the log to index %d and hold different states", i+1, at[0])
		}
	}
	t.Logf("%d Puts of %d KiB through the leader while the held follower held %d applies and its receive ring of %d KiB came round; every member then at index %d", puts, len(value)>>10, heldApplies, lapLen>>10, a[0])
	tc.stop(t)
}
