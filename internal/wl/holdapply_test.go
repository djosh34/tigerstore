package wl

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A member whose applies testHoldApply holds while its receive ring comes
// round applies them whole once they run: the hold copies their entries'
// data, as holdApply does (#1042). Held as they were, the ring's sweep let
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
		<-done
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

	value := strings.Repeat("v", 256<<10)
	puts := int(4 * ring / int64(len(value)))
	for i := range puts {
		if _, err := cli.Put(ctx, fmt.Sprintf("/held/%02d", i%64), value); err != nil {
			t.Fatal(err)
		}
	}
	// The held member holds applies, which the ring came round over.
	var heldApplies int
	onLoop(held, func(n *node) { heldApplies = len(n.heldApplies) })
	if heldApplies == 0 {
		t.Fatalf("the held member held no apply while %d Puts of %d KiB went through: the test shows nothing", puts, len(value)>>10)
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
	t.Logf("%d Puts of %d KiB through the leader, four times the held follower's receive ring of %d KiB, while it held %d applies; every member then at index %d", puts, len(value)>>10, ring>>10, heldApplies, a[0])
	tc.stop(t)
}
