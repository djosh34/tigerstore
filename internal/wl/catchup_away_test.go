package wl

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A follower that lags 64 MiB of entries its leader let go, out of the
// page cache, catches up while writes go on (#1060's ruling (b)). The
// leader reads those entries back from its log: on its loop before #976,
// off it since, as a fetch Raft takes at its next ask. The test reports
// the time the backlog takes and the lag as the writes go on.
func TestALaggingFollowerCatchesUpOnLetGoEntriesOutOfThePageCache(t *testing.T) {
	if testing.Short() {
		t.Skip("writes 64 MiB and catches a follower up on it")
	}
	const (
		size    = 1 << 10
		backlog = 64 << 20
		writers = 32
	)
	tc := newTestClusterOf(t, 3, func(tc *testCluster) {
		tc.logRing = 512 << 20
		tc.config = func(c *Config) {
			c.HeldEntries = 1 << 20
			c.CatchupEntries = 1 << 22
		}
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	lead := slices.Index(tc.endpoints, tc.leaderEndpoint(t, c))
	lag := (lead + 1) % 3
	var followerAppliedAt uint64
	if s, err := c.Status(ctx, tc.endpoints[lag]); err == nil {
		followerAppliedAt = s.RaftAppliedIndex
	}
	tc.stopNode(t, lag)

	// The writes go to the leader alone: the follower, starting again,
	// answers "no leader" until it hears from it.
	wc := tc.rawClient(t, tc.endpoints[lead])
	value := make([]byte, size)
	var failed atomic.Int64
	put := func(k int) error {
		_, err := wc.Put(ctx, fmt.Sprintf("/backlog/%07d", k), string(value))
		return err
	}
	var next atomic.Int64
	run := func(n int64, stop <-chan struct{}) error {
		var wg sync.WaitGroup
		errs := make(chan error, writers)
		for range writers {
			wg.Go(func() {
				for {
					k := next.Add(1)
					if n > 0 && k > n {
						return
					}
					select {
					case <-stop:
						return
					default:
					}
					if err := put(int(k)); err != nil {
						if n > 0 {
							errs <- err
							return
						}
						// During the catch-up, a failed write is counted.
						failed.Add(1)
					}
				}
			})
		}
		wg.Wait()
		close(errs)
		return <-errs
	}
	start := time.Now()
	if err := run(backlog/size, nil); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote the %d MiB backlog in %s, %d puts", backlog>>20, time.Since(start).Round(time.Millisecond), next.Load())
	applied := func(ep string) uint64 {
		s, err := c.Status(ctx, ep)
		if err != nil {
			return 0
		}
		return s.RaftAppliedIndex
	}
	target := applied(tc.endpoints[lead])
	t.Logf("the leader, n%d, applied %d; the follower, n%d, lags from %d", lead+1, target, lag+1, followerAppliedAt)
	dropPageCache(t, tc.dataDir(lead))

	// Writes go on while the follower catches up.
	stop := make(chan struct{})
	before := next.Load()
	done := make(chan error, 1)
	go func() { done <- run(0, stop) }()
	// A client that waits for no write through the follower: one would
	// wait for its catch-up (clientOf).
	lc := tc.rawClient(t, tc.endpoints[lag])
	t0 := time.Now()
	tc.startNode(t, lag)
	followerApplied := func() uint64 {
		s, err := lc.Status(ctx, tc.endpoints[lag])
		if err != nil {
			return 0
		}
		return s.RaftAppliedIndex
	}
	var caughtUp time.Duration
	var lags []int64
	for tick := 0; time.Since(t0) < 120*time.Second; tick++ {
		time.Sleep(50 * time.Millisecond)
		f := followerApplied()
		if caughtUp == 0 && f >= target {
			caughtUp = time.Since(t0)
		}
		if tick%20 == 19 {
			lags = append(lags, int64(applied(tc.endpoints[lead]))-int64(f))
		}
		if caughtUp != 0 && time.Since(t0) >= caughtUp+10*time.Second {
			break
		}
	}
	close(stop)
	if err := <-done; err != nil && ctx.Err() == nil {
		t.Logf("a write during the catch-up: %v", err)
	}
	wrote := next.Load() - before
	el := time.Since(t0)
	t.Logf("writes during the catch-up: %d of %d bytes in %s, %.1f MiB/s, %d failed", wrote, size, el.Round(time.Millisecond), float64(wrote*size)/(1<<20)/el.Seconds(), failed.Load())
	t.Logf("the follower's lag in entries, each second: %v", lags)
	if caughtUp == 0 {
		t.Fatalf("the follower did not apply the %d MiB backlog (to %d) within 120 s: lag %v", backlog>>20, target, lags)
	}
	t.Logf("the follower applied the %d MiB backlog in %s, %.1f MiB/s", backlog>>20, caughtUp.Round(time.Millisecond), float64(backlog)/(1<<20)/caughtUp.Seconds())
	// The bound: measured under the lock on this host, the backlog took
	// 0.70 to 1.57 s with #976 and 0.67 to 0.87 s with the entries read on
	// the loop; -race is slower.
	limit := 5 * time.Second
	if raceOn {
		limit = 30 * time.Second
	}
	if caughtUp > limit {
		t.Errorf("the follower took %s to apply the %d MiB backlog, past %s", caughtUp.Round(time.Millisecond), backlog>>20, limit)
	}
	// Once caught up, it does not fall behind again as the writes go on.
	if most := int64(target-followerAppliedAt) / 10; len(lags) > 0 && slices.Max(lags[min(len(lags)-1, int(caughtUp/time.Second)+1):]) > most {
		t.Errorf("after the catch-up the follower lagged %v entries, past a tenth of the backlog's %d", lags, target-followerAppliedAt)
	}
}
