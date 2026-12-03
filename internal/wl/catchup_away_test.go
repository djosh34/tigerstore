package wl

import (
	"context"
	"fmt"
	"io"
	"log"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A follower that lags 64 MiB of entries its leader let go, out of the
// page cache, catches up while writes go on (#1060's ruling (b)). The
// leader reads those entries back from its log: on its loop before #976,
// off it since, as a fetch Raft takes at its next ask. The test reports
// the time the backlog takes, the writes that went through meanwhile and
// after, and the lag as they go on, and it counts the entries past Raft's
// applied index any node read back on its loop, which must be none
// (#1060's ruling on #976's Astra review).
func TestALaggingFollowerCatchesUpOnLetGoEntriesOutOfThePageCache(t *testing.T) {
	if testing.Short() {
		t.Skip("writes 64 MiB and catches a follower up on it")
	}
	const (
		size    = 1 << 10
		backlog = 64 << 20
		writers = 32
	)
	// The nodes' stats lines: the most entries past Raft's applied index
	// any read back on its loop.
	unapplied := regexp.MustCompile(`read back [0-9]+ \(unapplied ([0-9]+), in the start's replay ([0-9]+)\)`)
	var mostUnapplied atomic.Int64
	var perNode sync.Map // node name: its last counts, unapplied and in the replay
	tc := newTestClusterOf(t, 3, func(tc *testCluster) {
		tc.logRing = 512 << 20
		tc.config = func(c *Config) {
			c.HeldEntries = 1 << 20
			c.CatchupEntries = 1 << 22
			name := c.Name
			c.Logger = log.New(io.MultiWriter(c.Logger.Writer(), lineFunc(func(line string) {
				if m := unapplied.FindStringSubmatch(line); m != nil {
					k, _ := strconv.ParseInt(m[1], 10, 64)
					perNode.Store(name, m[1]+" unapplied, "+m[2]+" in the start's replay")
					for {
						was := mostUnapplied.Load()
						if k <= was || mostUnapplied.CompareAndSwap(was, k) {
							break
						}
					}
				}
			})), c.Logger.Prefix(), c.Logger.Flags())
		}
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	// applied is ep's applied index, retried until it answers.
	applied := func(ep string) uint64 {
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			if s, err := c.Status(ctx, ep); err == nil {
				return s.RaftAppliedIndex
			} else if time.Now().After(deadline) {
				t.Fatalf("the status of %s: %v", ep, err)
			}
		}
	}
	lead := slices.Index(tc.endpoints, tc.leaderEndpoint(t, c))
	lag := (lead + 1) % 3
	followerAppliedAt := applied(tc.endpoints[lag])
	tc.stopNode(t, lag)

	// The writes go to the leader alone: the follower, starting again,
	// answers "no leader" until it hears from it.
	wc := tc.rawClient(t, tc.endpoints[lead])
	value := make([]byte, size)
	var next, written, failed atomic.Int64
	var firstFailure atomic.Value
	run := func(n int64, stop <-chan struct{}) {
		var wg sync.WaitGroup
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
					if _, err := wc.Put(ctx, fmt.Sprintf("/backlog/%07d", k), string(value)); err != nil {
						failed.Add(1)
						firstFailure.CompareAndSwap(nil, err.Error())
						continue
					}
					written.Add(1)
				}
			})
		}
		wg.Wait()
	}
	start := time.Now()
	run(backlog/size, nil)
	if f := failed.Load(); f != 0 {
		t.Fatalf("%d writes of the backlog failed, the first: %v", f, firstFailure.Load())
	}
	t.Logf("wrote the %d MiB backlog in %s, %d puts", backlog>>20, time.Since(start).Round(time.Millisecond), written.Load())
	target := applied(tc.endpoints[lead])
	if target <= followerAppliedAt {
		t.Fatalf("the leader applied %d, the follower %d: no backlog", target, followerAppliedAt)
	}
	t.Logf("the leader, n%d, applied %d; the follower, n%d, lags from %d", lead+1, target, lag+1, followerAppliedAt)
	dropPageCache(t, tc.dataDir(lead))

	// Writes go on while the follower catches up.
	stop := make(chan struct{})
	before := written.Load()
	done := make(chan struct{})
	go func() { run(0, stop); close(done) }()
	// A client that waits for no write through the follower: one would
	// wait for its catch-up (clientOf).
	lc := tc.rawClient(t, tc.endpoints[lag])
	t0 := time.Now()
	tc.startNode(t, lag)
	var caughtUp time.Duration
	var atCaughtUp int64
	var lags []int64
	for tick := 0; time.Since(t0) < 120*time.Second; tick++ {
		time.Sleep(50 * time.Millisecond)
		s, err := lc.Status(ctx, tc.endpoints[lag])
		if err != nil {
			// The follower is starting: no sample.
			continue
		}
		f := s.RaftAppliedIndex
		if caughtUp == 0 && f >= target {
			caughtUp, atCaughtUp = time.Since(t0), written.Load()
		}
		if tick%20 == 19 {
			lags = append(lags, int64(applied(tc.endpoints[lead]))-int64(f))
		}
		if caughtUp != 0 && time.Since(t0) >= caughtUp+10*time.Second {
			break
		}
	}
	close(stop)
	<-done
	el := time.Since(t0)
	t.Logf("the follower's lag in entries, each second: %v", lags)
	if caughtUp == 0 {
		t.Fatalf("the follower did not apply the %d MiB backlog (to %d) within 120 s: lag %v", backlog>>20, target, lags)
	}
	t.Logf("the follower applied the %d MiB backlog in %s, %.1f MiB/s", backlog>>20, caughtUp.Round(time.Millisecond), float64(backlog)/(1<<20)/caughtUp.Seconds())
	during, after := atCaughtUp-before, written.Load()-atCaughtUp
	t.Logf("writes that went through during the catch-up: %d, %.1f MiB/s; in the %s after: %d, %.1f MiB/s; failed: %d",
		during, float64(during*size)/(1<<20)/caughtUp.Seconds(), (el - caughtUp).Round(time.Millisecond), after, float64(after*size)/(1<<20)/(el-caughtUp).Seconds(), failed.Load())
	if f := failed.Load(); f != 0 {
		t.Errorf("%d writes failed while the follower caught up, the first: %v", f, firstFailure.Load())
	}
	if during == 0 || after == 0 {
		t.Errorf("writes went through %d during the catch-up and %d after: the writes stopped", during, after)
	}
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
	var counts []string
	perNode.Range(func(k, v any) bool { counts = append(counts, fmt.Sprintf("%s: %s", k, v)); return true })
	slices.Sort(counts)
	t.Logf("entries past Raft's applied index read back on a loop, the most of any node's stats lines outside a start's replay: %d (last lines: %v)", mostUnapplied.Load(), counts)
	if len(counts) != 3 {
		t.Errorf("stats lines with the counts from %d nodes, want 3: %v", len(counts), counts)
	}
	if k := mostUnapplied.Load(); k != 0 {
		t.Errorf("a node read %d entries past Raft's applied index back on its loop outside its start's replay, want 0 (#1060's rulings)", k)
	}
}

// lineFunc is a writer that hands f each line written to it.
type lineFunc func(line string)

func (f lineFunc) Write(p []byte) (int, error) {
	for line := range strings.SplitSeq(strings.TrimSuffix(string(p), "\n"), "\n") {
		f(line)
	}
	return len(p), nil
}
