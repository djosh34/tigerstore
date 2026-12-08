package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/djosh34/tigerstore/internal/simrun"
	"github.com/djosh34/tigerstore/internal/wl"
)

// TestAFollowerFindsTheEntriesAfterItsSnapshot is #866 in the small: a
// follower that stopped comes back past the leader's newest checkpoint and
// takes it as a snapshot, which its link of 512 KiB/s streams for some
// 16 s, while clients write 12 MiB. The leader takes another checkpoint
// meanwhile (a ring of 32 MiB checkpoints every 8 MiB), and its ring is
// never low. It kept only its catch-up window of 64 entries past the
// newest checkpoint, so the follower found the entries after its snapshot
// gone and took another; it keeps them now until the follower holds them
// (snapKeep), as etcd holds its compaction while a snapshot is in flight.
func TestAFollowerFindsTheEntriesAfterItsSnapshot(t *testing.T) {
	if simrun.Drive(t, 866) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		r := snapKeepRun(t, 866, 64<<20, 512<<10, 192)
		if r.Installs != 1 {
			t.Fatalf("the follower caught up after %d snapshots, want 1", r.Installs)
		}
	})
}

// TestKeptEntriesLeaveAFullRingAsItWas is #866's fill-up case: the same
// load on a ring of 512 KiB, which it fills while the snapshot streams,
// as two gosim runs of one seed: with the entries kept, and without, as
// main ran ($SIM_CONTROL, SetSnapKeepOffForTest). The kept entries go
// once the ring is low (releaseSnapKeep), so they add no write refused as
// too many requests, and raise no NOSPACE (#814, #815): 178 writes were
// refused as busy in both runs. The kept run let its entries go once, the
// control never, as it keeps none. A ring of 2 MiB (a budget of 4 MiB)
// does not fill on main 28a5a9c9's timing, whatever the writes and the
// link (#1003): its checkpoints cut it as fast as the writes come. Two
// runs in one gosim run do not replay alike, even reseeded: each is a run
// of its own.
func TestKeptEntriesLeaveAFullRingAsItWas(t *testing.T) {
	const seed = 867
	if simrun.Here(t) {
		simrun.Bubble(t, func(t *testing.T) {
			wl.SetSnapKeepOffForTest(os.Getenv("SIM_CONTROL") != "")
			defer wl.SetSnapKeepOffForTest(false)
			b, err := json.Marshal(snapKeepRun(t, seed, 1<<20, 512<<10, 192))
			if err != nil {
				t.Fatal(err)
			}
			simrun.Artifact("seed.json", b)
		})
		return
	}
	test := simrun.Top(strings.Split(t.Name(), "/"))[0]
	run := func(env ...string) snapKeepResult {
		res := simrun.Do(t, simrun.Run{Test: test, Seed: seed, Env: env})
		var r snapKeepResult
		if err := json.Unmarshal(res.Artifacts["seed.json"], &r); err != nil {
			t.Fatalf("the run %v left no result: %v", env, err)
		}
		return r
	}
	kept, off := run(), run("SIM_CONTROL=1")
	t.Logf("kept: %+v; without: %+v", kept, off)
	if off.Busy == 0 {
		t.Fatal("no write was refused as too many requests without the kept entries: the ring did not fill, and the test shows nothing")
	}
	// The kept run held entries and let them go; the control kept none.
	if kept.Released == 0 || off.Released != 0 {
		t.Fatalf("the kept entries were let go %d times with them kept and %d times without, want some and none", kept.Released, off.Released)
	}
	if kept.Busy > off.Busy || kept.NoSpace > 0 || off.NoSpace > 0 {
		t.Fatalf("with the entries kept %d writes were refused as too many requests and %d with NOSPACE; without, %d and %d", kept.Busy, kept.NoSpace, off.Busy, off.NoSpace)
	}
}

// snapKeepResult is what a snapKeepRun saw: the snapshots the follower
// installed, and the writes refused as too many requests and with
// NOSPACE.
type snapKeepResult struct {
	Installs, Busy, NoSpace int
	// Released counts the times a node let go of the entries it kept
	// for snapshots because its ring ran low.
	Released int
}

// snapKeepRun runs #866's load on a disk budget of budget: a follower
// stops, the leader takes 10 MiB of puts of 64 KiB, past its first
// checkpoint (one each quarter of its ring, half the budget), and the
// follower comes back on a link from the leader of bw bytes a second,
// which streams its snapshot for seconds, while eight clients write
// during more puts. It waits until the follower caught up.
func snapKeepRun(t *testing.T, seed uint64, budget, bw, during int64) snapKeepResult {
	t.Helper()
	cfg := DefaultConfig(seed)
	cfg.Faults = Faults{DiskBudget: budget}
	s, err := newSim(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if t.Failed() {
			explainSim(t, cfg, s)
		}
		if err := s.shutdown(); err != nil {
			t.Error(err)
		}
	}()
	for _, n := range s.nodes {
		if err := s.start(n); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(3 * time.Second)
	s.mu.Lock()
	lead := s.leaderIdx()
	if lead < 0 {
		s.mu.Unlock()
		t.Fatal("no leader after 3 s")
	}
	behind := s.nodes[(lead+1)%3]
	s.kill(behind)
	s.mu.Unlock()
	leader := s.nodes[lead]
	var puts atomic.Int64
	var r snapKeepResult
	var mu sync.Mutex
	put := func() error {
		i := puts.Add(1)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := s.callWL(leader.proc, &pb.PutRequest{Key: fmt.Appendf(nil, "k%05d", i), Value: make([]byte, 64<<10)}, ctx)
		mu.Lock()
		defer mu.Unlock()
		switch {
		case errors.Is(err, rpctypes.ErrGRPCRequestTooManyRequests):
			r.Busy++
			return nil
		case errors.Is(err, rpctypes.ErrGRPCNoSpace):
			r.NoSpace++
			return nil
		}
		return err
	}
	for range 160 {
		if err := put(); err != nil {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	l := s.link(lead, (lead+1)%3)
	l.netem, l.bw, l.hits = slow, bw, 0
	l.netemUntil = s.now() + 300*Second
	s.mu.Unlock()
	if err := s.start(behind); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			for puts.Load() < 160+during {
				if err := put(); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	s.mu.Lock()
	streaming := len(behind.installs) == 0 || behind.installs[0].installed == 0
	s.mu.Unlock()
	if !streaming {
		t.Fatal("the snapshot was installed before the writes ended: the test shows nothing")
	}
	for begin := s.now(); ; time.Sleep(100 * time.Millisecond) {
		s.mu.Lock()
		caughtUp := behind.proc != nil && behind.proc.wl.applied >= leader.proc.wl.applied
		r.Installs = len(behind.installs)
		if caughtUp {
			for _, l := range s.trace {
				if strings.Contains(l, "let go of the entries kept") {
					r.Released++
				}
			}
		}
		s.mu.Unlock()
		if caughtUp {
			return r
		}
		if s.now()-begin > 300*Second {
			t.Fatalf("the follower did not catch up in 300 s, after %d snapshots", r.Installs)
		}
	}
}
