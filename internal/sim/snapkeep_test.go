package sim

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestAFollowerFindsTheEntriesAfterItsSnapshot is #866 in the small: a
// follower that stopped comes back past the leader's newest checkpoint and
// takes it as a snapshot, while a client goes on writing. The snapshot
// streams for seconds, the leader takes another checkpoint meanwhile (a
// ring of 32 MiB checkpoints every 8 MiB), and the ring is never low. The
// leader kept only its catch-up window of 64 entries past the newest
// checkpoint, so the follower found the entries after its snapshot gone
// and took another; it keeps them now until the follower holds them
// (snapKeep), as etcd holds its compaction while a snapshot is in flight.
func TestAFollowerFindsTheEntriesAfterItsSnapshot(t *testing.T) {
	if simrun.Drive(t, 866) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(866)
		cfg.Faults = Faults{DiskBudget: 64 << 20}
		s, err := newSim(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if t.Failed() {
				explainSim(t, cfg, s)
			}
			s.shutdown()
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
		put := func() error {
			i := puts.Add(1)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err := s.callWL(leader.proc, &pb.PutRequest{Key: fmt.Appendf(nil, "k%05d", i), Value: make([]byte, 64<<10)}, ctx)
			return err
		}
		// 10 MiB of log: past the leader's first checkpoint.
		for range 160 {
			if err := put(); err != nil {
				t.Fatal(err)
			}
		}
		// The leader's link to the follower carries 512 KiB/s: its
		// snapshot of about 8 MiB streams for some 16 s.
		s.mu.Lock()
		l := s.link(lead, (lead+1)%3)
		l.netem, l.bw, l.hits = slow, 512<<10, 0
		l.netemUntil = s.now() + 300*Second
		s.mu.Unlock()
		if err := s.start(behind); err != nil {
			t.Fatal(err)
		}
		// Meanwhile eight clients write 12 MiB: past the next checkpoint
		// (one each 8 MiB of log), and short of a low ring (32 MiB).
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for range 8 {
			wg.Go(func() {
				for puts.Load() < 160+192 {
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
			installs := len(behind.installs)
			s.mu.Unlock()
			if caughtUp {
				if installs != 1 {
					t.Fatalf("the follower caught up after %d snapshots, want 1", installs)
				}
				t.Logf("the follower caught up after 1 snapshot and %d puts", puts.Load())
				return
			}
			if s.now()-begin > 200*Second {
				t.Fatalf("the follower did not catch up in 200 s, after %d snapshots", installs)
			}
		}
	})
}
