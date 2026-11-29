package sim

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestAStoreWithNoBudgetAnswersNoSpaceAtItsSlab is #1008: with no memory
// budget a node keeps every live record in its store's slab, which the
// simulator makes 64 MiB, far below the quota of 2 GiB. Eight clients
// put values of 256 KiB under new keys, up to 75 MiB in all: the leader's
// slab filled, its loop ended on errSlabFull, and the clients' calls
// failed with EOF. It now answers NOSPACE before the slab fills, as
// etcd's quota does, and goes on serving.
func TestAStoreWithNoBudgetAnswersNoSpaceAtItsSlab(t *testing.T) {
	if simrun.Drive(t, 1008) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(1008)
		cfg.Faults = Faults{DiskBudget: 16 << 20}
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
		s.mu.Unlock()
		if lead < 0 {
			t.Fatal("no leader after 3 s")
		}
		leader := s.nodes[lead]
		var puts, noSpace, busy atomic.Int64
		call := func(req *pb.PutRequest) error {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err := s.callWL(leader.proc, req, ctx)
			return err
		}
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for range 8 {
			wg.Go(func() {
				for noSpace.Load() == 0 && puts.Load() < 300 {
					i := puts.Add(1)
					err := call(&pb.PutRequest{Key: fmt.Appendf(nil, "k%05d", i), Value: make([]byte, 256<<10)})
					switch {
					case errors.Is(err, rpctypes.ErrGRPCNoSpace):
						noSpace.Add(1)
					case errors.Is(err, rpctypes.ErrGRPCRequestTooManyRequests):
						busy.Add(1)
					case err != nil:
						errs <- fmt.Errorf("put %d: %w", i, err)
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
		t.Logf("%d puts, %d refused with NOSPACE, %d as too many requests", puts.Load(), noSpace.Load(), busy.Load())
		if noSpace.Load() == 0 {
			t.Fatal("no put was refused with NOSPACE: the slab did not fill, and the test shows nothing")
		}
		// The leader still serves.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := s.callWL(leader.proc, &pb.RangeRequest{Key: []byte("k00001")}, ctx); err != nil {
			t.Fatalf("a read after NOSPACE: %v", err)
		}
	})
}
