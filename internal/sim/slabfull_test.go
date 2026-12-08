package sim

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestAStoreWithNoBudgetGoesOnPastItsSlab is #1008: with no memory budget
// a node keeps every live record in its store's slab, which the simulator
// makes 64 MiB, far below the quota of 2 GiB. Eight clients put 300
// values of 256 KiB under new keys, about 75 MiB in all, eight in flight
// at once: the leader's slab filled, an apply failed on errSlabFull, its
// loop ended, and the clients' calls failed. A put that finds the slab
// full now keeps no record, and a read builds it from the log: once every
// node has applied every put, each serves every key's value. The ring of
// 128 MiB holds the whole load, so no write waits for ring room and no
// follower needs a snapshot. Values near the request limit, 1400 KiB, left
// a follower behind for good on main's links of about 1 MB/s (#973, which
// #960 fixes: the same load passes on #960's head), so the values are
// smaller; in flight they no longer matter, as no admission check counts
// them.
func TestAStoreWithNoBudgetGoesOnPastItsSlab(t *testing.T) {
	if simrun.Drive(t, 1008) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(1008)
		cfg.Faults = Faults{DiskBudget: 256 << 20}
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
		s.mu.Unlock()
		if lead < 0 {
			t.Fatal("no leader after 3 s")
		}
		const puts, size = 300, 256 << 10
		value := func(i int64) []byte { return bytes.Repeat([]byte{byte(i)}, size) }
		var next atomic.Int64
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for range 8 {
			wg.Go(func() {
				for i := next.Add(1); i <= puts; i = next.Add(1) {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					_, err := s.callWL(s.nodes[lead].proc, &pb.PutRequest{Key: fmt.Appendf(nil, "k%05d", i), Value: value(i)}, ctx)
					cancel()
					if err != nil {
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
		// Every node applies every put, past its slab.
		for begin := s.now(); ; time.Sleep(100 * time.Millisecond) {
			s.mu.Lock()
			want, behind := s.nodes[lead].proc.wl.applied, 0
			for _, n := range s.nodes {
				if n.proc == nil || n.proc.wl.applied < want {
					behind++
				}
			}
			s.mu.Unlock()
			if behind == 0 {
				break
			}
			if s.now()-begin > 300*Second {
				t.Fatalf("%d nodes did not apply the puts in 300 s", behind)
			}
		}
		t.Logf("%d puts of %d KiB applied on every node", puts, size>>10)
		for _, n := range s.nodes {
			for i := int64(1); i <= puts; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				res, err := s.callWL(n.proc, &pb.RangeRequest{Key: fmt.Appendf(nil, "k%05d", i), Serializable: true}, ctx)
				cancel()
				if err != nil {
					t.Fatalf("node %d, key %d: %v", n.idx+1, i, err)
				}
				kvs := res.(*pb.RangeResponse).GetKvs()
				if len(kvs) != 1 || !bytes.Equal(kvs[0].GetValue(), value(i)) {
					t.Fatalf("node %d, key %d: %d values, want its own", n.idx+1, i, len(kvs))
				}
			}
		}
	})
}
