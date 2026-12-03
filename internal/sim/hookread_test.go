package sim

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/djosh34/tigerstore/internal/simfs"
	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestAReadFaultArmedBeforeAnApplyIsNotTheHooks is #1023 in the simulator:
// a follower's disk is armed with EIO on its next read, and puts of one
// key at once apply on it, batched into one entry, with the third node
// down so that f applies them from a durable log. The hash the run checks
// each applied entry by read each change's record back: the entry's
// first state of the key was already in its history, its value only in
// the log, so the hook read the disk and took the fault. Its error went
// into the follower's hash, and the run failed with a divergence no store
// had, as seed 77 of TestMembershipFaults did on #1017. The hook hashes a
// value by its checksum now and reads nothing, so the fault stays the
// node's: the apply of puts reads nothing either.
func TestAReadFaultArmedBeforeAnApplyIsNotTheHooks(t *testing.T) {
	if simrun.Drive(t, 1023) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(1023)
		cfg.Faults = Faults{}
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
		put := func(v string) {
			t.Helper()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			s.mu.Lock()
			p := s.nodes[lead].proc
			s.mu.Unlock()
			if _, err := s.callWL(p, &pb.PutRequest{Key: []byte("k"), Value: []byte(v)}, ctx); err != nil {
				t.Errorf("put of %d bytes: %v", len(v), err)
			}
		}
		put("a")
		time.Sleep(time.Second)
		s.mu.Lock()
		// With the other follower down, the leader commits an entry only
		// once f's log holds it durably, so f applies it from a durable
		// log: a value its history names is read from the disk, not from
		// the stage.
		f := s.nodes[(lead+1)%len(s.nodes)]
		s.crash(s.nodes[(lead+2)%len(s.nodes)])
		d := f.disk
		took := ""
		d.Fault = func(op simfs.Op, name string) error {
			if op != simfs.OpRead {
				return nil
			}
			d.Fault = nil
			took = name
			return simfs.ErrIO
		}
		s.tracef("node %d: disk fault armed: EIO on the next read", f.id)
		s.mu.Unlock()
		// Puts of one key at once, which the leader batches into one
		// entry: the entry's first state of the key is in its history
		// before the entry ends, its value in the log. Values of 2 KiB
		// put it in a whole block of the log, which is read from the
		// disk once synced, not from the stage (wal.durableEnd).
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Go(func() { put(fmt.Sprint(i, strings.Repeat("b", 2<<10))) })
		}
		wg.Wait()
		time.Sleep(2 * time.Second)
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.err != nil {
			t.Fatal(s.err)
		}
		if took != "" {
			t.Fatalf("node %d's armed read went to %s while it applied the puts, which read nothing", f.id, took)
		}
		// The test shows the bug only if the follower applied an entry that
		// put k twice or more: with singletons, the old hook read nothing
		// either (#1027's review).
		most := 0
		for i := uint64(1); i <= f.proc.applied(); i++ {
			r, ok := s.log.get(i)
			if !ok || !r.known {
				continue
			}
			ops, err := wlOps(s.log.bytes(r))
			if err != nil {
				t.Fatal(err)
			}
			k := 0
			for _, op := range ops {
				if p, ok := op.(*pb.PutRequest); ok && string(p.Key) == "k" && len(p.Value) > 2<<10 {
					k++
				}
			}
			most = max(most, k)
		}
		if most < 2 {
			t.Fatalf("node %d applied no entry with two puts of k, at most %d: the test shows nothing", f.id, most)
		}
		t.Logf("node %d applied an entry with %d puts of k, its armed read untaken", f.id, most)
	})
}
