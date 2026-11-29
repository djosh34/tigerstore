package sim

import (
	"context"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/djosh34/tigerstore/internal/simfs"
	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestAReadFaultArmedBeforeAnApplyIsNotTheHooks is #1023 in the simulator:
// a follower's disk is armed with EIO on its next read, and a put applies
// on it. The hash the run checks each applied entry by read the put's
// record back, which the budget had let go to the log, so the hook took
// the fault: its error went into the follower's hash, and the run failed
// with a divergence no store had, as seed 77 of TestMembershipFaults did
// on #1017. The hook hashes a value by its checksum now and reads nothing,
// so the fault stays the node's.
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
		put := func(v string) {
			t.Helper()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			s.mu.Lock()
			p := s.nodes[lead].proc
			s.mu.Unlock()
			if _, err := s.callWL(p, &pb.PutRequest{Key: []byte("k"), Value: []byte(v)}, ctx); err != nil {
				t.Fatalf("put %s: %v", v, err)
			}
		}
		put("a")
		time.Sleep(time.Second)
		s.mu.Lock()
		f := s.nodes[(lead+1)%len(s.nodes)]
		d := f.disk
		d.Fault = func(op simfs.Op, name string) error {
			if op != simfs.OpRead {
				return nil
			}
			d.Fault = nil
			return simfs.ErrIO
		}
		s.tracef("node %d: disk fault armed: EIO on the next read", f.id)
		s.mu.Unlock()
		put("b")
		time.Sleep(2 * time.Second)
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.err != nil {
			t.Fatal(s.err)
		}
	})
}
