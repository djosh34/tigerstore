package sim

import (
	"fmt"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// A leader that catches up a lagging follower whose entries it let go
// keeps its leadership while its reads of the log are slow: its loop
// does not wait on them. On main, Raft's Step read each let-go entry back
// on the loop, and a leader stood 1.215 s in that pread behind
// checkpoints' writes until a follower won an election (#1060, #704).
// Here every read of the leader's log segments waits 4 s, past an
// election timeout, from the moment the follower starts again, and the
// page cache holds none of them (a read that must not wait misses).
func TestALeadersLoopKeepsItsLeadershipWhileALaggingFollowersEntriesAreSlowToRead(t *testing.T) {
	if simrun.Drive(t, 1060) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(1060)
		cfg.Faults = Faults{}
		cfg.heldEntries, cfg.Catchup = 1<<10, 1000
		s, err := newSim(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		for _, n := range s.nodes {
			if err := s.start(n); err != nil {
				t.Fatal(err)
			}
		}
		leader, term := waitOneLeader(t, s)
		var lagging *node
		s.mu.Lock()
		for _, n := range s.nodes {
			if n != leader {
				lagging = n
				break
			}
		}
		s.kill(lagging)
		s.mu.Unlock()
		for i := range 200 {
			req := &pb.PutRequest{Key: []byte(fmt.Sprintf("k%03d", i)), Value: make([]byte, 1024)}
			if _, err := s.call(leader, req, 10*Second); err != nil {
				t.Fatalf("put %d: %v", i, err)
			}
		}
		s.os.SetUncached(func() bool { return true })
		s.slowReads.Store(&slowReads{n: leader, until: time.Now().Add(4 * time.Second)})
		if err := s.start(lagging); err != nil {
			t.Fatal(err)
		}
		for end := time.Now().Add(6 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			s.mu.Lock()
			for _, n := range s.nodes {
				if p := n.proc; p != nil && p.wl != nil && (p.wl.turn.Term > term || p.leader() != 0 && p.leader() != leader.id) {
					lead, at := p.leader(), p.wl.turn.Term
					s.mu.Unlock()
					t.Fatalf("node %d names leader %d at term %d while leader %d at term %d caught up node %d on slow reads", n.id, lead, at, leader.id, term, lagging.id)
				}
			}
			s.mu.Unlock()
		}
		for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			s.mu.Lock()
			caught := lagging.proc != nil && lagging.proc.wl != nil && leader.proc != nil && lagging.proc.wl.turn.Applied >= leader.proc.wl.turn.Applied
			s.mu.Unlock()
			if caught {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d did not catch up within 60 s", lagging.id)
			}
		}
	})
}

// waitOneLeader waits until every node of s names one leader, and returns
// it and its term.
func waitOneLeader(t *testing.T, s *Sim) (*node, uint64) {
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		s.mu.Lock()
		if lead := s.leaderIdx(); lead >= 0 {
			l := s.nodes[lead]
			named := 0
			for _, n := range s.nodes {
				if n.proc != nil && n.proc.wl != nil && n.proc.leader() == l.id && n.proc.wl.turn.Term == l.proc.wl.turn.Term {
					named++
				}
			}
			if named == len(s.nodes) {
				term := l.proc.wl.turn.Term
				s.mu.Unlock()
				return l, term
			}
		}
		s.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("the nodes did not all name one leader within 10 s")
		}
	}
}
