package sim

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestHeartbeatsPassASlowAppend is #553 in the simulator: the leader's
// links to both followers carry 16 KiB/s, and a put of 48 KiB through it
// takes about 3 s to reach each one, three election timeouts and within
// the request timeout of 7 s. Its
// heartbeats go on another connection, so the followers keep hearing from
// it: the put commits and the leader stays in office. With one connection
// a peer's heartbeats waited behind the append, the followers elected
// another leader, and the put was lost.
func TestHeartbeatsPassASlowAppend(t *testing.T) {
	if simrun.Drive(t, 553) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(553)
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
		var term uint64
		if lead >= 0 {
			term = s.nodes[lead].proc.wl.turn.Term
			for f := range s.nodes {
				if f == lead {
					continue
				}
				l := s.link(lead, f)
				l.netem, l.bw, l.hits = slow, 16<<10, 0
				l.netemUntil = s.now() + 60*Second
			}
		}
		s.mu.Unlock()
		if lead < 0 {
			t.Fatal("no leader after 3 s")
		}
		leader := s.nodes[lead]
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		if _, err := s.callWL(leader.proc, &pb.PutRequest{Key: []byte("big"), Value: make([]byte, 48<<10)}, ctx); err != nil {
			t.Fatalf("a put of 48 KiB through node %d on slow links: %v", leader.id, err)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if now := s.leaderIdx(); now != lead || leader.proc.wl.turn.Term != term {
			t.Fatalf("the leader changed from node %d at term %d to index %d at term %d while the append crossed the slow links", leader.id, term, now, leader.proc.wl.turn.Term)
		}
	})
}

// TestAFollowerOnASlowLinkCatchesUpInTime is #770 and #851 in the
// small: a follower that stopped comes back 2 MiB behind on a link from
// its leader of 256 KiB/s, while a client's linearizable reads through
// the leader run ReadIndex rounds, each a heartbeat it answers on the
// connection of heartbeats. Raft, probing the follower, sent its first
// append of 1 MiB again at each answer, and the copies queued behind each
// other on the slow link: the entries after them came seconds late, as a
// member that replaced a fenced node stopped applying after healing. The
// follower must catch up in about the 8 s its entries take on the link,
// while the reads go on: it tests the catch-up's time, not that each
// append goes once, which a small copy could fit in (#960's Astra
// review); internal/wl's lanes tests hold the copies back.
func TestAFollowerOnASlowLinkCatchesUpInTime(t *testing.T) {
	if simrun.Drive(t, 770) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(770)
		// The leader keeps the entries: a ring of 32 MiB holds them, and
		// the catch-up window, so the follower gets them, not a snapshot.
		cfg.Faults = Faults{DiskBudget: 64 << 20}
		cfg.Catchup = 1000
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
		f := (lead + 1) % 3
		behind := s.nodes[f]
		s.kill(behind)
		s.mu.Unlock()
		leader := s.nodes[lead]
		const puts, size, bw = 32, 64 << 10, 256 << 10
		for i := range puts {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_, err := s.callWL(leader.proc, &pb.PutRequest{Key: fmt.Appendf(nil, "k%02d", i), Value: make([]byte, size)}, ctx)
			cancel()
			if err != nil {
				t.Fatalf("put %d through node %d: %v", i, leader.id, err)
			}
		}
		s.mu.Lock()
		l := s.link(lead, f)
		l.netem, l.bw, l.hits = slow, bw, 0
		l.netemUntil = s.now() + 120*Second
		want := leader.proc.wl.applied
		s.mu.Unlock()
		// The linearizable reads run ReadIndex rounds on the leader, each a
		// heartbeat the follower answers: Raft's resends of its probe came
		// at those answers. A read may time out as the leader waits on the
		// follower; the test needs reads to go on, and counts both.
		stop := make(chan struct{})
		var reads, failed atomic.Int64
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				if _, err := s.callWL(leader.proc, &pb.RangeRequest{Key: []byte("k00")}, ctx); err != nil {
					failed.Add(1)
				} else {
					reads.Add(1)
				}
				cancel()
			}
		}()
		defer close(stop)
		begin := s.now()
		if err := s.start(behind); err != nil {
			t.Fatal(err)
		}
		// The entries take puts*size/bw on the link; half as long again
		// leaves room for the probe and the answers.
		limit := int64(puts*size/bw) * Second * 3 / 2
		for {
			s.mu.Lock()
			got := int64(0)
			if behind.proc != nil {
				got = int64(behind.proc.wl.applied)
			}
			d := s.now() - begin
			s.mu.Unlock()
			if got >= int64(want) {
				t.Logf("node %d applied to %d in %s, with %d reads on the leader done and %d failed", behind.id, got, seconds(d), reads.Load(), failed.Load())
				if reads.Load() == 0 {
					t.Fatal("no read was done on the leader: no ReadIndex round ran while the follower caught up")
				}
				return
			}
			if d > limit {
				t.Fatalf("node %d applied to %d of %d in %s on a link of %d KiB/s, past %s", behind.id, got, want, seconds(d), bw>>10, seconds(limit))
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
}
