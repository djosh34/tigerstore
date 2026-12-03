package sim

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestALargeReadFitsTheClientTimeout is #925 in the small: a read of
// the whole keyspace, 48 MiB of values, through a follower must answer
// within the client's timeout of 3 s. A client link of sendBuffer moved
// 2 KiB per link delay, about 12 MB/s at this run's delays, and the read
// timed out, as TestAgedBulk seed 1's did over 160 MB after
// healing. A real network moves it in milliseconds (clientWindow).
func TestALargeReadFitsTheClientTimeout(t *testing.T) {
	if simrun.Drive(t, 925) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(925)
		cfg.Faults = Faults{DiskBudget: 128 << 20} // a ring of 64 MiB holds the puts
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
		leader, follower := s.nodes[lead], s.nodes[(lead+1)%3]
		const puts, size = 96, 512 << 10
		for i := range puts {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_, err := s.callWL(leader.proc, &pb.PutRequest{Key: fmt.Appendf(nil, "/bulk/%02d", i), Value: make([]byte, size)}, ctx)
			cancel()
			if err != nil {
				t.Fatalf("put %d through node %d: %v", i, leader.id, err)
			}
		}
		// The follower applies every put first: the read then waits on
		// nothing but its reply (peer links keep sendBuffer).
		for {
			s.mu.Lock()
			behind := follower.proc.wl.applied < leader.proc.wl.applied
			s.mu.Unlock()
			if !behind {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		// #925's read came 7.5 s after healing: the run has healed.
		s.mu.Lock()
		s.healed = true
		s.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.ClientTimeout))
		defer cancel()
		begin := s.now()
		// As a fork's read of every key takes it (callWL).
		resp, err := pb.NewKVClient(follower.proc.wl.conn).Range(ctx, &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}}, grpc.MaxCallRecvMsgSize(math.MaxInt32))
		if err != nil {
			t.Fatalf("a read of %d MiB through node %d: %v after %s", puts*size>>20, follower.id, err, seconds(s.now()-begin))
		}
		if got := len(resp.GetKvs()); got != puts {
			t.Fatalf("the read returned %d keys, want %d", got, puts)
		}
		t.Logf("a read of %d MiB through node %d took %s", puts*size>>20, follower.id, seconds(s.now()-begin))
	})
}

// A link, a client's or a peer's, holds sendBuffer until the run healed,
// as its faults need, and clientWindow after it.
func TestTheWindowOfALink(t *testing.T) {
	s := &Sim{links: make([][]link, 3)}
	for _, c := range []*conn{{s: s, from: 0, to: 1}, {s: s, from: 3, to: 1}} {
		s.healed = false
		if got := c.window(); got != sendBuffer {
			t.Fatalf("link %d->%d before healing holds %d, want sendBuffer %d", c.from, c.to, got, sendBuffer)
		}
		s.healed = true
		if got := c.window(); got != clientWindow {
			t.Fatalf("link %d->%d after healing holds %d, want %d", c.from, c.to, got, clientWindow)
		}
	}
}

// TestASlowClientLinkLeavesNoBacklogPastHealing: a client link from the
// leader slowed to 8 KiB/s two seconds before healing, while reads of
// 32 KiB pile up on it, must not hold a read after healing past the
// client's timeout. With a client's window of 4 MiB before healing the
// node queued every reply on the slow link, and the read after healing
// waited behind them for many seconds (#1004's review): the window is
// large only once the run healed, so the slow link holds a few KiB.
func TestASlowClientLinkLeavesNoBacklogPastHealing(t *testing.T) {
	if simrun.Drive(t, 1004) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(1004)
		cfg.Faults = Faults{DiskBudget: 64 << 20}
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
		leader := s.nodes[lead]
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err = s.callWL(leader.proc, &pb.PutRequest{Key: []byte("k"), Value: make([]byte, 32<<10)}, ctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		l := s.link(lead, len(s.links))
		l.netem, l.bw, l.hits = slow, 8<<10, 0
		l.netemUntil = s.now() + 2*Second
		healAt := l.netemUntil
		s.mu.Unlock()
		// Reads pile up on the slow link; each gives up after a second.
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_, _ = s.callWL(leader.proc, &pb.RangeRequest{Key: []byte("k")}, ctx)
			})
		}
		wg.Wait()
		time.Sleep(time.Duration(healAt - s.now()))
		s.mu.Lock()
		s.healed = true
		s.mu.Unlock()
		ctx, cancel = context.WithTimeout(context.Background(), time.Duration(cfg.ClientTimeout))
		defer cancel()
		begin := s.now()
		if _, err := s.callWL(leader.proc, &pb.RangeRequest{Key: []byte("k")}, ctx); err != nil {
			t.Fatalf("a read after healing: %v after %s", err, seconds(s.now()-begin))
		}
		t.Logf("a read after healing took %s", seconds(s.now()-begin))
	})
}
