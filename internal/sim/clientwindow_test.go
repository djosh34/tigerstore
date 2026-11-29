package sim

import (
	"context"
	"fmt"
	"math"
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

// A client's link holds clientWindow; a peer's holds sendBuffer until the
// run healed, as its faults need, and clientWindow after it.
func TestTheWindowOfALink(t *testing.T) {
	s := &Sim{links: make([][]link, 3)}
	peer, client := &conn{s: s, from: 0, to: 1}, &conn{s: s, from: 3, to: 1}
	if got := peer.window(); got != sendBuffer {
		t.Fatalf("a peer link before healing holds %d, want sendBuffer %d", got, sendBuffer)
	}
	if got := client.window(); got != clientWindow {
		t.Fatalf("a client link holds %d, want %d", got, clientWindow)
	}
	s.healed = true
	if got := peer.window(); got != clientWindow {
		t.Fatalf("a peer link after healing holds %d, want %d", got, clientWindow)
	}
}
