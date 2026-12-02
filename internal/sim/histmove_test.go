package sim

import (
	"context"
	"fmt"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestTheHistoryMovesOnEveryNode forces a move of every node's history
// table (wl's histmove.go, #1036's ruling (b)): 200 keys, each put ten
// times, then a compaction at the eighth round's revision. Each node's
// trim frees more than a quarter of its history, and it moves the rest
// down. Every key must then read back, through every node, its value at
// the compacted revision and at each round after, through the moved
// chains.
func TestTheHistoryMovesOnEveryNode(t *testing.T) {
	if simrun.Drive(t, 1036) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(1036)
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
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		call := func(n *node, req proto.Message) proto.Message {
			t.Helper()
			for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(200 * time.Millisecond) {
				cctx, ccancel := context.WithTimeout(ctx, 2*time.Second)
				resp, err := s.callWL(n.proc, req, cctx)
				ccancel()
				if err == nil {
					return resp
				}
				if time.Now().After(deadline) {
					t.Fatalf("%T through node %d: %v", req, n.id, err)
				}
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
		const keys, rounds, from = 200, 10, 8
		key := func(i int) []byte { return fmt.Appendf(nil, "/hist/%03d", i) }
		revs := make([]int64, rounds)
		for r := range rounds {
			for i := range keys {
				p := call(leader, &pb.PutRequest{Key: key(i), Value: fmt.Appendf(nil, "r%d-v%d", r, i)}).(*pb.PutResponse)
				revs[r] = p.Header.Revision
			}
		}
		movesOf := func() []uint64 {
			s.mu.Lock()
			defer s.mu.Unlock()
			var m []uint64
			for _, nd := range s.nodes {
				m = append(m, nd.proc.wl.turn.HistMoves)
			}
			return m
		}
		before := movesOf()
		call(leader, &pb.CompactionRequest{Revision: revs[from-1]})
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			now, moved := movesOf(), 0
			for i := range now {
				if now[i] > before[i] {
					moved++
				}
			}
			if moved == len(s.nodes) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("the nodes' history moves went from %v to %v after the compaction: want each node's to grow", before, now)
			}
		}
		for _, nd := range s.nodes {
			for r := from - 1; r < rounds; r++ {
				res := call(nd, &pb.RangeRequest{Key: []byte("/hist/"), RangeEnd: []byte("/hist0"), Revision: revs[r], Serializable: true}).(*pb.RangeResponse)
				if len(res.Kvs) != keys {
					t.Fatalf("node %d reads %d keys at round %d's revision, want %d", nd.id, len(res.Kvs), r, keys)
				}
				for i, kv := range res.Kvs {
					// At round r's revision, the keys up to the last one
					// that round put hold round r's value; the round
					// writes them in order, so all of them do.
					if want := fmt.Sprintf("r%d-v%d", r, i); string(kv.Value) != want {
						t.Fatalf("node %d reads %s = %q at round %d's revision, want %q", nd.id, kv.Key, kv.Value, r, want)
					}
				}
			}
		}
	})
}
