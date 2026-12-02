package sim

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestTheKeyArenaMovesOnEveryNode forces a move of every node's key arena
// (wl's arena.go, #998): 2,000 keys, three in four of them in a prefix of
// their own that one DeleteRange removes, then a compaction past its
// revision. Each node's trim then frees more than a quarter of its arena,
// and the apply moves it down. The kept keys, which now lie at new places,
// must read back through every node with their values, and in order.
func TestTheKeyArenaMovesOnEveryNode(t *testing.T) {
	if simrun.Drive(t, 998) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(998)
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
		const n = 2000
		key := func(i int) []byte {
			if i%4 == 0 {
				return fmt.Appendf(nil, "/arena/keep/%04d", i)
			}
			return fmt.Appendf(nil, "/arena/gone/%04d", i)
		}
		for i := range n {
			call(leader, &pb.PutRequest{Key: key(i), Value: fmt.Appendf(nil, "v%d", i)})
		}
		del := call(leader, &pb.DeleteRangeRequest{Key: []byte("/arena/gone/"), RangeEnd: []byte("/arena/gone0")}).(*pb.DeleteRangeResponse)
		if del.Deleted != n*3/4 {
			t.Fatalf("the delete took %d keys, want %d", del.Deleted, n*3/4)
		}
		movesOf := func() []uint64 {
			s.mu.Lock()
			defer s.mu.Unlock()
			var m []uint64
			for _, nd := range s.nodes {
				m = append(m, nd.proc.wl.turn.ArenaMoves)
			}
			return m
		}
		before := movesOf()
		// The compaction goes past the delete's revision: the changes at
		// the compacted revision itself stay, and with them their keys.
		after := call(leader, &pb.PutRequest{Key: []byte("/after"), Value: []byte("x")}).(*pb.PutResponse)
		call(leader, &pb.CompactionRequest{Revision: after.Header.Revision})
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
				t.Fatalf("the nodes' arena moves went from %v to %v after the compaction: want each node's to grow", before, now)
			}
		}
		for _, nd := range s.nodes {
			r := call(nd, &pb.RangeRequest{Key: []byte("/arena/"), RangeEnd: []byte("/arena0"), Serializable: true}).(*pb.RangeResponse)
			if len(r.Kvs) != n/4 {
				t.Fatalf("node %d reads %d keys under /arena/, want %d", nd.id, len(r.Kvs), n/4)
			}
			for j, kv := range r.Kvs {
				i := 4 * j
				if !bytes.Equal(kv.Key, key(i)) || string(kv.Value) != fmt.Sprintf("v%d", i) {
					t.Fatalf("node %d reads %q = %q at %d, want %q = v%d", nd.id, kv.Key, kv.Value, j, key(i), i)
				}
			}
		}
	})
}
