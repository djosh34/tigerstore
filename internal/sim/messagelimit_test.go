package sim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestAMessagePastTheGRPCLimitIsDefinite checks how a call refused with
// ResourceExhausted is recorded (#1015). A node refuses a request whose
// message passes its gRPC limit before reading it, so callWL's refusal of
// it (refusedUnread) is definite, also as the bulk load wraps it. The same
// code with no etcd error also answers a write that applied but whose reply
// passes the limit: "trying to send message larger than max" (a DeleteRange
// with prev_kv, a Txn) and a range sorted by value inside a Txn. Those come
// for requests within the limit and stay possibly applied, as does
// "too many requests", and the refusal of a request within the limit of the
// node that answered, or of exactly its limit, which the node reads (wl's
// h2.go refuses one past it); NOSPACE stays definite.
func TestAMessagePastTheGRPCLimitIsDefinite(t *testing.T) {
	const limit = 2 << 20 // etcd's 1.5 MiB and 512 KiB
	large := proto.Size(&pb.TxnRequest{Success: []*pb.RequestOp{putOp(&pb.PutRequest{Key: []byte("k"), Value: bytes.Repeat([]byte("v"), 3<<20)})}})
	deleteSize := proto.Size(&pb.DeleteRangeRequest{Key: []byte("/owner/"), RangeEnd: []byte("/owner0"), PrevKv: true})
	txnSize := proto.Size(&pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("/owner/"), RangeEnd: []byte("/owner0"), SortTarget: pb.RangeRequest_VALUE, SortOrder: pb.RangeRequest_ASCEND}}}}})
	received := status.Error(codes.ResourceExhausted, fmt.Sprintf("grpc: received message larger than max (%d vs. %d)", large, limit))
	sending := status.Error(codes.ResourceExhausted, "grpc: trying to send message larger than max (3000000 vs. 2097152)")
	valueSort := status.Error(codes.ResourceExhausted, "etcdserver: a range sorted by value is refused past one piece of its reply (2097152 bytes): the sort needs every value at once")
	for _, c := range []struct {
		name      string
		err       error
		ambiguous bool
	}{
		{"a request past the gRPC limit, refused unread", refusedUnread(large, received, limit), false},
		{"the same, wrapped by the bulk load", fmt.Errorf("bulk load: a Txn of 12 values: %w", refusedUnread(large, received, limit)), false},
		{"a reply past the limit, after a delete applied", refusedUnread(deleteSize, sending, limit), true},
		{"a range sorted by value refused inside a Txn that applied", refusedUnread(txnSize, valueSort, limit), true},
		{"too many requests, for a large request", refusedUnread(large, rpctypes.ErrGRPCRequestTooManyRequests, limit), true},
		{"a request within the limit of the node that answered", refusedUnread(large, received, 4<<20), true},
		{"a request of exactly the limit of the node that answered", refusedUnread(limit, received, limit), true},
		{"no space", rpctypes.ErrGRPCNoSpace, false},
		{"unavailable", status.Error(codes.Unavailable, "error reading from server: EOF"), true},
	} {
		if got := ambiguous(c.err); got != c.ambiguous {
			t.Errorf("%s: ambiguous %v, want %v", c.name, got, c.ambiguous)
		}
	}
}

// TestBothClientsFindTheNodesGRPCLimit sends a Put whose message is the
// gRPC limit of DefaultConfig's nodes (Sim.grpcLimit: their request limit,
// 53,158 bytes on a ring of 128 KiB, and 512 KiB), and one a byte larger,
// to a node, through callWL and through clientv3 (callV3), as the run's
// two kinds of client call (#1022's review: Astra 1 and 3). At the limit
// the node reads it and refuses it as too large for its request limit, an
// etcd error, not unread; a byte past it the node refuses it unread
// (messageTooLarge). Both clients record both refusals as definite. Before,
// callV3 recorded both as possibly applied: it classified no refusal
// unread, and mapped no clientv3 "request is too large" back to the
// server's. With a limit without the 512 KiB the node takes a Put past it
// for its request limit, and none is refused unread. Whether a refusal of
// exactly the limit counts as unread, the node never sends one: the row of
// TestAMessagePastTheGRPCLimitIsDefinite checks that classification.
func TestBothClientsFindTheNodesGRPCLimit(t *testing.T) {
	if simrun.Drive(t, 1022) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(1022)
		cfg.Faults = Faults{DiskBudget: cfg.Faults.DiskBudget}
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
		var p *proc
		if lead >= 0 {
			p = s.nodes[lead].proc
		}
		s.mu.Unlock()
		if lead < 0 {
			t.Fatal("no leader after 3 s")
		}
		limit := s.grpcLimit()
		if limit != 53158+512<<10 {
			t.Errorf("the gRPC limit on a ring of 128 KiB is %d, want 577446", limit)
		}
		// put is a Put whose message is size bytes.
		put := func(size int) *pb.PutRequest {
			r := &pb.PutRequest{Key: []byte("k"), Value: make([]byte, size)}
			for proto.Size(r) > size {
				r.Value = r.Value[:len(r.Value)-1]
			}
			if proto.Size(r) != size {
				t.Fatalf("no Put is %d bytes", size)
			}
			return r
		}
		c := &client{sim: s, node: lead}
		if err := c.newV3(); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.closeV3() }()
		for _, size := range []int{limit, limit + 1} {
			req := put(size)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_, wlErr := s.callWL(p, req, ctx)
			cancel()
			_, v3Err := c.callV3(req)
			for _, call := range []struct {
				name string
				err  error
			}{{"callWL", wlErr}, {"callV3", v3Err}} {
				if size == limit {
					if !errors.Is(call.err, rpctypes.ErrGRPCRequestTooLarge) || messageTooLarge(call.err) || ambiguous(call.err) {
						t.Errorf("%s: a Put of %d bytes, the node's gRPC limit: %v (ambiguous %v); want it read and refused as too large, definite", call.name, size, call.err, ambiguous(call.err))
					}
					continue
				}
				if !messageTooLarge(call.err) || ambiguous(call.err) {
					t.Errorf("%s: a Put of %d bytes, a byte past the node's gRPC limit: %v (ambiguous %v); want it refused unread, definite", call.name, size, call.err, ambiguous(call.err))
				}
			}
		}
	})
}
