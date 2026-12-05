package sim

import (
	"bytes"
	"fmt"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
// node that answered; NOSPACE stays definite.
func TestAMessagePastTheGRPCLimitIsDefinite(t *testing.T) {
	large := &pb.TxnRequest{Success: []*pb.RequestOp{putOp(&pb.PutRequest{Key: []byte("k"), Value: bytes.Repeat([]byte("v"), 3<<20)})}}
	small := &pb.DeleteRangeRequest{Key: []byte("/owner/"), RangeEnd: []byte("/owner0"), PrevKv: true}
	received := status.Error(codes.ResourceExhausted, "grpc: received message larger than max (3145761 vs. 2097152)")
	sending := status.Error(codes.ResourceExhausted, "grpc: trying to send message larger than max (3000000 vs. 2097152)")
	const limit = 2 << 20 // etcd's 1.5 MiB and 512 KiB
	valueSort := status.Error(codes.ResourceExhausted, "etcdserver: a range sorted by value is refused past one piece of its reply (2097152 bytes): the sort needs every value at once")
	for _, c := range []struct {
		name      string
		err       error
		ambiguous bool
	}{
		{"a request past the gRPC limit, refused unread", refusedUnread(large, received, limit), false},
		{"the same, wrapped by the bulk load", fmt.Errorf("bulk load: a Txn of 12 values: %w", refusedUnread(large, received, limit)), false},
		{"a reply past the limit, after a delete applied", refusedUnread(small, sending, limit), true},
		{"a range sorted by value refused inside a Txn that applied", refusedUnread(small, valueSort, limit), true},
		{"too many requests, for a large request", refusedUnread(large, rpctypes.ErrGRPCRequestTooManyRequests, limit), true},
		{"a request within the limit of the node that answered", refusedUnread(large, received, 4<<20), true},
		{"no space", rpctypes.ErrGRPCNoSpace, false},
		{"unavailable", status.Error(codes.Unavailable, "error reading from server: EOF"), true},
	} {
		if got := ambiguous(c.err); got != c.ambiguous {
			t.Errorf("%s: ambiguous %v, want %v", c.name, got, c.ambiguous)
		}
	}
}
