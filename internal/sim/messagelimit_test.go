package sim

import (
	"fmt"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestAMessagePastTheGRPCLimitIsDefinite checks how a call refused with
// ResourceExhausted is recorded (#1015): gRPC's refusal of a message past
// its limit is answered before the request is read, so it is definite,
// also as the bulk load wraps it; etcd's "too many requests", the same code,
// stays possibly applied and retried; NOSPACE stays definite.
func TestAMessagePastTheGRPCLimitIsDefinite(t *testing.T) {
	larger := status.Error(codes.ResourceExhausted, "grpc: received message larger than max (3146016 vs. 2097152)")
	for _, c := range []struct {
		name      string
		err       error
		ambiguous bool
	}{
		{"larger than the gRPC limit", larger, false},
		{"larger than the gRPC limit, wrapped", fmt.Errorf("bulk load: a Txn of 12 values: %w", larger), false},
		{"too many requests", rpctypes.ErrGRPCRequestTooManyRequests, true},
		{"no space", rpctypes.ErrGRPCNoSpace, false},
		{"unavailable", status.Error(codes.Unavailable, "error reading from server: EOF"), true},
	} {
		if got := ambiguous(c.err); got != c.ambiguous {
			t.Errorf("%s: ambiguous %v, want %v", c.name, got, c.ambiguous)
		}
	}
}
