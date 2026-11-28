package wl

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestTheRequestFlagsBindAsEtcds is #947: --max-txn-ops and
// --max-request-bytes were dropped, and wl took etcd's defaults whatever
// they said. With 5 operations and 64 KiB, as etcd: a Txn of 6 operations
// is refused, a put past 64 KiB is refused as too large, and a message
// past 64 KiB and gRPC's 512 KiB of overhead is refused before it is read.
func TestTheRequestFlagsBindAsEtcds(t *testing.T) {
	const limit = 64 << 10
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) { c.MaxRequestBytes, c.MaxTxnOps = limit, 5 }
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	puts := func(k int) []clientv3.Op {
		var ops []clientv3.Op
		for i := range k {
			ops = append(ops, clientv3.OpPut(fmt.Sprintf("/txn/%d", i), "v"))
		}
		return ops
	}
	if _, err := c.Txn(ctx).Then(puts(5)...).Commit(); err != nil {
		t.Errorf("a Txn of 5 operations: %v", err)
	}
	if _, err := c.Txn(ctx).Then(puts(6)...).Commit(); !errors.Is(err, rpctypes.ErrTooManyOps) {
		t.Errorf("a Txn of 6 operations: %v; want %v", err, rpctypes.ErrTooManyOps)
	}
	if _, err := c.Put(ctx, "/small", string(make([]byte, limit-1024))); err != nil {
		t.Errorf("a put under the limit: %v", err)
	}
	if _, err := c.Put(ctx, "/large", string(make([]byte, limit+1024))); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a put past the limit: %v; want %v", err, rpctypes.ErrRequestTooLarge)
	}
	if _, err := c.Put(ctx, "/huge", string(make([]byte, limit+grpcOverhead+1))); status.Code(err) != codes.ResourceExhausted {
		t.Errorf("a put past the limit and gRPC's overhead: %v; want ResourceExhausted", err)
	}
}
