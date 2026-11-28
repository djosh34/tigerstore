package wl

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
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

// TestAManyOpTxnPastTheQuotaIsRefused is #968's review: the quota let a
// Txn in without reading it when its bytes and the metadata of 128
// operations fit, etcd's default --max-txn-ops. With --max-txn-ops 10000,
// a Txn of 10000 small puts is about 140 KB on the wire and about 2.6 MB
// of etcd's cost: past a quota of 1 MiB, etcd refuses it with NOSPACE.
func TestAManyOpTxnPastTheQuotaIsRefused(t *testing.T) {
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) { c.MaxTxnOps, c.QuotaBackendBytes = 10000, 1<<20 }
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var ops []clientv3.Op
	for i := range 10000 {
		ops = append(ops, clientv3.OpPut(fmt.Sprintf("/q/%04d", i), ""))
	}
	if _, err := c.Txn(ctx).Then(ops...).Commit(); !errors.Is(err, rpctypes.ErrNoSpace) {
		t.Fatalf("a Txn of 10000 puts, about 2.6 MB of etcd's cost, past a quota of 1 MiB: %v; want %v", err, rpctypes.ErrNoSpace)
	}
}

// TestAWatchSplitsFragmentsAtEtcdsLimit is #968's review: etcd's watch
// splits a fragmented response at --max-request-bytes and gRPC's 512 KiB
// overhead (MaxRequestBytesWithOverhead), and wl split it at
// --max-request-bytes alone. Three events of 800 KiB come as two then one
// (1.6 MiB, then past 2 MiB), not one by one.
func TestAWatchSplitsFragmentsAtEtcdsLimit(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var first int64
	for i := range 3 {
		r, err := c.Put(ctx, fmt.Sprintf("/frag/%d", i), strings.Repeat("v", 800<<10))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = r.Header.Revision
		}
	}
	w, err := etcdpb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Send(&etcdpb.WatchRequest{RequestUnion: &etcdpb.WatchRequest_CreateRequest{CreateRequest: &etcdpb.WatchCreateRequest{
		Key: []byte("/frag/"), RangeEnd: []byte("/frag0"), StartRevision: first, Fragment: true,
	}}}); err != nil {
		t.Fatal(err)
	}
	var got []string
	for events := 0; events < 3; {
		r, err := w.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if r.Created {
			continue
		}
		events += len(r.Events)
		got = append(got, fmt.Sprintf("%d events, fragment %v", len(r.Events), r.Fragment))
	}
	if want := []string{"2 events, fragment true", "1 events, fragment false"}; !slices.Equal(got, want) {
		t.Fatalf("three events of 800 KiB came as %q; want %q", got, want)
	}
}
