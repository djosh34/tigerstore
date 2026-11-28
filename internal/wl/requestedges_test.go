package wl

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"
)

// halfRingCluster is a one-node cluster whose requests are limited to
// half a ring of 128 KiB, 64 KiB, as TestARingTakesRequestsOfHalfItsSize's.
func halfRingCluster(t *testing.T) *testCluster {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	return newTestClusterOf(t, 1, func(tc *testCluster) { tc.logRing = ringMinSegs * segSize })
}

// TestAPutIsSizedAsEtcdReplicatesIt is #952's items 1 and 2: etcd refuses
// a put whose InternalRaftRequest passes the limit, with its header's ID,
// of the member's width, and the name and auth revision of a user known by
// its token. wl counted no token user's name and a 10-byte ID. A put whose
// request is the limit exactly is taken, and one a byte larger refused.
func TestAPutIsSizedAsEtcdReplicatesIt(t *testing.T) {
	tc := halfRingCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	user := strings.Repeat("u", 256)
	for _, step := range []func() error{
		func() error { _, err := c.UserAdd(ctx, user, "pw"); return err },
		func() error { _, err := c.UserGrantRole(ctx, user, "root"); return err },
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	enableAuth(t, ctx, c)
	u := tc.certClient(t, tc.endpoints[0], "x", user, "pw")
	st, err := u.AuthStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	limit := int(ringMinSegs * segSize / 2)
	// etcd's request IDs are the member ID's low 16 bits, then 48 bits
	// of time and count.
	id := uint64(uint16(tc.ids[0]))<<48 | (1<<48 - 1)
	sized := func(key string, value int) int {
		return proto.Size(&etcdpb.InternalRaftRequest{
			Header: &etcdpb.RequestHeader{ID: id, Username: user, AuthRevision: st.AuthRevision},
			Put:    &etcdpb.PutRequest{Key: []byte(key), Value: make([]byte, value)},
		})
	}
	// A key and a value whose request is the limit exactly: the length
	// prefixes grow by a byte at some sizes, so the key's length helps.
	key, v := "", 0
	for k := 1; k <= 4 && key == ""; k++ {
		for v = limit - 512; v < limit && sized(strings.Repeat("k", k), v) < limit; v++ {
		}
		if sized(strings.Repeat("k", k), v) == limit {
			key = strings.Repeat("k", k)
		}
	}
	if key == "" {
		t.Fatalf("no key and value make the request %d bytes", limit)
	}
	if _, err := u.Put(ctx, key, string(make([]byte, v))); err != nil {
		t.Errorf("a put of %d bytes as etcd replicates it, the limit: %v", limit, err)
	}
	if _, err := u.Put(ctx, key, string(make([]byte, v+1))); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a put of %d bytes as etcd replicates it, past the limit of %d: %v; want %v", sized(key, v+1), limit, err, rpctypes.ErrRequestTooLarge)
	}
}

// TestADowngradeCancelIsSizedByWhatItLogs is #952's item 3: etcd's
// CANCEL drops the request's Version and replicates only that it cancels.
// wl sized the whole message, and refused a CANCEL with a long Version as
// too large.
func TestADowngradeCancelIsSizedByWhatItLogs(t *testing.T) {
	tc := halfRingCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := c.Downgrade(ctx, clientv3.DowngradeEnable, "3.6"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Downgrade(ctx, clientv3.DowngradeCancel, strings.Repeat("9", 70<<10)); err != nil {
		t.Fatalf("a CANCEL with a Version of 70 KiB, past the limit of 64 KiB: %v; want it taken", err)
	}
}

// TestAMemberChangeIsSizedAsAWrite is #952's item 4: a membership change
// goes into the log as a write does, so one past the limit is refused as
// too large, before it could be a change larger than the ring. No test
// covered it.
func TestAMemberChangeIsSizedAsAWrite(t *testing.T) {
	tc := halfRingCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var urls []string
	for i := 0; len(strings.Join(urls, "")) < 65<<10; i++ {
		urls = append(urls, fmt.Sprintf("https://10.%d.%d.%d:2380", i>>16&255, i>>8&255, i&255))
	}
	if _, err := c.MemberAdd(ctx, urls); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a MemberAdd of %d peer URLs, past the limit of 64 KiB: %v; want %v", len(urls), err, rpctypes.ErrRequestTooLarge)
	}
	if _, err := c.MemberUpdate(ctx, tc.ids[0], urls); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a MemberUpdate of %d peer URLs, past the limit of 64 KiB: %v; want %v", len(urls), err, rpctypes.ErrRequestTooLarge)
	}
}
