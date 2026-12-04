package wl

import (
	"context"
	"errors"
	"fmt"
	"math"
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
	// etcd's longest request ID, 10 bytes, as the difftest's etcd sends.
	id := uint64(math.MaxUint64)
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

// TestADowngradeIsSizedByWhatItLogs is #952's item 3: etcd logs what a
// downgrade decides, the target minor version of an ENABLE and that a
// CANCEL cancels, not its message. wl sized the whole message, and refused
// a CANCEL with a long Version as too large; then, with the size check
// gone, logged an ENABLE with a prerelease of any length as it came, which
// filled a small ring (#988's review). Both are taken, and a put after.
func TestADowngradeIsSizedByWhatItLogs(t *testing.T) {
	tc := halfRingCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := c.Downgrade(ctx, clientv3.DowngradeEnable, "3.6.0-"+strings.Repeat("a", 300<<10)); err != nil {
		t.Fatalf("an ENABLE with a prerelease of 300 KiB, on a ring of 128 KiB: %v; want it taken", err)
	}
	if _, err := c.Put(ctx, "/after-enable", "v"); err != nil {
		t.Fatalf("a put after the ENABLE: %v", err)
	}
	if _, err := c.Downgrade(ctx, clientv3.DowngradeCancel, strings.Repeat("9", 70<<10)); err != nil {
		t.Fatalf("a CANCEL with a Version of 70 KiB, past the limit of 64 KiB: %v; want it taken", err)
	}
}

// TestAnAuthRequestIsSizedAsEtcdReplicatesIt is #952's item 2 for auth
// requests (#988's review): etcd refuses one whose InternalRaftRequest
// passes the limit, with its header's ID of the member's width, and the
// client certificate's name and auth revision. wl counted a 10-byte ID. A
// RoleAdd whose request is the limit exactly is taken, one a byte larger
// refused.
func TestAnAuthRequestIsSizedAsEtcdReplicatesIt(t *testing.T) {
	tc := halfRingCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	limit := int(ringMinSegs * segSize / 2)
	id := uint64(math.MaxUint64) // etcd's longest request ID, 10 bytes
	sized := func(name int) int {
		return proto.Size(&etcdpb.InternalRaftRequest{
			Header:      &etcdpb.RequestHeader{ID: id, Username: "node", AuthRevision: 1}, // the test certificate's name,
			AuthRoleAdd: &etcdpb.AuthRoleAddRequest{Name: strings.Repeat("r", name)},
		})
	}
	name := limit - 64
	for sized(name) < limit {
		name++
	}
	if sized(name) != limit {
		name--
		if sized(name) != limit {
			t.Fatalf("no role name makes the request %d bytes", limit)
		}
	}
	if _, err := c.RoleAdd(ctx, strings.Repeat("r", name)); err != nil {
		t.Errorf("a RoleAdd of %d bytes as etcd replicates it, the limit: %v", limit, err)
	}
	if _, err := c.RoleAdd(ctx, strings.Repeat("s", name+1)); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a RoleAdd of %d bytes as etcd replicates it, past the limit of %d: %v; want %v", sized(name+1), limit, err, rpctypes.ErrRequestTooLarge)
	}
}

// TestAMemberChangeIsBoundedByTheRing is #952's item 4: etcd checks a
// member change against no request limit, only gRPC's, and wl matches it
// (#988's review): a learner's 20 KiB of peer URLs is taken past a
// --max-request-bytes of 16 KiB. The log's ring still bounds one, at half
// of it, so that no change outgrows it: 65 KiB on a ring of 128 KiB is
// refused as too large. No test covered either.
func TestAMemberChangeIsBoundedByTheRing(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.logRing = ringMinSegs * segSize
		tc.config = func(c *Config) { c.MaxRequestBytes = 16 << 10 }
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	urls := func(size int) []string {
		var out []string
		for i := 0; len(strings.Join(out, "")) < size; i++ {
			out = append(out, fmt.Sprintf("https://10.%d.%d.%d:2380", i>>16&255, i>>8&255, i&255))
		}
		return out
	}
	if _, err := c.MemberAddAsLearner(ctx, urls(20<<10)); err != nil {
		t.Errorf("a learner of 20 KiB of peer URLs, past a --max-request-bytes of 16 KiB: %v; want it taken, as etcd takes it", err)
	}
	if _, err := c.MemberUpdate(ctx, tc.ids[0], urls(65<<10)); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a MemberUpdate of 65 KiB of peer URLs, past half the ring of 128 KiB: %v; want %v", err, rpctypes.ErrRequestTooLarge)
	}
}

// TestACertClientIsSizedWithTheAuthRevision is #952's item 5: with auth
// off and --client-cert-auth, etcd's AuthInfoFromTLS puts the client
// certificate's name in a write's header with the auth store's revision,
// whatever it reached, not 1. wl counted 1. With the revision past 127, two
// bytes, a put whose request is the limit exactly is taken, and one a byte
// larger refused.
func TestACertClientIsSizedWithTheAuthRevision(t *testing.T) {
	tc := halfRingCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// Each role added is an auth change: the revision passes 127.
	for i := range 130 {
		if _, err := c.RoleAdd(ctx, fmt.Sprintf("r%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	st, err := c.AuthStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.Enabled || st.AuthRevision < 128 {
		t.Fatalf("auth on %v at revision %d; want it off past 127", st.Enabled, st.AuthRevision)
	}
	limit := int(ringMinSegs * segSize / 2)
	id := uint64(math.MaxUint64) // etcd's longest request ID, 10 bytes
	sized := func(key string, value int) int {
		return proto.Size(&etcdpb.InternalRaftRequest{
			Header: &etcdpb.RequestHeader{ID: id, Username: "node", AuthRevision: st.AuthRevision}, // the test certificate's name
			Put:    &etcdpb.PutRequest{Key: []byte(key), Value: make([]byte, value)},
		})
	}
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
	if _, err := c.Put(ctx, key, string(make([]byte, v))); err != nil {
		t.Errorf("a put of %d bytes as etcd replicates it, the limit, at auth revision %d: %v", limit, st.AuthRevision, err)
	}
	if _, err := c.Put(ctx, key, string(make([]byte, v+1))); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a put of %d bytes as etcd replicates it, past the limit of %d, at auth revision %d: %v; want %v", sized(key, v+1), limit, st.AuthRevision, err, rpctypes.ErrRequestTooLarge)
	}
}
