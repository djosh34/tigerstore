package wl

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/authpb"
	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/membershippb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// halfRingCluster is a one-node cluster whose requests are limited to
// the largest a ring of 128 KiB takes (RingRequestLimit), as
// TestARingTakesRequestsUpToItsLimit's.
func halfRingCluster(t *testing.T) *testCluster {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	return newTestClusterOf(t, 1, func(tc *testCluster) { tc.logRing = ringMinSegs * segSize })
}

// TestAPutIsSizedAsEtcdReplicatesIt is #952's item 1: etcd refuses a put
// whose InternalRaftRequest passes the limit, with its header's ID, 10
// bytes as the difftest's etcd sends (requestID), and the name and auth
// revision of a user known by its token. wl counted no token user's name.
// A put whose request is the limit exactly is taken, and one a byte larger
// refused.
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
	limit := RingRequestLimit(ringMinSegs * segSize)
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
	if _, err := c.Downgrade(ctx, clientv3.DowngradeCancel, strings.Repeat("9", 300<<10)); err != nil {
		t.Fatalf("a CANCEL with a Version of 300 KiB, past the ring of 128 KiB: %v; want it taken", err)
	}
	if _, err := c.Put(ctx, "/after-cancel", "v"); err != nil {
		t.Fatalf("a put after the CANCEL: %v", err)
	}
}

// TestAnAuthRequestIsSizedAsEtcdReplicatesIt is #952's item 2 for auth
// requests (#988's review): etcd refuses one whose InternalRaftRequest
// passes the limit, with its header's ID, 10 bytes (requestID), and the
// client certificate's name and auth revision. It held on main too, and
// failed with the ID counted at the member's width (d6d4f3b0). A RoleAdd
// whose request is the limit exactly is taken, one a byte larger refused.
func TestAnAuthRequestIsSizedAsEtcdReplicatesIt(t *testing.T) {
	tc := halfRingCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	limit := RingRequestLimit(ringMinSegs * segSize)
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
	if _, err := c.MemberAddAsLearner(ctx, peerURLs(0, 20<<10)); err != nil {
		t.Errorf("a learner of 20 KiB of peer URLs, past a --max-request-bytes of 16 KiB: %v; want it taken, as etcd takes it", err)
	}
	// Past what the ring of 128 KiB takes of a change, 32 KiB (#1090).
	// URLs no member has, so that only the size can refuse it.
	if _, err := c.MemberUpdate(ctx, tc.ids[0], peerURLs(1<<20, 65<<10)); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a MemberUpdate of 65 KiB of peer URLs, past what the ring of 128 KiB takes of a change: %v; want %v", err, rpctypes.ErrRequestTooLarge)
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
	limit := RingRequestLimit(ringMinSegs * segSize)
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

// TestAUserAddIsSizedWithTheRevisionAfterItsHash is #1089: etcd hashes a
// UserAdd's password, then builds its header from the caller as of the
// proposal. wl sized it with the auth revision from before the hash. A
// UserAdd from a certificate, the limit exactly at revision 127, is a
// byte past it at 128: with a role added while its hash runs, etcd
// refuses it as too large.
func TestAUserAddIsSizedWithTheRevisionAfterItsHash(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.logRing = ringMinSegs * segSize
		tc.config = func(c *Config) { c.BcryptCost = 14 } // a hash of about a second
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	st, err := c.AuthStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for rev := st.AuthRevision; rev < 127; rev++ {
		if _, err := c.RoleAdd(ctx, fmt.Sprintf("r%d", rev)); err != nil {
			t.Fatal(err)
		}
	}
	if st, err = c.AuthStatus(ctx); err != nil || st.AuthRevision != 127 {
		t.Fatalf("the auth status: %v, %v; want revision 127", st, err)
	}
	limit := RingRequestLimit(ringMinSegs * segSize)
	sized := func(name int, rev uint64) int {
		return proto.Size(&etcdpb.InternalRaftRequest{
			Header:      &etcdpb.RequestHeader{ID: math.MaxUint64, Username: "node", AuthRevision: rev},
			AuthUserAdd: &etcdpb.AuthUserAddRequest{Name: strings.Repeat("u", name), HashedPassword: strings.Repeat("h", 80), Options: &authpb.UserAddOptions{}},
		})
	}
	name := limit - 256
	for sized(name, 127) < limit {
		name++
	}
	if sized(name, 127) != limit || sized(name, 128) != limit+1 {
		t.Fatalf("no user name makes the request %d bytes at revision 127 and a byte more at 128", limit)
	}
	added := make(chan error, 1)
	go func() {
		_, err := c.UserAdd(ctx, strings.Repeat("u", name), "pw")
		added <- err
	}()
	time.Sleep(200 * time.Millisecond) // the UserAdd is in, its hash under way
	if _, err := c.RoleAdd(ctx, "while-hashing"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-added:
		t.Fatalf("the UserAdd was answered before the role added while its hash ran: %v", err)
	default:
	}
	if err := <-added; !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a UserAdd of %d bytes as etcd replicates it at revision 128, which the store reached while its hash ran, past the limit of %d: %v; want %v", limit+1, limit, err, rpctypes.ErrRequestTooLarge)
	}
}

// peerURLs are distinct peer URLs from the from'th on, size bytes of them
// at least.
func peerURLs(from, size int) []string {
	var out []string
	for i, n := from, 0; n < size; i++ {
		u := fmt.Sprintf("https://10.%d.%d.%d:2380", i>>16&255, i>>8&255, i&255)
		out, n = append(out, u), n+len(u)
	}
	return out
}

// longName is a client certificate's name of 300 bytes: with auth off and
// --client-cert-auth, etcd puts it in the header of every write it
// proposes (AuthInfoFromTLS).
var longName = strings.Repeat("c", 300)

// TestADowngradeIsSizedAsEtcdProposesIt is #988's review (Astra 1, Opus
// 2) and re-check (A, C): etcd proposes an ENABLE as an InternalRaftRequest
// of the caller's header and DowngradeInfoSet, the target "3.6.0", and
// refuses one past --max-request-bytes; wl sized none. The limit here is
// that request's size from a name of 300 bytes: an ENABLE from it is taken,
// and one from a name a byte longer refused. etcd answers a CANCEL with
// the cluster version whatever its proposal did, logging the error
// (downgradeCancel): one past the limit, with no downgrade on or with one,
// is answered so and leaves the downgrade as it was.
func TestADowngradeIsSizedAsEtcdProposesIt(t *testing.T) {
	sized := func(name string, d *membershippb.DowngradeInfoSetRequest) int {
		return proto.Size(&etcdpb.InternalRaftRequest{
			Header:           &etcdpb.RequestHeader{ID: math.MaxUint64, Username: name, AuthRevision: 1},
			DowngradeInfoSet: d,
		})
	}
	enable := &membershippb.DowngradeInfoSetRequest{Enabled: true, Ver: "3.6.0"}
	limit := sized(longName, enable)
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) { c.MaxRequestBytes = limit }
	})
	c := tc.client(t)
	at := tc.certClient(t, tc.endpoints[0], longName, "", "")
	past := tc.certClient(t, tc.endpoints[0], longName+"c", "", "")
	// A CANCEL from this name is past the limit too.
	cancelName := longName + strings.Repeat("c", 16)
	if sized(cancelName, &membershippb.DowngradeInfoSetRequest{}) <= limit {
		t.Fatalf("a CANCEL from a name of %d bytes stays under the limit of %d", len(cancelName), limit)
	}
	cancels := tc.certClient(t, tc.endpoints[0], cancelName, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	version := func(r *clientv3.DowngradeResponse) string {
		if r == nil {
			return ""
		}
		return r.Version
	}
	downgrading := func() bool {
		t.Helper()
		st, err := c.Status(ctx, tc.endpoints[0])
		if err != nil {
			t.Fatal(err)
		}
		return (*etcdpb.StatusResponse)(st).GetDowngradeInfo().GetEnabled()
	}
	if r, err := cancels.Downgrade(ctx, clientv3.DowngradeCancel, ""); err != nil || version(r) != "3.7" || downgrading() {
		t.Errorf("a CANCEL past the limit of %d, with no downgrade on: %v, version %q, downgrade on %v; want version 3.7, as etcd answers it, and none on", limit, err, version(r), downgrading())
	}
	if _, err := past.Downgrade(ctx, clientv3.DowngradeEnable, "3.6.0"); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("an ENABLE of %d bytes as etcd proposes it, past the limit of %d: %v; want %v", sized(longName+"c", enable), limit, err, rpctypes.ErrRequestTooLarge)
	}
	if _, err := at.Downgrade(ctx, clientv3.DowngradeEnable, "3.6.0"); err != nil || !downgrading() {
		t.Fatalf("an ENABLE of %d bytes as etcd proposes it, the limit: %v; want it taken", limit, err)
	}
	if r, err := cancels.Downgrade(ctx, clientv3.DowngradeCancel, ""); err != nil || version(r) != "3.6" || !downgrading() {
		t.Errorf("a CANCEL past the limit of %d, with a downgrade on: %v, version %q, downgrade on %v; want version 3.6, as etcd answers it, and the downgrade on", limit, err, version(r), downgrading())
	}
	// etcd answers the cluster version, which its monitor raises back only
	// later: never an empty one (#1093).
	if r, err := c.Downgrade(ctx, clientv3.DowngradeCancel, ""); err != nil || version(r) != "3.6" || downgrading() {
		t.Errorf("a CANCEL under the limit: %v, version %q, downgrade on %v; want it taken and version 3.6, as etcd answers it", err, version(r), downgrading())
	}
}

// TestALeaseKeepAliveIsNotSizedAsAProposal is #988's review (Opus 4):
// etcd renews a lease without proposing it (LeaseRenew), so no
// --max-request-bytes applies to a keepalive, only gRPC's limit. wl
// counted the caller's header, and refused a keepalive from a name of
// 300 bytes under a limit of 256. It renews it.
//
// TestAPaddedKeepAliveIsLoggedAsItsLease tests the limit itself.
func TestALeaseKeepAliveIsNotSizedAsAProposal(t *testing.T) {
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) { c.MaxRequestBytes = 256 }
	})
	c := tc.client(t)
	long := tc.certClient(t, tc.endpoints[0], longName, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	l, err := c.Grant(ctx, 60)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := long.KeepAliveOnce(ctx, l.ID); err != nil {
		t.Errorf("a keepalive from a name of 300 bytes, under a --max-request-bytes of 256: %v; want it renewed, as etcd renews it", err)
	}
}

// TestAMemberChangeCarriesNoHeader is #988's review (Astra 2, Opus 5):
// etcd proposes a member change as a ConfChange, with no header, so the
// caller's name adds nothing to it. wl counted the name against the
// ring's bound: a learner under the ring's bound for a change
// (memberChangeRoom), but not with a name of 300 bytes, was refused. It is
// taken.
func TestAMemberChangeCarriesNoHeader(t *testing.T) {
	tc := halfRingCluster(t)
	c := tc.client(t)
	long := tc.certClient(t, tc.endpoints[0], longName, "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// A leader first: raft drops a change proposed before it has one.
	if _, err := c.Put(ctx, "/ready", "v"); err != nil {
		t.Fatal(err)
	}
	limit := int(memberChangeRoom(ringMinSegs, segSize))
	// The most URLs whose change stays under the limit with no header:
	// its entry, the ConfChange, is the request and at most 100 bytes
	// more (#1090).
	var urls []string
	for {
		next := append(slices.Clip(urls), peerURLs(len(urls), 1)...)
		if m := proto.Size(&etcdpb.MemberAddRequest{PeerURLs: next, IsLearner: true}); raftRequestBytes(m, 0)+m+100 > limit {
			break
		}
		urls = next
	}
	m := proto.Size(&etcdpb.MemberAddRequest{PeerURLs: urls, IsLearner: true})
	if raftRequestBytes(m, 0)+m+len(longName) <= limit {
		t.Fatalf("a learner of %d bytes stays under the limit of %d with a name of %d bytes", m, limit, len(longName))
	}
	if _, err := long.MemberAddAsLearner(ctx, urls); err != nil {
		t.Errorf("a learner of %d bytes from a name of %d bytes, under the ring's bound, %d: %v; want it taken", m, len(longName), limit, err)
	}
}

// TestARawWriteIsCheckedForAuthFirst is #988's review (Opus 9): etcd
// checks that the caller may change members before anything else, and no
// size limit applies to a member change, so a user without the root role
// is refused one as not permitted, whatever its size. wl's size check runs
// after the auth check, which finds the caller's identity; before, a
// change past half the ring was refused as too large.
func TestARawWriteIsCheckedForAuthFirst(t *testing.T) {
	tc := halfRingCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := c.UserAdd(ctx, "u", "upw"); err != nil {
		t.Fatal(err)
	}
	enableAuth(t, ctx, c)
	u := tc.certClient(t, tc.endpoints[0], "x", "u", "upw")
	if _, err := u.MemberAddAsLearner(ctx, peerURLs(0, 65<<10)); !errors.Is(err, rpctypes.ErrPermissionDenied) {
		t.Errorf("a learner of 65 KiB of peer URLs, past half the ring, from a user without root: %v; want %v", err, rpctypes.ErrPermissionDenied)
	}
}

// TestAMalformedKeepAliveEndsItsStreamAfterTheAnswersBeforeIt is #1092:
// etcd takes a stream's messages one at a time, so it answers a good
// keepalive before it ends the stream on the next one's decode error. wl
// ended the stream as soon as it read the bad one, with the first still
// in the log, and its answer was never sent.
func TestAMalformedKeepAliveEndsItsStreamAfterTheAnswersBeforeIt(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	l, err := c.Grant(ctx, 60)
	if err != nil {
		t.Fatal(err)
	}
	ka, err := etcdpb.NewLeaseClient(c.ActiveConnection()).LeaseKeepAlive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	good := &etcdpb.LeaseKeepAliveRequest{ID: int64(l.ID)}
	bad := &etcdpb.LeaseKeepAliveRequest{ID: int64(l.ID)}
	bad.ProtoReflect().SetUnknown(protoreflect.RawFields([]byte{0x08, 0xff})) // a varint cut short
	for _, req := range []*etcdpb.LeaseKeepAliveRequest{good, bad, good} {
		if err := ka.Send(req); err != nil {
			t.Fatal(err)
		}
	}
	if r, err := ka.Recv(); err != nil || r.GetTTL() <= 0 {
		t.Fatalf("a keepalive with a malformed one behind it: TTL %d, %v; want its answer first, as etcd sends it", r.GetTTL(), err)
	}
	if r, err := ka.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("after a malformed keepalive: %v, %v; want the stream ended as a bad request", r, err)
	}
}

// TestAPaddedKeepAliveIsLoggedAsItsLease is #988's re-check (B): etcd
// renews a lease without proposing it, so a keepalive takes only gRPC's
// limit, --max-request-bytes and 512 KiB. wl logged the message as it
// came, unknown fields and all, bounded only by half the ring: under a
// --max-request-bytes of 64 KiB, a keepalive padded to 128 KiB went into
// the log whole. It is renewed, and the log takes its lease ID alone.
func TestAPaddedKeepAliveIsLoggedAsItsLease(t *testing.T) {
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) { c.MaxRequestBytes = 64 << 10 }
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	l, err := c.Grant(ctx, 60)
	if err != nil {
		t.Fatal(err)
	}
	ka, err := etcdpb.NewLeaseClient(c.ActiveConnection()).LeaseKeepAlive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	req := &etcdpb.LeaseKeepAliveRequest{ID: int64(l.ID)}
	req.ProtoReflect().SetUnknown(protoreflect.RawFields(appendBytesField(nil, 99, make([]byte, 128<<10))))
	if err := ka.Send(req); err != nil {
		t.Fatal(err)
	}
	if r, err := ka.Recv(); err != nil || r.GetTTL() <= 0 {
		t.Fatalf("a keepalive padded to %d bytes, under a --max-request-bytes of 64 KiB: TTL %d, %v; want it renewed, as etcd renews it", proto.Size(req), r.GetTTL(), err)
	}
	_ = ka.CloseSend()
	tc.stop(t)
	lg, err := ReadLog(nil, tc.dataDir(0))
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, e := range lg.Entries {
		if e.GetType() != raftpb.EntryNormal || len(e.GetData()) == 0 {
			continue
		}
		b, err := ParseBatch(e.GetData())
		if err != nil {
			continue
		}
		for _, op := range b.Ops {
			if op.Kind != kLeaseKeepAlive {
				continue
			}
			found++
			if id, err := leaseID(op.Req); err != nil || id != int64(l.ID) || len(op.Req) > 11 {
				t.Errorf("a keepalive logged as %d bytes, lease %x (%v); want lease %x alone, at most 11 bytes", len(op.Req), id, err, l.ID)
			}
		}
	}
	if found != 1 {
		t.Errorf("%d keepalives in the log; want 1", found)
	}
}

// TestACancelPastTheLimitReadsTheClusterFirst is #988's narrow check (1):
// etcd's DowngradeCancel reads the cluster linearizably before it answers
// (LinearizableReadNotify), so a CANCEL past the limit, which proposes
// nothing, still answers the cluster version as of the read. wl answered
// from the node's own state: a follower that had not applied an ENABLE
// the leader answered (testHoldApply) said "3.7". It waits for the read
// and says "3.6".
func TestACancelPastTheLimitReadsTheClusterFirst(t *testing.T) {
	limit := proto.Size(&etcdpb.InternalRaftRequest{
		Header:           &etcdpb.RequestHeader{ID: math.MaxUint64, Username: longName, AuthRevision: 1},
		DowngradeInfoSet: &membershippb.DowngradeInfoSetRequest{Enabled: true, Ver: "3.6.0"},
	})
	tc := newTestClusterOf(t, 3, func(tc *testCluster) {
		tc.config = func(c *Config) { c.MaxRequestBytes = limit }
	})
	c := tc.client(t)
	waitMembers(t, c, 3)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	a := slices.Index(tc.endpoints[:3], tc.leaderEndpoint(t, c))
	b := (a + 1) % 3
	held := tc.ids[b]
	var holding atomic.Bool
	hold := func(n *node) bool { return n.id == held && holding.Load() }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })
	cancels := tc.certClient(t, tc.endpoints[b], longName+strings.Repeat("c", 16), "", "")

	holding.Store(true)
	if _, err := tc.rawClient(t, tc.endpoints[a]).Downgrade(ctx, clientv3.DowngradeEnable, "3.6.0"); err != nil {
		t.Fatal(err)
	}
	type answer struct {
		r   *clientv3.DowngradeResponse
		err error
	}
	done := make(chan answer, 1)
	go func() {
		r, err := cancels.Downgrade(ctx, clientv3.DowngradeCancel, "")
		done <- answer{r, err}
	}()
	// Answered while the follower still holds the ENABLE, it answers from
	// what it applied; the read lets it answer once it applies it.
	time.Sleep(500 * time.Millisecond)
	holding.Store(false)
	got := <-done
	if got.err != nil || got.r.Version != "3.6" {
		v := ""
		if got.r != nil {
			v = got.r.Version
		}
		t.Errorf("a CANCEL past the limit through node %x, which had not applied the leader's ENABLE: %v, version %q; want 3.6, as etcd answers after its read", held, got.err, v)
	}
}

// TestAPutWithAGroupIsLoggedWithoutIt is #1094 at a node: etcd takes a
// put with a group, an unknown field to it, and refuses one with a field
// number 0. wl refused the first and took the second. The first is now
// taken, and the log holds it without the group, which no release's
// reader takes from the log (wireNorm); the second is refused as a
// message that does not parse.
func TestAPutWithAGroupIsLoggedWithoutIt(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	kv := etcdpb.NewKVClient(c.ActiveConnection())
	put := &etcdpb.PutRequest{Key: []byte("/group"), Value: []byte("v")}
	plain, err := proto.Marshal(put)
	if err != nil {
		t.Fatal(err)
	}
	put.ProtoReflect().SetUnknown(protoreflect.RawFields([]byte{0x0b, 0x0c}))
	if _, err := kv.Put(ctx, put); err != nil {
		t.Fatalf("a put with an empty group: %v; want it taken, as etcd takes it", err)
	}
	zero := &etcdpb.PutRequest{Key: []byte("/zero"), Value: []byte("v")}
	zero.ProtoReflect().SetUnknown(protoreflect.RawFields([]byte{0x02, 0x00}))
	if _, err := kv.Put(ctx, zero); status.Code(err) != codes.Internal {
		t.Fatalf("a put with a field number 0: %v; want it refused as a message that does not parse, as etcd refuses it", err)
	}
	tc.stop(t)
	lg, err := ReadLog(nil, tc.dataDir(0))
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range lg.Entries {
		b, err := ParseBatch(e.GetData())
		if e.GetType() != raftpb.EntryNormal || err != nil {
			continue
		}
		for _, op := range b.Ops {
			if op.Kind == kPut && bytes.Contains(op.Req, []byte("/group")) {
				found = true
				if !bytes.Equal(op.Req, plain) {
					t.Errorf("the log holds the put as % x; want % x, without its group", op.Req, plain)
				}
			}
		}
	}
	if !found {
		t.Error("the log holds no put of /group")
	}
}

// #1090: on a ring of 128 KiB, two member changes right after each other,
// each as large as the ring takes of one, are both taken, and a put after
// them. A change pledges no room in the ring, and its bound was half the
// ring: the second waited for a segment only its own apply could free,
// its client timed out, and later writes failed. Changes of that size are
// now refused as too large, at once.
func TestTwoMemberChangesAtTheRingsBoundAreBothTaken(t *testing.T) {
	tc := halfRingCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	half := int(ringMinSegs * segSize / 2)
	if _, err := c.MemberAddAsLearner(ctx, peerURLs(0, half-1024)); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Fatalf("a learner of nearly half the ring: %v; want %v", err, rpctypes.ErrRequestTooLarge)
	}
	// 600 bytes under the bound: a peer URL is at most 26 bytes, its
	// field 2 more, and the ConfChange at most 100 past the request.
	size := (int(memberChangeRoom(ringMinSegs, segSize)) - 600) * 26 / 28
	if _, err := c.MemberAddAsLearner(ctx, peerURLs(0, size)); err != nil {
		t.Fatalf("a learner of %d bytes of peer URLs, at the ring's bound: %v", size, err)
	}
	if _, err := c.MemberUpdate(ctx, tc.ids[0], peerURLs(1<<20, size)); err != nil {
		t.Fatalf("an update to %d bytes of peer URLs right after the learner: %v", size, err)
	}
	for {
		_, err := c.Put(ctx, "/after", "v")
		if err == nil {
			return
		}
		// Brief, while the checkpoint past the changes cuts the ring.
		if !errors.Is(err, rpctypes.ErrTooManyRequests) {
			t.Fatalf("a put after the two changes: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
