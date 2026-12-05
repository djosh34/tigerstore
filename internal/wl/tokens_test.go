package wl

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3election/v3electionpb"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3lock/v3lockpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestABearerTokenPassesTheGateway is #1096's first part: etcd's
// AuthInfoFromCtx strips "Bearer " from the token it takes, so a gateway
// request with "Authorization: Bearer <token>", which the gateway passes
// on as authorization metadata, is the token's user. wl refused it as an
// invalid token.
func TestABearerTokenPassesTheGateway(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	enableAuth(t, ctx, c)
	resp, err := tc.certClient(t, tc.endpoints[0], "", "", "").Authenticate(ctx, "root", "rootpw")
	if err != nil {
		t.Fatal(err)
	}
	status, got := gatewayCall(t, ctx, tc, "Bearer "+resp.Token)
	if status != http.StatusOK {
		t.Errorf("a gateway put with Authorization: Bearer and root's token: %d %s; want it taken, as etcd takes it", status, got)
	}
}

// TestAnEmptyTokenIsAnInvalidOne is #1096's first part: etcd takes a
// call's token key as given, empty or not, and refuses a token it does
// not know without looking at the certificate: invalid auth token. wl
// took an empty token as none and fell back to the certificate: a put
// with "token: " from a certificate named root ran as root.
func TestAnEmptyTokenIsAnInvalidOne(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	enableAuth(t, ctx, c)
	root := tc.certClient(t, tc.endpoints[0], "root", "", "")
	if _, err := root.Put(metadata.AppendToOutgoingContext(ctx, "token", ""), "/k", "v"); !errors.Is(err, rpctypes.ErrInvalidAuthToken) {
		t.Errorf("a put with an empty token from a certificate named root: %v; want %v, as etcd answers it", err, rpctypes.ErrInvalidAuthToken)
	}
	if _, err := root.Put(ctx, "/k", "v"); err != nil {
		t.Errorf("a put with no token from a certificate named root: %v; want it taken as root", err)
	}
}

// TestTheTokenKeyComesFirst is #1096's first part: etcd takes the first
// value of the token key, the authorization key's only when no token key
// came, and strips "Bearer " from it. wl took the last of either.
func TestTheTokenKeyComesFirst(t *testing.T) {
	c, _ := flowClient(t)
	c.node.sizes, c.node.maxStreams = sizeFor(128<<20), 100
	path := "/etcdserverpb.KV/Range"
	head := append(append([]byte{0x83, 0x87, 0x04, byte(len(path))}, path...), 0x0f, 0x10, 16) // :path and content-type, not indexed
	head = append(head, "application/grpc"...)
	literal := func(name, value string) []byte { // not indexed, new name
		return append(append(append([]byte{0x00, byte(len(name))}, name...), byte(len(value))), value...)
	}
	sid := uint32(1)
	for _, tc := range []struct {
		fields []string // name, value, name, value...
		want   string
		has    bool
	}{
		{[]string{"authorization", "a", "token", "t"}, "t", true},
		{[]string{"token", "t", "authorization", "a"}, "t", true},
		{[]string{"token", "t1", "token", "t2"}, "t1", true},
		{[]string{"authorization", "Bearer a"}, "a", true},
		{[]string{"token", "Bearer t"}, "t", true},
		{[]string{"token", ""}, "", true},
		{nil, "", false},
	} {
		b := slices.Clone(head)
		for i := 0; i < len(tc.fields); i += 2 {
			b = append(b, literal(tc.fields[i], tc.fields[i+1])...)
		}
		sid += 2
		c.blockSid, c.blockEnd = sid, false
		if err := c.headers(c.node, b, false); err != nil {
			t.Fatalf("%v: %v", tc.fields, err)
		}
		s := c.get(sid)
		if s == nil {
			t.Fatalf("%v: stream %d not open", tc.fields, sid)
		}
		if s.token != tc.want || s.hasToken != tc.has {
			t.Errorf("headers %q: token %q (given %v); want %q (given %v), as etcd's AuthInfoFromCtx takes it", strings.Join(tc.fields, " "), s.token, s.hasToken, tc.want, tc.has)
		}
	}
}

// TestASideCallKeepsANonASCIICertName is #1096's second part: a side
// call's own calls named its client's certificate in text metadata, which
// grpc-go refuses with a byte outside printable ASCII: a Lock from a
// certificate named ü, with --client-cert-auth, failed as Internal. etcd
// takes it, as the user ü: with auth on, ü may lock what its role lets it
// write and no more, and another certificate may not.
func TestASideCallKeepsANonASCIICertName(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, step := range []func() error{
		func() error { _, err := c.RoleAdd(ctx, "locker"); return err },
		func() error {
			_, err := c.RoleGrantPermission(ctx, "locker", "l", "m", clientv3.PermissionType(clientv3.PermReadWrite))
			return err
		},
		func() error { _, err := c.UserAdd(ctx, "ü", "pw"); return err },
		func() error { _, err := c.UserGrantRole(ctx, "ü", "locker"); return err },
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	enableAuth(t, ctx, c)
	lock := func(cn, name string) error {
		_, err := v3lockpb.NewLockClient(tc.certClient(t, tc.endpoints[0], cn, "", "").ActiveConnection()).Lock(ctx, &v3lockpb.LockRequest{Name: []byte(name)})
		return rpctypes.Error(err)
	}
	if err := lock("ü", "l"); err != nil {
		t.Errorf("a Lock of l from a certificate named ü, whose role may write l: %v; want it taken, as etcd takes it", err)
	}
	if err := lock("ü", "m"); !errors.Is(err, rpctypes.ErrPermissionDenied) {
		t.Errorf("a Lock of m from a certificate named ü: %v; want %v", err, rpctypes.ErrPermissionDenied)
	}
	if err := lock("x", "l"); !errors.Is(err, rpctypes.ErrPermissionDenied) {
		t.Errorf("a Lock of l from a certificate named x: %v; want %v", err, rpctypes.ErrPermissionDenied)
	}
}

// plainGRPC is a gRPC connection to node 0 with the cluster's client
// certificate, which no client of etcd's wraps, so nothing retries a call.
func plainGRPC(t *testing.T, tc *testCluster) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(tc.endpoints[0], grpc.WithTransportCredentials(credentials.NewTLS(tc.clientTLS())))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// startedCalls is how many calls node 0 has started, of the kinds given,
// or of every kind.
func startedCalls(t *testing.T, tc *testCluster, loopOf func(uint64) *loop, kinds ...uint8) int64 {
	t.Helper()
	l := loopOf(tc.ids[0])
	var n int64
	if !onLoop(l, func() {
		for k := range l.n.gs.calls {
			if len(kinds) == 0 || slices.Contains(kinds, uint8(k)) {
				n += l.n.gs.calls[k].started
			}
		}
	}) {
		t.Fatal("the loop ran nothing posted")
	}
	return n
}

// lockWithToken runs a Lock of name on node 0 with token as its token key,
// through a connection that does not retry, and returns how many calls
// the node started meanwhile besides the Lock, its own calls of the node,
// and its error as it came.
func lockWithToken(t *testing.T, ctx context.Context, tc *testCluster, loopOf func(uint64) *loop, name, token string) (int64, error) {
	t.Helper()
	before := startedCalls(t, tc, loopOf)
	_, err := v3lockpb.NewLockClient(plainGRPC(t, tc)).Lock(metadata.AppendToOutgoingContext(ctx, "token", token), &v3lockpb.LockRequest{Name: []byte(name)})
	return startedCalls(t, tc, loopOf) - before - 1, err
}

// TestALockWithAnInvalidTokenEndsAtOnce is #1099's review (7) and narrow
// check: etcd's Lock server calls the node through its in-process client,
// whose adapters call the server's functions and retry nothing
// (v3client.New), so a Lock whose token names no user, empty too, is an
// invalid token at its first call, answered as Unknown. wl's Lock called
// the node through its own client, which tried the refused token 100
// times; then, for a while, answered before any call. It makes the one.
func TestALockWithAnInvalidTokenEndsAtOnce(t *testing.T) {
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	enableAuth(t, ctx, c)
	for _, token := range []string{"zz", ""} {
		inner, err := lockWithToken(t, ctx, tc, loopOf, "l", token)
		if !errors.Is(rpctypes.Error(err), rpctypes.ErrInvalidAuthToken) || status.Code(err) != codes.Unknown || inner != 1 {
			t.Errorf("a Lock with token %q: %v (%v), after %d calls of the node; want %v as Unknown, after 1, as etcd's", token, err, status.Code(err), inner, rpctypes.ErrInvalidAuthToken)
		}
	}
}

// TestAnObserveWithAnInvalidTokenEndsOK is #1099's narrow check (1):
// etcd's Observe opens its session with no lease and ends the stream with
// no message and no error when its first read fails, as with a token that
// names no user: its one read of the node, besides its session's lease
// keepalive stream. wl answered it as an invalid token, and before that
// tried the read 100 times.
func TestAnObserveWithAnInvalidTokenEndsOK(t *testing.T) {
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	enableAuth(t, ctx, c)
	before := startedCalls(t, tc, loopOf, kRange)
	obs, err := v3electionpb.NewElectionClient(plainGRPC(t, tc)).Observe(metadata.AppendToOutgoingContext(ctx, "token", "zz"), &v3electionpb.LeaderRequest{Name: []byte("e")})
	if err != nil {
		t.Fatal(err)
	}
	r, err := obs.Recv()
	reads := startedCalls(t, tc, loopOf, kRange) - before
	if !errors.Is(err, io.EOF) || reads != 1 {
		t.Errorf("an Observe with token %q: %v, %v, after %d reads of the node; want it ended with no message and no error after its one read, as etcd's", "zz", r, err, reads)
	}
}

// TestAWaitingLockWhoseUserGoesIsRefused is #1099's narrow check (3): a
// Lock waits, watching the key of the lock before it, and meanwhile its
// user is deleted, so its token names no user. Once that key goes, it
// reads the keys before its own once (Mutex's waitDeletes), as etcd's
// in-process client reads them, and is refused: invalid auth token. wl's
// side servers' client tried the refused token 100 times. The user goes
// only once the Lock watches, so that it is the read after the wait that
// is refused.
func TestAWaitingLockWhoseUserGoesIsRefused(t *testing.T) {
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, step := range []func() error{
		func() error { _, err := c.RoleAdd(ctx, "locker"); return err },
		func() error {
			_, err := c.RoleGrantPermission(ctx, "locker", "l", "m", clientv3.PermissionType(clientv3.PermReadWrite))
			return err
		},
		func() error { _, err := c.UserAdd(ctx, "v", "vpw"); return err },
		func() error { _, err := c.UserGrantRole(ctx, "v", "locker"); return err },
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	enableAuth(t, ctx, c)
	root := tc.certClient(t, tc.endpoints[0], "x", "root", "rootpw")
	held, err := v3lockpb.NewLockClient(root.ActiveConnection()).Lock(ctx, &v3lockpb.LockRequest{Name: []byte("l")})
	if err != nil {
		t.Fatal(err)
	}
	v, err := tc.certClient(t, tc.endpoints[0], "", "", "").Authenticate(ctx, "v", "vpw")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := v3lockpb.NewLockClient(plainGRPC(t, tc)).Lock(metadata.AppendToOutgoingContext(ctx, "token", v.Token), &v3lockpb.LockRequest{Name: []byte("l")})
		done <- err
	}()
	// v's Lock waits behind root's: it watches root's key.
	watching := func() bool {
		l, on := loopOf(tc.ids[0]), false
		if !onLoop(l, func() {
			for _, w := range l.n.w.ws {
				on = on || w.active && bytes.HasPrefix(w.key, []byte("l/"))
			}
		}) {
			t.Fatal("the loop ran nothing posted")
		}
		return on
	}
	for !watching() {
		select {
		case err := <-done:
			t.Fatalf("v's Lock ended before it watched: %v", err)
		case <-ctx.Done():
			t.Fatal("v's Lock never watched the lock before it")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, err := root.UserDelete(ctx, "v"); err != nil {
		t.Fatal(err)
	}
	before := startedCalls(t, tc, loopOf)
	if _, err := v3lockpb.NewLockClient(root.ActiveConnection()).Unlock(ctx, &v3lockpb.UnlockRequest{Key: held.Key}); err != nil {
		t.Fatal(err)
	}
	err = <-done
	if calls := startedCalls(t, tc, loopOf) - before; !errors.Is(rpctypes.Error(err), rpctypes.ErrInvalidAuthToken) || calls > 10 {
		t.Errorf("a waiting Lock whose user was deleted, once the lock it waited for went: %v, after %d calls of the node; want %v, after a few", err, calls, rpctypes.ErrInvalidAuthToken)
	}
}

// TestASideCallStripsBearerOnce is #1099's review (3): etcd strips one
// "Bearer " from a token, and its Lock server passes the call's metadata
// on as it came. wl's Lock passed on the token it stripped, and its own
// calls stripped another: "Bearer Bearer <token>" was refused by a put
// and taken by a Lock.
func TestASideCallStripsBearerOnce(t *testing.T) {
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	enableAuth(t, ctx, c)
	resp, err := tc.certClient(t, tc.endpoints[0], "", "", "").Authenticate(ctx, "root", "rootpw")
	if err != nil {
		t.Fatal(err)
	}
	twice := "Bearer Bearer " + resp.Token
	if _, err := etcdpb.NewKVClient(plainGRPC(t, tc)).Put(metadata.AppendToOutgoingContext(ctx, "token", twice), &etcdpb.PutRequest{Key: []byte("/k"), Value: []byte("v")}); !errors.Is(rpctypes.Error(err), rpctypes.ErrInvalidAuthToken) {
		t.Errorf("a put with token %q: %v; want %v", "Bearer Bearer <root's token>", err, rpctypes.ErrInvalidAuthToken)
	}
	if _, err := lockWithToken(t, ctx, tc, loopOf, "l", twice); !errors.Is(rpctypes.Error(err), rpctypes.ErrInvalidAuthToken) {
		t.Errorf("a Lock with token %q: %v; want %v, as a put's", "Bearer Bearer <root's token>", err, rpctypes.ErrInvalidAuthToken)
	}
	if _, err := lockWithToken(t, ctx, tc, loopOf, "m", "Bearer "+resp.Token); err != nil {
		t.Errorf("a Lock with token %q: %v; want it taken", "Bearer <root's token>", err)
	}
}
