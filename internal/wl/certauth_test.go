package wl

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/djosh34/tigerstore/internal/testcert"
	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3lock/v3lockpb"
	"google.golang.org/protobuf/proto"
)

// noClientCertAuth turns --client-cert-auth off; ClientTLS still asks for
// and verifies a client's certificate, as etcd's does with
// --trusted-ca-file alone.
func noClientCertAuth(c *Config) { c.ClientCertAuth = false }

// TestACertNameIsNoUserWithoutClientCertAuth is #1088: etcd takes a
// client's certificate as its user only with --client-cert-auth
// (AuthInfoFromCtx); with --trusted-ca-file alone it verifies the
// certificate and takes no user from it, so a call with no token has none:
// "user name is empty". wl took the certificate's name whenever there was
// one, so a certificate named root, with no token, was root.
func TestACertNameIsNoUserWithoutClientCertAuth(t *testing.T) {
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.config = noClientCertAuth })
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	enableAuth(t, ctx, c)
	root := tc.certClient(t, tc.endpoints[0], "root", "", "")
	if _, err := root.Put(ctx, "/k", "v"); !errors.Is(err, rpctypes.ErrUserEmpty) {
		t.Errorf("a put from a certificate named root, with no token and no --client-cert-auth: %v; want %v, as etcd answers it", err, rpctypes.ErrUserEmpty)
	}
	if _, err := root.AuthDisable(ctx); !errors.Is(err, rpctypes.ErrUserEmpty) {
		t.Errorf("an AuthDisable from a certificate named root, with no token and no --client-cert-auth: %v; want %v", err, rpctypes.ErrUserEmpty)
	}
	byToken := tc.certClient(t, tc.endpoints[0], "x", "root", "rootpw")
	if _, err := byToken.Put(ctx, "/k", "v"); err != nil {
		t.Errorf("a put from root by its token: %v", err)
	}
}

// waitLeader waits for the cluster to take a write: a write before it has
// a leader is refused as "no leader".
func waitLeader(t *testing.T, ctx context.Context, tc *testCluster) {
	t.Helper()
	if _, err := tc.client(t).Put(ctx, "/ready", "v"); err != nil {
		t.Fatal(err)
	}
}

// putAtLimit is the key and value of a put whose InternalRaftRequest, with
// hdr, is limit bytes exactly.
func putAtLimit(t *testing.T, limit int, hdr *etcdpb.RequestHeader) (string, int) {
	t.Helper()
	sized := func(key string, value int) int {
		return proto.Size(&etcdpb.InternalRaftRequest{Header: hdr, Put: &etcdpb.PutRequest{Key: []byte(key), Value: make([]byte, value)}})
	}
	for k := 1; k <= 4; k++ {
		key := strings.Repeat("k", k)
		v := limit - 512
		for v < limit && sized(key, v) < limit {
			v++
		}
		if sized(key, v) == limit {
			return key, v
		}
	}
	t.Fatalf("no key and value make the request %d bytes", limit)
	return "", 0
}

// TestACertNameIsNotSizedWithoutClientCertAuth is #1088's sizing: without
// --client-cert-auth etcd's header carries no certificate's name, the
// request ID alone. wl counted the name: a put at the limit from a
// certificate of a 300-byte name was refused. It is taken, and one a byte
// larger refused.
func TestACertNameIsNotSizedWithoutClientCertAuth(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.logRing = ringMinSegs * segSize
		tc.config = noClientCertAuth
	})
	long := tc.certClient(t, tc.endpoints[0], strings.Repeat("c", 300), "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	waitLeader(t, ctx, tc)
	limit := RingRequestLimit(ringMinSegs * segSize)
	key, v := putAtLimit(t, limit, &etcdpb.RequestHeader{ID: math.MaxUint64})
	if _, err := long.Put(ctx, key, string(make([]byte, v))); err != nil {
		t.Errorf("a put of %d bytes as etcd replicates it, the limit, from a certificate of a 300-byte name without --client-cert-auth: %v; want it taken", limit, err)
	}
	if _, err := long.Put(ctx, key, string(make([]byte, v+1))); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a put a byte past the limit of %d: %v; want %v", limit, err, rpctypes.ErrRequestTooLarge)
	}
}

// TestANamelessCertIsSizedWithTheRevision is #1088's sizing with
// --client-cert-auth (#988's Astra 5): etcd's AuthInfoFromTLS takes any
// verified certificate, its name empty or not, with the auth store's
// revision, so a certificate with no common name still puts an auth
// revision in the header. wl counted nothing for it. A put at the limit
// with that header is taken, and one a byte larger refused.
func TestANamelessCertIsSizedWithTheRevision(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.logRing = ringMinSegs * segSize })
	nameless := tc.certClient(t, tc.endpoints[0], "", "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	waitLeader(t, ctx, tc)
	limit := RingRequestLimit(ringMinSegs * segSize)
	key, v := putAtLimit(t, limit, &etcdpb.RequestHeader{ID: math.MaxUint64, AuthRevision: 1})
	if _, err := nameless.Put(ctx, key, string(make([]byte, v))); err != nil {
		t.Errorf("a put of %d bytes as etcd replicates it, the limit, from a certificate with no name: %v; want it taken", limit, err)
	}
	if _, err := nameless.Put(ctx, key, string(make([]byte, v+1))); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a put a byte past the limit of %d, from a certificate with no name: %v; want %v, as etcd counts its revision", limit, err, rpctypes.ErrRequestTooLarge)
	}
}

// gatewayPut posts body to the gateway's /v3/kv/put on node 0, as a client of
// cert, with an Accept header, as curl sends, or none, as Go's client, and
// returns the status and body.
func gatewayPut(t *testing.T, ctx context.Context, tc *testCluster, cert tls.Certificate, accept bool, body string) (int, string) {
	t.Helper()
	hc := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{
		Certificates: []tls.Certificate{cert}, RootCAs: tc.ca.Pool, MinVersion: tls.VersionTLS13,
	}}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+tc.endpoints[0]+"/v3/kv/put", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if accept {
		req.Header.Set("Accept", "*/*")
	}
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, string(b)
}

// issue is a certificate of the cluster's CA naming cn, "" for none.
func issue(t *testing.T, tc *testCluster, cn string) tls.Certificate {
	t.Helper()
	cert, _, _, err := tc.ca.Issue(cn, time.Now().UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

// TestAGatewayRefusesANamedCert is #1088's gateway (#1095's review, 1):
// with --client-cert-auth and auth on, etcd refuses a gateway request
// whose client certificate has a common name, 400, before the gateway
// forwards it, whatever its Accept header (embed/serve.go,
// accessController). wl forwarded it, and its gateway's call, showing the
// node's own certificate, ran as the node's name: root here. A certificate
// with no common name is forwarded: with Accept the call has no user, as
// etcd's AuthInfoFromTLS takes none on a gateway call; without it, it
// runs as the node's name, as at etcd.
func TestAGatewayRefusesANamedCert(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// The node's own certificate is named node: a root user of that name.
	for _, step := range []func() error{
		func() error { _, err := c.UserAdd(ctx, "node", "nodepw"); return err },
		func() error { _, err := c.UserGrantRole(ctx, "node", "root"); return err },
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	enableAuth(t, ctx, c)
	put := `{"key":"Z3c=","value":"MQ=="}`
	for _, accept := range []bool{true, false} {
		status, got := gatewayPut(t, ctx, tc, issue(t, tc, "x"), accept, put)
		if status != http.StatusBadRequest || !strings.Contains(got, "CommonName of client sending a request against gateway will be ignored") {
			t.Errorf("a gateway put from a certificate named x, Accept %v: %d %s; want 400, as etcd answers it", accept, status, got)
		}
	}
	// (The gateway's calls never repeat a header block, so they never
	// reach the hpack cache: TestTheHeaderCacheKeepsWhoACallIsFor.)
	if status, got := gatewayPut(t, ctx, tc, issue(t, tc, ""), true, put); status == http.StatusOK || !strings.Contains(got, "user name is empty") {
		t.Errorf("a gateway put from a certificate with no name, with Accept: %d %s; want user name is empty, as etcd answers it", status, got)
	}
	if status, got := gatewayPut(t, ctx, tc, issue(t, tc, ""), false, put); status != http.StatusOK {
		t.Errorf("a gateway put from a certificate with no name, without Accept: %d %s; want it taken as the node's name, as etcd takes it", status, got)
	}
}

// TestNoGatewayServesNoV3 is #1097: with --enable-grpc-gateway=false etcd
// serves no /v3/ path, and its 400 for a named certificate, which is the
// gateway's, is not applied (embed/serve.go). wl served the gateway and
// the 400 whatever the flag said.
func TestNoGatewayServesNoV3(t *testing.T) {
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.config = func(c *Config) { c.NoGRPCGateway = true } })
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	enableAuth(t, ctx, c)
	if status, got := gatewayPut(t, ctx, tc, issue(t, tc, "x"), true, `{"key":"Z3c=","value":"MQ=="}`); status != http.StatusNotFound {
		t.Errorf("a gateway put with no gateway, from a certificate named x: %d %s; want 404, as etcd answers a path it does not serve", status, got)
	}
}

// TestAGatewayCallIsSizedWithNoCert is #1095's review (6): a gateway
// call names no user by certificate, so with auth off and
// --client-cert-auth its header holds the request ID alone, not the
// node's certificate's name and the auth revision. A put at the limit
// through the gateway is taken, and one a byte larger refused.
func TestAGatewayCallIsSizedWithNoCert(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.logRing = ringMinSegs * segSize })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	waitLeader(t, ctx, tc)
	limit := RingRequestLimit(ringMinSegs * segSize)
	key, v := putAtLimit(t, limit, &etcdpb.RequestHeader{ID: math.MaxUint64})
	body := func(n int) string {
		return fmt.Sprintf(`{"key":%q,"value":%q}`, base64.StdEncoding.EncodeToString([]byte(key)), base64.StdEncoding.EncodeToString(make([]byte, n)))
	}
	if status, got := gatewayPut(t, ctx, tc, issue(t, tc, "x"), true, body(v)); status != http.StatusOK {
		t.Errorf("a gateway put of %d bytes as etcd replicates it, the limit: %d %s; want it taken", limit, status, got)
	}
	if status, got := gatewayPut(t, ctx, tc, issue(t, tc, "x"), true, body(v+1)); status == http.StatusOK || !strings.Contains(got, "request is too large") {
		t.Errorf("a gateway put a byte past the limit of %d: %d %s; want request is too large", limit, status, got)
	}
}

// TestANamelessCertIsAUserOfNoName is #1095's review (2): with
// --client-cert-auth, etcd's AuthInfoFromTLS takes any verified
// certificate, its common name empty or not, as an identity of that name
// and the auth revision. With auth on, a certificate with no name may ask
// what any identity may, Status, and is refused a put as one with no
// permission. wl took no identity: user name is empty.
func TestANamelessCertIsAUserOfNoName(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	enableAuth(t, ctx, c)
	nameless := tc.certClient(t, tc.endpoints[0], "", "", "")
	if _, err := nameless.Status(ctx, tc.endpoints[0]); err != nil {
		t.Errorf("a Status from a certificate with no name, auth on: %v; want it answered, as etcd answers it", err)
	}
	if _, err := nameless.Put(ctx, "/k", "v"); !errors.Is(err, rpctypes.ErrPermissionDenied) {
		t.Errorf("a put from a certificate with no name, auth on: %v; want %v, as etcd answers it", err, rpctypes.ErrPermissionDenied)
	}
	if _, err := nameless.AuthDisable(ctx); !errors.Is(err, rpctypes.ErrUserEmpty) {
		t.Errorf("an AuthDisable from a certificate with no name: %v; want %v, as etcd's IsAdminPermitted answers it", err, rpctypes.ErrUserEmpty)
	}
	// A Lock's calls of the node carry the certificate too: its put is
	// refused as the certificate's, not as one with no identity.
	_, err := v3lockpb.NewLockClient(nameless.ActiveConnection()).Lock(ctx, &v3lockpb.LockRequest{Name: []byte("l")})
	if !errors.Is(rpctypes.Error(err), rpctypes.ErrPermissionDenied) {
		t.Errorf("a Lock from a certificate with no name, auth on: %v; want %v, as etcd's in-process client answers it", err, rpctypes.ErrPermissionDenied)
	}
}

// TestANamelessCertsAuthRequestIsSizedWithTheRevision is #1095's review
// (2): with auth off and --client-cert-auth, an auth request from a
// certificate with no name carries the auth revision in its header, as
// etcd's does. A RoleAdd at the limit with it is taken, one a byte larger
// refused; wl counted no revision, and took it.
func TestANamelessCertsAuthRequestIsSizedWithTheRevision(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.logRing = ringMinSegs * segSize })
	nameless := tc.certClient(t, tc.endpoints[0], "", "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	waitLeader(t, ctx, tc)
	limit := RingRequestLimit(ringMinSegs * segSize)
	sized := func(name int) int {
		return proto.Size(&etcdpb.InternalRaftRequest{
			Header:      &etcdpb.RequestHeader{ID: math.MaxUint64, AuthRevision: 1},
			AuthRoleAdd: &etcdpb.AuthRoleAddRequest{Name: strings.Repeat("r", name)},
		})
	}
	name := limit - 64
	for sized(name) < limit {
		name++
	}
	if sized(name) != limit {
		t.Fatalf("no role name makes the request %d bytes", limit)
	}
	if _, err := nameless.RoleAdd(ctx, strings.Repeat("r", name)); err != nil {
		t.Errorf("a RoleAdd of %d bytes as etcd replicates it, the limit, from a certificate with no name: %v", limit, err)
	}
	if _, err := nameless.RoleAdd(ctx, strings.Repeat("s", name+1)); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a RoleAdd a byte past the limit of %d, from a certificate with no name: %v; want %v", limit, err, rpctypes.ErrRequestTooLarge)
	}
}

// TestAnUnverifiedCertNamesNoUser: etcd takes a certificate's name from
// a verified chain only (AuthInfoFromTLS). With a ClientTLS that asks for
// a certificate and verifies none, a certificate of another CA named
// root, with no token, named root in wl. This pins #1095's review fix 2,
// that a certificate counts only as certed, verified; fix 5, the name
// from the verified chain, is defence in depth with no effect of its own:
// a verified chain's leaf is PeerCertificates[0] (#1095's re-check, D).
func TestAnUnverifiedCertNamesNoUser(t *testing.T) {
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) {
			c.ClientTLS = c.ClientTLS.Clone()
			c.ClientTLS.ClientAuth = tls.RequestClientCert
		}
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	enableAuth(t, ctx, c)
	other, err := testcert.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	cert, _, _, err := other.Issue("root", 1)
	if err != nil {
		t.Fatal(err)
	}
	root, err := clientv3.New(clientv3.Config{
		Endpoints: tc.endpoints[:1], DialTimeout: 5 * time.Second,
		TLS: &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: tc.ca.Pool, MinVersion: tls.VersionTLS13},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	if _, err := root.Put(ctx, "/k", "v"); !errors.Is(err, rpctypes.ErrUserEmpty) {
		t.Errorf("a put from an unverified certificate named root, with no token: %v; want %v", err, rpctypes.ErrUserEmpty)
	}
}

// namedGatewayPut is a gateway put from a certificate named x, which with
// --client-cert-auth and auth on gets etcd's 400 before the gateway
// forwards it. It returns the status, or 0 if no answer came within d:
// a request let through to the gateway waits for the loop.
func namedGatewayPut(t *testing.T, tc *testCluster, d time.Duration) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		Certificates: []tls.Certificate{issue(t, tc, "x")}, RootCAs: tc.ca.Pool, MinVersion: tls.VersionTLS13,
	}}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+tc.endpoints[0]+"/v3/kv/put", strings.NewReader(`{"key":"Z3c=","value":"MQ=="}`))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode
}

// TestTheGatewaySeesAuthAsItApplies is #1095's re-check (A): the
// gateway's 400 reads whether auth is on, which the loop published only as
// a turn ended. A turn that applied an AuthEnable and went on, here held
// (testHoldApply) at the next apply of the same turn, let a named
// certificate's request through to the gateway, whose call then waited for
// the loop and ran with auth on. The 400 comes at once.
func TestTheGatewaySeesAuthAsItApplies(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, step := range []func() error{
		func() error { _, err := c.UserAdd(ctx, "root", "rootpw"); return err },
		func() error { _, err := c.UserGrantRole(ctx, "root", "root"); return err },
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	var releasing atomic.Bool
	var held atomic.Int64 // the applies held, as the loop last saw them
	blocked, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	hold := func(n *node) bool {
		held.Store(int64(len(n.heldApplies)))
		if !releasing.Load() {
			return true
		}
		// The held applies run in one turn; past the AuthEnable's, the
		// loop waits here, before the turn ends.
		if n.auth.enabled {
			once.Do(func() {
				close(blocked)
				<-resume
			})
		}
		return false
	}
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })
	// The AuthEnable and a put after it commit as applies held apart: the
	// put goes once the AuthEnable's apply is held, and the release once
	// the put's is too.
	heldPast := func(k int64) {
		t.Helper()
		for held.Load() <= k {
			if ctx.Err() != nil {
				t.Fatalf("%d applies held; want more than %d", held.Load(), k)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	go func() { _, _ = c.AuthEnable(ctx) }()
	heldPast(0)
	go func() { _, _ = c.Put(ctx, "/after", "v") }()
	heldPast(1)
	releasing.Store(true)
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal("the held applies did not run")
	}
	status := namedGatewayPut(t, tc, 3*time.Second)
	close(resume)
	if status != http.StatusBadRequest {
		t.Errorf("a gateway put from a certificate named x, with the AuthEnable applied and the turn not over: status %d (0: no answer); want 400 at once", status)
	}
}

// TestARestartedNodesGatewayRefusesANamedCert is #1095's re-check (A): a
// node that restarts with auth on, in its checkpoint, refuses a named
// certificate's gateway request from its first one. Whether auth is on is
// published as the checkpoint is taken, before the loop serves any client
// (testLoops runs before its HTTP server and accept loops start); it was
// published only after the accept loops started.
func TestARestartedNodesGatewayRefusesANamedCert(t *testing.T) {
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) { c.CheckpointLog = 32 << 10 }
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	enableAuth(t, ctx, c)
	root := tc.certClient(t, tc.endpoints[0], "x", "root", "rootpw")
	// Past a checkpoint's worth of log, so that the checkpoint holds
	// auth on.
	for i := range 64 {
		if _, err := root.Put(ctx, fmt.Sprintf("/fill/%d", i), string(make([]byte, 1<<10))); err != nil {
			t.Fatal(err)
		}
	}
	tc.stopNode(t, 0)
	var seen, published atomic.Bool
	testLoops = func(_ uint64, l *loop) { seen.Store(true); published.Store(l.n.metrics.authOn.Load()) }
	t.Cleanup(func() { testLoops = nil })
	tc.startNode(t, 0)
	for deadline := time.Now().Add(10 * time.Second); !seen.Load() && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	if !seen.Load() || !published.Load() {
		t.Errorf("the restarted node's loop, before it serves a client: seen %v, auth on published %v; want it published", seen.Load(), published.Load())
	}
	if status := namedGatewayPut(t, tc, 10*time.Second); status != http.StatusBadRequest {
		t.Errorf("a restarted node's first gateway put from a certificate named x: status %d; want 400", status)
	}
}

// gatewayCall is a gateway put on node 0 as a client of a certificate with
// no name, with an Accept header and, if set, an Authorization header of
// auth. It returns the status and body.
func gatewayCall(t *testing.T, ctx context.Context, tc *testCluster, auth string) (int, string) {
	t.Helper()
	hc := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{
		Certificates: []tls.Certificate{issue(t, tc, "")}, RootCAs: tc.ca.Pool, MinVersion: tls.VersionTLS13,
	}}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+tc.endpoints[0]+"/v3/kv/put", strings.NewReader(`{"key":"Z3c=","value":"MQ=="}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "*/*")
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, string(b)
}
