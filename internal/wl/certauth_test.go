package wl

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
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
	limit := int(ringMinSegs * segSize / 2)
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
	limit := int(ringMinSegs * segSize / 2)
	key, v := putAtLimit(t, limit, &etcdpb.RequestHeader{ID: math.MaxUint64, AuthRevision: 1})
	if _, err := nameless.Put(ctx, key, string(make([]byte, v))); err != nil {
		t.Errorf("a put of %d bytes as etcd replicates it, the limit, from a certificate with no name: %v; want it taken", limit, err)
	}
	if _, err := nameless.Put(ctx, key, string(make([]byte, v+1))); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a put a byte past the limit of %d, from a certificate with no name: %v; want %v, as etcd counts its revision", limit, err, rpctypes.ErrRequestTooLarge)
	}
}

// TestAGatewayCallIsNoUserByCert is #1088's gateway: etcd's gateway is a
// client of its own node, showing the node's certificate, and etcd takes
// no user from a certificate on a gateway call (AuthInfoFromTLS, the
// Grpcgateway-Accept header), with --client-cert-auth too. A gateway call
// with no token has no user. wl took the node's own certificate's name.
func TestAGatewayCallIsNoUserByCert(t *testing.T) {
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
	cert, _, _, err := tc.ca.Issue("x", time.Now().UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	hc := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{
		Certificates: []tls.Certificate{cert}, RootCAs: tc.ca.Pool, MinVersion: tls.VersionTLS13,
	}}}
	// With an Accept header, as curl sends: the gateway passes it on as
	// Grpcgateway-Accept, which is what etcd looks for.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+tc.endpoints[0]+"/v3/kv/put", strings.NewReader(`{"key":"Z3c=","value":"MQ=="}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "*/*")
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusOK || !strings.Contains(string(b), "user name is empty") {
		t.Errorf("a gateway put with no token, by a client named x, with the node's certificate named node, a root user: %d %s; want user name is empty, as etcd answers it", resp.StatusCode, b)
	}
}
