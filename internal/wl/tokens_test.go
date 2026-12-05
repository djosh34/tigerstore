package wl

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3lock/v3lockpb"
	"google.golang.org/grpc/metadata"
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
	st, err := newStore()
	if err != nil {
		t.Fatal(err)
	}
	c.node.st = st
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
// takes it.
func TestASideCallKeepsANonASCIICertName(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	waitLeader(t, ctx, tc)
	u := tc.certClient(t, tc.endpoints[0], "ü", "", "")
	if _, err := v3lockpb.NewLockClient(u.ActiveConnection()).Lock(ctx, &v3lockpb.LockRequest{Name: []byte("l")}); err != nil {
		t.Errorf("a Lock from a certificate named ü: %v; want it taken, as etcd takes it", err)
	}
}
