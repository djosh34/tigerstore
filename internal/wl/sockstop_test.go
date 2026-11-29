package wl

import (
	"context"
	"crypto/tls"
	"strings"
	"testing"
	"time"
)

// A node stops at once while a peer holds a connection open after its
// handshake and sends no hello. Before, the node's stop waited for the
// hello's read to time out, snapTimeout (30 s) (#940).
func TestAStopEndsAPeersSilentHello(t *testing.T) {
	tc := newTestCluster(t)
	tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	d := tls.Dialer{Config: tc.clientTLS()}
	nc, err := d.DialContext(ctx, "tcp", strings.TrimPrefix(tc.peers[0], "https://"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = nc.Close() }()
	// The node's end of the handshake ends after the client's.
	time.Sleep(200 * time.Millisecond)
	start := time.Now()
	tc.stopNode(t, 0)
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("node 1 took %v to stop, with a peer's hello not sent", took.Round(time.Millisecond))
	}
}
