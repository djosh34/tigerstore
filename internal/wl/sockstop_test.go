package wl

import (
	"context"
	"crypto/tls"
	"strings"
	"sync"
	"testing"
	"time"
)

// A node stops at once while a peer holds a connection open after its
// handshake and sends no hello. Before, the node's stop waited for the
// hello's read to time out, snapTimeout (30 s) (#940). A single node, so
// the stop starts no leave, and stopped once the node is about to read
// the hello, past the handshake its context ends anyway.
func TestAStopEndsAPeersSilentHello(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	_ = tc.clientOf(t, tc.endpoints[0])
	reading := make(chan struct{})
	var once sync.Once
	hook := func(l *loop) {
		if l.n.id == tc.ids[0] {
			once.Do(func() { close(reading) })
		}
	}
	testPeerHelloRead.Store(&hook)
	t.Cleanup(func() { testPeerHelloRead.Store(nil) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	d := tls.Dialer{Config: tc.clientTLS()}
	nc, err := d.DialContext(ctx, "tcp", strings.TrimPrefix(tc.peers[0], "https://"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = nc.Close() }()
	select {
	case <-reading:
	case <-ctx.Done():
		t.Fatal("node 1 never came to read the peer's hello")
	}
	start := time.Now()
	tc.stopNode(t, 0)
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("node 1 took %v to stop, with a peer's hello not sent", took.Round(time.Millisecond))
	}
}
