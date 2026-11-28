package wl

import (
	"crypto/tls"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

// TestAPeerConnectionMeantForAnotherMemberIsRefused is #939's item 4: a
// member may sit at an address another had, and a node that lags still
// dials the other there. A node took such a connection as its own, and
// with it what Raft sent the other member. It must refuse a hello meant
// for another member, and keep one meant for it.
func TestAPeerConnectionMeantForAnotherMemberIsRefused(t *testing.T) {
	tc := newTestCluster(t)
	tc.client(t)
	cfg, err := loadTLS(tc.certFile, tc.keyFile, tc.caFile, false)
	if err != nil {
		t.Fatal(err)
	}
	addr := strings.TrimPrefix(tc.peers[0], "https://")
	for _, c := range []struct {
		what    string
		to      uint64
		refused bool
	}{{"meant for it", tc.ids[0], false}, {"meant for another member", 99, true}} {
		conn, err := tls.Dial("tcp", addr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Write(PeerHello(tc.ids[1], c.to, 0x7769726531)); err != nil {
			t.Fatal(err)
		}
		if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		_, err = conn.Read(make([]byte, 1))
		_ = conn.Close()
		if timedOut := errors.Is(err, os.ErrDeadlineExceeded); timedOut == c.refused {
			t.Errorf("a peer connection %s: read %v; want it refused %v", c.what, err, c.refused)
		}
	}
}
