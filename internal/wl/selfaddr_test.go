package wl

import (
	"context"
	"crypto/tls"
	"testing"
)

// TestAMemberAtThisNodesOwnAddressIsDialed is #939's item 1: node 1 was
// down while its address X moved, and member 2 took X, while node 1's list
// still names X as its own. It skipped member 2 as itself, and could not
// answer its votes. A node dials every other member at its address; a
// connection that reaches the node itself is refused there by the member
// its hello names.
func TestAMemberAtThisNodesOwnAddressIsDialed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the dials end at once
	x := []string{"https://127.0.0.1:1"}
	n := &node{id: 1, members: []member{{id: 1, peerURLs: x}, {id: 2, peerURLs: x}}}
	l := &loop{n: n, ctx: ctx, dials: map[uint64]*dialer{}, peerTLS: &tls.Config{MinVersion: tls.VersionTLS13}}
	l.syncDials()
	// Its two dial goroutines end at once, on the ended context.
	l.goes.Wait()
	if l.dials[2] == nil {
		t.Fatal("member 2, at the address node 1's list names as its own, is not dialed")
	}
	if l.dials[1] != nil {
		t.Fatal("node 1 dials itself")
	}
}
