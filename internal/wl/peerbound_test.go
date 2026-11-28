package wl

import (
	"encoding/binary"
	"testing"
)

// A follower sends its batch to no peer that takes less than it is sent,
// as it sends no append there: the leader's append carries the batch.
// Sent regardless, one slow peer's batches piled up past the backlog
// sizes.worst counts for it (#781).
func TestASlowPeerGetsNoBatch(t *testing.T) {
	n, _ := testNode(t)
	n.sizes = sizeFor(256 << 20)
	n.lead = 9
	peer := func() *peerOut {
		return &peerOut{sock: *newSock(&handoff{fd: -1, plain: true}, &counters{})}
	}
	slow, fast := peer(), peer()
	n.peersOut = map[uint64]*peerOut{2: slow, 3: fast}
	backlog := n.sizes.peerBacklog(len(n.peersOut))
	slow.out = make([]byte, backlog+1) // unsent: the peer reads nothing
	data := make([]byte, 64<<10)
	binary.LittleEndian.PutUint64(data[4:], 1)
	for range 16 {
		n.sendBatch(data)
	}
	if got := int64(len(slow.out)); got != backlog+1 {
		t.Fatalf("a peer %d bytes behind, past its backlog of %d, was sent %d bytes of batches", backlog+1, backlog, got-backlog-1)
	}
	if len(fast.out) < 16*len(data) {
		t.Fatalf("a peer that reads was sent %d bytes of 16 batches of %d", len(fast.out), len(data))
	}
}
