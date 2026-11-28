package wl

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc/codes"
)

// partClient is a client of n that has read its preface.
func partClient(t *testing.T, n *node, idx int) *client {
	t.Helper()
	b, err := aes.NewCipher(make([]byte, 16))
	if err != nil {
		t.Fatal(err)
	}
	g, err := cipher.NewGCM(b)
	if err != nil {
		t.Fatal(err)
	}
	c := newClient(&handoff{fd: -1, wr: aeadDir{aead: g}, rd: aeadDir{aead: g}}, n)
	c.idx, c.gen, c.preface = idx, 1, true
	c.takeBufs()
	return c
}

// putPart is the frames of the start of a Put of partSize bytes on
// stream sid, its headers and first part bytes, or of part more bytes of
// it when first is false, and a PING behind them.
func putPart(t *testing.T, sid uint32, first bool) []byte {
	t.Helper()
	var buf, hb bytes.Buffer
	fr := http2.NewFramer(&buf, nil)
	var p []byte
	if first {
		enc := hpack.NewEncoder(&hb)
		for _, f := range []hpack.HeaderField{
			{Name: ":method", Value: "POST"},
			{Name: ":scheme", Value: "https"},
			{Name: ":path", Value: "/etcdserverpb.KV/Put"},
			{Name: ":authority", Value: "localhost"},
			{Name: "content-type", Value: "application/grpc"},
			{Name: "te", Value: "trailers"},
		} {
			if err := enc.WriteField(f); err != nil {
				t.Fatal(err)
			}
		}
		if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: sid, BlockFragment: hb.Bytes(), EndHeaders: true}); err != nil {
			t.Fatal(err)
		}
		p = binary.BigEndian.AppendUint32([]byte{0}, partSize)
	}
	p = append(p, make([]byte, part-len(p))...)
	if err := fr.WriteData(sid, false, p); err != nil {
		t.Fatal(err)
	}
	if err := fr.WritePing(false, [8]byte{1}); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// partNode is a node of a 128 MiB budget with clients a and b, whose read
// half of the client buffers other clients fill; feed has a client's
// frames read, and tooMany counts the Puts refused as too many requests.
func partNode(t *testing.T) (n *node, a, b *client, l *loop, feed func(*client, []byte), tooMany func() int64) {
	t.Helper()
	n, _ = testNode(t)
	n.now = time.Now()
	n.sizes, n.connOut, n.maxStreams = sizeFor(128<<20), 64<<10, defaultMaxStreams
	a, b = partClient(t, n, 0), partClient(t, n, 1)
	n.socks, n.gens = []any{a, b}, []uint16{1, 1}
	n.connIn = n.sizes.connIn(n.active)
	n.cpool = n.sizes.clientInBufs() // other clients hold the rest
	feed = func(c *client, p []byte) {
		t.Helper()
		c.pt, c.pr, c.pw = append(c.pt[:0], p...), 0, len(p)
		if err := c.frames(n); err != nil {
			t.Fatal(err)
		}
	}
	tooMany = func() int64 { return n.gs.calls[kPut].handled[codes.ResourceExhausted] }
	return n, a, b, &loop{n: n}, feed, tooMany
}

const partSize, part = 64 << 10, 16 << 10

// A client whose window ran low while the read half is full waits in line
// for more, and its connection goes on being read: the PING behind its
// part is answered at once. Before, its part stopped the whole
// connection (#735). With room it gets its window topped up; with none,
// the first in line takes the turn, with room of the reserve, and goes on
// past the read half. The turn ends once its client holds no request in
// part, and the room the read half is past its half by stays lent until
// the window comes back, as its client goes idle.
func TestAClientWaitsInLineForWindow(t *testing.T) {
	n, a, b, l, feed, tooMany := partNode(t)
	half := n.sizes.clientInBufs()

	feed(a, putPart(t, 1, true))
	if a.creditNeed == 0 || len(n.waiting) != 1 || a.pr != a.pw || a.partial != part || tooMany() != 0 || n.cpool != half {
		t.Fatalf("a part, the read half full: waits for %d, %d wait, %d bytes unread, %d held in part, %d refused, %d of %d held",
			a.creditNeed, len(n.waiting), a.pw-a.pr, a.partial, tooMany(), n.cpool, half)
	}
	// The read half gets room: a's window is topped up.
	n.cpool -= a.creditNeed
	l.serveWaiting()
	if a.creditNeed != 0 || len(n.waiting) != 0 || a.cwin != initialWindow+a.rest || n.inTurn != nil || n.cpool != half {
		t.Fatalf("with room: waits for %d, %d wait, window %d, want %d, turn %v, %d of %d held", a.creditNeed, len(n.waiting), a.cwin, initialWindow+a.rest, n.inTurn != nil, n.cpool, half)
	}

	// No room comes for b: the first in line takes the turn, and goes on
	// past the read half.
	feed(b, putPart(t, 3, true))
	l.serveWaiting()
	if n.inTurn != b || b.creditNeed != 0 || b.cwin != initialWindow+b.rest || n.cpool <= half || n.reserved != n.turnRoom {
		t.Fatalf("no room: turn %v, b waits for %d with a window of %d, %d of %d held, %d of the reserve's %d taken",
			n.inTurn == b, b.creditNeed, b.cwin, n.cpool, half, n.turnRoom, n.reserved)
	}
	// It holds no request in part: the turn ends, and its room stays lent
	// while its window holds the read half past its half.
	b.endStream(b.get(3))
	l.serveWaiting()
	if n.inTurn != nil || n.reserved != n.cpool-half {
		t.Fatalf("b's request done: turn %v, %d of the reserve taken, the read half %d past its half", n.inTurn != nil, n.reserved, n.cpool-half)
	}
	b.giveBufs()
	l.serveWaiting()
	if n.reserved != 0 || n.turnRoom != 0 {
		t.Fatalf("b idle: %d of the reserve still taken", n.reserved)
	}
}

// A turn lasts requestTimeout at most: a client that took it and sends
// no more of its requests in part has them refused.
func TestATurnEndsAtRequestTimeout(t *testing.T) {
	n, a, _, l, feed, tooMany := partNode(t)
	feed(a, putPart(t, 1, true))
	feed(a, putPart(t, 3, true))
	l.serveWaiting()
	if n.inTurn != a || a.partial != 2*part || n.reserved == 0 {
		t.Fatalf("no room: turn %v, a holds %d in part, %d of the reserve taken", n.inTurn == a, a.partial, n.reserved)
	}
	n.now = n.now.Add(requestTimeout)
	l.serveWaiting()
	if n.inTurn != nil || a.partial != 0 || tooMany() != 2 || a.get(1) != nil || a.get(3) != nil {
		t.Fatalf("at requestTimeout: turn %v, a holds %d in part, %d refused", n.inTurn != nil, a.partial, tooMany())
	}
}

// A client that waits in line for window is never refused for it, however
// long it waits: the reserve may be spent on replies, and no turn can
// help it, but a request that fits is not refused for want of room.
func TestAClientThatWaitsForWindowIsNotRefused(t *testing.T) {
	n, a, _, l, feed, tooMany := partNode(t)
	n.reserved = n.sizes.reserve() // replies hold the reserve: no turn
	feed(a, putPart(t, 1, true))
	n.now = n.now.Add(3 * requestTimeout)
	l.serveWaiting()
	if tooMany() != 0 || a.creditNeed == 0 || a.partial != part || n.inTurn != nil {
		t.Fatalf("after %v in line: %d refused, waits for %d, holds %d in part, turn %v", 3*requestTimeout, tooMany(), a.creditNeed, a.partial, n.inTurn != nil)
	}
}

// DATA past the window the node gave is a connection error,
// FLOW_CONTROL_ERROR, as RFC 9113 §6.9.1 has it, and takes nothing of
// the read half.
func TestDataPastTheWindowIsAFlowControlError(t *testing.T) {
	n, a, _, _, _, _ := partNode(t)
	a.cwin = part - 1
	before := n.cpool
	p := putPart(t, 1, true)
	a.pt, a.pr, a.pw = append(a.pt[:0], p...), 0, len(p)
	if err := a.frames(n); !errors.Is(err, errFlowControl) {
		t.Fatalf("DATA past the window: %v, want FLOW_CONTROL_ERROR", err)
	}
	if n.cpool != before {
		t.Fatalf("the read half went from %d to %d", before, n.cpool)
	}
}

// Window is given by demand: a client is topped up to HTTP/2's initial
// window for requests it has not started, and to the rest of each request
// it holds in part. Window can never be taken back, so a busy client
// given a share it did not send kept the read half from others for good
// (TestAWritesReplyWaitsForTheReserve on a window of a share).
func TestWindowIsGivenByDemand(t *testing.T) {
	n, a, _, _, feed, _ := partNode(t)
	n.cpool = 0 // the read half has room
	feed(a, putPart(t, 1, true))
	if want := int64(initialWindow) + partSize + 5 - part; a.rest != partSize+5-part || a.cwin != want {
		t.Fatalf("a Put of %d bytes with %d sent: rest %d, window %d, want %d and %d", partSize, part, a.rest, a.cwin, partSize+5-part, want)
	}
	feed(a, putPart(t, 1, false))
	feed(a, putPart(t, 1, false))
	feed(a, putPart(t, 1, false))
	feed(a, putPart(t, 1, false)) // its last 5 bytes, and 16 KiB of nothing more
	if a.get(1) != nil && a.partial != 0 || a.rest != 0 || a.cwin > initialWindow {
		t.Fatalf("the Put whole: %d held in part, rest %d, window %d, want at most %d", a.partial, a.rest, a.cwin, initialWindow)
	}
}
