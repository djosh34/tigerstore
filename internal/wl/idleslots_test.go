package wl

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// putHeaders is the HEADERS frame that opens a Put on stream sid, with
// none of its request yet.
func putHeaders(t *testing.T, sid uint32) []byte {
	t.Helper()
	var buf, hb bytes.Buffer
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
	if err := http2.NewFramer(&buf, nil).WriteHeaders(http2.HeadersFrameParam{StreamID: sid, BlockFragment: hb.Bytes(), EndHeaders: true}); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// An idle client gives its stream slots back with its buffers, though a
// stream of it is open: its open streams keep only their own size in the
// read half. Kept, the slots of idle clients with an open stream (a
// watch, a keepalive, a call whose request has not come) filled the read
// half, and a client that waited for its buffers waited for good, with
// every client behind it (#741).
func TestIdleClientsGiveTheirStreamSlotsBack(t *testing.T) {
	n, _ := testNode(t)
	n.now = time.Now()
	n.sizes, n.maxStreams = sizeFor(128<<20), defaultMaxStreams
	l := &loop{n: n}
	half := n.sizes.clientInBufs()
	k := int(half/int64(slotBytes)) + 1
	idle := make([]*client, k)
	for i := range idle {
		c := partClient(t, n, i)
		idle[i] = c
		n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
		p := putHeaders(t, 1)
		c.pt, c.pr, c.pw = append(c.pt[:0], p...), 0, len(p)
		if err := c.frames(n); err != nil {
			t.Fatal(err)
		}
		if c.get(1) == nil {
			t.Fatalf("client %d: its stream did not open", i)
		}
	}
	l.tick = 2
	l.clientTick()
	for i, c := range idle {
		if c.in != nil {
			t.Fatalf("idle client %d kept its buffers", i)
		}
	}
	if want := int64(k * streamBytes); n.cpool != want {
		t.Errorf("%d idle clients with a stream open each hold %d of the read half's %d, want %d each",
			k, n.cpool/int64(k), half, streamBytes)
	}

	// A client that waits for its buffers gets them.
	c := newClient(&handoff{fd: -1}, n)
	c.idx, c.gen, c.preface = k, 1, true
	n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
	c.starved = true
	n.waiting = append(n.waiting, c)
	l.serveWaiting()
	if c.starved || c.in == nil {
		t.Fatalf("a client that waits for its buffers was not served: %d of the read half's %d held, it needs %d", n.cpool, half, c.bufNeed())
	}

	// An idle client's stream is still its own: found when it reads
	// again, and let go of when it ends.
	a := idle[0]
	a.takeBufs()
	s := a.get(1)
	if s == nil || s.id != 1 || s.kind != kPut {
		t.Fatal("an idle client's open stream is lost once it reads again")
	}
	before := n.cpool
	a.endStream(s)
	if a.get(1) != nil || n.cpool != before-int64(streamBytes) || a.over != nil {
		t.Fatalf("its stream ended: found %v, the read half let go of %d, want %d", a.get(1) != nil, before-n.cpool, streamBytes)
	}
	b := idle[1]
	before, open := n.cpool, n.streams
	b.dropAll()
	if n.cpool != before-int64(streamBytes) || n.streams != open-1 {
		t.Fatalf("a closed idle client let go of %d of the read half and %d of the node's open streams, want %d and 1", before-n.cpool, open-n.streams, streamBytes)
	}
}

// A Txn's failure branch in the side ring names its stream by handle, so
// the span follows the stream as its idle client gives its slots back:
// it is held while the moved stream keeps the branch, and let go of once
// the stream lets go of it. Named by pointer, the span kept the slots
// given back alive, and was let go of by the copy left in them.
func TestAFailureBranchFollowsItsStream(t *testing.T) {
	n, _ := testNode(t)
	n.now = time.Now()
	n.sizes, n.maxStreams = sizeFor(128<<20), defaultMaxStreams
	c := partClient(t, n, 0)
	n.socks, n.gens = []any{c}, []uint16{1}
	p := putHeaders(t, 1)
	c.pt, c.pr, c.pw = append(c.pt[:0], p...), 0, len(p)
	if err := c.frames(n); err != nil {
		t.Fatal(err)
	}
	s := c.get(1)
	s.fail = append(n.side.reserve(4), "fail"...)
	sp := n.side.commit(s.fail, span{kind: spanFail, h: mkHandle(c, 1)})
	s.failAt = sp.start
	c.giveBufs()
	_, o := n.clientOf(sp.h)
	if c.slots != nil || o == nil || o == s || o != c.over[1] || n.cpool != int64(streamBytes) {
		t.Fatalf("the slots given back: slots %v, the span finds the moved stream %v, %d of the read half held", c.slots != nil, o != nil && o == c.over[1], n.cpool)
	}
	if n.spanFree(sp, n.now) {
		t.Fatal("the failure branch was let go of while its moved stream keeps it")
	}
	o.fail = nil // its Txn applied
	if !n.spanFree(sp, n.now) {
		t.Fatal("the failure branch was kept after its stream let go of it")
	}
}

// fillStreams opens sizes.openStreams streams at a 128 MiB budget on k
// clients of n with up to 1,024 each, through the node's admission, and
// has each client's refusals sent.
func fillStreams(t *testing.T, n *node, k int) []*client {
	t.Helper()
	n.now = time.Now()
	n.sizes, n.connOut, n.maxStreams = sizeFor(128<<20), 64<<10, defaultMaxStreams
	cs := make([]*client, k)
	for i := range cs {
		c := partClient(t, n, i)
		cs[i] = c
		n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
		for first := uint32(1); first < 2*streamSlots; first += 2 * 256 {
			var p []byte
			for sid := first; sid < first+2*256; sid += 2 {
				p = append(p, putHeaders(t, sid)...)
			}
			c.pt, c.pr, c.pw = append(c.pt[:0], p...), 0, len(p)
			if err := c.frames(n); err != nil {
				t.Fatal(err)
			}
		}
		c.seal()
		c.ow = len(c.out) // its refusals sent
	}
	return cs
}

// The streams idle clients hold open leave the read half room for one
// client to read: past sizes.openStreams a new stream is refused, and a
// client that waits for its buffers, as to read a cancellation, gets them
// once the others are idle. Eight clients with 1,024 streams each, at 128
// MiB, held all but 256 KiB of the read half, and a client needs 352 KiB
// to read (#955's review).
func TestIdleStreamsLeaveRoomForAReader(t *testing.T) {
	n, _ := testNode(t)
	l := &loop{n: n}
	idle := fillStreams(t, n, 8)
	if max := n.sizes.openStreams(); n.streams != max {
		t.Errorf("%d streams open of %d asked, want %d", n.streams, 8*streamSlots, max)
	}
	l.tick = 2
	l.clientTick()
	for i, c := range idle {
		if c.in != nil {
			t.Fatalf("idle client %d kept its buffers", i)
		}
	}
	a := idle[0]
	a.starved = true
	n.waiting = append(n.waiting, a)
	l.serveWaiting()
	if a.starved || a.in == nil {
		t.Fatalf("an idle client that reads again was not served: %d of the read half's %d held, it needs %d", n.cpool, n.sizes.clientInBufs(), a.bufNeed())
	}
}

// A client with a header block in part reads on, rather than give its
// buffers back and keep the block in the read half: kept there, the
// block took the room sizes.openStreams leaves for one reader, and the
// client could not read the rest of its own block (#955's re-check).
func TestAHeaderBlockInPartKeepsItsReader(t *testing.T) {
	n, _ := testNode(t)
	l := &loop{n: n}
	idle := fillStreams(t, n, 8)
	b := partClient(t, n, len(idle))
	n.socks, n.gens = append(n.socks, b), append(n.gens, 1)
	var hb, buf bytes.Buffer
	enc := hpack.NewEncoder(&hb)
	for _, f := range []hpack.HeaderField{
		{Name: ":method", Value: "POST"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/etcdserverpb.KV/Put"},
		{Name: ":authority", Value: "localhost"},
		{Name: "content-type", Value: "application/grpc"},
		{Name: "x-pad", Value: strings.Repeat("p", 20<<10)},
	} {
		if err := enc.WriteField(f); err != nil {
			t.Fatal(err)
		}
	}
	block := hb.Bytes()
	fr := http2.NewFramer(&buf, nil)
	if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: block[:8<<10]}); err != nil {
		t.Fatal(err)
	}
	p := buf.Bytes()
	b.pt, b.pr, b.pw = append(b.pt[:0], p...), 0, len(p)
	if err := b.frames(n); err != nil {
		t.Fatal(err)
	}
	if !b.inBlock {
		t.Fatal("the header block is not in part")
	}
	l.tick = 2
	l.clientTick()
	if b.in == nil {
		// It gave its buffers back: it waits to read the rest.
		b.starved = true
		n.waiting = append(n.waiting, b)
		l.serveWaiting()
	}
	if b.in == nil {
		t.Fatalf("a client with a header block in part cannot read the rest of it: %d of the read half's %d held, it needs %d", n.cpool, n.sizes.clientInBufs(), b.bufNeed())
	}
	buf.Reset()
	if err := fr.WriteContinuation(1, true, block[8<<10:]); err != nil {
		t.Fatal(err)
	}
	p = buf.Bytes()
	b.pt, b.pr, b.pw = append(b.pt[:0], p...), 0, len(p)
	if err := b.frames(n); err != nil {
		t.Fatal(err)
	}
	b.seal()
	b.ow = len(b.out) // its stream's refusal sent
	if b.inBlock || b.block != nil {
		t.Fatal("the header block was not taken whole")
	}
	l.tick = 4
	l.clientTick()
	a := idle[0]
	a.starved = true
	n.waiting = append(n.waiting, a)
	l.serveWaiting()
	if b.in != nil || a.in == nil {
		t.Fatalf("once the block is whole: its client kept its buffers %v, a waiting client served %v", b.in != nil, a.in != nil)
	}
}
