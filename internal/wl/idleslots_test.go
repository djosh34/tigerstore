package wl

import (
	"bytes"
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
	before = n.cpool
	b.dropAll()
	if n.cpool != before-int64(streamBytes) {
		t.Fatalf("a closed idle client let go of %d of the read half, want %d", before-n.cpool, streamBytes)
	}
}

// An idle client keeps its slots while a stream's Txn failure branch is
// in the side ring, whose span names the stream's slot, and gives them
// back once the stream lets go of it.
func TestAnIdleClientKeepsItsSlotsForAFailureBranch(t *testing.T) {
	n, _ := testNode(t)
	n.now = time.Now()
	n.sizes, n.maxStreams = sizeFor(128<<20), defaultMaxStreams
	c := partClient(t, n, 0)
	p := putHeaders(t, 1)
	c.pt, c.pr, c.pw = append(c.pt[:0], p...), 0, len(p)
	if err := c.frames(n); err != nil {
		t.Fatal(err)
	}
	s := c.get(1)
	s.fail = append(n.side.reserve(4), "fail"...)
	s.failAt = n.side.commit(s.fail, span{kind: spanFail, st: s}).start
	c.giveBufs()
	if c.slots == nil || c.get(1) != s || n.cpool != int64(slotBytes) {
		t.Fatalf("slots given back under a failure branch: slots %v, stream in place %v, %d of the read half held", c.slots != nil, c.get(1) == s, n.cpool)
	}
	s.fail = nil // its Txn applied
	c.giveBufs()
	if c.slots != nil || c.get(1) == nil || n.cpool != int64(streamBytes) {
		t.Fatalf("its failure branch let go of: slots %v, stream found %v, %d of the read half held", c.slots != nil, c.get(1) != nil, n.cpool)
	}
}
