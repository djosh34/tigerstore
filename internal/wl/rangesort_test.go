package wl

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// A Range sorted otherwise than by value, sent in pieces, holds a
// sortedKey for each candidate within the client pool and its reserve
// (selRoom): at 83 MiB, a Range sorted by mod revision with a limit of
// one over as many keys as fit is served newest first, and over one key
// more it is refused before it plans any record (#970). Before, its sort
// had no cap: 16 MB over a million keys, for a reply of one. Planning
// allocates within that room too, and the planned Range keeps only the
// keys it sends (#980's review).
func TestARangeSortedInPiecesSortsWithinTheBudget(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(1, 0)
	n.sizes = sizeFor(83 << 20)
	fit := int(n.selRoom() / selKeySize)
	for i := range fit + 1 {
		id, err := st.intern(fmt.Appendf(nil, "/k/%07d", i))
		if err != nil {
			t.Fatal(err)
		}
		st.rev++
		if _, err := st.put(id, []byte("v"), 0, st.rev, l.add("v"), false); err != nil {
			t.Fatal(err)
		}
	}
	st.endApply()
	sortedByMod := func(end []byte, limit int, keysOnly bool) []byte {
		m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, end)
		m = appendVarintField(m, 3, uint64(limit))
		m = appendVarintField(m, 5, 2) // descending
		m = appendVarintField(m, 6, 3) // by mod revision
		if keysOnly {
			m = appendVarintField(m, 8, 1)
		}
		return m
	}
	// It sends one key, all but one key (what it sends stays, and the
	// sort's other candidates must not be copied beside it: #980's
	// review), and past its room none.
	for i, c2 := range []struct {
		end    []byte
		limit  int
		served bool
	}{
		{fmt.Appendf(nil, "/k/%07d", fit), 1, true},
		{fmt.Appendf(nil, "/k/%07d", fit), fit - 1, true},
		{[]byte("/l"), 1, false},
	} {
		// A client of its own, whose output a fresh HPACK decoder reads.
		c := newClient(&handoff{fd: -1, plain: true}, n)
		c.takeBufs()
		c.idx, c.gen = i, 1
		n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
		n.clients = i + 1
		n.connOut = n.sizes.connOut(1)
		s := c.newStream(1, kRange)
		// A window too small for its reply holds it planned (drain opens
		// it).
		c.flow.conn, s.win = 8, 8
		before := n.stats.bigRanges
		msg := sortedByMod(c2.end, c2.limit, c2.served)
		if !c2.served {
			// Served as a Range is, with its values, it is refused before
			// any value is read (#980's review): every record was let go,
			// and none is loaded back.
			var req rangeReq
			if err := parseRange(msg, &req); err != nil {
				t.Fatal(err)
			}
			dropRecords(st)
			loads := st.loads
			n.serveRange(c, s, &req, msg)
			planned := n.stats.bigRanges > before
			if msg := trailerMessage(t, c); planned || !strings.Contains(msg, "refused past") || st.loads != loads {
				t.Fatalf("over %d keys: planned %v, loaded %d values, answered %q; want refused past its room, none loaded", fit+1, planned, st.loads-loads, msg)
			}
			continue
		}
		took := allocated(func() { n.startBig(c, s, msg) })
		planned := n.stats.bigRanges > before
		// Planned: its sort stayed within the room, and it keeps only the
		// keys it sends.
		if len(n.bigs) != 1 {
			t.Fatalf("over %d keys: %d ranges planned and waiting to send, want 1", fit, len(n.bigs))
		}
		if kept := cap(n.bigs[0].sorted); took > n.selRoom()+selSlack || kept != c2.limit {
			t.Fatalf("over %d keys, sending %d: planning allocated %d bytes (%.2fx its %d bytes of room), and kept %d keys", fit, c2.limit, took, float64(took)/float64(n.selRoom()), n.selRoom(), kept)
		}
		t.Logf("over %d keys, sending %d: planning allocated %d bytes, %.2fx its %d bytes of room", fit, c2.limit, took, float64(took)/float64(n.selRoom()), n.selRoom())
		newest := fmt.Appendf(nil, "/k/%07d", fit-1)
		if got := drain(t, n, c); !planned || !bytes.Contains(got, newest) {
			t.Fatalf("over %d keys: planned %v, the newest key %s sent %v; want both", fit, planned, newest, bytes.Contains(got, newest))
		}
	}
}

// trailerMessage is the grpc-message of the trailers client c has to
// send.
func trailerMessage(t *testing.T, c *client) string {
	t.Helper()
	c.seal()
	fr := http2.NewFramer(nil, &readOnly{c.out[c.ow:]})
	fr.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	msg := ""
	for {
		f, err := fr.ReadFrame()
		if errors.Is(err, io.EOF) {
			return msg
		}
		if err != nil {
			t.Fatal(err)
		}
		if h, ok := f.(*http2.MetaHeadersFrame); ok && grpcMessage(h) != "" {
			msg = grpcMessage(h)
		}
	}
}

// A sorted Range plans only while no other sorted one is planned, the
// ones queued after it too (#980's review): a sorted Range waits behind
// an unsorted one on its connection, another connection's sorted Range
// plans meanwhile, and when the unsorted one ends the first sorted one
// still waits, for the second to end. Before, it planned as soon as its
// connection was free, beside the second, and the node held both sorts'
// keys at once.
func TestASortedRangeWaitsForOneQueuedAfterIt(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(1, 0)
	n.sizes = sizeFor(83 << 20)
	for i := range 3 {
		id, err := st.intern(fmt.Appendf(nil, "/k/%d", i))
		if err != nil {
			t.Fatal(err)
		}
		st.rev++
		if _, err := st.put(id, []byte("v"), 0, st.rev, l.add("v"), false); err != nil {
			t.Fatal(err)
		}
	}
	st.endApply()
	rangeOf := func(sorted bool) []byte {
		m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, []byte("/l"))
		m = appendVarintField(m, 3, 1) // limit
		if sorted {
			m = appendVarintField(m, 5, 2) // descending
			m = appendVarintField(m, 6, 3) // by mod revision
		}
		return m
	}
	n.connOut = n.sizes.connOut(2)
	var cs [2]*client
	for i := range cs {
		c := newClient(&handoff{fd: -1, plain: true}, n)
		c.takeBufs()
		c.idx, c.gen = i, 1
		c.flow.conn = 1 << 30
		n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
		n.clients = i + 1
		cs[i] = c
	}
	a, b := cs[0], cs[1]
	// Each stream's window, too small for its reply, holds it planned.
	start := func(c *client, sid uint32, sorted bool) {
		s := c.newStream(sid, kRange)
		s.win = 8
		n.startBig(c, s, rangeOf(sorted))
	}
	sortsPlanned := func() int {
		k := 0
		for _, g := range n.bigs {
			if g.planned && g.sorts {
				k++
			}
		}
		return k
	}
	start(a, 1, false) // unsorted, planned
	start(a, 3, true)  // waits for a's unsorted one
	start(b, 1, true)  // plans: no sorted one is planned
	if len(n.bigs) != 3 || !n.bigs[0].planned || n.bigs[1].planned || !n.bigs[2].planned {
		t.Fatalf("queued %d ranges; want a's unsorted and b's sorted one planned, a's sorted one waiting", len(n.bigs))
	}
	// a's unsorted Range ends.
	a.windowUpdate(1, 1<<30)
	for i := 0; n.bigReady(); i++ {
		if i > 100 {
			t.Fatal("a's unsorted Range does not end")
		}
		n.pumpBig()
	}
	if len(n.bigs) != 2 || sortsPlanned() != 1 || n.bigs[0].c != a || n.bigs[0].planned {
		t.Fatalf("once a's unsorted Range ended: %d ranges queued, %d sorted ones planned; want 2, and a's waiting for b's", len(n.bigs), sortsPlanned())
	}
	// b's ends, and a's plans then.
	drain(t, n, b)
	if len(n.bigs) != 1 || !n.bigs[0].planned || n.bigs[0].c != a {
		t.Fatalf("once b's sorted Range ended: %d ranges queued; want a's sorted one, planned", len(n.bigs))
	}
	a.windowUpdate(3, 1<<30) // drain opens stream 1 only
	drain(t, n, a)
	if len(n.bigs) != 0 {
		t.Fatalf("%d ranges left queued, want none", len(n.bigs))
	}
}

// A range sorted past its room always goes in pieces, so serveRange
// refuses from its keys' states the range planBig refuses (#980's
// review): one record more than selRoom holds keys for, each of the
// least size, passes oneShot at every budget, with one client, whose
// share is the largest.
func TestASortPastItsRoomGoesInPieces(t *testing.T) {
	least := int64(kvSize(1, 0, 1, 1, 1, 0)) // a one-byte key, no value or lease
	for _, budget := range []int64{83 << 20, 99 << 20, 120 << 20, 140 << 20, 161 << 20, 1 << 30, 3 << 30, 16 << 30, 64 << 30} {
		n := &node{sizes: sizeFor(budget)}
		n.connOut = n.sizes.connOut(1)
		if recs := (n.selRoom()/selKeySize + 1) * least; recs <= n.oneShot() {
			t.Errorf("at %d MiB, %d keys' records are %d bytes, within the %d built at once", budget>>20, n.selRoom()/selKeySize+1, recs, n.oneShot())
		}
	}
}
