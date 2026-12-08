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
	sortedByMod := func(end []byte, limit int, minMod int64, keysOnly bool) []byte {
		m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, end)
		m = appendVarintField(m, 3, uint64(limit))
		m = appendVarintField(m, 5, 2) // descending
		m = appendVarintField(m, 6, 3) // by mod revision
		if keysOnly {
			m = appendVarintField(m, 8, 1)
		}
		if minMod > 0 {
			m = appendVarintField(m, 10, uint64(minMod))
		}
		return m
	}
	inRange, all := fmt.Appendf(nil, "/k/%07d", fit), []byte("/l")
	for i, c2 := range []struct {
		what   string
		end    []byte
		limit  int
		minMod int64
		serve  bool // served as a Range is (serveRange), else planned at once (startBig)
		served bool
		newest int // the key it sends first
	}{
		{what: "one key of as many as fit", end: inRange, limit: 1, served: true, newest: fit - 1},
		// What it sends stays, and the sort's other candidates must not
		// be copied beside it (#980's review).
		{what: "all but one key of as many as fit", end: inRange, limit: fit - 1, served: true, newest: fit - 1},
		// Served as a Range is, with its values, it is refused before
		// any value is read (#980's review): every record was let go, and
		// none is loaded back.
		{what: "one key more, as a Range", end: all, limit: 1, serve: true},
		// Planned at once, as it is when it grew past its room while it
		// waited, the plan refuses it (#980's re-check).
		{what: "one key more, planned", end: all, limit: 1},
		// Its candidates are those that pass its filters: the two oldest
		// do not, and it is served (#980's re-check).
		{what: "one key more, two filtered out", end: all, limit: 1, minMod: 3, serve: true, served: true, newest: fit},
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
		msg := sortedByMod(c2.end, c2.limit, c2.minMod, c2.served)
		var took int64
		if c2.serve {
			var req rangeReq
			if err := parseRange(msg, &req); err != nil {
				t.Fatal(err)
			}
			dropRecords(st)
			loads := st.loads
			n.serveRange(c, s, &req, msg)
			if !c2.served && st.loads != loads {
				t.Fatalf("%s: loaded %d values, want none", c2.what, st.loads-loads)
			}
		} else {
			took = allocated(func() { n.startBig(c, s, msg) })
		}
		planned := n.stats.bigRanges > before
		if !c2.served {
			if msg := trailerMessage(t, c); planned || !strings.Contains(msg, "refused past") {
				t.Fatalf("%s: planned %v, answered %q; want refused past its room", c2.what, planned, msg)
			}
			continue
		}
		// Planned: its sort stayed within the room, and it keeps only the
		// keys it sends.
		if len(n.bigs) != 1 {
			t.Fatalf("%s: %d ranges planned and waiting to send, want 1", c2.what, len(n.bigs))
		}
		if kept := cap(n.bigs[0].sorted); took > n.selRoom()+selSlack || kept != c2.limit {
			t.Fatalf("%s, sending %d: planning allocated %d bytes (%.2fx its %d bytes of room), and kept %d keys", c2.what, c2.limit, took, float64(took)/float64(n.selRoom()), n.selRoom(), kept)
		}
		if !c2.serve {
			t.Logf("%s, sending %d: planning allocated %d bytes, %.2fx its %d bytes of room", c2.what, c2.limit, took, float64(took)/float64(n.selRoom()), n.selRoom())
		}
		newest := fmt.Appendf(nil, "/k/%07d", c2.newest)
		if got := drain(t, n, c); !planned || !bytes.Contains(got, newest) {
			t.Fatalf("%s: planned %v, the newest key %s sent %v; want both", c2.what, planned, newest, bytes.Contains(got, newest))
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

// A sorted Range queued behind a large reply on its own connection plans,
// once that ends, with what the other sorted Ranges left of selRoom
// (#981, #980's review): with client b's sort planned and holding three
// quarters of the room, client a's over all the keys, waiting behind a's
// unsorted Range, is refused when that ends, and the planned sorts never
// hold past the room. Before #981, it waited for b's to end; planning
// with the whole room, it held both sorts past it.
func TestASortedRangeQueuedOnItsConnectionPlansWithWhatTheOthersLeave(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(1, 0)
	n.sizes = sizeFor(83 << 20)
	keys := int(n.selRoom()/selKeySize) * 3 / 4
	for i := range keys {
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
	rangeOf := func(sorted bool, limit int) []byte {
		m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, []byte("/l"))
		m = appendVarintField(m, 3, uint64(limit))
		if sorted {
			m = appendVarintField(m, 5, 2) // descending
			m = appendVarintField(m, 6, 3) // by mod revision
		}
		return appendVarintField(m, 8, 1) // keys only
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
	start := func(c *client, sid uint32, sorted bool, limit int) {
		s := c.newStream(sid, kRange)
		s.win = 8
		n.startBig(c, s, rangeOf(sorted, limit))
	}
	start(a, 1, false, 1)   // unsorted, planned
	start(a, 3, true, 1)    // waits for a's unsorted one
	start(b, 1, true, keys) // plans, holding every key it sends
	if len(n.bigs) != 3 || !n.bigs[0].planned || n.bigs[1].planned || !n.bigs[2].planned {
		t.Fatalf("queued %d ranges; want a's unsorted and b's sorted one planned, a's sorted one waiting", len(n.bigs))
	}
	// a's unsorted Range ends, and a's sorted one plans with what b's
	// leaves: a quarter of the room, past which its keys go.
	a.windowUpdate(1, 1<<30)
	for i := 0; n.bigReady(); i++ {
		if i > 100 {
			t.Fatal("a's unsorted Range does not end")
		}
		n.pumpBig()
	}
	if msg := trailerMessage(t, a); len(n.bigs) != 1 || n.bigs[0].c != b || heldBySorts(n) > n.selRoom() || !strings.Contains(msg, "refused past") {
		t.Fatalf("once a's unsorted Range ended: %d ranges queued, the planned sorts hold %d bytes of %d, a answered %q; want b's alone, within the room, a's refused past what it leaves", len(n.bigs), heldBySorts(n), n.selRoom(), msg)
	}
	b.windowUpdate(1, 1<<30)
	drain(t, n, b)
	if len(n.bigs) != 0 {
		t.Fatalf("%d ranges left queued, want none", len(n.bigs))
	}
}

// A sorted Range within the whole room on arrival, but past what the
// sorted Ranges being sent leave of it, is refused before any value is
// read (#1136): with client b's sort planned and holding fifteen
// sixteenths of the room, client a's over 100,000 of the keys, whose
// records go in pieces, is refused from its keys' states. Before, it
// read a piece of values, fetched if they were away, and was refused
// when planned.
func TestASortedRangePastWhatTheOthersLeaveIsRefusedBeforeItReads(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	n.st = st
	st.setBudget(1, 0)
	n.sizes = sizeFor(83 << 20)
	keys := int(n.selRoom()/selKeySize) * 15 / 16
	for i := range keys {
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
	sorted := func(end string, limit int) []byte {
		m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, []byte(end))
		m = appendVarintField(m, 3, uint64(limit))
		m = appendVarintField(m, 5, 2)    // descending
		return appendVarintField(m, 6, 3) // by mod revision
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
	sb := b.newStream(1, kRange)
	sb.win = 8 // too small for its reply: it stays planned
	n.startBig(b, sb, appendVarintField(sorted("/l", keys), 8, 1))
	if len(n.bigs) != 1 || !n.bigs[0].planned {
		t.Fatalf("b's sorted Range: %d queued; want it planned", len(n.bigs))
	}
	msg := sorted("/k/0100000", 1)
	var req rangeReq
	if err := parseRange(msg, &req); err != nil {
		t.Fatal(err)
	}
	dropRecords(st)
	loads := st.loads
	n.serveRange(a, a.newStream(1, kRange), &req, msg)
	if got := trailerMessage(t, a); st.loads != loads || len(n.bigs) != 1 || !strings.Contains(got, "refused past") {
		t.Fatalf("a's sorted Range over 100000 keys, past what b's leaves: %d values read, %d ranges queued, answered %q; want it refused with none read", st.loads-loads, len(n.bigs), got)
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

// A sorted Range within its room on arrival that grows past the room
// while it waits to be planned is refused by the plan (#980's re-check).
// It waits behind a large reply on its own connection, the one wait left
// (#981), one key is added meanwhile, and once that reply ends it is
// refused.
func TestASortedRangeThatGrowsPastItsRoomWhileItWaitsIsRefusedWhenPlanned(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(1, 0)
	n.sizes = sizeFor(83 << 20)
	fit := int(n.selRoom() / selKeySize)
	put := func(i int) {
		t.Helper()
		id, err := st.intern(fmt.Appendf(nil, "/k/%07d", i))
		if err != nil {
			t.Fatal(err)
		}
		st.rev++
		if _, err := st.put(id, []byte("v"), 0, st.rev, l.add("v"), false); err != nil {
			t.Fatal(err)
		}
	}
	for i := range fit {
		put(i)
	}
	st.endApply()
	n.connOut = n.sizes.connOut(1)
	a := newClient(&handoff{fd: -1, plain: true}, n)
	a.takeBufs()
	a.idx, a.gen = 0, 1
	n.socks, n.gens = append(n.socks, a), append(n.gens, 1)
	n.clients = 1
	// a's unsorted Range over a few keys, planned and held by its window.
	su := a.newStream(1, kRange)
	a.flow.conn, su.win = 8, 8
	unsorted := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, fmt.Appendf(nil, "/k/%07d", 10))
	n.startBig(a, su, appendVarintField(unsorted, 8, 1))
	// a's sorted one, over as many keys as fit, with its values: within
	// its room, it reads them and waits for a's unsorted one.
	ss := a.newStream(3, kRange)
	ss.win = 8
	msg := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, []byte("/l"))
	msg = appendVarintField(msg, 3, 1) // limit
	msg = appendVarintField(msg, 5, 2) // descending
	msg = appendVarintField(msg, 6, 3) // by mod revision
	var req rangeReq
	if err := parseRange(msg, &req); err != nil {
		t.Fatal(err)
	}
	dropRecords(st)
	loads := st.loads
	n.serveRange(a, ss, &req, msg)
	if len(n.bigs) != 2 || !n.bigs[0].planned || n.bigs[1].planned {
		t.Fatalf("over %d keys: %d ranges queued; want a's sorted one waiting for its unsorted one", fit, len(n.bigs))
	}
	// Past the slots a sort reads at once (#908), it goes in pieces with
	// no value read; before #908 it read a piece of them first.
	t.Logf("over %d keys, within its room on arrival: %d values read before it waited", fit, st.loads-loads)
	put(fit)
	st.endApply()
	a.flow.conn = 1 << 30
	a.windowUpdate(1, 1<<30) // the unsorted one ends
	for i := 0; n.bigReady(); i++ {
		if i > 100 {
			t.Fatal("a's unsorted Range does not end")
		}
		n.pumpBig()
	}
	if msg := trailerMessage(t, a); len(n.bigs) != 0 || !strings.Contains(msg, "refused past") {
		t.Fatalf("over %d keys once the unsorted one ended: %d ranges queued, a answered %q; want the sorted one refused past its room", fit+1, len(n.bigs), msg)
	}
}
