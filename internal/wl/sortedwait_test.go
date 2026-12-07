package wl

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

// A sorted Range sent in pieces is answered at once while another sorted
// Range's client stops reading: before, one sorted Range was planned at a
// time on the node, and the others waited for good behind it (#981).
// Each plans within selRoom less what the planned ones hold: at 83 MiB,
// with client A's Range over three quarters of what fits planned and
// held unread, client B's over 1,000 keys is planned and sent, and client
// C's over all of them, past the room left, is refused at once, as is a
// Txn's range over them all, sorted by mod revision.
func TestASortedRangeWaitsBehindNoOther(t *testing.T) {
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
	// A Range sorted by mod revision, newest first, of keys /k/ to end,
	// with limit (0 for none).
	sortedByMod := func(end []byte, limit uint64) []byte {
		m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, end)
		if limit > 0 {
			m = appendVarintField(m, 3, limit)
		}
		m = appendVarintField(m, 5, 2) // descending
		m = appendVarintField(m, 6, 3) // by mod revision
		return appendVarintField(m, 8, 1)
	}
	clients := 0
	start := func(msg []byte) *client {
		c := newClient(&handoff{fd: -1, plain: true}, n)
		c.takeBufs()
		c.idx, c.gen = clients, 1
		clients++
		n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
		n.clients = clients
		n.connOut = n.sizes.connOut(1)
		s := c.newStream(1, kRange)
		// Windows too small for a reply: it stays planned until opened.
		c.flow.conn, s.win = 8, 8
		n.startBig(c, s, msg)
		return c
	}
	a := start(sortedByMod([]byte("/l"), 0))
	if len(n.bigs) != 1 || !n.bigs[0].planned {
		t.Fatal("client A's Range was not planned")
	}
	b := start(sortedByMod(fmt.Appendf(nil, "/k/%07d", 1000), 1))
	n.pumpBig()
	if len(n.bigs) != 2 || !n.bigs[1].planned {
		t.Fatal("client B's Range waits behind client A's, whose client does not read")
	}
	if got := drain(t, n, b); !bytes.Contains(got, fmt.Appendf(nil, "/k/%07d", 999)) {
		t.Fatal("client B's Range did not send its newest key")
	}
	c := start(sortedByMod([]byte("/l"), 0))
	if msg := trailerMessage(t, c); !strings.Contains(msg, "refused past") {
		t.Fatalf("client C's Range, past the room client A's holds, was answered %q; want refused at once", msg)
	}
	// A Txn's sorted range takes the same room: over every key, as A's,
	// it fits alone but is refused while A's holds three quarters of it.
	r := rangeReq{key: []byte("/k/"), end: []byte("/l"), limit: 1, keysOnly: true, sortTarget: sortByMod, sortOrder: sortDescend}
	tr := txnRun{reply: true}
	if count, _, err := n.txnRange(&tr, &r); err != nil || count != 0 || len(tr.kvs) != 0 || !tr.selFull {
		t.Fatalf("a Txn's range over %d keys sorted by mod, past the room client A's leaves: %d records, count %d, refused %v, %v; want it refused", keys, len(tr.kvs), count, tr.selFull, err)
	}
	if len(n.bigs) != 1 || n.bigs[0].c != a {
		t.Fatalf("%d large replies left; want client A's alone", len(n.bigs))
	}
}

// A sorted Range queued behind its connection's large reply, with another
// client's planned sort between them, plans with what that sort leaves,
// counted once (#1021's review): pumpBig moves the other sort down a slot
// as the large reply ends, and both slots held it until the pass ended.
// With the other sort holding three quarters of the room, the waiting
// one, over all the keys, is refused past the quarter left; counted
// twice, the room went below zero and held any. Holding half, the
// waiting one over the other half plans; counted twice, it was refused
// past 0 keys.
func TestASortedRangeCountsTheOthersOnceWhileTheyMove(t *testing.T) {
	for _, c := range []struct {
		what    string
		bHolds  int // of fit: the keys b's sort sends, numerator over 4
		aOver   int // of fit: the keys a's sort covers, numerator over 4
		planned bool
	}{
		{"b holds three quarters, a's over three quarters", 3, 3, false},
		{"b holds half, a's over half", 2, 2, true},
	} {
		t.Run(c.what, func(t *testing.T) {
			n, _ := testNode(t)
			st, l := newTestStore(t)
			t.Cleanup(func() { _ = st.close() })
			n.st = st
			st.setBudget(1, 0)
			n.sizes = sizeFor(83 << 20)
			fit := int(n.selRoom() / selKeySize)
			keys := fit * 3 / 4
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
			rangeOf := func(end []byte, sorted bool, limit int) []byte {
				m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, end)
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
				cl := newClient(&handoff{fd: -1, plain: true}, n)
				cl.takeBufs()
				cl.idx, cl.gen = i, 1
				cl.flow.conn = 1 << 30
				n.socks, n.gens = append(n.socks, cl), append(n.gens, 1)
				n.clients = i + 1
				cs[i] = cl
			}
			a, b := cs[0], cs[1]
			start := func(cl *client, sid uint32, end []byte, sorted bool, limit int) {
				s := cl.newStream(sid, kRange)
				s.win = 8
				n.startBig(cl, s, rangeOf(end, sorted, limit))
			}
			all := []byte("/l")
			start(a, 1, all, false, 1)                                                   // a's unsorted, planned
			start(b, 1, all, true, fit*c.bHolds/4)                                       // b's sort, planned between
			start(a, 3, fmt.Appendf(nil, "/k/%07d", fit*c.aOver/4), true, fit*c.aOver/4) // waits for a's unsorted
			if len(n.bigs) != 3 || !n.bigs[0].planned || !n.bigs[1].planned || n.bigs[2].planned {
				t.Fatalf("queued %d ranges; want a's unsorted and b's sorted one planned, a's sorted one waiting", len(n.bigs))
			}
			a.windowUpdate(1, 1<<30) // a's unsorted one ends
			for i := 0; n.bigReady(); i++ {
				if i > 100 {
					t.Fatal("a's unsorted Range does not end")
				}
				n.pumpBig()
			}
			held := heldBySorts(n)
			msg := trailerMessage(t, a)
			aPlanned := len(n.bigs) == 2 && n.bigs[1].c == a && n.bigs[1].planned
			if aPlanned != c.planned || held > n.selRoom() {
				t.Fatalf("a's sort planned %v, answered %q, the planned sorts hold %d bytes of %d; want planned %v, within the room", aPlanned, msg, held, n.selRoom(), c.planned)
			}
			if !c.planned {
				left := n.selRoom() - int64(fit*c.bHolds/4)*selKeySize
				if want := fmt.Sprintf("refused past %d keys", left/selKeySize); !strings.Contains(msg, want) || !strings.Contains(msg, fmt.Sprintf("within %d bytes", left)) {
					t.Fatalf("a's sort answered %q; want %q, within %d bytes", msg, want, left)
				}
			}
		})
	}
}

// A sorted Range refused on arrival, past the whole room, says so: the
// room it was counted against, not what the planned sorts leave of it
// (#1021's review). With client b's sort holding half the room, a's over
// one key more than fits was refused "past 235520 keys", the half left.
func TestASortedRangeRefusedOnArrivalNamesTheWholeRoom(t *testing.T) {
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
	sorted := func(end []byte, limit int) []byte {
		m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, end)
		m = appendVarintField(m, 3, uint64(limit))
		m = appendVarintField(m, 5, 2) // descending
		m = appendVarintField(m, 6, 3) // by mod revision
		return appendVarintField(m, 8, 1)
	}
	n.connOut = n.sizes.connOut(2)
	var cs [2]*client
	for i := range cs {
		cl := newClient(&handoff{fd: -1, plain: true}, n)
		cl.takeBufs()
		cl.idx, cl.gen = i, 1
		cl.flow.conn = 1 << 30
		n.socks, n.gens = append(n.socks, cl), append(n.gens, 1)
		n.clients = i + 1
		cs[i] = cl
	}
	a, b := cs[0], cs[1]
	sb := b.newStream(1, kRange)
	sb.win = 8
	n.startBig(b, sb, sorted(fmt.Appendf(nil, "/k/%07d", fit/2), fit/2)) // b's sort, holding half the room
	if len(n.bigs) != 1 || !n.bigs[0].planned {
		t.Fatalf("b's sort: %d ranges queued; want it planned", len(n.bigs))
	}
	sa := a.newStream(1, kRange)
	msg := sorted([]byte("/l"), 1)
	var req rangeReq
	if err := parseRange(msg, &req); err != nil {
		t.Fatal(err)
	}
	n.serveRange(a, sa, &req, msg)
	room := n.selRoom()
	want := fmt.Sprintf("refused past %d keys at this node's memory budget: its sort holds %d bytes a key at once, within %d bytes", room/selKeySize, selKeySize, room)
	if got := trailerMessage(t, a); !strings.Contains(got, want) {
		t.Fatalf("a's sort over %d keys answered %q; want %q", fit+1, got, want)
	}
}

// A sorted Range that plans lets go of the scratch an earlier Txn's sort
// left (#1021's review): that scratch, up to selKeep keys, is outside the
// room the sorts share, and was held beside a Range's sort of the whole
// room, 64 KiB past it.
func TestASortedRangeLetsGoOfATxnsIdleScratch(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	n.sizes = sizeFor(83 << 20)
	const keys = 2 * selKeep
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
	n.connOut = n.sizes.connOut(1)
	r := rangeReq{key: []byte("/k/"), end: fmt.Appendf(nil, "/k/%07d", selKeep), limit: 1, sortTarget: sortByMod, sortOrder: sortDescend}
	if _, _, err := n.txnRange(&txnRun{reply: true}, &r); err != nil || cap(n.selKeys) != selKeep {
		t.Fatalf("a Txn's sort over %d keys: scratch of %d keys kept, %v; want %d", selKeep, cap(n.selKeys), err, selKeep)
	}
	c := newClient(&handoff{fd: -1, plain: true}, n)
	c.takeBufs()
	c.idx, c.gen = 0, 1
	c.flow.conn = 1 << 30
	n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
	n.clients = 1
	s := c.newStream(1, kRange)
	s.win = 8
	m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, []byte("/l"))
	m = appendVarintField(m, 3, 1)
	m = appendVarintField(m, 5, 2)
	m = appendVarintField(m, 6, 3)
	n.startBig(c, s, appendVarintField(m, 8, 1))
	if len(n.bigs) != 1 || !n.bigs[0].planned {
		t.Fatalf("the sorted Range: %d ranges queued; want it planned", len(n.bigs))
	}
	if n.selKeys != nil {
		t.Fatalf("with a sorted Range planned, the Txn's idle scratch of %d keys is still held", cap(n.selKeys))
	}
}

// With the room wholly held, by client b's sort over every key, a sort of
// one candidate is refused, a Range's and a Txn's, and one of none is not
// (#1021's review): a room of 0 holds nothing, not any.
func TestASortWithTheRoomWhollyHeldIsRefused(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(1, 0)
	n.sizes = sizeFor(83 << 20)
	fit := int(n.selRoom() / selKeySize)
	for i := range fit {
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
	sorted := func(key, end []byte, limit int) []byte {
		m := appendBytesField(appendBytesField(nil, 1, key), 2, end)
		m = appendVarintField(m, 3, uint64(limit))
		m = appendVarintField(m, 5, 2) // descending
		m = appendVarintField(m, 6, 3) // by mod revision
		return appendVarintField(m, 8, 1)
	}
	n.connOut = n.sizes.connOut(2)
	var cs [2]*client
	for i := range cs {
		cl := newClient(&handoff{fd: -1, plain: true}, n)
		cl.takeBufs()
		cl.idx, cl.gen = i, 1
		cl.flow.conn = 1 << 30
		n.socks, n.gens = append(n.socks, cl), append(n.gens, 1)
		n.clients = i + 1
		cs[i] = cl
	}
	a, b := cs[0], cs[1]
	sb := b.newStream(1, kRange)
	sb.win = 8
	n.startBig(b, sb, sorted([]byte("/k/"), []byte("/l"), fit))
	if len(n.bigs) != 1 || !n.bigs[0].planned || int64(cap(n.bigs[0].sorted))*selKeySize != n.selRoom() {
		t.Fatalf("b's sort over %d keys: %d ranges queued; want it planned, holding the whole room", fit, len(n.bigs))
	}
	// A Range's sort of one key: refused when planned.
	sa := a.newStream(1, kRange)
	sa.win = 8
	n.startBig(a, sa, sorted([]byte("/k/"), fmt.Appendf(nil, "/k/%07d", 1), 1))
	if msg := trailerMessage(t, a); len(n.bigs) != 1 || !strings.Contains(msg, "refused past 0 keys") {
		t.Fatalf("a Range's sort of one key, the room wholly held: %d ranges queued, answered %q; want it refused past 0 keys", len(n.bigs), msg)
	}
	// A Txn's sort of one key: refused; of none: answered, with nothing.
	one := rangeReq{key: []byte("/k/"), end: fmt.Appendf(nil, "/k/%07d", 1), limit: 1, keysOnly: true, sortTarget: sortByMod, sortOrder: sortDescend}
	tr := txnRun{reply: true}
	if _, _, err := n.txnRange(&tr, &one); err != nil || !tr.selFull {
		t.Fatalf("a Txn's sort of one key, the room wholly held: refused %v, %v; want it refused", tr.selFull, err)
	}
	none := rangeReq{key: []byte("/m/"), end: []byte("/n"), limit: 1, keysOnly: true, sortTarget: sortByMod, sortOrder: sortDescend}
	tr = txnRun{reply: true}
	if count, _, err := n.txnRange(&tr, &none); err != nil || tr.selFull || tr.big || count != 0 {
		t.Fatalf("a Txn's sort of no key, the room wholly held: count %d, refused %v, %v; want it answered", count, tr.selFull, err)
	}
}

// What a sorted Range holds of the sort room goes back however it ends
// (#1021's review): sent in full, refused, its stream reset, a value it
// reads failing its check, its client gone, the store replaced under it.
// sortBytes is back to 0 each time.
func TestASortedRangeGivesItsRoomBackHoweverItEnds(t *testing.T) {
	setup := func(t *testing.T, keys int, values bool) (*node, *store, *memLog, func(end []byte, limit int) (*client, *stream)) {
		t.Helper()
		n, _ := testNode(t)
		st, l := newTestStore(t)
		t.Cleanup(func() { _ = st.close() })
		n.st = st
		st.setBudget(1, 0)
		n.sizes = sizeFor(83 << 20)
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
		n.connOut = n.sizes.connOut(2)
		start := func(end []byte, limit int) (*client, *stream) {
			c := newClient(&handoff{fd: -1, plain: true}, n)
			c.takeBufs()
			c.idx, c.gen = len(n.socks), 1
			c.flow.conn = 1 << 30
			n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
			n.clients++
			s := c.newStream(1, kRange)
			s.win = 8
			m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, end)
			m = appendVarintField(m, 3, uint64(limit))
			m = appendVarintField(m, 5, 2) // descending
			m = appendVarintField(m, 6, 3) // by mod revision
			if !values {
				m = appendVarintField(m, 8, 1)
			}
			n.startBig(c, s, m)
			return c, s
		}
		return n, st, l, start
	}
	ended := func(t *testing.T, n *node, how string) {
		t.Helper()
		if len(n.bigs) != 0 || n.sortBytes != 0 {
			t.Fatalf("%s: %d ranges queued, sortBytes %d; want none, 0", how, len(n.bigs), n.sortBytes)
		}
	}
	planned := func(t *testing.T, n *node) {
		t.Helper()
		if len(n.bigs) != 1 || !n.bigs[0].planned || n.sortBytes != 100*selKeySize {
			t.Fatalf("%d ranges queued, sortBytes %d; want one planned, holding %d", len(n.bigs), n.sortBytes, 100*selKeySize)
		}
	}
	t.Run("sent, and one refused beside it", func(t *testing.T) {
		n, _, _, start := setup(t, int(sizeFor(83<<20).clientPool+sizeFor(83<<20).reserve())/int(selKeySize), false)
		fit := int(n.selRoom() / selKeySize)
		c, _ := start([]byte("/l"), fit) // the whole room
		if n.sortBytes != n.selRoom() {
			t.Fatalf("a sort of the whole room: sortBytes %d, want %d", n.sortBytes, n.selRoom())
		}
		start(fmt.Appendf(nil, "/k/%07d", 1), 1) // one key past it: refused
		if len(n.bigs) != 1 || n.sortBytes != n.selRoom() {
			t.Fatalf("one refused beside it: %d ranges queued, sortBytes %d; want the first alone, %d", len(n.bigs), n.sortBytes, n.selRoom())
		}
		drain(t, n, c) // takes its output as its socket would
		ended(t, n, "sent in full")
	})
	t.Run("its stream reset", func(t *testing.T) {
		n, _, _, start := setup(t, 1000, false)
		c, s := start([]byte("/l"), 100)
		planned(t, n)
		c.endStream(s) // as a client's RST_STREAM ends it
		n.pumpBig()
		ended(t, n, "its stream reset")
	})
	t.Run("a value failing its check", func(t *testing.T) {
		n, st, l, start := setup(t, 1000, true)
		c, _ := start([]byte("/l"), 100)
		planned(t, n)
		dropRecords(st)
		for i := 900; i < 1000; i++ { // the newest, which it sends
			id, _ := st.find(fmt.Appendf(nil, "/k/%07d", i))
			l.b[st.keys[id].voff] ^= 1
		}
		replies := n.stats.replies
		drain(t, n, c)
		ended(t, n, "a value failing its check")
		if n.stats.replies != replies {
			t.Fatal("a value failing its check: the reply was sent whole, want it cut short")
		}
	})
	t.Run("its client gone", func(t *testing.T) {
		n, _, _, start := setup(t, 1000, false)
		c, _ := start([]byte("/l"), 100)
		planned(t, n)
		c.dead = true
		n.pumpBig()
		ended(t, n, "its client gone")
	})
	t.Run("the store replaced", func(t *testing.T) {
		n, _, _, start := setup(t, 1000, false)
		start([]byte("/l"), 100)
		planned(t, n)
		other, _ := newTestStore(t)
		t.Cleanup(func() { _ = other.close() })
		n.st = other
		n.pumpBig()
		ended(t, n, "the store replaced")
	})
}

// A Txn keeps no scratch between Txns while a sorted Range is planned
// (#1021's re-check): that scratch is outside the room the sorts share,
// and with a Range's sort holding all but one slot of it, a Txn's sort by
// value over two cold records left 2 keys beside it, 32 bytes past the
// room, which a later sort of one candidate reused; over 3000 cold
// records, up to selKeep keys past it, 64 KiB, for as long as the Range
// lived.
func TestATxnKeepsNoScratchBesideAPlannedSort(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(1, 0)
	n.sizes = sizeFor(83 << 20)
	fit := int(n.selRoom() / selKeySize)
	put := func(key string) {
		t.Helper()
		id, err := st.intern([]byte(key))
		if err != nil {
			t.Fatal(err)
		}
		st.rev++
		if _, err := st.put(id, []byte("v"), 0, st.rev, l.add("v"), false); err != nil {
			t.Fatal(err)
		}
	}
	for i := range fit - 1 {
		put(fmt.Sprintf("/k/%07d", i))
	}
	for i := range selKeep {
		put(fmt.Sprintf("/v/%04d", i))
	}
	st.endApply()
	n.connOut = n.sizes.connOut(1)
	c := newClient(&handoff{fd: -1, plain: true}, n)
	c.takeBufs()
	c.idx, c.gen = 0, 1
	c.flow.conn = 1 << 30
	n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
	n.clients = 1
	s := c.newStream(1, kRange)
	s.win = 8
	m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, []byte("/l"))
	m = appendVarintField(m, 3, uint64(fit-1))
	m = appendVarintField(m, 5, 2) // descending
	m = appendVarintField(m, 6, 3) // by mod revision
	n.startBig(c, s, appendVarintField(m, 8, 1))
	if left := n.selRoom() - n.sortBytes; len(n.bigs) != 1 || left != selKeySize {
		t.Fatalf("a Range's sort of all but one slot: %d ranges queued, %d bytes left; want it planned, %d left", len(n.bigs), left, selKeySize)
	}
	within := func(what string) {
		t.Helper()
		if held := n.sortBytes + int64(cap(n.selKeys))*selKeySize; held > n.selRoom() {
			t.Errorf("%s: the planned sort holds %d bytes and the Txn's scratch %d, %d of a room of %d", what, n.sortBytes, int64(cap(n.selKeys))*selKeySize, held, n.selRoom())
		}
	}
	byValue := func(end string) rangeReq {
		return rangeReq{key: []byte("/v/"), end: []byte(end), limit: 1, sortTarget: sortByValue, sortOrder: sortAscend}
	}
	dropRecords(st)
	two := byValue("/v/0002")
	if _, _, err := n.txnRange(&txnRun{reply: true}, &two); err != nil {
		t.Fatal(err)
	}
	within("a Txn's sort by value over two cold records")
	one := rangeReq{key: []byte("/v/"), end: []byte("/v/0001"), limit: 1, keysOnly: true, sortTarget: sortByMod, sortOrder: sortDescend}
	if tr := (txnRun{reply: true}); true {
		if _, _, err := n.txnRange(&tr, &one); err != nil || tr.selFull {
			t.Fatalf("a Txn's sort of one candidate, one slot left: refused %v, %v; want it answered", tr.selFull, err)
		}
	}
	within("then a Txn's sort of one candidate")
	dropRecords(st)
	// Over 3000, its scratch grows to at most selKeep, which it keeps.
	many := byValue("/v/3000")
	if _, _, err := n.txnRange(&txnRun{reply: true}, &many); err != nil {
		t.Fatal(err)
	}
	within("a Txn's sort by value over 3000 cold records")
	// A scratch of selKeep keys beside the planned sort, by hand, as none
	// is kept now: a Txn's sort of one candidate, one slot left, does not
	// reuse it, past the room left, and lets it go before it reads.
	n.selKeys = make([]sortedKey, 0, selKeep)
	dropRecords(st)
	kept := true
	st.log = hookedLog{l, func() { kept = n.selKeys != nil }}
	oneValue := rangeReq{key: []byte("/v/"), end: []byte("/v/0001"), limit: 1, sortTarget: sortByMod, sortOrder: sortDescend}
	if _, _, err := n.txnRange(&txnRun{reply: true}, &oneValue); err != nil || kept {
		t.Fatalf("a Txn's sort of one candidate, one slot left, a scratch of %d keys beside: kept it while it read %v, %v; want it let go", selKeep, kept, err)
	}
	st.log = l
}

// heldBySorts is what the planned sorted Ranges hold, from their sorts
// themselves, not from the node's count of it (sortBytes).
func heldBySorts(n *node) int64 {
	var held int64
	for _, g := range n.bigs {
		if g.planned {
			held += int64(cap(g.sorted)) * selKeySize
		}
	}
	return held
}
