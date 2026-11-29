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
