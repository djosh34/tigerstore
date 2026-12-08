package wl

import (
	"fmt"
	"testing"
)

// A range of many keys gives its slot array back once its reply is sent:
// n.kvs keeps at most kvsKeep slots for the next. Before, it kept the
// largest range's array for good, counted nowhere: 24 bytes a candidate,
// 480 KB after this range of 20,000 keys (#1002).
func TestARangeKeepsNoLargeSlotArray(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	n.sizes = sizeFor(83 << 20)
	const keys = 20000
	for i := range keys {
		id, err := st.intern(fmt.Appendf(nil, "/k/%05d", i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.put(id, []byte("v"), 0, 1, l.add("v"), false); err != nil {
			t.Fatal(err)
		}
	}
	st.rev = 1
	st.endApply()
	c := newClient(&handoff{fd: -1, plain: true}, n)
	c.takeBufs()
	c.idx, c.gen = 0, 1
	n.socks, n.gens = []any{c}, []uint16{1}
	n.clients = 1
	n.connOut = n.sizes.connOut(1)
	s := c.newStream(1, kRange)
	c.flow.conn, s.win = 1<<30, 1<<30
	msg := appendVarintField(appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, []byte("/l")), 8, 1)
	var r rangeReq
	if err := parseRange(msg, &r); err != nil {
		t.Fatal(err)
	}
	n.serveRange(c, s, &r, msg)
	if got := sent(t, c); len(got) < keys*len("/k/00000") {
		t.Fatalf("the range sent %d bytes, short of its %d keys", len(got), keys)
	}
	if cap(n.kvs) > kvsKeep {
		t.Fatalf("after a range of %d keys, n.kvs keeps %d slots, past %d", keys, cap(n.kvs), kvsKeep)
	}
}
