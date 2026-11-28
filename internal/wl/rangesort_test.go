package wl

import (
	"bytes"
	"fmt"
	"testing"
)

// A Range sorted otherwise than by value, sent in pieces, holds a
// sortedKey for each candidate within the client pool and its reserve
// (selRoom): at 83 MiB, a Range sorted by mod revision with a limit of
// one over as many keys as fit is served newest first, and over one key
// more it is refused before it plans any record (#970). Before, its sort
// had no cap: 16 MB over a million keys, for a reply of one.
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
	c := newClient(&handoff{fd: -1, plain: true}, n)
	c.takeBufs()
	c.idx, c.gen = 0, 1
	n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
	n.clients = 1
	n.connOut = n.sizes.connOut(1)
	sortedByMod := func(end []byte) []byte {
		m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, end)
		m = appendVarintField(m, 3, 1) // limit
		m = appendVarintField(m, 5, 2) // descending
		m = appendVarintField(m, 6, 3) // by mod revision
		return appendVarintField(m, 8, 1)
	}
	for i, c2 := range []struct {
		end    []byte
		served bool
	}{{fmt.Appendf(nil, "/k/%07d", fit), true}, {[]byte("/l"), false}} {
		s := c.newStream(uint32(2*i+1), kRange)
		before := n.stats.bigRanges
		n.startBig(c, s, sortedByMod(c2.end))
		got := drain(t, n, c)
		planned := n.stats.bigRanges > before
		newest := fmt.Appendf(nil, "/k/%07d", fit-1)
		if planned != c2.served || c2.served != bytes.Contains(got, newest) {
			t.Fatalf("over %d keys: planned %v, the newest key %s sent %v; want both %v", fit+i, planned, newest, bytes.Contains(got, newest), c2.served)
		}
	}
}
