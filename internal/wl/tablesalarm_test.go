package wl

import "testing"

// The history an update pushes is counted as the tables grow by it
// (#1034): an update of a live key, one entry; a Txn, its branch that
// pushes more, a key twice counted once. A new key's growth, and a
// deleted key's put back, are the key cap's, counted as creates.
func TestTheHistoryOfAPutIsCountedAsTheTablesGrow(t *testing.T) {
	st, l := newTestStore(t)
	putValue(t, st, l, "/h/live", "v")
	putValue(t, st, l, "/h/gone", "v")
	del(t, st, "/h/gone")
	check := func(what, key string, want int64) {
		t.Helper()
		grow, _, hist := st.growth(kPut, putOf(key, "v2"), 0)
		if hist != want {
			t.Fatalf("%s: %d bytes of history counted, want %d", what, hist, want)
		}
		before := st.tableBytes()
		putValue(t, st, l, key, "v2")
		if got := st.tableBytes() - before; got != grow+hist {
			t.Fatalf("%s: the tables grew by %d bytes, %d counted (%d of keys, %d of history)", what, got, grow+hist, grow, hist)
		}
	}
	check("an update of a live key", "/h/live", histEntBytes)
	check("a put of a deleted key, the key cap's as a create", "/h/gone", 0)
	check("a new key", "/h/new", 0)
	twice := appendBytesField(appendBytesField(nil, 2, appendBytesField(nil, 2, putOf("/h/live", "v"))), 2, appendBytesField(nil, 2, putOf("/h/live", "v")))
	if _, _, hist := st.growth(kTxn, twice, 0); hist != histEntBytes {
		t.Fatalf("a Txn that puts a key twice counts %d bytes of history, want %d", hist, histEntBytes)
	}
	fail := append(appendBytesField(nil, 3, appendBytesField(nil, 2, putOf("/h/live", "v"))), appendBytesField(nil, 3, appendBytesField(nil, 2, putOf("/h/new", "v")))...)
	both := append(appendBytesField(nil, 2, appendBytesField(nil, 2, putOf("/h/live", "v"))), fail...)
	if _, _, hist := st.growth(kTxn, both, 0); hist != 2*histEntBytes {
		t.Fatalf("a Txn counts %d bytes of history, want its costlier branch's %d", hist, 2*histEntBytes)
	}
}
