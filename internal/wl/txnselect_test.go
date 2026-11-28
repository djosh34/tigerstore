package wl

import (
	"bytes"
	"fmt"
	"testing"
)

// A Txn's range sorted otherwise than by value holds a sortedKey for each
// candidate it sorts, within the client pool and its reserve (selRoom):
// at 83 MiB, a range sorted by mod revision with a limit of one over as
// many keys as fit is served in etcd's order, and over one key more it is
// refused before it reads any, with no records (#967). Before, the
// selection had no cap: 12 MB over a million keys, for a reply of one.
func TestATxnsSortedRangeSelectsWithinTheBudget(t *testing.T) {
	st, l := newTestStore(t)
	defer func() { _ = st.close() }()
	n := &node{st: st, sizes: sizeFor(83 << 20)}
	n.connOut = n.sizes.connOut(1)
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
	last := fmt.Appendf(nil, "/k/%07d", fit)
	r := rangeReq{key: []byte("/k/"), end: last, limit: 1, keysOnly: true, sortTarget: sortByMod, sortOrder: sortDescend}
	tr := txnRun{reply: true}
	if count, _, err := n.txnRange(&tr, &r); err != nil || count != int64(fit) || len(tr.kvs) != 1 || tr.big {
		t.Fatalf("over %d keys: %d records, count %d, refused %v, %v; want the newest key", fit, len(tr.kvs), count, tr.big, err)
	}
	if want := fmt.Appendf(nil, "/k/%07d", fit-1); !bytes.Contains(tr.kvs[0], want) {
		t.Fatalf("over %d keys sorted by mod revision, newest first: got %q, want %s", fit, tr.kvs[0], want)
	}
	r.end = []byte("/l")
	tr = txnRun{reply: true}
	if count, _, err := n.txnRange(&tr, &r); err != nil || count != 0 || len(tr.kvs) != 0 || !tr.selFull {
		t.Fatalf("over %d keys, one past %d bytes of selection: %d records, count %d, refused %v, %v; want it refused", fit+1, n.selRoom(), len(tr.kvs), count, tr.selFull, err)
	}
}
