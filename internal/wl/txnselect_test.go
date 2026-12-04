package wl

import (
	"bytes"
	"fmt"
	"runtime"
	"testing"
)

// A Txn's range sorted otherwise than by value holds a sortedKey for each
// candidate it sorts, within the client pool and its reserve (selRoom):
// at 83 MiB, a range sorted by mod revision with a limit of one over as
// many keys as fit is served in etcd's order, and over one key more it is
// refused before it reads any, with no records (#967). Before, the
// selection had no cap: 16 MB over a million keys, for a reply of one.
// What it allocates to select them stays within that room too: append's
// growth took it past (#980's review).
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
	took := allocated(func() { _, _, _ = n.txnRange(&txnRun{reply: true}, &r) })
	if took > n.selRoom()+selSlack {
		t.Fatalf("over %d keys, the selection allocated %d bytes, past %d bytes of room", fit, took, n.selRoom())
	}
	if count, _, err := n.txnRange(&tr, &r); err != nil || count != int64(fit) || len(tr.kvs) != 1 || tr.big {
		t.Fatalf("over %d keys: %d records, count %d, refused %v, %v; want the newest key", fit, len(tr.kvs), count, tr.big, err)
	}
	if want := fmt.Appendf(nil, "/k/%07d", fit-1); !bytes.Contains(tr.kvs[0], want) {
		t.Fatalf("over %d keys sorted by mod revision, newest first: got %q, want %s", fit, tr.kvs[0], want)
	}
	// Unsorted and with no limit over them all, it is refused as too
	// large, with the size of its records (#980's review: it said 0).
	all := rangeReq{key: []byte("/k/"), end: []byte("/l"), keysOnly: true}
	tr = txnRun{reply: true}
	if _, _, err := n.txnRange(&tr, &all); err != nil || !tr.big || tr.size <= replyRoom {
		t.Fatalf("an unsorted range over %d keys: refused %v with size %d, %v; want refused with its records' size, past %d", fit+1, tr.big, tr.size, err, replyRoom)
	}
	r.end = []byte("/l")
	tr = txnRun{reply: true}
	if count, _, err := n.txnRange(&tr, &r); err != nil || count != 0 || len(tr.kvs) != 0 || !tr.selFull {
		t.Fatalf("over %d keys, one past %d bytes of selection: %d records, count %d, refused %v, %v; want it refused", fit+1, n.selRoom(), len(tr.kvs), count, tr.selFull, err)
	}
}

// selSlack is what a sorted range's tests allow past selRoom: the reply's
// record and the bookkeeping around it.
const selSlack = 256 << 10

// allocated is the bytes the heap allocated while f ran.
func allocated(f func()) int64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return int64(after.TotalAlloc - before.TotalAlloc)
}
