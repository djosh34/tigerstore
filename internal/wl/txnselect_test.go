package wl

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"weak"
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
	// Its candidates are those that pass its filters: over the same keys,
	// the two oldest filtered out, it is served (#980's re-check).
	r.minMod = 3
	tr = txnRun{reply: true}
	if count, _, err := n.txnRange(&tr, &r); err != nil || count != int64(fit+1) || len(tr.kvs) != 1 || tr.big || !bytes.Contains(tr.kvs[0], last) {
		t.Fatalf("over %d keys, the two oldest filtered out: %d records, count %d, refused %v, %v; want the newest, %s", fit+1, len(tr.kvs), count, tr.big, err, last)
	}
}

// A Txn's sorted range lets go of the scratch an earlier Txn left before
// it allocates a larger one (#980's review): with the scratch warm, at
// selKeep keys, a sort over as many keys as fit held both while it read
// its selected record, 7,602,176 bytes against 7,536,640 of room.
func TestATxnsSortLetsGoOfTheScratchItOutgrows(t *testing.T) {
	st, l := newTestStore(t)
	defer func() { _ = st.close() }()
	n := &node{st: st, sizes: sizeFor(83 << 20)}
	n.connOut = n.sizes.connOut(1)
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
	r := rangeReq{key: []byte("/k/"), end: fmt.Appendf(nil, "/k/%07d", selKeep), limit: 1, sortTarget: sortByMod, sortOrder: sortDescend}
	if _, _, err := n.txnRange(&txnRun{reply: true}, &r); err != nil || cap(n.selKeys) != selKeep {
		t.Fatalf("over %d keys: scratch of %d keys kept, %v; want %d", selKeep, cap(n.selKeys), err, selKeep)
	}
	old := weak.Make(&n.selKeys[:1][0])
	// Over them all, it reads its one selected record from the log, the
	// old scratch let go by then.
	dropRecords(st)
	held, reads := true, 0
	st.log = hookedLog{l, func() {
		reads++
		runtime.GC()
		runtime.GC()
		held = old.Value() != nil
	}}
	r.end = []byte("/l")
	tr := txnRun{reply: true}
	if count, _, err := n.txnRange(&tr, &r); err != nil || count != int64(fit) || len(tr.kvs) != 1 {
		t.Fatalf("over %d keys: %d records, count %d, %v; want the newest", fit, len(tr.kvs), count, err)
	}
	if reads == 0 || held {
		t.Fatalf("over %d keys: %d values read, the old scratch of %d keys held while reading %v; want it let go", fit, reads, selKeep, held)
	}
}

// A Txn's range sorted by value lets go of the scratch an earlier Txn
// left once its candidates outgrow it (#980's review): with the scratch
// warm, at selKeep keys, a sort by value over more candidates to load
// held the old scratch while it read their values.
func TestATxnsSortByValueLetsGoOfTheScratchItOutgrows(t *testing.T) {
	st, l := newTestStore(t)
	defer func() { _ = st.close() }()
	n := &node{st: st, sizes: sizeFor(83 << 20)}
	n.connOut = n.sizes.connOut(1)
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
	r := rangeReq{key: []byte("/k/"), end: fmt.Appendf(nil, "/k/%07d", selKeep), limit: 1, sortTarget: sortByMod, sortOrder: sortDescend}
	if _, _, err := n.txnRange(&txnRun{reply: true}, &r); err != nil || cap(n.selKeys) != selKeep {
		t.Fatalf("over %d keys: scratch of %d keys kept, %v; want %d", selKeep, cap(n.selKeys), err, selKeep)
	}
	old := weak.Make(&n.selKeys[:1][0])
	// Sorted by value over them all, with every record let go: it loads
	// them all, past the old scratch, and reads their values.
	dropRecords(st)
	held, reads := true, 0
	st.log = hookedLog{l, func() {
		if reads++; reads == 1 {
			runtime.GC()
			runtime.GC()
			held = old.Value() != nil
		}
	}}
	byValue := rangeReq{key: []byte("/k/"), end: []byte("/l"), limit: 1, sortTarget: sortByValue, sortOrder: sortAscend}
	tr := txnRun{reply: true}
	if count, _, err := n.txnRange(&tr, &byValue); err != nil || count != keys || len(tr.kvs) != 1 || tr.big {
		t.Fatalf("sorted by value over %d keys: %d records, count %d, refused %v, %v; want one", keys, len(tr.kvs), count, tr.big, err)
	}
	if reads == 0 || held {
		t.Fatalf("sorted by value over %d keys: %d values read, the old scratch of %d keys held while reading %v; want it let go", keys, reads, selKeep, held)
	}
}

// hookedLog is a memLog that calls on before each read.
type hookedLog struct {
	*memLog
	on func()
}

func (h hookedLog) read(p []byte, off int64) error {
	h.on()
	return h.memLog.read(p, off)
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

// A Txn's range that does not sort scans its keys once to size its
// reply, and reads only what it returns after (#980's re-check): with a
// limit, it stops once it read them, and counting only, it reads none.
// Before, it scanned them all twice, where main scanned once. A value it
// reads that fails its check fails the range (#980's L3 check).
func TestATxnsUnsortedRangeScansItsKeysOnce(t *testing.T) {
	st, l := newTestStore(t)
	defer func() { _ = st.close() }()
	const keys = 1000
	for i := range keys {
		id, err := st.intern(fmt.Appendf(nil, "/k/%04d", i))
		if err != nil {
			t.Fatal(err)
		}
		st.rev++
		if _, err := st.put(id, []byte("v"), 0, st.rev, l.add("v"), false); err != nil {
			t.Fatal(err)
		}
	}
	st.endApply()
	for _, c := range []struct {
		what    string
		r       rangeReq
		records int
		more    bool
		visits  int // keys its scans visit
	}{
		{"limited", rangeReq{key: []byte("/k/"), end: []byte("/l"), limit: 1}, 1, true, keys + 1},
		{"counting only", rangeReq{key: []byte("/k/"), end: []byte("/l"), countOnly: true}, 0, false, keys},
		{"all", rangeReq{key: []byte("/k/"), end: []byte("/l")}, keys, false, 2 * keys},
	} {
		for _, hooked := range []bool{false, true} {
			// A node as it runs, with no hook, answers the same.
			n := &node{st: st, sizes: sizeFor(83 << 20)}
			n.connOut = n.sizes.connOut(1)
			visited := 0
			if hooked {
				n.testTxnScanned = func() { visited++ }
			}
			tr := txnRun{reply: true}
			count, more, err := n.txnRange(&tr, &c.r)
			if err != nil || count != keys || more != c.more || len(tr.kvs) != c.records || tr.big {
				t.Fatalf("%s, hooked %v: %d records, count %d, more %v, refused %v, %v; want %d, count %d, more %v", c.what, hooked, len(tr.kvs), count, more, tr.big, err, c.records, keys, c.more)
			}
			if hooked && visited != c.visits {
				t.Fatalf("%s: its scans visited %d keys of %d, want %d", c.what, visited, keys, c.visits)
			}
		}
	}
	// A value in the middle of the range, its record let go, fails its
	// check in the log.
	dropRecords(st)
	id, _ := st.find([]byte(fmt.Sprintf("/k/%04d", keys/2)))
	l.b[st.keys[id].voff] ^= 1
	n := &node{st: st, sizes: sizeFor(83 << 20)}
	n.connOut = n.sizes.connOut(1)
	tr := txnRun{reply: true}
	all := rangeReq{key: []byte("/k/"), end: []byte("/l")}
	if count, _, err := n.txnRange(&tr, &all); !errors.Is(err, ErrBadValue) {
		t.Fatalf("over a damaged value: count %d, %d records, %v; want %v", count, len(tr.kvs), err, ErrBadValue)
	}
}
