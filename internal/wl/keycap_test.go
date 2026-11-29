package wl

import (
	"fmt"
	"testing"
)

// putOf is a PutRequest of key and value.
func putOf(key, value string) []byte {
	return appendBytesField(appendBytesField(nil, 1, []byte(key)), 2, []byte(value))
}

// putKey puts key in st as the apply does, and returns how much the
// store's tables grew.
func putKey(t *testing.T, st *store, l *memLog, key string) int64 {
	t.Helper()
	before := st.tableBytes()
	putValue(t, st, l, key, "v")
	return st.tableBytes() - before
}

// The key cap counts what a put grows the store's tables by, exactly
// (#998): a key with its directories, none for a key the store has, a
// freed id and a freed slot of the key's size class taken again, and
// none for a key in a directory the store has. A Txn's growth is its
// costlier branch's, a key it puts twice once.
func TestTheKeyCapCountsAPutsGrowthExactly(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	st.setBudget(1<<30, 0)
	check := func(key string) {
		t.Helper()
		want := st.putGrowth(kPut, putOf(key, "v"))
		if got := putKey(t, st, l, key); got != want {
			t.Fatalf("%s grew the tables by %d bytes, counted %d", key, got, want)
		}
	}
	// New directories: /registry/, /registry/pods/, /registry/pods/default/.
	check("/registry/pods/default/a")
	check("/registry/pods/default/b") // its directory is there
	check("/registry/pods/kube-system/c")
	if g := st.putGrowth(kPut, putOf("/registry/pods/default/a", "v2")); g != 0 {
		t.Fatalf("an update of a key the store has counts %d bytes, want none", g)
	}
	// A key deleted and compacted away leaves its id and its slot free.
	id, _ := st.find([]byte("/registry/pods/default/b"))
	st.rev++
	if _, _, err := st.del(id, st.rev, false); err != nil {
		t.Fatal(err)
	}
	st.endApply()
	// A compaction keeps a deletion at its revision: one past it frees it.
	putValue(t, st, l, "/registry/pods/default/a", "v3")
	st.compact(st.rev)
	st.endApply() // the apply after trims the histories
	if _, ok := st.find([]byte("/registry/pods/default/b")); ok {
		t.Fatal("compaction kept the deleted key")
	}
	check("/registry/pods/default/x") // the same size class: nothing grows
	check("/registry/pods/default/a-key-of-another-size-class")
	// A Txn: its costlier branch, and a key twice counted once.
	twice := appendBytesField(appendBytesField(nil, 2, appendBytesField(nil, 2, putOf("/t/k", "v"))), 2, appendBytesField(nil, 2, putOf("/t/k", "v")))
	one := st.putGrowth(kPut, putOf("/t/k", "v"))
	if g := st.putGrowth(kTxn, twice); g != one {
		t.Fatalf("a Txn that puts one new key twice counts %d bytes, want %d", g, one)
	}
	fail := appendBytesField(nil, 3, appendBytesField(nil, 2, putOf("/u/longer-key-in-the-failure-branch", "v")))
	both := append(appendBytesField(nil, 2, appendBytesField(nil, 2, putOf("/t/k", "v"))), fail...)
	if g, f := st.putGrowth(kTxn, both), st.putGrowth(kPut, putOf("/u/longer-key-in-the-failure-branch", "v")); g != max(one, f) {
		t.Fatalf("a Txn counts %d bytes, want its costlier branch's %d", g, max(one, f))
	}
}

// The hash index's doubling is counted at its peak: the new index, twice
// the old, while the old is still mapped.
func TestTheKeyCapCountsTheHashIndexAtItsDoubling(t *testing.T) {
	if testing.Short() {
		t.Skip("fills the hash index to half: half a million keys")
	}
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	st.setBudget(4<<30, 0)
	half := len(st.hash) / 2
	for i := range half {
		id, err := st.intern(fmt.Appendf(nil, "/k/%07d", i))
		if err != nil {
			t.Fatal(err)
		}
		st.rev++
		if _, err := st.put(id, nil, 0, st.rev, l.add(""), false); err != nil {
			t.Fatal(err)
		}
	}
	st.endApply()
	old := int64(len(st.hash)) * 8
	key := fmt.Sprintf("/k/%07d", half)
	counted := st.putGrowth(kPut, putOf(key, ""))
	grew := putKey(t, st, l, key)
	if int64(len(st.hash))*8 != 2*old {
		t.Fatalf("the hash index is %d bytes, want it doubled from %d", len(st.hash)*8, old)
	}
	// After, the old index is gone: the peak had both.
	if counted != grew+old {
		t.Fatalf("the doubling put counts %d bytes, want its growth %d and the old index %d mapped with the new", counted, grew, old)
	}
}

// capNode is a node whose store's tables are within room bytes of the key
// cap, with puts admitted through request.
func capNode(t *testing.T, room int64) (*node, *client, *memLog) {
	t.Helper()
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	n.sizes = sizeFor(171 << 20)
	n.quota = -1
	// A budget whose cap leaves room past the tables now.
	st.setBudget(4*(st.tableBytes()+room+keyCapFloor), 0)
	c := newClient(&handoff{fd: -1, plain: true}, n)
	c.takeBufs()
	c.idx, c.gen = 0, 1
	n.socks, n.gens = []any{c}, []uint16{1}
	n.clients = 1
	n.connOut = n.sizes.connOut(1)
	return n, c, l
}

// admitPut sends a put of key through request on stream sid, and reports
// whether it went into the batch.
func admitPut(t *testing.T, n *node, c *client, sid uint32, key string) bool {
	t.Helper()
	s := c.newStream(sid, kPut)
	before := n.batchOps
	if err := n.request(c, s, putOf(key, "v")); err != nil {
		t.Fatal(err)
	}
	return n.batchOps > before
}

// New keys admitted in one turn, none applied, stop at the key cap: each
// holds its growth until its batch applies (#998). Without the holds,
// every one of them passed, as the tables grow only once they apply. Past
// it, a new key is refused with etcd's NOSPACE error, and an update of a
// key the store has is still taken.
func TestTheKeyCapHoldsTheGrowthOfWritesNotYetApplied(t *testing.T) {
	const room = 1 << 20
	n, c, l := capNode(t, room)
	putValue(t, n.st, l, "/old/key", "v")
	per := n.st.putGrowth(kPut, putOf("/new/k0000001", "v")) // a new directory too
	admittedKeys := 0
	sid := uint32(1)
	for i := range 2 * room / 64 {
		if !admitPut(t, n, c, sid, fmt.Sprintf("/new/k%07d", i)) {
			break
		}
		sid += 2
		admittedKeys++
	}
	if admittedKeys == 0 || int64(admittedKeys) >= 2*room/64 {
		t.Fatalf("%d new keys admitted in one turn: want the cap to stop them", admittedKeys)
	}
	if held := n.capHeld; n.st.tableBytes()+held > n.st.keyCap() {
		t.Fatalf("the tables (%d) and the growth held (%d) pass the cap %d", n.st.tableBytes(), held, n.st.keyCap())
	}
	if n.capHeld < int64(admittedKeys)*(per-per/2) {
		t.Fatalf("%d bytes held for %d keys admitted", n.capHeld, admittedKeys)
	}
	if got := n.gs.calls[kPut].handled[codeResourceExhausted]; got != 1 {
		t.Fatalf("%d puts answered ResourceExhausted (NOSPACE), want the one past the cap (answers %v)", got, n.gs.calls[kPut].handled)
	}
	if !admitPut(t, n, c, sid, "/old/key") {
		t.Fatal("an update of a key the store has was refused at the key cap")
	}
}

// A write's held growth goes when its batch fails, as when it times out
// before it applies, or when its batch, or a later one of this node's,
// applies.
func TestTheKeyCapLetsGoOfTheGrowthOfAWriteThatFails(t *testing.T) {
	n, c, _ := capNode(t, 1<<20)
	if !admitPut(t, n, c, 1, "/a/one") {
		t.Fatal("a put within the cap was refused")
	}
	held := n.capHeld
	if held == 0 {
		t.Fatal("an admitted new key holds nothing")
	}
	n.proposeCap(7)
	n.fwd[7&(fwdSlots-1)] = fwdBatch{seq: 7}
	n.proposed = append(n.proposed, proposal{seq: 7})
	n.now = n.now.Add(requestTimeout)
	n.expireProposals()
	if n.capHeld != 0 || len(n.capHolds) != 0 {
		t.Fatalf("a batch timed out still holds %d bytes (%d holds)", n.capHeld, len(n.capHolds))
	}
	// Two batches; the later applies, and both let go.
	for seq := uint64(8); seq <= 9; seq++ {
		n.holdCap(100)
		n.proposeCap(seq)
	}
	n.appliedCap(9)
	if n.capHeld != 0 || len(n.capHolds) != 0 {
		t.Fatalf("after a later batch applied, %d bytes held (%d holds)", n.capHeld, len(n.capHolds))
	}
}
