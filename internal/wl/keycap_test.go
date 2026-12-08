package wl

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"runtime"
	"strconv"
	"testing"
	"unsafe"
)

// growthOf is what a put or a Txn of kind grows st's tables by, with no
// write held.
func growthOf(st *store, kind uint8, msg []byte) int64 {
	return st.putGrowth(kind, msg, capHold{}).bytes
}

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

// The key cap counts what a put adds to the store's tables' live
// contents, exactly (#998): a key with the directories it makes, its
// directory's slot only once, nothing for a key the store has, and the
// same for a freed id and slot taken again as for new ones. A Txn's
// growth is its costlier branch's, a key it puts twice once.
func TestTheKeyCapCountsAPutsGrowthExactly(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	st.setBudget(1<<30, 0)
	check := func(key string) {
		t.Helper()
		want := growthOf(st, kPut, putOf(key, "v"))
		if got := putKey(t, st, l, key); got != want {
			t.Fatalf("%s grew the tables by %d bytes, counted %d", key, got, want)
		}
	}
	// A freed slot of the key's size taken again: the count runs ahead
	// of the arena, by that slot.
	reuse := func(key string) {
		t.Helper()
		want := growthOf(st, kPut, putOf(key, "v"))
		_, slot := classOf(len(key))
		if got := putKey(t, st, l, key); got != want-int64(slot) {
			t.Fatalf("%s, in a freed slot, grew the tables by %d bytes, counted %d less its slot", key, got, want)
		}
	}
	// New directories: /registry/, /registry/pods/, /registry/pods/default/.
	check("/registry/pods/default/a")
	check("/registry/pods/default/b") // its directory is there
	check("/registry/pods/kube-system/c")
	if g := growthOf(st, kPut, putOf("/registry/pods/default/a", "v2")); g != 0 {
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
	reuse("/registry/pods/default/x") // a freed id and slot, taken again
	check("/registry/pods/default/a-key-of-another-size-class")
	// A key deleted, compacted at its delete's revision and trimmed: out
	// of the tree, its directories gone, its id kept. Put back, it pushes
	// its tombstone to the history, is live again and makes its
	// directories again (#1036's review: counted as an update, 0 B).
	putValue(t, st, l, "/registry/jobs/only-ns/one", "v")
	id, _ = st.find([]byte("/registry/jobs/only-ns/one"))
	st.rev++
	if _, _, err := st.del(id, st.rev, false); err != nil {
		t.Fatal(err)
	}
	st.endApply()
	st.compact(st.rev)
	for st.idleTrim() {
		st.stepArena()
		st.stepHist()
	}
	if k := &st.keys[id]; k.inTree || k.create != 0 {
		t.Fatalf("the deleted key is in the tree %v, live %v", k.inTree, k.create != 0)
	}
	back := growthOf(st, kPut, putOf("/registry/jobs/only-ns/one", "v"))
	if got := putKey(t, st, l, "/registry/jobs/only-ns/one"); back < got || back < 2*int64(unsafe.Sizeof(histEnt{})) {
		t.Fatalf("a deleted key put back grew the tables by %d bytes, counted %d", got, back)
	}
	// A Txn: its costlier branch, and a key twice counted once.
	twice := appendBytesField(appendBytesField(nil, 2, appendBytesField(nil, 2, putOf("/t/k", "v"))), 2, appendBytesField(nil, 2, putOf("/t/k", "v")))
	one := growthOf(st, kPut, putOf("/t/k", "v"))
	if g := growthOf(st, kTxn, twice); g != one {
		t.Fatalf("a Txn that puts one new key twice counts %d bytes, want %d", g, one)
	}
	fail := appendBytesField(nil, 3, appendBytesField(nil, 2, putOf("/u/longer-key-in-the-failure-branch", "v")))
	both := append(appendBytesField(nil, 2, appendBytesField(nil, 2, putOf("/t/k", "v"))), fail...)
	if g, f := growthOf(st, kTxn, both), growthOf(st, kPut, putOf("/u/longer-key-in-the-failure-branch", "v")); g != max(one, f) {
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
	counted := growthOf(st, kPut, putOf(key, ""))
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
	// The least budget whose cap leaves room past the tables now.
	want, f := st.tableBytes()+room, n.lineFollowers()
	lo, hi := int64(1), int64(1)<<40
	for lo < hi {
		if mid := lo + (hi-lo)/2; keyCapOf(mid, f) >= want {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	st.setBudget(lo, 0)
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
	per := growthOf(n.st, kPut, putOf("/new/k0000001", "v")) // a new directory too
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
	if held := n.capHeld; n.st.tableBytes()+held > n.keyCap() {
		t.Fatalf("the tables (%d) and the growth held (%d) pass the cap %d", n.st.tableBytes(), held, n.keyCap())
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

// A write's held growth goes when its batch is refused and never
// applies, or when its batch, or a later one of this node's, applies. A
// batch that timed out keeps it: after a leader change it may still
// apply (#1036's review).
func TestTheKeyCapLetsGoOfTheGrowthOfAWriteThatFails(t *testing.T) {
	n, c, _ := capNode(t, 1<<20)
	if !admitPut(t, n, c, 1, "/a/one") {
		t.Fatal("a put within the cap was refused")
	}
	held := n.capHeld
	if held == 0 || n.capKeys != 1 {
		t.Fatalf("an admitted new key holds %d bytes and %d keys", held, n.capKeys)
	}
	n.proposeCap(7)
	n.fwd[7&(fwdSlots-1)] = fwdBatch{seq: 7}
	n.proposed = append(n.proposed, proposal{seq: 7})
	n.now = n.now.Add(requestTimeout)
	n.expireProposals()
	if n.capHeld != held || len(n.capHolds) != 1 {
		t.Fatalf("a batch that timed out holds %d bytes (%d holds), want its %d kept", n.capHeld, len(n.capHolds), held)
	}
	refusal := make([]byte, 9)
	binary.LittleEndian.PutUint64(refusal[1:], 7)
	n.refused(refusal)
	if n.capHeld != 0 || n.capKeys != 0 || len(n.capHolds) != 0 {
		t.Fatalf("a batch the leader refused still holds %d bytes, %d keys (%d holds)", n.capHeld, n.capKeys, len(n.capHolds))
	}
	// Two batches; the later applies, and both let go.
	for seq := uint64(8); seq <= 9; seq++ {
		n.holdCap(capHold{bytes: 100, keys: 1})
		n.proposeCap(seq)
	}
	n.appliedCap(9)
	if n.capHeld != 0 || n.capKeys != 0 || len(n.capHolds) != 0 {
		t.Fatalf("after a later batch applied, %d bytes and %d keys held (%d holds)", n.capHeld, n.capKeys, len(n.capHolds))
	}
}

// Each member announces its memory budget, which the member list and a
// checkpoint's copy of it keep, and a node admits new keys against the
// least of its own key cap and every member's (#998's ruling): every
// member applies the keys any member admits. A node whose budget is not
// the list's announces again.
func TestTheKeyCapIsTheSmallestMembersCap(t *testing.T) {
	n := gateNode(t)
	st, _ := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(2<<30, 0)
	n.run = 1
	if n.keyCap() != keyCapOf(2<<30, n.lineFollowers()) {
		t.Fatalf("with no member's budget announced, the cap is %d, want this node's %d", n.keyCap(), keyCapOf(2<<30, n.lineFollowers()))
	}
	// Mid-upgrade, or with no budget set, a member's budget is unknown (0):
	// it is left out. Member 3 alone announces one, smaller than this
	// node's.
	a3 := member{id: 3, format: baseFormat, run: 1, budget: 1 << 30}
	if err := n.applyMemberAttrs(appendAnnouncement(&a3, 0), 10); err != nil {
		t.Fatal(err)
	}
	if n.keyCap() != keyCapOf(1<<30, n.lineFollowers()) {
		t.Fatalf("with member 3's budget alone announced, the cap is %d, want member 3's %d", n.keyCap(), keyCapOf(1<<30, n.lineFollowers()))
	}
	for id, budget := range map[uint64]int64{1: 2 << 30, 2: 512 << 20, 3: 1 << 30} {
		a := member{id: id, format: baseFormat, run: 1, budget: budget}
		if err := n.applyMemberAttrs(appendAnnouncement(&a, 0), 10); err != nil {
			t.Fatal(err)
		}
	}
	if n.keyCap() != keyCapOf(512<<20, n.lineFollowers()) {
		t.Fatalf("the cap is %d, want member 2's, the smallest, %d", n.keyCap(), keyCapOf(512<<20, n.lineFollowers()))
	}
	cm, err := (&ckptReader{r: bufio.NewReader(bytes.NewReader(n.encodeMembers(nil)))}).readMembers()
	if err != nil {
		t.Fatal(err)
	}
	for i, m := range cm.members {
		if m.budget != n.members[i].budget {
			t.Fatalf("a checkpoint keeps member %d's budget as %d, want %d", m.id, m.budget, n.members[i].budget)
		}
	}
	// This node, member 1, announced 2 GiB; started again with 1 GiB, it
	// announces again.
	n.self.name = n.members[0].name
	n.self.clientURLs = n.members[0].clientURLs
	n.members[0].format = maxFormat
	if n.announces(&n.members[0]) {
		t.Fatal("a node whose announcement the list has announces again")
	}
	st.setBudget(1<<30, 0)
	if !n.announces(&n.members[0]) {
		t.Fatal("a node whose budget is not the list's does not announce it")
	}
}

// An announcement or a checkpoint from a binary before the budget field,
// or from a node with no budget, has none: the member's budget reads as
// unknown, 0, and the key cap leaves it out (#998's rolling upgrade).
func TestAMembersBudgetFromBeforeTheFieldIsUnknown(t *testing.T) {
	// As main wrote it: etcd's Member and the gate's state, no field 54.
	old := appendVarintField(appendVarintField(appendMember(nil, &member{id: 2, name: "n2"}), fieldFormat, uint64(baseFormat)), fieldRun, 3)
	m, _, err := parseAnnouncement(old)
	if err != nil {
		t.Fatal(err)
	}
	if m.budget != 0 {
		t.Fatalf("an announcement without the field reads a budget of %d, want unknown (0)", m.budget)
	}
	if b := appendAnnouncement(&member{id: 2, name: "n2", format: baseFormat, run: 3}, 0); len(b) != len(appendVarintField(old, fieldEpoch, 0)) {
		t.Fatalf("a node with no budget announces %d bytes, want main's %d", len(b), len(appendVarintField(old, fieldEpoch, 0)))
	}
	n := gateNode(t)
	st, _ := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(1<<30, 0)
	if err := n.applyMemberAttrs(appendVarintField(old, fieldEpoch, 0), 10); err != nil {
		t.Fatal(err)
	}
	if n.members[1].budget != 0 || n.keyCap() != keyCapOf(1<<30, n.lineFollowers()) {
		t.Fatalf("member 2 announced no budget: budget %d, cap %d, want unknown and this node's %d", n.members[1].budget, n.keyCap(), keyCapOf(1<<30, n.lineFollowers()))
	}
}

// residentTables is what the store's tables hold mapped and resident:
// every key and history entry ever used, the hash index, and the key
// arena up to its top, as outside counts them.
func residentTables(st *store) int64 {
	return int64(st.nkeys)*int64(unsafe.Sizeof(keyEnt{})) + int64(st.nhist)*int64(unsafe.Sizeof(histEnt{})) +
		int64(len(st.hash))*8 + int64(st.kmem.top)
}

// Filled to the key cap, then every key deleted, the store's resident
// tables stay within the cap at their peak, before a compaction trims
// anything (#998's re-check): a delete pushes its key's live state to
// the history, and deletes are never refused, so each live key's history
// entry is counted ahead.
func TestDeletingEveryKeyAtTheCapStaysWithinIt(t *testing.T) {
	n, _, l := capNode(t, 2<<20)
	st := n.st
	var keys []string
	for i := 0; ; i++ {
		key := fmt.Sprintf("/fill/%03d/key-%07d", i%100, i)
		if _, refused := n.keyCapRefuses(kPut, putOf(key, "v")); refused {
			break
		}
		putValue(t, st, l, key, "v")
		keys = append(keys, key)
	}
	if len(keys) < 1000 {
		t.Fatalf("only %d keys fit the cap", len(keys))
	}
	if got, limit := residentTables(st), n.keyCap(); got > limit {
		t.Fatalf("filled with %d keys, the tables hold %d bytes, past the cap %d", len(keys), got, limit)
	}
	for _, key := range keys {
		id, _ := st.find([]byte(key))
		st.rev++
		if _, _, err := st.del(id, st.rev, false); err != nil {
			t.Fatal(err)
		}
		st.endApply()
	}
	if st.trimming {
		t.Fatal("a trim ran with no compaction")
	}
	if got, limit := residentTables(st), n.keyCap(); got > limit {
		t.Fatalf("with the %d keys deleted, the tables hold %d bytes, past the cap %d by %d", len(keys), got, limit, got-limit)
	}
	t.Logf("%d keys: the tables hold %d of the cap's %d bytes once all are deleted", len(keys), residentTables(st), n.keyCap())
}

// A burst of updates fills the history until the key cap refuses a new
// key; a compaction's trim frees those slots, the history moves down and
// gives their pages back, and new keys are taken again, by the thousand
// (#1036's ruling (b)). Counted resident, the freed slots gave new keys
// nothing: a table that never gave memory back kept the cap shut to new
// keys after a burst of updates, whatever compacted.
func TestABurstOfUpdatesAndACompactionGiveNewKeysRoomBack(t *testing.T) {
	n, _, l := capNode(t, 1<<20)
	st := n.st
	putValue(t, st, l, "/hot", "0")
	newKey := func(i int) string { return fmt.Sprintf("/a-new-directory/key-%05d", i) }
	updates := 0
	for {
		if _, refused := n.keyCapRefuses(kPut, putOf(newKey(0), "v")); refused {
			break
		}
		updates++
		if updates > 1<<20 {
			t.Fatal("a million updates did not reach the key cap")
		}
		putValue(t, st, l, "/hot", strconv.Itoa(updates))
	}
	const size = int(unsafe.Sizeof(histEnt{}))
	high, tables := st.nhist, st.tableBytes()
	mem := unsafe.Slice((*byte)(unsafe.Pointer(&st.hist[0])), int(high)*size)
	pages := resident(t, mem)
	st.compact(st.rev)
	for st.idleTrim() {
		st.stepArena()
		st.stepHist()
	}
	if st.histMoves == 0 || st.nhist >= high/2 {
		t.Fatalf("after the compaction, %d history moves, %d slots from %d", st.histMoves, st.nhist, high)
	}
	if got := resident(t, mem); got >= pages/2 {
		t.Fatalf("the history's resident pages went from %d to %d, want them given back", pages, got)
	}
	if got := st.tableBytes(); got >= tables-int64(high-st.nhist)*int64(size)/2 {
		t.Fatalf("the tables count %d bytes, from %d: the history's pages given back are not counted", got, tables)
	}
	fit := 0
	for ; fit < 1000; fit++ {
		if _, refused := n.keyCapRefuses(kPut, putOf(newKey(fit), "v")); refused {
			break
		}
		putValue(t, st, l, newKey(fit), "v")
	}
	if fit < 1000 {
		t.Fatalf("after the burst, the compaction and the move, %d new keys were taken, want 1000", fit)
	}
	t.Logf("%d updates reached the cap; compacted, the history moved from %d slots to %d, its resident pages from %d to %d, the tables from %d to %d bytes; 1000 new keys taken",
		updates, high, st.nhist, pages, resident(t, mem), tables, st.tableBytes())
}

// Writes in flight whose new keys together pass half the hash index
// count its doubling (#1036's review): each was counted from the applied
// keys alone, so two keys admitted across half of it held 416 B, and
// applied, doubled the index past the cap. The second holds the doubling,
// at its peak; the first, which does not cross, holds none.
func TestTheKeyCapCountsTheDoublingOfKeysInFlight(t *testing.T) {
	if testing.Short() {
		t.Skip("fills the hash index to half: half a million keys")
	}
	n, _, l := capNode(t, 1<<30)
	st := n.st
	half := len(st.hash) / 2
	for i := range half - 1 {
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
	index := int64(len(st.hash)) * 8
	first, refused := n.keyCapRefuses(kPut, putOf("/k/first", ""))
	if refused {
		t.Fatal("the first key was refused")
	}
	n.holdCap(first)
	second, refused := n.keyCapRefuses(kPut, putOf("/k/second", ""))
	if refused {
		t.Fatal("the second key was refused")
	}
	if first.bytes >= index {
		t.Fatalf("the first key, short of half the index, holds %d bytes", first.bytes)
	}
	if second.bytes < 2*index {
		t.Fatalf("the second key, past half the index with the first held, holds %d bytes, want its doubling's peak, %d more", second.bytes, 2*index)
	}
}

// A node filled to the key cap, emptied, compacted twice and trimmed, then
// updated up to its cap, holds its tables resident within the cap, and
// its slab's limit at the buffers' worst stays positive (the ruling on
// the shared count, from #1038's review), and the slab keeps its floor
// with Go's heap for the tables (tablesLineOf). Freed key ids and history
// slots stay resident at their high-water marks: counted by the entries
// in use, at 137 MiB the tables held 3.75 MB past the quarter, the slab's
// limit -3.56 MB. The least budgets are one member's and three's, 124 and
// 165 MiB since #1036's line and #896's reserve.
func TestUpdatesAfterAnEmptiedCapStayWithinTheBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a store to its key cap three times")
	}
	for _, c := range []struct {
		budget  int64
		members int
	}{{124 << 20, 1}, {165 << 20, 3}, {256 << 20, 3}} {
		t.Run(fmt.Sprintf("%dMiB", c.budget>>20), func(t *testing.T) {
			n, _, l := capNode(t, 0)
			st := n.st
			st.setBudget(c.budget, 0)
			n.members = make([]member, c.members)
			limit := n.keyCap()
			const hot = 1000
			for i := range hot {
				putValue(t, st, l, fmt.Sprintf("/hot/%04d", i), "0")
			}
			var keys []string
			for i := 0; ; i++ {
				key := fmt.Sprintf("/fill/%03d/key-%07d", i%100, i)
				if _, refused := n.keyCapRefuses(kPut, putOf(key, "v")); refused {
					break
				}
				putValue(t, st, l, key, "v")
				keys = append(keys, key)
			}
			for _, key := range keys {
				id, _ := st.find([]byte(key))
				st.rev++
				if _, _, err := st.del(id, st.rev, false); err != nil {
					t.Fatal(err)
				}
				st.endApply()
			}
			// Two compactions, the second past the deletes' revision,
			// each trimmed through.
			for range 2 {
				st.compact(st.rev)
				for st.idleTrim() {
					st.stepArena()
					st.stepHist()
				}
				putValue(t, st, l, "/hot/0000", "x")
			}
			updates := 0
			for st.tableBytes() < limit {
				putValue(t, st, l, fmt.Sprintf("/hot/%04d", updates%hot), strconv.Itoa(updates))
				if updates++; updates > 10_000_000 {
					t.Fatal("ten million updates did not reach the cap")
				}
			}
			resident := residentTables(st)
			// What the budget leaves the slab with the buffers at their
			// worst and Go's heap for the tables (tablesLineOf).
			slab := c.budget - sizeFor(c.budget).worst(c.budget, startFollowers(c.members, false)) - resident - resident*goPerTableMilli/1000*5/4
			t.Logf("%d keys filled, emptied, compacted twice; %d updates to the cap: tables resident %d bytes, cap %d (%+d), slab's limit at the buffers' worst %d, its floor %d",
				len(keys), updates, resident, limit, resident-limit, slab, slabFloor(c.budget))
			if resident > limit+int64(unsafe.Sizeof(histEnt{})) {
				t.Errorf("the tables hold %d bytes resident, past the cap %d by %d", resident, limit, resident-limit)
			}
			if slab < slabFloor(c.budget) {
				t.Errorf("the slab's limit at the buffers' worst is %d, under its floor %d", slab, slabFloor(c.budget))
			}
		})
	}
}

// A learner the cluster has takes the learner's place the line counts
// its buffers for: it is counted once. Counted again, as a member and as
// a learner the cluster may still add, a cluster of three voters and a
// learner at the least budget that keeps it had a key cap below an empty
// store's tables, which no delete could clear (#1036's Astra review).
func TestALearnerTheClusterHasIsCountedOnceInTheLine(t *testing.T) {
	n := gateNode(t)
	st, _ := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	n.members = append(n.members, member{id: 4, format: baseFormat, run: 1, confirmed: 1, learner: true})
	budget := leastBudget(startFollowers(3, false))
	st.setBudget(budget, 0)
	if f, want := n.lineFollowers(), startFollowers(3, false); f != want {
		t.Fatalf("three voters and a learner count %d followers in the line, want %d: the learner's place once", f, want)
	}
	if c := n.keyCap(); c-emptyTables < keyCapFloor {
		t.Fatalf("at %d MiB, three voters and a learner leave a key cap of %d bytes, %d past an empty store's tables, want at least %d", budget>>20, c, c-emptyTables, keyCapFloor)
	}
}

// A Txn holds the most of each count either branch takes, as its bytes
// are its costlier branch's: a branch that takes a freed slot or id holds
// it even when its bytes are 0. Holding the counts of the branch with the
// most bytes alone, a Txn that put a deleted key back in the room the
// free history leaves held nothing, and a put admitted after it counted
// the same free slots as its own (#1036's Astra review).
func TestATxnHoldsWhatEitherBranchTakesAtNoBytes(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	// Free history slots, fewer than the quarter that moves the history
	// down (compactHist): /b's 49 old states go at the compaction, /a's 300
	// states, all past it, stay.
	for i := range 50 {
		putValue(t, st, l, "/b", strconv.Itoa(i))
	}
	at := st.rev
	for i := range 300 {
		putValue(t, st, l, "/a", strconv.Itoa(i))
	}
	st.compact(at)
	st.trimSteps(1 << 30)
	if st.histMoves != 0 || st.nfree < 40 {
		t.Fatalf("the setup left %d history slots free after %d moves, want them free in place", st.nfree, st.histMoves)
	}
	putValue(t, st, l, "/x", "v")
	id, _ := st.find([]byte("/x"))
	st.rev++
	if _, _, err := st.del(id, st.rev, false); err != nil {
		t.Fatal(err)
	}
	st.endApply()
	put := st.putGrowth(kPut, putOf("/x", "v"), capHold{})
	if put.bytes != 0 || put.pushes != 1 || put.creates != 1 {
		t.Fatalf("the put back holds %+v, want 0 bytes, a push and a create", put)
	}
	for _, branch := range []int{2, 3} {
		txn := appendBytesField(nil, branch, appendBytesField(nil, 2, putOf("/x", "v")))
		if got := st.putGrowth(kTxn, txn, capHold{}); got != put {
			t.Fatalf("a Txn putting the key back in branch %d holds %+v, want the put's %+v", branch, got, put)
		}
	}
}

// Go's heap for the tables stays within what the line leaves it, 5/4 of
// goPerTable per table byte, whatever the keys' directories: shared by
// many keys, or one directory, four deep, per key. A directory holds its
// entry, its place in the directory index, its chunks and its child in
// its parent on Go's heap, which the per-key goPerTable does not count:
// with a directory per key, 1.4 bytes per table byte, until the tables
// counted them (#1036's Astra review).
func TestTheGoHeapOfTheTablesStaysWithinTheLinesShare(t *testing.T) {
	for _, layout := range []struct {
		name string
		key  func(i int) string
	}{
		{"shared directories", func(i int) string { return fmt.Sprintf("/line/%02d/%08d", i%32, i) }},
		{"a directory per key", func(i int) string { return fmt.Sprintf("/tenant%06d/jobs/batch/shard/record", i) }},
	} {
		st, l := newTestStore(t)
		var m0, m1 runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&m0)
		t0 := st.tableBytes()
		const n = 100_000
		for i := range n {
			putValue(t, st, l, layout.key(i), "v")
		}
		runtime.GC()
		runtime.ReadMemStats(&m1)
		tables, heap := st.tableBytes()-t0, int64(m1.HeapAlloc)-int64(m0.HeapAlloc)
		t.Logf("%s: %d directories, tables %d bytes more, Go's heap %d more, %.3f bytes a table byte", layout.name, len(st.tree.dirs), tables, heap, float64(heap)/float64(tables))
		if heap*1000 > tables*goPerTableMilli*5/4 {
			t.Errorf("%s: Go's heap grew %d bytes with the tables' %d, past the line's 5/4 of %d.%03d a table byte", layout.name, heap, tables, goPerTableMilli/1000, goPerTableMilli%1000)
		}
		runtime.KeepAlive(l)
		_ = st.close()
	}
}

// The key cap counts the key arena as resident (slab.resident), not to
// its top: after a move whose locked pages the system would not drop, the
// arena holds them past its top (slab.held), and a new key is admitted
// against them (#1036's Astra review).
func TestTheKeyCapCountsTheArenaHeldPastItsTop(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	putValue(t, st, l, "/a/k", "v")
	before, grow := st.tableBytes(), growthOf(st, kPut, putOf("/b/k", "v"))
	st.kmem.held = st.kmem.top + 1<<20
	if got := st.tableBytes(); got != before+1<<20 {
		t.Fatalf("with the arena holding 1 MiB past its top, the tables count %d bytes, want %d", got, before+1<<20)
	}
	if g := growthOf(st, kPut, putOf("/b/k", "v")); g != grow {
		t.Fatalf("a new key past the held pages grows the tables by %d bytes, want %d as before", g, grow)
	}
}

// A Delete and then a Put of a live key, both admitted before either
// applies, grow the tables as two updates of it do: two history entries,
// and no key entry, directory or arena slot. So the put is admitted as an
// update, which the cap never refuses, and its history is #1034's, as an
// update's is (#1036's Astra review, finding 4; the manager's ruling on
// it). Were the put to make an entry, a directory or a slot again, it
// would have to count as a create.
func TestADeleteThenAPutOfALiveKeyGrowsTwoHistoryEntries(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	putValue(t, st, l, "/registry/pods/default/a", "v")
	// Another key, in a directory of its own: the key's directory holds
	// the key alone, so a put that made it again would show.
	putValue(t, st, l, "/registry/configmaps/kube-system/b", "v")
	if g := growthOf(st, kPut, putOf("/registry/pods/default/a", "w")); g != 0 {
		t.Fatalf("a put of the live key, admitted behind its delete, counts %d bytes, want 0 as an update", g)
	}
	inUse := func() int64 { return int64(st.nhist - st.nfree) }
	hist, reserved, keys, live, dirs, used := inUse(), inUse()+st.liveKeys, st.nkeys, st.liveKeys, len(st.tree.dirs)-len(st.tree.free), st.kmem.used
	id, _ := st.find([]byte("/registry/pods/default/a"))
	st.rev++
	if _, _, err := st.del(id, st.rev, false); err != nil {
		t.Fatal(err)
	}
	st.endApply()
	putValue(t, st, l, "/registry/pods/default/a", "w")
	if got := inUse() - hist; got != 2 {
		t.Fatalf("the delete and the put took %d history entries, want 2", got)
	}
	if got := inUse() + st.liveKeys - reserved; got != 2 {
		t.Fatalf("the history counted ahead grew by %d entries, want 2, as two updates'", got)
	}
	if st.nkeys != keys || st.liveKeys != live {
		t.Fatalf("the key table went from %d to %d entries and %d to %d live keys, want neither changed", keys, st.nkeys, live, st.liveKeys)
	}
	if d := len(st.tree.dirs) - len(st.tree.free); d != dirs {
		t.Fatalf("the live directories went from %d to %d, want none made", dirs, d)
	}
	if st.kmem.used != used {
		t.Fatalf("the key arena's slots in use went from %d to %d bytes, want none taken", used, st.kmem.used)
	}
}
