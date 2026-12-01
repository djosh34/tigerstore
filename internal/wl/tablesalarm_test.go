package wl

import (
	"fmt"
	"strconv"
	"testing"
	"unsafe"
)

// The history an update pushes is counted as the resident tables grow by
// it (#1034, the ruling on the shared count): an update of a live key is
// one push, which grows the tables only past the freed history slots
// (tablesAfter); a Txn counts its branch with more updates, a key twice
// once. A new key's growth, and a deleted key's put back, are the key
// cap's, counted as creates, with no update.
func TestTheHistoryOfAnUpdateIsCountedAsTheTablesGrow(t *testing.T) {
	st, l := newTestStore(t)
	for i := range 8 {
		putValue(t, st, l, fmt.Sprintf("/h/%d", i), "v")
	}
	putValue(t, st, l, "/h/gone", "v")
	del(t, st, "/h/gone")
	// growth is what tablesFull holds for a put of key: the key cap's
	// growth and its updates' history past the free slots.
	growth := func(key string) (capHold, int64) {
		t.Helper()
		h := st.putGrowth(kPut, putOf(key, "v2"), capHold{})
		grow := h.bytes + st.tablesAfter(h.keys, h.pushes+h.updates, h.creates) - st.tablesAfter(h.keys, h.pushes, h.creates)
		return h, grow
	}
	check := func(what, key string, updates int64) {
		t.Helper()
		h, grow := growth(key)
		if h.updates != updates {
			t.Fatalf("%s: %d updates counted, want %d", what, h.updates, updates)
		}
		before := st.tableBytes()
		putValue(t, st, l, key, "v2")
		if got := st.tableBytes() - before; got != grow {
			t.Fatalf("%s: the tables grew by %d bytes, %d counted", what, got, grow)
		}
	}
	check("an update of a live key, no freed slot", "/h/0", 1)
	check("a put of a deleted key, the key cap's as a create", "/h/gone", 0)
	check("a new key", "/h/new", 0)
	// A compaction frees the history the updates before it pushed; updates
	// take it again before the tables grow, past the entries the live
	// keys' deletes are counted ahead for (tablesAfter). The history after
	// it, of a few keys and kept, is more than three times what it frees,
	// so that a move of the history down (#1040's, once a quarter of it is
	// free) leaves the freed slots for the updates to take.
	for range 4 {
		for i := range 8 {
			putValue(t, st, l, fmt.Sprintf("/h/%d", i), "again")
		}
	}
	putValue(t, st, l, "/h/after", "v")
	at := st.rev
	for range 30 {
		for i := range 4 {
			putValue(t, st, l, fmt.Sprintf("/kept/%d", i), "v")
		}
	}
	st.compact(at)
	for st.trimming {
		st.endApply()
	}
	if 4*int64(st.nfree) >= int64(st.nhist)-1 {
		t.Fatalf("the compaction freed %d of %d history slots, a quarter or more", st.nfree, st.nhist)
	}
	if st.nfree == 0 {
		t.Fatal("the compaction freed no history slot")
	}
	if _, grow := growth("/h/1"); grow != 0 {
		t.Fatalf("an update with %d freed history slots counts %d bytes, want none", st.nfree, grow)
	}
	check("an update that takes a freed slot", "/h/1", 1)
	twice := appendBytesField(appendBytesField(nil, 2, appendBytesField(nil, 2, putOf("/h/2", "v"))), 2, appendBytesField(nil, 2, putOf("/h/2", "v")))
	if h := st.putGrowth(kTxn, twice, capHold{}); h.updates != 1 {
		t.Fatalf("a Txn that puts a key twice counts %d updates, want 1", h.updates)
	}
	fail := append(appendBytesField(nil, 3, appendBytesField(nil, 2, putOf("/h/2", "v"))), appendBytesField(nil, 3, appendBytesField(nil, 2, putOf("/h/3", "v")))...)
	both := append(appendBytesField(nil, 2, appendBytesField(nil, 2, putOf("/h/2", "v"))), fail...)
	if h := st.putGrowth(kTxn, both, capHold{}); h.updates != 2 {
		t.Fatalf("a Txn counts %d updates, want its branch with more, 2", h.updates)
	}
}

// A node filled to the key cap, emptied, compacted twice and trimmed, then
// updated until its line refuses an update, holds its tables resident
// within the line, and its slab's limit at the buffers' worst stays
// positive (the ruling on the shared count, the alarm's side of #1036's
// TestUpdatesAfterAnEmptiedCapStayWithinTheBudget). Counted by the
// entries in use, the freed key ids stayed resident under the history
// the updates grew: 3.75 MB past the quarter, the line then, at 137 MiB. Once the line
// refuses, the node's own check raises its alarm: no freed history slot
// is left.
func TestUpdatesAfterAnEmptiedCapStopAtTheLine(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a store to its key cap three times")
	}
	for _, c := range []struct {
		budget  int64
		members int
	}{{leastBudget(startFollowers(1, false)), 1}, {leastBudget(startFollowers(3, false)), 3}, {256 << 20, 3}} {
		t.Run(fmt.Sprintf("%dMiB", c.budget>>20), func(t *testing.T) {
			n, _, l := capNode(t, 0)
			st := n.st
			st.setBudget(c.budget, 0)
			// The node's members, for its line's followers (lineFollowers).
			n.members = nil
			for id := range c.members {
				n.members = append(n.members, member{id: uint64(id + 1), budget: c.budget})
			}
			n.id = 1
			line := n.tablesLine()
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
				del(t, st, key)
			}
			for range 2 {
				st.compact(st.rev)
				for st.idleTrim() {
					st.stepArena()
					st.stepHist()
				}
				putValue(t, st, l, "/hot/0000", "x")
			}
			updates := 0
			for ; ; updates++ {
				msg := putOf(fmt.Sprintf("/hot/%04d", updates%hot), strconv.Itoa(updates))
				h, refused := n.keyCapRefuses(kPut, msg)
				if refused {
					t.Fatalf("the key cap refused update %d", updates)
				}
				if n.tablesFull(&h) {
					break
				}
				putValue(t, st, l, fmt.Sprintf("/hot/%04d", updates%hot), strconv.Itoa(updates))
				if updates > 10_000_000 {
					t.Fatal("ten million updates did not reach the line")
				}
			}
			resident := residentTables(st)
			slab := c.budget - sizeFor(c.budget).worst(c.budget, startFollowers(c.members, false)) - resident
			t.Logf("%d keys filled, emptied, compacted twice; %d updates to the line: tables resident %d bytes, line %d (%+d), counted %d, slab's limit at the buffers' worst %d",
				len(keys), updates, resident, line, resident-line, st.tableBytes(), slab)
			if resident > line {
				t.Errorf("the tables hold %d bytes resident, past the line %d by %d", resident, line, resident-line)
			}
			if slab < 0 {
				t.Errorf("the slab's limit at the buffers' worst is %d", slab)
			}
			if st.nfree != 0 {
				t.Errorf("the line refused an update with %d freed history slots left", st.nfree)
			}
		})
	}
}

// tablesNode is a node with a budget whose line the test pins, at room
// past its store's tables, and the store's history: hot keys' states the
// compaction keeps, and cold states before them it frees, more than the
// quarter of the history that makes a move of it due (compactHist).
func tablesNode(t *testing.T) (*node, *memLog) {
	t.Helper()
	n, _, l := capNode(t, 1<<30)
	st := n.st
	n.id, n.applied = 1, 5
	for i := range 400 {
		putValue(t, st, l, "/cold", strconv.Itoa(i))
	}
	at := st.rev
	for i := range 1000 {
		putValue(t, st, l, fmt.Sprintf("/hot/%02d", i%10), strconv.Itoa(i))
	}
	st.compact(at)
	st.trimSteps(1 << 30)
	st.compactHist()
	if !st.histDue || st.nfree < 300 {
		t.Fatalf("the setup left %d history slots free, a move due %v", st.nfree, st.histDue)
	}
	return n, l
}

// Updates admitted before a move of the history, which took freed slots
// at no bytes, are priced against the tables after it: the move leaves
// no slot free, so their pushes grow the tables. Held at their bytes
// before, one member admitted past them and applied 1,792 bytes past its
// own line, with no other writer (#1038's Astra review).
func TestUpdatesHeldAcrossAHistoryMoveArePricedAfterIt(t *testing.T) {
	n, l := tablesNode(t)
	st := n.st
	const size = int64(unsafe.Sizeof(histEnt{}))
	n.linePinned = st.tableBytes() + 10*size
	line := n.tablesLine()
	admit := func(i int) bool {
		t.Helper()
		msg := putOf(fmt.Sprintf("/hot/%02d", i%10), "u"+strconv.Itoa(i))
		h, refused := n.keyCapRefuses(kPut, msg)
		if refused || n.tablesFull(&h) {
			return false
		}
		n.holdCap(h)
		return true
	}
	held := 0
	for ; held < 32; held++ {
		if !admit(held) {
			t.Fatalf("update %d refused before the move", held)
		}
	}
	st.stepHist()
	st.stepHist()
	if st.histMoves == 0 {
		t.Fatal("the history did not move")
	}
	for ; held < 10_000 && admit(held); held++ {
	}
	for i := range held {
		putValue(t, st, l, fmt.Sprintf("/hot/%02d", i%10), "u"+strconv.Itoa(i))
	}
	if got := st.tableBytes(); got > line {
		t.Fatalf("%d updates admitted across the move took the tables to %d bytes, past the line %d by %d", held, got, line, got-line)
	}
}

// A refusal at the line raises the NOSPACE alarm only with no freed
// history slot left, as the ruling has it: with one left, the node
// refuses the write and asks for no alarm, which would hold until a
// disarm (#1038's Astra review).
func TestARefusalWithAFreeSlotLeftRaisesNoAlarm(t *testing.T) {
	n, _ := tablesNode(t)
	st := n.st
	st.nfree = 1
	n.raiseTablesNoSpace()
	if n.noSpaceAsked != 0 {
		t.Fatal("a refusal with a freed history slot left asked for the NOSPACE alarm")
	}
	st.nfree = 0
	n.raiseTablesNoSpace()
	if n.noSpaceAsked != n.applied {
		t.Fatal("a refusal with no freed history slot left asked for no NOSPACE alarm")
	}
}

// A move of the history on an idle turn checks the tables: the trim's end
// skipped the check with slots free, and a move whose tail the system kept
// leaves the tables past the line with none, which no apply follows to
// check (#1038's Astra review).
func TestAnIdleHistoryMoveChecksTheTables(t *testing.T) {
	was := histDrop
	histDrop = func([]byte) bool { return false }
	t.Cleanup(func() { histDrop = was })
	n, _ := tablesNode(t)
	st := n.st
	n.linePinned = st.tableBytes() - 1
	n.checkTables()
	if n.noSpaceAsked != 0 {
		t.Fatal("the check asked for the NOSPACE alarm with history slots free")
	}
	for turn := 0; turn < 4 && st.histMoves == 0; turn++ {
		n.stepMoves()
	}
	if st.histMoves == 0 || st.nfree != 0 || st.tableBytes() <= n.tablesLine() {
		t.Fatalf("after the move: %d moves, %d slots free, tables %d of the line %d", st.histMoves, st.nfree, st.tableBytes(), n.tablesLine())
	}
	if n.noSpaceAsked != n.applied {
		t.Fatal("the idle move left the tables past the line with no slot free, and asked for no NOSPACE alarm")
	}
}
