package wl

import (
	"math/bits"
	"unsafe"
)

// The history table (store.hist) keeps each key's earlier states, linked
// newest first from keyEnt.hist through histEnt.prev. A compaction's trim
// frees the states no read needs, onto a free list the next pushes take
// first, but the table never gave memory back: after a burst of updates
// and a compaction its freed slots stayed resident at the high-water
// mark, where only updates could take them, and the key cap, which counts
// the tables resident, refused new keys for good (#1036's ruling (b)).
// compactHist gives that room back: once a quarter or more of the table's
// used slots is free and no trim is running, it moves the live states
// down, in the order they lie, rewrites every link to them (keyEnt.hist,
// histEnt.prev), and gives the pages past the new high-water mark back to
// the system, as moveArena does for the key arena (#1028).
//
// Only keyEnt.hist, histEnt.prev and the free list hold an index into the
// table: everything else names a state by its key id and revision, or its
// value by its offset (heldState, change, logValue, the checkpoint's
// states), and the state hash and checkpoints by content, so a move
// changes nothing else. It runs at the end of an apply or on an idle turn,
// on the loop, never inside a call that walks a chain.

// histFreeShare is the share of the history's used slots that must be
// free for compactHist to run: a quarter.
const histFreeShare = 4

// compactHist makes a move of the history down due (stepHist) once a
// quarter or more of its used slots is free, and at least one, when no
// compaction's trim is running: a trim frees slots in turns, and a move
// before its end would be followed by another. With none free, a history
// of one to three states passed the quarter's test and moved for nothing
// (#1040's review).
func (st *store) compactHist() {
	if st.histMoveWanted() && !st.histDue {
		st.histDue, st.histDueTurn = true, st.turns
	}
}

// histMoveWanted is whether the history has a quarter or more of its used
// slots free, at least one, and no trim runs. The quarter is exact: one
// free slot of seven passed a quarter rounded down (#1040's Astra review).
func (st *store) histMoveWanted() bool {
	used := int64(st.nhist) - 1
	return !st.trimming && st.nfree > 0 && used > 0 && int64(st.nfree)*histFreeShare >= used
}

// stepHist runs once a turn of the loop, before its applies: a move made
// due (compactHist) runs on a later turn than the apply, or idle trim,
// that made it due, and only if it is still wanted. It reports whether it
// moved. The trim's last step
// and the move, together, took 245 ms of one turn at 2 GiB's cap; each
// alone fits a turn (#1040's Astra review, TestAHistoryMoveFitsATurn).
func (st *store) stepHist() (moved bool) {
	st.turns++
	if !st.histDue || st.turns < st.histDueTurn+2 {
		return false
	}
	st.histDue = false
	if st.histMoveWanted() {
		st.moveHist()
		return true
	}
	return false
}

// histDrop gives the pages of a moved history's tail back (dropPages); a
// test refuses it.
var histDrop = dropPages

// histResident is how many history slots are resident: to the high-water
// mark, or past it to the end of a tail the system kept (histHeld).
func (st *store) histResident() int64 { return max(int64(st.nhist), int64(st.histHeld)) }

// moveHist moves the history's live states down, in the order they lie,
// rewrites every link to them, and gives the pages past the new
// high-water mark back to the system. A free slot is one whose mod is 0:
// a live state's revision is at least 1 (trimHistory clears what it
// frees). A slot's new index is its old one less the free slots below it,
// counted from a bitmap with each word's count of the free slots before
// it: 12 bytes for 64 slots, about 12 MB for the 64M slots of a 2 GiB
// budget's table, dropped after the move.
func (st *store) moveHist() {
	n := int(st.nhist)
	words := (n + 63) / 64
	free := make([]uint64, words)
	for i := 1; i < n; i++ {
		if st.hist[i].mod == 0 {
			free[i>>6] |= 1 << (i & 63)
		}
	}
	before := make([]uint32, words)
	for w := 1; w < words; w++ {
		before[w] = before[w-1] + uint32(bits.OnesCount64(free[w-1]))
	}
	// Slot 0 is no state, and never free: its new index stays 0.
	to := func(i uint32) uint32 {
		w := i >> 6
		return i - before[w] - uint32(bits.OnesCount64(free[w]&(1<<(i&63)-1)))
	}
	for id := range st.keys[:st.nkeys] {
		if k := &st.keys[id]; k.hist != 0 {
			k.hist = to(k.hist)
		}
	}
	// States move down in the order they lie, so a state never lands on
	// one not moved yet.
	top := uint32(1)
	for i := 1; i < n; i++ {
		if free[i>>6]&(1<<(i&63)) != 0 {
			continue
		}
		e := st.hist[i]
		e.prev = to(e.prev)
		st.hist[top] = e
		top++
	}
	const size = int(unsafe.Sizeof(histEnt{}))
	mem := unsafe.Slice((*byte)(unsafe.Pointer(&st.hist[0])), len(st.hist)*size)
	if from := (int(top)*size + pageSize - 1) &^ (pageSize - 1); from < n*size && !histDrop(mem[from:n*size]) {
		// Pages the system did not take back, locked ones where it cannot
		// drop them, still count (histResident), and pushes take them
		// again before the count grows (#1040's Astra review; the arena's
		// slab.held).
		st.histHeld = max(st.histHeld, uint32(n))
	}
	// What lies between the new top and its page's end is never read: a
	// push past the top writes the whole entry.
	st.nhist, st.histFree, st.nfree = top, 0, 0
	st.histMoves++
}
