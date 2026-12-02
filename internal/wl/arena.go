package wl

// The key arena (store.kmem) holds every key's bytes and every directory's
// path, each in a slot of its size class. A freed slot is taken again only
// by a key or path of its own class, so after deletes and compaction its
// room comes back only to names of the same length (#998). compactArena
// gives it back to any: once a quarter or more of the arena's used extent
// is free, it moves the live slots down, in the order they lie, rewrites
// each owner's offset (keyEnt.koff, dirEnt.poff), and gives the pages past
// the new top back to the system, as shrinkSlab does for the slab.
//
// Nothing holds a slice of the arena across it. It runs at the end of an
// apply (endApply), on the loop, and every user of st.key or tree.path
// reads the bytes within the call that took them, or copies them: replies
// are written through msgW, which copies; checkpoints append keys to their
// chunk; large ranges and watches that span turns keep key ids and copy
// the last key they sent (bigRange.after). Checkpoints and the log hold
// keys, not offsets, so no file changes.

// arenaFreeShare is the share of the arena's used extent that must be free
// for compactArena to run: a quarter.
const arenaFreeShare = 4

// arenaDir marks a directory's id in an arenaSlot, past every key id.
const arenaDir = 1 << 31

// compactArena starts moving the arena down (arenaMove) once a quarter or
// more of its used extent is free. The move itself goes on a bounded step
// a turn (stepArena): moved at once, a store at the largest tables a
// budget allows took past a turn (#1028's review).
func (st *store) compactArena() {
	a := st.kmem
	if st.amove != nil {
		return
	}
	if extent := int64(a.top - minClass); extent > 0 && extent-a.used >= extent/arenaFreeShare {
		st.startArenaMove()
	}
}

// startArenaMove starts a move of the arena down (arenaMove): from now on
// the arena hands out slots only past its top.
func (st *store) startArenaMove() {
	a := st.kmem
	st.amove = &arenaMove{oldTop: a.top, top: minClass}
	a.bump = true
	a.heads = [classes]uint64{}
}

// arenaMove is a move of the key arena down in progress. It collects the
// live slots below oldTop, sorts them by where they lie, and moves them down
// to top, a bounded number a turn, each with its owner's offset rewritten
// in the same step: between steps every key and path reads whole where its
// owner says. While it goes on, the arena hands out slots only past its top
// (slab.bump), never below oldTop, and the keys and paths given one are
// moved after the rest (extra). A slot whose owner no longer names it, let
// go or its id taken again, is left where it lies.
type arenaMove struct {
	oldTop int
	// The phase: collecting keys (keyScan of nkeys) and directories
	// (dirScan), then moving the sorted slots (next of len(slots)), then
	// extra.
	keyScan uint32
	dirScan int
	sorted  bool
	slots   []uint64
	next    int
	// The sort of the slots by where they lie, a step at a time too
	// (radixSort).
	radix radixSort
	// extra are the slots handed out during the move, past oldTop, in the
	// order handed out, which is the order they lie in.
	extra     []uint64
	nextExtra int
	// top is where the next slot moved lands.
	top int
}

// arenaStep is the work of a step of a move (stepArena), in slots visited
// or moved, and arenaStepBytes the most it copies: a step took at most
// 30 ms on the arm64 host measured, at the largest tables a 2 GiB budget
// allows (#1028's body), a sixth of the slow-turn line (slowTurn). A test
// sets arenaStep smaller, to spread a move over turns.
var arenaStep = 1 << 17

const arenaStepBytes = 32 << 20

// arenaAlloc records a slot handed out during a move (arenaMove.extra):
// owner is a key's id, or a directory's with arenaDir.
func (st *store) arenaAlloc(off uint64, owner uint32) {
	if m := st.amove; m != nil {
		m.extra = append(m.extra, off<<32|uint64(owner))
	}
}

// stepArena does one step of a move in progress, if any: arenaStep slots
// collected, the sort, or arenaStep slots moved, and the move's end. The
// loop runs it once a turn.
func (st *store) stepArena() {
	m := st.amove
	if m == nil {
		return
	}
	a := st.kmem
	work := arenaStep
	for work > 0 && m.keyScan < st.nkeys {
		if k := &st.keys[m.keyScan]; k.koff != 0 && int(k.koff) < m.oldTop {
			m.slots = append(m.slots, k.koff<<32|uint64(m.keyScan))
		}
		m.keyScan++
		work--
	}
	for work > 0 && m.dirScan < len(st.tree.dirs) {
		if e := &st.tree.dirs[m.dirScan]; e.poff != 0 && int(e.poff) < m.oldTop {
			m.slots = append(m.slots, e.poff<<32|arenaDir|uint64(m.dirScan))
		}
		m.dirScan++
		work--
	}
	if work == 0 {
		return
	}
	if !m.sorted {
		if m.radix.step(&m.slots, work) {
			m.sorted = true
		}
		return
	}
	// Bounded by bytes too: a step of long keys copies no more than
	// arenaStepBytes (#1028's re-check).
	for from := m.top; work > 0 && m.top-from < arenaStepBytes && m.next < len(m.slots); work-- {
		st.moveSlot(m, m.slots[m.next])
		m.next++
	}
	for from := m.top; work > 0 && m.top-from < arenaStepBytes && m.nextExtra < len(m.extra); work-- {
		st.moveSlot(m, m.extra[m.nextExtra])
		m.nextExtra++
	}
	if m.next < len(m.slots) || m.nextExtra < len(m.extra) {
		return
	}
	// The end: every live slot lies below m.top. The free slots handed back
	// during the move lie below it too, or past it, and go with the lists.
	a.heads = [classes]uint64{}
	a.bump = false
	st.amove = nil
	st.arenaMoves++
	if from := (m.top + pageSize - 1) &^ (pageSize - 1); from < a.top && !dropPages(a.mem[from:a.top]) {
		// Pages the system did not take back, locked ones where it cannot
		// drop them, still count (slab.held), and slots are handed out in
		// them again (#1028's review).
		a.held = max(a.held, a.top)
	}
	a.top = m.top
}

// moveSlot moves the slot s (its offset above its owner) down to m.top, if
// its owner still names it, and rewrites the owner's offset.
func (st *store) moveSlot(m *arenaMove, s uint64) {
	a := st.kmem
	off, owner := int(s>>32), uint32(s)
	var n int
	if owner&arenaDir != 0 {
		d := owner &^ arenaDir
		if int(d) >= len(st.tree.dirs) || int(st.tree.dirs[d].poff) != off {
			return
		}
		e := &st.tree.dirs[d]
		n, e.poff = int(e.plen), uint64(m.top)
	} else {
		if owner >= st.nkeys || int(st.keys[owner].koff) != off {
			return
		}
		k := &st.keys[owner]
		n, k.koff = int(k.klen), uint64(m.top)
	}
	// Slots move down in the order they lie, and the slots handed out
	// during the move lie past every one collected, so a slot never lands
	// on one not moved yet; copy handles the overlap of a slot with its
	// own old place.
	copy(a.mem[m.top:m.top+n], a.mem[off:off+n])
	_, size := classOf(n)
	m.top += size
}

// moveArena moves the arena down whole, as the loop's steps would: for
// tests and the measurement.
func (st *store) moveArena() {
	if st.amove == nil {
		st.startArenaMove()
	}
	for st.amove != nil {
		st.stepArena()
	}
}

// radixSort sorts slots by their high 32 bits, a bounded part a step: two
// passes, of a 16-bit digit each, each a count and a scatter, each over at
// most work slots a step. Sorted at once, the 5.5 million slots of the
// largest directory tables a 2 GiB budget holds took 115 ms (#1028's
// body). A comparison sort of millions took a large part of a turn. Its
// room goes once the sort is done: moves are rare, and kept it held 8
// bytes a slot on Go's heap for good.
type radixSort struct {
	tmp     []uint64
	pass    int  // 0 for the low digit, 1 for the high one
	scatter bool // counting, or scattering
	pos     int
	count   [1<<16 + 1]int
}

// step sorts on by work slots, and reports whether *s is sorted.
func (r *radixSort) step(s *[]uint64, work int) bool {
	if r.tmp == nil {
		r.tmp = make([]uint64, len(*s))
	}
	src, dst := *s, r.tmp
	shift := 32 + 16*r.pass
	if !r.scatter {
		end := min(r.pos+work, len(src))
		for _, v := range src[r.pos:end] {
			r.count[(v>>shift)&0xffff+1]++
		}
		if r.pos = end; r.pos < len(src) {
			return false
		}
		for i := 1; i < len(r.count); i++ {
			r.count[i] += r.count[i-1]
		}
		r.scatter, r.pos = true, 0
		return false
	}
	end := min(r.pos+work, len(src))
	for _, v := range src[r.pos:end] {
		d := (v >> shift) & 0xffff
		dst[r.count[d]] = v
		r.count[d]++
	}
	if r.pos = end; r.pos < len(src) {
		return false
	}
	*s, r.tmp = dst, src
	r.pass, r.scatter, r.pos, r.count = r.pass+1, false, 0, [1<<16 + 1]int{}
	if r.pass < 2 {
		return false
	}
	r.tmp = nil
	return true
}
