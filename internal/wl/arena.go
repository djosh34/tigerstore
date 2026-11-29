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

// compactArena moves the arena down (moveArena) once a quarter or more of
// its used extent is free (arenaFreeShare). It reports whether it did.
func (st *store) compactArena() bool {
	a := st.kmem
	extent := int64(a.top - minClass)
	if extent <= 0 || extent-a.used < extent/arenaFreeShare {
		return false
	}
	st.moveArena()
	return true
}

// moveArena moves the arena's live slots down, in the order they lie,
// rewrites their owners' offsets, and gives the pages past the new top
// back to the system.
func (st *store) moveArena() {
	a := st.kmem
	// Each live slot as its offset above its owner: a key's id, or a
	// directory's with arenaDir. Offsets and ids fit 32 bits each: the
	// arena is at most 4 GiB (keyArena), and a key's or directory's id
	// below 2^31.
	slots := st.arenaSlots[:0]
	for id := range st.keys[:st.nkeys] {
		if k := &st.keys[id]; k.koff != 0 {
			slots = append(slots, k.koff<<32|uint64(id))
		}
	}
	for d := range st.tree.dirs {
		if e := &st.tree.dirs[d]; e.poff != 0 {
			slots = append(slots, e.poff<<32|arenaDir|uint64(d))
		}
	}
	st.arenaTmp = sortByHigh32(slots, st.arenaTmp)
	top := minClass
	for _, s := range slots {
		off, owner := int(s>>32), uint32(s)
		var n int
		if owner&arenaDir != 0 {
			e := &st.tree.dirs[owner&^arenaDir]
			n, e.poff = int(e.plen), uint64(top)
		} else {
			k := &st.keys[owner]
			n, k.koff = int(k.klen), uint64(top)
		}
		// Slots move down in the order they lie, so a slot never lands on
		// one not moved yet; copy handles the overlap of a slot with its
		// own old place.
		copy(a.mem[top:top+n], a.mem[off:off+n])
		_, size := classOf(n)
		top += size
	}
	st.arenaSlots = slots[:0]
	a.heads = [classes]uint64{}
	a.used = int64(top - minClass)
	if from := (top + pageSize - 1) &^ (pageSize - 1); from < a.top {
		dropPages(a.mem[from:a.top])
	}
	a.top = top
	st.arenaCompactions++
}

// sortByHigh32 sorts s by the high 32 bits of each element, with tmp as
// room of s's length, which it returns for the next sort: a radix sort of
// two 16-bit digits, linear in len(s). A comparison sort of the millions of
// keys a large budget holds took a large part of a turn.
func sortByHigh32(s, tmp []uint64) []uint64 {
	if cap(tmp) < len(s) {
		tmp = make([]uint64, len(s))
	}
	tmp = tmp[:len(s)]
	src, dst := s, tmp
	for shift := 32; shift < 64; shift += 16 {
		var count [1<<16 + 1]int
		for _, v := range src {
			count[(v>>shift)&0xffff+1]++
		}
		for i := 1; i < len(count); i++ {
			count[i] += count[i-1]
		}
		for _, v := range src {
			d := (v >> shift) & 0xffff
			dst[count[d]] = v
			count[d]++
		}
		src, dst = dst, src
	}
	// Two passes leave the sorted slots back in s.
	return tmp[:0]
}
