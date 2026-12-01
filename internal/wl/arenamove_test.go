package wl

import (
	"fmt"
	"strings"
	"testing"
)

// A move of the key arena goes on across turns (stepArena), and the store
// changes between its steps: keys put, deleted, compacted away and their
// ids taken again, in new directories and old. Every key must read back
// its own bytes after each step, the store must end in the state of one
// that never moved (stateHash), and every phase of the move must have
// seen changes: while it collects, while it moves the slots it collected,
// and while it moves the slots handed out since (#1028's review).
func TestAnArenaMoveAcrossTurnsKeepsEveryKeyAsTheStoreChanges(t *testing.T) {
	wasStep := arenaStep
	arenaStep = 64
	t.Cleanup(func() { arenaStep = wasStep })
	st, l := newTestStore(t)
	ref, lr := newTestStore(t)
	const n = 6000
	both := func(f func(st *store, l *memLog)) { f(st, l); f(ref, lr) }
	for i := range n {
		both(func(st *store, l *memLog) { putValue(t, st, l, arenaKey(i), "v") })
	}
	keep := func(i int) bool { return i%4 == 0 }
	both(func(st *store, _ *memLog) { delAndCompact(t, st, n, keep); st.endApply() })
	if st.amove == nil {
		st.startArenaMove()
	}
	live := map[string]bool{}
	for i := range n {
		if keep(i) {
			live[arenaKey(i)] = true
		}
	}
	del := func(key string) {
		both(func(st *store, _ *memLog) {
			id, ok := st.find([]byte(key))
			if !ok {
				t.Fatalf("%s is not in the store", key)
			}
			st.rev++
			if _, _, err := st.del(id, st.rev, false); err != nil {
				t.Fatal(err)
			}
			st.endApply()
			// Past the tombstone's revision: the key and its slot go.
			st.rev++
			st.compact(st.rev)
			st.trimSteps(1 << 30)
		})
		delete(live, key)
	}
	put := func(key, value string) {
		both(func(st *store, l *memLog) { putValue(t, st, l, key, value) })
		live[key] = true
	}
	check := func() {
		t.Helper()
		for key := range live {
			id, ok := st.find([]byte(key))
			if !ok || !st.exists(id) {
				t.Fatalf("%s is not found mid-move", key)
			}
			if got := string(st.key(id)); got != key {
				t.Fatalf("key %d reads back as %q mid-move, want %q", id, got, key)
			}
		}
	}
	var phases [3]int // changes while collecting, moving collected slots, moving extra
	step, op := 0, 0
	for st.amove != nil {
		m := st.amove
		switch {
		case m.keyScan < st.nkeys || m.dirScan < len(st.tree.dirs):
			phases[0]++
		case m.sorted && m.next < len(m.slots):
			phases[1]++
		case m.sorted:
			phases[2]++
		}
		// A change of each kind, in turn: a kept key deleted and compacted
		// away (its id free again), a new key in a new directory (handed a
		// slot past the old top), a deleted name put again (an id taken
		// again), and a kept key put again.
		switch op % 4 {
		case 0:
			if k := arenaKey(op * 4 % n); live[k] {
				del(k)
			}
		case 1:
			put(fmt.Sprintf("/mid/d%d/%06d-%s", op%5, op, "kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk"), "m")
		case 2:
			if k := arenaKey(op%n | 1); !live[k] {
				put(k, "again")
			}
		case 3:
			if k := arenaKey(op * 4 % n); live[k] {
				put(k, "new")
			}
		}
		op++
		st.stepArena()
		check()
		if step++; step > 1<<20 {
			t.Fatal("the move does not end")
		}
	}
	for i, k := range phases {
		if k == 0 {
			t.Fatalf("no change came in phase %d of the move (%v)", i, phases)
		}
	}
	check()
	if got, want := st.stateHash(), ref.stateHash(); got != want {
		t.Fatalf("the store that moved holds state %x, the one that changed alike without a move %x", got, want)
	}
	t.Logf("%d steps, %d changes: %v while collecting, moving and moving the slots handed out since", step, op, phases)
}

// During a move the arena's pages count to its resident top: the slots not
// moved yet, below the old top, and those handed out since, past it. The
// cap and the line take the tables at their resident size (tableBytes), at
// the move's peak too (#1028's ruling).
func TestTheArenaCountsItsResidentTopDuringAMove(t *testing.T) {
	wasStep := arenaStep
	arenaStep = 64
	t.Cleanup(func() { arenaStep = wasStep })
	st, l := newTestStore(t)
	const n = 4000
	for i := range n {
		putValue(t, st, l, arenaKey(i), "v")
	}
	delAndCompact(t, st, n, func(i int) bool { return i%4 == 0 })
	st.endApply()
	if st.amove == nil {
		st.startArenaMove()
	}
	oldTop := st.amove.oldTop
	peak := 0
	for i := 0; st.amove != nil; i++ {
		if i%8 == 0 {
			putValue(t, st, l, fmt.Sprintf("/peak/%06d-kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk", i), "p")
		}
		top := st.kmem.resident()
		if top < oldTop {
			t.Fatalf("mid-move the arena counts %d bytes, below its old top %d", top, oldTop)
		}
		if got := (&node{st: st}).memStats().arena; got != int64(top) {
			t.Fatalf("mid-move the memory log counts the arena at %d, its resident top is %d", got, top)
		}
		if got := st.outside() - st.mapped - int64(st.slab.top); got < int64(top) {
			t.Fatalf("mid-move the store counts %d bytes of tables outside Go's heap, less than the arena's resident top %d", got, top)
		}
		peak = max(peak, top)
		st.stepArena()
	}
	if peak <= oldTop {
		t.Fatalf("no slot was handed out past the old top %d during the move: peak %d", oldTop, peak)
	}
	if st.kmem.resident() >= peak {
		t.Fatalf("after the move the arena counts %d bytes, from a peak of %d", st.kmem.resident(), peak)
	}
}

// While the arena moves, a slot freed below its old top is not handed out
// again: the move may land slots on it. Here, once the move has collected
// and sorted its slots, a key is deleted and compacted away from the
// middle of the arena; a key of another length then takes its id, and a
// key of its length is put. Handed the freed slot under another id, which
// no collected slot names at that place, that key was never moved, and a
// slot moved down landed on it (#1028's review).
func TestAnArenaMoveHandsOutNoSlotBelowItsOldTop(t *testing.T) {
	wasStep := arenaStep
	arenaStep = 64
	t.Cleanup(func() { arenaStep = wasStep })
	st, l := newTestStore(t)
	const n = 6000
	for i := range n {
		putValue(t, st, l, arenaKey(i), "v")
	}
	keep := func(i int) bool { return i%4 <= 1 }
	delAndCompact(t, st, n, keep)
	st.endApply()
	if st.amove == nil {
		st.startArenaMove()
	}
	for st.amove != nil && !st.amove.sorted {
		st.stepArena()
	}
	m := st.amove
	if m == nil || m.next != 0 {
		t.Fatal("the move ended before it moved a slot")
	}
	// A kept key of 40 bytes a seventh into the arena: past where the move
	// has landed slots, and below where it ends.
	a, aid, aoff := "", uint32(0), 0
	for i := 0; i < n && a == ""; i += 4 {
		if id, _ := st.find([]byte(arenaKey(i))); int(st.keys[id].koff) > m.oldTop/7 {
			a, aid, aoff = arenaKey(i), id, int(st.keys[id].koff)
		}
	}
	if a == "" {
		t.Fatal("no kept key past a seventh of the arena")
	}
	st.rev++
	if _, _, err := st.del(aid, st.rev, false); err != nil {
		t.Fatal(err)
	}
	st.endApply()
	// Past the tombstone's revision: the key and its slot go.
	st.rev++
	st.compact(st.rev)
	st.trimSteps(1 << 30)
	if st.keys[aid].koff != 0 {
		t.Fatalf("%q was compacted away, but still holds its slot", a)
	}
	// A key of 40 bytes, under another id than a's: if a's id is the next
	// handed out, a key of 100 bytes takes it first. It takes the slot a's
	// bytes lay in, if the arena hands it out.
	d := "/new/d-" + strings.Repeat("d", 100-len("/new/d-"))
	c := "/new/c-" + strings.Repeat("c", len(a)-len("/new/c-"))
	if k := len(st.keyFree); k > 0 && st.keyFree[k-1] == aid {
		putValue(t, st, l, d, "d")
	} else {
		d = ""
	}
	putValue(t, st, l, c, "c")
	cid, _ := st.find([]byte(c))
	if cid == aid {
		t.Fatalf("%q took %q's id %d: the test shows nothing", c, a, aid)
	}
	t.Logf("%q put mid-move: id %d at %d; %q lay at %d with id %d", c, cid, st.keys[cid].koff, a, aoff, aid)
	for st.amove != nil {
		st.stepArena()
	}
	for _, k := range []string{c, d} {
		if k == "" {
			continue
		}
		if id, ok := st.find([]byte(k)); !ok || string(st.key(id)) != k {
			t.Fatalf("%q, put mid-move after %q left its slot at %d, reads back as %q after the move", k, a, aoff, st.key(id))
		}
	}
	for i := range n {
		if k := arenaKey(i); keep(i) && k != a {
			if id, ok := st.find([]byte(k)); !ok || string(st.key(id)) != k {
				t.Fatalf("%s reads back wrong after the move", k)
			}
		}
	}
}

// An idle node goes on with a move of the key arena without waiting for
// its ticks: idleTrim reports more to do while a move goes on, which the
// loop steps a turn at a time (stepArena). Waiting a tick a step, the
// largest directory tables' move took some 28 s on an idle node, and a
// new key the cap refused stayed refused that long (#1036's merge with
// #1028).
func TestTheIdleLoopGoesOnWithAnArenaMove(t *testing.T) {
	wasStep := arenaStep
	arenaStep = 64
	t.Cleanup(func() { arenaStep = wasStep })
	st, l := newTestStore(t)
	const n = 2000
	for i := range n {
		putValue(t, st, l, arenaKey(i), "v")
	}
	delAndCompact(t, st, n, func(i int) bool { return i%4 == 0 })
	st.endApply()
	turns := 0
	for st.idleTrim() {
		st.stepArena()
		st.stepHist()
		if turns++; turns > 1_000_000 {
			t.Fatal("the idle trim never ended")
		}
	}
	if st.amove != nil {
		t.Fatalf("the idle loop stopped after %d turns with the arena's move under way", turns)
	}
	if st.arenaMoves == 0 {
		t.Fatalf("no arena move started after %d idle turns", turns)
	}
}
