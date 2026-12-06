//go:build !(sim || simio)

package wl

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unsafe"

	pb "go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sys/unix"
)

// A slab that lets go of every record gives every page it held back to
// the system, a step a turn, as its top comes down to its bottom (#962's
// review): from byte 64, not a page, madvise failed, the pages stayed
// resident, and the store counted none of them. Its free lists start
// again empty: a head left from before named a slot far past the new top,
// which the next allocation of its class handed out, and the slots the top
// grew to after would have taken the same bytes again (#962's review).
func TestAnEmptiedSlabGivesItsPagesBack(t *testing.T) {
	s, err := newSlab(64 << 20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unixMunmap(s.mem) })
	var offs []uint64
	for s.top < 32<<20 {
		off, err := s.alloc(64 << 10)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 64<<10; i += pageSize {
			s.mem[int(off)+i] = 1
		}
		offs = append(offs, off)
	}
	top := s.top
	for _, off := range offs {
		s.free(off, 64<<10)
	}
	s.shrink(pageSize)
	if s.top != minClass || s.resident() != top {
		t.Fatalf("an emptied slab's top is at %d, and it counts %d bytes resident, want %d and %d until it gives them back", s.top, s.resident(), minClass, top)
	}
	if s.heads != [classes]uint64{} {
		t.Fatal("an emptied slab keeps its free lists")
	}
	// A record taken after the shrink lies in the page the top is in,
	// which no step gives back: the steps zeroed it otherwise (#962's
	// re-check).
	rec, err := s.alloc(100)
	if err != nil || rec != minClass {
		t.Fatalf("the shrunk slab's first slot is at %d (%v), want %d", rec, err, minClass)
	}
	copy(s.mem[rec:rec+100], strings.Repeat("r", 100))
	for s.giveBack(slabDropStep) > 0 {
	}
	if got := string(s.mem[rec : rec+100]); got != strings.Repeat("r", 100) {
		t.Fatalf("the record taken after the shrink reads %q after the pages went back", got[:8])
	}
	s.free(rec, 100)
	// Past the page its top, at its bottom, lies in.
	if r := residentPages(t, s.mem[pageSize:top]); r != 0 || s.held != 0 {
		t.Fatalf("an emptied slab keeps %d of its %d pages past its first resident, %d bytes held", r, top/pageSize-1, s.held)
	}
	// A trim that left pages held, a small slot that leaves the top inside
	// a page, and a slot the top grew to over them: the steps give back
	// only what lies past the page the new top is in (#962's second
	// re-check: a top on a page caught no step rounded down).
	s2, err := newSlab(64 << 20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unixMunmap(s2.mem) })
	keep, err := s2.alloc(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	var gone []uint64
	for s2.top < 32<<20 {
		off, err := s2.alloc(1 << 20)
		if err != nil {
			t.Fatal(err)
		}
		gone = append(gone, off)
	}
	for _, off := range gone {
		s2.free(off, 1<<20)
	}
	to := (slotEnd(keep, 1<<20) + pageSize - 1) &^ (pageSize - 1)
	s2.shrink(to)
	small, err := s2.alloc(100)
	if err != nil || s2.top%pageSize == 0 {
		t.Fatalf("a small slot after the trim at %d (%v) leaves the top at %d, on a page", small, err, s2.top)
	}
	copy(s2.mem[small:small+100], strings.Repeat("s", 100))
	for s2.giveBack(slabDropStep) > 0 {
	}
	if got := string(s2.mem[small : small+100]); got != strings.Repeat("s", 100) {
		t.Fatalf("the small slot in the top's page reads %q after the pages went back", got[:8])
	}
	grown, err := s2.alloc(4 << 20)
	if err != nil || slotEnd(grown, 4<<20) <= to {
		t.Fatalf("a slot after the trim at %d (%v) is not past the trim's point %d", grown, err, to)
	}
	copy(s2.mem[grown:grown+4<<20], strings.Repeat("g", 4<<20))
	for s2.giveBack(slabDropStep) > 0 {
	}
	if got := s2.mem[grown : grown+4<<20]; string(got) != strings.Repeat("g", 4<<20) {
		t.Fatal("the slot the top grew to over the held pages lost its bytes as they went back")
	}
}

// residentPages is how many of b's pages are resident.
func residentPages(t *testing.T, b []byte) int {
	t.Helper()
	vec := make([]byte, (len(b)+pageSize-1)/pageSize)
	if _, _, e := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)), uintptr(unsafe.Pointer(&vec[0]))); e != 0 {
		t.Fatal(e)
	}
	n := 0
	for _, v := range vec {
		n += int(v & 1)
	}
	return n
}

// An emptied slab gives its pages back a step a turn, slabDropStep at
// most: at once, a slab emptied after its records changed size gave back
// nearly all of it in one call on the loop, some 29 ms a GiB on one host,
// up to 1.4 s for the fixed slab (#962's review). The log gives each
// step's time on this host.
func TestAnEmptiedSlabGivesItsPagesBackInSteps(t *testing.T) {
	const size = 3*slabDropStep + slabDropStep/2
	s, err := newSlab(2 * size)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unixMunmap(s.mem) })
	var offs []uint64
	for s.top < size {
		off, err := s.alloc(1 << 20)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 1<<20; i += pageSize {
			s.mem[int(off)+i] = 1
		}
		offs = append(offs, off)
	}
	top := s.top
	for _, off := range offs {
		s.free(off, 1<<20)
	}
	s.shrink(pageSize)
	steps := 0
	for {
		held := s.held
		start := time.Now()
		given := s.giveBack(slabDropStep)
		took := time.Since(start)
		steps++
		// The page the top lies in stays; the system takes whole pages.
		gave := (held+pageSize-1)&^(pageSize-1) - max(s.held, (s.top+pageSize-1)&^(pageSize-1))
		more := s.giving()
		if given != gave && (given != 0 || gave > pageSize) {
			t.Fatalf("step %d reports %d bytes given back, but %d went", steps, given, gave)
		}
		t.Logf("step %d: gave back %d MiB in %v", steps, gave>>20, took)
		if gave > slabDropStep+pageSize {
			t.Fatalf("step %d gave back %d MiB, past the step's %d MiB", steps, gave>>20, slabDropStep>>20)
		}
		if !more {
			break
		}
	}
	if r := residentPages(t, s.mem[pageSize:top]); r != 0 || steps < size/slabDropStep {
		t.Fatalf("after %d steps, %d of %d pages past the first are resident", steps, r, top/pageSize-1)
	}
}

// Pages the system refuses to take back, locked ones before Linux 5.18,
// stay counted as the slab's: a trim lowered its top and the store counted
// none of them, though they stayed resident, and an emptied slab uncounted
// even those below the trim's point (#962's review, #1117). No turn tries
// them again.
func TestARefusedDropStaysCounted(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	drop, calls := slabDrop, 0
	slabDrop = func([]byte) bool { calls++; return false }
	t.Cleanup(func() { slabDrop = drop })
	for i := range 64 {
		putValue(t, st, l, fmt.Sprintf("/k/%02d", i), strings.Repeat("v", 64<<10))
	}
	top := st.slab.top
	before := st.outside()
	for i := range st.keys[:st.nkeys] {
		if k := &st.keys[i]; k.rec != 0 {
			st.slab.free(k.rec, int(k.rlen))
			k.rec, k.rlen = 0, 0
		}
	}
	st.slab.shrink(pageSize)
	if gave := st.slab.giveBack(slabDropStep); gave != 0 || st.slab.giving() || !st.slab.refused {
		t.Fatalf("a refused drop gave back %d bytes, left more to give back (%v), refused %v", gave, st.slab.giving(), st.slab.refused)
	}
	st.slab.giveBack(slabDropStep)
	if calls != 1 {
		t.Fatalf("the system was asked %d times to take the refused pages, want once", calls)
	}
	if st.slab.resident() != top || st.outside() != before {
		t.Fatalf("after a refused drop the slab counts %d bytes, the store %d outside its heap, want %d and %d as before", st.slab.resident(), st.outside(), top, before)
	}
}

// forceLimit sets the store's Go heap so that its budget leaves the
// records limit bytes, past its slack (relimit).
func forceLimit(st *store, limit int64) {
	rest := st.budget - (st.outside() - int64(st.slab.resident())) - slabSlack(st.budget) - limit
	st.goLive = rest * 4 / 5
	st.relimit()
}

// A trim's pages that wait to go back, or that the system refused, are
// already resident: a record placed in them costs no more memory, and
// letting one go frees none. The records' limit left them out, so a trim
// at a budget past 8 GiB, whose pages go back over turns, let go of every
// record the next turn, and a node whose drops were refused cached no
// record again (#962's re-check).
func TestHeldPagesLeaveTheRecordsLimitAlone(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused %v", refused), func(t *testing.T) {
			st, l := newTestStore(t)
			t.Cleanup(func() { _ = st.close() })
			if refused {
				drop := slabDrop
				slabDrop = func([]byte) bool { return false }
				t.Cleanup(func() { slabDrop = drop })
			}
			st.setBudget(16<<30, 0)
			forceLimit(st, 16<<20)
			for i := range 160 {
				putValue(t, st, l, fmt.Sprintf("/k/%03d", i), strings.Repeat("v", 64<<10))
			}
			used, limit := st.slab.used, st.limit
			if used > limit {
				t.Fatalf("160 records of 64 KiB take %d KiB, past the limit of %d KiB: the test shows nothing", used>>10, limit>>10)
			}
			// Slots past the top's bound, freed: a trim brings it down.
			var slots []uint64
			for int64(st.slab.top) <= st.topMax()+64<<20 {
				off, err := st.slab.alloc(1 << 20)
				if err != nil {
					t.Fatal(err)
				}
				slots = append(slots, off)
			}
			for _, off := range slots {
				st.slab.free(off, 1<<20)
			}
			evictions := st.evictions
			for turn := range 4 {
				st.newTurn()
				st.keepWithin()
				if st.slab.used != used || st.evictions != evictions {
					t.Fatalf("turn %d: the records hold %d KiB, %d let go, with %d MiB held past the top, a limit of %d KiB; want %d KiB, none let go", turn, st.slab.used>>10, st.evictions-evictions, (st.slab.resident()-st.slab.top)>>20, st.limit>>10, used>>10)
				}
			}
			if st.shrinks == 0 || refused != st.slab.refused {
				t.Fatalf("%d trims, refused %v: the test shows nothing", st.shrinks, st.slab.refused)
			}
			// More records still fit, though the pages stay held.
			for i := range 40 {
				putValue(t, st, l, fmt.Sprintf("/m/%03d", i), strings.Repeat("v", 64<<10))
			}
			st.newTurn()
			st.keepWithin()
			if st.slab.used <= used || st.evictions != evictions {
				t.Fatalf("40 more records: the records hold %d KiB, %d let go; want more than %d KiB, none let go", st.slab.used>>10, st.evictions-evictions, used>>10)
			}
		})
	}
}

// The slab gives back slabDropStep a turn of the loop at most, whatever
// number of applies the turn ends: each apply's keepWithin gave back a
// step, and a turn of many applies gave back many (#962's re-check). An
// idle loop turns again at once while pages wait (idleTrim).
func TestASlabGivesBackAStepATurn(t *testing.T) {
	st, _ := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	st.setBudget(16<<30, 0)
	var slots []uint64
	for st.slab.top < 4*slabDropStep {
		off, err := st.slab.alloc(1 << 20)
		if err != nil {
			t.Fatal(err)
		}
		slots = append(slots, off)
	}
	for _, off := range slots {
		st.slab.free(off, 1<<20)
	}
	st.slab.shrink(pageSize)
	held := st.slab.resident()
	if !st.idleTrim() {
		t.Fatal("an idle loop waits with pages to give back")
	}
	st.newTurn()
	for range 3 {
		st.keepWithin() // three applies in one turn
	}
	if gave := held - st.slab.resident(); gave > slabDropStep {
		t.Fatalf("one turn of three applies gave back %d MiB, past the turn's %d MiB", gave>>20, slabDropStep>>20)
	}
	for range 8 {
		st.newTurn()
		st.keepWithin()
	}
	if st.slab.giving() || st.idleTrim() {
		t.Fatalf("after 9 turns the slab still has %d MiB to give back", (st.slab.resident()-st.slab.top)>>20)
	}
}

// A step's give-back counts the whole pages the system takes: madvise
// rounds the end of a range up to a page, and a held extent that ended
// inside one gave back more than the turn's step counted (#962's second
// re-check).
func TestAGiveBackCountsWholePages(t *testing.T) {
	s, err := newSlab(64 << 20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unixMunmap(s.mem) })
	s.top, s.held = minClass, 10*pageSize+100
	if gave := s.giveBack(slabDropStep); gave != 10*pageSize {
		t.Fatalf("giving back pages 1 to 10 of a held extent ending 100 bytes into page 10 counted %d bytes, want %d", gave, 10*pageSize)
	}
}

// An install's new store keeps what the turn it runs in gave back
// already: a fresh store gave back another step in that turn (#962's
// second re-check).
func TestAnInstallKeepsItsTurnsGiveBack(t *testing.T) {
	n, nl := ckptNode(t)
	t.Cleanup(func() { _ = n.st.close() })
	putValue(t, n.st, nl, "/snap/k", "v")
	writeCkptAt(t, n, 7)
	b, err := os.ReadFile(filepath.Join(n.ckptDir, ckptName(7)))
	if err != nil {
		t.Fatal(err)
	}
	recv := filepath.Join(t.TempDir(), "received")
	if err := os.WriteFile(recv, b, 0o600); err != nil {
		t.Fatal(err)
	}
	m, _ := ckptNode(t)
	if m.wal, err = openWAL(t.TempDir(), sizeFor(0).stage, 0, 0, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.wal.close)
	m.st.dropLeft = 0
	sn := &pb.Snapshot{Data: []byte(recv), Metadata: &pb.SnapshotMetadata{Index: new(uint64(9)), Term: new(uint64(1)), ConfState: m.confState}}
	if err := m.installSnapshot(sn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.st.close() })
	if m.st.dropLeft != 0 {
		t.Fatalf("the install's store may give back %d MiB more in the turn that spent its step", m.st.dropLeft>>20)
	}
}
