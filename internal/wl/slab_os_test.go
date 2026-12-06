//go:build !(sim || simio)

package wl

import (
	"context"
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

// A budget past 24 GiB reserves a slab of twice its size, so the store
// keeps records up to the budget's limit, not up to half a slab of a
// fixed 48 GiB: a budget of 64 GiB kept at most 24 GiB of records (#778).
// The limit leaves the slab's slack out (slabSlack, #1036).
func TestALargeBudgetKeepsRecordsPastHalfTheFixedSlab(t *testing.T) {
	for _, budget := range []int64{1 << 30, 32 << 30, 64 << 30, 128 << 30} {
		st, err := newStoreFor(budget, false)
		if err != nil {
			t.Fatal(err)
		}
		st.setBudget(budget, 0)
		want := st.budget - st.goNeed() - (st.outside() - int64(st.slab.top)) - slabSlack(st.budget)
		t.Logf("budget %d GiB: a slab of %d GiB, a limit of %d MiB", budget>>30, len(st.slab.mem)>>30, st.limit>>20)
		if st.limit != want {
			t.Errorf("budget %d GiB: the records' limit is %d MiB, half a slab of %d GiB, not the %d MiB the budget leaves them", budget>>30, st.limit>>20, len(st.slab.mem)>>30, want>>20)
		}
		if err := st.close(); err != nil {
			t.Fatal(err)
		}
	}
}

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
	for s.giveBack() {
	}
	// Past the page its top, at its bottom, lies in.
	if r := residentPages(t, s.mem[pageSize:top]); r != 0 || s.held != 0 {
		t.Fatalf("an emptied slab keeps %d of its %d pages past its first resident, %d bytes held", r, top/pageSize-1, s.held)
	}
	if s.heads != [classes]uint64{} {
		t.Fatal("an emptied slab keeps its free lists")
	}
	if off, err := s.alloc(64 << 10); err != nil || off != minClass {
		t.Fatalf("an emptied slab's next slot is at %d (%v), want its bottom, %d", off, err, minClass)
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
// about 3 s for a 128 GiB budget (#962's review). The log gives each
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
		more := s.giveBack()
		took := time.Since(start)
		steps++
		gave := held - max(s.held, s.top)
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
	drop := slabDrop
	slabDrop = func([]byte) bool { return false }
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
	if more := st.slab.giveBack(); more || !st.slab.refused {
		t.Fatalf("a refused drop left more to give back (%v), refused %v", more, st.slab.refused)
	}
	if st.slab.giveBack() {
		t.Fatal("a turn tries the refused pages again")
	}
	if st.slab.resident() != top || st.outside() != before {
		t.Fatalf("after a refused drop the slab counts %d bytes, the store %d outside its heap, want %d and %d as before", st.slab.resident(), st.outside(), top, before)
	}
}

// A store whose doubled slab the system refuses, as under an address-space
// limit (ulimit -v), takes the largest of its halves it maps, down to the
// fixed 48 GiB: a node at a 64 GiB budget under a 96 GiB limit failed at
// its start, where it ran before the slab was doubled (#962's review).
func TestARefusedSlabTakesASmallerOne(t *testing.T) {
	mapped := mapSlab
	mapSlab = func(n int) (*slab, error) {
		if n > 64<<30 {
			return nil, fmt.Errorf("mmap %d bytes: %w", n, unix.ENOMEM)
		}
		return mapped(n)
	}
	t.Cleanup(func() { mapSlab = mapped })
	st, err := newStoreFor(128<<30, false)
	if err != nil {
		t.Fatalf("a store of a 128 GiB budget, its 256 GiB slab refused: %v", err)
	}
	t.Cleanup(func() { _ = st.close() })
	st.setBudget(128<<30, 0)
	if len(st.slab.mem) != 64<<30 || st.limit > int64(len(st.slab.mem))/2 {
		t.Fatalf("its slab is %d GiB, its records' limit %d MiB, want 64 GiB and at most half", len(st.slab.mem)>>30, st.limit>>20)
	}
}

// A node's store sizes its slab from its budget, at its start and when it
// installs a snapshot, but for a node whose pages are locked
// (--memory-mlock), which keeps the fixed 48 GiB: the kernel counts each
// locked reservation whole against the limit on locked memory (#962's
// ruling on its review's finding 1).
func TestANodesSlabIsSizedFromItsBudgetUnlessLocked(t *testing.T) {
	const budget = 32 << 30
	for _, locked := range []bool{false, true} {
		want := map[bool]int{false: 64 << 30, true: slabBytes}[locked]
		t.Run(fmt.Sprintf("locked %v", locked), func(t *testing.T) {
			// At the start.
			loopOf := watchLoops(t)
			tc := newTestClusterOf(t, 1, func(tc *testCluster) {
				tc.config = func(c *Config) { c.MemoryBudget, c.MemoryMlock = budget, locked }
			})
			// A node that served a read has set its loop up: the loop is
			// told to the test before its eventfd, and a post to it before
			// that raced with its start (#962's CI).
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			c := tc.rawClient(t, tc.endpoints[0])
			for {
				if _, err := c.Get(ctx, "/k"); err == nil {
					break
				} else if ctx.Err() != nil {
					t.Fatalf("the node serves no read 30 s after its start: %v", err)
				}
				time.Sleep(10 * time.Millisecond)
			}
			l := loopOf(tc.ids[0])
			var got int
			if !onLoop(l, func() { got = len(l.n.st.slab.mem) }) {
				t.Fatal("the node's loop ran nothing posted")
			}
			if got != want {
				t.Errorf("at its start, a node of a 32 GiB budget, locked %v, has a slab of %d GiB, want %d", locked, got>>30, want>>30)
			}
			// At an install.
			n, nl := ckptNode(t)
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
			m.st.setBudget(budget, 0)
			m.st.locked = locked
			sn := &pb.Snapshot{Data: []byte(recv), Metadata: &pb.SnapshotMetadata{Index: new(uint64(9)), Term: new(uint64(1)), ConfState: m.confState}}
			if err := m.installSnapshot(sn); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.st.close() })
			if got := len(m.st.slab.mem); got != want || m.st.locked != locked {
				t.Errorf("after an install, a node of a 32 GiB budget, locked %v, has a slab of %d GiB (locked %v), want %d", locked, got>>30, m.st.locked, want>>30)
			}
		})
	}
}
