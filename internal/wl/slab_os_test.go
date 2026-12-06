//go:build !(sim || simio)

package wl

import (
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

// A budget past 24 GiB reserves a slab of twice its size, so the store
// keeps records up to the budget's limit, not up to half a slab of a
// fixed 48 GiB: a budget of 64 GiB kept at most 24 GiB of records (#778).
// The limit leaves the slab's slack out (slabSlack, #1036).
func TestALargeBudgetKeepsRecordsPastHalfTheFixedSlab(t *testing.T) {
	for _, budget := range []int64{1 << 30, 32 << 30, 64 << 30, 128 << 30} {
		st, err := newStoreFor(budget)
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
// the system, as its top comes down to its bottom (#962's review): from
// byte 64, not a page, madvise failed, the pages stayed resident, and the
// store counted none of them.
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
	vec := make([]byte, (top+pageSize-1)/pageSize)
	if _, _, e := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&s.mem[0])), uintptr(top), uintptr(unsafe.Pointer(&vec[0]))); e != 0 {
		t.Fatal(e)
	}
	resident := 0
	for _, v := range vec {
		resident += int(v & 1)
	}
	if resident != 0 || s.top != minClass || s.held != 0 {
		t.Fatalf("an emptied slab keeps %d of its %d pages resident, its top at %d, %d bytes held", resident, len(vec), s.top, s.held)
	}
}
