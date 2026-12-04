//go:build !sim

package wl

import (
	"testing"

	"golang.org/x/sys/unix"
)

// A node started with --memory-mlock locks its pages: MADV_DONTNEED
// refuses them (EINVAL). A move of the key arena down must not count such
// pages as given back: either the system takes them (MADV_DONTNEED_LOCKED,
// Linux 5.18), and they are no longer resident, or they still count to the
// arena's resident top (slab.held). The move lowered its top though the
// pages stayed, and the cap counted room the node still held (#1028's
// review).
func TestALockedArenaPageIsNotCountedAsGivenBack(t *testing.T) {
	st, l := newTestStore(t)
	const n = 20000
	for i := range n {
		putValue(t, st, l, arenaKey(i), "v")
	}
	top := st.kmem.top
	// Lock the arena's last pages, past where the move will leave its top.
	from := (top*3/4 + pageSize - 1) &^ (pageSize - 1)
	locked := st.kmem.mem[from:top]
	if err := unix.Mlock(locked); err != nil {
		t.Skipf("mlock %d KiB: %v (RLIMIT_MEMLOCK)", len(locked)>>10, err)
	}
	t.Cleanup(func() { _ = unix.Munlock(locked) })
	delAndCompact(t, st, n, func(i int) bool { return i%4 == 0 })
	st.endApply()
	st.moveArena()
	if st.kmem.top >= from {
		t.Fatalf("the move left the arena's top at %d, past the locked pages from %d", st.kmem.top, from)
	}
	r := resident(t, locked)
	t.Logf("after the move: %d of %d locked pages resident, the arena counts %d bytes (top %d, held %d)", r, len(locked)/pageSize, st.kmem.resident(), st.kmem.top, st.kmem.held)
	if r != 0 && st.kmem.resident() < top {
		t.Fatalf("%d locked pages past the arena's top stay resident, but it counts only %d bytes, below %d", r, st.kmem.resident(), top)
	}
}
