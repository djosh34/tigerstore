//go:build !(sim || simio)

package wl

import (
	"fmt"
	"strings"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

// A store whose making fails at one of its mappings leaves none of them
// mapped. Before, a store refused its slab kept its keys, hash and key
// arena, some 15 GiB of address space, and one refused its history kept
// its slab as well, at each attempt: an install's, whose node stops, or a
// caller's retry (#1119). A child takes an address-space limit that
// leaves room for all but half of the mapping refused, which applies to
// the whole process, and tries enough times that the smallest mapping,
// left at each, would show past the runtime's own growth. The race build
// is its only skip: the race detector's shadow memory takes more address
// space than any such limit.
func TestAStoreRefusedAMappingLeavesNoneMapped(t *testing.T) {
	limitTest(t, "store", "TestAStoreRefusedAMappingLeavesNoneMapped", failedStoreChild)
}

// failedStoreChild makes stores under an address-space limit that refuses
// their slab, then their history, and checks that each attempt fails
// there and leaves the process's size as it was.
func failedStoreChild(t *testing.T, limit string) {
	var lim unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_AS, &lim); err != nil {
		t.Fatal(err)
	}
	if lim.Cur != unix.RLIM_INFINITY {
		t.Fatalf("the child inherits an address-space limit of %d MiB: the test needs none", lim.Cur>>20)
	}
	var k keyEnt
	var h histEnt
	made := uint64(maxKeys)*uint64(unsafe.Sizeof(k)) + hashStart*8 + keyArena
	hist := uint64(maxHist) * uint64(unsafe.Sizeof(h))
	// Not 0: the runtime may take a heap arena of its own meanwhile, 64
	// MiB and its metadata, 72 KiB past. The smallest of the store's
	// mappings, the hash index's 8 MiB, left at each attempt, comes past
	// it: three attempts left 24 MiB unseen (#1123's review).
	const slack = 65 << 20
	const tries = slack/(hashStart*8) + 1
	for _, c := range []struct {
		name string
		room uint64 // past the process's size
		// want starts the error of the mapping refused.
		want string
	}{
		{"its slab", made + slabBytes/2, "store: a slab of 49152 MiB, the fixed slab: "},
		{"its history", made + slabBytes + hist/2, fmt.Sprintf("mmap %d bytes: ", hist)},
	} {
		size := procStatus(t, "VmSize")
		set := unix.Rlimit{Cur: size + c.room, Max: lim.Max}
		if err := unix.Setrlimit(unix.RLIMIT_AS, &set); err != nil {
			t.Fatal(err)
		}
		// With nothing left, each attempt fails at the same mapping. A store
		// that leaves some fails a later attempt at an earlier mapping, or
		// grows the process past the slack.
		at := 0
		for i := range tries {
			st, err := newStoreFor(0, false)
			if err == nil {
				_ = st.close()
				t.Fatalf("%s: a store was made in %d MiB past the process's %d MiB", c.name, c.room>>20, size>>20)
			}
			if st != nil {
				t.Errorf("%s: a failed store came back as well as %v", c.name, err)
			}
			if !strings.HasPrefix(err.Error(), c.want) {
				t.Errorf("%s: attempt %d failed with %q, want it to start %q", c.name, i+1, err, c.want)
				continue
			}
			at++
		}
		after := procStatus(t, "VmSize")
		t.Logf("%s limit: %s to be refused in %d MiB past %d MiB: %d attempts, %d failed there; the process grew %d MiB", limit, c.name, c.room>>20, size>>20, tries, at, (int64(after)-int64(size))>>20)
		if after > size+slack {
			t.Errorf("%s: %d failed stores left the process %d MiB larger, want %d MiB at most", c.name, tries, (after-size)>>20, slack>>20)
		}
		// The limit is lifted for the next: a soft limit may be raised up
		// to the hard one.
		if err := unix.Setrlimit(unix.RLIMIT_AS, &lim); err != nil {
			t.Fatal(err)
		}
	}
}
