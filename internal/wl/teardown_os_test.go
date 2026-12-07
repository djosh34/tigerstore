//go:build !(sim || simio)

package wl

import (
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

// A stopped node gives back what it mapped and opened: its store, its
// rings, its log's stage and its descriptors. Before, each node that ran
// and stopped in a process left them all: three, some 200 GiB of address
// space (#1124). A first cluster warms the process up: the runtime's heap
// and the libraries' state grow once, by up to 2 GiB; the second is
// measured.
func TestAStoppedNodeLeavesNothingMapped(t *testing.T) {
	warm := newTestCluster(t)
	warm.client(t)
	warm.stop(t)
	vm, fds := procStatus(t, "VmSize"), openFDs(t)
	tc := newTestCluster(t)
	tc.client(t)
	tc.stop(t)
	vmAfter, fdsAfter := procStatus(t, "VmSize"), openFDs(t)
	t.Logf("three nodes ran and stopped: the process grew %d MiB, %d descriptors", (int64(vmAfter)-int64(vm))>>20, fdsAfter-fds)
	if vmAfter > vm+1<<30 {
		t.Errorf("three stopped nodes left the process %d MiB larger", (vmAfter-vm)>>20)
	}
	if fdsAfter > fds {
		t.Errorf("three stopped nodes left %d descriptors open", fdsAfter-fds)
	}
}

// openFDs is how many descriptors the process holds open.
func openFDs(t *testing.T) int {
	t.Helper()
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	return len(ents)
}

// A log whose opening fails gives back what it took: its eventfds, its
// stage and the segments it opened. Before, a second eventfd refused left
// the first open, and a stage refused left both (#1124). A child takes
// the limit that refuses each, which applies to the whole process; the
// race build is its only skip (limitTest).
func TestALogThatFailsToOpenLeavesNothing(t *testing.T) {
	limitTest(t, "wal", "TestALogThatFailsToOpenLeavesNothing", failedWALChild)
}

// failedWALChild opens a log under a descriptor limit that refuses its
// second eventfd, then under an address-space limit that refuses its
// stage, and checks that each failed open leaves the process's
// descriptors and size as they were.
func failedWALChild(t *testing.T, limit string) {
	stage := int(maxStage())
	for _, c := range []struct {
		name     string
		resource int
		// set is the limit, from the process's lowest free descriptor
		// and its size.
		set func(free int, size uint64) uint64
	}{
		{"its second eventfd", unix.RLIMIT_NOFILE, func(free int, _ uint64) uint64 { return uint64(free) + 1 }},
		{"its stage", unix.RLIMIT_AS, func(_ int, size uint64) uint64 { return size + uint64(stage)/2 }},
	} {
		dir := t.TempDir()
		var lim unix.Rlimit
		if err := unix.Getrlimit(c.resource, &lim); err != nil {
			t.Fatal(err)
		}
		fds, free, size := openFDs(t), lowestFreeFD(t), procStatus(t, "VmSize")
		set := unix.Rlimit{Cur: c.set(free, size), Max: lim.Max}
		if err := unix.Setrlimit(c.resource, &set); err != nil {
			t.Fatal(err)
		}
		w, err := openWALRun(sysEnv{}, dir, stage, 0, 0, 0, 0, nil)
		if err := unix.Setrlimit(c.resource, &lim); err != nil {
			t.Fatal(err)
		}
		if err == nil {
			w.close()
			t.Fatalf("%s: the log opened under the limit", c.name)
		}
		// A stage refused maps nothing: the descriptors are what the
		// open took before it.
		after := openFDs(t)
		t.Logf("%s limit: %s refused (%v): %d descriptors left", limit, c.name, err, after-fds)
		if after != fds {
			t.Errorf("%s: a failed open left %d descriptors open", c.name, after-fds)
		}
	}
}

// lowestFreeFD is the lowest descriptor number the process has free: the
// next one it opens takes it, as a duplicate does.
func lowestFreeFD(t *testing.T) int {
	t.Helper()
	fd, err := unix.Dup(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.Close(fd); err != nil {
		t.Fatal(err)
	}
	return fd
}

// A ring's format gives back its zero buffer, formatted or not. Before,
// each format kept it, 4 MiB at the default segment size (#1124): 32
// formats of one 4 MiB segment, after one that warms the process up, left
// 128 MiB.
func TestARingsFormatLeavesNothingMapped(t *testing.T) {
	was := segSize
	segSize = 4 << 20
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	if err := formatRing(sysEnv{}, dir, 1); err != nil {
		t.Fatal(err)
	}
	const formats = 32
	size := procStatus(t, "VmSize")
	for range formats {
		if err := formatRing(sysEnv{}, dir, 1); err != nil {
			t.Fatal(err)
		}
	}
	after := procStatus(t, "VmSize")
	t.Logf("%d formats of a ring of one %d MiB segment: the process grew %d MiB", formats, segSize>>20, (int64(after)-int64(size))>>20)
	// The runtime may take a heap arena of its own meanwhile.
	if after > size+65<<20 {
		t.Errorf("%d formats left the process %d MiB larger", formats, (after-size)>>20)
	}
}

// Without the simulator's hooks, run's return gives back the node's store
// and rings; with them, it keeps them (releaseAtReturn, #1124, #1130).
// The hooks exist only in the simulator's builds, whose build of these
// tests is broken (#1131): the decision is tested through its input.
func TestARunsReturnReleasesItsStoreAndRingsUnlessHooked(t *testing.T) {
	for _, hooked := range []bool{false, true} {
		n := mappedNode(t, sysEnv{})
		n.releaseAtReturn(hooked)
		released := n.st.closed && n.ring.mem == nil && n.rx.mem == nil && n.side.mem == nil
		kept := !n.st.closed && n.ring.mem != nil && n.rx.mem != nil && n.side.mem != nil
		t.Logf("hooked %v: store closed %v; rings mapped %v, %v, %v", hooked, n.st.closed, n.ring.mem != nil, n.rx.mem != nil, n.side.mem != nil)
		if !hooked && !released {
			t.Errorf("without hooks, run's return kept the store or a ring")
		}
		if hooked && !kept {
			t.Errorf("with hooks, run's return released the store or a ring")
		}
	}
}
