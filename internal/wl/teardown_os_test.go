//go:build !(sim || simio)

package wl

import (
	"os"
	"runtime"
	"strings"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"

	etcdmetrics "github.com/djosh34/tigerstore/internal/metrics"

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
	_ = warm.client(t).Close()
	warm.stop(t)
	vm, fds := procStatus(t, "VmSize"), openFDs(t)
	tc := newTestCluster(t)
	// Closed before its cluster stops: a client's reconnects to a
	// stopped node would come and go across the descriptors' count.
	_ = tc.client(t).Close()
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
// each format kept it, 4 MiB at the default segment size (#1124): 256
// formats of one 4 MiB segment, after one that warms the process up, left
// 1 GiB, past the runtime's own growth meanwhile, a heap arena, a
// thread's stack and its malloc arena, which 32 formats' 128 MiB were not
// (#1132's review).
func TestARingsFormatLeavesNothingMapped(t *testing.T) {
	was := segSize
	segSize = 4 << 20
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	if err := formatRing(sysEnv{}, dir, 1); err != nil {
		t.Fatal(err)
	}
	const formats = 256
	size := procStatus(t, "VmSize")
	for range formats {
		if err := formatRing(sysEnv{}, dir, 1); err != nil {
			t.Fatal(err)
		}
	}
	after := procStatus(t, "VmSize")
	t.Logf("%d formats of a ring of one %d MiB segment: the process grew %d MiB", formats, segSize>>20, (int64(after)-int64(size))>>20)
	if after > size+512<<20 {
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

// A log's reopen gives back the zeros it writes a ring's segments over
// with, and a log's close its stage: a ring's start kept 4 MiB of zeros,
// and every stopped node its stage (#1124's review). A ring of 1 MiB
// segments holds a record; its reopen, the next run's, zeroes the last
// segment past it.
func TestALogsReopenAndCloseGiveBackItsZerosAndStage(t *testing.T) {
	was := segSize
	segSize = 1 << 20
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	w, err := openWALRun(sysEnv{}, dir, 64<<10, 8*segSize, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(1, 1, "a")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	w.close()
	w, err = openWALRun(sysEnv{}, dir, 64<<10, 8*segSize, 0, 0, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	zeros := len(w.zeroBuf)
	w.close()
	t.Logf("after the reopen: zeros %d bytes; after the close: stage %d bytes", zeros, len(w.stage))
	if zeros != 0 {
		t.Errorf("the reopen kept %d bytes of zeros", zeros)
	}
	if w.stage != nil {
		t.Errorf("the close kept the stage's %d bytes", len(w.stage))
	}
}

// A log whose opening fails after it opened a segment gives back the
// segment, its eventfds and its stage (#1132's review). A ring of 1 MiB
// segments holds a record in a segment made read-only: the scan and
// reopen's read of it go on, and its write open of it fails, after the
// eventfds, the stage and the read's descriptor. 32 such opens, each of
// the largest stage, 32 MiB, would leave 1 GiB: past the runtime's own
// growth, its heap collected between them (the scan's buffers), 144 MiB
// in 16.
func TestALogThatFailsInItsReopenLeavesNothing(t *testing.T) {
	was := segSize
	segSize = 1 << 20
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	w, err := openWALRun(sysEnv{}, dir, 64<<10, 8*segSize, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(1, 1, "a")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	w.close()
	seg := segPath(dir, 0)
	if err := os.Chmod(seg, 0o400); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(seg, 0o600) })
	stage := int(maxStage())
	const opens = 32
	runtime.GC()
	fds, size := openFDs(t), procStatus(t, "VmSize")
	var last error
	for i := range opens {
		w, err := openWALRun(sysEnv{}, dir, stage, 8*segSize, 0, 0, uint64(2+i), nil)
		if err == nil {
			w.close()
			t.Fatalf("open %d: the log opened with its segment read-only", i+1)
		}
		last = err
		runtime.GC()
	}
	after, sizeAfter := openFDs(t), procStatus(t, "VmSize")
	t.Logf("%d opens failed (the last: %v): %d descriptors and %d MiB left", opens, last, after-fds, (int64(sizeAfter)-int64(size))>>20)
	if after != fds {
		t.Errorf("%d failed opens left %d descriptors open", opens, after-fds)
	}
	if sizeAfter > size+512<<20 {
		t.Errorf("%d failed opens left the process %d MiB larger (a stage is %d MiB)", opens, (sizeAfter-size)>>20, stage>>20)
	}
}

// A start that fails after its loop was made gives back what it made: its
// store, its rings, its log and its loop's descriptors (#1124, #1132's
// review). Node 1 runs once, which warms the process up, and starts again
// with a metrics set that cannot take its collector, as
// TestAStartThatFailsStopsWhatItStarted does: the start fails at its
// metrics, past every mapping and the loop's epoll and handoff
// descriptors.
func TestAFailedStartLeavesNothingMapped(t *testing.T) {
	taken, err := etcdmetrics.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := newPromHandler(taken, false, nil, nil); err != nil {
		t.Fatal(err)
	}
	fail := false
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) {
			if fail {
				c.Metrics = taken
			}
		}
	})
	_ = tc.client(t).Close()
	tc.stopNode(t, 0)
	// The listeners the harness binds and hands the start stay its own
	// when the start fails (run closes them once it runs, loop.shut):
	// sockets are left out of the count.
	vm, fds := procStatus(t, "VmSize"), openFilesBut(t, "socket:")
	fail = true
	tc.startNode(t, 0)
	err = <-tc.stopped[0]
	tc.cancels[0]()
	tc.cancels[0] = nil
	if err == nil {
		t.Fatal("node 1 started with a metrics set that cannot take its collector")
	}
	vmAfter, fdsAfter := procStatus(t, "VmSize"), openFilesBut(t, "socket:")
	t.Logf("a start failed (%v): the process grew %d MiB, %d descriptors but sockets", err, (int64(vmAfter)-int64(vm))>>20, fdsAfter-fds)
	if vmAfter > vm+1<<30 {
		t.Errorf("a failed start left the process %d MiB larger", (vmAfter-vm)>>20)
	}
	if fdsAfter > fds {
		t.Errorf("a failed start left %d descriptors open", fdsAfter-fds)
	}
}

// openFilesBut is how many descriptors the process holds open, but those
// whose target starts with but.
func openFilesBut(t *testing.T, but string) int {
	t.Helper()
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range ents {
		to, err := os.Readlink("/proc/self/fd/" + e.Name())
		if err == nil && !strings.HasPrefix(to, but) {
			n++
		}
	}
	return n
}
