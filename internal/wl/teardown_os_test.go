//go:build !(sim || simio)

package wl

import (
	"errors"
	"net"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/prometheus/client_golang/prometheus"

	etcdmetrics "github.com/djosh34/tigerstore/internal/metrics"

	"golang.org/x/sys/unix"
)

// mappedNode is a node of sys with a store and its three rings, as run
// makes them, released at the test's end if they are still mapped.
func mappedNode(t *testing.T, sys sysEnv) *node {
	t.Helper()
	st, err := newStoreFor(0, false)
	if err != nil {
		t.Fatal(err)
	}
	n := &node{sys: sys, st: st}
	t.Cleanup(n.release)
	sz := sizeFor(0)
	for _, r := range []**ring{&n.ring, &n.rx, &n.side} {
		if *r, err = newRing(sz.ring); err != nil {
			t.Fatal(err)
		}
	}
	return n
}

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

// A log whose opening fails at its second eventfd closes its first.
// Before, it left it open (#1124). A child takes a descriptor limit that
// refuses the second, which applies to the whole process. A descriptor
// limit needs neither the memory limits' check of the host (limitHost)
// nor their skip of the race build (#1132's re-check). A failure past the
// stage is TestALogThatFailsInItsReopenLeavesNothing's: an address-space
// limit cannot refuse the 32 MiB stage and leave the runtime room, as its
// heap grows by 64 MiB arenas (the coverage job's child ran out of memory
// in the scan, #1132).
func TestALogThatFailsToOpenLeavesNothing(t *testing.T) {
	if os.Getenv(fdLimitChild) != "" {
		failedWALChild(t)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestALogThatFailsToOpenLeavesNothing$", "-test.v")
	cmd.Env = append(os.Environ(), fdLimitChild+"=1")
	out, err := cmd.CombinedOutput()
	ran := false
	for l := range strings.SplitSeq(string(out), "\n") {
		if strings.Contains(l, "descriptor limit: ") {
			t.Log(strings.TrimSpace(l))
			ran = true
		}
	}
	if err != nil || !ran {
		t.Fatalf("the child under the descriptor limit (ran %v): %v\n%s", ran, err, out)
	}
}

// fdLimitChild names TestALogThatFailsToOpenLeavesNothing's child.
const fdLimitChild = "TIGERSTORE_FD_LIMIT_CHILD"

// failedWALChild opens a log under a descriptor limit that refuses its
// second eventfd, and checks that the failed open leaves the process's
// descriptors as they were.
func failedWALChild(t *testing.T) {
	dir := t.TempDir()
	var lim unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &lim); err != nil {
		t.Fatal(err)
	}
	fds := openFDs(t)
	set := unix.Rlimit{Cur: uint64(lowestFreeFD(t)) + 1, Max: lim.Max}
	if err := unix.Setrlimit(unix.RLIMIT_NOFILE, &set); err != nil {
		t.Fatal(err)
	}
	w, err := openWALRun(dir, 64<<10, 0, 0, 0, 0, nil)
	if err := unix.Setrlimit(unix.RLIMIT_NOFILE, &lim); err != nil {
		t.Fatal(err)
	}
	if err == nil {
		w.close()
		t.Fatal("the log opened under the limit")
	}
	after := openFDs(t)
	t.Logf("descriptor limit: its second eventfd refused (%v): %d descriptors left", err, after-fds)
	if after > fds {
		t.Errorf("a failed open left %d descriptors open", after-fds)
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

// Run's return gives back the node's store and rings (release, #1124),
// in every build: the simulator's let go of the process first (Stopping,
// #1130), whose hooks its own tests cover (TestAStoppedWLNodeGivesBackItsStore).
func TestARunsReturnReleasesItsStoreAndRings(t *testing.T) {
	n := mappedNode(t, sysEnv{})
	n.release()
	t.Logf("store closed %v; rings mapped %v, %v, %v", n.st.closed, n.ring.mem != nil, n.rx.mem != nil, n.side.mem != nil)
	if !n.st.closed || n.ring.mem != nil || n.rx.mem != nil || n.side.mem != nil {
		t.Errorf("run's return kept the store or a ring")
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
	w, err := openWALRun(dir, 64<<10, 8*segSize, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(1, 1, "a")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	w.close()
	w, err = openWALRun(dir, 64<<10, 8*segSize, 0, 0, 2, nil)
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
	w, err := openWALRun(dir, 64<<10, 8*segSize, 0, 0, 1, nil)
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
	// Root, or a process with CAP_DAC_OVERRIDE, opens it for writes all
	// the same: the test fails first, and says so (#1132's re-check).
	if f, err := os.OpenFile(seg, os.O_WRONLY, 0); err == nil {
		_ = f.Close()
		t.Fatal("a write open of the read-only segment went through: the test needs a user that file permissions bind, not root or one with CAP_DAC_OVERRIDE")
	}
	stage := int(maxStage())
	const opens = 32
	runtime.GC()
	fds, size := openFDs(t), procStatus(t, "VmSize")
	var last error
	for i := range opens {
		w, err := openWALRun(dir, stage, 8*segSize, 0, 0, uint64(2+i), nil)
		if err == nil {
			w.close()
			t.Fatalf("open %d: the log opened with its segment read-only", i+1)
		}
		// Refused at reopen's write open of the segment, past the stage,
		// and not before it.
		if !errors.Is(err, unix.EACCES) {
			t.Fatalf("open %d failed with %v, want the segment's write open refused (EACCES)", i+1, err)
		}
		last = err
		runtime.GC()
	}
	after, sizeAfter := openFDs(t), procStatus(t, "VmSize")
	t.Logf("%d opens failed (the last: %v): %d descriptors and %d MiB left", opens, last, after-fds, (int64(sizeAfter)-int64(size))>>20)
	if after > fds {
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
// descriptors. The listeners the harness binds and hands the start stay
// its own when the start fails (run closes them once it runs,
// loop.shut): the test closes them, and counts every descriptor (#1132's
// re-check).
func TestAFailedStartLeavesNothingMapped(t *testing.T) {
	taken, err := etcdmetrics.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := newPromHandler(taken, false, nil, nil); err != nil {
		t.Fatal(err)
	}
	fail := false
	var handed []net.Listener
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) {
			if fail {
				c.Metrics = taken
				handed = slices.Concat(c.ClientListeners, c.PeerListeners)
			}
		}
	})
	_ = tc.client(t).Close()
	tc.stopNode(t, 0)
	vm, fds := procStatus(t, "VmSize"), openFDs(t)
	fail = true
	tc.startNode(t, 0)
	select {
	case err = <-tc.stopped[0]:
	case <-time.After(time.Minute):
		tc.cancels[0]()
		err = <-tc.stopped[0]
		t.Fatalf("node 1's start with a metrics set that cannot take its collector ran a minute, until stopped: %v", err)
	}
	tc.cancels[0]()
	tc.cancels[0] = nil
	// At its metrics, past every mapping: an earlier failure tests less.
	if !errors.As(err, new(prometheus.AlreadyRegisteredError)) {
		t.Fatalf("node 1's start failed with %v, want its collector refused (AlreadyRegisteredError)", err)
	}
	for _, ln := range handed {
		_ = ln.Close()
	}
	vmAfter, fdsAfter := procStatus(t, "VmSize"), openFDs(t)
	t.Logf("a start failed (%v): the process grew %d MiB, %d descriptors (its %d listeners closed)", err, (int64(vmAfter)-int64(vm))>>20, fdsAfter-fds, len(handed))
	if vmAfter > vm+1<<30 {
		t.Errorf("a failed start left the process %d MiB larger", (vmAfter-vm)>>20)
	}
	if fdsAfter > fds {
		t.Errorf("a failed start left %d descriptors open", fdsAfter-fds)
	}
}
