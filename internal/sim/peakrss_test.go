//go:build !sim

package sim

import (
	"os"
	"os/exec"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// This file is left out of gosim's translation of the package: a test
// binary that starts a process reaches fork hooks gosim does not have.

// TestChildPeakRSSCountsAChildNotWaitedFor: a child of 64 MiB started and
// not waited for, as the gosim process is until the driver's end. Its
// peak shows in childPeakRSS, and not in RUSAGE_CHILDREN, which counts
// children waited for and read about the driver's own size, as #927's
// 23 MiB did while the gosim process held GBs. RUSAGE_CHILDREN keeps the
// largest child a process ever waited for, so the check runs in a fresh
// process of its own (rssParent): in a test binary shared with tests
// that start larger children, as the coverage job's, it read theirs.
func TestChildPeakRSSCountsAChildNotWaitedFor(t *testing.T) {
	switch os.Getenv("TIGERSTORE_RSS") {
	case "child":
		rssChild()
		return
	case "parent":
		rssParent(t)
		return
	}
	if simrun.InGosim {
		t.Skip("reads the host's /proc")
	}
	out, err := rssRun("parent").CombinedOutput()
	t.Logf("%s", out)
	if err != nil {
		t.Fatalf("the check in a fresh process: %v", err)
	}
}

// rssSize is the child's size.
const rssSize = 64 << 20

// rssRun is this test run again, in a process of its own, as role.
func rssRun(role string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "-test.run=^TestChildPeakRSSCountsAChildNotWaitedFor$", "-test.v")
	cmd.Env = append(os.Environ(), "TIGERSTORE_RSS="+role)
	return cmd
}

// rssChild holds rssSize bytes until it is killed.
func rssChild() {
	b := make([]byte, rssSize)
	for i := range b {
		b[i] = 1
	}
	time.Sleep(30 * time.Second)
	runtime.KeepAlive(b)
}

// rssParent starts a child of rssSize and doesn't wait for it: the
// child's peak must show in childPeakRSS, and not in RUSAGE_CHILDREN.
func rssParent(t *testing.T) {
	cmd := rssRun("child")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	var peak int64
	for range 500 {
		if peak = childPeakRSS(t); peak >= rssSize {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_CHILDREN, &ru); err != nil {
		t.Fatal(err)
	}
	t.Logf("a child of %d MiB not waited for: childPeakRSS %d MiB, RUSAGE_CHILDREN %d MiB", rssSize>>20, peak>>20, ru.Maxrss>>10)
	if peak < rssSize {
		t.Fatalf("childPeakRSS read %d MiB for a child of %d MiB", peak>>20, rssSize>>20)
	}
	if ru.Maxrss<<10 >= rssSize {
		t.Fatalf("RUSAGE_CHILDREN read %d MiB: it counts the child, and the test shows nothing", ru.Maxrss>>10)
	}
}
