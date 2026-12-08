//go:build !sim

package sim

import (
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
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
	out, err := rssRun("TestChildPeakRSSCountsAChildNotWaitedFor", "parent").CombinedOutput()
	t.Logf("%s", out)
	if err != nil {
		t.Fatalf("the check in a fresh process: %v", err)
	}
}

// rssSize is the child's size.
const rssSize = 64 << 20

// rssRun is test run again, in a process of its own, as role.
func rssRun(test, role string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "-test.run=^"+test+"$", "-test.v")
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
	cmd := rssRun("TestChildPeakRSSCountsAChildNotWaitedFor", "child")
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

// A child killed and reaped, as an OOM kill or the wall limit leaves the
// gosim process, has left /proc, and childPeakRSS reads nothing of it:
// gosimPeakRSS takes RUSAGE_CHILDREN's figure then, which counts it
// (#983's review). The check runs in a fresh process, as the test above
// does: in the coverage job's binary, childPeakRSS saw other tests'
// children still running (1863 MiB).
func TestGosimPeakRSSCountsAReapedChild(t *testing.T) {
	const test = "TestGosimPeakRSSCountsAReapedChild"
	switch os.Getenv("TIGERSTORE_RSS") {
	case "child":
		rssChild()
		return
	case "parent":
		reapedParent(t, test)
		return
	}
	out, err := rssRun(test, "parent").CombinedOutput()
	t.Logf("%s", out)
	if err != nil {
		t.Fatalf("the check in a fresh process: %v", err)
	}
}

// reapedParent starts a child of rssSize, kills it once it holds that, and
// reaps it: childPeakRSS no longer sees it, and gosimPeakRSS still counts
// it.
func reapedParent(t *testing.T, test string) {
	cmd := rssRun(test, "child")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	for range 500 {
		if childPeakRSS(t) >= rssSize {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	if got := childPeakRSS(t); got >= rssSize {
		t.Fatalf("childPeakRSS still reads %d MiB of a reaped child: the test shows nothing", got>>20)
	}
	if got := gosimPeakRSS(t); got < rssSize {
		t.Fatalf("gosimPeakRSS read %d MiB after a child of %d MiB was killed and reaped", got>>20, rssSize>>20)
	}
	// The line gives the two figures apart (#927).
	running, reaped := gosimPeaks(t)
	if line := peakRSSLine(t); !strings.Contains(line, fmt.Sprintf("(%d MiB of a child that runs now, its VmHWM; %d MiB of the children reaped, RUSAGE_CHILDREN)", running>>20, reaped>>20)) {
		t.Fatalf("the peak's line does not give its two figures, %d and %d MiB: %s", running>>20, reaped>>20, line)
	}
	t.Logf("a child of %d MiB killed and reaped: %s", rssSize>>20, peakRSSLine(t))
}
