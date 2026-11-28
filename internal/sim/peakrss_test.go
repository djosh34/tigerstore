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
// 23 MiB did while the gosim process held GBs.
func TestChildPeakRSSCountsAChildNotWaitedFor(t *testing.T) {
	const size = 64 << 20
	if os.Getenv("TIGERSTORE_RSS_CHILD") != "" {
		b := make([]byte, size)
		for i := range b {
			b[i] = 1
		}
		time.Sleep(30 * time.Second)
		runtime.KeepAlive(b)
		return
	}
	if simrun.InGosim {
		t.Skip("reads the host's /proc")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestChildPeakRSSCountsAChildNotWaitedFor$")
	cmd.Env = append(os.Environ(), "TIGERSTORE_RSS_CHILD=1")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	var peak int64
	for range 500 {
		if peak = childPeakRSS(t); peak >= size {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_CHILDREN, &ru); err != nil {
		t.Fatal(err)
	}
	t.Logf("a child of %d MiB not waited for: childPeakRSS %d MiB, RUSAGE_CHILDREN %d MiB", size>>20, peak>>20, ru.Maxrss>>10)
	if peak < size {
		t.Fatalf("childPeakRSS read %d MiB for a child of %d MiB", peak>>20, size>>20)
	}
	if ru.Maxrss<<10 >= size {
		t.Fatalf("RUSAGE_CHILDREN read %d MiB: it counts the child, and the test shows nothing", ru.Maxrss>>10)
	}
}
