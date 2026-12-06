//go:build linux

package main

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// mlockChild names the child process of TestMemoryMlockLocksPagesAsTheyAreTouched.
const mlockChild = "TIGERSTORE_MLOCK_CHILD"

// --memory-mlock locks the node's pages as each is first touched: a
// mapping locked as it is made is not filled, so the store's reservations,
// tens of GiB of address space, take no memory until used. Without
// MCL_ONFAULT, every reservation was filled and locked at its mapping
// (#962's review). The lock applies to the whole process, so a child
// takes it, with mlockFlags but MCL_CURRENT, which the default limit on
// locked memory refuses for the whole process, and maps 4 MiB, which that
// limit takes.
func TestMemoryMlockLocksPagesAsTheyAreTouched(t *testing.T) {
	if os.Getenv(mlockChild) != "" {
		mlockChildRun()
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestMemoryMlockLocksPagesAsTheyAreTouched$")
	cmd.Env = append(os.Environ(), mlockChild+"=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("the child: %v\n%s", err, out)
	}
	line := ""
	for l := range strings.SplitSeq(string(out), "\n") {
		if rest, ok := strings.CutPrefix(l, "mlock: "); ok {
			line = rest
		}
	}
	if skip, ok := strings.CutPrefix(line, "skip "); ok {
		t.Skip(skip)
	}
	grew, err := strconv.Atoi(line)
	if err != nil {
		t.Fatalf("the child said %q\n%s", line, out)
	}
	t.Logf("VmRSS grew %d kB as a 4 MiB mapping was made, locked", grew)
	if grew >= 1024 {
		t.Fatalf("VmRSS grew %d kB as a 4 MiB mapping was made, locked: the lock filled it, want it filled only as touched", grew)
	}
}

// mlockChildRun locks the process, maps 4 MiB, and prints how far VmRSS
// grew, in kB, or why it cannot.
func mlockChildRun() {
	if err := unix.Mlockall(mlockFlags &^ unix.MCL_CURRENT); err != nil {
		_, _ = fmt.Fprintf(os.Stdout, "mlock: skip mlockall: %v\n", err)
		return
	}
	before := vmRSS()
	b, err := unix.Mmap(-1, 0, 4<<20, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS|unix.MAP_NORESERVE)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stdout, "mlock: skip mmap of 4 MiB under the limit on locked memory: %v\n", err)
		return
	}
	after := vmRSS()
	_ = unix.Munmap(b)
	_, _ = fmt.Fprintf(os.Stdout, "mlock: %d\n", after-before)
}

// vmRSS is the process's resident memory in kB.
func vmRSS() int {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for l := range strings.SplitSeq(string(b), "\n") {
		if f := strings.Fields(l); len(f) >= 2 && f[0] == "VmRSS:" {
			n, _ := strconv.Atoi(f[1])
			return n
		}
	}
	return 0
}
