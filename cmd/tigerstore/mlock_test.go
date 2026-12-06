//go:build linux

package main

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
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
	if bad, ok := strings.CutPrefix(line, "error "); ok {
		t.Fatalf("the child: %s", bad)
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
	// Only the system's limits skip: a lock it refuses (EPERM, ENOMEM) or
	// a mapping past the limit on locked memory (EAGAIN). Bad flags, or no
	// measure, fail (#962's re-check).
	limited := func(err error) bool {
		return errors.Is(err, unix.EPERM) || errors.Is(err, unix.ENOMEM) || errors.Is(err, unix.EAGAIN)
	}
	// The threads the runtime takes come before the lock: under
	// MCL_FUTURE a thread started after it locks its stack, 8 MiB with
	// cgo, past the default limit on locked memory, and the child aborted
	// on any thread the runtime started then, as after it printed its
	// result (#962's dispatched ci). Threads started and let go here stay
	// idle, for the runtime to take again.
	spareThreads(32)
	if err := unix.Mlockall(mlockFlags &^ unix.MCL_CURRENT); err != nil {
		verdict := "error"
		if limited(err) {
			verdict = "skip"
		}
		_, _ = fmt.Fprintf(os.Stdout, "mlock: %s mlockall: %v\n", verdict, err)
		return
	}
	before := vmRSS()
	b, err := unix.Mmap(-1, 0, 4<<20, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS|unix.MAP_NORESERVE)
	if err != nil {
		verdict := "error"
		if limited(err) {
			verdict = "skip"
		}
		_, _ = fmt.Fprintf(os.Stdout, "mlock: %s mmap of 4 MiB under the limit on locked memory: %v\n", verdict, err)
		return
	}
	after := vmRSS()
	if before < 0 || after < 0 {
		_, _ = fmt.Fprintf(os.Stdout, "mlock: error no VmRSS in /proc/self/status\n")
		return
	}
	_ = unix.Munmap(b)
	// The runtime takes threads after the lock too, from the idle ones:
	// the child takes 8 at once here, every run.
	spareThreads(8)
	_, _ = fmt.Fprintf(os.Stdout, "mlock: %d\n", after-before)
	// At once, before anything else the runtime might start.
	os.Exit(0)
}

// spareThreads has the runtime run n threads at once, each held by a
// goroutine, then lets them go: they stay, idle, for it to take again.
func spareThreads(n int) {
	held, release := make(chan struct{}, n), make(chan struct{})
	var done sync.WaitGroup
	for range n {
		done.Go(func() {
			runtime.LockOSThread()
			held <- struct{}{}
			<-release
			runtime.UnlockOSThread()
		})
	}
	for range n {
		<-held
	}
	close(release)
	done.Wait()
}

// vmRSS is the process's resident memory in kB, -1 if it cannot be read.
func vmRSS() int {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return -1
	}
	for l := range strings.SplitSeq(string(b), "\n") {
		if f := strings.Fields(l); len(f) >= 2 && f[0] == "VmRSS:" {
			n, err := strconv.Atoi(f[1])
			if err != nil {
				return -1
			}
			return n
		}
	}
	return -1
}

// start locks with mlockFlags, the flags the test above covers: a start
// that named its own flags would pass it (#962's re-check).
func TestStartLocksWithMlockFlags(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "main.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var start *ast.FuncDecl
	for _, d := range f.Decls {
		if fn, ok := d.(*ast.FuncDecl); ok && fn.Name.Name == "start" && fn.Recv == nil {
			start = fn
		}
	}
	if start == nil {
		t.Fatal("main.go has no func start")
	}
	var calls, flagged int
	// In start itself, where --memory-mlock locks: a call elsewhere, as in
	// a helper start does not call, locks nothing (#962's second re-check).
	ast.Inspect(start.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Mlockall" {
			calls++
			if len(call.Args) == 1 {
				if id, ok := call.Args[0].(*ast.Ident); ok && id.Name == "mlockFlags" {
					flagged++
				}
			}
		}
		return true
	})
	if calls == 0 || flagged != calls {
		t.Fatalf("start calls Mlockall %d times, %d of them with mlockFlags; want every call with it", calls, flagged)
	}
}
