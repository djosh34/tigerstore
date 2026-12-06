//go:build linux

package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

// mlockOnFault is Linux's MLOCK_ONFAULT (<linux/mman.h>), which
// golang.org/x/sys v0.47.0 does not name.
const mlockOnFault = 0x01

// --memory-mlock locks the node's pages as each is first touched: a
// mapping locked as it is made is not filled, so the store's reservations,
// tens of GiB of address space, take no memory until used. Without
// MCL_ONFAULT, every reservation was filled and locked at its mapping
// (#962's review). mlockFlags carry it, and MCL_ONFAULT sets a locked
// mapping's VM_LOCKONFAULT, as mlock2's MLOCK_ONFAULT does for one
// mapping: so one mapping locked with MLOCK_ONFAULT, in this process,
// holds no page until touched, and one locked without it holds every
// page. mincore counts the mapping's own pages. Locking one mapping, not
// the process (mlockall), leaves the threads the runtime starts unlocked:
// a child locked with MCL_FUTURE aborted on a thread the runtime started
// after the lock, whose stack the default limit on locked memory did not
// take (#962's ci).
func TestMemoryMlockLocksPagesAsTheyAreTouched(t *testing.T) {
	if mlockFlags&(unix.MCL_CURRENT|unix.MCL_FUTURE|unix.MCL_ONFAULT) != unix.MCL_CURRENT|unix.MCL_FUTURE|unix.MCL_ONFAULT {
		t.Fatalf("mlockFlags are %#x, want MCL_CURRENT|MCL_FUTURE|MCL_ONFAULT", mlockFlags)
	}
	const size = 4 << 20
	lock := func(flags int) []byte {
		t.Helper()
		b, err := unix.Mmap(-1, 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS|unix.MAP_NORESERVE)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = unix.Munlock(b); _ = unix.Munmap(b) })
		// Pages one at a time: a huge page would take 2 MiB at a touch.
		if err := unix.Madvise(b, unix.MADV_NOHUGEPAGE); err != nil {
			t.Fatal(err)
		}
		_, _, e := unix.Syscall(unix.SYS_MLOCK2, uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)), uintptr(flags))
		switch {
		case e == unix.EPERM || e == unix.ENOMEM || e == unix.EAGAIN:
			// The system's limit on locked memory, below 4 MiB.
			t.Skipf("mlock2 of 4 MiB: %v", e)
		case e != 0:
			t.Fatalf("mlock2 of 4 MiB with flags %#x: %v", flags, e)
		}
		return b
	}
	resident := func(b []byte) int {
		t.Helper()
		vec := make([]byte, len(b)/os.Getpagesize())
		if _, _, e := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)), uintptr(unsafe.Pointer(&vec[0]))); e != 0 {
			t.Fatal(e)
		}
		n := 0
		for _, v := range vec {
			n += int(v & 1)
		}
		return n
	}
	pages := size / os.Getpagesize()
	onFault := lock(mlockOnFault)
	if got := resident(onFault); got != 0 {
		t.Fatalf("a 4 MiB mapping locked on fault holds %d of its %d pages before any is touched, want none", got, pages)
	}
	onFault[0] = 1
	if got := resident(onFault); got != 1 {
		t.Fatalf("a 4 MiB mapping locked on fault holds %d pages after one was touched, want 1", got)
	}
	if err := unix.Munlock(onFault); err != nil {
		t.Fatal(err)
	}
	// The control: locked without it, the mapping is filled at once.
	if got := resident(lock(0)); got != pages {
		t.Fatalf("a 4 MiB mapping locked at once holds %d of its %d pages, want all: the count shows nothing", got, pages)
	}
}

// start locks with mlockFlags, whose MCL_ONFAULT the test above covers: a start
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
