package wl

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"golang.org/x/sys/unix"
)

// lineRSSBudget is the node test's budget: one node, under the 4 GiB scope
// heavy tests run in on a shared host and a CI runner's memory, with
// tables of tens of MiB at the line, filled in about a minute.
const lineRSSBudget = 256 << 20

// A node whose tables are at the line (tablesLineOf), with its buffers'
// memory at their worst, stays within its budget, as the process's
// anonymous resident memory shows (the manager's ruling C, #1036). Its
// keys fill to the key cap, and updates take the tables past it to the
// line. Then the test maps and writes what of the buffers' mapped memory
// is not resident yet, and holds on Go's heap as much as they hold there
// at their worst, on top of what the node's buffers hold already. The
// node's store sees Go's heap grow and gives back its slab. The node,
// the test's client and Go's runtime must stay within the budget; the
// binary's file-backed pages, which no part of the budget counts, are
// logged apart. It runs in a process of its own, so that the resident
// memory is the node's.
func TestATableAtTheLineAndBuffersAtTheirWorstFitTheBudget(t *testing.T) {
	if os.Getenv("WL_LINE_CHILD") != "" {
		lineRSSChild(t)
		return
	}
	if testing.Short() {
		t.Skip("fills a node's tables to its line, in a process of its own")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestATableAtTheLineAndBuffersAtTheirWorstFitTheBudget$", "-test.v", "-test.timeout=10m")
	cmd.Env = append(os.Environ(), "WL_LINE_CHILD=1")
	out, err := cmd.CombinedOutput()
	for line := range strings.SplitSeq(string(out), "\n") {
		if strings.Contains(line, "linerss_test.go") {
			t.Log(strings.TrimSpace(line))
		}
	}
	if err != nil {
		t.Fatalf("the node's process: %v", err)
	}
}

func lineRSSChild(t *testing.T) {
	var tables, line, slabTop, slabLimit, goLive atomic.Int64
	var rings atomic.Pointer[[][]byte]
	hook := func(n *node, _ uint8, _ []byte) {
		if rings.Load() == nil {
			rings.Store(&[][]byte{n.ring.mem, n.rx.mem, n.side.mem, n.wal.stage})
		}
		tables.Store(n.st.tableBytes())
		line.Store(tablesLineOf(n.st.budget, n.lineFollowers()))
		slabTop.Store(int64(n.st.slab.top))
		slabLimit.Store(n.st.limit)
		goLive.Store(n.st.goLive)
	}
	testAdmit.Store(&hook)
	t.Cleanup(func() { testAdmit.Store(nil) })
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = lineRSSBudget })
	cli := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	value := strings.Repeat("v", 200)
	// New keys, until the key cap refuses each client.
	var wg sync.WaitGroup
	var keys atomic.Int64
	for g := range 32 {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				_, err := cli.Put(ctx, fmt.Sprintf("/line/%02d/%08d", g, i), value)
				switch {
				case err == nil:
					keys.Add(1)
				case errors.Is(err, rpctypes.ErrGRPCNoSpace), strings.Contains(err.Error(), "database space exceeded"):
					return
				default:
					t.Errorf("client %d's put %d: %v", g, i, err)
					return
				}
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	atCap := tables.Load()
	// Updates take the tables past the cap, to the line: each keeps the
	// state it replaced in the history.
	var updates atomic.Int64
	for g := range 32 {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil && tables.Load() < line.Load(); i++ {
				if _, err := cli.Put(ctx, fmt.Sprintf("/line/%02d/%08d", g, i%1000), value); err != nil {
					t.Errorf("client %d's update %d: %v", g, i, err)
					return
				}
				updates.Add(1)
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	// The buffers at their worst. What they map, the rings and the WAL's
	// stage: what of it the node's puts left resident, and the rest mapped
	// and written by the test (a node of one uses no peer ring, and no Txn
	// failed, so the side ring stays as mapped). What they hold on Go's
	// heap (worst counts a quarter more of it, for Go to collect in,
	// which Go's memory limit keeps) the test holds on top of what the
	// node's buffers hold now.
	followers := startFollowers(1, false)
	z := sizeFor(lineRSSBudget)
	mapped := z.mapped()
	heap := (z.worst(lineRSSBudget, followers) - mapped) * 4 / 5
	var ringsResident int64
	for _, b := range *rings.Load() {
		ringsResident += residentOf(t, b)
	}
	mem, err := unix.Mmap(-1, 0, int(mapped-ringsResident), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Munmap(mem) }()
	for i := 0; i < len(mem); i += pageSize {
		mem[i] = 1
	}
	ballast := make([]byte, heap)
	for i := 0; i < len(ballast); i += 4096 {
		ballast[i] = 1
	}
	var most, anon, file, goMapped, goObjects int64
	deadline := time.Now().Add(20 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		if _, err := cli.Put(ctx, fmt.Sprintf("/line/%02d/%08d", i%32, i%1000), value); err != nil {
			t.Fatal(err)
		}
		if a, f := rssParts(t); time.Until(deadline) < 10*time.Second && a > anon {
			anon, file, most = a, f, residentBytes()
			s := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}, {Name: "/memory/classes/heap/objects:bytes"}}
			metrics.Read(s)
			goMapped, goObjects = int64(s[0].Value.Uint64()-s[1].Value.Uint64()), int64(s[2].Value.Uint64())
		}
		time.Sleep(5 * time.Millisecond)
	}
	runtime.KeepAlive(ballast)
	t.Logf("budget %d MiB: %d keys to the cap (tables %d MiB), %d updates to the line, tables %d of %d MiB; buffers at their worst: %d MiB mapped (the rings and stage resident %d MiB, the test's %d MiB), %d MiB more on Go's heap; Go's live heap %d MiB, the slab's top %d MiB and limit %d MiB; the most anonymous resident %d KiB (%+d KiB from the budget), of it Go's runtime %d MiB (objects %d MiB); file-backed resident %d MiB, %d MiB resident in all",
		lineRSSBudget>>20, keys.Load(), atCap>>20, updates.Load(), tables.Load()>>20, line.Load()>>20, mapped>>20, ringsResident>>20, int64(len(mem))>>20, heap>>20, goLive.Load()>>20, slabTop.Load()>>20, slabLimit.Load()>>20, anon>>10, (anon-lineRSSBudget)>>10, goMapped>>20, goObjects>>20, file>>20, most>>20)
	if tables.Load() < line.Load() {
		t.Fatalf("the tables reached %d bytes, short of the line %d", tables.Load(), line.Load())
	}
	// The budget counts what the node maps and allocates, not its
	// binary's pages: the file-backed part is left out. The slab's top may
	// stand past its limit by a 32nd of the budget before shrinkSlab gives
	// it back (topMax), and the test's client shares the process.
	if most := int64(lineRSSBudget + lineRSSBudget/32); anon > most {
		t.Errorf("with the tables at the line and the buffers at their worst, the node's process held %d KiB anonymous resident, past its budget of %d MiB and the slab's 32nd past its limit by %d KiB",
			anon>>10, lineRSSBudget>>20, (anon-most)>>10)
	}
}

// residentOf is how much of b is resident, as mincore says.
func residentOf(t *testing.T, b []byte) int64 {
	t.Helper()
	pages := make([]byte, (len(b)+pageSize-1)/pageSize)
	if _, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)), uintptr(unsafe.Pointer(&pages[0]))); errno != 0 {
		t.Fatal(errno)
	}
	var n int64
	for _, p := range pages {
		if p&1 != 0 {
			n += int64(pageSize)
		}
	}
	return n
}

// rssParts is the process's anonymous and file-backed resident memory, in
// bytes, as /proc/self/status gives them.
func rssParts(t *testing.T) (anon, file int64) {
	t.Helper()
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) != 3 {
			continue
		}
		kb, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil {
			continue
		}
		switch f[0] {
		case "RssAnon:":
			anon = kb << 10
		case "RssFile:":
			file = kb << 10
		}
	}
	return anon, file
}
