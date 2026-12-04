package wl

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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
	clientv3 "go.etcd.io/etcd/client/v3"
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
// memory is the node's. It runs with the keys in 32 directories, and with
// a directory per key, four deep, whose directories hold more of Go's
// heap than the keys (tree.heapBytes; #1036's Astra review).
func TestATableAtTheLineAndBuffersAtTheirWorstFitTheBudget(t *testing.T) {
	if layout := os.Getenv("WL_LINE_CHILD"); layout != "" {
		lineRSSChild(t, lineLayouts[layout])
		return
	}
	if testing.Short() {
		t.Skip("fills a node's tables to its line, in a process of its own")
	}
	// The node's process is this test binary, built without the race
	// detector: its shadow memory, two or more times what instrumented
	// code touches, the store's mapped tables too, is the detector's, not
	// the node's, which never runs with it, and no part of the budget
	// counts it. Under -race, as CI's test jobs run, the test builds the
	// binary again without it.
	bin := os.Args[0]
	if raceOn {
		bin = filepath.Join(t.TempDir(), "wl.test")
		var flags []string
		for f := range strings.FieldsSeq(os.Getenv("GOFLAGS")) {
			if f != "-race" {
				flags = append(flags, f)
			}
		}
		build := exec.Command("go", "test", "-c", "-o", bin, ".")
		build.Env = append(os.Environ(), "GOFLAGS="+strings.Join(flags, " "))
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("building the test binary without the race detector: %v\n%s", err, out)
		}
	}
	for _, layout := range []string{"shared", "dirs"} {
		t.Run(layout, func(t *testing.T) {
			cmd := exec.Command(bin, "-test.run=^TestATableAtTheLineAndBuffersAtTheirWorstFitTheBudget$", "-test.v", "-test.timeout=10m")
			cmd.Env = append(os.Environ(), "WL_LINE_CHILD="+layout)
			out, err := cmd.CombinedOutput()
			for line := range strings.SplitSeq(string(out), "\n") {
				if strings.Contains(line, "linerss_test.go") {
					t.Log(strings.TrimSpace(line))
				}
			}
			if err != nil {
				t.Fatalf("the node's process: %v", err)
			}
		})
	}
}

// lineLayouts are the node test's keys, the gth client's ith: in 32
// directories, or each in a directory of its own, four deep.
var lineLayouts = map[string]func(g, i int) string{
	"shared": func(g, i int) string { return fmt.Sprintf("/line/%02d/%08d", g, i) },
	"dirs":   func(g, i int) string { return fmt.Sprintf("/t%02d%07d/jobs/batch/shard/record", g, i) },
}

func lineRSSChild(t *testing.T, key func(g, i int) string) {
	var tables, line, alarmLine, slabTop, slabLimit, goLive atomic.Int64
	var rings atomic.Pointer[[][]byte]
	hook := func(n *node, _ uint8, _ []byte) {
		if rings.Load() == nil {
			rings.Store(&[][]byte{n.ring.mem, n.rx.mem, n.side.mem, n.wal.stage})
		}
		tables.Store(n.st.tableBytes())
		line.Store(tablesLineOf(n.st.budget, n.lineFollowers()))
		alarmLine.Store(n.tablesLine())
		slabTop.Store(int64(n.st.slab.top))
		slabLimit.Store(n.st.limit)
		goLive.Store(n.st.goLive)
	}
	testAdmit.Store(&hook)
	t.Cleanup(func() { testAdmit.Store(nil) })
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = lineRSSBudget })
	cli := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	value := strings.Repeat("v", 200)
	// New keys, until the key cap refuses each client.
	var wg sync.WaitGroup
	var keys atomic.Int64
	// The puts sent again after a too-many-requests refusal (putBusy).
	var retries atomic.Int64
	for g := range 32 {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				err := putBusy(ctx, cli, key(g, i), value, &retries)
				switch {
				case err == nil:
					keys.Add(1)
				case errors.Is(err, rpctypes.ErrNoSpace):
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
	// Updates take the tables past the cap, to the alarm's line (#1038):
	// each keeps the state it replaced in the history. The alarm, raised
	// there, refuses them with NOSPACE, which ends the fill.
	var updates atomic.Int64
	for g := range 32 {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil && tables.Load() < alarmLine.Load(); i++ {
				err := putBusy(ctx, cli, key(g, i%1000), value, &retries)
				switch {
				case err == nil:
					updates.Add(1)
				case errors.Is(err, rpctypes.ErrNoSpace):
					return
				default:
					t.Errorf("client %d's update %d: %v", g, i, err)
					return
				}
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	// The tables once the fill ends, looked at on the node's loop: every
	// client's put returned, so every write admitted applied. The admission
	// hook's look came before the last of them applied (#1053's re-check).
	got := make(chan int64, 1)
	loopOf(1).post(func() error {
		got <- loopOf(1).n.st.tableBytes()
		return nil
	})
	filled := <-got
	// The buffers at their worst. What they map, the rings and the WAL's
	// stage: what of it the node's puts left resident, and the rest mapped
	// and written by the test (a node of one uses no peer ring, and no Txn
	// failed, so the side ring stays as mapped). What they hold on Go's
	// heap (worst counts a quarter more of it, for Go to collect in,
	// which Go's memory limit keeps) the test holds on top of what the
	// node's buffers hold now: taken a 256th of the budget at a time, so
	// that each step lowers the slab's limit by far less than the most
	// its top may stand past it (slabSlack). The store lets records go to
	// its limit, and keeps the pages to the slab's top, resident, until
	// the top passes the limit by that much: the slab at its worst too.
	followers := startFollowers(1, false)
	z := sizeFor(lineRSSBudget)
	mapped := z.mapped()
	heap := (z.worst(lineRSSBudget, followers) - mapped) * 4 / 5
	var ringsResident int64
	for _, b := range *rings.Load() {
		ringsResident += residentOf(t, b)
	}
	// A run whose writes went round the rings has them, and the stage,
	// resident whole: nothing of the mapped memory is left to map, and a
	// mapping of no bytes is refused (EINVAL, a dispatched ci's runner on
	// #1036 and #1039).
	var mem []byte
	if rest := mapped - ringsResident; rest > 0 {
		var err error
		if mem, err = unix.Mmap(-1, 0, int(rest), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON); err != nil {
			t.Fatalf("mapping the %d bytes of the buffers' %d mapped that are not resident: %v", rest, mapped, err)
		}
		defer func() { _ = unix.Munmap(mem) }()
	}
	for i := 0; i < len(mem); i += pageSize {
		mem[i] = 1
	}
	var ballast [][]byte
	for held := int64(0); held < heap; {
		step := min(lineRSSBudget/256, heap-held)
		b := make([]byte, step)
		for i := 0; i < len(b); i += 4096 {
			b[i] = 1
		}
		ballast, held = append(ballast, b), held+step
		runtime.GC()
		for i := range 8 {
			putOrRead(ctx, t, cli, key(i%32, i), value, &retries)
		}
		time.Sleep(120 * time.Millisecond)
	}
	var most, anon, file, goMapped, goObjects int64
	deadline := time.Now().Add(20 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		putOrRead(ctx, t, cli, key(i%32, i%1000), value, &retries)
		if a, f := rssParts(t); time.Until(deadline) < 10*time.Second && a > anon {
			anon, file, most = a, f, residentBytes()
			s := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}, {Name: "/memory/classes/heap/objects:bytes"}}
			metrics.Read(s)
			goMapped, goObjects = int64(s[0].Value.Uint64()-s[1].Value.Uint64()), int64(s[2].Value.Uint64())
		}
		time.Sleep(5 * time.Millisecond)
	}
	runtime.KeepAlive(ballast)
	t.Logf("budget %d MiB: %d keys to the cap (tables %d MiB), %d updates to the alarm's line, tables reached %d of the alarm's line %d (the line %d); buffers at their worst: %d MiB mapped (the rings and stage resident %d MiB, the test's %d MiB), %d MiB more on Go's heap; Go's live heap %d MiB, the slab's top %d MiB and limit %d MiB; the most anonymous resident %d KiB (%+d KiB from the budget), of it Go's runtime %d MiB (objects %d MiB); file-backed resident %d MiB, %d MiB resident in all",
		lineRSSBudget>>20, keys.Load(), atCap>>20, updates.Load(), filled, alarmLine.Load(), line.Load(), mapped>>20, ringsResident>>20, int64(len(mem))>>20, heap>>20, goLive.Load()>>20, slabTop.Load()>>20, slabLimit.Load()>>20, anon>>10, (anon-lineRSSBudget)>>10, goMapped>>20, goObjects>>20, file>>20, most>>20)
	t.Logf("the fill's puts were refused as too many requests and sent again %d times", retries.Load())
	// Admission refuses an update whose growth, with the 32 clients'
	// updates in flight, would pass the alarm's line (tablesFull), and the
	// alarm, raised once the next update would pass it (the ruling (a) on
	// #1038), refuses every update from then on: the fill stops within 33
	// updates' history, 56 bytes each, of the line, and never past it.
	// With 32, the alarm's update ahead failed it, 1,834 bytes short, on
	// main too (#1054).
	if short := alarmLine.Load() - filled; short > 33*int64(unsafe.Sizeof(histEnt{})) {
		t.Fatalf("the tables reached %d bytes, %d short of the alarm's line %d, past the 32 updates in flight and the alarm's one ahead", filled, short, alarmLine.Load())
	}
	if filled > alarmLine.Load() {
		t.Fatalf("the tables reached %d bytes, past the alarm's line %d by %d: the refusals came late", filled, alarmLine.Load(), filled-alarmLine.Load())
	}
	// The budget counts what the node maps and allocates, not its
	// binary's pages: the file-backed part is left out.
	if anon > lineRSSBudget {
		t.Errorf("with the tables at the line and the buffers and the slab at their worst, the node's process held %d KiB anonymous resident, past its budget of %d MiB by %d KiB",
			anon>>10, lineRSSBudget>>20, (anon-lineRSSBudget)>>10)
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

// putOrRead puts key, or, once the tables' alarm refuses puts with
// NOSPACE (#1038), reads it, which builds its record in the slab as the
// put kept it there: the node keeps working its slab at its worst.
func putOrRead(ctx context.Context, t *testing.T, cli *clientv3.Client, key, value string, retries *atomic.Int64) {
	t.Helper()
	err := putBusy(ctx, cli, key, value, retries)
	if errors.Is(err, rpctypes.ErrNoSpace) {
		_, err = cli.Get(ctx, key)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// busyFor is how long putBusy sends a write again after etcd's
// too-many-requests refusal before it fails.
const busyFor = 5 * time.Second

// putBusy puts key, and sends it again after etcd's too-many-requests
// refusal, as an application of etcd's must, since clientv3 hands that
// refusal to its caller and sends nothing again; it counts each time in
// retries: #1039
// answers so a write past its member's share in flight, or behind an apply
// lag, and the node test's 32 clients filling a node of one met it
// (#1039's merge with main). A refusal that does not clear within busyFor
// fails the put with its count, so the retry cannot hide one that never
// clears (the manager's condition on #1039).
func putBusy(ctx context.Context, cli *clientv3.Client, key, value string, retries *atomic.Int64) error {
	deadline := time.Now().Add(busyFor)
	for n := 0; ; n++ {
		_, err := cli.Put(ctx, key, value)
		if !errors.Is(err, rpctypes.ErrTooManyRequests) {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s refused as too many requests %d times over %v: %w", key, n+1, busyFor, err)
		}
		retries.Add(1)
		time.Sleep(time.Millisecond)
	}
}
