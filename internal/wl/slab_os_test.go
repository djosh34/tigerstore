//go:build !(sim || simio)

package wl

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	pb "go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sys/unix"
)

// A budget past 24 GiB reserves a slab of twice its size, so the store
// keeps records up to the budget's limit, not up to half a slab of a
// fixed 48 GiB: a budget of 64 GiB kept at most 24 GiB of records (#778).
// The limit leaves the slab's slack out (slabSlack, #1036).
func TestALargeBudgetKeepsRecordsPastHalfTheFixedSlab(t *testing.T) {
	for _, budget := range []int64{1 << 30, 32 << 30, 64 << 30, 128 << 30} {
		st, err := newStoreFor(budget, false)
		if err != nil {
			t.Fatal(err)
		}
		st.setBudget(budget, 0)
		want := st.budget - st.goNeed() - (st.outside() - int64(st.slab.top)) - slabSlack(st.budget)
		t.Logf("budget %d GiB: a slab of %d GiB, a limit of %d MiB", budget>>30, len(st.slab.mem)>>30, st.limit>>20)
		if st.limit != want {
			t.Errorf("budget %d GiB: the records' limit is %d MiB, half a slab of %d GiB, not the %d MiB the budget leaves them", budget>>30, st.limit>>20, len(st.slab.mem)>>30, want>>20)
		}
		if err := st.close(); err != nil {
			t.Fatal(err)
		}
	}
}

// A slab that lets go of every record gives every page it held back to
// the system, a step a turn, as its top comes down to its bottom (#962's
// review): from byte 64, not a page, madvise failed, the pages stayed
// resident, and the store counted none of them. Its free lists start
// again empty: a head left from before named a slot far past the new top,
// which the next allocation of its class handed out, and the slots the top
// grew to after would have taken the same bytes again (#962's review).
func TestAnEmptiedSlabGivesItsPagesBack(t *testing.T) {
	s, err := newSlab(64 << 20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unixMunmap(s.mem) })
	var offs []uint64
	for s.top < 32<<20 {
		off, err := s.alloc(64 << 10)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 64<<10; i += pageSize {
			s.mem[int(off)+i] = 1
		}
		offs = append(offs, off)
	}
	top := s.top
	for _, off := range offs {
		s.free(off, 64<<10)
	}
	s.shrink(pageSize)
	if s.top != minClass || s.resident() != top {
		t.Fatalf("an emptied slab's top is at %d, and it counts %d bytes resident, want %d and %d until it gives them back", s.top, s.resident(), minClass, top)
	}
	if s.heads != [classes]uint64{} {
		t.Fatal("an emptied slab keeps its free lists")
	}
	// A record taken after the shrink lies in the page the top is in,
	// which no step gives back: the steps zeroed it otherwise (#962's
	// re-check).
	rec, err := s.alloc(100)
	if err != nil || rec != minClass {
		t.Fatalf("the shrunk slab's first slot is at %d (%v), want %d", rec, err, minClass)
	}
	copy(s.mem[rec:rec+100], strings.Repeat("r", 100))
	for s.giveBack(slabDropStep) > 0 {
	}
	if got := string(s.mem[rec : rec+100]); got != strings.Repeat("r", 100) {
		t.Fatalf("the record taken after the shrink reads %q after the pages went back", got[:8])
	}
	s.free(rec, 100)
	// Past the page its top, at its bottom, lies in.
	if r := residentPages(t, s.mem[pageSize:top]); r != 0 || s.held != 0 {
		t.Fatalf("an emptied slab keeps %d of its %d pages past its first resident, %d bytes held", r, top/pageSize-1, s.held)
	}
	// A trim that left pages held, and a slot the top grew to over them:
	// the steps give back only what lies past the new top.
	s2, err := newSlab(64 << 20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unixMunmap(s2.mem) })
	keep, err := s2.alloc(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	var gone []uint64
	for s2.top < 32<<20 {
		off, err := s2.alloc(1 << 20)
		if err != nil {
			t.Fatal(err)
		}
		gone = append(gone, off)
	}
	for _, off := range gone {
		s2.free(off, 1<<20)
	}
	to := (slotEnd(keep, 1<<20) + pageSize - 1) &^ (pageSize - 1)
	s2.shrink(to)
	grown, err := s2.alloc(4 << 20)
	if err != nil || slotEnd(grown, 4<<20) <= to {
		t.Fatalf("a slot after the trim at %d (%v) is not past the trim's point %d", grown, err, to)
	}
	copy(s2.mem[grown:grown+4<<20], strings.Repeat("g", 4<<20))
	for s2.giveBack(slabDropStep) > 0 {
	}
	if got := s2.mem[grown : grown+4<<20]; string(got) != strings.Repeat("g", 4<<20) {
		t.Fatal("the slot the top grew to over the held pages lost its bytes as they went back")
	}
}

// residentPages is how many of b's pages are resident.
func residentPages(t *testing.T, b []byte) int {
	t.Helper()
	vec := make([]byte, (len(b)+pageSize-1)/pageSize)
	if _, _, e := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)), uintptr(unsafe.Pointer(&vec[0]))); e != 0 {
		t.Fatal(e)
	}
	n := 0
	for _, v := range vec {
		n += int(v & 1)
	}
	return n
}

// An emptied slab gives its pages back a step a turn, slabDropStep at
// most: at once, a slab emptied after its records changed size gave back
// nearly all of it in one call on the loop, some 29 ms a GiB on one host,
// about 3 s for a 128 GiB budget (#962's review). The log gives each
// step's time on this host.
func TestAnEmptiedSlabGivesItsPagesBackInSteps(t *testing.T) {
	const size = 3*slabDropStep + slabDropStep/2
	s, err := newSlab(2 * size)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unixMunmap(s.mem) })
	var offs []uint64
	for s.top < size {
		off, err := s.alloc(1 << 20)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 1<<20; i += pageSize {
			s.mem[int(off)+i] = 1
		}
		offs = append(offs, off)
	}
	top := s.top
	for _, off := range offs {
		s.free(off, 1<<20)
	}
	s.shrink(pageSize)
	steps := 0
	for {
		held := s.held
		start := time.Now()
		given := s.giveBack(slabDropStep)
		took := time.Since(start)
		steps++
		// The page the top lies in stays.
		gave := held - max(s.held, (s.top+pageSize-1)&^(pageSize-1))
		more := s.giving()
		if given != gave && (given != 0 || gave > pageSize) {
			t.Fatalf("step %d reports %d bytes given back, but %d went", steps, given, gave)
		}
		t.Logf("step %d: gave back %d MiB in %v", steps, gave>>20, took)
		if gave > slabDropStep+pageSize {
			t.Fatalf("step %d gave back %d MiB, past the step's %d MiB", steps, gave>>20, slabDropStep>>20)
		}
		if !more {
			break
		}
	}
	if r := residentPages(t, s.mem[pageSize:top]); r != 0 || steps < size/slabDropStep {
		t.Fatalf("after %d steps, %d of %d pages past the first are resident", steps, r, top/pageSize-1)
	}
}

// Pages the system refuses to take back, locked ones before Linux 5.18,
// stay counted as the slab's: a trim lowered its top and the store counted
// none of them, though they stayed resident, and an emptied slab uncounted
// even those below the trim's point (#962's review, #1117). No turn tries
// them again.
func TestARefusedDropStaysCounted(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	drop, calls := slabDrop, 0
	slabDrop = func([]byte) bool { calls++; return false }
	t.Cleanup(func() { slabDrop = drop })
	for i := range 64 {
		putValue(t, st, l, fmt.Sprintf("/k/%02d", i), strings.Repeat("v", 64<<10))
	}
	top := st.slab.top
	before := st.outside()
	for i := range st.keys[:st.nkeys] {
		if k := &st.keys[i]; k.rec != 0 {
			st.slab.free(k.rec, int(k.rlen))
			k.rec, k.rlen = 0, 0
		}
	}
	st.slab.shrink(pageSize)
	if gave := st.slab.giveBack(slabDropStep); gave != 0 || st.slab.giving() || !st.slab.refused {
		t.Fatalf("a refused drop gave back %d bytes, left more to give back (%v), refused %v", gave, st.slab.giving(), st.slab.refused)
	}
	st.slab.giveBack(slabDropStep)
	if calls != 1 {
		t.Fatalf("the system was asked %d times to take the refused pages, want once", calls)
	}
	if st.slab.resident() != top || st.outside() != before {
		t.Fatalf("after a refused drop the slab counts %d bytes, the store %d outside its heap, want %d and %d as before", st.slab.resident(), st.outside(), top, before)
	}
}

// A store whose doubled slab the system refuses, as under an address-space
// limit (ulimit -v), takes the largest of its halves it maps, down to the
// fixed 48 GiB: a node at a 64 GiB budget under a 96 GiB limit failed at
// its start, where it ran before the slab was doubled (#962's review).
func TestARefusedSlabTakesASmallerOne(t *testing.T) {
	mapped := mapSlab
	mapSlab = func(n int) (*slab, error) {
		if n > 64<<30 {
			return nil, fmt.Errorf("mmap %d bytes: %w", n, unix.ENOMEM)
		}
		return mapped(n)
	}
	t.Cleanup(func() { mapSlab = mapped })
	st, err := newStoreFor(128<<30, false)
	if err != nil {
		t.Fatalf("a store of a 128 GiB budget, its 256 GiB slab refused: %v", err)
	}
	t.Cleanup(func() { _ = st.close() })
	st.setBudget(128<<30, 0)
	if len(st.slab.mem) != 64<<30 || st.limit > int64(len(st.slab.mem))/2 {
		t.Fatalf("its slab is %d GiB, its records' limit %d MiB, want 64 GiB and at most half", len(st.slab.mem)>>30, st.limit>>20)
	}
}

// A node's store sizes its slab from its budget, at its start and when it
// installs a snapshot, but for a node whose pages are locked
// (--memory-mlock), which keeps the fixed 48 GiB: the kernel counts each
// locked reservation whole against the limit on locked memory (#962's
// ruling on its review's finding 1).
func TestANodesSlabIsSizedFromItsBudgetUnlessLocked(t *testing.T) {
	const budget = 32 << 30
	for _, locked := range []bool{false, true} {
		want := map[bool]int{false: 64 << 30, true: slabBytes}[locked]
		t.Run(fmt.Sprintf("locked %v", locked), func(t *testing.T) {
			// At the start.
			loopOf := watchLoops(t)
			tc := newTestClusterOf(t, 1, func(tc *testCluster) {
				tc.config = func(c *Config) { c.MemoryBudget, c.MemoryMlock = budget, locked }
			})
			// A node that served a read has set its loop up: the loop is
			// told to the test before its eventfd, and a post to it before
			// that raced with its start (#962's CI).
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			c := tc.rawClient(t, tc.endpoints[0])
			for {
				if _, err := c.Get(ctx, "/k"); err == nil {
					break
				} else if ctx.Err() != nil {
					t.Fatalf("the node serves no read 30 s after its start: %v", err)
				}
				time.Sleep(10 * time.Millisecond)
			}
			l := loopOf(tc.ids[0])
			var got int
			if !onLoop(l, func() { got = len(l.n.st.slab.mem) }) {
				t.Fatal("the node's loop ran nothing posted")
			}
			if got != want {
				t.Errorf("at its start, a node of a 32 GiB budget, locked %v, has a slab of %d GiB, want %d", locked, got>>30, want>>30)
			}
			// At an install.
			n, nl := ckptNode(t)
			t.Cleanup(func() { _ = n.st.close() })
			putValue(t, n.st, nl, "/snap/k", "v")
			writeCkptAt(t, n, 7)
			b, err := os.ReadFile(filepath.Join(n.ckptDir, ckptName(7)))
			if err != nil {
				t.Fatal(err)
			}
			recv := filepath.Join(t.TempDir(), "received")
			if err := os.WriteFile(recv, b, 0o600); err != nil {
				t.Fatal(err)
			}
			m, _ := ckptNode(t)
			if m.wal, err = openWAL(t.TempDir(), sizeFor(0).stage, 0, 0, nil); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(m.wal.close)
			m.st.setBudget(budget, 0)
			m.st.locked = locked
			sn := &pb.Snapshot{Data: []byte(recv), Metadata: &pb.SnapshotMetadata{Index: new(uint64(9)), Term: new(uint64(1)), ConfState: m.confState}}
			if err := m.installSnapshot(sn); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.st.close() })
			if got := len(m.st.slab.mem); got != want || m.st.locked != locked {
				t.Errorf("after an install, a node of a 32 GiB budget, locked %v, has a slab of %d GiB (locked %v), want %d", locked, got>>30, m.st.locked, want>>30)
			}
		})
	}
}

// forceLimit sets the store's Go heap so that its budget leaves the
// records limit bytes, past its slack (relimit).
func forceLimit(st *store, limit int64) {
	rest := st.budget - (st.outside() - int64(st.slab.resident())) - slabSlack(st.budget) - limit
	st.goLive = rest * 4 / 5
	st.relimit()
}

// A trim's pages that wait to go back, or that the system refused, are
// already resident: a record placed in them costs no more memory, and
// letting one go frees none. The records' limit left them out, so a trim
// at a budget past 8 GiB, whose pages go back over turns, let go of every
// record the next turn, and a node whose drops were refused cached no
// record again (#962's re-check).
func TestHeldPagesLeaveTheRecordsLimitAlone(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused %v", refused), func(t *testing.T) {
			st, l := newTestStore(t)
			t.Cleanup(func() { _ = st.close() })
			if refused {
				drop := slabDrop
				slabDrop = func([]byte) bool { return false }
				t.Cleanup(func() { slabDrop = drop })
			}
			st.setBudget(16<<30, 0)
			forceLimit(st, 16<<20)
			for i := range 160 {
				putValue(t, st, l, fmt.Sprintf("/k/%03d", i), strings.Repeat("v", 64<<10))
			}
			used, limit := st.slab.used, st.limit
			if used > limit {
				t.Fatalf("160 records of 64 KiB take %d KiB, past the limit of %d KiB: the test shows nothing", used>>10, limit>>10)
			}
			// Slots past the top's bound, freed: a trim brings it down.
			var slots []uint64
			for int64(st.slab.top) <= st.topMax()+64<<20 {
				off, err := st.slab.alloc(1 << 20)
				if err != nil {
					t.Fatal(err)
				}
				slots = append(slots, off)
			}
			for _, off := range slots {
				st.slab.free(off, 1<<20)
			}
			evictions := st.evictions
			for turn := range 4 {
				st.newTurn()
				st.keepWithin()
				if st.slab.used != used || st.evictions != evictions {
					t.Fatalf("turn %d: the records hold %d KiB, %d let go, with %d MiB held past the top, a limit of %d KiB; want %d KiB, none let go", turn, st.slab.used>>10, st.evictions-evictions, (st.slab.resident()-st.slab.top)>>20, st.limit>>10, used>>10)
				}
			}
			if st.shrinks == 0 || refused != st.slab.refused {
				t.Fatalf("%d trims, refused %v: the test shows nothing", st.shrinks, st.slab.refused)
			}
			// More records still fit, though the pages stay held.
			for i := range 40 {
				putValue(t, st, l, fmt.Sprintf("/m/%03d", i), strings.Repeat("v", 64<<10))
			}
			st.newTurn()
			st.keepWithin()
			if st.slab.used <= used || st.evictions != evictions {
				t.Fatalf("40 more records: the records hold %d KiB, %d let go; want more than %d KiB, none let go", st.slab.used>>10, st.evictions-evictions, used>>10)
			}
		})
	}
}

// The slab gives back slabDropStep a turn of the loop at most, whatever
// number of applies the turn ends: each apply's keepWithin gave back a
// step, and a turn of many applies gave back many (#962's re-check). An
// idle loop turns again at once while pages wait (idleTrim).
func TestASlabGivesBackAStepATurn(t *testing.T) {
	st, _ := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	st.setBudget(16<<30, 0)
	var slots []uint64
	for st.slab.top < 4*slabDropStep {
		off, err := st.slab.alloc(1 << 20)
		if err != nil {
			t.Fatal(err)
		}
		slots = append(slots, off)
	}
	for _, off := range slots {
		st.slab.free(off, 1<<20)
	}
	st.slab.shrink(pageSize)
	held := st.slab.resident()
	if !st.idleTrim() {
		t.Fatal("an idle loop waits with pages to give back")
	}
	st.newTurn()
	for range 3 {
		st.keepWithin() // three applies in one turn
	}
	if gave := held - st.slab.resident(); gave > slabDropStep {
		t.Fatalf("one turn of three applies gave back %d MiB, past the turn's %d MiB", gave>>20, slabDropStep>>20)
	}
	for range 8 {
		st.newTurn()
		st.keepWithin()
	}
	if st.slab.giving() || st.idleTrim() {
		t.Fatalf("after 9 turns the slab still has %d MiB to give back", (st.slab.resident()-st.slab.top)>>20)
	}
}

// A budget past 64 TiB asks for the whole address space for its slab,
// which the system then refuses down to what it maps: the doubling wrapped
// past 2^62 and gave the fixed 48 GiB (#962's re-check).
func TestAHugeBudgetsSlabDoesNotWrap(t *testing.T) {
	for _, budget := range []int64{1<<62 + 1, 1<<63 - 1} {
		if got := slabFor(budget, false); got != 128<<40 {
			t.Errorf("a budget of %d asks a slab of %d GiB, want 128 TiB", budget, got>>30)
		}
	}
}

// rlimitChild names the child process of TestAStoreUnderAnAddressLimitStarts.
const rlimitChild = "TIGERSTORE_RLIMIT_AS_CHILD"

// A node's store under an address-space limit (ulimit -v) starts, with
// the fixed slab, and leaves room for the rings and the stage the start
// maps after it (#962's re-check). 81 GiB past the process's size: the
// doubled 64 GiB slab of a 32 GiB budget fit, mapped before the history,
// and the history's mapping failed the start. 64 MiB past the whole store
// with the doubled slab, 84,488 MiB: the store fit, and the rings did not.
// A child takes the limits, which apply to the whole process.
func TestAStoreUnderAnAddressLimitStarts(t *testing.T) {
	if raceOn {
		t.Skip("the race detector's shadow memory takes terabytes of address space, past any such limit")
	}
	if os.Getenv(rlimitChild) != "" {
		rlimitChildRun(t)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestAStoreUnderAnAddressLimitStarts$", "-test.v")
	cmd.Env = append(os.Environ(), rlimitChild+"=1")
	out, err := cmd.CombinedOutput()
	starts := 0
	for l := range strings.SplitSeq(string(out), "\n") {
		if strings.Contains(l, "address limit:") {
			t.Log(strings.TrimSpace(l))
		}
		if strings.Contains(l, "address limit:") && strings.Contains(l, "a store with a slab of") {
			starts++
		}
	}
	if err != nil {
		t.Fatalf("the child under the address-space limit: %v\n%s", err, out)
	}
	// The race build is the only skip: a child that ran no test, or
	// skipped, says nothing of the limits (#962's ruling on this test's CI
	// evidence).
	if starts != 2 {
		t.Fatalf("the child under the address-space limit started %d stores of 2\n%s", starts, out)
	}
}

// rlimitChildRun takes an address-space limit of 81 GiB past the process's
// size and makes a store for a 32 GiB budget, and the start's rings.
func rlimitChildRun(t *testing.T) {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatal(err)
	}
	var size uint64
	for l := range strings.SplitSeq(string(b), "\n") {
		if f := strings.Fields(l); len(f) >= 2 && f[0] == "VmSize:" {
			kb, err := strconv.ParseUint(f[1], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			size = kb << 10
		}
	}
	if size == 0 {
		t.Fatal("no VmSize in /proc/self/status")
	}
	var lim unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_AS, &lim); err != nil {
		t.Fatal(err)
	}
	const budget = 32 << 30
	for _, past := range []uint64{81 << 30, 84488<<20 + 64<<20} {
		lim.Cur = size + past
		if err := unix.Setrlimit(unix.RLIMIT_AS, &lim); err != nil {
			t.Fatal(err)
		}
		st, err := newStoreFor(budget, false)
		if err != nil {
			t.Fatalf("address limit: a store of a 32 GiB budget, %d MiB past %d MiB: %v", past>>20, size>>20, err)
		}
		rings, err := mmapBytes(int(sizeFor(budget).mapped()))
		if err != nil {
			t.Fatalf("address limit: %d MiB past %d MiB: the start's rings and stage after a store with a slab of %d GiB: %v", past>>20, size>>20, len(st.slab.mem)>>30, err)
		}
		_ = unixMunmap(rings)
		t.Logf("address limit: %d MiB past %d MiB: a store with a slab of %d GiB, and the start's %d MiB of rings", past>>20, size>>20, len(st.slab.mem)>>30, sizeFor(budget).mapped()>>20)
		if err := st.close(); err != nil {
			t.Fatal(err)
		}
	}
}

// logShell is a shell that keeps what the node logs, and does nothing else
// an install asks of it.
type logShell struct {
	shell
	mu  sync.Mutex
	out bytes.Buffer
}

func (s *logShell) logf(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fmt.Fprintf(&s.out, format+"\n", args...)
}

func (s *logShell) membersChanged() {}

// A node whose slab the system maps smaller than its budget asks logs it,
// with what that leaves of its records, at its start and when it installs
// a snapshot: at its start it logged through a shell it did not have yet,
// and an install, where the old store still mapped leaves less room, did
// not log (#962's re-check).
func TestASmallerSlabIsLogged(t *testing.T) {
	const budget = 32 << 30
	mapped := mapSlab
	mapSlab = func(n int) (*slab, error) {
		if n > slabBytes {
			return nil, fmt.Errorf("mmap %d bytes: %w", n, unix.ENOMEM)
		}
		return mapped(n)
	}
	t.Cleanup(func() { mapSlab = mapped })
	want := "the system maps a slab of 49152 MiB, not the 65536 MiB the budget asks"
	// At the start.
	var mu sync.Mutex
	var out bytes.Buffer
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) {
			c.MemoryBudget = budget
			c.Logger = log.New(writerFunc(func(p []byte) (int, error) {
				mu.Lock()
				defer mu.Unlock()
				return out.Write(p)
			}), "", 0)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := tc.rawClient(t, tc.endpoints[0])
	for {
		if _, err := c.Get(ctx, "/k"); err == nil {
			break
		} else if ctx.Err() != nil {
			t.Fatalf("the node serves no read 30 s after its start: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	logged := strings.Contains(out.String(), want)
	mu.Unlock()
	if !logged {
		t.Errorf("a node whose 64 GiB slab was refused logged no %q at its start", want)
	}
	// At an install.
	n, nl := ckptNode(t)
	t.Cleanup(func() { _ = n.st.close() })
	putValue(t, n.st, nl, "/snap/k", "v")
	writeCkptAt(t, n, 7)
	b, err := os.ReadFile(filepath.Join(n.ckptDir, ckptName(7)))
	if err != nil {
		t.Fatal(err)
	}
	recv := filepath.Join(t.TempDir(), "received")
	if err := os.WriteFile(recv, b, 0o600); err != nil {
		t.Fatal(err)
	}
	m, _ := ckptNode(t)
	sh := &logShell{}
	m.shell = sh
	if m.wal, err = openWAL(t.TempDir(), sizeFor(0).stage, 0, 0, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.wal.close)
	m.st.setBudget(budget, 0)
	sn := &pb.Snapshot{Data: []byte(recv), Metadata: &pb.SnapshotMetadata{Index: new(uint64(9)), Term: new(uint64(1)), ConfState: m.confState}}
	if err := m.installSnapshot(sn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.st.close() })
	sh.mu.Lock()
	logged = strings.Contains(sh.out.String(), want)
	sh.mu.Unlock()
	if !logged {
		t.Errorf("a node whose install's 64 GiB slab was refused logged no %q", want)
	}
}
