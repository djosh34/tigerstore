//go:build !(sim || simio)

package wl

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sys/unix"
)

// The slab doubles past a budget of 24 GiB, so that the records may take
// what the budget leaves them, not half of a fixed 48 GiB: a budget of 64
// GiB kept at most 24 GiB of records (#778). Only where nothing limits the
// room and the pages are not locked: otherwise it keeps the fixed 48 GiB,
// and no fallback guesses what a limit leaves (the manager's rulings (d)
// on #778 and (a) on #1121). It is at most 64 TiB, and no budget, however
// large or small, wraps it.
func TestTheSlabDoublesOnlyWithoutALimit(t *testing.T) {
	const limit = "an address-space limit (RLIMIT_AS, ulimit -v) of 81920 MiB is set"
	for _, c := range []struct {
		budget int64
		locked bool
		limit  string
		want   int
		why    string
	}{
		{0, false, "", slabBytes, "no budget"},
		{math.MinInt64, false, "", slabBytes, "no budget"},
		{-(1 << 62) - 1, false, "", slabBytes, "no budget"},
		{1 << 30, false, "", slabBytes, "half of it or less"},
		{24 << 30, false, "", slabBytes, "half of it or less"},
		{32 << 30, false, "", 64 << 30, "twice the budget"},
		{128 << 30, false, "", 256 << 30, "twice the budget"},
		{32<<40 - 1, false, "", 64<<40 - 2, "twice the budget"},
		{32 << 40, false, "", slabMax, "the most a slab reserves"},
		{1<<62 + 1, false, "", slabMax, "the most a slab reserves"},
		{math.MaxInt64, false, "", slabMax, "the most a slab reserves"},
		{128 << 30, false, limit, slabBytes, limit},
		{128 << 30, true, "", slabBytes, "memory is locked"},
		{128 << 30, true, limit, slabBytes, "memory is locked"},
	} {
		got, why := slabSize(c.budget, c.locked, c.limit)
		if got != c.want || !strings.Contains(why, c.why) {
			t.Errorf("a budget of %d, locked %v, limit %q: a slab of %d MiB (%s), want %d MiB (%s)", c.budget, c.locked, c.limit, got>>20, why, c.want>>20, c.why)
		}
	}
}

// The room is limited by an address-space limit set or by strict
// overcommit (vm.overcommit_memory=2), where Linux ignores MAP_NORESERVE
// and counts every reservation against the commit limit, and by either
// that cannot be read: each keeps the fixed slab, and says why (the
// manager's ruling (a) on #1121). Both values go through the seam a node
// reads them by (slabFor).
func TestTheSlabReadsTheAddressLimitAndOvercommit(t *testing.T) {
	al, oc := readAddressLimit, readOvercommit
	t.Cleanup(func() { readAddressLimit, readOvercommit = al, oc })
	unlimited := unix.Rlimit{Cur: unix.RLIM_INFINITY, Max: unix.RLIM_INFINITY}
	for _, c := range []struct {
		name    string
		as      unix.Rlimit
		asErr   error
		mode    string
		modeErr error
		want    int
		why     string
	}{
		{"none, heuristic overcommit", unlimited, nil, "0\n", nil, 64 << 30, "twice the budget"},
		{"none, always overcommit", unlimited, nil, "1\n", nil, 64 << 30, "twice the budget"},
		{"strict overcommit", unlimited, nil, "2\n", nil, slabBytes, "strict overcommit (vm.overcommit_memory=2)"},
		{"an address-space limit", unix.Rlimit{Cur: 80 << 30, Max: unix.RLIM_INFINITY}, nil, "0\n", nil, slabBytes, "an address-space limit (RLIMIT_AS, ulimit -v) of 81920 MiB is set"},
		{"an unreadable address-space limit", unlimited, unix.EPERM, "0\n", nil, slabBytes, "the address-space limit (RLIMIT_AS) cannot be read"},
		{"an unreadable overcommit mode", unlimited, nil, "", os.ErrPermission, slabBytes, "the overcommit mode (vm.overcommit_memory) cannot be read"},
		{"an unknown overcommit mode", unlimited, nil, "7\n", nil, slabBytes, `the overcommit mode (vm.overcommit_memory) reads "7"`},
	} {
		readAddressLimit = func() (unix.Rlimit, error) { return c.as, c.asErr }
		readOvercommit = func() ([]byte, error) { return []byte(c.mode), c.modeErr }
		got, why := slabFor(32<<30, false)
		if got != c.want || !strings.Contains(why, c.why) {
			t.Errorf("%s: a slab of %d MiB (%s), want %d MiB (%s)", c.name, got>>20, why, c.want>>20, c.why)
		}
	}
}

// hostRoom is why this host limits the room for a doubled slab, "" if
// not: read here, not through the node's own seam (slabLimit), so that a
// seam that saw a limit everywhere fails the tests below rather than
// setting what they expect (#1121's review).
func hostRoom(t *testing.T) string {
	t.Helper()
	var l unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_AS, &l); err != nil {
		t.Fatal(err)
	}
	if l.Cur != unix.RLIM_INFINITY {
		return fmt.Sprintf("an address-space limit of %d MiB", l.Cur>>20)
	}
	b, err := os.ReadFile("/proc/sys/vm/overcommit_memory")
	if err != nil {
		t.Fatal(err)
	}
	if mode := strings.TrimSpace(string(b)); mode == "2" {
		return "strict overcommit"
	}
	return ""
}

// On a host with no limit, a store's slab doubles past 24 GiB, and its
// records may take what the budget leaves them, not half of 48 GiB.
func TestADoubledSlabLeavesTheRecordsTheBudget(t *testing.T) {
	if why := hostRoom(t); why != "" {
		t.Skipf("this host limits the room for a doubled slab: %s", why)
	}
	for _, c := range []struct {
		budget int64
		slab   int
	}{{1 << 30, 48 << 30}, {32 << 30, 64 << 30}, {64 << 30, 128 << 30}, {128 << 30, 256 << 30}} {
		st, err := newStoreFor(c.budget, false)
		if err != nil {
			t.Fatal(err)
		}
		st.setBudget(c.budget, 0)
		t.Logf("budget %d GiB: a slab of %d GiB, a limit of %d MiB", c.budget>>30, len(st.slab.mem)>>30, st.limit>>20)
		if len(st.slab.mem) != c.slab {
			t.Errorf("budget %d GiB: a slab of %d GiB, want %d", c.budget>>30, len(st.slab.mem)>>30, c.slab>>30)
		}
		if c.budget > 24<<30 && st.limit <= slabBytes/2 {
			t.Errorf("budget %d GiB: the records' limit is %d MiB, no more than half of the fixed slab", c.budget>>30, st.limit>>20)
		}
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

// servedRead waits until tc's first node serves a read: its loop is set
// up by then. The loop is told to the test (testLoops) before its
// eventfd, and a post to it before that raced with its start (#962's CI).
func servedRead(t *testing.T, tc *testCluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := tc.rawClient(t, tc.endpoints[0])
	for {
		if _, err := c.Get(ctx, "/k"); err == nil {
			return
		} else if ctx.Err() != nil {
			t.Fatalf("the node serves no read 30 s after its start: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A node's store sizes its slab by the rule (slabSize) at its start and
// when it installs a snapshot, and logs its size and why at both: a node
// at a 32 GiB budget doubles to 64 GiB on a host with no limit, and a
// node whose pages are locked (--memory-mlock) keeps the fixed 48 GiB
// (#778, #1118).
func TestANodesSlabIsSizedFromItsBudgetUnlessLocked(t *testing.T) {
	const budget = 32 << 30
	for _, c := range []struct {
		locked bool
		want   int
		line   string
	}{
		{false, 64 << 30, "store: a slab of 65536 MiB for a budget of 32768 MiB, twice the budget"},
		{true, slabBytes, "store: a slab of 49152 MiB for a budget of 32768 MiB, the fixed slab: memory is locked"},
	} {
		t.Run(fmt.Sprintf("locked %v", c.locked), func(t *testing.T) {
			if why := hostRoom(t); why != "" && !c.locked {
				t.Skipf("this host limits the room for a doubled slab: %s", why)
			}
			// At the start.
			loopOf := watchLoops(t)
			var mu sync.Mutex
			var out bytes.Buffer
			tc := newTestClusterOf(t, 1, func(tc *testCluster) {
				tc.config = func(cfg *Config) {
					cfg.MemoryBudget, cfg.MemoryMlock = budget, c.locked
					cfg.Logger = log.New(writerFunc(func(p []byte) (int, error) {
						mu.Lock()
						defer mu.Unlock()
						return out.Write(p)
					}), "", 0)
				}
			})
			servedRead(t, tc)
			l := loopOf(tc.ids[0])
			var got int
			if !onLoop(l, func() { got = len(l.n.st.slab.mem) }) {
				t.Fatal("the node's loop ran nothing posted")
			}
			if got != c.want {
				t.Errorf("at its start, a node of a 32 GiB budget, locked %v, has a slab of %d GiB, want %d", c.locked, got>>30, c.want>>30)
			}
			mu.Lock()
			logged := strings.Contains(out.String(), c.line)
			mu.Unlock()
			if !logged {
				t.Errorf("at its start, the node logged no %q", c.line)
			}
			// At an install. The sender's store goes before the receiver's
			// is made: two at once took more room than a node (#1121's
			// review).
			n, nl := ckptNode(t)
			putValue(t, n.st, nl, "/snap/k", "v")
			writeCkptAt(t, n, 7)
			b, err := os.ReadFile(filepath.Join(n.ckptDir, ckptName(7)))
			if err != nil {
				t.Fatal(err)
			}
			if err := n.st.close(); err != nil {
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
			m.st.locked = c.locked
			sn := &pb.Snapshot{Data: []byte(recv), Metadata: &pb.SnapshotMetadata{Index: new(uint64(9)), Term: new(uint64(1)), ConfState: m.confState}}
			if err := m.installSnapshot(sn); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.st.close() })
			if got := len(m.st.slab.mem); got != c.want || m.st.locked != c.locked {
				t.Errorf("after an install, a node of a 32 GiB budget, locked %v, has a slab of %d GiB (locked %v), want %d", c.locked, got>>30, m.st.locked, c.want>>30)
			}
			sh.mu.Lock()
			logged = strings.Contains(sh.out.String(), c.line)
			sh.mu.Unlock()
			if !logged {
				t.Errorf("at an install, the node logged no %q", c.line)
			}
		})
	}
}

// addressChild names the child process of
// TestAStartUnderAnAddressLimitKeepsTheFixedSlab.
const addressChild = "TIGERSTORE_RLIMIT_AS_CHILD"

// A node started under an address-space limit (ulimit -v) keeps the fixed
// 48 GiB slab at a 32 GiB budget, though the limit, 512 GiB past the
// process's size, would take the doubled one: any limit set keeps it
// fixed, and no fallback guesses what a limit leaves (the manager's ruling
// (d) on #778). A child takes the limit, which applies to the whole
// process, and starts the node. The race build is its only skip: the race
// detector's shadow memory takes more address space than any such limit.
func TestAStartUnderAnAddressLimitKeepsTheFixedSlab(t *testing.T) {
	if raceOn {
		t.Skip("the race detector's shadow memory takes terabytes of address space, past any such limit")
	}
	if os.Getenv(addressChild) != "" {
		addressChildRun(t)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestAStartUnderAnAddressLimitKeepsTheFixedSlab$", "-test.v")
	cmd.Env = append(os.Environ(), addressChild+"=1")
	out, err := cmd.CombinedOutput()
	ran := false
	for l := range strings.SplitSeq(string(out), "\n") {
		if strings.Contains(l, "address limit: ") {
			t.Log(strings.TrimSpace(l))
			ran = true
		}
	}
	if err != nil || !ran {
		t.Fatalf("the child under the address-space limit (ran %v): %v\n%s", ran, err, out)
	}
}

// addressChildRun takes an address-space limit of 512 GiB past the
// process's size, starts a node of a 32 GiB budget, and says its slab.
func addressChildRun(t *testing.T) {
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
	// The limit must leave the doubled slab room, or the test shows
	// nothing: an inherited hard limit below it fails, and says so.
	want := size + 512<<30
	if lim.Max != unix.RLIM_INFINITY && lim.Max < want {
		t.Fatalf("the inherited hard address-space limit, %d MiB, is below the %d MiB the test sets", lim.Max>>20, want>>20)
	}
	lim.Cur = want
	if err := unix.Setrlimit(unix.RLIMIT_AS, &lim); err != nil {
		t.Fatal(err)
	}
	const budget = 32 << 30
	loopOf := watchLoops(t)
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
	servedRead(t, tc)
	l := loopOf(tc.ids[0])
	var got int
	if !onLoop(l, func() { got = len(l.n.st.slab.mem) }) {
		t.Fatal("the node's loop ran nothing posted")
	}
	mu.Lock()
	logged := ""
	for line := range strings.SplitSeq(out.String(), "\n") {
		if strings.HasPrefix(line, "store: a slab of") {
			logged = line
		}
	}
	mu.Unlock()
	t.Logf("address limit: %d MiB past %d MiB: a slab of %d MiB; it logged %q", (lim.Cur-size)>>20, size>>20, got>>20, logged)
	if got != slabBytes {
		t.Errorf("under an address-space limit, a node of a 32 GiB budget has a slab of %d MiB, want the fixed %d MiB", got>>20, slabBytes>>20)
	}
	if want := fmt.Sprintf("store: a slab of %d MiB for a budget of 32768 MiB, the fixed slab: an address-space limit (RLIMIT_AS, ulimit -v)", slabBytes>>20); !strings.HasPrefix(logged, want) {
		t.Errorf("under an address-space limit, the node logged %q, want %q", logged, want)
	}
	// A doubled slab the system refuses says what it asked for and why:
	// here a seam that sees no limit asks the 2 TiB of a 1 TiB budget,
	// past the limit (#1121's review).
	al := readAddressLimit
	readAddressLimit = func() (unix.Rlimit, error) {
		return unix.Rlimit{Cur: unix.RLIM_INFINITY, Max: unix.RLIM_INFINITY}, nil
	}
	defer func() { readAddressLimit = al }()
	if st, err := newStoreFor(1<<40, false); err == nil {
		_ = st.close()
		t.Error("a store of a 1 TiB budget mapped its 2 TiB slab under a 512 GiB address-space limit")
	} else if want := "store: a slab of 2097152 MiB, twice the budget: "; !strings.HasPrefix(err.Error(), want) {
		t.Errorf("a refused doubled slab failed with %q, want it to start %q", err, want)
	}
}
