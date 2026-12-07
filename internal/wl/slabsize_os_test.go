//go:build !(sim || simio)

package wl

import (
	"bytes"
	"context"
	"errors"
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
// on #778 and (a) on #1121). A budget too small to double says so first.
// It is at most 64 TiB, and no budget, however large or small, wraps it.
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
		{0, true, limit, slabBytes, "no budget"},
		{math.MinInt64, false, "", slabBytes, "no budget"},
		{-(1 << 62) - 1, false, "", slabBytes, "no budget"},
		{1 << 30, false, "", slabBytes, "half of it or less"},
		{1 << 30, true, limit, slabBytes, "half of it or less"},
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

// The room is limited by an address-space limit (RLIMIT_AS) set, by a
// data-size limit (RLIMIT_DATA) set, which counts every private writable
// mapping since Linux 4.7, even with MAP_NORESERVE, by strict overcommit
// (vm.overcommit_memory=2), which counts every reservation against the
// commit limit, and by any of them that cannot be read or reads
// otherwise: each keeps the fixed slab, and says why (the manager's
// rulings (a) on #1121 and its re-check). The values go through the seam
// a node reads them by (slabFor).
func TestTheSlabReadsItsLimitsAndOvercommit(t *testing.T) {
	al, dl, oc := readAddressLimit, readDataLimit, readOvercommit
	t.Cleanup(func() { readAddressLimit, readDataLimit, readOvercommit = al, dl, oc })
	unlimited := unix.Rlimit{Cur: unix.RLIM_INFINITY, Max: unix.RLIM_INFINITY}
	limited := unix.Rlimit{Cur: 80 << 30, Max: unix.RLIM_INFINITY}
	for _, c := range []struct {
		name         string
		as, data     unix.Rlimit
		asErr, dtErr error
		mode         string
		modeErr      error
		want         int
		why          string
	}{
		{"none, heuristic overcommit", unlimited, unlimited, nil, nil, "0\n", nil, 64 << 30, "twice the budget"},
		{"none, always overcommit", unlimited, unlimited, nil, nil, "1\n", nil, 64 << 30, "twice the budget"},
		{"strict overcommit", unlimited, unlimited, nil, nil, "2\n", nil, slabBytes, "strict overcommit (vm.overcommit_memory=2)"},
		{"an unreadable overcommit mode", unlimited, unlimited, nil, nil, "", os.ErrPermission, slabBytes, "the overcommit mode (vm.overcommit_memory) cannot be read"},
		{"an unknown overcommit mode", unlimited, unlimited, nil, nil, "7\n", nil, slabBytes, `the overcommit mode (vm.overcommit_memory) reads "7"`},
		{"an address-space limit", limited, unlimited, nil, nil, "0\n", nil, slabBytes, "an address-space limit (RLIMIT_AS, ulimit -v) of 81920 MiB is set"},
		{"an unreadable address-space limit", unlimited, unlimited, unix.EPERM, nil, "0\n", nil, slabBytes, "the address-space limit (RLIMIT_AS, ulimit -v) cannot be read"},
		{"a data-size limit", unlimited, limited, nil, nil, "0\n", nil, slabBytes, "a data-size limit (RLIMIT_DATA, ulimit -d) of 81920 MiB is set"},
		{"an unreadable data-size limit", unlimited, unlimited, nil, unix.EPERM, "0\n", nil, slabBytes, "the data-size limit (RLIMIT_DATA, ulimit -d) cannot be read"},
	} {
		readAddressLimit = func() (unix.Rlimit, error) { return c.as, c.asErr }
		readDataLimit = func() (unix.Rlimit, error) { return c.data, c.dtErr }
		readOvercommit = func() ([]byte, error) { return []byte(c.mode), c.modeErr }
		got, why := slabFor(32<<30, false)
		if got != c.want || !strings.Contains(why, c.why) {
			t.Errorf("%s: a slab of %d MiB (%s), want %d MiB (%s)", c.name, got>>20, why, c.want>>20, c.why)
		}
	}
}

// A budget too small to double, or a locked node, reads none of the
// limits: their slab is fixed whatever they say (#1121's narrow check).
func TestASlabThatCannotDoubleReadsNoLimit(t *testing.T) {
	al, dl, oc := readAddressLimit, readDataLimit, readOvercommit
	t.Cleanup(func() { readAddressLimit, readDataLimit, readOvercommit = al, dl, oc })
	reads := 0
	limit := func() (unix.Rlimit, error) { reads++; return unix.Rlimit{}, nil }
	readAddressLimit, readDataLimit = limit, limit
	readOvercommit = func() ([]byte, error) { reads++; return []byte("2\n"), nil }
	for _, c := range []struct {
		budget int64
		locked bool
	}{{1 << 30, false}, {24 << 30, false}, {128 << 30, true}} {
		if got, why := slabFor(c.budget, c.locked); got != slabBytes {
			t.Errorf("a budget of %d GiB, locked %v: a slab of %d MiB (%s), want the fixed one", c.budget>>30, c.locked, got>>20, why)
		}
	}
	if reads != 0 {
		t.Fatalf("slabs that cannot double read the limits %d times, want none", reads)
	}
}

// hostRoom is why this host does not leave the room for a doubled slab,
// "" if it does: only both limits read and unlimited, and an overcommit
// mode of 0 or 1, leave it. It reads them here, not through the node's
// seam (slabLimit), so that a seam that saw a limit everywhere fails the
// tests below rather than setting what they expect (#1121's review).
func hostRoom() string {
	for _, r := range []struct {
		resource int
		name     string
	}{{unix.RLIMIT_AS, "address-space"}, {unix.RLIMIT_DATA, "data-size"}} {
		var l unix.Rlimit
		if err := unix.Getrlimit(r.resource, &l); err != nil {
			return fmt.Sprintf("the %s limit cannot be read: %v", r.name, err)
		}
		if l.Cur != unix.RLIM_INFINITY {
			return fmt.Sprintf("the %s limit is set, to %d MiB", r.name, l.Cur>>20)
		}
	}
	b, err := os.ReadFile("/proc/sys/vm/overcommit_memory")
	if err != nil {
		return fmt.Sprintf("the overcommit mode cannot be read: %v", err)
	}
	if mode := strings.TrimSpace(string(b)); mode != "0" && mode != "1" {
		return fmt.Sprintf("the overcommit mode %q", mode)
	}
	return ""
}

// On a host that leaves the room, a store's slab doubles past 24 GiB,
// and its records may take what the budget leaves them, not half of 48
// GiB.
func TestADoubledSlabLeavesTheRecordsTheBudget(t *testing.T) {
	if why := hostRoom(); why != "" {
		t.Skipf("this host does not leave the room for a doubled slab: %s", why)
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

// startedSlab starts a node of budget bytes, its pages locked or not,
// whose logger writes to logOut, and returns its slab's size once it
// served a read. It stops the node and unmaps its store before it
// returns, so that what follows has the room.
func startedSlab(t *testing.T, budget int64, locked bool, logOut func([]byte) (int, error)) int {
	t.Helper()
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) {
			c.MemoryBudget, c.MemoryMlock = budget, locked
			c.Logger = log.New(writerFunc(logOut), "", 0)
		}
	})
	servedRead(t, tc)
	l := loopOf(tc.ids[0])
	var got int
	if !onLoop(l, func() { got = len(l.n.st.slab.mem) }) {
		t.Fatal("the node's loop ran nothing posted")
	}
	tc.stop(t)
	if err := l.n.st.close(); err != nil {
		t.Fatal(err)
	}
	return got
}

// A node's store sizes its slab by the rule (slabSize) at its start and
// when it installs a snapshot, and logs its size and why at both: a node
// at a 32 GiB budget doubles to 64 GiB on a host that leaves the room,
// and a node whose pages are locked (--memory-mlock) keeps the fixed 48
// GiB on any host (#778, #1118).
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
			if !c.locked {
				if why := hostRoom(); why != "" {
					t.Skipf("this host does not leave the room for a doubled slab: %s", why)
				}
			}
			// At the start. The node stops and its store goes before the
			// install's stores are made: a node and a store at once took
			// more room than a node (#1121's re-check).
			var mu sync.Mutex
			var out bytes.Buffer
			got := startedSlab(t, budget, c.locked, func(p []byte) (int, error) {
				mu.Lock()
				defer mu.Unlock()
				return out.Write(p)
			})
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
			// is made, for the same room.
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

// limitChild names the child process of the tests below, and which limit
// it takes.
const limitChild = "TIGERSTORE_SLAB_LIMIT_CHILD"

// A node started under an address-space limit (ulimit -v) keeps the fixed
// 48 GiB slab at a 32 GiB budget, though the limit, 512 GiB past the
// process's size, would take the doubled one: any limit set keeps it
// fixed, and no fallback guesses what a limit leaves (the manager's ruling
// (d) on #778). A doubled slab the system refuses says what it asked for
// and why. A child takes the limit, which applies to the whole process.
// The race build is its only skip: the race detector's shadow memory takes
// more address space than any such limit.
func TestAStartUnderAnAddressLimitKeepsTheFixedSlab(t *testing.T) {
	limitTest(t, "address", "TestAStartUnderAnAddressLimitKeepsTheFixedSlab", limitChildRun)
}

// A node started under a data-size limit (ulimit -d), which counts every
// private writable mapping since Linux 4.7, even with MAP_NORESERVE, keeps
// the fixed slab at a 32 GiB budget, though the limit, 512 GiB past the
// process's data, would take the doubled one: a node at a 64 GiB budget
// under a 100 GiB data limit, which main started, failed at its start
// (the manager's ruling (a) on #1121's re-check).
func TestAStartUnderADataLimitKeepsTheFixedSlab(t *testing.T) {
	limitTest(t, "data", "TestAStartUnderADataLimitKeepsTheFixedSlab", limitChildRun)
}

// limitHost is what this host has that a limit child needs it not to,
// "" for none: a limit inherited that the child does not set itself, the
// address-space limit for the data child, which the node names first
// (#1121's narrow check), and the data-size limit for the others, or
// strict overcommit, which counts every mapping against the commit limit,
// MAP_NORESERVE or not. The only limit the store meets must be the one
// the child sets. With either, a child failed later, its message naming
// its own limit or none: a node that served no read for 30 s, or a store
// refused its slab where the test refuses its history (#1125). Any such
// limit fails, however large: what is large enough moves with the
// store's mappings (#1128's review). Each is read through the node's own
// seams (slabLimit).
func limitHost(limit string) string {
	read, name, why := readDataLimit, "a data-size limit (RLIMIT_DATA, ulimit -d)", ""
	if limit == "data" {
		read, name, why = readAddressLimit, "an address-space limit (RLIMIT_AS, ulimit -v)", ", which the node names first"
	}
	l, err := read()
	switch {
	case err != nil:
		return fmt.Sprintf("the %s limit's child cannot read %s: %v", limit, name, err)
	case l.Cur != unix.RLIM_INFINITY:
		return fmt.Sprintf("the %s limit's child inherits %s of %d MiB%s: the test needs none, as the only limit the store meets must be the one it sets", limit, name, l.Cur>>20, why)
	}
	if b, err := readOvercommit(); err == nil && strings.TrimSpace(string(b)) == "2" {
		return fmt.Sprintf("the %s limit's child runs under strict overcommit (vm.overcommit_memory=2): the test needs heuristic or always overcommit (0 or 1), as the only limit the store meets must be the one it sets", limit)
	}
	return ""
}

// limitTest runs test's child, which takes limit in child, and fails t
// unless it ran, logged a line that contains limit and " limit: ", and
// passed.
func limitTest(t *testing.T, limit, test string, child func(*testing.T, string)) {
	t.Helper()
	if raceOn {
		t.Skip("the race detector's shadow memory takes terabytes of address space, past any such limit")
	}
	if os.Getenv(limitChild) == limit {
		if why := limitHost(limit); why != "" {
			t.Fatal(why)
		}
		child(t, limit)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+test+"$", "-test.v")
	cmd.Env = append(os.Environ(), limitChild+"="+limit)
	out, err := cmd.CombinedOutput()
	ran := false
	for l := range strings.SplitSeq(string(out), "\n") {
		if strings.Contains(l, limit+" limit: ") {
			t.Log(strings.TrimSpace(l))
			ran = true
		}
	}
	if err != nil || !ran {
		t.Fatalf("the child under the %s limit (ran %v): %v\n%s", limit, ran, err, out)
	}
}

// procStatus is the named field of /proc/self/status, in bytes.
func procStatus(t *testing.T, field string) uint64 {
	t.Helper()
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatal(err)
	}
	for l := range strings.SplitSeq(string(b), "\n") {
		if f := strings.Fields(l); len(f) >= 2 && f[0] == field+":" {
			kb, err := strconv.ParseUint(f[1], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return kb << 10
		}
	}
	t.Fatalf("no %s in /proc/self/status", field)
	return 0
}

// limitChildRun takes the address-space limit (address) or the data-size
// limit (data), 512 GiB past what the process has, starts a node of a 32
// GiB budget, and checks its slab and its line.
func limitChildRun(t *testing.T, limit string) {
	resource, field, reason := unix.RLIMIT_AS, "VmSize", "an address-space limit (RLIMIT_AS, ulimit -v)"
	if limit == "data" {
		resource, field, reason = unix.RLIMIT_DATA, "VmData", "a data-size limit (RLIMIT_DATA, ulimit -d)"
	}
	size := procStatus(t, field)
	var lim unix.Rlimit
	if err := unix.Getrlimit(resource, &lim); err != nil {
		t.Fatal(err)
	}
	// The limit must leave the doubled slab room, or the test shows
	// nothing: an inherited hard limit below it fails, and says so.
	want := size + 512<<30
	if lim.Max != unix.RLIM_INFINITY && lim.Max < want {
		t.Fatalf("the inherited hard %s limit, %d MiB, is below the %d MiB the test sets", limit, lim.Max>>20, want>>20)
	}
	lim.Cur = want
	if err := unix.Setrlimit(resource, &lim); err != nil {
		t.Fatal(err)
	}
	const budget = 32 << 30
	var mu sync.Mutex
	var out bytes.Buffer
	got := startedSlab(t, budget, false, func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return out.Write(p)
	})
	mu.Lock()
	logged := ""
	for line := range strings.SplitSeq(out.String(), "\n") {
		if strings.HasPrefix(line, "store: a slab of") {
			logged = line
		}
	}
	mu.Unlock()
	t.Logf("%s limit: %d MiB past %d MiB: a slab of %d MiB; it logged %q", limit, (lim.Cur-size)>>20, size>>20, got>>20, logged)
	if got != slabBytes {
		t.Errorf("under the %s limit, a node of a 32 GiB budget has a slab of %d MiB, want the fixed %d MiB", limit, got>>20, slabBytes>>20)
	}
	if want := fmt.Sprintf("store: a slab of %d MiB for a budget of 32768 MiB, the fixed slab: %s", slabBytes>>20, reason); !strings.HasPrefix(logged, want) {
		t.Errorf("under the %s limit, the node logged %q, want %q", limit, logged, want)
	}
	// A doubled slab the system refuses says what it asked for and why:
	// here a seam that sees no limit and no strict overcommit asks the 2
	// TiB of a 1 TiB budget, past the real limit (#1121's review).
	al, dl, oc := readAddressLimit, readDataLimit, readOvercommit
	none := func() (unix.Rlimit, error) {
		return unix.Rlimit{Cur: unix.RLIM_INFINITY, Max: unix.RLIM_INFINITY}, nil
	}
	readAddressLimit, readDataLimit = none, none
	readOvercommit = func() ([]byte, error) { return []byte("0\n"), nil }
	defer func() { readAddressLimit, readDataLimit, readOvercommit = al, dl, oc }()
	if st, err := newStoreFor(1<<40, false); err == nil {
		_ = st.close()
		t.Errorf("a store of a 1 TiB budget mapped its 2 TiB slab under the %s limit", limit)
	} else if want := "store: a slab of 2097152 MiB, twice the budget: "; !strings.HasPrefix(err.Error(), want) {
		t.Errorf("a refused doubled slab failed with %q, want it to start %q", err, want)
	}
}

// A limit child fails first, naming why, on a host whose own limits the
// store would meet besides the one the child sets: a data-size limit
// inherited by the address and store children, an address-space limit
// inherited by the data child, or strict overcommit for any (#1125). The
// shared check leaves out the limit each child sets itself: the address
// and data children replace an inherited one, and the store child's own
// check rejects an inherited address-space limit (#1128's re-check).
// Through the seams, as strict overcommit takes root to set.
func TestALimitChildNamesWhatTheHostLimits(t *testing.T) {
	al, dl, oc := readAddressLimit, readDataLimit, readOvercommit
	t.Cleanup(func() { readAddressLimit, readDataLimit, readOvercommit = al, dl, oc })
	unlimited := unix.Rlimit{Cur: unix.RLIM_INFINITY, Max: unix.RLIM_INFINITY}
	limited := unix.Rlimit{Cur: 60 << 30, Max: unix.RLIM_INFINITY}
	boom := errors.New("boom")
	for _, c := range []struct {
		limit          string
		as, data       unix.Rlimit
		overcommit     string
		asErr, dataErr error
		ocErr          error
		want           string // "" for none
	}{
		{limit: "address", as: unlimited, data: unlimited, overcommit: "0\n"},
		{limit: "address", as: limited, data: unlimited, overcommit: "1\n"},
		{limit: "address", as: unlimited, data: limited, overcommit: "0\n", want: "the address limit's child inherits a data-size limit (RLIMIT_DATA, ulimit -d) of 61440 MiB: the test needs none"},
		{limit: "store", as: unlimited, data: limited, overcommit: "0\n", want: "the store limit's child inherits a data-size limit (RLIMIT_DATA, ulimit -d) of 61440 MiB: the test needs none"},
		// The store child's own address-space check is in the child.
		{limit: "store", as: limited, data: unlimited, overcommit: "0\n"},
		{limit: "data", as: unlimited, data: limited, overcommit: "0\n"},
		{limit: "data", as: limited, data: unlimited, overcommit: "0\n", want: "the data limit's child inherits an address-space limit (RLIMIT_AS, ulimit -v) of 61440 MiB, which the node names first: the test needs none"},
		{limit: "address", as: unlimited, data: unlimited, overcommit: "2\n", want: "the address limit's child runs under strict overcommit (vm.overcommit_memory=2): the test needs heuristic or always overcommit"},
		{limit: "data", as: unlimited, data: unlimited, overcommit: "2\n", want: "the data limit's child runs under strict overcommit (vm.overcommit_memory=2): the test needs heuristic or always overcommit"},
		{limit: "store", as: unlimited, data: unlimited, overcommit: "2\n", want: "the store limit's child runs under strict overcommit (vm.overcommit_memory=2): the test needs heuristic or always overcommit"},
		// The inherited limit is named before the overcommit mode.
		{limit: "address", as: unlimited, data: limited, overcommit: "2\n", want: "the address limit's child inherits a data-size limit"},
		// A limit that cannot be read is named; an overcommit mode that
		// cannot be read is no reason, as it does not say the mappings
		// are counted (#1128's review).
		{limit: "address", as: unlimited, data: unlimited, dataErr: boom, overcommit: "0\n", want: "the address limit's child cannot read a data-size limit (RLIMIT_DATA, ulimit -d): boom"},
		{limit: "data", as: unlimited, data: unlimited, asErr: boom, overcommit: "0\n", want: "the data limit's child cannot read an address-space limit (RLIMIT_AS, ulimit -v): boom"},
		{limit: "store", as: unlimited, data: unlimited, ocErr: boom},
	} {
		readAddressLimit = func() (unix.Rlimit, error) { return c.as, c.asErr }
		readDataLimit = func() (unix.Rlimit, error) { return c.data, c.dataErr }
		readOvercommit = func() ([]byte, error) { return []byte(c.overcommit), c.ocErr }
		got := limitHost(c.limit)
		if c.want == "" && got != "" || !strings.HasPrefix(got, c.want) {
			t.Errorf("%s child, AS %d, data %d, overcommit %q, read errors (AS, data, overcommit) %v, %v, %v: %q, want it to start %q", c.limit, c.as.Cur, c.data.Cur, c.overcommit, c.asErr, c.dataErr, c.ocErr, got, c.want)
		}
	}
}
