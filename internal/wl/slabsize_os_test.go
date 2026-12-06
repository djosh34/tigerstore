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

	pb "go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sys/unix"
)

// The slab doubles past a budget of 24 GiB, so that the records may take
// what the budget leaves them, not half of a fixed 48 GiB: a budget of 64
// GiB kept at most 24 GiB of records (#778). Only where nothing limits the
// address space and the pages are not locked: otherwise it keeps the fixed
// 48 GiB, and no fallback guesses what a limit leaves (the manager's ruling
// (d) on #778). A budget past 64 TiB asks for 128 TiB, and does not wrap.
func TestTheSlabDoublesOnlyWithoutAnAddressLimit(t *testing.T) {
	for _, c := range []struct {
		budget          int64
		locked, limited bool
		want            int
		why             string
	}{
		{1 << 30, false, false, slabBytes, "half of it or less"},
		{24 << 30, false, false, slabBytes, "half of it or less"},
		{32 << 30, false, false, 64 << 30, "twice the budget"},
		{128 << 30, false, false, 256 << 30, "twice the budget"},
		{1<<62 + 1, false, false, 128 << 40, "twice the budget"},
		{128 << 30, false, true, slabBytes, "an address-space limit"},
		{128 << 30, true, false, slabBytes, "memory is locked"},
		{128 << 30, true, true, slabBytes, "memory is locked"},
	} {
		got, why := slabSize(c.budget, c.locked, c.limited)
		if got != c.want || !strings.Contains(why, c.why) {
			t.Errorf("a budget of %d, locked %v, an address-space limit %v: a slab of %d GiB (%s), want %d GiB (%s)", c.budget, c.locked, c.limited, got>>30, why, c.want>>30, c.why)
		}
	}
	// What the doubled slab leaves the records: the budget's share, not
	// half of 48 GiB.
	if addressLimited() {
		t.Log("this host sets an address-space limit: the stores below keep the fixed slab")
	}
	for _, budget := range []int64{1 << 30, 32 << 30, 64 << 30, 128 << 30} {
		st, err := newStoreFor(budget, false)
		if err != nil {
			t.Fatal(err)
		}
		st.setBudget(budget, 0)
		want := min(st.budget-st.goNeed()-(st.outside()-int64(st.slab.resident()))-slabSlack(st.budget), int64(len(st.slab.mem))/2)
		if addressLimited() {
			want = min(want, slabBytes/2)
		} else {
			want = st.budget - st.goNeed() - (st.outside() - int64(st.slab.resident())) - slabSlack(st.budget)
		}
		t.Logf("budget %d GiB: a slab of %d GiB, a limit of %d MiB", budget>>30, len(st.slab.mem)>>30, st.limit>>20)
		if st.limit != want {
			t.Errorf("budget %d GiB: the records' limit is %d MiB, of a slab of %d GiB, not the %d MiB the budget leaves them", budget>>30, st.limit>>20, len(st.slab.mem)>>30, want>>20)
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
// whose pages are locked (--memory-mlock) keeps the fixed 48 GiB, as one
// does under an address-space limit (#778, #1118).
func TestANodesSlabIsSizedFromItsBudgetUnlessLocked(t *testing.T) {
	const budget = 32 << 30
	for _, locked := range []bool{false, true} {
		want, why := slabSize(budget, locked, addressLimited())
		t.Run(fmt.Sprintf("locked %v", locked), func(t *testing.T) {
			if !locked && addressLimited() {
				t.Log("this host sets an address-space limit: the unlocked node keeps the fixed slab too")
			}
			// At the start.
			loopOf := watchLoops(t)
			var mu sync.Mutex
			var out bytes.Buffer
			tc := newTestClusterOf(t, 1, func(tc *testCluster) {
				tc.config = func(c *Config) {
					c.MemoryBudget, c.MemoryMlock = budget, locked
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
			if got != want {
				t.Errorf("at its start, a node of a 32 GiB budget, locked %v, has a slab of %d GiB, want %d", locked, got>>30, want>>30)
			}
			line := fmt.Sprintf("store: a slab of %d MiB for a budget of %d MiB, %s", want>>20, budget>>20, why)
			mu.Lock()
			logged := strings.Contains(out.String(), line)
			mu.Unlock()
			if !logged {
				t.Errorf("at its start, the node logged no %q", line)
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
			m.st.locked = locked
			sn := &pb.Snapshot{Data: []byte(recv), Metadata: &pb.SnapshotMetadata{Index: new(uint64(9)), Term: new(uint64(1)), ConfState: m.confState}}
			if err := m.installSnapshot(sn); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.st.close() })
			if got := len(m.st.slab.mem); got != want || m.st.locked != locked {
				t.Errorf("after an install, a node of a 32 GiB budget, locked %v, has a slab of %d GiB (locked %v), want %d", locked, got>>30, m.st.locked, want>>30)
			}
			sh.mu.Lock()
			logged = strings.Contains(sh.out.String(), line)
			sh.mu.Unlock()
			if !logged {
				t.Errorf("at an install, the node logged no %q", line)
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
	var slab string
	for l := range strings.SplitSeq(string(out), "\n") {
		if _, rest, ok := strings.Cut(l, "address limit: "); ok {
			t.Log(strings.TrimSpace(l))
			slab = rest
		}
	}
	if err != nil {
		t.Fatalf("the child under the address-space limit: %v\n%s", err, out)
	}
	if !strings.Contains(slab, fmt.Sprintf("a slab of %d MiB", slabBytes>>20)) || !strings.Contains(slab, "an address-space limit") {
		t.Fatalf("the child under the address-space limit started with %q, want the fixed slab, for the limit\n%s", slab, out)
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
	// Any limit at all: one below the asked takes the hard one.
	lim.Cur = min(size+512<<30, lim.Max)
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
}
