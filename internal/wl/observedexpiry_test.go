package wl

import (
	"os"
	"testing"
	"time"
)

// heldFetchShell holds the work its node runs off the loop, for the test
// to run, and to hand back, when it chooses.
type heldFetchShell struct {
	shell
	work []func() func() error
}

func (s *heldFetchShell) offLoop(work func() func() error) {
	s.work = append(s.work, work)
}

// coldFetchLog is a log whose every read on the loop misses the page
// cache: each value is read off the loop.
type coldFetchLog struct{ *memLog }

func (*coldFetchLog) readNoWait([]byte, int64) error { return errAway }

// A watch from a past revision that asks for values before catches up
// through values read off the loop, also when each fetch takes longer
// than the loop keeps a value (fetchedFor): its catch-up needs the values
// of one fetch with those of the next, and while the next was under way
// the first went by age, were fetched again, and the next again, for good
// (#895's probe: "watch still at 3 after 41 jobs"). Without expiry it
// catches up within two fetches: the control.
func observedExpiry(t *testing.T, expire bool) {
	t.Helper()
	c, s := flowClient(t)
	n := c.node
	st, log := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(96<<20, 0)
	st.log = &coldFetchLog{log}
	sh := &heldFetchShell{}
	n.shell, n.fetching = sh, map[int64]bool{}
	n.sizes = sizeFor(st.budget)
	n.connOut = n.sizes.connOut(1)
	c.idx, c.gen = 0, 1
	n.socks, n.gens = []any{c}, []uint16{1}
	for _, v := range []string{"first", "second", "third"} {
		putValue(t, st, log, "a", v)
	}
	start := st.rev - 1
	dropRecords(st)
	f, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	if _, err := f.Write(log.b); err != nil {
		t.Fatal(err)
	}
	n.wal = &wal{rfds: []int{int(f.Fd())}}
	s.kind = kWatch
	i := n.w.add(watcher{sock: c.idx, gen: c.gen, sid: s.id, key: []byte("a"), syncRev: start, prevKV: true})
	n.w.unsynced = append(n.w.unsynced, i)
	if err := n.syncWatchers(); err != nil {
		t.Fatal(err)
	}
	for range 40 {
		if len(sh.work) == 0 {
			break
		}
		take := sh.work[0]()
		sh.work = sh.work[1:]
		if expire {
			// The fetch took longer than the loop keeps a value.
			n.now = n.now.Add(2 * time.Second)
			n.dropFetched()
		}
		if err := take(); err != nil {
			t.Fatal(err)
		}
	}
	if n.w.ws[i].syncRev == start {
		t.Fatalf("watch still at %d after %d jobs, %d pending", start, n.stats.fetches, len(sh.work))
	}
	if n.w.ws[i].syncRev != 0 || len(n.w.unsynced) != 0 {
		t.Fatal("watch did not catch up")
	}
}

func TestAPrevKVCatchUpOutlivesItsFetchedValuesExpiring(t *testing.T) {
	observedExpiry(t, true)
}

func TestAPrevKVCatchUpThroughFetches(t *testing.T) { observedExpiry(t, false) }
