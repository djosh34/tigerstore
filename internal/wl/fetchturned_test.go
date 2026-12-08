package wl

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// gateShell holds each fetch off the loop, its reads too, until the test
// runs it, so that fetches end in the order it chooses. Run at once, a
// fetch's reads would bring its values into the page cache, where a read
// on the loop finds them, before the fetch ends.
type gateShell struct {
	shell
	done chan func() func() error
}

func (g *gateShell) offLoop(work func() func() error) { g.done <- work }

// TestRangesTurnedAwayByEachOthersPinsAreServed is Opus's review of #1035
// on #1033: a range served again and turned away kept the pins it held.
// Ranges A and B each pin five values, together about all of fetchedMax.
// A key is put into each range and the records and page cache dropped, so
// that, served again once their fetches end, each finds one value more
// away: the other's pins turn each away, with no fetch under way, and the
// loop served both again, for good. A turned range lets go of its pins
// now, so the other gets in, and both answer.
func TestRangesTurnedAwayByEachOthersPinsAreServed(t *testing.T) {
	loopOf := watchLoops(t)
	// The loop pins at most fetchedMax at one member's least budget: A's
	// and B's five values each fit, and one small value more does not.
	// Each range with its small value is one message (maxMsg), so the
	// small value is under twice maxMsg less fetchedMax: 120 KiB at 123
	// MiB, the five 384 KiB each.
	budget := leastBudget(startFollowers(1, false))
	small := int(2*maxMsg-fetchedMax(budget)) * 3 / 4
	if small <= 0 {
		t.Fatalf("at %d MiB the loop keeps %d bytes of fetched values, two messages or more: no two ranges of one message each pin it all", budget>>20, fetchedMax(budget))
	}
	big := (maxMsg - small - 4<<10) / 5
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = budget })
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	value := func(k string) string {
		if strings.HasSuffix(k, "x") {
			return k + strings.Repeat("v", small)
		}
		return k + strings.Repeat("v", big)
	}
	put := func(k string) {
		if _, err := c.Put(ctx, "/g/"+k, value(k)); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range []string{"a0", "a1", "a2", "a3", "a4", "b0", "b1", "b2", "b3", "b4"} {
		put(k)
	}
	l := loopOf(tc.ids[0])
	onLoop := func(what string, f func()) {
		done := make(chan struct{})
		l.post(func() error { f(); close(done); return nil })
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			t.Fatalf("the loop did not come back from %s in 20 s", what)
		}
	}
	gate := &gateShell{done: make(chan func() func() error, 8)}
	var shot int64
	onLoop("the gate", func() {
		gate.shell = l.n.shell
		l.n.shell = gate
		shot = l.n.oneShot()
		dropRecords(l.n.st)
	})
	if want := int64(len(value("a0"))*5 + len(value("ax"))); shot < want {
		t.Fatalf("a range of %d bytes is sent in pieces (oneShot %d); the test needs it whole", want, shot)
	}
	dropPageCache(t, tc.dir)
	type state struct {
		reads, fetching int
		pinned          int64
	}
	now := func() (s state) {
		onLoop("a look", func() { s = state{len(l.n.awayReads), len(l.n.fetching), l.n.st.pinnedBytes} })
		return s
	}
	until := func(what string, ok func(state) bool) {
		for {
			if s := now(); ok(s) {
				return
			}
			if ctx.Err() != nil {
				t.Fatalf("waited for %s: %+v", what, now())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	fetch := func(what string) func() func() error {
		select {
		case f := <-gate.done:
			return f
		case <-ctx.Done():
			t.Fatalf("no fetch for %s", what)
			return nil
		}
	}
	replies := make(chan error, 2)
	get := func(p string) {
		go func() {
			r, err := c.Get(ctx, "/g/"+p+"0", clientv3.WithRange("/g/"+p+"9"), clientv3.WithSerializable())
			if err == nil && len(r.Kvs) != 6 {
				err = fmt.Errorf("read %d keys, want 6", len(r.Kvs))
			}
			for i := 0; err == nil && i < len(r.Kvs); i++ {
				if k := strings.TrimPrefix(string(r.Kvs[i].Key), "/g/"); string(r.Kvs[i].Value) != value(k) {
					err = fmt.Errorf("%s reads back as %d bytes, not its value", k, len(r.Kvs[i].Value))
				}
			}
			replies <- err
		}()
	}
	// A and B wait, each on a fetch of its five values, which both pin.
	get("a")
	until("A to wait", func(s state) bool { return s.reads == 1 })
	fa := fetch("A")
	get("b")
	until("B to wait", func(s state) bool { return s.reads == 2 })
	fb := fetch("B")
	if s := now(); s.fetching != 10 || s.pinned <= fetchedMax(budget)-int64(len(value("ax"))) {
		t.Fatalf("A and B fetch %d values and pin %d bytes; want 10, past %d", s.fetching, s.pinned, fetchedMax(budget)-int64(len(value("ax"))))
	}
	// One value more in each, away: a value of 1 MiB outside both ranges
	// before each keeps it out of the readahead of the reads before it.
	fill := func(k string) {
		if _, err := c.Put(ctx, "/z/"+k, strings.Repeat("f", 1<<20)); err != nil {
			t.Fatal(err)
		}
	}
	fill("1")
	put("a2x")
	fill("2")
	put("b2x")
	onLoop("the drop", func() { dropRecords(l.n.st) })
	dropPageCache(t, tc.dir)
	endA := fa()
	onLoop("A's fetch's end", func() {
		if err := endA(); err != nil {
			t.Errorf("A's fetch's end: %v", err)
		}
	})
	endB := fb()
	onLoop("B's fetch's end", func() {
		if err := endB(); err != nil {
			t.Errorf("B's fetch's end: %v", err)
		}
	})
	go func() {
		for f := range gate.done {
			l.post(f())
		}
	}()
	for range 2 {
		select {
		case err := <-replies:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatalf("the ranges did not end: %+v", now())
		}
	}
}
