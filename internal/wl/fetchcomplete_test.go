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

// A range that waited is served again only once it can go on (#913). R1
// and R3 wait on values a fetch F1 reads, R3 also on its own fetch F3,
// and R2 is turned away: R1's and R3's pins fill the loop's share. F3
// ends first. R1 and R3 still wait on F1, and no range let go of pins,
// so R2 would be turned away again: none is served again, where each was
// before, rebuilding its records only to wait again. Once F1 ends, every
// range is served, with its values.
func TestARangeIsServedAgainOnlyOnceItCanGoOn(t *testing.T) {
	loopOf := watchLoops(t)
	// The loop pins at most fetchedMax, 3 MiB at this budget.
	const budget = 96 << 20
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = budget })
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	value := func(k string) string { return k + strings.Repeat("v", 300<<10) }
	keys := []string{"a0", "a1", "a2", "a3", "a4", "a5", "a6", "b0", "b1", "b2", "b3", "b4"}
	for _, k := range keys {
		if _, err := c.Put(ctx, "/g/"+k, value(k)); err != nil {
			t.Fatal(err)
		}
	}
	l := loopOf(tc.ids[0])
	onLoop := func(f func()) {
		done := make(chan struct{})
		l.post(func() error { f(); close(done); return nil })
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("the loop did not run the test's step")
		}
	}
	gate := &gateShell{done: make(chan func() func() error, 8)}
	onLoop(func() {
		gate.shell = l.n.shell
		l.n.shell = gate
		dropRecords(l.n.st)
	})
	dropPageCache(t, tc.dir)
	type state struct{ reads, turned, serves, fetching int }
	now := func() (s state) {
		onLoop(func() {
			s.reads, s.serves, s.fetching = len(l.n.awayReads), l.n.stats.awayServes, len(l.n.fetching)
			for _, r := range l.n.awayReads {
				if r.turned {
					s.turned++
				}
			}
		})
		return s
	}
	until := func(what string, ok func(state) bool) state {
		for {
			if s := now(); ok(s) {
				return s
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
	type reply struct {
		from string
		err  error
	}
	replies := make(chan reply, 3)
	get := func(from, end string, n int) {
		go func() {
			r, err := c.Get(ctx, "/g/"+from, clientv3.WithRange("/g/"+end), clientv3.WithSerializable())
			if err == nil && len(r.Kvs) != n {
				err = fmt.Errorf("read %d keys, want %d", len(r.Kvs), n)
			}
			for i := 0; err == nil && i < len(r.Kvs); i++ {
				if k := strings.TrimPrefix(string(r.Kvs[i].Key), "/g/"); string(r.Kvs[i].Value) != value(k) {
					err = fmt.Errorf("%s reads back as %d bytes, not its value", k, len(r.Kvs[i].Value))
				}
			}
			replies <- reply{from, err}
		}()
	}
	// Each fetch is the one the test names: nothing else fetches.
	none := func(what string) {
		select {
		case <-gate.done:
			t.Fatalf("a fetch came %s", what)
		case <-time.After(50 * time.Millisecond):
		}
	}
	get("a0", "a4", 4) // R1
	until("R1 to wait", func(s state) bool { return s.reads == 1 })
	f1 := fetch("R1")
	none("besides R1's")
	if s := now(); s.fetching != 4 {
		t.Fatalf("R1's fetch reads %d values, want its 4", s.fetching)
	}
	get("a3", "a7", 4) // R3: a3 is F1's
	until("R3 to wait", func(s state) bool { return s.reads == 2 })
	f3 := fetch("R3")
	none("besides R3's")
	if s := now(); s.fetching != 7 {
		t.Fatalf("R1's and R3's fetches read %d values, want 7", s.fetching)
	}
	get("b0", "b5", 5) // R2: turned away
	before := until("R2 to be turned away", func(s state) bool { return s.reads == 3 && s.turned == 1 })
	none("for R2, turned away")
	end3 := f3()
	onLoop(func() {
		if err := end3(); err != nil {
			t.Errorf("F3's end: %v", err)
		}
	})
	if s := now(); s.serves != before.serves || s.reads != 3 {
		t.Fatalf("F3 ended while R1 and R3 waited on F1, and R2 was turned away: %d ranges served again, %d of 3 wait; want none served", s.serves-before.serves, s.reads)
	}
	// F1 ends, and the fetches after it run as they come.
	l.post(f1())
	go func() {
		for f := range gate.done {
			l.post(f())
		}
	}()
	for range 3 {
		select {
		case r := <-replies:
			if r.err != nil {
				t.Fatalf("the range from %s: %v", r.from, r.err)
			}
		case <-ctx.Done():
			t.Fatalf("the ranges did not end once F1 did: %+v", now())
		}
	}
}
