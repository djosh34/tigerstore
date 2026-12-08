package wl

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// A delete of many keys holds, for the watches that ask for values
// before, one message's room of previous records at most (replyRoom), all
// those watches together: the watches past it catch up instead, and read
// their values before from the change index then. Before, every watch
// stayed within its own replyRoom, and the apply held the previous values
// of the whole delete at once, past the budget (#808). Here 8 watches on
// disjoint ranges of 1 MiB each.
func TestADeleteHoldsOneRoomOfValuesBeforeForItsWatches(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(1, 0) // every record is let go
	n.sizes = sizeFor(83 << 20)
	const watches, keys, size = 8, 4, 256 << 10
	value := strings.Repeat("v", size)
	for w := range watches {
		for k := range keys {
			putValue(t, st, l, fmt.Sprintf("/p/%d/%d", w, k), value)
		}
	}
	c := newClient(&handoff{fd: -1, plain: true}, n)
	c.takeBufs()
	c.idx, c.gen = 0, 1
	n.socks, n.gens = []any{c}, []uint16{1}
	n.clients = 1
	s := c.newStream(1, kWatch)
	s.watch = true
	for w := range watches {
		key := fmt.Sprintf("/p/%d/", w)
		s.wids = append(s.wids, n.w.add(watcher{sock: c.idx, gen: 1, sid: s.id, id: int64(w), key: []byte(key), end: prefixEnd([]byte(key)), prefix: true, prevKV: true}))
	}
	n.now = time.Now()
	st.rev++
	if _, _, err := n.deleteRange(&delReq{key: []byte("/p/"), end: []byte("/q")}, st.rev, nil); err != nil {
		t.Fatal(err)
	}
	held := map[*byte]int{}
	for _, ev := range n.w.events {
		if len(ev.prev) > 0 {
			held[&ev.prev[0]] = len(ev.prev)
		}
	}
	total := 0
	for _, b := range held {
		total += b
	}
	if total > replyRoom+size || len(n.w.unsynced) == 0 {
		t.Fatalf("the delete holds %d bytes of values before for its watches, past %d, and %d watches catch up", total, replyRoom, len(n.w.unsynced))
	}
}

// A watch that asks for values before stays live after updates of keys
// it does not watch whose records the store holds in memory: those cost
// the apply nothing more for its watches, and count nothing against their
// room. Counted, 10 such updates of 256 KiB sent the next watch to catch
// up for nothing (#986's review).
func TestUnwatchedUpdatesLeaveAWatchLive(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	n.sizes = sizeFor(83 << 20)
	const updates, size = 10, 256 << 10
	value := strings.Repeat("v", size)
	for k := range updates {
		putValue(t, st, l, fmt.Sprintf("/u/%d", k), value)
	}
	putValue(t, st, l, "/w/x", "before")
	c := newClient(&handoff{fd: -1, plain: true}, n)
	c.takeBufs()
	c.idx, c.gen = 0, 1
	n.socks, n.gens = []any{c}, []uint16{1}
	n.clients = 1
	s := c.newStream(1, kWatch)
	s.watch = true
	wi := n.w.add(watcher{sock: c.idx, gen: 1, sid: s.id, id: 1, key: []byte("/w/"), end: []byte("/w0"), prefix: true, prevKV: true})
	s.wids = append(s.wids, wi)
	n.now = time.Now()
	put := func(key, v string) {
		t.Helper()
		st.rev++
		req := []byte(v)
		if _, err := n.putKey(&putReq{key: []byte(key), value: req}, req, l.add(v), st.rev); err != nil {
			t.Fatal(err)
		}
	}
	for k := range updates {
		put(fmt.Sprintf("/u/%d", k), value)
	}
	put("/w/x", "after")
	if x := &n.w.ws[wi]; len(n.w.unsynced) != 0 || x.first < 0 || n.w.events[x.first].prev == nil {
		t.Fatalf("after %d updates in memory of keys it does not watch, the watch catches up (%d unsynced) or lost its value before", updates, len(n.w.unsynced))
	}
}
