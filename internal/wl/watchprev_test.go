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
