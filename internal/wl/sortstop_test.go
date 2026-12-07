package wl

import (
	"context"
	"fmt"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// A node that stops with a sorted Range under way gives back what it held
// of the sort room (#1021's review): the Range, planned for a client that
// never reads, ends with the node, and sortBytes is 0 once its run
// returned.
func TestAStoppedNodeGivesItsSortsRoomBack(t *testing.T) {
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = leastBudget(startFollowers(1, false)) })
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for i := range 100 {
		if _, err := c.Put(ctx, fmt.Sprintf("/s/%03d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	l := loopOf(tc.ids[0])
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Close(fds[1]) }) // the side that never reads
	held := make(chan int64, 1)
	l.postOr(func() error {
		n := l.n
		idx := l.slot()
		n.clients++
		cl := newClient(&handoff{fd: fds[0], plain: true}, n)
		cl.takeBufs()
		n.socks[idx] = cl
		cl.idx, cl.gen = idx, n.gens[idx]
		cl.flow.conn = 0 // its window is shut: nothing of the reply goes
		s := cl.newStream(1, kRange)
		s.win = 0
		m := appendBytesField(appendBytesField(nil, 1, []byte("/s/")), 2, []byte("/t"))
		m = appendVarintField(m, 3, 50)
		m = appendVarintField(m, 5, 2) // descending
		m = appendVarintField(m, 6, 3) // by mod revision
		n.startBig(cl, s, appendVarintField(m, 8, 1))
		held <- n.sortBytes
		return nil
	}, func() {
		// The loop stopped before it ran the post: the client side
		// is the test's to close.
		_ = unix.Close(fds[0])
		held <- -1
	})
	got := <-held
	if got < 0 {
		t.Fatal("the node stopped before the sorted Range could be planned")
	}
	if got != 50*selKeySize {
		t.Fatalf("the sorted Range planned holds %d bytes of the sort room, want %d", got, 50*selKeySize)
	}
	tc.stopNode(t, 0)
	if n := l.n; len(n.bigs) != 0 || n.sortBytes != 0 {
		t.Fatalf("once the node stopped: %d ranges queued, sortBytes %d; want none, 0", len(n.bigs), n.sortBytes)
	}
}
