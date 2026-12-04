package wl

import (
	"context"
	"crypto/tls"
	"sync"
	"testing"
	"time"
)

// A leader that stops still takes connections while it hands its
// leadership over: only the loop's end stops the goroutines that serve
// them, not the stop that starts the leave (#942).
func TestALeavingLeaderTakesConnections(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// The node that says it leads: a write's quorum need not have
	// told every node of its leader.
	lead := -1
	for lead < 0 {
		for i, ep := range tc.endpoints {
			if st, err := c.Status(ctx, ep); err == nil && st.Leader == st.Header.MemberId && st.Leader == tc.ids[i] {
				lead = i
				break
			}
		}
		if lead < 0 {
			select {
			case <-ctx.Done():
				t.Fatal("no node says it leads")
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	// Right after the leader began its leave, on its loop, which holds
	// the leave until the connection is made.
	var once sync.Once
	got := make(chan error, 1)
	hook := func(l *loop) {
		if l.leaveBy.IsZero() || l.n.id != tc.ids[lead] {
			return
		}
		once.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			d := tls.Dialer{Config: tc.clientTLS()}
			nc, err := d.DialContext(ctx, "tcp", tc.endpoints[lead])
			if err == nil {
				_ = nc.Close()
			}
			got <- err
		})
	}
	testAfterStopCheck.Store(&hook)
	t.Cleanup(func() { testAfterStopCheck.Store(nil) })
	tc.stopNode(t, lead)
	select {
	case err := <-got:
		if err != nil {
			t.Fatalf("a connection to node %d during its leave: %v", lead+1, err)
		}
	default:
		t.Fatalf("node %d, the leader, stopped with no leave", lead+1)
	}
}
