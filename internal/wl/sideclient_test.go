package wl

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3election/v3electionpb"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3lock/v3lockpb"
)

// sideMade is how many clients loop l made for its side servers, read on
// the loop.
func sideMade(t *testing.T, l *loop) (int, *clientv3.Client) {
	t.Helper()
	var n int
	var cli *clientv3.Client
	if !onLoop(l, func() { n, cli = l.sideMade, l.sideSelf }) {
		t.Fatal("the loop ran nothing posted")
	}
	return n, cli
}

// TestTheSideClientIsMadeOnce is #1099's ruling on the lazy side client:
// the Lock and Election servers' client of the node is made at the first
// call of either, on the loop, so first calls that come at once make one.
func TestTheSideClientIsMadeOnce(t *testing.T) {
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	waitLeader(t, ctx, tc)
	if n, _ := sideMade(t, loopOf(tc.ids[0])); n != 0 {
		t.Fatalf("%d side clients before any Lock or Election call; want none", n)
	}
	conn := plainGRPC(t, tc)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			<-start
			name := []byte{'n', byte('a' + i)}
			if i%2 == 0 {
				r, err := v3lockpb.NewLockClient(conn).Lock(ctx, &v3lockpb.LockRequest{Name: name})
				if err != nil {
					t.Errorf("Lock %s: %v", name, err)
					return
				}
				if _, err := v3lockpb.NewLockClient(conn).Unlock(ctx, &v3lockpb.UnlockRequest{Key: r.Key}); err != nil {
					t.Errorf("Unlock %s: %v", name, err)
				}
				return
			}
			// No one campaigned: "election: no leader", from the server's
			// read of the node.
			if _, err := v3electionpb.NewElectionClient(conn).Leader(ctx, &v3electionpb.LeaderRequest{Name: name}); err != nil && !strings.Contains(err.Error(), concurrency.ErrElectionNoLeader.Error()) {
				t.Errorf("Leader %s: %v", name, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if n, cli := sideMade(t, loopOf(tc.ids[0])); n != 1 || cli == nil {
		t.Errorf("%d side clients after 8 first Lock and Election calls at once; want 1", n)
	}
}

// TestTheSideClientClosesOnStop is #1099's ruling on the lazy side
// client: a node's stop closes the client it made for its side servers,
// whether a call made it, none did, or the first call came as it stopped.
func TestTheSideClientClosesOnStop(t *testing.T) {
	for _, tt := range []struct {
		name string
		lock bool // a Lock before the stop
		race bool // a Lock as the stop comes
	}{{"made", true, false}, {"not made", false, false}, {"made as it stops", false, true}} {
		t.Run(tt.name, func(t *testing.T) {
			loopOf := watchLoops(t)
			tc := newTestClusterOf(t, 1, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			waitLeader(t, ctx, tc)
			l := loopOf(tc.ids[0])
			if tt.lock {
				if _, err := v3lockpb.NewLockClient(plainGRPC(t, tc)).Lock(ctx, &v3lockpb.LockRequest{Name: []byte("l")}); err != nil {
					t.Fatal(err)
				}
			}
			done := make(chan struct{})
			if tt.race {
				conn := plainGRPC(t, tc)
				go func() {
					defer close(done)
					_, _ = v3lockpb.NewLockClient(conn).Lock(ctx, &v3lockpb.LockRequest{Name: []byte("l")})
				}()
			} else {
				close(done)
			}
			tc.stopNode(t, 0)
			<-done
			// Run returned: the loop is done, and its fields are still.
			n, cli := l.sideMade, l.sideSelf
			switch {
			case n > 1 || (n == 1) != (cli != nil):
				t.Errorf("%d side clients made, client %v", n, cli != nil)
			case tt.lock && cli == nil:
				t.Error("no side client after a Lock")
			case !tt.lock && !tt.race && cli != nil:
				t.Error("a side client with no Lock or Election call")
			case cli != nil && cli.Ctx().Err() == nil:
				t.Error("the side client is open after the node stopped")
			}
		})
	}
}

// TestAStoppingNodeMakesNoSideClient is #1099's ruling on the lazy side
// client: a node that is stopping, as a leader that leaves, makes no
// client for a first Lock or Election call; the call gets etcd's answer
// of a stopped server.
func TestAStoppingNodeMakesNoSideClient(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.client(t)
	waitMembers(t, c, 3)
	lead := slices.Index(tc.endpoints[:3], tc.leaderEndpoint(t, c))
	lock := &sideMethods[slices.IndexFunc(sideMethods, func(m sideMethod) bool { return m.path == "/v3lockpb.Lock/Lock" })]
	var once sync.Once
	type result struct {
		err  error
		made int
		cli  *clientv3.Client
	}
	got := make(chan result, 1)
	hook := func(l *loop) {
		if l.leaveBy.IsZero() || l.n.id != tc.ids[lead] {
			return
		}
		once.Do(func() {
			_, err := l.sideServersFor(lock)
			got <- result{err, l.sideMade, l.sideSelf}
		})
	}
	testAfterStopCheck.Store(&hook)
	t.Cleanup(func() { testAfterStopCheck.Store(nil) })
	tc.stopNode(t, lead)
	select {
	case r := <-got:
		if !errors.Is(r.err, rpctypes.ErrGRPCStopped) || r.made != 0 || r.cli != nil {
			t.Errorf("a first Lock on node %d as it leaves: %v, %d side clients made; want %v and none", lead+1, r.err, r.made, rpctypes.ErrGRPCStopped)
		}
	default:
		t.Fatalf("node %d, the leader, stopped with no leave", lead+1)
	}
}
