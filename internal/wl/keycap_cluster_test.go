package wl

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

// A flood of new keys from many clients at once stops at the key cap
// (#998): a node of one member at its least budget, 64 clients each
// putting new keys until NOSPACE, and once every write has applied the
// store's tables are within the cap. The writes in flight are what the
// held growth counts: checked against the tables alone, each of the
// writes admitted before the last ones applied passed.
func TestAFloodOfNewKeysStopsAtTheKeyCap(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a node's tables to its key cap: some 50,000 keys")
	}
	var seen atomic.Pointer[node]
	hook := func(n *node, kind uint8, msg []byte) { seen.Store(n) }
	testAdmit.Store(&hook)
	t.Cleanup(func() { testAdmit.Store(nil) })
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = leastBudget(startFollowers(1, false)) })
	cli := tc.client(t)
	var refused, taken atomic.Int64
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for g := range 64 {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				_, err := cli.Put(ctx, fmt.Sprintf("/flood/%02d/key-%07d", g, i), "v")
				switch {
				case err == nil:
					taken.Add(1)
				case errors.Is(err, rpctypes.ErrGRPCNoSpace), strings.Contains(err.Error(), "database space exceeded"):
					refused.Add(1)
					return
				default:
					t.Errorf("client %d's put %d: %v", g, i, err)
					return
				}
			}
		})
	}
	wg.Wait()
	if refused.Load() != 64 {
		t.Fatalf("%d of 64 clients were refused NOSPACE, after %d keys", refused.Load(), taken.Load())
	}
	n := seen.Load()
	tc.stop(t)
	if got, limit := n.st.tableBytes(), n.keyCap(); got > limit {
		t.Fatalf("after %d new keys from 64 clients at once, the tables take %d bytes, past the key cap %d by %d", taken.Load(), got, limit, got-limit)
	}
	if n.capHeld != 0 {
		t.Fatalf("with every write applied, %d bytes are still held", n.capHeld)
	}
	t.Logf("%d new keys taken, the tables at %d of the cap's %d bytes", taken.Load(), n.st.tableBytes(), n.keyCap())
}
