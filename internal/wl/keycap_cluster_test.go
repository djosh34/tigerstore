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
	clientv3 "go.etcd.io/etcd/client/v3"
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

// The key cap's refusal clears once keys are deleted and compacted away,
// for a key of any size, on an idle node (#998, N1, option (a)): a node
// of one member filled with short keys until NOSPACE, its alarm list
// empty and an update still taken; then every key deleted and the store
// compacted, and with no other write a key of another size class, in a
// new directory, is taken. Nothing is disarmed: the cap raises no alarm.
// A refused put never applies, and the compaction's trim, 4,096 keys an
// apply, went on only as other writes applied: the idle loop now goes on
// with it (idleTrim). The deletes' history it frees makes the room; the
// keys deleted at the compacted revision keep their entries and slots
// until a later compaction. Keys kept, more than one trim step of them,
// take the lowest ids, so the compaction's own apply frees nothing.
func TestTheKeyCapClearsAfterDeleteAndCompaction(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a node's tables to its key cap: some 30,000 keys")
	}
	var seen atomic.Pointer[node]
	hook := func(n *node, kind uint8, msg []byte) { seen.Store(n) }
	testAdmit.Store(&hook)
	t.Cleanup(func() { testAdmit.Store(nil) })
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = leastBudget(startFollowers(1, false)) })
	cli := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if _, err := cli.Put(ctx, "/keep", "0"); err != nil {
		t.Fatal(err)
	}
	// Keys kept, past one trim step: they take the lowest ids, so the
	// compaction's own apply trims only them, freeing nothing, and only
	// the trim that goes on after it frees the deleted keys' room.
	var pad sync.WaitGroup
	for g := range 16 {
		pad.Go(func() {
			for i := g; i < trimStep+128; i += 16 {
				if _, err := cli.Put(ctx, fmt.Sprintf("/kept/%05d", i), "v"); err != nil {
					t.Errorf("kept key %d: %v", i, err)
					return
				}
			}
		})
	}
	pad.Wait()
	noSpace := func(err error) bool {
		return err != nil && (errors.Is(err, rpctypes.ErrGRPCNoSpace) || strings.Contains(err.Error(), "database space exceeded"))
	}
	var taken atomic.Int64
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := 0; ; i++ {
				_, err := cli.Put(ctx, fmt.Sprintf("/f/%02d/%06d", g, i), "v")
				if noSpace(err) {
					return
				}
				if err != nil {
					t.Errorf("fill %d/%d: %v", g, i, err)
					return
				}
				taken.Add(1)
			}
		})
	}
	wg.Wait()
	long := "/another-directory/" + strings.Repeat("a-key-of-another-size-class-", 3)
	if _, err := cli.Put(ctx, long, "v"); !noSpace(err) {
		t.Fatalf("a new key at the cap, after %d keys: %v, want NOSPACE", taken.Load(), err)
	}
	if _, err := cli.Put(ctx, "/keep", "1"); err != nil {
		t.Fatalf("an update at the cap: %v", err)
	}
	alarms, err := cli.AlarmList(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(alarms.Alarms) != 0 {
		t.Fatalf("the key cap raised alarms %v, want none", alarms.Alarms)
	}
	del, err := cli.Delete(ctx, "/f/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if del.Deleted != taken.Load() {
		t.Fatalf("deleted %d keys, want the %d put", del.Deleted, taken.Load())
	}
	if _, err := cli.Compact(ctx, del.Header.Revision); err != nil {
		t.Fatal(err)
	}
	// No write but the new key's, which the cap refuses before it is
	// proposed, until it is taken.
	tries, until := 0, time.Now().Add(15*time.Second)
	for {
		tries++
		_, err := cli.Put(ctx, long, "v")
		if err == nil {
			break
		}
		if !noSpace(err) {
			t.Fatal(err)
		}
		if time.Now().After(until) {
			t.Fatalf("a key of another size still refused 15 s after the delete and the compaction, on an idle node (%d tries)", tries)
		}
		time.Sleep(10 * time.Millisecond)
	}
	n := seen.Load()
	tc.stop(t)
	t.Logf("%d short keys filled the cap; after the delete and the compaction, the key of %d bytes went in at try %d, the arena moved down %d times, tables %d of %d bytes",
		taken.Load(), len(long), tries, n.st.arenaCompactions, n.st.tableBytes(), n.keyCap())
}
