package wl

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// shortKey is the i-th of the slow floods' keys: 4 bytes.
func shortKey(i int) string { return fmt.Sprintf("h%03d", i%histKeys) }

// slowFlood has clients, spread over clis, each keep a Txn of ops updates
// of the short keys, with empty values, in flight until each is refused
// NOSPACE. A refusal as too many requests, or a write timed out, is
// waited out. It returns the updates taken, the clients refused NOSPACE,
// and the refusals as too many requests and timeouts.
func slowFlood(ctx context.Context, t *testing.T, clis []*clientv3.Client, clients, ops int) (taken, refused, busy int64) {
	t.Helper()
	var tk, rf, bs atomic.Int64
	var wg sync.WaitGroup
	for g := range clients {
		cli := clis[g%len(clis)]
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				from := g*ops + i*7
				puts := make([]clientv3.Op, 0, ops)
				for k := range ops {
					puts = append(puts, clientv3.OpPut(shortKey(from+k), ""))
				}
				_, err := cli.Txn(ctx).Then(puts...).Commit()
				switch {
				case err == nil:
					tk.Add(int64(ops))
				case refusedNoSpace(err):
					rf.Add(1)
					return
				case strings.Contains(err.Error(), "too many requests"):
					bs.Add(1)
					time.Sleep(10 * time.Millisecond)
				case strings.Contains(err.Error(), msgTimeout):
					// Admitted and not applied in time, as under -race
					// in CI with the lagging member's applies held: it may
					// still apply, which the tables measured count.
					bs.Add(1)
				default:
					t.Errorf("client %d's Txn %d: %v", g, i, err)
					return
				}
			}
		})
	}
	wg.Wait()
	return tk.Load(), rf.Load(), bs.Load()
}

// A member that lags in applying raises its alarm as the crossing of its
// line is committed, so the log ahead of its alarm's entry stays within
// the margin (#1038's ruling on the margin): three members at the least
// budget of three, the third's own line 21 MiB below the line the others
// admit against (Config.TablesLine), so that only its alarm stops the
// writes, and its applies held while 4,096 clients through the first two
// each keep a Txn of 128 updates of 4-byte keys with empty values in
// flight, every log's write slowed to 20 ms. Its tables, once it applied
// what was committed, stay within tablesMargin of its line. Before, its
// check ran only after its applies: the others' writes ran to their own
// line, 21 MiB past its own, before anything stopped them.
func TestALaggingMembersAlarmHoldsTheLogAheadWithinTheMargin(t *testing.T) {
	if testing.Short() {
		t.Skip("a slow quorum, a lagging member and 4,096 clients")
	}
	testLogWriteDelay.Store(int64(20 * time.Millisecond))
	t.Cleanup(func() { testLogWriteDelay.Store(0) })
	var holding atomic.Bool
	hold := func(n *node) bool { return n.id == 3 && holding.Load() }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })
	small := leastBudget(startFollowers(3, false))
	own := int64(9 << 20) // just past an empty store's 8 MiB hash index and 1,000 keys
	var third atomic.Pointer[node]
	testLoops = func(id uint64, l *loop) {
		if id == 3 {
			third.Store(l.n)
		}
	}
	t.Cleanup(func() { testLoops = nil })
	tc := newTestClusterOf(t, 3, func(tc *testCluster) {
		tc.budget = small
		tc.config = func(cfg *Config) {
			if cfg.ID == 3 {
				cfg.TablesLine = own
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	var clis []*clientv3.Client
	for i := range 64 {
		clis = append(clis, tc.clientOf(t, tc.endpoints[i%2]))
	}
	for i := range histKeys {
		if _, err := clis[0].Put(ctx, shortKey(i), ""); err != nil {
			t.Fatal(err)
		}
	}
	holding.Store(true)
	const clients, ops = 4096, 128
	taken, refused, busy := slowFlood(ctx, t, clis, clients, ops)
	holding.Store(false)
	// A linearizable read through the third waits until it applied what
	// was committed.
	third3 := tc.rawClient(t, tc.endpoints[2])
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if _, err := third3.Get(ctx, shortKey(0)); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the third member never served a read after its applies went on: %v", err)
		}
	}
	alarms, err := clis[0].AlarmList(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n := third.Load()
	tc.stop(t)
	tables := n.st.tableBytes()
	t.Logf("budget %d MiB, the third member's own line %d bytes, the others' %d: its applies held, %d updates taken, %d of %d clients refused NOSPACE, %d refusals of too many requests; once applied, its tables at %d bytes, %+d past its own line, against tablesMargin %d",
		small>>20, own, tablesLineOf(small), taken, refused, clients, busy, tables, tables-own, int64(tablesMargin))
	if refused != clients {
		t.Fatalf("%d of %d clients were refused NOSPACE, after %d updates", refused, clients, taken)
	}
	if !hasNoSpace(alarms.Alarms, 3) {
		t.Fatalf("the alarms are %v, want the third member's NOSPACE", alarms.Alarms)
	}
	if over := tables - own; over > tablesMargin {
		t.Fatalf("the log ahead of the lagging member's alarm took its tables %d bytes past its line, past tablesMargin %d", over, int64(tablesMargin))
	}
}

// slowQuorum starts three members at the least budget of three, every
// log's write slowed to 20 ms, the third's own line own if not 0, and puts
// the short keys. It returns the cluster, 64 clients through the first two
// members, and the three nodes as their loops start.
func slowQuorum(t *testing.T, ctx context.Context, own int64) (*testCluster, []*clientv3.Client, []*atomic.Pointer[node]) {
	t.Helper()
	testLogWriteDelay.Store(int64(20 * time.Millisecond))
	t.Cleanup(func() { testLogWriteDelay.Store(0) })
	nodes := []*atomic.Pointer[node]{{}, {}, {}}
	testLoops = func(id uint64, l *loop) { nodes[id-1].Store(l.n) }
	t.Cleanup(func() { testLoops = nil })
	small := leastBudget(startFollowers(3, false))
	tc := newTestClusterOf(t, 3, func(tc *testCluster) {
		tc.budget = small
		tc.config = func(cfg *Config) {
			if cfg.ID == 3 && own != 0 {
				cfg.TablesLine = own
			}
		}
	})
	var clis []*clientv3.Client
	for i := range 64 {
		clis = append(clis, tc.clientOf(t, tc.endpoints[i%2]))
	}
	for i := range histKeys {
		if _, err := clis[0].Put(ctx, shortKey(i), ""); err != nil {
			t.Fatal(err)
		}
	}
	return tc, clis, nodes
}

// The log ahead of a member's alarm's entry stays within the margin with
// a slow quorum (#1034, #1038's ruling on the margin): three members at
// the least budget of three, the third's own line just past an empty
// store's tables and some 21 MiB below the line the others admit against
// (Config.TablesLine), so that only its alarm stops the writes, and 4,096
// clients through the first two, each with a Txn of 128 updates of 4-byte
// keys with empty values in flight: the least log an update takes, some
// 15 bytes, each 56 bytes of history. Before the shares of writes in
// flight (inflight.go), 12.55 MiB at 137 MiB.
func TestTheLogAheadOfTheTablesAlarmWithASlowQuorum(t *testing.T) {
	if testing.Short() {
		t.Skip("a slow quorum and 4,096 clients")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	own := int64(9 << 20) // just past an empty store's 8 MiB hash index and 1,000 keys
	tc, clis, nodes := slowQuorum(t, ctx, own)
	const clients, ops = 4096, 128
	taken, refused, busy := slowFlood(ctx, t, clis, clients, ops)
	n := nodes[2].Load()
	tc.stop(t)
	tables := n.st.tableBytes()
	t.Logf("the third member's own line %d bytes: %d updates taken, %d of %d clients refused NOSPACE, %d refusals of too many requests or timeouts; its tables at %d bytes, %+d past its own line, against tablesMargin %d",
		own, taken, refused, clients, busy, tables, tables-own, int64(tablesMargin))
	if refused != clients {
		t.Fatalf("%d of %d clients were refused NOSPACE, after %d updates", refused, clients, taken)
	}
	if over := tables - own; over > tablesMargin {
		t.Fatalf("the log ahead of the alarm took the tables %d bytes past the line, past tablesMargin %d", over, int64(tablesMargin))
	}
}

// Members admitting at once stay within the margin with a slow quorum,
// every budget announced (#1038's ruling on the margin): three members at
// the least budget of three, the same line on each, and 4,096 clients
// through the first two as above. Each admitting member holds the growth
// of its own writes in flight, not the other's; its share near the line
// holds that. Before the shares, 3.42 MiB at 137 MiB.
func TestMembersAdmittingAtOnceWithASlowQuorum(t *testing.T) {
	if testing.Short() {
		t.Skip("a slow quorum and 4,096 clients")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	tc, clis, nodes := slowQuorum(t, ctx, 0)
	const clients, ops = 4096, 128
	taken, refused, busy := slowFlood(ctx, t, clis, clients, ops)
	tc.stop(t)
	line, most := tablesLineOf(leastBudget(startFollowers(3, false))), int64(0)
	for _, p := range nodes {
		most = max(most, p.Load().st.tableBytes())
	}
	t.Logf("line %d bytes: %d updates taken, %d of %d clients refused NOSPACE, %d refusals of too many requests or timeouts; the tables at most %d bytes, %+d past the line, against tablesMargin %d",
		line, taken, refused, clients, busy, most, most-line, int64(tablesMargin))
	if refused != clients {
		t.Fatalf("%d of %d clients were refused NOSPACE, after %d updates", refused, clients, taken)
	}
	if over := most - line; over > tablesMargin {
		t.Fatalf("members admitting at once took the tables %d bytes past the line, past tablesMargin %d", over, int64(tablesMargin))
	}
}
