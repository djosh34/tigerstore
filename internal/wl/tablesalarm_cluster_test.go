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
	"unsafe"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// refusedNoSpace reports whether err is etcd's NOSPACE refusal.
func refusedNoSpace(err error) bool {
	return err != nil && (errors.Is(err, rpctypes.ErrGRPCNoSpace) || strings.Contains(err.Error(), "database space exceeded"))
}

// histKeys is how many keys the tables' tests update.
const histKeys = 1000

// putHistKeys puts the keys the tables' tests update.
func putHistKeys(ctx context.Context, t *testing.T, cli *clientv3.Client) {
	t.Helper()
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := g; i < histKeys; i += 16 {
				if _, err := cli.Put(ctx, fmt.Sprintf("/hist/%04d", i), "v"); err != nil {
					t.Errorf("key %d: %v", i, err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// updateUntilNoSpace has 64 clients, spread over clis, update the
// tables' tests' keys with 10-byte values until each is refused NOSPACE,
// or until stopAt updates were taken. It returns the updates taken and
// the clients refused.
func updateUntilNoSpace(ctx context.Context, t *testing.T, clis []*clientv3.Client, stopAt int64) (taken, refused int64) {
	t.Helper()
	var tk, rf atomic.Int64
	var wg sync.WaitGroup
	for g := range 64 {
		cli := clis[g%len(clis)]
		wg.Go(func() {
			for i := 0; tk.Load() < stopAt; i++ {
				_, err := cli.Put(ctx, fmt.Sprintf("/hist/%04d", (g*7919+i)%histKeys), "0123456789")
				if refusedNoSpace(err) {
					rf.Add(1)
					return
				}
				if err != nil {
					t.Errorf("client %d's update %d: %v", g, i, err)
					return
				}
				tk.Add(1)
			}
		})
	}
	wg.Wait()
	return tk.Load(), rf.Load()
}

// hasNoSpace reports whether alarms hold member's NOSPACE alarm.
func hasNoSpace(alarms []*pb.AlarmMember, member uint64) bool {
	for _, a := range alarms {
		if a.MemberID == member && a.Alarm == pb.AlarmType_NOSPACE {
			return true
		}
	}
	return false
}

// worstLimit is the slab's limit on a node with budget and followers,
// its buffers at their worst, and its tables at tables: what relimit
// leaves the slab with Go's need at the buffers' worst. A test's nodes
// share one process, whose live heap each node's goNeed counts, so the
// limit a node computed in a test is no measure of it.
func worstLimit(budget int64, followers int, tables int64) int64 {
	return budget - sizeFor(budget).worst(budget, followers) - tables
}

// histEntBytes is a history entry's size.
const histEntBytes = int64(unsafe.Sizeof(histEnt{}))

// Updates of keys the store has, and no compaction, stop at the tables'
// line (#1034): a node of one member at its least budget, 1,000 keys and
// 64 clients updating them with 10-byte values. Each update keeps its
// key's earlier state as a history entry, which the key cap never
// refuses; the quota, etcd's 2 GiB, let some 51 million in, past the
// whole budget. Now each client is refused NOSPACE, the node's alarm is
// up, the tables stay within the line, and the slab's limit stays
// positive. Before the fix, every update was taken to three times the
// line's worth of history.
func TestUpdatesStopAtTheTablesLine(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a node's tables with history: some 250,000 updates")
	}
	var seen atomic.Pointer[node]
	var leastLimit atomic.Int64
	leastLimit.Store(1 << 62)
	hook := func(n *node, _ uint8, _ []byte) {
		seen.Store(n)
		if l := n.st.limit; l < leastLimit.Load() {
			leastLimit.Store(l)
		}
	}
	testAdmit.Store(&hook)
	t.Cleanup(func() { testAdmit.Store(nil) })
	budget := leastBudget(startFollowers(1, false))
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = budget })
	cli := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	putHistKeys(ctx, t, cli)
	line := tablesLineOf(budget)
	start := time.Now()
	taken, refused := updateUntilNoSpace(ctx, t, []*clientv3.Client{cli}, 3*line/histEntBytes)
	took := time.Since(start)
	alarms, err := cli.AlarmList(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n := seen.Load()
	tc.stop(t)
	tables, limit := n.st.tableBytes(), n.st.limit
	worst := worstLimit(budget, startFollowers(1, false), tables)
	t.Logf("budget %d MiB, line %d bytes: %d updates taken in %v, %d of 64 clients refused; the tables at %d bytes (%+d past the line), the slab's limit %d bytes, least %d as writes were admitted, %d at the buffers' worst",
		budget>>20, line, taken, took.Round(time.Millisecond), refused, tables, tables-line, limit, leastLimit.Load(), worst)
	if refused != 64 {
		t.Fatalf("%d of 64 clients were refused NOSPACE, after %d updates: the tables at %d bytes against a line of %d, the slab's limit %d", refused, taken, tables, line, limit)
	}
	if !hasNoSpace(alarms.Alarms, tc.ids[0]) {
		t.Fatalf("the alarms are %v, want the node's NOSPACE", alarms.Alarms)
	}
	if tables > line {
		t.Fatalf("the tables take %d bytes, past the line %d by %d", tables, line, tables-line)
	}
	if limit < 0 || leastLimit.Load() < 0 || worst < 0 {
		t.Fatalf("the slab's limit went to %d bytes, %d at its least, %d at the buffers' worst", limit, leastLimit.Load(), worst)
	}
}

// The tables' alarm clears after a compaction and a disarm (#1034), as
// etcd's quota alarm does: a node of one member filled with history
// until NOSPACE. Disarmed with its tables still at the line, the next
// update is refused and the alarm is up again. Compacted at its revision
// and disarmed once, an update is taken once the trim ends, and the alarm
// stays down.
func TestTheTablesAlarmClearsAfterCompactAndDisarm(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a node's tables with history: some 250,000 updates")
	}
	budget := leastBudget(startFollowers(1, false))
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = budget })
	cli := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	putHistKeys(ctx, t, cli)
	taken, refused := updateUntilNoSpace(ctx, t, []*clientv3.Client{cli}, 3*tablesLineOf(budget)/histEntBytes)
	if refused != 64 {
		t.Fatalf("%d of 64 clients were refused NOSPACE, after %d updates", refused, taken)
	}
	disarm := &clientv3.AlarmMember{MemberID: tc.ids[0], Alarm: pb.AlarmType_NOSPACE}
	// Disarmed with the tables still at the line, the next update is
	// refused, and the alarm is up again, as etcd's is at its next write
	// over the quota.
	if _, err := cli.AlarmDisarm(ctx, disarm); err != nil {
		t.Fatal(err)
	}
	if _, err := cli.Put(ctx, "/hist/0000", "still full"); !refusedNoSpace(err) {
		t.Fatalf("an update after a disarm with the tables still at the line: %v, want NOSPACE", err)
	}
	alarms, err := cli.AlarmList(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !hasNoSpace(alarms.Alarms, tc.ids[0]) {
		t.Fatalf("after a disarm with the tables still at the line and an update refused, the alarms are %v, want the node's NOSPACE", alarms.Alarms)
	}
	// A compaction, then one disarm. Until the trim ends, an update is
	// refused at admission with no alarm raised (refuseTables); then it is
	// taken.
	r, err := cli.Get(ctx, "/hist/0000")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cli.Compact(ctx, r.Header.Revision); err != nil {
		t.Fatalf("a compaction under NOSPACE: %v", err)
	}
	if _, err := cli.AlarmDisarm(ctx, disarm); err != nil {
		t.Fatal(err)
	}
	tries, until := 0, time.Now().Add(15*time.Second)
	for {
		tries++
		_, err := cli.Put(ctx, "/hist/0000", "after")
		if err == nil {
			break
		}
		if !refusedNoSpace(err) {
			t.Fatal(err)
		}
		if time.Now().After(until) {
			t.Fatalf("an update still refused 15 s after the compaction and the disarm (%d tries)", tries)
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := range 100 {
		if _, err := cli.Put(ctx, fmt.Sprintf("/hist/%04d", i), "after"); err != nil {
			t.Fatalf("update %d after the disarm: %v", i, err)
		}
	}
	if alarms, err = cli.AlarmList(ctx); err != nil {
		t.Fatal(err)
	}
	if len(alarms.Alarms) != 0 {
		t.Fatalf("after the compaction, one disarm and 100 updates, the alarms are %v, want none", alarms.Alarms)
	}
	t.Logf("%d updates filled the tables; after the compaction and one disarm, an update was taken at try %d", taken, tries)
}

// The members admit against the least line of those that announced a
// budget (#1034): three members, the third at the least budget of a
// cluster of three and the others at twice it, and 64 clients updating
// through the first two alone. Their admissions hold the history of the
// writes not yet applied to the third's line, and stop there: what the
// two admitting at once took its tables past the line by is logged, and
// the slab's limit at its buffers' worst stays positive.
func TestTheMembersAdmitAtTheSmallestMembersLine(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a member's tables with history: some 500,000 updates")
	}
	small := leastBudget(startFollowers(3, false))
	var third atomic.Pointer[node]
	testLoops = func(id uint64, l *loop) {
		if id == 3 {
			third.Store(l.n)
		}
	}
	t.Cleanup(func() { testLoops = nil })
	tc := newTestClusterOf(t, 3, func(tc *testCluster) {
		tc.budget = 2 * small
		tc.config = func(cfg *Config) {
			if cfg.ID == 3 {
				cfg.MemoryBudget = small
			}
		}
	})
	clis := []*clientv3.Client{tc.clientOf(t, tc.endpoints[0]), tc.clientOf(t, tc.endpoints[1])}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	putHistKeys(ctx, t, clis[0])
	line := tablesLineOf(small)
	taken, refused := updateUntilNoSpace(ctx, t, clis, 3*line/histEntBytes)
	alarms, err := clis[0].AlarmList(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n := third.Load()
	tc.stop(t)
	tables := n.st.tableBytes()
	worst := worstLimit(small, startFollowers(3, false), tables)
	t.Logf("the third member's budget %d MiB, line %d bytes: %d updates taken through the others, %d of 64 clients refused; its tables at %d bytes (%+d past its line), its slab's limit at its buffers' worst %d bytes",
		small>>20, line, taken, refused, tables, tables-line, worst)
	if refused != 64 {
		t.Fatalf("%d of 64 clients were refused NOSPACE, after %d updates: the third member's tables at %d bytes against its line of %d", refused, taken, tables, line)
	}
	if !hasNoSpace(alarms.Alarms, 3) {
		t.Fatalf("the alarms are %v, want the third member's NOSPACE", alarms.Alarms)
	}
	if worst < 0 {
		t.Fatalf("the third member's slab's limit at its buffers' worst is %d bytes", worst)
	}
}

// A member's own check raises its alarm for the cluster (#1034): three
// members, the third's own line (Config.TablesLine) 4 MiB below the line
// of the budget it announces, which the others admit against, and 64
// clients updating through the first two alone. Nothing the others
// check stops them before the third's line: its own check after each
// apply raises its alarm, which it proposed itself, and the writes stop
// short of the line they admit against. As for a member whose budget is
// not announced, as during an upgrade, or one the others admit past.
func TestAMembersOwnCheckRaisesItsNoSpaceForTheCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a member's tables with history: some 500,000 updates")
	}
	small := leastBudget(startFollowers(3, false))
	own := tablesLineOf(small) - 4<<20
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
	clis := []*clientv3.Client{tc.clientOf(t, tc.endpoints[0]), tc.clientOf(t, tc.endpoints[1])}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	putHistKeys(ctx, t, clis[0])
	taken, refused := updateUntilNoSpace(ctx, t, clis, 3*tablesLineOf(small)/histEntBytes)
	alarms, err := clis[0].AlarmList(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n := third.Load()
	tc.stop(t)
	tables, asked := n.st.tableBytes(), n.noSpaceAsked
	t.Logf("the third member's own line %d bytes, the others' %d: %d updates taken through the others, %d of 64 clients refused; its tables at %d bytes (%+d past its own line); it asked for its alarm at index %d",
		own, tablesLineOf(small), taken, refused, tables, tables-own, asked)
	if refused != 64 {
		t.Fatalf("%d of 64 clients were refused NOSPACE, after %d updates", refused, taken)
	}
	if !hasNoSpace(alarms.Alarms, 3) {
		t.Fatalf("the alarms are %v, want the third member's NOSPACE", alarms.Alarms)
	}
	if asked == 0 {
		t.Fatal("the third member never proposed its alarm: its own check did not raise it")
	}
	if tables >= tablesLineOf(small) {
		t.Fatalf("the third member's tables reached %d bytes, the others' line %d: the others' admission stopped the writes, not its alarm", tables, tablesLineOf(small))
	}
}

// How far past a member's line the log ahead of its alarm's entry takes
// its tables with a slow quorum (#1034, #1038's review and ruling): three
// members at the least budget of three, the third's own line just past
// an empty store's tables and some 21 MiB below the line the others
// admit against (Config.TablesLine), so that only its alarm stops the
// writes; every log's write slowed to 20 ms; and 4,096 clients through
// the first two, each with a Txn of 128 updates in flight, of 1,000 keys
// of 4 bytes with empty values: the least log an update takes, some 15
// bytes, each 56 bytes of history. The uncommitted proposals hold at most
// budget/16 of log. What the writes in flight took the tables past the
// line by is logged, and held within tablesMargin by each member's share
// of writes in flight (inflight.go): 12.55 MiB at 137 MiB before.
func TestTheLogAheadOfTheTablesAlarmWithASlowQuorum(t *testing.T) {
	if testing.Short() {
		t.Skip("a slow quorum and 4,096 clients")
	}
	testLogWriteDelay.Store(int64(20 * time.Millisecond))
	t.Cleanup(func() { testLogWriteDelay.Store(0) })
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
	short := func(i int) string { return fmt.Sprintf("h%03d", i%histKeys) }
	for i := range histKeys {
		if _, err := clis[0].Put(ctx, short(i), ""); err != nil {
			t.Fatal(err)
		}
	}
	const clients, ops = 4096, 128
	var taken, refused, busy atomic.Int64
	var wg sync.WaitGroup
	for g := range clients {
		cli := clis[g%len(clis)]
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				from := g*ops + i*7
				puts := make([]clientv3.Op, 0, ops)
				for k := range ops {
					puts = append(puts, clientv3.OpPut(short(from+k), ""))
				}
				_, err := cli.Txn(ctx).Then(puts...).Commit()
				switch {
				case err == nil:
					taken.Add(ops)
				case refusedNoSpace(err):
					refused.Add(1)
					return
				case strings.Contains(err.Error(), "too many requests"):
					busy.Add(1)
					time.Sleep(10 * time.Millisecond)
				default:
					t.Errorf("client %d's Txn %d: %v", g, i, err)
					return
				}
			}
		})
	}
	wg.Wait()
	n := third.Load()
	tc.stop(t)
	tables := n.st.tableBytes()
	window := small / 16
	t.Logf("budget %d MiB, the third member's own line %d bytes, the others' %d: %d updates taken, %d of %d clients refused, %d refusals of too many requests; its tables at %d bytes, %+d past its own line, against tablesMargin %d; the uncommitted window %d bytes of log, some %d bytes of history at 15 bytes an update",
		small>>20, own, tablesLineOf(small), taken.Load(), refused.Load(), clients, busy.Load(), tables, tables-own, int64(tablesMargin), window, window/15*histEntBytes)
	if refused.Load() != clients {
		t.Fatalf("%d of %d clients were refused NOSPACE, after %d updates", refused.Load(), clients, taken.Load())
	}
	if tables >= tablesLineOf(small) {
		t.Fatalf("the third member's tables reached %d bytes, the others' line %d: the measure is cut short there, not at the log ahead of the alarm", tables, tablesLineOf(small))
	}
	if over := tables - own; over > tablesMargin {
		t.Fatalf("the log ahead of the alarm took the tables %d bytes past the line, past tablesMargin %d", over, int64(tablesMargin))
	}
}

// How far past the line members admitting at once take the tables with a
// slow quorum, every budget announced (#1038's ruling): three members at
// the least budget of three, the line the same on each and admitted
// against, every log's write slowed to 20 ms, and 4,096 clients through
// the first two, each with a Txn of 128 updates of 4-byte keys and empty
// values in flight. Each admitting member holds the history of its own
// writes in flight, not the other's. What the two took the tables past
// the line by is logged; tablesMargin must hold it.
func TestMembersAdmittingAtOnceWithASlowQuorum(t *testing.T) {
	if testing.Short() {
		t.Skip("a slow quorum and 4,096 clients")
	}
	testLogWriteDelay.Store(int64(20 * time.Millisecond))
	t.Cleanup(func() { testLogWriteDelay.Store(0) })
	small := leastBudget(startFollowers(3, false))
	nodes := make([]atomic.Pointer[node], 3)
	testLoops = func(id uint64, l *loop) { nodes[id-1].Store(l.n) }
	t.Cleanup(func() { testLoops = nil })
	tc := newTestClusterOf(t, 3, func(tc *testCluster) { tc.budget = small })
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	var clis []*clientv3.Client
	for i := range 64 {
		clis = append(clis, tc.clientOf(t, tc.endpoints[i%2]))
	}
	short := func(i int) string { return fmt.Sprintf("h%03d", i%histKeys) }
	for i := range histKeys {
		if _, err := clis[0].Put(ctx, short(i), ""); err != nil {
			t.Fatal(err)
		}
	}
	const clients, ops = 4096, 128
	var taken, refused atomic.Int64
	var wg sync.WaitGroup
	for g := range clients {
		cli := clis[g%len(clis)]
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				from := g*ops + i*7
				puts := make([]clientv3.Op, 0, ops)
				for k := range ops {
					puts = append(puts, clientv3.OpPut(short(from+k), ""))
				}
				_, err := cli.Txn(ctx).Then(puts...).Commit()
				switch {
				case err == nil:
					taken.Add(ops)
				case refusedNoSpace(err):
					refused.Add(1)
					return
				case strings.Contains(err.Error(), "too many requests"):
					time.Sleep(10 * time.Millisecond)
				default:
					t.Errorf("client %d's Txn %d: %v", g, i, err)
					return
				}
			}
		})
	}
	wg.Wait()
	tc.stop(t)
	line, most := tablesLineOf(small), int64(0)
	for i := range nodes {
		most = max(most, nodes[i].Load().st.tableBytes())
	}
	t.Logf("budget %d MiB, line %d bytes: %d updates taken, %d of %d clients refused; the tables at most %d bytes, %+d past the line, against tablesMargin %d",
		small>>20, line, taken.Load(), refused.Load(), clients, most, most-line, int64(tablesMargin))
	if refused.Load() != clients {
		t.Fatalf("%d of %d clients were refused NOSPACE, after %d updates", refused.Load(), clients, taken.Load())
	}
	if over := most - line; over > tablesMargin {
		t.Fatalf("members admitting at once took the tables %d bytes past the line, past tablesMargin %d", over, int64(tablesMargin))
	}
}

// A node that starts with its tables past its line raises NOSPACE once
// its replay ends, with no write (#1034): a node of one member with no
// budget fills its tables with history past the line of its least
// budget, and starts again with that budget and no checkpoint since, so
// its start replays the log. The check is skipped while the replay goes
// on, whose own alarm would be further on in the log, and runs as it
// ends.
func TestAStartPastTheLineRaisesNoSpaceAfterItsReplay(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a node's tables with history: some 250,000 updates")
	}
	budget := leastBudget(startFollowers(1, false))
	type started struct{ recoveredCommit, snapIndex uint64 }
	var starts []started
	var mu sync.Mutex
	testLoops = func(id uint64, l *loop) {
		mu.Lock()
		defer mu.Unlock()
		starts = append(starts, started{l.n.recoveredCommit, l.n.storage.snapIndex})
	}
	t.Cleanup(func() { testLoops = nil })
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(cfg *Config) { cfg.CheckpointLog = 1 << 40 }
	})
	cli := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	putHistKeys(ctx, t, cli)
	updates := budget/4/histEntBytes + 20_000
	if taken, refused := updateUntilNoSpace(ctx, t, []*clientv3.Client{cli}, updates); refused != 0 || taken < updates {
		t.Fatalf("with no budget, %d updates taken and %d clients refused, want %d and none", taken, refused, updates)
	}
	if err := cli.Close(); err != nil {
		t.Fatal(err)
	}
	tc.stopNode(t, 0)
	tc.budget = budget
	tc.startNode(t, 0)
	// Not tc.client, which waits for a write to be taken.
	cli = tc.rawClient(t, tc.endpoints...)
	until := time.Now().Add(30 * time.Second)
	for {
		alarms, err := cli.AlarmList(ctx)
		if err == nil && hasNoSpace(alarms.Alarms, tc.ids[0]) {
			break
		}
		if time.Now().After(until) {
			t.Fatalf("30 s after a start with its tables past its line, with no write, the alarms are %v (%v), want its NOSPACE", alarms, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	again := starts[len(starts)-1]
	mu.Unlock()
	if len(starts) != 2 || again.recoveredCommit <= again.snapIndex {
		t.Fatalf("the second start recovered commit %d over a checkpoint at %d (%d starts), want a replay", again.recoveredCommit, again.snapIndex, len(starts))
	}
	if _, err := cli.Put(ctx, "/hist/0000", "x"); !refusedNoSpace(err) {
		t.Fatalf("an update after the alarm: %v, want NOSPACE", err)
	}
	t.Logf("the start replayed from the checkpoint at %d to the commit %d, and raised NOSPACE", again.snapIndex, again.recoveredCommit)
}
