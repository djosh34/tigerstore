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

// floodClients is how many clients a slow flood runs: 4,096, each with a
// Txn of 128 updates in flight, some 7.5 MiB of log at once, about the
// uncommitted proposals' budget/16 at the least budget of three; 512
// under -race, where three nodes in one process under 4,096 lost their
// leader 7,366 times as clients saw it and took nothing (#1039's ci).
func floodClients() int {
	if raceBuild {
		return 512
	}
	return 4096
}

// starveAfter is how long a node may go with no write of a flood's
// clients through it taken and none refused NOSPACE, through refusals as
// too many requests, timeouts and elections, before its clients count as
// starved: a refusal that never clears fails the test, not waits it out.
// Per node, not per client: fewer Txns fit below the line than there are
// clients, so many take nothing until the alarm refuses them, while the
// stuck refusal (#1039's ci) stopped every client of a node.
const starveAfter = 30 * time.Second

// flood is what a slow flood's clients saw.
type flood struct {
	taken, refused, busy, timeouts, leaderless, starved atomic.Int64
}

func (f *flood) String() string {
	return fmt.Sprintf("%d updates taken, %d clients refused NOSPACE, %d refusals as too many requests, %d timeouts, %d answers of no leader or a leader changed, %d clients starved",
		f.taken.Load(), f.refused.Load(), f.busy.Load(), f.timeouts.Load(), f.leaderless.Load(), f.starved.Load())
}

// floodOps is how many updates each Txn of a slow flood holds: etcd's
// most a Txn takes.
const floodOps = 128

// slowFlood has clients, spread over clis, each keep a Txn of floodOps updates
// of the short keys, with empty values, in flight until each is refused
// NOSPACE. A refusal as too many requests, a write timed out and an
// answer of no leader are waited out, but once no client through one of
// clis had a write taken or refused NOSPACE for starveAfter, its clients
// are starved, and stop.
func slowFlood(ctx context.Context, t *testing.T, clis []*clientv3.Client, clients int) *flood {
	t.Helper()
	f := &flood{}
	// progress is when a write through each of clis was last answered,
	// taken or refused NOSPACE, in Unix nanoseconds.
	progress := make([]atomic.Int64, len(clis))
	for i := range progress {
		progress[i].Store(time.Now().UnixNano())
	}
	var wg sync.WaitGroup
	for g := range clients {
		c := g % len(clis)
		cli := clis[c]
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				if time.Since(time.Unix(0, progress[c].Load())) > starveAfter {
					f.starved.Add(1)
					return
				}
				from := g*floodOps + i*7
				puts := make([]clientv3.Op, 0, floodOps)
				for k := range floodOps {
					puts = append(puts, clientv3.OpPut(shortKey(from+k), ""))
				}
				_, err := cli.Txn(ctx).Then(puts...).Commit()
				switch {
				case err == nil:
					f.taken.Add(floodOps)
					progress[c].Store(time.Now().UnixNano())
				case refusedNoSpace(err):
					f.refused.Add(1)
					progress[c].Store(time.Now().UnixNano())
					return
				case strings.Contains(err.Error(), "too many requests"):
					f.busy.Add(1)
					time.Sleep(10 * time.Millisecond)
				case strings.Contains(err.Error(), msgTimeout):
					// Admitted and not applied in time: it may still
					// apply, which the tables measured count.
					f.timeouts.Add(1)
				case strings.Contains(err.Error(), "no leader"), strings.Contains(err.Error(), "leader changed"):
					f.leaderless.Add(1)
					time.Sleep(50 * time.Millisecond)
				default:
					t.Errorf("client %d's Txn %d: %v", g, i, err)
					return
				}
			}
		})
	}
	wg.Wait()
	return f
}

// heldSampler records, at each write a node admits, the growth it holds
// for its writes in flight against what it may hold (inFlightAllowance):
// the members' real held bytes in a running cluster.
type heldSampler struct {
	mu   sync.Mutex
	most map[uint64]int64 // each node's most held at an admission
	over map[uint64]int64 // each node's most held past its allowance
}

// sampleHeld installs a heldSampler as the admission hook.
func sampleHeld(t *testing.T) *heldSampler {
	h := &heldSampler{most: map[uint64]int64{}, over: map[uint64]int64{}}
	hook := func(n *node, kind uint8, _ []byte) {
		if kind != kTxn && kind != kPut {
			return
		}
		held, allowed := n.heldInFlight(), n.inFlightAllowance()
		h.mu.Lock()
		h.most[n.id] = max(h.most[n.id], held)
		if held > allowed {
			h.over[n.id] = max(h.over[n.id], held-allowed)
		}
		h.mu.Unlock()
	}
	testAdmit.Store(&hook)
	t.Cleanup(func() { testAdmit.Store(nil) })
	return h
}

// check fails t if a node held more in flight than it may, and returns
// the members' most held, together.
func (h *heldSampler) check(t *testing.T) int64 {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	var all int64
	for id, most := range h.most {
		all += most
		if h.over[id] > 0 {
			t.Errorf("node %d held %d bytes in flight past its allowance as it admitted a write", id, h.over[id])
		}
	}
	return all
}

// slowQuorum starts three members at the least budget of three, every
// log's write slowed to 20 ms, and puts the short keys. With unannounced,
// the third member's budget is that least one and announced to no one,
// and the others' twice it, so that its line is the least and only its
// own alarm stops the writes: the alarm-only path, as of an older
// member's during an upgrade. It returns the cluster, 64 clients through
// the first two members, the three nodes as their loops start, the
// third's line, and the line the others admit against.
func slowQuorum(t *testing.T, ctx context.Context, unannounced bool) (*testCluster, []*clientv3.Client, []*atomic.Pointer[node], int64, int64) {
	t.Helper()
	testLogWriteDelay.Store(int64(20 * time.Millisecond))
	t.Cleanup(func() { testLogWriteDelay.Store(0) })
	nodes := []*atomic.Pointer[node]{{}, {}, {}}
	testLoops = func(id uint64, l *loop) { nodes[id-1].Store(l.n) }
	t.Cleanup(func() { testLoops = nil })
	if raceBuild && !unannounced {
		// 512 clients under -race keep less in flight: with every budget
		// announced they met the share's 1 MiB only some runs, so a
		// smaller one, as 4,096 meet the real one. On the alarm-only path
		// they meet the share alone, and a smaller one let some clients
		// go 30 s with nothing taken, as others took the room first.
		testShare.Store(256 << 10)
		t.Cleanup(func() { testShare.Store(0) })
	}
	small := leastBudget(startFollowers(3, false))
	others := small
	if unannounced {
		others = 2 * small
		testUnannounced.Store(3)
		t.Cleanup(func() { testUnannounced.Store(0) })
	}
	tc := newTestClusterOf(t, 3, func(tc *testCluster) {
		tc.budget = others
		tc.config = func(cfg *Config) {
			if cfg.ID == 3 {
				cfg.MemoryBudget = small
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
	return tc, clis, nodes, tablesLineOf(small), tablesLineOf(others)
}

// checkFlood fails t unless every client was refused NOSPACE, none
// starved, and the writes in flight met the share or the apply lag at
// least once, which then cleared.
func checkFlood(t *testing.T, f *flood, clients int) {
	t.Helper()
	if f.refused.Load() != int64(clients) || f.starved.Load() != 0 {
		t.Fatalf("%d clients: %s", clients, f)
	}
	if f.busy.Load() == 0 {
		t.Fatalf("no write was refused as too many requests: the flood never met the share or the apply lag (%s)", f)
	}
}

// A member that lags in applying raises its alarm as the crossing of its
// line is committed, so the log ahead of its alarm's entry stays within
// the margin (#1038's ruling on the margin): the alarm-only path, the
// third member's budget the least and announced to no one, its applies
// held while 4,096 clients (512 under -race) through the first two each
// keep a Txn of 128 updates of 4-byte keys with empty values in flight,
// every log's write slowed to 20 ms. Its tables, once it applied what was
// committed, stay within tablesMargin of its line, and no member held
// more in flight than it may. Before, its check ran only after its
// applies: the others' writes ran to their own line, 27 MiB past its own.
func TestALaggingMembersAlarmHoldsTheLogAheadWithinTheMargin(t *testing.T) {
	if testing.Short() {
		t.Skip("a slow quorum, a lagging member and 4,096 clients")
	}
	var holding atomic.Bool
	hold := func(n *node) bool { return n.id == 3 && holding.Load() }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })
	held := sampleHeld(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	tc, clis, nodes, own, theirs := slowQuorum(t, ctx, true)
	holding.Store(true)
	clients := floodClients()
	f := slowFlood(ctx, t, clis, clients)
	holding.Store(false)
	// A linearizable read through the third waits until it applied what
	// was committed.
	third := tc.rawClient(t, tc.endpoints[2])
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if _, err := third.Get(ctx, shortKey(0)); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the third member never served a read after its applies went on: %v", err)
		}
	}
	alarms, err := clis[0].AlarmList(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n := nodes[2].Load()
	tc.stop(t)
	tables, together := n.st.tableBytes(), held.check(t)
	t.Logf("the third member's line %d bytes, the others' %d: its applies held, %s; once applied, its tables at %d bytes, %+d past its line, against tablesMargin %d; the members held at most %d bytes in flight together",
		own, theirs, f, tables, tables-own, int64(tablesMargin), together)
	checkFlood(t, f, clients)
	if !hasNoSpace(alarms.Alarms, 3) {
		t.Fatalf("the alarms are %v, want the third member's NOSPACE", alarms.Alarms)
	}
	if over := tables - own; over > tablesMargin {
		t.Fatalf("the log ahead of the lagging member's alarm took its tables %d bytes past its line, past tablesMargin %d", over, int64(tablesMargin))
	}
}

// The log ahead of a member's alarm's entry stays within the margin with
// a slow quorum on the alarm-only path (#1034, #1038's ruling on the
// margin): the third member's budget the least and announced to no one,
// so that only its alarm stops the writes, and 4,096 clients (512 under
// -race) through the first two as above. With a budget unannounced the
// members hold their writes in flight to their share alone. Before the
// shares (inflight.go), 12.55 MiB at 137 MiB.
func TestTheLogAheadOfTheTablesAlarmWithASlowQuorum(t *testing.T) {
	if testing.Short() {
		t.Skip("a slow quorum and 4,096 clients")
	}
	held := sampleHeld(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	tc, clis, nodes, own, theirs := slowQuorum(t, ctx, true)
	clients := floodClients()
	f := slowFlood(ctx, t, clis, clients)
	n := nodes[2].Load()
	tc.stop(t)
	tables, together := n.st.tableBytes(), held.check(t)
	share := n.tablesShare()
	t.Logf("the third member's line %d bytes, the others' %d: %s; its tables at %d bytes, %+d past its line, against tablesMargin %d; the members held at most %d bytes in flight together, against v·share %d",
		own, theirs, f, tables, tables-own, int64(tablesMargin), together, 3*share)
	checkFlood(t, f, clients)
	if together > 3*share+256<<10 {
		t.Errorf("with a budget unannounced, the members held %d bytes in flight together, past three shares, %d, and a write each", together, 3*share)
	}
	if over := tables - own; over > tablesMargin {
		t.Fatalf("the log ahead of the alarm took the tables %d bytes past the line, past tablesMargin %d", over, int64(tablesMargin))
	}
}

// Members admitting at once stay within the margin with a slow quorum,
// every budget announced (#1038's ruling on the margin): three members at
// the least budget of three, the same line on each, and 4,096 clients
// (512 under -race) through the first two as above. Each admitting member
// holds the growth of its own writes in flight, not the other's: its
// share of the room left far from the line, its share of the margin near
// it. Before the shares, 3.42 MiB at 137 MiB.
func TestMembersAdmittingAtOnceWithASlowQuorum(t *testing.T) {
	if testing.Short() {
		t.Skip("a slow quorum and 4,096 clients")
	}
	held := sampleHeld(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	tc, clis, nodes, line, _ := slowQuorum(t, ctx, false)
	clients := floodClients()
	f := slowFlood(ctx, t, clis, clients)
	tc.stop(t)
	var most int64
	for _, p := range nodes {
		most = max(most, p.Load().st.tableBytes())
	}
	together := held.check(t)
	t.Logf("line %d bytes: %s; the tables at most %d bytes, %+d past the line, against tablesMargin %d; the members held at most %d bytes in flight together",
		line, f, most, most-line, int64(tablesMargin), together)
	checkFlood(t, f, clients)
	if over := most - line; over > tablesMargin {
		t.Fatalf("members admitting at once took the tables %d bytes past the line, past tablesMargin %d", over, int64(tablesMargin))
	}
}

// A member that lags in applying stays within the margin with every
// budget announced (#1038's ruling on the margin): three members at the
// least budget of three, the third's applies held while 4,096 clients
// (512 under -race) through the first two each keep a Txn of 128 updates
// in flight, every log's write slowed to 20 ms. The others admit at the
// line the third announced, which is theirs too, and the tables are the
// same on every member: once the third applied what was committed, its
// tables stay within tablesMargin of its line, however far behind it was.
func TestALaggingMemberWithEveryBudgetAnnouncedStaysWithinTheMargin(t *testing.T) {
	if testing.Short() {
		t.Skip("a slow quorum, a lagging member and 4,096 clients")
	}
	var holding atomic.Bool
	hold := func(n *node) bool { return n.id == 3 && holding.Load() }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })
	held := sampleHeld(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	tc, clis, nodes, line, _ := slowQuorum(t, ctx, false)
	holding.Store(true)
	clients := floodClients()
	f := slowFlood(ctx, t, clis, clients)
	holding.Store(false)
	third := tc.rawClient(t, tc.endpoints[2])
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if _, err := third.Get(ctx, shortKey(0)); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the third member never served a read after its applies went on: %v", err)
		}
	}
	n := nodes[2].Load()
	tc.stop(t)
	tables, together := n.st.tableBytes(), held.check(t)
	t.Logf("line %d bytes, every budget announced: the third member's applies held, %s; once applied, its tables at %d bytes, %+d past the line, against tablesMargin %d; the members held at most %d bytes in flight together",
		line, f, tables, tables-line, int64(tablesMargin), together)
	checkFlood(t, f, clients)
	if over := tables - line; over > tablesMargin {
		t.Fatalf("the lagging member's tables went %d bytes past the line, past tablesMargin %d", over, int64(tablesMargin))
	}
}
