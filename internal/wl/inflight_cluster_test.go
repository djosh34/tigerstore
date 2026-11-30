package wl

import (
	"context"
	"fmt"
	"slices"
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

// starveAfter is how long a flood's client may go with no write taken
// and none refused NOSPACE, through refusals as too many requests,
// timeouts and elections, before it counts as starved: a refusal that
// never clears fails the test, not waits it out.
const starveAfter = 30 * time.Second

// flood is what a slow flood's clients saw.
type flood struct {
	taken, refused, busy, timeouts, leaderless, starved atomic.Int64
}

func (f *flood) String() string {
	return fmt.Sprintf("%d updates taken, %d clients refused NOSPACE, %d refusals as too many requests, %d timeouts, %d answers of no leader or a leader changed, %d clients starved",
		f.taken.Load(), f.refused.Load(), f.busy.Load(), f.timeouts.Load(), f.leaderless.Load(), f.starved.Load())
}

// slowFlood has clients, spread over clis, each keep a Txn of ops updates
// of the short keys, with empty values, in flight until each is refused
// NOSPACE. A refusal as too many requests, a write timed out and an
// answer of no leader are waited out, but a client that goes starveAfter
// with nothing taken and no NOSPACE is starved, and stops.
func slowFlood(ctx context.Context, t *testing.T, clis []*clientv3.Client, clients, ops int) *flood {
	t.Helper()
	f := &flood{}
	var wg sync.WaitGroup
	for g := range clients {
		cli := clis[g%len(clis)]
		wg.Go(func() {
			progress := time.Now()
			for i := 0; ctx.Err() == nil; i++ {
				if time.Since(progress) > starveAfter {
					f.starved.Add(1)
					return
				}
				from := g*ops + i*7
				puts := make([]clientv3.Op, 0, ops)
				for k := range ops {
					puts = append(puts, clientv3.OpPut(shortKey(from+k), ""))
				}
				_, err := cli.Txn(ctx).Then(puts...).Commit()
				switch {
				case err == nil:
					f.taken.Add(int64(ops))
					progress = time.Now()
				case refusedNoSpace(err):
					f.refused.Add(1)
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
	// SCRATCH (#1042): every member's outcome of every batch.
	var releasedAt atomic.Uint64
	var logMu sync.Mutex
	applyLog := map[uint64][]scratchApply{}
	logFn := func(id uint64, r scratchApply) {
		logMu.Lock()
		applyLog[id] = append(applyLog[id], r)
		logMu.Unlock()
	}
	scratchApplyLog.Store(&logFn)
	holdFn := func(msg string) { t.Logf("SCRATCH %s", msg) }
	scratchHoldLog.Store(&holdFn)
	t.Cleanup(func() { scratchHoldLog.Store(nil) })
	t.Cleanup(func() { scratchApplyLog.Store(nil) })
	defer func() {
		logMu.Lock()
		defer logMu.Unlock()
		byIndex := func(id uint64) map[uint64]scratchApply {
			m := map[uint64]scratchApply{}
			for _, r := range applyLog[id] {
				m[r.index] = r
			}
			return m
		}
		one, three := byIndex(1), byIndex(3)
		var first uint64
		for _, r := range applyLog[1] {
			if o, ok := three[r.index]; ok && (o.ok != r.ok || o.refused != r.refused || o.alarmAtStart != r.alarmAtStart) && (first == 0 || r.index < first) {
				first = r.index
			}
		}
		var alarmAt [4]uint64
		for id := uint64(1); id <= 3; id++ {
			for _, r := range applyLog[id] {
				if r.alarms > 0 && alarmAt[id] == 0 {
					alarmAt[id] = r.index
				}
			}
		}
		t.Logf("SCRATCH batches applied: %d, %d, %d; first alarm entry at %v; first index where members 1 and 3 differ: %d", len(applyLog[1]), len(applyLog[2]), len(applyLog[3]), alarmAt[1:], first)
		var missing []uint64
		for _, r := range applyLog[1] {
			if _, ok := three[r.index]; !ok {
				missing = append(missing, r.index)
			}
		}
		slices.Sort(missing)
		t.Logf("SCRATCH indexes member 1 applied and member 3 never did: %d of them: %v", len(missing), missing)
		for _, idx := range missing {
			t.Logf("SCRATCH missing index %d on member 1: %+v", idx, one[idx])
		}
		t.Logf("SCRATCH member 3's applies released at its applied index %d", releasedAt.Load())
		// Member 3's batches in order, around the first missing one.
		if len(missing) > 0 {
			for k, r := range applyLog[3] {
				if r.index+3 >= missing[0] && r.index <= missing[len(missing)-1]+3 {
					t.Logf("SCRATCH member 3's batch %d in order: index %d", k, r.index)
				}
			}
		}
		if first != 0 {
			for i := first - 3; i <= first+3; i++ {
				t.Logf("SCRATCH index %d: member 1 %+v; member 3 %+v", i, one[i], three[i])
			}
			// How the differences add up.
			var d1, d3 int
			for idx, r := range one {
				if o, ok := three[idx]; ok {
					d1 += r.ok
					d3 += o.ok
				}
			}
			t.Logf("SCRATCH ops applied over the indexes both applied: member 1 %d, member 3 %d", d1, d3)
		}
	}()
	tc, clis, nodes, own, theirs := slowQuorum(t, ctx, true)
	holding.Store(true)
	clients, ops := floodClients(), 128
	f := slowFlood(ctx, t, clis, clients, ops)
	if m := nodes[2].Load(); m != nil {
		releasedAt.Store(m.applied)
	}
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
	// SCRATCH (#1042): each member's store, its content and its layout.
	for i, p := range nodes {
		m := p.Load()
		st := m.st
		var sum uint64
		for id := range st.keys {
			k := &st.keys[id]
			if k.create == 0 {
				continue
			}
			// Summed key by key, so that the order of the key ids, which
			// a snapshot's rebuild may change, does not count.
			var h uint64 = 14695981039346656037
			for _, b := range st.key(uint32(id)) {
				h = (h ^ uint64(b)) * 1099511628211
			}
			h = (h ^ uint64(k.mod)) * 1099511628211
			h = (h ^ uint64(k.ver)) * 1099511628211
			h = (h ^ uint64(k.vsum)) * 1099511628211
			sum += h
		}
		t.Logf("SCRATCH member %d: applied %d rev %d | live keys %d, history in use %d, live bytes %d, history bytes %d, quota size %d, content sum %x | tables %d: key entries %d (free %d), history slots %d (free %d), hash %d, key arena top %d | snapshots installed %d, checkpoints %d",
			i+1, m.applied, st.rev, st.liveKeys, st.nhist-st.nfree, st.liveBytes, st.histBytes, st.quotaSize(), sum,
			st.tableBytes(), st.nkeys, len(st.keyFree), st.nhist, st.nfree, len(st.hash), st.kmem.top, m.stats.snapsInstalled, m.stats.ckpts)
	}
	// SCRATCH (#1042): replay the third member's log alone, from the
	// start, through the same apply code: it starts again on its data
	// dir with the others stopped, and applies what it recovered.
	scratchApplyLog.Store(nil)
	testHoldApply.Store(nil)
	liveRev, liveApplied := n.st.rev, n.applied
	tc.startNode(t, 2)
	var r *node
	for last, still := uint64(0), 0; still < 20; time.Sleep(100 * time.Millisecond) {
		r = nodes[2].Load()
		if r == nil || r == n {
			continue
		}
		if a := r.applied; a == last && a != 0 {
			still++
		} else {
			last, still = a, 0
		}
	}
	tc.stopNode(t, 2)
	logMu.Lock()
	var oneRev int64
	for _, rec := range applyLog[1] {
		if rec.index == r.applied {
			oneRev = rec.rev
		}
	}
	logMu.Unlock()
	t.Logf("SCRATCH replay of the third member's log: applied %d, rev %d (live it had applied %d at rev %d); member 1 at index %d had rev %d", r.applied, r.st.rev, liveApplied, liveRev, r.applied, oneRev)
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
	clients, ops := floodClients(), 128
	f := slowFlood(ctx, t, clis, clients, ops)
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
	clients, ops := floodClients(), 128
	f := slowFlood(ctx, t, clis, clients, ops)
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
