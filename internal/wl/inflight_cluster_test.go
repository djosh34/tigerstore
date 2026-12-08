package wl

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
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

// busyPause is how long a flood's client first waits after a refusal as
// too many requests before it writes again; each refusal in a row
// doubles it, up to busyPauseMax, and a write taken sets it back.
const (
	busyPause    = 10 * time.Millisecond
	busyPauseMax = time.Second
)

// starveTries is how many answers in a row a flood's client may have
// with no write taken, as refusals as too many requests, timeouts and
// answers of no leader, before or after the alarm, before it counts as
// starved: a refusal that never clears fails the test, not waits it
// out. Counted in answers, not time: counted as 30 s with nothing taken,
// a slow runner starved 18 of 512 clients while every margin held
// (#1138). A refusal of the share clears within requestTimeout (7 s),
// once the batches it waits on end (tooManyInFlight); 150 refusals in a
// row wait at least 10+20+40+80+160+320+640 ms and then 143 s at
// busyPauseMax, some 144 s, over twenty times that, however fast the
// node answers. Healthy, the most measured is in #1139's table, and this
// is over ten times it. The refusals that #1039's bug gave, as too many
// requests under the alarm, are caught at the node, each one (busyLog).
const starveTries = 150

// flood is what a slow flood's clients saw.
type flood struct {
	taken, refused, busy, timeouts, leaderless, starved atomic.Int64
	// mostStalled is the most answers in a row a client had with no
	// write taken (starveTries).
	mostStalled atomic.Int64
	// refusals is every refusal as too many requests the nodes gave.
	refusals *busyLog
}

func (f *flood) String() string {
	return fmt.Sprintf("%d updates taken, %d clients refused NOSPACE, %d refusals as too many requests, %d timeouts, %d answers of no leader or a leader changed, %d clients starved, at most %d answers in a row with no write taken",
		f.taken.Load(), f.refused.Load(), f.busy.Load(), f.timeouts.Load(), f.leaderless.Load(), f.starved.Load(), f.mostStalled.Load())
}

// floodOps is how many updates each Txn of a slow flood holds: etcd's
// most a Txn takes.
const floodOps = 128

// slowFlood has clients, spread over clis, each keep a Txn of floodOps updates
// of the short keys, with empty values, in flight until each is refused
// NOSPACE. A refusal as too many requests, a write timed out and an
// answer of no leader are waited out, but a client with starveTries such
// answers in a row and no write taken is starved, and stops, as is one
// the context ends first; the flood then fails at once, with what it
// saw. With cas, each
// Txn holds a compare too, one that always holds, as the compare-and-swap
// writes Kubernetes sends.
func slowFlood(ctx context.Context, t *testing.T, clis []*clientv3.Client, clients int, cas bool) *flood {
	t.Helper()
	f := &flood{refusals: watchBusy(t)}
	var wg sync.WaitGroup
	for g := range clients {
		cli := clis[g%len(clis)]
		wg.Go(func() {
			stalled := 0 // its answers in a row with no write taken
			pause := busyPause
			for i := 0; ; i++ {
				if ctx.Err() != nil {
					f.starved.Add(1) // the flood ended first
					return
				}
				from := g*floodOps + i*7
				puts := make([]clientv3.Op, 0, floodOps)
				for k := range floodOps {
					puts = append(puts, clientv3.OpPut(shortKey(from+k), ""))
				}
				txn := cli.Txn(ctx)
				if cas {
					txn = txn.If(clientv3.Compare(clientv3.CreateRevision("/never-made"), "=", 0))
				}
				_, err := txn.Then(puts...).Commit()
				switch {
				case err == nil:
					f.taken.Add(floodOps)
					stalled, pause = 0, busyPause
					continue
				case refusedNoSpace(err):
					f.refused.Add(1)
					return
				case errors.Is(err, rpctypes.ErrTooManyRequests):
					f.busy.Add(1)
					time.Sleep(pause)
					pause = min(2*pause, busyPauseMax)
				case errors.Is(err, rpctypes.ErrTimeout):
					// Admitted and not applied in time: it may still
					// apply, which the tables measured count.
					f.timeouts.Add(1)
				case errors.Is(err, rpctypes.ErrNoLeader), errors.Is(err, rpctypes.ErrLeaderChanged):
					f.leaderless.Add(1)
					time.Sleep(50 * time.Millisecond)
				case ctx.Err() != nil:
					continue // the flood ended: counted as starved at the top
				default:
					t.Errorf("client %d's Txn %d: %v", g, i, err)
					return
				}
				stalled++
				for most := f.mostStalled.Load(); int64(stalled) > most && !f.mostStalled.CompareAndSwap(most, int64(stalled)); most = f.mostStalled.Load() {
				}
				if stalled >= starveTries {
					f.starved.Add(1)
					return
				}
			}
		})
	}
	wg.Wait()
	if ctx.Err() != nil {
		// What it saw, before the callers' reads on the ended context.
		t.Fatalf("the flood's context ended first: %d clients: %s", clients, f)
	}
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
	slowLoops(t)
	nodes := []*atomic.Pointer[node]{{}, {}, {}}
	testLoops = func(id uint64, l *loop) { nodes[id-1].Store(l.n) }
	t.Cleanup(func() { testLoops = nil })
	// 512 clients under -race keep less in flight: with every budget
	// announced they met the share's 1 MiB only some runs, so a smaller
	// one, as 4,096 meet the real one. On the alarm-only path they meet the
	// share alone, and a smaller one let some clients go 30 s with nothing
	// taken, as others took the room first.
	var share int64
	if raceBuild && !unannounced {
		share = 256 << 10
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
			cfg.tablesShare = share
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
	return tc, clis, nodes, alarmLineOf(small, startFollowers(3, false)), alarmLineOf(others, startFollowers(3, false))
}

// checkFlood fails t unless every client was refused NOSPACE, none
// starved, and the share itself held a write back at least once (its own
// refusals, shareRefusals, on the members that admitted), which then
// cleared.
func checkFlood(t *testing.T, f *flood, clients int, members []*node) {
	t.Helper()
	if f.refused.Load() != int64(clients) || f.starved.Load() != 0 {
		t.Fatalf("%d clients: %s", clients, f)
	}
	f.refusals.check(t, f.busy.Load())
	share := 0
	for _, n := range members {
		share += n.stats.shareRefusals
	}
	if share == 0 {
		t.Fatalf("the share refused no write: the flood never met it (%s)", f)
	}
}

// loaded is the nodes as their loops started.
func loaded(nodes []*atomic.Pointer[node]) []*node {
	var ns []*node
	for _, p := range nodes {
		ns = append(ns, p.Load())
	}
	return ns
}

// settle waits until the three members report the same applied index,
// stops the cluster, and fails t unless they hold the same tables, which
// it returns: a member read before it applied everything read 112,000
// updates short (#1039's review).
func settle(ctx context.Context, t *testing.T, tc *testCluster, nodes []*atomic.Pointer[node]) int64 {
	t.Helper()
	var clis []*clientv3.Client
	for _, ep := range tc.endpoints {
		clis = append(clis, tc.rawClient(t, ep))
	}
	var last uint64
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		var applied []uint64
		for i, cli := range clis {
			st, err := cli.Status(ctx, tc.endpoints[i])
			if err != nil {
				applied = nil
				break
			}
			applied = append(applied, st.RaftAppliedIndex)
		}
		if len(applied) == 3 && applied[0] == applied[1] && applied[1] == applied[2] {
			if applied[0] == last {
				break
			}
			last = applied[0]
		}
		if time.Now().After(deadline) {
			t.Fatalf("the members' applied indexes never met: %v", applied)
		}
	}
	// Every client is done: what the members apply after the wait, as a
	// periodic announcement of a member, holds no write, and the tables
	// stay as they were at the index they met at.
	tc.stop(t)
	a, b, c := nodes[0].Load(), nodes[1].Load(), nodes[2].Load()
	if ta, tb, tc := a.st.tableBytes(), b.st.tableBytes(), c.st.tableBytes(); ta != tb || tb != tc {
		t.Fatalf("the members met at applied index %d, and hold tables of %d, %d and %d bytes (applied %d, %d and %d after the stop)", last, ta, tb, tc, a.applied, b.applied, c.applied)
	}
	return c.st.tableBytes()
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
	laggingFlood(t, false)
}

// A lagging member's alarm holds the log ahead within the margin with a
// compare in every Txn, as the compare-and-swap writes Kubernetes sends:
// the alarm counts each Txn's branch with more ahead and is raised ahead
// (#1039's ruling). Counted at the branch with fewer, the failure's, none,
// the third member's tables ended 69,036,894 bytes past its line (#1039's
// Opus re-check).
func TestALaggingMembersAlarmHoldsCompareAndSwapsWithinTheMargin(t *testing.T) {
	if testing.Short() {
		t.Skip("a slow quorum, a lagging member and 4,096 clients")
	}
	laggingFlood(t, true)
}

// laggingFlood is a slow flood, with a compare in each Txn with cas, while
// the third member's applies are held, on the alarm-only path: its
// tables, once it applied what was committed, must stay within
// tablesMargin of its line, with its alarm up.
func laggingFlood(t *testing.T, cas bool) {
	t.Helper()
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
	f := slowFlood(ctx, t, clis, clients, cas)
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
	tables, together := settle(ctx, t, tc, nodes), held.check(t)
	t.Logf("the third member's line %d bytes, the others' %d: its applies held, %s; once applied, its tables at %d bytes, %+d past its line, against tablesMargin %d; the members held at most %d bytes in flight together",
		own, theirs, f, tables, tables-own, int64(tablesMargin), together)
	checkFlood(t, f, clients, loaded(nodes))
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
// members hold their writes in flight to the room below the line of the
// least budget a node takes, which is the third's here: each its share of
// that room far from it, a share of the margin near it, as with every
// budget announced (#1039's bench ruling; held to the share alone before
// it). No member holds past its allowance (heldSampler), and the tables
// end within the margin. Before the shares (inflight.go), 12.55 MiB at
// 137 MiB.
func TestTheLogAheadOfTheTablesAlarmWithASlowQuorum(t *testing.T) {
	if testing.Short() {
		t.Skip("a slow quorum and 4,096 clients")
	}
	held := sampleHeld(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	tc, clis, nodes, own, theirs := slowQuorum(t, ctx, true)
	clients := floodClients()
	f := slowFlood(ctx, t, clis, clients, false)
	n := nodes[2].Load()
	tables, together := settle(ctx, t, tc, nodes), held.check(t)
	share := n.tablesShare()
	t.Logf("the third member's line %d bytes, the others' %d: %s; its tables at %d bytes, %+d past its line, against tablesMargin %d; the members held at most %d bytes in flight together, against v·share %d",
		own, theirs, f, tables, tables-own, int64(tablesMargin), together, 3*share)
	checkFlood(t, f, clients, loaded(nodes))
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
	f := slowFlood(ctx, t, clis, clients, false)
	most, together := settle(ctx, t, tc, nodes), held.check(t)
	t.Logf("line %d bytes: %s; the tables at most %d bytes, %+d past the line, against tablesMargin %d; the members held at most %d bytes in flight together",
		line, f, most, most-line, int64(tablesMargin), together)
	checkFlood(t, f, clients, loaded(nodes))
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
	f := slowFlood(ctx, t, clis, clients, false)
	holding.Store(false)
	third := tc.rawClient(t, tc.endpoints[2])
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if _, err := third.Get(ctx, shortKey(0)); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the third member never served a read after its applies went on: %v", err)
		}
	}
	tables, together := settle(ctx, t, tc, nodes), held.check(t)
	t.Logf("line %d bytes, every budget announced: the third member's applies held, %s; once applied, its tables at %d bytes, %+d past the line, against tablesMargin %d; the members held at most %d bytes in flight together",
		line, f, tables, tables-line, int64(tablesMargin), together)
	checkFlood(t, f, clients, loaded(nodes))
	if over := tables - line; over > tablesMargin {
		t.Fatalf("the lagging member's tables went %d bytes past the line, past tablesMargin %d", over, int64(tablesMargin))
	}
}

// A bulk load as soon as the cluster has a leader is not refused as too
// many requests: far from the line, the shares hold nothing back (#1038's
// ruling on the margin). The bench's preload, 10,000 puts of 1 KiB values
// to keys shaped as Kubernetes' pods over 100 namespaces, with 1,536 in
// flight over 6 connections to the leader, at 10 ms of RTT, was refused
// 786 times in the first seconds after the election, every one by the
// share in flight, none by the lag (#1039's bench, run 46857860272): each
// new key holds some 1 KiB of the tables with its directories, and until
// every member's budget is announced a member held the share alone, 1 MiB.
// Each log's write is slowed, to 10 ms and to 100 ms, so that the leader
// holds the writes in flight as the bench's did.
func TestABulkLoadAtTheStartIsNotRefused(t *testing.T) {
	if testing.Short() {
		t.Skip("a three-member cluster under a bulk load")
	}
	for _, delay := range []time.Duration{10 * time.Millisecond, 100 * time.Millisecond} {
		t.Run(delay.String(), func(t *testing.T) { bulkLoadAtTheStart(t, delay) })
	}
}

// bulkLoadAtTheStart is TestABulkLoadAtTheStartIsNotRefused's load, each
// log's write slowed by delay.
func bulkLoadAtTheStart(t *testing.T, delay time.Duration) {
	testLogWriteDelay.Store(int64(delay))
	t.Cleanup(func() { testLogWriteDelay.Store(0) })
	nodes := []*atomic.Pointer[node]{{}, {}, {}}
	testLoops = func(id uint64, l *loop) { nodes[id-1].Store(l.n) }
	t.Cleanup(func() { testLoops = nil })
	// The writes admitted before every budget was announced: the load
	// must run in that window, or it tests nothing.
	var inWindow atomic.Int64
	hook := func(n *node, _ uint8, _ []byte) {
		if !n.everyBudgetKnown() {
			inWindow.Add(1)
		}
	}
	testAdmit.Store(&hook)
	t.Cleanup(func() { testAdmit.Store(nil) })
	tc := newTestClusterOf(t, 3, func(tc *testCluster) { tc.budget = 4 << 30 })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	// The leader, as soon as there is one.
	probe := tc.rawClient(t, tc.endpoints...)
	var leader string
	for leader == "" {
		for _, ep := range tc.endpoints {
			sctx, scancel := context.WithTimeout(ctx, 200*time.Millisecond)
			s, err := probe.Status(sctx, ep)
			scancel()
			if err == nil && s.Leader != 0 && s.Leader == s.Header.MemberId {
				leader = ep
			}
		}
		if ctx.Err() != nil {
			t.Fatal("no leader")
		}
	}
	const keys, inFlight, conns = 10000, 1536, 6
	var clis []*clientv3.Client
	for range conns {
		clis = append(clis, tc.rawClient(t, leader))
	}
	value := string(make([]byte, 1024))
	var next, taken, busy atomic.Int64
	var other atomic.Value
	var wg sync.WaitGroup
	for g := range inFlight {
		cli := clis[g%conns]
		wg.Go(func() {
			for {
				i := next.Add(1) - 1
				if i >= keys || ctx.Err() != nil {
					return
				}
				_, err := cli.Put(ctx, fmt.Sprintf("/registry/pods/bench-%03d/web-%010d-%05d", i%100, i, i), value)
				switch {
				case err == nil:
					taken.Add(1)
				case errors.Is(err, rpctypes.ErrTooManyRequests):
					busy.Add(1)
				default:
					other.CompareAndSwap(nil, err)
				}
			}
		})
	}
	wg.Wait()
	var share, lag int
	for _, p := range nodes {
		if n := p.Load(); n != nil {
			share += n.stats.shareRefusals
			lag += n.stats.lagRefusals
		}
	}
	tc.stop(t)
	for _, p := range nodes {
		for _, m := range p.Load().members {
			if !m.seed {
				t.Fatalf("node %d holds member %d unmarked as of the bootstrap conf state", p.Load().id, m.id)
			}
		}
	}
	if err, _ := other.Load().(error); err != nil {
		t.Fatalf("a put of the load: %v", err)
	}
	if inWindow.Load() == 0 {
		t.Fatalf("no write of the load was admitted before every budget was announced: it ran past the window (%d taken)", taken.Load())
	}
	if busy.Load() != 0 {
		t.Fatalf("a bulk load at the start, far from the line: %d of %d puts refused as too many requests (the nodes counted %d by the share in flight, %d by the lag), %d taken", busy.Load(), keys, share, lag, taken.Load())
	}
	t.Logf("%d puts taken, none refused; %d writes admitted before every budget was announced", taken.Load(), inWindow.Load())
}

// slowLoops slows every turn of every node's loop, right after its wait
// for events (testTurn), by TIGERSTORE_TEST_SLOW_LOOP (a duration, as
// "1ms"), if set: a slower run on purpose (#1138's fail-first).
func slowLoops(t *testing.T) {
	t.Helper()
	v := os.Getenv("TIGERSTORE_TEST_SLOW_LOOP")
	if v == "" {
		return
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		t.Fatalf("TIGERSTORE_TEST_SLOW_LOOP=%q: %v", v, err)
	}
	slow := func(*loop) { time.Sleep(d) }
	testTurn.Store(&slow)
	t.Cleanup(func() { testTurn.Store(nil) })
	t.Logf("every turn of every loop slowed by %v", d)
}

// busyLog is every refusal as too many requests the nodes gave, by path
// (testBusy), and those an alarm the node applied forbade: its error was
// the answer due, as #1039's bug did not give it (refuseBusy). On the
// forwarded path, forbidden by the alarms up at the refusal (refused).
type busyLog struct {
	mu          sync.Mutex
	seen, blind map[string]int
}

// checkedPaths are the paths that look at the alarm before they refuse a
// write as too many requests; the client buffers' do not.
var checkedPaths = []string{busyLag, busyShare, busyRing, busyForward}

// watchBusy installs a busyLog as testBusy. The first refusal on a
// checked path that an alarm forbade fails t at once; what the log saw
// is logged as t ends, however it ends.
func watchBusy(t *testing.T) *busyLog {
	b := &busyLog{seen: map[string]int{}, blind: map[string]int{}}
	hook := func(_ *node, path string, forbidden bool) {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.seen[path]++
		if !forbidden {
			return
		}
		if b.blind[path]++; b.blind[path] == 1 && slices.Contains(checkedPaths, path) {
			t.Errorf("a write refused as too many requests on the %s path under an alarm that forbade it, want its error", path)
		}
	}
	testBusy.Store(&hook)
	t.Cleanup(func() {
		testBusy.Store(nil)
		b.mu.Lock()
		defer b.mu.Unlock()
		t.Logf("refused as too many requests, by path: %v; of them under an alarm that forbade the write: %v", b.seen, b.blind)
	})
	return b
}

// check fails t if a refusal on a checked path was one an alarm the node
// applied forbade (watchBusy failed it already), or if the nodes told
// the log of fewer refusals than the clients got, busy, as a refusal
// that does not tell testBusy hides from the check; with busy below 0,
// other clients wrote too, and that is not checked.
func (b *busyLog) check(t *testing.T, busy int64) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	seen := 0
	for _, path := range checkedPaths {
		if b.blind[path] != 0 {
			t.Errorf("%d writes refused as too many requests on the %s path under an alarm that forbade them, want its error", b.blind[path], path)
		}
	}
	for _, k := range b.seen {
		seen += k
	}
	if busy >= 0 && int64(seen) < busy {
		t.Errorf("the nodes told of %d refusals as too many requests, the clients got %d: a refusal does not tell testBusy", seen, busy)
	}
}
