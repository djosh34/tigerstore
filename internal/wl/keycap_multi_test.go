package wl

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// unsafeSizeofHist is a history entry's size.
const unsafeSizeofHist = unsafe.Sizeof(histEnt{})

// #1037's reproduction: the key cap holds only each member's own
// admissions (#1036's ruling, documented), so new keys admitted through
// several members at once, or through a follower that lags in applying,
// pass the cap by what the others admit within the writes in flight. It
// measures the overshoot, in bytes past each node's cap once every write
// applied, and fails nothing: set REPRO_1037 to run it, and
// REPRO_1037_BUDGET to a budget in MiB (the least for three members by
// default).

// capSample is what a node's store held, sampled on its loop as a probe
// put through it is admitted.
type capSample struct {
	rev          int64
	tables, cap_ int64
}

// capCluster is a three-member cluster at the budget REPRO_1037_BUDGET
// asks, with each node sampled on its loop as a put of /probe/<id> is
// admitted. Each node's probe key is made first, so a probe is an update
// the cap always takes.
func capCluster(t *testing.T) (*testCluster, func(i int) capSample, map[int]*clientv3.Client) {
	t.Helper()
	if os.Getenv("REPRO_1037") == "" {
		t.Skip("set REPRO_1037: #1037's reproduction fills a three-member cluster's key cap")
	}
	budget := leastBudget(startFollowers(3, false))
	if s := os.Getenv("REPRO_1037_BUDGET"); s != "" {
		mib, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		budget = mib << 20
	}
	var samples [4]atomic.Pointer[capSample]
	probes.Store(0)
	hook := func(n *node, kind uint8, msg []byte) {
		var r putReq
		if kind == kPut && parsePut(msg, &r) == nil && strings.HasPrefix(string(r.key), "/probe/") {
			samples[n.id].Store(&capSample{rev: n.st.rev, tables: n.st.tableBytes(), cap_: n.keyCap()})
		}
	}
	testAdmit.Store(&hook)
	t.Cleanup(func() { testAdmit.Store(nil) })
	tc := newTestClusterWith(t, func(tc *testCluster) { tc.budget = budget })
	clients := map[int]*clientv3.Client{}
	for i := range 3 {
		clients[i] = tc.clientOf(t, tc.endpoints[i])
		if _, err := clients[i].Put(context.Background(), fmt.Sprintf("/probe/%d", i+1), "0"); err != nil {
			t.Fatal(err)
		}
	}
	probe := func(i int) capSample {
		t.Helper()
		probes.Add(1)
		samples[i+1].Store(nil)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := clients[i].Put(ctx, fmt.Sprintf("/probe/%d", i+1), "x"); err != nil {
			t.Fatalf("probe of node %d: %v", i+1, err)
		}
		p := samples[i+1].Load()
		if p == nil {
			t.Fatalf("node %d's probe was not sampled", i+1)
		}
		return *p
	}
	t.Logf("budget %d MiB", budget>>20)
	return tc, probe, clients
}

// probes counts the probe puts since the cluster started: each is an
// update, which pushes 56 B of history, the update history the cap does
// not hold (#998's ruling (a)), and is taken out of the overshoot.
var probes atomic.Int64

func noSpaceErr(err error) bool {
	return err != nil && (errors.Is(err, rpctypes.ErrGRPCNoSpace) || strings.Contains(err.Error(), "database space exceeded"))
}

// overshoot waits for the three nodes to apply the same revision, and
// reports each one's tables past its cap.
func overshoot(t *testing.T, probe func(i int) capSample) [3]capSample {
	t.Helper()
	var s [3]capSample
	for try := 0; ; try++ {
		for i := range 3 {
			s[i] = probe(i)
		}
		// Each probe is a write: once all three agree on the revision
		// after the last probe's, every node has applied the same.
		if s[0].rev+2 >= s[2].rev && s[1].rev+1 >= s[2].rev && try > 0 {
			break
		}
		if try > 100 {
			t.Fatalf("the nodes never caught up: revisions %d, %d, %d", s[0].rev, s[1].rev, s[2].rev)
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Every node applied every probe: their history is update history.
	updates := probes.Load() * int64(unsafeSizeofHist)
	for i := range 3 {
		s[i].tables -= updates
		t.Logf("node %d: tables %d bytes less %d of the probes' update history, cap %d, past it by %d", i+1, s[i].tables, updates, s[i].cap_, s[i].tables-s[i].cap_)
	}
	return s
}

// floodUntilNoSpace puts new keys through cli from clients goroutines
// until each gets NOSPACE, each put given wait, and reports how many it
// took. A put that times out may still apply: it is counted apart.
func floodUntilNoSpace(t *testing.T, cli *clientv3.Client, prefix string, clients int, wait time.Duration) (taken, timedOut int64) {
	t.Helper()
	var ok, late atomic.Int64
	var wg sync.WaitGroup
	for g := range clients {
		wg.Go(func() {
			for i := 0; ; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), wait)
				_, err := cli.Put(ctx, fmt.Sprintf("%s/%02d/key-%07d", prefix, g, i), "v")
				cancel()
				switch {
				case err == nil:
					ok.Add(1)
				case noSpaceErr(err):
					return
				case errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "deadline") || strings.Contains(err.Error(), "timed out"):
					late.Add(1)
				default:
					t.Errorf("%s client %d's put %d: %v", prefix, g, i, err)
					return
				}
				if i > 2_000_000 {
					t.Errorf("%s client %d: no NOSPACE after %d puts", prefix, g, i)
					return
				}
			}
		})
	}
	wg.Wait()
	return ok.Load(), late.Load()
}

// Case 1: 64 clients, spread over the three endpoints, put new keys until
// each gets NOSPACE. Each member admits against its own applied tables
// and its own holds, so the three together pass the cap by what the
// others admitted within the writes in flight.
func TestReproFloodThroughEveryMemberPassesTheKeyCap(t *testing.T) {
	tc, probe, clients := capCluster(t)
	_ = tc
	var taken atomic.Int64
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Go(func() {
			n, _ := floodUntilNoSpace(t, clients[i], fmt.Sprintf("/flood/n%d", i+1), 21, 30*time.Second)
			taken.Add(n)
		})
	}
	wg.Wait()
	s := overshoot(t, probe)
	t.Logf("case 1, a flood through every member: %d new keys taken; past the cap by %d bytes at most", taken.Load(), max(s[0].tables-s[0].cap_, s[1].tables-s[1].cap_, s[2].tables-s[2].cap_))
}

// Case 2: node 3's applies are held back while nodes 1 and 2 fill the cap;
// node 3 then admits new keys against its tables of before, its own
// holds the only check, until NOSPACE. Its puts wait for its own apply,
// so each is given 20 ms and goes on: a put that timed out was proposed,
// and applies. Once node 3 applies again, every node holds what all of
// them admitted.
func TestReproALaggingFollowerPassesTheKeyCap(t *testing.T) {
	_, probe, clients := capCluster(t)
	var holding atomic.Bool
	hold := func(n *node) bool { return n.id == 3 && holding.Load() }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })
	holding.Store(true)
	var wg sync.WaitGroup
	var filled atomic.Int64
	for i := range 2 {
		wg.Go(func() {
			n, _ := floodUntilNoSpace(t, clients[i], fmt.Sprintf("/fill/n%d", i+1), 32, 30*time.Second)
			filled.Add(n)
		})
	}
	wg.Wait()
	lagged, late := floodUntilNoSpace(t, clients[2], "/lag/n3", 32, 20*time.Millisecond)
	holding.Store(false)
	s := overshoot(t, probe)
	t.Logf("case 2, a follower held back: %d keys through nodes 1 and 2, then %d through node 3 answered and %d timed out (applied after); past the cap by %d bytes at most",
		filled.Load(), lagged, late, max(s[0].tables-s[0].cap_, s[1].tables-s[1].cap_, s[2].tables-s[2].cap_))
}
