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
	hook := func(n *node, _ uint8, _ []byte) { seen.Store(n) }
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
// compacted twice, and with no write after the second compaction a key
// of another size class, in a new directory, is taken, and a thousand
// more. Nothing is disarmed: the cap raises no alarm.
// A refused put never applies, and the compaction's trim, 4,096 keys an
// apply, went on only as other writes applied: the idle loop now goes on
// with it (idleTrim). Keys kept, more than one trim step of them, take
// the lowest ids, so the compaction's own apply frees nothing.
//
// What comes back, as the tables are counted resident (the ruling on the
// shared count): the first compaction frees the deletes' history, which
// updates take again, and which covers the kept keys' delete entries,
// counted ahead, so new keys get that room; the keys deleted at its
// revision keep their ids and slots. A second compaction, past it, frees
// them, the key arena moves down (compactArena), and new keys of any
// size are taken again.
func TestTheKeyCapClearsAfterDeleteAndCompaction(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a node's tables to its key cap: some 30,000 keys")
	}
	var seen atomic.Pointer[node]
	var sampled atomic.Pointer[storeSample]
	hook := func(n *node, kind uint8, msg []byte) {
		seen.Store(n)
		var r putReq
		if kind == kPut && parsePut(msg, &r) == nil && string(r.key) == "/keep" {
			st := n.st
			sampled.Store(&storeSample{rev: st.rev, histFree: st.nfree, trimming: st.trimming, arenaMoves: st.arenaMoves, arenaTop: st.kmem.top, tables: st.tableBytes(), cap: n.keyCap(), nkeys: st.nkeys, keyFree: len(st.keyFree), nhist: st.nhist, live: st.liveKeys, histMoves: st.histMoves})
		}
	}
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
	// What the store holds, sampled on the loop as a put of /keep, an
	// update, is admitted.
	probe := func(v string) storeSample {
		t.Helper()
		sampled.Store(nil)
		if _, err := cli.Put(ctx, "/keep", v); err != nil {
			t.Fatalf("a probe put: %v", err)
		}
		p := sampled.Load()
		if p == nil {
			t.Fatal("the probe put was not sampled")
		}
		return *p
	}
	_ = probe("filled")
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
	// The first compaction, at the deletes' revision, frees their
	// history once its trim is done: each probe takes one slot back. The
	// keys deleted at it keep their ids and slots, resident.
	var after1 storeSample
	probes := 0
	for {
		after1 = probe(fmt.Sprint("after the first compaction ", probes))
		probes++
		if !after1.trimming {
			break
		}
		if probes > 200 {
			t.Fatal("the first compaction's trim never ended")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The deletes' history is freed, and with a quarter of the history
	// free, moved down and its pages given back (moveHist): in use, only
	// the probes' own.
	if inUse := int(after1.nhist) - 1 - int(after1.histFree); inUse > probes+8 {
		t.Fatalf("after the first compaction's trim, %d history slots in use (%d probes since), want the %d the deletes pushed freed", inUse, probes, taken.Load())
	}
	// New keys get the room the freed history now covers: the live
	// keys' delete entries, counted ahead, fit in the freed slots. They
	// stop at the cap, with the tables within it.
	first := 0
	for ; ; first++ {
		_, err := cli.Put(ctx, fmt.Sprintf("%s-first-%05d", long, first), "v")
		if noSpace(err) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if first > 50_000 {
			t.Fatalf("after the first compaction, %d new keys were taken with no NOSPACE", first)
		}
	}
	if at := probe("at the cap after the first compaction"); at.tables > at.cap {
		t.Fatalf("after the first compaction, new keys took the tables to %d bytes, past the cap %d", at.tables, at.cap)
	}
	// A second compaction, past the deletes' revision, frees the keys'
	// ids and slots, and the arena moves down. With no write but the new
	// key's, which the cap refuses before it is proposed, the idle trim
	// does it, and the key is taken.
	if _, err := cli.Compact(ctx, after1.rev); err != nil {
		t.Fatal(err)
	}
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
			t.Fatalf("a key of another size still refused 15 s after the second compaction, on an idle node (%d tries)", tries)
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The key went in once the trim freed some ids; the rest of its room,
	// the arena's move, comes at the trim's end. Probes are updates: they
	// apply, and the trim goes on with them as with idle turns.
	for wait := time.Now().Add(15 * time.Second); ; {
		if p := probe("the second compaction's trim"); !p.trimming && p.arenaMoves > after1.arenaMoves {
			break
		}
		if time.Now().After(wait) {
			t.Fatal("the second compaction's trim did not end, or the arena did not move, in 15 s")
		}
		time.Sleep(10 * time.Millisecond)
	}
	const more = 1000
	for i := range more {
		if _, err := cli.Put(ctx, fmt.Sprintf("%s-%04d", long, i), "v"); err != nil {
			t.Fatalf("new key %d of %d after the second compaction: %v", i, more, err)
		}
	}
	after2 := probe("after the second compaction")
	if after2.arenaMoves <= after1.arenaMoves || after2.arenaTop >= after1.arenaTop {
		t.Fatalf("after the second compaction the arena moved %d times, top %d bytes; before, %d and %d", after2.arenaMoves, after2.arenaTop, after1.arenaMoves, after1.arenaTop)
	}
	t.Logf("%d short keys filled the cap; after the delete and the first compaction, the history at %d slots (%d free, %d moves) and %d new keys of %d bytes taken; after the second, the key went in at try %d and %d more after it, the arena down from %d to %d bytes",
		taken.Load(), after1.nhist, after1.histFree, after1.histMoves, first, len(long), tries, more, after1.arenaTop, after2.arenaTop)
}

// storeSample is what a store holds, sampled on its loop.
type storeSample struct {
	rev        int64
	histFree   uint32
	trimming   bool
	arenaMoves uint64
	arenaTop   int
	tables     int64
	cap        int64
	nkeys      uint32
	keyFree    int
	nhist      uint32
	live       int64
	histMoves  uint64
}
