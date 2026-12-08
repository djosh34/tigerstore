package wl

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// walCounts is a node's log counts: its syncs, its idle marks' syncs, the
// syncs for hard states alone, the commits it skipped the sync of, and the
// syncs that took those once commitHold passed with no other.
type walCounts struct{ all, marks, stateOnly, skipped, flushes uint64 }

func (a walCounts) minus(b walCounts) walCounts {
	return walCounts{a.all - b.all, a.marks - b.marks, a.stateOnly - b.stateOnly, a.skipped - b.skipped, a.flushes - b.flushes}
}

// nodeState is what one post to a node's loop shows: its log counts, its
// term, applied and last index, how many of the test's members its list
// has, whether it has an announcement to make (announces), and its log's
// syncs owed: one in flight or deferred, appends pending or waiting for
// the stage, a commit skipped and unsynced (skippedAt), and an idle mark
// owed (markIdle). Its log is idle with none owed.
type nodeState struct {
	counts                                        walCounts
	term, applied, last                           uint64
	members, pending, waiting                     int
	announcing, inflight, deferred, skipped, mark bool
}

func (s nodeState) idle() bool {
	return !s.inflight && !s.deferred && s.pending == 0 && s.waiting == 0 && !s.skipped && !s.mark
}

func (s nodeState) String() string {
	return fmt.Sprintf("term %d, applied %d, last %d, %d members, announcing %v; log idle %v: sync in flight %v, deferred %v, %d appends pending, %d waiting for the stage, a skipped commit unsynced %v, an idle mark owed %v",
		s.term, s.applied, s.last, s.members, s.announcing, s.idle(), s.inflight, s.deferred, s.pending, s.waiting, s.skipped, s.mark)
}

// stateOf is node l's nodeState, of the members ids, if its loop answers
// before deadline.
func stateOf(l *loop, ids []uint64, deadline time.Time) (nodeState, bool) {
	got := make(chan nodeState, 1)
	l.post(func() error {
		n, w := l.n, l.n.wal
		st := nodeState{
			counts:   walCounts{w.stats.syncs, w.stats.marks, w.stats.stateOnly, w.stats.skipped, w.stats.flushes},
			term:     n.term,
			applied:  n.applied,
			last:     n.storage.lastIndex(),
			pending:  len(w.pending),
			waiting:  len(w.waiting),
			inflight: w.inflight,
			deferred: w.deferred,
			skipped:  !w.skippedAt.IsZero(),
			mark:     w.ring != nil && (w.claimed < w.dataEnd || w.hole >= 0),
		}
		for _, id := range ids {
			if n.memberAt(id) >= 0 {
				st.members++
			}
		}
		if i := n.memberAt(n.id); i >= 0 {
			st.announcing = n.announces(&n.members[i])
		}
		got <- st
		return nil
	})
	select {
	case st := <-got:
		return st, true
	case <-time.After(time.Until(deadline)):
		return nodeState{}, false
	}
}

// TestSyncsPerWrite counts each node's log syncs per write, as the
// apiserver's compactor writes: puts apart, and pairs back to back (#802).
// Every append synced, the commit's too: each write took three syncs on
// every node (its entry, the commit, the ring's idle mark), and the next
// write's sync waited behind the commit's, so the apiserver's TestCompact,
// whose compaction of two writes must end within 100 ms, failed on CI's
// disks. Now:
//   - the leader's commit owes no response, and takes no sync: each write
//     skips one, but for one that comes while its own entries' sync runs,
//     which owes their ack and is held;
//   - a follower's commit owes its ack, and is held until the next
//     append's sync, or commitHold: at most one sync of its own a write;
//   - each write's entry takes about one sync on every node.
//
// The idle mark is apart: it syncs once the log goes idle, off the path
// of a write.
//
// A window counts only its writes and their syncs (#956). It starts and
// ends with the cluster still: every member in every node's list, none
// with an announcement to make, every node at the same term, its log
// applied to the same last index, and idle. Each node's counts and indexes
// are read in one post. In between, every node took as many entries as
// writes, in one term.
//
// A member announces itself by entries of its own, one a second until
// each applies. The test waited a second after the cluster formed: with
// none, the first window took them in, three entries more than its
// writes, and failed as #956's sightings did. On a loaded host, then,
// they likely ran into that window. A window that starts within a commit's
// hold, its commit held on a follower or skipped on the leader, counts
// that commit's sync with no entry: #1139's sighting, by the counts. A
// copy of an announcement proposed again, a second after the first, can
// still be on its way to the leader once the first applied: a write
// through each member before the first window comes after it.
func TestSyncsPerWrite(t *testing.T) {
	loopOf := watchLoops(t)
	was := segSize
	segSize = 1 << 20
	t.Cleanup(func() { segSize = was })
	tc := newTestClusterWith(t, func(tc *testCluster) { tc.logRing = 16 * segSize })
	c := tc.clientOf(t, tc.endpoints[:3]...)
	ctx := context.Background()
	ids := tc.ids[:3]
	// still reads every node once the cluster is still, as clientOf
	// waits for a write, 30 s at most, its reads included.
	still := func(name, at string) [3]nodeState {
		var s [3]nodeState
		deadline := time.Now().Add(30 * time.Second)
		for ; ; time.Sleep(10 * time.Millisecond) {
			ok := true
			for i := range 3 {
				st, answered := stateOf(loopOf(ids[i]), ids, deadline)
				if !answered {
					t.Fatalf("%s: node %d's loop answered no read at the window's %s in 30 s; the last reads: node 1: %v; node 2: %v; node 3: %v", name, i+1, at, s[0], s[1], s[2])
				}
				s[i] = st
				ok = ok && st.members == 3 && !st.announcing && st.idle() && st.applied == st.last &&
					st.term == s[0].term && st.last == s[0].last
			}
			if ok {
				return s
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: the cluster is not still at the window's %s in 30 s: node 1: %v; node 2: %v; node 3: %v", name, at, s[0], s[1], s[2])
			}
		}
	}
	measure := func(name string, writes int, do func(i int) time.Duration) {
		before := still(name, "start")
		lead := slices.Index(tc.endpoints[:3], tc.leaderEndpoint(t, c))
		var worst, total time.Duration
		for i := range writes {
			d := do(i)
			total += d
			worst = max(worst, d)
		}
		after := still(name, "end")
		if l := slices.Index(tc.endpoints[:3], tc.leaderEndpoint(t, c)); l != lead {
			t.Fatalf("%s: the leader moved from node %d to node %d", name, lead+1, l+1)
		}
		w := uint64(writes)
		for i := range 3 {
			if after[i].term != before[i].term {
				t.Errorf("%s, node %d: the term went from %d to %d in the window: an election's entry and votes are not the writes'", name, i+1, before[i].term, after[i].term)
			}
			if after[i].last != before[i].last+w {
				t.Errorf("%s, node %d: the window took the entries from %d to %d for %d writes: its syncs are not the writes' alone", name, i+1, before[i].last, after[i].last, w)
			}
			d := after[i].counts.minus(before[i].counts)
			role := "follower"
			if i == lead {
				role = "leader"
			}
			t.Logf("%s, node %d (%s): %.2f syncs per write (%.2f idle marks, %.2f for hard states alone, %.2f taking skipped commits), %.2f commits skipped per write; writes took %v on average, %v at most",
				name, i+1, role, float64(d.all)/float64(w), float64(d.marks)/float64(w), float64(d.stateOnly)/float64(w), float64(d.flushes)/float64(w), float64(d.skipped)/float64(w), total/time.Duration(writes), worst)
			entries := d.all - d.marks - d.stateOnly - d.flushes
			if d.flushes > d.skipped {
				t.Errorf("%s, node %d: %d syncs taking skipped commits, for %d skipped", name, i+1, d.flushes, d.skipped)
			}
			if entries > w+w/10 {
				t.Errorf("%s, node %d: %d syncs for entries in %d writes, want about one a write", name, i+1, entries, w)
			}
			if i == lead {
				// A leader's commit that only moves the commit owes Raft no
				// response, and its sync is skipped (#802); one that comes
				// while its own entries' sync runs is held instead. How many
				// are skipped depends on the load: 14 of 20 in a coverage
				// build on a loaded runner (#1145). Before #802 each of its
				// writes took a sync for the commit alone and none was
				// skipped: that is what tells the two apart at any load, so
				// the test asks for one skipped, not a share.
				if d.stateOnly*2 > w {
					t.Errorf("%s, the leader: %d syncs for hard states alone in %d writes, want half at most", name, d.stateOnly, w)
				}
				if d.skipped == 0 {
					t.Errorf("%s, the leader: no commit's sync skipped in %d writes, want at least one", name, w)
				}
				continue
			}
			if d.stateOnly > w {
				t.Errorf("%s, node %d: %d syncs for hard states alone in %d writes, want one a write at most", name, i+1, d.stateOnly, w)
			}
			// A follower acks the entries of an append once a sync made
			// them durable. Unlike the leader's skips, how often it syncs
			// is set by the writes' spacing, not the load: two appends
			// share a sync only within one pair of back-to-back writes, as
			// the writes are 150 ms apart. So a follower syncs entries
			// once a write when they come alone, and once a pair at least
			// when they come in pairs: half the writes in either case. One
			// that acked appends unsynced whenever nothing was pending
			// took none or one in ten in the sparse case, and passed
			// (#990).
			// In pairs it took one a pair, which is what a follower that
			// rightly shares a sync within each pair takes, so the paired
			// case can't tell the two apart; the sparse case does.
			if entries*2 < w {
				t.Errorf("%s, node %d: %d syncs for entries in %d writes, want half at least", name, i+1, entries, w)
			}
		}
	}
	put := func(key string) time.Duration {
		start := time.Now()
		if _, err := c.Put(ctx, key, "v"); err != nil {
			t.Fatal(err)
		}
		return time.Since(start)
	}
	// A write through each member, acked, comes after any announcement it
	// proposed before: none is left on its way into the first window.
	for i, ep := range tc.endpoints[:3] {
		if _, err := tc.clientOf(t, ep).Put(ctx, fmt.Sprintf("/fence/%d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	measure("puts 150 ms apart", 10, func(i int) time.Duration {
		d := put(fmt.Sprintf("/sparse/%d", i))
		time.Sleep(150 * time.Millisecond)
		return d
	})
	measure("pairs back to back, 150 ms apart", 20, func(i int) time.Duration {
		d := put(fmt.Sprintf("/pair/%d", i))
		if i%2 == 1 {
			time.Sleep(150 * time.Millisecond)
		}
		return d
	})
}

// TestAHeldCommitSyncsWithinItsBound is a follower's commit held with no
// append after it (walJob.held, #821's ruling): its sync does not start
// while the hold lasts, the loop is set to wake at its end, and once
// commitHold passed it starts, though no append came. An append that
// carries entries starts the sync at once, the held commit with it.
func TestAHeldCommitSyncsWithinItsBound(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	w, err := openWALRing(t.TempDir(), 64<<10, 8*(16<<10), 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	hold := func() time.Time {
		hs, err := proto.Marshal(&pb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))})
		if err != nil {
			t.Fatal(err)
		}
		if err := w.write(nil, hs); err != nil {
			t.Fatal(err)
		}
		at := time.Now()
		w.pending = append(w.pending, walJob{end: w.off, at: at, held: true})
		return at
	}
	// Right after a large sync, whose gap to the next is loadGap, longer
	// than the hold: the hold's end comes first (#821's re-review).
	w.lastKick, w.lastBytes = time.Now(), loadBytes
	if w.gap() <= commitHold {
		t.Fatalf("the gap after a large sync is %v, not past the hold's %v: the test tests nothing", w.gap(), commitHold)
	}
	at := hold()
	w.kick()
	if w.inflight || !w.deferred {
		t.Fatalf("a commit held started its sync at once: in flight %v, deferred %v", w.inflight, w.deferred)
	}
	if until := w.deferUntil(); until.After(at.Add(commitHold)) || until.Before(at) {
		t.Fatalf("the loop wakes for the held commit %v after its hold began, want within %v", until.Sub(at), commitHold)
	}
	// The hold over, with no append after it, the sync starts.
	w.pending[0].at = at.Add(-commitHold - time.Millisecond)
	w.kick()
	if !w.inflight {
		t.Fatal("a commit held past commitHold did not start its sync")
	}
	if w.deferred {
		t.Fatal("the sync of a commit held past commitHold is still deferred")
	}
}

// TestASkippedCommitSyncsWithinItsBound is a leader's commit whose sync was
// skipped (appendNow): written, owing no response, with no job pending.
// No sync takes it while commitHold lasts, the loop wakes at its end, and
// then one does, though no append came: a commit stays unsynced that long
// at most, past which a clean stop keeps it (#821's re-review).
func TestASkippedCommitSyncsWithinItsBound(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	w, err := openWALRing(t.TempDir(), 64<<10, 8*(16<<10), 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	hs, err := proto.Marshal(&pb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write(nil, hs); err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	w.skippedAt = at
	w.kick()
	if w.inflight || !w.deferred {
		t.Fatalf("a skipped commit's sync started at once: in flight %v, deferred %v", w.inflight, w.deferred)
	}
	if until := w.deferUntil(); until.After(at.Add(commitHold)) || until.Before(at) {
		t.Fatalf("the loop wakes for the skipped commit %v after it, want within %v", until.Sub(at), commitHold)
	}
	w.skippedAt = at.Add(-commitHold - time.Millisecond)
	w.kick()
	if !w.inflight || w.want.Load() != w.dataOff() {
		t.Fatalf("a commit skipped past commitHold was not synced: in flight %v, the sync up to %d of %d", w.inflight, w.want.Load(), w.dataOff())
	}
	if !w.skippedAt.IsZero() || w.stats.flushes != 1 {
		t.Fatalf("after its sync: skipped at %v, flushes %d; want none left, 1", w.skippedAt, w.stats.flushes)
	}
}

// TestADeferredSyncEndsWithWhatItWaitsFor is #821's hang in the dispatched
// ci (TestMembershipFaults seeds 8 and 67, TestSeeds 1391 and 1456,
// TestScenarios 1207, TestAgedFork/1, all timed out under gosim). A
// leader's skipped commit defers its sync (kick), and the idle mark, at
// the tick, takes the commit's record in its own sync (markIdle). The
// sync deferred must end with it: while it stayed, the loop woke for it
// at once (deferUntil, past), on every turn, and never blocked, so
// gosim's clock never moved and the mark's sync never ended. A deferred
// sync with nothing left to take ends too, at the next kick.
func TestADeferredSyncEndsWithWhatItWaitsFor(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	w, err := openWALRing(t.TempDir(), 64<<10, 8*(16<<10), 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	hs, err := proto.Marshal(&pb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))})
	if err != nil {
		t.Fatal(err)
	}
	// An entry, synced, whose records no mark claims yet.
	ents := []*pb.Entry{{Term: new(uint64(1)), Index: new(uint64(1)), Data: []byte("x")}}
	if err := w.write(ents, hs); err != nil {
		t.Fatal(err)
	}
	w.want.Store(w.off)
	w.done.Store(w.off)
	// A commit skipped after it, as appendNow writes one: its record
	// leaves dataEnd where it was.
	dataEnd := w.dataEnd
	if err := w.write(nil, hs); err != nil {
		t.Fatal(err)
	}
	w.dataEnd = dataEnd
	now := time.Now()
	w.skippedAt = now
	w.lastKick = now.Add(-tickEvery)
	w.kick()
	if w.inflight || !w.deferred {
		t.Fatalf("the skipped commit's sync: in flight %v, deferred %v; want deferred", w.inflight, w.deferred)
	}
	w.markIdle(now)
	if !w.inflight || w.want.Load() != w.dataOff() {
		t.Fatalf("the idle mark did not take the skipped commit: in flight %v, the sync up to %d of %d", w.inflight, w.want.Load(), w.dataOff())
	}
	if w.deferred {
		t.Fatalf("the idle mark's sync took the skipped commit, and the sync deferred for it stayed: the loop wakes at once for it (%v ago) until the mark's sync ends", time.Since(w.deferUntil()))
	}
	// With nothing left to sync, a sync deferred ends at the next kick.
	for w.done.Load() < w.want.Load() {
		time.Sleep(time.Millisecond)
	}
	w.inflight = false
	w.deferred = true
	w.kick()
	if w.inflight || w.deferred {
		t.Fatalf("a kick with nothing to sync: in flight %v, deferred %v; want neither", w.inflight, w.deferred)
	}
}

// TestAnAppendSyncsAHeldCommitAtOnce is the hold's other end: an append
// with entries after a held commit starts the sync at once, which covers
// both.
func TestAnAppendSyncsAHeldCommitAtOnce(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	w, err := openWALRing(t.TempDir(), 64<<10, 8*(16<<10), 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	hs, err := proto.Marshal(&pb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write(nil, hs); err != nil {
		t.Fatal(err)
	}
	w.pending = append(w.pending, walJob{end: w.off, at: time.Now(), held: true})
	w.kick()
	if w.inflight {
		t.Fatal("a commit held started its sync at once")
	}
	ents := []*pb.Entry{{Term: new(uint64(1)), Index: new(uint64(2)), Data: []byte("x")}}
	if err := w.write(ents, hs); err != nil {
		t.Fatal(err)
	}
	w.pending = append(w.pending, walJob{end: w.off, at: time.Now(), ents: true})
	w.kick()
	if !w.inflight || w.want.Load() != w.dataOff() {
		t.Fatalf("an append after a held commit did not start the sync of both: in flight %v, the sync up to %d of %d", w.inflight, w.want.Load(), w.dataOff())
	}
}
