package wl

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sys/unix"
)

// A range at a past revision, linearizable or not, and a watch that
// catches up with the values before its events, read the history's
// values that the page cache does not hold off the loop (#704), and get
// them whole. The log is written with O_DIRECT, so its values reach the
// page cache only when read; the test drops the pages anyway. Each read
// has keys of its own: the loop keeps what it fetched for a while. A
// range counts the keys it does not return without reading their values:
// a count-only range reads none, and one with a limit only those it
// returns, and the one past it etcd reads.
func TestValuesOutOfThePageCacheAreReadOffTheLoop(t *testing.T) {
	loopOf := watchLoops(t)
	tc := newTestCluster(t)
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rng := rand.New(rand.NewPCG(1, 2))
	value := func() []byte {
		b := make([]byte, 3000)
		for i := range b {
			b[i] = byte(rng.IntN(256))
		}
		return b
	}
	const keys = 20
	old := map[string][]byte{}
	var first, last int64
	for _, g := range "abcd" {
		for i := range keys {
			k := fmt.Sprintf("%c%02d", g, i)
			old[k] = value()
			r, err := c.Put(ctx, k, string(old[k]))
			if err != nil {
				t.Fatal(err)
			}
			if g == 'c' && first == 0 {
				first = r.Header.Revision
			}
			last = r.Header.Revision
		}
	}
	// Every key is put again, and more is written after, so that the old
	// values lie in the log's durable part, which a read takes from disk.
	for k := range old {
		if _, err := c.Put(ctx, k, string(value())); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 200 {
		if _, err := c.Put(ctx, fmt.Sprintf("other%03d", i), string(value())); err != nil {
			t.Fatal(err)
		}
	}
	check := func(what string, k, v []byte) {
		t.Helper()
		if !bytes.Equal(v, old[string(k)]) {
			t.Fatalf("%s: %s has %d bytes, not the %d it was put with", what, k, len(v), len(old[string(k)]))
		}
	}
	for prefix, serializable := range map[string]bool{"a": true, "b": false} {
		dropPageCache(t, tc.dir)
		before := fetchesOf(loopOf(tc.ids[0]))
		opts := []clientv3.OpOption{clientv3.WithPrefix(), clientv3.WithRev(last)}
		if serializable {
			opts = append(opts, clientv3.WithSerializable())
		}
		r, err := c.Get(ctx, prefix, opts...)
		if err != nil {
			t.Fatal(err)
		}
		if len(r.Kvs) != keys {
			t.Fatalf("a range at revision %d got %d keys, want %d", last, len(r.Kvs), keys)
		}
		for _, kv := range r.Kvs {
			check(fmt.Sprintf("a range at revision %d (serializable %v)", last, serializable), kv.Key, kv.Value)
		}
		if fetchesOf(loopOf(tc.ids[0])) == before {
			t.Fatalf("a range at revision %d (serializable %v) read no value off the loop", last, serializable)
		}
	}
	dropPageCache(t, tc.dir)
	before := fetchesOf(loopOf(tc.ids[0]))
	wctx, wcancel := context.WithCancel(ctx)
	defer wcancel()
	got := 0
	for resp := range c.Watch(wctx, "c", clientv3.WithPrefix(), clientv3.WithRev(first), clientv3.WithPrevKV()) {
		if err := resp.Err(); err != nil {
			t.Fatal(err)
		}
		for _, ev := range resp.Events {
			if got < keys {
				check("a watch's event", ev.Kv.Key, ev.Kv.Value)
			} else {
				check("the value before a watch's event", ev.PrevKv.Key, ev.PrevKv.Value)
			}
			got++
		}
		if got == 2*keys {
			break
		}
	}
	if got != 2*keys {
		t.Fatalf("the watch got %d events, want %d", got, 2*keys)
	}
	if fetchesOf(loopOf(tc.ids[0])) == before {
		t.Fatal("the watch read no value off the loop")
	}

	for _, limit := range []int64{0, 1} {
		dropPageCache(t, tc.dir)
		before := fetchedOf(loopOf(tc.ids[0]))
		opts := []clientv3.OpOption{clientv3.WithPrefix(), clientv3.WithRev(last)}
		want, read := 0, 0 // the records returned, and the values read
		if limit == 0 {
			opts = append(opts, clientv3.WithCountOnly())
		} else {
			opts = append(opts, clientv3.WithLimit(limit))
			want, read = int(limit), int(limit)+1
		}
		r, err := c.Get(ctx, "d", opts...)
		if err != nil {
			t.Fatal(err)
		}
		if r.Count != keys || len(r.Kvs) != want {
			t.Fatalf("a range with limit %d (0: count only) at revision %d: count %d and %d records, want %d and %d", limit, last, r.Count, len(r.Kvs), keys, want)
		}
		for _, kv := range r.Kvs {
			check("a range with a limit", kv.Key, kv.Value)
		}
		if got := fetchedOf(loopOf(tc.ids[0])) - before; got > read {
			t.Fatalf("a range with limit %d (0: count only) read %d values off the loop, want at most %d", limit, got, read)
		}
	}
}

// fetchedOf asks l's loop how many values it read off the loop.
func fetchedOf(l *loop) int {
	got := make(chan int, 1)
	l.post(func() error {
		got <- l.n.stats.fetched
		return nil
	})
	return <-got
}

// dropPageCache has the kernel drop the cached pages of every log segment
// and checkpoint under dir.
func dropPageCache(t *testing.T, dir string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".seg") && !strings.HasSuffix(path, ".ckpt") {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// syncFiles syncs the logs and checkpoints under dir.
func syncFiles(t *testing.T, dir string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".seg") && !strings.HasSuffix(path, ".ckpt") {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		return f.Sync()
	})
	if err != nil {
		t.Fatal(err)
	}
}

// fetchesOf asks l's loop how many times it read values off the loop.
func fetchesOf(l *loop) int {
	got := make(chan int, 1)
	l.post(func() error {
		got <- l.n.stats.fetches
		return nil
	})
	return <-got
}

// A node that only serves reads keeps its slab within its limit: a read
// builds a record the budget let go again (store.load), and the turn lets
// records go again once the slab is past its limit, as an apply does.
// past-ram's cache mode, nearly all reads, grew each member's slab 64 MB
// past its limit until its cgroup killed it. The keys hold one and a half
// times the budget, 189 MB at one member's least, past twice what a node
// of one keeps of them (#760).
func TestReadsKeepTheSlabWithinItsLimit(t *testing.T) {
	loopOf := watchLoops(t)
	budget := leastBudget(startFollowers(1, false))
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = budget })
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	value := strings.Repeat("v", 16<<10)
	keys := int(budget * 3 / 2 / int64(len(value)))
	for i := range keys {
		if _, err := c.Put(ctx, fmt.Sprintf("/r/%05d", i), value); err != nil {
			t.Fatal(err)
		}
	}
	l := loopOf(tc.ids[0])
	slab := func() (used, limit int64, loads uint64) {
		got := make(chan [3]int64, 1)
		l.post(func() error {
			st := l.n.st
			got <- [3]int64{st.slab.used, st.limit, int64(st.loads)}
			return nil
		})
		r := <-got
		return r[0], r[1], uint64(r[2])
	}
	_, limit, loads := slab()
	if limit > int64(keys*len(value))/2 {
		t.Fatalf("the slab's limit is %d bytes, which leaves most of the %d keys' records in memory", limit, keys)
	}
	for i := range keys {
		if _, err := c.Get(ctx, fmt.Sprintf("/r/%05d", i), clientv3.WithSerializable()); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, after := slab(); after == loads {
		t.Fatal("the reads built no record again")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		used, limit, _ := slab()
		if used <= max(limit, 0) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after the reads the slab holds %d bytes, past its limit of %d", used, limit)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The deadlines of TestFetchedValuesStayWithinTheirShare's puts and of its
// ranges, each its own (#832). One of 2 minutes for both was passed twice
// in CI's test job. Measured under -race here, with every fsync made 5 ms
// slower, the puts took 13 to 20 s and the ranges 7 to 35 s: one range of
// 100 values can take about 10 s (#833). CI's runner is slower still. The
// two together leave test-wl-slow's other tests a third of its package
// timeout of 10 minutes.
const fetchSharePuts, fetchShareReads = 2 * time.Minute, 3 * time.Minute

// What the loop keeps of values read off the loop stays within its share
// of the budget (fetchedMax), however fast reads fetch them: kept a
// second each with no bound, past-ram's verify held 359 MB of them live
// in Go's heap on a 560 MiB budget, and the member's cgroup killed it.
// The ranges still get every value whole.
func TestFetchedValuesStayWithinTheirShare(t *testing.T) {
	loopOf := watchLoops(t)
	budget := leastBudget(startFollowers(1, false)) // one member's least
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = budget })
	c := tc.clientOf(t, tc.endpoints[0])
	// 131 MB, past the records a node of one keeps at this budget
	// (#760).
	const keys = 8000
	value := func(i int) string { return fmt.Sprintf("%04d", i) + strings.Repeat("v", 16<<10) }
	puts, cancelPuts := context.WithTimeout(context.Background(), fetchSharePuts)
	defer cancelPuts()
	started := time.Now()
	for i := range keys {
		if _, err := c.Put(puts, fmt.Sprintf("/f/%04d", i), value(i)); err != nil {
			t.Fatalf("put %d of %d, %v into the puts' %v: %v", i+1, keys, time.Since(started).Round(time.Millisecond), fetchSharePuts, err)
		}
	}
	t.Logf("the %d puts took %v", keys, time.Since(started).Round(time.Millisecond))
	l := loopOf(tc.ids[0])
	fetched := func() (bytes int64, n int) {
		got := make(chan [2]int64, 1)
		l.post(func() error {
			got <- [2]int64{l.n.st.fetchedBytes, int64(l.n.stats.fetched)}
			return nil
		})
		r := <-got
		return r[0], int(r[1])
	}
	// The page cache holds nothing: what CI's kept served most values on
	// the loop, and the reads fetched 569 of the 8000 (#1033's race run).
	testUncached.Store(true)
	t.Cleanup(func() { testUncached.Store(false) })
	// Each place fetched is counted, on the loop.
	fetchedAt := map[int64]int{}
	again := 0
	count := func(n *node, off int64) {
		if n.id == tc.ids[0] {
			if fetchedAt[off]++; fetchedAt[off] == 2 {
				again++
			}
		}
	}
	testFetch.Store(&count)
	t.Cleanup(func() { testFetch.Store(nil) })
	_, before := fetched()
	// All ranges at once, as past-ram's verify reads with eight workers,
	// while the loop's share is watched.
	var most atomic.Int64
	stop := make(chan struct{})
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if b, _ := fetched(); b > most.Load() {
				most.Store(b)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	reads, cancelReads := context.WithTimeout(context.Background(), fetchShareReads)
	defer cancelReads()
	started = time.Now()
	errs := make(chan error, keys/100)
	for first := 0; first < keys; first += 100 {
		go func() {
			r, err := c.Get(reads, fmt.Sprintf("/f/%04d", first), clientv3.WithRange(fmt.Sprintf("/f/%04d", first+100)), clientv3.WithSerializable())
			// Eighty replies of 1.6 MB at once pass the connection's
			// share of this budget: the node refuses the next as etcd
			// does, and the client tries again (CI's coverage run).
			for err != nil && strings.Contains(err.Error(), errTooManyRequests.Error()) && reads.Err() == nil {
				time.Sleep(20 * time.Millisecond)
				r, err = c.Get(reads, fmt.Sprintf("/f/%04d", first), clientv3.WithRange(fmt.Sprintf("/f/%04d", first+100)), clientv3.WithSerializable())
			}
			if err == nil && len(r.Kvs) != 100 {
				err = fmt.Errorf("the range from /f/%04d read %d keys, want 100", first, len(r.Kvs))
			}
			if err == nil {
				for j, kv := range r.Kvs {
					if string(kv.Value) != value(first+j) {
						err = fmt.Errorf("%s reads back as %d bytes, not the %d it was put with", kv.Key, len(kv.Value), len(value(first+j)))
						break
					}
				}
			}
			errs <- err
		}()
	}
	// The first error cancels the rest, and every range and the watcher
	// end before it is reported: the watcher posts to a loop that stops
	// with the cluster, and waited for good.
	var failed error
	took := time.Duration(0)
	for range keys / 100 {
		if err := <-errs; err != nil && failed == nil {
			failed, took = err, time.Since(started)
			cancelReads()
		}
	}
	close(stop)
	<-watched
	if failed != nil {
		t.Fatalf("the ranges, %v into their %v: %v", took.Round(time.Millisecond), fetchShareReads, failed)
	}
	t.Logf("the %d ranges took %v", keys/100, time.Since(started).Round(time.Millisecond))
	b, after := fetched()
	t.Logf("the reads fetched %d values off the loop for %d keys", after-before, keys)
	if after-before < keys/2 {
		t.Fatalf("the reads fetched %d values off the loop, want most of the %d", after-before, keys)
	}
	// Each value is fetched once (#913): a value fetched for a range that
	// waits stays until the range's reply goes out. Let go before, past
	// fetchedMax, the range that needed it fetched it again, 14 to 19
	// times each in #913's profile.
	places := make(chan [2]int, 1)
	l.post(func() error {
		places <- [2]int{again, len(fetchedAt)}
		return nil
	})
	if p := <-places; p[0] > 0 {
		t.Errorf("the reads fetched %d places more than once, of %d", p[0], p[1])
	}
	if m := max(most.Load(), b); m > fetchedMax(budget) {
		t.Fatalf("the loop kept %d bytes of values fetched, past its share of %d", m, fetchedMax(budget))
	}
}

// A watch catches up through values read off the loop when one turn's
// catch-up needs more of them than the loop keeps (fetchedMax): here 600
// values, 19 MiB, past the 3.75 MiB one member's least budget keeps. Trimmed before
// the watch caught up, the values it needed went; the read off the loop
// leaves them in the page cache, so here the watch read them there. On
// the simulator's seam, whose page cache can hold nothing,
// TestAWatchCatchesUpWithAPageCacheThatHoldsNothing (internal/simos)
// shows the watch fetching them for good without the fix (#689's area-3
// review). The watch now catches up as the values come, before the trim.
func TestAWatchCatchesUpThroughMoreValuesThanTheLoopKeeps(t *testing.T) {
	budget := leastBudget(startFollowers(1, false)) // one member's least
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = budget })
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	const keys, size = 300, 32 << 10
	value := func(i, round int) string { return fmt.Sprintf("%04d-%d", i, round) + strings.Repeat("v", size) }
	for round := range 2 {
		for i := range keys {
			if _, err := c.Put(ctx, fmt.Sprintf("/w/%04d", i), value(i, round)); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Node 1 holds no value in memory, nor the page cache any on disk.
	l := loopOf(tc.ids[0])
	dropped := make(chan struct{})
	l.post(func() error {
		dropRecords(l.n.st)
		close(dropped)
		return nil
	})
	<-dropped
	syncFiles(t, tc.dir) // dirty pages stay in the page cache
	dropPageCache(t, tc.dir)
	before := fetchesOf(l)
	wctx, wcancel := context.WithTimeout(ctx, 30*time.Second)
	defer wcancel()
	got := 0
	for r := range c.Watch(wctx, "/w/", clientv3.WithPrefix(), clientv3.WithRev(1)) {
		if err := r.Err(); err != nil {
			t.Fatalf("after %d events: %v", got, err)
		}
		for _, ev := range r.Events {
			i, round := got%keys, got/keys
			if string(ev.Kv.Value) != value(i, round) {
				t.Fatalf("event %d holds %d bytes of %s, not its value", got, len(ev.Kv.Value), ev.Kv.Key)
			}
			got++
		}
		if got == 2*keys {
			if fetchesOf(l) == before {
				t.Fatal("the watch read no value off the loop: the test did not take them away")
			}
			return
		}
	}
	t.Fatalf("the watch from revision 1 caught up %d of %d events in 30 s", got, 2*keys)
}

// TestFetchedMaxHoldsARangesPins is #1033's review: a range that waits
// pins what it finds away, at most a piece (oneShot) and the value past
// it, of up to the request limit. The share the budget counts for values
// fetched holds that at every budget, with the clients' send half shared
// by one sender or many.
func TestFetchedMaxHoldsARangesPins(t *testing.T) {
	for mib := int64(16); mib <= 64<<10; mib += max(1, mib/16) {
		b := mib << 20
		z := sizeFor(b)
		for _, k := range []int{1, 2, 8, 100} {
			if most := max(z.connOut(k), maxMsg) + maxRequestBytes; most > fetchedMax(b) {
				t.Fatalf("at a budget of %d MiB with %d sending, a range pins up to %d bytes, past fetchedMax's %d", mib, k, most, fetchedMax(b))
			}
		}
	}
}
