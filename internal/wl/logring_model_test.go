package wl

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// TestTheLogRingModel checks the log ring's rules (wal.go's head,
// logring.go) against a randomized model: a ring of a few small segments,
// which the log wraps many times; appends of entries of every size, each
// batch synced; cuts at durable records, as a checkpoint that has taken in
// what the store names before them makes; and crashes, each of which
// tears the last sync, every sector of it kept or lost on its own, a lost
// one holding what the space held before: zeros of the format, or a lap
// before's bytes. After each crash the log opens again, and:
//
//   - every record it reads is the one written at that offset since the
//     cut: no stale record reads as current (rule 1);
//   - every entry synced before the torn sync is there (rule 2);
//   - no crash reads as damage (ErrCorruptLog);
//   - the ring's files, segments and spares, counted with the log
//     closed before each crash and at the end, stay as many as it was
//     formatted with (rule 3).
//
// TIGERSTORE_RING_CASES sets how many seeds it runs; a failing seed is
// rerun with TIGERSTORE_RING_SEED.
func TestTheLogRingModel(t *testing.T) {
	cases := 16
	if v, err := strconv.Atoi(os.Getenv("TIGERSTORE_RING_CASES")); err == nil {
		cases = v
	}
	first := uint64(1)
	if v, err := strconv.ParseUint(os.Getenv("TIGERSTORE_RING_SEED"), 10, 64); err == nil {
		first, cases = v, 1
	}
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	for seed := first; seed < first+uint64(cases); seed++ {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) { runLogRingModel(t, seed) })
	}
}

// ringEnt is the model's entry: where its data lies, and the data.
type ringEnt struct {
	off  int64
	data string
}

func runLogRingModel(t *testing.T, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, seed^0x5bd1e995))
	dir := t.TempDir()
	const stage = 64 << 10
	segs := 4 + rng.Int64N(5)
	ring := segs * segSize
	hist := map[uint64]ringEnt{} // the log's entries since its cut, by index
	next := uint64(1)
	cut := int64(0) // where the newest "checkpoint" left the log
	laps, crashes := int64(0), 0
	// lost are the lengths of the entries the last crash took, by index:
	// Raft's leader sends entries of those indexes again, conflicting
	// ones of the same size among them, so that records start where a
	// crash left records it lost.
	lost := map[uint64]int{}
	// acked is the last entry a finished sync made durable, and required
	// the last one before the sync a crash tears: every entry since the
	// cut up to it must come back (rule 2).
	var acked, required uint64

	var w *wal
	open := func() {
		t.Helper()
		var got []uint64
		var err error
		w, err = openWALRing(sysEnv{}, dir, stage, ring, cut, cut, func(r *walRecord) error {
			if r.kind != recEntry {
				return nil
			}
			e, ok := hist[r.index]
			if !ok || e.off != r.off || e.data != string(r.data) {
				return fmt.Errorf("entry %d read at %d as %q: the log wrote %+v there (ok %v)", r.index, r.off, abbrev(string(r.data)), abbrev(e.data), ok)
			}
			got = append(got, r.index)
			return nil
		})
		if err != nil {
			t.Fatalf("seed %d, after %d crashes: open: %v", seed, crashes, err)
		}
		// What the log holds since its cut is a run of entries, and what
		// it lost past them goes from the model.
		for i, idx := range got {
			if i > 0 && idx != got[i-1]+1 {
				t.Fatalf("seed %d: entries read out of order: %v", seed, got)
			}
		}
		read := map[uint64]bool{}
		for _, idx := range got {
			read[idx] = true
		}
		for idx := range hist {
			if idx <= required && !read[idx] {
				t.Fatalf("seed %d, after %d crashes: entry %d, durable before the torn sync, is lost", seed, crashes, idx)
			}
		}
		last := uint64(0)
		if len(got) > 0 {
			last = got[len(got)-1]
		} else {
			for idx, e := range hist {
				if e.off < cut && idx > last {
					last = idx
				}
			}
		}
		clear(lost)
		for idx, e := range hist {
			if idx > last {
				lost[idx] = len(e.data)
				delete(hist, idx)
			}
		}
		next = last + 1
		acked, required = last, last
	}
	// The ring's files are counted with the log closed: an open log's
	// maker renames spares to segments meanwhile, and a directory read
	// during a rename may miss the file (seed 8 on #757's ci: 4 of 5).
	// close waits for the maker.
	closeAndCount := func() {
		t.Helper()
		w.close()
		if n := countRingFiles(t, dir); n != segs {
			t.Fatalf("seed %d: the ring holds %d files, formatted with %d", seed, n, segs)
		}
	}
	open()
	steps := 300 + rng.IntN(300)
	for step := range steps {
		// Cut before the log since the cut would fill the ring: at the
		// newest durable entry's record, all before it taken in.
		if w.off-cut > (segs-3)*segSize {
			best := int64(-1)
			for _, e := range hist {
				if r := e.off - walEntHdr; r <= w.stable && r > best {
					best = r
				}
			}
			if best > cut {
				w.cut(best)
				cut = best
				for idx, e := range hist {
					if e.off < cut {
						delete(hist, idx)
					}
				}
			}
		}
		var ents []*pb.Entry
		for range 1 + rng.IntN(8) {
			n := rng.IntN(200)
			if rng.IntN(8) == 0 {
				n = rng.IntN(6 << 10)
			}
			data := fmt.Sprintf("%d:%d:", seed, next) + strings.Repeat(string(rune('a'+next%26)), n)
			if l, ok := lost[next]; ok && rng.IntN(2) == 0 {
				// The same size as the lost one, other bytes.
				data = strings.Repeat(string(rune('A'+(int(next)+crashes)%26)), l)
			}
			ents = append(ents, testEntry(next, 1, data))
			delete(lost, next)
			next++
		}
		if rng.IntN(4) == 0 {
			// The batch ends the log at a block's end: a record a crash
			// left past it starts where the next one would, and only the
			// zeros a start writes keep it from reading as current.
			last := ents[len(ents)-1]
			end := w.off + walRecSize(ents)
			pad := (block - end%block) % block
			last.Data = append(last.Data, strings.Repeat("z", int(pad))...)
		}
		if !w.fits(ents) {
			t.Fatalf("seed %d, step %d: the stage holds no more", seed, step)
		}
		// What the sync's blocks held before it, for a crash to tear: its
		// entries, its mark (appendSynced) and the rest of its last block.
		from := w.done.Load() &^ (block - 1)
		before := readRingRange(dir, from, (w.off+walRecSize(ents)+recHead+8+block-1)&^(block-1))
		if err := w.write(ents, nil); err != nil {
			t.Fatal(err)
		}
		for i, e := range ents {
			hist[e.GetIndex()] = ringEnt{off: w.offs[i], data: string(e.GetData())}
		}
		to := (w.off + block - 1) &^ (block - 1)
		syncWAL(t, w)
		required, acked = acked, ents[len(ents)-1].GetIndex()
		laps = max(laps, w.off/ring)
		if rng.IntN(25) != 0 {
			continue
		}
		// A crash, which tears this last sync: each sector its own.
		crashes++
		if os.Getenv("RINGDBG") != "" {
			names, _ := os.ReadDir(dir)
			var ns []string
			for _, e := range names {
				ns = append(ns, e.Name())
			}
			t.Logf("crash %d at step %d: segs %d, cut %d, the torn sync %d..%d, the log's end %d, stable %d; files %v", crashes, step, segs, cut, from, to, w.off, w.stable, ns)
		}
		closeAndCount()
		tearRingRange(t, rng, dir, before)
		open()
	}
	closeAndCount()
	t.Logf("seed %d: a ring of %d segments, %d steps, %d crashes, %d laps", seed, segs, steps, crashes, laps)
	if laps < 2 {
		t.Fatalf("seed %d: the log wrapped the ring %d times; the model needs it to wrap", seed, laps)
	}
}

// walRecSize is what ents add to the log.
func walRecSize(ents []*pb.Entry) int64 {
	var n int64
	for _, e := range ents {
		n += walEntHdr + int64(len(e.GetData()))
	}
	return n
}

// readRingRange returns what the segment files hold from log offset from
// to to, by offset: what a file not made yet holds is unknown, and left
// out.
func readRingRange(dir string, from, to int64) map[int64][]byte {
	out := map[int64][]byte{}
	for k := from / segSize; k*segSize < to; k++ {
		b, err := os.ReadFile(segPath(dir, k))
		if err != nil {
			continue
		}
		lo, hi := max(from, k*segSize)-k*segSize, min(to, (k+1)*segSize)-k*segSize
		if hi > int64(len(b)) {
			continue
		}
		out[k*segSize+lo] = append([]byte(nil), b[lo:hi]...)
	}
	return out
}

// tearRingRange puts back, in each sector the last sync wrote, what the
// space held before it (before), at random: a write torn at sectors.
func tearRingRange(t *testing.T, rng *rand.Rand, dir string, before map[int64][]byte) {
	t.Helper()
	all := rng.IntN(4) == 0 // the sync reached the disk whole
	for at, old := range before {
		k := at / segSize
		path := segPath(dir, k)
		b, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		for s := int64(0); s < int64(len(old)); s += sector {
			if all || rng.IntN(2) == 0 {
				continue
			}
			pos := at - k*segSize + s
			copy(b[pos:pos+min(sector, int64(len(old))-s)], old[s:])
		}
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// countRingFiles counts the ring's files in dir: segments and spares.
func countRingFiles(t *testing.T, dir string) int64 {
	t.Helper()
	names, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	for _, e := range names {
		if ext := filepath.Ext(e.Name()); ext == ".seg" || ext == spareExt {
			n++
		}
	}
	return n
}

func abbrev(s string) string {
	if len(s) > 24 {
		return s[:24] + "…"
	}
	return s
}

// A start writes zeros over its last segment past the log's end: a
// record a crash left there, past the one it tore, lies at its own
// offset, and would read as current once the log's next records end
// where it starts (logring.go). Here entry 3 is torn and entry 4, a block
// on, kept; after the start, entry 3 is written again, past the mark the
// start reserves for its first sync, so that the log ends where entry 4
// lay, and after a clean stop entry 4 must not come back. Entry 4 starts
// a block: a sync writes its last block whole, so a record a crash left
// in it is gone anyway. Entry 1 is a mark short of a block, for the mark
// a fresh ring's first sync opens with.
func TestARingStartLeavesNoRecordPastItsEnd(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	const stage, ring = 64 << 10, 8 * (16 << 10)
	open := func() (*wal, []uint64) {
		t.Helper()
		var got []uint64
		w, err := openWALRing(sysEnv{}, dir, stage, ring, 0, 0, func(r *walRecord) error {
			if r.kind == recEntry {
				got = append(got, r.index)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return w, got
	}
	blockLong := func(i uint64, c string) *pb.Entry {
		return testEntry(i, 1, strings.Repeat(c, block-walEntHdr))
	}
	w, _ := open()
	first := testEntry(1, 1, strings.Repeat("a", block-walEntHdr-markLen))
	if err := w.write([]*pb.Entry{first, blockLong(2, "b"), blockLong(3, "c"), blockLong(4, "d")}, nil); err != nil {
		t.Fatal(err)
	}
	e3, e4 := w.offs[2]-walEntHdr, w.offs[3]-walEntHdr
	if e4%block != 0 {
		t.Fatalf("entry 4 starts at %d, not at a block", e4)
	}
	syncWAL(t, w)
	w.close()
	// The crash tore entry 3's head, and kept entry 4.
	path := segPath(dir, 0)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	copy(b[e3:e3+64], strings.Repeat("x", 64))
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	w, got := open()
	if fmt.Sprint(got) != "[1 2]" {
		t.Fatalf("after the crash the log holds %v, want [1 2]", got)
	}
	n := e4 - w.off - walEntHdr
	if err := w.write([]*pb.Entry{testEntry(3, 1, strings.Repeat("e", int(n)))}, nil); err != nil {
		t.Fatal(err)
	}
	if end := w.offs[0] + n; end != e4 {
		t.Fatalf("entry 3 written again ends at %d, not where entry 4 lay, %d", end, e4)
	}
	syncWAL(t, w)
	w.close()
	w, got = open()
	w.close()
	if fmt.Sprint(got) != "[1 2 3]" {
		t.Fatalf("after a clean stop the log holds %v, want [1 2 3]: entry 4, which the crash left past the end, read as current", got)
	}
}

// A sync's mark that lies across the end of a segment still says the log
// is durable past a record before it that does not check: that record is
// damage, not a torn tail, and the log is refused rather than cut there
// (#751's review). Here the second sync's mark starts 8 bytes before
// segment 0 ends, and the first sync's entry is damaged.
func TestARingMarkAcrossSegmentsFindsDamage(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	const stage, ring = 64 << 10, 4 * (16 << 10)
	w, err := openWALRing(sysEnv{}, dir, stage, ring, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	const markLen = recHead + 8
	if err := w.write([]*pb.Entry{testEntry(1, 1, strings.Repeat("a", 100))}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	first := w.off
	data := int(segSize-8-first) - walEntHdr
	if err := w.write([]*pb.Entry{testEntry(2, 1, strings.Repeat("b", data))}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	if w.off != segSize-8+markLen {
		t.Fatalf("the log ends at %d; the test needs the second mark at %d", w.off, segSize-8)
	}
	w.close()
	path := segPath(dir, 0)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[walEntHdr+5] ^= 0xff
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	end, err := scanWAL(sysEnv{}, dir, 0, nil)
	if !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("a damaged entry before a mark across segments: the scan ends at %d, %v; want ErrCorruptLog", end, err)
	}
}

// A ring sized from a disk budget, or set, never takes more than it was
// given: one too small for its fewest segments is refused at start rather
// than rounded up (#751's review). Only the quota's ring is rounded up.
func TestARingTooSmallForItsBudgetIsRefused(t *testing.T) {
	least := ringMinSegs * segSize
	for _, c := range []struct {
		name string
		cfg  Config
		bad  bool
	}{
		{"a budget whose half is a segment short", Config{DiskBudget: 2 * (least - segSize)}, true},
		{"a budget whose half is the fewest segments", Config{DiskBudget: 2 * least}, false},
		{"a ring a segment short", Config{LogRing: least - segSize}, true},
		{"a ring of the fewest segments", Config{LogRing: least}, false},
		{"a small budget with a ring set", Config{DiskBudget: segSize, LogRing: least}, false},
		{"no ring", Config{DiskBudget: segSize, LogRing: -1}, false},
	} {
		err := c.cfg.check()
		refused := err != nil && strings.Contains(err.Error(), "segments") || err != nil && strings.Contains(err.Error(), "too small")
		if refused != c.bad {
			t.Errorf("%s: %v", c.name, err)
		}
		if !c.bad && logRing(&c.cfg) > 0 && ringSegs(logRing(&c.cfg))*segSize > max(c.cfg.LogRing, c.cfg.DiskBudget/2) {
			t.Errorf("%s: a ring of %d segments takes more than it was given", c.name, ringSegs(logRing(&c.cfg)))
		}
	}
}

// A ring's log that goes idle syncs a mark alone, which claims the last
// sync's records: damage to them is then found, not cut as a crash's torn
// sync. On seed 7 of TestSeeds a flipped hard state, the last sync's, was
// cut so, and the node's vote with it (#751's CI). A log that synced
// within half a tick is not idle, and syncs no mark alone; the mark is
// synced once, and leaves the sync gap's measures as they were.
func TestAnIdleRingClaimsItsLastSync(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	w, err := openWALRing(sysEnv{}, dir, 64<<10, 8*(16<<10), 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(1, 1, "one"), testEntry(2, 1, "two")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	second := w.offs[1] - walEntHdr
	// Nothing waits for a sync, but the last one started just now.
	w.lastKick = time.Now()
	w.markIdle(w.lastKick.Add(tickEvery / 4))
	if w.inflight {
		t.Fatal("a ring that synced within half a tick synced a mark alone")
	}
	kicked, bytes := w.lastKick, w.lastBytes
	w.markIdle(w.lastKick.Add(tickEvery))
	if !w.inflight {
		t.Fatal("an idle ring with its last sync unclaimed synced no mark")
	}
	if w.lastKick != kicked || w.lastBytes != bytes {
		t.Fatal("the mark changed the sync gap's measures")
	}
	for w.done.Load() < w.off {
		time.Sleep(time.Millisecond)
	}
	w.inflight = false
	w.markIdle(w.lastKick.Add(2 * tickEvery))
	if w.inflight {
		t.Fatal("an idle ring with its records claimed synced again")
	}
	w.close()
	path := segPath(dir, 0)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[second+walEntHdr] ^= 1
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if end, err := scanWAL(sysEnv{}, dir, 0, nil); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("a flipped entry of the last sync, claimed by the idle mark: the scan ends at %d, %v; want ErrCorruptLog", end, err)
	}
}

// A ring's log is read only with the segment size it was formatted with:
// a reader with another, as chaos's committed-log reader was, read a log
// of 1 MiB segments as 64 MiB ones and ended it after its first segment,
// without an error (#751's CI). It is refused instead.
func TestARingIsReadOnlyWithItsSegmentSize(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	w, err := openWALRing(sysEnv{}, dir, 64<<10, 8*(16<<10), 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(1, 1, "one")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	w.close()
	if _, err := scanWAL(sysEnv{}, dir, 0, nil); err != nil {
		t.Fatalf("with its segment size: %v", err)
	}
	segSize = 32 << 10
	if _, err := scanWAL(sysEnv{}, dir, 0, nil); err == nil || !strings.Contains(err.Error(), "segments of 16384 bytes") {
		t.Fatalf("with another segment size: %v; want it refused", err)
	}
}

// A ring is never due for a checkpoint that frees no segment: even a
// forced cut at the newest's own index cannot help if its start is in
// the segment the cut already reached. Once an entry applies past the
// newest, one is due again.
func TestARingIsNotDueWhenAForcedCutFreesNoSegment(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	const segs = 8
	w, err := openWALRing(sysEnv{}, t.TempDir(), 64<<10, segs*(16<<10), 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	// The log holds all but one segment: the ring is low and short.
	w.off = (segs - 1) * segSize
	if !w.ringLow() || !w.ringShort() {
		t.Fatalf("a ring with %d of %d segments free is not low and short", w.ringFree(), segs)
	}
	n := &node{wal: w, storage: newLogStorage(nil), applied: 40, ckptFrom: segSize + 100, ckptCut: segSize}
	n.storage.snap = &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: new(uint64(40)), Term: new(uint64(2))}}
	n.storage.compact(n.applied)
	if n.ringDue() {
		t.Fatal("a checkpoint is due at the newest's own index though it can free no segment")
	}
	if off := n.storage.offOf(n.applied); off >= 0 {
		t.Fatalf("Raft's storage places index %d at %d; the test needs it compacted", n.applied, off)
	}
	n.applied++
	if !n.ringDue() {
		t.Fatal("no checkpoint is due once an entry applied past the newest")
	}
}

// A ring is sized as #602's ruling says: a quota's ring is the quota's
// size, past etcd's suggested maximum too.
func TestTheRingIsSizedFromTheBudgetElseTheQuota(t *testing.T) {
	for _, c := range []struct {
		name string
		cfg  Config
		want int64
	}{
		{"a ring set", Config{LogRing: 96 << 20, DiskBudget: 4 << 30}, 96 << 20},
		{"no ring", Config{LogRing: -1}, 0},
		{"half the disk budget", Config{DiskBudget: 4 << 30, QuotaBackendBytes: 8 << 30}, 2 << 30},
		{"the default quota", Config{}, defaultQuota},
		{"a quota", Config{QuotaBackendBytes: 3 << 30}, 3 << 30},
		{"the quota off", Config{QuotaBackendBytes: -1}, 0},
		{"a quota of 8 GiB", Config{QuotaBackendBytes: 8 << 30}, 8 << 30},
		{"a quota past etcd's maximum", Config{QuotaBackendBytes: 16 << 30}, 16 << 30},
		{"a quota of 2^63-1", Config{QuotaBackendBytes: 1<<63 - 1}, 1<<63 - 1},
		{"a small quota", Config{QuotaBackendBytes: 1 << 20}, ringMinSegs * segSize},
	} {
		if got := logRing(&c.cfg); got != c.want {
			t.Errorf("%s: a ring of %d bytes, want %d", c.name, got, c.want)
		}
	}
}

// A ring the disk's free space cannot hold is refused at start, before
// anything of it is written, with an error that names its size, the free
// space and --disk-budget-bytes (#602's ruling on #752). Here the disk
// has 100 KiB free for a ring of 128 KiB; and a quota of 2^63-1, as
// past-ram ran with, sizes a ring no disk holds.
func TestARingTheDiskCannotHoldIsRefusedAtStart(t *testing.T) {
	was, wasFree := segSize, freeSpaceOf
	segSize = 16 << 10
	freeSpaceOf = func(string) (int64, error) { return 100 << 10, nil }
	t.Cleanup(func() { segSize, freeSpaceOf = was, wasFree })
	dir := t.TempDir()
	_, err := openWALRing(sysEnv{}, dir, 64<<10, 8*segSize, 0, 0, nil)
	if err == nil {
		t.Fatal("a ring of 128 KiB was formatted on a disk with 100 KiB free")
	}
	for _, want := range []string{"ring of 131072 bytes", "102400 bytes free", "--disk-budget-bytes"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal %q does not say %q", err, want)
		}
	}
	names, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range names {
		if e.Name() == ringMeta || filepath.Ext(e.Name()) == spareExt || filepath.Ext(e.Name()) == ".seg" {
			t.Fatalf("the refused ring left %s", e.Name())
		}
	}
	freeSpaceOf = wasFree
	segSize = was
	if err := ringFits(sysEnv{}, dir, ringSegs(logRing(&Config{QuotaBackendBytes: 1<<63 - 1}))); err == nil {
		t.Fatal("a quota of 2^63-1 sized a ring this disk holds")
	}
}

// A ring's start leaves only zeros past the log's end, though it writes
// the log's last stage again first (rewriteTail): the rewrite's bytes once
// stayed in the stage, and the start wrote them past the end with the
// last block, where after a stage's wrap a record within an entry's data
// read as a record of its own at its new place (#752's re-check). Here the
// log runs past a stage, and two clean starts must each recover the same
// entries and leave zeros past the end.
func TestARingStartLeavesOnlyZerosPastItsEndAfterItsRewrite(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	const stage, ring = 64 << 10, 16 * (16 << 10)
	open := func() (*wal, []uint64) {
		t.Helper()
		var got []uint64
		w, err := openWALRing(sysEnv{}, dir, stage, ring, 0, 0, func(r *walRecord) error {
			if r.kind == recEntry {
				got = append(got, r.index)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return w, got
	}
	w, _ := open()
	var want []uint64
	for i := range uint64(40) {
		if err := w.write([]*pb.Entry{testEntry(i+1, 1, strings.Repeat(string(rune('a'+i%26)), 1800+int(i)*7))}, nil); err != nil {
			t.Fatal(err)
		}
		syncWAL(t, w)
		want = append(want, i+1)
	}
	end := w.off
	if end <= stage {
		t.Fatalf("the log ends at %d, within its stage; the test needs it past", end)
	}
	w.close()
	for start := range 2 {
		w, got := open()
		w.close()
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("start %d recovered %v, want %v", start+1, got, want)
		}
		b, err := os.ReadFile(segPath(dir, end/segSize))
		if err != nil {
			t.Fatal(err)
		}
		if i := slices.IndexFunc(b[end%segSize:], func(c byte) bool { return c != 0 }); i >= 0 {
			t.Fatalf("start %d left byte %#x at offset %d, past the log's end %d", start+1, b[end%segSize+int64(i)], end+int64(i), end)
		}
	}
}

// A start writes the log's last maxStage again (rewriteTail), as the bytes
// a failed sync left lie within the failed process's stage of the end: no
// memory budget gives a process a larger stage, so a restart with a
// smaller budget, and a smaller stage, still covers them (#752's
// re-check).
func TestNoBudgetGivesAStageLargerThanMaxStage(t *testing.T) {
	for b := int64(0); b <= 1<<44; b = max(2*b, 1<<20) {
		if st := int64(sizeFor(b).stage); st > maxStage() {
			t.Fatalf("a budget of %d bytes gives a stage of %d, past maxStage %d", b, st, maxStage())
		}
	}
}

// The spares of a format a crash interrupted, before the ring's meta file
// was written, are room for the next start's format: that start removes
// them first. Its check of the disk's room counted them as taken, and a
// node of TestLinearizable's seed 598 on #752, whose disk held its ring and
// no more, refused every start after the crash.
func TestAnInterruptedFormatsSparesAreRoomForTheNext(t *testing.T) {
	was, wasFree := segSize, freeSpaceOf
	segSize = 16 << 10
	t.Cleanup(func() { segSize, freeSpaceOf = was, wasFree })
	dir := t.TempDir()
	const ring = 8 * (16 << 10)
	// A disk that holds the ring and a block more, less the spares on it.
	freeSpaceOf = func(path string) (int64, error) {
		free := int64(ring + 4096)
		names, err := os.ReadDir(path)
		if err != nil {
			return 0, err
		}
		for _, e := range names {
			if info, err := e.Info(); err == nil && filepath.Ext(e.Name()) == spareExt {
				free -= info.Size()
			}
		}
		return free, nil
	}
	if err := formatRing(sysEnv{}, dir, ring/segSize); err != nil {
		t.Fatal(err)
	}
	// The crash came before the meta file: the spares stay, the ring not.
	if err := os.Remove(filepath.Join(dir, ringMeta)); err != nil {
		t.Fatal(err)
	}
	w, err := openWALRing(sysEnv{}, dir, 64<<10, ring, 0, 0, nil)
	if err != nil {
		t.Fatalf("a start after an interrupted format: %v", err)
	}
	w.close()
	if n := countRingFiles(t, dir); n != ring/segSize {
		t.Fatalf("the ring holds %d files, formatted with %d", n, ring/segSize)
	}
}
