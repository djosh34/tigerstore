package wl

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// diskBytes reads n bytes of the ring in dir at log offset off, from its
// segment's file.
func diskBytes(t *testing.T, dir string, off, n int64) []byte {
	t.Helper()
	b, err := os.ReadFile(segPath(dir, off/segSize))
	if err != nil {
		t.Fatal(err)
	}
	return b[off%segSize : off%segSize+n]
}

// isMark reports whether b is a sync's mark at offset at that claims the
// log durable before claim.
func isMark(b []byte, at, claim int64) bool {
	return len(b) == markLen && b[8] == recSynced && checks(b, at) && int64(binary.LittleEndian.Uint64(b[recHead:])) == claim
}

// A sync's mark goes first in the next sync, which starts once the sync
// it claims is durable: the sync leaves its place zeroed, though it
// writes the block the place is in whole (O_DIRECT), and the next writes
// the mark there. So a record a sync completed is claimed within a stage
// of it, where a mark last in the next sync claimed it within two (#915).
func TestASyncsMarkGoesFirstInTheNext(t *testing.T) {
	was := segSize
	segSize = 1 << 20
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	w, err := openWALRun(sysEnv{}, dir, 64<<10, 8*segSize, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	if err := w.write([]*pb.Entry{testEntry(1, 1, "a")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	first := w.hole
	if first < 0 || w.off != first+markLen || first != w.done.Load() {
		t.Fatalf("after a sync to %d the mark's place is %d, the log at %d", w.done.Load(), first, w.off)
	}
	if b := diskBytes(t, dir, first, markLen); string(b) != string(make([]byte, markLen)) {
		t.Fatalf("the sync wrote its own mark's place: %x", b)
	}
	if err := w.write([]*pb.Entry{testEntry(2, 1, "b")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	if b := diskBytes(t, dir, first, markLen); !isMark(b, first, first) {
		t.Fatalf("the next sync's first record is %x, not a mark claiming %d", b, first)
	}
	if w.claimed != first || w.hole != w.done.Load() {
		t.Fatalf("claimed %d, the next mark's place %d, durable to %d", w.claimed, w.hole, w.done.Load())
	}
}

// An idle log syncs the last sync's mark once, and then nothing: the mark
// alone takes no mark of its own, or the loop synced one after another for
// good.
func TestAnIdleLogSyncsTheLastMarkOnce(t *testing.T) {
	was := segSize
	segSize = 1 << 20
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	w, err := openWALRun(sysEnv{}, dir, 64<<10, 8*segSize, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	if err := w.write([]*pb.Entry{testEntry(1, 1, "a")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	hole := w.hole
	w.kick()
	if w.inflight {
		t.Fatal("a sync started for the last sync's mark alone")
	}
	later := time.Now().Add(time.Hour)
	w.markIdle(later)
	for deadline := time.Now().Add(10 * time.Second); w.done.Load() < hole+markLen; {
		if time.Now().After(deadline) {
			t.Fatalf("the idle mark's sync is durable to %d of %d", w.done.Load(), hole+markLen)
		}
		time.Sleep(time.Millisecond)
	}
	w.inflight = false
	if b := diskBytes(t, dir, hole, markLen); !isMark(b, hole, hole) {
		t.Fatalf("the idle sync wrote %x, not the last sync's mark", b)
	}
	syncs := w.stats.syncs
	w.markIdle(later.Add(time.Hour))
	w.kick()
	if w.inflight || w.stats.syncs != syncs || w.hole >= 0 {
		t.Fatalf("an idle log synced again: syncs %d of %d, the next mark's place %d", w.stats.syncs, syncs, w.hole)
	}
}

// A record's end check reads a stage past it where this binary wrote the
// log, its mark first in the next sync, and two where #977's binary did,
// its mark last: natively 32 MiB, half the 64 MiB before (#915).
func TestTheRingBoundIsAStageWhereMarksGoFirst(t *testing.T) {
	const off = 1 << 30
	b := ringBound{twoStages: 1 << 20, oneStage: 1 << 29}
	if got, want := b.limit(off)-off, maxStage()+markLen; got != want || maxStage() != 32<<20 {
		t.Fatalf("past a record this binary wrote, the check reads %d, want a stage of %d and a mark", got, maxStage())
	}
	if got, want := b.limit(b.oneStage-1)-(b.oneStage-1), 2*maxStage()+markLen; got != want {
		t.Fatalf("past a record #977's binary wrote, the check reads %d, want two stages and a mark, %d", got, want)
	}
	if got := b.limit(b.twoStages - 1); got != math.MaxInt64 {
		t.Fatalf("past a record an older binary wrote, the check reads to %d, not the ring's end", got)
	}
}

// fillToStage writes entries of a block's data into w's stage, as the
// stage takes them (fits), indexed from index on.
func fillToStage(t *testing.T, w *wal, index uint64) {
	t.Helper()
	for i := index; ; i++ {
		ents := []*pb.Entry{testEntry(i, 1, strings.Repeat("f", block-walEntHdr))}
		if !w.fits(ents) {
			return
		}
		if err := w.write(ents, nil); err != nil {
			t.Fatal(err)
		}
	}
}

// writeMarkedV1 writes the marked file as #977's binary did: from from
// on, run and the runs before it since wrote the log, each sync's mark
// last in the next.
func writeMarkedV1(t *testing.T, dir string, from int64, run uint64) {
	t.Helper()
	b := binary.LittleEndian.AppendUint64(nil, uint64(from))
	b = binary.LittleEndian.AppendUint64(b, run)
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	if err := os.WriteFile(filepath.Join(dir, markedFile), b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// A start reads a stage past the log's end where this binary wrote it, and
// two where #977's binary did. Counted at the seam, the bytes the process
// read, in chunks of 4 KiB: a ring of 1 MiB segments, its log of a few
// records in the first, and a largest stage of 128 KiB.
func TestAStartReadsAStagePastTheEndWhereMarksGoFirst(t *testing.T) {
	const stage = 128 << 10
	wasSeg, wasStage, wasChunk := segSize, maxStage, segChunk
	segSize, maxStage, segChunk = 1<<20, func() int64 { return stage }, 4<<10
	t.Cleanup(func() { segSize, maxStage, segChunk = wasSeg, wasStage, wasChunk })
	dir := t.TempDir()
	w, err := openWALRun(sysEnv{}, dir, 64<<10, 8*segSize, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 10; i++ {
		if err := w.write([]*pb.Entry{testEntry(i, 1, "v")}, nil); err != nil {
			t.Fatal(err)
		}
		syncWAL(t, w)
	}
	end := w.dataOff()
	w.close()
	start := func(run uint64) int64 {
		t.Helper()
		before := readBytes(t)
		w, err := openWALRun(sysEnv{}, dir, 64<<10, 8*segSize, 0, 0, run, nil)
		if err != nil {
			t.Fatal(err)
		}
		read := readBytes(t) - before
		w.close()
		return read
	}
	one := start(2)
	writeMarkedV1(t, dir, 0, 2)
	two := start(3)
	t.Logf("a start of a log ending at %d read %d KiB where marks go first, %d KiB under #977's file", end, one>>10, two>>10)
	if one > end+stage+3*segChunk || two < end+2*stage-segChunk {
		t.Fatalf("a start read %d bytes where marks go first, %d under #977's file: want a stage past the end, %d, and two", one, two, end+stage)
	}
}

// A record #977's binary wrote is checked two stages past it, though this
// binary's starts followed: there its mark lay last in the next sync, up
// to two stages on. Here a record of #977's binary is followed by a whole
// stage's sync, whose mark, the first to claim past the record, ends past
// one stage: the record opens a sync of a whole stage, and the next sync,
// of a whole stage too, ends in the mark. The record is damaged. Read a
// stage past, it would read as a torn tail, and the start would cut the
// entries after it.
func TestARecordOf977sBinaryIsCheckedTwoStagesPastIt(t *testing.T) {
	const stage = 16 << 10
	wasSeg, wasStage, wasFirst, wasChunk := segSize, maxStage, markFirst, segChunk
	// Chunks of 64 bytes: the check reads whole chunks, a little past its
	// limit.
	segSize, maxStage, markFirst, segChunk = 64<<10, func() int64 { return stage }, false, 64
	t.Cleanup(func() { segSize, maxStage, markFirst, segChunk = wasSeg, wasStage, wasFirst, wasChunk })
	dir := t.TempDir()
	// #977's binary, run 1: each sync's mark last in the next.
	w, err := openWALRing(sysEnv{}, dir, stage, 8*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(1, 1, strings.Repeat("a", 100))}, nil); err != nil {
		t.Fatal(err)
	}
	a := w.offs[0] - walEntHdr
	fillToStage(t, w, 2)
	syncWAL(t, w)
	fillToStage(t, w, 1000)
	syncWAL(t, w)
	if w.claimed <= a || w.off-a <= maxStage()+markLen || w.off-a > 2*maxStage()+markLen {
		t.Fatalf("the mark that claims the record at %d ends at %d, claiming %d: not between one and two stages", a, w.off, w.claimed)
	}
	w.close()
	writeMarkedV1(t, dir, 0, 1)
	markFirst = true
	read, write := segs(t, dir)
	bs := read()
	bs[(a+recHead+30)/segSize][(a+recHead+30)%segSize] ^= 0xff
	write(bs)
	if _, err := openWALRun(sysEnv{}, dir, stage, 8*segSize, 0, 0, 2, nil); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("a start of this binary after #977's: %v, want %v", err, ErrCorruptLog)
	}
	if end, err := scanWALBounded(sysEnv{}, dir, 0, ringBound{0, 0}, nil); end != a || err != nil {
		t.Fatalf("read a stage past, the log ends at %d, %v; want it cut at the damage, %d", end, err, a)
	}
}

// A run's first sync opens with a mark that claims the log its start read.
// Without it the last sync of the run before was first claimed by the
// next run's second sync, up to two stages past it, where a start checks
// one: here run 2 syncs a whole stage whose first record is R, run 3 a
// whole stage and then one more, and R is damaged. Read a stage past R,
// the start found no mark that claims it, took the damage for a torn
// tail, and cut every entry of runs 2 and 3 (#1017's review).
func TestARunsFirstSyncClaimsTheLogItsStartRead(t *testing.T) {
	const stage = 16 << 10
	wasSeg, wasStage, wasChunk := segSize, maxStage, segChunk
	segSize, maxStage, segChunk = 64<<10, func() int64 { return stage }, 64
	t.Cleanup(func() { segSize, maxStage, segChunk = wasSeg, wasStage, wasChunk })
	dir := t.TempDir()
	open := func(run uint64) *wal {
		t.Helper()
		w, err := openWALRun(sysEnv{}, dir, stage, 8*segSize, 0, 0, run, nil)
		if err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		return w
	}
	w := open(1)
	if err := w.write([]*pb.Entry{testEntry(1, 1, "x")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	w.close()
	// Run 2: one sync of a whole stage, R first, and no sync after it.
	w = open(2)
	if err := w.write([]*pb.Entry{testEntry(2, 1, strings.Repeat("a", 100))}, nil); err != nil {
		t.Fatal(err)
	}
	r := w.offs[0] - walEntHdr
	fillToStage(t, w, 3)
	syncWAL(t, w)
	hole := w.hole
	w.close()
	if hole < 0 {
		t.Fatal("run 2's last sync left no place for its mark")
	}
	// The close leaves the mark's place zeroed: the mark a crash lost. A
	// stop that wrote it would leave this test showing nothing (#1017's
	// review).
	for _, c := range diskBytes(t, dir, hole, markLen) {
		if c != 0 {
			t.Fatalf("run 2's close wrote at %d, the place of its last sync's mark: want it zeroed, as a crash leaves it", hole)
		}
	}
	// Run 3: a sync of a whole stage, then one more.
	w = open(3)
	fillToStage(t, w, 1000)
	syncWAL(t, w)
	if err := w.write([]*pb.Entry{testEntry(5000, 1, "z")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	w.close()
	read, write := segs(t, dir)
	bs := read()
	bs[(r+recHead+30)/segSize][(r+recHead+30)%segSize] ^= 0xff
	write(bs)
	if _, err := openWALRun(sysEnv{}, dir, stage, 8*segSize, 0, 0, 4, nil); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("run 4, after damage to the record at %d that run 2 synced: %v, want %v", r, err, ErrCorruptLog)
	}
}
