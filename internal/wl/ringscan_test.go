package wl

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// tornRing writes a ring of segSize segments with three synced entries,
// the second across the end of segment 0, and returns its directory, where
// the second entry starts and ends, where its sync's mark ends, and where
// the log ends. The third's sync says the log is durable past the second
// (claimsPast): a sync's mark claims what was durable before it.
func tornRing(t *testing.T) (dir string, start, end, markEnd, last int64) {
	t.Helper()
	dir = t.TempDir()
	w, err := openWALRing(sysEnv{}, dir, 64<<10, 4*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(1, 1, strings.Repeat("a", 100))}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	start = w.off
	if err := w.write([]*pb.Entry{testEntry(2, 1, strings.Repeat("b", int(segSize)))}, nil); err != nil {
		t.Fatal(err)
	}
	end = start + walEntHdr + segSize
	syncWAL(t, w)
	markEnd = w.off
	if err := w.write([]*pb.Entry{testEntry(3, 1, strings.Repeat("c", 100))}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	last = w.off
	w.close()
	if start >= segSize || end <= segSize {
		t.Fatalf("the second entry runs from %d to %d, not across the end of segment 0 at %d", start, end, segSize)
	}
	return dir, start, end, markEnd, last
}

// segs reads the ring's segment files, and writes them back.
func segs(t *testing.T, dir string) (read func() [][]byte, write func([][]byte)) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.seg"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("the ring's segments: %v, %v", paths, err)
	}
	read = func() [][]byte {
		var out [][]byte
		for k := int64(0); ; k++ {
			b, err := os.ReadFile(segPath(dir, k))
			if errors.Is(err, os.ErrNotExist) {
				return out
			}
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, b)
		}
	}
	write = func(bs [][]byte) {
		for k, b := range bs {
			if err := os.WriteFile(segPath(dir, int64(k)), b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	return read, write
}

// A record torn at any byte, and every byte after it lost, ends the log
// before it; a record damaged at any byte, with the next sync's mark kept,
// is damage, and the scan says so. The scan reads a segment a chunk at a
// time (#915), here 64 bytes, so that the tears and the damage fall at
// every place against a chunk's end and the segments' end, and the mark
// that claims past them across a chunk's end too: found only through the
// tail ringDamaged keeps at the seam (#975's review).
func TestARingRecordTornOrDamagedAtAnyByteIsReadAsBefore(t *testing.T) {
	wasSeg, wasChunk := segSize, segChunk
	segSize, segChunk = 4<<10, 64
	t.Cleanup(func() { segSize, segChunk = wasSeg, wasChunk })
	dir, start, end, markEnd, last := tornRing(t)
	read, write := segs(t, dir)
	clean := read()
	at := func(bs [][]byte, off int64) *byte { return &bs[off/segSize][off%segSize] }
	for p := start; p < markEnd; p++ {
		// Torn at p: the crash lost p and every byte after it.
		bs := read()
		for o := p; o < last; o++ {
			*at(bs, o) = 0
		}
		write(bs)
		// The log ends where the first record the tear changed starts:
		// a byte it zeroed may have been zero already.
		third := markEnd + walEntHdr + 100
		want := last
		for _, r := range [][2]int64{{start, end}, {end, markEnd}, {markEnd, third}, {third, last}} {
			if changed(clean, at, max(p, r[0]), r[1]) {
				want = r[0]
				break
			}
		}
		if got, err := scanWAL(sysEnv{}, dir, 0, nil); got != want || err != nil {
			t.Fatalf("torn at %d: the log ends at %d, %v; want %d", p, got, err, want)
		}
		write(clean)
		if p >= end {
			continue
		}
		// Damaged at p: the entry does not check, and the third entry's
		// sync says the log is durable past it.
		bs = read()
		*at(bs, p) ^= 0xff
		write(bs)
		if got, err := scanWAL(sysEnv{}, dir, 0, nil); !errors.Is(err, ErrCorruptLog) {
			t.Fatalf("damaged at %d: the log ends at %d, %v; want ErrCorruptLog", p, got, err)
		}
		write(clean)
	}
}

// changed reports whether zeroing log offsets from up to changes any of
// clean's bytes there.
func changed(clean [][]byte, at func([][]byte, int64) *byte, from, to int64) bool {
	for o := from; o < to; o++ {
		if *at(clean, o) != 0 {
			return true
		}
	}
	return false
}

// A start reads its ring's segments a chunk at a time: what it holds at
// once is a chunk and a record, not a segment. Read whole, each segment
// of a ring was read into memory, and the one the log ends in copied
// once more (#915): here 8 segments of 4 MiB.
func TestARingScanHoldsAChunkNotASegment(t *testing.T) {
	was := segSize
	segSize = 4 << 20
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	w, err := openWALRing(sysEnv{}, dir, 1<<20, 8*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		if err := w.write([]*pb.Entry{testEntry(uint64(i+1), 1, strings.Repeat("v", 1000))}, nil); err != nil {
			t.Fatal(err)
		}
	}
	syncWAL(t, w)
	w.close()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	n := 0
	if _, err := scanWAL(sysEnv{}, dir, 0, func(*walRecord) error { n++; return nil }); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&m1)
	alloc := m1.TotalAlloc - m0.TotalAlloc
	t.Logf("the scan of %d records in a ring of 8 segments of 4 MiB allocated %d KiB", n, alloc>>10)
	if n != 100 || alloc > uint64(4*segChunk) {
		t.Fatalf("the scan of a ring of 8 segments of 4 MiB read %d records and allocated %d KiB, past %d KiB", n, alloc>>10, 4*segChunk>>10)
	}
}

// A sync always carries its mark: the stage keeps room for it after the
// records. A write that left less room in the stage than a mark's had
// the sync after it skip its mark, and a ring's end could then lie past
// the two stages ringDamaged reads (#915).
func TestASyncOfAFullStageCarriesItsMark(t *testing.T) {
	was := segSize
	segSize = 64 << 10
	t.Cleanup(func() { segSize = was })
	const stage = 64 << 10
	w, err := openWALRing(sysEnv{}, t.TempDir(), stage, 8*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	// Entries of a block each until the stage takes no more, then one of
	// as many bytes as the stage still takes.
	for i := uint64(1); ; i++ {
		if err := w.write([]*pb.Entry{testEntry(i, 1, strings.Repeat("v", block-walEntHdr))}, nil); err != nil {
			for n := block - walEntHdr - 1; n >= 0; n-- {
				if w.write([]*pb.Entry{testEntry(i, 1, strings.Repeat("v", n))}, nil) == nil {
					break
				}
			}
			break
		}
	}
	// What was durable before the kick: the helper may make more durable
	// before the check below reads it (#977's review).
	before, done := w.off, w.done.Load()
	w.kick()
	if w.off != before+markLen || w.claimed != done {
		t.Fatalf("the sync of a full stage wrote %d bytes after the records, claimed %d of %d durable; want its mark, %d bytes", w.off-before, w.claimed, done, markLen)
	}
	syncWAL(t, w)
}

// readBytes is what the process read from files: /proc/self/io's rchar.
func readBytes(t *testing.T) int64 {
	t.Helper()
	b, err := os.ReadFile("/proc/self/io")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, "rchar: "); ok {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
	}
	t.Fatal("no rchar in /proc/self/io")
	return 0
}

// A start of an almost empty ring reads the segment its log ends in and
// at most the next: past the log's end, it reads two stages at most for a
// sync's mark (ringDamaged, #915), where this binary wrote the log. It
// read every segment past it, those made ahead of the helper too, each
// whole. Where a start's run does not follow the last of this binary's
// directly, an older binary's may have written the log in between, and
// the start reads to the ring's end (marked). Counted at the seam, the
// bytes the process read: a ring of 8 segments of 1 MiB, whose first three
// are made, and a largest stage of 64 KiB.
func TestAStartOfAnAlmostEmptyRingReadsOneOrTwoSegments(t *testing.T) {
	wasSeg, wasStage := segSize, maxStage
	segSize, maxStage = 1<<20, func() int64 { return 64 << 10 }
	t.Cleanup(func() { segSize, maxStage = wasSeg, wasStage })
	dir := t.TempDir()
	w, err := openWALRun(sysEnv{}, dir, 64<<10, 8*segSize, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 10; i++ {
		if err := w.write([]*pb.Entry{testEntry(i, 1, "v")}, nil); err != nil {
			t.Fatal(err)
		}
	}
	syncWAL(t, w)
	// The segments ahead are made off the helper: wait for them before
	// the close stops it (#977's review).
	var files []string
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if files, err = filepath.Glob(filepath.Join(dir, "*.seg")); err != nil {
			t.Fatal(err)
		}
		if len(files) >= 3 || time.Now().After(deadline) {
			break
		}
	}
	w.close()
	if len(files) < 3 {
		t.Fatalf("the ring has %d segments made, want the one written and the two made ahead", len(files))
	}
	// start returns what start run read, and the segments it found.
	start := func(run uint64) (int64, int64) {
		t.Helper()
		made, err := filepath.Glob(filepath.Join(dir, "*.seg"))
		if err != nil {
			t.Fatal(err)
		}
		before := readBytes(t)
		n := 0
		w, err := openWALRun(sysEnv{}, dir, 64<<10, 8*segSize, 0, 0, run, func(*walRecord) error { n++; return nil })
		if err != nil {
			t.Fatal(err)
		}
		read := readBytes(t) - before
		w.close()
		if n != 10 {
			t.Fatalf("start %d read %d records, want 10", run, n)
		}
		t.Logf("start %d of a ring of 8 segments of 1 MiB, %d made, its log of 10 records in the first, read %d KiB", run, len(made), read>>10)
		return read, int64(len(made))
	}
	// Two stages past the log's end lie within its segment: it reads that,
	// and the ring's and the marked file's few bytes.
	if read, _ := start(2); read > segSize+block {
		t.Fatalf("start 2, after this binary's start 1, read %d KiB, past the segment its log ends in", read>>10)
	}
	// Start 3 was an older binary's, or failed before it wrote the file.
	if read, made := start(4); read < made*segSize {
		t.Fatalf("start 4, after start 3 of another binary maybe, read %d KiB, not the ring's %d segments to its end", read>>10, made)
	}
	if read, _ := start(5); read > segSize+block {
		t.Fatalf("start 5, after this binary's start 4, read %d KiB, past the segment its log ends in", read>>10)
	}
}

// A ring an older binary wrote after this binary's start is read to its
// end too: the marked file is this binary's start's, but the start after
// the older binary's run does not directly follow it, and the older
// binary's syncs may have left out their marks any number in a row.
// Trusted, the file bounded the check from where this binary's start
// began, past which the older binary wrote, and the start read the damage
// for a torn tail and cut the entries after it (#977's review).
func TestARingAnOlderBinaryWroteAfterThisBinarysStartIsReadToItsEnd(t *testing.T) {
	const stage = 16 << 10
	wasSeg, wasStage, wasRoom, wasChunk := segSize, maxStage, markRoom, segChunk
	segSize, maxStage, segChunk = 64<<10, func() int64 { return stage }, 1<<10
	t.Cleanup(func() { segSize, maxStage, markRoom, segChunk = wasSeg, wasStage, wasRoom, wasChunk })
	dir := t.TempDir()
	// This binary's start, run 1: it writes the marked file, from 0 on.
	w, err := openWALRun(sysEnv{}, dir, stage, 8*segSize, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(1, 1, "n")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	w.close()
	// Run 2, an older binary's: it leaves the marked file as it was, and
	// four full stages' syncs after record a leave out their marks.
	markRoom = 0
	w, err = openWALRing(sysEnv{}, dir, stage, 8*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(2, 1, strings.Repeat("a", 100))}, nil); err != nil {
		t.Fatal(err)
	}
	a := w.offs[0] - walEntHdr
	syncWAL(t, w)
	for i := range uint64(4) {
		claimed := w.claimed
		fillStage(t, w, 3+i)
		syncWAL(t, w)
		if w.claimed != claimed {
			t.Fatalf("the sync of full stage %d wrote its mark", i)
		}
	}
	if err := w.write([]*pb.Entry{testEntry(7, 1, "z")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	if w.claimed <= a || w.off-a <= 2*maxStage()+markLen {
		t.Fatalf("the first mark that claims the record at %d ends at %d, claiming to %d: not past two stages", a, w.off, w.claimed)
	}
	w.close()
	markRoom = markLen
	if got, err := readMarked(sysEnv{}, dir, 2); err != nil || got != 0 {
		t.Fatalf("the marked file says this binary wrote from %d, want 0, run 1's", got)
	}
	read, write := segs(t, dir)
	bs := read()
	bs[(a+recHead+30)/segSize][(a+recHead+30)%segSize] ^= 0xff
	write(bs)
	// Run 3, this binary's: the file is run 1's, not run 2's.
	if _, err := openWALRun(sysEnv{}, dir, stage, 8*segSize, 0, 0, 3, nil); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("start 3, after an older binary's run 2: %v, want %v", err, ErrCorruptLog)
	}
}

// fillStage writes records into w's stage until it has no room for a
// sync's mark.
func fillStage(t *testing.T, w *wal, index uint64) {
	t.Helper()
	for {
		room := w.stageLen - block - (w.off - w.done.Load())
		var err error
		switch {
		case room < markLen:
			return
		case room > walEntHdr:
			err = w.write([]*pb.Entry{testEntry(index, 1, strings.Repeat("f", int(min(room-walEntHdr, block))))}, nil)
		default:
			err = w.write(nil, make([]byte, room-recHead))
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

// A ring that a binary before #915's wrote, whose syncs left out their
// marks in a stage too full for them, is read to its end at the first
// starts of this binary: the mark that claims a record may lie any number
// of stages past it. Here four syncs in a row leave it out, written as
// that binary wrote them (markRoom 0), and a record they follow is
// damaged. Read within two stages, the damage would read as a torn tail,
// and the log would end before it, with the entries after it committed.
// The start reads on, finds the mark and stops on the damage, as main's
// does, until this binary has written past it: from where the marked file
// says, with each start's run following the last's.
func TestARingWrittenBeforeEverySyncHadItsMarkIsReadToItsEnd(t *testing.T) {
	const stage = 16 << 10
	wasSeg, wasStage, wasRoom, wasChunk := segSize, maxStage, markRoom, segChunk
	segSize, maxStage, markRoom, segChunk = 64<<10, func() int64 { return stage }, 0, 1<<10
	t.Cleanup(func() { segSize, maxStage, markRoom, segChunk = wasSeg, wasStage, wasRoom, wasChunk })
	dir := t.TempDir()
	// The old binary's run: run 0 writes no marked file.
	w, err := openWALRing(sysEnv{}, dir, stage, 8*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(1, 1, strings.Repeat("a", 100))}, nil); err != nil {
		t.Fatal(err)
	}
	a := w.offs[0] - walEntHdr
	syncWAL(t, w)
	for i := range uint64(4) {
		claimed := w.claimed
		fillStage(t, w, 2+i)
		syncWAL(t, w)
		if w.claimed != claimed {
			t.Fatalf("the sync of full stage %d wrote its mark", i)
		}
	}
	if err := w.write([]*pb.Entry{testEntry(6, 1, "z")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	if w.claimed <= a || w.off-a <= 2*maxStage()+markLen {
		t.Fatalf("the first mark that claims the record at %d ends at %d, claiming to %d: not past two stages", a, w.off, w.claimed)
	}
	w.close()
	markRoom = markLen
	// This binary's first start: it reads the ring to its end, and writes
	// its end in the marked file. Its second reads from there within two
	// stages.
	w, err = openWALRun(sysEnv{}, dir, stage, 8*segSize, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	from := w.off
	if err := w.write([]*pb.Entry{testEntry(7, 1, "n")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	w.close()
	if got, err := readMarked(sysEnv{}, dir, 2); err != nil || got != from {
		t.Fatalf("the marked file says this binary wrote from %d, want %d", got, from)
	}
	read, write := segs(t, dir)
	bs := read()
	bs[(a+recHead+30)/segSize][(a+recHead+30)%segSize] ^= 0xff
	write(bs)
	if end, err := scanWALBounded(sysEnv{}, dir, 0, 0, nil); end != a || err != nil {
		t.Fatalf("read within two stages, the log ends at %d, %v; want it cut at the damage, %d", end, err, a)
	}
	for _, run := range []uint64{2, 9} {
		if _, err := openWALRun(sysEnv{}, dir, stage, 8*segSize, 0, 0, run, nil); !errors.Is(err, ErrCorruptLog) {
			t.Fatalf("start %d: %v, want %v", run, err, ErrCorruptLog)
		}
	}
}

// A crash that loses the mark of a run's last sync leaves that run's last
// records claimed by no mark. The next run's first mark is the first to
// claim them, and may lie more than two stages past one of them. So a
// start's bound is its own recovered end: a record before it that does
// not check is read to the ring's end, and found claimed, as main's is.
// Bounded from the first run's start, the damage read as a torn tail, and
// the start cut the log there, with entries a mark had claimed (#977's
// review).
func TestARunWhoseLastMarkACrashLostIsReadToItsEnd(t *testing.T) {
	// A stage of many blocks, so that three syncs' records lie past two
	// stages from the first of them.
	const stage = 64 << 10
	wasSeg, wasStage, wasChunk := segSize, maxStage, segChunk
	segSize, maxStage, segChunk = 256<<10, func() int64 { return stage }, 1<<10
	t.Cleanup(func() { segSize, maxStage, segChunk = wasSeg, wasStage, wasChunk })
	dir := t.TempDir()
	// Run 1: a full stage, synced, whose mark claims only what was durable
	// before it; then another, whose sync's mark the crash loses.
	w, err := openWALRun(sysEnv{}, dir, stage, 8*segSize, 0, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(1, 1, strings.Repeat("a", 100))}, nil); err != nil {
		t.Fatal(err)
	}
	a := w.offs[0] - walEntHdr
	fullStage(t, w, 2)
	syncWAL(t, w)
	fullStage(t, w, 3)
	lost := w.off
	syncWAL(t, w)
	if w.off-lost != markLen {
		t.Fatalf("run 1's last sync wrote %d bytes after its records, want its mark, %d", w.off-lost, markLen)
	}
	w.close()
	read, write := segs(t, dir)
	bs := read()
	for o := lost; o < lost+markLen; o++ {
		bs[o/segSize][o%segSize] = 0
	}
	write(bs)
	// Run 2 recovers to where the lost mark began, and writes a stage more:
	// its first mark is the first to claim record a.
	w, err = openWALRun(sysEnv{}, dir, stage, 8*segSize, 0, 0, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if w.off != lost {
		t.Fatalf("run 2 recovered to %d, want %d, where run 1's lost mark began", w.off, lost)
	}
	fullStage(t, w, 4)
	syncWAL(t, w)
	if w.claimed <= a || w.off-a <= 2*maxStage()+markLen {
		t.Fatalf("the first mark that claims the record at %d ends at %d, claiming to %d: not past two stages", a, w.off, w.claimed)
	}
	w.close()
	if got, err := readMarked(sysEnv{}, dir, 3); err != nil || got != lost {
		t.Errorf("the marked file bounds start 3 from %d, %v; want run 2's start, %d", got, err, lost)
	}
	bs = read()
	bs[(a+recHead+30)/segSize][(a+recHead+30)%segSize] ^= 0xff
	write(bs)
	if _, err := scanWAL(sysEnv{}, dir, 0, nil); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("the whole ring read: %v, want %v", err, ErrCorruptLog)
	}
	w, err = openWALRun(sysEnv{}, dir, stage, 8*segSize, 0, 0, 3, nil)
	if err == nil {
		w.close()
	}
	if !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("start 3: %v, want %v: the damaged record, which run 2's mark claims, was cut as a torn tail", err, ErrCorruptLog)
	}
}

// fullStage writes entries of a block into w's stage until it takes no
// more, with the room for a sync's mark this binary keeps.
func fullStage(t *testing.T, w *wal, index uint64) {
	t.Helper()
	for n := 0; ; n++ {
		err := w.write([]*pb.Entry{testEntry(index, 1, strings.Repeat("f", block-walEntHdr))}, nil)
		if errors.Is(err, errStageFull) && n > 0 {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}
