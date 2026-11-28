package wl

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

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
// time (#915), here 100 bytes, so that the tears and the damage fall at
// every place against a chunk's end and the segments' end.
func TestARingRecordTornOrDamagedAtAnyByteIsReadAsBefore(t *testing.T) {
	wasSeg, wasChunk := segSize, segChunk
	segSize, segChunk = 4<<10, 100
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
	before := w.off
	w.kick()
	if w.off != before+markLen || w.claimed != w.done.Load() {
		t.Fatalf("the sync of a full stage wrote %d bytes after the records, claimed %d of %d durable; want its mark, %d bytes", w.off-before, w.claimed, w.done.Load(), markLen)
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
// sync's mark (ringDamaged, #915). It read every segment past it, those
// made ahead of the helper too, each whole. Counted at the seam, the bytes
// the process read: a ring of 8 segments of 1 MiB, whose first three are
// made, and a largest stage of 64 KiB.
func TestAStartOfAnAlmostEmptyRingReadsOneOrTwoSegments(t *testing.T) {
	wasSeg, wasStage := segSize, maxStage
	segSize, maxStage = 1<<20, func() int64 { return 64 << 10 }
	t.Cleanup(func() { segSize, maxStage = wasSeg, wasStage })
	dir := t.TempDir()
	w, err := openWALRing(sysEnv{}, dir, 64<<10, 8*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 10; i++ {
		if err := w.write([]*pb.Entry{testEntry(i, 1, "v")}, nil); err != nil {
			t.Fatal(err)
		}
	}
	syncWAL(t, w)
	w.close()
	files, err := filepath.Glob(filepath.Join(dir, "*.seg"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) < 3 {
		t.Fatalf("the ring has %d segments made, want the one written and the two made ahead", len(files))
	}
	before := readBytes(t)
	n := 0
	if _, err := scanWAL(sysEnv{}, dir, 0, func(*walRecord) error { n++; return nil }); err != nil {
		t.Fatal(err)
	}
	read := readBytes(t) - before
	t.Logf("a start of a ring of 8 segments of 1 MiB, its log of %d records in the first, read %d KiB", n, read>>10)
	if n != 10 || read > 2*segSize {
		t.Fatalf("a start of a ring of 8 segments of 1 MiB read %d records and %d KiB, past two segments", n, read>>10)
	}
}
