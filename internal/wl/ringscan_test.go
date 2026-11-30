package wl

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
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
