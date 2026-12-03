package sim

import (
	"encoding/binary"
	"hash/crc32"
	"slices"
	"testing"

	"github.com/djosh34/tigerstore/internal/simfs"
	"github.com/djosh34/tigerstore/internal/wl"
)

// wlRec is a wl log record of kind with body as it checks at log offset
// off: a CRC32C of its length, kind and body, seeded with the offset (wl's
// wal.go: recSeed, checks).
func wlRec(off int64, kind byte, body []byte) []byte {
	castagnoli := crc32.MakeTable(crc32.Castagnoli)
	b := make([]byte, 9+len(body))
	binary.LittleEndian.PutUint32(b[4:], uint32(len(body)))
	b[8] = kind
	copy(b[9:], body)
	var o [8]byte
	binary.LittleEndian.PutUint64(o[:], uint64(off))
	binary.LittleEndian.PutUint32(b, crc32.Update(crc32.Update(0, castagnoli, o[:]), castagnoli, b[4:]))
	return b
}

// wlSegBytes is the size of a segment of a wl node's log in this build.
func wlSegBytes() int64 {
	k, _ := wl.SegmentPlace(1 << 40)
	return (1 << 40) / k
}

// ringDisk is a disk whose log, from offset 0, holds b: whole segments, as
// a formatted ring's are, zeros past b, and with ring, the ring's meta
// file.
func ringDisk(t *testing.T, b []byte, ring bool) *simfs.Disk {
	t.Helper()
	seg := wlSegBytes()
	d := simfs.New()
	if err := d.Mkdir("wal"); err != nil {
		t.Fatal(err)
	}
	if err := d.SyncDir(); err != nil {
		t.Fatal(err)
	}
	for k := int64(0); k*seg < int64(len(b)); k++ {
		whole := make([]byte, seg)
		copy(whole, b[k*seg:])
		f, err := d.Create(wlSegment(k))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(whole); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if ring {
		f, err := d.Create(wlRingMeta)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("ring")); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.SyncDirOf("wal"); err != nil {
		t.Fatal(err)
	}
	return d
}

// TestDamageGoesOnlyWhereAMarkClaims is #1071: the simulator damages only
// records of a ring's log that a sync's mark claims (wl's logring.go).
// Records no mark claims are the last sync's, whose damage reads as the
// sync a crash tore, and the start ends the log before them without a
// word: a misread there, which the start must refuse, went unnoticed in
// TestBulkLoad under the race build. A mark claims only the log before
// its own offset, so with no mark past where the checkpoint left the log,
// nothing there may be damaged; with one, only segments wholly before
// what it claims.
func TestDamageGoesOnlyWhereAMarkClaims(t *testing.T) {
	seg := wlSegBytes()
	if seg > 64<<10 {
		t.Skip("needs the simulator's segments of 16 KiB: the sim or simio build (scripts/sim.sh)")
	}
	const from = 100
	ptr := wl.Pointer{FirstSegment: 0, LogFrom: from}
	body := make([]byte, seg/4)
	// log returns records from from, a quarter of a segment each, and
	// with mark, a sync's mark after the first claimed of them that
	// claims them, then the rest after it, as the next sync's.
	log := func(claimed, rest int, mark bool) ([]byte, int64) {
		b := make([]byte, from)
		off := int64(from)
		for range claimed {
			r := wlRec(off, 2, body)
			b, off = append(b, r...), off+int64(len(r))
		}
		claims := off
		if mark {
			var c [8]byte
			binary.LittleEndian.PutUint64(c[:], uint64(claims))
			r := wlRec(off, wl.KindSynced, c[:])
			b, off = append(b, r...), off+int64(len(r))
		}
		for range rest {
			r := wlRec(off, 2, body)
			b, off = append(b, r...), off+int64(len(r))
		}
		return b, claims
	}

	records := func(d *simfs.Disk) []wl.Record {
		return wl.Records(func(k int64) []byte { return d.DurableBytes(wlSegment(k)) }, from)
	}

	t.Run("no mark past the checkpoint's offset", func(t *testing.T) {
		b, _ := log(0, 32, false)
		d := ringDisk(t, b, true)
		recs := records(d)
		if len(recs) != 32 {
			t.Fatalf("the log holds %d records, want 32", len(recs))
		}
		if segs := wlSealed(d, ptr); len(segs) != 0 {
			t.Errorf("a log whose records past the checkpoint's offset no mark claims, all of the last sync: damage may go in %v, want nowhere", segs)
		}
		if got := wlFlippable(d, recs); got != 0 {
			t.Errorf("a log whose records past the checkpoint's offset no mark claims: %d of them may be flipped, want none (#1074's Astra review)", got)
		}
	})

	t.Run("a mark that claims part of the log", func(t *testing.T) {
		b, claims := log(20, 12, true)
		d := ringDisk(t, b, true)
		// The segments after the first the start reads, segment 0, that end
		// at or before the claim (#1074's Astra review).
		var want []string
		for k := ptr.FirstSegment + 1; (k+1)*seg <= claims; k++ {
			want = append(want, wlSegment(k))
		}
		if len(want) == 0 {
			t.Fatalf("a mark claims the log to %d, short of a whole segment past the first: the test shows nothing", claims)
		}
		if segs := wlSealed(d, ptr); !slices.Equal(segs, want) {
			t.Errorf("a mark claims the log to %d: damage may go in %v, want %v", claims, segs, want)
		}
		if got := wlFlippable(d, records(d)); got != 20 {
			t.Errorf("a mark claims the 20 records before it: %d may be flipped, want 20", got)
		}
	})

	t.Run("a log without a ring", func(t *testing.T) {
		b, _ := log(0, 32, false)
		d := ringDisk(t, b, false)
		if segs := wlSealed(d, ptr); len(segs) == 0 {
			t.Error("a log without a ring and without marks: damage may go nowhere, want two segments before the end of its records")
		}
		if got := wlFlippable(d, records(d)); got != 31 {
			t.Errorf("a log without a ring and without marks: %d records may be flipped, want all but the last, 31", got)
		}
	})
}
