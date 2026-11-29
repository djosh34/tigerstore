package wl

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// archivedRing opens a log with a ring of eight segments of 16 KiB and an
// archive, and writes entries of about 3 KiB from index 1 on, cutting the
// log up to each until it reaches segment uncut, as a checkpoint at the
// last entry cuts, and on without cutting until it reaches segment until
// or the log fails. It returns the log, the next index, where the last
// entry's record starts, and the failure.
func archivedRing(t *testing.T, archive string, uncut, until int64) (*wal, uint64, int64, error) {
	t.Helper()
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	w, err := openWALArchived(sysEnv{}, t.TempDir(), archive, 64<<10, ringMinSegs*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	i, last := uint64(1), int64(0)
	deadline := time.Now().Add(30 * time.Second)
	for w.off/segSize < until {
		if f := w.failed.Load(); f != nil {
			return w, i, last, *f
		}
		if time.Now().After(deadline) {
			t.Fatalf("the log reached %d of segment %d in 30 s", w.off, until)
		}
		if w.off/segSize < uncut && w.ringRoom() < 2*segSize {
			// Wait for the maker to give the cut segments back.
			time.Sleep(time.Millisecond)
			continue
		}
		last = w.off
		if err := w.write([]*pb.Entry{testEntry(i, 1, strings.Repeat("a", 3<<10))}, nil); err != nil {
			return w, i, last, err
		}
		i++
		syncWAL(t, w)
		if w.off/segSize < uncut {
			w.cut(last)
		}
	}
	return w, i, last, nil
}

// TestTheLogArchiveKeepsEverySegmentItLetsGo is #948's archive: a ring of
// eight segments, written past two laps and cut as it goes (recycle),
// copies each segment it lets go of into the archive before it reuses its
// space. The last three segments are written without a cut, as when a
// node crashes between a checkpoint and its cut; the start from the last
// record lets go of the ones before it (letGo), and copies them first.
// The archive's segments and those the log still holds read back every
// entry from 1, in order, so no copy lacks a segment or its end.
func TestTheLogArchiveKeepsEverySegmentItLetsGo(t *testing.T) {
	archive := filepath.Join(t.TempDir(), "archive")
	const uncut = 2 * ringMinSegs
	w, next, last, err := archivedRing(t, archive, uncut, uncut+3)
	if err != nil {
		t.Fatal(err)
	}
	dir, rbase := w.dir, w.rbase
	w.close()
	if rbase >= uncut {
		t.Fatalf("the log was cut to segment %d, past %d, where the writes stopped cutting", rbase, uncut)
	}
	// A start from the last record lets go of the segments before it,
	// which no cut freed: it must copy them first.
	w, err = openWALArchived(sysEnv{}, dir, archive, 64<<10, ringMinSegs*segSize, last, last, nil)
	if err != nil {
		t.Fatal(err)
	}
	w.close()
	for k := rbase; k < last/segSize; k++ {
		if _, err := os.Stat(filepath.Join(archive, filepath.Base(segPath("", k)))); err != nil {
			t.Fatalf("segment %d, which the start let go of, is not in the archive: %v", k, err)
		}
	}
	merged := t.TempDir()
	for _, from := range []string{dir, archive} {
		names, err := os.ReadDir(from)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range names {
			if !strings.HasSuffix(e.Name(), ".seg") && e.Name() != ringMeta {
				continue
			}
			if _, err := os.Stat(filepath.Join(merged, e.Name())); err == nil {
				continue // the log's own wins over an archived copy
			}
			b, err := os.ReadFile(filepath.Join(from, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(merged, e.Name()), b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	got := uint64(0)
	if _, err := scanWAL(sysEnv{}, merged, 0, func(r *walRecord) error {
		if r.kind == recEntry {
			if r.index != got+1 {
				t.Fatalf("entry %d after %d", r.index, got)
			}
			got = r.index
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got != next-1 {
		t.Fatalf("the archive and the log read back entries 1 to %d of %d", got, next-1)
	}
	t.Logf("%d entries over %d segments of a ring of %d, from 1, the log holding from segment %d", got, w.off/segSize+1, ringMinSegs, rbase)
}

// TestALogWhoseArchiveFailsStops: a copy the archive cannot take stops the
// log, as a write it cannot make does; the segment is not reused, and
// the archive never lacks one silently.
func TestALogWhoseArchiveFailsStops(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes into a directory without write permission")
	}
	archive := filepath.Join(t.TempDir(), "archive")
	if err := os.Mkdir(archive, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(archive, 0o700) })
	_, _, _, err := archivedRing(t, archive, 2*ringMinSegs, 2*ringMinSegs)
	if err == nil || !strings.Contains(err.Error(), "archive the log's segment") {
		t.Fatalf("a ring past its first lap with an archive it cannot write: %v; want the log stopped on the archive", err)
	}
}

// A log archive needs a ring: a log without one removes its segments
// with the checkpoints, and would archive none of them silently. The
// config refuses one with no ring; and a log made without a ring, which
// keeps none, is refused at start with an archive, though the config now
// asks for a ring (#996's review).
func TestALogArchiveNeedsARing(t *testing.T) {
	dir := t.TempDir()
	w, err := openWAL(sysEnv{}, dir, 64<<10, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write([]*pb.Entry{testEntry(1, 1, "a")}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	w.close()
	if _, err := openWALArchived(sysEnv{}, dir, filepath.Join(t.TempDir(), "archive"), 64<<10, ringMinSegs*segSize, 0, 0, nil); !errors.Is(err, errConfig) {
		t.Fatalf("a log made without a ring, opened with an archive: %v; want it refused", err)
	}
	for _, c := range []struct {
		name string
		cfg  Config
		bad  bool
	}{
		{"no ring", Config{LogArchive: "a", LogRing: -1}, true},
		{"no quota, so no ring", Config{LogArchive: "a", QuotaBackendBytes: -1}, true},
		{"a ring", Config{LogArchive: "a", LogRing: ringMinSegs * segSize}, false},
	} {
		err := c.cfg.check()
		if refused := errors.Is(err, errConfig) && strings.Contains(err.Error(), "log archive"); refused != c.bad {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}
