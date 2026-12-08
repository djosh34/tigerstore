//go:build !(sim || simio)

// Native tests moved out of logring_model_test.go: each hands wl a file the OS opened, or
// stubs statfs (freeSpaceOf), which the simulator's builds, whose files are
// its own descriptors, do not have (#1131).

package wl

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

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
	_, err := openWALRing(dir, 64<<10, 8*segSize, 0, 0, nil)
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
	w, err := openWALRing(dir, 64<<10, ring, 0, 0, nil)
	if err != nil {
		t.Fatalf("a start after an interrupted format: %v", err)
	}
	w.close()
	if n := countRingFiles(t, dir); n != ring/segSize {
		t.Fatalf("the ring holds %d files, formatted with %d", n, ring/segSize)
	}
}
