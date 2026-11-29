package simos

import (
	"runtime"
	"testing"
	"weak"

	"golang.org/x/sys/unix"

	"github.com/djosh34/tigerstore/internal/simfs"
)

// A start's end lets go of the files it left open, as the system closes
// a process's files (#813). The table kept each such descriptor's entry
// for good, and through it the file's handle and the start's disk: a
// cold restart's node, stopped while it wrote a snapshot of 160 MB, kept
// that snapshot's writes live to the end of the process, and so did each
// crash of a run's node, for the files it had open. Descriptors it closed
// are not its own any more, and another start's stay theirs.
func TestAStartsEndLetsGoOfTheFilesItLeftOpen(t *testing.T) {
	o := New()
	other := o.NewNode("/data", simfs.New(), nil)
	if err := other.MkdirAll("/data/wal"); err != nil {
		t.Fatal(err)
	}
	kept, err := other.Open("/data/wal/kept", unix.O_RDWR|unix.O_CREAT, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	var gone weak.Pointer[simfs.Disk]
	func() {
		disk := simfs.New()
		n := o.NewNode("/data", disk, nil)
		if err := n.MkdirAll("/data/wal"); err != nil {
			t.Fatal(err)
		}
		// More files than the first pruning of a start's descriptors.
		for i := range 100 {
			fd, err := n.Open("/data/wal/f", unix.O_RDWR|unix.O_CREAT, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			if i < 99 {
				if err := o.Close(fd); err != nil {
					t.Fatal(err)
				}
				continue
			}
			// Written, never synced, never closed.
			if _, err := o.Write(fd, make([]byte, 1<<20)); err != nil {
				t.Fatal(err)
			}
		}
		n.Exited()
		gone = weak.Make(disk)
	}()
	runtime.GC()
	runtime.GC()
	if gone.Value() != nil {
		t.Fatal("the disk of a start that ended stays live through a file it left open")
	}
	if _, err := o.Write(kept, []byte("still open")); err != nil {
		t.Fatalf("another start's open file, after one start ended: %v", err)
	}
}
