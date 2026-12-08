//go:build !(sim || simio)

// Native tests moved out of ckpt_test.go (#1131). One hands selfContained
// a file the OS opened, as wl's file; the other calls Stat on wl's own
// file. The simulator's builds make that file the simulator's descriptor,
// *simFile, which has no Stat.

package wl

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// A checkpoint leaves the values of the log it does not cut where they
// are: it names them there, and a store loaded from it reads them from
// the log. The copy a follower gets holds every value, and loads with no
// log at all.
func TestACheckpointLeavesValuesInTheLogItKeeps(t *testing.T) {
	n, l := ckptNode(t)
	st := n.st
	putValue(t, st, l, "/a", "a1") // 2
	putValue(t, st, l, "/b", "b1") // 3
	putValue(t, st, l, "/a", "a2") // 4
	writeCkptAt(t, n, 7)
	if n.ckptCut != 0 {
		t.Fatalf("the log is cut at %d", n.ckptCut)
	}
	reads := map[string]string{"/a@2": "a1", "/a@4": "a2", "/b@4": "b1"}
	check := func(st *store, what string) {
		t.Helper()
		for at, want := range reads {
			key, rev, _ := strings.Cut(at, "@")
			r, _ := strconv.ParseInt(rev, 10, 64)
			if got, live := valueAt(t, st, key, r); got != want || !live {
				t.Errorf("%s: %s reads %q live %v, want %q", what, at, got, live, want)
			}
		}
	}
	check(st, "the store")
	f, err := os.Open(filepath.Join(n.ckptDir, ckptName(7)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	loaded, err := newStore()
	if err != nil {
		t.Fatal(err)
	}
	loaded.log = l
	if _, err := loadCkpt(f, 1, loaded); err != nil {
		t.Fatal(err)
	}
	check(loaded, "the loaded store")

	sent, err := os.Create(filepath.Join(t.TempDir(), "sent"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sent.Close() }()
	if err := selfContained(t.Context(), f, l, sent); err != nil {
		t.Fatal(err)
	}
	follower, err := newStore()
	if err != nil {
		t.Fatal(err)
	}
	l.b = nil
	if _, err := loadCkpt(sent, 0, follower); err != nil {
		t.Fatal(err)
	}
	check(follower, "the follower's store")
}

// A checkpoint whose writer wrote its last chunk, aborted before the loop
// took the result, has its file closed: the writer leaves the file to
// ckptDone, which an abort never runs, and the descriptor stayed open
// (#689's re-check of area A).
func TestAnAbortedCheckpointClosesItsFile(t *testing.T) {
	n, l := ckptNode(t)
	putValue(t, n.st, l, "/a", "v")
	if err := n.startCkpt(5, 1, 0); err != nil {
		t.Fatal(err)
	}
	r := n.ckpt
	for !r.lastOut {
		if err := n.ckptStep(false); err != nil {
			t.Fatal(err)
		}
		if n.ckpt == nil {
			t.Fatal("the checkpoint was taken before its last chunk went out")
		}
	}
	<-r.w.done
	f := r.w.f
	if f == nil {
		t.Fatal("the writer that wrote its last chunk holds no file")
	}
	n.abortCkpt()
	if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("the aborted checkpoint's file is still open: Stat gave %v", err)
	}
}
