//go:build !(sim || simio)

// Native tests moved out of snapcopy_test.go: each hands wl a file the OS opened, or
// stubs statfs (freeSpaceOf), which the simulator's builds, whose files are
// its own descriptors, do not have (#1131).

package wl

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
)

// A client receives a complete copy of the newest checkpoint after its
// older copy loses its log, even with no further applies after the cut.
func TestAClientSnapshotRetriesACopyWhoseLogWasCut(t *testing.T) {
	n := copyRingNode(t)
	c, _, h := snapshotClient(t, n)
	src := retiredCopy(t, n)
	l := copyLoop(t, n)
	l.prepareClientSnap(h, src)
	l.goes.Wait()
	if err := l.runPosts(); err != nil {
		t.Fatal(err)
	}
	if len(n.snapWaiters) != 1 || n.snapWaiters[0] != h || n.storage.wantCkpt || len(n.clientSnaps) != 0 {
		t.Fatal("the cut copy did not queue a fresh checkpoint for its client")
	}
	n.shell = &copyShell{l: l}
	if err := n.maybeCkpt(); err != nil {
		t.Fatal(err)
	}
	l.goes.Wait()
	if err := l.runPosts(); err != nil {
		t.Fatal(err)
	}
	if len(n.snapWaiters) != 0 || n.storage.wantCkpt || len(n.clientSnaps) != 1 {
		t.Fatal("the retry did not use the newest checkpoint of the quiet store")
	}
	cs := n.clientSnaps[0]
	if !bytes.Equal(cs.head, clientSnapHead(n.clusterID, ckptMeta{index: n.applied, term: 2, rev: n.st.rev})) {
		t.Fatal("the retry kept the old snapshot's header")
	}
	loaded, err := newStore()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = loaded.close() }()
	if _, err := loadCkpt(cs.f, 0, loaded); err != nil {
		t.Fatal(err)
	}
	if got, ok := valueAt(t, loaded, "/kept", loaded.rev); !ok || got != strings.Repeat("v", int(2*segSize)) || loaded.rev != n.st.rev {
		t.Fatal("the retried snapshot lost the cut value or its revision")
	}
	if _, err := cs.f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		n.sendClientSnaps()
	}
	if c.get(1) != nil || len(n.clientSnaps) != 0 || cs.sent != cs.size || len(c.out) <= int(cs.size) {
		t.Fatal("the complete retried snapshot was not sent")
	}
	if _, err := cs.f.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("the sent copy stayed open: %v", err)
	}
	b := clientSnapshotBytes(t, c.out)
	if len(b) != int(cs.size) || len(b)%512 != sha256.Size {
		t.Fatalf("the client received an incomplete snapshot of %d bytes", len(b))
	}
	if sum := sha256.Sum256(b[:len(b)-sha256.Size]); !bytes.Equal(sum[:], b[len(b)-sha256.Size:]) {
		t.Fatal("the retried snapshot's digest does not match")
	}
}
