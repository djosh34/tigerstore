//go:build !(sim || simio)

// A native test moved out of rot_test.go (#1131). It hands selfContained
// a file the OS opened, as wl's file, which the simulator's builds make the
// simulator's descriptor, *simFile.

package wl

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAValueDamagedInTheLogIsNotSentToAFollower(t *testing.T) {
	n, l := ckptNode(t)
	st := n.st
	putValue(t, st, l, "/a", "a value the log keeps")
	writeCkptAt(t, n, 7) // the values stay in the log
	id, _ := st.find([]byte("/a"))
	if inCkpt(st.keys[id].voff) {
		t.Fatal("the checkpoint took the value in")
	}
	l.b[st.keys[id].voff+1] ^= 1
	f, err := os.Open(filepath.Join(n.ckptDir, ckptName(7)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	sent, err := os.Create(filepath.Join(t.TempDir(), "sent"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sent.Close() }()
	wantBadValue(t, "the follower's checkpoint", selfContained(t.Context(), f, l, sent))
}
