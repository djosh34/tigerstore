//go:build !(sim || simio)

package wl

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A copy of a checkpoint for a follower stops at its next read once its
// node stops, and writes nothing more: one that names its values in the
// node's files, and one that holds them inline, as a copy made for a
// follower does, which no read of the log stops (#941). The copy is of
// 8 MiB, eight of its buffers, and the node stops at its first write.
func TestACheckpointCopyStopsWithItsNode(t *testing.T) {
	n, l := ckptNode(t)
	for i := range 64 {
		putValue(t, n.st, l, fmt.Sprintf("/k%03d", i), strings.Repeat("v", 128<<10))
	}
	writeCkpt(t, n, 200)
	named, err := os.Open(filepath.Join(n.ckptDir, ckptName(200)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = named.Close() }()
	inline, err := os.Create(filepath.Join(t.TempDir(), "inline"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = inline.Close() }()
	if err := selfContained(t.Context(), named, l, inline); err != nil {
		t.Fatal(err)
	}
	fi, err := inline.Stat()
	if err != nil {
		t.Fatal(err)
	}
	whole := fi.Size()
	for _, c := range []struct {
		name string
		src  file
	}{{"values named", named}, {"values inline", inline}} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			w := &stopAtWrite{stop: cancel}
			err := selfContained(ctx, c.src, l, w)
			if !errors.Is(err, context.Canceled) || w.n > whole/2 {
				t.Fatalf("a copy whose node stopped at its first write: %v, %d of %d bytes written; want it stopped at its next read", err, w.n, whole)
			}
		})
	}
}

// stopAtWrite counts what is written to it, and calls stop at each write.
type stopAtWrite struct {
	stop func()
	n    int64
}

func (w *stopAtWrite) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	w.stop()
	return len(p), nil
}
