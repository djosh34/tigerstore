package wl

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// A copy of a checkpoint for a follower stops at its next read once its
// node stops, and writes nothing more: one that names its values in the
// node's files, and one that holds them inline, as a copy made for a
// follower does, which no read of the log stops (#941).
func TestACheckpointCopyStopsWithItsNode(t *testing.T) {
	n, l := ckptNode(t)
	for i := range 100 {
		putValue(t, n.st, l, fmt.Sprintf("/k%03d", i), "v")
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
	for _, c := range []struct {
		name string
		src  file
	}{{"values named", named}, {"values inline", inline}} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			var sent bytes.Buffer
			err := selfContained(ctx, c.src, l, &sent)
			if !errors.Is(err, context.Canceled) || sent.Len() > 0 {
				t.Fatalf("a copy after its node stopped: %v, %d bytes written; want it stopped at once", err, sent.Len())
			}
		})
	}
}
