package main

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/djosh34/tigerstore/internal/wl"
)

// -env's nodes start on their ring: it takes their request limit (#949).
// With the 2 MiB ring of #948 and etcd's default limit of 1.5 MiB, which
// the nodes had with no --max-request-bytes, wl refuses to start.
func TestEnvNodesRingTakesTheirRequestLimit(t *testing.T) {
	if err := wl.SetSegmentSize(envSegment); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wl.SetSegmentSize(64 << 20) }) // wl's default
	most := wl.RingRequestLimit(envRing)
	if envRequestLimit > most {
		t.Fatalf("-env's nodes take requests of %d bytes, and their ring of %d bytes takes a limit of %d at most", envRequestLimit, envRing, most)
	}
	if 1572864 <= most {
		t.Fatalf("the ring takes etcd's default limit: the test shows nothing (most %d)", most)
	}
	i := slices.Index(nodeArgs, "--max-request-bytes")
	if i < 0 || i+1 >= len(nodeArgs) || nodeArgs[i+1] != strconv.Itoa(envRequestLimit) {
		t.Fatalf("the nodes' arguments set no --max-request-bytes of %d: %v", envRequestLimit, nodeArgs)
	}
}

// A MemberRemove that ran out of time while the cluster had no leader
// applied once one was elected, and the next try failed the run on
// "member not found" (CI run 38963063634). clientv3 hands the timeout
// back as the plain context error, so it must count as ambiguous.
func TestMayHaveApplied(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	timedOut := clientv3.ContextError(ctx, status.Error(codes.Canceled, "context canceled"))
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"client timeout", context.DeadlineExceeded, true},
		{"canceled through clientv3", timedOut, true},
		{"no leader", rpctypes.ErrNoLeader, true},
		{"unavailable", status.Error(codes.Unavailable, "connection refused"), true},
		{"member not found", rpctypes.ErrMemberNotFound, false},
		{"peer URL exists", rpctypes.ErrPeerURLExist, false},
	} {
		if got := mayHaveApplied(tc.err); got != tc.want {
			t.Errorf("%s: mayHaveApplied(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
}

// TestMergedKeepsACutWlLog is #948: the log the checkers read of a node
// whose ring cut segments 0 to 2 holds the node's own segments, its ring
// meta and its checkpoints, and the archived copies of the segments below
// its oldest, never a spare, nor an archived copy of a segment it still
// holds.
func TestMergedKeepsACutWlLog(t *testing.T) {
	dir := t.TempDir()
	write := func(path, body string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	own := filepath.Join(dir, "data", "node1")
	arch := logArchive(dir, 0)
	for name, body := range map[string]string{
		"wal/0000000000000003.seg": "own 3", "wal/0000000000000004.seg": "own 4", "wal/0000000000000007.spare": "spare", "wal/RING": "ring",
		"ckpt/CURRENT": "pointer", "ckpt/0000000000000100.ckpt": "checkpoint",
	} {
		write(filepath.Join(own, name), body)
	}
	for name, body := range map[string]string{
		"0000000000000000.seg": "arch 0", "0000000000000001.seg": "arch 1", "0000000000000002.seg": "arch 2",
		"0000000000000003.seg": "arch 3", "0000000000000005.seg": "arch 5", "0000000000000001.spare": "spare",
	} {
		write(filepath.Join(arch, name), body)
	}
	m, archived, err := merged(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	if archived != 3 {
		t.Fatalf("merged counted %d segments from the archive, want the 3 below the node's oldest", archived)
	}
	want := map[string]string{
		"wal/0000000000000000.seg": "arch 0", "wal/0000000000000001.seg": "arch 1", "wal/0000000000000002.seg": "arch 2",
		"wal/0000000000000003.seg": "own 3", "wal/0000000000000004.seg": "own 4", "wal/RING": "ring",
		"ckpt/CURRENT": "pointer", "ckpt/0000000000000100.ckpt": "checkpoint",
	}
	got := map[string]string{}
	if err := filepath.WalkDir(m, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		rel, _ := filepath.Rel(m, path)
		got[rel] = string(b)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(got, want) {
		t.Fatalf("the merged log holds %v, want %v", got, want)
	}
}
