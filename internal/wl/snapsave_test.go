package wl

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// A client's snapshot holds every key as of when it asked, ends with its
// SHA-256 as etcd's does, and a new cluster restored from it serves them.
// The client has one node, which answers a put once it applied it: as
// etcd's, a node's snapshot is of what it applied, and one taken from a
// node that lagged missed the last put (#689's CI loop for #733).
func TestASnapshotRestoresIntoANewCluster(t *testing.T) {
	smallCheckpoints(t)
	tc := newTestCluster(t)
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for i := range 300 {
		if _, err := c.Put(ctx, fmt.Sprintf("/snap/%03d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	last, err := c.Put(ctx, "/snap/last", "after the others")
	if err != nil {
		t.Fatal(err)
	}
	rc, err := c.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if len(b)%512 != sha256.Size {
		t.Fatalf("a snapshot of %d bytes: not padded to 512 before its digest", len(b))
	}
	if sum := sha256.Sum256(b[:len(b)-sha256.Size]); string(sum[:]) != string(b[len(b)-sha256.Size:]) {
		t.Fatal("the snapshot's digest does not match")
	}
	path := filepath.Join(t.TempDir(), "snap.db")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}

	restored := newTestClusterWith(t, func(nc *testCluster) {
		for i := range 3 {
			if _, _, rev, err := Restore(path, nc.dataDir(i), nc.members, false); err != nil || rev < last.Header.Revision {
				t.Fatalf("restore: revision %d, want at least %d: %v", rev, last.Header.Revision, err)
			}
		}
	})
	rcl := restored.client(t)
	got, err := rcl.Get(ctx, "/snap/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Kvs) != 301 {
		t.Fatalf("the restored cluster has %d keys, want 301", len(got.Kvs))
	}
	r := waitMembers(t, rcl, 3)
	for i, m := range r.Members {
		if m.PeerURLs[0] != restored.peers[i] {
			t.Fatalf("the restored cluster's members are %v", r.Members)
		}
	}
	// A corrupt file is refused.
	b[100] ^= 1
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := Restore(path, t.TempDir(), restored.members, false); err == nil {
		t.Fatal("a corrupt snapshot restored")
	}
}

// An explicit snapshot must finish even if the store has not advanced
// past its newest checkpoint and the ring needs no cut (#859's review).
func TestAQuietNodeAnswersConsecutiveSnapshots(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := c.Put(ctx, "/quiet", "value"); err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		rc, err := c.Snapshot(ctx)
		if err == nil {
			_, err = io.Copy(io.Discard, rc)
			_ = rc.Close()
		}
		cancel()
		if err != nil {
			t.Fatalf("snapshot %d without another write: %v", i+1, err)
		}
	}
}

// A restore never goes into a data dir that holds files, as etcdutl's
// and main's: the old log there would go on after the new checkpoint,
// and the restored node's store would part from its cluster's.
func TestARestoreRefusesADataDirThatHoldsFiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "wal", "0000000000000000.seg"), []byte("an old log"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := Restore(filepath.Join(t.TempDir(), "snap.db"), dir, nil, false); !errors.Is(err, ErrDataDirNotEmpty) {
		t.Fatalf("a restore into a data dir with a log gave %v, want ErrDataDirNotEmpty", err)
	}
}

// A restored cluster's members are of its bootstrap conf state: each node
// of it starts as a first member, its budget checked for the bootstrap's
// members (Config.check), as after raft.Bootstrap. Written to the
// checkpoint unmarked, they held one another to the share alone until
// every budget was announced, as a cold start did before #1039's bench
// ruling, after a snapshot's restore and after the offline upgrade from
// v0.1.0, which restores too (#1039's Opus check of the floor).
func TestARestoredClustersMembersAreOfItsBootstrap(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	rc, err := c.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "snap.db")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	nodes := []*atomic.Pointer[node]{{}, {}, {}}
	testLoops = func(id uint64, l *loop) {
		for i := range nodes {
			if nodes[i].Load() == nil && nodes[i].CompareAndSwap(nil, l.n) {
				return
			}
		}
	}
	t.Cleanup(func() { testLoops = nil })
	restored := newTestClusterWith(t, func(nc *testCluster) {
		for i := range 3 {
			if _, _, _, err := Restore(path, nc.dataDir(i), nc.members, false); err != nil {
				t.Fatal(err)
			}
		}
	})
	waitMembers(t, restored.client(t), 3)
	restored.stop(t)
	for _, p := range nodes {
		n := p.Load()
		if n == nil {
			t.Fatal("a restored node never started its loop")
		}
		for _, m := range n.members {
			if !m.seed {
				t.Fatalf("restored node %d holds member %d unmarked as of the bootstrap conf state", n.id, m.id)
			}
		}
	}
}
