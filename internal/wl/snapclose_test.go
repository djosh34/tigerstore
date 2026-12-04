package wl

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

// A node that stops while it sends a client its snapshot closes the
// snapshot's copy: its loop's stop closes the copies still being sent,
// held here by a client that reads only the first byte (#943).
func TestAStopClosesASnapshotBeingSent(t *testing.T) {
	loopOf := watchLoops(t)
	tc := newTestCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for i := range 32 {
		if _, err := c.Put(ctx, fmt.Sprintf("/big/%02d", i), strings.Repeat("v", 128<<10)); err != nil {
			t.Fatal(err)
		}
	}
	// A fixed window, which only reading opens again, so the stream
	// holds: the node sends the snapshot of 4 MiB in chunks of 1 MiB
	// (clientSnapChunk), and the client takes in one and a half.
	sc, err := clientv3.New(clientv3.Config{
		Endpoints: tc.endpoints[:1], DialTimeout: 5 * time.Second, TLS: tc.clientTLS(),
		DialOptions: []grpc.DialOption{grpc.WithInitialWindowSize(3 << 19), grpc.WithInitialConnWindowSize(3 << 19)},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sc.Close() }()
	rc, err := sc.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	// Its first byte: the loop took the copy and sends it.
	if _, err := rc.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(tc.dataDir(0), "ckpt")
	if len(openFilesIn(t, dir)) == 0 {
		t.Fatal("no copy of the snapshot is open while it is sent")
	}
	// The copies the loop sends, held here: one the stop leaves open
	// must not be closed by its finalizer instead, once the loop drops it.
	l := loopOf(tc.ids[0])
	if l == nil {
		t.Fatal("node 1's loop was not observed")
	}
	var sent []file
	took := make(chan struct{})
	l.post(func() error {
		for _, cs := range l.n.clientSnaps {
			sent = append(sent, cs.f)
		}
		close(took)
		return nil
	})
	select {
	case <-took:
	case <-ctx.Done():
		t.Fatal("node 1's loop did not show its copies")
	}
	if len(sent) == 0 {
		t.Fatal("node 1's loop sends no copy of the snapshot")
	}
	tc.stopNode(t, 0)
	runtime.GC()
	if open := openFilesIn(t, dir); len(open) > 0 {
		t.Fatalf("the snapshot's copy is still open after node 1 stopped: %v", open)
	}
	runtime.KeepAlive(sent)
}
