//go:build difftest

package difftest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
)

// TestWatchGrouping checks, on etcd v3.7.2 and on tigerstore alike, how a
// caught-up watcher's events come in responses while several clients
// write at once: one response a revision, its header at that revision, and
// a stream's header revisions never going back, across its watches too,
// as etcd's notify sends one response for each write. Concurrent writes
// play out differently on each run, so nothing is recorded: the rule is
// checked as the responses come. A server that sends a batch of writes in
// one response, as tigerstore did (#822, #991), fails it.
func TestWatchGrouping(t *testing.T) {
	c := dial(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	prefix := fmt.Appendf(nil, "/diff/group/%d/", time.Now().UnixNano())
	end := prefixEnd(prefix)
	ws, err := c.watch.Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Two watches of the prefix on one stream.
	var ids []int64
	for range 2 {
		if err := ws.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: prefix, RangeEnd: end}}}); err != nil {
			t.Fatal(err)
		}
		r, err := ws.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if !r.Created {
			t.Fatalf("the watch was not created: %v", r)
		}
		ids = append(ids, r.WatchId)
	}
	const writers, puts = 8, 25
	var wg sync.WaitGroup
	putErrs := make(chan error, writers)
	for w := range writers {
		wg.Go(func() {
			for i := range puts {
				if _, err := c.kv.Put(ctx, &pb.PutRequest{Key: fmt.Appendf(prefix[:len(prefix):len(prefix)], "%d/%d", w, i), Value: []byte("v")}); err != nil {
					putErrs <- err
					return
				}
			}
		})
	}
	got := map[int64]int{}
	last, responses := int64(0), 0
	for got[ids[0]] < writers*puts || got[ids[1]] < writers*puts {
		r, err := ws.Recv()
		if err != nil {
			t.Fatalf("after %d responses, events %v: %v", responses, got, err)
		}
		if len(r.Events) == 0 {
			continue // a progress notification
		}
		responses++
		rev := r.Header.GetRevision()
		for _, ev := range r.Events {
			if ev.Kv.ModRevision != rev {
				t.Fatalf("response %d of watch %d holds an event at revision %d under header revision %d: not one response a revision", responses, r.WatchId, ev.Kv.ModRevision, rev)
			}
		}
		if rev < last {
			t.Fatalf("response %d of watch %d has header revision %d after one at %d on the same stream", responses, r.WatchId, rev, last)
		}
		last = rev
		got[r.WatchId] += len(r.Events)
	}
	wg.Wait()
	close(putErrs)
	for err := range putErrs {
		t.Fatal(err)
	}
	t.Logf("%d writes, %d responses to 2 watches", writers*puts, responses)
}
