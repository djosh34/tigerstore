//go:build linux && !(sim || simio)

package wl

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// A members lookup canceled while it waits for a member's answer reports
// the cancel: the shutdown that ends its read is no peer's end, and it
// asks no other member. The member's loop is held, so it never answers.
func TestACanceledMembersLookupReportsTheCancel(t *testing.T) {
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, nil)
	_ = tc.clientOf(t, tc.endpoints[0])
	ptls, err := loadTLS(tc.certFile, tc.keyFile, tc.caFile, false)
	if err != nil {
		t.Fatal(err)
	}
	l := loopOf(tc.ids[0])
	if l == nil {
		t.Fatal("the member's loop was not observed")
	}
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	l.post(func() error {
		close(held)
		<-release
		return nil
	})
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the member's loop was not held")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tid := make(chan int, 1)
	got := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		tid <- unix.Gettid()
		_, _, err := RemoteMembers(ctx, nil, ptls, []string{strings.TrimPrefix(tc.peers[0], "https://")})
		got <- err
	}()
	waitForMembersSocketRead(t, <-tid)
	cancel()
	select {
	case err := <-got:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("a members lookup canceled during its read: %v; want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a canceled members lookup did not return")
	}
}
