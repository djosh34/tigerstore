package wl

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

// TestAPeerConnectionMeantForAnotherMemberIsRefused is #939's item 2: a
// member may sit at an address another had, and a node that lags still
// dials the other there. A node took such a connection as its own, and
// with it what Raft sent the other member. It must close a hello meant
// for another member, and keep one meant for it.
func TestAPeerConnectionMeantForAnotherMemberIsRefused(t *testing.T) {
	tc := newTestCluster(t)
	tc.client(t)
	for _, c := range []struct {
		what    string
		to      uint64
		refused bool
	}{{"meant for it", tc.ids[0], false}, {"meant for another member", 99, true}} {
		_, err := tc.peerSays(t, 0, PeerHello(tc.ids[1], c.to, 0x7769726531), 1)
		switch {
		case c.refused && !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET):
			t.Errorf("a peer connection %s: read %v; want it closed", c.what, err)
		case !c.refused && !errors.Is(err, os.ErrDeadlineExceeded):
			t.Errorf("a peer connection %s: read %v; want it kept open", c.what, err)
		}
	}
}

// TestARemovedMemberHearsSoFromAReplacement is #957's review: node 1 was
// removed while it was down, and both its peers were replaced at their
// addresses, so every hello it sends names a member that is not there.
// The replacement closed it for its target before telling it it was
// removed, and node 1 dialed for good. etcd checks the removal first. The
// notice names the member that sent it, not the one node 1 dialed, so
// that its count of the old voters' notices skips a replacement.
func TestARemovedMemberHearsSoFromAReplacement(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.clientOf(t, tc.endpoints[1:]...)
	tc.stopNode(t, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := c.MemberRemove(ctx, tc.ids[0]); err != nil {
		t.Fatal(err)
	}
	for {
		got, err := tc.peerSays(t, 1, PeerHello(tc.ids[0], 99, 0x7769726531), 16)
		if err == nil {
			if binary.LittleEndian.Uint64(got) != removedNotice || binary.LittleEndian.Uint64(got[8:]) != tc.ids[1] {
				t.Fatalf("the removed member heard %x; want the removal notice from member %x", got, tc.ids[1])
			}
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("the removed member never heard it was removed: %v", err)
		}
		// Node 2 applies the removal after it answers.
		time.Sleep(50 * time.Millisecond)
	}
}

// peerSays dials node i's peer port, says hello, and reads n bytes of
// what it answers within a second.
func (tc *testCluster) peerSays(t *testing.T, i int, hello []byte, n int) ([]byte, error) {
	t.Helper()
	cfg, err := loadTLS(tc.certFile, tc.keyFile, tc.caFile, false)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := tls.Dial("tcp", strings.TrimPrefix(tc.peers[i], "https://"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write(hello); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, n)
	_, err = io.ReadFull(conn, got)
	return got, err
}

// TestAForwardedTokenWaitsForTheLeadersApply is #939's item 3: a follower
// forwards a promotion with a simple token it has applied, to a leader
// elected since that has the token's entry in its log but has not applied
// it. The leader's own client retries a refused token for about 2.5 s,
// within the call's 7 s bound; a longer lag refused the valid token. Node
// held's applies are held (testHoldApply) from before the token is made
// until 5 s after the promotion is sent, through a client that does not
// retry, so the first answer is the one checked.
func TestAForwardedTokenWaitsForTheLeadersApply(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.client(t)
	id, li, f := idleLearner(t, tc, c)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	enableAuth(t, ctx, c)
	held := tc.ids[slices.IndexFunc([]int{0, 1, 2}, func(i int) bool { return i != li && i != f })]
	hold := func(n *node) bool { return n.id == held }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })

	root := tc.certClient(t, tc.endpoints[li], "nobody", "root", "rootpw")
	auth, err := tc.certClient(t, tc.endpoints[f], "nobody", "", "").Authenticate(ctx, "root", "rootpw")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.MoveLeader(ctx, held); err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(tc.endpoints[f], grpc.WithTransportCredentials(credentials.NewTLS(tc.clientTLS())))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	time.AfterFunc(5*time.Second, func() { testHoldApply.Store(nil) })
	start := time.Now()
	_, err = etcdserverpb.NewClusterClient(conn).MemberPromote(
		metadata.AppendToOutgoingContext(ctx, "token", auth.Token), &etcdserverpb.MemberPromoteRequest{ID: id})
	if !errors.Is(rpctypes.Error(err), rpctypes.ErrMemberLearnerNotReady) {
		t.Fatalf("a promotion with a valid token, forwarded to a leader that had not applied it: %v after %v; want the leader's %v", err, time.Since(start), rpctypes.ErrMemberLearnerNotReady)
	}
}
