package wl

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

// TestARemovedLeaderCountsTheNoticesResponder is #964's item 3: a
// removing leader dials its old voters' addresses, and replacements
// answer there. The removed notice names the member that sent it, and the
// leader's count of old voters must take that name, not the member it
// dialed: two replacements make no old quorum. No test went through the
// connection's reader.
func TestARemovedLeaderCountsTheNoticesResponder(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.rn, n.lead = newTestRawNode(t), n.id
	// Four old voters: the leader needs two other voters' notices.
	n.members = append(n.members, member{id: 4})
	if err := n.storageApply(removalApply(t, n.id)); err != nil {
		t.Fatal(err)
	}
	notice := func(dialed, from uint64) {
		b := binary.LittleEndian.AppendUint64(nil, removedNotice)
		b = binary.LittleEndian.AppendUint64(b, from)
		n.noticeIn(&peerOut{sock: sock{pt: b, pw: len(b)}, peer: dialed})
	}
	notice(2, 98) // a replacement at old voter 2's address
	notice(3, 99) // and one at old voter 3's
	if n.selfRemoval.ready {
		t.Fatal("two replacements, dialed at old voters' addresses, made an old quorum")
	}
	notice(4, 4)
	notice(2, 2)
	if !n.selfRemoval.ready {
		t.Fatal("three of four old voters did not confirm the removal")
	}
}

// TestAHeldApplyKeepsItsOrder is #964's item 2: while applies are held
// (testHoldApply), the hook cleared after ready() looked at the held ones
// let the next apply run ahead of them. It must queue behind them.
func TestAHeldApplyKeepsItsOrder(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.rn = newTestRawNode(t)
	first := &pb.Message{}
	n.heldApplies = []heldApply{holdApply(first, 0)}
	next := &pb.Message{}
	if err := n.storageApply(next); err != nil {
		t.Fatal(err)
	}
	if len(n.heldApplies) != 2 || n.heldApplies[1].m != next {
		t.Fatalf("an apply with one held before it, and no hold set, ran ahead of it: %d held", len(n.heldApplies))
	}
}

// TestAForwardedTokenIsNotWaitedForWithAuthOff is #964's item 1: with auth
// off a token means nothing, but a leader whose applies lagged waited for
// the entry a forwarded token named, and the promotion timed out after
// requestTimeout. It must go on to the promotion's own check at once,
// which waits applyTimeout for the leader's applies, as etcd's does. The
// leader's applies are held (testHoldApply) while the token names an
// entry it has and has not applied.
func TestAForwardedTokenIsNotWaitedForWithAuthOff(t *testing.T) {
	loopOf := watchLoops(t)
	tc := newTestCluster(t)
	c := tc.client(t)
	id, li, f := idleLearner(t, tc, c)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	lead := tc.ids[li]
	hold := func(n *node) bool { return n.id == lead }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })
	// The follower answers this put once it applied it; the leader holds
	// it unapplied.
	if _, err := tc.rawClient(t, tc.endpoints[f]).Put(ctx, "/unapplied", "v"); err != nil {
		t.Fatal(err)
	}
	var last uint64
	if !onLoop(loopOf(lead), func() { last = loopOf(lead).n.storage.lastIndex() }) {
		t.Fatal("the leader's loop did not answer")
	}
	time.AfterFunc(15*time.Second, func() { testHoldApply.Store(nil) })
	conn, err := grpc.NewClient(tc.endpoints[f], grpc.WithTransportCredentials(credentials.NewTLS(tc.clientTLS())))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	start := time.Now()
	_, err = etcdserverpb.NewClusterClient(conn).MemberPromote(
		metadata.AppendToOutgoingContext(ctx, "token", fmt.Sprintf("unused.%d", last)), &etcdserverpb.MemberPromoteRequest{ID: id})
	if !errors.Is(rpctypes.Error(err), rpctypes.ErrTimeoutWaitAppliedIndex) || time.Since(start) > 3*time.Second {
		t.Fatalf("a promotion with a token, auth off, forwarded to a leader that had not applied the entry it names: %v after %v; want the leader's %v after its %v", err, time.Since(start), rpctypes.ErrTimeoutWaitAppliedIndex, applyTimeout)
	}
}
