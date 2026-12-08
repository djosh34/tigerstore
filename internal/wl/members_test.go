package wl

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/authpb"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type etcdMember = etcdserverpb.Member

// waitMembers waits until the member list through c holds want members,
// each with a name and client URLs.
func waitMembers(t *testing.T, c *clientv3.Client, want int) *clientv3.MemberListResponse {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		r, err := c.MemberList(ctx)
		cancel()
		if err == nil && len(r.Members) == want && !slices.ContainsFunc(r.Members, func(m *etcdMember) bool { return m.Name == "" || len(m.ClientURLs) == 0 }) {
			return r
		}
		if time.Now().After(deadline) {
			t.Fatalf("the member list is %v (%v), want %d members with names and client URLs", r, err, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// The members change through Raft: each node publishes its client URLs;
// a learner is added, joins the running cluster, catches up and is
// promoted; a member is updated and removed, with etcd's errors where a
// change is refused; and the list comes back after a restart.
func TestMembersChangeThroughRaft(t *testing.T) {
	smallCheckpoints(t)
	tc := newTestCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	r := waitMembers(t, c, 3)
	for i, m := range r.Members {
		if m.ID != uint64(i+1) || m.ClientURLs[0] != "https://"+tc.endpoints[i] || m.PeerURLs[0] != tc.peers[i] || m.IsLearner {
			t.Fatalf("member %d is %v", i, m)
		}
	}
	for i := range 200 {
		if _, err := c.Put(ctx, "/before-join", string(rune('a'+i%26))); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := c.MemberAdd(ctx, []string{tc.peers[0]}); !errors.Is(err, rpctypes.ErrPeerURLExist) {
		t.Fatalf("a used peer URL added: %v", err)
	}
	if _, err := c.MemberRemove(ctx, 99); !errors.Is(err, rpctypes.ErrMemberNotFound) {
		t.Fatalf("an unknown member removed: %v", err)
	}
	if _, err := c.MemberPromote(ctx, 1); err == nil {
		t.Fatal("a voter promoted")
	}

	// A learner joins: it is added, started with the list, and catches up.
	// It is added through the leader, and a follower's list, which is
	// linearizable, has it at once.
	leader := tc.rawClient(t, tc.leaderEndpoint(t, c))
	follower := tc.rawClient(t, tc.followerEndpoint(t, c))
	i := tc.addPorts(t, 0, true)
	added, err := leader.MemberAddAsLearner(ctx, []string{tc.peers[i]})
	if err != nil {
		t.Fatal(err)
	}
	if !added.Member.IsLearner || len(added.Members) != 4 {
		t.Fatalf("MemberAdd answered %v", added)
	}
	if fl, err := follower.MemberList(ctx); err != nil || len(fl.Members) != 4 {
		t.Fatalf("a follower's list right after the add: %v, %v", fl, err)
	}
	if _, err := c.MemberAddAsLearner(ctx, []string{"https://127.0.0.1:1"}); !errors.Is(err, rpctypes.ErrTooManyLearners) {
		t.Fatalf("a second learner added: %v", err)
	}
	// It learns the members and the cluster from a member, as
	// cmd/tigerstore does for a node that joins.
	ptls, err := loadTLS(tc.certFile, tc.keyFile, tc.caFile, false)
	if err != nil {
		t.Fatal(err)
	}
	ms, cluster, err := RemoteMembers(ctx, nil, ptls, []string{"127.0.0.1:1", strings.TrimPrefix(tc.peers[1], "https://")})
	if err != nil || cluster != 0x7769726531 || len(ms) != 4 {
		t.Fatalf("RemoteMembers: %v, cluster %x, %v", ms, cluster, err)
	}
	tc.members = ms
	tc.ids[i] = added.Member.ID
	tc.startNode(t, i)
	lc := tc.rawClient(t, tc.endpoints[i])
	want, err := c.Get(ctx, "/before-join")
	if err != nil {
		t.Fatal(err)
	}
	for {
		got, err := lc.Get(ctx, "/before-join", clientv3.WithSerializable())
		if err == nil && len(got.Kvs) == 1 && got.Kvs[0].ModRevision == want.Kvs[0].ModRevision {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("the learner never caught up: %v %v", got, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := lc.Put(ctx, "/on-learner", "x"); rpctypes.ErrorDesc(err) != "etcdserver: rpc not supported for learner" {
		t.Fatalf("a learner took a write: %v", err)
	}

	// A follower forwards the promotion to the leader, as etcd's does;
	// then the learner is a voter like the others. The leader may not
	// have stepped the learner's last acknowledgement yet, as the learner
	// serves its read once it applies: it answers etcd's "not in sync".
	// clientv3 does not retry that; etcd's callers do, as below (#972).
	for {
		_, err := follower.MemberPromote(ctx, added.Member.ID)
		if err == nil {
			break
		}
		if ctx.Err() != nil || !errors.Is(err, rpctypes.ErrMemberLearnerNotReady) {
			t.Fatalf("the learner was not promoted: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	r = waitMembers(t, c, 4)
	if slices.ContainsFunc(r.Members, func(m *etcdMember) bool { return m.IsLearner }) {
		t.Fatalf("after the promotion the members are %v", r.Members)
	}
	if _, err := c.MemberUpdate(ctx, added.Member.ID, []string{tc.peers[i]}); err != nil {
		t.Fatal(err)
	}

	// Removed, it stops; the others go on without it.
	if _, err := c.MemberRemove(ctx, added.Member.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-tc.stopped[i]:
		if !errors.Is(err, ErrRemoved) {
			t.Fatalf("the removed node stopped with %v", err)
		}
		tc.cancels[i]()
		tc.cancels[i] = nil
	case <-ctx.Done():
		t.Fatal("the removed node did not stop")
	}
	if _, err := c.MemberAdd(ctx, []string{tc.peers[i]}); err != nil {
		t.Fatalf("its peer URL is free again: %v", err)
	}
	r = waitMembersAtLeast(t, c, 4)
	// The member just added never started: remove it again.
	for _, m := range r.Members {
		if m.Name == "" {
			if _, err := c.MemberRemove(ctx, m.ID); err != nil {
				t.Fatal(err)
			}
		}
	}

	// The list comes back after a restart, from checkpoints and the log.
	for k := range 3 {
		tc.stopNode(t, k)
	}
	for k := range 3 {
		tc.startNode(t, k)
	}
	c = tc.client(t)
	r = waitMembers(t, c, 3)
	for k, m := range r.Members {
		if m.ID != uint64(k+1) {
			t.Fatalf("after the restart the members are %v", r.Members)
		}
	}
}

// waitMembersAtLeast waits until the member list holds want members.
func waitMembersAtLeast(t *testing.T, c *clientv3.Client, want int) *clientv3.MemberListResponse {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		r, err := c.MemberList(context.Background())
		if err == nil && len(r.Members) >= want {
			return r
		}
		if time.Now().After(deadline) {
			t.Fatalf("the member list is %v (%v), want %d members", r, err, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// leaderEndpoint is the client endpoint of the cluster's leader.
func (tc *testCluster) leaderEndpoint(t *testing.T, c *clientv3.Client) string {
	t.Helper()
	for _, ep := range tc.endpoints[:3] {
		s, err := c.Status(context.Background(), ep)
		if err == nil && s.Leader == s.Header.MemberId {
			return ep
		}
	}
	t.Fatal("no leader")
	return ""
}

// followerEndpoint is the endpoint of a node of the first three that does
// not lead.
func (tc *testCluster) followerEndpoint(t *testing.T, c *clientv3.Client) string {
	t.Helper()
	for _, ep := range tc.endpoints[:3] {
		s, err := c.Status(context.Background(), ep)
		if err == nil && s.Leader != 0 && s.Leader != s.Header.MemberId {
			return ep
		}
	}
	t.Fatal("no follower")
	return ""
}

// As etcd's, a leader that stops hands its leadership to a peer first:
// once it has stopped, a peer leads, without an election timeout.
func TestALeaderThatStopsHandsItsLeadershipOver(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	st, err := c.Status(ctx, tc.endpoints[0])
	if err != nil {
		t.Fatal(err)
	}
	lead := slices.Index(tc.ids, st.Leader)
	if lead < 0 {
		t.Fatalf("leader %x is no node of the cluster", st.Leader)
	}
	tc.stopNode(t, lead)
	peer := (lead + 1) % 3
	st, err = tc.rawClient(t, tc.endpoints[peer]).Status(ctx, tc.endpoints[peer])
	if err != nil {
		t.Fatal(err)
	}
	if st.Leader == 0 || st.Leader == tc.ids[lead] {
		t.Fatalf("once node %d, the leader, stopped, node %d names leader %x", lead+1, peer+1, st.Leader)
	}
}

// A follower answers a membership change once it applied it, which may be
// before the leader has. The client's next change, through the follower,
// is then proposed while the leader's Raft still holds the first as not
// applied: Raft dropped it, and the client waited for requestTimeout
// (#705, difftest's Boundaries). The leader now holds such a change back
// until its Raft takes it. Each round is answered at once, through a
// follower and through the leader.
func TestMembershipChangesInARowAreNeverDropped(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.client(t)
	waitMembers(t, c, 3)
	for _, ep := range []string{tc.followerEndpoint(t, c), tc.leaderEndpoint(t, c)} {
		cl := tc.rawClient(t, ep)
		for i := range 150 {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			added, err := cl.MemberAddAsLearner(ctx, []string{"https://127.0.0.1:3", "https://127.0.0.2:1"})
			if err != nil {
				cancel()
				t.Fatalf("%s, round %d: add a learner: %v", ep, i, err)
			}
			if _, err := cl.MemberAddAsLearner(ctx, []string{"https://127.0.0.1:4"}); !errors.Is(err, rpctypes.ErrTooManyLearners) {
				cancel()
				t.Fatalf("%s, round %d: add a second learner: %v", ep, i, err)
			}
			if _, err := cl.MemberAddAsLearner(ctx, []string{"https://127.0.0.2:1"}); !errors.Is(err, rpctypes.ErrPeerURLExist) {
				cancel()
				t.Fatalf("%s, round %d: add a learner with a taken peer URL: %v", ep, i, err)
			}
			if _, err := cl.MemberRemove(ctx, added.Member.ID); err != nil {
				cancel()
				t.Fatalf("%s, round %d: remove the learner: %v", ep, i, err)
			}
			cancel()
		}
	}
}

// A node that restarts behind a member added while it was down knows
// only the members before it. It must still take that member's
// connection and answer it, at the address the member's hello names: here
// the new member leads, and the node catches up from it alone. Before,
// it refused the connection and could not answer, and stayed behind for
// as long as the new member led (TestMembershipFaults seed 958846293,
// where its vote was one the new member needed).
func TestANodeBehindAMemberItDoesNotKnowCatchesUpFromIt(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	waitMembers(t, c, 3)
	before := slices.Clone(tc.members)
	tc.stopNode(t, 2)
	c = tc.clientOf(t, tc.endpoints[:2]...)

	// A fourth member joins as a learner, catches up and is promoted:
	// the three started voters are a quorum of the four.
	i := tc.addPorts(t, 0, true)
	added, err := c.MemberAddAsLearner(ctx, []string{tc.peers[i]})
	if err != nil {
		t.Fatal(err)
	}
	ptls, err := loadTLS(tc.certFile, tc.keyFile, tc.caFile, false)
	if err != nil {
		t.Fatal(err)
	}
	ms, _, err := RemoteMembers(ctx, nil, ptls, []string{strings.TrimPrefix(tc.peers[0], "https://")})
	if err != nil {
		t.Fatal(err)
	}
	tc.members = ms
	tc.ids[i] = added.Member.ID
	tc.startNode(t, i)
	for {
		_, err := c.MemberPromote(ctx, added.Member.ID)
		if err == nil {
			break
		}
		if ctx.Err() != nil || !errors.Is(err, rpctypes.ErrMemberLearnerNotReady) {
			t.Fatalf("the learner was not promoted: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	leader := tc.rawClient(t, tc.leaderEndpoint(t, c))
	if _, err := leader.MoveLeader(ctx, added.Member.ID); err != nil {
		t.Fatal(err)
	}
	p, err := c.Put(ctx, "/after", "x")
	if err != nil {
		t.Fatal(err)
	}

	// The third node starts with the list it had.
	tc.members = before
	tc.startNode(t, 2)
	tc.members = ms
	third := tc.rawClient(t, tc.endpoints[2])
	for {
		got, err := third.Get(ctx, "/after", clientv3.WithSerializable())
		if err == nil && len(got.Kvs) == 1 && got.Kvs[0].ModRevision == p.Header.Revision {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("the third node never caught up from the new leader: %v %v", got, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if s, err := leader.Status(ctx, tc.endpoints[i]); err != nil || s.Leader != added.Member.ID {
		t.Fatalf("the new member no longer leads: %v %v", s, err)
	}
}

// The member list a node answers to one that asks for it, which any
// holder of a peer certificate may do, holds the members and no auth
// store: its users and password hashes went with it (#689's area-2
// review).
func TestTheMemberListAnswerHoldsNoAuthStore(t *testing.T) {
	n, _ := testNode(t)
	n.clusterID = 7
	n.members = []member{{id: 1, name: "n1", peerURLs: []string{"https://a:2380"}}}
	n.auth = newAuthStore()
	n.auth.enabled = true
	n.auth.users["root"] = &authpb.User{Name: []byte("root"), Password: []byte("$2a$10$hash")}
	b := n.membersAnswer()
	if got := binary.LittleEndian.Uint64(b); got != 7 {
		t.Fatalf("cluster %d, want 7", got)
	}
	cm, err := (&ckptReader{r: bufio.NewReader(bytes.NewReader(b[8:]))}).readMembers()
	if err != nil {
		t.Fatal(err)
	}
	if len(cm.members) != 1 || cm.members[0].name != "n1" {
		t.Fatalf("members %+v, want n1", cm.members)
	}
	if len(cm.auth.users) != 0 || cm.auth.enabled {
		t.Fatalf("the answer holds an auth store: %d users, enabled %v", len(cm.auth.users), cm.auth.enabled)
	}
	if n.auth == nil || len(n.auth.users) != 1 {
		t.Fatal("answering lost the node's own auth store")
	}
}

// TestTheStrictRemoveCheckCountsAsEtcds checks readyToRemove against
// etcd's mayRemoveMember. The voters started, those with a name, besides
// the one removed must make a quorum of those left
// (IsReadyToRemoveVotingMember); a member this node has not applied yet
// leaves every voter it knows (#974's review). Connectivity is checked
// apart, and not for a member the node does not reach (#1069).
func TestTheStrictRemoveCheckCountsAsEtcds(t *testing.T) {
	n := gateNode(t)
	n.members = append(n.members, member{id: 4})
	n.members[0].name, n.members[1].name = "node1", "node2"
	n.peersOut = map[uint64]*peerOut{2: {}}
	// Of 4 voters 2 are named: a known voter's removal leaves 3, a quorum
	// of 2; an unknown member's leaves 4, a quorum of 3.
	if err := n.readyToRemove(3); err != nil {
		t.Errorf("removing voter 3 with voters 1 and 2 started: %v", err)
	}
	if err := n.readyToRemove(99); !errors.Is(err, errNotEnoughStarted) {
		t.Errorf("removing member 99, which the node has not applied, with 2 of 4 voters started: %v, want %v", err, errNotEnoughStarted)
	}
	// #1069: every voter named, a link to voter 2 alone. An unknown
	// member's removal is proposed, as is that of voter 3, which the node
	// does not reach; before, both were "not enough started". Removing
	// voter 2, the one it reaches, would leave it alone of 4: unhealthy.
	n.members[2].name, n.members[3].name = "node3", "node4"
	for _, id := range []uint64{99, 3} {
		if err := n.readyToRemove(id); err != nil {
			t.Errorf("removing member %d with 4 voters named and a link to one: %v, want it proposed", id, err)
		}
	}
	if err := n.readyToRemove(2); !errors.Is(err, errUnhealthy) {
		t.Errorf("removing voter 2, the only one the node reaches: %v, want %v", err, errUnhealthy)
	}
	// An add, as etcd's mayAddMember: the node reaches 2 of 4 voters,
	// no quorum of the 5 there would be with the new member out of reach.
	if err := n.connectedForAdd(); !errors.Is(err, errUnhealthy) {
		t.Errorf("an add with a link to 1 of 3 other voters: %v, want %v", err, errUnhealthy)
	}
	// Five voters, one down: the 4 the node reaches make a quorum of 6,
	// and etcd takes the add (#1069's review).
	n.members = append(n.members, member{id: 5, name: "node5"})
	n.peersOut = map[uint64]*peerOut{2: {}, 3: {}, 4: {}}
	if err := cmp.Or(n.readyToAddVoter(), n.connectedForAdd()); err != nil {
		t.Errorf("an add with 5 voters named, 4 of them reached: %v, want it proposed", err)
	}
	n.peersOut = map[uint64]*peerOut{2: {}, 3: {}}
	if err := n.connectedForAdd(); !errors.Is(err, errUnhealthy) {
		t.Errorf("an add with 5 voters, 3 of them reached, no quorum of 6: %v, want %v", err, errUnhealthy)
	}
	n.members, n.peersOut = n.members[:1], nil
	if err := n.connectedForAdd(); err != nil {
		t.Errorf("an add in a cluster of one voter: %v", err)
	}
}

// TestARemoveThroughANodeBehindTheAdd is #972 on a cluster: a learner is
// added through the leader, whose linearizable list shows it, and removed
// through a follower that has not applied the add yet. As etcd's, the
// follower proposes the removal, which applies after the add; it answered
// "member not found" before.
func TestARemoveThroughANodeBehindTheAdd(t *testing.T) {
	changeThroughANodeBehindTheAdd(t, "removing", func(ctx context.Context, c *clientv3.Client, id uint64) error {
		_, err := c.MemberRemove(ctx, id)
		return err
	}, func(list []*etcdMember, id uint64) bool {
		return !slices.ContainsFunc(list, func(m *etcdMember) bool { return m.ID == id })
	})
}

// TestAnUpdateThroughANodeBehindTheAdd is TestARemoveThroughANodeBehindTheAdd
// with an update of the learner's peer URLs, which etcd also checks as it
// applies (#974's review).
func TestAnUpdateThroughANodeBehindTheAdd(t *testing.T) {
	const url = "https://127.0.0.1:2"
	changeThroughANodeBehindTheAdd(t, "updating", func(ctx context.Context, c *clientv3.Client, id uint64) error {
		_, err := c.MemberUpdate(ctx, id, []string{url})
		return err
	}, func(list []*etcdMember, id uint64) bool {
		return slices.ContainsFunc(list, func(m *etcdMember) bool { return m.ID == id && slices.Equal(m.PeerURLs, []string{url}) })
	})
}

// changeThroughANodeBehindTheAdd adds a learner through the leader, whose
// linearizable list shows it, and makes change of it through a follower
// whose applies are held (testHoldApply), as a node's apply of a change of
// members waits for its commit to be durable (#823). The follower must
// propose the change rather than refuse it: the hold is let go only once
// the leader's list shows the change applied (applied), and the follower
// answers when it applies the change after the add (#974's review).
func changeThroughANodeBehindTheAdd(t *testing.T, what string, change func(context.Context, *clientv3.Client, uint64) error, applied func([]*etcdMember, uint64) bool) {
	t.Helper()
	tc := newTestCluster(t)
	c := tc.client(t)
	waitMembers(t, c, 3)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	a := slices.Index(tc.endpoints[:3], tc.leaderEndpoint(t, c))
	b := (a + 1) % 3
	held := tc.ids[b]
	hold := func(n *node) bool { return n.id == held }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })

	lead := tc.rawClient(t, tc.endpoints[a])
	add, err := lead.MemberAddAsLearner(ctx, []string{"https://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := lead.MemberList(ctx); err != nil || !slices.ContainsFunc(r.Members, func(m *etcdMember) bool { return m.ID == add.Member.ID }) {
		t.Fatalf("the leader's list after the add: %v, %v", r, err)
	}
	behind := tc.rawClient(t, tc.endpoints[b])
	done := make(chan error, 1)
	go func() { done <- change(ctx, behind, add.Member.ID) }()
	for {
		select {
		case err := <-done:
			t.Fatalf("%s member %x through node %d, which had not applied its add yet: answered %v before the change applied on the leader", what, add.Member.ID, held, err)
		default:
		}
		r, err := lead.MemberList(ctx)
		if err != nil {
			t.Fatalf("the leader's list while node %d holds its applies: %v", held, err)
		}
		if applied(r.Members, add.Member.ID) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	testHoldApply.Store(nil)
	if err := <-done; err != nil {
		t.Fatalf("%s member %x through node %d, which had not applied its add yet: %v", what, add.Member.ID, held, err)
	}
}

// TestAPromoteThroughANodeBehindTheAdd is #974's review: a follower that
// has not applied a learner's add yet (testHoldApply) forwards its
// promotion to the leader, as etcd's does, rather than answer "member not
// found". The learner never started, so the leader answers that it is not
// in sync.
func TestAPromoteThroughANodeBehindTheAdd(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.client(t)
	waitMembers(t, c, 3)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	a := slices.Index(tc.endpoints[:3], tc.leaderEndpoint(t, c))
	b := (a + 1) % 3
	held := tc.ids[b]
	hold := func(n *node) bool { return n.id == held }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })

	add, err := tc.rawClient(t, tc.endpoints[a]).MemberAddAsLearner(ctx, []string{"https://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = tc.rawClient(t, tc.endpoints[b]).MemberPromote(ctx, add.Member.ID)
	if !errors.Is(err, rpctypes.ErrMemberLearnerNotReady) {
		t.Fatalf("promoting member %x through node %d, which had not applied its add yet: %v, want the leader's %v", add.Member.ID, held, err, rpctypes.ErrMemberLearnerNotReady)
	}
}

// TestAPromoteThroughALeaderBehindTheAdd is #974's review: a learner is
// added through a follower while the leader's applies are held
// (testHoldApply), and promoted through the same follower, which forwards
// it. As etcd's isLearnerReady, the leader holds the promotion until it
// has applied what was committed when it came, the add among it, then
// checks: the learner never started, so it is not in sync. The leader
// answered "member not found" before.
func TestAPromoteThroughALeaderBehindTheAdd(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.client(t)
	waitMembers(t, c, 3)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	a := slices.Index(tc.endpoints[:3], tc.leaderEndpoint(t, c))
	b := (a + 1) % 3
	lead := tc.ids[a]
	hold := func(n *node) bool { return n.id == lead }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })
	held := make(chan struct{}, 1)
	seen := func(n *node) {
		if n.id == lead {
			select {
			case held <- struct{}{}:
			default:
			}
		}
	}
	testPromoteHeld.Store(&seen)
	t.Cleanup(func() { testPromoteHeld.Store(nil) })

	fol := tc.rawClient(t, tc.endpoints[b])
	add, err := fol.MemberAddAsLearner(ctx, []string{"https://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := fol.MemberPromote(ctx, add.Member.ID)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("promoting member %x through node %d while leader %d holds its applies: answered %v, want it held until the leader applied the add", add.Member.ID, tc.ids[b], lead, err)
	case <-held:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	testHoldApply.Store(nil)
	if err := <-done; !errors.Is(err, rpctypes.ErrMemberLearnerNotReady) {
		t.Fatalf("promoting member %x once leader %d applied its add: %v, want %v", add.Member.ID, lead, err, rpctypes.ErrMemberLearnerNotReady)
	}
}

// TestAPromotionTheLeaderHoldsTimesOutOnItsOwn is #974's Opus re-check:
// a promotion the leader holds for applies that never come is answered
// by the loop, etcd's ErrTimeoutWaitAppliedIndex after its 1 s, and the
// follower that forwarded it passes the answer on.
func TestAPromotionTheLeaderHoldsTimesOutOnItsOwn(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.client(t)
	waitMembers(t, c, 3)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	a := slices.Index(tc.endpoints[:3], tc.leaderEndpoint(t, c))
	b := (a + 1) % 3
	lead := tc.ids[a]
	hold := func(n *node) bool { return n.id == lead }
	testHoldApply.Store(&hold)
	t.Cleanup(func() { testHoldApply.Store(nil) })
	held := make(chan struct{}, 1)
	seen := func(n *node) {
		if n.id == lead {
			select {
			case held <- struct{}{}:
			default:
			}
		}
	}
	testPromoteHeld.Store(&seen)
	t.Cleanup(func() { testPromoteHeld.Store(nil) })

	fol := tc.rawClient(t, tc.endpoints[b])
	add, err := fol.MemberAddAsLearner(ctx, []string{"https://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := fol.MemberPromote(ctx, add.Member.ID)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("promoting member %x through node %d while leader %d holds its applies: answered %v before the leader held it", add.Member.ID, tc.ids[b], lead, err)
	case <-held:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	start := time.Now()
	select {
	case err := <-done:
		if !errors.Is(err, rpctypes.ErrTimeoutWaitAppliedIndex) {
			t.Fatalf("a promotion leader %d held for applies that never came: %v, want %v", lead, err, rpctypes.ErrTimeoutWaitAppliedIndex)
		}
		t.Logf("answered %v after %v", err, time.Since(start))
	case <-time.After(10 * time.Second):
		t.Fatalf("a promotion leader %d held for applies that never came had no answer within 10 s; etcd's answers after 1 s", lead)
	}
}

// TestAPromotionAsRaftStepsDownIsNotChecked is #974's review: in the turn
// a leader's Raft steps down, before ready, the node's lead still names
// it, and a follower's Raft has no progress, so both Matches read 0 and
// the learner looked in sync. The check takes the role from Raft's
// status, as etcd's isLearnerReady does, and the node asks the leader.
func TestAPromotionAsRaftStepsDownIsNotChecked(t *testing.T) {
	n := gateNode(t)
	n.rn = newTestRawNode(t)
	n.lead = n.id
	n.members = append(n.members, member{id: 4, learner: true})
	n.members[0].name, n.members[1].name = "node1", "node2"
	n.peersOut = map[uint64]*peerOut{2: {}}
	if err := n.readyToPromote(4); !errors.Is(err, errNotLeader) {
		t.Fatalf("promoting learner 4 on node 1, whose lead names it while its Raft follows: %v, want %v", err, errNotLeader)
	}
}

// TestAFailedPromoteCountsOnTheLeader checks where a failed promotion is
// counted, as etcd v3.7.2 counts it: a follower forwards it uncounted, and
// the leader, which runs it (answerPromote), counts the failure with
// etcd's reason ("while this member is leader", the metric's help).
func TestAFailedPromoteCountsOnTheLeader(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.client(t)
	waitMembers(t, c, 3)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	a := slices.Index(tc.endpoints[:3], tc.leaderEndpoint(t, c))
	b := (a + 1) % 3
	if _, err := tc.rawClient(t, tc.endpoints[b]).MemberPromote(ctx, 0x5eed); !errors.Is(err, rpctypes.ErrMemberNotFound) {
		t.Fatalf("promoting a member that does not exist through a follower: %v", err)
	}
	hc := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: tc.clientTLS()}}
	scrape := func(i int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+tc.endpoints[i]+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	const failure = `etcd_server_learner_promote_failures{Reason="etcdserver: member not found"} 1`
	if body := scrape(a); !strings.Contains(body, failure) {
		t.Errorf("the leader did not count the failed promotion: want %s", failure)
	}
	if body := scrape(b); strings.Contains(body, "etcd_server_learner_promote_failures") {
		t.Error("the follower that forwarded the promotion counted its failure too")
	}
}
