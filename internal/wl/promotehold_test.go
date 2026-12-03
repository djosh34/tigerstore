package wl

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// promoteShell records the leaders a node forwards promotions to.
type promoteShell struct {
	shell // nil: the tests reach only forwardPromote and logf
	leads []uint64
}

func (sh *promoteShell) forwardPromote(_ handle, lead uint64, _ string, _ []byte) context.CancelFunc {
	sh.leads = append(sh.leads, lead)
	return func() {}
}

func (sh *promoteShell) logf(string, ...any) {}

// promoteNode is node 1 of voters 1, 2 and 3 and learner 4, with peer
// URLs, the client c of a MemberPromote of learner 4 on stream s, and a
// shell that records where it forwards a promotion.
func promoteNode(t *testing.T) (n *node, c *client, s *stream, msg []byte, sh *promoteShell) {
	t.Helper()
	c, s = flowClient(t)
	n = c.node
	st, err := newStore()
	if err != nil {
		t.Fatal(err)
	}
	n.st, n.now = st, time.Now()
	c.idx, c.gen = 0, 1
	n.socks, n.gens = []any{c}, []uint16{1}
	s.kind = kMemberPromote
	for id := uint64(1); id <= 3; id++ {
		n.members = append(n.members, member{id: id, name: "node", peerURLs: []string{"https://127.0.0.1:" + strconv.FormatUint(id, 10) + "380"}})
	}
	n.members = append(n.members, member{id: 4, learner: true, peerURLs: []string{"https://127.0.0.1:4380"}})
	n.peersOut = map[uint64]*peerOut{2: {}, 3: {}}
	sh = &promoteShell{}
	n.shell, n.sideCalls = sh, map[handle]context.CancelFunc{}
	msg, err = proto.Marshal(&etcdserverpb.MemberPromoteRequest{ID: 4})
	if err != nil {
		t.Fatal(err)
	}
	return n, c, s, msg, sh
}

// TestAPromotionIsNotForwardedToTheNodeItself is #974's Opus review: in
// the turn a leader's Raft steps down, its lead still names the node,
// which must not forward the promotion to itself. It forwards to the
// leader Raft knows, none here, and tells the client to ask the leader.
func TestAPromotionIsNotForwardedToTheNodeItself(t *testing.T) {
	n, c, s, msg, sh := promoteNode(t)
	n.rn = newTestRawNode(t) // a follower that knows no leader
	n.lead = n.id
	if err := n.forwardPromote(c, s, msg); err != nil {
		t.Fatal(err)
	}
	if len(sh.leads) != 0 || len(n.sideCalls) != 0 {
		t.Errorf("node 1, whose lead names it while its Raft knows no leader, forwarded the promotion to %v, want to none", sh.leads)
	}
}

// TestAHeldPromotionGoesToTheNewLeader is #974's Opus review: a promotion
// the leader held for its applies is let go once its Raft no longer leads,
// whatever it has applied, and forwarded to the leader Raft knows.
func TestAHeldPromotionGoesToTheNewLeader(t *testing.T) {
	n, c, s, msg, sh := promoteNode(t)
	n.rn = newTestRawNode(t)
	// Node 2's heartbeat in term 2 makes it the leader node 1's Raft
	// knows.
	if err := n.rn.Step(&pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(2))}); err != nil {
		t.Fatal(err)
	}
	if lead := n.rn.BasicStatus().Lead; lead != 2 {
		t.Fatalf("node 1's Raft knows leader %d, want 2", lead)
	}
	n.lead = n.id
	n.promoteWaits = []heldPromote{{h: mkHandle(c, s.id), msg: msg, at: n.now, commit: n.applied + 100}}
	if err := n.releasePromotions(); err != nil {
		t.Fatal(err)
	}
	if len(n.promoteWaits) != 0 || !slices.Equal(sh.leads, []uint64{2}) {
		t.Errorf("a promotion held on node 1, whose Raft follows leader 2: held %d, forwarded to %v; want none held, forwarded to [2]", len(n.promoteWaits), sh.leads)
	}
}

// leadAlone makes node n's Raft lead a group of n, the voter, and learner
// 4, whose log is the leader's.
func leadAlone(t *testing.T, n *node) {
	t.Helper()
	ms := raft.NewMemoryStorage()
	snap := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: new(uint64(1)), Term: new(uint64(1)), ConfState: &pb.ConfState{Voters: []uint64{n.id}, Learners: []uint64{4}}}}
	if err := ms.ApplySnapshot(snap); err != nil {
		t.Fatal(err)
	}
	rn, err := raft.NewRawNode(raftConfig(n.id, ms, sizeFor(0), 1))
	if err != nil {
		t.Fatal(err)
	}
	n.rn = rn
	if err := rn.Campaign(); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		logOps(t, n, ms)
	}
	st := rn.Status()
	if st.RaftState != raft.StateLeader {
		t.Fatal("the node did not become the leader")
	}
	n.lead = n.id
	last := st.Progress[n.id].Match
	if err := rn.Step(&pb.Message{Type: pb.MsgAppResp.Enum(), From: new(uint64(4)), To: new(n.id), Term: new(st.GetTerm()), Index: new(last)}); err != nil {
		t.Fatal(err)
	}
	if m := rn.Status().Progress[4].Match; m != last {
		t.Fatalf("learner 4's match is %d, want the leader's %d", m, last)
	}
}

// TestAPromotionThroughTheConfHoldIsNotHeldAgain is #974's Opus review:
// a promotion the leader held for its applies, then held behind another
// change (confHold), is proposed once that change is applied. It is not
// held for the leader's applies a second time, and its deadline still
// counts from its arrival.
func TestAPromotionThroughTheConfHoldIsNotHeldAgain(t *testing.T) {
	n, c, s, msg, _ := promoteNode(t)
	n.members = []member{{id: n.id, name: "node1"}, {id: 4, learner: true}}
	leadAlone(t, n)
	arrived := n.now
	n.now = arrived.Add(time.Second)
	commit := n.rn.BasicStatus().GetCommit()
	if commit < 2 {
		t.Fatalf("the leader's commit index is %d, want its term's first entry, 2", commit)
	}
	// The leader has applied what was committed when the promotion came,
	// but not all that is committed now.
	n.applied = commit - 1
	n.promoteWaits = []heldPromote{{h: mkHandle(c, s.id), msg: msg, at: arrived, commit: commit - 1}}
	n.confHold.stepped = true // a change handed to Raft this turn
	if err := n.releasePromotions(); err != nil {
		t.Fatal(err)
	}
	if h := n.confHold.reqs; len(h) != 1 || !h[0].at.Equal(arrived) {
		var ats []time.Time
		for _, r := range h {
			ats = append(ats, r.at)
		}
		t.Fatalf("the promotion behind a change Raft takes this turn: held from %v, want once, from its arrival %v", ats, arrived)
	}
	n.confHold.stepped = false
	n.confHold.leadFirst = n.applied
	n.now = arrived.Add(2 * time.Second)
	if err := n.releaseConfChanges(); err != nil {
		t.Fatal(err)
	}
	if len(n.promoteWaits) != 0 {
		t.Errorf("the promotion let go by the change hold was held for the leader's applies again: %v", n.promoteWaits)
	}
	if len(n.memberReqs) != 1 {
		t.Fatalf("the promotion let go by the change hold: %d changes proposed, want 1", len(n.memberReqs))
	}
	for _, r := range n.memberReqs {
		if !r.at.Equal(arrived) {
			t.Errorf("the promotion proposed waits from %v, want from its arrival %v", r.at, arrived)
		}
	}
}
