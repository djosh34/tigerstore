package wl

import (
	"context"
	"errors"
	"io"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/protobuf/proto"

	etcdmetrics "github.com/djosh34/tigerstore/internal/metrics"
)

// promoteShell records the leaders a node forwards promotions to, and
// the forwards' deadlines.
type promoteShell struct {
	shell     // nil: the tests reach only forwardPromote and logf
	leads     []uint64
	deadlines []time.Time
}

func (sh *promoteShell) forwardPromote(_ handle, lead uint64, _ string, _ []byte, deadline time.Time) context.CancelFunc {
	sh.leads = append(sh.leads, lead)
	sh.deadlines = append(sh.deadlines, deadline)
	return func() {}
}

func (sh *promoteShell) logf(string, ...any) {}

// promoteNode is node 1 of voters 1, 2 and 3 and learner 4, with peer
// URLs, the client c of a MemberPromote of learner 4 on stream s, and a
// shell that records where it forwards a promotion.
func promoteNode(t *testing.T) (n *node, c *client, s *stream, msg []byte, sh *promoteShell) {
	t.Helper()
	n, _ = testNode(t)
	c = newClient(&handoff{fd: -1, plain: true}, n)
	c.takeBufs()
	s = c.newStream(1, kMemberPromote)
	st, err := newStore()
	if err != nil {
		t.Fatal(err)
	}
	n.st, n.now = st, time.Now()
	c.idx, c.gen = 0, 1
	n.socks, n.gens = []any{c}, []uint16{1}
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
	if err := n.forwardPromote(c, s, msg, n.now); err != nil {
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

// sentMessages takes what waits to be sent to client c, as its socket
// would, and returns the grpc-message of each header block that has one.
func sentMessages(t *testing.T, c *client) []string {
	t.Helper()
	c.seal()
	fr := http2.NewFramer(nil, &readOnly{c.out[c.ow:]})
	fr.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	var msgs []string
	for {
		f, err := fr.ReadFrame()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("a frame sent to the client: %v", err)
		}
		if mh, ok := f.(*http2.MetaHeadersFrame); ok {
			if m := grpcMessage(mh); m != "" {
				msgs = append(msgs, m)
			}
		}
	}
	c.out, c.ow = c.out[:0], 0
	return msgs
}

// etcdApplyTimeout is etcd's applyTimeout, its wait for its applies before
// it checks a promotion, and etcdTimeoutWaitApplied what it answers then
// (ErrTimeoutWaitAppliedIndex).
const (
	etcdApplyTimeout       = time.Second
	etcdTimeoutWaitApplied = "etcdserver: request timed out, waiting for the applied index took too long"
)

// heldForApplies is promoteNode with its promotion held since now for the
// leader's applies.
func heldForApplies(t *testing.T) (*node, *client) {
	t.Helper()
	n, c, s, msg, _ := promoteNode(t)
	n.promoteWaits = []heldPromote{{h: mkHandle(c, s.id), msg: msg, at: n.now, commit: n.applied + 100}}
	return n, c
}

// TestAPromotionHeldForTheLeadersAppliesTimesOutAfterASecond is #974's
// ruling on its Opus review: as etcd's isLearnerReady, the leader waits
// 1 s for its applies (applyTimeout), not a request's timeout.
func TestAPromotionHeldForTheLeadersAppliesTimesOutAfterASecond(t *testing.T) {
	n, _ := heldForApplies(t)
	n.now = n.now.Add(etcdApplyTimeout - time.Millisecond)
	n.expirePromotions()
	if len(n.promoteWaits) != 1 {
		t.Fatal("a promotion held for the leader's applies timed out before etcd's 1 s")
	}
	n.now = n.now.Add(time.Millisecond)
	n.expirePromotions()
	if len(n.promoteWaits) != 0 {
		t.Fatal("a promotion held for the leader's applies for etcd's 1 s still waits")
	}
}

// TestAPromotionHeldForTheLeadersAppliesTimesOutAsEtcds is #974's ruling
// on its Opus review: the timeout's answer is etcd's
// ErrTimeoutWaitAppliedIndex.
func TestAPromotionHeldForTheLeadersAppliesTimesOutAsEtcds(t *testing.T) {
	n, c := heldForApplies(t)
	n.now = n.now.Add(requestTimeout)
	n.expirePromotions()
	if got := sentMessages(t, c); !slices.Equal(got, []string{etcdTimeoutWaitApplied}) {
		t.Fatalf("a promotion that timed out waiting for the leader's applies was answered %q, want %q", got, etcdTimeoutWaitApplied)
	}
}

// TestAPromotionsApplyTimeoutCountsAsAFailure is #974's ruling on its
// Opus review: as etcd's PromoteMember, the leader counts the timeout in
// learner_promote_failures, by its message.
func TestAPromotionsApplyTimeoutCountsAsAFailure(t *testing.T) {
	n, _ := heldForApplies(t)
	set, err := etcdmetrics.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	n.prom = set
	n.now = n.now.Add(requestTimeout)
	n.expirePromotions()
	if got := testutil.ToFloat64(set.LearnerPromoteFailures.WithLabelValues(etcdTimeoutWaitApplied)); got != 1 {
		t.Fatalf("learner_promote_failures{Reason=%q} is %v after a promotion timed out waiting for the leader's applies, want 1", etcdTimeoutWaitApplied, got)
	}
}

// TestAHeldPromotionWaitsForALeader is #974's ruling on its Opus review: a
// promotion held when the node's Raft steps down for an election, and
// knows no leader yet, stays held, as etcd's PromoteMember waits for a
// leader (waitLeader). It goes to the leader once one is known, or is
// answered etcd's "no leader" a request's timeout after it came.
func TestAHeldPromotionWaitsForALeader(t *testing.T) {
	n, c, s, msg, sh := promoteNode(t)
	n.rn = newTestRawNode(t) // a follower that knows no leader
	n.lead = n.id
	arrived := n.now
	n.promoteWaits = []heldPromote{{h: mkHandle(c, s.id), msg: msg, at: arrived, commit: n.applied + 100}}
	if err := n.releasePromotions(); err != nil {
		t.Fatal(err)
	}
	if got := sentMessages(t, c); len(n.promoteWaits) != 1 || len(sh.leads) != 0 || len(got) != 0 {
		t.Fatalf("a promotion held on node 1, whose Raft knows no leader: held %d, forwarded to %v, answered %q; want it held", len(n.promoteWaits), sh.leads, got)
	}
	n.now = arrived.Add(etcdApplyTimeout)
	n.expirePromotions()
	if len(n.promoteWaits) != 1 {
		t.Fatal("a promotion waiting for a leader timed out at the leader's apply timeout")
	}
	if err := n.rn.Step(&pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(2))}); err != nil {
		t.Fatal(err)
	}
	if err := n.releasePromotions(); err != nil {
		t.Fatal(err)
	}
	if len(n.promoteWaits) != 0 || !slices.Equal(sh.leads, []uint64{2}) {
		t.Fatalf("once node 1's Raft knows leader 2: held %d, forwarded to %v; want none held, forwarded to [2]", len(n.promoteWaits), sh.leads)
	}

	// Another, whose leader never comes.
	n.rn = newTestRawNode(t)
	n.promoteWaits = []heldPromote{{h: mkHandle(c, s.id), msg: msg, at: arrived, commit: n.applied + 100}}
	if err := n.releasePromotions(); err != nil {
		t.Fatal(err)
	}
	n.now = arrived.Add(requestTimeout - time.Millisecond)
	n.expirePromotions()
	if len(n.promoteWaits) != 1 {
		t.Fatal("a promotion waiting for a leader timed out before a request's timeout")
	}
	n.now = arrived.Add(requestTimeout)
	n.expirePromotions()
	if got := sentMessages(t, c); len(n.promoteWaits) != 0 || !slices.Equal(got, []string{etcdNoLeader}) {
		t.Fatalf("a promotion that waited a request's timeout for a leader: held %d, answered %q; want it answered %q, as etcd's waitLeader", len(n.promoteWaits), got, etcdNoLeader)
	}
}

// etcdNoLeader is etcd's ErrNoLeader, what its waitLeader answers when no
// leader comes in time.
const etcdNoLeader = "etcdserver: no leader"

// heldBehindAChange is promoteNode leading alone, with the promotion of
// learner 4, in sync, held behind a change Raft takes this turn
// (confHold): it passed every check when it came, the leader having
// applied all that was committed.
func heldBehindAChange(t *testing.T) (*node, *client, *stream, []byte, *promoteShell) {
	t.Helper()
	n, c, s, msg, sh := promoteNode(t)
	n.members = []member{{id: n.id, name: "node1"}, {id: 4, learner: true}}
	leadAlone(t, n)
	n.applied = n.rn.BasicStatus().GetCommit()
	n.confHold.stepped = true
	if err := n.memberRequest(c, s, msg); err != nil {
		t.Fatal(err)
	}
	if len(n.confHold.reqs) != 1 || len(n.promoteWaits) != 0 {
		t.Fatalf("a promotion that came behind a change Raft takes this turn: %d held behind it, %d for the leader's applies; want 1 and 0", len(n.confHold.reqs), len(n.promoteWaits))
	}
	return n, c, s, msg, sh
}

// TestAPromotionLetGoByTheConfHoldDoesNotWaitAgain is #974's Opus
// re-check: a promotion that passed its checks when it came, held behind
// another change for over etcd's 1 s, does not wait for the leader's
// applies when it is let go. It did its one wait at its arrival, so it is
// proposed, not timed out at once as ErrTimeoutWaitAppliedIndex.
func TestAPromotionLetGoByTheConfHoldDoesNotWaitAgain(t *testing.T) {
	n, c, _, _, _ := heldBehindAChange(t)
	set, err := etcdmetrics.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	n.prom = set
	n.now = n.now.Add(1500 * time.Millisecond)
	n.confHold.stepped = false
	n.applied--
	n.confHold.leadFirst = n.applied
	if err := n.releaseConfChanges(); err != nil {
		t.Fatal(err)
	}
	n.now = n.now.Add(tickEvery)
	n.expirePromotions()
	if got := sentMessages(t, c); len(n.promoteWaits) != 0 || len(n.memberReqs) != 1 || len(got) != 0 {
		t.Fatalf("a promotion let go by the change hold 1.5 s after it came: %d held for the leader's applies, %d proposed, answered %q; want it proposed, not answered yet", len(n.promoteWaits), len(n.memberReqs), got)
	}
	if got := testutil.ToFloat64(set.LearnerPromoteFailures.WithLabelValues(etcdTimeoutWaitApplied)); got != 0 {
		t.Fatalf("learner_promote_failures{Reason=%q} is %v, want 0", etcdTimeoutWaitApplied, got)
	}
}

// TestAPromotionLetGoByTheConfHoldWaitsForALeader is #974's Opus re-check
// on its ruling: a promotion held behind another change when the leader's
// Raft steps down for an election, and knows no leader yet, waits for one
// as one held for the leader's applies does, rather than being told at
// once that the node does not lead. Since #1091 the change hold itself
// keeps every change while Raft knows no leader.
func TestAPromotionLetGoByTheConfHoldWaitsForALeader(t *testing.T) {
	n, c, _, _, sh := heldBehindAChange(t)
	n.rn = newTestRawNode(t) // a follower that knows no leader
	n.lead = 0
	if err := n.releaseConfChanges(); err != nil {
		t.Fatal(err)
	}
	if got := sentMessages(t, c); len(n.promoteWaits)+len(n.confHold.reqs) != 1 || len(sh.leads) != 0 || len(got) != 0 {
		t.Fatalf("a promotion let go by the change hold on a node whose Raft knows no leader: %d waiting, forwarded to %v, answered %q; want it waiting for a leader", len(n.promoteWaits)+len(n.confHold.reqs), sh.leads, got)
	}
}

// TestAHeldChangePastItsDeadlineIsNotProposed is #974's Opus re-check: a
// change held behind another, whose deadline from its arrival passed
// between two ticks, is answered as timed out when it is let go, not
// proposed: a change proposed then would apply after its client was told
// it timed out.
func TestAHeldChangePastItsDeadlineIsNotProposed(t *testing.T) {
	n, c, s, _, _ := promoteNode(t)
	n.members = []member{{id: n.id, name: "node1"}, {id: 4, learner: true}}
	leadAlone(t, n)
	n.applied = n.rn.BasicStatus().GetCommit()
	s.kind = kMemberRemove
	msg, err := proto.Marshal(&etcdserverpb.MemberRemoveRequest{ID: 4})
	if err != nil {
		t.Fatal(err)
	}
	n.confHold.stepped = true
	if err := n.memberRequest(c, s, msg); err != nil {
		t.Fatal(err)
	}
	n.now = n.now.Add(requestTimeout + 10*time.Millisecond)
	n.confHold.stepped = false
	n.confHold.leadFirst = n.applied
	if err := n.releaseConfChanges(); err != nil {
		t.Fatal(err)
	}
	if got := sentMessages(t, c); len(n.memberReqs) != 0 || !slices.Equal(got, []string{msgTimeout}) {
		t.Fatalf("a removal held past its deadline, let go between ticks: %d proposed, answered %q; want none proposed, answered %q", len(n.memberReqs), got, msgTimeout)
	}
}

// TestAHeldPromotionsForwardEndsByItsDeadline is #974's Opus re-check: a
// promotion that waited for a leader is forwarded with its deadline from
// its arrival, as etcd's PromoteMember bounds the wait for a leader and
// the forward together, not with a fresh one from when the leader came.
func TestAHeldPromotionsForwardEndsByItsDeadline(t *testing.T) {
	n, c, s, msg, sh := promoteNode(t)
	n.rn = newTestRawNode(t)
	arrived := n.now
	n.promoteWaits = []heldPromote{{h: mkHandle(c, s.id), msg: msg, at: arrived, commit: n.applied + 100}}
	if err := n.releasePromotions(); err != nil {
		t.Fatal(err)
	}
	n.now = arrived.Add(3 * time.Second)
	if err := n.rn.Step(&pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(2))}); err != nil {
		t.Fatal(err)
	}
	if err := n.releasePromotions(); err != nil {
		t.Fatal(err)
	}
	if want := arrived.Add(forwardTimeout); !slices.Equal(sh.leads, []uint64{2}) || len(sh.deadlines) != 1 || !sh.deadlines[0].Equal(want) {
		t.Fatalf("a promotion that waited 3 s for leader 2: forwarded to %v by %v, want to [2] by %v, its arrival's deadline", sh.leads, sh.deadlines, want)
	}
}
