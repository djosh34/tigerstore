package wl

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func removalApply(t *testing.T, id uint64) *pb.Message {
	t.Helper()
	cc := &pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(id), Context: ccContext(0, 0, &member{id: id})}
	data, err := proto.Marshal(cc)
	if err != nil {
		t.Fatal(err)
	}
	return &pb.Message{Entries: []*pb.Entry{
		{Index: new(uint64(9)), Term: new(uint64(2))},
		{Index: new(uint64(10)), Term: new(uint64(2)), Type: pb.EntryConfChange.Enum(), Data: data},
	}}
}

func TestRemovingLeaderDefersApply(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.rn, n.lead = newTestRawNode(t), n.id
	n.applied = 8
	if err := n.storageApply(removalApply(t, n.id)); err != nil {
		t.Fatalf("the leader exited at its removal's apply, with no quorum barrier: %v", err)
	}
}

func TestRemovingLeaderWaitsForSurvivingCommitKnowledge(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.rn, n.lead = newTestRawNode(t), n.id
	n.applied = 8
	m := removalApply(t, n.id)
	if err := n.storageApply(m); err != nil {
		t.Fatal(err)
	}
	// The fence keeps the parsed change and its index, and none of the
	// apply's entries (#992's review).
	if n.selfRemoval.apply == nil || len(n.selfRemoval.apply.GetEntries()) != 0 || n.selfRemoval.index != 10 || n.selfRemoval.change.GetNodeId() != n.id || n.applied != 9 || n.memberAt(n.id) < 0 {
		t.Fatal("the barrier kept its apply's entries, applied the removal, or lost it")
	}
	fence := n.selfRemoval.apply
	later := &pb.Message{Entries: []*pb.Entry{{Index: new(uint64(11))}}}
	if err := n.storageApply(later); err != nil || n.applied != 9 || n.selfRemoval.apply != fence {
		t.Fatal("later work passed or replaced the removal prefix")
	}
	seq := n.selfRemoval.seq
	var ctx [8]byte
	binary.BigEndian.PutUint64(ctx[:], seq+1)
	n.readState(ctx[:], 10)
	if n.selfRemoval.ready {
		t.Fatal("an unrelated ReadIndex permitted exit")
	}
	binary.BigEndian.PutUint64(ctx[:], seq)
	n.readState(ctx[:], 9)
	if n.selfRemoval.ready {
		t.Fatal("a quorum index short of the removal permitted exit")
	}
	n.now = n.now.Add(6 * tickEvery)
	n.retrySelfRemovalRead()
	if n.selfRemoval.seq == seq {
		t.Fatal("a lost quorum request was not retried")
	}
	n.readState(ctx[:], 10)
	if n.selfRemoval.ready {
		t.Fatal("an obsolete retry context permitted exit")
	}
	// Time alone must never substitute for old-quorum knowledge.
	n.now = n.now.Add(time.Hour)
	if err := n.resumeSelfRemoval(); err != nil || n.selfRemovalDrained() || n.removed[n.id] {
		t.Fatal("elapsed time bypassed the quorum barrier")
	}
	binary.BigEndian.PutUint64(ctx[:], n.selfRemoval.seq)
	n.lead = 2
	n.readState(ctx[:], 10)
	if n.selfRemoval.ready {
		t.Fatal("a forwarded ReadIndex after losing leadership permitted exit")
	}
	n.lead = n.id
	n.readState(ctx[:], 10)
	if n.selfRemoval.ready {
		t.Fatal("a ReadIndex alone permitted exit without old-voter commit knowledge")
	}
	n.removalNotice(2)
	if !n.selfRemoval.ready {
		t.Fatal("the quorum's committed removal was not recognized")
	}
	if err := n.resumeSelfRemoval(); err != nil {
		t.Fatalf("confirmed removal skipped the output drain: %v", err)
	}
	if n.selfRemoval.apply != nil || n.memberAt(n.id) >= 0 || !n.removed[n.id] || n.selfRemoval.drainBy.IsZero() {
		t.Fatal("confirmed removal leaked ownership or kept membership")
	}
	if err := n.storageApply(later); err != nil || n.applied != 9 {
		t.Fatal("later work passed the removal during output drain")
	}
	// A socket blocked on output delays exit, but only for ten heartbeats.
	c := new(client)
	c.wantOut = true
	n.socks = []any{c}
	if n.selfRemovalDrained() {
		t.Fatal("blocked output was not given a drain turn")
	}
	n.now = n.now.Add(10 * tickEvery)
	if !n.selfRemovalDrained() {
		t.Fatal("a blocked client extended the drain deadline")
	}
}

func TestSelfRemovalNoticesNeedDistinctOldVoters(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.rn, n.lead = newTestRawNode(t), n.id
	// Four old voters and a learner: the leader needs two other voters.
	n.members = append(n.members, member{id: 4}, member{id: 5, learner: true})
	if err := n.storageApply(removalApply(t, n.id)); err != nil {
		t.Fatal(err)
	}
	n.selfRemovalNotice(5)
	n.selfRemovalNotice(99)
	n.selfRemovalNotice(2)
	n.selfRemovalNotice(2) // The second lane is not another vote.
	if n.selfRemoval.ready {
		t.Fatal("a learner, outsider or duplicate made an old quorum")
	}
	n.selfRemovalNotice(3)
	if !n.selfRemoval.ready {
		t.Fatal("three of four old voters did not confirm removal")
	}
	// A notice is transport input, not a Raft step: ready must resume the
	// apply even when RawNode has no new Ready to hand out.
	for n.rn.HasReady() {
		_ = n.rn.Ready()
	}
	if err := n.ready(); err != nil || !n.removed[n.id] || n.selfRemoval.drainBy.IsZero() {
		t.Fatalf("transport confirmation did not resume removal: %v", err)
	}
}

// removingRaftLeader commits the actual removal with voters 3 (and 4),
// while voter 2 has acknowledged no appends. The synchronous storage adapter
// keeps the schedule explicit; the production barrier runs unchanged.
func removingRaftLeader(t *testing.T, n *node, voters int) {
	t.Helper()
	ids := []uint64{1, 2, 3}
	if voters == 4 {
		ids = append(ids, 4)
	}
	ms := raft.NewMemoryStorage()
	if err := ms.ApplySnapshot(&pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: new(uint64(8)), Term: new(uint64(2)), ConfState: &pb.ConfState{Voters: ids}}}); err != nil {
		t.Fatal(err)
	}
	cfg := raftConfig(n.id, ms, sizeFor(0), voters)
	cfg.AsyncStorageWrites, cfg.PreVote = false, false
	rn, err := raft.NewRawNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.rn, n.lead, n.applied = rn, n.id, 9
	take := func() raft.Ready {
		rd := rn.Ready()
		if err := ms.Append(rd.Entries); err != nil {
			t.Fatal(err)
		}
		if !raft.IsEmptyHardState(rd.HardState) {
			if err := ms.SetHardState(rd.HardState); err != nil {
				t.Fatal(err)
			}
		}
		rn.Advance(rd)
		return rd
	}
	step := func(id uint64, kind pb.MessageType, index uint64) {
		if err := rn.Step(&pb.Message{From: new(id), To: new(n.id), Term: new(rn.BasicStatus().GetTerm()), Type: kind.Enum(), Index: new(index)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := rn.Campaign(); err != nil {
		t.Fatal(err)
	}
	_ = take()
	for _, id := range ids[2:] {
		step(id, pb.MsgVoteResp, 0)
	}
	_ = take() // persist the leader's no-op at 9
	for _, id := range ids[2:] {
		step(id, pb.MsgAppResp, 9)
	}
	_ = take()
	cc := &pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(n.id), Context: ccContext(0, 0, &member{id: n.id})}
	if err := rn.ProposeConfChange(cc); err != nil {
		t.Fatal(err)
	}
	_ = take() // persist removal at 10; withhold all commit publications
	for _, id := range ids[2:] {
		step(id, pb.MsgAppResp, 10)
	}
	rd := take()
	if rn.BasicStatus().GetCommit() != 10 || len(rd.CommittedEntries) != 1 || rd.CommittedEntries[0].GetType() != pb.EntryConfChange {
		t.Fatal("removal was not committed under the old configuration")
	}
	if err := n.storageApply(&pb.Message{Entries: rd.CommittedEntries}); err != nil {
		t.Fatal(err)
	}
	rd = take() // ReadIndex's heartbeat round
	lagging := false
	for _, m := range rd.Messages {
		if m.GetType() != pb.MsgHeartbeat {
			continue
		}
		if m.GetTo() == 2 {
			lagging = m.GetCommit() < 10
		}
		// A quorum answers: voter 2, plus voter 3 in the four-voter case.
		if m.GetTo() == 2 || voters == 4 && m.GetTo() == 3 {
			if err := rn.Step(&pb.Message{From: m.To, To: new(n.id), Term: m.Term, Type: pb.MsgHeartbeatResp.Enum(), Context: m.Context}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if !lagging {
		t.Fatal("test did not include a heartbeat below the removal commit")
	}
	rd = take()
	if len(rd.ReadStates) != 1 || rd.ReadStates[0].Index < 10 {
		t.Fatal("lagging voter did not participate in a successful ReadIndex")
	}
	for _, rs := range rd.ReadStates {
		n.readState(rs.RequestCtx, rs.Index)
	}
}

// A lagging voter can answer a ReadIndex heartbeat without knowing the
// removal's commit (Raft caps the heartbeat at that voter's match index).
// Only an old quorum's explicit application notices establish commit knowledge.
func TestSelfRemovalOldQuorumWithLaggingVoter(t *testing.T) {
	for _, voters := range []int{3, 4} {
		t.Run(strconv.Itoa(voters), func(t *testing.T) {
			n := gateNode(t)
			n.st, _ = newTestStore(t)
			t.Cleanup(func() { _ = n.st.close() })
			if voters == 4 {
				n.members = append(n.members, member{id: 4})
			}
			removingRaftLeader(t, n, voters)
			if n.selfRemoval.ready {
				t.Fatal("ReadIndex counted a lagging respondent as commit knowledge")
			}
			// Voter 2 lags. Even with a successful read, fewer than an old
			// quorum's notices must leave the leader's removal unapplied.
			if voters == 4 {
				n.removalNotice(3)
				n.removalNotice(3) // distinct voters, not distinct lanes
			}
			if err := n.resumeSelfRemoval(); err != nil || n.removed[n.id] || n.selfRemoval.ready {
				t.Fatalf("less than an old quorum permitted removal: %v", err)
			}
			// The lagging voter catches up and applies the removal. In
			// three voters this is 2/3; in four it is 3/4, including self.
			n.removalNotice(2)
			if err := n.resumeSelfRemoval(); err != nil || !n.removed[n.id] || n.selfRemoval.drainBy.IsZero() {
				t.Fatalf("old quorum did not release removal to drain: %v", err)
			}
		})
	}
}

func TestRemovalNoticeBeforeOwnApply(t *testing.T) {
	for _, leader := range []bool{true, false} {
		name := "follower"
		if leader {
			name = "leader"
		}
		t.Run(name, func(t *testing.T) {
			n := gateNode(t)
			n.rn, n.lead = newTestRawNode(t), uint64(2)
			if leader {
				n.lead = n.id
			}
			n.removalNotice(2)
			if leader {
				if n.stopErr != nil || n.selfRemoval.ready {
					t.Fatal("transport notice stopped a leader before its own removal apply")
				}
			} else if !errors.Is(n.stopErr, ErrRemoved) {
				t.Fatal("removed follower did not stop promptly")
			}
		})
	}
}

func TestSelfRemovalNoticeOrdering(t *testing.T) {
	for _, early := range []bool{true, false} {
		name := "after-local-apply"
		if early {
			name = "before-local-apply"
		}
		t.Run(name, func(t *testing.T) {
			n := gateNode(t)
			n.st, _ = newTestStore(t)
			t.Cleanup(func() { _ = n.st.close() })
			n.rn, n.lead = newTestRawNode(t), n.id
			if early {
				n.removalNotice(2)
				if n.stopErr != nil || n.selfRemoval.ready || n.removed[n.id] {
					t.Fatal("early notice stopped the leader before local apply")
				}
			}
			if err := n.storageApply(removalApply(t, n.id)); err != nil {
				t.Fatal(err)
			}
			if !early {
				if n.selfRemoval.ready {
					t.Fatal("local apply alone established an old quorum")
				}
				n.removalNotice(2)
			}
			// In the early ordering voter 2 cannot reconnect. No repeat
			// notice is available: its retained evidence must suffice.
			if err := n.resumeSelfRemoval(); err != nil || !n.removed[n.id] || n.selfRemoval.drainBy.IsZero() {
				t.Fatalf("notice plus self did not release the three-voter barrier: %v", err)
			}
		})
	}
}

func TestSelfRemovalEarlyNoticesNeedDistinctOldVoters(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.rn, n.lead = newTestRawNode(t), n.id
	n.members = append(n.members, member{id: 4}, member{id: 5, learner: true}, member{id: 6})
	for _, id := range []uint64{2, 2, 5, 6, 99} {
		n.removalNotice(id)
	}
	// Voter 6 left in a preceding configuration change. Its early notice
	// is not evidence from the old configuration at our own removal.
	n.members = n.members[:len(n.members)-1]
	if err := n.storageApply(removalApply(t, n.id)); err != nil {
		t.Fatal(err)
	}
	if err := n.resumeSelfRemoval(); err != nil || n.removed[n.id] || n.selfRemoval.ready {
		t.Fatalf("duplicate, learner, former voter or outsider made an early quorum: %v", err)
	}
	n.removalNotice(3)
	if err := n.resumeSelfRemoval(); err != nil || !n.removed[n.id] {
		t.Fatalf("third old voter did not release removal: %v", err)
	}
}

func TestSelfRemovalKeepsParsedChange(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.rn, n.lead = newTestRawNode(t), n.id
	m := removalApply(t, n.id)
	if err := n.storageApply(m); err != nil {
		t.Fatal(err)
	}
	// Model the released entry buffer being reused, including its context.
	for i := range m.Entries[1].Data {
		m.Entries[1].Data[i] = 0xff
	}
	n.removalNotice(2)
	if err := n.resumeSelfRemoval(); err != nil || !n.removed[n.id] {
		t.Fatalf("removal re-read the released entry instead of its parsed change: %v", err)
	}
}

func TestSelfRemovalDrainsFlowControlledMemberReply(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.rn, n.lead = newTestRawNode(t), n.id
	c, s := flowClient(t)
	c.node, c.idx, c.gen, s.kind = n, 0, 1, kMemberRemove
	n.socks, n.gens = []any{c}, []uint16{1}
	c.flow.conn, s.win = 0, 0
	n.memberReqs = map[uint64]memberReq{1: {h: mkHandle(c, s.id), kind: kMemberRemove}}
	m := removalApply(t, n.id)
	cc := &pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(n.id), Context: ccContext(n.id, 1, &member{id: n.id})}
	var err error
	m.Entries[1].Data, err = proto.Marshal(cc)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.storageApply(m); err != nil {
		t.Fatal(err)
	}
	n.removalNotice(2)
	if err := n.resumeSelfRemoval(); err != nil {
		t.Fatal(err)
	}
	if len(c.flow.held) == 0 || len(n.memberReqs) != 0 {
		t.Fatal("MemberRemove reply was not queued behind the closed window")
	}
	// Model flush completing all writable socket output. Only HTTP/2 flow
	// control remains, which must count independently of sock.wantOut.
	c.seal()
	c.out, c.ow, c.wantOut, n.dirty = c.out[:0], 0, false, nil
	if n.selfRemovalDrained() {
		t.Fatal("closed HTTP/2 window lost the MemberRemove reply")
	}
	c.windowUpdate(s.id, 1<<20)
	if n.selfRemovalDrained() {
		t.Fatal("stream window bypassed the still-closed connection window")
	}
	c.windowUpdate(0, 1<<20)
	if len(c.flow.held) != 0 {
		t.Fatal("reply stayed held after both windows opened")
	}
	if n.selfRemovalDrained() {
		t.Fatal("reply bytes queued on the socket were not counted")
	}
	c.seal()
	c.out, c.ow, c.wantOut, n.dirty = c.out[:0], 0, false, nil
	if !n.selfRemovalDrained() {
		t.Fatal("fully flushed reply did not finish the drain")
	}
}

func TestSelfRemovalDrainDoesNotCheckpoint(t *testing.T) {
	n, _ := ckptNode(t)
	n.selfRemoval.drainBy = time.Now().Add(10 * tickEvery)
	// No storage is accessible during this drain: even a periodic start
	// must return before inspecting it, let alone beginning a checkpoint.
	n.storage = nil
	if err := n.maybeCkpt(); err != nil || n.ckpt != nil {
		t.Fatalf("drain started a checkpoint: %v", err)
	}
	// A checkpoint already in progress must not be stepped either.
	done := make(chan *ckptChunk, 1)
	done <- &ckptChunk{err: errors.New("checkpoint stepped during drain")}
	n.ckpt = &ckptRun{sent: 1, w: &ckptWriter{out: done}}
	if err := n.ckptStep(false); err != nil || n.ckpt.sent != 1 || len(done) != 1 {
		t.Fatalf("drain advanced a checkpoint: %v", err)
	}
}

func TestSelfRemovalBarrierDoesNotChangeOtherMembershipWork(t *testing.T) {
	for _, mode := range []string{"learner", "other-member", "single-voter", "update", "corrupt"} {
		t.Run(mode, func(t *testing.T) {
			n := gateNode(t)
			n.rn, n.lead = newTestRawNode(t), n.id
			m := removalApply(t, n.id)
			var cc pb.ConfChange
			if err := proto.Unmarshal(m.Entries[1].GetData(), &cc); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "learner":
				// A voter that does not lead fences its removal too
				// (TestARemovedFollowerWaitsForTheLeadersNotice).
				n.lead = 2
				n.members[0].learner = true
			case "other-member":
				cc.NodeId = new(uint64(3))
			case "single-voter":
				n.members = n.members[:1]
			case "update":
				cc.Type = pb.ConfChangeUpdateNode.Enum()
			case "corrupt":
				cc.Context = []byte("corrupt")
			}
			if n.deferSelfRemoval(m, 1, &cc) || n.selfRemoval.apply != nil {
				t.Fatal("unrelated membership work acquired a removal barrier")
			}
		})
	}
}

func (tc *testCluster) removalLeader(t *testing.T) int {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		for i, ep := range tc.endpoints {
			if tc.cancels[i] == nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			s, err := tc.rawClient(t, ep).Status(ctx, ep)
			cancel()
			if err == nil && s.Leader != 0 {
				if k := slices.Index(tc.ids, s.Leader); k >= 0 && tc.cancels[k] != nil {
					return k
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no leader")
	return -1
}

// Two old voters leave a lone survivor; four with one down leave only two
// live survivors. Neither can elect under the old configuration. Both need
// the removing leader to publish its commit before closing its sockets.
func TestRemovingLeaderSurvivors(t *testing.T) {
	for _, size := range []int{2, 4} {
		name := "two-voters"
		if size == 4 {
			name = "four-voters-one-down"
		}
		t.Run(name, func(t *testing.T) {
			tc := newTestClusterOf(t, size, nil)
			waitMembers(t, tc.client(t), size)
			// etcd's readyToRemove requires peers connected for five seconds.
			time.Sleep(6 * time.Second)
			lead := tc.removalLeader(t)
			down := -1
			if size == 4 {
				down = (lead + 1) % size
				tc.stopNode(t, down)
			}
			// Observe on the loop thread, at the actual fenced apply, not
			// from an earlier Status response that can race a new election.
			appliedAsLeader := make(chan bool, 1)
			observe := func(n *node) {
				if n.id == tc.ids[lead] {
					appliedAsLeader <- n.leading()
				}
			}
			testSelfRemovalApply.Store(&observe)
			t.Cleanup(func() { testSelfRemovalApply.Store(nil) })
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			_, removeErr := tc.rawClient(t, tc.endpoints[lead]).MemberRemove(ctx, tc.ids[lead])
			cancel()
			// Check liveness even if the removal reply was lost, so the
			// original failure diagnoses the survivors' stuck configuration.
			if removeErr != nil {
				t.Errorf("MemberRemove client lost its reply: %v", removeErr)
			}
			select {
			case err := <-tc.stopped[lead]:
				if !errors.Is(err, ErrRemoved) {
					t.Fatalf("removed leader stopped with %v", err)
				}
				tc.cancels[lead]()
				tc.cancels[lead] = nil
			case <-time.After(20 * time.Second):
				t.Fatal("removed leader did not stop")
			}
			select {
			case leading := <-appliedAsLeader:
				if !leading {
					t.Fatal("removed node was not still leader at its removal's apply")
				}
			default:
				t.Fatal("removed node never applied its own fenced removal")
			}
			for i := range size {
				if i == lead || i == down {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				r, err := tc.rawClient(t, tc.endpoints[i]).MemberList(ctx)
				cancel()
				if err != nil {
					t.Fatalf("survivor %d serves no linearizable MemberList within 20 s: %v", i+1, err)
				}
				if len(r.Members) != size-1 {
					t.Fatalf("survivor has %d members, want %d", len(r.Members), size-1)
				}
			}
		})
	}
}

// TestARestartKeepsAnEarlyNoticeUntilItsRemovalReplays is #933's review:
// a start that has yet to replay its own removal gets a learner's notice.
// The learner has no vote, so it is no evidence that the voter left knows
// the commit: the node keeps the notice, replays the removal behind the
// fence (#924), and stops once that voter's notice comes too. Before, the
// learner's notice stopped it at once.
func TestARestartKeepsAnEarlyNoticeUntilItsRemovalReplays(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.members[2].learner = true // voters 1 and 2, learner 3
	n.rn = newTestRawNode(t)
	n.applied, n.recoveredLast, n.recoveredCommit = 8, 10, 10
	n.wal.durableHS = &pb.HardState{Commit: new(uint64(10))}
	n.removalNotice(3)
	if n.stopErr != nil {
		t.Fatalf("a learner's notice stopped a voter before its replay reached its removal: %v", n.stopErr)
	}
	if err := n.storageApply(removalApply(t, n.id)); err != nil {
		t.Fatal(err)
	}
	if n.selfRemoval.apply == nil || n.selfRemoval.ready || n.removed[n.id] {
		t.Fatal("the replayed removal was not fenced, or the learner's notice counted toward its quorum")
	}
	n.removalNotice(2)
	if err := n.resumeSelfRemoval(); err != nil || !n.removed[n.id] || n.selfRemoval.drainBy.IsZero() {
		t.Fatalf("the voter's notice did not release the replayed removal: %v", err)
	}
}

// replayingNode is a voter of members, as a start finds them in its
// checkpoint at index 8, that replays the log it recovered committed up to
// last: it does not lead.
func replayingNode(t *testing.T, members []member, last uint64) *node {
	t.Helper()
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.members = members
	n.rn = newTestRawNode(t)
	n.applied, n.recoveredLast, n.recoveredCommit = 8, last, last
	n.wal.durableHS = &pb.HardState{Commit: new(last)}
	return n
}

// memberChange is entry index, a change of member id of kind typ.
func memberChange(t *testing.T, index uint64, typ pb.ConfChangeType, id uint64) *pb.Entry {
	t.Helper()
	data, err := proto.Marshal(&pb.ConfChange{Type: typ.Enum(), NodeId: new(id), Context: ccContext(0, 0, &member{id: id})})
	if err != nil {
		t.Fatal(err)
	}
	return &pb.Entry{Index: new(index), Term: new(uint64(2)), Type: pb.EntryConfChange.Enum(), Data: data}
}

// #935, first ordering: node 1's checkpoint has voter 1 and learner 3, and
// the log it replays adds voter 2, then removes node 1. The learner's
// notice comes before the replay reaches the add: node 1 must not count
// itself one voter of one and stop, as voter 2 still needs its vote. It
// fences its removal under the voters at the removal, 1 and 2.
func TestAReplayCountsTheVotersAtItsRemoval(t *testing.T) {
	n := replayingNode(t, []member{{id: 1}, {id: 3, learner: true}}, 10)
	n.removalNotice(3)
	if n.stopErr != nil {
		t.Fatalf("a learner's notice stopped node 1 before its replay reached voter 2's add: %v", n.stopErr)
	}
	m := &pb.Message{Entries: []*pb.Entry{memberChange(t, 9, pb.ConfChangeAddNode, 2), memberChange(t, 10, pb.ConfChangeRemoveNode, 1)}}
	if err := n.storageApply(m); err != nil {
		t.Fatal(err)
	}
	if n.selfRemoval.apply == nil || n.selfRemoval.ready || n.selfRemoval.quorum != 2 {
		t.Fatalf("the removal was not fenced under voters 1 and 2 (fenced %v, ready %v, quorum %d)", n.selfRemoval.apply != nil, n.selfRemoval.ready, n.selfRemoval.quorum)
	}
	n.removalNotice(2)
	if !n.selfRemoval.ready {
		t.Fatal("voter 2's notice did not release the removal")
	}
}

// #935, second ordering: a learner replays its own removal, and gets one
// voter's notice of two. No one waits for its vote: it stops, and does
// not fence the removal waiting for the other voter.
func TestAReplayingLearnerStopsOnItsRemoval(t *testing.T) {
	n := replayingNode(t, []member{{id: 1, learner: true}, {id: 2}, {id: 3}}, 10)
	n.removalNotice(2)
	err := n.storageApply(removalApply(t, n.id))
	if !errors.Is(err, ErrRemoved) || n.selfRemoval.apply != nil {
		t.Fatalf("a learner replaying its removal: %v, fenced %v; want it stopped", err, n.selfRemoval.apply != nil)
	}
}

// #935, third ordering: node 1, one of five voters, was down while the
// cluster removed it, then 3, 4 and 5. It starts with its five voters and
// replays no removal of its own; only member 2 is left to tell it. That
// notice stops it: a quorum of its out-of-date voters never comes.
func TestARemovedVoterStopsOnOneNoticeAfterItsReplay(t *testing.T) {
	n := replayingNode(t, []member{{id: 1}, {id: 2}, {id: 3}, {id: 4}, {id: 5}}, 8)
	n.removalNotice(2)
	if !errors.Is(n.stopErr, ErrRemoved) {
		t.Fatal("a voter removed while it was down did not stop on the notice")
	}
}

// #935: a notice that comes during the replay is kept; a replay that ends
// without reaching the node's own removal stops it then.
func TestAReplayWithoutItsRemovalStopsOnTheNoticesKept(t *testing.T) {
	n := replayingNode(t, []member{{id: 1}, {id: 2}, {id: 3}}, 9)
	n.removalNotice(2)
	if n.stopErr != nil {
		t.Fatalf("a notice stopped node 1 during its replay: %v", n.stopErr)
	}
	if err := n.storageApply(&pb.Message{Entries: []*pb.Entry{{Index: new(uint64(9)), Term: new(uint64(2))}}}); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(n.stopErr, ErrRemoved) {
		t.Fatal("a replay that ended without its removal did not stop on the notice kept")
	}
}

// TestARemovedFollowerWaitsForTheLeadersNotice is #950: of two voters, the
// follower learns its removal's commit and applies it while the leader's
// own commit is not durable yet, so the leader has not applied it (#823).
// The follower must not stop: if the leader crashes then, it starts again
// with both voters and needs the follower's vote. It fences the removal
// until the leader, having applied it, says so.
func TestARemovedFollowerWaitsForTheLeadersNotice(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.members = n.members[:2] // voters 1 and 2
	n.rn, n.lead = newTestRawNode(t), 2
	n.applied = 8
	n.wal.durableHS = &pb.HardState{Commit: new(uint64(10))}
	if err := n.storageApply(removalApply(t, n.id)); err != nil {
		t.Fatalf("a removed follower stopped at its removal's apply: %v", err)
	}
	if n.selfRemoval.apply == nil || n.selfRemoval.ready || n.removed[n.id] {
		t.Fatal("a removed follower applied its removal before the leader knew the commit")
	}
	n.removalNotice(2)
	if err := n.resumeSelfRemoval(); err != nil || !n.removed[n.id] || n.selfRemoval.drainBy.IsZero() {
		t.Fatalf("the leader's notice did not release the follower's removal: %v", err)
	}
}

// TestAFencedFollowerCanCampaign is #950's seed 6: a follower whose removal
// is committed and fenced must still be able to lead. Raft refuses a
// campaign while a committed change is not applied; the fence tells Raft
// the apply is done (leaveApplied), and Raft keeps the node among the
// voters until the removal's apply.
func TestAFencedFollowerCanCampaign(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.members = n.members[:2] // voters 1 and 2
	ms := raft.NewMemoryStorage()
	if err := ms.ApplySnapshot(&pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: new(uint64(1)), Term: new(uint64(1)), ConfState: &pb.ConfState{Voters: []uint64{1, 2}}}}); err != nil {
		t.Fatal(err)
	}
	removal := memberChange(t, 2, pb.ConfChangeRemoveNode, n.id)
	removal.Term = new(uint64(1))
	if err := ms.Append([]*pb.Entry{removal}); err != nil {
		t.Fatal(err)
	}
	if err := ms.SetHardState(&pb.HardState{Term: new(uint64(1)), Commit: new(uint64(2))}); err != nil {
		t.Fatal(err)
	}
	cfg := raftConfig(n.id, ms, sizeFor(0), 2)
	cfg.Applied = 1
	rn, err := raft.NewRawNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.rn, n.applied = rn, 1
	n.wal.durableHS = &pb.HardState{Commit: new(uint64(2))}
	var apply *pb.Message
	for _, m := range rn.Ready().Messages {
		if m.GetTo() == raft.LocalApplyThread {
			apply = m
		}
	}
	if apply == nil || len(apply.GetEntries()) != 1 {
		t.Fatal("Raft handed no apply of the removal")
	}
	if err := n.storageApply(apply); err != nil || n.selfRemoval.apply == nil {
		t.Fatalf("the removal was not fenced: %v", err)
	}
	if err := rn.Campaign(); err != nil {
		t.Fatal(err)
	}
	if st := rn.BasicStatus().RaftState; st != raft.StatePreCandidate {
		t.Fatalf("a fenced follower could not campaign: %v", st)
	}
}

// TestAReplayKeepsNoticesUpToItsOwnLoggedRemoval is #992's review of #935:
// voters 1 and 2 and learner 3. Node 1 logged its own removal at 2 and
// crashed before its commit of it was durable, so it starts at commit 1.
// The learner, which applied the removal, tells it so: node 1 must keep
// the notice until its replay reaches the removal, which voter 2 may not
// know yet, and fence it there. Stopped at the recovered commit, it left
// voter 2 waiting for its vote.
func TestAReplayKeepsNoticesUpToItsOwnLoggedRemoval(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.members[2].learner = true // voters 1 and 2, learner 3
	n.rn = newTestRawNode(t)
	l := n.storage.log.(*memLog)
	for _, e := range []*pb.Entry{{Index: new(uint64(1)), Term: new(uint64(2))}, memberChange(t, 2, pb.ConfChangeRemoveNode, n.id)} {
		if err := n.storage.append([]*pb.Entry{e}, []int64{addRecord(l, e)}); err != nil {
			t.Fatal(err)
		}
	}
	n.commit, n.applied, n.recoveredLast, n.recoveredCommit = 1, 0, 2, 1
	if index, voters, learner := n.pendingRemoval(); index != 2 || !slices.Equal(voters, []uint64{1, 2}) || learner {
		t.Errorf("the pending removal is at %d with voters %v, learner %v; want node 1's own at 2 with voters 1 and 2", index, voters, learner)
	}
	n.applied = 1
	n.removalNotice(3)
	if n.stopErr != nil {
		t.Fatalf("a learner's notice stopped node 1 at its recovered commit, below its own logged removal: %v", n.stopErr)
	}
	n.wal.durableHS = &pb.HardState{Commit: new(uint64(2))}
	if err := n.storageApply(&pb.Message{Entries: []*pb.Entry{memberChange(t, 2, pb.ConfChangeRemoveNode, n.id)}}); err != nil || n.selfRemoval.apply == nil {
		t.Fatalf("the removal was not fenced once its commit came again: %v", err)
	}
}

// TestAReplayStopsOnTheNoticesOfAQuorum is #992's TestSelfRemovalOneVoterMembership
// seed 11: of voters 1 and 2, node 1 logged its own removal at 2 and
// starts at commit 1. Voter 2 applied the removal, so it refuses node 1
// and never commits it again for it: voter 2's notice, a quorum with node
// 1's own, stops node 1 before its replay reaches the removal, as it
// would release the fence there.
func TestAReplayStopsOnTheNoticesOfAQuorum(t *testing.T) {
	n := replayingNode(t, []member{{id: 1}, {id: 2}}, 1)
	n.applied = 1
	logEntries(t, n, memberChange(t, 2, pb.ConfChangeRemoveNode, n.id))
	n.removalNotice(2)
	if !errors.Is(n.stopErr, ErrRemoved) {
		t.Fatal("the notice of voter 2, which applied node 1's removal, did not stop node 1 before its replay reached it")
	}
}

// fencedOfFive is node 1, the leader of old voters 1 to 5, with its own
// removal fenced.
func fencedOfFive(t *testing.T) *node {
	t.Helper()
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.members = append(n.members, member{id: 4}, member{id: 5})
	n.rn, n.lead = newTestRawNode(t), n.id
	if err := n.storageApply(removalApply(t, n.id)); err != nil || n.selfRemoval.apply == nil {
		t.Fatalf("the removal was not fenced: %v", err)
	}
	return n
}

// notifier is member id, which applied the removal of removed.
func notifier(t *testing.T, id uint64, removed ...uint64) *node {
	t.Helper()
	m, _ := testNode(t)
	m.id, m.removed = id, map[uint64]bool{}
	for _, r := range removed {
		m.removed[r] = true
	}
	return m
}

// feed hands node n the bytes b on outgoing peer connection v, in pieces
// cut at the offsets cuts, as reads may take them.
func feed(n *node, v *peerOut, b []byte, cuts ...int) {
	if v.pt == nil {
		v.pt = make([]byte, 1<<16)
	}
	at := 0
	for _, c := range append(cuts, len(b)) {
		v.pw += copy(v.pt[v.pw:], b[at:c])
		at = c
		n.noticeIn(v)
	}
}

// TestAFencedRemovalEndsOnANoticeOfItsOldVotersRemoval is #994: of five
// voters, node 1's removal commits while it is cut off from 3, 4 and 5,
// and the cluster then removes those too. Only voter 2 is left to send its
// notice, and a quorum of the five old voters' own notices never comes.
// Voter 2's notice names 3, 4 and 5 as removed: removed after node 1, they
// need its vote no more, and count with voter 2 and node 1 itself. Node 1
// ends, with no timeout.
func TestAFencedRemovalEndsOnANoticeOfItsOldVotersRemoval(t *testing.T) {
	n := fencedOfFive(t)
	b := notifier(t, 2, 1, 3, 4, 5).noticeBytes(1)
	feed(n, &peerOut{peer: 2}, b, 16, 30)
	if err := n.resumeSelfRemoval(); err != nil || !n.removed[n.id] || n.selfRemoval.drainBy.IsZero() {
		t.Fatalf("node 1 stayed fenced after voter 2's notice named old voters 3, 4 and 5 removed: %v", err)
	}
}

// TestANoticeCountsNoMoreThanItProves checks the IDs a notice names: one
// removed before node 1's removal (6, no voter then), one never a member
// (9), node 1 itself, and the sender again prove no other old voter's
// consent: voter 2's notice and node 1's own make 2 of 5. A notice that
// names old voter 3 removed makes 3.
func TestANoticeCountsNoMoreThanItProves(t *testing.T) {
	n := fencedOfFive(t)
	feed(n, &peerOut{peer: 2}, notifier(t, 2, 6, 9, 1, 2).noticeBytes(1))
	if n.selfRemoval.ready {
		t.Fatal("IDs that were no other old voter at node 1's removal counted toward its quorum")
	}
	feed(n, &peerOut{peer: 2}, notifier(t, 2, 3).noticeBytes(1))
	if !n.selfRemoval.ready {
		t.Fatal("voter 3's removal, voter 2's notice and node 1's own did not make a quorum of 5")
	}
}

// TestANoticeWithoutItsListCountsAsBefore checks a notice from a member
// from before #994: its 16 bytes, then the connection closes. It counts
// for its sender as soon as they are in, as before; the list it never
// sends is not waited for.
func TestANoticeWithoutItsListCountsAsBefore(t *testing.T) {
	n := fencedOfFive(t)
	feed(n, &peerOut{peer: 2}, notifier(t, 2, 3, 4).noticeBytes(1)[:16], 8)
	if !n.selfRemoval.notices[2] || n.selfRemoval.notices[3] || n.selfRemoval.ready {
		t.Fatalf("a notice without its list counted as %v", n.selfRemoval.notices)
	}
	feed(n, &peerOut{peer: 3}, notifier(t, 3).noticeBytes(1)[:16])
	if !n.selfRemoval.ready {
		t.Fatal("two old voters' notices without lists and node 1's own did not make a quorum of 5")
	}
}

// oldNoticeIn is how a node from before #994 (#957's) reads its outgoing
// peer connection, kept to check what it makes of the extended notice: it
// returns the sender of the notice it counts, if any, and where it leaves
// its read position.
func oldNoticeIn(pt []byte, pr, pw int) (from uint64, counted bool, next int) {
	if pw-pr < 16 {
		return 0, false, pr
	}
	if binary.LittleEndian.Uint64(pt[pr:]) == removedNotice {
		from, counted = binary.LittleEndian.Uint64(pt[pr+8:]), true
	}
	return from, counted, pw
}

// TestAnOldReceiverReadsTheExtendedNoticeAsBefore feeds a node from before
// #994 the extended notice, in two pieces and in three, cut at every
// byte: it counts exactly one notice, from its sender, whatever the cuts,
// and drops the list. Its first 16 bytes are the old notice. A piece that
// starts at byte 16 starts with the count, which never reads as the
// notice: it is at most noticeMaxRemoved. One that starts elsewhere reads
// its first word across the count and IDs, which reads as the notice only
// if an ID's bytes make the magic, as none here do.
func TestAnOldReceiverReadsTheExtendedNoticeAsBefore(t *testing.T) {
	b := notifier(t, 2, 1, 3, 4, 5).noticeBytes(1)
	if len(b) != 16+8+4*8 || binary.LittleEndian.Uint64(b[16:]) != 4 || binary.LittleEndian.Uint64(b[24:]) != 1 {
		t.Fatalf("the notice of member 2 with 4 removed is %x", b)
	}
	// In two pieces and in three, cut at every pair of bytes: the old
	// reader takes 16 bytes, drops what else is in, and reads the next
	// piece's first word, a count or list IDs, as a notice only if it is
	// the magic, which a count (at most noticeMaxRemoved) never is, nor an
	// ID here.
	for cut := 0; cut <= len(b); cut++ {
		for cut2 := cut; cut2 <= len(b); cut2++ {
			pt := make([]byte, len(b))
			var froms []uint64
			pr, pw := 0, 0
			for _, piece := range [][]byte{b[:cut], b[cut:cut2], b[cut2:]} {
				pw += copy(pt[pw:], piece)
				from, counted, next := oldNoticeIn(pt, pr, pw)
				if counted {
					froms = append(froms, from)
				}
				pr = next
			}
			if len(froms) != 1 || froms[0] != 2 {
				t.Fatalf("cut at %d and %d, an old receiver counted notices from %v; want one from member 2", cut, cut2, froms)
			}
		}
	}
}

// TestAReplayDoesNotCountANoticesList is #1006's review: voters 1, 2, 3, 4
// and 7. Node 1 logged its own removal and crashed before replicating it;
// the cluster then removed 7, and node 1 at another index, under voters 1
// to 4. Node 1 restarts with replay voters {1, 2, 3, 4, 7} from its
// logged removal, which never commits. Voter 2's notice lists 1 and 7: 7
// was removed before node 1 in the committed history, so it proves no
// consent. Counted, node 1 stopped on 3 of 5, while voter 3, with the
// longer tail and not the commit, still needed its vote. Only a fenced
// removal counts a list.
func TestAReplayDoesNotCountANoticesList(t *testing.T) {
	n := replayingNode(t, []member{{id: 1}, {id: 2}, {id: 3}, {id: 4}, {id: 7}}, 9)
	logEntries(t, n, memberChange(t, 10, pb.ConfChangeRemoveNode, n.id))
	if index, voters, _ := n.pendingRemoval(); index != 10 || len(voters) != 5 {
		t.Fatalf("the pending removal is at %d with voters %v, want node 1's own at 10 with voters 1, 2, 3, 4 and 7", index, voters)
	}
	feed(n, &peerOut{peer: 2}, notifier(t, 2, 1, 7).noticeBytes(1))
	// The replay's next apply looks at the notices kept again, the list's
	// among them if it counted.
	n.stopOnNotices()
	if n.stopErr != nil {
		t.Fatalf("a list naming voter 7, removed before node 1 in the committed history, stopped node 1 during its replay: %v", n.stopErr)
	}
}

// TestAFencedFollowerEndsOnALaterMembersNotice is #1075's two-voter case
// (Opus's on #992): of old voters 1 and 2, node 1 is a follower whose
// removal it fenced while cut off from voter 2. The cluster then added 4
// and removed 2, and 2 left on 4's notice. Only member 4, no old voter, is
// left to tell node 1: its notice names 1 and 2 as removed. Old voter 2,
// removed after node 1, needs its vote no more, and counts with node 1
// itself: node 1 ends. Ignoring the list, it stayed fenced for good.
func TestAFencedFollowerEndsOnALaterMembersNotice(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.members = n.members[:2] // voters 1 and 2
	n.rn, n.lead = newTestRawNode(t), 2
	n.applied = 8
	n.wal.durableHS = &pb.HardState{Commit: new(uint64(10))}
	if err := n.storageApply(removalApply(t, n.id)); err != nil || n.selfRemoval.apply == nil {
		t.Fatalf("the follower's removal was not fenced: %v", err)
	}
	feed(n, &peerOut{peer: 4}, notifier(t, 4, 1, 2).noticeBytes(1))
	if err := n.resumeSelfRemoval(); err != nil || !n.removed[n.id] || n.selfRemoval.drainBy.IsZero() {
		t.Fatalf("node 1 stayed fenced after member 4's notice named old voter 2 removed: %v", err)
	}
}
