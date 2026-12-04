package wl

import (
	"crypto/tls"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// fencedCampaign is node 1, of voters 1, 2 and 3, fenced at its own
// removal at 2, whose log holds after it the entries in rest, from 3 on:
// it campaigns, and its pre-vote to peer 2 goes through sendPeer. Peer 2
// is old leader A after a slow restart, at commit 1, with node 1's removal
// logged but not applied: Raft's members still hold node 1. fencedCampaign
// reports whether sendPeer sent the pre-vote, and, if so, whether A
// granted it.
func fencedCampaign(t *testing.T, rest ...*pb.Entry) (sent, granted bool) {
	t.Helper()
	wr, err := newDir(tls.TLS_AES_128_GCM_SHA256, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	n, _ := testNode(t)
	n.now = time.Now()
	p := &peerOut{sock: *newSock(&handoff{fd: -1, wr: wr}, &counters{}), peer: 2}
	n.peersOut = map[uint64]*peerOut{2: p}
	removal := memberChange(t, 2, pb.ConfChangeRemoveNode, n.id)
	removal.Term = new(uint64(1))
	logEntries(t, n, append([]*pb.Entry{removal}, rest...)...)
	n.selfRemoval = selfRemoval{apply: &pb.Message{}, change: &pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(n.id)}, index: 2, quorum: 2, notices: map[uint64]bool{1: true, 2: false, 3: false}}
	newRaft := func(id uint64, ents []*pb.Entry, term, commit uint64) (*raft.RawNode, *raft.MemoryStorage) {
		ms := raft.NewMemoryStorage()
		snap := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: new(uint64(1)), Term: new(uint64(1)), ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}}}
		if err := ms.ApplySnapshot(snap); err != nil {
			t.Fatal(err)
		}
		if err := ms.Append(ents); err != nil {
			t.Fatal(err)
		}
		if err := ms.SetHardState(&pb.HardState{Term: new(term), Commit: new(commit)}); err != nil {
			t.Fatal(err)
		}
		cfg := raftConfig(id, ms, sizeFor(0), 3)
		cfg.Applied = commit
		rn, err := raft.NewRawNode(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return rn, ms
	}
	last := rest[len(rest)-1]
	var fms *raft.MemoryStorage
	n.rn, fms = newRaft(n.id, append([]*pb.Entry{removal}, rest...), last.GetTerm(), 2)
	a, _ := newRaft(2, []*pb.Entry{removal}, 1, 1)
	if err := n.rn.Campaign(); err != nil {
		t.Fatal(err)
	}
	for n.rn.HasReady() {
		rd := n.rn.Ready()
		for _, m := range rd.Messages {
			switch {
			case m.GetTo() == raft.LocalAppendThread:
				if err := fms.Append(m.GetEntries()); err != nil {
					t.Fatal(err)
				}
			case m.GetTo() == 2 && m.GetType() == pb.MsgPreVote:
				before := len(p.out)
				n.sendPeer(m)
				if len(p.out) == before {
					continue
				}
				sent = true
				if err := a.Step(m); err != nil {
					t.Fatal(err)
				}
				// A's answer goes out after its append (AsyncStorageWrites).
				for _, am := range a.Ready().Messages {
					for _, r := range append([]*pb.Message{am}, am.GetResponses()...) {
						if r.GetType() == pb.MsgPreVoteResp && r.GetTo() == n.id {
							granted = !r.GetReject()
						}
					}
				}
			}
			for _, r := range m.GetResponses() {
				_ = n.rn.Step(r)
			}
		}
	}
	return sent, granted
}

// #992's review (Opus's 2): a fenced node keeps taking appends from a
// leader of the old voters, so its log may hold a later change of members
// (C2, here the add of 4 at 3) past its own removal at 2, and entries
// after it. Old leader A, restarted slowly and not past the removal yet,
// grants it the vote, its log being as new as A's: a node that led then
// could commit with A under the old voters, while the voters of C2 commit
// without them. Fenced past a change, the node sends no vote.
func TestAFencedNodeWithALaterChangeInItsLogSendsNoVote(t *testing.T) {
	add := memberChangeOf(t, 3, pb.ConfChangeAddNode, &member{id: 4})
	add.Term = new(uint64(1))
	sent, granted := fencedCampaign(t, add, &pb.Entry{Index: new(uint64(4)), Term: new(uint64(2))})
	if sent {
		t.Fatalf("a fenced node with a later change of members in its log sent its pre-vote to old leader A, granted %v", granted)
	}
}

// #950's shape, which the fence lets campaign: past the node's removal
// its log holds a write, no change of members. Its pre-vote goes out.
func TestAFencedNodeWithNoLaterChangeStillCampaigns(t *testing.T) {
	sent, _ := fencedCampaign(t, &pb.Entry{Index: new(uint64(3)), Term: new(uint64(2))})
	if !sent {
		t.Fatal("a fenced node with only a write past its removal sent no pre-vote")
	}
}

// #992's re-check (Opus): the fenced node's answers count as much as its
// own campaign. Node 1 is fenced at its removal at 2. Old leader X (peer
// 2), restarted with the removal and C2 (the add of 4, at 3) logged and
// its commit at 1, asks for its pre-vote: node 1, with no change past its
// removal yet, grants it, as #950's shape needs. X, winning, appends C2
// and an entry of its term to node 1. From then on node 1 sends nothing:
// an ack of the entry past C2 would let X commit with it under the old
// voters, while C2's voters commit their own, and a heartbeat's answer
// would count toward X's reads.
func TestAFencedNodeAcksNothingPastALaterChange(t *testing.T) {
	wr, err := newDir(tls.TLS_AES_128_GCM_SHA256, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	n, l := testNode(t)
	n.now = time.Now()
	p := &peerOut{sock: *newSock(&handoff{fd: -1, wr: wr}, &counters{}), peer: 2}
	n.peersOut = map[uint64]*peerOut{2: p}
	removal := memberChange(t, 2, pb.ConfChangeRemoveNode, n.id)
	removal.Term = new(uint64(1))
	logEntries(t, n, removal)
	n.selfRemoval = selfRemoval{apply: &pb.Message{}, change: &pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(n.id)}, index: 2, quorum: 2, notices: map[uint64]bool{1: true, 2: false, 3: false}}
	ms := raft.NewMemoryStorage()
	snap := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: new(uint64(1)), Term: new(uint64(1)), ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}}}
	if err := ms.ApplySnapshot(snap); err != nil {
		t.Fatal(err)
	}
	if err := ms.Append([]*pb.Entry{removal}); err != nil {
		t.Fatal(err)
	}
	if err := ms.SetHardState(&pb.HardState{Term: new(uint64(1)), Commit: new(uint64(2))}); err != nil {
		t.Fatal(err)
	}
	cfg := raftConfig(n.id, ms, sizeFor(0), 3)
	cfg.Applied = 2
	if n.rn, err = raft.NewRawNode(cfg); err != nil {
		t.Fatal(err)
	}
	// step steps m into node 1's Raft, takes its Ready as the node does,
	// its appends into the storage too, and reports which answers of kind
	// typ to X went out through sendPeer, and which were held back.
	step := func(m *pb.Message, typ pb.MessageType) (sent, held int) {
		t.Helper()
		if err := n.rn.Step(m); err != nil {
			t.Fatal(err)
		}
		for n.rn.HasReady() {
			for _, rm := range n.rn.Ready().Messages {
				if rm.GetTo() == raft.LocalAppendThread {
					if err := ms.Append(rm.GetEntries()); err != nil {
						t.Fatal(err)
					}
					for _, e := range rm.GetEntries() {
						if err := n.storage.append([]*pb.Entry{e}, []int64{addRecord(l, e)}); err != nil {
							t.Fatal(err)
						}
					}
				}
				for _, r := range append([]*pb.Message{rm}, rm.GetResponses()...) {
					switch {
					case r.GetTo() == 2 && r.GetType() == typ:
						before := len(p.out)
						n.sendPeer(r)
						if len(p.out) > before {
							sent++
						} else {
							held++
						}
					case r.GetTo() == n.id:
						_ = n.rn.Step(r)
					}
				}
			}
		}
		return sent, held
	}
	if sent, _ := step(&pb.Message{Type: pb.MsgPreVote.Enum(), From: new(uint64(2)), To: new(n.id), Term: new(uint64(3)), LogTerm: new(uint64(2)), Index: new(uint64(3))}, pb.MsgPreVoteResp); sent != 1 {
		t.Fatalf("node 1, fenced with no change past its removal, sent %d answers to X's pre-vote, want its grant", sent)
	}
	c2 := memberChangeOf(t, 3, pb.ConfChangeAddNode, &member{id: 4})
	app := &pb.Message{
		Type: pb.MsgApp.Enum(), From: new(uint64(2)), To: new(n.id), Term: new(uint64(3)), LogTerm: new(uint64(1)), Index: new(uint64(2)), Commit: new(uint64(1)),
		Entries: []*pb.Entry{c2, {Index: new(uint64(4)), Term: new(uint64(3))}},
	}
	if sent, held := step(app, pb.MsgAppResp); sent != 0 || held == 0 {
		t.Fatalf("node 1, fenced with C2 now in its log, sent %d acks of X's append of C2 and an entry of X's term (%d held back), want none sent", sent, held)
	}
	if sent, held := step(&pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(2)), To: new(n.id), Term: new(uint64(3)), Commit: new(uint64(1))}, pb.MsgHeartbeatResp); sent != 0 || held == 0 {
		t.Fatalf("node 1, fenced with C2 in its log, sent %d answers to X's heartbeat (%d held back), want none sent", sent, held)
	}
}

// #992's second re-check (Opus): once its notices released the fence, the
// node drains its replies for up to ten ticks, its removal applied. With
// a change of members past the removal in its log, it stays as silent as
// while fenced: an old leader of the old voters still dials it then.
func TestADrainingNodeWithALaterChangeSendsNothing(t *testing.T) {
	wr, err := newDir(tls.TLS_AES_128_GCM_SHA256, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	n, _ := testNode(t)
	n.now = time.Now()
	p := &peerOut{sock: *newSock(&handoff{fd: -1, wr: wr}, &counters{}), peer: 2}
	n.peersOut = map[uint64]*peerOut{2: p}
	removal := memberChange(t, 2, pb.ConfChangeRemoveNode, n.id)
	logEntries(t, n, removal, memberChangeOf(t, 3, pb.ConfChangeAddNode, &member{id: 4}))
	// The removal applied, as resumeSelfRemoval leaves it.
	n.storage.confsApplied(2)
	n.selfRemoval = selfRemoval{drainBy: n.now.Add(10 * tickEvery)}
	for _, typ := range []pb.MessageType{pb.MsgAppResp, pb.MsgVoteResp, pb.MsgPreVoteResp, pb.MsgHeartbeatResp} {
		before := len(p.out)
		n.sendPeer(&pb.Message{Type: typ.Enum(), From: new(n.id), To: new(uint64(2)), Term: new(uint64(3)), Index: new(uint64(4))})
		if len(p.out) > before {
			t.Fatalf("a draining node with a later change in its log sent a %v to an old leader", typ)
		}
	}
	// With none past its removal, it answers as before.
	n.storage.confsApplied(3)
	before := len(p.out)
	n.sendPeer(&pb.Message{Type: pb.MsgAppResp.Enum(), From: new(n.id), To: new(uint64(2)), Term: new(uint64(3)), Index: new(uint64(4))})
	if len(p.out) == before {
		t.Fatal("a draining node with no later change in its log sent no answer")
	}
}
