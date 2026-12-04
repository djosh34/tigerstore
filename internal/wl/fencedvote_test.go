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
