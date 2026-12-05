package wl

import (
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// fencedWinner gives n a Raft of voters 1, 2 and 3 whose log ends at node
// 1's own removal, at 2, which the node fenced and told Raft it applied
// (leaveApplied). It campaigns and wins with voter 2's votes, in a turn
// whose Ready the node has yet to take: n.lead is not set yet. It returns
// the storage and the index of Raft's last entry once it leads.
func fencedWinner(t *testing.T, n *node) (*raft.MemoryStorage, uint64) {
	t.Helper()
	ms := raft.NewMemoryStorage()
	snap := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: new(uint64(1)), Term: new(uint64(1)), ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}}}
	if err := ms.ApplySnapshot(snap); err != nil {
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
	cfg := raftConfig(n.id, ms, sizeFor(0), 3)
	cfg.Applied = 2
	rn, err := raft.NewRawNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.rn = rn
	n.applied, n.commit = 2, 2
	n.selfRemoval = selfRemoval{apply: &pb.Message{}, change: &pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(n.id)}, index: 2, quorum: 2, notices: map[uint64]bool{1: true, 2: false, 3: false}}
	if err := rn.Campaign(); err != nil {
		t.Fatal(err)
	}
	logOps(t, n, ms)
	for _, typ := range []pb.MessageType{pb.MsgPreVoteResp, pb.MsgVoteResp} {
		term := rn.BasicStatus().GetTerm()
		if typ == pb.MsgPreVoteResp {
			term++
		}
		if err := rn.Step(&pb.Message{Type: typ.Enum(), From: new(uint64(2)), To: new(n.id), Term: new(term)}); err != nil {
			t.Fatal(err)
		}
		logOps(t, n, ms)
	}
	if st := rn.BasicStatus(); st.RaftState != raft.StateLeader || n.lead != 0 {
		t.Fatalf("the fenced node's Raft is %v with n.lead %d, want it leading in a turn the node has yet to see", st.RaftState, n.lead)
	}
	last, err := ms.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	return ms, last
}

// #992's review (Astra's 1): a fenced node that wins an election takes no
// membership change, neither one a follower forwards nor a client's,
// though Raft would take it: the leader's pendingConfIndex is its last
// index, its own removal, which leaveApplied told Raft is applied, and in
// the turn it wins confBlocked does not know it leads. Taken, a removal of
// voter 3 commits with node 1 and voter 2, not the quorum of 2 and 3 the
// cluster has once node 1's removal applied.
func TestAFencedNodeThatWinsTakesNoMembershipChange(t *testing.T) {
	t.Run("forwarded", func(t *testing.T) {
		n := gateNode(t)
		n.st, _ = newTestStore(t)
		t.Cleanup(func() { _ = n.st.close() })
		ms, last := fencedWinner(t, n)
		prop := &pb.Message{Type: pb.MsgProp.Enum(), From: new(uint64(2)), To: new(n.id), Entries: []*pb.Entry{memberChange(t, 0, pb.ConfChangeRemoveNode, 3)}}
		prop.Entries[0].Index, prop.Entries[0].Term = nil, nil
		n.proposeConfChange(prop, n.now)
		logOps(t, n, ms)
		if got, _ := ms.LastIndex(); got != last {
			t.Fatalf("a fenced leader took a forwarded removal of voter 3: its log went from %d to %d", last, got)
		}
	})
	t.Run("a client's", func(t *testing.T) {
		n, c, s, _, _ := promoteNode(t)
		ms, last := fencedWinner(t, n)
		s.kind = kMemberRemove
		msg, err := proto.Marshal(&etcdserverpb.MemberRemoveRequest{ID: 3})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.memberRequest(c, s, msg); err != nil {
			t.Fatal(err)
		}
		logOps(t, n, ms)
		if got, _ := ms.LastIndex(); got != last || len(n.memberReqs) != 0 {
			t.Fatalf("a fenced leader took a client's removal of voter 3: its log went from %d to %d, %d requests proposed", last, got, len(n.memberReqs))
		}
	})
}
