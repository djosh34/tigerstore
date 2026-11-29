package wl

import (
	"encoding/binary"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// A follower sends its batch to no peer that takes less than it is sent,
// as it sends no append there: the leader's append carries the batch.
// Sent regardless, one slow peer's batches piled up past the backlog
// sizes.worst counts for it (#781).
func TestASlowPeerGetsNoBatch(t *testing.T) {
	n, _ := testNode(t)
	n.sizes = sizeFor(256 << 20)
	n.lead = 9
	peer := func() *peerOut {
		return &peerOut{sock: *newSock(&handoff{fd: -1, plain: true}, &counters{})}
	}
	slow, fast := peer(), peer()
	n.peersOut = map[uint64]*peerOut{2: slow, 3: fast}
	backlog := n.sizes.peerBacklog(len(n.peersOut))
	slow.out = make([]byte, backlog+1) // unsent: the peer reads nothing
	data := make([]byte, 64<<10)
	binary.LittleEndian.PutUint64(data[4:], 1)
	for range 16 {
		n.sendBatch(data)
	}
	if got := int64(len(slow.out)); got != backlog+1 {
		t.Fatalf("a peer %d bytes behind, past its backlog of %d, was sent %d bytes of batches", backlog+1, backlog, got-backlog-1)
	}
	if len(fast.out) < 16*len(data) {
		t.Fatalf("a peer that reads was sent %d bytes of 16 batches of %d", len(fast.out), len(data))
	}
}

// A follower proposes nothing to a leader that takes less than it is
// sent, as it sends it no batch: its proposals, each a turn's batch of up
// to the request limit, piled up in the connection's send buffer past
// the backlog sizes.worst counts for it, on a slow link to the leader
// (#1007's review). The batch is refused as busy, and its room freed.
func TestASlowLeaderGetsNoProposal(t *testing.T) {
	n := leaseNode(t)
	n.sizes = sizeFor(256 << 20)
	ms := raft.NewMemoryStorage()
	snap := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: new(uint64(1)), Term: new(uint64(1)), ConfState: &pb.ConfState{Voters: []uint64{n.id, 9}}}}
	if err := ms.ApplySnapshot(snap); err != nil {
		t.Fatal(err)
	}
	rn, err := raft.NewRawNode(raftConfig(n.id, ms, n.sizes, 2))
	if err != nil {
		t.Fatal(err)
	}
	if err := rn.Step(&pb.Message{Type: pb.MessageType_MsgHeartbeat.Enum(), From: new(uint64(9)), To: new(n.id), Term: new(uint64(2))}); err != nil {
		t.Fatal(err)
	}
	if rn.Status().Lead != 9 {
		t.Fatalf("the follower's leader is %d, want 9", rn.Status().Lead)
	}
	n.rn, n.lead = rn, 9
	leader := &peerOut{sock: *newSock(&handoff{fd: -1, plain: true}, &counters{})}
	n.peersOut = map[uint64]*peerOut{9: leader}
	backlog := n.sizes.peerBacklog(len(n.peersOut))
	leader.out = make([]byte, backlog+1) // unsent: the leader reads nothing
	value := make([]byte, 64<<10)
	for i := range 16 {
		n.addOp(handle(i+1), kPut, putReqOf("/k", value))
		n.proposeBatch(time.Now())
		if rn.HasReady() {
			for _, m := range rn.Ready().Messages {
				if m.GetTo() == 9 && m.GetType() == pb.MessageType_MsgProp {
					n.sendPeer(m)
				}
			}
		}
	}
	if got := int64(len(leader.out)); got != backlog+1 {
		t.Fatalf("a leader %d bytes behind, past its backlog of %d, was sent %d bytes of proposals", backlog+1, backlog, got-backlog-1)
	}
	if n.ringPledged != 0 {
		t.Fatalf("the refused batches kept %d bytes of the ring pledged", n.ringPledged)
	}
}
