package wl

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// selfRemoval retains the already-owned LocalApply message until the old
// configuration has confirmed its committed removal. No later apply may pass
// this prefix, and Raft retains its ordinary apply/compaction ownership.
// After confirmation, the loop drains output before closing the sockets.
type selfRemoval struct {
	apply      *pb.Message
	change     *pb.ConfChange // parsed before the apply prefix's buffers can be released
	index, seq uint64
	offset     int
	asked      time.Time
	ready      bool
	// Before local apply, notices retains evidence from known members.
	// At the barrier it is filtered to old voters; false means not yet acknowledged.
	notices map[uint64]bool
	quorum  int
	drainBy time.Time
}

// testSelfRemovalApply observes only the fenced removal, immediately before apply.
var testSelfRemovalApply atomic.Pointer[func(n *node)]

// deferSelfRemoval fences the apply of our own removal, at entry offset of
// m, on a voter: until the apply, Raft still counts it among the voters,
// and the survivors may not know the commit. A leader may be the only one
// to know it (#922), and so may a start that replays the removal, which
// may have led when it went down (#924). A follower that learned the
// commit may see the leader crash before the leader's own commit is
// durable, which its apply waits for (#823): the leader restarts with the
// node among its voters (TestSelfRemovalOneVoterMembership seed 6, #950).
// Stopped at once, each left a survivor waiting for its vote, as etcd's
// does. A learner at the removal has no vote to wait for, and stops (#935).
func (n *node) deferSelfRemoval(m *pb.Message, offset int, cc *pb.ConfChange) bool {
	if cc.GetType() != pb.ConfChangeRemoveNode || cc.GetNodeId() != n.id || n.voters() < 2 {
		return false
	}
	if i := n.memberAt(n.id); i < 0 || n.members[i].learner {
		return false
	}
	if _, _, _, err := parseCCContext(cc.GetContext()); err != nil {
		return false // Preserve applyConfChange's ordinary corruption error.
	}
	early := n.selfRemoval.notices
	n.selfRemoval = selfRemoval{apply: m, change: cc, offset: offset, index: m.Entries[offset].GetIndex(), quorum: n.voters()/2 + 1}
	n.selfRemoval.notices = make(map[uint64]bool, n.voters())
	for _, member := range n.members {
		if !member.learner {
			n.selfRemoval.notices[member.id] = member.id == n.id || early[member.id]
		}
	}
	n.selfRemovalNotice(n.id)
	n.askSelfRemovalRead()
	n.leaveApplied(m)
	return true
}

// leaveApplied tells Raft the apply m, of a node whose removal is fenced,
// is done, though the removal waits for its quorum and what follows it is
// never applied: the node leaves. Raft refuses a campaign while a change
// it committed is not applied (hasUnappliedConfChanges). A fenced node
// whose log is the newest is the only one that can lead, and a survivor
// needs it to, to learn the removal's commit: the leader that removed it
// may have lost its commit and its log's tail to a crash (seed 6, #950).
// Raft's members keep the node until the removal's apply
// (resumeSelfRemoval), so it campaigns and counts votes under the old
// voters. Only members that did not apply the removal talk to it: one that
// did refuses its connections (mayPeer) and sends the notice instead.
func (n *node) leaveApplied(m *pb.Message) {
	for _, r := range m.Responses {
		_ = n.rn.Step(r)
	}
}

func (n *node) askSelfRemovalRead() {
	r := &n.selfRemoval
	n.readSeq++
	r.seq, r.asked = n.readSeq, n.now
	var ctx [8]byte
	binary.BigEndian.PutUint64(ctx[:], r.seq)
	// Ask before ApplyConfChange to keep publishing the removal's commit
	// under the old configuration. A ReadIndex answer alone does NOT prove
	// the respondents know that commit: Raft caps each heartbeat's commit
	// at that follower's match index. Only explicit removal notices count.
	n.stats.readIndex++
	n.rn.ReadIndex(ctx[:])
}

func (n *node) retrySelfRemovalRead() {
	if r := &n.selfRemoval; r.apply != nil && !r.ready && n.now.Sub(r.asked) > 5*tickEvery {
		n.askSelfRemovalRead()
	}
}

func (n *node) selfRemovalRead(seq, _ uint64) bool {
	r := &n.selfRemoval
	if r.apply == nil || seq != r.seq {
		return false
	}
	// Even an answer in the original term at the removal index proves
	// leadership, not each respondent's commit knowledge. Consume it but
	// leave the barrier to distinct old voters' explicit removal notices.
	return true
}

// removalNotice never lets a transport notice stop a leader before its
// own removal applies, and a fenced leader, even if it steps down, must
// finish its quorum and reply drain. Another node stops on it
// (stopOnNotices).
func (n *node) removalNotice(id uint64) {
	n.selfRemovalNotice(id)
	n.stopOnNotices()
}

// replayEnd is where a start's replay of its log ends, for the notices it
// keeps (stopOnNotices): the commit it recovered, or, past it, the node's
// own removal if the log's tail holds one, with the voters at that
// removal. A node may crash after it logged its removal and before it
// synced the commit, which another member may already know (#823's
// window): stopped on a learner's notice at the recovered commit, it left
// a survivor waiting for its vote (#992's review). A tail with no removal
// of its own may never be committed for it, as a voter's that was removed
// while it was down. The voters are the start's members with each change
// in the log before the removal taken as it would apply; one the apply
// would refuse may leave a voter more, which only asks more notices.
func (n *node) replayEnd() (uint64, []uint64, error) {
	s := n.storage
	var voters []uint64
	for _, m := range n.members {
		if !m.learner {
			voters = append(voters, m.id)
		}
	}
	for i := max(n.applied, s.snapIndex) + 1; i <= s.lastIndex(); i++ {
		e := &s.ents[i-s.snapIndex-1]
		if e.typ != pb.EntryConfChange {
			continue
		}
		ent, err := s.entry(i, e)
		if err != nil {
			return 0, nil, err
		}
		var cc pb.ConfChange
		if err := proto.Unmarshal(ent.GetData(), &cc); err != nil {
			return 0, nil, fmt.Errorf("read a membership change at %d: %w", i, err)
		}
		id := cc.GetNodeId()
		switch cc.GetType() {
		case pb.ConfChangeAddNode:
			if !slices.Contains(voters, id) {
				voters = append(voters, id)
			}
		case pb.ConfChangeRemoveNode:
			if id == n.id && i > n.commit {
				return i, voters, nil
			}
			voters = slices.DeleteFunc(voters, func(v uint64) bool { return v == id })
		case pb.ConfChangeAddLearnerNode, pb.ConfChangeUpdateNode:
		}
	}
	return n.commit, nil, nil
}

// stopOnNotices stops a node that does not lead on the removal notices it
// kept: once its start replayed its log to replayTo (replayEnd), or before,
// once they make, with its own, a quorum of its voters, the evidence a
// fenced removal waits for (noticesMakeQuorum). A replay may reach the
// node's own removal and fence it, with the notices kept from the voters
// at the removal (deferSelfRemoval). Stopped during the replay on a notice
// from a learner, or from one voter of several, it left the voters that
// did not learn the commit waiting for its vote (#935). Waiting for a
// replay to reach a removal its survivors applied waits for good: they
// refuse the node and never commit it again for it (#992's review).
func (n *node) stopOnNotices() {
	r := &n.selfRemoval
	if len(r.notices) == 0 || n.leading() || r.apply != nil || !r.drainBy.IsZero() {
		return
	}
	if n.applied >= n.replayTo || n.noticesMakeQuorum() {
		n.stopErr = ErrRemoved
	}
}

// noticesMakeQuorum reports whether the notices a replaying node kept
// make, with its own, a quorum of the voters at its own logged removal
// (replayEnd), the evidence a fenced removal waits for. With no removal of
// its own in its log, it waits for the replay's end.
func (n *node) noticesMakeQuorum() bool {
	if len(n.replayVoters) == 0 {
		return false
	}
	acks := 0
	for _, v := range n.replayVoters {
		if v == n.id || n.selfRemoval.notices[v] {
			acks++
		}
	}
	return acks >= len(n.replayVoters)/2+1
}

// removalConsent takes the IDs a notice names as removed (noticeBytes) as
// those members' notices, once our removal is fenced: only there are the
// old voters (selfRemoval.notices) the committed configuration at our
// removal. A start's replay counts against the voters at its own logged
// removal, which may never commit: a list naming a voter the committed
// history removed before us would count as consent and prove nothing
// (#1006's review). The replay reaches a committed removal and fences it,
// and a survivor answers each redial with a fresh notice.
//
// At the fence, an old voter X that a notice names was removed after us:
// it was a voter at our removal, and a removed ID never comes back. The
// leader that proposed X's removal had applied ours (confBlocked), so every
// append that carried that entry carried a commit at or past our removal,
// and a follower syncs that hard state with the entries (commitMove). X's
// removal committed, so a quorum of the configuration without us durably
// knows our removal committed: none of them can restart into a
// configuration that still holds us, nor can one that later learns X's
// removal. X's consent cannot leave a survivor waiting for our vote, as
// #923's quorum guards against. The sender's removed set is applied state,
// which since #823 is durable: it may name too few, never one not removed.
// An ID that was no voter at our removal, or our own, counts for nothing
// (selfRemovalNotice). The cluster may have removed the other old voters
// since, and no quorum of their own notices would ever come (#994).
func (n *node) removalConsent(ids []uint64) {
	if n.selfRemoval.apply == nil {
		return
	}
	for _, id := range ids {
		if id != n.id {
			n.selfRemovalNotice(id)
		}
	}
}

// selfRemovalNotice accepts explicit commit knowledge: a peer only
// emits removedNotice after applying our committed removal. Survivors close
// the removed leader's connections at apply, so their notice on redial can
// arrive instead of a ReadIndex heartbeat response. Count distinct OLD voters
// (including ourselves), never a new quorum or two lanes of the same peer.
func (n *node) selfRemovalNotice(id uint64) {
	r := &n.selfRemoval
	if r.apply == nil {
		// A survivor can apply first while our local append is pending,
		// or our start's replay has yet to reach it. Keep its evidence.
		// Membership can still change before local apply, so filter voters
		// at the barrier, not here (a current learner could be promoted
		// before removal).
		if r.drainBy.IsZero() {
			if r.notices == nil {
				r.notices = make(map[uint64]bool)
			}
			r.notices[id] = true
		}
		return
	}
	if _, voter := r.notices[id]; !voter {
		return
	}
	r.notices[id] = true
	acks := 0
	for _, ack := range r.notices {
		if ack {
			acks++
		}
	}
	if acks >= r.quorum {
		r.ready = true
	}
}

func (n *node) resumeSelfRemoval() error {
	r := &n.selfRemoval
	if r.apply == nil || !r.ready {
		return nil
	}
	if f := testSelfRemovalApply.Load(); f != nil {
		(*f)(n)
	}
	// Do not unmarshal again: flushEvents/endApply may have released the
	// original entry data while this prefix waited for commit knowledge.
	err := n.applyConfChange(r.change, r.index)
	*r = selfRemoval{}
	if errors.Is(err, ErrRemoved) {
		// etcd allows ten heartbeats for removal output. Here the quorum
		// barrier, not elapsed time, establishes commit knowledge; only
		// the output drain is time bounded, so a slow client cannot keep
		// the removed process alive forever. No timeout may bypass the
		// quorum barrier: with no old quorum it must remain available.
		r.drainBy = n.now.Add(10 * tickEvery)
		return nil
	}
	return err
}

// selfRemovalDrained runs only AFTER flush, including the MemberRemove reply.
// EAGAIN sockets get EPOLLOUT turns, but cannot extend the drain's deadline.
func (n *node) selfRemovalDrained() bool {
	if n.selfRemoval.drainBy.IsZero() {
		return false
	}
	if !n.now.Before(n.selfRemoval.drainBy) {
		return true
	}
	// Piecewise producers can retain unsent response bytes outside both
	// the socket buffer and flow.held, including while waiting for values
	// or a snapshot's next chunk. Let them finish within the same bound.
	if len(n.bigs) > 0 || len(n.bigWatches) > 0 || len(n.clientSnaps) > 0 {
		return false
	}
	if len(n.dirty) > 0 || len(n.heldReplies) > 0 {
		return false
	}
	for _, x := range n.socks {
		if s := sockOf(x); s != nil && !s.dead {
			if s.wantOut || len(s.out) > s.ow {
				return false
			}
			if c, ok := x.(*client); ok && len(c.flow.held) > 0 {
				// DATA and trailers behind a closed HTTP/2 window are
				// pending output even when the socket itself is writable.
				return false
			}
		}
	}
	return true
}
