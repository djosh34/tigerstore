package wl

import (
	"encoding/binary"
	"errors"
	"maps"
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
	// The change is parsed and the responses stepped: the fence keeps
	// none of the apply's entries while it waits (#992's review).
	n.selfRemoval.apply = &pb.Message{}
	return true
}

// fenced reports whether the node's own removal is fenced, or applied
// and the node leaves. It proposes no membership change then, nor steps
// one a follower forwards, whether it leads or not: in the turn it wins,
// confBlocked does not know it leads yet, and Raft takes a change once its
// applied index reaches its last index at the win (pendingConfIndex),
// which may be the removal leaveApplied told it is applied. Taken, a later
// change commits under the old voters, with the node's own ack, not under
// the voters left once its removal applies (#992's review).
func (n *node) fenced() bool {
	return n.selfRemoval.apply != nil || !n.selfRemoval.drainBy.IsZero()
}

// fencedPastAChange reports whether the node's removal is fenced, or
// applied and draining, and its log holds a change of members after it:
// the node sends no Raft message then (sendPeer), its own campaign's nor
// any answer. A fenced node keeps taking appends from a leader of the old
// voters, so its log may hold a later change (C2) and entries after it. A
// member that has not applied the removal yet, as an old leader that
// restarted slowly, might grant it the vote, its log being as new, or win
// with its vote and commit with its acks: either way two leaders commit,
// one under the old voters with the node, the other under C2's voters
// without them (#992's review and re-checks). Every entry of such a
// leader's own term comes after C2 in its log, so by Log Matching an ack
// that lets it commit one shows the node holds C2, and a read needs a
// committed entry of its term (ReadOnlySafe). The durability rules keep
// that leader from arising at all: C2 is proposed only once the removal
// applied, so any append that carries C2 carries a commit past the
// removal, written with it (storageAppend), and a start that holds C2
// replays the removal before Raft lets it campaign. This is defense in
// depth. With no change past the removal, as in seed 6 (#950), the node
// campaigns and answers: every majority of the old voters meets every
// majority of the voters without it, and a member with a later change it
// lacks refuses it the vote.
func (n *node) fencedPastAChange() bool {
	r := &n.selfRemoval
	if r.apply == nil {
		// Draining: the removal's apply let go of the changes up to it
		// (confsApplied), so any left are past it.
		return !r.drainBy.IsZero() && len(n.storage.confs) > 0
	}
	for _, c := range n.storage.confs {
		if c.index > r.index {
			return true
		}
	}
	return false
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

// pendingRemoval finds the node's own removal in the log past what it
// applied: its index, 0 if there is none, the voters at it, and whether
// the node was a learner there. Each change before it is taken as the
// apply would take it, on a copy of the members: one the apply refuses
// counts no voter (#992's review). A node may crash after it logged its
// removal and before it synced the commit, which another member may
// already know (#823's window), and a running node's apply of its logged
// removal may wait for that sync: stopped on a learner's notice then, it
// left a survivor waiting for its vote (#992's review). It reads the
// changes the storage keeps (confs), none back from the log on the loop
// (#976, #1064).
func (n *node) pendingRemoval() (index uint64, voters []uint64, learner bool) {
	scratch := &node{members: slices.Clone(n.members), removed: maps.Clone(n.removed)}
	for _, c := range n.storage.confs {
		if c.index <= n.applied {
			continue
		}
		var cc pb.ConfChange
		if proto.Unmarshal(c.data, &cc) != nil {
			continue // its apply fails the node
		}
		origin, _, m, err := parseCCContext(cc.GetContext())
		if err != nil || scratch.checkConfChange(&cc, &m) != nil {
			continue
		}
		if cc.GetType() == pb.ConfChangeRemoveNode && cc.GetNodeId() == n.id {
			for _, x := range scratch.members {
				if !x.learner {
					voters = append(voters, x.id)
				}
			}
			return c.index, voters, scratch.members[scratch.memberAt(n.id)].learner
		}
		scratch.changeMembers(&cc, m, origin)
	}
	return 0, nil, false
}

// stopOnNotices stops a node that does not lead on the removal notices it
// kept. With its own removal pending in its log, as a voter there, it
// stops once they make, with its own, a quorum of the voters at the
// removal, the evidence a fenced removal waits for; else its apply
// reaches the removal and fences it, with the notices kept
// (deferSelfRemoval). As a learner there, no one waits for its vote: any
// notice stops it. With none pending, it stops once its start replayed
// the log it recovered: a voter removed while it was down logged no
// removal of its own. Stopped during the replay on a notice from a
// learner, or from one voter of several, it left the voters that did not
// learn the commit waiting for its vote (#935). Waiting for an apply to
// reach a removal its survivors applied waits for good: they refuse the
// node and never commit it again for it (#992's review).
func (n *node) stopOnNotices() {
	r := &n.selfRemoval
	if len(r.notices) == 0 || n.leading() || r.apply != nil || !r.drainBy.IsZero() {
		return
	}
	index, voters, learner := n.pendingRemoval()
	switch {
	case index == 0 && n.applied >= n.recoveredCommit, index > 0 && learner, index > 0 && n.noticesMakeQuorum(voters):
		n.stopErr = ErrRemoved
	}
}

// noticesMakeQuorum reports whether the notices a node kept make, with its
// own, a quorum of voters, those at its own logged removal
// (pendingRemoval).
func (n *node) noticesMakeQuorum(voters []uint64) bool {
	acks := 0
	for _, v := range voters {
		if v == n.id || n.selfRemoval.notices[v] {
			acks++
		}
	}
	return acks >= len(voters)/2+1
}

// removalConsent takes the IDs a notice names as removed (noticeBytes) as
// those members' notices, once our removal is fenced: only there are the
// old voters (selfRemoval.notices) the committed configuration at our
// removal. A start's replay counts against the voters at its own logged
// removal, which may never commit: a list naming a voter the committed
// history removed before us would count as consent and prove nothing
// (#1006's review). Once the node holds its removal's commit durably, its
// apply reaches the removal and fences it, and a survivor answers each
// redial with a fresh notice. A voter that logged its removal and never
// learns the commit stays below the fence: a single survivor that refuses
// it never sends the commit, and its list counts for nothing there (#1077).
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
