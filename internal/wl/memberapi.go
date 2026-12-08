package wl

import (
	"bytes"
	"crypto/sha1" //nolint:gosec // etcd's member IDs are a SHA-1 of the peer URLs, not a secret
	"encoding/binary"
	"errors"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// The Cluster service's changes: each is a ConfChange the node proposes,
// and the node answers its client once it applies it, or once it times
// out as a write does.

// memberReq is a membership change a client waits on.
type memberReq struct {
	h    handle
	kind uint8
	id   uint64 // the member it changes
	at   time.Time
}

// heldPromote is a client's promotion that came at at, which the leader
// holds until it has applied to commit, its commit index then, or which
// waits for a leader (leaderless) since the node's Raft stepped down.
type heldPromote struct {
	h          handle
	msg        []byte
	at         time.Time
	commit     uint64
	leaderless bool
}

var (
	errBadURLs          = requestErr(codeInvalidArgument, "etcdserver: given member URLs are invalid")
	errNotEnoughStarted = requestErr(codeFailedPrecondition, "etcdserver: re-configuration failed due to not enough started members")
	errUnhealthy        = requestErr(codeUnavailable, "etcdserver: unhealthy cluster")
	errLearnerNotReady  = requestErr(codeFailedPrecondition, "etcdserver: can only promote a learner member which is in sync with leader")
	errNotLeader        = requestErr(codeFailedPrecondition, "etcdserver: not leader")
	errLearner          = requestErr(codeFailedPrecondition, "etcdserver: rpc not supported for learner")
	// errTimeoutWaitApplied is etcd's ErrTimeoutWaitAppliedIndex, and
	// errNoLeader its ErrNoLeader, what its waitLeader answers when no
	// leader comes in time.
	errTimeoutWaitApplied = &requestError{code: codeUnavailable, msg: "etcdserver: request timed out, waiting for the applied index took too long"}
	errNoLeader           = &requestError{code: codeUnavailable, msg: "etcdserver: no leader"}
)

// applyTimeout is how long the leader waits for its applies before it
// checks a promotion: etcd's (isLearnerReady's waitAppliedIndex).
const applyTimeout = time.Second

// learnerReady is how far a learner's log must have come, of the
// leader's, before it is promoted: etcd's 90%.
const learnerReady = 0.9

// memberRequest takes a MemberAdd, MemberRemove, MemberUpdate or
// MemberPromote.
func (n *node) memberRequest(c *client, s *stream, msg []byte) error {
	return n.memberRequestOf(c, s, msg, n.now, false)
}

// memberRequestOf takes a membership change that came at at, again if it
// was held (releasePromotions, releaseConfChanges). A promotion that
// waited for the leader's applies once (waited) does not wait again: as
// etcd's isLearnerReady, it waits for what was committed when it came.
func (n *node) memberRequestOf(c *client, s *stream, msg []byte, at time.Time, waited bool) error {
	if n.fenced() {
		// The node leaves; it proposes no change meanwhile (fenced). The
		// client gets what a write that timed out gets, and may try
		// another member.
		n.replyError(c, s.id, codeUnavailable, msgTimeout)
		return nil
	}
	var id uint64
	var urls []string
	learner := false
	for m := msg; len(m) > 0; {
		num, _, v, p, rest, err := field(m)
		if err != nil {
			return err
		}
		switch {
		case s.kind == kMemberAdd && num == 1, s.kind == kMemberUpdate && num == 2:
			urls = append(urls, string(p))
		case s.kind == kMemberAdd && num == 2:
			learner = v != 0
		case s.kind != kMemberAdd && num == 1:
			id = v
		}
		m = rest
	}
	cc := pb.ConfChange{}
	mem := member{id: id, peerURLs: urls}
	var err error
	switch s.kind {
	case kMemberAdd:
		if err = checkURLs(urls); err != nil {
			break
		}
		mem.id = n.newMemberID(urls)
		if learner {
			cc.Type = pb.ConfChangeAddLearnerNode.Enum()
		} else {
			cc.Type = pb.ConfChangeAddNode.Enum()
			if err = n.readyToAddVoter(); err == nil {
				err = n.connectedForAdd()
			}
		}
		// An add the apply refuses anyway, past the learners or on a
		// peer URL taken, gets etcd's error there, not the budget's.
		if err == nil && (!learner || n.learners() < maxLearners) && n.peerURLsFree(0, urls) == nil {
			err = n.budgetKeeps(len(n.members) + 1)
		}
	case kMemberUpdate:
		// As etcd's, a member this node has not applied yet is not
		// refused here: the change is checked as it applies, in the log's
		// order (checkConfChange, #972).
		cc.Type = pb.ConfChangeUpdateNode.Enum()
		err = checkURLs(urls)
	case kMemberRemove:
		// As etcd's mayRemoveMember: only a learner the node knows skips
		// the strict check, and a member it has not applied yet is not
		// refused (#972).
		cc.Type = pb.ConfChangeRemoveNode.Enum()
		if i := n.memberAt(id); i < 0 || !n.members[i].learner {
			err = n.readyToRemove(id)
		}
	case kMemberPromote:
		cc.Type = pb.ConfChangeAddNode.Enum()
		// As etcd's isLearnerReady, the leader first applies what was
		// committed when the promotion came, a learner's add a follower
		// answered among it, then runs the whole check (#974's ruling).
		if st := n.rn.BasicStatus(); !waited && st.RaftState == raft.StateLeader && n.applied < st.GetCommit() {
			n.promoteWaits = append(n.promoteWaits, heldPromote{h: mkHandle(c, s.id), msg: bytes.Clone(msg), at: at, commit: st.GetCommit()})
			if f := testPromoteHeld.Load(); f != nil {
				(*f)(n)
			}
			return nil
		}
		err = n.readyToPromote(id)
		if errors.Is(err, errNotLeader) && waited && n.rn.BasicStatus().Lead == 0 {
			// A promotion held behind another change when the leader
			// stepped down for an election waits for a leader too
			// (releasePromotions, #974's Opus re-check).
			n.promoteWaits = append(n.promoteWaits, heldPromote{h: mkHandle(c, s.id), msg: bytes.Clone(msg), at: at, leaderless: true})
			return nil
		}
		if errors.Is(err, errNotLeader) {
			return n.forwardPromote(c, s, msg, at)
		}
		if re, ok := errors.AsType[*requestError](err); ok && n.prom != nil {
			n.prom.LearnerPromoteFailures.WithLabelValues(re.msg).Inc()
		}
		if err == nil {
			// After the metric, whose reasons are etcd's.
			err = n.budgetKeeps(len(n.members))
		}
	}
	if err != nil {
		n.reject(c, s, err)
		return nil
	}
	// The change is bounded as its entry, the ConfChange with its
	// context, not as the request, which is smaller (#1090).
	cc.NodeId = new(mem.id)
	cc.Context = ccContext(n.id, n.memberSeq+1, &mem)
	if proto.Size(&cc) > n.rawLimit(s.kind) {
		n.reject(c, s, invalid(msgTooLarge))
		return nil
	}
	if n.confBlocked() {
		// A promotion here passed its checks, its one wait for the
		// leader's applies among them, whether it took any time or not.
		n.confHold.reqs = append(n.confHold.reqs, heldMember{h: mkHandle(c, s.id), msg: bytes.Clone(msg), at: at, waited: waited || s.kind == kMemberPromote})
		return nil
	}
	n.confHold.stepped = n.leading()
	n.memberSeq++
	if err := n.rn.ProposeConfChange(&cc); err != nil {
		// Raft takes no change without a leader: the client gets what a
		// write that timed out gets, and may try again.
		n.logf("a membership change not proposed: %v", err)
		n.replyError(c, s.id, codeUnavailable, msgTimeout)
		return nil
	}
	if n.memberReqs == nil {
		n.memberReqs = map[uint64]memberReq{}
	}
	n.memberReqs[n.memberSeq] = memberReq{h: mkHandle(c, s.id), kind: s.kind, id: mem.id, at: at}
	return nil
}

// checkURLs is etcd's check of a member's peer URLs: each an http or
// https URL of a host and port and nothing else.
func checkURLs(urls []string) error {
	if len(urls) == 0 {
		return errBadURLs
	}
	for _, raw := range urls {
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Path != "" && u.Path != "/" || u.RawQuery != "" || u.Fragment != "" {
			return errBadURLs
		}
		if _, _, err := net.SplitHostPort(u.Host); err != nil {
			return errBadURLs
		}
	}
	return nil
}

// newMemberID is etcd's member ID of a new member, a SHA-1 of its peer
// URLs, the cluster and the time, kept to 32 bits: a batch names the
// node that proposed it in 32. It is never 0 nor an ID the cluster had.
func (n *node) newMemberID(urls []string) uint64 {
	sorted := slices.Sorted(slices.Values(urls))
	b := []byte(strings.Join(sorted, ""))
	b = strconv.AppendUint(b, n.clusterID, 10)
	b = strconv.AppendInt(b, n.now.Unix(), 10)
	sum := sha1.Sum(b) //nolint:gosec // see the import
	id := uint64(binary.BigEndian.Uint32(sum[:4]))
	for id == 0 || n.memberAt(id) >= 0 || n.removed[id] {
		id = uint64(uint32(id + 1))
	}
	return id
}

// started counts the voters that published their name, as etcd's
// IsStarted: a name alone, whatever the node reaches. Before, a voter
// counted only with a live connection from this node, and a node with few
// links answered "not enough started members" where etcd proposes (#1069).
func (n *node) started(skip uint64) int {
	k := 0
	for _, m := range n.members {
		if !m.learner && m.id != skip && m.name != "" {
			k++
		}
	}
	return k
}

// connected reports whether the node reaches member id: itself, or one it
// has a connection to. etcd's transport asks whether the peer was active
// for its health interval; a live connection stands for that here.
func (n *node) connected(id uint64) bool {
	p := n.peersOut[id]
	return id == n.id || p != nil && !p.dead
}

// connectedVoters counts the voters the node reaches, itself among them.
func (n *node) connectedVoters() int {
	k := 0
	for _, m := range n.members {
		if !m.learner && n.connected(m.id) {
			k++
		}
	}
	return k
}

func (n *node) voters() int {
	return len(n.members) - n.learners()
}

// readyToAddVoter is etcd's strict check before one more voter: the
// voters started must make a quorum of the voters there would be. As
// etcd's isReadyToAddVotingMember, a cluster of one voter may add its
// second, as a restored cluster grows.
func (n *node) readyToAddVoter() error {
	started, voters := n.started(0), n.voters()+1
	if started == 1 && voters == 2 {
		return nil
	}
	if started < voters/2+1 {
		return errNotEnoughStarted
	}
	return nil
}

// connectedForAdd is the connectivity etcd's mayAddMember asks before an
// add (isConnectedToQuorumAfterAddingNewMemberSince): the new member
// counts as out of reach, so the voters the node reaches, itself among
// them, must make a quorum of the voters and one more. A cluster of one
// voter adds freely. etcd asks it before a learner's add too; wl asks it
// only before a voter's, as before #1069: a learner joins three voters
// with one down (TestANodeBehindAMemberItDoesNotKnowCatchesUpFromIt).
func (n *node) connectedForAdd() error {
	if voters := n.voters(); voters > 1 && n.connectedVoters() < (voters+1)/2+1 {
		return errUnhealthy
	}
	return nil
}

// moveReq is a MoveLeader that waits for the leader to move.
type moveReq struct {
	h      handle
	target uint64
	at     time.Time
}

var (
	errBadTransferee   = requestErr(codeFailedPrecondition, "etcdserver: bad leader transferee")
	errTransferTimeout = requestErr(codeUnavailable, "etcdserver: request timed out, leader transfer took too long")
)

// moveTimeout bounds how long a MoveLeader waits.
const moveTimeout = 5 * time.Second

// moveLeader is etcd's MoveLeader: only the leader moves, only to a
// voter, and it answers once the leader is the target, with an empty
// response.
func (n *node) moveLeader(c *client, s *stream, msg []byte) error {
	target := uint64(0)
	for m := msg; len(m) > 0; {
		num, _, v, _, rest, err := field(m)
		if err != nil {
			return err
		}
		if num == 1 {
			target = v
		}
		m = rest
	}
	if !n.leading() {
		n.reject(c, s, errNotLeader)
		return nil
	}
	if i := n.memberAt(target); i < 0 || n.members[i].learner {
		n.reject(c, s, errBadTransferee)
		return nil
	}
	if target == n.id {
		n.replyEmpty(c, s)
		return nil
	}
	n.rn.TransferLeader(target)
	n.moves = append(n.moves, moveReq{h: mkHandle(c, s.id), target: target, at: n.now})
	return nil
}

// checkMoves answers the MoveLeaders whose target leads now, or that
// waited too long.
func (n *node) checkMoves() {
	k := 0
	for _, mv := range n.moves {
		switch {
		case n.lead == mv.target:
			if c, s := n.clientOf(mv.h); c != nil {
				n.replyEmpty(c, s)
			}
		case n.now.Sub(mv.at) > moveTimeout:
			if c, s := n.clientOf(mv.h); c != nil {
				n.reject(c, s, errTransferTimeout)
			}
		default:
			n.moves[k] = mv
			k++
		}
	}
	clear(n.moves[k:])
	n.moves = n.moves[:k]
}

// forwardPromote has the leader promote a learner, as etcd's follower
// forwards a promotion: only the leader knows how far the learner is. It
// sends the promotion over the peer link (side.go's forwardPromote), and
// answers with the leader's answer. As etcd's PromoteMember bounds its
// wait for a leader and the forward together, the forward's deadline
// counts from the promotion's arrival at (#974's Opus re-check).
func (n *node) forwardPromote(c *client, s *stream, msg []byte, at time.Time) error {
	if f := testAdmit.Load(); f != nil {
		(*f)(n, s.kind, msg)
	}
	// The leader Raft knows now: in the turn Raft steps down, the node's
	// lead still names the node (#974's review).
	lead := n.rn.BasicStatus().Lead
	addr := ""
	if i := n.memberAt(lead); i >= 0 && lead != n.id {
		addr = n.members[i].peerAddr()
	}
	// Over peer TLS that checks no certificate, the caller's token could
	// go to whatever answers at the leader's address: the caller is told
	// to ask the leader.
	if addr == "" || n.shell == nil || n.peerUnchecked && s.token != "" {
		n.reject(c, s, errNotLeader)
		return nil
	}
	h := mkHandle(c, s.id)
	n.sideCalls[h] = n.shell.forwardPromote(h, lead, addr, bytes.Clone(msg), at.Add(forwardTimeout))
	return nil
}

// readyToRemove is etcd's strict check before a voter is removed
// (mayRemoveMember). The other voters started must make a quorum of those
// left (IsReadyToRemoveVotingMember); a member this node has not applied
// yet leaves every voter it knows. Then connectivity, apart (#1069): a
// member the node does not reach, as one down or one it does not know, is
// outside the active quorum and goes; removing another, the voters the
// node reaches besides it must still make a quorum.
func (n *node) readyToRemove(id uint64) error {
	left := n.voters()
	if i := n.memberAt(id); i >= 0 && !n.members[i].learner {
		left--
	}
	if n.started(id) < left/2+1 {
		return errNotEnoughStarted
	}
	if id != n.id && !n.connected(id) {
		return nil
	}
	if voters := n.voters(); n.connectedVoters()-1 < 1+(voters-1)/2 {
		return errUnhealthy
	}
	return nil
}

// readyToPromote checks, on the leader, that learner id's log is close
// to the leader's and that one more voter keeps a quorum started. Only
// the leader knows how far the learner is.
func (n *node) readyToPromote(id uint64) error {
	// A follower asks the leader first, as etcd's does: it may not have
	// applied the learner's add yet (#972). The role and the progress come
	// from one status of Raft's, as etcd's isLearnerReady takes them: in
	// the turn Raft steps down, the node's lead still names the node, and
	// a follower's Raft has no progress, so every Match would read 0
	// (#974's review).
	st := n.rn.Status()
	if st.RaftState != raft.StateLeader || st.Progress == nil {
		return errNotLeader
	}
	i := n.memberAt(id)
	if i < 0 {
		return errMemberMissing
	}
	if !n.members[i].learner {
		return errNotLearner
	}
	learner, ok := st.Progress[id]
	if !ok {
		return errMemberMissing
	}
	if float64(learner.Match) < learnerReady*float64(st.Progress[n.id].Match) {
		return errLearnerNotReady
	}
	// As etcd's IsReadyToPromoteMember, the learner counts as started.
	if n.started(0)+1 < (n.voters()+1)/2+1 {
		return errNotEnoughStarted
	}
	return nil
}

// answerMemberRequest answers the client of request seq, applied with
// the error err or changed.
func (n *node) answerMemberRequest(seq uint64, err error) {
	r, ok := n.memberReqs[seq]
	if !ok {
		return
	}
	delete(n.memberReqs, seq)
	c, s := n.clientOf(r.h)
	if c == nil {
		return
	}
	if err != nil {
		n.reject(c, s, err)
		return
	}
	if r.kind == kMemberPromote && n.prom != nil {
		n.prom.LearnerPromotes.Inc()
	}
	var body []byte
	list := 2
	if r.kind == kMemberAdd {
		if i := n.memberAt(r.id); i >= 0 {
			body = appendBytesField(body, 2, appendMember(nil, &n.members[i]))
		}
		list = 3
	}
	for i := range n.members {
		body = appendBytesField(body, list, appendMember(nil, &n.members[i]))
	}
	var w msgW
	// etcd's cluster calls name no revision in their header.
	n.beginReply(c, s, &w, sizeBytesField(1, n.hdrSizeAt(0))+len(body))
	n.writeHdrAt(&w, 0)
	w.write(body)
	n.endReply(c, s, &w)
}

// expireMemberRequests answers the membership changes not applied in
// requestTimeout as a write that timed out: Raft may drop a change while
// another is pending.
func (n *node) expireMemberRequests() {
	for seq, r := range n.memberReqs {
		if n.now.Sub(r.at) >= requestTimeout {
			delete(n.memberReqs, seq)
			n.replyErrorH(r.h, codeUnavailable, msgTimeout)
		}
	}
}

// releasePromotions runs again each promotion held once the leader has
// applied to the commit index it waited for, or once its Raft no longer
// leads and knows the leader: the whole check, the leadership first. A
// node whose Raft knows no leader, as in an election, keeps it until one
// is known, as etcd's PromoteMember waits for a leader to forward it to
// (waitLeader, #974's ruling).
func (n *node) releasePromotions() error {
	waits := n.promoteWaits
	n.promoteWaits = nil
	st := n.rn.BasicStatus()
	leads := st.RaftState == raft.StateLeader
	for i := range waits {
		w := &waits[i]
		w.leaderless = !leads && st.Lead == 0
		if leads && n.applied < w.commit || w.leaderless {
			n.promoteWaits = append(n.promoteWaits, *w)
			continue
		}
		if c, s := n.clientOf(w.h); c != nil {
			if err := n.memberRequestOf(c, s, w.msg, w.at, true); err != nil {
				return err
			}
		}
	}
	return nil
}

// expirePromotions answers the promotions held too long, both counted
// from when each came: one held for the leader's applies after
// applyTimeout with etcd's answer, which etcd's leader counts as a failed
// promotion, and one waiting for a leader after requestTimeout with
// etcd's "no leader" (#974's ruling).
func (n *node) expirePromotions() {
	k := 0
	for _, w := range n.promoteWaits {
		switch waited := n.now.Sub(w.at); {
		case w.leaderless && waited >= requestTimeout:
			n.replyErrorH(w.h, errNoLeader.code, errNoLeader.msg)
			continue
		case !w.leaderless && waited >= applyTimeout:
			if n.prom != nil {
				n.prom.LearnerPromoteFailures.WithLabelValues(errTimeoutWaitApplied.msg).Inc()
			}
			n.replyErrorH(w.h, errTimeoutWaitApplied.code, errTimeoutWaitApplied.msg)
			continue
		}
		n.promoteWaits[k] = w
		k++
	}
	clear(n.promoteWaits[k:])
	n.promoteWaits = n.promoteWaits[:k]
}

// testPromoteHeld, if set, sees each promotion a leader holds until it has
// applied to its commit index.
var testPromoteHeld atomic.Pointer[func(n *node)]

// learnerServes reports whether a learner serves a request of kind:
// etcd's learners serve only Status, MemberList and serializable ranges,
// which the range checks itself.
func learnerServes(kind uint8) bool {
	switch kind {
	case kStatus, kMemberList, kRange, kRangeStream:
		return true
	}
	return false
}

// isLearner reports whether the node is a learner in the member list.
func (n *node) isLearner() bool {
	i := n.memberAt(n.id)
	return i >= 0 && n.members[i].learner
}
