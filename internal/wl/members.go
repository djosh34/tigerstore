package wl

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/url"
	"slices"
	"sync/atomic"
	"time"

	"github.com/djosh34/tigerstore/internal/planted"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Membership. The members are replicated through Raft, as etcd does: a
// ConfChange entry adds, removes, updates or promotes one, with the
// member in its context, and the apply changes the list every node
// keeps; each node then publishes its name and client URLs with an op of
// its own in a batch. Checkpoints hold the list. A node dials the members
// the list holds, and takes connections only from them.

// member is one member of the cluster, as the apply keeps it.
type member struct {
	id         uint64
	name       string
	peerURLs   []string
	clientURLs []string
	learner    bool
	// The version gate's (format.go): the newest format the member
	// announced it supports, in which run, and the epoch it confirmed.
	format    uint8
	run       uint64
	confirmed uint64
	// budget is the memory budget the member announced, 0 for none: the
	// key cap holds every member's (node.keyCap).
	budget int64
	// ring is the size of the log's ring the member announced, 0 for
	// none: a leader takes no more uncommitted log than the least of
	// them holds (node.leastRingRoom, #1100).
	ring int64
	// seed marks a member of the bootstrap conf state, applied from its
	// ConfChange of no origin (raft.Bootstrap's): its start was checked
	// for the bootstrap's members (Config.check). One added by a client's
	// ConfChange is not. A checkpoint keeps the mark; one written before
	// it has none, as for an added member.
	seed bool
}

// peerAddr is where the node dials m: the host and port of its first
// peer URL.
func (m *member) peerAddr() string {
	if len(m.peerURLs) == 0 {
		return ""
	}
	u, err := url.Parse(m.peerURLs[0])
	if err != nil {
		return ""
	}
	return u.Host
}

// appendMember appends m as etcd's Member message: ID, name, peer URLs,
// client URLs and whether it is a learner.
func appendMember(b []byte, m *member) []byte {
	b = appendVarintField(b, 1, m.id)
	if m.name != "" {
		b = appendBytesField(b, 2, []byte(m.name))
	}
	for _, u := range m.peerURLs {
		b = appendBytesField(b, 3, []byte(u))
	}
	for _, u := range m.clientURLs {
		b = appendBytesField(b, 4, []byte(u))
	}
	if m.learner {
		b = appendVarintField(b, 5, 1)
	}
	return b
}

// A member's state for the version gate follows etcd's Member message
// in the node's own records, never in what a client gets: in an
// announcement, its format, run and the epoch it confirms; in a
// checkpoint, its format, run and the epoch it confirmed.
const (
	fieldFormat    = 50
	fieldRun       = 51
	fieldConfirmed = 52
	fieldEpoch     = 53
	// fieldBudget is the member's memory budget (member.budget), only if
	// it has one: a node with none announces what it did before.
	fieldBudget = 54
	// fieldSeed is member.seed, in a checkpoint only and only if set; an
	// announcement's is never applied (applyAnnouncement).
	fieldSeed = 55
	// fieldRing is the size of the member's log ring (member.ring), only
	// if it has one.
	fieldRing = 56
)

// appendMemberState appends m as a checkpoint keeps it.
func appendMemberState(b []byte, m *member) []byte {
	b = appendMember(b, m)
	b = appendVarintField(b, fieldFormat, uint64(m.format))
	b = appendVarintField(b, fieldRun, m.run)
	b = appendVarintField(b, fieldConfirmed, m.confirmed)
	if m.seed {
		b = appendVarintField(b, fieldSeed, 1)
	}
	return appendBudget(b, m)
}

// appendBudget appends m's budget and its log ring's size, each if it
// has one.
func appendBudget(b []byte, m *member) []byte {
	if m.budget > 0 {
		b = appendVarintField(b, fieldBudget, uint64(m.budget))
	}
	if m.ring > 0 {
		b = appendVarintField(b, fieldRing, uint64(m.ring))
	}
	return b
}

// appendAnnouncement appends m's announcement of its name, client URLs,
// format and run, confirming epoch.
func appendAnnouncement(m *member, epoch uint64) []byte {
	b := appendMember(nil, m)
	b = appendVarintField(b, fieldFormat, uint64(m.format))
	b = appendVarintField(b, fieldRun, m.run)
	b = appendVarintField(b, fieldEpoch, epoch)
	return appendBudget(b, m)
}

// parseMember reads etcd's Member message, with the gate's state.
func parseMember(b []byte) (member, error) {
	m, _, err := parseAnnouncement(b)
	return m, err
}

// parseAnnouncement reads an announcement: the member and the epoch it
// confirms.
func parseAnnouncement(b []byte) (member, uint64, error) {
	var m member
	var epoch uint64
	for len(b) > 0 {
		num, _, v, p, rest, err := field(b)
		if err != nil {
			return m, 0, err
		}
		switch num {
		case 1:
			m.id = v
		case 2:
			m.name = string(p)
		case 3:
			m.peerURLs = append(m.peerURLs, string(p))
		case 4:
			m.clientURLs = append(m.clientURLs, string(p))
		case 5:
			m.learner = v != 0
		case fieldFormat:
			m.format = uint8(min(v, 255))
		case fieldRun:
			m.run = v
		case fieldConfirmed:
			m.confirmed = v
		case fieldEpoch:
			epoch = v
		case fieldBudget:
			m.budget = int64(min(v, 1<<62))
		case fieldSeed:
			m.seed = v != 0
		case fieldRing:
			m.ring = int64(min(v, 1<<62))
		}
		b = rest
	}
	return m, epoch, nil
}

// A ConfChange's context: the node that proposed it and the request's
// sequence there, so that node answers its client, then the member.
const ccHdr = 16

func ccContext(origin, seq uint64, m *member) []byte {
	b := binary.LittleEndian.AppendUint64(nil, origin)
	b = binary.LittleEndian.AppendUint64(b, seq)
	return appendMember(b, m)
}

func parseCCContext(b []byte) (origin, seq uint64, m member, err error) {
	if len(b) < ccHdr {
		return 0, 0, m, fmt.Errorf("a ConfChange context of %d bytes", len(b))
	}
	m, err = parseMember(b[ccHdr:])
	return binary.LittleEndian.Uint64(b), binary.LittleEndian.Uint64(b[8:]), m, err
}

// maxLearners is etcd's --max-learners default.
const maxLearners = 1

// The errors of a membership change that the apply rejects, as etcd
// names them.
var (
	errMemberExist   = requestErr(codeFailedPrecondition, "etcdserver: member ID already exist")
	errPeerURLExist  = requestErr(codeFailedPrecondition, "etcdserver: Peer URLs already exists")
	errMemberMissing = requestErr(codeNotFound, "etcdserver: member not found")
	errNotLearner    = requestErr(codeFailedPrecondition, "etcdserver: can only promote a learner member")
	errTooManyLearn  = requestErr(codeFailedPrecondition, "etcdserver: too many learner members in cluster")
)

// ErrRemoved stops a node the cluster removed: wl.Run returns it.
var ErrRemoved = errors.New("the member was removed from the cluster")

// removedNotice is what a member says on a connection from a member the
// cluster removed, then its own ID and the IDs it applied the removal of
// (noticeBytes, #994), before it closes it.
const removedNotice = 0x6465766f6d6572 // "removed"

// noticeMaxRemoved bounds the removed IDs a notice may carry, as its
// receiver reads it: 32 KiB of them, an eighth of the read buffer that
// takes it (ptBuf).
const noticeMaxRemoved = 4096

// noticePage is how many removed IDs a notice carries: 8000 bytes, which
// a fresh connection's first window takes whole, so the write before its
// close is rarely cut (#1006's review).
const noticePage = 1000

// noticePages is where the next notice to each member takes up the
// sorted removed IDs (noticeBytes), and sorted those IDs, taken when the
// removed set last changed: a member removed that dials again gets the
// next page. One sender's notices to a member offer every removed ID
// within ceil(len/noticePage) of them, whatever the set's size (#1006's
// review); offered, not delivered, as a cut write delivers only the
// notice's first 16 bytes. A member's place is the last ID it was sent,
// so a change to the set keeps it: before, each change sent every member
// back to the first page, and steady removals kept a member from the
// pages after it (#1078). Each sender keeps its own.
// The bound: a member's entry goes once its pages wrap; a notice goes
// only to a member in removed, never in members nor heard, so it holds at
// most one entry for each removed member part-way through its pages
// (#1006's ruling).
type noticePages struct {
	sorted []uint64
	of     int // len(removed) when sorted was taken
	last   map[uint64]uint64
}

// noticeBytes is the notice this node sends member to, which it removed:
// the notice and its own ID, as before #994, then how many IDs follow and
// those IDs, the next page of the members whose removal it applied. A
// receiver from before #994 reads the first 16 bytes and drops the rest.
func (n *node) noticeBytes(to uint64) []byte {
	b := binary.LittleEndian.AppendUint64(nil, removedNotice)
	b = binary.LittleEndian.AppendUint64(b, n.id)
	p := &n.notices
	if p.sorted == nil || p.of != len(n.removed) {
		// The removed set only grows: a removed ID never comes back.
		p.sorted, p.of = slices.Sorted(maps.Keys(n.removed)), len(n.removed)
	}
	from := 0
	if last, ok := p.last[to]; ok {
		// The page after the last ID sent; 0 is no member's ID.
		from, _ = slices.BinarySearch(p.sorted, last+1)
		if from >= len(p.sorted) {
			from = 0
		}
	}
	if end := from + noticePage; end >= len(p.sorted) {
		delete(p.last, to)
	} else {
		if p.last == nil {
			p.last = map[uint64]uint64{}
		}
		p.last[to] = p.sorted[end-1]
	}
	ids := p.sorted[from:min(from+noticePage, len(p.sorted))]
	b = binary.LittleEndian.AppendUint64(b, uint64(len(ids)))
	for _, id := range ids {
		b = binary.LittleEndian.AppendUint64(b, id)
	}
	return b
}

// putNotice puts the notice to member to on s: its first 16 bytes, the
// notice from before #994, in a TLS record of their own, then the list.
// The write before the connection closes may be cut, by the socket's room
// or a reset; a cut in the list's records drops the list, never the
// notice (#1006's review).
func (n *node) putNotice(s *sock, to uint64) {
	b := n.noticeBytes(to)
	s.put(b[:16])
	s.seal()
	s.put(b[16:])
}

// noticeIn reads what came back on outgoing peer connection v: nothing
// but the notice that this node was removed, which names the member that
// sent it, then the members whose removal it applied (noticeBytes). A
// sender from before #994 sends no list, and closes: the notice counts as
// soon as its 16 bytes are in, and the IDs once they all are.
func (n *node) noticeIn(v *peerOut) {
	s := &v.sock
	if s.pw-s.pr < 16 {
		return
	}
	if binary.LittleEndian.Uint64(s.pt[s.pr:]) != removedNotice {
		s.pr = s.pw
		return
	}
	if !v.noticed {
		v.noticed = true
		n.removalNotice(binary.LittleEndian.Uint64(s.pt[s.pr+8:]))
	}
	if ids, done := noticeRemoved(s.pt[s.pr+16 : s.pw]); done {
		n.removalConsent(ids)
		s.pr = s.pw
	}
}

// noticeRemoved reads the removed IDs a notice carries past its first 16
// bytes, from rest: whether they are all there, and the IDs. A count past
// noticeMaxRemoved is no list: the notice counts as one from before #994.
func noticeRemoved(rest []byte) (ids []uint64, done bool) {
	if len(rest) < 8 {
		return nil, false
	}
	k := binary.LittleEndian.Uint64(rest)
	if k > noticeMaxRemoved {
		return nil, true
	}
	if uint64(len(rest)-8) < 8*k {
		return nil, false
	}
	ids = make([]uint64, k)
	for i := range ids {
		ids[i] = binary.LittleEndian.Uint64(rest[8+8*i:])
	}
	return ids, true
}

func (n *node) memberAt(id uint64) int {
	return slices.IndexFunc(n.members, func(m member) bool { return m.id == id })
}

// checkConfChange is the check every node makes of a membership change
// as it applies it, on the list as it is then, so all reject it alike.
func (n *node) checkConfChange(cc *pb.ConfChange, m *member) error {
	i := n.memberAt(cc.GetNodeId())
	switch cc.GetType() {
	case pb.ConfChangeAddNode, pb.ConfChangeAddLearnerNode:
		if i >= 0 {
			if cc.GetType() == pb.ConfChangeAddNode && n.members[i].learner {
				return nil // a promotion
			}
			if cc.GetType() == pb.ConfChangeAddNode {
				return errNotLearner
			}
			return errMemberExist
		}
		if n.removed[cc.GetNodeId()] {
			return errMemberExist
		}
		if err := n.peerURLsFree(cc.GetNodeId(), m.peerURLs); err != nil {
			return err
		}
		if cc.GetType() == pb.ConfChangeAddLearnerNode && n.learners() >= maxLearners {
			return errTooManyLearn
		}
	case pb.ConfChangeRemoveNode:
		if i < 0 {
			return errMemberMissing
		}
	case pb.ConfChangeUpdateNode:
		if i < 0 {
			return errMemberMissing
		}
		return n.peerURLsFree(cc.GetNodeId(), m.peerURLs)
	}
	return nil
}

func (n *node) peerURLsFree(id uint64, urls []string) error {
	for _, x := range n.members {
		if x.id == id {
			continue
		}
		for _, u := range urls {
			if slices.Contains(x.peerURLs, u) {
				return errPeerURLExist
			}
		}
	}
	return nil
}

func (n *node) learners() int {
	k := 0
	for _, m := range n.members {
		if m.learner {
			k++
		}
	}
	return k
}

// applyConfChange applies the membership change at index: the member list changes
// unless the check rejects it, Raft's configuration with it, and the node
// that proposed it answers its client.
func (n *node) applyConfChange(cc *pb.ConfChange, index uint64) error {
	origin, seq, m, err := parseCCContext(cc.GetContext())
	if err != nil {
		return fmt.Errorf("apply a membership change: %w", err)
	}
	rerr := n.checkConfChange(cc, &m)
	if rerr != nil {
		// Raft leaves a change of node None out.
		cc.NodeId = new(uint64(0))
	} else {
		added := n.changeMembers(cc, m, origin)
		// Every member confirms the new membership's support again.
		n.formatEpoch = index
		if added && n.budgetKeeps(len(n.members)) != nil {
			// The node a client asked checked the add as it proposed it,
			// on its own budget and member list (budgetKeeps): this
			// member's budget is smaller, or another add was asked of
			// another node at once. It applies the add as every member
			// does, and says so.
			n.logf("a memory budget of %d bytes does not keep the cluster's %d members, which need at least %d bytes: every member should run with the same budget (#760)",
				n.st.budget, len(n.members), leastBudget(len(n.members)-1))
		}
	}
	n.confState = n.rn.ApplyConfChange(cc)
	n.storage.confIndex = index
	n.storage.confsApplied(index)
	if origin == n.id {
		n.answerMemberRequest(seq, rerr)
	}
	if rerr == nil && cc.GetType() == pb.ConfChangeRemoveNode && cc.GetNodeId() == n.id {
		return ErrRemoved
	}
	if n.shell != nil {
		n.shell.membersChanged()
	}
	return nil
}

// changeMembers takes change cc, of member m, that checkConfChange let
// pass, into the member list, and reports whether it added a member.
// origin is the node that proposed it, 0 for the bootstrap's.
func (n *node) changeMembers(cc *pb.ConfChange, m member, origin uint64) bool {
	switch i := n.memberAt(cc.GetNodeId()); cc.GetType() {
	case pb.ConfChangeAddNode, pb.ConfChangeAddLearnerNode:
		if i >= 0 {
			n.members[i].learner = false
			return false
		}
		m.id, m.learner = cc.GetNodeId(), cc.GetType() == pb.ConfChangeAddLearnerNode
		m.seed = origin == 0
		n.members = append(n.members, m)
		slices.SortFunc(n.members, func(a, b member) int { return compareIDs(a.id, b.id) })
		return true
	case pb.ConfChangeRemoveNode:
		n.members = slices.Delete(n.members, i, i+1)
		if n.removed == nil {
			n.removed = map[uint64]bool{}
		}
		n.removed[cc.GetNodeId()] = true
	case pb.ConfChangeUpdateNode:
		if !planted.On("B28") {
			// Planted (B28): the change is answered, and the peer URLs
			// stay as they were.
			n.members[i].peerURLs = m.peerURLs
		}
	}
	return false
}

func compareIDs(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// applyMemberAttrs applies a member's announcement, committed at index.
func (n *node) applyMemberAttrs(req []byte, index uint64) error {
	m, epoch, err := parseAnnouncement(req)
	if err != nil {
		return badRequest(err)
	}
	return n.applyAnnouncement(&m, epoch, index)
}

// publishEvery is how often a node proposes its announcement again while
// the member list does not have it.
const publishEvery = time.Second

// publish proposes the node's announcement: its name, client URLs, newest
// format and run, and the epoch it confirms, while it has one to make.
// testUnannounced, if set, is a node that announces no budget: a test's
// member whose budget the others do not know, as an older release's
// during an upgrade (#1039's alarm-only path).
var testUnannounced atomic.Uint64

// announcedBudget is the budget this node announces: its own, or none for
// testUnannounced.
func (n *node) announcedBudget() int64 {
	if testUnannounced.Load() == n.id {
		return 0
	}
	return n.st.budget
}

func (n *node) publish() {
	i := n.memberAt(n.id)
	if i < 0 || n.now.Before(n.publishAt) || !n.announces(&n.members[i]) {
		return
	}
	n.publishAt = n.now.Add(publishEvery)
	self := member{id: n.id, name: n.self.name, clientURLs: n.self.clientURLs, format: maxFormat, run: n.run, budget: n.announcedBudget(), ring: n.ringBytes()}
	n.addOp(noHandle, kMemberAttrs, appendAnnouncement(&self, n.formatEpoch))
}

// encodeMembers appends the member list: a count, then each member's
// length and Member message; then the removed IDs, a count and each.
func (n *node) encodeMembers(b []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(n.members)))
	for i := range n.members {
		m := appendMemberState(nil, &n.members[i])
		b = binary.AppendUvarint(b, uint64(len(m)))
		b = append(b, m...)
	}
	ids := make([]uint64, 0, len(n.removed))
	for id := range n.removed {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	b = binary.AppendUvarint(b, uint64(len(ids)))
	for _, id := range ids {
		b = binary.AppendUvarint(b, id)
	}
	b = binary.AppendUvarint(b, uint64(len(n.alarms)))
	for _, a := range n.alarms {
		b = binary.AppendUvarint(b, a.member)
		b = binary.AppendUvarint(b, a.typ)
	}
	b = binary.AppendUvarint(b, uint64(n.downgrade))
	b = binary.AppendUvarint(b, uint64(n.format))
	b = binary.AppendUvarint(b, n.formatEpoch)
	auth := n.auth
	if auth == nil {
		auth = newAuthStore()
	}
	return auth.encode(b)
}

// ckptMembers is the member list a checkpoint holds, with the raised
// alarms and the version gate's state.
type ckptMembers struct {
	members []member
	removed map[uint64]bool
	alarms  []alarm
	// downgrade is the minor version a downgrade is on to, 0 for none.
	downgrade   int64
	format      uint8
	formatEpoch uint64
	auth        *authStore
}

// takeMembers takes the member list a checkpoint holds.
func (n *node) takeMembers(cm *ckptMembers) error {
	n.members, n.removed = cm.members, cm.removed
	// A checkpoint keeps no alarm's mark as raised ahead: each it holds
	// stays up until a disarm, as a certain one.
	n.alarms, n.ahead = cm.alarms, nil
	n.downgrade = cm.downgrade
	n.format, n.formatEpoch = cm.format, cm.formatEpoch
	n.auth = cm.auth
	n.authChanged()
	clear(n.tokens)
	n.alarmsChanged()
	if n.format > maxFormat {
		return tooOld(n.format)
	}
	return nil
}

// readMembers reads what encodeMembers wrote.
func (cr *ckptReader) readMembers() (ckptMembers, error) {
	var cm ckptMembers
	k, err := cr.uvarint()
	if err != nil {
		return cm, err
	}
	for range k {
		l, err := cr.uvarint()
		if err != nil {
			return cm, err
		}
		b, err := cr.bytes(l)
		if err != nil {
			return cm, err
		}
		m, err := parseMember(b)
		if err != nil {
			return cm, err
		}
		cm.members = append(cm.members, m)
	}
	if k, err = cr.uvarint(); err != nil {
		return cm, err
	}
	cm.removed = map[uint64]bool{}
	for range k {
		id, err := cr.uvarint()
		if err != nil {
			return cm, err
		}
		cm.removed[id] = true
	}
	if k, err = cr.uvarint(); err != nil {
		return cm, err
	}
	for range k {
		var a alarm
		if a.member, err = cr.uvarint(); err != nil {
			return cm, err
		}
		if a.typ, err = cr.uvarint(); err != nil {
			return cm, err
		}
		cm.alarms = append(cm.alarms, a)
	}
	d, err := cr.uvarint()
	if err != nil {
		return cm, err
	}
	cm.downgrade = int64(d)
	f, err := cr.uvarint()
	if err != nil {
		return cm, err
	}
	cm.format = uint8(min(f, 255))
	if cm.formatEpoch, err = cr.uvarint(); err != nil {
		return cm, err
	}
	cm.auth, err = cr.readAuth()
	return cm, err
}

// A node that joins a running cluster asks a member for the list first:
// its hello is membersAsk, of no cluster, and the member answers with its
// cluster's ID and the list, as a checkpoint holds it.
const membersAsk = ^uint64(0)

// answerMembers answers a node that asks for the member list, in the
// accept goroutine, with the list the loop has.
func (l *loop) answerMembers(s *sock) error {
	got := make(chan []byte, 1)
	l.post(func() error {
		got <- l.n.membersAnswer()
		return nil
	})
	select {
	case b := <-got:
		putFrame(s, b)
		return flushAll(s)
	case <-time.After(snapTimeout):
		return errors.New("the loop did not answer")
	case <-l.ctx.Done():
		return l.ctx.Err()
	}
}

// membersAnswer is the answer to a node that asks for the member list:
// the cluster's ID and the list, with an empty auth store. Any holder of
// a peer certificate may ask, before its cluster is known, and a joining
// node reads the members alone; the auth store's users, password hashes
// and roles went with it (#689's area-2 review).
func (n *node) membersAnswer() []byte {
	auth := n.auth
	n.auth = nil
	b := n.encodeMembers(binary.LittleEndian.AppendUint64(nil, n.clusterID))
	n.auth = auth
	return b
}

// RemoteMembers asks the members at addrs, one after another, for their
// cluster's ID and member list, through the peer TLS cfg: a node that
// joins a running cluster learns its ID there.
// sys is the simulator's, nil in the real binary (Config.Sys).
func RemoteMembers(ctx context.Context, sys Sys, cfg *tls.Config, addrs []string) ([]Member, uint64, error) {
	env, err := newSysEnv(&Config{Sys: sys})
	if err != nil {
		return nil, 0, err
	}
	var errs []error
	for _, addr := range addrs {
		ms, cluster, err := askMembers(ctx, env, cfg, addr)
		if err == nil {
			return ms, cluster, nil
		}
		// A cancel shuts the socket down, which a read reports as the
		// peer's end: the lookup was canceled, and asks no other member.
		if cerr := ctx.Err(); cerr != nil {
			return nil, 0, fmt.Errorf("ask %s for the member list: %w", addr, cerr)
		}
		errs = append(errs, fmt.Errorf("%s: %w", addr, err))
	}
	return nil, 0, fmt.Errorf("no member answered with the member list: %w", errors.Join(errs...))
}

func askMembers(ctx context.Context, sys sysEnv, cfg *tls.Config, addr string) ([]Member, uint64, error) {
	nc, err := sys.dial(ctx, addr, 0)
	if err != nil {
		return nil, 0, err
	}
	c := cfg.Clone()
	c.ServerName, _, _ = net.SplitHostPort(addr)
	h, err := handshake(ctx, sys, nc, c, kindPeerOut)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = sysClose(h.fd) }()
	if err := sys.blocking(h.fd, snapTimeout); err != nil {
		return nil, 0, err
	}
	defer interruptOn(ctx, h.fd)()
	s := newSock(h, &counters{})
	s.put(peerHelloBytes(membersAsk, 0, 0, ""))
	if err := flushAll(s); err != nil {
		return nil, 0, err
	}
	b, err := readFrame(s)
	if err != nil {
		return nil, 0, err
	}
	if len(b) < 8 {
		return nil, 0, errors.New("a short answer")
	}
	cr := &ckptReader{r: bufio.NewReader(bytes.NewReader(b[8:]))}
	cm, err := cr.readMembers()
	if err != nil {
		return nil, 0, err
	}
	out := make([]Member, 0, len(cm.members))
	for _, m := range cm.members {
		out = append(out, Member{ID: m.id, Name: m.name, PeerURLs: m.peerURLs, ClientURLs: m.clientURLs})
	}
	return out, binary.LittleEndian.Uint64(b), nil
}
