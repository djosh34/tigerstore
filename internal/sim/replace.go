package sim

import (
	"math"
	"slices"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/simfs"
)

// replace replaces n, fenced for good, the way an operator would
// (Config.Replace, #495): after 1 to 20 s, it removes n's member through
// the leader, empties n's disk, adds a member at n's peer URL, and starts
// n as that member, which joins the running cluster. Each call goes again
// until it is done; one that got no answer is resolved by a linearizable
// member list first, as the membership work does. With no quorum there
// is no leader, so nothing is replaced.
func (s *Sim) replace(n *node) {
	s.mu.Lock()
	wait, old, url, fencedAt := replaceWait(Second+s.rng.Int64N(19*Second), s.now(), s.stopAt), n.id, peerURL(n.idx), n.since
	s.mu.Unlock()
	if !s.sleep(wait) {
		return
	}
	s.mu.Lock()
	s.tracef("node %d: an operator replaces it", old)
	s.mu.Unlock()
	if !s.memberCall(&pb.MemberRemoveRequest{ID: old}, func(ms []*pb.Member) bool {
		return !slices.ContainsFunc(ms, func(m *pb.Member) bool { return m.ID == old })
	}) {
		return
	}
	var id uint64
	if !s.memberCall(&pb.MemberAddRequest{PeerURLs: []string{url}}, func(ms []*pb.Member) bool {
		i := slices.IndexFunc(ms, func(m *pb.Member) bool { return slices.Contains(m.PeerURLs, url) })
		if i >= 0 {
			id = ms[i].ID
		}
		return i >= 0
	}) {
		return
	}
	s.mu.Lock()
	// The operator empties the disk: the node starts as a new member.
	disk := simfs.New()
	disk.Capacity = s.diskCapacity()
	disk.KeepIn(s.pages, keepPages)
	// The times the old member stalled or started again from its log stay,
	// for the checks of the calls made to it. From its fence until the new
	// member caught up with what the cluster applied when it joined, and
	// then had the time to recover (caughtUpTo), the node is excused
	// as a stalled one is; the liveness rule holds the other nodes as
	// before. The end's checks still require it to catch up.
	stalls := replaceStalls(n.stalls, fencedAt)
	*n = node{
		idx: n.idx, id: id, disk: disk, addrs: n.addrs, wake: n.wake, gen: n.gen, joins: true, since: s.now(),
		stalls: stalls, reloads: n.reloads, fromLog: n.fromLog, installs: n.installs, catchUp: max(s.applied, 1), catchUpWin: len(stalls) - 1,
		fences: n.fences, damageStops: n.damageStops, leaderStops: n.leaderStops, faultDowns: n.faultDowns,
	}
	s.traceDisk(n)
	s.stats.Replaced++
	s.tracef("node %d: replaced by member %d on an empty disk", old, id)
	s.mu.Unlock()
	if err := s.start(n); err != nil {
		s.mu.Lock()
		s.fail("replacing node %d: start member %d: %w", old, id, err)
		s.mu.Unlock()
	}
}

// memberCall makes a membership call through the leader until done says
// the member list shows it, and reports false if the run ended first or
// failed: an acknowledged change whose answer does not show it fails the
// run. A call that got no answer is resolved by a linearizable member
// list before it goes again. An add has no client-chosen ID, so it waits for
// the node's own answer, as the membership work's does.
func (s *Sim) memberCall(req proto.Message, done func([]*pb.Member) bool) bool {
	timeout := s.cfg.ClientTimeout
	if _, ok := req.(*pb.MemberAddRequest); ok {
		timeout = 0
	}
	list := false
	for {
		s.mu.Lock()
		i, stopped := s.leaderIdx(), s.now() >= s.stopAt
		s.mu.Unlock()
		if stopped {
			return false
		}
		if i < 0 {
			if !s.sleep(100 * Millisecond) {
				return false
			}
			continue
		}
		call := req
		if list {
			call = &pb.MemberListRequest{Linearizable: true}
		}
		resp, err := s.call(s.nodes[i], call, timeout)
		if err == nil {
			r, ok := resp.(interface{ GetMembers() []*pb.Member })
			if ok && done(r.GetMembers()) {
				return true
			}
			if !ok || !list {
				// An acknowledged change must show in its own answer, as
				// the membership work requires (memberReply).
				s.mu.Lock()
				s.fail("replace: %v acknowledged but answered %v", call, resp)
				s.mu.Unlock()
				return false
			}
		}
		// Unanswered, or the list does not show it yet.
		list = err != nil
		s.mu.Lock()
		s.tracef("membership call %T: %v", call, err)
		s.mu.Unlock()
		if !s.sleep(500 * Millisecond) {
			return false
		}
	}
}

// replaceWait is the operator's wait drawn, cut so that the replacement
// starts 2 s before the clients stop at the latest: a wait of up to 20 s
// outlasted them, and the fenced node was never replaced though a quorum
// survived (#772). It waits 1 s at least.
func replaceWait(drawn, now, stopAt int64) int64 {
	return max(min(drawn, stopAt-now-2*Second), Second)
}

// replaceStalls is the excuse windows of a node replaced at fencedAt: the
// ones before, a window a member replacing it before left open, as it was
// fenced again before it caught up, ending at the fence, and the new
// member's from the fence until it catches up (caughtUpTo). The open one
// excused calls to the node for the rest of the run (#772).
func replaceStalls(stalls [][2]int64, fencedAt int64) [][2]int64 {
	out := slices.Clone(stalls)
	for i := range out {
		if out[i][1] == math.MaxInt64 {
			out[i][1] = fencedAt
		}
	}
	return append(out, [2]int64{fencedAt, math.MaxInt64})
}

// caughtUpTo notes that n holds the entries to index, by an apply or a
// snapshot's install: a replacing member that reached what the cluster
// had applied when it joined (catchUp) is held by the liveness rule once
// it had the time to recover (replace). The lock is held.
func (s *Sim) caughtUpTo(n *node, index uint64) {
	if n.catchUp > 0 && index >= n.catchUp {
		n.stalls[n.catchUpWin][1] = s.now() + max(s.cfg.Faults.MaxDown, Second) + s.cfg.LiveAfter
		n.catchUp = 0
	}
}
