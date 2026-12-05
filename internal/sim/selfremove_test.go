package sim

import (
	"context"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// The membership work adds and promotes a second voter, then removes it
// through whichever node leads. On main, seeds 9, 182, 228, 260, 279 and
// 295 of the 300-seed sweep stopped at three of four membership changes:
// a removing leader exited before its survivor learned the commit (#922).
// SIM_SEED=1 SIM_SEEDS=300 runs the qualification sweep under gosim.
func TestSelfRemovalOneVoterMembership(t *testing.T) {
	simrun.Seeds(t, 1, 16, func(t *testing.T, seed uint64) Stats {
		cfg := wlMembershipConfig(seed)
		cfg.Nodes = 1
		res := run(t, cfg)
		for stage, count := range res.Stats.MembershipChanges {
			if count != 1 {
				t.Fatalf("seed %d: stage %d completed %d times", seed, stage, count)
			}
		}
		checkers(t, res)
		return res.Stats
	}, nil)
}

// TestARemovedLeaderReplaysItsRemovalBehindTheFence is #924: of two
// voters, the leader removes itself, and the survivor drops every message
// of the leader that carries the removal's commit. The leader crashes once
// that commit is durable, inside its wait for the survivor to know it, and
// starts again. Its start replays the removal; it must stay up, as Raft
// still counts it among the voters, until the survivor learned the commit,
// so that the survivor leads alone and takes a put. Before, the start
// stopped at once on the removal it replayed, and the survivor waited for
// its vote for good.
func TestARemovedLeaderReplaysItsRemovalBehindTheFence(t *testing.T) {
	if simrun.Drive(t, 924) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(924)
		cfg.Nodes = 1
		cfg.Membership = true
		cfg.Faults = Faults{}
		s, err := newSim(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if t.Failed() {
				explainSim(t, cfg, s)
			}
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		lead, survivor := s.nodes[0], s.nodes[1]
		survivor.inactive = true
		if err := s.start(lead); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		// call retries req through n until it succeeds, for up to 20 s.
		call := func(n *node, req proto.Message) proto.Message {
			t.Helper()
			for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(500 * time.Millisecond) {
				cctx, ccancel := context.WithTimeout(ctx, 2*time.Second)
				resp, err := s.callWL(n.proc, req, cctx)
				ccancel()
				if err == nil {
					return resp
				}
				if time.Now().After(deadline) {
					s.mu.Lock()
					defer s.mu.Unlock()
					t.Fatalf("%T through node %d: %v (run: %v)", req, n.id, err, s.err)
				}
			}
		}
		time.Sleep(2 * time.Second)
		add := call(lead, &pb.MemberAddRequest{PeerURLs: []string{memberURL}, IsLearner: true}).(*pb.MemberAddResponse)
		s.mu.Lock()
		survivor.id, survivor.inactive = add.GetMember().GetID(), false
		s.mu.Unlock()
		if err := s.start(survivor); err != nil {
			t.Fatal(err)
		}
		call(lead, &pb.MemberPromoteRequest{ID: survivor.id})
		time.Sleep(2 * time.Second)

		s.mu.Lock()
		removal := lead.appended + 1
		survivor.drop = func(m *raftpb.Message) bool { return m.GetFrom() == lead.id && m.GetCommit() >= removal }
		s.mu.Unlock()
		go func() { _, _ = s.callWL(lead.proc, &pb.MemberRemoveRequest{ID: lead.id}, ctx) }()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
			s.mu.Lock()
			if lead.hs.commit >= removal {
				s.crash(lead)
				survivor.drop = nil
				s.mu.Unlock()
				break
			}
			s.mu.Unlock()
			if time.Now().After(deadline) {
				t.Fatalf("the removal at %d did not commit durably on node %d in 10 s", removal, lead.id)
			}
		}
		if err := s.start(lead); err != nil {
			t.Fatal(err)
		}
		call(survivor, &pb.PutRequest{Key: []byte("after"), Value: []byte("x")})
	})
}

// TestARemovedFollowerOutlivesTheLeadersLostCommit is #950: of two voters,
// the leader removes the follower while its own log syncs take a second
// each. The follower makes the removal's commit durable, so it applies the
// removal, and then logs a put the leader has not synced. The leader
// crashes before its own commit of the removal is durable, and starts
// again with both voters and the shorter log, so it cannot win. The
// follower must stay, fenced, and campaign (leaveApplied): the cluster
// then takes a put, and the follower stops once the leader knows its
// removal. Before, the follower stopped on its apply, as etcd's does, and
// the leader waited for its vote for good (TestSelfRemovalOneVoterMembership
// seed 6 on #933).
func TestARemovedFollowerOutlivesTheLeadersLostCommit(t *testing.T) {
	if simrun.Drive(t, 950) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(950)
		cfg.Nodes = 1
		cfg.Membership = true
		cfg.Faults = Faults{}
		s, err := newSim(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if t.Failed() {
				explainSim(t, cfg, s)
			}
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		lead, follower := s.nodes[0], s.nodes[1]
		follower.inactive = true
		if err := s.start(lead); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		call := func(n *node, req proto.Message) proto.Message {
			t.Helper()
			for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(500 * time.Millisecond) {
				cctx, ccancel := context.WithTimeout(ctx, 2*time.Second)
				resp, err := s.callWL(n.proc, req, cctx)
				ccancel()
				if err == nil {
					return resp
				}
				if time.Now().After(deadline) {
					s.mu.Lock()
					defer s.mu.Unlock()
					t.Fatalf("%T through node %d: %v (run: %v)", req, n.id, err, s.err)
				}
			}
		}
		time.Sleep(2 * time.Second)
		add := call(lead, &pb.MemberAddRequest{PeerURLs: []string{memberURL}, IsLearner: true}).(*pb.MemberAddResponse)
		s.mu.Lock()
		follower.id, follower.inactive = add.GetMember().GetID(), false
		s.mu.Unlock()
		if err := s.start(follower); err != nil {
			t.Fatal(err)
		}
		call(lead, &pb.MemberPromoteRequest{ID: follower.id})
		time.Sleep(2 * time.Second)

		s.mu.Lock()
		removal := lead.appended + 1
		lead.syncFor = Second
		s.mu.Unlock()
		go func() { _, _ = s.callWL(lead.proc, &pb.MemberRemoveRequest{ID: follower.id}, ctx) }()
		// A put proposed while the leader's sync of the removal runs: the
		// follower logs it too, and the leader syncs it a second later at
		// the earliest. The leader then starts again with the shorter log
		// and cannot win: the fenced follower must campaign (seed 6).
		time.Sleep(200 * time.Millisecond)
		go func() { _, _ = s.callWL(lead.proc, &pb.PutRequest{Key: []byte("tail"), Value: []byte("x")}, ctx) }()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
			s.mu.Lock()
			// The follower applies its removal, or fences it, once its
			// durable commit covers it (#823).
			if follower.proc == nil || follower.hs.commit >= removal {
				switch {
				case lead.hs.commit >= removal:
					s.mu.Unlock()
					t.Fatalf("the leader's commit of the removal at %d was durable before the follower's", removal)
				case follower.durableLast <= removal || lead.durableLast >= follower.durableLast:
					s.mu.Unlock()
					t.Fatalf("the follower's log, to %d, holds nothing past the removal at %d that the leader's, to %d, lacks", follower.durableLast, removal, lead.durableLast)
				}
				s.crash(lead)
				lead.syncFor = 0
				s.mu.Unlock()
				break
			}
			s.mu.Unlock()
			if time.Now().After(deadline) {
				t.Fatalf("the follower's commit did not cover its removal at %d in 10 s", removal)
			}
		}
		if err := s.start(lead); err != nil {
			t.Fatal(err)
		}
		call(lead, &pb.PutRequest{Key: []byte("after"), Value: []byte("x")})
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			s.mu.Lock()
			stopped := follower.proc == nil
			s.mu.Unlock()
			if stopped {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("the removed follower did not stop once the leader knew its removal")
			}
		}
	})
}

// TestAFencedRemovalEndsAfterItsOldVotersAreRemoved is #994: of five
// voters, node 1 is cut off from nodes 3, 4 and 5 and removed through node
// 2, which leads; the cluster then removes 3, 4 and 5 too. Node 1 fences
// its removal until a quorum of the five old voters has noticed, and only
// node 2 is left to tell it: node 2's notice names 3, 4 and 5 as removed,
// after node 1, and they count. Node 1 must stop. Before, it waited for
// their own notices for good.
func TestAFencedRemovalEndsAfterItsOldVotersAreRemoved(t *testing.T) {
	if simrun.Drive(t, 994) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(994)
		cfg.Nodes = 5
		cfg.Membership = true // the removed nodes stop as members do
		cfg.Faults = Faults{}
		s, err := newSim(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if t.Failed() {
				explainSim(t, cfg, s)
			}
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		for _, n := range s.nodes[:5] {
			if err := s.start(n); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		call := func(n *node, req proto.Message) {
			t.Helper()
			for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(500 * time.Millisecond) {
				cctx, ccancel := context.WithTimeout(ctx, 2*time.Second)
				_, err := s.callWL(n.proc, req, cctx)
				ccancel()
				if err == nil {
					return
				}
				if time.Now().After(deadline) {
					s.mu.Lock()
					defer s.mu.Unlock()
					t.Fatalf("%T through node %d: %v (run: %v)", req, n.id, err, s.err)
				}
			}
		}
		time.Sleep(3 * time.Second)
		one, two := s.nodes[0], s.nodes[1]
		s.mu.Lock()
		lead := s.leaderIdx()
		s.mu.Unlock()
		if lead < 0 {
			t.Fatal("no leader after 3 s")
		}
		if lead != 1 {
			call(s.nodes[lead], &pb.MoveLeaderRequest{TargetID: two.id})
		}
		s.mu.Lock()
		mask, k := s.allLinks(), 0
		for i := range s.links {
			for j := range s.links[i] {
				if i == j {
					continue
				}
				if i == 0 && j >= 2 || j == 0 && i >= 2 {
					mask &^= 1 << k
				}
				k++
			}
		}
		s.setLinks(mask)
		s.mu.Unlock()
		call(two, &pb.MemberRemoveRequest{ID: one.id})
		// The removal's index, as the nodes applied it: node 2 answered
		// the call once it applied the entry (#1006's re-check).
		s.mu.Lock()
		var removal uint64
		for i := uint64(1); i <= s.maxLogged && removal == 0; i++ {
			r, ok := s.log.get(i)
			if !ok || !r.known || r.typ != raftpb.EntryConfChange {
				continue
			}
			var cc raftpb.ConfChange
			if proto.Unmarshal(s.log.bytes(r), &cc) == nil && cc.GetType() == raftpb.ConfChangeRemoveNode && cc.GetNodeId() == one.id {
				removal = i
			}
		}
		s.mu.Unlock()
		if removal == 0 {
			t.Fatal("no node applied node 1's removal, which node 2 answered")
		}
		// Node 1 fences its removal: its durable commit covers it, and it
		// stays up, with only voter 2's notice of five. Stopped before,
		// on a notice with no removal of its own logged, the scenario
		// shows nothing of the list (#1006's review).
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			s.mu.Lock()
			fenced, stopped := one.hs.commit >= removal, one.proc == nil
			s.mu.Unlock()
			if stopped {
				t.Fatal("node 1 stopped before it fenced its removal: the scenario does not reach the fence")
			}
			if fenced {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node 1's commit did not cover its removal at %d in 10 s", removal)
			}
		}
		for _, n := range s.nodes[2:5] {
			call(two, &pb.MemberRemoveRequest{ID: n.id})
		}
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			s.mu.Lock()
			stopped, runErr := one.proc == nil, s.err
			s.mu.Unlock()
			if stopped {
				// Its stop is the end only if the run's checks held.
				if runErr != nil {
					t.Fatalf("node 1 stopped, but the run failed: %v", runErr)
				}
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("node 1 stayed up, fenced, after its old voters 3, 4 and 5 were removed")
			}
		}
	})
}
