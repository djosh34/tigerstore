package sim

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/core"
	"github.com/djosh34/tigerstore/internal/mvcc"
	"github.com/djosh34/tigerstore/internal/simfs"
	"github.com/djosh34/tigerstore/internal/simrun"
	"github.com/djosh34/tigerstore/internal/wal"
	"github.com/djosh34/tigerstore/internal/wl"
)

// TestLivenessExcusesATimeoutOnANodeWhoseLeaderStoppedOnDamage checks
// that the liveness rule excuses a write to a sound node that named as
// leader one that stopped on damage it found, and that ended in the
// client's own timeout within its deadline: in flight at the stop
// (client 5 of TestScenarios seed 99), or begun after it while the node
// still named that leader (client 4 of seed 99). A write the node
// forwarded to that leader waits until the request timeout drops it, 7 s,
// as etcd's does (#1058). The call stays ambiguous for the history's
// check. A call begun after the node named another leader, one to a node
// whose leader did not stop, one that ended before the stop, one that
// ended otherwise, as by the server's own answer, one that ended past its
// deadline, one to another node, and a range, serializable or
// linearizable, still fail (#1067's ruling).
func TestLivenessExcusesATimeoutOnANodeWhoseLeaderStoppedOnDamage(t *testing.T) {
	s, err := newSim(DefaultConfig(1))
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.LiveFrom = 1
	at, deadline := int64(200)*Second, s.cfg.ClientTimeout
	if deadline <= 0 {
		t.Fatalf("the default client timeout is %d, want one", deadline)
	}
	if !ambiguous(errClientTimeout) {
		t.Fatal("a call the client timed out is not ambiguous, so the history's check would take it as not done")
	}
	timedOut := func(call int64) Record {
		return Record{Client: 1, Node: 1, Call: call, Return: call + deadline, Err: errClientTimeout, Ambiguous: true}
	}
	// The leader stopped 20 ms into the call at at, and the node named
	// another 1.6 s after the stop.
	stop := leaderStop{lead: 2, at: at + 20*Millisecond, until: at + 1620*Millisecond}
	open := stop
	open.until = math.MaxInt64
	answer := status.Error(codes.Unavailable, "etcdserver: request timed out")
	for _, c := range []struct {
		name    string
		r       Record
		node    int
		stops   []leaderStop
		excused bool
	}{
		{"in flight when its leader stopped on damage", timedOut(at), 1, []leaderStop{stop}, true},
		{"in flight when its leader stopped, as it ended", timedOut(stop.at - deadline), 1, []leaderStop{stop}, true},
		{"begun after the stop, while the node still named that leader", timedOut(stop.at + Millisecond), 1, []leaderStop{stop}, true},
		{"begun at the stop", timedOut(stop.at), 1, []leaderStop{stop}, true},
		{"begun while the node still named that leader at the end", timedOut(stop.at + 10*Second), 1, []leaderStop{open}, true},
		{"begun as the node named another leader", timedOut(stop.until), 1, []leaderStop{stop}, false},
		{"begun after the node named another leader", timedOut(stop.until + Second), 1, []leaderStop{stop}, false},
		{"its leader did not stop", timedOut(at), 1, nil, false},
		{"ended before its leader stopped", timedOut(stop.at - deadline - Millisecond), 1, []leaderStop{stop}, false},
		{"another node's leader stopped", timedOut(at), 2, []leaderStop{stop}, false},
		{"the server answered it", Record{Client: 1, Node: 1, Call: at, Return: at + 100*Millisecond, Err: answer, Ambiguous: true}, 1, []leaderStop{stop}, false},
		{"in flight at the stop, ended past its deadline of it", Record{Client: 1, Node: 1, Call: at, Return: at + 3*deadline, Err: errClientTimeout, Ambiguous: true}, 1, []leaderStop{stop}, false},
		{"in flight at the stop, ended past its own deadline but within its deadline of the stop", Record{Client: 1, Node: 1, Call: at, Return: at + deadline + 10*Millisecond, Err: errClientTimeout, Ambiguous: true}, 1, []leaderStop{stop}, false},
		{"begun in the span, ended past its deadline", Record{Client: 1, Node: 1, Call: stop.at + Millisecond, Return: stop.at + Millisecond + 2*deadline, Err: errClientTimeout, Ambiguous: true}, 1, []leaderStop{stop}, false},
		// Only a write forwarded to the stopped leader is lost with it. A
		// serializable range the node answers alone waits on no leader,
		// and wl asks a new leader for a linearizable one's read index
		// itself: a range that still times out is counted (#1067's
		// ruling).
		{"a write, in flight at the stop", withReq(timedOut(at), &pb.PutRequest{Key: []byte("k"), Value: []byte("v")}), 1, []leaderStop{stop}, true},
		{"a serializable range, in flight at the stop", withReq(timedOut(at), &pb.RangeRequest{Key: []byte("k"), Serializable: true}), 1, []leaderStop{stop}, false},
		{"a linearizable range, in flight at the stop", withReq(timedOut(at), &pb.RangeRequest{Key: []byte("k")}), 1, []leaderStop{stop}, false},
	} {
		for _, n := range s.nodes {
			n.fenced, n.fences, n.damageStops, n.faultDowns, n.leaderStops = false, nil, nil, nil, nil
		}
		s.nodes[c.node].leaderStops = c.stops
		r := c.r
		if err := s.checkLive(liveHistory(&r)); (err == nil) != c.excused {
			t.Errorf("%s: the rule gave %v, want excused %v", c.name, err, c.excused)
		}
		if !r.Ambiguous {
			t.Errorf("%s: the rule left the call not ambiguous", c.name)
		}
	}
}

// A leader that stops on damage it found opens, on each other node whose
// process named it as leader, a span of still naming it, what the
// liveness rule reads (#1058). The span closes at the node's first turn
// that names another leader or term, or none.
func TestALeadersDamageStopOpensASpanUntilTheNodeNamesAnother(t *testing.T) {
	if simrun.Drive(t, 1058) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		s := oneLeader(t, 1058)
		defer func() {
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		leader, knew, terms, stoppedAt := stopNamed(t, s, theLeader(t, s), rot, mvcc.ErrBadValue)
		s.mu.Lock()
		if got := leader.damageStops; len(got) != 1 || got[0] != stoppedAt {
			s.mu.Unlock()
			t.Fatalf("leader %d stopped on damage at %d, and its damage stops are %v", leader.id, stoppedAt, got)
		}
		for _, n := range s.nodes {
			var want []leaderStop
			if slices.Contains(knew, n) {
				want = []leaderStop{{lead: leader.id, term: terms[n], at: stoppedAt, until: math.MaxInt64}}
			}
			if !slices.Equal(n.leaderStops, want) {
				t.Errorf("after leader %d stopped on damage at %d, node %d recorded %v, want %v", leader.id, stoppedAt, n.id, n.leaderStops, want)
			}
		}
		s.mu.Unlock()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			s.mu.Lock()
			named := 0
			for _, n := range knew {
				if n.proc != nil && n.proc.leader() != leader.id {
					named++
				}
			}
			now := s.now()
			var spans [][]leaderStop
			for _, n := range knew {
				spans = append(spans, slices.Clone(n.leaderStops))
			}
			s.mu.Unlock()
			if named == len(knew) {
				for i, n := range knew {
					if w := spans[i]; len(w) != 1 || w[0].until <= stoppedAt || w[0].until > now {
						t.Fatalf("node %d named another leader by %d, and its spans are %v, want one from %d closed by then", n.id, now, w, stoppedAt)
					}
				}
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("the other nodes did not name another leader within 10 s of its stop")
			}
		}
	})
}

// A follower's damage stop opens no span; a leader's span on a node
// closes when that node's process stops, as by a crash (#1058).
func TestANodesLeaderStopSpanClosesWhenItsProcessStops(t *testing.T) {
	if simrun.Drive(t, 2058) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		s := oneLeader(t, 2058)
		defer func() {
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		follower, _, _, _ := stopNamed(t, s, aFollower(t, s), rot, mvcc.ErrBadValue)
		s.mu.Lock()
		for _, n := range s.nodes {
			if len(n.leaderStops) != 0 {
				s.mu.Unlock()
				t.Fatalf("after follower %d stopped on damage, node %d recorded %v, want none", follower.id, n.id, n.leaderStops)
			}
		}
		s.mu.Unlock()
		leader, knew, terms, stoppedAt := stopNamed(t, s, theLeader(t, s), rot, mvcc.ErrBadValue)
		other := knew[0]
		time.Sleep(100 * time.Millisecond)
		s.mu.Lock()
		defer s.mu.Unlock()
		crashedAt := s.now()
		s.crash(other)
		want := []leaderStop{{lead: leader.id, term: terms[other], at: stoppedAt, until: crashedAt}}
		if !slices.Equal(other.leaderStops, want) {
			t.Errorf("node %d crashed at %d after its leader %d stopped on damage at %d: its spans are %v, want %v", other.id, crashedAt, leader.id, stoppedAt, other.leaderStops, want)
		}
	})
}

// oneLeader starts a run of seed's default cluster without faults and
// waits until every node names one leader.
func oneLeader(t *testing.T, seed uint64) *Sim {
	cfg := DefaultConfig(seed)
	cfg.Faults = Faults{}
	s, err := newSim(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range s.nodes {
		if err := s.start(n); err != nil {
			t.Fatal(err)
		}
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		s.mu.Lock()
		named := 0
		if lead := s.leaderIdx(); lead >= 0 {
			for _, n := range s.nodes {
				if n.proc != nil && n.proc.leader() == s.nodes[lead].id {
					named++
				}
			}
		}
		s.mu.Unlock()
		if named == len(s.nodes) {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatal("the nodes did not all name one leader within 10 s")
		}
	}
}

// leaderAndFollowers returns s's leader and the other nodes.
func leaderAndFollowers(s *Sim) (*node, []*node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	leader := s.nodes[s.leaderIdx()]
	var others []*node
	for _, n := range s.nodes {
		if n != leader {
			others = append(others, n)
		}
	}
	return leader, others
}

// stopNamed stops the process of the node pick chooses on err, after
// prepare, and reads in the same hold of the lock the other running sound
// nodes whose process names that node as leader (knew) and the term each
// running node's last turn showed. In the race build the nodes' loops run
// between two holds of the lock, so a test that read them in one and
// stopped the node in another could find a turn between (#1072). pick and
// prepare run with the lock held. A leader that no node names shows
// nothing, and fails the test.
func stopNamed(t *testing.T, s *Sim, pick func() *node, prepare func(*node), err error) (n *node, knew []*node, terms map[*node]uint64, at int64) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	n = pick()
	terms = map[*node]uint64{}
	for _, m := range s.nodes {
		if m == n || m.proc == nil || m.proc.wl == nil {
			continue
		}
		terms[m] = m.proc.wl.turn.Term
		if m.proc.leader() == n.id && !m.damaged() {
			knew = append(knew, m)
		}
	}
	if s.leaderIdx() == n.idx && len(knew) == 0 {
		t.Fatalf("no node named leader %d at its stop: the test shows nothing", n.id)
	}
	if prepare != nil {
		prepare(n)
	}
	at = s.now()
	s.exitedLocked(n.proc, err)
	return n, knew, terms, at
}

// theLeader picks s's leader, for stopNamed.
func theLeader(t *testing.T, s *Sim) func() *node {
	return func() *node {
		i := s.leaderIdx()
		if i < 0 {
			t.Fatal("no leader to stop")
		}
		return s.nodes[i]
	}
}

// aFollower picks a running node other than s's leader, for stopNamed.
func aFollower(t *testing.T, s *Sim) func() *node {
	return func() *node {
		lead := s.leaderIdx()
		for _, n := range s.nodes {
			if n.idx != lead && n.proc != nil {
				return n
			}
		}
		t.Fatal("no follower to stop")
		return nil
	}
}

// rot marks n's disk rotted, as before a stop on a value that does not
// check (mvcc.ErrBadValue), for stopNamed.
func rot(n *node) { n.rotted = true }

// A damage stop opens a span only on each other sound node whose running
// process named the stopped node as leader, at the term it named, whether
// the stopping process still led or had stepped down in its last turn
// (#1062's Astra review). A node that named another leader, one whose
// disk is damaged, and one with no process open none.
func TestADamageStopOpensSpansOnlyOnSoundNodesNamingIt(t *testing.T) {
	cfg := DefaultConfig(1)
	cfg.Nodes = 5
	s, err := newSim(cfg)
	if err != nil {
		t.Fatal(err)
	}
	named := func(n *node, lead, term uint64) {
		n.proc = &proc{n: n, wl: &wlProc{turn: wl.TurnState{Lead: lead, Term: term}}}
	}
	stopped, sound, other, damaged, down := s.nodes[0], s.nodes[1], s.nodes[2], s.nodes[3], s.nodes[4]
	// The stopping process had stepped down: its last turn named node 3.
	named(stopped, other.id, 5)
	named(sound, stopped.id, 4)
	named(other, other.id, 5)
	named(damaged, stopped.id, 4)
	damaged.rotDamaged = true
	down.proc = nil
	s.mu.Lock()
	s.damageStopped(stopped)
	s.mu.Unlock()
	at := stopped.damageStops[0]
	for _, c := range []struct {
		n    *node
		want []leaderStop
	}{
		{stopped, nil},
		{sound, []leaderStop{{lead: stopped.id, term: 4, at: at, until: math.MaxInt64}}},
		{other, nil},
		{damaged, nil},
		{down, nil},
	} {
		if !slices.Equal(c.n.leaderStops, c.want) {
			t.Errorf("node %d: the spans are %v, want %v", c.n.id, c.n.leaderStops, c.want)
		}
	}
}

// A node's turn closes every open span of naming a stopped leader once it
// names another leader or term, or none, and its process's stop or start
// closes them too; a turn that names the same leader at the same term
// keeps them open (#1062's Astra review: the stopped node can start
// again and lead at a later term while a follower still names it).
func TestANodesSpansCloseOnAnotherLeaderOrTerm(t *testing.T) {
	open := func(lead, term uint64, at int64) leaderStop {
		return leaderStop{lead: lead, term: term, at: at, until: math.MaxInt64}
	}
	closed := leaderStop{lead: 1, term: 3, at: 10, until: 20}
	for _, c := range []struct {
		name       string
		lead, term uint64
		closes     bool
	}{
		{"the same leader at the same term", 1, 4, false},
		{"the same leader at a later term", 1, 5, true},
		{"another leader", 2, 4, true},
		{"no leader", 0, 4, true},
		{"its process stopped or started", 0, 0, true},
	} {
		n := &node{leaderStops: []leaderStop{closed, open(1, 4, 30), open(1, 4, 40)}}
		n.leaderKnown(50, c.lead, c.term)
		want := []leaderStop{closed, open(1, 4, 30), open(1, 4, 40)}
		if c.closes {
			want[1].until, want[2].until = 50, 50
		}
		if !slices.Equal(n.leaderStops, want) {
			t.Errorf("%s: the spans are %v, want %v", c.name, n.leaderStops, want)
		}
	}
}

// The stopped leader's own restart leaves open the span of a follower
// that still names it: only the follower's own turn, or its process's
// stop or start, closes it (#1058's ruling, #1062's Opus review).
func TestAStoppedLeadersRestartLeavesAFollowersSpanOpen(t *testing.T) {
	if simrun.Drive(t, 3058) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		s := oneLeader(t, 3058)
		defer func() {
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		leader, knew, terms, stoppedAt := stopNamed(t, s, theLeader(t, s), rot, mvcc.ErrBadValue)
		// The test starts the stopped leader again at once, not after the
		// run's restart delay, past which the followers may elect another
		// in the race build (#1072).
		if err := s.start(leader); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		still := 0
		for _, n := range knew {
			if n.proc == nil || n.proc.leader() != leader.id || n.proc.wl.turn.Term != terms[n] {
				continue
			}
			still++
			want := []leaderStop{{lead: leader.id, term: terms[n], at: stoppedAt, until: math.MaxInt64}}
			if !slices.Equal(n.leaderStops, want) {
				t.Errorf("node %d still names leader %d at term %d after its restart at %d, and its spans are %v, want %v", n.id, leader.id, terms[n], leader.since, n.leaderStops, want)
			}
		}
		if still == 0 {
			t.Fatalf("no follower still named leader %d when it started again at %d", leader.id, leader.since)
		}
	})
}

// A leader whose start again from its log, after a snapshot install or a
// failed fetch, finds the damage and ends the process takes the other
// damage-stop path in exited: it opens the same spans on the nodes that
// named it (#1062's combined re-check).
func TestALeaderStoppedOnDamageAtAReloadOpensTheSpans(t *testing.T) {
	if simrun.Drive(t, 4058) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		s := oneLeader(t, 4058)
		defer func() {
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		leader, knew, terms, at := stopNamed(t, s, theLeader(t, s), func(n *node) { n.corrupted = true }, errors.Join(core.ErrInstalled, wal.ErrCorrupt))
		s.mu.Lock()
		defer s.mu.Unlock()
		if got := leader.damageStops; len(got) != 1 || got[0] != at {
			t.Fatalf("leader %d's start from its log found damage at %d, and the damage stops are %v, want that one", leader.id, at, got)
		}
		for _, n := range knew {
			want := []leaderStop{{lead: leader.id, term: terms[n], at: at, until: math.MaxInt64}}
			if !slices.Equal(n.leaderStops, want) {
				t.Errorf("node %d named leader %d, which stopped on damage at a reload at %d: its spans are %v, want %v", n.id, leader.id, at, n.leaderStops, want)
			}
		}
	})
}

// A leader whose process stops on a disk call's error the run injected,
// as seed 1254's did ("write the log: simfs: input/output error"), opens
// the same spans on the nodes that named it as a damage stop does: a
// write they forwarded to it is lost with its process (#1065). Each of
// the injected errors does: EIO, no space and a read-only file system.
// It records no damage: neither a damage stop nor a span of being down
// for a fault, which would excuse a refused dial to it (#1067's Astra
// review). A stop of a follower no peer names opens no span, and neither
// does the named leader's kill, a stop the run took and not an injected
// fault.
func TestALeaderStoppedOnAnInjectedDiskFaultOpensTheSpans(t *testing.T) {
	if simrun.Drive(t, 5058) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		for k, fault := range []error{simfs.ErrIO, simfs.ErrNoSpace, simfs.ErrReadOnly} {
			s := oneLeader(t, 5058+uint64(k))
			follower, _, _, _ := stopNamed(t, s, aFollower(t, s), nil, fmt.Errorf("write the log: %w", fault))
			s.mu.Lock()
			for _, n := range s.nodes {
				if len(n.leaderStops) != 0 {
					t.Errorf("%v: after follower %d stopped on an injected disk fault, node %d recorded %v, want none", fault, follower.id, n.id, n.leaderStops)
				}
			}
			s.mu.Unlock()
			leader, knew, terms, at := stopNamed(t, s, theLeader(t, s), nil, fmt.Errorf("write the log: %w", fault))
			s.mu.Lock()
			for _, other := range knew {
				want := []leaderStop{{lead: leader.id, term: terms[other], at: at, until: math.MaxInt64}}
				if !slices.Equal(other.leaderStops, want) {
					t.Errorf("%v: node %d named leader %d, which stopped on an injected disk fault at %d: its spans are %v, want %v", fault, other.id, leader.id, at, other.leaderStops, want)
				}
			}
			if len(leader.damageStops) != 0 || len(leader.faultDowns) != 0 {
				t.Errorf("%v: an injected disk fault recorded damage stops %v and down spans %v, want none", fault, leader.damageStops, leader.faultDowns)
			}
			s.mu.Unlock()
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}
	})
}

// A process that has not recovered yet, stopped on an injected disk fault,
// opens no span: the followers that still name its node name the process
// before it, killed, whose stop opened none (#1067's Opus review).
func TestAnUnrecoveredProcessesInjectedFaultOpensNoSpan(t *testing.T) {
	if simrun.Drive(t, 7058) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		s := oneLeader(t, 7058)
		defer func() {
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		leader, followers := leaderAndFollowers(s)
		// The restarted process's reads of its log wait, so that it has
		// not recovered when the test stops it, whatever the race build's
		// schedule (#1072).
		slow := &slowReads{n: leader, release: make(chan struct{})}
		s.slowReads.Store(slow)
		released := false
		release := func() {
			if !released {
				released = true
				close(slow.release)
				s.slowReads.Store(nil)
			}
		}
		defer release()
		s.mu.Lock()
		s.kill(leader)
		s.mu.Unlock()
		if err := s.start(leader); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(10 * time.Second); slow.held.Load() == 0; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the restarted process read no segment of its log within 10 s: the test shows nothing")
			}
		}
		s.mu.Lock()
		p := leader.proc
		named := slices.ContainsFunc(followers, func(n *node) bool { return n.proc != nil && n.proc.leader() == leader.id })
		recovered := p != nil && p.wl.recovered
		if p == nil || recovered || !named {
			s.mu.Unlock()
			t.Fatalf("the restarted process: %v, recovered %v; a follower names it %v; want a process not recovered, named", p != nil, recovered, named)
		}
		s.exitedLocked(p, fmt.Errorf("write the log: %w", simfs.ErrIO))
		s.mu.Unlock()
		release()
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, n := range s.nodes {
			if len(n.leaderStops) != 0 {
				t.Errorf("after node %d's restarted process stopped on an injected disk fault before it recovered, node %d recorded %v, want none", leader.id, n.id, n.leaderStops)
			}
		}
	})
}

// The named leader's kill, a stop the run took and not an injected fault,
// opens no span on the nodes that named it (#1067's Astra review).
func TestALeadersKillOpensNoSpan(t *testing.T) {
	if simrun.Drive(t, 6058) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		s := oneLeader(t, 6058)
		defer func() {
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		leader, _ := leaderAndFollowers(s)
		s.mu.Lock()
		s.kill(leader)
		s.mu.Unlock()
		time.Sleep(100 * time.Millisecond)
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, n := range s.nodes {
			if len(n.leaderStops) != 0 {
				t.Errorf("after leader %d was killed, node %d recorded %v, want none", leader.id, n.id, n.leaderStops)
			}
		}
	})
}

// withReq is r with request req.
func withReq(r Record, req proto.Message) Record {
	r.req = req
	return r
}
