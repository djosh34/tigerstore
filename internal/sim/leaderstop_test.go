package sim

import (
	"math"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/djosh34/tigerstore/internal/mvcc"
	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestLivenessExcusesATimeoutOnANodeWhoseLeaderStoppedOnDamage checks
// that the liveness rule excuses a call to a sound node that named as
// leader one that stopped on damage it found, and that ended in the
// client's own timeout within its deadline: in flight at the stop
// (client 5 of TestScenarios seed 99), or begun after it while the node
// still named that leader (client 4 of seed 99). A write the node
// forwarded to that leader waits until the request timeout drops it, 7 s,
// as etcd's does (#1058). The call stays ambiguous for the history's
// check. A call begun after the node named another leader, one to a node
// whose leader did not stop, one that ended before the stop, one that
// ended otherwise, as by the server's own answer, one that ended past its
// deadline, and one to another node, still fail.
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
		{"begun in the span, ended past its deadline", Record{Client: 1, Node: 1, Call: stop.at + Millisecond, Return: stop.at + Millisecond + 2*deadline, Err: errClientTimeout, Ambiguous: true}, 1, []leaderStop{stop}, false},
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
// that names another leader or none.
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
		leader, knew := leaderAndFollowers(s)
		stoppedAt := damageStop(t, s, leader)
		s.mu.Lock()
		for _, n := range s.nodes {
			var want []leaderStop
			if slices.Contains(knew, n) {
				want = []leaderStop{{lead: leader.id, at: stoppedAt, until: math.MaxInt64}}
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
		leader, followers := leaderAndFollowers(s)
		damageStop(t, s, followers[0])
		s.mu.Lock()
		for _, n := range s.nodes {
			if len(n.leaderStops) != 0 {
				s.mu.Unlock()
				t.Fatalf("after follower %d stopped on damage, node %d recorded %v, want none", followers[0].id, n.id, n.leaderStops)
			}
		}
		other := followers[1]
		if other.proc == nil || other.proc.leader() != leader.id {
			s.mu.Unlock()
			t.Fatalf("follower %d does not name leader %d before its stop", other.id, leader.id)
		}
		s.mu.Unlock()
		stoppedAt := damageStop(t, s, leader)
		time.Sleep(100 * time.Millisecond)
		s.mu.Lock()
		defer s.mu.Unlock()
		crashedAt := s.now()
		s.crash(other)
		want := []leaderStop{{lead: leader.id, at: stoppedAt, until: crashedAt}}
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

// damageStop stops n's process on a value that does not check, as rot
// it read, and returns the stop's time.
func damageStop(t *testing.T, s *Sim, n *node) int64 {
	s.mu.Lock()
	n.rotted = true
	p := n.proc
	s.mu.Unlock()
	s.exited(p, mvcc.ErrBadValue)
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(n.damageStops) == 0 {
		t.Fatalf("node %d's process stopped on a value that does not check, and no damage stop was recorded", n.id)
	}
	return n.damageStops[len(n.damageStops)-1]
}
