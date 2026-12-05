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
		st := stopNamed(t, s, theLeader(t, s), rot, mvcc.ErrBadValue, nil)
		leader := st.n
		if got := st.damageStops; len(got) != 1 || got[0] != st.at {
			t.Fatalf("leader %d stopped on damage at %d, and its damage stops are %v", leader.id, st.at, got)
		}
		st.wantSpans(t, func(n *node) []leaderStop {
			return []leaderStop{{lead: leader.id, term: st.terms[n], at: st.at, until: math.MaxInt64}}
		})
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			s.mu.Lock()
			moved := 0
			for _, n := range st.knew {
				// A node names another leader or term: the stopped leader,
				// started again and elected once more, comes back at a
				// later term (#1073's Astra review).
				if n.proc != nil && (n.proc.leader() != leader.id || n.proc.wl.turn.Term != st.terms[n]) {
					moved++
				}
			}
			now := s.now()
			var spans [][]leaderStop
			for _, n := range st.knew {
				spans = append(spans, slices.Clone(n.leaderStops))
			}
			s.mu.Unlock()
			if moved == len(st.knew) {
				for i, n := range st.knew {
					if w := spans[i]; len(w) != 1 || w[0].until <= st.at || w[0].until > now {
						t.Fatalf("node %d named another leader or term by %d, and its spans are %v, want one from %d closed by then", n.id, now, w, st.at)
					}
				}
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("the other nodes did not name another leader or term within 10 s of its stop")
			}
		}
	})
}

// A follower no node names stops on damage and opens no span; a leader's
// span on a node closes when that node's process stops, as by a crash
// (#1058).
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
		st := stopNamed(t, s, anUnnamedFollower(t, s), rot, mvcc.ErrBadValue, nil)
		if got := st.damageStops; len(got) != 1 || got[0] != st.at {
			t.Fatalf("follower %d stopped on damage at %d, and its damage stops are %v", st.n.id, st.at, got)
		}
		st.wantSpans(t, func(*node) []leaderStop { return nil })
		// A witness is frozen in the hold of the lock that stops the
		// leader, and crashed 100 ms later, so that the crash closes its
		// span, at the crash's time, not the stop's (#1073's reviews). Its
		// loop holds at its next turn; a turn already under way when it is
		// frozen still records, and if that turn closes the span the test
		// fails as showing nothing, not as passing (#1073's Opus re-check).
		var other *node
		lst := stopNamed(t, s, theLeader(t, s), rot, mvcc.ErrBadValue, func(st *stopped) {
			other = st.knew[0]
			other.frozen = true
			s.wakeNode(other)
		})
		defer func() {
			s.mu.Lock()
			other.frozen = false
			s.wakeNode(other)
			s.mu.Unlock()
		}()
		time.Sleep(100 * time.Millisecond)
		s.mu.Lock()
		defer s.mu.Unlock()
		if got, want := other.leaderStops, lst.spans[other]; !slices.Equal(got, want) {
			t.Fatalf("the frozen node %d's spans moved from %v to %v before its crash: the test shows nothing", other.id, want, got)
		}
		crashedAt := s.now()
		s.crash(other)
		want := []leaderStop{{lead: lst.n.id, term: lst.terms[other], at: lst.at, until: crashedAt}}
		if !slices.Equal(other.leaderStops, want) {
			t.Errorf("node %d crashed at %d, 100 ms after its leader %d stopped on damage at %d: its spans are %v, want %v", other.id, crashedAt, lst.n.id, lst.at, other.leaderStops, want)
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

// stopped is what stopNamed read and recorded in its one hold of the
// lock.
type stopped struct {
	// n is the node stopped, and p the process it stopped.
	n *node
	p *proc
	// knew are the other running sound nodes whose process named n as
	// leader at the stop, and terms the term each running node's last
	// turn showed then.
	knew  []*node
	terms map[*node]uint64
	// at is the stop's time, damageStops n's damage stops after it, and
	// spans every node's spans once the stop and then ran.
	at          int64
	damageStops []int64
	spans       map[*node][]leaderStop
}

// stopNamed stops the process of the node pick chooses on err, after
// prepare, then runs then, all in one hold of the lock, in which it reads
// the nodes before the stop and their spans after then. In the race build
// the nodes' loops run between two holds of the lock, so a test that read
// them in one and stopped or checked in another could find a turn between
// (#1072). pick, prepare and then run with the lock held. A leader that no
// node names shows nothing, and fails the test.
func stopNamed(t *testing.T, s *Sim, pick func() *node, prepare func(*node), err error, then func(*stopped)) stopped {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	st := stopped{n: pick(), terms: map[*node]uint64{}, spans: map[*node][]leaderStop{}}
	st.p = st.n.proc
	for _, m := range s.nodes {
		if m == st.n || m.proc == nil || m.proc.wl == nil {
			continue
		}
		st.terms[m] = m.proc.wl.turn.Term
		if m.proc.leader() == st.n.id && !m.damaged() {
			st.knew = append(st.knew, m)
		}
	}
	if s.leaderIdx() == st.n.idx && len(st.knew) == 0 {
		t.Fatalf("no node named leader %d at its stop: the test shows nothing", st.n.id)
	}
	if prepare != nil {
		prepare(st.n)
	}
	st.at = s.now()
	s.exitedLocked(st.p, err)
	if then != nil {
		then(&st)
	}
	st.damageStops = slices.Clone(st.n.damageStops)
	for _, m := range s.nodes {
		st.spans[m] = slices.Clone(m.leaderStops)
	}
	return st
}

// wantSpans checks every node's spans after the stop: want of each node in
// knew, none on any other (#1073's Astra review).
func (st *stopped) wantSpans(t *testing.T, want func(*node) []leaderStop) {
	t.Helper()
	for m, got := range st.spans {
		var w []leaderStop
		if slices.Contains(st.knew, m) {
			w = want(m)
		}
		if !slices.Equal(got, w) {
			t.Errorf("after node %d stopped at %d, node %d recorded %v, want %v", st.n.id, st.at, m.id, got, w)
		}
	}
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

// anUnnamedFollower picks a running node that no running node names as
// leader, for stopNamed: a follower's stop then opens no span (#1073's
// Astra review).
func anUnnamedFollower(t *testing.T, s *Sim) func() *node {
	return func() *node {
		for _, n := range s.nodes {
			if n.proc == nil || slices.ContainsFunc(s.nodes, func(m *node) bool { return m.proc != nil && m.proc.leader() == n.id }) {
				continue
			}
			return n
		}
		t.Fatal("no running node that no node names as leader")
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
		var witness *node
		defer func() {
			if witness != nil {
				s.mu.Lock()
				witness.frozen = false
				s.wakeNode(witness)
				s.mu.Unlock()
			}
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		// The leader stops on an injected disk fault, so that its start
		// again finds a sound disk and runs. A follower that names it is
		// frozen in the same hold of the lock: its loop holds at its next
		// turn, so that it names the stopped leader through the restart,
		// however long that takes in the race build (#1073's Astra review).
		// A turn already under way when it is frozen still records; if that
		// turn moves it off the stopped leader, the test fails as showing
		// nothing, not as passing (#1073's Opus re-check).
		st := stopNamed(t, s, theLeader(t, s), nil, fmt.Errorf("write the log: %w", simfs.ErrIO), func(st *stopped) {
			witness = st.knew[0]
			witness.frozen = true
			s.wakeNode(witness)
		})
		leader := st.n
		if err := s.start(leader); err != nil {
			t.Fatal(err)
		}
		// The check waits for the new process's first turn, which must not
		// close the follower's span either (#1073's Opus review).
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
			s.mu.Lock()
			p := leader.proc
			if p != nil && p != st.p && p.wl.turn.Term != 0 {
				break
			}
			s.mu.Unlock()
			if time.Now().After(deadline) {
				t.Fatalf("leader %d's new process ran no turn within 10 s: the test shows nothing", leader.id)
			}
		}
		defer s.mu.Unlock()
		if witness.proc == nil || witness.proc.leader() != leader.id || witness.proc.wl.turn.Term != st.terms[witness] {
			t.Fatalf("the frozen node %d no longer names leader %d at term %d: the test shows nothing", witness.id, leader.id, st.terms[witness])
		}
		want := []leaderStop{{lead: leader.id, term: st.terms[witness], at: st.at, until: math.MaxInt64}}
		if !slices.Equal(witness.leaderStops, want) {
			t.Errorf("node %d still names leader %d at term %d after its restart at %d, and its spans are %v, want %v", witness.id, leader.id, st.terms[witness], leader.since, witness.leaderStops, want)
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
		st := stopNamed(t, s, theLeader(t, s), func(n *node) { n.corrupted = true }, errors.Join(core.ErrInstalled, wal.ErrCorrupt), nil)
		if got := st.damageStops; len(got) != 1 || got[0] != st.at {
			t.Fatalf("leader %d's start from its log found damage at %d, and the damage stops are %v, want that one", st.n.id, st.at, got)
		}
		st.wantSpans(t, func(n *node) []leaderStop {
			return []leaderStop{{lead: st.n.id, term: st.terms[n], at: st.at, until: math.MaxInt64}}
		})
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
			injectedStop(t, oneLeader(t, 5058+uint64(k)), fault)
		}
	})
}

// injectedStop is one fault of TestALeaderStoppedOnAnInjectedDiskFaultOpensTheSpans,
// on its own run, which it shuts down whatever the test finds (#1073's
// Opus review).
func injectedStop(t *testing.T, s *Sim, fault error) {
	defer func() {
		if err := s.shutdown(); err != nil {
			t.Error(err)
		}
	}()
	fst := stopNamed(t, s, anUnnamedFollower(t, s), nil, fmt.Errorf("write the log: %w", fault), nil)
	for m, got := range fst.spans {
		if len(got) != 0 {
			t.Errorf("%v: after follower %d stopped on an injected disk fault, node %d recorded %v, want none", fault, fst.n.id, m.id, got)
		}
	}
	st := stopNamed(t, s, theLeader(t, s), nil, fmt.Errorf("write the log: %w", fault), nil)
	st.wantSpans(t, func(n *node) []leaderStop {
		return []leaderStop{{lead: st.n.id, term: st.terms[n], at: st.at, until: math.MaxInt64}}
	})
	s.mu.Lock()
	if len(st.n.damageStops) != 0 || len(st.n.faultDowns) != 0 {
		t.Errorf("%v: an injected disk fault recorded damage stops %v and down spans %v, want none", fault, st.n.damageStops, st.n.faultDowns)
	}
	s.mu.Unlock()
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
		s.mu.Lock()
		i := s.leaderIdx()
		if i < 0 {
			s.mu.Unlock()
			t.Fatal("no leader to kill")
		}
		leader := s.nodes[i]
		s.kill(leader)
		ran := leader.ran
		s.mu.Unlock()
		// The killed process ends before the hold of the reads is armed:
		// it matches the node, and a read of the old process held would
		// keep the start waiting for its end (#1073's Astra review).
		select {
		case <-ran:
		case <-time.After(10 * time.Second):
			t.Fatal("the killed process did not end within 10 s")
		}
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
		named := slices.ContainsFunc(s.nodes, func(n *node) bool { return n != leader && n.proc != nil && n.proc.leader() == leader.id })
		recovered := p != nil && p.wl.recovered
		if p == nil || recovered || !named {
			s.mu.Unlock()
			t.Fatalf("the restarted process: %v, recovered %v; a follower names it %v; want a process not recovered, named", p != nil, recovered, named)
		}
		s.exitedLocked(p, fmt.Errorf("write the log: %w", simfs.ErrIO))
		spans := map[*node][]leaderStop{}
		for _, n := range s.nodes {
			spans[n] = slices.Clone(n.leaderStops)
		}
		s.mu.Unlock()
		release()
		for n, got := range spans {
			if len(got) != 0 {
				t.Errorf("after node %d's restarted process stopped on an injected disk fault before it recovered, node %d recorded %v, want none", leader.id, n.id, got)
			}
		}
	})
}

// The named leader's kill, a stop the run took and not an injected fault,
// opens no span on the nodes that named it (#1067's Astra review). The
// leader is picked, a node naming it found, and the leader killed in one
// hold of the lock (#1073's Astra review).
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
		s.mu.Lock()
		i := s.leaderIdx()
		if i < 0 {
			s.mu.Unlock()
			t.Fatal("no leader to kill")
		}
		leader := s.nodes[i]
		if !slices.ContainsFunc(s.nodes, func(n *node) bool { return n != leader && n.proc != nil && n.proc.leader() == leader.id }) {
			s.mu.Unlock()
			t.Fatalf("no node named leader %d at its kill: the test shows nothing", leader.id)
		}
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
