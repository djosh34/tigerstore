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

// TestLivenessExcusesACallCutOffWhenAFaultEndsItsNode checks that the
// liveness rule excuses a call that was in flight when a fault cut off
// its node's process: its fence (#965, TestScenarios seed 1234), or its
// stop on damage it found, as a value that does not match its checksum
// (#989, TestScenarios seed 1249). The call failed lost, canceled,
// unavailable or reset as the process ended. It is excused by the time of
// the fence or the stop, so also once an operator replaced the node, which
// clears its fenced flag. A call that ended before it, one cut off by an
// earlier end, and one to a node that stopped otherwise, as by a crash,
// still fail.
func TestLivenessExcusesACallCutOffWhenAFaultEndsItsNode(t *testing.T) {
	s, err := newSim(DefaultConfig(1))
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.LiveFrom = 1
	at := int64(200) * Second
	in, after, before := []int64{at + 100*Millisecond}, []int64{at + 200*Millisecond}, []int64{at - Second}
	for _, gone := range []error{
		status.Error(codes.Canceled, "grpc: the client connection is closing"),
		status.Error(codes.Unavailable, "error reading from server: sim: connection reset"),
		errConnLost,
		errReset,
	} {
		for _, c := range []struct {
			name                string
			fences, damageStops []int64
			excused             bool
		}{
			{"fenced while it was in flight, then replaced", in, nil, true},
			{"fenced after it ended", after, nil, false},
			{"stopped on damage while it was in flight", nil, in, true},
			{"stopped on damage after it ended", nil, after, false},
			{"stopped on damage before it began, an earlier end", nil, before, false},
			{"stopped otherwise, never fenced", nil, nil, false},
		} {
			res := liveHistory(&Record{Client: 1, Node: 1, Call: at, Return: at + 100*Millisecond, Err: gone, Ambiguous: ambiguous(gone)})
			// Replaced, or never fenced: the flag is clear either way.
			n := s.nodes[1]
			n.fenced, n.fences, n.damageStops = false, c.fences, c.damageStops
			if err := s.checkLive(res); (err == nil) != c.excused {
				t.Errorf("a call failed with %v, %s: the rule gave %v, want excused %v", gone, c.name, err, c.excused)
			}
		}
	}
}

// TestLivenessExcusesACallRefusedByANodeDownForAFault checks that the
// liveness rule excuses a call refused by a node that was down for a
// fault it met, from its damage stop or fence until it or its replacement
// started again (faultDowns), timed by those, not by its fenced flag at
// the run's end: an operator's replacement clears that flag, and seed 1249
// failed on such a call (#995). A call refused after the node started
// again, by a node down for no fault (as a crash), or to another node,
// still fails.
func TestLivenessExcusesACallRefusedByANodeDownForAFault(t *testing.T) {
	s, err := newSim(DefaultConfig(1))
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.LiveFrom = 1
	at := int64(200) * Second
	for _, c := range []struct {
		name    string
		node    int
		downs   [][2]int64
		excused bool
	}{
		{"refused while down for a fault, before its replacement started", 1, [][2]int64{{at - Second, at + Second}}, true},
		{"refused while down for a fault still open at the end", 1, [][2]int64{{at - Second, math.MaxInt64}}, true},
		{"refused after it started again", 1, [][2]int64{{at - 2*Second, at - Second}}, false},
		{"refused by a node down for no fault", 1, nil, false},
		{"refused by another node", 2, [][2]int64{{at - Second, at + Second}}, false},
	} {
		res := liveHistory(&Record{Client: 1, Node: c.node, Call: at, Return: at + Millisecond, Err: errConnRefused})
		for _, n := range s.nodes {
			n.fenced, n.fences, n.damageStops, n.faultDowns = false, nil, nil, nil
		}
		s.nodes[1].faultDowns = c.downs
		if err := s.checkLive(res); (err == nil) != c.excused {
			t.Errorf("%s: the rule gave %v, want excused %v", c.name, err, c.excused)
		}
	}
}

// liveHistory is 100 calls answered on node 0, enough for the rule's
// count, and then r.
func liveHistory(r *Record) *Result {
	res := &Result{}
	for i := range 100 {
		call := int64(10+i) * Second
		res.History = append(res.History, &Record{Client: 0, Node: 0, Call: call, Return: call + Millisecond})
	}
	res.History = append(res.History, r)
	return res
}

// A call wl itself answered Unavailable, as its own "request timed out",
// is counted though its node stopped on damage before the answer came
// back: the server answered it, and no fault cut it off. Matched by its
// code alone, it was taken for the transport's reset (#978's Astra
// review). The transport's reset of the same call is excused.
func TestLivenessCountsAServersOwnUnavailableAnswer(t *testing.T) {
	s, err := newSim(DefaultConfig(1))
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.LiveFrom = 1
	at := int64(200) * Second
	s.nodes[1].damageStops = []int64{at + 50*Millisecond}
	answer := status.Error(codes.Unavailable, "etcdserver: request timed out")
	r := &Record{Client: 1, Node: 1, Call: at, Return: at + 100*Millisecond, Err: answer, Ambiguous: true}
	if err := s.checkLive(liveHistory(r)); err == nil {
		t.Fatal("a call wl answered Unavailable: etcdserver: request timed out was excused as cut off by the damage stop")
	}
	reset := status.Error(codes.Unavailable, "error reading from server: sim: connection reset")
	r = &Record{Client: 1, Node: 1, Call: at, Return: at + 100*Millisecond, Err: reset, Ambiguous: true}
	if err := s.checkLive(liveHistory(r)); err != nil {
		t.Fatalf("a call the transport's reset cut off at the damage stop was counted: %v", err)
	}
}

// A clientv3 call that began while its node was down for a fault is
// excused only if its dial was refused (unsentDialError): clientv3 waits
// for a connection, and one that reached the restarted process and got
// its answer was not refused, whatever the answer (#978's Astra review).
func TestLivenessExcusesAClientv3CallOnlyIfItsDialWasRefused(t *testing.T) {
	s, err := newSim(DefaultConfig(1))
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.LiveFrom = 1
	at := int64(200) * Second
	s.nodes[1].faultDowns = [][2]int64{{at - Second, at + Second}}
	answered := status.Error(codes.Unavailable, "etcdserver: request timed out")
	r := &Record{Client: 1, Node: 1, Call: at, Return: at + 2*Second, Err: answered, Ambiguous: true, v3: true}
	if err := s.checkLive(liveHistory(r)); err == nil {
		t.Fatal("a clientv3 call answered by the restarted process was excused as refused while its node was down")
	}
	refused := &unsentDialError{status.Error(codes.Unavailable, refusedDialMessage)}
	r = &Record{Client: 1, Node: 1, Call: at, Return: at + Millisecond, Err: refused, v3: true}
	if err := s.checkLive(liveHistory(r)); err != nil {
		t.Fatalf("a clientv3 call whose dial was refused while its node was down was counted: %v", err)
	}
}

// A fence and the operator's replacement record what the liveness rule
// reads: the fence's time, kept across the replacement, and the node's
// span of being down for that fault, from the fence until the new member
// started. Filled by hand, the rule's tests stayed green with the
// replacement dropping them or a start not closing the span (#978's
// Astra review). The same holds for a span of naming a leader that
// stopped on damage: the process's end closes it, and the replacement
// keeps it (#1062's Opus review).
func TestAFenceAndAReplacementRecordTheDownSpan(t *testing.T) {
	if simrun.Drive(t, 978) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(978)
		cfg.Faults = Faults{}
		s, err := newSim(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		for _, n := range s.nodes {
			if err := s.start(n); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(3 * time.Second)
		s.mu.Lock()
		n := s.nodes[2]
		// An open span of naming a leader that stopped on damage (#1058):
		// the kill closes it, and the replacement keeps it.
		named := leaderStop{lead: s.nodes[0].id, term: 2, at: s.now() - Second, until: math.MaxInt64}
		n.leaderStops = []leaderStop{named}
		s.kill(n)
		s.fence(n, "fenced by the test", "fenced by the test")
		fencedAt := s.now()
		s.mu.Unlock()
		s.replace(n)
		s.mu.Lock()
		defer s.mu.Unlock()
		if n.proc == nil || !n.joins {
			t.Fatalf("the replacement did not start: %s", n.why)
		}
		if len(n.fences) != 1 || n.fences[0] != fencedAt {
			t.Fatalf("after the replacement, the fences are %v, want [%d]", n.fences, fencedAt)
		}
		if len(n.faultDowns) != 1 || n.faultDowns[0] != [2]int64{fencedAt, n.since} {
			t.Fatalf("after the replacement started at %d, the down spans are %v, want [[%d %d]]", n.since, n.faultDowns, fencedAt, n.since)
		}
		named.until = fencedAt
		if !slices.Equal(n.leaderStops, []leaderStop{named}) {
			t.Fatalf("after the kill at %d and the replacement, the spans of naming a stopped leader are %v, want [%v]", fencedAt, n.leaderStops, named)
		}
	})
}

// A process that stops on damage it found records what the liveness rule
// reads: the stop's time, and the node's span of being down for that
// fault, from the stop until it started again (#978's Opus review).
func TestADamageStopRecordsItsTimeAndTheDownSpan(t *testing.T) {
	if simrun.Drive(t, 1978) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(1978)
		cfg.Faults = Faults{}
		s, err := newSim(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		for _, n := range s.nodes {
			if err := s.start(n); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(3 * time.Second)
		s.mu.Lock()
		n := s.nodes[1]
		n.rotted = true
		p := n.proc
		s.mu.Unlock()
		s.exited(p, mvcc.ErrBadValue)
		s.mu.Lock()
		if len(n.damageStops) != 1 {
			s.mu.Unlock()
			t.Fatalf("after its process stopped on a value that does not check, the damage stops are %v, want one", n.damageStops)
		}
		stoppedAt := n.damageStops[0]
		s.mu.Unlock()
		for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			s.mu.Lock()
			restarted := n.proc != nil && n.proc != p
			since, downs := n.since, slices.Clone(n.faultDowns)
			s.mu.Unlock()
			if restarted {
				if len(downs) != 1 || downs[0] != [2]int64{stoppedAt, since} {
					t.Fatalf("after the node started again at %d, the down spans are %v, want [[%d %d]]", since, downs, stoppedAt, since)
				}
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("the node did not start again within 60 s of its damage stop")
			}
		}
	})
}
