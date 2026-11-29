package sim

import (
	"math"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestLivenessExcusesACallCutOffByAFencedNodesExit checks that the
// liveness rule excuses a call that was in flight when a fault cut off
// its node's process: its fence (#965, TestScenarios seed 1234), or its
// stop on damage it found, as a value that does not match its checksum
// (#989, TestScenarios seed 1249). The call failed lost, canceled,
// unavailable or reset as the process ended. It is excused by the time of
// the fence or the stop, so also once an operator replaced the node, which
// clears its fenced flag. A call that ended before it, one cut off by an
// earlier end, and one to a node that stopped otherwise, as by a crash,
// still fail.
func TestLivenessExcusesACallCutOffByAFencedNodesExit(t *testing.T) {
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
			res := &Result{}
			for i := range 100 {
				call := int64(10+i) * Second
				res.History = append(res.History, &Record{Client: 0, Node: 0, Call: call, Return: call + Millisecond})
			}
			res.History = append(res.History, &Record{Client: 1, Node: 1, Call: at, Return: at + 100*Millisecond, Err: gone, Ambiguous: ambiguous(gone)})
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
		res := &Result{}
		for i := range 100 {
			call := int64(10+i) * Second
			res.History = append(res.History, &Record{Client: 0, Node: 0, Call: call, Return: call + Millisecond})
		}
		res.History = append(res.History, &Record{Client: 1, Node: c.node, Call: at, Return: at + Millisecond, Err: errConnRefused})
		for _, n := range s.nodes {
			n.fenced, n.fences, n.damageStops, n.faultDowns = false, nil, nil, nil
		}
		s.nodes[1].faultDowns = c.downs
		if err := s.checkLive(res); (err == nil) != c.excused {
			t.Errorf("%s: the rule gave %v, want excused %v", c.name, err, c.excused)
		}
	}
}
