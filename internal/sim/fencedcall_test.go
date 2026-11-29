package sim

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestLivenessExcusesACallCutOffByAFencedNodesExit checks that the
// liveness rule excuses a call that was in flight when its node was
// fenced: it failed because its process ended then, as lost, or as
// canceled when the simulator closed the process's connection first. A
// node whose restart was refused on its damaged log did so after healing
// (TestScenarios seed 1234, #965). It is excused by the time of the
// fence, so also once an operator replaced the node, which clears its
// fenced flag; a call that ended before the fence, or to a node never
// fenced, is not.
func TestLivenessExcusesACallCutOffByAFencedNodesExit(t *testing.T) {
	s, err := newSim(DefaultConfig(1))
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.LiveFrom = 1
	at := int64(200) * Second
	for _, gone := range []error{status.Error(codes.Canceled, "grpc: the client connection is closing"), errConnLost} {
		for _, c := range []struct {
			name    string
			fences  []int64
			excused bool
		}{
			{"fenced while it was in flight, then replaced", []int64{at + 100*Millisecond}, true},
			{"fenced after it ended", []int64{at + 200*Millisecond}, false},
			{"never fenced", nil, false},
		} {
			res := &Result{}
			for i := range 100 {
				call := int64(10+i) * Second
				res.History = append(res.History, &Record{Client: 0, Node: 0, Call: call, Return: call + Millisecond})
			}
			res.History = append(res.History, &Record{Client: 1, Node: 1, Call: at, Return: at + 100*Millisecond, Err: gone, Ambiguous: ambiguous(gone)})
			// Replaced, or never fenced: the flag is clear either way.
			s.nodes[1].fenced, s.nodes[1].fences = false, c.fences
			if err := s.checkLive(res); (err == nil) != c.excused {
				t.Errorf("a call failed with %v, %s: the rule gave %v, want excused %v", gone, c.name, err, c.excused)
			}
		}
	}
}
