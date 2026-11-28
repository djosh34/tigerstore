package sim

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestLivenessExcusesACallCutOffByAFencedNodesExit checks that the
// liveness rule excuses a call to a node fenced for good that failed
// because its process ended while the call was in flight: as lost, or as
// canceled when the simulator closed the process's connection first. A
// node whose restart was refused on its damaged log did so after healing
// (TestScenarios seed 1234, #965). Only a fenced node's call is excused.
func TestLivenessExcusesACallCutOffByAFencedNodesExit(t *testing.T) {
	s, err := newSim(DefaultConfig(1))
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.LiveFrom = 1
	for _, gone := range []error{status.Error(codes.Canceled, "grpc: the client connection is closing"), errConnLost} {
		res := &Result{}
		for i := range 100 {
			at := int64(10+i) * Second
			res.History = append(res.History, &Record{Client: 0, Node: 0, Call: at, Return: at + Millisecond})
		}
		at := int64(200) * Second
		res.History = append(res.History, &Record{Client: 1, Node: 1, Call: at, Return: at + 100*Millisecond, Err: gone, Ambiguous: ambiguous(gone)})
		s.nodes[1].fenced = false
		if err := s.checkLive(res); err == nil {
			t.Fatalf("the rule took a call to a node that is not fenced, failed with %v", gone)
		}
		s.nodes[1].fenced = true
		if err := s.checkLive(res); err != nil {
			t.Fatalf("a call cut off by a fenced node's exit: %v", err)
		}
	}
}
