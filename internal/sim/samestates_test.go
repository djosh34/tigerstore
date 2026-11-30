package sim

import (
	"strings"
	"testing"

	"github.com/djosh34/tigerstore/internal/wl"
)

// sameStates compares the running nodes at the same applied index,
// whatever the others applied: with no quorum, two survivors at one index
// that disagree on a lease's TTL fail the run, though a third is behind
// (#1045's review). A running node that applied entries and published no
// state is an error, not one to skip.
func TestSameStatesComparesNodesAtOneIndexWithOrWithoutQuorum(t *testing.T) {
	at := func(id uint64, applied uint64, hash uint64) *node {
		var state func() uint64
		if hash != 0 {
			state = func() uint64 { return hash }
		}
		return &node{id: id, proc: &proc{wl: &wlProc{turn: wl.TurnState{Applied: applied, State: state}}}}
	}
	for _, c := range []struct {
		name  string
		nodes []*node
		want  string
	}{
		{"equal at one index, one behind", []*node{at(1, 9, 7), at(2, 4, 3), at(3, 9, 7)}, ""},
		{"two survivors at one index differ", []*node{at(1, 9, 7), at(2, 4, 3), at(3, 9, 8)}, "node 3 and node 1 applied the log to index 9 and hold different states"},
		{"no state published", []*node{at(1, 9, 7), at(2, 9, 0)}, "node 2 applied 9 entries and published no state"},
		{"nothing applied", []*node{at(1, 0, 0), at(2, 0, 0)}, ""},
		{"a node down is skipped", []*node{at(1, 9, 7), {id: 2}}, ""},
	} {
		err := sameStates(c.nodes)
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: %v", c.name, err)
		case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
			t.Errorf("%s: got %v, want %q", c.name, err, c.want)
		}
	}
}
