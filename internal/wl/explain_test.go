package wl

import (
	"strings"
	"testing"
)

// A failed test of a cluster says what its nodes did (#1057): the end of
// each node's log and every goroutine's stack, the loop's among them.
// TestALargeRangeAndCatchUpStayWithinTheBudget's put loop stalled past
// its 3 minutes on CI with no node log and no stack, so its cause was
// not found.
func TestAFailedClusterTestExplainsItself(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	tc.clientOf(t, tc.endpoints[0])
	got := tc.explain()
	for _, want := range []string{"node 1's log", "\nn1 ", "goroutines:", "wl.(*loop).run"} {
		if !strings.Contains(got, want) {
			t.Errorf("a cluster's account of itself lacks %q:\n%s", want, got)
		}
	}
}
