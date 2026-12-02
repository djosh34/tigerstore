package sim

import (
	"strings"
	"testing"
	"time"
)

// A watch never created is excused after a quorum loss only when every
// member is out, fenced or not a member (#798). A survivor stopped on
// rotted data still counts: it may have served without creating the
// watch, and the rule must fail (#983's review).
func TestANeverCreatedWatchIsExcusedOnlyWithEveryMemberOut(t *testing.T) {
	check := func(nodes []*node) error {
		s := &Sim{t0: time.Now(), quorumLostAt: Second, endAt: 100 * Second, nodes: nodes, watchers: []*watchClient{{id: 1}}}
		return s.checkWatches(nil, &Result{})
	}
	if err := check([]*node{{fenced: true}, {inactive: true}}); err != nil {
		t.Fatalf("every member out: %v", err)
	}
	if err := check([]*node{{fenced: true}, {rotStopped: true}}); err == nil || !strings.Contains(err.Error(), "never created") {
		t.Fatalf("a survivor stopped on rotted data: %v, want the watch never created", err)
	}
}
