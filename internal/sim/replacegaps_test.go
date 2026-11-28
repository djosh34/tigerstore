package sim

import (
	"math"
	"testing"
	"time"
)

// The operator's wait is cut so that the replacement starts 2 s before
// the clients stop: a wait drawn past them left the fenced node unreplaced
// though a quorum survived (#772).
func TestAReplacementStartsBeforeTheClientsStop(t *testing.T) {
	if got := replaceWait(19*Second, 70*Second, 80*Second); got != 8*Second {
		t.Fatalf("a wait of 19 s at 70 s with the clients stopping at 80 s is %s, want 8 s", seconds(got))
	}
	if got := replaceWait(5*Second, 10*Second, 80*Second); got != 5*Second {
		t.Fatalf("a wait of 5 s with time to spare is %s, want 5 s", seconds(got))
	}
	if got := replaceWait(5*Second, 79*Second, 80*Second); got != Second {
		t.Fatalf("a wait at the clients' end is %s, want the least, 1 s", seconds(got))
	}
}

// A member that replaced a fenced node and was fenced again before it
// caught up leaves its excuse window open; the next replacement closes it
// at the fence, so calls to the node are not excused for the rest of the
// run (#772).
func TestAReplacementClosesTheWindowTheMemberBeforeLeftOpen(t *testing.T) {
	got := replaceStalls([][2]int64{{1, 2}, {10, math.MaxInt64}}, 30)
	want := [][2]int64{{1, 2}, {10, 30}, {30, math.MaxInt64}}
	if len(got) != len(want) {
		t.Fatalf("windows %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("windows %v, want %v", got, want)
		}
	}
}

// A replacing member that catches up by installing a snapshot closes its
// window at the install, not at the next entry it applies (#772).
func TestAReplacingMemberCatchesUpByAnInstall(t *testing.T) {
	s := &Sim{t0: time.Now(), cfg: Config{LiveAfter: 4 * Second, Faults: Faults{MaxDown: 2 * Second}}}
	n := &node{id: 4, catchUp: 10, stalls: [][2]int64{{5, math.MaxInt64}}, installs: []installSpan{{from: 1}}}
	p := &proc{n: n, installing: true}
	n.proc = p
	(&wlHooks{s: s, p: p}).Installed(12)
	if n.stalls[0][1] == math.MaxInt64 || n.catchUp != 0 {
		t.Fatalf("the install to 12, past the catch-up to 10, left the window %v open (catch-up %d)", n.stalls[0], n.catchUp)
	}
}
