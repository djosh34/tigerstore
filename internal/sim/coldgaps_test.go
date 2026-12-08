package sim

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/djosh34/tigerstore/internal/simfs"
)

// A cold restart's quorum counts no member that never joined: the
// membership work's added member has no run on its disk, and cannot stand
// in for the erased disk any more than a damaged one can (#762).
func TestAColdRestartCountsNoMemberThatNeverJoined(t *testing.T) {
	c := &checkpoint{
		bad:      []bool{false, false, true, false},
		started:  []bool{true, true, true, false},
		inactive: []bool{false, false, false, true},
	}
	if c.coldQuorum(0, 3) {
		t.Fatal("erasing node 1 left node 2, a damaged node 3 and an added member that never joined: no quorum of 3, but it counted one")
	}
	if !c.coldQuorum(2, 3) {
		t.Fatal("erasing the damaged node 3 left nodes 1 and 2: a quorum of 3")
	}
}

// A failed cold restart's damaged disks are saved marked as kept out of it
// (#762).
func TestAFailedColdRestartMarksItsDamagedDisks(t *testing.T) {
	var disks []*simfs.Disk
	for range 3 {
		d := simfs.New()
		f, err := d.Create("log")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		disks = append(disks, d)
	}
	res := &Result{cold: &coldDisks{erased: 0, bad: []bool{false, true, false}, disks: disks}}
	files := map[string]string{}
	addDisks(files, res, &saveRoom{left: 1 << 30, saved: map[string]bool{}})
	var names []string
	for f := range files {
		names = append(names, f)
	}
	all := strings.Join(names, " ")
	for _, want := range []string{"node1-erased", "node2-damaged"} {
		if !strings.Contains(all, want) {
			t.Fatalf("the saved files %q name no %s", all, want)
		}
	}
}

// A single node's guaranteed link change takes one of its client links
// down, whatever the draws: it counted a change that could leave both
// directions up (#762).
func TestASingleNodesLinkChangeTakesALinkDown(t *testing.T) {
	for seed := range uint64(64) {
		s := &Sim{rng: rand.New(rand.NewPCG(seed, 0)), links: make([][]link, 1), clientLinks: make([][2]link, 1)}
		s.clientLinks[0][0].up, s.clientLinks[0][1].up = true, true
		s.changeLinksOnce()
		if s.clientLinks[0][0].up && s.clientLinks[0][1].up {
			t.Fatalf("seed %d: the change left both client links up", seed)
		}
	}
}
