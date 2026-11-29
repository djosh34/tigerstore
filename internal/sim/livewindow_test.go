package sim

import (
	"errors"
	"slices"
	"testing"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// A node fenced at healing moves the start of the liveness rule 2 s
// (recovered), and the clients must still run under it for the window a
// run whose start did not move has, Heal less LiveAfter. With 3 s at
// least, the rule had 3.25 s in TestScenarios seed 993, which held 47 of
// the 50 calls it asks for (#851).
func TestAFencedNodeLeavesTheRuleItsWholeWindow(t *testing.T) {
	s := &Sim{
		cfg:    Config{Heal: 10 * Second, LiveAfter: 4 * Second},
		healAt: 20 * Second, stopAt: 30 * Second, endAt: 40 * Second,
		nodes:  []*node{{fenced: true}, {}, {}},
		healed: true,
	}
	s.extendLiveness()
	if got, want := s.stopAt-s.liveFrom(), 6*Second; got < want {
		t.Fatalf("the clients run %s under the rule, want %s", seconds(got), seconds(want))
	}
	if got := s.endAt - s.stopAt; got != 10*Second {
		t.Fatalf("the run ends %s after the clients stop, want the 10 s it had", seconds(got))
	}
}

// TestHealingGivesAFencedRunTheRulesWholeWindow: a follower fenced long
// before healing moves the rule's start 2 s (recovered), and nothing after
// the fence moves the clients' end but healing itself, which calls
// extendLiveness (#1004's review).
func TestHealingGivesAFencedRunTheRulesWholeWindow(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := DefaultConfig(seed)
		cfg.Faults = Faults{}
		cfg.FenceAt = 2 * Second
		var under, want int64
		res, err := runWith(t, cfg, func(s *Sim) error {
			if !slices.ContainsFunc(s.nodes, (*node).out) {
				return errors.New("no node was fenced: the test shows nothing")
			}
			under, want = s.stopAt-s.liveFrom(), s.cfg.Heal-s.cfg.LiveAfter
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if under < want {
			t.Fatalf("the clients ran %s under the rule, want %s", seconds(under), seconds(want))
		}
		return res.Stats
	}, nil)
}
