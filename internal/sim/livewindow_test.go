package sim

import (
	"errors"
	"slices"
	"strings"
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

// TestAFenceAfterHealingGivesTheRuleItsWholeWindow is #1004's Astra
// review: a follower damaged just before healing starts again at
// healing and refuses its disk after it, a fence that moves the rule's
// start then (recovered). The clients must still run the rule's whole
// window under it, which healing's extendLiveness could not know yet.
func TestAFenceAfterHealingGivesTheRuleItsWholeWindow(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := DefaultConfig(seed)
		cfg.Faults = Faults{}
		cfg.FenceAt = cfg.Duration - Millisecond
		var under, want, fencedAt, healAt int64
		res, err := runWith(t, cfg, func(s *Sim) error {
			i := slices.IndexFunc(s.nodes, (*node).out)
			if i < 0 || len(s.nodes[i].fences) == 0 {
				return errors.New("no node was fenced: the test shows nothing")
			}
			fencedAt, healAt = s.nodes[i].fences[len(s.nodes[i].fences)-1], s.healAt
			under, want = s.stopAt-s.liveFrom(), s.cfg.Heal-s.cfg.LiveAfter
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if fencedAt <= healAt {
			t.Fatalf("the node was fenced at %s, before healing at %s: the test shows nothing", seconds(fencedAt), seconds(healAt))
		}
		if under < want {
			t.Fatalf("a node fenced at %s, after healing at %s: the clients ran %s under the rule, want %s", seconds(fencedAt), seconds(healAt), seconds(under), seconds(want))
		}
		return res.Stats
	}, nil)
}

// TestHealingLeavesACalmRunsStopAlone is #1004's Astra review: healing
// moves the clients' stop only for a run whose rule's start moved. A calm
// run of 5 s with 5 s of healing, whose rule starts LiveAfter after
// healing, keeps its stop: the rule's 3 s floor is for a start that moved.
func TestHealingLeavesACalmRunsStopAlone(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := CalmConfig(seed)
		cfg.FormUnderFaults = true
		cfg.Duration, cfg.Heal = 5*Second, 5*Second
		var stop, healAt int64
		res, err := runWith(t, cfg, func(s *Sim) error {
			stop, healAt = s.stopAt, s.healAt
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := stop - healAt; got != cfg.Heal {
			t.Fatalf("a calm run stopped its clients %s after healing, want its Heal of %s", seconds(got), seconds(cfg.Heal))
		}
		return res.Stats
	}, nil)
}

// TestALaggedFollowerWaitsForTheClientsMovedStop is #1004's Astra review:
// LagAtEnd holds a follower back once the clients stop, a timer set at the
// start. A run whose rule starts late, here a named start at 30 s, moves
// the clients' stop past that timer, and the follower must not be cut off
// while they still call it.
func TestALaggedFollowerWaitsForTheClientsMovedStop(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := CalmConfig(seed)
		cfg.LagAtEnd = true
		cfg.LiveFrom = 30 * Second
		res := run(t, cfg)
		checkers(t, res)
		if res.Stats.Settles == 0 {
			t.Fatal("the run ended with no node behind: LagAtEnd held none back, and the test shows nothing (#1004's Opus review)")
		}
		return res.Stats
	}, nil)
}

// TestAFenceTooLateToEndFailsTheRun is #1115's review: a fence after the
// clients' stop must end before the run does, the node refused and fenced
// by its start, which comes up to a second after the flip. One tried just
// before the end left the node down and not fenced, and the end's checks
// failed it on that; FenceAt says instead that no fence had room to end.
func TestAFenceTooLateToEndFailsTheRun(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := DefaultConfig(seed)
		cfg.Faults = Faults{}
		cfg.FenceAt = cfg.length() - Millisecond
		res, err := runWith(t, cfg, nil)
		if err == nil || !strings.Contains(err.Error(), "1 ms before the run's end at 40000 ms, short of the 2000 ms a fence needs") {
			t.Fatalf("a fence tried %s before the run's end: got %v, want FenceAt's failure", seconds(cfg.length()-cfg.FenceAt), err)
		}
		if res == nil {
			return Stats{}
		}
		return res.Stats
	}, nil)
}

// TestAFenceAfterTheLagFailsTheRun is #1115's review: LagAtEnd's
// follower, held back once the clients stop with its links down until the
// end, counts as one the cluster lost. In three nodes a fence after it
// took the third node, which left no quorum, and the run failed on a watch
// that could not catch up; FenceAt says instead that it finds no follower
// the cluster can lose.
func TestAFenceAfterTheLagFailsTheRun(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := DefaultConfig(seed)
		cfg.Faults = Faults{}
		cfg.LagAtEnd = true
		cfg.FenceAt = cfg.Duration + cfg.Heal + cfg.ClientTimeout + 600*Millisecond
		res, err := runWith(t, cfg, nil)
		if err == nil || !strings.Contains(err.Error(), "FenceAt: no follower up that the cluster can lose to fence") {
			t.Fatalf("a fence after LagAtEnd held a follower back in three nodes: got %v, want FenceAt's failure", err)
		}
		if res == nil {
			return Stats{}
		}
		return res.Stats
	}, nil)
}

// TestAFenceTakesTheNextFollowerWhenOneMisses is #1115's re-check: after
// the clients' stop a try whose first follower holds no record to flip
// yet checks the next, which may, in the same try. It returned at the
// first, and each try began there again, until the room for the run's end
// ran out. Here every try's first follower misses (fenceTest.missFirst).
func TestAFenceTakesTheNextFollowerWhenOneMisses(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := DefaultConfig(seed)
		cfg.Faults = Faults{}
		cfg.FenceAt = cfg.Duration + cfg.Heal + 500*Millisecond
		cfg.fenceTest.missFirst = true
		var tries, missed int
		res, err := runWith(t, cfg, func(s *Sim) error {
			if !slices.ContainsFunc(s.nodes, func(n *node) bool { return n.out() && len(n.fences) > 0 }) {
				return errors.New("no node was fenced")
			}
			tries, missed = s.fenceTries, s.fenceMissed
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if missed != 1 || tries != 1 {
			t.Fatalf("the fence tried %d times and missed %d checks, want one try with one miss: the next follower was not checked", tries, missed)
		}
		return res.Stats
	}, nil)
}

// TestAFenceTriesAgainWhileAFollowerStarts is #1115's re-check: after the
// clients' stop a flip that failed after its check starts the node again
// and tries 100 ms later. Under the race detector that start, waiting up
// to a tick, may come after the try, and a torn crash image keeps the
// other follower in three nodes: the try found no follower, and failed
// the run at once with seconds of room left. Here an injected failed flip
// (fenceTest.flipFails) leaves both.
func TestAFenceTriesAgainWhileAFollowerStarts(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := DefaultConfig(seed)
		cfg.Faults = Faults{}
		cfg.FenceAt = cfg.Duration + cfg.Heal + 500*Millisecond
		cfg.fenceTest.flipFails = 1
		var failed int
		res, err := runWith(t, cfg, func(s *Sim) error {
			if !slices.ContainsFunc(s.nodes, func(n *node) bool { return n.out() && len(n.fences) > 0 }) {
				return errors.New("no node was fenced")
			}
			failed = s.fenceFlipsFailed
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if failed != 1 {
			t.Fatalf("%d flips failed, want 1: the test shows no try after one", failed)
		}
		return res.Stats
	}, nil)
}

// TestAMembershipRemovalAfterHealingGivesTheRuleItsWholeWindow is #1004's
// Opus review: the member the membership work added leaves on its removal
// after healing, and its node, inactive then, moves the rule's start
// (recovered) as a fence after healing does. The clients must still run
// the rule's whole window under it.
func TestAMembershipRemovalAfterHealingGivesTheRuleItsWholeWindow(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := CalmConfig(seed)
		cfg.Membership = true
		cfg.Duration = 3 * Second
		var under, want, stoppedAt, healAt int64
		res, err := runWith(t, cfg, func(s *Sim) error {
			// When the added member went out on its removal.
			for _, n := range s.nodes {
				if n.id == s.membership.id && n.inactive {
					stoppedAt = n.outAt
				}
			}
			healAt = s.healAt
			under, want = s.stopAt-s.liveFrom(), s.cfg.Heal-s.cfg.LiveAfter
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if stoppedAt <= healAt {
			t.Fatalf("the added member left at %s, healing was at %s: the test shows nothing", seconds(stoppedAt), seconds(healAt))
		}
		if under < want {
			t.Fatalf("the added member left at %s, after healing at %s: the clients ran %s under the rule, want %s", seconds(stoppedAt), seconds(healAt), seconds(under), seconds(want))
		}
		return res.Stats
	}, nil)
}

// TestANodeOutAfterTheClientsStoppedLeavesTheRuleAlone is #1004's Opus
// re-check: a follower fenced after the clients stopped moved the rule's
// start 2 s (recovered) and the clients' stop with it, but the clients had
// exited and called no more, so the rule lost 2 s of its calls. A node
// that goes out after the clients stopped moves neither: every call the
// rule counts came while it was in.
//
// Its fence's first two tries find no record a sync's mark claims, as a
// seed under the race detector found (#1109), where the run failed at the
// first: injected misses (Config.fenceTest). The node is left up, and is
// fenced at a later try: no node crashed before a check found a record
// to flip (#1115's re-check: a flip may still fail after it, legally).
func TestANodeOutAfterTheClientsStoppedLeavesTheRuleAlone(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := DefaultConfig(seed)
		cfg.Faults = Faults{}
		cfg.FenceAt = cfg.Duration + cfg.Heal + 500*Millisecond
		cfg.fenceTest.misses = 2
		var stop, from, healAt, fencedAt int64
		var missed, crashesAtPass int
		res, err := runWith(t, cfg, func(s *Sim) error {
			i := slices.IndexFunc(s.nodes, (*node).out)
			if i < 0 || len(s.nodes[i].fences) == 0 {
				return errors.New("no node was fenced: the test shows nothing")
			}
			fencedAt = s.nodes[i].fences[len(s.nodes[i].fences)-1]
			stop, from, healAt, missed, crashesAtPass = s.stopAt, s.liveFrom(), s.healAt, s.fenceMissed, s.fenceCrashesAtPass
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if missed != cfg.fenceTest.misses {
			t.Fatalf("the fence missed %d of %d checks: the test shows no try after a miss", missed, cfg.fenceTest.misses)
		}
		if crashesAtPass != 0 {
			t.Fatalf("a run with no faults crashed its nodes %d times before the fence's check found a record to flip, after %d misses, want none: a check that misses leaves the node up", crashesAtPass, missed)
		}
		if fencedAt < healAt+cfg.Heal {
			t.Fatalf("the node was fenced at %s, before the clients stopped at %s: the test shows nothing", seconds(fencedAt), seconds(healAt+cfg.Heal))
		}
		if from != healAt+cfg.LiveAfter || stop != healAt+cfg.Heal {
			t.Fatalf("a node fenced at %s, after the clients stopped at %s: the rule starts at %s and the clients stop at %s, want %s and %s", seconds(fencedAt), seconds(healAt+cfg.Heal), seconds(from), seconds(stop), seconds(healAt+cfg.LiveAfter), seconds(healAt+cfg.Heal))
		}
		return res.Stats
	}, nil)
}
