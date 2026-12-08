package sim

import (
	"slices"
	"testing"

	"github.com/djosh34/tigerstore/internal/simrun"
	"github.com/djosh34/tigerstore/internal/wl"
)

// The segment sizes a scenario draws for a ring (#772): the default, the
// largest of ringMinSegs filling it, and one between; a ring too small
// for a larger one keeps the default.
func TestTheSegmentChoices(t *testing.T) {
	if got, want := segmentChoices(wlRingFree), []int64{16 << 10, 72 << 10, 128 << 10}; !slices.Equal(got, want) {
		t.Fatalf("a 1 MiB ring draws from %v, want %v", got, want)
	}
	if got := segmentRing(Config{Faults: Faults{DiskBudget: 16 << 20}}); got != wlRingFree {
		t.Fatalf("a 16 MiB budget's segments are drawn for a ring of %d bytes, want the cold restart's %d", got, wlRingFree)
	}
	if got, want := segmentChoices(wlRing), []int64{simSegment}; !slices.Equal(got, want) {
		t.Fatalf("the smallest ring draws from %v, want %v", got, want)
	}
}

// Scenarios draw each of the three sizes.
func TestScenariosDrawEachSegmentSize(t *testing.T) {
	seen := map[int]int{}
	for seed := range uint64(400) {
		cfg := Scenario(seed)
		c := segmentChoices(segmentRing(cfg))
		i := slices.Index(c, cfg.WLSegment)
		if i < 0 {
			t.Fatalf("seed %d drew a segment of %d bytes, not one of %v", seed, cfg.WLSegment, c)
		}
		if len(c) == 3 {
			seen[i]++
		}
	}
	for i := range 3 {
		if seen[i] == 0 {
			t.Fatalf("400 scenarios drew choice %d of 3 never: %v", i, seen)
		}
	}
}

// TestEachSegmentSizeRuns runs a faulted cluster with each of the three
// segment sizes of a 16 MiB budget, every checker and cold restart on each.
func TestEachSegmentSizeRuns(t *testing.T) {
	simrun.Each(t, []uint64{1, 2, 3}, func(t *testing.T, seed uint64) Stats {
		cfg := DefaultConfig(seed)
		cfg.Faults.DiskBudget = 16 << 20
		cfg.WLSegment = segmentChoices(segmentRing(cfg))[seed-1]
		res := run(t, cfg)
		checkers(t, res)
		t.Logf("seed %d: segments of %d KiB", seed, cfg.WLSegment>>10)
		return res.Stats
	}, nil)
}

// TestTheRequestLimitIsOfTheRingTheRunsSegmentsMake: a ring that is no
// multiple of the run's segment takes the request limit of the whole
// segments wl formats. Counted in the default segment, seed 982 of
// TestCampaign (a ring of 416,288 bytes, segments of 32 KiB) gave its
// nodes a limit of 184,230 bytes where their ring of 393,216 takes
// 176,038, and no node started (#799).
func TestTheRequestLimitIsOfTheRingTheRunsSegmentsMake(t *testing.T) {
	cfg := DefaultConfig(1)
	cfg.Faults.DiskBudget, cfg.WLSegment = 832576, 32<<10
	if err := wl.SetSegmentSize(cfg.WLSegment); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wl.SetSegmentSize(simSegment) }()
	s := &Sim{cfg: cfg}
	if got, want := s.requestLimit(), wl.RingRequestLimit(393216); got != want {
		t.Fatalf("the nodes' request limit is %d bytes, and their ring of 393,216 bytes takes %d", got, want)
	}
}
