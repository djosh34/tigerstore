//go:build simio || sim

package sim

import (
	"testing"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// A wl node's run gives back its store and rings as it returns in the
// simulator's builds too (#1130): with a crash every second, every
// process that ended released them (wl.Hooks.Released). Before, a hooked
// node kept them until the test binary exited, as the simulator read the
// store after the run returned (#1124's skip).
func TestAStoppedWLNodeGivesBackItsStore(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := DefaultConfig(seed)
		cfg.FormUnderFaults = true
		cfg.Faults = Faults{CrashEvery: Second, MaxDown: Second}
		res := run(t, cfg)
		t.Logf("%d crashes; %d processes ended without giving back their store", res.Stats.Crashes, res.Stats.KeptStores)
		if res.Stats.Crashes < len(res.nodes) {
			t.Fatalf("%d crashes, too few to end the nodes' processes", res.Stats.Crashes)
		}
		if res.Stats.KeptStores != 0 {
			t.Fatalf("%d processes ended without giving back their store and rings", res.Stats.KeptStores)
		}
		return res.Stats
	}, nil)
}
