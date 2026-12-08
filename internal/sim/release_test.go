//go:build simio || sim

package sim

import (
	"testing"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// A wl node's run gives back its store, rings and log stage (#1143) as it returns in the
// simulator's builds too (#1130): with a crash every second, every
// process that made a store and returned (wl.Hooks.Stopping) gave it
// back, its store and every ring closed (wl.Hooks.Released),
// counted once the run shut down, the last processes included. Before, a
// hooked node kept them until the test binary exited, as the simulator
// read the store after the run returned (#1124's skip).
func TestAStoppedWLNodeGivesBackItsStore(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		cfg := DefaultConfig(seed)
		cfg.FormUnderFaults = true
		cfg.Faults = Faults{CrashEvery: Second, MaxDown: Second}
		res := run(t, cfg)
		stopped, released := res.stores.stopped.Load(), res.stores.released.Load()
		t.Logf("%d crashes; %d processes made a store and returned, %d gave it back closed", res.Stats.Crashes, stopped, released)
		// Each on its own: a process killed before its run made a store is
		// a crash that never stops (#1142's re-check).
		if res.Stats.Crashes < len(res.nodes) || stopped < int64(len(res.nodes)) {
			t.Fatalf("%d crashes, %d processes returned, of %d nodes: too few to test", res.Stats.Crashes, stopped, len(res.nodes))
		}
		if released != stopped {
			t.Fatalf("%d of %d processes returned without giving back their store and rings", stopped-released, stopped)
		}
		return res.Stats
	}, nil)
}
