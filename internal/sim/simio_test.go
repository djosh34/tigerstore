//go:build simio

package sim

import (
	"strings"
	"testing"

	"github.com/djosh34/tigerstore/internal/simrun"
)

func init() { simioBuild = true }

// A seed that fails under race-sim, which builds the simulator's tests
// with simio, prints a replay with simio: without it, a test built only
// with simio matches nothing and the replay passes with no test run
// (#1142's re-check).
func TestARaceReplayBuildsWithSimio(t *testing.T) {
	if !simrun.Race {
		t.Skip("the native replay under -race; scripts/sim.sh replays the rest")
	}
	cmd := replayCommand("TestSeeds/7", 7)
	t.Logf("command: %s", cmd)
	if !strings.Contains(cmd, " -tags simio ") {
		t.Fatalf("the replay of a seed under -race -tags simio has no -tags simio: %s", cmd)
	}
}
