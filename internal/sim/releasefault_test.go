//go:build simio

package sim

import (
	"fmt"
	"runtime/debug"
	"sync/atomic"
	"testing"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// The end's checks never read a process's store once its run gave it back
// (#1130). Under simio a node's store is real mmap: released, a read of it
// faults. Each time a process's run returns, before the simulator handles
// its exit, the window in which the checks may still count it, this runs
// them as the end does, under the lock, over every node, and reads every
// state they may read (countedStates), with faults turned into panics:
// none may fault. A crash takes the process from its
// node first; one that stops on its own, on an injected disk error, is
// still its node's in the window, as TestFailedSyncThenRestart's runs
// stop them. Without the Stopping hook, the run gave back the store with
// the process's state still pointing into it, and the checks read it
// unmapped.
func TestTheEndsChecksNeverReadAReleasedStore(t *testing.T) {
	var windows, owned, faults atomic.Int64
	var first atomic.Value
	testAfterRun = func(s *Sim, p *proc) {
		windows.Add(1)
		s.mu.Lock()
		defer s.mu.Unlock()
		if p.n.proc == p {
			owned.Add(1) // still its node's: the checks may count it
		}
		func() {
			was := debug.SetPanicOnFault(true)
			defer debug.SetPanicOnFault(was)
			defer func() {
				if r := recover(); r != nil {
					if faults.Add(1) == 1 {
						first.Store(fmt.Sprint(r))
					}
				}
			}()
			_ = sameStates(s.nodes)
			// sameStates reads a state only where two nodes applied to
			// the same index: every state it may read, read here.
			for _, n := range countedStates(s.nodes) {
				if st := n.proc.wl.turn.State; st != nil {
					_ = st()
				}
			}
		}()
	}
	t.Cleanup(func() { testAfterRun = nil })
	simrun.Each(t, []uint64{3800}, func(t *testing.T, seed uint64) Stats {
		cfg := DefaultConfig(seed)
		cfg.Faults = Faults{DiskErrorEvery: 500 * Millisecond, CrashEvery: 2 * Second, MaxDown: Second}
		cfg.syncFaultExits = true
		cfg.SegmentBytes = 256
		cfg.Duration = 10 * Second
		cfg.Heal = 8 * Second
		res := run(t, cfg)
		t.Logf("%d crashes, %d failed syncs; the checks ran in %d windows after a run returned, %d of a process still its node's, and faulted %d times", res.Stats.Crashes, res.Stats.Disk.FailedSyncs, windows.Load(), owned.Load(), faults.Load())
		if owned.Load() == 0 {
			t.Fatalf("no process stopped on its own: the checks never ran on one still its node's (%d windows)", windows.Load())
		}
		if faults.Load() != 0 {
			t.Fatalf("the end's checks read a released store %d times: %v", faults.Load(), first.Load())
		}
		return res.Stats
	}, nil)
}
