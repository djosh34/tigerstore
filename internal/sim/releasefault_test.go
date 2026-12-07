//go:build simio && race

package sim

import (
	"fmt"
	"runtime/debug"
	"sync/atomic"
	"testing"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// The end's checks never count a process once its run gave back its
// store (#1130). Under simio a node's store is real mmap: released, a
// read of it faults. Each time a process's run returns, before the
// simulator handles its exit, while the process is still its node's and
// had applied entries, so had published a state the checks read: the
// checks must not count it (countedStates), and a read of its state, if
// they did, must not fault. No other node is read, as those are not
// frozen. A crash takes the process from its node first; one that stops
// on its own, on an injected disk error, is still its node's in the
// window, as TestFailedSyncThenRestart's runs stop them. Without the
// Stopping hook, the checks counted it, with its state pointing into the
// store the run gave back, and its read could fault. Built with race, as
// race-sim runs it: natively, on real mmap.
func TestTheEndsChecksNeverReadAReleasedStore(t *testing.T) {
	var windows, qualified, counted, faults atomic.Int64
	var first atomic.Value
	testAfterRun = func(s *Sim, p *proc) {
		windows.Add(1)
		s.mu.Lock()
		defer s.mu.Unlock()
		n := p.n
		if n.proc != p || p.wl.turn.Applied == 0 {
			return // the checks do not count it, or it published no state
		}
		qualified.Add(1)
		for _, c := range countedStates([]*node{n}) {
			counted.Add(1)
			st := c.proc.wl.turn.State
			if st == nil {
				continue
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
				_ = st()
			}()
		}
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
		t.Logf("%d crashes, %d failed syncs; %d windows after a run returned, %d of a process still its node's with a state, %d of them counted by the checks, %d faults", res.Stats.Crashes, res.Stats.Disk.FailedSyncs, windows.Load(), qualified.Load(), counted.Load(), faults.Load())
		if qualified.Load() == 0 {
			t.Fatalf("no window qualified: no process stopped on its own with a state (%d windows)", windows.Load())
		}
		if faults.Load() != 0 {
			t.Errorf("the end's checks read a released store %d times: %v", faults.Load(), first.Load())
		}
		if counted.Load() != 0 {
			t.Errorf("the end's checks counted %d processes whose run had returned", counted.Load())
		}
		return res.Stats
	}, nil)
}
