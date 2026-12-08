package sim

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestAStartWaitsForItsLastProcessAndSaysSo checks the gate a node's start
// waits at for its last process to return from Run (#819). A wait shows
// in the trace; a Run that never returns fails the run within
// runEndLimit, naming the node, rather than a check later on the node
// left down (#945).
func TestAStartWaitsForItsLastProcessAndSaysSo(t *testing.T) {
	simrun.Bubble(t, func(t *testing.T) {
		s, err := newSim(DefaultConfig(1))
		if err != nil {
			t.Fatal(err)
		}
		n := s.nodes[0]
		ended := make(chan struct{})
		time.AfterFunc(time.Second, func() { close(ended) })
		if !s.ran(n, ended) {
			t.Fatal("a start gave up on a process that ended 1 s later")
		}
		trace := strings.Join(s.trace, "\n")
		if !strings.Contains(trace, "node 1: its start waits for its last process to end") || !strings.Contains(trace, "node 1: its last process ended, 1.000 s after") {
			t.Fatalf("the trace does not show the wait:\n%s", trace)
		}
		if s.ran(n, make(chan struct{})) {
			t.Fatal("a start went on with a process that never ended")
		}
		if err := s.failure(); err == nil || !strings.Contains(err.Error(), "node 1: its last process did not return from Run within 30") {
			t.Fatalf("the run's failure: %v; want it to name node 1's process", err)
		}
	})
}

// A Run that never returns fails the run naming its node, and the
// failure reaches the caller: the run's shutdown waits for every process,
// and one that never ends held it, and with it the failure, for good
// (#978's Astra review).
func TestAStuckRunsFailureReachesTheCaller(t *testing.T) {
	simrun.Bubble(t, func(t *testing.T) {
		s, err := newSim(DefaultConfig(1))
		if err != nil {
			t.Fatal(err)
		}
		n := s.nodes[0]
		stuck := make(chan struct{})
		ran := make(chan struct{})
		s.procs.Go(func() {
			<-stuck
			close(ran)
		})
		if s.ran(n, ran) {
			t.Fatal("a start went on with a process that never ended")
		}
		done := make(chan struct{})
		go func() {
			_ = s.shutdown() // the test checks the failure itself
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Duration(2 * runEndLimit)):
			close(stuck)
			<-done
			t.Fatal("the run's shutdown waited for the stuck process past twice runEndLimit")
		}
		close(stuck)
		if err := s.failure(); err == nil || !strings.Contains(err.Error(), "node 1: its last process did not return from Run within 30") {
			t.Fatalf("the run's failure after its shutdown: %v; want it to name node 1's process", err)
		}
	})
}

// stuckProcs gives each of nodes a last process that never returns from
// Run until release is called.
func stuckProcs(s *Sim, nodes ...*node) (release func()) {
	stuck := make(chan struct{})
	for _, n := range nodes {
		ran := make(chan struct{})
		n.ran = ran
		s.procs.Go(func() {
			<-stuck
			close(ran)
		})
	}
	return func() { close(stuck) }
}

// A start found node 1's last process stuck (ran), so the run's
// shutdown waits for the processes at most runEndLimit, and names every
// node whose last process did not return, in its error and its trace,
// though the run had failed already, at the start: s.fail keeps one
// failure (#978's re-check; the shutdown bounded only past a stuck start,
// #978's ruling (a)).
func TestTheShutdownNamesEveryStuckNode(t *testing.T) {
	simrun.Bubble(t, func(t *testing.T) {
		s, err := newSim(DefaultConfig(1))
		if err != nil {
			t.Fatal(err)
		}
		release := stuckProcs(s, s.nodes[0], s.nodes[2])
		if s.ran(s.nodes[0], s.nodes[0].ran) {
			t.Fatal("a start went on with a process that never ended")
		}
		err = s.shutdown()
		release()
		for _, id := range []string{"node 1:", "node 3:"} {
			if err == nil || !strings.Contains(err.Error(), id+" its last process did not return from Run") {
				t.Fatalf("the shutdown's error: %v; want it to name %s process", err, strings.TrimSuffix(id, ":")+"'s")
			}
		}
		if trace := strings.Join(s.trace, "\n"); !strings.Contains(trace, "node 3: its last process did not return from Run") {
			t.Fatalf("after the shutdown with node 3 stuck too, the trace does not name it:\n%s", trace)
		}
	})
}

// A cold restart whose process never returned from Run names the stuck
// node in the run's trace: its trace was copied before its shutdown
// added the line (#1061).
func TestAColdRestartsStuckNodeIsInTheRunsTrace(t *testing.T) {
	simrun.Bubble(t, func(t *testing.T) {
		s, err := newSim(DefaultConfig(1))
		if err != nil {
			t.Fatal(err)
		}
		r, err := newSim(DefaultConfig(2))
		if err != nil {
			t.Fatal(err)
		}
		release := stuckProcs(r, r.nodes[1])
		if r.ran(r.nodes[1], r.nodes[1].ran) {
			t.Fatal("a start went on with a process that never ended")
		}
		err = s.endColdRestart(r, &checkpoint{}, 0, nil)
		release()
		if err == nil || !strings.Contains(err.Error(), "the cold restart: node 2: its last process did not return from Run") {
			t.Fatalf("the cold restart's error: %v; want it to name node 2's process", err)
		}
		named := slices.ContainsFunc(s.trace, func(l string) bool {
			return strings.Contains(l, "cold restart:") && strings.Contains(l, "node 2: its last process did not return from Run within 30.000 s of the run's shutdown")
		})
		if !named {
			t.Fatalf("the run's trace does not name the cold restart's stuck node:\n%s", strings.Join(s.trace, "\n"))
		}
		if err := s.shutdown(); err != nil {
			t.Fatal(err)
		}
	})
}

// A map element changed in an if's own statement translates for gosim
// (#1032): its translator panicked on one, so that no test of a package
// that held one could be built for the simulator.
func TestAMapElementChangedInAnIfsStatementTranslates(t *testing.T) {
	pins := map[int64]int{4: 2}
	if pins[4]--; pins[4] != 1 {
		t.Fatalf("after pins[4]-- in an if: %d, want 1", pins[4])
	}
	if pins[4] -= 1; pins[4] != 0 {
		t.Fatalf("after pins[4] -= 1 in an if: %d, want 0", pins[4])
	}
}
