package sim

import (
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

// A Run that never returns fails the run naming its node at the run's
// shutdown too, when no start waited the full runEndLimit for it, as one
// begun less than that before the run's end, or no start at all: the
// shutdown waits for the processes at most runEndLimit, then fails
// naming each node whose last process has not returned. It waited for
// good, and the failure never came (#978's Opus review).
func TestAStuckRunWithNoStartWaitingFailsAtTheShutdown(t *testing.T) {
	simrun.Bubble(t, func(t *testing.T) {
		s, err := newSim(DefaultConfig(1))
		if err != nil {
			t.Fatal(err)
		}
		n := s.nodes[0]
		stuck := make(chan struct{})
		ran := make(chan struct{})
		n.ran = ran
		s.procs.Go(func() {
			<-stuck
			close(ran)
		})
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
			t.Fatal("the run's shutdown waited for a stuck process with no start waiting, past twice runEndLimit")
		}
		close(stuck)
		if err := s.failure(); err == nil || !strings.Contains(err.Error(), "node 1: its last process did not return from Run") {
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

// The shutdown names every node whose last process did not return, not
// only the first: s.fail keeps one failure (#978's re-check).
func TestTheShutdownNamesEveryStuckNode(t *testing.T) {
	simrun.Bubble(t, func(t *testing.T) {
		s, err := newSim(DefaultConfig(1))
		if err != nil {
			t.Fatal(err)
		}
		release := stuckProcs(s, s.nodes[0], s.nodes[2])
		_ = s.shutdown() // the test checks the failure itself
		release()
		err = s.failure()
		for _, id := range []string{"node 1:", "node 3:"} {
			if err == nil || !strings.Contains(err.Error(), id+" its last process did not return from Run") {
				t.Fatalf("the run's failure after its shutdown: %v; want it to name %s process", err, strings.TrimSuffix(id, ":")+"'s")
			}
		}
	})
}

// A run that failed already still shows, in its trace, the node whose
// last process did not return at its shutdown: the first failure is
// kept, and the stuck process was left unsaid (#978's re-check).
func TestAFailedRunsShutdownStillShowsAStuckNode(t *testing.T) {
	simrun.Bubble(t, func(t *testing.T) {
		s, err := newSim(DefaultConfig(1))
		if err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		s.fail("an earlier failure")
		s.mu.Unlock()
		release := stuckProcs(s, s.nodes[1])
		_ = s.shutdown() // the test checks the failure itself
		release()
		if trace := strings.Join(s.trace, "\n"); !strings.Contains(trace, "node 2: its last process did not return from Run") {
			t.Fatalf("after a failed run's shutdown with node 2 stuck, the trace does not name it:\n%s", trace)
		}
	})
}
