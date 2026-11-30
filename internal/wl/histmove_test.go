package wl

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// churn updates keys of st at random, n times: pushes take the freed slots
// first, out of the order the states were made.
func churn(t *testing.T, st *store, l *memLog, rng *rand.Rand, keys, n int) {
	t.Helper()
	for i := range n {
		putValue(t, st, l, fmt.Sprintf("/h/%07d", rng.IntN(keys)), strconv.Itoa(i))
	}
}

// compactAll compacts st at rev and trims through, as applies and idle
// turns do, and reports the longest end of an apply.
func compactAll(st *store, rev int64) (slowest time.Duration) {
	st.compact(rev)
	for {
		at := time.Now()
		st.endApply()
		slowest = max(slowest, time.Since(at))
		if !st.trimming {
			return slowest
		}
	}
}

// The history moves down once a compaction's trim frees a quarter of it,
// and every key reads back its states as before: the newest and each
// earlier one a read at the compacted revision or later sees.
func TestTheHistoryMovesDownAndReadsTheSame(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	rng := rand.New(rand.NewPCG(1036, 0))
	const keys = 500
	for i := range keys {
		putValue(t, st, l, fmt.Sprintf("/h/%07d", i), "0")
	}
	churn(t, st, l, rng, keys, 6000)
	compactAll(st, st.rev-3000)
	churn(t, st, l, rng, keys, 4000)
	// What each key reads at each revision from the next compaction on.
	from := st.rev - 2000
	want := map[string]string{}
	for rev := from; rev <= st.rev; rev += 97 {
		for i := 0; i < keys; i += 7 {
			key := fmt.Sprintf("/h/%07d", i)
			v, ok := valueAt(t, st, key, rev)
			want[key+"@"+strconv.FormatInt(rev, 10)] = fmt.Sprint(v, ok)
		}
	}
	high, moves := st.nhist, st.histMoves
	compactAll(st, from)
	if st.histMoves == moves {
		t.Fatalf("the history did not move: %d slots, %d free", st.nhist, st.nfree)
	}
	if st.nhist >= high || st.nfree != 0 || st.histFree != 0 {
		t.Fatalf("after the move: %d slots (from %d), %d free, free list at %d", st.nhist, high, st.nfree, st.histFree)
	}

	for rev := from; rev <= st.rev; rev += 97 {
		for i := 0; i < keys; i += 7 {
			key := fmt.Sprintf("/h/%07d", i)
			v, ok := valueAt(t, st, key, rev)
			if got := fmt.Sprint(v, ok); got != want[key+"@"+strconv.FormatInt(rev, 10)] {
				t.Fatalf("%s at %d reads %s after the move, %s before", key, rev, got, want[key+"@"+strconv.FormatInt(rev, 10)])
			}
		}
	}
	// Pushes after it take slots past the new top.
	churn(t, st, l, rng, keys, 100)
	if _, ok := valueAt(t, st, "/h/0000000", st.rev); !ok {
		t.Fatal("a key reads nothing after the move and more updates")
	}
}

// The end of the apply that moves the history stays under the slow-turn
// line, at the least budget's and at 2 GiB's cap of history, its states
// scattered by churn (#1036's ruling (b)). A measurement: set
// WL_HIST_MEASURE.
func TestAHistoryMoveFitsATurn(t *testing.T) {
	if os.Getenv("WL_HIST_MEASURE") == "" {
		t.Skip("a measurement: set WL_HIST_MEASURE")
	}
	for _, c := range []struct {
		name    string
		keys    int
		entries int
	}{{"137MiB", 20_000, 450_000}, {"2GiB", 400_000, 9_000_000}} {
		t.Run(c.name, func(t *testing.T) {
			st, l := newTestStore(t)
			t.Cleanup(func() { _ = st.close() })
			rng := rand.New(rand.NewPCG(998, 1036))
			for i := range c.keys {
				putValue(t, st, l, fmt.Sprintf("/h/%07d", i), "0")
			}
			// Rounds of churn and compaction scatter the states.
			for range 3 {
				churn(t, st, l, rng, c.keys, c.entries/2)
				compactAll(st, st.rev-int64(c.entries)/4)
			}
			churn(t, st, l, rng, c.keys, c.entries)
			high, moves := st.nhist, st.histMoves
			slowest := compactAll(st, st.rev-int64(c.entries)*2/3)
			for st.histMoves == moves {
				// The move waits for the trim's end; one more apply's end.
				at := time.Now()
				st.endApply()
				slowest = max(slowest, time.Since(at))
				if st.histMoves == moves {
					t.Fatalf("%s: the history did not move: %d slots, %d free", c.name, st.nhist, st.nfree)
				}
			}
			t.Logf("%s: %d keys, history %d slots (%d MiB) moved down to %d (%d MiB): the slowest apply's end %v, slow-turn line %v",
				c.name, c.keys, high, int64(high)*56>>20, st.nhist, int64(st.nhist)*56>>20, slowest, slowTurn)
			if slowest >= slowTurn {
				t.Errorf("%s: an apply's end took %v, past the slow-turn line of %v", c.name, slowest, slowTurn)
			}
		})
	}
}

// A checkpoint written over several turns holds the same store when the
// history moves between its turns: it walks each key's states afresh at
// each step, by key id, and holds no index into the table. And a store
// loaded from a checkpoint after a move, as at a restart or a snapshot's
// install, hashes the same as the store it was taken of.
func TestACheckpointHoldsTheStoreAcrossAHistoryMove(t *testing.T) {
	n, l := ckptNode(t)
	st := n.st
	rng := rand.New(rand.NewPCG(1036, 7))
	const keys = 60000
	for i := range keys {
		putValue(t, st, l, fmt.Sprintf("/h/%07d", i), "0")
	}
	churn(t, st, l, rng, keys, 3*keys)
	compactAll(st, st.rev-int64(keys))
	churn(t, st, l, rng, keys, keys)
	// Free a quarter and more of the history, but hold the move off until
	// the checkpoint is under way.
	st.compact(st.rev - int64(keys)/2)
	st.trimSteps(1 << 30)
	if int64(st.nfree) < (int64(st.nhist)-1)/histFreeShare {
		t.Fatalf("%d of %d history slots free: not enough for a move", st.nfree, st.nhist)
	}
	takeEveryValue(t)
	n.ckptFrom = int64(len(l.b))
	if err := n.startCkpt(42, 1, 0); err != nil {
		t.Fatal(err)
	}
	turns, high := 0, st.nhist
	for n.ckpt != nil {
		if err := n.ckptStep(n.ckpt.sent > 0); err != nil {
			t.Fatal(err)
		}
		if turns++; turns == 1 {
			st.moveHist()
			if st.nhist >= high {
				t.Fatalf("the forced move left %d history slots, from %d", st.nhist, high)
			}
		}
	}
	if turns < 3 {
		t.Fatalf("the checkpoint took %d turns: the move came after it was encoded", turns)
	}
	f, err := os.Open(filepath.Join(n.ckptDir, ckptName(42)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	loaded, err := newStore()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = loaded.close() })
	if _, err := loadCkpt(f, 1, loaded); err != nil {
		t.Fatal(err)
	}
	if got, want := loaded.stateHash(), st.stateHash(); got != want {
		t.Fatalf("the checkpoint written across the move loads to state %x, the store's is %x", got, want)
	}
}

// A history of one to three states with no slot free does not move: the
// quarter's test alone passed with none free, and it moved for nothing
// (#1040's review).
func TestAHistoryWithNoSlotFreeDoesNotMove(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	for i := range 3 {
		putValue(t, st, l, "/h", strconv.Itoa(i))
	}
	if st.nhist != 3 || st.nfree != 0 {
		t.Fatalf("%d history slots, %d free, want 3 and none", st.nhist, st.nfree)
	}
	st.compactHist()
	if st.histMoves != 0 {
		t.Fatal("a history with no slot free moved")
	}
}
