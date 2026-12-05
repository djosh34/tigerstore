package wl

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
	"unsafe"
)

// churn updates keys of st at random, n times: pushes take the freed slots
// first, out of the order the states were made.
func churn(t *testing.T, st *store, l *memLog, rng *rand.Rand, keys, n int) {
	t.Helper()
	for i := range n {
		putValue(t, st, l, fmt.Sprintf("/h/%07d", rng.IntN(keys)), strconv.Itoa(i))
	}
}

// compactAll compacts st at rev and runs turns of the loop, each its step
// (stepHist) and an apply's end, until the trim is done and no move of
// the history is due.
func compactAll(st *store, rev int64) {
	st.compact(rev)
	for {
		st.stepHist()
		st.endApply()
		if !st.trimming && !st.histDue {
			return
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

// measureCompaction compacts st at rev and runs turns of the loop until
// the trim is done and the history has moved, and reports the slowest
// turn of the trim and the turn of the move, each with what else ran in it.
func measureCompaction(st *store, rev int64) (trim, move time.Duration) {
	st.compact(rev)
	for turn := 0; turn < 1_000_000 && (st.trimming || st.histDue); turn++ {
		at, moves := time.Now(), st.histMoves
		st.stepHist()
		st.endApply()
		if took := time.Since(at); st.histMoves != moves {
			move = max(move, took)
		} else {
			trim = max(trim, took)
		}
	}
	return trim, move
}

// Every turn of a compaction, its trim's steps and the move of the
// history after them, stays under the slow-turn line, at the least
// budget's and at 2 GiB's cap of history, its states scattered by churn
// (#1036's ruling (b)), and with cold keys' chains ahead of hot keys'
// updated round-robin, which left 768 keys to the trim's last step and
// took it and the move to 245 ms in one turn (#1040's Astra review). A
// measurement: set WL_HIST_MEASURE.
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
			trim, move := measureCompaction(st, st.rev-int64(c.entries)*2/3)
			if st.histMoves == moves {
				t.Fatalf("%s: the history did not move: %d slots, %d free", c.name, st.nhist, st.nfree)
			}
			t.Logf("%s: %d keys, history %d slots (%d MiB) moved down to %d (%d MiB): the slowest trim turn %v, the move's turn %v, slow-turn line %v",
				c.name, c.keys, high, int64(high)*56>>20, st.nhist, int64(st.nhist)*56>>20, trim, move, slowTurn)
			if trim >= slowTurn || move >= slowTurn {
				t.Errorf("%s: a trim turn took %v and the move's %v, past the slow-turn line of %v", c.name, trim, move, slowTurn)
			}
		})
	}
	// Astra's layout at 2 GiB's cap (#1040's review): 3,840 cold keys'
	// chains first, then 5,120 keys updated round-robin, some 12.1 million
	// states, compacted past the cold keys' updates, which frees just over
	// a quarter: the trim's last step holds 768 hot keys' long chains.
	t.Run("2GiB-cold-hot", func(t *testing.T) {
		st, l := newTestStore(t)
		t.Cleanup(func() { _ = st.close() })
		const cold, hot, chain, rounds = 3840, 5120, 1000, 1620
		for i := range cold {
			for j := range chain {
				putValue(t, st, l, fmt.Sprintf("/c/%07d", i), strconv.Itoa(j))
			}
		}
		at := st.rev
		for j := range rounds {
			for i := range hot {
				putValue(t, st, l, fmt.Sprintf("/w/%07d", i), strconv.Itoa(j))
			}
		}
		high, moves := st.nhist, st.histMoves
		trim, move := measureCompaction(st, at)
		if st.histMoves == moves {
			t.Fatalf("the history did not move: %d slots, %d free", st.nhist, st.nfree)
		}
		t.Logf("cold-hot: history %d slots (%d MiB) moved down to %d: the slowest trim turn %v, the move's turn %v, slow-turn line %v",
			high, int64(high)*56>>20, st.nhist, trim, move, slowTurn)
		// The move runs alone on its turn, and the trim's turns visit at
		// most trimStates states each: by keys alone, a step walked 4,096
		// hot keys' chains, 486 ms (#1051).
		if trim >= slowTurn || move >= slowTurn {
			t.Errorf("cold-hot: a trim turn took %v and the move's %v, past the slow-turn line of %v", trim, move, slowTurn)
		}
	})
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

// The history moves on a turn after the one whose apply, or idle trim,
// ends a compaction's trim: the trim's last step and the move, together,
// took 245 ms of one turn at 2 GiB's cap (#1040's Astra review). A turn
// here is the loop's: its step (stepHist), then its applies' ends, or its
// idle trim.
func TestTheHistoryMovesOnATurnAfterTheTrimEnds(t *testing.T) {
	for _, idle := range []bool{false, true} {
		st, l := newTestStore(t)
		t.Cleanup(func() { _ = st.close() })
		rng := rand.New(rand.NewPCG(1040, 1))
		const keys = 500
		for i := range keys {
			putValue(t, st, l, fmt.Sprintf("/h/%07d", i), "0")
		}
		churn(t, st, l, rng, keys, 3*trimStep)
		st.compact(st.rev - 100)
		// Each turn in the loop's order: an idle turn's trim comes before
		// the wait and the turn's step; an apply comes after the step.
		trimEnded, moved := -1, -1
		mark := func(turn int) {
			if st.histMoves > 0 && moved < 0 {
				moved = turn
			}
			if !st.trimming && trimEnded < 0 {
				trimEnded = turn
			}
		}
		for turn := 0; turn < 1000 && moved < 0; turn++ {
			if idle {
				st.idleTrim()
				mark(turn)
				st.stepHist()
			} else {
				st.stepHist()
				mark(turn)
				st.endApply()
			}
			mark(turn)
		}
		if trimEnded < 0 || moved < 0 || moved <= trimEnded {
			t.Fatalf("idle %v: the trim ended on turn %d and the history moved on turn %d, want a later one", idle, trimEnded, moved)
		}
	}
}

// A history tail the system did not drop, locked pages on a kernel without
// MADV_DONTNEED_LOCKED, stays counted resident, and pushes take it again
// before the count grows: the cap credited it as given back, and admitted
// new keys against pages still resident (#1040's Astra review).
func TestAHistoryTailTheSystemKeepsStaysCounted(t *testing.T) {
	was := histDrop
	histDrop = func([]byte) bool { return false }
	t.Cleanup(func() { histDrop = was })
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	putValue(t, st, l, "/a", "0")
	for i := range 4 * pageSize {
		putValue(t, st, l, "/hot", strconv.Itoa(i))
	}
	high, tables, outside := st.nhist, st.tableBytes(), st.outside()
	st.compact(st.rev)
	for turn := 0; turn < 1000 && (st.trimming || st.histDue); turn++ {
		st.stepHist()
		st.endApply()
	}
	if st.histMoves == 0 || st.nhist >= high {
		t.Fatalf("the history did not move: %d slots from %d, %d moves", st.nhist, high, st.histMoves)
	}
	// The kept tail counts whole: the tables lose at most the entries
	// counted ahead for the live keys' deletes, which now fit in it.
	const size = int64(unsafe.Sizeof(histEnt{}))
	if got := st.tableBytes(); st.histResident() != int64(high) || got < tables-st.liveKeys*size {
		t.Fatalf("with the tail's pages kept, %d history slots count resident of %d, and the tables %d bytes, from %d", st.histResident(), high, got, tables)
	}
	// What the node maps outside Go's heap counts the kept tail too, as the
	// slab's room is set from it (relimit).
	if got := st.outside(); got < outside {
		t.Fatalf("with the tail's pages kept, the store counts %d bytes outside Go's heap, down from %d", got, outside)
	}
	// Pushes into the kept tail grow nothing.
	after := st.tableBytes()
	for i := range int(high-st.nhist) / 2 {
		putValue(t, st, l, "/hot", "again-"+strconv.Itoa(i))
	}
	if got := st.tableBytes(); got != after {
		t.Fatalf("pushes into the kept tail took the tables from %d to %d bytes", after, got)
	}
}
