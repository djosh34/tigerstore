package wl

import (
	"fmt"
	"strconv"
	"testing"
)

// A turn's trim visits at most trimStates history states, past the key it
// ends on, however long the keys' chains: bounded by keys alone, a step
// over 4,096 hot keys walked their whole chains, 486 ms in one turn at 2
// GiB's cap (#1051). Every key is still trimmed, over more turns.
func TestATurnsTrimVisitsAtMostTrimStatesStates(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	const keys, chain = 4500, 200
	// Cold keys with states before the compaction, which the trim frees,
	// and hot keys with states after it, which it walks past.
	for j := range 3 {
		for i := range keys {
			putValue(t, st, l, fmt.Sprintf("/cold/%05d", i), strconv.Itoa(j))
		}
	}
	at := st.rev
	for j := range chain {
		for i := range keys {
			putValue(t, st, l, fmt.Sprintf("/hot/%05d", i), strconv.Itoa(j))
		}
	}
	st.compact(at)
	turns, most := 0, 0
	for st.trimming {
		free := st.nfree
		st.trimTurn()
		most = max(most, st.trimVisited)
		if st.trimVisited > trimStates || int(st.nfree-free) > trimStates {
			t.Fatalf("turn %d's trim visited %d history states and freed %d, past %d", turns, st.trimVisited, st.nfree-free, trimStates)
		}
		if turns++; turns > 10_000 {
			t.Fatal("the trim did not end")
		}
	}
	if st.trimKey != st.nkeys {
		t.Fatalf("the trim stopped at key %d of %d", st.trimKey, st.nkeys)
	}
	t.Logf("%d keys, %d hot with %d states each: trimmed in %d turns, the most a turn visited %d states", 2*keys, keys, chain, turns, most)
}

// One key's chain is no longer a turn's whole work: a turn stops at
// trimStates states inside a key, as it walks past the states newer than
// the compacted revision and as it frees those older, and goes on next
// turn. One key of some 10 million scattered states took a step to 1.6 s
// within 2 GiB's cap (#1053's Astra review).
func TestATurnsTrimStopsInsideAKeysLongChain(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	const chain = 600_000
	for i := range chain {
		putValue(t, st, l, "/old", strconv.Itoa(i))
	}
	putValue(t, st, l, "/new", "0")
	at := st.rev
	for i := range chain {
		putValue(t, st, l, "/new", strconv.Itoa(i))
	}
	putValue(t, st, l, "/old", "last")
	used := st.nhist - st.nfree
	st.compact(at)
	turns, visited := 0, 0
	for st.trimming {
		free := st.nfree
		st.trimTurn()
		visited += st.trimVisited
		// The states it frees, counted apart from its own count.
		if st.trimVisited > trimStates || int(st.nfree-free) > trimStates {
			t.Fatalf("turn %d's trim visited %d history states and freed %d, past %d, inside one key's chain", turns, st.trimVisited, st.nfree-free, trimStates)
		}
		if turns++; turns > 1000 {
			t.Fatal("the trim did not end")
		}
	}
	if st.trimKey != st.nkeys || st.nhist-st.nfree >= used {
		t.Fatalf("after %d turns: the trim at key %d of %d, %d states in use of %d", turns, st.trimKey, st.nkeys, st.nhist-st.nfree, used)
	}
	t.Logf("two keys of %d states, one walked past, one freed: %d turns, %d states visited", chain, turns, visited)
}

// A compaction while a turn's trim stands inside a key's chain starts the
// walk again from the first key and its own chain: kept from the key it
// stopped in, it walked that key's chain for the first key's, and left
// the first key's freed states in place until the next pass (#1053's
// re-check).
func TestACompactionInsideAKeysChainTrimsEveryKeyItsOwn(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	putValue(t, st, l, "/a", "0")
	for i := range 50 {
		putValue(t, st, l, "/b", strconv.Itoa(i))
	}
	st.compact(1)
	st.trimSome(10, 10)
	if st.trimAt == 0 || st.trimKey != 1 {
		t.Fatalf("the turn stopped at key %d, at state %d, want inside /b's chain", st.trimKey, st.trimAt)
	}
	// Puts with no apply's end, whose trim turn would finish the walk.
	put := func(key, value string) {
		t.Helper()
		id, err := st.intern([]byte(key))
		if err != nil {
			t.Fatal(err)
		}
		st.rev++
		if _, err := st.put(id, []byte(value), 0, st.rev, l.add(value), true); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 20 {
		put("/a", strconv.Itoa(i+1))
	}
	st.compact(st.rev)
	put("/a", "newest")
	if st.trimKey != 0 || !st.trimming {
		t.Fatalf("the second compaction left the trim at key %d, trimming %v", st.trimKey, st.trimming)
	}
	st.trimSteps(1 << 20)
	a, _ := st.find([]byte("/a"))
	chain := 0
	for h := st.keys[a].hist; h != 0; h = st.hist[h].prev {
		chain++
	}
	if chain != 1 {
		t.Fatalf("after the second compaction's trim, /a keeps %d states, want 1: its state at the compacted revision", chain)
	}
}
