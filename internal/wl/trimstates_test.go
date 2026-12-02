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
	for i := range keys {
		putValue(t, st, l, fmt.Sprintf("/cold/%05d", i), "v")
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
		st.trimTurn()
		most = max(most, st.trimVisited)
		if st.trimVisited > trimStates+chain+1 {
			t.Fatalf("turn %d's trim visited %d history states, past %d and a key's chain of %d", turns, st.trimVisited, trimStates, chain)
		}
		if turns++; turns > 10_000 {
			t.Fatal("the trim did not end")
		}
	}
	if int(st.trimKey) < int(st.nkeys) && st.trimming {
		t.Fatalf("the trim stopped at key %d of %d", st.trimKey, st.nkeys)
	}
	t.Logf("%d keys, %d hot with %d states each: trimmed in %d turns, the most a turn visited %d states", 2*keys, keys, chain, turns, most)
}
