package wl

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// TestAKeyListCountsAsTheOldScan is #968's re-check: keyList and idList,
// a scan up to keyListScan entries and a set past it, count keys and ids
// each once, in the order they came, as the scans they replace did
// (hasKey, slices.Contains), on random sequences of a fixed seed with
// repeats, of every length across the set's start.
func TestAKeyListCountsAsTheOldScan(t *testing.T) {
	rng := rand.New(rand.NewPCG(968, 3))
	for round := range 3000 {
		n, space := rng.IntN(4*keyListScan), 1+rng.IntN(3*keyListScan)
		var l keyList
		var il idList
		var old [][]byte
		var oldIDs []uint32
		for i := range n {
			k := []byte(fmt.Sprintf("/k/%d", rng.IntN(space)))
			wantNew := !hasKey(old, k)
			if wantNew {
				old = append(old, k)
			}
			if got := l.add(k); got != wantNew {
				t.Fatalf("round %d, key %d %q: keyList.add %v, the scan %v", round, i, k, got, wantNew)
			}
			id := uint32(rng.IntN(space))
			wantID := !slices.Contains(oldIDs, id)
			if wantID {
				oldIDs = append(oldIDs, id)
			}
			if got := il.add(id); got != wantID {
				t.Fatalf("round %d, id %d %d: idList.add %v, the scan %v", round, i, id, got, wantID)
			}
		}
		if len(l.list) != len(old) || len(il.list) != len(oldIDs) {
			t.Fatalf("round %d: keyList counted %d keys, idList %d ids; the scans %d and %d", round, len(l.list), len(il.list), len(old), len(oldIDs))
		}
		for i := range old {
			if string(l.list[i]) != string(old[i]) {
				t.Fatalf("round %d: keyList's key %d is %q, the scan's %q", round, i, l.list[i], old[i])
			}
		}
		if !slices.Equal(il.list, oldIDs) {
			t.Fatalf("round %d: idList's ids %v, the scan's %v", round, il.list, oldIDs)
		}
		for k := range space {
			key := []byte(fmt.Sprintf("/k/%d", k))
			if l.has(key) != hasKey(old, key) {
				t.Fatalf("round %d: keyList.has(%q) %v, the scan %v", round, key, l.has(key), hasKey(old, key))
			}
		}
	}
}
