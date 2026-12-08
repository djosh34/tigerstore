package wl

import (
	"fmt"
	"strings"
	"testing"
)

// The tables at the line, the buffers at their worst, Go's heap for the
// tables and the slab at its floor, its top past its limit by the most
// shrinkSlab lets it stand (slabSlack), fit the budget, at every budget a node
// keeps: each member count's least, and every MiB from there up to 1 GiB,
// then 2, 3 (the bench's) and 16 GiB (the manager's ruling C3: no floor
// of the line's own where the sum does not fit). At each least budget
// the key cap leaves keys at least keyCapFloor past an empty store's
// tables, the room for updates it keeps.
func TestTheTablesLineFitsTheBudget(t *testing.T) {
	for members := 1; members <= 7; members++ {
		for _, join := range []bool{false, true} {
			if join && members == 1 {
				continue
			}
			f := startFollowers(members, join)
			least := leastBudget(f)
			budgets := []int64{2 << 30, 3 << 30, 16 << 30}
			for b := least; b <= 1<<30; b += 1 << 20 {
				budgets = append(budgets, b)
			}
			for _, b := range budgets {
				line := tablesLineOf(b, f)
				worst := sizeFor(b).worst(b, f)
				goHeap := line * goPerTableMilli / 1000 * 5 / 4
				if sum := line + worst + goHeap + slabFloor(b) + slabSlack(b); sum > b {
					t.Fatalf("%s at %d MiB: the line %d, the buffers' worst %d, Go's heap for the tables %d, the slab's floor %d and its slack %d take %d bytes, past the budget by %d",
						who(members, join), b>>20, line, worst, goHeap, slabFloor(b), slabSlack(b), sum, sum-b)
				}
			}
			if room := keyCapOf(least, f) - emptyTables; room < keyCapFloor {
				t.Errorf("%s at its least budget, %d MiB: a key cap with %d bytes past an empty store's tables, under keyCapFloor %d", who(members, join), least>>20, room, keyCapFloor)
			}
		}
	}
	// The bench's budget keeps more for the tables than the quarter that
	// refused it at 716 MB (bench run 46331377851).
	if line := tablesLineOf(3<<30, startFollowers(3, false)); line <= 3<<30/4 {
		t.Errorf("at 3 GiB the line is %d MiB, no more than the quarter", line>>20)
	}
}

// The line scales its room without overflow (#1104): room*1000 passed
// int64 at a room of 9,223,372,036,854,775 bytes, about 8 PiB, so a
// budget past about 11,927 TiB got a line of 0, a key cap of 1, and kept
// nothing a smaller one did. At the budgets on each side of that, and at
// 1 EiB, the line is the room scaled, and the budget keeps.
func TestTheTablesLineHoldsPastItsOldOverflow(t *testing.T) {
	const per = 1000 + goPerTableMilli*5/4
	for _, f := range []int{0, 2, 8, 95} {
		for _, b := range []int64{16 << 30, 13_114_648_382_406_656, 13_114_648_382_406_656 + 1<<30, 14_753_554_258_460_672, 1 << 60} {
			room := b - sizeFor(b).worst(b, f) - slabFloor(b) - slabSlack(b)
			// The same quotient in floating point, to a part in 2^50.
			want := float64(room) * 1000 / per
			line := tablesLineOf(b, f)
			if d := float64(line) - want; d > want/(1<<50)+1 || -d > want/(1<<50)+1 {
				t.Errorf("%d followers at %d bytes: a line of %d, want %.0f", f, b, line, want)
			}
			if !keeps(b, f) {
				t.Errorf("%d followers: a budget of %d bytes does not keep, with a key cap of %d", f, b, keyCapOf(b, f))
			}
		}
	}
}

func who(members int, join bool) string {
	if join {
		return fmt.Sprintf("a node joining %d members", members-1)
	}
	return fmt.Sprintf("a member of %d", members)
}

// The slab's top, the rest the store maps and what Go needs stay within
// the budget as Go's need grows, a step at a time, each short of the
// slack the slab's top keeps past its limit (topMax): its limit leaves
// that slack out (relimit, the manager's ruling (a)+(b) on #1036).
// Without it, the top stood past the new limit, with nothing given back,
// and the store took more than its budget.
func TestTheSlabsTopStaysWithinTheBudget(t *testing.T) {
	const budget = 256 << 20
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	st.goLive = goShare(budget) * 4 / 5
	st.setBudget(budget, sizeFor(budget).mapped())
	value := strings.Repeat("v", 64<<10)
	// To the limit, less two values: each apply lets records go past it.
	for i := 0; st.slab.used+2*int64(len(value)) < st.limit; i++ {
		if i > 4096 {
			t.Fatalf("%d values did not fill the slab to its limit %d: %d used", i, st.limit, st.slab.used)
		}
		putValue(t, st, l, fmt.Sprintf("/s/%05d", i), value)
	}
	st.keepWithin()
	for step := range 64 {
		if held := st.outside() + st.goNeed(); held > budget {
			t.Fatalf("after %d steps of Go's need, the slab's top %d, the rest mapped %d and Go's need %d take %d bytes, past the budget by %d",
				step, st.slab.top, st.outside()-int64(st.slab.top), st.goNeed(), held, held-budget)
		}
		st.goLive += budget / 256
		st.keepWithin()
	}
}
