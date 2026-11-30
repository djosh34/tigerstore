package wl

import (
	"fmt"
	"testing"
)

// The tables at the line, the buffers at their worst, Go's heap for the
// tables and the slab at its floor fit the budget, at every budget a node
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
				if sum := line + worst + goHeap + slabFloor(b); sum > b {
					t.Fatalf("%s at %d MiB: the line %d, the buffers' worst %d, Go's heap for the tables %d and the slab's floor %d take %d bytes, past the budget by %d",
						who(members, join), b>>20, line, worst, goHeap, slabFloor(b), sum, sum-b)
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

func who(members int, join bool) string {
	if join {
		return fmt.Sprintf("a node joining %d members", members-1)
	}
	return fmt.Sprintf("a member of %d", members)
}
