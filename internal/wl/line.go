package wl

// The tables' line (the manager's rulings C, S1, (A), (B) and C3, on
// #1036 and #1038): how much the store's tables, outside Go's heap and
// never evicted, may take on a node with a budget. #998's key cap (the
// line less keyCapFloor), #1034's alarm and #1039's room all read it here.
// A flat quarter of the budget refused the k8s bench at 3 GiB (bench run
// 46331377851) at 716 MB of tables, though the node fit its budget.
//
//	line + worst + goPerTable*line*5/4 + slabFloor + slabSlack = budget
//
// The slab can be evicted and the tables cannot. With every buffer at its
// worst (sizes.worst, which counts their Go heap and the quarter more Go
// collects in), Go's heap for the tables at the line, and the slab at its
// floor and the most its top stands past its limit, the node still fits
// its budget. The line is that sum solved for
// the tables, at every budget, with no floor of its own (C3): a budget
// whose line leaves the key cap too small is below the least
// (leastBudget).

// slabMin is the least slab a node makes progress with: a page. On a
// cluster of three at its least budget, with the slab's limit capped from
// a page up, every cap ran the same mix of values of a mebibyte and small
// ones, read back one by one, in a range and through a watch, in about
// the same time, each value evicted and loaded back from the log
// (TestTheLeastSlabANodeMakesProgressWith, #1036's body). The slab gives
// back no less than a page (shrinkSlab), so a page is its least.
func slabMin() int64 { return int64(pageSize) }

// slabFloor is the least slab the line leaves the store: a 24th of the
// budget, and never less than slabMin (S1). It is a safety floor, not
// what keeps throughput: the line already takes every buffer at its
// worst, and the slab gives way to them only then.
func slabFloor(budget int64) int64 { return max(budget/24, slabMin()) }

// slabSlack is the most the slab's top stands past its limit before
// shrinkSlab gives it back (store.topMax): a 32nd of the budget. The
// store's limit takes what the rest of the budget leaves, so at the line,
// with the buffers at their worst, the slab's top may stand past the
// budget by that much, resident (#1036's node test, and the ruling (a) on
// it).
func slabSlack(budget int64) int64 { return budget / 32 }

// goPerTableMilli is Go's live heap per table byte, in thousandths,
// measured on the k8s bench at 3 GiB (#1036's body): over the 2,687
// memory samples of runs 46230475257 and 46331377851 (tables from 64 to
// 741 MB), the live heap stayed at or below 183 MB and 0.588 bytes per
// table byte. The 183 MB is the buffers' Go heap, which worst counts
// already, so it is not counted again ((A)). What grows with the tables
// is per key and per revision: a 16-byte tree child for each key in its
// directory's slice (about 33.5 bytes with the slices' room, by heap
// profile), and a 16-byte change for each revision since the last trim
// (about 20 with the slice's room), at most 0.36 bytes per table byte for
// any mix of puts and deletes. The fit's 0.588 is above it, and is kept
// above 741 MB of tables (#1036's body says what bounds the rest). What
// grows with the directories, their entries, index and chunks, the tables
// count themselves (tree.heapBytes): with a directory per key, four deep,
// it took Go's heap to 1.4 bytes a table byte, and a node at the line
// 39 MiB past its budget of 256 MiB (#1036's Astra review).
const goPerTableMilli = 588

// tablesLineOf is the line of a node with budget and followers, or 0 for
// a node with no budget: the most tables t for which t, the buffers at
// their worst, 5/4 of goPerTable*t, slabFloor and slabSlack fit the
// budget.
func tablesLineOf(budget int64, followers int) int64 {
	if budget <= 0 {
		return 0
	}
	room := budget - sizeFor(budget).worst(budget, followers) - slabFloor(budget) - slabSlack(budget)
	// room*1000/per, by quotient and remainder: the product overflowed
	// past a room of about 8 PiB, and the line came out 0 (#1104).
	const per = 1000 + goPerTableMilli*5/4
	return max(room/per*1000+room%per*1000/per, 0)
}

// lineFollowers is the followers this node's line counts its buffers for:
// the other members, and the learners the cluster may still add. A
// learner it has takes one of those places: counted twice, three voters
// and a learner at their least budget had a key cap below an empty
// store's tables (#1036's Astra review).
func (n *node) lineFollowers() int {
	return max(len(n.members)-1, 0) + max(maxLearners-n.learners(), 0)
}
