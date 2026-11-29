package wl

import "unsafe"

// The key cap (#998): a put or a Txn that would add keys, or directories,
// whose room grows the store's tables past their share of the budget is
// refused before it is proposed. The tables, the key and history entries,
// the hash index and the key slab's bytes, live outside Go's heap and
// never give memory back, so nothing bounded them by the budget: past
// about 160,000 keys at 171 MiB they alone took the quarter of the budget
// the store keeps, and the slab kept nothing.
//
// The check counts the tables as tableBytes does, and what the request
// would add: a key the store has adds nothing, and a new key its entry,
// the history entry its delete will push, and the slots of its bytes and
// of the directories it makes. So a refusal clears once deletes and a
// compaction's trim free entries, whatever the size of the next key, and
// updates of keys the store has are never refused. The hash index's
// doubling is counted at its peak, both copies mapped at once.
//
// Writes admitted but not yet applied grow nothing yet: each one's growth
// is held (capHeld) from its admission until its batch, or a later batch
// of this node, applies, or the batch fails, as the ring's pledges are.
// Admitted against the tables alone, every new key of a turn passed: the
// uncommitted proposals, 10 MiB at 171 MiB, hold some 200,000 new keys.

// keyCapFloor is the slab's least room the cap leaves the store: the
// tables get the quarter of the budget the store keeps (keeps) less it.
const keyCapFloor = 8 << 20

// keyCapOf is the most the store's tables may take on a node with budget,
// or 0 for no cap, as a node with no budget has.
func keyCapOf(budget int64) int64 {
	if budget <= 0 {
		return 0
	}
	return max(budget/4-keyCapFloor, 1)
}

// keyCap is the most the store's tables may take on this node.
func (st *store) keyCap() int64 { return keyCapOf(st.budget) }

// keyCap is the key cap the node admits against: the least of its own
// and every member's that announced a budget (member.budget). Every
// member applies the keys any member admits, so a member with a smaller
// budget than this node's held only its own admissions to its cap. A
// member that has not announced one yet holds none.
func (n *node) keyCap() int64 {
	limit := n.st.keyCap()
	for i := range n.members {
		if c := keyCapOf(n.members[i].budget); c > 0 && (limit == 0 || c < limit) {
			limit = c
		}
	}
	return limit
}

// tableBytes is what the store's tables take, as the key cap counts them:
// the key entries in use, the history entries in use and one more for
// each live key, the hash index, and the key arena up to its top.
//   - A delete pushes its key's live state to the history, and deletes
//     are never refused: each live key's entry is counted ahead, so
//     deleting every key at the cap takes nothing past it (#998's
//     re-check: counted only once pushed, the history of a DeleteRange of
//     every key, 1.8 MB at 32,000 keys, took the tables past the cap).
//   - Freed key and history entries are taken again before the tables
//     grow, so the entries in use bound what the tables ever held, and a
//     compaction's trim brings the count down: a refusal clears.
//   - The arena is counted up to its top, as it is resident: its freed
//     slots take only names of their size, and it moves down once a
//     quarter of it is free (compactArena).
//
// So the tables' resident memory stays within the cap, but for the
// history of updates since the last compaction (#998's ruling (a)):
// updates of keys the store has push history too and are never refused,
// and the count holds their entries only once pushed, until a
// compaction's trim. That gap is #1034's.
func (st *store) tableBytes() int64 {
	return int64(st.nkeys-uint32(len(st.keyFree)))*int64(unsafe.Sizeof(keyEnt{})) +
		(int64(st.nhist-st.nfree)+st.liveKeys)*int64(unsafe.Sizeof(histEnt{})) +
		int64(len(st.hash))*8 + int64(st.kmem.top)
}

// keyGrowth adds up what new keys add to the tables as tableBytes counts
// them.
type keyGrowth struct {
	st   *store
	keys [][]byte // the keys counted, each once
	dirs [][]byte // the directories they make, each once
	slab int64    // the key arena's slots
}

// add counts key, a key of a put: its slot, and those of the directories
// it makes.
func (g *keyGrowth) add(key []byte) {
	st := g.st
	if _, ok := st.find(key); ok {
		return
	}
	for _, k := range g.keys {
		if string(k) == string(key) {
			return
		}
	}
	g.keys = append(g.keys, key)
	g.slot(len(key))
	for d := keyDir(key); len(d) > 0; d = dirOf(d[:len(d)-1]) {
		if _, ok := st.tree.lookup(d); ok {
			break
		}
		seen := false
		for _, e := range g.dirs {
			if string(e) == string(d) {
				seen = true
				break
			}
		}
		if seen {
			break
		}
		g.dirs = append(g.dirs, d)
		g.slot(len(d))
	}
}

// slot counts a slot of n bytes in the key arena.
func (g *keyGrowth) slot(n int) {
	_, size := classOf(n)
	g.slab += int64(size)
}

// bytes is the growth of the keys counted: their slots, a key entry and
// the history entry its delete pushes each, and the hash index's
// doublings, each at its peak with the index before it still mapped. A
// slot is counted whole even where a freed one of its size is taken
// again: the count only runs ahead of the arena then.
func (g *keyGrowth) bytes() int64 {
	st := g.st
	n := int64(len(g.keys))
	if n == 0 {
		return g.slab
	}
	grow := g.slab + n*int64(unsafe.Sizeof(keyEnt{})+unsafe.Sizeof(histEnt{}))
	used := int64(st.nkeys) - int64(len(st.keyFree))
	for size := int64(len(st.hash)); 2*(used+n) > size; size *= 2 {
		grow += 2 * size * 8
	}
	return grow
}

// putGrowth is what a put or a Txn of kind would grow the tables by: a
// Txn's branch that grows them more, with a nested Txn's either branch.
func (st *store) putGrowth(kind uint8, msg []byte) int64 {
	switch kind {
	case kPut:
		var r putReq
		if parsePut(msg, &r) != nil {
			return 0
		}
		g := keyGrowth{st: st}
		g.add(r.key)
		return g.bytes()
	case kTxn:
		var most int64
		for branch := 2; branch <= 3; branch++ {
			g := keyGrowth{st: st}
			txnPutKeys(msg, branch, &g)
			most = max(most, g.bytes())
		}
		return most
	}
	return 0
}

// txnPutKeys counts the keys of the puts in branch (2, success; 3,
// failure) of txn, and those of a nested Txn's either branch.
func txnPutKeys(txn []byte, branch int, g *keyGrowth) {
	for m := txn; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return
		}
		m = rest
		if num != branch {
			continue
		}
		onum, _, _, op, _, err := field(p)
		if err != nil {
			continue
		}
		switch onum {
		case 2:
			var r putReq
			if parsePut(op, &r) == nil {
				g.add(r.key)
			}
		case 4:
			txnPutKeys(op, 2, g)
			txnPutKeys(op, 3, g)
		}
	}
}

// capHold is the tables' growth held for the writes of this node's batch
// seq.
type capHold struct {
	seq   uint64
	bytes int64
}

// keyCapRefuses reports whether a put or a Txn of kind would grow the
// store's tables past the key cap, with the growth held for the writes
// admitted before it. If not, it returns the request's growth, which
// holdCap holds once the write is in the batch.
func (n *node) keyCapRefuses(kind uint8, msg []byte) (int64, bool) {
	limit := n.keyCap()
	if limit == 0 || (kind != kPut && kind != kTxn) {
		return 0, false
	}
	grow := n.st.putGrowth(kind, msg)
	if grow == 0 {
		return 0, false
	}
	return grow, n.st.tableBytes()+n.capHeld+grow > limit
}

// refuseKeyCap answers a write the key cap refuses: the one place its
// refusal is made. It is etcd's NOSPACE error, and raises no alarm, so
// that updates of the keys the store has go on (#998).
func (n *node) refuseKeyCap(c *client, s *stream) {
	n.reject(c, s, requestErr(codeResourceExhausted, msgNoSpace))
}

// holdCap holds grow for the write just added to the open batch.
func (n *node) holdCap(grow int64) {
	n.capBatch += grow
	n.capHeld += grow
}

// proposeCap moves the open batch's held growth to batch seq, proposed.
func (n *node) proposeCap(seq uint64) {
	if n.capBatch == 0 {
		return
	}
	n.capHolds = append(n.capHolds, capHold{seq: seq, bytes: n.capBatch})
	n.capBatch = 0
}

// appliedCap lets go of the growth held for this node's batch seq, which
// applied, and for its batches before: one from this node that has not
// applied by then never does.
func (n *node) appliedCap(seq uint64) {
	k := 0
	for ; k < len(n.capHolds) && n.capHolds[k].seq <= seq; k++ {
		n.capHeld -= n.capHolds[k].bytes
	}
	if k > 0 {
		n.capHolds = append(n.capHolds[:0], n.capHolds[k:]...)
	}
}

// failedCap lets go of the growth held for this node's batch seq, which
// never applies.
func (n *node) failedCap(seq uint64) {
	for i, h := range n.capHolds {
		if h.seq == seq {
			n.capHeld -= h.bytes
			n.capHolds = append(n.capHolds[:i], n.capHolds[i+1:]...)
			return
		}
	}
}
