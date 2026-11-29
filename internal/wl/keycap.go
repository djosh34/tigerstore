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
// The holds bound only this node's own admissions: it sees nothing other
// members admitted and it has not applied, so floods through several
// members at once, or through a follower that lags in applying, can pass
// the cap by what the others admit within the writes in flight (#1036's
// ruling, documented; #1037 is the leader-held cap that closes it).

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
	st *store
	// held is the new keys of the writes admitted and not yet applied
	// (node.capKeys): the hash index doubles as they and these together
	// pass half of it, which no applied count shows (#1036's review).
	held  int64
	keys  [][]byte // the new keys counted, each once
	back  [][]byte // the keys deleted and not yet trimmed put back, each once
	dirs  [][]byte // the directories they make, each once
	extra int64    // the key arena's slots, and the history of keys put back
	// hist is the history the updates of keys the store has live push,
	// as tableBytes counts it: the key cap never refuses it, the tables'
	// line does (tablesalarm.go, #1034).
	hist int64
	had  []uint32 // the live keys updated, each once
}

// add counts key, a key of a put.
//   - A key the store has live is an update, which adds nothing.
//   - A key deleted and not yet trimmed away is put back as etcd creates
//     it: its tombstone goes to the history, it is live again and counts
//     its delete's history entry ahead, and if a trim took it out of the
//     tree, it makes its directories again (#1036's review: counted as
//     an update, it grew 368 B unseen, 256 B of them directories).
//   - A new key adds its entry, its slot and its directories'.
func (g *keyGrowth) add(key []byte) {
	st := g.st
	if id, ok := st.find(key); ok {
		k := &st.keys[id]
		if k.create != 0 {
			g.update(id)
			return
		}
		if hasKey(g.back, key) {
			return
		}
		g.back = append(g.back, key)
		g.extra += 2 * int64(unsafe.Sizeof(histEnt{}))
		if !k.inTree {
			g.dirsOf(key)
		}
		return
	}
	if hasKey(g.keys, key) {
		return
	}
	g.keys = append(g.keys, key)
	g.slot(len(key))
	g.dirsOf(key)
}

// dirsOf counts the directories key's would make: those the tree lacks.
func (g *keyGrowth) dirsOf(key []byte) {
	for d := keyDir(key); len(d) > 0; d = dirOf(d[:len(d)-1]) {
		if _, ok := g.st.tree.lookup(d); ok || hasKey(g.dirs, d) {
			break
		}
		g.dirs = append(g.dirs, d)
		g.slot(len(d))
	}
}

func hasKey(keys [][]byte, key []byte) bool {
	for _, k := range keys {
		if string(k) == string(key) {
			return true
		}
	}
	return false
}

// slot counts a slot of n bytes in the key arena.
func (g *keyGrowth) slot(n int) {
	_, size := classOf(n)
	g.extra += int64(size)
}

// bytes is the growth of the keys counted: their slots, a key entry and
// the history entry its delete pushes for each new key, the history of
// the keys put back, and the hash index's doublings their new keys cause
// on top of those held, each at its peak with the index before it still
// mapped. A slot is counted whole even where a freed one of its size is
// taken again: the count only runs ahead of the arena then.
func (g *keyGrowth) bytes() int64 {
	st := g.st
	n := int64(len(g.keys))
	grow := g.extra + n*int64(unsafe.Sizeof(keyEnt{})+unsafe.Sizeof(histEnt{}))
	if n == 0 {
		return grow
	}
	used := int64(st.nkeys) - int64(len(st.keyFree)) + g.held
	size := int64(len(st.hash))
	for 2*used > size {
		size *= 2 // a doubling a held write counted
	}
	for ; 2*(used+n) > size; size *= 2 {
		grow += 2 * size * 8
	}
	return grow
}

// putGrowth is what a put or a Txn of kind would grow the tables by, with
// held new keys admitted and not yet applied, and its new keys: a Txn's
// branch that grows them more, with a nested Txn's either branch.
func (st *store) putGrowth(kind uint8, msg []byte, held int64) (int64, int64) {
	grow, keys, _ := st.growth(kind, msg, held)
	return grow, keys
}

// growth is putGrowth's, with hist, the history of the request's updates
// of live keys (keyGrowth.hist), which the key cap does not hold to: of
// a Txn, its branch that pushes more.
func (st *store) growth(kind uint8, msg []byte, held int64) (grow, keys, hist int64) {
	switch kind {
	case kPut:
		var r putReq
		if parsePut(msg, &r) != nil {
			return 0, 0, 0
		}
		g := keyGrowth{st: st, held: held}
		g.add(r.key)
		return g.bytes(), int64(len(g.keys)), g.hist
	case kTxn:
		for branch := 2; branch <= 3; branch++ {
			g := keyGrowth{st: st, held: held}
			txnPutKeys(msg, branch, &g)
			if b := g.bytes(); b > grow {
				grow, keys = b, int64(len(g.keys))
			}
			hist = max(hist, g.hist)
		}
		return grow, keys, hist
	}
	return 0, 0, 0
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
	seq         uint64
	bytes, keys int64
}

// keyCapRefuses reports whether a put or a Txn of kind would grow the
// store's tables past the key cap, with the growth held for the writes
// admitted before it. If not, it returns the request's growth and new
// keys, which holdCap holds once the write is in the batch.
func (n *node) keyCapRefuses(kind uint8, msg []byte) (capHold, bool) {
	h, _, refuse := n.capRefuses(kind, msg)
	return h, refuse
}

// capRefuses is keyCapRefuses's, with hist, the history the request's
// updates of live keys push, which the key cap does not refuse:
// tablesFull holds it to the tables' line, and holdCap holds it with the
// request's growth (#1034).
func (n *node) capRefuses(kind uint8, msg []byte) (h capHold, hist int64, refuse bool) {
	limit := n.keyCap()
	if limit == 0 || (kind != kPut && kind != kTxn) {
		return capHold{}, 0, false
	}
	grow, keys, hist := n.st.growth(kind, msg, n.capKeys)
	if grow == 0 {
		return capHold{}, hist, false
	}
	return capHold{bytes: grow, keys: keys}, hist, n.st.tableBytes()+n.capHeld+grow > limit
}

// refuseKeyCap answers a write the key cap refuses: the one place its
// refusal is made. It is etcd's NOSPACE error, and raises no alarm, so
// that updates of the keys the store has go on (#998).
func (n *node) refuseKeyCap(c *client, s *stream) {
	n.reject(c, s, requestErr(codeResourceExhausted, msgNoSpace))
}

// holdCap holds h's growth and new keys for the write just added to the
// open batch.
func (n *node) holdCap(h capHold) {
	n.capBatch.bytes += h.bytes
	n.capBatch.keys += h.keys
	n.capHeld += h.bytes
	n.capKeys += h.keys
}

// proposeCap moves the open batch's held growth to batch seq, proposed.
func (n *node) proposeCap(seq uint64) {
	if n.capBatch.bytes == 0 && n.capBatch.keys == 0 {
		return
	}
	n.capBatch.seq = seq
	n.capHolds = append(n.capHolds, n.capBatch)
	n.capBatch = capHold{}
}

// appliedCap lets go of the growth held for this node's batch seq, which
// applied, and for its batches before: one from this node that has not
// applied by then never does.
func (n *node) appliedCap(seq uint64) {
	k := 0
	for ; k < len(n.capHolds) && n.capHolds[k].seq <= seq; k++ {
		n.capHeld -= n.capHolds[k].bytes
		n.capKeys -= n.capHolds[k].keys
	}
	if k > 0 {
		n.capHolds = append(n.capHolds[:0], n.capHolds[k:]...)
	}
}

// failedCap lets go of the growth held for this node's batch seq, which
// never applies: Raft rejected it, or the leader refused it. A batch
// that timed out keeps its hold: after a leader change it may still
// apply (#1036's review), and appliedCap lets go of it once a later
// batch of this node's applies.
func (n *node) failedCap(seq uint64) {
	for i, h := range n.capHolds {
		if h.seq == seq {
			n.capHeld -= h.bytes
			n.capKeys -= h.keys
			n.capHolds = append(n.capHolds[:i], n.capHolds[i+1:]...)
			return
		}
	}
}
