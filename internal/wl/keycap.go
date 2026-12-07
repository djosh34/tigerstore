package wl

import "slices"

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
// of the directories it makes, with what those hold on Go's heap. So a refusal clears once deletes and a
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

// keyCapFloor is what the key cap leaves below the tables' line
// (tablesLineOf): new keys stop there, and updates go on past it.
const keyCapFloor = 8 << 20

// keyCapOf is the most the store's tables may take with new keys on a
// node with budget and followers: the tables' line less keyCapFloor, or 0
// for no cap, as a node with no budget has.
func keyCapOf(budget int64, followers int) int64 {
	if budget <= 0 {
		return 0
	}
	return max(tablesLineOf(budget, followers)-keyCapFloor, 1)
}

// keyCap is the key cap the node admits against: the least of its own
// and every member's that announced a budget (member.budget). Every
// member applies the keys any member admits, so a member with a smaller
// budget than this node's held only its own admissions to its cap. A
// member that has not announced one yet holds none.
func (n *node) keyCap() int64 {
	f := n.lineFollowers()
	limit := keyCapOf(n.st.budget, f)
	for i := range n.members {
		if c := keyCapOf(n.members[i].budget, f); c > 0 && (limit == 0 || c < limit) {
			limit = c
		}
	}
	return limit
}

// tableBytes is what the store's tables hold resident, as the key cap
// counts them: the key table and the history up to their high-water
// marks, the hash index, the key arena as resident (slab.resident), and
// what the directories hold on Go's heap (tree.heapBytes). None of them
// gives memory back: freed key ids and history slots stay resident, and
// are only taken again before their table grows (#1038's review, the
// ruling on the shared count: counted by the entries in use, a node
// filled to the cap, emptied, compacted twice and then updated to the
// line held 3.75 MB past the quarter at 137 MiB, its slab's limit at the
// buffers' worst -3.56 MB).
//   - A delete pushes its key's live state to the history, and deletes
//     are never refused: the history counts at least the entries in use
//     and one more for each live key, so deleting every key at the cap
//     takes nothing past it.
//   - The arena moves down once a quarter of it is free (compactArena).
//
// So the tables' resident memory stays within the cap, but for the
// history of updates since the last compaction past the history's
// high-water mark (#998's ruling (a)): updates of keys the store has push
// history too and are never refused. That gap is #1034's.
func (st *store) tableBytes() int64 { return st.tablesAfter(0, 0, 0) }

// tablesAfter is tableBytes after newKeys new key entries, which take the
// freed ids first and grow the key table only past them, pushes history
// entries, which take the freed slots first and grow the history only
// past them, and creates more live keys, each with its delete's entry
// counted ahead. A write's growth is tablesAfter with the held writes'
// counts and its own, less tablesAfter with the held writes' alone: two
// writes in flight never count the same freed id or slot as theirs.
func (st *store) tablesAfter(newKeys, pushes, creates int64) int64 {
	const entry, hist = int64(unsafe.Sizeof(keyEnt{})), int64(unsafe.Sizeof(histEnt{}))
	keys := int64(st.nkeys) + max(newKeys-int64(len(st.keyFree)), 0)
	resident := max(int64(st.nhist)+max(pushes-int64(st.nfree), 0), int64(st.histHeld))
	reserved := int64(st.nhist-st.nfree) + pushes + st.liveKeys + creates
	return keys*entry + max(resident, reserved)*hist + int64(len(st.hash))*8 + int64(st.kmem.resident()) + st.tree.heapBytes()
}

// keyGrowth adds up what new keys add to the tables as tableBytes counts
// them.
type keyGrowth struct {
	st *store
	// held is what the writes admitted and not yet applied hold
	// (node.heldCap): the freed ids and slots they take, and the hash
	// index's doublings as their new keys and these together pass half of
	// it, which no applied count shows (#1036's review).
	held  capHold
	keys  keyList // the new keys counted, each once
	back  keyList // the keys deleted and not yet trimmed put back, each once
	dirs  keyList // the directories they make, each once
	extra int64   // the key arena's slots, and the history of keys put back
	// had are the live keys updated, each once, whose history the key
	// cap leaves out and the tables' line holds (tablesalarm.go, #1034).
	had idList
}

// keyListScan is the most keys a keyList holds before it takes a set:
// a Kubernetes write's few are found by a scan that allocates nothing.
const keyListScan = 16

// keyList is keys counted each once, in the order they came: up to
// keyListScan of them found by a scan, past it by a set. Scanned each, a
// Txn of many nested Txns of new keys, which --max-txn-ops' ceiling bounds
// only per nesting level, took 3.5 s for 57,600 keys (#968's re-check).
type keyList struct {
	list [][]byte
	set  map[string]struct{}
}

// add counts key once: it reports whether key was not counted before.
func (l *keyList) add(key []byte) bool {
	if l.has(key) {
		return false
	}
	l.list = append(l.list, key)
	if l.set != nil {
		l.set[string(key)] = struct{}{}
	} else if len(l.list) > keyListScan {
		l.set = make(map[string]struct{}, 2*len(l.list))
		for _, k := range l.list {
			l.set[string(k)] = struct{}{}
		}
	}
	return true
}

func (l *keyList) has(key []byte) bool {
	if l.set != nil {
		_, ok := l.set[string(key)]
		return ok
	}
	return hasKey(l.list, key)
}

// idList is key ids counted each once, as keyList.
type idList struct {
	list []uint32
	set  map[uint32]struct{}
}

func (l *idList) add(id uint32) bool {
	if l.set != nil {
		if _, ok := l.set[id]; ok {
			return false
		}
	} else if slices.Contains(l.list, id) {
		return false
	}
	l.list = append(l.list, id)
	if l.set != nil {
		l.set[id] = struct{}{}
	} else if len(l.list) > keyListScan {
		l.set = make(map[uint32]struct{}, 2*len(l.list))
		for _, x := range l.list {
			l.set[x] = struct{}{}
		}
	}
	return true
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
		if !g.back.add(key) {
			return
		}
		if !k.inTree {
			g.dirsOf(key)
		}
		return
	}
	if !g.keys.add(key) {
		return
	}
	g.slot(len(key))
	g.dirsOf(key)
}

// dirsOf counts the directories key's would make: those the tree lacks.
func (g *keyGrowth) dirsOf(key []byte) {
	for d := keyDir(key); len(d) > 0; d = dirOf(d[:len(d)-1]) {
		if _, ok := g.st.tree.lookup(d); ok || !g.dirs.add(d) {
			break
		}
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

// counts is what the keys counted hold: new keys, history pushes (a key
// put back pushes its tombstone) and creates (new keys and keys put back
// are live again).
func (g *keyGrowth) counts() capHold {
	n, back := int64(len(g.keys.list)), int64(len(g.back.list))
	return capHold{keys: n, pushes: back, creates: n + back, dirs: int64(len(g.dirs.list))}
}

// bytesOf is the growth of counts c and the arena's slots extra, on top
// of the held writes': the tables past their free lists (tablesAfter), the
// slots of the keys and their directories, counted whole even where a
// freed one of their size is taken again (the arena is counted as
// resident, and the count only runs ahead of it then), the directories'
// heap, and the hash index's doublings the new keys cause on top of those
// held. It also returns what of it the tables' counts do not price
// (capHold.extra): the slots, the directories' heap and the doublings.
func (g *keyGrowth) bytesOf(c capHold, extra int64) (grow, other int64) {
	st, h := g.st, g.held
	tables := st.tablesAfter(h.keys+c.keys, h.pushes+c.pushes, h.creates+c.creates) -
		st.tablesAfter(h.keys, h.pushes, h.creates)
	other = extra + st.tree.dirGrowth(h.dirs, c.dirs) + g.hashDoublings(c.keys)
	return tables + other, other
}

// hashDoublings is what the hash index's doublings for keys new keys more
// take, on top of those the held writes' new keys counted, each at its
// peak with the index before it still mapped.
func (g *keyGrowth) hashDoublings(keys int64) (grow int64) {
	if keys == 0 {
		return 0
	}
	st, h := g.st, g.held
	used := int64(st.nkeys) - int64(len(st.keyFree)) + h.keys
	size := int64(len(st.hash))
	for 2*used > size {
		size *= 2 // a doubling a held write counted
	}
	for ; 2*(used+keys) > size; size *= 2 {
		grow += 2 * size * 8
	}
	return grow
}

// putGrowth is what a put or a Txn of kind would hold, on top of held:
// its growth of the tables and its counts. A Txn holds the most of each
// count either branch takes, with a nested Txn's either branch, and the
// growth of those counts with the larger branch's slots: as much as its
// costlier branch, and a branch that takes freed ids or slots at no
// bytes still holds them. Holding the costlier branch's counts alone, a
// Txn that put a deleted key back in the free history held nothing, and
// a put after it took the same slots (#1036's Astra review).
func (st *store) putGrowth(kind uint8, msg []byte, held capHold) capHold {
	switch kind {
	case kPut:
		var r putReq
		if parsePut(msg, &r) != nil {
			return capHold{}
		}
		g := keyGrowth{st: st, held: held}
		g.add(r.key)
		h := g.counts()
		h.bytes, h.extra = g.bytesOf(h, g.extra)
		h.updates = int64(len(g.had.list))
		return h
	case kTxn:
		var most capHold
		var extra int64
		for branch := 2; branch <= 3; branch++ {
			g := keyGrowth{st: st, held: held}
			txnPutKeys(msg, branch, &g)
			c := g.counts()
			most.keys, most.pushes, most.creates = max(most.keys, c.keys), max(most.pushes, c.pushes), max(most.creates, c.creates)
			most.dirs = max(most.dirs, c.dirs)
			most.updates = max(most.updates, int64(len(g.had.list)))
			extra = max(extra, g.extra)
		}
		g := keyGrowth{st: st, held: held}
		most.bytes, most.extra = g.bytesOf(most, extra)
		return most
	}
	return capHold{}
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
	seq uint64
	// bytes is the growth held; keys, pushes and creates what it takes
	// of the tables' counts (tablesAfter): new keys, history pushes and
	// live keys more; dirs the directories it makes (tree.dirGrowth).
	bytes, keys, pushes, creates, dirs int64
	// extra is what of bytes the tables' counts do not price: slots, the
	// directories' heap and the hash index's doublings. Admission prices
	// the held counts against the tables as they are (node.tablesWith),
	// and adds the held extra (#1038's Astra review).
	extra int64
	// updates are a request's updates of live keys, which the key cap
	// leaves out: tablesFull counts their history past the free slots and
	// holds them as pushes (#1034). Always 0 in a hold.
	updates int64
}

// heldCap is what the writes admitted and not yet applied hold.
func (n *node) heldCap() capHold {
	return capHold{bytes: n.capHeld, keys: n.capKeys, pushes: n.capPushes, creates: n.capCreates, dirs: n.capDirs, extra: n.capExtra}
}

// add adds o's growth and counts to h's.
func (h *capHold) add(o capHold, sign int64) {
	h.bytes += sign * o.bytes
	h.keys += sign * o.keys
	h.pushes += sign * o.pushes
	h.creates += sign * o.creates
	h.dirs += sign * o.dirs
	h.extra += sign * o.extra
}

// setHeld makes n's held growth and counts h's.
func (n *node) setHeld(h capHold) {
	n.capHeld, n.capKeys, n.capPushes, n.capCreates, n.capDirs, n.capExtra = h.bytes, h.keys, h.pushes, h.creates, h.dirs, h.extra
}

// keyCapRefuses reports whether a put or a Txn of kind would grow the
// store's tables past the key cap, with the growth held for the writes
// admitted before it. If not, it returns the request's growth and new
// keys, which holdCap holds once the write is in the batch.
func (n *node) keyCapRefuses(kind uint8, msg []byte) (capHold, bool) {
	limit := n.keyCap()
	if limit == 0 || (kind != kPut && kind != kTxn) {
		return capHold{}, false
	}
	h := n.st.putGrowth(kind, msg, n.heldCap())
	if h.bytes == 0 {
		return h, false
	}
	return h, n.tablesWith(h) > limit
}

// tablesWith is what the store's tables would take with the writes held
// and h applied: their counts priced against the tables as they are, not
// as each write was admitted, and their extra. A move of the history after
// an admission leaves no slot free, and the held writes' pushes, which
// took freed slots at no bytes, then grow the tables: priced at their
// bytes before, a member admitted past them and applied 1,792 bytes past
// its own line (#1038's Astra review).
func (n *node) tablesWith(h capHold) int64 {
	held := n.heldCap()
	return n.st.tablesAfter(held.keys+h.keys, held.pushes+h.pushes, held.creates+h.creates) + held.extra + h.extra
}

// refuseKeyCap answers a write the key cap refuses: the one place its
// refusal is made. It is etcd's NOSPACE error, and raises no alarm, so
// that updates of the keys the store has go on (#998).
func (n *node) refuseKeyCap(c *client, s *stream) {
	n.reject(c, s, requestErr(codeResourceExhausted, msgNoSpace))
}

// holdCap holds h's growth and counts for the write just added to the
// open batch.
func (n *node) holdCap(h capHold) {
	n.capBatch.add(h, 1)
	held := n.heldCap()
	held.add(h, 1)
	n.setHeld(held)
}

// proposeCap moves the open batch's holds to batch seq, proposed.
func (n *node) proposeCap(seq uint64) {
	if n.capBatch == (capHold{}) {
		return
	}
	n.capBatch.seq = seq
	n.capHolds = append(n.capHolds, n.capBatch)
	n.capBatch = capHold{}
}

// appliedCap lets go of the holds for this node's batch seq, which
// applied, and for its batches before: one from this node that has not
// applied by then never does.
func (n *node) appliedCap(seq uint64) {
	held := n.heldCap()
	k := 0
	for ; k < len(n.capHolds) && n.capHolds[k].seq <= seq; k++ {
		held.add(n.capHolds[k], -1)
	}
	if k > 0 {
		n.setHeld(held)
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
			held := n.heldCap()
			held.add(h, -1)
			n.setHeld(held)
			n.capHolds = append(n.capHolds[:i], n.capHolds[i+1:]...)
			return
		}
	}
}
