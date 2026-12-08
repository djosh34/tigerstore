package wl

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"unsafe"
)

// A reply built at once is bounded by maxMsg (#721's second ruling): a
// Txn's, and a DeleteRange's with prev_kv. Their records' sizes are known
// from their keys' states, so the reply is sized before any value is
// read. One past maxMsg is refused with ResourceExhausted, as grpc-go
// refuses a message past its server's limit, and its writes still apply,
// as in etcd, where the refusal comes after the apply. Kubernetes' Txns
// range over one key, far below it.

// replyRoom is what the records of a reply built at once may take: maxMsg
// less room for the reply's other fields, its header and each
// operation's (a Txn has at most etcd's --max-txn-ops of them, 128 by
// default, a few dozen bytes each).
const replyRoom = maxMsg - 64<<10

// replyTooLarge refuses the reply of stream s, past maxMsg by its
// records' size alone.
func (n *node) replyTooLarge(c *client, s *stream, size int) {
	n.replyError(c, s.id, codeResourceExhausted, fmt.Sprintf("grpc: trying to send message larger than max (%d vs. %d)", size, maxMsg))
}

// recSize is the size of the record field of key id in state s as range
// r returns it: without its value if r is keys only, and then without its
// lease too unless r sorts by value (keysOnly).
func (n *node) recSize(r *rangeReq, id uint32, s *ckptState) int {
	klen := int(n.st.keys[id].klen)
	if r.keysOnly {
		lease := int64(0)
		if r.sortTarget == sortByValue {
			lease = s.lease
		}
		return sizeBytesField(2, kvSize(klen, 0, s.create, s.mod, s.ver, lease))
	}
	return sizeBytesField(2, kvSize(klen, int(s.vlen), s.create, s.mod, s.ver, s.lease))
}

// txnRange reads the records of Txn t's range r into t.kvs, once their
// sizes say t's reply takes them, and returns the range's count and
// whether its limit left some out. Its caller makes the records keys only
// for a range of keys only (keysOnly). Only the node that answers reads
// them, none once t's reply is refused.
//
// A range of keys picks its records from their states before any value
// is read, filtered, sorted and cut to its limit as rangeKVs does (etcd's
// executeRange), and reads only theirs (#731's ruling, B5): read first,
// a sort by mod revision with a limit of one loaded every candidate's
// value. One sorted by value reads its candidates, as a Range does, while
// they are one piece (oneShot), and is sized by the records it returns
// (B8); past one piece it is refused as a Range is. Kubernetes' Txns
// range over one key, which is read as before.
func (n *node) txnRange(t *txnRun, r *rangeReq) (count int64, more bool, err error) {
	// With no reply to build, or one already too large, it reads nothing:
	// a later range then neither scans nor sorts for a reply that is
	// refused, and the refusal keeps the first cause's message (#1135).
	if !t.reply || t.big {
		return 0, false, nil
	}
	st := n.st
	k0 := len(t.kvs)
	rev := max(r.rev, 0)
	if len(r.end) == 0 {
		size := 0
		if !r.countOnly {
			if id, ok := st.find(r.key); ok {
				if s, ok := st.stateAt(id, rev); ok && r.passes(&s) {
					size = n.recSize(r, id, &s)
				}
			}
		}
		if !t.sized(size) {
			return 0, false, nil
		}
		t.kvs, count, more, err = n.rangeKVs(r, t.kvs, 0)
		return count, more, err
	}
	end := r.end
	if len(end) == 1 && end[0] == 0 {
		end = nil
	}
	if r.sortTarget == sortByValue && !r.countOnly {
		// Its candidates' records, as rangeKVs reads them all to sort,
		// past one piece as serveRange finds them: past it before the
		// next key.
		cand, past, read, taken, toLoad := int64(0), false, r.readLimit(), int64(0), int64(0)
		// What its sort holds, with the slots of the Txn's earlier ops and
		// the candidates it loads (loaded), within the room: counted first,
		// past it the range is refused before it loads a record, and
		// loaded is allocated once. Grown by append, loaded was counted
		// nowhere, past the room (#999's review).
		scratch, room := n.shapeScratch(r)
		crowded := false
		st.tree.scan(r.key, end, func(id uint32) bool {
			// As rangeKVs reads them: past one piece before any next key,
			// a deleted one too, it is refused.
			if cand > n.oneShot() {
				past = true
				return false
			}
			s, ok := st.stateAt(id, rev)
			if !ok {
				return true
			}
			if taken >= read {
				return false // past what it reads to sort (readLimit)
			}
			taken++
			cand += int64(kvSize(int(st.keys[id].klen), int(s.vlen), s.create, s.mod, s.ver, s.lease))
			if k := &st.keys[id]; k.rec == 0 && (rev == 0 || k.mod <= rev) {
				toLoad++
			}
			if scratch > 0 && int64(k0)*slotSize+taken*scratch+toLoad*selKeySize > room {
				crowded = true
				return false
			}
			return true
		})
		if past {
			t.big, t.byValue = true, true
			return 0, false, nil
		}
		if crowded {
			t.big, t.sortRoom = true, r
			return 0, false, nil
		}
		loaded := n.selKeys[:0] // the candidates whose records it loads
		// The scratch is loaded's alone until it ends, so an array it
		// outgrows goes, not held beside the new one (#980's review).
		n.selKeys = nil
		if int64(cap(loaded)) < toLoad {
			loaded = make([]sortedKey, 0, toLoad)
		}
		defer func() {
			clear(loaded)
			n.selKeys = loaded[:0]
			// Kept between Txns only while no sorted Range is planned:
			// outside the room the sorts share, it would sit beside
			// theirs (#1021's re-check).
			if cap(loaded) > selKeep || n.sortBytes > 0 {
				n.selKeys = nil
			}
		}()
		if toLoad > 0 {
			taken = 0
			st.tree.scan(r.key, end, func(id uint32) bool {
				if taken >= read {
					return false
				}
				if _, ok := st.stateAt(id, rev); !ok {
					return true
				}
				taken++
				if k := &st.keys[id]; k.rec == 0 && (rev == 0 || k.mod <= rev) {
					loaded = append(loaded, sortedKey{id: id})
				}
				return true
			})
		}
		n.txnLoaded = int64(cap(loaded)) * selKeySize
		t.kvs, count, more, err = n.rangeKVs(r, t.kvs, 0)
		n.txnLoaded = 0
		if errors.Is(err, errSortRoom) {
			t.big, t.sortRoom = true, r
			return 0, false, nil
		} else if err != nil {
			return 0, false, err
		}
		size := 0
		for i, kv := range t.kvs[k0:] {
			if r.keysOnly {
				// Copied without the value, the record loaded may go.
				kv = keysOnly(kv, r)
				t.kvs[k0+i] = kv
			}
			size += sizeBytesField(2, len(kv))
		}
		if !t.sized(size) {
			clear(t.kvs[k0:])
			t.kvs = t.kvs[:k0]
			count, more = 0, false
		}
		// The candidates it loaded and does not return go again: a Txn of
		// many such ranges holds one piece of candidates at a time, and
		// its reply's records (the re-check of 7ab6166c, area B).
		kept := make(map[*byte]bool, len(t.kvs)-k0)
		for _, kv := range t.kvs[k0:] {
			kept[unsafe.SliceData(kv)] = true
		}
		for _, k := range loaded {
			key := &st.keys[k.id]
			if key.rec != 0 && !kept[unsafe.SliceData(st.slab.bytes(key.rec, int(key.rlen)))] {
				st.slab.free(key.rec, int(key.rlen))
				key.rec, key.rlen = 0, 0
			}
		}
		return count, more, nil
	}
	limit := int64(math.MaxInt64)
	if r.limit > 0 {
		limit = r.limit
	}
	sorts := r.sortsOther()
	read := r.readLimit()
	// scan hands keep each candidate the range returns or sorts, in key
	// order, as rangeKVs reads them, until keep returns false, and counts
	// the keys it covers and those that matched up to there.
	scan := func(keep func(id uint32, s *ckptState) bool) (count, matched int64) {
		var taken int64
		st.tree.scan(r.key, end, func(id uint32) bool {
			if f := n.testTxnScanned; f != nil {
				f()
			}
			s, ok := st.stateAt(id, rev)
			if !ok {
				return true
			}
			count++
			if taken >= read {
				return true // past what the range reads, it only counts
			}
			taken++
			if r.countOnly || !r.passes(&s) {
				return true
			}
			if matched++; !sorts && matched > limit {
				return true // past its limit, it only counts
			}
			return keep(id, &s)
		})
		return count, matched
	}
	var matched int64
	if !sorts {
		// In key order already: sized and counted first, then read, with
		// no selection held. The read stops at the last record it
		// returns, and counting only, it returns none (#980's re-check).
		size := 0
		count, matched = scan(func(id uint32, s *ckptState) bool {
			size += n.recSize(r, id, s)
			return true
		})
		if !t.sized(size) {
			return 0, false, nil
		}
		// matched is 0 counting only: the check says so outright.
		if want := min(matched, limit); want > 0 && !r.countOnly {
			got := int64(0)
			scan(func(id uint32, _ *ckptState) bool {
				var rec []byte
				if r.keysOnly {
					rec = st.keyAt(id, rev)
				} else if rec, err = st.at(id, rev); err != nil {
					return false
				}
				if rec != nil {
					t.kvs = append(t.kvs, rec)
				}
				got++
				return got < want
			})
		}
		if err != nil {
			return 0, false, err
		}
		return count, r.limit > 0 && matched > r.limit, nil
	}
	// A sort holds a sortedKey for each of its candidates at once. They
	// are counted first, and held only within what the planned sorted
	// Ranges leave of selRoom (sortRoom, #981), allocated once at their
	// number, so append never grows past it (#967, #980's review).
	var held int64
	scan(func(uint32, *ckptState) bool {
		held++
		return true
	})
	// What the sorted Ranges sent in pieces hold counts too (#981).
	room, limited := n.sortRoom()
	if limited && held*selKeySize > room {
		t.big, t.selFull, t.selRoom = true, true, room
		return 0, false, nil
	}
	keys := n.selKeys[:0]
	if int64(cap(keys)) < held || limited && int64(cap(keys))*selKeySize > room {
		// The scratch it outgrows, or one past the room left, goes
		// first, not held beside the new one (#980's review, #1021's
		// re-check).
		n.selKeys = nil
		keys = make([]sortedKey, 0, held)
	}
	defer func() {
		clear(keys)
		n.selKeys = keys[:0]
		// Kept between Txns only while no sorted Range is planned
		// (#1021's re-check).
		if cap(keys) > selKeep || n.sortBytes > 0 {
			n.selKeys = nil
		}
	}()
	count, matched = scan(func(id uint32, s *ckptState) bool {
		v := int64(0)
		switch r.sortTarget {
		case sortByVersion:
			v = s.ver
		case sortByCreate:
			v = s.create
		case sortByMod:
			v = s.mod
		}
		keys = append(keys, sortedKey{id: id, v: v})
		return true
	})
	// As shapeKVs sorts the records, so ties come out the same.
	var x sort.Interface = sortedKeys{keys, st, r.sortTarget}
	if r.order() == sortDescend {
		x = sort.Reverse(x)
	}
	sort.Sort(x)
	keys = keys[:min(int64(len(keys)), limit)]
	size := 0
	for _, k := range keys {
		s, _ := st.stateAt(k.id, rev)
		size += n.recSize(r, k.id, &s)
	}
	if !t.sized(size) {
		return 0, false, nil
	}
	for _, k := range keys {
		var rec []byte
		if r.keysOnly {
			rec = st.keyAt(k.id, rev)
		} else if rec, err = st.at(k.id, rev); err != nil {
			return 0, false, err
		}
		if rec != nil {
			t.kvs = append(t.kvs, rec)
		}
	}
	return count, r.limit > 0 && matched > r.limit, nil
}

// selKeep is the most keys txnRange's scratch keeps between Txns.
const selKeep = 4096

// selKeySize is what a sorted range holds for each candidate it sorts:
// one sortedKey.
const selKeySize = int64(unsafe.Sizeof(sortedKey{}))

// selRoom is the most a range sorted otherwise than by value holds for
// its candidates at once, a Txn's (#967) or a Range's sent in pieces
// (#970): the client pool and its reserve, a client's whole budget, as for
// a Range's sort (#908). Past what the planned sorted Ranges leave of
// it (sortRoom, #981), the range is refused, a Txn's writes applied. It
// counts the keys' slots, selKeySize each: the allocator rounds each
// array up a little past it (#980's re-check). A node of a test that
// sets no sizes holds any, as 0 says.
func (n *node) selRoom() int64 {
	if n.sizes.clientPool == 0 {
		return 0
	}
	return n.sizes.clientPool + n.sizes.reserve()
}

// sortHeld counts the candidates the sort of range r, up to end, holds
// at revision rev, from their states alone: the keys it reads whose
// states pass its filters. It reports full, and stops counting, once
// they pass room, if limited.
func (n *node) sortHeld(r *rangeReq, end []byte, rev, room int64, limited bool) (held int64, full bool) {
	st := n.st
	var taken int64
	read := r.readLimit()
	st.tree.scan(r.key, end, func(id uint32) bool {
		ks, ok := st.stateAt(id, rev)
		if !ok {
			return true
		}
		if taken >= read {
			return false
		}
		taken++
		if r.passes(&ks) {
			held++
			full = limited && held*selKeySize > room
		}
		return !full
	})
	return held, full
}

// refuseSortFull refuses the reply of stream s, whose range sorted
// otherwise than by value has more candidates than room holds: the room
// it was counted against, the whole of selRoom on arrival (serveRange),
// what the sorted Ranges sent in pieces leave of it when planned or
// applied (sortRoom; #1021's review).
func (n *node) refuseSortFull(c *client, s *stream, room int64) {
	room = max(room, 0)
	// The whole room, on arrival, owes nothing to the other sorts.
	others := " and the sorted ranges it sends now"
	if room == n.selRoom() {
		others = ""
	}
	n.replyError(c, s.id, codeResourceExhausted, fmt.Sprintf("etcdserver: a range sorted other than by value is refused past %d keys at this node's memory budget%s: its sort holds %d bytes a key at once, within %d bytes", room/selKeySize, others, selKeySize, room))
}

// delRecsSize is the size of the record fields a DeleteRange with
// prev_kv returns: its live keys' records before it, from their states.
func (n *node) delRecsSize(r *delReq) int {
	st := n.st
	size := func(id uint32) int {
		s, ok := st.stateAt(id, 0)
		if !ok {
			return 0
		}
		return sizeBytesField(3, kvSize(int(st.keys[id].klen), int(s.vlen), s.create, s.mod, s.ver, s.lease))
	}
	if len(r.end) == 0 {
		if id, ok := st.find(r.key); ok {
			return size(id)
		}
		return 0
	}
	end := r.end
	if len(end) == 1 && end[0] == 0 {
		end = nil
	}
	total := 0
	st.tree.scan(r.key, end, func(id uint32) bool {
		total += size(id)
		return true
	})
	return total
}

// putPrevSize is the size of the record field a Put with prev_kv returns.
func (n *node) putPrevSize(key []byte) int {
	st := n.st
	id, ok := st.find(key)
	if !ok {
		return 0
	}
	s, ok := st.stateAt(id, 0)
	if !ok {
		return 0
	}
	return sizeBytesField(2, kvSize(int(st.keys[id].klen), int(s.vlen), s.create, s.mod, s.ver, s.lease))
}
