package wl

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"unsafe"

	"go.etcd.io/raft/v3"

	"github.com/djosh34/tigerstore/internal/planted"
)

func (n *node) queueRead(h handle, kind uint8, msg []byte) {
	off := len(n.readBuf)
	n.readBuf = append(n.readBuf, msg...)
	n.reads = append(n.reads, pendingRead{h: h, kind: kind, off: off, len: len(msg)})
}

// askReads sends one ReadIndex for the reads that came in this turn.
func (n *node) askReads(now int64) {
	if len(n.reads) == 0 {
		return
	}
	n.readSeq++
	var b *readBatch
	if k := len(n.freeBatches); k > 0 {
		b = n.freeBatches[k-1]
		n.freeBatches = n.freeBatches[:k-1]
	} else {
		b = &readBatch{}
	}
	b.seq, b.known, b.reask, b.asked, b.started = n.readSeq, false, false, now, now
	b.reads, n.reads = n.reads, b.reads[:0]
	b.buf, n.readBuf = n.readBuf, b.buf[:0]
	n.readBatches = append(n.readBatches, b)
	n.stats.readIndex++
	n.askReadIndex(b)
}

// readState records the index of a ReadIndex.
func (n *node) readState(ctx []byte, index uint64) {
	if len(ctx) != 8 {
		return
	}
	seq := binary.BigEndian.Uint64(ctx)
	if n.selfRemovalRead(seq, index) || n.leadConfirmed(seq) {
		return
	}
	for _, b := range n.readBatches {
		if b.seq != seq {
			continue
		}
		b.index, b.known = index, true
	}
}

// readIndexUnsafe reports whether Raft would answer a ReadIndex asked
// now, the node's own or a peer's, with an index short of what the node
// committed and answered. That is so, by Raft's own state and not the
// loop's view of it, which a turn's steps outrun, while the node leads a
// cluster of one voter, whose ReadIndex Raft answers at once with the
// commit it knows (raft's IsSingleton), and that commit is not of its own
// term: after a restart it is the commit the hard state kept, and the
// entries after it, which the node committed, applied and answered before
// it crashed, are known committed again only with its term's first entry.
// A read served at that index missed a write already answered
// (TestOneVoterMembership, seed 4 under -race). A leader of more voters
// answers no ReadIndex before its term's first entry commits anyway.
func (n *node) readIndexUnsafe() bool {
	if n.voters() != 1 {
		return false
	}
	st := n.rn.BasicStatus()
	if st.RaftState != raft.StateLeader {
		return false
	}
	t, err := n.storage.Term(st.GetCommit())
	return err != nil || t != st.GetTerm()
}

// askReadIndex asks Raft for batch b's read index, or, while its answer
// could be short (readIndexUnsafe), holds the ask until it no longer
// could (askHeld).
func (n *node) askReadIndex(b *readBatch) {
	if n.readIndexUnsafe() {
		b.reask = true
		return
	}
	var ctx [8]byte
	binary.BigEndian.PutUint64(ctx[:], b.seq)
	n.rn.ReadIndex(ctx[:])
}

// askHeld asks for the batches askReadIndex held, once Raft's answer can
// no longer be short.
func (n *node) askHeld() {
	if n.readIndexUnsafe() {
		return
	}
	for _, b := range n.readBatches {
		if b.reask {
			b.reask = false
			n.askReadIndex(b)
		}
	}
}

// termApplied reports whether the node leads and applied its own first
// entry of its current term (confHold.leadFirst, leadTerm). Until then
// the entries a lone voter committed before a restart, past the commit its
// hard state kept, may still revoke a lease it applied, or grant one again
// under the same ID (expireLeases).
func (n *node) termApplied() bool {
	h := &n.confHold
	return n.leading() && h.leadFirst != 0 && h.leadFirst <= n.applied && h.leadTerm == n.rn.BasicStatus().GetTerm()
}

// serveReads answers the batches whose index is applied, and asks for
// those whose ask was held (askHeld).
func (n *node) serveReads() {
	n.askHeld()
	k := 0
	for i, b := range n.readBatches {
		// Planted B01b: served once its read index is known, before the
		// node applied it.
		if b.known && (b.index <= n.applied || planted.On("B01b")) {
			for _, r := range b.reads {
				if r.done != nil {
					r.done()
					continue
				}
				c, s := n.clientOf(r.h)
				if c == nil {
					continue
				}
				msg := b.buf[r.off : r.off+r.len]
				// Auth is checked again with the store as applied up to the
				// read's index, as etcd checks a read after its barrier: a
				// permission revoked or auth enabled since the read came in
				// holds for it.
				if n.auth.enabled && !n.authAllows(c, s, msg) {
					continue
				}
				switch r.kind {
				case kMemberList:
					n.replyMembers(c, s)
					continue
				case kDowngrade:
					// A CANCEL past the limit (downgradeRequest).
					n.replyDowngrade(c, s, n.clusterVersion())
					continue
				case kLeaseTTL:
					if err := n.leaseTimeToLive(c, s, msg); err != nil {
						n.replyError(c, s.id, codeInvalidArgument, "bad request")
					}
					continue
				case kTxn:
					// A read-only Txn past the request limit (request).
					if err := n.applyTxn(msg, 0, c, s); err != nil {
						n.reject(c, s, err)
					}
					continue
				}
				var req rangeReq
				if err := parseRange(msg, &req); err != nil {
					n.replyError(c, s.id, codeInvalidArgument, "bad request")
					continue
				}
				n.serveRange(c, s, &req, msg)
			}
			n.freeBatches = append(n.freeBatches, b)
			continue
		}
		n.readBatches[k] = n.readBatches[i]
		k++
	}
	n.readBatches = n.readBatches[:k]
}

// retryReads asks again for batches that waited too long, as after a
// leader change that dropped their ReadIndex, and tells the clients of a
// batch that waited past requestTimeout that their read timed out, as
// etcd's linearizable reads time out. Without a quorum no ReadIndex is
// answered, and the reads, which clients often give up on, would be kept
// for as long (#689's review).
func (n *node) retryReads(now int64) {
	n.retrySelfRemovalRead()
	k := 0
	for _, b := range n.readBatches {
		if now-b.started < int64(requestTimeout/tickEvery) {
			n.readBatches[k] = b
			k++
			continue
		}
		for _, r := range b.reads {
			// A read of the node's own (healthRead) times out on its own.
			if r.done == nil {
				n.replyErrorH(r.h, codeUnavailable, msgTimeout)
			}
		}
		n.freeBatches = append(n.freeBatches, b)
	}
	clear(n.readBatches[k:])
	n.readBatches = n.readBatches[:k]
	for _, b := range n.readBatches {
		if !b.known && !b.reask && now-b.asked > 5 {
			n.readSeq++
			b.seq, b.asked = n.readSeq, now
			n.askReadIndex(b)
		}
	}
}

// serveRange answers a Range or RangeStream, msg, from the store as it
// is. One that needs values the loop would wait on the disk for waits for
// them to be read off the loop, and is served again then (fetch.go).
func (n *node) serveRange(c *client, s *stream, r *rangeReq, msg []byte) {
	st := n.st
	if r.rev > 0 && r.rev < st.compactRev {
		n.gs.rangesN++
		n.replyError(c, s.id, codeOutOfRange, msgCompacted)
		return
	}
	if r.rev > st.rev {
		n.gs.rangesN++
		n.replyError(c, s.id, codeOutOfRange, msgFuture)
		return
	}
	if r.sortsOther() && r.sortTarget != sortByValue && len(r.end) > 0 && !r.countOnly {
		// A sort past the whole of selRoom on arrival is refused from
		// its keys' states, before any value is read (#980's review). It
		// is a range planBig refuses: its records pass oneShot at every
		// budget, so it always goes in pieces, where planBig refused it
		// only after reading (TestASortPastItsRoomGoesInPieces). One
		// within selRoom but past what the sorted Ranges being sent leave
		// of it (#981) is refused here too, when it goes in pieces, its
		// records past oneShot by their states (pastOneShot): planBig
		// refused it only once its values were read (#1136). One that
		// grows past the room while it waits behind its connection's
		// large reply is still refused by planBig, its values read.
		end := r.end
		if len(end) == 1 && end[0] == 0 {
			end = nil
		}
		rev := st.rev
		if r.rev > 0 {
			rev = r.rev
		}
		if room := n.selRoom(); room > 0 {
			held, full := n.sortHeld(r, end, rev, room, true)
			if left, _ := n.sortRoom(); !full && held*selKeySize > left && n.pastOneShot(r, end, rev) {
				room, full = left, true
			}
			if full {
				n.gs.rangesN++
				n.refuseSortFull(c, s, room)
				return
			}
		}
	}
	st.noWait = true
	a0 := len(st.away)
	kvs, count, more, err := n.rangeKVs(r, n.kvs[:0], n.oneShot())
	st.noWait = false
	if errors.Is(err, errSortRoom) && r.sortTarget == sortByValue {
		n.putKVs(kvs)
		n.gs.rangesN++
		n.refuseSortRoom(c, s, r)
		return
	}
	if errors.Is(err, errBig) || errors.Is(err, errSortRoom) {
		n.putKVs(kvs)
		n.startBig(c, s, msg)
		return
	}
	if errors.Is(err, errAway) {
		n.putKVs(kvs)
		n.awaitValues(mkHandle(c, s.id), msg, st.away[a0:])
		return
	}
	if err == nil && r.keysOnly {
		for i, kv := range kvs {
			kvs[i] = keysOnly(kv, r)
		}
	}
	body := sizeBytesField(1, n.hdrSize()) + sizeVarintField(4, uint64(count))
	if more {
		body += 2
	}
	for _, kv := range kvs {
		body += sizeBytesField(2, len(kv))
	}
	if s.kind == kRangeStream {
		// Its chunks' own fields: a few bytes each. The chunks are
		// counted as streamRange cuts them: under a low
		// --max-request-bytes they shrink to one key each, where ten
		// keys a chunk were assumed (#1084).
		chunks := 0
		n.streamChunks(r, kvs, count, more, func([][]byte, bool, bool, int64) { chunks++ })
		body += 32 * chunks
	}
	if err == nil && !n.msgRoom(c, int64(5+body)) {
		n.putKVs(kvs)
		if n.cannotFit(int64(5 + body)) {
			// It could never fit: it goes in pieces (reserve.go).
			n.startBig(c, s, msg)
			return
		}
		// The reserve has no room for it: it waits, unbuilt (reserve.go).
		n.waitRoom(c, s, msg, body-sizeBytesField(1, n.hdrSize()))
		return
	}
	n.gs.rangesN++
	if err != nil {
		n.replyError(c, s.id, codeInternal, err.Error())
		n.putKVs(kvs)
		return
	}
	if s.kind == kRangeStream {
		n.streamRange(c, s, r, kvs, count, more)
		n.putKVs(kvs)
		return
	}
	if !s.began.IsZero() {
		n.gs.ranges[1].observe(applyBuckets, n.now.Sub(s.began).Seconds())
	}
	var w msgW
	n.beginReply(c, s, &w, body)
	n.writeHdr(&w)
	for _, kv := range kvs {
		w.bytesField(2, kv)
	}
	if more {
		w.varintField(3, 1)
	}
	writeVarintNZ(&w, 4, uint64(count))
	n.endReply(c, s, &w)
	n.putKVs(kvs)
}

// streamRange answers a RangeStream with the records of its range as
// etcd sends them: in chunks of 10 keys first, then of twice or half as
// many as the last while its RangeResponse was under half or over twice
// --max-request-bytes, each a RangeStreamResponse; the last has the
// header, more and the count. count and more are the whole range's.
func (n *node) streamRange(c *client, s *stream, r *rangeReq, kvs [][]byte, count int64, more bool) {
	n.openStream(c, s)
	n.streamChunks(r, kvs, count, more, func(chunk [][]byte, last, more bool, count int64) {
		n.rangeChunk(c, s, chunk, last, more, count)
	})
	n.stats.replies++
	n.callEnded(s, 0)
	n.endStreamOK(c, s)
}

// streamChunks calls f with each chunk streamRange sends of kvs, in
// order: its records, and for the last, more and the count.
func (n *node) streamChunks(r *rangeReq, kvs [][]byte, count int64, more bool, f func(chunk [][]byte, last, more bool, count int64)) {
	if r.countOnly {
		f(nil, true, false, count)
		return
	}
	total := r.limit // the keys the stream sends at most
	if total <= 0 {
		total = math.MaxInt64
	}
	// What etcd's chunk ranges read past the stream's limit: the keys left
	// in the range when the limit cut it.
	left := int64(0)
	if more {
		left = count - int64(len(kvs))
	}
	limit := min(int64(initialStreamChunk), total)
	sent := int64(0)
	for {
		rest := int64(len(kvs)) - sent + left // keys a chunk range from here sees
		take := min(limit, int64(len(kvs))-sent)
		chunkMore := rest > limit
		chunk := kvs[sent : sent+take]
		sent += take
		if done := !chunkMore || sent == total; done {
			f(chunk, true, chunkMore, sent+max(rest-take, 0)*b2i(chunkMore))
			return
		}
		f(chunk, false, false, 0)
		// The size of the RangeResponse etcd's chunk range returned: its
		// header with the revision, its records, more, and its count of
		// the keys it read, one past its limit.
		size := sizeBytesField(1, sizeVarintField(3, uint64(n.st.rev))) + 2 + sizeVarintField(4, uint64(min(rest, limit+1)))
		for _, kv := range chunk {
			size += sizeBytesField(2, len(kv))
		}
		limit = nextChunk(limit, size, n.requestBytes())
		limit = min(limit, total-sent)
	}
}

func b2i(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// initialStreamChunk is etcd's initialStreamChunkLimit.
const initialStreamChunk = 10

// nextChunk is etcd's adjustChunkLimit.
func nextChunk(last int64, lastSize, target int) int64 {
	switch {
	case lastSize < target/2:
		last *= 2
	case lastSize > target*2:
		last /= 2
	}
	return max(last, 1)
}

// rangeChunk writes one RangeStreamResponse: kvs, and with last the
// header, more and count.
func (n *node) rangeChunk(c *client, s *stream, kvs [][]byte, last, more bool, count int64) {
	body := 0
	if last {
		body += sizeBytesField(1, n.hdrSize()) + sizeVarintField(4, uint64(count))
		if more {
			body += 2
		}
	}
	for _, kv := range kvs {
		body += sizeBytesField(2, len(kv))
	}
	var w msgW
	w.begin(c, s, sizeBytesField(1, body))
	w.lenField(1, body)
	if last {
		n.writeHdr(&w)
	}
	for _, kv := range kvs {
		w.bytesField(2, kv)
	}
	if last {
		if more {
			w.varintField(3, 1)
		}
		writeVarintNZ(&w, 4, uint64(count))
	}
	w.end()
	n.markDirty(&c.sock)
}

// rangeKVs appends the records r asks for to kvs, counts the keys in
// its range, and reports whether its limit left some out. It takes
// etcd's steps (executeRange): read the range's keys, one more than the
// limit, or all when it sorts other than by key or filters by revision;
// filter, sort, and cut to the limit. The count is the range's,
// unfiltered. Past most bytes of records read, 0 for no bound, it stops
// with errBig: the reply is sent in pieces (bigrange.go).
func (n *node) rangeKVs(r *rangeReq, kvs [][]byte, most int64) ([][]byte, int64, bool, error) {
	st := n.st
	k0 := len(kvs)
	a0 := len(st.away)
	rev := max(r.rev, 0) // etcd reads at the current revision for any rev <= 0
	// A range of keys only reads no value, unless it sorts by value.
	noValue := r.keysOnly && r.sortTarget != sortByValue
	if len(r.end) == 0 {
		id, ok := st.find(r.key)
		if !ok {
			return kvs, 0, false, nil
		}
		if r.countOnly {
			return kvs, b2i(st.liveAt(id, rev)), false, nil
		}
		if noValue {
			if rec := st.keyAt(id, rev); rec != nil {
				return shapeKVs(append(kvs, rec), k0, r), 1, false, nil
			}
			return kvs, 0, false, nil
		}
		rec, err := st.at(id, rev)
		if err != nil || rec == nil {
			return kvs, 0, false, err
		}
		if !r.countOnly {
			kvs = shapeKVs(append(kvs, rec), k0, r)
		}
		return kvs, 1, false, nil
	}
	end := r.end
	if len(end) == 1 && end[0] == 0 {
		end = nil
	}
	read := r.readLimit()
	if r.countOnly {
		read = 0
	}
	// count is the live keys of the range; taken, those of them it read or
	// found away.
	var count, taken, size int64
	var err error
	away, big := false, false
	if scratch, room := n.shapeScratch(r); scratch > 0 && read > 0 {
		// A range that sorts or filters reads every candidate: it counts
		// them first, and allocates their slots once, within its room, with
		// the slots it holds already (a Txn's earlier ops) and what its
		// caller holds for it (txnLoaded). Grown by append, the slots ran a
		// quarter past their count, past the room (#999's review).
		held := int64(len(kvs))*slotSize + n.txnLoaded
		cand, crowded := int64(0), false
		st.tree.scan(r.key, end, func(id uint32) bool {
			if !st.liveAt(id, rev) {
				return true
			}
			cand++
			if held+cand*scratch > room {
				crowded = true
				return false
			}
			return true
		})
		if crowded {
			return kvs, 0, false, errSortRoom
		}
		if need := len(kvs) + int(cand); cap(kvs) < need {
			kvs = append(make([][]byte, 0, need), kvs...)
		}
	}
	st.tree.scan(r.key, end, func(id uint32) bool {
		if most > 0 && size > most {
			big = true
			return false
		}
		if taken >= read {
			// Past what the range returns, it only counts: the key's
			// state says whether it was live, and its value, which may
			// lie only on disk, is not read.
			count += b2i(st.liveAt(id, rev))
			return true
		}
		var rec []byte
		if noValue {
			rec = st.keyAt(id, rev)
		} else {
			a := len(st.away)
			rec, err = st.at(id, rev)
			if errors.Is(err, errAway) {
				// The scan goes on, so that one fetch reads every value the
				// range lacks, up to most. Only a live state has a value to
				// read.
				away, err = true, nil
				count++
				taken++
				for _, v := range st.away[a:] {
					size += int64(v.len)
				}
				return true
			}
			if err != nil {
				return false
			}
		}
		if rec == nil {
			return true
		}
		count++
		taken++
		size += int64(len(rec))
		kvs = append(kvs, rec)
		return true
	})
	if big {
		st.away = st.away[:a0]
		return kvs, 0, false, errBig
	}
	if away {
		return kvs, 0, false, errAway
	}
	if r.countOnly || err != nil {
		return kvs, count, false, err
	}
	kvs = shapeKVs(kvs, k0, r)
	more := false
	if r.limit > 0 && int64(len(kvs)-k0) > r.limit {
		clear(kvs[k0+int(r.limit):])
		kvs, more = kvs[:k0+int(r.limit)], true
	}
	return kvs, count, more, nil
}

// pastOneShot reports whether the records range r reads up to end at
// rev pass oneShot, where rangeKVs stops and the range goes in pieces:
// from their states, with no value read, and stopping once past it.
func (n *node) pastOneShot(r *rangeReq, end []byte, rev int64) bool {
	st := n.st
	var taken, size int64
	read, most := r.readLimit(), n.oneShot()
	st.tree.scan(r.key, end, func(id uint32) bool {
		ks, ok := st.stateAt(id, rev)
		if !ok {
			return true
		}
		if taken >= read {
			return false
		}
		taken++
		vlen := int(ks.vlen)
		if r.keysOnly {
			vlen = 0
		}
		size += int64(kvSize(int(st.keys[id].klen), vlen, ks.create, ks.mod, ks.ver, ks.lease))
		return size <= most
	})
	return size > most
}

// slotSize is what a range holds for each candidate's slot: its record's
// slice.
const slotSize = int64(unsafe.Sizeof([]byte(nil)))

// errSortRoom is a range that sorts or filters more candidates than the
// node holds at once (shapeScratch).
var errSortRoom = errors.New("a range's candidates are past what the node sorts at once")

// shapeScratch is what shapeKVs holds for each candidate of range r, its
// place and, if it sorts, its sortKey, and the most it may hold for them
// together: the client pool and its reserve, a client's whole budget
// (#908). Past it a Range sorted by value is refused, as its sort needs
// every value at once, and one sorted otherwise or filtered goes in
// pieces (refuseSortRoom). A node of a test that sets no sizes holds any.
func (n *node) shapeScratch(r *rangeReq) (scratch, room int64) {
	room = n.sizes.clientPool + n.sizes.reserve()
	switch {
	case n.sizes.clientPool == 0:
		return 0, room
	case r.sortsOther():
		return int64(unsafe.Sizeof([]byte(nil)) + unsafe.Sizeof(sortKey{})), room
	case r.filters():
		return int64(unsafe.Sizeof([]byte(nil))), room
	}
	return 0, room
}

// refuseSortRoom refuses the reply of stream s, a range sorted by value
// past the candidates the node holds at once (shapeScratch).
func (n *node) refuseSortRoom(c *client, s *stream, r *rangeReq) {
	scratch, room := n.shapeScratch(r)
	n.replyError(c, s.id, codeResourceExhausted, fmt.Sprintf("etcdserver: a range sorted by value is refused past %d keys at this node's memory budget: its sort holds %d bytes a key at once, within %d bytes", room/scratch, scratch, room))
}

// kvsKeep is the most slots n.kvs keeps for the next reply once one is
// sent: a range of many keys took a slot array of 24 bytes a candidate,
// and kept it for good, counted nowhere (#1002).
const kvsKeep = 4096

// putKVs hands kvs back, n.kvs's array, emptied: kept for the next reply
// up to kvsKeep slots, and let go past that.
func (n *node) putKVs(kvs [][]byte) {
	clear(kvs)
	if cap(kvs) > kvsKeep {
		n.kvs = nil
		return
	}
	n.kvs = kvs[:0]
}

// readLimit is how many of its keys, in key order, range r reads, as
// etcd's rangeLimit asks mvcc for: one more than its limit in etcd's
// default ordering, which a sort order of none is whatever the target,
// with no revision filter; else all. A sort then orders those alone.
func (r *rangeReq) readLimit() int64 {
	if r.limit > 0 && r.limit < math.MaxInt64 && r.defaultOrder() && !r.filters() {
		return r.limit + 1
	}
	return math.MaxInt64
}

// defaultOrder is etcd's IsDefaultOrdering: no order, or by key
// ascending.
func (r *rangeReq) defaultOrder() bool {
	return r.sortOrder == sortNone || (r.sortTarget == sortByKey && r.sortOrder == sortAscend)
}

// filters reports whether r filters by revision.
func (r *rangeReq) filters() bool {
	return r.minMod != 0 || r.maxMod != 0 || r.minCreate != 0 || r.maxCreate != 0
}

// order is the order etcd sorts r's records in: ascending by any target
// but the key when r names none.
func (r *rangeReq) order() uint64 {
	if r.sortTarget != sortByKey && r.sortOrder == sortNone {
		return sortAscend
	}
	return r.sortOrder
}

// Sort orders and targets, as etcd's RangeRequest names them.
const (
	sortNone, sortAscend, sortDescend                              = 0, 1, 2
	sortByKey, sortByVersion, sortByCreate, sortByMod, sortByValue = 0, 1, 2, 3, 4
)

// shapeKVs filters kvs[k0:] by r's revision filters and sorts them as
// etcd does, with the same sort, so that keys that tie come out in the
// same order. A range that does neither keeps them as they are. It sorts
// a sortKey a candidate, the field it sorts by and its place, not the
// candidates' parsed records: those took 96 bytes a candidate, past the
// client pool and its reserve for a range of 65,536 tiny keys (#908). The
// same comparisons on the same order make the same swaps, so ties come
// out in etcd's order still.
func shapeKVs(kvs [][]byte, k0 int, r *rangeReq) [][]byte {
	sorts := r.sortsOther()
	if !sorts && !r.filters() {
		return kvs
	}
	var keys []sortKey
	if sorts {
		keys = make([]sortKey, 0, len(kvs)-k0)
	}
	k := k0
	for _, rec := range kvs[k0:] {
		kv := parseKV(rec)
		switch {
		case r.maxMod != 0 && kv.mod > r.maxMod,
			r.minMod != 0 && kv.mod < r.minMod,
			r.maxCreate != 0 && kv.create > r.maxCreate,
			r.minCreate != 0 && kv.create < r.minCreate:
			continue
		}
		if sorts {
			sk := sortKey{i: int32(k - k0)}
			switch r.sortTarget {
			case sortByVersion:
				sk.v = kv.version
			case sortByCreate:
				sk.v = kv.create
			case sortByMod:
				sk.v = kv.mod
			case sortByValue:
				sk.b = kv.value
			default:
				sk.b = kv.key
			}
			keys = append(keys, sk)
		}
		kvs[k] = rec
		k++
	}
	clear(kvs[k:])
	kvs = kvs[:k]
	if !sorts {
		return kvs
	}
	var x sort.Interface = sortKeys{keys, r.sortTarget}
	if r.order() == sortDescend {
		x = sort.Reverse(x)
	}
	sort.Sort(x)
	// The records in the keys' order: each read before any is written.
	for j := range keys {
		keys[j].b = kvs[k0+int(keys[j].i)]
	}
	for j := range keys {
		kvs[k0+j] = keys[j].b
	}
	return kvs
}

// sortKey is a candidate of a range shapeKVs sorts: the field it sorts by,
// its key or value (b), or its version, create or mod revision (v), and
// its place among the candidates (i).
type sortKey struct {
	b []byte
	v int64
	i int32
}

// sortKeys is etcd's kvSortBy*, by target, on the candidates' sortKeys.
type sortKeys struct {
	ks     []sortKey
	target uint64
}

func (s sortKeys) Len() int      { return len(s.ks) }
func (s sortKeys) Swap(i, j int) { s.ks[i], s.ks[j] = s.ks[j], s.ks[i] }

func (s sortKeys) Less(i, j int) bool {
	a, b := &s.ks[i], &s.ks[j]
	switch s.target {
	case sortByVersion, sortByCreate, sortByMod:
		return a.v-b.v < 0
	}
	return bytes.Compare(a.b, b.b) < 0
}

type kvRec struct {
	rec, key, value      []byte
	create, mod, version int64
}

func parseKV(rec []byte) kvRec {
	kv := kvRec{rec: rec}
	for m := rec; len(m) > 0; {
		num, _, v, p, rest, err := field(m)
		if err != nil {
			break
		}
		switch num {
		case 1:
			kv.key = p
		case 2:
			kv.create = int64(v)
		case 3:
			kv.mod = int64(v)
		case 4:
			kv.version = int64(v)
		case 5:
			kv.value = p
		}
		m = rest
	}
	return kv
}

// keysOnly is a record as etcd answers it to a keys-only range: without
// its value, and without its lease too unless the range sorts by value
// (etcd's FastKeysOnly reads the index, which holds no lease).
func keysOnly(kv []byte, r *rangeReq) []byte {
	return stripValue(kv, r.sortTarget == sortByValue)
}

func stripValue(kv []byte, keepLease bool) []byte {
	var out []byte
	for m := kv; len(m) > 0; {
		num, typ, v, p, rest, err := field(m)
		if err != nil {
			return kv
		}
		switch {
		case num == 5, num == 6 && !keepLease:
		case typ == 0:
			out = appendVarintField(out, num, v)
		default:
			out = appendBytesField(out, num, p)
		}
		m = rest
	}
	return out
}
