package wl

import (
	"bytes"
	"errors"
	"slices"
	"unsafe"
)

// The reserve (#727, ruled: a shared reserve within the client pool).
// What waits to be sent to a client, in its send buffer and held for
// want of HTTP/2 window, stays within its share (sizes.connOut). A message
// that would take it past the share takes the room it passes it by from
// the reserve (sizes.reserve), shared by every client, before it is
// built, and the room goes back as the client's bytes leave for its
// socket (giveRoom). A message within its share takes no new step.
//
// When the reserve is spent:
//   - a range's reply waits unbuilt, its request alone kept, until room
//     comes back, as a client waits for the read half (roomWait);
//   - a live watch event waits as a slow watcher's do, and its watch
//     catches up later from the change index;
//   - a watch's catch-up waits for its next turn;
//   - a write's reply, its write applied, waits unbuilt too (heldReply):
//     it keeps its records' keys and revisions, not their bytes, and the
//     store keeps their states (holdRead) until it is built. It is never
//     refused: a client told "too many requests" for a write that
//     applied would retry it, and a compare-and-put's retry fails its
//     compare.
//
// One message is at most maxMsg, which the reserve holds, so none can
// pass a share by more than the whole reserve. Messages of up to
// smallMsg, headers, trailers and a few fields, take no room: each stream
// of the client has at most one of them under way.

// smallMsg is the largest message that takes no room of the reserve.
const smallMsg = 1 << 10

// msgRoom reports whether a message of m bytes may be built for client c
// now: within its share, or with the room the reserve gives it for what
// passes it, which it takes.
func (n *node) msgRoom(c *client, m int64) bool {
	past := n.roomNeeded(c, m)
	if past == 0 {
		return true
	}
	if n.reserved+past > n.sizes.reserve() {
		n.stats.roomWaits++
		n.roomShort = true
		return false
	}
	c.roomHeld += past
	n.reserved += past
	return true
}

// roomNeeded is the extra reserve room a message needs, beyond the room
// client c holds already. Checking it does not reserve anything.
func (n *node) roomNeeded(c *client, m int64) int64 {
	if m <= smallMsg {
		return 0
	}
	return max(0, c.waiting()+c.flow.bytes+m-n.connOut-c.roomHeld)
}

// giveRoom gives back the room of the reserve that client c holds past
// what it holds over its share now, all of it once c is closed.
func (n *node) giveRoom(c *client, closed bool) {
	if closed && len(n.heldReplies) > 0 {
		// A reply it waited for lets go of what it holds.
		n.roomFreed = true
	}
	if !closed && c.roomWaiters > 0 && !c.roomWake {
		// Only this client's output changed. Other clients must not
		// rebuild on its local progress, even if writes invalidated
		// their saved sizes. A shared reserve return below wakes all.
		c.roomWake = true
		n.roomClients = append(n.roomClients, c)
	}
	if c.roomHeld == 0 {
		return
	}
	keep := min(c.roomHeld, max(0, c.waiting()+c.flow.bytes-n.connOut))
	if closed {
		keep = 0
	}
	if keep < c.roomHeld {
		n.roomFreed = n.roomFreed || len(n.roomWait) > 0 || len(n.heldReplies) > 0
		n.roomShort = false
	}
	n.reserved -= c.roomHeld - keep
	c.roomHeld = keep
}

// roomRead is a range waiting for reply room, without any record bytes.
// Its body size excludes the header and stays right while its store,
// revision and compacted revision stay the same. The tag identifies the
// store without keeping its tables alive after a snapshot install.
type roomRead struct {
	awayRead
	c               *client // owns the charge even after the stream ends
	tag             *byte
	rev, compactRev int64
	share           int64 // a shrink can change rangeKVs' pieces threshold
	body            int
}

// waitRoom keeps range request msg of stream s of client c until the
// reserve has room for its reply, whose body size excludes the header. A
// range served again (requeue) keeps the values it pinned while it waits:
// let go of, they were fetched again once it had room (#913, CI's race
// run of #1033).
func (n *node) waitRoom(c *client, s *stream, msg []byte, body int) {
	c.roomWaiters++
	// Its request, kept, counts in the client's pool (B9).
	c.growOut(len(msg))
	c.heldCounted += int64(len(msg))
	r := roomRead{c: c, share: n.connOut, body: body}
	r.h, r.msg = mkHandle(c, s.id), bytes.Clone(msg)
	if q := n.requeue; q != nil {
		r.st, r.pins, q.pins = q.st, q.pins, nil
		n.requeue = nil
		if len(r.pins) > 0 {
			n.roomPinned++
		}
	}
	if n.st != nil {
		r.tag, r.rev, r.compactRev = n.st.tag, n.st.rev, n.st.compactRev
	}
	n.roomWait = append(n.roomWait, r)
}

// cannotFit reports whether a message of m bytes could never be built for
// a client, past its share by more than the whole reserve: it must go in
// pieces, as waiting for room would wait for good (#689's re-check, B1).
func (n *node) cannotFit(m int64) bool { return m-n.connOut > n.sizes.reserve() }

// dropClientWaits lets go of the ranges client c, closed, waited for room
// with: their requests count in the pool.
func (n *node) dropClientWaits(c *client) {
	k := 0
	for _, r := range n.roomWait {
		if idx, gen, _ := r.h.parts(); idx == c.idx && gen == c.gen {
			n.unpinRoom(&r.awayRead)
			c.growOut(-len(r.msg))
			c.heldCounted -= int64(len(r.msg))
			c.roomWaiters--
			continue
		}
		n.roomWait[k] = r
		k++
	}
	clear(n.roomWait[k:])
	n.roomWait = n.roomWait[:k]
}

// dropWaits lets go of what stream sid of client c waits for room with:
// the client reset it.
func (n *node) dropWaits(c *client, sid uint32) {
	h := mkHandle(c, sid)
	k := 0
	for _, r := range n.roomWait {
		if r.h == h {
			n.unpinRoom(&r.awayRead)
			c.roomWaiters--
			c.growOut(-len(r.msg))
			c.heldCounted -= int64(len(r.msg))
			continue
		}
		n.roomWait[k] = r
		k++
	}
	clear(n.roomWait[k:])
	n.roomWait = n.roomWait[:k]
	k = 0
	for _, hr := range n.heldReplies {
		if hr.h == h {
			n.endHeld(hr)
			continue
		}
		n.heldReplies[k] = hr
		k++
	}
	clear(n.heldReplies[k:])
	n.heldReplies = n.heldReplies[:k]
}

// serveRoomWait serves again the ranges that waited for room, once some
// came back; one that finds none waits again.
func (n *node) serveRoomWait() {
	defer n.serveAwayAgain()
	all := n.roomFreed
	if !all && len(n.roomClients) == 0 {
		return
	}
	n.roomFreed = false
	clients := n.roomClients
	n.roomClients = nil
	defer func() {
		for _, c := range clients {
			c.roomWake = false
		}
		clear(clients)
		if len(n.roomClients) == 0 {
			n.roomClients = clients[:0]
		}
	}()
	n.serveHeldRoom(all)
	reads := n.roomWait
	n.roomWait = nil
	for _, r := range reads {
		c, s := n.clientOf(r.h)
		if c == nil {
			n.unpinRoom(&r.awayRead)
			if r.c != nil {
				r.c.growOut(-len(r.msg))
				r.c.heldCounted -= int64(len(r.msg))
				r.c.roomWaiters--
			}
			continue
		}
		if !all && !c.roomWake {
			n.roomWait = append(n.roomWait, r)
			continue
		}
		var req rangeReq
		err := parseRange(r.msg, &req)
		// Keys-only records can gain resident value bytes without a
		// revision change, changing rangeKVs' pieces decision. These
		// metadata reads (and count-only reads) bypass the size hint.
		if err == nil && !req.keysOnly && !req.countOnly && r.tag != nil && r.tag == n.st.tag && r.rev == n.st.rev && r.compactRev == n.st.compactRev && n.connOut >= r.share {
			// A small return of room need not fit this reply. Checking
			// first avoids reading and rebuilding its records just to
			// discard them again (#833). The header and share are current.
			m := int64(5 + sizeBytesField(1, n.hdrSize()) + r.body)
			if past := n.roomNeeded(c, m); past > 0 && n.reserved+past > n.sizes.reserve() && !n.cannotFit(m) {
				n.stats.roomWaits++
				n.roomShort = true
				n.roomWait = append(n.roomWait, r)
				continue
			}
		}
		c.roomWaiters--
		c.growOut(-len(r.msg))
		c.heldCounted -= int64(len(r.msg))
		if err != nil {
			n.unpinRoom(&r.awayRead)
			continue
		}
		// Its pins go with it if it waits again (awaitValues, waitRoom).
		if len(r.pins) > 0 {
			n.roomPinned--
		}
		n.requeue = &r.awayRead
		n.serveRange(c, s, &req, r.msg)
		if n.requeue != nil {
			// Built: it did not wait again.
			n.awayAgain = n.awayAgain || len(r.pins) > 0 && len(n.awayReads) > 0
			n.unpin(&r.awayRead)
		}
		n.requeue = nil
	}
}

// unpinRoom lets go of the pins of r, a range that waited for room, built
// or gone. The ranges turned away while it held them are served again
// (serveAwayAgain): no fetch's end may come to serve them.
func (n *node) unpinRoom(r *awayRead) {
	if len(r.pins) > 0 {
		n.roomPinned--
		n.awayAgain = n.awayAgain || len(n.awayReads) > 0
	}
	n.unpin(r)
}

// serveAwayAgain serves again the ranges that wait for values, once a
// range that waited for room let go of its pins, if no fetch is under way.
func (n *node) serveAwayAgain() {
	if !n.awayAgain {
		return
	}
	n.awayAgain = false
	if len(n.fetching) == 0 && len(n.awayReads) > 0 {
		n.serveAwayReads()
	}
}

// heldReply is the reply of an applied write that waits for room in the
// reserve, unbuilt: a Put's with prev_kv, a DeleteRange's with prev_kv,
// or a Txn's with ranges or either. It holds none of its records' bytes:
// each is named by its key and the revision of its put (recRef), read
// again when the reply is built, and its store keeps their states until
// then, as a range sent in pieces holds its revision (bigrange.go).
type heldReply struct {
	h      handle
	c      *client
	st     *store // the store it reads, nil once its records are its own (ownHeld)
	kind   uint8  // kPut, kDel or kTxn
	hdrRev int64  // the revision its header names
	// hold is the revision it holds in st (store.holdTrim), -1 if none:
	// its records' least, at least the compacted one. Each record's own
	// state it holds too (store.holdState).
	hold int64
	body int // its size less its header's
	// A DeleteRange's keys deleted; a Txn's results, where a put's value
	// before is refs[kvs0] when kvs1 > kvs0, and whether it succeeded.
	deleted  int64
	res      []opRes
	r0, r1   int
	ok       bool
	refs     []recRef
	kept     []byte // the records kept as their bytes, in order (recRef)
	fetching bool   // it waits for values read off the loop
	counted  int    // what it holds, in its client's pool
	owned    int64  // its own records' bytes, of heldOwned
}

// recRef names a record of a held reply: the put of key id at revision
// mod, or, n bytes long, the next record kept as its bytes in the reply's
// kept. A record is kept as its bytes when it has no value (a range's
// keys_only), or takes no more than holding its state would
// (heldStateSize): held by a reference and its state, a DeleteRange's
// records of tiny keys counted 128 bytes each, several times their bytes
// and past the client's whole budget (#904).
type recRef struct {
	id  uint32
	n   uint32
	mod int64
}

// keptWhole reports whether the record rec, with a value if value, is
// kept as its bytes in a held reply (recRef): one without a value, or no
// larger than holding its state takes. Every other record's key the apply
// just read, so the store holds it.
func keptWhole(rec []byte, value bool) bool {
	return !value || len(rec) <= heldStateSize
}

// holdPut holds the reply of an applied Put, prev its record before.
func (n *node) holdPut(c *client, s *stream, prev []byte) {
	var recs [][]byte
	if prev != nil {
		recs = [][]byte{prev}
	}
	n.holdReply(c, s, &heldReply{kind: kPut}, recs)
}

// holdDel holds the reply of an applied DeleteRange, kvs its records
// before.
func (n *node) holdDel(c *client, s *stream, deleted int64, kvs [][]byte) {
	n.holdReply(c, s, &heldReply{kind: kDel, deleted: deleted}, kvs)
}

// holdTxn holds the reply of an applied Txn.
func (n *node) holdTxn(c *client, s *stream, ok bool, res []opRes, r0, r1 int, kvs [][]byte) {
	hr := &heldReply{kind: kTxn, ok: ok, res: slices.Clone(res), r0: r0, r1: r1, hdrRev: n.st.rev}
	// Sized with its puts' values before, which the loop below moves into
	// its records: sized after, a put's prev counted nothing (#689's
	// re-check, B3).
	hr.body = n.heldSize(hr, kvs) - sizeBytesField(1, n.hdrSizeAt(hr.hdrRev))
	recs := kvs
	for i := range hr.res {
		if x := &hr.res[i]; x.kind == kPut && x.prev != nil {
			if len(recs) == len(kvs) {
				recs = slices.Clone(kvs)
			}
			x.kvs0, x.kvs1 = len(recs), len(recs)+1
			recs = append(recs, x.prev)
			x.prev = nil
		}
	}
	n.holdReply(c, s, hr, recs)
}

// holdReply keeps hr, the reply of stream s of client c with records
// recs, until the reserve has room for it.
func (n *node) holdReply(c *client, s *stream, hr *heldReply, recs [][]byte) {
	st := n.st
	hr.h, hr.c, hr.st, hr.hdrRev, hr.hold = mkHandle(c, s.id), c, st, st.rev, -1
	if hr.kind != kTxn {
		hr.body = n.heldSize(hr, recs) - sizeBytesField(1, n.hdrSizeAt(hr.hdrRev))
	}
	c.roomWaiters++
	kept := 0
	for _, rec := range recs {
		if _, _, value := recIdent(rec); keptWhole(rec, value) {
			kept += len(rec)
		}
	}
	hr.refs = make([]recRef, 0, len(recs))
	hr.kept = make([]byte, 0, kept)
	for _, rec := range recs {
		key, mod, value := recIdent(rec)
		if keptWhole(rec, value) {
			hr.refs = append(hr.refs, recRef{n: uint32(len(rec))})
			hr.kept = append(hr.kept, rec...)
			continue
		}
		id, _ := st.find(key)
		hr.refs = append(hr.refs, recRef{id: id, mod: mod})
		// Trimming keeps the states its records were read in from the
		// least one's revision on, at the compacted one if older: the Txn
		// read each at a revision since, at which it was the newest. A
		// checkpoint takes in each record's own state, not every state a
		// read at those revisions sees (the re-check of e710ebb9).
		if rev := max(mod, st.compactRev); hr.hold < 0 || rev < hr.hold {
			hr.hold = rev
		}
		st.holdState(id, mod)
		hr.counted += heldStateSize
	}
	if hr.hold >= 0 {
		st.holdTrim(hr.hold)
	}
	hr.counted += cap(hr.kept) + cap(hr.refs)*int(unsafe.Sizeof(recRef{})) + cap(hr.res)*int(unsafe.Sizeof(opRes{}))
	c.growOut(hr.counted)
	c.heldCounted += int64(hr.counted)
	n.stats.heldReplies++
	n.heldReplies = append(n.heldReplies, hr)
}

// recIdent returns the key of record rec, the revision of its put, and
// whether it has a value.
func recIdent(rec []byte) (key []byte, mod int64, value bool) {
	for m := rec; len(m) > 0; {
		num, _, v, p, rest, err := field(m)
		if err != nil {
			return key, mod, false
		}
		switch num {
		case 1:
			key = p
		case 3:
			mod = int64(v)
		case 5:
			value = true
		}
		m = rest
	}
	return key, mod, value
}

// heldSize is the size of held reply hr with records recs.
func (n *node) heldSize(hr *heldReply, recs [][]byte) int {
	switch hr.kind {
	case kPut:
		return n.putReplySize(hr.hdrRev, firstRec(recs))
	case kDel:
		return n.delReplySize(hr.hdrRev, hr.deleted, recs)
	}
	return n.txnReplySize(hr.hdrRev, hr.ok, hr.res, hr.r0, hr.r1, recs)
}

func firstRec(recs [][]byte) []byte {
	if len(recs) == 0 {
		return nil
	}
	return recs[0]
}

// serveHeld builds and sends the held replies the reserve has room for
// now; one that finds none, or whose values are away, waits again.
func (n *node) serveHeld() { n.serveHeldRoom(true) }

// serveHeldRoom retries all held replies, or just clients whose own
// output changed when no shared reserve room was returned.
func (n *node) serveHeldRoom(all bool) {
	held := n.heldReplies
	n.heldReplies = nil
	for _, hr := range held {
		if !all && !hr.c.roomWake {
			n.heldReplies = append(n.heldReplies, hr)
			continue
		}
		if n.stepHeld(hr) {
			n.heldReplies = append(n.heldReplies, hr)
			continue
		}
		n.endHeld(hr)
	}
}

// stepHeld builds and sends held reply hr if it can. It reports whether
// hr waits on.
func (n *node) stepHeld(hr *heldReply) bool {
	c, s := n.clientOf(hr.h)
	if c == nil {
		return false
	}
	if hr.st != nil && hr.st != n.st {
		// Never: an install gives the held replies their records first
		// (ownHeld). Ended as a lost connection, its store gone.
		n.abortBig(c, s)
		return false
	}
	if hr.fetching {
		return true
	}
	size := sizeBytesField(1, n.hdrSizeAt(hr.hdrRev)) + hr.body
	if !n.msgRoom(c, int64(5+size)) {
		return true
	}
	st := hr.st
	recs := n.kvs[:0]
	defer func() {
		n.putKVs(recs)
	}()
	away := false
	kept := hr.kept
	for _, r := range hr.refs {
		if r.n > 0 {
			recs = append(recs, kept[:r.n:r.n])
			kept = kept[r.n:]
			continue
		}
		st.noWait = true
		rec, err := st.putAt(r.id, r.mod)
		st.noWait = false
		if errors.Is(err, errAway) {
			away = true
			continue
		}
		if err != nil || rec == nil {
			// Never, as its states are held.
			n.abortBig(c, s)
			return false
		}
		recs = append(recs, rec)
	}
	if away {
		// It gives back the room it took until its values come.
		n.giveRoom(c, false)
		hr.fetching = true
		n.fetchAway()
		return true
	}
	if hr.kind == kTxn {
		for i := range hr.res {
			if x := &hr.res[i]; x.kind == kPut && x.kvs1 > x.kvs0 {
				x.prev = recs[x.kvs0]
			}
		}
	}
	// Its records read again are the bytes they were: its size is.
	size = n.heldSize(hr, recs)
	switch hr.kind {
	case kPut:
		n.writePutReply(c, s, size, hr.hdrRev, firstRec(recs))
	case kDel:
		n.writeDelReply(c, s, size, hr.hdrRev, hr.deleted, recs)
	default:
		n.writeTxnReply(c, s, size, hr.hdrRev, hr.ok, hr.res, hr.r0, hr.r1, recs)
	}
	return false
}

// ownHeld gives each held reply that reads store st, which an install is
// about to close, its records in bytes of its own, and lets go of what it
// held in st: the write was applied, and its reply is answered as etcd
// answers it at its apply, not ended with its outcome unknown (#896). The
// values are read on the loop, which the install holds anyway. The bytes
// count in their client's pool, and all the held replies' together stay
// within a reserve's worth (heldOwned, sizes.reserve), at least one whole
// message: a reply whose records don't fit, or can't be read, ends as a
// lost connection would end it, as main ended every such reply (#1003's
// review: clients that read nothing could hold prev_kvs of 1.5 MiB each).
// Neither the reply reserve, spent whenever a reply is held, nor a
// client's share, as small as 64 KiB, can bound them without ending
// nearly every reply.
func (n *node) ownHeld(st *store) {
	k := 0
	for _, hr := range n.heldReplies {
		if hr.st == st && !n.ownRecords(hr) {
			if c, s := n.clientOf(hr.h); c != nil {
				n.abortBig(c, s)
			}
			n.endHeld(hr)
			continue
		}
		n.heldReplies[k] = hr
		k++
	}
	clear(n.heldReplies[k:])
	n.heldReplies = n.heldReplies[:k]
}

// recFields bounds a record's bytes besides its key and value: its
// revisions, version and lease, each a varint field.
const recFields = 64

// ownRecords reads each record held reply hr names in its store into
// bytes of its own, counted in its client's pool and in heldOwned, and
// lets go of what hr held there. It reports false if they don't fit what
// heldOwned has left or one can't be read; endHeld then lets go of the
// rest.
func (n *node) ownRecords(hr *heldReply) bool {
	st := hr.st
	var need int64
	read := 0
	for _, r := range hr.refs {
		if r.n == 0 {
			ks, _ := st.putStateAt(r.id, r.mod)
			need += int64(len(st.key(r.id))) + int64(ks.vlen) + recFields
			read++
		}
	}
	if n.heldOwned+need > n.sizes.reserve() {
		return false
	}
	n.heldOwned += need
	hr.owned = need
	// Every record in order, those kept as their bytes already (#904)
	// and those read now, in one array. Nothing of hr changes until each
	// is read, so endHeld lets go of every state when one cannot be.
	all := make([]byte, 0, int64(len(hr.kept))+need)
	lens := make([]uint32, 0, read)
	kept := hr.kept
	for _, r := range hr.refs {
		if r.n > 0 {
			all = append(all, kept[:r.n]...)
			kept = kept[r.n:]
			continue
		}
		rec, err := st.putAt(r.id, r.mod)
		if err != nil || rec == nil {
			return false
		}
		all = append(all, rec...)
		lens = append(lens, uint32(len(rec)))
	}
	for i := range hr.refs {
		if r := &hr.refs[i]; r.n == 0 {
			st.releaseState(r.id, r.mod)
			r.n, lens = lens[0], lens[1:]
		}
	}
	if hr.hold >= 0 {
		st.releaseTrim(hr.hold)
	}
	grew := cap(all) - cap(hr.kept) - read*heldStateSize
	hr.kept = all
	hr.st, hr.hold, hr.fetching = nil, -1, false
	hr.c.growOut(grew)
	hr.counted += grew
	hr.c.heldCounted += int64(grew)
	return true
}

// endHeld lets go of what held reply hr holds.
func (n *node) endHeld(hr *heldReply) {
	if hr.refs != nil || hr.res != nil {
		hr.c.roomWaiters--
	}
	if hr.st == n.st {
		if hr.hold >= 0 {
			hr.st.releaseTrim(hr.hold)
		}
		for _, r := range hr.refs {
			if r.n == 0 {
				hr.st.releaseState(r.id, r.mod)
			}
		}
	}
	hr.hold = -1
	n.heldOwned -= hr.owned
	hr.owned = 0
	hr.c.growOut(-hr.counted)
	hr.c.heldCounted -= int64(hr.counted)
	hr.counted = 0
	hr.refs, hr.kept, hr.res = nil, nil, nil
}
