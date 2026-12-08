package wl

import (
	"bytes"
	"fmt"
	"math"
	"sync/atomic"
	"time"
)

// Values read off the loop (#704). The history's values, and the records
// the budget let go, lie only on disk, in the log or a checkpoint. A read
// served on the loop, a range or a watch that catches up, reads the store
// with noWait: a value the page cache does not hold is not read there,
// where the loop would wait for the disk, and the read fails with
// errAway. A range then waits in awayReads, and a watch where it is (it
// catches up again each turn), while a goroutine reads the values and
// hands them to the loop (fetchAway). The loop keeps them fetchedFor, and
// serves the ranges that waited again; values it read in the meantime
// may lead to another fetch. The apply still reads what it needs on the
// loop: the records its writes replace, and a Txn's ranges.

// fetchedValue is a value read off the loop, or the error its read met.
type fetchedValue struct {
	val []byte
	err error
	at  time.Time
}

// fetchedFor is how long the loop keeps a value fetched, for every read
// that waits on it.
const fetchedFor = time.Second

// fetchedMax is the most the loop keeps of values fetched, in bytes: a
// thirty-second of the budget, none past it. Kept a second each with no
// bound, page-cache reads at about 120 MB/s held 359 MB live in Go's heap
// on past-ram's 560 MiB budget, past what the store's tables left Go, and
// the member's cgroup killed it. A sixteenth, counted with the other
// buffers, left a budget of 256 MiB with six followers less than a
// quarter for the store (TestTheBuffersFitTheBudget, #689's area-3
// review). It is at least what one range that waits pins: a piece of at
// least maxMsg, and the value past it that rangeKVs reads before it stops
// (#913). Below about 117 MiB that passed a thirty-second by up to
// 720 KB; counted here, the budget counts it (sizes.worst).
func fetchedMax(budget int64) int64 {
	if budget == 0 {
		return math.MaxInt64
	}
	return max(budget/32, maxMsg+maxRequestBytes)
}

// fetchedAt is a value fetched, by its place, and when it came.
type fetchedAt struct {
	off int64
	at  time.Time
}

// keepFetched keeps v, the value fetched at off.
func (st *store) keepFetched(off int64, v fetchedValue) {
	if st.fetched == nil {
		st.fetched = map[int64]fetchedValue{}
	}
	st.forgetFetched(off)
	st.fetched[off] = v
	st.fetchedBytes += int64(len(v.val))
	st.fetchedOrder = append(st.fetchedOrder, fetchedAt{off: off, at: v.at})
}

// forgetFetched lets go of the value fetched at off, if kept.
func (st *store) forgetFetched(off int64) {
	if v, ok := st.fetched[off]; ok {
		delete(st.fetched, off)
		st.fetchedBytes -= int64(len(v.val))
	}
}

// trimFetched lets go of the values fetched before since, and of the
// oldest past max bytes, but for those a range that waits pinned.
func (st *store) trimFetched(since time.Time, max int64) {
	keep := st.fetchedOrder[:0]
	for k, e := range st.fetchedOrder {
		v, ok := st.fetched[e.off]
		if !ok || !v.at.Equal(e.at) {
			continue // let go of already, or kept again since
		}
		if !e.at.Before(since) && st.fetchedBytes <= max {
			keep = append(keep, st.fetchedOrder[k:]...)
			break
		}
		if st.pins[e.off] > 0 {
			keep = append(keep, e)
			continue
		}
		st.forgetFetched(e.off)
	}
	clear(st.fetchedOrder[len(keep):])
	st.fetchedOrder = keep
	if len(st.fetchedOrder) == 0 {
		st.fetchedOrder = nil
	}
}

// awayRead is a range that waits for values read off the loop: its
// stream, its request, and the values it pinned in store st (pin).
type awayRead struct {
	h    handle
	msg  []byte
	st   *store
	pins []logValue
}

// pin keeps the values vs for a range that waits for them: none is let
// go of until the range was served (unpin), so that none is fetched again
// while it waits (#913).
func (st *store) pin(vs []logValue) {
	if st.pins == nil {
		st.pins = map[int64]int{}
	}
	for _, v := range vs {
		if st.pins[v.off] == 0 {
			st.pinnedBytes += int64(v.len)
		}
		st.pins[v.off]++
	}
}

// unpinOne lets go of one pin of v.
func (st *store) unpinOne(v logValue) {
	st.pins[v.off]--
	if st.pins[v.off] == 0 {
		delete(st.pins, v.off)
		st.pinnedBytes -= int64(v.len)
	}
}

// unpin lets go of the pins of r, a range served or gone.
func (n *node) unpin(r *awayRead) {
	st := r.st
	if st == nil || st != n.st {
		return // a store installed since holds no pins of r
	}
	for _, v := range r.pins {
		st.unpinOne(v)
	}
	r.pins = nil
}

// awaitValues has the range of h, msg, wait for the values away, those
// the store found away as it read the range, and fetches them. It pins
// them while the values pinned stay within fetchedMax, the share the
// budget counts; or the range waits unfetched, and is served again as the
// fetches under way end, keeping its pins. Only other ranges' pins turn
// one away, so the first always gets in. A range finds at most a piece
// (oneShot) and the value past it away, which fetchedMax holds at every
// budget (TestFetchedMaxHoldsARangesPins). A range served again in
// takeFetched keeps its pins (requeue), each value pinned once.
func (n *node) awaitValues(h handle, msg []byte, away []logValue) {
	st := n.st
	r := awayRead{h: h, msg: bytes.Clone(msg), st: st}
	if q := n.requeue; q != nil {
		if q.st == st {
			// A pin whose place the store no longer keeps, or fetches, is
			// let go of: a checkpoint moved its value (repoint), and it is
			// found away again at its new place.
			r.pins = q.pins[:0]
			for _, v := range q.pins {
				if _, kept := st.fetched[v.off]; kept || n.fetching[v.off] {
					r.pins = append(r.pins, v)
				} else {
					st.unpinOne(v)
				}
			}
			q.pins = nil
		}
		n.requeue = nil
	}
	mine := make(map[int64]bool, len(r.pins)+len(away))
	var own, need int64
	for _, v := range r.pins {
		mine[v.off] = true
		own += int64(v.len)
	}
	add := make([]logValue, 0, len(away))
	for _, v := range away {
		if mine[v.off] {
			continue
		}
		mine[v.off] = true
		add = append(add, v)
		if st.pins[v.off] == 0 {
			need += int64(v.len)
		}
	}
	if need > 0 && st.pinnedBytes > own && st.pinnedBytes+need > fetchedMax(st.budget) {
		// Not now: the values it found away are not fetched for it. It
		// keeps those it pinned: let go of, they were fetched again once it
		// got in (#1033's CI). Ranges that all wait so, with no fetch under
		// way, let go in serveAwayReads.
		st.away = st.away[:len(st.away)-len(away)]
		if !n.reserving {
			n.awayAgain = true // no fetch's end may serve it again
		}
	} else {
		st.pin(add)
		r.pins = append(r.pins, add...)
	}
	n.awayReads = append(n.awayReads, r)
	if !n.reserving {
		n.fetchAway()
	}
}

// testFetch, if set, is told of each value a fetch reads, by its place.
var testFetch atomic.Pointer[func(n *node, off int64)]

// fetchAway reads the values the store found away off the loop, but for
// those a fetch under way reads already.
func (n *node) fetchAway() {
	st := n.st
	var vs []logValue
	for _, v := range st.away {
		if !n.fetching[v.off] {
			n.fetching[v.off] = true
			vs = append(vs, v)
			if f := testFetch.Load(); f != nil {
				(*f)(n, v.off)
			}
		}
	}
	st.away = st.away[:0]
	if len(vs) == 0 {
		return
	}
	n.stats.fetches++
	n.stats.fetched += len(vs)
	size := int64(0)
	for _, v := range vs {
		size += int64(v.len)
	}
	n.stats.fetchMost = max(n.stats.fetchMost, size)
	ckpts := st.ckpts
	n.shell.offLoop(func() func() error {
		got := make([]fetchedValue, len(vs))
		for i, v := range vs {
			got[i].val = make([]byte, v.len)
			if inCkpt(v.off) {
				got[i].err = readCkptValue(ckpts[ckptGenOf(v.off)], got[i].val, v.off)
			} else {
				got[i].err = n.wal.readDurable(got[i].val, v.off)
			}
		}
		return func() error { return n.takeFetched(st, ckpts, vs, got) }
	})
}

// readCkptValue reads the value at off of checkpoint f, off the loop. The
// loop may close f meanwhile: then the read fails, and the store no longer
// names the value there.
func readCkptValue(f ckptFile, p []byte, off int64) error {
	if f == nil {
		return fmt.Errorf("a value at %#x names a checkpoint the store does not have", off)
	}
	_, err := f.ReadAt(p, off&ckptOffMask)
	return err
}

// takeFetched keeps the values a fetch of store st read, from its log and
// its checkpoints ckpts, and serves the ranges that waited again. A store
// installed since names other places, and a checkpoint file written since
// in a generation holds other values at the same places.
func (n *node) takeFetched(st *store, ckpts [2]ckptFile, vs []logValue, got []fetchedValue) error {
	for _, v := range vs {
		delete(n.fetching, v.off)
	}
	if st == n.st {
		for i, v := range vs {
			if inCkpt(v.off) && st.ckpts[ckptGenOf(v.off)] != ckpts[ckptGenOf(v.off)] {
				// Read from a checkpoint the store has let go of since.
				continue
			}
			got[i].at = n.now
			st.keepFetched(v.off, got[i])
		}
	}
	n.serveAwayReads()
	// The watches that wait catch up too, before the trim: trimmed first,
	// a fetch larger than fetchedMax lost values a watch needed, which it
	// fetched again, turn after turn, for good (#689's area-3 review).
	if len(n.w.unsynced) > 0 {
		for _, i := range n.w.unsynced {
			n.w.ws[i].fetchWait = false
		}
		if err := n.syncWatchers(); err != nil {
			return err
		}
	}
	// So do the large range replies that waited for values.
	for _, b := range n.bigs {
		b.fetching = false
	}
	n.pumpBig()
	// And the large watch responses (bigwatch.go).
	for _, b := range n.bigWatches {
		b.fetching = false
	}
	n.pumpBigWatches()
	// And the held replies of writes (reserve.go).
	if len(n.heldReplies) > 0 {
		for _, hr := range n.heldReplies {
			hr.fetching = false
		}
		n.serveHeld()
	}
	// The ranges and watches that waited took what they needed: past
	// fetchedMax, the oldest values go, those of this fetch last.
	n.dropFetched()
	return nil
}

// serveAwayReads serves the ranges that waited again. One that waits
// again keeps its pins (awaitValues); the rest were served, or are gone,
// and let go of theirs. The values they found away are fetched together.
// Ranges turned away while others held pins are served again as those
// let go: in the next pass, once one was served, if no fetch is under
// way; or by serveAwayAgain, once a range that waited for room lets go.
// If every range that waits was turned away, by pins they hold, with no
// fetch under way and no range that waits for room holding pins, none
// would be served again: all but the first let go of their pins, so that
// it gets in (#1035's review).
func (n *node) serveAwayReads() {
	for len(n.awayReads) > 0 {
		reads := n.awayReads
		n.awayReads = nil
		n.reserving = true
		done := 0
		for i := range reads {
			r := &reads[i]
			c, s := n.clientOf(r.h)
			var req rangeReq
			if c == nil || parseRange(r.msg, &req) != nil {
				n.unpin(r)
				done++
				continue
			}
			n.requeue = r
			n.serveRange(c, s, &req, r.msg)
			if n.requeue != nil {
				n.unpin(r) // served: it did not wait again
				done++
			}
			n.requeue = nil
		}
		n.reserving = false
		n.fetchAway()
		// Again only if a range let go of pins, which may let one turned
		// away in. Pins held otherwise are by ranges that wait for a fetch,
		// whose end serves these again, or for room (serveAwayAgain).
		if len(n.fetching) > 0 {
			return
		}
		if done == 0 {
			if n.roomPinned > 0 {
				return // they let go once built (serveAwayAgain)
			}
			released := false
			for i := 1; i < len(n.awayReads); i++ {
				if r := &n.awayReads[i]; len(r.pins) > 0 {
					n.unpin(r)
					released = true
				}
			}
			if !released {
				return
			}
		}
	}
}

// setCkpt makes f the checkpoint file of generation gen, and lets go of
// the values fetched from the one before, whose places f reuses.
func (st *store) setCkpt(gen int, f ckptFile) {
	for off := range st.fetched {
		if inCkpt(off) && ckptGenOf(off) == gen {
			st.forgetFetched(off)
		}
	}
	st.ckpts[gen] = f
}

// dropFetched lets go of the values fetched more than fetchedFor ago, and
// of the oldest past fetchedMax. While a fetch is under way, only of those
// past fetchedMax: a watch's catch-up may need the values of one fetch
// with those of the next, and trimmed by age before the next came, it
// fetched them again, and the next again, for good (#895).
func (n *node) dropFetched() {
	since := n.now.Add(-fetchedFor)
	if len(n.fetching) > 0 {
		since = time.Time{}
	}
	n.st.trimFetched(since, fetchedMax(n.st.budget))
}

// fetchEntries reads off the loop the records of the let-go entries Raft
// asked for that the page cache lacks (logStorage.Entries, #704), within
// the bytes the storage reserves for them (reserveAway). The loop checks
// and keeps those that still name the same record when they come; Raft
// takes them at its next ask.
func (n *node) fetchEntries() error {
	s := n.storage
	ws := s.reserveAway(n.now)
	if len(ws) == 0 {
		return nil
	}
	w := n.wal
	work := func() func() error {
		for k := range ws {
			ws[k].rec = make([]byte, walEntHdr+int(ws[k].e.n))
			ws[k].read = w.readDurable(ws[k].rec, ws[k].e.off-walEntHdr)
		}
		return func() error { return s.finishFetch(ws, n.now) }
	}
	if n.shell == nil {
		return work()()
	}
	n.shell.offLoop(work)
	return nil
}
