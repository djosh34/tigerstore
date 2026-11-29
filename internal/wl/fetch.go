package wl

import (
	"bytes"
	"fmt"
	"math"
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
// review).
func fetchedMax(budget int64) int64 {
	if budget == 0 {
		return math.MaxInt64
	}
	return budget / 32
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
// turned is set when other ranges' pins turned it away (awaitValues).
type awayRead struct {
	h      handle
	msg    []byte
	st     *store
	pins   []logValue
	turned bool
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

// unpin lets go of the pins of r, a range served or gone, and returns
// the bytes no range pins any more.
func (n *node) unpin(r *awayRead) int64 {
	st := r.st
	if st == nil || st != n.st {
		return 0 // a store installed since holds no pins of r
	}
	freed := int64(0)
	for _, v := range r.pins {
		if st.pins[v.off]--; st.pins[v.off] == 0 {
			delete(st.pins, v.off)
			st.pinnedBytes -= int64(v.len)
			freed += int64(v.len)
		}
	}
	r.pins = nil
	return freed
}

// waitsForFetch reports whether a value r pinned is still being fetched:
// served before it came, r would read its range again only to wait again
// (#913's profile: 1.5 s of the loop's 1.9 s served ranges again, each
// rebuilding its records).
func (n *node) waitsForFetch(r *awayRead) bool {
	if r.st != n.st {
		return false
	}
	for _, v := range r.pins {
		if n.fetching[v.off] {
			return true
		}
	}
	return false
}

// awaitValues has the range of h, msg, wait for the values away, those
// the store found away as it read the range, and fetches them. It pins
// them while the values pinned stay within fetchedMax, the share the
// budget counts; or the range waits unfetched, and is served again as the
// fetches under way end. A range that waits fits one piece (oneShot),
// which fits fetchedMax at every budget, and only other ranges' pins turn
// one away, so the first always gets in. A range served again in
// takeFetched keeps its pins (requeue), each value pinned once.
func (n *node) awaitValues(h handle, msg []byte, away []logValue) {
	st := n.st
	r := awayRead{h: h, msg: bytes.Clone(msg), st: st}
	if q := n.requeue; q != nil {
		if q.st == st {
			r.pins = q.pins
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
	if st.pinnedBytes > own && st.pinnedBytes+need > fetchedMax(st.budget) {
		// Not now: the values it found away are not fetched for it.
		st.away = st.away[:len(st.away)-len(away)]
		r.turned = true
	} else {
		st.pin(add)
		r.pins = append(r.pins, add...)
	}
	n.awayReads = append(n.awayReads, r)
	if !n.reserving {
		n.fetchAway()
	}
}

// fetchAway reads the values the store found away off the loop, but for
// those a fetch under way reads already.
func (n *node) fetchAway() {
	st := n.st
	var vs []logValue
	for _, v := range st.away {
		if !n.fetching[v.off] {
			n.fetching[v.off] = true
			vs = append(vs, v)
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
	n.st.trimFetched(n.now.Add(-fetchedFor), fetchedMax(n.st.budget))
	return nil
}

// serveAwayReads serves the ranges that waited again, those that can go
// on (#913): one with a value it pinned still being fetched waits for it,
// and one that other ranges' pins turned away waits until a range let go
// of pins, or no fetch is under way, as no fetch's end would serve it
// then. Served on every fetch's end, a range read its range again, and
// rebuilt its records, only to wait again. One that waits again keeps
// its pins (awaitValues); the rest were served, or are gone, and let go
// of theirs. The values they found away are fetched together.
func (n *node) serveAwayReads() {
	for len(n.awayReads) > 0 {
		reads := n.awayReads
		n.awayReads = nil
		n.reserving = true
		freed := int64(0)
		var turned []awayRead
		for i := range reads {
			r := &reads[i]
			c, s := n.clientOf(r.h)
			var req rangeReq
			if c == nil || parseRange(r.msg, &req) != nil {
				freed += n.unpin(r)
				continue
			}
			switch {
			case n.waitsForFetch(r):
				n.awayReads = append(n.awayReads, *r)
				continue
			case r.turned:
				turned = append(turned, *r)
				continue
			}
			freed += n.serveAway(c, s, r, &req)
		}
		for i := range turned {
			r := &turned[i]
			c, s := n.clientOf(r.h)
			var req rangeReq
			if c == nil || parseRange(r.msg, &req) != nil {
				n.unpin(r)
				continue
			}
			if freed == 0 && len(n.fetching) > 0 {
				n.awayReads = append(n.awayReads, *r)
				continue
			}
			n.serveAway(c, s, r, &req)
		}
		n.reserving = false
		n.fetchAway()
		if len(n.fetching) > 0 {
			return
		}
	}
}

// serveAway serves r, a range that waited, again, and returns the bytes
// its pins held that no range pins any more: none if it waits again.
func (n *node) serveAway(c *client, s *stream, r *awayRead, req *rangeReq) int64 {
	n.stats.awayServes++
	n.requeue = r
	n.serveRange(c, s, req, r.msg)
	freed := int64(0)
	if n.requeue != nil {
		freed = n.unpin(r) // served: it did not wait again
	}
	n.requeue = nil
	return freed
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

// dropFetched lets go of the values fetched more than fetchedFor ago.
func (n *node) dropFetched() {
	n.st.trimFetched(n.now.Add(-fetchedFor), fetchedMax(n.st.budget))
}
