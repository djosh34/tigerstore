package wl

import "encoding/binary"

// The read half of the client buffers (sizes.clientInBufs) is shared out
// with HTTP/2's flow control: a client sends DATA only within its
// connection's window (client.cwin), and the node gives window only with
// room of the read half for it. The window counts in the read half
// (node.cpool) while its client reads, with its buffers; a DATA frame
// moves its bytes out of the window, into a request in part or, once the
// message is whole, out of the read half, so it never adds to cpool. A
// client that sends past its window breaks its connection with
// FLOW_CONTROL_ERROR (RFC 9113 §6.9.1). Before, a part that found the
// read half full stopped the reading of its whole connection, with the
// client's WINDOW_UPDATEs, resets and pings behind it (#735, #739).
//
// Window is given by demand, as a WINDOW_UPDATE once half of HTTP/2's
// initial window is due (giveCredit): a client is topped up to that
// initial window, 64 KiB, for requests it has not started, and to the
// rest of each request it holds in part, as its gRPC prefix says
// (client.rest), within the connection's share (node.connIn). Window can
// never be taken back (RFC 9113 §6.9), so a client given a share's worth
// that it did not send, a busy one that never goes idle, kept the read
// half from others for good; given so, it keeps at most 64 KiB it may
// not need. With plenty of room nothing waits. When the read half has
// no room for a top-up, the client waits in line for it (node.waiting,
// loop.serveWaiting) with the clients that wait for their buffers, while
// it goes on sending within the window it holds and the node goes on
// reading it; nothing is refused for want of room.
//
// Waiting clients hold what they hold, requests in part among it: if
// every one that holds the read half waited for more, none would go on.
// So the first in line that finds no room takes the turn (node.inTurn),
// with room of the reserve (#727) for its credit: while it holds the
// turn, the read half may hold that much past what it held when it took
// it (node.turnLimit), for its client alone, and past what it takes with
// no check of its room meanwhile (node.looseGrown: a new connection's
// handshake leftovers, a read buffer grown for a frame, a header block).
// The turn ends once its client holds no request in part and waits for
// no credit, or the read half is back within its half. Window it was
// given stays its own until it sends in it or goes idle, so the room of
// the reserve the read half is still past its half by stays lent
// (lendBack) until the read half comes back within it.
//
// A turn lasts requestTimeout at most: then the requests its client still
// holds in part are refused, as etcd refuses too many requests, so a
// client that stops sending does not hold the reserve for good. A client
// that keeps starting requests in its turn keeps it that long (#739).

// roomFor reports whether the client buffers have room for client c to
// hold k more: within the read half, or within the turn's limit for the
// turn's client.
func (n *node) roomFor(c *client, k int64) bool {
	return n.cpool+k <= n.sizes.clientInBufs() || n.inTurn == c && n.cpool+k <= n.turnLimit+n.looseGrown-n.turnLoose
}

// creditDue is the window client c lacks of HTTP/2's initial window and
// the rest of its requests in part, or 0 while it lacks less than half
// the initial window.
func (n *node) creditDue(c *client) int64 {
	k := initialWindow + min(c.rest, n.connIn) - c.cwin
	if k < initialWindow/2 {
		return 0
	}
	return k
}

// restOf is what a stream that holds buf of a request in part has yet to
// send of it: the rest of its message, or of its 5-byte gRPC prefix
// while that is not whole.
func restOf(buf []byte) int64 {
	switch {
	case len(buf) == 0:
		return 0
	case len(buf) < 5:
		return int64(5 - len(buf))
	}
	return int64(5+binary.BigEndian.Uint32(buf[1:5])) - int64(len(buf))
}

// giveWindow gives c k more of its connection's window, with room the
// caller found.
func (c *client) giveWindow(k int64) {
	b := c.frame(9 + 4)
	putFrameHeader(b, 4, frWindowUpdate, 0, 0)
	binary.BigEndian.PutUint32(b[9:], uint32(k))
	c.cwin += k
	c.grow(int(k))
	c.node.markDirty(&c.sock)
}

// giveCredit runs after each read of client c: it tops c's window up if
// the read half has room and none waits before it, and otherwise has it
// wait in line for that.
func (n *node) giveCredit(c *client) {
	if c.dead || c.in == nil || c.creditNeed != 0 {
		return
	}
	k := n.creditDue(c)
	if k == 0 {
		return
	}
	if len(n.waiting) == 0 && n.roomFor(c, k) {
		c.giveWindow(k)
		return
	}
	c.creditNeed = k
	c.linePass = n.waitPass
	n.waiting = append(n.waiting, c)
	n.stats.partsWaited++
}

// serveCredit gives c, which waits in line for credit, the window it
// lacks if the read half has room for it, or what its turn has room for;
// it reports whether c was served.
func (n *node) serveCredit(c *client) bool {
	k := n.creditDue(c)
	if k > 0 && !n.roomFor(c, k) {
		if n.inTurn != c {
			return false
		}
		k = min(k, n.turnLimit+n.looseGrown-n.turnLoose-n.cpool)
		if k <= 0 {
			return false
		}
	}
	if k > 0 {
		c.giveWindow(k)
	}
	c.creditNeed = 0
	return true
}

// takeTurn gives c, the first in line for credit, the turn when the read
// half has no room for it and the reserve has room for its credit,
// unless another holds it. The room the read half is past its half by,
// which an earlier turn lent, stays with the new one.
func (n *node) takeTurn(c *client) {
	in := n.sizes.clientInBufs()
	if n.inTurn != nil || n.cpool+c.creditNeed <= in {
		return
	}
	over := max(n.cpool-in, 0)
	room := min(initialWindow+min(c.rest, n.connIn), n.sizes.reserve())
	if n.reserved-n.turnRoom+over+room > n.sizes.reserve() {
		return
	}
	n.reserved += over + room - n.turnRoom
	n.inTurn, n.turnRoom, n.turnLimit, n.turnLoose, n.turnAt = c, over+room, max(n.cpool, in)+room, n.looseGrown, n.now
}

// endTurn ends the turn of a client that closed, that holds no request in
// part and waits for no credit, or that finds the read half back within
// its half; or that held it requestTimeout, whose requests in part are
// refused. The room of the reserve the read half is still past its half
// by stays lent (lendBack).
func (l *loop) endTurn() {
	n := l.n
	c := n.inTurn
	if c != nil {
		late := !c.dead && n.now.Sub(n.turnAt) >= requestTimeout
		if !c.dead && !late && (c.creditNeed != 0 || c.partial > 0 && n.cpool > n.sizes.clientInBufs()) {
			return
		}
		n.inTurn, n.turnLimit = nil, 0
		if late {
			c.eachStream(func(s *stream) {
				if s.counted > 0 {
					n.reject(c, s, errTooManyRequests)
				}
			})
		}
	}
	n.lendBack()
}

// lendBack gives the reserve back the room the read half no longer takes
// past its half, once no turn holds it; the ranges and replies that wait
// for the reserve take it first.
func (n *node) lendBack() {
	if n.inTurn != nil || n.turnRoom == 0 {
		return
	}
	over := max(n.cpool-n.sizes.clientInBufs(), 0)
	if over >= n.turnRoom {
		return
	}
	n.reserved -= n.turnRoom - over
	n.turnRoom = over
	n.roomFreed = n.roomFreed || len(n.roomWait) > 0 || len(n.heldReplies) > 0
	n.roomShort = false
	n.serveRoomWait()
}

// eachStream calls f for each open stream of c.
func (c *client) eachStream(f func(*stream)) {
	for i := range c.slots {
		if c.slots[i].open {
			f(&c.slots[i])
		}
	}
	for _, s := range c.over {
		f(s)
	}
}
