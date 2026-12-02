package wl

import (
	"crypto/tls"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Heartbeats go with the appends unless an append to the peer went
// unanswered for a tick (#715); their answers go back on the connection
// they came on; votes always go on the connection of their own. The
// ReadIndex rounds are heartbeats, and a connection of their own cost a
// write and a read each per follower (#689, "0 ms: the bisect").
func TestHeartbeatsTakeTheirOwnConnectionOnlyBehindASlowAppend(t *testing.T) {
	n, _ := testNode(t)
	n.now = time.Now()
	n.peersOut = map[uint64]*peerOut{}
	p := &peerOut{peer: 2}
	n.peersOut[2] = p
	msg := func(typ pb.MessageType) *pb.Message { return &pb.Message{Type: typ.Enum(), To: new(uint64(2))} }
	lane := func(m *pb.Message) string {
		if n.onBeats(m, p) {
			return "its own"
		}
		return "the appends'"
	}
	check := func(what string, m *pb.Message, want string) {
		t.Helper()
		if got := lane(m); got != want {
			t.Fatalf("%s goes on %s connection, want %s", what, got, want)
		}
	}
	check("a heartbeat with no append waiting", msg(pb.MsgHeartbeat), "the appends'")
	for _, typ := range []pb.MessageType{pb.MsgPreVote, pb.MsgPreVoteResp, pb.MsgVote, pb.MsgVoteResp} {
		check(typ.String(), msg(typ), "its own")
	}
	check("an append", msg(pb.MsgApp), "the appends'")

	// sendPeer notes when an append went out unanswered.
	p.appSince = n.now.Add(-tickEvery / 2)
	check("a heartbeat behind an append half a tick old", msg(pb.MsgHeartbeat), "the appends'")
	p.appSince = n.now.Add(-tickEvery)
	check("a heartbeat behind an append a tick old", msg(pb.MsgHeartbeat), "its own")
	n.noteLanes(&peerIn{from: 2}, &pb.Message{Type: pb.MsgAppResp.Enum(), From: new(uint64(2))})
	if !p.appSince.IsZero() {
		t.Fatal("the peer's answer to its appends left them waiting")
	}
	check("a heartbeat once the appends were answered", msg(pb.MsgHeartbeat), "the appends'")

	check("the answer to a heartbeat that came with the appends", msg(pb.MsgHeartbeatResp), "the appends'")
	n.noteLanes(&peerIn{from: 2, beat: true}, &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(2))})
	check("the answer to a heartbeat that came on its own connection", msg(pb.MsgHeartbeatResp), "its own")
	n.noteLanes(&peerIn{from: 2}, &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(2))})
	check("the answer to the next, with the appends", msg(pb.MsgHeartbeatResp), "the appends'")
}

// Behind a message held for a batch it names, a heartbeat is stepped at
// once, as on its own connection, and so is a batch; any other message
// keeps its order and waits. A follower whose disk had stalled held its
// leader's heartbeats behind such appends past an election timeout
// (TestWLStalledLeaderIsReplaced, seed 1, on 3489fdd1).
func TestAHeartbeatPassesMessagesHeldBeforeIt(t *testing.T) {
	frame := func(typ byte, n int) []byte {
		f := make([]byte, n)
		f[0] = typ
		return f
	}
	for _, c := range []struct {
		what  string
		f     []byte
		waits bool
	}{
		{"a heartbeat", frame(byte(pb.MsgHeartbeat), msgHdr+4), false},
		{"a batch", frame(frameBatch, batchFrameHdr+8), false},
		{"an append", frame(byte(pb.MsgApp), msgHdr+4), true},
		{"a heartbeat's answer", frame(byte(pb.MsgHeartbeatResp), msgHdr+4), true},
		{"an append's answer", frame(byte(pb.MsgAppResp), msgHdr+4), true},
		{"a request to carry batches", []byte{frameCarry}, true},
	} {
		if got := waitsBehindHeld(c.f); got != c.waits {
			t.Errorf("%s waits behind a held message: %v, want %v", c.what, got, c.waits)
		}
	}
}

// appendTo is an append to peer 2 at term, after index prev, of the
// entries from prev+1 to last.
func appendTo(term, prev, last uint64) *pb.Message {
	m := &pb.Message{Type: pb.MsgApp.Enum(), To: new(uint64(2)), Term: new(term), Index: new(prev)}
	for i := prev + 1; i <= last; i++ {
		m.Entries = append(m.Entries, &pb.Entry{Index: new(i), Term: new(term)})
	}
	return m
}

// appAnswer is peer 2's answer to an append at term, up to index.
func appAnswer(term, index uint64, reject bool) *pb.Message {
	return &pb.Message{Type: pb.MsgAppResp.Enum(), From: new(uint64(2)), Term: new(term), Index: new(index), Reject: new(reject)}
}

// heldLane is a node and its peer 2 for the held appends' tests, on a
// socket that writes nothing yet: sent(m) sends append m through
// sendPeer, and fails if it was held.
func heldLane(t *testing.T) (*node, *peerOut, func(m *pb.Message)) {
	t.Helper()
	wr, err := newDir(tls.TLS_AES_128_GCM_SHA256, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	n, _ := testNode(t)
	n.now = time.Now()
	p := &peerOut{sock: *newSock(&handoff{fd: -1, wr: wr}, &counters{}), peer: 2}
	n.peersOut = map[uint64]*peerOut{2: p}
	sent := func(m *pb.Message) {
		t.Helper()
		before := len(p.out)
		n.sendPeer(m)
		if len(p.out) == before {
			t.Fatalf("an append after %d to %d was held", m.GetIndex(), m.GetEntries()[len(m.GetEntries())-1].GetIndex())
		}
	}
	return n, p, sent
}

// heartbeat is a heartbeat to peer 2.
var heartbeat = &pb.Message{Type: pb.MsgHeartbeat.Enum(), To: new(uint64(2))}

// An answer to the first of two appends still on their way keeps the
// heartbeats off the appends' connection: Raft resends the rest, which is
// held, and with nothing else sent no append marked the lane again. The
// next heartbeat went behind the second append's bytes (#960's Astra
// review).
func TestAPartialAnswerKeepsTheHeartbeatsOffTheAppends(t *testing.T) {
	n, p, sent := heldLane(t)
	sent(appendTo(2, 1, 2)) // A
	sent(appendTo(2, 1, 3)) // A and B, as Raft sends at a heartbeat answer
	n.noteLanes(&peerIn{from: 2}, appAnswer(2, 2, false))
	if !p.holds(appendTo(2, 2, 3), false, n.now) {
		t.Fatal("with A and B still in the buffer, a resend of B was not held")
	}
	// No other answer comes for a tick.
	n.now = n.now.Add(tickEvery)
	if !n.onBeats(heartbeat, p) {
		t.Fatal("with B unanswered a tick after the last answer and its resend held, a heartbeat goes behind it on the appends' connection")
	}
}

// Under steady replication some append is always on its way, and the
// follower answers them in turn: the heartbeats stay with the appends,
// as the ReadIndex rounds' cost asks (#689), and go on their own
// connection only once an append went unanswered a tick since the last
// answer. Kept on their own until every append was answered, every
// heartbeat of a loaded leader went there a tick after it started (#960's
// Opus review).
func TestAnswersInTurnKeepTheHeartbeatsWithTheAppends(t *testing.T) {
	n, p, sent := heldLane(t)
	sent(appendTo(2, 1, 2))
	for i := uint64(2); i < 6; i++ {
		n.now = n.now.Add(tickEvery / 2)
		sent(appendTo(2, i, i+1))
		n.noteLanes(&peerIn{from: 2}, appAnswer(2, i, false))
		if n.onBeats(heartbeat, p) {
			t.Fatalf("with the appends answered in turn, %s in, a heartbeat goes on its own connection", time.Duration(i-1)*tickEvery/2)
		}
	}
	n.now = n.now.Add(tickEvery)
	if !n.onBeats(heartbeat, p) {
		t.Fatal("with an append unanswered a tick after the last answer, a heartbeat goes with the appends")
	}
}

// An answer inside an append that left the buffer means the follower kept
// only that much of it, as one with no room trims it (followerDrops): the
// rest is not on its way, and Raft's resend of it goes at once (#960's
// Astra review). Held, it waited an election timeout.
func TestAnAnswerInsideAnAppendLetsItsRestGo(t *testing.T) {
	n, p, sent := heldLane(t)
	sent(appendTo(3, 1, 3)) // A and B in one append
	written(n, p)
	n.noteLanes(&peerIn{from: 2}, appAnswer(3, 2, false))
	if p.holds(appendTo(3, 2, 3), false, n.now) {
		t.Fatal("the follower kept A of an append of A and B, and the resend of B was held")
	}
}

// An answer from an earlier term, delayed, ends nothing: Raft ignores it,
// and taken as a rejection it let a copy of the append still in the
// buffer go again (#960's Astra review).
func TestAnOlderTermsAnswerEndsNoHeldAppend(t *testing.T) {
	n, p, sent := heldLane(t)
	sent(appendTo(3, 1, 3))
	n.noteLanes(&peerIn{from: 2}, appAnswer(2, 1, true))
	if !p.holds(appendTo(3, 1, 3), false, n.now) {
		t.Fatal("a rejection from term 2 ended the appends of term 3 still in the buffer")
	}
	n.now = n.now.Add(tickEvery)
	if !n.onBeats(heartbeat, p) {
		t.Fatal("a rejection from term 2 put the heartbeats back behind term 3's appends")
	}
}

// written marks p's buffer as all taken by the socket at n.now, as the
// loop's flush does.
func written(n *node, p *peerOut) {
	p.written += uint64(len(p.out) - p.ow)
	p.out, p.ow = p.out[:0], 0
	p.flushed(n.now)
}

// A peer whose answers came fast gets no hold once the bytes left the
// buffer, beyond the little they take at its rate: a resend of an append
// it has not answered goes, as one lost on the way needs. Held for an
// election timeout from the first resend whatever the link, the resend of
// a probe dropped on a fast link waited 100 ms, and two runs went on to
// fail on other bugs (TestScenarios seeds 99 and 843, #960's rulings).
func TestAFastPeerGetsNoHoldOnceTheBytesLeft(t *testing.T) {
	n, p, sent := heldLane(t)
	sent(appendTo(2, 1, 2))
	written(n, p)
	n.now = n.now.Add(time.Millisecond)
	n.noteLanes(&peerIn{from: 2}, appAnswer(2, 2, false))
	sent(appendTo(2, 2, 3))
	written(n, p)
	n.now = n.now.Add(20 * time.Millisecond)
	if p.holds(appendTo(2, 2, 3), false, n.now) {
		t.Fatal("with the last append answered 1 ms after it left the buffer, a resend 20 ms after the next left was held")
	}
}

// A peer whose answers came slowly keeps its window once the bytes left
// the buffer, as long as they take at its rate, at most an election
// timeout, counted from when they left: copies on a slow link queue
// behind each other (#770, #851).
func TestASlowPeerKeepsItsWindowFromTheWrite(t *testing.T) {
	n, p, sent := heldLane(t)
	sent(appendTo(2, 1, 2))
	written(n, p)
	n.now = n.now.Add(10 * time.Second)
	n.noteLanes(&peerIn{from: 2}, appAnswer(2, 2, false))
	sent(appendTo(2, 2, 3))
	written(n, p)
	wrote := n.now
	n.now = wrote.Add(100 * time.Millisecond)
	if !p.holds(appendTo(2, 2, 3), false, n.now) {
		t.Fatal("with the last append answered 10 s after it left the buffer, a resend 100 ms after the next left went")
	}
	n.now = wrote.Add(electionTicks*tickEvery + time.Millisecond)
	if p.holds(appendTo(2, 2, 3), false, n.now) {
		t.Fatal("a resend past an election timeout from when the append left the buffer was held")
	}
}

// With no append answered whole yet, a held append's bytes count as on
// their way for an election timeout from when they left the buffer, and
// no longer: nothing tells a slow link from a fast one before an answer,
// and a member's first probes are #770's case (#960's ruling (d1)).
func TestAnUnmeasuredPeerHoldsForAnElectionTimeoutFromTheWrite(t *testing.T) {
	n, p, sent := heldLane(t)
	sent(appendTo(2, 1, 3))
	if !p.holds(appendTo(2, 1, 3), false, n.now) {
		t.Fatal("a resend while the append is still in the buffer went")
	}
	written(n, p)
	wrote := n.now
	n.now = wrote.Add(electionTicks*tickEvery - time.Millisecond)
	if !p.holds(appendTo(2, 1, 3), false, n.now) {
		t.Fatal("with no rate measured, a resend within an election timeout of the write went")
	}
	n.now = wrote.Add(electionTicks*tickEvery + time.Millisecond)
	if p.holds(appendTo(2, 1, 3), false, n.now) {
		t.Fatal("with no rate measured, a resend past an election timeout from the write was held")
	}
}

// appendOfSize is appendTo with its entries' data size bytes in all.
func appendOfSize(term, prev, last uint64, size int) *pb.Message {
	m := appendTo(term, prev, last)
	m.Entries[len(m.Entries)-1].Data = make([]byte, size)
	return m
}

// An answer is measured against the append it answers, the first sent of
// its entries, not a copy sent later: timed from the copy's write, a link
// that took a second for 256 KiB read at 262 MB a second, and the next
// probe's copies went at once (#960's Opus review of (d1)).
func TestACopysAnswerMeasuresTheFirstAppend(t *testing.T) {
	n, p, sent := heldLane(t)
	sent(appendOfSize(2, 1, 2, 256<<10))
	written(n, p)
	n.now = n.now.Add(electionTicks*tickEvery + time.Millisecond)
	sent(appendOfSize(2, 1, 2, 256<<10)) // the copy, past the unmeasured window
	written(n, p)
	n.now = n.now.Add(time.Millisecond)
	n.noteLanes(&peerIn{from: 2}, appAnswer(2, 2, false))
	sent(appendOfSize(2, 2, 3, 256<<10))
	written(n, p)
	n.now = n.now.Add(20 * time.Millisecond)
	if !p.holds(appendOfSize(2, 2, 3, 256<<10), false, n.now) {
		t.Fatal("after 256 KiB took a second to be answered, a resend 20 ms after the next 256 KiB left the buffer went")
	}
}

// A small append answered fast says how long the link takes, not that a
// large one takes as many times longer as it is larger: the answer is
// mostly the round trip. A resend of a large append on that link waits
// no longer than the largest append answered took (#960's Opus review of
// (d1)). Scaled up, a 512 KiB resend on a fast link was held a second,
// as seeds 99 and 843's holds were.
func TestASmallAnswerDoesNotHoldALargeResendLong(t *testing.T) {
	n, p, sent := heldLane(t)
	sent(appendTo(2, 1, 2))
	written(n, p)
	n.now = n.now.Add(2 * time.Millisecond)
	n.noteLanes(&peerIn{from: 2}, appAnswer(2, 2, false))
	sent(appendOfSize(2, 2, 3, 512<<10))
	written(n, p)
	n.now = n.now.Add(200 * time.Millisecond)
	if p.holds(appendOfSize(2, 2, 3, 512<<10), false, n.now) {
		t.Fatal("after a small append answered in 2 ms, a resend of 512 KiB 200 ms after it left the buffer was held")
	}
}

// The measured rate sizes the window: an append as large as one answered
// 50 ms after it left waits about that long, held at 30 ms and gone at 70
// (#960's Opus review of (d1)).
func TestTheMeasuredRateSizesTheWindow(t *testing.T) {
	n, p, sent := heldLane(t)
	sent(appendOfSize(2, 1, 2, 64<<10))
	written(n, p)
	n.now = n.now.Add(50 * time.Millisecond)
	n.noteLanes(&peerIn{from: 2}, appAnswer(2, 2, false))
	sent(appendOfSize(2, 2, 3, 64<<10))
	written(n, p)
	wrote := n.now
	if !p.holds(appendOfSize(2, 2, 3, 64<<10), false, wrote.Add(30*time.Millisecond)) {
		t.Fatal("a resend 30 ms after an append as large as one answered in 50 ms went")
	}
	if p.holds(appendOfSize(2, 2, 3, 64<<10), false, wrote.Add(70*time.Millisecond)) {
		t.Fatal("a resend 70 ms after an append as large as one answered in 50 ms was held")
	}
}
