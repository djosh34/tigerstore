package wl

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/protobuf/proto"
)

// The tests of #739's conditions on C2a, beside the model and the cluster
// tests of partwait.go: the manager's rulings on #739 ask that a client
// can always free the output it holds, that real grpc-go clients sent a
// stream window of 0 mid-connection keep working, and that the read
// half's count of the clients' windows (cwin within cpool) holds across
// top-ups, resets and connection close (TestTheReadHalfModel, and
// TestTheReadHalfCountHoldsAcrossCloses below for the closes).

// waitLeader waits until cli's node takes a Put.
func waitLeader(t *testing.T, cli *clientv3.Client) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := cli.Put(ctx, "/leader", "v")
		cancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// smallWatch opens a gRPC Watch of prefix on conn by hand, keeping
// HTTP/2's initial windows of 64 KiB for the connection and the stream,
// so that the node holds what it has to send past them.
func smallWatch(t *testing.T, conn net.Conn, prefix string) *http2.Framer {
	t.Helper()
	if _, err := conn.Write([]byte(http2.ClientPreface)); err != nil {
		t.Fatal(err)
	}
	fr := http2.NewFramer(conn, conn)
	fr.MaxHeaderListSize = 1 << 20
	fr.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	if err := fr.WriteSettings(); err != nil {
		t.Fatal(err)
	}
	h2Call(t, fr, 1, "/etcdserverpb.Watch/Watch")
	req, err := proto.Marshal(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{
		Key: []byte(prefix), RangeEnd: prefixEnd([]byte(prefix)),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	msg := make([]byte, 5, 5+len(req))
	binary.BigEndian.PutUint32(msg[1:], uint32(len(req)))
	if err := fr.WriteData(1, false, append(msg, req...)); err != nil {
		t.Fatal(err)
	}
	return fr
}

// readData reads fr's frames until it has read want bytes of DATA, and,
// with ack, acknowledges the node's SETTINGS on the way: without, the
// client sends the node nothing. It reports how long the first DATA frame
// took.
func readData(t *testing.T, conn net.Conn, fr *http2.Framer, want int, limit time.Duration, ack bool) time.Duration {
	t.Helper()
	start := time.Now()
	if err := conn.SetReadDeadline(start.Add(limit)); err != nil {
		t.Fatal(err)
	}
	var first time.Duration
	for got := 0; got < want; {
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatalf("after %d of %d bytes of DATA in %v: %v", got, want, time.Since(start), err)
		}
		switch f := f.(type) {
		case *http2.SettingsFrame:
			if ack && !f.IsAck() {
				if err := fr.WriteSettingsAck(); err != nil {
					t.Fatal(err)
				}
			}
		case *http2.DataFrame:
			if got == 0 {
				first = time.Since(start)
			}
			got += len(f.Data())
		}
	}
	return first
}

// stalledPut sends on a connection of its own a Put whose message says it
// is 1 MiB long, and its first 256 KiB, and then sends no more: it holds
// the read half's room for what came. The writes are bounded, as a node
// that does not read the connection leaves them blocked.
func stalledPut(t *testing.T, tc *testCluster) {
	conn, err := dialRaw(tc.endpoints[0], tc.clientTLS())
	if err != nil {
		t.Error(err)
		return
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	fr, err := h2Begin(conn)
	if err != nil {
		return
	}
	h2Call(t, fr, 1, "/etcdserverpb.KV/Put")
	hdr := make([]byte, 5)
	binary.BigEndian.PutUint32(hdr[1:], 1<<20)
	if fr.WriteData(1, false, hdr) != nil {
		return
	}
	part := make([]byte, 16<<10)
	for range 16 {
		if fr.WriteData(1, false, part) != nil {
			return
		}
	}
}

// A client whose streams are starved can still free the output the node
// holds for it: its WINDOW_UPDATE and RST_STREAM frames are taken at once,
// never held behind a turn or the read half (#739's ruling on B:
// "WINDOW_UPDATE, RST_STREAM and reads of its own replies are never held
// behind withheld credit"). Two watchers by hand keep HTTP/2's 64 KiB
// windows; they go idle, so the node takes their buffers back, and then
// 2 MiB of events come for each, which the node holds past their
// windows. Stalled Puts then fill the read half, so that a client with no
// buffers waits in line for them. One watcher opens its windows: the
// node's next DATA must come at once. The other resets its watch: the
// output held for it must go at once. Each frame is sent alone, on a
// cluster of its own, so that one cannot get the other's client read.
func TestAStarvedClientsWindowUpdatesAndResetsAreTakenAtOnce(t *testing.T) {
	t.Run("WINDOW_UPDATE", func(t *testing.T) { starvedFrame(t, false) })
	t.Run("RST_STREAM", func(t *testing.T) { starvedFrame(t, true) })
}

// starvedFrame is a case of TestAStarvedClientsWindowUpdatesAndResetsAreTakenAtOnce:
// the starved watchers' WINDOW_UPDATE, or with reset their RST_STREAM.
func starvedFrame(t *testing.T, reset bool) {
	const budget = 128 << 20
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = budget })
	z := sizeFor(budget)
	cli := tc.rawClient(t, tc.endpoints[0])
	waitLeader(t, cli)

	upd := rawConn(t, tc.endpoints[0], tc.clientTLS())
	updFr := smallWatch(t, upd, "/big/")
	rst := rawConn(t, tc.endpoints[0], tc.clientTLS())
	smallWatch(t, rst, "/big/")
	time.Sleep(time.Second) // both go idle: the node takes their buffers back

	value := strings.Repeat("b", 256<<10)
	for i := range 8 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := cli.Put(ctx, fmt.Sprintf("/big/%d", i), value)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
	}
	// The first watcher reads what its windows let through, sending
	// nothing, and the node holds the rest for both.
	readData(t, upd, updFr, defaultWindow, 10*time.Second, false)
	held := seeNode(loopOf(1)).cout
	t.Logf("the node holds %d KiB of output for its clients", held>>10)
	if held < 2<<20 {
		t.Fatalf("the node holds %d KiB of output, want the watchers' events past their windows", held>>10)
	}

	// Stalled Puts fill the read half.
	hogs := int(z.clientInBufs()/(256<<10)) + 8
	var wg sync.WaitGroup
	for range hogs {
		wg.Go(func() { stalledPut(t, tc) })
	}
	wg.Wait()
	var s nodeSeen
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		s = seeNode(loopOf(1))
		if s.cpool+int64(clientInBuf+clientPtBuf+slotBytes) > z.clientInBufs() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d stalled Puts left the read half at %d of %d", hogs, s.cpool, z.clientInBufs())
		}
	}
	t.Logf("%d stalled Puts: the read half holds %d of %d, %d turns", hogs, s.cpool, z.clientInBufs(), s.turns)
	// Both watchers hold output and no buffers: a frame of theirs needs
	// buffers before the node reads it, and the read half has none.
	starved := func() (holding, unread int) {
		got := make(chan [2]int, 1)
		loopOf(1).post(func() error {
			var r [2]int
			for _, x := range loopOf(1).n.socks {
				if c, ok := x.(*client); ok && !c.dead && len(c.flow.held) > 0 {
					r[0]++
					if c.in == nil {
						r[1]++
					}
				}
			}
			got <- r
			return nil
		})
		r := <-got
		return r[0], r[1]
	}
	if holding, unread := starved(); holding != 2 || unread != 2 {
		t.Fatalf("%d clients hold output, %d of them with no buffers; want both watchers, with none", holding, unread)
	}

	if reset {
		// The second watcher resets its watch: what the node holds for it
		// goes at once.
		before := seeNode(loopOf(1)).cout
		if err := http2.NewFramer(rst, rst).WriteRSTStream(1, http2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		for before-seeNode(loopOf(1)).cout < 1<<20 {
			if time.Since(start) > 30*time.Second {
				t.Fatal("the reset watcher's output stayed 30 s")
			}
			time.Sleep(time.Millisecond)
		}
		freed := time.Since(start)
		t.Logf("the starved watcher's RST_STREAM freed its output in %v", freed)
		if freed > time.Second {
			t.Fatalf("a starved client's RST_STREAM was held: its output went %v after it, want within 1 s", freed)
		}
		return
	}
	// The first watcher opens its windows: the node's next DATA comes at
	// once.
	if err := updFr.WriteWindowUpdate(0, 8<<20); err != nil {
		t.Fatal(err)
	}
	if err := updFr.WriteWindowUpdate(1, 8<<20); err != nil {
		t.Fatal(err)
	}
	took := readData(t, upd, updFr, 1, 30*time.Second, true)
	t.Logf("the starved watcher's WINDOW_UPDATE brought DATA in %v", took)
	if took > time.Second {
		t.Fatalf("a starved client's WINDOW_UPDATE was held: the node's next DATA came %v after it, want within 1 s", took)
	}
}

// A real grpc-go client that the node sends SETTINGS_INITIAL_WINDOW_SIZE
// 0 in the middle of its connection, with streams in flight, as a turn
// sends its client (takeTurn, partwait.go), goes on: the DATA it sent
// before it took the SETTINGS in is not past its window, and once the
// node gives the initial window back its calls finish, with no
// connection error. Eight Puts of 1 MiB are in flight on one clientv3
// connection when the node's loop sends the 0; the window comes back
// 200 ms later.
func TestARealClientSentAWindowOfZeroMidConnectionGoesOn(t *testing.T) {
	const budget = 1 << 30
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = budget })
	cli := tc.rawClient(t, tc.endpoints[0])
	waitLeader(t, cli)
	value := strings.Repeat("z", 1<<20)
	const puts = 8
	errs := make(chan error, puts)
	var wg sync.WaitGroup
	for i := range puts {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			_, err := cli.Put(ctx, fmt.Sprintf("/zero/%d", i), value)
			errs <- err
		})
	}
	// The window goes to 0 once the connection has a request in part.
	var sent, inFlight int64
	for deadline := time.Now().Add(10 * time.Second); sent == 0; {
		got := make(chan [2]int64, 1)
		loopOf(1).post(func() error {
			var r [2]int64
			for _, x := range loopOf(1).n.socks {
				if c, ok := x.(*client); ok && !c.dead && c.partial > 0 {
					r[1] = c.partial
					c.initialWindow(0)
					r[0] = 1
					break
				}
			}
			got <- r
			return nil
		})
		r := <-got
		sent, inFlight = r[0], r[1]
		if sent == 0 {
			if time.Now().After(deadline) {
				t.Fatal("no Put was in flight to send the window of 0 under")
			}
			time.Sleep(time.Millisecond)
		}
	}
	time.Sleep(200 * time.Millisecond)
	loopOf(1).post(func() error {
		for _, x := range loopOf(1).n.socks {
			if c, ok := x.(*client); ok && !c.dead {
				c.initialWindow(streamWindow)
			}
		}
		return nil
	})
	wg.Wait()
	close(errs)
	failed := 0
	for err := range errs {
		if err != nil {
			failed++
			t.Error(err)
		}
	}
	t.Logf("SETTINGS_INITIAL_WINDOW_SIZE 0 sent with %d KiB of requests in part; %d of %d Puts failed", inFlight>>10, failed, puts)
	// The connection is the same one, and still works.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := cli.Get(ctx, "/zero/0"); err != nil {
		t.Fatalf("the connection after the window of 0: %v", err)
	}
}

// The read half's count holds across connection close too: the model of
// TestTheReadHalfModel, with clients that close their connections at
// random, mid-request, mid-turn and while they wait in line. After every
// step the read half holds exactly what the open clients hold, their
// windows (cwin) and buffers and requests in part, within its half and
// the turn's room (readHalfModel.check), so a close gives back all that
// the client held, and no slip in the count can later make a correct
// client's DATA a FLOW_CONTROL_ERROR. TestTheReadHalfModel's clients
// never close.
func TestTheReadHalfCountHoldsAcrossCloses(t *testing.T) {
	for seed := uint64(1); seed <= 24; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) { runReadHalfModelWithCloses(t, seed) })
	}
}

func runReadHalfModelWithCloses(t *testing.T, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, seed^0x636c6f736573))
	n, _ := testNode(t)
	n.now = time.Unix(1_700_000_000, 0)
	budgets := []int64{128 << 20, 256 << 20, 1 << 30}
	n.sizes, n.maxStreams = sizeFor(budgets[rng.IntN(len(budgets))]), defaultMaxStreams
	n.sideReqs, n.sideCalls = map[handle][]byte{}, nil
	m := &readHalfModel{t: t, rng: rng, n: n, l: &loop{n: n}}
	k := 3 + rng.IntN(9)
	for i := range k {
		c := newClient(&handoff{fd: -1, plain: true}, n)
		c.idx, c.gen = i, 1
		n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
		n.clients++
		mc := &mClient{c: c, byID: map[uint32]*mStream{}, nextID: 1, connWin: initialWindow, init: 65535}
		mc.enc = hpack.NewEncoder(&mc.encBuf)
		mc.dec = hpack.NewDecoder(4096, func(f hpack.HeaderField) {
			if f.Name == "grpc-status" {
				mc.status = f.Value
			}
		})
		mc.outbox = append(mc.outbox, clientPreface...)
		mc.outbox = appendFrame(mc.outbox, frSettings, 0, 0, nil)
		m.clients = append(m.clients, mc)
	}
	n.connOut = n.sizes.connOut(1)
	closes, inTurn, inLine := 0, 0, 0
	steps := 3000 + rng.IntN(3000)
	for m.steps = 0; m.steps < steps; m.steps++ {
		m.step(true)
		for _, mc := range m.clients {
			if c := mc.c; c.dead && (c.in != nil || c.slots != nil || c.partial != 0 || cap(c.block) != 0 || len(c.over) != 0) {
				m.dump()
				t.Fatalf("seed %d, step %d: closed client %d holds room again: in %v slots %v partial %d block %d over %d", seed, m.steps, c.idx, c.in != nil, c.slots != nil, c.partial, cap(c.block), len(c.over))
			}
		}
		// About one close in 300 steps, of a client still open, never the
		// last one.
		if rng.IntN(300) != 0 || closes >= k-1 {
			continue
		}
		mc := m.clients[rng.IntN(len(m.clients))]
		c := mc.c
		if c.dead {
			continue
		}
		if n.inTurn == c {
			inTurn++
		}
		if c.starved {
			inLine++
		}
		// What the closed client holds, as readHalfModel.check counts it,
		// is what its close must give back.
		var held int64
		if c.in != nil {
			held += int64(cap(c.in)+cap(c.pt)) + c.heldWindow()
		}
		if c.slots != nil {
			held += int64(slotBytes)
		}
		held += c.partial + int64(cap(c.block)) + int64(len(c.over)*streamBytes)
		desc := fmt.Sprintf("in %v window %d partial %d block %d over %d slots %v frozen %v cold %v starved %v turn %v",
			c.in != nil, c.heldWindow(), c.partial, cap(c.block), len(c.over), c.slots != nil, c.frozen, c.cold, c.starved, n.inTurn == c)
		before := n.cpool
		m.l.closeSock(c.idx)
		m.l.endTurn()
		if gave := before - n.cpool; gave != held {
			m.dump()
			t.Fatalf("seed %d, step %d: a close gave back %d of the %d its client held (%s)", seed, m.steps, gave, held, desc)
		}
		closes++
		// The closed client sends no more, and its calls are gone; nothing
		// of it is read again, as the loop reads no closed socket (the
		// model reads a client while its bytes are not all read).
		mc.streams, mc.byID, mc.outbox = nil, map[uint32]*mStream{}, nil
		c.pw = c.pr
		mc.stalled, mc.stallEnd = true, n.now.Add(1000*time.Hour)
		m.check()
	}
	t.Logf("seed %d: %d clients, %d closed (%d in turn, %d in line), %d turns", seed, k, closes, inTurn, inLine, n.stats.partTurns)
}
