package wl

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/protobuf/proto"
)

// A client that reads its watch slowly holds the node's memory within the
// client buffers (#696's failure on a client connection): while its socket
// takes nothing, its send buffer stays within the connection's share,
// and the node reads nothing more of it. Once it reads, its watch catches
// up and gets every event, in order. Without the bound, the node's send
// buffer to it took every event written.
func TestASlowWatcherStaysWithinItsShare(t *testing.T) {
	const budget = 256 << 20
	loopOf := watchLoops(t)
	tc := newTestClusterWith(t, func(tc *testCluster) { tc.budget = budget })
	cli := tc.client(t)

	// The slow client: a watch of /slow/ on node 1, read by no one.
	conn := rawConn(t, tc.endpoints[0], tc.clientTLS())
	startSlowWatch(t, conn, "/slow/")
	time.Sleep(500 * time.Millisecond) // the watch is created

	const puts, size = 768, 64 << 10 // 48 MiB of events
	val := string(bytes.Repeat([]byte("v"), size))
	for i := range puts {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := cli.Put(ctx, fmt.Sprintf("/slow/%04d", i), val)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(time.Second) // node 1 applied them

	s := seeNode(loopOf(1))
	z := sizeFor(budget)
	// Every client within its share, one reply over it (a watch response
	// of up to the request limit), and a send buffer's slack of a record.
	limit := z.clientBufs() + int64(s.clients)*maxMsg + 4*outBuf
	t.Logf("clients %d, share %d MiB; send buffers %d MiB, held for windows %d MiB; limit %d MiB",
		s.clients, s.connOut>>20, s.m.sockOut>>20, s.m.clientHeld>>20, limit>>20)
	if s.m.sockOut+s.m.clientHeld > limit {
		t.Fatalf("the send buffers hold %d MiB for %d MiB of events to a client that reads nothing; the bound is %d MiB",
			(s.m.sockOut+s.m.clientHeld)>>20, puts*size>>20, limit>>20)
	}

	// The client reads: its watch gets every put, in order.
	revs := readWatch(t, conn, puts)
	for i := 1; i < len(revs); i++ {
		if revs[i] != revs[i-1]+1 {
			t.Fatalf("event %d at revision %d after %d", i, revs[i], revs[i-1])
		}
	}
}

// Many idle client connections hold no buffers: 2,000 at the bench's
// 3 GiB, each of which sent its preface and settings, give their buffers
// back once idle, and the client pool holds next to nothing.
func TestManyIdleClientsHoldNoBuffers(t *testing.T) {
	const budget, clients = 3 << 30, 2000
	loopOf := watchLoops(t)
	tc := newTestClusterWith(t, func(tc *testCluster) { tc.budget = budget })
	for range clients {
		h2Start(t, rawConn(t, tc.endpoints[0], tc.clientTLS()))
	}
	time.Sleep(time.Second) // a few ticks: every client idle since the last
	s := seeNode(loopOf(1))
	z := sizeFor(budget)
	t.Logf("%d connections: the node holds %d clients, %d with buffers, %d KiB of the client pool's %d MiB; sockets in %d KiB out %d KiB",
		clients, s.clients, s.active, s.cpool>>10, z.clientPool>>20, s.m.sockIn>>10, s.m.sockOut>>10)
	if s.clients < clients {
		t.Fatalf("the node holds %d of %d client connections", s.clients, clients)
	}
	// Each idle client holds idleConn at most outside the pool
	// (TestAnIdleClientHoldsNoBuffers); in it, nothing.
	if s.active != 0 || s.cpool != 0 || s.cout != 0 {
		t.Fatalf("%d idle clients hold buffers, %d KiB of the client pool and %d KiB to send", s.active, s.cpool>>10, s.cout>>10)
	}
}

// An idle client connection holds no buffer and at most idleConn: its
// client, HPACK decoder with its table full, header cache full, and flow
// state.
func TestAnIdleClientHoldsNoBuffers(t *testing.T) {
	n, _ := testNode(t)
	const k = 1000
	cs := make([]*client, k)
	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)
	// Each at its fullest: an HPACK table of 4,096 bytes, and the
	// header cache full of blocks as long as it takes.
	var hb bytes.Buffer
	enc := hpack.NewEncoder(&hb)
	for i := range 64 {
		if err := enc.WriteField(hpack.HeaderField{Name: fmt.Sprintf("x-%02d", i), Value: strings.Repeat("v", 64)}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range cs {
		c := newClient(&handoff{fd: -1}, n)
		if _, err := c.dec.Write(hb.Bytes()); err != nil {
			t.Fatal(err)
		}
		for j := range hdrCacheMax {
			c.hdrCache[fmt.Sprintf("%0*d", hdrCacheBlock, j)] = hdrInfo{}
		}
		cs[i] = c
	}
	runtime.GC()
	runtime.ReadMemStats(&m1)
	per := int64(m1.HeapAlloc-m0.HeapAlloc) / k
	t.Logf("an idle client holds %d bytes", per)
	if per > idleConn || n.cpool != 0 {
		t.Fatalf("an idle client holds %d bytes, past %d, and %d of the pool", per, idleConn, n.cpool)
	}
	runtime.KeepAlive(cs)
}

// Past maxClients the node closes a new client connection at once: a
// backstop, which at 256 MiB takes 256.
func TestTheNodeClosesClientsPastItsBackstop(t *testing.T) {
	const budget = 256 << 20
	loopOf := watchLoops(t)
	tc := newTestClusterWith(t, func(tc *testCluster) { tc.budget = budget })
	most := sizeFor(budget).maxClients()
	// A connection past the backstop can be closed before the client
	// wrote its preface, or before its handshake: that counts as closed.
	var conns []*tls.Conn
	closed := 0
	for range most + 20 {
		c, err := dialRaw(tc.endpoints[0], tc.clientTLS())
		if err == nil {
			t.Cleanup(func() { _ = c.Close() })
			_, err = h2Begin(c)
		}
		if err != nil {
			t.Logf("a connection closed before its preface was out: %v", err)
			closed++
			continue
		}
		conns = append(conns, c)
	}
	time.Sleep(500 * time.Millisecond)
	s := seeNode(loopOf(1))
	for _, c := range conns {
		if err := c.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		b := make([]byte, 64<<10)
		for {
			if _, err := c.Read(b); err != nil {
				if ne, ok := errors.AsType[net.Error](err); !ok || !ne.Timeout() {
					closed++
				}
				break
			}
		}
	}
	t.Logf("%d connections: the node holds %d clients (at most %d), refused %d, closed %d", most+20, s.clients, most, s.refused, closed)
	if s.clients > most || s.refused == 0 || closed < 20 {
		t.Fatalf("%d connections: the node holds %d clients, at most %d, refused %d and closed %d", most+20, s.clients, most, s.refused, closed)
	}
}

// When the read half of the client buffers is full, clients wait for it
// in turn, and none is dropped or waits for good. At 128 MiB, which a
// node of one keeps (#760), the buffers hold 5 clients at once. 12
// clients keep four Puts of 32 KiB under way for the whole test, and
// would hold the buffers for good if nothing took them back; 48 more each
// make 20 Puts, four at a time. Every Put of the 48 succeeds while the 12
// go on, and every Put of the 12, sent in parts, waits at its window for room
// and succeeds: none is refused as too many requests (#735), where the
// small clients kept the buffers near full and the hogs' Puts were
// refused on almost every try.
func TestClientsWaitInTurnForTheClientBuffers(t *testing.T) {
	const budget, hogs, clients, puts = 128 << 20, 12, 48, 20
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = budget })
	z := sizeFor(budget)
	t.Logf("the read half of the client buffers holds %d clients at once", z.clientInBufs()/int64(clientInBuf+clientPtBuf+slotBytes))
	clis := make([]*clientv3.Client, hogs+clients)
	for i := range clis {
		clis[i] = tc.rawClient(t, tc.endpoints[0])
	}
	// The cluster has a leader before the clients start.
	for deadline := time.Now().Add(10 * time.Second); ; {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := clis[0].Put(ctx, "/wait/leader", "v")
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	// The hogs' Puts of 32 KiB each span several reads, so that a hog
	// holds its buffers across turns: with Puts of a byte each whole
	// in one read, the buffers came back each turn, and on a slower run
	// (CI's coverage) no client waited (#724).
	hogValue := strings.Repeat("h", 32<<10)
	putValue := func(cli *clientv3.Client, key, value string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := cli.Put(ctx, key, value)
		return err
	}
	put := func(cli *clientv3.Client, key string) error { return putValue(cli, key, "v") }
	stop := make(chan struct{})
	var hogsDone sync.WaitGroup
	hogPuts := make([]int, hogs)
	for i, cli := range clis[:hogs] {
		hogsDone.Go(func() {
			var inner sync.WaitGroup
			var mu sync.Mutex
			for k := range 4 {
				inner.Go(func() {
					for j := 0; ; j++ {
						select {
						case <-stop:
							return
						default:
						}
						err := putValue(cli, fmt.Sprintf("/hog/%02d/%d/%d", i, k, j), hogValue)
						if err != nil {
							t.Errorf("hog %d: %v", i, err)
							return
						}
						mu.Lock()
						hogPuts[i]++
						mu.Unlock()
					}
				})
			}
			inner.Wait()
		})
	}
	time.Sleep(300 * time.Millisecond) // the hogs hold the buffers
	// The clients' rounds go on until one waited for the buffers: whether
	// a round finds them full depends on the run's timing (#724).
	start := time.Now()
	errs := make(chan error, 4*clients)
	took := make([]time.Duration, clients)
	rounds, before := 0, seeNode(loopOf(1)).waited
	for ; rounds == 0 || rounds < 20 && seeNode(loopOf(1)).waited == before; rounds++ {
		var wg sync.WaitGroup
		for i, cli := range clis[hogs:] {
			wg.Go(func() {
				var inner sync.WaitGroup
				for k := range 4 {
					inner.Go(func() {
						for j := range puts / 4 {
							if err := put(cli, fmt.Sprintf("/wait/%02d/%d/%02d", i, k, j)); err != nil {
								errs <- fmt.Errorf("client %d, Put %d.%d: %w", i, k, j, err)
								return
							}
						}
					})
				}
				inner.Wait()
				took[i] = time.Since(start)
			})
		}
		wg.Wait()
	}
	close(stop)
	hogsDone.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	s := seeNode(loopOf(1))
	t.Logf("%d hogs made %v Puts; %d rounds of %d clients of %d Puts each, the slowest done in %v; the node held %d clients, refused %d, they waited %d times for buffers and %d for window, with %d turns",
		hogs, hogPuts, rounds, clients, puts, slices.Max(took), s.clients, s.refused, s.waited, s.windowsWaited, s.turns)
	if s.refused != 0 {
		t.Fatalf("%d clients refused", s.refused)
	}
	if slices.Min(hogPuts) == 0 {
		t.Fatalf("a hog made no Put: %v", hogPuts)
	}
	if s.windowsWaited == 0 {
		t.Fatalf("no client waited for window: the hogs did not find the buffers full")
	}
	if s.waited == before {
		t.Fatalf("no client waited for the client buffers in %d rounds: the test did not fill them", rounds)
	}
}

// A client sends within the window the node gives its connection, which
// the read half holds room for (partwait.go): one that sends DATA past
// it breaks its connection with FLOW_CONTROL_ERROR, after a message that
// says it is larger than the request limit was refused before it came
// in, and what it held in part goes back.
func TestAClientPastItsWindowBreaksItsConnection(t *testing.T) {
	const budget = 256 << 20
	loopOf := watchLoops(t)
	tc := newTestClusterWith(t, func(tc *testCluster) { tc.budget = budget })
	conn := rawConn(t, tc.endpoints[0], tc.clientTLS())
	fr := h2Start(t, conn)
	const calls, half = 40, 512 << 10
	part := make([]byte, half)
	send := func(sid uint32, size int, p []byte) error {
		h2Call(t, fr, sid, "/etcdserverpb.KV/Put")
		hdr := make([]byte, 5)
		binary.BigEndian.PutUint32(hdr[1:], uint32(size))
		if err := fr.WriteData(sid, false, hdr); err != nil {
			return err
		}
		for len(p) > 0 {
			k := min(len(p), 16<<10)
			if err := fr.WriteData(sid, false, p[:k]); err != nil {
				return err
			}
			p = p[k:]
		}
		return nil
	}
	if err := send(1, maxMsg+1, nil); err != nil {
		t.Fatal(err)
	}
	for i := range calls {
		if send(uint32(3+2*i), 1<<20, part) != nil {
			break // the node closed the connection
		}
	}
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	rd := http2.NewFramer(io.Discard, conn)
	rd.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	tooLarge, away := 0, http2.ErrCode(0)
	for {
		f, err := rd.ReadFrame()
		if err != nil {
			break
		}
		switch f := f.(type) {
		case *http2.MetaHeadersFrame:
			if strings.Contains(grpcMessage(f), "larger than max") {
				tooLarge++
			}
		case *http2.GoAwayFrame:
			away = f.ErrCode
		}
	}
	s := seeNode(loopOf(1))
	t.Logf("%d Puts half sent past the window: %d refused as too large, GOAWAY %v; %d KiB held in part after", calls, tooLarge, away, s.m.clientPartial>>10)
	if tooLarge != 1 || away != http2.ErrCodeFlowControl || s.m.clientPartial != 0 {
		t.Fatalf("%d refused as larger than the limit, GOAWAY %v, %d KiB held in part; want one, FLOW_CONTROL_ERROR and none", tooLarge, away, s.m.clientPartial>>10)
	}
}

// grpcMessage is the grpc-message field of h, if any.
func grpcMessage(h *http2.MetaHeadersFrame) string {
	for _, f := range h.Fields {
		if f.Name == "grpc-message" {
			return f.Value
		}
	}
	return ""
}

// watchLoops has the nodes the test starts tell it their loops, and
// returns each by its node's ID.
func watchLoops(t *testing.T) func(id uint64) *loop {
	var mu sync.Mutex
	loops := map[uint64]*loop{}
	testLoops = func(id uint64, l *loop) {
		mu.Lock()
		defer mu.Unlock()
		loops[id] = l
	}
	t.Cleanup(func() { testLoops = nil })
	return func(id uint64) *loop {
		mu.Lock()
		defer mu.Unlock()
		return loops[id]
	}
}

// nodeSeen is what a node's loop showed of its client connections.
type nodeSeen struct {
	m               memStats
	connOut         int64
	clients, active int
	refused, waited uint64
	// windowsWaited counts the times a client waited in line for window,
	// and turns the turns of the read half (partwait.go).
	windowsWaited, turns uint64
	cpool, cout          int64
}

// seeNode asks l's loop for its memory and its clients' shares.
func seeNode(l *loop) nodeSeen {
	got := make(chan nodeSeen, 1)
	l.post(func() error {
		got <- nodeSeen{l.n.memStats(), l.n.connOut, l.n.clients, l.n.active, l.n.stats.clientsRefused, l.n.stats.clientsWaited, l.n.stats.windowsWaited, l.n.stats.partTurns, l.n.cpool, l.n.cout}
		return nil
	})
	return <-got
}

// rawConn dials a client connection to addr that speaks HTTP/2, with a
// small receive buffer so that the kernel holds little for it.
func rawConn(t *testing.T, addr string, cfg *tls.Config) *tls.Conn {
	t.Helper()
	conn, err := dialRaw(addr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// dialRaw is rawConn, which returns its error and leaves the connection
// to its caller to close.
func dialRaw(addr string, cfg *tls.Config) (*tls.Conn, error) {
	d := net.Dialer{Control: func(_, _ string, c syscall.RawConn) error {
		var serr error
		if err := c.Control(func(fd uintptr) {
			serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 64<<10)
		}); err != nil {
			return err
		}
		return serr
	}}
	cfg.NextProtos = []string{"h2"}
	return tls.DialWithDialer(&d, "tcp", addr, cfg)
}

// h2Start opens HTTP/2 on conn with windows as large as it allows, so
// that only its socket holds the node back.
func h2Start(t *testing.T, conn net.Conn) *http2.Framer {
	t.Helper()
	fr, err := h2Begin(conn)
	if err != nil {
		t.Fatal(err)
	}
	return fr
}

// h2Begin is h2Start, which returns its error.
func h2Begin(conn net.Conn) (*http2.Framer, error) {
	if _, err := conn.Write([]byte(http2.ClientPreface)); err != nil {
		return nil, err
	}
	fr := http2.NewFramer(conn, conn)
	if err := fr.WriteSettings(http2.Setting{ID: http2.SettingInitialWindowSize, Val: 1<<31 - 1}); err != nil {
		return nil, err
	}
	return fr, fr.WriteWindowUpdate(0, 1<<31-1-65535)
}

// h2Call starts a gRPC call of path on stream sid.
func h2Call(t *testing.T, fr *http2.Framer, sid uint32, path string) {
	t.Helper()
	var hb bytes.Buffer
	enc := hpack.NewEncoder(&hb)
	for _, f := range [][2]string{
		{":method", "POST"},
		{":scheme", "https"},
		{":path", path},
		{":authority", "localhost"},
		{"content-type", "application/grpc"},
		{"te", "trailers"},
	} {
		if err := enc.WriteField(hpack.HeaderField{Name: f[0], Value: f[1]}); err != nil {
			t.Fatal(err)
		}
	}
	if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: sid, BlockFragment: hb.Bytes(), EndHeaders: true}); err != nil {
		t.Fatal(err)
	}
}

// startSlowWatch opens a gRPC Watch of prefix on conn, by hand.
func startSlowWatch(t *testing.T, conn net.Conn, prefix string) {
	t.Helper()
	fr := h2Start(t, conn)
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
}

// readWatch reads conn's watch responses until they hold n events, and
// returns the events' revisions.
func readWatch(t *testing.T, conn net.Conn, n int) []int64 {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(60 * time.Second)); err != nil {
		t.Fatal(err)
	}
	fr := http2.NewFramer(io.Discard, conn)
	fr.MaxHeaderListSize = 1 << 20
	var data []byte
	var revs []int64
	for len(revs) < n {
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatalf("after %d events: %v", len(revs), err)
		}
		df, ok := f.(*http2.DataFrame)
		if !ok {
			continue
		}
		data = append(data, df.Data()...)
		for len(data) >= 5 {
			k := int(binary.BigEndian.Uint32(data[1:]))
			if len(data) < 5+k {
				break
			}
			var resp pb.WatchResponse
			if err := proto.Unmarshal(data[5:5+k], &resp); err != nil {
				t.Fatal(err)
			}
			if resp.Canceled || resp.CompactRevision != 0 {
				t.Fatalf("the watch was canceled after %d events: %v", len(revs), &resp)
			}
			for _, ev := range resp.Events {
				revs = append(revs, ev.Kv.ModRevision)
			}
			data = data[5+k:]
		}
	}
	return revs
}

// A client that pipelines large Puts on one connection, as an apiserver
// sends concurrent writes, gets them all taken while small clients keep
// the read half near full, and keeps no turn for good: the small clients'
// Puts go on too, and no Put is refused as too many requests (#739). Its
// turn names the streams under way when it takes it; the ones it starts
// later wait at their windows for the next.
func TestPipelinedLargePutsOnOneConnectionWaitInTurn(t *testing.T) {
	const budget, small, rounds, pipelined = 128 << 20, 24, 3, 8
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = budget })
	big := tc.rawClient(t, tc.endpoints[0])
	clis := make([]*clientv3.Client, small)
	for i := range clis {
		clis[i] = tc.rawClient(t, tc.endpoints[0])
	}
	for deadline := time.Now().Add(10 * time.Second); ; {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := big.Put(ctx, "/pipe/leader", "v")
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	value := strings.Repeat("p", 1<<20)
	stop := make(chan struct{})
	var smallDone sync.WaitGroup
	smallPuts := make([]int, small)
	errs := make(chan error, small+rounds*pipelined)
	for i, cli := range clis {
		smallDone.Go(func() {
			for j := 0; ; j++ {
				select {
				case <-stop:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				_, err := cli.Put(ctx, fmt.Sprintf("/pipe/small/%02d/%d", i, j), strings.Repeat("s", 32<<10))
				cancel()
				if err != nil {
					errs <- fmt.Errorf("small client %d: %w", i, err)
					return
				}
				smallPuts[i]++
			}
		})
	}
	time.Sleep(300 * time.Millisecond)
	start := time.Now()
	for r := range rounds {
		var wg sync.WaitGroup
		for k := range pipelined {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				if _, err := big.Put(ctx, fmt.Sprintf("/pipe/big/%d/%d", r, k), value); err != nil {
					errs <- fmt.Errorf("round %d, pipelined Put %d: %w", r, k, err)
				}
			})
		}
		wg.Wait()
	}
	took := time.Since(start)
	close(stop)
	smallDone.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	t.Logf("%d rounds of %d pipelined Puts of 1 MiB on one connection took %v; %d small clients made %v Puts", rounds, pipelined, took, small, smallPuts)
	if slices.Min(smallPuts) == 0 {
		t.Fatalf("a small client made no Put while the pipelined ones went on: %v", smallPuts)
	}
}
