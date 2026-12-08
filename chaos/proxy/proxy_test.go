package proxy

import (
	"bytes"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"
)

// echo starts a TCP server that writes back what it reads.
func echo(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(c, c); _ = c.Close() }()
		}
	}()
	return ln.Addr().String()
}

// sink starts a TCP server that sends a byte every 10 ms and counts the
// bytes it reads into got.
func sink(t *testing.T, got chan<- int) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go func() {
			for {
				if _, err := c.Write([]byte{'p'}); err != nil {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()
		buf := make([]byte, 1024)
		for {
			n, err := c.Read(buf)
			if n > 0 {
				got <- n
			}
			if err != nil {
				return
			}
		}
	}()
	return ln.Addr().String()
}

func start(t *testing.T, upstream string, seed uint64) (*Proxy, net.Conn) {
	t.Helper()
	p, err := Listen("127.0.0.1:0", upstream, seed)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	c, err := net.Dial("tcp", p.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return p, c
}

func set(t *testing.T, p *Proxy, f Fault) {
	t.Helper()
	s, err := p.Set(f)
	if err != nil {
		t.Fatal(err)
	}
	if s.Fault != f {
		t.Fatalf("installed %+v, want %+v", s.Fault, f)
	}
}

// roundTrip sends msg and reads the same number of bytes back.
func roundTrip(t *testing.T, c net.Conn, msg []byte) ([]byte, time.Duration) {
	t.Helper()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	start := time.Now()
	if _, err := c.Write(msg); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(msg))
	if _, err := io.ReadFull(c, got); err != nil {
		t.Fatal(err)
	}
	return got, time.Since(start)
}

func TestPassThrough(t *testing.T) {
	p, c := start(t, echo(t), 1)
	msg := bytes.Repeat([]byte("tiger"), 50000)
	if got, _ := roundTrip(t, c, msg); !bytes.Equal(got, msg) {
		t.Fatal("bytes changed with no fault")
	}
	if s := p.Stats(); s.Hits != 0 || s.ForwardBytes != uint64(len(msg)) || s.BackwardBytes != uint64(len(msg)) {
		t.Fatalf("stats %+v", s)
	}
}

func TestDelay(t *testing.T) {
	p, c := start(t, echo(t), 1)
	set(t, p, Fault{Kind: Delay, Dir: Forward, Delay: 50 * time.Millisecond})
	if _, d := roundTrip(t, c, []byte("x")); d < 50*time.Millisecond {
		t.Fatalf("round trip %v with a 50ms delay", d)
	}
	set(t, p, Fault{Kind: Delay, Dir: Both, Delay: 30 * time.Millisecond})
	if _, d := roundTrip(t, c, []byte("x")); d < 60*time.Millisecond {
		t.Fatalf("round trip %v with 30ms each way", d)
	}
	if p.Stats().Hits != 2 {
		t.Fatalf("hits %d, want 2", p.Stats().Hits)
	}
	set(t, p, Fault{Kind: None})
	if _, d := roundTrip(t, c, []byte("x")); d > 45*time.Millisecond {
		t.Fatalf("round trip %v after heal", d)
	}
}

func TestSwitchingDelay(t *testing.T) {
	p, c := start(t, echo(t), 1)
	set(t, p, Fault{Kind: Switching, Dir: Forward, Delay: time.Millisecond, Delay2: 40 * time.Millisecond, Every: 60 * time.Millisecond})
	var short, long int
	for range 20 {
		_, d := roundTrip(t, c, []byte("x"))
		if d < 20*time.Millisecond {
			short++
		} else {
			long++
		}
		time.Sleep(7 * time.Millisecond)
	}
	if short == 0 || long == 0 {
		t.Fatalf("%d short and %d long round trips; want both", short, long)
	}
}

func TestStallHoldsBytes(t *testing.T) {
	p, c := start(t, echo(t), 1)
	set(t, p, Fault{Kind: Stall, Dir: Forward})
	if _, err := c.Write([]byte("held")); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	var ne net.Error
	if _, err := c.Read(make([]byte, 4)); !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("read during stall: %v, want a timeout", err)
	}
	if p.Stats().Hits == 0 {
		t.Fatal("stall has no hit")
	}
	set(t, p, Fault{Kind: None})
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	got := make([]byte, 4)
	if _, err := io.ReadFull(c, got); err != nil || string(got) != "held" {
		t.Fatalf("after stall got %q, %v", got, err)
	}
}

func TestStallBackpressure(t *testing.T) {
	p, c := start(t, echo(t), 1)
	set(t, p, Fault{Kind: Stall, Dir: Forward})
	_ = c.SetWriteDeadline(time.Now().Add(300 * time.Millisecond))
	payload := make([]byte, 32<<10)
	written := 0
	var err error
	for written < 256<<20 && err == nil {
		var n int
		n, err = c.Write(payload)
		written += n
	}
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("wrote %d bytes into a stalled link: %v", written, err)
	}
}

func TestOneDirectionCut(t *testing.T) {
	got := make(chan int, 1000)
	p, c := start(t, sink(t, got), 1)
	set(t, p, Fault{Kind: Cut, Dir: Forward})
	if _, err := c.Write([]byte("lost")); err != nil {
		t.Fatal(err)
	}
	// Replies still arrive while requests are cut.
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadFull(c, make([]byte, 5)); err != nil {
		t.Fatalf("backward direction during a forward cut: %v", err)
	}
	select {
	case n := <-got:
		t.Fatalf("upstream read %d bytes through a cut", n)
	case <-time.After(100 * time.Millisecond):
	}
	if p.Stats().Hits == 0 {
		t.Fatal("cut has no hit")
	}
	// The healed proxy resets the damaged connection.
	set(t, p, Fault{Kind: None})
	if !closed(c) {
		t.Fatal("a damaged connection stayed open after heal")
	}
}

// closed reports whether reads on c end with an error within 2 s.
func closed(c net.Conn) bool {
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 1024)
	for {
		if _, err := c.Read(buf); err != nil {
			var ne net.Error
			return !errors.As(err, &ne) || !ne.Timeout()
		}
	}
}

func TestByteFaults(t *testing.T) {
	for _, k := range []Kind{Drop, Corrupt, Duplicate} {
		t.Run(string(k), func(t *testing.T) {
			p, c := start(t, echo(t), 7)
			set(t, p, Fault{Kind: k, Dir: Forward})
			msg := bytes.Repeat([]byte{0x55}, 1000)
			_ = c.SetDeadline(time.Now().Add(2 * time.Second))
			if _, err := c.Write(msg); err != nil {
				t.Fatal(err)
			}
			want := map[Kind]int{Drop: 999, Corrupt: 1000, Duplicate: 1001}[k]
			got := make([]byte, want)
			if _, err := io.ReadFull(c, got); err != nil {
				t.Fatal(err)
			}
			if k == Corrupt && bytes.Equal(got, msg) {
				t.Fatal("no bit flipped")
			}
			if p.Stats().Hits != 1 {
				t.Fatalf("hits %d, want 1", p.Stats().Hits)
			}
		})
	}
}

func TestSeedFixesByteFaults(t *testing.T) {
	run := func(seed uint64) []byte {
		p, c := start(t, echo(t), seed)
		set(t, p, Fault{Kind: Corrupt, Dir: Forward})
		got, _ := roundTrip(t, c, make([]byte, 4096))
		return got
	}
	a, b, other := run(3), run(3), run(4)
	if !bytes.Equal(a, b) {
		t.Fatal("one seed corrupted different bits")
	}
	if bytes.Equal(a, other) {
		t.Fatal("two seeds corrupted the same bit")
	}
}

func TestReset(t *testing.T) {
	p, c := start(t, echo(t), 1)
	roundTrip(t, c, []byte("x"))
	set(t, p, Fault{Kind: Reset})
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("read after reset: %v, want ECONNRESET", err)
	}
	// New connections are reset while the fault is installed. The reset
	// can reach the client before its connect returns. The proxy counts
	// the hit before it resets.
	c2, err := net.Dial("tcp", p.Addr())
	switch {
	case errors.Is(err, syscall.ECONNRESET):
	case err != nil:
		t.Fatal(err)
	default:
		defer func() { _ = c2.Close() }()
		if !closed(c2) {
			t.Fatal("a new connection stayed open during reset")
		}
	}
	if s := p.Stats(); s.Hits != 2 {
		t.Fatalf("hits %d, want 2", s.Hits)
	}
}

// TestRateHoldsALinkToItsRate sets a rate on one of two links to the same
// echo. A rate has no burst: each chunk waits len/Rate before its write,
// one after another (Proxy.write), so the rated link's round trip takes at
// least the message over the rate, however slow the runner. The unlimited
// link's time is logged, not checked: a slow runner can make any
// wall-clock comparison fail (#791). The hit counts show where the fault
// is counted, by the rated proxy's reader; where it acts, in the writer,
// TestARateHoldsItsLinkAlone shows.
func TestRateHoldsALinkToItsRate(t *testing.T) {
	addr := echo(t)
	fast, cf := start(t, addr, 1)
	slow, cs := start(t, addr, 1)
	f := Fault{Kind: Rate, Dir: Forward, Rate: 256 << 10}
	set(t, slow, f)
	msg := make([]byte, 128<<10)
	// Each chunk's hold, time.Duration(len)*time.Second/Rate, rounds down
	// by less than a nanosecond, and a chunk carries at least a byte: so
	// at most len(msg) chunks lose at most len(msg) nanoseconds in all.
	floor := time.Duration(len(msg))*time.Second/time.Duration(f.Rate) - time.Duration(len(msg))*time.Nanosecond
	_, df := roundTrip(t, cf, msg)
	_, ds := roundTrip(t, cs, msg)
	if ds < floor {
		t.Fatalf("128 KiB took %v on the slow link, under the %v floor its rate of %d B/s sets, and %v on the fast one", ds, floor, f.Rate, df)
	}
	t.Logf("128 KiB took %v on the slow link, at least %v by its rate, and %v on the fast one", ds, floor, df)
	if slow.Stats().Hits == 0 || fast.Stats().Hits != 0 {
		t.Fatalf("hits slow %d fast %d", slow.Stats().Hits, fast.Stats().Hits)
	}
}

// TestARateHoldsItsLinkAlone checks where a rate acts, by order, not by
// time: while a rate of 1 B/s holds 64 bytes on one link, a 64 KiB round
// trip on another link to the same echo completes, with nothing of the
// held link's sent yet; a heal then releases its bytes (as
// TestHealReleasesHeldBytes). A writer that paced through state the links
// share would hold the other link's round trip too. Its deadline is a
// guard against that hang only, not a measure: 30 s, where the round trip
// took at most a second with the runner held to 1% of a CPU. A hang
// would run ci's test job past its limit, cancelled with no failure
// record (#1134).
func TestARateHoldsItsLinkAlone(t *testing.T) {
	addr := echo(t)
	free, cf := start(t, addr, 1)
	held, ch := start(t, addr, 1)
	set(t, held, Fault{Kind: Rate, Dir: Forward, Rate: 1})
	// One chunk of 64 bytes at 1 B/s is held for about a minute, longer
	// than any round trip of the other link.
	if _, err := ch.Write(make([]byte, 64)); err != nil {
		t.Fatal(err)
	}
	for held.Stats().ForwardBytes < 64 {
		runtime.Gosched()
	}
	msg := make([]byte, 64<<10)
	_ = cf.SetDeadline(time.Now().Add(30 * time.Second))
	if _, err := cf.Write(msg); err != nil {
		t.Fatalf("the unlimited link didn't complete while the rated link held: the rate leaks across links (%v)", err)
	}
	if _, err := io.ReadFull(cf, make([]byte, len(msg))); err != nil {
		t.Fatalf("the unlimited link didn't complete while the rated link held: the rate leaks across links (%v)", err)
	}
	if st := held.Stats(); st.ForwardSent != 0 {
		t.Fatalf("the held link sent %d bytes before the heal: its rate did not hold them", st.ForwardSent)
	}
	if free.Stats().Hits != 0 {
		t.Fatalf("the free link counted %d hits", free.Stats().Hits)
	}
	set(t, held, Fault{Kind: None})
	if _, err := io.ReadFull(ch, make([]byte, 64)); err != nil {
		t.Fatalf("the held bytes did not come back after the heal: %v", err)
	}
}

// TestSentLagsRead checks that Sent counts what a rate limit let through,
// not what the proxy read (the contract introduced for crash-in-install
// in #223).
func TestSentLagsRead(t *testing.T) {
	p, c := start(t, echo(t), 1)
	set(t, p, Fault{Kind: Rate, Dir: Backward, Rate: 32 << 10})
	if _, err := c.Write(make([]byte, 64<<10)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	st := waitSentAndRead(p.Stats, deadline)
	if st.ForwardSent != 64<<10 || st.BackwardBytes != 64<<10 || st.BackwardSent >= st.BackwardBytes {
		t.Fatalf("stats %+v: want all 64 KiB sent forward, read back, and less sent back so far", st)
	}
	b := make([]byte, 64<<10)
	if _, err := io.ReadFull(c, b); err != nil {
		t.Fatal(err)
	}
	// The writer counts a write once it returned, after the reader may
	// already have the bytes.
	for p.Stats().BackwardSent < 64<<10 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if st := p.Stats(); st.BackwardSent != 64<<10 {
		t.Fatalf("after the echo arrived: %+v", st)
	}
}

// waitSentAndRead waits for both counters: the echo can be read before
// the forward Write returns and its Sent counter catches up.
func waitSentAndRead(stats func() Stats, deadline time.Time) Stats {
	for {
		st := stats()
		if (st.BackwardBytes >= 64<<10 && st.ForwardSent >= 64<<10) || !time.Now().Before(deadline) {
			return st
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// heldWriteConn lets the echo arrive while the forward Write has not yet
// returned to the counter update. Only the test controls when it returns.
type heldWriteConn struct {
	*net.TCPConn
	wrote   chan struct{}
	release chan struct{}
}

func (c heldWriteConn) Write(b []byte) (int, error) {
	n, err := c.TCPConn.Write(b)
	close(c.wrote)
	<-c.release
	return n, err
}

func TestSentLagsReadEchoBeforeCounter(t *testing.T) {
	// Use the real backward relay to read the echo. Its destination is a
	// connected client socket, as in an accepted proxy connection.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	downstream, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = downstream.Close() }()
	upstream, err := net.Dial("tcp", echo(t))
	if err != nil {
		t.Fatal(err)
	}
	q := &pair{a: downstream.(*net.TCPConn), b: upstream.(*net.TCPConn), done: make(chan struct{})}
	p := &Proxy{}
	p.cur.Store(&state{fault: Fault{Kind: None}, changed: make(chan struct{})})
	ch := make(chan chunk, 2)
	ch <- chunk{data: make([]byte, 64<<10), s: p.cur.Load(), due: time.Now()}
	ch <- chunk{eof: true}
	held := heldWriteConn{TCPConn: q.b, wrote: make(chan struct{}), release: make(chan struct{})}
	written, relayed := make(chan struct{}), make(chan struct{})
	go func() { p.write(q, Forward, held, ch); close(written) }()
	go func() { p.relay(q, Backward, q.b, q.a, &p.bwd); close(relayed) }()
	release := sync.OnceFunc(func() { close(held.release) })
	defer func() {
		release()
		q.close(false)
		<-written
		<-relayed
	}()

	deadline := time.Now().Add(5 * time.Second)
	select {
	case <-held.wrote:
	case <-time.After(time.Until(deadline)):
		t.Fatal("forward write did not complete")
	}
	for p.Stats().BackwardBytes < 64<<10 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if st := p.Stats(); st.BackwardBytes != 64<<10 || st.ForwardSent != 0 {
		t.Fatalf("forced echo before counter update: %+v", st)
	}
	calls := 0
	st := waitSentAndRead(func() Stats {
		calls++
		// Every snapshot up to the second has the full echo but no
		// ForwardSent: the second is taken before it releases the write.
		// A wait that reads twice, as main's loop and its final read did,
		// sees ForwardSent 0 either way, whatever the scheduling; a wait
		// for both counters asks again and sees the write counted.
		st := p.Stats()
		if calls == 2 {
			release()
		}
		return st
	}, deadline)
	if st.ForwardSent != 64<<10 || st.BackwardBytes != 64<<10 {
		t.Fatalf("wait returned before the forward counter caught up: %+v", st)
	}
}

func TestValidate(t *testing.T) {
	for _, f := range []Fault{
		{Kind: "melt", Dir: Both},
		{Kind: Delay, Dir: Both},
		{Kind: Cut},
		{Kind: Rate, Dir: Both},
		{Kind: Switching, Dir: Both, Delay: time.Millisecond, Delay2: time.Millisecond, Every: time.Second},
	} {
		if f.Validate() == nil {
			t.Errorf("%+v is valid", f)
		}
	}
}

// TestHalfClose: the client sends a request and closes its write side;
// the upstream reads to the end, answers with 128 KiB and closes. With no
// fault every byte of the answer must arrive, though both readers saw EOF
// before the answer was written out.
func TestHalfClose(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	answer := bytes.Repeat([]byte("a"), 128<<10)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, c)
		_, _ = c.Write(answer)
		_ = c.Close()
	}()
	_, c := start(t, ln.Addr().String(), 1)
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := c.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(c)
	if err != nil || !bytes.Equal(got, answer) {
		t.Fatalf("got %d of %d bytes: %v", len(got), len(answer), err)
	}
}

// TestHealReleasesHeldBytes: a byte held by a one-second delay, and one
// paced by a rate limit, must go out at once when the fault is replaced.
func TestHealReleasesHeldBytes(t *testing.T) {
	for _, f := range []Fault{
		{Kind: Delay, Dir: Forward, Delay: time.Second},
		{Kind: Rate, Dir: Forward, Rate: 1},
	} {
		p, c := start(t, echo(t), 1)
		set(t, p, f)
		if _, err := c.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		for p.Stats().Hits == 0 && f.Kind == Delay {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(20 * time.Millisecond)
		set(t, p, Fault{Kind: None})
		_ = c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		if _, err := io.ReadFull(c, make([]byte, 1)); err != nil {
			t.Fatalf("%s: the held byte did not arrive within 200 ms of the heal: %v", f.Kind, err)
		}
	}
}
