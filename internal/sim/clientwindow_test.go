package sim

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestALargeReadFitsTheClientTimeout is #925 in the small: two reads of
// the whole keyspace at once, 48 MiB of values each, through a follower's
// one client connection, must both answer within the client's timeout of
// 3 s. A client link of sendBuffer moved 2 KiB per link delay, and a read
// timed out, as TestAgedBulk seed 1's single read did over 160 MB after
// healing. One read of 48 MiB took 2.95 s with it, inside the timeout,
// and the slab of a simulated node holds about 52 MB of values, so the
// test reads them twice at once (#1004's Astra review): 96 MiB on one
// connection. With sendBuffer the two in effect go one after the other,
// and the second times out; with clientWindow both take a few
// milliseconds of the simulator's time.
func TestALargeReadFitsTheClientTimeout(t *testing.T) {
	if simrun.Drive(t, 925) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(925)
		cfg.Faults = Faults{DiskBudget: 128 << 20} // a ring of 64 MiB holds the puts
		s, err := newSim(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if t.Failed() {
				explainSim(t, cfg, s)
			}
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		for _, n := range s.nodes {
			if err := s.start(n); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(3 * time.Second)
		s.mu.Lock()
		lead := s.leaderIdx()
		s.mu.Unlock()
		if lead < 0 {
			t.Fatal("no leader after 3 s")
		}
		leader, follower := s.nodes[lead], s.nodes[(lead+1)%3]
		const puts, size = 96, 512 << 10
		for i := range puts {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_, err := s.callWL(leader.proc, &pb.PutRequest{Key: fmt.Appendf(nil, "/bulk/%02d", i), Value: make([]byte, size)}, ctx)
			cancel()
			if err != nil {
				t.Fatalf("put %d through node %d: %v", i, leader.id, err)
			}
		}
		// The follower applies every put first: the read then waits on
		// nothing but its reply (peer links keep sendBuffer).
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			s.mu.Lock()
			got, want := follower.proc.wl.applied, leader.proc.wl.applied
			s.mu.Unlock()
			if got >= want {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d applied to %d, the leader to %d, 30 s after the puts: the read shows nothing", follower.id, got, want)
			}
		}
		// #925's read came 7.5 s after healing: the run has healed.
		s.mu.Lock()
		wakes := s.markHealed()
		s.mu.Unlock()
		for _, w := range wakes {
			wakeUp(w)
		}
		begin := s.now()
		var wg sync.WaitGroup
		errs := make([]error, 2)
		took := make([]int64, 2)
		for i := range errs {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.ClientTimeout))
				defer cancel()
				// As a fork's read of every key takes it (callWL).
				resp, err := pb.NewKVClient(follower.proc.wl.conn).Range(ctx, &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}}, grpc.MaxCallRecvMsgSize(math.MaxInt32))
				if err == nil && len(resp.GetKvs()) != puts {
					err = fmt.Errorf("it returned %d keys, want %d", len(resp.GetKvs()), puts)
				}
				errs[i], took[i] = err, s.now()-begin
			})
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Errorf("read %d of %d MiB through node %d, with another at once: %v after %s", i, puts*size>>20, follower.id, err, seconds(took[i]))
			}
		}
		t.Logf("two reads of %d MiB at once through node %d took %s and %s", puts*size>>20, follower.id, seconds(took[0]), seconds(took[1]))
	})
}

// A link, a client's or a peer's, holds sendBuffer until the run healed,
// as its faults need, and clientWindow after it.
func TestTheWindowOfALink(t *testing.T) {
	s := &Sim{links: make([][]link, 3)}
	for _, c := range []*conn{{s: s, from: 0, to: 1}, {s: s, from: 3, to: 1}} {
		s.healed = false
		if got := c.window(); got != sendBuffer {
			t.Fatalf("link %d->%d before healing holds %d, want sendBuffer %d", c.from, c.to, got, sendBuffer)
		}
		s.healed = true
		if got := c.window(); got != clientWindow {
			t.Fatalf("link %d->%d after healing holds %d, want %d", c.from, c.to, got, clientWindow)
		}
	}
}

// TestASlowClientLinkLeavesNoBacklogPastHealing: a client link from the
// leader slowed to 8 KiB/s two seconds before healing, while reads of
// 32 KiB pile up on it, must not hold a read after healing past the
// client's timeout. With a client's window of 4 MiB before healing the
// node queued every reply on the slow link, and the read after healing
// waited behind them for many seconds (#1004's review): the window is
// large only once the run healed, so the slow link holds a few KiB.
func TestASlowClientLinkLeavesNoBacklogPastHealing(t *testing.T) {
	if simrun.Drive(t, 1004) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(1004)
		cfg.Faults = Faults{DiskBudget: 64 << 20}
		s, err := newSim(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if t.Failed() {
				explainSim(t, cfg, s)
			}
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		for _, n := range s.nodes {
			if err := s.start(n); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(3 * time.Second)
		s.mu.Lock()
		lead := s.leaderIdx()
		s.mu.Unlock()
		if lead < 0 {
			t.Fatal("no leader after 3 s")
		}
		leader := s.nodes[lead]
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err = s.callWL(leader.proc, &pb.PutRequest{Key: []byte("k"), Value: make([]byte, 32<<10)}, ctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		l := s.link(lead, len(s.links))
		l.netem, l.bw, l.hits = slow, 8<<10, 0
		l.netemUntil = s.now() + 2*Second
		healAt := l.netemUntil
		s.mu.Unlock()
		// Reads pile up on the slow link; each gives up after a second.
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_, _ = s.callWL(leader.proc, &pb.RangeRequest{Key: []byte("k")}, ctx)
			})
		}
		wg.Wait()
		time.Sleep(time.Duration(healAt - s.now()))
		s.mu.Lock()
		wakes := s.markHealed()
		s.mu.Unlock()
		for _, w := range wakes {
			wakeUp(w)
		}
		ctx, cancel = context.WithTimeout(context.Background(), time.Duration(cfg.ClientTimeout))
		defer cancel()
		begin := s.now()
		if _, err := s.callWL(leader.proc, &pb.RangeRequest{Key: []byte("k")}, ctx); err != nil {
			t.Fatalf("a read after healing: %v after %s", err, seconds(s.now()-begin))
		}
		t.Logf("a read after healing took %s", seconds(s.now()-begin))
	})
}

// TestHealingWakesAWriterTheOldWindowHeld is #1004's Astra review: a
// write waiting for room in a link's window before healing goes on when
// healing grows the window, with no read on the other end to make room.
// It runs heal itself (#1004's Opus re-check), on a run whose nodes are
// all fenced, so that healing starts none.
func TestHealingWakesAWriterTheOldWindowHeld(t *testing.T) {
	simrun.Bubble(t, func(t *testing.T) {
		s, err := newSim(CalmConfig(1004))
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range s.nodes {
			n.fenced = true
		}
		a, b := &conn{s: s, from: 0, to: 1}, &conn{s: s, from: 1, to: 0}
		a.in, a.out = newPipe(), newPipe()
		b.in, b.out, a.other, b.other = a.out, a.in, b, a
		s.mu.Lock()
		s.net.conns[a], s.net.conns[b] = true, true
		full := s.sendBuffer()
		s.mu.Unlock()
		if n, err := a.Write(make([]byte, full)); err != nil || n != full {
			t.Fatalf("filling the window: %d bytes, %v", n, err)
		}
		if err := a.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := a.Write([]byte{1})
			done <- err
		}()
		time.Sleep(time.Second)
		select {
		case err := <-done:
			t.Fatalf("a write past the full window went on before healing: %v", err)
		default:
		}
		s.heal()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("the write the old window held, once healing grew it: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("a write the old window held still waits a second after healing grew the window")
		}
	})
}

// TestHealingTellsAPollerTheOldWindowHeld is #1004's Astra review: the
// watcher of a connection whose write would wait for room before healing
// is told when healing grows the window.
func TestHealingTellsAPollerTheOldWindowHeld(t *testing.T) {
	a := writer()
	s := a.s
	s.net = network{conns: map[*conn]bool{a: true, a.other: true}}
	if n, err := a.Write(make([]byte, sendBuffer)); err != nil || n != sendBuffer {
		t.Fatalf("filling the window: %d bytes, %v", n, err)
	}
	told := false
	a.OnChange(func() { told = true })
	if n, err := a.TryWrite([]byte{1}); n != 0 || !errors.Is(err, unix.EAGAIN) {
		t.Fatalf("a write past the full window: %d bytes, %v; want it to wait", n, err)
	}
	s.mu.Lock()
	s.markHealed()
	s.mu.Unlock()
	if !told {
		t.Fatal("the watcher of a write the old window held was not told when healing grew the window")
	}
}
