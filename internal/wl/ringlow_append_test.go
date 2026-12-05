package wl

import (
	"fmt"
	"strings"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

// ringLowFixture is TestScenarios seed 492's ring, 68 segments of 16 KiB,
// on a node whose entries are each one put of 35 KiB, past a checkpoint
// behind the log and more log applied after it: the next checkpoint is due
// once the ring runs low (#951).
type ringLowFixture struct {
	t     *testing.T
	n     *node
	w     *wal
	value string
	last  uint64
}

// newRingLowFixture makes the fixture. Its cleanup aborts a checkpoint
// left under way, so that its writer ends before the log closes, and fails
// the test if that writer still runs after (#1024's review). A checkpoint
// that ended before has ended its writer.
func newRingLowFixture(t *testing.T) *ringLowFixture {
	t.Helper()
	// Cleanups run last first: the checkpoint left under way is taken,
	// aborted, the log closed, and its writer checked.
	var left *ckptWriter
	t.Cleanup(func() {
		if left == nil {
			return
		}
		select {
		case <-left.done:
		default:
			t.Error("the writer of the checkpoint the test left under way still runs after it")
		}
	})
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	n, _ := ckptNode(t)
	w, err := openWALRing(sysEnv{}, t.TempDir(), 256<<10, 68*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	t.Cleanup(n.abortCkpt)
	t.Cleanup(func() {
		if n.ckpt != nil {
			left = n.ckpt.w
		}
	})
	n.wal, n.st.log, n.storage.log = w, w, w
	n.ring, n.rx, n.side = newTestRing(t), newTestRing(t), newTestRing(t)
	n.ckptLog = 1 << 30
	f := &ringLowFixture{t: t, n: n, w: w, value: strings.Repeat("v", 35<<10)}
	// A checkpoint behind the log, then more log, applied.
	for range 10 {
		f.appendOne()
	}
	f.applyAll()
	f.startCkpt()
	f.finishCkpt()
	for range 6 {
		f.appendOne()
	}
	f.applyAll()
	return f
}

// appendSent appends the next entry, which the stage takes or keeps
// (storageAppend).
func (f *ringLowFixture) appendSent() {
	f.t.Helper()
	f.last++
	if err := f.n.storageAppend(&pb.Message{Type: pb.MsgStorageAppend.Enum(), Entries: []*pb.Entry{testEntry(f.last, 2, f.value)}}); err != nil {
		f.t.Fatal(err)
	}
}

// appendOne appends the next entry and syncs the log.
func (f *ringLowFixture) appendOne() {
	f.t.Helper()
	f.appendSent()
	syncWAL(f.t, f.w)
}

// applyAll applies every entry appended, each a put of one of 8 keys.
func (f *ringLowFixture) applyAll() {
	f.t.Helper()
	n := f.n
	for ; n.applied < f.last; n.applied++ {
		id, err := n.st.intern(fmt.Appendf(nil, "/k/%d", n.applied%8))
		if err != nil {
			f.t.Fatal(err)
		}
		n.st.rev++
		if _, err := n.st.put(id, []byte(f.value), 0, n.st.rev, n.storage.offOf(n.applied+1), true); err != nil {
			f.t.Fatal(err)
		}
		n.st.endApply()
	}
}

// startCkpt starts a checkpoint at the applied index, unforced while the
// ring has room.
func (f *ringLowFixture) startCkpt() {
	f.t.Helper()
	n := f.n
	if err := n.startCkpt(n.applied, 2, n.storage.offOf(n.applied)-walEntHdr); err != nil {
		f.t.Fatal(err)
	}
}

// finishCkpt steps the checkpoint under way to its end.
func (f *ringLowFixture) finishCkpt() {
	f.t.Helper()
	for f.n.ckpt != nil {
		if err := f.n.ckptStep(f.n.ckpt.sent > 0); err != nil {
			f.t.Fatal(err)
		}
	}
}

// state is what the test reports of the ring and the checkpoint.
func (f *ringLowFixture) state() string {
	n, w := f.n, f.w
	return fmt.Sprintf("entry %d, %d of 68 segments free, low %v, due %v, checkpoint under way %v, forced %v",
		f.last, w.ringFree(), w.ringLow(), n.ringDue(), n.ckpt != nil, n.ckpt != nil && n.ckpt.force)
}

// TestAnAppendThatLeavesTheRingLowForcesACheckpoint is #951: on
// TestScenarios seed 492's ring, 68 segments of 16 KiB, a leader appends
// entries of one put of 35 KiB as it proposes, and applies them only once a
// quorum has them, so appends can outrun applies. The append that leaves
// the ring low, with a checkpoint due that would free it (ringDue), must
// find a forced checkpoint under way: one it starts, or the one already
// running, forced, unless it has placed its cut already, which force no
// longer changes; once that one ends, the next append starts the forced
// one. On main the checkpoint is started only after an apply or on the
// tick (maybeCkpt), and a running one stays unforced, so the ring went from
// low to short with no checkpoint to free it, and the writes of that
// moment were refused as busy (refusal.go).
func TestAnAppendThatLeavesTheRingLowForcesACheckpoint(t *testing.T) {
	for _, c := range []struct {
		name         string
		running, cut bool
	}{{"no checkpoint running", false, false}, {"an unforced checkpoint running", true, false}, {"an unforced checkpoint past its cut", true, true}} {
		t.Run(c.name, func(t *testing.T) {
			f := newRingLowFixture(t)
			n, w := f.n, f.w
			if c.running {
				f.startCkpt()
				if n.ckpt.force {
					t.Fatal("setup: the checkpoint started while the ring had room is forced")
				}
				// Past its cut, one step at a time, a key a step: it stops
				// with keys still to encode (next < end).
				n.ckptKeys = 1
				for c.cut && n.ckpt.phase == ckptScanning {
					if err := n.ckptStep(false); err != nil {
						t.Fatal(err)
					}
				}
				if c.cut && n.ckpt.next >= n.ckpt.end {
					t.Fatalf("setup: the checkpoint past its cut has no key left (%d of %d)", n.ckpt.next, n.ckpt.end)
				}
			}
			// Appends no apply follows.
			for !w.ringLow() {
				if w.ringShort() || f.last > 100 {
					t.Fatalf("setup: the ring went short, or never low, with %d free segments", w.ringFree())
				}
				f.appendOne()
			}
			if !n.ringDue() {
				t.Fatalf("setup: the ring is low with %d free segments and no checkpoint is due", w.ringFree())
			}
			if !c.cut {
				if n.ckpt == nil || !n.ckpt.force {
					t.Fatalf("the append of entry %d left the ring low, %d of 68 segments free, with a checkpoint due: checkpoint under way %v, forced %v; want a forced one",
						f.last, w.ringFree(), n.ckpt != nil, n.ckpt != nil && n.ckpt.force)
				}
				return
			}
			// Its cut is placed: forcing it now would change nothing but
			// the flag, which would then say what the cut is not.
			if n.ckpt == nil || n.ckpt.force {
				t.Fatalf("the checkpoint past its cut: under way %v, forced %v; want it under way, unforced", n.ckpt != nil, n.ckpt != nil && n.ckpt.force)
			}
			// Once it ends, with the ring still low and no apply since,
			// the next append starts the forced one (Opus's review).
			f.finishCkpt()
			if !w.ringLow() || !n.ringDue() {
				t.Fatalf("setup: after the checkpoint past its cut ended: %s; want the ring low, a checkpoint due", f.state())
			}
			f.appendOne()
			if n.ckpt == nil || !n.ckpt.force {
				t.Fatalf("the append after the checkpoint past its cut ended: %s; want a forced one", f.state())
			}
		})
	}
}

// TestAQueuedAppendThatLeavesTheRingLowForcesACheckpoint is #951's trigger
// for an append the stage had no room for (#1024's review, Astra 2): it is
// kept (storageAppend), and written once a sync frees the stage (unwait).
// While it is kept, it takes no room in the ring and starts no checkpoint.
// Written, it leaves the ring low, with a checkpoint due, and must start a
// forced one, with no apply and no tick after it. Without the trigger in
// unwait no checkpoint started.
func TestAQueuedAppendThatLeavesTheRingLowForcesACheckpoint(t *testing.T) {
	f := newRingLowFixture(t)
	n, w := f.n, f.w
	// Synced appends down to 28 free segments: the stage, of 256 KiB,
	// holds the next seven entries of 35 KiB, which leave the ring short
	// of low, and the eighth is kept. The figures are asserted below.
	for w.ringFree() > 28 {
		if w.ringLow() || f.last > 100 {
			t.Fatalf("setup: the synced appends took the ring low: %s", f.state())
		}
		f.appendOne()
	}
	// No sync runs (kick returns at once while one is in flight): the
	// stage fills, and the next append is kept.
	w.inflight = true
	for len(w.waiting) == 0 {
		if f.last > 100 {
			t.Fatalf("setup: no append was kept: %s", f.state())
		}
		f.appendSent()
		if w.ringLow() {
			t.Fatalf("setup: the appends the stage took left the ring low: %s; want the kept one to", f.state())
		}
	}
	if n.ckpt != nil {
		t.Fatalf("an append kept for stage room started a checkpoint: %s", f.state())
	}
	w.inflight = false
	syncWAL(t, w)
	// The sync's mark alone must not take the ring low: the kept append
	// does (#1024's re-check, Astra 1).
	if w.ringLow() {
		t.Fatalf("setup: the sync before the kept append is written took the ring low: %s; want the kept append to", f.state())
	}
	if err := n.unwait(); err != nil {
		t.Fatal(err)
	}
	if len(w.waiting) != 0 || !w.ringLow() || !n.ringDue() {
		t.Fatalf("setup: after the kept append was written: %d still kept, %s; want it written, the ring low, a checkpoint due", len(w.waiting), f.state())
	}
	if n.ckpt == nil || !n.ckpt.force {
		t.Fatalf("the kept append, written, left the ring low with a checkpoint due: %s; want a forced one", f.state())
	}
}
