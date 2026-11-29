package wl

import (
	"fmt"
	"strings"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

// TestAnAppendThatLeavesTheRingLowForcesACheckpoint is #951: on
// TestScenarios seed 492's ring, 68 segments of 16 KiB, a leader appends
// entries of one put of 35 KiB as it proposes, and applies them only once a
// quorum has them, so appends can outrun applies. The append that leaves
// the ring low, with a checkpoint due that would free it (ringDue), must
// find a forced checkpoint under way: one it starts, or the one already
// running, forced. On main the checkpoint is started only after an apply
// or on the tick (maybeCkpt), and a running one stays unforced, so the
// ring went from low to short with no checkpoint to free it, and the
// writes of that moment were refused as busy (refusal.go).
func TestAnAppendThatLeavesTheRingLowForcesACheckpoint(t *testing.T) {
	for _, running := range []bool{false, true} {
		name := "no checkpoint running"
		if running {
			name = "an unforced checkpoint running"
		}
		t.Run(name, func(t *testing.T) {
			was := segSize
			segSize = 16 << 10
			t.Cleanup(func() { segSize = was })
			n, _ := ckptNode(t)
			w, err := openWALRing(sysEnv{}, t.TempDir(), 256<<10, 68*segSize, 0, 0, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(w.close)
			n.wal, n.st.log, n.storage.log = w, w, w
			n.ring, n.rx, n.side = newTestRing(t), newTestRing(t), newTestRing(t)
			n.ckptLog = 1 << 30
			value := strings.Repeat("v", 35<<10)
			last := uint64(0)
			appendOne := func() {
				t.Helper()
				last++
				if err := n.storageAppend(&pb.Message{Type: pb.MsgStorageAppend.Enum(), Entries: []*pb.Entry{testEntry(last, 2, value)}}); err != nil {
					t.Fatal(err)
				}
				syncWAL(t, w)
			}
			applyAll := func() {
				t.Helper()
				for ; n.applied < last; n.applied++ {
					id, err := n.st.intern(fmt.Appendf(nil, "/k/%d", n.applied%8))
					if err != nil {
						t.Fatal(err)
					}
					n.st.rev++
					if _, err := n.st.put(id, []byte(value), 0, n.st.rev, n.storage.offOf(n.applied+1), true); err != nil {
						t.Fatal(err)
					}
					n.st.endApply()
				}
			}
			startCkpt := func() {
				t.Helper()
				if err := n.startCkpt(n.applied, 2, n.storage.offOf(n.applied)-walEntHdr); err != nil {
					t.Fatal(err)
				}
			}
			// A checkpoint behind the log, then more log, applied: the
			// next checkpoint is due once the ring runs low.
			for range 10 {
				appendOne()
			}
			applyAll()
			startCkpt()
			for n.ckpt != nil {
				if err := n.ckptStep(n.ckpt.sent > 0); err != nil {
					t.Fatal(err)
				}
			}
			for range 6 {
				appendOne()
			}
			applyAll()
			if running {
				startCkpt()
				if n.ckpt.force {
					t.Fatal("setup: the checkpoint started while the ring had room is forced")
				}
			}
			// Appends no apply follows.
			for !w.ringLow() {
				if w.ringShort() || last > 100 {
					t.Fatalf("setup: the ring went short, or never low, with %d free segments", w.ringFree())
				}
				appendOne()
			}
			if !n.ringDue() {
				t.Fatalf("setup: the ring is low with %d free segments and no checkpoint is due", w.ringFree())
			}
			if n.ckpt == nil || !n.ckpt.force {
				t.Fatalf("the append of entry %d left the ring low, %d of 68 segments free, with a checkpoint due: checkpoint under way %v, forced %v; want a forced one",
					last, w.ringFree(), n.ckpt != nil, n.ckpt != nil && n.ckpt.force)
			}
		})
	}
}
