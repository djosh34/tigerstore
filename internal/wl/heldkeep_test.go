package wl

import (
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

// heldPair is a node whose log holds entries 1 and 2, their data let go
// to the log, with the commits of those in sync not durable yet; it
// applies both in one apply, which waits for the first.
func heldPair(t *testing.T, log logReader, l *memLog, sync []uint64) *node {
	t.Helper()
	n, _ := testNode(t)
	n.members = []member{{id: 1}, {id: 2}, {id: 3}}
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.storage = newLogStorage(log)
	var ents []*pb.Entry
	for _, w := range []string{emptyBatch(1), emptyBatch(2)} {
		i := uint64(len(ents) + 1)
		e := &pb.Entry{Index: new(i), Term: new(uint64(1)), Data: []byte(w)}
		if err := n.storage.append([]*pb.Entry{e}, []int64{addRecord(l, e)}); err != nil {
			t.Fatal(err)
		}
		ents = append(ents, e)
	}
	n.wal.stable = int64(len(l.b))
	n.wal.durableHS = &pb.HardState{}
	n.mustSync = sync
	if err := n.storageApply(&pb.Message{Entries: ents}); err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		n.storage.letGo(e)
	}
	return n
}

// heldEntryBytes is the entries' data the node's held applies keep.
func heldEntryBytes(n *node) (b int) {
	for _, h := range n.notDurable {
		for _, e := range h.m.GetEntries() {
			b += len(e.GetData())
		}
	}
	return b
}

// #992's review (Astra's 6, Opus's 5): an apply that waits for its commit's
// sync keeps none of its entries' data, Raft's or read back, however long
// it waits: entry 1's sync lands, the apply reads its entries back,
// applies 1, and waits again at 2, whose commit is not durable yet. Kept
// as read back, the data lay on the heap outside the budget's worst case
// while it waited.
func TestAHeldApplyKeepsNoEntryWhileItWaits(t *testing.T) {
	l := &memLog{}
	n := heldPair(t, l, l, []uint64{1, 2})
	if len(n.notDurable) != 1 || heldEntryBytes(n) != 0 {
		t.Fatalf("%d applies held, keeping %d bytes of entries: want one keeping none", len(n.notDurable), heldEntryBytes(n))
	}
	n.wal.durableHS = &pb.HardState{Commit: new(uint64(1))}
	if err := n.resumeApplies(); err != nil {
		t.Fatal(err)
	}
	if n.applied != 1 || len(n.notDurable) != 1 {
		t.Fatalf("applied %d with %d applies held, want 1 applied and the apply held again at 2", n.applied, len(n.notDurable))
	}
	if b := heldEntryBytes(n); b != 0 {
		t.Fatalf("the apply held again at 2 keeps %d bytes of the entries it read back", b)
	}
	n.wal.durableHS = &pb.HardState{Commit: new(uint64(2))}
	if err := n.resumeApplies(); err != nil || n.applied != 2 {
		t.Fatalf("applied %d (%v), want 2", n.applied, err)
	}
}

// #992's review (Opus's 5): a held apply whose entries the storage reads
// back short fails the node, rather than apply fewer than Raft handed it.
// The storage answers short, with no error, for entries out of the page
// cache (errAway) up to Raft's applied index.
func TestAHeldApplyReadBackShortFails(t *testing.T) {
	l := &memLog{}
	n := heldPair(t, &awayLog{memLog: l}, l, []uint64{1})
	n.storage.raftApplied = func() uint64 { return 2 }
	n.wal.durableHS = &pb.HardState{Commit: new(uint64(2))}
	err := n.resumeApplies()
	if err == nil {
		t.Fatalf("a held apply read back short: no error, %d applied, want it failed", n.applied)
	}
}

// #992's review (Astra's 6): a fenced removal keeps none of its apply's
// entries while it waits for its notices: the removal's change is parsed,
// and the apply's responses were stepped (leaveApplied).
func TestAFencedRemovalKeepsNoEntry(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.rn = newTestRawNode(t)
	n.applied = 8
	n.wal.durableHS = &pb.HardState{Commit: new(uint64(10))}
	if err := n.storageApply(removalApply(t, n.id)); err != nil {
		t.Fatal(err)
	}
	if n.selfRemoval.apply == nil {
		t.Fatal("the removal was not fenced")
	}
	if k := len(n.selfRemoval.apply.GetEntries()); k != 0 {
		t.Fatalf("the fenced removal keeps %d entries of its apply", k)
	}
}
