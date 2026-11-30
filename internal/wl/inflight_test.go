package wl

import (
	"encoding/binary"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

// testOp is an op of testBatch.
type testOp struct {
	kind uint8
	msg  []byte
}

// testBatch is a batch of ops as a node proposes it.
func testBatch(ops ...testOp) []byte {
	b := make([]byte, batchHdr)
	binary.LittleEndian.PutUint32(b[0:], 1)
	binary.LittleEndian.PutUint64(b[4:], 1)
	binary.LittleEndian.PutUint32(b[12:], uint32(len(ops)))
	copy(b[17:], magic)
	for _, o := range ops {
		var h [opHdr]byte
		h[0] = o.kind
		binary.LittleEndian.PutUint32(h[1:], uint32(len(o.msg)))
		b = append(append(b, h[:]...), o.msg...)
	}
	return b
}

// txnOf is a Txn whose success branch holds ops and failure branch fail,
// each a RequestOp's put (2) or Txn (4) as (field, message).
func txnOf(success, fail []testOp) []byte {
	var b []byte
	for _, o := range success {
		b = appendBytesField(b, 2, appendBytesField(nil, int(o.kind), o.msg))
	}
	for _, o := range fail {
		b = appendBytesField(b, 3, appendBytesField(nil, int(o.kind), o.msg))
	}
	return b
}

// A batch's puts are counted as the history its apply may push at most
// (#1038's margin ruling): a put one, a Txn its branch with more, a
// nested Txn's too; a delete none.
func TestABatchsPutsAreCounted(t *testing.T) {
	put := testOp{2, putOf("/k", "v")}
	nested := txnOf([]testOp{put, put}, []testOp{put, put, put, put, put})
	for _, c := range []struct {
		name string
		data []byte
		want int64
	}{
		{"a put", testBatch(testOp{kPut, putOf("/k", "v")}), 1},
		{"a delete", testBatch(testOp{kDel, []byte{0x0a, 1, 'k'}}), 0},
		{"a Txn, its branch with more", testBatch(testOp{kTxn, txnOf([]testOp{put, put, put}, []testOp{put})}), 3},
		{"a nested Txn, its branch with more", testBatch(testOp{kTxn, txnOf([]testOp{put, {4, nested}}, nil)}), 6},
		{"puts and a Txn", testBatch(testOp{kPut, putOf("/a", "v")}, testOp{kPut, putOf("/b", "v")}, testOp{kTxn, txnOf(nil, []testOp{put, put})}), 4},
		{"not a batch", []byte("not a batch at all, longer than a header"), 0},
	} {
		if got := batchPutCount(c.data); got != c.want {
			t.Errorf("%s: %d puts counted, want %d", c.name, got, c.want)
		}
	}
}

// The history of the entries committed and not yet applied is counted
// from their batches' puts: entries past the commit are not, entries a new
// leader's replace are counted anew, and applied entries leave the count.
func TestTheBacklogCountsTheCommittedPutsNotYetApplied(t *testing.T) {
	n, _, _ := capNode(t, 0)
	entry := func(index uint64, puts int) *pb.Entry {
		var ops []testOp
		for range puts {
			ops = append(ops, testOp{kPut, putOf("/k", "v")})
		}
		return &pb.Entry{Index: new(index), Type: pb.EntryNormal.Enum(), Data: testBatch(ops...)}
	}
	n.noteBacklog([]*pb.Entry{entry(1, 10), entry(2, 10), entry(3, 10), entry(4, 10), entry(5, 10)})
	n.applied, n.commit = 1, 3
	if got := n.backlogPushes(); got != 20 {
		t.Fatalf("entries 2 and 3 committed, not applied: %d pushes counted, want 20", got)
	}
	n.noteBacklog([]*pb.Entry{entry(3, 1), entry(4, 1)})
	n.commit = 4
	if got := n.backlogPushes(); got != 12 {
		t.Fatalf("entries 3 and 4 replaced, of one put each: %d pushes counted, want 12", got)
	}
	n.applied = 4
	if got := n.backlogPushes(); got != 0 {
		t.Fatalf("every committed entry applied: %d pushes counted, want none", got)
	}
}

// A member refuses a write as too many requests once the growth it holds
// for its writes in flight would pass its share of the margin, but takes
// a write alone whatever its growth, and one that grows nothing.
func TestAWritePastTheShareInFlightIsTooManyRequests(t *testing.T) {
	n, _, _ := capNode(t, 0)
	share := n.tablesShare()
	if n.tooManyInFlight(10 * share) {
		t.Fatal("a write alone, with nothing held, was refused")
	}
	n.capHeld = share - 10
	if !n.tooManyInFlight(20) {
		t.Fatalf("a write past the share with %d bytes held was taken", n.capHeld)
	}
	if n.tooManyInFlight(10) || n.tooManyInFlight(0) {
		t.Fatal("a write within the share, or growing nothing, was refused")
	}
}

// A member refuses writes as too many requests once its commit runs more
// than maxApplyGap entries ahead of its applied index, as etcd does, or
// once its committed entries not yet applied push history past its share.
func TestAnApplyLagRefusesWrites(t *testing.T) {
	n, _, _ := capNode(t, 0)
	n.applied, n.commit = 100, 100+maxApplyGap
	if n.applyLags() {
		t.Fatalf("a gap of %d entries refused writes", maxApplyGap)
	}
	n.commit++
	if !n.applyLags() {
		t.Fatalf("a gap of %d entries took writes", maxApplyGap+1)
	}
	n.applied, n.commit = 0, 1
	puts := int(n.tablesShare()/histEntSize) + 1
	var ops []testOp
	for range puts {
		ops = append(ops, testOp{kPut, putOf("/k", "v")})
	}
	n.noteBacklog([]*pb.Entry{{Index: new(uint64(1)), Type: pb.EntryNormal.Enum(), Data: testBatch(ops...)}})
	if !n.applyLags() {
		t.Fatalf("one entry of %d puts committed and not applied took writes", puts)
	}
}
