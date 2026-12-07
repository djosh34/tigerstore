package wl

import (
	"fmt"
	"strings"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"
)

// A Txn whose sorted range is past what the planned sorted Ranges leave
// of the room is answered with that room (#1021's re-check): with client
// b's sort holding half of it, the Txn's over three quarters of what fits
// is refused past the half left, as applyTxn sends it.
func TestATxnsSortRefusalNamesTheRoomLeft(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(1, 0)
	n.sizes = sizeFor(83 << 20)
	fit := int(n.selRoom() / selKeySize)
	for i := range fit * 3 / 4 {
		id, err := st.intern(fmt.Appendf(nil, "/k/%07d", i))
		if err != nil {
			t.Fatal(err)
		}
		st.rev++
		if _, err := st.put(id, []byte("v"), 0, st.rev, l.add("v"), false); err != nil {
			t.Fatal(err)
		}
	}
	st.endApply()
	n.connOut = n.sizes.connOut(2)
	var cs [2]*client
	for i := range cs {
		cl := newClient(&handoff{fd: -1, plain: true}, n)
		cl.takeBufs()
		cl.idx, cl.gen = i, 1
		cl.flow.conn = 1 << 30
		n.socks, n.gens = append(n.socks, cl), append(n.gens, 1)
		n.clients = i + 1
		cs[i] = cl
	}
	a, b := cs[0], cs[1]
	sb := b.newStream(1, kRange)
	sb.win = 8
	m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, fmt.Appendf(nil, "/k/%07d", fit/2))
	m = appendVarintField(m, 3, uint64(fit/2))
	m = appendVarintField(m, 5, 2) // descending
	m = appendVarintField(m, 6, 3) // by mod revision
	n.startBig(b, sb, appendVarintField(m, 8, 1))
	if len(n.bigs) != 1 || !n.bigs[0].planned {
		t.Fatalf("b's sort of half the room: %d ranges queued; want it planned", len(n.bigs))
	}
	req, err := proto.Marshal(&pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{
		Key: []byte("/k/"), RangeEnd: []byte("/l"), Limit: 1, KeysOnly: true,
		SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_MOD,
	}}}}})
	if err != nil {
		t.Fatal(err)
	}
	sa := a.newStream(1, kTxn)
	if err := n.applyTxn(req, l.add(string(req)), a, sa); err != nil {
		t.Fatal(err)
	}
	st.endApply()
	left := n.selRoom() - int64(fit/2)*selKeySize
	want := fmt.Sprintf("refused past %d keys at this node's memory budget and the sorted ranges it sends now: its sort holds %d bytes a key at once, within %d bytes", left/selKeySize, selKeySize, left)
	if got := trailerMessage(t, a); !strings.Contains(got, want) {
		t.Fatalf("a Txn's sort over %d keys, half the room held: answered %q; want %q", fit*3/4, got, want)
	}
}

// A room held past its whole, which the count never reaches, still holds
// nothing, not less than nothing (#1021's re-check): a Txn's sort of no
// candidate is answered, of one refused past 0 keys. Below 0, the sort of
// none was refused too.
func TestASortWithTheRoomOverHeldRefusesOnlyWhatItHolds(t *testing.T) {
	st, l := newTestStore(t)
	defer func() { _ = st.close() }()
	n := &node{st: st, sizes: sizeFor(83 << 20)}
	n.connOut = n.sizes.connOut(1)
	id, err := st.intern([]byte("/k/0"))
	if err != nil {
		t.Fatal(err)
	}
	st.rev++
	if _, err := st.put(id, []byte("v"), 0, st.rev, l.add("v"), false); err != nil {
		t.Fatal(err)
	}
	st.endApply()
	n.sortBytes = n.selRoom() + selKeySize // by hand: the count never gets here
	none := rangeReq{key: []byte("/m/"), end: []byte("/n"), limit: 1, keysOnly: true, sortTarget: sortByMod, sortOrder: sortDescend}
	tr := txnRun{reply: true}
	if _, _, err := n.txnRange(&tr, &none); err != nil || tr.selFull {
		t.Fatalf("a Txn's sort of no candidate, the room over-held: refused %v, %v; want it answered", tr.selFull, err)
	}
	one := rangeReq{key: []byte("/k/"), end: []byte("/l"), limit: 1, keysOnly: true, sortTarget: sortByMod, sortOrder: sortDescend}
	tr = txnRun{reply: true}
	if _, _, err := n.txnRange(&tr, &one); err != nil || !tr.selFull || tr.selRoom != 0 {
		t.Fatalf("a Txn's sort of one candidate, the room over-held: refused %v past %d bytes, %v; want it refused past 0", tr.selFull, tr.selRoom, err)
	}
}
