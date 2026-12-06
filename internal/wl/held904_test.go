package wl

import (
	"fmt"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"
)

// A held reply over many small records counts no more than its client's
// whole budget, the client pool and the reserve (#904). A DeleteRange
// with prev_kv over 65,536 keys of four bytes and values of one, its
// reply admitted at 1.3 MB of records, held each by a reference and its
// state, 128 bytes a key: 8.4 MB at 83 MiB, past the 7.5 MB of the pool
// and the reserve. A record no larger than holding its state takes is now
// kept as its bytes. The reply then goes out whole, as main sends it.
func TestAHeldReplyOverManySmallRecordsStaysWithinTheClientsBudget(t *testing.T) {
	c, s, st, log := replyRoomClient(t)
	n := c.node
	n.sizes = sizeFor(83 << 20)
	n.connOut = n.sizes.connOut(2) // another client shares what waits to be sent
	n.clients = 2
	s.kind = kDel
	const keys = 1 << 16
	for i := range keys {
		putValue(t, st, log, fmt.Sprintf("%04x", i), "v")
	}
	n.reserved = n.sizes.reserve() // the reserve is spent: the reply waits
	del := appendVarintField(appendBytesField(appendBytesField(nil, 1, []byte{0}), 2, []byte{0}), 3, 1)
	if err := n.applyDel(del, c, s); err != nil {
		t.Fatal(err)
	}
	if len(n.heldReplies) != 1 {
		t.Fatalf("%d held replies, want the DeleteRange's", len(n.heldReplies))
	}
	whole := n.sizes.clientPool + n.sizes.reserve()
	counted := n.heldReplies[0].counted
	t.Logf("the held reply counts %d bytes, against the pool and the reserve's %d", counted, whole)
	if int64(counted) > whole {
		t.Fatalf("the held reply counts %d bytes, past the client pool and the reserve's %d", counted, whole)
	}
	n.reserved = 0
	n.roomFreed = true
	n.serveRoomWait()
	if len(n.heldReplies) != 0 || len(c.flow.held) == 0 {
		t.Fatal("the held reply was not sent once the reserve had room")
	}
	var reply pb.DeleteRangeResponse
	if err := proto.Unmarshal(c.flow.held[0].data[5:], &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Deleted != keys || len(reply.PrevKvs) != keys {
		t.Fatalf("the reply deleted %d keys with %d records before, want %d", reply.Deleted, len(reply.PrevKvs), keys)
	}
	for i, kv := range reply.PrevKvs {
		if string(kv.Key) != fmt.Sprintf("%04x", i) || string(kv.Value) != "v" {
			t.Fatalf("record %d: %q = %q", i, kv.Key, kv.Value)
		}
	}
}
