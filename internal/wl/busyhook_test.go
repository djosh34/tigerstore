package wl

import (
	"encoding/binary"
	"slices"
	"testing"

	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"
)

// A forwarded batch the leader refused answers each write with the error
// of the alarms up now that forbid it, and only the others as too many
// requests (refused), as testBusy sees (#1139's re-check): with NOSPACE
// up, a put gets NOSPACE and is never refused as busy, whether it came
// under the alarm or before it was applied (#1140: the batch kept flags
// only while an alarm was up, so a put that came before was answered
// busy); a delete, which NOSPACE allows, is busy. With refused's alarm
// check gone, the first put was refused as busy under the alarm that
// forbade it, as #1039's bug did on the share's path.
func TestAForwardedWriteTheAlarmForbadeIsNeverRefusedAsBusy(t *testing.T) {
	n, c, _ := capNode(t, 1<<20)
	put, err := proto.Marshal(&etcdpb.PutRequest{Key: []byte("/k"), Value: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	del, err := proto.Marshal(&etcdpb.DeleteRangeRequest{Key: []byte("/k")})
	if err != nil {
		t.Fatal(err)
	}
	// The batch takes its writes with no alarm up; NOSPACE is applied
	// before the leader's refusal comes.
	b := watchBusy(t)
	const seq = 7
	for i, w := range []struct {
		kind uint8
		msg  []byte
	}{{kPut, put}, {kDel, del}, {kPut, put}} {
		sid := uint32(2*i + 1)
		c.newStream(sid, w.kind)
		n.addOp(mkHandle(c, sid), w.kind, w.msg)
	}
	batch := &n.fwd[seq&(fwdSlots-1)]
	*batch = fwdBatch{seq: seq, handles: slices.Clone(n.batchOwn), flags: slices.Clone(n.batchFlags)}
	n.noSpace = true
	refusal := make([]byte, 9)
	binary.LittleEndian.PutUint64(refusal[1:], seq)
	n.refused(refusal)
	b.check(t, -1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.seen[busyForward] != 1 {
		t.Fatalf("%d forwarded writes refused as too many requests, want 1, the delete: the puts, which came before NOSPACE was applied, get its error (%v)", b.seen[busyForward], b.seen)
	}
}
