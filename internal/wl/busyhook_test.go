package wl

import (
	"encoding/binary"
	"testing"

	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"
)

// A forwarded batch the leader refused answers each write with the error
// of the alarms up now that forbade it as it came, and only the others
// as too many requests (refused), as testBusy sees (#1139's re-check):
// with NOSPACE up, a put that came under it gets NOSPACE and is never
// refused as busy; a delete, which NOSPACE allows, and a put that came
// before the alarm, are busy, neither forbidden as of its admission. With
// refused's alarm check gone, the first put was refused as busy under
// the alarm that forbade it, as #1039's bug did on the share's path.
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
	n.noSpace = true
	b := watchBusy(t)
	const seq = 7
	batch := &n.fwd[seq&(fwdSlots-1)]
	*batch = fwdBatch{seq: seq}
	for i, w := range []struct {
		kind  uint8
		flags uint8
	}{
		{kPut, alarmFlags(kPut, put)}, // came under NOSPACE
		{kDel, alarmFlags(kDel, del)}, // NOSPACE allows it
		{kPut, 0},                     // came before the alarm
	} {
		sid := uint32(2*i + 1)
		c.newStream(sid, w.kind)
		batch.handles = append(batch.handles, mkHandle(c, sid))
		batch.flags = append(batch.flags, w.flags)
	}
	refusal := make([]byte, 9)
	binary.LittleEndian.PutUint64(refusal[1:], seq)
	n.refused(refusal)
	b.check(t, -1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.seen[busyForward] != 2 {
		t.Fatalf("%d forwarded writes refused as too many requests, want 2: the delete and the put that came before the alarm (%v)", b.seen[busyForward], b.seen)
	}
}
