package main

import (
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/wl"
)

// TestAnAlarmInTheCommittedLogChangesNoKey is #948's decode: a full disk's
// NOSPACE and the harness's disarm of it are alarm ops in the committed
// log, which change no key, as an auth request does not. decodeBatch
// leaves them out; before, the committed log's decode failed on them with
// "the history format has no *etcdserverpb.AlarmRequest", and the run had
// no committed log to check.
func TestAnAlarmInTheCommittedLogChangesNoKey(t *testing.T) {
	var ops []wl.Op
	for _, action := range []pb.AlarmRequest_AlarmAction{pb.AlarmRequest_ACTIVATE, pb.AlarmRequest_DEACTIVATE} {
		req, err := proto.Marshal(&pb.AlarmRequest{Action: action, MemberID: 2, Alarm: pb.AlarmType_NOSPACE})
		if err != nil {
			t.Fatal(err)
		}
		ops = append(ops, wl.Op{Kind: wl.OpAlarm, Req: req})
	}
	reqs, err := decodeBatch(wl.AppendBatch(nil, wl.Batch{Origin: 1, Seq: 1, Format: 1, Ops: ops}))
	if err != nil || len(reqs) != 0 {
		t.Fatalf("a batch of a NOSPACE alarm and its disarm decodes as %v, %v; want no requests", reqs, err)
	}
}
