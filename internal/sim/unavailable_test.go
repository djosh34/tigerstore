package sim

import (
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"
)

// After the quorum is lost, no call that needs one succeeds: a
// linearizable read, a read-only Txn or a lease renewal answered after it
// fails the check, as a write does. A serializable read may be answered,
// and a call that started before the loss may succeed (#772).
func TestNoCallThatNeedsAQuorumSucceedsAfterItsLoss(t *testing.T) {
	check := func(req proto.Message, call int64) error {
		s := &Sim{t0: time.Now(), quorumLostAt: 10 * Second}
		s.lossWrite.tried, s.lossWrite.err = true, errClientTimeout
		return s.checkUnavailable(&Result{History: []*Record{{Client: 1, Call: call, Return: call + Millisecond, req: req}}})
	}
	readOnlyTxn := &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("k")}}}}}
	for _, req := range []proto.Message{&pb.RangeRequest{Key: []byte("k")}, readOnlyTxn, &pb.LeaseKeepAliveRequest{ID: 5}, &pb.PutRequest{Key: []byte("k")}} {
		if check(req, 11*Second) == nil {
			t.Errorf("%T answered after the loss passed", req)
		}
		if err := check(req, 9*Second); err != nil {
			t.Errorf("%T answered before the loss failed: %v", req, err)
		}
	}
	if err := check(&pb.RangeRequest{Key: []byte("k"), Serializable: true}, 11*Second); err != nil {
		t.Errorf("a serializable read after the loss failed: %v", err)
	}
	serialTxn := &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("k"), Serializable: true}}}}}
	if err := check(serialTxn, 11*Second); err != nil {
		t.Errorf("a Txn of serializable reads after the loss failed: %v", err)
	}
}

// The run's own write after a quorum loss must fail and stay out of the
// committed log, so that a run whose clients tried no write after the
// loss still checks one (#772).
func TestTheRunsOwnWriteAfterALossMustFail(t *testing.T) {
	s := &Sim{t0: time.Now(), quorumLostAt: 10 * Second}
	if s.checkUnavailable(&Result{}) == nil {
		t.Error("the run's own write after the loss was never made, and the check passed")
	}
	s.lossWrite.skipped = true
	if err := s.checkUnavailable(&Result{}); err != nil {
		t.Errorf("the run ended with no node up to write through, and the check failed: %v", err)
	}
	s.lossWrite.skipped, s.lossWrite.tried = false, true
	if s.checkUnavailable(&Result{}) == nil {
		t.Error("the run's own write after the loss succeeded, and the check passed")
	}
	s.lossWrite.err = errClientTimeout
	if err := s.checkUnavailable(&Result{}); err != nil {
		t.Errorf("the run's own write timed out, and the check failed: %v", err)
	}
	if s.checkUnavailable(&Result{Log: []proto.Message{&pb.PutRequest{Key: []byte(lossKey)}}}) == nil {
		t.Error("the run's own write is in the committed log, and the check passed")
	}
}
