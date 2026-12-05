package sim

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TestRecordLog keeps calls with values in every place a value goes, and
// checks that they come back equal, that each value is kept once, and
// that keeping a call changed none of its messages.
func TestRecordLog(t *testing.T) {
	big := make([]byte, 3*arenaChunk/2)
	big[7] = 1
	kv := func(k, v string) *mvccpb.KeyValue {
		return &mvccpb.KeyValue{Key: []byte(k), Value: []byte(v), ModRevision: 3, Version: 1}
	}
	calls := []*Record{
		{
			Client: 1, Node: 2, Call: 10, Return: 20,
			req:  &pb.PutRequest{Key: []byte("a"), Value: []byte("v1"), PrevKv: true},
			Resp: &pb.PutResponse{Header: &pb.ResponseHeader{Revision: 4}, PrevKv: kv("a", "v0")},
		},
		{
			Client: 2, Call: 11, Return: 30,
			req: &pb.TxnRequest{
				Compare: []*pb.Compare{{Key: []byte("a"), Target: pb.Compare_VALUE, TargetUnion: &pb.Compare_Value{Value: []byte("v1")}}},
				Success: []*pb.RequestOp{
					{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("b"), Value: big}}},
					{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("a")}}},
					{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Success: []*pb.RequestOp{
						{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("c"), Value: []byte("v1")}}},
					}}}},
				},
			},
			Resp: &pb.TxnResponse{Header: &pb.ResponseHeader{Revision: 5}, Succeeded: true, Responses: []*pb.ResponseOp{
				{Response: &pb.ResponseOp_ResponsePut{ResponsePut: &pb.PutResponse{Header: &pb.ResponseHeader{Revision: 5}}}},
				{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{Kvs: []*mvccpb.KeyValue{kv("a", "v1")}, Count: 1}}},
				{Response: &pb.ResponseOp_ResponseTxn{ResponseTxn: &pb.TxnResponse{Responses: []*pb.ResponseOp{
					{Response: &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: &pb.DeleteRangeResponse{Deleted: 1, PrevKvs: []*mvccpb.KeyValue{kv("d", "")}}}},
				}}}},
			}},
		},
		{Client: 3, Call: 12, Return: 40, req: &pb.RangeRequest{Key: []byte("a")}, Err: rpctypes.ErrGRPCNoLeader, Ambiguous: false},
		{Client: 4, Call: 13, Return: 50, v3: true, req: &pb.LeaseGrantRequest{TTL: 3}, Resp: (*pb.LeaseGrantResponse)(nil), Err: rpctypes.ErrGRPCNoLeader},
		// Two sentinels with the same type and text stay apart.
		{Client: 6, Call: 15, Return: 70, req: &pb.RangeRequest{Key: []byte("b")}, Err: errRefused},
		{Client: 7, Call: 16, Return: 80, req: &pb.RangeRequest{Key: []byte("b")}, Err: errConnRefused},
		{
			Client: 5, Call: 14, Return: 60, req: &pb.DeleteRangeRequest{Key: []byte("a"), PrevKv: true},
			Resp: &pb.DeleteRangeResponse{Deleted: 1, PrevKvs: []*mvccpb.KeyValue{kv("a", "v1")}},
		},
	}
	l, err := newRecordLog()
	if err != nil {
		t.Fatal(err)
	}
	var before [][]byte
	for _, r := range calls {
		for _, m := range []proto.Message{r.req, r.Resp} {
			b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			before = append(before, b)
		}
		if err := l.add(r); err != nil {
			t.Fatal(err)
		}
	}
	var got []*Record
	for i, r := range calls {
		for j, m := range []proto.Message{r.req, r.Resp} {
			b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if string(b) != string(before[2*i+j]) {
				t.Errorf("keeping call %d changed its message %d", i, j)
			}
		}
	}
	got, err = l.records()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(calls) {
		t.Fatalf("%d calls back, want %d", len(got), len(calls))
	}
	for i, want := range calls {
		g := got[i]
		if g.Client != want.Client || g.Node != want.Node || g.Call != want.Call || g.Return != want.Return || g.Ambiguous != want.Ambiguous || g.v3 != want.v3 || !errors.Is(g.Err, want.Err) || !errors.Is(want.Err, g.Err) {
			t.Errorf("call %d: got %+v, want %+v", i, g, want)
		}
		if !proto.Equal(g.req, want.req) || !proto.Equal(g.Resp, want.Resp) || fmt.Sprintf("%T", g.Resp) != fmt.Sprintf("%T", want.Resp) {
			t.Errorf("call %d: got %v / %T %v, want %v / %T %v", i, g.req, g.Resp, g.Resp, want.req, want.Resp, want.Resp)
		}
	}
	// "v1" goes in five places, the big value in one, and "v0" and ""
	// in one each.
	if n := len(l.vals.spans); n != 4 {
		t.Errorf("%d values kept, want 4", n)
	}
	if &got[1].req.(*pb.TxnRequest).Success[2].GetRequestTxn().Success[0].GetRequestPut().Value[0] != &got[0].req.(*pb.PutRequest).Value[0] {
		t.Error("two calls with the same value hold two copies of it")
	}
}

// Each call gets a fresh proof wrapper and status error. Those equal
// statuses must occupy one record-log entry, not one shared hash chain
// whose insertions get quadratically more expensive (#900 review).
func TestRecordLogUnsentDialErrorsShareEntry(t *testing.T) {
	l, err := newRecordLog()
	if err != nil {
		t.Fatal(err)
	}
	const refusals = 64
	for i := range refusals {
		err := &unsentDialError{status.Error(codes.Unavailable, refusedDialMessage)}
		if err := l.add(&Record{Call: int64(i), Err: err, Ambiguous: ambiguous(err)}); err != nil {
			t.Fatal(err)
		}
	}
	if len(l.errs) != 1 {
		t.Fatalf("%d identical refused dials occupy %d error entries, want 1", refusals, len(l.errs))
	}
	for _, rec := range l.recs {
		if rec.err != 0 {
			t.Fatalf("identical refusal has error index %d, want 0", rec.err)
		}
	}
	// A raw status has no transport proof; neither it nor another status
	// may be merged with the proven-unsent refusals.
	for _, err := range []error{
		status.Error(codes.Unavailable, refusedDialMessage),
		&unsentDialError{status.Error(codes.Unavailable, "another description")},
		&unsentDialError{status.Error(codes.Internal, refusedDialMessage)},
	} {
		if err := l.add(&Record{Err: err, Ambiguous: ambiguous(err)}); err != nil {
			t.Fatal(err)
		}
	}
	if len(l.errs) != 4 {
		t.Fatalf("distinct errors occupy %d entries, want 4", len(l.errs))
	}
	recs, err := l.records()
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range recs[:refusals] {
		want := &unsentDialError{status.Error(codes.Unavailable, refusedDialMessage)}
		if r.Ambiguous || ambiguous(r.Err) || !errors.Is(r.Err, want) || !errors.Is(want, r.Err) || r.Err.Error() != want.Error() {
			t.Fatalf("refusal %d changed after decoding: %+v", i, r)
		}
	}
	if !recs[refusals].Ambiguous || !ambiguous(recs[refusals].Err) {
		t.Fatal("the raw status acquired an unsent proof during recording")
	}
}

// Each refusal of a request past a node's gRPC limit gets a fresh
// messageTooLargeError (refusedUnread): equal ones must share one
// record-log entry, keep the server's description, and stay apart from
// the bare status (#1022's review, Astra 2).
func TestRecordLogMessageTooLargeErrorsShareEntry(t *testing.T) {
	l, err := newRecordLog()
	if err != nil {
		t.Fatal(err)
	}
	const desc = "grpc: received message larger than max (1048583 vs. 577446)"
	refused := func() error { return &messageTooLargeError{status.Error(codes.ResourceExhausted, desc)} }
	const refusals = 64
	for i := range refusals {
		err := refused()
		if err := l.add(&Record{Call: int64(i), Err: err, Ambiguous: ambiguous(err)}); err != nil {
			t.Fatal(err)
		}
	}
	if len(l.errs) != 1 {
		t.Fatalf("%d identical refusals past the gRPC limit occupy %d error entries, want 1", refusals, len(l.errs))
	}
	bare := status.Error(codes.ResourceExhausted, desc)
	if err := l.add(&Record{Err: bare, Ambiguous: ambiguous(bare)}); err != nil {
		t.Fatal(err)
	}
	if len(l.errs) != 2 {
		t.Fatalf("a refusal and the bare status occupy %d entries, want 2", len(l.errs))
	}
	recs, err := l.records()
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range recs[:refusals] {
		if r.Ambiguous || ambiguous(r.Err) || !messageTooLarge(r.Err) || status.Convert(r.Err).Message() != desc {
			t.Fatalf("refusal %d changed after decoding: %+v (message %q)", i, r, status.Convert(r.Err).Message())
		}
	}
	if !recs[refusals].Ambiguous || messageTooLarge(recs[refusals].Err) {
		t.Fatal("the bare status became a refusal past the gRPC limit during recording")
	}
}

// Sticky ambiguity wrappers must also intern in constant space, retain
// raw/status error formatting, and stay distinct from a first rejection.
func TestRecordLogAmbiguousRetryErrorsShareEntry(t *testing.T) {
	for _, tc := range []struct {
		name     string
		newError func() error
	}{
		{"status", func() error { return status.Error(codes.Unavailable, "etcdserver: no leader") }},
		{"raw", func() error { return errConnRefused }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := newRecordLog()
			if err != nil {
				t.Fatal(err)
			}
			transport := new(callTransport)
			transport.prior.Store(true)
			for range 64 {
				err := transport.finish(tc.newError())
				if err := l.add(&Record{Err: err, Ambiguous: ambiguous(err)}); err != nil {
					t.Fatal(err)
				}
			}
			if len(l.errs) != 1 {
				t.Fatalf("64 ambiguous retries occupy %d error entries, want 1", len(l.errs))
			}
			bare := tc.newError()
			if err := l.add(&Record{Err: bare, Ambiguous: ambiguous(bare)}); err != nil {
				t.Fatal(err)
			}
			if len(l.errs) != 2 {
				t.Fatal("a first rejection was merged with an ambiguous retry")
			}
			recs, err := l.records()
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range recs[:64] {
				if !r.Ambiguous || !ambiguous(r.Err) || r.Err.Error() != bare.Error() || !errors.Is(r.Err, bare) {
					t.Fatalf("ambiguous retry changed after decoding: %+v", r)
				}
				got, want := historyError(r.Err, true), historyError(bare, true)
				if got.Code != want.Code || got.Message != want.Message {
					t.Fatalf("recorded error %+v, want %+v", got, want)
				}
			}
			if recs[64].Ambiguous || ambiguous(recs[64].Err) {
				t.Fatal("a first rejection acquired an earlier possible effect")
			}
		})
	}
}

// chunkStore is a Store in memory for TestArenaSpills, which fails every
// read once fail is set.
type chunkStore struct {
	slots map[int64][]byte
	fail  error
	gets  int
}

func (c *chunkStore) Put(_ any, p []byte) (int64, error) {
	if c.slots == nil {
		c.slots = map[int64][]byte{}
	}
	at := int64(len(c.slots)) * int64(len(p))
	c.slots[at] = slices.Clone(p)
	return at, nil
}

func (c *chunkStore) Get(off int64, p []byte) error {
	c.gets++
	if c.fail != nil {
		return c.fail
	}
	for at, b := range c.slots {
		if off >= at && off+int64(len(p)) <= at+int64(len(b)) {
			copy(p, b[off-at:])
			return nil
		}
	}
	return fmt.Errorf("no slot holds %d bytes at %d", len(p), off)
}

// TestArenaSpills checks that an arena with a store keeps only its newest
// arenaKeep chunks in memory, sends the older ones of arenaChunk bytes to
// the store and reads back what was added from either, that a slice larger
// than a chunk stays in memory, and that a failed read of the store is the
// run's error (keptPages).
func TestArenaSpills(t *testing.T) {
	store := &chunkStore{}
	kept := &keptPages{pages: store}
	a := arena{store: kept}
	var spans []span
	var want [][]byte
	for i := range 3 * (arenaKeep + 4) {
		n := arenaChunk / 3
		if i == 5 {
			n = arenaChunk + 1
		}
		b := bytes.Repeat([]byte{byte(i)}, n)
		spans, want = append(spans, a.add(b)), append(want, b)
	}
	if inMem := slices.IndexFunc(a.chunks, func(c []byte) bool { return c != nil }); len(store.slots) == 0 || inMem < 0 {
		t.Fatalf("%d chunks in the store, %d in all", len(store.slots), len(a.chunks))
	}
	if n := len(a.chunks) - len(store.slots); n > arenaKeep+1 {
		t.Errorf("%d chunks of %d stay in memory, want %d at most and the large one", n, len(a.chunks), arenaKeep)
	}
	for i, s := range spans {
		if !bytes.Equal(a.bytes(s), want[i]) {
			t.Fatalf("slice %d reads otherwise than it was added", i)
		}
	}
	if kept.err != nil {
		t.Fatal(kept.err)
	}
	errGone := errors.New("the runner's disk is gone")
	store.fail = errGone
	a.bytes(spans[0])
	if !errors.Is(kept.err, errGone) {
		t.Errorf("a failed read left %v, want %v", kept.err, errGone)
	}
}
