package wl

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcgzip "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TestTheRequestFlagsBindAsEtcds is #947: --max-txn-ops and
// --max-request-bytes were dropped, and wl took etcd's defaults whatever
// they said. With 5 operations and 64 KiB, as etcd: a Txn of 6 operations
// is refused, a put past 64 KiB is refused as too large, and a message
// past 64 KiB and gRPC's 512 KiB of overhead is refused before it is read.
func TestTheRequestFlagsBindAsEtcds(t *testing.T) {
	const limit = 64 << 10
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) { c.MaxRequestBytes, c.MaxTxnOps = limit, 5 }
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	puts := func(k int) []clientv3.Op {
		var ops []clientv3.Op
		for i := range k {
			ops = append(ops, clientv3.OpPut(fmt.Sprintf("/txn/%d", i), "v"))
		}
		return ops
	}
	if _, err := c.Txn(ctx).Then(puts(5)...).Commit(); err != nil {
		t.Errorf("a Txn of 5 operations: %v", err)
	}
	if _, err := c.Txn(ctx).Then(puts(6)...).Commit(); !errors.Is(err, rpctypes.ErrTooManyOps) {
		t.Errorf("a Txn of 6 operations: %v; want %v", err, rpctypes.ErrTooManyOps)
	}
	if _, err := c.Put(ctx, "/small", string(make([]byte, limit-1024))); err != nil {
		t.Errorf("a put under the limit: %v", err)
	}
	if _, err := c.Put(ctx, "/large", string(make([]byte, limit+1024))); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("a put past the limit: %v; want %v", err, rpctypes.ErrRequestTooLarge)
	}
	if _, err := c.Put(ctx, "/huge", string(make([]byte, limit+grpcOverhead+1))); status.Code(err) != codes.ResourceExhausted {
		t.Errorf("a put past the limit and gRPC's overhead: %v; want ResourceExhausted", err)
	}
}

// TestAWritesChecksRunInEtcdsOrder is #1082: etcd checks a write against
// the quota, then for what it holds (the op count, duplicate keys), then
// for its size as proposed. wl checked the size first and the quota
// last: a Txn past the op count and the size was refused as too large,
// and one past the quota and the op count as too many operations, with
// no NOSPACE alarm.
func TestAWritesChecksRunInEtcdsOrder(t *testing.T) {
	const limit = 64 << 10
	for _, c := range []struct {
		name  string
		quota int64
		value int
		want  error
	}{
		{"past the op count and the size", -1, 20 << 10, rpctypes.ErrTooManyOps},
		{"past the quota and the op count", 32 << 10, 8 << 10, rpctypes.ErrNoSpace},
	} {
		t.Run(c.name, func(t *testing.T) {
			tc := newTestClusterOf(t, 1, func(tc *testCluster) {
				tc.config = func(cfg *Config) { cfg.MaxRequestBytes, cfg.MaxTxnOps, cfg.QuotaBackendBytes = limit, 5, c.quota }
			})
			cl := tc.client(t)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			var ops []clientv3.Op
			for i := range 6 {
				ops = append(ops, clientv3.OpPut(fmt.Sprintf("/order/%d", i), strings.Repeat("v", c.value)))
			}
			if _, err := cl.Txn(ctx).Then(ops...).Commit(); !errors.Is(err, c.want) {
				t.Errorf("a Txn of 6 puts of %d bytes, %s: %v; want %v, as etcd answers it", c.value, c.name, err, c.want)
			}
		})
	}
}

// TestAManyOpTxnPastTheQuotaIsRefused is #968's review: the quota let a
// Txn in without reading it when its bytes and the metadata of 128
// operations fit, etcd's default --max-txn-ops. With --max-txn-ops 1024,
// the ceiling, a Txn of 1024 puts of 800 bytes is about 0.84 MB on the
// wire, under a quota of 1 MiB with 128 operations' metadata, and about
// 1.09 MB of etcd's cost: past the quota, etcd refuses it with NOSPACE.
// (It was 10000 small puts before the ceiling; with values of 1000 bytes,
// the old count was past the quota too, and the test showed nothing:
// #968's re-check.)
func TestAManyOpTxnPastTheQuotaIsRefused(t *testing.T) {
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) { c.MaxTxnOps, c.QuotaBackendBytes = MaxTxnOpsCeiling, 1<<20 }
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var ops []clientv3.Op
	for i := range MaxTxnOpsCeiling {
		ops = append(ops, clientv3.OpPut(fmt.Sprintf("/q/%04d", i), strings.Repeat("v", 800)))
	}
	if _, err := c.Txn(ctx).Then(ops...).Commit(); !errors.Is(err, rpctypes.ErrNoSpace) {
		t.Fatalf("a Txn of 1024 puts of 800 bytes, about 1.09 MB of etcd's cost, past a quota of 1 MiB: %v; want %v", err, rpctypes.ErrNoSpace)
	}
}

// TestAWatchSplitsFragmentsAtEtcdsLimit is #968's review: etcd's watch
// splits a fragmented response at --max-request-bytes and gRPC's 512 KiB
// overhead (MaxRequestBytesWithOverhead), and wl split it at
// --max-request-bytes alone. Three events of 800 KiB come as two then one
// (1.6 MiB, then past 2 MiB), not one by one.
func TestAWatchSplitsFragmentsAtEtcdsLimit(t *testing.T) {
	tc := newTestClusterOf(t, 1, nil)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var first int64
	for i := range 3 {
		r, err := c.Put(ctx, fmt.Sprintf("/frag/%d", i), strings.Repeat("v", 800<<10))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = r.Header.Revision
		}
	}
	w, err := etcdpb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Send(&etcdpb.WatchRequest{RequestUnion: &etcdpb.WatchRequest_CreateRequest{CreateRequest: &etcdpb.WatchCreateRequest{
		Key: []byte("/frag/"), RangeEnd: []byte("/frag0"), StartRevision: first, Fragment: true,
	}}}); err != nil {
		t.Fatal(err)
	}
	var got []string
	for events := 0; events < 3; {
		r, err := w.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if r.Created {
			continue
		}
		events += len(r.Events)
		got = append(got, fmt.Sprintf("%d events, fragment %v", len(r.Events), r.Fragment))
	}
	if want := []string{"2 events, fragment true", "1 events, fragment false"}; !slices.Equal(got, want) {
		t.Fatalf("three events of 800 KiB came as %q; want %q", got, want)
	}
}

// #968's review (Astra 2, Opus 7): an explicit 0 is taken as it is.
// --max-txn-ops 0 refuses a Txn of one operation, as etcd does, and
// --max-request-bytes 0 refuses every client write as too large, as
// etcd's check does; taken as etcd's default, both were let in. Unlike
// etcd, which at that 0 fails its own member announcement and serves no
// client, the node serves reads (README's differences; #968's re-check).
func TestExplicitZeroRequestFlags(t *testing.T) {
	for _, c := range []struct {
		name     string
		set      func(*Config)
		op       func(context.Context, *clientv3.Client) error
		want     error
		readable bool
	}{
		{"max-txn-ops 0", func(c *Config) { c.MaxRequestBytes, c.MaxTxnOps, c.RequestLimitsSet = MaxRequestBytes, 0, true }, func(ctx context.Context, cl *clientv3.Client) error {
			_, err := cl.Txn(ctx).Then(clientv3.OpPut("/z", "v")).Commit()
			return err
		}, rpctypes.ErrTooManyOps, true},
		{"max-request-bytes 0", func(c *Config) { c.MaxRequestBytes, c.MaxTxnOps, c.RequestLimitsSet = 0, 128, true }, func(ctx context.Context, cl *clientv3.Client) error {
			_, err := cl.Put(ctx, "/z", "v")
			return err
		}, rpctypes.ErrRequestTooLarge, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.config = c.set })
			// No write is taken at --max-request-bytes 0: the client
			// waits for the node to answer, not for a write.
			cl := tc.rawClient(t, tc.endpoints...)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			var err error
			// Retried while the node elects itself; taken, it stops.
			for err = c.op(ctx, cl); err != nil && !errors.Is(err, c.want) && ctx.Err() == nil; err = c.op(ctx, cl) {
				time.Sleep(100 * time.Millisecond)
			}
			if !errors.Is(err, c.want) {
				t.Fatalf("with %s: %v; want %v", c.name, err, c.want)
			}
			if _, err := cl.Get(ctx, "/z"); err != nil {
				t.Fatalf("a read with %s: %v", c.name, err)
			}
		})
	}
}

// #968's review (Opus 9, Astra 3, Opus 5, Astra 6, Opus 6): at a limit of
// 64 KiB, what the limit sizes follows it, not etcd's default:
//   - a gzip'd message that inflates past the limit and gRPC's 512 KiB
//     is refused as grpc-go refuses it, ResourceExhausted;
//   - a watch's fragments take at most the limit and the overhead, as
//     etcd's sendFragments;
//   - a RangeStream's chunks halve once a chunk passes twice the limit,
//     as etcd's adjustChunkLimit, on the path of a range read at once and
//     on that of a range past replyRoom (bigrange.go).
func TestTheFlagsActAtALowLimit(t *testing.T) {
	const limit = 64 << 10
	loopOf := watchLoops(t)
	// The least budget: a connection's share is below a range of 2.4 MB,
	// which goes in pieces (bigrange.go); one of 0.8 MB is read at once.
	budget := leastBudget(startFollowers(1, false))
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.budget = budget
		tc.config = func(c *Config) { c.MaxRequestBytes = limit }
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	t.Run("gzip", func(t *testing.T) {
		_, err := etcdpb.NewKVClient(c.ActiveConnection()).Put(ctx, &etcdpb.PutRequest{Key: []byte("/gz"), Value: make([]byte, 700<<10)}, grpc.UseCompressor(grpcgzip.Name))
		want := fmt.Sprintf("grpc: received message after decompression larger than max %d", limit+grpcOverhead)
		if status.Code(err) != codes.ResourceExhausted || status.Convert(err).Message() != want {
			t.Fatalf("a gzip'd put of 700 KiB at a limit of 64 KiB: %v; want ResourceExhausted, %q", err, want)
		}
	})
	t.Run("watch fragments", func(t *testing.T) {
		var first int64
		for i := range 20 {
			r, err := c.Put(ctx, fmt.Sprintf("/wf/%02d", i), strings.Repeat("v", 60<<10))
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				first = r.Header.Revision
			}
		}
		w, err := etcdpb.NewWatchClient(c.ActiveConnection()).Watch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Send(&etcdpb.WatchRequest{RequestUnion: &etcdpb.WatchRequest_CreateRequest{CreateRequest: &etcdpb.WatchCreateRequest{
			Key: []byte("/wf/"), RangeEnd: []byte("/wf0"), StartRevision: first, Fragment: true,
		}}}); err != nil {
			t.Fatal(err)
		}
		var sizes []int
		for events := 0; events < 20; {
			r, err := w.Recv()
			if err != nil {
				t.Fatal(err)
			}
			if r.Created {
				continue
			}
			events += len(r.Events)
			sizes = append(sizes, proto.Size(r))
		}
		if len(sizes) < 2 || slices.Max(sizes) > limit+grpcOverhead {
			t.Fatalf("20 events of 60 KiB came in responses of %v bytes; want fragments of at most %d", sizes, limit+grpcOverhead)
		}
	})
	t.Run("range stream", func(t *testing.T) {
		kv := etcdpb.NewKVClient(c.ActiveConnection())
		bigs := func() uint64 {
			l := loopOf(tc.ids[0])
			got := make(chan uint64, 1)
			l.post(func() error {
				got <- l.n.stats.bigRanges
				return nil
			})
			return <-got
		}
		for _, keys := range []int{40, 120} { // 0.8 MB, read at once; 2.4 MB, in pieces
			prefix := fmt.Sprintf("/rs%d/", keys)
			for i := range keys {
				if _, err := c.Put(ctx, fmt.Sprintf("%s%03d", prefix, i), strings.Repeat("v", 20<<10)); err != nil {
					t.Fatal(err)
				}
			}
			before := bigs()
			st, err := kv.RangeStream(ctx, &etcdpb.RangeRequest{Key: []byte(prefix), RangeEnd: []byte(prefix[:len(prefix)-1] + "0")})
			if err != nil {
				t.Fatal(err)
			}
			var chunks []int
			for {
				resp, err := st.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				chunks = append(chunks, len(resp.RangeResponse.Kvs))
			}
			if inPieces := bigs() > before; inPieces != (keys == 120) {
				t.Fatalf("a RangeStream of %d keys of 20 KiB went in pieces: %v; want it in pieces only past the connection's share", keys, inPieces)
			}
			// 10 keys of 20 KiB pass twice 64 KiB: the next chunk halves.
			if len(chunks) < 2 || chunks[0] != 10 || chunks[1] != 5 {
				t.Fatalf("a RangeStream of %d keys of 20 KiB at a limit of 64 KiB came in chunks of %v; want 10 keys, then 5", keys, chunks)
			}
		}
	})
}

// #968's re-check (Astra 4): a membership change is checked against the
// size wl's buffers and peer frames take, not --max-request-bytes: etcd
// proposes it through ProposeConfChange, which its MaxRequestBytes check
// does not cover. At a limit of 96 bytes, a MemberUpdate of four peer URLs
// is taken, as etcd takes it; a put past the limit is still refused.
func TestAMemberUpdatePastALowLimitIsTaken(t *testing.T) {
	const limit = 96
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) { c.MaxRequestBytes = limit }
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	urls := []string{tc.peers[0], "https://peer-one.example.invalid:2380", "https://peer-two.example.invalid:2380", "https://peer-three.example.invalid:2380"}
	req := &etcdpb.MemberUpdateRequest{ID: tc.ids[0], PeerURLs: urls}
	if proto.Size(req) <= limit {
		t.Fatalf("a MemberUpdate of %d bytes is not past the limit of %d", proto.Size(req), limit)
	}
	if _, err := etcdpb.NewClusterClient(c.ActiveConnection()).MemberUpdate(ctx, req); err != nil {
		t.Fatalf("a MemberUpdate of %d bytes, past --max-request-bytes %d: %v; want it taken, as etcd takes it", proto.Size(req), limit, err)
	}
	if _, err := c.Put(ctx, "/big", strings.Repeat("v", limit)); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Fatalf("a put past the limit: %v; want %v", err, rpctypes.ErrRequestTooLarge)
	}
}

// #968's re-check (Opus 3): wl's own Config check bounds MaxTxnOps at
// MaxTxnOpsCeiling, for a caller other than cmd/tigerstore, and takes the
// ceiling itself.
func TestTheConfigBoundsTheTxnLimit(t *testing.T) {
	at := startConfig([]Member{{ID: 1}}, false, 0)
	at.MaxTxnOps = MaxTxnOpsCeiling
	if err := at.check(); err != nil {
		t.Fatalf("a Txn limit at the ceiling: %v", err)
	}
	past := startConfig([]Member{{ID: 1}}, false, 0)
	past.MaxTxnOps = MaxTxnOpsCeiling + 1
	if err := past.check(); !errors.Is(err, errConfig) {
		t.Fatalf("a Txn limit of %d: %v; want a configuration error", past.MaxTxnOps, err)
	}
}

// TestARangeStreamsRoomCountsItsChunks is #1084: a RangeStream's admission
// took the room of its records and of a few bytes for each chunk of ten
// keys. Under a very low --max-request-bytes, here an explicit 0, etcd's
// chunks shrink to one key each, and the messages built passed the room
// taken for them. The room taken, past the client's share, covers every
// byte of the messages sent.
func TestARangeStreamsRoomCountsItsChunks(t *testing.T) {
	n, c, l := capNode(t, 1<<20)
	n.maxRequest, n.limitsSet = 0, true
	st := n.st
	for i := range 100 {
		st.rev++
		id, err := st.intern(fmt.Appendf(nil, "/a/%03d", i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.put(id, []byte("v"), 0, st.rev, l.add("v"), false); err != nil {
			t.Fatal(err)
		}
		st.endApply()
	}
	msg, err := proto.Marshal(&etcdpb.RangeRequest{Key: []byte("/a/"), RangeEnd: []byte("/a0"), Serializable: true})
	if err != nil {
		t.Fatal(err)
	}
	var r rangeReq
	if err := parseRange(msg, &r); err != nil {
		t.Fatal(err)
	}
	s := c.newStream(1, kRangeStream)
	c.flow.conn, s.win = 1<<30, 1<<30
	n.connOut = 0 // every byte of the reply is past the client's share
	n.serveRange(c, s, &r, msg)
	sent, msgs := int64(0), 0
	for f := c.out; len(f) > 0; {
		k := int(f[0])<<16 | int(f[1])<<8 | int(f[2])
		if f[3] == frData {
			sent += int64(k)
			msgs++
		}
		f = f[9+k:]
	}
	if msgs < 50 {
		t.Fatalf("100 keys came in %d messages; want chunks of one key at a request limit of 0", msgs)
	}
	if c.roomHeld < sent {
		t.Errorf("a RangeStream of 100 keys in %d messages of %d bytes took room for %d bytes", msgs, sent, c.roomHeld)
	}
}

// TestAReadOnlyTxnPastTheRequestLimitIsServed is #1081: etcd proposes no
// read-only Txn, so --max-request-bytes, its limit on proposals, does not
// bound one; only gRPC's limit does. wl refused it as too large. With a
// limit of 16 KiB, a Txn of 128 ranges of about 20 KB is answered, its
// compare decided and its ranges read; with a put in it, it is refused.
func TestAReadOnlyTxnPastTheRequestLimitIsServed(t *testing.T) {
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) { c.MaxRequestBytes = 16 << 10 }
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	key := func(i int) string { return fmt.Sprintf("/ro/%03d/%s", i, strings.Repeat("k", 150)) }
	if _, err := c.Put(ctx, key(7), "seven"); err != nil {
		t.Fatal(err)
	}
	var gets []clientv3.Op
	for i := range 128 {
		gets = append(gets, clientv3.OpGet(key(i)))
	}
	r, err := c.Txn(ctx).If(clientv3.Compare(clientv3.Value(key(7)), "=", "seven")).Then(gets...).Else(clientv3.OpGet(key(0))).Commit()
	if err != nil {
		t.Fatalf("a read-only Txn of 128 ranges, about 20 KB, past a --max-request-bytes of 16 KiB: %v; want it served, as etcd serves it", err)
	}
	if !r.Succeeded || len(r.Responses) != 128 || string(r.Responses[7].GetResponseRange().Kvs[0].Value) != "seven" {
		t.Errorf("the read-only Txn: succeeded %v, %d responses; want its 128 ranges, the eighth with the value put", r.Succeeded, len(r.Responses))
	}
	if _, err := c.Txn(ctx).Then(append(gets[:127:127], clientv3.OpPut(key(0), "v"))...).Commit(); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Errorf("the same Txn with a put: %v; want %v", err, rpctypes.ErrRequestTooLarge)
	}
}
