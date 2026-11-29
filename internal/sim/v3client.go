package sim

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/experimental"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/stats"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// Besides the clients that enter at Node.Do, Config.V3Clients clients use
// etcd's Go client, clientv3, as Kubernetes does: each talks to the real
// gRPC server of one voting node over the simulator's network, through
// the links between the clients' host and the nodes, so their faults
// apply. Their calls are records of the history like the others'.

// clientAddr is the client address of voter i.
func clientAddr(i int) string { return voterHost(i) + ":2379" }

// newV3 makes client c's clientv3 client, for the node it calls.
func (c *client) newV3() error {
	s := c.sim
	return c.dialV3(clientAddr(c.node), s.net.ca, func(ctx context.Context, addr string) (net.Conn, error) {
		return s.net.dial(ctx, s, nil, addr)
	})
}

// dialV3 makes client c's clientv3 client, for the gRPC server at addr,
// whose certificate ca signed, with dial.
func (c *client) dialV3(addr string, ca *x509.CertPool, dial func(context.Context, string) (net.Conn, error)) error {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"https://" + addr},
		TLS:         &tls.Config{RootCAs: ca},
		Logger:      zap.NewNop(),
		DialOptions: v3Options(dial),
	})
	if err != nil {
		return err
	}
	// clientv3's own lessor sends a grant or a revoke again after any
	// error that may come after it took effect, and a grant sent twice
	// makes two leases, which the history cannot tell. On a plain lease
	// client it sends one again only when it never left.
	c.v3, c.lease = cli, clientv3.NewLeaseFromLeaseClient(pb.NewLeaseClient(cli.ActiveConnection()), cli, 0)
	return nil
}

// v3Options are the dial options of the clientv3 clients, which dial
// with dial.
func v3Options(dial func(context.Context, string) (net.Conn, error)) []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithContextDialer(dial),
		grpc.WithConnectParams(simConnect),
		grpc.WithStatsHandler(retryPause{}),
		heapPool, heapCalls,
	}
}

// heapPool and heapCalls have a gRPC client take its messages' buffers from the
// heap, and leave them there for the collector (#813). Under gosim a
// sync.Pool never lets go of what it holds (gosim's pool cleanup is a
// no-op), so gRPC's default pool kept each buffer at its largest for the
// rest of the process: a 160 MB TestAgedBulk run held its final reads'
// three answers of the whole keyspace, 458 MiB, to its end. The
// transport's buffers come from the pool the dial names; the proto
// codec's from gRPC's default pool whatever the dial names, so the codec
// is one of the heap's too (heapCodec).
var (
	heapPool  = experimental.WithBufferPool(mem.NopBufferPool{})
	heapCalls = grpc.WithDefaultCallOptions(grpc.ForceCodecV2(heapCodec{}))
)

// heapCodec is gRPC's proto codec (encoding/proto's codecV2) with the
// heap in place of gRPC's default buffer pool: the same calls, in the
// same order, on buffers the collector takes.
type heapCodec struct{}

func (heapCodec) Marshal(v any) (mem.BufferSlice, error) {
	m, err := protoOf(v)
	if err != nil {
		return nil, err
	}
	size := proto.Size(m)
	b, err := proto.MarshalOptions{UseCachedSize: true}.MarshalAppend(make([]byte, 0, size), m)
	if err != nil {
		return nil, err
	}
	return mem.BufferSlice{mem.SliceBuffer(b)}, nil
}

func (heapCodec) Unmarshal(data mem.BufferSlice, v any) error {
	m, err := protoOf(v)
	if err != nil {
		return err
	}
	buf := data.MaterializeToBuffer(mem.NopBufferPool{})
	defer buf.Free()
	return proto.Unmarshal(buf.ReadOnlyData(), m)
}

func (heapCodec) Name() string { return "proto" }

// protoOf is v as a message of protobuf's API v2, as gRPC's codec takes it.
func protoOf(v any) (proto.Message, error) {
	switch v := v.(type) {
	case protoadapt.MessageV1:
		return protoadapt.MessageV2Of(v), nil
	case protoadapt.MessageV2:
		return v, nil
	}
	return nil, fmt.Errorf("heapCodec: %T is not a protobuf message", v)
}

// simConnect is how the run's gRPC clients dial again. gRPC's own backoff
// between dials grows to 2 minutes, which would hold a client of one node
// that was down a few times past the end of the run, or a connection whose
// dials the faults refused past healing: calls fail with the last dial's
// error until it dials again.
var simConnect = grpc.ConnectParams{
	Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
	MinConnectTimeout: time.Duration(dialTimeout),
}

// retryPause makes each transparent retry of a call wait a millisecond
// under gosim. gRPC retries at once, with no limit, a call whose attempt
// got no stream, as on a transport that is closing. Natively the reader of
// that transport soon marks it gone, but gosim runs one goroutine until it
// blocks, and the loop never blocks: that reader never runs, the virtual
// clock never moves, and the seed spins for good (#440).
type retryPause struct{}

func (retryPause) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	if _, ok := ctx.Value(callTransportKey{}).(*callTransport); ok {
		return context.WithValue(ctx, callAttemptKey{}, new(callAttempt))
	}
	return ctx
}

func (retryPause) HandleRPC(ctx context.Context, s stats.RPCStats) {
	if t, ok := ctx.Value(callTransportKey{}).(*callTransport); ok {
		a, _ := ctx.Value(callAttemptKey{}).(*callAttempt)
		switch s := s.(type) {
		case *stats.Begin:
			if s.Client {
				t.observed.Store(true)
				if a != nil {
					if previous := t.attempt.Swap(a); previous != a {
						t.retainAttempt(previous)
					}
				}
			}
		case *stats.OutHeader:
			if s.Client {
				t.header.Store(true)
				if a != nil {
					a.header.Store(true)
				}
			}
		case *stats.End:
			if s.Client && a != nil {
				a.definite.Store(s.Error != nil && !ambiguous(s.Error))
			}
		}
	}
	if b, ok := s.(*stats.Begin); ok && b.IsTransparentRetryAttempt && simrun.InGosim {
		time.Sleep(time.Millisecond)
	}
}

func (retryPause) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

func (retryPause) HandleConn(context.Context, stats.ConnStats) {}

// closeV3 closes client c's clientv3 client.
func (c *client) closeV3() error {
	err := errors.Join(c.lease.Close(), c.v3.Close())
	if errors.Is(err, context.Canceled) {
		// What Close says when it ended the client's context.
		return nil
	}
	return err
}

// callV3 makes the call of req with clientv3 and returns its answer as
// the response of the etcd API, and an error as the server sent it.
func (c *client) callV3(req proto.Message) (proto.Message, error) {
	s := c.sim
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(s.cfg.ClientTimeout))
	defer cancel()
	ctx, transport := observeCallTransport(ctx)
	resp, err := c.doV3(ctx, req)
	return resp, transport.finish(v3Error(err))
}

func (c *client) doV3(ctx context.Context, req proto.Message) (proto.Message, error) {
	cli := c.v3
	switch r := req.(type) {
	case *pb.PutRequest:
		resp, err := cli.Put(ctx, string(r.Key), string(r.Value), putOpts(r)...)
		return (*pb.PutResponse)(resp), err
	case *pb.RangeRequest:
		resp, err := cli.Get(ctx, string(r.Key), rangeOpts(r)...)
		return (*pb.RangeResponse)(resp), err
	case *pb.DeleteRangeRequest:
		resp, err := cli.Delete(ctx, string(r.Key), deleteOpts(r)...)
		return (*pb.DeleteRangeResponse)(resp), err
	case *pb.TxnRequest:
		cmps := make([]clientv3.Cmp, len(r.Compare))
		for i, cmp := range r.Compare {
			cmps[i] = clientv3.FromCompare(cmp)
		}
		then, err := v3Ops(r.Success)
		if err != nil {
			return nil, err
		}
		els, err := v3Ops(r.Failure)
		if err != nil {
			return nil, err
		}
		resp, err := cli.Txn(ctx).If(cmps...).Then(then...).Else(els...).Commit()
		return (*pb.TxnResponse)(resp), err
	case *pb.LeaseGrantRequest:
		resp, err := c.lease.Grant(ctx, r.TTL)
		if err != nil {
			return nil, err
		}
		return &pb.LeaseGrantResponse{Header: resp.ResponseHeader, ID: int64(resp.ID), TTL: resp.TTL, Error: resp.Error}, nil
	case *pb.LeaseRevokeRequest:
		resp, err := c.lease.Revoke(ctx, clientv3.LeaseID(r.ID))
		return (*pb.LeaseRevokeResponse)(resp), err
	case *pb.LeaseKeepAliveRequest:
		resp, err := c.lease.KeepAliveOnce(ctx, clientv3.LeaseID(r.ID))
		if err != nil {
			return nil, err
		}
		return &pb.LeaseKeepAliveResponse{Header: resp.ResponseHeader, ID: int64(resp.ID), TTL: resp.TTL}, nil
	case *pb.CompactionRequest:
		var opts []clientv3.CompactOption
		if r.Physical {
			opts = append(opts, clientv3.WithCompactPhysical())
		}
		resp, err := cli.Compact(ctx, r.Revision, opts...)
		return (*pb.CompactionResponse)(resp), err
	}
	return nil, fmt.Errorf("%w: %T", errNoV3Call, req)
}

// errNoV3Call is the error of a request the clientv3 clients do not make.
var errNoV3Call = errors.New("sim: no clientv3 call for the request")

func putOpts(r *pb.PutRequest) []clientv3.OpOption {
	var opts []clientv3.OpOption
	if r.Lease != 0 {
		opts = append(opts, clientv3.WithLease(clientv3.LeaseID(r.Lease)))
	}
	if r.PrevKv {
		opts = append(opts, clientv3.WithPrevKV())
	}
	return opts
}

func rangeOpts(r *pb.RangeRequest) []clientv3.OpOption {
	var opts []clientv3.OpOption
	if len(r.RangeEnd) > 0 {
		opts = append(opts, clientv3.WithRange(string(r.RangeEnd)))
	}
	if r.Limit != 0 {
		opts = append(opts, clientv3.WithLimit(r.Limit))
	}
	if r.Revision != 0 {
		opts = append(opts, clientv3.WithRev(r.Revision))
	}
	if r.Serializable {
		opts = append(opts, clientv3.WithSerializable())
	}
	return opts
}

func deleteOpts(r *pb.DeleteRangeRequest) []clientv3.OpOption {
	var opts []clientv3.OpOption
	if len(r.RangeEnd) > 0 {
		opts = append(opts, clientv3.WithRange(string(r.RangeEnd)))
	}
	if r.PrevKv {
		opts = append(opts, clientv3.WithPrevKV())
	}
	return opts
}

// v3Ops are the clientv3 operations of a transaction branch.
func v3Ops(ops []*pb.RequestOp) ([]clientv3.Op, error) {
	out := make([]clientv3.Op, len(ops))
	for i, op := range ops {
		switch r := op.Request.(type) {
		case *pb.RequestOp_RequestPut:
			out[i] = clientv3.OpPut(string(r.RequestPut.Key), string(r.RequestPut.Value), putOpts(r.RequestPut)...)
		case *pb.RequestOp_RequestRange:
			out[i] = clientv3.OpGet(string(r.RequestRange.Key), rangeOpts(r.RequestRange)...)
		case *pb.RequestOp_RequestDeleteRange:
			out[i] = clientv3.OpDelete(string(r.RequestDeleteRange.Key), deleteOpts(r.RequestDeleteRange)...)
		default:
			return nil, fmt.Errorf("%w: %T in a transaction", errNoV3Call, op.Request)
		}
	}
	return out, nil
}

// v3Errors are the errors clientv3 turns the server's errors into, with
// the server's, which the rest of the simulator knows.
var v3Errors = []struct{ v3, server error }{
	{rpctypes.ErrNoLeader, rpctypes.ErrGRPCNoLeader},
	{rpctypes.ErrLeaderChanged, rpctypes.ErrGRPCLeaderChanged},
	{rpctypes.ErrKeyNotFound, rpctypes.ErrGRPCKeyNotFound},
	{rpctypes.ErrLeaseNotFound, rpctypes.ErrGRPCLeaseNotFound},
	{rpctypes.ErrFutureRev, rpctypes.ErrGRPCFutureRev},
	{rpctypes.ErrCompacted, rpctypes.ErrGRPCCompacted},
	{rpctypes.ErrDuplicateKey, rpctypes.ErrGRPCDuplicateKey},
	{rpctypes.ErrEmptyKey, rpctypes.ErrGRPCEmptyKey},
	{rpctypes.ErrNoSpace, rpctypes.ErrGRPCNoSpace},
	{rpctypes.ErrStopped, rpctypes.ErrGRPCStopped},
}

// v3Error is err as the server sent it: the server's error for one that
// clientv3 turned into its own, errClientTimeout for the call's own
// deadline, and any other error as it is.
func v3Error(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errClientTimeout
	}
	for _, e := range v3Errors {
		if errors.Is(err, e.v3) {
			return e.server
		}
	}
	return err
}
