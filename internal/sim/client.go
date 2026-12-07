package sim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// Record is one client call as the client saw it.
type Record struct {
	Client int
	Node   int
	Call   int64
	Return int64
	req    proto.Message
	Resp   proto.Message
	Err    error
	// Ambiguous is set when the call may or may not have taken effect.
	Ambiguous bool
	// v3 is set for a call of a client of etcd's Go client.
	v3 bool
}

// Req is the request of the call.
func (r *Record) Req() proto.Message { return r.req }

type client struct {
	id  int
	sim *Sim
	n   int
	// mods remembers the last mod revision this client saw per key, for
	// compare-and-swap.
	mods [numKeys]int64
	// rev is the newest revision this client saw.
	rev int64
	// leases are the IDs of leases this client was granted.
	leases []int64
	// v3, for a client of etcd's Go client, calls node index node
	// (v3client.go).
	v3    *clientv3.Client
	lease clientv3.Lease
	node  int
	// kube is the client's part of the Kubernetes-shaped load, if the run
	// has one (kube.go).
	kube *kubeClient
}

const numKeys = 8

// maxTTL is the longest TTL, in seconds, of the leases the clients of the
// small keys ask for.
const maxTTL = 4

func key(i int) []byte { return fmt.Appendf(nil, "k%d", i) }

// run makes one call after the other, with a think time of up to 20 ms
// between them, until the clients stop.
func (c *client) run() {
	s := c.sim
	if c.node >= 0 {
		if err := c.newV3(); err != nil {
			s.mu.Lock()
			s.fail("client %d: %w", c.id, err)
			s.mu.Unlock()
			return
		}
		defer func() {
			if err := c.closeV3(); err != nil {
				s.mu.Lock()
				s.fail("client %d: closing clientv3: %w", c.id, err)
				s.mu.Unlock()
			}
		}()
	}
	s.mu.Lock()
	wait := s.rng.Int64N(100 * Millisecond)
	s.mu.Unlock()
	for s.sleep(wait) {
		s.mu.Lock()
		if s.now() >= s.stopAt {
			s.markLoad(false)
			s.mu.Unlock()
			return
		}
		c.n++
		// The member the membership work adds is a learner for part of the
		// run and is later removed. Ordinary clients keep the original
		// voters' endpoints.
		i := c.id % s.cfg.voters()
		switch {
		case c.v3 != nil:
			i = c.node
		case !s.cfg.PinClients:
			i = s.rng.IntN(s.cfg.voters())
		}
		r := &Record{Client: c.id, Node: i, Call: s.now(), req: c.request(), v3: c.v3 != nil}
		s.mu.Unlock()
		if c.v3 != nil {
			resp, err := c.callV3(r.req)
			s.mu.Lock()
			if errors.Is(err, rpctypes.ErrGRPCStopped) {
				s.nodes[i].reloads = append(s.nodes[i].reloads, s.now())
			}
			c.done(r, resp, err)
			wait = c.think(err)
			s.mu.Unlock()
			continue
		}
		transport := new(callTransport)
		resp, err := s.callObserved(s.nodes[i], r.req, s.cfg.ClientTimeout, transport)
		// A call that failed with "leader changed" goes again. Keep
		// its transport observation across these simulator retries too:
		// an earlier attempt may have taken effect (wl/batch.go).
		for errors.Is(err, rpctypes.ErrGRPCLeaderChanged) {
			// The logical wrapper's outcome matters too, even if a
			// transport without our stats handler supplied it.
			transport.retried(err)
			timeout := s.cfg.ClientTimeout
			if timeout > 0 {
				s.mu.Lock()
				timeout = r.Call + timeout - s.now()
				s.mu.Unlock()
				if timeout <= 0 {
					err = errClientTimeout
					break
				}
			}
			resp, err = s.callObserved(s.nodes[i], r.req, timeout, transport)
		}
		s.mu.Lock()
		c.done(r, resp, err)
		wait = c.think(err)
		s.mu.Unlock()
	}
}

// think is how long the client waits after a call that ended with err
// before its next: up to 20 ms, or the Kubernetes-shaped load's think
// time, longer after a failure. The lock is held.
func (c *client) think(err error) int64 {
	s := c.sim
	switch {
	case c.kube == nil:
		// At least 1 ns, so the next call starts after this one returned.
		return 1 + s.rng.Int64N(20*Millisecond)
	case err != nil:
		return kubeThink + s.rng.Int64N(kubeBackoff)
	}
	return kubeThink
}

// call sends req to n's process as a client on the other end of a
// connection would, and returns its answer. A timeout of 0 waits for the
// answer for as long as the connection lasts.
func (s *Sim) call(n *node, req proto.Message, timeout int64) (proto.Message, error) {
	return s.callObserved(n, req, timeout, new(callTransport))
}

// callObserved shares transport evidence across the attempts of a call.
func (s *Sim) callObserved(n *node, req proto.Message, timeout int64, transport *callTransport) (resp proto.Message, err error) {
	transport.retainAttempt(transport.attempt.Load())
	defer func() { err = transport.finish(err) }()
	s.mu.Lock()
	p, deadline := n.proc, s.now()+timeout
	lat := s.clientLatency()
	s.mu.Unlock()
	if !s.sleep(lat) {
		return nil, errConnLost
	}
	if p == nil {
		return nil, errConnRefused
	}
	ctx, cancel := context.WithCancel(p.ctx)
	if timeout > 0 {
		cancel()
		ctx, cancel = context.WithTimeout(p.ctx, time.Duration(deadline-s.now()))
	}
	ctx = context.WithValue(ctx, callTransportKey{}, transport)
	resp, err = s.callWL(p, req, ctx)
	cancel()
	switch {
	case p.dead():
		resp, err = nil, errConnLost
	case errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded:
		return nil, errClientTimeout
	case errors.Is(err, rpctypes.ErrGRPCStopped):
		s.mu.Lock()
		n.reloads = append(n.reloads, s.now())
		s.mu.Unlock()
	}
	s.mu.Lock()
	lat = s.clientLatency()
	s.mu.Unlock()
	if !s.sleep(lat) {
		return nil, errConnLost
	}
	if timeout > 0 && s.now() > deadline {
		return nil, errClientTimeout
	}
	return resp, err
}

// done ends a call. The lock is held.
func (c *client) done(r *Record, resp proto.Message, err error) {
	s := c.sim
	r.Return, r.Resp, r.Err = s.now(), resp, err
	r.Ambiguous = err != nil && ambiguous(err)
	var kerr error
	simrun.Aside(func() { kerr = s.records.add(r) })
	if kerr != nil {
		s.fail("keeping call %d of client %d: %w", c.n, c.id, kerr)
	}
	if c.kube != nil {
		c.kubeDone(r)
	}
	if r.v3 && err == nil {
		s.stats.V3OK++
	}
	if errors.Is(err, rpctypes.ErrGRPCNoSpace) {
		s.stats.NoSpace++
	}
	switch {
	case err == nil:
		s.stats.OK++
		if isWrite(r.req) {
			s.wroteOK = true
		}
		if _, ok := resp.(*pb.CompactionResponse); ok {
			s.stats.Compactions++
		}
		c.learn(resp)
	case r.Ambiguous:
		s.stats.Ambiguous++
	default:
		s.stats.Failed++
	}
}

// callTransport follows the whole logical call, including clientv3's
// interceptor retries and gRPC's transparent retries. Begin proves our
// stats handler observed the call; OutHeader conservatively rules out
// the shortcut, even when that stream was subsequently unprocessed.
// grpc-go v1.84.0 emits OutHeader synchronously from NewStream before
// returning the stream to SendMsg. No header event across the call means
// no request body could have been sent. Unknown/unobserved paths stay
// ambiguous, as do timeouts and cancellations.
type callTransport struct {
	observed atomic.Bool
	header   atomic.Bool
	// prior is sticky once an earlier attempt may have taken effect.
	// A rejection of a later attempt cannot erase that uncertainty.
	prior   atomic.Bool
	attempt atomic.Pointer[callAttempt]
	// sent is the size of the request message of the call's last attempt,
	// as clientv3 built it (sizeAttempts), 0 before one: what the node
	// compares with its gRPC limit (refusedUnread).
	sent atomic.Int64
}

// Each gRPC attempt has its own header/outcome evidence. A rejection
// with no effect is definite only for that attempt, not the whole call.
// An unfinished/successful sent attempt is conservatively possibly
// applied if another attempt starts before the logical call ends.
type callAttempt struct {
	header   atomic.Bool
	definite atomic.Bool
}

type callTransportKey struct{}

type callAttemptKey struct{}

func (t *callTransport) retainAttempt(a *callAttempt) {
	if a != nil && a.header.Load() && !a.definite.Load() {
		t.prior.Store(true)
	}
}

func (t *callTransport) retried(err error) {
	if err != nil && ambiguous(err) {
		t.prior.Store(true)
	}
}

func observeCallTransport(ctx context.Context) (context.Context, *callTransport) {
	t := new(callTransport)
	return context.WithValue(ctx, callTransportKey{}, t), t
}

// refusedDialMessage is exactly grpc-go's ConnectionError.Error at the
// picker boundary. Its internal transport error type is lost when pick
// converts it into a public Unavailable status. Do not match a loose
// substring, another Unavailable, or this text without transport evidence.
var refusedDialMessage = fmt.Sprintf("connection error: desc = %q", "transport: Error while dialing: "+errConnRefused.Error())

func (t *callTransport) finish(err error) error {
	if err != nil && t.prior.Load() {
		if ambiguous(err) {
			return err
		}
		return &ambiguousCallError{err}
	}
	if err == nil || !t.observed.Load() || t.header.Load() {
		return err
	}
	if st, ok := status.FromError(err); ok && st.Code() == codes.Unavailable && st.Message() == refusedDialMessage {
		return &unsentDialError{err}
	}
	return err
}

// unsentDialError carries the call-path proof without changing the
// original status, description or error chain.
type unsentDialError struct{ error }

func (e *unsentDialError) Unwrap() error              { return e.error }
func (e *unsentDialError) GRPCStatus() *status.Status { return status.Convert(e.error) }

// Equal proof-bearing statuses must be equal both ways for recordLog's
// error interning, without equating a bare status to a transport proof.
func (e *unsentDialError) Is(target error) bool {
	other, ok := target.(*unsentDialError)
	return ok && other != nil && errors.Is(e.error, other.error)
}

// Preserve the final error's representation and identity while retaining
// a previous attempt's possible effect. Equal wrappers must intern in
// recordLog just as equal unsentDialErrors do.
type ambiguousCallError struct{ error }

func (e *ambiguousCallError) Unwrap() error { return e.error }
func (e *ambiguousCallError) GRPCStatus() *status.Status {
	st, ok := status.FromError(e.error)
	if !ok {
		return nil
	}
	return st
}

func (e *ambiguousCallError) Is(target error) bool {
	other, ok := target.(*ambiguousCallError)
	return ok && other != nil && errors.Is(e.error, other.error)
}

// ambiguous reports whether a failed call may still have taken effect.
func ambiguous(err error) bool {
	var unsent *unsentDialError
	var prior *ambiguousCallError
	switch {
	case errors.As(err, &prior):
		return true
	case errors.As(err, &unsent):
		return false
	case errors.Is(err, errConnRefused),
		errors.Is(err, rpctypes.ErrGRPCNoLeader),
		errors.Is(err, rpctypes.ErrGRPCKeyNotFound),
		errors.Is(err, rpctypes.ErrGRPCLeaseNotFound),
		errors.Is(err, rpctypes.ErrGRPCFutureRev),
		errors.Is(err, rpctypes.ErrGRPCCompacted),
		errors.Is(err, rpctypes.ErrGRPCDuplicateKey),
		errors.Is(err, rpctypes.ErrGRPCNoSpace),
		errors.Is(err, rpctypes.ErrGRPCRequestTooLarge),
		errors.Is(err, rpctypes.ErrGRPCEmptyKey),
		messageTooLarge(err):
		return false
	}
	return true
}

// grpcOverhead is what etcd's gRPC server takes over --max-request-bytes,
// as wl's does (wl's grpcOverhead): a node's gRPC limit (Sim.grpcLimit).
const grpcOverhead = 512 << 10

// messageTooLargeError is a refusal of a request whose gRPC message passes
// the gRPC limit of the node it was for, before the node read it, so it
// never applies (#1015): the node's "received message larger than max",
// or, past clientv3's own 2 MiB, the sender's "trying to send message
// larger than max", which sends no body. It keeps the status, its
// description and the error chain, as unsentDialError does.
type messageTooLargeError struct{ error }

func (e *messageTooLargeError) Unwrap() error              { return e.error }
func (e *messageTooLargeError) GRPCStatus() *status.Status { return status.Convert(e.error) }

// Equal refusals must be equal both ways for recordLog's error interning,
// without equating a bare status to a refusal past the limit.
func (e *messageTooLargeError) Is(target error) bool {
	other, ok := target.(*messageTooLargeError)
	return ok && other != nil && errors.Is(e.error, other.error)
}

// refusedUnread wraps err, the answer to a request whose message was size
// bytes, in a messageTooLargeError when size passes limit, the gRPC limit
// of the node that answered (Sim.grpcLimit), and err is a ResourceExhausted
// that maps to no etcd error: the refusal of the message itself. The same
// code with no etcd error is also what a node answers once a write applied,
// when its reply passes the limit ("trying to send message larger than
// max", or a range sorted by value inside a Txn): those come for requests
// within the limit, and stay possibly applied. "too many requests" and
// NOSPACE map to etcd errors. clientv3 retries none of them
// (isSafeRetryMutableRPC).
func refusedUnread(size int, err error, limit int) error {
	if err == nil || size <= limit || status.Code(err) != codes.ResourceExhausted {
		return err
	}
	if _, ok := errors.AsType[rpctypes.EtcdError](rpctypes.Error(err)); ok {
		return err
	}
	return &messageTooLargeError{err}
}

// messageTooLarge reports whether err is a node's refusal of a request past
// its gRPC limit (refusedUnread).
func messageTooLarge(err error) bool {
	_, ok := errors.AsType[*messageTooLargeError](err)
	return ok
}

// learn keeps the revisions the client saw.
func (c *client) learn(resp proto.Message) {
	if h, ok := resp.(interface{ GetHeader() *pb.ResponseHeader }); ok {
		c.rev = max(c.rev, h.GetHeader().GetRevision())
	}
	if g, ok := resp.(*pb.LeaseGrantResponse); ok {
		c.leases = append(c.leases, g.ID)
	}
	var kvsOf func(proto.Message)
	kvsOf = func(m proto.Message) {
		switch r := m.(type) {
		case *pb.RangeResponse:
			for _, kv := range r.Kvs {
				if i := int(kv.Key[len(kv.Key)-1] - '0'); len(kv.Key) == 2 && i >= 0 && i < numKeys {
					c.mods[i] = kv.ModRevision
				}
			}
		case *pb.TxnResponse:
			for _, op := range r.Responses {
				if rr := op.GetResponseRange(); rr != nil {
					kvsOf(rr)
				}
			}
		}
	}
	kvsOf(resp)
}

// request picks the next call: puts, deletes, compare-and-swap, reads at
// the current and past revisions, prefix reads with limits, and
// serializable reads.
func (c *client) request() proto.Message {
	if c.kube != nil {
		return c.kubeRequest()
	}
	s := c.sim
	if s.startRev > 0 && s.rng.IntN(20) == 0 {
		return s.agedRequest()
	}
	k := s.rng.IntN(numKeys)
	val := fmt.Appendf(nil, "c%d-%d", c.id, c.n)
	if pad := s.cfg.ValueBytes - len(val); pad > 0 {
		val = append(val, bytes.Repeat([]byte{'.'}, pad)...)
	}
	switch p := s.rng.IntN(100); {
	case p < 22:
		put := &pb.PutRequest{Key: key(k), Value: val, PrevKv: s.rng.IntN(2) == 0}
		if len(c.leases) > 0 && s.rng.IntN(2) == 0 {
			// Mostly the newest lease, so leases collect several keys and
			// a revoke or expiry deletes them at one revision. The lease
			// may have expired already; then the put fails.
			put.Lease = c.leases[len(c.leases)-1]
		}
		return put
	case p < 30:
		return &pb.DeleteRangeRequest{Key: key(k), PrevKv: s.rng.IntN(2) == 0}
	case p < 34:
		// A range delete changes several keys in one revision.
		return &pb.DeleteRangeRequest{Key: key(k), RangeEnd: key(min(k+3, numKeys)), PrevKv: s.rng.IntN(2) == 0}
	case p < 50:
		return &pb.TxnRequest{
			Compare: []*pb.Compare{{
				Key: key(k), Target: pb.Compare_MOD, Result: pb.Compare_EQUAL,
				TargetUnion: &pb.Compare_ModRevision{ModRevision: c.mods[k]},
			}},
			Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: key(k), Value: val}}}},
			Failure: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: key(k)}}}},
		}
	case p < 55:
		// A transaction that writes two keys in one revision.
		k2 := (k + 1 + s.rng.IntN(numKeys-1)) % numKeys
		return &pb.TxnRequest{Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: key(k), Value: fmt.Appendf(nil, "%sa", val), PrevKv: true}}},
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: key(k2), Value: fmt.Appendf(nil, "%sb", val)}}},
		}}
	case p < 80:
		return &pb.RangeRequest{Key: key(k)}
	case p < 90:
		return &pb.RangeRequest{Key: []byte("k"), RangeEnd: []byte("l"), Limit: int64(s.rng.IntN(4))}
	case p < 95:
		return &pb.RangeRequest{Key: key(k), Serializable: true}
	case p < 98 && s.cfg.NoLeases:
		return &pb.RangeRequest{Key: key(k)}
	case p < 98 && len(c.leases) > 0 && s.rng.IntN(4) == 0:
		return &pb.LeaseRevokeRequest{ID: c.leases[s.rng.IntN(len(c.leases))]}
	case p < 98 && len(c.leases) > 0 && s.rng.IntN(2) == 0:
		return &pb.LeaseKeepAliveRequest{ID: c.leases[len(c.leases)-1]}
	case p < 98:
		return &pb.LeaseGrantRequest{TTL: 2 + int64(s.rng.IntN(maxTTL-1))}
	case p < 99:
		// Compact a little behind the newest revision seen, as the
		// Kubernetes compactor does, or half the time exactly where a
		// disconnected watch will resume, the boundary where etcd's rules
		// change. It may be compacted or ahead already.
		rev := max(1, c.rev-int64(s.rng.IntN(30)))
		var waiting []*watchClient
		for _, w := range s.watchers {
			if !w.open && w.next > 0 {
				waiting = append(waiting, w)
			}
		}
		if len(waiting) > 0 && s.rng.IntN(2) == 0 {
			// A watch that is between streams resumes at next.
			rev = waiting[s.rng.IntN(len(waiting))].next
		}
		return &pb.CompactionRequest{Revision: rev, Physical: s.rng.IntN(2) == 0}
	default:
		rev := c.mods[k]
		if rev == 0 {
			rev = 1
		}
		return &pb.RangeRequest{Key: []byte("k"), RangeEnd: []byte("l"), Revision: rev}
	}
}
