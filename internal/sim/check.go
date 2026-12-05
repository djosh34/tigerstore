package sim

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/core"
	"github.com/djosh34/tigerstore/internal/mvcc"
)

// checkLive checks that every call that started after the cluster healed
// succeeded, but those a node's own trouble explains, and the brief busy
// refusals that are answers (busyAnswered).
func (s *Sim) checkLive(res *Result) error {
	live := 0
	liveFrom := s.liveFrom()
	answered := busyAnswered(res.History, liveFrom)
	for i, r := range res.History {
		if r.Call < liveFrom {
			continue
		}
		if n := s.nodes[r.Node]; n.stalledAt(r.Call) || r.Err != nil && n.reloadedDuring(r.Call, r.Return) || n.hungOnReload(r) || n.installExcused(r) {
			continue
		}
		if r.Err != nil && s.removalDuring(r.Call, r.Return) {
			// The removed member stops, and when it led, the others
			// elect another (seed 50214159).
			continue
		}
		if s.nodes[r.Node].fenced && (errors.Is(r.Err, errConnRefused) || r.v3) {
			// The node was fenced for good; a real client moves on to
			// another endpoint.
			continue
		}
		if r.Err != nil && refusedDial(r) && s.nodes[r.Node].downForFaultAt(r.Call) {
			// The node was down for a fault it met, damage it found or its
			// fence, and had not started again: no process answered
			// (#995).
			continue
		}
		if cutOff(r.Err) && s.nodes[r.Node].cutOffDuring(r.Call, r.Return) {
			// It was in flight when the node's process ended at its
			// fence, or stopped on damage it found, whether an operator
			// replaced the node since or not (#965, #989).
			continue
		}
		if errors.Is(r.Err, errClientTimeout) && !isRange(r) && s.nodes[r.Node].leaderStoppedFor(r.Call, r.Return, s.cfg.ClientTimeout) {
			// It was a write that went to a sound node that named as
			// leader one that stopped on an injected fault, damage it
			// found or a disk call's error, and the client gave up on it
			// at its own deadline: a write forwarded to that leader waits
			// until the request timeout, as etcd's does (#1058, #1065).
			// It stays ambiguous, so the history's check still allows it
			// to have taken effect or not.
			continue
		}
		if r.Err != nil && (r.Ambiguous || !isRejection(r.Err)) && !answered[i] {
			return fmt.Errorf("liveness: client %d call at %d ms, %d ms after healing, failed: %w",
				r.Client, r.Call/Millisecond, (r.Call-s.healAt)/Millisecond, r.Err)
		}
		live++
	}
	if live < 50 {
		return fmt.Errorf("liveness: only %d calls completed after healing", live)
	}
	return nil
}

// live returns active members whose disks have not been fenced, but a
// rotted node that stopped too late to restart before the end.
func (s *Sim) live() []*node {
	var out []*node
	for _, n := range s.nodes {
		if !n.out() && !n.rotStopped {
			out = append(out, n)
		}
	}
	return out
}

func at(st *mvcc.Store, key []byte, rev int64) (*mvccpb.KeyValue, error) {
	r, err := st.Range(&pb.RangeRequest{Key: key, Revision: rev})
	if err != nil || len(r.Kvs) == 0 {
		return nil, err
	}
	return r.Kvs[0], nil
}

// sameRead re-runs a read at the revision it saw and compares.
func sameRead(st *mvcc.Store, req *pb.RangeRequest, got *pb.RangeResponse) error {
	q := proto.CloneOf(req)
	if q.Revision == 0 {
		q.Revision = got.Header.Revision
	}
	q.Serializable = false
	var want *pb.RangeResponse
	if req.Serializable && req.Revision == 0 && got.Header.Revision == 1 && st.CompactRev() > 1 {
		// Only a model that starts from a synthetic image's store
		// (replay) is compacted, and before its revision it has only
		// revision 1, the empty store: a member added with an empty
		// disk serves a serializable read of its newest revision from
		// it until the image reaches it, as etcd's does (#502). A read
		// that asks for revision 1, or a linearizable one, must fail as
		// compacted, as the model's does.
		want = &pb.RangeResponse{}
	} else {
		var err error
		if want, err = st.Range(q); err != nil {
			return fmt.Errorf("re-reading at revision %d: %w", q.Revision, err)
		}
	}
	g := proto.CloneOf(got)
	g.Header, want.Header = nil, nil
	if !proto.Equal(g, want) {
		return fmt.Errorf("read at revision %d returned %v, the final store has %v", q.Revision, g, want)
	}
	return nil
}

func samePrev(st *mvcc.Store, key []byte, rev int64, got *mvccpb.KeyValue) error {
	want, err := at(st, key, rev)
	if err != nil {
		return err
	}
	if !proto.Equal(got, want) {
		return fmt.Errorf("previous value of %q is %v, the final store has %v at revision %d", key, got, want, rev)
	}
	return nil
}

// checkDelete checks that a delete removed exactly the keys of its range
// that existed at the revision before, and returned them when asked.
func checkDelete(st *mvcc.Store, req *pb.DeleteRangeRequest, resp *pb.DeleteRangeResponse) error {
	rev := resp.Header.Revision
	after, err := st.Range(&pb.RangeRequest{Key: req.Key, RangeEnd: req.RangeEnd, Revision: rev})
	if err != nil {
		return err
	}
	if len(after.Kvs) != 0 {
		return fmt.Errorf("keys %v exist at revision %d after an acknowledged delete", after.Kvs, rev)
	}
	if resp.Deleted == 0 {
		return nil
	}
	before, err := st.Range(&pb.RangeRequest{Key: req.Key, RangeEnd: req.RangeEnd, Revision: rev - 1})
	if err != nil {
		return err
	}
	if int64(len(before.Kvs)) != resp.Deleted {
		return fmt.Errorf("delete reported %d keys, the final store had %d at revision %d", resp.Deleted, len(before.Kvs), rev-1)
	}
	if req.PrevKv {
		if len(resp.PrevKvs) != len(before.Kvs) {
			return fmt.Errorf("delete returned %d previous values for %d keys", len(resp.PrevKvs), len(before.Kvs))
		}
		for i := range before.Kvs {
			if !proto.Equal(before.Kvs[i], resp.PrevKvs[i]) {
				return fmt.Errorf("previous value %v, the final store has %v at revision %d", resp.PrevKvs[i], before.Kvs[i], rev-1)
			}
		}
	}
	return nil
}

func checkPut(st *mvcc.Store, p *pb.PutRequest, rev int64, prev *mvccpb.KeyValue) error {
	kv, err := at(st, p.Key, rev)
	if err != nil {
		return err
	}
	if kv == nil || kv.ModRevision != rev || !bytes.Equal(kv.Value, p.Value) {
		return fmt.Errorf("acknowledged put of %q at revision %d is not in the final store: %v", p.Key, rev, kv)
	}
	if p.PrevKv {
		return samePrev(st, p.Key, rev-1, prev)
	}
	return nil
}

func checkRecord(st *mvcc.Store, r *Record) error {
	switch req := r.req.(type) {
	case *pb.RangeRequest:
		resp, ok := r.Resp.(*pb.RangeResponse)
		if !ok {
			return errors.New("wrong response type")
		}
		return sameRead(st, req, resp)
	case *pb.PutRequest:
		resp, ok := r.Resp.(*pb.PutResponse)
		if !ok {
			return errors.New("wrong response type")
		}
		return checkPut(st, req, resp.Header.Revision, resp.PrevKv)
	case *pb.DeleteRangeRequest:
		resp, ok := r.Resp.(*pb.DeleteRangeResponse)
		if !ok {
			return errors.New("wrong response type")
		}
		return checkDelete(st, req, resp)
	case *pb.TxnRequest:
		resp, ok := r.Resp.(*pb.TxnResponse)
		if !ok {
			return errors.New("wrong response type")
		}
		return checkTxn(st, req, resp)
	case *pb.CompactionRequest, *pb.LeaseGrantRequest, *pb.LeaseRevokeRequest, *pb.LeaseKeepAliveRequest:
		// These change no value directly; the model replays their effect
		// on keys from the log, and converged checks the replicas agree.
		return nil
	}
	return fmt.Errorf("unknown request %T", r.req)
}

// checkTxn checks single-key compare-and-swap transactions: the compare
// held at the revision before a successful write and failed at the
// revision a failed one saw.
func checkTxn(st *mvcc.Store, req *pb.TxnRequest, resp *pb.TxnResponse) error {
	rev := resp.Header.Revision
	ops := req.Failure
	evalAt := rev
	if resp.Succeeded {
		ops = req.Success
		if !mvcc.IsTxnReadOnly(req) {
			evalAt = rev - 1
		}
	}
	for _, c := range req.Compare {
		if len(c.RangeEnd) != 0 {
			continue
		}
		kv, err := at(st, c.Key, evalAt)
		if err != nil {
			return err
		}
		if held := compareHolds(c, kv); held != resp.Succeeded {
			return fmt.Errorf("compare on %q gave %v, but at revision %d it gives %v", c.Key, resp.Succeeded, evalAt, held)
		}
	}
	for i, op := range ops {
		switch o := op.Request.(type) {
		case *pb.RequestOp_RequestPut:
			if err := checkPut(st, o.RequestPut, rev, resp.Responses[i].GetResponsePut().GetPrevKv()); err != nil {
				return err
			}
		case *pb.RequestOp_RequestRange:
			if err := sameRead(st, o.RequestRange, resp.Responses[i].GetResponseRange()); err != nil {
				return err
			}
		}
	}
	return nil
}

func compareHolds(c *pb.Compare, kv *mvccpb.KeyValue) bool {
	if kv == nil {
		if c.Target == pb.Compare_VALUE {
			return false
		}
		kv = &mvccpb.KeyValue{}
	}
	var res int
	switch c.Target {
	case pb.Compare_MOD:
		res = cmp.Compare(kv.ModRevision, c.GetModRevision())
	case pb.Compare_VERSION:
		res = cmp.Compare(kv.Version, c.GetVersion())
	case pb.Compare_CREATE:
		res = cmp.Compare(kv.CreateRevision, c.GetCreateRevision())
	case pb.Compare_LEASE:
		res = cmp.Compare(kv.Lease, c.GetLease())
	case pb.Compare_VALUE:
		res = bytes.Compare(kv.Value, c.GetValue())
	}
	switch c.Result {
	case pb.Compare_EQUAL:
		return res == 0
	case pb.Compare_NOT_EQUAL:
		return res != 0
	case pb.Compare_GREATER:
		return res > 0
	case pb.Compare_LESS:
		return res < 0
	}
	return false
}

// revision returns the header revision of a successful linearizable call
// and whether the call is a write that must get a new revision.
func revision(r *Record) (rev int64, write, ok bool) {
	if r.Err != nil {
		return 0, false, false
	}
	switch resp := r.Resp.(type) {
	case *pb.RangeResponse:
		req, _ := r.req.(*pb.RangeRequest)
		return resp.Header.Revision, false, req != nil && !req.Serializable
	case *pb.PutResponse:
		return resp.Header.Revision, true, true
	case *pb.DeleteRangeResponse:
		return resp.Header.Revision, resp.Deleted > 0, true
	case *pb.TxnResponse:
		req, _ := r.req.(*pb.TxnRequest)
		if req == nil || mvcc.IsTxnSerializable(req) {
			return 0, false, false
		}
		return resp.Header.Revision, resp.Succeeded && !mvcc.IsTxnReadOnly(req), true
	}
	return 0, false, false
}

// checkRealTime checks that no call sees a revision older than one that a
// call finished before it started, and that a write gets a newer one.
func checkRealTime(h []*Record) error {
	var ops []*Record
	for _, r := range h {
		if _, _, ok := revision(r); ok {
			ops = append(ops, r)
		}
	}
	byReturn := slices.Clone(ops)
	slices.SortStableFunc(byReturn, func(a, b *Record) int { return cmp.Compare(a.Return, b.Return) })
	slices.SortStableFunc(ops, func(a, b *Record) int { return cmp.Compare(a.Call, b.Call) })
	var maxRev int64
	var maxBy *Record
	j := 0
	seen := map[int64]*Record{}
	for _, b := range ops {
		for j < len(byReturn) && byReturn[j].Return < b.Call {
			if rev, _, _ := revision(byReturn[j]); rev > maxRev {
				maxRev, maxBy = rev, byReturn[j]
			}
			j++
		}
		rev, write, _ := revision(b)
		if rev < maxRev || (write && rev == maxRev) {
			return fmt.Errorf("client %d call at %d ms got revision %d, but client %d's call returned revision %d at %d ms, before it started",
				b.Client, b.Call/Millisecond, rev, maxBy.Client, maxRev, maxBy.Return/Millisecond)
		}
		if write {
			if other, dup := seen[rev]; dup {
				return fmt.Errorf("clients %d and %d both wrote at revision %d", other.Client, b.Client, rev)
			}
			seen[rev] = b
		}
	}
	return nil
}

// putValues returns the values that a write request puts. Every value the
// clients write is unique to one call.
func putValues(op proto.Message) []string {
	switch op := op.(type) {
	case *pb.PutRequest:
		return []string{string(op.Value)}
	case *pb.TxnRequest:
		var out []string
		for _, o := range slices.Concat(op.Success, op.Failure) {
			if p := o.GetRequestPut(); p != nil {
				out = append(out, string(p.Value))
			}
		}
		return out
	}
	return nil
}

// checkLog matches the committed log against the calls by their unique
// values.
func checkLog(res *Result) error {
	calls := map[string]*Record{}
	for _, r := range res.History {
		for _, v := range putValues(r.req) {
			calls[v] = r
		}
	}
	committed := map[string]bool{}
	for i, op := range res.Log {
		for _, v := range putValues(op) {
			if committed[v] {
				return fmt.Errorf("the write of %q is in the log twice, again at write %d", v, i)
			}
			committed[v] = true
			if i < res.base {
				// A fork's image wrote it, before the fork's calls.
				continue
			}
			r, ok := calls[v]
			if !ok {
				return fmt.Errorf("write %d of the log puts %q, which no call wrote", i, v)
			}
			// A write the state machine rejected when it applied, such as
			// a put whose lease expired meanwhile, is in the log with its
			// answer. Any other certain failure must not be.
			if r.Err != nil && !r.Ambiguous && !isRejection(r.Err) {
				return fmt.Errorf("client %d's call at %d ms failed for certain with %w, but it is in the log",
					r.Client, r.Call/Millisecond, r.Err)
			}
		}
	}
	for _, r := range res.History {
		if r.Err != nil {
			continue
		}
		for _, v := range putValues(r.req) {
			if !committed[v] {
				return fmt.Errorf("client %d's acknowledged call at %d ms putting %q is not in the log",
					r.Client, r.Call/Millisecond, v)
			}
		}
	}
	return nil
}

// isRejection reports whether an error is one of the answers the
// simulated clients can get for a request the cluster handled: a compacted
// or future revision, or a lease that is gone. Anything else, such as "not
// leader", is unavailability.
// busyAnswered marks, by their index in h, the calls from from on that
// were refused as too many requests and that the liveness rule takes as
// answers, as etcd's ErrTooManyRequests is one, not as unavailability
// (#818's ruling): one refused within busyAnswer, that is in no run of
// more than busyRun of its client's calls refused so back to back, after
// which its client has a call taken within busyRecover, or makes none,
// on a node that refused so at most busyShare of its calls from from on.
// A tiny log ring refuses a write it has no room for so while a
// checkpoint frees it (#814), and takes the next: seed 1248 of
// TestScenarios had 4 such refusals, single, in 1,678 calls after
// healing, each answered within 36 ms and followed by taken calls. A
// refusal past any bound fails the rule, as one that never ends.
func busyAnswered(h []*Record, from int64) []bool {
	answered := make([]bool, len(h))
	// The client counts such a refusal ambiguous (ambiguous), as it does
	// any error it does not know to be a rejection, which the checkers of
	// what took effect keep; here it is an answer either way.
	busy := func(r *Record) bool {
		return r.Err != nil && errors.Is(r.Err, rpctypes.ErrGRPCRequestTooManyRequests)
	}
	var byClient [][]int
	var nodeCalls, nodeBusy []int
	for i, r := range h {
		if r.Call < from || r.Client < 0 || r.Node < 0 {
			continue
		}
		for len(byClient) <= r.Client {
			byClient = append(byClient, nil)
		}
		byClient[r.Client] = append(byClient[r.Client], i)
		for len(nodeCalls) <= r.Node {
			nodeCalls, nodeBusy = append(nodeCalls, 0), append(nodeBusy, 0)
		}
		nodeCalls[r.Node]++
		if busy(r) {
			nodeBusy[r.Node]++
		}
	}
	for _, calls := range byClient {
		slices.SortStableFunc(calls, func(a, b int) int { return cmp.Compare(h[a].Call, h[b].Call) })
		for k := 0; k < len(calls); {
			if !busy(h[calls[k]]) {
				k++
				continue
			}
			end := k
			for end < len(calls) && busy(h[calls[end]]) {
				end++
			}
			for m := k; m < end && end-k <= busyRun; m++ {
				r := h[calls[m]]
				if r.Return-r.Call > busyAnswer || float64(nodeBusy[r.Node]) > busyShare*float64(nodeCalls[r.Node]) {
					continue
				}
				recovered := end == len(calls)
				for _, j := range calls[end:] {
					if n := h[j]; n.Call > r.Return+busyRecover {
						break
					} else if n.Err == nil {
						recovered = true
						break
					}
				}
				answered[calls[m]] = recovered
			}
			k = end
		}
	}
	return answered
}

// The bounds within which a refusal as too many requests is an answer
// (busyAnswered).
const (
	busyAnswer  = Second
	busyRecover = 5 * Second
	busyRun     = 3
	busyShare   = 0.05
)

// cutOff reports whether err is how a call in flight ends when its
// node's process does: lost, reset, or a Canceled or Unavailable status
// the client's transport gave, as the simulator cancels the process's
// calls, closes its connection and resets its transport when Run
// returns, in any order (#965, #989). A status whose message is etcd's
// ("etcdserver: ...") is wl's own answer, which the process gave before
// it ended, and is not a cut-off. The clients cancel none of their own.
func cutOff(err error) bool {
	if errors.Is(err, errConnLost) || errors.Is(err, errReset) {
		return true
	}
	st, ok := status.FromError(err)
	if !ok || strings.HasPrefix(st.Message(), "etcdserver: ") {
		return false
	}
	return st.Code() == codes.Canceled || st.Code() == codes.Unavailable
}

// refusedDial reports whether call r was refused a connection, so that
// no process answered it: the direct clients' refusal, or a clientv3
// call's dial refused before it sent anything (unsentDialError). Any
// other clientv3 error, an answer included, came from a process it
// reached: clientv3 waits for a connection.
func refusedDial(r *Record) bool {
	if errors.Is(r.Err, errConnRefused) {
		return true
	}
	var unsent *unsentDialError
	return r.v3 && errors.As(r.Err, &unsent)
}

// downForFault opens a span of node n's being down for a fault at t,
// unless one is open already (faultDowns).
func (n *node) downForFault(t int64) {
	if k := len(n.faultDowns); k > 0 && n.faultDowns[k-1][1] == math.MaxInt64 {
		return
	}
	n.faultDowns = append(n.faultDowns, [2]int64{t, math.MaxInt64})
}

// upAgain closes node n's open span of being down for a fault at t, as
// it, or its replacement, starts again.
func (n *node) upAgain(t int64) {
	if k := len(n.faultDowns); k > 0 && n.faultDowns[k-1][1] == math.MaxInt64 {
		n.faultDowns[k-1][1] = t
	}
}

// downForFaultAt reports whether node n was down for a fault at t.
func (n *node) downForFaultAt(t int64) bool {
	return slices.ContainsFunc(n.faultDowns, func(w [2]int64) bool { return t >= w[0] && t < w[1] })
}

// cutOffDuring reports whether node n's process was cut off by a fault
// while a call from call to ret was in flight: fenced, or stopped on
// damage it found, after the call began and by the time it returned.
func (n *node) cutOffDuring(call, ret int64) bool {
	in := func(t int64) bool { return call < t && t <= ret }
	return slices.ContainsFunc(n.fences, in) || slices.ContainsFunc(n.damageStops, in)
}

// damageStopped records that node n's process stopped on damage it
// found, a value or record that does not check, while it ran or as it
// started again from its log: the stop's time, and the start of its span
// of being down for that fault, and the spans of the nodes that named it
// as leader (leaderStopped). The lock is held.
func (s *Sim) damageStopped(n *node) {
	now := s.now()
	n.damageStops = append(n.damageStops, now)
	n.downForFault(now)
	s.leaderStopped(n, now)
}

// leaderStopped records that node n's process stopped at now on a fault
// the run injected, damage it found or a disk call's error (#1065): each
// other sound node whose running process named n as leader opens a span
// of still naming it (leaderStops). A write it forwarded to n is lost
// with n's process. The span depends only on what that node names, not
// on whether, or when, n had stepped down. The lock is held.
func (s *Sim) leaderStopped(n *node, now int64) {
	for _, m := range s.nodes {
		if m != n && m.proc != nil && m.proc.wl != nil && m.proc.leader() == n.id && !m.damaged() {
			m.leaderStops = append(m.leaderStops, leaderStop{lead: n.id, term: m.proc.wl.turn.Term, at: now, until: math.MaxInt64})
		}
	}
}

// leaderStop is a span in which a node's process still named as leader,
// at term, one that had stopped on an injected fault (leaderStopped):
// from the stop until the node's first turn that named another leader or
// term, or none, or its process stopped or started again. term is the
// durable term the node's turn shows (wl.TurnState.Term), which may trail
// the leader it names while an append waits in the log's stage, so a
// close can come that much late or early.
type leaderStop struct {
	lead, term uint64
	at, until  int64
}

// leaderKnown closes node n's open spans of naming a stopped leader at t,
// once its turn names lead at term instead, or its process stopped or
// started (lead and term 0). The lock is held.
func (n *node) leaderKnown(t int64, lead, term uint64) {
	for i := range n.leaderStops {
		if w := &n.leaderStops[i]; w.until == math.MaxInt64 && (w.lead != lead || w.term != term) {
			w.until = t
		}
	}
}

// leaderStoppedFor reports whether a call from call to ret on node n
// ended within the client's deadline of its own start, and went to n
// while it named as leader one that stopped on an injected fault: in
// flight at the stop, or begun in the span it still named that leader
// after it.
func (n *node) leaderStoppedFor(call, ret, deadline int64) bool {
	return deadline > 0 && ret-call <= deadline && slices.ContainsFunc(n.leaderStops, func(w leaderStop) bool {
		return call < w.at && w.at <= ret || w.at <= call && call < w.until
	})
}

// isRange reports whether call r is a range, whose timeout is no write
// forwarded to a leader that stopped: a node answers a serializable one
// alone, and wl asks a new leader for a linearizable one's read index
// itself (#1067's ruling).
func isRange(r *Record) bool {
	_, ok := r.req.(*pb.RangeRequest)
	return ok
}

func isRejection(err error) bool {
	return errors.Is(err, rpctypes.ErrGRPCCompacted) || errors.Is(err, rpctypes.ErrGRPCFutureRev) ||
		errors.Is(err, rpctypes.ErrGRPCLeaseNotFound) || errors.Is(err, rpctypes.ErrGRPCNoSpace)
}

// replay applies the committed log to a fresh state, or to a synthetic
// image's store if from is set, without compactions, so every revision
// stays readable. It returns the log as the checkers read it: an expiry
// that applied becomes the LeaseRevoke it amounts to, and one that no
// longer applied, because a keepalive came first, is left out, as are
// alarms and the writes the NOSPACE alarm refused. With it come the
// revisions right after each of its entries.
func replay(from *synthStore, log []proto.Message) (*mvcc.Store, []proto.Message, []int64, error) {
	minTTL := core.MinLeaseTTL(core.DefaultConfig(1, nil))
	st := core.NewState(minTTL, &mvcc.Heap{})
	if from != nil {
		var err error
		if st, err = core.NewStateAt(minTTL, &mvcc.Heap{}, from.rev, from.seeds, from.leases); err != nil {
			return nil, nil, nil, fmt.Errorf("the synthetic image's store: %w", err)
		}
	}
	var out []proto.Message
	var revs []int64
	for i, op := range log {
		e, expiry := op.(*pb.LeaseCheckpoint)
		if _, ok := op.(*pb.CompactionRequest); ok {
			out, revs = append(out, op), append(revs, st.Store().Rev())
			continue
		}
		resp, err := st.Apply(op)
		if err != nil && !isRejection(err) {
			return nil, nil, nil, fmt.Errorf("replaying log write %d: %w", i, err)
		}
		_, alarm := op.(*pb.AlarmRequest)
		switch {
		case alarm, errors.Is(err, rpctypes.ErrGRPCNoSpace):
			// The checkers know no alarms: an alarm, and a write the
			// NOSPACE alarm refused, which changed nothing, stay out of
			// their log. One wl raised ahead and disarmed by itself
			// (#1039's ruling) is a deactivate in the log as an
			// operator's.
		case !expiry:
			out, revs = append(out, op), append(revs, st.Store().Rev())
		case resp != nil:
			out, revs = append(out, &pb.LeaseRevokeRequest{ID: e.ID}), append(revs, st.Store().Rev())
		}
	}
	return st.Store(), out, revs, nil
}

// revokesKeepPromises checks each lease revoke that took effect, at
// revokedAt (when a node first applied it), against what the clients
// were told:
//   - a keepalive called after it finds no lease: its entry comes after
//     the revoke's in the log;
//   - a grant or keepalive called before it and answered alive with a TTL
//     had that TTL run out by the revoke, less the clock envelope of
//     driftPerMille, unless a client asked for the revoke: called a
//     revoke of the lease before it took effect, and after the lease's
//     grant before it. A client's revoke called at any other time, after
//     the revoke or of an earlier grant of the ID, does not excuse it
//     (#689's area-4 review).
//
// leasesExpire checks when a node decided to expire a lease; this checks
// what the cluster did, whichever node decided it and whenever, so that a
// keepalive answered alive after the decision, whose revoke then commits,
// fails here. A lease granted again after its revoke, with the same ID,
// is left out of the first rule.
func revokesKeepPromises(history []*Record, revokedAt map[int64]int64, driftPerMille int64) error {
	granted := map[int64]int64{}
	grants := map[int64][]int64{} // when each grant of an ID was called
	asks := map[int64][]int64{}   // when clients called a revoke of it
	for _, r := range history {
		if g, ok := r.Resp.(*pb.LeaseGrantResponse); ok && g != nil {
			granted[g.ID] = max(granted[g.ID], r.Call)
			grants[g.ID] = append(grants[g.ID], r.Call)
		}
		if req, ok := r.req.(*pb.LeaseRevokeRequest); ok {
			asks[req.ID] = append(asks[req.ID], r.Call)
		}
	}
	// asked reports whether a client asked for lease id's revoke that
	// took effect at at.
	asked := func(id, at int64) bool {
		from := int64(math.MinInt64)
		for _, g := range grants[id] {
			if g < at {
				from = max(from, g)
			}
		}
		for _, c := range asks[id] {
			if c >= from && c < at {
				return true
			}
		}
		return false
	}
	for _, r := range history {
		var id, ttl int64
		keepAlive := false
		switch resp := r.Resp.(type) {
		case *pb.LeaseGrantResponse:
			if resp == nil {
				continue
			}
			id, ttl = resp.ID, resp.TTL
		case *pb.LeaseKeepAliveResponse:
			if resp == nil {
				continue
			}
			id, ttl, keepAlive = resp.ID, resp.TTL, true
		default:
			continue
		}
		at, revoked := revokedAt[id]
		if !revoked || ttl <= 0 {
			continue
		}
		// A lease never granted in this history was not granted again
		// after its revoke: an aged image's, revoked before the fork
		// (beforeFork), has no grant here.
		if g, ok := granted[id]; keepAlive && r.Call > at && (!ok || g < at) {
			return fmt.Errorf("lease %d answered a keepalive called at %d ms with TTL %d s, after a node applied its revoke at %d ms",
				id, r.Call/Millisecond, ttl, at/Millisecond)
		}
		early := ttl*Second*driftPerMille/1000 + TickTime
		if driftPerMille == 0 {
			early = 0
		}
		if r.Call < at && at < r.Call+ttl*Second-early && !asked(id, at) {
			return fmt.Errorf("lease %d was revoked at %d ms, but a call at %d ms was answered with TTL %d s",
				id, at/Millisecond, r.Call/Millisecond, ttl)
		}
	}
	return nil
}

// leaseGrace is how long after its last grant or keepalive a lease of
// ttl seconds may still live: its TTL, plus a leader change, after which
// the new leader gives the full TTL again.
func leaseGrace(ttl int64) int64 { return 2 * ttl * Second }

// maxLeaseTTL is the longest TTL, in seconds, the clients ask for.
func (c Config) maxLeaseTTL() int64 {
	if c.Objects > 0 {
		return kubeLeaseTTL
	}
	return maxTTL
}

// checkLeasesExpire checks the leases of the run (leasesExpire) and
// counts the revokes in the log, expiries included, and the lease
// checkpoints.
func (s *Sim) checkLeasesExpire(res *Result, alive []int64) error {
	var imaged map[int64]int64
	if s.synth != nil {
		imaged = s.synth.leases
	} else if img := s.cfg.from; img != nil && len(img.start.Leases) > 0 {
		// An aged image's grants precede the fork's history. Its first
		// leader gives those leases their whole TTL too, and a keepalive
		// in this history must use that TTL, not an unknown lease's zero.
		imaged = map[int64]int64{}
		for _, op := range res.Log[:res.base] {
			switch r := op.(type) {
			case *pb.LeaseGrantRequest:
				imaged[r.ID] = r.TTL
			case *pb.LeaseRevokeRequest:
				delete(imaged, r.ID)
			}
		}
	}
	if err := leasesExpire(res.History, imaged, s.expiredAt, s.expiredOrder, alive, s.endAt, s.cfg.Faults.DriftPerMille, s.leaseLeaders); err != nil {
		return err
	}
	if err := revokesKeepPromises(res.History, s.revokedAt, s.cfg.Faults.DriftPerMille); err != nil {
		return err
	}
	if len(imaged) > 0 {
		// Expired runs before the leader proposes a revoke, which may
		// never commit. Count decisions apart from actual removals.
		for id := range imaged {
			if at, ok := s.expiredAt[id]; ok && at >= 0 {
				res.Stats.ImageExpiryDecisions++
			}
		}
		removed := map[int64]bool{}
		for _, op := range res.Log[res.base:] {
			switch r := op.(type) {
			case *pb.LeaseRevokeRequest:
				if _, ok := imaged[r.ID]; ok {
					removed[r.ID] = true
				}
			case *pb.LeaseGrantRequest:
				delete(removed, r.ID)
			}
		}
		res.Stats.ImageRemovals = len(removed)
		for _, r := range res.History {
			if r.Err != nil {
				continue
			}
			switch resp := r.Resp.(type) {
			case *pb.LeaseKeepAliveResponse:
				if resp != nil && resp.TTL > 0 && imaged[resp.ID] > 0 {
					res.Stats.ImageKeepAlives++
				}
			case *pb.LeaseRevokeResponse:
				if imaged[r.req.(*pb.LeaseRevokeRequest).ID] > 0 {
					res.Stats.ImageRevokes++
				}
			}
		}
	}
	for _, op := range res.Log {
		switch op.(type) {
		case *pb.LeaseRevokeRequest:
			res.Stats.Revokes++
		case *pb.LeaseCheckpointRequest:
			res.Stats.LeaseCheckpoints++
		}
	}
	return nil
}

// leasesExpire requires every lease that still lives at end to have been
// granted or kept alive within the leaseGrace of its TTL, so leases do
// expire, and no lease to expire, at expiredAt, before its TTL ran out
// since its last successful grant or renewal that started before then,
// less the clock envelope of driftPerMille. A renewal after the expiry
// does not count: the revoke a leader proposed may never commit, as when
// it loses its term, and the next leader starts the lease's TTL over.
// imaged, an image's leases' TTLs by their IDs, count as renewed
// at the run's start, so none expires before its TTL from there: the
// first leader gives each its whole TTL. Its end-of-run bound counts
// from the last actual leader reset in leaders, or the last possible
// client renewal, whichever is later, with the existing leaseGrace.
// Leader changes can extend its life through healing (image 18 of #843),
// but a stable leader must still expire it, renewed by a client or not.
func leasesExpire(history []*Record, imaged, expiredAt map[int64]int64, order, alive []int64, end, driftPerMille int64, leaders []int64) error {
	renewed := map[int64]int64{}
	ttl := map[int64]int64{}
	last := map[int64]int64{}
	for id, t := range imaged {
		ttl[id], renewed[id] = t, 0
	}
	for _, r := range history {
		// A failed call through gRPC (wl's clients) records a nil
		// response of its type.
		switch resp := r.Resp.(type) {
		case *pb.LeaseGrantResponse:
			if resp == nil {
				continue
			}
			ttl[resp.ID] = resp.TTL
			if at, ok := expiredAt[resp.ID]; !ok || r.Call < at {
				renewed[resp.ID] = max(renewed[resp.ID], r.Call)
			}
		case *pb.LeaseKeepAliveResponse:
			if resp == nil || resp.TTL <= 0 {
				continue
			}
			if at, ok := expiredAt[resp.ID]; !ok || r.Call < at {
				renewed[resp.ID] = max(renewed[resp.ID], r.Call)
			}
		}
	}
	for _, id := range order {
		at := expiredAt[id]
		// The declared clock envelope: the leader's clock may run fast by
		// DriftPerMille, and its ticks fall anywhere in a tick of real
		// time. Go tickers never jump several ticks at once.
		early := ttl[id]*Second*driftPerMille/1000 + TickTime
		if driftPerMille == 0 {
			early = 0
		}
		if t, ok := renewed[id]; ok && at < t+ttl[id]*Second-early {
			return fmt.Errorf("lease %d with TTL %d s expired at %d ms, but it was granted or renewed at %d ms",
				id, ttl[id], at/Millisecond, t/Millisecond)
		}
	}
	leaderAt := int64(0)
	for _, at := range leaders {
		if at <= end {
			leaderAt = max(leaderAt, at)
		}
	}
	// gosim's map insertions and iterations draw from its scheduler's
	// random stream. Lease-free runs must not do the image-only work,
	// even after their load ends: capture and cold restarts still run.
	var possible map[int64]int64
	if len(imaged) > 0 {
		possible = map[int64]int64{}
	}
	for _, r := range history {
		switch req := r.req.(type) {
		case *pb.LeaseGrantRequest:
			if g, ok := r.Resp.(*pb.LeaseGrantResponse); ok && g != nil {
				last[g.ID] = max(last[g.ID], r.Call)
				if possible != nil {
					possible[g.ID] = max(possible[g.ID], r.Return)
				}
			}
		case *pb.LeaseKeepAliveRequest:
			last[req.ID] = max(last[req.ID], r.Call)
			if resp, ok := r.Resp.(*pb.LeaseKeepAliveResponse); possible != nil && (r.Ambiguous || (ok && resp != nil && resp.TTL > 0)) {
				// A successful or ambiguous renewal may have taken effect
				// anywhere in the call, not just when the client called it.
				possible[req.ID] = max(possible[req.ID], r.Return)
			}
		}
	}
	for _, id := range alive {
		t, known := last[id]
		if _, fromImage := imaged[id]; fromImage {
			reset := max(leaderAt, possible[id])
			if reset < end-leaseGrace(ttl[id]) {
				return fmt.Errorf("imaged lease %d with TTL %d s last possibly reset at %d ms but still lives at %d ms", id, ttl[id], reset/Millisecond, end/Millisecond)
			}
			continue
		}
		// A lease from an ambiguous grant has an ID no client learned.
		if known && t < end-leaseGrace(ttl[id]) {
			return fmt.Errorf("lease %d with TTL %d s was last granted or kept alive at %d ms but still lives at %d ms", id, ttl[id], t/Millisecond, end/Millisecond)
		}
	}
	return nil
}

// checkWatchersFreed requires every node to hold exactly the watchers of
// the streams that are still open on it, so closed streams leak nothing.
func (s *Sim) checkWatchersFreed() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range s.live() {
		open := 0
		for _, w := range s.watchers {
			if w.open && w.proc == n.proc {
				open++
			}
		}
		if got := n.proc.wl.turn.Watchers; got != open {
			return fmt.Errorf("node %d holds %d watchers for %d open watch streams", n.id, got, open)
		}
	}
	return nil
}

// liveFrom gives the cluster LiveAfter to recover after the faults end,
// plus 2 s with a node fenced, or uses Config.LiveFrom. A stopped node
// restarts within MaxDown and then gets the same recovery time.
func (s *Sim) liveFrom() int64 {
	if s.cfg.LiveFrom > 0 {
		return s.cfg.LiveFrom
	}
	t := s.recovered()
	if s.lateStopAt > 0 {
		t = max(t, s.lateStopAt+max(s.cfg.Faults.MaxDown, Second)+s.cfg.LiveAfter)
	}
	return t
}

// recovered is when the cluster must serve again after the faults,
// unless a node stopped by then (liveFrom).
func (s *Sim) recovered() int64 {
	// A gray fsync in flight at healing finishes when it finishes, up to
	// 3 s later. Until then its node's term and vote changes and the peer
	// messages behind them are held, so a higher term can reach the new
	// leader late and cost another election (seed 745672193 before #106). Recovery
	// counts from the later of healing and the last such fsync.
	t := max(s.healAt, s.grayHealedAt) + s.cfg.LiveAfter
	// A node that went out after the clients stopped was in for every
	// call the rule counts (#1004's Opus re-check).
	if slices.ContainsFunc(s.nodes, func(n *node) bool { return n.out() && (n.outAt == 0 || n.outAt < s.stopAt) }) {
		// With a node fenced, every election needs both others. One with
		// the longer log and one with the higher term reject each other's
		// pre-votes until the first learns the term from a rejection: one
		// more election timeout, plus one to win (seed 714720575).
		t += 2 * Second
	}
	return t
}

// removalDuring reports whether a call from to to overlaps the
// LiveAfter after the removal of a member.
func (s *Sim) removalDuring(from, to int64) bool {
	at := s.membership.removedAt
	return at > 0 && from <= at+s.cfg.LiveAfter && to >= at
}

// extendLiveness keeps clients running under the rule for as long as a
// run whose start of the rule did not move, Heal less LiveAfter, and at
// least 3 s. Moving its start must not remove the calls that check
// recovery: a node fenced at healing moved it 2 s, a gray fsync another
// 0.75 s, and the 3.25 s left held 47 calls of the 50 the rule asks
// (TestScenarios seed 993, #851). The lock is held.
func (s *Sim) extendLiveness() {
	if stop := s.liveFrom() + max(3*Second, s.cfg.Heal-s.cfg.LiveAfter); stop > s.stopAt {
		s.endAt += stop - s.stopAt
		s.stopAt = stop
	}
}

// checkRecoverable recovers the durable state of every node that runs at
// the end, as a crash then would leave it: the log must open and reach
// what the node reported durable. A disk that only a later restart would
// read is checked too, so a bad record or root shows in the run that wrote
// it (#182).
func (s *Sim) checkRecoverable() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range s.nodes {
		if n.proc == nil || n.fenced {
			continue
		}
		floor := n.floor()
		d, err := s.logOn(n)
		if err != nil && n.rotDamaged && !n.corrupted && refusesDamage(err) {
			// Its next start refuses the rotted log, as it must.
			continue
		}
		if err != nil {
			return fmt.Errorf("node %d cannot recover its log at the end: %w", n.id, err)
		}
		if err := d.close(); err != nil {
			return err
		}
		if d.last < floor {
			return fmt.Errorf("node %d recovers entries to %d at the end, but reported %d durable", n.id, d.last, floor)
		}
	}
	return nil
}
