package sim

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/mvcc"
	"github.com/djosh34/tigerstore/internal/simrun"
	"github.com/djosh34/tigerstore/internal/wl"
)

// checkWL is check for a wl run (Config.wl): every live node applied the
// same log to the same state, the record of committed entries replayed
// ends in that state, and the clients' calls agree with it, as check
// says. The nodes are frozen.
func (s *Sim) checkWL(res *Result) error {
	live, err := s.convergedWL()
	if err != nil {
		return err
	}
	if s.cfg.Membership {
		if err := s.checkMembership(); err != nil {
			return err
		}
	}
	applied := s.applied
	if s.quorumLostAt == 0 {
		applied = live[0].proc.wl.turn.Applied
	}
	ents, err := s.committed(applied)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if e.GetType() != raftpb.EntryNormal || len(e.GetData()) == 0 {
			continue
		}
		ops, err := wlOps(e.GetData())
		if err != nil {
			return fmt.Errorf("entry %d: %w", e.GetIndex(), err)
		}
		for _, op := range ops {
			if s.values != nil {
				s.values.shareMessage(op)
			}
			res.Log = append(res.Log, op)
		}
	}
	model, log, revs, err := replay(s.synth, res.Log)
	if err != nil {
		return err
	}
	res.Log, res.revs, res.logged = log, revs, true
	res.FinalRev = model.Rev()
	all := &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}}
	want, err := model.Range(all)
	if err != nil {
		return err
	}
	if s.quorumLostAt > 0 {
		// The survivors stop where they stopped, each checked against
		// the log up to its own last entry.
		if err := s.survivorReads(live); err != nil {
			return err
		}
	} else if _, err := s.finalReads(live, model.Rev(), want.Kvs, false); err != nil {
		return err
	}
	for _, r := range res.History {
		if r.Err != nil {
			continue
		}
		if err := checkRecord(model, r); err != nil {
			return fmt.Errorf("client %d call at %d ms on node %d: %w\nrequest: %v\nresponse: %v",
				r.Client, r.Call/Millisecond, r.Node+1, err, r.req, r.Resp)
		}
	}
	if err := checkRealTime(res.History); err != nil {
		return err
	}
	if err := checkLog(res); err != nil {
		return err
	}
	if err := s.checkWatches(model, res); err != nil {
		return err
	}
	// Without a quorum no lease expires, so none must be gone by the end;
	// none may expire early either way.
	var imaged map[int64]int64
	if s.synth != nil {
		imaged = s.synth.leases
	}
	alive := aliveLeases(imaged, res.Log)
	if s.quorumLostAt > 0 {
		alive = nil
	}
	if err := s.checkLeasesExpire(res, alive); err != nil {
		return err
	}
	if err := s.checkWatchersFreed(); err != nil {
		return err
	}
	if err := s.checkColdRestarts(res); err != nil {
		return err
	}
	if err := s.checkRecoverable(); err != nil {
		return err
	}
	if s.certsExpiredAt > 0 {
		if err := s.checkExpired(res); err != nil {
			return err
		}
	}
	if s.quorumLostAt > 0 {
		return s.checkUnavailable(res)
	}
	return s.checkLive(res)
}

// wlOps are the writes of a wl batch as etcd's requests, but the
// members' announcements and the callers of writes, which change no key.
func wlOps(data []byte) ([]proto.Message, error) {
	b, err := wl.ParseBatch(data)
	if errors.Is(err, wl.ErrNotBatch) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []proto.Message
	for _, op := range b.Ops {
		m, err := op.Message()
		if err != nil {
			return nil, err
		}
		if pm, ok := m.(proto.Message); ok {
			if _, auth := pm.(*pb.InternalRaftRequest); !auth {
				out = append(out, pm)
			}
		}
	}
	return out, nil
}

// convergedWL checks that every live node is up and applied the same
// entries, which record checked entry by entry, to the same state, and
// returns them. record compares each entry's bytes and the key changes it
// made, and the whole state only where another node took a checkpoint: a
// lease or a compaction applied otherwise between two went unseen, and so
// did one past the last (#1042's review). So the frozen nodes that applied
// the log to the same index must hold the same state (sameStates), with or
// without a quorum. A cluster that lost its quorum cannot bring a node that
// is behind up to date: it returns every live node, whatever it applied.
func (s *Sim) convergedWL() ([]*node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	live := s.live()
	for _, n := range live {
		// A process whose run is returning is as down: it gives back its
		// store (wlHooks.Stopping, #1130).
		if n.proc == nil || n.proc.wl.stopping {
			return nil, fmt.Errorf("node %d is down at the end", n.id)
		}
	}
	if err := sameStates(live); err != nil {
		return nil, err
	}
	if s.quorumLostAt > 0 {
		return live, nil
	}
	first := live[0].proc.wl.turn
	for _, n := range live[1:] {
		if t := n.proc.wl.turn; t.Applied != first.Applied || t.Rev != first.Rev {
			return nil, fmt.Errorf("node %d applied %d entries to revision %d, node %d applied %d to revision %d",
				n.id, t.Applied, t.Rev, live[0].id, first.Applied, first.Rev)
		}
	}
	if r, ok := s.log.get(first.Applied); first.Applied > 0 && !ok {
		return nil, fmt.Errorf("the record of committed entries has no entry %d", first.Applied)
	} else if ok && !r.known {
		return nil, fmt.Errorf("the record of committed entries has only the hash of entry %d", first.Applied)
	}
	return live, nil
}

// countedStates is the nodes whose states sameStates compares: those
// running, but for a process whose run is returning, which gives back the
// store its state reads (wlHooks.Stopping, #1130). The lock is held.
func countedStates(nodes []*node) []*node {
	var running []*node
	for _, n := range nodes {
		if n.out() || n.proc == nil || n.proc.wl.stopping {
			continue
		}
		running = append(running, n)
	}
	return running
}

// sameStates checks that the running nodes, frozen, that applied the log
// to the same index hold the same state (wl.TurnState.State). Its callers
// hold the lock, which Stopping takes to let go of a process's state
// before its run gives back the store (#1130). A running
// node that applied an entry publishes its store at every turn's end,
// one a snapshot installed included, so one with none is an error, not a
// node to skip.
func sameStates(nodes []*node) error {
	running := countedStates(nodes)
	for _, n := range running {
		if t := n.proc.wl.turn; t.Applied > 0 && t.State == nil {
			return fmt.Errorf("node %d applied %d entries and published no state", n.id, t.Applied)
		}
	}
	var err error
	// Aside: the state hash ranges over the store's maps, which in gosim
	// draw from the run's random stream; drawn here, every later choice of
	// the run, and its trace, would change.
	simrun.Aside(func() {
		for i, a := range running {
			ta := a.proc.wl.turn
			if ta.Applied == 0 {
				continue
			}
			for _, b := range running[:i] {
				if tb := b.proc.wl.turn; tb.Applied == ta.Applied {
					if ta.State() != tb.State() {
						err = fmt.Errorf("node %d and node %d applied the log to index %d and hold different states", a.id, b.id, ta.Applied)
					}
					break
				}
			}
			if err != nil {
				return
			}
		}
	})
	return err
}

// finalReads reads every key of each live node at revision rev, which
// the replayed record ends at, and its hash there, and checks that they
// are want and the same on every node, and, if exact, that each node is
// at rev. It returns the hash. A frozen node answers no call: the nodes
// run while they are read, and the reads name the revision.
//
// A node the run rotted stops when a read reaches the rotted value, as
// rotWL wants, and these reads, which read every key, may be the first
// to: one rotted after its start, whose values are read back from its
// log, met it here and failed the run on the read's EOF (#1127). A node
// whose read fails leaves the reads only if it then stops on the rot
// (rotStop), within rotStopWait: the checks leave out a node that did so
// before them (live). An EOF alone, any other error, or no such stop in
// time fails the run, and at least one node must answer.
func (s *Sim) finalReads(live []*node, rev int64, want []*mvccpb.KeyValue, exact bool) (uint32, error) {
	s.thaw()
	defer func() { _ = s.freeze() }()
	var hash uint32
	var first *node
	for _, n := range live {
		s.mu.Lock()
		p, stops := n.proc, n.rotStops
		s.mu.Unlock()
		if p == nil {
			return 0, fmt.Errorf("node %d went down at the end", n.id)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		// Every key in one answer, which in a long Kubernetes run is
		// larger than gRPC's default 4 MiB a message (seeds 1 to 3 of
		// TestKubernetesLoadLong: 8 MB); etcd's server sends it whole.
		got, err := pb.NewKVClient(p.wl.conn).Range(ctx, &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}, Revision: rev, Serializable: true}, grpc.MaxCallRecvMsgSize(math.MaxInt32))
		// An answer is checked as it comes: a node that stops on rot at
		// its hash after a wrong answer is not left out (#1129's review).
		if err == nil && !proto.Equal(&pb.RangeResponse{Kvs: got.Kvs}, &pb.RangeResponse{Kvs: want}) {
			cancel()
			return 0, fmt.Errorf("replaying the committed log gives %d keys at revision %d, node %d has %d", len(want), rev, n.id, len(got.Kvs))
		}
		if err == nil && exact && got.Header.GetRevision() != rev {
			cancel()
			return 0, fmt.Errorf("node %d is at revision %d, where its replay ends at %d", n.id, got.Header.GetRevision(), rev)
		}
		var h *pb.HashKVResponse
		if err == nil {
			h, err = pb.NewMaintenanceClient(p.wl.conn).HashKV(ctx, &pb.HashKVRequest{Revision: rev})
		}
		cancel()
		if err != nil {
			// Only the connection's loss can be the stop: a definite
			// answer, an OutOfRange of the hash say, is the node's, and a
			// stop on rot that a background read found meanwhile does not
			// excuse it (#1129's re-check).
			if status.Code(err) != codes.Unavailable {
				return 0, fmt.Errorf("node %d: the final reads at revision %d: %w", n.id, rev, err)
			}
			if why, ok := s.rotStoppedSince(n, stops); ok {
				s.mu.Lock()
				s.tracef("node %d: left out of the final reads at revision %d: %s", n.id, rev, why)
				s.mu.Unlock()
				continue
			}
			return 0, fmt.Errorf("node %d: the final reads at revision %d: %w", n.id, rev, err)
		}
		if first == nil {
			first, hash = n, h.Hash
		} else if h.Hash != hash {
			return 0, fmt.Errorf("node %d and node %d hash revision %d differently", n.id, first.id, rev)
		}
	}
	if first == nil {
		return 0, fmt.Errorf("no node finished the final reads at revision %d", rev)
	}
	return hash, nil
}

// rotStopWait is how long the end's reads wait for a node whose read
// failed to stop on the rotted value (finalReads).
const rotStopWait = 10 * time.Second

// rotStoppedSince reports whether n, which the run rotted, stopped on the
// rotted value (rotStop) since it had stopped so stops times, waiting up
// to rotStopWait, and why it stopped.
func (s *Sim) rotStoppedSince(n *node, stops int) (string, bool) {
	s.mu.Lock()
	rotted := n.rotted
	s.mu.Unlock()
	if !rotted {
		// A node the run never rotted never stops on rot: its error is
		// its own, at once.
		return "", false
	}
	for deadline := time.Now().Add(rotStopWait); ; time.Sleep(10 * time.Millisecond) {
		s.mu.Lock()
		stopped, why := n.rotted && n.rotStops > stops, n.why
		s.mu.Unlock()
		if stopped {
			return why, true
		}
		if time.Now().After(deadline) {
			return "", false
		}
	}
}

// aliveLeases are the leases the committed log leaves alive: granted, or
// in imaged, a synthetic image's leases, and never revoked, in ID order.
// Main's check asks a live node's core; wl's asks the log every node
// applied.
func aliveLeases(imaged map[int64]int64, log []proto.Message) []int64 {
	alive := map[int64]bool{}
	for id := range imaged {
		alive[id] = true
	}
	for _, op := range log {
		switch r := op.(type) {
		case *pb.LeaseGrantRequest:
			alive[r.ID] = true
		case *pb.LeaseRevokeRequest:
			delete(alive, r.ID)
		}
	}
	return slices.Sorted(maps.Keys(alive))
}

// survivorReads reads every key of each live node of a run that lost its
// quorum at the revision it applied to, and checks them against the log
// up to there: the node is at that revision, as nothing commits after
// the loss, and survivors at the same revision hash it alike (#772).
func (s *Sim) survivorReads(live []*node) error {
	type at struct {
		id   uint64
		hash uint32
	}
	byRev := map[int64]at{}
	for _, n := range live {
		s.mu.Lock()
		applied := n.proc.wl.turn.Applied
		ents, err := s.committed(applied)
		s.mu.Unlock()
		if err != nil {
			return err
		}
		var ops []proto.Message
		for _, e := range ents {
			o, err := wlOps(e.GetData())
			if err != nil {
				return fmt.Errorf("entry %d: %w", e.GetIndex(), err)
			}
			ops = append(ops, o...)
		}
		model, _, _, err := replay(s.synth, ops)
		if err != nil {
			return err
		}
		want, err := model.Range(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}})
		if err != nil {
			return err
		}
		hash, err := s.finalReads([]*node{n}, model.Rev(), want.Kvs, true)
		if err != nil {
			return err
		}
		if o, ok := byRev[model.Rev()]; ok && o.hash != hash {
			return fmt.Errorf("survivors %d and %d hash revision %d differently", o.id, n.id, model.Rev())
		}
		byRev[model.Rev()] = at{n.id, hash}
	}
	return nil
}

// checkUnavailable checks a run that lost its quorum (Config.LoseQuorum):
// no call that needs a quorum (needsQuorum) and started after the loss
// succeeded: no write can commit, no ReadIndex round be answered, no
// lease renewal's batch commit. An entry committed before the loss may
// still apply after it: a survivor can learn its commit late.
func (s *Sim) checkUnavailable(res *Result) error {
	s.mu.Lock()
	own := s.lossWrite
	s.mu.Unlock()
	if !own.tried && !own.skipped {
		return fmt.Errorf("unavailable: the run's own write after the cluster lost its quorum at %d ms was never made", s.quorumLostAt/Millisecond)
	}
	if own.tried && own.err == nil {
		return fmt.Errorf("unavailable: the run's own write after the cluster lost its quorum at %d ms succeeded", s.quorumLostAt/Millisecond)
	}
	for _, op := range res.Log {
		if p, ok := op.(*pb.PutRequest); ok && string(p.Key) == lossKey {
			return fmt.Errorf("unavailable: the run's own write after the cluster lost its quorum at %d ms is in the committed log", s.quorumLostAt/Millisecond)
		}
	}
	writes := 0
	for _, r := range res.History {
		if r.Call <= s.quorumLostAt || !needsQuorum(r.req) {
			continue
		}
		if r.Err == nil {
			return fmt.Errorf("unavailable: client %d's call at %d ms, after the cluster lost its quorum at %d ms, succeeded: %v",
				r.Client, r.Call/Millisecond, s.quorumLostAt/Millisecond, r.req)
		}
		writes++
	}
	s.mu.Lock()
	s.tracef("unavailable: %d calls that need a quorum after the loss of it at %d ms, none succeeded", writes, s.quorumLostAt/Millisecond)
	s.mu.Unlock()
	return nil
}

// lossKey is the key of the run's own write after a quorum loss.
const lossKey = "/quorum-lost/write"

// writeAfterLoss writes lossKey through a node still up, a second after
// the cluster lost its quorum: it must fail and stay out of the log
// (checkUnavailable), and a run whose clients tried no write after the
// loss still checks one (#772). With no node left it tries none.
func (s *Sim) writeAfterLoss() {
	var up *node
	for up == nil {
		if !s.sleep(Second) {
			// The run ended with no node up to write through.
			s.mu.Lock()
			s.lossWrite.skipped = true
			s.mu.Unlock()
			return
		}
		s.mu.Lock()
		for _, n := range s.nodes {
			if !n.out() && n.proc != nil {
				up = n
				break
			}
		}
		s.mu.Unlock()
	}
	_, err := s.call(up, &pb.PutRequest{Key: []byte(lossKey), Value: []byte("after the loss")}, s.cfg.ClientTimeout)
	s.mu.Lock()
	s.lossWrite.tried, s.lossWrite.err = true, err
	s.tracef("unavailable: the run's own write after the loss, through node %d: %v", up.id, err)
	s.mu.Unlock()
}

// needsQuorum reports whether a call can succeed only with a quorum: a
// write, a Txn that is not serializable (etcd answers one whose ops are
// all serializable reads from the node's store), a linearizable read,
// which a ReadIndex round answers, or a lease renewal, which wl
// replicates in a batch (#772).
func needsQuorum(req proto.Message) bool {
	switch r := req.(type) {
	case *pb.TxnRequest:
		return !mvcc.IsTxnSerializable(r)
	case *pb.LeaseKeepAliveRequest:
		return true
	case *pb.RangeRequest:
		return !r.Serializable
	}
	return isWrite(req)
}

// isWrite reports whether req changes the store, which needs a quorum.
func isWrite(req proto.Message) bool {
	switch r := req.(type) {
	case *pb.PutRequest, *pb.DeleteRangeRequest, *pb.LeaseGrantRequest, *pb.LeaseRevokeRequest, *pb.CompactionRequest:
		return true
	case *pb.TxnRequest:
		for _, ops := range [][]*pb.RequestOp{r.Success, r.Failure} {
			for _, op := range ops {
				if op.GetRequestRange() == nil {
					return true
				}
			}
		}
	}
	return false
}
