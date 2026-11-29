package sim

import (
	"fmt"
	"slices"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/k8ssize"
	"github.com/djosh34/tigerstore/internal/mvcc"
	"github.com/djosh34/tigerstore/internal/simrun"
)

// watchClient keeps one logical watch open across node crashes, the way
// Kubernetes does: when its stream breaks, it opens a new one on a random
// node from the next revision it has not seen.
type watchClient struct {
	id       int
	sim      *Sim
	key, end []byte
	prevKV   bool
	progress bool
	// requests makes the client ask its stream for progress now and then,
	// as the apiserver does for a consistent read from its cache.
	requests bool
	// watchID is the ID of the current stream's watcher.
	watchID int64
	// start is the first revision of the watch, known once the first
	// stream is created. next is the first revision not yet seen.
	start, next int64
	// responses are the responses of the current logical watch, kept in
	// the run's recordLog.
	responses []loggedWatch
	// ended holds the logical watches that a compaction canceled; the
	// client then started a new one from the current revision, at
	// restartedAt.
	ended       []segment
	restartedAt int64
	// open is set while the client has a stream, on process proc.
	open bool
	proc *proc
	// slowUntil makes the client slow until then: it takes 0.3 to 1 s
	// over each response (slowWatcher).
	slowUntil int64
}

// WatchRecord is one watch response as the client got it.
type WatchRecord struct {
	Time int64
	Resp *pb.WatchResponse
}

// segment is a logical watch that a compaction ended.
type segment struct {
	start     int64
	responses []loggedWatch
}

// loggedWatch is a watch response in the run's recordLog: when the client
// got it, and whether its events are the watch's next ones.
type loggedWatch struct {
	at     int64
	msg    loggedMessage
	events bool
}

// WatchResult is one logical watch at the end of a run.
type WatchResult struct {
	Key, End       []byte
	PrevKV         bool
	ProgressNotify bool
	Start          int64
	Responses      []WatchRecord
}

// startWatchers starts the watch clients: four over the small keys, or
// with the Kubernetes-shaped load one on each resource prefix, as the
// apiserver keeps, with previous values, progress notifications and
// progress requests. The lock is held.
func (s *Sim) startWatchers() {
	specs := watchSpecs(s.cfg.Objects)
	for i, sp := range specs {
		w := &watchClient{id: i, sim: s, key: []byte(sp.key), prevKV: sp.prevKV, progress: sp.progress, requests: sp.requests}
		if sp.end != "" {
			w.end = []byte(sp.end)
		}
		// Half the watches start from revision 1, or a fork's image's
		// next one, the oldest it holds the events of (history.Start),
		// the rest from now.
		if s.rng.IntN(2) == 0 {
			w.next = s.startRev + 1
		}
		s.watchers = append(s.watchers, w)
		wait, drop := s.rng.Int64N(Second), s.exp(3*Second)
		s.wg.Go(func() { w.run(wait, drop) })
	}
}

// watchSpec is a watch a client keeps open.
type watchSpec struct {
	key, end                   string
	prevKV, progress, requests bool
}

// watchSpecs are the watches of the watch clients: four over the small
// keys, or with the Kubernetes-shaped load on objects, one on each
// resource prefix.
func watchSpecs(objects int) []watchSpec {
	if objects > 0 {
		var specs []watchSpec
		for _, r := range k8ssize.Resources() {
			p := "/registry/" + r + "/"
			specs = append(specs, watchSpec{p, string(prefixEnd([]byte(p))), true, true, true})
		}
		return specs
	}
	return []watchSpec{
		{"k", "l", true, false, false},
		{"k2", "k5", true, true, false},
		{"k3", "", true, false, false},
		{"k", "\x00", false, true, false},
	}
}

// run opens a stream on a random node and follows it, again whenever it
// breaks, until the run ends. Until the clients stop, it also closes the
// stream on purpose at random times, as clients do on a timeout, and
// resumes up to 2 s later, so the next stream catches up on history. A
// node that refused it is not tried next, as a client's balancer moves on
// to another endpoint (#259).
func (w *watchClient) run(wait, dropAt int64) {
	s := w.sim
	var refused *node
	for s.sleep(wait) {
		s.mu.Lock()
		v := s.cfg.voters()
		i := s.rng.IntN(v)
		if s.nodes[i] == refused && v > 1 {
			i = (i + 1 + s.rng.IntN(v-1)) % v
		}
		if s.nodes[i] == s.lagged {
			// LagAtEnd's follower is cut off from the others until the
			// end: a stream there would wait behind them, and miss what
			// they commit meanwhile (holdBack).
			j := (i + 1 + s.rng.IntN(v-1)) % v
			if s.nodes[j] == refused {
				// The first voter that is neither.
				k := 0
				for k == i || k == j {
					k++
				}
				j = k
			}
			i = j
		}
		n := s.nodes[i]
		wait = 100*Millisecond + s.rng.Int64N(400*Millisecond)
		next := w.next
		s.mu.Unlock()
		ws, p, err := s.openStream(n, []int64{next}, func(start int64) *pb.WatchCreateRequest {
			return &pb.WatchCreateRequest{Key: w.key, RangeEnd: w.end, StartRevision: start, PrevKv: w.prevKV, ProgressNotify: w.progress}
		})
		if err != nil {
			refused = n
			continue
		}
		refused = nil
		s.mu.Lock()
		s.tracef("watch %d: stream on node %d from %d", w.id, n.id, next)
		w.open, w.proc, w.watchID = true, p, -1
		if dropAt < s.now() {
			dropAt = s.exp(3 * Second)
		}
		s.mu.Unlock()
		wait, dropAt = w.follow(ws, dropAt)
		s.mu.Lock()
		// Once the run ends, the stream stays open for the checks.
		w.open = w.open && s.ended
		s.mu.Unlock()
	}
}

// follow reads stream ws until it breaks or the client leaves it, and
// returns when to open the next one and when to drop that.
func (w *watchClient) follow(ws watchStream, dropAt int64) (int64, int64) {
	s := w.sim
	var ask <-chan time.Time
	for {
		s.mu.Lock()
		// A drop comes at least 3 s before the end, as the next stream
		// opens up to 2 s later: one that starts below a compaction is
		// canceled, and the new logical watch must be created by the end
		// (#245). Drops after the clients stopped resume over compacted
		// history, which catches B08.
		p, untilDrop, dropping := w.proc, dropAt-s.now(), dropAt < s.endAt-3*Second
		if w.requests && ask == nil {
			ask = time.After(time.Duration(s.exp(progressEvery) - s.now()))
		}
		s.mu.Unlock()
		t := time.NewTimer(time.Duration(max(untilDrop, 0)))
		drop := t.C
		if !dropping {
			t.Stop()
			drop = nil
		}
		select {
		case <-ask:
			t.Stop()
			ask = nil
			r := &pb.WatchRequest{RequestUnion: &pb.WatchRequest_ProgressRequest{ProgressRequest: &pb.WatchProgressRequest{}}}
			if err := ws.Send(p.ctx, r); err != nil {
				// The process went down; its stream with it.
				s.mu.Lock()
				s.tracef("watch %d: progress request: %v", w.id, err)
				s.mu.Unlock()
				ws.Close()
				return 0, dropAt
			}
		case r := <-ws.Responses():
			t.Stop()
			ws.Taken(r)
			s.mu.Lock()
			lat := s.clientLatency()
			if s.now() < w.slowUntil {
				lat += 300*Millisecond + s.rng.Int64N(700*Millisecond)
			}
			s.mu.Unlock()
			if !s.sleep(lat) {
				return 0, dropAt
			}
			s.mu.Lock()
			again := w.receive(r)
			lat = s.clientLatency()
			s.mu.Unlock()
			if again {
				ws.Close()
				return lat, dropAt
			}
		case <-ws.Done():
			t.Stop()
			s.mu.Lock()
			s.tracef("watch %d: stream ended: %v", w.id, ws.Err())
			s.mu.Unlock()
			return 0, dropAt
		case <-p.ctx.Done():
			t.Stop()
			return 0, dropAt
		case <-drop:
			ws.Close()
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.rng.Int64N(2 * Second), s.exp(3 * Second)
		case <-s.end:
			t.Stop()
			return 0, dropAt
		}
	}
}

// receive takes a response of the current stream, and reports whether the
// client must leave it and start a new logical watch. The lock is held.
func (w *watchClient) receive(r *pb.WatchResponse) bool {
	s := w.sim
	var msg loggedMessage
	var err error
	simrun.Aside(func() { msg, err = s.records.encode(r) })
	if err != nil {
		s.fail("keeping a response of watch %d: %w", w.id, err)
		return false
	}
	w.responses = append(w.responses, loggedWatch{at: s.now(), msg: msg})
	if r.Canceled && r.CompactRevision != 0 {
		// The revision it needed is compacted. Like Kubernetes, start a
		// new logical watch from now.
		s.stats.WatchCompacted++
		s.tracef("watch %d: compacted at %d, starting again", w.id, r.CompactRevision)
		w.ended = append(w.ended, segment{start: w.start, responses: w.responses})
		w.start, w.next, w.responses = 0, 0, nil
		w.restartedAt = s.now()
		return true
	}
	if r.Canceled {
		s.fail("watch %d was canceled: %v", w.id, r)
		return false
	}
	if r.Created {
		if w.next == 0 {
			w.next = r.Header.Revision + 1
		}
		if w.start == 0 {
			w.start = w.next
			s.tracef("watch %d: created on node %d from %d", w.id, w.proc.n.id, w.start)
		}
		w.watchID = r.WatchId
		return false
	}
	if r.WatchId == progressWatchID && len(r.Events) == 0 {
		// The answer to a progress request: as a progress notification,
		// every event up to its revision was delivered.
		w.next = max(w.next, r.Header.Revision+1)
		return false
	}
	if r.WatchId != w.watchID {
		s.fail("watch %d got a response for watch ID %d on a stream whose watcher is %d", w.id, r.WatchId, w.watchID)
		return false
	}
	if len(r.Events) == 0 {
		// A progress notification: every event up to its revision was
		// delivered, so clientv3 resumes after it.
		w.next = max(w.next, r.Header.Revision+1)
		return false
	}
	last := w.next
	for _, ev := range r.Events {
		rev := ev.Kv.ModRevision
		if rev < last {
			s.fail("watch %d got an event at revision %d after one at %d", w.id, rev, last)
			return false
		}
		if rev > r.Header.Revision {
			s.fail("watch %d got an event at revision %d in a response with header revision %d", w.id, rev, r.Header.Revision)
			return false
		}
		last = rev
	}
	w.responses[len(w.responses)-1].events = true
	// A revision is never split across responses, so the next stream can
	// start after the last event.
	w.next = last + 1
	return false
}

// checkWatches requires every logical watch to have delivered exactly the
// model's history of its range from its start, in order, without
// duplicates, with previous values where asked. The current one must reach
// the final revision, unless the cluster lost its quorum, and be created,
// unless it lost its quorum and no node is left (live); one that a
// compaction ended must be complete up to its last event. A current one that a compaction restarted less than
// watchRestart before the end may not be created yet: a client may need a
// second try on another node (#259).
func (s *Sim) checkWatches(model *mvcc.Store, res *Result) error {
	for _, w := range s.watchers {
		segs := append(slices.Clone(w.ended), segment{start: w.start, responses: w.responses})
		for i, seg := range segs {
			current := i == len(segs)-1
			if current && seg.start == 0 && s.endAt-w.restartedAt < watchRestart && len(w.ended) > 0 {
				continue
			}
			if current && seg.start == 0 && s.quorumLostAt > 0 && !slices.ContainsFunc(s.nodes, func(n *node) bool { return !n.out() }) {
				// The cluster lost its quorum and every member is out,
				// fenced or not a member, as a lone voter fenced for good
				// leaves none to create it (TestScenarios seed 48, #798).
				// A member stopped on rotted data still counts: it may
				// have served without creating the watch.
				continue
			}
			sg, err := s.decodeSegment(seg)
			if err != nil {
				return err
			}
			res.Watches = append(res.Watches, WatchResult{
				Key: w.key, End: w.end, PrevKV: w.prevKV, ProgressNotify: w.progress, Start: sg.start, Responses: sg.responses,
			})
			res.watchRefs = append(res.watchRefs, slices.Clone(seg.responses))
			if sg.start == 0 {
				if current {
					stream := "it never had a stream"
					if n := w.lastNode(); n != 0 {
						stream = fmt.Sprintf("its last stream was on node %d", n)
					}
					return fmt.Errorf("watch %d was never created; %s, and a compaction last restarted it at %s, %s before the end", w.id, stream, seconds(w.restartedAt), seconds(s.endAt-w.restartedAt))
				}
				return fmt.Errorf("watch %d was canceled before it was created", w.id)
			}
			want := model.History(w.key, w.end, sg.start)
			// A cluster that lost its quorum cannot bring the node of a
			// current watch up to the newest entries a fenced node
			// applied.
			if !current || s.quorumLostAt > 0 {
				last := sg.start - 1
				if len(sg.events) > 0 {
					last = sg.events[len(sg.events)-1].Kv.ModRevision
				}
				want = slices.DeleteFunc(want, func(c mvcc.Change) bool { return c.ModRev() > last })
			}
			if len(sg.events) != len(want) {
				return fmt.Errorf("watch %d (part %d) on %q from %d got %d events, the history has %d", w.id, i, w.key, sg.start, len(sg.events), len(want))
			}
			for j, c := range want {
				ev, err := c.Event(w.prevKV)
				if err != nil {
					return err
				}
				if !proto.Equal(ev, sg.events[j]) {
					return fmt.Errorf("watch %d (part %d) event %d is %v, the history has %v", w.id, i, j, sg.events[j], ev)
				}
			}
		}
	}
	return nil
}

// watchResponses rehydrates at most one logical watch for a conversion
// or hash, without pinning every decoded watch in the Result again.
func (r *Result) watchResponses(i int) ([]WatchRecord, error) {
	w := r.Watches[i]
	if w.Responses != nil || r.records == nil || len(r.watchRefs) != len(r.Watches) {
		return w.Responses, nil
	}
	var out []WatchRecord
	var err error
	simrun.Aside(func() {
		for _, lw := range r.watchRefs[i] {
			var m proto.Message
			if m, err = r.records.decode(lw.msg); err != nil {
				return
			}
			out = append(out, WatchRecord{Time: lw.at, Resp: m.(*pb.WatchResponse)})
		}
	})
	if r.chunks != nil && r.chunks.err != nil {
		return nil, fmt.Errorf("%w: the history's chunks: %w", errRunnerDisk, r.chunks.err)
	}
	return out, err
}

// decodedSegment is a logical watch as its client got it.
type decodedSegment struct {
	start     int64
	events    []*mvccpb.Event
	responses []WatchRecord
}

// decodeSegment returns seg's responses from the run's recordLog.
func (s *Sim) decodeSegment(seg segment) (decodedSegment, error) {
	out := decodedSegment{start: seg.start}
	var err error
	simrun.Aside(func() {
		for _, lw := range seg.responses {
			var m proto.Message
			if m, err = s.records.decode(lw.msg); err != nil {
				return
			}
			r := m.(*pb.WatchResponse)
			out.responses = append(out.responses, WatchRecord{Time: lw.at, Resp: r})
			if lw.events {
				out.events = append(out.events, r.Events...)
			}
		}
	})
	return out, err
}

// progressWatchID is the watch ID of the answer to a progress request,
// which goes to every watch of the stream: etcd's InvalidWatchID.
const progressWatchID = -1

// progressEvery is the mean time between progress requests of a watch
// client that makes them.
const progressEvery = 5 * Second

// watchRestart is how long a watch client has at the end to create a
// logical watch that a compaction restarted: a try, the wait of up to
// 500 ms before the next, and the next on another node.
const watchRestart = Second

// lastNode is the node of the client's last stream, or 0.
func (w *watchClient) lastNode() uint64 {
	if w.proc == nil {
		return 0
	}
	return w.proc.n.id
}

// slowWatcher makes a random watch client slow for 2 to 5 s: its stream
// fills, and its watcher on the node falls behind and catches up from the
// history once the client takes what the stream holds.
func (s *Sim) slowWatcher() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.healed || len(s.watchers) == 0 {
		return false
	}
	w := s.watchers[s.rng.IntN(len(s.watchers))]
	w.slowUntil = min(s.now()+2*Second+s.rng.Int64N(3*Second), s.healAt)
	s.stats.SlowWatchers++
	s.tracef("watch %d: slow until %d ms", w.id, w.slowUntil/Millisecond)
	return true
}
