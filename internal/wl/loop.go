package wl

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"log"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	etcdmetrics "github.com/djosh34/tigerstore/internal/metrics"
	"github.com/djosh34/tigerstore/internal/planted"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"golang.org/x/crypto/bcrypt"
	"golang.org/x/sys/unix"
)

type peerOut struct {
	sock
	peer uint64
	beat bool // the connection of heartbeats and votes (beatMark)
	// noticed is set once the removal notice it read counted
	// (removalNotice), while the IDs it carries come in.
	noticed bool
	// appSince is when the first append sent since the peer last
	// answered one went out, or the last answer if appends sent before
	// it are still unanswered (noteLanes); zero while none waits
	// (onBeats).
	appSince time.Time
	// queued are the appends sent one after another and not answered
	// yet (sendPeer).
	queued queued
	// took is how long the largest append the peer answered whole so far,
	// of tookBytes bytes, took from leaving the buffer to its answer; 0
	// until one was (peerOut.answered): how long held appends' bytes may
	// still be on their way (onTheWay).
	took      time.Duration
	tookBytes uint64
}

// queued are appends sent to a peer, one after another at one term, and
// not answered yet: the index before their first entry, their last
// entry, where the last one's bytes end, counted as sock.written counts,
// and whether each carried the batches it would name. apps are each
// append's last entry and bytes, where an answer ends an append whole;
// wrote is when their bytes all left the buffer, zero while some are in
// it (peerOut.written).
type queued struct {
	term, prev, last, end uint64
	wrote                 time.Time
	carry                 bool
	apps                  []sentApp
}

// sentApp is an append queued on a peer: its last entry, where its bytes
// begin and end, counted as sock.written counts, and when they left the
// buffer, zero while they are in it.
type sentApp struct {
	last, start, end uint64
	wrote            time.Time
}

type peerIn struct {
	sock
	from uint64
	beat bool      // the peer's connection of heartbeats and votes (beatMark)
	held []heldMsg // messages that wait behind an append naming a batch not here yet
}

// heldMsg is a peer's message held in order behind an append that named a
// batch not here yet, with when it came.
type heldMsg struct {
	f  []byte
	at time.Time
}

// loop owns the epoll instance and the node.
type loop struct {
	n *node
	// watch is what the loop tells its watchdog (watchdog.go).
	watch loopWatch
	epfd  int
	hoFD  int // handoffs wake the loop through it
	// resumed are the paused clients a flush resumes (flush).
	resumed []*client
	// waitScratch is serveWaiting's.
	waitScratch []*client

	// stop is Run's context: once it is done the node stops, after a
	// leader's leave. ctx is done once the loop stopped, or Run returned
	// for another reason: it ends the goroutines the node started (goes),
	// which shut then waits for (#819). Until then they serve, through a
	// leave too (#942).
	stop   context.Context
	ctx    context.Context
	cancel context.CancelFunc
	goes   sync.WaitGroup

	mu       sync.Mutex
	stopped  bool
	handoffs []*handoff
	// recvSeq numbers the snapshots received, for their files' names.
	recvSeq atomic.Uint64
	// posts are what other goroutines hand the loop to run.
	posts   []posted
	dials   map[uint64]*dialer // by member, while it is one
	peerTLS *tls.Config        // to dial peers
	http1   *http1             // serves the clients that chose HTTP/1.1
	self    *clientv3.Client   // the node's client of itself, for the gateway and a forwarded promotion's run
	// sideSelf is the side servers' client of the node: one attempt per
	// call, as etcd's in-process client (selfClient), made at the first
	// Lock or Election call (sideServersFor); selfAddr is what it dials.
	sideSelf *clientv3.Client
	selfAddr string
	sideMade int // how many sideSelf were made: one at most

	selfTLS *tls.Config // its TLS configuration
	// metricsSrvs serve --listen-metrics-urls.
	metricsSrvs []*http.Server
	side        *sideServers

	free []int
	tick int64
	// leaveBy is when a leader that stops gives up handing its
	// leadership to a peer, leaveTo; zero while the node runs.
	leaveBy time.Time
	leaveTo uint64
	logged  int64
	last    counters
	lastWAL walStats
	lastAt  time.Time
	lastCPU cpuStats
	// tickStall is what stallStats read at the last tick, and
	// prevStall at the tick before: a slow turn logs the change from the
	// last read before it began (stallBase).
	tickStall, prevStall stallStats
	logger               *log.Logger
	// turnIn is where the turn's input went, but for its clients'
	// sockets, which are the rest.
	turnIn inputTurn
	// turnPosts and turnHandoffs count the posts run and connections
	// taken this turn, for the slow-turn log.
	turnPosts, turnHandoffs int
	next                    time.Time
}

const (
	evHandoff = -1
	evFsync   = -2
	tickEvery = 100 * time.Millisecond
)

// errStopped is Run's error once its context is done.
var errStopped = errors.New("the node was stopped")

// testAfterStopCheck, if set, runs on a loop right after it looked for a
// stop on a wake (TestACancelRightAfterTheLoopLookedWakesItAgain).
var testAfterStopCheck atomic.Pointer[func(l *loop)]

// testTurn, set only by tests and nil otherwise, runs on a loop at each
// of its turns, right after its wait for events (slowLoops, #1138).
var testTurn atomic.Pointer[func(l *loop)]

// Run runs a node until it fails, or until ctx is done, when it returns
// nil.
func Run(ctx context.Context, cfg Config) error {
	if err := run(ctx, cfg); !errors.Is(err, errStopped) {
		return err
	}
	return nil
}

// run runs a node until it fails or ctx is done.
func run(ctx context.Context, cfg Config) error {
	if err := cfg.check(); err != nil {
		return err
	}
	// What the start runs ends when Run returns, failed or stopped.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sys, err := newSysEnv(&cfg)
	if err != nil {
		return err
	}
	logger := cfg.Logger
	sys.warnUnsafe(logger)
	if err := sys.mkdirAll(cfg.DataDir); err != nil {
		return err
	}
	if err := checkNotMain(sys, cfg.DataDir); err != nil {
		return err
	}
	if err := cleanCkptDirAtStart(sys, cfg.DataDir); err != nil {
		return err
	}
	run, err := nextRun(sys, cfg.DataDir)
	if err != nil {
		return err
	}
	var cliTLS *tls.Config
	if cfg.ClientTLS != nil {
		cliTLS = cfg.ClientTLS.Clone()
		cliTLS.NextProtos = []string{"h2", "http/1.1"}
		// A client that offers HTTP/1.1, such as curl or the bench's
		// metrics scraper, gets it; gRPC clients offer only h2.
		h1 := cliTLS.Clone()
		h1.NextProtos = []string{"http/1.1"}
		cliTLS.GetConfigForClient = func(hi *tls.ClientHelloInfo) (*tls.Config, error) {
			if slices.Contains(hi.SupportedProtos, "http/1.1") {
				return h1, nil
			}
			return nil, nil
		}
	}
	n := &node{
		sys: sys, id: cfg.ID, clusterID: cfg.ClusterID, peersOut: map[uint64]*peerOut{}, beatsOut: map[uint64]*peerOut{}, fetching: map[int64]bool{}, metrics: &nodeMetrics{},
		ckptDir: filepath.Join(cfg.DataDir, "ckpt"), ckptLog: cmp.Or(cfg.CheckpointLog, ckptMin), ckptKeys: cfg.CheckpointChunkKeys, catchup: cmp.Or(cfg.CatchupEntries, storageWindow), confState: &pb.ConfState{},
		self:   member{id: cfg.ID, name: cfg.Name, clientURLs: cfg.ClientURLs},
		format: baseFormat, auth: newAuthStore(), tokens: map[string]*simpleToken{}, logins: map[handle]authLogin{},
		oldPeerWire: cfg.oldPeerWire, sharePinned: cfg.tablesShare, holdCkpt: cfg.holdCkpt, peerUnchecked: cfg.PeerClientTLS != nil && cfg.PeerClientTLS.InsecureSkipVerify,
	}
	if cfg.TraceLargePuts {
		n.putTimings = &putTimings{pending: make(map[uint64][]*putTiming)}
	}
	n.startRun(run)
	if n.sideSecret, err = newSideSecret(); err != nil {
		return err
	}
	// A new cluster's log starts with a ConfChange for each member, which
	// the apply makes the member list. Until it has the list, a node dials
	// the members it was told of: a node that joins, and one that starts
	// again before its cluster committed those ConfChanges, which would
	// otherwise answer its leader never (seed 10161 of TestWLFaultSeeds).
	var peers []raft.Peer
	for _, m := range cfg.Members {
		mem, err := m.member()
		if err != nil {
			return err
		}
		peers = append(peers, raft.Peer{ID: m.ID, Context: ccContext(0, 0, &mem)})
		n.seed = append(n.seed, mem)
	}
	if n.st, err = newStoreFor(cfg.MemoryBudget, cfg.MemoryMlock); err != nil {
		return err
	}
	// What the node mapped goes back when run returns, stopped or
	// failed: deferred first, it runs last, after the loop's shut ended
	// every goroutine that reads it, or after a failed start's cleanup.
	// Before, a process that ran a node again kept the last one's store,
	// some 15 GiB of address space and more, its rings and its log's
	// stage (#1124). A test reads the node's store first.
	defer func() {
		// The large replies still under way end with the node: what they
		// hold goes, sortBytes back to 0 (#1021's review).
		n.endBigs()
		if f := testBeforeRelease; f != nil {
			f(cfg.DataDir, n)
		}
		n.releaseAtReturn(n.sys.hooked())
	}()
	// Through the config's logger: the node has no shell to log through
	// yet.
	logSlab(logger.Printf, n.st, cfg.MemoryBudget)
	n.fwd = make([]fwdBatch, fwdSlots)
	n.fwdPeers = map[uint64][]fwdBatch{}
	n.sideCalls = map[handle]context.CancelFunc{}
	n.sideReqs = map[handle][]byte{}
	n.carryUntil = map[uint64]time.Time{}
	n.sizes = sizeFor(cfg.MemoryBudget)
	n.connOut, n.connIn = n.sizes.connOut(1), n.sizes.connIn(1)
	if n.ring, err = newRing(n.sizes.ring); err != nil {
		return err
	}
	if n.rx, err = newRing(n.sizes.ring); err != nil {
		return err
	}
	// The side ring holds the failure branches of Txns.
	if n.side, err = newRing(n.sizes.side); err != nil {
		return err
	}
	// The store starts from the newest checkpoint, and Raft's storage
	// takes what the log holds after it; Raft then hands out the committed
	// entries again, and the apply builds the rest of the store from them.
	n.storage = newLogStorage(nil)
	n.storage.raftApplied = n.raftApplied
	n.storage.heldMax = cmp.Or(cfg.HeldEntries, n.sizes.held)
	n.st.slabCap = cfg.slabCap
	from, err := n.loadWithinBudget(cfg.MemoryBudget, n.sizes.mapped())
	if err != nil {
		return err
	}
	if n.wal, err = openWALRun(n.sys, filepath.Join(cfg.DataDir, "wal"), n.sizes.stage, logRing(&cfg), n.ckptCut, from, n.run, n.storage.restore); err != nil {
		return err
	}
	if r := n.wal.ring; r != nil {
		how := "formatted before"
		if n.wal.formatted > 0 {
			how = "formatted in " + n.wal.formatted.Round(time.Millisecond).String()
		}
		logger.Printf("the log's ring: %d segments of %d bytes, %s", r.segs, r.segSize, how)
	}
	// A start that fails from here on stops the goroutines it started:
	// the log's, the remover's and the node's own client. Left behind, a
	// start that refused a damaged value left the log's helper waiting
	// for good (#723). Once the loop runs, its shut stops them.
	var l *loop
	up := false
	defer func() {
		if up {
			return
		}
		n.wal.close()
		if n.rm != nil {
			n.rm.close()
		}
		if l != nil && l.self != nil {
			_ = l.self.Close()
		}
		if l != nil && l.sideSelf != nil {
			_ = l.sideSelf.Close()
		}
		// The loop's own descriptors, which its shut closes once it runs:
		// a start that failed after them left them open.
		if l != nil && l.epfd >= 0 {
			_ = sysClose(l.epfd)
		}
		if l != nil && l.hoFD >= 0 {
			_ = sysClose(l.hoFD)
		}
	}()
	n.storage.log = n.wal
	n.st.log = n.wal
	if r := n.wal.ring; r != nil {
		// A ring formatted before keeps its size, whatever the
		// configuration asks for now.
		if err := ringTakes(r.segs*r.segSize, cfg.requestBytes()); err != nil {
			return err
		}
	}
	if err := n.st.checkLogValues(from); err != nil {
		return err
	}
	n.wal.durableHS = n.storage.hs
	n.limitGo()
	// The hard state the checkpoint's pointer kept may be older than the
	// checkpoint: what it holds is committed.
	if hs := n.storage.hs; hs.GetCommit() < n.storage.snapIndex {
		hs.Commit = new(n.storage.snapIndex)
	}
	n.term, n.commit = n.storage.hs.GetTerm(), n.storage.hs.GetCommit()
	// Every entry the log holds past the commit has its commit synced
	// (mustSyncCommit): the start did not read their kinds.
	n.recoveredLast = n.storage.lastIndex()
	n.recoveredCommit = n.commit
	n.storage.replayTo = n.recoveredLast
	if err := n.seedBacklog(); err != nil {
		return err
	}
	n.storage.confsApplied(n.applied)
	if planted.On("B23") && n.commit > n.applied {
		n.plantedSkip = n.commit
	}
	n.simRecovered()
	n.rn, err = raft.NewRawNode(raftConfig(n.id, n.storage, n.sizes, len(cfg.Members)))
	if err != nil {
		return err
	}
	if n.storage.lastIndex() == 0 && n.storage.snap == nil && !cfg.Join {
		if err := n.rn.Bootstrap(peers); err != nil {
			return err
		}
	} else {
		logger.Printf("recovered the log: entries to %d, hard state term %d commit %d", n.storage.lastIndex(), n.term, n.commit)
	}

	// Its descriptors are -1 until made: a start that fails before the
	// loop runs closes those made (#1124's review).
	l = &loop{n: n, dials: map[uint64]*dialer{}, logger: logger, lastAt: time.Now(), peerTLS: cfg.PeerClientTLS, epfd: -1, hoFD: -1}
	n.shell = l
	if testLoops != nil {
		testLoops(n.id, l)
	}
	n.rm = newRemover(n.sys, l.wakeLoop)
	epfd, err := n.sys.epollCreate()
	if err != nil {
		return err
	}
	l.epfd = epfd
	hoFD, err := n.sys.eventfd(true)
	if err != nil {
		return err
	}
	l.hoFD = hoFD
	if err := n.sys.epollCtl(l.epfd, unix.EPOLL_CTL_ADD, l.hoFD, unix.EPOLLIN, evHandoff); err != nil {
		return err
	}
	if err := n.sys.epollCtl(l.epfd, unix.EPOLL_CTL_ADD, n.wal.wakeFD, unix.EPOLLIN, evFsync); err != nil {
		return err
	}
	l.stop = ctx
	l.ctx, l.cancel = context.WithCancel(context.WithoutCancel(ctx))
	defer l.cancel()
	// The node's own client dials a TLS client listener, or a plain one
	// when the node has none.
	selfLn := slices.Concat(cfg.ClientListeners, cfg.PlainClientListeners)[0]
	if len(cfg.ClientListeners) > 0 {
		l.selfTLS = selfTLS(cfg.ClientTLS)
	}
	if l.self, err = selfClient(n.sys, endpointOf(selfLn), l.selfTLS, 0); err != nil {
		return err
	}
	l.selfAddr = endpointOf(selfLn)
	l.side = newSideServers()
	set := cfg.Metrics
	if set == nil {
		if set, err = etcdmetrics.New(nil); err != nil {
			return err
		}
	}
	n.extensive = cfg.ExtensiveMetrics
	n.quota = cmp.Or(cfg.QuotaBackendBytes, defaultQuota)
	n.linePinned = cfg.TablesLine
	n.progressEvery = cmp.Or(cfg.ProgressNotify, defaultProgressNotify)
	n.maxRequest, n.maxTxnOps, n.limitsSet = cfg.MaxRequestBytes, cfg.MaxTxnOps, cfg.RequestLimitsSet
	n.clientCertAuth = cfg.ClientCertAuth
	// Whether auth is on, as recovered, before any client is served: the
	// gateway's 400 reads it (#1095's re-check).
	n.authChanged()
	n.maxStreams = defaultMaxStreams
	if cfg.MaxStreams > 0 && cfg.MaxStreams < defaultMaxStreams {
		n.maxStreams = cfg.MaxStreams
	}
	n.jwt, n.tokenTTL, n.bcryptCost = cfg.JWT, cmp.Or(cfg.TokenTTL, defaultTokenTTL), cmp.Or(cfg.BcryptCost, bcrypt.DefaultCost)
	n.compactor = newCompactor(cfg.AutoCompactPeriod, cfg.AutoCompactRevisions, time.Now())
	n.wal.prom.Store(set)
	n.prom = set
	prom, err := newPromHandler(set, cfg.ExtensiveMetrics, l.scrape, &n.metrics.peerSent)
	if err != nil {
		return err
	}
	api := &httpAPI{
		m: n.metrics, prom: prom, set: set, cors: cfg.CORS, hosts: cfg.HostWhitelist, pprof: cfg.Pprof, raftStatus: l.raftStatus, read: l.healthRead,
		clientCertAuth: cfg.ClientCertAuth, authOn: &n.metrics.authOn,
	}
	if l.http1, err = startHTTP1(ctx, l.self.ActiveConnection(), api); err != nil {
		return err
	}
	for _, ln := range cfg.MetricsListeners {
		srv := &http.Server{Handler: api.metricsHandler(), ReadHeaderTimeout: time.Minute}
		l.metricsSrvs = append(l.metricsSrvs, srv)
		l.goes.Go(func() { _ = srv.Serve(ln) })
	}
	up = true
	defer l.shut(slices.Concat(cfg.ClientListeners, cfg.PlainClientListeners, cfg.PeerListeners)...)
	l.goes.Go(func() {
		select {
		case <-ctx.Done():
			l.mu.Lock()
			defer l.mu.Unlock()
			l.wake()
		case <-l.ctx.Done():
		}
	})
	for _, ln := range cfg.ClientListeners {
		l.goes.Go(func() { l.accept(ln, cliTLS, kindClient, logger) })
	}
	for _, ln := range cfg.PlainClientListeners {
		l.goes.Go(func() { l.accept(ln, nil, kindClient, logger) })
	}
	for _, ln := range cfg.PeerListeners {
		l.goes.Go(func() { l.accept(ln, cfg.PeerServerTLS, kindPeerIn, logger) })
	}
	n.metrics.learner.Store(n.isLearner())
	l.syncDials()
	logger.Printf("node %s (id %d) up: clients %v, peers %v", cfg.Name, n.id, addrs(slices.Concat(cfg.ClientListeners, cfg.PlainClientListeners)), addrs(cfg.PeerListeners))
	return l.run()
}

func addrs(lns []net.Listener) []string {
	var out []string
	for _, ln := range lns {
		out = append(out, ln.Addr().String())
	}
	return out
}

// accept takes the connections of ln: with TLS by cfg, or plain with
// none, a client listener's of an http or unix URL.
func (l *loop) accept(ln net.Listener, cfg *tls.Config, kind uint8, logger *log.Logger) {
	for {
		nc, err := ln.Accept()
		// A listener may fail otherwise once closed: the stop ends the
		// accepts either way.
		if errors.Is(err, net.ErrClosed) || err != nil && l.ctx.Err() != nil {
			return
		}
		if err != nil {
			logger.Printf("accept: %v", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		l.goes.Go(func() {
			var h *handoff
			var err error
			if cfg == nil {
				// A client of a listener without TLS.
				h, err = plainHandoff(l.ctx, l.n.sys, nc)
			} else {
				h, err = handshake(l.ctx, l.n.sys, nc, cfg, kind)
			}
			if err != nil {
				return
			}
			if h.h1 != nil {
				l.http1.serve(h.h1)
				return
			}
			if kind == kindPeerIn {
				l.peerHello(h)
				return
			}
			l.handOver(h)
		})
	}
}

// dialer keeps the two connections to one member: the one of appends
// and the rest, and the one of heartbeats and votes (beatMark). Each
// dials addr again when its redial says it closed, until stop.
type dialer struct {
	addr                 string
	redial, rebeat, stop chan struct{}
}

// syncDials dials the members the list holds, or the seed while it is
// empty, and stops dialing the others: a member that moved its peer URL
// is dialed at the new one.
func (l *loop) syncDials() {
	n := l.n
	want := n.members
	if len(want) == 0 {
		want = n.seed
	}
	for id, addr := range n.heard {
		if !slices.ContainsFunc(want, func(m member) bool { return m.id == id }) {
			want = append(slices.Clip(want), member{id: id, peerURLs: []string{"https://" + addr}})
		}
	}
	keep := map[uint64]bool{}
	self := n.peerAddr()
	for i := range want {
		m := &want[i]
		addr := m.peerAddr()
		// A member at this node's own address is one it replaced, whose
		// removal it has not applied yet. Dialed, it would be this node,
		// which would take what Raft sends that member; etcd's peer
		// handler refuses a stream not meant for it.
		if m.id == n.id || addr == self {
			continue
		}
		keep[m.id] = true
		if d := l.dials[m.id]; d != nil && d.addr == addr {
			continue
		}
		l.stopDial(m.id)
		d := &dialer{addr: addr, redial: make(chan struct{}, 1), rebeat: make(chan struct{}, 1), stop: make(chan struct{})}
		l.dials[m.id] = d
		// m points into the member list, which may change while they run.
		id := m.id
		l.goes.Go(func() { l.dial(id, d, false) })
		l.goes.Go(func() { l.dial(id, d, true) })
	}
	for id := range l.dials {
		if !keep[id] {
			l.stopDial(id)
		}
	}
}

// stopDial stops dialing member id and closes the connections to it.
func (l *loop) stopDial(id uint64) {
	d := l.dials[id]
	if d == nil {
		return
	}
	close(d.stop)
	delete(l.dials, id)
	for _, p := range []*peerOut{l.n.peersOut[id], l.n.beatsOut[id]} {
		if p != nil && !p.dead {
			l.closeSock(p.idx)
		}
	}
}

// dialRedial is the channel that tells member id's dialer to dial its
// connection of heartbeats (beat) or its other one again, nil if the
// node no longer dials it.
func (l *loop) dialRedial(id uint64, beat bool) chan struct{} {
	d := l.dials[id]
	switch {
	case d == nil:
		return nil
	case beat:
		return d.rebeat
	}
	return d.redial
}

// membersChanged dials the members the list holds, and closes the
// connections of those it no longer holds: one that dials again is told
// it was removed.
func (l *loop) membersChanged() {
	l.n.metrics.learner.Store(l.n.isLearner())
	for id := range l.n.heard {
		if l.n.removed[id] || l.n.memberAt(id) >= 0 {
			delete(l.n.heard, id)
		}
	}
	l.syncDials()
	for _, x := range l.n.socks {
		if p, ok := x.(*peerIn); ok && !p.dead && !l.n.mayPeer(p.from) {
			l.closeSock(p.idx)
		}
	}
}

// mayPeer reports whether a peer of the cluster may connect as id: any
// that the node has not seen removed. A member added in entries the node
// has not applied yet must reach it, as etcd's peer handler takes
// messages from any member not removed: with one voter gone, a node that
// lags may be the vote a newer member needs to lead (TestMembershipFaults
// seed 958846293).
func (n *node) mayPeer(id uint64) bool { return !n.removed[id] }

// helloHdr is a hello's ID, the member it is for, its cluster and the
// length of the address after it.
const helloHdr = 8 + 8 + 8 + 2

// peerHelloBytes is what a node says first on a connection to a peer:
// its ID, with snapMark for a snapshot's or beatMark for the heartbeats',
// the ID of the member it means to reach, its cluster's, and the address
// it takes peers at, if it is one they should dial. A node refuses a
// hello meant for another member, as etcd's peer handler refuses a
// stream not meant for it: a member may sit at an address another had,
// and a node that lags still dials the other there (#939).
func peerHelloBytes(id, to, cluster uint64, addr string) []byte {
	b := binary.LittleEndian.AppendUint64(nil, id)
	b = binary.LittleEndian.AppendUint64(b, to)
	b = binary.LittleEndian.AppendUint64(b, cluster)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(addr)))
	return append(b, addr...)
}

// PeerHello is the hello that a connection to node to of cluster as its
// peer id says first, with no address to be dialed back at: for a test
// that speaks to a node as one of its peers (cmd/chaos's rolling upgrade).
func PeerHello(id, to, cluster uint64) []byte { return peerHelloBytes(id, to, cluster, "") }

// peerAddr is the address this node takes peers at, as its list or the
// members it was told of name it.
func (n *node) peerAddr() string {
	for _, ms := range [][]member{n.members, n.seed} {
		if i := slices.IndexFunc(ms, func(m member) bool { return m.id == n.id }); i >= 0 {
			return ms[i].peerAddr()
		}
	}
	return ""
}

func (l *loop) dial(id uint64, d *dialer, beat bool) {
	c := l.peerTLS.Clone()
	host, _, _ := net.SplitHostPort(d.addr)
	c.ServerName = host
	pause := func() bool {
		select {
		case <-l.ctx.Done():
			return false
		case <-d.stop:
			return false
		case <-time.After(100 * time.Millisecond):
			return true
		}
	}
	for {
		nc, err := l.n.sys.dial(l.ctx, d.addr, time.Second)
		if err != nil {
			if !pause() {
				return
			}
			continue
		}
		h, err := handshake(l.ctx, l.n.sys, nc, c, kindPeerOut)
		if err != nil {
			if !pause() {
				return
			}
			continue
		}
		h.peer, h.beat = id, beat
		l.handOver(h)
		redial := d.redial
		if beat {
			redial = d.rebeat
		}
		select {
		case <-redial:
		case <-d.stop:
			return
		case <-l.ctx.Done():
			return
		}
		if !pause() {
			return
		}
	}
}

func (l *loop) handOver(h *handoff) {
	l.mu.Lock()
	if l.stopped {
		l.mu.Unlock()
		_ = sysClose(h.fd)
		return
	}
	l.handoffs = append(l.handoffs, h)
	l.wake()
	l.mu.Unlock()
}

// testLoops, set only by tests, is told of each loop a node starts.
var testLoops func(id uint64, l *loop)

// testBeforeRelease, set only by tests, reads a node's store as run
// returns, before release gives it back (checkStates, #1124).
var testBeforeRelease func(dataDir string, n *node)

// wakeStops reads the loop's wake, and reports whether the loop must stop:
// Run's context (stop) is done and, if it leads, it has no one to hand the
// leadership to (leave). The wake is read before the stop is looked at. A
// cancel writes its wake after its context is done, so either the read
// takes it and the check sees the cancel, or it comes after the read and
// wakes the next turn. Read after the check, it could take a cancel's wake
// with a post's, and the loop never looked again (#828).
func (l *loop) wakeStops() bool {
	var b [8]byte
	_, _ = sysRead(l.hoFD, b[:])
	if l.stop.Err() != nil && l.leaveBy.IsZero() && !l.leave() {
		return true
	}
	if f := testAfterStopCheck.Load(); f != nil {
		(*f)(l)
	}
	return false
}

// posted is a function another goroutine handed the loop, and what frees
// what it would take over if the loop stops before it runs.
type posted struct {
	run  func() error
	drop func()
}

// post hands the loop fn to run in its next turn.
func (l *loop) post(fn func() error) { l.postOr(fn, nil) }

// postOr is post with drop, if not nil, run instead of fn if the loop
// stops first, as it ran fn's work for nothing.
func (l *loop) postOr(fn func() error, drop func()) {
	l.mu.Lock()
	if l.stopped {
		l.mu.Unlock()
		if drop != nil {
			drop()
		}
		return
	}
	l.posts = append(l.posts, posted{fn, drop})
	l.wake()
	l.mu.Unlock()
}

// stopPosts stops the loop taking posts, and drops those it did not run.
func (l *loop) stopPosts() {
	l.mu.Lock()
	l.stopped = true
	ps := l.posts
	l.posts = nil
	l.mu.Unlock()
	for _, p := range ps {
		if p.drop != nil {
			p.drop()
		}
	}
}

func (l *loop) logf(format string, args ...any) { l.logger.Printf(format, args...) }

// offLoop runs work in a goroutine of its own, and what it returns on the
// loop.
func (l *loop) offLoop(work func() func() error) {
	l.goes.Go(func() { l.post(work()) })
}

// healthRead is the read of etcd's health checks, made on the loop as
// etcd makes it in its server: a serializable one reads the store as it
// is, a linearizable one waits for a ReadIndex as a range does. It fails
// if the loop does not answer within etcd's request timeout.
func (l *loop) healthRead(serializable bool) error {
	got := make(chan struct{})
	l.post(func() error {
		if serializable {
			close(got)
			return nil
		}
		l.n.reads = append(l.n.reads, pendingRead{h: noHandle, done: func() { close(got) }})
		return nil
	})
	select {
	case <-got:
		return nil
	case <-time.After(healthTimeout):
		return errHealthTimeout
	}
}

var errHealthTimeout = errors.New("etcdserver: request timed out")

// raftStatus is the node's Raft status in JSON, read on the loop, or nil
// if the loop does not answer in time.
func (l *loop) raftStatus() []byte {
	got := make(chan []byte, 1)
	l.post(func() error {
		b, err := l.n.rn.Status().MarshalJSON()
		if err != nil {
			b = nil
		}
		got <- b
		return nil
	})
	select {
	case b := <-got:
		return b
	case <-time.After(healthTimeout):
		return nil
	}
}

// wakeLoop wakes the loop from another goroutine.
func (l *loop) wakeLoop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.wake()
}

// leave starts handing the leadership of a node that stops to the voter
// furthest along that it has a connection to, as etcd's leader does when it stops, so a peer
// leads once the process is gone. It reports whether the loop waits for
// that.
func (l *loop) leave() bool {
	n := l.n
	if !n.leading() {
		return false
	}
	to, match := uint64(0), uint64(0)
	for id, pr := range n.rn.Status().Progress {
		if p := n.peersOut[id]; p == nil || p.dead || id == n.id || pr.IsLearner {
			continue
		}
		if to == 0 || pr.Match > match {
			to, match = id, pr.Match
		}
	}
	if to == 0 {
		return false
	}
	l.logger.Printf("stopping: handing the leadership to %x", to)
	n.rn.TransferLeader(to)
	l.leaveBy, l.leaveTo = n.now.Add(moveTimeout), to
	return true
}

// runPosts runs what other goroutines posted.
func (l *loop) runPosts() error {
	l.mu.Lock()
	ps := l.posts
	l.posts = nil
	l.mu.Unlock()
	l.turnPosts += len(ps)
	for i, p := range ps {
		if err := p.run(); err != nil {
			// The loop stops on err: its stop drops the rest.
			l.mu.Lock()
			l.posts = append(ps[i+1:], l.posts...)
			l.mu.Unlock()
			return err
		}
	}
	return nil
}

// wake wakes the loop through its handoff eventfd, unless it stopped and
// closed it. The caller holds l.mu.
func (l *loop) wake() {
	if l.stopped {
		return
	}
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], 1)
	_, _ = sysWrite(l.hoFD, b[:])
}

// shut ends the goroutines the node started and waits for them, then
// closes what the stopped loop had open: its listeners, sockets, files,
// log and file descriptors.
func (l *loop) shut(listeners ...net.Listener) {
	l.cancel()
	for _, ln := range listeners {
		_ = ln.Close()
	}
	for _, srv := range l.metricsSrvs {
		_ = srv.Close()
	}
	var sideErr error
	if l.sideSelf != nil {
		sideErr = l.sideSelf.Close()
	}
	if err := errors.Join(l.http1.stop(), l.self.Close(), sideErr); err != nil {
		l.logger.Printf("stop the HTTP/1.1 server and the node's own client: %v", err)
	}
	l.stopPosts()
	l.mu.Lock()
	hs := l.handoffs
	l.handoffs = nil
	l.mu.Unlock()
	for _, h := range hs {
		_ = sysClose(h.fd)
	}
	// They may read the log until they end. A restart in this process
	// would reuse its files (#819).
	l.goes.Wait()
	for idx, x := range l.n.socks {
		if x != nil {
			l.closeSock(idx)
		}
	}
	l.n.abortCkpt()
	for _, cs := range l.n.clientSnaps {
		_ = cs.f.Close()
	}
	l.n.clientSnaps = nil
	l.n.wal.close()
	if l.n.rm != nil {
		l.n.rm.close()
	}
	_ = sysClose(l.epfd)
	_ = sysClose(l.hoFD)
}

func (l *loop) takeHandoffs() {
	l.mu.Lock()
	hs := l.handoffs
	l.handoffs = nil
	l.mu.Unlock()
	l.turnHandoffs += len(hs)
	n := l.n
	for _, h := range hs {
		idx := l.slot()
		var s *sock
		switch h.kind {
		case kindClient:
			if n.clients >= n.sizes.maxClients() {
				// The client buffers hold no more connections.
				n.stats.clientsRefused++
				_ = sysClose(h.fd)
				l.free = append(l.free, idx)
				continue
			}
			n.clients++
			c := newClient(h, n)
			n.socks[idx] = c
			s = &c.sock
		case kindPeerIn:
			// As etcd v3.7.2's stream handler, a removed sender is told so
			// before the target is checked: a member removed while it was
			// down may reach only members that replaced its old peers at
			// their addresses. The notice names this node, so that the
			// sender counts it as itself, not as the member it dialed.
			if !n.mayPeer(h.peer) || h.to != n.id {
				if n.removed[h.peer] {
					n.putNotice(h.pre, h.peer)
					_, _ = h.pre.flush()
				} else {
					l.logger.Printf("refused a peer connection from %x meant for member %x", h.peer, h.to)
				}
				_ = sysClose(h.fd)
				l.free = append(l.free, idx)
				continue
			}
			p := &peerIn{sock: *h.pre, from: h.peer, beat: h.beat}
			p.stats = &n.stats
			if n.memberAt(h.peer) < 0 && h.addr != "" && n.heard[h.peer] != h.addr {
				if n.heard == nil {
					n.heard = map[uint64]string{}
				}
				n.heard[h.peer] = h.addr
				l.syncDials()
			}
			n.socks[idx] = p
			s = &p.sock
		case kindPeerOut:
			if l.dials[h.peer] == nil {
				_ = sysClose(h.fd)
				l.free = append(l.free, idx)
				continue
			}
			p := &peerOut{sock: *newSock(h, &n.stats), peer: h.peer, beat: h.beat}
			p.sent = &n.metrics.peerSent
			n.socks[idx] = p
			s = &p.sock
			// The new connection replaces the old before the old closes:
			// closing a peer's current connection tells its dialer to dial
			// again, and that dial's handoff closed this one in turn,
			// every 100 ms for good, with what the peer held behind a
			// named batch (TestWLRefusesAMisreadLog, seed 1).
			outs, hello := n.peersOut, n.id
			if h.beat {
				outs, hello = n.beatsOut, n.id|beatMark
			}
			old := outs[h.peer]
			outs[h.peer] = p
			if old != nil && !old.dead {
				l.closeSock(old.idx)
			}
			s.put(peerHelloBytes(hello, h.peer, n.clusterID, n.peerAddr()))
			n.markDirty(s)
		}
		s.idx, s.gen = idx, n.gens[idx]
		if err := n.sys.epollCtl(l.epfd, unix.EPOLL_CTL_ADD, h.fd, unix.EPOLLIN|unix.EPOLLRDHUP, int32(idx)); err != nil {
			l.closeSock(idx)
			continue
		}
		// Bytes read with the handshake or the hello wait already.
		if s.iw > s.ir || s.pw > s.pr {
			l.input(idx, false)
		}
	}
}

func (l *loop) slot() int {
	n := l.n
	if k := len(l.free); k > 0 {
		idx := l.free[k-1]
		l.free = l.free[:k-1]
		return idx
	}
	n.socks = append(n.socks, nil)
	n.gens = append(n.gens, 1)
	return len(n.socks) - 1
}

func sockOf(x any) *sock {
	switch v := x.(type) {
	case *client:
		return &v.sock
	case *peerIn:
		return &v.sock
	case *peerOut:
		return &v.sock
	}
	return nil
}

func (l *loop) closeSock(idx int) {
	n := l.n
	x := n.socks[idx]
	s := sockOf(x)
	if s == nil || s.dead {
		return
	}
	s.dead = true
	_ = sysClose(s.fd)
	switch v := x.(type) {
	case *client:
		defer v.dropAll()
		n.clients--
		n.cancelSides(idx)
		for i := range v.slots {
			st := &v.slots[i]
			if n.putTimings != nil {
				n.tracePutClosed(st)
			}
			if st.open && st.watch {
				n.closeWatchStream(v, st)
			}
			st.fail = nil
		}
		for _, st := range v.over {
			if n.putTimings != nil {
				n.tracePutClosed(st)
			}
			if st.watch {
				n.closeWatchStream(v, st)
			}
			st.fail = nil
		}
	case *peerOut:
		outs := n.peersOut
		if v.beat {
			outs = n.beatsOut
		}
		if outs[v.peer] == v {
			delete(outs, v.peer)
			if !v.beat {
				n.rn.ReportUnreachable(v.peer)
			}
			select {
			case l.dialRedial(v.peer, v.beat) <- struct{}{}:
			default:
			}
		}
	}
	n.socks[idx] = nil
	n.gens[idx]++
	l.free = append(l.free, idx)
}

// input reads what socket idx has and handles it; hup says its other end
// closed or it failed.
func (l *loop) input(idx int, hup bool) {
	n := l.n
	x := n.socks[idx]
	s := sockOf(x)
	if s == nil || s.dead {
		return
	}
	if c, ok := x.(*client); ok {
		c.busy = l.tick
		if c.in == nil {
			if hup && (len(n.waiting) > 0 || n.cpool+c.bufNeed() > n.sizes.clientInBufs()) {
				// Its other end closed while it waits for buffers: the
				// close stays reported until it reads, so the loop would
				// turn at once until then, and the simulator's clock
				// stop (#689's N re-check). Nothing it sent can be
				// answered to a client that went.
				l.closeSock(idx)
				return
			}
			if len(n.waiting) > 0 || n.cpool+c.bufNeed() > n.sizes.clientInBufs() {
				// The client buffers are full, or others wait for them
				// first: it waits in turn (serveWaiting).
				if !c.starved {
					c.starved = true
					n.waiting = append(n.waiting, c)
					n.stats.clientsWaited++
				}
				n.markDirty(&c.sock)
				return
			}
			c.takeBufs()
		}
	}
	got, err := s.readSock()
	if err == nil && (got || s.iw > s.ir) {
		err = s.open()
	}
	if err == nil {
		switch v := x.(type) {
		case *client:
			err = v.frames(n)
			if err == nil && (v.paused || v.tokenWait != 0 || v.roomNeed != 0) {
				// Nothing more is read from it until a flush resumes it.
				n.markDirty(&v.sock)
			}
		case *peerIn:
			err = n.peerFrames(v)
		case *peerOut:
			n.noticeIn(v)
		}
	}
	if err != nil {
		l.closeClient(idx, err)
	}
}

// closeClient closes socket idx, which met err; a client that broke
// HTTP/2 hears why first.
func (l *loop) closeClient(idx int, err error) {
	var e h2Error
	if c, ok := l.n.socks[idx].(*client); ok && errors.As(err, &e) {
		c.goAway(e)
	}
	l.closeSock(idx)
}

// run turns the loop until the node fails.
func (l *loop) run() error {
	n := l.n
	n.sys.lockOSThread()
	if n.sys.watchesLoop() {
		l.watch.tid, l.watch.goid = n.sys.gettid(), goid()
		stop := make(chan struct{})
		defer close(stop)
		l.goes.Go(func() { l.watch.watch(stop, l.logger.Printf) })
	}
	events := make([]unix.EpollEvent, 256)
	l.next = time.Now().Add(tickEvery)
	if n.id == 1 {
		_ = n.rn.Campaign()
	}
	// A start past its replay, its checkpoint at its commit, applies
	// nothing until a write: the tables it loaded are checked now.
	n.checkTables()
	// idle is whether the last wait found no event.
	idle := false
	for {
		// Round up: a wait of less than a millisecond must not spin.
		timeout := 0
		wake := l.next
		if n.wal.deferred {
			if t := n.wal.deferUntil(); t.Before(wake) {
				wake = t
			}
		}
		if d := time.Until(wake); d > 0 && !n.syncReady() && !n.bigReady() && !n.bigWatchReady() {
			timeout = int((d + time.Millisecond - 1) / time.Millisecond)
		}
		// Idle, the loop goes on with a compaction's trim, an arena move or
		// a due history move, and looks for events again without waiting
		// while it has more (#998, #1036, #1040).
		if idle && timeout > 0 {
			trimming := n.st.trimming
			if n.st.idleTrim() {
				timeout = 0
			}
			if trimming && !n.st.trimming {
				// The trim's skip of the tables' check ended here.
				n.checkTables()
			}
		}
		l.watch.wait()
		k, err := n.sys.epollWait(l.epfd, events, timeout)
		idle = k == 0
		if err != nil && !errors.Is(err, unix.EINTR) {
			return err
		}
		if f := testTurn.Load(); f != nil {
			(*f)(l)
		}
		n.now = time.Now()
		n.st.newTurn()
		l.watch.begin(n.now)
		if n.stopErr != nil && n.selfRemoval.apply == nil && n.selfRemoval.drainBy.IsZero() {
			// A survivor may send removedNotice before the removing leader
			// gets its ReadState. That notice must not bypass its barrier
			// or discard the MemberRemove reply awaiting the output drain.
			return n.stopErr
		}
		// A leave also ends once the connection to the peer it hands the
		// leadership to is gone, without waiting for a dial again: as for
		// a process the simulator kills, whose network it cuts, and whose
		// restart waits for this Run (#937's ci).
		if !l.leaveBy.IsZero() && (n.lead != 0 && n.lead != n.id || n.now.After(l.leaveBy) || n.peersOut[l.leaveTo] == nil) {
			return errStopped
		}
		for i := range k {
			ev := events[i]
			switch ev.Fd {
			case evHandoff:
				if l.wakeStops() {
					return errStopped
				}
				t := time.Now()
				l.takeHandoffs()
				err := l.runPosts()
				l.turnIn.handoffs += time.Since(t)
				if err != nil {
					return err
				}
			case evFsync:
				t := time.Now()
				err := n.fsyncDone()
				l.turnIn.fsync += time.Since(t)
				if err != nil {
					return err
				}
			default:
				idx := int(ev.Fd)
				if ev.Events&(unix.EPOLLIN|unix.EPOLLRDHUP|unix.EPOLLHUP|unix.EPOLLERR) != 0 {
					hup := ev.Events&(unix.EPOLLRDHUP|unix.EPOLLHUP|unix.EPOLLERR) != 0
					if _, ok := n.socks[idx].(*client); ok {
						l.input(idx, hup)
					} else {
						// A peer's connection: few a turn, so timed.
						t := time.Now()
						l.input(idx, hup)
						l.turnIn.peers += time.Since(t)
					}
				}
				if ev.Events&unix.EPOLLOUT != 0 {
					if s := sockOf(n.socks[idx]); s != nil && !s.dead {
						n.markDirty(s)
					}
				}
			}
		}
		tickStart := time.Now()
		if now := tickStart; !now.Before(l.next) {
			l.next = now.Add(tickEvery)
			l.tick++
			n.rn.Tick()
			n.checkStall()
			n.retryReads(l.tick)
			n.dropFetched()
			n.expireProposals()
			n.expireMemberRequests()
			n.expireHeldConfChanges()
			n.expirePromotions()
			n.checkMoves()
			n.autoCompact()
			n.publish()
			n.expireTokens()
			n.notifyProgress()
			n.retryProgress()
			if err := n.rm.failed.Load(); err != nil {
				return *err
			}
			if err := n.maybeCkpt(); err != nil {
				return err
			}
			n.wal.markIdle(now)
			n.limitGo()
			l.clientTick()
			l.prevStall, l.tickStall = l.tickStall, n.stallStats(now)
			if n.leading() || planted.On("B10") {
				n.expireLeases()
			}
		}
		if n.holding {
			n.retryHeld()
		}
		if n.wal.deferred {
			n.wal.kick()
		}
		// The records this turn's reads built again go within the budget,
		// a move of the key arena down goes on a step (stepArena), and a
		// move of the history made due on an earlier turn runs (stepHist).
		n.st.keepWithin()
		n.stepMoves()
		tickEnd := time.Now()
		n.proposeBatch(n.now)
		n.askReads(l.tick)
		t1, ops := time.Now(), n.stats.opsByKind
		if err := n.ready(); err != nil {
			return err
		}
		if len(n.tokenWaits) > 0 {
			l.resumeTokenWaits()
		}
		// The changes stepped are appended now; the next held one may go.
		n.confHold.stepped = false
		if n.confHold.waiting() {
			if err := n.releaseConfChanges(); err != nil {
				return err
			}
		}
		if len(n.promoteWaits) > 0 {
			if err := n.releasePromotions(); err != nil {
				return err
			}
		}
		t2 := time.Now()
		if err := n.syncWatchers(); err != nil {
			return err
		}
		n.pumpBig()
		n.pumpBigWatches()
		n.turnCkpt = ckptTurn{}
		if err := n.ckptStep(false); err != nil {
			return err
		}
		if len(n.clientSnaps) > 0 {
			n.sendClientSnaps()
		}
		if err := n.st.bad; err != nil {
			// A value read back did not match its checksum: the reads
			// that met it were refused, and the node stops before it
			// answers anything more (#708).
			return err
		}
		t3 := time.Now()
		l.flush()
		if n.selfRemovalDrained() {
			return ErrRemoved
		}
		if len(n.waiting) > 0 {
			l.serveWaiting()
		}
		t4 := time.Now()
		if !n.rn.HasReady() {
			// Raft holds no message now that could point into a ring.
			n.sweepRings(n.now)
		}
		if t5 := time.Now(); t5.Sub(n.now) > slowTurn {
			l.logSlowTurn(n.now, t1, t2, t3, t4, t5, ops, tickEnd.Sub(tickStart))
		}
		clear(n.turnReqs[:])
		l.turnPosts, l.turnHandoffs = 0, 0
		n.turnReady, l.turnIn = readyTurn{}, inputTurn{}
		n.stats.turns++
		n.simTurn()
		if l.tick%50 == 0 && l.tick != l.logged {
			l.logged = l.tick
			l.logStats()
		}
	}
}

// limitGo takes Go's live heap into the store's budget, and sets Go's
// memory limit to what the budget leaves Go, when that moved by more than
// a 64th of the budget since it was last set.
// loadWithinBudget loads the newest checkpoint into the store within the
// node's budget, of which mapped is mapped at startup: Go's limit comes
// down as the store's tables grow outside its heap. Under the whole
// GOMEMLIMIT, Go's heap grew on top of them, and past-ram's member,
// restarted on 1.4M keys, went 200 MiB past its budget.
func (n *node) loadWithinBudget(budget, mapped int64) (int64, error) {
	n.st.setBudget(budget, mapped)
	n.st.grew = n.limitGo
	defer func() { n.st.grew = nil }()
	n.limitGo()
	return n.loadNewest()
}

func (n *node) limitGo() {
	st := n.st
	if st.budget == 0 {
		return
	}
	st.goLive = n.sys.goLiveHeap()
	limit := st.goLimit()
	if d := limit - n.goLimit; d > -st.budget/64 && d < st.budget/64 {
		return
	}
	n.goLimit = limit
	n.goLimits++
	n.sys.setMemoryLimit(limit)
}

func (l *loop) flush() {
	n := l.n
	resumed := l.resumed[:0]
	for _, s := range n.dirty {
		s.dirty = false
		if s.dead {
			continue
		}
		ok, err := s.flush()
		if err != nil {
			l.closeSock(s.idx)
			continue
		}
		if p, isPeer := n.socks[s.idx].(*peerOut); isPeer {
			p.flushed(n.now)
		}
		noIn := false
		if c, isClient := n.socks[s.idx].(*client); isClient {
			n.giveRoom(c, false)
			if c.paused && c.waiting() <= n.connOut/2 {
				c.paused = false
				resumed = append(resumed, c)
			}
			noIn = c.paused || c.starved || c.tokenWait != 0 || c.roomNeed != 0
		}
		if ok == !s.wantOut && noIn == s.noIn {
			continue
		}
		s.wantOut, s.noIn = !ok, noIn
		_ = n.sys.epollCtl(l.epfd, unix.EPOLL_CTL_MOD, s.fd, sockEvents(!noIn, s.wantOut), int32(s.idx))
	}
	n.dirty = n.dirty[:0]
	// A client resumed takes the requests it sent while paused, which
	// are flushed in the next turn.
	for _, c := range resumed {
		if !c.dead {
			if err := c.frames(n); err != nil {
				l.closeClient(c.idx, err)
			}
		}
	}
	clear(resumed)
	l.resumed = resumed[:0]
	n.serveRoomWait()
}

// resumeTokenWaits lets the clients whose call's token waited read on,
// once its entry applied or it waited requestTimeout (tokenwait.go).
func (l *loop) resumeTokenWaits() {
	n := l.n
	waits := n.tokenWaits
	n.tokenWaits = nil
	for _, c := range waits {
		switch {
		case c.dead:
		case !n.tokenReady(c, n.now):
			n.tokenWaits = append(n.tokenWaits, c)
		default:
			c.tokenWait = 0
			n.markDirty(&c.sock)
			// Another call's token may stop it again, which puts it
			// back in n.tokenWaits.
			if err := c.frames(n); err != nil {
				l.closeClient(c.idx, err)
			}
		}
	}
}

// sockEvents are the events a socket waits for: input unless paused, its
// close, and room to write when it has bytes waiting.
func sockEvents(in, out bool) uint32 {
	ev := uint32(unix.EPOLLRDHUP)
	if in {
		ev |= unix.EPOLLIN
	}
	if out {
		ev |= unix.EPOLLOUT
	}
	return ev
}

// clientTick gives back the buffers of clients idle since the last tick,
// lets the clients that wait for buffers read again while the client
// buffers have room, and gives each active client its shares.
func (l *loop) clientTick() {
	n := l.n
	for _, x := range n.socks {
		c, ok := x.(*client)
		if !ok || c.dead {
			continue
		}
		if c.busy+1 < l.tick && c.idle() && (c.in != nil || cap(c.out) > 0 || c.slots != nil) {
			c.giveBufs()
		}
	}
	l.serveWaiting()
	out := n.sizes.connOut(n.sending())
	if out != n.connOut && (len(n.roomWait) > 0 || len(n.heldReplies) > 0) {
		// Growth may let a reply fit; shrinkage may require pieces.
		n.roomFreed = true
	}
	n.connOut, n.connIn = out, n.sizes.connIn(n.active)
}

// sending is how many clients share what waits to be sent (connOut):
// those that hold buffers, and those idle but for a large reply under
// way, which writes up to a share into its socket whenever its windows
// open. Counted out once idle, readers stalled behind shut windows gave
// the others their shares, past the client pool once they read on
// (#919's review).
func (n *node) sending() int { return n.active + n.idleLarges }

// reshare shrinks the share of what waits to be sent at once when more
// clients share it than it was made for, so that clients that start to
// read or write within a tick do not each write the share of fewer: three
// idle ones that sent ranges in one turn each wrote a lone client's share,
// past the client pool (#919's re-check). It grows back at the next tick
// (clientTick). As there, a smaller share may have a waiting reply go in
// pieces, so the replies that wait for room are served again.
func (n *node) reshare() {
	if n.sizes.clientPool == 0 {
		return // a node of a test that sets its shares itself
	}
	if out := n.sizes.connOut(n.sending()); out < n.connOut {
		n.connOut = out
		n.roomFreed = n.roomFreed || len(n.roomWait) > 0 || len(n.heldReplies) > 0
	}
}

// serveWaiting gives the clients whose request's part waits for room in
// the client buffers that room, and then those that wait for the buffers
// theirs, each in the order they came, while the buffers have room; it
// runs every turn while any waits. A client that waits for buffers takes
// none while a part waits: what it needs, the waiting parts' clients
// hold. Then a client that holds buffers, has nothing under way and has
// not read since the last tick gives them back, and waits in turn when it
// reads again: a fixed set of busy clients is served a tick each, round
// by round, and none waits for good. A part that waited requestTimeout
// is refused in its place in line (partwait.go).
func (l *loop) serveWaiting() {
	n := l.n
	l.endTurn()
	if len(n.waiting) == 0 {
		return
	}
	for _, x := range n.socks {
		if c, ok := x.(*client); ok && !c.dead && c.in != nil && c.busy < l.tick && c.idle() {
			c.giveBufs()
		}
	}
	// A client served reads on and may wait again: it goes back in line
	// behind those that wait still (pass), and its place before is let
	// go. A client the turn's end served may be in line twice: its last
	// place holds. The turn's client goes first: its turn has room.
	waits := n.waiting
	n.waiting = nil
	n.waitPass++
	pass := n.waitPass
	turn := -1
	for i := len(waits) - 1; i >= 0; i-- {
		c := waits[i]
		if c.seenPass == pass {
			waits[i] = nil
			continue
		}
		c.seenPass = pass
		if c == n.inTurn {
			turn = i
		}
	}
	if turn > 0 {
		t := waits[turn]
		copy(waits[1:turn+1], waits[:turn])
		waits[0] = t
	}
	blocked := false
	for _, c := range waits {
		if c == nil || c.dead || c.roomNeed == 0 {
			continue
		}
		if !blocked {
			n.takeTurn(c)
		}
		if blocked || !n.roomFor(c, c.roomNeed) {
			blocked = true
			if n.now.Sub(c.roomAt) < requestTimeout {
				continue
			}
		}
		l.serveRoom(c)
	}
	kept := l.waitScratch[:0]
	for _, c := range waits {
		switch {
		case c == nil || c.dead || c.linePass == pass:
		case c.roomNeed != 0:
			kept = append(kept, c)
		case !c.starved:
		case blocked || n.cpool+c.bufNeed() > n.sizes.clientInBufs():
			blocked = true
			kept = append(kept, c)
		default:
			c.takeBufs()
			c.starved, c.busy = false, l.tick
			n.markDirty(&c.sock)
		}
	}
	clear(waits)
	kept = append(kept, n.waiting...)
	n.waiting = waits[:0]
	n.waiting = append(n.waiting, kept...)
	clear(kept)
	l.waitScratch = kept[:0]
}

// counters are the loop's own, for its log: per 5 s, how many turns,
// socket reads and writes, WAL writes and fsyncs, replies and Raft work.
type counters struct {
	turns, reads, writes, replies, proposals, readIndex, peerMsgs uint64
	ckpts, snapsSent, snapsInstalled                              uint64
	// clientsRefused counts the client connections refused past
	// sizes.maxClients.
	clientsRefused uint64
	// clientsWaited counts the times a client waited for the client
	// buffers to read, and partsWaited the times a request's part waited
	// for room in them (partwait.go).
	clientsWaited, partsWaited uint64
	// fetches counts the reads of values off the loop, and fetched the
	// values they read (fetch.go).
	fetches, fetched int
	// fetchMost is the most bytes one fetch read.
	fetchMost int64
	// bigRanges counts the range replies sent in pieces (bigrange.go).
	bigRanges uint64
	// roomWaits counts the messages that found the reserve spent
	// (reserve.go).
	roomWaits uint64
	// heldReplies counts the replies of applied writes that waited for
	// the reserve, unbuilt (reserve.go).
	heldReplies uint64
	// bigWatches counts the watch responses sent in pieces (bigwatch.go).
	bigWatches uint64
	// hdrHits counts the header blocks a client's cache answered
	// (client.hdrCache).
	hdrHits uint64

	// What the batches carried, and how the peers named or carried them.
	opsByKind, bytesByKind [kinds]int
	named, held            int
	carried, carriedBytes  [32]int
	// propsDropped counts the proposals of followers this leader dropped
	// for want of room in its log, refusalsSent the batches it told them
	// of, and refusalsGot those a leader told this follower of
	// (refusal.go).
	propsDropped, refusalsSent, refusalsGot int
	// shareRefusals and lagRefusals count the writes this node refused as
	// too many requests for its writes in flight past its allowance, and
	// for its applies lagging its commit (inflight.go).
	shareRefusals, lagRefusals int
	// appendsDropped counts the appends this follower dropped for want of
	// room in its log, and appendsTrimmed those it kept only the first
	// entries of (refusal.go).
	appendsDropped, appendsTrimmed int
	// ringNudges counts the empty entries this node proposed so that a
	// checkpoint could free its ring (nudgeRing).
	ringNudges int
}

// slowTurn is a turn long enough to log, so that a stall shows where
// its time went.
const slowTurn = 200 * time.Millisecond

// logSlowTurn logs a slow turn's phases and the ops it applied, by kind;
// ops are the counts before the turn's Ready.
func (l *loop) logSlowTurn(start, input, ready, sync, flush, end time.Time, ops [kinds]int, tick time.Duration) {
	var applied [kinds]int
	for k := range applied {
		applied[k] = l.n.stats.opsByKind[k] - ops[k]
	}
	c, r := l.n.turnCkpt, l.n.turnReady
	l.logger.Printf("slow turn %v: input and proposals %v (of it the tick %v, %s), ready and apply %v (%s), watch catch-up and the checkpoint's step %v (of it the step: key scan %v, of that the cut and placing %v of %d values; encoding %v), flush %v, sweep %v; requests by kind %v, posts %d, connections taken %d; applied by kind %v; keys %d, watchers %d, catching up %d, held flows %d; %s",
		end.Sub(start), input.Sub(start), tick, l.turnIn, ready.Sub(input), r, sync.Sub(ready), c.scan, c.place, c.rels, c.encode, flush.Sub(sync), end.Sub(flush),
		l.n.turnReqs, l.turnPosts, l.turnHandoffs, applied,
		l.n.st.nkeys, len(l.n.w.ws), len(l.n.w.unsynced), l.heldFlows(), l.n.stallStats(end).since(l.stallBase(start)))
}

// stallBase is what a slow turn that began at start logs the stall
// counters' change from: the last read before it began. The tick runs
// after the turn's input, so a read at this turn's own tick would leave
// out a stall in the input before it, as on the leader of bench
// 43824369567, whose turn of 976 ms logged only its last 20 ms.
func (l *loop) stallBase(start time.Time) stallStats {
	if l.tickStall.at.Before(start) {
		return l.tickStall
	}
	return l.prevStall
}

// heldFlows counts the messages the clients hold for want of window.
func (l *loop) heldFlows() int {
	k := 0
	for _, x := range l.n.socks {
		if c, ok := x.(*client); ok {
			k += len(c.flow.held)
		}
	}
	return k
}

func (l *loop) logStats() {
	d, now := l.n.stats, time.Now()
	ws := l.n.wal.stats
	p := l.last
	secs := now.Sub(l.lastAt).Seconds()
	r := float64(d.replies - p.replies)
	if r == 0 {
		r = 1
	}
	pw := l.lastWAL
	// A write of the log is an fsync only where its segment is O_DSYNC:
	// with --unsafe-no-fsync it is a flush (wal.fsyncs, #1108).
	syncs := "fsyncs"
	if !l.n.wal.fsyncs {
		syncs = "flushes"
	}
	l.logger.Printf("stats %.1fs: replies/s %.0f turns/s %.0f | per reply: turns %.3f reads %.3f writes %.3f walWrites %.3f %s %.4f proposals %.3f readIndex %.3f peerMsgs %.3f walBytes %.1f | keys %d rev %d slab %d MB",
		secs, r/secs, float64(d.turns-p.turns)/secs, float64(d.turns-p.turns)/r, float64(d.reads-p.reads)/r, float64(d.writes-p.writes)/r,
		float64(ws.writes-pw.writes)/r, syncs, float64(ws.syncs-pw.syncs)/r, float64(d.proposals-p.proposals)/r, float64(d.readIndex-p.readIndex)/r, float64(d.peerMsgs-p.peerMsgs)/r, float64(ws.bytes-pw.bytes)/r,
		l.n.st.nkeys, l.n.st.rev, l.n.st.slab.resident()>>20)
	l.lastWAL = ws
	st := l.n.st
	l.logger.Printf("budget: slab used %d MB of %d MB mapped, limit %s, evictions %d loads %d (not kept %d), shrinks %d; stage waits %d; values read off the loop %d in %d fetches",
		st.slab.used>>20, st.slab.resident()>>20, st.limitText(), st.evictions, st.loads, st.unkept, st.shrinks, l.n.wal.stats.waits, l.n.stats.fetched, l.n.stats.fetches)
	m := l.n.memStats()
	l.logger.Printf("memory MB: rss %d, go %d (live heap %d, goal %d); tables: keys %d hash %d history %d key arena %d slab %d (used %d) tree %d changes %d; sockets out %d in %d, held %d, held for clients' windows %d; clients %d (refused %d in all), requests sent in part %d",
		m.rss>>20, m.goTotal>>20, m.goLive>>20, m.goGoal>>20, m.keys>>20, m.hash>>20, m.hist>>20, m.arena>>20, m.slabTop>>20, m.slabUsed>>20, m.tree>>20, m.ch>>20,
		m.sockOut>>20, m.sockIn>>20, m.held>>20, m.clientHeld>>20, l.n.clients, l.n.stats.clientsRefused, m.clientPartial>>20)
	n := l.n
	l.logger.Printf("rings: spans %d/%d/%d, on the heap %d/%d/%d; storage let go %d, read back %d (unapplied %d, in the start's replay %d), read off the loop %d",
		n.ring.stats.spans, n.rx.stats.spans, n.side.stats.spans, n.ring.stats.heap, n.rx.stats.heap, n.side.stats.heap,
		n.storage.stats.letGo, n.storage.stats.reads, n.storage.stats.unappliedReads, n.storage.stats.replayReads, n.storage.stats.fetched)
	l.logger.Printf("rings: sweeps %d; oldest held: %s / %s / %s", n.ring.stats.sweeps, n.ring.held(), n.rx.held(), n.side.held())
	if line := n.tablesLine(); line != 0 && n.stats.shareRefusals+n.stats.lagRefusals > 0 {
		// The tables' line and the writes in flight held to it (#1034,
		// #1039): the writes refused as too many requests so far, once
		// there are any. Logged every period, the line moved the
		// simulator's trace pin, which takes the nodes' logs, with no
		// write held back (#1039's ci).
		l.logger.Printf("tables: %d MB of a line of %d MB; in flight %d KB of %d KB allowed, backlog %d pushes; refused as too many requests: in flight %d, apply lag %d",
			n.st.tableBytes()>>20, line>>20, n.heldInFlight()>>10, n.inFlightAllowance()>>10, n.backlogPushes(), n.stats.shareRefusals, n.stats.lagRefusals)
	}
	if w := n.wal; w != nil && w.ring != nil {
		// What the log's ring takes and refuses (#814): a follower that
		// drops its leader's appends for want of room, with pledges that
		// never came back, leaves its room at nothing on an empty disk.
		l.logger.Printf("ring room: %d bytes, %d segments free, wanted %d; pledged: writes %d, batch %d, appends %d; appends' room %d; appends dropped %d, trimmed %d; proposals dropped %d, refusals sent %d, got %d; nudges %d",
			w.ringRoom(), w.ringFree(), w.wanted, n.ringPledged, n.batchPledge, n.appendPledged, w.ringRoom()-n.appendPledged-w.waitingBytes()-appendMargin,
			n.stats.appendsDropped, n.stats.appendsTrimmed, n.stats.propsDropped, n.stats.refusalsSent, n.stats.refusalsGot, n.stats.ringNudges)
	}
	l.last, l.lastAt = d, now
	l.logger.Printf("ops by kind %v bytes %v named %d carried %v bytes %v held %d", d.opsByKind, d.bytesByKind, d.named, d.carried, d.carriedBytes, d.held)
	c := l.n.cpuStats()
	pc := l.lastCPU
	l.lastCPU = c
	ms := func(ns int64) int64 { return ns / 1e6 }
	l.logger.Printf("cpu ms: process %d, loop %d, others %d; log writes %d ms for %d syncs; kernel dirty %d MB, writeback %d MB",
		ms(c.process-pc.process), ms(c.loop-pc.loop), ms(c.process-pc.process-(c.loop-pc.loop)),
		ms(c.walWrite-pc.walWrite), ws.syncs-pw.syncs, c.dirty>>20, c.writeback>>20)
	if r := n.ckpt; r != nil {
		l.logger.Printf("checkpoint at index %d running %v: phase %d, key ids %d of %d, %d MB encoded; values %d MB taken in, %d MB left in the log; loop encoding %d ms; writer read %d MB in %d ms, wrote %d MB in %d ms",
			r.meta.index, time.Since(r.started).Round(time.Second), r.phase, r.next, r.end, r.at>>20, r.taken>>20, r.leftInLog>>20,
			ms(c.ckptEncode-pc.ckptEncode), r.w.readBytes.Load()>>20, ms(c.ckptRead-pc.ckptRead), r.w.writeBytes.Load()>>20, ms(c.ckptWrite-pc.ckptWrite))
	}
}

// releaseAtReturn gives back what the node mapped as run returns
// (release), unless hooked, the simulator's hooks watching it
// (sysEnv.hooked). The simulator reads a process's store
// (TurnState.State) in its end's checks until it handles the process's
// exit, which comes after run returns; under the simio build's real mmap,
// a release here would unmap the store under such a read. Its builds keep
// the mappings, as before #1124, until a hook before the release lets the
// simulator let go of the process first (#1130).
func (n *node) releaseAtReturn(hooked bool) {
	if hooked {
		return
	}
	n.release()
}

// release gives back what the node mapped: its store and its rings. The
// log's stage goes with the log (wal.shut). Each is let go once, and one
// a failed start never made is skipped.
func (n *node) release() {
	if n.st != nil {
		_ = n.st.close()
	}
	n.ring.close()
	n.rx.close()
	n.side.close()
}
