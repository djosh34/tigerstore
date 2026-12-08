package wl

import (
	"cmp"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/djosh34/tigerstore/internal/authtoken"
	"github.com/djosh34/tigerstore/internal/metrics"
)

// Config is what a node runs with: its identity and its cluster's, as
// cmd/tigerstore keeps them in the data dir, and the listeners, TLS and
// memory it takes from etcd's command line.
type Config struct {
	Name          string
	ID, ClusterID uint64
	// Members are the cluster's members as the node starts: a new cluster
	// starts its log with them, and a node that joins a running cluster
	// (Join) dials them until it learns the list from the leader.
	Members []Member
	Join    bool
	// ClientURLs are the client URLs the node publishes.
	ClientURLs []string
	DataDir    string
	// The listeners of the client and peer URLs: ClientListeners and
	// PeerListeners serve TLS, with ClientTLS and PeerServerTLS;
	// PlainClientListeners, of http and unix client URLs, serve clients
	// without TLS, as etcd does: HTTP/2 with prior knowledge (h2c) and
	// HTTP/1.1 (plain.go).
	ClientListeners, PeerListeners []net.Listener
	PlainClientListeners           []net.Listener
	ClientTLS                      *tls.Config
	// ClientCertAuth is etcd's --client-cert-auth: a client's verified
	// certificate names its user, as etcd's AuthInfoFromTLS, only with it
	// set. ClientTLS may ask for and verify a certificate without it, as
	// etcd's does with --trusted-ca-file alone (#1088).
	ClientCertAuth bool
	// UnsafeNoFsync is etcd's --unsafe-no-fsync, unsafe, for tests: the
	// log's segments are opened without O_DSYNC and no explicit sync is
	// made, so a power loss can lose what the node acknowledged. etcd
	// skips its WAL's fdatasync and bbolt's syncs with it
	// (server/v3@v3.7.2 storage/wal/wal.go:876, storage/backend/backend.go:207),
	// and Kubernetes' own test server sets it (#1108). Only the system
	// (sysEnv) reads it: openDirect and sync.
	UnsafeNoFsync bool
	// PeerServerTLS checks the peers that connect; PeerClientTLS is how
	// this node connects to them.
	PeerServerTLS, PeerClientTLS *tls.Config
	// MemoryBudget is the memory the node may use, 0 for no limit; a
	// budget below the least that keeps Members, and a learner on a node
	// that bootstraps the cluster, is refused (leastBudget,
	// startFollowers).
	MemoryBudget int64
	// MemoryMlock is set when the node's pages are locked in memory
	// (--memory-mlock, which the command applies): the kernel counts every
	// reservation against the limit on locked memory, so the store's slab
	// keeps its fixed size whatever the budget (slabSize, #1118).
	MemoryMlock bool
	Logger      *log.Logger
	// TraceLargePuts logs the local receive/propose/commit/apply/reply
	// timeline of Put and Txn messages >=1 MiB. Off by default; intended
	// for difftest diagnostics, including requests refused before apply.
	TraceLargePuts bool
	// Sys, in a binary built for the simulator, stands in for the system
	// calls it cannot run; nil otherwise (sys.go).
	Sys Sys
	// Hooks, in a binary built for the simulator, let it watch and hold
	// the node; nil otherwise (sys.go).
	Hooks Hooks
	// CORS and HostWhitelist are etcd's --cors and --host-whitelist; Pprof
	// serves /debug/pprof/, as --enable-pprof. NoGRPCGateway is
	// --enable-grpc-gateway=false: /v3/ is not served (#1097).
	CORS, HostWhitelist map[string]struct{}
	Pprof               bool
	NoGRPCGateway       bool
	// Metrics is the node's set of etcd's metrics, a new one if nil;
	// ExtensiveMetrics is --metrics extensive.
	Metrics          *metrics.Set
	ExtensiveMetrics bool
	// MetricsListeners serve /metrics, /health, /livez and /readyz, as
	// etcd's --listen-metrics-urls do.
	MetricsListeners []net.Listener
	// QuotaBackendBytes is etcd's --quota-backend-bytes: 0 for etcd's
	// default, below 0 for none.
	QuotaBackendBytes int64
	// DiskBudget is --disk-budget-bytes, the most the node's data
	// directory takes: its log's ring takes half of it, and the
	// checkpoints the rest; a budget whose half holds fewer than
	// ringMinSegs segments is refused. 0 for none: the ring is then the
	// quota's size, at least ringMinSegs segments.
	// LogRing, if above 0, is the ring's size in bytes in place of either:
	// tests and the simulator set it small (logring.go); below 0, the log
	// has no ring.
	DiskBudget int64
	LogRing    int64
	// LogArchive, for tests only (--unsafe-log-archive-dir), is a
	// directory into which the log's ring copies each segment it lets go
	// of, before its space is reused, so that a test reads the whole log
	// back, as chaos does (#948); "" for none. It needs a ring.
	LogArchive string
	// JWT signs and checks auth tokens (--auth-token jwt,...); nil for
	// etcd's simple tokens. TokenTTL is --auth-token-ttl, BcryptCost
	// --bcrypt-cost; 0 for etcd's defaults.
	JWT *authtoken.JWT
	// MaxStreams is etcd's --max-concurrent-streams: the streams a client
	// connection may have open at once; 0, or above defaultMaxStreams, for
	// defaultMaxStreams.
	MaxStreams uint32
	// MaxRequestBytes is etcd's --max-request-bytes, at most
	// wl.MaxRequestBytes, 1.5 MiB; 0 for etcd's default, which is that.
	// MaxTxnOps is --max-txn-ops, at most MaxTxnOpsCeiling, 1024; 0 for
	// etcd's default, 128.
	MaxRequestBytes int
	MaxTxnOps       int
	// RequestLimitsSet takes MaxRequestBytes and MaxTxnOps as they are, 0
	// included, as etcd takes its flags: cmd/tigerstore sets it. Unset, 0
	// is etcd's default.
	RequestLimitsSet bool
	// ProgressNotify is etcd's --experimental-watch-progress-notify-interval.
	ProgressNotify time.Duration
	TokenTTL       time.Duration
	BcryptCost     int
	// AutoCompactPeriod and AutoCompactRevisions are etcd's
	// --auto-compaction-mode periodic and revision with their retention;
	// both 0 for none.
	AutoCompactPeriod    time.Duration
	AutoCompactRevisions int64
	// CheckpointLog is the log written after the newest checkpoint before
	// the next is taken, 0 for ckptMin, and CatchupEntries the applied
	// entries Raft's storage keeps for followers that lag, as etcd's
	// --experimental-snapshot-catchup-entries, 0 for storageWindow. The
	// simulator, whose disks are small, sets both lower, so that the log
	// behind a checkpoint is cut.
	CheckpointLog  int64
	CatchupEntries uint64
	// CheckpointChunkKeys is the most keys a checkpoint writes in one
	// write, 0 for ckptChunkKeys. The simulator sets it lower, so that a
	// checkpoint of its few keys is several writes, which a crash may
	// keep only some of.
	CheckpointChunkKeys int
	// HeldEntries is the most of its entries' data Raft's storage holds,
	// 0 for what the budget leaves it (sizes.held). The simulator sets it
	// low in a run, so that a follower that lags is sent entries read back
	// from the log (#704).
	HeldEntries int64
	// TablesLine is how much the store's tables may take before the node
	// raises its NOSPACE alarm (#1034), 0 for a quarter of MemoryBudget.
	// The simulator sets it lower: its tables are a few hundredths of a
	// real node's, and refused at their own room before the quarter.
	TablesLine int64
	// tablesShare, if set, is a test's share of writes in flight in place
	// of tablesMargin's (node.tablesShare): a smaller one, for floods of
	// fewer clients under -race.
	tablesShare int64
	// oldPeerWire makes the node act on the wire as a release before the
	// refusal frame (refusal.go), for a test's mixed cluster.
	oldPeerWire bool
	// holdCkpt, while set, keeps the node's running checkpoint from going
	// on, as ckptHold does for every node: a test's one node whose log
	// fills.
	holdCkpt *atomic.Bool
	// slabCap, if set, caps the store's slab limit, for the test that
	// measures the least slab a node makes progress with (slabMin).
	slabCap int64
}

// Member is one member of the cluster.
type Member struct {
	ID         uint64
	Name       string
	PeerURLs   []string
	ClientURLs []string
}

var errConfig = errors.New("a node's configuration")

// ErrMemberID is a member ID wl cannot use: 0, or one of 2^32 or more.
// wl's member IDs have 32 bits: those it makes (newMemberID), and the
// proposer a batch names (batch.go). A larger one, such as the 64-bit IDs
// etcd makes, it would take, but never answer that member's writes, and
// one with bit 62 or 63 set the peers would misread in their hello
// (snapMark, beatMark) (#841).
var ErrMemberID = errors.New("a member ID must be from 1 to 2^32-1: tigerstore's member IDs have 32 bits, so etcd's 64-bit ones cannot be used")

// CheckMemberID returns ErrMemberID, naming id, for an ID wl cannot use.
func CheckMemberID(id uint64) error {
	if id == 0 || id > math.MaxUint32 {
		return fmt.Errorf("%w: member %d (%#x)", ErrMemberID, id, id)
	}
	return nil
}

func (c *Config) check() error {
	least := ringMinSegs * segSize
	switch {
	case c.LogRing > 0 && c.LogRing < least:
		return fmt.Errorf("%w: a log ring of %d bytes holds fewer than %d segments of %d bytes", errConfig, c.LogRing, ringMinSegs, segSize)
	case c.LogArchive != "" && logRing(c) == 0:
		return fmt.Errorf("%w: a log archive needs a log ring", errConfig)
	case c.LogRing == 0 && c.DiskBudget > 0 && c.DiskBudget/2 < least:
		return fmt.Errorf("%w: a disk budget of %d bytes is too small: the log's ring takes half of it, and needs at least %d bytes", errConfig, c.DiskBudget, least)
	case c.MemoryBudget > 0 && c.MemoryBudget < leastBudget(startFollowers(len(c.Members), c.Join)):
		learner := ""
		if !c.Join {
			learner = " and a learner the cluster may add"
		}
		return fmt.Errorf("%w: a memory budget of %d bytes is too small for %d members%s: it needs at least %d bytes (#760)",
			errConfig, c.MemoryBudget, len(c.Members), learner, leastBudget(startFollowers(len(c.Members), c.Join)))
	case CheckMemberID(c.ID) != nil:
		return fmt.Errorf("%w: %w", errConfig, CheckMemberID(c.ID))
	case c.PeerServerTLS == nil || c.PeerClientTLS == nil:
		return fmt.Errorf("%w: the peer URLs must be https", errConfig)
	case c.ClientTLS == nil && len(c.ClientListeners) > 0:
		return fmt.Errorf("%w: https client URLs need the client TLS", errConfig)
	case len(c.ClientListeners)+len(c.PlainClientListeners) == 0 || len(c.PeerListeners) == 0:
		return fmt.Errorf("%w: no client or peer listener", errConfig)
	case c.Logger == nil:
		return fmt.Errorf("%w: no logger", errConfig)
	case c.MaxRequestBytes < 0 || c.MaxRequestBytes > MaxRequestBytes:
		return fmt.Errorf("%w: a request limit of %d bytes: wl takes up to %d", errConfig, c.MaxRequestBytes, MaxRequestBytes)
	case c.MaxTxnOps < 0 || c.MaxTxnOps > MaxTxnOpsCeiling:
		return fmt.Errorf("%w: a Txn limit of %d operations: wl takes up to %d", errConfig, c.MaxTxnOps, MaxTxnOpsCeiling)
	}
	if r := logRing(c); r > 0 {
		if err := ringTakes(ringSegs(r)*segSize, c.requestBytes()); err != nil {
			return err
		}
	}
	for _, m := range c.Members {
		if err := CheckMemberID(m.ID); err != nil {
			return fmt.Errorf("%w: %w", errConfig, err)
		}
	}
	for _, m := range c.Members {
		if m.ID == c.ID {
			return nil
		}
	}
	return fmt.Errorf("%w: member %d is not among the members", errConfig, c.ID)
}

// member is m as the node keeps it.
func (m Member) member() (member, error) {
	if err := CheckMemberID(m.ID); err != nil {
		return member{}, fmt.Errorf("%w: %w", errConfig, err)
	}
	if len(m.PeerURLs) == 0 {
		return member{}, fmt.Errorf("%w: member %d has no peer URL", errConfig, m.ID)
	}
	for _, raw := range m.PeerURLs {
		if _, err := url.Parse(raw); err != nil {
			return member{}, fmt.Errorf("%w: member %d's peer URL: %w", errConfig, m.ID, err)
		}
	}
	return member{id: m.ID, name: m.Name, peerURLs: m.PeerURLs, clientURLs: m.ClientURLs}, nil
}

// requestBytes is the request limit the configuration gives, as the node
// takes it (node.requestBytes): MaxRequestBytes, 0 included when
// RequestLimitsSet, else etcd's default for 0.
func (c *Config) requestBytes() int {
	if c.RequestLimitsSet {
		return c.MaxRequestBytes
	}
	return cmp.Or(c.MaxRequestBytes, maxRequestBytes)
}
