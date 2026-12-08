package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/djosh34/tigerstore/chaos/env"
	"github.com/djosh34/tigerstore/chaos/proxy"
	"github.com/djosh34/tigerstore/history"
	"github.com/djosh34/tigerstore/internal/wl"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// The faults that need the environment of -env: each node on a disk of
// its own, in a cgroup of its own, and netem on the links.
const (
	netemLoss      = "netem-loss"
	netemReorder   = "netem-reorder"
	netemCorrupt   = "netem-corrupt"
	cpuGray        = "cpu-gray"
	diskSlow       = "disk-slow"
	diskStall      = "disk-stall"
	fsyncFail      = "fsync-fail"
	diskFull       = "disk-full"
	recoveryCrash  = "crash-in-recovery"
	installCrash   = "crash-in-install"
	slowWatcher    = "barely-alive-client"
	severalAtOnce  = "several-at-once"
	replace        = "replace-member"
	electionMillis = 1000
)

var envFaults = []string{
	netemLoss, netemReorder, netemCorrupt, cpuGray, diskSlow, diskStall, fsyncFail, diskFull,
	recoveryCrash, installCrash, slowWatcher, severalAtOnce, replace,
}

// grayFaults leave two nodes healthy, so writes through them must keep
// committing within livenessBound.
var grayFaults = []string{netemLoss, netemReorder, netemCorrupt, cpuGray, diskSlow, diskStall, fsyncFail, diskFull, recoveryCrash, slowWatcher}

// requestTimeout is etcd's request timeout: 5 s and two election
// timeouts.
const requestTimeout = 5*time.Second + 2*electionMillis*time.Millisecond

// livenessBound is how long a write through a healthy node may take while
// one node is gray, retries included: two request timeouts. A proposal
// that a follower forwarded to a leader that then went away is lost and
// times out after one, as in etcd (#230); its retry goes through.
const livenessBound = 2 * requestTimeout

// memberRetry is how long a member change is tried again: after a cold
// restart, --strict-reconfig-check refuses it until the node has been
// connected to its peers for 5 s.
const memberRetry = 20 * time.Second

// nodeArgs are the arguments every node gets under -env: a log ring of
// the fewest segments a ring holds, eight of 256 KiB, 2 MiB. A run writes
// about 5 MiB of log on each node, so the ring wraps, and a node
// checkpoints every quarter of it, whose cut gives segments back: the
// archive keeps them, and the checkers read each log from its first
// segment (merged, committed.ReadArchived, #948). A ring takes a request
// limit it holds two requests of, with a segment and a follower's margin
// (wl.RingRequestLimit, #949): some 890 KiB for this ring, below etcd's
// default limit of 1.5 MiB, on which a node refuses to start. So the
// nodes take requests of envRequestLimit, far past -env's largest.
var nodeArgs = []string{
	"--unsafe-segment-bytes", strconv.Itoa(envSegment), "--unsafe-log-ring-bytes", strconv.Itoa(envRing),
	"--max-request-bytes", strconv.Itoa(envRequestLimit),
}

// envRing is the log ring of -env's nodes, and envRequestLimit their
// --max-request-bytes.
const (
	envRing         = 8 * envSegment
	envRequestLimit = 512 << 10
)

// envSegment is the size of a segment of -env's nodes' logs, which this
// process reads its logs with too (wl.SetSegmentSize).
const envSegment = 256 << 10

// environment is what -env adds to a run.
type environment struct {
	disks   [3]*env.Disk
	groups  [3]*env.Cgroup
	netem   *env.Netem
	latency map[string]time.Duration
	tag     string
	// dir is the run's directory, which holds the nodes' log archives
	// (logArchive), and erased how many of them erase set aside.
	dir    string
	erased int
}

// logArchive is the directory node i's log copies each segment its ring
// lets go of into (--unsafe-log-archive-dir), in the run's directory, off
// the node's disk, so that the checkers read its log from its first
// entry (#948).
func logArchive(dir string, i int) string {
	return filepath.Join(dir, "log-archive", fmt.Sprintf("node%d", i+1))
}

// erase erases d, and sets its node's log archive aside, as
// log-archive/node<i>-erased-<n>: the member that starts on it next writes
// its segments under the same names, and the archive would mix its log
// with the erased one's. The checkers do not read the erased log: a quorum
// appended each committed entry, so another node holds it.
func (e *environment) erase(d *env.Disk) error {
	if i := slices.Index(e.disks[:], d); i >= 0 {
		arch := logArchive(e.dir, i)
		e.erased++
		if err := os.Rename(arch, fmt.Sprintf("%s-erased-%d", arch, e.erased)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return d.Erase()
}

// newEnvironment makes a disk and a cgroup for each node, the disks
// under dir.
func newEnvironment(dir string, seed uint64, size int64) (*environment, error) {
	e := &environment{tag: fmt.Sprintf("chaos-%d-%d", seed, os.Getpid()), dir: dir}
	for i := range 3 {
		d, err := env.NewDisk(filepath.Join(dir, "disks"), fmt.Sprintf("%s-n%d", e.tag, i+1), size)
		if err != nil {
			return nil, errors.Join(err, e.close())
		}
		e.disks[i] = d
		g, err := env.NewCgroup(fmt.Sprintf("%s-n%d", e.tag, i+1))
		if err != nil {
			return nil, errors.Join(err, e.close())
		}
		e.groups[i] = g
	}
	return e, nil
}

func (e *environment) data() [3]string {
	var out [3]string
	for i, d := range e.disks {
		out[i] = d.Data
	}
	return out
}

// network puts every link behind netem: peer links with a seeded delay
// of 1 to 10 ms each way, client links with none.
func (e *environment) network(c *cluster, seed uint64) error {
	rng := rand.New(rand.NewPCG(seed, 10))
	base := map[int]time.Duration{}
	e.latency = map[string]time.Duration{}
	for _, l := range c.links {
		port, err := linkPort(l)
		if err != nil {
			return err
		}
		d := time.Duration(0)
		if l.From >= 0 {
			d = time.Duration(1+rng.IntN(10)) * time.Millisecond
		}
		base[port] = d
		e.latency[l.Name] = d
	}
	n, err := env.NewNetem(base)
	if err != nil {
		return err
	}
	e.netem = n
	return nil
}

func linkPort(l *link) (int, error) {
	_, p, err := net.SplitHostPort(l.Proxy.Addr())
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(p)
}

// close takes the environment apart; the nodes must be stopped.
func (e *environment) close() error {
	var errs []error
	if e.netem != nil {
		errs = append(errs, e.netem.Close())
	}
	for _, g := range e.groups {
		if g != nil {
			errs = append(errs, g.Close())
		}
	}
	for _, d := range e.disks {
		if d != nil {
			errs = append(errs, d.Close())
		}
	}
	return errors.Join(errs...)
}

// keep copies each node's files out of its disk into dir/data, as the
// evidence a run keeps.
func (e *environment) keep(dir string) error {
	var errs []error
	for i, d := range e.disks {
		to := filepath.Join(dir, "data", fmt.Sprintf("node%d", i+1))
		if err := os.MkdirAll(filepath.Dir(to), 0o755); err != nil {
			return err
		}
		if out, err := exec.Command("cp", "-a", d.Data, to).CombinedOutput(); err != nil {
			errs = append(errs, fmt.Errorf("copy %s: %w: %s", d.Data, err, out))
		}
	}
	return errors.Join(errs...)
}

// envRecord is the evidence of a fault of the environment.
type envRecord struct {
	Node  string          `json:"node,omitempty"`
	Link  string          `json:"link,omitempty"`
	Netem *env.NetemStats `json:"netem,omitempty"`
	// NetemHealed is the link's qdisc after healing, which must show the
	// base delay alone.
	NetemHealed *env.NetemStats  `json:"netem_healed,omitempty"`
	CPU         *env.CgroupStats `json:"cpu,omitempty"`
	Disk        string           `json:"disk,omitempty"`
	FreeBytes   int64            `json:"free_bytes,omitempty"`
	Filled      int64            `json:"filled_bytes,omitempty"`
	Exited      string           `json:"exited,omitempty"`
	LeaderNow   string           `json:"leader_after,omitempty"`
	// Crashes are the kills during recovery, each with the time after
	// the start and whether it came inside the recovery of the log.
	Crashes []recoveryKill `json:"crashes,omitempty"`
	// Fetching is the node's log line of the fetch the crash cut.
	Fetching string `json:"fetching,omitempty"`
	// Probes are the writes through healthy nodes during the fault.
	Probes []probe `json:"probes,omitempty"`
	// Parts are the faults of a step with several at once.
	Parts []string `json:"parts,omitempty"`
}

type recoveryKill struct {
	After      time.Duration `json:"after"`
	InRecovery bool          `json:"in_recovery"`
}

// probe is one write through a healthy node during a gray fault.
type probe struct {
	Node    string        `json:"node"`
	Took    time.Duration `json:"took"`
	Error   string        `json:"error,omitempty"`
	StartAt time.Duration `json:"start_at"`
	// NoSpace: the write was refused with NOSPACE, as etcd refuses every
	// write while a member's full disk keeps the alarm up: an answer in
	// time during a disk-full.
	NoSpace bool `json:"no_space,omitempty"`
}

// probeClient is the history client of the prober on node i.
func probeClient(i int) int { return 40 + i }

// probes writes through the nodes in healthy, one every 500 ms, until
// stop. A client retries: a probe is one write, sent again after an
// error, as a new call, until one commits or livenessBound passed since
// the first.
func (r *runner) probes(healthy []int, stop <-chan struct{}, count *atomic.Int64, noSpaceOK bool) []probe {
	var out []probe
	n := 0
	for {
		select {
		case <-stop:
			return out
		default:
		}
		i := healthy[n%len(healthy)]
		n++
		start := r.since()
		q := history.Request{Put: &history.PutRequest{Key: fmt.Sprintf("%sprobe%d", prefix, i), Value: fmt.Sprintf("probe-%d-%d", i, n)}}
		p := probe{Node: fmt.Sprintf("node%d", i+1), StartAt: start}
		for {
			left := livenessBound - (r.since() - start)
			if left <= 0 {
				break
			}
			op := r.t.r.call(r.t.cs[i], probeClient(i), q, left)
			p.Took, p.Error = r.since()-start, ""
			if op.Err == nil {
				break
			}
			p.Error = op.Err.Message
			if noSpaceOK && p.Error == rpctypes.ErrNoSpace.Error() {
				p.NoSpace = true
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		out = append(out, p)
		count.Add(1)
		select {
		case <-stop:
			return out
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// live checks the probes of a gray fault: at least three, every one
// answered within livenessBound, taken or refused with NOSPACE.
func live(ps []probe) error {
	if len(ps) < 3 {
		return fmt.Errorf("only %d writes through healthy nodes during the fault", len(ps))
	}
	for _, p := range ps {
		if p.Error != "" && !p.NoSpace || p.Took > livenessBound {
			return fmt.Errorf("a write through %s at %v took %v: %s", p.Node, p.StartAt, p.Took, p.Error)
		}
	}
	return nil
}

// withProbes runs inject while writes through the healthy nodes probe
// liveness, and checks them.
func (r *runner) withProbes(healthy []int, rec *record, inject func() error) error {
	stop := make(chan struct{})
	done := make(chan []probe, 1)
	var count atomic.Int64
	start := time.Now()
	// A full disk raises NOSPACE once a checkpoint finds no room on it,
	// and etcd refuses every write while the alarm is up (#948).
	noSpaceOK := rec.Planned.Fault == diskFull
	go func() { done <- r.probes(healthy, stop, &count, noSpaceOK) }()
	err := inject()
	// Probe for 3 s and three probes at least, also after a short fault.
	waitUntil(context.Background(), 3*livenessBound, func() bool { return time.Since(start) >= 3*time.Second && count.Load() >= 3 })
	close(stop)
	ps := <-done
	if rec.Env == nil {
		rec.Env = &envRecord{}
	}
	rec.Env.Probes = ps
	return errors.Join(err, live(ps))
}

func others(i int) []int { return []int{(i + 1) % 3, (i + 2) % 3} }

// injectEnv runs a fault of the environment on node target, with lead
// the leader.
func (r *runner) injectEnv(ctx context.Context, s step, lead, target int, rec *record) error {
	e := r.e
	if e == nil {
		return fmt.Errorf("fault %s needs -env", s.Fault)
	}
	rec.Env = &envRecord{Node: fmt.Sprintf("node%d", target+1)}
	switch s.Fault {
	case netemLoss, netemReorder, netemCorrupt:
		l := r.c.peers[lead][target]
		if target == lead {
			l = r.c.peers[lead][others(lead)[0]]
		}
		return r.withProbes(others(l.To), rec, func() error { return r.netemFault(ctx, s, l, rec) })
	case cpuGray:
		return r.withProbes(others(target), rec, func() error { return r.cpuFault(ctx, s, target, rec) })
	case diskSlow, diskStall:
		return r.withProbes(others(target), rec, func() error { return r.diskFault(ctx, s, target, rec) })
	case fsyncFail, diskFull:
		return r.withProbes(others(target), rec, func() error { return r.diskError(ctx, s, target, rec) })
	case recoveryCrash:
		return r.withProbes(others(target), rec, func() error { return r.crashInRecovery(ctx, s, target, rec) })
	case installCrash:
		return r.crashInInstall(ctx, lead, target, rec)
	case slowWatcher:
		return r.withProbes([]int{0, 1, 2}, rec, func() error { return r.slowWatch(ctx, s, target, rec) })
	case severalAtOnce:
		return r.several(ctx, s, lead, target, rec)
	case replace:
		return r.replaceMember(ctx, s, target, rec)
	}
	return fmt.Errorf("unknown fault %q", s.Fault)
}

func (r *runner) netemFault(ctx context.Context, s step, l *link, rec *record) error {
	port, err := linkPort(l)
	if err != nil {
		return err
	}
	rec.Env.Link = l.Name
	impairment := map[string]string{netemLoss: "loss 20%", netemReorder: "reorder 50% 50%", netemCorrupt: "corrupt 5%"}[s.Fault]
	before, err := r.e.netem.Stats(port)
	if err != nil {
		return err
	}
	if err := r.e.netem.Impair(port, impairment); err != nil {
		return err
	}
	rec.Installed = true
	holdErr := pause(ctx, s.Hold)
	after, statErr := r.e.netem.Stats(port)
	healed, healErr := r.e.netem.Heal(port)
	rec.Healed, rec.HealedAt = healErr == nil, r.since()
	rec.Env.Netem, rec.Env.NetemHealed = &after, &healed
	rec.Effect = statErr == nil && after.Packets > before.Packets && (s.Fault != netemLoss || after.Dropped > before.Dropped)
	return errors.Join(holdErr, statErr, healErr)
}

func (r *runner) cpuFault(ctx context.Context, s step, target int, rec *record) error {
	g := r.e.groups[target]
	before, err := g.Stats()
	if err != nil {
		return err
	}
	if err := g.LimitCPU(s.Rate); err != nil {
		return err
	}
	rec.Installed = true
	// Reads through the node keep it busy, so that a follower with little
	// to do still uses up its share. They are serializable, so that each
	// is work of the node alone, not a wait for the leader across slow
	// links, which left a node at 4% unthrottled (#252). Their answers do
	// not matter.
	bctx, stop := context.WithCancel(ctx)
	busy := make(chan struct{})
	go func() {
		defer close(busy)
		for bctx.Err() == nil {
			rctx, cancel := context.WithTimeout(bctx, time.Second)
			_, _ = r.t.cs[target].Get(rctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly(), clientv3.WithSerializable())
			cancel()
		}
	}()
	holdErr := pause(ctx, s.Hold)
	stop()
	<-busy
	after, statErr := g.Stats()
	healErr := g.LimitCPU(0)
	rec.Healed, rec.HealedAt = healErr == nil, r.since()
	rec.Env.CPU = &after
	rec.Effect = statErr == nil && after.Throttled > before.Throttled
	return errors.Join(holdErr, statErr, healErr)
}

// diskFault slows or stalls the disk of target. A stall of the leader's
// disk must move leadership away within the hold.
func (r *runner) diskFault(ctx context.Context, s step, target int, rec *record) error {
	n, d := r.c.nodes[target], r.e.disks[target]
	logBefore := logSize(n)
	var err error
	if s.Fault == diskSlow {
		err = d.Delay(s.Delay/4, s.Delay)
	} else {
		err = d.Stall()
	}
	if err != nil {
		return err
	}
	rec.Installed = true
	var statErr error
	if rec.Env.Disk, _, statErr = d.Status(); statErr != nil {
		return errors.Join(statErr, d.Healthy())
	}
	holdErr := pause(ctx, s.Hold)
	if s.Fault == diskStall {
		// Whether a write was held: the node logs a slow write once the
		// stall ends, or, as leader, goes silent and loses the lead.
		if lead, err := r.c.leader(ctx, 2*time.Second); err == nil {
			rec.Env.LeaderNow = fmt.Sprintf("node%d", lead+1)
		}
	}
	healErr := d.Healthy()
	rec.Healed, rec.HealedAt = healErr == nil, r.since()
	if s.Fault == diskStall {
		// The held writes finish once it heals.
		time.Sleep(time.Second)
	}
	rec.Effect = strings.Contains(logSince(n, logBefore), "slow write to the log")
	return errors.Join(holdErr, healErr)
}

// diskError fails the writes of target's disk, or fills it, and expects
// the node to stop or refuse; it heals the disk and starts the node again
// if it stopped.
func (r *runner) diskError(ctx context.Context, s step, target int, rec *record) error {
	n, d := r.c.nodes[target], r.e.disks[target]
	n.mu.Lock()
	n.expecting = true
	n.mu.Unlock()
	logBefore := logSize(n)
	var err error
	if s.Fault == fsyncFail {
		err = d.FailWrites()
	} else {
		rec.Env.Filled, err = d.Fill()
	}
	if err != nil {
		return err
	}
	rec.Installed = true
	var statErr error
	rec.Env.Disk, rec.Env.FreeBytes, statErr = d.Status()
	holdErr := errors.Join(statErr, pause(ctx, s.Hold))
	var healErr error
	if s.Fault == fsyncFail {
		healErr = d.Healthy()
	} else {
		healErr = d.Unfill()
	}
	n.mu.Lock()
	exited, ps := n.exitedNow, n.cmd.ProcessState
	n.mu.Unlock()
	if exited {
		rec.Env.Exited = ps.String()
	} else {
		// A node that kept running stops now: it may hold a failed
		// write in memory that it could not sync.
		_, _, err := n.signal(syscall.SIGKILL)
		healErr = errors.Join(healErr, err)
	}
	if s.Fault == fsyncFail {
		healErr = errors.Join(healErr, d.Repair())
	}
	if err := r.c.start(n); err != nil {
		healErr = errors.Join(healErr, err)
	}
	if s.Fault == diskFull {
		healErr = errors.Join(healErr, r.disarmNoSpace(ctx, others(target)[0]))
	}
	rec.Healed, rec.HealedAt = healErr == nil, r.since()
	text := logSince(n, logBefore)
	rec.Effect = strings.Contains(text, "input/output error") || strings.Contains(text, "read-only file system") ||
		strings.Contains(text, "no space left on device") || strings.Contains(text, "database space exceeded")
	return errors.Join(holdErr, healErr)
}

// disarmNoSpace disarms the NOSPACE alarm through node i once the full
// disk has room again, as an operator would: the alarm stays up until
// disarmed, as etcd's, and the run's writes after the fault were refused
// to its end. A node that raised it again meanwhile is disarmed again,
// for up to memberRetry.
func (r *runner) disarmNoSpace(ctx context.Context, i int) error {
	c := r.c.nodes[i].control
	var err error
	for deadline := time.Now().Add(memberRetry); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		var list *clientv3.AlarmResponse
		if list, err = c.AlarmList(cctx); err == nil {
			up := false
			for _, a := range list.Alarms {
				if a.Alarm == etcdserverpb.AlarmType_NOSPACE {
					up = true
					if _, err = c.AlarmDisarm(cctx, &clientv3.AlarmMember{MemberID: a.MemberID, Alarm: a.Alarm}); err != nil {
						break
					}
				}
			}
			if !up && err == nil {
				cancel()
				return nil
			}
		}
		cancel()
	}
	return fmt.Errorf("disarm NOSPACE through node%d, tried for %v: %w", i+1, memberRetry, err)
}

func logSize(n *node) int64 {
	st, err := os.Stat(n.log.Name())
	if err != nil {
		return 0
	}
	return st.Size()
}

func logSince(n *node, from int64) string {
	b, err := os.ReadFile(n.log.Name())
	if err != nil || int64(len(b)) < from {
		return ""
	}
	return string(b[from:])
}

func waitUntil(ctx context.Context, d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
		time.Sleep(20 * time.Millisecond)
	}
	return true
}

// crashInRecovery kills target, then five times drops its caches,
// starts it and kills it again 5 to 100 ms after it logged that it is
// recovering its log, from a disk slowed to 50 ms a read, and starts it
// for good on a healthy disk. At least one kill must come before the node
// logged that it recovered the log.
func (r *runner) crashInRecovery(ctx context.Context, s step, target int, rec *record) error {
	n, d := r.c.nodes[target], r.e.disks[target]
	if _, _, err := n.signal(syscall.SIGKILL); err != nil {
		return err
	}
	if err := d.Delay(50*time.Millisecond, 20*time.Millisecond); err != nil {
		return err
	}
	rec.Installed = true
	rng := rand.New(rand.NewPCG(s.Pick, 11))
	for range 5 {
		if err := d.DropCaches(); err != nil {
			return errors.Join(err, d.Healthy())
		}
		from := logSize(n)
		if err := r.c.start(n); err != nil {
			return errors.Join(err, d.Healthy())
		}
		after := time.Duration(5+rng.IntN(95)) * time.Millisecond
		waitUntil(ctx, 10*time.Second, func() bool { return strings.Contains(logSince(n, from), "recovering the log") })
		time.Sleep(after)
		if _, _, err := n.signal(syscall.SIGKILL); err != nil {
			return err
		}
		text := logSince(n, from)
		in := strings.Contains(text, "recovering the log") && !strings.Contains(text, "recovered the log")
		rec.Env.Crashes = append(rec.Env.Crashes, recoveryKill{After: after, InRecovery: in})
		rec.Effect = rec.Effect || in
	}
	if err := d.Healthy(); err != nil {
		return err
	}
	holdErr := pause(ctx, s.Gap)
	err := r.c.start(n)
	rec.Healed, rec.HealedAt = err == nil, r.since()
	return errors.Join(holdErr, err)
}

// crashInInstall stops follower target, writes until the leader's log
// moved past it, resumes it so that it fetches a snapshot, and kills it
// once the fetch started; it then starts it again, which must recover.
// The fetch is a connection of the follower's own, so the replies on its
// links to the others are held (a backward stall) from before it resumes
// until the kill: the fetch cannot finish, however small the snapshot,
// while its Raft messages go out on the same links and those it gets come
// on the others' links. The kill comes once the follower logged the fetch
// and a reply was held. A rate limit with a byte count let small
// snapshots install before the kill (#223). A follower that caught up
// from the leader's log instead goes through it again, up to three times
// (#246).
func (r *runner) crashInInstall(ctx context.Context, lead, target int, rec *record) error {
	if target == lead {
		target = others(lead)[0]
	}
	rec.Env.Node = fmt.Sprintf("node%d", target+1)
	n := r.c.nodes[target]
	var held []*link
	for _, j := range others(target) {
		held = append(held, r.c.peers[target][j])
	}
	hold := proxy.Fault{Kind: proxy.Stall, Dir: proxy.Backward}
	// release heals the links held so far, which rec.Links records.
	release := func() error {
		var errs []error
		for i := range rec.Links {
			l := held[i]
			rec.Links[i].BeforeHeal = l.Proxy.Stats()
			st, err := l.Proxy.Set(proxy.Fault{Kind: proxy.None})
			rec.Links[i].Healed = st
			errs = append(errs, err)
		}
		return errors.Join(errs...)
	}
	// hits is how many reads the held links held since then.
	var base uint64
	hits := func() uint64 {
		var n uint64
		for _, l := range held {
			n += l.Proxy.Stats().Hits
		}
		return n - base
	}
	cl := r.t.cs[lead]
	fetching := false
	var logBefore int64
	for attempt := 0; attempt < 3 && !fetching; attempt++ {
		if _, _, err := n.signal(syscall.SIGSTOP); err != nil {
			return errors.Join(err, release())
		}
		// Writes through the leader far past the window and a checkpoint,
		// so that the leader sends the follower a snapshot.
		for k := range 300 {
			q := history.Request{Put: &history.PutRequest{Key: fmt.Sprintf("%sinstall%d", prefix, k), Value: fmt.Sprintf("bulk-%d-%d-%s", attempt, k, strings.Repeat("b", 1000))}}
			r.t.r.call(cl, installClient, q, r.t.cfg.requestTimeout)
		}
		rec.Links = rec.Links[:0]
		for _, l := range held {
			st, err := l.Proxy.Set(hold)
			rec.Links = append(rec.Links, linkRecord{Link: l.Name, Requested: hold, Installed: st})
			if err != nil {
				return errors.Join(err, release())
			}
		}
		base = hits()
		logBefore = logSize(n)
		if _, _, err := n.signal(syscall.SIGCONT); err != nil {
			return errors.Join(err, release())
		}
		rec.Installed = true
		fetching = waitUntil(ctx, 10*time.Second, func() bool {
			return strings.Contains(logSince(n, logBefore), "fetching the snapshot") && hits() > 0
		})
		if !fetching {
			if err := release(); err != nil {
				return err
			}
		}
	}
	if _, _, err := n.signal(syscall.SIGKILL); err != nil {
		return errors.Join(err, release())
	}
	if err := release(); err != nil {
		return err
	}
	text := logSince(n, logBefore)
	if i := strings.Index(text, "fetching the snapshot"); i >= 0 {
		rec.Env.Fetching = strings.SplitN(text[i:], "\n", 2)[0]
	}
	// The crash must cut the fetch: no installed line before the kill.
	rec.Effect = fetching && !strings.Contains(text, "installed the snapshot")
	err := r.c.start(n)
	rec.Healed, rec.HealedAt = err == nil, r.since()
	return err
}

// installClient is the history client of crashInInstall's writes.
const installClient = 50

// stall holds the reads of every connection of the slow client once on,
// until released: the TCP window of a client that is barely alive.
type stall struct {
	on      atomic.Bool
	release chan struct{}
	// dials counts the slow client's connections: more than one means
	// clientv3 reconnected and resumed its watch.
	dials atomic.Int64
}

// stallConn is one connection of the slow client.
type stallConn struct {
	net.Conn
	s *stall
}

func (c *stallConn) Read(b []byte) (int, error) {
	if c.s.on.Load() {
		<-c.s.release
	}
	return c.Conn.Read(b)
}

// slowWatch opens a watch with previous values on target's client link,
// then stops reading from its connection for the hold, while the
// workload writes, so the node's sends to it back up. The node must keep
// serving everyone else (the probes go through every node) and, once the
// client reads again, deliver every event the watch missed, up to the
// revision of a read through another node, or cancel it. A watch through
// that node from the same start must have the same events.
func (r *runner) slowWatch(ctx context.Context, s step, target int, rec *record) error {
	st := &stall{release: make(chan struct{})}
	cl, err := clientv3.New(clientv3.Config{
		Endpoints: []string{r.c.clients[target].Proxy.Addr()}, TLS: r.c.tls, DialTimeout: 2 * time.Second, Logger: zap.NewNop(),
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			st.dials.Add(1)
			return &stallConn{Conn: c, s: st}, nil
		})},
	})
	if err != nil {
		return err
	}
	defer cl.Close() //nolint:errcheck // the slow client goes at the end of the step
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	start, wc, err := watchAfter(wctx, cl, r.t.cfg.requestTimeout)
	if err != nil {
		return err
	}
	st.on.Store(true)
	rec.Installed = true
	from := r.since()
	holdErr := pause(ctx, s.Hold)
	close(st.release)
	gctx, gcancel := context.WithTimeout(ctx, r.t.cfg.requestTimeout)
	g, err := r.t.cs[others(target)[0]].Get(gctx, prefix+"k0")
	gcancel()
	if err != nil {
		return errors.Join(holdErr, fmt.Errorf("read the revision the slow watch must reach: %w", err))
	}
	end := g.Header.Revision
	got, last, canceled := readWatch(wc, end)
	rec.Env.Exited = fmt.Sprintf("after %v stalled from %v: watch from revision %d, %d events up to %d of %d, %d connections, canceled %v",
		s.Hold, from, start+1, len(got), last, end, st.dials.Load(), canceled)
	if !canceled && last < end {
		return errors.Join(holdErr, fmt.Errorf("the slow watch from %d reached %d, not %d, within 10s of its release", start+1, last, end))
	}
	ref, refLast, _ := readWatch(r.t.cs[others(target)[0]].Watch(wctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(start+1)), last)
	if refLast < last {
		return errors.Join(holdErr, fmt.Errorf("a watch through another node from %d reached %d, not %d, within 10s", start+1, refLast, last))
	}
	if err := sameEvents(got, ref, last); err != nil {
		return errors.Join(holdErr, fmt.Errorf("the slow watch from %d over %d connections: %w", start+1, st.dials.Load(), err))
	}
	rec.Effect = true
	rec.Healed, rec.HealedAt = true, r.since()
	return holdErr
}

// watchAfter reads the revision now through cl and opens a watch on the
// prefix from the next one, which it returns with the watch once created.
// The reference watch starts there too. A watch without a start revision
// would begin after the one its created response names, but clientv3
// resumes it from that revision itself after a reset, so it can deliver
// that revision's event (#256; etcd's server does the same).
func watchAfter(ctx context.Context, cl *clientv3.Client, timeout time.Duration) (int64, clientv3.WatchChan, error) {
	gctx, cancel := context.WithTimeout(ctx, timeout)
	g, err := cl.Get(gctx, prefix+"k0")
	cancel()
	if err != nil {
		return 0, nil, fmt.Errorf("read the slow watch's start revision: %w", err)
	}
	start := g.Header.Revision
	wc := cl.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithCreatedNotify(), clientv3.WithRev(start+1))
	select {
	case resp := <-wc:
		if !resp.Created {
			return 0, nil, fmt.Errorf("the slow client's watch answered %+v before it was created", resp)
		}
	case <-time.After(5 * time.Second):
		return 0, nil, errors.New("the slow client's watch was not created")
	}
	return start, wc, nil
}

// watchEvent is what a watch delivered for one key at one revision.
type watchEvent struct {
	Rev  int64
	Key  string
	Type mvccpb.Event_EventType
}

// readWatch reads wc until an event at or past rev, a cancel, or 10 s,
// and returns the events, the last revision among them and whether the
// watch was canceled.
func readWatch(wc clientv3.WatchChan, rev int64) (events []watchEvent, last int64, canceled bool) {
	for deadline := time.After(10 * time.Second); last < rev; {
		select {
		case resp, ok := <-wc:
			if !ok || resp.Canceled {
				return events, last, true
			}
			for _, ev := range resp.Events {
				events = append(events, watchEvent{ev.Kv.ModRevision, string(ev.Kv.Key), ev.Type})
				last = max(last, ev.Kv.ModRevision)
			}
		case <-deadline:
			return events, last, false
		}
	}
	return events, last, false
}

// sameEvents compares got with the events of ref up to revision last.
func sameEvents(got, ref []watchEvent, last int64) error {
	ref = slices.DeleteFunc(slices.Clone(ref), func(e watchEvent) bool { return e.Rev > last })
	for i := range max(len(got), len(ref)) {
		switch {
		case i >= len(got):
			return fmt.Errorf("missed %d events, the first %+v", len(ref)-i, ref[i])
		case i >= len(ref):
			return fmt.Errorf("got %d events no other watch got, the first %+v", len(got)-i, got[i])
		case got[i] != ref[i]:
			return fmt.Errorf("got %+v where another watch got %+v", got[i], ref[i])
		}
	}
	return nil
}

// several runs two faults at once on different nodes: a gray node and a
// lossy link to another.
func (r *runner) several(ctx context.Context, s step, lead, target int, rec *record) error {
	a := target
	b := others(a)[s.Pick%2]
	rec.Env.Parts = []string{fmt.Sprintf("%s on node%d", cpuGray, a+1), fmt.Sprintf("%s on node%d-node%d", netemLoss, lead+1, b+1)}
	recA, recB := &record{Env: &envRecord{}}, &record{Env: &envRecord{}}
	sa, sb := s, s
	sa.Fault, sb.Fault = cpuGray, netemLoss
	errs := make(chan error, 2)
	go func() { errs <- r.cpuFault(ctx, sa, a, recA) }()
	l := r.c.peers[lead][b]
	if b == lead {
		l = r.c.peers[lead][a]
	}
	go func() { errs <- r.netemFault(ctx, sb, l, recB) }()
	err := errors.Join(<-errs, <-errs)
	rec.Installed = recA.Installed && recB.Installed
	rec.Effect = recA.Effect && recB.Effect
	rec.Healed, rec.HealedAt = recA.Healed && recB.Healed, r.since()
	rec.Env.CPU, rec.Env.Netem, rec.Env.NetemHealed = recA.Env.CPU, recB.Env.Netem, recB.Env.NetemHealed
	return err
}

// spare reports whether a log file is a spare, of no segment yet: wl's
// (*.spare) or main's engine's (spare-*).
func spare(name string) bool {
	return strings.HasSuffix(name, ".spare") || strings.HasPrefix(name, "spare-")
}

// segment reports whether a log file is a segment: wl's (*.seg) or main's
// engine's (*.wal).
func segment(name string) bool {
	return strings.HasSuffix(name, ".seg") || strings.HasSuffix(name, ".wal")
}

// merged builds, for node i, the log the checkers read: the node's own
// files as kept in dir/data, with its checkpoints, and from its log
// archive (logArchive) the segments below its oldest one, which its ring
// let go of (#948). It returns how many segments came from the archive.
func merged(dir string, i int) (string, int, error) {
	data := filepath.Join(dir, "data", fmt.Sprintf("node%d", i+1))
	own := filepath.Join(data, "wal")
	arch := logArchive(dir, i)
	to := filepath.Join(dir, "wal-merged", fmt.Sprintf("node%d", i+1), "wal")
	if err := os.MkdirAll(to, 0o755); err != nil {
		return "", 0, err
	}
	// The newest checkpoint's pointer gives the commit index it kept.
	if err := os.CopyFS(filepath.Join(filepath.Dir(to), "ckpt"), os.DirFS(filepath.Join(data, "ckpt"))); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", 0, err
	}
	ents, err := os.ReadDir(own)
	if err != nil {
		return "", 0, err
	}
	oldest := ""
	copyFile := func(from, name string) error {
		b, err := os.ReadFile(filepath.Join(from, name))
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, name), b, 0o644)
	}
	for _, e := range ents {
		if e.IsDir() || spare(e.Name()) {
			continue
		}
		if segment(e.Name()) && (oldest == "" || e.Name() < oldest) {
			oldest = e.Name()
		}
		if err := copyFile(own, e.Name()); err != nil {
			return "", 0, err
		}
	}
	archived, err := os.ReadDir(arch)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", 0, err
	}
	fromArchive := 0
	for _, e := range archived {
		if segment(e.Name()) && oldest != "" && e.Name() < oldest {
			if err := copyFile(arch, e.Name()); err != nil {
				return "", 0, err
			}
			fromArchive++
		}
	}
	return filepath.Dir(to), fromArchive, nil
}

// mayHaveApplied reports whether a failed member change may still apply.
// clientv3 returns a call that ran out of time as the plain context error,
// which carries no gRPC code, so transientWatch alone misses it.
func mayHaveApplied(err error) bool {
	return transientWatch(err) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

// replaceMember is the safe way back for a member whose disk was erased
// or whose log a restart refuses (#161). Erased: every node is killed
// at once, the target's disk is erased, and the other two start again
// from their disks, which must elect a leader and commit writes within
// livenessBound. Fenced: the first record its start reads gets a corrupt byte
// while it is down, and its restart must refuse the log. Then, as an
// operator would, the target is removed from the cluster through a
// healthy node and added again as a new member, which starts on an empty
// disk with --initial-cluster-state existing; the cluster must converge.
func (r *runner) replaceMember(ctx context.Context, s step, target int, rec *record) error {
	n, d := r.c.nodes[target], r.e.disks[target]
	healthy := others(target)
	erased := s.Pick%2 == 0
	if erased {
		rec.Env.Parts = []string{"erased"}
		for _, m := range r.c.nodes {
			if _, _, err := m.signal(syscall.SIGKILL); err != nil {
				return err
			}
		}
		for _, disk := range r.e.disks {
			if err := disk.DropCaches(); err != nil {
				return err
			}
		}
		if err := r.e.erase(d); err != nil {
			return err
		}
		for _, i := range healthy {
			if err := r.c.start(r.c.nodes[i]); err != nil {
				return err
			}
		}
		rec.Installed = true
		if err := r.withProbes(healthy, rec, func() error {
			_, err := r.c.leader(ctx, livenessBound)
			return err
		}); err != nil {
			return fmt.Errorf("the two nodes left after the erase: %w", err)
		}
	} else {
		rec.Env.Parts = []string{"fenced"}
		if _, _, err := n.signal(syscall.SIGKILL); err != nil {
			return err
		}
		// The first record the start reads, at the newest checkpoint's
		// log offset: with a ring that checkpoints, the oldest segment's
		// bytes may lie before it, which no start reads, and the node
		// started (#948).
		start, err := wl.LogStart(d.Data)
		if err != nil {
			return err
		}
		seg := filepath.Join(d.Data, "wal", fmt.Sprintf("%016x.seg", start/envSegment))
		if err := flipByte(seg, start%envSegment); err != nil {
			return err
		}
		rec.Env.Disk = fmt.Sprintf("%s at %d", filepath.Base(seg), start%envSegment)
		rec.Installed = true
		from := logSize(n)
		if err := r.c.startExpecting(n, true); err != nil {
			return err
		}
		refused := waitUntil(ctx, 10*time.Second, func() bool {
			n.mu.Lock()
			defer n.mu.Unlock()
			return n.exitedNow
		})
		if !refused {
			return fmt.Errorf("the node started on a corrupt log: it still ran 10 s after its start, its last log line %q", lastLines(n.log.Name(), 1))
		}
		rec.Env.Exited = strings.TrimSpace(lastLine(logSince(n, from), "corrupt"))
	}
	rec.Effect = true
	// Remove and add through a healthy node. --strict-reconfig-check
	// refuses a change until the node has been connected to its peers
	// for 5 s, which after the cold restart it has not, so each is tried
	// again until it goes through. A try that timed out may have gone
	// through, so a later one may find the member gone, or added. An add
	// that went through leaves a member that has not started, so the
	// strict check refuses every later add as one with too few started
	// members, before it would find the peer URL taken (#248).
	ctl := r.c.nodes[healthy[0]].control
	retry := func(what string, call func(c context.Context, ambiguous bool) error) error {
		var err error
		ambiguous := false
		for deadline := time.Now().Add(memberRetry); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
			cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err = call(cctx, ambiguous)
			cancel()
			if err == nil {
				return nil
			}
			ambiguous = ambiguous || mayHaveApplied(err)
		}
		return fmt.Errorf("%s, tried for %v: %w", what, memberRetry, err)
	}
	old := r.c.ids[target]
	if err := retry(fmt.Sprintf("remove member %x", old), func(c context.Context, ambiguous bool) error {
		_, err := ctl.MemberRemove(c, old)
		if ambiguous && errors.Is(err, rpctypes.ErrMemberNotFound) {
			return nil
		}
		return err
	}); err != nil {
		return err
	}
	// The new member is reached at the node's router, as the old one was.
	peerURL := "https://" + r.c.routers[target].Addr()
	var newID uint64
	if err := retry("add the new member", func(c context.Context, ambiguous bool) error {
		added, err := ctl.MemberAdd(c, []string{peerURL})
		if err == nil {
			newID = added.Member.ID
			return nil
		}
		if !ambiguous {
			return err
		}
		list, lerr := ctl.MemberList(c)
		if lerr != nil {
			return errors.Join(err, lerr)
		}
		for _, m := range list.Members {
			if slices.Equal(m.PeerURLs, []string{peerURL}) {
				newID = m.ID
				return nil
			}
		}
		return fmt.Errorf("%w; no member has the peer URL %s", err, peerURL)
	}); err != nil {
		return err
	}
	if err := r.e.erase(d); err != nil {
		return err
	}
	n.args = rejoinArgs(n.args)
	if err := r.c.start(n); err != nil {
		return err
	}
	r.c.ids[target] = newID
	rec.Env.Link = fmt.Sprintf("member %x replaced by %x", old, newID)
	err := r.c.converged(ctx, 30*time.Second)
	rec.Healed, rec.HealedAt = err == nil, r.since()
	return err
}

// rejoinArgs are a node's arguments to join the cluster as a new member.
func rejoinArgs(args []string) []string {
	out := slices.Clone(args)
	if !slices.Contains(out, "--initial-cluster-state") {
		out = append(out, "--initial-cluster-state", "existing")
	}
	return out
}

func lastLine(text, with string) string {
	for _, line := range slices.Backward(strings.Split(text, "\n")) {
		if strings.Contains(line, with) {
			return line
		}
	}
	return ""
}

// flipByte flips one bit of the byte at offset at of a file and syncs it.
func flipByte(path string, at int64) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, at); err != nil {
		return errors.Join(err, f.Close())
	}
	b[0] ^= 0x10
	if _, err := f.WriteAt(b, at); err != nil {
		return errors.Join(err, f.Close())
	}
	return errors.Join(f.Sync(), f.Close())
}
