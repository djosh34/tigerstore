//go:build !(sim || simio)

package wl

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
)

// The system calls the node makes that the simulator cannot run as they
// are (sys_sim.go): epoll, eventfd, O_DIRECT writes, anonymous mmap and
// the raw reads and writes of its sockets and files. In the real binary
// each is the system call itself, so the seam costs nothing: sysEnv holds
// no state, and every function here is a call to unix.

// sysEnv is a node's handle on the system: nothing in the real binary.
type sysEnv struct {
	// noSync is Config.UnsafeNoFsync, --unsafe-no-fsync: openDirect opens
	// the log's segments without O_DSYNC, and sync, which every explicit
	// sync goes through, skips it. Nothing else reads it (#1108).
	noSync bool
}

var errSimInRealBuild = errors.New("Config.Sys or Config.Hooks is set, but this binary was built without the simulator's seam (tags sim or simio)")

// newSysEnv returns the system cfg asks for: the real one.
func newSysEnv(cfg *Config) (sysEnv, error) {
	if cfg.Sys != nil || cfg.Hooks != nil {
		return sysEnv{}, errSimInRealBuild
	}
	return sysEnv{noSync: cfg.UnsafeNoFsync}, nil
}

// envOf is the system for sys, which the real binary leaves nil.
func envOf(Sys) sysEnv { return sysEnv{} }

// RestoreSys is Restore of the snapshot of size bytes in snap, its files
// written through sys, the simulator's seam: this build has none, so it
// takes only a nil sys, and writes to the real system.
func RestoreSys(sys Sys, snap io.ReaderAt, size int64, dataDir string, members []Member, skipHash bool) (index, term uint64, rev int64, err error) {
	if sys != nil {
		return 0, 0, 0, errSimInRealBuild
	}
	return restore(sysEnv{}, snap, size, dataDir, members, skipHash)
}

// lockOSThread keeps the calling goroutine on its thread, as the loop
// and the log's helper each run on one of their own.
func (sysEnv) lockOSThread() { runtime.LockOSThread() }

// watchesLoop reports whether the loop gets a watchdog (watchdog.go), and
// gettid is the calling thread's id.
func (sysEnv) watchesLoop() bool { return true }
func (sysEnv) gettid() int       { return unix.Gettid() }

var (
	liveHeap   = []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	memSamples = []metrics.Sample{
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/gc/heap/live:bytes"},
		{Name: "/gc/heap/goal:bytes"},
	}
)

// goLiveHeap is Go's live heap after its last collection.
func (sysEnv) goLiveHeap() int64 {
	metrics.Read(liveHeap)
	return int64(liveHeap[0].Value.Uint64())
}

// goMemory is Go's mapped memory, its live heap after the last
// collection, and the next collection's goal.
func (sysEnv) goMemory() (total, live, goal int64) {
	metrics.Read(memSamples)
	return int64(memSamples[0].Value.Uint64() - memSamples[1].Value.Uint64()),
		int64(memSamples[2].Value.Uint64()), int64(memSamples[3].Value.Uint64())
}

// setMemoryLimit sets Go's memory limit.
func (sysEnv) setMemoryLimit(limit int64) { debug.SetMemoryLimit(limit) }

var gcSamples = []metrics.Sample{
	{Name: "/gc/cycles/total:gc-cycles"},
	{Name: "/cpu/classes/gc/mark/assist:cpu-seconds"},
	{Name: "/sync/mutex/wait/total:seconds"},
	{Name: "/sched/pauses/total/gc:seconds"},
	{Name: "/sched/pauses/stopping/gc:seconds"},
}

// goGC reads Go's collector's running totals into s: its cycles, the CPU
// its mark assists took from the goroutines that allocate, the time
// goroutines waited on a sync.Mutex, and the histograms of its
// stop-the-world pauses and of the time each took to stop the world.
func (sysEnv) goGC(s *gcStats) {
	metrics.Read(gcSamples)
	s.cycles = int64(gcSamples[0].Value.Uint64())
	s.assist = int64(gcSamples[1].Value.Float64() * 1e9)
	s.mutexWait = int64(gcSamples[2].Value.Float64() * 1e9)
	s.pauses.read(gcSamples[3].Value.Float64Histogram())
	s.stopping.read(gcSamples[4].Value.Float64Histogram())
}

// read sums histogram h.
func (p *pauseTotal) read(h *metrics.Float64Histogram) {
	*p = pauseTotal{}
	for i, c := range h.Counts {
		if c == 0 {
			continue
		}
		lo, hi := max(h.Buckets[i], 0), h.Buckets[i+1]
		mid := lo
		if !math.IsInf(hi, 1) {
			mid = (lo + hi) / 2
		}
		p.n += int64(c)
		p.ns += int64(c) * int64(mid*1e9)
	}
}

func (sysEnv) epollCreate() (int, error) { return unix.EpollCreate1(unix.EPOLL_CLOEXEC) }

func (sysEnv) epollCtl(ep, op, fd int, events uint32, tag int32) error {
	return unix.EpollCtl(ep, op, fd, &unix.EpollEvent{Events: events, Fd: tag})
}

func (sysEnv) epollWait(ep int, events []unix.EpollEvent, ms int) (int, error) {
	return unix.EpollWait(ep, events, ms)
}

// eventfd makes an eventfd, non-blocking if asked.
func (sysEnv) eventfd(nonblock bool) (int, error) {
	flags := unix.EFD_CLOEXEC
	if nonblock {
		flags |= unix.EFD_NONBLOCK
	}
	return unix.Eventfd(0, flags)
}

func (sysEnv) open(path string, flags int, mode uint32) (int, error) {
	return unix.Open(path, flags|unix.O_CLOEXEC, mode)
}

// openDirect opens a segment for O_DIRECT|O_DSYNC writes, or for O_DSYNC
// ones on a file system without O_DIRECT, such as tmpfs. With
// --unsafe-no-fsync (noSync) it leaves out O_DSYNC: a write returns once
// the device or the page cache has it, as etcd's WAL writes without its
// fdatasync (#1108).
func (e sysEnv) openDirect(path string) (int, error) {
	dsync := unix.O_DSYNC
	if e.noSync {
		dsync = 0
	}
	fd, err := unix.Open(path, unix.O_WRONLY|unix.O_DIRECT|dsync|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.EINVAL) {
		fd, err = unix.Open(path, unix.O_WRONLY|dsync|unix.O_CLOEXEC, 0)
	}
	return fd, err
}

// sync syncs f, a file or a descriptor (fdFile): every explicit sync of
// the node goes through it. With --unsafe-no-fsync (noSync) it skips it,
// as etcd skips its syncs (#1108). syncsMade counts the syncs it makes.
func (e sysEnv) sync(f syncer) error {
	if e.noSync {
		return nil
	}
	syncsMade.Add(1)
	return f.Sync()
}

// syncsMade is how many syncs sysEnv.sync made in the process. It counts
// every node's, so a test reads it only while no other node can sync.
var syncsMade atomic.Int64

// syncsWrites reports whether the log's writes are synced as they are
// made (O_DSYNC): not with --unsafe-no-fsync, whose write times are no
// fsync's, as etcd observes no WAL fsync with it (#1108).
func (e sysEnv) syncsWrites() bool { return !e.noSync }

// warnUnsafe logs, with --unsafe-no-fsync, that the node syncs nothing
// (#1108).
func (e sysEnv) warnUnsafe(l *log.Logger) {
	if e.noSync {
		l.Printf("fsync disabled (--unsafe-no-fsync): unsafe, a power loss can lose acknowledged writes and leave the data directory unreadable; for tests only, as etcd's (#1108)")
	}
}

// allocate allocates fd's space up to size and keeps its size.
func (sysEnv) allocate(fd int, size int64) error {
	return unix.Fallocate(fd, unix.FALLOC_FL_KEEP_SIZE, 0, size)
}

// freeSpace returns the room left on the file system of path.
func (sysEnv) freeSpace(path string) (int64, error) { return freeSpaceOf(path) }

// freeSpaceOf is statfs's room left on the file system of path; a test
// puts another in its place.
var freeSpaceOf = func(path string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail) * st.Bsize, nil
}

func (sysEnv) dial(ctx context.Context, addr string, timeout time.Duration) (net.Conn, error) {
	d := net.Dialer{Timeout: timeout}
	return d.DialContext(ctx, "tcp", addr)
}

// connFD duplicates nc's socket as a non-blocking fd and closes nc.
func (sysEnv) connFD(nc net.Conn) (int, error) {
	sc, ok := nc.(interface {
		SyscallConn() (syscall.RawConn, error)
	})
	if !ok {
		_ = nc.Close()
		return -1, errors.New("not a socket")
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		_ = nc.Close()
		return -1, err
	}
	nfd := -1
	var derr error
	if err := raw.Control(func(fd uintptr) { nfd, derr = unix.Dup(int(fd)) }); err != nil {
		_ = nc.Close()
		return -1, err
	}
	_ = nc.Close()
	if derr != nil {
		return -1, derr
	}
	if err := unix.SetNonblock(nfd, true); err != nil {
		_ = unix.Close(nfd)
		return -1, err
	}
	_ = unix.SetsockoptInt(nfd, unix.IPPROTO_TCP, unix.TCP_NODELAY, 1)
	return nfd, nil
}

// blocking makes fd blocking, its reads and writes timing out after d,
// or never for 0.
func (sysEnv) blocking(fd int, d time.Duration) error {
	if err := unix.SetNonblock(fd, false); err != nil {
		return err
	}
	tv := unix.NsecToTimeval(d.Nanoseconds())
	if err := unix.SetsockoptTimeval(fd, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &tv); err != nil {
		return err
	}
	return unix.SetsockoptTimeval(fd, unix.SOL_SOCKET, unix.SO_SNDTIMEO, &tv)
}

func (sysEnv) nonblocking(fd int) error { return unix.SetNonblock(fd, true) }

// grpcDial are the options of the node's gRPC client of itself: none,
// gRPC's own dialer.
func (sysEnv) grpcDial() []grpc.DialOption { return nil }

// file is an open file of the node's: the system's.
type file = *os.File

func (sysEnv) openFile(path string, flag int, perm os.FileMode) (file, error) {
	return os.OpenFile(path, flag, perm)
}

func (sysEnv) createTemp(dir, pattern string) (file, error) { return os.CreateTemp(dir, pattern) }
func (sysEnv) mkdirAll(path string) error                   { return os.MkdirAll(path, 0o700) }
func (sysEnv) remove(path string) error                     { return os.Remove(path) }
func (sysEnv) rename(oldPath, newPath string) error         { return os.Rename(oldPath, newPath) }
func (sysEnv) truncate(path string, size int64) error       { return os.Truncate(path, size) }
func (sysEnv) readFile(path string) ([]byte, error)         { return os.ReadFile(path) }

// readDir returns the names of dir's entries, sorted.
func (sysEnv) readDir(dir string) ([]string, error) {
	ents, err := os.ReadDir(dir)
	names := make([]string, 0, len(ents))
	for _, e := range ents {
		names = append(names, e.Name())
	}
	return names, err
}

func sysRead(fd int, p []byte) (int, error)             { return unix.Read(fd, p) }
func sysWrite(fd int, p []byte) (int, error)            { return unix.Write(fd, p) }
func sysPread(fd int, p []byte, off int64) (int, error) { return unix.Pread(fd, p, off) }

func sysPreadNoWait(fd int, p []byte, off int64) (int, error) {
	if testUncached.Load() {
		return 0, unix.EAGAIN
	}
	return unix.Preadv2(fd, [][]byte{p}, off, unix.RWF_NOWAIT)
}

// testUncached set, a test's page cache holds nothing: every read that
// must not wait is refused, as RWF_NOWAIT refuses a page not in it, and
// the loop reads its values off the loop. A test that measures that path
// then does not depend on what the host's page cache kept.
var testUncached atomic.Bool

func sysPwrite(fd int, p []byte, off int64) (int, error) { return unix.Pwrite(fd, p, off) }
func sysFsync(fd int) error                              { return unix.Fsync(fd) }
func sysClose(fd int) error                              { return unix.Close(fd) }
func sysShutdown(fd int) error                           { return unix.Shutdown(fd, unix.SHUT_RDWR) }

// sysCPU is the CPU time, user and system, of the process and of the
// calling thread, in nanoseconds; 0 where it cannot be read.
func sysCPU() (process, thread int64) {
	var ru unix.Rusage
	if unix.Getrusage(unix.RUSAGE_SELF, &ru) == nil {
		process = ru.Utime.Nano() + ru.Stime.Nano()
	}
	if unix.Getrusage(unix.RUSAGE_THREAD, &ru) == nil {
		thread = ru.Utime.Nano() + ru.Stime.Nano()
	}
	return process, thread
}

// sysThread reads the calling thread's faults and context switches, for
// the slow-turn log; zeros where they cannot be read.
func sysThread() (minflt, majflt, vcsw, ivcsw int64) {
	var ru unix.Rusage
	if unix.Getrusage(unix.RUSAGE_THREAD, &ru) != nil {
		return 0, 0, 0, 0
	}
	return ru.Minflt, ru.Majflt, ru.Nvcsw, ru.Nivcsw
}

// fdLimit is the process's limit of open files.
func fdLimit() uint64 {
	var l unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &l); err != nil {
		return 0
	}
	return l.Cur
}

// procFile reads a file of /proc, for the stats line.
func procFile(path string) ([]byte, error) { return os.ReadFile(path) }

// segSize is the size of a segment of the log (wal.go); tests that wrap a
// ring set it smaller, so that they never write gigabytes. Such tests
// change it for the whole package, so none of them may run in parallel.
var segSize int64 = 64 << 20

// The room the store's tables reserve: address space mapped with
// MAP_NORESERVE, backed only where a table reaches.
const (
	ringMax   = 64 << 20 // the largest ring (sizeFor)
	maxKeys   = 1 << 27
	maxHist   = 1 << 26
	keyArena  = 4 << 30
	slabBytes = 48 << 30
)

// slabMax is the most a slab reserves, 64 TiB, for a budget of 32 TiB
// or more: a 128 TiB slab never maps on x86-64 with four-level page
// tables, whose user space is 128 TiB less a page (#1121's review).
const slabMax = 64 << 40

// slabSize is the room a slab reserves for a node of budget bytes, and
// why: twice the budget past 24 GiB, so that the records, which are kept
// within half the slab lest it fill (relimit, #776), may take what the
// budget leaves them; a fixed 48 GiB kept at most 24 GiB of records
// (#778). Only where nothing limits the room: with limit set, why a limit
// counts the slab against it (slabLimit), or with its pages locked
// (locked), whose every reservation counts against the limit on locked
// memory (#1118), it is the fixed slabBytes, and no fallback guesses what
// a limit leaves (the manager's rulings (d) on #778 and (a) on #1121). A
// budget too small to double says so first, whatever limits there are.
// The budget is compared before it doubles: a budget past 2^62 bytes, or
// below -2^62, wrapped.
func slabSize(budget int64, locked bool, limit string) (int, string) {
	switch {
	case budget <= 0:
		return slabBytes, "the fixed slab: no budget"
	case budget <= slabBytes/2:
		return slabBytes, "the fixed slab: the budget is half of it or less"
	case locked:
		return slabBytes, "the fixed slab: memory is locked (--memory-mlock), and every reservation counts against the limit on locked memory (#1118)"
	case limit != "":
		return slabBytes, "the fixed slab: " + limit
	case budget >= slabMax/2:
		return slabMax, "the most a slab reserves, for a budget of half of it or more"
	default:
		return int(2 * budget), "twice the budget"
	}
}

// slabLine is the line a node logs for the slab its store reserves for a
// budget, and why (slabSize): at start and at an install (logSlab).
func slabLine(st *store, budget int64) string {
	if budget <= 0 {
		return fmt.Sprintf("store: a slab of %d MiB with no budget", len(st.slab.mem)>>20)
	}
	return fmt.Sprintf("store: a slab of %d MiB for a budget of %d MiB, %s: its records are kept within half of it", len(st.slab.mem)>>20, budget>>20, st.slabWhy)
}

// slabFor is the room the store's slab reserves for a node of budget
// bytes, and why (slabSize): doubled past 24 GiB only where its pages are
// not locked and nothing limits the room (slabLimit), which is read only
// for a budget that could double.
func slabFor(budget int64, locked bool) (int, string) {
	limit := ""
	if budget > slabBytes/2 && !locked {
		limit = slabLimit()
	}
	return slabSize(budget, locked, limit)
}

// logSlab logs the slab a node's store reserves, and why (slabLine), at
// its start and at an install.
func logSlab(logf func(string, ...any), st *store, budget int64) {
	logf("%s", slabLine(st, budget))
}

// readAddressLimit, readDataLimit and readOvercommit read the process's
// address-space and data-size limits and the system's overcommit mode: a
// test gives its own.
var (
	readAddressLimit = func() (unix.Rlimit, error) { return getrlimit(unix.RLIMIT_AS) }
	readDataLimit    = func() (unix.Rlimit, error) { return getrlimit(unix.RLIMIT_DATA) }
	readOvercommit   = func() ([]byte, error) { return os.ReadFile("/proc/sys/vm/overcommit_memory") }
)

func getrlimit(resource int) (unix.Rlimit, error) {
	var l unix.Rlimit
	err := unix.Getrlimit(resource, &l)
	return l, err
}

// slabLimit is why a limit counts a doubled slab against it, "" if none
// does. The slab doubles only where the address-space limit (RLIMIT_AS,
// ulimit -v) and the data-size limit (RLIMIT_DATA, ulimit -d), which
// counts every private writable mapping since Linux 4.7, even with
// MAP_NORESERVE, are known unlimited, and the overcommit mode
// (vm.overcommit_memory) reads 0 or 1: strict overcommit, 2, counts every
// reservation against the commit limit (#1121's review). What cannot be
// read, or reads otherwise, counts as limited.
func slabLimit() string {
	for _, r := range []struct {
		read      func() (unix.Rlimit, error)
		set, name string
	}{
		{readAddressLimit, "an address-space limit (RLIMIT_AS, ulimit -v)", "the address-space limit (RLIMIT_AS, ulimit -v)"},
		{readDataLimit, "a data-size limit (RLIMIT_DATA, ulimit -d)", "the data-size limit (RLIMIT_DATA, ulimit -d)"},
	} {
		l, err := r.read()
		switch {
		case err != nil:
			return fmt.Sprintf("%s cannot be read: %v", r.name, err)
		case l.Cur != unix.RLIM_INFINITY:
			return fmt.Sprintf("%s of %d MiB is set", r.set, l.Cur>>20)
		}
	}
	b, err := readOvercommit()
	switch mode := strings.TrimSpace(string(b)); {
	case err != nil:
		return fmt.Sprintf("the overcommit mode (vm.overcommit_memory) cannot be read: %v", err)
	case mode == "2":
		return "strict overcommit (vm.overcommit_memory=2) counts every reservation against the commit limit"
	case mode != "0" && mode != "1":
		return fmt.Sprintf("the overcommit mode (vm.overcommit_memory) reads %q", mode)
	}
	return ""
}
