package sim

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/djosh34/tigerstore/internal/core"
	"github.com/djosh34/tigerstore/internal/simfs"
	"github.com/djosh34/tigerstore/internal/wal"
)

// disk is a process's handle on its node's simulated disk. Every call
// takes the run's lock for the call. A call never waits otherwise: the
// node's goroutines may hold its locks. Once the process died, every call
// fails.
type disk struct {
	s *Sim
	p *proc
}

// errDead is what the disk calls of a process that crashed get.
var errDead = errors.New("sim: the process crashed")

// call runs f on the disk with the lock held, then what the run does
// right after the call: a due fault, a crash at a step, or a copy of
// every disk.
func (d *disk) call(op simfs.Op, name string, f func() error) error {
	s := d.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if d.p.dead() {
		return errDead
	}
	n := d.p.n
	if s.installCrashDue && op == simfs.OpSync && isSegment(name) && n.proc == d.p && slices.ContainsFunc(n.pending, func(j pendingJob) bool { return j.install }) {
		// Every write of the log since its last sync is still unsynced.
		s.installCrashDue = false
		s.stats.InstallCrashes++
		s.tracef("node %d: crash before a sync of the log during an install", n.id)
		n.why = "the run crashed it before a sync of the log during an install"
		s.stopNode(n)
		return errDead
	}
	if s.diskFaultDue && op == simfs.OpWrite && isSegment(name) {
		// The guaranteed fault fires in this write of the log.
		s.diskFaultDue = false
		s.armDiskFault(n, 1+s.rng.IntN(2))
	}
	if err := f(); err != nil {
		return err
	}
	return s.afterCall(d.p, op, name)
}

// isSegment reports whether name is a segment of the log: main's, or
// wl's (wal/<index>.seg).
func isSegment(name string) bool {
	return strings.HasSuffix(name, ".wal") || strings.HasSuffix(name, ".seg")
}

func isCheckpoint(name string) bool { return strings.HasPrefix(name, "ckpt-") }

// isWLCheckpoint reports whether name is a file of a wl node's checkpoints:
// one, one being written, or the pointer.
func isWLCheckpoint(name string) bool { return strings.HasPrefix(name, "ckpt/") }

// afterCall notes what a disk call of p made durable, and crashes p there
// once a crash is due. The lock is held.
func (s *Sim) afterCall(p *proc, op simfs.Op, name string) error {
	n := p.n
	if n.proc != p {
		// Recovery of a process that is starting.
		return nil
	}
	switch {
	case (op == simfs.OpRemove || op == simfs.OpRename) && isSegment(name):
		// A segment cut: removed, or a ring's renamed back to a spare
		// (wl's logring.go), whose old name is the segment's.
		n.removedSegment = true
		s.stats.LogCuts++
	case op == simfs.OpSyncDir:
		for _, f := range n.ckptDone {
			s.ckptWritten(n, f)
			if slices.ContainsFunc(n.pending, func(j pendingJob) bool { return j.install }) {
				n.duringInstall = append(n.duringInstall, f)
			}
		}
		n.ckptDone = nil
		if n.removedSegment {
			n.removedSegment = false
			if s.cfg.Faults.Checkpoint && s.stats.ErasedAtRemoval == 0 {
				s.stats.ErasedAtRemoval++
				s.takeCheckpoint()
			}
		}
	}
	if s.cfg.syncFailWarmCold && op == simfs.OpWrite && isSegment(name) {
		s.wlSyncFailArm(n, name)
	}
	if s.cfg.stageCrash && op == simfs.OpWrite && isSegment(name) && s.wlStageCrash(n, name) {
		return errDead
	}
	if s.cfg.ckptCrash && op == simfs.OpWrite && isWLCheckpoint(name) && s.wlCheckpointCrash(n, name) {
		return errDead
	}
	if s.recoveryDue && !s.healed && op == simfs.OpWrite && isSegment(name) {
		// Crash between a write of the log and its sync, so that the
		// restart finds a torn tail to repair, and its recovery crashes
		// too.
		s.recoveryDue = false
		s.tracef("node %d: crash before a sync of the log", n.id)
		n.why = "the run crashed it before a sync of the log"
		s.stopNode(n)
		return errDead
	}
	step := op == simfs.OpSyncDir || op == simfs.OpRemove || (op == simfs.OpWrite || op == simfs.OpSync) && (isCheckpoint(name) || isWLCheckpoint(name))
	if step && s.stepCrashDue && !s.healed && s.rng.IntN(4) == 0 {
		s.stepCrashDue = false
		s.stats.StepCrashes++
		s.tracef("node %d: crash at a step, after %v of %s", n.id, op, name)
		n.why = fmt.Sprintf("the run crashed it after %v of %s", op, name)
		s.stopNode(n)
		return errDead
	}
	return nil
}

func (d *disk) List() (names []string, err error) {
	err = d.call(simfs.OpRead, "", func() (err error) {
		names, err = d.p.n.disk.List()
		return err
	})
	return names, err
}

func (d *disk) Usage() (int64, error) {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	return int64(d.p.n.disk.Bytes()), nil
}

func (d *disk) open(op simfs.Op, name string, open func(string) (wal.File, error)) (wal.File, error) {
	var f wal.File
	err := d.call(op, name, func() (err error) {
		f, err = open(name)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &file{d: d, f: f, name: name}, nil
}

func (d *disk) Create(name string) (wal.File, error) {
	if d.s.cfg.ckptCreateFaults && isCheckpoint(name) {
		// The creation of a checkpoint file takes 50 ms, so that the
		// checkpoint's later parts queue up for the writer meanwhile, as
		// before a creation that fails (#363). The writer holds no lock of
		// the node here.
		until := d.s.now() + 50*Millisecond
		d.s.hold(d.p, func() int64 { return until })
	}
	return d.open(simfs.OpCreate, name, d.p.n.disk.Create)
}

func (d *disk) Open(name string) (wal.File, error) {
	return d.open(simfs.OpOpen, name, d.p.n.disk.Open)
}

func (d *disk) Remove(name string) error {
	return d.call(simfs.OpRemove, name, func() error { return d.p.n.disk.Remove(name) })
}

func (d *disk) Rename(a, b string) error {
	return d.call(simfs.OpRename, a, func() error { return d.p.n.disk.Rename(a, b) })
}

// Free returns the room left on the process's disk (simfs.Disk.Free).
func (d *disk) Free() int64 {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	return d.p.n.disk.Free()
}

func (d *disk) SyncDir() error {
	return d.call(simfs.OpSyncDir, "", d.p.n.disk.SyncDir)
}

// SyncDirOf syncs directory dir alone (simfs.Disk.SyncDirOf), as a wl
// node's fsync of a directory does through simos. Without it simos took
// the whole disk's SyncDir, and every directory's sync made every name
// durable (#689's area-1 review, finding 25).
func (d *disk) SyncDirOf(dir string) error {
	return d.call(simfs.OpSyncDir, dir, func() error { return d.p.n.disk.SyncDirOf(dir) })
}

// Mkdir makes directory name (simfs.Disk.Mkdir).
func (d *disk) Mkdir(name string) error {
	return d.call(simfs.OpMkdir, name, func() error { return d.p.n.disk.Mkdir(name) })
}

// IsDir reports whether name is a directory now (simfs.Disk.IsDir).
func (d *disk) IsDir(name string) bool {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	return d.p.n.disk.IsDir(name)
}

// Dirs returns the directories made, in order (simfs.Disk.Dirs).
func (d *disk) Dirs() []string {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	return d.p.n.disk.Dirs()
}

// file is an open file of a process. It knows whether everything written
// to it is synced, so that a checkpoint closed right after its last sync
// counts as complete.
type file struct {
	d             *disk
	f             wal.File
	name          string
	dirty, synced bool
}

func (f *file) ReadAll() (b []byte, err error) {
	err = f.d.call(simfs.OpRead, f.name, func() (err error) {
		b, err = f.f.ReadAll()
		return err
	})
	return b, err
}

// Size is the file's length, a disk call as ReadAll is, which reads no
// sector (simfs.Handle.Size).
func (f *file) Size() (n int64, err error) {
	err = f.d.call(simfs.OpRead, f.name, func() (err error) {
		if s, ok := f.f.(interface{ Size() (int64, error) }); ok {
			n, err = s.Size()
			return err
		}
		b, err := f.f.ReadAll()
		n = int64(len(b))
		return err
	})
	return n, err
}

func (f *file) ReadAt(p []byte, off int64) (n int, err error) {
	if w := f.d.s.slowReads.Load(); w != nil && w.n == f.d.p.n && isSegment(f.name) {
		// A test's slow disk: the read waits, off the lock, until the
		// window ends (slowReads).
		if d := time.Until(w.until); d > 0 {
			time.Sleep(d)
		}
	}
	err = f.d.call(simfs.OpRead, f.name, func() (err error) {
		n, err = f.f.ReadAt(p, off)
		return err
	})
	return n, err
}

func (f *file) Write(p []byte) (n int, err error) {
	err = f.d.call(simfs.OpWrite, f.name, func() (err error) {
		f.dirty = true
		n, err = f.f.Write(p)
		return err
	})
	return n, err
}

func (f *file) WriteAt(p []byte, off int64) (n int, err error) {
	err = f.d.call(simfs.OpWrite, f.name, func() (err error) {
		f.dirty = true
		n, err = f.f.WriteAt(p, off)
		return err
	})
	return n, err
}

func (f *file) Truncate(size int64) error {
	return f.d.call(simfs.OpTruncate, f.name, func() error {
		f.dirty = true
		return f.f.Truncate(size)
	})
}

// Allocate allocates the file's space up to size, keeping its size
// (simfs.Handle.Allocate).
func (f *file) Allocate(size int64) error {
	a, ok := f.f.(interface{ Allocate(int64) error })
	if !ok {
		return errors.ErrUnsupported
	}
	return f.d.call(simfs.OpAllocate, f.name, func() error { return a.Allocate(size) })
}

func (f *file) Sync() error {
	if isSegment(f.name) {
		// wl's log writes are durable when they return: each is a write
		// and a sync of its segment, which takes the time beforeSync
		// gives.
		f.d.s.beforeSync(f.d.p)
	}
	return f.d.call(simfs.OpSync, f.name, func() error {
		if err := f.f.Sync(); err != nil {
			return err
		}
		f.dirty, f.synced = false, true
		return nil
	})
}

func (f *file) DropCache() error {
	return f.d.call(simfs.OpRead, f.name, f.f.DropCache)
}

func (f *file) Close() error {
	f.d.s.mu.Lock()
	defer f.d.s.mu.Unlock()
	if isCheckpoint(f.name) && f.synced && !f.dirty && !f.d.p.dead() {
		f.d.p.n.ckptDone = append(f.d.p.n.ckptDone, f.name)
	}
	return f.f.Close()
}

// ckptWritten checks that every node writes the same bytes for the
// checkpoint in file name, once it is durable. The lock is held.
func (s *Sim) ckptWritten(n *node, name string) {
	index, err := strconv.ParseUint(strings.TrimPrefix(name, "ckpt-"), 16, 64)
	if err != nil {
		s.fail("node %d wrote checkpoint file %q: %w", n.id, name, err)
		return
	}
	b := n.disk.DurableBytes(name)
	if b == nil {
		return
	}
	state, err := core.CheckpointState(b)
	if err != nil {
		s.fail("node %d wrote checkpoint %d: %w", n.id, index, err)
		return
	}
	sum := hashBytes(state)
	if c, ok := s.ckpts[index]; ok && c.sum != sum {
		s.fail("node %d and node %d wrote different checkpoints at index %d", n.id, c.node, index)
		return
	}
	s.ckpts[index] = ckptRec{sum: sum, node: n.id}
	s.stats.Checkpoints++
}
