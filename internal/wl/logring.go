package wl

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// The log ring's space (wal.go's head, #602). A log made with a ring
// formats it when its directory is made: spare segment files, each written
// in full with zeros, and then the meta file (ringMeta) that says the
// ring is there. Making segment k renames a spare into place, and a cut,
// or a start, renames the files it frees back into the pool, so the log
// only ever writes into space written before.
//
// Reuse changes what a crash leaves. A write the disk tore keeps, in the
// sectors it lost, what the space held before, not the zeros a fresh
// extent reads back as, so a lost sector no longer tells a torn write from
// damage. Two rules follow:
//   - The torn end. One sync is under way at a time, each durable before
//     the next starts, and each sync's first record (recSynced, fillMark)
//     says the log is durable up to where the sync before it ended: the
//     place that sync left zeroed after its records. A run's first sync
//     opens with a mark too, which claims the log its start read
//     (openWALRun). #977's binary wrote it last in the sync, claiming
//     where the sync started (appendSynced, markFirst). A record that does not
//     check is damage if a record further on that checks at its offset
//     says the log is durable past it; else it is where a crash tore the
//     last sync, and the log ends there (ringDamaged). Records an earlier
//     lap left do not check where the log reads them (wal.go's rule 1), so
//     they claim nothing. A log that goes idle syncs a mark alone at its
//     next tick (markIdle), so that the last sync's records are claimed
//     too; damage to them before that mark is durable, within a tick of
//     the last sync, reads as the torn last sync, and the log ends before
//     them. The simulator damages only records a mark claims.
//   - No record a crash left past the end is read again. A start writes
//     zeros over the last segment from the log's end on, and over every
//     segment after it before it goes back to the pool: those records lie
//     at offsets the log reaches again, where they would check
//     (wal.reopen). What a cut frees lies before the log's start, which
//     it never reaches again.

// ringMeta is the ring's meta file in the log's directory; its presence
// says the ring is formatted.
const ringMeta = "RING"

// ringInfo is what the meta file holds: the ring's segments, and the
// segment size it was formatted with.
type ringInfo struct {
	segs, segSize int64
}

// readRing returns the ring's meta of the log in dir, or nil when the log
// has no ring.
func readRing(sys sysEnv, dir string) (*ringInfo, error) {
	b, err := sys.readFile(filepath.Join(dir, ringMeta))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(b) != 2*8+4 || crc32.Checksum(b[:16], castagnoli) != binary.LittleEndian.Uint32(b[16:]) {
		return nil, fmt.Errorf("%w: the ring's meta file %s does not check", ErrCorruptLog, filepath.Join(dir, ringMeta))
	}
	return &ringInfo{
		segs:    int64(binary.LittleEndian.Uint64(b)),
		segSize: int64(binary.LittleEndian.Uint64(b[8:])),
	}, nil
}

// writeRing writes the ring's meta: a file of its own, renamed into
// place, and the directory synced.
func writeRing(sys sysEnv, dir string, r *ringInfo) error {
	b := binary.LittleEndian.AppendUint64(nil, uint64(r.segs))
	b = binary.LittleEndian.AppendUint64(b, uint64(r.segSize))
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	tmp := filepath.Join(dir, ringMeta+".tmp")
	if err := writeFileSynced(sys, tmp, b); err != nil {
		return err
	}
	if err := sys.rename(tmp, filepath.Join(dir, ringMeta)); err != nil {
		return err
	}
	return syncDir(sys, dir)
}

// spareExt names the ring's spare files, each by a number no other spare
// of the log ever had: the format numbers its from 0, and a spare made
// later takes the next past the highest in the directory (spareSeq). A
// segment's number does not do: one that a crash cut off is made again,
// and freed twice.
const spareExt = ".spare"

func sparePath(dir string, i int64) string {
	return filepath.Join(dir, fmt.Sprintf("%016x%s", i, spareExt))
}

// spareSeq is the number past the highest of spares.
func spareSeq(spares []string) int64 {
	var next int64
	for _, p := range spares {
		var i int64
		if _, err := fmt.Sscanf(filepath.Base(p), "%016x"+spareExt, &i); err == nil {
			next = max(next, i+1)
		}
	}
	return next
}

// listSpares returns the spare files of the log in dir.
func listSpares(sys sysEnv, dir string) ([]string, error) {
	names, err := sys.readDir(dir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, name := range names {
		if strings.HasSuffix(name, spareExt) {
			out = append(out, filepath.Join(dir, name))
		}
	}
	return out, nil
}

// hasSegments reports whether the log in dir holds any segment.
func hasSegments(sys sysEnv, dir string) (bool, error) {
	names, err := sys.readDir(dir)
	if err != nil {
		return false, err
	}
	for _, name := range names {
		if strings.HasSuffix(name, ".seg") {
			return true, nil
		}
	}
	return false, nil
}

// formatRing formats a ring of segs segments in dir, a log with no
// segment: spare files written in full with zeros, synced, and then the
// meta file. A crash before the meta leaves no ring; the next start
// formats again, over what it left.
func formatRing(sys sysEnv, dir string, segs int64) error {
	old, err := listSpares(sys, dir)
	if err != nil {
		return err
	}
	for _, p := range old {
		if err := sys.remove(p); err != nil {
			return err
		}
	}
	// The spares of a format a crash interrupted are room for this one:
	// the check comes once they are gone (TestLinearizable seed 598 on
	// #752), and before anything of the ring is written.
	if err := ringFits(sys, dir, segs); err != nil {
		return err
	}
	zeros, err := mmapBytes(int(min(segSize, 4<<20)))
	if err != nil {
		return err
	}
	// Given back once the ring is formatted, or its format failed (#1124).
	defer func() { _ = unixMunmap(zeros) }()
	for i := range segs {
		if err := writeZeros(sys, sparePath(dir, i), 0, zeros, true); err != nil {
			return err
		}
	}
	if err := syncDir(sys, dir); err != nil {
		return err
	}
	return writeRing(sys, dir, &ringInfo{segs: segs, segSize: segSize})
}

// writeZeros writes zeros into the file at path from offset from to
// segSize, through zeros, a block-aligned buffer of them, durably;
// create makes the file.
func writeZeros(sys sysEnv, path string, from int64, zeros []byte, create bool) error {
	if create {
		fd, err := sys.open(path, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		_ = sysClose(fd)
	}
	fd, err := sys.openDirect(path)
	if err != nil {
		return err
	}
	defer func() { _ = sysClose(fd) }()
	for off := from; off < segSize; {
		n, err := sysPwrite(fd, zeros[:min(int64(len(zeros)), segSize-off)], off)
		if err != nil {
			return fmt.Errorf("write zeros to %s at %d: %w", path, off, err)
		}
		off += int64(n)
	}
	return sys.sync(fdFile(fd))
}

// ringMinSegs is the fewest segments a ring sized from a budget or the
// quota holds: one written, two the maker holds ahead, the reserve
// (ringReserve) and room to go low (ringLow) before it is short. A ring
// of fewer would be low from its first write (#751's review). The log
// itself works with four (ringSegs), as the model's rings do.
const ringMinSegs = 8

// ringSegs is how many segments a ring of size bytes holds, at least
// ringMinSegs. Only a ring sized from the quota is ever rounded up to
// them: the quota bounds the store's values, not the disk. A disk budget
// or a ring size too small for them is refused at start (Config.check),
// so that the ring never takes more than the budget (#751's review).
func ringSegs(size int64) int64 {
	if size <= 0 {
		return 0
	}
	return max(size/segSize, 4)
}

// appendSynced appends the sync's last record, as #977's binary did
// (markFirst false): the log is durable before the sync's start, done (the
// head of this file). A stage too full for it leaves it out, and the sync
// claims nothing; it reports whether it appended it. Only the loop calls
// it.
func (w *wal) appendSynced() bool {
	done := w.done.Load()
	b := markAt(w.off, done)
	if w.off+int64(len(b))-done > w.stageLen-block {
		return false
	}
	w.claimed = done
	for v := b[:]; len(v) > 0; {
		pos := w.off & (w.stageLen - 1)
		k := copy(w.stage[pos:], v)
		v = v[k:]
		w.off += int64(k)
	}
	if tail := w.off % block; tail != 0 {
		pos := w.off & (w.stageLen - 1)
		clear(w.stage[pos : pos+block-tail])
	}
	return true
}

// markAt is a sync's mark at log offset at that says the log is durable
// before claim.
func markAt(at, claim int64) [markLen]byte {
	var b [markLen]byte
	binary.LittleEndian.PutUint32(b[4:], 8)
	b[8] = recSynced
	binary.LittleEndian.PutUint64(b[recHead:], uint64(claim))
	binary.LittleEndian.PutUint32(b[:], crc32.Update(recSeed(at), castagnoli, b[4:]))
	return b
}

// markFirst has each sync's mark go first in the next sync (fillMark): a
// record a sync completed is claimed within a stage of it, where a mark
// last in the next sync claimed it within two (#915). A test sets it
// false to write a ring as #977's binary did.
var markFirst = true

// reserveMark reserves, after the records of the sync in flight, its
// mark's place, zeroed (hole): the next sync writes the mark there first
// (fillMark). The stage keeps room for it (markRoom). Only the loop calls
// it.
func (w *wal) reserveMark() {
	if w.off+markLen-w.done.Load() > w.stageLen-block {
		return
	}
	w.hole = w.off
	w.putStage(make([]byte, markLen))
}

// fillMark writes the mark of the last sync, which is durable now, into
// its place (hole): the log is durable before it. Only the loop calls it,
// with no sync in flight.
func (w *wal) fillMark() {
	if w.hole < 0 {
		return
	}
	b := markAt(w.hole, w.hole)
	for i, v := w.hole, b[:]; len(v) > 0; {
		pos := i & (w.stageLen - 1)
		k := copy(w.stage[pos:], v)
		v, i = v[k:], i+int64(k)
	}
	w.claimed = w.hole
	w.hole = -1
}

// dataOff is where the log's records end: its end but for a mark that
// waits for the next sync (hole).
func (w *wal) dataOff() int64 {
	if w.hole >= 0 && w.off == w.hole+markLen {
		return w.hole
	}
	return w.off
}

// putStage appends b to the stage, and zeroes the rest of its block.
func (w *wal) putStage(b []byte) {
	for v := b; len(v) > 0; {
		pos := w.off & (w.stageLen - 1)
		k := copy(w.stage[pos:], v)
		v = v[k:]
		w.off += int64(k)
	}
	if tail := w.off % block; tail != 0 {
		pos := w.off & (w.stageLen - 1)
		clear(w.stage[pos : pos+block-tail])
	}
}

// markIdle syncs a mark alone once a ring's log has gone idle: nothing
// waits for a sync, none started for half a tick, and the last sync's
// records are durable but no mark claims them. Until one does, damage to
// them reads as a crash's torn sync, and a start would cut them, though
// they were durable: on seed 7 of TestSeeds a flipped hard state, the
// last sync's, was cut, and the node's vote with it (#751's CI). A node
// that syncs more often than that, a busy follower's too, has the next
// sync's mark claim them, and syncs no mark alone; the mark leaves the
// sync gap's measures (lastKick, lastBytes) as they were (#751's
// re-check). The loop calls it at its tick.
func (w *wal) markIdle(now time.Time) {
	if w.ring == nil || w.inflight || len(w.pending) > 0 || now.Sub(w.lastKick) < tickEvery/2 ||
		w.claimed >= w.dataEnd && w.hole < 0 || w.done.Load() < w.dataEnd {
		return
	}
	switch {
	case w.hole >= 0:
		// The last sync's mark, written first with no sync after it.
		w.fillMark()
	case !w.appendSynced():
		return
	}
	w.stats.syncs++
	w.stats.marks++
	w.want.Store(w.off)
	// The mark's sync takes what a sync deferred waited for, a leader's
	// commits skipped (kick): that one ends here, or the loop would wake
	// for it at once until this sync ends, and under gosim never block.
	w.skippedAt, w.deferred = time.Time{}, false
	w.inflight = true
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], 1)
	_, _ = sysWrite(w.kickFD, b[:])
}

// claimsPast reports whether b, the log's bytes at offset at, holds a
// sync's mark (recSynced) that checks at its offset and says the log is
// durable past off.
func claimsPast(b []byte, at, off int64) bool {
	for i := 0; i+recHead+8 <= len(b); i++ {
		r := b[i:]
		if r[8] != recSynced || !checks(r, at+int64(i)) {
			continue
		}
		if int64(binary.LittleEndian.Uint64(r[recHead:])) > off {
			return true
		}
	}
	return false
}

// markLen is the length of a sync's mark (appendSynced).
const markLen = recHead + 8

// markRoom is the room a write keeps in the stage for its sync's mark:
// markLen. A test sets it to 0 to write a ring as a binary before #915's
// did, whose syncs left the mark out of a stage too full for it.
var markRoom int64 = markLen

// ringBound is how far past a record that does not check a start reads
// a ring for a mark that claims past it: one stage from oneStage on, where
// each sync's mark went first in the next sync (markFirst), two from
// twoStages on, where it went last (#977's binary), and to the ring's end
// before, where a binary before #915's may have left it out (marked).
type ringBound struct{ twoStages, oneStage int64 }

// fullScan reads a ring to its end.
var fullScan = ringBound{math.MaxInt64, math.MaxInt64}

// limit is where the check of a record at off stops: the helper writes one
// sync at a time, of a stage at most, each durable before the next starts.
// A mark first in the next sync, which claims the sync before it, lies
// right after that sync's records; last in it, a stage further on.
func (b ringBound) limit(off int64) int64 {
	switch {
	case off >= b.oneStage:
		return off + maxStage() + markLen
	case off >= b.twoStages:
		return off + 2*maxStage() + markLen
	}
	return math.MaxInt64
}

// ringDamaged is damaged for a ring's log: the error of b, the log's bytes
// at offset off on, whose first record does not check, read from segment k
// up to at, where seg goes on (none past b when k is math.MaxInt64-1). It
// is nil unless a sync's mark further on says the log is durable past
// off: then a crash cannot have torn it, and the log is damaged (the head
// of this file). The rest of segment k and the segments after it are read
// a chunk at a time into chunk (#915), up to bounded's limit past off
// (ringBound): a crash leaves nothing durable a stage past a record it
// tore, and a record that completed is claimed by the next sync's mark.
func ringDamaged(sys sysEnv, dir string, k, off int64, bounded ringBound, b []byte, seg *segFile, at int64, chunk []byte) error {
	if claimsPast(b, off, off) {
		return fmt.Errorf("%w: the record at log offset %d does not check, and a later sync says the log is durable past it", ErrCorruptLog, off)
	}
	if k == math.MaxInt64-1 {
		return nil
	}
	// A mark may lie across the end of a chunk or a segment: each is read
	// with the last bytes before it, as many as a mark's but one (#751's
	// review).
	const carry = recHead + 8 - 1
	tail, end := slices.Clone(b[max(0, len(b)-carry):]), off+int64(len(b))
	found, limit := false, bounded.limit(off)
	check := func(p []byte, pAt int64) bool {
		if pAt >= limit {
			return false
		}
		if end == pAt {
			// The seam: a mark that starts in the tail before p.
			seam := append(slices.Clip(tail), p[:min(len(p), carry)]...)
			found = claimsPast(seam, pAt-int64(len(tail)), off)
		}
		found = found || claimsPast(p, pAt, off)
		if len(p) >= carry {
			tail = append(tail[:0], p[len(p)-carry:]...)
		} else {
			tail = append(tail, p...)[max(0, len(tail)+len(p)-carry):]
		}
		end = pAt + int64(len(p))
		return !found
	}
	base := k * segSize
	if err := seg.chunksTo(at, limit-base, chunk, func(p []byte, pAt int64) bool { return check(p, base+pAt) }); err != nil || found {
		if found {
			return fmt.Errorf("%w: the record at log offset %d does not check, and a later sync says the log is durable past it", ErrCorruptLog, off)
		}
		return err
	}
	for k++; k*segSize < limit; k++ {
		next, err := openSeg(sys, dir, k)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		base := k * segSize
		err = next.chunksTo(0, limit-base, chunk, func(p []byte, pAt int64) bool { return check(p, base+pAt) })
		if cerr := next.close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
		if found {
			return fmt.Errorf("%w: the record at log offset %d does not check, and a later segment's sync says the log is durable past it", ErrCorruptLog, off)
		}
	}
	return nil
}

// logRing is the size of the log's ring for cfg: LogRing if set, else
// half the disk budget, else the quota (#602's ruling); 0, a log with no
// ring, when the quota is off. A quota's ring is the quota's size, as a
// user who sets a quota expects to store that much; one the disk cannot
// hold is refused at start (ringFits).
func logRing(cfg *Config) int64 {
	switch {
	case cfg.LogRing != 0:
		return max(cfg.LogRing, 0)
	case cfg.DiskBudget > 0:
		return cfg.DiskBudget / 2
	case cfg.QuotaBackendBytes < 0:
		return 0
	}
	return max(cmp.Or(cfg.QuotaBackendBytes, defaultQuota), ringMinSegs*segSize)
}

// ringFits refuses a ring of segs segments that the free space of the
// file system dir is on cannot hold, before anything of it is written:
// a node never fails partway through its format (#602's ruling on #752).
// A quota of 2^63-1, as past-ram ran with, sizes such a ring.
func ringFits(sys sysEnv, dir string, segs int64) error {
	free, err := sys.freeSpace(dir)
	if err != nil {
		return err
	}
	if size := segs * segSize; segs > free/segSize {
		return fmt.Errorf("%w: the log's ring of %d bytes does not fit the %d bytes free on its disk; set --disk-budget-bytes, of which the ring takes half", errConfig, size, free)
	}
	return nil
}

// ringReserve is how many spare segments a ring keeps for the writes that
// free space, deletes, compactions and alarms, once it refuses the rest
// (ringShort): two, and a sixteenth of a large ring.
func ringReserve(segs int64) int64 { return max(2, segs/16) }

// ringFree is how many of the ring's segments the log does not hold: all
// but those from the cut (rbase) to the one its end is in. The segments
// the maker made ahead, and those cut and not yet back in the pool, are
// free: the log has not reached them, or let them go (#751's review).
// Only the loop calls it.
func (w *wal) ringFree() int64 {
	return w.ring.segs - (w.off/segSize - w.rbase + 1)
}

// ringLow reports whether the ring's free segments ran low: a checkpoint
// is due (ringDue), and its cut takes in what the store names before it,
// so that the segments go back to the pool (cutPoint). Only the loop
// calls it; a node with no log, as checkpoint tests make, has no ring.
func (w *wal) ringLow() bool {
	return w != nil && w.ring != nil && (w.ringFree() <= ringReserve(w.ring.segs)+max(1, w.ring.segs/8) || w.wanted > w.ringRoom())
}

// ringRoom is how many bytes the log can take before it waits for a
// segment the cut gives back: what the ring's free segments hold, its
// reserve too, and the rest of the segment the log's end is in.
func (w *wal) ringRoom() int64 {
	return w.ringFree()*segSize + segSize - w.off%segSize
}

// ringBytes is the size of the node's log ring, which it announces
// (member.ring): 0 for a log with none.
func (n *node) ringBytes() int64 {
	if w := n.wal; w != nil && w.ring != nil {
		return w.ring.segs * w.ring.segSize
	}
	return 0
}

// writeRoom is how many bytes the log can take of new writes: its own
// ring's room (ringRoom), and no more than the smallest ring a member
// announced holds. Every member's ring holds two requests at the limit
// (ringTakes), no more; a leader whose ring is larger took a third
// while none committed, as before it noticed it had lost its quorum,
// and, elected again with a follower of a small ring alone, could never
// commit them: the follower dropped the append for good, as it cannot
// cut past an entry that is not committed (#1100). A follower's cut
// reaches the segment its last committed entry starts in at best, so
// what the log holds from the leader's own last committed entry on,
// with that segment, must fit the smallest ring. Rings of one size, as
// every member's should be, take this path never: the node's own room is
// the least.
func (n *node) writeRoom() int64 {
	room, own := n.wal.ringRoom(), n.ringBytes()
	least := own
	for i := range n.members {
		if r := n.members[i].ring; r > 0 && r < least {
			least = r
		}
	}
	if least == own {
		return room
	}
	// From the last committed entry the storage holds, or all it holds.
	from := n.storage.offOf(n.rn.BasicStatus().GetCommit())
	if from < 0 {
		from = n.storage.firstRecord(n.wal.off)
	}
	return min(room, least-segSize-(n.wal.off-from))
}

// ringRecordSlack bounds what the log adds to a request's bytes in its
// entry: the op's own framing within the batch (#814).
const ringRecordSlack = 64

// nudgeRing proposes an empty entry when this node refused a write for
// want of room in its ring and no checkpoint can free it: it applied every
// entry it has, and its newest checkpoint is at the last, so none is due
// (ringDue), and a client that sends only writes the ring has no room for
// was refused for good. The empty entry applies, a checkpoint is due past
// it, and its cut gives the ring's room back (#814). A follower's goes to
// its leader, as any proposal, and comes back in the leader's append: a
// leader of a release before this one takes it as any empty entry.
//
// One is in flight at a time: Raft's storage holds the entry only once
// Raft hands it out, so writes refused before then in the same turn, or
// before a follower's comes back in its leader's append, propose none
// (nudgedAt, the apply it waits for).
func (n *node) nudgeRing() {
	if n.lead == 0 || n.ckpt != nil || n.ringDue() || n.storage.lastIndex() != n.applied {
		return
	}
	if n.nudgedAt == n.applied+1 && n.now.Sub(n.nudgedWhen) < requestTimeout {
		return
	}
	if n.rn.Propose(nil) == nil {
		// One lost, as in a leader change or a follower's leader dropping
		// it, goes again once a request would have timed out.
		n.nudgedAt, n.nudgedWhen = n.applied+1, n.now
		n.stats.ringNudges++
	}
}

// ringTaken is the log bytes the ring must still hold besides a new write:
// the writes taken since Raft last handed the log an append (ringPledged),
// the appends that wait for the stage, and appendMargin for the records
// that are not a write's own, as each append's hard state and the writes
// no room check takes in (deletes, keepalives, revokes).
func (n *node) ringTaken() int64 {
	return n.ringPledged + n.wal.waitingBytes() + appendMargin
}

// ringShort reports whether the ring holds no more than its reserve: the
// node refuses writes as over the quota, and raises NOSPACE, as etcd does
// (alarm.go).
func (w *wal) ringShort() bool {
	return w.ring != nil && w.ringFree() < ringReserve(w.ring.segs)
}

// ringDue reports whether a checkpoint is due for the ring's sake: it ran
// low, and a checkpoint can be made that lets the cut reach further. A
// checkpoint's cut reaches the start of the checkpoint before it
// (cutPoint), so the next one helps once the node applied entries past
// the newest. It also helps at the newest's own index if its cut left
// the ring low and forcing the cut to its start frees a segment (#815).
// That checkpoint takes in the values before its cut (startCkpt). Once
// it has, another at the same index can free nothing more: a ring that
// stays low must not checkpoint on end for nothing (#751's review).
func (n *node) ringDue() bool {
	if !n.wal.ringLow() {
		return false
	}
	snap := n.storage.snap
	if snap == nil || n.applied > snap.GetMetadata().GetIndex() {
		return true
	}
	unit := cmp.Or(ckptCutUnit, segSize)
	cut := n.ckptFrom / unit * unit
	return n.applied == snap.GetMetadata().GetIndex() && cut/segSize > max(n.ckptCut/segSize, n.wal.rbase)
}

// cutLog lets the log's tail go once a checkpoint is durable or an entry
// applied: while a ring is low, Raft's storage drops what the newest
// checkpoint holds, and the log is cut up to the checkpoint's cut and what
// Raft's storage still holds. A checkpoint that finishes while writes are
// refused frees its segments at once, not at the next apply (#751's
// review).
func (n *node) cutLog() {
	s := n.storage
	if s.snap == nil {
		return
	}
	if n.wal.ringLow() {
		// The ring needs the space more than a follower that lags needs
		// the entries: that one gets the checkpoint as a snapshot, and
		// the cut may reach the checkpoint (logring.go).
		s.compact(min(n.applied, s.snap.GetMetadata().GetIndex(), n.snapKeep()))
	}
	if !ringHoldCut.Load() {
		n.removeAll(n.wal.cut(min(n.ckptCut, s.firstRecord(n.wal.off))))
	}
}

// SetSegmentSize sets the size of the log's segments for the process, as
// --unsafe-segment-bytes asks: for tests only, such as real-process chaos,
// whose small disks hold no ring of 64 MiB segments. It is called before
// any node runs; a data directory keeps the size it was made with.
func SetSegmentSize(n int64) error {
	if n <= 0 || n%block != 0 {
		return fmt.Errorf("%w: a segment of %d bytes: it must be a positive multiple of %d", errConfig, n, block)
	}
	segSize = n
	return nil
}

// ringHoldCut keeps the log's cut where it is, for the test of a full ring
// (TestAFullLogRingRaisesNOSPACE): the state of a ring whose log no
// checkpoint can free.
var ringHoldCut atomic.Bool

// ckptHold keeps a running checkpoint from going on, for the test of a
// short ring (TestAShortLogRingFreesWhenACheckpointEnds): the ring fills
// while every write is refused, until it ends.
var ckptHold atomic.Bool

// testAdmit, if set, sees each put, Txn, delete, compaction and lease write a
// node takes from a client, on its loop, before the ring and the alarms
// judge it, and each MemberPromote a follower forwards: what the node
// held then (TestAPutAfterADisarmIsTakenByAFollowerThatLags,
// TestAForwardedPromotionIsCheckedOnTheLeader).
var testAdmit atomic.Pointer[func(n *node, kind uint8, msg []byte)]

// ringRefuses refuses a write of stream s the log's ring has no room for,
// and reports whether it did. While the ring is short (ringShort) it
// refuses a put, a lease grant, or a Txn that puts: while a checkpoint
// runs or is due, whose cut gives segments back, the node is too busy for
// it, as etcd answers past its apply gap; with nothing left to free, it
// raises NOSPACE, as a full disk does to etcd (#602's ruling), and answers
// NOSPACE while the alarm is up, as etcd does. Deletes and compactions,
// which free space, pass, within the ring's reserve.
//
// Every write, a delete too, is refused as too many requests when its log
// bytes, with what the ring must still hold besides (ringTaken), pass the
// ring's room: it would wait for a segment the cut gives back, and the
// cut waits for a checkpoint that needs an apply behind it; it waited for
// good, and its client timed out (#814). The room it wants makes the ring
// low (ringLow), so that the next checkpoint the node can make cuts past
// what the log keeps for a follower that lags, which then takes a
// snapshot; a smaller write that fits goes on, and its apply lets that
// checkpoint be made, or, with none, the node proposes an empty entry
// (nudgeRing). A write that fits but takes the reserve goes on, as before:
// then the ring is short.
func (n *node) ringRefuses(c *client, s *stream, msg []byte) bool {
	w := n.wal
	if w.ring == nil {
		return false
	}
	puts := false
	switch s.kind {
	case kPut, kLeaseGrant:
		puts = true
	case kTxn:
		puts = txnCost(msg) != 0
	}
	n.releaseSnapKeep()
	if puts && w.ringShort() {
		if err := n.alarmRefusal(s.kind, msg); err != nil {
			n.reject(c, s, err)
			return true
		}
		if (n.ckpt != nil || n.ringDue()) && !n.noSpaceRaised() {
			n.toldBusy(busyRing, s.kind, msg)
			n.reject(c, s, errTooManyRequests)
			return true
		}
		n.refuseNoSpace(c, s)
		return true
	}
	need := int64(len(msg)) + walEntHdr + ringRecordSlack + n.callerBytes(c, s)
	if need+n.ringTaken() <= n.writeRoom() {
		// The write's batch first, which its pledge goes with: charged to
		// the batch before, its room was given back with that batch's,
		// dropped by the leader, while it was still owed (#827's re-check).
		n.batchApart(s.kind, msg, n.writeBytes(c, s, msg))
		n.ringPledged += need
		n.batchPledge += need
		w.wanted = 0
		return false
	}
	// The room the write needs, with what the ring holds besides, is what
	// it wants: the ring is low until it has that, so that a checkpoint
	// can be due (ringDue).
	if err := n.alarmRefusal(s.kind, msg); err != nil {
		// A write the alarm forbids wants no room: it is never taken.
		n.reject(c, s, err)
		return true
	}
	w.wanted = max(w.wanted, need+n.ringTaken())
	n.nudgeRing()
	n.toldBusy(busyRing, s.kind, msg)
	n.reject(c, s, errTooManyRequests)
	return true
}

// batchApart proposes the open batch first, so that a write of kind,
// whose ops add k bytes, goes into a new one, in two cases. A write that
// the alarms up forbid is kept out of a batch of writes they allow, and
// the other way round: a leader whose ring is short drops a follower's
// batch whole if it puts (leaderDrops), so a delete, a compaction or the
// alarm's disarm in a batch with a put was refused with it, as busy, and a
// cluster whose clients keep putting through a follower freed no space
// for good (#827's review). A node that refused such puts itself before
// the log kept them apart, at the cost of #825. And a batch grows to
// requestLimit at most, past which the write goes into the next: one
// entry of a turn's writes, uncapped, could pass what the ring holds and
// what a peer's message is sized for (#816). Called before the write's
// ops are added.
func (n *node) batchApart(kind uint8, msg []byte, k int) {
	err := n.alarmRefusal(kind, msg)
	if n.batch != nil && ((err != nil) != (n.batchAlarm != nil) || len(n.batch)+k > n.requestLimit()) {
		n.proposeBatch(n.now)
	}
	if n.batch == nil {
		n.batchAlarm = err
	}
}

// alarmRefusal is the error a write of kind that this node refuses anyway,
// before the log takes it, gets in place of too many requests while an
// alarm forbids it (alarmGate): NOSPACE or CORRUPT, as etcd answers it,
// and not as busy for good (#818's review). A write that goes to the log
// is never refused by the node's own view of the alarms, which is only
// what it applied: a put sent once AlarmDisarm answered comes after the
// disarm in the log, and the apply takes it, as etcd's capped applier
// does, on a node that had not applied the disarm yet too (#825).
func (n *node) alarmRefusal(kind uint8, msg []byte) error {
	if !n.noSpace && !n.corrupt {
		return nil
	}
	return n.alarmGate(kind, msg)
}

// requestLimit is the largest request this node takes, and the most a
// batch grows to (batchApart): --max-request-bytes (Config.MaxRequestBytes,
// requestBytes), etcd's 1.5 MiB by default. A request larger is refused at
// once as too large, as etcd refuses one. Every member's ring takes it
// (RingRequestLimit), or the member is refused at start (ringTakes), so
// the largest entry fits every member's ring once a cut gave back the rest
// of it. The limit is the cluster's when every member is given the same, as
// etcd's is. It was half the node's own ring, so a node whose ring was
// larger than a follower's took an entry the follower could never hold,
// and the follower stayed behind for good (#949).
func (n *node) requestLimit() int { return n.requestBytes() }

// ErrRingTooSmall is a log ring too small for the request limit
// (ringTakes).
var ErrRingTooSmall = errors.New("the log's ring is too small for the request limit")

// RingRequestLimit is the largest request limit a log ring of ring bytes
// takes, with segments of the size this build writes: two entries at the
// limit, each with its framing (walEntHdr, ringRecordSlack), a segment, and
// the margin a follower keeps past its appends (appendMargin). After an
// entry at the limit is checkpointed, a follower's cut can only reach the
// segment that entry starts in, so that segment, the entry and the next
// one, with the margin, must fit; with half the ring, a follower's ring
// smaller than its leader's dropped the next for good (#1018's review).
// It is 0 or less for a ring too small for any request.
func RingRequestLimit(ring int64) int {
	return int((ring-segSize-appendMargin)/2 - walEntHdr - ringRecordSlack)
}

// ringTakes refuses a log ring of ring bytes too small for requests of
// limit bytes (RingRequestLimit): a node with it would hold no entry its
// peers take (#949). A limit of 0 takes no client write, and any ring.
func ringTakes(ring int64, limit int) error {
	if most := RingRequestLimit(ring); limit > max(most, 0) {
		return fmt.Errorf("%w: %w: a log ring of %d bytes is too small for requests of up to %d bytes, which it must hold two of with their framing, a segment and a follower's margin; set --max-request-bytes to at most %d, the same on every member", errConfig, ErrRingTooSmall, ring, limit, max(most, 0))
	}
	return nil
}

// memberChangeRoom is the most a membership change's entry may take in a
// ring of segs segments of size bytes: half of what the ring holds past
// its reserve, less a segment. A change pledges no room in the ring
// (ringRefuses passes it by), and the cut cannot pass a change's entry
// before a checkpoint past its apply, so the ring must hold two back to
// back, with the segment the first starts in, outside its reserve. At
// half the ring, a second change right after a first waited for a
// segment only its own apply could free: its client timed out, the
// change never applied, and later writes failed (#1090).
func memberChangeRoom(segs, size int64) int64 {
	return (segs-ringReserve(segs))*size/2 - size
}

// ringLimit is limit, or what the log's ring takes of a membership
// change (memberChangeRoom) when that is less: the bound of one
// (rawLimit), which takes no --max-request-bytes.
func (n *node) ringLimit(limit int) int {
	if w := n.wal; w != nil && w.ring != nil {
		return int(min(int64(limit), memberChangeRoom(w.ring.segs, w.ring.segSize)))
	}
	return limit
}

// rawLimit is the most a raw write of kind may take. A membership change
// takes what wl's buffers and peer frames do, not --max-request-bytes:
// etcd proposes it through ProposeConfChange, which its MaxRequestBytes
// check leaves out (#968's re-check).
func (n *node) rawLimit(kind uint8) int {
	switch kind {
	case kMemberAdd, kMemberRemove, kMemberUpdate, kMemberPromote:
		return n.ringLimit(maxRequestBytes)
	}
	return n.requestLimit()
}

// rawHeader is the header a raw write of s is sized with: an Alarm's is
// the caller's, as etcd proposes it; a member change, a ConfChange,
// carries none, so the caller's name adds nothing to it (#988's review).
func (n *node) rawHeader(c *client, s *stream) int {
	if s.kind == kAlarm {
		return n.headerBytes(c, s)
	}
	return 0
}

// txnOps is the most operations a Txn may have: --max-txn-ops.
func (n *node) txnOps() int {
	if n.limitsSet {
		return n.maxTxnOps
	}
	return cmp.Or(n.maxTxnOps, maxTxnOps)
}

// requestBytes is --max-request-bytes, 0 included when set (#968's
// review): etcd refuses every write past it then.
func (n *node) requestBytes() int {
	if n.limitsSet {
		return n.maxRequest
	}
	return cmp.Or(n.maxRequest, maxRequestBytes)
}

// msgLimit is the largest gRPC message a client may send: the request
// limit of --max-request-bytes and gRPC's overhead, as etcd's server
// takes.
func (n *node) msgLimit() int { return n.requestBytes() + grpcOverhead }

// writeBytes is what a client's write of stream s adds to the batch: its
// op, and its caller op while auth is on.
func (n *node) writeBytes(c *client, s *stream, msg []byte) int {
	return opHdr + len(msg) + int(n.callerBytes(c, s))
}

// callerBytes is what the caller op addCaller adds to the batch for the
// write of stream s, while auth is on.
func (n *node) callerBytes(c *client, s *stream) int64 {
	if !n.auth.enabled {
		return 0
	}
	ai, _, _ := n.identify(c, s)
	return opHdr + binary.MaxVarintLen64 + int64(len(ai.user))
}

// ckptEvery is the log written after the newest checkpoint before the
// next: ckptLog, and at most a quarter of the log's ring. A cut reaches
// only the checkpoint before's place in the log, so a ring holds about
// two checkpoints' log; checkpoints a quarter of it apart keep its tail
// going back to the pool as the log grows.
func (n *node) ckptEvery() int64 {
	if r := n.wal.ring; r != nil {
		return min(n.ckptLog, r.segs*r.segSize/4)
	}
	return n.ckptLog
}

// markedFile, in a ring's directory, says from where on in the log every
// sync carries its mark (#915): this binary's writes, which keep room in
// the stage for it. A binary before #915's left the mark out of a sync
// whose stage was too full for it, any number of syncs in a row, so that
// the mark that claims a record could lie anywhere further on; it knows
// nothing of the file, and leaves it as it was. Each start writes the
// file with its run, durably before it writes the log. A start whose
// run follows the file's directly knows that only this binary wrote the
// log since: every start of every binary counts its run durably before it
// opens the log (nextRun), one of a binary before #915's too. The file
// keeps its offsets from start to start so, and a ring's end is checked
// within a stage from where this binary wrote it on, two where #977's did
// (ringBound): once this binary has written a lap of the ring, a stage
// everywhere. Keeping the earliest offsets is safe only because each run's
// first sync opens with a mark that claims the log its start read: a stop
// before the sync that writes the mark claiming a run's last records,
// a crash or a clean close, leaves the next start's
// log ending at that mark's place, and the next run's first mark goes
// there, within a stage of them. With the mark last in the sync, as in
// #977's binary, it could lie further on, and #977 bounded each start from
// its own end instead (#977's review). Any other start, a run of an older
// binary between, writes the log's end there, and the start checks the
// ring's end to the ring's end, as before #915.
const markedFile = "marked"

// The marked file is of two versions, told apart by their length. The
// first, #977's binary's (markedV1), holds the offset from which binaries
// that kept a mark in every sync wrote the log, and the run that wrote the
// file; the second (markedV2), this binary's, holds besides the offset
// from which binaries that write it first in the next sync wrote it.
// #977's binary takes the second version for a file that does not check,
// and reads its ring to its end: a roll back to it stays safe.
const (
	markedV1 = 2*8 + 4
	markedV2 = 3*8 + 4
)

// readMarked returns how far a start of run checks the log in dir past a
// record that does not check (ringBound): fullScan if the marked file is
// not the run before's, or is missing or does not check. A file of
// #977's binary bounds the log from its offset on by two stages.
func readMarked(sys sysEnv, dir string, run uint64) (ringBound, error) {
	b, err := sys.readFile(filepath.Join(dir, markedFile))
	if errors.Is(err, os.ErrNotExist) {
		return fullScan, nil
	}
	if err != nil {
		// Not an absence: the start fails, as readRing's does (#977's
		// review), and does not write over a file it could not read.
		return ringBound{}, err
	}
	if len(b) != markedV1 && len(b) != markedV2 ||
		crc32.Checksum(b[:len(b)-4], castagnoli) != binary.LittleEndian.Uint32(b[len(b)-4:]) {
		return fullScan, nil
	}
	two, was := int64(binary.LittleEndian.Uint64(b)), binary.LittleEndian.Uint64(b[len(b)-12:])
	one := int64(math.MaxInt64)
	if len(b) == markedV2 {
		one = int64(binary.LittleEndian.Uint64(b[8:]))
	}
	if was+1 != run || two < 0 || one < two {
		return fullScan, nil
	}
	return ringBound{two, one}, nil
}

// writeMarked writes the marked file of the log in dir, of the second
// version: from bound's offsets on, run and the runs before it since
// wrote the log. It is renamed into place, and the directory synced.
func writeMarked(sys sysEnv, dir string, bound ringBound, run uint64) error {
	b := binary.LittleEndian.AppendUint64(nil, uint64(bound.twoStages))
	b = binary.LittleEndian.AppendUint64(b, uint64(bound.oneStage))
	b = binary.LittleEndian.AppendUint64(b, run)
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	path := filepath.Join(dir, markedFile)
	if err := writeFileSynced(sys, path+".tmp", b); err != nil {
		return err
	}
	if err := sys.rename(path+".tmp", path); err != nil {
		return err
	}
	return syncDir(sys, dir)
}
