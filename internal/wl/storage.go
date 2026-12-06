package wl

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// logStorage is Raft's storage. It keeps each entry's term, type and
// place in the log in memory, and the entry itself while a ring holds its
// data. Once the ring lets that data go, the entry is built again from
// the log whenever Raft asks for it. Only the loop uses it.
type logStorage struct {
	hs *pb.HardState
	cs *pb.ConfState

	// The entry before the first one held, as a snapshot names it.
	snapIndex, snapTerm uint64
	// snap is the newest checkpoint, which a follower that lags gets; the
	// storage never drops an entry after it.
	snap *pb.Snapshot
	ents []storedEnt // from snapIndex+1 on
	// held is the data bytes of the entries the storage holds itself;
	// trim keeps it within heldMax (sizes.held).
	held, heldMax int64
	// trimmed: every entry before this index holds no data.
	trimmed uint64

	log logReader

	// confIndex is the newest membership change applied. A checkpoint
	// before it lacks a member that change added, whose Raft drops the
	// snapshot: the storage asks for a new checkpoint (wantCkpt) and has
	// none to give until then.
	confIndex uint64
	wantCkpt  bool

	// failed is why an entry could not be read back from the log. Raft
	// stops its process on any error of its storage, so Entries gives it
	// the entry without its data instead, and the loop stops on failed
	// before it uses anything Raft made of it (node.ready).
	failed error

	// away are the let-go entries Raft asked for whose records the page
	// cache lacks; the loop reads them off it (node.fetchEntries), those
	// in fetching under way, fetchingBytes of data reserved for them.
	// fetched are the entries read, kept for Raft's next ask: fetchedBytes
	// of their data. The two stay within fetchedMax together, and trim
	// counts both in what it keeps within heldMax (#704, #976's review).
	// raftApplied is Raft's own applied index (node.raftApplied), nil for
	// none. Only entries up to it are read with noWait: Raft reads those
	// but for a follower's append, which takes a short answer. Its scan of
	// the unapplied entries for a membership change panics on one, and
	// both a start, which lets go of the log's entries before it applies
	// them (gosim's TestLeaseFreeForkTrace), and an apply that waits for
	// its commit's sync or a removal of the node's own, which applied the
	// entries before it without telling Raft (#976's review), let go of
	// entries past it. noWaitTo is it, asked once an Entries call.
	raftApplied func() uint64
	noWaitTo    struct {
		index uint64
		known bool
	}
	away          []uint64
	fetching      map[uint64]bool
	fetchingBytes int64
	// served are the entries a fetch reads that Raft got meanwhile, read
	// back on the loop from the page cache, which the fetch's own read may
	// have filled: the fetch does not keep them (finishFetch). Kept, Raft
	// past them never took them, and they held the share an election
	// timeout, a fetch at a time (#976's catch-up measurement).
	served map[uint64]bool
	// unwanted are the entries a fetch reads that a refused one for a
	// lower index let go of (letGoAbove): the fetch does not keep them.
	unwanted map[uint64]bool
	// replayTo is the last entry the start recovered from its log
	// (node.recoveredLast): the start let go of the log's entries before
	// it applied them, and the applies up to it replay the log, those
	// committed after the start too (#1060's ruling on the fault cases).
	replayTo uint64
	// confs are the membership changes the storage holds past the node's
	// applied index, with their data, in index order: a scan of the
	// unapplied log for the node's own removal reads none back on the loop
	// (pendingRemoval; #976, #1064).
	confs        []confEnt
	fetched      map[uint64]*fetchedEnt
	fetchedOrder []uint64
	fetchedBytes int64

	stats storageStats
}

// confEnt is a membership change the storage holds, entry index's data.
type confEnt struct {
	index uint64
	data  []byte
}

// keepConf keeps entry i's data if it is a membership change.
func (s *logStorage) keepConf(i uint64, typ pb.EntryType, data []byte) {
	if typ == pb.EntryConfChange {
		s.confs = append(s.confs, confEnt{index: i, data: slices.Clone(data)})
	}
}

// confsFrom lets go of the membership changes from index i on, which an
// append replaces.
func (s *logStorage) confsFrom(i uint64) {
	k := len(s.confs)
	for k > 0 && s.confs[k-1].index >= i {
		k--
	}
	clear(s.confs[k:])
	s.confs = s.confs[:k]
}

// confsApplied lets go of the membership changes up to index i, applied.
func (s *logStorage) confsApplied(i uint64) {
	k := 0
	for k < len(s.confs) && s.confs[k].index <= i {
		k++
	}
	if k > 0 {
		s.confs = slices.Delete(s.confs, 0, k)
	}
}

// storageWindow is how many applied entries the storage keeps at least,
// for followers that lag; one further behind gets a checkpoint.
var storageWindow uint64 = 100000

type storedEnt struct {
	ent  *pb.Entry // nil once its data was let go
	term uint64
	typ  pb.EntryType
	off  int64 // where its data lies in the log
	n    uint32
}

// storageStats: letGo entries' data let go; reads, entries read back
// from the log on the loop, of them past Raft's applied index, which a
// read that must not wait cannot answer, replayReads those the start's
// replay applies and unappliedReads the others (#1060's rulings);
// fetched, entries read back off the loop.
type storageStats struct {
	letGo, reads, replayReads, unappliedReads, fetched uint64
}

// fetchedEnt is an entry read off the loop, kept for Raft's next ask, and
// when it came. Raft taking it lets it go (logStorage.entry).
type fetchedEnt struct {
	ent *pb.Entry
	at  time.Time
}

// fetchedKeep is how long an entry read off the loop is kept for Raft, if
// it does not take it: an election timeout. A follower that lags asks
// again at each answer, a heartbeat's at the latest, one tick; one that
// has not answered within an election timeout is one the leader no
// longer hears from, and the share goes to others (#976's review).
const fetchedKeep = electionTicks * tickEvery

var _ raft.Storage = (*logStorage)(nil)

func newLogStorage(log logReader) *logStorage {
	// A leader's Raft copies each proposal to the heap, so its entries are
	// held there and not in a ring.
	return &logStorage{hs: &pb.HardState{}, cs: &pb.ConfState{}, log: log, heldMax: sizeFor(0).held}
}

func (s *logStorage) InitialState() (*pb.HardState, *pb.ConfState, error) {
	return s.hs, s.cs, nil
}

func (s *logStorage) lastIndex() uint64 { return s.snapIndex + uint64(len(s.ents)) }

func (s *logStorage) FirstIndex() (uint64, error) { return s.snapIndex + 1, nil }

func (s *logStorage) LastIndex() (uint64, error) { return s.lastIndex(), nil }

func (s *logStorage) Term(i uint64) (uint64, error) {
	switch {
	case i < s.snapIndex:
		return 0, raft.ErrCompacted
	case i == s.snapIndex:
		return s.snapTerm, nil
	case i > s.lastIndex():
		return 0, raft.ErrUnavailable
	}
	return s.ents[i-s.snapIndex-1].term, nil
}

// Entries returns the entries [lo, hi), at least one and at most maxSize
// bytes of them.
func (s *logStorage) Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error) {
	if lo <= s.snapIndex {
		return nil, raft.ErrCompacted
	}
	if hi > s.lastIndex()+1 {
		return nil, fmt.Errorf("entries up to %d asked of a log that ends at %d", hi, s.lastIndex())
	}
	var out []*pb.Entry
	var size uint64
	s.noWaitTo.known = false
	for i := lo; i < hi; i++ {
		e := &s.ents[i-s.snapIndex-1]
		size += uint64(e.n) + 16
		if len(out) > 0 && size > maxSize {
			break
		}
		ent, err := s.entry(i, e)
		if errors.Is(err, errAway) {
			// Out of the page cache: Raft gets the entries before it, none
			// maybe, and asks again at the follower's next answer, by when
			// the loop has read them off it (#704). etcd's Raft sends what
			// a short answer holds, and for an empty one no snapshot: only
			// an error sends one (TestAnEmptyEntriesSendsNoSnapshot).
			s.noteAway(i, hi, min(maxSize-min(maxSize, size-uint64(e.n)-16), uint64(s.fetchedMax())))
			break
		}
		if err != nil {
			s.failed = cmp.Or(s.failed, err)
			ent = &pb.Entry{Index: new(i), Term: new(e.term), Type: e.typ.Enum()}
		}
		out = append(out, ent)
	}
	return out, nil
}

// noteAway notes the let-go entries from lo, before hi and within maxSize
// bytes but for the first, for the loop to read off it: those up to
// applied, which alone Entries answers short for.
func (s *logStorage) noteAway(lo, hi, maxSize uint64) {
	var size uint64
	for i := lo; i < min(hi, s.noWaitIndex()+1); i++ {
		e := &s.ents[i-s.snapIndex-1]
		size += uint64(e.n) + 16
		if i > lo && size > maxSize {
			return
		}
		if e.ent == nil && e.n > 0 && s.fetched[i] == nil && !s.fetching[i] {
			s.away = append(s.away, i)
		}
	}
}

// noWaitIndex is the last entry read with noWait: Raft's applied index,
// asked once an Entries call (raftApplied).
func (s *logStorage) noWaitIndex() uint64 {
	if !s.noWaitTo.known {
		s.noWaitTo.index, s.noWaitTo.known = 0, true
		if s.raftApplied != nil {
			s.noWaitTo.index = s.raftApplied()
		}
	}
	return s.noWaitTo.index
}

// fetchedMax is the most of the entries' data that fetched keeps and
// fetches under way read, together: a quarter of heldMax.
func (s *logStorage) fetchedMax() int64 { return s.heldMax / 4 }

// fetchWant is a let-go entry a fetch reads off the loop.
type fetchWant struct {
	i    uint64
	e    storedEnt
	rec  []byte
	read error
}

// makeRoom lets go of the fetched entries Raft did not take within
// fetchedKeep of now, and forgets those it took (logStorage.entry).
func (s *logStorage) makeRoom(now time.Time) {
	k := 0
	for _, i := range s.fetchedOrder {
		f := s.fetched[i]
		if f == nil {
			continue
		}
		if now.Sub(f.at) >= fetchedKeep {
			s.forgetFetched(i)
			continue
		}
		s.fetchedOrder[k] = i
		k++
	}
	s.fetchedOrder = s.fetchedOrder[:k]
}

// reserveAway takes the noted entries a fetch is to read, in index order,
// and reserves their data's bytes within fetchedMax, with those kept and
// those other fetches read. One entry goes whatever its size if nothing
// is kept or under way, so that the fetch always moves. The rest stay
// unread until Raft asks again: a fetch never lets go of an entry Raft
// has yet to take for one it would read instead (#976's review).
//
// When the share holds one follower's fetch alone, followers are served
// in turn: one that takes its entries notes and fetches its next in the
// same ask, before another's, which waits until the first has caught up
// and asks no more. That delays the other and never starves it (#1060's
// ruling on #976's re-check). A real node's share is at least 1 MiB, a
// quarter of its held entries, where fetches of 1 KiB to 64 KiB entries
// fit several at once: it takes turns only with entries near the share's
// size.
func (s *logStorage) reserveAway(now time.Time) []fetchWant {
	s.makeRoom(now)
	slices.Sort(s.away)
	var ws []fetchWant
	for _, i := range s.away {
		if i <= s.snapIndex || i > s.lastIndex() || s.fetching[i] || s.fetched[i] != nil {
			continue
		}
		e := s.ents[i-s.snapIndex-1]
		if e.ent != nil {
			continue
		}
		used := s.fetchedBytes + s.fetchingBytes
		if used > 0 && used+int64(e.n) > s.fetchedMax() {
			// Raft needs i before any entry above it: a kept one above it,
			// ahead of where Raft's progress fell back, it cannot take
			// until i comes, and it held the share against i until it
			// expired, an entry a fetchedKeep (#976's dispatched ci, the
			// manager's approval). The lowest index needed always wins the
			// share: let go of those above i, and of those above it a
			// fetch reads, as they come.
			s.letGoAbove(i)
			used = s.fetchedBytes + s.fetchingBytes
		}
		if used > 0 && used+int64(e.n) > s.fetchedMax() {
			// The rest wait too: reserved past one that did not fit, they
			// held the share while it waited (#976's Opus review).
			break
		}
		if s.fetching == nil {
			s.fetching = map[uint64]bool{}
		}
		s.fetching[i] = true
		s.fetchingBytes += int64(e.n)
		ws = append(ws, fetchWant{i: i, e: e})
	}
	s.away = s.away[:0]
	return ws
}

// letGoAbove lets go of the fetched entries above index i, kept or still
// read by a fetch (unwanted, not kept when it comes): Raft takes none of
// them before i.
func (s *logStorage) letGoAbove(i uint64) {
	k := 0
	for _, j := range s.fetchedOrder {
		if j > i {
			s.forgetFetched(j)
			continue
		}
		s.fetchedOrder[k] = j
		k++
	}
	s.fetchedOrder = s.fetchedOrder[:k]
	for j := range s.fetching {
		if j > i {
			if s.unwanted == nil {
				s.unwanted = map[uint64]bool{}
			}
			s.unwanted[j] = true
		}
	}
}

// finishFetch takes a fetch's records back on the loop: it frees their
// reservations, checks each record, and keeps those that still name the
// same entry for Raft. A record that would not read back, or does not
// check, stops the node, as read on the loop it did.
func (s *logStorage) finishFetch(ws []fetchWant, now time.Time) error {
	served := make([]bool, len(ws))
	for k, f := range ws {
		delete(s.fetching, f.i)
		s.fetchingBytes -= int64(f.e.n)
		served[k] = s.served[f.i] || s.unwanted[f.i]
		delete(s.served, f.i)
		delete(s.unwanted, f.i)
	}
	var kept []*pb.Entry
	for k, f := range ws {
		if f.read == nil {
			s.stats.fetched++
		}
		if f.i <= s.snapIndex || f.i > s.lastIndex() || served[k] {
			// Let go of with the log cut, or a snapshot installed; or Raft
			// got it meanwhile, read and checked on the loop.
			continue
		}
		if f.read != nil {
			return fmt.Errorf("read entry %d back from the log: %w", f.i, f.read)
		}
		if err := s.checkEntry(f.i, &f.e, f.rec); err != nil {
			return err
		}
		kept = append(kept, &pb.Entry{Index: new(f.i), Term: new(f.e.term), Type: f.e.typ.Enum(), Data: f.rec[walEntHdr:]})
	}
	s.keepFetched(kept, now)
	return nil
}

// keepFetched keeps ents, a fetch's entries read off the loop, for
// Raft's next ask, from now: their bytes were reserved (reserveAway).
func (s *logStorage) keepFetched(ents []*pb.Entry, now time.Time) {
	if s.fetched == nil {
		s.fetched = map[uint64]*fetchedEnt{}
	}
	for _, e := range ents {
		i := e.GetIndex()
		if s.fetched[i] != nil {
			continue
		}
		s.fetched[i] = &fetchedEnt{ent: e, at: now}
		s.fetchedOrder = append(s.fetchedOrder, i)
		s.fetchedBytes += int64(len(e.GetData()))
	}
}

// forgetFetched lets go of fetched entry i, if kept.
func (s *logStorage) forgetFetched(i uint64) {
	if f, ok := s.fetched[i]; ok {
		delete(s.fetched, i)
		s.fetchedBytes -= int64(len(f.ent.GetData()))
	}
}

// forgetFetchedFrom lets go of the fetched entries from index i on, or
// before it if before.
func (s *logStorage) forgetFetchedFrom(i uint64, before bool) {
	k := 0
	for _, j := range s.fetchedOrder {
		if (j < i) == before {
			s.forgetFetched(j)
			continue
		}
		s.fetchedOrder[k] = j
		k++
	}
	s.fetchedOrder = s.fetchedOrder[:k]
}

// ErrBadEntry is an entry read back from the log whose record does not
// check: the disk damaged it at rest. The node stops instead of sending
// it.
var ErrBadEntry = errors.New("wl: an entry read back from the log does not check")

// entry returns entry i, built again from the log if its data was let
// go: its whole record is read, and must check and name entry i.
func (s *logStorage) entry(i uint64, e *storedEnt) (*pb.Entry, error) {
	if e.ent != nil {
		return e.ent, nil
	}
	if f := s.fetched[i]; f != nil {
		// Taken: it goes now, not at the next fetch, where it stayed
		// after a catch-up and counted against trim (#976's Opus review).
		// Raft rarely asks for it again, and then a fetch reads it again.
		s.forgetFetched(i)
		return f.ent, nil
	}
	ent := &pb.Entry{Index: new(i), Term: new(e.term), Type: e.typ.Enum()}
	if e.n > 0 {
		rec := make([]byte, walEntHdr+int(e.n))
		// Only the loop asks, for Raft: a record the page cache lacks is
		// read off it (node.fetchEntries). Read here, the leader's loop
		// stood 1.5 s in a pread behind checkpoints' writes (#704).
		read := s.log.read
		if r, ok := s.log.(noWaitReader); ok && i <= s.noWaitIndex() {
			read = r.readNoWait
		}
		switch {
		case i <= s.noWaitIndex():
		case i <= s.replayTo:
			// Past Raft's applied index, read on the loop whatever it
			// waits: the start's replay, the node's own recovered entries,
			// whether it leads or follows as it reads them (#1060's rulings
			// count these; #1064).
			s.stats.replayReads++
		default:
			s.stats.unappliedReads++
		}
		if err := read(rec, e.off-walEntHdr); errors.Is(err, errAway) {
			return nil, err
		} else if err != nil {
			return nil, fmt.Errorf("read entry %d back from the log: %w", i, err)
		}
		if err := s.checkEntry(i, e, rec); err != nil {
			return nil, err
		}
		ent.Data = rec[walEntHdr:]
		s.stats.reads++
		if s.fetching[i] {
			if s.served == nil {
				s.served = map[uint64]bool{}
			}
			s.served[i] = true
		}
	}
	return ent, nil
}

// checkEntry checks rec, entry i's record read back from the log: it must
// check and name entry i.
func (s *logStorage) checkEntry(i uint64, e *storedEnt, rec []byte) error {
	if !checks(rec, e.off-walEntHdr) || binary.LittleEndian.Uint64(rec[9:]) != i || binary.LittleEndian.Uint64(rec[17:]) != e.term {
		return fmt.Errorf("entry %d: %w", i, &ReadBackError{Err: ErrBadEntry, Off: e.off - walEntHdr, Len: len(rec)})
	}
	return nil
}

// Snapshot returns the newest checkpoint; its data is the checkpoint's
// file name.
func (s *logStorage) Snapshot() (*pb.Snapshot, error) {
	if s.snap == nil || s.snap.GetMetadata().GetIndex() < s.confIndex {
		s.wantCkpt = true
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	return s.snap, nil
}

// applySnapshot makes the storage start after a checkpoint the node now
// holds, named name: the entries it held are dropped.
func (s *logStorage) applySnapshot(meta *pb.SnapshotMetadata, name string) {
	s.snap = &pb.Snapshot{Data: []byte(name), Metadata: meta}
	s.snapIndex, s.snapTerm = meta.GetIndex(), meta.GetTerm()
	s.cs = meta.GetConfState()
	s.ents = s.ents[:0]
	s.held = 0
	s.trimmed = 0
	s.away = s.away[:0]
	// Not clear: gosim's maps panic on clearing a nil one.
	s.served, s.unwanted = nil, nil
	s.replayTo = min(s.replayTo, s.snapIndex)
	s.confs = nil
	s.forgetFetchedFrom(0, false)
}

// firstRecord is where the log record of the first entry the storage
// holds starts, or end if it holds none.
func (s *logStorage) firstRecord(end int64) int64 {
	if len(s.ents) == 0 {
		return end
	}
	return s.ents[0].off - walEntHdr
}

// append adds entries the log has just written, offs[i] the offset of
// ents[i]'s data. Entries from the first index on that the storage held
// already are replaced, as Raft truncates a log that conflicts.
func (s *logStorage) append(ents []*pb.Entry, offs []int64) error {
	if len(ents) == 0 {
		return nil
	}
	first := ents[0].GetIndex()
	if first <= s.snapIndex {
		k := s.snapIndex + 1 - first
		if k >= uint64(len(ents)) {
			return nil
		}
		ents, offs = ents[k:], offs[k:]
		first = s.snapIndex + 1
	}
	if first > s.lastIndex()+1 {
		return fmt.Errorf("an append at %d to a log that ends at %d", first, s.lastIndex())
	}
	k := first - s.snapIndex - 1
	// Entries the append replaces are not the start's replay any more.
	s.replayTo = min(s.replayTo, first-1)
	for _, e := range s.ents[k:] {
		if e.ent != nil {
			s.held -= int64(e.n)
		}
	}
	s.ents = s.ents[:k]
	s.trimmed = min(s.trimmed, first)
	s.confsFrom(first)
	for i, e := range ents {
		s.ents = append(s.ents, storedEnt{ent: e, term: e.GetTerm(), typ: e.GetType(), off: offs[i], n: uint32(len(e.GetData()))})
		s.held += int64(len(e.GetData()))
		s.keepConf(e.GetIndex(), e.GetType(), e.GetData())
	}
	return nil
}

func (s *logStorage) setHardState(hs *pb.HardState) { s.hs = hs }

// restore takes a record the log holds, as the node starts: the newest
// hard state, and every entry with where its data lies. A later entry
// replaces the ones from its index on, as the append that wrote it did.
func (s *logStorage) restore(r *walRecord) error {
	switch r.kind {
	case recHardState:
		hs := &pb.HardState{}
		if err := proto.Unmarshal(r.data, hs); err != nil {
			return fmt.Errorf("the log's hard state at %d: %w", r.off, err)
		}
		s.hs = hs
	case recEntry:
		if r.index <= s.snapIndex {
			return nil
		}
		if r.index > s.lastIndex()+1 {
			return fmt.Errorf("the log has entry %d after %d", r.index, s.lastIndex())
		}
		s.ents = s.ents[:r.index-s.snapIndex-1]
		s.ents = append(s.ents, storedEnt{term: r.term, typ: r.typ, off: r.off, n: uint32(len(r.data))})
		s.confsFrom(r.index)
		s.keepConf(r.index, r.typ, r.data)
	default:
		return fmt.Errorf("a log record of kind %d at %d", r.kind, r.off)
	}
	return nil
}

// offOf returns where entry i's data lies in the log, or -1 if the
// storage does not hold it.
func (s *logStorage) offOf(i uint64) int64 {
	if i <= s.snapIndex || i > s.lastIndex() {
		return -1
	}
	return s.ents[i-s.snapIndex-1].off
}

// holds reports whether the storage holds ent itself as its entry.
func (s *logStorage) holds(ent *pb.Entry) bool {
	i := ent.GetIndex()
	return i > s.snapIndex && i <= s.lastIndex() && s.ents[i-s.snapIndex-1].ent == ent
}

// letGo drops ent, which the storage holds: its data is read back from
// the log from now on.
func (s *logStorage) letGo(ent *pb.Entry) {
	if s.holds(ent) {
		e := &s.ents[ent.GetIndex()-s.snapIndex-1]
		e.ent = nil
		s.held -= int64(e.n)
		s.stats.letGo++
	}
}

// trim lets go of the oldest entries while the storage holds more than
// heldMax of their data, those fetched too, as long as they are applied
// and their appends' responses are stepped: up to applied, and Raft's own
// applied index, and with their data before stable in the log. First it
// lets go of the fetched entries Raft did not take within fetchedKeep of
// now (makeRoom): left to the next fetch, they stayed on a leader that
// fetched no more (#976's re-check).
func (s *logStorage) trim(applied uint64, stable int64, now time.Time) {
	s.makeRoom(now)
	if s.raftApplied != nil {
		// The node's applied index runs ahead of Raft's while an apply
		// waits for its commit's sync or a removal of the node's own: let
		// go of past Raft's, an entry was read back on the leader's loop,
		// as Entries answers short only up to Raft's (#976's re-check).
		applied = min(applied, s.raftApplied())
	}
	for i := max(s.trimmed, s.snapIndex+1); i <= s.lastIndex() && s.held+s.fetchedBytes+s.fetchingBytes > s.heldMax; i++ {
		e := &s.ents[i-s.snapIndex-1]
		if i > applied || e.off+int64(e.n) > stable {
			return
		}
		if e.ent != nil {
			s.letGo(e.ent)
		}
		s.trimmed = i + 1
	}
}

// compact drops the entries up to and including i, never one after the
// newest checkpoint.
func (s *logStorage) compact(i uint64) {
	if s.snap == nil {
		return
	}
	s.drop(min(i, s.snap.GetMetadata().GetIndex()))
}

// drop lets go of the entries to index i.
func (s *logStorage) drop(i uint64) {
	if i <= s.snapIndex || i > s.lastIndex() {
		return
	}
	k := i - s.snapIndex
	for _, e := range s.ents[:k] {
		if e.ent != nil {
			s.held -= int64(e.n)
		}
	}
	s.snapTerm = s.ents[k-1].term
	s.snapIndex = i
	s.ents = append(s.ents[:0], s.ents[k:]...)
	s.confsApplied(i)
	s.forgetFetchedFrom(i+1, true)
}
