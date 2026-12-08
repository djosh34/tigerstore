package wl

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"slices"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/planted"
)

// Raft runs inline in the loop: etcd/raft's RawNode with asynchronous
// storage writes. An append is one pwritev of the entries straight from
// the log ring; one helper thread runs fdatasync and wakes the loop
// through an eventfd; the append's responses are stepped once it is
// durable.

// raftConfig is Raft's configuration of node id, with the buffers of z
// in a cluster that starts with members.
func raftConfig(id uint64, st raft.Storage, z sizes, members int) *raft.Config {
	return &raft.Config{
		ID:                        id,
		ElectionTick:              electionTicks,
		HeartbeatTick:             1,
		Storage:                   st,
		AsyncStorageWrites:        true,
		MaxSizePerMsg:             1 << 20,
		MaxInflightMsgs:           256,
		MaxInflightBytes:          z.inflight(members),
		MaxUncommittedEntriesSize: z.uncommitted,
		CheckQuorum:               true,
		PreVote:                   true,
		ReadOnlyOption:            raft.ReadOnlySafe,
		Logger:                    &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
	}
}

// ready handles everything Raft has to do now.
func (n *node) ready() error {
	rt := &n.turnReady
	if f := testHoldApply.Load(); len(n.heldApplies) > 0 && (f == nil || !(*f)(n)) {
		held := n.heldApplies
		n.heldApplies = nil
		for _, h := range held {
			if err := n.reload(h); err != nil {
				return err
			}
			if err := n.storageApply(h.m); err != nil {
				return err
			}
		}
	}
	for i := 0; i < 64 && n.rn.HasReady(); i++ {
		t := time.Now()
		rd := n.rn.Ready()
		rt.raft += time.Since(t)
		if err := n.storage.failed; err != nil {
			// What Raft read of the storage lacks an entry's data: nothing it
			// made of it may be sent, persisted or applied.
			return err
		}
		if n.putTimings != nil {
			// This Ready first hands committed entries to the local apply
			// thread. Observe that before its append/send/apply work.
			for _, m := range rd.Messages {
				if m.GetTo() == raft.LocalApplyThread {
					for _, e := range m.GetEntries() {
						n.tracePutBatch(e.GetData(), "commit", e.GetIndex())
					}
				}
			}
		}
		if rd.SoftState != nil {
			was := n.leading()
			if rd.Lead != n.lead {
				n.logf("the leader is %d at term %d", rd.Lead, n.rn.BasicStatus().GetTerm())
				if rd.Lead != 0 {
					n.gs.leaderChanges++
				}
			}
			n.lead = rd.Lead
			hasLeader := int64(0)
			if n.lead != 0 {
				hasLeader = 1
			}
			n.metrics.hasLeader.Store(hasLeader)
			if n.leading() != was {
				n.leaderChanged()
			}
			if rd.RaftState == raft.StateLeader {
				n.metrics.isLeader.Store(1)
			} else {
				n.metrics.isLeader.Store(0)
			}
		}
		for _, rs := range rd.ReadStates {
			n.readState(rs.RequestCtx, rs.Index)
		}
		for _, m := range rd.Messages {
			var err error
			t := time.Now()
			switch m.GetTo() {
			case raft.LocalAppendThread:
				if len(n.votes) > 0 {
					m.Responses = append(m.Responses, n.votes...)
					clear(n.votes)
					n.votes = n.votes[:0]
				}
				err = n.storageAppend(m)
				rt.appends++
				rt.append += time.Since(t)
			case raft.LocalApplyThread:
				err = n.storageApply(m)
				rt.applies++
				rt.apply += time.Since(t)
			default:
				if m.GetType() == pb.MsgVote {
					// Sent once the campaign's term and vote are durable
					// (node.votes).
					n.votes = append(n.votes, m)
					continue
				}
				n.sendPeer(m)
				rt.send += time.Since(t)
			}
			if err != nil {
				return err
			}
		}
		if err := n.resumeApplies(); err != nil {
			return err
		}
		if err := n.resumeSelfRemoval(); err != nil {
			return err
		}
		if len(rd.ReadStates) > 0 {
			n.serveReads()
		}
	}
	// The entries Raft found out of the page cache, stepping a follower's
	// answer, are read off the loop (#704).
	if len(n.storage.away) > 0 {
		if err := n.fetchEntries(); err != nil {
			return err
		}
	}
	// A sync's end, or a transport removal acknowledgement, need not
	// produce a Raft Ready.
	if err := n.resumeApplies(); err != nil {
		return err
	}
	return n.resumeSelfRemoval()
}

// storageAppend writes an append into the stage, or, while the stage has
// no room for it, keeps it and those after it in order until the disk
// catches up.
func (n *node) storageAppend(m *pb.Message) error {
	n.nameEntries(m.GetEntries(), spanAppend)
	// Noted as Raft hands them out, also when they wait for the stage:
	// a change Raft holds is held for before the next goes (#689's
	// area-2 review).
	n.confAppended(m.GetEntries())
	// What Raft hands the log here holds every write and append taken so
	// far but the open batch's, as the turn's batch is proposed before its
	// Ready: it is in the log or waits for the stage now, which count it
	// (ringTaken, followerDrops). An append written in the turn's input,
	// as the stage drains, does not: the turn's writes taken before it are
	// in no append yet. A new pledge epoch begins: a batch of the one
	// before releases nothing (releasePledge).
	n.ringPledged, n.appendPledged, n.appendFrom, n.appendTerms = n.batchPledge, 0, 0, n.appendTerms[:0]
	n.pledgeEpoch++
	w := n.wal
	if len(w.waiting) > 0 || !w.fits(m.GetEntries()) {
		w.stats.waits++
		n.turnReady.waits++
		w.waiting = append(w.waiting, m)
		w.kick()
		return nil
	}
	if err := n.appendNow(m); err != nil {
		return err
	}
	return n.ckptForRing()
}

// unwait writes the kept appends that fit now.
func (n *node) unwait() error {
	w := n.wal
	k := 0
	for ; k < len(w.waiting) && w.fits(w.waiting[k].GetEntries()); k++ {
		if err := n.appendNow(w.waiting[k]); err != nil {
			return err
		}
		w.waiting[k] = nil
	}
	w.waiting = append(w.waiting[:0], w.waiting[k:]...)
	if k == 0 {
		return nil
	}
	return n.ckptForRing()
}

// ckptForRing forces the checkpoint that frees the ring once an append
// left it low: it starts the one due (maybeCkpt), or forces the one
// running, if it has not placed its cut yet. A leader appends as it
// proposes and applies only once a quorum has the entries, so appends
// outrun applies: started only after an apply or on the tick, the forced
// checkpoint came once the ring was already short, and the writes of that
// moment were refused as busy (#951). A running checkpoint places its cut
// as its scan of the keys ends (ckptScanning), and force matters only
// then: one past it is left as it is, and the next append after it ends
// starts the forced one.
func (n *node) ckptForRing() error {
	if !n.wal.ringLow() {
		return nil
	}
	if r := n.ckpt; r != nil {
		if !r.force && r.phase == ckptScanning {
			r.force = true
		}
		return nil
	}
	return n.maybeCkpt()
}

// appendNow writes an append into the stage, and hands its entries to
// Raft's storage with where the log holds their data. A snapshot it
// carries is installed first.
func (n *node) appendNow(m *pb.Message) error {
	var hs []byte
	var st *pb.HardState
	if m.Term != nil {
		st = &pb.HardState{Term: m.Term, Vote: m.Vote, Commit: m.Commit}
		var err error
		if hs, err = proto.Marshal(st); err != nil {
			return err
		}
	}
	// An append that only moves the commit (commitMove) and owes no
	// response is written and not synced: Raft asks no durability of an
	// append that carries no response (Config.AsyncStorageWrites), as a
	// leader's commit's. It is no job the log, or the simulator, waits
	// on. One that owes responses, a follower's, is held: its sync waits,
	// at most commitHold, for the next append's, which covers it (#802).
	move := n.commitMove(m, st)
	skip := move && len(m.Responses) == 0
	if !skip {
		n.simAppend(m)
	}
	if sn := m.GetSnapshot(); sn != nil && sn.GetMetadata().GetIndex() > 0 {
		n.dropHeldApplies()
		t := time.Now()
		err := n.installSnapshot(sn)
		n.turnReady.install += time.Since(t)
		if err != nil {
			return err
		}
	}
	ents := m.GetEntries()
	n.noteMustSync(ents)
	dataEnd := n.wal.dataEnd
	if len(ents) > 0 || len(hs) > 0 {
		t := time.Now()
		err := n.wal.write(ents, hs)
		n.turnReady.write += time.Since(t)
		if err != nil {
			return err
		}
	}
	if err := n.storage.append(ents, n.wal.offs); err != nil {
		return err
	}
	n.nameEntries(ents, spanStored)
	n.noteBacklog(ents)
	if st != nil {
		n.term = st.GetTerm()
		n.commit = st.GetCommit()
		n.storage.setHardState(st)
		// The history committed and not yet applied counts ahead: a
		// node that lags in applying raises its alarm as the crossing is
		// committed (inflight.go).
		n.checkTables()
	}
	if skip {
		// Its record goes durable with the next sync or the idle mark
		// (markIdle). Synced, it took a sync of its own at every commit,
		// which the next write's sync waited behind (#802). A commit lost
		// to a crash is learned again from the leader; one whose range
		// holds what the replay of the log must keep is never skipped
		// (commitMove). Nothing relies on the record being durable, so no
		// mark need claim it (dataEnd).
		n.wal.dataEnd = dataEnd
		n.wal.stats.skipped++
		// A sync takes it commitHold later at most, if none came before
		// (kick): the loop wakes for it.
		if n.wal.skippedAt.IsZero() {
			n.wal.skippedAt = time.Now()
		}
		n.wal.kick()
		return nil
	}
	// A job's records end at the log's data, not past the mark a sync
	// leaves for the next (dataOff): one with no records is durable at
	// once, as before the mark went first.
	n.wal.pending = append(n.wal.pending, walJob{end: n.wal.dataOff(), resps: m.Responses, hs: st, at: time.Now(), ents: len(ents) > 0, held: move})
	if !n.wal.inflight && n.wal.done.Load() >= n.wal.dataOff() || n.plantedEarlyDurable() {
		n.synced()
		return nil
	}
	n.wal.kick()
	return nil
}

// commitMove reports whether append m, which writes hard state st, only
// moves the commit: it carries no entry and no snapshot, its hard
// state's term and vote are the durable one's, and the range it commits
// past the durable commit holds no entry the log's replay must keep
// (mustSyncCommit). Such an append's sync may be skipped or held
// (appendNow).
func (n *node) commitMove(m *pb.Message, st *pb.HardState) bool {
	d := n.wal.durableHS
	if len(m.GetEntries()) > 0 || m.GetSnapshot().GetMetadata().GetIndex() > 0 || st == nil || d == nil {
		return false
	}
	return st.GetTerm() == d.GetTerm() && st.GetVote() == d.GetVote() && !n.mustSyncCommit(d.GetCommit(), st.GetCommit())
}

// A node rebuilds what it applied from its newest checkpoint and the log's
// entries up to the durable commit. An entry whose apply a node answers
// for, and that no replay to a lower commit may leave out, is one whose
// commit is synced: a change of members, whose replay to a commit before
// it leaves a survivor of a removal waiting for the removed member's vote,
// and an auth op, whose replay before it serves reads with the auth of
// before (#821's review). So are the entries a node found in its log at
// its start, whose kind it did not read (recoveredLast).

// noteMustSync notes the entries of ents whose commit is synced
// (mustSyncCommit).
func (n *node) noteMustSync(ents []*pb.Entry) {
	for _, e := range ents {
		if t := e.GetType(); t == pb.EntryConfChange || t == pb.EntryConfChangeV2 || batchHasAuth(e.GetData()) {
			n.mustSync = append(n.mustSync, e.GetIndex())
		}
	}
}

// mustSyncCommit reports whether a commit moved from from to to covers an
// entry whose commit is synced.
func (n *node) mustSyncCommit(from, to uint64) bool {
	if to <= from {
		return false
	}
	if from < n.recoveredLast {
		return true
	}
	for _, i := range n.mustSync {
		if i > from && i <= to {
			return true
		}
	}
	return false
}

// batchHasAuth reports whether batch data holds an auth op.
func batchHasAuth(data []byte) bool {
	if !isBatch(data) {
		return false
	}
	for p := batchHdr; p+opHdr <= len(data); {
		l := int(binary.LittleEndian.Uint32(data[p+1:]))
		if data[p] == kAuthOp {
			return true
		}
		p += opHdr + l
	}
	return false
}

// deliver steps or sends an append's responses.
func (n *node) deliver(resps []*pb.Message) {
	for _, r := range resps {
		if r.GetTo() == n.id {
			_ = n.rn.Step(r)
		} else {
			n.sendPeer(r)
		}
	}
}

// synced delivers the responses of the appends that are durable now.
func (n *node) synced() {
	w := n.wal
	done := w.done.Load()
	if n.plantedEarlyDurable() {
		done = w.off
	}
	k := 0
	for ; k < len(w.pending) && w.pending[k].end <= done; k++ {
		n.deliver(w.pending[k].resps)
		n.simDurable(&w.pending[k])
		w.stable = w.pending[k].end
		if hs := w.pending[k].hs; hs != nil {
			w.durableHS = hs
		}
		w.pending[k] = walJob{}
	}
	if k > 0 {
		w.progressAt = n.now
		// What the durable commit covers needs its sync no more.
		if c := w.durableHS.GetCommit(); len(n.mustSync) > 0 {
			n.mustSync = slices.DeleteFunc(n.mustSync, func(i uint64) bool { return i <= c })
		}
	}
	w.pending = append(w.pending[:0], w.pending[k:]...)
	w.kick()
}

// plantedEarlyDurable reports whether planted bug B02 (on the leader) or
// B03 (on a follower) takes the log's appends as durable once written,
// before their sync.
func (n *node) plantedEarlyDurable() bool {
	return planted.On("B02") && n.lead == n.id || planted.On("B03") && n.lead != n.id
}

// fsyncDone is the helper's wake-up.
func (n *node) fsyncDone() error {
	var b [8]byte
	_, _ = sysRead(n.wal.wakeFD, b[:])
	if err := n.wal.failed.Load(); err != nil {
		return *err
	}
	n.wal.inflight = false
	if d := time.Duration(n.wal.lastSyncNs.Load()); d >= slowSync {
		// As main's nodes log them, for bench.yml's retry of a stall of
		// the runner's disk (cmd/benchreport, #747). The time is the
		// helper's own on the disk: the loop may come late to this
		// completion, and a fast sync must not look slow (#748).
		// With --unsafe-no-fsync the write synced nothing: it is a slow
		// flush, not a slow sync (wal.fsyncs, #1108).
		if n.wal.fsyncs {
			n.logf("slow log sync: %v", d)
		}
		n.logf("slow log flush: %d bytes in %v", n.wal.lastBytes, d)
	}
	n.synced()
	// The appends let in may leave records no sync takes, and appends
	// waiting for the stage behind them: a kick after them starts the sync
	// that lets those in (#821's re-review).
	err := n.unwait()
	n.wal.kick()
	return err
}

// slowSync is the least time a sync of the log takes for the node to
// log it.
const slowSync = time.Second

// testHoldApply, if set, holds node n's applies while it reports true;
// they run in order once it reports false
// (TestAForwardedTokenWaitsForTheLeadersApply). Each reads its entries
// back as it runs, as a held apply does (reload): a follower's lie in the
// receive ring, whose sweep lets a stable entry's span go, applied or
// not. Run with the data it was handed, a hold long enough for the ring
// to come round had them written over, and the node skipped them as no
// batch: it held 876 Txns fewer than its peers at the same applied index
// (#1042).
var testHoldApply atomic.Pointer[func(n *node) bool]

func (n *node) storageApply(m *pb.Message) error {
	if f := testHoldApply.Load(); f != nil && (len(n.heldApplies) > 0 || (*f)(n)) {
		n.heldApplies = append(n.heldApplies, holdApply(m, 0))
		return nil
	}
	if n.selfRemoval.apply != nil || !n.selfRemoval.drainBy.IsZero() {
		// No later apply can pass our committed removal: the node leaves.
		n.leaveApplied(m)
		return nil
	}
	if len(n.notDurable) > 0 {
		// The apply is in order: it waits behind the one held.
		n.notDurable = append(n.notDurable, holdApply(m, 0))
		return nil
	}
	return n.storageApplyReady(m, 0)
}

// heldApply is an apply of Raft's, of its entries first to last, that
// waits for the durable commit to cover the first (waitsForDurable), or
// for testHoldApply. It keeps none of them: reload reads them back as it
// resumes. first is 0 for an apply of no entry.
type heldApply struct {
	m           *pb.Message
	first, last uint64
}

// holdApply holds apply m from its entry at from on. A follower's entries
// lie in the receive or the proposal ring, whose sweep lets a stable
// entry's span go, applied or not, and lets the storage read the entry
// back from the log from then on (spanFree, letGo): the ring may write
// over the bytes the apply was handed (#933's review). It keeps no entry,
// neither Raft's nor one read back for an apply held again, while it
// waits: those read back lay on the heap, outside the budget's worst case
// (#936, #992's review).
func holdApply(m *pb.Message, from int) heldApply {
	ents := m.GetEntries()
	if from >= len(ents) {
		m.Entries = nil
		return heldApply{m: m}
	}
	h := heldApply{m: m, first: ents[from].GetIndex(), last: ents[len(ents)-1].GetIndex()}
	m.Entries = nil
	return h
}

// reload reads the entries of held apply h back from Raft's storage, as
// it resumes, every one of them: the storage answers short, with no
// error, for entries out of the page cache up to Raft's applied index
// (errAway), and an apply of fewer than Raft handed would leave them out
// (#992's review).
func (n *node) reload(h heldApply) error {
	if h.first == 0 {
		return nil
	}
	got, err := n.storage.Entries(h.first, h.last+1, math.MaxUint64)
	if err == nil {
		err = n.storage.failed
	}
	if want := h.last - h.first + 1; err == nil && uint64(len(got)) != want {
		err = fmt.Errorf("%d of entries %d to %d", len(got), h.first, h.last)
	}
	if err != nil {
		return fmt.Errorf("read held entries back: %w", err)
	}
	h.m.Entries = got
	return nil
}

// waitsForDurable reports whether committed entry idx is one whose apply
// waits for its commit to be durable: an entry whose commit is synced
// (mustSyncCommit) that the durable commit does not cover yet. Applied
// and answered before, a crash before the sync left it out of what the
// node's replay applies: a restarted node served reads with the auth of
// before, or waited for a removed member's vote (#823). Its commit's sync
// starts at once, so the wait is that one sync.
func (n *node) waitsForDurable(idx uint64) bool {
	return idx > n.wal.durableHS.GetCommit() && (idx <= n.recoveredLast || slices.Contains(n.mustSync, idx))
}

// resumeApplies applies, in order, the applies held for the durable
// commit (waitsForDurable) that it covers now.
func (n *node) resumeApplies() error {
	for len(n.notDurable) > 0 && n.selfRemoval.apply == nil {
		h := n.notDurable[0]
		if h.first > 0 && n.waitsForDurable(h.first) {
			return nil
		}
		n.notDurable = n.notDurable[1:]
		if err := n.reload(h); err != nil {
			return err
		}
		if err := n.storageApplyReady(h.m, 0); err != nil {
			return err
		}
	}
	// A removal of our own holds what came after it: the node leaves
	// (storageApply).
	for _, h := range n.notDurable {
		n.leaveApplied(h.m)
	}
	n.notDurable = nil
	return nil
}

// dropHeldApplies lets go of the applies held for the durable commit, as
// a snapshot past their entries installs: Raft restores one only past
// its commit, which covers every entry it handed for apply. Their
// responses tell Raft the apply is done, as the snapshot's will.
func (n *node) dropHeldApplies() {
	for _, h := range n.notDurable {
		for _, r := range h.m.Responses {
			_ = n.rn.Step(r)
		}
	}
	n.notDurable = nil
	// Those testHoldApply holds came after them; released after the
	// install, they would read entries it compacted away.
	for _, h := range n.heldApplies {
		for _, r := range h.m.Responses {
			_ = n.rn.Step(r)
		}
	}
	n.heldApplies = nil
}

func (n *node) storageApplyReady(m *pb.Message, from int) error {
	for i, e := range m.GetEntries()[from:] {
		idx := e.GetIndex()
		if n.waitsForDurable(idx) {
			// Ahead of the applies that came after it.
			n.notDurable = slices.Insert(n.notDurable, 0, holdApply(m, from+i))
			n.flushEvents()
			n.st.endApply()
			n.serveReads()
			return nil
		}
		switch e.GetType() {
		case pb.EntryConfChange:
			var cc pb.ConfChange
			if err := proto.Unmarshal(e.GetData(), &cc); err != nil {
				return fmt.Errorf("apply a membership change: %w", err)
			}
			if n.deferSelfRemoval(m, from+i, &cc) {
				// Release the applied prefix's borrowed store events before
				// waiting for I/O; retain only the owned LocalApply message.
				n.flushEvents()
				n.st.endApply()
				n.serveReads()
				return nil
			}
			if err := n.applyConfChange(&cc, idx); err != nil {
				return err
			}
		case pb.EntryConfChangeV2:
			// Nothing proposes one: the members change one at a time.
			return fmt.Errorf("apply entry %d: a ConfChangeV2", idx)
		case pb.EntryNormal:
			if idx == n.plantedSkip {
				// Planted (B23): the replay after a start stops one entry
				// short of the commit index it recovered.
				break
			}
			if d := e.GetData(); len(d) > 0 {
				if err := n.applyBatch(d, idx, n.storage.offOf(idx)); err != nil {
					return err
				}
			}
		}
		n.applied = idx
		n.simApplied(e)
		if n.applied > n.membershipAt+membershipSnapshotEntries {
			n.membershipAt = n.applied
			n.membershipSnapshot()
		}
	}
	n.flushEvents()
	n.st.endApply()
	n.serveReads()
	for _, r := range m.Responses {
		_ = n.rn.Step(r)
	}
	// A replay that ends without fencing our removal stops on the notices
	// kept meanwhile.
	n.stopOnNotices()
	return n.afterApply()
}

// afterApply keeps a window of entries for followers that lag and drops
// the rest up to the newest checkpoint, removes the log's segments before
// what the node still reads, and starts a checkpoint once the log has
// grown enough since the last.
func (n *node) afterApply() error {
	s := n.storage
	if first, _ := s.FirstIndex(); !n.wal.ringLow() && n.applied > first+2*n.catchup {
		s.compact(min(n.applied-n.catchup, keepBound(n.snapKeep(), n.applied, n.catchup)))
	}
	if planted.On("B20") && s.lastIndex() > n.applied+1 {
		// Planted: an entry not yet applied leaves memory.
		s.drop(n.applied + 1)
	}
	n.cutLog()
	n.checkTables()
	return n.maybeCkpt()
}

// maybeCkpt starts a checkpoint once the log has grown enough since the
// last, or when Raft's storage wants one for a follower.
func (n *node) maybeCkpt() error {
	if !n.selfRemoval.drainBy.IsZero() {
		return nil
	}
	s := n.storage
	n.pruneSnapWaiters()
	clientDue := len(n.snapWaiters) > 0
	ringDue := n.ringDue()
	if n.ckpt != nil || n.ckptDir == "" || (n.wal.off-n.ckptFrom < n.ckptEvery() || n.now.Before(n.ckptNotBefore)) && !s.wantCkpt && !clientDue && !ringDue {
		return nil
	}
	index := n.applied
	if c := s.hs.GetCommit(); planted.On("B21") && c > index && c <= s.lastIndex() {
		// Planted: the checkpoint names the committed index, past the
		// applied one its store is at.
		index = c
	}
	if !ringDue && clientDue && s.snap != nil && index == s.snap.GetMetadata().GetIndex() {
		// No apply followed the newest checkpoint and no cut is due:
		// it is already a fresh source for waiting clients. Otherwise
		// the forced checkpoint takes them in and frees the ring first.
		waiters := n.snapWaiters
		n.snapWaiters = nil
		n.startClientSnaps(waiters, n.ckptName)
		return nil
	}
	off := s.offOf(index)
	if s.snap != nil && index == s.snap.GetMetadata().GetIndex() {
		if !ringDue && !s.wantCkpt {
			return nil
		}
		// The ring may need a forced cut at the newest's own index
		// (#815), or Raft may ask for another checkpoint there. Storage
		// may have compacted that entry already; the checkpoint keeps
		// its record's place so a new file can start at the same index.
		off = n.ckptFrom + walEntHdr
	}
	if off < 0 {
		return nil
	}
	term, err := s.Term(index)
	if err != nil {
		return err
	}
	if !n.ckptRetry() {
		// The last found no room (dropCkpt).
		return nil
	}
	return n.startCkpt(index, term, off-walEntHdr)
}

// ---- peer messages

// msgHdr: type, flags, from, term, logTerm, index, commit, rejectHint,
// vote, entry count.
const msgHdr = 1 + 1 + 8*7 + 4

// sendPeer writes m into the send buffer of its peer.
func (n *node) sendPeer(m *pb.Message) {
	if n.fencedPastAChange() {
		return
	}
	if n.silent {
		// A leader on a stalled disk (silent.go). A snapshot it does
		// not send failed, so that Raft sends it again later.
		if m.GetType() == pb.MsgSnap {
			n.rn.ReportSnapshot(m.GetTo(), raft.SnapshotFailure)
		}
		return
	}
	n.stats.peerMsgs++
	if m.GetType() == pb.MsgSnap {
		// A snapshot goes over a connection of its own, and is reported
		// to Raft however it ends: one dropped with the peer connection
		// below left Raft waiting for its report, and never sending the
		// follower anything again (seed 24040 of TestSeeds).
		n.sendSnapshot(m)
		return
	}
	p := n.peersOut[m.GetTo()]
	if n.onBeats(m, p) {
		if b := n.beatsOut[m.GetTo()]; b != nil && !b.dead {
			p = b
		}
	}
	if p == nil || p.dead {
		return
	}
	to := m.GetTo()
	carry := time.Now().Before(n.carryUntil[to])
	if p.holds(m, carry, n.now) {
		return
	}
	start := p.written + uint64(len(p.out)-p.ow)
	if m.GetType() == pb.MsgApp && int64(len(p.out)-p.ow) > n.sizes.peerBacklog(len(n.peersOut)) {
		// The peer takes less than it is sent, as one that catches up:
		// Raft probes it again instead of piling up appends here.
		n.rn.ReportUnreachable(m.GetTo())
		return
	}
	ents := m.GetEntries()
	app := m.GetType() == pb.MsgApp
	mctx := n.propContext(m)
	size := msgHdr + 4 + len(mctx)
	for _, e := range ents {
		size += 8 + 8 + 1 + 4
		if app && n.names(e.GetData(), carry) {
			size += 8
		} else {
			size += len(e.GetData())
		}
	}
	var h [4 + msgHdr]byte
	binary.LittleEndian.PutUint32(h[0:], uint32(size))
	b := h[4:]
	b[0] = byte(m.GetType())
	if m.GetReject() {
		b[1] = 1
	}
	binary.LittleEndian.PutUint64(b[2:], m.GetFrom())
	binary.LittleEndian.PutUint64(b[10:], m.GetTerm())
	binary.LittleEndian.PutUint64(b[18:], m.GetLogTerm())
	binary.LittleEndian.PutUint64(b[26:], m.GetIndex())
	binary.LittleEndian.PutUint64(b[34:], m.GetCommit())
	binary.LittleEndian.PutUint64(b[42:], m.GetRejectHint())
	binary.LittleEndian.PutUint64(b[50:], m.GetVote())
	binary.LittleEndian.PutUint32(b[58:], uint32(len(ents)))
	s := &p.sock
	if size >= growMsg && len(s.out) == s.ow {
		s.growFor(size + 4)
	}
	s.put(h[:])
	var eh [21]byte
	for _, e := range ents {
		d := e.GetData()
		binary.LittleEndian.PutUint64(eh[0:], e.GetTerm())
		binary.LittleEndian.PutUint64(eh[8:], e.GetIndex())
		eh[16] = byte(e.GetType())
		if app && n.names(d, carry) {
			o, seq, _ := batchOrigin(d)
			n.stats.named++
			eh[16] |= namedEntry
			binary.LittleEndian.PutUint32(eh[17:], uint32(seq))
			s.put(eh[:])
			var ob [8]byte
			binary.LittleEndian.PutUint32(ob[:], uint32(o))
			binary.LittleEndian.PutUint32(ob[4:], uint32(seq>>32))
			s.put(ob[:])
			continue
		}
		binary.LittleEndian.PutUint32(eh[17:], uint32(len(d)))
		n.stats.carried[m.GetType()]++
		n.stats.carriedBytes[m.GetType()] += len(d)
		s.put(eh[:])
		s.put(d)
	}
	var cl [4]byte
	binary.LittleEndian.PutUint32(cl[:], uint32(len(mctx)))
	s.put(cl[:])
	s.put(mctx)
	n.markDirty(s)
	if app && p.appSince.IsZero() {
		p.appSince = n.now
	}
	if app && len(ents) > 0 {
		p.queue(m, carry, start)
	}
}

// holds reports whether append m carries only entries that appends sent
// on p and not answered yet carry, from the same index on: those reach
// the follower first, and m would add nothing. Raft sends a follower it
// probes the same append again at each heartbeat answer, and the
// ReadIndex rounds answer many a second: on a slow link the copies, each
// up to MaxSizePerMsg, queued behind each other, and the entries after
// them waited seconds (#770, #851). Raft takes m as lost, and sends it
// again later if it must. An append that carries the batches it would
// name (carry) goes, unless those before it carried theirs too: the
// follower lacked one.
//
// m waits while those appends' bytes are still in p's buffer, and after
// they all left it, for as long as they take on their way at the rate the
// peer's answers measured (rate), at most an election timeout. On a real
// socket "left the buffer" is what the kernel took, which on a slow link
// can be MiBs ahead of the wire (tcp_wmem goes to 4 MiB): the answers'
// rate, not the writes', tells how long that takes. A follower that drops
// an append answers nothing (followerDrops, or a lost message), so its
// leader's resends must get through again: on a fast link the window is
// a few milliseconds. Held for an election timeout from the first resend
// whatever the link, the resend of a probe dropped on a fast link waited
// 100 ms, and two runs went on to fail on other bugs (TestScenarios seeds
// 99 and 843, #960's rulings). With no append answered whole yet, the
// bytes count as on their way for the election timeout (onTheWay).
func (p *peerOut) holds(m *pb.Message, carry bool, now time.Time) bool {
	ents := m.GetEntries()
	q := &p.queued
	if m.GetType() != pb.MsgApp || len(ents) == 0 || q.last == 0 || m.GetTerm() != q.term ||
		m.GetIndex() < q.prev || ents[len(ents)-1].GetIndex() > q.last || carry && !q.carry {
		return false
	}
	if p.written < q.end {
		return true
	}
	if q.wrote.IsZero() {
		return false
	}
	return now.Sub(q.wrote) < p.onTheWay()
}

// onTheWay is how long the queued appends' bytes not yet answered may
// still be on their way: as long as the largest append the peer answered
// whole took, scaled down for fewer bytes, at most an election timeout.
// More bytes than that append's wait no longer than it took: a small
// append's answer is mostly the round trip, and scaled up, a 512 KiB
// resend on a fast link was held a second (#960's Opus review of (d1)).
// A slow link that answered only small appends so far waits as long as
// those took for its first large one, until that one's answer is
// measured. With no append answered whole on p yet, nothing tells a slow
// link from a fast one: the bytes count as on their way for the election
// timeout, the first probes of a member that joined or came back being
// #770's case. Taken as a fast link, a follower that came back on a slow
// one got copy after copy again (TestAFollowerOnASlowLinkCatchesUpInTime:
// 22 of 39 applied in 12.049 s, as before this hold).
func (p *peerOut) onTheWay() time.Duration {
	most := electionTicks * tickEvery
	if p.tookBytes == 0 {
		return most
	}
	q := &p.queued
	bytes := q.end
	if len(q.apps) > 0 {
		bytes -= q.apps[0].start
	}
	wait := p.took
	if bytes < p.tookBytes {
		wait = time.Duration(float64(p.took) * float64(bytes) / float64(p.tookBytes))
	}
	return min(wait, most)
}

// queue notes append m, just put in p's buffer (queued). One that goes on
// from the last queued extends them; one that sends again some of them,
// as Raft's resend from a probe's index, goes with them too, its end noted
// among their apps; any other starts them anew. start is where its bytes
// begin.
func (p *peerOut) queue(m *pb.Message, carry bool, start uint64) {
	ents := m.GetEntries()
	last := ents[len(ents)-1].GetIndex()
	q := &p.queued
	switch {
	case q.last == 0 || m.GetTerm() != q.term || m.GetIndex() < q.prev || m.GetIndex() > q.last:
		q.reset()
		q.term, q.prev, q.carry = m.GetTerm(), m.GetIndex(), carry
	case m.GetIndex() != q.last:
		q.carry = carry
	default:
		q.carry = q.carry && carry
	}
	q.last, q.wrote = max(q.last, last), time.Time{}
	q.end = p.written + uint64(len(p.out)-p.ow)
	q.apps = append(q.apps, sentApp{last: last, start: start, end: q.end})
}

// flushed notes, after p's buffer was flushed at now, which queued
// appends' bytes have all left it.
func (p *peerOut) flushed(now time.Time) {
	q := &p.queued
	for i := range q.apps {
		a := &q.apps[i]
		if p.written < a.end {
			break // the apps after it end later still
		}
		if a.wrote.IsZero() {
			a.wrote = now
		}
	}
	if q.last != 0 && q.wrote.IsZero() && p.written >= q.end {
		q.wrote = now
	}
}

// answered notes the follower's answer m to an append sent on p, at now.
// A rejection, or an answer that it holds the queued appends, ends them.
// So does one inside an append, not at the end of one: the follower kept
// only that much of it, as one with no room trims it (followerDrops), and
// the rest is not on its way. Held as in flight, Raft's resend of it
// waited an election timeout (#960's Astra review). An answer at an
// append's end leaves those after it, still on their way. An answer at an
// append's end of a trimmed one looks the same, and its resend waits the
// window (holds).
//
// An answer that ends an append whole measures how long it took from
// when its bytes left the buffer to the answer, kept if it is the largest
// answered yet (took). The append measured is the first sent of those
// the answer ends, not a copy sent later: timed from the copy's write, a
// link that took a second for 256 KiB read as taking a millisecond, and
// the next probe's copies went at once (#960's Opus review of (d1)).
func (p *peerOut) answered(m *pb.Message, now time.Time) {
	q := &p.queued
	if q.last == 0 {
		return
	}
	i := m.GetIndex()
	if !m.GetReject() {
		for k := range q.apps {
			a := &q.apps[k]
			whole := a.last == i || i >= q.last && a.last == q.last
			if !whole || a.wrote.IsZero() {
				continue
			}
			if b := a.end - a.start; b >= p.tookBytes && now.After(a.wrote) {
				p.took, p.tookBytes = now.Sub(a.wrote), b
			}
			break
		}
	}
	if m.GetReject() || i >= q.last || i > q.prev && !slices.ContainsFunc(q.apps, func(a sentApp) bool { return a.last == i }) {
		q.reset()
		return
	}
	q.apps = slices.DeleteFunc(q.apps, func(a sentApp) bool { return a.last <= i })
}

// reset forgets the queued appends, keeping the apps' room: an append
// sent to a peer allocates nothing (TestLargePeerMessagesKeepTheirSendBuffer).
func (q *queued) reset() {
	a := q.apps[:0]
	*q = queued{apps: a}
}

// olderAnswer reports whether m, an answer to an append, is from a term
// before the appends queued on p: Raft ignores it, and so do they and the
// lanes. Taken as a rejection, a delayed one let a copy of an append
// still in the buffer go again (#960's Astra review).
func (p *peerOut) olderAnswer(m *pb.Message) bool {
	return p.queued.last != 0 && m.GetTerm() < p.queued.term
}

// onBeats reports whether m goes on its peer's connection of heartbeats
// and votes rather than on p, the connection of the appends: an append of
// megabytes on a slow link would hold back the heartbeats behind it past
// an election timeout, and the followers would elect another leader
// (#715, TestHeartbeatsPassASlowAppend). Raft takes messages out of
// order, as a network may deliver them.
//
// Votes always go there: they are rare. A heartbeat goes there only while
// an append to its peer went unanswered for a tick (appSince), and its
// answer back on the connection it came on (beatAsked). Otherwise both go
// with the appends: the ReadIndex rounds are heartbeats, one or more
// every turn under load, and a connection of their own cost a write and a
// read of each per follower (0.24 µs of writes per op on the leader,
// #689's "0 ms: the bisect"). The appends and their answers keep their
// connection, and a leadership handover's MsgTimeoutNow stays behind the
// appends it waited for.
func (n *node) onBeats(m *pb.Message, p *peerOut) bool {
	t := m.GetType()
	if t == pb.MsgHeartbeat {
		return p != nil && !p.appSince.IsZero() && n.now.Sub(p.appSince) >= tickEvery
	}
	if t == pb.MsgHeartbeatResp {
		return n.beatAsked[m.GetTo()]
	}
	return t == pb.MsgPreVote || t == pb.MsgPreVoteResp || t == pb.MsgVote || t == pb.MsgVoteResp
}

// waitsBehindHeld reports whether peer frame f waits behind a message
// held before it, as messages keep their order. A batch never does: the
// held append waits for it. Nor does a heartbeat: it needs nothing an
// append brings, as its commit is at most what this follower answered it
// has, and on its own connection it is stepped out of order with the
// appends anyway (onBeats). Held behind appends that name batches a
// follower let go of, as after its disk stalled, heartbeats on the
// appends' connection kept it from its leader past an election timeout
// (TestWLStalledLeaderIsReplaced, seed 1, on 3489fdd1).
func waitsBehindHeld(f []byte) bool {
	batch := len(f) >= batchFrameHdr && f[0] == frameBatch
	heartbeat := len(f) >= msgHdr && f[0] == byte(pb.MsgHeartbeat)
	refusal := len(f) == refusedFrameLn && f[0] == frameRefused
	return !batch && !heartbeat && !refusal
}

// noteLanes notes, of a message from p, what onBeats needs: an answer to
// the appends sent to its peer, or the connection a heartbeat came on.
func (n *node) noteLanes(p *peerIn, m *pb.Message) {
	t := m.GetType()
	if t == pb.MsgAppResp {
		// An answer starts the appends' tick again, from now, while
		// appends sent are left unanswered: Raft's resend of the rest
		// after a partial answer is held (holds), and with no other
		// append sent, cleared, no append marked the lane again; the
		// next heartbeat went behind the rest's bytes (#960's Astra
		// review). Kept marked until every append was answered, under
		// steady replication, where some append is always on its way,
		// every heartbeat went on its own connection a tick in, the
		// ReadIndex rounds' cost (#689; #960's Opus review).
		if o := n.peersOut[p.from]; o != nil && !o.olderAnswer(m) {
			o.answered(m, n.now)
			o.appSince = time.Time{}
			if o.queued.last != 0 {
				o.appSince = n.now
			}
		}
	}
	if t == pb.MsgHeartbeat && p.beat != n.beatAsked[p.from] {
		if n.beatAsked == nil {
			n.beatAsked = map[uint64]bool{}
		}
		n.beatAsked[p.from] = p.beat
	}
}

// names reports whether an append names an entry's batch instead of
// carrying it: a batch a follower proposed and sent every peer itself,
// unless the peer asked for batches to be carried. The proposer itself
// asks too when it lacks the batch, as after a restart.
func (n *node) names(data []byte, carry bool) bool {
	o, _, ok := batchOrigin(data)
	return ok && o != n.id && !carry
}

// put appends p to the record stream.
func (s *sock) put(p []byte) {
	for len(p) > 0 {
		if s.room() == 0 {
			s.seal()
			s.openRec()
		}
		k := min(len(p), s.room())
		s.out = append(s.out, p[:k]...)
		p = p[k:]
	}
}

// peerFrames reads the messages in pt and steps them.
func (n *node) peerFrames(p *peerIn) error {
	if n.removed[p.from] {
		// Removed since it connected: its connection closes at the
		// turn's end (membersChanged), and nothing more of it is taken.
		return errPeerFrom
	}
	s := &p.sock
	for {
		avail := s.pw - s.pr
		if avail < 4 {
			return nil
		}
		l := int(binary.LittleEndian.Uint32(s.pt[s.pr:]))
		if avail < 4+l {
			return nil
		}
		f := s.pt[s.pr+4 : s.pr+4+l]
		s.pr += 4 + l
		if len(p.held) > 0 && waitsBehindHeld(f) {
			// Messages from a peer keep their order behind one held.
			p.held = append(p.held, heldMsg{f: append([]byte(nil), f...), at: n.now})
			continue
		}
		if len(f) == 1 && f[0] == frameCarry {
			// A follower lacks a batch the leader named: carry them to it.
			n.carryUntil[p.from] = time.Now().Add(time.Second)
			continue
		}
		if n.isRefusal(f) {
			// The leader dropped a batch of this node's (refusal.go).
			n.refused(f)
			continue
		}
		if len(f) >= batchFrameHdr && f[0] == frameBatch {
			// A batch a follower proposed, sent ahead of the leader's
			// append that names it.
			origin := uint64(binary.LittleEndian.Uint32(f[1:]))
			seq := binary.LittleEndian.Uint64(f[5:])
			b := &n.fwdOf(origin)[seq&(fwdSlots-1)]
			b.seq, b.data = seq, n.rxCopy(f[batchFrameHdr:], span{kind: spanUnnamed, at: n.now, fwd: true, origin: origin, seq: seq})
			continue
		}
		m, err := n.decodeMsg(f, p.from)
		if errors.Is(err, errUnnamed) {
			// The batch it names comes on another connection, likely in
			// this same turn: try again after the turn's input.
			n.stats.held++
			p.held = append(p.held, heldMsg{f: append([]byte(nil), f...), at: n.now})
			n.holding = true
			continue
		}
		if err != nil {
			return err
		}
		m.To = new(n.id)
		if m.GetType() == pb.MsgProp && proposesConfChange(m) {
			n.proposeConfChange(m, n.now)
			continue
		}
		if !n.simDeliver(m) {
			continue
		}
		n.noteLanes(p, m)
		if n.leaderDrops(m, p.from) || n.followerDrops(m) {
			continue
		}
		n.step(m)
	}
}

// decodeMsg decodes a message of the peer that said it is from in its
// hello. A message that does not fit its frame, or says it is from
// another member, is errRecord or errPeerFrom: the connection closes, as
// etcd's peer handler drops a message whose sender is not the peer's.
func (n *node) decodeMsg(f []byte, from uint64) (*pb.Message, error) {
	if len(f) < msgHdr+4 {
		return nil, errRecord
	}
	if binary.LittleEndian.Uint64(f[2:]) != from {
		return nil, errPeerFrom
	}
	m := &pb.Message{
		Type:       pb.MessageType(f[0]).Enum(),
		From:       new(binary.LittleEndian.Uint64(f[2:])),
		Term:       new(binary.LittleEndian.Uint64(f[10:])),
		LogTerm:    new(binary.LittleEndian.Uint64(f[18:])),
		Index:      new(binary.LittleEndian.Uint64(f[26:])),
		Commit:     new(binary.LittleEndian.Uint64(f[34:])),
		RejectHint: new(binary.LittleEndian.Uint64(f[42:])),
		Vote:       new(binary.LittleEndian.Uint64(f[50:])),
	}
	if f[1]&1 != 0 {
		m.Reject = new(true)
	}
	k := int(binary.LittleEndian.Uint32(f[58:]))
	at := msgHdr
	if k > (len(f)-at)/entryHdr {
		return nil, errRecord // more entries than the frame holds
	}
	if k > 0 {
		m.Entries = make([]*pb.Entry, k)
		for i := range k {
			if len(f) < at+entryHdr {
				return nil, errRecord
			}
			l := int(binary.LittleEndian.Uint32(f[at+17:]))
			typ := f[at+16]
			if typ&^namedEntry > byte(pb.EntryConfChangeV2) {
				return nil, errRecord
			}
			e := &pb.Entry{
				Term:  new(binary.LittleEndian.Uint64(f[at:])),
				Index: new(binary.LittleEndian.Uint64(f[at+8:])),
				Type:  pb.EntryType(typ &^ namedEntry).Enum(),
			}
			at += entryHdr
			if typ&namedEntry != 0 {
				// The entry names a batch by its origin and sequence:
				// the length's place holds the sequence's low half.
				if len(f) < at+8 {
					return nil, errRecord
				}
				origin := uint64(binary.LittleEndian.Uint32(f[at:]))
				seq := uint64(binary.LittleEndian.Uint32(f[at+4:]))<<32 | uint64(uint32(l))
				at += 8
				b := n.fwdOf(origin)[seq&(fwdSlots-1)]
				if (b.seq != seq || b.data == nil) && planted.On("B33") {
					// Planted: the entry goes to Raft with its name, the
					// batch's key, as its data.
					e.Data = bytes.Clone(f[at-8 : at])
					m.Entries[i] = e
					continue
				}
				if b.seq != seq || b.data == nil {
					return nil, errUnnamed
				}
				e.Data = b.data
				m.Entries[i] = e
				continue
			}
			if len(f) < at+l {
				return nil, errRecord
			}
			if l > 0 {
				e.Data = n.rxCopy(f[at:at+l], entrySpan(m.GetType(), n.now))
			}
			at += l
			m.Entries[i] = e
		}
	}
	if len(f) < at+4 {
		return nil, errRecord
	}
	cl := int(binary.LittleEndian.Uint32(f[at:]))
	at += 4
	if len(f)-at < cl {
		return nil, errRecord
	}
	if cl > 0 {
		m.Context = append([]byte(nil), f[at:at+cl]...)
	}
	return m, nil
}

const namedEntry = 0x80

// entryHdr is an entry's header in a peer frame: its term, index, type
// and length.
const entryHdr = 8 + 8 + 1 + 4

// errPeerFrom is a peer's message that says it is from another member,
// or one from a member removed.
var errPeerFrom = errors.New("a peer's message from a member other than the peer, or removed")

// frameBatch marks a peer frame that carries a follower's batch, after
// [4 origin][8 sequence]; frameCarry asks the leader to carry batches
// instead of naming them.
const (
	batchFrameHdr = 1 + 4 + 8
	frameBatch    = 0xff
	frameCarry    = 0xfe
)

func (n *node) askCarry(leader uint64) {
	if p := n.peersOut[leader]; p != nil && !p.dead {
		p.put([]byte{1, 0, 0, 0, frameCarry})
		n.markDirty(&p.sock)
	}
}

// sendBatch sends a batch this follower proposes to every peer but the
// leader, which gets it in the proposal.
func (n *node) sendBatch(data []byte) {
	seq := binary.LittleEndian.Uint64(data[4:])
	if dropBatches && seq%50 == 0 {
		return // a test of the leader's fallback to carrying batches
	}
	for id, p := range n.peersOut {
		if id == n.lead || p.dead {
			continue
		}
		var h [4 + batchFrameHdr]byte
		binary.LittleEndian.PutUint32(h[0:], uint32(batchFrameHdr+len(data)))
		h[4] = frameBatch
		binary.LittleEndian.PutUint32(h[5:], uint32(n.id))
		binary.LittleEndian.PutUint64(h[9:], seq)
		if len(data) >= growMsg && len(p.out) == p.ow {
			p.growFor(len(h) + len(data))
		}
		p.put(h[:])
		p.put(data)
		n.markDirty(&p.sock)
	}
}

// fwdOf returns the table of batches that node origin proposed.
func (n *node) fwdOf(origin uint64) []fwdBatch {
	if origin == n.id {
		return n.fwd
	}
	t, ok := n.fwdPeers[origin]
	if !ok {
		t = make([]fwdBatch, fwdSlots)
		n.fwdPeers[origin] = t
	}
	return t
}

// entrySpan is the span of an entry's data received in a message of type
// typ. A leader's Raft copies a proposal's entries as it steps them, and a
// follower's sends them on in this turn's Ready: no append ever holds the
// received bytes of a MsgProp.
func entrySpan(typ pb.MessageType, now time.Time) span {
	if typ == pb.MsgProp {
		return span{kind: spanFree}
	}
	return span{kind: spanUnnamed, at: now}
}

var errUnnamed = errors.New("a named entry this node does not have")

// retryHeld decodes again, in order, the messages held behind an append
// that named a batch not here yet. An append whose batch has not come
// within namedWait of the append itself is dropped, and the leader is
// asked to carry batches for a while; Raft resends what this node then
// lacks. Every such append in the queue goes at once: a follower that
// let go of many batches, as one whose disk stalled while the leader
// named them, would otherwise drop one append a turn while new
// heartbeats queue behind the rest, and lose its leader (#706).
func (n *node) retryHeld() {
	n.holding = false
	for _, x := range n.socks {
		p, ok := x.(*peerIn)
		if !ok || len(p.held) == 0 {
			continue
		}
		k, asked := 0, false
		for ; k < len(p.held); k++ {
			h := &p.held[k]
			if len(h.f) == 1 && h.f[0] == frameCarry {
				n.carryUntil[p.from] = time.Now().Add(time.Second)
				continue
			}
			m, err := n.decodeMsg(h.f, p.from)
			if errors.Is(err, errUnnamed) {
				if n.now.Sub(h.at) < namedWait {
					break
				}
				// The batch never came, as when its proposer had no
				// connection to this node yet, or this node let it go.
				if !asked {
					n.askCarry(p.from)
					asked = true
				}
				continue
			}
			if err == nil && n.simDeliver(m) {
				m.To = new(n.id)
				if m.GetType() == pb.MsgProp && proposesConfChange(m) {
					// Held as any proposal of a change, while Raft would
					// drop it (#689's area-4 review).
					n.proposeConfChange(m, h.at)
					continue
				}
				n.noteLanes(p, m)
				if n.leaderDrops(m, p.from) || n.followerDrops(m) {
					continue
				}
				n.step(m)
			}
		}
		clear(p.held[:k])
		p.held = append(p.held[:0], p.held[k:]...)
		if len(p.held) > 0 {
			n.holding = true
		}
	}
}

// namedWait is how long an append that names a batch not here waits for
// it: the batch comes on another peer's connection, usually in the same
// turn.
const namedWait = 100 * time.Millisecond

// rxCopy copies received entry data into the receive ring as span s, or
// to the heap when the ring has no room.
func (n *node) rxCopy(p []byte, s span) []byte {
	if len(p) == 0 {
		return nil
	}
	room := n.rx.reserve(len(p))
	if room == nil {
		n.rx.stats.heap++
		return append([]byte(nil), p...)
	}
	room = slices.Clip(append(room, p...))
	n.rx.commit(room, s)
	return room
}

// dropBatches, from WL_DROP_BATCHES, loses some follower batches on the way
// to the other peers, to test that the leader then carries them.
var dropBatches = os.Getenv("WL_DROP_BATCHES") != ""

// raftApplied is Raft's own applied index. The node's runs ahead of it
// while an apply waits for its commit's sync or a removal of the node's
// own: Raft learns of the entries applied before it only as the apply's
// responses are stepped (storageApplyReady).
func (n *node) raftApplied() uint64 {
	if n.rn == nil {
		return 0
	}
	return n.rn.BasicStatus().Applied
}
