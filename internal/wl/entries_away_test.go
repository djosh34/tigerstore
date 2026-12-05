package wl

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// awayLog is a log whose reads that must not wait find the bytes from
// away on out of the page cache.
type awayLog struct {
	*memLog
	away int64
}

func (l *awayLog) readNoWait(p []byte, off int64) error {
	if off+int64(len(p)) > l.away {
		return errAway
	}
	return l.read(p, off)
}

// Entries Raft asks for, a lagging follower's, whose records the page
// cache lacks are not read on the loop: Raft gets those before them, and
// they are read off it (node.fetchEntries), for Raft's next ask. The
// leader's loop read them there, and stood 1.5 s in a pread behind
// checkpoints' writes (#704). The log is written with O_DIRECT, so its
// records reach the page cache only when read; the test drops the pages
// anyway.
func TestALaggingFollowersEntriesOutOfThePageCacheAreReadOffTheLoop(t *testing.T) {
	was := segSize
	segSize = 1 << 20
	t.Cleanup(func() { segSize = was })
	dir := t.TempDir()
	w, err := openWALRing(sysEnv{}, dir, 256<<10, 4*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	s := newLogStorage(w)
	var ents []*pb.Entry
	for i := uint64(1); i <= 40; i++ {
		e := testEntry(i, 1, strings.Repeat(strconv.FormatUint(i%10, 10), 3000))
		if err := w.write([]*pb.Entry{e}, nil); err != nil {
			t.Fatal(err)
		}
		if err := s.append([]*pb.Entry{e}, w.offs); err != nil {
			t.Fatal(err)
		}
		ents = append(ents, e)
	}
	syncWAL(t, w)
	for _, e := range ents[:30] {
		s.letGo(e)
	}
	s.raftApplied = func() uint64 { return 40 }
	dropPageCache(t, dir)

	got, err := s.Entries(5, 41, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 || s.stats.reads != 0 || s.failed != nil {
		t.Fatalf("Entries of let-go entries out of the page cache returned %d entries, %d read back on the loop (%v); want none", len(got), s.stats.reads, s.failed)
	}
	if len(s.away) == 0 || s.away[0] != 5 {
		t.Fatalf("Entries noted %v to read off the loop, want 5 on", s.away)
	}
	n := &node{wal: w, storage: s}
	if err := n.fetchEntries(); err != nil {
		t.Fatal(err)
	}
	got, err = s.Entries(5, 41, 1<<20)
	if err != nil || s.failed != nil {
		t.Fatal(err, s.failed)
	}
	if len(got) != 36 {
		t.Fatalf("Entries after the fetch returned %d entries, want 36", len(got))
	}
	for k, e := range got {
		if want := ents[4+k]; e.GetIndex() != want.GetIndex() || e.GetTerm() != want.GetTerm() || string(e.GetData()) != string(want.GetData()) {
			t.Fatalf("entry %d came back as index %d term %d with %d bytes", want.GetIndex(), e.GetIndex(), e.GetTerm(), len(e.GetData()))
		}
	}
	if s.stats.fetched != 26 || s.stats.reads != 0 {
		t.Fatalf("%d entries read off the loop and %d on it, want 26 and none", s.stats.fetched, s.stats.reads)
	}
}

// Entries stops at the first let-go entry out of the page cache, and
// notes it and those after it, within the bytes Raft asked for and a
// quarter of heldMax, but for those a fetch reads already. A fetch
// reserves what it reads within that quarter, with what is kept, in index
// order, and trim counts both with what the storage holds. The loop keeps
// what a fetch read until Raft takes it, or for fetchedKeep, and forgets
// it as the log is cut or replaced.
func TestEntriesOutOfThePageCacheAreNotedAndKeptWithinBounds(t *testing.T) {
	l := &awayLog{memLog: &memLog{}}
	s := newLogStorage(l)
	s.heldMax = 3600 // fetched within 900
	var ents []*pb.Entry
	for i := uint64(1); i <= 10; i++ {
		ents = append(ents, testEntry(i, 1, strings.Repeat("x", 100*int(i))))
	}
	storeEntries(t, s, l.memLog, ents...)
	for _, e := range ents[:6] {
		s.letGo(e)
	}
	s.raftApplied = func() uint64 { return 10 }
	l.away = s.ents[3].off - walEntHdr // entries 4 on
	got, err := s.Entries(2, 11, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[1].GetIndex() != 3 || string(got[1].GetData()) != string(ents[2].GetData()) {
		t.Fatalf("Entries returned %d entries, want 2 and 3", len(got))
	}
	// 2 and 3 took 532 of the 1000 bytes, with 16 each: 4 (416) and
	// nothing past it.
	if fmt.Sprint(s.away) != "[4]" {
		t.Fatalf("Entries noted %v, want [4]", s.away)
	}
	s.away = s.away[:0]
	if _, err := s.Entries(4, 11, 1<<20); err != nil {
		t.Fatal(err)
	}
	// 4 and 5 take 932 bytes, past the 900 fetched may keep.
	if fmt.Sprint(s.away) != "[4]" {
		t.Fatalf("Entries noted %v, want [4]", s.away)
	}
	s.heldMax = 8000 // fetched within 2000
	s.away = s.away[:0]
	if _, err := s.Entries(4, 11, 1<<20); err != nil {
		t.Fatal(err)
	}
	// 7 to 10 are held, not let go.
	if fmt.Sprint(s.away) != "[4 5 6]" {
		t.Fatalf("Entries noted %v, want [4 5 6]", s.away)
	}
	s.heldMax = 3600
	s.fetching = map[uint64]bool{4: true, 5: true, 6: true}
	s.away = s.away[:0]
	if _, err := s.Entries(4, 11, 1<<20); err != nil || len(s.away) != 0 {
		t.Fatalf("Entries noted %v of entries a fetch reads already (%v)", s.away, err)
	}
	clear(s.fetching)
	read := func(ws []fetchWant) {
		for k := range ws {
			ws[k].rec = make([]byte, walEntHdr+int(ws[k].e.n))
			ws[k].read = l.read(ws[k].rec, ws[k].e.off-walEntHdr)
		}
	}
	t0 := time.Unix(1000, 0)
	// 4 to 6 noted, 1500 bytes of data, past the 900 the share holds: a
	// fetch reserves 4 and 5, and 6 waits for Raft's next ask.
	s.away = []uint64{6, 4, 5}
	ws := s.reserveAway(t0)
	if len(ws) != 2 || ws[0].i != 4 || ws[1].i != 5 || s.fetchingBytes != 900 || len(s.away) != 0 {
		t.Fatalf("a fetch reserved %d entries, %d bytes, away %v; want 4 and 5, 900 bytes", len(ws), s.fetchingBytes, s.away)
	}
	// trim counts what fetches read under way: 7 to 10 hold 3400 bytes,
	// within heldMax, but not with the 900.
	s.trim(10, 1<<62, t0)
	if s.held+s.fetchedBytes+s.fetchingBytes > s.heldMax || s.ents[6].ent != nil {
		t.Fatalf("trim kept %d bytes held, %d fetched and %d fetching, against heldMax %d", s.held, s.fetchedBytes, s.fetchingBytes, s.heldMax)
	}
	read(ws)
	if err := s.finishFetch(ws, t0); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(s.fetchedOrder) != "[4 5]" || s.fetchedBytes != 900 || s.fetchingBytes != 0 || s.stats.fetched != 2 {
		t.Fatalf("fetched keeps %v, %d bytes, %d reserved, %d read; want 4 and 5, 900 bytes", s.fetchedOrder, s.fetchedBytes, s.fetchingBytes, s.stats.fetched)
	}
	// Kept and not taken: 6 still waits, and nothing Raft has yet to take
	// goes for it.
	s.away = []uint64{6}
	if ws := s.reserveAway(t0.Add(fetchedKeep - time.Millisecond)); len(ws) != 0 || fmt.Sprint(s.fetchedOrder) != "[4 5]" {
		t.Fatalf("a fetch reserved %d entries past the share; fetched %v", len(ws), s.fetchedOrder)
	}
	// Raft takes 4 and 5, which go at once, and asks for 6: it goes now.
	if got, err := s.Entries(4, 7, 1<<20); err != nil || len(got) != 2 || string(got[1].GetData()) != string(ents[4].GetData()) {
		t.Fatalf("Entries of fetched entries: %d entries, %v", len(got), err)
	}
	if len(s.fetched) != 0 || s.fetchedBytes != 0 {
		t.Fatalf("after Raft took 4 and 5, fetched keeps %v, %d bytes; want none (#976's Opus review)", s.fetchedOrder, s.fetchedBytes)
	}
	ws = s.reserveAway(t0)
	if len(ws) != 1 || ws[0].i != 6 || len(s.fetched) != 0 {
		t.Fatalf("after Raft took 4 and 5, a fetch reserved %d entries, fetched %v; want 6 alone", len(ws), s.fetchedOrder)
	}
	read(ws)
	if err := s.finishFetch(ws, t0); err != nil {
		t.Fatal(err)
	}
	// 6 not taken is kept an election timeout, then goes.
	s.makeRoom(t0.Add(fetchedKeep - time.Millisecond))
	if fmt.Sprint(s.fetchedOrder) != "[6]" {
		t.Fatalf("fetched %v before fetchedKeep, want 6", s.fetchedOrder)
	}
	s.makeRoom(t0.Add(fetchedKeep))
	if len(s.fetched) != 0 || s.fetchedBytes != 0 {
		t.Fatalf("fetched %v, %d bytes at fetchedKeep, want none", s.fetchedOrder, s.fetchedBytes)
	}
	s.keepFetched(ents[5:6], t0)
	s.drop(6)
	if len(s.fetched) != 0 || s.fetchedBytes != 0 {
		t.Fatalf("a cut to 6 left fetched %v", s.fetchedOrder)
	}
	s.keepFetched(ents[6:7], t0)
	s.applySnapshot(&pb.SnapshotMetadata{Index: new(uint64(20)), Term: new(uint64(2)), ConfState: &pb.ConfState{}}, "c")
	if len(s.fetched) != 0 || s.fetchedBytes != 0 || len(s.fetchedOrder) != 0 {
		t.Fatalf("a snapshot left fetched %v, %d bytes", s.fetchedOrder, s.fetchedBytes)
	}
}

// Entries answers in full for the entries past Raft's applied index,
// those a start let go before it applied them too, out of the page cache
// or not: Raft's scan of them for a membership change panics on a short
// answer ("got 0 entries"), as gosim's TestLeaseFreeForkTrace did. Up to
// it, the answer stops at the first out of the page cache.
func TestUnappliedEntriesAreAnsweredInFull(t *testing.T) {
	l := &awayLog{memLog: &memLog{}}
	s := newLogStorage(l)
	var ents []*pb.Entry
	for i := uint64(1); i <= 6; i++ {
		ents = append(ents, testEntry(i, 1, strings.Repeat("u", 100)))
	}
	storeEntries(t, s, l.memLog, ents...)
	for _, e := range ents {
		s.letGo(e)
	}
	s.raftApplied = func() uint64 { return 2 }
	s.replayTo = 4 // the start's replay applies up to 4
	got, err := s.Entries(3, 7, 1<<20)
	if err != nil || len(got) != 4 || len(s.away) != 0 || s.failed != nil {
		t.Fatalf("Entries of unapplied let-go entries out of the page cache: %d entries, away %v, %v %v; want 4, none away", len(got), s.away, err, s.failed)
	}
	// Each is counted, 3 and 4 as the start's replay: #1060's rulings want
	// none of the others in the runs that matter.
	if s.stats.replayReads != 2 || s.stats.unappliedReads != 2 {
		t.Fatalf("reads past Raft's applied index counted: %d in the start's replay, %d others; want 2 and 2", s.stats.replayReads, s.stats.unappliedReads)
	}
	if got, err := s.Entries(1, 7, 1<<20); err != nil || len(got) != 0 || fmt.Sprint(s.away) != "[1 2]" {
		t.Fatalf("Entries of applied let-go entries out of the page cache: %d entries, away %v, %v; want none, 1 and 2 away", len(got), s.away, err)
	}
	// A leader's reads of its own recovered entries are its start's replay
	// too (#1060's ruling on #976's Opus review); one past the replay is
	// not.
	s.stats = storageStats{}
	if _, err := s.Entries(3, 7, 1<<20); err != nil {
		t.Fatal(err)
	}
	if s.stats.replayReads != 2 || s.stats.unappliedReads != 2 {
		t.Fatalf("reads of 3 to 6 counted %d in the start's replay, %d others; want 2 and 2", s.stats.replayReads, s.stats.unappliedReads)
	}
	// An append that replaces 4 on: those are not the replay any more.
	storeEntries(t, s, l.memLog, testEntry(4, 2, strings.Repeat("w", 100)))
	if s.replayTo != 3 {
		t.Fatalf("after an append replaced 4 on, the replay runs to %d, want 3", s.replayTo)
	}
	s.applySnapshot(&pb.SnapshotMetadata{Index: new(uint64(2)), Term: new(uint64(1)), ConfState: &pb.ConfState{}}, "c")
	if s.replayTo != 2 {
		t.Fatalf("after a snapshot at 2, the replay runs to %d, want 2", s.replayTo)
	}
}

// offLoopShell runs nothing off the loop: it keeps the work for the test.
type offLoopShell struct {
	shell
	works []func() func() error
}

func (s *offLoopShell) offLoop(work func() func() error) { s.works = append(s.works, work) }

// A fetch whose entry the log's cut let go of while it read keeps
// nothing; one whose record does not check stops the node, as read on the
// loop it did.
func TestAFetchedEntryIsCheckedWhenItComes(t *testing.T) {
	was := segSize
	segSize = 1 << 20
	t.Cleanup(func() { segSize = was })
	w, err := openWALRing(sysEnv{}, t.TempDir(), 256<<10, 4*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	s := newLogStorage(w)
	for i := uint64(1); i <= 20; i++ {
		e := testEntry(i, 1, strings.Repeat("v", 3000))
		if err := w.write([]*pb.Entry{e}, nil); err != nil {
			t.Fatal(err)
		}
		if err := s.append([]*pb.Entry{e}, w.offs); err != nil {
			t.Fatal(err)
		}
		s.letGo(e)
	}
	syncWAL(t, w)
	sh := &offLoopShell{}
	n := &node{wal: w, storage: s, shell: sh}
	s.away = []uint64{2, 3, 4}
	if err := n.fetchEntries(); err != nil || len(sh.works) != 1 {
		t.Fatalf("a fetch ran %d works off the loop: %v", len(sh.works), err)
	}
	if !s.fetching[2] || !s.fetching[3] || !s.fetching[4] || len(s.away) != 0 {
		t.Fatalf("fetching %v, away %v", s.fetching, s.away)
	}
	done := sh.works[0]()
	// Meanwhile the log was cut past 4.
	s.drop(4)
	if err := done(); err != nil {
		t.Fatal(err)
	}
	if len(s.fetched) != 0 || len(s.fetching) != 0 || s.fetchingBytes != 0 {
		t.Fatalf("fetched %v, fetching %v, %d bytes reserved; want none", s.fetchedOrder, s.fetching, s.fetchingBytes)
	}
	// The reads came back, though the cut let their entries go: the
	// count is of reads done off the loop, not of entries kept (#976's
	// Astra review).
	if s.stats.fetched != 3 {
		t.Fatalf("%d entries counted read off the loop, want 3", s.stats.fetched)
	}
	// Entry 6's record names another term than the storage's.
	s.ents[1].term = 2 // entry 6, past the cut to 4
	s.away = []uint64{5, 6}
	sh.works = nil
	if err := n.fetchEntries(); err != nil {
		t.Fatal(err)
	}
	if err := sh.works[0]()(); !errors.Is(err, ErrBadEntry) || s.fetched[6] != nil {
		t.Fatalf("a fetched record that does not check: %v, want %v", err, ErrBadEntry)
	}
}

// A node's applied index runs ahead of Raft's while an apply waits for
// its commit's sync or a removal of the node's own: Raft learns of the
// entries applied before it only as the apply's responses are stepped
// (storageApplyReady). The storage answers short only up to Raft's own:
// past it, Raft's scan for a membership change, as a follower campaigns
// on its election timeout or a leader's MsgTimeoutNow, panicked on a
// short answer ("got 0 entries", #976's review). Here Raft applied to 5,
// the node to 9, and every record is out of the page cache.
func TestACampaignWhileAnApplyWaitsReadsTheUnappliedEntriesInFull(t *testing.T) {
	l := &awayLog{memLog: &memLog{}}
	s := newLogStorage(l)
	s.snapIndex, s.snapTerm = 1, 1
	s.hs = &pb.HardState{Term: new(uint64(1)), Commit: new(uint64(10))}
	s.cs = &pb.ConfState{Voters: []uint64{1}}
	var ents []*pb.Entry
	for i := uint64(2); i <= 10; i++ {
		ents = append(ents, testEntry(i, 1, strings.Repeat("a", 100)))
	}
	storeEntries(t, s, l.memLog, ents...)
	rn, err := raft.NewRawNode(&raft.Config{
		ID: 1, ElectionTick: 10, HeartbeatTick: 1, Storage: s, Applied: 5,
		AsyncStorageWrites: true, MaxSizePerMsg: 1 << 20, MaxInflightMsgs: 256,
	})
	if err != nil {
		t.Fatal(err)
	}
	n := &node{rn: rn, storage: s, applied: 9}
	s.raftApplied = n.raftApplied
	// Let go past Raft's applied index, as the ring lets go of a follower's
	// entries once durable, and a start of its log's (trim no longer does,
	// #976's re-check; TestTrimKeepsEntriesPastRaftsApplied).
	for _, e := range ents {
		s.letGo(e)
	}
	// On a short answer Raft panics here, and the test fails with it.
	if err := rn.Campaign(); err != nil {
		t.Fatal(err)
	}
	if s.failed != nil || len(s.away) != 0 {
		t.Fatalf("the campaign's scan: %v, away %v", s.failed, s.away)
	}
}

// slowStorage is a MemoryStorage whose entries from away on are out of the
// page cache: Entries returns those before them, none maybe, as
// logStorage does.
type slowStorage struct {
	*raft.MemoryStorage
	away uint64
}

func (s *slowStorage) Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error) {
	ents, err := s.MemoryStorage.Entries(lo, hi, maxSize)
	for k, e := range ents {
		if e.GetIndex() >= s.away {
			return ents[:k], err
		}
	}
	return ents, err
}

// etcd's Raft takes a short answer of Entries, an empty one too, as it
// is: it sends no snapshot for it, and sends the entries at the
// follower's next answer once Entries has them (#704). Raft's Storage
// says Entries returns at least one entry; logStorage relies on Raft not
// holding it to that, which an upgrade of Raft that did would fail here
// rather than in a node.
func TestAnEmptyEntriesSendsNoSnapshot(t *testing.T) {
	ms := raft.NewMemoryStorage()
	if err := ms.ApplySnapshot(&pb.Snapshot{Metadata: &pb.SnapshotMetadata{
		Index: new(uint64(1)), Term: new(uint64(1)), ConfState: &pb.ConfState{Voters: []uint64{1, 2}},
	}}); err != nil {
		t.Fatal(err)
	}
	var ents []*pb.Entry
	for i := uint64(2); i <= 20; i++ {
		ents = append(ents, &pb.Entry{Index: new(i), Term: new(uint64(1)), Data: []byte("v")})
	}
	if err := ms.Append(ents); err != nil {
		t.Fatal(err)
	}
	if err := ms.SetHardState(&pb.HardState{Term: new(uint64(1)), Commit: new(uint64(20))}); err != nil {
		t.Fatal(err)
	}
	st := &slowStorage{MemoryStorage: ms, away: 1 << 62}
	rn, err := raft.NewRawNode(&raft.Config{
		ID: 1, ElectionTick: 10, HeartbeatTick: 1, Storage: st, Applied: 20,
		MaxSizePerMsg: 1 << 20, MaxInflightMsgs: 256,
	})
	if err != nil {
		t.Fatal(err)
	}
	var sent []*pb.Message
	ready := func() {
		for rn.HasReady() {
			rd := rn.Ready()
			if err := ms.Append(rd.Entries); err != nil {
				t.Fatal(err)
			}
			if !raft.IsEmptyHardState(rd.HardState) {
				if err := ms.SetHardState(rd.HardState); err != nil {
					t.Fatal(err)
				}
			}
			sent = append(sent, rd.Messages...)
			rn.Advance(rd)
		}
	}
	if err := rn.Campaign(); err != nil {
		t.Fatal(err)
	}
	ready()
	if err := rn.Step(&pb.Message{Type: pb.MessageType_MsgVoteResp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(2))}); err != nil {
		t.Fatal(err)
	}
	ready()
	if rn.Status().RaftState != raft.StateLeader {
		t.Fatalf("node 1 is %v, want the leader", rn.Status().RaftState)
	}
	// Follower 2 holds entries to 3: its answer has the leader send from
	// 4, whose record is out of the page cache.
	st.away = 4
	sent = nil
	reject := &pb.Message{
		Type: pb.MessageType_MsgAppResp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(2)),
		Index: new(uint64(20)), Reject: new(true), RejectHint: new(uint64(3)), LogTerm: new(uint64(1)),
	}
	if err := rn.Step(reject); err != nil {
		t.Fatal(err)
	}
	ready()
	for _, m := range sent {
		if m.GetType() == pb.MessageType_MsgSnap || len(m.GetEntries()) > 0 {
			t.Fatalf("an empty Entries sent %v with %d entries", m.GetType(), len(m.GetEntries()))
		}
	}
	// Fetched: the follower's next answer, a heartbeat's, takes them.
	st.away = 1 << 62
	sent = nil
	if err := rn.Step(&pb.Message{Type: pb.MessageType_MsgHeartbeatResp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(2))}); err != nil {
		t.Fatal(err)
	}
	ready()
	var app *pb.Message
	for _, m := range sent {
		if m.GetType() == pb.MessageType_MsgSnap {
			t.Fatal("the leader sent a snapshot")
		}
		if m.GetType() == pb.MessageType_MsgApp && len(m.GetEntries()) > 0 {
			app = m
		}
	}
	if app == nil || app.GetEntries()[0].GetIndex() != 4 {
		t.Fatalf("after the heartbeat's answer the leader sent %v, want an append from 4", sent)
	}
}

// Two followers that lag on disjoint ranges, asking in turn, each with a
// fetch done before the other asks, both get their entries: a fetch
// never lets go of entries Raft has yet to take for its own. Here the
// share holds one follower's fetch, not both: a fetch that made room by
// the oldest let each one's entries go for the other's, and 48 asks
// delivered none (#976's Astra review). Now the second follower's fetch
// waits while the first's entries are kept, and as the first takes each
// and fetches its next in the same ask, the second is served once the
// first has caught up and asks no more (#976's re-check). The page cache
// holds none of the records, as on a file system that refuses
// RWF_NOWAIT.
func TestTwoFollowersAskingInTurnBothGetTheirEntries(t *testing.T) {
	l := &awayLog{memLog: &memLog{}}
	s := newLogStorage(l)
	s.heldMax = 6000 // a share of 1500: one fetch of one entry, not two
	var ents []*pb.Entry
	for i := uint64(1); i <= 40; i++ {
		ents = append(ents, testEntry(i, 1, strings.Repeat("y", 1000)))
	}
	storeEntries(t, s, l.memLog, ents...)
	for _, e := range ents {
		s.letGo(e)
	}
	s.raftApplied = func() uint64 { return 40 }
	now := time.Unix(1000, 0)
	fetch := func() {
		ws := s.reserveAway(now)
		for k := range ws {
			ws[k].rec = make([]byte, walEntHdr+int(ws[k].e.n))
			ws[k].read = l.read(ws[k].rec, ws[k].e.off-walEntHdr)
		}
		if err := s.finishFetch(ws, now); err != nil {
			t.Fatal(err)
		}
		if used := s.fetchedBytes + s.fetchingBytes; used > s.fetchedMax() {
			t.Fatalf("fetched and fetching hold %d bytes, past the share's %d", used, s.fetchedMax())
		}
	}
	next := [2]uint64{2, 20} // each follower's next entry
	asks := 0
	want := [2]uint64{10, 28}
	caughtUp, secondServed := -1, -1 // the asks at which the first caught up, and the second got an entry
	// The asks count the turns of a follower that asks no more: 96 hold
	// both, in turn.
	for ; asks < 96 && (next[0] < want[0] || next[1] < want[1]); asks++ {
		f := asks % 2
		if next[f] >= want[f] {
			continue // caught up: it asks no more
		}
		got, err := s.Entries(next[f], next[f]+2, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		next[f] += uint64(len(got))
		if f == 0 && next[0] >= want[0] && caughtUp < 0 {
			caughtUp = asks
		}
		if f == 1 && len(got) > 0 && secondServed < 0 {
			secondServed = asks
		}
		fetch()
		if asks == 1 && (s.fetched[2] == nil || s.fetched[20] != nil) {
			// The share holds the first follower's entry, which it has yet
			// to take: the second's fetch waits, and it stays.
			t.Fatalf("after the second follower's ask, fetched %v; want the first's 2 alone", s.fetchedOrder)
		}
		now = now.Add(tickEvery)
	}
	if next[0] < want[0] || next[1] < want[1] {
		t.Fatalf("after %d asks in turn, the followers got to %d and %d, want 10 and 28", asks, next[0], next[1])
	}
	// In turn: the second is served once the first has caught up, which
	// delays it and does not starve it (#1060's ruling).
	if secondServed < caughtUp {
		t.Fatalf("the second follower got its first entry at ask %d, before the first caught up at %d; want in turn", secondServed, caughtUp)
	}
	t.Logf("both followers got 8 entries each in %d asks: the first caught up at ask %d, the second got its first at %d", asks, caughtUp, secondServed)
}

// A read that must not wait, of bytes the stage holds, copies them from
// the stage once it chose it: read chose again, and with the helper
// moving durableEnd past the bytes in between, it read them from the
// disk, and waited (#976's Astra review). The hook moves durableEnd on
// there, and makes any read of a segment fail.
func TestAReadThatMustNotWaitTakesTheStageItChose(t *testing.T) {
	was := segSize
	segSize = 1 << 20
	t.Cleanup(func() { segSize = was })
	w, err := openWALRing(sysEnv{}, t.TempDir(), 256<<10, 4*segSize, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	e := testEntry(1, 1, strings.Repeat("s", 300))
	if err := w.write([]*pb.Entry{e}, nil); err != nil {
		t.Fatal(err)
	}
	syncWAL(t, w)
	off := w.offs[0] - walEntHdr
	if off < w.durableEnd() {
		t.Fatalf("the record at %d is before durableEnd %d: not in the stage", off, w.durableEnd())
	}
	want := make([]byte, walEntHdr+300)
	w.readStage(want, off)
	// rfds under w.mu: the log's segment maker appends to it as it runs
	// (makeSegments), which -race caught (#976's PR ci).
	done := w.done.Load()
	var fds []int
	stageReadHook = func(w *wal) {
		w.done.Store(w.off + block)
		w.mu.Lock()
		fds, w.rfds = w.rfds, []int{-1}
		w.mu.Unlock()
	}
	t.Cleanup(func() { stageReadHook = nil })
	got := make([]byte, len(want))
	err = w.readNoWait(got, off)
	if fds != nil {
		w.mu.Lock()
		w.rfds = append(fds, w.rfds[1:]...)
		w.mu.Unlock()
	}
	w.done.Store(done)
	if err != nil || string(got) != string(want) {
		t.Fatalf("a read that must not wait, of the stage's bytes, with durableEnd moved past them: %v, %d bytes match", err, len(got))
	}
}

// An entry a fetch reads that Raft got meanwhile from the page cache,
// which the fetch's own read may fill, is not kept when the fetch comes:
// Raft is past it and never takes it, and kept it held the share an
// election timeout, so that a 64 MiB catch-up under writes took 14.5 s
// in place of 0.7 s, a fetch a second (#976's catch-up measurement).
func TestAFetchedEntryRaftGotMeanwhileIsNotKept(t *testing.T) {
	l := &awayLog{memLog: &memLog{}}
	s := newLogStorage(l)
	s.heldMax = 8000
	var ents []*pb.Entry
	for i := uint64(1); i <= 10; i++ {
		ents = append(ents, testEntry(i, 1, strings.Repeat("z", 400)))
	}
	storeEntries(t, s, l.memLog, ents...)
	for _, e := range ents {
		s.letGo(e)
	}
	s.raftApplied = func() uint64 { return 10 }
	if got, err := s.Entries(4, 11, 1<<20); err != nil || len(got) != 0 {
		t.Fatalf("Entries out of the page cache: %d entries, %v", len(got), err)
	}
	now := time.Unix(1000, 0)
	ws := s.reserveAway(now)
	if len(ws) == 0 {
		t.Fatal("no fetch reserved")
	}
	// The fetch reads; the page cache now holds the records, and Raft
	// gets them on the loop before the fetch comes back.
	l.away = 1 << 40
	if got, err := s.Entries(4, 11, 1<<20); err != nil || len(got) != 7 {
		t.Fatalf("Entries from the page cache: %d entries, %v; want 7", len(got), err)
	}
	for k := range ws {
		ws[k].rec = make([]byte, walEntHdr+int(ws[k].e.n))
		ws[k].read = l.read(ws[k].rec, ws[k].e.off-walEntHdr)
	}
	if err := s.finishFetch(ws, now); err != nil {
		t.Fatal(err)
	}
	if len(s.fetched) != 0 || s.fetchedBytes != 0 || s.fetchingBytes != 0 || len(s.served) != 0 {
		t.Fatalf("after Raft got them meanwhile, the fetch kept %v, %d bytes, %d reserved, served %v; want none", s.fetchedOrder, s.fetchedBytes, s.fetchingBytes, s.served)
	}
}

// A fetch reserves nothing past an entry that does not fit the share:
// reserved past it, those after it held the share while it waited, and
// its follower waited an election timeout (#976's Opus review). The entry
// kept is below the one refused, another follower's, which a refusal does
// not let go of (letGoAbove lets go of those above it).
func TestAFetchReservesNothingPastAnEntryThatDoesNotFit(t *testing.T) {
	l := &awayLog{memLog: &memLog{}}
	s := newLogStorage(l)
	s.heldMax = 3600 // a share of 900
	ents := []*pb.Entry{
		testEntry(1, 1, strings.Repeat("a", 500)),
		testEntry(2, 1, strings.Repeat("b", 500)),
		testEntry(3, 1, strings.Repeat("c", 100)),
	}
	storeEntries(t, s, l.memLog, ents...)
	for _, e := range ents {
		s.letGo(e)
	}
	now := time.Unix(1000, 0)
	s.keepFetched(ents[0:1], now) // 500 bytes kept, below 2
	s.away = []uint64{3, 2}
	if ws := s.reserveAway(now); len(ws) != 0 || s.fetchingBytes != 0 || fmt.Sprint(s.fetchedOrder) != "[1]" {
		t.Fatalf("with 2 past the share, a fetch reserved %d entries, %d bytes, kept %v; want none, 1 kept", len(ws), s.fetchingBytes, s.fetchedOrder)
	}
}

// trim lets go of no entry past Raft's own applied index, though the
// node's runs ahead of it while an apply waits: Entries answers short
// only up to Raft's, and a leader read one it let go back on its loop
// (#976's re-check). It lets go of the fetched entries Raft did not take
// within fetchedKeep too, which waited for a next fetch before.
func TestTrimKeepsEntriesPastRaftsApplied(t *testing.T) {
	l := &awayLog{memLog: &memLog{}}
	s := newLogStorage(l)
	var ents []*pb.Entry
	for i := uint64(1); i <= 9; i++ {
		ents = append(ents, testEntry(i, 1, strings.Repeat("t", 100)))
	}
	storeEntries(t, s, l.memLog, ents...)
	s.raftApplied = func() uint64 { return 5 }
	s.heldMax = 0
	t0 := time.Unix(1000, 0)
	s.trim(9, 1<<62, t0) // the node applied to 9, Raft to 5
	for i, e := range s.ents {
		if let := e.ent == nil; let != (i+1 <= 5) {
			t.Fatalf("after a trim with the node at 9 and Raft at 5, entry %d let go: %v", i+1, let)
		}
	}
	s.keepFetched([]*pb.Entry{testEntry(3, 1, "x")}, t0)
	s.trim(9, 1<<62, t0.Add(fetchedKeep))
	if len(s.fetched) != 0 || s.fetchedBytes != 0 {
		t.Fatalf("a trim at fetchedKeep left fetched %v, %d bytes", s.fetchedOrder, s.fetchedBytes)
	}
}

// A let-go entry larger than the whole share is fetched when nothing else
// is kept or under way: refused for its size, it could never be, and its
// follower would stop for good (the manager's check on #976). At
// production sizes: the least share is 1 MiB, a quarter of the least
// held entries, and etcd's request limit allows an entry of about
// 1.5 MiB.
func TestALetGoEntryLargerThanTheShareIsFetched(t *testing.T) {
	l := &awayLog{memLog: &memLog{}}
	s := newLogStorage(l)
	s.heldMax = 4 << 20                                // a share of 1 MiB
	big := testEntry(2, 1, strings.Repeat("L", 3<<19)) // 1.5 MiB
	ents := []*pb.Entry{testEntry(1, 1, "a"), big, testEntry(3, 1, "c")}
	storeEntries(t, s, l.memLog, ents...)
	for _, e := range ents {
		s.letGo(e)
	}
	s.raftApplied = func() uint64 { return 3 }
	if got, err := s.Entries(2, 4, 1<<20); err != nil || len(got) != 0 || fmt.Sprint(s.away) != "[2]" {
		t.Fatalf("Entries of a let-go 1.5 MiB entry out of the page cache: %d entries, away %v, %v; want none, 2 away", len(got), s.away, err)
	}
	now := time.Unix(1000, 0)
	ws := s.reserveAway(now)
	if len(ws) != 1 || ws[0].i != 2 {
		t.Fatalf("a fetch reserved %d entries for a 1.5 MiB entry and a 1 MiB share, want it", len(ws))
	}
	ws[0].rec = make([]byte, walEntHdr+int(ws[0].e.n))
	ws[0].read = l.read(ws[0].rec, ws[0].e.off-walEntHdr)
	if err := s.finishFetch(ws, now); err != nil {
		t.Fatal(err)
	}
	got, err := s.Entries(2, 4, 1<<20)
	if err != nil || len(got) == 0 || got[0].GetIndex() != 2 || len(got[0].GetData()) != 3<<19 {
		t.Fatalf("Entries after the fetch: %d entries, %v; want the 1.5 MiB entry 2", len(got), err)
	}
}

// A fetch refused for entry i lets go of the kept entries above i, and is
// reserved at once: Raft, its progress fallen back below a kept entry, can
// take none above i before i, and the kept one held the share against i
// until it expired, so that a follower caught up an entry a fetchedKeep
// (#976's dispatched ci, race-sim; the manager's approval). The share
// holds one entry; Raft took 5, fetched 6 ahead, and asks for 5 again.
func TestARefusedFetchLetsGoOfKeptEntriesAboveIt(t *testing.T) {
	l := &awayLog{memLog: &memLog{}}
	s := newLogStorage(l)
	s.heldMax = 6000 // a share of 1500: one entry of 1000
	var ents []*pb.Entry
	for i := uint64(1); i <= 8; i++ {
		ents = append(ents, testEntry(i, 1, strings.Repeat("r", 1000)))
	}
	storeEntries(t, s, l.memLog, ents...)
	for _, e := range ents {
		s.letGo(e)
	}
	s.raftApplied = func() uint64 { return 8 }
	now := time.Unix(1000, 0)
	fetch := func() []fetchWant {
		ws := s.reserveAway(now)
		for k := range ws {
			ws[k].rec = make([]byte, walEntHdr+int(ws[k].e.n))
			ws[k].read = l.read(ws[k].rec, ws[k].e.off-walEntHdr)
		}
		if err := s.finishFetch(ws, now); err != nil {
			t.Fatal(err)
		}
		return ws
	}
	// Raft sent up to 5 and asks ahead for 6: kept.
	s.away = []uint64{6}
	fetch()
	if fmt.Sprint(s.fetchedOrder) != "[6]" {
		t.Fatalf("fetched %v, want 6", s.fetchedOrder)
	}
	// Its progress falls back: it asks for 5 again, at the same instant.
	if got, err := s.Entries(5, 9, 1<<20); err != nil || len(got) != 0 {
		t.Fatalf("Entries of 5 out of the page cache: %d entries, %v", len(got), err)
	}
	if ws := fetch(); len(ws) != 1 || ws[0].i != 5 {
		t.Fatalf("a fetch for 5 with 6 kept reserved %d entries; want 5 at once, not after fetchedKeep", len(ws))
	}
	if got, err := s.Entries(5, 9, 1<<20); err != nil || len(got) == 0 || got[0].GetIndex() != 5 {
		t.Fatalf("Entries after the fetch of 5: %d entries, %v; want 5", len(got), err)
	}
}
