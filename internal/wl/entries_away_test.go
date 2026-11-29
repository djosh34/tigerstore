package wl

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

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
// quarter of heldMax, but for those a fetch reads already. The loop keeps what it fetched within
// that quarter, those Raft needs first, and trim counts it with what the
// storage holds; it forgets it as the log is cut or replaced.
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
	// Fetched: 4 to 6, 1500 bytes of data, past the 900. Raft needs 4
	// first: 4 and 5 are kept.
	s.keepFetched(ents[3:6])
	if fmt.Sprint(s.fetchedOrder) != "[4 5]" || s.fetchedBytes != 900 {
		t.Fatalf("fetched keeps %v, %d bytes; want 4 and 5, 900 bytes", s.fetchedOrder, s.fetchedBytes)
	}
	if got, err := s.Entries(4, 7, 1<<20); err != nil || len(got) != 2 || string(got[1].GetData()) != string(ents[4].GetData()) {
		t.Fatalf("Entries of fetched entries: %d entries, %v", len(got), err)
	}
	// A later fetch: those before it go first.
	s.keepFetched(ents[5:6])
	if fmt.Sprint(s.fetchedOrder) != "[6]" || s.fetchedBytes != 600 {
		t.Fatalf("fetched keeps %v, %d bytes; want 6, 600 bytes", s.fetchedOrder, s.fetchedBytes)
	}
	// 7 to 10 hold 3400 bytes, within heldMax, but not with the 600
	// fetched: trim lets go of 7.
	s.trim(10, 1<<62)
	if s.held+s.fetchedBytes > s.heldMax || s.ents[6].ent != nil || s.ents[7].ent == nil {
		t.Fatalf("trim kept %d bytes held and %d fetched, against heldMax %d", s.held, s.fetchedBytes, s.heldMax)
	}
	s.drop(6)
	if len(s.fetched) != 0 || s.fetchedBytes != 0 {
		t.Fatalf("a cut to 6 left fetched %v", s.fetchedOrder)
	}
	s.keepFetched(ents[6:7])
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
	got, err := s.Entries(3, 7, 1<<20)
	if err != nil || len(got) != 4 || len(s.away) != 0 || s.failed != nil {
		t.Fatalf("Entries of unapplied let-go entries out of the page cache: %d entries, away %v, %v %v; want 4, none away", len(got), s.away, err, s.failed)
	}
	if got, err := s.Entries(1, 7, 1<<20); err != nil || len(got) != 0 || fmt.Sprint(s.away) != "[1 2]" {
		t.Fatalf("Entries of applied let-go entries out of the page cache: %d entries, away %v, %v; want none, 1 and 2 away", len(got), s.away, err)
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
	if len(s.fetched) != 0 || len(s.fetching) != 0 {
		t.Fatalf("fetched %v, fetching %v; want none", s.fetchedOrder, s.fetching)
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
	s.heldMax = 0
	s.trim(n.applied, 1<<62)
	if s.ents[7].ent != nil {
		t.Fatal("trim kept entry 9")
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
