package wl

import (
	"errors"
	"slices"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// logEntries appends normal entries up to before ents, then ents, to n's
// storage, as the log wrote them.
func logEntries(t *testing.T, n *node, ents ...*pb.Entry) {
	t.Helper()
	l := n.storage.log.(*memLog)
	var all []*pb.Entry
	for i := n.storage.lastIndex() + 1; i < ents[0].GetIndex(); i++ {
		all = append(all, &pb.Entry{Index: new(i), Term: new(uint64(2))})
	}
	for _, e := range append(all, ents...) {
		if err := n.storage.append([]*pb.Entry{e}, []int64{addRecord(l, e)}); err != nil {
			t.Fatal(err)
		}
	}
}

// startReplay lets go of the membership changes the start applied, as
// the start does once it recovered its log.
func startReplay(t *testing.T, n *node) {
	t.Helper()
	n.storage.confsApplied(n.applied)
}

// memberChangeOf is entry index, a change of member m of kind typ.
func memberChangeOf(t *testing.T, index uint64, typ pb.ConfChangeType, m *member) *pb.Entry {
	t.Helper()
	data, err := proto.Marshal(&pb.ConfChange{Type: typ.Enum(), NodeId: new(m.id), Context: ccContext(0, 0, m)})
	if err != nil {
		t.Fatal(err)
	}
	return &pb.Entry{Index: new(index), Term: new(uint64(2)), Type: pb.EntryConfChange.Enum(), Data: data}
}

// #992's review (Astra's 2, Opus's 1): voters 1 and 2, learner 3. Node 1
// runs past its start's replay, and its removal is logged at 9, its apply
// waiting for the commit's sync. The learner applied it and tells node 1
// so: the learner has no vote, and leader 2 may crash before its own
// commit is durable and need node 1's vote again (#950). Node 1 must not
// stop on that notice: it applies the removal and fences it.
func TestARunningFollowerWithItsRemovalLoggedIgnoresALearnersNotice(t *testing.T) {
	n := replayingNode(t, []member{{id: 1}, {id: 2}, {id: 3, learner: true}}, 8)
	n.commit = 8
	logEntries(t, n, &pb.Entry{Index: new(uint64(8)), Term: new(uint64(2))})
	startReplay(t, n) // the start, long before the removal came
	logEntries(t, n, memberChange(t, 9, pb.ConfChangeRemoveNode, n.id))
	n.removalNotice(3)
	if n.stopErr != nil {
		t.Fatalf("a learner's notice stopped a running voter with its own removal logged and not applied: %v", n.stopErr)
	}
	n.wal.durableHS = &pb.HardState{Commit: new(uint64(9))}
	if err := n.storageApply(&pb.Message{Entries: []*pb.Entry{memberChange(t, 9, pb.ConfChangeRemoveNode, n.id)}}); err != nil || n.selfRemoval.apply == nil || n.selfRemoval.ready {
		t.Fatalf("the removal was not fenced at its apply, or the learner's notice counted: %v", err)
	}
	n.removalNotice(2)
	if !n.selfRemoval.ready {
		t.Fatal("voter 2's notice did not release the removal")
	}
}

// #992's review (Astra's 4, Opus's 4): node 1, a learner, replays a log
// that holds its own removal; voters 2 and 3 count it no vote. One voter's
// notice stops it: the other may be down, and the voter that applied the
// removal refuses the learner, so its replay never reaches the removal.
func TestALearnerWithItsRemovalLoggedStopsOnOneNotice(t *testing.T) {
	n := replayingNode(t, []member{{id: 1, learner: true}, {id: 2}, {id: 3}}, 9)
	n.commit = 8
	logEntries(t, n, memberChange(t, 9, pb.ConfChangeRemoveNode, n.id))
	startReplay(t, n)
	n.removalNotice(2)
	if !errors.Is(n.stopErr, ErrRemoved) {
		t.Fatal("a learner with its removal logged waited for a quorum of voters' notices")
	}
}

// #992's review (Astra's 3): voters 1 and 2. Two adds of voters 4 and 5,
// with voter 2's peer URL, were logged and are refused at their apply;
// then node 1's removal. Node 1 starts below them. The voters at its
// removal are 1 and 2, as the apply takes the changes: voter 2, which
// applied the removal and refuses node 1, sends the notice, and that is a
// quorum with node 1's own. Counted as voters, the refused adds asked for
// three notices, and node 1 waited for good.
func TestAReplayLeavesOutTheAddsItsApplyRefuses(t *testing.T) {
	two := []string{"https://two:2380"}
	n := replayingNode(t, []member{{id: 1}, {id: 2, peerURLs: two}}, 8)
	logEntries(t, n,
		memberChangeOf(t, 9, pb.ConfChangeAddNode, &member{id: 4, peerURLs: two}),
		memberChangeOf(t, 10, pb.ConfChangeAddNode, &member{id: 5, peerURLs: two}),
		memberChange(t, 11, pb.ConfChangeRemoveNode, n.id))
	startReplay(t, n)
	n.removalNotice(2)
	if !errors.Is(n.stopErr, ErrRemoved) {
		t.Fatal("the notice of voter 2, a quorum with node 1's own of the voters at its removal, did not stop node 1: the adds its apply refuses counted")
	}
}

// A notice while the node holds a long unapplied log, its data let go,
// reads none of it back: the scan for the node's own removal reads the
// changes the storage keeps (#992's ruling; the loop's reads #976 took
// out, #1064). The removal is found all the same.
func TestANoticeReadsNoLogBackForAPendingRemoval(t *testing.T) {
	n := replayingNode(t, []member{{id: 1}, {id: 2}, {id: 3, learner: true}}, 8)
	n.commit = 8
	logEntries(t, n, &pb.Entry{Index: new(uint64(8)), Term: new(uint64(2))})
	startReplay(t, n)
	const backlog = 20000
	logEntries(t, n, memberChangeOf(t, 9+backlog/2, pb.ConfChangeAddLearnerNode, &member{id: 4}))
	logEntries(t, n, memberChange(t, 9+backlog, pb.ConfChangeRemoveNode, n.id))
	for i := n.storage.snapIndex + 1; i <= n.storage.lastIndex(); i++ {
		if e := n.storage.ents[i-n.storage.snapIndex-1].ent; e != nil {
			n.storage.letGo(e)
		}
	}
	reads := n.storage.stats.reads
	n.removalNotice(3)
	if got := n.storage.stats.reads - reads; got != 0 {
		t.Fatalf("a notice read %d entries back from the log, with %d unapplied", got, backlog)
	}
	if n.stopErr != nil {
		t.Fatalf("a learner's notice stopped a voter with its own removal logged %d entries past its applied index: %v", backlog, n.stopErr)
	}
	if index, voters, learner := n.pendingRemoval(); index != 9+backlog || len(voters) != 2 || learner {
		t.Fatalf("the pending removal is at %d with voters %v, learner %v; want node 1's own at %d with voters 1 and 2", index, voters, learner, 9+backlog)
	}
}

// The storage keeps the membership changes past what was applied, with
// their data: a start's recovery takes them from the log's records, an
// append that replaces the log's tail lets go of those it replaces, and
// an apply, a compaction and a snapshot of those they cover.
func TestTheStorageKeepsItsMembershipChangesInMemory(t *testing.T) {
	change := func(i uint64) []byte { return memberChange(t, i, pb.ConfChangeRemoveNode, 9).GetData() }
	indexes := func(s *logStorage) (got []uint64) {
		for _, c := range s.confs {
			got = append(got, c.index)
		}
		return got
	}
	s := newLogStorage(&memLog{})
	for i := uint64(1); i <= 6; i++ {
		r := &walRecord{kind: recEntry, index: i, term: 1, typ: pb.EntryNormal, off: int64(i) * 100}
		if i%2 == 0 {
			r.typ, r.data = pb.EntryConfChange, change(i)
		}
		if err := s.restore(r); err != nil {
			t.Fatal(err)
		}
		// A record's data is valid until the next record is read.
		clear(r.data)
	}
	if got := indexes(s); !slices.Equal(got, []uint64{2, 4, 6}) {
		t.Fatalf("a start's recovery kept the changes at %v, want 2, 4 and 6", got)
	}
	if string(s.confs[2].data) != string(change(6)) {
		t.Fatal("the change recovered at 6 kept the record's buffer, which the next record reuses")
	}
	// A later record of index 4 replaces 4 on, as the append that wrote it
	// did.
	if err := s.restore(&walRecord{kind: recEntry, index: 4, term: 2, typ: pb.EntryNormal, off: 700}); err != nil {
		t.Fatal(err)
	}
	if got := indexes(s); !slices.Equal(got, []uint64{2}) {
		t.Fatalf("a recovered record that replaced 4 on left the changes at %v, want 2", got)
	}
	l := &memLog{}
	s = newLogStorage(l)
	for i := uint64(1); i <= 6; i++ {
		e := &pb.Entry{Index: new(i), Term: new(uint64(1))}
		if i%2 == 0 {
			e.Type, e.Data = pb.EntryConfChange.Enum(), change(i)
		}
		if err := s.append([]*pb.Entry{e}, []int64{addRecord(l, e)}); err != nil {
			t.Fatal(err)
		}
	}
	e := &pb.Entry{Index: new(uint64(5)), Term: new(uint64(2))}
	if err := s.append([]*pb.Entry{e}, []int64{addRecord(l, e)}); err != nil {
		t.Fatal(err)
	}
	if got := indexes(s); !slices.Equal(got, []uint64{2, 4}) {
		t.Fatalf("an append that replaced 5 on left the changes at %v, want 2 and 4", got)
	}
	if string(s.confs[1].data) != string(change(4)) {
		t.Fatal("the change at 4 kept other data than its entry's")
	}
	s.confsApplied(2)
	if got := indexes(s); !slices.Equal(got, []uint64{4}) {
		t.Fatalf("the apply of 2 left the changes at %v, want 4", got)
	}
	s.drop(4)
	if got := indexes(s); len(got) != 0 {
		t.Fatalf("a compaction through 4 left the changes at %v", got)
	}
	e = &pb.Entry{Index: new(uint64(6)), Term: new(uint64(2)), Type: pb.EntryConfChange.Enum(), Data: change(6)}
	if err := s.append([]*pb.Entry{e}, []int64{addRecord(l, e)}); err != nil {
		t.Fatal(err)
	}
	s.applySnapshot(&pb.SnapshotMetadata{Index: new(uint64(10)), Term: new(uint64(2))}, "ckpt")
	if got := indexes(s); len(got) != 0 {
		t.Fatalf("a snapshot at 10 left the changes at %v", got)
	}
}
