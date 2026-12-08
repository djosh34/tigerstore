package wl

import (
	"bytes"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

// #1100: a leader with a ring of 1 MiB and a follower that announced one
// of 128 KiB. With no entry committed past the first, the leader takes
// two puts of 52,000 bytes, which the follower's ring holds with a
// segment, and not a third: three are 156 KB, which that ring could never
// hold, and the follower cannot cut past an entry that is not committed.
// Before, the leader's room was its own ring's alone, and a suffix
// carried across an election stranded the follower for good. With rings
// of one size the room is the node's own.
func TestALeaderTakesNoMoreUncommittedLogThanTheSmallestRingHolds(t *testing.T) {
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	n, l := testNode(t)
	n.rn = newTestRawNode(t) // its commit is entry 1
	n.wal.ring = &ringInfo{segs: 64, segSize: segSize}
	n.members = []member{{id: 1, ring: 64 * segSize}, {id: 2, ring: 8 * segSize}}
	put := bytes.Repeat([]byte("v"), 52_000)
	need := int64(len(put)) + walEntHdr + ringRecordSlack
	add := func(index uint64, data []byte) {
		e := &pb.Entry{Index: new(index), Term: new(uint64(1)), Data: data}
		if err := n.storage.append([]*pb.Entry{e}, []int64{addRecord(l, e)}); err != nil {
			t.Fatal(err)
		}
		n.wal.off = int64(len(l.b))
	}
	add(1, []byte("committed"))
	for i := uint64(2); i <= 3; i++ {
		if room := n.writeRoom(); need+n.ringTaken() > room {
			t.Fatalf("put %d of 52,000 bytes has no room: %d bytes, with %d uncommitted; the smallest ring holds two", i-1, room, n.wal.off)
		}
		add(i, put)
	}
	if room := n.writeRoom(); need+n.ringTaken() <= room {
		t.Fatalf("a third put of 52,000 bytes is taken with two uncommitted: room %d of the leader's own %d; a ring of %d bytes never holds the three", room, n.wal.ringRoom(), 8*segSize)
	}
	n.members[1].ring = 64 * segSize
	if room := n.writeRoom(); room != n.wal.ringRoom() {
		t.Fatalf("with rings of one size the room is %d, not the node's own %d", room, n.wal.ringRoom())
	}
}

// A member's announcement carries its log ring's size, and a checkpoint
// keeps it (#1100).
func TestAnAnnouncementCarriesTheRing(t *testing.T) {
	m := member{id: 7, name: "n7", format: maxFormat, run: 3, ring: 1 << 30}
	got, _, err := parseAnnouncement(appendAnnouncement(&m, 9))
	if err != nil || got.ring != m.ring {
		t.Fatalf("an announcement of a ring of %d bytes read back as %d: %v", m.ring, got.ring, err)
	}
	if got, err := parseMember(appendMemberState(nil, &m)); err != nil || got.ring != m.ring {
		t.Fatalf("a checkpoint's member with a ring of %d bytes read back as %d: %v", m.ring, got.ring, err)
	}
}
