package wl

import (
	"crypto/tls"
	"encoding/binary"
	"slices"
	"testing"
)

// #1006's review (Astra's 1, Opus's 3): a notice with a long list, its
// write before the close cut short, by the socket's room or a reset,
// still delivers the notice from before #994, its first 16 bytes: they
// lie in a TLS record of their own. In one record with the list, a cut
// inside that record delivered nothing at all.
func TestAPartialNoticeWriteKeepsTheOldNotice(t *testing.T) {
	secret := make([]byte, 32)
	wr, err := newDir(tls.TLS_AES_128_GCM_SHA256, secret)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]uint64, noticePage)
	for i := range ids {
		ids[i] = uint64(100 + i)
	}
	s := newSock(&handoff{fd: -1, wr: wr}, &counters{})
	notifier(t, 2, ids...).putNotice(s, 1)
	s.seal()
	out := s.out
	// Any write that delivered 64 bytes: the notice's own record is 38.
	for _, cut := range []int{64, 1024, 2048, 4096, 6000, len(out) - 1} {
		rd, err := newDir(tls.TLS_AES_128_GCM_SHA256, secret)
		if err != nil {
			t.Fatal(err)
		}
		r := newSock(&handoff{fd: -1, rd: rd}, &counters{})
		r.iw = copy(r.in, out[:cut])
		if err := r.open(); err != nil {
			t.Fatalf("a notice cut at %d of %d bytes: %v", cut, len(out), err)
		}
		if r.pw-r.pr < 16 || binary.LittleEndian.Uint64(r.pt[r.pr:]) != removedNotice || binary.LittleEndian.Uint64(r.pt[r.pr+8:]) != 2 {
			t.Fatalf("a notice cut at %d of %d bytes delivered %d bytes, not the notice from member 2", cut, len(out), r.pw-r.pr)
		}
	}
}

// #1006's review (Astra's 2, Opus's 4): a removed set past one page,
// whose IDs the needed old voters' are the highest of. Node 1, fenced
// under old voters 1, 2, 5001, 5002 and 5003, dials voter 2 twice: the
// first notice lists the lowest page, the second the next, with 5001 to
// 5003, and node 1 ends. With every notice the same lowest page, it never
// did.
func TestANoticeListsEveryRemovedIDAcrossDials(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.members = []member{{id: 1}, {id: 2}, {id: 5001}, {id: 5002}, {id: 5003}}
	n.rn, n.lead = newTestRawNode(t), n.id
	if err := n.storageApply(removalApply(t, n.id)); err != nil || n.selfRemoval.apply == nil {
		t.Fatalf("the removal was not fenced: %v", err)
	}
	removed := []uint64{1, 5001, 5002, 5003}
	for id := uint64(10); id <= 1100; id++ {
		removed = append(removed, id)
	}
	two := notifier(t, 2, removed...)
	feed(n, &peerOut{peer: 2}, two.noticeBytes(n.id))
	if n.selfRemoval.ready {
		t.Fatal("the first page, with none of 5001 to 5003, released node 1's fence")
	}
	feed(n, &peerOut{peer: 2}, two.noticeBytes(n.id))
	if !n.selfRemoval.ready {
		t.Fatalf("node 1 stayed fenced after its second dial of voter 2, whose removed set of %d has old voters 5001 to 5003 past its first page", len(removed))
	}
	// A removal keeps a member's place (#1078): the notice after it goes
	// on past the first page, which the last one took, 1 and 10 to 1008.
	two.noticeBytes(n.id)
	two.removed[9] = true
	if b := two.noticeBytes(n.id); binary.LittleEndian.Uint64(b[24:]) != 1009 {
		t.Fatalf("a notice after the removed set changed started at %d, not at 1009, past the page before", binary.LittleEndian.Uint64(b[24:]))
	}
}

// #1006's re-check (Astra): the pages a member's notices carry, one at
// each dial, are the sender's sorted removed set, every ID once, in
// order, while the set is unchanged; then they start again. A page skipped,
// repeated or cut short left out IDs a fenced member may need.
func TestANoticeOffersEveryRemovedIDOnce(t *testing.T) {
	var removed []uint64
	for id := uint64(7); len(removed) < 2*noticePage+500; id += 3 {
		removed = append(removed, id)
	}
	two := notifier(t, 2, removed...)
	page := func() []uint64 {
		b := two.noticeBytes(1)
		ids, done := noticeRemoved(b[16:])
		if !done {
			t.Fatalf("a notice of %d bytes holds no whole list", len(b))
		}
		return ids
	}
	var got []uint64
	for range 3 {
		got = append(got, page()...)
	}
	if !slices.Equal(got, removed) {
		t.Fatalf("three notices offered %d IDs, %v to %v; want the %d removed, in order, each once", len(got), got[:min(3, len(got))], got[max(0, len(got)-3):], len(removed))
	}
	if again := page(); len(again) != noticePage || again[0] != removed[0] {
		t.Fatalf("the fourth notice did not start again at the lowest ID: %d IDs from %v", len(again), again[:min(1, len(again))])
	}
}

// A member's place in the pages outlives a change to the removed set
// (#1078): with a removal between each of its dials, its notices still
// reach the IDs past the first page. Before, each change sent it back to
// the first page, and it never saw them.
func TestANoticesPagesGoOnAsTheRemovedSetGrows(t *testing.T) {
	var removed []uint64
	for id := uint64(7); len(removed) < 2*noticePage+500; id += 3 {
		removed = append(removed, id)
	}
	two := notifier(t, 2, removed...)
	high := removed[len(removed)-1]
	seen := false
	for i := range 3 {
		ids, _ := noticeRemoved(two.noticeBytes(1)[16:])
		seen = seen || slices.Contains(ids, high)
		// Another member goes, sorted first, between the dials.
		two.removed[uint64(1+i)] = true
	}
	if !seen {
		t.Fatalf("three notices, a removal between each, never offered ID %d of the last page", high)
	}
}

// #1075's two-voter case: voters 1 and 2, node 1 fences its removal cut
// off from node 2; member 9 is added and node 2 removed. Only member 9 is
// left to tell node 1, and it was no voter at node 1's removal: its own
// notice counts for nothing, but its list names voter 2 as removed since,
// which is voter 2's consent (removalConsent, #1006), and the fence lets
// go. With notices of the old voters alone, node 1 ran for good.
func TestAFenceLetsGoOnANewMembersListOfTheOldVoters(t *testing.T) {
	n := gateNode(t)
	n.st, _ = newTestStore(t)
	t.Cleanup(func() { _ = n.st.close() })
	n.members = []member{{id: 1}, {id: 2}}
	n.rn, n.lead = newTestRawNode(t), n.id
	if err := n.storageApply(removalApply(t, n.id)); err != nil || n.selfRemoval.apply == nil {
		t.Fatalf("the removal was not fenced: %v", err)
	}
	feed(n, &peerOut{peer: 9}, notifier(t, 9, 1).noticeBytes(n.id))
	if n.selfRemoval.ready {
		t.Fatal("a notice from a member that was no voter at the removal, naming no old voter, released the fence")
	}
	feed(n, &peerOut{peer: 9}, notifier(t, 9, 1, 2).noticeBytes(n.id))
	if !n.selfRemoval.ready {
		t.Fatal("node 1 stayed fenced after member 9's notice named voter 2, the other voter at its removal, as removed")
	}
}
