package wl

import (
	"encoding/binary"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"
)

// A caught-up watcher gets one WatchResponse for each revision of an
// apply, with that revision in its header, as etcd's notify sends one for
// each write. Before, an apply of several revisions went out as one
// response with every event, at the apply's last revision (#822). Two
// watches on one stream get theirs a revision at a time, as etcd's, so the
// stream's header revisions never go back (#987's review).
func TestACaughtUpWatcherGetsAResponseARevision(t *testing.T) {
	n, cs, _ := bigReaders(t, 83<<20, 1, false, kWatch)
	c := cs[0]
	s := c.get(1)
	s.watch = true
	for id := range int64(2) {
		s.wids = append(s.wids, n.w.add(watcher{sock: c.idx, gen: 1, sid: s.id, id: id + 1, key: []byte("/b/"), end: []byte("/b0")}))
	}
	c.flow.conn, s.win = 1<<30, 1<<30
	st := n.st
	// Two puts of one apply, at two revisions, as a batch of two writes.
	var revs []int64
	for _, key := range []string{"/b/0", "/b/1"} {
		id, ok := st.find([]byte(key))
		if !ok {
			t.Fatalf("no key %s", key)
		}
		st.rev++
		revs = append(revs, st.rev)
		if _, err := st.put(id, []byte("w"), 0, st.rev, 0, false); err != nil {
			t.Fatal(err)
		}
		kv, err := st.at(id, st.rev)
		if err != nil {
			t.Fatal(err)
		}
		n.w.record(st, id, false, st.rev, kv, nil)
	}
	n.flushEvents()
	st.endApply()
	data := sent(t, c)
	var got []*pb.WatchResponse
	for len(data) >= 5 {
		k := int(binary.BigEndian.Uint32(data[1:5]))
		r := &pb.WatchResponse{}
		if err := proto.Unmarshal(data[5:5+k], r); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
		data = data[5+k:]
	}
	if len(got) != 2*len(revs) {
		t.Fatalf("an apply of revisions %v to 2 watches gave %d responses, want one a revision for each", revs, len(got))
	}
	for i, r := range got {
		want := revs[i/2]
		if r.Header.Revision != want || len(r.Events) != 1 || r.Events[0].Kv.ModRevision != want {
			t.Fatalf("response %d (watch %d): header revision %d with %d events; want revision %d with its event alone, the stream's revisions in order", i, r.WatchId, r.Header.Revision, len(r.Events), want)
		}
	}
}
