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
// response with every event, at the apply's last revision (#822).
func TestACaughtUpWatcherGetsAResponseARevision(t *testing.T) {
	n, cs, _ := bigReaders(t, 83<<20, 1, false, kWatch)
	c := cs[0]
	s := c.get(1)
	s.watch = true
	s.wids = append(s.wids, n.w.add(watcher{sock: c.idx, gen: 1, sid: s.id, id: 1, key: []byte("/b/"), end: []byte("/b0")}))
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
	if len(got) != len(revs) {
		t.Fatalf("an apply of revisions %v gave %d responses, want one a revision", revs, len(got))
	}
	for i, r := range got {
		if r.Header.Revision != revs[i] || len(r.Events) != 1 || r.Events[0].Kv.ModRevision != revs[i] {
			t.Fatalf("response %d: header revision %d with %d events; want revision %d with its event alone", i, r.Header.Revision, len(r.Events), revs[i])
		}
	}
}
