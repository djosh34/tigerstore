package wl

import (
	"bytes"
	"testing"
	"time"

	"go.etcd.io/etcd/server/v3/etcdserver/api/v3election/v3electionpb"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3lock/v3lockpb"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

// sideCall is the frames of a side call on stream sid: its HEADERS for
// path, its request msg whole in one DATA, its side not ended, and a PING
// behind them.
func sideCall(t *testing.T, sid uint32, path string, msg proto.Message) []byte {
	t.Helper()
	body, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	var buf, hb bytes.Buffer
	enc := hpack.NewEncoder(&hb)
	for _, f := range []hpack.HeaderField{
		{Name: ":method", Value: "POST"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: path},
		{Name: ":authority", Value: "localhost"},
		{Name: "content-type", Value: "application/grpc"},
		{Name: "te", Value: "trailers"},
	} {
		if err := enc.WriteField(f); err != nil {
			t.Fatal(err)
		}
	}
	fr := http2.NewFramer(&buf, nil)
	if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: sid, BlockFragment: hb.Bytes(), EndHeaders: true}); err != nil {
		t.Fatal(err)
	}
	p := append([]byte{0, byte(len(body) >> 24), byte(len(body) >> 16), byte(len(body) >> 8), byte(len(body))}, body...)
	if err := fr.WriteData(sid, false, p); err != nil {
		t.Fatal(err)
	}
	if err := fr.WritePing(false, [8]byte{1}); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// A Lock or Election call whose request finds the read half of the
// client buffers full waits for room as a part does, and is kept once
// room comes: it is not refused "too many requests" (#737). Its request
// is read whole and kept until its client ends its side, so all of it
// counts as growth.
func TestASideCallWaitsForRoom(t *testing.T) {
	for _, call := range []struct {
		path string
		req  proto.Message
	}{
		{"/v3lockpb.Lock/Lock", &v3lockpb.LockRequest{Name: []byte("/lock"), Lease: 7}},
		{"/v3electionpb.Election/Campaign", &v3electionpb.CampaignRequest{Name: []byte("/election"), Lease: 7, Value: []byte("a")}},
	} {
		t.Run(call.path, func(t *testing.T) {
			n, a, _, l, feed, _ := partNode(t)
			n.sideReqs = map[handle][]byte{}
			kind := paths[call.path]
			refused := func() int64 { return n.gs.calls[kind].handled[codes.ResourceExhausted] }
			feed(a, sideCall(t, 1, call.path, call.req))
			if refused() != 0 || a.roomNeed == 0 || a.pr == a.pw {
				t.Fatalf("the read half full: %d refused, waits for %d, %d bytes unread; want it waiting", refused(), a.roomNeed, a.pw-a.pr)
			}
			n.cpool -= a.roomNeed
			l.serveWaiting()
			req, kept := n.sideReqs[mkHandle(a, 1)]
			if refused() != 0 || a.roomNeed != 0 || !kept || a.partial != int64(len(req)) {
				t.Fatalf("with room: %d refused, waits for %d, kept %v, %d held in part", refused(), a.roomNeed, kept, a.partial)
			}
			// With the reserve spent on replies no turn helps: a side
			// call that waits requestTimeout is refused as a part is,
			// and its connection reads on.
			n.cpool = n.sizes.clientInBufs()
			n.reserved = n.sizes.reserve()
			feed(a, sideCall(t, 3, call.path, call.req))
			n.now = n.now.Add(requestTimeout - time.Millisecond)
			l.serveWaiting()
			if refused() != 0 || a.roomNeed == 0 {
				t.Fatalf("before requestTimeout: %d refused, waits for %d; want it waiting", refused(), a.roomNeed)
			}
			n.now = n.now.Add(time.Millisecond)
			l.serveWaiting()
			if _, kept := n.sideReqs[mkHandle(a, 3)]; refused() != 1 || a.roomNeed != 0 || kept || a.pr != a.pw {
				t.Fatalf("at requestTimeout: %d refused, waits for %d, kept %v, %d bytes unread; want it refused", refused(), a.roomNeed, kept, a.pw-a.pr)
			}
		})
	}
}
