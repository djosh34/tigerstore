package wl

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc/codes"
)

// partClient is a client of n that has read its preface.
func partClient(t *testing.T, n *node, idx int) *client {
	t.Helper()
	b, err := aes.NewCipher(make([]byte, 16))
	if err != nil {
		t.Fatal(err)
	}
	g, err := cipher.NewGCM(b)
	if err != nil {
		t.Fatal(err)
	}
	c := newClient(&handoff{fd: -1, wr: aeadDir{aead: g}, rd: aeadDir{aead: g}}, n)
	c.idx, c.gen, c.preface = idx, 1, true
	c.takeBufs()
	return c
}

// putPart is the frames of the start of a Put of partSize bytes on
// stream sid, its headers and first part bytes, or of part more bytes of
// it when first is false, and a PING behind them.
func putPart(t *testing.T, sid uint32, first bool) []byte {
	t.Helper()
	var buf, hb bytes.Buffer
	fr := http2.NewFramer(&buf, nil)
	var p []byte
	if first {
		enc := hpack.NewEncoder(&hb)
		for _, f := range []hpack.HeaderField{
			{Name: ":method", Value: "POST"},
			{Name: ":scheme", Value: "https"},
			{Name: ":path", Value: "/etcdserverpb.KV/Put"},
			{Name: ":authority", Value: "localhost"},
			{Name: "content-type", Value: "application/grpc"},
			{Name: "te", Value: "trailers"},
		} {
			if err := enc.WriteField(f); err != nil {
				t.Fatal(err)
			}
		}
		if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: sid, BlockFragment: hb.Bytes(), EndHeaders: true}); err != nil {
			t.Fatal(err)
		}
		p = binary.BigEndian.AppendUint32([]byte{0}, partSize)
	}
	p = append(p, make([]byte, part-len(p))...)
	if err := fr.WriteData(sid, false, p); err != nil {
		t.Fatal(err)
	}
	if err := fr.WritePing(false, [8]byte{1}); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// partNode is a node of a 128 MiB budget with clients a and b, whose read
// half of the client buffers other clients fill; feed has a client's
// frames read, and tooMany counts the Puts refused as too many requests.
func partNode(t *testing.T) (n *node, a, b *client, l *loop, feed func(*client, []byte), tooMany func() int64) {
	t.Helper()
	n, _ = testNode(t)
	n.now = time.Now()
	n.sizes, n.connOut, n.maxStreams = sizeFor(128<<20), 64<<10, defaultMaxStreams
	a, b = partClient(t, n, 0), partClient(t, n, 1)
	n.socks, n.gens = []any{a, b}, []uint16{1, 1}
	n.connIn = n.sizes.connIn(n.active)
	n.cpool = n.sizes.clientInBufs() // other clients hold the rest
	feed = func(c *client, p []byte) {
		t.Helper()
		c.pt, c.pr, c.pw = append(c.pt[:0], p...), 0, len(p)
		if err := c.frames(n); err != nil {
			t.Fatal(err)
		}
	}
	tooMany = func() int64 { return n.gs.calls[kPut].handled[codes.ResourceExhausted] }
	return n, a, b, &loop{n: n}, feed, tooMany
}

const partSize, part = 64 << 10, 16 << 10
