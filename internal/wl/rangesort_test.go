package wl

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// A Range sorted otherwise than by value, sent in pieces, holds a
// sortedKey for each candidate within the client pool and its reserve
// (selRoom): at 83 MiB, a Range sorted by mod revision with a limit of
// one over as many keys as fit is served newest first, and over one key
// more it is refused before it plans any record (#970). Before, its sort
// had no cap: 16 MB over a million keys, for a reply of one. Planning
// allocates within that room too, and the planned Range keeps only the
// keys it sends (#980's review).
func TestARangeSortedInPiecesSortsWithinTheBudget(t *testing.T) {
	n, _ := testNode(t)
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	st.setBudget(1, 0)
	n.sizes = sizeFor(83 << 20)
	fit := int(n.selRoom() / selKeySize)
	for i := range fit + 1 {
		id, err := st.intern(fmt.Appendf(nil, "/k/%07d", i))
		if err != nil {
			t.Fatal(err)
		}
		st.rev++
		if _, err := st.put(id, []byte("v"), 0, st.rev, l.add("v"), false); err != nil {
			t.Fatal(err)
		}
	}
	st.endApply()
	sortedByMod := func(end []byte) []byte {
		m := appendBytesField(appendBytesField(nil, 1, []byte("/k/")), 2, end)
		m = appendVarintField(m, 3, 1) // limit
		m = appendVarintField(m, 5, 2) // descending
		m = appendVarintField(m, 6, 3) // by mod revision
		return appendVarintField(m, 8, 1)
	}
	for i, c2 := range []struct {
		end    []byte
		served bool
	}{{fmt.Appendf(nil, "/k/%07d", fit), true}, {[]byte("/l"), false}} {
		// A client of its own, whose output a fresh HPACK decoder reads.
		c := newClient(&handoff{fd: -1, plain: true}, n)
		c.takeBufs()
		c.idx, c.gen = i, 1
		n.socks, n.gens = append(n.socks, c), append(n.gens, 1)
		n.clients = i + 1
		n.connOut = n.sizes.connOut(1)
		s := c.newStream(1, kRange)
		// A window too small for its reply holds it planned (drain opens
		// it).
		c.flow.conn, s.win = 8, 8
		before := n.stats.bigRanges
		took := allocated(func() { n.startBig(c, s, sortedByMod(c2.end)) })
		planned := n.stats.bigRanges > before
		if !c2.served {
			if msg := trailerMessage(t, c); planned || !strings.Contains(msg, "refused past") {
				t.Fatalf("over %d keys: planned %v, answered %q; want refused past its room", fit+i, planned, msg)
			}
			continue
		}
		// Planned: its sort stayed within the room, and it keeps the one
		// key it sends.
		if len(n.bigs) != 1 {
			t.Fatalf("over %d keys: %d ranges planned and waiting to send, want 1", fit, len(n.bigs))
		}
		if kept := cap(n.bigs[0].sorted); took > n.selRoom()+selSlack || kept != 1 {
			t.Fatalf("over %d keys: planning allocated %d bytes, past %d bytes of room, or kept %d keys to send one", fit, took, n.selRoom(), kept)
		}
		newest := fmt.Appendf(nil, "/k/%07d", fit-1)
		if got := drain(t, n, c); !planned || !bytes.Contains(got, newest) {
			t.Fatalf("over %d keys: planned %v, the newest key %s sent %v; want both", fit, planned, newest, bytes.Contains(got, newest))
		}
	}
}

// trailerMessage is the grpc-message of the trailers client c has to
// send.
func trailerMessage(t *testing.T, c *client) string {
	t.Helper()
	c.seal()
	fr := http2.NewFramer(nil, &readOnly{c.out[c.ow:]})
	fr.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	msg := ""
	for {
		f, err := fr.ReadFrame()
		if errors.Is(err, io.EOF) {
			return msg
		}
		if err != nil {
			t.Fatal(err)
		}
		if h, ok := f.(*http2.MetaHeadersFrame); ok && grpcMessage(h) != "" {
			msg = grpcMessage(h)
		}
	}
}
