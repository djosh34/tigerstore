package wl

import (
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// A follower's connections hold no more than worst counts for them
// (peerSockets) with frames of the largest peer message coming in on the
// connection of its appends, as they do at a leader that takes its
// followers' proposals and side copies at once. Its plaintext doubled to
// hold a frame, to 4 MiB for one of 2 MiB, and kept it for good, where
// worst counted 256 KiB (#781's ruling, option B): it now grows to the
// frame and a TLS record more, and stops while a whole frame waits to be
// taken.
func TestAFollowersConnectionsHoldTheLargestFramesWithinTheirCount(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Close(fds[0]); _ = unix.Close(fds[1]) })
	if err := unix.SetNonblock(fds[0], true); err != nil {
		t.Fatal(err)
	}
	bufs := func(s *sock) int64 { return int64(cap(s.in) + cap(s.pt) + cap(s.out)) }
	none := &handoff{fd: -1, plain: true}
	beats := newSock(none, &counters{})
	beats.resize(sockBeats)
	appendsOut := newSockOf(none, &counters{}, sockAppsOut)
	others := int64(cap(appendsOut.in)+cap(appendsOut.pt)) + bufs(newSockOf(none, &counters{}, sockBeats)) + bufs(beats)
	in := newSock(&handoff{fd: fds[0], plain: true}, &counters{})
	in.resize(sockAppsIn)
	check := func(when string) {
		t.Helper()
		if got := others + bufs(in); got > peerSockets() {
			t.Fatalf("%s: a follower's connections take %d bytes beside its appends' send buffer, past the %d worst counts (its appends' plaintext %d)", when, got, peerSockets(), cap(in.pt))
		}
	}
	check("before a frame")
	const frames = 3
	frame := make([]byte, 4+maxPeerMsg)
	binary.LittleEndian.PutUint32(frame, maxPeerMsg)
	go func() {
		for range frames {
			for p := frame; len(p) > 0; {
				n, err := unix.Write(fds[1], p)
				if err != nil {
					return
				}
				p = p[n:]
			}
		}
	}()
	take := func() int {
		got := 0
		for in.pw-in.pr >= 4 {
			l := 4 + int(binary.LittleEndian.Uint32(in.pt[in.pr:]))
			if in.pw-in.pr < l {
				break
			}
			in.pr += l
			got++
		}
		return got
	}
	got := 0
	for deadline := time.Now().Add(20 * time.Second); got < frames; {
		if time.Now().After(deadline) {
			t.Fatalf("took %d of %d frames", got, frames)
		}
		if _, err := in.readSock(); err != nil && !errors.Is(err, unix.EAGAIN) {
			t.Fatal(err)
		}
		for {
			ir := in.ir
			if err := in.open(); err != nil {
				t.Fatal(err)
			}
			check("reading the frames")
			got += take()
			if in.ir == ir || in.iw == in.ir {
				break
			}
		}
	}
	check("after the frames")
	t.Logf("its appends' plaintext holds %d bytes after %d frames of %d", cap(in.pt), frames, maxPeerMsg)
}

// A snapshot stream's two ends hold no more than worst counts for them
// (#1007's review): the sender a frame of snapFrame at a time with its
// records' room (sockSnapOut), and the receiver a frame and a record
// (sockSnapIn), less than the stream sent that worst counts each
// follower. Both took the default buffers, the sender's send buffer
// doubled past 2 MiB for a frame of 1 MiB, and worst counted neither.
func TestASnapshotStreamsEndsHoldWithinTheirCount(t *testing.T) {
	pair := func() [2]int {
		fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = unix.Close(fds[0]); _ = unix.Close(fds[1]) })
		return fds
	}
	all := func(b sockBufs) int64 { return int64(b.in + max(b.pt, b.ptMax) + b.out) }
	bufs := func(s *sock) int64 { return int64(cap(s.in) + cap(s.pt) + cap(s.out)) }
	chunk := make([]byte, snapFrame)
	const frames = 3

	// The sender, as streamSnapshot sends: its hello and header flushed,
	// then each frame flushed alone; the other end reads it all.
	out := pair()
	go func() {
		b := make([]byte, 64<<10)
		for {
			if _, err := unix.Read(out[1], b); err != nil {
				return
			}
		}
	}()
	sender := newSockOf(&handoff{fd: out[0], plain: true}, &counters{}, sockSnapOut)
	sender.put(peerHelloBytes(1|snapMark, 2, 3, ""))
	putFrame(sender, make([]byte, 200))
	if err := flushAll(sender); err != nil {
		t.Fatal(err)
	}
	for range frames {
		putFrame(sender, chunk)
		if got := bufs(sender); got > all(sockSnapOut) {
			t.Fatalf("a snapshot's sender holds %d bytes with a frame, past the %d worst counts (its send buffer %d)", got, all(sockSnapOut), cap(sender.out))
		}
		if err := flushAll(sender); err != nil {
			t.Fatal(err)
		}
	}

	// The receiver, read past its hello: three frames of snapFrame.
	in := pair()
	go func() {
		for range frames {
			var h [4]byte
			binary.LittleEndian.PutUint32(h[:], snapFrame)
			for _, p := range [][]byte{h[:], chunk} {
				for len(p) > 0 {
					n, err := unix.Write(in[1], p)
					if err != nil {
						return
					}
					p = p[n:]
				}
			}
		}
	}()
	receiver := newSock(&handoff{fd: in[0], plain: true}, &counters{})
	receiver.resize(sockSnapIn)
	for range frames {
		f, err := readFrame(receiver)
		if err != nil || len(f) != snapFrame {
			t.Fatalf("the receiver read a frame of %d bytes: %v", len(f), err)
		}
		if got := bufs(receiver); got > all(sockSnapIn) {
			t.Fatalf("a snapshot's receiver holds %d bytes with a frame, past the %d its ends count (its plaintext %d)", got, all(sockSnapIn), cap(receiver.pt))
		}
	}
	if all(sockSnapIn) > all(sockSnapOut)+snapFrame {
		t.Fatalf("a receiver takes %d bytes, past the %d of a stream sent, which worst counts each follower", all(sockSnapIn), all(sockSnapOut)+snapFrame)
	}
	t.Logf("a snapshot's sender holds %d bytes, its receiver %d", bufs(sender), bufs(receiver))
}
