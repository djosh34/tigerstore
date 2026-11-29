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
