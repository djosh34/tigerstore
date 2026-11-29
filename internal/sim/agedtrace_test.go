package sim

import (
	"strings"
	"testing"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// A small lease-free image and its faulted fork pin main's random stream:
// image seed 1, 300 objects for 40 s, fork 0 (seed 1000) for 30 s. The
// trace hash was recorded on origin/main at 70fc176d, under gosim. The
// history hash covers each call's ambiguity bit, so #900's definite
// refused dials changed it (401a6326a622c0c2 before); the trace did not.
// The fork replaces a member: #823's apply of a change of members once its
// commit is durable changed both (trace aa1af1b84b486b60, history
// 709b8736985eb23a before), with the same draws. #741 changed both again
// (trace 2a9566a0c4499f1e, history 5926579e154aa000 before) by a random
// draw, not a decision: an idle client's open streams move to its map of
// streams (client.unslot), and a gosim map draws from the run's random
// stream for each entry past the fourth. In the aging, no client waits
// for buffers or room, with #741 or without; on 76cbe88d and again on
// fce32871 the first change is at 885.7 ms, where a client of node 2
// goes idle with 8 watch streams open, and the next event comes 82 µs
// earlier.
// #740's healing fix changed both again (trace e623c32e7a3c42d1, history
// bc15c49cacf15670 before): a leader no longer sends an append again
// while the copy before it is unanswered (peerOut.holds), and with that
// check off the run gave the hashes before.
func TestLeaseFreeForkTrace(t *testing.T) {
	simrun.ImageEach(t, []uint64{1}, 1, func(t *testing.T, seed uint64) Stats {
		aging := agingConfig(seed)
		aging.Objects, aging.Duration = 300, 40*Second
		st := agedForks(t, seed, aging, 1, func(aging Config, seed uint64) Config {
			cfg := forkConfig(aging, seed)
			cfg.Duration = 30 * Second
			return cfg
		})
		if st.ImageLeases != 0 {
			t.Fatalf("lease-free fixture holds %d leases", st.ImageLeases)
		}
		if save, _ := forkMode(t, 1); !save && simrun.InGosim {
			const want = "seed 1000: trace a8200292743660d1 history b1e557375d28c514"
			if got := hashLines[len(hashLines)-1]; !strings.HasPrefix(got, want+" ") {
				t.Errorf("lease-free fork differs from main:\n got %s\nwant %s", got, want)
			}
		}
		return st
	}, nil)
}
