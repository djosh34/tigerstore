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
// #819 changed both again (trace e623c32e7a3c42d1, history
// bc15c49cacf15670 before). wl's handshakes take their timeout from the
// node's context, not Background: a context that can be cancelled
// selects on its parent's Done, and under gosim each select yields. A
// node's start waits for its last Run to return: a process's exit closes
// a channel, which yields, every start after a node's first selects on
// it, and one whose old process still runs waits. A killed leader's leave
// ends once the kill cuts its connection to the peer it hands the
// leadership to, instead of after 5 s.
// #813's heap codec changed both in the fork alone (trace
// acb60125d77f6460, history f6f2cbf7aa5e1458 before); the aging's run
// is unchanged. The run's gRPC clients force heapCodec, gRPC's proto
// codec line for line with the heap in place of its buffer pool: the
// bytes sent and read are the same. Controls on that head: with the
// codec option alone empty (the transport's pool-free option kept), the
// fork gave acb60125d77f6460 again; with the codec, whether it marshals
// as gRPC's or with proto.Marshal, both gave the new hashes. What in the
// fork depends on the pool's reuse of buffers is not traced; under gosim
// atomics do not yield (AtomicYield is false).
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
			const want = "seed 1000: trace c66bfab37dfa3203 history 9f92c1eda8fed2b6"
			if got := hashLines[len(hashLines)-1]; !strings.HasPrefix(got, want+" ") {
				t.Errorf("lease-free fork differs from main:\n got %s\nwant %s", got, want)
			}
		}
		return st
	}, nil)
}
