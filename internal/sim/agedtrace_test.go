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
// #915 changed both (trace acb60125d77f6460, history f6f2cbf7aa5e1458
// before): a start reads its log's segments with a seek and in chunks,
// not whole. The fork's traces are the same up to 4087 ms, where node 3
// refuses a misread log either way, but the misread's flipped byte, drawn
// from the run's random stream as the segment is read, lands in another
// record. The aging's trace is the same.
// #915's follow-up changed both (trace da49d004eb38222e, history
// a71a4c0a9b94f717 before): each sync's mark goes first in the next sync,
// in a place the sync before left zeroed, and the marked file is 8 bytes
// longer. With the mark last and #977's shorter file, the run gives the
// pin before.
// #1017's review changed both again (trace c66b30f9bc8a2d0b, history
// 3bc885424ac0fb13 before): a run's first sync opens with a mark, and a
// job with no records ends at the log's data, not past the next sync's
// mark. With neither, the run gives the pin before.
// #998's key cap changed both in the fork alone (trace 41268f62b7217d7c,
// history 93fcbf48b3ad0503 before); the aging is unchanged. The fork's
// nodes run with a drawn memory budget, which each now announces in its
// member attributes and its checkpoints keep (fieldBudget), and an idle
// node goes on with a move of the key arena every turn (idleTrim). Control
// on the final head: with the field never written, announces() not
// comparing budgets and idleTrim reporting only the trim, the fork gave
// 41268f62b7217d7c again. With the field never written but the
// comparison kept, a node re-announced each second, and the fork moved
// elsewhere.
// #1040's review changed both (trace c0822f9e34fc6975, history
// 39ea8d58efaaa0ee before): a move of the history down runs a turn after
// the apply that makes it due, not in it. With the move in the apply, as
// before, the run gives the pin before.
// #1039's review changed the trace (57af712b298cf4bb before; the
// history is unchanged): a start counts the backlog of the entries its log
// holds past its applied index (seedBacklog), which the fork's restarts
// hold. With the start counting none, as before, the run gives the pin
// before.
// #1039's ruling on Opus's check changed the trace (af0b15e38eadb643
// before; the history is unchanged): a checkpoint keeps the mark of a
// member of the bootstrap conf state (member.seed, fieldSeed). With the
// mark left out of the checkpoint, as before, the run gives the pin
// before.
// #960's healing fix changed both (trace b86df211388bc440, history
// eae85ac13562f2c9 before): a leader no longer sends an append again
// while the copy before it is unanswered (peerOut.holds), and its
// heartbeats keep their own connection until those are answered
// (noteLanes). With holds off and the lane cleared at any answer, as
// before, the run gives the pin before.
// #976 changed both (trace 03c1b3f70a59076d, history d05b88ea2be64af2
// before): Raft's let-go entries are read with a read that must not
// wait, and one the fork asks for finds its record out of the page cache
// (Faults.Uncached): Entries answers short, and the record is read off
// the loop (#704, #1060). The node log's stats line also counts the
// entries read off the loop. With the entries read on the loop as
// before, the history is the one before; with that and the stats line's
// old wording, the run gives the pin before.
// #976's Astra review changed the trace (cfc48a737073e52f before; the
// history is unchanged): the stats line counts the entries past Raft's
// applied index read back on the loop, those of the start's replay
// apart. With the line's old wording, the run gives the pin before.
// #1060's ruling on the fault cases changed the trace (0a3609ad35f55088
// before; the history is unchanged): the start's replay runs to the last
// entry the start recovered, not its commit, and the stats line counts
// the reads past that commit with it. With the replay to the commit, the
// run gives the pin before.
// #976's Opus review changed both (trace 99f8746598f6b54c, history
// 52ebe365766549cf before): Raft taking a fetched entry lets it go at
// once, not at the next fetch, so the fork's leader reads one again where
// it kept it before. With a taken entry kept until the next fetch, the run
// gives the pin before.
// #1004 changed both (trace 14a961e2eda59c88, history 0ca44babd4388cae
// before): #851's whole liveness window and #925's large window once
// healed. A node is fenced at healing in this fork, so the clients run the
// rule's whole window, and once healed every link moves its bytes as a
// window of 4 MiB lets it. With both changes off, the run gives the pin
// before.
// #1004's Astra review changed both (trace 670596baf91a4572, history
// 149af70e6262e75c before): healing moves the clients' stop only for a
// run whose rule's start moved, a fence after healing moves it, LagAtEnd
// waits for the moved stop, and healing wakes the writers the old window
// held. With those four off, the run gives the pin before.
// #940 and #942 changed both again (trace f609cc4f422bd2ef, history
// e54ae62569858f15 before); each moved them on its own branch. #940's stop
// shuts down the sockets a peer's hello or a snapshot stream blocks on,
// and #942's goroutines take a context of their own, so a leader that
// stops serves through its leave. The likely cause, not shown by a run:
// arming the shutdown registers with the node's context, and the new
// contexts select at other points, which under gosim yield.
// With #940's shutdown never armed (interruptOn a no-op) and the
// goroutines on Run's context again, the run gives the pin before.
// #950's fence changed the trace (e6918739444e087f before; the history
// is unchanged): a voter removed now fences its removal until the
// survivors know the commit, and the fork replaces a member. With main's
// wl under #992's simulator, the run gives the pin before. #1130's hooks
// at run's return (Stopping, Released) take the simulator's lock from
// the node's goroutine, a new point on gosim's schedule: the trace and
// the history changed (6761c8cfa333c15a and 53b5aea134b2c010 before; the
// release itself, without them, gave those).
// #866, #896 and #811 changed both (trace 06362c5d46ac800f, history
// 19253303ec05fc77 before): the fork's leader keeps the entries after the
// snapshot it sends the member that replaced a node (snapKeep), and an
// install logs its keys, bytes and stall. #1143's stage, given back as a
// run returns, moved neither.
// #822 and #913's PR 1 changed both again (trace 716e26b9cad40e8d,
// history 3c94c5d7007d3504 before): a caught-up watcher gets one response a
// revision of an apply, not one for the whole apply, so the history
// holds more responses; and a range that waits pins the values it waits
// for, its pins and its own set of values kept in maps, which draw.
// #1100's announcement changed both (trace a1ff77cdaf6d4fa7, history
// e45057ad7fda99fc before): each node announces its log ring's size in
// its member attributes (fieldRing), so its announcement is longer. With
// no ring announced (ringBytes 0), the run gives the pin before.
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
			const want = "seed 1000: trace 29fa45ee7f2b8e10 history 0786cbf980bd59e6"
			if got := hashLines[len(hashLines)-1]; !strings.HasPrefix(got, want+" ") {
				t.Errorf("lease-free fork differs from main:\n got %s\nwant %s", got, want)
			}
		}
		return st
	}, nil)
}
