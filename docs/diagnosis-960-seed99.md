Level 2 diagnosis of #960's seed 99

**Finding: this timeout is a proposal lost when the leader stops on pre-existing disk corruption, not an append held for the duration of this call.** `holds` changes the execution earlier, after healing. Disabling it alone reproduces main's passing execution exactly, including all disk hashes. Keeping the heartbeat lane marked also passes, but changes traffic much earlier; that result does not establish that the failing call was blocked by the partial-answer lane case.

Source under diagnosis: `afb657655718dc0347b5938529277c6e9e9b5fdf`; main control: `24462d671865f5fcb7a835239242cfcd58ef7257`. Diagnosis only, no fix; this `diag/` branch is not for merging.

## The call and why it receives no answer

The recorded call is client 5 -> **node 1**, starting at **47261.810912 ms** and returning at **50261.810912 ms** with `sim: client timed out`, ambiguous. It is a Txn:

- compare MOD revision **676** for `/registry/services/sim-c05/obj-00024`;
- success: put that key, with the value beginning `c5-127 /registry/services/sim-c05/obj-00024 stuvwxyz...`;
- failure: range that same key.

The simulator's raw `Record.Node` is zero-based (`nodeIndex=0`); the node above is the actual member ID, not node 0. Client 5 is not the clientv3 client.

The proposal is origin 1, sequence **12884902240**. Node 1 forwards it to leader node 2, which assigns term 4, index **924**:

```text
47262.230 ms node 1: DIAG propose origin=1 seq=12884902240 ops=1 target5=true
47284.512 ms node 2: DIAG recv-entry 1->2 type=MsgProp term=0 index=0 origin=1 seq=12884902240 target5=true
47284.512 ms node 2: DIAG send-entry 2->1 type=MsgApp term=4 index=924 origin=1 seq=12884902240 target5=true
47284.512 ms node 2: DIAG send-entry 2->3 type=MsgApp term=4 index=924 origin=1 seq=12884902240 target5=true
47286.737 ms node 2: DIAG run-exit err=wl: a value does not match its checksum: the 899 bytes at 0x88bbd to1 buffered=0 written=1385028
47286.737 ms node 2: DIAG run-exit err=wl: a value does not match its checksum: the 899 bytes at 0x88bbd to3 buffered=0 written=787952
```

`target5=true` means the decoded batch contains this key; the proposal is one operation and its time matches the recorded Txn. These sends are **not held**. The exit counters also show the bytes were written out of wl's buffers, not left waiting for a flush. Neither survivor receives this entry before the stop. The simulator handles this checksum failure by crashing node 2 and resetting its connections (`exited` -> `stopNodeAfter` -> `crash` -> `down` -> `network.cut`); written bytes still in transit do not imply delivery.

Node 2's corrupted byte was injected much earlier, identically on main and this branch:

```text
12528.632 ms node 2: rotted a value at 0x88d1f in wal/0000000000000022.seg
38903.177 ms healing
47286.737 ms node 2: stopped: wl: a value does not match its checksum: the 899 bytes at 0x88bbd
48854.897 ms node 1: the leader is 0 at term 4
48907.635 ms node 1: the leader is 1 at term 5
49223.395 ms node 2: fenced: wl: corrupt log: wl: a value does not match its checksum: the 899 bytes at 0x88bbd
```

The most advanced surviving log ends at 923. When node 1 becomes leader, **index 924 is its empty new-term entry, not client 5's batch**:

```text
48907.635 ms node 1: DIAG send-entry 1->3 type=MsgApp term=5 index=924 origin=0 seq=0 target5=false
48929.845 ms node 1: DIAG send-entry 1->3 type=MsgApp term=5 index=922 origin=3 seq=21474836793 target5=false
48929.845 ms node 1: DIAG send-entry 1->3 type=MsgApp term=5 index=923 origin=1 seq=12884902239 target5=false
48929.845 ms node 1: DIAG send-entry 1->3 type=MsgApp term=5 index=924 origin=0 seq=0 target5=false
48951.514 ms node 1: DIAG apply index=922 origin=3 seq=21474836793 target5=false
48951.514 ms node 1: DIAG apply index=923 origin=1 seq=12884902239 target5=false
54281.050 ms node 1: DIAG expire origin=1 seq=12884902240 handles=1 age=7.018820412s
```

The original batch never applies. `proposeBatch` keeps its client handle until `expireProposals`' **7-second** request timeout; a leader change does not resubmit that batch or immediately fail its handle. The client's **3-second** deadline expires first. Its wrapper retries an explicit `leader changed` error, but this pending call receives no such answer. The liveness rule's local-node exemptions do not excuse this call: node 1 itself did not stop/reload/install; a different node, its leader, stopped after healing.

## First consequential divergence from main

I compared actual main and #960 peer traces, not just the final failure tails. Ignoring diagnostic bookkeeping fields, the peer sends/receives and batch events match until the first suppressed resend at **39690.055 ms**.

The first probe had already been deliberately dropped by the simulator's guaranteed gray period:

```text
39615.951 ms node 2: DIAG send MsgApp 2->1 term=4 prev=93 last=94 commit=86 beat=false ...
39620.375 ms node 1: DIAG gray-drop MsgApp from=2 term=4 prev=93
```

The drop clears the gray period. Heartbeat responses then ask Raft to probe again. Main sends four copies of entry 94 at **39690.055 ms**. #960 suppresses all four because the earlier, now-written append has not been answered:

```text
39690.055 ms node 2: DIAG send MsgApp 2->1 term=4 prev=93 last=94 commit=94 beat=false carry=false q=93..94 written=497 end=154 age=74.104192ms
39690.055 ms node 2: DIAG HOLD 2->1 term=4 prev=93 last=94
```

Main's node 1 rejects the too-high previous index; the leader receives that rejection and starts backfilling after 86 at **39716.602 ms**. With #960, the next larger append (through 95) gets past `holds` at **39791.457 ms**; its rejection and the backfill start come only at **39816.484 ms**:

```text
# main
39716.602 ms node 2: DIAG recv MsgAppResp 1->2 term=4 prev=93 count=0 commit=0 reject=true beat=false
39716.602 ms node 2: DIAG send MsgApp 2->1 term=4 prev=86 last=94 commit=94 beat=false
# #960
39816.484 ms node 2: DIAG recv MsgAppResp 1->2 term=4 prev=93 count=0 commit=0 reject=true beat=false
39816.484 ms node 2: DIAG send MsgApp 2->1 term=4 prev=86 last=95 commit=95 beat=false ...
```

That is the initial real delay caused by suppression: a lost probe's rejection/backfill is delayed, not a byte-identical append still being delivered. The later workload/network trajectory differs. Main never has the checksum-failure stop seen in the failing run. The **last `HOLD` before the timeout is at 40068.069 ms**, for `prev=86 last=102`. There is no held resend of client 5's index 924, nor a heartbeat-lane blockage keeping this call pending through its timeout. The new leader and node 3 exchange heartbeats and commit the surviving entries normally.

The simulator uses the same scenario RNG for network write delays and client work, so changing transmitted messages can change later requests and their endpoints. I have not reconstructed every intervening random draw; the evidence establishes the first traffic change and the eventual lost proposal, not a single continuous multi-second queue blockage.

## Switch-off controls

Each control below is **one seed-99 replay**, changing only the stated behavior from the diagnosis source. Temporary switches were restored, not committed as fixes. All test commands, including instrumented repeats, ran under:

```sh
flock /tmp/tigerstore-740-heavy.lock systemd-run --user --scope -q \
  -p MemoryMax=4G -p MemorySwapMax=0 \
  env GOFLAGS=-p=2 GOMEMLIMIT=1536MiB SIM_SEED=99 SIM_SEEDS=1 \
  scripts/sim.sh ./internal/sim '^TestScenarios$' -test.v -test.timeout 30m
```

- **#960 as supplied, with diagnostic tracing:** FAIL; trace `140fa98d44cc8768`, history `3d177af70dba9f6e`.
- **Main control:** PASS; trace `106cd62227c6d33e`, history `c2b9e7493a1718b0`.
- **`holds` off alone**, queue/answers/bounds and restart-at-each-answer lane tracking retained: PASS; trace `106cd62227c6d33e`, history `c2b9e7493a1718b0`. All disk hashes also match main: node1 `9c5ff861d507d329`, node2 `5902776c8edf8db6`, node3 `8d44a41017bde9dd`.
- **Lane rule alone changed to keep its original tick until every queued append is answered**, `holds` retained: PASS; trace `c11a32f5341eb97e`, history `7a593449a0da295c`.
- **Corruption flip off alone:** retain the same value/byte selection, trace and accounting, but skip `Disk.Rot`: PASS; trace `8245f932aa67b018`, history `8ec046525237ee1b`. This control changes the downstream execution too; it is not the same client call repaired in place.

In particular, the passing lane control **first changes actual heartbeat routing at 1681.343 ms**, well before healing and the first suppressed append:

```text
# supplied rule
1681.343 ms node 3: DIAG send MsgHeartbeat 3->2 term=3 prev=0 last=0 commit=7 beat=false ...
# keep-marked rule
1681.343 ms node 3: DIAG send MsgHeartbeat 3->2 term=3 prev=0 last=0 commit=7 beat=true ...
```

Thus that pass is not evidence that seed 99 directly exercises the partial-answer/held-resend lane bug. It already takes another path before the failing run's relevant events.

## Tracing and limits

The diagnostic branch keeps a longer ordinary trace and separate peer/batch/expiry diagnostics. Hashing reconstructs the original trace buffer's repeated 750-line evictions at a 3000-line capacity. Added diagnostic messages never enter that buffer or its hash. The failing trace/history **and all disk hashes remain identical** across the progressively instrumented replays; main's hashes likewise remain stable. This establishes that the tracing preserved these executions rather than moving the failure.

Not established: which precise client/watch read first touches the rotten value at the checksum stop, or every scheduling/RNG transition between the first held probe and that read. I did not establish a data-safety error in `holds`, or that changing the lane rule is a causal repair for this particular timeout. What is established is the delayed lost-probe recovery, the main-equivalent `holds`-off control, and the exact missing proposal/late server timeout that produces the liveness failure. No fix is proposed or implemented here.
