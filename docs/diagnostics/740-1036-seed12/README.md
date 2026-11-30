# Diagnosis only: #1036, TestScenarios seed 12

Base: `b9736c7c4a630f8120e27fe6e11c51d4d8f5ade2`. Branch:
`diag/740-1036-seed12`. No production fix, PR, or merge.

## Verdict

**The budget announcement moves the trace into #851, cause 2 (seed 993's
mechanism): too little countable load with a fenced node, a pinned clientv3
client, and the rule's flat 50-call minimum.** It is neither #973's repeated
append/catch-up stall nor #798's watch-with-quorum-loss rule.

Primary prior classification:
https://github.com/djosh34/tigerstore/issues/851#issuecomment-7242592544

The rule's wording is misleading here: 165 calls *start after healing*, of
which 110 succeed, but only 32 start in its much later eligible window.
There is no failed eligible call to a healthy node.

## Unchanged replay and mechanism

Both the unmodified head and this diagnostic logging replay fail with exactly:

```
trace 75390bd99192778b history 224b59c89561dd2e
node1 d7e669944f763c3f node2 e7840cfb130a6549 node3 302f746b66eca2dd
```

`early-trace.txt` preserves the previously discarded early trace without
changing the ordinary trace ring or its hash. Important lines:

- 577-578: at **33.225213 s**, node 2 refuses its intentionally damaged log
  (`record at log offset 49285 does not check ... later sync ... durable past
  it`) and is fenced for good. Line 243 shows the injected rot at 8.332403 s.
- 676: healing at **39.793878849 s**.
- 678: node 1 restarts at **39.891019 s**.
- 713-714: node 1 leads at **42.126092 s**, node 3 knows it at **42.128075 s**.
- 803: the operator only tries to replace node 2 at **51.329438 s**, after
  client load has stopped; `memberCall` then refuses to start the operation.
  The node remains fenced (zero replacements).

A gray fsync ends at **41.092378617 s**. `recovered()` uses the later of that
and healing, adds 4 s `LiveAfter`, then another 2 s for the fenced node:
**liveFrom = 47.092378617 s**. `extendLiveness()` leaves only its minimum
3-second client window, ending **50.092378617 s**. See baseline source
`internal/sim/check.go:829-876` and `internal/sim/gray.go:119-123`.

The full counters and individual eligible calls are in `baseline-counts.txt`.
Times there are nanoseconds; node numbers are human-readable, 1-based.

| client | calls before healing | calls after healing | successful after healing | eligible-window calls | eligible successes | excused fenced calls |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 90 | 51 | 36 | 13 | 7 | 6 |
| 1 | 62 | 44 | 29 | 19 | 13 | 6 |
| 2 | 61 | 31 | 20 | 7 | 3 | 4 |
| 3 | 61 | 36 | 25 | 14 | 9 | 5 |
| 4 (clientv3) | 20 | 3 | 0 | 1 | 0 | 1 |
| total | 294 | 165 | 110 | 54 | **32** | **22** |

All 32 eligible successes go to nodes 1 or 3 and answer in **11-25 ms**
(median 22 ms from the millisecond-rounded calls artifact). The other 21
ordinary-client calls immediately get `sim: connection refused` from node 2.
The 22nd excused call is client 4's Txn to node 2, **49.276262639-52.276262639 s**,
which times out. Its other post-healing calls start at 42.359 s and 45.875 s
and also time out after 3 s. It is not blocked forever: it repeatedly calls
its one configured endpoint. Ordinary clients choose a random voter and
back off up to a second after errors (`internal/sim/client.go:98-107,153-159`);
clientv3 stays on `c.node` (`client.go:99-103`, `v3client.go:33-47`).

Baseline `internal/sim/check.go:39-42` excludes all 22 fenced-node calls;
`:50-51` then compares the remaining 32 with an unconditional 50. That is the
same precondition failure already classified for #851 seed 993.

## Controls (all single-seed, under the shared lock)

1. **Disable only key-cap refusals; keep announcements, comparisons, and growth
   calculations.** In `keyCapRefuses`, replace the final return expression
   with `return h, false`. Still fails with **all five hashes identical**.
   See `no-cap-refusal-summary.txt`. Thus NOSPACE/key-cap admission is not in
   the causal path. The original history has no NOSPACE response either.
2. **Give the client window 1.2 s more, without changing budgets or wl.** In
   `extendLiveness`, replace `3*Second` with `4200*Millisecond`. **Passes every
   checker**, with **52 eligible successes**, distributed 10/21/5/16/0 across
   clients, and 28 fenced-node calls still excused. Healing, gray-fsync end,
   and liveFrom remain exactly unchanged. Stop is **51.292378617 s**, still
   before the scheduled replacement at 51.329438 s: **one fenced, zero
   replaced**, clientv3 still gets no success. The 50th eligible success
   completes at 51.190977049 s. See `window-plus-1200ms-counts.txt` and its log.
   The saved early trace matches the failing replay until after its original
   load stop, so this is not a new random fault scenario.
3. **Suppress the budget wire field and the announces budget comparison**
   (the worker's control, independently repeated). **Passes**, trace
   `f7d1b153d432765a`, history `cb6b1ae6b2bbea92`. The first ordinary trace
   difference is already at **4.625648 s**: failing run `links 001011`,
   no-budget run `links 111101` (line 140), long before the failing healing
   window. In the passing run, the fenced node is replaced, there is no gray
   fsync after healing, and liveFrom is 43.793878849 s. It has 538 eligible
   successes. This is a changed random fault trace, not evidence that the
   announced cap should admit different writes. See `no-budget-field.log`.

There is no re-announcement storm: the final applied operation counters have
only seven `kMemberAttrs` operations (kind 22), and both live nodes stop
writing after the load/lease-expiry work rather than publishing every second.
No quorum is lost; the window control passes the watch checks too. Healthy
nodes serve promptly, with no eligible healthy-node timeout or catch-up
stall, unlike #973.

## Disposition / fix direction

List seed 12 under **#851, cause 2**, not #973 or #798. No #1036 production
fix is indicated. The follow-up belongs to the simulator's minimum-load
precondition: provide enough load/window from eligible clients despite
fenced-node exclusions and their backoffs, or otherwise make that minimum
account for eligible client-time. Preserve the existing per-call
success/deadline checks; do not globally relax the 50 or excuse healthy-node
timeouts. The 1.2-second extension above is a diagnosis control, not a
proposed general fix.

## Replay / instrumentation

```
flock /tmp/tigerstore-740-heavy.lock systemd-run --user --scope -q \
  -p MemoryMax=4G -p MemorySwapMax=0 \
  env GOFLAGS=-p=2 GOMEMLIMIT=1536MiB SIM_SEED=12 SIM_SEEDS=1 \
  SIM_OUT="$(mktemp -d)" \
  scripts/sim.sh ./internal/sim '^TestScenarios$' -test.v -test.timeout 30m
```

The only executable changes kept on this branch are diagnostics in
`internal/sim/sim.go` (retain trace lines before 60 s separately) and
`internal/sim/check.go` (write counts and early trace as simrun artifacts).
All additions run under `simrun.Aside`; the unchanged replay verifies their
noninterference. Controls are reverted. Run one seed per process: the
scratch trace slice is deliberately single-seed diagnostic state.

All source line numbers above refer to b9736c7c, before diagnostic insertions.
The tail of `early-trace.txt` also includes the end-of-run recoverability
checks' fresh node starts at their own small simulated timestamps; those
are not restarts during the original scenario.
