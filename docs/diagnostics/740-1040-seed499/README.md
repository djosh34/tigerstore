# #1040 / TestScenarios seed 499 diagnosis (not a fix)

Base: `b5072911a78ac573e9f5240ea76e718741718568`.
Branch: `diag/740-1040-seed499`. Level 2 diagnosis; no PR or merge.

## Verdict

**#960's repeated probe appends, a known cause of #851/#973, not a demonstrated defect in #1040's deferred history move.** The move's timing leads this seed into a replacement member's replication backlog. That follower is essential to the surviving quorum after healing. It receives the same 1 MiB append eight times while the next append waits. Clients spend most of the count window waiting for the quorum, or waiting on/excused for replacement nodes. Only 47 calls count.

Unlike #1036's seed 12, the final global rule start did **not** move: `lateStopAt = grayHealedAt = 0`, healing = 67.368039276 s, `liveFrom` = 71.368039276 s, stop = 77.368039276 s. The full nominal six-second window exists. It is not simply seed 12's shortened-window/flat-count mechanism. #1004 nevertheless gives relief because its healing-time extension sees fenced nodes which are replaced later.

## Replay / resource discipline

Every build and run used the shared lock and scope, one seed at a time:

```sh
out=$(mktemp -d)
flock /tmp/tigerstore-740-heavy.lock systemd-run --user --scope -q \
  -p MemoryMax=4G -p MemorySwapMax=0 \
  env GOFLAGS=-p=2 GOMEMLIMIT=1536MiB SIM_SEED=499 SIM_SEEDS=1 SIM_OUT="$out" \
  scripts/sim.sh ./internal/sim '^TestScenarios$' -test.v -test.timeout 30m
```

Unmodified head reproduced the supplied hashes and verdict exactly:
`trace 31f56814a3f6b80f history 951b9438d6df3aec`, `only 47 calls completed after healing`.
The committed diagnostics retain more trace, log received appends, replacement catch-up and history-move counts, print final checker state, and save passing seed-499 controls. They preserve **the original history and every node hash**, while intentionally changing trace hash to `a88d63a76fb7dbaa`. No wl production change is retained.

## Direct mechanism evidence

Line numbers below refer to the uncompressed `baseline/trace.txt.gz`; `baseline/events.txt` also carries the original trace line numbers.

- Lines 423–424: old node 4 is fenced at 22.327906 s; lines 662–664: replaced by `1036587513` at 37.170585 s, started 37.262235 s. It suffers further recovery faults and finally restarts 67.496730 s, with entries/commit **0**.
- Old node 5 fences at 49.395263 s; old node 1 at 50.510332 s. Both remain fenced at healing. Nodes 2 and 3 recover through entry 786; node 3 leads term 6 at 69.275675 s. The third surviving voter is the empty-log replacement `1036587513`.
- The append trace directly shows the duplicate backlog:

  | receive time (s) | append to 1036587513 | receiver applied before receipt |
  | --- | --- | --- |
  | 70.244995 | 1–408 | 0 |
  | 70.787769 | 1–408 | 408 |
  | 71.345294 | 1–408 | 408 |
  | 71.884216 | 1–408 | 408 |
  | 72.414080 | 1–408 | 408 |
  | 72.959777 | 1–408 | 408 |
  | 73.499481 | 1–408 | 408 |
  | 74.037024 | 1–408 | 408 |
  | 74.386982 | 409–792 | 408 |

  These are trace lines 1365, 1371, 1373, 1385, 1388, 1418, 1422, 1430, 1436. All are leader 3, term 6, same previous index 0 for the repeated append. This is seven redundant copies, not a slow history trim.
- The follower reaches its replacement target 754 at 74.412158 s (line 1440). Its first history move is **later**, 74.435222 s (line 1442). Healthy nodes' startup history moves were already done at 67.522361/67.632802 s (lines 1306/1317). Their next moves run after replication resumes, at 74.423386/74.443801 s. No move on the lagging follower explains the four-second applied-408 plateau.
- Old node 1 is replaced at 75.082015 s and starts at 75.178620 s; old node 5 is replaced at 75.120576 s and starts at 75.167644 s. They catch their targets at 75.707772 and 76.918158 s. Node 5 also receives repeated 1–408 appends (75.778814, 76.010743, 76.254776, 76.486970, 76.718688 s); see the complete trace.
- All five final nodes are running, term 6, commit = applied = **898**. No final fenced node or persistent loop stall (`baseline/nodes.txt`, lines 1–2, 15–16, 29–30, 43–44, 57–58). At 72.5–72.6 s the surviving processes turn at 47/63/81 turns/s, not a history-due spin.

## Client evidence / why exactly 47

`baseline/calls.tsv` has one row per call, original calls.txt line number, client, node **slot** (not replacement member ID), call/return, request type, and success/error. `history.json.gz` preserves the checkable full operation history. A call belongs to a phase by its **start**, as checkLive does.

| client | before healing calls/errors | after healing calls/errors | starts >= liveFrom calls/errors | counted |
| --- | ---: | ---: | ---: | ---: |
| 0 | 190 / 67 | 13 / 7 | 8 / 2 | 5 |
| 1 | 207 / 66 | 18 / 5 | 14 / 1 | 6 |
| 2 | 181 / 61 | 13 / 4 | 10 / 1 | 6 |
| 3 | 209 / 68 | 19 / 3 | 17 / 1 | 9 |
| 4 | 209 / 83 | 18 / 2 | 16 / 0 | 9 |
| 5 | 206 / 70 | 8 / 4 | 5 / 1 | 3 |
| 6 | 207 / 60 | 13 / 3 | 12 / 2 | 3 |
| 7 | 189 / 64 | 9 / 2 | 8 / 1 | 6 |
| 8 (clientv3) | 134 / 23 | 29 / 1 | 28 / 0 | 0 |
| **total** | **1732 / 562** | **140 / 31** | **118 / 9** | **47** |

The 118 starts in the rule window split into node 2: **30**, node 3: **17**, node 4: **40**, node 1: **19**, node 5: **12**. All 47 on nodes 2/3 succeed. All 71 on slots 1/4/5 are excluded by their replacement `stalledAt` spans, even successes. Their spans end at 81.707772153 / 80.412157650 / 82.918158266 s, all after stopAt. Clientv3 stays on slot 4; all its calls are thus excluded.

Of the nine errors starting inside the rule: seven are connection refused on old slots 1/5, one is no leader on newly starting slot 1, and one is an already-compacted revision on slot 4. All are excused; there is no timed-out countable call. There are ten timeouts starting after healing but before liveFrom (calls.txt 1745–1754), including client 3's 71.314–74.314 s read just **before** the 71.368 s start.

The quorum delay is visible even on successful countable calls: client 7's Txn to leader 3 at 71.466–74.420 s, client 4's Txn to node 2 at 71.625–74.563 s, client 6's Txn to node 2 at 71.839–74.563 s (calls.txt 1755/1759/1761). Near the end, all eight direct clients wait on slot 5 and finish together at 77.475 s, after the 77.368 s stop (calls.txt 1865–1872). Only clientv3 keeps making calls in the last part of the window, and none of its slot-4 calls count.

Relevant source on this diagnostic branch:
- `internal/sim/check.go:33–55`: ignores starts before liveFrom, then replacement/stall excuses before incrementing the flat count; minimum 50.
- `internal/sim/replace.go:50–59`: retains old history and adds a fenced-to-replacement-catch-up stall span.
- `internal/sim/wlnode.go:312–318`: closes that span at catch-up plus MaxDown + LiveAfter.
- `internal/wl/raft.go:649–680`: sendPeer has a backlog bound, but no outstanding-append deduplication.
- `go.etcd.io/raft/v3@v3.7.0/raft.go:1579–1597`: a heartbeat response clears MsgAppFlowPaused and sends another append while behind/probing.

## Controls (all on b5072911 plus the same diagnostic logging)

| control | result | count | history hash |
| --- | --- | ---: | --- |
| no production changes | fail | 47 | `951b9438d6df3aec` |
| #1004 healed-link buffer only: Write uses max(sendBuffer, 4 MiB) once healed | fail, identical history and node hashes | 47 | `951b9438d6df3aec` |
| at heal add 1200 ms to stopAt and endAt, leave liveFrom unchanged | pass | 94 | `67334139d354efbe` |
| #1004 whole-window rule only: extendLiveness uses max(3 s, Heal − LiveAfter), called at healing | pass | 123 | `266c8d8000f78f53` |
| #960 production patch, commit 57a5a752, only conn.go/loop.go/raft.go | pass | 316 | `bd4526e1241ac613` |

The 1.2 s extension leaves the **first 1864 completed call records byte-identical** to baseline (everything completed before original stopAt). The pending slot-5 completions occur after original stop and may reorder/change as extra clients now run. This control is not a different pre-heal fault run.

#1004's whole-window-only control moves stopAt to 79.368039276 s: healing still sees fenced nodes, so liveFrom at healing includes the extra two seconds, even though final liveFrom loses them after replacements. Its global start at final checking remains 71.368039276 s. This is recovery of count coverage, not removal of duplicate appends.

#960 changes timing before healing too, so its pass alone is not proof; the unchanged-history baseline's **directly recorded duplicates** identify the known mechanism. `controls/960.patch` is exactly the production-only patch used (it is not applied on this branch). Each control retains calls, hashes and checker state under `controls/`.

## Disposition

List seed 499 under **#851, repeated-append / #960 cause**, not a new #1040 history-move bug, subject to the level-1 worker's ruling. #973 names the same cause when a countable call times out. #798 is an unrelated lost-quorum/watch rule issue. The production remedy is #960's outstanding-append suppression, not reverting history-move deferral. #1004's window adjustment also makes this particular seed pass, but does not cure the duplicate replication.

Primary references: https://github.com/djosh34/tigerstore/pull/960 ; https://github.com/djosh34/tigerstore/issues/851#issuecomment-7242592544 ; https://github.com/djosh34/tigerstore/issues/973 ; https://github.com/djosh34/tigerstore/pull/1004 .
