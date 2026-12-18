# How large can one Nectere swarm get?

On a mesh comparable to the [four-peer load test](../../../docs/plans/load-1001-findings-2026-12-15.md#run-history), I would plan for **about 1,000 enrolled members, 100–250 simultaneous workers and roughly 1,000 short tasks per swarm** for substantial jobs. A few thousand tasks are plausible when a handoff can take seconds. For millisecond decisions, run a batch inside a worker and settle a consequential outcome once. A swarm member, a waiting task and an entry in a numerical cache have very different costs.

This is a planning estimate. On the real mesh, 801 workers and 200 parked verifiers joined a coordinator with 256 remote slots. One wave accepted 784 of 801 tasks before cancellation, another reached 675 before a quota pause and cancellation. The load test reported 79–98 MB of live coordinator heap under load. That excludes the workers' memory. The new tests below used local storage and fake language servers on an Apple M4. No GPU rentals or live swarm traffic.

## Three different ceilings

| What we exercised | Largest passing observation | What the result establishes |
|---|---:|---|
| [Static pipeline](engine/README.md) | 20,000 nodes | Held 19,999 waiting, verified the first handoff and reached a child. More sizes were not tested. |
| [Dynamic swarm](results/stock.jsonl), three members | 18,432 short tasks | Declared, accepted the root, reloaded from SQLite and found the correct two children ready. |
| Dynamic swarm at the configured hard roster limit | 4,096 members and 4,096 tasks | Accepted one root and recovered the expected ready set. The full roster did not execute. |
| [Independent cache prototype](compact/main.go) | 4 million records | Propagated small integer updates in memory. No enrolled members, durable records or neural calls. |

The [tree policy](../../../internal/swarm/model/types.go#L86) allows 2,048 unique members by default and 4,096 at most, including the coordinator and parked members. The limit applies across a linked tree. Active swarms per tree default to 250 and cap at 500, with at most 20 children per parent and depth 10. The local active conversation limit defaults to 64 per host. Slot limits, quotas, independent witnesses and shared write paths still constrain useful work. Independent roots can partition work with separate limits. We have no evidence of unbounded federation.

At 18,688 and 32,768 tasks the [same declaration failed](results/checkpoint.log) in the 256-task chunk beginning at zero-based index 18,432. The pinned Nexum revision 0803000bdab0 limits a complete encrypted checkpoint to 16 MiB in nex/store.go. The [registration path](../../../internal/swarm/task_declaration.go#L768) appends the signed revision before the optional sharded write. Earlier chunks can remain registered after a later chunk fails. Longer text, more dependencies or additional revisions can exhaust space sooner. No claim of an exact task maximum follows from this bracket.

Static graph shape matters too. A 20,000-node binary tree added 75.45 MB of live heap at the hold point. A 2,000-node chain added 94.78 MB because [validation stores every ancestor](../../../internal/schema/schema.go#L593). The chain has nearly two million ancestor entries. For a shallow pipeline, thousands of parked nodes are realistic. A long sequential history is better represented by an event log and snapshots than by materializing its full transitive closure.

## Where time went

One request declared a tree of small synthetic tasks. Workers and witnesses started parked. Only the root was ready. Using the real manager, default GoalStore and per-swarm SQLite, the probe claimed the root, submitted a short report, recorded a separate witness review, accepted it, checked the exact ready set and flushed. Then it closed and reopened the manager, checked roster and task counts, and checked the ready set again. Restart is timed separately. The manager uses the [repository's test language server](../../../internal/swarm/task_boundary_bench_test.go) and automatic dispatch is off. A ready child has not yet run.

| Tasks | Members | Standard handoff including explicit index sync | Experimental handoff with same sync |
|---:|---:|---:|---:|
| 1,024 | 1,002 | 1,179 ms | 67 ms |
| 4,096 | 256 | 1,493 ms | — |
| 4,096 | 1,002 | 4,474 ms | — |
| 4,096 | 4,096 | 17,659 ms | 234 ms |

The first row shows medians of three fresh swarms per mode. Other rows are single observations. With regular flushing, 4,096 tasks and three members took 100 ms. Increasing the roster to 4,096 took 22.20 s while the added live Go heap was only 25.06 MB. The experimental version with that roster took 210–256 ms over three fresh swarms. Compare [stock](results/stock.jsonl) and [experimental](results/indexed.jsonl) rows with matching sync_index settings. Times fluctuate with background flushing, contention and garbage collection. These are individual handoffs, not sustained rates or mesh latency.

The [profile](results/cpu.txt) shows task cloning and GC. The [conversation index](../../../internal/swarm/swarm_startup.go#L821) can walk and clone the entire task list once per eligible member under a lock. With 4,096 of each that permits 16.8 million task visits per refresh. The [experimental code](pending.gotxt) builds a set of outstanding witness and coordinator actions in one task pass, then consults it per member. It checks wake sequences and ballots on the locked snapshot and discards the set at unlock. No cross-event cache invalidation is needed.

This is an isolated build overlay. The shipping runner is unchanged. [Side-by-side checks](results/check.jsonl) compared the predicates during the same locked refresh on three graphs, including 127 children becoming ready. Separate active-conversation, killed-member and wake-reconciliation tests passed. A production change still needs broader checks including dissent, concurrent board updates, ballots, and sustained multi-peer churn.

### Network allowance

For an illustrative dependency path, add the number of sequential request/response exchanges times the measured round-trip time, plus transfer, queueing, worker inference, and any additional remote storage waits. Four sequential exchanges at 25 ms add 100 ms. A 1 MiB artifact at 100 Mbit/s costs at least another 84 ms before protocol overhead. These are assumptions, not measured Comlink timings. Parallel peers can overlap requests. A dependent join still waits for the required responses. Place frequently interacting groups together and send the smallest verified change across machines.

## Keeping a billion entries addressable

The [cache experiment](compact/results.jsonl) used 32 bytes per record, including four 32-bit downstream IDs, a 64-bit epoch, a four-input receipt mask and a 32-bit value. Only ready IDs are visited. A single owner ignores duplicate inputs and old epochs. Each child fires once when all four slots arrive. Reversing delivery order produced the same final checksum, and all rows reached the expected epoch and mask.

| Quantity | Raw storage |
|---|---:|
| Four million FP16 parameters | 8 MB |
| 250,000 explicit cache records | 8 MB |
| Four million explicit records, measured | 128 MB |
| One billion such records, extrapolated | 32 GB |
| One billion full 192-number FP16 vectors, extrapolated | 384 GB |

Decimal units. The table excludes allocator overhead, active queues, payloads, keys, logs, replication, and the work of running the model. The tiny reducer uses fixed edges and an integer operation in one address space. Its single-sweep time is not an inference benchmark. No billion-node graph was run. A learned model cannot promise exact lookup for arbitrary records based on parameter count alone.

I would share the learned transition function across many records, keep durable evidence and ownership in Nexum, and derive the ready set from accepted events. Store references and versions for cold nodes. A working set of one million [192-value](../beam/README.md#the-learned-part) FP16 states needs 384 MB of vector storage. Cache predictions by model version, typed inputs and evidence versions. A new observation invalidates affected consumers. Require fresh permission checks before committing any result. This keeps wait cost proportional to stored state and lets independent ready nodes share a batch.

## Reproduction

Run from this folder with cached Go dependencies and Python 3. A case is specified as tasks, members and fan-out separated by colons. Each case uses a new process and temporary test directory. Dynamic tests set a 128 MiB Go soft target. Heap deltas are post-GC above the pre-manager baseline. Filesystem figures sum logical file sizes including SQLite side files. Garbage collection and flushing can overlap operations.

```sh
./engine/run.sh
./probe.sh 15:3:2 256:3:2 1024:3:2 4096:3:2 16384:3:2 18432:3:2
./probe.sh 1024:1002:2 2048:2048:2 4096:4096:2
MODE=check ./probe.sh 15:15:2 256:64:8 128:50:127
SYNC_INDEX=1 ./probe.sh 1024:1002:2 1024:1002:2 1024:1002:2 4096:4096:2
SYNC_INDEX=1 MODE=indexed ./probe.sh 1024:1002:2 1024:1002:2 1024:1002:2 4096:4096:2
GOPROXY=off go run -mod=readonly ./compact
```

For a CPU profile, set SCALE_PROFILE to an existing absolute temporary directory and run one case. Use `go tool pprof -top -cum` on the resulting profile. To reproduce the size failure separately, run `./probe.sh 18688:3:2`. The command exits with a checkpoint error on this revision. All newly built test binaries use [Go overlays](overlay.py) and never replace production files.
