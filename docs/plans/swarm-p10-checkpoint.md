# Swarm refactor checkpoint: P00–P10

Implementation baseline: `2f8fe99`, refreshed 2026-12-11 after `git pull --ff-only` reported the checkout current. Branch: `codex/swarm-p10`. This is the historical record for the first eleven work packages in [the full plan](swarm-modularization.md). The user subsequently authorized P11–P18; see the [P18 checkpoint](swarm-p18-checkpoint.md) for that extension. The ownership and future-work references below describe the P10 milestone.

## Ownership at this checkpoint

`swarm.Manager` retains its public API. Its existing `liveSwarm` remains the sole mutable aggregate and reservation owner. The new components have narrower responsibilities:

| Component | Owns | Boundary |
| --- | --- | --- |
| `swarm/model` | Persisted value definitions, custom decoding, detached copies | No stores, manager, host implementation, or execution handles |
| `swarm/reviewpolicy` | Eligibility, graded-input normalization, quorum, dissent, settlement decisions | Values in; decisions/errors out; no writes or signing |
| `swarm/lifecycle` | Fenced claim, contribution, report, review, challenge, resolve, rework, dependency-readiness transitions | Detached task results; explicit clock; no I/O or retained aggregate references |
| `swarm/commitment` | Artifact/report preparation and signed claim/review/report/resolve operations | Detached requests, identity-scoped signer capabilities, leased stores, verified receipts |
| `swarm/state` | Repository, dirty-set, board-query and blackboard contracts | Value/contract package |
| `swarm/state/backend` | Backend selection, physical SQL pools, leases, schema initialization, Nexum handles and physical cache operations | One physical pool owner; opaque pool identity for shared-pool accounting |
| `swarm/state/sql` | SQL snapshot/dirty projection and indexed board/blackboard queries | Existing schema and namespaces |
| `swarm/state/flatfile` | JSON/JSONL snapshot/board/blackboard persistence and atomic-file helper | Existing file formats and permissions |
| `lsclient/model`, `worktree/model` | Leaf question/worktree records needed by persisted snapshots | Existing public names remain aliases |

The facade still acquires task reservations, checks current membership/lineage/resource facts, leases stores, invokes adapters outside the task lock, rechecks the task version, installs a detached transition result under the lock, and performs board/member/resource/runtime effects in their existing order. Single and batch paths share the same helpers. Auto-dispatch and automatic settlement reach those same claim and resolve boundaries.

This is an intermediate architecture. The facade still contains orchestration and mutable member/gate/resource state. The remaining aggregate residency/cache scheduling bridge moves in P19; physical pool operations have moved already. Lineage, placement, workspace, runtime, Accord authority, and secondary writers move in P11–P19. No lower component holds the Manager, liveSwarm, or an interface/callback to the entire aggregate.

```mermaid
flowchart LR
  API["MCP / HTTP / DAG callers"] --> M["swarm.Manager + existing aggregate"]
  M --> P["reviewpolicy: pure decisions"]
  M --> C["commitment: artifacts + signing + Nexum"]
  M --> L["lifecycle: fenced detached transitions"]
  C --> B["state/backend: physical stores and leases"]
  M --> S["state/sql or state/flatfile"]
  S --> B
  L --> V["model: values and encoding"]
  P --> V
```

## Work-package evidence

| Package | Implementation and checks |
| --- | --- |
| P00 | Strict shared coordinator verdict parsing; invalid existing vault keys fail without replacement; atomic concurrent key creation; terminal execution/cancellation/persistence barrier; per-writer persistence completion; packaging copy failures propagate; legacy 3P fallback model names retain their correct WTU weight; baseline model/Node/macOS test fixtures corrected against the pulled revision. Regression and packaging failure-injection tests cover the changes. |
| P01 | Historical wire fixture generated from untouched `2f8fe99`, import/aggregate-pointer architecture guard, writer inventory and tutorial specification below, before/after benchmark record. |
| P02 | Task/review records and their custom encoders moved with aliases. Historical field/tag/type closure and JSON/Nexum hashes remain identical. |
| P03 | Review assignment/independence facts, input normalization, V2 dissent/fast-reject, V3 quorum/stage policy and automatic settlement decisions run in pure policy. Matrix tests cover waiting, acceptance, rework, exhausted budgets and specification defects. |
| P04 | One review adapter owns prepare/sign/apply. Transcript tests preserve actor/grant/scope, signature domain, request ID, previous head, height, proof verification and retry behavior. Receipts bind all review request inputs. |
| P05 | Single/batch/automatic review uses one detached transition. Version fences reject stale receipts. Challenge amendments share the reservation; tests prove a competing in-flight operation cannot consume the challenge budget. Existing board/wake/rework order remains in the facade bridge. |
| P06 | Remaining snapshot closure, board/blackboard values and repository contracts moved. Clone isolation, aliases, custom decoding and historical wire checks cover this closure. |
| P07 | Flat-file/SQL/backend implementations extracted. Race checks cover reopen/restart, dirty writes, indexed board queries, SQL read pools, SQLite WAL, shared per-tree database ownership, store/cache lifetimes and sharded stores. No schema migration. |
| P08 | Ordinary/batch/next-ready/auto-dispatch claim paths call the same claim adapter and transition. Tests preserve request IDs, roles, admission order, generation resets, pins, provisional reservation rollback and partial commitment visibility. |
| P09 | Primary and staged reports use artifact/report adapters and detached transitions. Tests cover remote generation fencing, immutable inputs, output identity, child rollups, streaming/causal metadata, worker parking and failure-before-append. Staged preflight generation is carried through the second lock acquisition. |
| P10 | Ordinary/batch/automatic resolve and rework use resolve adapters/transitions. Signed accept/reject/incomplete proof tests cover finalize/handoff ordering and partial failures; readiness policy preserves gate outcomes, holds, soft skips and terminal states. Resource release, plan re-anchoring and dispatch remain ordered facade effects. |

## Writer inventory and migration obligations

This is a responsibility inventory, not a claim that all mutation sites have moved. The final direct-writer audit and aggregate ownership transfer remain P18/P19.

| Writer/entry family | Current authority and route | Remaining owner/milestone |
| --- | --- | --- |
| `ClaimTask`, `ClaimNextReady`, batch claim, auto-dispatch, rework claim | `claimTaskLocked` reserves; commitment adapter signs; `ApplyClaim` returns next task | Placement/resource selection P13; aggregate P19 |
| `ReportWork`, generation-bound remote report, staged contribution | Child observations before parent lock; report/contribution adapters and transitions; facade installs | Lineage P15; V3 authority integration P17; aggregate P19 |
| `WitnessReview`, batch review, challenge amendment | Facade membership/reservation; pure policy; review adapter/transition | V3 authority P17; aggregate P19 |
| `ResolveTask`, batch/automatic settlement, queued/deferred rework | Resolve adapter/transition; readiness policy; facade resource, attention, board and dispatch effects | Resources/workspace P13/P14; aggregate P19 |
| Create/register tasks, DAG surgery, holds, skip/cancel/supersede/bypass | Existing aggregate; shared pure dependency/gate readiness; existing signed lifecycle receipts | Remaining command/plan writers P18; aggregate P19 |
| Spawn, finish, kill, reparent, inherited/shared membership | Existing aggregate and lineage/resource trackers | Runtime P11/P12, resources P13, lineage P15 |
| Watchdog/healer/stop guard, wake completion, remote dispatch observations | Existing aggregate and runtime registries | Runtime observation/command conversion P12/P16 |
| Accord opening/voting/resolution/actuation/authority/streaming | Existing gate state and V3 session owners | Accord P17; actuation binding and recovery P22 |
| Steering, model switching, budget accounting, subscriptions, board/blackboard | Existing aggregate and root trackers; physical projections now repositories | Resources P13, collaboration P18 |
| Startup hydration, archive/finish cleanup, residency/cache rebalancing | Facade selects aggregate residency; backend owns physical pools and leases | P19 bridge removal; P20 recovery journal |

Future extracted handlers must return detached results or explicit effects. They must not add a second task/member/gate registry, accept a Manager callback bundle, or mutate another owner's maps. Changes affecting eligibility or transition outcomes must keep the reservation and expected generation/head/status across external I/O. Cross-swarm observations require their own lineage bindings. Member/gate/resource reservations are not interchangeable with a task version.

## Compatibility and durability

- The historical fixture covers 61 record definitions plus representative canonical bytes/hashes. Aliases preserve source assignments, JSON tags and custom methods. Reflection exposes the new defining package; no production reflection/type-name/gob consumer was found. The fixture normalizes only those documented package moves.
- Public Manager methods, transport DTOs, signed request IDs/domains, protocol heights, SQL schemas, storage namespaces and existing file layouts are preserved. DAG surgery receipts, mesh placement, remote overlays and Linux lease enforcement remain present.
- Intentional corrections: malformed coordinator output cannot imply acceptance; corrupt/unreadable keys cannot be replaced; resume waits for prior execution/cancellation cleanup; challenge amendments cannot race reserved reviews; late staged reports cannot enter a successor generation; legacy 3P fallback enum spellings receive the correct cost weight.
- Async dirty flushing is unchanged. A successful signed operation followed by a later store/projection failure can still leave a discoverable partial commitment. Adapter tests exercise this boundary. This checkpoint does **not** introduce the P20 pre-attempt journal or promise atomic commitment-plus-projection durability.
- There are no new operation-record writers or database migrations. Future versioned recovery writers must first ship the reader/rollback floor specified in P20. Do not discard receipts or replace keys during rollback/recovery.

## First-workflow acceptance specification (P01)

The published tutorial remains P25. Its executable acceptance scenario is now defined:

1. Use a tiny fixture repository, an isolated worker worktree, one independent verifier and a coordinator. Declare explicit acceptance criteria and bounded work. Record the supported host/version/model capabilities rather than requiring an unavailable agent profile.
2. Create two tasks: a small code correction with a failing test, then a downstream summary that depends on its accepted artifact. Inspect the initial unclaimed/waiting-dependency statuses.
3. Claim generation 1, report deliberately incomplete work, review with a concrete dissent, and request rework. Observe the rejected attempt and generation 2 lease; the downstream task stays blocked.
4. Report the correction with immutable commit/artifact identity and test evidence. The verifier checks that exact identity and approves. Settle acceptance, verify the offline proof/handoff, and observe the downstream pin and newly ready task.
5. Restart at a documented flushed checkpoint; confirm generation, artifact, reviews, board cursor and downstream pin persist. Complete the downstream task and finish the swarm.
6. Exercise recovery: inspect a task waiting for review; identify a path-blocked rework; reject an old-generation remote report; surface a malformed coordinator verdict; preserve a corrupt key for restoration. Do not represent these as automatic recovery from unknown external effects.

Expected results are statuses, generations, stable artifact hashes, test evidence and proof verification, not a particular LLM transcript. Derive published commands from actual MCP/CLI schemas and validate against an installed supported bundle before advertising this workflow. Existing lifecycle, rework, generation, restart and proof tests provide the hermetic contract; live host/package validation remains a later gate.

## Validation record

P10 validation completed: all packages passed race checks across the broad `-race -short` run and targeted reruns. The swarm package passed in 643.200s; MCP/server passed their full race lanes in 53.541s/28.993s; worktree passed in 17.573s. Three baseline fixture issues found in the first broad run were corrected and rerun successfully (execagents 86.975s, schema 17.528s, comlinkbridge 100.691s). `go vet ./...`, native builds and Linux/amd64 cross-builds passed.

Linux lease/overlay execution and live host/PostgreSQL validation require their native environments and are not inferred from compilation. The P18 record reports the subsequent combined verification independently.


### Measured task-operation baseline

Identical `BenchmarkTaskBoundary` code ran against untouched `2f8fe99` and this branch, sequentially, with `-benchtime=20x -count=3`. Each operation used a fresh one-task SQLite swarm with parked fake members; setup, prerequisites and shutdown were outside the timer. Host: Apple M4, darwin/arm64, Go 1.27.4, Nexum 3.1.0. No live host or network latency is included.

| Operation | Baseline median | P10 median | Latency change | Allocations before → after |
| --- | ---: | ---: | ---: | ---: |
| Claim | 4.260 ms | 4.073 ms | −4.4% | 2410 → 2449 |
| Report | 0.834 ms | 0.824 ms | −1.2% | 1057 → 1092 |
| Review | 0.599 ms | 0.621 ms | +3.7% | 962 → 1000 |
| Resolve | 1.022 ms | 0.986 ms | −3.5% | 1761 → 1789 |

All latency ranges overlap. Allocation increases are 1.6–4.0%; bytes per operation increase 0.9–3.5%. These measurements detect no sustained regression above the plan's 10% investigation threshold; they do not establish a speedup.

Existing one-second read/cache benchmarks also completed three runs on each version. `GetSwarmUnderWriteLoad` had 67→68 allocations/op; `ReadyTasksCached` retained 9. Concurrent writer progress and other regression work materially affected wall time and bytes, so those latency samples are not used as a speedup claim. Production wake latency, 50/250-member memory and native remote/host latency still require the later runtime/scale validation lanes.
