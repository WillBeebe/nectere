# Swarm refactor checkpoint: P11–P18

Baseline: `2f8fe99`, branch `codex/swarm-p10`. This extends the [P00–P10 checkpoint](swarm-p10-checkpoint.md) under the user's authorization to continue through P18. Implementation and validation are complete within the scope recorded below. Stopped before P19; changes remain uncommitted.

## Ownership delivered

`swarm.Manager` remains the public entry point. MCP, HTTP, DAG and federation callers retain their interfaces. The new components own the mutable infrastructure described below; they do not retain a `Manager`, `liveSwarm`, or a callback bundle providing the whole aggregate.

| Phase | Owner and responsibility | Facade boundary retained until P19 |
| --- | --- | --- |
| P11 | `runtime/host.Adapter` routes host start, fork/continue and cancel operations. Runtime remote execution contracts preserve Comlink registration/dispatch provenance. | Membership authorization and host-operation sequencing. |
| P12 | `runtime.WakeRouter` owns pending queues, retry timers, rate/busy state and delivery lifetime. `runtime.Watchdog` owns polling, cooldowns and supervision state. Observation/command ports carry detached values. | Apply observations only to the current conversation/task attempt; prepare prompts from aggregate facts. |
| P13 | `resources` owns root references/budgets, host capacity, model-family/bucket admission and exact task-generation reservations. `placement` evaluates detached policy/capacity inputs. | Acquire resources in the established order, install successful claims and release the captured reservation. |
| P14 | `workspace.Coordinator` owns bus rooms, cache, session/lease state and the path index; routes Git operations through the existing sole worktree manager. | Read detached membership, apply scoped activity and deliver board messages through narrow adapters. |
| P15 | `lineage` validates parent/child attachment, generation/grant bindings, completion/prune decisions, subleases, rollup codecs and offline proof checks. Root accounting stays in `resources`. | Sequence child creation, artifact/Git I/O, parent reservations and explicit locked install commands. |
| P16 | `comlinkbridge.PeerSessions` owns authenticated peer/circuit/transfer/delivery lifetime. `RemoteOperations` owns dispatch/child/nonce state. `federationPersistence` owns revision and point/full-write ordering. | `FederationBridge` forwards public calls and adapts delivery/command ports. |
| P17 | `commitment/identity`, `commitment/proof` and `commitment/v3` own vault custody, artifacts/streaming, proof caches, protocol/causal/authority sessions, Accord threshold custody and gate operation locks. `lifecycle` owns deterministic Accord projection/readiness rules. | Execute gate commands against existing authority stores, then install verified/version-bound projections. |
| P18 | `collaboration` owns blackboard storage, discussion TTL/wake state, bounded steering composition cache and explicit steering/subscription/cursor commands. `views` builds board, progress, recovery and summary projections. | Authorize commands and lend the locked aggregate record to mutation helpers; query results are detached. |

The lower-package dependency test covers these boundaries and rejects imports back into `swarm`, retained aggregate pointers and infrastructure dependencies in pure packages. Actual state ownership and ports were also reviewed; moving methods alone would not satisfy the checkpoint.

## Remaining aggregate ownership

`liveSwarm.state`, its mutex, task reservations and membership records remain the **single authoritative swarm aggregate**. P18 makes its remaining writers explicit and closes competing-operation/late-observation gaps. It does not pretend this aggregate has already moved. [The writer audit](swarm-p18-writer-audit.md) identifies the concrete commands, locks, reservation/version fences and external effects for each writer category.

P19 moves those records and command boundaries together into the lifecycle aggregate, removes the temporary facade reach-through and residency/cache scheduling bridge, and makes `Manager` a thin coordinator. This is still substantial work: `engine.go` remains large because public orchestration and aggregate ownership have not yet transferred.

## Intentional correctness changes

- Surgery and delegated-child mutation reject reserved task operations before changing a competing ledger or projection. Accord refusal reserves its complete affected task set before changing any task; contention remains retryable.
- Parent pruning reserves the matching parent attempt before subtree teardown. Child grants and rollup attachments bind task ID/generation; stale children cannot clear a successor delegation.
- Wake, watchdog, authority-log, workspace and budget observations validate the identity/version or monotonic sequence they observed. Queue coalescing cannot replace a newer conversation's wake with an old delivery retry.
- A worktree merge checks member identity and the captured worktree value before metadata installation. If Git completed but that check fails, it reports the conflict and leaves successor metadata untouched.
- Member teardown reserves the name/path through external cleanup and checks the exact observed member before installation. Spawn and inherited-pool publishers respect that reservation. Executable enrollment mints only at the final validated member commit; replacement enrollment and credential rotation advance beyond the persisted generation, including after issuer restart. Concurrent losing spawns cannot change the winner's credentials.
- Steering receipts bind the prepared directive and current epoch. Stored directives and response values detach mutable signature/selector slices. Delegation grant copies detach authority public-key bytes.
- Blackboard annealing hints reject entries predating member enrollment. The existing author/time wire record remains a policy hint; it does not acquire invented authenticated conversation provenance.

The writer audit records focused deterministic tests, including paused real SQLite operations, delayed callbacks, reversed receipts, stale member replacement and off-lock Git effects. Existing serialized formats, canonical hashes, public aliases and transcript verification are preserved. Native Accord outcome hashes and synthetic V3 outcome hashes deliberately retain their respective existing semantics.

## Validation

Focused race checks have passed for runtime/host, resources/placement, workspace/path/restoration, child/prune/merge proofs, federation, Accord/gate commands, V3 owners, authority/credential projections, collaboration and board views. The architecture check and the new steering receipt/board pagination tests pass.

The non-short live 3072-bit threshold-custody and six-voter sealed-cache race lane passed in 60.714s. Final teardown/enrollment and execauth race checks passed in 4.541s/1.415s; MCP/HTTP credential flows then passed in 3.189s/2.472s. `go vet ./...` passed after the final production edits.

Native and Linux/amd64 builds passed after the final production edits. The first repository-wide `-race -short -timeout 45m ./...` sweep passed every package except `swarm`. Its three failing tests were two watchdog fixtures permitting automatic dispatch to race their explicit claim, and the first version of the executable-respawn regression compiled before its fix. The watchdog fixtures now explicitly disable auto-dispatch while retaining live watchdog recovery and auto-settlement; ten race-enabled repetitions pass.

The subsequent full swarm race-short run completed in 443.437s with one failure: the tournament-pruning fixture reached the independent child-spawn rate limit. Extraction had removed its direct private-bucket override; the fixture now advances the synchronized fake clock between the tournament and runaway phases. It preserves same-timestamp runaway events and the actual 20-token burst / 10-per-second refill contract. Ten race-enabled repetitions of the tournament and sibling breaker/burst/refill tests pass (10.633s). No production change was needed for either fixture repair.

Thus validation covers every package through the broad sweep, the complete swarm rerun, and successful focused reruns of the corrected fixtures. Neither broad invocation was wholly green; no third full sweep was performed after the final test-only clock adjustment. Logs: `/tmp/nectere-p18-full-race.log`, `/tmp/nectere-p18-swarm-final-race.log`, `/tmp/nectere-p18-nc4-breaker-race.log`, and the focused guard/runtime/workspace/lineage/credential logs referenced in the writer audit. Formatting, documentation links and `git diff --check` are clean.

Tests with fake hosts and cross-built binaries do not establish live host compatibility, native Linux lease/overlay execution, or a real PostgreSQL deployment.

### Task-operation measurements

The identical `BenchmarkTaskBoundary` ran sequentially against untouched `2f8fe99` and P18 on the same Apple M4 / Go 1.27.4 host. Baseline source and benchmark bytes were checked before the comparison. Each operation uses a fresh one-task SQLite swarm; setup, prerequisites and shutdown are outside the timer. No other repository test process ran during these measurements.

An initial 20-iteration sample crossed the plan's 10% investigation threshold. A larger 100-iteration, three-run comparison reversed execution order; claim/report/review were within 7%, but resolution was 28.9% higher. Review of its changed command path found the explicit receipt/copy/reservation boundaries without an additional commitment write. An isolated resolution comparison (100 iterations, five runs per version) did not reproduce the large increase: medians differed by 4.5%, with overlapping ranges of 1.074–1.170 ms and 1.135–1.288 ms. Both observations are retained here rather than claiming the initial signal never occurred.

| Operation | Baseline median | P18 median | Change | Allocations before → after | Samples per version |
| --- | ---: | ---: | ---: | ---: | --- |
| Claim | 5.094 ms | 5.450 ms | +7.0% | 2408 → 2454 | 100 × 3 |
| Report | 0.890 ms | 0.945 ms | +6.1% | 1052 → 1094 | 100 × 3 |
| Review | 0.589 ms | 0.610 ms | +3.7% | 977 → 1020 | 100 × 3 |
| Resolve, isolated follow-up | 1.136 ms | 1.187 ms | +4.5% | 1747 → 1785 | 100 × 5 |

These bounded local measurements show modest allocation growth and variable storage-sensitive latency. They do not establish a speedup or production-scale capacity; keep resolution latency under observation during P19. Raw logs for this session are `/tmp/nectere-p18-task-bench-{before,after}.log`, the corresponding `-confirm.log` files, and `/tmp/nectere-p18-resolve-{before,after}.log`.

## Boundaries deliberately unchanged

- Asynchronous dirty flushing and authority-store → projection ordering remain as before. P20 supplies the pre-attempt journal, stronger durable acknowledgement and crash reconciliation; P18 does not claim cross-store atomicity.
- P21 owns durable remote admission/replay/reconciliation improvements. P16 preserves the current persistence ordering and unknown-send semantics.
- P22 binds actual actuation parameters to verified Accord decisions; P23 completes executable process launch/turn/wake/reap. Neither feature is silently enabled by extraction.
- Runtime and workspace close behavior is tested, but lifetime integration for the existing worktree registry still needs the later operation-drain boundary. An external Git effect cannot be undone by declining a stale local projection.
- The verified introductory tutorial/package profile remains P25. The P10 document preserves its acceptance specification rather than publishing untested commands.

Review P18 ownership and the writer audit before starting P19. Preserve the generation/identity fences, exact reservation ownership, wire formats and single-owner rule during that transfer.
