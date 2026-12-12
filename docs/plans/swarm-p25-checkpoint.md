# Swarm ownership and recovery through P25

Existing MCP, HTTP, CLI, DAG and federation callers continue to enter through `swarm.Manager`. To exercise the packaged worker and witness, follow the [first swarm walkthrough](../first-swarm.md). The [phase ledger](swarm-modularization.md) records the original acceptance criteria.

## Where to change behavior

| Change | Owner and invariant |
| --- | --- |
| Task, member, attention, swarm metadata or Accord transition | `internal/swarm/lifecycle` owns the records. The live swarm lock serializes its commands. A task operation carries its reservation, generation and observed version through unlocked work. Member publication checks the observed enrollment. Reads and durable snapshots are detached. |
| Review eligibility and commitment | `reviewpolicy` evaluates input values. `commitment` and its proof adapters handle the signed protocol. The facade coordinates the report, review and settlement stages with the aggregate and repository. |
| Durable records and store lifetime | `state/flatfile` and `state/sql` materialize projections. `state/backend` owns store residency, physical pools and outstanding leases. Eviction waits for active borrowers and operation reservations. |
| Runtime work and resources | `runtime`, `resources` and `workspace` own delivery, concurrency and workspace reservations. A task's generation and an enrollment's identity fence completions that arrive after replacement. |
| Progress and discovery | `views/progress` computes summaries synchronously from record values. The aggregate can answer these queries without copying every artifact, member and review. |
| Public orchestration | `engine.go` constructs the manager and wires dependencies. The command handlers for enrollment, claim, report, review, settlement, board and recovery live alongside their tests under `internal/swarm`. They coordinate effects across owners. |

## Reliability milestones

| Phase | Behavior |
| --- | --- |
| P19 | One aggregate owns the authoritative task, member and Accord records, attention, metadata and local operation reservations. A hydrated swarm materializes its durable DTO on demand. A historical swarm can release the records and restore them on the next read. |
| P20 | The reader guard precedes writer commits in branch history. On opted-in runs the daemon records operation identity before attempting a commitment. Restart checks signed evidence and restores the projection. Evidence that cannot establish the outcome leaves the operation held for reconciliation. |
| P21 | Child retry adopts the same signed delegation grant and repairs the parent link. Remote admission and effect replay use the original operation identity. An uncertain remote result retains its allocation while the destination outcome is checked. |
| P22 | Actuation verifies the winning binding against the supplied action, target, parameters and task specification. Replay checks the stored payload against the same authority. |
| P23 | Public enrollment launches the packaged witness process with scoped credentials. It hashes the reported artifact and signs a review for the assigned generation. |
| P24 | Host delivery records distinguish accepted, completed and uncertain outcomes. Restart can recover a pending executable witness turn from the confirmed report. Its identity includes the original report and witness. |
| P25 | The native package gate validates the host descriptors and exercises bad and corrected artifacts, independent review, pinned dependencies, restart, verification and finish. An additional test removes the witness executable after enrollment and restores it across a restart. |

## Rollout

The default writer retains the existing state format. Enabling the operation journal requires an operator-selected rollback binary and its SHA-256 digest. Revision `e2fcc41` is the guard-only development checkpoint used in validation. Keep the tested rollback executable with the backup. In a deployment, pin the allowed rollback floor before enabling writers. The procedure and read-only operation inspector are documented in the [recovery guide](../first-swarm.md#inspect-and-recover-journaled-operations).

The release target builds Darwin and Linux archives for amd64 and arm64 and writes their digests to `SHA256SUMS`. Native package tests run on Darwin/arm64. PostgreSQL and a live Antigravity model session require deployment-specific validation. The packaged workflow drives public interfaces with a real sidecar and native witness, using an isolated local workspace.

## Checks and measurements

- A Go declaration comparison against `2f8fe99` found all 222 pre-existing exported `Manager` methods with their original signatures. The implementation adds `EnableExecutableRuntime` and `RemoteCompletionReceipt`.
- Commit `ec0493f` makes the ownership transfer independently reviewable. The following commit, `c06c4fd`, reorganizes the coordinator. An AST comparison accounted for all 338 original declarations across the redistributed files, including their signatures, bodies and referenced import paths.
- With runtime `e8692ff` and fixture `1b8b6b6`, the depth-8 test ran 257 members and 252 tasks across 12 swarms. All six gates passed in 126 seconds. It verified all 252 handoffs offline, completed 56 worktree operations with zero conflicts, exercised 128 peers and finished with zero unsettled leaves. The fixture assigns each task to a named worker and enables automatic settlement. An earlier run exposed a competing claim from automatic dispatch, so this fixture now selects explicit assignment at every depth.
- The native package used a real sidecar and witness. One case exercised dissent, rework, acceptance, dependency unlock and restart. A second removed the executable after enrollment, confirmed a pending report, restored the executable, restarted twice and independently verified exactly one signed witness review.
- The preflight test used a pinned native reader built from `e2fcc41`. On journaled data that reader refused writable startup. The current read-only inspector returned identical operation records before and after the rollback attempt.
- On the 1,000-member / 1,000-task dirty-projection fixture, copying the whole snapshot took about 2.4 MB and 6,017 allocations per operation. The selected SQL projection took about 21 KB and 15 allocations. Flat-file persistence still writes complete snapshots.

### Task-boundary allocation cost

`BenchmarkTaskBoundary` used the same fixture on the original `2f8fe99` source and on `0310994`. Resolve was measured again at `115a10b` after an optimization to skip deferred evidence work when no Accord is open. Values are medians of three 20-iteration runs. The runtime validates each transition before mutating the private record and detaches the result once for the caller.

| Operation | Bytes per operation, original → final | Allocations per operation, original → final |
| --- | ---: | ---: |
| Claim | 329,780 → 359,396 (+9.0%) | 2,433 → 2,567 (+5.5%) |
| Report | 264,496 → 286,660 (+8.4%) | 1,085 → 1,176 (+8.4%) |
| Review | 228,075 → 266,283 (+16.8%) | 952 → 1,119 (+17.5%) |
| Resolve | 495,814 → 535,000 (+7.9%) | 1,888 → 2,101 (+11.3%) |

Review and resolve still exceed the 10% investigation threshold for allocation count. Profiling identified action and readiness queries that request detached task records even when they need only a predicate. The deferred evidence optimization removed one such copy on settlement. The overall Resolve allocation count moved from 2,106 to 2,101, within the variation across runs. Caller isolation remains intact. Concurrent runs made the wall-clock figures unsuitable for a latency claim.

### Release checks

On Darwin/arm64, `go vet ./...` and `go test -race -short -timeout 45m ./...` passed on `e8692ff`. The race run reported 1,688 passing tests and subtests across 40 tested packages. Of seven skipped cases, the depth-8 soak and the native multicall symlink case passed separately. Five Linux-only `/proc` and FUSE overlay cases require a Linux host.

`make dist-all` built all four release archives from a clean checkout of `e8692ff`. The archive checks verified each of the 52 binaries for OS, architecture, executable mode, Go command path and exact source revision, and verified the 61 expected assets per archive. All four SHA-256 entries matched.

The native Darwin/arm64 archive from `e8692ff` passed `agy plugin validate --strict` after extraction. The validator recognized 31 public host agents, two skills, a rule, a hook, an MCP server and a sidecar. The seven executable descriptors reside under the sidecar. The two workflow tests passed on the extracted package in 20.106 seconds with the default environment and 28.914 seconds with the journal enabled and the separately pinned guard.

The MCP bridge now shares one runtime discovery across concurrent callers and invalidates only the failed endpoint. The dispatch and rediscovery regressions passed 25 race-enabled repetitions. The UI runtime checks passed with Node v26.10.0. The non-short threshold tests exercised live 3072-bit key generation, all three two-of-three authority subsets, and manager-level external and local-split custody under the race detector.

The watchdog now captures a worker’s enrollment and model before querying the host catalog. A quota-driven model switch and a capability escalation both verify that observation and the original task generation before changing the worker. The depleted- and healthy-quota recovery cases and stale-observation checks passed 20 race-enabled repetitions. The steering integrity test corrupts the aggregate’s stored directive under the swarm lock and verifies that composition rejects it.

Delayed wake acknowledgments now leave completed and cancelled swarms untouched. Historical SQL reads, successful writes and rolled-back writes release their projection leases through the same backend owner. The final borrower closes an idle terminal pool. A child sharing its parent’s database keeps the parent’s pool available while the parent holds a lease. The original per-tree finish test and focused pool-lifetime regressions passed 20 race-enabled repetitions.

The longer scale tests ran separately on `f849dca`. The 50-member case completed 100 tasks, exercised public and sealed 50-voter Accords across restart and verified the proofs offline (699 seconds without race instrumentation). The parallel-integrator case completed 100 tasks and 200 reviews under the race detector (105 seconds). An earlier combined race run reached its 20-minute timeout during sealed-ballot processing.

To reproduce the repository and package gates, run the following from a native checkout with Go, Node, Python 3 and the Antigravity CLI on the path.

```sh
go vet ./...
go test -race -short -timeout 45m ./...
go test ./internal/swarm -run '^TestWave2SoakGate_250Members_Depth8_All6SLOs$' -count=1 -timeout 45m
make smoke-package TARGET_OS="$(go env GOOS)" TARGET_ARCH="$(go env GOARCH)"
make dist-all
```
