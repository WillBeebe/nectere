# Does an adaptive receipt check earn its cost?

**2 January 2027 · First production study**

The production daemon now asks up to two receipt questions after a decision is committed. They have no authority over dispatch. The first checks for the same intent, plan and workforce revision in the last 30 seconds. If there is no fresh exact answer, the second asks about the same intent in this swarm across revisions. A weaker match prompts a scope check. A fresh success terminates the branch. There is no provider call.

New daemons reject creation of nested swarms on local and remote paths. Worker membership cannot implicitly convert this request into an independent root. Root creation, task assignment, claims, existing returns, accounting, draining and historical proof verification remain available. Embedded managers retain a compatibility switch for migration and replay. The public manager method RetireChildCreation closes admission for that manager's lifetime. Monitor surviving grants across hosts before removing tree budget and recovery code.

## Recorded sample and controls

Use sequences 1–1044 for fitting (six swarms, 205 instrumented decisions, 194 actions) and 1045–1093 for evaluation (one distinct swarm, 49 decisions, 61 actions). These are additions to the [initial pilot](README.md). No claims of blind evaluation. The evaluation distribution was inspected during exploration. Frozen per-kind counts prioritize a question if more than half of at least ten training receipts were rejected. Sparse kinds are checked by default. Only earlier completed receipts enter the lookups. The action-kind control predicts concern from the training frequencies alone.

### Depth on real snapshots

The [first run](pre-depth.json) and [host build replay](post-depth.json) each used the real Nectere evaluators with maximum depths one and two. Each used a fresh frontier index per repetition, with no live probes or observation history. They reproduced the executable actions on all 49 snapshots. A second pass ran once, changing a disposition and zero executable actions. Nine original decisions recorded a second pass. Missing event history limits this comparison. Reported times are arithmetic means over ten repetitions after a warmup, alternating evaluator order. The first comparison produced 78.6 µs per snapshot in both arms. The later comparison produced 79.3 and 80.0 µs. These differences are too small for a speed claim.

### Breadth, curiosity and cost

[Recorded action comparison](comparison.json) uses the same 61 actions for every arm. These are receipt checks on final actions, separate from the evaluator depth comparison. One lookup is one map read and the maximum budget is two. A flag is a question an arm would ask. There were 49 ambiguous results and 12 applied actions.

| Arm | Reads | Ambiguous results flagged | Applied actions flagged |
|---|---:|---:|---:|
| Proposal only | 0 | 0 | 0 |
| Exact receipt only | 61 | 9 | 0 |
| Both questions always | 122 | 34 | 0 |
| Adaptive receipt graph | 113 | 34 | 0 |
| Adaptive with frozen curiosity | 89 | 34 | 0 |
| Action kind control | 0 | 49 | 0 |

The adaptive graph recovered 25 additional ambiguous outcomes for 52 extra lookups over exact-only. Curiosity saved 24 of 113 reads (21.2%) without losing a flag. Every ambiguous action was a model taper. Every expansion and verification start applied. The kind control separates this sample perfectly. This is a confound and a reason to keep learned gating experimental. Neither verified progress nor cost savings from taking different actions were observed.

### After deployment

The running sidecar linked Cogitamus v0.4.0. On the same source and model overlay, the replay reproduced all comparison counts. The actual runtime observer consumed 296,692 ns across 61 observations, about 4.9 µs per action, excluding result recording. A separate warm microbenchmark including result recording took 7.1–7.2 µs per action over three runs. The graph ran after commit. Neither benchmark shows an end-to-end improvement.

[Counterexample replay](post-replay.json) interleaves decisions and receipts by event time, with observations first on ties. It changes only the outcomes, retaining the original inputs. If every third ambiguous receipt instead succeeds, 12 of 27 flags fall on successful actions. If all ambiguous receipts succeed, there are zero flags. These are synthetic stress cases. A veto based on the flags would interfere with recovery. Keep the production observer advisory. Production behavior has no learned filter or automatic retry. No new live model jobs were launched for this study.

### Telemetry and limits

The receipt_advice section of ServiceStats records action and lookup counts, second lookups, reconciliation, pin and changed-scope questions, subsequent outcomes for flagged actions, cold resets and observation wall time. Counters are per process. Receipt history starts cold and is bounded at 4,096 entries. Pending joins are bounded at 2,048. Cache resets, restarts and missing receipts can lose joins. The current authority-bearing decision still has at most two passes. The [five-stage design](../../docs/decision-dag.md) describes future candidate generation and resolution. A priority for the next trial is collecting successful tapers and independently verified outcomes across multiple roots and comparing matched probe budgets.

### Reproduction

Run in Nectere with read-only access to a consistent local copy of the original database. No user data ships with this study. The default unit tests skip private replays without the environment variable. Optional output paths are DECISION_REPORT, DEPTH_REPORT and RECEIPT_REPORT. Wall-clock timings vary.

```sh
export DECISION_REPLAY_DB="$DB"
go test -mod=readonly -count=1 -v ./experiments/decisiondag -run '^Test(Compare|Depth)$'
go test -mod=readonly -count=1 -v ./internal/turnloop/runtime -run '^TestReplayReceiptAdvice$'
go test -mod=readonly ./internal/turnloop/runtime -run '^TestReceiptAdvice' -bench ReceiptAdvice -benchtime 200ms -count 3
```
