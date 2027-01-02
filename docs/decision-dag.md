# Adaptive deliberation for Nectere

For the deployed subset and limitations, see the [first production study](../experiments/decisiondag/research.md).
**Decision proposal · 2 January 2027 · shadow first**

Give the turn loop a small graph of questions. Give the task planner ownership of task composition. Keep one authority check, one committed batch per snapshot and zero additional provider calls. The [receipt pilot](../experiments/decisiondag/README.md) exercises one routing edge. The graph, retirement sequence and rollout thresholds below are proposed. No daemon configuration changes are required to read or reproduce the study.

## Example

A worker finishes. The baseline proposes expanding the team and changing a model. A prior model change returned an ambiguous result. The receipt branch asks the runtime for the previous operation's disposition. The capacity branch independently checks whether expansion is still useful. If the first operation is unresolved, preserve that uncertainty and continue with expansion only if the actions are independent and the existing validator permits it. If they share a prerequisite, abstain on the affected group. Nobody creates a child swarm or sends a speculative model request.

The useful unit of extra reasoning is a **question whose answer could change a specific decision**. Always retain the proposed action set as a comparator. A repeated question with identical inputs has zero budget.

## Graph and execution

~~~text
1  Propose ─── healthy, no material doubt ────────────────────┐
      │                                                      │
2  Challenge one or more applicable assumptions               │
      ├── eligibility ───┐                                   │
      ├── receipts ──────┤ shared read-only evidence          │
      ├── blockers ──────┤ keyed by snapshot and scope        │
      └── contention ────┘                                   │
               │ no actionable difference ───────────────────┤
3  Construct alternatives from validated facts                │
               │                                             │
4  Compare each candidate with the baseline                   │
               │                                             │
5  Resolve conflicts or abstain                              │
               └─────────────────────────────────────────────┤
                                      validate and commit once
~~~

These are five logical stages. A node is one attempted unit of work. Two sibling checks increase work by two and depth by one. Measure maximum path depth, total attempts, number of probes and candidate count separately. A decision can stop after stage one. The final validator runs on every path outside the search budget.

The [current evaluator](../internal/turnloop/collective/deliberation.go) caps live search at two and has a dedicated second-pass return. Offline mode caps attempts at ten, with optional candidate providers and a score delta. Increasing a constant cannot create further live alternatives. Reuse the current first pass, eligibility and blocker checks and validation. Keep offline provider callbacks and their scores outside the live graph.

### Routing table

| Observable condition | Question and data source | Allowed next step |
|---|---|---|
| Fallback, disabled, empty release or no relevant risk | None | Preserve existing fast path |
| Zero claims on same plan and task generations, conflict or specialized assignment | Can a currently eligible worker or reviewer claim it? Use the scoped eligibility prober | Narrow the wake set or defer with the typed reason |
| Recent rejection or unresolved outbox intent | Did the earlier operation apply? Read an indexed local receipt and independent state confirmation | If unresolved, route to existing reconciliation. If confirmed, avoid a duplicate. An old rejection alone never vetoes a new attempt |
| No eligible target or pin protection | Is a current target available under the model guide and witness constraints? | Preserve a protected assignment. Consider only an independently eligible alternative |
| Coverage gap or masked blocker | Which fact is missing for this action and role? Check driver coverage and overlay | Record the fact. Leave progress unknown. Let unrelated actions pass existing checks |
| Pool contention and a safe yield boundary | Does releasing a slot assist a waiting team without losing a live lease? | Compare keep with safe yield. Forbid simultaneous expansion and yield |
| Repeated dependency stall | Is there independent ready work on this plan? | Suggest reorder or split to the existing planner. Require its normal acceptance and a fresh snapshot |
| Two viable candidates conflict | Which survives the independent constraints? | Keep a valid baseline on ties. If no safe candidate survives, abstain |

Route from the immutable proposal, so the absence of a blocker challenge never prevents a receipt check. Cheap predicates use the existing frontier and an in-memory receipt index. Never scan SQLite on the decision path. Prioritize unresolved delivery, authority conflicts, known zero claims, then potential throughput. Break ties by fixed rule ID and canonical subject order. Run serially first. Share a probe result only within its exact scope. Freeze all branch inputs before joining. An absent or failed sibling contributes unknown. No node may call the graph, dispatch work or wait for an agent.

### Budgets and selection

* Start with five stages, ten attempted nodes total including proposal, at most three challenge nodes, two alternatives, two comparisons and one resolution. Allow two local probes, each with a 750 µs ceiling, within the existing 3 ms post-proposal deadline. Reserve 250 µs for resolution. These are experimental settings. Use a monotonic clock and charge before invoking a node, including errors, invalid candidates and timeouts. Reject graph configurations with cycles, unbounded fanout or backward edges at load time.
* Store a visited set of question, subject, revision vector and evidence digest. Separate the action digest (canonical executable fields, dependencies, authority and preconditions) from the evidence digest. Renaming an action or annotating evidence never counts as a new plan. Stop a repeated branch locally. Keep independent siblings eligible. Stop globally on cancellation, expired budget or no remaining material question.
* Build each alternative from a copy of the baseline. Permit subtraction of a dependent closure, narrowing a target set or an existing policy-approved substitution. Recompute dispositions, dependencies and no-change reasons. Reject invalid candidates, broadened authority, unknown facts becoming known without evidence, broken leases, quota or pin violations and loss of independent verification. Never auto-merge incompatible edits.
* Compare on the same snapshot in order of hard validity, confirmed duplicate avoidance, independently eligible claims, preservation of useful work, then lower resource cost. An unknown cannot win a comparison. Keep the baseline on equal evidence. Combine disjoint edits only after validating the combined batch as a candidate within budget. If a new fact invalidates the baseline, discard it. With no safe choice, produce a validated abstention. On cancellation or revision drift discard the evaluation and use existing rebase logic. Never commit a stale choice.
* On crash resume the committed outbox only. Never replay a search to recreate an already committed decision. Preserve the existing actuation re-entry guard.

### Implementation boundaries

1. In turnloop/contract add versioned Fari routing, candidate admission and stopping tables. Inputs are bounded facts, outputs are typed questions and reasons. Generate Go bindings and parity tests. Validate graph edges and caps before activation.
2. In turnloop/collective add a pure scheduler over ranked nodes. Feed it a frozen snapshot and typed evidence. Each Cogito returns a bounded observation with scope, source revision, confidence or unknown and reason. Cogitamus advice can prioritize a question. It cannot authorize work. Preserve the legacy evaluator behind a mode switch.
3. In swarm and turnloop/runtime build a revision-scoped index from committed outcomes. Key by root, swarm, plan, workforce, task generation, resolved target, capability, quota, pin revisions and normalized intent. Expire after 30 seconds initially. Reset on success or relevant revision change. Rebuild from durable receipts after restart or start cold. Distinguish a missing worker, hard pin, guide denial, switch error and uncertain external delivery at their source. Group intents without a stable member identity can suggest a probe only.
4. In turnloop/evidence persist an optional versioned side trace keyed by decision ID. Keep legacy depth and digest semantics readable. Keep shadow writes outside authoritative hashes, leases and outbox. In replay run paired policies on the same ordered inputs with a virtual clock. Inject faults at every join and at commit.

## Telemetry contract

Every record carries schema version, pseudonymous root and decision keys, event sequence, cohort, mode, experiment ID, policy and graph digests, build, boot epoch and monotonic offsets. Freeze assignment per root before observing outcomes. Use a separate namespace for hypothetical actions. No prompt text, file paths, worker names, model responses, secrets or free-form error strings. Keep identifiers and digest values out of metric labels.

| Event | Required additional fields |
|---|---|
| decision_started | snapshot and revision digests, trigger phase, source coverage, baseline action and evidence digests, node, probe and time budgets |
| route_considered | node and parent IDs, stage, rule ID, typed predicate values including unknown, eligible, selected, skip reason, priority, budget remaining |
| probe_finished | scope digest, evidence kind, freshness, source revision, cache hit, duration, timeout, error category, result and confidence bucket |
| candidate_checked | candidate and parent digests, originating nodes, action additions and removals by kind, evidence-only change, constraint bitset, rejection and comparison reasons |
| decision_finished | selected digest, baseline retained, stop reason, max path, attempts, skipped and duplicate nodes, probe count, alternatives, CPU and wall time, fallback, trace completeness |
| committed or discarded | decision and batch link, rebase count, stale reason, commit latency and action count |
| action_result | decision and action key, normalized intent, resolved scope, dispatch attempt, applied, rejected, stale or unresolved, typed cause, receipt time, claim count and reconciliation outcome |
| outcome_observed | task generation, verifier receipt, verified progress, terminal state, rework, resource use, time to first claim and completion, window, censoring and missingness |

Emit one record per edge consideration, including skipped edges. Preserve every summary and aggregate counters. Keep full local traces for shadow trials, then sample 5% of routine roots and all errors with sampling probability recorded. Bound each decision trace to 32 KiB, use a nonblocking writer, and count truncation and drops. Proposed retention is 14 days local for traces and 90 days for aggregates. Unavailable telemetry cannot stall dispatch. Disable promotion when joins are incomplete.

### Dashboard and iteration

* **Work and cost** · Depth histogram, node attempts by stage, p50/p95/p99 latency, CPU, probe cache hits, budget stops, dropped traces and additional provider calls. Separate decisions, actions and roots in every denominator.
* **Branch value** · Eligible → checked → new evidence → changed executable action → applied → verified progress. Show evidence-only changes separately. Report flags per lookup and extra actionable findings per millisecond. Break down by action kind, runtime, policy, contention and root size.
* **Regressions** · Successful actions a branch would delay, duplicate dispatches, unresolved results at 30 seconds, stale decisions, starvation, rework, pin violations, unauthorized action attempts and independent verifier failures. Track each blocker by source stage before changing policy.
* **Outcome** · Primary measure is the per-root fraction of eligible task generations reaching independently verified progress within 10 minutes of first eligibility. Count a generation once. Separately report completion by 24 hours, time to first claim and cost per verified generation. Mark incomplete windows censored. Report missingness by arm. An outbox application is never a verified completion.
* **Attribution** · Link actual outcomes only through committed action and task generation IDs. Match shadow predictions to observed baseline intents for descriptive checks only. Avoid crediting several decisions for one completion. Keep forecasts and unobserved alternatives out of Memoria training.

## Rollout and retirement

1. Establish the current baseline and fix reason attribution first. Run the receipt branch in shadow on all eligible actions. Deliberately include successful tapers, delayed success, changed pins, ambiguous group targets, missing hooks, stale snapshots and duplicate delivery. Negative controls include a future receipt, another root and the same action succeeding after rejection.
2. Compare current policy, gated receipt lookup, independent lookup and a simple action-kind control. Then compare fixed five stages with the bounded DAG at equal probe and time budgets. Remove one branch at a time. Pre-register windows and the smallest useful gain. For shared pools randomize by isolated pool or blocked time window to avoid interference. Otherwise randomize by root. Use root-clustered intervals and estimate sample size from fresh baseline variance. Reserve untouched roots for evaluation.
3. Require replay determinism, zero duplicate dispatches, zero authority or unknown-state violations, zero extra provider calls, at least 99% outcome joins and post-proposal p99 within 3 ms before a 5% canary. Require a positive lower 95% confidence bound for the primary gain and no more than 5% p95 completion regression before expansion. If underpowered stay in shadow. Roll back immediately on any safety breach. Revert new decisions to legacy mode and drain committed actions unchanged.
4. Independently inventory local, remote, CLI and MCP child creation attempts, implicit worker nesting, active descendants and historical reads for one release. Disable automatic nesting first. Return a typed delegation request to the higher-level planner. Never silently create an unrestricted root. Keep explicit child creation behind an opt-in during migration. Require the parent planner to preserve path scope, verifier independence, budgets and leases for flat subtasks.
5. After migration and zero active children, stop new recursive creation and drain outstanding grants, merges and returns. Remove child-only scheduling, tree quotas, TTL and recovery paths only after dependency tests. Retain historical lineage decoding, proof verification, replay fixtures, ordinary task delegation, shared safety checks and actuation guards. Use a separate switch and release from the DAG experiment so effects remain attributable.
