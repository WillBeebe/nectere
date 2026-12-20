# From goal text to a signed task graph

A new local root created by `nex_swarm_init` gets a signed read-only graph from the in-process planner by default. The first call needs no model server, network requests or worker enrollment.

```json
{
  "goal_purpose": "Use ten workers for research on energy storage for island grids",
  "constraints": "Use public studies and separate measured outcomes from projections"
}
```

The number specifies research branches. The coordinator gets ten independent briefs and a final synthesis. A team request without a research topic asks for clarification first. The graph alone never starts ten workers or selects a provider.

Set `"planner": "manual"` when supplying your own task batch. Remote calls, nested swarms, raw manager requests and retries of active manual swarms keep their existing behavior. An explicit `"planner": "cogitamus"` is still supported. Use that explicit selection to request optional background reviews.

```json
{
  "title": "Field recorder",
  "goal_purpose": "Design an offline field recorder for bird calls. Compare local storage options, then draft a field test.",
  "constraints": "Account for sudden battery loss and interrupted writes on a removable card. Support recovery without a network.",
  "planner": "cogitamus",
  "refine_plan": true,
  "refinement_passes": 3,
  "guided_review": true
}
```

Omit `refine_plan` to use the embedded decoder alone. The initialization response includes the signed tasks and the Nexum plan head. Check `nex_swarm_status` for the current head and ready tasks. Enroll a worker and independent verifier with `nex_worker_spawn` before claiming work. Use the normal claim, report, review and settlement flow. [First swarm](first-swarm.md) covers these steps.

## What runs immediately

The English intent and dependency heads identify explicit instructions. A separate neural decoder learns to predict action and edge symbols from the goal, constraints, role, previous action and position. The [training script](../experiments/latent-coordination/cogito/lessons/train_graph.py) uses authored examples and a separate set of synthetic teacher demonstrations. The checked-in weights run in Go. A [Fari decision](../internal/cogitamus/graphpolicy/edges.fari) constrains which predecessor set a symbol can use and joins the remaining outputs at the end.

Briefs use a fixed action vocabulary with quoted subjects. This keeps the first graph cheap and auditable, but the model can miss specialized evidence, unusual language or implicit dependencies. Check the [comparison lab](../experiments/latent-coordination/cogito/lessons/planquality/README.md) for measurements and failure cases. The decoder weights stay fixed. A local lesson store can adjust the draft using verified coordinator corrections. No live teacher call or past goal text is required.

The [free-form transfer experiment](../experiments/latent-coordination/cogito/lessons/freeform/README.md) tested a separate model fitted to 64 demonstrations and 44 corrected drafts. It recovered 9 of 95 direct links on 32 longer, unfamiliar requests. It remains a lab candidate.

A nonempty UTF-8 goal up to 4,096 bytes becomes 2–12 tasks. Long subjects and explicit constraints are shortened for display. Acceptance criteria carry up to 90 bytes of the limits. The complete goal and constraints remain committed to the goal specification. Confirm that short excerpts preserve important qualifications before execution.

The coordinator uses the existing task declaration path, checks dependencies, signs a Nexum revision and reads the runnable frontier from the coordination store. A successful return requires at least one ready task. No worker or tool is started by the decoder. Generated tasks have a standard cost floor with no write paths or heavy-compute request. The local cost model can raise the tier when policy permits. Implementation work requiring file changes can be declared separately using the coordinator's normal path and witness policy. No new signing identity belongs to a model.

In the example, the first two tasks are independently claimable. A live refinement added a failure case while the design lease remained active.

```mermaid
flowchart LR
  D["Design the recorder"] --> T["Draft the field test"]
  C["Compare storage options"] --> T
  D --> R["Check power loss during card writes"]
```

## Learning from the coordinator

When a local coordinator completes a swarm, the manager verifies the signed initial graph, plan history and task results. It compares the original assignment hashes and direct links with accepted tasks. Issuing the initial draft, editing a task or cancelling a run cannot by itself teach a lesson. This runs at completion, outside the first-graph path.

For example, two reviews of different queues may each add an incident investigation before validation. A later queue review can inherit the extra investigation and links. The planner writes the assignment against the current goal. It cannot import another project's worker, model, task name, authority, paths, commands or text.

- A reusable edit requires matching corrections on at least two distinct normalized goals in the same workspace set with identical explicit constraints. When no workspace is supplied, reuse stays within the coordinator conversation. Supply `workspace_uris` on clients that lack a workspace hook to share lessons between conversations.
- Structural transfer requires the same ordered intent cues, subject slots, decoder actions and original dependencies. It is restricted to short, single-objective requests of two to eight words. Explicit counts, ordering, negations and missing topics are guarded. Unknown subjects can still collide. Review the proposed graph.
- The edit can add known read-only evidence tasks or change links while preserving every original assignment. Separate branches may require a final synthesis. Unsupported edits, oversized results, insufficient agreement, conflicting lessons or a coordinator reversal keep the original draft. Accepting a proposal unchanged cannot reinforce it.
- Forced, cancelled, nested, remote, steered, benchmark and automatically refined work is excluded. A failed proof or unreadable store cannot supply a lesson. Comparisons can count changes and removals that are ineligible for transfer.

`NECTERE_COGITAMUS_LEARNING` defaults to `1`. Use `shadow` to collect examples and count proposals without applying them, or `0` to stop collection and reuse. Unrecognized values disable learning. The local file `planner-lessons/v1.json` under the manager data directory holds up to 256 examples. Each contains digests, closed action labels, source positions and dependency masks. Digests can be linkable, so treat this file as private. Examples expire from use after 90 days and are compacted on subsequent writes. To start fresh, stop managers using that directory and move the file aside. This leaves the original signed swarm histories intact.

With telemetry enabled, `/api/telemetry` exposes `graph_launch_to_ack.planner_learning`. Compare `signed_drafts`, `offered`, `used` and `abstained` with `verified_comparisons`, `stored`, `unchanged`, task and edge counts and added roles. These counters reset on restart. A stored edit is an observation of coordinator behavior. It does not establish that the edit improved the result. See the [correction lab](../experiments/latent-coordination/cogito/lessons/corrections/README.md) for an offline replay, including a fresh panel on which structural transfer made no additions.

## Independent routing controls

The graph model proposes work. The cost classifier estimates a tier for each eligible assignment. The taper listener selects effort during execution.

| Decision | Default | Overrides and limits |
| --- | --- | --- |
| First graph | Local Cogitamus on new local roots | `planner: "manual"` leaves task creation to the coordinator. |
| Task tier | In-process Cogitamus/Fari | `NECTERE_COGITAMUS_COST_ROUTER=1`, `shadow` or `0`. Explicit tiers, policy gates, confidence and caps remain binding. |
| Start and mid-task taper | In-process Cogitamus/Fari | `NECTERE_COGITAMUS_TAPER=1`, `shadow` or `0`. The taper setting takes precedence over the inherited controller backend. Start routing remains separately opt-in. |

Each local backend can run without Jev. A configured observation sink can still record the prediction and its eventual outcome. Local failures leave the current choice intact. `shadow` records advice without applying it. For either backend, `0`, `off` or `false` selects the earlier decision path where configured. Unknown cost flags run locally in shadow mode. An unknown taper flag inherits the controller choice. Other hooks and experiment ramp decisions have their own settings.

An active start router takes precedence over synchronous cost routing. With start routing off, eligible automatic task tiers may move up from their heuristic floor. A user-supplied tier stays fixed. A resident cost prediction below 0.6 confidence cannot raise a tier. The cost classifier fits 64 authored lessons on first use. On its authored holdout it classified 17 correctly, missed 3 and abstained on 4. The separate taper listener respects model pins, cooldowns, budgets and safe switching boundaries. See [controller policy](experiments.md) for details.

## Background reviews

Configure the daemon's `NECTERE_COGITAMUS_REFINER_MODEL` with an installed Ollama model that supports structured output. `NECTERE_COGITAMUS_REFINER_PORT` defaults to 11434. The adapter connects only to `127.0.0.1` at that port, with no HTTP redirects or proxy. The operator controls which service receives the goal, constraints, plan head and task descriptions. Use a trusted local model. Enable this separately for each new root with `refine_plan: true`.

With `refine_plan` enabled, `refinement_passes` defaults to 3 and accepts integers from 1 through 5. Both initial refined planning (`PlanWithComputeBudget`) and background refinement are **greedy with compute**, targeting **half (`50%`) of available compute slots** (local free + online mesh free, configurable via `NECTERE_DAG_PLAN_COMPUTE_FRACTION`, default `0.5`). The manager asks a different question on each pass and sends the latest signed graph together with `available_compute`, `target_parallelism`, `current_max_width`, and `parallel_deficit`. Each pass may add **up to 64** distinct read-only tasks (including independent root-level parallel tracks with `depends_on: []` when no upstream output is needed) to heavily decompose work and fill the greedy parallelism target. An empty or filtered answer leaves the head unchanged and the next question runs. The complete review has a three-minute timeout and each individual request has a 90-second timeout (2,048-token generation limit for single-task passes, scaling to 8,192 tokens for multi-task greedy passes).

| Pass | What to look for |
| --- | --- |
| 1 | A constraint with an untested failure mode |
| 2 | A negative control that would catch a false success |
| 3 | A capacity, throughput or latency calculation |
| 4 | A tradeoff that could reverse a choice |
| 5 | An environmental edge case |

The structured output grammar gives later questions different sentence openings. These are prompts for evidence. A convincing sentence can still be wrong. The coordinator never accepts model permissions, file paths or edits to existing tasks. It checks the returned head, names, field lengths and dependencies, and filters repeated purposes, near-copies, repeated review names and new numeric literals absent from the goal and constraints. These are conservative lexical checks. They may reject useful work or miss equivalent claims expressed differently.

The manager checks the active coordinator, plan head, steering epoch, task identities and input graph under the same lock it uses to append the signed revision. Normal claims can proceed. A pause, changed graph, superseded input or incompatible terminal status prevents the append. Later changes still use the normal coordinator tools. The board records `plan_refinement` with the base and resulting heads, pass, outcome, elapsed milliseconds, proposal and filter counts, input and output token counts when available, and the task ID and number of dependencies on an applied change. Missing token data has `usage_known=false`. Inspect `nex_board_read` for `applied`, `unchanged`, `unavailable_or_invalid`, `unconfigured`, `isolated`, `stale`, `cancelled` or `commit_error`. Any outcome except `applied` or `unchanged` stops subsequent calls. A model failure leaves the first plan usable. Replay and benchmark traffic skip inference.

Repeated initialization on the same active coordinator returns the existing snapshot for matching options. It does not enqueue another refinement. Closing the manager cancels outstanding requests. Restart reloads committed work without retrying the background reviews. If initialization reports a failure after root creation, inspect the returned swarm ID before declaring any missing work manually.

## What can become a lesson

An accepted **plan revision** records what to check. A signed task settlement records what a worker and its witnesses did. A distinct measurement determines whether a proposed claim was true, false or inconclusive. Unchecked work stays unlabeled.

The [Memoria bridge](../experiments/latent-coordination/cogito/memory/refinements/README.md) exports identifiers and counts from the full status and board. An independent evaluator must verify results, record measurements locally and explicitly publish complete batches of twelve through Memoria's Fari runtime. The background reviewer never writes verdicts to a refinement room. The separate task-duration model measures elapsed time for accepted work. Timing cannot establish whether a proposed claim was correct.

For a dedicated population, configure the daemon with `NECTERE_REFINEMENT_MEMORY_DIR`, `NECTERE_REFINEMENT_MEMORY_ROOM` and `NECTERE_REFINEMENT_MEMORY_VERSION`. Use a `refinements-v1-` room and a trusted immutable version digest. The Go reader pins one snapshot before the first review. Each applied task gets a separate `memoria_forecast` from the pass and input-count buckets, with `memoria_version` on successful lookup. Tied or empty cells yield `abstain`. Invalid configuration yields `unavailable`. Omit all three settings to disable forecasts. The reviewer never sees the prediction. It cannot change the plan, label a result, modify the model or trigger another call.

## Measurement and reproduction

The daemon's `GET /api/telemetry` exposes `graph_launch_to_ack.signed_plan_ready`, `signed_plan_under_100ms` and `signed_plan_errors`. These start at manager initialization of a new root and end after the readiness query. They exclude browser paint, the larger model and worker startup. Invalid requests rejected before root creation do not reach these counters.

```sh
go test ./internal/cogitamus ./internal/decisions ./internal/telemetry
go test -race ./internal/swarm ./internal/mcp -run '^TestCogitamus'
go test ./internal/swarm -run '^$' -bench '^BenchmarkCogitamusGoalToReady$' -benchtime=100x -count=1 -v
NECTERE_TEST_PLAN_LATENCY=1 go test ./internal/mcp -run '^TestPackagedCogitamusLatency$' -count=1 -v
```

The manager benchmark creates a fresh temporary store per iteration. The authenticated test starts one isolated daemon and makes 100 sequential loopback MCP requests, including request signing and response decoding. Both use ten fixed goals and verify each resulting plan outside the timed interval. These tests measure latency and protocol validity. Assess semantic quality separately.

To run the synthetic field-recorder trial with a configured model, export the model and port settings above, then run the following command.

```sh
NECTERE_TEST_PLAN_REFINER=1 NECTERE_TEST_REFINEMENT_PASSES=3 go test ./internal/swarm -run '^TestCogitamusLocalModel$' -count=1 -v
```

The model is live in that test. Worker enrollment and claim use the test language-service harness. The separate `TestCogitamusExecution` exercises signed handoffs through completion with fixture answers and witness reviews.

### Field recorder trial

A locally hosted reviewer received the same synthetic goal and constraints at temperature zero in three rotated groups of 1, 3 and 5 requested passes. On the first version, every follow-up repeated the battery-loss check. All 18 follow-ups were filtered. A second version with unconstrained wildcard characters inside the output grammar produced malformed replies. The final version restricts later structured fields to short English sentences with a different opening per review question. Each launch used a fresh store and a test worker with one active claim. Median time to the initial signed three-task plan was 14.04 ms across those nine final launches. The [per-pass measurements](../experiments/latent-coordination/cogito/memory/refinements/field-recorder.csv) repeat that initial time on each row of a launch. Sum only the review duration and token columns within a launch.

| Requested reviews | Completed sequences | Background review seconds | Reported input / output tokens | Added tasks per launch |
| --- | --- | --- | --- | --- |
| 1 | 3 of 3 | 2.03 | 512 / 153 | 1, 1, 1 |
| 3 | 3 of 3 | 6.48 | 1,786 / 478 | 3, 3, 3 |
| 5 | 2 of 3 | 10.66–11.41 | 3,165–3,384 / 774–836 | 4, 3, 3 |

Times and token counts are medians for the first two rows and ranges across the two completed five-pass sequences. The third five-pass launch rejected a proposal on pass four after 8.73 seconds and 2,544 input / 642 output tokens. The signed plan retained the three prior additions and the original active lease. The live test marks this launch as failed. No fifth pass added work. Token counts come from the model server. They exclude worker execution and do not establish a dollar cost.

All three three-pass runs asked for a battery-loss test, a deliberately flawed design to show the test detects failure, and a maximum recording-size calculation. The latter two are distinct requests for evidence. No physical recorder was tested. This is one goal used during prompt development. A quality or cost advantage on fresh tasks remains unmeasured.

Reproduce the checkpoint with the local training environment.

```sh
bash experiments/latent-coordination/cogito/local.sh lessons/train_planner.py --verify
```
