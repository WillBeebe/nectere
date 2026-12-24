# Nectere Experimentation Platform

Nectere includes a SQLite-backed, layered experimentation platform covering deterministic salted arm assignment, unified swarm trial telemetry, pure-Go always-valid sequential evaluation, REST & CLI control surfaces, an autonomous `experimenter` operator profile, and canary rolling hot-swap deployment.

---

## In-process Cogitamus controller

See the [experiment register](../experiments/latent-coordination/cogito/PROMOTIONS.md) for the current baselines and rejected changes. With only one dependency left to visit the controller skips the vote, records observed rework and updates the same task-local memory.

The [bounded inline Cogito experiment](https://github.com/WillBeebe/catena-labs/blob/main/nectere/inline-inquiry/README.md) tests how eight readers share a parent budget. Its offline Go replay compares equal shares, evidence-driven escalation and a control that reassigns the same reads and rounds. Live turn handling is unchanged.

### Reading shared Memoria evidence

The offline command `dag-ctl exp memoria --dir DIR --room ROOM --version SHA256 --history AB` reads a [Memoria](https://github.com/WillBeebe/memoria/blob/main/docs/usage.md) snapshot. The last two of two to six symbols from ABC select a context. The JSON response carries the room, version, writer count, evidence size, exact counts, smoothed probabilities and a null prediction on ties. It makes no network requests, updates no weights and never follows the current pointer. Share a trusted version pin and the room's event definition with each reader. The digest does not authenticate the publisher.

The [planner refinement bridge](../experiments/latent-coordination/cogito/memory/refinements/README.md) uses the pass and input count as context. For each coordinate A means 1, B means 2 and C means 3 or more. Outcome letters mean true, false and inconclusive respectively. Only independently measured outcomes enter that room. The [game study](../experiments/latent-coordination/cogito/memory/elora/shared/learned/transfer/imagination/README.md) uses distinct rooms and outcome definitions. Neither room changes automatic dispatch.

### Learning from completed swarms

The [duration study](../experiments/latent-coordination/cogito/memory/experience/README.md) measures how much prior work helps predict the time from first claim to final report. Each local root pins a Memoria version at registration. Its children share the pin. After a completed root is saved, accepted tasks add observations. Batches of 12 become visible to future roots. The private ledger keeps any remainder. The first startup without a ledger can seed the room from eligible local history.

Set `NECTERE_COGITAMUS_MEMORIA` before starting the manager.

| Value | Behavior |
|---|---|
| Unset or `forecast` | Learn and log probabilities on first claim. Model selection stays unchanged. |
| `rework-trial` | Run the [frozen rework guard](../experiments/latent-coordination/cogito/memory/experience/rework/README.md). Only flagged assisted first claims request a separate correctness pass and increased effort. |
| `adaptive-trial` | Run the [paired adaptive study](../experiments/latent-coordination/cogito/memory/experience/adaptive/RUN.md). Combine the guard with short-task pacing, focused checks and recent independent grades. Use a dedicated directory and settled waves of ten roots. |
| `trial` | Run the [paired routing trial](../experiments/latent-coordination/cogito/memory/experience/TRIAL.md). Half of eligible new roots receive duration assistance, including a one-step reduction for likely short read-only work. Inspect `dag-ctl exp memoria-trial --data-dir DIR` for elapsed time, rework, completion, and actual exposure. |
| `assist` | Also raise the resident controller's graph difficulty prior by one, capped at +2, for new tasks with at least 24 matching observations and a predicted probability of at least 65% of taking five minutes or longer. Existing policy and budget limits still apply. |
| `off` or unrecognized | Disable this learning path and its forecasts. |

Inspect the first `task_claimed` board event for `duration_memoria_room`, `duration_memoria_pin`, `duration_memoria_context_n`, `duration_memoria_total_n` and the three probabilities `duration_p_under_60s`, `duration_p_60_to_299s` and `duration_p_300s_or_more`. A cold pin has no forecast. Keep one publisher per daemon data directory. Its files stay local under `memoria/task-elapsed-v1`. An interrupted writer can leave a `.publishing` directory. Confirm the writer has stopped before clearing a stale lock. Ordinary swarm work continues if memory is unavailable.

### Controller activation

For goal decomposition, see [From goal text to a signed task graph](cogitamus-planning.md). The `planner` option on `nex_swarm_init` works independently of the controller settings below.

Both the daemon and embedded managers default to in-process Cogitamus/Fari for eligible cost-tier, task-start and mid-task taper decisions. Start routing remains separately controlled by `NECTERE_TAPER_START_ROUTING_ENABLED` and defaults to on (enabled by default in v2.1.0; supersedes external `cost_router`). The backend applies to manual and automatic plans. The dedicated `NECTERE_COGITAMUS_TAPER` setting overrides the inherited controller backend. `NECTERE_COGITAMUS_COST_ROUTER` controls cost separately. The local path works without a Jev runner. When one is present, it can retain observations and outcomes in the appropriate traffic lane. A local prediction error leaves routing unchanged. Other decision hooks and optional plan reviews have their own transports.

| `NECTERE_COGITAMUS_CONTROLLER` | Behavior |
| --- | --- |
| Unset | Use the daemon or manager default above. Experiment percentage evaluation keeps its existing policy. |
| `1` | Enable local routing on all swarms and include the resident hold check in eligible experiment evaluations. |
| `shadow` | Record resident advice only for enabled start and mid-task decisions. Preserve disabled modes and native experiment ramp decisions. |
| `0`, `off` or `false` | Use the earlier Decisions backend when configured. |

`NECTERE_TAPER_MODE` still controls actuation. Use `shadow` to observe or `ab` for the treatment cohort. Codex transcript evaluations compare against native keep because the driver lacks a live mid-turn switch. Quota, model pins, rework floors, cooldown and safe-step checks remain in Nectere. Experiment evaluation has its own application control. `dag-ctl exp evaluate --id ID --json` previews a percentage decision.

The controller exchanges signed Fari v1 token frames between independent in-memory replicas with process-local Nexum identities. Each decision uses a fresh conversation. Mid-task observations record the listener model name and reply frame ID. An eligible experiment evaluation records its reply under `controller_receipt`. These IDs identify ephemeral frames. The endpoints discard the conversation after verifying the reply.

| Decision | What the model sees | What Nectere applies |
| --- | --- | --- |
| Experiment percentage | First-pass acceptance loss and p95 duration increase, relative to their configured soft limits | After a primary-metric win, hold when both signals reach half their limits, otherwise advance one configured rung. The evaluator handles minimum samples, cooldown, rollbacks, kills and graduation. |
| Task start | Cost rank, graph prior, bounded ownership and edge counts, read-only and rework flags | Choose one of four effort profiles. Nectere maps that profile to an eligible model within the current category. |
| Mid-task taper | Counts of edits, commands and recent errors, rework generation and observed upstream rework | Keep, step down or escalate within the permitted ladder. Conflicting progress and pressure favor keeping the current model. Upstream rework alone can defer a step-down. Taper confidence thresholds, budget, arm, cache and safe-step checks apply. |

**Graph exploration.** On local Cogitamus plans, `nex_swarm_init` suggests up to three tasks whose dependencies cover distinct upstream inputs. This advice uses the returned signed revision and leaves all tasks, grants and execution order unchanged. Manual plans and disabled or shadow controllers get no advice. Review is limited to plans of at most 24 tasks.

Eligible worker evaluations snapshot the first 24 declared dependencies and up to six upstream names per dependency. Each of three readers shares the listener encoder and has a separately trained 25-parameter readout and Fari identity. The host sends only degree and known-neighbor counts. Two readers vote concurrently. The Fari [consult rule](../cogitamus/reconsider/policy.fari) wakes the third on disagreement, and the [quorum rule](../cogitamus/parallel/policy.fari) picks a majority. Three distinct votes use the earliest nominated graph slot. Speech still abstains on that tie.

Each of up to three visits updates the known names before the next vote. Only observed rework can defer a step down. The worker retains the latest 32 distinct upstream names within the task generation and checks remembered rework against the current snapshot. Codex transcript checks remain observational. A reduced number of signed exchanges does not establish lower latency or better worker outcomes.

Check `GET /api/telemetry` under `cogitamus.swarm_graph` for the branch limit, successful nonempty traversals, branches considered, votes settled by two readers and third reads. The last two counters cover successful vote rounds, including planner advice. A sole branch requires no vote. The [replay](../internal/cogitamus/explore_swarm_test.go) compares against the original eight-branch, three-reader control. Run it with `go test -count=1 -v ./internal/cogitamus -run '^TestSwarmGraphParity$'`.

**Start router.** The 1,040-byte network has 11 inputs, 16 hidden units and four output scores. It learned an authored policy on synthetic examples. Worker success and savings require separate measurements. The [native trainer](../experiments/latent-coordination/cogito/lessons/start/main.go) uses a new deterministic split, labels authored in Fari 4 and a Go optimizer. It compares all 12,500 decisions to the frozen router. The [original trainer](../experiments/latent-coordination/cogito/lessons/train_start.py) remains available for byte-level checks of the historical weights.

**Training and replay.** Each reader saw 512 synthetic dependency graphs and 4,096 branch visits. Training folded those visits into 28 occupied cells per reader, keeping visit counts and total new nodes discovered. Refitting from those cells reproduced the same 300 bytes of readout weights. Together with the 9,836-byte listener checkpoint, the models occupy 10,136 bytes of embedded weights. The training distribution and the telemetry-to-lesson mappings are experimental.

Across 1,024 held-out synthetic graphs, three visits found 11,084 distinct nodes summed across graphs. Visiting the first three branches found 7,366, and exact greedy selection found 11,083. This measures graph coverage. Production rollout quality, cost savings and completion rates require outcomes from comparable live cohorts.

Run from the repository root to train a candidate start router, refit graph readers from compact memory, replay saved graphs or benchmark the signed in-process path. The graph replay expects checkpointed SQLite snapshots without pending writes. It reports only aggregate counts and separates swarms that share a database.

```sh
CGO_ENABLED=0 go run ./experiments/latent-coordination/cogito/lessons/start
CGO_ENABLED=0 go test -count=1 -v ./internal/cogitamus -run '^TestExplorerRefit$'
CGO_ENABLED=0 go run ./experiments/latent-coordination/cogito/lessons/replaygraphs /absolute/path/to/swarms
go test ./internal/cogitamus -bench 'Benchmark(Fari|Listener)' -benchmem
```

## 1. Architecture & Storage Layers

State is stored lazily in the Jev shadow SQLite database (`jev_shadow.db`, configured via `decisions.Store` with `sync.Map` schema initialization and `retrySQLiteBusy`):

| Table | Purpose |
|---|---|
| `jev_experiments` | Experiment metadata, flag key, layer/slice configuration, `treatment_pct`, lifecycle `state`, `primary_metric`, `config_json`, `runtime_epoch`, and transition timestamps |
| `jev_experiment_assignments` | Sticky `(experiment_id, unit_key)` unit assignments with `flag_key`, `layer`, `arm`, `bucket`, `runtime_epoch`, `stage_at_ns`, and `treatment_pct` |
| `jev_runtime_epochs` | Monotonic runtime epoch ledger (`epoch`, `runtime_version`, `git_sha`, `reason`, `graduated_experiment_id`, `actor`, `created_at_ns`; seeded lazily with epoch `1` / `initial`) |
| `jev_experiment_trials` | Unified per-trial outcome, quality, cost, token, duration, `unit_key`, `arm_vector_json`, `bucket_id`, `wtu_consumed_est`, `worker_wtu`, `verifier_wtu`, `wtu_valid`, `wtu_version`, `stage_at_ns`, `treatment_pct`, `quota_pct_at_claim`, `bucket_429_count`, `fari_schedule_sha256`, `flash_precheck_caught`, and `wtu_avoided_est` ledger indexed by `(experiment_id, arm, created_at_ns)` and `(swarm_id, task_name)` |
| `jev_experiment_transitions` | Append-only audit log of manual and automated state/percentage transitions with serialized `evaluation_json` snapshots |
| `jev_experiment_schedule_history` | Append-only, SHA-256 hash-chained Fari 2 schedule sync audit trail (`seq`, `schedule_sha256`, `prev_entry_sha256`, `entry_sha256`, `runtime_epoch`, `applied_count`, `snapshot_json`, `actor`, `applied_at_ns`) |
| `jev_routing_events` | Quota pacing, verifier tiering, dual-Google routing, cascade call-balance, and flash pre-check routing telemetry (`bucket_id`, `bucket_pct`, `hours_to_reset`, `target_pace_pct`, `wtu_weight`, `wtu_avoided_est`, `reason`, `experiment_id`, `arm`) |
| `jev_quota_overshoots` | Bucket freeze-floor overshoot telemetry (`bucket_id`, `family`, `bucket_pct`, `freeze_floor_pct`, `origin`, `stale_poll_age_sec`, `wtu_est`) |
| `jev_quota_cycle_summaries` | End-of-cycle quota reset summaries (`expired_unused_pct`, `reset_to_pct`, `minutes_at_or_below_soft`, `minutes_frozen`, `peak_5m_burn_pct`, `peak_1h_burn_pct`, `time_to_first_floor_hr`, `pace_area_error`, `sample_count`) |
| `jev_quota_burn_ticks` | Periodic quota burn attribution (`remaining_pct`, `total_delta_pct`, `total_delta_wtu_est`, `nectere_worker_wtu_delta`, `nectere_verifier_wtu_delta`, `nectere_coordinator_wtu_delta`, `unattributed_external_delta`) |
| `jev_fari_candidates` | Pure `go/ast`-scored Fari 2 migration candidates (`file_path`, `func_name`, `line`, `branch_count`, `param_count`, `score`, `reasons_json`) keyed by `(swarm_id, task_name, file_path, func_name)` |
| `jev_scheduled_wakes` | Durable scheduled swarm wakes (`once_at`, 5-field UTC `cron`, `on_quota_reset` with exact `BucketQuotaController` `resetAt` + `>=15%` jump fallback, action kind, `next_fire_at_ns`, `fire_count`, `last_status`) |
| `jev_scheduled_wake_fires` | Atomic per-`(schedule_id, fire_key)` dedup ledger (`bucket_id:resetAtNs`) so wildcard `*` quota-reset wakes fire once per `(schedule_id, bucket_id, resetAtNs)` without blocking simultaneous resets on other buckets |
| `jev_bandit_snapshots` | SHA-256 verified (`nectere.bandit.weights.v1\x00`) contextual bandit snapshots (`algorithm`, `runtime_epoch`, `total_trials`, `experiment_count`, `weights_sha256`, `weights_json`, `reason`, `trained_at_ns`) |

---

## 2. Deterministic Hashing, Layers & Sticky Evaluation

### Salted SHA-256 v2 Bucketing (`internal/decisions/experiment_assign.go`)

Bucket assignment uses the deterministic salted SHA-256 v2 hash shared with `internal/swarm`:

```text
domain = "nectere.taper.arm.v2\x00" + strconv.Itoa(len(salt)) + ":" + salt + "\x00" + unitKey
bucket = int(binary.BigEndian.Uint64(sha256(domain)[:8]) % 100)   // [0, 99]
```

Exported helpers:
- `HashExperimentBucket(salt, unitKey string) int`
- `AssignExperimentArm(salt, unitKey string, treatmentPct int) (arm string, bucket int)` (`ArmControl = "control"`, `ArmTreatment = "treatment"`)

### Orthogonal vs. Exclusive Layers

- **`orthogonal` (`LayerModeOrthogonal = "orthogonal"`):**
  - Default `salt = exp.Salt` (defaults to `exp.ID`).
  - Assigns `treatment` when `bucket < treatment_pct` (`0..100`).
  - Independent experiments evaluate concurrently without slice contention.
- **`exclusive` (`LayerModeExclusive = "exclusive"`):**
  - Default `salt = "layer:" + exp.Layer`.
  - Each experiment owns a half-open slice `[bucket_start, bucket_end)` within `[0, 100)` (`0 <= bucket_start <= bucket_end <= 100`).
  - Units outside `[bucket_start, bucket_end)` are not in the experiment (`assigned=false`, `arm="control"`, `in_slice=false`).
  - Units inside `[bucket_start, bucket_end)` are split cleanly between `treatment` and `control` using a secondary arm salt (`exp.ID + ":arm"`, e.g. `HashExperimentBucket(exp.ID+":arm", unitKey) < treatment_pct`, so `treatment_pct=50` splits the allocated slice 50/50 and `treatment_pct=100` sends the entire slice to treatment).
  - Writes (`UpsertExperiment`, `SetExperimentPercentage`, `SetExperimentState`) validate inside a `writeDB` transaction and fail with `ErrExperimentBucketOverlap` on overlapping slices among occupying states (`running`, `paused`, `baking`, `awaiting_graduation_approval`) in the same `exclusive` layer, and `ErrExperimentLayerModeConflict` when mixing `orthogonal` and `exclusive` modes in the same non-empty `layer`.

### Sticky Assignment & Fail-Closed Rules

`EvalExperiment(ctx, flagKey, unitKey)` (and `internal/swarm/experiments.go` helpers `EvalExperiment`, `IsExperimentEnabled`, `ActiveArmVector`, which fail closed when the manager/store is nil):

- If a unit already has a persisted row in `jev_experiment_assignments`:
  - Returns the sticky arm immediately **unless** the experiment state is `killed` or `rolled_back` (immediately fails closed to `control`, `Enabled=false` so emergency kills take effect right away) or `graduated` (`treatment`, `Enabled=true`).
- If no persisted row exists:
  - `running` / `baking` / `awaiting_graduation_approval`: computes the arm and atomically persists via `INSERT OR IGNORE` (re-reading on conflict so concurrent callers receive the identical sticky winner).
  - `draft` / `paused` / missing experiment: returns `control`, `Enabled=false` without persisting a sticky row.
  - `graduated`: returns `treatment`, `Enabled=true`.

### Allocation stages and weighted usage

The first assignment records its treatment percentage and stage timestamp. A zero stage is the initial allocation, a positive value is the last transition in Unix nanoseconds, and −1 means the original assignment predates these fields. Rework and delayed completions keep their original stage in the trial ledger.

Sample-ratio checks count unique assignments in the current stage, including unfinished work. Legacy assignments use their enrollment timestamp. For outcome-only datasets the evaluator uses task start time, falling back to trial creation time when the start is absent. The `srm.source` field distinguishes `assignments` and `trials`. A new split needs the configured minimum sample in each arm before another promotion. Outcome statistics and safety guardrails still use all trials.

When assignments exist, the evaluation also reports `completion` by arm. It counts each unit's first recorded completion through the evaluation time, matched by experiment, original `unit_key`, and arm. The current stage's `completed` count excludes earlier assignments that first finished in this stage. Those appear under `late`. The rate is completed divided by assigned, and `rate_delta` is treatment minus control as a fraction. Neither affects the rollout decision.

Historical trials keep a blank unit key. A trial with no completion timestamp or an unkeyed completion in the current stage increments `unlinked_trials` and suppresses the rates. An arm with no assignments has no rate, and the difference requires both rates.

Weighted token usage version 1 uses the quota sampler's input plus output tokens multiplied by the model's per-token weight. The worker window spans claim to report, and each verifier window spans dispatch to review. The trial records their separate totals across rework and their sum in `wtu_consumed_est`. Mid-task taper segments retain the model weight used for each segment. Counters come from local usage snapshots or remote split telemetry, so the estimate may lag unpolled usage. Missing readings, overlapping reviews on one conversation and legacy version 0 estimates are excluded from the WTU comparison. Check `wtu_valid` before using the sum. An exec-only window has a measured cost of zero.

### `DynamicModelPolicy.ExperimentID` Wiring

`DynamicModelPolicy` includes `ExperimentID string` (`json:"experiment_id,omitempty"`):
- Configured via `NECTERE_TAPER_EXPERIMENT_ID` (defaults via `EffectiveExperimentID(p)` to `DefaultTaperExperimentID` when empty), `dag-ctl jev policy set --taper-experiment-id`, `POST /api/telemetry/jev/policy` (`taper.experiment_id`), or `nex_swarm_init` `dynamic_model_policy.experiment_id`.

---

## 3. Lifecycle States, Trial Aggregation & Statistical Engine

### Experiment States

`draft` · `running` · `paused` · `baking` · `awaiting_graduation_approval` · `graduated` · `rolled_back` · `killed`

### Configuration Defaults (`ExperimentConfig.Normalize()`)

| Field | Default | Meaning |
|---|---|---|
| `RampSteps` | `[10, 25, 50, 75, 100]` | Ordered traffic percentage rungs |
| `CooldownSec` | `1800` | Minimum seconds between non-kill automated transitions |
| `BakeHours` | `6` | Minimum bake duration at `100%` before graduation |
| `BakeMinTrials` | `20` | Minimum treatment trials required during bake window |
| `MinTrialsPerArm` | `20` | Minimum trials in both `control` and `treatment` before promotions or soft guardrails |
| `SRMAlpha` | `0.001` | Exact 1-df chi-square Sample Ratio Mismatch p-value alert threshold |
| `MSPRTAlpha` | `0.05` | Always-valid sequential p-value significance threshold |
| `MSPRTTau` | `0.1` | Normal mixture variance parameter ($\tau$) for mSPRT |
| `HardAcceptDropPP` | `0.10` | Hard guardrail: immediate `kill` on >=10pp acceptance drop |
| `HardErrorSpikePP` | `0.08` | Hard guardrail: immediate `kill` on >=8pp error rate spike |
| `SoftGen1DropPP` | `0.05` | Soft guardrail: step down on >=5pp gen-1 acceptance drop |
| `SoftCostIncreasePct` | `10.0` | Soft guardrail: step down on >=10% trimmed mean cost increase |
| `SoftP95DurationIncreasePct` | `25.0` | Soft guardrail: step down on >=25% p95 duration increase |
| `MinWinCostSavedPct` | `2.0` | Minimum cost savings required for `trimmed_mean_cost_usd` win |
| `MinWinAcceptLiftPP` | `0.02` | Minimum acceptance lift required for `accept_rate` / `gen1_accept_rate` win |
| `MinWTUValidRatio` | `0.80` | Minimum `wtu_valid` trial coverage (`WTUValidN / N >= 80%`) required for WTU-primary experiments to promote or graduate |
| `RequireApprovalForGraduate` | `true` | Gate `graduated` behind `awaiting_graduation_approval` human sign-off |

### Pure-Go Sequential Evaluation (`internal/decisions/experiment_eval.go`)

- **SRM (`CheckSRM`):** Exact 1-df chi-square test via `math.Erfc(math.Sqrt(chi2 / 2))` (skipped at `0%`/`100%` and during `baking` / `awaiting_graduation_approval`).
- **Always-Valid mSPRT (`MSPRTContinuous`, `MSPRTProportion`):** Johari et al. (2017) normal-mixture sequential probability ratio test returning `p = min(1, 1 / Lambda)`. Safely returns `1.0` when `n1 < 2`, `n2 < 2`, or pooled variance `<= 0`.
- **Trial Aggregation (`AggregateExperimentStats`):** Computes per-arm `N`, `Accepted`, `Gen1Accepted`, `AcceptRate`, `Gen1AcceptRate`, `ErrorTasks`, `ErrorRate`, `CostValidN`, `MeanCostUSD`, `MedianCostUSD`, 10% symmetric `TrimmedMeanCostUSD` (when `CostValidN >= 10`, else mean), `CostStdDevUSD`, `MeanDurationMs`, `DurationStdDevMs`, `P95DurationMs`, `AvgPeakCtxTokens`, `BucketCounts`, `WTUValidN`, `MeanWTUConsumed`, `TotalWTUConsumed`, `WTUStdDev`, `TotalBucket429s`, `FlashPrecheckCaught`, `TotalWTUAvoidedEst`, `TotalDissent`, `TotalRework`, `TotalEscalations`, `EpochCounts`, and `MultiEpoch`.
- **Supported `primary_metric` values:** `trimmed_mean_cost_usd` (default), `wtu_consumed_est` (lower is better via `MSPRTContinuous` + `MinWinCostSavedPct`), `accept_rate`, `gen1_accept_rate`, and `duration_ms`.
- **Evaluation Precedence (`EvaluateExperiment`):**
  1. Non-active states (`draft`, `paused`, `graduated`, `rolled_back`, `killed`) -> `hold`.
  2. Compute full `stats`, `srm`, mSPRT p-values (`accept_rate`, `gen1_accept_rate`, `cost_usd`, `duration_ms`, `wtu_consumed_est`), and `epoch_drift_warning` (`currentEpoch > exp.RuntimeEpoch || stats.MultiEpoch`).
  3. **Hard guardrails** (checked **before** cooldown once both arms `>= max(10, MinTrialsPerArm/2)`, or during baking vs. pre-bake control) -> immediate `kill` (`to_pct=0`, `to_state=killed`).
  4. **Baking / awaiting_graduation_approval** (at `100%`): evaluates trials since `bake_started_at_ns`; checks hard guardrails; once elapsed `>= BakeHours` and `bakeStats.Treatment.N >= BakeMinTrials`, enforces the `wtu_valid >= 80%` (`MinWTUValidRatio`) coverage gate for WTU-primary experiments (`bake_wtu_valid_gate_blocked` if below threshold), then emits `await_graduation_approval` (when `RequireApprovalForGraduate=true`) or `graduate`.
  5. **Cooldown hysteresis** (for `ramp_up`, `ramp_down`, `start_bake`; never blocks `kill`): returns `hold` (`cooldown_active`) if `now - last_transition_at < CooldownSec`.
  6. **Soft guardrails** (both arms `>= MinTrialsPerArm`): steps down one rung in `RampSteps` (`ramp_down`), or `roll_back` (`rolled_back`) if at or below lowest rung.
  7. **SRM block:** `srm.Detected` holds promotions (`srm_detected`).
  8. **Minimum sample gate:** `hold` (`insufficient_samples`) until both arms reach `MinTrialsPerArm`.
  9. **Sequential promotion:** for WTU-primary experiments, first enforces `wtu_valid >= 80%` (`MinWTUValidRatio`) on both arms (`wtu_valid_gate_blocked` if below threshold); then if `p < MSPRTAlpha` on `primary_metric` with positive lift/savings and no guardrail degradation, promotes to the next rung in `RampSteps` (`ramp_up`) or enters `baking` at `100%` (`start_bake`).
  10. Otherwise -> `hold` (`inconclusive`).

---

## 4. Cryptographically Hash-Pinned Fari 2 Experiment Schedule

Experiment schedules are declared declaratively in Fari 2 (`internal/decisions/experiment_schedule.fari`) and compiled into deterministic pure-Go evaluators (`internal/decisions/experiment_schedule_gen.go`) via manifest `internal/decisions/experiment_schedule.fari.gen.json`.

### Compiling & Verifying with `farigen`

```bash
# Compile experiment_schedule.fari -> experiment_schedule_gen.go
go run ./internal/faribuild/cmd/farigen \
  -faric /path/to/faric \
  -manifest internal/decisions/experiment_schedule.fari.gen.json -v

# Verify generated Go matches the .fari source and embedded SHA-256 digest
go run ./internal/faribuild/cmd/farigen -auto -check \
  -manifest internal/decisions/experiment_schedule.fari.gen.json -v
```

### Active, Promoted, Staged & Killed Experiments (v2.1.0 Q7–Q9)

| Experiment ID | Flag Key | Layer (Mode) | Slice | Primary Metric | Scheduled State |
|---|---|---|---|---|---|
| `exp-3p-verifier-tiering` | `3p_verifier_tiering` | `verification` (`exclusive`) | `[0, 100)`* | `wtu_consumed_est` | **`running` (`50%`)** held (Q9) when `now_sec >= 1797552000`, else `draft` |
| `exp-wtu-ver-rotate-2` | `wtu_verifier_rotate_2` | `verifier_lifecycle` (`orthogonal`) | `[0, 100)` | `wtu_consumed_est` | **`running` (`100%`)** promoted (Q8; threshold=2) when `now_sec >= 1797580800`, else `draft` |
| `exp-3p-pace-envelope` | `3p_pace_envelope` | `quota_pacing` (`orthogonal`) | `[0, 100)` | `wtu_consumed_est` | **`killed` (`0%`)** (Q7) |
| `exp-gemini-call-balance` | `gemini_call_balance` | `cascade_scoring` (`orthogonal`) | `[0, 100)` | `trimmed_mean_cost_usd` | **`killed` (`0%`)** (Q7) |
| `exp-dual-google-verify-std` | `dual_google_verify_std` | `verification` (`exclusive`) | `[50, 100)` | `wtu_consumed_est` | `draft` (`50%`, exclusive with #1; ready post-WTU fix, Q9) |
| `exp-free-flash-precheck` | `flash_precheck_witness` | `verify_staging` (`orthogonal`) | `[0, 100)` | `wtu_consumed_est` | **`running` (`50%`)** held (Q9) when `now_sec >= 1797580800`, else `draft` |
| `exp-fari-candidate-emit` | `fari_candidate_telemetry` | `code_hygiene` (`orthogonal`) | `[0, 100)` | `trimmed_mean_cost_usd` | **`running` (`100%`)** promoted (Q8) when `now_sec >= 1797580800`, else `draft` |

*\*Exclusive-layer note: narrow `exp-3p-verifier-tiering` to `[0, 50)` before enabling `exp-dual-google-verify-std` (`[50, 100)`) concurrently.*

### Hash-Chained Sync, Verification & Deterministic Replay

- **Daemon Startup Auto-Sync (`cmd/dag-runner/offline_decisions.go`):** Right after `swarmMgr.SetJevRunner(jevRunner)`, `dag-runner` runs `SyncExperimentScheduleFromFari(ctx, time.Now().UTC(), false)` with a 5s timeout (non-fatal warning log on failure).
- **Protected State Semantics (`force=false`):** `killed`, `rolled_back`, and `graduated` experiments are never silently revived; `paused`, `baking`, and `awaiting_graduation_approval` states are preserved while the latest history row already matches the current `schedule_sha256`. A running experiment keeps its ramp percentage and slice on restart while the compiled schedule and its active entry are unchanged. A new scheduled window, changed source or explicit forced sync can reset the allocation.
- **Cryptographic Hash Chain (`jev_experiment_schedule_history`):** Every material sync (or `force=true`) appends a row whose `entry_sha256` links to `prev_entry_sha256` (starting at `"genesis"`):

```text
entry_sha256 = sha256(
  "nectere.exp.schedule.v1\x00" + prev_entry_sha256 + "\x00" +
  schedule_sha256 + "\x00" + snapshot_json + "\x00" +
  strconv.FormatInt(applied_at_ns, 10) + "\x00" + strconv.FormatInt(runtime_epoch, 10)
)
```

- **Verification & Replay:** `VerifyExperimentScheduleHistory` walks all rows in `seq ASC` order to detect chain breaks or row tampering. `ReplayExperimentSchedule(experimentID, nowSec, wantSHA256)` deterministically replays historical decisions without SQLite, returning `"match"`, `"different_source"`, `"unavailable"`, or `"unknown"`.

---

## 5. REST API Contract (`/api/telemetry/experiments*`, `/api/telemetry/quota*`, `/api/telemetry/fari*`)

All write endpoints use strict JSON decoding (`DisallowUnknownFields`, 1 MiB body limit) and return standard HTTP error codes (`400` invalid input, `404` missing experiment, `409` exclusive bucket overlap or layer-mode conflict).

| Method & Path | Request / Query | Response |
|---|---|---|
| `GET /api/telemetry/experiments` | Optional `?state=&layer=&flag_key=` | `{"experiments": [...], "current_epoch": {...}}` |
| `POST /api/telemetry/experiments` | Experiment upsert JSON payload | `201 Created` `{"experiment": ...}` (`400` / `409` on error) |
| `GET /api/telemetry/experiments/schedule` | — | `{"schedule_sha256", "now_utc", "experiments"}` |
| `POST /api/telemetry/experiments/schedule/sync` | Optional `{"force": false}` | `ExperimentScheduleSyncResult` JSON (`schedule_sha256`, `applied`, `skipped`, `history_seq`, ...) |
| `GET /api/telemetry/experiments/schedule/history` | Optional `?limit=50` | `{"history": [...], "verified": bool, "count": int, "error": "..."}` |
| `POST /api/telemetry/experiments/schedule/replay` | `{"experiment_id", "now_sec", "schedule_sha256"}` | `{"status", "entry", "current_schedule_sha256"}` |
| `GET /api/telemetry/experiments/epochs` | — | `{"current_epoch": {...}, "epochs": [...]}` |
| `POST /api/telemetry/experiments/epochs/bump` | `{"reason","runtime_version","git_sha","graduated_experiment_id","actor"}` | `{"epoch": ...}` |
| `POST /api/telemetry/experiments/evaluate` | `{"experiment_id":"","apply":false,"actor":""}` | `{"dry_run":bool,"current_epoch":...,"results":[...]}` |
| `GET /api/telemetry/experiments/{id}` | — | `{"experiment":...,"stats":...,"evaluation":...,"transitions":[...],"current_epoch":...,"fari_schedule_sha256":...}` (`404` if missing) |
| `POST /api/telemetry/experiments/{id}/pct` | `{"treatment_pct":int,"bucket_start":*int,"bucket_end":*int,"reason":"","actor":""}` | `{"experiment":...,"transition":...}` |
| `POST /api/telemetry/experiments/{id}/state` | `{"state":"","reason":"","actor":""}` | `{"experiment":...,"transition":...}` |
| `GET /api/telemetry/quota/routing` | `?bucket_id=&reason=&experiment_id=&since_ns=&limit=100` | `{"summary": {...}, "events": [...]}` |
| `GET /api/telemetry/quota/overshoots` | `?bucket_id=&origin=&since_ns=&limit=100` | `{"summary": {...}, "overshoots": [...]}` |
| `GET /api/telemetry/quota/cycles` | `?bucket_id=&since_ns=&limit=100` | `{"cycles": [...]}` |
| `GET /api/telemetry/quota/burn` | `?bucket_id=&since_ns=&limit=100` | `{"ticks": [...]}` |
| `POST /api/telemetry/quota/burn` | `{"bucket_id","remaining_pct","total_delta_pct","total_delta_wtu_est"}` | `{"tick": {...}}` |
| `GET /api/telemetry/fari/candidates` | `?min_score=60&limit=50` | `{"candidates": [...]}` |
| `GET /api/swarms/{id}/schedules` | Optional `?all=true` or `?enabled_only=true\|false` | `{"schedules": [...]}` |
| `POST /api/swarms/{id}/schedules` | `{"trigger_kind","trigger_expr","bucket_id","action_kind","member_name","always_wake","apply_eval","min_fari_candidates","prompt"}` | `201 Created` `{"schedule": ...}` (`400` on invalid) |
| `DELETE /api/swarms/{id}/schedules/{sched_id}` | — | `{"deleted": true}` (`404` if missing or wrong swarm) |
| `POST /api/swarms/{id}/schedules/{sched_id}/fire` | Optional `{}` | `{"status": "..."}` (`404` if missing) |
| `GET /api/telemetry/experiments/bandit` | Optional `?limit=20` | `{"model": ..., "snapshot": ..., "snapshots": [...], "loaded": bool}` |
| `POST /api/telemetry/experiments/bandit/retrain` | Optional `{"reason": "..."}` | `{"model": ..., "snapshot": ..., "snapshots": [...], "loaded": bool}` |

---

## 6. CLI Reference (`dag-ctl exp`)

```bash
# List experiments and current runtime epoch
dag-ctl exp list [--state ...] [--layer ...] [--json]

# Create/upsert an experiment
dag-ctl exp create --id ID --flag FLAG \
  [--layer default] [--layer-mode orthogonal|exclusive] \
  [--bucket-start 0] [--bucket-end 100] [--pct 0] [--state draft|running] \
  [--description ...] [--owner ...] [--ramp-steps 10,25,50,75,100] \
  [--cooldown-sec 1800] [--bake-hours 6] [--bake-min-trials 20] \
  [--min-trials 20] [--primary-metric trimmed_mean_cost_usd] \
  [--require-approval=true] [--json]

# Inspect status, aggregated trial stats, sequential evaluation, and transitions
dag-ctl exp status <id> [--json]

# Adjust traffic percentage / exclusive slice bounds or transition state
dag-ctl exp set <id> --pct N [--bucket-start N] [--bucket-end M] [--reason ...] [--json]
dag-ctl exp pause <id> [--reason ...] [--json]
dag-ctl exp resume <id> [--reason ...] [--json]
dag-ctl exp kill <id> [--reason ...] [--json]
dag-ctl exp graduate <id> [--reason ...] [--json]

# Dry-run or apply automated evaluation rules
dag-ctl exp evaluate [--id ID] [--apply] [--json]

# Inspect or bump the monotonic runtime epoch
dag-ctl exp epoch [--json]
dag-ctl exp epoch bump --reason "..." [--runtime-version ...] [--git-sha ...] [--graduated-id ...] [--json]

# Inspect, sync, verify, or deterministically replay the Fari 2 schedule
dag-ctl exp schedule show [--json]
dag-ctl exp schedule sync [--force] [--json]
dag-ctl exp schedule history [--limit 50] [--json]
dag-ctl exp schedule verify [--json]
dag-ctl exp schedule replay --id exp-3p-verifier-tiering [--at-sec 1797552000] [--sha <sha256>] [--json]

# Inspect quota telemetry & Fari migration candidates
dag-ctl exp telemetry routing [--bucket B] [--reason R] [--experiment ID] [--since-ns N] [--limit 100] [--json]
dag-ctl exp telemetry overshoots [--bucket B] [--origin O] [--since-ns N] [--limit 100] [--json]
dag-ctl exp telemetry cycles [--bucket B] [--since-ns N] [--limit 100] [--json]
dag-ctl exp telemetry burn [--bucket B] [--since-ns N] [--limit 100] [--json]
dag-ctl exp telemetry fari-candidates [--min-score 60] [--limit 50] [--json]

# Manage durable scheduled swarm wakes (once_at, 5-field UTC cron, on_quota_reset)
dag-ctl swarm wake-schedule list <swarm_id> [--all] [--json]
dag-ctl swarm wake-schedule add <swarm_id> --trigger on_quota_reset --bucket "*" \
  --action evaluate_retrain_and_wake --member coordinator --apply-eval --min-fari-candidates 3 [--always-wake] [--json]
dag-ctl swarm wake-schedule add <swarm_id> --trigger once_at --at 2026-12-20T15:00:00Z --prompt "checkpoint" [--json]
dag-ctl swarm wake-schedule add <swarm_id> --trigger cron --cron "0 */4 * * *" --action evaluate_and_retrain [--json]
dag-ctl swarm wake-schedule delete <swarm_id> <schedule_id> [--json]
dag-ctl swarm wake-schedule fire <swarm_id> <schedule_id> [--json]

# Inspect or retrain the in-memory contextual bandit
dag-ctl exp bandit [status] [--limit 20] [--json]
dag-ctl exp bandit retrain [--reason "manual_retrain"] [--json]
```

---

## 7. Experimenter Agent, Pipeline & Canary Fleet Rollout

- **Agent profile:** `agents/experimenter/agent.md` (`experimenter`, `default_role: operator`, `quota_class: standard`) automates periodic `dag-ctl exp evaluate --json` inspection, safe `--apply` execution, mandatory human approval gating before graduation, bounded `/nectere` graduation coding swarms, runtime epoch bumps, and canary rolling hot-swaps.
- **Pipeline:** `pipelines/experimenter_loop.yaml` wires `evaluate_and_apply` -> `graduation_approval_gate` -> `graduation_coding_swarm` -> `epoch_bump_and_canary_rollout` using condition-gated DAG transitions.
- **Canary rolling hot-swap (`scripts/exp_fleet_rollout.sh`):** Parameterized deployment helper supporting `--dry-run`, `--canary`, `--targets`, `--overlay-dir`, `--host`, `--data-dir`, `--runtime-file`, `--bump-epoch`, and `--graduated-id`. Atomically stages binaries via `.tmp` + `mv -f` (triggering `dag-runner`'s `watchSelfBinary` graceful WAL drain & restart) and gates fleet progression on host-scoped `dag-ctl daemon status --host <host> --json` (`"running": false` or `"healthy": true`), falling back to `dag-ctl health` only under `--host auto` without explicit `--data-dir`/`--runtime-file`. (Note: `dag-ctl exp` also accepts `--flag` on `list`, `--salt` on `create`, and `--actor` on mutating commands, defaulting to `"dag-ctl"`; per-guardrail thresholds live on the REST JSON `config` payload.)

```bash
# Preview canary-first rolling rollout without mutating targets
scripts/exp_fleet_rollout.sh --dry-run --canary local --targets local

# Live local hot-swap + runtime epoch bump after graduation
scripts/exp_fleet_rollout.sh \
  --canary local \
  --targets local \
  --bump-epoch \
  --graduated-id my-exp \
  --epoch-reason "graduate my-exp"
```

---

## 8. Scheduled Swarm Wakes & In-Memory Contextual Bandit

### Durable Scheduled Swarm Wakes (`internal/decisions/scheduled_wakes.go`, `internal/swarm/scheduled_wakes.go`)

Swarm coordinators and operators can schedule durable, restart-safe wakes persisted in `jev_scheduled_wakes` and armed via exact `time.AfterFunc` timers (backed by a 60s safety sweep) inside `scheduledWakeManager`:

- **Trigger kinds:**
  - `once_at`: fires once at an RFC3339 timestamp (`trigger_expr`) and automatically sets `enabled = 0` upon atomic claim.
  - `cron`: pure-Go stdlib 5-field UTC cron (`min hour dom month dow`, supporting `*`, `*/n`, `a`, `a-b`, `a-b/n`, comma lists, and `dow 7 == 0`) that advances `next_fire_at_ns` on every claim.
  - `on_quota_reset`: armed directly from `BucketQuotaController` future `resetAt` callbacks (`SetQuotaResetCallbacks`, invoked off-lock) with a `>=15%` remaining-quota jump fallback (`OnResetDetected`). A 15-minute reset-history coalesce window and `jev_scheduled_wake_fires` (`PRIMARY KEY (schedule_id, fire_key)`) ensure exact timers and jump polls never double-fire the same cycle while wildcard `bucket_id = "*"` fires independently for simultaneous resets across distinct buckets.
- **Action kinds:**
  - `wake_member`: delivers an urgent wake to `member_name` (default `coordinator`) on `swarm_id` off-lock; automatically disables the schedule if the target swarm is missing or terminal.
  - `evaluate_and_retrain`: zero-LLM-token in-process pass that runs `Store.EvaluateAllExperiments` (applying transitions via `ApplyEvaluationAction` and refreshing the experiment cache when `apply_eval = true`), retrains the contextual bandit via `Store.RetrainBanditFromStore`, and atomically swaps `Manager.banditModel`.
  - `evaluate_retrain_and_wake`: executes `evaluate_and_retrain` first and wakes `member_name` with the compact summary **only when** `always_wake = true`, any experiment emitted a non-`hold` action, or `jev_fari_candidates` has `>= min_fari_candidates` entries scoring `>= 60`.
- **Restart & empty-table hygiene:** `Manager.SetJevRunner` loads only existing persisted rows (never auto-creating default schedules) and atomically deduplicates concurrent or post-restart fires via `Store.ClaimDueWake`.

### In-Memory Pure-Go Contextual Bandit (`internal/decisions/experiment_bandit.go`)

`BanditModel` implements a pure-Go stdlib contextual bandit (`LinUCB` default, optional deterministic `Thompson Sampling` via `math/rand/v2`) over a fixed `d = 21` one-hot context vector (`1` bias + `4` `cost_tier` + `4` `role` + `4` `bucket_headroom_bin` `[0-15, 15-40, 40-75, 75-100]` + `4` `hours_to_reset_bin` `[0-1h, 1-3h, 3-8h, 8-20h]` + `4` `ctx_bin` `[0-16k, 16-48k, 48-96k, 96k+]`) using exact full `21x21` symmetrized Sherman-Morrison ridge updates (`lambda = 1.0`, `ucbAlpha = 0.8`, SPD floor `1e-9`):

- **Reward formula (clamped `[-2, 1]`):** `r = acceptedFloat - 0.25*wtuNorm - 0.10*durNorm - 0.50*errFloat`, where `wtuNorm = min(2.0, wtuEst / 1_000_000)` (falling back to `min(2.0, costUSD / 0.50)` when `wtuEst == 0 && costValid`) and `durNorm = min(2.0, durationMs / 120_000)`.
- **SHA-256 SQLite snapshots (`jev_bandit_snapshots`):** `RetrainBanditFromStore` refits cleanly from up to 50,000 newest `jev_experiment_trials`, signs canonical `weights_json` with domain-separated SHA-256 (`nectere.bandit.weights.v1\x00`), and persists a snapshot row. `LoadLatestBanditSnapshot` verifies both the digest and row metadata parity (`ErrBanditSnapshotTampered` on mismatch).
- **Outer `mSPRT` + `experiment_schedule.fari` guardrails:** The contextual bandit operates strictly **inside** the sequential `mSPRT` and hash-pinned Fari 2 schedule lifecycle boundary. `Manager.SelectBanditArm` reads the experiment's live state from the lock-free cache and enforces unconditional outer overrides:
  - `killed` or `rolled_back` -> always returns `control` (`reason="guardrail_blocked"`).
  - `graduated` -> always returns `treatment` (`reason="graduated"`).
  - Any state other than `running` (`draft`, `paused`, `baking`, `awaiting_graduation_approval`) -> returns `control` (`reason="inactive"`).
  - Either arm with `< 5` observed trials -> balanced round-robin exploration (`reason="cold_start"`).
  - Only active `running` experiments past cold-start use LinUCB / Thompson arm scores.
