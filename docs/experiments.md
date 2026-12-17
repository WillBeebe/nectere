# Nectere Experimentation Platform

Nectere includes a SQLite-backed, layered experimentation platform covering deterministic salted arm assignment, unified swarm trial telemetry, pure-Go always-valid sequential evaluation, REST & CLI control surfaces, an autonomous `experimenter` operator profile, and canary rolling hot-swap deployment.

---

## 1. Architecture & Storage Layers

State is stored lazily in the Jev shadow SQLite database (`jev_shadow.db`, configured via `decisions.Store` with `sync.Map` schema initialization and `retrySQLiteBusy`):

| Table | Purpose |
|---|---|
| `jev_experiments` | Experiment metadata, flag key, layer/slice configuration, `treatment_pct`, lifecycle `state`, `primary_metric`, `config_json`, `runtime_epoch`, and transition timestamps |
| `jev_experiment_assignments` | Sticky `(experiment_id, unit_key)` unit assignments with `flag_key`, `layer`, `arm`, `bucket`, and `runtime_epoch` |
| `jev_runtime_epochs` | Monotonic runtime epoch ledger (`epoch`, `runtime_version`, `git_sha`, `reason`, `graduated_experiment_id`, `actor`, `created_at_ns`; seeded lazily with epoch `1` / `initial`) |
| `jev_experiment_trials` | Unified per-trial outcome, quality, cost, token, duration, and `arm_vector_json` ledger indexed by `(experiment_id, arm, created_at_ns)` and `(swarm_id, task_name)` |
| `jev_experiment_transitions` | Append-only audit log of manual and automated state/percentage transitions with serialized `evaluation_json` snapshots |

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
| `RequireApprovalForGraduate` | `true` | Gate `graduated` behind `awaiting_graduation_approval` human sign-off |

### Pure-Go Sequential Evaluation (`internal/decisions/experiment_eval.go`)

- **SRM (`CheckSRM`):** Exact 1-df chi-square test via `math.Erfc(math.Sqrt(chi2 / 2))` (skipped at `0%`/`100%` and during `baking` / `awaiting_graduation_approval`).
- **Always-Valid mSPRT (`MSPRTContinuous`, `MSPRTProportion`):** Johari et al. (2017) normal-mixture sequential probability ratio test returning `p = min(1, 1 / Lambda)`. Safely returns `1.0` when `n1 < 2`, `n2 < 2`, or pooled variance `<= 0`.
- **Trial Aggregation (`AggregateExperimentStats`):** Computes per-arm `N`, `Accepted`, `Gen1Accepted`, `AcceptRate`, `Gen1AcceptRate`, `ErrorTasks`, `ErrorRate`, `CostValidN`, `MeanCostUSD`, `MedianCostUSD`, 10% symmetric `TrimmedMeanCostUSD` (when `CostValidN >= 10`, else mean), `CostStdDevUSD`, `MeanDurationMs`, `DurationStdDevMs`, `P95DurationMs`, `AvgPeakCtxTokens`, `TotalDissent`, `TotalRework`, `TotalEscalations`, `EpochCounts`, and `MultiEpoch`.
- **Evaluation Precedence (`EvaluateExperiment`):**
  1. Non-active states (`draft`, `paused`, `graduated`, `rolled_back`, `killed`) -> `hold`.
  2. Compute full `stats`, `srm`, mSPRT p-values (`accept_rate`, `gen1_accept_rate`, `cost_usd`, `duration_ms`), and `epoch_drift_warning` (`currentEpoch > exp.RuntimeEpoch || stats.MultiEpoch`).
  3. **Hard guardrails** (checked **before** cooldown once both arms `>= max(10, MinTrialsPerArm/2)`, or during baking vs. pre-bake control) -> immediate `kill` (`to_pct=0`, `to_state=killed`).
  4. **Baking / awaiting_graduation_approval** (at `100%`): evaluates trials since `bake_started_at_ns`; checks hard guardrails; once elapsed `>= BakeHours` and `bakeStats.Treatment.N >= BakeMinTrials`, emits `await_graduation_approval` (when `RequireApprovalForGraduate=true`) or `graduate`.
  5. **Cooldown hysteresis** (for `ramp_up`, `ramp_down`, `start_bake`; never blocks `kill`): returns `hold` (`cooldown_active`) if `now - last_transition_at < CooldownSec`.
  6. **Soft guardrails** (both arms `>= MinTrialsPerArm`): steps down one rung in `RampSteps` (`ramp_down`), or `roll_back` (`rolled_back`) if at or below lowest rung.
  7. **SRM block:** `srm.Detected` holds promotions (`srm_detected`).
  8. **Minimum sample gate:** `hold` (`insufficient_samples`) until both arms reach `MinTrialsPerArm`.
  9. **Sequential promotion:** if `p < MSPRTAlpha` on `primary_metric` with positive lift/savings and no guardrail degradation, promotes to the next rung in `RampSteps` (`ramp_up`) or enters `baking` at `100%` (`start_bake`).
  10. Otherwise -> `hold` (`inconclusive`).

---

## 4. REST API Contract (`/api/telemetry/experiments*`)

All write endpoints use strict JSON decoding (`DisallowUnknownFields`, 1 MiB body limit) and return standard HTTP error codes (`400` invalid input, `404` missing experiment, `409` exclusive bucket overlap or layer-mode conflict).

| Method & Path | Request / Query | Response |
|---|---|---|
| `GET /api/telemetry/experiments` | Optional `?state=&layer=&flag_key=` | `{"experiments": [...], "current_epoch": {...}}` |
| `POST /api/telemetry/experiments` | Experiment upsert JSON payload | `201 Created` `{"experiment": ...}` (`400` / `409` on error) |
| `GET /api/telemetry/experiments/epochs` | — | `{"current_epoch": {...}, "epochs": [...]}` |
| `POST /api/telemetry/experiments/epochs/bump` | `{"reason","runtime_version","git_sha","graduated_experiment_id","actor"}` | `{"epoch": ...}` |
| `POST /api/telemetry/experiments/evaluate` | `{"experiment_id":"","apply":false,"actor":""}` | `{"dry_run":bool,"current_epoch":...,"results":[...]}` |
| `GET /api/telemetry/experiments/{id}` | — | `{"experiment":...,"stats":...,"evaluation":...,"transitions":[...],"current_epoch":...}` (`404` if missing) |
| `POST /api/telemetry/experiments/{id}/pct` | `{"treatment_pct":int,"bucket_start":*int,"bucket_end":*int,"reason":"","actor":""}` | `{"experiment":...,"transition":...}` |
| `POST /api/telemetry/experiments/{id}/state` | `{"state":"","reason":"","actor":""}` | `{"experiment":...,"transition":...}` |

---

## 5. CLI Reference (`dag-ctl exp`)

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
```

---

## 6. Experimenter Agent, Pipeline & Canary Fleet Rollout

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
