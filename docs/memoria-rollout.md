# Memoria One-Sided Duration Rollout & Rollback Runbook

This runbook documents the opt-in `5% -> 25% -> 100%` canary controls and rollback procedure for the **one-sided duration assist** policy (`policy_kind: "duration-up"`), backed by [`internal/decisions/memoria_rollout.go`](../internal/decisions/memoria_rollout.go), the compiled Fari stage/floor policy in [`internal/decisions/internal/rolloutf5/`](../internal/decisions/internal/rolloutf5/), [`internal/swarm/memoria_rollout.go`](../internal/swarm/memoria_rollout.go), and the D1/D2 trial primitives in [`internal/cogitamus/experience/`](../internal/cogitamus/experience/). See [`memoria-routing.md`](memoria-routing.md) for the advisory boundary and `memoria-impact-v1` counters.

> **Default posture:** `forecast` (observe and log only; no duration-prior actuation). Merging these helpers does **not** activate any trial or rollout and does **not** change production defaults.

---

## 1. Scope & Non-Association Rule

- Only the single tested **one-sided upward** duration-assist policy (`duration-up`: gen-0 tasks, real local evidence `>= 24`, `P(>=300s) >= 0.65`, `prior + 1` up to bound `2`, never lowering priors, never altering wake effort) may graduate through `MemoriaRolloutConfig`.
- Other policies — two-sided `trial`, `rework-trial`, `adaptive-trial`, `start_taper`, `partner`, and `dispatch` — are rejected by `MemoriaRolloutConfig.Validate()` and require separately defined interventions and trials. **Do not graduate by association.**
- Each rollout is bound to the exact frozen protocol receipt (`protocol_id`, `protocol_digest`, `policy_digest`, `host_cohort`, `binary_cohort`, `model_catalog_digest`, `starter_mode`, `starter_bundle_sha256`). An earlier result never qualifies a different policy, starter mode/bundle, model catalog, binary cohort, or host cohort.

---

## 2. Pre-Rollout Prerequisites (D1 + D2 + Independent Review)

Before creating a rollout config (`decisions.NewMemoriaRolloutFromD2Report`), all of the following must hold:

1. **D1 `TargetSampleSize` unit (roots, not pairs):**
   - `Store.AssignForProtocol` (`internal/cogitamus/experience/trial_protocol.go`) enforces `len(rows) >= TargetSampleSize` in **roots** (2 consecutive roots = 1 randomized pair; the default `100` is 50 pairs, which D2 labels `pilot_only`).
   - Confirmatory runs **must** freeze an **even `TargetSampleSize >= 200`** (`>= 100` pairs; increase further when the historical pilot shows more pairs are needed for 80% power on a 5% primary reduction).
2. **Pre-freeze sign-off workflow (`SignedAtUnix <= FrozenAtUnix`):**
   - D2 requires an independent pre-start `TrialSignOff` covering cohort, budget, meter coverage, frozen analysis, and a non-empty `cost_source` (not `unspecified`, `unknown`, or `none`), with `signed_at_unix <= frozen_at_unix` (and `<= earliest_root_started_unix`).
   - `ProtocolSpec.CanonicalDigest()` intentionally **excludes** `FrozenAtUnix`, so compute the digest of the planned `ProtocolSpec` and collect the independent sign-off **before** calling `EnsureProtocol` (freezing the protocol). Do **not** backdate `signed_at_unix`.
   - *Operational note:* `dag-ctl exp memoria-trial` evaluates already-frozen protocols and does not currently expose a pre-freeze digest-preview subcommand; generate the preview digest using the frozen `ProtocolSpec` struct before enabling enrollment.
3. **Frozen D2 evaluation (`eligible_for_review`):**
   - Run `dag-ctl exp memoria-trial --data-dir "$DATA_DIR" --protocol "$PROTOCOL_ID" --sign-off "$SIGNOFF_JSON" --protocol-digest "$PROTOCOL_DIGEST" --cost-source "$COST_SOURCE"` (omitting `--protocol` reads legacy `memoria-start-v1` only).
   - Do **not** pass a custom `--seed` or non-`5000` `--resamples`; either marks `frozen_analysis: false` (`nonfrozen_analysis`) and blocks `eligible_for_review`. `--as-of` must not be in the future.
   - Require `verdict: "eligible_for_review"`, `eligible_for_review: true`, `fixture_only: false`, `pilot_only: false`, `frozen_analysis: true`, and `ParseTrialEvaluationReportJSON` passing with matching `report_sha256` and signed `cost_source`.
4. **Independent review & separate approved change:**
   - Record an independent `MemoriaRolloutReview` (`independent: true`, `reviewer`, `review_ref`, `approved_at_unix`, matching `cost_source`). `NewMemoriaRolloutFromD2Report` always returns `stage: "off"`, `enabled: false`.
5. **Known D1/D2 residual notes to review before approval:**
   - `trialOutcome` (`internal/swarm/memoria_trial.go`) omits `Generation == 0` tasks (unclaimed/never-started tasks); confirm this matches your cohort's definition of "all eligible tasks" before treating a run as conclusive (for example, a root failing after 1 of 10 planned tasks may report first-pass `1.0`).
   - A child swarm that never recorded a terminal outcome is absent from `Members` and therefore not visible to outcome coverage.
   - `exposure.*.unknown` is reported without blocking promotion (D1 sets `duration_eval_unknown` on gen-1 tasks skipped by start taper, such as strictly pinned workers). `coverage.missing_board_roots > 0` blocks promotion.
   - `TrialSignOff` uses digest binding (`protocol_digest`, `sign_off.digest_sha256`) rather than cryptographic signatures (no real signing keys are used in offline engineering/D2 flows); authenticity depends on operator file custody and the review trail.

---

## 3. Configuration, Precedence & `NECTERE_STARTER_MEMORIA=off`

| Variable | Effect |
| :--- | :--- |
| `NECTERE_COGITAMUS_MEMORIA` | **Highest precedence.** Any non-empty explicit value (`forecast`, `off`, `assist`, `trial`, `rework-trial`, `adaptive-trial`, `duration-up-trial`) overrides `NECTERE_COGITAMUS_MEMORIA_ROLLOUT_CONFIG` completely. When unset and no valid opt-in rollout config is loaded, the daemon runs strictly in `forecast`. |
| `NECTERE_COGITAMUS_MEMORIA_ROLLOUT_CONFIG` | Optional path to a regular JSON file (`<= 1 MiB`, no symlinks, no duplicate keys, no unknown fields, no trailing tokens) containing a validated `MemoriaRolloutConfig`. If unset, missing, malformed, unapproved, or rolled back, the daemon fails closed to `forecast`. |
| `NECTERE_STARTER_MEMORIA` | Controls **Starter Memoria priors only** (`active`/`shadow`/`off`). Setting `NECTERE_STARTER_MEMORIA=off` disables the starter prior **only** — it does **not** disable local routing memory (`forecast`, local observation learning via `rememberCompleted`, or pinned local forecasts). |

**Interaction between `NECTERE_STARTER_MEMORIA=off` and an active rollout:**
- If a rollout was qualified with `starter_mode: "active"`, setting `NECTERE_STARTER_MEMORIA=off` also causes the rollout gate to fail closed to `forecast` (`starter_mode_mismatch`) rather than running an untested combination, while local observation learning and pinned local forecasts remain active.
- To disable **all** duration routing memory on a daemon (including local observations), set `NECTERE_COGITAMUS_MEMORIA=off`.

---

## 4. Canary Stages, Bucketing & Transition Floors

Bucketing is stable, root-scoped, and monotonic over `[0, 100)` via `decisions.HashExperimentBucket` using `memoria-rollout:<protocol_id>:<protocol_digest>` (or explicit `bucket_salt`):

| Stage | Treatment Buckets | Matched Holdback Buckets | Baseline (`forecast`) | Entry Requirement |
| :--- | :--- | :--- | :--- | :--- |
| `off` (default) | none | none | all | Initial state (`enabled: false`) |
| `canary_5` | `[0, 5)` | `[95, 100)` (`holdback_pct >= 5`) | `[5, 95)` | Explicit operator ack (`ack_at_unix >= review.approved_at_unix`), no safety fault/guardrail breach |
| `canary_25` | `[0, 25)` | `[75, 100)` (`holdback_pct >= 25`) | `[25, 75)` | Explicit operator ack (`<= now`) + `>= 24h` elapsed + `>= 30` new treated roots + `>= 30` matched holdback roots + complete metrics + no fault/breach |
| `full_100` | `[0, 100)` | none (`holdback_pct: 0`) | none | Same floors as above **plus** `final_approval: true` |
| `rolled_back` | none | none | all | Terminal stop (`enabled: false`); idempotent; cannot advance again |

- Treatment and holdback slices are strictly disjoint (`treat_pct + holdback_pct <= 100`), and roots treated in `canary_5` remain treated in `canary_25` and `full_100`. Holdback executes `forecast` and is monitored continuously until final approval.
- The `24h`, `30` new treated roots, and `30` matched holdback roots thresholds are **monitoring floors, not a replacement for D2**.
- `Validate()` / `ValidateAt(now)` replays the full `transitions` slice from `off` and rejects future-dated review, transition, or rollback timestamps (`> now`); skipping stages, missing operator acknowledgment, zero/under-floor holdback (`< 30`), or hand-editing `stage` fails validation and reverts the daemon to `forecast`.
- **Cohort, starter pin & recheck timing:** Exact match on `host_cohort`, `binary_cohort`, `model_catalog_digest`, `policy_digest`, `starter_mode`, and `starter_bundle_sha256` is computed per swarm ID at root/child registration or restore (both the swarm and its root must match; a child can never enable an out-of-cohort root). When `starter_mode != "off"`, the root's pinned `taskMemory` must satisfy `HasStarter() == true` and `DualPin().StarterBundleSHA256 == starter_bundle_sha256`, and new/restored matches are refused if the starter bundle is expired or stale. Catalog digest, binary/host cohort, starter pin, and starter freshness are checked at registration/restore (not rechecked on every subsequent task claim), while `NECTERE_STARTER_MEMORIA` and the swarm's effective taper policy (`mode`, `start_routing_enabled`, `treatment_pct`) are rechecked live on each `durationPriorLocked` call.
- `local_room_sha256` records the D1 baseline local room digest for provenance; unlike a frozen D1 trial, live local observations continue accumulating normally during rollout.
- Cohort-eligible root assignments are persisted in `$DATA_DIR/memoria/duration/rollout-assignments.json` (mode `0600`, atomic temp+sync+rename, capped at 4 MiB on both read and write) keyed by **SHA-256 of the root ID** — no raw root IDs, task names, prompts, or paths are stored. `MemoriaRolloutStatus()` omits reviewer, operator, and actor names.

### How to Gather Stage Monitoring Metrics (Per Role)

Rollout roots intentionally leave `ls.memoryArm` empty so legacy `memoria-start-v1` and D1 trial ledgers (`finishMemoryTrial`, `annotateTrialLocked` `duration_trial`/`duration_arm` tags) are never polluted. Obtain each field of `MemoriaRolloutStageEvidence` as follows:

1. **Root counts (`new_treated_roots`, `holdback_roots_monitored`):** Query `(*swarm.Manager).MemoriaRolloutStageCounts(stage)` (or offline `swarm.ReadMemoriaRolloutStageCounts(assignPath, rolloutID, protocolDigest, stage)`), and construct the evidence struct with `counts.StageEvidence(elapsedSeconds, metricsComplete, safetyFault, guardrailBreach)`. Never type unverified counts by hand.
2. **Join key:** For each terminal root `SwarmSnapshot` under `$DATA_DIR/swarms/` (same offline history source used by `ReadMemoriaHistory`), compute `sha256(root_swarm_id)` (lowercase 64-hex) and join to `rollout-assignments.json` rows matching `(rollout_id, protocol_digest, stage)`. Wait the full 1-hour horizon before scoring a root as mature.
3. **1h completion, first-pass fraction, and reworks/root:** Compute per joined role (`treatment` vs `holdback`) from each root snapshot using the same rules as D2 / `trialOutcome` (`Status == SwarmStatusCompleted` within 3,600s; `Accepted`, `FirstPass`, and `Reworks` across non-gen-0 tasks; failures/cancellations/open roots do not count as completed within 1h). Subject to the D1/D2 residual notes in Section 2.
4. **Exposure / consultation:** Read `dag-ctl memoria impact --json` (`duration` surface, process-local since daemon start) alongside claim board metadata (`duration_memoria_*`, `starter_memoria_*`).
5. **Metered cost/root:** Join root IDs per role against the exact signed `cost_source` meter outside Nectere on identical units (never model tier or rank; never count missing cost as free).
6. **`metrics_complete` rule:** Set `metrics_complete: true` **only** when every mature treated and holdback root in the stage has resolved completion, first-pass, rework, and metered cost data for the signed `cost_source`, and `holdback_roots_monitored >= 30`. Whenever any source is missing, unjoined, mixed-unit, or still immature, set `metrics_complete: false` (advancement is blocked).

---

## 5. Rollback & Restart Procedure

> **Tooling note:** There is currently **no CLI** subcommand to create, advance, or roll back a rollout config. `NewMemoriaRolloutFromD2Report`, `Advance`, and Option A (`RollbackMemoriaRollout`) below are **Go-only**, and config-file stage changes take effect only after a daemon **restart**.

Trigger rollback immediately on any safety fault, demonstrated guardrail breach, cohort anomaly, or operator decision.

### Option A — In-process rollback (Go-only; persisted across restart)
Call `(*swarm.Manager).RollbackMemoriaRollout(actor, reason, time.Now().UTC(), safetyFault, guardrailBreach)`.
1. Stops all new treatments **immediately** in memory (even if disk persistence returns an error).
2. Atomically rewrites the configured `NECTERE_COGITAMUS_MEMORIA_ROLLOUT_CONFIG` file (rejecting symlinks) with `stage: "rolled_back"` and `enabled: false`, preserving `transitions` and protocol provenance.

### Option B — Operator env/config rollback + restart
1. Set `NECTERE_COGITAMUS_MEMORIA=forecast` (immediate explicit override) **or** unset `NECTERE_COGITAMUS_MEMORIA_ROLLOUT_CONFIG` (or mark `stage: "rolled_back"`, `enabled: false` with a `rollback` object in the config JSON).
2. Restart `dag-runner` cleanly.

### Guaranteed Rollback Invariants
- **Stops new treatments immediately and across restart:** Neither new roots in treated buckets nor new `Generation == 0` task claims on previously treated roots receive duration-prior elevation.
- **Restores `forecast`:** The duration path returns unchanged priors (`skipped/off` in `memoria-impact-v1`), while pinned forecasts and `rememberCompleted` learning remain operational.
- **Preserves history:** Local observations (`ledger.json`, room snapshots), D1/legacy trial ledgers, persisted rollout assignments (`rollout-assignments.json`), and swarm pins (`ls.taskMemory`) are kept untouched.
- **No mid-task disruption:** Running `TaskLease`s, worker assignments, and active member models are never rewritten or forced to switch mid-task.
- **No silent re-enable:** A `rolled_back` config cannot be advanced again; any later attempt requires a new rollout ID/revision and fresh review.

---

## 6. Dry-Run Verification (Synthetic Only)

Do **not** read live operator data (`~/.nectere`), run live trials, or use real signing keys during dry-run checks. From the `nectere` module root:

```sh
GOWORK=off go vet ./internal/decisions/... ./internal/swarm
GOWORK=off go test -race -short -count=1 -run 'TestMemoriaRollout|TestRolloutTransitionPolicy' ./internal/decisions/... ./internal/swarm
```

To verify isolation with D2 evaluation and legacy reporting on temporary synthetic stores:

```sh
GOWORK=off go test -race -short -count=1 -run 'TestD2_|TestExpMemoria' ./internal/cogitamus/experience ./cmd/dag-ctl
```
