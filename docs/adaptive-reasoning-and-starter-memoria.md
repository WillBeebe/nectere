# Adaptive Reasoning Depth, Per-Specialist Starter Memoria & Targeted Cogitos

> [!IMPORTANT]
> **Verified Pre-Release Offline & Runtime Evidence:** Every Fari digest, package contract, control flag, and ablation metric below reflects directly compiled Pure-Go + Fari 2 code verified on host (`GOCACHE=/tmp/nectere-ar-gocache-$USER`, seed `20261222`, `5,000`-resample root-clustered paired bootstraps, `0` extra LLM/provider calls, `0` internal leaks).

---

## 1. Architecture Overview (Three Pillars)

### Pillar 1 — Adaptive Reasoning Depth (`internal/turnloop/{contract,collective,runtime,evidence}`, `internal/swarm`, `internal/server`)
- **Propose -> Challenge -> Single Commit (`collective.NewDeliberativeEvaluator`):**
  - **Pass 1 (Propose):** Runs the deterministic + local linear `CogitamusEvaluator.Evaluate` baseline cleanly. Healthy turns and empty non-turn `PhaseCapacityRelease` wakes settle immediately in **`Depth=1`** with **`0` `EligibilityProber` calls**.
  - **Pass 2 (Challenge, `Depth<=2` live):** Gated by compiled Fari 2 rules (`deliberation_trigger`, `deliberation_stop` in [`internal/turnloop/contract/deliberation.fari`](../internal/turnloop/contract/deliberation.fari)). Invoked ONLY on suspect wake targets (prior `ZeroClaimNoOp` tracked by `(SwarmID, PlanHead, TaskGenerations)` in `FrontierIndex`), suspect eligibility hints (`ProbeAllWakes`), or masked explicit `BlockerOverlay` observations (`cogito.BlockerPermission` / `BlockerQuota`).
  - **Eligibility Probing & Zero-Claim Wake Fix:** `TurnLoopController` implements `contract.EligibilityProber` read-only over both `workers` and `reviewers-main`. When zero workers/reviewers can claim (`ZeroClaimNoOp=true`, `ActualClaimedCount=0`), `execWakeOrAssign` / `execStartVerification` return typed `contract.PairRejection` reasons (`race_won_elsewhere`, `no_idle_worker`, `role_mismatch`, `prefix_mismatch`, `agent_mismatch`, `path_conflict`, `quota_blocked`, `pin_protected`, `dependency_unmet`, `capability_mismatch`, `unknown`) and **do not bump `workforceRev`**.
  - **Scoped Progress & BlockerOverlay:** `AssessScopedCoverage` + Fari `scoped_progress_status` attach `BlockerOverlay` onto `DimensionDisposition` while strictly preserving `DispositionUnknown` whenever coverage gaps exist.
  - **Bounded Offline Multi-Candidate Search (`OfflineSearch=true`):** Explores up to `MaxOfflineDeliberationDepth = 10` distinct candidates and halts immediately on repeated candidate digest hashes (`stop_repeated_candidate`), budget, deadline, or invariance violations (`HasUnknown()` clearing rejected).
  - **Single Commit & Telemetry Separation:** Commits ONCE per turn to SQLite WAL (`runtime.Service`); `ServiceStats.DeliberationPasses` stays strictly separate from `ServiceStats.StaleRebases`. Redacted `Deliberation`, `BlockerOverlay`, `ZeroClaimNoOp`, and `StarterMemoria` surfaces project into `internal/server/decision_cards.go`.

### Pillar 2 — Per-Specialist Signed Starter Memoria (`internal/cogitamus/startermemoria`, `internal/cogitamus/experience`, `internal/turnloop/bootstrap`)
- **Signed Replaceable Bundle (`SchemaVersion = "nectere/starter-memoria/v1"`):** Covers four specialists aligned with runtime/rework grids: `duration` (`[9][3]`), `rework_risk` (`[12][2]`), `eligibility_wake` (`[8][2]`), and `taper_cache` (`[16][2]`). Embedded baseline `starter_bundle_v1.json` is SHA-256 self-pinned (`EmbeddedBundleSHA256 = 473eef5584e2eee81b0f00ba6a9b0a43877cc61df8b9e6d5fb030dc4cc80c8d9`); replacements require explicit `TrustAnchor` pinned SHA-256 digests or Ed25519 signature verification (`ParseStarterBundle`).
- **Fail-Closed Fari 2 Gate (`starter_advisory_gate`) & Decay:**
  - Abstains cleanly (`UsedStarter=false`, `EffectivePriorWeight=0`, `AdvisoryMode="abstain"`) on all six fail-closed conditions: `digest_mismatch`, `schema_mismatch`, `env_mismatch`, `expired_or_stale`, `tied_posterior`, `untrusted_source`, while keeping pure local empirical forecasts intact via `experience.LoadWithStarter`.
  - Bounded prior weight (`w` clamped `[1..24]`, default `12.0`) undergoes local takeover decay `w / (w + n_local)` AND exponential `KL/TV` shift-guard damping when observed local outcomes diverge from the starter prior.
  - **Strict `Evidence >= 24` Separation:** `LocalEvidenceCount = floor(sum(localCounts))` counts **only real local observations** — starter pseudo-count weight NEVER unlocks `Evidence >= 24` gating prematurely (e.g., `23.999` real local counts yields `LocalEvidenceCount = 23`, `MeetsMinEvidence(24) = false`).

### Pillar 3 — Targeted Cogitos & Exposure-Graded Training (`internal/cogitamus/{rework,critic,training}`, `internal/swarm/task_report.go`)
- **Rework Predictor v2 (`internal/cogitamus/rework`):** Generalizes to arbitrary pre-claim `TaskBriefFeatures` (`17` features + Fari `v2_policy.fari` routing `normal`, `checklist`, `checklist_and_effort`), separating lightweight verification checklists (`[4200, 6800)` bps or `CanRaiseEffort=false`) from higher effort recommendations (`>= 6800` bps with `CanRaiseEffort=true`), and safely isolating invalid `StarterPrior` inputs (`PriorAbstained=true`). Preserves v1 (`Predict`/`weights.json`) unchanged.
- **Evidence Critic (`internal/cogitamus/critic`, wired live in [`internal/swarm/task_report.go`](../internal/swarm/task_report.go)):**
  - Strictly read-only, **zero-LLM** advisory panel (`StagePreSubmission` before `CommitReport` in `ReportWork`, reused at `onTurnLoopWorkReported` without overwriting).
  - Parses acceptance criteria clauses against primary artifacts, additional/staged slots, `streaming_report`, `child_rollup:*`, and signed BuildBroker `verify_receipt` digests with **single-receipt atomicity** (rejecting non-race `go test` on `-race` clauses and rejecting non-executing `-list` / `-count=0` / `-n` / `-c` invocations).
  - Uses conditional 2-of-3 panel voting (Checklist baseline + Calibrated learned primary head; invokes TieBreaker 3rd reader **only on material disagreement**), saving reader calls relative to always-3 panels.
  - Hard authority bounds: `CanAcceptTask == false`, `CanReplaceWitness == false`, `UsedLLM == false`; held-out answers fail closed to `VerdictAbstain` with `0` reader calls; surfaces advisories on `LastEvidenceCriticAdvisory` and `work_reported` board `Meta` without blocking or auto-accepting tasks.
- **Clean Exposure-Graded Training & Root-Clustered Bootstrap (`internal/cogitamus/training`, `internal/cogitamus/cmd/train-targeted-cogitos`):**
  - Enforces strict causal separation (`Proposal -> Arbitration -> ActualExposure -> IndependentOutcome`), rejects hindsight self-credit (`ErrHindsightSelfCredit`) and duplicate task grades (`ErrDuplicateTaskGrade`), separates infra retries from true witness defects via Fari `TrainingPolicyRetryDefectClassify`, and evaluates models with deterministic `5,000`-resample root-clustered paired bootstrap.

---

## 2. Environment Controls, CLI Tools & Compiled Policy Pins

| Control / CLI | Purpose | Default / Valid Values |
|---|---|---|
| `NECTERE_TURNLOOP_DISABLE_DELIBERATION` | Disable adaptive Pass-2 Challenge (reverts to 1-pass `Propose` only) | unset/`0` (enabled) \| `1`/`true` (1-pass only) |
| `NECTERE_STARTER_MEMORIA` | Toggle Pillar 2 Starter Memoria advisor & `PinWithStarter` | unset/`1` (enabled in bootstrap/swarm) \| `0` (disabled; strict fail-closed on invalid values) |
| `go run ./cmd/adaptive-reasoning-replay` | Zero-SQLite, zero-LLM offline paired ablation & invariant verifier | `--format markdown\|json`, `--ablation all\|depth\|starter\|cogitos\|invariants`, `--resamples 5000`, `--seed 20261222`, `--out <path>` |
| `go run ./internal/cogitamus/cmd/train-targeted-cogitos` | Bit-for-bit reproducible trainer & verifier for Rework v2, Critic panel, and Starter tables | `--verify` (read-only byte verification against embedded `targeted_cogitos_v1.json`) \| `--dataset <path> --verify --target <path>` |

- **Verified Fari 2 & Embedded Artifact Digests (`cmd/adaptive-reasoning-replay`):**
  - `contract/deliberation.fari`: `fbae50c431682e5d0b8bc9387c7eca175215ed58cce3bab698449590c4f7ce9b` (`PolicySourceSHA256()` v1 untouched)
  - `startermemoria/policy.fari` / `starter_bundle_v1.json`: `03322000c665ff2c959a70152d9f6ee3a8f0b5ae3a174762c2b3496cf85ca72c` / `473eef5584e2eee81b0f00ba6a9b0a43877cc61df8b9e6d5fb030dc4cc80c8d9`
  - `rework/v2_policy.fari` / `weights_v2.json`: `50ebb48ea36e412b78deb76202f9015be1495edd62ef73bbb41c58c338f832f4` / `1ed38c3b79a1024845080af43fb15958ca5931b1db702c00c44dc0c0d7a2f5d8`
  - `critic/critic.fari` / `weights.json`: `13a624411a7bf4e3961707e8b9604f3a42ac564e894bdbd31002def733950afb` / `432b4478dd703c2cb46b81cbed64094c71ad350f046947f7b1100c8967e2c44a`
  - `training/policy.fari` / `targeted_cogitos_v1.json`: `a0df2d432e73cffd9f6fdeca6d7a46c12b86bd2c058044f5f4c095f3956ce467` / `04e71b05a5066041c600067157e4bfae9841adb18a096f0ac0fda6ea390262f6`

---

## 3. Offline Paired Ablation Measurements (`go run ./cmd/adaptive-reasoning-replay --resamples 5000`)

Executed deterministically (`Seed=20261222`, `BootstrapResamples=5000`, `ExtraProviderCalls=0`, `0` SQLite/cgo imports):

### 3.1 Ablation A — Depth vs Width (`internal/turnloop/collective`)

| Arm | Turns | Passes | Probes (Healthy / EmptyRel) | Zero-Claim Resolved / Wasted | Masked Blockers Resolved | Hash Halts | p50 / p95 (ms) | Status |
|---|---:|---:|---|---:|---:|---:|---:|:---:|
| `1_pass` | 30 | 30 | 0 (`0 / 0`) | `0 / 15` | 0 | 0 | `0.206 / 0.888` | PASS |
| `2_parallel` | 30 | 60 | 30 (`5 / 5`) | `0 / 15` | 0 | 0 | `0.367 / 1.869` | PASS |
| `2_sequential_propose_challenge` | 30 | 50 | 15 (`0 / 0`) | `15 / 0` | 5 | 0 | `0.244 / 0.780` | PASS |
| `10_distinct_offline_explore` | 3 | 16 | 0 (`0 / 0`) | `0 / 0` | 0 | 1 | `0.467 / 0.753` | PASS |

Sequential `2_sequential_propose_challenge` eliminates all `15` wasted zero-claim wakes and resolves all `5` masked blockers while spending **`0` probes** on healthy and empty `PhaseCapacityRelease` turns (cutting `50%` of total probe calls and lowering `p95` latency relative to `2_parallel`). `10_distinct_offline_explore` strictly enforces the depth-10 ceiling, halts immediately on repeated candidate hashes (`Depth=4`), and rejects candidates that weaken `HasUnknown()`.

### 3.2 Ablation B — Per-Specialist Starter Memoria (`internal/cogitamus/startermemoria` & `experience`)

| Arm | Tasks | Cold LogLoss | Cold Brier | Cold Dur Acc | Mid (`n=6`) LogLoss | Shifted (`n=48`) LogLoss | ShiftGuard (`n=48`) | Takeover (`n=48`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `cold` | 252 | `1.0986` | `0.6667` | `0.369` | `0.9730` | `0.5482` | `1.000` | `0.000` |
| `global` | 252 | `1.1108` | `0.6743` | `0.290` | `1.0240` | `0.5854` | `1.000` | `0.200` |
| `recent_local` | 252 | `1.0986` | `0.6667` | `0.369` | `0.9639` | `0.5454` | `1.000` | `0.000` |
| `count_starter` | 252 | `2.3279` | `0.6135` | `0.476` | `0.9624` | `0.5462` | `0.324` | `0.061` |
| `trained_starter` | 252 | **`0.9487`** | **`0.5667`** | **`0.540`** | **`0.9474`** | `0.5459` | **`0.259`** | **`0.055`** |

- **5,000-Resample Root-Clustered Paired Bootstrap (`trained_starter` Duration Cold LogLoss):** vs `cold` delta = `-0.1499` (95% CI `[-0.1992, -0.0977]`, `p=0`); vs `global` delta = `-0.1620` (95% CI `[-0.2161, -0.1067]`, `p=0`); vs `recent_local` delta = `-0.1499` (`p=0`); vs `count_starter` delta = `-1.3792`.
- **Fail-Closed Negative Controls:** `swapped_compat_env` -> `env_mismatch`, `stale_expired_bundle` -> `expired_or_stale`, `tampered_digest_and_sig` -> `digest_mismatch`, `untrusted_unsigned_replacement` -> `untrusted_source`, and `experience_pin_mismatch_fallback` -> `digest_mismatch`; all return `used=false`, `abstained=true`, `EffectivePriorWeight=0`, with pure local fallback preserved and `Evidence>=24` strictly isolated (`LocalEvidenceAt23.999 == 23`).

### 3.3 Ablation C — Evaluated Policy Replay: Rework v2 & Evidence Critic (`internal/cogitamus/{rework,critic,training}`)

> [!NOTE]
> All Ablation C scores below are **Evaluated Policy Replay** measurements bootstrapped directly (`5,000` root-clustered resamples) from actual `rework.PredictV2WithModel` and `critic.Panel.Evaluate` outputs on matched held-out multi-root replay cohorts. Trainer out-of-fold (`train-targeted-cogitos`) reference metrics are listed separately in Section 3.4.

- **Rework Predictor v2 Boundary & Effort Gating (`PredictV2WithModel`):** Routes read-only `trivial` -> `normal` (`1`), moderate risk (`[4200, 6800)` bps) & `CanRaiseEffort=false` high-risk -> `checklist` (`2`), eligible high-risk -> `checklist_and_effort` (`1`), and isolates invalid `StarterPrior` (`PriorAbstained=true`, core probability intact). Across the held-out `192`-task / `24`-root replay cohort (`normal=72`, `checklist=60`, `checklist_and_effort=60`), `CanRaiseEffort=false` cleanly caps all `60` high-risk effort escalations to `checklist`.
- **Rework v2 Evaluated Replay Bootstrap (`192` tasks / `24` roots, `5,000` resamples):** Base-Rate LogLoss = `0.6927` -> Rework v2 LogLoss = `0.4567` (Brier = `0.1444`, ECE = `0.0633`, Acc = `0.807`); paired LogLoss delta = `-0.2359` (95% CI `[-0.3073, -0.1582]`, `p=0`), Brier delta = `-0.1054` (`[-0.1303, -0.0785]`, `p=0`).
- **Evidence Critic Evaluated Replay Panel (`144` submissions / `24` roots, `5,000` resamples):** Conditional 2-of-3 panel achieves `0.965` accuracy (`LogLoss = 0.2140`, `Brier = 0.0489`) using `408` reader calls (`120` 3rd-reader invocations vs `432` always-3 control, saving `24` calls), matching `always_3_control` (`0.965` Acc) while outperforming `checklist_only` (`0.812` Acc, `LogLoss = 1.6791`) on disputed multi-signal submissions (`learned_only` Acc = `0.965`, `LogLoss = 0.2200`).
  - **Paired vs Base-Rate (`5,000` resamples):** LogLoss delta = `-0.4359` (`[-0.4798, -0.3829]`, `p=0`), Brier delta = `-0.1798`, Accuracy delta = `+0.3194`.
  - **Paired vs Checklist-Only (`5,000` resamples):** LogLoss delta = `-1.4651` (`[-1.6343, -1.2744]`, `p=0`), Accuracy delta = `+0.1528`.
  - All `144` evaluations assert `CanAcceptTask=false`, `CanReplaceWitness=false`, `UsedLLM=false`, single-receipt `-race`/`-list` atomicity, and held-out `VerdictAbstain` (`0` reader calls).

### 3.4 Exposure-Graded Trainer Out-of-Fold Reference (`internal/cogitamus/cmd/train-targeted-cogitos`)
Independent out-of-fold cross-validation reference metrics from deterministic training artifact `b16fccea05c3` (`5,000` root-clustered resamples on clean training splits; kept separate from Section 3.3 runtime replay):
- **Rework v2 Trainer OOF (`249` tasks / `36` roots):** LogLoss delta = `-0.4233`, Brier delta = `-0.1678`.
- **Evidence Critic Trainer OOF (`240` submissions / `36` roots):** LogLoss delta = `-0.3685`, Accuracy delta = `+0.2778`.

### 3.5 Ablation D — Zero-Interference, Authority & 0-Duplicate Invariants
- Pure-Go suite ([`internal/turnloop/replay/ablation/invariants.go`](../internal/turnloop/replay/ablation/invariants.go)) plus SQLite WAL runtime conformance ([`internal/turnloop/replay/adaptive_deliberation_test.go`](../internal/turnloop/replay/adaptive_deliberation_test.go)) verify: `skip_no_probe` non-veto when `Prober==nil`, `HasUnknown` & `PinProtected` preservation, `AuditAllPublicViews() == nil`, `FrontierIndex` & `runtime.Service` SQLite WAL idempotency across pre-commit interruptions and duplicate event deliveries with **0 duplicate actuator dispatches**, and zero SQLite / `database/sql` / `unsafe` imports in `cmd/adaptive-reasoning-replay`.

---

## 4. Operator Cookbook — Fari Cogito Overlay, Private Signed Weights & Hot-Reload (Option B)

Option B lets operators keep embedded public Cogito baselines clean and reproducible while training, signing, pinning, and hot-reloading site-local private weight overlays (`nectere/cogito-overlay/v1`) governed by Fari 2 policy knobs (`internal/modeltaper/policy` -> `internal/decisions`).

### 4.1 Generate an Ed25519 Signing Key (`--keygen`)

```bash
go run ./internal/cogitamus/cmd/train-targeted-cogitos \
  --keygen ~/.config/nectere/keys/cogito.key \
  --key-id local-ops-v1
```

- Writes the Ed25519 private key with `0600` permissions and **never** prints private key bytes.
- Prints the 64-hex public key, `key_id`, and a ready-to-paste Fari trust-anchor snippet.

### 4.2 Configure Fari Overlay Controls & Environment Precedence

Fari `default` taper parameters (`internal/modeltaper/policy`, configured in `~/.config/nectere/model-tapers/bundle.json` or `NECTERE_MODEL_TAPERS`) control modes, bounded thresholds, and trust anchors:

| Parameter / Knob | Valid Values / Bounds | Default | Environment Override (Highest Precedence) |
|---|---|---|---|
| `deliberation_mode` | `active` \| `shadow` \| `off` | `active` | `NECTERE_TURNLOOP_DISABLE_DELIBERATION` (`1`/`true` -> `off`, `0`/`false` -> `active`) |
| `starter_memoria_mode` | `active` \| `shadow` \| `off` | `active` | `NECTERE_STARTER_MEMORIA` (`active` \| `shadow` \| `off` \| boolean `1`/`0`) |
| `rework_v2_mode` | `active` \| `shadow` \| `off` | `active` | `NECTERE_REWORK_V2_MODE` (`active` \| `shadow` \| `off`) |
| `evidence_critic_mode` | `active` \| `shadow` \| `off` | `active` | `NECTERE_EVIDENCE_CRITIC_MODE` (`active` \| `shadow` \| `off`) |
| `starter_prior_weight` | `[1..24]` | `12` | — |
| `rework_v2_checklist_bps` | `[500..9000]` | `4200` | — |
| `rework_v2_effort_bps` | `[1000..9500]`, `> checklist_bps` | `6800` | — |
| `critic_check_bps` | `[500..9000]` | `4500` | — |
| `max_deliberation_depth` | `[1..2]` | `2` | — |
| `cogito_trust_pubkey_hex` | `""` or 64-hex Ed25519 pubkey | `""` | `NECTERE_COGITO_TRUST_PUBKEY` |
| `cogito_trust_key_id` | `""` or safe slug (`<=96` chars) | `""` | `NECTERE_COGITO_TRUST_KEY_ID` |
| `cogito_overlay_pin_sha256` | `""` or 64-hex SHA-256 digest | `""` | `NECTERE_COGITO_OVERLAY_PIN_SHA256` |

Overlay file path discovery (`overlay.DefaultPath()`):
1. `NECTERE_COGITO_OVERLAY` (`"builtin"` forces embedded baselines; a directory path appends `bundle.json`).
2. Sibling `<parent-of-NECTERE_MODEL_TAPERS>/cogitos/bundle.json` when `NECTERE_MODEL_TAPERS` is set.
3. `~/.config/nectere/cogitos/bundle.json`.

> [!IMPORTANT]
> **Fail-Closed Trust & Precedence:** Non-empty environment variables always override Fari parameters. Any malformed mode env fails closed to `off`; any malformed trust anchor or invalid Fari taper overlay causes `decisions.LoadCogitoConfig()` and `decisions.CogitoTrustAnchors()` to reject private overlays and fall back strictly to embedded public baselines (`overlay.BuiltinCatalog()`).

### 4.3 Train, Gate, Sign, and Verify Private Overlays (`--from-data-dir`)

```bash
go run ./internal/cogitamus/cmd/train-targeted-cogitos \
  --from-data-dir ~/.local/share/nectere \
  --sign-key ~/.config/nectere/keys/cogito.key \
  --key-id local-ops-v1 \
  --expires-days 30 \
  --emit-overlay ~/.config/nectere/cogitos/bundle.json \
  --apply-history
```

1. **Anonymized Pure-Go Extraction (`internal/cogitamus/training/extract_local.go`):** Reads local `events/events.jsonl`, `memoria/task-elapsed-v1/`, and `runs/*.json` with salted SHA-256 opaque IDs, symlink checks, bounded reads, and zero SQLite dependencies.
2. **Anti-Regression Promotion Gate (`EvaluatePromotion`):** Requires sufficient observed roots/tasks (`>= 10` roots, `>= 30` tasks default), `>= 1000` bootstrap resamples, LogLoss 95% CI strictly `< 0`, and zero Brier regression before admitting promoted weights (pass `--allow-baseline-export` for shadow/baseline verification bundles when local sample volume is below threshold).
3. **Offline Verification (`--verify-overlay`):**

```bash
go run ./internal/cogitamus/cmd/train-targeted-cogitos \
  --verify-overlay ~/.config/nectere/cogitos/bundle.json \
  --trust-pubkey <64-hex-pubkey> \
  --pin-sha256 <64-hex-bundle-sha256>
```

### 4.4 Hot-Reload (`SIGHUP` / HTTP API), Rollback, and Redacted Status

- **Process `SIGHUP` (`cmd/dag-runner`):** Startup and `SIGHUP` atomically reload `modeltaper.Reload("")` first (refreshing Fari modes, thresholds, and trust anchors) followed immediately by `overlay.Reload("", opts...)` without restarting the daemon:
  ```bash
  kill -HUP $(pgrep -x dag-runner)
  ```
- **Authenticated HTTP API (`internal/server`):** Mirrors the `/api/telemetry/{tapers,guides}/*` control plane and passes strict `evidence.AuditPublicPayload` redaction (zero host filesystem paths, secrets, or raw public key hex):
  - `GET /api/cogito-overlay/status` — active redacted `cogito_overlay` state (`source`, `bundle_version`, `key_id`, `*_sha256` digests, active Fari modes/thresholds, `trust_key_configured`, `overlay_pin_configured`, `forced_builtin`, `config_valid`). Also embedded as `cogito_overlay` inside `GET /api/telemetry/optimizer/status` and `GET /api/swarms/{id}/decision-cards`.
  - `GET /api/cogito-overlay/history` — verifies hash-chained `overlay-history.jsonl` and returns sanitized `SnapshotEntry` records.
  - `POST /api/cogito-overlay/reload` — atomically reloads `modeltaper` and verified `cogito_overlay`; accepts optional `{"force_builtin": true|false}`.
  - `POST /api/cogito-overlay/rollback` — rolls back to a prior verified `seq` (`{"seq": 1, "actor": "...", "reason": "..."}`) validated against active trust anchors.
- **Emergency Builtin Kill-Switch:** For a live no-restart override, call `POST /api/cogito-overlay/reload` with `{"force_builtin": true}` (or edit/remove the on-disk overlay file under `~/.config/nectere/cogitos/bundle.json` or `~/.config/nectere/model-tapers/bundle.json` before sending `SIGHUP`); for an environment-pinned override across restarts, set `NECTERE_COGITO_OVERLAY=builtin` and restart `dag-runner`.

