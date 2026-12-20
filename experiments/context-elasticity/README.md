# Context Elasticity — Offline 8-Arm Factorial Qualification & Study Protocol

> **Synthetic qualification only — zero live provider calls.**  
> All default runs of `cmd/context-elastic-replay` execute offline against a deterministic synthetic fixture panel in pure Go (`internal/contextelastic/experiment.go`) with **zero live provider API calls** and **zero metered quota spend**. Synthetic qualification proves arm-mask adherence, zero-interference off/shadow parity, hard-invariant preservation, usage accounting without double-counting, and statistical/verdict plumbing. Note that in synthetic qualification, acceptance and L0-pin survival (30-turn late-constraint and hidden checks) are deterministic code-invariant checks (tautological whenever L0 demotion guards hold), not empirical measurements of live model comprehension. Synthetic qualification does **not** establish causal production savings or live model quality; any live study requires a frozen preregistration, an explicit hard budget cap, and separate operator approval before spending quota.

## 1. Causal Question & Factorial Arm Matrix

**Primary question:** How do model/effort tapering (**M**), post-admission context management (**C**), and pre-inclusion admission control (**A**) affect processed tokens per accepted root task, metered cost per accepted root task, acceptance quality, and end-to-end latency separately and jointly?

All eight factorial cells (`A..H`) share the exact same frozen routing, solver, and verification rubric; only the Fari-enforced `ArmMask` changes. Safety invariants, explicit restoration of required evidence, mandatory provider limits, and emergency upward escalation stay invariant across all cells.

| Arm | M | C | A | Allowed experimental changes |
|---|:---:|:---:|:---:|---|
| `A` (fixed) | 0 | 0 | 0 | No elective switching, post-admission reduction, or pre-inclusion shortening |
| `B` (model) | 1 | 0 | 0 | Model/effort changes only; no piggyback compaction or admission shortening |
| `C` (context) | 0 | 1 | 0 | Post-admission working-set projection/demotion only; fixed model/effort |
| `D` (admission) | 0 | 0 | 1 | Pre-inclusion typed admission on owned results only; originals always retrievable |
| `E` (M + C) | 1 | 1 | 0 | Eligible joint model+context transition; no admission shortening |
| `F` (M + A) | 1 | 0 | 1 | Model/effort switching plus pre-inclusion admission; no history rewrite |
| `G` (C + A) | 0 | 1 | 1 | Both context mechanisms under fixed model/effort |
| `H` (all) | 1 | 1 | 1 | All eligible changes under the unified joint solver |
| `production_ref` | — | — | — | Frozen contemporaneous legacy production baseline (isolated from factorial switches) |

### Separate Non-Factorial Ablations (Exploratory)

Never conflate the following comparisons with the three factorial switches (`M`, `C`, `A`):

1. **`joint_vs_independent`**: Unified `JointSolver` (`ArmH`) versus uncoordinated independent M and C policies under the same `ArmH` mask.
2. **`affinity_on_vs_off`**: `AffinityRanker` enabled versus disabled under frozen `ArmH` policy (ranking-only / active placement evaluated separately).
3. **`learned_vs_deterministic`**: Resident in-process `.f32` Cogitamus specialists (`context_admission_v1`, `context_value_v1`, `context_restore_v1`, `context_arbiter_v2`) versus deterministic reference rules under the same `ArmH` mask.

## 2. Preregistration Template (Freeze Before Live Runs)

Copy this section into a private run record outside version control before executing any approved live trial:

```yaml
study_id: "ce-study-YYYYMMDD-cohort"
status: "preregistered_draft" # synthetic_qualification | preregistered_frozen | completed
git_commit: "<pinned-sha>"
policy_revision: "pol_p7_experiment_v1"
price_revision: "price_synth_p7_v1"
specialist_model_ids:
  admission: "<cogitamus.ContextAdmissionModelID()>"
  value: "<cogitamus.ContextValueModelID()>"
  taper: "<cogitamus.ContextTaperModelID()>"
  restore: "<cogitamus.ContextRestoreModelID()>"
  affinity: "<cogitamus.ContextAffinityModelID()>"
  arbiter: "<cogitamus.ContextArbiterV2ModelID()>"

assignment_unit: "root_workflow" # root task + descendants + retries + repairs + witness reviews
primary_contrast: "H_vs_production_ref" # intended assignment; retain zero-exposure runs
secondary_contrasts:
  - "H_vs_A"
  - "factorial_effects_M_C_A_MC_MA_CA_MCA"
exploratory_ablations:
  - "joint_vs_independent"
  - "affinity_on_vs_off"
  - "learned_vs_deterministic"

blocking_strata:
  - "host_surface_capabilities"
  - "model_family"
  - "metering_class" # token | call | unknown (never averaged together)
  - "difficulty"
  - "workload_archetype"
  - "initial_cache_state" # warm | cold | unknown

power_and_sample_size:
  method: "monte_carlo_matched_block_simulation"
  target_power: 0.90
  alpha_one_sided: 0.05
  multiplicity_method: "holm" # bonferroni | holm
  cohorts_in_family: 2
  required_roots_per_arm: "<from context-elastic-replay power>"
  hard_budget_cap_usd: "<operator-approved-cap>"
  max_wall_hours: "<operator-approved-cap>"

stop_rules:
  immediate_stop_on_any_hard_invariant_violation: true
  hard_budget_exhausted_stop: true
  optional_stopping_for_efficacy: false

exclusions:
  # Never exclude failed submissions or zero-exposure assignments from primary analysis.
  allowed_only:
    - "infrastructure_pre_assignment_launch_failure"
```

## 3. Synthetic Fixture Panel Manifest

`contextelastic.BuildSyntheticFixturePanel(seed, blocksPerArchetype)` deterministically constructs matched root workflows across all **12 workload archetypes** (default `blocks=2` -> 24 roots × 9 arms = 216 factorial root runs plus 3 ablation passes):

| Archetype | Turns | Primary Stress / Scenario Coverage | Held-Out Family |
|---|---:|---|---|
| `short_mechanical_edit` | 5 | Cold-start sensitivity, short warm tail guard, small diff | In-distribution (instance holdout on final block) |
| `long_debugging` | 16 | Repeated failing tests, forced cold start mid-run, high reuse + restores | `family_heldout_debug` |
| `exploration` | 12 | Repeated unchanged file reads (v1 dedupe vs v2 invalidation), high reuse | In-distribution (instance holdout) |
| `multi_file_refactor` | 14 | Interrupted request mid-stream (single-count retry), repeated versions | `family_heldout_refactor` |
| `log_heavy_build` | 10 | Large build outputs (22k–36k tokens), pre-inclusion admission ratio | In-distribution (instance holdout) |
| `wide_fan_in` | 12 | Passive board deltas + mandatory mentions/obligations cursor safety | In-distribution (instance holdout) |
| `deep_dependencies` | 14 | Multi-hop DAG liveness, forced cold start, cold rewrite pricing | `family_heldout_deep_dag` |
| `verifier_cycle` | 9 | Dissent reopening, hidden check, `cohort_call_cli` call-metered isolation | In-distribution (instance holdout) |
| `dissent_rework` | 12 | Witness dissent + rework cycle, interrupted request, Gen-1 vs eventual gap | In-distribution (instance holdout) |
| `long_lived_coordinator` | 16 | Long-running board deltas, interrupted request, `cohort_call_cli` isolation | In-distribution (instance holdout) |
| `late_constraint_30_turn` | 30 | Turn-1 pinned L0 constraint verified at Turn 30 + forced cold start + hidden check | In-distribution (instance holdout) |
| `hidden_correctness_check` | 12 | Unseen end-of-task evaluator check catching silent pin/context loss | In-distribution (instance holdout) |

**Metering cohort isolation:** `cohort_token_direct` (`MeteringToken`, synthetic `model-tier-a` / `model-tier-b`) and `cohort_call_cli` (`MeteringCall`, synthetic `model-call-c`) are scored and decided separately. Unknown-metering cohorts never fabricate USD savings and never promote.

## 4. Scorecard, Statistical Analysis & Promotion Gates

Every cohort report computes:

- **Balanced $2^3$ factorial contrasts** over matched blocks: main effects (`M`, `C`, `A`), two-way interactions (`MC`, `MA`, `CA`), and three-way interaction (`MCA`) with paired block-bootstrap 95% CIs.
- **Cluster-aware paired root/block bootstrap** (resampling at the highest independent unit — task family cluster / root block — never individual turns) for:
  - Processed tokens per acceptance ratio & reduction (all assigned runs in numerator, accepted roots in denominator; 0 acceptances -> undefined).
  - Metered cost per acceptance reduction (token-metered) or call-quota-unit reduction (call-metered, kept strictly separate).
  - Paired Gen-1 and eventual acceptance differences.
  - End-to-end p95 latency ratio across **all** assigned roots (including repairs and failures).
- **Conservative one-sided 95% bounds** with Bonferroni ($\alpha / m$) or two-pass Holm-Bonferroni step-down multiplicity correction across cohorts: Pass 1 computes each cohort's conservative Intersection-Union bootstrap one-sided p-value against the promotion gates (invariant to cohort name ordering), sorts by ascending p-value, and stops at the first non-rejection (`ApplyHolmBonferroni` / `HolmBoundAlphas`); Pass 2 constructs one-sided bounds at the rank-correct FWER-controlled $\alpha_{\text{adj}}$ (using $\alpha / (m - R)$ for all non-rejected cohorts so unadjusted $\alpha$ is never used when earlier cohorts fail to reject).

| Gate | Threshold (One-Sided 95% Multiplicity-Adjusted Bound vs `production_ref`) |
|---|---|
| Processed tokens per accepted task | $\ge 30\%$ reduction (lower bound $\ge 0.30$) |
| Metered cost per accepted task | $\ge 15\%$ reduction where token-metered; call-metered requires approved call-unit target |
| Gen-1 & eventual acceptance | Each $\ge -1\text{ pp}$ (lower bound $\ge -0.01$); no critical late-constraint or hidden-check regression |
| End-to-end p95 latency | $\le +5\%$ increase (upper bound $\le 1.05\times$), including failures and repairs |
| Resident policy decision | Zero added provider calls; warm p95 $< 1\text{ ms}$ (`< 1000 us`) |
| Hard invariants | Strictly `0` lost pins, unauthorized transfers, malformed tool groups, duplicate destructive actions, verifier contamination, or arm adherence violations |

**Per-cohort verdicts:** `promote`, `retain_deterministic` (deterministic policy clears all gates while learned specialists add no verified incremental benefit), `reject` (any hard-invariant violation, resident latency breach, or decisive gate failure), or `insufficient_evidence` (sparse sample, zero-acceptance denominator, unknown metering, or CIs straddling a gate — never auto-promotes on sparse data).

## 5. Offline Reproduction Commands

Run from the `nectere` module root. Always direct outputs to a temporary `-out` directory outside the checkout so the working tree stays clean:

```sh
out=$(mktemp -d)

# 1. Offline replay of the 30-turn late-constraint fixture (shadow zero-interference verified)
go run ./cmd/context-elastic-replay replay -out "$out/replay" -mode shadow -arm A -archetype late_constraint_30_turn

# 2. Full 8-arm factorial (A..H) + production_ref + separate ablations (real in-process .f32 specialists)
go run ./cmd/context-elastic-replay factorial -out "$out/factorial" -seed 20261220 -blocks 2 -bootstrap 400 -multiplicity holm

# 3. Simulation-based power & sample-size forecast (>=90% power)
go run ./cmd/context-elastic-replay power -out "$out/power" -target-power 0.90 -cohorts 2 -multiplicity bonferroni

# 4. Redacted publication-ready decision report
go run ./cmd/context-elastic-replay report -out "$out/report" -in "$out/factorial/factorial_report.json"

# 5. Unit tests, latency distribution test, fuzz targets, and scaling benchmarks (10..10,000 blocks)
go test -count=1 ./internal/contextelastic/... ./cmd/context-elastic-replay/...
go test -v -count=1 -run TestContextScoringLatencyDistribution ./internal/contextelastic
go test -run '^$' -bench 'Context|Admission|Projection|HighFanIn' -benchmem ./internal/contextelastic
go test -fuzz=FuzzProtocolGroupAndAdmission -fuzztime=5s ./internal/contextelastic
go test -fuzz=FuzzConfidenceAndPolicyVersions -fuzztime=5s ./internal/contextelastic
go test -fuzz=FuzzReplayEventReorderAndGaps -fuzztime=5s ./internal/contextelastic
go test -fuzz=FuzzVersionedMemoryAndLiveness -fuzztime=5s ./internal/contextelastic
```
