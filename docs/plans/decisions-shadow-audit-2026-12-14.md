# Decisions API Shadow Audit (2026-12-14)

| Field | Value |
| --- | --- |
| Snapshot time | `2026-12-14T03:00Z` (read-only snapshot of `jev_shadow.db`) |
| Audited revision | `a3788b6` (`main`, includes Comlink start-taper commit `4cf01b2`) |
| Sample totals | 3,505 observations, 3,399 outcomes (3,164 joined), 1 taper trial |
| Corpus split | 2,863 from 6 full/saturation stress swarms (up to 420x), 145 `replay-*`, 497 live non-stress (`jev-*`) |
| Headline call | Do not promote any additional hook to auto-actuation yet. |

Note on hygiene: this document omits host names, home paths, overlay files, model codenames, individual swarm IDs, and swarm titles.

## Summary Verdict

Three hooks are already enabled by default in `DefaultConfig`, while the rest remain shadow-only or unexercised. Once the 6 synthetic full/saturation stress swarms and 145 offline replay rows are excluded, **no hook cleanly outperforms its heuristic baseline** on labeled live tasks:

- **`cost_router`** is already active synchronously on untagged tasks (upward-only above the concurrency floor), but lags its baseline on real labeled tasks (`36.8%` vs. `47.4%`) and leans toward under-tiering. Keep it scoped to untagged tasks; do not allow downgrades yet.
- **`dag_reflex`** is already active as an async coordinator advisory (`conf >= 0.70`), not auto-mutating. Keep it advisory-only; there are only 2 labeled real graph-edit advisory triggers (`1/2` exact).
- **`dissent_triage`** is already active as an async coordinator advisory (`conf >= 0.50`), not auto-mutating. It is the weakest live hook (`43.6%` vs. `48.7%` real; `6.9%` in stress swarms) and sends routine `rework` advisories on one of its two code paths. Do not promote; tighten or move back to shadow-only until calibrated.
- **`plan_lint`** is shadow-only with no actuation wiring. Its raw lead (`63.4%` vs. `39.6%`) is an artifact of a hardcoded `"true"` baseline and `95.0%` `"false"` predictions (barely above a constant-`"false"` `60.4%` majority guess, and behind the baseline in the latest slice since `2026-12-13T21:10Z`). Fix outcome labeling before adding advisories.
- **`wake_router`** has only 3 live non-stress observations (the other 36 are replays) and no actuation wiring.
- **`task_start_router`, `model_taper`, `ask_question`, `goal_gate`, `perm_triage`, and `branch_prune`** have 0 observations.

## Current Wiring in `a3788b6`

When the Decisions runner is enabled via the active model profile (`decisions_default_mode`) or `NECTERE_JEV_MODE` / `NECTERE_DECISIONS_MODE`, `DefaultConfig` in [runner.go](../../internal/decisions/runner.go#L59-L80) populates `ActiveHooks` with `[cost_router, dag_reflex, dissent_triage]` (overridable via `NECTERE_JEV_ACTIVE_HOOKS` / `NECTERE_DECISIONS_ACTIVE_HOOKS`, [runner.go](../../internal/decisions/runner.go#L163-L178)).

| Hook | Default state | Threshold / timeout | Code path | Effect |
| --- | --- | --- | --- | --- |
| `cost_router` | Active | `1500ms` sync, fail-open ([types.go](../../internal/decisions/types.go#L38)) | `evaluateCreateTaskCostTiers` ([task_declaration.go](../../internal/swarm/task_declaration.go#L94-L135), `:166`, `:273-282`) -> `EvaluateCostTier` ([decisions_bridge.go](../../internal/swarm/decisions_bridge.go#L217-L298)) | Runs only when `req.CostTier` is empty; fills empty tier or raises rank above the `complex` concurrency heuristic. Explicit tiers stay untouched. |
| `dag_reflex` | Active (advisory) | `DefaultDAGReflexMinConf = 0.70` ([types.go](../../internal/decisions/types.go#L42)) | `TriggerDAGReflexAsync` ([decisions_bridge.go](../../internal/swarm/decisions_bridge.go#L304-L382)) and `handleDAGReflexAdvisory` ([jev_hooks.go](../../internal/swarm/jev_hooks.go#L357-L382)) | Async `@coordinator [decision:dag_reflex]` board post for non-`none` actions; no automatic DAG mutation. |
| `dissent_triage` | Active (advisory) | `DefaultDissentRejectMinConf = 0.50` ([types.go](../../internal/decisions/types.go#L44)) | `TriggerDissentTriageAsync` ([decisions_bridge.go](../../internal/swarm/decisions_bridge.go#L391-L475)) and `handleDissentAdvisory` ([jev_hooks.go](../../internal/swarm/jev_hooks.go#L384-L396)) | Async `@coordinator [decision:dissent_triage]` board post; no automatic rejection or escalation. |
| `task_start_router`, `model_taper` | Shadow by default | `NECTERE_TAPER_MODE=off\|shadow\|ab\|active` | [model_taper.go](../../internal/swarm/model_taper.go), [model_taper_policy.go](../../internal/swarm/model_taper_policy.go) | Comlink task-start routing supports `auto` and pinned + `allow_spillover=true` workers only; mid-task Comlink tapering remains disabled. |
| `plan_lint`, `wake_router`, `ask_question`, `goal_gate`, `perm_triage`, `branch_prune` | Shadow / unwired | — | Shadow observers only | Logged when triggered; no live actuation or board advisory wiring. |

Default runner concurrency and protection limits ([types.go](../../internal/decisions/types.go#L46-L57)): `MaxQPS = 2.0`, `MaxConcurrency = 4`, `QueueCap = 128`, `CallTimeout = 15s`, `CircuitBreakerFailures = 3`, `CircuitBreakerCooldown = 60s`.

## Live Non-Stress Metrics vs. Stress Distortion

All 145 `replay-*` rows had no labeled `actual_label` values, so labeled accuracy below reflects strictly live runs. Latency (`p50` / `p95`) in the rightmost column covers the recent slice (`>= 2026-12-13T21:10Z`) over a persistent local Decisions proxy.

| Hook | Live real obs (ok / err) | Labeled | Model acc | Baseline acc | Disagreements (model / base / neither) | Recent slice `>= 21:10Z` (n, acc vs. base, p50 / p95) |
| --- | --- | --- | --- | --- | --- | --- |
| `cost_router` | 137 (127 / 10) | 76 | 36.8% | 47.4% | 27 (3 / 11 / 13) | n=26, 57.7% vs. 84.6%, 171 / 5,748 ms |
| `dag_reflex` | 168 (152 / 16) | 96 | 64.6% | 68.8% | 20 (2 / 6 / 12) | n=38, 68.4% vs. 65.8%, 181 / 779 ms |
| `dissent_triage` | 80 (66 / 14) | 39 | 43.6% | 48.7% | 21 (7 / 9 / 5) | n=7, 14.3% vs. 14.3%, 186 / 241 ms |
| `plan_lint` | 109 (108 / 1) | 101 | 63.4% | 39.6% | 96 (60 / 36 / 0) | n=39, 51.3% vs. 56.4%, 158 / 5,125 ms |
| `wake_router` | 3 (3 / 0) | 3 | 100.0% | 100.0% | 0 | n=0 |

For comparison, **stress-only** (6 full/saturation stress swarms, 2,863 observations total):

| Hook | Stress obs (ok / err) | Error rate | Labeled | Model acc | Baseline acc | Dominant pattern |
| --- | --- | --- | --- | --- | --- | --- |
| `cost_router` | 808 (808 / 0) | 0.0% | 591 | 99.3% | 100.0% | 587/591 `standard -> standard`; 4/4 disagreements favored baseline (`trivial\|standard -> standard`) |
| `dag_reflex` | 1,476 (708 / 768) | 52.0% | 451 | 100.0% | 100.0% | 451/451 `none -> none`; errors from deadline exceeded and circuit-breaker trips |
| `dissent_triage` | 561 (79 / 482) | 85.9% | 58 | 6.9% | 55.2% | All 58 resolved to `rework`; predicted `escalate_witness` (36), `override_accept` (11), `reject_or_abort` (7) |
| `plan_lint` | 18 (18 / 0) | 0.0% | 16 | 18.8% | 81.2% | 16/16 predicted `false`; 13 resolved `true` |

## Per-Hook Notes

- **`cost_router`:** On live real labeled tasks (`n = 76`, `64.5%` agreement with baseline), directional errors are `28` exact / `46` under-tiered / `2` over-tiered for the model vs. `36` exact / `40` under-tiered / `0` over-tiered for the baseline. Raw pooled accuracy (`92.2%`, `n = 667`) is dominated by the 591 stress rows.
- **`dag_reflex`:** At the active `conf >= 0.70` gate on real non-`none` predictions, 19 fired (`12` labeled, `5/12` exact). Restricted to the 5 graph-edit advisory actions handled by `handleDAGReflexAdvisory` (`rewire`, `prune_branch`, `split_task`, `add_followup`, `sprout_subswarm`), only 2 fired (`1/2` exact: `rewire -> rewire` and `rewire -> prune_branch`). Raw pooled accuracy (`93.8%`, `n = 547`) is inflated by the 451 stress `none -> none` rows.
- **`dissent_triage`:** At the active `conf >= 0.50` gate on live real tasks (`n = 38` labeled), exact accuracy is `16/38` vs. `19/38` for the baseline. The 5 labeled real `reject_or_abort` predictions resolved to `escalate_witness` (4) and `rework` (1), with `0` ending in `reject_or_abort` — suggesting it behaves more like an escalation hint than a reject/abort signal.
- **`plan_lint`:** On live real tasks (`n = 101`), predictions were `false` 96 times (`95.0%`: `60` actual `false`, `36` actual `true`) and `true` 5 times (`4` actual `true`, `1` actual `false` — `80%` precision, `10%` recall on `true`). Because `61/101` (`60.4%`) outcomes are `false`, the model's `63.4%` only beats a constant-`"false"` baseline by 3 rows, and in the recent slice (`n = 39`) it sits at `51.3%` vs. `56.4%`.
- **Model A/B split:** The secondary A/B model accounts for only 2–15 labeled real rows per hook (`cost_router`: 5, `dag_reflex`: 14, `dissent_triage`: 2, `plan_lint`: 15), which is too small to compare model quality.
- **Dynamic tapering (`task_start_router` / `model_taper`):** Still 0 observations and 1 historical `shadow` row in `jev_taper_trials`. Two separate causes applied at snapshot time: (1) the long-running host supervisor had not been restarted to load staged `NECTERE_TAPER_MODE=ab` settings (leaving the runner in default `shadow`), and (2) all 35 workers across the 10 completed non-stress swarms after `2026-12-13T21:55Z` — plus both workers in the 1 active swarm — were hard-pinned (`explicit_model_pin=true`, `allow_spillover=false`), so none were eligible even in `shadow`. *(Cause 2 addressed on branch `feat/soft-worker-model-pin`: concrete worker models now default to soft starting hints with `allow_spillover=true` implied unless `strict_model_pin=true` or `allow_spillover=false` is explicitly set.)*

## Follow-Up Items

1. **Gate `EvaluateCostTier` when start-routing taper is active (P1) — *Addressed on branch `feat/soft-worker-model-pin`*:** `jevRouteCostTiers` ([jev_hooks.go](../../internal/swarm/jev_hooks.go#L907-L950)) and `CanJevRouteCostTier` ([jev_hooks.go](../../internal/swarm/jev_hooks.go#L883-L905)) skip `cost_router` whenever `isTaperActuatingMode(pol.Mode) && pol.StartRoutingEnabled` to avoid double-calling or skewing A/B taper arms, but neither function is called. `evaluateCreateTaskCostTiers` ([task_declaration.go](../../internal/swarm/task_declaration.go#L94-L135), `:166`) calls `EvaluateCostTier` directly without checking `DynamicModelPolicy`. Add the same skip guard on the live `EvaluateCostTier` path before running `NECTERE_TAPER_MODE=ab` on untagged tasks, and remove or consolidate the unused `jevRouteCostTiers` helper. *(Resolved on `feat/soft-worker-model-pin` by gating `EvaluateCostTier` on active start-routing taper.)*
2. **Tighten and unify `dissent_triage` advisories (P1):** `TriggerDissentTriageAsync` ([decisions_bridge.go](../../internal/swarm/decisions_bridge.go#L432-L470)) emits a `@coordinator` board advisory for *any* `triage_action` with `conf >= 0.50` (including routine `rework`), whereas `handleDissentAdvisory` ([jev_hooks.go](../../internal/swarm/jev_hooks.go#L384-L396)) only emits on `reject_or_abort`. Align the two paths so routine `rework` calls do not generate noise, raise `DefaultDissentRejectMinConf` (or remove `dissent_triage` from default `ActiveHooks`) until live accuracy clears baseline, and inspect whether `reject_or_abort` should be framed as witness escalation.
3. **Fix `plan_lint` outcome labels and baseline (P2):** [jev_hooks.go](../../internal/swarm/jev_hooks.go#L2427-L2441) hardcodes `BaselineLabel = "true"` and sets `ok := !bp.failed && !bp.mutated`, conflating task failures with benign mid-flight task additions. Separate failure from mutation outcomes and compare against a realistic majority/heuristic baseline before wiring any advisory.
4. **Separate `cost_router` clean-accept label bias and log applied status (P2):** [jev_hooks.go](../../internal/swarm/jev_hooks.go#L2230-L2247) assigns `actualTier` on clean accepts from the executed assignee model rank (or `baselineTier`), not the cheapest tier that would have succeeded, penalizing downward predictions (`trivial` on a `standard` task) whenever the lower tier is never tried. Also, `jev_observations` has no `applied` or `source` column to distinguish live `EvaluateCostTier` tier overrides from shadow-only observations.
5. **Isolate synthetic stress bursts from Decisions metrics and quotas (P2):** 420x stress swarms saturated the default 2 QPS / 4-concurrency runner limits, generating context-deadline errors and circuit-breaker trips (52.0% errors on `dag_reflex`, 85.9% on `dissent_triage`) and dominating 81.7% of `jev_observations` (`2,863 / 3,505`). Add a way to opt stress/benchmark swarms out of Decisions telemetry or tag them in `jev_observations` so production metrics and circuit breakers stay clean.
6. **Collect eligible taper A/B runs (P3):** Restart the host daemon with `NECTERE_TAPER_MODE=ab` once ready (no rebuild needed on `a3788b6`) and run non-critical swarms with workers spawned as `auto` or `allow_spillover=true` so `task_start_router` and `jev_taper_trials` receive real traffic.

## Update (2026-12-14T04:20Z)

| Field | Value |
| --- | --- |
| Snapshot time | `2026-12-14T04:20Z` (read-only shadow audit update) |
| Sample totals | 3,558 observations (+53 vs 03:00Z), 3,448 outcomes (+49, 3,213 joined), 11 taper trials (+10 Comlink trials: 7 `shadow` before restart, 3 live `ab` after restart — 1 treatment, 2 control, all 3 gen-1 accepted, 0 switches across all 10) |
| New observations | 53/53 new observations succeeded with 0 errors, including 6 `task_start_router` observations (+6) |
| Worker explicit pin status | 12/12 workers across the 3 new swarms spawned with `explicit_model_pin=false` (up from 0/35 in the 10 prior non-stress swarms) |
| Headline call | No additional hook is ready to promote. |

### Updated Live Non-Stress Metrics

| Hook | Live obs | Labeled | Model acc vs base | Recent slice `>= 21:10Z` (n, acc vs base) | New-window `> 03:00Z` p50 / p95 |
| --- | --- | --- | --- | --- | --- |
| `cost_router` | 151 (+14) | 87 (+11) | 36.8% vs 46.0% | n=37, 51.4% vs 70.3% | 157 / 251 ms |
| `dag_reflex` | 185 (+17) | 107 (+11) | 65.4% vs 71.0% | n=49, 69.4% vs 71.4% | 175 / 933 ms |
| `dissent_triage` | 88 (+8) | 43 (+4) | 41.9% vs 46.5% | n=11, 18.2% vs 18.2% | 147 / 580 ms |
| `plan_lint` | 117 (+8) | 104 (+3) | 64.4% vs 38.5% | n=42, 54.8% vs 52.4% | 150 / 272 ms |
| `task_start_router` | 6 (+6) | 2 (+2) | 100.0% (inflated by unacted self-credit bug) vs 50.0% | n=2 | 153 / 173 ms |
| `wake_router` | 3 (+0) | 3 | 100.0% vs 100.0% | n=0 | — |

### Newly Discovered Telemetry and Routing Gaps (`feat/taper-ab-telemetry-fixes`)

Five new telemetry and routing findings are tracked on branch `feat/taper-ab-telemetry-fixes` (no additional hook is ready to promote):

1. **Spawn-time, sweep, and waiting-path claim bypasses (P1):** Direct `claimTaskLocked` calls that bypass `prepareClaimTask` — spawn-time claims in [member_enrollment.go](../../internal/swarm/member_enrollment.go#L1149-L1159), plus the periodic sweep in [lineage.go](../../internal/swarm/lineage.go#L5069-L5081) and waiting-path reclaim in [task_dispatch.go](../../internal/swarm/task_dispatch.go#L897-L902) — caused 8/10 new trials (including 3/3 live `ab` trials) to record an empty `start_decision_id`.
2. **`correlateStartDecisionOutcome` self-credit bug (P1):** [correlateStartDecisionOutcome](../../internal/swarm/model_taper.go#L1942-L1968) self-credits unacted predictions when `switchCount == 0`, artificially inflating `task_start_router` accuracy to `100.0%`.
3. **Remote aggregate-only token billing inflation (P2):** Remote Comlink usage reports aggregate-only tokens into `InputTokens` ([currentMemberTokenUsage](../../internal/swarm/model_taper.go#L445-L451)) without a cache-read breakdown, causing [estimateTaperSegmentCostUSD](../../internal/swarm/model_taper.go#L2121-L2138) to bill all remote aggregate tokens at `$10/M` uncached input vs `$1/M` cache-read on rank 4 and inflating `cost_estimate_usd` up to 10x (e.g., ~$64.52 for 6.45M tokens and ~$65.88 for 6.59M tokens).
4. **Duplicate `dissent_triage` RPCs (P2):** Dual dispatch from [jev_hooks.go](../../internal/swarm/jev_hooks.go#L1837-L1884) and [decisions_bridge.go](../../internal/swarm/decisions_bridge.go#L391-L476) emitted duplicate `dissent_triage` RPCs (~500 ms apart) on all 4 dissents since `03:00Z`.
5. **Orphaned evaluations and zero-token incomplete remote trials (P3):** Recorded 3 orphaned `task_start_router` evaluations ~48s after incomplete finalization plus 2 zero-token incomplete remote trials (which had empty notes at snapshot time; tagged `remote_tokens_unavailable` on this branch).
