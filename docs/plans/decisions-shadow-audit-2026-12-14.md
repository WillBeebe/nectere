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

## Update (2026-12-14T16:45Z — Full Refresh & 100% Active Readiness Audit)

| Field | Value |
| --- | --- |
| Snapshot time | `2026-12-14T16:45Z` (read-only snapshot of `jev_shadow.db` + 14-track cross-family code audit) |
| Audited revision | `b5afedd` (`main`, includes `97f86c4` taper telemetry fixes and `b5afedd` start-switch recording & `annealMinRank` clamp; live binary rebuilt `09:30Z`) |
| Sample totals | 4,188 observations (`+630` vs `04:20Z`), 3,972 outcomes (`+524`, 3,737 joined), 64 taper trials (`+53` vs `04:20Z`: 8 `shadow`, 29 pre-`b5afedd` `ab`/`active`, **27 post-`b5afedd` `ab` trials**) |
| Corpus split | 2,863 from 6 synthetic stress swarms (`68.4%`), 145 `replay-*` (`3.5%`, 0 labeled), **1,180 live non-stress (`28.2%`; `+633` post-`04:20Z`, `+506` post-`b5afedd >= 15:00Z`)** |
| Headline call | **NO-GO / HOLD on moving to 100% `active` (`NECTERE_TAPER_MODE=active`).** Keep start-routing in `ab` (`50%`) until the P0 start-router confidence gate, remote split-token/cost telemetry, scorecard mode/stress isolation, and burst HoL fixes land. Roll `dissent_triage` back to shadow-only. |

### What Works, What Does Not, and What Is Unverified

| Area / Hook | Current State | Verdict | Evidence (`16:45Z`, live non-stress & `b5afedd` code) |
| --- | --- | --- | --- |
| Local persistent Decisions proxy & auth | Active | **WORKS** | Zero auth/credential errors over last 48h; post-`b5afedd` `task_start_router` ran **50/50 (`0%` error)** at `p50=190ms` / `p95=562ms` (steady-state `p50` across all hooks is `173–209ms`). |
| `dissent_triage` RPC deduplication (`97f86c4`) | Deployed | **WORKS** | Zero duplicate `dissent_triage` RPC pairs after `05:00Z` (`101` post-`b5afedd` calls fired singly). |
| `b5afedd` start-time switch recording | Deployed | **WORKS** | First-ever `switch_count=1` + `switches_json` `taper_start` payloads recorded live (`4` post-`b5afedd` treatment switches). |
| `costRouterSuppressedByTaper` guard | Deployed | **WORKS** | Correctly suppresses sync `cost_router` when start-routing taper actuates ([task_declaration.go](../../internal/swarm/task_declaration.go#L98-L124)), preventing dual overrides. |
| `task_start_router` (start-time tapering) | Active (`ab` 50%) | **HOLD (NO-GO for 100%)** | **P0 bug:** `evaluateTaskStartInternal` ([model_taper.go](../../internal/swarm/model_taper.go#L1243-L1277)) **never checks `MinConf*` thresholds** — all 4 post-`b5afedd` live switches were un-gated step-ups (some at `conf ~0.50`) rather than cost-saving step-downs. Labeled accuracy dropped to `25.0% (5/20)` vs `40.0% (8/20)` post-`b5afedd` (`39.3%` vs `42.9%` overall, `n=28`). Also, `NormalizeDynamicModelPolicy` ([model_taper_policy.go](../../internal/swarm/model_taper_policy.go#L137-L156)) does **not** force `TreatmentPct=100` for `mode=active`. |
| `model_taper` (mid-task tapering) | Disabled on Comlink | **NO-GO (keep disabled for remote)** | `0` live observations and `0` mid-task switches across all `64` trials. Explicitly gated off for remote Comlink workers ([model_taper.go](../../internal/swarm/model_taper.go#L443-L448), [watchdog.go](../../internal/swarm/runtime/watchdog.go#L424)); mid-task path also omits `annealMinRank` floor enforcement ([model_taper.go](../../internal/swarm/model_taper.go#L2597-L2638)). |
| `cost_router` | Active (suppressed by taper) | **HOLD (do not expand)** | Lags baseline across all live slices: `38.0% (54/142)` vs `48.6% (69/142)` overall; `25.8%` vs `32.3%` post-`b5afedd`. Severe under-tiering (`56.8%` of pre-`15:41Z` labeled rows), inverted confidence calibration above `0.65`, and executed-rank clean-accept label bias ([jev_hooks.go](../../internal/swarm/jev_hooks.go#L2061-L2073)). |
| `dag_reflex` | Active (advisory `conf >= 0.70`) | **HOLD (advisory only; fix dedup)** | Tracks baseline (`64.8%` vs `67.0%` live all; `55.4%` vs `55.4%` post-`b5afedd`, `0` disagreements). Still double-dispatches advisories because `task_review.go:150` omits the `!hasJev` guard (observed live as dual `@jev-advisor` + `@decisions` posts on the same `spec_defect_reported` event). |
| `dissent_triage` | Active (advisory `conf >= 0.50`) | **ROLL BACK TO SHADOW** | Lags baseline (`38.5%` vs `50.0%` live all; `39.2%` vs `55.4%` post-`b5afedd`), `0/5` exact in `04:20Z–05:00Z`, miscalibrated (`39.1%` at `conf >= 0.80`), and conflates `model_escalated` / `incomplete` with `escalate_witness` ([jev_hooks.go](../../internal/swarm/jev_hooks.go#L2144-L2156)). |
| `plan_lint` | Shadow | **DOES NOT WORK (fix prompt + labels)** | `94.7%` `"false"` prediction collapse against a hardcoded `"true"` baseline (`jev_hooks.go:1357-1367`). Raw apparent lead (`63.5%` vs `38.4%` live all; `85.7%` vs `7.1%` post-`b5afedd`) is an artifact of conflating benign mid-flight task additions/surgery (`markSwarmPlanMutated`) with plan failures while also linting `NodeCount=0` init payloads. |
| `wake_router`, `ask_question`, `goal_gate`, `perm_triage` | Shadow / unwired | **CUT / PRUNE** | `wake_router` (`n=6`, `83.3%` vs `100%`) uses tautological labels and is orders of magnitude slower than `10–800ms` wake debounces. `ask_question` and `perm_triage` (`n=0`) have tautological baseline-echo labelers; `goal_gate` (`n=0`) has zero `jev_hooks.go` wiring. |
| `branch_prune` | Shadow (`n=0`) | **UNVERIFIED (future shadow wire)** | Only unwired hook with meaningful cost-saving ROI once counterfactual pruning labels are designed. |
| Remote Comlink cost & token accounting | Active | **BROKEN / BLIND** | **100% of post-`06:12Z` Comlink trials (`38/38`, incl. all `27` post-`b5afedd`) record `cost_estimate_usd = $0.0000`** because the remote peer discards split usage (`Input`/`Output`/`CacheRead`/`Thinking`/`ModelCalls` from `GetCascadeTokenUsage`) into a single aggregate scalar on the wire, and `aggregateOnlyRemote` ([model_taper.go](../../internal/swarm/model_taper.go#L2224-L2227)) suppresses costing. Reused Comlink workers also hit a monotonic high-water clamp that drops smaller follow-up tasks to `total_tokens = 0` (`remote_tokens_unavailable`). |

### Updated Live Non-Stress Hook Metrics (`16:45Z`)

| Hook | Live all (`n`, `ok/err`, `lab`, `model` vs `base`, `p50/p95 ms`) | Recent `>= 21:10Z` (`lab`, `model` vs `base`, `p50/p95`) | Post-`04:20Z` (`n`, `lab`, `model` vs `base`) | Post-`b5afedd >= 15:00Z` (`n`, `ok/err`, `lab`, `model` vs `base`, `p50/p95`) |
| --- | --- | --- | --- | --- |
| `cost_router` | `261` (`233/28`), `142`, `38.0%` vs `48.6%`, `202/8453` | `92`, `44.6%` vs `59.8%`, `187/5817` | `111`, `53`, `39.6%` vs `52.8%` | `78` (`60/18`), `31`, `25.8%` vs `32.3%`, `209/532` |
| `dag_reflex` | `466` (`414/52`), `230`, `64.8%` vs `67.0%`, `197/3925` | `172`, `65.7%` vs `65.7%`, `197/680` | `281`, `121`, `63.6%` vs `62.8%` | `244` (`208/36`), `92`, `55.4%` vs `55.4%`, `208/710` |
| `dissent_triage` | `199` (`164/35`), `122`, `38.5%` vs `50.0%`, `186/8159` | `90`, `34.4%` vs `47.8%`, `178/611` | `111`, `79`, `36.7%` vs `51.9%` | `101` (`80/21`), `74`, `39.2%` vs `55.4%`, `179/629` |
| `plan_lint` | `176` (`173/3`), `159`, `63.5%` vs `38.4%`, `192/9369` | `97`, `58.8%` vs `44.3%`, `172/6402` | `61`, `53`, `60.4%` vs `39.6%` | `30` (`28/2`), `28`, `85.7%` vs `7.1%`, `173/537` |
| `task_start_router` | `72` (`67/5`), `28`, `39.3%` vs `42.9%`, `187/505` | `28`, `39.3%` vs `42.9%`, `187/505` | `66`, `26`, `34.6%` vs `42.3%` | `50` (`50/0`), `20`, `25.0%` vs `40.0%`, `190/562` |
| `wake_router` | `6` (`6/0`), `6`, `83.3%` vs `100.0%`, `532/6256` | `3`, `66.7%` vs `100.0%`, `252/532` | `3`, `3`, `66.7%` vs `100.0%` | `3` (`3/0`), `3`, `66.7%` vs `100.0%`, `252/532` |

Why raw `dag-ctl jev report --source live` still marks every active hook `TOSS`: `isReplayEvaluation` ([telemetry.go](../../internal/server/telemetry.go#L273-L283)) excludes only `replay-*` rows, pooling all 2,863 stress-burst rows into `--source live`. That drives `dag_reflex` (`46.2%` err) and `dissent_triage` (`75.3%` err) past the hardcoded `25%` error ceiling ([scorecard.go](../../internal/decisions/scorecard.go#L439-L441)), while `cost_router` trips `p95 > 5000ms`, `plan_lint` trips `outcome_accuracy < 55%`, and `task_start_router` trips `baseline_agreement < 55%`. In addition, `classifyABArm` ([scorecard.go](../../internal/decisions/scorecard.go#L159-L162)) misattributes primary-model fallbacks to the primary arm.

### Forensic 64-Trial Taper Experiment Analysis

The raw `dag-ctl jev experiments` CLI currently prints extreme cost deltas (`-4384.0%` on the main `thinking_effort` cohort; `+99.6%` on `model_tier`) and `TOSS` verdicts. Code verification on `b5afedd` proves **those cost deltas and `TOSS` verdicts are measurement artifacts** caused by two compounding bugs:

1. **`mode=shadow` cohort contamination:** `ComputeTaperExperimentReportFromTrials` ([taper_store.go](../../internal/decisions/taper_store.go#L677-L681)) groups solely by `(ExperimentID, Category, CheckpointGroup)` without isolating `mode=shadow`, and `dag-ctl jev experiments` ([jev_cmd.go](../../cmd/dag-ctl/jev_cmd.go#L615-L695)) exposes no `--mode` flag. Just 8 legacy `mode=shadow` rows contribute `$419.28` of the `$423.29` total (`99.05%` of all recorded dollars, including `$283.33` on a single pre-fix `shadow` treatment row and `$130.41` on two pre-fix `shadow` control rows).
2. **Cross-epoch `$0.0000` remote cost discontinuity:** Every remote Comlink trial since `06:12Z` (`38/38`, including all `27` post-`b5afedd` trials) persists `cost_estimate_usd = 0.0` (instead of `NULL`/unpriced) while `summarizeTaperArm` ([taper_store.go](../../internal/decisions/taper_store.go#L892-L923)) averages `$0.00` rows into `MeanCostUSD` alongside pre-fix `$65`/`$283` rows.

Separating epochs cleanly (all 64 trials):

| Slice / Cohort (`16:45Z`) | `n` | `start_decision_id` | `switch_count` | `esc` | `Accept%` | `Gen1%` | `Cost Sum` | `Mean Tokens` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `mode=shadow` (non-actuating) | `8` | `2` | `0` | `2` | `62.5% (5/8)` | `37.5% (3/8)` | `$419.2776` | `29,926,233` |
| `ab+active` pre-`b5afedd` (`< 15:00Z`) | `29` | `6` | `0` | `1` | `89.7% (26/29)` | `86.2% (25/29)` | `$4.0167` | `286,651` |
| `ab+active` post-`b5afedd` (`>= 15:00Z`) | `27` | `20` | `4` | `9` | `81.5% (22/27)` | `40.7% (11/27)` | `$0.0000` | `3,651,884` |
| **All `ab+active` — `thinking_effort` `control`** | `17` | `9` | `0` | `5` | `82.4% (14/17)` | `58.8% (10/17)` | `$1.8140` | `1,092,454` |
| **All `ab+active` — `thinking_effort` `treatment`** | `12` | `5` | `2` | `2` | `75.0% (9/12)` | `58.3% (7/12)` | `$0.1830` | `401,519` |
| **All `ab+active` — `model_tier` `control`** | `17` | `8` | `0` | `3` | `88.2% (15/17)` | `70.6% (12/17)` | `$1.7432` | `3,519,810` |
| **All `ab+active` — `model_tier` `treatment`** | `10` | `4` | `2` | `0` | `100.0% (10/10)` | `70.0% (7/10)` | `$0.2765` | `2,368,702` |

Key takeaways from the `27` new post-`b5afedd` trials (`>= 15:00Z`):
- **No quality collapse on clean `ab+active`:** Excluding `shadow`, `Gen1%` is essentially tied in both categories (`thinking_effort`: `58.3%` vs `58.8%`; `model_tier`: `70.0%` vs `70.6%`), and `model_tier` treatment achieved `100.0% (10/10)` final acceptance with `0` escalations vs `3` on control.
- **Un-gated step-ups, not verified step-down savings:** All `4` post-`b5afedd` trials with `switch_count=1` (`2` `model_tier`, `2` `thinking_effort`) were **`taper_start` step-ups** (e.g., rank-2 -> rank-4 or rank-3 -> rank-4 max), triggered without any confidence gate (`evaluateTaskStartInternal` ignores `MinConf*`). Only `3` pre-`b5afedd` trials (`09:09–09:21Z`, all `thinking_effort` rank-2 medium -> low, `3/3` gen-1 accepted) were confirmed cost-saving step-downs — giving an exact 95% Clopper-Pearson lower bound of only `29.2%` acceptance on stepped-down tasks.
- **Infra retries still pollute A/B quality metrics:** `onTaskFinalizedLocked` ([model_taper.go](../../internal/swarm/model_taper.go#L1927-L1928)) sets `gen1Accepted = accepted && rec.Generation == 1 && ...` and `reworkCount = int(rec.Generation) - 1`, ignoring `InfraRetryCount`. Remote credential/network retries and spec-defect renegotiations therefore depress `Gen1%` on both arms (`40.7%` post-`b5afedd`).

### Root Cause of Burst Tail Latency & Sync `deadline_exceeded` Timeouts

Earlier 3-task bursts (`06:12Z` and `09:27Z`) triggered `5/16 (31.2%)` `task_start_router` `deadline_exceeded` failures (`1500–2500ms`) alongside `5.8–12.4s` async `plan_lint`/`cost_router` spikes on the primary decision model. Code inspection identified three compounding mechanisms:
1. **Shared serial `qpsLimiter` HoL blocking & ghost-slot leaks:** One `qpsLimiter` ([runner.go](../../internal/decisions/runner.go#L265,L303-L342)) serializes all async `workerLoop` goroutines, async advisories, and sync `EvaluateSync` calls (`sync_eval.go:195`), advancing `l.next` monotonically without refunding canceled/expired reservations. A 3-task burst emits 5+ async calls (`plan_lint` + `cost_router` even when sync `cost_router` is suppressed) directly ahead of sync `task_start_router`.
2. **Shared circuit breaker & proxy demotion:** `CircuitBreakerTransport` ([transport.go](../../internal/decisions/transport.go#L1013-L1023)) exempts `context.Canceled` but counts `context.DeadlineExceeded`, so 3 short sync timeouts trip the breaker for `60s` across all hooks.
3. **Zero-delay steady state after `NECTERE_JEV_MAX_QPS=10`:** On the post-`b5afedd` wave (`>= 15:00Z`), `task_start_router` achieved `50/50 (0% error)` at `p50=190ms` / `p95=562ms`, showing that higher QPS headroom mitigates—but does not eliminate—HoL contention without separate sync/async lanes.

### Verified Status Ledger of Prior Follow-Up Items (`HEAD b5afedd`)

| Prior Item | Status on `b5afedd` | Verification Notes |
| --- | --- | --- |
| `03:00Z` #1 Gate `EvaluateCostTier` when start-routing taper active | **FIXED & LIVE-VERIFIED** | `costRouterSuppressedByTaper` ([task_declaration.go](../../internal/swarm/task_declaration.go#L98-L124)) gates sync `cost_router`; async shadow `cost_router` still fires. |
| `03:00Z` #2 Tighten/unify `dissent_triage` advisories | **STILL OPEN** | Dual path remains (`DefaultDissentRejectMinConf = 0.50` still posts routine `rework` advisories); recommend rolling back to shadow-only. |
| `03:00Z` #3 Fix `plan_lint` outcome labels & hardcoded `"true"` baseline | **STILL OPEN** | Hardcoded `"true"` baseline and `!failed && !mutated` conflation remain in [jev_hooks.go](../../internal/swarm/jev_hooks.go#L1357-L1367,L2253-L2267). |
| `03:00Z` #4 Fix `cost_router` clean-accept label bias & log `applied`/`source` | **STILL OPEN** | Executed-rank actuals remain at `jev_hooks.go:2061-2073`; `jev_observations` still lacks `applied`/`source`/`benchmark` columns. |
| `03:00Z` #5 Isolate synthetic stress bursts from metrics & quotas | **STILL OPEN** | `--source live` still pools all 2,863 stress rows (`68.4%` of DB), causing false `TOSS` verdicts. |
| `04:20Z` #1 Spawn-time/sweep/waiting claim bypasses | **PARTIALLY FIXED** | `start_decision_id` coverage jumped from `20%` to `74%` (`20/27` post-`b5afedd`), but `preEvaluateReadyTasks` still runs off-lock over random Go map order with a stale-key lock (`model_taper.go:920-984`). |
| `04:20Z` #2 `correlateStartDecisionOutcome` self-credit bug | **PARTIALLY FIXED** | Unacted self-credit removed, but `startSwitched=true` still credits predicted `startProfile` rather than applied rung, and `!startSwitched` clean accepts still echo `baseProfile` (`model_taper.go:2040-2043`). |
| `04:20Z` #3 Remote aggregate-only token billing inflation | **PARTIALLY FIXED (NOW `$0.00` BLIND)** | Replaced 10x inflation with `$0.0000` suppression (`model_taper.go:2224-2227`); remote split token usage still discarded on wire. |
| `04:20Z` #4 Duplicate `dissent_triage` RPCs | **FIXED & LIVE-VERIFIED** | `0` duplicate `dissent_triage` RPCs post-`05:00Z`. (**Adjacent open bug:** `dag_reflex` at `task_review.go:150` still lacks `!hasJev` and double-fires advisories.) |
| `04:20Z` #5 Orphaned evals & zero-token incomplete remote trials | **PARTIALLY FIXED** | Zero-token trials tagged `remote_tokens_unavailable`, but root cause (monotonic high-water token clamp on reused Comlink workers) remains open. |
| `b5afedd` Start-time switch recording & `annealMinRank` clamp | **FIXED & LIVE-VERIFIED (start-only)** | `switch_count=1` + `switches_json` confirmed live on 4 post-`b5afedd` trials; **open gaps:** mid-task taper omits `annealMinRank`, and `ModelTaperStart` omits `AnnealStep`/`AnnealedFrom` (breaks rework re-heat). |

### Prioritized Engineering Roadmap & Go/No-Go Gates Before 100% `active`

**Required PR Sequence (before promoting `NECTERE_TAPER_MODE=active` + `NECTERE_TAPER_TREATMENT_PCT=100`):**

1. **PR 1 — Start-Router Safety & Confidence Gates (P0):**
   - Enforce per-direction start-routing confidence gates inside `evaluateTaskStartInternal` ([model_taper.go](../../internal/swarm/model_taper.go#L1243-L1277)) — e.g., `lite_mechanical` step-down `>= 0.80`, standard step-down `>= 0.75`, step-up `>= 0.65` (fixing the inverted active env `0.55/0.60/0.65`).
   - Make `mode=active` imply `TreatmentPct=100` (or validate loudly) in `NormalizeDynamicModelPolicy` ([model_taper_policy.go](../../internal/swarm/model_taper_policy.go#L137-L156)).
   - Add `annealMinRank` floor enforcement to mid-task taper (`model_taper.go:2597-2638`) and populate `AnnealStep`/`AnnealedFrom` in `ModelTaperStart` (`lifecycle/member_adaptation.go:109-112`) so rework re-heat works cleanly.
   - Add P0 unit tests covering `annealMinRank` edges, deferred/rerouted rework non-downgrade, and start-taper re-heat.
2. **PR 2 — Remote Split-Token Accounting & Scorecard Integrity (P0):**
   - Propagate split `InputTokens`, `OutputTokens`, `CacheReadTokens`, `ThinkingTokens`, and `ModelCalls` from `GetCascadeTokenUsage` over Comlink `WorkReportRequest` (`UsageDetail` + `UsageStatus`), replacing the monotonic high-water clamp with additive per-attempt accounting (`swarmID:taskName:gen`).
   - Isolate `Mode` in `taperCohortKey` ([taper_store.go](../../internal/decisions/taper_store.go#L677-L681)), add `--mode` / default actuating-only filtering to `dag-ctl jev experiments`, treat unpriced `$0.00` rows as `NULL`/excluded from `MeanCostUSD`, and exclude `InfraRetryCount` rollovers from `gen1_accepted` / `rework_count`.
   - Add `applied`, `source`, and `benchmark` provenance columns to `jev_observations` (and `benchmark` to `jev_taper_trials`) so synthetic stress swarms never contaminate `--source live` verdicts, and fix `classifyABArm` fallback attribution.
3. **PR 3 — Sync/Async Priority Isolation & Duplicate Dispatch Cleanup (P1):**
   - Separate sync (`task_start_router` / `cost_router`) and async shadow QPS limiters/semaphores in [runner.go](../../internal/decisions/runner.go) with slot refunds on `ctx.Done()`, exempt short sync `DeadlineExceeded` from tripping the shared circuit breaker, and add `!hasJev` guard to `dag_reflex` in `task_review.go:150`.
   - Skip redundant async shadow `cost_router` when `costRouterSuppressedByTaper` is true and skip `plan_lint` when `NodeCount == 0`.
4. **PR 4 — Hook Hygiene & Prompt/Label Calibration (P1/P2):**
   - Remove `dissent_triage` from default `ActiveHooks` until prompt context includes rework budget/peer verdicts and `model_escalated` is separated from `escalate_witness`.
   - Fix `plan_lint` label conflation (`!failed` vs benign DAG mutation) and prompt calibration; prune `wake_router`, `ask_question`, `goal_gate`, and `perm_triage` shadow hooks; keep parent-driven mid-task `model_taper` disabled for Comlink.

**Recommended Runtime Env Tuning for Next Clean `ab` Sprint (after PR 1 + PR 2):**
- Keep `NECTERE_TAPER_MODE=ab`, `NECTERE_TAPER_TREATMENT_PCT=50`, `NECTERE_TAPER_START_ROUTING_ENABLED=true`, `NECTERE_JEV_MAX_QPS=10`.
- Raise step-down confidence gates above escalation (`NECTERE_TAPER_MIN_CONF_THINKING=0.75`, `NECTERE_TAPER_MIN_CONF_MODEL=0.80`, `NECTERE_TAPER_MIN_CONF_ESCALATE=0.65`) and set `NECTERE_TAPER_ALLOW_LITE_TAIL=false` until lite-tier step-downs clear quality gates.
- Keep `NECTERE_JEV_ACTIVE_HOOKS=cost_router,dag_reflex` (removing `dissent_triage` from active advisories).

**Falsifiable Go/No-Go Promotion Gates for 100% `active` (`NECTERE_TAPER_MODE=active`, `TREATMENT_PCT=100`):**
1. **Sample size:** `>= 20` clean post-PR1/PR2 `ab` trials per arm per category (`>= 40` per category), including `>= 15` verified cost-saving step-downs (`switch_count >= 1`, `start_switched=true`, non-zero split remote tokens).
2. **Quality parity:** Treatment `Accept%` delta `>= -2.0pp` and `Gen1%` delta `>= -5.0pp` vs concurrent control (excluding infra-retry rollovers), with `0` `annealMinRank` floor violations.
3. **Verified net savings:** `>= 15%` net USD cost reduction (or `>= 20%` weighted-token reduction) on priced split-token Comlink trials — verified strictly on `mode=ab` with zero `shadow` contamination and zero `$0.00` unpriced dilution.
4. **Transport reliability:** Sync `task_start_router` error/timeout rate `< 2.0%` and `p95 < 1000ms` across multi-task swarm bursts.

## Update (2026-12-15T18:26Z — Post-v1.9 / v1.10.2 Refresh)

| Field | Value |
| --- | --- |
| Snapshot time | `2026-12-15T18:26Z` (consistent read-only WAL snapshot of `jev_shadow.db`; latest row `2026-12-15T18:26:45Z`) |
| Audited revision | `a70c8ef3` (`main` / `v1.10.2`; includes `1714ca3c` hook pruning & rollback of `dissent_triage`, `50a14b8f` parent-driven mid-task Comlink tapering, `97cb1143` cost-truth gates, and `094675b5` worktree-hygiene shadow) |
| Sample totals | 8,212 observations (`+4,024` vs `2026-12-14T16:45Z`), 7,991 outcomes (`+4,019`, 7,753 joined), 215 taper trials (`+151`: `+141` `ab`, `+10` `shadow`, `+0` `active`; total 194 `ab`, 18 `shadow`, 3 `active`) |
| Corpus split | 2,863 live rows from the 6 legacy stress swarms (`34.9%`), 757 `replay-*` (`9.2%`; `612` added post-`16:45Z`, `581` errored), **4,592 live non-stress (`55.9%`; `3,414` strictly after `16:45Z`, `3,057` after `2026-12-15T00:15Z`)** |
| Headline call | **Still HOLD on 100% `active` (`NECTERE_TAPER_MODE=active`).** Infrastructure and telemetry improved sharply (steady-state `p50` dropped to `103–115ms`, split-token proxy costing hit `98.8%` from `2026-12-15T04:00Z`, and the first 18 real step-downs accepted `18/18`), but two remaining measurement bugs (`CorrelateMidTaperOutcome` unacted self-crediting and `isTaperTrialCostValid` missing `remote_total_tokens_only`), weak `task_start_router` accuracy (`20.7%` vs `68.3%`), high proxy-cost variance, and small clean-epoch sample sizes prevent promotion. |

### Updated Live Non-Stress Hook Metrics (`2026-12-15T18:26Z`)

Excludes the 6 legacy December 13 stress swarms (2,863 live rows) and all 757 `replay-*` rows. Post-`00:15Z` reflects traffic after the `v1.9` / mid-task tapering rollout and two short burst outages (`00:13–00:14Z`, 95 errors; `23:28Z`, 22 errors).

| Hook | Live all (`n`, `ok/err`, `lab`, `model` vs `base`, `p50/p95 ms`) | Post-`12-14 16:45Z` (`n`, `ok/err`, `lab`, `model` vs `base`, `p50/p95 ms`) | Post-`12-15 00:15Z` (`n`, `ok/err`, `lab`, `model` vs `base`, `p50/p95 ms`) |
| --- | --- | --- | --- |
| `cost_router` | `554` (`491/63`), `260`, `41.2%` vs `47.3%`, `147/6521` | `293` (`258/35`), `114`, `43.9%` vs `46.5%`, `111/545` | `212` (`188/24`), `90`, `46.7%` vs `47.8%`, `108/534` |
| `dag_reflex` | `850` (`754/96`), `477`, `78.8%` vs `79.5%`, `161/935` | `385` (`341/44`), `242`, `91.7%` vs `90.9%`, `115/355` | `277` (`277/0`), `204`, `91.7%` vs `91.2%`, `113/301` |
| `dissent_triage` | `351` (`264/87`), `223`, `36.8%` vs `50.2%`, `160/5606` | `153` (`101/52`), `101`, `34.7%` vs `50.5%`, `109/516` | `81` (`81/0`), `81`, `40.7%` vs `42.0%`, `103/216` |
| `plan_lint` | `265` (`262/3`), `227`, `63.0%` vs `38.8%`, `152/7546` | `89` (`89/0`), `68`, `61.8%` vs `39.7%`, `109/267` | `55` (`55/0`), `43`, `51.2%` vs `48.8%`, `109/270` |
| `task_start_router` | `375` (`327/48`), `112`, `25.0%` vs `60.7%`, `121/306` | `303` (`260/43`), `82`, `20.7%` vs `68.3%`, `112/198` | `245` (`217/28`), `70`, `21.4%` vs `62.9%`, `111/207` |
| `model_taper` | `2182` (`2172/10`), `732`, `59.8%` vs `47.5%`, `111/296` | `2182` (`2172/10`), `732`, `59.8%` vs `47.5%`, `111/296` | `2182` (`2172/10`), `732`, `59.8%` vs `47.5%`, `111/296` |
| `branch_prune` | `5` (`5/0`), `4`, `50.0%` vs `100.0%`, `102/506` | `5` (`5/0`), `4`, `50.0%` vs `100.0%`, `102/506` | `5` (`5/0`), `4`, `50.0%` vs `100.0%`, `102/506` |
| `wake_router` | `10` (`10/0`), `10`, `60.0%` vs `100.0%`, `248/5824` | `4` (`4/0`), `4`, `25.0%` vs `100.0%`, `99/156` | — |

Key hook observations:
- **Latency & steady-state reliability:** Across `2026-12-15T00:15Z–18:26Z`, `p50` settled to `103–113ms` and `p95` to `207–534ms` across all active hooks (`62/3,057` errors, `2.0%`). Of those `62` errors, `38` occurred during `07:15–07:17Z` overlapping the overnight replay's circuit-breaker storm (`581/612 = 94.9%` replay errors between `07:16:39Z` and `07:18:33Z`: `10` HTTP `502`s + `571` open-breaker rejections), `20` during a brief `02:48–02:49Z` `502`/breaker window, `2` at `00:18Z`, and `2` around `14:55Z`. Earlier `16:45–00:15Z` errors (`122`) were dominated by two short bursts (`95` in `48s` at `00:13–00:14Z`; `22` in `20s` at `23:28Z`).
- **`model_taper` (`0 -> 2,182` obs; apparent lead is inflated):** Started firing at `2026-12-15T00:20Z` with only `10/2,182` errors (`0.5%`). However, its `59.8%` vs `47.5%` lead (`90/0/51` disagreements — zero baseline wins) is a labeling artifact of `CorrelateMidTaperOutcome` ([outcomes.go](../../internal/swarm/routing/outcomes.go#L112-L143)), which initializes `actualAct := in.Action` without checking whether the switch actually executed (unlike `CorrelateStartOutcome`) and unconditionally sets `actualAct = ActionEscalate` whenever `in.Action == ActionEscalate` (`15/15`). Of the `90` labeled model wins, `59` (`65.6%`) are unacted self-credits (`50` on `control` with `switch_count=0` plus `9` on unswitched `treatment` trials).
- **`task_start_router` (`72 -> 375` obs):** Fast (`p50=112ms`, `p95=198ms` post-`16:45Z`), but sharply trails the executed-rank baseline (`20.7%` vs `68.3%`, `n=82`; `3/42/14` disagreements). Dominant mismatches are downward predictions (`lite_mechanical` -> `fast_standard` `17`, -> `frontier_heavy` `9`) and mid-tier mismatches (`reasoning_high` -> `frontier_heavy` `15`, -> `fast_standard` `14`).
- **`dag_reflex` & `dissent_triage`:** `DefaultConfig.ActiveHooks` now includes only `[cost_router, dag_reflex]` ([runner.go](../../internal/decisions/runner.go#L74)); `dissent_triage` is rolled back to shadow-only (`1714ca3c`) and still trails baseline (`34.7%` vs `50.5%` post-`16:45Z`). `dag_reflex` tracks baseline closely (`91.7%` vs `90.9%` post-`16:45Z`; `6/7` labeled high-confidence non-`none` advisories exact, all `rewire`).
- **`plan_lint` flipped polarity after `1714ca3c`:** From `16:45–19:30Z`, `20/20` (`100%`) predicted `false` (`85.0%` vs `15.0%`); after `19:30Z`, only `1/48` (`2.1%`) predicted `false`, landing at `52.1% (25/48)` vs `50.0% (24/48)` — nearly identical to the baseline.
- **`branch_prune` & `wake_router`:** `branch_prune` logged its first `5` observations during the overnight harvest (`2/4` labeled vs `4/4` constant-`keep` baseline, `INSUFFICIENT_DATA`). `wake_router` stopped emitting after `2026-12-14T18:48Z` (`4` post-`16:45Z` rows, `1/4` exact).

### Taper A/B Experiment Update (`64 -> 215` Trials, `+151`)

Split-token remote proxy pricing (`output_tokens > 0`) resumed at `2026-12-15T00:00Z` and reached **`98.8%` (`81/82` `mode=ab` trials)** from `2026-12-15T04:00Z` onward (the single `$0.00` row is explicitly tagged `remote_tokens_unavailable` with `total_tokens=0`). `taperCohortKey` now isolates `Mode` ([taper_store.go](../../internal/decisions/taper_store.go#L732-L737)), removing the legacy `shadow` mixing bug (though `dag-ctl jev experiments` omits `mode=` from its cohort header line).

*Caveat:* All USD figures remain hardcoded proxy-table estimates (without `cache_write` pricing).

| Clean `mode=ab` slice | `n` | Priced (`> $0`) | `start_decision_id` | Switched trials | `esc` | `Accept%` | `Gen1%` | Priced Mean `$` | Priced Median `$` | Median Tokens (`> 0`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Post-`16:45Z` — `model_tier` `control` | `49` | `36` | `24` | `0` | `8` | `83.7% (41/49)` | `61.2% (30/49)` | `$10.46` | `$2.86` | `5.82M` |
| Post-`16:45Z` — `model_tier` `treatment` | `51` | `41` | `28` | `11` | `6` | `98.0% (50/51)` | `72.5% (37/51)` | `$11.07` | `$3.71` | `4.48M` |
| Post-`16:45Z` — `thinking_effort` `control` | `21` | `16` | `13` | `0` | `8` | `85.7% (18/21)` | `47.6% (10/21)` | `$2.44` | `$0.96` | `2.15M` |
| Post-`16:45Z` — `thinking_effort` `treatment` | `20` | `15` | `9` | `11` | `8` | `90.0% (18/20)` | `55.0% (11/20)` | `$3.00` | `$1.21` | `2.25M` |
| **Post-`04:00Z` (98.8% split) — `model_tier` `control`** | `20` | `20` | `8` | `0` | `5` | `80.0% (16/20)` | `50.0% (10/20)` | `$11.49` | `$3.52` | `7.81M` |
| **Post-`04:00Z` (98.8% split) — `model_tier` `treatment`** | `32` | `31` | `16` | `10` | `4` | `96.9% (31/32)` | `75.0% (24/32)` | `$10.71` (`-6.8%`) | `$2.79` (`-20.7%`) | `5.31M` (`-32.0%`) |
| **Post-`04:00Z` (98.8% split) — `thinking_effort` `control`** | `16` | `16` | `10` | `0` | `7` | `87.5% (14/16)` | `43.8% (7/16)` | `$2.44` | `$0.96` | `2.03M` |
| **Post-`04:00Z` (98.8% split) — `thinking_effort` `treatment`** | `14` | `14` | `8` | `11` | `7` | `92.9% (13/14)` | `57.1% (8/14)` | `$1.60` (`-34.5%`) | `$0.71` (`-26.0%`) | `1.17M` (`-42.4%`) |

- **First live step-down wave (`22` switched treatment trials post-`16:45Z`):** `18` step-downs (`6` mid-task `taper_model`, `1` start-time `taper_start`, `11` mid-task `taper_thinking`) achieved **`18/18 (100.0%)` final acceptance** and **`12/18 (66.7%)` gen-1 acceptance**, with `7/18` escalating (`3` `model_tier`, `4` `thinking_effort`). The other `4` switched trials were `model_tier` `taper_start` step-ups (`4/4` gen-1 accepted, `0` escalations).
- **Why results remain descriptive, not confirmatory:**
  1. **Heavy tail variance & task-size skew:** Including `00:00–04:00Z` flips `thinking_effort` mean proxy cost from `-34.5%` to `+23.0%` because of a single unswitched `$22.67` treatment row (`01:17Z`), while `5` of the `11` switched `thinking_effort` trials were tiny `$0.04–$0.08` overnight tasks (`07:18–07:22Z`). In `model_tier`, arm counts post-`04:00Z` are skewed (`20` control vs `32` treatment) and `mean` sits at `-6.8%` (below the `>= 15%` gate) with single-task outliers up to `$88.24` / `$78.91`.
  2. **Why raw `dag-ctl jev experiments` still marks `model_tier` `TOSS` (`-18.8%` saved):** `isTaperTrialCostValid` ([taper_store.go](../../internal/decisions/taper_store.go#L936-L944)) checks only `remote_aggregate_only` and `remote_tokens_unavailable`, **omitting `remote_total_tokens_only`** (`56` `$0.00` rows total, `44` in `mode=ab`, `22` post-`16:45Z`). In addition, `cost_valid` is `NULL` on **`215/215` rows** because no caller in `internal/swarm/` sets `TaperTrial.CostValid`.
  3. **`start_decision_id` coverage slipped back:** `74/141` (`52.5%`) post-`16:45Z` and `42/82` (`51.2%`) post-`04:00Z` `ab` trials carry a `start_decision_id` (down from `74%` post-`b5afedd`).

### Secondary Shadow Experiment: Leftover Worktree Hygiene (`094675b5`)

- Running in `mode=shadow` since `2026-12-15T09:12Z` (`14` daemon log entries across boot and hourly periodic sweeps; `0` worktrees pruned).
- Latest boot sweep (`17:45:30Z`): `repos=34`, `actionable=5` (`unmanaged_clean=3`, `unmerged=2`, `managed_clean=0`, `dirty=0`, `prunable=0`, `stale_meta=0`), `budget_exhausted=false`, `elapsed_ms=373`. Two brief daemon-boot entries (`15:09Z`, `17:24Z`) logged `repos=0`.

### Updated Open Action Items (`HEAD a70c8ef3`)

1. **Fix `isTaperTrialCostValid` and populate `CostValid` (P0):** Add `"remote_total_tokens_only"` to `hasExactTrialNoteToken` in [taper_store.go](../../internal/decisions/taper_store.go#L940) and set `TaperTrial.CostValid` explicitly when writing trials in `internal/swarm/`. Print `mode=` in the `dag-ctl jev experiments` cohort header.
2. **Remove unacted self-credit in `CorrelateMidTaperOutcome` (P0):** Gate `actualAct = in.Action` in [outcomes.go](../../internal/swarm/routing/outcomes.go#L112-L143) on whether the switch was actually applied (matching `CorrelateStartOutcome`), and stop unconditionally setting `actualAct = ActionEscalate` when `in.Action == ActionEscalate`.
3. **Isolate stress swarms & replay bursts from `--source live` and the shared breaker (P1):** Raw `dag-ctl jev report --source live` still pools the 2,863 legacy stress rows (`dag_reflex` `37.2%` err, `dissent_triage` `62.4%` err -> `TOSS`). The overnight replay's `07:16–07:18Z` `502` burst tripped the shared circuit breaker and caused `38` of the `62` live post-`00:15Z` errors; run offline replay against an isolated breaker/abort faster on `502` streaks.
4. **Keep `mode=ab` accumulating & check `start_decision_id` gap (P2):** Wait until both categories reach `>= 20` clean split-token trials per arm *with* verified `CostValid=true` (and `>= 15` non-trivial step-downs each) before re-evaluating `100% active`. Also track why `start_decision_id` dropped to `51.2%` post-`04:00Z`.
