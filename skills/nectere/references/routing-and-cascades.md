# Multi-Bucket Cascade & Model Routing Reference (Antigravity)

Detailed routing tables supporting [SKILL.md](../SKILL.md) Step 2.4. Pass `model: "auto"` on `nex_worker_spawn` to apply width-aware Next-First tiering, ~10% Secondary lead pacing, WTU soft-offload, and the 3-phase `BucketQuotaController` cascade automatically. Explicit pins (`MODEL_PLACEHOLDER_*` or direct aliases) remain pinned unless `allow_spillover: true` is passed. Default agent configs favor call-metered Next models first: `pro-next` (`MODEL_GEMINI_PRO_NEXT`, 5k calls/20h) for narrow `<6` complex workers and deep/frontier specialists (`nexum-worker`, `swarm-researcher`, `red-team-auditor`, `synthesizer`, `fractal-subswarm-architect`, `cross-repo-conductor`, `accord-stage-architect`, `hypothesis-tournament-director`), and `flash-next` (`MODEL_GEMINI_FLASH_NEXT`, 20k calls/20h) for wide `>=6` complex workers, `standard`/untagged workers, and `dag-coordinator`, `nexum-verifier`, `batch-fast-witness`, `comlink-remote-executor`, `sealed-veto-councilor`, `speculative-hedge-racer`, `worktree-merge-train`, `liveness-deadlock-healer`, `topology-dag-refactorer`, `kv-prefix-primer`, `external-ci-incident-responder`, `spec-defect-renegotiator`, `split-verdict-mediator`, `constitutional-invariant-guardian`, and `federated-verifier-guild` — pacing secondary `hydrogen-*` (`gemini-2.5-flash`) and WTU-metered `neon-*` (`gemini-google-teamfood-wtu-v2`) ~10% behind Next so `Pro Next` and `Flash Next` exhaust first while Hydrogen and Neon land around `~10%`.

## Live Antigravity Quota Buckets

`BucketQuotaController` tracks all 6 live Antigravity buckets plus forward-compatible auto-enrollment for newly exposed models (e.g., Gemini Electron/Gluon, OpenAI/GPT):

1. `gemini-2.5-flash-lite` (`100,000 calls / 20h`)
2. `gemini-flash-next` (`20,000 calls / 20h`, Flash Trust peer)
3. `gemini-2.5-flash` (`20,000 calls / 20h`, Flash Trust peer -> `40,000` combined calls / 20h)
4. `gemini-next-v2` (`5,000 calls / 20h`)
5. `gemini-google-teamfood-wtu-v2` (`50,000,000 WTU / 20h`, soft-offload `<= 45%` / `>= 80k` ctx)
6. `3p-wtu-daily` (`100,000,000 WTU / 20h`)

## Lite Layer Criteria & Pre-Electron Auto-Detection

Delegate atomic read-only `<=3`-file / single-check `trivial` shards (`cost_tier: "trivial"`, `read_only: true`) to `agent: "micro-shard-scout"` (`MODEL_GEMINI_FLASH_LITE` / `flash-lite`, Gemini 3.5 Flash Lite today; `IsNextGenLiteModel` + `SelectHighestLiteModel` automatically outrank `M198` and promote to any healthy live `"electron"`, `"gluon"`, `"4.0-flash-lite"`, or `"4-flash-lite"` variant when exposed; aliases: `lite`, `flash-lite-high`, `flash-lite-highest`), and route `standard` shards (`cost_tier: "standard"`) to `flash-next` (`M381`) worker pools rather than reusing `nexum-worker` (`M674`):

- **Good fit (Stage 1 Warm Recon):** repo recon, file/symbol/URL inventory, structured JSON/YAML/table extraction, entity lookups, word/line/em-dash counts, single-check smoke validations, and concise summaries (`<=200 lines`).
- **Do not route:** multi-file refactors, concurrency/crypto/architecture reasoning, adversarial witness verification, or ambiguous open-ended synthesis.

## Next-First Lead-Lag Pacing (~10% Secondary Residual), WTU Soft-Offload & Critical Offload

- **Next Priority Tier (`isNextModelBucket`):** `gemini-next-v2` (`pro-next` `M260`, `5k calls / 20h`) and `gemini-flash-next` (`flash-next` `M381`, `20k calls / 20h`) target `0%` (hard floor `2%`) first.
- **Secondary Lead-Lag Pacing (`isSecondaryGoogleBucket`, `DefaultNextLeadMarginPct = 10.0` via `NECTERE_NEXT_LEAD_MARGIN_PCT`, `DefaultSecondaryScoreFloorPct = 10.0`):** `gemini-2.5-flash` (`hydrogen-*`, `20k calls`) and `gemini-google-teamfood-wtu-v2` (`neon-*`, `50M WTU`) compute discretionary headroom `effPct = max(0, quotaPct - 10%)` over the full `20h` TTR horizon (`DefaultUrgencyHorizonHours = 20.0`). Asymmetric scoring (`DefaultNextToSecondaryPenalty = 0.40` resisting Next->Secondary, `-DefaultSecondaryToNextBonus = -0.40` encouraging Secondary->Next, `DefaultProToFlashNextPenalty = 0.75`, `DefaultFlashNextToProPenalty = 0.45`) plus the Step-7 Next-protection guard (never steal from a healthy Next primary unless `candPct > primPct + 10%`) stop Secondary from hijacking Next across asymmetric reset windows and land `Hydrogen` and `Neon` at `~10%` when `Pro Next` and `Flash Next` hit `0%` (`2%` hard floor), at which point Op A seamlessly uses their final `10%` buffer.
- **Next-First `selectBestFlashTrustPair` & WTU Soft-Offload (`TeamfoodSoftOffloadPct` = `45.0%` via `NECTERE_TEAMFOOD_SOFT_OFFLOAD_PCT`; `DefaultWTUOffloadCtxTokens = 80000`):** `selectBestFlashTrustPair` gives Next buckets `0%` residual (`+0.05` tie-break) down to the `2%` hard floor while keeping Secondary buckets above `10%`. When `complex-deep` primary is on `gemini-google-teamfood-wtu-v2` (`Neon`) AND (`quotaPct <= 45%` OR `EstCtxTokens >= 80000`), routing offloads via `"wtu_soft_offload"` to the best call-metered rung in `{M381 "flash-next", M260 "pro-next", M674 "hydrogen-xhigh"}`, respecting mid-lease stickiness unless hard-frozen.
- **Critical & Narrow-Complex Offload (`"orchestrator_offload"` at `<= 10%`):** `DefaultCriticalOrchestratorOffloadPct = 10.0` (lowered from `50.0%` so `Pro Next` drains all the way down to `10%` instead of stalling half-full). When `critical` or `complex-deep` primary is `pro-next` (`M260`) and `quotaPct <= 10.0%` (above `2%` hard floor), `"orchestrator_offload"` routes excess turns onto `{M381 "flash-next", M674 "hydrogen-xhigh"}` (`flash-next` first), reserving `M415` (`pro-orchestrator`) strictly for `M260` Op C congestion or Op D disabled-variant fallback.
- **Role Tags:** `ModelRoleTag(M260)` = `"complex/critical · primary pro next"`, `ModelRoleTag(M381)` = `"standard · primary flash"`, `ModelRoleTag(M674)` = `"complex/critical · call-metered flash trust"`. `SuggestAutoTaskCostTier` infers `CostTierStandard` for routine `mutatingTaskKeywords` when `hasComplexOrCriticalSignal` is false (keeping `impl_core -> ""`).

## Four Orthogonal Cascade Operators (`Op A / B / C / D`)

| Operator | Trigger | Behavior |
| --- | --- | --- |
| **Op A — Cross-bucket spillover & Next-First pacing** | `DefaultNextLeadMarginPct = 10.0` (`DefaultUrgencyHorizonHours = 20.0` + Step-7 Next-protection guard); 1 rung per `bucketId` when depleted (`flash-lite` `M198 <= 5%` via `NECTERE_LITE_QUOTA_FLOOR_PCT`) | `flash-lite` (`M198`) -> `flash-next` (`M381`) -> `hydrogen-low`; `standard`: `flash-next` (`M381`) -> `hydrogen-medium` (`M484`) -> `neon-low`; `complex-wide`: `[flash-next (M381), pro-next (M260), hydrogen-high (M483), hydrogen-xhigh (M674), neon-medium (M686), opus-medium (M367, overflowOnly)]`; `complex-deep`: `[pro-next (M260), flash-next (M381), hydrogen-xhigh (M674), neon-xhigh (M684), opus-high (M370, overflowOnly)]` (with WTU soft-offload `<= 45%` / `>= 80k` ctx onto `{M381, M260, M674}`); `critical`: `pro-next` (`M260`) -> `flash-next` (`M381`) / `hydrogen-xhigh` (`M674`) at `<= 10%` -> `neon-xhigh` (`M684`), reserving `pro-orchestrator` (`M415`) for `M260` Op C/D fallback; `google-verifier`: `[flash-next (M381), pro-next (M260), pro-orchestrator (M415), hydrogen-high (M483), hydrogen-xhigh (M674), neon-high (M685)]`. Mid-lease switches enforce KV-cache stickiness (`90s` cooldown, max `2` horizontal switches/lease). |
| **Op B — WTU soft effort throttle** | `2%–15%` remaining in WTU buckets | Steps down thinking effort inside WTU buckets (`neon-xhigh -> neon-high -> neon-medium -> neon-low`; `opus-high -> opus-medium -> opus-low` on `1x` Opus first). |
| **Op C — Fail-open congestion reroute** | `picker.json` (`900s` staleness fail-open), `degradedArmShare >= 0.50` | Reroutes to a distinct serving pool (`poolOverlap < 0.50`) when the target bucket is `> 15%`. |
| **Op D — Disabled-variant & Opus outage substitution** | Variant disabled or full `opus-5.5-*` outage | Steps to same/lower-weight enabled variant in the same canonical model; full `opus-5.5-*` outage falls back to `fable-5.2-*`, then `fable-5.1-{low,medium,high,max}` (`M385`/`M386`/`M383`/`M387`). |

- **Vertical capability escalation:** `flash-lite` -> `flash-next` -> `hydrogen-high` / `hydrogen-xhigh` -> `pro-next` / `pro-orchestrator`.

## Tier Benchmarks & Tier-Matched Verifier Slots

- **Standard (`cost_tier: "standard"` & untagged `""` non-read-only):** `flash-next` (`Gemini Flash Next`, `MODEL_GEMINI_FLASH_NEXT` — primary standard Flash-task router and Rank-2 ladder rung on the 20k `gemini-flash-next` bucket; Op A spills to `hydrogen-medium` (`M484`) / `neon-low` (`M687`); untagged `read_only` workers default to `flash-lite` `M198`). Explicit `flash-next` pins stay pinned like `pro-next` unless `allow_spillover: true`.
- **Complex narrow (`effectiveWorkerWidth < 6`):** `pro-next` (`MODEL_GEMINI_PRO_NEXT`, call-metered `5k` Next primary; anneals to `flash-next` `M381` and paces `hydrogen-xhigh`/`neon-xhigh` ~10% behind Next).
- **Complex wide (`effectiveWorkerWidth >= 6`):** `flash-next` (`Gemini Flash Next` `M381`, call-metered `20k` Next primary; spills to `pro-next` `M260` / `hydrogen-high` `M483` / `hydrogen-xhigh` `M674`).
- **Tier-matched verifiers (`QuotaClassVerifier` in `resolveAutoModelWithQuotaClass`):**
  - Anthropic slot: `trivial` | `standard` -> `opus-low` (`M369`); `complex` -> `opus-medium` (`M367`); `critical` | `""` -> `opus-high` (`M370`) (honoring `PreferTwoToOneAnthropic`).
  - Google slot: `trivial` | `standard` | `complex` | `""` -> `flash-next` (`M381`); `critical` -> `pro-next` (`M260`). (`RoleVerifier`/`QuotaClassVerifier` with `model == ""` routes via `"auto"`.)

## 4-Stage Tapered Execution, Reversible Annealing & Spatial Depth Decay

1. **Stage 1 — Warm Recon (`trivial`):** `micro-shard-scout` (`flash-lite` `M198` or auto-promoted Electron/Gluon) maps files, symbols, and references across atomic `<=3`-file / single-check read-only shards.
2. **Stage 2 — Crystallize (`critical`):** `pro-next` (`M260`, offloading at `<= 10%` onto `{M381, M674}` with `flash-next` first; `M415` reserved for `M260` Op C/D fallback) authors contracts and dependency boundaries.
3. **Stage 3 — Execute (40k Flash Trust + Top-Down Reversible Annealing):**
   - `InitSwarm` defaults `annealing_mode: "balanced"` and `auto_depth_decay: true` when `auto_settle: true` (override with `"off"`, `"aggressive"`, or explicit `wtu_offload_ctx_tokens`, default `80000` / `48000` aggressive).
   - **Safe-boundary Thermostat (`SelectNextAnnealRung`):** Workers anneal downward ONLY at clean dispatch/claim boundaries (zero mid-turn interruption) when `ContractPosted` (posted `contract`/`interface_reservation`), `TasksCompleted >= 1`, `StepCount >= 12` (`6` via `ReadOnlyAnnealStepThreshold` when `read_only`/`trivial`), or WTU `EstCtxTokens >= wtu_offload_ctx_tokens`. Ladder: `Rank 4 (M260/M415/M684) -> {M381, M674}` -> `Rank 3 (M685/M686/M483 or M674@step1) -> {M381, M484}` (`flash-next` first; `gateWorkerBucketForDispatchLocked` / `ClaimTask` relax `annealMinRank` from `3` to `2` so eligible complex workers can anneal down to `M381`). Warm leases NEVER drop below Rank 2 (`M381`/`M484`) onto `M198` unless `req.ReadOnly == true` OR (a live `IsNextGenLiteModel` is present AND `AllowLiteFloor` is true). Anthropic verifiers never anneal cross-family.
   - **Symmetric Re-Heat:** Escalating an annealed worker (`escalateMemberLocked`) re-heats back to `InitialModel`/`AnnealedFrom` and records `AnnealBlockedGen` on the active generation to prevent thrashing.
   - **Spatial Depth Decay (`initNestedChildSwarm`):** When `auto_depth_decay: true` and `req.Recursion.MaxCostTierRank == 0`, child swarms cap `MaxCostTierRank = max(2, parentRank-1)` for `depth <= 2` and `2` for `depth >= 3` (`1` if `read_only` or all tasks trivial).
4. **Stage 4 — Tier-Matched Cross-Family Verify:** Parked dual-family witnesses verify at matched cost tier (`opus-low/med/high` + `flash-next` for `trivial`/`standard`/`complex`, `pro-next` for `critical`).

## `3p-wtu-daily` Reserve, WTU Weights & 3P-Exhausted Fallback

- Config-cited WTU token weights inside `3p-wtu-daily`: `opus-5.5-*` = `1x`, `fable-5.2-*` = `2x`, `fable-5.1-*` = `2.5x`. **Never swap Opus -> Fable for quota relief.**
- **Hard `40%` worker reserve (`NECTERE_VERIFIER_RESERVE_PCT`, default `40`):** Workers treat `3p-wtu-daily` as `overflow-only` above `40%` (blocked `<= 40%`), preserving Anthropic quota for tier-matched `cross_family` verifiers (`opus-low` / `opus-medium` / `opus-high` + `flash-next` / `hydrogen-high` / `hydrogen-xhigh`; `fable-high` / `fable-xhigh` / `fable-5.1-*` only for Opus congestion or outage).
- **Automatic 3P-exhausted fallback (`<= 2%` or all 3P `Disabled`):** Both workers and verifiers cascade to an equivalent-rank Google model (`pro-next` `M260` / `pro-orchestrator` `M415` / `hydrogen-xhigh` `M674` / `neon-xhigh` `M684`), with verifiers preferring a checkpoint distinct from the task's worker so `workers ∩ (reviewers ∪ deciders) = ∅` stays intact. Parked fallback verifiers auto-restore once `3p-wtu-daily > 2%`. Set `require_strict_cross_family: true` on `nex_swarm_init` to block instead.

## Single-Call Task Declaration & Multi-Pool Spawn Example

```json
nex_swarm_init(
  title="Feature Swarm",
  auto_settle=true,
  auto_dispatch=true,
  auto_escalate=true,
  annealing_mode="balanced",
  auto_depth_decay=true
)
nex_task_create(tasks=[
  {"name": "t0_map", "purpose": "Map target files", "acceptance_criteria": "<=80 line inventory", "cost_tier": "trivial", "read_only": true, "required_agent": "micro-shard-scout", "witnesses": ["ver-opus-low", "ver-flash"]},
  {"name": "t1_impl", "purpose": "Implement scoped fix", "acceptance_criteria": "Clean diff & checks", "cost_tier": "standard", "depends_on": ["t0_map"], "witnesses": ["ver-opus-low", "ver-flash"]},
  {"name": "t2_arch", "purpose": "Integrate & harden", "acceptance_criteria": "Verified cross-module invariants", "cost_tier": "complex", "depends_on": ["t1_impl"], "witnesses": ["ver-opus-med", "ver-hydro"]}
])
nex_worker_spawn(pools=[
  {"name": "ver-opus-low", "role": "verifier", "model": "opus-low", "n": 1, "start_parked": true, "brief": "Tier-matched Anthropic witness (trivial/standard)"},
  {"name": "ver-flash", "role": "verifier", "model": "flash-next", "n": 1, "start_parked": true, "brief": "Tier-matched Google witness (trivial/standard)"},
  {"name": "ver-opus-med", "role": "verifier", "model": "opus-medium", "n": 1, "start_parked": true, "brief": "Tier-matched Anthropic witness (complex)"},
  {"name": "ver-hydro", "role": "verifier", "model": "flash-next", "n": 1, "start_parked": true, "brief": "Tier-matched Google witness (complex)"},
  {"name": "scout", "role": "worker", "agent": "micro-shard-scout", "model": "flash-lite", "n": 2, "task_prefix": "t0_", "brief": "Atomic <=3-file / single-check read-only trivial shards"},
  {"name": "flash", "role": "worker", "model": "flash-next", "n": 2, "task_prefix": "t1_", "brief": "Standard Flash Next worker pool"},
  {"name": "builder", "role": "worker", "model": "auto", "n": 1, "task_prefix": "t2_", "brief": "Stage 3 40k Flash Trust complex lane with Reversible Annealing"}
])
```

- If a verifier genuinely needs a read-only CLI (such as `gdocs readonly ...`), pass `agent: "synthesizer"` with `permission_policy: "bounded_research"` while keeping `role: "verifier"` so Nexum still enforces witness separation.
- Switch a waiting worker's model mid-session without losing context via `nex_worker_manage(action="switch_model", name=..., model=...)`.
