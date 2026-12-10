# Multi-Bucket Cascade & Model Routing Reference (Antigravity)

Detailed routing tables supporting [SKILL.md](../SKILL.md) Step 2.4. Pass `model: "auto"` on `nex_worker_spawn` to apply width-aware tiering, 40k Flash Trust load-spreading, WTU soft-offload, and the 3-phase `BucketQuotaController` cascade automatically. Explicit pins (`MODEL_PLACEHOLDER_*` or direct aliases) remain pinned unless `allow_spillover: true` is passed. Default agent configs use call-metered `hydrogen-xhigh` (`MODEL_GEMINI_4_HYDROGEN_XHIGH`) for narrow `<6` complex workers (`nexum-worker`, `swarm-researcher`, `comlink-remote-executor`, `cross-repo-conductor`, `fractal-subswarm-architect`), `flash-next` (`MODEL_GEMINI_FLASH_NEXT`) for wide `>=6` complex workers, `standard`/untagged workers, and `dag-coordinator`, `nexum-verifier`, `batch-fast-witness`, `worktree-merge-train`, `liveness-deadlock-healer`, `topology-dag-refactorer`, `kv-prefix-primer`, `external-ci-incident-responder`, `spec-defect-renegotiator`, `split-verdict-mediator`, `constitutional-invariant-guardian`, and `federated-verifier-guild`, while `red-team-auditor` and `synthesizer` stay on `hydrogen-high` (`MODEL_GEMINI_4_HYDROGEN_HIGH`) — reserving WTU-metered `neon-high` (`MODEL_GEMINI_4_NEON_HIGH`) / `neon-xhigh` for explicit pins, critical deep reasoning, or Thermostat re-heat.

## Live Antigravity Quota Buckets

`BucketQuotaController` tracks all 6 live Antigravity buckets plus forward-compatible auto-enrollment for newly exposed models (e.g., Gemini Gemini 4 Flash Lite, OpenAI/GPT):

1. `gemini-2.5-flash-lite` (`100,000 calls / 20h`)
2. `gemini-flash-next` (`20,000 calls / 20h`, Flash Trust peer)
3. `gemini-2.5-flash` (`20,000 calls / 20h`, Flash Trust peer -> `40,000` combined calls / 20h)
4. `gemini-next-v2` (`5,000 calls / 20h`)
5. `gemini-wtu-v2` (`50,000,000 WTU / 20h`, soft-offload `<= 45%` / `>= 80k` ctx)
6. `anthropic-wtu` (`100,000,000 WTU / 20h`)

## Lite Layer Criteria & Pre-Gemini 4 Flash Lite Auto-Detection

Delegate atomic read-only `<=3`-file / single-check `trivial` shards (`cost_tier: "trivial"`, `read_only: true`) to `agent: "micro-shard-scout"` (`flash-lite`, Gemini Flash Lite today; `IsNextGenLiteModel` + `SelectHighestLiteModel` automatically outrank and promote to any healthy live `"4.0-flash-lite"` or `"4-flash-lite"` variant when exposed; aliases: `lite`, `flash-lite-high`, `flash-lite-highest`), and route `standard` shards (`cost_tier: "standard"`) to `flash-next` worker pools rather than reusing `nexum-worker`:

- **Good fit (Stage 1 Warm Recon):** repo recon, file/symbol/URL inventory, structured JSON/YAML/table extraction, entity lookups, word/line/em-dash counts, single-check smoke validations, and concise summaries (`<=200 lines`).
- **Do not route:** multi-file refactors, concurrency/crypto/architecture reasoning, adversarial witness verification, or ambiguous open-ended synthesis.

## 40k Flash Trust Load-Spreading, WTU Soft-Offload & Critical Offload

- **Flash Trust Buckets (`isFlashTrustBucket`):** `gemini-2.5-flash` (`hydrogen-{low,medium,high,xhigh}`) and `gemini-flash-next` (`flash-next`) form a shared `40,000 calls / 20h` Flash Trust pool.
- **Peer Load-Spread (`DefaultFlashTrustPeerPenalty = 0.15`), Horizon-Normalized TTR (`DefaultUrgencyHorizonHours = 6.0`) & Step-7 Guard:** When `rungIdx == 1` and both primary and candidate belong to different Flash Trust buckets, `scoreCascadeCandidate` applies `tierFitPenalty = 0.15` (instead of `0.95`), letting Headroom x TTR balance workers and Google verifiers dynamically across `gemini-flash-next` and `gemini-2.5-flash` while keeping `0.95` protection against cross-tier spillover off healthy smaller buckets like `gemini-next-v2`. Only buckets with `hoursToReset < 6.0` accelerate urgency (`0.25..6.0`), while buckets with `hoursToReset >= 6.0` share a steady `6.0h` horizon so asymmetric 20h start clocks never starve; in Step 7 (`score`), when both `prim` and `cand` are `isFlashTrustBucket` and `prim` is neither expiring `<6h` nor degraded, `score` never switches to a peer with `candPct <= primPct`.
- **Equal-Footing `selectBestFlashTrustPair` & WTU Soft-Offload (`WTUSoftOffloadPct` = `45.0%` via `NECTERE_WTU_SOFT_OFFLOAD_PCT`; `DefaultWTUOffloadCtxTokens = 80000`):** `selectBestFlashTrustPair` evaluates all rungs with `rungIdx=0` (no `0.15` bias against), putting (`flash-next`) first. When `complex-deep` primary is on `gemini-wtu-v2` (`Neon`) AND (`quotaPct <= 45%` OR `EstCtxTokens >= 80000`), routing offloads directly via `"wtu_soft_offload"` to the healthiest Flash Trust rung (`{ "flash-next",  "hydrogen-xhigh"}`), respecting mid-lease stickiness unless hard-frozen.
- **Critical Offload (`"orchestrator_offload"`):** `neon-xhigh` shares the **same `5k` `gemini-next-v2` bucket** as `neon-xhigh` rather than a separate `20k` Flash pool. When `critical` primary is `neon-xhigh` and `quotaPct <= 50.0%` (above `2%` hard floor), `"orchestrator_offload"` routes executor turns directly onto healthy **`40k` Flash Trust (`{ "flash-next",  "hydrogen-xhigh"}`, `flash-next` first)** ahead of WTU (`neon-xhigh`), reserving strictly for Op C congestion or Op D disabled-variant fallback. is also included in `critical` `opARungs` and `opCRungs` after.
- **`ModelRoleTag`:** `"complex/critical · call-metered flash trust"`; `ModelRoleTag` remains `"standard · primary flash"`. `SuggestAutoTaskCostTier` infers `CostTierStandard` for routine `mutatingTaskKeywords` when `hasComplexOrCriticalSignal` is false (keeping `impl_core -> ""`).

## Four Orthogonal Cascade Operators (`Op A / B / C / D`)

| Operator | Trigger | Behavior |
| --- | --- | --- |
| **Op A — Cross-bucket spillover & peer spread** | `DefaultFlashTrustPeerPenalty = 0.15` on Flash Trust peers (`DefaultUrgencyHorizonHours = 6.0` + Step-7 guard); 1 rung per `bucketId` when depleted (`flash-lite` ` <= 5%` via `NECTERE_LITE_QUOTA_FLOOR_PCT`) | `flash-lite` -> `flash-next` -> `hydrogen-low`; `standard`: `flash-next` -> `hydrogen-medium` -> `neon-low`; `complex-wide`: `[flash-next, hydrogen-high, hydrogen-xhigh, neon-medium, opus-medium (, overflowOnly)]`; `complex-deep`: `[neon-xhigh, flash-next, hydrogen-xhigh, neon-xhigh, opus-high (, overflowOnly)]` (with WTU soft-offload `<= 45%` / `>= 80k` ctx); `critical`: `neon-xhigh` -> `40k` Flash Trust ( at `<= 50%`) -> `neon-xhigh`, reserving `neon-xhigh` for Op C/D fallback; `google-verifier`: `[flash-next, hydrogen-high, hydrogen-xhigh, neon-xhigh, neon-high]` (fallback if absent). Mid-lease switches enforce KV-cache stickiness (`90s` cooldown, max `2` horizontal switches/lease). |
| **Op B — WTU soft effort throttle** | `2%–15%` remaining in WTU buckets | Steps down thinking effort inside WTU buckets (`neon-xhigh -> neon-high -> neon-medium -> neon-low`; `opus-high -> opus-medium -> opus-low` on `1x` Opus first). |
| **Op C — Fail-open congestion reroute** | `picker.json` (`900s` staleness fail-open), `degradedArmShare >= 0.50` | Reroutes to a distinct serving pool (`poolOverlap < 0.50`) when the target bucket is `> 15%`. |
| **Op D — Disabled-variant & Opus outage substitution** | Variant disabled or full `opus-5.5-*` outage | Steps to same/lower-weight enabled variant in the same canonical model; full `opus-5.5-*` outage falls back to `sonnet-5.2-*`, then `sonnet-5.1-{low,medium,high,max}`. |

- **Vertical capability escalation:** `flash-lite` -> `flash-next` -> `hydrogen-high` / `hydrogen-xhigh` -> `neon-xhigh` / `neon-xhigh`.

## Tier Benchmarks & Tier-Matched Verifier Slots

- **Standard (`cost_tier: "standard"` & untagged `""` non-read-only):** `flash-next` (`Gemini Flash Next`, `MODEL_GEMINI_FLASH_NEXT` — primary standard Flash-task router and Rank-2 ladder rung on the 20k `gemini-flash-next` bucket; Op A spills to `hydrogen-medium` / `neon-low`; untagged `read_only` workers default to `flash-lite`). Explicit `flash-next` pins stay pinned like `neon-xhigh` unless `allow_spillover: true`.
- **Complex narrow (`effectiveWorkerWidth < 6`):** `hydrogen-xhigh` (`MODEL_GEMINI_4_HYDROGEN_XHIGH`, call-metered 40k Flash Trust default; reserves `neon-high`/`neon-xhigh` for explicit pins, `critical` design, or Thermostat re-heat).
- **Complex wide (`effectiveWorkerWidth >= 6`):** `flash-next` (`Gemini Flash Next` — balanced across 40k Flash Trust with `hydrogen-high` and `hydrogen-xhigh`).
- **Tier-matched verifiers (`QuotaClassVerifier` in `resolveAutoModelWithQuotaClass`):**
  - Anthropic slot: `trivial` | `standard` -> `opus-low`; `complex` -> `opus-medium`; `critical` | `""` -> `opus-high` (honoring `PreferTwoToOneAnthropic`).
  - Google slot: `trivial` | `standard` | `complex` | `""` -> `flash-next`; `critical` -> `hydrogen-xhigh`. (`RoleVerifier`/`QuotaClassVerifier` with `model == ""` routes via `"auto"`.)

## 4-Stage Tapered Execution, Reversible Annealing & Spatial Depth Decay

1. **Stage 1 — Warm Recon (`trivial`):** `micro-shard-scout` (`flash-lite` or auto-promoted Gemini 4 Flash Lite) maps files, symbols, and references across atomic `<=3`-file / single-check read-only shards.
2. **Stage 2 — Crystallize (`critical`):** `neon-xhigh` (, offloading at `<= 50%` onto `40k` Flash Trust `{, }` with `flash-next` first; reserved for Op C/D fallback) authors contracts and dependency boundaries.
3. **Stage 3 — Execute (40k Flash Trust + Top-Down Reversible Annealing):**
   - `InitSwarm` defaults `annealing_mode: "balanced"` and `auto_depth_decay: true` when `auto_settle: true` (override with `"off"`, `"aggressive"`, or explicit `wtu_offload_ctx_tokens`, default `80000` / `48000` aggressive).
   - **Safe-boundary Thermostat (`SelectNextAnnealRung`):** Workers anneal downward ONLY at clean dispatch/claim boundaries (zero mid-turn interruption) when `ContractPosted` (posted `contract`/`interface_reservation`), `TasksCompleted >= 1`, `StepCount >= 12` (`6` via `ReadOnlyAnnealStepThreshold` when `read_only`/`trivial`), or WTU `EstCtxTokens >= wtu_offload_ctx_tokens`. Ladder: `Rank 4 -> {, }` -> `Rank 3 (// or @step1) -> {, }` (`flash-next` first; `gateWorkerBucketForDispatchLocked` / `ClaimTask` relax `annealMinRank` from `3` to `2` so eligible complex workers can anneal down to). Warm leases NEVER drop below Rank 2 onto unless `req.ReadOnly == true` OR (a live `IsNextGenLiteModel` is present AND `AllowLiteFloor` is true). Anthropic verifiers never anneal cross-family.
   - **Symmetric Re-Heat:** Escalating an annealed worker (`escalateMemberLocked`) re-heats back to `InitialModel`/`AnnealedFrom` and records `AnnealBlockedGen` on the active generation to prevent thrashing.
   - **Spatial Depth Decay (`initNestedChildSwarm`):** When `auto_depth_decay: true` and `req.Recursion.MaxCostTierRank == 0`, child swarms cap `MaxCostTierRank = max(2, parentRank-1)` for `depth <= 2` and `2` for `depth >= 3` (`1` if `read_only` or all tasks trivial).
4. **Stage 4 — Tier-Matched Cross-Family Verify:** Parked dual-family witnesses verify at matched cost tier (`opus-low/med/high` + `flash-next` for `trivial`/`standard`/`complex`, `hydrogen-xhigh` for `critical`).

## `anthropic-wtu` Reserve, WTU Weights & 3P-Exhausted Fallback

- Config-cited WTU token weights inside `anthropic-wtu`: `opus-5.5-*` = `1x`, `sonnet-5.2-*` = `2x`, `sonnet-5.1-*` = `2.5x`. **Never swap Opus -> Sonnet for quota relief.**
- **Hard `40%` worker reserve (`NECTERE_VERIFIER_RESERVE_PCT`, default `40`):** Workers treat `anthropic-wtu` as `overflow-only` above `40%` (blocked `<= 40%`), preserving Anthropic quota for tier-matched `cross_family` verifiers (`opus-low` / `opus-medium` / `opus-high` + `flash-next` / `hydrogen-high` / `hydrogen-xhigh`; `sonnet-high` / `sonnet-max` / `sonnet-5.1-*` only for Opus congestion or outage).
- **Automatic 3P-exhausted fallback (`<= 2%` or all 3P `Disabled`):** Both workers and verifiers cascade to an equivalent-rank Google model (`neon-xhigh` `neon-xhigh` `hydrogen-xhigh` `neon-xhigh`), with verifiers preferring a checkpoint distinct from the task's worker so `workers ∩ (reviewers ∪ deciders) = ∅` stays intact. Parked fallback verifiers auto-restore once `anthropic-wtu > 2%`. Set `require_strict_cross_family: true` on `nex_swarm_init` to block instead.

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
