# Multi-Bucket Cascade & Model Routing Reference (Antigravity)

Detailed routing tables supporting [SKILL.md](../SKILL.md) Step 2.4. Pass `model: "auto"` (or omit `model`, or pass `model: "auto:<tier>"`) on `nex_worker_spawn` to apply width-aware Next-First tiering, ~2% secondary lead pacing (with TTR-aware expiring-bucket drain), WTU soft-offload (`<= 10%`), critical offload (`<= 3%`), `4%` soft quota floor, and the 3-phase `BucketQuotaController` cascade automatically. Model aliases, buckets, weights, and fallback ladders are declared in `ModelProfile` (`NECTERE_MODEL_PROFILE_FILE`, falling back to `profiles/public_default.json`). A bare concrete `model` on a worker is a soft starting hint (`allow_spillover: true` implied, spillover/taper-eligible); pass `strict_model_pin: true` (or `allow_spillover: false`; `strict_model_pin: true` + `allow_spillover: true` is rejected) to hard-pin exact-model runs, while concrete verifier models stay fixed. Default agent routing favors `pro` / `pro-next` (`google-pro`) for narrow `<6` complex workers and deep/frontier specialists (`nexum-worker`, `swarm-researcher`, `red-team-auditor`, `synthesizer`, `fractal-subswarm-architect`, `cross-repo-conductor`, `accord-stage-architect`, `hypothesis-tournament-director`), and `flash` / `flash-next` (`google-flash`) for wide `>=6` complex workers, `standard`/untagged workers, and `dag-coordinator`, `nexum-verifier`, `batch-fast-witness`, `comlink-remote-executor`, `sealed-veto-councilor`, `speculative-hedge-racer`, `worktree-merge-train`, `liveness-deadlock-healer`, `topology-dag-refactorer`, `kv-prefix-primer`, `external-ci-incident-responder`, `spec-defect-renegotiator`, `split-verdict-mediator`, `constitutional-invariant-guardian`, and `federated-verifier-guild`.

## Declarative Quota Buckets (`ModelProfile`)

`BucketQuotaController` tracks all quota buckets defined in the active `ModelProfile` plus forward-compatible auto-enrollment for newly exposed catalog models:

1. `google-flash-lite` — Tier 1 (`trivial`: `flash-lite`, label `Gemini Flash Lite`)
2. `google-flash` — Tier 2 (`standard`: `flash` / `flash-next`, label `Gemini Flash`)
3. `google-pro` — Tier 3 & Tier 4 (`complex`: `pro` / `pro-high`, label `Gemini Pro`; `critical`: `pro-max` / `pro-next`, label `Gemini Pro Max`)
4. `anthropic-3p` — Cross-family 3P verifiers & overflow (`opus-low`, `opus-medium`, `opus-high`, `opus-max`, fallback `sonnet`)

## Lite Layer Criteria (`trivial`)

Delegate atomic read-only `<=3`-file / single-check `trivial` shards (`cost_tier: "trivial"`, `read_only: true`) to `agent: "micro-shard-scout"` (`flash-lite`, `Gemini Flash Lite`; `SelectHighestLiteModel` automatically prefers any higher-ranked lite variant configured in the active profile; aliases: `lite`, `flash-lite`), and route `standard` shards (`cost_tier: "standard"`) to `flash` / `flash-next` worker pools rather than reusing heavy `nexum-worker`:

- **Good fit (Stage 1 Warm Recon):** repo recon, file/symbol/URL inventory, structured JSON/YAML/table extraction, entity lookups, word/line/em-dash counts, single-check smoke validations, and concise summaries (`<=200 lines`).
- **Do not route:** multi-file refactors, concurrency/crypto/architecture reasoning, adversarial witness verification, or ambiguous open-ended synthesis.

## Primary-Lead Pacing (~2% Secondary Residual), WTU Soft-Offload & Critical Offload

- **Primary Priority Tier (`isNextModelBucket`):** Configured primary call-metered buckets (`google-flash`, `google-pro`) drain cleanly toward the `2%` hard floor first, with soft quota floor at `4%` (`DefaultSoftQuotaFloorPct = 4.0` via `NECTERE_SOFT_QUOTA_FLOOR_PCT`; hard freeze `2%`).
- **Secondary Lead-Lag Pacing (`DefaultNextLeadMarginPct = 2.0` via `NECTERE_NEXT_LEAD_MARGIN_PCT`, `DefaultSecondaryScoreFloorPct = 2.0`):** Secondary and WTU buckets compute discretionary headroom `effPct = max(0, quotaPct - 2%)` over the full `20h` TTR horizon (`DefaultUrgencyHorizonHours = 20.0`). Asymmetric lead scoring (`DefaultNextToSecondaryPenalty = 0.40`, `DefaultSecondaryToNextBonus = 0.40`) plus the Step-7 primary-protection guard prevent secondary buckets from hijacking healthy primaries across asymmetric reset windows and keep secondary reserve at `~2%` until primary headroom depletes. TTR-aware expiring-bucket drain (`<=6h` TTR and `>=1.5x` burn pace) bypasses Guard 1, and expiring Pro Next protection shields `pro-next` when `<=3h` TTR above critical offload.
- **WTU Soft-Offload (`DefaultWTUSoftOffloadPct = 10.0` via `NECTERE_WTU_SOFT_OFFLOAD_PCT`, `DefaultWTUOffloadCtxTokens = 80000`):** When a `complex` primary lands on a WTU-metered bucket and remaining quota is at or below the configured soft-offload threshold (default `10%`, bypassed when `<= 3h` TTR via `DefaultExpiringPrimaryProtectHours` so expiring headroom drains toward the `2%` hard floor) or `EstCtxTokens >= 80000`, routing offloads via `"wtu_soft_offload"` to the best call-metered rung (`flash-next`, `pro`, `pro-next`), respecting mid-lease stickiness unless hard-frozen.
- **Critical & Narrow-Complex Offload (`"orchestrator_offload"` at `<= 3%`):** `DefaultCriticalOrchestratorOffloadPct = 3.0` (via `NECTERE_CRITICAL_OFFLOAD_PCT`) lets `pro-max` / `pro-next` drain down to `3%` before offloading excess turns onto `{flash-next, pro}` while reserving profile-configured fallback rungs strictly for Op C congestion or Op D disabled-variant fallback.
- **Auto Task Cost Inference:** `SuggestAutoTaskCostTier` infers `CostTierStandard` for routine mutating tasks when no complex or critical signal is present.

## Four Orthogonal Cascade Operators (`Op A / B / C / D`)

| Operator | Trigger | Behavior |
| --- | --- | --- |
| **Op A — Cross-bucket spillover & primary pacing** | `DefaultNextLeadMarginPct = 2.0` (`DefaultUrgencyHorizonHours = 20.0` + Step-7 protection guard; `<=6h` TTR & `>=1.5x` burn pace bypasses Guard 1; `<=3h` TTR protects `pro-next` above critical offload); 1 rung per `bucketId` when depleted (`flash-lite <= 5%` via `NECTERE_LITE_QUOTA_FLOOR_PCT`; `DefaultSoftQuotaFloorPct = 4.0`) | `trivial`: `flash-lite` -> `flash` / `flash-next`; `standard`: `flash-next` -> `pro`; `complex-wide`: `[flash-next, pro, pro-high, opus-medium (overflowOnly)]`; `complex-deep`: `[pro-next, pro, flash-next, pro-max, opus-high (overflowOnly)]`; `critical`: `pro-max` / `pro-next` -> `pro` / `flash-next` at `<= 3%`; `google-verifier`: `[flash-next, pro, pro-next, pro-max]`. Mid-lease switches enforce KV-cache stickiness (`90s` cooldown, max `2` horizontal switches/lease). |
| **Op B — WTU soft effort throttle** | `<= 35%` remaining in WTU buckets (`DefaultWTUOpBFloorPct = 35.0` via `NECTERE_WTU_OP_B_FLOOR_PCT`) | Steps down thinking effort inside WTU buckets (`pro-max -> pro-high -> pro -> flash`; `opus-high -> opus-medium -> opus-low` on `1x` Opus first). |
| **Op C — Fail-open congestion reroute** | Congestion telemetry file (`NECTERE_CONGESTION_PICKER_PATH` / `NECTERE_CONGESTION_RO_PATH`, `900s` staleness fail-open), `degradedArmShare >= 0.50` | Reroutes to a distinct serving pool (`poolOverlap < 0.50`) when the target bucket is `> 4%` (`DefaultSoftQuotaFloorPct = 4.0`). |
| **Op D — Disabled-variant & Opus outage substitution** | Variant disabled or full `opus` outage | Steps to same/lower-weight enabled variant in the same canonical model; full `opus` outage falls back to enabled `sonnet` variants configured in the active `ModelProfile`. |

- **Vertical capability escalation:** `["flash-lite", "flash", "pro", "pro-max"]` (default public escalation ladder; profile overlays may extend with additional rungs).

## Tier Benchmarks & Tier-Matched Verifier Slots

- **Standard (`cost_tier: "standard"` & untagged `""` non-read-only):** `flash` / `flash-next` (`Gemini Flash` — primary standard router and Rank-2 ladder rung on `google-flash`; untagged `read_only` workers default to `flash-lite`). Concrete worker models act as soft starting hints unless `strict_model_pin: true` or `allow_spillover: false` is set.
- **Complex narrow (`effectiveWorkerWidth < 6`):** `pro` / `pro-next` (`Gemini Pro` — narrow complex primary; anneals down to `flash-next` at clean boundaries).
- **Complex wide (`effectiveWorkerWidth >= 6`):** `flash-next` (`Gemini Flash` — wide parallel primary; spills to `pro` / `pro-next`).
- **Tier-matched verifiers (`QuotaClassVerifier` in `resolveAutoModelWithQuotaClass`):**
  - Anthropic slot: `trivial` | `standard` | `""` (untagged/parked) -> `opus-low`; `complex` -> `opus-medium`; `critical` -> `opus-high` (honoring explicit `provider_family` and gating `PreferTwoToOneAnthropic` under the 40% reserve).
  - Google slot: `trivial` | `standard` | `complex` | `""` -> `flash-next`; `critical` -> `pro-next` / `pro-max`. (`RoleVerifier`/`QuotaClassVerifier` with `model == ""` routes via `"auto"`.)

## 4-Stage Tapered Execution, Reversible Annealing & Spatial Depth Decay

1. **Stage 1 — Warm Recon (`trivial`):** `micro-shard-scout` (`flash-lite`) maps files, symbols, and references across atomic `<=3`-file / single-check read-only shards.
2. **Stage 2 — Crystallize (`critical`):** `pro-max` / `pro-next` (offloading at `<= 3%` via `DefaultCriticalOrchestratorOffloadPct = 3.0` / `NECTERE_CRITICAL_OFFLOAD_PCT` onto `{flash-next, pro}`) authors contracts and dependency boundaries.
3. **Stage 3 — Execute (Multi-Bucket Pacing + Top-Down Reversible Annealing):**
   - `InitSwarm` defaults `annealing_mode: "balanced"` and `auto_depth_decay: true` when `auto_settle: true` (override with `"off"`, `"aggressive"`, or explicit `wtu_offload_ctx_tokens`, default `80000` / `48000` aggressive).
   - **Safe-boundary Thermostat (`SelectNextAnnealRung`):** Workers anneal downward ONLY at clean dispatch/claim boundaries (zero mid-turn interruption) when `ContractPosted` (posted `contract`/`interface_reservation`), `TasksCompleted >= 1`, `StepCount >= 12` (`6` via `ReadOnlyAnnealStepThreshold` when `read_only`/`trivial`), or WTU `EstCtxTokens >= wtu_offload_ctx_tokens`. Ladder steps down `Rank 4 (pro-max/pro-next) -> Rank 3 (pro/pro-high) -> Rank 2 (flash/flash-next)`. Warm leases NEVER drop below Rank 2 onto `flash-lite` unless `req.ReadOnly == true` OR `AllowLiteFloor` is true with a qualifying lite model. Anthropic verifiers never anneal cross-family.
   - **Symmetric Re-Heat:** Escalating an annealed worker (`escalateMemberLocked`) re-heats back to `InitialModel`/`AnnealedFrom` and records `AnnealBlockedGen` on the active generation to prevent thrashing.
   - **Spatial Depth Decay (`initNestedChildSwarm`):** When `auto_depth_decay: true` and `req.Recursion.MaxCostTierRank == 0`, child swarms cap `MaxCostTierRank = max(2, parentRank-1)` for `depth <= 2` and `2` for `depth >= 3` (`1` if `read_only` or all tasks trivial).
4. **Stage 4 — Tier-Matched Cross-Family Verify:** Parked dual-family witnesses verify at matched cost tier (`opus-low/medium/high` + `flash-next` for `trivial`/`standard`/`complex`, `pro-next` for `critical`).

## `anthropic-3p` Reserve, WTU Weights & 3P-Exhausted Fallback

- Model weights inside `anthropic-3p` are configured declaratively via `ModelProfile` (`opus` primary `1x`; `sonnet` outage fallback carries higher configured weight — **never swap `opus` -> higher-weight `sonnet` for quota relief**).
- **Hard `40%` worker reserve (`NECTERE_VERIFIER_RESERVE_PCT`, default `40`):** Workers treat `anthropic-3p` as `overflow-only` above `40%` (blocked `<= 40%`), preserving Anthropic quota for tier-matched `cross_family` verifiers (`opus-low` / `opus-medium` / `opus-high` + `flash-next` / `pro` / `pro-next`; `sonnet` only for Opus congestion or outage).
- **Automatic 3P-floor / exhausted fallback (`<= 15%` via `NECTERE_3P_VERIFIER_FLOOR_PCT` or all 3P `Disabled`):** Both workers and verifiers cascade to an equivalent-rank Google model (`pro-next` / `pro-max` / `pro`), with verifiers preferring a checkpoint distinct from the task's worker so `workers ∩ (reviewers ∪ deciders) = ∅` stays intact. Across the final `6h -> 1h` before bucket reset (`DefaultExpiringUrgencyHours` -> `DefaultExpiringFloorReleaseHours`), the effective 3P verifier freeze floor linearly tapers down to the `2%` hard floor (staying at the configured floor when reset time is unknown) so expiring quota is not stranded. Parked fallback verifiers auto-restore once `anthropic-3p` rises above the effective floor. Set `require_strict_cross_family: true` on `nex_swarm_init` to block instead.

## Cursor Multi-Vendor Routing (`HostCursor`, `ModelProfile: "cursor"`)

When running under the Cursor IDE/CLI host driver (`NECTERE_HOST=cursor` or Cursor environment markers; see `docs/CURSOR_DRIVER.md`), Nectere advertises `ModelProfile: "cursor"` and `CrossFamilyNative: true` and routes `model: "auto"` across Cursor's multi-vendor catalog via `DefaultCursorEscalationLadder`:

1. **Stage 1 Warm Recon (`trivial`):** `composer-2-fast` (`micro-shard-scout` / `context-compactor-reducer` emit `model: fast`, `readonly: true` in `cursor/agents/*.md`) for atomic `<=3`-file read-only shards and single checks.
2. **Stage 2 Standard Execution (`standard` & untagged non-read-only):** `gemini-3-flash` (`model: inherit` in `cursor/agents/*.md`).
3. **Stage 3 Complex Build & Synthesis (`complex`):** `claude-4.6-sonnet` (`annealing_mode: "balanced"` and `auto_depth_decay: true` step child swarms down cleanly at `depth >= 3`).
4. **Stage 4 Critical & Native Cross-Family Verification (`critical` / verifiers):** `claude-4.6-opus-max` for critical workers; independent verifiers span distinct concrete model families (`google`, `anthropic`, `openai`, `composer`).

- **Profile-Gated Catalog Isolation (`IsCursorModelCatalog`):** Catalog detection checks `ModelProfile == "cursor"` so Cursor enterprise policies restricted to `gpt-*` or `"auto"` never misclassify as OpenAI Codex.
- **Concrete Cross-Family Pairing:** Virtual `"auto"` is excluded from `cross_family` witness pairing so Cursor's `"auto"` router never satisfies cross-family independence without a distinct concrete family. When enterprise policies restrict local vendor diversity, `require_strict_cross_family: true` routes witnesses onto verified Comlink v3 `verifier_farm` peers (`PreferredHostKind` / `RequiredHostKind`).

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
  {"name": "t2_arch", "purpose": "Integrate & harden", "acceptance_criteria": "Verified cross-module invariants", "cost_tier": "complex", "depends_on": ["t1_impl"], "witnesses": ["ver-opus-med", "ver-pro"]}
])
nex_worker_spawn(pools=[
  {"name": "ver-opus-low", "role": "verifier", "model": "opus-low", "n": 1, "start_parked": true, "brief": "Tier-matched Anthropic witness (trivial/standard)"},
  {"name": "ver-flash", "role": "verifier", "model": "flash-next", "n": 1, "start_parked": true, "brief": "Tier-matched Google witness (trivial/standard)"},
  {"name": "ver-opus-med", "role": "verifier", "model": "opus-medium", "n": 1, "start_parked": true, "brief": "Tier-matched Anthropic witness (complex)"},
  {"name": "ver-pro", "role": "verifier", "model": "flash-next", "n": 1, "start_parked": true, "brief": "Tier-matched Google witness (complex)"},
  {"name": "scout", "role": "worker", "agent": "micro-shard-scout", "model": "flash-lite", "n": 2, "task_prefix": "t0_", "brief": "Atomic <=3-file / single-check read-only trivial shards"},
  {"name": "flash", "role": "worker", "model": "flash-next", "n": 2, "task_prefix": "t1_", "brief": "Standard Flash worker pool"},
  {"name": "builder", "role": "worker", "model": "auto", "n": 1, "task_prefix": "t2_", "brief": "Stage 3 complex lane with Reversible Annealing"}
])
```

- If a verifier genuinely needs a read-only CLI (such as `gdocs readonly ...`), pass `agent: "synthesizer"` with `permission_policy: "bounded_research"` while keeping `role: "verifier"` so Nexum still enforces witness separation.
- Switch a waiting worker's model mid-session without losing context via `nex_worker_manage(action="switch_model", name=..., model=...)`.
