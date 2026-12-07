# Multi-Bucket Cascade & Model Routing Reference (Antigravity)

Detailed routing reference supporting [SKILL.md](../SKILL.md) Step 2.4. Pass `model: "auto"` on `nex_worker_spawn` to apply width-aware tiering and dynamic multi-bucket routing automatically (or pin explicitly; default agent configs use `neon-high` for workers and `hydrogen-high` for verifiers).

## Lite Layer Criteria (`>=3`-task swarms)

Always reuse `nexum-worker` with `model: "flash-lite"` (`Gemini Flash Lite`, dynamically picking the highest exposed thinking variant; aliases: `lite`, `flash-lite-high`, `flash-lite-highest`):

- **Good fit:** repo recon, file/symbol/URL inventory, structured JSON/YAML/table extraction, entity lookups, word/line/em-dash counts, smoke checks, and concise summaries (`<=200 lines`).
- **Do not route:** multi-file refactors, concurrency/crypto/architecture reasoning, adversarial witness verification, or ambiguous open-ended synthesis.

## Dynamic Multi-Bucket Quota Tracking (`BucketQuotaController`)

- **3-tier bucket resolution & auto-enrollment:** Tracks per-bucket quota dynamically via (1) host Language Server quota metadata, (2) dynamic reset-window clustering for partially consumed buckets, and (3) safe isolated per-model fallback when untouched or unknown — automatically enrolling newly exposed Google, Anthropic, and OpenAI models.
- **Four routing operators (`Op A / B / C / D`):**

| Operator | Behavior |
| --- | --- |
| **Op A — Cross-bucket quota spillover** | Spills across public Antigravity aliases (`flash-lite`, `hydrogen-low`/`medium`/`high`/`xhigh`, `neon-low`/`medium`/`high`/`xhigh`, `argon-high`, `carbon-low`/`medium`/`high`/`xhigh`, `opus-low`/`medium`/`high`/`max`, `sonnet-low`/`medium`/`high`/`max`). Explicit model pins opt into spillover via `allow_spillover: true`. |
| **Op B — Same-model WTU soft effort throttling** | Steps down thinking effort when remaining quota is `2%–15%` on token-weighted buckets. |
| **Op C — Optional fail-open congestion rerouting** | Active when `NECTERE_CONGESTION_PICKER_PATH` points to a JSON feed (15m staleness fail-open, distinct serving-pool check). |
| **Op D — Same-family disabled-variant substitution** | Substitutes an enabled variant within the same family when a target variant is disabled. |

- **Horizontal quota-exhaustion cascade:** `flash-lite` -> `hydrogen-low` -> `hydrogen-medium` -> `hydrogen-high` **strictly** as automatic fallback when Flash Lite remaining quota is `<=5%` or disabled (configurable via `NECTERE_LITE_QUOTA_FLOOR_PCT`).
- **Vertical capability escalation:** `flash-lite` -> `hydrogen-medium` -> `hydrogen-high` -> `neon-xhigh`.

## Tier Benchmarks & Verifier Reserve

- **Standard (`cost_tier: "standard"`):** `hydrogen-medium` (`Gemini 4 Hydrogen (Medium)`) or `neon-medium` / `neon-high`.
- **Wide (`6-10+` concurrent workers/integrators):** `hydrogen-high` (`Gemini 4 Hydrogen (High)` — `1.0s` median turn, high quota headroom).
- **Narrow deep (`<=5` concurrent workers):** `neon-xhigh` (`Gemini 4 Neon (XHigh)` — deep reasoning on complex edits).
- **Dual-family adversarial verifiers (`model: "auto"` alternates):** `opus-high` (`Claude Opus 5.5 (High)`, with `sonnet-high` as Anthropic fallback) + `hydrogen-high` (`Gemini 4 Hydrogen (High)`, or `carbon-high` when configured).
- **Single-bucket verifier reserve (`NECTERE_VERIFIER_RESERVE_PCT`, default `40%`):** Workers stop routing to a single-bucket cross-family witness provider once remaining quota is `<=40%`, preserving headroom so verifiers can draw down to `2%`.
- **Automatic 3P-exhausted fallback & auto-restore:** When Anthropic quota hits `<=2%` (or all Anthropic variants are disabled), both workers and verifiers automatically cascade to an equivalent-rank Google model — with verifiers preferring a checkpoint distinct from the task's worker so `workers ∩ reviewers = ∅` stays intact. Parked fallback verifiers auto-restore above `2%` (pass `require_strict_cross_family: true` on `nex_swarm_init` to block instead).

## Single-Call Multi-Pool Spawn Example

```json
nex_worker_spawn(pools=[
  {"name": "ver-opus", "role": "verifier", "model": "opus-high", "n": 1, "start_parked": true, "brief": "Adversarial Anthropic witness"},
  {"name": "ver-hydro", "role": "verifier", "model": "hydrogen-high", "n": 1, "start_parked": true, "brief": "Adversarial Google witness"},
  {"name": "scout", "role": "worker", "model": "flash-lite", "n": 2, "task_prefix": "t0_", "brief": "Trivial recon/extraction/summary shards"},
  {"name": "builder", "role": "worker", "model": "hydrogen-medium", "n": 2, "task_prefix": "t1_", "brief": "Primary implementation shards"}
])
```

- If a verifier genuinely needs a read-only CLI, pass `agent: "synthesizer"` with `permission_policy: "bounded_research"` while keeping `role: "verifier"` so Nexum still enforces witness separation.
- Switch a waiting worker's model mid-session without losing context via `nex_worker_manage(action="switch_model", name=..., model=...)`.
