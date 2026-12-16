# Taper v2 KV-Cache Audit & Experiment Harness Guide

This document explains the empirical KV-cache findings behind **Taper v2** and how to run `scripts/taper_ab_experiment.py` for offline KV-cache audits, controlled KV probes, `pro-next -> flash-next` cross-model A/B evaluations, and bidirectional escalation probes.

---

## 1. Why Taper v2 Is Cache-Aware & Bidirectional

Taper v1 evaluated mid-task step-downs purely from predicted difficulty and token savings, assuming thinking-effort switches were free or shared KV prefixes across rungs. Empirical mining of `2,454` session transcripts (`108,468` planner calls, `521` model transitions) and `297` `jev_taper_trials` rows in `jev_shadow.db` established five structural constraints:

1. **Thinking-effort switches bust 100% of conversation KV cache (`0/61` warm survival; `96.3% -> 0.0%` hit rate):**
   Every warm (`<300s`, no `CHECKPOINT`) thinking-effort transition within a checkpoint family (`xhigh -> high -> medium -> low` and upward `low/medium -> high/xhigh`) dropped cache hit rates from a `96.3%` median before switch to `0.0%` immediately after (`1/70` raw `cache_read_tokens > 0`, `0/61` strict warm preservation), forcing a full cold context rewrite (`93k` median `cache_bust_tokens` when `cache_read==0`). Because `CheckpointPricingRank` collapses thinking-effort rungs of one checkpoint to one shared base pricing rank (e.g. `opus-high`/`opus-medium`/`opus-low` all rank `4`, and call-metered `flash_trust` checkpoints all rank `2`), multi-step thinking tapers pay repeated cold rewrites with zero per-token rate discount.
2. **Cross-tier `pro-next -> flash-next` still wins despite cold rewrite:**
   Rank-4 (`pro-next`) cache reads cost `$1.00 / 1M` tokens, whereas rank-2 (`flash-next`) uncached input costs `$0.50 / 1M` tokens (`$0.05 / 1M` cached). Even when `pro-next -> flash-next` busts the warm KV cache (`0/15` warm survival via `auto -> flash-next`), the cold rewrite call itself is cheaper than continuing cached on `pro-next`, so `CacheBustUSD = $0.00` in `EvaluateTaperCacheBreakEven`.
3. **Static system/tool prefixes confound naive `cache_read_tokens > 0` checks:**
   First-turn cold starts across models routinely report `2k–32k` `cache_read_tokens` from shared global system/tool prefixes. Real conversation KV-cache survival requires **both** `>= 50%` retention of `prev_ctx` and `cache_read_tokens > target_cold_start_max_cr`.
4. **Revisit (`A -> B -> A`) only re-hits `A`'s stale prefix, and `300s` is the standard TTL cliff:**
   Switching `A -> B -> A` never warms `A` from `B`; `A` only hits its own earlier prefix up to the divergence point and rewrites all tokens produced during `B`. Meanwhile, same-model cache retention stays `96–99%` under `180s` (`83–89%` at `180–300s`) and drops sharply to `20–36%` past `300s` on high-throughput models (while Anthropic `opus` retains `94%` at `300–600s` and `74%` at `600–1800s` before dropping to `0%` past `1800s`).
5. **Mid-generation interrupts waste in-flight turns:**
   `8` first-visit (`10` total across all transitions) model switches immediately followed a `CANCELED` (or `ERROR`) planner response, motivating deferred planner-boundary switching via `lsclient.SessionState.ActivePlannerResponse`.

---

## 2. Empirical KV-Cache Survival Summary (Public Taxonomy)

| Transition Class | Warm (`<300s`, No Checkpoint) Survival | Median Warm Hit% | Typical Behavior | Taper v2 Policy Action |
|---|---|---|---|---|
| **Same-checkpoint thinking step-down / step-up** | `0/61` (`0.0%`) | `96.3% -> 0.0%` | Full cold context rewrite at identical checkpoint rank | Gate with `EvaluateTaperCacheBreakEven` (`1.1x` margin); prefer single-jump taper only when expected output/thinking savings beat bust cost |
| **Cross-tier `flash-lite <-> flash-next`** | `0/15` (`0.0%`) | `91.6% -> 0.0%` | Full cold rewrite; upward `flash-lite -> flash-next` is an escalation | Never block escalations (`IsEscalation=True`); block uncalibrated downward jumps into `flash-lite` unless break-even passes |
| **Cross-tier `pro-next -> flash-next`** (`auto -> flash-next` / `model_tier`) | `0/15` (`0.0%`) | `97.2% -> 0.0%` | Full cold rewrite, but `$0.50/M` uncached input < `$1.00/M` source cache read | `CacheBustUSD = $0.00`; target cohort for `--mode cross-model-ab` |
| **Cross-tier `flash-next -> tier-high`** (escalation) | `0/58` (`0.0%`) | `98.2% -> 0.0%` | Full cold rewrite (`272k` median bust) | Allowed unconditionally on escalation (`IsEscalation=True`); set `AnnealBlockedGen` to prevent ping-pong |
| **Cross-client shared-KV alias pair** (observed on one high-effort endpoint <-> `flash-next`) | `6/6` (`100.0%` sub-10m explicit) | `97.9%–99.2%` | Near-100% prefix reuse (`<=10m` TTL) | Do not assume without probing; verify per backend with `--mode kv-probe` |
| **Revisit / ping-pong (`A -> ... -> A`)** | Re-hits `A`'s prior prefix only | `39%–84%` (up to prior `A` ctx) | Rewrites all intermediate `B` tokens | Avoid `A -> B -> A` churn via `AnnealBlockedGen` and single-jump tapering |

---

## 3. Cache-Bust Break-Even Gate Math

`scripts/taper_ab_experiment.py` mirrors `internal/swarm/routing.CheckpointPricingRank` and `EvaluateTaperCacheBreakEven` (loading profile `buckets[]`, `unit`, `family`, and live `/api/models` role tags when reachable so `opus` collapses to rank `4`, WTU tiers resolve cleanly, and `flash_trust` call-metered checkpoints collapse to rank `2`):

| Rank | Representative Tier | Input (`$/M`) | Cache Read (`$/M`) | Cache Write (`$/M`) | Output (`$/M`) | Per-Call Floor (`$`) |
|---:|---|---:|---:|---:|---:|---:|
| `4` | `pro-next` / `pro-max` / `opus` / `3p_reserve` | `10.00` | `1.00` | `12.50` | `30.00` | `0.0020` |
| `3` | `pro` / `sonnet` / `codex` / `wtu_offload` | `3.00` | `0.30` | `3.75` | `12.00` | `0.0010` |
| `2` | `flash-next` / `flash` / `flash_trust` / `haiku` | `0.50` | `0.05` | `0.625` | `2.50` | `0.0003` |
| `1` | `flash-lite` | `0.10` | `0.01` | `0.125` | `0.40` | `0.0001` |

For a warm cache bust (`ContextTokens > 0`, not `CacheCold`, not `CachePreserved`):

- `CacheBustUSD = max(0, ContextTokens * (ToInputPerM - FromCacheReadPerM) / 1e6)`
- On `opus-high -> opus-medium` or `opus-medium -> opus-low` (`150k` ctx, `8` remaining calls, `1200` saved thinking tokens/call): both resolve to rank `4`, yielding `CacheBustUSD = $1.35` (`$1.485` required at `1.1x`) vs `$0.288` expected savings (`allow = false`, `blocked_by_cache_bust = true`).
- When `ToInputPerM < FromCacheReadPerM` (e.g., `pro-next -> flash-next`: `$0.50 < $1.00`), `CacheBustUSD = 0` and the first-call difference is credited into `ExpectedSavingsUSD`.
- Downward switches require `ExpectedSavingsUSD > CacheBustUSD * 1.1` (`DefaultCacheBreakEvenMargin = 1.1`).
- Upward escalations (`IsEscalation = True`) are **never** blocked by the cache-bust gate.

Retrospectively across `jev_shadow.db` mid-task switches (`n = 25`), `7/14` `thinking_effort` switches (at exact `flash_trust` rank `2`) would have been blocked by the break-even gate, while `11/11` `model_tier` (`pro-next -> flash-next`) switches pass cleanly (`0/11` blocked).

---

## 4. Using `scripts/taper_ab_experiment.py`

The script uses Python 3 standard library only and opens SQLite strictly read-only (`file:...?mode=ro` + `PRAGMA query_only = ON`).

### 4.1 `kv-audit` — Full Transcript & `jev_shadow.db` Mining

```bash
# Dry-run discovery check (prints file count & DB tables without full scan or writes)
python3 scripts/taper_ab_experiment.py --mode kv-audit --dry-run

# Full read-only audit writing JSON + Markdown reports
python3 scripts/taper_ab_experiment.py \
  --mode kv-audit \
  --out /tmp/taper-exp/kv_audit.json \
  --out-md /tmp/taper-exp/kv_audit.md
```

Optional overrides: `--db <path>`, `--transcripts-glob "<glob>"`, `--profile <profile.json>`, `--json`.

### 4.2 `kv-probe` — Controlled KV-Cache Survival Probes

Computes checkpoint-aware break-even predictions across model transition pairs (`--pairs` plus any live catalog thinking-effort pairs discovered via `/api/models`), emits minimal **3-turn isolated swarm probe specs** (`dag_runner_http_plan`), optionally audits captured probe transcripts (`--probe-transcripts`), or performs read-only live sidecar catalog/policy preflight (`--execute`):

```bash
# Dry-run probe matrix & break-even predictions at 150k context / 8 remaining calls
python3 scripts/taper_ab_experiment.py --mode kv-probe --dry-run

# Custom pairs and context size
python3 scripts/taper_ab_experiment.py \
  --mode kv-probe \
  --pairs "pro-next->flash-next,opus-high->opus-medium,flash-lite->flash-next" \
  --context-tokens 250000 \
  --remaining-calls 6 \
  --dry-run

# Offline verification on captured probe transcript files
python3 scripts/taper_ab_experiment.py \
  --mode kv-probe \
  --probe-transcripts "/tmp/taper-exp/probes/*/transcript.jsonl"
```

### 4.3 `cross-model-ab` — `pro-next -> flash-next` A/B Evaluation & Policy Control

Emits an **isolated 10-turn matched-pair swarm workload spec** (Control `pro-next` locked vs Treatment `pro-next -> flash-next` tapered), evaluates `model_tier` trials in `jev_shadow.db` with `cost_valid` filtering, **mean**, **median**, and **10%-trimmed-mean** USD/token comparisons, exact 1-df **SRM** chi-square test (`math.erfc`, alert `p < 0.001`), and Taper v2 `KEEP`/`TUNE`/`TOSS`/`INSUFFICIENT_DATA` verdicts:

```bash
# Dry-run: inspect planned A/B policy patch, CLI command, promotion gates, and DB snapshot
python3 scripts/taper_ab_experiment.py --mode cross-model-ab --dry-run

# Read-only evaluation against current jev_shadow.db
python3 scripts/taper_ab_experiment.py --mode cross-model-ab --min-trials 20

# Apply isolated A/B policy (50% treatment, start_routing=false, lite tail off) to live sidecar
python3 scripts/taper_ab_experiment.py --mode cross-model-ab --apply-policy --apply-active

# Reset runtime policy override back to env defaults
python3 scripts/taper_ab_experiment.py --mode cross-model-ab --reset-policy --apply-active
```

Promotion gates for `KEEP` on `cross-model-ab`:
1. `n >= 20` trials per arm (`control` and `treatment`), `SRM` `p >= 0.001`.
2. Quality parity: `accept_delta >= -2.0pp` and dissent-aware `gen1_accept_delta >= -2.0pp`.
3. Honest savings: both `median_cost_saved_pct >= 15%` and `trimmed_mean_cost_saved_pct >= 15%` (with invalid/unsplit `$0` remote trials excluded).

### 4.4 `escalation-probe` — Bidirectional Upward/Downward Ladder Probes

Emits an **isolated concurrency/deadlock debugging staging spec** starting on `--start-model` (default `flash-lite`), audits historical escalations (`escalation_count > 0`), checks for `A -> B -> A` switch oscillations in `switches_json`, and validates canonical upward-climbing scenarios (rank `1 -> 2`, rank `2 -> 4`, and same-checkpoint recovery climb with `IsEscalation=True` break-even bypass):

```bash
# Dry-run probe scenarios + staging spec + historical escalation summary
python3 scripts/taper_ab_experiment.py --mode escalation-probe --start-model flash-lite --dry-run

# Live read-only escalation audit from jev_shadow.db
python3 scripts/taper_ab_experiment.py --mode escalation-probe
```

---

## 5. Related Tools & Guardrails

- **Offline cohort & hook calibration audit:** `scripts/analyze_taper_replay.py --db <jev_shadow.db>`
- **CLI policy & experiment commands:** `dag-ctl jev policy [show|set|reset]` and `dag-ctl jev experiments`
- **Public repo hygiene:** Never commit internal model codenames, placeholder M-codes, legacy brand identifiers, or workstation home paths into this repository (`go test -count=1 ./internal/schema/...` enforces `TestNoInternalLeaks`).
