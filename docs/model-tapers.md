# Fari model tapers

A model taper is spoken config — a readable, hash-pinned Fari 2 program that
decides how Nectere steps a worker down (or escalates it up) mid-task, what
scalar guardrails apply, and whether a directional model transition preserves
warm KV cache. Copy any `.fari` file under
[`internal/modeltaper/tapers/`](../internal/modeltaper/tapers/) to adopt or
fork the idea in your own setup.

The starter public catalog is seeded from the empirical Taper v2 transcript
audit in [taper-experiments.md](taper-experiments.md):

- **Upward escalations are never denied** (they bypass warm KV-cache break-even
  gates).
- **Same-checkpoint thinking switches bust warm KV cache** (`0/61` survival,
  `300s` TTL cliff on standard tiers; `1800s` observed cliff on `opus`), so
  warm short/medium tails stay put and long tails use `single_jump` instead of
  staircase rewrites.
- **Cross-tier `pro-max -> flash` still wins warm** (`0/15` survival, yet
  rank-2 uncached input is cheaper than rank-4 cache read).

## Try a taper lookup

```sh
go run ./cmd/nectere-tapers
go run ./cmd/nectere-tapers -model pro-max -direction down -category model_tier -ctx-tokens 150000 -remaining-calls 2
go run ./cmd/nectere-tapers -model opus-high -direction down -category thinking_effort -ctx-tokens 150000 -remaining-calls 6
go run ./cmd/nectere-tapers -pair opus-high->opus-medium
```

## Copy and compile your own taper

Every file defines three Fari 2 `decision` blocks:

1. `decision taper` — maps `(direction, category, ctx_bin, cache_state, remaining_bin)`
   (96 finite cases) to `step`, `single_jump`, `preserve_kv`, `escalate`,
   `keep`, or `deny` (only allowed on `down`).
2. `decision param` — sets bounded integer/boolean/mode defaults (`min_conf_thinking`,
   `min_conf_model`, `min_conf_escalate`, `cache_margin_pct`, `cache_ttl_sec`,
   `max_switches_per_gen`, `min_model_calls`, `min_steps`,
   `switch_cooldown_sec`, `base_rank`, `single_jump_on_bust`,
   `allow_lite_tail`, `kv_cache_preserved`, plus hot-reloadable in-process Fari
   model flags `taper_model_mode`, `cost_model_mode`, `start_model_mode`,
   `arbiter_mode` defaulting to `"active"`, and cost-control thresholds
   `budget_tight_pct`, `budget_critical_pct`, `quota_tight_pct`,
   `quota_critical_pct`).
3. `decision pair_kv` — records learned warm KV-cache survival per directional
   pair (`"from->to" -> grant "preserve" | "bust" | "unknown"`).

## In-process Fari specialists and top-level arbiter

Nectere runs three specialized in-process `.f32` models over signed
`fari/stream/v1` `uint16` token channels (`internal/cogitamus`), coordinated by
a lightweight top-level Cost & Taper Arbiter (`arbiter.f32`):

- **Cost-tier specialist (`cost_v2.f32` + `cost_v2.tsv`)** — fuses lexical
  features with structural task scope (`read_only`, `owned_paths`, dependencies,
  concurrency/security cues) without reading baseline tiers or agent identity.
- **Task-start specialist (`start_v2.f32`)** — evaluates dispatch metadata, DAG
  criticality/depth, rework, budget, and quota pressure, emitting
  `start_profile`, `expect_mid_task_taper`, and `initial_difficulty`.
- **Mid-task taper specialist (`taper_v2.f32`)** — evaluates live progress,
  errors/rework, KV-cache break-even economics, cache state, remaining calls,
  prior switches, thinking burn, budget, and quota pressure, emitting
  `taper_action`, `still_hard`, and `remaining_difficulty`.
- **Top-level Cost & Taper Arbiter (`arbiter.f32`)** — mediates all three
  specialists against cross-cutting budget/quota pressure, KV-cache economics,
  distress/rework safety, and the live Fari 2 `decision taper` policy rules.

All four models are **default ON** and hot-reloadable through the Fari 2 taper
overlay (`~/.config/nectere/model-tapers/bundle.json`) without cutting a
release. Reproduce and bit-exact verify the weights offline with:

```sh
go run ./internal/cogitamus/cmd/train-cost-taper --verify
```

Export the active collection as editable `.fari` files, customize them, and
compile a portable `fari/model-tapers/v1` overlay bundle with `tapergen`:

```sh
root="$HOME/.config/nectere/model-tapers"
go run ./cmd/nectere-tapers -export-fari "$root/tapers"
go run ./internal/modeltaper/cmd/tapergen -dir "$root/tapers" -out "$root/bundle.json"
go run ./internal/modeltaper/cmd/tapergen -dir "$root/tapers" -out "$root/bundle.json" -check
```

At startup `dag-runner` layers `$NECTERE_MODEL_TAPERS` (or
`~/.config/nectere/model-tapers/bundle.json`) onto the embedded public bundle.
Set `NECTERE_MODEL_TAPERS=builtin` to use only the public catalog. Keep
internal model names and private operator observations outside public source
control.

## Signed evidence, auto-apply optimizer, and rollback

Nectere records coordinator-signed taper receipts (`model-tapers/*.taper.json`)
and a daemon-wide hash-chained codifiable event log (`events/events.jsonl` plus
`events/latest_events.fari`) covering telemetry, KV-cache observations, Nexum
settlements, and Comlink links.

The in-process policy optimizer (`internal/policyopt`) runs pure-Go aggregation
(plus contextual bandit distillation) over both `modeltaper` and `modelguide`,
and triggers a pluggable LLM backend (waking `experimenter` / `coordinator`, or
calling a loopback-only endpoint via `NECTERE_POLICY_OPT_LLM_URL` +
`NECTERE_POLICY_OPT_LLM_MODEL`, or `decisions.FallbackDecider`) only when
actionable signals cross a threshold.

When sample and safety bounds pass (and `NECTERE_POLICY_OPT_AUTO_APPLY` is not
set to `0`), validated updates are rendered back to canonical Fari 2 `.fari`
files, atomically written to the active runtime overlay alongside a
domain-separated SHA-256 **hash-chained rollback snapshot**
(`overlay-history.jsonl` + `snapshots/`), and swapped into memory immediately
without invoking `faric` at runtime.

```sh
go run ./cmd/nectere-tapers -history
go run ./cmd/nectere-tapers -do-rollback -rollback 1
```

## Exchange across the ecosystem

- **Nexum** (`github.com/WillBeebe/nexum/v3/event`) defines the canonical
  `nexum/event/v1` signed record and hash-chain verifier.
- **Comlink** (`github.com/WillBeebe/comlink/events` and `handset`) emits
  metadata-only lifecycle events (zero speech text) and carries signed
  codifiable events. Between verified Nectere Fari peers, `comlinkbridge`
  broadcasts live `fari/stream/v1` frames (`nectere/fari-event/v1\n`) and
  stores inbound events in a separate `remote_events.jsonl` ledger; remote
  events never auto-apply local policy unless their author ID is explicitly
  pinned in `NECTERE_OPTIMIZER_TRUSTED_PEERS`.
- **Catena** mirrors the public `fari/model-tapers/v1` bundle at
  `/tapers/v1.json` with a SHA-256 checksum at `/tapers/v1.sha256`.
