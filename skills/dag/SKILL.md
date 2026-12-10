---
name: dag
description: >-
  Runs, monitors, validates, and composes autonomous Zero-HITL multi-agent DAG
  pipelines backed by Nectere (nectere), first-class scoped agents,
  Nectere Nexum Swarms (default for swarm: true), cost-optimal model routing up
  to neon-xhigh, mid-session model switching, and Nexum v2.3.1 verifiable handoffs.
---

# Nectere: Composable Multi-Agent DAG Runner (`/dag`)

Orchestrate composable DAGs of first-class Antigravity agents (`swarm-researcher`,
`red-team-auditor`, `synthesizer`, `dag-coordinator`, `nexum-worker`,
`nexum-verifier`) with **zero human in the loop**, embedded **Nectere Nexum
Swarms** (`swarm_mode: nexum`, now the default whenever `swarm: true`),
cost-optimal model tiering (`flash-lite` -> `flash-next` -> `hydrogen-high` /
`hydrogen-xhigh` -> `neon-xhigh` / `neon-xhigh`, with `BucketQuotaController`
40k Flash Trust load-spreading, WTU soft-offload, tier-matched verifiers,
Reversible Annealing, 6-bucket Op A/B/C/D cascades, and automatic 3P-exhausted
Google fallback), per-step model switching (`continue_session` / `fork_session` /
`new_session`), and encrypted Nexum v2.3.1 `TaskHandoff` / `AccordGate` ledgers.

## Opening Nectere UI

Whenever launching, inspecting, or composing a DAG in Antigravity Hub, surface the
one-click panel link:

`[Nectere](sidecar://nectere/dag_runner/?view=aux)`

## Locating `dag-ctl`

```bash
DAG_CTL="$HOME/.gemini/config/plugins/nectere/bin/dag-ctl"
[ -x "$DAG_CTL" ] || DAG_CTL="$HOME/repos/nectere/bin/dag-ctl"
```

## Commands

| Intent | Command |
| :--- | :--- |
| **Health & live models** | `"$DAG_CTL" health` / `"$DAG_CTL" models` |
| **List pipelines** | `"$DAG_CTL" list` |
| **Validate YAML DAG** | `"$DAG_CTL" validate <path/to/pipeline.yaml>` |
| **Launch a DAG run** | `"$DAG_CTL" run <pipeline_id_or_path> --input topic="..." [--input audience="..."] [--workspace "$PWD"] [--wait]` |
| **Inspect run status** | `"$DAG_CTL" status <run_id> [--json]` |
| **Cancel / Resume** | `"$DAG_CTL" cancel <run_id>` / `"$DAG_CTL" resume <run_id> [--wait]` |
| **Inspect Nexum Swarms** | `"$DAG_CTL" swarm list` / `"$DAG_CTL" swarm status <swarm_id>` / `"$DAG_CTL" swarm verify <swarm_id>` |

## Starter Pipelines (All Nectere-First)

1. **`nexum_swarm_sealed_accord`**: Interactive **Nectere Nexum Swarm**
   (`swarm_mode: nexum`, `auto_settle`, `auto_escalate`, `micro-shard-scout`
   `trivial` + `flash-next` `standard`/wide `complex` + `hydrogen-xhigh` narrow `complex` workers,
   tier-matched dual-family witnesses) culminating in a **Paillier Sealed
   Accord** (CDS94 ballots + GMR homomorphic tally) -> `synthesizer`
   (`Gemini 4 Neon (XHigh)`) brief.
2. **`swarm_then_continue`**: `swarm-researcher` running a Nectere Nexum Swarm
   (`swarm_mode: nexum`, `Gemini Flash Next`) -> continues the **exact
   same session** (`continue_session`) on **Gemini 4 Neon (XHigh)** to red-team and
   synthesize the final brief.
3. **`research_audit_synthesize`**: `swarm-researcher` (`swarm_mode: nexum`,
   `Gemini Flash Next`) -> composable
   `uses: ./components/audit_and_synthesize.yaml` sub-DAG (`red-team-auditor`
   read-only on Hydrogen High -> `synthesizer` on Hydrogen High) + automatic
   `incomplete` recovery branch (`Gemini Flash Lite`).
4. **`swarm_fork_accord`**: Nectere Nexum Swarm research (`Gemini Flash Next`) -> parallel `fork_session` into **Gemini 4 Hydrogen (High)** and
   **Claude Opus 5.5 (High)** -> Nexum `AccordGate` consensus vote (`approve`
   vs `revise`) -> unlocks **Gemini 4 Neon (XHigh)** executive synthesis or targeted
   Nectere remediation.
5. **`voice_and_ux`** (**Voice and UX**): Two-swarm Google Docs transformation
   pipeline backed by **Nectere Nexum Swarms** (`swarm_mode: nexum` for
   `voice_rewrite_swarm` and `ux_visual_rework_swarm`, using `micro-shard-scout`
   for mechanical `trivial` checks) -> composable
   `./components/voice_ux_accord_gate.yaml` cross-family AccordGate (`flash-next`
   polish nodes `revise_polish` / `split_polish`) + incomplete-progress fallback
   branches (`Gemini Flash Lite`) + optional `comlink_contact` notification.
6. **`specialist_tier0_swarm`**: Read-only `bounded_research` Wave-0 specialist
   swarm (`micro-shard-scout`, tier-matched `batch-fast-witness` starting with
   `flash-next` + `opus-low` for `trivial`/`standard`, `context-compactor-reducer`,
   `split-verdict-mediator`, `sealed-veto-councilor`) -> Stage-1 public ->
   Stage-2 sealed Paillier Accord -> `synthesizer` (`Gemini 4 Neon (XHigh)`).

## Composing a New Pipeline (`/dag compose`)

1. Write a YAML spec under `~/repos/nectere/pipelines/<name>.yaml` (or
   save via Nectere's **DAGs -> ... -> Edit YAML / New pipeline** composer into
   `$ANTIGRAVITY_EXECUTABLE_DATA_DIR/pipelines/`).
2. Always validate before running: `"$DAG_CTL" validate <file.yaml>`.
3. Key schema capabilities:
   - `session_mode`: `new_session` | `continue_session` (reuses `session_from`'s
     conversation with a new `model:`) | `fork_session` (branches in parallel).
   - `swarm: true` / `swarm_mode: nexum` (default): runs the node as a **Nectere
     Nexum Swarm** over the Two-Plane Board (`nectere_nectere` MCP tools,
     separated `nexum-worker` / `nexum-verifier` roles, `auto_settle`,
     `auto_escalate`, dual-family blocking `WitnessReview`s, public or Paillier
     sealed Accords, and optional `git worktree` isolation or `owned_paths`
     shared-FS leases). When every declared task finalizes `accepted` with
     verified `TaskHandoff`s and zero Accords remain open, the engine accepts
     the Goal-Gate deterministically without re-judging prose.
   - `swarm_mode: native`: explicit legacy opt-in for Antigravity's built-in `/swarm`
     command. Prefer `swarm_mode: nexum` for every new pipeline.
   - `uses: ./components/<subdag>.yaml` + `with: {...}`: composes reusable sub-DAGs.
   - `gates:` + `gate_dependencies:`: wires multi-reviewer Nexum `AccordGate`s.
   - `notify.comlink_contact`: optional opt-in terminal ping via `comlink-connect`.

## Best Practices for `swarm_mode: nexum` Nodes

- **Cost-Optimal Multi-Bucket Cascade & 40k Flash Trust (`hydrogen-xhigh` Default -> `neon-xhigh` / `neon-xhigh`):**
  Agent default for `nexum-worker` and `swarm-researcher` is **`Gemini 4 Hydrogen (XHigh)`**
  (`hydrogen-xhigh` / `MODEL_GEMINI_4_HYDROGEN_XHIGH`) on the call-metered 40k Flash
  Trust pool (`gemini-2.5-flash` + `gemini-flash-next`, `20,000 + 20,000 calls / 20h`);
  WTU-metered `neon-high` (`MODEL_GEMINI_4_NEON_HIGH`) / `neon-xhigh` are
  reserved for explicit pins, narrow `<= 5` deep critical lanes, or Thermostat
  re-heat via WTU soft-offload (`<= 45%` via `NECTERE_WTU_SOFT_OFFLOAD_PCT`
  or `>= 80k` est ctx tokens). `BucketQuotaController` tracks all 6 live
  buckets (`gemini-2.5-flash-lite`, `gemini-flash-next`, `gemini-2.5-flash`,
  `gemini-next-v2`, `gemini-wtu-v2`, `anthropic-wtu`) plus
  forward-compatible auto-enrollment (`IsNextGenLiteModel` auto-promotes
  exposed `Gemini 4 Flash Lite` / `Gemini 4 Flash Lite` / `4.0-flash-lite` variants above, plus
  OpenAI/GPT). Initialize with `auto_settle: true`, `auto_dispatch: true`,
  `auto_escalate: true`, `annealing_mode: "balanced"`, `auto_depth_decay: true`,
  `default_witness_strategy: "cross_family"`, `default_witness_count: 2`, and
  tag tasks with `cost_tier` (delegate atomic `<=3`-file / single-check
  read-only `trivial` shards to `agent: "micro-shard-scout"` [`flash-lite`], route `standard` shards to `flash-next` [] worker
  pools, and reserve `nexum-worker` [] for `complex` shards;
  explicit pins require `allow_spillover: true` to cascade):
  - **4-Stage Tapered Execution:**
    1. *Warm Recon (`trivial`):* `micro-shard-scout` (`flash-lite` / `auto:trivial`, auto-promotes to Gemini 4 Flash Lite) for atomic `<=3`-file / single-check recon, inventory, extraction, and concise summaries (`<=200 lines`).
    2. *Crystallize (`critical`):* `neon-xhigh` (, on the `5k` `gemini-next-v2` bucket), offloading via `"orchestrator_offload"` onto healthy **`40k` Flash Trust (, `flash-next` first)** whenever `neon-xhigh <= 50%` above hard floor `2%` (reserving `neon-xhigh`, which shares the same `5k` `gemini-next-v2` bucket as, strictly for Op C congestion or Op D disabled fallback) for contracts and high-stakes design.
    3. *Execute (40k Flash Trust + Reversible Annealing):* `standard`, untagged `""` non-read-only, and wide `complex` (`>= 6`) -> `flash-next` (`MODEL_GEMINI_FLASH_NEXT`; untagged `read_only` -> `flash-lite`); narrow `complex` (`< 6`) -> `hydrogen-xhigh`. Horizon-normalized TTR (`DefaultUrgencyHorizonHours = 6.0`) + Step-7 Flash-Trust downward-steal guard prevent 20h clock skew from starving, while `DefaultFlashTrustPeerPenalty = 0.15` and equal-footing `selectBestFlashTrustPair` balance `gemini-flash-next` and `gemini-2.5-flash`. Under `annealing_mode: "balanced"` (and `auto_depth_decay: true`), workers safely anneal top-down at turn/claim boundaries (`Rank 4 -> {, }` -> `Rank 3 -> {, }`, with `annealMinRank=2` letting eligible complex workers anneal down to, never below Rank 2 on warm leases unless `read_only: true` or Gemini 4 Flash Lite + `AllowLiteFloor`) after posting a `contract`/`interface_reservation`, completing `>= 1` task, reaching `StepCount >= 12` (`6` via `ReadOnlyAnnealStepThreshold` on `read_only`/`trivial`), or exceeding `wtu_offload_ctx_tokens` (`80k` / `48k` aggressive), while child swarms step down `MaxCostTierRank = max(2, parentRank - 1)` (`depth <= 2`) -> `Rank 2` (`depth >= 3`). Any escalation symmetrically re-heats to `InitialModel` (`AnnealBlockedGen` prevents re-annealing on the same generation).
    4. *Tier-Matched Cross-Family Verify:* Google (`flash-next` trivial/standard/complex/`""`, `hydrogen-xhigh` critical) + Anthropic (`opus-low` trivial/standard, `opus-medium` complex, `opus-high` critical; verifiers never anneal cross-family).
  Four orthogonal operators govern routing: **Op A** cross-bucket spillover (with
  `DefaultFlashTrustPeerPenalty = 0.15` across `gemini-flash-next` <-> `gemini-2.5-flash`,
  spilling `trivial <= 5%` via `NECTERE_LITE_QUOTA_FLOOR_PCT` to `flash-next`,
  `standard` from `flash-next` to `hydrogen-medium` / `neon-low`, `complex-wide`
  from `flash-next` -> `hydrogen-high` -> `hydrogen-xhigh`, `complex-deep`
  `neon-xhigh` -> `flash-next` -> `hydrogen-xhigh` with `"wtu_soft_offload"`,
  and `critical` `neon-xhigh` `<= 50%` -> 40k Flash Trust while reserving
  `neon-xhigh` for Op C/D fallback), **Op B** WTU soft effort
  throttle (`2%–15%`), **Op C** fail-open `picker.json` (`900s` staleness fail-open)
  distinct-serving-pool congestion reroute, and **Op D** same/lower-weight
  disabled-variant substitution & full-Opus outage fallback (`sonnet-5.2-*` ->
  `sonnet-5.1-{low,medium,high,max}`). Never swap Opus
  (`1x` WTU) -> Sonnet (`2x` / `2.5x`) for quota relief.
  - **`anthropic-wtu` 40% reserve & 3P-exhausted Google fallback:**
    `NECTERE_VERIFIER_RESERVE_PCT` (default `40`) keeps workers off `anthropic-wtu`
    except as `overflow-only` above `40%`. When `anthropic-wtu <= 2%` or all 3P
    variants are disabled, both workers and verifiers automatically cascade to
    equivalent-rank, checkpoint-diverse Google models and parked verifiers
    auto-restore once `anthropic-wtu > 2%` (pass `require_strict_cross_family: true`
    on `nex_swarm_init` to block instead).
  With `auto_escalate: true`, blocking witness dissents (or manual
  `nex_task_resolve(..., outcome="reject", auto_reclaim=true)`) and IDLE
  active-lease stalls automatically re-heat annealed workers (or promote failing
  workers one rung up the vertical ladder: `flash-lite` -> `flash-next` ->
  `hydrogen-high` / `hydrogen-xhigh` -> `neon-xhigh` / `neon-xhigh`) with
  zero coordinator turns.
- **Tier-Matched Dual-Family Verifiers & Batch Primitives:** Declare tasks in one batch via
  `nex_task_create(tasks=[...])` with explicit `cost_tier` (`"trivial"` |
  `"standard"` | `"complex"` | `"critical"`, plus `read_only: true` and
  `required_agent: "micro-shard-scout"` on atomic recon/check leaves; accepts
  shorthand string `depends_on` like `["t0_01"]` as well as full dependency
  objects). Spawn tier-matched cross-family verifiers **first** with `start_parked: true` (`>=1` Anthropic `opus-low`/`opus-medium`/`opus-high`
  + `>=1` Google `flash-next`/`hydrogen-high`/`hydrogen-xhigh`).
- **Work-Stealing, Output Budgets & Clean Closeout:** Target 2-5 minute
  orthogonal shards (`nex_task_claim(next_ready=true)` or `auto_dispatch: true`
  with `cost_tier` routing), keep `nex_work_report.content` within `<=200 lines`
  with `park: true`, use `nex_artifact_read(task_names=[...])` +
  `nex_witness_review(reviews=[...], park=true)` for verifier batch throughput,
  and close cleanly with
  `nex_worker_manage(action="finish", status="completed", kill_members=true)`.
