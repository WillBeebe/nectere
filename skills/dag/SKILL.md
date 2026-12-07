---
name: dag
description: >-
  Runs, monitors, validates, and composes autonomous Zero-HITL multi-agent DAG
  pipelines backed by Nectere (nectere), first-class scoped agents,
  Nectere Nexum Swarms (default for swarm: true), cost-optimal model routing up
  to neon-xhigh, mid-session model switching, and Nexum v2.4.0 verifiable handoffs.
---

# Nectere: Composable Multi-Agent DAG Runner (`/dag`)

Orchestrate composable DAGs of first-class Antigravity agents (`swarm-researcher`,
`red-team-auditor`, `synthesizer`, `dag-coordinator`, `nexum-worker`,
`nexum-verifier`) with **zero human in the loop**, embedded **Nectere Nexum
Swarms** (`swarm_mode: nexum`, now the default whenever `swarm: true`),
cost-optimal model tiering (`flash-lite` -> `hydrogen-medium` -> `hydrogen-high` ->
`neon-xhigh`, with `hydrogen-low` -> `hydrogen-medium` -> `hydrogen-high` as
horizontal quota-exhaustion fallback), per-step model switching (`continue_session` / `fork_session` /
`new_session`), and encrypted Nexum v2.4.0 `TaskHandoff` / `AccordGate` ledgers.

## Opening Nectere UI

Whenever launching, inspecting, or composing a DAG in Antigravity, surface the
one-click panel link:

`[Nectere](sidecar://nectere/dag_runner/?view=aux)`

## Locating `dag-ctl`

```bash
DAG_CTL="$HOME/.gemini/config/plugins/nectere/bin/dag-ctl"
[ -x "$DAG_CTL" ] || DAG_CTL="$HOME/repos/nectere/bin/dag-ctl"
[ -x "$DAG_CTL" ] || DAG_CTL="$(command -v dag-ctl || true)"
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
   (`swarm_mode: nexum`, `auto_settle`, `auto_escalate`, dual-family witnesses)
   culminating in a **Paillier Sealed Accord** (CDS94 ballots + GMR homomorphic
   tally) -> `synthesizer` (`Gemini 4 Neon (XHigh)`) brief.
2. **`swarm_then_continue`**: `swarm-researcher` running a Nectere Nexum Swarm
   (`swarm_mode: nexum`) -> continues the **exact same session**
   (`continue_session`) on **Gemini 4 Neon (XHigh)** to red-team and synthesize the
   final brief.
3. **`research_audit_synthesize`**: `swarm-researcher` (`swarm_mode: nexum`) ->
   composable `uses: ./components/audit_and_synthesize.yaml` sub-DAG
   (`red-team-auditor` read-only on Hydrogen High -> `synthesizer` on Hydrogen
   High) + automatic `incomplete` recovery branch.
4. **`swarm_fork_accord`**: Nectere Nexum Swarm research -> parallel
   `fork_session` into **Gemini 4 Hydrogen (High)** and **Claude Opus 5.5
   (High)** -> Nexum `AccordGate` consensus vote (`approve` vs `revise`) ->
   unlocks **Gemini 4 Neon (XHigh)** executive synthesis or targeted Nectere
   remediation.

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
   - `notify.comlink_contact`: optional opt-in terminal ping via Comlink.

## Best Practices for `swarm_mode: nexum` Nodes

- **Cost-Optimal Model Ladder (Cheapest Capable -> `neon-xhigh`):** Agent default
  for `nexum-worker` and `swarm-researcher` is **`Gemini 4 Neon (High)`**
  (`neon-high`). For cost-optimal swarms, initialize
  with `auto_settle: true`, `auto_dispatch: true`, `auto_escalate: true`,
  `default_witness_strategy: "cross_family"`, `default_witness_count: 2`, and
  tag tasks with `cost_tier` (always reusing `nexum-worker` with
  `model: "flash-lite"` for lite shards, keeping the 6 canonical agents):
  - `trivial` -> `flash-lite` (`auto:trivial`, dynamically picks
    the highest live Gemini Flash Lite variant) for recon, file/URL inventory,
    structured extraction, concise summaries, and mechanical shards. Spills
    horizontally to `hydrogen-low` -> `hydrogen-medium` -> `hydrogen-high`
    **strictly** as automatic quota-exhaustion fallback when Flash Lite
    remaining quota `<=5%` or disabled (via `NECTERE_LITE_QUOTA_FLOOR_PCT`).
  - `standard` -> `hydrogen-medium` (`Gemini 4 Hydrogen (Medium)`)
  - `complex` -> `hydrogen-high` (`Gemini 4 Hydrogen (High)`) or `neon-high`
  - `critical` -> `neon-xhigh` (`Gemini 4 Neon (XHigh)`, top-tier audit/synthesis)
  With `auto_escalate: true`, blocking witness dissents (or manual
  `nex_task_resolve(..., outcome="reject", auto_reclaim=true)`) and IDLE
  active-lease stalls automatically promote the failing worker one rung up the
  vertical ladder (`flash-lite` -> `hydrogen-medium` -> `hydrogen-high` ->
  `neon-xhigh`) with zero coordinator turns.
- **Multi-Bucket Quota Cascade (`BucketQuotaController`) & Routing Operators (`Op A/B/C/D`):**
  - *3-tier dynamic bucket resolution:* Uses host Language Server quota metadata, dynamic reset-window clustering for partially consumed buckets, and safe isolated per-model fallback when untouched/unknown, while automatically enrolling newly exposed Google, Anthropic, and OpenAI models.
  - *4 orthogonal operators:* **Op A** cross-bucket quota spillover across public Antigravity aliases (`allow_spillover: true` opts explicit pins into spillover), **Op B** same-model WTU soft effort throttling (`2%–15%` on token-weighted buckets), **Op C** opt-in fail-open congestion rerouting via `NECTERE_CONGESTION_PICKER_PATH` JSON feed (15m staleness fail-open, distinct serving-pool check), and **Op D** same-family disabled-variant substitution.
  - *Verifier reserve & 3P fallback:* `NECTERE_VERIFIER_RESERVE_PCT` (default `40%`) keeps workers off a single-bucket cross-family witness provider while verifiers draw down to `2%`. When Anthropic quota reaches `<=2%` (or all Anthropic variants are disabled), workers and verifiers cascade to an equivalent-rank, checkpoint-diverse Google model (keeping `workers ∩ reviewers = ∅`), and parked fallback verifiers auto-restore when quota recovers `>2%` (pass `require_strict_cross_family: true` on `nex_swarm_init` to block instead).
- **Dual-Family Verifiers & Batch Primitives:** Declare tasks in one batch via
  `nex_task_create(tasks=[...])` (accepts shorthand string `depends_on` like
  `["t0_01"]` as well as full dependency objects). Spawn cross-family verifiers
  **first** with `start_parked: true` (`>=1` Anthropic such as `opus-low` or
  `opus-high` + `>=1` Google `hydrogen-high`).
- **Work-Stealing, Output Budgets & Clean Closeout:** Target 2-5 minute
  orthogonal shards (`nex_task_claim(next_ready=true)` or `auto_dispatch: true`
  with `cost_tier` routing), keep `nex_work_report.content` within `<=200 lines`
  with `park: true`, use `nex_artifact_read(task_names=[...])` +
  `nex_witness_review(reviews=[...], park=true)` for verifier batch throughput,
  and close cleanly with
  `nex_worker_manage(action="finish", status="completed", kill_members=true)`.
