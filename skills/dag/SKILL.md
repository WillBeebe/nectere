---
name: dag
description: >-
  Runs, monitors, validates, and composes autonomous Zero-HITL multi-agent DAG
  pipelines backed by Nectere (nectere), first-class scoped agents,
  Nectere Nexum Swarms (default for swarm: true), cost-optimal model routing up
  to pro-next, mid-session model switching, and Nexum v2.3.1 verifiable handoffs.
---

# Nectere: Composable Multi-Agent DAG Runner (`/dag`)

Orchestrate composable DAGs of first-class Antigravity agents (`swarm-researcher`,
`red-team-auditor`, `synthesizer`, `dag-coordinator`, `nexum-worker`,
`nexum-verifier`) with **zero human in the loop**, embedded **Nectere Nexum
Swarms** (`swarm_mode: nexum`, now the default whenever `swarm: true`),
cost-optimal model tiering (`flash-lite` -> `flash-next` -> `hydrogen-high` /
`hydrogen-xhigh` -> `pro-next` / `pro-orchestrator` `M415`, with `BucketQuotaController`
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
   (`Gemini Pro Next`) brief.
2. **`swarm_then_continue`**: `swarm-researcher` running a Nectere Nexum Swarm
   (`swarm_mode: nexum`, `Gemini Flash Next`) -> continues the **exact
   same session** (`continue_session`) on **Gemini Pro Next** to red-team and
   synthesize the final brief.
3. **`research_audit_synthesize`**: `swarm-researcher` (`swarm_mode: nexum`,
   `Gemini Flash Next`) -> composable
   `uses: ./components/audit_and_synthesize.yaml` sub-DAG (`red-team-auditor`
   read-only on Hydrogen High -> `synthesizer` on Hydrogen High) + automatic
   `incomplete` recovery branch (`Gemini 3.5 Flash Lite`).
4. **`swarm_fork_accord`**: Nectere Nexum Swarm research (`Gemini Flash Next`) -> parallel `fork_session` into **Gemini 4 Hydrogen (High)** and
   **Claude Opus 5.5 (High)** -> Nexum `AccordGate` consensus vote (`approve`
   vs `revise`) -> unlocks **Gemini Pro Next** executive synthesis or targeted
   Nectere remediation.
5. **`voice_and_ux`** (**Voice and UX**): Two-swarm Google Docs transformation
   pipeline backed by **Nectere Nexum Swarms** (`swarm_mode: nexum` for
   `voice_rewrite_swarm` and `ux_visual_rework_swarm`, using `micro-shard-scout`
   for mechanical `trivial` checks) -> composable
   `./components/voice_ux_accord_gate.yaml` cross-family AccordGate (`flash-next`
   polish nodes `revise_polish` / `split_polish`) + incomplete-progress fallback
   branches (`Gemini 3.5 Flash Lite`) + optional `comlink_contact` notification.
6. **`specialist_tier0_swarm`**: Read-only `bounded_research` Wave-0 specialist
   swarm (`micro-shard-scout`, tier-matched `batch-fast-witness` starting with
   `flash-next` + `opus-low` for `trivial`/`standard`, `context-compactor-reducer`,
   `split-verdict-mediator`, `sealed-veto-councilor`) -> Stage-1 public ->
   Stage-2 sealed Paillier Accord -> `synthesizer` (`Gemini Pro Next`).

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

- **Multi-Bucket Cascade, 40k Flash Trust & Annealing (`skills/nectere/references/routing-and-cascades.md`):**
  Initialize with `auto_settle: true`, `auto_dispatch: true`, `auto_escalate: true`, `annealing_mode: "balanced"`, `auto_depth_decay: true`, `default_witness_strategy: "cross_family"`, `default_witness_count: 2`. Tag tasks with `cost_tier`: route atomic `<=3`-file read-only `trivial` shards to `micro-shard-scout` (`flash-lite`, auto-promoting to Electron/Gluon), `standard` / wide `complex` (`>=6`) / Google verifiers to `flash-next`, narrow `complex` (`<6`) to `hydrogen-xhigh` (`MODEL_GEMINI_4_HYDROGEN_XHIGH`), and `critical` bottlenecks to `pro-next` (offloading `<=50%` to 40k Flash Trust; `pro-orchestrator` `M415` reserved for Op C/D fallback) while reserving WTU `neon-high` (`MODEL_GEMINI_4_NEON_HIGH`) / `neon-xhigh` for explicit pins, deep critical lanes, or Thermostat re-heat (`<=45%` / `>=80k` ctx WTU offload). `BucketQuotaController` coordinates all 6 buckets, Op A/B/C/D cascades (never swap Opus `1x` -> Fable `2x`/`2.5x` for quota relief), the `40%` `3p-wtu-daily` reserve, and automatic 3P-exhausted Google fallback; `auto_escalate: true` re-heats annealed workers or promotes vertically on blocking witness dissents (`auto_reclaim`) and stalls.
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
