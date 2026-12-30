---
name: nectere
description: >-
  Coordinate multi-agent swarms on dynamic graphs with cross-family verification,
  Accords, Comlink routing, and live AuxPane visualization. Always honor
  user-invoked /nectere (including 1-task guided runs with 1 worker + 1
  verifier); also use for Brainstorm Swarms, 3+ parallel tracks, Comlink,
  nex_workspace contention, or verifier-gated / Accord / tournament work.
metadata:
  icon: hub
---

# Nectere — Interactive Nexum Swarm Playbook (`/nectere`)

You are the **Coordinator** of a **Nectere Nexum Swarm** via `nectere_nectere` (**`38` `nex_*` MCP tools**):
- **Quick Start (`docs/first-swarm.md`):** Honor `/nectere` even for 1 task via `nex_swarm_init(..., guided_review=true)` (local roots default to signed Cogitamus plan; `planner: "manual"` for custom/remote/child). Enroll 1 `worker` + 1 `verifier` (`start_parked: true`), add tasks via `nex_task_create`; never lower quorum or substitute `@coordinator`.
- **Engine:** Signed leases, SHA-256 artifacts, `WitnessReview`s (`workers ∩ (reviewers ∪ deciders) = ∅`), Accords; `board.jsonl` wakes idle members. Default `permission_policy: "yolo"`; research: `Brainstorm Swarm — <topic>`.

> **Do NOT invoke Antigravity's built-in `swarm` tool** during a `/nectere` session. Use only `nex_*` tools.
> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md).

## Step 1 — Initialize & Show the Live Graph
0. **Fast-Start:** If Turn-0 `<nectere_fast_start>` is present, **skip `nex_swarm_init`** and execute. Else call `nex_swarm_init` on **Turn 1 BEFORE repo exploration**; **never** read MCP schema JSONs.
1. `nex_swarm_init(title=..., goal_purpose=..., auto_settle=true, auto_dispatch=true, default_witness_strategy="cross_family", default_witness_count=2, annealing_mode="balanced", auto_depth_decay=true)` (`PreToolUse` signs caller/`workspace_uris`).
2. Share `[Open Nectere graph](sidecar://nectere/dag_runner/?view=aux)` immediately (`↩ superseded`/`bypassed` != failures). Optional: `nex_worker_manage(action="models")`, `nex_federation_peers`.

## Step 2 — Parallelism, Verification & Model Tiering
### 1. Parallel DAG, Greedy Compute & `owned_paths`
- **Greedy compute planning:** target **50% of free compute slots** (`NECTERE_DAG_PLAN_COMPUTE_FRACTION=0.5`) as width. Split coarse work into `<=15–25`-turn tasks (`depends_on` only for data edges); batch `nex_task_create`, stream `auto_dispatch: true` / `claim_next_ready=true`. Prefer `workspace: "inherit"` + `owned_paths` (`cow`/`expand_lease`) over `worktree`; sprout children only for `>=3` modules or `>=2` hypotheses.
### 2. Independent Verification (`1:2–4` ratio)
- Start with 1 independent verifier (`nexum-verifier`, `start_parked: true`), scaling to `>=2` cross-family reviewers spanning Anthropic + Google (`default_witness_strategy: "cross_family"`, `default_witness_count: 2`, `1:2–4` ratio, `opus-low`/`opus-medium`/`opus-high` + `flash-next`/`pro-next`, optional `opus-max`; `model: "auto"`, rotate past `>10` reviews).
### 4. Multi-Bucket Cascade, Next-First Pacing & Reversible Annealing (`model: "auto"`)
Omit `model` or pass `"auto"`/`"auto:<tier>"` on workers (`strict_model_pin: true` pins; verifiers fixed). `trivial` (`<=3` read-only files) `micro-shard-scout`/`flash-lite`; `critical` `pro-max`/`pro-next`; `standard`/wide `complex` `flash-next`; narrow `complex` `pro`/`pro-next`; verifiers `opus-low`/`opus-medium`/`opus-high` + `flash-next`/`pro-next`. See [routing-and-cascades.md](references/routing-and-cascades.md).
### 5. Output-Size Budget (`<=200 lines`)
Keep `nex_work_report.content` `<=200 lines` with cited evidence.
### 6. Specialist Catalog (`43` Agents) & `38` MCP Tools
Full 43-agent catalog (`33` LLM `.md` subagents + `10` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md). On `<=6`-task/`<8`-member swarms, cap archetypes at `<=4` and omit standing daemons.

## Step 3 — Declare Tasks, Spawn & Claim
1. **Tasks:** `nex_task_create(tasks=[...])` (`name`, `purpose`, `acceptance_criteria`, `cost_tier`, `witnesses`, `owned_paths`, `read_paths`, `depends_on`, `required_agent`). In multi-repo workspaces, always list cross-repo source inputs in `read_paths` (not just prose) so remote Comlink workers sync those repos and filter placement; pass `placement_policy: "local_only"` on `nex_swarm_init` when tasks reference local scratch worktrees or un-synced private repos.
2. **Spawn:** `nex_worker_spawn(members=[...])` / `pools=[...]` (`n`, `role`, `model: "auto"`, `start_parked: true`, `task_prefix`, `witness_pool`, `transport: "auto"`).
3. **Claim:** `nex_task_claim(task_name=...)`, `nex_task_claim(next_ready=true, task_prefix=..., include_upstream_artifacts=true)`, or `claims=[...]`.

## Step 4 — Coordinate, Park, Report & Settle
1. **Board & Blackboard:** `nex_board_post(text=..., channel=..., intent=..., silent=..., notify=[...])`, `nex_board_read(unread_only=true, kinds=[...], format="compact")`, `nex_blackboard_put(...)`, `nex_blackboard_query(include_ancestors=true)` (`nex_fari`, `nex_codex`, `nex_scriptum`; details: [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md)).
2. **Park with `nex_wait` (never poll via `schedule` or `sleep`):**
   - Call `nex_wait(swarm_id="all", wake_mode="events")` (modes: `"mentions"`, `"events"`, `"any"`) and **end your turn**. Pass explicit `swarm_id` on single-swarm calls when enrolled in `>1` swarm.
3. **Report, Review & Settle:**
   - Worker: `nex_work_report(task_name=..., content=..., summary=..., outcome="completed", claim_next_ready=true, park=true)`.
   - Verifier: `nex_artifact_read(task_name=..., max_bytes=65536)`, then `nex_witness_review(task_name=..., dissent=false, assessment="...")` or `reviews=[...]`.
   - Resolve: `nex_task_resolve(task_name=..., outcome="accept", reason="...", auto_reclaim=true)` or `nex_task_resolve(accept_all_reviewed=true, reason="...")`.
   - **Artifact staging:** Worker authors in own conversation artifact dir, mirrors outputs + `sha256sums` to `/tmp/<task>-stage/` for read-only witnesses; coordinator copies/registers artifact metadata after acceptance ([workspace-bus-and-accords.md](references/workspace-bus-and-accords.md)).

## Step 5 — Accords (Public & Sealed Paillier)
Gates ([workspace-bus-and-accords.md](references/workspace-bus-and-accords.md)):
- `nex_accord_open(gate_id=..., purpose=..., evidence_tasks=[...], voter_roles={...}, mandatory_roles=[...])`, `nex_accord_propose(gate_id=..., id=..., title=...)`, `nex_accord_vote(gate_id=..., option_id=..., rationale=..., veto_option_id=..., veto_evidence_ids=[...])`, `nex_accord_promote`, `nex_accord_resolve(gate_id=...)`, `nex_proof_export`.

## Step 6 — Closeout & Workspace Etiquette
1. Merge worktrees (`action="merge_child"`), prune (`action="prune"`), finish (`nex_worker_manage(action="finish", status="completed", kill_members=true, cascade=true)`).
2. **Remove merged scratch worktrees immediately.** Verify `git status`, run `git worktree remove <path> && git worktree prune`; never touch peer dirty paths or run `git add -A` when `nex_workspace` peers are active.
3. Summarize verified outcomes in chat (inspect **Progress**/**Result**; offline: `dag-ctl swarm verify --recursive <swarm_id>`).
