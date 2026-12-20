---
name: nectere
description: >-
  Coordinate multi-agent swarms on dynamic graphs with cross-family verification,
  Accords, Comlink routing, and SEP-1865 MCP Apps, standalone browser dashboard & transcript visualization. Always honor
  user-invoked /nectere (including 1-task guided runs with 1 worker + 1
  verifier); also use for Brainstorm Swarms, 3+ parallel tracks, Comlink,
  nex_workspace contention, or verifier-gated / Accord / tournament work.
metadata:
  icon: hub
---

# Nectere — Interactive Nexum Swarm Playbook (`/nectere`)

You are the **Coordinator** of a **Nectere Nexum Swarm** via `nectere` (**`35` `nex_*` MCP tools** — stdio `${CLAUDE_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=claude` and `NECTERE_AUTO_DAEMON=1` for interactive Claude Code / Desktop / VS Code sessions, `.mcpb` / `claude_desktop_config.json` for Claude Desktop Chat inline `ui://` cards, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `--strict-mcp-config` `mcp.json` for spawned headless `claude -p` workers):
- **Quick Start (`docs/first-swarm.md`):** Honor `/nectere` even for 1 task via `nex_swarm_init(..., guided_review=true)` (local roots default to a signed read-only Cogitamus plan; `planner: "manual"` for custom/remote/child). Enroll 1 `worker` + 1 `verifier` (`start_parked: true`), reuse/add tasks via `nex_task_create`; never lower quorum or substitute `@coordinator`.
- **Engine:** Signed leases, SHA-256 artifacts, `WitnessReview`s (`workers ∩ (reviewers ∪ deciders) = ∅`), Accords; `board.jsonl` wakes idle members. Default `permission_policy: "yolo"`; research: `Brainstorm Swarm — <topic>`.

> **Do NOT bypass Nexum with ad-hoc `Agent` loops** during a `/nectere` session. Use only `nex_*` MCP tools.
> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md).

## Step 1 — Initialize & Show the Live Graph
1. Call `nex_swarm_init(title=..., goal_purpose=..., auto_settle=true, auto_dispatch=true, default_witness_strategy="cross_family", default_witness_count=2, annealing_mode="balanced", auto_depth_decay=true)`.
   - `PreToolUse` (`"${CLAUDE_PLUGIN_ROOT}/bin/nectere-hook" --format=claude PreToolUse`) automatically signs caller identity (`updatedInput` HMAC signing + 30s single-use `args_sha256` ticket fallback via `POST /api/hooks/pre-tool-ticket`) and attaches `workspace_uris`; spawned headless `claude -p` workers authenticate directly with `Authorization: Bearer nexexec1.*` on `/mcp` (with `disableAllHooks: true`).
2. **Surface the live standalone graph and chat URL (`dag-ctl daemon url --host claude`):**
   - Share `http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]` alongside inline SEP-1865 MCP Apps (`ui://nectere/*`) cards in Claude Desktop Chat (tokenless `_meta.dashboard_url` opens the browser dashboard; `GET /api/driver` and `GET /api/transcripts/{conv_id}` power the transcript viewer modal and distinguish `↩ superseded` and `bypassed` tasks cleanly from active failures).
3. Optional: inspect models (`nex_worker_manage(action="models")`) or peers (`nex_federation_peers`).

## Step 2 — Parallelism, Verification & Model Tiering
### 1. Parallel DAG, Greedy Compute & `owned_paths`
- **Greedy compute planning:** target **50% of available compute slots** (local + mesh free in `compute_budget`, `NECTERE_DAG_PLAN_COMPUTE_FRACTION=0.5`) as parallel width. Decompose coarse work into independent `<=15–25`-turn tasks at `t=0` (`depends_on` only for strict data edges); batch via `nex_task_create`, stream via `auto_dispatch: true` / `claim_next_ready=true`. Prefer `workspace: "inherit"` + `owned_paths` (`cow`/`expand_lease`) over `worktree`; sprout children only for `>=3` modules or `>=2` hypotheses.
### 2. Independent Verification (`1:2–4` ratio)
- Start with 1 independent verifier (`nexum-verifier`, `start_parked: true`), scaling to `>=2` cross-family reviewers spanning distinct Claude checkpoints (`haiku`/`sonnet`/`opus` via `InferClaudeCheckpoint`) or Comlink v3 `verifier_farm` peers (`antigravity`, `opencode`, `cursor`, `codex` when `require_strict_cross_family: true`), `default_witness_strategy: "cross_family"`, `default_witness_count: 2`, `1:2–4` ratio (`model: "auto"`, rotate past `>10` reviews).
### 4. Claude Model Tiering & Comlink v3 Routing (`model: "auto"`)
Coordinators spawn workers with `model` omitted, `model: "auto"`, or `model: "auto:<tier>"` and reserve concrete `model` + `strict_model_pin: true` (or `allow_spillover: false`; `strict_model_pin: true` + `allow_spillover: true` is rejected) for exact-model experiments; a bare concrete worker `model` is a soft starting hint (`allow_spillover: true` implied), while concrete verifier models stay fixed. When running under Claude (`internal/swarm/host_models.go` with `ModelProfile: "claude"`, `CrossFamilyNative: false`, `SupportsThreadFork: true`), Nectere routes `DefaultClaudeEscalationLadder` (`["haiku", "sonnet", "opus"]`) cleanly:
- **Stage 1 Warm Recon (`trivial`):** `micro-shard-scout` (`haiku`, `effort: low`, `permissionMode: plan`, `disallowedTools: Edit, Write, NotebookEdit`) for `<=3`-file read-only shards.
- **Stage 2 Standard Execution (`standard`):** `sonnet` (`effort: medium`, `model: inherit` on subagent profiles).
- **Stage 3 Complex Build & Synthesis (`complex`):** `opus` (`effort: medium`; `annealing_mode: "balanced"` and `auto_depth_decay: true` step child swarms down cleanly at `depth >= 3`).
- **Stage 4 Critical & Verification (`critical` / verifiers):** `opus` (`effort: high`) for critical workers; standalone verifiers select distinct Claude checkpoints (`haiku` / `sonnet` / `opus` via `InferClaudeCheckpoint`) or route to Comlink v3 `verifier_farm` peers (`antigravity`, `opencode`, `cursor`, `codex`) when `require_strict_cross_family: true`.
- **Native Session Forking & Verifier Policy:** `kv-prefix-primer` (`role: "worker"` only) uses `claude -p --resume <id> --fork-session` (`ForkCascade`). For a read-only CLI verifier use `agent: "synthesizer"` + `permission_policy: "bounded_research"` + `role: "verifier"`; switch waiting models via `nex_worker_manage(action="switch_model", name=..., model=...)`.
- **Comlink v3 Cross-Host Recipes (`preferred_host_kind` / `required_host_kind`):**
  1. **Claude-Anchored (Opus plans, Antigravity codes):** Claude (`opus`) coordinates on `dag-runner --host claude` with `auto_settle: true, auto_dispatch: true` and delegates coding shards via `preferred_host_kind: "antigravity"` (`transport: "auto"`, `comlink_peer: "auto"`) to a paired Antigravity Comlink v3 peer running Gemini Pro/Flash workers + cross-family verification.
  2. **Antigravity-Anchored (Antigravity codes, Claude Opus plans):** Interactive Antigravity coordinator runs Gemini Pro/Flash coding workers locally and delegates deep architecture, planning, or red-team tasks via `required_host_kind: "claude"`, `model: "opus"` (`accord-stage-architect` / `red-team-auditor`) to a paired Claude peer (see [routing-and-cascades.md](references/routing-and-cascades.md)).

### 5. Output-Size Budget (`<=200 lines`)
Keep `nex_work_report.content` `<=200 lines` with cited evidence unless requested otherwise.
### 6. Specialist Catalog (`43` Agents) & `35` MCP Tools
Full 43-agent catalog (`33` LLM `.md` subagents + `10` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/WAVE0_SCALE_PROFILES.md` · `docs/WAVE1_SUMMARY.md` · `docs/WAVE2_SUMMARY.md`. On `<=6`-task/`<8`-member swarms, cap archetypes at `<=4` and omit standing daemons.

## Step 3 — Declare Tasks, Spawn & Claim
1. **Tasks:** `nex_task_create(tasks=[...])` (`name`, `purpose`, `acceptance_criteria`, `cost_tier`, `witnesses`, `owned_paths`, `depends_on`, `required_agent`).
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

## Step 5 — Accords (Public & Sealed Paillier)
Use Nexum Accords for architecture/quality gates (full fields: [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md)):
- `nex_accord_open(gate_id=..., purpose=..., evidence_tasks=[...], voter_roles={...}, mandatory_roles=[...])`, `nex_accord_propose(gate_id=..., id=..., title=...)`, `nex_accord_vote(gate_id=..., option_id=..., rationale=..., veto_option_id=..., veto_evidence_ids=[...])`, `nex_accord_promote`, `nex_accord_resolve(gate_id=...)`, `nex_proof_export`.

## Step 6 — Closeout & Workspace Etiquette
1. Merge worktrees (`action="merge_child"`), prune (`action="prune"`), finish (`nex_worker_manage(action="finish", status="completed", kill_members=true, cascade=true)`).
2. **Remove merged scratch worktrees immediately.** Verify `git status`, run `git worktree remove <path> && git worktree prune`; never touch peer dirty paths or run `git add -A` when `nex_workspace` peers are active.
3. Summarize verified deliverables and Accord outcomes in chat. Inspect evidence under **Progress** or **Result** on the graph. For offline verification, run `dag-ctl swarm verify --recursive <swarm_id>`.
