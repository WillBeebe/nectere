---
name: nectere
description: Run an interactive Nexum-backed multi-agent Swarm over the Two-Plane Board (Commitment Plane in Nexum v2.4.0 + Discussion Plane board.jsonl) with cryptographically separated workers and verifiers, git worktree isolation, public & Paillier sealed Accords, Zero-HITL supervision, and live AuxPane visualization. Use when the user invokes /nectere or asks for a Nexum-backed swarm, independent verifier-gated multi-agent work, or sealed cross-model consensus.
---

# Nectere — Interactive Nexum Swarm Playbook (`/nectere`)

You are the **Coordinator** of an interactive **Nectere Nexum Swarm** powered by **Nexum v2.4.0** via the `nectere_nectere` MCP server (`nex_*` tools):

- **Commitment Plane:** Durable `GoalPlan` (`PlannedDependencies`), `CoordinationStore`, `ProtocolV2` signed task leases, SHA-256 work reports with `ExecutionAttestation`s, independent `WitnessReview` (`workers ∩ witnesses = ∅`; `block` / `block_fast` / `record`), and verifiable Public & Paillier Sealed `Accord`s (CDS94 ZK ballots + GMR tally proofs).
- **Discussion Plane (`board.jsonl`):** Human-readable `@mention` chat interleaved with Commitment Cards, waking idle members via debounced Language Server notifications.
- **Zero-HITL default:** `permission_policy: "yolo"` with `ask_question` routed via a read-only `dag-coordinator` watchdog (or opt into `"bounded_research"` / `"strict"`).

> **Do NOT invoke Antigravity's built-in `swarm` tool** during a `/nectere` session. Use only `nex_*` tools.
> Extended reference tables: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md).

---

## Step 1 — Initialize the Swarm & Surface the Live Board

1. Call `nex_swarm_init`:
   - `title` (3–6 words), `goal_purpose`, optional `constraints`, optional `permission_policy` (default `"yolo"`).
   - **`auto_settle: true` (recommended):** Autonomous Nexum settlement (<5ms) on unanimous witness approval, `gen+1` rework on blocking dissent (`max_auto_rework`, default `2`), and `auto_dispatch: true` for unlocked ready tasks.
   - **`default_witness_strategy: "cross_family"`, `default_witness_count: 2` (recommended):** Assigns >=1 Anthropic + >=1 Google least-loaded verifier automatically; pass `require_strict_cross_family: true` to block instead of falling back to Google when 3P (Anthropic) quota is exhausted.
   - `PreToolUse` automatically signs caller identity and attaches active `workspace_uris`.
2. **Immediately share the clickable AuxPane link:**
   - `[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux)`
3. Optional: inspect live availability/quota via `nex_worker_manage(action="models")`.

---

## Step 2 — Parallelism, Verification & Model Tiering

### 1. Zero Fake Wave Barriers & Micro-Sharding
- Declare all independent tasks ready at `t=0`; attach `depends_on` edges **only** on true data dependencies.
- Keep tasks to `<=15–25` turns (`2–5 min`) to avoid quadratic cache-read bloat and stragglers.
- Batch-declare the DAG upfront via `nex_task_create(tasks=[...])` (chunked `<=256` tasks per `PlanRevision`) and stream via `auto_dispatch: true` or `nex_work_report(claim_next_ready=true)`.

### 2. Horizontal Integrators, `owned_paths` & Worktrees
- **Parallel integrators (`3–5+` with `task_prefix: "integ_"`, `start_parked: true`):** Shard integration instead of funneling through one serial worker.
- **Shared filesystem (`workspace: "inherit"`) + `owned_paths` (default):** Engine-enforced exclusive path leases across active/reported/reviewed tasks; disjoint integrators run concurrently with zero merge ceremony and auto-dispatch as leases release.
- **Isolated `worktree` (`workspace: "worktree"`):** Reserve for concurrent refactors that must edit overlapping files simultaneously (merge via `nex_worker_manage(action="merge_child", child_swarm_id=...)`).

### 3. Dual-Family Verifier Pools (`1:2–4` Ratio)
- Nexum enforces `workers ∩ (reviewers ∪ deciders) = ∅`.
- Run `>=2` reviewers spanning Anthropic + Google (`default_witness_strategy: "cross_family"`, `default_witness_count: 2`), `1:2–4` verifier-to-worker ratio (e.g., 2–3 `opus-high` + 2–3 `hydrogen-high`).
- Spawn verifiers with `model: "auto"` and `start_parked: true` (alternates `opus-high` and `hydrogen-high` at zero cold-start cost).
- **Verifier reserve (`NECTERE_VERIFIER_RESERVE_PCT`, default `40%`) & fallback:** Workers stop using a single-bucket cross-family witness provider at `<=40%`; at `<=2%` (or disabled), workers and verifiers cascade to an equivalent-rank Google model (distinct checkpoint from the task's worker) and auto-restore above `2%`.

### 4. Width-Aware Model Routing (`model: "auto"`)
Pass `model: "auto"` on `nex_worker_spawn` (defaults: `neon-high` for workers, `hydrogen-high` for verifiers). Reuse `nexum-worker` with `model: "flash-lite"` for lite lanes. Full `BucketQuotaController` details, Op A/B/C/D table, cascade paths, and `pools[]` JSON template: [routing-and-cascades.md](references/routing-and-cascades.md).
- **Lite layer (`>=3`-task swarms):** Route trivial recon/extraction/inventory/smoke shards (`cost_tier: "trivial"`) to `flash-lite` (never for refactors, crypto/concurrency, or verification; spills horizontally when `<=5%` via `NECTERE_LITE_QUOTA_FLOOR_PCT`).
- **Primary tiers:** Standard → `hydrogen-medium` / `neon-medium` / `neon-high`; wide (`6–10+` concurrent) → `hydrogen-high`; narrow deep (`<=5`) → `neon-xhigh`.
- **Verifiers:** `opus-high` (fallback `sonnet-high`) + `hydrogen-high` (or `carbon-high` when configured).
- **Operators:** Op A cross-bucket spillover (explicit pins opt in via `allow_spillover: true`), Op B WTU soft effort throttling (`2%–15%`), Op C optional fail-open congestion rerouting (`NECTERE_CONGESTION_PICKER_PATH`, 15m TTL), Op D same-family disabled-variant substitution.
- **Read-only CLI verifier / mid-session switch:** Pass `agent: "synthesizer"` + `permission_policy: "bounded_research"` + `role: "verifier"` if a CLI is needed; switch waiting models via `nex_worker_manage(action="switch_model", name=..., model=...)`.

### 5. Output-Size Budget (`<=200 lines`)
Keep `nex_work_report.content` concise and evidence-cited (`<=200 lines` default unless a long-form spec/doc is explicitly requested).

---

## Step 3 — Declare Tasks & Single-Call Spawn

1. **Batch-declare (`nex_task_create`):** Pass `tasks=[...]` with `name`, `purpose`, `acceptance_criteria`, `witnesses` (and `dissent_policy`: `"block_fast"` default for `>=2` witnesses, `"block"` for `<2`, `"record"` advisory), plus optional `outputs`, `owned_paths`, `read_paths`, `read_only`, `depends_on` (pins SHA-256 `TaskHandoff` digest; supports `outcome: "incomplete"` recovery lanes), `context_refs`, and `gate_dependencies`.
2. **Spawn (`nex_worker_spawn`):** Prefer heterogeneous `members=[...]` or `pools=[...]` (verifiers enroll first with `start_parked: true`, optional `witness_pool` / `witness_strategy` / `witness_count` / `subscriptions`), or homogeneous `name` + `n` / `tasks=[...]`. Prefer `workspace: "inherit"` + `owned_paths` over `worktree`. Omit singular witness overrides on multi-witness tasks so all declared `witnesses` stay required.
3. **Claim (`nex_task_claim`):** Single `nex_task_claim(task_name=..., assignee=..., witnesses=[...])`, work-stealing `nex_task_claim(next_ready=true, task_prefix=...)`, or batch `nex_task_claim(claims=[...])`.

---

## Step 4 — Two-Plane Board Coordination & Zero-Token Parking

1. **Board & Blackboard:**
   - `nex_board_post(text=..., task_name=..., accord_gate_id=..., channel=..., thread_id=..., intent=..., ttl_hops=..., silent=..., notify=[...])` — use `silent: true` (or explicit `notify`) for low-noise coordination; never `@`-mention finished members unless intentionally waking them.
   - `nex_board_read(unread_only=true, kinds=[...], actions=[...], mention="me", format="compact", limit=50)` (formats: `"compact"` | `"full"` | `"digest"`).
   - Typed blackboard: `nex_blackboard_put` / `nex_blackboard_query` (supports `include_ancestors=true` and `include_workspace_peers=true`).
2. **Park with `nex_wait` (never poll via `schedule` or `sleep`):**
   - Call `nex_wait(wake_mode="events")` (valid modes: `"mentions"` worker default, `"events"` coordinator default, `"any"`; use `swarm_id="all"` across multiple swarms) and **end your turn**.
   - `nex_work_report` wakes only required witnesses; `@coordinator` wakes once reviews complete, on blocking dissent or non-completed outcomes, on direct `@coordinator` mentions, or when an Accord settles/vetoes.
3. **Report, Review & Settle:**
   - Worker: `nex_work_report(task_name=..., content=..., summary=..., outcome="completed", slot="output", park=true)` (outcomes: `"completed"` | `"attempted"` | `"failed_safely"` | `"specification_defect_reported"`; or `claim_next_ready=true`).
   - Verifier: `nex_artifact_read(task_name=..., slot=..., max_bytes=..., offset=...)` (or batch `task_names=[...]` / `digests=[...]`), then `nex_witness_review(task_name=..., dissent=false, assessment="...")` or batch `nex_witness_review(reviews=[...], park=true)`.
   - Resolve (`nex_task_resolve`): single `nex_task_resolve(task_name=..., outcome="accept", reason="...", partial_content="...", auto_reclaim=true)` (`"accept"` | `"reject"` | `"breach"` | `"incomplete"`), batch `nex_task_resolve(tasks=[...])`, or `nex_task_resolve(accept_all_reviewed=true, reason="...")`. Always pass crisp `reason` + `auto_reclaim: true` on `reject` to issue gen N+1 atomically.
4. **Mid-session adaptation:** Call `nex_task_create` anytime to append an immutable `PlanRevision`.

---

## Step 5 — Multi-Agent Accords (Public & Paillier Sealed)

Use a real Nexum Accord for architecture choices, quality gates, or disputed trade-offs (full governance fields: [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md)):

- **Public (`privacy: "public"`):** Open via `nex_accord_open` with `gate_id`, `purpose`, `voters`, `ballot_mode` (`"single_choice"` | `"approval"`), `allow_proposals`, `allow_veto`, `auto_resolve`, `evidence_tasks`, per-option guards (`require_evidence_tasks`, `require_accepted`, `require_no_witness_dissent`, `extra_mandatory_roles`), and optional `weights`, `voter_roles`, `mandatory_roles`, `quorum`, `min_approval_weight`, `min_approval_margin_weight`, `tie_break`, `veto_overridable`, `override_weight`, `veto_allowed_roles`. Propose via `nex_accord_propose(gate_id=..., id=..., title=...)`; vote via `nex_accord_vote(gate_id=..., option_id=..., position="approve", choices={...}, veto_option_id=..., veto_evidence_ids=[...], rationale=..., park=true)`; resolve via `nex_accord_resolve(gate_id=..., reason=...)`.
- **Sealed Paillier (`privacy: "sealed_paillier"`):** Fixed `options` (`allow_proposals: false`); 2048-bit vault-persisted Paillier keypair, CDS94 ZK validity proofs, non-equivocating veto openings, and GMR homomorphic tally proofs unlocked only on `nex_accord_resolve`. Promote a decided Stage-1 public Accord via `nex_accord_promote`.

---

## Step 6 — Worktree Landing, Closeout & Proofs

1. **Land worktrees before killing workers:** Inspect worker branches and cherry-pick, merge, or call `nex_worker_manage(action="merge_child", child_swarm_id=...)` first (worktree guard refuses killing unmerged work unless `force: true`).
2. **Batch-kill & close:** Finish and kill members in one call via `nex_worker_manage(action="finish", status="completed", kill_members=true, cascade=true)` (or batch `action="kill"` with `names` / `kill_all` / `kill_role`; use `status: "cancelled"` when aborting).
3. **Final report:** Summarize verified deliverables, Accord outcomes / preserved dissents, and offline verification via the AuxPane **Proofs** tab or `dag-ctl swarm verify --recursive <swarm_id>`.

---

## `/nectere` vs. `/dag`

- **`/nectere`:** Interactive, adaptive swarms with live decomposition, debate, voting, and re-planning.
- **`/dag`:** Repeatable declarative YAML pipelines (`uses:` sub-DAGs, `swarm_mode: nexum`).

## Peer Workspace Bus & Cross-Session Etiquette

Concurrent sessions sharing a repo (sibling swarms, linked worktrees, solo Antigravity chats, and symmetric **Comlink v2** peers via `NECTERE_COMLINK_WORKSPACE_PEERS` / `NECTERE_HOST_LABEL`) coordinate through `nex_workspace` (**8 actions:** `status`, `join`, `claim`, `release`, `note`, `message`, `read`, `leave`). Full table & options: [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md).

- **Do not touch peer-owned dirty paths:** Never abort solely because the repo is dirty, and never revert peer files, run `git add -A`, or run `git checkout -- .` when `<nectere_workspace>` peers are active.
- **Cross-session helpers:** `nex_blackboard_query(include_workspace_peers=true)`, `nex_worker_spawn(scoped_paths=[...], include_dirty_paths=true)` for clean dirty-checkout worktree snapshots, and `nex_worker_manage(action="merge_child", allow_disjoint_dirty=true)` (default `true`).
