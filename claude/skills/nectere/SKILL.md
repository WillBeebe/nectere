---
name: nectere
description: >-
  Run a coordinated multi-agent swarm on dynamic graphs inside one shared
  codebase with independent cross-family verification, optional sealed or
  threshold Accords, Comlink multi-machine routing, and
  SEP-1865 MCP Apps, standalone browser dashboard & transcript visualization. Use when the user invokes
  /nectere, requests a Brainstorm Swarm for deep research, or needs
  3+ parallel tracks, cross-host Comlink execution, dirty
  multi-session repo contention via nex_workspace, or independent verifier-gated,
  Accord, or tournament work. Do NOT use for 1-2 file edits or single subagents.
metadata:
  icon: hub
---

# Nectere — Interactive Nexum Swarm Playbook (`/nectere`)

You are the **Coordinator** of an interactive **Nectere Nexum Swarm** via the `nectere` MCP server (**`34` `nex_*` MCP tools** — stdio `${CLAUDE_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=claude` and `NECTERE_AUTO_DAEMON=1` for interactive Claude Code / Desktop / VS Code sessions, `.mcpb` / `claude_desktop_config.json` for Claude Desktop Chat inline `ui://` cards, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `--strict-mcp-config` `mcp.json` for spawned headless `claude -p` workers):

## Quick Start — First Local Task (`docs/first-swarm.md`)

1. Call `nex_swarm_init` with a title, goal and `guided_review: true` for local work. Share the live graph link.
2. Use `nex_worker_spawn` for a `worker` and an independent verifier (role `verifier`, `start_parked: true`). For role defaults, leave `agent` omitted. Use `zero-token-gate-witness` only for one pinned artifact digest with execution consent.
3. Pin the verifier in `witnesses` with `nex_task_create` and state acceptance criteria. The worker calls `nex_task_claim`, then `nex_work_report`.
4. Check `nex_swarm_status` for signed reviews. Keep missing reviews open. Never reduce quorum or substitute the coordinator. `NECTERE_GUIDED_REVIEW=1` guards all local swarms. Settle via `nex_task_resolve` or auto-settlement. Verify with `dag-ctl swarm verify <swarm_id> --pretty`.

### Brainstorm Swarm

For deep research, follow the `swarm-researcher` pattern and title the run `Brainstorm Swarm — <topic>`. Have low-cost models gather evidence in parallel, then ask larger models to investigate gaps and contradictions. Cite verified findings and flag open questions.

### Core Architecture & References

- **Commitment Plane:** Durable `GoalPlan` (`default` or `ShardedGoalStore`), `ProtocolV2`/`ProtocolSpecV3` signed task leases, hash-chained `StreamingWorkReport` checkpoints + SHA-256 `ExecutionAttestation`s, independent `WitnessReview` with `CausalSoDGraph` fork/delegator taint checks & graded review severity (`advisory|minor|major|critical|blocking`), and verifiable Public / `sealed_paillier` / `two_phase_sealed` / non-custodial `(t,n)-threshold_paillier` `Accord`s anchored under Raft / HotStuff BFT `EpochCommit` QCs.
- **Discussion Plane (`board.jsonl`):** `@mention` chat and Commitment Cards wake idle members via debounced Language Server notifications.
- **Zero-HITL default:** `permission_policy: "yolo"` with user clarification routed via a read-only `dag-coordinator` watchdog (or opt into `"bounded_research"` / `"strict"`).

> **Do NOT bypass Nexum with ad-hoc `Agent` loops** during a `/nectere` session. Use only `nex_*` MCP tools.
> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md).

---

## Step 1 — Initialize the Swarm & Show the Live Graph

1. Call `nex_swarm_init`:
   - `title` (3–6 words), `goal_purpose`, optional `constraints`, optional `permission_policy` (default `"yolo"`).
   - **`auto_settle: true` (recommended):** Autonomous Nexum settlement (<5ms) on unanimous witness approval, `gen+1` rework on blocking dissent (`max_auto_rework`, default `3`), `auto_dispatch: true` for unlocked ready tasks, and **Top-Down Reversible Annealing** (`annealing_mode: "balanced"`, `auto_depth_decay: true`, `parent_mid_task_comlink_enabled: true` for default parent-driven mid-task tapering across local and Comlink workers, `wtu_offload_ctx_tokens: 80000`; `"aggressive"` for `48k` WTU offload, or `"off"`).
   - **`default_witness_strategy: "cross_family"`, `default_witness_count: 2` (recommended at scale):** Assigns >=1 Anthropic + >=1 Google least-loaded verifier; cascades to checkpoint-diverse Google models when `cross-family verifier quota <= 15%` (`NECTERE_3P_VERIFIER_FLOOR_PCT`, default `15%`; `require_strict_cross_family: true` to block instead).
   - **Nested, path-lease & Wave-2 options:** `path_lease_mode` (`"downgrade_to_read_on_report"` default | `"hold_through_review"` | `"release_on_report"`), `parent_swarm_id`, `parent_task_name`, `budget_share`, `inherit_verifiers` (default `true` for children), `idle_ttl_seconds` (`900`), `ttl_seconds`, `path_envelope` (NX-5 attenuated `SubLease`), `recursion_policy`, `tree_budget` (NX-4 `chargeledger`), `allow_prefix_steal_after_sec` (`0` = disabled), and `constitutional_l0` (immutable Layer-0 root locked by `ErrConstitutionalLock`).
   - **Storage/caches & scale options (`NX-6` / `v3`):** `goal_store_mode` (`"default"` | `"sharded"` or `NECTERE_GOAL_STORE=sharded` with `shard_count`), `protocol_version` (`2` | `3`), `consensus_mode` (`"single"` | `"majority"` Raft | `"bft"` HotStuff BFT, `authority_members`, `threshold_t`, `threshold_n`), SQLite WAL with lock-free `readDB` pools (`NECTERE_STORE_BACKEND=sqlite`), or PostgreSQL (`NECTERE_POSTGRES_DSN`).
   - `PreToolUse` (`"${CLAUDE_PLUGIN_ROOT}/bin/nectere-hook" --format=claude PreToolUse`) automatically signs caller identity (`updatedInput` HMAC signing + 30s single-use `args_sha256` ticket fallback via `POST /api/hooks/pre-tool-ticket`) and attaches `workspace_uris`; spawned headless `claude -p` workers authenticate directly with `Authorization: Bearer nexexec1.*` on `/mcp` (with `disableAllHooks: true`).
2. **Surface the live standalone graph and chat URL (`dag-ctl daemon url --host claude`):**
   - Share `http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]` alongside inline SEP-1865 MCP Apps (`ui://nectere/*`) cards in Claude Desktop Chat (tokenless `_meta.dashboard_url` opens the browser dashboard; `GET /api/driver` and `GET /api/transcripts/{conv_id}` power the transcript viewer modal and distinguish `↩ superseded` and `bypassed` tasks cleanly from active failures).
3. Optional: inspect live availability/quota via `nex_worker_manage(action="models")`.

---

## Step 2 — Parallelism, Verification & Model Tiering

### 1. Zero Fake Wave Barriers & Micro-Sharding
- Declare all independent tasks ready at `t=0`; attach `depends_on` edges **only** on true data dependencies.
- Keep tasks to `<=15–25` turns (`2–5 min`) to avoid quadratic cache-read bloat and stragglers.
- Batch-declare the DAG upfront via `nex_task_create(tasks=[...])` (`<=256` tasks/`PlanRevision`) and stream via `auto_dispatch: true` or `nex_work_report(claim_next_ready=true)`.

### 2. Horizontal Integrators, `owned_paths` & Nested Sub-Swarms
- **Parallel integrators (`3–5+` with `task_prefix: "integ_"`, `start_parked: true`):** Shard integration instead of funneling through one serial worker.
- **Shared filesystem (`workspace: "inherit"`) + `owned_paths` / `read_paths` / `read_only` (default):** Engine-enforced exclusive path leases; under `downgrade_to_read_on_report`, write leases downgrade on report and release on `accept`, waking queued peers with zero merge ceremony.
- **Isolated `worktree` (`workspace: "worktree"`):** Use only when concurrent workers must edit overlapping files (merge child worktrees via `nex_worker_manage(action="merge_child", child_swarm_id=...)`).
- **When to Sprout a Child Sub-Swarm:**
  - *Do directly:* `<=2` files, `<3` coupled steps, `depth >= max_depth`, or `<25%` budget left.
  - *Sprout* via `nex_swarm_init(parent_task_name=..., auto_settle=true, auto_dispatch=true, inherit_verifiers=true)` for `>=3` disjoint sub-modules under narrowed `path_envelope`, `>=2` competing hypotheses (call `nex_worker_manage(action="prune", child_swarm_id=..., reason=..., keep_partial=true)` on losers), or isolated worktree/Accord sub-scopes. Finish/prune children (`auto_finish_children=true` or `nex_worker_manage(action="finish", cascade=true)`) before reporting the parent task.

### 3. Scaling beyond one independent verifier
- Preserve explicit `witnesses`, `default_witness_count` and `require_strict_cross_family: true`.
- Nexum enforces `workers ∩ (reviewers ∪ deciders) = ∅` tree-wide (inherited pool verifiers attach lazily).
- Expand the pool when policy or workload requires it.
  - Run `>=2` reviewers spanning distinct Claude checkpoints (`haiku`/`sonnet`/`opus` via `InferClaudeCheckpoint`) or true cross-family Comlink v3 `verifier_farm` peers (`antigravity`, `opencode`, `cursor`, `codex` when `require_strict_cross_family: true`), `default_witness_strategy: "cross_family"`, `default_witness_count: 2`, `1:2–4` verifier-to-worker ratio, tier-matched by task cost. Multi-witness tasks default to `dissent_policy: "block_fast"` with `witness:<task>` calibration and optional `challenge_assessment`.
- Spawn verifiers with `model: "auto"` and `start_parked: true` (verifiers never anneal cross-family); rotate past `>10` reviews.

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
Cite evidence in `nex_work_report.content`. Exceed 200 lines only for explicitly requested long-form documents.

### 6. Specialist Catalog (`43` Agents), `34` MCP Tools & Kernel Enforcement
Full 43-agent catalog (`33` LLM `.md` subagents + `10` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/WAVE0_SCALE_PROFILES.md` · `docs/WAVE1_SUMMARY.md` · `docs/WAVE2_SUMMARY.md`.
- Of 6 core profiles, start with `nexum-worker` and `nexum-verifier`. For the 27 specialists and 10 helpers, explain the match before naming an `agent` (`docs/agent-catalog.md`). Reserve `micro-shard-scout` for small read-only checks. `GET /api/agents/inventory` lists availability including flat prompts. `GET /api/agents` lists runtime descriptors. Neither grants authority. Block unmet `required_agent`, `capability_tags`, `witnesses` or `strict_model_pin`.
- **Zero-Token Exec Agents (`10` Style #3):** `zero-token-gate-witness`, `crypto-proof-verifier`, `throughput-pacer-daemon`, `tree-budget-treasurer`, `binding-actuation-executor`, `comlink-mesh-broker`, `comlink-event-sentinel`, `brokered-verify-worker`, `threshold-decrypt-custodian`, and `bft-authority-node` run via `transport: "exec"` (`nexexec1.*` HMAC, `0` LLM tokens). Hybrid `liveness-deadlock-healer` pairs `bin/nectere-exec --role liveness-detector` with `swap_stalled_witness` and `break_review_pin_livelock`.
- **Wave-2 Highlights (`NX-1..NX-6`, `CL-1..CL-4`, `34` MCP Tools):**
  - `NX-1`/`NX-2`: `auto_actuate_binding`, `evidence_protocols`, `allow_successors`/`successor_specs`, `EffectAdapter`, AEAD Outbox, and capability-gated **`nex_external_effect`**.
  - `NX-3`: Binary CDS94 OR-proofs (`3.78x` smaller), incremental Accord snapshots, pre-warmed Paillier key pool (`NECTERE_PAILLIER_KEY_POOL_SIZE`), raised scale caps (`256` participants / `4096` events / `2048` tasks / `128` gates), and read-only **`nex_proof_export`**.
  - `NX-4`..`NX-6`: Deterministic `chargeledger` (**`nex_budget_transfer`**), L1–L5 dynamic steering (**`nex_steer`**, immutable L0 `ErrConstitutionalLock`), attenuated `SubLease` (`NX-5`), PostgreSQL/SQLite WAL (`NX-6`).
  - `CL-1..CL-4`: `transport: "auto"` / `comlink_peer: "auto"`, `max_calls=128`, signed `introduction.Profile` + **`nex_federation_peers`**, and bounded Ed25519 `ActionCard` escalations.
  - `kv-prefix-primer` (`bb-21`): Safe strictly as `role: "worker"` for sibling `RoleWorker` `fork_from` calls (`RoleVerifier` `fork_from` hard-banned).
- **Small-swarm floor (`<=4` archetypes) & recovery precedence:** On swarms with `<=6` tasks or `<8` members, cap active archetypes at `<=4` and omit standing daemons. Triage stuck `gen>=2` tasks as `liveness-deadlock-healer` -> `split-verdict-mediator` -> `spec-defect-renegotiator` (`outcome: "specification_defect_reported"`).

---

## Cooperation

- Declare one primary output and one optional policy pin in `nex_task_create`. Confirm sharing approval. Nectere derives the deliverable and proof and rechecks both at acceptance.
- In the daemon's `NECTERE_REPRODUCTION_DIR`, pin `reproduction_sha256` from `dag-ctl reproduce --policy FILE`. Repeat with `--evidence FILE --owner FILE --witness FILE`. Report `sha256:<owner digest>` as content.
- Pin `aggregation_sha256` from `dag-ctl aggregate --input FILE` with approved study and keys. Report full JSON with signed summaries.
- Use `nex_federation_peers(forum=true)` with `NECTERE_FORUM_INPUT` for discovery only.
- Read `reports/` with Legatus. Preview `dag-ctl recheck --graph vestigium.json --bindings FILE --plan`.

---

## Step 3 — Declare Tasks & Single-Call Spawn

1. **Batch-declare (`nex_task_create`):** Pass `tasks=[...]` (`<=256` tasks/`PlanRevision`) with `name`, `purpose`, `acceptance_criteria`, `cost_tier` (`"trivial"` | `"standard"` | `"complex"` | `"critical"`), `witnesses` (`dissent_policy`: `"block_fast"` for `>=2` witnesses, `"block"` for `<2`, `"record"` advisory), optional `outputs` (multi-slot e.g. `["output", "test_patch"]`), `required_agent` / `capability_tags`, `owned_paths`, `read_paths`, `read_only`, `depends_on` (SHA-256 `TaskHandoff`), non-blocking `context_refs`, and `gate_dependencies`.
2. **Spawn (`nex_worker_spawn`, up to `512` members):**
   - Use automatic model routing unless testing an exact model (`strict_model_pin: true` or `allow_spillover: false`). Codex explicit pins stay hard.
   - At scale, use `members=[...]` or `pools=[...]`. Enroll verifiers first with `start_parked: true`. Optional fields include `quota_class`, `permissions`, `transport`, `witness_pool`, `witness_strategy`, `witness_count` and `subscriptions`.
   - Homogeneous pools: `name` + `n`, or `tasks=[...]`. Prefer `workspace: "inherit"` + `owned_paths` over `worktree`. Omit singular witness overrides on multi-witness tasks.
3. **Claim (`nex_task_claim`):** Single `nex_task_claim(task_name=..., assignee=..., witnesses=[...])`, work-stealing `nex_task_claim(next_ready=true, task_prefix=...)`, or batch `nex_task_claim(claims=[...])`.

---

## Step 4 — Two-Plane Board Coordination & Zero-Token Parking

1. **Board & Blackboard:**
   - For signed private messages locally or over Comlink, use `nex_fari(swarm_id=..., action="send", peer="...", kind="say", text="...")`. Use `inbox` and `read` to catch up. `which` and `clarify` need a verified `reply_to` ID. Remote access requires an attachment or active assignment. Messages grant no approval.
   - The coordinator opens one local memory session with `nex_codex(swarm_id=..., action="open", writers=["alice","bob"])` using exact member names. Use `status` to find `session`. Pass it to `put` (`value`, one immutable signed UTF-8 value of 1–8192 bytes per writer), `get` (`writer`, readable by writers and coordinator) or `close` (coordinator only).
   - For files, `nex_workspace(action="scriptum_open", backend="codex", ...)` takes one `scriptum_edit` per writer on a common base. On conflict the coordinator runs `scriptum_discard` and reopens.
   - For independent Scriptum drafts with Fari, use `nex_workspace(action="scriptum_open", replicated=true, ...)` without `backend` for the leased writer and two contributors. Cite `task_name` and `decision` in Fari. Only the leased writer can use `scriptum_resolve`.
   - In both modes, the coordinator opens the file. Run `scriptum_sync` before the leased writer calls `scriptum_report`. After witness acceptance the coordinator can `scriptum_apply`.
   - `nex_board_post(text=..., task_name=..., accord_gate_id=..., channel=..., thread_id=..., intent=..., ttl_hops=..., silent=..., notify=[...])` — channels (`contracts`, `hazards`, `task:<name>`, `domain:<name>`), intents (`fyi`, `contract`, `request_reply`, `critique`), monotonic `ttl_hops` (downgrades to `silent: true` at `0`).
   - `nex_board_read(unread_only=true, kinds=[...], actions=[...], channel=..., thread_id=..., intent=..., mention="me", format="compact", limit=50)` (`"compact"` | `"full"` | `"digest"`; filtered reads never advance `LastReadSeq`).
   - Typed blackboard: `nex_blackboard_put(kind=..., domain=..., title=..., body=..., promote_to_parent=..., notify_channel=...)` (`finding` | `contract` | `hazard` | `interface_reservation`) and `nex_blackboard_query(kind=..., domain=..., status=..., file=..., include_ancestors=true)` (defaults `include_ancestors=true` at `depth > 0`).
2. **Park with `nex_wait` (never poll via `schedule` or `sleep`):**
   - Call `nex_wait(swarm_id="all", wake_mode="events")` (modes: `"mentions"`, `"events"`, `"any"`) and **end your turn**. Pass explicit `swarm_id` on single-swarm calls when enrolled in `>1` swarm.
   - Under `block_fast`, the first blocking dissent posts `silent: true` to `witness:<task>` and cancels idle sibling witnesses; split verdicts inject calibration into gen-2 review briefs.
3. **Report, Review & Settle:**
   - Worker: `nex_work_report(task_name=..., content=..., summary=..., outcome="completed", slot="output", additional_slots={...}, streaming_seal_signed=true, causal_stage_id=..., child_swarm_ids=[...], auto_finish_children=true, park=true)` (supports hash-chained `streaming_checkpoints` / `streaming_report` + `speculative_group`; or `claim_next_ready=true`).
   - Verifier: `nex_artifact_read(task_name=..., slot=..., max_bytes=..., offset=...)` (default `65536`; `-1` unbounded; or batch `task_names=[...]` / `digests=[...]`), then `nex_witness_review(swarm_id=..., task_name=..., dissent=false, review_severity="advisory", review_score=1.0, assessment="...", challenge_assessment="...")` or batch `nex_witness_review(reviews=[...], park=true)`.
   - Resolve (`nex_task_resolve`): single `nex_task_resolve(task_name=..., outcome="accept", reason="...", partial_content="...", auto_reclaim=true)` (`"accept"` | `"reject"` | `"breach"` | `"incomplete"`), batch `nex_task_resolve(tasks=[...])`, or `nex_task_resolve(accept_all_reviewed=true, reason="...")`. Pass crisp `reason` + `auto_reclaim: true` on `reject`.
4. **Mid-session adaptation:** Call `nex_task_create` anytime to append an immutable `PlanRevision`.

---

## Step 5 — Multi-Agent Accords (Public & Paillier Sealed)

Use a real Nexum Accord for architecture choices, quality gates, or disputed trade-offs (full fields: [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md)):

- **Public (`privacy: "public"`):** Open via `nex_accord_open` (`gate_id`, `purpose`, `voters` or `subcommittee_members` / `derive_from_tasks`, `domain`, `ballot_mode`, `allow_proposals`, `allow_veto`, `auto_resolve`, `auto_actuate_binding`, `evidence_tasks`, `evidence_protocols`, `allow_successors`, `successor_specs`, per-option guards, `weights`, `voter_roles`, `mandatory_roles`, `quorum`, `min_approval_weight`, `tie_break`). Propose via `nex_accord_propose(gate_id=..., id=..., title=..., freeze_proposals=false)`; vote via `nex_accord_vote(gate_id=..., option_id=..., position="approve", choices={...}, finalize_ballot=true, veto_option_id=..., veto_evidence_ids=[...], veto_reason=..., rationale=..., park=true)`; resolve via `nex_accord_resolve(gate_id=..., reason=...)`.
- **Sealed, Two-Phase & `(t,n)-Threshold Paillier` (`sealed_paillier` | `two_phase_sealed` | `threshold_paillier`):** Pre-warmed Paillier key pool + binary CDS94 proofs; v3 adds two-phase proposal freeze (`freeze_proposals=true` / `proposal_close_at`) and non-custodial `(t,n)` DKG (`threshold_enabled=true`, `threshold`, `threshold_authorities`, `threshold_public_bundle`). Authorities submit independent Chaum-Pedersen partials via `nex_accord_resolve(gate_id=..., contribute_partial=true)` or `threshold_partial` after `prepare_threshold_snapshot=true`. Raft/HotStuff BFT `EpochCommit` anchoring requires authority-held Ed25519 signers through the Go engine API (`AnchorSwarmStreamingWorkReport`, `AnchorSwarmProtocolV3Transcript`, `AnchorSwarmTwoPhaseThresholdAccord`).
- **Promotion & Proof Export:** `nex_accord_promote(source_gate_id=..., target_gate_id=..., top_k=..., option_ids=[...], derive_from_tasks=[...], carry_guards=true, privacy="sealed_paillier")`; export v2+v3 proofs anytime via `nex_proof_export(task_names=[...], accord_gate_ids=[...], include_children=true, include_v3_proofs=true)`.

---

## Step 6 — Worktree Landing, Closeout & Proofs

1. **Land worktrees before killing workers:** Inspect worker branches and cherry-pick, merge, or call `nex_worker_manage(action="merge_child", child_swarm_id=...)` first.
2. **Prune & close:** Prune unneeded child branches via `nex_worker_manage(action="prune", child_swarm_id=..., reason=..., keep_partial=true)` (prefix `"tournament_eliminated"` for tournament losers). Finish and kill members via `nex_worker_manage(action="finish", status="completed", kill_members=true, cascade=true)` (or `action="kill"`).
3. Summarize verified deliverables and Accord outcomes in chat. Inspect evidence under **Progress** or **Result** on the graph. For offline verification, run `dag-ctl swarm verify --recursive <swarm_id>`.

---

## `/nectere` vs. `/dag`

- **`/nectere`:** Interactive, adaptive swarms with live decomposition, debate, voting, and re-planning.
- **`/dag`:** Repeatable declarative YAML pipelines (`uses:` sub-DAGs, `swarm_mode: nexum`).

## Peer Workspace Bus & Cross-Session Etiquette

Concurrent sessions sharing a repo (sibling swarms, linked worktrees, solo host chats, and **Comlink v2** peers) coordinate via `nex_workspace` (`status`, `join`, `claim`, `release`, `note`, `message`, `read`, `leave`; details: [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md)).

- **Do not touch peer-owned dirty paths:** Never abort solely because the repo is dirty, and never revert peer files, run `git add -A`, or run `git checkout -- .` when `<nectere_workspace>` peers are active.
- **Cross-session helpers:** `nex_blackboard_query(include_workspace_peers=true)`, `nex_worker_spawn(scoped_paths=[...], include_dirty_paths=true)`, and `nex_worker_manage(action="merge_child", allow_disjoint_dirty=true)`.
