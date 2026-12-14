---
name: nectere
description: >-
  Run a coordinated multi-agent swarm on dynamic graphs inside one shared
  codebase with independent cross-family verification, optional sealed or
  threshold Accords, Comlink multi-machine routing, and
  live AuxPane visualization (embedded Nexum v3.1.0). Use when the user invokes
  /nectere or for 3+ parallel tracks, cross-host Comlink execution, dirty
  multi-session repo contention via nex_workspace, or independent verifier-gated,
  Accord, or tournament work. Do NOT use for 1-2 file edits or single subagents.
metadata:
  icon: hub
---

# Nectere — Interactive Nexum Swarm Playbook (`/nectere`)

You are the **Coordinator** of an interactive **Nectere Nexum Swarm** powered by **Nexum v3.1.0** via the `nectere_nectere` MCP server (**`31` `nex_*` MCP tools**):

- **Commitment Plane:** Durable `GoalPlan` (`default` or `ShardedGoalStore`), `ProtocolV2`/`ProtocolSpecV3` signed task leases, hash-chained `StreamingWorkReport` checkpoints + SHA-256 `ExecutionAttestation`s, independent `WitnessReview` with `CausalSoDGraph` fork/delegator taint checks & graded review severity (`advisory|minor|major|critical|blocking`), and verifiable Public / `sealed_paillier` / `two_phase_sealed` / non-custodial `(t,n)-threshold_paillier` `Accord`s anchored under Raft / HotStuff BFT `EpochCommit` QCs.
- **Discussion Plane (`board.jsonl`):** `@mention` chat interleaved with Commitment Cards, waking idle members via debounced Language Server notifications.
- **Zero-HITL default:** `permission_policy: "yolo"` with `ask_question` routed via a read-only `dag-coordinator` watchdog (or opt into `"bounded_research"` / `"strict"`).

> **Do NOT invoke Antigravity's built-in `swarm` tool** during a `/nectere` session. Use only `nex_*` tools.
> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md).

---

## Step 1 — Initialize the Swarm & Surface the Live Board

1. Call `nex_swarm_init`:
   - `title` (3–6 words), `goal_purpose`, optional `constraints`, optional `permission_policy` (default `"yolo"`).
   - **`auto_settle: true` (recommended):** Autonomous Nexum settlement (<5ms) on unanimous witness approval, `gen+1` rework on blocking dissent (`max_auto_rework`, default `3`), `auto_dispatch: true` for unlocked ready tasks, and **Top-Down Reversible Annealing** (`annealing_mode: "balanced"`, `auto_depth_decay: true`, `parent_mid_task_comlink_enabled: true` for default parent-driven mid-task tapering across local and Comlink workers, `wtu_offload_ctx_tokens: 80000`; `"aggressive"` for `48k` WTU offload, or `"off"`).
   - **`default_witness_strategy: "cross_family"`, `default_witness_count: 2` (recommended):** Assigns >=1 Anthropic + >=1 Google least-loaded verifier; cascades to checkpoint-diverse Google models when `anthropic-3p <= 2%` (`require_strict_cross_family: true` to block instead).
   - **Nested, path-lease & Wave-2 options:** `path_lease_mode` (`"downgrade_to_read_on_report"` default | `"hold_through_review"` | `"release_on_report"`), `parent_swarm_id`, `parent_task_name`, `budget_share`, `inherit_verifiers` (default `true` for children), `idle_ttl_seconds` (`900`), `ttl_seconds`, `path_envelope` (NX-5 attenuated `SubLease`), `recursion_policy`, `tree_budget` (NX-4 `chargeledger`), `allow_prefix_steal_after_sec` (`0` = disabled), and `constitutional_l0` (immutable Layer-0 root locked by `ErrConstitutionalLock`).
   - **Storage/caches & Nexum v3.1.0 scale options (`NX-6` / `v3`):** `goal_store_mode` (`"default"` | `"sharded"` or `NECTERE_GOAL_STORE=sharded` with `shard_count`), `protocol_version` (`2` | `3`), `consensus_mode` (`"single"` | `"majority"` Raft | `"bft"` HotStuff BFT, `authority_members`, `threshold_t`, `threshold_n`), SQLite WAL with lock-free `readDB` pools (`NECTERE_STORE_BACKEND=sqlite`), or PostgreSQL (`NECTERE_POSTGRES_DSN`).
   - `PreToolUse` automatically signs caller identity and attaches active `workspace_uris`.
2. **Immediately share the clickable AuxPane link:**
   - `[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux)` — AuxPane distinguishes `↩ superseded` and `bypassed` tasks cleanly from active failures.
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

### 3. Dual-Family Verifier Pools (`1:2–4` Ratio, Tier-Matched)
- Nexum enforces `workers ∩ (reviewers ∪ deciders) = ∅` tree-wide (inherited pool verifiers attach lazily).
- Run `>=2` reviewers spanning Anthropic + Google (`default_witness_strategy: "cross_family"`, `default_witness_count: 2`), `1:2–4` verifier-to-worker ratio, tier-matched by task cost (`opus-low` + `flash-next` for `trivial`/`standard`, `opus-medium` + `flash-next` for `complex`, `opus-high` + `pro-next` for `critical`, optional `opus-max`). Multi-witness tasks default to `dissent_policy: "block_fast"` with `witness:<task>` calibration and optional `challenge_assessment`.
- Spawn verifiers with `model: "auto"` and `start_parked: true` (verifiers never anneal cross-family); rotate past `>10` reviews.

### 4. Multi-Bucket Cascade, Next-First Pacing & Reversible Annealing (`model: "auto"`)
Coordinators spawn workers with `model` omitted, `model: "auto"`, or `model: "auto:<tier>"` and reserve concrete `model` + `strict_model_pin: true` (or `allow_spillover: false`; `strict_model_pin: true` + `allow_spillover: true` is rejected) for exact-model experiments; a bare concrete worker `model` is a soft starting hint (`allow_spillover: true` implied, spillover/taper-eligible), while concrete verifier models stay fixed. Routing is driven declaratively by the active `ModelProfile` (`NECTERE_MODEL_PROFILE_FILE`, falling back to `profiles/public_default.json`) with default escalation ladder `["flash-lite", "flash", "pro", "pro-max"]`. Defaults prioritize `pro` / `pro-next` (`google-pro`) for narrow `<6` `complex` workers, `critical` workers/verifiers, and deep specialists (`nexum-worker`, `swarm-researcher`, `red-team-auditor`, `synthesizer`, `fractal-subswarm-architect`, `cross-repo-conductor`, `accord-stage-architect`, `hypothesis-tournament-director`), and `flash` / `flash-next` (`google-flash`) for wide `>=6` `complex` workers, `standard`/untagged workers, and `trivial`/`standard`/`complex`/untagged Google verifiers (plus `dag-coordinator`, `nexum-verifier`, `batch-fast-witness`, `comlink-remote-executor`, `sealed-veto-councilor`, `speculative-hedge-racer`, and non-critical specialists). Delegate atomic `<=3`-file read-only `trivial` shards (`cost_tier: "trivial"`, `read_only: true`) to `agent: "micro-shard-scout"` (`flash-lite`) and `standard` shards to `flash-next`. Full bucket cascade, Op A/B/C/D tables, weights, and `pools[]` template: [routing-and-cascades.md](references/routing-and-cascades.md).
- **4-Stage Tapered Execution:**
  - *Stage 1 Warm Recon (`trivial`):* `micro-shard-scout` (`flash-lite`; never for refactors, crypto/concurrency, or verification).
  - *Stage 2 Crystallize (`critical`):* `pro-max` / `pro-next`, offloading onto `flash-next` / `pro` when primary quota drops to `<= 3%` (`DefaultCriticalOrchestratorOffloadPct = 3.0` via `NECTERE_CRITICAL_OFFLOAD_PCT`).
  - *Stage 3 Execute (`Next-First Pacing + Reversible Annealing`):* `standard` / untagged non-read-only & wide `complex` (`6–10+`) → `flash-next`; narrow `complex` (`<6`) → `pro` / `pro-next` (annealing down to `flash-next`). Full TTR normalization (`DefaultUrgencyHorizonHours = 20.0`), asymmetric primary-lead scoring (`DefaultNextLeadMarginPct = 2.0` via `NECTERE_NEXT_LEAD_MARGIN_PCT`, `DefaultSecondaryScoreFloorPct = 2.0`) with TTR-aware expiring-bucket drain (`<=6h` TTR and `>=1.5x` burn pace bypasses Guard 1) and expiring Pro Next protection (`<=3h` TTR above critical offload), soft quota floor (`DefaultSoftQuotaFloorPct = 4.0` via `NECTERE_SOFT_QUOTA_FLOOR_PCT`; hard freeze `2%`), and WTU soft-offload (`<= 10%` via `DefaultWTUSoftOffloadPct = 10.0` / `NECTERE_WTU_SOFT_OFFLOAD_PCT` or `>= 80k` ctx) balance configured buckets cleanly. Under `annealing_mode: "balanced"`, workers step down to `flash-next` at clean claim/dispatch boundaries and re-heat to `pro-max` / `pro-next` on escalation; `auto_depth_decay: true` caps child rank (`Rank 2` at `depth >= 3`).
  - *Stage 4 Tier-Matched Verifiers & `anthropic-3p` reserve:* `opus-low`/`opus-medium`/`opus-high` (`opus-max`, `sonnet` only on Opus congestion/outage — never swap `opus` -> higher-weight `sonnet` for quota relief) paired with `flash-next` (`trivial`/`standard`/`complex`/`""`) / `pro-next` (`critical`). Respect the `40%` verifier reserve (`NECTERE_VERIFIER_RESERVE_PCT`); at `anthropic-3p <= 2%`, tasks auto-cascade to checkpoint-diverse Google models and auto-restore above `2%`.
- **Parent-Driven Mid-Task Tapering (Default):** Parent coordinators and nested parent sub-swarms should rely on parent-driven mid-task tapering by default (`parent_mid_task_comlink_enabled=true`) across both local and Comlink workers—safe-step gated and floored at `annealMinRank`—instead of pinning concrete models or manually micromanaging mid-run switches.
- **Decisions Hook Surface (7 Hooks):** `task_start_router` and `model_taper` handle start/mid-task routing, `cost_router` is held, `dag_reflex` is advisory-only, and `dissent_triage`, `plan_lint`, and `branch_prune` run in shadow mode (`wake_router`, `ask_question`, `goal_gate`, and `perm_triage` are pruned).
- **Operators:** Op A cross-bucket spillover (`5%` lite floor, `90s` KV cooldown), Op B WTU soft effort throttle (`2%–15%`, `DefaultWTUOpBFloorPct = 15.0`), Op C fail-open congestion reroute (`NECTERE_CONGESTION_PICKER_PATH`, `900s` TTL), Op D disabled-variant / Opus outage substitution.
- **Multi-Host Drivers (`HostCodex` / `HostCursor`):** When running outside Antigravity (`NECTERE_HOST=codex|cursor` or auto-detected host markers), Nectere switches transparently to host-aware routing (`docs/CODEX_DRIVER.md` · `docs/CURSOR_DRIVER.md`). Under Cursor (`ModelProfile: "cursor"`, `CrossFamilyNative: true`), `DefaultCursorEscalationLadder` maps `trivial` -> `composer-2-fast`, `standard` -> `gemini-3-flash`, `complex` -> `claude-4.6-sonnet`, and `critical` -> `claude-4.6-opus-max`, pairing distinct concrete families (`google`, `anthropic`, `openai`, `composer`; excluding virtual `"auto"`) for `cross_family` witnesses and honoring `IsCursorModelCatalog(models, profile)` so `gpt-*`-only enterprise policies stay isolated from Codex.
- **Read-only CLI verifier / mid-session switch:** Use `agent: "synthesizer"` + `permission_policy: "bounded_research"` + `role: "verifier"`; switch waiting models via `nex_worker_manage(action="switch_model", name=..., model=...)`.

### 5. Output-Size Budget (`<=200 lines`)
Keep `nex_work_report.content` concise and evidence-cited (`<=200 lines` default unless a long-form spec/doc is explicitly requested).

### 6. Specialist Catalog (`42` Agents, `12` Binaries), `31` MCP Tools & Kernel Enforcement
Full 42-agent catalog (`32` LLM `.md` subagents + `10` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md).
- **42 Shipped Agents (`6` Core + `26` Specialist LLM + `10` Zero-Token Exec) & `12` Binaries:** Resolved via `AgentRegistry` (`GET /api/agents`) with `quota_class` routing and 5 attenuated sub-roles (`broker`, `healer`, `operator`, `accord_compiler`, `actuator`). Prefer specialist `agent` slugs (`micro-shard-scout`, `batch-fast-witness`, `context-compactor-reducer`, `accord-stage-architect`, `sealed-veto-councilor`, `split-verdict-mediator`, `fractal-subswarm-architect`, `workspace-conflict-arbiter`, `constitutional-invariant-guardian`, `capability-auction-dispatcher`, `external-ci-incident-responder`) over generic `nexum-worker`.
- **Zero-Token Exec Agents (`10` Style #3, `12` Binaries):** `zero-token-gate-witness`, `crypto-proof-verifier`, `throughput-pacer-daemon`, `tree-budget-treasurer`, `binding-actuation-executor`, `comlink-mesh-broker`, `comlink-event-sentinel`, `brokered-verify-worker`, `threshold-decrypt-custodian`, and `bft-authority-node` run via `transport: "exec"` (`nexexec1.*` HMAC, `0` LLM tokens). Hybrid `liveness-deadlock-healer` pairs `bin/nectere-liveness-detector` with `swap_stalled_witness` and `break_review_pin_livelock`.
- **Wave-2 Highlights (`NX-1..NX-6`, `CL-1..CL-4`, `31` MCP Tools):**
  - `NX-1`/`NX-2`: `auto_actuate_binding`, `evidence_protocols`, `allow_successors`/`successor_specs`, `EffectAdapter`, AEAD Outbox, and capability-gated **`nex_external_effect`**.
  - `NX-3`: Binary CDS94 OR-proofs (`3.78x` smaller), incremental Accord snapshots, pre-warmed Paillier key pool (`NECTERE_PAILLIER_KEY_POOL_SIZE`), raised scale caps (`256` participants / `4096` events / `2048` tasks / `128` gates), and read-only **`nex_proof_export`**.
  - `NX-4`..`NX-6`: Deterministic `chargeledger` (**`nex_budget_transfer`**), L1–L5 dynamic steering (**`nex_steer`**, immutable L0 `ErrConstitutionalLock`), attenuated `SubLease` (`NX-5`), PostgreSQL/SQLite WAL (`NX-6`).
  - `CL-1..CL-4`: `transport: "auto"` / `comlink_peer: "auto"`, `max_calls=128`, signed `introduction.Profile` + **`nex_federation_peers`**, and `<=3500 B` Ed25519 `ActionCard` escalations.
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
   - Coordinators spawn workers with omitted `model`, `model: "auto"`, or `model: "auto:<tier>"` and reserve concrete `model` + `strict_model_pin: true` (or `allow_spillover: false`) for exact-model experiments; bare concrete worker models are soft starting hints (Codex explicit pins stay hard).
   - Prefer heterogeneous `members=[...]` or `pools=[...]` (verifiers enroll first with `start_parked: true`, optional `quota_class` / `permissions` / `transport` / `witness_pool` / `witness_strategy` / `witness_count` / `subscriptions`), pairing `micro-shard-scout` (`flash-lite`) for `trivial` leaves and `flash-next` pools for `standard` leaves.
   - Homogeneous pools: `name` + `n`, or `tasks=[...]`. Prefer `workspace: "inherit"` + `owned_paths` over `worktree`. Omit singular witness overrides on multi-witness tasks.
3. **Claim (`nex_task_claim`):** Single `nex_task_claim(task_name=..., assignee=..., witnesses=[...])`, work-stealing `nex_task_claim(next_ready=true, task_prefix=...)`, or batch `nex_task_claim(claims=[...])`.

---

## Step 4 — Two-Plane Board Coordination & Zero-Token Parking

1. **Board & Blackboard:**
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
3. **Final report:** Summarize verified deliverables, Accord outcomes, and offline verification via AuxPane **Proofs** or `dag-ctl swarm verify --recursive <swarm_id>` (`swarm tree`, `swarm prune`).

---

## `/nectere` vs. `/dag`

- **`/nectere`:** Interactive, adaptive swarms with live decomposition, debate, voting, and re-planning.
- **`/dag`:** Repeatable declarative YAML pipelines (`uses:` sub-DAGs, `swarm_mode: nexum`).

## Peer Workspace Bus & Cross-Session Etiquette

Concurrent sessions sharing a repo (sibling swarms, linked worktrees, solo Antigravity chats, and **Comlink v2** peers) coordinate via `nex_workspace` (`status`, `join`, `claim`, `release`, `note`, `message`, `read`, `leave`; details: [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md)).

- **Do not touch peer-owned dirty paths:** Never abort solely because the repo is dirty, and never revert peer files, run `git add -A`, or run `git checkout -- .` when `<nectere_workspace>` peers are active.
- **Cross-session helpers:** `nex_blackboard_query(include_workspace_peers=true)`, `nex_worker_spawn(scoped_paths=[...], include_dirty_paths=true)`, and `nex_worker_manage(action="merge_child", allow_disjoint_dirty=true)`.
