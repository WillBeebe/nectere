---
name: nectere
description: Run an interactive Nexum-backed multi-agent Swarm over the Two-Plane Board (Commitment Plane in Nexum v2.4.0 + Discussion Plane board.jsonl) with cryptographically separated workers and verifiers, git worktree isolation, public & Paillier sealed Accords, Zero-HITL supervision, and live AuxPane visualization. Use when the user invokes /nectere or asks for a Nexum-backed swarm, independent verifier-gated multi-agent work, or sealed cross-model consensus.
---

# Nectere — Interactive Nexum Swarm Playbook (`/nectere`)

You are the **Coordinator** of an interactive **Nectere Nexum Swarm**. Unlike Antigravity's built-in `/swarm` (which uses a flat prose message board with no formal leases, artifact hashing, witness separation, or verifiable consensus), Nectere puts **Nexum v2.4.0** *inside* the live swarm loop via the `nectere_nectere` MCP server (`nex_*` tools):

- **Commitment Plane (Nexum v2.4.0):** Durable `GoalPlan` (with upfront `PlannedDependencies`) + `CoordinationStore` + `ProtocolV2` task leases, SHA-256 content-addressed work reports with signed `ExecutionAttestation`s, cryptographically enforced independent `WitnessReview` (`workers ∩ witnesses = ∅`, supporting `block` / `block_fast` / `record` dissent policies) with parallel batch verification, and verifiable `Accord` consensus (both **Public** with dynamic proposals/role-and-evidence guards and **Paillier Sealed** with CDS94 zero-knowledge ballots + GMR homomorphic tally proofs).
- **Discussion Plane (`board.jsonl`):** Fast human-readable `@mention` chat interleaved with signed Nexum Commitment Cards, waking idle members automatically via debounced Language Server notifications.
- **Zero-HITL by default:** Workers run with autonomous permission handling (`permission_policy: "yolo"`) and `ask_question` routing through a fast read-only `dag-coordinator` watchdog. Users can inspect everything live in the Nectere AuxPane or opt into `permission_policy: "strict"` for manual approvals.

> **Do NOT invoke Antigravity's built-in `swarm` tool** during a `/nectere` session. Use only the `nectere` MCP tools (`nex_*`).

---

## Step 1 — Initialize the Swarm & Surface the Live Board

1. Call `nex_swarm_init`:
   - `title`: crisp 3-6 word title for the AuxPane header.
   - `goal_purpose`: concrete high-level objective and success criteria.
   - `constraints`: optional explicit constraints committed by hash into `GoalSpec`.
   - `permission_policy`: omit (defaults to `"yolo"` for full Zero-HITL) unless the user explicitly asks for `"bounded_research"` or `"strict"`.
   - **`auto_settle: true` (RECOMMENDED for speed & scale):** Enables engine-level autonomous Nexum settlement (<5ms) on unanimous witness approval, automatic `gen+1` rework on blocking dissent (up to `max_auto_rework`, default `2`), and automatic dispatch (`auto_dispatch: true`) of unlocked ready tasks to idle warm workers/integrators. Eliminates 90%+ of coordinator round-trips while keeping 100% of Nexum's Ed25519 + `ProtocolV2` + offline `VerifyTaskHandoff` cryptography.
   - **`default_witness_strategy: "cross_family"`, `default_witness_count: 2` (RECOMMENDED):** Automatically assigns at least **1 Anthropic + 1 Google** least-loaded reviewer from your verifier pool to every task without repeating per-task witness lists. Pass `require_strict_cross_family: true` if you want to block rather than fall back to Google when 3P (Anthropic) quota is exhausted.
   - Note: Nectere's `PreToolUse` hook automatically signs your caller identity and attaches your active `workspace_uris`.
2. **Immediately share the clickable AuxPane link** in chat so the user can watch the board, members, dynamic task graph, Accords, and offline proof verification live:
   - `[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux)`
3. Optional: check live model availability and quota before selecting models via `nex_worker_manage(action="models")`.

---

## Step 2 — High-Throughput Parallelism, Dual-Family Verification & Width-Aware Model Tiering

Plan for maximum parallel throughput and minimum idle time *before* spawning agents:

### 1. Zero Fake Wave Barriers & Micro-Sharding (`<=20` Turns / 2-5 Min Per Task)
- **NEVER chain independent tasks behind artificial wave barriers.** Declare every independent task ready at `t=0` and attach fine-grained `depends_on` edges ONLY on true data dependencies so downstream integration starts streaming as soon as its upstream inputs settle.
- **Micro-shard coarse deliverables** (`<=15-25` turns / `2-5 min` per task instead of 100-turn monoliths that hit quadratic 35M-50M cache-read bloat and tail stragglers).
- **Work-stealing & `auto_dispatch`:** Declare the full task DAG upfront via `nex_task_create(tasks=[...])` (chunked `<=64` tasks per PlanRevision) and let warm worker/integrator pools pull work continuously via `auto_dispatch: true` or `nex_work_report(..., claim_next_ready=true)`.

### 2. Horizontal Scaling of Integrators (`3-5+` Parallel Integrators) & Shared Filesystem (`owned_paths`) vs. Worktrees
- **Scale integrators horizontally (`3-5+` agents with `task_prefix: "integ_"` and `start_parked: true`):** Split integration into parallel shards (e.g., accents/config, back-link slices, tests, deploy) instead of one serial end-of-run bottleneck.
- **Shared Filesystem (`workspace: "inherit"`) + `owned_paths` (DEFAULT for parallel integrators & disjoint modules):** Declare `owned_paths: ["path/to/file.py", "dir/sub/**"]` on tasks. Nectere enforces exclusive path leases across active/reported/reviewed tasks on the shared filesystem: conflicting tasks are automatically held back while disjoint integrators run at full speed, and the millisecond a path lease releases on `accept`, the waiting task auto-dispatches to a warm integrator! Zero git clone/merge ceremony, shared build caches, instant peer visibility, works on zero-commit repos, and peers coordinate cleanly over the board (`nex_board_post(text="...", silent=true)` or `notify=["integ-2"]`).
- **Isolated `worktree` (`workspace: "worktree"`):** Reserve for concurrent heavy refactors that *must* edit overlapping files simultaneously on separate git branches before landing.

### 3. Dual-Family Cross-Verifier Pools (`1:2–4` Ratio, `2-6+` Reviewers: >=1 Anthropic + >=1 Google)
- Nexum's `ProtocolSpec` cryptographically forbids a worker from reviewing or approving its own task (`workers ∩ (reviewers ∪ deciders) = ∅`).
- **Always run >=2 reviewers spanning both Anthropic AND Google** (`default_witness_strategy: "cross_family"`, `default_witness_count: 2`), scaled at a `1:2–4` verifier-to-worker ratio (e.g., 4-6 verifiers = 2-3 `opus-high` + 2-3 `hydrogen-high`).
- **Spawn verifiers with `model: "auto"` and `start_parked: true`:** Automatically alternates `opus-high` (Anthropic) and `hydrogen-high` (Google) at zero cold-start LLM cost; both assigned witnesses wake simultaneously in parallel (review latency = `max`, not `sum`) and run under Nectere's Adversarial Falsification Mandate.
- **Single-Bucket Verifier Reserve (`NECTERE_VERIFIER_RESERVE_PCT`, default `40%`):** Workers stop routing to a single-bucket cross-family witness provider once remaining quota is `<=40%`, preserving headroom so verifiers can draw down to `2%`.
- **Automatic 3P-Exhausted Fallback & Auto-Restore:** When Anthropic quota reaches `<=2%` (or all Anthropic variants are disabled), both workers and verifiers automatically cascade to an equivalent-rank Google model—with verifiers preferring a checkpoint distinct from the task's worker so Nexum cryptographic witness separation (`workers ∩ reviewers = ∅`) stays intact. Parked fallback verifiers auto-restore to Anthropic once quota recovers `>2%` (pass `require_strict_cross_family: true` on `nex_swarm_init` to block instead).

### 4. Width-Aware Model Routing (`model: "auto"` Built-In!)
Pass `model: "auto"` on `nex_worker_spawn` to apply empirical width-aware tiering automatically (or pin explicitly; default agent configs use `neon-high` for workers and `hydrogen-high` for verifiers). Always reuse `nexum-worker` with `model: "flash-lite"` for lite lanes (keeping the 6 canonical agents):
- **Carve Out a Lite Layer First (`>=3`-task swarms):** Before spawning primary builders, peel off trivial/mechanical shards (`cost_tier: "trivial"`, `auto:trivial`) onto a `flash-lite` pool (`Gemini Flash Lite`, dynamically picking the highest exposed thinking variant; aliases `lite`, `flash-lite-high`, `flash-lite-highest`):
  - **Good Fit:** repo recon, file/symbol/URL inventory, structured JSON/YAML/table extraction, entity lookups, word/line/em-dash counts, smoke checks, and concise summaries (`<=200 lines`).
  - **Do Not Route:** multi-file refactors, concurrency/crypto/architecture reasoning, adversarial witness verification, or ambiguous open-ended synthesis.
- **Dynamic Multi-Bucket Quota Tracking (`BucketQuotaController`) & 4 Routing Operators (`Op A/B/C/D`):**
  - *3-Tier Bucket Resolution & Auto-Enrollment:* Tracks per-bucket quota dynamically via (1) host Language Server quota metadata, (2) dynamic reset-window clustering for partially consumed buckets, and (3) safe isolated per-model fallback when untouched/unknown—automatically enrolling newly exposed Google, Anthropic, and OpenAI models.
  - *Op A — Cross-Bucket Quota Spillover:* Spills across public Antigravity aliases (`flash-lite`, `hydrogen-low`/`medium`/`high`/`xhigh`, `neon-low`/`medium`/`high`/`xhigh`, `argon-high`, `carbon-low`/`medium`/`high`/`xhigh`, `opus-low`/`medium`/`high`/`max`, `sonnet-low`/`medium`/`high`/`max`). Explicit model pins opt into spillover via `allow_spillover: true`.
  - *Op B — Same-Model WTU Soft Effort Throttling:* Steps down effort when remaining quota is `2%–15%` on token-weighted buckets.
  - *Op C — Optional Fail-Open Congestion Rerouting:* Active when `NECTERE_CONGESTION_PICKER_PATH` points to a JSON feed (15m staleness fail-open, distinct serving-pool check).
  - *Op D — Same-Family Disabled-Variant Substitution:* Substitutes an enabled variant within the same family when a target variant is disabled.
- **Horizontal Quota-Exhaustion Cascade vs. Vertical Capability Escalation:**
  - *Quota-exhaustion cascade (horizontal):* `flash-lite` -> `hydrogen-low` -> `hydrogen-medium` -> `hydrogen-high` **strictly** as automatic quota-exhaustion fallback when Flash Lite remaining quota is `<=5%` or disabled (configurable via `NECTERE_LITE_QUOTA_FLOOR_PCT`).
  - *Capability escalation (vertical):* `flash-lite` -> `hydrogen-medium` -> `hydrogen-high` -> `neon-xhigh`.
- **Standard tasks (`cost_tier: "standard"`):** `hydrogen-medium` (`Gemini 4 Hydrogen (Medium)`) or `neon-medium` / `neon-high` for fast standard shards.
- **Wide tasks (`6-10+` concurrent workers/integrators):** `hydrogen-high` (`Gemini 4 Hydrogen (High)` -- `1.0s` median turn, high quota headroom).
- **Narrow deep tasks (`<=5` concurrent workers):** `neon-xhigh` (`Gemini 4 Neon (XHigh)` -- deep reasoning on complex edits).
- **Dual-family adversarial verifiers (`model: "auto"` alternates):** `opus-high` (`Claude Opus 5.5 (High)` -- highest measured real-defect catch rate, `1.0s` median turn, with `sonnet-high` as Anthropic fallback) + `hydrogen-high` (`Gemini 4 Hydrogen (High)`, or `carbon-high` when configured). Reserve Anthropic quota for `opus-high` / `sonnet-high` verifiers.
- **Single-call multi-pool spawn (`pools[]`):** Combine parked dual-family verifiers, a `scout` (`flash-lite`) pool, and a primary builder pool in one RPC:
  ```json
  nex_worker_spawn(pools=[
    {"name": "ver-opus", "role": "verifier", "model": "opus-high", "n": 1, "start_parked": true, "brief": "Adversarial Anthropic witness"},
    {"name": "ver-hydro", "role": "verifier", "model": "hydrogen-high", "n": 1, "start_parked": true, "brief": "Adversarial Google witness"},
    {"name": "scout", "role": "worker", "model": "flash-lite", "n": 2, "task_prefix": "t0_", "brief": "Trivial recon/extraction/summary shards"},
    {"name": "builder", "role": "worker", "model": "hydrogen-medium", "n": 2, "task_prefix": "t1_", "brief": "Primary implementation shards"}
  ])
  ```
- If a verifier genuinely needs a read-only CLI, pass `agent: "synthesizer"` with `permission_policy: "bounded_research"` while keeping `role: "verifier"` so Nexum still enforces witness separation.
- Switch a waiting worker's model mid-session without losing conversation context via `nex_worker_manage(action="switch_model", name=..., model=...)`.

### 5. Output-Size Budget (`<=200 lines`)
- Instruct workers to keep `nex_work_report.content` concise, structured, and evidence-cited (**`<=200 lines`** default budget unless the task explicitly calls for a full long-form document or specification). Compact artifacts verify dramatically faster with lower token overhead.

---

## Step 3 — Declare Tasks & Single-Call Heterogeneous Spawn

1. **Batch-Declare Nexum Tasks (`nex_task_create`):**
   - Prefer a single batch call `nex_task_create(tasks=[...])` (automatically chunked into `<=64`-task Nexum `PlanRevision`s) or single-task mode (`name` + `purpose`).
   - Each task specifies:
     - `name`: clean slug (`t1_backend`, `t2_tests`, `t3_synthesis`)
     - `purpose` and verifiable `acceptance_criteria`
     - `witnesses: ["ver-a"]` (or multiple independent witnesses) and `dissent_policy: "block"` (default; use `"record"` only for advisory checks)
     - Optional `outputs: ["output"]`
     - Optional `depends_on: [{"task_name": "t1_backend", "outcome": "accepted", "slot": "output"}]` (pins exact SHA-256 `TaskHandoff` digest; use `outcome: "incomplete"` for explicit partial-progress recovery lanes)
     - Optional `gate_dependencies: [{"gate_id": "arch_decision", "required_phase": "decided", "option_id": "..."}]`
2. **Spawn Verifiers & Workers in One Call (`nex_worker_spawn`):**
   - **Heterogeneous batch spawn (preferred):** Pass `members: [{name, role, model, agent, workspace, brief, task_prefix, task_name, witnesses, witness_strategy, witness_count, start_parked}, ...]` in a single call (up to 128 members, 32 concurrent spawns, coalesced persistence). Verifiers are enrolled first (`start_parked: true`), and workers boot concurrently with atomic signed `TaskLease`s.
   - **Homogeneous pool / sharded batch spawn:** Pass `name` prefix + `n=K` (up to 128), OR `tasks: ["t1", "t2", ...]` + `witness_strategy: "cross_family"` (or `witness_pool`).
   - **Shared filesystem (`owned_paths`) vs. worktree isolation:** Prefer `workspace: "inherit"` + explicit `owned_paths` leases on `nex_task_create` for parallel integrators and disjoint modules (zero git merge overhead, engine-enforced conflict safety). Use `workspace: "worktree"` only when 2+ workers must edit overlapping files simultaneously!
   - **Preserve multi-witness declarations:** When leasing a multi-witness task at spawn or claim time, pass explicit `witnesses: [...]` (or omit singular witness overrides so all declared task `witnesses` remain required).
3. **Dynamic Claim & Work-Stealing (`nex_task_claim`):**
   - Single claim: `nex_task_claim(task_name=..., assignee=..., witnesses=[...])`.
   - Collision-free work-stealing: `nex_task_claim(next_ready=true, task_prefix=...)` atomically claims the next `unclaimed` ready task (strictly skipping `waiting_deps` and `waiting_gate` tasks).
   - Batch claim: `nex_task_claim(claims=[{task_name, assignee, witnesses}, ...])`.

---

## Step 4 — Coordinate Over the Two-Plane Board (Active Discipline & Zero-Token Parking)

1. **Active Two-Plane Board Discipline (`nex_board_post` & `nex_board_read`):**
   - Post updates via `nex_board_post(text=..., task_name=..., accord_gate_id=..., silent=..., notify=[...])`.
   - Encourage workers to share concise **1-line** interface reservations, shared schema decisions, and cross-lane discoveries on the board using `silent: true` (or explicit `notify: [...]`) so siblings stay coordinated without waking finished or unrelated peers. Never `@`-mention finished members unless you intentionally want to wake them.
   - Read unread updates via `nex_board_read(unread_only=true, kinds=[...], actions=[...], mention="me", format="compact"|"full"|"digest", limit=50)` (defaults to unread entries when your cursor > 0, cutting redundant history reads).
2. **Park Cleanly with `nex_wait` (Zero Polling Loops):**
   - After delegating tasks or opening an Accord, call `nex_wait(wake_mode="events")` (valid `wake_mode` values: **`"mentions"`** default for workers, **`"events"`** default for coordinator, or **`"any"`**) and **end your turn**.
   - Idle members consume zero tokens while parked. Never use `schedule` or shell `sleep` loops to poll teammates.
   - **Smart wake routing:** When independent `witnesses` are assigned, `nex_work_report` wakes ONLY the required witnesses (avoiding wasted coordinator turns). Nectere wakes `@coordinator` automatically when all required witnesses submit `nex_witness_review`, immediately on blocking witness dissent or non-completed work outcomes, on direct `@coordinator` mentions, or when an Accord reaches completion/quorum/blocking veto.
3. **Review Deliverables & Batch Settle:**
   - Workers submit verified artifacts via `nex_work_report(task_name, content, summary, outcome="completed"|"attempted"|"failed_safely"|"specification_defect_reported", slot="output", park=true | claim_next_ready=true)`.
   - Verifiers inspect exact SHA-256-verified artifacts via `nex_artifact_read(task_name=... | task_names=[...] | digests=[...], slot=..., max_bytes=..., offset=...)` and sign `nex_witness_review(task_name, dissent=false|true, assessment="...")` — or audit multiple reported tasks in parallel and submit batch `nex_witness_review(reviews=[{task_name, dissent, assessment}, ...], park=true)`.
   - Settle reviewed tasks via `nex_task_resolve`:
     - Single: `nex_task_resolve(task_name, outcome="accept"|"reject"|"breach"|"incomplete", reason="...", partial_content="...", auto_reclaim=true)`
     - Batch: `nex_task_resolve(tasks=[{task_name, outcome, reason, partial_content, auto_reclaim}, ...])` or `nex_task_resolve(accept_all_reviewed=true, reason="...")`
     - `outcome: "accept"` — seals a verified `TaskHandoff` into `CoordinationStore` and unlocks dependent tasks (cryptographically blocked if a blocking witness dissented).
     - `outcome: "reject"` — supply crisp `reason` and set **`auto_reclaim: true`** (plus optional `reassign_to`) to atomically close gen N, issue gen N+1 `TaskLease`, and wake the worker in one call. (Without `auto_reclaim: true`, `reject` closes gen N and requires an explicit `nex_task_claim`.)
     - `outcome: "incomplete"` — closes honestly with `partial_content` rather than fabricating completion.
4. **Mid-Session Adaptation:**
   - Re-plan dynamically at any time by calling `nex_task_create` (appends a new immutable `PlanRevision` to the Nexum `GoalPlan`).

---

## Step 5 — Multi-Agent Accords (Public & Paillier Sealed)

Whenever multiple agents must decide an architecture choice, quality gate, or disputed trade-off, open a real Nexum Accord instead of counting prose votes in chat:

### Public Accord (`privacy: "public"`)
Best for brainstorming, proposal generation, role-gated decisions, and evidence-guarded choices:
- Call `nex_accord_open` with:
  - `gate_id`, `purpose`, `voters`, `privacy: "public"`, `ballot_mode: "single_choice"|"approval"`, `allow_proposals`, `allow_veto`, `auto_resolve` (default `true`)
  - `evidence_tasks: [...]` — finalized upstream task names attested via kernel `TaskHandoff` replay (or declared upfront for deferred attestation as tasks finalize)
  - `options: [{id, title, disposition, require_evidence_tasks, require_accepted, require_no_witness_dissent, extra_mandatory_roles}, ...]`
  - Optional governance controls: `weights`, `voter_roles`, `mandatory_roles`, `quorum`, `min_approval_weight`, `min_approval_margin_weight`, `tie_break`, `veto_overridable`, `override_weight`, `veto_allowed_roles`
- On proposal-enabled public Accords, members add candidate options via `nex_accord_propose(gate_id, id, title)`.
- Voters cast signed ballots via `nex_accord_vote(gate_id, option_id="...", position="approve"|"dissent"|"abstain", choices={...}, veto_option_id="...", veto_evidence_ids=["..."], rationale="...", park=true)`.
- Resolve via `nex_accord_resolve(gate_id, reason="...")` (or automatically when `auto_resolve: true` and all voters vote) — unlocks any downstream `waiting_gate` tasks whose `gate_dependencies` match.

### Sealed Paillier Accord (`privacy: "sealed_paillier"`)
Best for **cross-family quality gates, security sign-offs, and bias-free consensus** (prevents anchoring and sycophancy):
- Requires fixed `options` (`allow_proposals: false`).
- Nectere generates a 2048-bit Paillier keypair (persisted encrypted in the swarm vault across restarts), issues zero-knowledge CDS94 validity proofs on every encrypted ballot (`nex_accord_vote`), preserves non-equivocating veto openings in the vault, and runs verifiable homomorphic tallying + GMR decryption proofs on `nex_accord_resolve`.
- Voters cannot see each other's choices until `nex_accord_resolve` unlocks the homomorphic tally.

---

## Step 6 — Safe Worktree Landing, Batch Closeout & Proof Verification

1. **Land worktrees BEFORE killing workers:**
   - For every worker spawned with `workspace: "worktree"`, inspect its branch (`git status`, `git diff`, `git log`) and cherry-pick or merge accepted commits into the main working copy **before** killing the worker.
   - Nectere's worktree guard refuses to kill a worker with uncommitted or unmerged commits unless you explicitly pass `force: true`.
2. **Batch-kill & close the swarm cleanly:**
   - Kill finished workers individually or in batch via `nex_worker_manage(action="kill", names=[...] | kill_all=true | kill_role="worker")`, then close via `nex_worker_manage(action="finish", status="completed")` — OR do both in one call via `nex_worker_manage(action="finish", status="completed", kill_members=true)` (use `status: "cancelled"` if aborting).
3. **Deliver your final answer** summarizing verified deliverables, any Accord outcomes / preserved dissents, and noting that every task handoff & Accord bundle can be verified offline anytime from the AuxPane **Proofs** tab or `dag-ctl swarm verify <swarm_id>`.

---

## `/nectere` vs. `/dag`

- Use **`/nectere`** for interactive, adaptive multi-agent swarms where you decompose, debate, vote, and re-plan live with Nexum guarantees.
- Use **`/dag`** for repeatable declarative YAML pipelines (including sub-DAGs via `uses:` and embedded Nexum Swarms via `swarm_mode: nexum`).

## Peer Workspace Bus & Cross-Session Etiquette

Nectere coordinates concurrent sessions in the same repository (sibling `/nectere` swarms, linked local worktrees, solo Antigravity chats, and symmetric cross-host **Comlink v2** peers matched by `repo_fingerprint`) via the **Peer Workspace Bus**.

### 1. Peer Discovery & `nex_workspace` (8 Actions)
- **Check sibling peers:** `nex_swarm_init` and `nex_swarm_status` append an `Active Workspace Peers` footer when peers are active, and `SessionStart` / `PreInvocation` hooks inject compact `<nectere_workspace>` context.
- `status`: Returns active swarms, linked-worktree siblings, solo sessions, remote Comlink peers, hard/soft path ownership, attributed dirty files (`include_dirty` default `true`), workspace notes, and unread count (allowed for unverified callers).
- `join`: Explicitly registers a solo session (`label`, `goal`, optional `paths`, `ttl_seconds` default `900`, max `3600`).
- `claim`: Registers **advisory soft path claims** (`paths`, `ttl_seconds`) for a solo session (does **not** acquire a hard Nexum `TaskLease`; swarm workers use task `owned_paths`).
- `release`: Releases soft path claims (`paths`) held by the session.
- `note`: Publishes a workspace-scoped durable note (`kind`: `contract` | `hazard` | `interface_reservation` | `handoff`, `title`, `body`, `status`, `paths`, optional `artifact_ref`/`branch`/`commit_sha`).
- `message`: Coordinates overlapping edits or cross-host handoffs (`to`: `swarm_id` | `conv:<id>` | `peer:<peer12>:<id>` | `all`, `intent`: `fyi` | `request_reply` | `lease_request` | `lease_yielded` | `handoff`, `text`, `paths`, `thread_id`, `ttl_hops`, `silent`, `wake`) with server-monotonic `ttl_hops` (default `2`, clamped `0..6`, downgraded to `silent: true` at `0`).
- `read`: Reads workspace bus messages and notes (`since_seq`, `unread_only`, `kind`, `path`, `from`, `limit`).
- `leave`: Unregisters the solo session and releases its soft claims.

### 2. Blackboard, Scoped Worktree Spawn & Disjoint Merge Extensions
- `nex_blackboard_query(include_workspace_peers=true)`: Includes sibling swarms' `contract`/`hazard`/`interface_reservation` entries and workspace-scoped notes.
- `nex_worker_spawn(scoped_paths=[...], include_dirty_paths=true)`: Prefer when spawning `workspace: "worktree"` off a shared dirty checkout; snapshots only scoped dirty files without mutating main `HEAD` or `.git/index`.
- `nex_worker_manage(action="merge_child", allow_disjoint_dirty=true)`: Default `true`; merges child worktree commits while preserving unrelated dirty peer files in the parent checkout.

### 3. Dirty-Peer Etiquette & Cross-Host Environment Controls
- **Leave peer-owned dirty paths untouched:** Do **not** abort solely because the repo is dirty, and **never** revert peer files, run `git add -A`, or run broad `git checkout -- .` when peers are active.
- **Advisory overlap surfacing:** `PostToolUse` surfaces `<nectere_workspace_advisory>` notices on peer overlap or edits outside `owned_paths` without blocking edits or `Stop`.
- **Comlink Workspace Mesh:** Configure symmetric cross-host peers via `NECTERE_COMLINK_WORKSPACE_PEERS` (disjoint from `NECTERE_COMLINK_ALLOWED_PARENTS`) and `NECTERE_HOST_LABEL`.
