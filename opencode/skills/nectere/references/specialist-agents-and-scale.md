# Specialist Agents (`43` Shipped), Starting Roles, Protocol Discipline & Kernel Enforcement

Operational specialist reference supporting [SKILL.md](../SKILL.md). The packaged inventory covers `6` core agents + `27` specialist LLM agents + `10` zero-token exec agents = **`43` shipped agents** (`NC-1..NC-4`, `NX-1..NX-6`, `CL-1..CL-4`, `34` MCP tools, and all P0 safety/liveness fixes live). The per-entry default role, support status, signed-extension badge and fallback are authoritative in `docs/agent-catalog.md`, which `TestAgentCatalog_MatchesShippedRegistry` checks against `AgentRegistry`.

> **Baseline Context:** Across 144 historical local swarms (`838` tasks, `1,050` members), `99.23%` (`899/906`) of non-coordinators spawned as generic `nexum-worker` or `nexum-verifier`, resulting in `77.0%` member idle time, `51.28x` storage amplification, `268` MCP schema errors, and `0/838` `specification_defect_reported` / `0/51` `interface_reservation` / `0/51` `promote_to_parent` usage.
>
> Offer a specialist at assignment time when an observable task fact matches its purpose. Explain the match and keep the ordinary path available for optional suggestions.

---

## 0. Starting Roles, Discovery & Hard Requirements

- **Two starting roles.** For an ordinary local change, start with one `nexum-worker` and one independently enrolled `nexum-verifier` (`start_parked: true`). Use the role defaults by leaving `agent` omitted. Name the verifier in `witnesses` on `nex_task_create` to pin the quorum, and check required count, family diversity, tree separation and eligibility at assignment and again before acceptance. With `NECTERE_GUIDED_REVIEW=1`, the runtime blocks implicit coordinator fallback and silent quorum reductions. Report the missing quorum and leave the task open. Stronger configured policies (`default_witness_count`, `require_strict_cross_family: true`, healer recovery, signed helpers, explicit specialist pipelines, research or read-only tasks with their own completion rules) always win.
- **Every specialist stays discoverable and nameable:** All `43` entries are listed in `docs/agent-catalog.md`. Check `GET /api/agents/inventory` for the host file, presence, source trust, availability and matching signals. The legacy `GET /api/agents` returns runtime descriptors and may omit flat host prompts. Any of them, and custom profiles admitted under the existing trust policy, can be named explicitly with `agent` on `nex_worker_spawn` or reserved with `required_agent` / `capability_tags` on `nex_task_create`. Only the trusted loader and runtime grant execution, witness or remote access.
- **Hard requirements never fall back:** An explicit profile, `required_agent`, `capability_tags`, explicit `witnesses`, `strict_model_pin`, and `require_strict_cross_family: true` are binding. A missing required profile or reviewer blocks that assignment and is reported; a generic `nexum-worker` cannot claim a reserved task. Explain an incompatible pair as a conflict before any substitution. Only optional suggestions may be skipped, and skipping one leaves the ordinary path available.
- **Suggest only on observable facts (one candidate, one reason):**

| Observable condition | Suggestion | Negative control (do not suggest) |
|---|---|---|
| Multiple named repositories, dependency edges and a handoff to plan | `cross-repo-conductor` for a read-only plan, handed to the worker | Several paths in one checkout |
| Two active swarms contend for the same write path | `workspace-conflict-arbiter`; the lease stays with its owner until released | Two readers sharing a file |
| `4–8` routine pending reviews | `batch-fast-witness` if independence and policy permit | A single review or any critical review |
| `>8` inputs or `>32 KiB` of material to condense | `context-compactor-reducer` with source references | Two small inputs |
| Formal vote design requested | `accord-stage-architect` for the blueprint only | An ordinary user choice |
| Locked-rule audit required | Resolve the specified eligible reviewer (e.g. `constitutional-invariant-guardian`); show a blocker if missing | An incidental mention of a rule |
| Exact known digest and permitted executable witness | `zero-token-gate-witness` for that digest only | Any judgment about behavior or intent |

---

## 1. Shipped Catalog (`43` Total: `6` Core + `27` Specialist LLM + `10` Zero-Token Exec)

The inventory checks all `43` shipped profiles against the installed host files. `TestAgentInventoryAcrossHosts` verifies the generated packages and `TestAgentCatalog_MatchesShippedRegistry` checks the canonical descriptors. By release wave they are `6` Core + `20` Wave-0 + `6` Wave-1 + `6` Wave-2 + `5` additional profiles (§1.5):
- **Style #1 (`6` core agents):** `dag-coordinator`, `nexum-worker`, `nexum-verifier`, `swarm-researcher`, `synthesizer`, `red-team-auditor` (`mainAgent: true` in portable `agent.md`).
- **Style #2 (`27` subagents: `20` Wave-0 + `liveness-deadlock-healer` + `kv-prefix-primer` + `3` Wave-2 specialists + `dynamic-steering-controller` + `experimenter`):** `agents/<slug>/agent.md` with `mainAgent: false`, `subagent: true`, `hidden: true` and a bounded tool list. Check host restrictions and permissions before assignment.
- **Style #3 (`10` executable agents; the hybrid `liveness-deadlock-healer` companion binary is counted with Style #2):** `agents/<slug>/agent.json` declaring `command_spec.command` (a dedicated `bin/nectere-*` binary or the `bin/nectere-exec --role ...` multicall), auto-selecting `transport: "exec"` and `quota_class: "zero_token"` with member-scoped `nexexec1.*` HMAC tokens (`NC-2`) at `0` LLM tokens.

### 1.1 Core-20 Wave-0 Specialists (`13 / 20`; CL-1 Auto-Routing & Auto-Scaling Now Live)

| # | Agent Slug | Pillar | Role (T0) | Default Model (`ModelProfile`) & Cascade | T0 Policy & Status | Activation Threshold & Negative Trigger |
|---|---|---|---|---|---|---|
| 1 | `micro-shard-scout` | Speed & Scale | `worker` | `anthropic/claude-haiku-5-5` -> `google/gemini-3-flash` | `bounded_research` · **Full** | **Activate:** any atomic read-only `trivial` shard (`<=3` files or single check, even on `<4`-task swarms). **Skip:** multi-file edits or complex synthesis. |
| 2 | `batch-fast-witness` | Speed & Scale | `verifier` | `google/gemini-3-flash` + `cross-family verifier` | `bounded_research` · **Full** | **Activate:** `>=4` trivial/standard shards or `VerifierPool` queue `>=4` (batch `1–8`, rotate `>10`). **Skip:** security/crypto/kernel tasks. |
| 3 | `context-compactor-reducer` | Speed & Scale | `worker` | `anthropic/claude-haiku-5-5` -> `google/gemini-3-flash` | `bounded_research` · **Full** | **Activate:** `len(depends_on) > 8`, `>32 KiB` upstream artifacts, or `>=5` child tasks; owns Wave-1 `promote_to_parent=true`. **Skip:** `<=4`-task fan-ins. |
| 4 | `worktree-merge-train` | Speed & Scale | `operator` | `google/gemini-3-flash` -> `anthropic/claude-opus-5-5` | `yolo` (`approval / permission` policy) · **MVP** | **Activate:** `>=3` coding tasks overlap `owned_paths` in worktrees (`git merge-tree` + bisect). **Skip:** `<=2` disjoint edits. |
| 5 | `accord-stage-architect` | Agreement & Gov | `accord_compiler` *(advisory)* | `anthropic/claude-sonnet-5-5` -> `anthropic/claude-opus-5-5` | `bounded_research` · **Full** | **Activate:** `>=2` competing proposals, `>=3` evidence artifacts, or `>=10` voters needing subcommittees. **Skip:** single-path `<8`-member swarms. |
| 6 | `sealed-veto-councilor` | Agreement & Gov | `verifier` | `anthropic/claude-sonnet-5-5` paired w/ `cross-family verifier` | `bounded_research` · **Full** | **Activate:** `3–7` cross-family councilors on Stage-2 `sealed_paillier` gates (no board posting). **Skip:** runs with `0` Accords. |
| 7 | `split-verdict-mediator` | Agreement & Gov | `verifier` *(standby)* | `google/gemini-3-flash`; `anthropic/claude-opus-5-5` / orthogonal `cross-family verifier` override | `bounded_research` · **Full** | **Activate:** `start_parked: true`; wakes on `isSplit` (`>=2` splits) or `rework_exhausted`. Precedence #2 behind Healer. |
| 8 | `spec-defect-renegotiator` | Agreement & Gov | `broker` *(advisory)* | `google/gemini-3-flash` -> `anthropic/claude-opus-5-5` | `bounded_research` · **MVP** | **Activate:** `start_parked: true`; wakes strictly on `specification_defect_reported` or Mediator `spec_ambiguity`. Precedence #3. **Skip:** normal code bugs. |
| 9 | `fractal-subswarm-architect` | Self-Org & Deleg | `worker` -> child `coordinator` | `anthropic/claude-sonnet-5-5` at `d=0..2` -> `google/gemini-3-flash` at `d>=3` (`auto_depth_decay: true`) | `bounded_research` *(read-only; delegates edits)* · **Full** | **Activate:** `>=3` orthogonal sub-modules (`>180s`, `depth < max_depth`, `>25%` budget). **Skip:** `<=2` files or `<25%` budget. |
| 10 | `hypothesis-tournament-director` | Self-Org & Deleg | `worker` -> branch `coordinator` | `anthropic/claude-sonnet-5-5` -> `google/gemini-3-flash` / `anthropic/claude-haiku-5-5` child probes | `bounded_research` *(worktree branches)* · **Full** | **Activate:** `>=2` incompatible designs or gen-1 design dissent with `TreeBudget >= 35%` (`K<=4` + `t0_probe` + `prune`). **Skip:** deterministic tasks. |
| 11 | `workspace-conflict-arbiter` | Self-Org & Deleg | `broker` *(advisory)* | `google/gemini-3-flash` (`anthropic/claude-haiku-5-5` eligible for trivial reads) | `bounded_research` · **Full (Style #2)** | **Activate:** `>=2` concurrent swarms on same `wsKey`, `>=5` overlapping paths, or first lease conflict. **Skip:** `read_only=true` swarms. |
| 12 | `comlink-remote-executor` | Comlink Fed | `worker` | `anthropic/claude-sonnet-5-5` / `google/gemini-3-flash` | `bounded_research` (`approval / permission` policy) · **Auto-Routed (CL-1)** | **Activate:** `transport: "auto"` or `comlink_peer: "auto"` (auto-selects healthiest verified Comlink v2 peer via `SelectBestRemotePeer` / `PickHostForTask` with fail-closed local fallback & DualLane `BindBulkCall`). **Skip:** `<30s` local single-file edits. |
| 13 | `federated-verifier-guild` | Comlink Fed | `verifier` | `google/gemini-3-flash` + `cross-family verifier` (strict cross-family) | `bounded_research` · **Auto-Scaled (CL-1)** | **Activate:** remote `verifier_farm` Comlink peer auto-scaled by `autoScalePoolVerifierAsync` on queue pressure or local 3P quota saturation. **Skip:** routine `<8`-member local runs. |

### 1.2 Optional Wave-0 Specialist Bridges (`7` Shipped)

Seven additional specialized archetypes shipped alongside Wave 0 (`tier0_ship_now_5x4_20` bridge) and active in Wave 1:

| # | Agent Slug | Pillar | Role (T0) | Default Model (`ModelProfile`) | T0 Status & Operational Caveat | Activation Summary |
|---|---|---|---|---|---|---|
| 14 | `speculative-hedge-racer` | Speed & Scale | `worker` | `anthropic/claude-sonnet-5-5` | **MVP** *(2-child race + `prune`; `approval / permission` policy)* | Parallel race for high-tail critical tasks; prunes loser on first `accept`. |
| 15 | `breach-incomplete-salvager` | Agreement & Gov | `healer` | `google/gemini-3-flash` | **Full** | Salvages partial deliverables from `failed_safely` / `incomplete` / unsettled leaves. |
| 16 | `topology-dag-refactorer` | Self-Org & Deleg | `operator` *(advisory)* | `google/gemini-3-flash` | **Full** *(additive DAG split)* | Splits critical-path bottlenecks into finer ready shards via `nex_task_create`. |
| 17 | `emergent-knowledge-crystallizer` | Self-Org & Deleg | `worker` *(read-only)* | `google/gemini-3-flash` | **Full** *(use `bounded_research`)* | Distills noisy board chatter into structured `contract` / `hazard` blackboard entries. |
| 18 | `sandbox-hw-executor` | Comlink Fed | `actuator` | `google/gemini-3-flash` | **MVP** *(manual `edge` peer; `approval / permission` policy)* | Executes platform-pinned builds/tests (`darwin-arm64`, GPU/CDP) on explicit `edge` peers. |
| 19 | `mobile-accord-concierge` | Comlink Fed | `worker` | `google/gemini-3-flash` | **Full (CL-4)** *(`<=3500 B` `ActionCard` + Ed25519)* | Formats pending human-actionable escalations (`pending_permission`, `pending_question`, `budget_threshold`, `effect_quarantined`, `custom`) into bounded `<=3500 B` `ActionCard` payloads with Ed25519 owner-signed `ActionCardReply` verification (`CL-4`); coordinator-only outcomes route to `@coordinator`. |
| 20 | `cross-repo-conductor` | Comlink Fed | `operator` *(advisory)* | `anthropic/claude-sonnet-5-5` | **Full** *(read-only probes)* | Coordinates multi-repo dependency ordering and `nex_workspace` handoffs across active checkouts. |

### 1.3 Wave-1 Graduated Agents (`6` Newly Unlocked: `4` Pure Style #3 + `1` Hybrid + `1` Unblocked `kv-prefix-primer`)

Wave 1 (`NC-1` + `NC-2` + `bb-21`) unlocked all 5 executable/hybrid Core-20 specialists with member-scoped `nexexec1.*` sidecar authentication (`transport: "exec"`) and unblocked `kv-prefix-primer` safely under `bb-21`:

| # | Agent Slug | Pillar | Style & Binary / Model | Role & `quota_class` | Wave-1 Status & Activation Trigger |
|---|---|---|---|---|---|
| 21 | `zero-token-gate-witness` | Speed & Scale | **Style #3** (`bin/nectere-gate-witness`) | `verifier` · `zero_token` | **Live (NC-2).** Deterministic command, `file_exists`, `json_valid`, and SHA-256 artifact gate verifier signing Ed25519 `WitnessReview`s at `0` LLM tokens. |
| 22 | `crypto-proof-verifier` | Agreement & Gov | **Style #3** (`bin/nectere-proof-verifier`) | `verifier` · `zero_token` | **Live (NC-2).** Offline cryptographic auditor verifying Nexum `TaskHandoff`s, `AccordBundle`s, CDS94/GMR Paillier proofs, and v1/v2 `ChildSwarmProofRollup`s at `0` LLM tokens. |
| 23 | `throughput-pacer-daemon` | Speed & Scale | **Style #3** (`bin/nectere-pacer`) | `operator` · `zero_token` | **Live (NC-2).** Deterministic AIMD concurrency and quota pacer across live buckets and congestion telemetry at `0` LLM tokens (`>=10`-member swarms). |
| 24 | `tree-budget-treasurer` | Self-Org & Deleg | **Style #3** (`bin/nectere-budget-treasurer`) | `operator` · `zero_token` | **Live (NC-2).** Deterministic `TreeBudget` & WTU treasurer enforcing 80%/95% burn thresholds and child caps with exact `swarm/cost.go` parity at `0` LLM tokens. |
| 25 | `liveness-deadlock-healer` | Self-Org & Deleg | **Hybrid #2+#3** (`bin/nectere-liveness-detector` + `google/gemini-3-flash`) | `healer` · `standard` / `zero_token` | **Live (NC-1+NC-2).** Pairs `O(V+E)` Tarjan SCC wait-for detection (`GET /api/swarms/{id}/waitfor`) with kernel-enforced `swap_stalled_witness` (`>90s` + SoD + `RequireStrictCrossFamily` + Ed25519 receipt) and `break_review_pin_livelock`. Precedence #1. |
| 26 | `kv-prefix-primer` | Speed & Scale | **Style #2** (`google/gemini-3-flash`, read-only) | `worker` *(strictly)* · `worker` | **Unblocked (bb-21).** Warms shared repo/contract KV prefix once so `>=4` sibling `RoleWorker`s can `fork_from` it; `RoleVerifier` `fork_from` is hard-banned fail-closed and `ForkRootConvID` enforces cross-tree SoD. |

### 1.4 Wave-2 Graduated Agents (`6` Agents)

Wave 2 (`NX-1..NX-6` + `CL-2..CL-4`) graduated the final `2` Core-20 archetypes (`binding-actuation-executor`, `comlink-mesh-broker`) plus `4` specialized Wave-2 archetypes (`comlink-event-sentinel` and `3` Style #2 specialists), completing the `38` planned wave agents:

| # | Agent Slug | Pillar | Style & Binary / Model | Role & `quota_class` | Wave-2 Status & Activation Trigger |
|---|---|---|---|---|---|
| 27 | `binding-actuation-executor` | Agreement & Gov | **Style #3** (`bin/nectere-actuator`) | `actuator` · `zero_token` | **Live (NX-1+NX-2, Core-20 #19).** Offline-verifies decided `AccordBundle` commitments and actuates `WinningBinding` via capability-fenced `nex_external_effect` + `ActuateAccordBindingFenced` with idempotent receipts at `0` LLM tokens. |
| 28 | `comlink-mesh-broker` | Comlink Fed | **Style #3** (`bin/nectere-mesh-broker`) | `broker` · `zero_token` | **Live (CL-2+CL-3, Core-20 #20).** Queries `nex_federation_peers` (signed `introduction.Profile` + `HostCapacity` + `max_calls=128` DualLane telemetry) and deterministically scores/selects remote workers & `verifier_farm` peers at `0` LLM tokens. |
| 29 | `comlink-event-sentinel` | Comlink Fed | **Style #3** (`bin/nectere-event-sentinel`) | `operator` · `zero_token` | **Live (CL-2+NC-2).** Standing zero-token health, telemetry, wait-for SCC, restart, slow-HTTP, and revision sentinel with per-scope cooldown deduplication emitting structured `hazard` entries at `0` LLM tokens. |
| 30 | `constitutional-invariant-guardian` | Agreement & Gov | **Style #2** (`google/gemini-3-flash`, read-only) | `verifier` · `verifier` | **Live (NX-4).** Read-only witness/voter auditing Layer-0 immutability (`ErrConstitutionalLock`), signed L1–L5 steering, `SubLease` envelopes (`NX-5`), and `chargeledger` invariants via `nex_witness_review` / `nex_accord_vote`. |
| 31 | `capability-auction-dispatcher` | Speed & Scale | **Style #2** (`google/gemini-3-flash`, read-only) | `broker` · `standard` | **Live (NX-4+CL-2).** Matches ready tasks to specialist `required_agent` / `capability_tags`, tunes `AllowPrefixStealAfterSec` work-stealing, and dispatches claims across worker pools. |
| 32 | `external-ci-incident-responder` | Comlink Fed | **Style #2** (`google/gemini-3-flash`, `approval / permission` policy) | `worker` · `complex` | **Live (NX-2+CL-4).** Triages `effect_quarantined` external CI/webhook hazards, reconciles ambiguous `nex_external_effect` dispatches (`action="reconcile"`), and coordinates `ActionCard` escalations. |

### 1.5 Additional Shipped Profiles (`5`)

| # | Agent Slug | Pillar | Style & Binary / Model | Role & `quota_class` | Status & Activation Trigger |
|---|---|---|---|---|---|
| 33 | `dynamic-steering-controller` | Self-Org & Deleg | **Style #2** (`ModelProfile` default, read-only) | `operator` · `standard` | **Experimental.** Dry-run-checked L3–L5 steering (`ttl_turns <= 5`) on `>=15`-member swarms with explicit `PermitSteer`; never touches L0 or L1–L2 policy. |
| 34 | `brokered-verify-worker` | Speed & Scale | **Style #3** (`bin/nectere-exec --role verify-worker`) | `worker` · `zero_token` | **Live.** Runs allowlisted build/test commands through the single-flight BuildBroker and reports signed execution receipts at `0` LLM tokens. |
| 35 | `threshold-decrypt-custodian` | Agreement & Gov | **Style #3** (`bin/nectere-exec --role threshold-custodian`) | `operator` · `zero_token` | **Live.** Isolates one `(t,n)`-threshold Paillier share and contributes Chaum-Pedersen partials; requires multi-custodian launch. |
| 36 | `bft-authority-node` | Agreement & Gov | **Style #3** (`bin/nectere-exec --role bft-authority`) | `operator` · `zero_token` | **Live.** Isolated Raft/HotStuff BFT authority signer for `EpochCommit` checkpoints; requires a multi-authority cluster. |
| 37 | `experimenter` | Experimentation | **Style #2** (`google/gemini-3-flash`, `approval / permission` policy) | `operator` · `standard` | **Specialist.** Evaluates active A/B experiments via `dag-ctl exp evaluate`, safely ramps/bakes via `--apply`, gates graduations on human approval, runs bounded graduation coding swarms, bumps runtime epochs, and runs canary rolling hot-swaps. |

*(Core Style #1 `[6]` + Wave-0 `[20]` + Wave-1 `[6]` + Wave-2 `[6]` + Additional `[5]` = **`43` shipped agents** = `6` core + `27` specialist LLM + `10` zero-token exec; `0` deferred.)*

---

## 2. Small-Swarm Activation Floors & Recovery Precedence

### 2.1 Small-Swarm `<=4`-Archetype Floor

Because historical swarms average **`5.82` tasks** and **`7.29` members** (`90.97%` use `0` Accords), spawning standing governance, brokerage, or routing daemons on small swarms injects `nex_worker_spawn` cold-start latency (`p50=1.90s`, `p90=5.52s`, `max=22.56s`) plus serial LLM hops, worsening the `77.0%` idle rate:

- **Swarms with `<=6` tasks or `<8` members:** Cap active archetypes at **`<=4` max**: `@coordinator` + the starting `nexum-worker` + independently enrolled `nexum-verifier`, plus at most one task-matched specialist (e.g. `micro-shard-scout` for atomic `<=3`-file / single-check read-only `trivial` leaves, `batch-fast-witness` at `4–8` routine reviews, or `context-compactor-reducer` only when `>8` fan-ins apply).
- **Never** pre-spawn `accord-stage-architect`, `sealed-veto-councilor`, `workspace-conflict-arbiter`, `throughput-pacer-daemon`, or `tree-budget-treasurer` on single-path `<8`-member runs without an active trigger.

### 2.2 Stuck-Task Recovery Precedence (`healer -> mediator -> renegotiator`)

For stuck or `gen >= 2` tasks, enforce strict single-owner triage in order so agents never thrash over the same task:

1. **`liveness-deadlock-healer` (Precedence #1):** Owns transport, lease, witness, or `ReviewPin` stalls (`>35s` active / `45s` / `90s` witness watchdog thresholds), orphan `unclaimed` tasks, unsettled `reported` child leaves (`auto_finish_children`), and `IncompleteReturn` closeouts.
2. **`split-verdict-mediator` (Precedence #2):** Wakes (`start_parked: true`) on live witness splits (`isSplit` / `challenge_assessment`) or `rework_exhausted` (`gen >= max_auto_rework`), classifies `{true_worker_defect, witness_false_positive, spec_ambiguity}`, publishes `calibration_rubric`, and hands `spec_ambiguity` downward.
3. **`spec-defect-renegotiator` (Precedence #3):** Wakes (`start_parked: true`) **only** on explicit `outcome: "specification_defect_reported"` or a `split-verdict-mediator` `spec_ambiguity` handoff; verifies defect against disk truth and emits `spec_diff` + replacement `TaskSpec` (identity-disjoint from both reporter and successor witnesses).

---

## 3. Protocol Discipline Rules

1. **`specification_defect_reported` (replacing `0/838` blind rework):** When task criteria contradict codebase reality or exceed scoped `owned_paths`, report `nex_work_report(..., outcome="specification_defect_reported")` with exact `file:line` evidence instead of burning `gen 2->4` retries.
2. **`interface_reservation` (replacing `0/51` reservations):** Before concurrent workers modify shared APIs or contiguous modules, publish `nex_blackboard_put(kind="interface_reservation", domain=..., title=..., body=..., notify_channel="contracts")` and check `nex_blackboard_query(include_ancestors=true)` first.
3. **`promote_to_parent` (replacing `0/51` promotions & `6` root errors):** Confirm `depth > 0` via `nex_swarm_status` before calling `nex_blackboard_put(..., promote_to_parent=true)`; never call `promote_to_parent=true` at root (`depth == 0`).
4. **`prune` & `tournament_eliminated` (NC-4):** When a `t0_probe` or competing hypothesis branch falsifies or loses a race, immediately call `nex_worker_manage(action="prune", child_swarm_id=..., reason="tournament_eliminated: ...", keep_partial=true)` (exempting losing tournament branches from `RunawayChildFailThreshold`) and record the failed hypothesis as a `hazard`.
5. **`merge_child` & Leaf Barrier (NC-4):** Always land child worktrees via `nex_worker_manage(action="merge_child", child_swarm_id=..., allow_disjoint_dirty=true)` before finishing; `finish(status="completed")` now enforces a recursive pre-finish unsettled-leaf barrier unless `force: true` or `status: "cancelled"`.
6. **Silent & Channelized Board (NC-4 512-entry LRU):** Always specify `channel` (`contracts`, `hazards`, `task:<name>`, `domain:<name>`) and `intent` (`fyi`, `contract`, `request_reply`, `critique`) on `nex_board_post`. Set `silent: true` for passive telemetry, receipts, and blackboard mirrors; keep `ttl_hops` bounded (`<=2` default).
7. **Bounded I/O, Arg Coercion & Zero-Token Parking (NC-3):** Keep `nex_work_report.content` `<=200 lines`; `nex_artifact_read` now defaults to `max_bytes: 65536` (64 KiB; pass `-1` for unbounded, or tighter caps such as `8192` for scouts / `16384` for compactors & batch witnesses); MCP arg coercion normalizes minor scalar/dotted-path drift and emits structured `schema_hints`; park via `nex_wait(swarm_id="all", wake_mode="mentions")`.

---

## 4. Wave-1 Lifted Guardrails & Kernel Enforcement

All four temporary Wave-0 workarounds are now **enforced directly in the Go kernel** as of Wave 1:

- **`permission_policy: "strict"` Reconciled (NC-1):** `swarmWatchdog` now delegates `strict` steps to `coordinator.EvaluatePermission("strict", ws)` with a hardened read-only shell allowlist (blocking shell chaining, mutating flags, path spoofing, and abbreviated long options). Strictly read-only steps auto-approve (`PERMISSION_SCOPE_ONCE`), while mutating steps remain pending in the Attention queue.
- **Witness Assignment & Independence Kernel-Enforced (P0 + NC-1 + NC-2):** Only `@coordinator` or members holding an explicit coordinator-delegated `assign_witnesses` permission (`PermitAssignWitnesses`) may set or override task witnesses. `RolePlanner` and all 5 attenuated sub-roles (`broker`, `healer`, `operator`, `accord_compiler`, `actuator`) are rejected fail-closed as witnesses across `CreateTask`, `ClaimTask`, `SubmitWitnessReview`, and `isCrossTreeWitnessDisjointLocked`. `bb-21` additionally bans `RoleVerifier` `fork_from` and verifies immutable `ForkRootConvID` disjointness.
- **Accord Liveness & Approval Completion Fixed (`bb-22a/b/c`, `bb-23a/b`):**
  - `require_proposal_close: true` is now safe: `ProposalPolicy` persists in SQLite + `state.json` and rehydrates on restart (`bb-22c`), non-proposers no longer livelock `nex_wait` or Stop hooks (`bb-22a`), and coordinators with open Accords are guarded cleanly (`bb-22b`).
  - `ballot_mode: "approval"` + `auto_resolve: true` is now safe (`bb-23a`): atomic `choices{}` maps finalize by default (`finalize_ballot: true`), while single `option_id` shorthand waits until all options are voted or `finalize_ballot: true` is explicitly passed. Deadlocked unbroken ties promote cleanly via `nex_accord_promote` (`bb-23b`).
- **Anti-Hijack Task Routing Enforced (`P0-7`):** `required_agent` (alias `reserve_for_agent`) and `capability_tags` are now enforced across `autoDispatchUnlockedLocked`, `MarkWait` inline steals, `ClaimNextReady`, and `ClaimTask`, so specialist lanes can share ready queues safely without `nexum-worker` hijacking. A reserved task with no matching member stays unclaimed and visible; it never falls back to a generic worker.
