# Peer Workspace Bus & Governance Reference (OpenCode)

Detailed reference supporting [SKILL.md](../SKILL.md) Steps 4–6 and the Peer Workspace Bus section.

## Peer Workspace Bus — `nex_workspace` (8 Actions)

Coordinates concurrent sessions in the same repository (sibling `/nectere` swarms, linked local worktrees, solo host chats, and symmetric cross-host **Comlink v3** peers matched by `repo_fingerprint`). `nex_swarm_init` and `nex_swarm_status` append an `Active Workspace Peers` footer when peers are active, and `ctx.session.hook("context")` (`session-start` / `pre-invocation`) / `ctx.tool.hook("execute.before")` hooks inject compact `<nectere_workspace>` context.

| Action | Purpose & Key Fields |
| --- | --- |
| `status` | Active swarms, linked-worktree siblings, solo sessions, remote Comlink peers, hard/soft path ownership, attributed dirty files (`include_dirty` default `true`), workspace notes, and unread count (allowed for unverified callers). |
| `join` | Explicitly register a solo session (`label`, `goal`, optional `paths`, `ttl_seconds` default `900`, max `3600`). |
| `claim` | Register **advisory soft path claims** (`paths`, `ttl_seconds`) for a solo session (does **not** acquire a hard Nexum `TaskLease`; swarm workers use task `owned_paths`). |
| `release` | Release soft path claims (`paths`) held by the session. |
| `note` | Publish a workspace-scoped durable note (`kind`: `contract` \| `hazard` \| `interface_reservation` \| `handoff`, `title`, `body`, `status`, `paths`, optional `artifact_ref`/`branch`/`commit_sha`). |
| `message` | Coordinate overlapping edits or cross-host handoffs (`to`: `swarm_id` \| `conv:<id>` \| `peer:<peer12>:<id>` \| `all`, `intent`: `fyi` \| `request_reply` \| `lease_request` \| `lease_yielded` \| `handoff`, `text`, `paths`, `thread_id`, `ttl_hops`, `silent`, `wake`). Server-monotonic `ttl_hops` defaults to `2`, clamped `0..6`, downgraded to `silent: true` at `0`. |
| `read` | Read workspace bus messages and notes (`since_seq`, `unread_only`, `kind`, `path`, `from`, `limit`). |
| `leave` | Unregister the solo session and release its soft claims. |

### Cross-Session Blackboard, Worktree & Environment Controls

- `nex_blackboard_query(include_workspace_peers=true)`: Includes sibling swarms' `contract` / `hazard` / `interface_reservation` entries and workspace-scoped notes.
- `nex_worker_spawn(scoped_paths=[...], include_dirty_paths=true)`: Preferred when spawning `workspace: "worktree"` off a shared dirty checkout; snapshots only scoped dirty files without mutating main `HEAD` or `.git/index`.
- `nex_worker_manage(action="merge_child", allow_disjoint_dirty=true)`: Default `true`; merges child worktree commits while preserving unrelated dirty peer files in the parent checkout.
- **Dirty-peer etiquette:** Do **not** abort solely because the repo is dirty; **never** revert peer files, run `git add -A`, or run broad `git checkout -- .` when peers are active.
- **Advisory overlap notices:** `ctx.tool.hook("execute.after")` emits `<nectere_workspace_advisory>` on peer overlap or edits outside `owned_paths` without blocking edits or `Stop`.
- **Comlink Workspace Mesh env vars:** Configure symmetric cross-host peers via `NECTERE_COMLINK_WORKSPACE_PEERS` (disjoint from `NECTERE_COMLINK_ALLOWED_PARENTS`) and `NECTERE_HOST_LABEL`.

### Cross-Conversation Artifact Staging Convention

Because each session's host conversation artifact directory is isolated and read-only witnesses cannot write outside their own session, multi-member swarms follow a three-step artifact staging handoff:

1. **Worker authoring & staging:** Author conversation artifacts inside the worker's own conversation artifact directory, and mirror reviewable deliverables (patches, status snapshots, test logs, or reports) to `/tmp/<task>-stage/` (or `/tmp/<task>-{diff.patch,status.txt,test.log}`) together with SHA-256 checksums (`sha256sums`). Keep `nex_work_report.content` `<=200 lines` and reference the staged paths and digests.
2. **Witness verification:** Read-only witnesses inspect `nex_artifact_read(task_name=...)` and verify staged files in `/tmp/<task>-stage/` against their `sha256sums` before submitting `nex_witness_review`.
3. **Coordinator promotion & cleanup:** Only after acceptance (`nex_task_resolve(..., outcome="accept")`), the coordinator copies verified outputs from `/tmp/<task>-stage/` into the coordinator's target location and registers final artifact metadata, removing temporary staging files at swarm closeout.

## Collaborative File Editing (`nex_scriptum`), Codex Memory (`nex_codex`), Fari (`nex_fari`) & Cooperation

- **Scriptum (`nex_scriptum`, 8 actions: `open`, `read`, `edit`, `sync`, `resolve`, `report`, `apply`, `discard`):** Dedicated local-member-only tool for collaborative in-memory file edits bound to a task lease (legacy `nex_workspace(action="scriptum_*")` callers remain routed transparently for backward compatibility).
  - **Codex backend (`backend="codex"`):** `nex_scriptum(swarm_id=..., task_name=..., action="open", path=..., backend="codex", contributors=[...])` takes one `edit` per writer against a common base; on conflict the coordinator runs `discard` and reopens.
  - **Replicated drafts (`replicated=true`):** `nex_scriptum(swarm_id=..., task_name=..., action="open", path=..., replicated=true, contributors=[...])` (without `backend`) gives the leased writer and two contributors independent in-memory drafts. Cite `task_name` and `decision` in `nex_fari`; only the leased writer can call `resolve`.
  - **Lifecycle:** Coordinator opens the file; run `sync` before the leased writer calls `report`; after witness acceptance the coordinator calls `apply`.
- **Codex Memory (`nex_codex`):** Coordinator opens one local signed in-memory session with `nex_codex(swarm_id=..., action="open", writers=["alice","bob"])` using exact member names. Use `status` to find `session`, `put` for one immutable signed UTF-8 value (1–8192 bytes) per writer, `get` (`writer`) to read (writers + coordinator), and `close` (coordinator only).
- **Fari Private Frames (`nex_fari`):** Signed private in-memory peer messages locally or over Comlink (`nex_fari(swarm_id=..., action="send", peer="...", kind="say", text="...")`; use `inbox` and `read` to catch up; `which`/`clarify` require a verified `reply_to` ID; remote access requires an attachment or active assignment; frames grant no approval).
- **Cooperation (Testis / Concordia / Legatus):**
  - Declare one primary output and one optional policy pin in `nex_task_create`; confirm sharing approval.
  - In `NECTERE_REPRODUCTION_DIR`, pin `reproduction_sha256` from `dag-ctl reproduce --policy FILE`, repeat with `--evidence FILE --owner FILE --witness FILE`, and report `sha256:<owner digest>` as content.
  - Pin `aggregation_sha256` from `dag-ctl aggregate --input FILE` with approved study/keys and report full JSON with signed summaries.
  - Use `nex_federation_peers(forum=true)` with `NECTERE_FORUM_INPUT` for discovery only; read `reports/` with Legatus and preview `dag-ctl recheck --graph vestigium.json --bindings FILE --plan`.

## Extended Accord Governance, Threshold DKG, BFT & Wave-2 Actuation Details

- **Public Accord (`privacy: "public"`):** Best for brainstorming, proposal generation, role-gated decisions, and evidence-guarded choices (raised NX-3 caps: up to `256` participants, `512` roles, `4096` events, `1 MiB` spec).
  - Open via `nex_accord_open` (`gate_id`, `purpose`, `voters` or `subcommittee_members` / `derive_from_tasks`, `domain`, `ballot_mode`, `allow_proposals`, `allow_veto`, `auto_resolve`, `auto_actuate_binding`, `evidence_tasks`, `evidence_protocols`, `allow_successors`, `successor_specs`, per-option guards, `weights`, `voter_roles`, `mandatory_roles`, `quorum`, `min_approval_weight`, `tie_break`).
  - Propose via `nex_accord_propose(gate_id=..., id=..., title=..., freeze_proposals=false)`.
  - Vote via `nex_accord_vote(gate_id=..., option_id=..., position="approve", choices={...}, finalize_ballot=true, veto_option_id=..., veto_evidence_ids=[...], veto_reason=..., rationale=..., park=true)`.
  - Resolve via `nex_accord_resolve(gate_id=..., reason=...)`.
  - `evidence_tasks: [...]` attests finalized upstream task names via kernel `TaskHandoff` replay (or declares them upfront for deferred attestation).
  - `evidence_protocols: [...]` (`EvidenceProtocols`) binds verified `ProtocolV2` evidence bundles (`{id, protocol_id, task_name, expected_head, expected_authority}` or string) directly into Accord evidence verification.
  - Per-option guards inside `options[]`: `id`, `title`, `disposition`, `require_evidence_tasks`, `require_accepted`, `require_no_witness_dissent`, `extra_mandatory_roles`. Guard satisfaction is evaluated lock-free via `EvaluateGuards` (`EvaluateAccordGuards` / `EvaluateAccordBundleGuards`) and persisted in `AccordRecord.GuardStatuses`.
  - **NX-1 Binding Actuation & Successors (`auto_actuate_binding`, `AllowSuccessors`/`SuccessorSpecs`):**
    - `auto_actuate_binding: true` on `nex_accord_open` verifies the decided `AccordBundle` offline (`VerifyAndAuthorizeAccordBinding`) and actuates `WinningBinding` (`BindingTaskSpec`, `BindingProtocolSpec`, or `BindingDisposition`) through NX-2 `ActuateAccordBindingFenced` (`EffectAdapter` + `DurableCoordinator` + `accord_actuations.enc`) so restarts never double-actuate.
    - `allow_successors: true` + `successor_specs: [...]` (`AllowSuccessors` / `SuccessorSpecs`) authorize deterministic successor `ProtocolV2` specs via `nex.AuthorizeSuccessorsFromAccord` / `nex.CreateSuccessorsFromAccord` against `ReturnManifest.SuccessorSpecs`.
    - **Task Dispositions & `WorkSpecDefect` Routing (`renegotiate` / `refuse`):** `nex_task_resolve` accepts `disposition` (`continue` | `retry` | `renegotiate` | `refuse`; rejects `auto_reclaim=true` on `renegotiate` / `refuse`) and `successor_specs` (`0..16` unique 64-hex hashes). When a worker reports `outcome: "specification_defect_reported"` (`nex.WorkSpecDefect`), the kernel bypasses blind `auto_settle` accept/rework loops, keeps gen-1 `reviewed`, records an informational `spec_defect_renegotiate` row (non-pending, no human escalation) plus a `system` audit entry, and urgently wakes `@coordinator` and any `spec-defect-renegotiator`.
  - Governance controls: `weights`, `voter_roles`, `mandatory_roles`, `quorum`, `min_approval_weight`, `min_approval_margin_weight`, `tie_break`, `veto_overridable`, `override_weight`, `veto_allowed_roles`.
  - `voters` is optional when `subcommittee_members` or `derive_from_tasks` (`1..255` non-coordinators) is supplied.
- **Sealed, Two-Phase & `(t,n)-Threshold Paillier` (`sealed_paillier` | `two_phase_sealed` | `threshold_paillier`):** Best for cross-family quality gates, security sign-offs, and bias-free consensus (requires fixed `options`, `allow_proposals: false`).
  - Draws 3072-bit Paillier keypairs from the pre-warmed key pool (`NECTERE_PAILLIER_KEY_POOL_SIZE`, default `4`, clamped `1..8`, max `2` concurrent keygens), issues binary `NXOR\x01` CDS94 validity proofs (`3.78x` smaller than legacy JSON), persists incremental Accord snapshots for O(1)-prefix reload, stores 32-byte salted `RationaleHash` records post-`Transact`, keeps plaintext `veto_reason` strictly separate from sealed `rationale`, and releases anonymous CSPRNG-shuffled rationales post-tally when `ParticipatingCount >= 2` (`reveal_rationale_authors: false` default).
  - Protocol v3 adds two-phase proposal freeze (`freeze_proposals=true` / `proposal_close_at`) and non-custodial `(t,n)` DKG (`threshold_enabled=true`, `threshold`, `threshold_authorities`, `threshold_public_bundle`). Authorities submit independent Chaum-Pedersen partials via `nex_accord_resolve(gate_id=..., contribute_partial=true)` or `threshold_partial` after `prepare_threshold_snapshot=true`.
  - **Raft / HotStuff BFT Go Engine APIs:** `nex_swarm_init` accepts `protocol_version` (`2` | `3`) and `consensus_mode` (`"single"` | `"majority"` Raft | `"bft"` HotStuff BFT, `authority_members`, `threshold_t`, `threshold_n`). `EpochCommit` anchoring requires authority-held Ed25519 signers through the Go engine API (`AnchorSwarmStreamingWorkReport`, `AnchorSwarmProtocolV3Transcript`, `AnchorSwarmTwoPhaseThresholdAccord`).
- **Two-stage promotion & Proof Export:** `nex_accord_promote` promotes a decided Stage-1 public brainstorm Accord into a fixed-option Stage-2 Accord (default `privacy: "sealed_paillier"`), committing Stage-1 lineage into Stage-2 `PolicyHash` (`source_gate_id`, `target_gate_id`, `top_k`, `option_ids`, `derive_from_tasks`, `carry_guards=true`, `privacy="sealed_paillier"`). Export v2+v3 proofs anytime via `nex_proof_export(task_names=[...], accord_gate_ids=[...], include_children=true, include_v3_proofs=true)`.

## Extended MCP Tools (`38` Total Across Core, Wave-2 & Protocol Surfaces)

The full `nectere` MCP server exports **`38` `nex_*` tools** (`ToolDefinitions()`), filterable per role via `NECTERE_MCP_PROFILE=worker|verifier|coordinator|all` (default `all`). Highlighted Wave-2 & protocol tools:

| Tool | Role & Access Gate | Purpose & Key Parameters |
| --- | --- | --- |
| `nex_proof_export` | Read-only (allowed unverified with `swarm_id`, `verifier`, `crypto-proof-verifier`) | Offline-verifiable cryptographic proof export returning verified `TaskHandoffs`, `AccordBundles` (+ `GuardStatuses`), `EvidenceProtocolBundles`, v3 proofs (`include_v3_proofs`), and optional descendant `ChildSwarmProofRollups` (`task_names`, `accord_gate_ids`, `include_children`). |
| `nex_external_effect` | `@coordinator`, `actuator`, or `external_effects`-scoped workers (**denied** for read-only `verifier`) | Capability-fenced crash-safe external effects backed by `nexum/adapter` `EffectAdapter`, AEAD Outbox, `DurableCoordinator`, and `EpochSealer` (`action`: `intend` \| `apply` \| `status` \| `list` \| `reconcile`; `effect_id`, `namespace` [`blackboard` \| `accord_actuation` \| `comlink_dispatch` \| registered custom namespaces], `payload`, `accord_gate_id`, `idempotency_key`, `dry_run`, `phase`). Unregistered namespaces fail closed; ambiguous outcomes quarantine with `effect_quarantined` attention + `hazard` blackboard entry. |
| `nex_budget_transfer` | `@coordinator`, `broker`, `operator` (**denied** for `worker`/`verifier`; strict fail-closed subtree scoping) | Transfers or reclaims token budgets across hierarchical swarm scopes under deterministic `chargeledger` conservation (`sum(child_grants) <= root.max_tokens`) with Ed25519-signed `ScopeReceipts` (`action`: `transfer` \| `reclaim` \| `status`, `from_swarm_id`, `to_swarm_id`, `amount`, `reason`). Nearest-funded parent conservation prevents child swarms from pulling funds above their authorized subtree. |
| `nex_steer` | `set`/`revoke`: `@coordinator`, `operator`; `list`/`compose`: read-only (`L0` ALWAYS rejected with `ErrConstitutionalLock`) | Manages cryptographically signed L1–L5 steering directives (`nex.SignSteerDirective` / `VerifySteerDirective` / `ComposeContextStack`) persisted on the swarm and injected on member wake (`action`: `set` \| `revoke` \| `compose` \| `list`, `directive_id`, `layer` `1..5`, `op` `append`\|`replace`\|`revoke`, `content`, `priority`, `ttl_turns`, `expires_height`, `selector`, `member`, `profile`). Layer 0 (`constitutional_l0`) is immutable. |
| `nex_federation_peers` | Read-only global (allowed unverified, no `swarm_id` required) | Lists and ranks live Comlink v3 federation peers combining `HostCapacity`, Ed25519-verified `introduction.Profile` metadata, `outcomes` v1 support, `max_calls=128` capacity, and DualLane bulk-lane status (`target_family`, `target_bucket`, `preferred_role`, `require_git_ref`, `require_online`, `require_verified_profile`, `min_free_slots`, `max_staleness_sec`, `preferred_host_kind`, `required_host_kind`, `include_offline`, `refresh_profiles`, `limit`, `forum`). |
| `nex_scriptum` | Local verified member (`@coordinator` opens/applies/discards; invited local workers edit/sync; leased worker resolves/reports) | Dedicated collaborative in-memory file-editing session tool split from `nex_workspace` (`action`: `open` \| `read` \| `edit` \| `sync` \| `resolve` \| `report` \| `apply` \| `discard`; `swarm_id`, `task_name`, `path`, `contributors`, `backend`, `replicated`, `revision`, `offset`, `before`, `after`, `reason`, `fari_id`). |
| `nex_inbox` | `list`/`get`: read-only (allowed unverified; exec-token scoped); `answer`: verified `@coordinator`/`planner` of target swarm | Unified cross-swarm human question inbox with optimistic revision guards (`action`: `list` \| `get` \| `answer`; `swarm_id`, `question_id`, `status`, `include_answered`, `revision`, `answer`, `answered_by` [ignored; uses verified caller], `request_id`). |
| `nex_continuity` | Read actions allowed unverified (exec-token scoped); `wait_for`: verified `@coordinator`/`planner` | Memoria handoffs, native `wait_for_swarm_ids` dependencies, and read-only mesh capacity (`action`: `handoffs` \| `handoff_get` \| `wait_for` \| `wait_status` \| `wait_list` \| `mesh_status`; `swarm_id`, `wait_for_swarm_ids`, `max_turn1_fanout`). |

## Storage & Runtime Cache Limits (NX-6)

- New swarms default to per-swarm SQLite WAL (`NECTERE_STORE_BACKEND=sqlite`) with split **lock-free `readDB` pools** (`OpenSQL*WithReadDB` across all 5 Nexum stores + `SQLCoordinator`) so concurrent read-only queries never contend with serialized writes. `goal_store_mode` (`"default"` | `"sharded"` or `NECTERE_GOAL_STORE=sharded` with `shard_count`) enables sharded `ShardedGoalStore`.
- Enterprise / multi-node deployments can opt into **PostgreSQL** via `NECTERE_POSTGRES_DSN` (driver `NECTERE_POSTGRES_DRIVER`, default `pgx`) and optional read-replica pool `NECTERE_POSTGRES_READ_DSN` (`BYTEA`/`BIGINT` schema).
- Byte-bounded Nexum runtime caches (`NECTERE_NEXUM_CACHE_MB` default `256` MiB/swarm; `NECTERE_NEXUM_TOTAL_CACHE_MB` default `1536` MiB daemon-wide LRA ceiling) measure `CacheBytes` as authenticated JSON plaintext bytes + 256 B/entry overhead (Go heap for parsed `sealed_paillier` values is typically ~2–3x plaintext).
