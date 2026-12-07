# Peer Workspace Bus & Governance Reference (Antigravity)

Detailed reference supporting [SKILL.md](../SKILL.md) Steps 5–6 and the Peer Workspace Bus section.

## Peer Workspace Bus — `nex_workspace` (8 Actions)

Coordinates concurrent sessions in the same repository (sibling `/nectere` swarms, linked local worktrees, solo Antigravity chats, and symmetric cross-host **Comlink v2** peers matched by `repo_fingerprint`). `nex_swarm_init` and `nex_swarm_status` append an `Active Workspace Peers` footer when peers are active, and `SessionStart` / `PreInvocation` hooks inject compact `<nectere_workspace>` context.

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
- **Advisory overlap notices:** `PostToolUse` emits `<nectere_workspace_advisory>` on peer overlap or edits outside `owned_paths` without blocking edits or `Stop`.
- **Comlink Workspace Mesh env vars:** Configure symmetric cross-host peers via `NECTERE_COMLINK_WORKSPACE_PEERS` (disjoint from `NECTERE_COMLINK_ALLOWED_PARENTS`) and `NECTERE_HOST_LABEL`.

## Extended Accord Governance Details

- **Public Accord (`privacy: "public"`):** Best for brainstorming, proposal generation, role-gated decisions, and evidence-guarded choices.
  - `evidence_tasks: [...]` attests finalized upstream task names via kernel `TaskHandoff` replay (or declares them upfront for deferred attestation as tasks finalize).
  - Per-option guards inside `options[]`: `id`, `title`, `disposition`, `require_evidence_tasks`, `require_accepted`, `require_no_witness_dissent`, `extra_mandatory_roles`.
  - Governance controls: `weights`, `voter_roles`, `mandatory_roles`, `quorum`, `min_approval_weight`, `min_approval_margin_weight`, `tie_break`, `veto_overridable`, `override_weight`, `veto_allowed_roles`.
- **Sealed Paillier Accord (`privacy: "sealed_paillier"`):** Best for cross-family quality gates, security sign-offs, and bias-free consensus (requires fixed `options`, `allow_proposals: false`).
  - Generates a 2048-bit Paillier keypair persisted encrypted in the swarm vault across restarts, issues zero-knowledge CDS94 validity proofs on every encrypted ballot (`nex_accord_vote`), preserves non-equivocating veto openings in the vault, and runs verifiable homomorphic tallying + GMR decryption proofs on `nex_accord_resolve`.
- **Two-stage promotion:** Promote a decided Stage-1 public Accord into a fixed-option Stage-2 Accord (default `privacy: "sealed_paillier"`) via `nex_accord_promote(source_gate_id=..., target_gate_id=..., top_k=..., option_ids=[...], carry_guards=true, privacy="sealed_paillier")`.

## Storage & Runtime Cache Limits

- New swarms default to per-swarm SQLite WAL (`NECTERE_STORE_BACKEND=sqlite`).
- Runtime cache ceilings are configurable via `NECTERE_NEXUM_CACHE_MB` (`256` MiB default per swarm) and `NECTERE_NEXUM_TOTAL_CACHE_MB` (`1536` MiB daemon-wide).
