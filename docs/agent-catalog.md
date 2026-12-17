# Agent Catalog

For a [first local task](first-swarm.md), use `nexum-worker` to make the change and `nexum-verifier` to review it. The coordinator manages assignments. Use the tables below when a task needs a specialist.

The operator endpoint `GET /api/agents/inventory` lists each profile, its expected host file, whether that file is present, and whether its source and executable checks passed. Availability does not grant permission to run, review or delegate. `GET /api/agents` continues to return runtime descriptors and can omit flat Markdown or TOML prompts.

## Roles and support status

- **Default role** describes the actions a profile can take. A worker cannot review or settle its own work.
- **Status** helps you decide when to use the profile.
  - `core` — General-purpose profiles (`main_agent: true`). Worker and Verifier are the two starting roles.
  - `specialist` — Optional task-focused LLM subagent ready for local swarms.
  - `experimental` — Optional LLM subagent with MVP status, external-peer requirements, or narrow activation limits. Check **Limits & fallback** before relying on it.
  - `executable` — Zero-token local helper binary managed by the sidecar (`0` LLM tokens).

Each entry pairs a plain-language label (for example, **Check project rules**) with its stable identifier (`constitutional-invariant-guardian`). Keep using the exact identifier in pipelines, saved tasks, and MCP `agent` / `required_agent` fields.

> **Small-swarm guideline:** For swarms with 6 or fewer tasks (or fewer than 8 members), use at most 4 agent types and skip standing daemons. Five shipped profiles are packaged as independently signed extensions pinned in `extensions.lock.json` — see [Signed Extensions](EXTENSIONS.md).

## Core profiles (6)

Use one worker and one independently enrolled verifier for ordinary local tasks when policy permits. Keep explicit witness lists and any stronger review requirements. The other four core profiles support research, adversarial audits, synthesis and automated pipeline supervision.

| Plain-language label | Identifier | Default role | Status | When to use | Limits & fallback |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Run tasks and edit files | `nexum-worker` | `worker` | `core` | General coding, documentation, and test execution in your working tree or an isolated worktree. | Default worker for almost all tasks; use `micro-shard-scout` for small read-only checks. |
| Review work independently | `nexum-verifier` | `verifier` | `core` | Read-only audit of SHA-256 work reports and Accord voting from an independent model family. | Read-only (no edits or shell); cannot review its own work. Use `zero-token-gate-witness` for exact SHA-256 digest checks. |
| Supervise automated DAGs | `dag-coordinator` | `coordinator` | `core` | Autonomous supervision of multi-node pipelines: answers worker questions, checks criteria, and settles tasks. | Read-only; supervises rather than edits. In interactive `/nectere` sessions, your main chat acts as coordinator. |
| Brainstorm Swarm | `swarm-researcher` | `worker` | `core` | Low-cost models gather evidence in parallel. Larger models investigate gaps and contradictions. Independent verifiers check the findings. | For quick lookups, use a single session or `nexum-worker`. |
| Challenge plans and claims | `red-team-auditor` | `verifier` | `core` | Read-only adversarial audit of plans and research for contradictions, unsupported claims, and risks. | Read-only; returns structured pass or revision findings rather than editing files. |
| Write decision summaries | `synthesizer` | `worker` | `core` | Combines verified worker outputs and audit findings into crisp memos, briefs, or final deliverables. | Best after upstream tasks settle; do not use for raw codebase discovery. |

## Optional specialists by task (27)

Pick from these hidden subagents (`subagent: true`, `hidden: true`) only when a task matches their job.

### Fast parallel work & context compaction

| Plain-language label | Identifier | Default role | Status | When to use | Limits & fallback |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Run small read-only checks | `micro-shard-scout` | `worker` | `specialist` | Atomic read-only checks or extraction shards across 1–3 files at low token cost. | Read-only; skip for multi-file edits or complex synthesis. Fallback: `nexum-worker`. |
| Batch routine reviews | `batch-fast-witness` | `verifier` | `specialist` | Reviews 4–8 routine trivial or standard task reports per turn when the verifier queue grows. | Read-only; skip for security, cryptography, or critical tasks. Fallback: `nexum-verifier`. |
| Compact large fan-in outputs | `context-compactor-reducer` | `worker` | `specialist` | Folds more than 8 upstream dependencies or >32 KiB of artifacts into SHA-256-indexed summaries. | Read-only; skip for fan-ins of 4 or fewer tasks. Fallback: read upstream artifacts directly. |
| Warm shared worker context | `kv-prefix-primer` | `worker` | `experimental` | Loads shared repository and contract context once so 4+ sibling workers can fork from it. | Strictly `worker` role (`verifier` forking is hard-banned for independence); benefit depends on host prefix caching. Fallback: spawn `nexum-worker` directly without prefix warming. |

### Branching, worktrees & competing approaches

| Plain-language label | Identifier | Default role | Status | When to use | Limits & fallback |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Delegate multi-module sub-swarms | `fractal-subswarm-architect` | `worker` | `specialist` | Splits 3+ independent sub-modules into narrowed child swarms under a delegation grant and rolls up results. | Read-only delegator; skip for <=2 files or <25% remaining budget. Fallback: declare flat tasks in the root swarm. |
| Race competing designs | `hypothesis-tournament-director` | `worker` | `specialist` | Runs up to 4 probe-gated worktree branches to compare incompatible designs, prunes losers early, and lands the winner. | Read-only director; needs >=35% budget and falsifiable probes. Fallback: run a single `nexum-worker` path. |
| Split slow bottleneck tasks | `topology-dag-refactorer` | `operator` | `specialist` | Breaks coarse or serialized tasks into additive subtasks with disjoint `owned_paths`. | Read-only advisory role; cannot edit code or mutate witness lists. Fallback: split tasks directly via `nex_task_create`. |
| Race straggler tasks | `speculative-hedge-racer` | `worker` | `experimental` | Runs a time-boxed backup worker in an isolated worktree on critical-path stragglers (first verified wins). | MVP status; duplicates token spend and requires sandboxed worktree isolation (`PROCEED_IN_SANDBOX`). Fallback: use a single `nexum-worker` or `hypothesis-tournament-director`. |
| Merge overlapping worktrees | `worktree-merge-train` | `operator` | `experimental` | Rebases, bisect-tests, and integrates 3+ worktree branches whose edits overlap the same paths. | MVP status; requires isolated git worktrees and sandboxed shell commands. Fallback: assign disjoint `owned_paths` in the shared working tree or merge manually. |

### Workspace coordination & multi-repo changes

| Plain-language label | Identifier | Default role | Status | When to use | Limits & fallback |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Coordinate shared-file edits | `workspace-conflict-arbiter` | `broker` | `specialist` | Mediates overlapping path leases and `interface_reservation` entries when multiple swarms share one checkout. | Read-only; never edits code or changes witness lists. Fallback: coordinate `owned_paths` directly from the coordinator. |
| Coordinate multi-repo releases | `cross-repo-conductor` | `operator` | `specialist` | Plans dependency waves and workspace handoffs across multiple local repositories. | Read-only advisor; cannot edit files or witness lists. Fallback: sequence cross-repo tasks directly with `nexum-worker`. |
| Distill board discussions | `emergent-knowledge-crystallizer` | `worker` | `specialist` (signed extension) | Turns long discussion threads into structured `contract` and `hazard` blackboard entries. | Read-only passive curator pinned in `extensions.lock.json`; skip on short swarms. Fallback: post contracts directly with `nex_blackboard_put`. |
| Match tasks to specialists | `capability-auction-dispatcher` | `broker` | `specialist` | Routes ready tasks to specialists based on `capability_tags`, `required_agent`, and quota headroom. | Read-only broker; skip on small swarms (<=6 tasks). Fallback: use built-in `auto_dispatch` or `nex_task_claim`. |

### Review rules, votes & dispute resolution

| Plain-language label | Identifier | Default role | Status | When to use | Limits & fallback |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Check project rules | `constitutional-invariant-guardian` | `verifier` | `specialist` | Audits separation-of-duties rules, Layer-0 constitutional locks, steering budgets, and sealed Accord invariants. | Read-only verifier; never modifies repository files. Fallback: use `nexum-verifier` for standard review. |
| Design formal vote blueprints | `accord-stage-architect` | `accord_compiler` | `specialist` | Compiles validated public and sealed-ballot Accord blueprints, guard tables, and subcommittees. | Read-only compiler; excluded from voting and witness selection. Fallback: open a simple public Accord directly via `nex_accord_open`. |
| Cast sealed-ballot votes | `sealed-veto-councilor` | `verifier` | `specialist` | Inspects pinned evidence read-only and casts encrypted Paillier Accord votes with evidence-backed vetoes. | Read-only; cannot post to the board to prevent pre-tally leakage. Fallback: use `nexum-verifier` when no sealed Accord is required. |
| Resolve split review verdicts | `split-verdict-mediator` | `verifier` | `specialist` | Wakes when reviewers disagree or rework exhausts retries, classifying worker defects, false positives, or spec ambiguity. | Read-only standby reviewer (start parked); does not patch code. Fallback: coordinator inspects dissents directly. |
| Fix ambiguous task specs | `spec-defect-renegotiator` | `broker` | `experimental` | Audits `specification_defect_reported` claims against disk truth and drafts replacement task specs without moving goalposts. | MVP status; advisory only and cannot edit files or mutate witness lists. Fallback: coordinator revises the task spec via `nex_task_create`. |

### Recovery, stalls & human escalations

| Plain-language label | Identifier | Default role | Status | When to use | Limits & fallback |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Salvage failed or stalled work | `breach-incomplete-salvager` | `healer` | `specialist` | Investigates failed, stalled, or pruned tasks and packages honest partial-work salvage manifests for closeout. | Read-only closeout auditor; does not edit files or resume execution. Fallback: inspect task artifacts directly via `nex_artifact_read`. |
| Unblock stalled reviews and leases | `liveness-deadlock-healer` | `healer` | `experimental` | Hybrid healer combining `bin/nectere-liveness-detector` wait-for cycle checks with stalled-witness swaps and pin-livelock recovery. | Hybrid LLM + binary profile; requires `bin/nectere-liveness-detector` for wait-for scans and kernel checks for witness swaps. Fallback: inspect `nex_swarm_status` and reassign manually. |
| Adjust large-swarm steering | `dynamic-steering-controller` | `operator` | `experimental` | Issues dry-run-checked L3–L5 steering directives (`ttl_turns <= 5`) on large swarms (`>=15` members). | Requires explicit `PermitSteer` authorization and `>=15` members; read-only and cannot modify immutable L0 or L1–L2 policy. Fallback: coordinator adjusts task priority or model routing directly. |
| Summarize mobile approval cards | `mobile-accord-concierge` | `worker` | `experimental` (signed extension) | Distills human-actionable blockers (permissions, questions, budgets, quarantined effects) into concise decision cards for human owners on mobile. | MVP status; pinned in `extensions.lock.json`; read-only with zero autonomous override and strict encoder size limits. Fallback: resolve escalations in the desktop UI or CLI. |

### Remote peers, hardware & CI incidents

| Plain-language label | Identifier | Default role | Status | When to use | Limits & fallback |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Run tasks on remote peers | `comlink-remote-executor` | `worker` | `experimental` | Executes sandboxed tasks in detached worktrees on a paired Comlink v2 machine and returns patches and test transcripts. | Requires configured [Comlink](ecosystem.md) peer (`transport: "auto"` or `comlink_peer`) and `PROCEED_IN_SANDBOX`; fails closed to local. Fallback: run locally with `nexum-worker`. |
| Verify work on remote peers | `federated-verifier-guild` | `verifier` | `experimental` (signed extension) | Runs independent cross-host or cross-org review and sealed Accord voting on a remote verifier peer. | MVP status; pinned in `extensions.lock.json` (`witness: true`); requires a Comlink verifier peer. Fallback: local `nexum-verifier`. |
| Run OS or GPU hardware checks | `sandbox-hw-executor` | `actuator` | `experimental` | Runs platform-pinned builds, tests, or GPU/OS benchmarks on an explicitly addressed edge peer. | MVP status; requires manual explicit edge peer configuration and `PROCEED_IN_SANDBOX`. Fallback: run checks locally or via `nex_verify_run`. |
| Triage external CI incidents | `external-ci-incident-responder` | `worker` | `experimental` | Investigates failing CI/build runs in an isolated worktree and fences external CI actions behind Accord-backed effects. | Requires isolated worktree (`PROCEED_IN_SANDBOX`) and Accord-backed `nex_external_effect` configuration. Fallback: fix build failures locally with `nexum-worker` and push manually. |

### Experimentation & safe rollouts

| Plain-language label | Identifier | Default role | Status | When to use | Limits & fallback |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Manage A/B experiments | `experimenter` | `operator` | `specialist` | Evaluates active experiments via `dag-ctl exp evaluate`, safely ramps/bakes via `--apply`, gates graduations on human approval, runs bounded graduation coding swarms, bumps runtime epochs, and executes canary rolling hot-swaps. | Mutating operator (`run_command`); must never auto-graduate when `require_approval_for_graduate=true`. Fallback: run `dag-ctl exp` commands manually. |

## Zero-token executable helpers (10)

Executable helpers (`command_spec` manifests, `quota_class: zero_token`) run local Go binaries using scoped sidecar credentials and consume zero LLM tokens.

| Plain-language label | Identifier | Default role | Status | When to use | Limits & fallback |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Verify exact artifact digests | `zero-token-gate-witness` | `verifier` | `executable` (signed extension) | Automated digest check (`bin/nectere-gate-witness`) that signs a `WitnessReview` when reported bytes match a pinned SHA-256. | Pinned in `extensions.lock.json` (`witness: true`). Managed sidecar review accepts only a single `artifact_sha256` criterion and cannot judge semantic quality. Fallback: `nexum-verifier` or human review. |
| Verify cryptographic proofs offline | `crypto-proof-verifier` | `verifier` | `executable` | Offline auditor (`bin/nectere-exec --role proof-verifier`) checking `TaskHandoff`s, `AccordBundle`s, Paillier proofs, and child rollups. | Does not auto-wake on general board notices; requires structured proof verification requests. Fallback: run `bin/dag-ctl swarm verify <swarm-id> --pretty`. |
| Pace concurrency and model quotas | `throughput-pacer-daemon` | `operator` | `executable` (signed extension) | Standing AIMD concurrency pacer (`bin/nectere-pacer`) balancing worker and verifier waves across live quota buckets. | Pinned in `extensions.lock.json`. Wakes on board notices; unnecessary on swarms with fewer than 10 members. Fallback: omit and rely on built-in model routing. |
| Track nested swarm token budgets | `tree-budget-treasurer` | `operator` | `executable` | Standing budget tracker (`bin/nectere-exec --role budget-treasurer`) enforcing 80%/95% burn thresholds and child `TreeBudget` caps. | Wakes on board notices; only needed on nested swarms with explicit `TreeBudget` caps. Fallback: monitor budgets directly via `nex_swarm_status`. |
| Execute approved Accord actions | `binding-actuation-executor` | `actuator` | `executable` | Offline-verifies decided `AccordBundle` commitments (`bin/nectere-exec --role actuator`) and runs idempotent fenced MCP actuations. | Does not auto-wake on general board notices; requires a decided Accord binding and authority-checked actuation request. Fallback: coordinator performs approved follow-up actions manually. |
| Select remote Comlink peers | `comlink-mesh-broker` | `broker` | `executable` | Scores online verified Comlink v2 peers (`bin/nectere-exec --role mesh-broker`) in <1 ms for remote worker or verifier placement. | Wakes on board notices; requires configured [Comlink](ecosystem.md) v2 peers (fails closed to local). Fallback: schedule workers locally without mesh routing. |
| Watch swarm health and hazards | `comlink-event-sentinel` | `operator` | `executable` | Standing observer (`bin/nectere-exec --role event-sentinel`) watching sidecar health, wait-for cycles, restart storms, and slow HTTP spikes. | Wakes on board notices; observational only (posts deduplicated `hazard` entries without remediating). Fallback: inspect `nex_swarm_status` or the dashboard directly. |
| Run allowlisted build and test checks | `brokered-verify-worker` | `worker` | `executable` | Runs allowlisted commands through the single-flight BuildBroker (`bin/nectere-exec --role verify-worker`) and reports signed receipts. | The sidecar accepts only the declared verify-worker role and NDJSON protocol. Fallback: call `nex_verify_run` from `nexum-worker`. |
| Hold a threshold decryption share | `threshold-decrypt-custodian` | `operator` | `executable` | Isolates one `(t,n)`-threshold Paillier secret share (`bin/nectere-exec --role threshold-custodian`) and submits Chaum-Pedersen partial decryptions. | Requires external multi-custodian launch and threshold Accord setup. Fallback: standard `sealed_paillier` or public Accord. |
| Participate in BFT consensus | `bft-authority-node` | `operator` | `executable` | Isolated Raft/HotStuff BFT authority signer (`bin/nectere-exec --role bft-authority`) verifying proposals and `EpochCommit` checkpoints. | Requires multi-authority cluster setup. Fallback: default single-authority mode (`consensus_mode: "single"`). |


## Refresh the inventory

When changing a profile or its catalog row, regenerate each host package before refreshing the embedded inventory. A new profile needs matching signals or a manual selection reason. The generated file records the expected hashes of canonical and rendered profiles.

```sh
make codex-agents cursor-agents claude-agents opencode-agents
go generate ./internal/swarm
go test -short ./internal/swarm -run '^TestAgent(Inventory|Guidance|Recommendation|Catalog)'
```
