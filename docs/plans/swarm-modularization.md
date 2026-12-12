# Swarm modularization and reliability plan

Status: P00–P18 implemented and validated. Stopped for review before P19; P19–P25 remain future work. Validation scope and fixture reruns are recorded in the checkpoints below.

Implementation evidence: [P10 checkpoint](swarm-p10-checkpoint.md), [P18 checkpoint](swarm-p18-checkpoint.md), and [P18 writer audit](swarm-p18-writer-audit.md). The P10 record also contains the tutorial acceptance specification and original measurements.

Prepared 2026-12-11 against `3722d80`; refreshed after `git pull --ff-only` against `2f8fe99` (post-v1.2.3). Source anchors refer to the refreshed checkout. This plan covers the architecture migration, associated correctness work, documentation, and release validation.

## Refresh against remote `2f8fe99`

The pull completed successfully and reported the checkout already current. The implementation branch is `codex/swarm-p10`. The original planning document was the only untracked content before implementation.

The new baseline pins Nexum **v3.1.0** and includes mesh-first placement, the build broker, DAG surgery/holds/skip/cancel/supersede and lifecycle receipts, shared test fixtures/crypto fixtures, remote CoW overlays, and local Linux task-lease enforcement. These are compatibility requirements for P00–P10, not features to remove or reconstruct from the old baseline. In particular:

- Preserve signed lifecycle receipts and every new terminal/held task state, including skip/cancel/supersede/bypass behavior before ordinary lease guards.
- Preserve explicit remote generation checks, mesh placement fallback policy, leaseworker launch/cancel behavior and overlay worktree metadata.
- Preserve current asynchronous dirty flushing and board digest/indexed-query performance during extraction; strengthened durable acknowledgement remains P20.
- Reassess old defects rather than applying stale patches. Compilation failures now stop the separate Make recipes; only remaining multi-command recipe failures need correction. Resume already rejects `cancelling`, while teardown and outstanding cancellation completion still require a barrier.
- Keep current public testkit/crypto fixtures and measure the refreshed baseline. Do not compare performance to the superseded v1.0 implementation.

**P07 ownership clarification:** physical backend/pool/lease and projection implementations move to their own packages through P10. The current aggregate's residency/cache scheduling bridge remains in the facade until the P19 state-owner transfer. It is explicitly limited to selecting aggregate residency and invoking the backend; lower packages cannot retain `Manager`/`liveSwarm` or call back into them. Removing that bridge while retaining the old aggregate owner would create two owners. P19 remains responsible for its deletion.

**Checkpoint (extended by the user):** preserve and validate P00–P10, then implement P11–P18 and record ownership and validation evidence. Stop before P19. No deployment, push, or release is part of this batch.

## 1. Outcome and scope

Keep `swarm.Manager` as the public entry point. Existing MCP, HTTP, DAG, CLI, and federation callers retain their APIs while implementation moves behind a small set of explicit owners. By the end, `Manager` constructs dependencies, routes requests, translates compatibility values, and coordinates startup/shutdown. It does not contain task transitions, SQL, protocol signing, subprocess management, routing policy, or mutable task/resource registries.

The success criterion is independent change: review policy can change without understanding worker startup; worker startup can change without understanding proof storage; persistence failures can be tested without a live host; a task transition can be understood without following callbacks through the whole manager.

This remains one Go daemon with local packages and explicit calls. Existing Nexum protocol implementations, worktree safeguards, scoped authentication, storage layouts, and public tool contracts remain foundations. The plan does not introduce a network service decomposition or a universal event framework.

There are three separately reviewed kinds of work:

- **Extraction:** move responsibilities while preserving supported observable behavior and persisted formats.
- **Correctness and recovery:** deliberately change malformed-review handling, persistence failure behavior, ambiguous execution outcomes, and restart reconciliation.
- **Capability completion:** implement the executable-agent launch/wake lifecycle that is currently missing from the production spawn path.

Documentation evolves with verified behavior. The plan itself is repository documentation; the tutorial and runtime changes described below are future work.

## 2. Starting point and existing seams

The current [manager and live state](../../internal/swarm/engine.go) combine task coordination, member execution, stores, identities, routing, resource control, indexes, and background lifetimes. There are useful seams to preserve:

| Existing mechanism | How the migration uses it |
| --- | --- |
| `inFlightOps` plus generation/head/status revalidation | Becomes the explicit task-operation reservation and commit fence |
| Unlock → Nexum/vault I/O → relock in claim/review | First boundary between lifecycle orchestration and commitment implementation |
| Review results containing wake/cancellation requests | Becomes a typed transition result with explicit post-commit actions |
| `postUnlockEffects` in `lineage.go` | Preserves cross-swarm lock ordering during migration |
| `SwarmStateStore`, dirty sets, store leases | Starting repository contracts; retain indexed writes and shared-store lifetimes |
| `SlotReservation` and `rootTreeTracker` | One authority for root-wide reservations, allowances, and accounting |
| `pathLeaseIndex.TryAcquire` | Atomic workspace conflict-check-and-acquire across roots |
| `lsclient.API` and `FederationDispatcher` | Existing host and remote execution adapter boundaries |
| Existing external-effect outbox | Reuse operation identity, fencing, uncertainty, and reconciliation semantics |

Relevant source groups:

- [Task operations and manager lifecycle](../../internal/swarm/engine.go): `claimTaskLocked`, `reportWorkWithExpectedGen`, `witnessReviewLocked`, `resolveTaskLocked`, `NewManager`, `Close`.
- [Lineage and resources](../../internal/swarm/lineage.go), [budget and steering](../../internal/swarm/steering_ledger.go), [workspace bus](../../internal/swarm/workspace_bus.go), [path index](../../internal/swarm/path_trie.go).
- [Store opening and pooling](../../internal/swarm/store.go), [state persistence](../../internal/swarm/sql_state.go), [external effects](../../internal/swarm/effect_outbox.go).
- [Wake scheduling](../../internal/swarm/wake.go), [watchdog](../../internal/swarm/watchdog.go), [execution credentials](../../internal/swarm/exec_auth.go).
- [Federation orchestration](../../internal/comlinkbridge/federation.go), [federation persistence](../../internal/comlinkbridge/federation_store.go), [inbound operations](../../internal/comlinkbridge/daemon_handler.go).

The prior assessment reproduced acceptance of empty work after malformed coordinator reviews, replacement of an invalid existing vault key, and successful packaging after compiler failures. Its short race run also found a macOS path-expectation failure, a Node asynchronous test-harness failure, and a reproducible stop-guard assertion failure. These are baseline findings, not defects caused by this refactor. The stop-guard failure requires diagnosis before changing either production behavior or the assertion.

## 3. Ownership model

The distinction between authoritative state, policy, physical persistence, and transient execution state is mandatory.

| Owner | Authoritative responsibility | Inputs and outputs | Must not own |
| --- | --- | --- | --- |
| **Lifecycle aggregate** | Per-swarm tasks, member authorization/lifecycle records, gate relationships, task generations, operation reservations | Authenticated commands, verified receipts, immutable snapshots | SQL, transport handles, private keys, timers |
| **Task and Accord command handlers** | Workflow sequencing around that aggregate | Reservations, commitment requests, transition results | A second copy of authoritative task/gate state |
| **Review policy** | Deterministic eligibility, dissent, quorum, settlement rules | Immutable facts → explicit decision and reasons | I/O, signatures, mutations, scheduling |
| **Placement policy and scheduler** | Candidate ranking and acquisition orchestration | Catalog/capacity snapshots → placement plan and reservation set | Independent quota counters or authority to bypass lifecycle checks |
| **Execution runtime** | Host/process/remote handles, dispatch attempts, wake queues, observed execution outcomes | Execution intents → observations and outcomes | Task acceptance, task maps, master credentials |
| **Commitment adapter** | Nexum operations, signer access, artifact integrity, verified protocol receipts | Immutable operation request → verified receipt | Placement policy, arbitrary task mutation |
| **State repository** | Physical state records, dirty writes, operation checkpoints, storage leases and recovery reads | Detached snapshots/change sets → durable result | Policy decisions or transport execution |
| **Storage infrastructure** | Shared physical pools/backend selection and leases; a separate commitment-store registry owns Nexum handles/cache budgets | Narrow provider/lease contracts shared by commitments and projections | A callback to the complete Manager or duplicate pools for the same database |
| **RootResources** | One root's member references, pending reservations, execution ceilings, signed allocations and budget accounting | Reserve/commit/release requests and receipts | Workspace-wide path table, network calls |
| **Lineage workflow** | Child creation, completion/prune, delegation, rollup attachment | Resource reservations, grants, child receipts | Duplicate root accounting or direct parent/child map edits |
| **Workspace coordinator** | Daemon/workspace-wide path reservations, review pins, workspace membership and worktree orchestration | Atomic acquire/release, workspace snapshots, worktree results | Root budget authority or task acceptance |
| **PeerSessions** | Authenticated peers, circuits, streams, queues, transfer/reconnect lifecycle | Authenticated messages and delivery outcomes | Task/lease authorization |
| **RemoteOperations** | Durable dispatch/return admission and reconciliation | Stable operation IDs, receipts and uncertainty | Direct swarm-state mutation or independent retry semantics |
| **Collaboration and views** | Discussion/blackboard workflows and detached UI/API projections | Authorized messages, persisted events, snapshots | Authority over task acceptance or resource conservation |

`TaskLifecycle` and `AccordLifecycle` share the per-swarm aggregate where task readiness depends on gate state. They are separate handlers, not independent mutable registries. Review/model/placement policies are stateless evaluators. Private state is changed only by the aggregate's command boundary.

The following resource scopes remain distinct:

- **Host:** local active execution ceiling.
- **Root tree:** unique member references, active swarm/execution limits, funded scopes and child allowances.
- **Model family/bucket:** quota and AIMD admission.
- **Workspace across roots:** path leases and review pins.

A scheduler obtains reservations from these owners; it does not collapse their accounting into one counter. Conflict inspection is advisory; only atomic acquire grants a path reservation.

## 4. Proposed package and dependency structure

Names below are the implementation target. Create each package when its first real boundary is ready; do not create empty scaffolding for every package at once.

```text
internal/swarm/                  public Manager facade, compatibility DTOs, assembly
  model/                        stable value/record types, identifiers, fences
  lifecycle/                    private aggregates, task/Accord/member commands, ports
  reviewpolicy/                 pure V2/V3 review and settlement decisions
  placement/                    pure model/worker/witness candidate policy
  runtime/                      runtime, delivery outcomes, wake scheduling, supervision
    host/                       lsclient adapter
    executable/                 NDJSON subprocess adapter (functional addition)
  commitment/                   Nexum operations, signer/artifact/proof integration
  state/                        repository and operation-record contracts
    backend/                    shared backend selection, DB pools and lease lifetime
    flatfile/                   legacy JSON/JSONL implementation
    sql/                        SQL state implementation
  resources/                    host/root/family/bucket reservation owners
  workspace/                    path/bus orchestration; uses existing worktree adapter
  lineage/                      child workflow and delegation orchestration
  collaboration/                discussion, blackboard, subscriptions, steering application
  views/                        immutable query/projection builders

internal/comlinkbridge/          existing facade; PeerSessions and RemoteOperations
internal/execauth/               existing credential issuance/verification
internal/lsclient/               existing host RPC client
internal/worktree/               existing Git implementation
```

Initially `PeerSessions` and `RemoteOperations` can be concrete components inside `comlinkbridge`. Package subdivision follows real ownership; a large facade must not retain all the old fields after methods move.

Dependency rules:

1. Lower swarm packages never import `internal/swarm`. HTTP/MCP/DAG continue to import the facade.
2. `model` contains values and encoding behavior only. It imports no manager, execution, database, host client, or federation implementation.
3. `lifecycle` depends on model, pure policy, repository contracts, and consumer-owned ports. It never imports concrete storage or commitment adapters.
4. `commitment` implements lifecycle ports and may depend on their request/receipt types. Lifecycle does not import commitment back.
5. `state/sql` and `state/flatfile` implement state contracts. Storage handles are visible inside infrastructure adapters, not application handlers.
6. Host/executable adapters implement narrow execution capabilities. Fork/continue/model-switch support is explicit; unsupported transports are not required to implement fake methods.
7. Swarm code does not import `comlinkbridge`. Comlink implements outbound ports and invokes narrow inbound application ports. Wiring happens at the facade/daemon composition boundary.
8. Every cross-component callback has a documented invocation context and runs without the caller's state lock. Prefer returned typed actions over callback chains.

Enforce these rules with a small architecture check over production import edges. Also check that extracted components do not retain `*swarm.Manager` or `*liveSwarm` references. An approved migration bridge may remain in the facade temporarily, with its removal task named in the work ledger.

`state/backend` owns physical pools, Nexum handles, lease lifetime and physical cache operations shared by projection and commitment adapters. Through P10, the facade selects aggregate residency and schedules cache budgets/rebalancing through that owner. P19 introduces the final commitment-store registry boundary and removes this scheduling bridge. The provider boundary accepts IDs/options and returns interface/value leases; it never accepts `*liveSwarm` or returns a concrete projection store. Existing concrete-return methods require explicit wrappers because Go does not provide covariant interface return types. Keep aggregate residency selection in an explicitly bounded facade bridge until P19; then remove `Manager.acquireSwarmStores` and its state reach-through. Physical pools and projection implementations must not retain that bridge or create competing store owners.

### Type migration and API compatibility

Move value types in dependency groups. Do not move `types.go` wholesale: it currently depends on host/worktree types and includes a broad persisted snapshot closure.

- Start with task/review records, dependencies, context references, enums, clone functions, and their custom encoding methods.
- Keep public source names through aliases, for example `type TaskRecord = model.TaskRecord`, when representation and behavior are identical.
- Move receiver methods with the defined type. Go cannot attach methods to an alias of a type defined in another package.
- Keep transport request/response DTOs in the facade initially. Convert them to smaller internal commands where their semantics differ.
- Extract field-only dependencies such as `worktree.Info` into a leaf value package with a compatibility alias if needed; do not import a whole infrastructure implementation into the model.
- Move the remaining snapshot closure in groups: members, accords, lineage/budgets, board/blackboard, attention, usage/steering records. Preserve tags, omission behavior, defaults, custom decoders and canonical signed representations.
- Aliases preserve assignments and encoding, but reflection can expose the canonical package identity. Audit `%T`, reflection, and type-name assumptions before moving those types.

Do not export locks or mutable maps to make packages compile. Public reads continue returning detached copies. The internal model should not grow a generic `services` or `utils` dependency bundle.

## 5. Command and concurrency contract

### One state owner during migration

Until all writers migrate, the existing `liveSwarm` state and reservation table remain authoritative. Extracted policies and transitions operate on immutable copies. A facade-local bridge performs fenced updates under the existing lock. There is no parallel new task registry and no dual execution of old/new commitment paths.

After every writer uses commands, transfer the state and operation reservations into `lifecycle.Aggregate`. The facade then holds a lifecycle service reference; snapshots become read values produced by that owner. This is a specific late milestone, not an incidental consequence of moving files.

Writer inventory must include ordinary and batch calls, auto-dispatch, auto-settlement, rework, watchdog/healer, lineage completion, gate resolution, model switching, steering, remote reports, startup recovery, and cleanup. Search for direct task/member/gate mutations and review them individually before the transfer.

### Operation values

Use concrete typed values rather than a generic command bus. Initial contracts should include:

```text
Principal: authenticated actor/member identity and permitted scope
TaskVersion: generation + protocol head + status (+ relevant report/evidence hash)
OperationReservation: operation ID + task ID + token + expected version
ReviewCommit: reservation + actor/grant/scope + report identity + review facts
ReviewReceipt: committed protocol head + verified review facts + evidence references
Transition: state delta + board entries + required execution intents + derived updates
DeliveryResult: accepted | definitively rejected | outcome unknown
```

Private keys and master bearer/HMAC secrets never enter these values. Commitment code receives a scoped signer capability. The executable adapter receives only the envelope for its member.

Transport authentication stays in MCP/HTTP/federation adapters. The facade resolves the caller into a principal, and lifecycle commands independently validate current membership, authority, task generation and role. An authenticated transport principal is not authorization to perform every domain operation.

### Execution of one task command

1. Resolve authenticated identity and load the current task/member view.
2. Validate the command, acquire the per-task operation reservation, and record expected version/evidence.
3. Acquire required resource/path reservations through their owners; release uncommitted reservations on a known failure.
4. Prepare immutable commitment inputs and release the aggregate lock before expensive I/O. Under the P20 recovery contract, durably record the operation ID, expected version, input/evidence hashes and initial checkpoint before the first potentially committing Nexum call; the reservation continues to fence competing commands.
5. Apply/verify the Nexum operation through the commitment adapter.
6. Reacquire the aggregate lock and revalidate the captured version and reservation before applying the receipt.
7. Persist the required state and action intents under the documented durability contract.
8. Release locks; deliver execution effects and update rebuildable projections.

A receipt produced before a later persistence failure is a committed external fact. The recovery layer must inspect it; returning a generic failure must not imply that retrying the signed operation is harmless.

The prepare/commit/revalidate shape is extracted first. The pre-attempt journal and strengthened durability guarantees are introduced deliberately in P20, rather than being claimed for the intermediate behavior-preserving implementation.

### Invariants

- Only the current leased worker reports; only assigned independent witnesses review; settlement honors the authorized coordinator/policy contract.
- Claim/report/review/resolve remain one lifecycle around the same generation. Late messages cannot mutate a successor generation.
- V2 `block`, `block_fast`, and `record` semantics remain distinct from V3 severity/quorum semantics. Policy consumes cryptographically verified facts; it does not verify signatures itself.
- Malformed/empty review output cannot cause acceptance. DAG coordinator parsing and swarm witness policy remain distinct callers even where they share a validated verdict representation.
- No language-server call, remote call, process launch, Git operation, or notification callback occurs under a swarm/task state lock. Storage paths may retain their existing narrow serialization during extraction; any concurrency optimization is a separately tested change.
- No parent aggregate lock is held while calling a child. Cross-swarm operations use reservations, immutable observations and revalidation.
- Root resource locks remain leaf locks. They never acquire Manager/aggregate locks or call back into owners.
- Reservation release is idempotent and bound to an operation/generation. A duplicate completion cannot release a newer execution's allocation.
- Killing one membership must not cancel an inherited/shared conversation still owned by another membership.
- Resume cannot overlap teardown of the previous execution. Late completion/cancellation callbacks are fenced by execution generation.

Keep the current mutex-based execution model during extraction. Changing it to actors or introducing new lock granularity would be an independent concurrency redesign.

## 6. Persistence, recovery and external effects

### Durability classes

| Class | Examples | Required behavior |
| --- | --- | --- |
| Authoritative coordination | Lease/generation, accepted review, settlement, signed allocation, nonce admission | Must be durably recoverable before success is acknowledged |
| Required external work | Worker start, remote dispatch, externally applied Accord action | Durable identity and intent; record confirmation or uncertainty |
| Rebuildable projection | Conversation lookup, task readiness cache, UI summaries | Rebuild from authoritative state; temporary lag must be observable where relevant |
| Coalescible metadata | Read cursors, routine attention/activity updates | May retain bounded asynchronous flushing; document the loss window |
| Transient scheduling | Debounce timers, in-memory wake aggregation | Reconstruct from pending obligations; do not mistake a timer for durable work |

The repository API must distinguish these classes. A broad `Save` method with ignored errors is insufficient.

### Transaction boundaries

Default per-tree SQLite shares a physical database, but the existing state-store interface does not promise cross-swarm transactions. Preserve `.db_owner`, per-swarm encryption/AAD namespaces, WAL/read pools, ref-counted leases and indexed dirty writes.

Use a backend capability for a transaction only when the affected rows actually share that transaction. Per-swarm SQLite, local files, PostgreSQL-backed commitments with file-backed projection state, federation storage, vaults, artifacts, Git and external execution require explicit partial-operation handling.

Do not assume PostgreSQL configuration makes every state component transactional. Tests must cover the current backend behavior, including the flat-file projection fallback.

### Operation journal

Reuse the existing external-effect concepts: stable operation ID, fence owner/generation, `intended`, `dispatching`, `confirmed`, `unknown`, and `quarantined`. Introduce a shared operation/reconciliation contract where needed; do not create a second independent outbox engine. Task commitment stages can use domain-specific checkpoints linked to that operation ID rather than pretending a signature operation is a webhook.

New durable records bind format version, operation ID, monotonic revision, actor/scope, root/swarm/task/child IDs, expected generation, payload/grant/evidence hashes, allocation IDs, staging references, completed stages and the last verified receipt. Persist enough to resume or reconcile. Do not serialize runtime channels, timers, locks or pointers; reconstruct delivery queues from durable intents and payload references. Preserve existing durable queued outbound frames until their replacement has equivalent recovery semantics. Credentials that can be safely reissued remain outside these records.

Required failure cases:

| Boundary | Recovery behavior |
| --- | --- |
| Reservation acquired, execution not attempted | Release an abandoned reservation after establishing no execution was dispatched |
| Nexum committed, projection checkpoint failed | Recover the receipt and finish the projection once; fence conflicting task commands until reconciled |
| Worker/remote accepted, acknowledgement lost | Mark outcome unknown; inspect execution/receipt before retry or release |
| Child prepared, parent link not published | Resume publication only if parent generation/grant remains valid; otherwise quarantine/clean up only after proving execution cannot continue |
| Remote nonce accepted, child creation interrupted | Locate the same durable inbound operation and continue it, without executing a second child |
| Git objects/artifacts staged, task commit rejected | Retain separately identifiable staging data for safe collection; do not claim a DB rollback reverses Git or remote work |
| Invalid/unreadable existing vault key | Fail startup explicitly; create a key only on a confirmed absent-file path with exclusive, crash-safe creation |

In federation storage, commit nonce admission and the inbound operation row atomically in that database. Duplicate delivery with matching identity/payload retrieves the same operation/result; a conflicting payload remains rejected. Keep wire nonce and anti-replay behavior compatible until any recovery extension is explicitly negotiated.

Retain replay protection for the nonce's full validity/replay horizon, and retain operation identity while an outcome remains unresolved. At capacity, reject new admission rather than evicting a still-valid nonce. Test retention limits, storage failure and replay after restart together.

Across hosts, a root allocates bounded signed allowances; each remote host enforces its allowance. A timeout does not reclaim an allowance while remote execution may continue. Release requires authenticated terminal evidence, fenced cancellation, or an applicable expiry that actually prevents further execution.

### Startup and shutdown

Startup validates keys and schema/writer versions; hydrates authoritative state; restores allocation/fence state; rebuilds membership/path/capacity indexes; reconciles pending operations; then enables new admission. Reconciliation continues even when admission is paused. Unsupported or ambiguous pending state blocks only the affected scope where safe, and produces an explicit status.

The facade/daemon composition root owns background lifetimes. Shutdown closes admission, stops creating new scheduled work, drains or cancels in-flight operations with a deadline, records unresolved outcomes, stops/reaps owned executable processes, flushes required state, and finally closes store leases. Repeated/concurrent shutdown is safe. Closing a component cannot silently discard pending durable work.

Preserve the old constructor/setter surface during migration. Introduce internal build/configure/start phases so the executable transport is enabled only after its issuer, actual loopback endpoint and command registry are ready. Host startup behavior remains compatible; unsupported/unready executable transport must return an explicit capability error in the functional completion release.

## 7. Implementation work ledger

Each row is a reviewable work package. Where it names several records/backends/verbs, split into the indicated focused PRs. Every PR must identify its invariant owner, old code removed, contract changes, persistence changes, tests, and rollback eligibility.

| ID | Work and deliverable | Dependencies | Exit gate |
| --- | --- | --- | --- |
| **P00** | Baseline correctness/test work in separate PRs: malformed coordinator verdicts; invalid-key replacement; packaging error propagation; Node async fixture; macOS path expectations; diagnose stop-guard failure and cancel/resume overlap | None | Reproductions have explicit expected outcomes; baseline suite failures resolved; unsupported host capabilities recorded rather than hidden |
| **P01** | Compatibility fixtures, owner/writer inventory, dependency checker, measured performance baseline, first-run tutorial specification | P00 findings | Representative public and persisted contracts captured; future writer/version policy documented |
| **P02** | Extract task/review value closure and aliases; move custom encoders with types; leaf worktree value prerequisite if needed | P01 | All callers compile; encoding/canonical bytes and alias/reflection assumptions checked; no ownership change |
| **P03** | Extract pure review policy; current engine calls it; remove duplicated policy helpers | P02 | V2/V3 decision matrix, dissent, quorum, separation and challenge cases pass on immutable inputs |
| **P04** | Extract review commitment request/receipt and adapter from the existing unlock/I/O/relock seam | P02 | Signature/request-ID/head/height behavior preserved; no inline duplicate commitment implementation remains |
| **P05** | Route single and batch review through one transition implementation and typed result, using the existing state-owner bridge | P03, P04 | Same public outputs, board ordering, batch partial-success and settlement/reclaim sequencing; stale receipt rejected |
| **P06** | Move remaining persisted record closure and `SwarmStateStore`/dirty-set/query contracts | P02 | Snapshot/board/blackboard fixtures unchanged; no lower package imports facade |
| **P07** | Extract flat-file state, then SQL state in separate PRs; establish `state/backend` pool/lease ownership and commitment-store handle/cache ownership | P06 | Reopen/restart, partial write, dirty-row, cache, read-pool, `.db_owner` and store lifetime tests pass; physical hydration/lease/close implementation is backend-owned; aggregate residency bridge is isolated until P19; no duplicate pools |
| **P08** | Migrate claim plus ordinary/batch/next-ready/auto-dispatch entry points through lifecycle commands | P05, P07 | Lease/generation, witness choice, provisional path/resource rollback, dependency pinning and fairness preserved |
| **P09** | Migrate work report, including staged slots, remote generation checks, child rollups and streaming metadata | P08 | Late reports rejected; artifact identity and child lineage verified; no external work under parent lock |
| **P10** | Migrate settlement/rework/dependency unlock and automatic/batch variants | P09 | Accepted/rejected/incomplete and successor generation semantics preserved; no duplicate release/unlock |
| **P11** | Extract host adapter and wrap existing Comlink execution ports; retain supported call order and provenance | P02, P01 contracts | Startup, parked kickoff, fork/continue, shared-conversation cancellation and remote registration/dispatch contracts pass |
| **P12** | Separate wake scheduling, prompt preparation, delivery, watchdog observation and runtime lifetime | P11, P05 | Fake-clock ordering/retry tests; no post-close delivery; observers issue commands rather than mutate tasks |
| **P13** | Extract RootResources and host/family/bucket admission owners; extract placement policy and reservation orchestration in separate PRs | P02, P08 | Distinct capacity scopes, signed budget conservation, idempotent release and failure-at-each-acquisition tests |
| **P14** | Extract workspace coordinator over the existing path index, bus and worktree implementation | P13 | Cross-root conflict, review-pin/writer preference, restart restoration, disjoint merges and dirty protections unchanged |
| **P15** | Extract child lifecycle/delegation workflows and pure rollup codecs; retain same persistence behavior initially | P09, P10, P13, P14 | Parent-generation/grant bindings, unique-child accounting, prune/finish barriers and offline proof checks pass |
| **P16** | Extract PeerSessions/delivery, then RemoteOperations orchestration in separate PRs; move per-key persistence ordering with its owner | Peer extraction: P11; lineage-aware orchestration: P15 | No wire protocol change; handshake/pinning/spoof rejection, reconnect, dual-lane and concurrent persistence tests pass |
| **P17** | Extract Accord handlers and v3 authority/streaming/causal proof integration into lifecycle/commitment ownership | P06, P10 | Public/sealed/two-phase/threshold behavior, gate readiness and offline verification preserved; private authority state stays encapsulated |
| **P18** | Extract collaboration, steering application, board/blackboard views and query projections; migrate all remaining writers | P10, P12–P17 | Cursor/sequence/pagination/subscription behavior preserved; writer audit has no unexplained direct mutation |
| **P19** | Transfer authoritative state/reservations into lifecycle aggregate; remove `liveSwarm.mgr` reach-through and temporary facade bridges | P18 | Exactly one mutable owner; facade delegates; architecture checks reject reverse imports/shared mutable access |
| **P20** | Ship a reader/guard-only compatibility release, then new operation writers/pre-attempt journal and commitment→projection recovery in separate PRs | P07, P19 | Minimum rollback release enforced by preflight; operation identity durable before commitment attempt; crash at each boundary recovers or reports unknown/quarantined; no success on failed required persistence |
| **P21** | Enable durable child workflows and federation admission/reconciliation, including remote stable IDs, uncertainty and safe retries | P15, P16, P20 | Lost/duplicate/reordered delivery and restart do not duplicate children/actions or release uncertain remote allocations; full nonce replay horizon protected even at capacity |
| **P22** | Bind actual actuation action/target/parameters/task specification to the verified winning Accord binding in a separate security PR | P17, P20 | A valid signed bundle with a changed action, target, parameters or task specification is rejected; live actuation stays disabled for unsupported binding forms |
| **P23** | Complete executable process launch/init/turn/wake/reap and credential refresh as an explicit functional feature | P12, P19, P20; live actuator enablement also requires P22 | Public spawn produces a real subprocess review; no test manually fetches its envelope or calls its engine to fake integration |
| **P24** | Complete delivery retry/outcome adoption for remaining host/executable transports; finish restart and bounded shutdown behavior | P12, P20–P23 | Accepted vs completed vs unknown distinguished; stable logical IDs; lost acknowledgements and duplicate callbacks handled; federation semantics were already enabled in P21 |
| **P25** | Publish verified tutorial/recovery/reference docs, package smoke gates and final migration cleanup | P01 documentation track, P19–P24 | Supported profile validates; packaged workflow and upgrade/restart tests pass; obsolete paths/flags removed |

P00 minimal corrections should not grow into an unreviewable pre-refactor rewrite. The larger durability changes belong to P20–P24. Ordinary correctness fixes may be released independently; structural extraction and later recovery behavior should not be mixed in one diff.

The first meaningful architecture milestone is **P02–P05**: a real review policy/commitment/transition boundary while the old state owner remains authoritative. The next is **P06–P10**: all primary task operations use that boundary. Complete extraction is **P19**. The final operational guarantee is established by **P20–P25**.

```mermaid
flowchart TD
    A["P00–P02: baseline, contracts, value types"] --> B["P03–P05: review boundary"]
    A --> C["P06–P07: repository and store ownership"]
    A --> E["P11–P14: runtime and resource boundaries"]
    B --> D["P08–P10: primary task commands"]
    C --> D
    D --> F["P15–P18: lineage, federation, Accords, remaining writers"]
    E --> F
    F --> G["P19: transfer authoritative state"]
    G --> H["P20–P24: durability, actuation, executable completion"]
    H --> I["P25: verified documentation and release"]
```

This diagram summarizes workstreams; the ledger's dependencies remain authoritative. Documentation specifications and contract fixtures progress alongside implementation.

### Parallel work and integration discipline

P03 and P04 can proceed after the task value group lands. P06/P07 can proceed alongside the review work once shared type ownership is agreed. P11 can proceed independently through transport ports. Documentation fixtures and CI improvements can run throughout.

Serialize edits to the value closure, facade wiring, task-owner bridge and storage contracts. A workstream must not invent a competing principal, task-version, reservation or operation-ID type. Root resources/workspace extraction can proceed with stable command ports; lineage and federation then consume them.

Use short-lived branches and small draft PRs. Land one implementation per operation; remove the superseded implementation when its callers migrate. Compare pure decisions on copies or run separate implementations against separate fresh stores. Never shadow-execute both commitment or external-action paths against live state.

## 8. Runtime and security details

Execution capabilities should be small and explicit: start/dispatch/observe/stop, with optional host-specific fork/continue/model-switch support. A transport handle carries identifiers and supported capabilities, not broad services or secrets.

Keep these meanings separate:

- **Dispatch accepted:** the destination accepted responsibility for the request.
- **Turn/work completed:** observable output exists; domain review may still be required.
- **Outcome unknown:** the request may have taken effect and requires reconciliation.
- **Task accepted:** the lifecycle's evidence/review contract has been satisfied.

Preserve existing retry/debounce behavior during extraction. The later reliability PR introduces a stable logical operation ID distinct from attempt IDs and changes retries only with receipt/status-based tests. No general exactly-once promise is made for destinations without deduplication or reconciliation.

Executable completion includes command resolution relative to the plugin root, explicit working directory/environment rules, NDJSON initialization, bounded input/output frames, stderr draining, turn correlation, timeouts, process-group termination/reaping where supported, token refresh, and revocation checks. Document the effective sidecar sandbox inherited by a directly launched process. Host-managed sandboxing is not implied by a command manifest. Custom commands require an explicit supported configuration contract; unsupported launch modes return errors.

MCP authentication, reserved caller-field handling, argument coercion and public result/error mapping remain at the edge. Authorization remains at application/lifecycle boundaries as well. Preserve live token/member/public-key/role binding, cross-swarm batch checks, killed-member rejection and mixed-authentication rejection. Runtime transports receive only the scope required for their member.

External Accord actuation must bind the actual action/parameters to the verified winning binding. The extraction should preserve wire contracts; an explicit security test/change must establish payload-to-binding enforcement before documentation claims that arbitrary supplied actions are covered by the verified decision.

## 9. Compatibility, rollout and rollback

### Compatibility ledger

Preserve throughout structural extraction:

- `swarm.Manager` methods, constructor/setter compatibility, request/result fields and supported error semantics.
- MCP tool names/aliases/coercion, HTTP routes, CLI commands and JSON outputs.
- Default policy/model/permission/workspace choices unless an independently reviewed correction changes them.
- Persisted field names/omission/default decoding, board ordering/cursors, proof bytes and signature domains.
- Batch partial-success semantics, cancellation ownership, fork provenance, child-generation binding.
- SQL per-tree/per-swarm layouts, local-file compatibility, encryption namespaces and supported backend detection.
- Existing federation protocol negotiation and authenticated stream identities.

A compatibility test may normalize generated IDs/timestamps for ordinary response fixtures. Do not normalize or regenerate signed/hash-bound bytes when asserting proof compatibility.

### Rollout

Structural phases keep formats unchanged and use code rollback to the previous revision. New readers for additive versioned operation records land before new writers. Feature/capability gating is limited to enabling new durable workflows or executable support; pure extraction does not require a permanent old/new engine switch.

P20 first ships a compatibility-aware reader/guard release, before enabling new writers. It reads minimum-reader/writer metadata on startup and rejects unsupported state; this release becomes the earliest supported rollback target after new records exist. Already-released unguarded binaries cannot acquire that behavior retroactively. Deployment/launcher preflight must prohibit downgrades below this floor, including the current unguarded binary, once the new format is enabled.

Once new workflow records are written, rollback is conditional. Check reader/writer compatibility, active or unknown operations, allocation state and any required compatibility projection before downgrading to an eligible version. Test both supported downgrade and rejection below the compatibility floor. Disabling a flag does not erase the need to reconcile operations already started.

Do not restore an old database backup after external work and treat that as a safe rollback: doing so can forget completed effects. Drain/reconcile and preserve receipts first. Backups must include consistent state and matching keys; the recovery guide must describe the backend-specific procedure.

No destructive migration or protocol version change is included in the structural phases. If later recovery needs a wire capability, negotiate it explicitly and define conservative behavior for old peers. Unknown outcomes remain unknown rather than being fabricated as completed/failed.

## 10. Validation strategy

Mechanical extraction primarily reuses existing tests plus narrow contract tests. New tests target independently meaningful behavior or newly introduced failure boundaries; they should not merely mirror helper implementations.

| Layer | Required evidence |
| --- | --- |
| Pure policy | Tables for V2/V3 quorum, dissent, severity, independence, malformed inputs, placement and reservation eligibility |
| Commitment adapter | V2/V3 signing/receipt/proof compatibility, stale heads, invalid signatures, immutable request handling |
| Lifecycle | One-generation concurrency, claim/report/review/resolve, batch partial success, rework, dependency/gate transitions |
| Persistence | Dirty writes, restart/reopen, lease closure, old-state fixtures, interrupted migration and failure after each durable stage |
| Runtime | Fake host/clock tests; real executable protocol tests; launch/stop/cancel races; stable operation IDs and unknown outcomes |
| Resources/workspace | Concurrent reservation/rollback, unique shared members, separate host/tree limits, budget conservation, cross-root paths and real Git safeguards |
| Federation | Peer authentication plus task authorization, duplicate/reordered messages, nonce persistence failure, restart, lost acknowledgement, stale remote generation |
| Public integration | MCP/HTTP/CLI/hooks exercising the same command handlers, representative errors/defaults and redacted outputs |
| Product | Packaged first-run workflow, independent review/rework, stop/restart/recovery, supported host profile |

Retain these existing test families as anchors: task engine/batch/dissent tests; `v3_protocol_v3_test.go`, causal-SoD and threshold/authority tests; `store_wal_test.go`, `store_sql_test.go`, cache and scaling-hardening tests; lineage/multi-tree/path-trie/workspace tests; `nx2_effect_outbox_test.go`; federation scale/remote coding/daemon ownership tests; executable auth end-to-end tests; worktree Git tests.

Specific acceptance cases include:

- Two callers claim the same generation; only one obtains authority.
- A report/review arrives after rework and cannot affect the successor generation.
- A valid commitment exists when projection persistence fails; restart projects it once.
- A child/remote start succeeds but acknowledgement is lost; no duplicate start or premature resource release occurs.
- A shared conversation retains execution while one membership is removed.
- An executable witness launched through public APIs receives a real report and submits its review through authenticated boundaries.
- A stopped/killed member cannot act with a stale token or delayed completion.
- Closing during a blocked spawn/wake/persistence operation has a bounded outcome and leaves recoverable records.

CI progression:

1. Every PR: relevant tests, all-package compilation, public contract fixtures, import-boundary checks, and race tests for touched concurrency owners.
2. Each lifecycle/storage/runtime milestone: full short race suite with an appropriate timeout, restart/proof verification and failure-injection tests.
3. Platform coverage: Linux and macOS for filesystem/process behavior; explicitly pinned Node for UI runtime tests so they cannot silently skip.
4. Separate full/soak lane for the 250-member/depth-8 workflow and large multi-tree cases; run before migration releases. The existing `-short` job does not exercise that soak gate.
5. Live Antigravity smoke lane using a declared supported build; distinguish unavailable host integration from a passing result. Hermetic tests use no developer credentials or ambient service configuration.
6. Release: cross-build, unpack bundles, validate required binaries/manifests/assets, and run native `--version`/protocol/workflow smoke checks on appropriate platforms.

Record pre-refactor measurements for claim/report/review latency, wake latency, allocation count, board query latency, store-open counts, goroutine shutdown and representative 50/250-member memory usage. Preserve existing SLOs. Investigate a sustained >10% regression on controlled repeated measurements; approve a documented tradeoff explicitly rather than silently changing thresholds. Avoid making noisy wall-clock microbenchmarks hard gates on shared CI runners.

## 11. Documentation and first-run experience

Documentation should expose verified behavior in this order: purpose → compatibility/install → one complete workflow → expected output → recovery → concepts/reference → advanced protocols.

Proposed documentation deliverables:

| Document | Content and completion condition |
| --- | --- |
| `README.md` | Short purpose statement, supported host profile, install check, one first-run link, observable result and recovery link |
| `docs/tutorials/first-swarm.md` | Coordinator, one worker, one independent verifier; bounded work in an isolated fixture worktree; accepted and rework outcomes |
| `docs/tutorials/first-dag.md` | Small read-only DAG showing inputs, an outcome-conditioned successor and status inspection; separate from swarm recovery |
| `docs/operations/recovery.md` | Diagnosis by status, stale/blocked work, restart, cancellation, DAG resume versus swarm reconciliation, unknown effects, key/storage failures |
| `docs/concepts.md` | Task, generation, lease, artifact, review, settlement, discussion versus commitment, delegation and resource reservations |
| `docs/reference/` | Tools, CLI, configuration, defaults, compatibility profiles, model catalog/routing and storage modes |
| `docs/architecture/` | Ownership/dependency diagram, command flow, lock rules, durability classes, recovery stages, extension guide |
| Advanced examples | Existing public/sealed/threshold/BFT/federated pipelines, linked after the basic workflow |

The first-swarm fixture contains a tiny repository with a reproducible failing test and a small requested fix. The worker changes only its isolated worktree and reports an immutable commit/artifact identity for that generation. The verifier checks the diff and runs the test against that exact reported commit or immutable artifact, not a mutable worktree that can change during review. The coordinator accepts or requests another generation. Use bounded concurrency/turns/time, explicit acceptance criteria, and available model selection. Keep default advanced consensus/federation features out of this fixture. The fixture's expected result describes statuses, artifact/diff and test evidence rather than an exact LLM prose transcript.

The tutorial must show the exact supported invocation, what appears in the UI, where the artifact and review are stored, how to inspect status, an intentional rejection/rework, and a restart at a documented checkpoint. Derive commands from the existing CLI/tool schemas and test them against the installed bundle; do not publish illustrative commands as working commands.

Recovery content must distinguish:

- DAG resume from live swarm reconciliation and from retrying an external action.
- Work waiting for review, work blocked on paths/resources, and work with an uncertain execution outcome.
- Authoritative state and keys from caches that may be rebuilt.
- Safe cleanup of proven abandoned staging from work that might still be running remotely.

Document that shared-workspace path leases coordinate claims and produce advisories; they are not an OS write barrier. Explain what proofs establish about identity, evidence and decisions, and what still requires substantive work validation. Advertise executable support only after the real process lifecycle test passes.

The original host validation reported seven executable JSON manifests unsupported by the installed public CLI and two ignored UI fields; this live-host validation was not repeated for the P10 structural checkpoint. Treat host compatibility as a declared, tested profile. Do not simply suppress strict warnings or claim the architecture refactor makes unsupported features available. The supported release profile must pass strict validation and packaged smoke tests before publication.

Documentation can be drafted at P01, but expected outcomes and recovery promises are published only when the corresponding implementation gates pass. Keep this plan linked from the architecture documentation as the migration record.

## 12. Definition of done and review checklist

The refactor is complete when:

- `Manager` is a facade/composition boundary with no authoritative task/resource maps or inline infrastructure operations.
- Every task/member/gate mutation has one owner; secondary writers use commands and the temporary `liveSwarm` bridge is removed.
- Pure review/placement policy runs with values alone; ordinary policy tests need no database, host or subprocess.
- Commitment, repository and runtime failure behavior is explicit and exercised at the relevant boundaries.
- Root, host, family/bucket and workspace reservation scopes remain independently correct under concurrency and restart.
- Host, executable and remote adapters report accepted/completed/unknown outcomes accurately and preserve authorization/fencing.
- Public APIs, proof formats and supported legacy state remain compatible except for explicitly documented corrective changes.
- Imports enforce the architecture; no new component secretly holds the complete manager through an interface or callback bundle.
- Old implementations, unused maps, migration flags and package-global per-manager registries are removed or deliberately owned with tested cleanup.
- First-run and recovery documentation match a validated package; all required platform, contract, race, restart and soak gates pass.

For each PR, reviewers should be able to answer: Which state does this component own? Who may mutate it? What is durable before success? What if the process stops here? What does a retry mean? Which caller-facing behavior changed? Which old implementation disappeared?

File size is supporting evidence, not the completion criterion. A small facade backed by another all-powerful service would not satisfy this plan.

## 13. Checkpoint and next batch

The user extended the implementation batch through P18. See the [P18 checkpoint](swarm-p18-checkpoint.md) for the delivered owners and validation, and the [writer audit](swarm-p18-writer-audit.md) for every remaining aggregate command boundary. The [P10 checkpoint](swarm-p10-checkpoint.md) remains the historical record for the earlier task/persistence extraction.

Stop for review before P19. Its first task is the sole aggregate transfer: move the documented command boundaries, authoritative records and operation reservations together, remove `liveSwarm.mgr` reach-through and the residency/cache scheduling bridge, and keep `Manager` as the public coordinator. Runtime queues, resource counters, workspace indexes, peer sessions, commitment custody and collaboration caches already have owners; P19 must not create competing copies of them. Preserve their current public contracts and the generation/identity fences documented in the audit.

P20–P25 remain separate recovery, actuation, executable-runtime and publication work. Keep their stronger guarantees distinct from the behavior-preserving structural phases. Estimate the remaining work packages independently; several are persistence or runtime features rather than mechanical refactors.
