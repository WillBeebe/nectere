# Nectere Context Elasticity

**Design rule:** The transcript records what happened, subject to existing retention rules. The working set determines what the model sees next. Preserve the former; continuously select the latter at every observable execution boundary with zero extra provider calls for policy decisions.

Context Elasticity is **off by default** (`ModeOff`). All live working-set transformations require explicit opt-in, verified per-session host capabilities, Fari policy guard approval, and an authorized recovery path.

## 1. Execution Architecture

```mermaid
flowchart TD
    A["Owned incoming tool result or board delta"] --> B["Pre-inclusion admission (zero I/O, immutable snapshot)"]
    B --> C["Versioned L0-L4 working-set projection"]
    C --> D["Next authorized model request (direct builder / hook)"]
    D --> E["Normalized usage, tool groups & node outcomes"]
    E --> F["Turnloop companion (v1) / negotiated v2 contract"]
    F --> G["Block inventory, DAG liveness & hierarchical budgets"]
    G --> H["Resident .f32 Cogitamus specialists & JointSolver"]
    H --> I["Fari 2 guards, ArmMask & live authority/revision checks"]
    I --> J["Single-owner ContextActionGate & durable outbox"]
    J --> C
    J --> K["Redacted EffectReceipts & outcome attribution"]
    K --> L["Offline 8-arm factorial replay & power CLI"]
```

### Two Time-Critical Paths, One Policy Owner

1. **Pre-inclusion admission (`internal/contextelastic/admission.go`):** Before first inclusion in a provider request, the producing adapter may deterministically render a shorter typed view of an allowlisted payload (`build_success`, `failed_test`, `unchanged_read`, `board_delta`) using a prevalidated immutable policy snapshot and an already available `ScopeHandle`. It never waits on locks, databases, external stores, or LLMs, never overwrites the original user-visible result, and blocks explicitly (`BlockHardLimit`) rather than truncating mandatory obligations or pins.
2. **Post-turn / lifecycle evaluation (`internal/contextelastic/{memory,liveness,value,joint}.go` + `internal/swarm/context_elastic_gate.go`):** After a committed logical turn, completed tool group, phase transition, or review/dissent event, the controller updates the L0–L4 inventory and incremental DAG consumer index, scores candidate working-set/model transitions with zero external RPCs, and commits at most one fenced transition through the single-owner `ContextActionGate`. Exact revisions (`PlanHead`, `AuthorityEpoch`, `TaskGeneration`, `WorkingSetRevision`, `BudgetRevision`, `PolicyRevision`) are revalidated at commit time; stale decisions are discarded without mutating state.

### Package & Leaf Boundary

- `internal/contextelastic` is a **pure-stdlib leaf** with zero imports of `internal/swarm`, `internal/harness`, `internal/lsclient`, `internal/decisions`, SQLite, `unsafe`, or cgo.
- All opaque handles are scoped (`ScopeHandle`); content digests are never access grants. `ValidatePublicText` and `ValidateOpaqueToken` reject raw filesystem paths, emails, secrets, control bytes, and prompt/transcript markers fail-closed across features, decisions, receipts, and remote advice.
- Learned resident specialists live in `internal/cogitamus` as immutable embedded `.f32` weights trained reproducibly in pure Go (`internal/cogitamus/cmd/train-context-elastic`) behind signed `fari/stream/v1` `uint16` channels.

## 2. Host & Role Capability Matrix

Capabilities are independent, session-specific, revocable (`Revoke` bumps `CapabilityRev`), and **default `false`**. An `unknown` capability never counts as `true` support or zero cost. Baseline capabilities declared in `internal/contextelastic/capabilities.go` (`BaselineCapabilityMatrix()`):

| Host Surface (`HostSurface`) | Role | `observe_turn` | `observe_usage` | `admit_owned` | `project_messages` | `restore_ref` | `native_compact` | `fresh_session` | `atomic_rebind` | `verify_effect` | Explicit Baseline Limitation |
|---|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| `direct_builder` | `worker` | yes | yes | opt-in (P4b) | opt-in (P4b) | opt-in (P4b) | no | no | no | opt-in (P4b) | Direct request builder (Vertex MaaS adapter) projects copies per round while keeping session transcript separate; no assumed native compact |
| `antigravity` | `worker` | unknown | yes | no | no | no | yes | no | no | unknown | Supports legacy native compact without verified effect or mid-turn failure stream; no surgical host-history edits |
| `claude` | `worker` | yes | unknown | no | no | no | no | no | no | no | Driver observes turns; interactive/bearer-bypass hooks have coverage gaps and no history surgery |
| `codex` | `worker` | yes | unknown | no | no | no | no | no | no | no | Driver observes turns; resumed/forked threads can inherit old prefixes and lack history surgery |
| `cursor` | `worker` | yes | unknown | no | no | no | no | no | no | no | Driver observes turns; no host-owned history surgery |
| `opencode` | `worker` | yes | unknown | no | no | no | no | no | no | no | Driver observes turns; spawned bearer-bypass mode relies on driver stream without history surgery |
| `comlink_remote` | `worker` | no | no | no | no | no | no | no | no | no | Metadata-only advisory peer when negotiated; never transmits working sets, handles, or authority across hosts |
| `coordinator` | `coordinator` | yes | no | no | no | no | no | no | no | no | Observe-only at baseline; context mutations disabled until separately qualified |
| `verifier` | `verifier` | yes | no | no | no | no | no | no | no | no | Independent verifier receives original evidence; context mutations permanently disallowed |
| `exec_helper` | `exec_helper` | yes | no | no | no | no | no | no | no | no | Executable helper may produce typed results without fabricated model turns |
| `fake` | `worker` | opt-in | opt-in | opt-in | opt-in | opt-in | opt-in | opt-in | opt-in | opt-in | Deterministic offline test double; starts default-false, tests opt into explicit flags |

## 3. P0–P7 Implementation Map

| Package | Scope | Key Implementation Files | Verification Suites |
|---|---|---|---|
| **P0a · Baseline** | Closed Fari 2 vocabulary, frozen records, capability matrix, privacy validators | `internal/contextelastic/{doc,types,capabilities,privacy,policy.fari,policy_gen,policy_guards}.go` | `policy_parity_test.go`, `privacy_test.go` |
| **P0b · Accounting** | Zero-double-count usage normalizer (inclusive/exclusive cache & thinking, counter resets, call floors), amplification ledger | `internal/contextelastic/accounting.go` | `accounting_test.go` |
| **P0c · Replay** | Offline `EventReader` (dedupe, sequence gaps, restarts), `FakeClock`, `FakeDriver`, `ReplayEngine`, zero-interference verifier | `internal/contextelastic/replay.go` | `replay_test.go`, `fixtures_test.go` |
| **P1a · Admission** | Allowlisted `BuildSuccessRenderer`, `FailedTestRenderer`, `UnchangedReadDeduper`, `BoardDeltaAdmitter`, `EvaluateAdmission`, `BlockHardLimit` | `internal/contextelastic/admission.go` | `admission_test.go` |
| **P1b · Budgets** | Pure `ComputeAdmissionBudgetPreview` and hierarchical `BudgetLedger` with headroom & hard-window checks | `internal/contextelastic/budgets.go` | `budgets_test.go` |
| **P2a · Resident Specialists** | 6 embedded `.f32` specialists behind signed `fari/stream/v1` `uint16` channels, pure-Go trainer, zero-`EvaluateSync` resident backend | `internal/cogitamus/context_models.go`, `internal/cogitamus/context_*.f32`, `internal/cogitamus/cmd/train-context-elastic/main.go`, `internal/decisions/context_elastic.go` | `internal/cogitamus/context_models_test.go`, `internal/decisions/context_elastic_test.go` |
| **P2b · Turn Companion** | Non-mutating v1 `CompanionObserver` keyed to committed turn/request revisions + per-runtime/role coverage denominator (v1 digests untouched) | `internal/turnloop/context/companion.go` | `internal/turnloop/context/companion_test.go` |
| **P3a · Reversible Memory** | Versioned L0–L4 `MemoryInventory`, atomic `ProtocolGroup` demotion, authorized exact-version `Restore`, `SessionHandoff` & `RotationStateMachine` | `internal/contextelastic/{memory,handoff}.go` | `memory_test.go`, `handoff_test.go` |
| **P3b · Value & Regret** | Incremental DAG `LivenessIndex`, bounded `ContextBlockFeatures`, deterministic baselines, multi-horizon `RegretTracker` | `internal/contextelastic/{liveness,value}.go` | `liveness_test.go`, `value_test.go` |
| **P4a · Contract v2 & Outbox** | Explicitly negotiated v2 contract (dimension 9 `context`, 26 actions, phase ordering, Fari policy) + durable SQLite WAL `EffectOutboxStore` & quarantine | `internal/turnloop/context/{v2_contract,outbox,policy.fari,policy_gen}.go` | `internal/turnloop/context/{v2_contract_test,outbox_test,policy_parity_test}.go` |
| **P4b · Direct Builder** | Preview & reversible projection per round in Vertex MaaS direct builder, transcript separation, retry reuse, fork isolation, explicit restore tool | `internal/harness/vertexmaas/context_elastic.go` | `internal/harness/vertexmaas/context_elastic_test.go` |
| **P4c–P6 · Swarm Bridge** | Single-owner `ContextActionGate`, two-phase `SwarmRotationCoordinator`, hierarchical swarm budgets (verifier reserve protected), `AffinityRanker`, metadata-only remote advice | `internal/contextelastic/{joint,affinity,rollout}.go`, `internal/swarm/{context_elastic,context_elastic_gate,context_elastic_rotation}.go` | `internal/contextelastic/{joint,affinity,rollout}_test.go`, `internal/swarm/context_elastic_test.go` |
| **P7 · Evidence & CLI** | Offline 8-arm factorial + ablation harness, 12-archetype synthetic panel, paired bootstrap/multiplicity/power/verdict stats, fuzz/bench suite, replay CLI | `internal/contextelastic/{experiment,experiment_test,fuzz_bench_test}.go`, `cmd/context-elastic-replay/`, `experiments/context-elasticity/README.md` | `experiment_test.go`, `fuzz_bench_test.go`, `cmd/context-elastic-replay/main_test.go` |

### Resident Specialist Inventory (`internal/cogitamus/context_models.go`)

| Specialist | Signed Channel Output | Fallback Behavior |
|---|---|---|
| `context_admission_v1` | `full`, `excerpt`, `dedupe_ref`, `block_split` + size class & confidence | Deterministic allowlisted renderer |
| `context_value_v1` | Multi-horizon reuse (1/4/16 turns), miss risk, restore cost class | `DeterministicValueScorer` (recency/frequency/DAG) |
| `context_taper_v1` | `keep`, `defer`, `prune`, `compact`, `rotate` + urgency & confidence | Conservative `keep` / break-even guard |
| `context_restore_v1` | `abstain`, `advised`, `immediate`, `widen_and_pin` + priority rank | Explicit reference lookup & invalidation rules |
| `context_affinity_v1` | `fresh_dispatch`, `reuse_direct`, `reuse_projected`, `abstain_fairness` | Existing scheduler order (ranking-only default) |
| `context_arbiter_v2` | Joint directive (`hold`..`rescue_escalate`) + tier/effort cap | Deterministic `JointSolver` |

Invalid inputs, non-finite outputs, timeouts (`DefaultContextElasticTimeout = 50ms`), panics, bad Fari frames, or low confidence (`< 0.50`) fall back locally without ever calling `Runner.EvaluateSync` or any external provider.

## 4. Rollout, Rollback & Emergency-Stop Runbook

### Modes, Feature Toggles & Release Order

Modes progress monotonically with explicit operator opt-in:

1. **`off` (default):** Unchanged legacy behavior; all `FeatureToggles` forced `false`.
2. **`shadow`:** Observation and preview receipts only; zero outbound payload, model, lease, or cursor mutations.
3. **`experiment`:** Isolated frozen `ArmMask` (`A..H` or `production_ref`) for preregistered comparative evaluation.
4. **`canary`:** Single supported host surface, `worker` role, and one independent toggle at a time.
5. **`active`:** Promoted cohorts only after clearing every §7.3 gate with conservative multiplicity-adjusted one-sided 95% bounds.

Independent `FeatureToggles` promote in strict dependency order against the simplest passing baseline:
`Admission` → `Projection` → `FreshAssignment` → `NativeCompact` → `JointDecisions` → `Affinity`. Coordinator and verifier mutations remain disabled unless separately qualified.

### Rollout & Recovery Design Comparison (Partial Rollout + Failed Retry)

When a partial canary rollout encounters an ambiguous dispatch or failed retry mid-turn, two recovery architectures behave very differently:

| Dimension | Design A (Implemented): Single-Owner Fenced Gate + Outbox Reconciliation + Always-On Handle Retrieval | Design B (Rejected): Dual-Owner Optimistic Retry with Silent Fallback to Legacy Compaction |
|---|---|---|
| **Partial rollout safety** | `ContextActionGate` + `EffectOutboxStore` enforce one serialized owner per session; mixed v1/v2 peers negotiate fail-closed to `v1_shadow_off` rather than partial enforcement. | Watchdog, taper controller, and context loop can independently issue competing checkpoints or projections on the same worker. |
| **Failed / ambiguous retry** | `Reconcile` probes by action ID and host revision; unprovable actions transition to `EffectUnknown`, quarantine the scope (`ErrScopeQuarantined`), and block blind duplicate retries or double debits. | Blind retry or legacy fallback can trigger a second destructive native compact, double-debit budgets, or overwrite a valid projection mid-tool-group. |
| **Critical invariant preservation** | Zero lost L0 pins, zero duplicate destructive actions, and explicit `CanRetrieveHandle` remains authorized until `ExpiresAt` even while `ModeOff` or emergency-stopped. | Disabling optimization or falling back to legacy compaction can strand referenced handles or silently drop pinned constraints. |
| **Recovery path** | Clear deterministic path: `TriggerEmergencyStop` -> fence pending proposals by `PolicyRevision`/`FenceEpoch` -> `ResolveInFlightReceipt` to last lawful projection or verified `SessionHandoff` (or pause for operator if `unknown`) -> resume legacy ownership only once `LegacyOwnerResumable == true`. | Unbounded drift between legacy watchdog state and projected working set requires manual session teardown. |

**Recommendation:** Retain **Design A**. It preserves every zero-tolerance invariant (L0 pins, single destructive action, always-on authorized retrieval) and provides a bounded, auditable recovery path under partial rollout and ambiguous retries.

### Emergency-Stop Procedure

Trigger an emergency stop immediately on any hard-invariant violation (lost pin, unauthorized scope transfer, malformed tool group, duplicate destructive action, verifier contamination, or unexpected latency regression):

1. **Halt new transformations & fence pending proposals:** Call `ContextActionGate.TriggerEmergencyStop(reason, inFlight, now)` (backed by `RolloutController.TriggerEmergencyStop`). This switches mode to `ModeOff`, disables all optimization `FeatureToggles`, increments `FenceEpoch`, bumps `PolicyRevision` to a fenced revision, and rejects all stale proposals via `CheckProposalAllowed`.
2. **Reconcile in-flight receipts:** Inspect `RollbackReconciliation` and `RolloutController.UnresolvedReceipts()`.
   - Local projections not yet dispatched transition cleanly to `EffectStale` or `EffectUnchanged` and restore `LastLawfulProjectionID`.
   - Dispatched native compacts whose remote confirmation is unprovable are marked `EffectUnknown` (`RequiresOperatorOrHandoff = true`, `LegacyOwnerResumable = false`). **Never pretend an uncertain native checkpoint was undone.**
3. **Preserve explicit retrieval:** Do **not** clear `RolloutController` handles on emergency stop. `CanRetrieveHandle` continues authorizing explicit recovery of outstanding still-authorized `ScopeHandle`s until `ExpiresAt` (while continuing to reject empty, mismatched, revoked, or expired scopes).
4. **Resolve and recover:** Once each unresolved receipt is verified against host state or handed off via `SessionHandoff`, call `RolloutController.ResolveInFlightReceipt(receiptID, terminalState, handoffID, now)`. When `UnresolvedReceipts()` drains to empty, `LegacyOwnerResumable` becomes `true` and legacy ownership can safely resume.
5. **Audit & re-enable:** Record the redacted `EmergencyStopRecord` (`Reason`, `AffectedCohort`, `ModelRevision`, `PriorPolicyRevision`, `FencedPolicyRev`, `FenceEpoch`, `LastConfirmedAction`). Re-enabling requires an explicit `ClearEmergencyStop(newPolicyRev, targetMode, toggles)` after root-cause verification and rollback rehearsal.

### Pre-Canary Verification & Rehearsal Commands

```sh
# Pure-Go leaf, specialists, decisions, direct builder, turnloop, and CLI tests
go test -count=1 ./internal/contextelastic/... ./cmd/context-elastic-replay/...
go test -count=1 ./internal/cogitamus/... ./internal/decisions/... ./internal/harness/vertexmaas/...
go test -count=1 ./internal/turnloop/context/...

# Race tests on core leaf, direct builder, turnloop outbox, and swarm gate/rotation
go test -race -count=1 ./internal/contextelastic/... ./internal/turnloop/context/... ./internal/harness/vertexmaas/...
go test -race -count=1 -run 'TestContextElastic' ./internal/swarm

# Latency distribution (p50/p95/p99) and scaling benchmarks (10..10,000 blocks)
go test -v -count=1 -run TestContextScoringLatencyDistribution ./internal/contextelastic
go test -run '^$' -bench 'Context|Admission|Projection|HighFanIn' -benchmem ./internal/contextelastic
```
