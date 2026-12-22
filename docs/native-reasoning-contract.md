# Native Reasoning Loop & Fabrica Commons Contract (v1)

This document freezes the Package B shared execution contract for the Catena
native reasoning loop (Cogito/Cogitamus) and local Fabrica Commons resource
economy. Downstream packages C–H implement against these frozen Go interfaces,
types, versioned Fari 2 policy decisions, test doubles, and golden fixtures
without editing shared runtime wiring (which belongs to Package I).

## 1. Package Import, Boundary & Version Identity

- **Go import path:** `github.com/WillBeebe/nectere/v2/internal/turnloop/contract`
- **Leaf-package invariant:** Production files in `contract` use **only the Go
  standard library** (enforced by `TestZeroInternalDepsInProductionCode`). No
  internal `nectere/*` package, SQLite driver, `unsafe`, or cgo import is
  permitted. This prevents import cycles across `harness`, `swarm`, `cogitamus`,
  `fabricaadmit`, `leaseworker`, `telemetry`, and `server`.
- **`buildbroker` adapter note:** `internal/buildbroker` enforces
  `TestZeroInternalDeps` (forbidding `github.com/WillBeebe/nectere/v2/*` imports).
  Package G exposes narrow admission/launch-gate hooks on `buildbroker.Config`,
  and Package I adapts `contract.PoolOwner` and `contract.LaunchGate` into
  `buildbroker.Config`.
- **No runtime wiring in Package B:** Package B freezes contracts, Fari
  decisions, test doubles, and golden fixtures only.

### Version Constants & Compatibility Checks

| Symbol | Frozen v1 Value / Signature |
|---|---|
| `ContractVersion` | `"v1"` |
| `SchemaVersion` | `"nectere/turnloop-contract/v1"` |
| `VocabularyVersion` | `"nectere/turnloop-fari/v1"` |
| `PolicySourceSHA256()` | `fc98ca470c9f0e1a0ef1fc43ae2062f0104d1984b5d68faa2b2057df67dd4c6b` |
| `VocabularyDigest()` | `e54df92a325105f80219a68f06bae7e4a779c29d8ff59f93746071e83313020d` |
| `CheckVersionCompatibility(schema, vocab, digest string, requireDigest bool) error` | Rejects mismatched schema (`ErrIncompatibleSchema`) or vocabulary/digest (`ErrIncompatibleVocabulary`). |

## 2. Versioned Fari 2 Policy (`policy.fari`)

The closed vocabulary and pure decision rules live in
`internal/turnloop/contract/policy.fari`, declared in
`internal/turnloop/contract/fari.gen.json`, and compiled by stock `faric` into
`internal/turnloop/contract/policy_gen.go`:

```sh
go run ./internal/faribuild/cmd/farigen -build -check -v -manifest internal/turnloop/contract/fari.gen.json
```

A parsed or granted Fari decision never grants authority on its own; Nectere
and Nexum validate live leases, owner epochs, fences, and scopes before
execution.

| Fari Decision | Go Wrapper | Purpose |
|---|---|---|
| `dimension_valid` | `(Dimension).Valid()` | Closed 8-dimension vocabulary (`workforce`, `graph`, `progress`, `resources`, `models`, `verification`, `cooperation`, `completion`). |
| `disposition_valid` | `(DispositionStatus).Valid()` | Closed 4-value status (`act`, `keep`, `blocked`, `unknown`). |
| `action_valid` | `(ActionKind).Valid()` | Closed 18-action vocabulary covering elasticity, graph surgery, dispatch, routing, verification, and proposals. |
| `reason_valid` | `(ReasonCode).Valid()` | Closed 38 typed reason and blocker codes (e.g. `impossible_profile`, `queue_full`, `waiting_capacity`, `waiting_memory`, `waiting_cleanup`, `deadline_unreachable`, `stale_authority`, `request_conflict`, `owner_unavailable`, `pool_cordoned`, `quarantined`). |
| `action_phase_rank` | `(ActionKind).PhaseRank()` | Deterministic execution phase order (`1` stop/contract/retire -> `2` graph revisions -> `3` verification -> `4` wake/assign existing -> `5` expand/consolidate/yield -> `6` models/helpers -> `7` settlement/proposals). |
| `action_pair_compatible` | `CheckActionPairCompatible(left, right)` | Rejects contradictory same-subject pairs (`expand` vs `contract`, `expand` vs `yield`, `assign_member`/`wake_member` vs `retire_member`, `taper_model` vs `escalate_model`, `split_task` vs `merge_tasks`). |
| `action_authority` | `CheckActionAuthority(...)` | Denies active-lease in-place rewrites (`ErrActiveLeaseRewrite`), restricts `propose_settlement` to coordinator `proposal_only`, auto-applies scoped in-budget coordinator actions, and downgrades out-of-scope or non-coordinator recommendations to `proposal_only`. |
| `exec_transition` | `ValidateExecutionTransition(from, to, ev)` | Enforces `queued -> held -> starting -> running -> draining -> closed`, `queued -> closed`, `quarantined` on unresolved holds, immutable `closed`, and mandatory `gate_sealed && scope_empty` on every post-reservation close. |
| `caller_authority` | `CheckCallerAuthority(caller, op)` | Enforces the 6-caller authority matrix (`runner`, `pool_owner`, `supervisor`, `observer`, `optimizer`, `memoria`). |
| `priority_band_weight` | `(PriorityBand).Weight()` | Frozen weights: `low=1`, `normal=2`, `high=4`, `critical=8`, `urgent=16`. |
| `enforcement_allowed` | `CheckEnforcementAllowed(mode, hostOS, allowPGIDFallback)` | Allows `cgroup_v2_systemd_bwrap` on Linux and `test_double` everywhere; fails closed on non-Linux unless operator explicitly enables `process_group_bounded`. |

## 3. Core Reasoning Loop Types & Invariants

### 3.1 Turn Normalization & Cogito (`events.go`)

- **`TurnEvent`**: Deduplicated by `TurnDedupeKey{Source, EventID}`; sequenced
  per `TurnStreamKey{Runtime, SessionIncarnation, SwarmID, MemberName}` via
  `TurnSequenceTracker.Observe(ev)` (reports `Duplicate`, `OutOfOrder`, and
  `GapDetected` with `MissingCount`). Corrections emit a new `EventID` citing
  `CorrectionOfEventID`. Non-turn triggers (`capacity_release`, `demand_change`,
  `deadline_aging`, `pressure_change`, `cancellation`) reconsider parked swarms
  without minting model turns. Missing driver hooks are explicitly flagged via
  `MissingHook` and `CoverageGapReason`.
- **`ProgressDelta`**: `HasVerifiedProgress()` returns `true` **only** when
  `AcceptedOutputs > 0 || VerifiedCheckpoints > 0 || UnlockedDependencies > 0 || ResolvedUncertainties > 0`.
  Messages, heartbeats, and retries alone never count as verified progress.
- **`CogitoObservation`**: Zero-extra-LLM-call local delta (`ChangedSinceCheckpoint`,
  `Progress`, `Blocker`, `BlockerReason`, `SmallerProfileFeasible`,
  `SuggestedProfileID`, `SplitCandidates`, `SafeHandoffPoint`, `SafeYieldPoint`,
  `MissingFactRef`, `EvidenceRefs`). `SplitCandidateHint.IsParallelSafe()`
  invalidates shared mutable outputs unless isolated outputs and an authorized
  merge step exist.

### 3.2 Snapshot, Eight Dispositions & Compatible Batches (`snapshot.go`, `decision.go`)

- **`DecisionSnapshot`**: Pins `PlanHead`, `TaskGenerations`, `WorkforceRev`,
  `DemandRev`, `PolicyVersion`, `ModelVersion`, `PoolRev`, `CapabilityRev`,
  `QuotaRev`, optional `MemoryPin`, `WorkforceCounts` (`Desired`, `Admitted`,
  `Starting`, `Active`, `Parked`, `Draining`, `AdditionalOpenings`,
  `MaxMemberSlots`), `FrontierSummary`, `PoolCapacitySnapshot`, `QuotaSnapshot`,
  and `DriverCoverage`. Requires `TrustedSource == true`. Exposes
  `CanonicalDigest()` (for coalescing and A/B replay) and `Clone()` (deep copy).
- **`MemoriaPin`**: `ShouldAbstain(nowUTC)` fails closed (`true`) when `nil`,
  untrusted, malformed SHA-256, stale (`age > MaxAge`), future-dated, or tied.
- **`EightDispositions`**: Struct with all eight named `DimensionDisposition`
  fields (`Workforce`, `Graph`, `Progress`, `Resources`, `Models`,
  `Verification`, `Cooperation`, `Completion`). Missing evidence maps to
  `DispositionUnknown`, never permission to act (`DispositionAct` with
  `ReasonMissingEvidence` fails validation). Unchanged inputs may cite
  `ReusedFromSnapshotID` without skipping a dimension.
- **`DecisionBatch`**: Version-checked container with `EightDispositions`,
  `TargetActive`, expected revisions, ordered `Actions`, and mandatory
  `NoChangeReason`/`NoChangeExplanation` when `len(Actions) == 0`. On
  `Dispositions.HasUnknown()` or `Fallback == true`, speculative branches,
  graph splits/merges, and settlement proposals are rejected.
- **Graph & Speculation Guards**:
  - `SplitSpec.Validate()` enforces `>= 2` children, input pins, disjoint write
    paths (or isolated outputs + authorized merge step), distinct output slots,
    join owner, preserved review policy, no join cycle, and zero active-lease
    in-place rewrites.
  - `MergeSpec.Validate()` enforces retained checks, provenance links, and
    forbids converting independent reviewers into implementers.
  - `SpeculationSpec.Validate()` requires explicit budget, distinct hypothesis,
    evidence target, stop rule, `SafeCancellation`, and
    `DuplicateExternalEffects == false`.
- **Rebasing & Execution Order**:
  - `ActionSubject.ConflictKeys()` enumerates every non-empty target field
    (`member:`, `task:`, `review:`, `group:`, `swarm:`) so multi-field subjects
    never bypass pairwise checks.
  - `ValidateActionCompatibility(actions)` checks unique IDs, acyclic
    `DependsOnActions`, and Fari pairwise subject compatibility across all
    shared keys.
  - `SortActionsForExecution(actions)` sorts deterministically by Fari phase
    rank (`1..7`), breaking ties by `ActionID`.
  - `CheckActionPreconditions(action, live)` detects `ErrStalePlanHead`,
    `ErrStaleDemandRevision`, `ErrStaleWorkforceRevision`,
    `ErrStalePoolRevision`, `ErrStaleTaskGeneration`, and `ErrActiveLeaseRewrite`.
- **`ActionResult` & `Outcome`**: Issued spawns count immediately in
  `PendingLaunchCount` (never as free slots or confirmed starts). `Outcome`
  separates observed verified progress/usage from `ForecastRef` and
  `UnchosenAlternatives`, and validates `ObservedUsage` via
  `ObservedResourceUsage.Validate()`.

### 3.3 Operator Cards & Metrics (`decision.go`)

- **`DecisionCard.ValidatePublicSafe()`**: Enforces privacy/PII hygiene (rejects
  host paths, `swm-` IDs, email patterns, `prompt:`, `transcript:`, and control
  bytes).
- **`MissedParallelismSample.ComputeMissedTaskSeconds()`**: Computes exact
  `min(JointlyFeasibleExtra, max(0, ReadyTotal - RunningCount - PendingLaunchCount)) * intervalSeconds`,
  returning `0` when `UnknownInterval == true` so unknown intervals are reported
  separately.

## 4. Local Fabrica Commons Resource Economy (`resources.go`, `demand.go`)

### 4.1 Envelope, Profiles & Admission Union

- **`DerivePoolEnvelope(poolID, incarnation, operatorCaps, parentLimits)`**:
  Computes exact per-dimension `min(operatorCaps, parentLimits)` in CPU
  millicores (`CPUMilli`), memory MiB (`MemoryMiB`), and discrete accelerators.
  Rejects zero or negative caps (`ErrUnboundedEnvelope` / `ErrInvalidEnvelope`).
  Pressure signals (`ResourcePressure.PauseStarts`) may pause starts, never
  enlarge the envelope.
- **`ResourceProfile`**: Operator-reviewed fixed vector (`CPUMilli > 0`,
  `MemoryMiB > 0`, `MaxRuntime > 0`, `ZeroPriced: true` in v1). `HeavyComputeHint`
  is advisory only; model `cost_tier` is intentionally excluded.
- **`ComputeHeldUnion(fabricaActive, unsettledHolds)` & `CheckAdmissionFit(...)`**:
  Counts the deduplicated union of live Fabrica reservations and unsettled
  execution holds keyed by `ReservationID`, verifying exact equality across CPU,
  memory, and normalized accelerators. Expired-yet-running jobs stay in the
  union. Unknown ownership, unrecognized scopes, or conflicting accounting
  immediately return `ErrPoolCordoned`. `ResourceVector.Validate` and `FitsIn`
  mirror `fabrica` wildcard accelerator semantics (`Model == ""` matches any
  remaining pool meeting `MinVRAMMiB` and `Count` via tightest-VRAM-first
  backtracking).

### 4.2 Identity, Idempotency, Grants, Lifecycle & Receipts

- **`CallerAuthority`**: Separates `OperatorPrincipal`, `PoolID`/`PoolIncarnation`,
  `RunnerID`, `RootSwarmID`, `SwarmID`, and `AuthKind` (`AuthTaskLease` or
  `AuthBoundedLocalRun` for BuildBroker callers without a task lease). Any other
  caller fails closed (`ErrInvalidExecutionKey`).
- **`ExecutionKey` & `ExecutionRequest`**: `ExecutionKey.CanonicalKey()` binds
  `(Authority, InvocationID, Attempt)`. `ExecutionRequest.NormalizedDigest()`
  commits to immutable terms; retrying the same key with altered terms returns
  `ErrRequestConflict` via `CheckIdempotentOrConflict`.
- **`ComputeGrant`**: Authority is the full tuple `(Key, RequestDigest,
  OwnerEpoch, ReservationID, FenceToken, BootID, ScopeName, ProfileDigest)`
  checked by `MatchesAuthorityTuple` — never a bare reservation ID.
  `CheckStartWindow(nowUTC, bootID, bootElapsed)` rejects zero UTC timestamps
  (`ErrClockJumpDetected`), enforces boot identity (`ErrRebootInvalidated`),
  suspend-inclusive boot-scoped deadlines, and UTC limits.
- **Visibility Boundary (`AuthorizeStart`) & `ScopeEmptyEvidence`**:
  `LaunchGate.TryConsumeStart` and `LaunchGate.CancelOrSeal` serialize
  cancellation against one-time start consumption. Either cancellation wins
  (zero launches) or launch wins (stop and drain). No capacity may be released
  until `ScopeEmptyEvidence.ProvesSafeReuse()` is `true`
  (`LaunchGateSealed && ScopeEmpty && RemainingProcs == 0`).
- **`TerminalReceipt`**: Requires `TaskAcceptanceSeparate == true` (a release
  receipt is never task acceptance) and valid `ScopeEmptyEvidence` whenever
  `HadGrant && FinalState == ExecClosed`.

### 4.3 Elastic Demand & Contention Parameters

- **`DemandSpec` & `CheckDemandRevision(current, incoming)`**: Demand holds
  zero physical capacity. Monotonic `DemandRev` rules:
  - `incoming < current` -> `DemandStaleRejected` (`ErrStaleDemandRevision`)
  - `incoming == current` and same digest -> `DemandIdempotentReplay`
  - `incoming == current` and different digest -> `DemandConflict` (`ErrRequestConflict`)
  - `incoming > current` -> `DemandApplied`
- **`ContentionPolicy` (`DefaultContentionPolicy()`)**:
  - Frozen v1 flags: `AllowFutureWithholding = false`,
    `AllowReviewerCarveOut = false`, `AllowForcedPreemption = false`.
  - Frozen wait-aging interval: `DefaultWaitAgingInterval = 30s`, promoting
    continuously waiting runnable requests by 1 band per 30s up to
    `MaxPromotedBand` (`EffectiveBand`), never demoting requests already at or
    above `MaxPromotedBand` and clamping step arithmetic against `int` overflow.
    Input-blocked requests never age.
  - Frozen priority band weights (Fari): `low=1`, `normal=2`, `high=4`,
    `critical=8`, `urgent=16`.
  - Extra parallel work ranking: `ExpansionScore(cpuFrac, memFrac, band)` =
    `max(cpuFrac, memFrac) / weight` (lowest first).

## 5. Authority Matrix

| CallerKind | Allowed Operations (`CheckCallerAuthority`) |
|---|---|
| `runner` | `submit`, `cancel`, `watch`, `publish_demand`, `read_status` |
| `pool_owner` | `submit`, `cancel`, `watch`, `publish_demand`, `admit`, `commit_grant`, `release_fabrica`, `cordon`, `rotate_incarnation`, `read_status` |
| `supervisor` | `consume_start`, `report_scope_state`, `close_hold`, `read_status` |
| `observer` | `read_status` |
| `optimizer` | `recommend`, `read_status` |
| `memoria` | `advise`, `read_status` |

## 6. Frozen Interfaces & Package C–H Handoff

| Package | Implement / Consume from `internal/turnloop/contract` | Key Fixtures & Doubles |
|---|---|---|
| **C (`c_cogito`)** | Implement `TurnObserver` and `CogitoEvaluator`; emit `TurnEvent` + `CogitoObservation` + `DriverCoverageStatus`; use `TurnSequenceTracker` for deduplication and missing-event gap reporting. | `FakeClock`, `FivePlusSixty`, `ParkedReviewer.ReleaseEvent` |
| **D (`d_collective`)** | Implement `NativeLoopEvaluator` (both deterministic Go/Fari baseline and learned Cogitamus evaluator) returning validated `DecisionBatch` with all `EightDispositions` and sorted compatible `Actions`. | `FivePlusSixty` (all 5 cases), `MemoriaPin` abstention |
| **D (`d_graph`)** | Implement `GraphMutationValidator` (`ValidateSplit`, `ValidateMerge`) enforcing `SplitSpec`, `MergeSpec`, `SpeculationSpec`, `CheckActionPreconditions`, and `CheckActionAuthority`. | `FivePlusSixty` (`5+60_mixed_work_and_reviews`, `5+60_concurrent_turns`) |
| **E (`e_elastic`)** | Implement `WorkforceArbitrator` (`PlanWorkforce`, `RankEligibleRequests`) using `WorkforceCounts`, `DemandSpec`, `CheckDemandRevision`, and `ContentionPolicy`. | `FivePlusSixty`, `SixtyFourToTen`, `ParkedReviewer`, `EightCoreTrace` |
| **F (`f_owner`)** | Implement `PoolOwner` backed by SQLite WAL + pinned `fabrica.State` snapshot; enforce `DerivePoolEnvelope`, `CheckAdmissionFit`, `ValidateExecutionTransition`, `CheckCallerAuthority`, `CheckDemandRevision`, and `TerminalReceipt`. | `FakeClock` (implements `fabrica.Clock`), `FakeLaunchGate`, `SixtyFourToTen`, `ParkedReviewer`, `RaceAndReplay` |
| **G (`g_supervisor`)** | Implement `LaunchSupervisor` and `LaunchGate` (and narrow adapter hooks on `buildbroker.Config` without violating `TestZeroInternalDeps`); enforce `CheckEnforcementAllowed`, `ComputeGrant.CheckStartWindow`, one-time `StartAuthorization`, and `ScopeEmptyEvidence`. | `FakeClock`, `FakeSupervisor`, `FakeLaunchGate`, `RaceAndReplay` |
| **H (`h_evidence`)** | Implement `EvidenceSink`; project `DecisionCard` (checked with `ValidatePublicSafe`), `MissedParallelismSample`, `PhaseLatencySample`, `Outcome`, and `MemoriaPin` fail-closed abstention. | `FivePlusSixty` (`ExpectedCard`), `MissedParallelism` (`350`, `120`, `0`), `EightCoreTrace` |
| **I / J** | Wire C–H adapters into `dag-runner`, `server`, `swarm`, `buildbroker`, and `leaseworker`; independently replay all embedded golden fixtures (`LoadGoldenFixtures()`) plus stress/fault suites. | All 6 files in `testdata/golden/*.json` + `FakeClock` / `FakeSupervisor` / `FakeLaunchGate` |

## 7. Golden Fixtures & Test Doubles

Load embedded canonical fixtures directly in any downstream test via
`contract.LoadGoldenFixtures()` (or build them via
`contract.BuildCanonicalGoldenFixtures()`):

- `testdata/golden/five_plus_sixty.json` — all 5 Revision 5 §1.1 fixtures
  (`5+60_full_expansion`, `5+60_mixed_work_and_reviews` with `DecisionCard`,
  `5+60_serial_restraint`, `5+60_profile_bottleneck_12`, `5+60_concurrent_turns`)
- `testdata/golden/sixty_four_to_ten.json` — `64 -> 10` contraction, progressive
  release (`20` then `34`), immediate Swarm B reuse, and stale `DemandRev=1`
  rejection
- `testdata/golden/parked_reviewer.json` — 16c/32GiB worked example where an
  older 4c/6GiB test waits on `memory_mib` while a parked 2c/4GiB independent
  reviewer wakes on a non-turn `capacity_release` trigger and starts immediately
- `testdata/golden/eight_core_trace.json` — Revision 5 §5 synthetic 8-core trace
  (`30s/90s/140` FIFO, `55s/75s/20` fit-now, `30s/80s/60` rejected backfill)
- `testdata/golden/race_and_replay.json` — two independent runners (`task_lease`
  and `bounded_local_run`), conflicting digest retry, grant tuple, and valid
  closed `TerminalReceipt`
- `testdata/golden/missed_parallelism.json` — Revision 5 §8.1 exact interval
  arithmetic (`350`, `120`, and `0` missed task-seconds)

Exported test doubles in `testdoubles.go`:
- `NewFakeClock(startUTC, bootID)` — `Advance`, `AdvanceSuspend`, `JumpUTC`, `Reboot` (also satisfies `fabrica.Clock`)
- `NewFakeLaunchGate(clock, initialEpoch)` — `RegisterGrant`, `AdvanceOwnerEpoch`, `TryConsumeStart`, `CancelOrSeal`
- `NewFakeSupervisor(clock, faults)` — `PrepareScope`, `Launch`, `SealAndDrain`, `InspectScope`, `EnumerateScopes`, `LaunchCount`, `InjectUnrecognizedScope`, and `SupervisorFaults` (`CrashBeforeLaunch`, `CrashAfterLaunchBeforeAck`, `EscapeCleanupProcs`, `OnBeforeLaunch`)
