# Decision Site Inventory — `internal/swarm/[t-z]*.go` (`inv_swarm_tz` gen 2)

Scope: all **27** top-level non-test Go files matching `internal/swarm/[t-z]*.go` on branch `fari-decisions` (13,471 total lines).

`fari-ready` obeys `#66` and `#82` (`@coordinator` / `@ver-a-1` strict as-written rule): `yes` only when `purity` is `pure` and every input is a passed-in scalar/word fact expressible using named inputs, numeric comparisons (`< <= > >= == !=`), word sets (`in` / `any` / `starts` / fixed-list `contains`), and `match` rows; otherwise `needs arithmetic`, `no: reads state`, `no: side effects`, `no: regex`, or a specific `no: <other reason>`.

## Decision Sites

| file:line | function | inputs (facts) | outputs | shape | purity | lines | existing test file | fari-ready |
| --- | --- | --- | --- | --- | --- | ---: | --- | --- |
| `internal/swarm/task_claim_readiness.go:32` | `memberBypassesLocalPathIndex` | `mem *MemberRecord` (`WorkspaceMode`, `Transport`) | `bool` (bypasses shared-checkout `pathIndex`) | table | pure | 6 | `placement_policy_modea_test.go` (indirect via `ClaimTask`) | yes |
| `internal/swarm/task_claim_readiness.go:41` | `memberUsesLocalAIMDQuota` | `mem *MemberRecord` (`Transport`, `Role`) | `bool` (consumes local AIMD quota windows) | table | pure | 6 | `placement_policy_modea_test.go` (indirect via `ClaimTask`) | yes |
| `internal/swarm/task_claim_readiness.go:100` | `isZeroTokenExecMember` | `mem *MemberRecord` (`Transport`, `QuotaClass`, `Role`, `Agent`) | `bool` (isolated zero-token or exec worker) | table | pure | 9 | `specialist_guards_test.go` (indirect via `ClaimTask`) | yes |
| `internal/swarm/task_claim_readiness.go:116` | `memberMatchesTaskRequirements` | `mem *MemberRecord` (`Agent`, `CapabilityTags`, `TaskPrefix`, `Transport`, `QuotaClass`, `Role`), `t *TaskRecord` (`Name`, `RequiredAgent`, `CapabilityTags`) | `bool` (specialist and exec-isolation eligibility) | other | pure | 33 | `specialist_guards_test.go` | no: iterates dynamic slice |
| `internal/swarm/task_claim_readiness.go:182` | `(*Manager).findNextReadyTaskLocked` | `ls *liveSwarm`, `prefix`, `assigneeWorkspaceMode`, `assigneeRank`, `assigneeMem`, obligations, `pathIndex`, clock | `(*TaskRecord, int)` (next ready or stealable task and count) | other | side effects | 104 | `claim_recovery_test.go`, `engine_test.go` (indirect via `ClaimNextReady`) | no: side effects |
| `internal/swarm/task_claim_witness.go:51` | `guidedReviewEnabled` | `NECTERE_GUIDED_REVIEW` env var | `bool` (opt-in guided verification flag) | keywords | reads state | 8 | `guided_witness_test.go` (indirect) | no: reads state |
| `internal/swarm/task_claim_witness.go:60` | `guidedReviewEnabledForSwarm` | `NECTERE_GUIDED_REVIEW` env var, `ls.aggregate.GuidedReview()` | `bool` | keywords | reads state | 3 | `guided_witness_test.go` (indirect) | no: reads state |
| `internal/swarm/task_claim_witness.go:74` | `witnessModelFamily` | `mem *MemberRecord` (`ModelFamily`, `ModelLabel`, `ModelEnum`, `ModelRequested`), `compiledProfile` | normalized lowercase model family or `"other"` | table | reads state | 14 | `guided_witness_test.go` (indirect) | no: reads state |
| `internal/swarm/task_claim_witness.go:142` | `(*Manager).validateGuidedStrictCrossFamilyLocked` | `ls` (`GuidedReview`, members' `FallbackFrom3P`), `bucketCtrl.IsFamilyExhausted("anthropic")`, `taskName`, `witnessNames []string`, `requiredQuorum int` | `error` (`nil` or `*GuidedVerificationBlockedError`) | table | reads state | 38 | `guided_witness_test.go` (indirect via `selectWitnessesWithPolicyLocked`) | no: reads state |
| `internal/swarm/task_claim_witness.go:183` | `witnessMinimum` | `count int`, `strategy string`, `strict bool` | minimum witness quorum `int` (`2` for strict/`cross_family` when `count <= 0`, else `count`) | table | pure | 6 | `guided_witness_test.go` (indirect via `ClaimTask`) | yes |
| `internal/swarm/task_claim_witness.go:206` | `(*Manager).selectWitnessesWithPolicyLocked` | `ls` (guided, strategy/count, strictCF, `witnessRR`, depth, verifier pool), `rec`, `assignee`, `req`, `bucketCtrl` | `([]string, error)` (selected witnesses or `*GuidedVerificationBlockedError`) | score | side effects | 479 | `guided_witness_test.go` | no: side effects |
| `internal/swarm/task_claim_witness.go:686` | `(*liveSwarm).eligibleLocalVerifiersLocked` | `ls` (`LiveVerifierRefs`, `ForkTaintSet`, `AssigneeAncestorWorkerPubIDs`), `assignee` | `[]string` (sorted cross-tree disjoint local verifiers) | other | reads state | 19 | `guided_witness_test.go` (indirect) | no: reads state |
| `internal/swarm/task_claim_witness.go:711` | `(*Manager).resolvePinnedWitnessesLocked` | `ls` (members, tasks, `RequiredWitnesses`, `RequireStrictCrossFamily`, verifier pool), `bucketCtrl`, `rec`, `assignee`, `singular` | `[]string` (live pins with dead/killed pins substituted from local/pool verifiers) | score | side effects | 236 | `compact_nudge_test.go` | no: side effects |
| `internal/swarm/task_declaration.go:22` | `hasRawDirGlobOwnedPath` | `paths []string` | `bool` (recursive `**` / `/**` glob rejection) | keywords | pure | 9 | `dag_surgery_test.go` (indirect via `CreateTasksBatch`) | no: iterates dynamic slice |
| `internal/swarm/task_declaration.go:99` | `(*Manager).costRouterSuppressedByTaper` | `swarmID string`, `m.dynamicModel.effectivePolicyLocked` (`Mode`, `StartRoutingEnabled`) | `bool` (suppresses sync `cost_router` during start-routing taper) | table | reads state | 15 | `task_declaration_taper_guard_test.go` | no: reads state |
| `internal/swarm/task_declaration.go:117` | `upwardCostTierOverride` | `baseline string`, `predicted string` | `string` (canonical `predicted` iff strictly above `max(baseline, trivial)`, else `""`) | threshold | pure | 10 | `task_declaration_cost_routing_test.go` | yes |
| `internal/swarm/task_declaration.go:138` | `(*Manager).evaluateCreateTaskCostTiers` | `swarmID`, `reqs []CreateTaskRequest`, taper suppression, decision runner | `[]taskCostEvaluation` (baseline tier plus async/sync cost-router overrides) | other | side effects | 63 | `task_declaration_cost_routing_test.go`, `task_declaration_taper_guard_test.go` (indirect via `CreateTasksBatch`) | no: side effects |
| `internal/swarm/task_declaration.go:598` | `(*liveSwarm).taskDepsAndGatesReadyLocked` | `ls` (`Hydrated`, `Paused`), `rec` (`PlanRegistered`, `Status`, `PendingDeps`, `GateDeps`), `Accords` | `bool` (dependencies and Accord gates satisfied) | state | reads state | 11 | `dag_surgery_test.go` (indirect) | no: reads state |
| `internal/swarm/task_dispatch.go:18` | `(*Manager).ensureCodexClaimRouteLocked` | `ls`, `member` (`ModelEnum`, `Transport`), `taskName`, `recoveryModelsSnapshot` | `(switched bool, available bool)` | state | side effects | 11 | `codex_recovery_test.go` (indirect) | no: side effects |
| `internal/swarm/task_dispatch.go:30` | `(*Manager).gateWorkerBucketForDispatchLocked` | `ls`, `chosen *MemberRecord`, `taskName`, `bucketCtrl`, `quotaCtrl`, `CongestionSnapshot` | `(bid, fam string, switched, blocked bool)` | state | side effects | 124 | `cost_cascade_test.go`, `placement_policy_modea_test.go` (indirect via `ClaimTask`) | no: side effects |
| `internal/swarm/task_dispatch.go:155` | `memberCostRank` | `mem` (`CostTier`, `ModelLabel`, `ModelEnum`, `ModelRequested`), `compiledProfile` | `int` rank `1..4` (default `3` when `mem == nil`) | table | reads state | 9 | `cost_scale_test.go` (indirect) | no: reads state |
| `internal/swarm/task_dispatch.go:165` | `(*liveSwarm).isReadOnlyWorkerBlockedFromWritableTaskLocked` | `ls.aggregate.MemberPriorTaskWasReadOnly(mem.Name)`, `mem.TaskPrefix`, `t.Name`, `t.ReadOnly` | `bool` (blocks prior read-only workers from writable tasks unless prefix-matched) | table | reads state | 12 | none | no: reads state |
| `internal/swarm/task_dispatch.go:181` | `(*Manager).findAutoDispatchTaskForWorkerLocked` | `ls` (`TaskOrder`, tasks, members, `Paused`, `AllowPrefixStealAfterSec`), `mem`, obligations, `pathIndex` | `*TaskRecord` (best ready/stealable task minimizing non-negative cost-rank gap) | score | side effects | 145 | `mem_opt_test.go`, `nx456_wave2_test.go`, `obligations_test.go` | no: side effects |
| `internal/swarm/task_dispatch.go:327` | `normalizeAutoPausePolicy` | `p *AutoPausePolicy` (`MaxFailedTasks`, `MaxIssueRatio float64`) | `*AutoPausePolicy` with negative thresholds clamped to `0` | threshold | pure | 13 | `dag_surgery_dryrun_test.go`, `specialist_guards_test.go` (indirect) | no: float64 comparison and pointer copy |
| `internal/swarm/task_dispatch.go:344` | `(*Manager).maybeTriggerAutoPauseLocked` | `ls` (`Paused`, `AutoPausePolicy`, `EffectiveTaskStats`, `Accords` tampered count) | `([]wakeRequest, bool)` (trips pause circuit breaker & posts `#hazards` card) | threshold | side effects | 93 | `specialist_guards_test.go`, `dag_surgery_dryrun_test.go`, `jev_hooks_test.go` (indirect) | no: side effects |
| `internal/swarm/task_dispatch.go:442` | `(*Manager).autoDispatchUnlockedLocked` | `ls` (tasks, idle workers, `AutoPausePolicy`), `treeTracker`, `localActive`, `bucketCtrl`, `quotaCtrl`, `pathIndex` | `[]wakeRequest` (assigns tasks to longest-prefix, cheapest-qualifying, warmest workers) | score | side effects | 298 | `claim_recovery_test.go`, `jev_hooks_test.go`, `liveness_starvation_test.go`, `mem_opt_test.go`, `model_taper_test.go` (+4) | no: side effects |
| `internal/swarm/task_dispatch.go:751` | `(*Manager).acquireStartQuotaForDispatchLocked` | `ls`, `chosen *MemberRecord`, `taskName`, `fallbackMinRank`, `dynamicModel`, `bucketCtrl`, `quotaCtrl` | `(res *QuotaReservation, switched, blocked bool)` | state | side effects | 53 | `model_taper_test.go`, `cost_cascade_test.go` (indirect via `autoDispatchUnlockedLocked`) | no: side effects |
| `internal/swarm/task_dispatch.go:925` | `(*Manager).hasIndependentReworkWitnessRLocked` | `ls` (members, `DefaultWitnessStrategy`, `RequireStrictCrossFamily`, verifier pool, depth), `rec`, `assignee`, `bucketCtrl` | `bool` | other | reads state | 93 | none | no: reads state |
| `internal/swarm/task_dispatch.go:1021` | `(*Manager).peekIdleReworkWorkerRLocked` | `ls` (members, active leases, obligations, path conflicts), `rec`, `excludeMember` | `*MemberRecord` (best rework worker: waiting > running, lowest cost rank, warm > cold) | score | reads state | 78 | none | no: reads state |
| `internal/swarm/task_dispatch.go:1246` | `(*liveSwarm).hasReworkableRejectedTaskLocked` | `ls.aggregate` (`TaskOrder`, task `Status`, `ResolutionDisposition`) | `bool` | table | reads state | 11 | `claim_recovery_test.go`, `engine_test.go` (indirect) | no: reads state |
| `internal/swarm/task_dispatch.go:1317` | `isSurgeryResolveOutcome` | `outcome string` | `bool` (`skip`, `supersede`, `cancel`) | keywords | pure | 8 | `dag_surgery_test.go` (indirect via `ResolveTask`) | yes |
| `internal/swarm/task_report.go:122` | `(*Manager).AuthorizeRemoteWorkReportCodeSync` | `swarmID`, `memberName`, `taskName`, `wireGen`, `ls.aggregate` (member transport, task active/assignee/readonly/gen) | `(canonicalTask string, liveGen uint64, err error)` | state | reads state | 46 | none | no: reads state |
| `internal/swarm/task_review.go:56` | `(*Manager).snapshotReviewDecisionEventLocked` | `ls`, `rec`, `caller`, `req`, `revRec`, `effectiveDissent`, `isBlockPolicy`, `settlement` | `reviewDecisionEvent` (trigger `spec_defect_reported`/`rework_exhausted`/`witness_dissent` + DAG topology) | table | reads state | 84 | `dag_reflex_ddp_test.go` (indirect via `WitnessReview`) | no: reads state |
| `internal/swarm/task_review.go:1057` | `shouldJumpToCeilingOnDissentLocked` | `ls.swarmID`, `rec` (`ReadOnly`, `CostTier`, multi-file concurrency) | `bool` (escalates directly to ceiling rung on blocking dissent) | table | reads state | 10 | `escalation_jump_test.go` (indirect) | no: reads state |
| `internal/swarm/task_review.go:1068` | `effectiveReworkBudgetsLocked` | `ls.aggregate.MaxAutoRework()`, `ls.aggregate.InfraRetryBudget()` | `(maxRework, infraBudget int)` (positive aggregate value or package default) | threshold | reads state | 11 | `infra_retry_budget_test.go` (indirect) | no: reads state |
| `internal/swarm/task_review.go:1091` | `(*Manager).canGrantFinalTopRungReheatLocked` | `ls` (`Hydrated`, `AutoEscalate`), `rec` (`FinalReheatGranted`), `dissentAssessment`, `liveCodexModels` | `bool` | table | side effects | 20 | `fail_fast_rework_test.go` (indirect) | no: side effects |
| `internal/swarm/task_review.go:1112` | `(*Manager).resolveFinalReheatTargetLocked` | `ls` (members, active leases, vault), `rec`, idle rework worker & witness checks | `(targetMember string, ok bool)` | state | side effects | 29 | `fail_fast_rework_test.go` (indirect) | no: side effects |
| `internal/swarm/task_review.go:1142` | `(*Manager).canEscalateToTopRungLocked` | `ls`, `memberName`, `rec`, `liveCodexModels`, `bucketCtrl`, `CongestionSnapshot` | `bool` (top-rung reheat or vertical escalation eligibility) | state | reads state | 77 | `fail_fast_rework_test.go` (indirect) | no: reads state |
| `internal/swarm/task_settlement.go:766` | `(*Manager).selectIndependentReworkWitnessesLocked` | `ls` (`GuidedReview`, members, depth), `rec.RequiredWitnesses`, `assignee` | `([]string, bool)` | other | side effects | 52 | `guided_rework_test.go`, `guided_scope_test.go` | no: side effects |
| `internal/swarm/task_settlement.go:819` | `(*Manager).findIdleReworkWorkerLocked` | `ls` (members, active leases, obligations, path conflicts, vault), `rec`, `excludeMember` | `*MemberRecord` (best eligible rework worker) | score | side effects | 77 | `fail_fast_rework_test.go` (indirect) | no: side effects |
| `internal/swarm/task_settlement.go:1179` | `infraFailureAwaitingWitnesses` | `rec *TaskRecord` (`RequiredWitnesses`, `Reviews`, `ReportOutcome`, `WitnessWakeSkipped`) | `bool` (deterministic infra failure waiting for witnesses) | table | pure | 6 | `load_1001_r2_test.go` (indirect) | no: iterates dynamic slice |
| `internal/swarm/telemetry_state.go:9` | `isTerminalTelemetryPhase` | `status string` | `bool` (`accepted`, `rejected`, or `incomplete`) | keywords | pure | 3 | none | yes |
| `internal/swarm/types.go:190` | `hasRoleFlag` | `role string`, `flag uint8` | `bool` (bitwise flag check in 9-role `roleFlags` matrix) | table | pure | 3 | `nc1_test.go` (indirect) | no: bitwise mask check |
| `internal/swarm/types.go:201` | `NormalizeMemberPermissions` | `perms []string` | `(validated []string, error)` (allows `assign_witnesses`, `external_effects`, `steer`) | table | pure | 16 | `specialist_guards_test.go` | no: iterates dynamic slice |
| `internal/swarm/types.go:219` | `MemberCanAssignWitnesses` | `mem *MemberRecord` (`Role`, `Permissions []string`) | `bool` (`RoleCoordinator` or `PermitAssignWitnesses` in `Permissions`) | table | pure | 3 | `nc1_test.go`, `specialist_guards_test.go` (indirect) | no: iterates dynamic slice |
| `internal/swarm/types.go:224` | `MemberCanInvokeExternalEffect` | `mem *MemberRecord` (`State`, `Role`, `Permissions`, `CapabilityTags`), `namespace string` | `bool` | table | pure | 24 | `nx2_effect_outbox_test.go` (indirect) | no: iterates dynamic slice |
| `internal/swarm/types.go:278` | `NormalizeQuotaClass` | `qc string` | canonical quota class or `""` | table | pure | 3 | `nc1_test.go`, `cross_host_routing_test.go` (indirect) | yes |
| `internal/swarm/types.go:283` | `EffectiveQuotaClass` | `quotaClass string`, `role string` | normalized quota class, role fallback, or `"worker"` | table | pure | 9 | `nc1_test.go`, `specialist_guards_test.go` (indirect) | yes |
| `internal/swarm/types.go:294` | `UsesVerifierReserve` | `quotaClass string`, `role string` | `bool` (`EffectiveQuotaClass == QuotaClassVerifier`) | table | pure | 3 | `nc1_test.go`, `cost_cascade_test.go` (indirect) | yes |
| `internal/swarm/types.go:299` | `NormalizePlacementPolicy` | `raw string` | canonical policy (`local_only`, `prefer_mesh`, `mesh_only`, `auto_resource`) | table | pure | 1 | `placement_policy_modea_test.go` | yes |
| `internal/swarm/types.go:303` | `NormalizeHostKind` | `raw string`, harness registry lock | canonical host kind or `""` for empty/`auto` | table | reads state | 11 | `cross_host_routing_test.go` | no: reads state |
| `internal/swarm/types.go:316` | `NormalizeProviderFamily` | `raw string` | canonical provider (`google`, `anthropic`, `openai`, `composer`, `""`, or `low`) | keywords | pure | 17 | `cross_host_routing_test.go` | yes |
| `internal/swarm/types.go:335` | `InferHeavyCompute` | `name string`, `purpose string`, `tags []string` | `bool` (heavy compute/build/test classification) | keywords | pure | 7 | `placement_policy_modea_test.go` | no: iterates dynamic slice and tokenizes name |
| `internal/swarm/v3_swarm_proofs.go:24` | `normalizeV3SwarmInitConfig` | `req InitSwarmRequest` (`ShardCount`, `ThresholdT`, `ThresholdN`, `ProtocolVersion`, `GoalStoreMode`, `ConsensusMode`, `AuthorityMembers`), env | `(v3SwarmInitConfig, error)` | table | reads state | 85 | `v3_swarm_proofs_test.go` (indirect via `InitSwarm`) | no: reads state |
| `internal/swarm/waitfor.go:326` | `isWaitForTerminalTaskStatus` | `status string` | `bool` (8 terminal/blocked wait-for task statuses) | keywords | pure | 15 | `specialist_guards_test.go` | yes |
| `internal/swarm/waitfor.go:342` | `taskStatusMatchesOutcome` | `status string`, `want nex.TaskOutcome` | `bool` (status satisfies expected outcome) | table | pure | 13 | `nc1_test.go`, `specialist_guards_test.go` (indirect via `BuildWaitForGraph`) | yes |
| `internal/swarm/wake.go:121` | `(*wakeRouter).Schedule` | `swarmID`, `memberName`, `convID`, `modelEnum`, `seq`, `reason string` | sets `commitment` via 6-phrase `strings.Contains` & enqueues `wakeRequest` | keywords | side effects | 21 | `bugs19_21_test.go`, `remote_cancel_modea_test.go` | no: side effects |
| `internal/swarm/watchdog.go:337` | `(watchdogBridge).prunedChildRemoteTasks` | `prunedIDs []string`, `ls.aggregate` tasks (`Status`, `ResolutionReason`, `ReportedAt`, `RequiredWitnesses`, `Reviews`) | `[]RemoteTaskCancelRequest` | state | reads state | 68 | `lineage_test.go`, `lineage_stale_restart_test.go` (indirect via `CheckChildSwarmTTLs`) | no: reads state |
| `internal/swarm/watchdog_recovery.go:352` | `(*Manager).recoverStalledActiveTask` | `sa stalledActiveTask`, `ls`, `bucketCtrl`, `CongestionSnapshot`, `liveModels` | cascades (`flash-lite`/horizontal/`escalateMemberLocked`) and wakes worker | state | side effects | 189 | `codex_recovery_test.go`, `engine_test.go`, `watchdog_bridge_test.go`, `watchdog_quota_test.go` | no: side effects |
| `internal/swarm/watchdog_recovery.go:576` | `(*Manager).reconcilePendingWake` | `pw pendingWakeMember`, `ls.aggregate` (`Status`, `PendingWakeSeq`, `LastReadSeq`, `LastWokenSeq`) | re-dispatches missed wake via `waker.ScheduleEvent` | state | side effects | 33 | `wake_bridge_test.go` | no: side effects |
| `internal/swarm/watchdog_recovery.go:626` | `(*Manager).escalateStalledWitness` | `sr stalledReviewTask`, `witnessName`, `cause`, persisted attention log | deduplicates via `hasAttentionEvent`, records attention & wakes `@coordinator` | state | side effects | 31 | `load_1001_r2_test.go` | no: side effects |
| `internal/swarm/workspace_bus.go:163` | `workspaceWakePolicy` | `NECTERE_WORKSPACE_WAKE_POLICY` env var | `"quiet"`, `"legacy"`, or `"shadow"` | keywords | reads state | 10 | `workspace_quiet_test.go` (indirect) | no: reads state |
| `internal/swarm/workspace_bus.go:176` | `quietWorkspaceBroadcast` | `ev WorkspaceEvent` (`Silent`, `Kind`, `Intent`, `Wake`, `ToSession`, `ToMember`, `Body`), `recipient *MemberRecord` | `bool` | table | pure | 5 | `workspace_quiet_test.go` | no: calls ExtractMentions scanner |
| `internal/swarm/workspace_bus.go:182` | `(workspaceBridge).DeliverSwarm` | `sid`, `ev WorkspaceEvent`, `wsKey`, `now`, `ls`, `workspaceWakePolicy`, `quietWorkspaceBroadcast` | appends board message, emits wake telemetry, conditionally schedules wake | state | side effects | 72 | `workspace_quiet_test.go` (indirect) | no: side effects |
| `internal/swarm/zdr_policy.go:34` | `IsOpenAIZDRAttested` | `policy.OpenAIZDRAttested`, `NECTERE_OPENAI_ZDR_ATTESTED` env lookup | `bool` | table | reads state | 11 | `zdr_policy_test.go` (indirect via `ValidateVertexMaaSPolicy`) | no: reads state |
| `internal/swarm/zdr_policy.go:53` | `ValidateVertexMaaSPolicy` | `policy VertexMaaSPolicy` (`Model`, `Models`, `OpenAIZDRAttested`, `LookupEnv`) | `error` (`nil` or `ErrVertexMaaSZDRPolicy`) | other | reads state | 20 | `zdr_policy_test.go` | no: reads state |
| `internal/swarm/zdr_policy.go:74` | `splitVertexMaaSModel` | `raw string` | `(providerPrefix, cleanSlug string, ok bool)` | keywords | pure | 25 | `zdr_policy_test.go` (indirect via `ValidateVertexMaaSPolicy`) | no: string indexing and path splitting |
| `internal/swarm/zdr_policy.go:100` | `isVertexProviderCompatible` | `prefix string`, `allowedVendors ...string` | `bool` | keywords | pure | 26 | `zdr_policy_test.go` (indirect via `ValidateVertexMaaSPolicy`) | no: iterates variadic vendor slice |
| `internal/swarm/zdr_policy.go:127` | `isGPTOSSSlug` | `slug string` | `bool` (`"gpt-oss"` or non-empty `"gpt-oss-"*` suffix) | keywords | pure | 3 | `zdr_policy_test.go` (indirect via `ValidateVertexMaaSPolicy`) | yes |
| `internal/swarm/zdr_policy.go:131` | `isCommercialOpenAISlug` | `slug string` | `bool` (commercial OpenAI prefix or `"gpt"` token excluding `gpt-oss`) | keywords | pure | 14 | `zdr_policy_test.go` (indirect via `ValidateVertexMaaSPolicy`) | no: tokenizes slug string |
| `internal/swarm/zdr_policy.go:146` | `validateVertexMaaSSingleModel` | `raw string`, `openAIZDRAttested bool` | `error` (`nil` or `ErrVertexMaaSZDRPolicy`) | table | pure | 43 | `zdr_policy_test.go` (indirect via `ValidateVertexMaaSPolicy`) | no: calls model parser and formats error |

## Scope Coverage & Exclusions

- **16 `[t-z]*.go` files with decision sites (71 sites above):** `task_claim_readiness.go`, `task_claim_witness.go`, `task_declaration.go`, `task_dispatch.go`, `task_report.go`, `task_review.go`, `task_settlement.go`, `telemetry_state.go`, `types.go`, `v3_swarm_proofs.go`, `waitfor.go`, `wake.go`, `watchdog.go`, `watchdog_recovery.go`, `workspace_bus.go`, `zdr_policy.go`.
- **11 `[t-z]*.go` files with zero standalone decision sites (16 + 11 = 27 files):**
  - `task_claim.go`, `task_journal.go`: Task claim store transaction, journal lifecycle, and lock/persistence orchestration (readiness and witness rules live in `task_claim_readiness.go` and `task_claim_witness.go`).
  - `usage_tracker.go`: Usage token cache, monotonic watermarks, and aggregation RPC plumbing.
  - `v3_accords_threshold.go`, `v3_authority_log.go`, `v3_causal_sod.go`, `v3_protocol_v3.go`, `v3_sharded_store.go`, `v3_streaming.go`: Thin wrapper/delegator methods forwarding into `internal/swarm/{v3,proof,backend}`.
  - `wake_bridge.go`, `workspace_bridge.go`: Adapter plumbing translating runtime wake/workspace events onto `Manager`.
- **Gen 1 (`inv_swarm_tz` gen 1) defects resolved + `#66`/`#82` alignment:**
  - Corrected 8 `reads state`/`side effects` rows mislabeled `yes` in gen 1 (`guidedReviewEnabled`, `costRouterSuppressedByTaper`, `isReadOnlyWorkerBlockedFromWritableTaskLocked`, `shouldJumpToCeilingOnDissentLocked`, `effectiveReworkBudgetsLocked`, `(*wakeRouter).Schedule`, `workspaceWakePolicy`, `IsOpenAIZDRAttested`).
  - Corrected 9 `pure`/`state` rows whose gen-1 `yes`/`needs arithmetic` labels failed `#66`/`#82` inspection (`memberCostRank` reads `compiledProfile` via `InferModelCostRank`, `maybeTriggerAutoPauseLocked` has `side effects`, `infraFailureAwaitingWitnesses` inspects slice lengths + `IsInfraFailure`, `MemberCanAssignWitnesses` & `InferHeavyCompute` scan dynamic slices, `hasRoleFlag` uses bitwise `&`, `quietWorkspaceBroadcast` calls `ExtractMentions` regex scanner, `isCommercialOpenAISlug` calls `tokenizeModelText`, `validateVertexMaaSSingleModel` splits model paths + formats errors).
  - Added previously omitted sites across `[t-z]*.go` (18 sites including `hasRawDirGlobOwnedPath`, `normalizeAutoPausePolicy`, `acquireStartQuotaForDispatchLocked`, `hasReworkableRejectedTaskLocked`, `AuthorizeRemoteWorkReportCodeSync`, `snapshotReviewDecisionEventLocked`, `isTerminalTelemetryPhase`, `NormalizeMemberPermissions`, `NormalizePlacementPolicy`, `NormalizeHostKind`, `prunedChildRemoteTasks`, `recoverStalledActiveTask`, `reconcilePendingWake`, `escalateStalledWitness`, `DeliverSwarm`, `splitVertexMaaSModel`, `guidedReviewEnabledForSwarm`, `witnessModelFamily`).

## Summary Counts

- **Total decision sites:** 71

### By shape
- `table`: 28
- `keywords`: 14
- `threshold`: 4
- `score`: 6
- `state`: 12
- `other`: 7

### By purity
- `pure`: 29
- `reads state`: 23
- `side effects`: 19

### By fari-ready
- `yes`: 15
- `needs arithmetic`: 0
- `no: reads state`: 23
- `no: side effects`: 19
- `no: <other reason>` (subtotal): 14
  - `no: iterates dynamic slice`: 6
  - `no: iterates dynamic slice and tokenizes name`: 1
  - `no: float64 comparison and pointer copy`: 1
  - `no: bitwise mask check`: 1
  - `no: calls ExtractMentions scanner`: 1
  - `no: string indexing and path splitting`: 1
  - `no: iterates variadic vendor slice`: 1
  - `no: tokenizes slug string`: 1
  - `no: calls model parser and formats error`: 1
