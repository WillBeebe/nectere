# Fari Decisions Inventory — `internal/swarm/[d-l]*.go`

Scope: non-test Go files matching `internal/swarm/[d-l]*.go` (top level only, 36 files; 22,374 lines total).

Files inspected with no standalone decision sites (pure storage, I/O, crypto/receipts, serialization, or mutation/lifecycle plumbing):
- `internal/swarm/dag_surgery_mutations.go` (task split/rewire/update/hold/resume/pause/archive transaction orchestrators)
- `internal/swarm/dag_surgery_receipts.go` (Ed25519 lifecycle receipt signing, verification, and collection)
- `internal/swarm/dag_surgery_terminal.go` (skip/supersede/cancel mutation orchestrators)
- `internal/swarm/effect_outbox.go` (AEAD manifest, epoch sealer, fence coordination, and `lifecycle` delegates)
- `internal/swarm/effect_outbox_destinations.go` (outbox destination execution and payload dispatch plumbing)
- `internal/swarm/effect_outbox_vault.go` (AES-GCM encrypted vault I/O and atomic file writes)
- `internal/swarm/engine.go` (Manager lifecycle, dirty flusher, activity atomics, and test setters)
- `internal/swarm/fari.go` (Fari stream transport, UTF-8 token codec, and citation plumbing)
- `internal/swarm/fides_binding.go` (Fides identity countersigning wrapper)
- `internal/swarm/graph_metrics.go` (SQLite/flat-file loading and `views` delegation)
- `internal/swarm/host_delivery.go` (journaled host wake persistence and RPC retry plumbing)
- `internal/swarm/instantia_gate.go` (Instantia counterexample proof verification wrapper)
- `internal/swarm/keystore.go` (KeyVault type aliases and wrappers)
- `internal/swarm/lineage_children.go` (nested local/remote child swarm initialization orchestration)
- `internal/swarm/lineage_mutations.go` (parent task operation reservation and fence check)
- `internal/swarm/lineage_proofs.go` (Merkle-shallow proof rollup, archive export, offline tree verification, and graph collection)
- `internal/swarm/lineage_pruning.go` (subtree cascade finish, child prune teardown, and worktree merge orchestration)

## Decision Sites

| file:line | function | inputs (facts) | outputs | shape | purity | lines | existing test file | fari-ready |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| internal/swarm/dag_surgery.go:105 | appendSwarmCompleteWakeIfDoneLocked | AutoSettle, allTasksTerminal, hasOpenAccords, coordinator status/conv, existing wakes, stats | updated wakes slice (with optional SWARM COMPLETE wake) | other | reads state | 26 | dag_surgery_test.go | yes |
| internal/swarm/dag_surgery.go:144 | validateSurgeryWitnessesLocked | caller permissions, swarm depth, member roles, raw witness list | deduplicated witness list or independence error | table | reads state | 21 | dag_surgery_test.go | no: loops over witness list and queries aggregate members |
| internal/swarm/decisions_bridge.go:233 | evaluateCostTier | swarmID, CostRouterInput, traffic source, runner state, accuracy gate, transport speed, remote evaluator | CostTierDecision (lane + tier or fail_open) | state | side effects | 110 | decisions_bridge_test.go | no: invokes evaluator RPCs, records telemetry, mutates taskCostEvaluation |
| internal/swarm/decisions_bridge.go:782 | evalWithRunners | peer, localOnly, local runner, remote evaluator, ctx, PromptSpec, ShadowMeta | SyncDecisionResult, source, usedPeer, error | state | side effects | 68 | decisions_bridge_test.go | no: branches on live local and remote RPC results |
| internal/swarm/decisions_bridge.go:1032 | isCanonicalCostTier | normalized tier string | bool (canonical cost tier) | keywords | pure | 8 | decisions_bridge_test.go | yes |
| internal/swarm/decisions_policy.go:210 | NormalizeDecisionTrafficSource | raw traffic source string | canonical source ("live", "replay", "stress", or "") | keywords | pure | 12 | decisions_consolidation_test.go | yes |
| internal/swarm/decisions_policy.go:223 | normalizeDecisionTrafficSource | raw traffic source string | non-empty traffic source (defaults to "live") | keywords | pure | 6 | decisions_consolidation_test.go | yes |
| internal/swarm/decisions_policy.go:230 | isNonLiveDecisionSource | traffic source string | bool (replay or stress) | table | pure | 4 | task_declaration_cost_routing_test.go | yes |
| internal/swarm/decisions_policy.go:241 | ClassifyDecisionTrafficSource | ExplicitSource, RunID, DecisionID, SwarmID, Title, GoalPurpose | traffic source ("live", "replay", or "stress") | keywords | pure | 18 | decisions_consolidation_test.go | yes |
| internal/swarm/decisions_policy.go:262 | hasTrafficPrefix | identifier string, candidate prefixes | bool (prefix followed by end or '-', ':', '_') | keywords | pure | 10 | decisions_consolidation_test.go | no: checks separator byte after CutPrefix |
| internal/swarm/decisions_policy.go:273 | isReplayIdentifier | runID, decisionID, swarmID | bool (replay identifier prefix match) | keywords | pure | 5 | decisions_consolidation_test.go | yes |
| internal/swarm/decisions_policy.go:279 | isSyntheticStressIdentifier | runID, decisionID, swarmID | bool (stress/soak/synthetic prefix match) | keywords | pure | 7 | decisions_consolidation_test.go | yes |
| internal/swarm/decisions_policy.go:291 | parseExplicitTrafficMarker | free text (title or goal) | traffic source from bracketed or key=value marker, or "" | keywords | pure | 51 | decisions_consolidation_test.go | no: scans arbitrary byte offsets for brackets and key=value |
| internal/swarm/decisions_policy.go:343 | parseBracketTrafficTag | bracket tag string | traffic source ("stress", "replay", or "") | keywords | pure | 20 | decisions_consolidation_test.go | yes |
| internal/swarm/decisions_policy.go:523 | defaultDissentTriageTrialConfig | active hooks env state, dissent shadow trial env state | DissentTriageTrialConfig (ShadowOnly flag) | table | reads state | 10 | decisions_consolidation_test.go | yes |
| internal/swarm/decisions_policy.go:759 | readActiveHooksEnv | NECTERE_JEV_ACTIVE_HOOKS / NECTERE_DECISIONS_ACTIVE_HOOKS env | activeHooksEnvState (set, dissentActive) | keywords | reads state | 17 | decisions_consolidation_test.go | yes |
| internal/swarm/decisions_policy.go:782 | readDissentShadowTrialEnv | NECTERE_JEV_DISSENT_SHADOW_TRIAL / alias env | dissentShadowTrialEnvState (set, shadowOnly) | keywords | reads state | 11 | decisions_consolidation_test.go | yes |
| internal/swarm/decisions_policy.go:794 | resolveDissentTriageMode | runner, remote evaluator, IsHookActive, env overrides, stored trial config | dissentTriageExecMode (disabled/shadow_only/active), shadowFromTrial bool | table | reads state | 43 | decisions_consolidation_test.go | yes |
| internal/swarm/decisions_policy.go:838 | resolveDissentRejectMinConf | ShadowRunner, NECTERE_JEV_DISSENT_REJECT_MIN_CONF env | min confidence float64 in (0, 1] | threshold | reads state | 11 | decisions_consolidation_test.go | no: parses float64 from env with NaN/Inf bounds |
| internal/swarm/decisions_policy.go:850 | resolveDAGReflexMinConf | ShadowRunner, NECTERE_JEV_DAG_REFLEX_MIN_CONF env | min confidence float64 in (0, 1] | threshold | reads state | 11 | jev_hooks_test.go | no: parses float64 from env with NaN/Inf bounds |
| internal/swarm/decisions_policy.go:875 | classifyDissentAdvisoryAction | action string, conf, minConf, DissentTriageTrialConfig | normalized action, dissentAdvisoryDecision (allow or suppress reason) | table | pure | 25 | decisions_consolidation_test.go | yes |
| internal/swarm/effect_outbox_delivery.go:221 | AuthorizeExternalEffectCaller | swarmID, callerConvID, action, namespace, aggregate member/lineage records | authorized actor/role string or unauthorized error | table | reads state | 44 | nx2_effect_outbox_test.go | yes |
| internal/swarm/exec_auth.go:19 | isStyle3ExecutableAgent | agentName string | bool (Style #3 executable agent membership) | keywords | pure | 8 | executable_members_test.go | yes |
| internal/swarm/executable_members.go:122 | executableWitness | MemberRecord, AgentRegistry descriptor | bool (approved executable witness) | table | reads state | 7 | executable_descriptors_compat_test.go | yes |
| internal/swarm/executable_members.go:143 | executableLaunchSpec | MemberRecord, AgentDescriptor, workspace dir | execruntime.LaunchSpec or config validation error | table | pure | 77 | executable_members_test.go, executable_descriptors_compat_test.go, agent_catalog_test.go | no: builds LaunchSpec and inspects env/args slices |
| internal/swarm/extensions.go:14 | BindExtension | extension.Manifest, AgentDescriptor, platform | bound AgentDescriptor or contract error | table | pure | 18 | agent_catalog_test.go, executable_members_test.go | no: checks CommandSpec slices, binary paths, and mutates descriptor |
| internal/swarm/healer.go:140 | resolveHealerOrCoordinator | swarmID, callerConvID, member role/state, ancestor coordinator status | liveSwarm, caller, signActor, error | table | reads state | 35 | healer_test.go | yes |
| internal/swarm/healer.go:220 | validateReplacementWitnessLocked | candidate MemberRecord, task, stalledWitness, assignee, family/disjoint state, strictCrossFamily | error (eligible or independence/family violation) | table | reads state | 32 | healer_test.go | yes |
| internal/swarm/healer.go:914 | healerPathsOverlapAny | two path lists a, b | bool (any prefix overlap after sanitization) | other | pure | 18 | healer_test.go | no: nested loop over arbitrary path slices with SanitizePathList |
| internal/swarm/host_models.go:116 | driverNeedsHTTPMCPExecAuth | lsclient DriverMeta caps (ok, supportsHTTP, name, profile) | bool (requires HTTP-MCP exec auth) | table | pure | 10 | cursor_interop_test.go | yes |
| internal/swarm/host_models.go:136 | isCodexMember | host DriverMeta Name, MemberRecord model fields | bool (member uses Codex routing) | table | reads state | 9 | codex_recovery_test.go | yes |
| internal/swarm/host_models.go:284 | matchHostModelInCatalog | models slice, query, stripEffort, allowSubstring predicate | matched lsclient.ModelInfo, bool | keywords | pure | 33 | host_models_test.go | no: iterates dynamic model slice with predicate callbacks |
| internal/swarm/host_models.go:318 | hasAntigravityModelMarker | model string | bool (contains Antigravity internal/placeholder marker) | keywords | pure | 20 | host_models_test.go | yes |
| internal/swarm/host_models.go:364 | hasNonCodexModelMarkerWithProfile | model string, compiledProfile | bool (contains non-Codex marker) | keywords | reads state | 22 | host_models_test.go | yes |
| internal/swarm/host_models.go:394 | isCodexModelIDWithProfile | model string, compiledProfile | bool (identifies OpenAI/Codex slug) | keywords | reads state | 16 | host_models_test.go, zdr_policy_test.go | yes |
| internal/swarm/host_models.go:422 | isCodexModelCatalogWithProfile | models slice, compiledProfile | bool (catalog is Codex/OpenAI) | keywords | reads state | 24 | host_models_test.go, claude_opencode_models_test.go | no: iterates dynamic model slice and AliasHints |
| internal/swarm/host_models.go:468 | inferGPTOSSRank | joined model text, normalized slug | cost rank 1..4 | keywords | pure | 13 | host_models_test.go | yes |
| internal/swarm/host_models.go:482 | inferCodexGPT6Rank | joined model text, normalized slug | cost rank 1..4, bool | keywords | pure | 16 | host_models_test.go | yes |
| internal/swarm/host_models.go:500 | InferCodexModelRank | label, enum, requested strings | cost rank 1..4, bool | keywords | pure | 18 | zdr_policy_test.go, host_models_test.go | no: delegates general slug table to codexmodel.Rank |
| internal/swarm/host_models.go:520 | InferCodexCheckpoint | label, enum, requested strings | canonical Codex checkpoint slug | keywords | pure | 58 | zdr_policy_test.go, host_models_test.go | no: uses codexmodel.Generation major/minor version parsing |
| internal/swarm/host_models.go:580 | CodexModelRoleTag | lsclient.ModelInfo | UI cost/role tag string, bool | table | pure | 24 | host_models_test.go | yes |
| internal/swarm/host_models.go:619 | isCodexModelHealthy | cascadeEvalContext, lsclient.ModelInfo, allowDegraded | bool (model healthy for routing) | table | reads state | 20 | host_models_test.go | yes |
| internal/swarm/host_models.go:703 | resolveCodexCascade | models slice, CascadeRequest | CascadeDecision, error | state | reads state | 56 | codex_recovery_test.go, cost_strict_lite_pin_test.go | no: searches dynamic catalog and calls placement.SelectForTier |
| internal/swarm/host_models.go:767 | selectNextCodexVerticalRung | VerticalEscalationRequest | next alias, enum, label, family, note, fallback, ok | score | reads state | 52 | codex_recovery_test.go, host_models_test.go | no: traverses CustomLadder and dynamic model catalog |
| internal/swarm/host_models.go:820 | selectNextCodexAnnealRung | AnnealingRequest, models slice | next alias, enum, label, family, note, ok | score | reads state | 23 | codex_recovery_test.go, host_models_test.go | no: delegates candidate ranking over live catalog to placement.SelectAnneal |
| internal/swarm/host_models.go:844 | codexRecoveryCandidates | cascadeEvalContext, models slice, quotaClass, role, maxRank | filtered []lsclient.ModelInfo | threshold | reads state | 11 | codex_recovery_test.go | no: filters dynamic model slice by rank and quota availability |
| internal/swarm/host_models.go:873 | codexRecoveryModel | cascadeEvalContext, models slice, query, quotaClass, role | lsclient.ResolvedModel, bool | table | reads state | 15 | codex_recovery_test.go | no: searches live model slice for route and effort match |
| internal/swarm/host_models_claude.go:32 | isBareClaudeCLIAlias | lowercased model string | bool (bare Claude CLI alias) | keywords | pure | 8 | claude_opencode_models_test.go | yes |
| internal/swarm/host_models_claude.go:41 | hasNonClaudeModelMarker | model string | bool (contains non-Claude marker) | keywords | pure | 16 | claude_opencode_models_test.go, claude_opencode_cost_test.go | yes |
| internal/swarm/host_models_claude.go:61 | IsClaudeModelID | model string | bool (identifies Claude model slug/alias) | keywords | pure | 15 | claude_opencode_models_test.go, claude_opencode_cost_test.go | yes |
| internal/swarm/host_models_claude.go:94 | isUnscopedClaudeAliasToken | lowercased token string | bool (valid single-token Claude alias) | keywords | pure | 25 | cross_host_routing_test.go | no: validates rune syntax/length and checks CanonicalModelSpec |
| internal/swarm/host_models_claude.go:125 | IsClaudeHostNativeModel | model query string | bool (belongs on Claude Comlink peer) | keywords | pure | 15 | cross_host_routing_test.go | yes |
| internal/swarm/host_models_claude.go:142 | IsClaudeModelCatalog | models slice, profile string | bool (catalog is Claude Code) | keywords | pure | 28 | claude_opencode_models_test.go, claude_opencode_cost_test.go | no: iterates dynamic model slice and AliasHints |
| internal/swarm/host_models_claude.go:172 | InferClaudeModelRank | label, enum, requested strings | cost rank 1..4, bool | keywords | pure | 32 | claude_opencode_models_test.go | yes |
| internal/swarm/host_models_claude.go:205 | inferAnthropicCheckpointSlug | joined model text, token set | Anthropic checkpoint slug or "" | keywords | pure | 28 | claude_opencode_models_test.go | yes |
| internal/swarm/host_models_claude.go:235 | InferClaudeCheckpoint | label, enum, requested strings | canonical Claude checkpoint slug or "" | keywords | pure | 13 | claude_opencode_models_test.go, claude_opencode_cost_test.go | yes |
| internal/swarm/host_models_claude.go:250 | ClaudeModelRoleTag | lsclient.ModelInfo | UI cost/role tag string, bool | table | pure | 24 | claude_opencode_models_test.go | yes |
| internal/swarm/host_models_claude.go:282 | claudeCapabilityAffinity | lsclient.ModelInfo | capability affinity score int | score | pure | 32 | claude_opencode_models_test.go | needs arithmetic |
| internal/swarm/host_models_claude.go:321 | claudeCheckpointBlocked | avoid map, lsclient.ModelInfo | bool (model blocked by avoid set) | keywords | pure | 19 | claude_opencode_models_test.go | no: checks dynamic avoid map with tier substring loop |
| internal/swarm/host_models_claude.go:398 | resolveClaudeCascade | models slice, CascadeRequest | CascadeDecision, error | state | reads state | 71 | claude_opencode_models_test.go, cost_strict_lite_pin_test.go | no: searches catalog and delegates to placement.SelectForTier |
| internal/swarm/host_models_claude.go:470 | nextClaudeOfflineLadderTarget | currentEnum, currentLabel, currentRequested, ladder slice | next alias, enum, label, family, ok | keywords | pure | 39 | claude_opencode_models_test.go | no: traverses dynamic escalation ladder slice |
| internal/swarm/host_models_claude.go:510 | selectNextClaudeVerticalRung | VerticalEscalationRequest | next alias, enum, label, family, note, fallback, ok | score | reads state | 109 | claude_opencode_models_test.go | no: traverses CustomLadder and dynamic model catalog |
| internal/swarm/host_models_claude.go:620 | selectNextClaudeAnnealRung | AnnealingRequest, models slice | next alias, enum, label, family, note, ok | score | reads state | 37 | claude_opencode_models_test.go | no: traverses ladder/catalog and calls placement.SelectAnneal |
| internal/swarm/host_models_cursor.go:23 | hasNonCursorInternalMarker | model string | bool (contains Antigravity/OpenCode/MODEL_ marker) | keywords | pure | 16 | host_models_test.go | yes |
| internal/swarm/host_models_cursor.go:40 | isCursorAutoModelInfo | lsclient.ModelInfo | bool (virtual Cursor "auto" router entry) | table | pure | 5 | host_models_test.go | yes |
| internal/swarm/host_models_cursor.go:50 | IsCursorModelID | model string | bool (identifies Cursor-native slug) | keywords | pure | 21 | host_models_test.go | yes |
| internal/swarm/host_models_cursor.go:75 | IsCursorModelCatalog | models slice, profile string | bool (catalog belongs to Cursor) | keywords | pure | 34 | host_models_test.go | no: iterates dynamic model slice and AliasHints |
| internal/swarm/host_models_cursor.go:111 | InferCursorModelRank | label, enum, requested strings | cost rank 1..4, bool | keywords | pure | 32 | host_models_test.go | yes |
| internal/swarm/host_models_cursor.go:145 | InferCursorCheckpoint | label, enum, requested strings | canonical Cursor checkpoint slug or "" | keywords | pure | 46 | host_models_test.go | yes |
| internal/swarm/host_models_cursor.go:193 | CursorModelRoleTag | lsclient.ModelInfo | UI cost/role tag string, bool | table | pure | 27 | none | yes |
| internal/swarm/host_models_cursor.go:232 | cursorCapabilityAffinity | lsclient.ModelInfo | capability affinity score int | score | pure | 43 | host_models_test.go | needs arithmetic |
| internal/swarm/host_models_cursor.go:336 | resolveCursorCascade | models slice, CascadeRequest | CascadeDecision, error | state | reads state | 67 | cost_strict_lite_pin_test.go, host_models_test.go | no: partitions concrete/auto models and calls placement.SelectForTier |
| internal/swarm/host_models_cursor.go:404 | nextCursorOfflineLadderTarget | currentEnum, currentLabel, currentRequested, ladder slice | next alias, enum, label, family, ok | keywords | pure | 28 | host_models_test.go | no: traverses dynamic escalation ladder slice |
| internal/swarm/host_models_cursor.go:433 | selectNextCursorVerticalRung | VerticalEscalationRequest | next alias, enum, label, family, note, fallback, ok | score | reads state | 33 | host_models_test.go | no: delegates to live catalog placement.SelectVertical |
| internal/swarm/host_models_cursor.go:467 | selectNextCursorAnnealRung | AnnealingRequest, models slice | next alias, enum, label, family, note, ok | score | reads state | 37 | host_models_test.go | no: traverses ladder/catalog and calls placement.SelectAnneal |
| internal/swarm/host_models_opencode.go:54 | splitOpenCodeProviderModel | model string | provider, modelSlug, ok (known provider prefix) | keywords | pure | 16 | claude_opencode_models_test.go, claude_opencode_cost_test.go | no: splits string on '/' and checks whitespace |
| internal/swarm/host_models_opencode.go:78 | hasNonOpenCodeInternalMarker | model string | bool (Antigravity or composer marker) | keywords | pure | 11 | claude_opencode_models_test.go | yes |
| internal/swarm/host_models_opencode.go:91 | IsOpenCodeModelCatalog | models slice, profile string | bool (catalog is OpenCode) | keywords | pure | 28 | claude_opencode_models_test.go, claude_opencode_cost_test.go | no: iterates dynamic model slice and AliasHints |
| internal/swarm/host_models_opencode.go:120 | openCodeModelFamily | label, enum, requested strings | provider family string | keywords | pure | 23 | claude_opencode_models_test.go | yes |
| internal/swarm/host_models_opencode.go:155 | InferOpenCodeModelRank | label, enum, requested strings | cost rank 1..4, bool | keywords | pure | 38 | claude_opencode_models_test.go | yes |
| internal/swarm/host_models_opencode.go:195 | InferOpenCodeCheckpoint | label, enum, requested strings | canonical OpenCode checkpoint slug | keywords | pure | 36 | claude_opencode_models_test.go, claude_opencode_cost_test.go | no: delegates to InferCodexCheckpoint and strips dynamic effort suffixes |
| internal/swarm/host_models_opencode.go:233 | OpenCodeModelRoleTag | lsclient.ModelInfo | UI cost/role tag string, bool | table | pure | 24 | claude_opencode_models_test.go | yes |
| internal/swarm/host_models_opencode.go:265 | openCodeCapabilityAffinity | lsclient.ModelInfo | capability affinity score int | score | pure | 29 | claude_opencode_models_test.go | needs arithmetic |
| internal/swarm/host_models_opencode.go:301 | openCodeCheckpointBlocked | avoid map, lsclient.ModelInfo | bool (model blocked by avoid set) | keywords | pure | 12 | claude_opencode_models_test.go | no: checks dynamic avoid map |
| internal/swarm/host_models_opencode.go:368 | resolveOpenCodeCascade | models slice, CascadeRequest | CascadeDecision, error | state | reads state | 57 | claude_opencode_models_test.go, cost_strict_lite_pin_test.go | no: searches catalog and delegates to placement.SelectForTier |
| internal/swarm/host_models_opencode.go:426 | nextOpenCodeOfflineLadderTarget | currentEnum, currentLabel, currentRequested, ladder slice | next alias, enum, label, family, ok | keywords | pure | 34 | claude_opencode_models_test.go | no: traverses dynamic escalation ladder slice |
| internal/swarm/host_models_opencode.go:461 | selectNextOpenCodeVerticalRung | VerticalEscalationRequest | next alias, enum, label, family, note, fallback, ok | score | reads state | 109 | claude_opencode_models_test.go | no: traverses CustomLadder and dynamic model catalog |
| internal/swarm/host_models_opencode.go:571 | selectNextOpenCodeAnnealRung | AnnealingRequest, models slice | next alias, enum, label, family, note, ok | score | reads state | 39 | claude_opencode_models_test.go | no: traverses ladder/catalog and calls placement.SelectAnneal |
| internal/swarm/jev_evaluation.go:17 | shouldSkipNonIsolatedBenchmark | jevHookState.isolated, swarmID, title, trafficSrc | bool (skip non-isolated benchmark/stress/replay) | table | reads state | 14 | jev_benchmark_isolation_test.go | yes |
| internal/swarm/jev_evaluation.go:96 | jevIsTerminalTaskStatus | task status string | bool (terminal task status) | state | pure | 9 | jev_hooks_test.go | yes |
| internal/swarm/jev_evaluation.go:131 | evaluatePlanLintBatchWarnings | jevBatchContext, []jevTaskCreateItem | []string warning notes | other | pure | 47 | jev_hooks_test.go | no: iterates task slice with dep reachability and path overlap checks |
| internal/swarm/jev_evaluation.go:298 | resolveJevBaselineCostTier | jevTaskCreateItem tiers/heavyCompute, maxRank | normalized cost tier, clamped bool | table | pure | 24 | jev_hooks_test.go | yes |
| internal/swarm/jev_events.go:203 | CanJevRouteCostTier | swarmID, trafficSrc, runner state, taper suppression | bool (allow sync cost_router eval) | table | reads state | 41 | decisions_consolidation_test.go, jev_benchmark_isolation_test.go, jev_hooks_test.go, task_declaration_taper_guard_test.go | yes |
| internal/swarm/jev_hooks.go:391 | handleDAGReflexAdvisory | swarmID, taskName, trafficSrc, gen, SyncDecisionResult, minConf | advisory board post or suppression telemetry | table | side effects | 42 | jev_hooks_test.go | yes |
| internal/swarm/jev_outcomes.go:585 | classifyPruneDisposition | meta map, board text, keepPartial bool | disposition ("escalate", "prune_lost", "prune_stalled", "keep") | keywords | pure | 30 | jev_hooks_test.go | yes |
| internal/swarm/lineage.go:40 | MaxLocalActiveFromEnv | NECTERE_MAX_LOCAL_ACTIVE env value | clamped concurrency cap in [1, HardMaxLocalActive] | threshold | reads state | 14 | lineage_test.go | yes |
| internal/swarm/lineage.go:344 | isCoordinatorOrAncestor | liveSwarm aggregate/lineage, callerConvID | bool (coordinator or ancestor coordinator) | other | reads state | 17 | lineage_test.go | no: searches dynamic LineageConvIDs slice under RLock |
| internal/swarm/lineage.go:362 | isReadOnlyToolAction | toolName, action strings | bool (read-only tool/action) | keywords | pure | 12 | lineage_test.go | yes |
| internal/swarm/lineage.go:375 | isCoordinatorOnlyToolAction | toolName, action strings | bool (coordinator/attenuated-only tool/action) | keywords | pure | 25 | lineage_test.go | yes |
| internal/swarm/lineage.go:408 | ResolveTargetSwarm | convID, explicitSwarmID, toolName, action, taskName, gateID, memberships | target swarmID or error | state | reads state | 213 | lineage_test.go | no: queries liveSwarm tasks, accords, and dynamic memberships |
| internal/swarm/lineage_dispatch.go:65 | isCrossTreeWitnessDisjointPreparedLocked | witness identity, assignee, forkTaint/blockedAncestors sets, lineage depth | bool (cross-tree witness independence holds) | table | reads state | 41 | lineage_test.go, healer_test.go, v3_causal_sod_test.go | no: checks dynamic taint/ancestor maps and aggregate member state |
| internal/swarm/lineage_dispatch.go:120 | attachLazyPoolVerifiersLocked | verifier pool list, assignee, strategy, wantCount, latency tracker | selected witness names + member enrollment + auto-scale requests | score | side effects | 226 | compact_nudge_test.go, cursor_interop_test.go, lineage_telemetry_test.go | no: iterates/scores dynamic pool slice and enrolls verifiers |
| internal/swarm/lineage_dispatch.go:451 | dominantPoolFamilyModelLocked | SwarmSnapshot members, family string | dominant non-auto requested model alias or "" | score | pure | 47 | lineage_test.go | no: counts frequencies over dynamic Members map |
| internal/swarm/lineage_dispatch.go:1226 | isLocalActiveUnderPressure | localActive.Count(), maxLocalActiveLimit() | bool (local active >= 75% cap) | threshold | reads state | 10 | lineage_test.go | needs arithmetic |
| internal/swarm/liveness_recovery.go:15 | pickHealthyFamilyVerifierLocked | fam, excludeName, excludeSet, swarm members | deterministic replacement verifier name or "" | score | reads state | 28 | liveness_starvation_test.go | no: filters and sorts dynamic Members map |
| internal/swarm/liveness_recovery.go:70 | isPreClaimTaskStatus | task status string | bool (pre-claim status) | state | pure | 8 | liveness_starvation_test.go | yes |
| internal/swarm/liveness_recovery.go:150 | collectLivenessRecoverySnapshot | active swarms, tasks, members, budgets, ghostWorkingTimeout | []starvedReadyTask, []ghostWorkingMember | state | reads state | 188 | liveness_starvation_test.go | no: iterates all active swarms, tasks, and members comparing idle durations |

## Counts

Total decision sites: 107

### By `shape`
- `keywords`: 49
- `table`: 25
- `score`: 14
- `state`: 10
- `threshold`: 5
- `other`: 4
- **Total**: 107

### By `fari-ready`
- `yes`: 56
- `needs arithmetic`: 4
- `no`: 47
- **Total**: 107
