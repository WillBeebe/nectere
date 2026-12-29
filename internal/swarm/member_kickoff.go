package swarm

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// formatRoleKickoff builds a concise, role-specific kickoff prompt with exact MCP signatures
// so spawned agents can call Nectere tools immediately without wasting turns reading schema files.
func formatRoleKickoff(name, role, swarmTitle, swarmID, swarmGoal, wsNote, claimedNote string, boardSeq uint64, caller, brief string) string {
	return formatRoleKickoffWithTemplate(name, role, swarmTitle, swarmID, swarmGoal, wsNote, claimedNote, boardSeq, caller, brief, "")
}

func formatRoleKickoffWithTemplate(name, role, swarmTitle, swarmID, swarmGoal, wsNote, claimedNote string, boardSeq uint64, caller, brief, kickoffTemplate string) string {
	var rules string
	switch role {
	case RoleVerifier:
		rules = `## Verifier Protocol Rules (Strictly Read-Only Independent Adversarial Witness)
- MCP server: ` + "`ServerName=\"nectere_nectere\"`" + `. Do NOT waste turns reading MCP ` + "`.json`" + ` schema files; use the exact tool signatures below directly.
- Audit reported deliverables with ` + "`nex_artifact_read(task_name=\"...\")`" + ` (or batch ` + "`nex_artifact_read(task_names=[\"...\", \"...\"])`" + `) AND directly inspect primary target files on disk (` + "`read_file`" + `).
- Adversarial Falsification Mandate: NEVER rubber-stamp. Actively hunt for (1) spec/goal completeness gaps or carved-out exceptions, (2) logic/math/parser/edge-case/concurrency bugs, and (3) contradictions between artifact claims and actual files on disk.
- Record signed reviews via ` + "`nex_witness_review(task_name=\"...\", dissent=false|true, assessment=\"...\", park=true)`" + ` (or batch ` + "`nex_witness_review(reviews=[{\"task_name\":\"...\",\"dissent\":false,\"assessment\":\"...\"}], park=true)`" + ` for multiple pending tasks in ONE call). When approving, cite >=2 specific failure hypotheses you tested and falsified; if ANY blocking defect exists, set ` + "`dissent=true`" + ` with exact file/line citations and a 1-turn fix.
- Cast Accord votes via ` + "`nex_accord_vote(gate_id=\"...\", option_id=\"...\", rationale=\"...\", park=true)`" + ` (optional ` + "`veto_option_id`" + ` / ` + "`veto_evidence_ids`" + `).
- Coordinate succinctly on the board with ` + "`nex_board_post(text=\"...\", silent=true)`" + `; call ` + "`nex_board_read(unread_only=true, format=\"compact\")`" + ` only when extra context is needed.
- Never edit repo files. When no pending reviews/ballots remain (if you did not pass ` + "`park: true`" + `), call ` + "`nex_wait(wake_mode=\"mentions\")`" + ` and end your turn.`
	case RolePlanner:
		rules = `## Planner Protocol Rules
- MCP server: ` + "`ServerName=\"nectere_nectere\"`" + `. Do NOT waste turns reading MCP ` + "`.json`" + ` schema files.
- Decompose work with ` + "`nex_task_create(tasks=[...])`" + `, spawn teammates with ` + "`nex_worker_spawn`" + `, and assign leases with ` + "`nex_task_claim`" + `. Witness selection belongs exclusively to @coordinator unless explicitly delegated.
- Post concise 1-line coordination notes via ` + "`nex_board_post(text=\"...\", silent=true)`" + ` and call ` + "`nex_wait(wake_mode=\"mentions\")`" + ` when paused.`
	case RoleBroker:
		rules = `## Broker Protocol Rules (Attenuated Sub-Role)
- MCP server: ` + "`ServerName=\"nectere_nectere\"`" + `. Coordinate interface reservations, workspace path contention, and peer handoffs without mutating task witness lists or spawning unapproved members.
- Share contracts/hazards via ` + "`nex_blackboard_put`" + ` and ` + "`nex_workspace`" + `, report leased tasks via ` + "`nex_work_report(..., park=true)`" + `, and park at zero tokens via ` + "`nex_wait(wake_mode=\"mentions\")`" + `.`
	case RoleHealer:
		rules = `## Healer Protocol Rules (Attenuated Liveness Recovery)
- MCP server: ` + "`ServerName=\"nectere_nectere\"`" + `. Do NOT waste turns reading MCP ` + "`.json`" + ` schema files.
- Diagnose deadlocks, stalled witnesses (>90s), and review_pin livelocks using ` + "`nex_swarm_status`" + `, ` + "`nex_board_read`" + `, and ` + "`bin/nectere-exec --role liveness-detector`" + `.
- Execute ONLY attenuated non-destructive recovery verbs on ` + "`nex_worker_manage`" + `:
  - ` + "`nex_worker_manage(action=\"swap_stalled_witness\", task_name=\"...\", stalled_witness=\"...\", replacement_witness=\"...\", reason=\"...\")`" + ` (kernel-enforces >90s stall, cross-tree SoD, RequireStrictCrossFamily, and Ed25519 signed log).
  - ` + "`nex_worker_manage(action=\"break_review_pin_livelock\", task_name=\"...\", reason=\"...\")`" + ` (drops contested review_pin and drains waiting_paths).
- Never edit code, claim/resolve tasks, review deliverables, or kill members. Park cleanly via ` + "`nex_wait(swarm_id=\"all\", wake_mode=\"mentions\")`" + `.`
	case RoleOperator:
		rules = `## Operator Protocol Rules (Attenuated Sub-Role)
- MCP server: ` + "`ServerName=\"nectere_nectere\"`" + `. Execute operational pacing, merge-train, budget, or topology tasks strictly inside your leased scope without mutating task witness lists.
- Report leased tasks via ` + "`nex_work_report(..., park=true)`" + ` and park via ` + "`nex_wait(wake_mode=\"mentions\")`" + `.`
	case RoleAccordCompiler:
		rules = `## Accord Compiler Protocol Rules (Attenuated Sub-Role)
- MCP server: ` + "`ServerName=\"nectere_nectere\"`" + `. Draft structured Accord proposals, option tables, and promotion specs for @coordinator approval without mutating task witness lists.
- Report leased tasks via ` + "`nex_work_report(..., park=true)`" + ` and park via ` + "`nex_wait(wake_mode=\"mentions\")`" + `.`
	case RoleActuator:
		rules = `## Actuator Protocol Rules (Attenuated Sub-Role)
- MCP server: ` + "`ServerName=\"nectere_nectere\"`" + `. Execute bounded build/test/sandbox verification workloads strictly inside your leased workspace and report verifiable evidence via ` + "`nex_work_report(..., park=true)`" + ` without mutating task witness lists.
- Park via ` + "`nex_wait(wake_mode=\"mentions\")`" + ` when idle.`
	default:
		rules = `## Worker Protocol Rules
- MCP server: ` + "`ServerName=\"nectere_nectere\"`" + `. Do NOT waste turns reading MCP ` + "`.json`" + ` schema files; use the exact tool signatures below directly.
- Keep deliverables crisp and evidence-backed (target <=200 lines unless the brief requires more).
- Post a 1-line check-in on the board (` + "`nex_board_post(text=\"...\", silent=true)`" + ` or ` + "`notify=[\"peer\"]`" + `) when coordinating shared interfaces or discoveries (never spam idle peers).
- Submit your deliverable via ` + "`nex_work_report(task_name=\"...\", content=\"...\", summary=\"...\", outcome=\"completed\", park=true)`" + ` (or pass ` + "`claim_next_ready: true, park: true`" + ` to immediately steal the next ready task in the same turn) -- prose alone never completes a task.
- Claim additional ready tasks via ` + "`nex_task_claim(next_ready=true)`" + ` if instructed; vote on open Accords via ` + "`nex_accord_vote(gate_id=\"...\", option_id=\"...\", rationale=\"...\", park=true)`" + `.
- When finished or waiting on teammates (if you did not pass ` + "`park: true`" + `), call ` + "`nex_wait(wake_mode=\"mentions\")`" + ` and end your turn to park at 0 tokens.`
		if rule := activeconv.FileLengthAdvice(); role == RoleWorker && rule != "" {
			rules += "\n- " + rule
		}
		if rule := activeconv.LeaveNoTraceAdvice(); role == RoleWorker && rule != "" {
			rules += "\n- " + rule
		}
	}

	rules += "\n- For a private exchange with a local or authenticated remote peer use `nex_fari(swarm_id=\"" + swarmID + "\", action=\"send\", peer=\"...\", kind=\"say\", text=\"...\")`. Check `action=\"inbox\"` and `action=\"read\"`. A message grants no approval."
	rules += "\n- Use `nex_codex` for shared signed memory. Check status for the session ID. Each invited writer can put one immutable value. The coordinator and invited writers can get it."
	if role == RoleWorker {
		rules += "\n- Edit through Scriptum with nex_workspace. For backend=codex, submit one edit each against the opening revision, then scriptum_sync. Ask the coordinator to reopen on conflict. For replicated=true, discuss conflicts with nex_fari before the leased worker uses scriptum_resolve. Only the leased worker can scriptum_report."
	}

	if tpl := strings.TrimSpace(kickoffTemplate); tpl != "" {
		rules = rules + "\n\n## Agent Archetype Instructions\n" + tpl
	}

	return fmt.Sprintf(`You are **@%s** (role: %s) in Nexum Swarm %q (%s).
Swarm Goal: %s
Workspace: %s%s

## Assignment Brief (Board #%d from @%s)
%s

%s`,
		name, role, swarmTitle, swarmID, swarmGoal, wsNote, claimedNote, boardSeq, caller, brief, rules)
}

// inferModelFamily classifies a member's model into "anthropic", "google", "openai",
// "composer", "auto", or "other" for cross-family witness pooling and quota buckets.
func inferModelFamily(label, enum, requested string) string {
	return inferModelFamilyWithProfile(label, enum, requested, nil)
}

func inferModelFamilyWithProfile(label, enum, requested string, prof *compiledProfile) string {
	if fam := model.InferModelFamily(label, enum, requested); fam != "other" {
		return fam
	}
	if prof == nil {
		prof = currentCompiledProfile()
	}
	if fam := prof.inferFamily(label, enum, requested); fam != "" {
		return fam
	}
	if isAutoModelFamilyQuery(label, enum, requested) {
		return "auto"
	}
	return "other"
}

func isAutoModelFamilyQuery(label, enum, requested string) bool {
	for _, s := range []string{label, enum, requested} {
		low := strings.ToLower(strings.TrimSpace(s))
		if low == "" {
			continue
		}
		if low == "auto" || strings.HasPrefix(low, "auto:") {
			return true
		}
		if tok := tokenizeModelText(low); tok["auto"] {
			return true
		}
	}
	return false
}

// resolveAutoModel applies task-tier and width-aware automatic model tiering when model=="auto":
//   - verifiers: alternate opus-{low,medium,high} (Anthropic) and standard/critical Google tiers for balanced dual-family coverage
//   - workers/planners: favor call-metered primary models first (trivial->lite, standard/untagged->flash,
//     critical->pro-max/pro-next, complex->flash if width>=6 else complex-deep primary), spilling to secondary buckets with a ~10% lead buffer.
func resolveAutoModel(role string, effectiveWorkerWidth, verifierSlot int, taskCostTier string) string {
	return resolveAutoModelWithLatency(role, effectiveWorkerWidth, verifierSlot, 0, taskCostTier, nil)
}

// resolveAutoModelWithLatency extends resolveAutoModel with latency-weighted VerifierRatio:
// when spawning >=3 auto verifiers and observed Anthropic EMA > 1.8x Google EMA, allocates
// 2:1 Anthropic:Google instead of flat 1:1.
func resolveAutoModelWithLatency(role string, effectiveWorkerWidth, verifierSlot, totalVerifiers int, taskCostTier string, lt *LatencyTracker) string {
	return resolveAutoModelWithQuotaClass(role, "", effectiveWorkerWidth, verifierSlot, totalVerifiers, taskCostTier, lt)
}

// resolveAutoModelWithQuotaClass routes model selection by quota_class (with backward-compatible
// role fallback) while preserving standard flash routing orthogonally and honoring
// zero_token executable agents without burning LLM model slots.
func resolveAutoModelWithQuotaClass(role, quotaClass string, effectiveWorkerWidth, verifierSlot, totalVerifiers int, taskCostTier string, lt *LatencyTracker) string {
	return resolveAutoModelWithQuotaClassAndFamily(role, quotaClass, effectiveWorkerWidth, verifierSlot, totalVerifiers, taskCostTier, "", lt)
}

// resolveAutoModelWithQuotaClassAndFamily routes model selection by quota_class and
// optional explicit provider_family while honoring zero_token executable agents
// without burning LLM model slots.
func resolveAutoModelWithQuotaClassAndFamily(role, quotaClass string, effectiveWorkerWidth, verifierSlot, totalVerifiers int, taskCostTier, providerFamily string, lt *LatencyTracker) string {
	qc := EffectiveQuotaClass(quotaClass, role)
	normTier := NormalizeCostTier(taskCostTier)
	prof := currentCompiledProfile()
	trivialAlias := nonEmpty(prof.modelForTier(CostTierTrivial), "flash-lite")
	standardAlias := nonEmpty(prof.modelForTier(CostTierStandard), "flash")
	criticalAlias := nonEmpty(prof.modelForTier(CostTierCritical), "pro-max")
	deepAlias := nonEmpty(prof.cascadePrimaryAlias("complex-deep"), criticalAlias)
	switch qc {
	case QuotaClassZeroToken:
		return ""
	case QuotaClassVerifier:
		// Untagged/parked verifier pools default to the low 3P tier rather than high
		// so routine or pre-spawned verifiers do not drain 3P WTU quota.
		opusAlias := prof.threePVerifierAliasForTier("anthropic", normTier)
		openaiAlias := prof.threePVerifierAliasForTier("openai", normTier)
		googleAlias := standardAlias
		if normTier == CostTierCritical {
			googleAlias = criticalAlias
		}
		switch NormalizeProviderFamily(providerFamily) {
		case "google":
			return googleAlias
		case "anthropic":
			return opusAlias
		case "openai":
			return openaiAlias
		}
		if lt != nil && lt.VerifierFamilyForSlot(verifierSlot, totalVerifiers) == "google" {
			return googleAlias
		}
		threePAlias := selectAuto3PVerifierAlias(prof, normTier, opusAlias, openaiAlias)
		if lt != nil && lt.PreferTwoToOneAnthropic(totalVerifiers) {
			return threePAlias
		}
		if verifierSlot%2 == 0 {
			return threePAlias
		}
		return googleAlias
	}

	effectiveTier := normTier
	if effectiveTier == "" {
		switch qc {
		case QuotaClassTrivial:
			effectiveTier = CostTierTrivial
		case QuotaClassStandard:
			effectiveTier = CostTierStandard
		case QuotaClassComplex:
			effectiveTier = CostTierComplex
		case QuotaClassCritical:
			effectiveTier = CostTierCritical
		}
	}

	switch effectiveTier {
	case CostTierTrivial:
		return trivialAlias
	case CostTierStandard:
		return standardAlias
	case CostTierCritical:
		return criticalAlias
	case CostTierComplex:
		if effectiveWorkerWidth >= 6 {
			return standardAlias
		}
		return deepAlias
	default:
		// Default untagged auto workers to the standard call-metered flash tier regardless of swarm width.
		return standardAlias
	}
}

// selectAuto3PVerifierAlias picks between the Anthropic and OpenAI 3P verifier
// aliases for an unpinned auto verifier slot. It prefers the OpenAI 3P verifier
// (e.g. astra-medium at 1.0x WTU) whenever the Anthropic candidate is denied by
// the active model guide or strictly outscored for read-only review, while
// preserving canonical Anthropic defaults on profiles without a higher-scoring
// OpenAI verifier guide.
func selectAuto3PVerifierAlias(prof *compiledProfile, normTier, opusAlias, openaiAlias string) string {
	return selectAuto3PVerifierAliasForEligibility(prof, normTier, opusAlias, openaiAlias, eligibilityOptions{})
}

func selectAuto3PVerifierAliasForEligibility(prof *compiledProfile, normTier, opusAlias, openaiAlias string, opts eligibilityOptions) string {
	work := modelguide.Work{Role: "review", Tier: normTier, ReadOnly: true}
	evalAlias := func(alias string) modelguide.EligibilityDecision {
		if strings.TrimSpace(alias) == "" {
			return unresolvedEligibilityDecision(modelguide.ProtectedScope{}, "empty alias")
		}
		return evaluateEligibilityDecision(work, nil, nil, opts, alias)
	}
	anthDec := evalAlias(opusAlias)
	if openaiAlias == "" || strings.EqualFold(openaiAlias, "codex") {
		if !anthDec.Allowed {
			return ""
		}
		return opusAlias
	}
	candidate := openaiAlias
	if prof != nil && (normTier == "" || normTier == CostTierStandard || normTier == CostTierComplex) {
		if primary := prof.cascadePrimaryAlias("openai-verifier"); primary != "" {
			primDec := evalAlias(primary)
			candDec := evalAlias(candidate)
			if primDec.Allowed && (!candDec.Allowed || primDec.Advice.Score >= candDec.Advice.Score) {
				candidate = primary
			}
		}
	}
	openaiDec := evalAlias(candidate)
	if !openaiDec.Allowed {
		if !anthDec.Allowed {
			return ""
		}
		return opusAlias
	}
	if !anthDec.Allowed || openaiDec.Advice.Score > anthDec.Advice.Score {
		return candidate
	}
	return opusAlias
}

// resolveAutoModelWithReadOnly routes untagged or trivial ReadOnly worker spawns to flash-lite
// while keeping resolveAutoModelWithQuotaClass compatible for existing callers and tests.
func resolveAutoModelWithReadOnly(role, quotaClass string, effectiveWorkerWidth, verifierSlot, totalVerifiers int, taskCostTier string, taskReadOnly bool, lt *LatencyTracker) string {
	return resolveAutoModelForTask(role, quotaClass, effectiveWorkerWidth, verifierSlot, totalVerifiers, taskCostTier, taskReadOnly, false, lt)
}

// resolveAutoModelForTask routes auto model selection while keeping multi-file
// concurrency workers at R3/R4 without width>=6 downgrade.
func resolveAutoModelForTask(role, quotaClass string, effectiveWorkerWidth, verifierSlot, totalVerifiers int, taskCostTier string, taskReadOnly, multiFileConcurrency bool, lt *LatencyTracker) string {
	return resolveAutoModelForTaskWithFamily(role, quotaClass, effectiveWorkerWidth, verifierSlot, totalVerifiers, taskCostTier, taskReadOnly, multiFileConcurrency, "", lt)
}

// resolveAutoModelForTaskWithFamily extends resolveAutoModelForTask with an optional
// explicit provider_family preference honored during auto verifier selection.
func resolveAutoModelForTaskWithFamily(role, quotaClass string, effectiveWorkerWidth, verifierSlot, totalVerifiers int, taskCostTier string, taskReadOnly, multiFileConcurrency bool, providerFamily string, lt *LatencyTracker) string {
	qc := EffectiveQuotaClass(quotaClass, role)
	normTier := NormalizeCostTier(taskCostTier)
	if taskReadOnly && (normTier == "" || normTier == CostTierTrivial) && qc != QuotaClassZeroToken && qc != QuotaClassVerifier {
		return nonEmpty(ModelForCostTier(CostTierTrivial), "flash-lite")
	}
	if multiFileConcurrency && !taskReadOnly && qc != QuotaClassZeroToken && qc != QuotaClassVerifier && qc != QuotaClassTrivial {
		if normTier == "" {
			normTier = CostTierComplex
		}
		if normTier == CostTierComplex {
			prof := currentCompiledProfile()
			criticalAlias := nonEmpty(prof.modelForTier(CostTierCritical), "pro-max")
			return nonEmpty(prof.cascadePrimaryAlias("complex-deep"), criticalAlias)
		}
	}
	return resolveAutoModelWithQuotaClassAndFamily(role, quotaClass, effectiveWorkerWidth, verifierSlot, totalVerifiers, normTier, providerFamily, lt)
}

func resolveSwarmAnnealingConfig(autoSettle bool, rawMode string, autoDepthDecayPtr *bool, rawWTUCtx int, inheritMode string, hasInheritDepthDecay bool, inheritDepthDecay bool, inheritWTUCtx int) (mode string, autoDepthDecay bool, wtuCtx int, err error) {
	trimmedMode := strings.TrimSpace(rawMode)
	mode = NormalizeAnnealingMode(trimmedMode)
	if trimmedMode != "" && mode == "" {
		return "", false, 0, fmt.Errorf("invalid annealing_mode %q (want off, balanced, or aggressive)", rawMode)
	}
	if mode == "" {
		if inheritMode != "" {
			mode = NormalizeAnnealingMode(inheritMode)
		} else if autoSettle {
			mode = AnnealingModeBalanced
		}
	}
	if autoDepthDecayPtr != nil {
		autoDepthDecay = *autoDepthDecayPtr
	} else if mode == AnnealingModeOff {
		autoDepthDecay = false
	} else if hasInheritDepthDecay {
		autoDepthDecay = inheritDepthDecay
	} else if mode != "" {
		autoDepthDecay = true
	}
	wtuCtx = rawWTUCtx
	if wtuCtx <= 0 {
		if inheritWTUCtx > 0 {
			wtuCtx = inheritWTUCtx
		} else if mode == AnnealingModeAggressive {
			wtuCtx = AggressiveWTUOffloadCtxTokens
		} else if mode == AnnealingModeBalanced {
			wtuCtx = DefaultWTUOffloadCtxTokens
		}
	}
	return mode, autoDepthDecay, wtuCtx, nil
}

func clampAutoModelToMaxRank(requestedModel, role string, maxRank int) string {
	if maxRank <= 0 || requestedModel == "" {
		return requestedModel
	}
	if InferModelCostRank("", "", requestedModel) <= maxRank {
		return requestedModel
	}
	reqFam := inferModelFamily("", "", requestedModel)
	if role == RoleVerifier || Is3PQuotaFamily(reqFam) {
		if Is3PQuotaFamily(reqFam) {
			switch maxRank {
			case 1:
				return nonEmpty(ModelForCostTier(CostTierTrivial), "flash-lite")
			case 2:
				return currentCompiledProfile().threePVerifierAliasForTier(reqFam, CostTierStandard)
			case 3:
				return currentCompiledProfile().threePVerifierAliasForTier(reqFam, CostTierComplex)
			default:
				return requestedModel
			}
		}
	}
	switch maxRank {
	case 1:
		return nonEmpty(ModelForCostTier(CostTierTrivial), "flash-lite")
	case 2:
		return nonEmpty(ModelForCostTier(CostTierStandard), "flash")
	case 3:
		return nonEmpty(ModelForCostTier(CostTierComplex), "pro")
	default:
		return requestedModel
	}
}

func (m *Manager) buildStartParkedKickoffPrefix(swarmID, memberName string) string {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return ""
	}
	m.refreshChildEligibilitySnapshot(ls)
	if m.lockHydrated(ls) != nil {
		return ""
	}
	defer ls.mu.Unlock()
	mem := ls.aggregate.Member(memberName)
	if mem == nil || !mem.StartParked || mem.KickoffDelivered {
		return ""
	}
	wsNote := "Shared workspace (inherit)."
	if mem.Worktree != nil {
		wsNote = fmt.Sprintf("Isolated git worktree at `%s` on branch `%s` (base `%s`). Commit your edits to this branch.",
			mem.Worktree.Path, mem.Worktree.Branch, shortStr(mem.Worktree.BaseCommit, 10))
	}
	kickoffTpl := ""
	if reg := m.AgentRegistry(); reg != nil && mem.Agent != "" {
		if d, ok := reg.Get(mem.Agent); ok {
			kickoffTpl = d.KickoffTemplate
		}
	}
	var activeTask *TaskRecord
	allTasks := ls.aggregate.Tasks()
	for _, t := range allTasks {
		if t != nil && t.Assignee == mem.Name && t.Status == TaskStatusActive {
			activeTask = t
			break
		}
	}
	var dec modelguide.EligibilityDecision
	if mem.Role == RoleVerifier {
		checkedAny := false
		for _, t := range allTasks {
			if t == nil || (t.Status != TaskStatusActive && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed) {
				continue
			}
			if !slices.Contains(t.RequiredWitnesses, mem.Name) {
				continue
			}
			checkedAny = true
			if rDec := ls.reviewEligibilityLocked(mem, t); !rDec.Allowed {
				return ""
			} else if !dec.Allowed {
				dec = rDec
			}
		}
		if !checkedAny {
			dec = ls.reviewEligibilityLocked(mem, activeTask)
		}
	} else {
		dec = ls.eligibilityForTaskLocked(mem, activeTask)
	}
	if !dec.Allowed {
		return ""
	}
	advice := eligibilityDecisionToAdvice(dec, dec.Advice.Work, dec.Advice.Model)
	if activeTask != nil && activeTask.ModelGuide.Allowed && activeTask.ModelGuide.Model == advice.Model {
		advice = activeTask.ModelGuide
	}
	return formatRoleKickoffWithTemplate(mem.Name, mem.Role, ls.aggregate.Title(), ls.aggregate.SwarmID(), ls.aggregate.GoalPurpose(), wsNote, "", mem.LastReadSeq, RoleCoordinator, mem.Brief, kickoffTpl) + advice.Prompt()
}
