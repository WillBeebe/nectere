package swarm

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ---------------------------------------------------------------------------
// Single-Goroutine FIFO Handlers (all map accesses are race-free & off-lock)
// ---------------------------------------------------------------------------

func (st *jevHookState) shouldSkipNonIsolatedBenchmark(swarmID, title, trafficSrc string) bool {
	if st == nil || st.isolated {
		return false
	}
	if isBenchmarkJevEnv() || isBenchmarkSoakTitle(title) || isNonLiveDecisionSource(trafficSrc) {
		return true
	}
	if st.mgr != nil && strings.TrimSpace(swarmID) != "" {
		if isNonLiveDecisionSource(st.mgr.SwarmDecisionSource(swarmID)) || st.mgr.isBenchmarkSwarm(swarmID) {
			return true
		}
	}
	return false
}

func (st *jevHookState) handleInitSwarm(p *jevInitSwarmPayload, trafficSrc string) {
	if p == nil {
		return
	}
	if st.shouldSkipNonIsolatedBenchmark(p.swarmID, p.title, trafficSrc) {
		return
	}
	if p.depth > 0 && p.parentSwarmID != "" {
		st.childInfo[p.swarmID] = &jevChildMeta{
			parentSwarmID: p.parentSwarmID,
			parentTask:    p.parentTaskName,
			hypothesis:    p.goalPurpose,
			depth:         p.depth,
		}
		if p.parentTaskName != "" {
			st.correlateOpenDAGReflexTask(
				jevTaskKey{swarmID: p.parentSwarmID, taskName: p.parentTaskName},
				"sprout_subswarm",
				true,
				"spawned child swarm "+p.swarmID,
			)
		}
	}
	if st.runner == nil || p.nodeCount == 0 {
		return
	}
	if st.mgr != nil {
		st.mgr.recordDecisionEligible(trafficSrc, decisions.HookPlanLint, 1)
		if isNonLiveDecisionSource(trafficSrc) {
			st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookPlanLint, 1)
		}
	}
	var warnNotes []string
	if strings.TrimSpace(p.goalPurpose) == "" {
		warnNotes = append(warnNotes, "missing swarm goal")
	}
	hasStructuralWarning := len(warnNotes) > 0
	baseSound := !hasStructuralWarning
	decID := st.nextID(decisions.HookPlanLint, p.swarmID, "init")
	spec := decisions.BuildPlanLintPrompt(decisions.PlanLintInput{
		PipelineName:       nonEmpty(p.title, p.swarmID),
		Description:        p.goalPurpose,
		PermissionPolicy:   p.permissionPolicy,
		Warnings:           strings.Join(warnNotes, "; "),
		Summary:            fmt.Sprintf("init_swarm id=%s depth=%d parent=%s auto_settle=%t annealing=%s auto_depth_decay=%t", p.swarmID, p.depth, p.parentSwarmID, p.autoSettle, p.annealingMode, p.autoDepthDecay),
		CoordinatorEnabled: true,
		NodeCount:          p.nodeCount,
		GateCount:          p.gateCount,
	})
	st.submitShadowPrompt(trafficSrc, spec, decisions.ShadowMeta{
		DecisionID:    decID,
		SwarmID:       p.swarmID,
		RunID:         p.swarmID,
		BaselineLabel: strconv.FormatBool(baseSound),
		BaselineBool:  jevBoolPtr(baseSound),
	})
	st.swarmPlans[p.swarmID] = append(st.swarmPlans[p.swarmID], &jevPlanLintEntry{
		decisionID:    decID,
		swarmID:       p.swarmID,
		baselineSound: baseSound,
		source:        trafficSrc,
	})
}

func jevIsTerminalTaskStatus(status string) bool {
	switch status {
	case TaskStatusAccepted, TaskStatusRejected, TaskStatusIncomplete,
		TaskStatusSkipped, TaskStatusCancelled, TaskStatusSuperseded, TaskStatusBypassed:
		return true
	default:
		return false
	}
}

func jevTaskDepsReachable(allDeps map[string][]string, from, target string) bool {
	if from == "" || target == "" || from == target {
		return false
	}
	visited := make(map[string]bool)
	stack := append([]string(nil), allDeps[from]...)
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == target {
			return true
		}
		if visited[cur] {
			continue
		}
		visited[cur] = true
		stack = append(stack, allDeps[cur]...)
	}
	return false
}

func jevTasksOrderedByDeps(allDeps map[string][]string, a, b string) bool {
	return jevTaskDepsReachable(allDeps, a, b) || jevTaskDepsReachable(allDeps, b, a)
}

func evaluatePlanLintBatchWarnings(bctx jevBatchContext, tasks []jevTaskCreateItem) []string {
	var warnNotes []string
	if strings.TrimSpace(bctx.goalPurpose) == "" {
		warnNotes = append(warnNotes, "missing swarm goal")
	}
	for _, t := range tasks {
		if strings.TrimSpace(t.acceptance) == "" {
			warnNotes = append(warnNotes, fmt.Sprintf("task %s missing acceptance_criteria", t.name))
		}
		if !t.readOnly && len(t.ownedPaths) > 0 && strings.EqualFold(t.dissentPolicy, "record") {
			warnNotes = append(warnNotes, fmt.Sprintf("task %s mutates paths with non-blocking dissent_policy=record", t.name))
		}
	}
	// Warn only on genuine concurrent owned_paths overlaps between non-read-only tasks
	// that are not serialized by dependency edges. Disjoint paths, read-only tasks, and
	// dependency-ordered mutations never trigger false-alarm overlap warnings.
	for i := range tasks {
		a := tasks[i]
		if a.readOnly || len(a.ownedPaths) == 0 {
			continue
		}
		for j := i + 1; j < len(tasks); j++ {
			b := tasks[j]
			if b.readOnly || len(b.ownedPaths) == 0 {
				continue
			}
			if jevTasksOrderedByDeps(bctx.allDeps, a.name, b.name) {
				continue
			}
			if healerPathsOverlapAny(a.ownedPaths, b.ownedPaths) {
				warnNotes = append(warnNotes, fmt.Sprintf("concurrent owned_paths overlap between %s and %s", a.name, b.name))
			}
		}
		for _, ex := range bctx.existingActive {
			if ex.name == a.name || len(ex.ownedPaths) == 0 {
				continue
			}
			if jevTasksOrderedByDeps(bctx.allDeps, a.name, ex.name) {
				continue
			}
			if healerPathsOverlapAny(a.ownedPaths, ex.ownedPaths) {
				warnNotes = append(warnNotes, fmt.Sprintf("concurrent owned_paths overlap between %s and %s", a.name, ex.name))
			}
		}
	}
	widthLint := AnalyzeDAGWidthAndBottlenecks(bctx, tasks)
	warnNotes = append(warnNotes, widthLint.Warnings...)
	return warnNotes
}

func (st *jevHookState) handleCreateTasks(p *jevCreateTasksPayload, trafficSrc string) {
	if st.runner == nil || p == nil || len(p.tasks) == 0 {
		return
	}
	bctx := p.ctx
	if st.shouldSkipNonIsolatedBenchmark(bctx.swarmID, bctx.title, trafficSrc) {
		return
	}

	// Benign additive mid-flight task creation correlates open dag_reflex entries as add_followup
	// without conflating organic follow-up additions with plan_lint failures.
	if bctx.midFlight {
		note := fmt.Sprintf("mid_flight_task_creation(+%d tasks)", len(p.tasks))
		st.correlateOpenDAGReflexSwarm(bctx.swarmID, "add_followup", true, note)
	}

	// A default local plan must never add paid shadow calls. Preserve any
	// resident cost decisions for correlation with subsequent outcomes.
	if !bctx.localOnly {
		st.lintTaskBatch(p, trafficSrc)
	}
	st.trackTaskCosts(p, trafficSrc)
}

func (st *jevHookState) lintTaskBatch(p *jevCreateTasksPayload, trafficSrc string) {
	bctx := p.ctx
	var summaryLines []string
	pendingSet := make(map[string]bool, len(p.tasks))
	for _, t := range p.tasks {
		pendingSet[t.name] = true
		summaryLines = append(summaryLines, fmt.Sprintf("- %s (agent=%s ro=%t tier=%s deps=%d): %s",
			t.name, t.requiredAgent, t.readOnly, nonEmpty(t.explicitCostTier, nonEmpty(t.suggestedCostTier, "auto")), t.depCount, truncateText(t.purpose, 140)))
	}
	if st.mgr != nil {
		st.mgr.recordDecisionEligible(trafficSrc, decisions.HookPlanLint, 1)
		if isNonLiveDecisionSource(trafficSrc) {
			st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookPlanLint, 1)
		}
	}
	var computeBudget DAGComputeBudget
	if st.mgr != nil {
		computeBudget = st.mgr.DAGComputeBudget(context.Background())
	}
	widthLint := AnalyzeDAGWidthAndBottlenecksWithCompute(bctx, p.tasks, computeBudget)
	warnNotes := evaluatePlanLintBatchWarnings(bctx, p.tasks)
	hasStructuralWarning := len(warnNotes) > 0
	baseSound := !hasStructuralWarning

	lintID := st.nextID(decisions.HookPlanLint, bctx.swarmID, "tasks")
	lintSpec := decisions.BuildPlanLintPrompt(decisions.PlanLintInput{
		PipelineName:       nonEmpty(bctx.title, bctx.swarmID),
		Description:        bctx.goalPurpose,
		PermissionPolicy:   bctx.permissionPolicy,
		Warnings:           strings.Join(warnNotes, "; "),
		Summary:            strings.Join(summaryLines, "\n"),
		WidthTopology:      widthLint.WidthSummary,
		SplitAdvisories:    widthLint.SplitAdvisories,
		CoordinatorEnabled: true,
		NodeCount:          bctx.totalTasksAfter,
		GateCount:          bctx.gateCount,
		AvailableCompute:   computeBudget.TotalAvailable,
		TargetParallelism:  computeBudget.TargetParallelism,
	})
	firstTask := p.tasks[0].name
	st.submitShadowPrompt(trafficSrc, lintSpec, decisions.ShadowMeta{
		DecisionID:    lintID,
		SwarmID:       bctx.swarmID,
		TaskName:      firstTask,
		RunID:         bctx.swarmID,
		BaselineLabel: strconv.FormatBool(baseSound),
		BaselineBool:  jevBoolPtr(baseSound),
	})
	st.batchPlans[bctx.swarmID] = append(st.batchPlans[bctx.swarmID], &jevBatchPlanEntry{
		decisionID:    lintID,
		swarmID:       bctx.swarmID,
		pending:       pendingSet,
		baselineSound: baseSound,
		source:        trafficSrc,
	})
}

func (st *jevHookState) trackTaskCosts(p *jevCreateTasksPayload, trafficSrc string) {
	bctx := p.ctx
	// Reuse a synchronous cost_router observation when it belongs to
	// this runner. Compare against the pre-upgrade heuristic, but detect
	// escalations from the actual assigned tier. Clamp both to the swarm cap.
	for _, t := range p.tasks {
		tier, clamped := resolveJevBaselineCostTier(t, bctx.maxCostTierRank)
		key := jevTaskKey{swarmID: bctx.swarmID, taskName: t.name}
		if t.costDecisionID != "" {
			t.explicitCostTier = t.costBaseline
			baseline, _ := resolveJevBaselineCostTier(t, bctx.maxCostTierRank)
			st.costRouters[key] = &jevCostRouterEntry{
				decisionID:   t.costDecisionID,
				baselineTier: baseline,
				source:       trafficSrc,
				initialRank:  CostTierRank(tier),
			}
			continue
		}
		// A local abstention, suppressed evaluation, or explicit tier must
		// never trigger a second cost request via the external shadow lane.
		if bctx.localOnly || decisions.CogitamusCostMode() != "" {
			continue
		}
		if st.mgr != nil {
			st.mgr.recordDecisionEligible(trafficSrc, decisions.HookCostRouter, 1)
			if isNonLiveDecisionSource(trafficSrc) {
				st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookCostRouter, 1)
			}
		}
		costID := st.nextID(decisions.HookCostRouter, bctx.swarmID, t.name)
		ctxSummary := fmt.Sprintf(
			"swarm=%s depth=%d annealing=%s auto_depth_decay=%t max_cost_tier_rank=%d clamped=%t explicit_tier=%s suggested_tier=%s heavy_compute=%t witnesses=%d",
			bctx.swarmID, bctx.depth, nonEmpty(bctx.annealingMode, "off"), bctx.autoDepthDecay,
			bctx.maxCostTierRank, clamped, nonEmpty(t.explicitCostTier, "none"), nonEmpty(t.suggestedCostTier, "none"),
			t.heavyCompute, t.witnessCount,
		)
		costSpec := decisions.BuildCostRouterPrompt(decisions.CostRouterInput{
			TaskName:           t.name,
			Purpose:            t.purpose,
			AcceptanceCriteria: t.acceptance,
			Agent:              t.requiredAgent,
			CurrentTier:        tier,
			ContextSummary:     ctxSummary,
			OwnedPaths:         t.ownedPaths,
			ReadOnly:           t.readOnly,
		})
		st.submitShadowPrompt(trafficSrc, costSpec, decisions.ShadowMeta{
			DecisionID:    costID,
			SwarmID:       bctx.swarmID,
			TaskName:      t.name,
			RunID:         bctx.swarmID,
			NodeID:        t.name,
			BaselineLabel: tier,
		})
		st.costRouters[key] = &jevCostRouterEntry{
			decisionID:   costID,
			baselineTier: tier,
			source:       trafficSrc,
			initialRank:  CostTierRank(tier),
		}
	}
}

func resolveJevBaselineCostTier(t jevTaskCreateItem, maxRank int) (tier string, clamped bool) {
	switch {
	case t.explicitCostTier != "":
		tier = t.explicitCostTier
	case t.suggestedCostTier != "":
		tier = t.suggestedCostTier
	case t.heavyCompute:
		tier = CostTierComplex
	default:
		tier = CostTierStandard
	}
	if maxRank > 0 {
		if r := CostTierRank(tier); r > maxRank {
			tier = CostTierFromRank(maxRank)
			clamped = true
		}
	}
	switch NormalizeCostTier(tier) {
	case CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical:
		return NormalizeCostTier(tier), clamped
	default:
		return CostTierStandard, clamped
	}
}

func (st *jevHookState) handleReportWork(sig *jevReportSignal, trafficSrc string) {
	if sig == nil {
		return
	}
	if st.shouldSkipNonIsolatedBenchmark(sig.swarmID, "", trafficSrc) {
		return
	}
	if sig.caller != "" {
		st.memberTasks[sig.swarmID+"|"+sig.caller] = sig.taskName
		st.taskAssignees[jevTaskKey{swarmID: sig.swarmID, taskName: sig.taskName}] = sig.caller
	}
	if sig.speculativeGroup != "" && sig.speculativeWinner {
		st.specWinners[sig.swarmID+"|"+sig.speculativeGroup] = sig.taskName
	}
	if st.runner == nil {
		return
	}

	tk := jevTaskKey{swarmID: sig.swarmID, taskName: sig.taskName}

	// 1. dag_reflex (advisory/shadow): evaluate whether organic DAG topology surgery is warranted
	// on every work report (completed reports can uncover follow-ups, wide scope, or pruning).
	{
		if st.mgr != nil {
			st.mgr.recordDecisionEligible(trafficSrc, decisions.HookDAGReflex, 1)
			if isNonLiveDecisionSource(trafficSrc) {
				st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookDAGReflex, 1)
			}
		}
		trigger := "work_reported"
		baseline := "none"
		switch sig.workOutcome {
		case nex.WorkAttempted:
			trigger = "work_attempted"
		case nex.WorkFailedSafely:
			trigger = "work_failed_safely"
		case nex.WorkSpecDefect:
			trigger = "spec_defect_reported"
			baseline = "rewire"
		}
		var budgetRemPct float64
		if sig.budgetLimitTokens > 0 && sig.tokensSpent < sig.budgetLimitTokens {
			budgetRemPct = 100.0 * float64(sig.budgetLimitTokens-sig.tokensSpent) / float64(sig.budgetLimitTokens)
		}
		detail := fmt.Sprintf("work_outcome=%s: %s", sig.workOutcome, nonEmpty(sig.summary, sig.contentExcerpt))
		reflexID := st.nextID(decisions.HookDAGReflex, sig.swarmID, sig.taskName)
		var reflexBudget DAGComputeBudget
		if st.mgr != nil {
			reflexBudget = st.mgr.DAGComputeBudget(context.Background())
		}
		reflexSpec := decisions.BuildDAGReflexPrompt(decisions.DAGReflexInput{
			RunID:                sig.swarmID,
			TriggerEvent:         trigger,
			SwarmGoal:            sig.swarmGoal,
			NodeID:               sig.taskName,
			NodeName:             sig.taskName,
			Agent:                sig.caller,
			Model:                sig.memberModel,
			OnFailure:            fmt.Sprintf("auto_settle=%t", sig.autoSettle),
			TaskSummary:          sig.taskPurpose,
			SiblingSummary:       sig.siblingSummary,
			ErrorMessage:         detail,
			PartialOutput:        sig.contentExcerpt,
			BudgetRemainingPct:   budgetRemPct,
			Attempt:              int(max(1, sig.generation)),
			MaxRetries:           2,
			DownstreamCount:      sig.downstreamCount,
			ActiveNodes:          sig.activeNodes,
			TotalNodes:           sig.tasksTotal,
			DAGDepth:             sig.depth,
			KahnDepth:            sig.kahnDepth,
			GraphDifficultyPrior: sig.graphDifficultyPrior,
			AvailableCompute:     reflexBudget.TotalAvailable,
			TargetParallelism:    reflexBudget.TargetParallelism,
		})
		swarmID, taskName, gen := sig.swarmID, sig.taskName, sig.generation
		st.submitWithAdvisory(trafficSrc, reflexSpec, decisions.ShadowMeta{
			DecisionID:    reflexID,
			SwarmID:       swarmID,
			TaskName:      taskName,
			RunID:         swarmID,
			NodeID:        taskName,
			BaselineLabel: baseline,
		}, func(res decisions.SyncDecisionResult, source string) {
			st.handleDAGReflexAdvisory(swarmID, taskName, trafficSrc, gen, res, source)
		})
		st.dagReflexes[tk] = append(st.dagReflexes[tk], &jevDAGReflexEntry{
			decisionID:    reflexID,
			baselineLabel: baseline,
			author:        sig.caller,
			source:        trafficSrc,
		})
	}

	// 2. branch_prune for SpeculativeGroup, StreamingChunks, child swarm mid-flight, or delegated children.
	isChildSwarm := sig.depth > 0 && sig.parentSwarmID != ""
	hasSpecOrStream := sig.speculativeGroup != "" || sig.streamingChunks > 0
	hasChildDelegation := sig.delegatedChildSwarmID != "" || len(sig.childSwarmIDs) > 0
	if isChildSwarm || hasSpecOrStream || hasChildDelegation {
		if st.mgr != nil {
			st.mgr.recordDecisionEligible(trafficSrc, decisions.HookBranchPrune, 1)
			if isNonLiveDecisionSource(trafficSrc) {
				st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookBranchPrune, 1)
			}
		}
		siblingWinner := false
		parentID := sig.parentSwarmID
		childID := sig.swarmID
		hyp := nonEmpty(sig.swarmGoal, sig.taskName)
		if !isChildSwarm {
			parentID = sig.swarmID
			if sig.delegatedChildSwarmID != "" {
				childID = sig.delegatedChildSwarmID
			} else if len(sig.childSwarmIDs) > 0 {
				childID = sig.childSwarmIDs[0]
			} else {
				childID = sig.taskName
			}
		} else {
			if w := st.parentWinners[parentID]; w != "" && w != childID {
				siblingWinner = true
			}
			if info := st.childInfo[childID]; info != nil && info.hypothesis != "" {
				hyp = info.hypothesis
			}
		}
		if sig.speculativeGroup != "" {
			if w := st.specWinners[sig.swarmID+"|"+sig.speculativeGroup]; w != "" && w != sig.taskName {
				siblingWinner = true
			}
		}

		baseline := "keep"
		switch {
		case sig.speculativeWinner:
			baseline = "keep"
		case siblingWinner:
			baseline = "prune_lost"
		case sig.workOutcome == nex.WorkFailedSafely || sig.workOutcome == nex.WorkSpecDefect:
			baseline = "prune_stalled"
		}

		var elapsedSec int64
		if !sig.createdAt.IsZero() {
			elapsedSec = int64(time.Since(sig.createdAt).Seconds())
			if elapsedSec < 0 {
				elapsedSec = 0
			}
		}
		summary := fmt.Sprintf("task=%s gen=%d outcome=%s stream_chunks=%d spec_group=%s spec_attempt=%s: %s",
			sig.taskName, sig.generation, sig.workOutcome, sig.streamingChunks, sig.speculativeGroup, sig.speculativeAttemptID, sig.summary)

		pruneID := st.nextID(decisions.HookBranchPrune, sig.swarmID, sig.taskName)
		pruneSpec := decisions.BuildBranchPrunePrompt(decisions.BranchPruneInput{
			ParentSwarmID:      parentID,
			ChildSwarmID:       childID,
			Hypothesis:         hyp,
			LatestSummary:      summary,
			Depth:              sig.depth,
			ElapsedSeconds:     elapsedSec,
			TokensSpent:        int64(sig.tokensSpent),
			TasksDone:          sig.tasksDone,
			TasksTotal:         sig.tasksTotal,
			SiblingWinnerFound: siblingWinner,
		})
		st.submitShadowPrompt(trafficSrc, pruneSpec, decisions.ShadowMeta{
			DecisionID:    pruneID,
			SwarmID:       sig.swarmID,
			TaskName:      sig.taskName,
			RunID:         sig.swarmID,
			NodeID:        childID,
			BaselineLabel: baseline,
		})
		entry := &jevBranchEntry{
			decisionID:    pruneID,
			swarmID:       sig.swarmID,
			taskName:      sig.taskName,
			childSwarmID:  childID,
			parentSwarmID: parentID,
			specGroup:     sig.speculativeGroup,
			baseline:      baseline,
			source:        trafficSrc,
			winner:        sig.speculativeWinner,
		}
		st.branchByTask[tk] = entry
		if isChildSwarm || sig.delegatedChildSwarmID != "" {
			st.branchByChild[childID] = entry
		}
	}
}

func (st *jevHookState) handleWitnessReview(sig *jevWitnessSignal, trafficSrc string) {
	if st.runner == nil || sig == nil {
		return
	}
	if st.shouldSkipNonIsolatedBenchmark(sig.swarmID, "", trafficSrc) {
		return
	}
	tk := jevTaskKey{swarmID: sig.swarmID, taskName: sig.taskName}

	if sig.reworkExhausted {
		st.markTaskPlanUnsound(sig.swarmID, sig.taskName, fmt.Sprintf("rework_exhausted(%s gen=%d)", sig.taskName, sig.generation))
	}

	// 1. dissent_triage on blocking dissent BEFORE AutoRework/escalate.
	if sig.effectiveDissent && sig.isBlockPolicy {
		if st.mgr != nil {
			st.mgr.recordDecisionEligible(trafficSrc, decisions.HookDissentTriage, 1)
			if isNonLiveDecisionSource(trafficSrc) {
				st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookDissentTriage, 1)
			}
		}
		baseline := "rework"
		switch {
		case sig.isSpecDefect:
			baseline = "reject_or_abort"
		case sig.autoSettle:
			if int(sig.generation) <= sig.maxAutoRework {
				baseline = "rework"
			} else {
				baseline = "escalate_witness"
			}
		default:
			if !sig.allReviewed {
				baseline = "escalate_witness"
			}
		}
		disID := st.nextID(decisions.HookDissentTriage, sig.swarmID, sig.taskName)
		spec := decisions.BuildDissentTriagePrompt(decisions.DissentTriageInput{
			SwarmID:             sig.swarmID,
			TaskName:            sig.taskName,
			DissentPolicy:       sig.dissentPolicy,
			Witness:             sig.witness,
			Worker:              sig.worker,
			ReviewSeverity:      sig.reviewSeverity,
			Assessment:          sig.assessment,
			ChallengeAssessment: sig.challengeAssessment,
			ReportSummary:       sig.reportSummary,
			Generation:          sig.generation,
		})
		swarmID, taskName, gen := sig.swarmID, sig.taskName, sig.generation
		meta := decisions.ShadowMeta{
			DecisionID:    disID,
			SwarmID:       swarmID,
			TaskName:      taskName,
			RunID:         swarmID,
			NodeID:        taskName,
			BaselineLabel: baseline,
		}
		mode := dissentModeActive
		shadowFromTrial := false
		if st.mgr != nil {
			mode, shadowFromTrial = st.mgr.resolveDissentTriageMode(st.runner, nil)
		} else if !st.runner.IsHookActive(decisions.HookDissentTriage) {
			mode = dissentModeShadowOnly
		}
		if st.isolated || suppressNonLiveAdvisory(trafficSrc) || mode == dissentModeShadowOnly {
			st.submitShadowPrompt(trafficSrc, spec, meta)
			if st.mgr != nil && !st.isolated && !suppressNonLiveAdvisory(trafficSrc) {
				st.mgr.recordDecisionNoticeSuppressed(trafficSrc, decisions.HookDissentTriage, dissentAdvisorySuppressNonActionable, shadowFromTrial)
			}
		} else {
			st.submitWithAdvisory(trafficSrc, spec, meta, func(res decisions.SyncDecisionResult, source string) {
				st.handleDissentAdvisory(swarmID, taskName, trafficSrc, gen, res, source)
			})
		}
		st.dissentTriages[tk] = &jevDissentEntry{
			decisionID: disID,
			baseline:   baseline,
			source:     trafficSrc,
			generation: sig.generation,
		}
		return
	}

	// 2. AutoSettle accept correlates prior dag_reflex predictions as "none" (no topology edit needed).
	if sig.autoSettle && (sig.allReviewed || sig.fastRejectReady) && !sig.anyBlockingDissent && !sig.isSpecDefect {
		for _, rx := range st.dagReflexes[tk] {
			if rx.finalized {
				continue
			}
			rx.finalized = true
			st.recordOutcome(rx.source, decisions.Outcome{
				DecisionID:     rx.decisionID,
				Hook:           decisions.HookDAGReflex,
				BaselineLabel:  rx.baselineLabel,
				ActualLabel:    "none",
				OutcomeSuccess: jevBoolPtr(true),
				Notes:          fmt.Sprintf("auto_settle_accept gen=%d witness=%s", sig.generation, sig.witness),
			})
		}
	}
}

func (st *jevHookState) handleBlackboardPut(e *BlackboardEntry, trafficSrc string) {
	if st.runner == nil || e == nil {
		return
	}
	if st.shouldSkipNonIsolatedBenchmark(e.SwarmID, "", trafficSrc) {
		return
	}
	low := strings.ToLower(e.Title + " " + e.Body)

	// dag_reflex (shadow-only) for blackboard hazard / contract topology edits.
	if e.Kind == BlackboardKindHazard || e.Kind == BlackboardKindContract {
		if st.mgr != nil {
			st.mgr.recordDecisionEligible(trafficSrc, decisions.HookDAGReflex, 1)
			if isNonLiveDecisionSource(trafficSrc) {
				st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookDAGReflex, 1)
			}
		}
		if e.Kind == BlackboardKindContract {
			for _, hx := range st.bbHazards[e.SwarmID] {
				if hx.finalized {
					continue
				}
				if hx.domain == "" || e.Domain == "" || hx.domain == e.Domain || hx.author == e.Author {
					hx.finalized = true
					st.recordOutcome(hx.source, decisions.Outcome{
						DecisionID:     hx.decisionID,
						Hook:           decisions.HookDAGReflex,
						BaselineLabel:  hx.baselineLabel,
						ActualLabel:    "none",
						OutcomeSuccess: jevBoolPtr(true),
						Notes:          fmt.Sprintf("resolved by blackboard contract %s without surgery", e.ID),
					})
				}
			}
		}

		reflexBase := "none"
		if e.Kind == BlackboardKindHazard && containsAny(low, "spec_defect", "missing prerequisite", "contract mismatch", "wrong dependency") {
			reflexBase = "rewire"
		}
		linkedTask := st.memberTasks[e.SwarmID+"|"+e.Author]
		resolvedTask, kahnDepth, ddpPrior, activeNodes, totalNodes, lineageDepth, swarmGoal := st.mgr.snapshotBlackboardDAGReflexContext(e.SwarmID, linkedTask, e.Author)
		reflexID := st.nextID(decisions.HookDAGReflex, e.SwarmID, e.ID)
		var bbBudget DAGComputeBudget
		if st.mgr != nil {
			bbBudget = st.mgr.DAGComputeBudget(context.Background())
		}
		reflexSpec := decisions.BuildDAGReflexPrompt(decisions.DAGReflexInput{
			RunID:                e.SwarmID,
			TriggerEvent:         "blackboard_" + e.Kind,
			SwarmGoal:            swarmGoal,
			NodeID:               e.ID,
			NodeName:             nonEmpty(resolvedTask, nonEmpty(e.Domain, e.Title)),
			Agent:                e.Author,
			OnFailure:            "blackboard_" + e.Kind,
			ErrorMessage:         fmt.Sprintf("[%s] %s: %s", e.Kind, e.Title, e.Body),
			PartialOutput:        e.EvidenceRef,
			Attempt:              1,
			ActiveNodes:          activeNodes,
			TotalNodes:           totalNodes,
			DAGDepth:             lineageDepth,
			KahnDepth:            kahnDepth,
			GraphDifficultyPrior: ddpPrior,
			AvailableCompute:     bbBudget.TotalAvailable,
			TargetParallelism:    bbBudget.TargetParallelism,
		})
		swarmID, taskName := e.SwarmID, resolvedTask
		st.submitWithAdvisory(trafficSrc, reflexSpec, decisions.ShadowMeta{
			DecisionID:    reflexID,
			SwarmID:       swarmID,
			TaskName:      taskName,
			RunID:         swarmID,
			NodeID:        e.ID,
			BaselineLabel: reflexBase,
		}, func(res decisions.SyncDecisionResult, source string) {
			st.handleDAGReflexAdvisory(swarmID, taskName, trafficSrc, 1, res, source)
		})
		entry := &jevDAGReflexEntry{
			decisionID:    reflexID,
			baselineLabel: reflexBase,
			domain:        e.Domain,
			author:        e.Author,
			source:        trafficSrc,
		}
		if e.Kind == BlackboardKindHazard {
			st.bbHazards[e.SwarmID] = append(st.bbHazards[e.SwarmID], entry)
		}
		if resolvedTask != "" {
			tk := jevTaskKey{swarmID: e.SwarmID, taskName: resolvedTask}
			st.dagReflexes[tk] = append(st.dagReflexes[tk], entry)
		}
	}
}
