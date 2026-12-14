package swarm

import (
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/coordinator"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ---------------------------------------------------------------------------
// Single-Goroutine FIFO Handlers (all map accesses are race-free & off-lock)
// ---------------------------------------------------------------------------

func (st *jevHookState) handleInitSwarm(p *jevInitSwarmPayload, trafficSrc string) {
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
	if st.runner == nil {
		return
	}
	if st.mgr != nil {
		st.mgr.recordDecisionEligible(trafficSrc, decisions.HookPlanLint, 1)
		if isNonLiveDecisionSource(trafficSrc) {
			st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookPlanLint, 1)
		}
	}
	decID := st.nextID(decisions.HookPlanLint, p.swarmID, "init")
	spec := decisions.BuildPlanLintPrompt(decisions.PlanLintInput{
		PipelineName:       nonEmpty(p.title, p.swarmID),
		Description:        p.goalPurpose,
		PermissionPolicy:   p.permissionPolicy,
		Summary:            fmt.Sprintf("init_swarm id=%s depth=%d parent=%s auto_settle=%t annealing=%s auto_depth_decay=%t", p.swarmID, p.depth, p.parentSwarmID, p.autoSettle, p.annealingMode, p.autoDepthDecay),
		CoordinatorEnabled: true,
		NodeCount:          p.nodeCount,
		GateCount:          p.gateCount,
	})
	baseSound := strings.TrimSpace(p.goalPurpose) != ""
	baseLbl := "true"
	if !baseSound {
		baseLbl = "false"
	}
	st.submitShadowPrompt(trafficSrc, spec, decisions.ShadowMeta{
		DecisionID:    decID,
		SwarmID:       p.swarmID,
		RunID:         p.swarmID,
		BaselineLabel: baseLbl,
		BaselineBool:  jevBoolPtr(baseSound),
	})
	st.swarmPlans[p.swarmID] = append(st.swarmPlans[p.swarmID], &jevPlanLintEntry{
		decisionID: decID,
		swarmID:    p.swarmID,
		source:     trafficSrc,
	})
}

func (st *jevHookState) handleCreateTasks(p *jevCreateTasksPayload, trafficSrc string) {
	if st.runner == nil {
		return
	}
	bctx := p.ctx

	// If tasks are being added mid-flight to an already-active swarm, correlate earlier open plan_lint
	// and dag_reflex entries (organic follow-up task appended after prior work reports/hazards).
	if bctx.midFlight {
		note := fmt.Sprintf("mid_flight_task_creation(+%d tasks)", len(p.tasks))
		st.markSwarmPlanMutated(bctx.swarmID, note)
		st.correlateOpenDAGReflexSwarm(bctx.swarmID, "add_followup", true, note)
	}

	// 1. plan_lint for the newly declared task batch.
	var summaryLines []string
	pendingSet := make(map[string]bool, len(p.tasks))
	var warnNotes []string
	if bctx.midFlight {
		warnNotes = append(warnNotes, "mid_flight_task_creation")
	}
	if bctx.permissionPolicy == schema.PermissionPolicyYOLO {
		warnNotes = append(warnNotes, "permission_policy=yolo")
	}
	for _, t := range p.tasks {
		pendingSet[t.name] = true
		if len(t.ownedPaths) > 0 && t.witnessCount == 0 {
			warnNotes = append(warnNotes, fmt.Sprintf("task %s mutates %d paths with default witnesses", t.name, len(t.ownedPaths)))
		}
		summaryLines = append(summaryLines, fmt.Sprintf("- %s (agent=%s ro=%t tier=%s deps=%d): %s",
			t.name, t.requiredAgent, t.readOnly, nonEmpty(t.explicitCostTier, nonEmpty(t.suggestedCostTier, "auto")), t.depCount, truncateText(t.purpose, 140)))
	}
	if st.mgr != nil {
		st.mgr.recordDecisionEligible(trafficSrc, decisions.HookPlanLint, 1)
		if isNonLiveDecisionSource(trafficSrc) {
			st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookPlanLint, 1)
		}
	}
	lintID := st.nextID(decisions.HookPlanLint, bctx.swarmID, "tasks")
	lintSpec := decisions.BuildPlanLintPrompt(decisions.PlanLintInput{
		PipelineName:       nonEmpty(bctx.title, bctx.swarmID),
		Description:        bctx.goalPurpose,
		PermissionPolicy:   bctx.permissionPolicy,
		Warnings:           strings.Join(warnNotes, "; "),
		Summary:            strings.Join(summaryLines, "\n"),
		CoordinatorEnabled: true,
		NodeCount:          bctx.totalTasksAfter,
		GateCount:          bctx.gateCount,
	})
	firstTask := p.tasks[0].name
	st.submitShadowPrompt(trafficSrc, lintSpec, decisions.ShadowMeta{
		DecisionID:    lintID,
		SwarmID:       bctx.swarmID,
		TaskName:      firstTask,
		RunID:         bctx.swarmID,
		BaselineLabel: "true",
		BaselineBool:  jevBoolPtr(true),
	})
	st.batchPlans[bctx.swarmID] = append(st.batchPlans[bctx.swarmID], &jevBatchPlanEntry{
		decisionID: lintID,
		swarmID:    bctx.swarmID,
		source:     trafficSrc,
		pending:    pendingSet,
	})

	// 2. cost_router for each created task, factoring SuggestAutoTaskCostTier & annealing boundaries.
	for _, t := range p.tasks {
		if st.mgr != nil {
			st.mgr.recordDecisionEligible(trafficSrc, decisions.HookCostRouter, 1)
			if isNonLiveDecisionSource(trafficSrc) {
				st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookCostRouter, 1)
			}
		}
		tier, clamped := resolveJevBaselineCostTier(t, bctx.maxCostTierRank)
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
		st.costRouters[jevTaskKey{swarmID: bctx.swarmID, taskName: t.name}] = &jevCostRouterEntry{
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
		reflexSpec := decisions.BuildDAGReflexPrompt(decisions.DAGReflexInput{
			RunID:              sig.swarmID,
			TriggerEvent:       trigger,
			SwarmGoal:          sig.swarmGoal,
			NodeID:             sig.taskName,
			NodeName:           sig.taskName,
			Agent:              sig.caller,
			Model:              sig.memberModel,
			OnFailure:          fmt.Sprintf("auto_settle=%t", sig.autoSettle),
			TaskSummary:        sig.taskPurpose,
			SiblingSummary:     sig.siblingSummary,
			ErrorMessage:       detail,
			PartialOutput:      sig.contentExcerpt,
			BudgetRemainingPct: budgetRemPct,
			Attempt:            int(max(1, sig.generation)),
			MaxRetries:         2,
			DownstreamCount:    sig.downstreamCount,
			ActiveNodes:        sig.activeNodes,
			TotalNodes:         sig.tasksTotal,
			DAGDepth:           sig.depth,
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
	if st.runner == nil {
		return
	}
	tk := jevTaskKey{swarmID: sig.swarmID, taskName: sig.taskName}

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
	low := strings.ToLower(e.Title + " " + e.Body)

	// 1. wake_router for hazard / contract / interface_reservation.
	if st.mgr != nil {
		st.mgr.recordDecisionEligible(trafficSrc, decisions.HookWakeRouter, 1)
		if isNonLiveDecisionSource(trafficSrc) {
			st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookWakeRouter, 1)
		}
	}
	wakeBaseline := "normal"
	switch e.Kind {
	case BlackboardKindHazard:
		wakeBaseline = "urgent"
	case BlackboardKindContract:
		if containsAny(low, "urgent", "breaking", "blocker", "critical") {
			wakeBaseline = "urgent"
		}
	case BlackboardKindInterfaceReservation:
		wakeBaseline = "normal"
	}
	siblingBurst := len(st.wakeRouters[e.SwarmID])
	wakeID := st.nextID(decisions.HookWakeRouter, e.SwarmID, e.Kind)
	wakeSpec := decisions.BuildWakeRouterPrompt(decisions.WakeRouterInput{
		SwarmID:       e.SwarmID,
		MemberName:    e.Author,
		Reason:        fmt.Sprintf("blackboard %s (domain=%s): %s", e.Kind, e.Domain, e.Title),
		ActionPrompt:  e.Body,
		Context:       fmt.Sprintf("id=%s domain=%s status=%s files=%s ref=%s", e.ID, e.Domain, e.Status, strings.Join(e.Files, ","), e.EvidenceRef),
		PendingSeq:    e.Seq,
		SiblingCount:  siblingBurst,
		HasCommitment: true,
	})
	st.submitShadowPrompt(trafficSrc, wakeSpec, decisions.ShadowMeta{
		DecisionID:    wakeID,
		SwarmID:       e.SwarmID,
		RunID:         e.SwarmID,
		NodeID:        e.ID,
		BaselineLabel: wakeBaseline,
	})
	st.wakeRouters[e.SwarmID] = append(st.wakeRouters[e.SwarmID], &jevWakeEntry{
		id:         e.ID,
		decisionID: wakeID,
		kind:       e.Kind,
		domain:     e.Domain,
		author:     e.Author,
		baseline:   wakeBaseline,
		source:     trafficSrc,
	})

	// 2. dag_reflex for blackboard hazard / contract topology edits.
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
		reflexID := st.nextID(decisions.HookDAGReflex, e.SwarmID, e.ID)
		reflexSpec := decisions.BuildDAGReflexPrompt(decisions.DAGReflexInput{
			RunID:         e.SwarmID,
			TriggerEvent:  "blackboard_" + e.Kind,
			NodeID:        e.ID,
			NodeName:      nonEmpty(linkedTask, nonEmpty(e.Domain, e.Title)),
			Agent:         e.Author,
			OnFailure:     "blackboard_" + e.Kind,
			ErrorMessage:  fmt.Sprintf("[%s] %s: %s", e.Kind, e.Title, e.Body),
			PartialOutput: e.EvidenceRef,
			Attempt:       1,
		})
		swarmID, taskName := e.SwarmID, linkedTask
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
		if linkedTask != "" {
			tk := jevTaskKey{swarmID: e.SwarmID, taskName: linkedTask}
			st.dagReflexes[tk] = append(st.dagReflexes[tk], entry)
		}
	}
}

func (st *jevHookState) handleAskQuestion(p *jevAskQuestionPayload, trafficSrc string) {
	if st.runner == nil {
		return
	}
	for idx, q := range p.questions {
		if st.mgr != nil {
			st.mgr.recordDecisionEligible(trafficSrc, decisions.HookAskQuestion, 1)
			if isNonLiveDecisionSource(trafficSrc) {
				st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookAskQuestion, 1)
			}
		}
		opts := make([]decisions.AskQuestionOption, 0, len(q.Options))
		rawCriteria := make(map[string]string, len(q.Options))
		rawOrder := make([]string, 0, len(q.Options))
		for _, o := range q.Options {
			opts = append(opts, decisions.AskQuestionOption{
				ID:    o.ID,
				Label: o.Text,
			})
			id := strings.TrimSpace(o.ID)
			if id == "" {
				id = strings.TrimSpace(o.Text)
			}
			if id != "" {
				if _, ok := rawCriteria[id]; !ok {
					rawCriteria[id] = nonEmpty(strings.TrimSpace(o.Text), id)
					rawOrder = append(rawOrder, id)
				}
			}
		}

		taskName := nonEmpty(p.taskName, st.memberTasks[p.swarmID+"|"+p.memberName])
		baseline := resolveAskQuestionBaseline(q, rawCriteria, rawOrder, p.source)
		itemTag := fmt.Sprintf("%s-q%d", p.memberName, idx)
		decID := st.nextID(decisions.HookAskQuestion, p.swarmID, itemTag)
		spec := decisions.BuildAskQuestionPrompt(decisions.AskQuestionInput{
			PipelineName:       p.pipelineName,
			PipelineGoal:       p.pipelineGoal,
			NodeID:             nonEmpty(taskName, p.memberName),
			NodeName:           nonEmpty(taskName, p.memberName),
			NodeGoal:           nonEmpty(p.taskGoal, p.pipelineGoal),
			AcceptanceCriteria: p.acceptanceCriteria,
			QuestionPrompt:     q.Question,
			Options:            opts,
		})
		st.submitShadowPrompt(trafficSrc, spec, decisions.ShadowMeta{
			DecisionID:    decID,
			SwarmID:       p.swarmID,
			TaskName:      taskName,
			RunID:         p.conversationID,
			NodeID:        p.memberName,
			BaselineLabel: baseline,
		})
		// Immediate live ground-truth correlation from watchdog resolution.
		st.recordOutcome(trafficSrc, decisions.Outcome{
			DecisionID:     decID,
			Hook:           decisions.HookAskQuestion,
			BaselineLabel:  baseline,
			ActualLabel:    baseline,
			OutcomeSuccess: jevBoolPtr(p.source != "deterministic_fallback"),
			Notes:          fmt.Sprintf("live source=%s member=%s", p.source, p.memberName),
		})
	}
}

func resolveAskQuestionBaseline(q lsclient.AskQuestionEntry, rawCriteria map[string]string, rawOrder []string, source string) string {
	if len(rawCriteria) >= 2 {
		_, _, rev := decisions.SanitizeChoiceCriteria(rawCriteria, rawOrder)
		origToSan := make(map[string]string, len(rev))
		for san, orig := range rev {
			origToSan[orig] = san
		}
		for _, sel := range q.SelectedOptionIDs {
			sel = strings.TrimSpace(sel)
			if san, ok := origToSan[sel]; ok {
				return san
			}
			if sel != "" {
				return decisions.SanitizeOptionID(sel)
			}
		}
		if strings.TrimSpace(q.WriteInResponse) != "" {
			return "none_of_the_above"
		}
		return decisions.SanitizeOptionID(rawOrder[0])
	}
	low := strings.ToLower(strings.TrimSpace(q.WriteInResponse))
	switch {
	case containsAny(low, "escalate_human", "ask human", "requires human", "manual approval"):
		return "escalate_human"
	case source == "supervisor_coord_retry" || containsAny(low, "conservative", "safe", "reversible"):
		return "use_conservative_safe"
	case containsAny(low, "clarif", "acceptance criteria", "constraint"):
		return "clarify_with_goal_context"
	default:
		return "proceed_default"
	}
}

func (st *jevHookState) handlePermEval(p *jevPermEvalPayload, trafficSrc string) {
	if st.runner == nil {
		return
	}
	if st.mgr != nil {
		st.mgr.recordDecisionEligible(trafficSrc, decisions.HookPermTriage, 1)
		if isNonLiveDecisionSource(trafficSrc) {
			st.mgr.recordDecisionIsolated(trafficSrc, decisions.HookPermTriage, 1)
		}
	}
	baseline := permDecisionLabel(p.decision)
	decID := st.nextID(decisions.HookPermTriage, p.swarmID, p.memberName)
	spec := decisions.BuildPermTriagePrompt(decisions.PermTriageInput{
		Policy:                p.policy,
		NodeID:                p.memberName,
		ConversationID:        p.conversationID,
		ToolName:              p.toolName,
		Command:               p.command,
		ActionSummary:         p.actionSummary,
		PermissionSpecSummary: p.specSummary,
	})
	st.submitShadowPrompt(trafficSrc, spec, decisions.ShadowMeta{
		DecisionID:    decID,
		SwarmID:       p.swarmID,
		TaskName:      st.memberTasks[p.swarmID+"|"+p.memberName],
		RunID:         p.conversationID,
		NodeID:        p.memberName,
		BaselineLabel: baseline,
	})
	if p.pendingManual {
		st.pendingPerms[p.swarmID+"|"+p.stepKey] = &jevPermEntry{
			decisionID: decID,
			baseline:   baseline,
			source:     trafficSrc,
		}
		return
	}
	st.recordOutcome(trafficSrc, decisions.Outcome{
		DecisionID:     decID,
		Hook:           decisions.HookPermTriage,
		BaselineLabel:  baseline,
		ActualLabel:    baseline,
		OutcomeSuccess: jevBoolPtr(p.handledOK),
		Notes:          fmt.Sprintf("policy=%s reason=%s", p.policy, truncateText(p.decision.Reason, 160)),
	})
}

func permDecisionLabel(dec coordinator.PermissionDecision) string {
	if !dec.Allow {
		return "deny"
	}
	if strings.Contains(strings.ToUpper(dec.Scope), "CONVERSATION") {
		return "allow_conversation"
	}
	return "allow_once"
}
