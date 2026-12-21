package swarm

import (
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/coordinator"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/views"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ---------------------------------------------------------------------------
// Manager / liveSwarm Hook Entry Points (called outside ls.mu/w.mu, or lock-free enqueue)
// ---------------------------------------------------------------------------

func isBenchmarkJevEnv() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv("NECTERE_JEV_SOURCE")), "benchmark")
}

func isBenchmarkSoakTitle(title string) bool {
	return strings.HasPrefix(strings.TrimSpace(title), "[BENCHMARK-SOAK]")
}

func (m *Manager) isBenchmarkSwarm(swarmID string) bool {
	sid := strings.TrimSpace(swarmID)
	if m == nil || sid == "" {
		return false
	}
	m.mu.RLock()
	ls := m.swarms[sid]
	m.mu.RUnlock()
	if ls == nil {
		return false
	}
	ls.mu.RLock()
	hydrated := ls.aggregate.Hydrated()
	var title string
	if hydrated {
		title = ls.aggregate.Title()
	}
	ls.mu.RUnlock()
	if hydrated && isBenchmarkSoakTitle(title) {
		m.cacheDetectedSwarmSource(sid, DecisionTrafficSourceStress)
		return true
	}
	return false
}

func (m *Manager) resolveJevTargetStateOrBenchmarkLocked(ls *liveSwarm) (*jevHookState, string) {
	if ls != nil && ls.aggregate.Hydrated() && (isBenchmarkJevEnv() || isBenchmarkSoakTitle(ls.aggregate.Title())) {
		m.cacheDetectedSwarmSource(ls.aggregate.SwarmID(), DecisionTrafficSourceStress)
		_, isoJev := m.snapshotIsolatedDecisions()
		return isoJev, DecisionTrafficSourceStress
	}
	if isBenchmarkJevEnv() {
		_, isoJev := m.snapshotIsolatedDecisions()
		return isoJev, DecisionTrafficSourceStress
	}
	return m.resolveJevTargetStateLocked(ls)
}

func (m *Manager) resolveJevTargetStateOrBenchmark(ctx DecisionTrafficContext) (*jevHookState, string) {
	if isBenchmarkJevEnv() || isBenchmarkSoakTitle(ctx.Title) {
		if sid := strings.TrimSpace(ctx.SwarmID); sid != "" {
			m.cacheDetectedSwarmSource(sid, DecisionTrafficSourceStress)
		}
		_, isoJev := m.snapshotIsolatedDecisions()
		return isoJev, DecisionTrafficSourceStress
	}
	target, src := m.resolveJevTargetState(ctx)
	if !isNonLiveDecisionSource(src) && m.isBenchmarkSwarm(ctx.SwarmID) {
		_, isoJev := m.snapshotIsolatedDecisions()
		return isoJev, DecisionTrafficSourceStress
	}
	return target, src
}

func (m *Manager) jevOnInitSwarm(snap *SwarmSnapshot) {
	if m == nil || snap == nil {
		return
	}
	if (isBenchmarkJevEnv() || isBenchmarkSoakTitle(snap.Title)) && strings.TrimSpace(snap.SwarmID) != "" {
		m.cacheDetectedSwarmSource(snap.SwarmID, DecisionTrafficSourceStress)
	}
	if !m.hasAnyJevHookState() {
		return
	}
	target, src := m.resolveJevTargetStateOrBenchmark(DecisionTrafficContext{
		SwarmID:     snap.SwarmID,
		Title:       snap.Title,
		GoalPurpose: snap.GoalPurpose,
		TaskCount:   len(snap.Tasks),
	})
	if target == nil {
		if isNonLiveDecisionSource(src) && m.jevState.Load() != nil {
			m.recordDecisionEligible(src, decisions.HookPlanLint, 1)
			m.recordDecisionIsolated(src, decisions.HookPlanLint, 1)
		}
		return
	}
	var parentSwarmID, parentTaskName string
	var depth int
	if snap.Lineage != nil {
		parentSwarmID = snap.Lineage.ParentSwarmID
		parentTaskName = snap.Lineage.ParentTaskName
		depth = snap.Lineage.Depth
	}
	target.enqueue(jevAsyncEvent{
		kind:          jevEvInitSwarm,
		trafficSource: src,
		initSwarm: &jevInitSwarmPayload{
			swarmID:          snap.SwarmID,
			title:            snap.Title,
			goalPurpose:      snap.GoalPurpose,
			permissionPolicy: snap.PermissionPolicy,
			annealingMode:    snap.AnnealingMode,
			parentSwarmID:    parentSwarmID,
			parentTaskName:   parentTaskName,
			depth:            depth,
			nodeCount:        len(snap.Tasks),
			gateCount:        len(snap.Accords),
			autoSettle:       snap.AutoSettle,
			autoDepthDecay:   snap.AutoDepthDecay,
		},
	})
}

// snapshotJevBatchContextLocked captures CreateTasksBatch plan & annealing metadata under ls.mu.
func (m *Manager) snapshotJevBatchContextLocked(ls *liveSwarm, caller string, addedCount int) *jevBatchContext {
	if ls == nil || m == nil || !m.hasAnyJevHookState() || !ls.aggregate.Hydrated() {
		return nil
	}
	taskOrder := ls.aggregate.TaskOrder()
	totalAfter := len(taskOrder)
	totalBefore := totalAfter - addedCount
	if totalBefore < 0 {
		totalBefore = 0
	}
	midFlight := false
	allDeps := make(map[string][]string, len(taskOrder))
	var existingActive []jevPlanTaskScope
	for i, tn := range taskOrder {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if len(t.PendingDeps) > 0 {
			deps := make([]string, 0, len(t.PendingDeps))
			for _, d := range t.PendingDeps {
				if d.TaskName != "" {
					deps = append(deps, d.TaskName)
				}
			}
			if len(deps) > 0 {
				allDeps[t.Name] = deps
			}
		}
		if i < totalBefore {
			if !midFlight && ((t.Status != TaskStatusUnclaimed && t.Status != TaskStatusWaitingDeps && t.Status != TaskStatusWaitingGate) || t.ClaimedAt != nil || t.Generation > 1) {
				midFlight = true
			}
			if !jevIsTerminalTaskStatus(t.Status) && !t.ReadOnly && len(t.OwnedPaths) > 0 {
				existingActive = append(existingActive, jevPlanTaskScope{
					name:       t.Name,
					ownedPaths: slices.Clone(t.OwnedPaths),
				})
			}
		}
	}
	src := m.classifySwarmDecisionTrafficLocked(ls)
	if isBenchmarkJevEnv() || isBenchmarkSoakTitle(ls.aggregate.Title()) {
		m.cacheDetectedSwarmSource(ls.aggregate.SwarmID(), DecisionTrafficSourceStress)
		src = DecisionTrafficSourceStress
	}
	return &jevBatchContext{
		swarmID:          ls.aggregate.SwarmID(),
		title:            ls.aggregate.Title(),
		goalPurpose:      ls.aggregate.GoalPurpose(),
		permissionPolicy: ls.aggregate.PermissionPolicy(),
		annealingMode:    ls.aggregate.AnnealingMode(),
		caller:           caller,
		trafficSource:    src,
		existingActive:   existingActive,
		allDeps:          allDeps,
		depth:            ls.depth,
		maxCostTierRank:  ls.maxCostTierRankLocked(),
		totalTasksBefore: totalBefore,
		totalTasksAfter:  totalAfter,
		gateCount:        len(ls.aggregate.Accords().Order()),
		autoSettle:       ls.aggregate.AutoSettle(),
		autoDepthDecay:   ls.aggregate.AutoDepthDecay(),
		midFlight:        midFlight,
	}
}

// CanJevRouteCostTier reports whether active synchronous cost_router evaluation is
// ready to classify untagged tasks for swarmID without stalling on a slow transport
// or colliding with an active/ab dynamic tapering start-router.
func (m *Manager) CanJevRouteCostTier(swarmID string) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	ls := m.swarms[swarmID]
	m.mu.RUnlock()
	if ls == nil {
		return false
	}
	ls.mu.Lock()
	hydrated := ls.aggregate.Hydrated()
	var title string
	if hydrated {
		title = ls.aggregate.Title()
	}
	ls.mu.Unlock()
	if !hydrated {
		return false
	}
	var trafficSrc string
	if isBenchmarkJevEnv() || isBenchmarkSoakTitle(title) {
		m.cacheDetectedSwarmSource(swarmID, DecisionTrafficSourceStress)
		trafficSrc = DecisionTrafficSourceStress
	} else {
		trafficSrc = m.SwarmDecisionSource(swarmID)
	}
	var runner *decisions.ShadowRunner
	if isNonLiveDecisionSource(trafficSrc) {
		runner = m.IsolatedDecisionsRunner()
	} else {
		runner = m.jevRunner.Load()
	}
	if mode := decisions.CogitamusCostMode(); mode != "" {
		if mode != "1" || m.costRouterSuppressedByTaper(swarmID) {
			return false
		}
		if !isNonLiveDecisionSource(trafficSrc) {
			if live := m.DecisionsRunner(); live != nil {
				runner = live
			}
			if runner == nil {
				return true
			}
		}
		return runner != nil && runner.IsHookActive(decisions.HookCostRouter)
	}
	if runner == nil || !runner.IsHookActive(decisions.HookCostRouter) {
		return false
	}
	if !runner.IsFastTransport() && !runner.HasFallbackDecider() {
		return false
	}
	return !m.costRouterSuppressedByTaper(swarmID)
}

func (m *Manager) jevOnCreateTasksBatch(bctx *jevBatchContext, tasks []*TaskRecord, costs []taskCostEvaluation) {
	if m == nil || bctx == nil || len(tasks) == 0 {
		return
	}
	src := normalizeDecisionTrafficSource(bctx.trafficSource)
	if isBenchmarkJevEnv() || isBenchmarkSoakTitle(bctx.title) || (!isNonLiveDecisionSource(src) && m.isBenchmarkSwarm(bctx.swarmID)) {
		if bctx.swarmID != "" {
			m.cacheDetectedSwarmSource(bctx.swarmID, DecisionTrafficSourceStress)
		}
		src = DecisionTrafficSourceStress
	}
	var target *jevHookState
	if isNonLiveDecisionSource(src) {
		_, isoJev := m.snapshotIsolatedDecisions()
		target = isoJev
	} else {
		target = m.jevState.Load()
	}
	if target == nil {
		if isNonLiveDecisionSource(src) && m.jevState.Load() != nil {
			m.recordDecisionEligible(src, decisions.HookPlanLint, 1)
			m.recordDecisionIsolated(src, decisions.HookPlanLint, 1)
			var uncounted uint64
			for i, rec := range tasks {
				if rec != nil && (i >= len(costs) || costs[i].source != src) {
					uncounted++
				}
			}
			m.recordDecisionEligible(src, decisions.HookCostRouter, uncounted)
			m.recordDecisionIsolated(src, decisions.HookCostRouter, uncounted)
		}
		return
	}
	items := make([]jevTaskCreateItem, 0, len(tasks))
	for i, rec := range tasks {
		if rec == nil {
			continue
		}
		item := jevTaskCreateItem{
			name:              rec.Name,
			purpose:           rec.Purpose,
			acceptance:        rec.AcceptanceCriteria,
			requiredAgent:     rec.RequiredAgent,
			dissentPolicy:     rec.DissentPolicy,
			explicitCostTier:  NormalizeCostTier(rec.CostTier),
			suggestedCostTier: SuggestAutoTaskCostTier(rec.Name, rec.Purpose, rec.ReadOnly),
			ownedPaths:        slices.Clone(rec.OwnedPaths),
			depCount:          len(rec.PendingDeps),
			gateDepCount:      len(rec.GateDeps),
			witnessCount:      len(rec.RequiredWitnesses),
			heavyCompute:      rec.HeavyCompute,
			readOnly:          rec.ReadOnly,
		}
		if i < len(costs) && costs[i].runner == target.runner && costs[i].source == src {
			item.costDecisionID = costs[i].decisionID
			item.costBaseline = costs[i].baseline
		}
		items = append(items, item)
	}
	if len(items) == 0 {
		return
	}
	target.enqueue(jevAsyncEvent{
		kind:          jevEvCreateTasks,
		trafficSource: src,
		createTasks: &jevCreateTasksPayload{
			ctx:   *bctx,
			tasks: items,
		},
	})
}

// snapshotJevReportSignalLocked captures ReportWork context right before ls.mu.Unlock().
func (m *Manager) snapshotJevReportSignalLocked(ls *liveSwarm, rec *TaskRecord, caller string, workOutcome nex.WorkOutcome, rawContent string) *jevReportSignal {
	if ls == nil || m == nil || !m.hasAnyJevHookState() || !ls.aggregate.Hydrated() || rec == nil {
		return nil
	}
	target, src := m.resolveJevTargetStateOrBenchmarkLocked(ls)
	if target == nil {
		if isNonLiveDecisionSource(src) && m.jevState.Load() != nil {
			m.recordDecisionEligible(src, decisions.HookDAGReflex, 1)
			m.recordDecisionIsolated(src, decisions.HookDAGReflex, 1)
			isChildSwarm := ls.depth > 0 && ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().ParentSwarmID != ""
			hasSpecOrStream := rec.SpeculativeGroup != "" || rec.StreamingChunks > 0
			hasChildDelegation := rec.DelegatedChildSwarmID != "" || len(rec.ChildSwarmIDs) > 0
			if isChildSwarm || hasSpecOrStream || hasChildDelegation {
				m.recordDecisionEligible(src, decisions.HookBranchPrune, 1)
				m.recordDecisionIsolated(src, decisions.HookBranchPrune, 1)
			}
		}
		return nil
	}
	memberModel := ""
	if mem := ls.aggregate.Member(caller); mem != nil {
		memberModel = nonEmpty(mem.ModelLabel, mem.ModelEnum)
	}
	taskOrder := ls.aggregate.TaskOrder()
	tasks := ls.aggregate.Tasks()
	downstreamCount := 0
	for _, tn := range taskOrder {
		if ot := tasks[tn]; ot != nil && ot.Name != rec.Name {
			for _, d := range ot.PendingDeps {
				if d.TaskName == rec.Name {
					downstreamCount++
					break
				}
			}
		}
	}
	tasksDone := 0
	activeNodes := 0
	tasksTotal := len(taskOrder)
	var siblingNames []string
	for _, tn := range taskOrder {
		ot := tasks[tn]
		if ot == nil {
			continue
		}
		if ot.Status == TaskStatusAccepted || ot.Status == TaskStatusReported || ot.Status == TaskStatusReviewed {
			tasksDone++
		} else if ot.Status == TaskStatusActive {
			activeNodes++
		}
		if ot.Name != rec.Name && len(siblingNames) < 12 {
			siblingNames = append(siblingNames, fmt.Sprintf("%s(%s)", ot.Name, ot.Status))
		}
	}
	var parentSwarmID, parentTaskName string
	if lin := ls.aggregate.Lineage(); lin != nil {
		parentSwarmID = lin.ParentSwarmID
		parentTaskName = lin.ParentTaskName
	}
	var tokensSpent, budgetLimit uint64
	if bud := ls.aggregate.Budget(); bud != nil {
		tokensSpent = bud.UsedTokens
		budgetLimit = bud.MaxTokens
	}
	snap := ls.snapshotLocked()
	kahnDepth := ComputeDAGTopology(snap, nil).DAGDepth
	return &jevReportSignal{
		swarmID:               ls.aggregate.SwarmID(),
		taskName:              rec.Name,
		taskPurpose:           truncateText(rec.Purpose, 600),
		siblingSummary:        strings.Join(siblingNames, ", "),
		caller:                caller,
		memberModel:           memberModel,
		workOutcome:           workOutcome,
		summary:               rec.ReportSummary,
		contentExcerpt:        truncateText(rawContent, 1000),
		delegatedChildSwarmID: rec.DelegatedChildSwarmID,
		childSwarmIDs:         slices.Clone(rec.ChildSwarmIDs),
		parentSwarmID:         parentSwarmID,
		parentTaskName:        parentTaskName,
		swarmGoal:             ls.aggregate.GoalPurpose(),
		speculativeGroup:      rec.SpeculativeGroup,
		speculativeAttemptID:  rec.SpeculativeAttemptID,
		trafficSource:         src,
		createdAt:             ls.aggregate.CreatedAt(),
		generation:            rec.Generation,
		tokensSpent:           tokensSpent,
		budgetLimitTokens:     budgetLimit,
		downstreamCount:       downstreamCount,
		streamingChunks:       rec.StreamingChunks,
		depth:                 ls.depth,
		kahnDepth:             kahnDepth,
		graphDifficultyPrior:  rec.GraphDifficultyPrior,
		activeNodes:           activeNodes,
		tasksDone:             tasksDone,
		tasksTotal:            tasksTotal,
		autoSettle:            ls.aggregate.AutoSettle(),
		autoEscalate:          ls.aggregate.AutoEscalate(),
		speculativeWinner:     rec.SpeculativeWinner,
	}
}

func (m *Manager) jevOnReportWork(sig *jevReportSignal) {
	if m == nil || sig == nil {
		return
	}
	src := normalizeDecisionTrafficSource(sig.trafficSource)
	if isBenchmarkJevEnv() || (!isNonLiveDecisionSource(src) && m.isBenchmarkSwarm(sig.swarmID)) {
		if sig.swarmID != "" {
			m.cacheDetectedSwarmSource(sig.swarmID, DecisionTrafficSourceStress)
		}
		src = DecisionTrafficSourceStress
	}
	var target *jevHookState
	if isNonLiveDecisionSource(src) {
		_, isoJev := m.snapshotIsolatedDecisions()
		target = isoJev
	} else {
		target = m.jevState.Load()
	}
	if target == nil {
		return
	}
	target.enqueue(jevAsyncEvent{
		kind:          jevEvReportWork,
		trafficSource: src,
		report:        sig,
	})
}

// jevEnqueueWitnessSignalLocked snapshots dissent_triage / AutoSettle-accept inside
// witnessReviewLocked BEFORE AutoRework/resolveTaskLocked/rework_exhausted executes
// and enqueues lock-free to the async Jev worker so FIFO order precedes resolution.
func (m *Manager) jevEnqueueWitnessSignalLocked(
	ls *liveSwarm,
	rec *TaskRecord,
	caller string,
	req WitnessReviewRequest,
	revRec ReviewRecord,
	effectiveDissent, isBlockPolicy, anyBlockingDissent, allReviewed, fastRejectReady, reworkExhausted bool,
) {
	if ls == nil || m == nil || !m.hasAnyJevHookState() || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	wantDissent := effectiveDissent && isBlockPolicy && m.hasAnyJevHookState()
	wantAutoAccept := ls.aggregate.AutoSettle() && (allReviewed || fastRejectReady) && !anyBlockingDissent && rec.ReportOutcome != nex.WorkSpecDefect
	if !wantDissent && !wantAutoAccept && !reworkExhausted {
		return
	}
	target, src := m.resolveJevTargetStateOrBenchmarkLocked(ls)
	if target == nil {
		if wantDissent && isNonLiveDecisionSource(src) && m.jevState.Load() != nil {
			m.recordDecisionEligible(src, decisions.HookDissentTriage, 1)
			m.recordDecisionIsolated(src, decisions.HookDissentTriage, 1)
		}
		return
	}
	maxRework := ls.aggregate.MaxAutoRework()
	if maxRework <= 0 {
		maxRework = 2
	}
	sig := jevWitnessSignal{
		swarmID:             ls.aggregate.SwarmID(),
		taskName:            rec.Name,
		witness:             caller,
		worker:              rec.Assignee,
		dissentPolicy:       rec.DissentPolicy,
		reviewSeverity:      string(revRec.ReviewSeverity),
		assessment:          req.Assessment,
		challengeAssessment: req.ChallengeAssessment,
		reportSummary:       rec.ReportSummary,
		reportOutcome:       rec.ReportOutcome,
		generation:          rec.Generation,
		maxAutoRework:       maxRework,
		effectiveDissent:    effectiveDissent,
		isBlockPolicy:       isBlockPolicy,
		anyBlockingDissent:  anyBlockingDissent,
		allReviewed:         allReviewed,
		fastRejectReady:     fastRejectReady,
		autoSettle:          ls.aggregate.AutoSettle(),
		autoEscalate:        ls.aggregate.AutoEscalate(),
		isSpecDefect:        rec.ReportOutcome == nex.WorkSpecDefect,
		reworkExhausted:     reworkExhausted,
	}
	target.enqueue(jevAsyncEvent{
		kind:          jevEvWitnessReview,
		trafficSource: src,
		witnesses:     []jevWitnessSignal{sig},
	})
}

func (m *Manager) snapshotBlackboardDAGReflexContext(swarmID, hintTask, author string) (resolvedTask string, kahnDepth, ddpPrior, activeNodes, totalNodes, lineageDepth int, swarmGoal string) {
	resolvedTask = hintTask
	if m == nil || swarmID == "" || m.closing.Load() {
		return resolvedTask, 0, 0, 0, 0, 0, ""
	}
	ls, err := m.getLiveRaw(swarmID)
	if err != nil || ls == nil {
		return resolvedTask, 0, 0, 0, 0, 0, ""
	}
	ls.mu.RLock()
	if !ls.aggregate.Hydrated() {
		ls.mu.RUnlock()
		return resolvedTask, 0, 0, 0, 0, 0, ""
	}
	snap := ls.snapshotLocked()
	lineageDepth = ls.depth
	ls.mu.RUnlock()
	if snap == nil {
		return resolvedTask, 0, 0, 0, 0, lineageDepth, ""
	}
	swarmGoal = snap.GoalPurpose
	resolvedTask, ddpPrior, activeNodes, totalNodes = views.ActiveTaskContext(snap, author, hintTask)
	kahnDepth = ComputeDAGTopology(snap, nil).DAGDepth
	return resolvedTask, kahnDepth, ddpPrior, activeNodes, totalNodes, lineageDepth, swarmGoal
}

func (m *Manager) jevOnBlackboardPut(entry BlackboardEntry) {
	if m == nil {
		return
	}
	if entry.Kind != BlackboardKindHazard && entry.Kind != BlackboardKindContract {
		return
	}
	if !m.hasAnyJevHookState() {
		return
	}
	target, src := m.resolveJevTargetStateOrBenchmark(DecisionTrafficContext{SwarmID: entry.SwarmID})
	if target == nil {
		if isNonLiveDecisionSource(src) && m.jevState.Load() != nil {
			m.recordDecisionEligible(src, decisions.HookDAGReflex, 1)
			m.recordDecisionIsolated(src, decisions.HookDAGReflex, 1)
		}
		return
	}
	cp := entry
	cp.Files = slices.Clone(entry.Files)
	target.enqueue(jevAsyncEvent{
		kind:          jevEvBlackboardPut,
		trafficSource: src,
		blackboard:    &cp,
	})
}

// jevOnAskQuestion is a no-op retained for prompt supervisor bridge compatibility; ask_question shadow hook was pruned.
func (m *Manager) jevOnAskQuestion(supervisedMember, lsclient.WaitingStep, []lsclient.AskQuestionEntry, string) {
}

// jevOnPermissionEval is a no-op retained for prompt supervisor bridge compatibility; perm_triage shadow hook was pruned.
func (m *Manager) jevOnPermissionEval(supervisedMember, lsclient.WaitingStep, coordinator.PermissionDecision, string, bool, bool) {
}

func (m *Manager) jevOnAttentionResolved(swarmID, eventID, kind, taskName string, _, hasGuidance bool) {
	if m == nil || swarmID == "" || eventID == "" || kind != EscalationKindReworkExhausted || taskName == "" || !m.hasAnyJevHookState() {
		return
	}
	target, src := m.resolveJevTargetStateOrBenchmark(DecisionTrafficContext{SwarmID: swarmID, TaskName: taskName})
	if target == nil {
		return
	}
	target.enqueue(jevAsyncEvent{
		kind:          jevEvAttentionResolved,
		trafficSource: src,
		attnResolved: &jevAttentionResolvedPayload{
			swarmID:     swarmID,
			kind:        kind,
			taskName:    taskName,
			hasGuidance: hasGuidance,
		},
	})
}

// jevEnqueueAttentionResolvedLocked enqueues a rework_exhausted JEV hook signal
// inside ls.mu without re-acquiring ls.mu (used when rework exhaustion settles autonomously).
func (m *Manager) jevEnqueueAttentionResolvedLocked(ls *liveSwarm, eventID, kind, taskName string, hasGuidance bool) {
	if m == nil || ls == nil || !ls.aggregate.Hydrated() || eventID == "" || kind != EscalationKindReworkExhausted || taskName == "" || !m.hasAnyJevHookState() {
		return
	}
	target, src := m.resolveJevTargetStateOrBenchmarkLocked(ls)
	if target == nil {
		return
	}
	target.enqueue(jevAsyncEvent{
		kind:          jevEvAttentionResolved,
		trafficSource: src,
		attnResolved: &jevAttentionResolvedPayload{
			swarmID:     ls.aggregate.SwarmID(),
			kind:        kind,
			taskName:    taskName,
			hasGuidance: hasGuidance,
		},
	})
}

// jevEnqueueTaskFinalizedLocked enqueues task finalization correlation inside ls.mu
// using ONLY an atomic load + non-blocking buffered channel send (zero lock acquisition).
func (m *Manager) jevEnqueueTaskFinalizedLocked(ls *liveSwarm, rec *TaskRecord, caller, outcome, disposition string, autoReclaim, autoSettled, reworkExhausted bool) {
	if ls == nil || m == nil || !m.hasAnyJevHookState() || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	target, src := m.resolveJevTargetStateOrBenchmarkLocked(ls)
	if target == nil {
		return
	}
	var assigneeModel string
	if rec.Assignee != "" {
		if am := ls.aggregate.Member(rec.Assignee); am != nil {
			assigneeModel = nonEmpty(am.ModelLabel, nonEmpty(am.ModelEnum, am.CostTier))
		}
	}
	target.enqueue(jevAsyncEvent{
		kind:          jevEvTaskFinalized,
		trafficSource: src,
		taskFinal: &jevTaskFinalizedPayload{
			swarmID:         ls.aggregate.SwarmID(),
			taskName:        rec.Name,
			caller:          caller,
			assignee:        rec.Assignee,
			assigneeModel:   assigneeModel,
			costTier:        rec.CostTier,
			outcome:         outcome,
			disposition:     disposition,
			reason:          rec.ResolutionReason,
			generation:      rec.Generation,
			autoReclaim:     autoReclaim,
			autoSettled:     autoSettled,
			reworkExhausted: reworkExhausted,
		},
	})
}

// jevEnqueueBypassedLocked enqueues newly bypassed task names inside ls.mu without taking extra locks.
func (m *Manager) jevEnqueueBypassedLocked(ls *liveSwarm, byTask string, bypassed []string) {
	if ls == nil || m == nil || !m.hasAnyJevHookState() || !ls.aggregate.Hydrated() || len(bypassed) == 0 {
		return
	}
	target, src := m.resolveJevTargetStateOrBenchmarkLocked(ls)
	if target == nil {
		return
	}
	target.enqueue(jevAsyncEvent{
		kind:          jevEvTaskBypassed,
		trafficSource: src,
		bypass: &jevTasksBypassedPayload{
			swarmID: ls.aggregate.SwarmID(),
			byTask:  byTask,
			tasks:   slices.Clone(bypassed),
		},
	})
}

// jevEnqueueBoardLifecycleLocked captures lifecycle/mutation/escalation/prune board events
// lock-free inside appendBoardLocked.
func (m *Manager) jevEnqueueBoardLifecycleLocked(ls *liveSwarm, e BoardEntry) {
	if ls == nil || m == nil || !m.hasAnyJevHookState() || !ls.aggregate.Hydrated() {
		return
	}
	switch e.Action {
	case "task_claimed", "model_escalated", "task_skipped", "task_superseded", "task_cancelled",
		"task_split", "task_rewired", "task_updated", "auto_paused",
		"swarm_pruned", "child_swarm_pruned", "swarm_completed", "swarm_cancelled", "spec_defect_routed":
	default:
		return
	}
	target, src := m.resolveJevTargetStateOrBenchmarkLocked(ls)
	if target == nil {
		return
	}
	var metaCopy map[string]string
	if len(e.Meta) > 0 {
		metaCopy = make(map[string]string, len(e.Meta))
		for k, v := range e.Meta {
			metaCopy[k] = v
		}
	}
	payload := &jevBoardLifecyclePayload{
		swarmID:  ls.aggregate.SwarmID(),
		action:   e.Action,
		taskName: e.TaskName,
		author:   e.Author,
		mentions: slices.Clone(e.Mentions),
		text:     e.Text,
		meta:     metaCopy,
	}
	if e.Action == "model_escalated" && len(e.Mentions) > 0 {
		memName := e.Mentions[0]
		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t == nil {
				continue
			}
			if t.Assignee == memName && (t.Status == TaskStatusActive || t.Status == TaskStatusRejected || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
				payload.activeTaskHint = t.Name
				break
			}
			if t.PendingReclaim != nil && t.PendingReclaim.Assignee == memName {
				payload.activeTaskHint = t.Name
				break
			}
		}
		if e.Meta != nil {
			toRank := InferModelCostRank(e.Meta["to_model"], e.Meta["to_enum"], e.Meta["to_alias"])
			if toRank > 0 {
				payload.toModelRank = toRank
				payload.toModelTier = CostTierFromRank(toRank)
			}
		}
	}
	if e.Action == "swarm_pruned" {
		if e.Meta != nil {
			payload.keepPartial = e.Meta["keep_partial"] == "true"
		}
		payload.childTaskNames = ls.aggregate.TaskOrder()
	}
	if e.Action == "task_skipped" || e.Action == "task_superseded" || e.Action == "task_cancelled" {
		for _, tn := range ls.aggregate.TaskOrder() {
			if t := ls.aggregate.Task(tn); t != nil && t.Status == TaskStatusBypassed {
				if t.BypassedByTask == e.TaskName || (e.Meta != nil && strings.Contains(e.Meta["bypassed"], t.Name)) {
					payload.childTaskNames = append(payload.childTaskNames, t.Name)
				}
			}
		}
	}
	target.enqueue(jevAsyncEvent{
		kind:          jevEvBoardLifecycle,
		trafficSource: src,
		board:         payload,
	})
}
