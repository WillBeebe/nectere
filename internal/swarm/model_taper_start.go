package swarm

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/impact"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/cascade"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/costprof"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

func (c *dynamicModelController) needsStartEvalLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) bool {
	if c == nil || c.mgr == nil || c.closed.Load() || ls == nil || !ls.aggregate.Hydrated() || rec == nil || mem == nil {
		return false
	}
	backend, _ := c.mgr.taperBackendLocked(ls)
	pol := c.effectivePolicyLocked(ls)
	cat, _ := classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, rec.ReadOnly, pol.AllowLiteTail)
	ok, err := cascade.TryAppEvalNeedsStartEval(
		true, backend.Available(), isTaperEnabledMode(pol.Mode), pol.StartRoutingEnabled,
		isMemberProtectedFromStartTaper(mem), isMemberHardPinnedFromTaper(mem),
		isStartEvalClaimableStatus(rec.Status), c.mgr.checkObligationLocked(ls, mem, rec) == nil, cat != "",
	)
	return err == nil && ok
}

func (c *dynamicModelController) prepareClaimTask(ls *liveSwarm, caller string, req ClaimTaskRequest) {
	if c == nil || c.mgr == nil || c.closed.Load() || ls == nil {
		return
	}
	ls.mu.RLock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		ls.mu.RUnlock()
		return
	}
	pol := c.effectivePolicyLocked(ls)
	if backend, _ := c.mgr.taperBackendLocked(ls); !backend.Available() || !isTaperEnabledMode(pol.Mode) {
		ls.mu.RUnlock()
		return
	}
	assignee := nonEmpty(normalizeMemberName(req.Assignee), caller)
	mem := ls.aggregate.Member(assignee)
	if mem == nil || isMemberProtectedFromStartTaper(mem) || isMemberHardPinnedFromTaper(mem) {
		ls.mu.RUnlock()
		return
	}
	convID := mem.ConversationID
	if !pol.StartRoutingEnabled {
		ls.mu.RUnlock()
		c.syncUsageTrackerBaselineOffLock(context.Background(), convID)
		return
	}
	var rec *TaskRecord
	if req.NextReady && strings.TrimSpace(req.TaskName) == "" {
		rec, _ = c.mgr.findNextReadyTaskLocked(ls, req.TaskPrefix, nonEmpty(mem.WorkspaceMode, WorkspaceInherit), memberCostRank(mem), mem)
	} else {
		rec = ls.aggregate.Task(nonEmpty(sanitizeName(req.TaskName), req.TaskName))
	}
	if rec == nil || !isStartEvalClaimableStatus(rec.Status) || !c.needsStartEvalLocked(ls, rec, mem) {
		ls.mu.RUnlock()
		c.syncUsageTrackerBaselineOffLock(context.Background(), convID)
		return
	}
	swarmID, taskName := ls.aggregate.SwarmID(), rec.Name
	ls.mu.RUnlock()
	c.syncUsageTrackerBaselineOffLock(context.Background(), convID)
	_, _ = c.evaluateTaskStartInternal(context.Background(), swarmID, taskName, assignee)
}

func (c *dynamicModelController) hasPreparedStartLocked(swarmID, taskName, assignee string, taskGen uint64) bool {
	if c == nil || c.closed.Load() {
		return false
	}
	normTask, normMem := sanitizeName(taskName), normalizeMemberName(assignee)
	if swarmID == "" || normTask == "" || normMem == "" {
		return false
	}
	c.mu.Lock()
	prep := c.preparedStarts[taperStartKey{swarmID: swarmID, taskName: normTask, memberName: normMem}]
	c.mu.Unlock()
	return prep != nil && !prep.Applied && prep.TaskGen == taskGen
}

func (c *dynamicModelController) preEvaluateReadyTasks(ls *liveSwarm) {
	if c == nil || c.mgr == nil || c.closed.Load() || ls == nil {
		return
	}
	type pair struct{ taskName, assignee string }
	ls.mu.RLock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() || !ls.aggregate.AutoDispatch() {
		ls.mu.RUnlock()
		return
	}
	pol := c.effectivePolicyLocked(ls)
	if backend, _ := c.mgr.taperBackendLocked(ls); !backend.Available() || !isTaperEnabledMode(pol.Mode) || !pol.StartRoutingEnabled {
		ls.mu.RUnlock()
		return
	}
	tasks, busy := ls.aggregate.Tasks(), make(map[string]bool)
	for _, t := range tasks {
		if t != nil && t.Status == TaskStatusActive && t.Assignee != "" {
			busy[t.Assignee] = true
		}
	}
	var idleWorkers []*MemberRecord
	for _, mem := range ls.aggregate.Members() {
		if mem != nil && IsDispatchableWorkerRole(mem.Role) && mem.State == MemberStateWaiting && !busy[mem.Name] && !isMemberProtectedFromStartTaper(mem) && !isMemberHardPinnedFromTaper(mem) {
			idleWorkers = append(idleWorkers, mem)
		}
	}
	if len(idleWorkers) == 0 {
		ls.mu.RUnlock()
		return
	}
	var pairs []pair
	swarmID := ls.aggregate.SwarmID()
	for _, tn := range ls.aggregate.TaskOrder() {
		t := tasks[tn]
		if t == nil || !t.PlanRegistered || t.Status != TaskStatusUnclaimed || !ls.taskDepsAndGatesReadyLocked(t) {
			continue
		}
		for _, w := range idleWorkers {
			if memberMatchesTaskRequirements(w, t) && !ls.isReadOnlyWorkerBlockedFromWritableTaskLocked(w, t) && c.needsStartEvalLocked(ls, t, w) {
				c.mu.Lock()
				_, already := c.preparedStarts[taperStartKey{swarmID: swarmID, taskName: t.Name, memberName: w.Name}]
				c.mu.Unlock()
				if !already {
					pairs = append(pairs, pair{t.Name, w.Name})
				}
				break
			}
		}
	}
	ls.mu.RUnlock()
	for _, p := range pairs {
		_, _ = c.evaluateTaskStartInternal(context.Background(), swarmID, p.taskName, p.assignee)
	}
}

// EvaluateTaskStart consults the configured router and caches a prepared decision
// without mutating MemberRecord prior to atomic claim commit.
func (c *dynamicModelController) EvaluateTaskStart(ctx context.Context, swarmID, taskName, memberName string) (*startRouterPrepared, error) {
	return c.evaluateTaskStartInternal(ctx, swarmID, taskName, memberName)
}

func (c *dynamicModelController) evaluateTaskStartInternal(
	ctx context.Context,
	swarmID, taskName, memberName string,
) (*startRouterPrepared, error) {
	if c == nil || c.mgr == nil || c.closed.Load() {
		return nil, nil
	}
	ls, err := c.mgr.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}

	var (
		pol                                                                                                              DynamicModelPolicy
		in                                                                                                               decisions.TaskStartRouterInput
		cat, cpGroup, curEnum, curLabel, curRequested, curConvID, memRole, memQuotaClass, taskCostTier, memAgent         string
		reqAgent, taskPurpose, rootSwarmIDPre, curBucketID, annealMode                                                   string
		memExplicit, memAllowSpill, memScout, isRework, readOnly, onCritPath, strictCF, onCritCutVertex, noWidthDowngPre bool
		maxRank, ddpPrior, dagDepth, swarmDepth, critRemain, fanOut, transFanOut, liveWorkers, ownedCount, distinctPkgs  int
		taskGen                                                                                                          uint64
		modelsSnap                                                                                                       []lsclient.ModelInfo
		depNames, depSummaries, ctxRefSummary                                                                            []string
		seededBB                                                                                                         []BlackboardEntry
		queueSnap                                                                                                        RouteQueueBreakdown
		eligOpts                                                                                                         eligibilityOptions
		taskSnap                                                                                                         *TaskRecord
	)
	c.mgr.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.RUnlock()
		return nil, nil
	}
	backend, trafficSrc := c.mgr.taperBackendLocked(ls)
	pol = c.effectivePolicyLocked(ls)
	liveTraffic := !isBenchmarkJevEnv() && !isBenchmarkSoakTitle(ls.aggregate.Title()) && trafficSrc == DecisionTrafficSourceLive
	rec := ls.aggregate.Task(nonEmpty(sanitizeName(taskName), strings.TrimSpace(taskName)))
	normMem := normalizeMemberName(memberName)
	mem := ls.aggregate.Member(normMem)
	if !backend.Available() || !isTaperEnabledMode(pol.Mode) || !pol.StartRoutingEnabled || rec == nil || mem == nil ||
		isMemberProtectedFromStartTaper(mem) || isMemberHardPinnedFromTaper(mem) || !isStartEvalClaimableStatus(rec.Status) || c.mgr.checkObligationLocked(ls, mem, rec) != nil {
		if liveTraffic && backend.Available() && isTaperEnabledMode(pol.Mode) && pol.StartRoutingEnabled && rec != nil && mem != nil && isStartEvalClaimableStatus(rec.Status) &&
			(isMemberProtectedFromStartTaper(mem) || isMemberHardPinnedFromTaper(mem)) {
			c.mgr.Impact().Record(impact.SurfaceStartTaper, impact.DispositionGuarded, impact.ReasonGuard)
		}
		ls.mu.RUnlock()
		return nil, nil
	}
	cat, cpGroup = classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, rec.ReadOnly, pol.AllowLiteTail)
	if cat == "" {
		ls.mu.RUnlock()
		return nil, nil
	}
	curEnum, curLabel, curRequested, curConvID = mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, mem.ConversationID
	memRole, memQuotaClass, memExplicit, memAllowSpill = mem.Role, mem.QuotaClass, mem.ExplicitModelPin, mem.AllowSpillover
	memScout = isTrivialReadOnlyScoutMemberOrTask(mem, rec)
	taskGen, taskCostTier, readOnly, ddpPrior = rec.Generation, rec.CostTier, rec.ReadOnly, rec.GraphDifficultyPrior
	if backend.Resident && trafficSrc == DecisionTrafficSourceLive {
		ddpPrior = c.mgr.durationPriorLocked(ls, rec, ddpPrior)
	}
	durationDelta, isRework, maxRank := int8(ddpPrior-rec.GraphDifficultyPrior), routing.IsReworkStart(rec.Generation, rec.Status, mem.AnnealBlockedGen), ls.maxCostTierRankLocked()
	if memScout && (maxRank <= 0 || maxRank > 2) {
		maxRank = 2
	}
	eligOpts = ls.eligibilityOptionsForTaskLocked(mem, rec)
	taskSnap = cloneTaskSnapshotForEligibility(rec)
	if c.mgr.bucketCtrl != nil {
		if raw := c.mgr.bucketCtrl.ModelsSnapshot(); len(raw) > 0 {
			modelsSnap = ls.filterModelsForMemberLocked(raw, mem, rec.Name, false)
		}
	}
	dagSnap := &SwarmSnapshot{Tasks: ls.aggregate.Tasks(), TaskOrder: ls.aggregate.TaskOrder()}
	dagDepth, swarmDepth, critRemain, onCritPath, fanOut, transFanOut = computeTaskStartDAGMetricsLocked(dagSnap, rec.Name)
	rootSwarmIDPre, onCritCutVertex, noWidthDowngPre = resolveRootSwarmIDLocked(ls), isTaskCriticalCutVertexLocked(dagSnap, rec.Name, critRemain, onCritPath, fanOut, transFanOut), isTaskRecordMultiFileConcurrency(ls.swarmID, rec)
	for _, d := range rec.PendingDeps {
		if upName := nonEmpty(d.TaskName, d.Input); upName != "" {
			depNames = append(depNames, upName)
			if up := dagSnap.Tasks[sanitizeName(upName)]; !backend.Resident && up != nil {
				if sum := truncateText(up.ReportSummary, 90); sum != "" {
					depSummaries = append(depSummaries, fmt.Sprintf("%s(gen=%d,ddp=%+d): %s", up.Name, up.Generation, up.GraphDifficultyPrior, sum))
				} else {
					depSummaries = append(depSummaries, fmt.Sprintf("%s(status=%s,gen=%d,ddp=%+d)", up.Name, up.Status, up.Generation, up.GraphDifficultyPrior))
				}
			}
		}
	}
	if !backend.Resident {
		for _, cr := range rec.ContextRefs {
			if cr.BlackboardID != "" || cr.TaskName != "" || cr.Note != "" {
				ctxRefSummary = append(ctxRefSummary, strings.TrimSpace(fmt.Sprintf("%s:%s %s", nonEmpty(cr.BlackboardID, cr.TaskName), cr.Slot, truncateText(cr.Note, 60))))
			}
		}
		seededBB = ls.aggregate.SeededBlackboard()
	}
	var budgetRemPct float64
	var budgetConfigured bool
	if bud := ls.aggregate.Budget(); bud != nil && bud.MaxTokens > 0 {
		budgetConfigured = true
		if bud.UsedTokens < bud.MaxTokens {
			budgetRemPct = 100.0 * float64(bud.MaxTokens-bud.UsedTokens) / float64(bud.MaxTokens)
		}
	}
	quotaConfigured, quotaRemPct, quotaRecent429s, quotaCongested := c.liveQuotaPressureSnapshot(modelsSnap, curEnum, curLabel, curRequested, c.nowUTC())
	in = decisions.TaskStartRouterInput{
		SwarmID: ls.aggregate.SwarmID(), TaskName: rec.Name, Purpose: rec.Purpose, AcceptanceCriteria: rec.AcceptanceCriteria,
		Role: mem.Role, DefaultModel: nonEmpty(curLabel, nonEmpty(curEnum, curRequested)), ExperimentCategory: cat, CheckpointGroup: cpGroup,
		CostTier: nonEmpty(rec.CostTier, mem.CostTier), OwnedPaths: slices.Clone(rec.OwnedPaths), ReadPaths: slices.Clone(rec.ReadPaths),
		DependsOn: depNames, BudgetRemainingPct: budgetRemPct, QuotaRemainingPct: quotaRemPct, Generation: rec.Generation,
		GraphDifficultyPrior: ddpPrior, DownstreamCount: fanOut, DAGDepth: dagDepth, SwarmDepth: swarmDepth, QuotaRecent429s: quotaRecent429s,
		ReadOnly: rec.ReadOnly, BudgetConfigured: budgetConfigured, QuotaConfigured: quotaConfigured, QuotaCongested: quotaCongested, OnCriticalPath: onCritPath,
	}
	compIn := TaskStartComplexityInputFromPromptInput(in)
	compIn.CostTier = rec.CostTier
	complexity, canonicalTaskName, queueSnap := AssessTaskStartComplexity(compIn), rec.Name, c.mgr.computeRouteQueueBreakdownLocked(ls, mem)
	liveWorkers, _ = ls.aggregate.LiveRoleCounts(IsWorkerLikeRole)
	strictCF, annealMode, memAgent, reqAgent, taskPurpose, ownedCount, distinctPkgs, curBucketID = ls.aggregate.RequireStrictCrossFamily(), ls.aggregate.AnnealingMode(), mem.Agent, rec.RequiredAgent, rec.Purpose, len(rec.OwnedPaths), countDistinctPathDirs(rec.OwnedPaths), mem.BucketID
	ls.mu.RUnlock()

	if !backend.Resident {
		var contractSnippets []string
		seenBB := make(map[string]struct{})
		addBB := func(e BlackboardEntry) {
			if _, dup := seenBB[e.ID]; !dup && (e.Kind == BlackboardKindContract || e.Kind == BlackboardKindInterfaceReservation || e.Kind == BlackboardKindHazard) {
				seenBB[e.ID], contractSnippets = struct{}{}, append(contractSnippets, fmt.Sprintf("[%s/%s] %s", e.Kind, e.Domain, truncateText(e.Title, 64)))
			}
		}
		for _, se := range seededBB {
			addBB(se)
		}
		if bb, bErr := ls.getOrInitBlackboard(); bErr == nil && bb != nil {
			for _, kind := range []string{BlackboardKindContract, BlackboardKindInterfaceReservation, BlackboardKindHazard} {
				if entries, qErr := bb.Query(BlackboardQuery{Kind: kind, Limit: 6}); qErr == nil {
					for _, e := range entries {
						addBB(e)
					}
				}
			}
		}
		ucParts := []string{fmt.Sprintf("dag_depth=%d/%d critical_path=%t(rem=%d) fan_out=%d(trans=%d) ddp_prior=%+d", dagDepth, swarmDepth, onCritPath, critRemain, fanOut, transFanOut, ddpPrior)}
		if len(complexity.Signals) > 0 {
			ucParts = append(ucParts, fmt.Sprintf("start_complexity=%s(%s)", complexity.EffectiveCostTier, strings.Join(complexity.Signals, ",")))
		}
		for _, sec := range []struct {
			k string
			v []string
			n int
		}{{"contracts", contractSnippets, 5}, {"upstreams", depSummaries, 4}, {"refs", ctxRefSummary, 4}} {
			if len(sec.v) > 0 {
				ucParts = append(ucParts, sec.k+"="+strings.Join(sec.v[:min(len(sec.v), sec.n)], "; "))
			}
		}
		in.UpstreamContext = strings.Join(ucParts, " | ")
	}
	c.syncUsageTrackerBaselineOffLock(ctx, curConvID)
	if c.mgr.ls != nil {
		mCtx, mCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		if fresh, _ := fetchBucketCatalog(mCtx, c.mgr.ls, c.mgr.bucketCtrl, driverModelProfile(c.mgr.ls)); len(fresh) > 0 {
			c.mgr.refreshChildEligibilitySnapshot(ls)
			ls.mu.RLock()
			if mRec := ls.aggregate.Member(normMem); mRec != nil {
				modelsSnap = ls.filterModelsForMemberLocked(fresh, mRec, canonicalTaskName, false)
			}
			ls.mu.RUnlock()
		}
		mCancel()
	}
	expID := EffectiveExperimentID(pol)
	c.mu.Lock()
	if existing := c.trials[taperTaskKey{swarmID: swarmID, taskName: canonicalTaskName}]; existing != nil && !existing.Finalized && strings.TrimSpace(existing.ExperimentID) != "" {
		expID = existing.ExperimentID
	}
	c.mu.Unlock()
	arm, _ := AssignExperimentArmForExperiment(expID, swarmID+":"+canonicalTaskName, pol.TreatmentPct)
	baseProfile, p2Exp := baselineStartProfileForModel(cat, cpGroup, curEnum, curLabel, curRequested), c.mgr.ResolvePhase2Exposure(nonEmpty(rootSwarmIDPre, swarmID), canonicalTaskName)
	if ctx == nil {
		ctx = context.Background()
	}
	evalCtx, cancel := context.WithTimeout(ctx, time.Duration(cmp.Or(pol.SyncDecisionTimeoutMs, DefaultTaperSyncDecisionTimeoutMs))*time.Millisecond)
	defer cancel()
	c.mgr.recordTaperEvaluation(trafficSrc, decisions.HookTaskStartRouter)
	res, evalErr := backend.EvaluateStart(evalCtx, in, isRework, decisions.ShadowMeta{SwarmID: swarmID, TaskName: canonicalTaskName, RunID: swarmID, NodeID: canonicalTaskName, BaselineLabel: baseProfile})
	if evalErr != nil || res.Blocked {
		return nil, evalErr
	}
	preArbiterProfile, chosenProfile, chosenConf, hasChoice := baseProfile, "", 0.0, false
	chosenProfile, chosenConf, hasChoice = res.ChoiceAnswer("start_profile")
	postArbiterProfile, curFam, evalNow := nonEmpty(chosenProfile, baseProfile), inferModelFamily(curLabel, curEnum, curRequested), c.nowUTC()
	if c.mgr != nil && c.mgr.bucketCtrl != nil {
		evalNow = c.mgr.bucketCtrl.now().UTC()
	}
	primaryHeadroomOK := c.primaryRank3HeadroomOK(modelsSnap, driverModelProfile(c.mgr.ls), curFam, memQuotaClass, memRole)
	e1Dec := evaluatePhase2E1StartRelief(p2Exp, modelsSnap, c.mgr.bucketCtrl, c.mgr.CongestionSnapshot(), driverModelProfile(c.mgr.ls), evalNow, queueSnap.Ready, taskCostTier, taskGen, isRework, memExplicit && !memAllowSpill, strictCF, noWidthDowngPre, ddpPrior, complexity, onCritCutVertex, ownedCount, distinctPkgs, postArbiterProfile, curFam, memQuotaClass, memRole)
	curRank := InferModelCostRank(curLabel, curEnum, curRequested)
	planOut, planErr := cascade.TryAppEvalStartRankPlan(cascade.F5StartRankPlanIn{
		HasChoice: hasChoice, ChosenEmpty: chosenProfile == "", ChosenProfileIn: f5ClampUTF8(chosenProfile, 32), BaseProfile: f5ClampUTF8(baseProfile, 32),
		CompHasStrong: complexity.HasStrongComplexitySignals, CompMinRank: int64(complexity.MinRank), CompProfile: f5ClampUTF8(complexity.Profile, 32),
		HeadroomOk: primaryHeadroomOK, E1Granted: e1Dec.Granted, TaskTierRank: int64(annealMinRank(taskCostTier)),
		CurRank: int64(curRank), MaxRank: int64(maxRank), IsRework: isRework, HardPinned: memExplicit && !memAllowSpill,
	})
	if planErr != nil {
		return nil, planErr
	}
	chosenProfile = planOut.ChosenProfile
	if !hasChoice || planOut.ChosenProfile == baseProfile {
		chosenConf = res.Observation.Confidence
	}
	initDiff, _, _, _ := res.ScoreAnswer("initial_difficulty")
	expectMidTaskTaper, _, _, _ := res.NoulAnswer("expect_mid_task_taper")
	floorRank := int(planOut.FloorRank)
	rankFloorReason := map[string]string{"cost_tier": "cost_tier:" + taskCostTier, "phase2_e1": placement.Phase2E1RankFloorReason, "complexity_signals": "complexity_signals"}[planOut.FloorReasonKind]
	if planOut.FloorReasonKind == "complexity_signals" && len(complexity.Signals) > 0 {
		rankFloorReason += ":" + strings.Join(complexity.Signals, ",")
	}
	var target TaperRungDecision
	shouldSwitch := false
	if routing.ShouldActuate(pol.Mode, arm) && !(memExplicit && !memAllowSpill) {
		tReq := TaperRungRequest{
			CurrentEnum: curEnum, CurrentLabel: curLabel, CurrentRequested: curRequested, Role: memRole, QuotaClass: memQuotaClass,
			ModelProfile: driverModelProfile(c.mgr.ls), Models: modelsSnap, Buckets: c.mgr.bucketCtrl, Congestion: c.mgr.CongestionSnapshot(),
			Eligible: c.mgr.buildTaperEligibilityPredicate(ls, normMem, canonicalTaskName, false),
			Now:      evalNow, MaxCostTierRank: maxRank, ReadOnly: readOnly, AllowLiteTail: pol.AllowLiteTail, ModelsExplicit: modelsSnap != nil,
		}
		chosenProfile = planOut.PostRuleProfile
		if dec, ok := selectStartProfileRung(tReq, cat, cpGroup, chosenProfile, isRework, floorRank, curRank); ok &&
			!strings.EqualFold(dec.Enum, curEnum) && routing.PassesRankFloor(curRank, dec.CostRank, floorRank) &&
			chosenConf >= minConfForStartSwitch(pol, cat, isStartTaperStepUp(cat, cpGroup, curEnum, curLabel, curRequested, dec)) {
			ls.mu.RLock()
			mRec := ls.aggregate.Member(normMem)
			_, elErr := ls.checkMemberExecutionEligibilityLocked(mRec, canonicalTaskName, mRec != nil && mRec.Role == RoleVerifier, dec.Enum, dec.Label, dec.Alias)
			ls.mu.RUnlock()
			if elErr == nil {
				target, shouldSwitch = dec, true
			}
		}
	}
	postRuleProfile, notes := chosenProfile, fmt.Sprintf("ddp_prior=%+d depth=%d/%d fan_out=%d", ddpPrior, dagDepth, swarmDepth, fanOut)
	if len(complexity.Signals) > 0 {
		notes += " complexity=" + strings.Join(complexity.Signals, ",")
	}
	if c.mgr != nil {
		hint := c.mgr.memroutingTaperHint(swarmID, taskCostTier, readOnly, nonEmpty(curEnum, curLabel), nonEmpty(target.Enum, curEnum), "", memExplicit && !memAllowSpill)
		if hint.Shifted {
			notes += " memrouting_shift=true"
		} else if hint.RecommendHold && shouldSwitch && !hint.Abstained && hint.Reason != "" {
			notes += " memrouting_hint=hold"
		}
		if liveTraffic {
			recordStartTaperHintImpact(c.mgr.Impact(), hint, shouldSwitch)
		}
	}
	prep := &startRouterPrepared{
		SwarmID: swarmID, TaskName: canonicalTaskName, MemberName: normMem, ExperimentID: expID, Category: cat, CheckpointGroup: cpGroup,
		Arm: arm, Mode: pol.Mode, Strategy: strategyForCategory(cat), StartProfile: chosenProfile, BaselineProfile: baseProfile, StartDecisionID: res.DecisionID,
		Notes: notes, PolicySHA: modelguide.EligibilityPolicySHA(), Target: target, EvaluatedAt: c.nowUTC(), TaskGen: taskGen, InitialDifficulty: initDiff, StartConfidence: chosenConf,
		DurationDelta: durationDelta, ShouldSwitch: shouldSwitch, ExpectMidTaskTaper: expectMidTaskTaper,
	}
	c.mgr.recordPhase2PreparedE1(swarmID, canonicalTaskName, normMem, taskGen, e1Dec.Granted)
	c.mu.Lock()
	if c.preparedStarts == nil {
		c.preparedStarts = make(map[taperStartKey]*startRouterPrepared)
	}
	c.preparedStarts[taperStartKey{swarmID: swarmID, taskName: canonicalTaskName, memberName: normMem}] = prep
	c.mu.Unlock()
	if c.mgr.resolveTelemetryStore() != nil {
		baseModel, baseBucket, baseOp := nonEmpty(curEnum, nonEmpty(curRequested, curLabel)), curBucketID, "prepared_start_keep"
		if baseBucket == "" && c.mgr.bucketCtrl != nil && baseModel != "" {
			baseBucket = c.mgr.bucketCtrl.BucketForModel(baseModel, curLabel)
		}
		if shouldSwitch && target.Enum != "" {
			baseModel, baseBucket, baseOp = target.Enum, nonEmpty(target.BucketID, baseBucket), "prepared_start_switch"
		}
		cascReq := CascadeRequest{
			Requested: nonEmpty(curRequested, curEnum), Role: memRole, QuotaClass: memQuotaClass, CostTier: nonEmpty(complexity.EffectiveCostTier, taskCostTier),
			DeclaredCostTier: taskCostTier, CurrentEnum: curEnum, CurrentLabel: curLabel, SwarmID: nonEmpty(rootSwarmIDPre, swarmID), TaskName: canonicalTaskName,
			WorkerWidth: liveWorkers, GraphDifficultyPrior: ddpPrior, StrictPin: memExplicit && !memAllowSpill, AllowSpillover: memAllowSpill,
			RequireStrictCrossFamily: strictCF, Buckets: c.mgr.bucketCtrl, ModelProfile: driverModelProfile(c.mgr.ls), Congestion: c.mgr.CongestionSnapshot(), Now: evalNow,
		}
		guideWork := modelGuideWork(RoleWorker, taskCostTier, readOnly, reqAgent, canonicalTaskName, taskPurpose)
		elig, rej, buckets := BuildRouteCandidatesAndBucketsWithEligibility(modelsSnap, c.mgr.bucketCtrl, cascReq.Congestion, cascReq, &guideWork, &eligOpts, taskSnap, floorRank, isRework, curRank, evalNow)
		psSnap := RouteDecisionSnapshot{
			CreatedAt: evalNow, EligibleCandidates: elig, RejectedCandidates: rej, Buckets: buckets, DecisionID: nonEmpty(res.DecisionID, newRouteDecisionID(RouteEntryPreparedStart, evalNow)),
			SwarmID: swarmID, TaskName: canonicalTaskName, MemberName: normMem, EntryPoint: RouteEntryPreparedStart, Role: memRole, DeclaredCostTier: taskCostTier,
			EffectiveCostTier: nonEmpty(complexity.EffectiveCostTier, taskCostTier), PreArbiterProfile: preArbiterProfile, PostArbiterProfile: postArbiterProfile, PostRuleProfile: postRuleProfile,
			RankFloorReason: rankFloorReason, CurrentModel: nonEmpty(curEnum, nonEmpty(curRequested, curLabel)), BaselineModel: baseModel, BaselineBucket: baseBucket, BaselineOperator: baseOp,
			ExperimentID: expID, AssignedArm: arm, SpecialistIDs: formatRouteSpecialistIDs(memAgent, reqAgent), Queue: queueSnap, Generation: taskGen,
			ResolvedFlags: CollectAllowlistedRouteFlags(pol.Mode, annealMode, ShadowWindowPolicyEnabled(), false, false, strictCF, pol.StartRoutingEnabled),
			MemberRank:    curRank, OwnedPathsCount: ownedCount, DistinctPkgs: distinctPkgs, WorkerWidth: liveWorkers, GraphDifficultyPrior: ddpPrior,
			EffectiveRankFloor: floorRank, ReadOnly: readOnly, HardPinned: memExplicit && !memAllowSpill, IsRework: isRework, FlagActuallyRead: expID != "",
		}
		ApplyPhase2ExposureToSnapshot(&psSnap, p2Exp, e1Dec.Granted)
		c.mgr.RecordRouteDecisionSnapshot(psSnap)
	}
	return prep, nil
}

func (c *dynamicModelController) resolveApplicablePreparedStartLocked(ls *liveSwarm, caller, taskName, assignee string) (*startRouterPrepared, *MemberRecord, *TaskRecord, int, bool) {
	if c == nil || c.mgr == nil || ls == nil || !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		return nil, nil, nil, 0, false
	}
	pol := c.effectivePolicyLocked(ls)
	if !isTaperEnabledMode(pol.Mode) || !pol.StartRoutingEnabled || !isTaperActuatingMode(pol.Mode) {
		return nil, nil, nil, 0, false
	}
	normAssignee := nonEmpty(normalizeMemberName(assignee), normalizeMemberName(caller))
	mem, normTask := ls.aggregate.Member(normAssignee), sanitizeName(taskName)
	if mem == nil || mem.State == MemberStateKilled || isMemberProtectedFromStartTaper(mem) || isMemberHardPinnedFromTaper(mem) || normTask == "" {
		return nil, nil, nil, 0, false
	}
	rec := ls.aggregate.Task(normTask)
	if rec == nil || !rec.PlanRegistered || IsTaskTerminalStatus(rec.Status) || rec.Status == TaskStatusWaitingHold || rec.Status == TaskStatusActive {
		return nil, nil, nil, 0, false
	}
	c.mu.Lock()
	prep := c.preparedStarts[taperStartKey{swarmID: ls.aggregate.SwarmID(), taskName: rec.Name, memberName: normAssignee}]
	c.mu.Unlock()
	if prep == nil || prep.Applied || !prep.ShouldSwitch || prep.Arm != TaperArmTreatment || prep.MemberName != normAssignee || prep.TaskGen != rec.Generation ||
		(prep.PolicySHA != "" && strings.TrimSpace(prep.PolicySHA) != strings.TrimSpace(modelguide.EligibilityPolicySHA())) ||
		(c.mgr.isPhase2PreparedE1Locked(ls.aggregate.SwarmID(), rec.Name, normAssignee, rec.Generation) && loadPhase2WindowPolicyConfig().Mode != placement.Phase2WindowModeCanary) {
		return nil, nil, nil, 0, false
	}
	cat, cpGroup := classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, rec.ReadOnly, pol.AllowLiteTail)
	if cat == "" || cat != prep.Category || cpGroup != prep.CheckpointGroup || prep.Target.Enum == "" || strings.EqualFold(prep.Target.Enum, mem.ModelEnum) {
		return nil, nil, nil, 0, false
	}
	if tgtCat, tgtGroup := classifyTaperCategoryAndGroup(prep.Target.Label, prep.Target.Enum, prep.Target.Alias, rec.ReadOnly, pol.AllowLiteTail); tgtCat != cat || tgtGroup != cpGroup {
		return nil, nil, nil, 0, false
	}
	// Mesh Bug #3 & AnnealBlockedGen: never step down on gen>=2 rework.
	curRank, newRank := InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested), InferModelCostRank(prep.Target.Label, prep.Target.Enum, prep.Target.Alias)
	isRework := routing.IsReworkStart(rec.Generation, rec.Status, mem.AnnealBlockedGen)
	if !routing.AllowsStartTransition(curRank, newRank, annealMinRank(rec.CostTier), isRework) {
		return nil, nil, nil, 0, false
	}
	if isRework && cat == ModelExpCategoryThinkingEffort {
		rungs := currentCompiledProfile().thinkingEffortLadders[cpGroup]
		if !routing.AllowsThinkingTransition(slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, mem.ModelEnum) }), slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, prep.Target.Enum) }), isRework) {
			return nil, nil, nil, 0, false
		}
	}
	if !c.targetPassesCommitGuardsLocked(ls, rec, mem, prep.Target) {
		return nil, nil, nil, 0, false
	}
	return prep, mem, rec, newRank, true
}

func (c *dynamicModelController) hasApplicablePreparedStartLocked(ls *liveSwarm, caller, taskName, assignee string) bool {
	_, _, _, _, ok := c.resolveApplicablePreparedStartLocked(ls, caller, taskName, assignee)
	return ok
}

// shouldSuppressLegacyAnnealLocked suppresses legacy cross-category thermostat
// annealing when dynamicModelController is actively actuating treatment
// decisions for this eligible member/task, preventing warm workers from being
// silently downgraded across categories (e.g. pro -> flash-next) between tasks.
func (c *dynamicModelController) shouldSuppressLegacyAnnealLocked(ls *liveSwarm, mem *MemberRecord, taskName string) bool {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || mem == nil {
		return false
	}
	if backend, _ := c.mgr.taperBackendLocked(ls); !backend.Available() {
		return false
	}
	pol := c.effectivePolicyLocked(ls)
	if !isTaperActuatingMode(pol.Mode) || isMemberProtectedFromStartTaper(mem) || isMemberHardPinnedFromTaper(mem) {
		return false
	}
	var readOnly bool
	canonTask := nonEmpty(sanitizeName(taskName), strings.TrimSpace(taskName))
	if canonTask != "" {
		if rec := ls.aggregate.Task(canonTask); rec != nil {
			canonTask, readOnly = rec.Name, rec.ReadOnly
		}
	}
	if cat, _ := classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, readOnly, pol.AllowLiteTail); cat == "" {
		return false
	}
	if canonTask != "" {
		swarmID, expID := ls.aggregate.SwarmID(), EffectiveExperimentID(pol)
		c.mu.Lock()
		if st := c.trials[taperTaskKey{swarmID: swarmID, taskName: canonTask}]; st != nil && !st.Finalized && strings.TrimSpace(st.ExperimentID) != "" {
			expID = st.ExperimentID
		}
		c.mu.Unlock()
		arm, _ := AssignExperimentArmForExperiment(expID, swarmID+":"+canonTask, pol.TreatmentPct)
		return arm == TaperArmTreatment
	}
	return pol.TreatmentPct >= 100
}

func (c *dynamicModelController) preparedStartQuotaTargetLocked(ls *liveSwarm, caller, taskName, assignee string) (bid, fam string, ok bool) {
	prep, _, _, _, ok := c.resolveApplicablePreparedStartLocked(ls, caller, taskName, assignee)
	if !ok || prep == nil {
		return "", "", false
	}
	return prep.Target.BucketID, nonEmpty(prep.Target.Family, inferModelFamily(prep.Target.Label, prep.Target.Enum, prep.Target.Alias)), true
}

func minConfForStartSwitch(pol DynamicModelPolicy, cat string, isStepUp bool) float64 {
	if isStepUp {
		return pol.MinConfEscalate
	}
	if cat == ModelExpCategoryThinkingEffort {
		return pol.MinConfThinking
	}
	return pol.MinConfModel
}

func resolveStartThinkingIndices(prof *compiledProfile, cat, cpGroup, fromLabel, fromEnum, fromReq, toLabel, toEnum, toReq string) (bool, int, int) {
	if cat != ModelExpCategoryThinkingEffort {
		return false, -1, -1
	}
	rungs := prof.thinkingEffortLadders[cpGroup]
	resolveEnum := func(lbl, en, req string) string {
		if ce, _, _ := resolveTaperModelIdentityWithProfile(prof, lbl, en, req); ce != "" {
			return ce
		}
		return strings.ToUpper(strings.TrimSpace(en))
	}
	fe, te := resolveEnum(fromLabel, fromEnum, fromReq), resolveEnum(toLabel, toEnum, toReq)
	return true, slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, fe) }), slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, te) })
}

func classifyStartDirectionAndRanks(cat, cpGroup, fromLbl, fromEn, fromReq, toLbl, toEn, toReq string, explicitToRank int, strictExplicit bool) (dir, switchKind string, fromRank, toRank int) {
	prof := currentCompiledProfile()
	isThink, curIdx, tgtIdx := resolveStartThinkingIndices(prof, cat, cpGroup, fromLbl, fromEn, fromReq, toLbl, toEn, toReq)
	if strictExplicit {
		fromRank = inferExplicitStartRank(prof, fromLbl, fromEn, fromReq)
		toRank = explicitToRank
		if toRank <= 0 {
			toRank = inferExplicitStartRank(prof, toLbl, toEn, toReq)
		}
	} else {
		fromRank = InferModelCostRank(fromLbl, fromEn, fromReq)
		toRank = explicitToRank
		if toRank <= 0 {
			toRank = InferModelCostRank(toLbl, toEn, toReq)
		}
	}
	out, err := cascade.TryAppClassifyStartDirection(isThink, int64(curIdx), int64(tgtIdx), int64(fromRank), int64(toRank))
	if err != nil {
		return decisions.TaperDirectionUnknown, decisions.TaperSwitchKindUnknown, fromRank, toRank
	}
	switch out.Dir {
	case "up":
		return decisions.TaperDirectionUp, decisions.TaperSwitchKindColdStartUpgrade, fromRank, toRank
	case "down":
		return decisions.TaperDirectionDown, decisions.TaperSwitchKindColdStartDowngrade, fromRank, toRank
	}
	return decisions.TaperDirectionUnknown, decisions.TaperSwitchKindUnknown, fromRank, toRank
}

func isStartTaperStepUp(cat, cpGroup, curEnum, curLabel, curRequested string, target TaperRungDecision) bool {
	dir, _, _, _ := classifyStartDirectionAndRanks(cat, cpGroup, curLabel, curEnum, curRequested, target.Label, target.Enum, target.Alias, target.CostRank, false)
	return dir == decisions.TaperDirectionUp
}

func (c *dynamicModelController) applyPreparedTaskStartLocked(ls *liveSwarm, caller string, req ClaimTaskRequest) {
	prep, mem, _, newRank, ok := c.resolveApplicablePreparedStartLocked(ls, caller, req.TaskName, req.Assignee)
	if !ok || prep == nil || mem == nil {
		return
	}
	if _, err := ls.checkMemberExecutionEligibilityLocked(mem, req.TaskName, mem.Role == RoleVerifier, prep.Target.Enum, prep.Target.Label, prep.Target.Alias); err != nil {
		return
	}
	now := c.nowUTC()
	prevEnum := nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
	prevModel := nonEmpty(mem.ModelRequested, nonEmpty(mem.ModelEnum, mem.ModelLabel))
	stepUp := isStartTaperStepUp(prep.Category, prep.CheckpointGroup, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, prep.Target)
	if _, err := c.mgr.applyAutomaticModelChangeLocked(ls, mem, ls.aggregate.Task(req.TaskName), lifecycle.AutomaticModelChange{
		Expected: lifecycle.ObserveMemberModel(mem), Kind: lifecycle.ModelTaperStart,
		Requested: prep.Target.Alias, Enum: prep.Target.Enum, Label: prep.Target.Label,
		Family:   nonEmpty(prep.Target.Family, inferModelFamily(prep.Target.Label, prep.Target.Enum, prep.Target.Alias)),
		CostTier: CostTierFromRank(newRank), BucketID: prep.Target.BucketID,
		UpdateBucket: true, StepUp: stepUp, PreviousModel: prevModel, Now: now,
	}, true); err != nil {
		return
	}

	c.mu.Lock()
	prep.Applied = true
	prep.AppliedFromModel = prevEnum
	prep.AppliedToModel = nonEmpty(prep.Target.Enum, nonEmpty(prep.Target.Alias, prep.Target.Label))
	prep.AppliedAt = now
	c.mu.Unlock()
}

func inferExplicitStartRank(prof *compiledProfile, label, enum, requested string) int {
	combined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if combined == "" {
		return 0
	}
	if r, ok := inferProviderModelRank(prof, label, enum, requested); ok {
		return r
	}
	rk, err := costprof.TryAppPublicRankRule(f5ClampUTF8(combined, 512))
	if err != nil {
		return 0
	}
	return int(rk)
}

func classifyStartSwitchDirectionAndRanks(prep *startRouterPrepared) (dir, switchKind string, fromRank, toRank int) {
	return classifyStartDirectionAndRanks(prep.Category, prep.CheckpointGroup, "", prep.AppliedFromModel, prep.AppliedFromModel, prep.Target.Label, prep.AppliedToModel, prep.Target.Alias, prep.Target.CostRank, true)
}

func buildStartSwitchEvent(prep *startRouterPrepared, fallbackAt time.Time) (decisions.TaperSwitchEvent, bool) {
	if prep == nil || !prep.Applied || prep.AppliedFromModel == "" || prep.AppliedToModel == "" ||
		strings.EqualFold(prep.AppliedFromModel, prep.AppliedToModel) {
		return decisions.TaperSwitchEvent{}, false
	}
	at := prep.AppliedAt
	if at.IsZero() {
		at = fallbackAt
	}
	dir, switchKind, fromRank, toRank := classifyStartSwitchDirectionAndRanks(prep)
	return decisions.TaperSwitchEvent{
		At: at, Action: taperActionStart, FromModel: prep.AppliedFromModel, ToModel: prep.AppliedToModel,
		Reason: prep.Target.Note, DecisionID: prep.StartDecisionID, Direction: dir, SwitchKind: switchKind,
		Confidence: prep.StartConfidence, FromRank: fromRank, ToRank: toRank,
	}, true
}

func countMidTaskSwitches(switches []decisions.TaperSwitchEvent) int {
	n := 0
	for _, sw := range switches {
		if sw.Action != taperActionStart {
			n++
		}
	}
	return n
}

// TaskStartComplexityInput captures task-level complexity signals evaluated by
// pre-claim task_start_router ahead of Headroom x TTR scoring.
type TaskStartComplexityInput struct {
	CostTier             string
	Role                 string
	Purpose              string
	AcceptanceCriteria   string
	OwnedPaths           []string
	ReadPaths            []string
	GraphDifficultyPrior int
	DownstreamCount      int
	ReadOnly             bool
}

// TaskStartComplexity summarizes the deterministic pre-claim task complexity assessment.
type TaskStartComplexity struct {
	Profile                    string
	EffectiveCostTier          string
	Signals                    []string
	MinRank                    int
	DistinctOwnedPackages      int
	Score                      int
	TechSignalMatches          int
	ForceRank3                 bool
	HasStrongComplexitySignals bool
}

// TaskStartComplexityInputFromPromptInput builds TaskStartComplexityInput from TaskStartRouterInput.
func TaskStartComplexityInputFromPromptInput(in decisions.TaskStartRouterInput) TaskStartComplexityInput {
	return TaskStartComplexityInput{
		CostTier: in.CostTier, Role: in.Role, Purpose: in.Purpose, AcceptanceCriteria: in.AcceptanceCriteria,
		OwnedPaths: in.OwnedPaths, ReadPaths: in.ReadPaths, GraphDifficultyPrior: in.GraphDifficultyPrior,
		DownstreamCount: in.DownstreamCount, ReadOnly: in.ReadOnly,
	}
}

var (
	startComplexityConcurrencyTokens = []string{"concurrent", "concurrency", "goroutine", "mutex", "rwmutex", "atomic", "deadlock", "data race", "race-free", "synchroniz", "lock-free"}
	startComplexitySQLiteTokens      = []string{"sqlite", "wal ", "wal-mode", "transaction", "schema migration", "sharded"}
	startComplexityCryptoTokens      = []string{"crypto", "paillier", "ed25519", "ecdsa", "hmac", "sha256", "zero-knowledge", "encrypt", "decrypt"}
	startComplexitySplitTokens       = []string{"cut-vertex", "articulation", "narrow-waist", "min-width", "bottleneck", "cross-package", "multi-package", "refactor"}
)

func AssessTaskStartComplexity(in TaskStartComplexityInput) TaskStartComplexity {
	tier, ownedCount, pkgCount, text := NormalizeCostTier(in.CostTier), len(in.OwnedPaths), countDistinctPathDirs(in.OwnedPaths), strings.ToLower(in.Purpose+" "+in.AcceptanceCriteria)
	hasConc := !in.ReadOnly && containsAny(text, startComplexityConcurrencyTokens...)
	hasSQL := !in.ReadOnly && containsAny(text, startComplexitySQLiteTokens...)
	hasCrypto := !in.ReadOnly && containsAny(text, startComplexityCryptoTokens...)
	hasSplit := !in.ReadOnly && (containsAny(text, startComplexitySplitTokens...) || (strings.Contains(text, "split") && (strings.Contains(text, "dag") || strings.Contains(text, "task") || strings.Contains(text, "contract"))))
	var signals []string
	if tier == CostTierCritical || tier == CostTierComplex {
		signals = append(signals, "cost_tier:"+tier)
	}
	if !in.ReadOnly {
		if ownedCount >= 3 {
			signals = append(signals, fmt.Sprintf("owned_paths:%d", ownedCount))
		}
		if pkgCount >= 2 {
			signals = append(signals, fmt.Sprintf("multi_pkg:%d", pkgCount))
		}
		for _, kv := range []struct {
			on  bool
			sig string
		}{{hasConc, "signal:concurrency"}, {hasSQL, "signal:sqlite"}, {hasCrypto, "signal:crypto"}, {hasSplit, "signal:split"}} {
			if kv.on {
				signals = append(signals, kv.sig)
			}
		}
	}
	if in.GraphDifficultyPrior >= 1 {
		signals = append(signals, fmt.Sprintf("ddp:%+d", in.GraphDifficultyPrior))
	}
	if in.DownstreamCount >= DefaultPlanLintCutVertexMinDownstream {
		signals = append(signals, fmt.Sprintf("downstream:%d", in.DownstreamCount))
	}
	ev, err := cascade.TryAppAssessTaskStartComplexity(cascade.F5StartComplexityIn{
		TierLow: f5LowUTF8(tier, 32), ReadOnly: in.ReadOnly, OwnedCount: int64(ownedCount), PkgCount: int64(pkgCount),
		HasConcurrency: hasConc, HasSqlite: hasSQL, HasCrypto: hasCrypto, HasSplit: hasSplit,
		DdpPrior: int64(in.GraphDifficultyPrior), DownstreamCount: int64(in.DownstreamCount), CutVertexMinDown: int64(DefaultPlanLintCutVertexMinDownstream),
	})
	if err != nil {
		return TaskStartComplexity{Signals: signals, DistinctOwnedPackages: pkgCount, EffectiveCostTier: nonEmpty(tier, CostTierStandard), Profile: "fast_standard", MinRank: 2}
	}
	return TaskStartComplexity{
		Signals: signals, DistinctOwnedPackages: pkgCount, Score: int(ev.Score), TechSignalMatches: int(ev.TechMatches),
		HasStrongComplexitySignals: ev.HasStrong, EffectiveCostTier: ev.EffectiveTier, Profile: ev.Profile, MinRank: int(ev.MinRank), ForceRank3: ev.ForceRank3,
	}
}

func (c *dynamicModelController) primaryRank3HeadroomOK(
	models []lsclient.ModelInfo,
	profileName, memberFamily, quotaClass, role string,
) bool {
	floorPct := ComplexDemoteFloorPct()
	if models != nil && len(models) == 0 {
		return false
	}
	if c == nil || c.mgr == nil || (len(models) == 0 && c.mgr.bucketCtrl == nil) {
		return true
	}
	if models == nil && len(models) == 0 && c.mgr.bucketCtrl != nil {
		models = c.mgr.bucketCtrl.ModelsSnapshot()
	}
	if len(models) == 0 {
		return true
	}
	evalNow := c.nowUTC()
	if c.mgr.bucketCtrl != nil {
		evalNow = c.mgr.bucketCtrl.now().UTC()
	}
	eval := buildCascadeEvalContextWithProfile(models, c.mgr.bucketCtrl, c.mgr.CongestionSnapshot(), evalNow, profileName)
	usesReserve, wantFamily := UsesVerifierReserve(quotaClass, role), strings.TrimSpace(memberFamily)
	inModels := make([]cascade.F5HeadroomModelIn, len(models))
	for i, m := range models {
		rank := InferModelCostRank(m.Label, m.ModelEnum, "")
		if eval.prof != nil {
			rank = eval.prof.inferCostRank(m.Label, m.ModelEnum, "")
		}
		hm := cascade.F5HeadroomModelIn{
			Rank: int64(rank), Disabled: m.Disabled,
			FamilyMatch: wantFamily == "" || strings.EqualFold(eval.familyOfModel(m), wantFamily),
			Degraded:    eval.cong.IsDegraded(m.ModelEnum, m.Label),
		}
		if bv := eval.bucketOfModel(m); bv != nil {
			hm.HasBucket, hm.ReserveActive = true, bv.verifierReserveActive
			hm.Expired, hm.Frozen, hm.Recent429s = bv.expired, bv.frozen, int64(bv.recent429s)
			hm.QuotaKnown, hm.QuotaPct = bv.quotaKnown, f5FiniteOrZero(bv.quotaPct)
		}
		inModels[i] = hm
	}
	ok, err := cascade.TryAppEvalPrimaryRank3Headroom(inModels, f5FiniteOrZero(floorPct), usesReserve)
	return err == nil && ok
}
