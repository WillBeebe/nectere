package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

func (c *dynamicModelController) needsStartEvalLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) bool {
	if c == nil || c.mgr == nil || c.closed.Load() || ls == nil || !ls.aggregate.Hydrated() || rec == nil || mem == nil {
		return false
	}
	if backend, _ := c.mgr.taperBackendLocked(ls); !backend.Available() {
		return false
	}
	pol := c.effectivePolicyLocked(ls)
	if !isTaperEnabledMode(pol.Mode) || !pol.StartRoutingEnabled {
		return false
	}
	if isMemberProtectedFromStartTaper(mem) || isMemberHardPinnedFromTaper(mem) {
		return false
	}
	if !isStartEvalClaimableStatus(rec.Status) || c.mgr.checkObligationLocked(ls, mem, rec) != nil {
		return false
	}
	cat, _ := classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, rec.ReadOnly, pol.AllowLiteTail)
	return cat != ""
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
	assignee := normalizeMemberName(req.Assignee)
	if assignee == "" {
		assignee = caller
	}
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
		wsMode := nonEmpty(mem.WorkspaceMode, WorkspaceInherit)
		rec, _ = c.mgr.findNextReadyTaskLocked(ls, req.TaskPrefix, wsMode, memberCostRank(mem), mem)
	} else {
		tn := sanitizeName(req.TaskName)
		rec = ls.aggregate.Task(tn)
		if rec == nil {
			rec = ls.aggregate.Task(req.TaskName)
		}
	}
	if rec == nil || !isStartEvalClaimableStatus(rec.Status) || !c.needsStartEvalLocked(ls, rec, mem) {
		ls.mu.RUnlock()
		c.syncUsageTrackerBaselineOffLock(context.Background(), convID)
		return
	}
	swarmID := ls.aggregate.SwarmID()
	taskName := rec.Name
	ls.mu.RUnlock()

	c.syncUsageTrackerBaselineOffLock(context.Background(), convID)
	_, _ = c.evaluateTaskStartInternal(context.Background(), swarmID, taskName, assignee)
}

func (c *dynamicModelController) hasPreparedStartLocked(swarmID, taskName, assignee string, taskGen uint64) bool {
	if c == nil || c.closed.Load() {
		return false
	}
	normTask := sanitizeName(taskName)
	normMem := normalizeMemberName(assignee)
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
	type pair struct {
		taskName string
		assignee string
	}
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
	tasks := ls.aggregate.Tasks()
	var idleWorkers []*MemberRecord
	busy := make(map[string]bool)
	for _, t := range tasks {
		if t != nil && t.Status == TaskStatusActive && t.Assignee != "" {
			busy[t.Assignee] = true
		}
	}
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
			if memberMatchesTaskRequirements(w, t) && !ls.isReadOnlyWorkerBlockedFromWritableTaskLocked(w, t) {
				if c.needsStartEvalLocked(ls, t, w) {
					c.mu.Lock()
					_, already := c.preparedStarts[taperStartKey{swarmID: swarmID, taskName: t.Name, memberName: w.Name}]
					c.mu.Unlock()
					if !already {
						pairs = append(pairs, pair{taskName: t.Name, assignee: w.Name})
					}
					break
				}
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
		pol             DynamicModelPolicy
		in              decisions.TaskStartRouterInput
		cat             string
		cpGroup         string
		curEnum         string
		curLabel        string
		curRequested    string
		curConvID       string
		memRole         string
		memQuotaClass   string
		memExplicit     bool
		memAllowSpill   bool
		memScout        bool
		taskGen         uint64
		taskCostTier    string
		isRework        bool
		maxRank         int
		modelsSnap      []lsclient.ModelInfo
		depNames        []string
		depSummaries    []string
		ctxRefSummary   []string
		seededBB        []BlackboardEntry
		readOnly        bool
		ddpPrior        int
		dagDepth        int
		swarmDepth      int
		critRemain      int
		onCritPath      bool
		fanOut          int
		transFanOut     int
		queueSnap       RouteQueueBreakdown
		liveWorkers     int
		strictCF        bool
		annealMode      string
		memAgent        string
		reqAgent        string
		taskPurpose     string
		rootSwarmIDPre  string
		curBucketID     string
		ownedCount      int
		distinctPkgs    int
		onCritCutVertex bool
		noWidthDowngPre bool
	)

	ls.mu.RLock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.RUnlock()
		return nil, nil
	}
	backend, trafficSrc := c.mgr.taperBackendLocked(ls)
	if !backend.Available() {
		ls.mu.RUnlock()
		return nil, nil
	}
	pol = c.effectivePolicyLocked(ls)
	if !isTaperEnabledMode(pol.Mode) || !pol.StartRoutingEnabled {
		ls.mu.RUnlock()
		return nil, nil
	}
	normTask := sanitizeName(taskName)
	rec := ls.aggregate.Task(normTask)
	if rec == nil {
		rec = ls.aggregate.Task(strings.TrimSpace(taskName))
	}
	normMem := normalizeMemberName(memberName)
	mem := ls.aggregate.Member(normMem)
	if rec == nil || mem == nil || isMemberProtectedFromStartTaper(mem) || isMemberHardPinnedFromTaper(mem) {
		ls.mu.RUnlock()
		return nil, nil
	}
	if !isStartEvalClaimableStatus(rec.Status) || c.mgr.checkObligationLocked(ls, mem, rec) != nil {
		ls.mu.RUnlock()
		return nil, nil
	}
	cat, cpGroup = classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, rec.ReadOnly, pol.AllowLiteTail)
	if cat == "" {
		ls.mu.RUnlock()
		return nil, nil
	}

	curEnum = mem.ModelEnum
	curLabel = mem.ModelLabel
	curRequested = mem.ModelRequested
	curConvID = mem.ConversationID
	memRole = mem.Role
	memQuotaClass = mem.QuotaClass
	memExplicit = mem.ExplicitModelPin
	memAllowSpill = mem.AllowSpillover
	memScout = isTrivialReadOnlyScoutMemberOrTask(mem, rec)
	taskGen = rec.Generation
	taskCostTier = rec.CostTier
	readOnly = rec.ReadOnly
	ddpPrior = rec.GraphDifficultyPrior
	if backend.Resident && trafficSrc == DecisionTrafficSourceLive {
		ddpPrior = c.mgr.durationPriorLocked(ls, rec, ddpPrior)
	}
	durationDelta := int8(ddpPrior - rec.GraphDifficultyPrior)
	isRework = routing.IsReworkStart(rec.Generation, rec.Status, mem.AnnealBlockedGen)
	maxRank = ls.maxCostTierRankLocked()
	if memScout && (maxRank <= 0 || maxRank > 2) {
		maxRank = 2
	}
	if c.mgr.bucketCtrl != nil {
		modelsSnap = c.mgr.bucketCtrl.ModelsSnapshot()
	}

	dagSnap := &SwarmSnapshot{
		Tasks:     ls.aggregate.Tasks(),
		TaskOrder: ls.aggregate.TaskOrder(),
	}
	dagDepth, swarmDepth, critRemain, onCritPath, fanOut, transFanOut = computeTaskStartDAGMetricsLocked(dagSnap, rec.Name)
	rootSwarmIDPre = resolveRootSwarmIDLocked(ls)
	onCritCutVertex = isTaskCriticalCutVertexLocked(dagSnap, rec.Name, critRemain, onCritPath, fanOut, transFanOut)
	noWidthDowngPre = isTaskRecordMultiFileConcurrency(ls.swarmID, rec)

	for _, d := range rec.PendingDeps {
		upName := nonEmpty(d.TaskName, d.Input)
		if upName == "" {
			continue
		}
		depNames = append(depNames, upName)
		if up := dagSnap.Tasks[sanitizeName(upName)]; !backend.Resident && up != nil {
			sum := truncateText(up.ReportSummary, 90)
			if sum != "" {
				depSummaries = append(depSummaries, fmt.Sprintf("%s(gen=%d,ddp=%+d): %s", up.Name, up.Generation, up.GraphDifficultyPrior, sum))
			} else {
				depSummaries = append(depSummaries, fmt.Sprintf("%s(status=%s,gen=%d,ddp=%+d)", up.Name, up.Status, up.Generation, up.GraphDifficultyPrior))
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

	var (
		budgetRemPct     float64
		budgetConfigured bool
	)
	if bud := ls.aggregate.Budget(); bud != nil && bud.MaxTokens > 0 {
		budgetConfigured = true
		used := bud.UsedTokens
		if used < bud.MaxTokens {
			budgetRemPct = 100.0 * float64(bud.MaxTokens-used) / float64(bud.MaxTokens)
		}
	}
	quotaConfigured, quotaRemPct, quotaRecent429s, quotaCongested := c.liveQuotaPressureSnapshot(modelsSnap, curEnum, curLabel, curRequested, c.nowUTC())

	in = decisions.TaskStartRouterInput{
		SwarmID:              ls.aggregate.SwarmID(),
		TaskName:             rec.Name,
		Purpose:              rec.Purpose,
		AcceptanceCriteria:   rec.AcceptanceCriteria,
		Role:                 mem.Role,
		DefaultModel:         nonEmpty(curLabel, nonEmpty(curEnum, curRequested)),
		ExperimentCategory:   cat,
		CheckpointGroup:      cpGroup,
		CostTier:             nonEmpty(rec.CostTier, mem.CostTier),
		OwnedPaths:           slices.Clone(rec.OwnedPaths),
		ReadPaths:            slices.Clone(rec.ReadPaths),
		DependsOn:            depNames,
		BudgetRemainingPct:   budgetRemPct,
		QuotaRemainingPct:    quotaRemPct,
		Generation:           rec.Generation,
		GraphDifficultyPrior: ddpPrior,
		DownstreamCount:      fanOut,
		DAGDepth:             dagDepth,
		SwarmDepth:           swarmDepth,
		QuotaRecent429s:      quotaRecent429s,
		ReadOnly:             rec.ReadOnly,
		BudgetConfigured:     budgetConfigured,
		QuotaConfigured:      quotaConfigured,
		QuotaCongested:       quotaCongested,
		OnCriticalPath:       onCritPath,
	}
	// Evaluate complexity from the TASK's own signals (rec.CostTier, OwnedPaths,
	// multi-package radius, keywords, DDP, fan-out), never inheriting the member's
	// current model CostTier (which would block intentional start step-downs on pro-next workers).
	compIn := TaskStartComplexityInputFromPromptInput(in)
	compIn.CostTier = rec.CostTier
	complexity := AssessTaskStartComplexity(compIn)
	canonicalTaskName := rec.Name
	queueSnap = c.mgr.computeRouteQueueBreakdownLocked(ls, mem)
	liveWorkers, _ = ls.aggregate.LiveRoleCounts(IsWorkerLikeRole)
	strictCF = ls.aggregate.RequireStrictCrossFamily()
	annealMode = ls.aggregate.AnnealingMode()
	memAgent = mem.Agent
	reqAgent = rec.RequiredAgent
	taskPurpose = rec.Purpose
	ownedCount = len(rec.OwnedPaths)
	distinctPkgs = countDistinctPathDirs(rec.OwnedPaths)
	curBucketID = mem.BucketID
	ls.mu.RUnlock()

	if !backend.Resident {
		// Collect upstream blackboard contracts/hazards strictly outside ls.mu.
		var contractSnippets []string
		seenBB := make(map[string]struct{})
		addBB := func(e BlackboardEntry) {
			if e.Kind != BlackboardKindContract && e.Kind != BlackboardKindInterfaceReservation && e.Kind != BlackboardKindHazard {
				return
			}
			if _, dup := seenBB[e.ID]; dup {
				return
			}
			seenBB[e.ID] = struct{}{}
			contractSnippets = append(contractSnippets, fmt.Sprintf("[%s/%s] %s", e.Kind, e.Domain, truncateText(e.Title, 64)))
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

		var ucParts []string
		ucParts = append(ucParts, fmt.Sprintf("dag_depth=%d/%d critical_path=%t(rem=%d) fan_out=%d(trans=%d) ddp_prior=%+d",
			dagDepth, swarmDepth, onCritPath, critRemain, fanOut, transFanOut, ddpPrior))
		if len(complexity.Signals) > 0 {
			ucParts = append(ucParts, fmt.Sprintf("start_complexity=%s(%s)", complexity.EffectiveCostTier, strings.Join(complexity.Signals, ",")))
		}
		if len(contractSnippets) > 0 {
			if len(contractSnippets) > 5 {
				contractSnippets = contractSnippets[:5]
			}
			ucParts = append(ucParts, "contracts="+strings.Join(contractSnippets, "; "))
		}
		if len(depSummaries) > 0 {
			if len(depSummaries) > 4 {
				depSummaries = depSummaries[:4]
			}
			ucParts = append(ucParts, "upstreams="+strings.Join(depSummaries, "; "))
		}
		if len(ctxRefSummary) > 0 {
			if len(ctxRefSummary) > 4 {
				ctxRefSummary = ctxRefSummary[:4]
			}
			ucParts = append(ucParts, "refs="+strings.Join(ctxRefSummary, "; "))
		}
		in.UpstreamContext = strings.Join(ucParts, " | ")
	}

	c.syncUsageTrackerBaselineOffLock(ctx, curConvID)

	if c.mgr.ls != nil {
		mCtx, mCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		if fresh, _ := fetchBucketCatalog(mCtx, c.mgr.ls, c.mgr.bucketCtrl, driverModelProfile(c.mgr.ls)); len(fresh) > 0 {
			modelsSnap = fresh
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
	baseProfile := baselineStartProfileForModel(cat, cpGroup, curEnum, curLabel, curRequested)
	p2Exp := c.mgr.ResolvePhase2Exposure(nonEmpty(rootSwarmIDPre, swarmID), canonicalTaskName)

	if ctx == nil {
		ctx = context.Background()
	}
	evalTimeout := time.Duration(pol.SyncDecisionTimeoutMs) * time.Millisecond
	if evalTimeout <= 0 {
		evalTimeout = time.Duration(DefaultTaperSyncDecisionTimeoutMs) * time.Millisecond
	}
	evalCtx, cancel := context.WithTimeout(ctx, evalTimeout)
	defer cancel()

	c.mgr.recordTaperEvaluation(trafficSrc, decisions.HookTaskStartRouter)
	res, evalErr := backend.EvaluateStart(evalCtx, in, isRework, decisions.ShadowMeta{
		SwarmID:       swarmID,
		TaskName:      canonicalTaskName,
		RunID:         swarmID,
		NodeID:        canonicalTaskName,
		BaselineLabel: baseProfile,
	})
	if evalErr != nil || res.Blocked {
		return nil, evalErr
	}

	preArbiterProfile := baseProfile
	chosenProfile, chosenConf, hasChoice := res.ChoiceAnswer("start_profile")
	postArbiterProfile := nonEmpty(chosenProfile, baseProfile)
	curFam := inferModelFamily(curLabel, curEnum, curRequested)
	primaryHeadroomOK := c.primaryRank3HeadroomOK(modelsSnap, driverModelProfile(c.mgr.ls), curFam, memQuotaClass, memRole)
	evalNow := c.nowUTC()
	if c.mgr != nil && c.mgr.bucketCtrl != nil {
		evalNow = c.mgr.bucketCtrl.now().UTC()
	}
	rawStartProfile := nonEmpty(chosenProfile, baseProfile)
	e1Dec := evaluatePhase2E1StartRelief(
		p2Exp,
		modelsSnap,
		c.mgr.bucketCtrl,
		c.mgr.CongestionSnapshot(),
		driverModelProfile(c.mgr.ls),
		evalNow,
		queueSnap.Ready,
		taskCostTier,
		taskGen,
		isRework,
		memExplicit && !memAllowSpill,
		strictCF,
		noWidthDowngPre,
		ddpPrior,
		complexity,
		onCritCutVertex,
		ownedCount,
		distinctPkgs,
		rawStartProfile,
		curFam,
		memQuotaClass,
		memRole,
	)
	if !hasChoice || chosenProfile == "" {
		if complexity.HasStrongComplexitySignals && primaryHeadroomOK && !e1Dec.Granted {
			chosenProfile = complexity.Profile
		} else {
			chosenProfile = baseProfile
		}
		chosenConf = res.Observation.Confidence
	}
	initDiff, _, _, _ := res.ScoreAnswer("initial_difficulty")
	expectMidTaskTaper, _, _, _ := res.NoulAnswer("expect_mid_task_taper")

	curRank := InferModelCostRank(curLabel, curEnum, curRequested)
	floorRank := annealMinRank(taskCostTier)
	rankFloorReason := "none"
	if floorRank > 0 {
		rankFloorReason = "cost_tier:" + taskCostTier
	}
	if memExplicit && !memAllowSpill {
		floorRank = curRank
		rankFloorReason = "hard_pinned"
	} else if e1Dec.Granted {
		rankFloorReason = placement.Phase2E1RankFloorReason
	} else if complexity.HasStrongComplexitySignals && primaryHeadroomOK {
		effMinRank := complexity.MinRank
		if maxRank > 0 && effMinRank > maxRank {
			effMinRank = maxRank
		}
		if effMinRank > floorRank {
			floorRank = effMinRank
			rankFloorReason = "complexity_signals"
			if len(complexity.Signals) > 0 {
				rankFloorReason += ":" + strings.Join(complexity.Signals, ",")
			}
		}
	}
	if isRework && curRank > floorRank {
		floorRank = curRank
		rankFloorReason = "rework_no_stepdown"
	}

	var target TaperRungDecision
	shouldSwitch := false
	if routing.ShouldActuate(pol.Mode, arm) && !(memExplicit && !memAllowSpill) {
		tReq := TaperRungRequest{
			CurrentEnum:      curEnum,
			CurrentLabel:     curLabel,
			CurrentRequested: curRequested,
			Role:             memRole,
			QuotaClass:       memQuotaClass,
			ModelProfile:     driverModelProfile(c.mgr.ls),
			Models:           modelsSnap,
			Buckets:          c.mgr.bucketCtrl,
			Congestion:       c.mgr.CongestionSnapshot(),
			Now:              evalNow,
			MaxCostTierRank:  maxRank,
			ReadOnly:         readOnly,
			AllowLiteTail:    pol.AllowLiteTail,
		}
		// Pre-claim task_start_router complexity signals take precedence ahead of
		// Headroom x TTR so genuinely complex/critical tasks start on rank >= 3
		// whenever primary quota headroom >= ComplexDemoteFloorPct() (default 20%).
		if complexity.HasStrongComplexitySignals && primaryHeadroomOK && !e1Dec.Granted && isBelowRank3StartProfile(chosenProfile) {
			chosenProfile = complexity.Profile
		}
		if dec, ok := selectStartProfileRung(tReq, cat, cpGroup, chosenProfile, isRework, floorRank, curRank); ok &&
			!strings.EqualFold(dec.Enum, curEnum) {
			if routing.PassesRankFloor(curRank, dec.CostRank, floorRank) {
				isStepUp := isStartTaperStepUp(cat, cpGroup, curEnum, curLabel, curRequested, dec)
				if chosenConf >= minConfForStartSwitch(pol, cat, isStepUp) {
					target = dec
					shouldSwitch = true
				}
			}
		}
	}
	postRuleProfile := chosenProfile

	notes := fmt.Sprintf("ddp_prior=%+d depth=%d/%d fan_out=%d", ddpPrior, dagDepth, swarmDepth, fanOut)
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
	}
	prep := &startRouterPrepared{
		SwarmID:            swarmID,
		TaskName:           canonicalTaskName,
		MemberName:         normMem,
		ExperimentID:       expID,
		Category:           cat,
		CheckpointGroup:    cpGroup,
		Arm:                arm,
		Mode:               pol.Mode,
		Strategy:           strategyForCategory(cat),
		StartProfile:       chosenProfile,
		BaselineProfile:    baseProfile,
		StartDecisionID:    res.DecisionID,
		Notes:              notes,
		Target:             target,
		EvaluatedAt:        c.nowUTC(),
		TaskGen:            taskGen,
		InitialDifficulty:  initDiff,
		StartConfidence:    chosenConf,
		DurationDelta:      durationDelta,
		ShouldSwitch:       shouldSwitch,
		ExpectMidTaskTaper: expectMidTaskTaper,
	}

	c.mgr.recordPhase2PreparedE1(swarmID, canonicalTaskName, normMem, taskGen, e1Dec.Granted)
	c.mu.Lock()
	if c.preparedStarts == nil {
		c.preparedStarts = make(map[taperStartKey]*startRouterPrepared)
	}
	c.preparedStarts[taperStartKey{swarmID: swarmID, taskName: canonicalTaskName, memberName: normMem}] = prep
	c.mu.Unlock()

	if c.mgr.resolveTelemetryStore() != nil {
		nowEval := evalNow
		baseModel := nonEmpty(curEnum, nonEmpty(curRequested, curLabel))
		baseBucket := curBucketID
		if baseBucket == "" && c.mgr.bucketCtrl != nil && baseModel != "" {
			baseBucket = c.mgr.bucketCtrl.BucketForModel(baseModel, curLabel)
		}
		baseOp := "prepared_start_keep"
		if shouldSwitch && target.Enum != "" {
			baseModel = target.Enum
			baseBucket = nonEmpty(target.BucketID, baseBucket)
			baseOp = "prepared_start_switch"
		}
		cascReq := CascadeRequest{
			Requested:                nonEmpty(curRequested, curEnum),
			Role:                     memRole,
			QuotaClass:               memQuotaClass,
			CostTier:                 nonEmpty(complexity.EffectiveCostTier, taskCostTier),
			DeclaredCostTier:         taskCostTier,
			CurrentEnum:              curEnum,
			CurrentLabel:             curLabel,
			SwarmID:                  nonEmpty(rootSwarmIDPre, swarmID),
			TaskName:                 canonicalTaskName,
			WorkerWidth:              liveWorkers,
			GraphDifficultyPrior:     ddpPrior,
			StrictPin:                memExplicit && !memAllowSpill,
			AllowSpillover:           memAllowSpill,
			RequireStrictCrossFamily: strictCF,
			Buckets:                  c.mgr.bucketCtrl,
			ModelProfile:             driverModelProfile(c.mgr.ls),
			Congestion:               c.mgr.CongestionSnapshot(),
			Now:                      nowEval,
		}
		guideWork := modelGuideWork(RoleWorker, taskCostTier, readOnly, reqAgent, canonicalTaskName, taskPurpose)
		elig, rej, buckets := BuildRouteCandidatesAndBuckets(modelsSnap, c.mgr.bucketCtrl, cascReq.Congestion, cascReq, &guideWork, floorRank, isRework, curRank, nowEval)
		psSnap := RouteDecisionSnapshot{
			CreatedAt:            nowEval,
			EligibleCandidates:   elig,
			RejectedCandidates:   rej,
			Buckets:              buckets,
			DecisionID:           nonEmpty(res.DecisionID, newRouteDecisionID(RouteEntryPreparedStart, nowEval)),
			SwarmID:              swarmID,
			TaskName:             canonicalTaskName,
			MemberName:           normMem,
			EntryPoint:           RouteEntryPreparedStart,
			Role:                 memRole,
			DeclaredCostTier:     taskCostTier,
			EffectiveCostTier:    nonEmpty(complexity.EffectiveCostTier, taskCostTier),
			PreArbiterProfile:    preArbiterProfile,
			PostArbiterProfile:   postArbiterProfile,
			PostRuleProfile:      postRuleProfile,
			RankFloorReason:      rankFloorReason,
			CurrentModel:         nonEmpty(curEnum, nonEmpty(curRequested, curLabel)),
			BaselineModel:        baseModel,
			BaselineBucket:       baseBucket,
			BaselineOperator:     baseOp,
			ExperimentID:         expID,
			AssignedArm:          arm,
			SpecialistIDs:        formatRouteSpecialistIDs(memAgent, reqAgent),
			ResolvedFlags:        CollectAllowlistedRouteFlags(pol.Mode, annealMode, ShadowWindowPolicyEnabled(), false, false, strictCF, pol.StartRoutingEnabled),
			Queue:                queueSnap,
			Generation:           taskGen,
			MemberRank:           curRank,
			OwnedPathsCount:      ownedCount,
			DistinctPkgs:         distinctPkgs,
			WorkerWidth:          liveWorkers,
			GraphDifficultyPrior: ddpPrior,
			EffectiveRankFloor:   floorRank,
			ReadOnly:             readOnly,
			HardPinned:           memExplicit && !memAllowSpill,
			IsRework:             isRework,
			FlagActuallyRead:     expID != "",
		}
		ApplyPhase2ExposureToSnapshot(&psSnap, p2Exp, e1Dec.Granted)
		c.mgr.RecordRouteDecisionSnapshot(psSnap)
	}

	return prep, nil
}

func (c *dynamicModelController) resolveApplicablePreparedStartLocked(
	ls *liveSwarm,
	caller, taskName, assignee string,
) (*startRouterPrepared, *MemberRecord, *TaskRecord, int, bool) {
	if c == nil || c.mgr == nil || ls == nil || !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		return nil, nil, nil, 0, false
	}
	pol := c.effectivePolicyLocked(ls)
	if !isTaperEnabledMode(pol.Mode) || !pol.StartRoutingEnabled || !isTaperActuatingMode(pol.Mode) {
		return nil, nil, nil, 0, false
	}
	normAssignee := normalizeMemberName(assignee)
	if normAssignee == "" {
		normAssignee = normalizeMemberName(caller)
	}
	mem := ls.aggregate.Member(normAssignee)
	if mem == nil || mem.State == MemberStateKilled || isMemberProtectedFromStartTaper(mem) || isMemberHardPinnedFromTaper(mem) {
		return nil, nil, nil, 0, false
	}
	normTask := sanitizeName(taskName)
	if normTask == "" {
		return nil, nil, nil, 0, false
	}
	rec := ls.aggregate.Task(normTask)
	if rec == nil || !rec.PlanRegistered || IsTaskTerminalStatus(rec.Status) || rec.Status == TaskStatusWaitingHold || rec.Status == TaskStatusActive {
		return nil, nil, nil, 0, false
	}

	key := taperStartKey{swarmID: ls.aggregate.SwarmID(), taskName: rec.Name, memberName: normAssignee}
	c.mu.Lock()
	prep := c.preparedStarts[key]
	c.mu.Unlock()
	if prep == nil || prep.Applied || !prep.ShouldSwitch || prep.Arm != TaperArmTreatment ||
		prep.MemberName != normAssignee || prep.TaskGen != rec.Generation {
		return nil, nil, nil, 0, false
	}
	if c.mgr.isPhase2PreparedE1Locked(ls.aggregate.SwarmID(), rec.Name, normAssignee, rec.Generation) &&
		loadPhase2WindowPolicyConfig().Mode != placement.Phase2WindowModeCanary {
		return nil, nil, nil, 0, false
	}

	cat, cpGroup := classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, rec.ReadOnly, pol.AllowLiteTail)
	if cat == "" || cat != prep.Category || cpGroup != prep.CheckpointGroup {
		return nil, nil, nil, 0, false
	}
	if prep.Target.Enum == "" || strings.EqualFold(prep.Target.Enum, mem.ModelEnum) {
		return nil, nil, nil, 0, false
	}
	tgtCat, tgtGroup := classifyTaperCategoryAndGroup(prep.Target.Label, prep.Target.Enum, prep.Target.Alias, rec.ReadOnly, pol.AllowLiteTail)
	if tgtCat != cat || tgtGroup != cpGroup {
		return nil, nil, nil, 0, false
	}

	// Mesh Bug #3 & AnnealBlockedGen: never step down on gen>=2 rework.
	curRank := InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
	newRank := InferModelCostRank(prep.Target.Label, prep.Target.Enum, prep.Target.Alias)
	isRework := routing.IsReworkStart(rec.Generation, rec.Status, mem.AnnealBlockedGen)
	if !routing.AllowsStartTransition(curRank, newRank, annealMinRank(rec.CostTier), isRework) {
		return nil, nil, nil, 0, false
	}
	if isRework && cat == ModelExpCategoryThinkingEffort {
		rungs := currentCompiledProfile().thinkingEffortLadders[cpGroup]
		curIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, mem.ModelEnum) })
		tgtIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, prep.Target.Enum) })
		if !routing.AllowsThinkingTransition(curIdx, tgtIdx, isRework) {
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
	var (
		readOnly  bool
		canonTask string
	)
	if tn := sanitizeName(taskName); tn != "" {
		canonTask = tn
		if rec := ls.aggregate.Task(tn); rec != nil {
			canonTask = rec.Name
			readOnly = rec.ReadOnly
		}
	} else if raw := strings.TrimSpace(taskName); raw != "" {
		canonTask = raw
		if rec := ls.aggregate.Task(raw); rec != nil {
			canonTask = rec.Name
			readOnly = rec.ReadOnly
		}
	}
	cat, _ := classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, readOnly, pol.AllowLiteTail)
	if cat == "" {
		return false
	}
	if canonTask != "" {
		swarmID := ls.aggregate.SwarmID()
		expID := EffectiveExperimentID(pol)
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
	fam = nonEmpty(prep.Target.Family, inferModelFamily(prep.Target.Label, prep.Target.Enum, prep.Target.Alias))
	return prep.Target.BucketID, fam, true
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

func isStartTaperStepUp(cat, cpGroup, curEnum, curLabel, curRequested string, target TaperRungDecision) bool {
	prof := currentCompiledProfile()
	if cat == ModelExpCategoryThinkingEffort {
		rungs := prof.thinkingEffortLadders[cpGroup]
		ce, _, _ := resolveTaperModelIdentityWithProfile(prof, curLabel, curEnum, curRequested)
		if ce == "" {
			ce = strings.ToUpper(strings.TrimSpace(curEnum))
		}
		curIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, ce) })
		tgtIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, target.Enum) })
		if curIdx >= 0 && tgtIdx >= 0 {
			return tgtIdx < curIdx
		}
	}
	curRank := InferModelCostRank(curLabel, curEnum, curRequested)
	tgtRank := target.CostRank
	if tgtRank <= 0 {
		tgtRank = InferModelCostRank(target.Label, target.Enum, target.Alias)
	}
	return tgtRank > curRank
}

func (c *dynamicModelController) applyPreparedTaskStartLocked(ls *liveSwarm, caller string, req ClaimTaskRequest) {
	prep, mem, _, newRank, ok := c.resolveApplicablePreparedStartLocked(ls, caller, req.TaskName, req.Assignee)
	if !ok || prep == nil || mem == nil {
		return
	}
	now := c.nowUTC()
	prevEnumRaw, prevLabelRaw, prevReqRaw := mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
	prevEnum := nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
	prevModel := nonEmpty(mem.ModelRequested, nonEmpty(mem.ModelEnum, mem.ModelLabel))
	stepUp := isStartTaperStepUp(prep.Category, prep.CheckpointGroup, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, prep.Target)
	nextMem, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
		Expected:      lifecycle.ObserveMemberModel(mem),
		Kind:          lifecycle.ModelTaperStart,
		Requested:     prep.Target.Alias,
		Enum:          prep.Target.Enum,
		Label:         prep.Target.Label,
		Family:        nonEmpty(prep.Target.Family, inferModelFamily(prep.Target.Label, prep.Target.Enum, prep.Target.Alias)),
		CostTier:      CostTierFromRank(newRank),
		BucketID:      prep.Target.BucketID,
		UpdateBucket:  true,
		StepUp:        stepUp,
		PreviousModel: prevModel,
		Now:           now,
	})
	if err != nil {
		return
	}
	if nextMem != nil && c.mgr != nil {
		c.mgr.OnExperimentModelSwitchLocked(ls, ls.aggregate.Task(req.TaskName), nextMem, prevEnumRaw, prevLabelRaw, prevReqRaw, now)
	}
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMember(mem.Name)
	ls.dirtySet.MarkMeta()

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
	if isLiteralLiteToken(label, enum, requested) {
		return 1
	}
	if r, ok := InferClaudeModelRank(label, enum, requested); ok {
		return r
	}
	if r, ok := InferOpenCodeModelRank(label, enum, requested); ok {
		return r
	}
	if prof != nil {
		if e, ok := prof.lookupAny(enum, requested, label); ok && e.rank > 0 {
			return e.rank
		}
	}
	if r, ok := InferCodexModelRank(label, enum, requested); ok {
		return r
	}
	if r, ok := InferCursorModelRank(label, enum, requested); ok {
		return r
	}
	for _, r := range publicRankRules {
		if containsAny(combined, r.subs...) {
			return r.rank
		}
	}
	return 0
}

func classifyStartSwitchDirectionAndRanks(prep *startRouterPrepared) (dir, switchKind string, fromRank, toRank int) {
	prof := currentCompiledProfile()
	fromRank = inferExplicitStartRank(prof, "", prep.AppliedFromModel, prep.AppliedFromModel)
	toRank = prep.Target.CostRank
	if toRank <= 0 {
		toRank = inferExplicitStartRank(prof, prep.Target.Label, prep.AppliedToModel, prep.Target.Alias)
	}

	if prep.Category == ModelExpCategoryThinkingEffort {
		rungs := prof.thinkingEffortLadders[prep.CheckpointGroup]
		fromEnum, _, _ := resolveTaperModelIdentityWithProfile(prof, "", prep.AppliedFromModel, prep.AppliedFromModel)
		if fromEnum == "" {
			fromEnum = strings.ToUpper(strings.TrimSpace(prep.AppliedFromModel))
		}
		toEnum, _, _ := resolveTaperModelIdentityWithProfile(prof, prep.Target.Label, prep.AppliedToModel, prep.Target.Alias)
		if toEnum == "" {
			toEnum = strings.ToUpper(strings.TrimSpace(prep.AppliedToModel))
		}
		curIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, fromEnum) })
		tgtIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, toEnum) })
		if curIdx >= 0 && tgtIdx >= 0 && curIdx != tgtIdx {
			if tgtIdx < curIdx {
				return decisions.TaperDirectionUp, decisions.TaperSwitchKindColdStartUpgrade, fromRank, toRank
			}
			return decisions.TaperDirectionDown, decisions.TaperSwitchKindColdStartDowngrade, fromRank, toRank
		}
	}

	if fromRank > 0 && toRank > 0 && fromRank != toRank {
		if toRank > fromRank {
			return decisions.TaperDirectionUp, decisions.TaperSwitchKindColdStartUpgrade, fromRank, toRank
		}
		return decisions.TaperDirectionDown, decisions.TaperSwitchKindColdStartDowngrade, fromRank, toRank
	}
	return decisions.TaperDirectionUnknown, decisions.TaperSwitchKindUnknown, fromRank, toRank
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
		At:         at,
		Action:     taperActionStart,
		FromModel:  prep.AppliedFromModel,
		ToModel:    prep.AppliedToModel,
		Reason:     prep.Target.Note,
		DecisionID: prep.StartDecisionID,
		Direction:  dir,
		SwitchKind: switchKind,
		Confidence: prep.StartConfidence,
		FromRank:   fromRank,
		ToRank:     toRank,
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
		CostTier:             in.CostTier,
		Role:                 in.Role,
		Purpose:              in.Purpose,
		AcceptanceCriteria:   in.AcceptanceCriteria,
		OwnedPaths:           in.OwnedPaths,
		ReadPaths:            in.ReadPaths,
		GraphDifficultyPrior: in.GraphDifficultyPrior,
		DownstreamCount:      in.DownstreamCount,
		ReadOnly:             in.ReadOnly,
	}
}

var (
	startComplexityConcurrencyTokens = []string{"concurrent", "concurrency", "goroutine", "mutex", "rwmutex", "atomic", "deadlock", "data race", "race-free", "synchroniz", "lock-free"}
	startComplexitySQLiteTokens      = []string{"sqlite", "wal ", "wal-mode", "transaction", "schema migration", "sharded"}
	startComplexityCryptoTokens      = []string{"crypto", "paillier", "ed25519", "ecdsa", "hmac", "sha256", "zero-knowledge", "encrypt", "decrypt"}
	startComplexitySplitTokens       = []string{"cut-vertex", "articulation", "narrow-waist", "min-width", "bottleneck", "cross-package", "multi-package", "refactor"}
)

func containsAnyComplexityToken(text string, tokens []string) bool {
	for _, tok := range tokens {
		if strings.Contains(text, tok) {
			return true
		}
	}
	return false
}

// AssessTaskStartComplexity deterministically scores pre-claim task complexity from
// cost_tier, len(owned_paths), multi-package blast radius, concurrency/SQLite/crypto/split
// signals, and GraphDifficultyPrior ahead of Headroom x TTR quota scoring.
func AssessTaskStartComplexity(in TaskStartComplexityInput) TaskStartComplexity {
	tier := NormalizeCostTier(in.CostTier)
	ownedCount := len(in.OwnedPaths)
	pkgCount := countDistinctPathDirs(in.OwnedPaths)
	text := strings.ToLower(in.Purpose + " " + in.AcceptanceCriteria)

	var signals []string
	score := 0
	var techMatches int

	if tier == CostTierCritical {
		signals = append(signals, "cost_tier:critical")
		score += 4
	} else if tier == CostTierComplex {
		signals = append(signals, "cost_tier:complex")
		score += 2
	}

	if !in.ReadOnly {
		if ownedCount >= 5 {
			signals = append(signals, fmt.Sprintf("owned_paths:%d", ownedCount))
			score += 3
		} else if ownedCount >= 3 {
			signals = append(signals, fmt.Sprintf("owned_paths:%d", ownedCount))
			score += 2
		}
		if pkgCount >= 3 {
			signals = append(signals, fmt.Sprintf("multi_pkg:%d", pkgCount))
			score += 3
		} else if pkgCount >= 2 {
			signals = append(signals, fmt.Sprintf("multi_pkg:%d", pkgCount))
			score += 2
		}
		if containsAnyComplexityToken(text, startComplexityConcurrencyTokens) {
			signals = append(signals, "signal:concurrency")
			score += 2
			techMatches++
		}
		if containsAnyComplexityToken(text, startComplexitySQLiteTokens) {
			signals = append(signals, "signal:sqlite")
			score += 2
			techMatches++
		}
		if containsAnyComplexityToken(text, startComplexityCryptoTokens) {
			signals = append(signals, "signal:crypto")
			score += 2
			techMatches++
		}
		if containsAnyComplexityToken(text, startComplexitySplitTokens) ||
			(strings.Contains(text, "split") && (strings.Contains(text, "dag") || strings.Contains(text, "task") || strings.Contains(text, "contract"))) {
			signals = append(signals, "signal:split")
			score += 2
			techMatches++
		}
	}

	if in.GraphDifficultyPrior >= 2 {
		signals = append(signals, fmt.Sprintf("ddp:%+d", in.GraphDifficultyPrior))
		score += 3
	} else if in.GraphDifficultyPrior == 1 {
		signals = append(signals, "ddp:+1")
		score += 2
	}
	if in.DownstreamCount >= DefaultPlanLintCutVertexMinDownstream {
		signals = append(signals, fmt.Sprintf("downstream:%d", in.DownstreamCount))
		score++
	}

	hasStrong := !in.ReadOnly && (tier == CostTierCritical || ownedCount >= 3 || pkgCount >= 2 || techMatches > 0 ||
		in.GraphDifficultyPrior >= 1 || (tier == CostTierComplex && in.DownstreamCount >= DefaultPlanLintCutVertexMinDownstream))

	out := TaskStartComplexity{
		Signals:                    signals,
		DistinctOwnedPackages:      pkgCount,
		Score:                      score,
		TechSignalMatches:          techMatches,
		HasStrongComplexitySignals: hasStrong,
	}

	switch {
	case in.ReadOnly && tier != CostTierCritical && in.GraphDifficultyPrior < 2:
		if tier == CostTierComplex {
			out.EffectiveCostTier = CostTierComplex
			out.Profile = "reasoning_high"
			out.MinRank = 3
		} else {
			out.EffectiveCostTier = CostTierTrivial
			out.Profile = "lite_mechanical"
			out.MinRank = 1
		}
	case tier == CostTierCritical || in.GraphDifficultyPrior >= 2 ||
		(!in.ReadOnly && score >= 5 && (tier == CostTierComplex || pkgCount >= 3 || techMatches >= 2)):
		out.EffectiveCostTier = CostTierCritical
		out.Profile = "frontier_heavy"
		out.MinRank = 4
		out.ForceRank3 = true
	case tier == CostTierComplex || hasStrong || score >= 2:
		out.EffectiveCostTier = CostTierComplex
		out.Profile = "reasoning_high"
		out.MinRank = 3
		out.ForceRank3 = true
	case tier == CostTierTrivial:
		out.EffectiveCostTier = CostTierTrivial
		out.Profile = "lite_mechanical"
		out.MinRank = 1
	default:
		out.EffectiveCostTier = CostTierStandard
		out.Profile = "fast_standard"
		out.MinRank = 2
	}
	return out
}

func isBelowRank3StartProfile(profile string) bool {
	return profile == "fast_standard" || profile == "lite_mechanical"
}

func (c *dynamicModelController) primaryRank3HeadroomOK(
	models []lsclient.ModelInfo,
	profileName, memberFamily, quotaClass, role string,
) bool {
	floorPct := ComplexDemoteFloorPct()
	if c == nil || c.mgr == nil || (len(models) == 0 && c.mgr.bucketCtrl == nil) {
		return true
	}
	if len(models) == 0 && c.mgr.bucketCtrl != nil {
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
	usesReserve := UsesVerifierReserve(quotaClass, role)
	wantFamily := strings.TrimSpace(memberFamily)
	bestKnownPct := -1.0
	anyUnknown := false
	for _, m := range models {
		if m.Disabled {
			continue
		}
		rank := 0
		if eval.prof != nil {
			rank = eval.prof.inferCostRank(m.Label, m.ModelEnum, "")
		} else {
			rank = InferModelCostRank(m.Label, m.ModelEnum, "")
		}
		if rank < 3 {
			continue
		}
		if wantFamily != "" && !strings.EqualFold(eval.familyOfModel(m), wantFamily) {
			continue
		}
		if eval.cong.IsDegraded(m.ModelEnum, m.Label) {
			continue
		}
		bv := eval.bucketOfModel(m)
		if bv == nil {
			anyUnknown = true
			continue
		}
		if !usesReserve && bv.verifierReserveActive {
			continue
		}
		if bv.expired || bv.frozen || bv.recent429s >= 2 {
			continue
		}
		if !bv.quotaKnown {
			anyUnknown = true
			continue
		}
		if bv.quotaPct > bestKnownPct {
			bestKnownPct = bv.quotaPct
		}
	}
	if bestKnownPct >= 0 {
		return bestKnownPct >= floorPct
	}
	if anyUnknown {
		return true
	}
	return false
}
