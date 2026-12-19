package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/routing"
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
		pol           DynamicModelPolicy
		in            decisions.TaskStartRouterInput
		cat           string
		cpGroup       string
		curEnum       string
		curLabel      string
		curRequested  string
		curConvID     string
		memRole       string
		memQuotaClass string
		memExplicit   bool
		memAllowSpill bool
		memScout      bool
		taskGen       uint64
		taskCostTier  string
		isRework      bool
		maxRank       int
		modelsSnap    []lsclient.ModelInfo
		depNames      []string
		depSummaries  []string
		ctxRefSummary []string
		seededBB      []BlackboardEntry
		readOnly      bool
		ddpPrior      int
		dagDepth      int
		swarmDepth    int
		critRemain    int
		onCritPath    bool
		fanOut        int
		transFanOut   int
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

	var budgetRemPct float64
	if bud := ls.aggregate.Budget(); bud != nil && bud.MaxTokens > 0 {
		used := bud.UsedTokens
		if used < bud.MaxTokens {
			budgetRemPct = 100.0 * float64(bud.MaxTokens-used) / float64(bud.MaxTokens)
		}
	}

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
		Generation:           rec.Generation,
		GraphDifficultyPrior: ddpPrior,
		DownstreamCount:      fanOut,
		ReadOnly:             rec.ReadOnly,
	}
	canonicalTaskName := rec.Name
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

	if len(modelsSnap) == 0 && c.mgr.ls != nil {
		mCtx, mCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		modelsSnap, _ = fetchBucketCatalog(mCtx, c.mgr.ls, c.mgr.bucketCtrl, "")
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

	chosenProfile, chosenConf, hasChoice := res.ChoiceAnswer("start_profile")
	if !hasChoice || chosenProfile == "" {
		chosenProfile = baseProfile
		chosenConf = res.Observation.Confidence
	}
	initDiff, _, _, _ := res.ScoreAnswer("initial_difficulty")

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
			Now:              c.nowUTC(),
			MaxCostTierRank:  maxRank,
			ReadOnly:         readOnly,
			AllowLiteTail:    pol.AllowLiteTail,
		}
		curRank := InferModelCostRank(curLabel, curEnum, curRequested)
		floorRank := annealMinRank(taskCostTier)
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

	prep := &startRouterPrepared{
		SwarmID:           swarmID,
		TaskName:          canonicalTaskName,
		MemberName:        normMem,
		ExperimentID:      expID,
		Category:          cat,
		CheckpointGroup:   cpGroup,
		Arm:               arm,
		Mode:              pol.Mode,
		Strategy:          strategyForCategory(cat),
		StartProfile:      chosenProfile,
		BaselineProfile:   baseProfile,
		StartDecisionID:   res.DecisionID,
		Notes:             fmt.Sprintf("ddp_prior=%+d depth=%d/%d fan_out=%d", ddpPrior, dagDepth, swarmDepth, fanOut),
		Target:            target,
		EvaluatedAt:       c.nowUTC(),
		TaskGen:           taskGen,
		InitialDifficulty: initDiff,
		StartConfidence:   chosenConf,
		DurationDelta:     durationDelta,
		ShouldSwitch:      shouldSwitch,
	}

	c.mu.Lock()
	if c.preparedStarts == nil {
		c.preparedStarts = make(map[taperStartKey]*startRouterPrepared)
	}
	c.preparedStarts[taperStartKey{swarmID: swarmID, taskName: canonicalTaskName, memberName: normMem}] = prep
	c.mu.Unlock()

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
	prevEnum := nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
	prevModel := nonEmpty(mem.ModelRequested, nonEmpty(mem.ModelEnum, mem.ModelLabel))
	stepUp := isStartTaperStepUp(prep.Category, prep.CheckpointGroup, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, prep.Target)
	if _, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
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
	}); err != nil {
		return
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

func buildStartSwitchEvent(prep *startRouterPrepared, fallbackAt time.Time) (decisions.TaperSwitchEvent, bool) {
	if prep == nil || !prep.Applied || prep.AppliedFromModel == "" || prep.AppliedToModel == "" ||
		strings.EqualFold(prep.AppliedFromModel, prep.AppliedToModel) {
		return decisions.TaperSwitchEvent{}, false
	}
	at := prep.AppliedAt
	if at.IsZero() {
		at = fallbackAt
	}
	return decisions.TaperSwitchEvent{
		At:         at,
		Action:     taperActionStart,
		FromModel:  prep.AppliedFromModel,
		ToModel:    prep.AppliedToModel,
		Reason:     prep.Target.Note,
		DecisionID: prep.StartDecisionID,
		Confidence: prep.StartConfidence,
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
