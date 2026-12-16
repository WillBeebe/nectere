package swarm

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/routing"
)

// maybeTriggerWatchdogTaper is called non-blockingly from swarmWatchdog.tick on
// step milestones for active local RUNNING workers and eligible remote Comlink
// workers with fresh cached progress.
func (c *dynamicModelController) maybeTriggerWatchdogTaper(w *swarmWatchdog, target watchedMember, sum lsclient.TrajectorySummary) bool {
	if c == nil || c.mgr == nil || c.closed.Load() || !target.taperEligible || target.activeTaskName == "" {
		return false
	}
	if c.mgr.JevRunner() == nil {
		return false
	}
	if activeconv.IsExecConvID(target.convID) {
		return false
	}

	var stepCount uint32
	if isComlinkConvID(target.convID) {
		if !c.isParentMidTaskComlinkEnabled(target.swarmID) {
			return false
		}
		rSnap, ok := c.latestFreshRemoteProgressForTask(target.swarmID, target.memberName, target.activeTaskName, 0)
		if !ok || !remoteProgressRunnableForTaper(rSnap) {
			return false
		}
		stepCount = uint32(max(0, rSnap.StepCount))
	} else {
		if sum.Killed || len(sum.WaitingSteps) > 0 {
			return false
		}
		if !strings.Contains(strings.ToUpper(sum.Status), "RUNNING") {
			return false
		}
		stepCount = sum.StepCount
	}

	pol := c.policy()
	if target.swarmPolicyMode != "" {
		pol.Mode = target.swarmPolicyMode
	}
	if !isTaperEnabledMode(pol.Mode) {
		return false
	}
	minSteps := pol.MinStepsBeforeTaper
	if target.taperMinSteps > 0 {
		minSteps = target.taperMinSteps
	}
	if int(stepCount) < minSteps {
		return false
	}
	checkInterval := pol.CheckIntervalSteps
	if target.taperCheckIntervalSteps > 0 {
		checkInterval = target.taperCheckIntervalSteps
	}

	scKey := target.swarmID + ":" + target.memberName
	c.mu.Lock()
	if _, busy := c.evalInFlight[scKey]; busy {
		c.mu.Unlock()
		return true // let the ongoing check schedule any follow-up
	}
	prevStep := c.lastEvalStep[scKey]
	if prevStep > 0 && stepCount >= prevStep && stepCount < prevStep+uint32(max(1, checkInterval)) {
		c.mu.Unlock()
		return false
	}
	c.evalInFlight[scKey] = struct{}{}
	c.lastEvalStep[scKey] = stepCount
	c.mu.Unlock()

	c.wg.Add(1)
	run := func(baseCtx context.Context) {
		defer c.wg.Done()
		defer func() {
			c.mu.Lock()
			delete(c.evalInFlight, scKey)
			c.mu.Unlock()
		}()
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		evalCtx, cancel := context.WithTimeout(baseCtx, 15*time.Second)
		defer cancel()
		switched, _, _ := c.evaluateMidTaskTaperCore(evalCtx, target.swarmID, target.activeTaskName, target.memberName, stepCount, true)
		// A checkpoint change can already include /compact. Never issue two
		// competing cancellations or a second interruption on the same tick.
		if !switched && baseCtx.Err() == nil && c.mgr.contextCompact != nil {
			c.mgr.contextCompact.maybeTriggerWatchdogCompact(w, target, sum)
		}
	}
	if w != nil && w.Watchdog != nil {
		w.Go(run)
	} else {
		go run(context.Background())
	}
	return true
}

// MaybeEvaluateMidTaskTaper inspects live Antigravity LS SessionState for an active
// local worker, evaluates HookModelTaper via ShadowRunner.EvaluateSync, enforces
// SafeStepGate (never interrupting WaitingSteps/ActiveMutatingTool/ReportingWork,
// waiting <=5s grace), suppresses watchdog 35s IDLE stall recovery via
// taperInFlight, interrupts with CancelCascadeInvocation(ctx, convID, false),
// waits IDLE <=4s, re-checks Active & same Generation under ls.mu to defeat
// report-race TOCTOU, commits MemberRecord & board system entry, and sends an
// idempotent continuation prompt with the new PlanModel.
func (c *dynamicModelController) MaybeEvaluateMidTaskTaper(ctx context.Context, swarmID, taskName, memberName string) (switched bool, action string, err error) {
	if c == nil || c.mgr == nil || c.closed.Load() {
		return false, "", nil
	}
	scKey := swarmID + ":" + normalizeMemberName(memberName)
	c.mu.Lock()
	if _, busy := c.evalInFlight[scKey]; busy {
		c.mu.Unlock()
		return false, "", nil
	}
	c.evalInFlight[scKey] = struct{}{}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.evalInFlight, scKey)
		c.mu.Unlock()
	}()
	return c.evaluateMidTaskTaperCore(ctx, swarmID, taskName, memberName, 0, false)
}

func (c *dynamicModelController) evaluateMidTaskTaperCore(
	ctx context.Context,
	swarmID, taskName, memberName string,
	hintStepCount uint32,
	fromWatchdog bool,
) (switched bool, action string, err error) {
	if c == nil || c.mgr == nil || c.closed.Load() {
		return false, "", nil
	}
	if c.mgr.JevRunner() == nil {
		return false, "", nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ls, err := c.mgr.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return false, "", err
	}

	normMem := normalizeMemberName(memberName)
	var (
		pol           DynamicModelPolicy
		convID        string
		snapGen       uint64
		canonTask     string
		purpose       string
		criteria      string
		ownedPaths    []string
		readOnly      bool
		taskCostTier  string
		isRemote      bool
		comlinkPeer   string
		curEnum       string
		curLabel      string
		curRequested  string
		memRole       string
		memQuota      string
		memExplicit   bool
		memAllowSpill bool
		memScout      bool
		annealBlocked uint64
		lastSwitchAt  time.Time
		maxRank       int
		ddpPrior      int
		budgetRemPct  float64
		modelsSnap    []lsclient.ModelInfo
		cat           string
		cpGroup       string
		arm           string
		startedAt     time.Time
		priorSwitches int
		switchesInGen int
		prevStep      uint32
		prevCalls     int
	)

	now := c.nowUTC()
	ls.mu.RLock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.RUnlock()
		return false, "", nil
	}
	runner, trafficSrc := c.mgr.taperRunnerLocked(ls)
	if runner == nil {
		ls.mu.RUnlock()
		return false, "", nil
	}
	pol = c.effectivePolicyLocked(ls)
	if !isTaperEnabledMode(pol.Mode) {
		ls.mu.RUnlock()
		return false, "", nil
	}
	mem := ls.aggregate.Member(normMem)
	if mem == nil || mem.WaitingExplicit || isMemberProtectedFromTaper(mem, pol) {
		ls.mu.RUnlock()
		return false, "", nil
	}
	var rec *TaskRecord
	if tn := sanitizeName(taskName); tn != "" {
		rec = ls.aggregate.Task(tn)
	}
	if rec == nil && strings.TrimSpace(taskName) != "" {
		rec = ls.aggregate.Task(strings.TrimSpace(taskName))
	}
	if rec == nil {
		for _, tn := range ls.aggregate.TaskOrder() {
			if t := ls.aggregate.Task(tn); t != nil && t.Status == TaskStatusActive && t.Assignee == normMem {
				rec = t
				break
			}
		}
	}
	if rec == nil || rec.Status != TaskStatusActive || rec.Assignee != normMem || rec.Generation == 0 {
		ls.mu.RUnlock()
		return false, "", nil
	}
	cat, cpGroup = classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, rec.ReadOnly, pol.AllowLiteTail)
	if cat == "" {
		ls.mu.RUnlock()
		return false, "", nil
	}

	convID = mem.ConversationID
	if convID == "" {
		ls.mu.RUnlock()
		return false, "", nil
	}
	canonTask = rec.Name
	snapGen = rec.Generation
	purpose = rec.Purpose
	criteria = rec.AcceptanceCriteria
	ownedPaths = slices.Clone(rec.OwnedPaths)
	readOnly = rec.ReadOnly
	taskCostTier = rec.CostTier
	isRemote = isComlinkMember(mem)
	comlinkPeer = strings.TrimSpace(mem.ComlinkPeer)
	ddpPrior = rec.GraphDifficultyPrior
	curEnum = mem.ModelEnum
	curLabel = mem.ModelLabel
	curRequested = mem.ModelRequested
	memRole = mem.Role
	memQuota = mem.QuotaClass
	memExplicit = mem.ExplicitModelPin
	memAllowSpill = mem.AllowSpillover
	memScout = isTrivialReadOnlyScoutMemberOrTask(mem, rec)
	annealBlocked = mem.AnnealBlockedGen
	lastSwitchAt = mem.LastModelSwitchAt
	maxRank = ls.maxCostTierRankLocked()
	if memScout && (maxRank <= 0 || maxRank > 2) {
		maxRank = 2
	}
	if bud := ls.aggregate.Budget(); bud != nil && bud.MaxTokens > 0 && bud.UsedTokens < bud.MaxTokens {
		budgetRemPct = 100.0 * float64(bud.MaxTokens-bud.UsedTokens) / float64(bud.MaxTokens)
	}
	if c.mgr.bucketCtrl != nil {
		modelsSnap = c.mgr.bucketCtrl.ModelsSnapshot()
	}
	ls.mu.RUnlock()

	if _, busy := c.mgr.sessionEvaluations.LoadOrStore(convID, struct{}{}); busy {
		return false, "", nil
	}
	defer c.mgr.sessionEvaluations.Delete(convID)
	if !lastSwitchAt.IsZero() && now.Sub(lastSwitchAt) < time.Duration(pol.SwitchCooldownSec)*time.Second {
		return false, "", nil
	}

	key := taperTaskKey{swarmID: swarmID, taskName: canonTask}
	expID := DefaultTaperExperimentID

	c.mu.Lock()
	st := c.trials[key]
	if st != nil {
		if strings.TrimSpace(st.ExperimentID) != "" {
			expID = st.ExperimentID
		}
		startedAt = st.StartedAt
		priorSwitches = countMidTaskSwitches(st.Switches)
		if st.Generation == snapGen {
			switchesInGen = st.SwitchesThisGen
		}
		prevStep = st.LastCheckStep
		prevCalls = st.LastCheckCalls
	}
	c.mu.Unlock()
	arm, _ = AssignExperimentArmForExperiment(expID, swarmID+":"+canonTask, pol.TreatmentPct)
	if switchesInGen >= pol.MaxSwitchesPerGen {
		return false, "", nil
	}

	var (
		ss      *lsclient.SessionState
		priorHW lsclient.TokenUsage
	)
	if isRemote {
		rSnap, hasRemote := c.latestFreshRemoteProgressForTask(swarmID, normMem, canonTask, snapGen)
		if !hasRemote || rSnap.Killed {
			return false, "", nil
		}
		if rSnap.Peer != "" && (comlinkPeer == "" || strings.EqualFold(comlinkPeer, "auto")) {
			comlinkPeer = rSnap.Peer
		}
		ss = remoteProgressToSessionState(rSnap, convID)
		if ss.ReportingWork {
			return false, "", nil
		}
	} else {
		var ssErr error
		ss, ssErr = c.fetchSessionState(ctx, convID)
		if ssErr != nil || ss == nil {
			return false, "", ssErr
		}
		if ss.ReportingWork {
			return false, "", nil
		}
		if c.mgr.usageTracker != nil {
			priorHW = c.mgr.usageTracker.HighWater(convID)
		}
		if ss.Usage != nil {
			if c.mgr.usageTracker != nil {
				clamped := c.mgr.usageTracker.ApplyMonotonicUsage(convID, *ss.Usage)
				ss.Usage = &clamped
			}
		}
	}

	stepCount := uint32(max(0, ss.StepCount))
	if hintStepCount > stepCount {
		stepCount = hintStepCount
	}
	var modelCalls int
	var thinkingTok, totalTok int64

	c.mu.Lock()
	st = c.trials[key]
	if st == nil {
		initEnum := nonEmpty(curEnum, nonEmpty(curRequested, curLabel))
		st = &taperTrialState{
			SwarmID:              swarmID,
			TaskName:             canonTask,
			MemberName:           normMem,
			ConvID:               convID,
			ExperimentID:         expID,
			Category:             cat,
			CheckpointGroup:      cpGroup,
			Arm:                  arm,
			Mode:                 pol.Mode,
			Strategy:             strategyForCategory(cat),
			StartProfile:         baselineStartProfileForModel(cat, cpGroup, curEnum, curLabel, curRequested),
			BaselineProfile:      baselineStartProfileForModel(cat, cpGroup, curEnum, curLabel, curRequested),
			InitialModel:         initEnum,
			FinalModel:           initEnum,
			CurrentEnum:          curEnum,
			CurrentLabel:         curLabel,
			CurrentRequested:     curRequested,
			StartedAt:            now,
			LastAccountedUsage:   priorHW,
			Generation:           snapGen,
			MaxCostTierRank:      maxRank,
			GraphDifficultyPrior: ddpPrior,
			ReadOnly:             readOnly,
			IsRemote:             isRemote,
		}
		c.trials[key] = st
	} else if st.Generation != snapGen {
		st.Generation = snapGen
		st.SwitchesThisGen = 0
	}
	if isRemote {
		st.IsRemote = true
	}
	if ss.Usage != nil {
		accountUsageDeltaLocked(st, *ss.Usage, curEnum, curLabel, curRequested, st.IsRemote || isRemote)
	}
	modelCalls = max(st.TaskUsage.ModelCalls, st.TotalModelCalls)
	thinkingTok = st.TaskUsage.ThinkingTokens
	totalTok = st.TaskUsage.InputTokens + st.TaskUsage.OutputTokens + st.TaskUsage.CacheReadTokens
	c.mu.Unlock()

	if !routing.ShouldCheckMidTask(
		stepCount, prevStep,
		modelCalls, prevCalls,
		pol.MinStepsBeforeTaper, pol.MinModelCallsBeforeTaper,
		pol.CheckIntervalSteps, pol.CheckIntervalCalls,
		fromWatchdog,
	) {
		return false, "", nil
	}

	c.mu.Lock()
	if st := c.trials[key]; st != nil {
		st.LastCheckAt = now
		st.LastCheckStep = stepCount
		st.LastCheckCalls = modelCalls
	}
	c.mu.Unlock()

	if len(modelsSnap) == 0 && c.mgr.ls != nil {
		mCtx, mCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		modelsSnap, _ = fetchBucketCatalog(mCtx, c.mgr.ls, c.mgr.bucketCtrl, "")
		mCancel()
	}

	noTaperDown := routing.IsMidTaskTaperDownBlocked(snapGen, annealBlocked, memExplicit, memAllowSpill)

	tReq := TaperRungRequest{
		CurrentEnum:      curEnum,
		CurrentLabel:     curLabel,
		CurrentRequested: curRequested,
		Role:             memRole,
		QuotaClass:       memQuota,
		ModelProfile:     driverModelProfile(c.mgr.ls),
		Models:           modelsSnap,
		Buckets:          c.mgr.bucketCtrl,
		Congestion:       c.mgr.CongestionSnapshot(),
		Now:              now,
		MaxCostTierRank:  maxRank,
		ReadOnly:         readOnly,
		AllowLiteTail:    pol.AllowLiteTail,
	}

	var (
		nextDownDec TaperRungDecision
		hasDown     bool
		nextUpDec   TaperRungDecision
		hasUp       bool
	)
	curRank := InferModelCostRank(curLabel, curEnum, curRequested)
	floorRank := annealMinRank(taskCostTier)
	if !noTaperDown {
		switch cat {
		case ModelExpCategoryThinkingEffort:
			nextDownDec, hasDown = SelectNextThinkingRung(tReq)
		case ModelExpCategoryModelTier:
			nextDownDec, hasDown = SelectNextModelTierRung(tReq)
		}
		if hasDown && floorRank > 0 {
			downRank := nextDownDec.CostRank
			if downRank <= 0 {
				downRank = InferModelCostRank(nextDownDec.Label, nextDownDec.Enum, nextDownDec.Alias)
			}
			if downRank < floorRank && downRank < curRank {
				nextDownDec = TaperRungDecision{}
				hasDown = false
			}
		}
	}
	if !(memExplicit && !memAllowSpill) {
		switch cat {
		case ModelExpCategoryThinkingEffort:
			nextUpDec, hasUp = SelectPrevThinkingRung(tReq)
		case ModelExpCategoryModelTier:
			nextUpDec, hasUp = SelectPrevModelTierRung(tReq)
		}
	}

	// With neither direction available, only a possible graph advisory
	// justifies spending a model call. Preserve churn history for large tasks.
	if !hasDown && !hasUp && (!pol.GraphPropagationEnabled || len(ownedPaths) < defaultGraphSplitMinOwnedPaths) {
		return false, routing.ActionKeep, nil
	}
	canTaperThinking := cat == ModelExpCategoryThinkingEffort && hasDown
	canTaperModel := cat == ModelExpCategoryModelTier && hasDown
	canEscalate := hasUp

	recentTools := make([]string, 0, len(ss.RecentSteps))
	for _, rs := range ss.RecentSteps {
		if rs.ToolName != "" {
			recentTools = append(recentTools, rs.ToolName)
		} else if rs.Type != "" {
			recentTools = append(recentTools, rs.Type)
		}
	}
	phaseSummary := fmt.Sprintf("reads=%d edits=%d cmds=%d mcp=%d contract=%t; %s",
		ss.ReadSteps, ss.EditSteps, ss.CommandSteps, ss.MCPSteps, ss.ContractToolCalled, ss.LastReplyExcerpt)
	elapsedSec := int64(0)
	if !startedAt.IsZero() && !now.Before(startedAt) {
		elapsedSec = int64(now.Sub(startedAt).Seconds())
	}

	evalTimeout := time.Duration(pol.SyncDecisionTimeoutMs) * time.Millisecond
	if evalTimeout <= 0 {
		evalTimeout = time.Duration(DefaultTaperSyncDecisionTimeoutMs) * time.Millisecond
	}
	evalCtx, evalCancel := context.WithTimeout(ctx, evalTimeout)
	defer evalCancel()

	spec := decisions.BuildModelTaperPrompt(decisions.ModelTaperInput{
		SwarmID:              swarmID,
		TaskName:             canonTask,
		Purpose:              purpose,
		AcceptanceCriteria:   criteria,
		CurrentModel:         nonEmpty(curEnum, curRequested),
		CurrentModelLabel:    curLabel,
		ExperimentCategory:   cat,
		CheckpointGroup:      cpGroup,
		Strategy:             strategyForCategory(cat),
		PhaseSummary:         phaseSummary,
		RecentErrors:         ss.LastError,
		OwnedPaths:           ownedPaths,
		RecentTools:          recentTools,
		BudgetRemainingPct:   budgetRemPct,
		Generation:           snapGen,
		ElapsedSeconds:       elapsedSec,
		ThinkingTokens:       thinkingTok,
		TotalTokens:          totalTok,
		GraphDifficultyPrior: ddpPrior,
		ModelCalls:           modelCalls,
		EditCount:            ss.EditSteps,
		TestRunCount:         ss.CommandSteps,
		ErrorCount:           ss.ErrorSteps,
		PriorSwitches:        priorSwitches,
		StepCount:            stepCount,
		CanTaperThinking:     canTaperThinking,
		CanTaperModel:        canTaperModel,
		CanEscalate:          canEscalate,
		ReadOnly:             readOnly,
	})
	c.mgr.recordTaperEvaluation(trafficSrc, spec.Hook)
	res, evalErr := runner.EvaluateSync(evalCtx, spec, decisions.ShadowMeta{
		SwarmID:       swarmID,
		TaskName:      canonTask,
		RunID:         convID,
		NodeID:        normMem,
		BaselineLabel: "keep",
	})
	if evalErr != nil || res.Blocked {
		return false, "", evalErr
	}

	taperAction, conf, hasAct := res.ChoiceAnswer("taper_action")
	stillHard, _, _, hasStillHard := res.NoulAnswer("still_hard")

	recordTaperDecision := func(recAction, from, to string) {
		if res.DecisionID == "" {
			return
		}
		c.mu.Lock()
		if st := c.trials[key]; st != nil {
			st.TaperDecisionIDs = append(st.TaperDecisionIDs, taperDecisionRecord{
				DecisionID:     res.DecisionID,
				Action:         recAction,
				BaselineAction: "keep",
				FromModel:      from,
				ToModel:        to,
				Confidence:     conf,
				Generation:     snapGen,
			})
		}
		c.mu.Unlock()
	}

	// Track sustained still_hard churn and emit advisory graph_split_hint when oversized & erroring.
	if pol.GraphPropagationEnabled && ((hasStillHard && stillHard) || taperAction == "escalate") {
		var churnCount int
		c.mu.Lock()
		if st := c.trials[key]; st != nil {
			st.StillHardChurn++
			churnCount = st.StillHardChurn
		}
		c.mu.Unlock()
		if routing.ShouldEmitGraphSplitHint(churnCount, priorSwitches, len(ownedPaths), ss.RecentErrors) {
			c.maybeEmitGraphSplitHint(ls, canonTask, snapGen, len(ownedPaths), ss.RecentErrors, churnCount)
		}
	}

	actRes := routing.EvaluateMidTaskAction(routing.MidTaskActionInput{
		Category:         cat,
		RawAction:        taperAction,
		Confidence:       conf,
		MinConfThinking:  pol.MinConfThinking,
		MinConfModel:     pol.MinConfModel,
		MinConfEscalate:  pol.MinConfEscalate,
		HasAction:        hasAct,
		CanTaperThinking: canTaperThinking,
		CanTaperModel:    canTaperModel,
		CanEscalate:      canEscalate,
	})
	if !actRes.ShouldSwitch {
		recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
		return false, actRes.EffectiveAction, nil
	}

	var target TaperRungDecision
	if actRes.Direction == routing.DirectionStepUp {
		target = nextUpDec
	} else {
		target = nextDownDec
	}

	if target.Enum == "" || strings.EqualFold(target.Enum, curEnum) {
		recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
		return false, "keep", nil
	}
	// Final category-isolation check on resolved target before recording or actuating.
	tgtCat, tgtGroup := classifyTaperCategoryAndGroup(target.Label, target.Enum, target.Alias, readOnly, pol.AllowLiteTail)
	if tgtCat != cat || tgtGroup != cpGroup {
		recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
		return false, "keep", nil
	}

	recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), target.Enum)

	if !routing.ShouldActuate(pol.Mode, arm) {
		c.mu.Lock()
		if st := c.trials[key]; st != nil {
			st.ShadowSwitchCount++
			shadowNote := fmt.Sprintf("shadow:%s(%s->%s@s%d)", taperAction, nonEmpty(curEnum, curLabel), target.Enum, stepCount)
			if st.Notes == "" {
				st.Notes = shadowNote
			} else {
				st.Notes += "; " + shadowNote
			}
		}
		c.mu.Unlock()
		return false, taperAction, nil
	}

	var (
		remoteRes        RemoteMidTaskTaperResult
		interruptStart   time.Time
		flightKey        = watchdogActiveTaskKey(swarmID, canonTask, snapGen, normMem)
		remoteCompactNow bool
		remoteCkptModel  string
	)
	if isRemote {
		remoteFn := c.remoteMidTaskTaperFunc()
		if remoteFn == nil {
			return false, "", nil
		}
		curRSnap, okRemote := c.latestFreshRemoteProgressForTask(swarmID, normMem, canonTask, snapGen)
		if !okRemote || curRSnap.Killed {
			return false, "", nil
		}
		ss = remoteProgressToSessionState(curRSnap, convID)
		reporting, unsafeStep := sessionStateUnsafeToInterrupt(ss)
		if reporting {
			return false, "", nil
		}
		if unsafeStep {
			if !pol.SafeStepGate {
				return false, "", nil
			}
			grace := c.safeStepGraceTimeout
			if grace <= 0 || grace > defaultSafeStepGraceTimeout {
				grace = defaultSafeStepGraceTimeout
			}
			pollEvery := c.safeStepPollInterval
			if pollEvery <= 0 {
				pollEvery = defaultSafeStepPollInterval
			}
			deadline := time.Now().Add(grace)
			for unsafeStep {
				if reporting {
					return false, "", nil
				}
				if !activeWorkerSession(ls, canonTask, normMem, convID, snapGen) {
					return false, "", nil
				}
				rem := time.Until(deadline)
				if rem <= 0 {
					return false, "", nil
				}
				sleepFor := min(pollEvery, rem)
				select {
				case <-ctx.Done():
					return false, "", ctx.Err()
				case <-time.After(sleepFor):
				}
				nextRSnap, nextOK := c.latestFreshRemoteProgressForTask(swarmID, normMem, canonTask, snapGen)
				if !nextOK || nextRSnap.Killed {
					return false, "", nil
				}
				ss = remoteProgressToSessionState(nextRSnap, convID)
				reporting, unsafeStep = sessionStateUnsafeToInterrupt(ss)
				if reporting {
					return false, "", nil
				}
			}
		}
		if rep2, unsafe2 := sessionStateUnsafeToInterrupt(ss); rep2 || unsafe2 {
			return false, "", nil
		}
		remoteCompactNow, remoteCkptModel = c.resolveMidTaskSwitchCompact(
			ctx, key, snapGen, cat, cpGroup, tgtGroup, curLabel, curEnum, curRequested, target, ss.Usage, modelsSnap,
		)
		if !activeWorkerSession(ls, canonTask, normMem, convID, snapGen) {
			return false, "", nil
		}

		c.setTaperInFlight(flightKey)
		defer c.clearTaperInFlight(flightKey)

		interruptStart = time.Now()
		remoteTimeout := defaultRemoteTaperRPCTimeout
		if c.actionRPCTimeout > remoteTimeout {
			remoteTimeout = c.actionRPCTimeout
		}
		rCtx, rCancel := context.WithTimeout(ctx, remoteTimeout)
		var remoteErr error
		remoteRes, remoteErr = remoteFn(rCtx, RemoteMidTaskTaperRequest{
			SwarmID:          swarmID,
			Peer:             comlinkPeer,
			MemberName:       normMem,
			TaskName:         canonTask,
			ConvID:           convID,
			Action:           taperAction,
			FromModelEnum:    curEnum,
			FromModelLabel:   curLabel,
			TargetModelEnum:  target.Enum,
			TargetModelAlias: target.Alias,
			TargetModelLabel: target.Label,
			CheckpointModel:  remoteCkptModel,
			Category:         cat,
			CheckpointGroup:  cpGroup,
			DecisionID:       res.DecisionID,
			Reason:           target.Note,
			ClientMessageID:  fmt.Sprintf("nectere-taper-%s-%s-g%d-s%d-%s", swarmID, sanitizeName(canonTask), snapGen, switchesInGen+1, sanitizeName(target.Enum)),
			Generation:       snapGen,
			Confidence:       conf,
			SafeStepGate:     pol.SafeStepGate,
			Compact:          remoteCompactNow,
		})
		rCancel()
		// Fail-open on remote error or Applied==false: never commit AdaptMemberModel or TaperSwitchEvent.
		if remoteErr != nil {
			return false, "", remoteErr
		}
		if !remoteRes.Applied {
			return false, "", nil
		}
		if remoteRes.CompactSkipped {
			remoteCompactNow, remoteCkptModel = false, ""
		}
	} else {
		// SafeStepGate: re-inspect live SessionState right before interrupt (fail closed on fetch error/nil)
		// and NEVER interrupt WaitingStepCount>0, WAITING status, ActiveMutatingTool, or ReportingWork.
		curSS, ssCheckErr := c.fetchSessionState(ctx, convID)
		if ssCheckErr != nil || curSS == nil {
			return false, "", ssCheckErr
		}
		ss = curSS
		reporting, unsafeStep := sessionStateUnsafeToInterrupt(ss)
		if reporting {
			return false, "", nil
		}
		if unsafeStep {
			if !pol.SafeStepGate {
				return false, "", nil
			}
			grace := c.safeStepGraceTimeout
			if grace <= 0 || grace > defaultSafeStepGraceTimeout {
				grace = defaultSafeStepGraceTimeout
			}
			pollEvery := c.safeStepPollInterval
			if pollEvery <= 0 {
				pollEvery = defaultSafeStepPollInterval
			}
			deadline := time.Now().Add(grace)
			for unsafeStep {
				if reporting {
					return false, "", nil
				}
				if !activeWorkerSession(ls, canonTask, normMem, convID, snapGen) {
					return false, "", nil
				}
				rem := time.Until(deadline)
				if rem <= 0 {
					return false, "", nil
				}
				sleepFor := min(pollEvery, rem)
				select {
				case <-ctx.Done():
					return false, "", ctx.Err()
				case <-time.After(sleepFor):
				}
				nextSS, gErr := c.fetchSessionState(ctx, convID)
				if gErr != nil || nextSS == nil {
					return false, "", gErr
				}
				ss = nextSS
				reporting, unsafeStep = sessionStateUnsafeToInterrupt(ss)
				if reporting {
					return false, "", nil
				}
			}
		}
		if rep2, unsafe2 := sessionStateUnsafeToInterrupt(ss); rep2 || unsafe2 {
			return false, "", nil
		}

		if !activeWorkerSession(ls, canonTask, normMem, convID, snapGen) {
			return false, "", nil
		}

		// Set taperInFlight BEFORE CancelCascadeInvocation so watchdog 35s IDLE stall
		// recovery NEVER falsely fires while interrupting -> waiting IDLE -> continuing.
		c.setTaperInFlight(flightKey)
		defer c.clearTaperInFlight(flightKey)

		interruptStart = time.Now()
		cCtx, cCancel := context.WithTimeout(ctx, c.actionRPCTimeout)
		cancelErr := c.mgr.ls.CancelCascadeInvocation(cCtx, convID, false)
		cCancel()
		if cancelErr != nil {
			return false, "", cancelErr
		}

		waitLimit := c.waitIdleTimeout
		if waitLimit <= 0 || waitLimit > defaultTaperWaitIdleTimeout {
			waitLimit = defaultTaperWaitIdleTimeout
		}
		wCtx, wCancel := context.WithTimeout(ctx, waitLimit)
		timedOut, waitErr := c.mgr.ls.WaitForConversationFullyIdle(wCtx, convID, true)
		wCancel()
		if waitErr != nil || timedOut {
			if !c.confirmConversationIdle(ctx, convID) {
				return false, "", waitErr
			}
		}
	}

	localCompactNow := false
	localCkptModel := ""
	canCompactLocal := !isRemote && lsclient.SupportsContextCompact(c.mgr.ls, convID)
	if canCompactLocal {
		localCompactNow, localCkptModel = c.resolveMidTaskSwitchCompact(
			ctx, key, snapGen, cat, cpGroup, tgtGroup, curLabel, curEnum, curRequested, target, ss.Usage, modelsSnap,
		)
	}

	// TOCTOU report-race guard: re-verify task is still Active & same Generation
	// under ls.mu.Lock() before committing MemberRecord, board entry, and prompt.
	commitNow := c.nowUTC()
	var (
		prevLabel        string
		prevRawLabel     string
		prevEnum         string
		prevRequested    string
		newTaperSwitches int
		committed        bool
	)
	ls.mu.Lock()
	if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
		curPol := c.effectivePolicyLocked(ls)
		curTask := ls.aggregate.Task(canonTask)
		curMem := ls.aggregate.Member(normMem)
		if curTask != nil && curTask.Status == TaskStatusActive && curTask.Generation == snapGen && curTask.Assignee == normMem &&
			curMem != nil && curMem.ConversationID == convID && curMem.State != MemberStateKilled && !curMem.WaitingExplicit && !isMemberProtectedFromTaper(curMem, curPol) {
			if routing.CanCommitMidTaskAction(taperAction, curTask.Generation, curMem.AnnealBlockedGen, curMem.ExplicitModelPin, curMem.AllowSpillover) &&
				c.targetPassesCommitGuardsLocked(ls, curTask, curMem, target) {
				prevLabel = nonEmpty(curMem.ModelLabel, nonEmpty(curMem.ModelRequested, nonEmpty(curMem.ModelEnum, "default")))
				prevRawLabel = curMem.ModelLabel
				prevEnum = curMem.ModelEnum
				prevRequested = curMem.ModelRequested
				prevModelRef := nonEmpty(curMem.ModelRequested, nonEmpty(prevEnum, prevLabel))
				kind := lifecycle.ModelTaperMid
				boardAction := "model_tapered"
				verb := "Tapered"
				var blockGen uint64
				if taperAction == "escalate" {
					kind = lifecycle.ModelTaperEscalate
					boardAction = "model_escalated_mid_task"
					verb = "Escalated"
					blockGen = curTask.Generation
				}
				nextMem, adaptErr := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
					Expected:        lifecycle.ObserveMemberModel(curMem),
					Kind:            kind,
					Requested:       target.Alias,
					Enum:            target.Enum,
					Label:           target.Label,
					Family:          nonEmpty(target.Family, inferModelFamily(target.Label, target.Enum, target.Alias)),
					CostTier:        CostTierFromRank(target.CostRank),
					BucketID:        target.BucketID,
					UpdateBucket:    true,
					PreviousModel:   prevModelRef,
					BlockGeneration: blockGen,
					Now:             commitNow,
				})
				if adaptErr == nil && nextMem != nil {
					curMem = nextMem
					newTaperSwitches = curMem.TaperSwitches
					ls.aggregate.Touch(commitNow)
					ls.dirtySet.MarkMember(normMem)
					ls.dirtySet.MarkMeta()

					meta := map[string]string{
						"action":           taperAction,
						"category":         cat,
						"checkpoint_group": cpGroup,
						"arm":              arm,
						"from_model":       prevLabel,
						"from_enum":        prevEnum,
						"to_model":         target.Label,
						"to_enum":          target.Enum,
						"to_alias":         target.Alias,
						"decision_id":      res.DecisionID,
						"confidence":       fmt.Sprintf("%.3f", conf),
						"taper_switches":   strconv.Itoa(newTaperSwitches),
					}
					if isRemote {
						meta["remote"] = "true"
						if comlinkPeer != "" {
							meta["peer"] = comlinkPeer
						}
					}
					if target.BucketID != "" {
						meta["bucket_id"] = target.BucketID
					}
					if curMem.AnnealBlockedGen > 0 {
						meta["anneal_blocked_gen"] = strconv.FormatUint(curMem.AnnealBlockedGen, 10)
					}
					boardCompact := localCompactNow
					boardCkpt := localCkptModel
					if isRemote {
						boardCompact = remoteCompactNow
						boardCkpt = remoteCkptModel
					}
					if boardCompact {
						meta["compact"] = "true"
					}
					if boardCkpt != "" {
						meta["checkpoint_model"] = boardCkpt
					}
					_, _ = c.mgr.appendBoardLocked(ls, BoardEntry{
						Kind:     BoardKindSystem,
						Action:   boardAction,
						Author:   RoleCoordinator,
						Mentions: []string{normMem},
						TaskName: canonTask,
						Channel:  "task:" + canonTask,
						Text: fmt.Sprintf("%s @%s mid-task on %q (gen %d) from %s -> %s (%s, conf=%.2f): %s",
							verb, normMem, canonTask, snapGen, prevLabel, target.Label, target.Enum, conf, target.Note),
						Meta: meta,
					})
					c.mgr.scheduleDirtyFlushLocked(ls)

					if taperAction == "escalate" {
						c.applyDDPDeltaLocked(ls, curTask, +1, "mid_task_escalate", fmt.Sprintf("escalate:%s:%s:g%d", swarmID, canonTask, snapGen))
					}
					committed = true
				}
			}
		}
	}
	ls.mu.Unlock()

	if !committed {
		return false, "", nil
	}

	if !isRemote {
		// Snapshot and account monotonic pre-switch usage immediately before
		// SendUserCascadeMessage so pre-switch tokens are billed at the previous
		// rank and post-switch tokens start cleanly under the new rank.
		preSwitchUsage, hasPreSwitchUsage := c.snapshotMonotonicUsageOffLock(ctx, convID, ss)
		c.mu.Lock()
		if st := c.trials[key]; st != nil {
			if hasPreSwitchUsage {
				accountUsageDeltaLocked(st, preSwitchUsage, prevEnum, prevRawLabel, prevRequested, st.IsRemote)
			}
			st.CurrentEnum = target.Enum
			st.CurrentLabel = target.Label
			st.CurrentRequested = target.Alias
			st.FinalModel = target.Enum
			modelCalls = max(st.TaskUsage.ModelCalls, st.TotalModelCalls)
		}
		c.mu.Unlock()

		// Re-evaluate cross-checkpoint compaction against freshest preSwitchUsage before sending.
		var latestUsage *lsclient.TokenUsage
		if hasPreSwitchUsage {
			latestUsage = &preSwitchUsage
		} else {
			latestUsage = ss.Usage
		}
		compactNow, ckptModel := localCompactNow, localCkptModel
		if canCompactLocal && sessionContextTokens(latestUsage) != sessionContextTokens(ss.Usage) {
			compactNow, ckptModel = c.resolveMidTaskSwitchCompact(
				ctx, key, snapGen, cat, cpGroup, tgtGroup, prevRawLabel, prevEnum, prevRequested, target, latestUsage, modelsSnap,
			)
		}

		// The usage and checkpoint lookups above can outlive the lease.
		if !activeWorkerSession(ls, canonTask, normMem, convID, snapGen) {
			return false, "", nil
		}
		// Send idempotent continuation prompt outside ls.mu with new PlanModel.
		msgID := fmt.Sprintf("nectere-taper-%s-%s-g%d-s%d-%s", swarmID, sanitizeName(canonTask), snapGen, newTaperSwitches, sanitizeName(target.Enum))
		contPrompt := fmt.Sprintf(
			"[Dynamic Model Transition: %s -> %s (%s)]\nContinue executing your leased task %q (gen %d) from the exact step where you left off without redoing finished work.\nSubmit your completed deliverable via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\", park=true)`.",
			prevLabel, target.Label, target.Enum, canonTask, snapGen, swarmID, canonTask,
		)
		sCtx, sCancel := context.WithTimeout(ctx, c.actionRPCTimeout)
		sendErr := c.mgr.ls.SendUserCascadeMessage(sCtx, lsclient.SendMessageParams{
			CascadeID:       convID,
			Prompt:          contPrompt,
			PlanModel:       target.Enum,
			CheckpointModel: ckptModel,
			Compact:         compactNow,
			ClientMessageID: msgID,
		})
		sCancel()
		if sendErr == nil && compactNow && c.mgr.contextCompact != nil {
			c.mgr.contextCompact.recordPiggybackCompact(swarmID, canonTask, snapGen, sessionContextTokens(latestUsage))
		}
		if sendErr != nil && !lsclient.IsRateLimitErr(sendErr) && (compactNow || ckptModel != "") &&
			ctx.Err() == nil && c.mgr.contextCompact != nil && c.mgr.contextCompact.safeIdle(ctx, convID) &&
			activeWorkerSession(ls, canonTask, normMem, convID, snapGen) {
			// The switch is already committed. A rejected checkpoint must
			// not leave an idle worker stranded on the new model.
			fCtx, cancel := context.WithTimeout(ctx, c.actionRPCTimeout)
			sendErr = c.mgr.ls.SendUserCascadeMessage(fCtx, lsclient.SendMessageParams{
				CascadeID: convID, Prompt: contPrompt, PlanModel: target.Enum, ClientMessageID: msgID + "-fallback",
			})
			cancel()
		}
		if sendErr != nil && lsclient.IsRateLimitErr(sendErr) {
			c.mgr.handleMemberRateLimit(swarmID, normMem, target.Enum)
		}
	} else if remoteCompactNow && c.mgr.contextCompact != nil {
		c.mgr.contextCompact.recordPiggybackCompact(swarmID, canonTask, snapGen, sessionContextTokens(ss.Usage))
	}

	postNow := c.nowUTC()
	c.mgr.touchMemberActivityAtomic(swarmID, normMem, convID, postNow)
	c.mgr.touchSubtreeActivity(swarmID, postNow)
	overheadMs := time.Since(interruptStart).Milliseconds()
	if isRemote && remoteRes.InterruptOverheadMs > 0 {
		overheadMs = remoteRes.InterruptOverheadMs
	}
	if isRemote && remoteRes.StepCount > stepCount {
		stepCount = remoteRes.StepCount
	}

	c.mu.Lock()
	if isRemote {
		if rp := c.remoteProgress[remoteMemberKey{swarmID: swarmID, memberName: normMem}]; rp != nil {
			rp.snap.CurrentModelEnum = target.Enum
			if remoteRes.Usage != nil {
				merged := clampMonotonicTokenUsage(*remoteRes.Usage, rp.usage)
				rp.usage = merged
				rp.hasUsage = hasAnyTokenUsage(merged)
				uCopy := merged
				rp.snap.Usage = &uCopy
			}
		}
	}
	if st := c.trials[key]; st != nil {
		if isRemote && remoteRes.Usage != nil {
			accountUsageDeltaLocked(st, *remoteRes.Usage, curEnum, curLabel, curRequested, true)
			modelCalls = max(st.TaskUsage.ModelCalls, st.TotalModelCalls)
		}
		if isRemote {
			st.CurrentEnum = target.Enum
			st.CurrentLabel = target.Label
			st.CurrentRequested = target.Alias
			st.FinalModel = target.Enum
		}
		st.LastSwitchAt = postNow
		st.InterruptOverheadMs += overheadMs
		st.SwitchesThisGen++
		if taperAction == "escalate" {
			st.EscalationCount++
		}
		for i := range st.TaperDecisionIDs {
			if st.TaperDecisionIDs[i].DecisionID == res.DecisionID {
				st.TaperDecisionIDs[i].Actuated = true
			}
		}
		st.Switches = append(st.Switches, decisions.TaperSwitchEvent{
			At:                  postNow,
			Action:              taperAction,
			FromModel:           nonEmpty(prevEnum, prevLabel),
			ToModel:             target.Enum,
			Reason:              target.Note,
			DecisionID:          res.DecisionID,
			Confidence:          conf,
			InterruptOverheadMs: overheadMs,
			ModelCalls:          modelCalls,
			StepCount:           stepCount,
		})
	}
	c.mu.Unlock()

	return true, taperAction, nil
}

func (c *dynamicModelController) snapshotMonotonicUsageOffLock(ctx context.Context, convID string, ss *lsclient.SessionState) (lsclient.TokenUsage, bool) {
	if c == nil || c.mgr == nil || convID == "" {
		return lsclient.TokenUsage{}, false
	}
	var usage lsclient.TokenUsage
	hasUsage := false
	if c.mgr.ls != nil && !isComlinkConvID(convID) && !activeconv.IsExecConvID(convID) {
		uTimeout := 1200 * time.Millisecond
		if c.actionRPCTimeout > 0 && c.actionRPCTimeout < uTimeout {
			uTimeout = c.actionRPCTimeout
		}
		if up, ok := c.mgr.ls.(lsclient.TokenUsageProvider); ok {
			uCtx, uCancel := context.WithTimeout(ctx, uTimeout)
			if u, uErr := up.GetCascadeTokenUsage(uCtx, convID); uErr == nil && u != nil {
				usage = *u
				hasUsage = true
			}
			uCancel()
		} else if ssp, ok := c.mgr.ls.(lsclient.SessionStateProvider); ok {
			uCtx, uCancel := context.WithTimeout(ctx, uTimeout)
			if curSS, sErr := ssp.GetCascadeSessionState(uCtx, convID); sErr == nil && curSS != nil && curSS.Usage != nil {
				usage = *curSS.Usage
				hasUsage = true
			}
			uCancel()
		}
	}
	if ss != nil && ss.Usage != nil {
		if hasUsage {
			usage = clampMonotonicTokenUsage(usage, *ss.Usage)
		} else {
			usage = *ss.Usage
			hasUsage = true
		}
	}
	if c.mgr.usageTracker != nil {
		if hasUsage {
			usage = c.mgr.usageTracker.ApplyMonotonicUsage(convID, usage)
		} else if hw := c.mgr.usageTracker.HighWater(convID); hw != (lsclient.TokenUsage{}) {
			usage = hw
			hasUsage = true
		}
	}
	return usage, hasUsage
}

func (c *dynamicModelController) maybeEmitGraphSplitHint(ls *liveSwarm, taskName string, gen uint64, ownedPathCount, recentErrors, churnCount int) {
	if c == nil || ls == nil {
		return
	}
	hintKey := fmt.Sprintf("%s:%s:g%d", ls.swarmID, taskName, gen)
	c.mu.Lock()
	if c.splitHinted[hintKey] {
		c.mu.Unlock()
		return
	}
	if c.splitHinted == nil {
		c.splitHinted = make(map[string]bool)
	}
	c.splitHinted[hintKey] = true
	c.mu.Unlock()

	ls.mu.Lock()
	if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
		if rec := ls.aggregate.Task(taskName); rec != nil && rec.Status == TaskStatusActive && rec.Generation == gen {
			_, _ = c.mgr.appendBoardLocked(ls, BoardEntry{
				Kind:     BoardKindSystem,
				Action:   "graph_split_hint",
				Author:   RoleCoordinator,
				TaskName: taskName,
				Channel:  DefaultChannelHazards,
				Text: fmt.Sprintf("Advisory graph_split_hint for %q (gen %d): sustained still_hard churn (%d checks, %d owned_paths, %d recent_errors); active task cannot be split - let it complete, renegotiate, or wait until inactive.",
					taskName, gen, churnCount, ownedPathCount, recentErrors),
				Meta: map[string]string{
					"silent":        "true",
					"task_name":     taskName,
					"generation":    strconv.FormatUint(gen, 10),
					"owned_paths":   strconv.Itoa(ownedPathCount),
					"recent_errors": strconv.Itoa(recentErrors),
					"churn_count":   strconv.Itoa(churnCount),
				},
			})
			c.mgr.scheduleDirtyFlushLocked(ls)
		}
	}
	ls.mu.Unlock()
}

func sessionStateUnsafeToInterrupt(ss *lsclient.SessionState) (reporting, unsafeStep bool) {
	if ss == nil {
		return true, true
	}
	return routing.ClassifySessionInterruptSafety(ss.ReportingWork, ss.ActiveMutatingTool, ss.WaitingStepCount, ss.Status)
}

func (c *dynamicModelController) fetchSessionState(ctx context.Context, convID string) (*lsclient.SessionState, error) {
	if c == nil || c.mgr == nil || c.mgr.ls == nil || convID == "" {
		return nil, nil
	}
	sCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if ssp, ok := c.mgr.ls.(lsclient.SessionStateProvider); ok {
		return ssp.GetCascadeSessionState(sCtx, convID)
	}
	traj, err := c.mgr.ls.GetCascadeTrajectory(sCtx, convID)
	if err != nil || traj == nil {
		return nil, err
	}
	ss := &lsclient.SessionState{
		CascadeID:        convID,
		TrajectoryID:     traj.TrajectoryID,
		Status:           traj.Status,
		LastReplyExcerpt: truncateText(traj.LastReply, 240),
		LastError:        truncateText(traj.LastError, 512),
		StepCount:        int(traj.StepCount),
		WaitingStepCount: len(traj.WaitingSteps),
	}
	if ss.WaitingStepCount == 0 && strings.Contains(strings.ToUpper(strings.TrimSpace(traj.Status)), "WAITING") {
		ss.WaitingStepCount = 1
	}
	if traj.LastError != "" {
		ss.ErrorSteps = 1
		ss.RecentErrors = 1
	}
	if tup, ok := c.mgr.ls.(lsclient.TokenUsageProvider); ok {
		if u, uErr := tup.GetCascadeTokenUsage(sCtx, convID); uErr == nil && u != nil {
			ss.Usage = u
		}
	}
	return ss, nil
}

func (c *dynamicModelController) resolveMidTaskSwitchCompact(
	ctx context.Context,
	key taperTaskKey,
	gen uint64,
	cat, cpGroup, tgtGroup string,
	fromLabel, fromEnum, fromReq string,
	target TaperRungDecision,
	usage *lsclient.TokenUsage,
	models []lsclient.ModelInfo,
) (compact bool, checkpointModel string) {
	if c == nil || c.mgr == nil {
		return false, ""
	}
	compactPol := c.mgr.ContextCompactPolicy()
	if compactPol.Mode == TaperModeOff {
		return false, ""
	}
	fromCkpt := InferModelCheckpoint(fromLabel, fromEnum, fromReq)
	toCkpt := nonEmpty(target.Checkpoint, InferModelCheckpoint(target.Label, target.Enum, target.Alias))
	crossCheckpoint := cat == ModelExpCategoryModelTier ||
		(fromCkpt != "" && toCkpt != "" && !strings.EqualFold(fromCkpt, toCkpt)) ||
		(tgtGroup != "" && cpGroup != "" && !strings.EqualFold(tgtGroup, cpGroup))
	if crossCheckpoint && c.mgr.contextCompact.canCompactOnSwitch(key, gen, compactPol) {
		minCtx := compactPol.MinWTUCtxTokens
		if cat == ModelExpCategoryModelTier && compactPol.RotateBoundaryCtxTokens > 0 &&
			(minCtx <= 0 || compactPol.RotateBoundaryCtxTokens < minCtx) {
			minCtx = compactPol.RotateBoundaryCtxTokens
		}
		if minCtx > 0 && sessionContextTokens(usage) >= minCtx {
			compact = true
		}
	}
	targetRank := target.CostRank
	if targetRank <= 0 {
		targetRank = InferModelCostRank(target.Label, target.Enum, target.Alias)
	}
	targetMetering := classifyModelMetering(target.BucketID, target.Enum, target.Alias, target.Label)
	if c.mgr.contextCompact != nil && (compact || targetMetering == decisions.MeteringClassWTU || targetRank >= 3) {
		checkpointModel = c.mgr.contextCompact.resolveCheckpointModel(
			ctx, compactPol, targetMetering, targetRank, target.Enum, models, compact,
		)
	}
	return compact, checkpointModel
}

func (c *dynamicModelController) confirmConversationIdle(ctx context.Context, convID string) bool {
	if c == nil || c.mgr == nil || c.mgr.ls == nil || convID == "" {
		return false
	}
	qCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()
	traj, err := c.mgr.ls.GetCascadeTrajectory(qCtx, convID)
	if err != nil || traj == nil || len(traj.WaitingSteps) > 0 {
		return false
	}
	st := strings.ToUpper(strings.TrimSpace(traj.Status))
	return st != "" && strings.Contains(st, "IDLE")
}
