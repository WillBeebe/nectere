package swarm

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

// maybeTriggerStepTaper is called non-blockingly from swarmPromptSupervisor.tick on
// step milestones for active local RUNNING workers and eligible remote Comlink
// workers with fresh cached progress.
func (c *dynamicModelController) maybeTriggerStepTaper(w *swarmPromptSupervisor, target supervisedMember, sum lsclient.TrajectorySummary) bool {
	if c == nil || c.mgr == nil || c.closed.Load() || !target.taperEligible || target.activeTaskName == "" {
		return false
	}
	if activeconv.IsExecConvID(target.convID) {
		return false
	}
	scKey := target.swarmID + ":" + target.memberName
	if c.hasPendingSwitch(scKey) {
		c.maybeFlushPendingSwitch(w, scKey)
		return true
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
		if !switched && !c.hasPendingSwitch(scKey) && baseCtx.Err() == nil && c.mgr.contextCompact != nil {
			c.mgr.contextCompact.maybeTriggerStepCompact(w, target, sum)
		}
	}
	if w != nil && w.HostPromptSupervisor != nil {
		w.Go(run)
	} else {
		go run(context.Background())
	}
	return true
}

// MaybeEvaluateMidTaskTaper inspects live Antigravity LS SessionState for an active
// local worker, evaluates HookModelTaper through the selected backend, enforces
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
	if err := c.waitForPendingFlush(ctx, scKey); err != nil {
		return false, "", err
	}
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
	if ctx == nil {
		ctx = context.Background()
	}
	ls, err := c.mgr.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return false, "", err
	}

	normMem := normalizeMemberName(memberName)
	var (
		pol              DynamicModelPolicy
		convID           string
		snapGen          uint64
		canonTask        string
		purpose          string
		criteria         string
		ownedPaths       []string
		readOnly         bool
		taskCostTier     string
		isRemote         bool
		comlinkPeer      string
		curEnum          string
		curLabel         string
		curRequested     string
		curFamily        string
		memRole          string
		memQuota         string
		memExplicit      bool
		memAllowSpill    bool
		memScout         bool
		isVerifier       bool
		upwardOnly       bool
		sameFamilyUpOnly bool
		annealBlocked    uint64
		lastSwitchAt     time.Time
		memLastActive    time.Time
		maxRank            int
		ddpPrior           int
		budgetRemPct       float64
		budgetConfigured   bool
		startExpectedTaper bool
		modelsSnap         []lsclient.ModelInfo
		cat              string
		cpGroup          string
		arm              string
		startedAt        time.Time
		priorSwitches    int
		switchesInGen    int
		prevStep         uint32
		prevCalls        int
	)

	now := c.nowUTC()
	ls.mu.RLock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.RUnlock()
		return false, "", nil
	}
	backend, trafficSrc := c.mgr.taperBackendLocked(ls)
	if !backend.Available() {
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
	isVerifier = isVerifierTaperMember(mem)
	upwardOnly = isVerifier
	sameFamilyUpOnly = isVerifier
	var rec *TaskRecord
	if tn := sanitizeName(taskName); tn != "" {
		rec = ls.aggregate.Task(tn)
	}
	if rec == nil && strings.TrimSpace(taskName) != "" {
		rec = ls.aggregate.Task(strings.TrimSpace(taskName))
	}
	if isVerifier {
		isAssignedWitness := func(t *TaskRecord) bool {
			return t != nil &&
				(t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) &&
				t.Generation > 0 &&
				!hasMemberReviewedTask(t, normMem) &&
				slices.ContainsFunc(t.RequiredWitnesses, func(w string) bool { return normalizeMemberName(w) == normMem })
		}
		if rec != nil && !isAssignedWitness(rec) {
			rec = nil
		}
		if rec == nil && strings.TrimSpace(taskName) == "" {
			for _, tn := range ls.aggregate.TaskOrder() {
				if t := ls.aggregate.Task(tn); isAssignedWitness(t) {
					rec = t
					break
				}
			}
		}
		if rec == nil {
			ls.mu.RUnlock()
			return false, "", nil
		}
	} else {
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
	}
	if !isVerifier && backend.Resident &&
		!isComlinkMember(mem) && driverModelProfile(c.mgr.ls) == "codex" {
		task, member, conv, gen := rec.Name, mem.Name, mem.ConversationID, rec.Generation
		if rec.ClaimedAt == nil {
			ls.mu.RUnlock()
			return false, "", nil
		}
		claimed := *rec.ClaimedAt
		ls.mu.RUnlock()
		return c.observeCodexTaper(ctx, ls, backend, taperTaskKey{swarmID: swarmID, taskName: task}, member, conv, gen, claimed)
	}
	effectiveReadOnly := rec.ReadOnly || isVerifier
	cat, cpGroup = classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, effectiveReadOnly, pol.AllowLiteTail)
	if cat == "" {
		if !pol.CrossTierEscalation {
			ls.mu.RUnlock()
			return false, "", nil
		}
		upwardOnly = true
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
	readOnly = effectiveReadOnly
	if !isVerifier {
		taskCostTier = rec.CostTier
	}
	isRemote = isComlinkMember(mem)
	comlinkPeer = strings.TrimSpace(mem.ComlinkPeer)
	ddpPrior = rec.GraphDifficultyPrior
	curEnum = mem.ModelEnum
	curLabel = mem.ModelLabel
	curRequested = mem.ModelRequested
	curFamily = strings.ToLower(strings.TrimSpace(inferModelFamily(curLabel, curEnum, curRequested)))
	memRole = mem.Role
	memQuota = mem.QuotaClass
	memExplicit = mem.ExplicitModelPin
	memAllowSpill = mem.AllowSpillover
	memScout = !isVerifier && isTrivialReadOnlyScoutMemberOrTask(mem, rec)
	annealBlocked = mem.AnnealBlockedGen
	lastSwitchAt = mem.LastModelSwitchAt
	memLastActive = mem.LastActiveAt
	maxRank = ls.maxCostTierRankLocked()
	if memScout && (maxRank <= 0 || maxRank > 2) {
		maxRank = 2
	}
	if bud := ls.aggregate.Budget(); bud != nil && bud.MaxTokens > 0 {
		budgetConfigured = true
		if bud.UsedTokens < bud.MaxTokens {
			budgetRemPct = 100.0 * float64(bud.MaxTokens-bud.UsedTokens) / float64(bud.MaxTokens)
		}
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

	scKey := swarmID + ":" + normMem
	key := taperTaskKey{swarmID: swarmID, taskName: canonTask}
	expID := EffectiveExperimentID(pol)

	c.mu.Lock()
	var st *taperTrialState
	if isVerifier {
		switchesInGen = c.verifierSwitches[verifierSwitchKey(swarmID, canonTask, normMem, snapGen)]
		priorSwitches = switchesInGen
	} else if cat != "" {
		st = c.trials[key]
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
			startExpectedTaper = st.StartExpectedTaper
		}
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
	var (
		modelCalls            int
		thinkingTok           int64
		totalTok              int64
		taskUsageSnap         lsclient.TokenUsage
		wasDeferredForPlanner bool
		flushPending          *pendingTaperSwitch
	)

	c.mu.Lock()
	if !isVerifier && cat != "" {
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
			st.GraphMemory = cogitamus.Memory{}
			st.SwitchesThisGen = 0
		}
		if isRemote {
			st.IsRemote = true
		}
		if ss.Usage != nil {
			delta := accountUsageDeltaLocked(st, *ss.Usage, curEnum, curLabel, curRequested, st.IsRemote || isRemote)
			c.observeSwitchCacheLocked(st, *ss.Usage, delta)
		}
		modelCalls = max(st.TaskUsage.ModelCalls, st.TotalModelCalls)
		thinkingTok = st.TaskUsage.ThinkingTokens
		totalTok = st.TaskUsage.InputTokens + st.TaskUsage.OutputTokens + st.TaskUsage.CacheReadTokens
		taskUsageSnap = st.TaskUsage
	} else if ss.Usage != nil {
		modelCalls = ss.Usage.ModelCalls
		thinkingTok = ss.Usage.ThinkingTokens
		totalTok = ss.Usage.InputTokens + ss.Usage.OutputTokens + ss.Usage.CacheReadTokens
		taskUsageSnap = *ss.Usage
	}
	if p := c.pendingSwitches[scKey]; p != nil {
		if (!p.ExpiresAt.IsZero() && now.After(p.ExpiresAt)) || p.TaskName != canonTask || p.Generation != snapGen || p.ConvID != convID {
			c.deletePendingSwitchLocked(scKey)
		} else if !fromWatchdog {
			rep, unsafe := sessionStateUnsafeToInterrupt(ss)
			if rep {
				c.deletePendingSwitchLocked(scKey)
				c.mu.Unlock()
				return false, "", nil
			}
			if !unsafe {
				cp := *p
				flushPending = &cp
			} else {
				wasDeferredForPlanner = p.DeferredForPlanner
				c.deletePendingSwitchLocked(scKey)
			}
		}
	}
	c.mu.Unlock()

	if flushPending != nil {
		if c.tryFlushPendingSwitchLockedOwner(ctx, scKey, ss, flushPending.ConvID == convID) {
			return true, flushPending.Action, nil
		}
		wasDeferredForPlanner = flushPending.DeferredForPlanner
	}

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

	noTaperDown := routing.IsMidTaskTaperDownBlocked(snapGen, annealBlocked, memExplicit, memAllowSpill) || upwardOnly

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
		nextDownDec   TaperRungDecision
		hasDown       bool
		nextUpDec     TaperRungDecision
		hasUp         bool
		isCrossTierUp bool
	)
	curRank := InferModelCostRank(curLabel, curEnum, curRequested)
	floorRank := annealMinRank(taskCostTier)
	if !noTaperDown && cat != "" {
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
		if sameFamilyUpOnly && hasUp {
			upFam := strings.ToLower(strings.TrimSpace(nonEmpty(nextUpDec.Family, inferModelFamily(nextUpDec.Label, nextUpDec.Enum, nextUpDec.Alias))))
			if curFamily == "" || upFam != curFamily {
				nextUpDec = TaperRungDecision{}
				hasUp = false
			}
		}
		if !hasUp && pol.CrossTierEscalation {
			if ctDec, ok := SelectCrossTierEscalationRung(tReq, sameFamilyUpOnly); ok {
				nextUpDec = ctDec
				hasUp = true
				isCrossTierUp = true
			}
		}
	}
	if (cat == "" || isVerifier) && !hasUp {
		return false, "", nil
	}

	// With neither direction available, only a possible graph advisory
	// justifies spending a model call. Preserve churn history for large tasks.
	if !hasDown && !hasUp && (!pol.GraphPropagationEnabled || len(ownedPaths) < defaultGraphSplitMinOwnedPaths) {
		return false, routing.ActionKeep, nil
	}
	canTaperThinking := cat == ModelExpCategoryThinkingEffort && hasDown
	canTaperModel := cat == ModelExpCategoryModelTier && hasDown
	canEscalate := hasUp

	idleSec := c.memberIdleSeconds(swarmID, normMem, convID, memLastActive, now)
	ctxTokens := sessionContextTokens(ss.Usage)
	canCompactSwitch := isRemote || lsclient.SupportsContextCompact(c.mgr.ls, convID)
	var (
		cacheBustWarning   string
		previewCacheCold   bool
		previewPreserved   bool
		previewBustUSD     float64
		previewSavingsUSD  float64
		previewFromRank    int
		previewToRank      int
		previewEstRemCalls int
	)
	if hasDown {
		previewEstRemCalls = estimateRemainingCallsForTaper(0, false)
		previewEval := c.evaluateSwitchCache(
			ctx, pol, key, snapGen, tReq, cat, cpGroup, curEnum, curLabel, curRequested,
			nextDownDec, curRank, floorRank, ss.Usage, taskUsageSnap, modelCalls,
			previewEstRemCalls, idleSec, modelsSnap, readOnly, false, canCompactSwitch,
		)
		previewCacheCold = previewEval.cacheCold
		previewPreserved = previewEval.cachePreserved
		previewBustUSD = previewEval.breakEven.CacheBustUSD
		previewSavingsUSD = previewEval.breakEven.ExpectedSavingsUSD
		previewFromRank = previewEval.breakEven.FromRank
		previewToRank = previewEval.breakEven.ToRank
		cacheBustWarning = formatCacheBustWarning(previewEval)
	} else {
		coldIdleSec := c.mgr.ContextCompactPolicy().CacheColdIdleSec
		if coldIdleSec <= 0 {
			coldIdleSec = DefaultCompactCacheColdIdleSec
		}
		var lastCacheRead int64
		if ss.Usage != nil {
			lastCacheRead = ss.Usage.LastCallCacheReadTokens
		}
		previewCacheCold = idleSec >= coldIdleSec || lastCacheRead == 0
		previewFromRank = curRank
	}
	quotaConfigured, quotaRemPct, quotaRecent429s, quotaCongested := c.liveQuotaPressureSnapshot(modelsSnap, curEnum, curLabel, curRequested, now)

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

	input := decisions.ModelTaperInput{
		SwarmID:                 swarmID,
		TaskName:                canonTask,
		Purpose:                 purpose,
		AcceptanceCriteria:      criteria,
		CurrentModel:            nonEmpty(curEnum, curRequested),
		CurrentModelLabel:       curLabel,
		ExperimentCategory:      cat,
		CheckpointGroup:         cpGroup,
		Strategy:                strategyForCategory(cat),
		TaskCostTier:            taskCostTier,
		PhaseSummary:            phaseSummary,
		RecentErrors:            ss.LastError,
		CacheBustWarning:        cacheBustWarning,
		OwnedPaths:              ownedPaths,
		RecentTools:             recentTools,
		BudgetRemainingPct:      budgetRemPct,
		QuotaRemainingPct:       quotaRemPct,
		CacheBustUSD:            previewBustUSD,
		ExpectedSavingsUSD:      previewSavingsUSD,
		Generation:              snapGen,
		ElapsedSeconds:          elapsedSec,
		ThinkingTokens:          thinkingTok,
		TotalTokens:             totalTok,
		ContextTokens:           ctxTokens,
		GraphDifficultyPrior:    ddpPrior,
		FromPricingRank:         previewFromRank,
		ToPricingRank:           previewToRank,
		EstimatedRemainingCalls: previewEstRemCalls,
		ModelCalls:              modelCalls,
		EditCount:               ss.EditSteps,
		TestRunCount:            ss.CommandSteps,
		ErrorCount:              ss.ErrorSteps,
		RecentErrorCount:        ss.RecentErrors,
		PriorSwitches:           priorSwitches,
		QuotaRecent429s:         quotaRecent429s,
		StepCount:               stepCount,
		CanTaperThinking:        canTaperThinking,
		CanTaperModel:           canTaperModel,
		CanEscalate:             canEscalate,
		ReadOnly:                readOnly,
		CacheCold:               previewCacheCold,
		CachePreserved:          previewPreserved,
		BudgetConfigured:        budgetConfigured,
		QuotaConfigured:         quotaConfigured,
		QuotaCongested:          quotaCongested,
		StartExpectedTaper:      startExpectedTaper,
		CanCrossTierEscalate:    isCrossTierUp,
	}
	if backend.Resident && !isVerifier {
		reworked, err := c.exploreTaperDependencies(evalCtx, ls, key, snapGen)
		if err != nil {
			return false, "", err
		}
		input.GraphReworkObserved = reworked
	}
	c.mgr.recordTaperEvaluation(trafficSrc, decisions.HookModelTaper)
	res, evalErr := backend.EvaluateTaper(evalCtx, input, decisions.ShadowMeta{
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
	_, remLevel, _, hasRem := res.ScoreAnswer("remaining_difficulty")
	remCalls := estimateRemainingCallsForTaper(remLevel, hasRem)

	recordTaperDecision := func(recAction, from, to string) {
		if res.DecisionID == "" || isVerifier || cat == "" {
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
	if !isVerifier && pol.GraphPropagationEnabled && ((hasStillHard && stillHard) || taperAction == "escalate") {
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
	if isVerifier && actRes.Direction != routing.DirectionStepUp {
		return false, "keep", nil
	}

	isEscalation := actRes.Direction == routing.DirectionStepUp
	var target TaperRungDecision
	if isEscalation {
		target = nextUpDec
	} else {
		target = nextDownDec
	}

	if target.Enum == "" || strings.EqualFold(target.Enum, curEnum) {
		recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
		return false, "keep", nil
	}

	cacheEval := c.evaluateSwitchCache(
		ctx, pol, key, snapGen, tReq, cat, cpGroup, curEnum, curLabel, curRequested,
		target, curRank, floorRank, ss.Usage, taskUsageSnap, modelCalls,
		remCalls, idleSec, modelsSnap, readOnly, isEscalation, canCompactSwitch,
	)
	var (
		tgtCat       string
		tgtGroup     string
		isSingleJump bool
		crossTier    bool
	)
	if !isEscalation {
		target = cacheEval.target
		tgtCat = cacheEval.tgtCat
		tgtGroup = cacheEval.tgtGroup
		isSingleJump = cacheEval.isSingleJump
		crossTier = cacheEval.crossTier
		if target.Enum == "" || strings.EqualFold(target.Enum, curEnum) || (!crossTier && (tgtCat != cat || tgtGroup != cpGroup)) {
			recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
			return false, "keep", nil
		}
		if !cacheEval.fariAdvice.Allowed && cacheEval.fariAdvice.Model != "" {
			recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
			if !isVerifier && cat != "" {
				c.mu.Lock()
				if st := c.trials[key]; st != nil {
					appendUniqueTrialNote(st, "fari_policy_denied")
				}
				c.mu.Unlock()
			}
			return false, "keep", nil
		}
		if pol.CacheBreakEvenGate && !cacheEval.breakEven.Allow && cacheEval.breakEven.BlockedByCacheBust {
			recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
			if !isVerifier && cat != "" {
				c.mu.Lock()
				if st := c.trials[key]; st != nil {
					appendUniqueTrialNote(st, "cache_bust_blocked")
				}
				c.mu.Unlock()
			}
			return false, "keep", nil
		}
	} else {
		tgtCat = cacheEval.tgtCat
		tgtGroup = cacheEval.tgtGroup
		crossTier = isCrossTierUp && pol.CrossTierEscalation
		if !crossTier && (tgtCat != cat || tgtGroup != cpGroup) {
			recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
			return false, "keep", nil
		}
		if sameFamilyUpOnly {
			tgtFam := strings.ToLower(strings.TrimSpace(nonEmpty(target.Family, inferModelFamily(target.Label, target.Enum, target.Alias))))
			if curFamily == "" || tgtFam != curFamily {
				return false, "keep", nil
			}
		}
	}

	recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), target.Enum)

	if !routing.ShouldActuate(pol.Mode, arm) {
		c.mu.Lock()
		if st := c.trials[key]; st != nil {
			st.ShadowSwitchCount++
			shadowNote := fmt.Sprintf("shadow:%s(%s->%s@s%d)", taperAction, nonEmpty(curEnum, curLabel), target.Enum, stepCount)
			appendUniqueTrialNote(st, shadowNote)
		}
		c.mu.Unlock()
		return false, taperAction, nil
	}

	stillEligible := func() bool {
		if isVerifier {
			return c.isVerifierStillEligible(ls, canonTask, snapGen, normMem, convID)
		}
		return activeWorkerSession(ls, canonTask, normMem, convID, snapGen)
	}
	queueDeferred := func(deferredForPlanner bool) {
		qNow := c.nowUTC()
		c.queuePendingSwitch(scKey, &pendingTaperSwitch{
			SwarmID:            swarmID,
			TaskName:           canonTask,
			MemberName:         normMem,
			ConvID:             convID,
			ComlinkPeer:        comlinkPeer,
			Action:             taperAction,
			Category:           cat,
			CheckpointGroup:    cpGroup,
			TargetCategory:     tgtCat,
			TargetGroup:        tgtGroup,
			Arm:                arm,
			DecisionID:         res.DecisionID,
			FromEnum:           curEnum,
			FromLabel:          curLabel,
			FromRequested:      curRequested,
			Target:             target,
			BreakEven:          cacheEval.breakEven,
			QueuedAt:           qNow,
			ExpiresAt:          qNow.Add(defaultPendingTaperSwitchTTL),
			Generation:         snapGen,
			Confidence:         conf,
			ContextTokens:      cacheEval.ctxTokens,
			ModelCalls:         modelCalls,
			StepCount:          stepCount,
			IsRemote:           isRemote,
			IsEscalation:       isEscalation,
			CrossTier:          crossTier,
			VerifierOnly:       isVerifier,
			CacheColdBefore:    cacheEval.cacheCold,
			DeferredForPlanner: deferredForPlanner,
			IsSingleJump:       isSingleJump,
		})
	}

	sawActivePlanner := wasDeferredForPlanner
	if isRemote {
		if c.remoteMidTaskTaperFunc() == nil {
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
		sawActivePlanner = sawActivePlanner || ss.ActivePlannerResponse
		if unsafeStep && !isEscalation && ss.ActivePlannerResponse {
			queueDeferred(true)
			return false, "", nil
		}
		if unsafeStep {
			if !pol.SafeStepGate {
				queueDeferred(sawActivePlanner)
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
				if reporting || !stillEligible() {
					return false, "", nil
				}
				rem := time.Until(deadline)
				if rem <= 0 {
					queueDeferred(sawActivePlanner)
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
				sawActivePlanner = sawActivePlanner || ss.ActivePlannerResponse
				if reporting {
					return false, "", nil
				}
			}
		}
		if rep2, unsafe2 := sessionStateUnsafeToInterrupt(ss); rep2 {
			return false, "", nil
		} else if unsafe2 {
			queueDeferred(sawActivePlanner || ss.ActivePlannerResponse)
			return false, "", nil
		}
		if !stillEligible() {
			return false, "", nil
		}
	} else {
		// SafeStepGate: re-inspect live SessionState right before interrupt (fail closed on fetch error/nil)
		// and NEVER interrupt WaitingStepCount>0, WAITING status, ActiveMutatingTool, ActivePlannerResponse,
		// or ReportingWork mid-flight.
		curSS, ssCheckErr := c.fetchSessionState(ctx, convID)
		if ssCheckErr != nil || curSS == nil {
			return false, "", ssCheckErr
		}
		ss = curSS
		reporting, unsafeStep := sessionStateUnsafeToInterrupt(ss)
		if reporting {
			return false, "", nil
		}
		sawActivePlanner = sawActivePlanner || ss.ActivePlannerResponse
		if unsafeStep && !isEscalation && ss.ActivePlannerResponse {
			queueDeferred(true)
			return false, "", nil
		}
		if unsafeStep {
			if !pol.SafeStepGate {
				queueDeferred(sawActivePlanner)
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
				if reporting || !stillEligible() {
					return false, "", nil
				}
				rem := time.Until(deadline)
				if rem <= 0 {
					queueDeferred(sawActivePlanner)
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
				sawActivePlanner = sawActivePlanner || ss.ActivePlannerResponse
				if reporting {
					return false, "", nil
				}
			}
		}
		if rep2, unsafe2 := sessionStateUnsafeToInterrupt(ss); rep2 {
			return false, "", nil
		} else if unsafe2 {
			queueDeferred(sawActivePlanner || ss.ActivePlannerResponse)
			return false, "", nil
		}
		if !stillEligible() {
			return false, "", nil
		}
	}

	sw, act, commitErr, requeue := c.commitMidTaskSwitch(ctx, ls, midTaskSwitchCommitInput{
		swarmID:            swarmID,
		canonTask:          canonTask,
		normMem:            normMem,
		convID:             convID,
		comlinkPeer:        comlinkPeer,
		action:             taperAction,
		cat:                cat,
		cpGroup:            cpGroup,
		tgtGroup:           tgtGroup,
		arm:                arm,
		decisionID:         res.DecisionID,
		curEnum:            curEnum,
		curLabel:           curLabel,
		curRequested:       curRequested,
		target:             target,
		breakEven:          cacheEval.breakEven,
		modelsSnap:         modelsSnap,
		ss:                 ss,
		pol:                pol,
		snapGen:            snapGen,
		conf:               conf,
		ctxTokens:          cacheEval.ctxTokens,
		switchesInGen:      switchesInGen,
		modelCalls:         modelCalls,
		stepCount:          stepCount,
		isRemote:           isRemote,
		isEscalation:       isEscalation,
		crossTier:          crossTier,
		verifierOnly:       isVerifier,
		cacheColdBefore:    cacheEval.cacheCold,
		deferredForPlanner: sawActivePlanner,
		isSingleJump:       isSingleJump,
	})
	if !sw && requeue {
		queueDeferred(sawActivePlanner)
	}
	return sw, act, commitErr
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
	return routing.ClassifySessionInterruptSafetyWithPlanner(ss.ReportingWork, ss.ActiveMutatingTool, ss.ActivePlannerResponse, ss.WaitingStepCount, ss.Status)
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
	elasticMode := EffectiveContextElasticMode(compactPol)
	if compactPol.Mode == TaperModeOff && elasticMode == contextelastic.ModeOff {
		return false, ""
	}
	effArm := EffectiveContextElasticArm(compactPol, key.swarmID, key.taskName)
	piggybackArmAllowed := true
	if elasticMode != contextelastic.ModeOff || compactPol.ElasticArm != "" {
		piggybackArmAllowed, _ = CheckArmAllows(effArm, contextelastic.ActionCompact, true)
		if elasticMode != contextelastic.ModeOff && !elasticMode.CanMutate() {
			piggybackArmAllowed = false
		}
	}
	if !piggybackArmAllowed {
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
