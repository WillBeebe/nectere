package swarm

import (
	"cmp"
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
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/tapercompact"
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

	isRemote := isComlinkConvID(target.convID)
	comlinkEnabled := isRemote && c.isParentMidTaskComlinkEnabled(target.swarmID)
	var rSnap RemoteTaskProgressSnapshot
	var remoteOK bool
	if isRemote && comlinkEnabled {
		rSnap, remoteOK = c.latestFreshRemoteProgressForTaskUnlocked(target.swarmID, target.memberName, target.activeTaskName, 0)
	}
	stepCount := uint32(sum.StepCount)
	if isRemote && remoteOK {
		stepCount = uint32(max(0, rSnap.StepCount))
	}
	pol := c.policy()
	if target.swarmPolicyMode != "" {
		pol.Mode = target.swarmPolicyMode
	}
	minSteps := cmp.Or(target.taperMinSteps, pol.MinStepsBeforeTaper)
	checkInterval := cmp.Or(target.taperCheckIntervalSteps, pol.CheckIntervalSteps)
	c.mu.Lock()
	if _, busy := c.evalInFlight[scKey]; busy {
		c.mu.Unlock()
		return true
	}
	prevStep := c.lastEvalStep[scKey]
	c.mu.Unlock()
	if okTrig, tErr := tapercompact.TryAppShouldTriggerMidTaskTaper(
		target.taperEligible, target.activeTaskName != "", activeconv.IsExecConvID(target.convID), isTaperEnabledMode(pol.Mode),
		isRemote, comlinkEnabled, remoteOK, remoteOK && remoteProgressRunnableForTaper(rSnap),
		sum.Killed, int64(len(sum.WaitingSteps)), f5ClampUTF8(strings.ToUpper(sum.Status), 64),
		int64(stepCount), int64(minSteps), int64(prevStep), int64(checkInterval),
	); tErr != nil || !okTrig {
		return false
	}
	c.mu.Lock()
	if _, busy := c.evalInFlight[scKey]; busy {
		c.mu.Unlock()
		return true // let the ongoing check schedule any follow-up
	}
	if prevStep2 := c.lastEvalStep[scKey]; prevStep2 > 0 && stepCount >= prevStep2 && stepCount < prevStep2+uint32(max(1, checkInterval)) {
		c.mu.Unlock()
		return false
	}
	c.evalInFlight[scKey], c.lastEvalStep[scKey] = struct{}{}, stepCount
	c.mu.Unlock()
	c.wg.Add(1)
	run := func(baseCtx context.Context) {
		defer c.wg.Done()
		defer func() { c.mu.Lock(); delete(c.evalInFlight, scKey); c.mu.Unlock() }()
		baseCtx = cmp.Or(baseCtx, context.Background())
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

func lookupTaskFuzzyLocked(ls *liveSwarm, taskName string) *TaskRecord {
	if rec := ls.aggregate.Task(sanitizeName(taskName)); rec != nil {
		return rec
	}
	if s := strings.TrimSpace(taskName); s != "" {
		return ls.aggregate.Task(s)
	}
	return nil
}

func (c *dynamicModelController) findTaperTargetTaskLocked(ls *liveSwarm, normMem, taskName string, isVerifier bool) (*TaskRecord, bool) {
	rec := lookupTaskFuzzyLocked(ls, taskName)
	if isVerifier {
		isW := func(t *TaskRecord) bool {
			return t != nil && (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && t.Generation > 0 &&
				!hasMemberReviewedTask(t, normMem) && slices.ContainsFunc(t.RequiredWitnesses, func(w string) bool { return normalizeMemberName(w) == normMem })
		}
		if rec != nil && !isW(rec) {
			rec = nil
		}
		if rec == nil && strings.TrimSpace(taskName) == "" {
			for _, tn := range ls.aggregate.TaskOrder() {
				if t := ls.aggregate.Task(tn); isW(t) {
					rec = t
					break
				}
			}
		}
		return rec, rec != nil
	}
	if rec == nil {
		for _, tn := range ls.aggregate.TaskOrder() {
			if t := ls.aggregate.Task(tn); t != nil && t.Status == TaskStatusActive && t.Assignee == normMem {
				rec = t
				break
			}
		}
	}
	return rec, rec != nil && rec.Status == TaskStatusActive && rec.Assignee == normMem && rec.Generation > 0
}

func (c *dynamicModelController) evaluateMidTaskTaperCore(ctx context.Context, swarmID, taskName, memberName string, hintStepCount uint32, fromWatchdog bool) (switched bool, action string, err error) {
	if c == nil || c.mgr == nil || c.closed.Load() {
		return false, "", nil
	}
	ctx = cmp.Or(ctx, context.Background())
	ls, err := c.mgr.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return false, "", err
	}
	normMem, now := normalizeMemberName(memberName), c.nowUTC()
	var pol DynamicModelPolicy
	var convID, canonTask, purpose, criteria, taskCostTier, comlinkPeer, curEnum, curLabel, curRequested, curFamily, memRole, memQuota, cat, cpGroup, trafficSrc string
	var ownedPaths []string
	var modelsSnap []lsclient.ModelInfo
	var snapGen, annealBlocked uint64
	var readOnly, isRemote, memExplicit, memAllowSpill, memScout, isVerifier, hasClaimedAt, recValid, resident, hasRec, startExpectedTaper, swarmActive, backendAvail, memValid, memWaiting, memProtected bool
	var lastSwitchAt, memLastActive, startedAt, claimedAt time.Time
	var maxRank, ddpPrior, priorSwitches, switchesInGen, prevCalls int
	var budMax, budUsed int64
	var prevStep uint32
	var backend decisions.TaperBackend
	c.mgr.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	swarmActive = ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive
	if swarmActive {
		backend, trafficSrc = c.mgr.taperBackendLocked(ls)
		backendAvail, pol = backend.Available(), c.effectivePolicyLocked(ls)
		if mem := ls.aggregate.Member(normMem); mem != nil {
			memValid, memWaiting, memProtected, isVerifier = true, mem.WaitingExplicit, isMemberProtectedFromTaper(mem, pol), isVerifierTaperMember(mem)
			var rec *TaskRecord
			rec, recValid = c.findTaperTargetTaskLocked(ls, normMem, taskName, isVerifier)
			hasRec = rec != nil
			if recValid {
				resident, isRemote = backend.Resident, isComlinkMember(mem)
				if rec.ClaimedAt != nil {
					hasClaimedAt, claimedAt = true, *rec.ClaimedAt
				}
				readOnly = rec.ReadOnly || isVerifier
				cat, cpGroup = classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, readOnly, pol.AllowLiteTail)
				convID, canonTask, snapGen, purpose, criteria, ownedPaths = mem.ConversationID, rec.Name, rec.Generation, rec.Purpose, rec.AcceptanceCriteria, slices.Clone(rec.OwnedPaths)
				if !isVerifier {
					taskCostTier = rec.CostTier
				}
				comlinkPeer, ddpPrior, curEnum, curLabel, curRequested = strings.TrimSpace(mem.ComlinkPeer), rec.GraphDifficultyPrior, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
				curFamily = strings.ToLower(strings.TrimSpace(inferModelFamily(curLabel, curEnum, curRequested)))
				memRole, memQuota, memExplicit, memAllowSpill = mem.Role, mem.QuotaClass, mem.ExplicitModelPin, mem.AllowSpillover
				memScout = !isVerifier && isTrivialReadOnlyScoutMemberOrTask(mem, rec)
				annealBlocked, lastSwitchAt, memLastActive, maxRank = mem.AnnealBlockedGen, mem.LastModelSwitchAt, mem.LastActiveAt, ls.maxCostTierRankLocked()
				if bud := ls.aggregate.Budget(); bud != nil {
					budMax, budUsed = int64(bud.MaxTokens), int64(bud.UsedTokens)
				}
				if c.mgr.bucketCtrl != nil {
					if raw := c.mgr.bucketCtrl.ModelsSnapshot(); len(raw) > 0 {
						modelsSnap = ls.filterModelsForMemberLocked(raw, mem, rec.Name, isVerifier)
					}
				}
			}
		}
	}
	ls.mu.RUnlock()

	scKey, key, expID := swarmID+":"+normMem, taperTaskKey{swarmID: swarmID, taskName: canonTask}, EffectiveExperimentID(pol)
	c.mu.Lock()
	if isVerifier {
		switchesInGen = c.verifierSwitches[verifierSwitchKey(swarmID, canonTask, normMem, snapGen)]
		priorSwitches = switchesInGen
	} else if cat != "" {
		if st := c.trials[key]; st != nil {
			expID = nonEmpty(strings.TrimSpace(st.ExperimentID), expID)
			startedAt, priorSwitches = st.StartedAt, countMidTaskSwitches(st.Switches)
			if st.Generation == snapGen {
				switchesInGen = st.SwitchesThisGen
			}
			prevStep, prevCalls, startExpectedTaper = st.LastCheckStep, st.LastCheckCalls, st.StartExpectedTaper
		}
	}
	c.mu.Unlock()

	elOut, elErr := tapercompact.TryAppEvalMidtaskEligibility(
		swarmActive, backendAvail, isTaperEnabledMode(pol.Mode), memValid, memWaiting, memProtected,
		isVerifier, hasRec, recValid, resident, isRemote, driverModelProfile(c.mgr.ls) == "codex",
		hasClaimedAt, cat == "", pol.CrossTierEscalation, convID != "", memScout,
		int64(maxRank), budMax, budUsed, lastSwitchAt.IsZero(), int64(now.Sub(lastSwitchAt)),
		int64(time.Duration(pol.SwitchCooldownSec)*time.Second), int64(switchesInGen), int64(pol.MaxSwitchesPerGen),
	)
	if elErr != nil || !elOut.Allow {
		return false, "", nil
	}
	if elOut.CodexShortcut {
		return c.observeCodexTaper(ctx, ls, backend, key, normMem, convID, snapGen, claimedAt)
	}
	upwardOnly, sameFamilyUpOnly, maxRank := elOut.UpwardOnly, elOut.SameFamilyUpOnly, int(elOut.EffMaxRank)
	budgetConfigured, budgetRemPct := elOut.BudgetConfigured, elOut.BudgetRemPct

	if _, busy := c.mgr.sessionEvaluations.LoadOrStore(convID, struct{}{}); busy {
		return false, "", nil
	}
	defer c.mgr.sessionEvaluations.Delete(convID)
	arm, _ := AssignExperimentArmForExperiment(expID, swarmID+":"+canonTask, pol.TreatmentPct)

	ss, comlinkPeer, priorHW, ssOK, ssErr := c.fetchEvalSessionState(ctx, isRemote, swarmID, normMem, canonTask, convID, snapGen, comlinkPeer)
	if ssErr != nil || !ssOK || ss == nil || ss.ReportingWork {
		return false, "", ssErr
	}
	stepCount := max(hintStepCount, uint32(max(0, ss.StepCount)))
	var st *taperTrialState
	var modelCalls int
	var thinkingTok, totalTok int64
	var taskUsageSnap lsclient.TokenUsage
	var wasDeferredForPlanner bool
	var flushPending *pendingTaperSwitch

	c.mu.Lock()
	if !isVerifier && cat != "" {
		st = c.trials[key]
		if st == nil {
			initEnum := nonEmpty(curEnum, nonEmpty(curRequested, curLabel))
			sp := baselineStartProfileForModel(cat, cpGroup, curEnum, curLabel, curRequested)
			st = &taperTrialState{
				SwarmID: swarmID, TaskName: canonTask, MemberName: normMem, ConvID: convID, ExperimentID: expID,
				Category: cat, CheckpointGroup: cpGroup, Arm: arm, Mode: pol.Mode, Strategy: strategyForCategory(cat),
				StartProfile: sp, BaselineProfile: sp, InitialModel: initEnum, FinalModel: initEnum,
				CurrentEnum: curEnum, CurrentLabel: curLabel, CurrentRequested: curRequested,
				StartedAt: now, LastAccountedUsage: priorHW, Generation: snapGen, MaxCostTierRank: maxRank,
				GraphDifficultyPrior: ddpPrior, ReadOnly: readOnly, IsRemote: isRemote,
			}
			c.trials[key] = st
		} else if st.Generation != snapGen {
			st.Generation, st.GraphMemory, st.SwitchesThisGen = snapGen, cogitamus.Memory{}, 0
		}
		if isRemote {
			st.IsRemote = true
		}
		if ss.Usage != nil {
			c.observeSwitchCacheLocked(st, *ss.Usage, accountUsageDeltaLocked(st, *ss.Usage, curEnum, curLabel, curRequested, st.IsRemote || isRemote))
		}
		modelCalls, thinkingTok, totalTok, taskUsageSnap = max(st.TaskUsage.ModelCalls, st.TotalModelCalls), st.TaskUsage.ThinkingTokens, st.TaskUsage.InputTokens+st.TaskUsage.OutputTokens+st.TaskUsage.CacheReadTokens, st.TaskUsage
	} else if ss.Usage != nil {
		modelCalls, thinkingTok, totalTok, taskUsageSnap = ss.Usage.ModelCalls, ss.Usage.ThinkingTokens, ss.Usage.InputTokens+ss.Usage.OutputTokens+ss.Usage.CacheReadTokens, *ss.Usage
	}
	p := c.pendingSwitches[scKey]
	repStep, unsafeStep := false, false
	if p != nil {
		repStep, unsafeStep = sessionStateUnsafeToInterrupt(ss)
	}
	ppOut, _ := tapercompact.TryAppEvalMidtaskPendingAndPreview(
		p != nil, p != nil && !p.ExpiresAt.IsZero() && now.After(p.ExpiresAt),
		p != nil && p.TaskName == canonTask && p.Generation == snapGen && p.ConvID == convID,
		fromWatchdog, repStep, unsafeStep, p != nil && p.DeferredForPlanner,
		0, 0, DefaultCompactCacheColdIdleSec, 0, startedAt.IsZero(), now.UnixNano(), startedAt.UnixNano(),
		int64(pol.SyncDecisionTimeoutMs), DefaultTaperSyncDecisionTimeoutMs,
	)
	if ppOut.StaleDelete && p != nil {
		c.deletePendingSwitchLocked(scKey)
	}
	wasDeferredForPlanner = ppOut.DeferredFlag
	if ppOut.Action == "flush" && p != nil {
		cp := *p
		flushPending = &cp
	}
	c.mu.Unlock()
	if ppOut.Action == "return_false" {
		return false, "", nil
	}
	if flushPending != nil {
		if c.tryFlushPendingSwitchLockedOwner(ctx, scKey, ss, flushPending.ConvID == convID) {
			return true, flushPending.Action, nil
		}
		wasDeferredForPlanner = flushPending.DeferredForPlanner
	}
	if !routing.ShouldCheckMidTask(stepCount, prevStep, modelCalls, prevCalls, pol.MinStepsBeforeTaper, pol.MinModelCallsBeforeTaper, pol.CheckIntervalSteps, pol.CheckIntervalCalls, fromWatchdog) {
		return false, "", nil
	}
	c.mu.Lock()
	if st := c.trials[key]; st != nil {
		st.LastCheckAt, st.LastCheckStep, st.LastCheckCalls = now, stepCount, modelCalls
	}
	c.mu.Unlock()
	if modelsSnap == nil {
		if raw := c.mgr.ensureCatalogModels(ctx, nil); len(raw) > 0 {
			c.mgr.refreshChildEligibilitySnapshot(ls)
			ls.mu.RLock()
			if mRec := ls.aggregate.Member(normMem); mRec != nil {
				modelsSnap = ls.filterModelsForMemberLocked(raw, mRec, canonTask, isVerifier)
			}
			ls.mu.RUnlock()
		}
	}
	noTaperDown := routing.IsMidTaskTaperDownBlocked(snapGen, annealBlocked, memExplicit, memAllowSpill) || upwardOnly
	tReq := TaperRungRequest{
		CurrentEnum: curEnum, CurrentLabel: curLabel, CurrentRequested: curRequested, Role: memRole, QuotaClass: memQuota,
		ModelProfile: driverModelProfile(c.mgr.ls), Models: modelsSnap, Buckets: c.mgr.bucketCtrl,
		Congestion: c.mgr.CongestionSnapshot(), Eligible: c.mgr.buildTaperEligibilityPredicate(ls, normMem, canonTask, isVerifier),
		Now: now, MaxCostTierRank: maxRank, ReadOnly: readOnly, AllowLiteTail: pol.AllowLiteTail, ModelsExplicit: modelsSnap != nil,
	}

	var (
		downDec   TaperRungDecision
		hasDown   bool
		nextUpDec TaperRungDecision
		hasUp     bool
	)
	curRank := InferModelCostRank(curLabel, curEnum, curRequested)
	floorRank := annealMinRank(taskCostTier)
	if !noTaperDown && cat != "" {
		switch cat {
		case ModelExpCategoryThinkingEffort:
			downDec, hasDown = SelectNextThinkingRung(tReq)
		case ModelExpCategoryModelTier:
			downDec, hasDown = SelectNextModelTierRung(tReq)
		}
	}
	downRank := downDec.CostRank
	if hasDown && downRank <= 0 {
		downRank = InferModelCostRank(downDec.Label, downDec.Enum, downDec.Alias)
	}
	if !(memExplicit && !memAllowSpill) {
		switch cat {
		case ModelExpCategoryThinkingEffort:
			nextUpDec, hasUp = SelectPrevThinkingRung(tReq)
		case ModelExpCategoryModelTier:
			nextUpDec, hasUp = SelectPrevModelTierRung(tReq)
		}
	}
	var upFam string
	if hasUp {
		upFam = strings.ToLower(strings.TrimSpace(nonEmpty(nextUpDec.Family, inferModelFamily(nextUpDec.Label, nextUpDec.Enum, nextUpDec.Alias))))
	}
	var ctDec TaperRungDecision
	var hasCT bool
	if !(memExplicit && !memAllowSpill) && pol.CrossTierEscalation {
		ctDec, hasCT = SelectCrossTierEscalationRung(tReq, sameFamilyUpOnly)
	}
	rv, rvErr := tapercompact.TryAppSelectMidTaskRungs(tapercompact.F5MidRungValidIn{
		Cat: f5ClampUTF8(cat, 32), IsVerifier: isVerifier, NoTaperDown: noTaperDown,
		HasDown: hasDown, DownRank: int64(downRank), CurRank: int64(curRank), FloorRank: int64(floorRank),
		HasUp: hasUp, SameFamilyUpOnly: sameFamilyUpOnly, CurFamily: f5ClampUTF8(curFamily, 32), UpFamily: f5ClampUTF8(upFam, 32),
		HasCrossTier: hasCT, PolCrossTier: pol.CrossTierEscalation, GraphProp: pol.GraphPropagationEnabled,
		OwnedPaths: int64(len(ownedPaths)), MinOwnedPaths: int64(defaultGraphSplitMinOwnedPaths),
	})
	if rvErr != nil || rv.EarlyReturn {
		if rvErr != nil {
			return false, "", nil
		}
		return false, rv.ReturnAction, nil
	}
	if !rv.KeepDown {
		downDec, hasDown = TaperRungDecision{}, false
	}
	if !rv.KeepUp {
		nextUpDec, hasUp = TaperRungDecision{}, false
	} else if rv.IsCrossTierUp {
		nextUpDec, hasUp = ctDec, true
	}
	isCrossTierUp := rv.IsCrossTierUp
	nextDownDec := downDec
	canTaperThinking, canTaperModel, canEscalate := rv.CanTaperThinking, rv.CanTaperModel, rv.CanEscalate

	idleSec, ctxTokens, canCompactSwitch := c.memberIdleSeconds(swarmID, normMem, convID, memLastActive, now), sessionContextTokens(ss.Usage), isRemote || lsclient.SupportsContextCompact(c.mgr.ls, convID)
	var cacheBustWarning string
	var previewCacheCold, previewPreserved bool
	var previewBustUSD, previewSavingsUSD float64
	var previewFromRank, previewToRank, previewEstRemCalls int
	if hasDown {
		previewEstRemCalls = estimateRemainingCallsForTaper(0, false)
		pv := c.evaluateSwitchCache(ctx, pol, key, snapGen, tReq, cat, cpGroup, curEnum, curLabel, curRequested, nextDownDec, curRank, floorRank, ss.Usage, taskUsageSnap, modelCalls, previewEstRemCalls, idleSec, modelsSnap, readOnly, false, canCompactSwitch)
		previewCacheCold, previewPreserved, previewBustUSD, previewSavingsUSD, previewFromRank, previewToRank, cacheBustWarning = pv.cacheCold, pv.cachePreserved, pv.breakEven.CacheBustUSD, pv.breakEven.ExpectedSavingsUSD, pv.breakEven.FromRank, pv.breakEven.ToRank, formatCacheBustWarning(pv)
	}
	var lastCacheRead int64
	if ss.Usage != nil {
		lastCacheRead = ss.Usage.LastCallCacheReadTokens
	}
	pvOut, _ := tapercompact.TryAppEvalMidtaskPendingAndPreview(false, false, false, false, false, false, false, idleSec, c.mgr.ContextCompactPolicy().CacheColdIdleSec, DefaultCompactCacheColdIdleSec, lastCacheRead, startedAt.IsZero(), now.UnixNano(), startedAt.UnixNano(), int64(pol.SyncDecisionTimeoutMs), DefaultTaperSyncDecisionTimeoutMs)
	if !hasDown {
		previewCacheCold, previewFromRank = pvOut.PreviewCold, curRank
	}
	quotaConfigured, quotaRemPct, quotaRecent429s, quotaCongested := c.liveQuotaPressureSnapshot(modelsSnap, curEnum, curLabel, curRequested, now)
	c.applyMidTaskPoolCooldownPressure(curEnum, curLabel, curRequested, now, &quotaConfigured, &quotaRemPct, &quotaRecent429s, &quotaCongested)
	evalCtx, evalCancel := context.WithTimeout(ctx, time.Duration(pvOut.EvalTimeoutMs)*time.Millisecond)
	defer evalCancel()
	input := decisions.ModelTaperInput{
		SwarmID: swarmID, TaskName: canonTask, Purpose: purpose, AcceptanceCriteria: criteria,
		CurrentModel: nonEmpty(curEnum, curRequested), CurrentModelLabel: curLabel, ExperimentCategory: cat,
		CheckpointGroup: cpGroup, Strategy: strategyForCategory(cat), TaskCostTier: taskCostTier,
		PhaseSummary: fmt.Sprintf("reads=%d edits=%d cmds=%d mcp=%d contract=%t; %s", ss.ReadSteps, ss.EditSteps, ss.CommandSteps, ss.MCPSteps, ss.ContractToolCalled, ss.LastReplyExcerpt),
		RecentErrors: ss.LastError, CacheBustWarning: cacheBustWarning, OwnedPaths: ownedPaths, RecentTools: collectRecentStepTools(ss.RecentSteps),
		BudgetRemainingPct: budgetRemPct, QuotaRemainingPct: quotaRemPct, CacheBustUSD: previewBustUSD, ExpectedSavingsUSD: previewSavingsUSD,
		Generation: snapGen, ElapsedSeconds: pvOut.ElapsedSec, ThinkingTokens: thinkingTok, TotalTokens: totalTok, ContextTokens: ctxTokens,
		GraphDifficultyPrior: ddpPrior, FromPricingRank: previewFromRank, ToPricingRank: previewToRank, EstimatedRemainingCalls: previewEstRemCalls,
		ModelCalls: modelCalls, EditCount: ss.EditSteps, TestRunCount: ss.CommandSteps, ErrorCount: ss.ErrorSteps, RecentErrorCount: ss.RecentErrors,
		PriorSwitches: priorSwitches, QuotaRecent429s: quotaRecent429s, StepCount: stepCount, CanTaperThinking: canTaperThinking,
		CanTaperModel: canTaperModel, CanEscalate: canEscalate, ReadOnly: readOnly, CacheCold: previewCacheCold, CachePreserved: previewPreserved,
		BudgetConfigured: budgetConfigured, QuotaConfigured: quotaConfigured, QuotaCongested: quotaCongested, StartExpectedTaper: startExpectedTaper, CanCrossTierEscalate: isCrossTierUp,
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
				DecisionID: res.DecisionID, Action: recAction, BaselineAction: "keep",
				FromModel: from, ToModel: to, Confidence: conf, Generation: snapGen,
			})
		}
		c.mu.Unlock()
	}

	// Track sustained still_hard churn and emit advisory graph_split_hint when oversized & erroring.
	if !isVerifier && pol.GraphPropagationEnabled && ((hasStillHard && stillHard) || taperAction == "escalate") {
		churnCount := 0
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
		Category: cat, RawAction: taperAction, Confidence: conf, MinConfThinking: pol.MinConfThinking,
		MinConfModel: pol.MinConfModel, MinConfEscalate: pol.MinConfEscalate, HasAction: hasAct,
		CanTaperThinking: canTaperThinking, CanTaperModel: canTaperModel, CanEscalate: canEscalate,
	})
	isEscalation := actRes.Direction == routing.DirectionStepUp
	target := nextDownDec
	if isEscalation {
		target = nextUpDec
	}
	var cacheEval taperCacheEval
	var tgtCat, tgtGroup, tgtFam string
	var isSingleJump, cacheCrossTier, fariDenied, cacheBustBlocked bool
	if actRes.ShouldSwitch && (!isVerifier || isEscalation) && target.Enum != "" && !strings.EqualFold(target.Enum, curEnum) {
		cacheEval = c.evaluateSwitchCache(
			ctx, pol, key, snapGen, tReq, cat, cpGroup, curEnum, curLabel, curRequested, target, curRank, floorRank,
			ss.Usage, taskUsageSnap, modelCalls, remCalls, idleSec, modelsSnap, readOnly, isEscalation, canCompactSwitch,
		)
		tgtCat, tgtGroup = cacheEval.tgtCat, cacheEval.tgtGroup
		if !isEscalation {
			target, isSingleJump, cacheCrossTier = cacheEval.target, cacheEval.isSingleJump, cacheEval.crossTier
			fariDenied = !cacheEval.fariAdvice.Allowed && cacheEval.fariAdvice.Model != ""
			cacheBustBlocked = pol.CacheBreakEvenGate && !cacheEval.breakEven.Allow && cacheEval.breakEven.BlockedByCacheBust
		} else {
			tgtFam = strings.ToLower(strings.TrimSpace(nonEmpty(target.Family, inferModelFamily(target.Label, target.Enum, target.Alias))))
		}
	}
	decOut, decErr := tapercompact.TryAppEvalMidTaskDecision(tapercompact.F5MidDecisionIn{
		ShouldSwitch: actRes.ShouldSwitch, DirectionUp: isEscalation, IsVerifier: isVerifier,
		RecordedAction: f5ClampUTF8(actRes.RecordedAction, 32), EffectiveAction: f5ClampUTF8(actRes.EffectiveAction, 32), TaperAction: f5ClampUTF8(taperAction, 32),
		TargetEmpty: target.Enum == "", TargetSameAsCur: strings.EqualFold(target.Enum, curEnum),
		Cat: f5ClampUTF8(cat, 32), CpGroup: f5ClampUTF8(cpGroup, 64), TgtCat: f5ClampUTF8(tgtCat, 32), TgtGroup: f5ClampUTF8(tgtGroup, 64),
		IsSingleJump: isSingleJump, CacheCrossTier: cacheCrossTier, IsCrossTierUp: isCrossTierUp, PolCrossTier: pol.CrossTierEscalation,
		FariDenied: fariDenied, CacheBustBlocked: cacheBustBlocked, SameFamilyUpOnly: sameFamilyUpOnly,
		CurFamily: f5ClampUTF8(curFamily, 32), TgtFamily: f5ClampUTF8(tgtFam, 32), ShouldActuate: routing.ShouldActuate(pol.Mode, arm),
	})
	if decErr != nil {
		return false, "keep", nil
	}
	crossTier := decOut.CrossTier
	if !decOut.ProceedCommit {
		if decOut.RecToSelf {
			recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
		}
		if decOut.TrialNote != "" && !isVerifier && cat != "" {
			c.mu.Lock()
			if st := c.trials[key]; st != nil {
				appendUniqueTrialNote(st, decOut.TrialNote)
			}
			c.mu.Unlock()
		}
		if decOut.ShadowRecord {
			recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), target.Enum)
			c.mu.Lock()
			if st := c.trials[key]; st != nil {
				st.ShadowSwitchCount++
				appendUniqueTrialNote(st, fmt.Sprintf("shadow:%s(%s->%s@s%d)", taperAction, nonEmpty(curEnum, curLabel), target.Enum, stepCount))
			}
			c.mu.Unlock()
		}
		return decOut.ReturnVal, decOut.ReturnAction, nil
	}
	recordTaperDecision(actRes.RecordedAction, nonEmpty(curEnum, curLabel), target.Enum)
	stillEligible := func() bool {
		if isVerifier {
			return c.isVerifierStillEligible(ls, canonTask, snapGen, normMem, convID)
		}
		return activeWorkerSession(ls, canonTask, normMem, convID, snapGen)
	}
	queueDeferred := func(deferredForPlanner bool) {
		qNow := c.nowUTC()
		c.queuePendingSwitch(scKey, &pendingTaperSwitch{
			SwarmID: swarmID, TaskName: canonTask, MemberName: normMem, ConvID: convID, ComlinkPeer: comlinkPeer, Action: taperAction,
			Category: cat, CheckpointGroup: cpGroup, TargetCategory: tgtCat, TargetGroup: tgtGroup, Arm: arm, DecisionID: res.DecisionID,
			FromEnum: curEnum, FromLabel: curLabel, FromRequested: curRequested, PolicySHA: modelguide.EligibilityPolicySHA(), Target: target, BreakEven: cacheEval.breakEven,
			QueuedAt: qNow, ExpiresAt: qNow.Add(defaultPendingTaperSwitchTTL), Generation: snapGen, Confidence: conf, ContextTokens: cacheEval.ctxTokens,
			ModelCalls: modelCalls, StepCount: stepCount, IsRemote: isRemote, IsEscalation: isEscalation, CrossTier: crossTier,
			VerifierOnly: isVerifier, CacheColdBefore: cacheEval.cacheCold, DeferredForPlanner: deferredForPlanner, IsSingleJump: isSingleJump,
		})
	}
	fetchSafeState := func() (*lsclient.SessionState, bool, error) {
		if isRemote && c.remoteMidTaskTaperFunc() == nil {
			return nil, false, nil
		}
		curSS, _, _, ok, gErr := c.fetchEvalSessionState(ctx, isRemote, swarmID, normMem, canonTask, convID, snapGen, comlinkPeer)
		return curSS, ok, gErr
	}
	ss, sawActivePlanner, waitOK, waitErr := c.waitSafeStepWithFari(ctx, pol, isEscalation, wasDeferredForPlanner, fetchSafeState, stillEligible, queueDeferred)
	if !waitOK {
		return false, "", waitErr
	}
	sw, act, commitErr, requeue := c.commitMidTaskSwitch(ctx, ls, midTaskSwitchCommitInput{
		swarmID: swarmID, canonTask: canonTask, normMem: normMem, convID: convID, comlinkPeer: comlinkPeer, action: taperAction, cat: cat,
		cpGroup: cpGroup, tgtGroup: tgtGroup, arm: arm, decisionID: res.DecisionID, curEnum: curEnum, curLabel: curLabel, curRequested: curRequested,
		policySHA: modelguide.EligibilityPolicySHA(), target: target, breakEven: cacheEval.breakEven, modelsSnap: modelsSnap, ss: ss, pol: pol, snapGen: snapGen, conf: conf, ctxTokens: cacheEval.ctxTokens,
		switchesInGen: switchesInGen, modelCalls: modelCalls, stepCount: stepCount, isRemote: isRemote, isEscalation: isEscalation, crossTier: crossTier,
		verifierOnly: isVerifier, cacheColdBefore: cacheEval.cacheCold, deferredForPlanner: sawActivePlanner, isSingleJump: isSingleJump,
	})
	if !sw && requeue {
		queueDeferred(sawActivePlanner)
	}
	return sw, act, commitErr
}

func collectRecentStepTools(steps []lsclient.SessionStepSummary) []string {
	out := make([]string, 0, len(steps))
	for _, rs := range steps {
		if tok := nonEmpty(rs.ToolName, rs.Type); tok != "" {
			out = append(out, tok)
		}
	}
	return out
}

func (c *dynamicModelController) fetchEvalSessionState(ctx context.Context, isRemote bool, swarmID, normMem, canonTask, convID string, snapGen uint64, comlinkPeer string) (*lsclient.SessionState, string, lsclient.TokenUsage, bool, error) {
	if isRemote {
		rSnap, hasRemote := c.latestFreshRemoteProgressForTaskUnlocked(swarmID, normMem, canonTask, snapGen)
		if !hasRemote || rSnap.Killed {
			return nil, comlinkPeer, lsclient.TokenUsage{}, false, nil
		}
		if rSnap.Peer != "" && (comlinkPeer == "" || strings.EqualFold(comlinkPeer, "auto")) {
			comlinkPeer = rSnap.Peer
		}
		ss := remoteProgressToSessionState(rSnap, convID)
		if ss.Usage == nil {
			if ru, ok := c.latestRemoteUsage(swarmID, normMem, convID, canonTask, snapGen); ok {
				uCopy := ru
				ss.Usage = &uCopy
			}
		}
		return ss, comlinkPeer, lsclient.TokenUsage{}, true, nil
	}
	ss, ssErr := c.mgr.fetchSessionState(ctx, convID)
	if ssErr != nil || ss == nil {
		return nil, comlinkPeer, lsclient.TokenUsage{}, false, ssErr
	}
	var priorHW lsclient.TokenUsage
	if c.mgr.usageTracker != nil {
		priorHW = c.mgr.usageTracker.HighWater(convID)
		if ss.Usage != nil {
			clamped := c.mgr.usageTracker.ApplyMonotonicUsage(convID, *ss.Usage)
			ss.Usage = &clamped
		}
	}
	return ss, comlinkPeer, priorHW, true, nil
}

func (c *dynamicModelController) snapshotMonotonicUsageOffLock(ctx context.Context, convID string, ss *lsclient.SessionState) (lsclient.TokenUsage, bool) {
	if c == nil || c.mgr == nil || convID == "" {
		return lsclient.TokenUsage{}, false
	}
	var usage lsclient.TokenUsage
	hasUsage := false
	if c.mgr.ls != nil && !isComlinkConvID(convID) && !activeconv.IsExecConvID(convID) {
		uTimeout := min(1200*time.Millisecond, c.actionRPCTimeout)
		if c.actionRPCTimeout <= 0 {
			uTimeout = 1200 * time.Millisecond
		}
		uCtx, uCancel := context.WithTimeout(ctx, uTimeout)
		if up, ok := c.mgr.ls.(lsclient.TokenUsageProvider); ok {
			if u, uErr := up.GetCascadeTokenUsage(uCtx, convID); uErr == nil && u != nil {
				usage, hasUsage = *u, true
			}
		} else if ssp, ok := c.mgr.ls.(lsclient.SessionStateProvider); ok {
			if curSS, sErr := ssp.GetCascadeSessionState(uCtx, convID); sErr == nil && curSS != nil && curSS.Usage != nil {
				usage, hasUsage = *curSS.Usage, true
			}
		}
		uCancel()
	}
	if ss != nil && ss.Usage != nil {
		if hasUsage {
			usage = clampMonotonicTokenUsage(usage, *ss.Usage)
		} else {
			usage, hasUsage = *ss.Usage, true
		}
	}
	if c.mgr.usageTracker != nil {
		if hasUsage {
			usage = c.mgr.usageTracker.ApplyMonotonicUsage(convID, usage)
		} else if hw := c.mgr.usageTracker.HighWater(convID); hw != (lsclient.TokenUsage{}) {
			usage, hasUsage = hw, true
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

func (m *Manager) ensureCatalogModels(ctx context.Context, models []lsclient.ModelInfo) []lsclient.ModelInfo {
	if len(models) > 0 || models != nil || m == nil {
		return models
	}
	if m.bucketCtrl != nil {
		models = m.bucketCtrl.ModelsSnapshot()
	}
	if len(models) == 0 && m.ls != nil {
		mCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		models, _ = fetchBucketCatalog(mCtx, m.ls, m.bucketCtrl, "")
		cancel()
	}
	return models
}

func (c *dynamicModelController) fetchSessionState(ctx context.Context, convID string) (*lsclient.SessionState, error) {
	return c.mgr.fetchSessionState(ctx, convID)
}

func (m *Manager) fetchSessionState(ctx context.Context, convID string) (*lsclient.SessionState, error) {
	if m == nil || m.ls == nil || convID == "" {
		return nil, nil
	}
	sCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if ssp, ok := m.ls.(lsclient.SessionStateProvider); ok {
		return ssp.GetCascadeSessionState(sCtx, convID)
	}
	traj, err := m.ls.GetCascadeTrajectory(sCtx, convID)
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
		ss.ErrorSteps, ss.RecentErrors = 1, 1
	}
	if tup, ok := m.ls.(lsclient.TokenUsageProvider); ok {
		if u, uErr := tup.GetCascadeTokenUsage(sCtx, convID); uErr == nil && u != nil {
			ss.Usage = u
		}
	}
	return ss, nil
}

func pollSafeStepFari(ctx context.Context, grace, pollEvery time.Duration, safeStepGate, isEscalation, sawActivePlanner bool, fetch func() (*lsclient.SessionState, bool, error), stillEligible func() bool, queueDeferred func(bool)) (*lsclient.SessionState, bool, bool, error) {
	ss, ok, err := fetch()
	if !ok {
		return nil, sawActivePlanner, false, err
	}
	if grace <= 0 || grace > defaultSafeStepGraceTimeout {
		grace = defaultSafeStepGraceTimeout
	}
	if pollEvery <= 0 {
		pollEvery = defaultSafeStepPollInterval
	}
	for deadline := time.Now().Add(grace); ; {
		reporting, unsafeStep := sessionStateUnsafeToInterrupt(ss)
		out, sErr := tapercompact.TryAppEvalStepSafety(true, reporting, unsafeStep, ss.ActivePlannerResponse, isEscalation, safeStepGate, sawActivePlanner, int64(time.Until(deadline)), int64(pollEvery))
		if sErr != nil {
			return ss, sawActivePlanner, false, nil
		}
		sawActivePlanner = out.NextSawPlanner
		switch out.Action {
		case "proceed":
			return ss, sawActivePlanner, stillEligible(), nil
		case "defer":
			if queueDeferred != nil {
				queueDeferred(out.QueueDeferredFlag)
			}
			return ss, sawActivePlanner, false, nil
		case "poll":
			if !stillEligible() {
				return ss, sawActivePlanner, false, nil
			}
			select {
			case <-ctx.Done():
				return ss, sawActivePlanner, false, ctx.Err()
			case <-time.After(time.Duration(out.SleepNs)):
			}
			if ss, ok, err = fetch(); !ok {
				return nil, sawActivePlanner, false, err
			}
		default:
			return ss, sawActivePlanner, false, nil
		}
	}
}

func (c *dynamicModelController) waitSafeStepWithFari(ctx context.Context, pol DynamicModelPolicy, isEscalation, sawActivePlanner bool, fetch func() (*lsclient.SessionState, bool, error), stillEligible func() bool, queueDeferred func(bool)) (*lsclient.SessionState, bool, bool, error) {
	return pollSafeStepFari(ctx, c.safeStepGraceTimeout, c.safeStepPollInterval, pol.SafeStepGate, isEscalation, sawActivePlanner, fetch, stillEligible, queueDeferred)
}

func (c *dynamicModelController) resolveMidTaskSwitchCompact(ctx context.Context, key taperTaskKey, gen uint64, cat, cpGroup, tgtGroup, fromLabel, fromEnum, fromReq string, target TaperRungDecision, usage *lsclient.TokenUsage, models []lsclient.ModelInfo) (compact bool, checkpointModel string) {
	if c == nil || c.mgr == nil {
		return false, ""
	}
	compactPol := c.mgr.ContextCompactPolicy()
	elasticMode, effArm, piggybackArmAllowed := EffectiveContextElasticMode(compactPol), EffectiveContextElasticArm(compactPol, key.swarmID, key.taskName), true
	if elasticMode.CanMutate() || compactPol.ElasticArm != "" {
		piggybackArmAllowed, _ = CheckArmAllows(effArm, contextelastic.ActionCompact, true)
	}
	canSwitch := c.mgr.contextCompact != nil && c.mgr.contextCompact.canCompactOnSwitch(key, gen, compactPol)
	targetRank := cmp.Or(target.CostRank, InferModelCostRank(target.Label, target.Enum, target.Alias))
	targetMetering := classifyModelMetering(target.BucketID, target.Enum, target.Alias, target.Label)
	out, err := tapercompact.TryAppEvalMidTaskSwitchCompact(
		compactPol.Mode == TaperModeOff, elasticMode == contextelastic.ModeOff, piggybackArmAllowed, canSwitch, cat == ModelExpCategoryModelTier,
		f5LowUTF8(InferModelCheckpoint(fromLabel, fromEnum, fromReq), 128), f5LowUTF8(nonEmpty(target.Checkpoint, InferModelCheckpoint(target.Label, target.Enum, target.Alias)), 128),
		f5LowUTF8(cpGroup, 64), f5LowUTF8(tgtGroup, 64), compactPol.MinWTUCtxTokens, compactPol.RotateBoundaryCtxTokens, sessionContextTokens(usage),
		int64(targetRank), f5LowUTF8(targetMetering, 16), c.mgr.contextCompact != nil,
	)
	if err != nil {
		return false, ""
	}
	if out.NeedCheckpointModel {
		checkpointModel = c.mgr.contextCompact.resolveCheckpointModel(ctx, compactPol, targetMetering, targetRank, target.Enum, models, out.Compact)
	}
	return out.Compact, checkpointModel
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

func (c *dynamicModelController) applyMidTaskPoolCooldownPressure(
	curEnum, curLabel, curRequested string,
	now time.Time,
	quotaConfigured *bool,
	quotaRemPct *float64,
	quotaRecent429s *int,
	quotaCongested *bool,
) {
	if c == nil || c.mgr == nil {
		return
	}
	for _, key := range []string{curEnum, curLabel, curRequested} {
		if strings.TrimSpace(key) == "" {
			continue
		}
		if st, active := c.mgr.GetPoolCooldown(key, now); active {
			*quotaCongested = true
			if st.Strikes > *quotaRecent429s {
				*quotaRecent429s = st.Strikes
			} else if *quotaRecent429s < 1 {
				*quotaRecent429s = 1
			}
			*quotaConfigured = true
			if *quotaRemPct < 0 {
				*quotaRemPct = 0
			}
			return
		}
	}
}

// FailoverMemberPoolPreservingHistory aborts an unhealthy/cooled-down turn and fails the member over
// to a healthy pool preserving conversation history (without resetting ConversationID).
func (m *Manager) FailoverMemberPoolPreservingHistory(
	ctx context.Context,
	swarmID, memberName, taskName string,
	opts ...QuotaTurnGuardOption,
) QuotaTurnGuardResult {
	req := QuotaTurnGuardRequest{
		SwarmID:                swarmID,
		MemberName:             memberName,
		TaskName:               taskName,
		Trigger:                "midtask_failover",
		ForceCurrentPoolSwitch: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&req)
		}
	}
	return m.GuardPreTurnDispatch(ctx, req)
}
