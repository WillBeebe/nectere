package swarm

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/tapercompact"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	defaultCompactWaitIdleTimeout  = 4 * time.Second
	defaultCompactActionRPCTimeout = 5 * time.Second
)

type compactTrialState struct {
	SwarmID, TaskName, MemberName, Role, ConvID, ExperimentID, MeteringClass, Arm, Mode, ModelID, ModelEnum, ModelLabel, ModelRequested string
	Events                                                                                                                              []decisions.CompactEvalEvent
	StartedAt, LastEvalAt, LastCompactAt                                                                                                time.Time
	BaselineUsage, LatestUsage                                                                                                          lsclient.TokenUsage
	Generation                                                                                                                          uint64
	ModelRank, TaskTier, ReadSteps, ErrorSteps, CheckpointCount, DissentCount, ReworkCount, CompactionsInGen                            int
	PeakCtxTokens, OverheadMs                                                                                                           int64
	ReadOnly, Claimed, Reported, Finalized, IsRemote                                                                                    bool
}

type contextCompactController struct {
	mgr                                                         *Manager
	policyPtr                                                   atomic.Pointer[ContextCompactPolicy]
	nowFn                                                       func() time.Time
	actionRPCTime, waitIdleTimeout, safeStepGrace, safeStepPoll time.Duration
	closed                                                      atomic.Bool
	wg                                                          sync.WaitGroup
	elastic                                                     atomic.Pointer[swarmContextElastic]
	policySeq                                                   atomic.Uint64
	mu                                                          sync.Mutex
	history                                                     compactHistory
	trials                                                      map[taperTaskKey]*compactTrialState
	evalInFlight                                                map[string]struct{}
	compactInFlight                                             map[string]time.Time
	lastEvalStep                                                map[string]uint32
	lastObservedAt                                              map[string]time.Time
}

func newContextCompactController(mgr *Manager) *contextCompactController {
	c := &contextCompactController{
		mgr: mgr, actionRPCTime: defaultCompactActionRPCTimeout, waitIdleTimeout: defaultCompactWaitIdleTimeout,
		safeStepGrace: defaultSafeStepGraceTimeout, safeStepPoll: defaultSafeStepPollInterval,
		trials: map[taperTaskKey]*compactTrialState{}, evalInFlight: map[string]struct{}{},
		compactInFlight: map[string]time.Time{}, lastEvalStep: map[string]uint32{}, lastObservedAt: map[string]time.Time{},
	}
	pol := ContextCompactPolicyFromEnv()
	c.policyPtr.Store(&pol)
	return c
}

func (c *contextCompactController) policy() ContextCompactPolicy {
	if c == nil {
		return DefaultContextCompactPolicy()
	}
	if p := c.policyPtr.Load(); p != nil {
		return *p
	}
	return DefaultContextCompactPolicy()
}

func (c *contextCompactController) nowUTC() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn().UTC()
	}
	return time.Now().UTC()
}

func (c *contextCompactController) close() {
	if c == nil {
		return
	}
	c.closed.Store(true)
	if el := c.elastic.Load(); el != nil && el.gate != nil {
		el.gate.Close(c.nowUTC())
	}
	c.wg.Wait()
}

func (c *contextCompactController) setCompactInFlight(key string) {
	c.mu.Lock()
	c.compactInFlight[key] = c.nowUTC()
	c.mu.Unlock()
}
func (c *contextCompactController) clearCompactInFlight(key string) {
	c.mu.Lock()
	delete(c.compactInFlight, key)
	c.mu.Unlock()
}

// SetContextCompactPolicy updates the manager's runtime compaction experiment policy.
func (m *Manager) SetContextCompactPolicy(pol ContextCompactPolicy) {
	if m == nil || m.contextCompact == nil {
		return
	}
	norm, c := NormalizeContextCompactPolicy(pol), m.contextCompact
	c.mu.Lock()
	if !norm.Adaptive || norm.Mode == TaperModeOff || c.history.experiment != norm.ExperimentID {
		c.history = compactHistory{}
	}
	c.policyPtr.Store(&norm)
	c.mu.Unlock()
	elasticMode := EffectiveContextElasticMode(norm)
	if elasticMode != contextelastic.ModeOff || c.elastic.Load() != nil {
		if el := m.ContextElastic(); el != nil && el.gate != nil {
			seq, toggles := c.policySeq.Add(1), contextelastic.FeatureToggles{}
			if elasticMode.CanMutate() {
				if mask, err := contextelastic.ArmMaskFor(EffectiveContextElasticArm(norm, "default", "policy")); err == nil {
					toggles = contextelastic.FeatureToggles{
						Admission: mask.Admission, Projection: mask.ContextManage, NativeCompact: mask.ContextManage || mask.ProductionRef,
						FreshAssignment: mask.ContextManage, RestorationAdvice: true, JointDecisions: mask.ModelTaper && mask.ContextManage, Affinity: true,
					}
				}
			}
			el.gate.UpdatePolicyRevision(fmt.Sprintf("pol_swarm_%d", seq), elasticMode, toggles)
		}
	}
}

// ContextCompactPolicy returns the manager's active compaction experiment policy.
func (m *Manager) ContextCompactPolicy() ContextCompactPolicy {
	if m == nil || m.contextCompact == nil {
		return DefaultContextCompactPolicy()
	}
	return m.contextCompact.policy()
}

// CompactExperimentReport returns the metering-isolated compaction experiment report.
func (m *Manager) CompactExperimentReport(ctx context.Context, filter decisions.CompactExperimentFilter) (decisions.CompactExperimentReport, error) {
	if m != nil {
		if runner := m.JevRunner(); runner != nil {
			return runner.CompactExperimentReport(ctx, filter)
		}
	}
	return decisions.CompactExperimentReport{Cohorts: []decisions.CompactCohortReport{}, MeteringCounts: map[string]int{}, GeneratedAt: time.Now().UTC(), MeteringIsolated: true}, nil
}

// MaybeEvaluateContextCompact runs one compaction decision evaluation for a local member.
// In shadow mode (default), it logs the prediction and returns applied=false without interrupting.
func (m *Manager) MaybeEvaluateContextCompact(ctx context.Context, swarmID, taskName, memberName, triggerPoint string) (bool, string, error) {
	if m == nil || m.contextCompact == nil {
		return false, "", nil
	}
	return m.contextCompact.evaluateMember(ctx, swarmID, taskName, memberName, triggerPoint)
}

func classifyModelMetering(bucketID, enum, req, label string) string {
	bid, prof := strings.TrimSpace(bucketID), currentCompiledProfile()
	hasWTU := func(b string) bool {
		spec, ok := prof.bucketSpecByLow[strings.ToLower(b)]
		return b != "" && (prof.isWTUOffloadBucket(b) || (ok && strings.EqualFold(spec.Unit, "WTU")))
	}
	var lookupWTU bool
	if e, ok := prof.lookupAny(enum, req, label); ok {
		lookupWTU = hasWTU(e.bucketID)
	}
	res, err := tapercompact.TryAppClassifyModelMetering(f5LowUTF8(bid, 128), hasWTU(bid), lookupWTU, strings.TrimSpace(enum) != "" || strings.TrimSpace(label) != "" || strings.TrimSpace(req) != "")
	if err != nil {
		return decisions.MeteringClassUnknown
	}
	return res
}

func classifyMemberMetering(mem *MemberRecord) string {
	if mem == nil {
		return decisions.MeteringClassUnknown
	}
	if isWTUMemberModel(mem) {
		return decisions.MeteringClassWTU
	}
	return classifyModelMetering(mem.BucketID, mem.ModelEnum, mem.ModelRequested, mem.ModelLabel)
}

func sessionContextTokens(u *lsclient.TokenUsage) int64 {
	if u == nil {
		return 0
	}
	v, err := tapercompact.TryAppSessionContextTokens(u.LastCallContextTokens, u.LastCallInputTokens, u.LastCallCacheReadTokens, u.LastCallCacheWriteTokens, u.InputTokens, u.CacheReadTokens, u.CacheWriteTokens, int64(u.ModelCalls))
	if err != nil {
		return 0
	}
	return v
}

func (c *contextCompactController) memberHighWater(swarmID string, rec *TaskRecord, mem *MemberRecord) (lsclient.TokenUsage, bool) {
	if c == nil || c.mgr == nil || mem == nil {
		return lsclient.TokenUsage{}, false
	}
	if isComlinkMember(mem) && c.mgr.dynamicModel != nil {
		var tn string
		var gen uint64
		if rec != nil {
			tn, gen = rec.Name, rec.Generation
		}
		return c.mgr.dynamicModel.latestRemoteUsage(swarmID, mem.Name, mem.ConversationID, tn, gen)
	}
	if !isComlinkMember(mem) && c.mgr.usageTracker != nil && mem.ConversationID != "" {
		return c.mgr.usageTracker.HighWater(mem.ConversationID), true
	}
	return lsclient.TokenUsage{}, false
}

func (c *contextCompactController) onTaskClaimedLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil || mem == nil || activeconv.IsExecConvID(mem.ConversationID) {
		return
	}
	pol := c.policy()
	if EffectiveContextElasticMode(pol) == contextelastic.ModeOff && (c.mgr.JevRunner() == nil || !isTaperEnabledMode(pol.Mode)) {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	if el := c.mgr.ContextElastic(); el != nil && el.gate != nil {
		el.gate.ObserveGeneration(swarmID, rec.Name, mem.Name, rec.Generation)
	}
	key, now, isRemote := taperTaskKey{swarmID: swarmID, taskName: rec.Name}, c.nowUTC(), isComlinkMember(mem)
	hw, _ := c.memberHighWater(swarmID, rec, mem)
	arm, _ := AssignExperimentArmForExperiment(pol.ExperimentID, swarmID+":"+rec.Name, pol.TreatmentPct)
	rank := cmp.Or(InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested), 2)
	if rank < 0 {
		rank = 2
	}
	mid := nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
	c.mu.Lock()
	if existing := c.trials[key]; existing == nil || existing.Finalized {
		c.trials[key] = &compactTrialState{
			SwarmID: swarmID, TaskName: rec.Name, MemberName: mem.Name, Role: mem.Role, ConvID: mem.ConversationID, ExperimentID: pol.ExperimentID,
			MeteringClass: classifyMemberMetering(mem), Arm: arm, Mode: pol.Mode, ModelID: mid, ModelEnum: mem.ModelEnum, ModelLabel: mem.ModelLabel,
			ModelRequested: mem.ModelRequested, StartedAt: now, Claimed: true, TaskTier: CostTierRank(rec.CostTier), ReadOnly: rec.ReadOnly,
			BaselineUsage: hw, LatestUsage: hw, Generation: rec.Generation, ModelRank: rank, PeakCtxTokens: hw.LastCallContextTokens, IsRemote: isRemote,
		}
	} else {
		if rec.Generation > existing.Generation {
			existing.Generation, existing.CompactionsInGen = rec.Generation, 0
		}
		existing.Reported, existing.MemberName, existing.ConvID, existing.ModelID = false, mem.Name, mem.ConversationID, mid
		existing.ModelEnum, existing.ModelLabel, existing.ModelRequested, existing.ModelRank = mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, rank
		existing.MeteringClass, existing.IsRemote = classifyMemberMetering(mem), existing.IsRemote || isRemote
	}
	if mem.ConversationID != "" {
		c.lastObservedAt[mem.ConversationID] = now
	}
	c.mu.Unlock()
}

func (c *contextCompactController) onTaskReportedLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, _ nex.WorkOutcome) {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil || mem == nil || activeconv.IsExecConvID(mem.ConversationID) {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	key, hw := taperTaskKey{swarmID: swarmID, taskName: rec.Name}, c.memberHighWater
	hval, _ := hw(swarmID, rec, mem)
	c.mu.Lock()
	if st := c.trials[key]; st != nil && !st.Finalized {
		st.Reported, st.LatestUsage = true, clampMonotonicTokenUsage(hval, st.LatestUsage)
		st.PeakCtxTokens = max(st.PeakCtxTokens, st.LatestUsage.LastCallContextTokens)
	}
	c.mu.Unlock()
	pol := c.policy()
	if elasticActive := EffectiveContextElasticMode(pol) != contextelastic.ModeOff; (elasticActive || c.mgr.JevRunner() != nil) && (isTaperEnabledMode(pol.Mode) || elasticActive) && sessionContextTokens(&hval) >= pol.RotateBoundaryCtxTokens {
		c.spawnEval(nil, swarmID, rec.Name, mem.Name, "task_boundary", 0)
	}
}

func (c *contextCompactController) onTaskFinalizedLocked(ls *liveSwarm, rec *TaskRecord, _ string, outcome string, autoReclaim bool) {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}
	if autoReclaim && outcome == "reject" {
		c.mu.Lock()
		if st := c.trials[key]; st != nil && !st.Finalized {
			st.ReworkCount++
			st.DissentCount++
		}
		c.mu.Unlock()
		return
	}
	c.mu.Lock()
	st := c.trials[key]
	if st == nil || st.Finalized {
		c.mu.Unlock()
		return
	}
	convID := st.ConvID
	st.Finalized = true
	cp := *st
	cp.Events = slices.Clone(st.Events)
	delete(c.trials, key)
	c.mu.Unlock()

	if !cp.Reported {
		if (cp.IsRemote || isComlinkConvID(convID)) && c.mgr.dynamicModel != nil {
			if ru, ok := c.mgr.dynamicModel.latestRemoteUsage(swarmID, cp.MemberName, convID, rec.Name, cp.Generation); ok {
				cp.LatestUsage = clampMonotonicTokenUsage(ru, cp.LatestUsage)
			}
		} else if c.mgr.usageTracker != nil && convID != "" {
			cp.LatestUsage = clampMonotonicTokenUsage(c.mgr.usageTracker.HighWater(convID), cp.LatestUsage)
		}
	}
	runner, trafficSrc := c.mgr.taperRunnerLocked(ls)
	if runner == nil {
		return
	}
	accepted := strings.EqualFold(strings.TrimSpace(outcome), "accept")
	gen1Accepted := accepted && cp.Generation == 1 && cp.ReworkCount == 0 && !slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })
	c.learnCompactLength(&cp, trafficSrc, gen1Accepted)
	if len(cp.Events) == 0 && cp.PeakCtxTokens < c.policy().minCtxForMetering(cp.MeteringClass) {
		return
	}
	now, usage := c.nowUTC(), routing.ComputeUsageDelta(toRoutingTokenUsage(cp.BaselineUsage), toRoutingTokenUsage(cp.LatestUsage), cp.ModelRank, cp.IsRemote)
	pol, comparable := c.policy(), cp.Generation == 1 && cp.ReworkCount == 0 && cp.CompactionsInGen == 0
	evIns := make([]tapercompact.F5CompactTrialEvIn, len(cp.Events))
	for i, ev := range cp.Events {
		var sTok int64
		var sUSD float64
		if comparable && !ev.Applied {
			sTok, sUSD = EstimateCompactionCounterfactual(ev.CtxBeforeTokens, max(0, cp.LatestUsage.ModelCalls-ev.CallsAtEval), cp.ModelRank, ev.CacheCold, cp.MeteringClass)
		}
		evIns[i] = tapercompact.F5CompactTrialEvIn{
			OrigIdx: int64(i), Action: f5ClampUTF8(ev.Action, 32), BaselineAction: f5ClampUTF8(ev.BaselineAction, 32),
			TriggerPoint: f5ClampUTF8(ev.TriggerPoint, 32), DecisionId: f5ClampUTF8(ev.DecisionID, 128),
			CtxBefore: ev.CtxBeforeTokens, CallsAtEval: int64(ev.CallsAtEval), Applied: ev.Applied, STok: sTok, SUsd: sUSD,
		}
	}
	trial, outcomes := summarizeCompactTrialEvents(swarmID, rec.Name, convID, outcome, accepted, gen1Accepted, comparable, pol.RotateBoundaryCtxTokens, now, cp, usage.Delta, usage.CostUSD, evIns)
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		pCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = runner.RecordCompactTrial(pCtx, trial)
		for _, o := range outcomes {
			_ = runner.RecordOutcomeAsync(o)
		}
	}()
}

func (c *contextCompactController) maybeTriggerStepCompact(w *swarmPromptSupervisor, target supervisedMember, sum lsclient.TrajectorySummary) {
	if c == nil || c.mgr == nil || c.closed.Load() {
		return
	}
	pol, isRemote := c.policy(), isComlinkConvID(target.convID)
	comlinkEnabled := isRemote && c.mgr.dynamicModel != nil && c.mgr.dynamicModel.isParentMidTaskComlinkEnabled(target.swarmID)
	var rSnap RemoteTaskProgressSnapshot
	var remoteOK bool
	if comlinkEnabled {
		rSnap, remoteOK = c.mgr.dynamicModel.latestFreshRemoteProgressForTaskUnlocked(target.swarmID, target.memberName, target.activeTaskName, 0)
	}
	stepCount := int64(sum.StepCount)
	if isRemote && remoteOK {
		stepCount = int64(max(0, rSnap.StepCount))
	}
	if ok, err := tapercompact.TryAppShouldTriggerStepCompact(
		target.activeTaskName != "", activeconv.IsExecConvID(target.convID), EffectiveContextElasticMode(pol) == contextelastic.ModeOff,
		c.mgr.JevRunner() != nil, isTaperEnabledMode(pol.Mode), isRemote, comlinkEnabled, remoteOK,
		remoteOK && remoteProgressRunnableForTaper(rSnap), int64(rSnap.CheckpointCount), int64(rSnap.StepsSinceCheckpoint),
		sum.Killed, int64(len(sum.WaitingSteps)), f5ClampUTF8(strings.ToUpper(sum.Status), 64), stepCount, int64(pol.MinStepsSinceCheckpoint),
	); err == nil && ok {
		c.spawnEval(w, target.swarmID, target.activeTaskName, target.memberName, "mid_task", uint32(stepCount))
	}
}

func (c *contextCompactController) spawnEval(w *swarmPromptSupervisor, swarmID, taskName, memberName, trigger string, stepCount uint32) {
	if c == nil || c.closed.Load() {
		return
	}
	pol, scKey := c.policy(), swarmID+":"+normalizeMemberName(memberName)
	c.mu.Lock()
	if _, busy := c.evalInFlight[scKey]; busy {
		c.mu.Unlock()
		return
	}
	if trigger == "mid_task" && stepCount > 0 {
		if prev := c.lastEvalStep[scKey]; prev > 0 && stepCount >= prev && stepCount < prev+uint32(max(1, pol.CheckIntervalSteps)) {
			c.mu.Unlock()
			return
		}
		c.lastEvalStep[scKey] = stepCount
	}
	c.evalInFlight[scKey] = struct{}{}
	c.mu.Unlock()
	c.wg.Add(1)
	run := func(baseCtx context.Context) {
		defer c.wg.Done()
		defer func() { c.mu.Lock(); delete(c.evalInFlight, scKey); c.mu.Unlock() }()
		evalCtx, cancel := context.WithTimeout(cmp.Or(baseCtx, context.Background()), 15*time.Second)
		defer cancel()
		_, _, _ = c.evaluateMember(evalCtx, swarmID, taskName, memberName, trigger)
	}
	if w != nil && w.HostPromptSupervisor != nil {
		w.Go(run)
	} else {
		go run(context.Background())
	}
}

func (c *contextCompactController) evaluateMember(ctx context.Context, swarmID, taskName, memberName, triggerPoint string) (bool, string, error) {
	if c == nil || c.mgr == nil || c.closed.Load() {
		return false, "", nil
	}
	pol := c.policy()
	elasticMode := EffectiveContextElasticMode(pol)
	if !isTaperEnabledMode(pol.Mode) && elasticMode == contextelastic.ModeOff {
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
		runner                                                                                        *decisions.ShadowRunner
		trafficSrc, convID, role, metering, curEnum, curLabel, curReq, comlinkPeer                    string
		canonTask, purpose, criteria                                                                  string
		ownedPaths                                                                                    []string
		lastSwitchAt                                                                                  time.Time
		readOnly, isRemote, pendingReviewOrVote, swarmAct, memValid, memExec, isCoord, recActAssigned bool
		snapGen                                                                                       uint64
		rank                                                                                          int
		budMax, budUsed                                                                               int64
	)
	ls.mu.RLock()
	swarmAct = ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive
	if swarmAct {
		runner, trafficSrc = c.mgr.taperRunnerLocked(ls)
		if mem := ls.aggregate.Member(normMem); mem != nil && mem.State != MemberStateKilled {
			memValid = true
			convID, memExec = mem.ConversationID, activeconv.IsExecConvID(mem.ConversationID)
			role, isCoord = mem.Role, mem.Role == RoleCoordinator
			isRemote, comlinkPeer = isComlinkMember(mem), strings.TrimSpace(mem.ComlinkPeer)
			metering, curEnum, curLabel, curReq, lastSwitchAt = classifyMemberMetering(mem), mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, mem.LastModelSwitchAt
			rank = InferModelCostRank(curLabel, curEnum, curReq)
			if rec := lookupTaskFuzzyLocked(ls, taskName); rec != nil {
				recActAssigned = rec.Status == TaskStatusActive && rec.Assignee == normMem
				canonTask, purpose, criteria = rec.Name, rec.Purpose, rec.AcceptanceCriteria
				ownedPaths, readOnly, snapGen = slices.Clone(rec.OwnedPaths), rec.ReadOnly, rec.Generation
			}
			if bud := ls.aggregate.Budget(); bud != nil {
				budMax, budUsed = int64(bud.MaxTokens), int64(bud.UsedTokens)
			}
			pendingReviewOrVote = memberHasPendingReviewOrBallotLocked(ls, normMem)
		}
	}
	ls.mu.RUnlock()

	pre, preErr := tapercompact.TryAppEvalCompactPrecheck(
		isTaperEnabledMode(pol.Mode), elasticMode == contextelastic.ModeOff, swarmAct, runner != nil,
		memValid, memExec, isCoord, pol.AllowCoordinatorShadow, f5ClampUTF8(triggerPoint, 32), recActAssigned,
		convID != "", isRemote, isRemote || lsclient.SupportsContextCompact(c.mgr.ls, convID),
		c.mgr.dynamicModel != nil && c.mgr.dynamicModel.isParentMidTaskComlinkEnabled(swarmID),
		c.mgr.dynamicModel != nil && c.mgr.dynamicModel.isTaperInFlight(swarmID, canonTask, snapGen, normMem),
		int64(rank), budMax, budUsed,
	)
	if preErr != nil || !pre.Allow {
		return false, "", nil
	}
	rank = int(pre.EffRank)
	budgetRemPct := pre.BudgetRemPct

	if _, busy := c.mgr.sessionEvaluations.LoadOrStore(convID, struct{}{}); busy {
		return false, "", nil
	}
	defer c.mgr.sessionEvaluations.Delete(convID)
	now := c.nowUTC()
	key := taperTaskKey{swarmID: swarmID, taskName: nonEmpty(canonTask, normMem)}
	arm, _ := AssignExperimentArmForExperiment(pol.ExperimentID, swarmID+":"+key.taskName, pol.TreatmentPct)

	c.mu.Lock()
	st := c.trials[key]
	var tReported, convMatch, memMatch, sameGen, lastZero bool
	var tGen, compInGen, elapsedNs int64
	if st != nil {
		tReported, convMatch, memMatch, sameGen, lastZero = st.Reported, st.ConvID == convID, st.MemberName == normMem, st.Generation == snapGen, st.LastCompactAt.IsZero()
		tGen, compInGen = int64(st.Generation), int64(st.CompactionsInGen)
		if !lastZero {
			elapsedNs = int64(now.Sub(st.LastCompactAt))
		}
	}
	tg, tgErr := tapercompact.TryAppEvalCompactTrialGate(st != nil, f5ClampUTF8(triggerPoint, 32), canonTask != "", tReported, convMatch, memMatch, sameGen, int64(snapGen), tGen, lastZero, elapsedNs, int64(time.Duration(pol.CooldownSec)*time.Second), compInGen, int64(pol.MaxCompactionsPerGen))
	if tgErr != nil || !tg.Allow {
		c.mu.Unlock()
		return false, "", nil
	}
	if st == nil {
		st = &compactTrialState{
			SwarmID: swarmID, TaskName: key.taskName, MemberName: normMem, Role: role, ConvID: convID, ExperimentID: pol.ExperimentID,
			MeteringClass: metering, Arm: arm, Mode: pol.Mode, ModelID: nonEmpty(curEnum, nonEmpty(curReq, curLabel)),
			ModelEnum: curEnum, ModelLabel: curLabel, ModelRequested: curReq, StartedAt: now, Generation: snapGen, ModelRank: rank, IsRemote: isRemote,
		}
		c.trials[key] = st
	} else {
		if tg.ResetGenCompactions {
			st.Generation, st.CompactionsInGen = snapGen, 0
		}
		if isRemote {
			st.IsRemote = true
		}
	}
	prevObs := c.lastObservedAt[convID]
	c.lastObservedAt[convID] = now
	priorCompactions, startedAt := st.CompactionsInGen, st.StartedAt
	c.mu.Unlock()

	var ss *lsclient.SessionState
	var rSnapModel string
	if c.mgr.dynamicModel != nil {
		var ok bool
		var ssErr error
		if ss, comlinkPeer, _, ok, ssErr = c.mgr.dynamicModel.fetchEvalSessionState(ctx, isRemote, swarmID, normMem, canonTask, convID, snapGen, comlinkPeer); ssErr != nil || !ok {
			return false, "", ssErr
		}
		if isRemote {
			if rSnap, has := c.mgr.dynamicModel.latestFreshRemoteProgressForTaskUnlocked(swarmID, normMem, canonTask, snapGen); has {
				rSnapModel = strings.TrimSpace(rSnap.CurrentModelEnum)
			}
		}
	} else if !isRemote {
		var ssErr error
		if ss, ssErr = c.mgr.fetchSessionState(ctx, convID); ssErr != nil || ss == nil {
			return false, "", ssErr
		}
		if c.mgr.usageTracker != nil && ss.Usage != nil {
			clamped := c.mgr.usageTracker.ApplyMonotonicUsage(convID, *ss.Usage)
			ss.Usage = &clamped
		}
	} else {
		return false, "", nil
	}
	if ss == nil || ss.Usage == nil || (triggerPoint == "mid_task" && ss.ReportingWork) {
		return false, "", nil
	}
	usage, idleSec, recentlySwitched := *ss.Usage, int64(0), isRecentlySwitched(lastSwitchAt, now, pol.CacheColdIdleSec)
	if !prevObs.IsZero() && now.After(prevObs) {
		idleSec = int64(now.Sub(prevObs).Seconds())
	}
	metricsOut, metricsErr := tapercompact.TryAppEvalCompactSessionMetrics(tapercompact.F5CompactMetricsIn{
		LastCallCtx: usage.LastCallContextTokens, LastIn: usage.LastCallInputTokens, LastCacheR: usage.LastCallCacheReadTokens, LastCacheW: usage.LastCallCacheWriteTokens,
		CumIn: usage.InputTokens, CumCacheR: usage.CacheReadTokens, CumCacheW: usage.CacheWriteTokens, ModelCalls: int64(usage.ModelCalls),
		StepsSinceCkpt: int64(ss.StepsSinceCheckpoint), CkptCount: int64(ss.CheckpointCount), StepCount: int64(ss.StepCount),
		IsMidTask: triggerPoint == "mid_task", IsTaskBoundary: triggerPoint == "task_boundary", MinCtxForMetering: pol.minCtxForMetering(metering),
		RotateBoundaryCtx: pol.RotateBoundaryCtxTokens, MinStepsSinceCkpt: int64(pol.MinStepsSinceCheckpoint), IdleSec: idleSec, ColdIdleSec: pol.CacheColdIdleSec, RecentlySwitched: recentlySwitched,
	})
	if metricsErr != nil || !metricsOut.Allow {
		return false, "", nil
	}
	lastCtx, stepsSinceCkpt, cacheCold, cacheHitPct := metricsOut.LastCtx, int(metricsOut.EffStepsSinceCkpt), metricsOut.CacheCold, metricsOut.CacheHitPct
	pvTime, _ := tapercompact.TryAppEvalMidtaskPendingAndPreview(false, false, false, false, false, false, false, idleSec, 0, DefaultCompactCacheColdIdleSec, 0, startedAt.IsZero(), now.UnixNano(), startedAt.UnixNano(), int64(pol.SyncTimeoutMs), 1500)
	in := decisions.ContextCompactInput{
		SwarmID: swarmID, TaskName: canonTask, MemberName: normMem, Role: role, CurrentModel: nonEmpty(curEnum, curReq), CurrentModelLabel: curLabel,
		MeteringClass: metering, TriggerPoint: triggerPoint, PhaseSummary: fmt.Sprintf("reads=%d edits=%d cmds=%d mcp=%d ckpts=%d; %s", ss.ReadSteps, ss.EditSteps, ss.CommandSteps, ss.MCPSteps, ss.CheckpointCount, ss.LastReplyExcerpt),
		RecentErrors: ss.LastError, Purpose: purpose, AcceptanceCriteria: criteria, OwnedPaths: ownedPaths, RecentTools: collectRecentStepTools(ss.RecentSteps),
		BudgetRemainingPct: budgetRemPct, CacheHitRatioPct: cacheHitPct, Generation: snapGen, LastCallCtxTokens: lastCtx,
		CumulativeInTokens: usage.InputTokens, CumulativeCacheRead: usage.CacheReadTokens, CumulativeOutTokens: usage.OutputTokens,
		IdleSeconds: idleSec, ElapsedSeconds: pvTime.ElapsedSec, ModelRank: rank, ModelCalls: usage.ModelCalls, StepCount: ss.StepCount,
		CheckpointCount: ss.CheckpointCount, StepsSinceCheckpt: stepsSinceCkpt, ReadSteps: ss.ReadSteps, EditSteps: ss.EditSteps,
		CommandSteps: ss.CommandSteps, ErrorSteps: ss.ErrorSteps, RecentErrorsCount: ss.RecentErrors, PriorCompactions: priorCompactions, CacheCold: cacheCold, RecentlySwitched: recentlySwitched, ReadOnly: readOnly,
	}
	baseline := ComputeBaselineCompactAction(in, pol)
	ev := decisions.CompactEvalEvent{At: now, TriggerPoint: triggerPoint, Action: decisions.CompactActionKeep, BaselineAction: baseline, CtxBeforeTokens: lastCtx, CallsAtEval: usage.ModelCalls, StepCount: ss.StepCount, IdleSeconds: idleSec, CacheCold: cacheCold}
	el, effArm := c.mgr.ContextElastic(), EffectiveContextElasticArm(pol, swarmID, key.taskName)
	if elasticMode != contextelastic.ModeOff {
		resEv, rErr := el.evalMemberResident(ctx, in, pol, elasticMode, effArm, convID, pendingReviewOrVote, cacheCold)
		if rErr != nil {
			return false, "", rErr
		}
		ev = resEv
	} else {
		if pol.Adaptive && trafficSrc == DecisionTrafficSourceLive {
			c.predictCompactTail(st, convID, pol, in, &ev)
		}
		if ev.WouldKeep && routing.ShouldActuate(pol.Mode, arm) {
			ev.LocalKeep, ev.Reason = true, "short_warm_tail"
		} else {
			spec := decisions.BuildContextCompactPrompt(in)
			c.mgr.recordTaperEvaluation(trafficSrc, spec.Hook)
			el.recordLegacyEvaluateSync()
			evalCtx, cancel := context.WithTimeout(ctx, time.Duration(pol.SyncTimeoutMs)*time.Millisecond)
			res, evalErr := runner.EvaluateSync(evalCtx, spec, decisions.ShadowMeta{SwarmID: swarmID, TaskName: canonTask, RunID: convID, NodeID: normMem, BaselineLabel: baseline})
			cancel()
			if evalErr != nil || res.Blocked {
				return false, "", evalErr
			}
			if action, conf, ok := res.ChoiceAnswer("compact_action"); ok && action != "" {
				ev.Action, ev.Confidence = action, conf
			}
			ev.DecisionID = res.DecisionID
			ev.ContextBloated, _, _, _ = res.NoulAnswer("context_bloated")
			ev.Urgency, _, _, _ = res.ScoreAnswer("compaction_urgency")
		}
	}
	action, conf, applied := ev.Action, ev.Confidence, false
	c.mu.Lock()
	current, finalized, sameGen, reported := c.trials[key] == st, st.Finalized, st.Generation == snapGen, st.Reported
	c.mu.Unlock()
	shouldAct := shouldActuateElasticStandaloneForMetering(pol, elasticMode, effArm, metering, role, arm, action, conf, pendingReviewOrVote)
	if commitOK, cErr := tapercompact.TryAppEvalCompactCommitGate(current, finalized, sameGen, triggerPoint == "mid_task", reported, pol == c.policy(), shouldAct, isRemote || c.mgr.ls != nil); cErr == nil && commitOK {
		effectiveEnum := curEnum
		if isRemote {
			effectiveEnum = nonEmpty(curEnum, nonEmpty(rSnapModel, curReq))
		}
		if overheadMs, ok := c.applyCompaction(ctx, ls, isRemote, swarmID, convID, comlinkPeer, normMem, canonTask, snapGen, effectiveEnum, curLabel, metering, rank, triggerPoint, priorCompactions+1, lastCtx, conf, ev.DecisionID, pol); ok {
			applied, ev.Applied, ev.OverheadMs = true, true, overheadMs
		}
	}
	c.mu.Lock()
	if cur := c.trials[key]; cur == st && !cur.Finalized && cur.Generation == snapGen {
		if !cur.Reported {
			cur.LatestUsage = clampMonotonicTokenUsage(usage, cur.LatestUsage)
		}
		cur.PeakCtxTokens, cur.ReadSteps, cur.ErrorSteps, cur.CheckpointCount, cur.LastEvalAt = max(cur.PeakCtxTokens, lastCtx), max(cur.ReadSteps, ss.ReadSteps), max(cur.ErrorSteps, ss.ErrorSteps), max(cur.CheckpointCount, ss.CheckpointCount), now
		if applied {
			cur.LastCompactAt, cur.CompactionsInGen, cur.OverheadMs = now, cur.CompactionsInGen+1, cur.OverheadMs+ev.OverheadMs
		}
		cur.Events = append(cur.Events, ev)
	}
	c.mu.Unlock()
	return applied, action, nil
}

func summarizeCompactTrialEvents(swarmID, taskName, convID, outcome string, accepted, gen1Accepted, comparable bool, rotBoundary int64, now time.Time, cp compactTrialState, d routing.TokenUsage, costUSD float64, evIns []tapercompact.F5CompactTrialEvIn) (decisions.CompactTrial, []decisions.Outcome) {
	var shadowCompacts, shadowRotates, appliedCompacts, baselineCompacts int
	var cfSavedUSD float64
	var cfSavedTok int64
	var outcomes []decisions.Outcome
	countedShadow := false
	for start := 0; start == 0 || start < len(evIns); start += 256 {
		sum, sErr := tapercompact.TryAppSummarizeCompactTrial(evIns[start:min(len(evIns), start+256)], comparable, int64(cp.LatestUsage.ModelCalls), rotBoundary, accepted)
		if sErr != nil {
			break
		}
		shadowCompacts, shadowRotates = shadowCompacts+int(sum.ShadowCompacts), shadowRotates+int(sum.ShadowRotates)
		appliedCompacts, baselineCompacts = appliedCompacts+int(sum.AppliedCompacts), baselineCompacts+int(sum.BaselineCompacts)
		if !countedShadow && sum.CfSavedTok != 0 {
			cfSavedTok, cfSavedUSD, countedShadow = cfSavedTok+sum.CfSavedTok, cfSavedUSD+sum.CfSavedUsd, true
		}
		for _, out := range sum.Outcomes {
			if out.ActualLabel == decisions.CompactActionCompactNow {
				countedShadow = true
			}
			ben, okCopy := out.Beneficial, out.Accepted
			outcomes = append(outcomes, decisions.Outcome{
				DecisionID: out.DecisionId, Hook: decisions.HookContextCompact, BaselineLabel: out.BaselineLabel, ActualLabel: out.ActualLabel,
				ActualBool: &ben, OutcomeSuccess: &okCopy, Notes: fmt.Sprintf("rem_calls=%d ctx=%d cf_usd=%.4f cf_tok=%d", out.RemCalls, out.CtxBefore, out.CfUsd, out.CfTok),
			})
		}
	}
	return decisions.CompactTrial{
		TrialID: fmt.Sprintf("cmp:%s:%s:g%d:%d", swarmID, taskName, cp.Generation, now.UnixNano()), ExperimentID: cp.ExperimentID,
		MeteringClass: cp.MeteringClass, Role: cp.Role, Arm: cp.Arm, Mode: cp.Mode, SwarmID: swarmID, TaskName: taskName,
		MemberName: cp.MemberName, ConvID: convID, ModelID: cp.ModelID, OutcomeStatus: strings.TrimSpace(outcome), Events: cp.Events,
		ModelRank: cp.ModelRank, Generation: int(cp.Generation), EvalCount: len(cp.Events), ShadowCompactCount: shadowCompacts,
		ShadowRotateCount: shadowRotates, AppliedCompactCount: appliedCompacts, BaselineCompactCount: baselineCompacts, PeakCtxTokens: cp.PeakCtxTokens,
		TotalTokens: d.InputTokens + d.CacheReadTokens + d.CacheWriteTokens + d.OutputTokens + d.ThinkingTokens,
		InputTokens: d.InputTokens, CacheReadTokens: d.CacheReadTokens, CacheWriteTokens: d.CacheWriteTokens, OutputTokens: d.OutputTokens,
		ThinkingTokens: d.ThinkingTokens, TotalModelCalls: d.ModelCalls, ReadSteps: cp.ReadSteps, ErrorSteps: cp.ErrorSteps,
		CheckpointCount: cp.CheckpointCount, DissentCount: cp.DissentCount, ReworkCount: cp.ReworkCount, CostEstimateUSD: costUSD,
		CounterfactualSavedUSD: cfSavedUSD, CounterfactualSavedTokens: cfSavedTok, InterruptOverheadMs: cp.OverheadMs, Accepted: accepted,
		Gen1Accepted: gen1Accepted, StartedAt: cp.StartedAt, CompletedAt: now, CreatedAt: now,
	}, outcomes
}

func (c *contextCompactController) canCompactOnSwitch(key taperTaskKey, gen uint64, pol ContextCompactPolicy) bool {
	if c == nil || !pol.CompactOnModelSwitch {
		return false
	}
	elasticMode := EffectiveContextElasticMode(pol)
	armAllows, gateAllows := true, true
	var effArm contextelastic.ArmID
	if elasticMode.CanMutate() || pol.ElasticArm != "" {
		effArm = EffectiveContextElasticArm(pol, key.swarmID, key.taskName)
		armAllows, _ = CheckArmAllows(effArm, contextelastic.ActionCompact, true)
	}
	el := c.elastic.Load()
	if c.mgr != nil {
		el = c.mgr.ContextElastic()
	}
	if el != nil && el.gate != nil {
		gateAllows, _ = el.gate.CanPiggybackCompact(ContextActionPreconditions{
			SwarmID: key.swarmID, TaskName: key.taskName, Arm: effArm, Generation: gen, IsPiggyback: true,
		})
	}
	c.mu.Lock()
	st := c.trials[key]
	var finalized, reported, sameGen, lastZero bool
	var compInGen, elapsedNs int64
	if st != nil {
		finalized, reported, sameGen, compInGen, lastZero = st.Finalized, st.Reported, st.Generation == gen, int64(st.CompactionsInGen), st.LastCompactAt.IsZero()
		if !lastZero {
			elapsedNs = int64(c.nowUTC().Sub(st.LastCompactAt))
		}
	}
	c.mu.Unlock()
	ok, err := tapercompact.TryAppCanCompactOnSwitch(
		pol.CompactOnModelSwitch, pol.Mode != TaperModeOff, elasticMode.CanMutate(), armAllows, gateAllows,
		st != nil, finalized, reported, sameGen, compInGen, int64(pol.MaxCompactionsPerGen),
		lastZero, elapsedNs, int64(time.Duration(pol.CooldownSec)*time.Second),
	)
	return err == nil && ok
}

func (c *contextCompactController) recordPiggybackCompact(swarmID, taskName string, gen uint64, ctxTokens int64) {
	if c == nil || swarmID == "" || taskName == "" {
		return
	}
	now := c.nowUTC()
	key := taperTaskKey{swarmID: swarmID, taskName: taskName}
	c.mu.Lock()
	if st := c.trials[key]; st != nil && !st.Finalized && gen == st.Generation {
		st.Events = append(st.Events, decisions.CompactEvalEvent{
			At: now, TriggerPoint: "model_switch", Action: decisions.CompactActionCompactNow,
			CtxBeforeTokens: ctxTokens, Applied: true, Reason: "taper_checkpoint",
		})
		st.LastCompactAt = now
		st.CompactionsInGen++
		if ctxTokens > st.PeakCtxTokens {
			st.PeakCtxTokens = ctxTokens
		}
	}
	c.mu.Unlock()
}

func (c *contextCompactController) resolveCheckpointModel(ctx context.Context, pol ContextCompactPolicy, metering string, rank int, curEnum string, models []lsclient.ModelInfo, forceIfOffload bool) string {
	if offload, err := tapercompact.TryAppShouldOffloadCheckpoint(pol.OffloadCheckpointModel, int64(rank), forceIfOffload, f5LowUTF8(decisions.NormalizeMeteringClass(metering), 16)); err != nil || !offload {
		return ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if explicit := strings.TrimSpace(pol.CheckpointModel); explicit != "" {
		if resolved := c.resolveExplicitCheckpointModel(ctx, explicit, models); resolved != "" && !strings.EqualFold(resolved, curEnum) {
			return resolved
		}
		return ""
	}
	if c != nil && c.mgr != nil {
		models = c.mgr.ensureCatalogModels(ctx, models)
		if isExternalHostModelCatalog(models, driverModelProfile(c.mgr.ls), nil) {
			return ""
		}
	}
	floorPct := LiteQuotaFloorPct()
	if best, ok := SelectHighestLiteModel(models, floorPct); ok && strings.TrimSpace(best.ModelEnum) != "" && !strings.EqualFold(best.ModelEnum, curEnum) {
		return best.ModelEnum
	}
	if fb := c.resolveFlashNextFallback(ctx, models, floorPct); fb != "" && !strings.EqualFold(fb, curEnum) {
		return fb
	}
	return ""
}

func (c *contextCompactController) resolveExplicitCheckpointModel(ctx context.Context, query string, models []lsclient.ModelInfo) string {
	q := strings.TrimSpace(query)
	if q == "" {
		return ""
	}
	for _, m := range models {
		if strings.EqualFold(strings.TrimSpace(m.ModelEnum), q) {
			return m.ModelEnum
		}
	}
	if enum, _, _, _, ok := CanonicalModelSpec(q); ok && strings.TrimSpace(enum) != "" {
		return enum
	}
	if strings.HasPrefix(strings.ToUpper(q), "MODEL_") {
		return q
	}
	if c != nil && c.mgr != nil && c.mgr.ls != nil {
		rCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		res, err := c.mgr.ls.ResolveModel(rCtx, q)
		cancel()
		if err == nil && strings.TrimSpace(res.Enum) != "" {
			return res.Enum
		}
	}
	return q
}

func (c *contextCompactController) resolveFlashNextFallback(ctx context.Context, models []lsclient.ModelInfo, floorPct float64) string {
	var flashEnum, resolvedEnum string
	if e, ok := currentCompiledProfile().lookup("flash-next"); ok {
		flashEnum = strings.TrimSpace(e.enum)
	}
	if c != nil && c.mgr != nil && c.mgr.ls != nil {
		rCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		res, err := c.mgr.ls.ResolveModel(rCtx, "flash-next")
		cancel()
		if err == nil {
			resolvedEnum = strings.TrimSpace(res.Enum)
		}
	}
	cands := make([]tapercompact.F5CkptModelIn, len(models))
	for i, m := range models {
		cands[i] = tapercompact.F5CkptModelIn{
			OrigIdx: int64(i), EnumLow: f5LowUTF8(m.ModelEnum, 128), LabelLow: f5LowUTF8(m.Label, 128),
			MatchesFlashAlias: slices.ContainsFunc(m.AliasHints, func(a string) bool { return strings.EqualFold(strings.TrimSpace(a), "flash-next") }),
			Disabled:          m.Disabled, QuotaKnown: m.QuotaKnown, QuotaPct: f5FiniteOrZero(m.QuotaPct),
		}
	}
	var flashBlocked, resolvedBlocked bool
	for start := 0; start == 0 || start < len(cands); start += 256 {
		end := min(len(cands), start+256)
		pick, err := tapercompact.TryAppPickFlashNextFallback(f5FiniteOrZero(floorPct), f5LowUTF8(flashEnum, 128), f5LowUTF8(resolvedEnum, 128), cands[start:end])
		if err != nil {
			return ""
		}
		if pick.FlashFallbackIdx >= 0 {
			return models[pick.FlashFallbackIdx].ModelEnum
		}
		flashBlocked = flashBlocked || pick.FlashEnumBlocked
		resolvedBlocked = resolvedBlocked || pick.ResolvedEnumBlocked
	}
	if resolvedEnum != "" && !resolvedBlocked {
		return resolvedEnum
	}
	if flashEnum != "" && !flashBlocked {
		return flashEnum
	}
	return ""
}

func (c *contextCompactController) waitForSafeStep(ctx context.Context, swarmID, convID, normMem, canonTask string, snapGen uint64, pol ContextCompactPolicy, isRemote bool) bool {
	fetch := func() (*lsclient.SessionState, bool, error) {
		if isRemote {
			if c.mgr.dynamicModel == nil {
				return nil, false, nil
			}
			rSnap, ok := c.mgr.dynamicModel.latestFreshRemoteProgressForTaskUnlocked(swarmID, normMem, canonTask, snapGen)
			if !ok || rSnap.Killed {
				return nil, false, nil
			}
			return remoteProgressToSessionState(rSnap, convID), true, nil
		}
		curSS, err := c.mgr.fetchSessionState(ctx, convID)
		return curSS, err == nil && curSS != nil, nil
	}
	_, _, ok, _ := pollSafeStepFari(ctx, c.safeStepGrace, c.safeStepPoll, pol.SafeStepGate, false, false, fetch, func() bool { return true }, nil)
	return ok
}

// An idle harness can already have a new lease queued. Recheck the board
// after the idle probe so a delayed boundary decision cannot affect it.
func compactBoundaryCurrent(ls *liveSwarm, task, worker, convID string, gen uint64) bool {
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		return false
	}
	mem := ls.aggregate.Member(worker)
	if mem == nil || mem.State == MemberStateKilled || mem.ConversationID != convID {
		return false
	}
	if task != "" {
		t := ls.aggregate.Task(task)
		if t == nil || t.Generation != gen || t.Assignee != worker || (t.Status != TaskStatusReported && t.Status != TaskStatusReviewed) {
			return false
		}
	}
	for _, name := range ls.aggregate.TaskOrder() {
		if t := ls.aggregate.Task(name); t != nil && t.Assignee == worker && t.Status == TaskStatusActive {
			return false
		}
	}
	return true
}

func (c *contextCompactController) safeIdle(ctx context.Context, convID string) bool {
	ss, err := c.mgr.fetchSessionState(ctx, convID)
	if err != nil || ss == nil || !strings.Contains(strings.ToUpper(ss.Status), "IDLE") {
		return false
	}
	reporting, unsafe := sessionStateUnsafeToInterrupt(ss)
	return !reporting && !unsafe
}

func (c *contextCompactController) recordCompactBoardEntry(ls *liveSwarm, normMem, canonTask, comlinkPeer, ckptModel, triggerPoint, decisionID string, snapGen uint64, ctxBefore int64, conf float64, isMidTask, isRemote bool) {
	ls.mu.Lock()
	if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
		meta := map[string]string{
			"trigger": triggerPoint, "ctx_before_tokens": strconv.FormatInt(ctxBefore, 10),
			"confidence": fmt.Sprintf("%.3f", conf), "decision_id": decisionID, "compact_only": strconv.FormatBool(!isMidTask),
		}
		if ckptModel != "" {
			meta["checkpoint_model"] = ckptModel
		}
		if isRemote {
			meta["remote"] = "true"
			if comlinkPeer != "" {
				meta["peer"] = comlinkPeer
			}
		}
		_, _ = c.mgr.appendBoardLocked(ls, BoardEntry{
			Kind: BoardKindSystem, Action: "context_compacted", Author: RoleCoordinator, Mentions: []string{normMem},
			TaskName: canonTask, Channel: "task:" + canonTask, Meta: meta,
			Text: fmt.Sprintf("Compacted @%s (%s, gen %d, ctx_before=%d, conf=%.2f, trigger=%s)", normMem, canonTask, snapGen, ctxBefore, conf, triggerPoint),
		})
		c.mgr.scheduleDirtyFlushLocked(ls)
	}
	ls.mu.Unlock()
}

func (c *contextCompactController) executeGatedCompaction(
	ls *liveSwarm, owner ContextActionOwner, swarmID, convID, comlinkPeer, normMem, canonTask string,
	snapGen uint64, triggerPoint string, seq int, ctxBefore int64, conf float64, decisionID, ckptModel string,
	pol ContextCompactPolicy, isMidTask, isRemote bool, fn func(start time.Time, msgID string) (int64, bool, error),
) (int64, bool) {
	el := c.mgr.ContextElastic()
	ticket, gateOK := el.acquireCompactExecutionGate(owner, contextelastic.ActionCompact, false, isMidTask, swarmID, convID, normMem, canonTask, "", snapGen, fmt.Sprintf("c%d", seq), decisionID, pol, ls)
	if !gateOK {
		return 0, false
	}
	var compactSuccess bool
	var rpcErr error
	defer func() {
		el.releaseCompactExecutionGate(ticket, swarmID, decisionID, contextelastic.ActionCompact, pol, compactSuccess, rpcErr, c.nowUTC())
	}()
	flightKey := activeTaskKey(swarmID, canonTask, snapGen, normMem)
	c.setCompactInFlight(flightKey)
	defer c.clearCompactInFlight(flightKey)
	if okFence, _ := el.Gate().VerifyCommitFence(ticket, snapGen, false, false, false); !okFence {
		return 0, false
	}
	msgID := fmt.Sprintf("nectere-compact-%s-%s-g%d-c%d", swarmID, sanitizeName(nonEmpty(canonTask, normMem)), snapGen, seq)
	overheadMs, ok, err := fn(time.Now(), msgID)
	rpcErr = err
	if !ok {
		return 0, false
	}
	compactSuccess = true
	c.recordCompactBoardEntry(ls, normMem, canonTask, comlinkPeer, ckptModel, triggerPoint, decisionID, snapGen, ctxBefore, conf, isMidTask, isRemote)
	return overheadMs, true
}

func (c *contextCompactController) compactionModelsEligible(ls *liveSwarm, normMem, canonTask, curEnum, curLabel, ckptModel string) bool {
	if c == nil || c.mgr == nil || ls == nil {
		return false
	}
	c.mgr.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return false
	}
	mem := ls.aggregate.Member(normMem)
	if mem == nil || mem.State == MemberStateKilled {
		return false
	}
	isRev := mem.Role == RoleVerifier
	if _, err := ls.checkMemberExecutionEligibilityLocked(mem, canonTask, isRev); err != nil {
		return false
	}
	if strings.TrimSpace(curEnum) != "" && !strings.EqualFold(strings.TrimSpace(curEnum), strings.TrimSpace(mem.ModelEnum)) {
		if _, err := ls.checkMemberExecutionEligibilityLocked(mem, canonTask, isRev, curEnum, nonEmpty(curLabel, mem.ModelLabel), curEnum); err != nil {
			return false
		}
	}
	if ckpt := strings.TrimSpace(ckptModel); ckpt != "" {
		if _, err := ls.checkMemberExecutionEligibilityLocked(mem, canonTask, isRev, ckpt, "", ckpt); err != nil {
			return false
		}
	}
	return true
}

func (c *contextCompactController) applyCompaction(
	ctx context.Context, ls *liveSwarm, isRemote bool, swarmID, convID, comlinkPeer, normMem, canonTask string, snapGen uint64,
	curEnum, curLabel, metering string, rank int, triggerPoint string, seq int, ctxBefore int64, conf float64, decisionID string, pol ContextCompactPolicy,
) (int64, bool) {
	isMidTask, owner, remoteFn := triggerPoint == "mid_task", ActionOwnerCompact, RemoteMidTaskTaperFunc(nil)
	if isRemote {
		if !isMidTask || c.mgr.dynamicModel == nil {
			return 0, false
		}
		if remoteFn = c.mgr.dynamicModel.remoteMidTaskTaperFunc(); remoteFn == nil {
			return 0, false
		}
		owner = ActionOwnerRemote
	} else if !lsclient.SupportsContextCompact(c.mgr.ls, convID) {
		return 0, false
	}
	ckptModel := c.resolveCheckpointModel(ctx, pol, metering, rank, curEnum, nil, false)
	if !c.compactionModelsEligible(ls, normMem, canonTask, curEnum, curLabel, ckptModel) {
		return 0, false
	}
	if (isMidTask && (!c.waitForSafeStep(ctx, swarmID, convID, normMem, canonTask, snapGen, pol, isRemote) || !activeWorkerSession(ls, canonTask, normMem, convID, snapGen))) ||
		(!isMidTask && (!c.safeIdle(ctx, convID) || !compactBoundaryCurrent(ls, canonTask, normMem, convID, snapGen))) {
		return 0, false
	}
	return c.executeGatedCompaction(ls, owner, swarmID, convID, comlinkPeer, normMem, canonTask, snapGen, triggerPoint, seq, ctxBefore, conf, decisionID, ckptModel, pol, isMidTask, isRemote,
		func(start time.Time, msgID string) (int64, bool, error) {
			if isRemote {
				if !c.compactionModelsEligible(ls, normMem, canonTask, curEnum, curLabel, ckptModel) {
					return 0, false, nil
				}
				rCtx, rCancel := context.WithTimeout(ctx, max(defaultRemoteTaperRPCTimeout, c.actionRPCTime))
				remoteRes, remoteErr := remoteFn(rCtx, RemoteMidTaskTaperRequest{
					SwarmID: swarmID, Peer: comlinkPeer, MemberName: normMem, TaskName: canonTask, ConvID: convID, Action: decisions.CompactActionCompactNow,
					FromModelEnum: curEnum, FromModelLabel: curLabel, TargetModelEnum: nonEmpty(curEnum, nonEmpty(curLabel, "default")), TargetModelLabel: curLabel,
					CheckpointModel: ckptModel, DecisionID: decisionID, Reason: "context_compact", ClientMessageID: msgID, Generation: snapGen, Confidence: conf, SafeStepGate: pol.SafeStepGate, Compact: true,
				})
				rCancel()
				if remoteErr != nil || !remoteRes.Applied || remoteRes.CompactSkipped {
					return 0, false, remoteErr
				}
				if remoteRes.Usage != nil {
					c.mgr.dynamicModel.mu.Lock()
					if rp := c.mgr.dynamicModel.remoteProgress[remoteMemberKey{swarmID: swarmID, memberName: normMem}]; rp != nil {
						merged := clampMonotonicTokenUsage(*remoteRes.Usage, rp.usage)
						rp.usage, rp.hasUsage, rp.snap.Usage = merged, hasAnyTokenUsage(merged), &merged
					}
					c.mgr.dynamicModel.mu.Unlock()
				}
				return cmp.Or(remoteRes.InterruptOverheadMs, time.Since(start).Milliseconds()), true, nil
			}
			if isMidTask {
				cCtx, cancel := context.WithTimeout(ctx, c.actionRPCTime)
				err := c.mgr.ls.CancelCascadeInvocation(cCtx, convID, false)
				cancel()
				if err != nil {
					return 0, false, err
				}
				wCtx, wCancel := context.WithTimeout(ctx, c.waitIdleTimeout)
				timedOut, waitErr := c.mgr.ls.WaitForConversationFullyIdle(wCtx, convID, true)
				wCancel()
				if ((waitErr != nil || timedOut) && (c.mgr.dynamicModel == nil || !c.mgr.dynamicModel.confirmConversationIdle(ctx, convID))) || !activeWorkerSession(ls, canonTask, normMem, convID, snapGen) {
					return 0, false, waitErr
				}
			}
			var contPrompt, resumePrompt string
			if isMidTask {
				resumePrompt = fmt.Sprintf("Continue executing your leased task %q (gen %d) from the exact step where you left off without redoing finished work or re-reading unchanged files.\nSubmit your completed deliverable via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\", park=true)`.", canonTask, snapGen, swarmID, canonTask)
				contPrompt = fmt.Sprintf("[Context Compaction #%d]\n%s", seq, resumePrompt)
			}
			if !c.compactionModelsEligible(ls, normMem, canonTask, curEnum, curLabel, ckptModel) {
				return 0, false, nil
			}
			sCtx, sCancel := context.WithTimeout(ctx, c.actionRPCTime)
			sendErr := c.mgr.ls.SendUserCascadeMessage(sCtx, lsclient.SendMessageParams{CascadeID: convID, Prompt: contPrompt, PlanModel: curEnum, CheckpointModel: ckptModel, Compact: true, ClientMessageID: msgID})
			sCancel()
			if sendErr != nil {
				if isMidTask && ctx.Err() == nil && c.safeIdle(ctx, convID) && activeWorkerSession(ls, canonTask, normMem, convID, snapGen) &&
					c.compactionModelsEligible(ls, normMem, canonTask, curEnum, curLabel, "") {
					fCtx, cancel := context.WithTimeout(ctx, c.actionRPCTime)
					_ = c.mgr.ls.SendUserCascadeMessage(fCtx, lsclient.SendMessageParams{CascadeID: convID, Prompt: resumePrompt, PlanModel: curEnum, ClientMessageID: msgID + "-fallback"})
					cancel()
				}
				return 0, false, sendErr
			}
			return time.Since(start).Milliseconds(), true, nil
		})
}

func (c *contextCompactController) applyLocalCompaction(
	ctx context.Context, ls *liveSwarm, swarmID, convID, normMem, canonTask string, snapGen uint64,
	curEnum, metering string, rank int, triggerPoint string, seq int, ctxBefore int64, conf float64, decisionID string, pol ContextCompactPolicy,
) (int64, bool) {
	return c.applyCompaction(ctx, ls, false, swarmID, convID, "", normMem, canonTask, snapGen, curEnum, "", metering, rank, triggerPoint, seq, ctxBefore, conf, decisionID, pol)
}

func (c *contextCompactController) applyRemoteCompaction(
	ctx context.Context, ls *liveSwarm, swarmID, convID, comlinkPeer, normMem, canonTask string, snapGen uint64,
	curEnum, curLabel, metering string, rank int, triggerPoint string, seq int, ctxBefore int64, conf float64, decisionID string, pol ContextCompactPolicy,
) (int64, bool) {
	return c.applyCompaction(ctx, ls, true, swarmID, convID, comlinkPeer, normMem, canonTask, snapGen, curEnum, curLabel, metering, rank, triggerPoint, seq, ctxBefore, conf, decisionID, pol)
}
