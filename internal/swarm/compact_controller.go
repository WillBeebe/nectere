package swarm

import (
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
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	defaultCompactWaitIdleTimeout  = 4 * time.Second
	defaultCompactActionRPCTimeout = 5 * time.Second
)

type compactTrialState struct {
	SwarmID        string
	TaskName       string
	MemberName     string
	Role           string
	ConvID         string
	ExperimentID   string
	MeteringClass  string
	Arm            string
	Mode           string
	ModelID        string
	ModelEnum      string
	ModelLabel     string
	ModelRequested string
	Events         []decisions.CompactEvalEvent
	StartedAt      time.Time
	LastEvalAt     time.Time
	LastCompactAt  time.Time

	BaselineUsage    lsclient.TokenUsage
	LatestUsage      lsclient.TokenUsage
	Generation       uint64
	ModelRank        int
	TaskTier         int
	ReadOnly         bool
	Claimed          bool
	Reported         bool
	PeakCtxTokens    int64
	ReadSteps        int
	ErrorSteps       int
	CheckpointCount  int
	DissentCount     int
	ReworkCount      int
	CompactionsInGen int
	OverheadMs       int64
	Finalized        bool
	IsRemote         bool
}

type contextCompactController struct {
	mgr             *Manager
	policyPtr       atomic.Pointer[ContextCompactPolicy]
	nowFn           func() time.Time
	actionRPCTime   time.Duration
	waitIdleTimeout time.Duration
	safeStepGrace   time.Duration
	safeStepPoll    time.Duration
	closed          atomic.Bool
	wg              sync.WaitGroup
	elastic         atomic.Pointer[swarmContextElastic]
	policySeq       atomic.Uint64

	mu              sync.Mutex
	history         compactHistory
	trials          map[taperTaskKey]*compactTrialState
	evalInFlight    map[string]struct{}
	compactInFlight map[string]time.Time
	lastEvalStep    map[string]uint32
	lastObservedAt  map[string]time.Time
}

func newContextCompactController(mgr *Manager) *contextCompactController {
	c := &contextCompactController{
		mgr:             mgr,
		actionRPCTime:   defaultCompactActionRPCTimeout,
		waitIdleTimeout: defaultCompactWaitIdleTimeout,
		safeStepGrace:   defaultSafeStepGraceTimeout,
		safeStepPoll:    defaultSafeStepPollInterval,
		trials:          make(map[taperTaskKey]*compactTrialState),
		evalInFlight:    make(map[string]struct{}),
		compactInFlight: make(map[string]time.Time),
		lastEvalStep:    make(map[string]uint32),
		lastObservedAt:  make(map[string]time.Time),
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

func (c *contextCompactController) isCompactInFlight(swarmID, taskName string, gen uint64, assignee string) bool {
	if c == nil || swarmID == "" || taskName == "" || assignee == "" {
		return false
	}
	key := activeTaskKey(swarmID, taskName, gen, assignee)
	c.mu.Lock()
	_, ok := c.compactInFlight[key]
	c.mu.Unlock()
	return ok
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
	norm := NormalizeContextCompactPolicy(pol)
	c := m.contextCompact
	c.mu.Lock()
	if !norm.Adaptive || norm.Mode == TaperModeOff || c.history.experiment != norm.ExperimentID {
		c.history = compactHistory{}
	}
	c.policyPtr.Store(&norm)
	c.mu.Unlock()

	elasticMode := EffectiveContextElasticMode(norm)
	if elasticMode != contextelastic.ModeOff || c.elastic.Load() != nil {
		el := m.ContextElastic()
		if el != nil && el.gate != nil {
			seq := c.policySeq.Add(1)
			toggles := contextelastic.FeatureToggles{}
			if elasticMode.CanMutate() {
				arm := EffectiveContextElasticArm(norm, "default", "policy")
				if mask, err := contextelastic.ArmMaskFor(arm); err == nil {
					toggles = contextelastic.FeatureToggles{
						Admission:         mask.Admission,
						Projection:        mask.ContextManage,
						NativeCompact:     mask.ContextManage || mask.ProductionRef,
						FreshAssignment:   mask.ContextManage,
						RestorationAdvice: true,
						JointDecisions:    mask.ModelTaper && mask.ContextManage,
						Affinity:          true,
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
	if m == nil {
		return decisions.CompactExperimentReport{
			Cohorts:          []decisions.CompactCohortReport{},
			MeteringCounts:   map[string]int{},
			GeneratedAt:      time.Now().UTC(),
			MeteringIsolated: true,
		}, nil
	}
	runner := m.JevRunner()
	if runner == nil {
		return decisions.CompactExperimentReport{
			Cohorts:          []decisions.CompactCohortReport{},
			MeteringCounts:   map[string]int{},
			GeneratedAt:      time.Now().UTC(),
			MeteringIsolated: true,
		}, nil
	}
	return runner.CompactExperimentReport(ctx, filter)
}

// MaybeEvaluateContextCompact runs one compaction decision evaluation for a local member.
// In shadow mode (default), it logs the prediction and returns applied=false without interrupting.
func (m *Manager) MaybeEvaluateContextCompact(ctx context.Context, swarmID, taskName, memberName, triggerPoint string) (applied bool, action string, err error) {
	if m == nil || m.contextCompact == nil {
		return false, "", nil
	}
	return m.contextCompact.evaluateMember(ctx, swarmID, taskName, memberName, triggerPoint)
}

func classifyModelMetering(bucketID, enum, req, label string) string {
	bid := strings.TrimSpace(bucketID)
	prof := currentCompiledProfile()
	isWTU := strings.Contains(strings.ToLower(bid), "wtu")
	if !isWTU && bid != "" {
		if prof.isWTUOffloadBucket(bid) {
			isWTU = true
		} else if b, ok := prof.bucketSpecByLow[strings.ToLower(bid)]; ok && strings.EqualFold(b.Unit, "WTU") {
			isWTU = true
		}
	}
	if !isWTU {
		if entry, ok := prof.lookupAny(enum, req, label); ok && entry.bucketID != "" {
			if prof.isWTUOffloadBucket(entry.bucketID) {
				isWTU = true
			} else if b, ok2 := prof.bucketSpecByLow[strings.ToLower(entry.bucketID)]; ok2 && strings.EqualFold(b.Unit, "WTU") {
				isWTU = true
			}
		}
	}
	if isWTU {
		return decisions.MeteringClassWTU
	}
	if strings.TrimSpace(enum) != "" || strings.TrimSpace(label) != "" || strings.TrimSpace(req) != "" {
		return decisions.MeteringClassCall
	}
	return decisions.MeteringClassUnknown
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
	if u.LastCallContextTokens > 0 {
		return u.LastCallContextTokens
	}
	if sum := u.LastCallInputTokens + u.LastCallCacheReadTokens + u.LastCallCacheWriteTokens; sum > 0 {
		return sum
	}
	if u.ModelCalls > 0 {
		return (u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens) / int64(u.ModelCalls)
	}
	return u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens
}

func (c *contextCompactController) memberHighWater(swarmID string, rec *TaskRecord, mem *MemberRecord) (lsclient.TokenUsage, bool) {
	if c == nil || c.mgr == nil || mem == nil {
		return lsclient.TokenUsage{}, false
	}
	if isComlinkMember(mem) {
		if c.mgr.dynamicModel != nil {
			var taskName string
			var gen uint64
			if rec != nil {
				taskName, gen = rec.Name, rec.Generation
			}
			return c.mgr.dynamicModel.latestRemoteUsage(swarmID, mem.Name, mem.ConversationID, taskName, gen)
		}
		return lsclient.TokenUsage{}, false
	}
	if c.mgr.usageTracker != nil && mem.ConversationID != "" {
		return c.mgr.usageTracker.HighWater(mem.ConversationID), true
	}
	return lsclient.TokenUsage{}, false
}

func (c *contextCompactController) onTaskClaimedLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil || mem == nil {
		return
	}
	pol := c.policy()
	elasticMode := EffectiveContextElasticMode(pol)
	if elasticMode == contextelastic.ModeOff && (c.mgr.JevRunner() == nil || !isTaperEnabledMode(pol.Mode)) {
		return
	}
	if activeconv.IsExecConvID(mem.ConversationID) {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	if el := c.mgr.ContextElastic(); el != nil && el.gate != nil {
		el.gate.ObserveGeneration(swarmID, rec.Name, mem.Name, rec.Generation)
	}
	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}
	now := c.nowUTC()
	isRemote := isComlinkMember(mem)
	hw, _ := c.memberHighWater(swarmID, rec, mem)
	arm, _ := AssignExperimentArmForExperiment(pol.ExperimentID, swarmID+":"+rec.Name, pol.TreatmentPct)
	rank := InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
	if rank <= 0 {
		rank = 2
	}
	c.mu.Lock()
	existing := c.trials[key]
	if existing == nil || existing.Finalized {
		c.trials[key] = &compactTrialState{
			SwarmID:        swarmID,
			TaskName:       rec.Name,
			MemberName:     mem.Name,
			Role:           mem.Role,
			ConvID:         mem.ConversationID,
			ExperimentID:   pol.ExperimentID,
			MeteringClass:  classifyMemberMetering(mem),
			Arm:            arm,
			Mode:           pol.Mode,
			ModelID:        nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel)),
			ModelEnum:      mem.ModelEnum,
			ModelLabel:     mem.ModelLabel,
			ModelRequested: mem.ModelRequested,
			StartedAt:      now,
			Claimed:        true,
			TaskTier:       CostTierRank(rec.CostTier),
			ReadOnly:       rec.ReadOnly,
			BaselineUsage:  hw,
			LatestUsage:    hw,
			Generation:     rec.Generation,
			ModelRank:      rank,
			PeakCtxTokens:  hw.LastCallContextTokens,
			IsRemote:       isRemote,
		}
	} else {
		if rec.Generation > existing.Generation {
			existing.Generation = rec.Generation
			existing.CompactionsInGen = 0
		}
		existing.Reported = false
		existing.MemberName = mem.Name
		existing.ConvID = mem.ConversationID
		existing.ModelID = nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
		existing.ModelEnum = mem.ModelEnum
		existing.ModelLabel = mem.ModelLabel
		existing.ModelRequested = mem.ModelRequested
		existing.ModelRank = rank
		existing.MeteringClass = classifyMemberMetering(mem)
		if isRemote {
			existing.IsRemote = true
		}
	}
	if mem.ConversationID != "" {
		c.lastObservedAt[mem.ConversationID] = now
	}
	c.mu.Unlock()
}

func (c *contextCompactController) onTaskReportedLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, _ nex.WorkOutcome) {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil || mem == nil {
		return
	}
	if activeconv.IsExecConvID(mem.ConversationID) {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}
	hw, _ := c.memberHighWater(swarmID, rec, mem)
	c.mu.Lock()
	if st := c.trials[key]; st != nil && !st.Finalized {
		st.Reported = true
		st.LatestUsage = clampMonotonicTokenUsage(hw, st.LatestUsage)
		if st.LatestUsage.LastCallContextTokens > st.PeakCtxTokens {
			st.PeakCtxTokens = st.LatestUsage.LastCallContextTokens
		}
	}
	c.mu.Unlock()

	// Fire a non-blocking task_boundary shadow check when context is already notable.
	pol := c.policy()
	elasticActive := EffectiveContextElasticMode(pol) != contextelastic.ModeOff
	if (elasticActive || c.mgr.JevRunner() != nil) && (isTaperEnabledMode(pol.Mode) || elasticActive) && sessionContextTokens(&hw) >= pol.RotateBoundaryCtxTokens {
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

	// A worker can claim another task while its previous report is still
	// under review. Freeze usage at report instead of billing the next lease.
	if !cp.Reported {
		if cp.IsRemote || isComlinkConvID(convID) {
			if c.mgr.dynamicModel != nil {
				if ru, ok := c.mgr.dynamicModel.latestRemoteUsage(swarmID, cp.MemberName, convID, rec.Name, cp.Generation); ok {
					cp.LatestUsage = clampMonotonicTokenUsage(ru, cp.LatestUsage)
				}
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
	gen1Accepted := accepted && cp.Generation == 1 && cp.ReworkCount == 0 &&
		!slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })
	c.learnCompactLength(&cp, trafficSrc, gen1Accepted)
	// Only persist trials that had at least one evaluation or notable peak context.
	if len(cp.Events) == 0 && cp.PeakCtxTokens < c.policy().minCtxForMetering(cp.MeteringClass) {
		return
	}
	now := c.nowUTC()
	usage := routing.ComputeUsageDelta(toRoutingTokenUsage(cp.BaselineUsage), toRoutingTokenUsage(cp.LatestUsage), cp.ModelRank, cp.IsRemote)
	d := usage.Delta
	dIn, dCache, dCacheW := d.InputTokens, d.CacheReadTokens, d.CacheWriteTokens
	dOut, dThink, dCalls := d.OutputTokens, d.ThinkingTokens, d.ModelCalls
	costUSD := usage.CostUSD

	var (
		shadowCompacts, shadowRotates, appliedCompacts, baselineCompacts int
		cfSavedUSD                                                       float64
		cfSavedTok                                                       int64
		countedShadowGen                                                 bool
		outcomes                                                         []decisions.Outcome
	)
	pol := c.policy()
	// Cumulative call counts are comparable only within one uninterrupted
	// generation. Rework can move the task to a different conversation.
	comparable := cp.Generation == 1 && cp.ReworkCount == 0 && cp.CompactionsInGen == 0
	for _, ev := range cp.Events {
		if ev.BaselineAction == decisions.CompactActionCompactNow || ev.BaselineAction == decisions.CompactActionRotateSession {
			baselineCompacts++
		}
		if ev.Applied {
			appliedCompacts++
			continue
		}
		switch ev.Action {
		case decisions.CompactActionCompactNow:
			shadowCompacts++
		case decisions.CompactActionRotateSession:
			shadowRotates++
		}
		if !comparable {
			continue
		}
		remCalls := max(0, cp.LatestUsage.ModelCalls-ev.CallsAtEval)
		sTok, sUSD := EstimateCompactionCounterfactual(ev.CtxBeforeTokens, remCalls, cp.ModelRank, ev.CacheCold, cp.MeteringClass)
		if ev.Action == decisions.CompactActionCompactNow && !countedShadowGen {
			cfSavedTok += sTok
			cfSavedUSD += sUSD
			countedShadowGen = true
		}
		if ev.DecisionID != "" && (remCalls > 0 || ev.TriggerPoint == "task_boundary") {
			actual := decisions.CompactActionKeep
			if ev.TriggerPoint == "task_boundary" && ev.CtxBeforeTokens >= pol.RotateBoundaryCtxTokens {
				actual = decisions.CompactActionRotateSession
			} else if sUSD > 0 {
				actual = decisions.CompactActionCompactNow
			}
			beneficial := sUSD > 0
			okCopy := accepted
			outcomes = append(outcomes, decisions.Outcome{
				DecisionID:     ev.DecisionID,
				Hook:           decisions.HookContextCompact,
				BaselineLabel:  ev.BaselineAction,
				ActualLabel:    actual,
				ActualBool:     &beneficial,
				OutcomeSuccess: &okCopy,
				Notes:          fmt.Sprintf("rem_calls=%d ctx=%d cf_usd=%.4f cf_tok=%d", remCalls, ev.CtxBeforeTokens, sUSD, sTok),
			})
		}
	}

	trial := decisions.CompactTrial{
		TrialID:                   fmt.Sprintf("cmp:%s:%s:g%d:%d", swarmID, rec.Name, cp.Generation, now.UnixNano()),
		ExperimentID:              cp.ExperimentID,
		MeteringClass:             cp.MeteringClass,
		Role:                      cp.Role,
		Arm:                       cp.Arm,
		Mode:                      cp.Mode,
		SwarmID:                   swarmID,
		TaskName:                  rec.Name,
		MemberName:                cp.MemberName,
		ConvID:                    convID,
		ModelID:                   cp.ModelID,
		OutcomeStatus:             strings.TrimSpace(outcome),
		Events:                    cp.Events,
		ModelRank:                 cp.ModelRank,
		Generation:                int(cp.Generation),
		EvalCount:                 len(cp.Events),
		ShadowCompactCount:        shadowCompacts,
		ShadowRotateCount:         shadowRotates,
		AppliedCompactCount:       appliedCompacts,
		BaselineCompactCount:      baselineCompacts,
		PeakCtxTokens:             cp.PeakCtxTokens,
		TotalTokens:               dIn + dCache + dCacheW + dOut + dThink,
		InputTokens:               dIn,
		CacheReadTokens:           dCache,
		CacheWriteTokens:          dCacheW,
		OutputTokens:              dOut,
		ThinkingTokens:            dThink,
		TotalModelCalls:           dCalls,
		ReadSteps:                 cp.ReadSteps,
		ErrorSteps:                cp.ErrorSteps,
		CheckpointCount:           cp.CheckpointCount,
		DissentCount:              cp.DissentCount,
		ReworkCount:               cp.ReworkCount,
		CostEstimateUSD:           costUSD,
		CounterfactualSavedUSD:    cfSavedUSD,
		CounterfactualSavedTokens: cfSavedTok,
		InterruptOverheadMs:       cp.OverheadMs,
		Accepted:                  accepted,
		Gen1Accepted:              gen1Accepted,
		StartedAt:                 cp.StartedAt,
		CompletedAt:               now,
		CreatedAt:                 now,
	}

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
	if c == nil || c.mgr == nil || c.closed.Load() || target.activeTaskName == "" {
		return
	}
	if c.mgr.JevRunner() == nil || activeconv.IsExecConvID(target.convID) {
		return
	}
	pol := c.policy()
	if !isTaperEnabledMode(pol.Mode) && EffectiveContextElasticMode(pol) == contextelastic.ModeOff {
		return
	}
	var stepCount uint32
	if isComlinkConvID(target.convID) {
		if c.mgr.dynamicModel == nil || !c.mgr.dynamicModel.isParentMidTaskComlinkEnabled(target.swarmID) {
			return
		}
		rSnap, ok := c.mgr.dynamicModel.latestFreshRemoteProgressForTask(target.swarmID, target.memberName, target.activeTaskName, 0)
		if !ok || !remoteProgressRunnableForTaper(rSnap) {
			return
		}
		stepCount = uint32(max(0, rSnap.StepCount))
		if rSnap.CheckpointCount > 0 && rSnap.StepsSinceCheckpoint < pol.MinStepsSinceCheckpoint {
			return
		}
	} else {
		if sum.Killed || len(sum.WaitingSteps) > 0 || !strings.Contains(strings.ToUpper(sum.Status), "RUNNING") {
			return
		}
		stepCount = sum.StepCount
	}
	if int(stepCount) < pol.MinStepsSinceCheckpoint {
		return
	}
	c.spawnEval(w, target.swarmID, target.activeTaskName, target.memberName, "mid_task", stepCount)
}

func (c *contextCompactController) spawnEval(w *swarmPromptSupervisor, swarmID, taskName, memberName, trigger string, stepCount uint32) {
	if c == nil || c.closed.Load() {
		return
	}
	pol := c.policy()
	scKey := swarmID + ":" + normalizeMemberName(memberName)
	c.mu.Lock()
	if _, busy := c.evalInFlight[scKey]; busy {
		c.mu.Unlock()
		return
	}
	if trigger == "mid_task" && stepCount > 0 {
		prev := c.lastEvalStep[scKey]
		if prev > 0 && stepCount >= prev && stepCount < prev+uint32(max(1, pol.CheckIntervalSteps)) {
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
		_, _, _ = c.evaluateMember(evalCtx, swarmID, taskName, memberName, trigger)
	}
	if w != nil && w.HostPromptSupervisor != nil {
		w.Go(run)
	} else {
		go run(context.Background())
	}
}

func (c *contextCompactController) fetchSessionState(ctx context.Context, convID string) (*lsclient.SessionState, error) {
	if c == nil || c.mgr == nil || c.mgr.ls == nil || convID == "" {
		return nil, nil
	}
	if c.mgr.dynamicModel != nil {
		return c.mgr.dynamicModel.fetchSessionState(ctx, convID)
	}
	sCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if ssp, ok := c.mgr.ls.(lsclient.SessionStateProvider); ok {
		return ssp.GetCascadeSessionState(sCtx, convID)
	}
	return nil, nil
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
		runner              *decisions.ShadowRunner
		trafficSrc          string
		convID              string
		role                string
		metering            string
		curEnum             string
		curLabel            string
		curReq              string
		comlinkPeer         string
		lastSwitchAt        time.Time
		canonTask           string
		purpose             string
		criteria            string
		ownedPaths          []string
		readOnly            bool
		isRemote            bool
		pendingReviewOrVote bool
		snapGen             uint64
		budgetRemPct        float64
		rank                int
	)
	ls.mu.RLock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.RUnlock()
		return false, "", nil
	}
	runner, trafficSrc = c.mgr.taperRunnerLocked(ls)
	if runner == nil && elasticMode == contextelastic.ModeOff {
		ls.mu.RUnlock()
		return false, "", nil
	}
	mem := ls.aggregate.Member(normMem)
	if mem == nil || mem.State == MemberStateKilled || activeconv.IsExecConvID(mem.ConversationID) {
		ls.mu.RUnlock()
		return false, "", nil
	}
	if mem.Role == RoleCoordinator && !pol.AllowCoordinatorShadow {
		ls.mu.RUnlock()
		return false, "", nil
	}
	rec := ls.aggregate.Task(sanitizeName(taskName))
	if rec == nil && strings.TrimSpace(taskName) != "" {
		rec = ls.aggregate.Task(strings.TrimSpace(taskName))
	}
	if triggerPoint == "mid_task" && (rec == nil || rec.Status != TaskStatusActive || rec.Assignee != normMem) {
		ls.mu.RUnlock()
		return false, "", nil
	}
	convID = mem.ConversationID
	role = mem.Role
	isRemote = isComlinkMember(mem)
	comlinkPeer = strings.TrimSpace(mem.ComlinkPeer)
	metering = classifyMemberMetering(mem)
	curEnum = mem.ModelEnum
	curLabel = mem.ModelLabel
	curReq = mem.ModelRequested
	lastSwitchAt = mem.LastModelSwitchAt
	rank = InferModelCostRank(curLabel, curEnum, curReq)
	if rank <= 0 {
		rank = 2
	}
	if rec != nil {
		canonTask = rec.Name
		purpose = rec.Purpose
		criteria = rec.AcceptanceCriteria
		ownedPaths = slices.Clone(rec.OwnedPaths)
		readOnly = rec.ReadOnly
		snapGen = rec.Generation
	}
	if bud := ls.aggregate.Budget(); bud != nil && bud.MaxTokens > 0 && bud.UsedTokens < bud.MaxTokens {
		budgetRemPct = 100.0 * float64(bud.MaxTokens-bud.UsedTokens) / float64(bud.MaxTokens)
	}
	pendingReviewOrVote = memberHasPendingReviewOrBallotLocked(ls, normMem)
	ls.mu.RUnlock()

	// No native checkpoint capability means the recommendation could never
	// be applied. Remote hosts check their own delivery path before acting.
	if convID == "" || (!isRemote && !lsclient.SupportsContextCompact(c.mgr.ls, convID)) {
		return false, "", nil
	}
	if _, busy := c.mgr.sessionEvaluations.LoadOrStore(convID, struct{}{}); busy {
		return false, "", nil
	}
	defer c.mgr.sessionEvaluations.Delete(convID)
	if isRemote && triggerPoint == "mid_task" && (c.mgr.dynamicModel == nil || !c.mgr.dynamicModel.isParentMidTaskComlinkEnabled(swarmID)) {
		return false, "", nil
	}
	if c.mgr.dynamicModel != nil && c.mgr.dynamicModel.isTaperInFlight(swarmID, canonTask, snapGen, normMem) {
		return false, "", nil
	}
	now := c.nowUTC()
	key := taperTaskKey{swarmID: swarmID, taskName: nonEmpty(canonTask, normMem)}
	arm, _ := AssignExperimentArmForExperiment(pol.ExperimentID, swarmID+":"+key.taskName, pol.TreatmentPct)

	c.mu.Lock()
	st := c.trials[key]
	if st == nil {
		if triggerPoint == "task_boundary" && canonTask != "" {
			// An async boundary probe can outlive finalization. Do not
			// recreate the deleted trial or interrupt the next task.
			c.mu.Unlock()
			return false, "", nil
		}
		st = &compactTrialState{
			SwarmID:        swarmID,
			TaskName:       key.taskName,
			MemberName:     normMem,
			Role:           role,
			ConvID:         convID,
			ExperimentID:   pol.ExperimentID,
			MeteringClass:  metering,
			Arm:            arm,
			Mode:           pol.Mode,
			ModelID:        nonEmpty(curEnum, nonEmpty(curReq, curLabel)),
			ModelEnum:      curEnum,
			ModelLabel:     curLabel,
			ModelRequested: curReq,
			StartedAt:      now,
			Generation:     snapGen,
			ModelRank:      rank,
			IsRemote:       isRemote,
		}
		c.trials[key] = st
	} else {
		if snapGen > st.Generation {
			st.Generation = snapGen
			st.CompactionsInGen = 0
		}
		if isRemote {
			st.IsRemote = true
		}
	}
	if (st.Reported && triggerPoint == "mid_task") ||
		(triggerPoint == "task_boundary" && canonTask != "" &&
			(!st.Reported || st.ConvID != convID || st.MemberName != normMem || st.Generation != snapGen)) {
		c.mu.Unlock()
		return false, "", nil
	}
	if !st.LastCompactAt.IsZero() && now.Sub(st.LastCompactAt) < time.Duration(pol.CooldownSec)*time.Second {
		c.mu.Unlock()
		return false, "", nil
	}
	if triggerPoint == "mid_task" && st.CompactionsInGen >= pol.MaxCompactionsPerGen {
		c.mu.Unlock()
		return false, "", nil
	}
	prevObs := c.lastObservedAt[convID]
	c.lastObservedAt[convID] = now
	priorCompactions := st.CompactionsInGen
	startedAt := st.StartedAt
	c.mu.Unlock()

	var (
		ss         *lsclient.SessionState
		rSnapModel string
	)
	if isRemote {
		if c.mgr.dynamicModel == nil {
			return false, "", nil
		}
		rSnap, hasRemote := c.mgr.dynamicModel.latestFreshRemoteProgressForTask(swarmID, normMem, canonTask, snapGen)
		if !hasRemote || rSnap.Killed {
			return false, "", nil
		}
		if rSnap.Peer != "" && (comlinkPeer == "" || strings.EqualFold(comlinkPeer, "auto")) {
			comlinkPeer = rSnap.Peer
		}
		rSnapModel = strings.TrimSpace(rSnap.CurrentModelEnum)
		ss = remoteProgressToSessionState(rSnap, convID)
		if ss.Usage == nil {
			if ru, ok := c.mgr.dynamicModel.latestRemoteUsage(swarmID, normMem, convID, canonTask, snapGen); ok {
				uCopy := ru
				ss.Usage = &uCopy
			}
		}
	} else {
		var ssErr error
		ss, ssErr = c.fetchSessionState(ctx, convID)
		if ssErr != nil {
			return false, "", ssErr
		}
	}
	if ss == nil || ss.Usage == nil {
		return false, "", nil
	}
	if triggerPoint == "mid_task" && ss.ReportingWork {
		return false, "", nil
	}
	usage := *ss.Usage
	if !isRemote && c.mgr.usageTracker != nil {
		usage = c.mgr.usageTracker.ApplyMonotonicUsage(convID, usage)
	}
	lastCtx := sessionContextTokens(&usage)
	stepsSinceCkpt := ss.StepsSinceCheckpoint
	if stepsSinceCkpt <= 0 && ss.CheckpointCount == 0 {
		stepsSinceCkpt = ss.StepCount
	}
	minCtx := pol.minCtxForMetering(metering)
	if triggerPoint == "task_boundary" && pol.RotateBoundaryCtxTokens < minCtx {
		minCtx = pol.RotateBoundaryCtxTokens
	}
	if lastCtx < minCtx || (triggerPoint == "mid_task" && stepsSinceCkpt < pol.MinStepsSinceCheckpoint) {
		return false, "", nil
	}

	var idleSec int64
	if !prevObs.IsZero() && now.After(prevObs) {
		idleSec = int64(now.Sub(prevObs).Seconds())
	}
	recentlySwitched := isRecentlySwitched(lastSwitchAt, now, pol.CacheColdIdleSec)
	cacheCold := idleSec >= pol.CacheColdIdleSec || recentlySwitched
	var cacheHitPct float64
	if denom := usage.LastCallInputTokens + usage.LastCallCacheReadTokens + usage.LastCallCacheWriteTokens; denom > 0 {
		cacheHitPct = 100.0 * float64(usage.LastCallCacheReadTokens) / float64(denom)
	}
	recentTools := make([]string, 0, len(ss.RecentSteps))
	for _, rs := range ss.RecentSteps {
		if rs.ToolName != "" {
			recentTools = append(recentTools, rs.ToolName)
		} else if rs.Type != "" {
			recentTools = append(recentTools, rs.Type)
		}
	}
	phaseSummary := fmt.Sprintf("reads=%d edits=%d cmds=%d mcp=%d ckpts=%d; %s",
		ss.ReadSteps, ss.EditSteps, ss.CommandSteps, ss.MCPSteps, ss.CheckpointCount, ss.LastReplyExcerpt)
	var elapsedSec int64
	if !startedAt.IsZero() && now.After(startedAt) {
		elapsedSec = int64(now.Sub(startedAt).Seconds())
	}

	in := decisions.ContextCompactInput{
		SwarmID:             swarmID,
		TaskName:            canonTask,
		MemberName:          normMem,
		Role:                role,
		CurrentModel:        nonEmpty(curEnum, curReq),
		CurrentModelLabel:   curLabel,
		MeteringClass:       metering,
		TriggerPoint:        triggerPoint,
		PhaseSummary:        phaseSummary,
		RecentErrors:        ss.LastError,
		Purpose:             purpose,
		AcceptanceCriteria:  criteria,
		OwnedPaths:          ownedPaths,
		RecentTools:         recentTools,
		BudgetRemainingPct:  budgetRemPct,
		CacheHitRatioPct:    cacheHitPct,
		Generation:          snapGen,
		LastCallCtxTokens:   lastCtx,
		CumulativeInTokens:  usage.InputTokens,
		CumulativeCacheRead: usage.CacheReadTokens,
		CumulativeOutTokens: usage.OutputTokens,
		IdleSeconds:         idleSec,
		ElapsedSeconds:      elapsedSec,
		ModelRank:           rank,
		ModelCalls:          usage.ModelCalls,
		StepCount:           ss.StepCount,
		CheckpointCount:     ss.CheckpointCount,
		StepsSinceCheckpt:   stepsSinceCkpt,
		ReadSteps:           ss.ReadSteps,
		EditSteps:           ss.EditSteps,
		CommandSteps:        ss.CommandSteps,
		ErrorSteps:          ss.ErrorSteps,
		RecentErrorsCount:   ss.RecentErrors,
		PriorCompactions:    priorCompactions,
		CacheCold:           cacheCold,
		RecentlySwitched:    recentlySwitched,
		ReadOnly:            readOnly,
	}
	baseline := ComputeBaselineCompactAction(in, pol)
	ev := decisions.CompactEvalEvent{
		At:              now,
		TriggerPoint:    triggerPoint,
		Action:          decisions.CompactActionKeep,
		BaselineAction:  baseline,
		CtxBeforeTokens: lastCtx,
		CallsAtEval:     usage.ModelCalls,
		StepCount:       ss.StepCount,
		IdleSeconds:     idleSec,
		CacheCold:       cacheCold,
	}
	el := c.mgr.ContextElastic()
	effArm := EffectiveContextElasticArm(pol, swarmID, key.taskName)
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
			ev.LocalKeep = true
			ev.Reason = "short_warm_tail"
		} else {
			spec := decisions.BuildContextCompactPrompt(in)
			c.mgr.recordTaperEvaluation(trafficSrc, spec.Hook)
			el.recordLegacyEvaluateSync()
			evalCtx, cancel := context.WithTimeout(ctx, time.Duration(pol.SyncTimeoutMs)*time.Millisecond)
			res, evalErr := runner.EvaluateSync(evalCtx, spec, decisions.ShadowMeta{
				SwarmID:       swarmID,
				TaskName:      canonTask,
				RunID:         convID,
				NodeID:        normMem,
				BaselineLabel: baseline,
			})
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

	action, conf := ev.Action, ev.Confidence
	applied := false
	// A hot-reloaded policy or a report can invalidate an in-flight decision.
	c.mu.Lock()
	current := c.trials[key] == st && !st.Finalized && st.Generation == snapGen &&
		(triggerPoint != "mid_task" || !st.Reported)
	c.mu.Unlock()
	if current && pol == c.policy() && shouldActuateElasticStandaloneForMetering(pol, elasticMode, effArm, metering, role, arm, action, conf, pendingReviewOrVote) && (isRemote || c.mgr.ls != nil) {
		var (
			overheadMs int64
			ok         bool
		)
		if isRemote {
			effectiveEnum := nonEmpty(curEnum, nonEmpty(rSnapModel, curReq))
			overheadMs, ok = c.applyRemoteCompaction(ctx, ls, swarmID, convID, comlinkPeer, normMem, canonTask, snapGen, effectiveEnum, curLabel, metering, rank, triggerPoint, priorCompactions+1, lastCtx, conf, ev.DecisionID, pol)
		} else {
			overheadMs, ok = c.applyLocalCompaction(ctx, ls, swarmID, convID, normMem, canonTask, snapGen, curEnum, metering, rank, triggerPoint, priorCompactions+1, lastCtx, conf, ev.DecisionID, pol)
		}
		if ok {
			applied = true
			ev.Applied = true
			ev.OverheadMs = overheadMs
		}
	}

	c.mu.Lock()
	if cur := c.trials[key]; cur == st && !cur.Finalized && cur.Generation == snapGen {
		if !cur.Reported {
			cur.LatestUsage = clampMonotonicTokenUsage(usage, cur.LatestUsage)
		}
		if lastCtx > cur.PeakCtxTokens {
			cur.PeakCtxTokens = lastCtx
		}
		cur.ReadSteps = max(cur.ReadSteps, ss.ReadSteps)
		cur.ErrorSteps = max(cur.ErrorSteps, ss.ErrorSteps)
		cur.CheckpointCount = max(cur.CheckpointCount, ss.CheckpointCount)
		cur.LastEvalAt = now
		if applied {
			cur.LastCompactAt = now
			cur.CompactionsInGen++
			cur.OverheadMs += ev.OverheadMs
		}
		cur.Events = append(cur.Events, ev)
	}
	c.mu.Unlock()
	return applied, action, nil
}

// Model switches have their own opt-in, but share the worker's ordinary
// cooldown and per-generation cap with standalone checkpoints.
func (c *contextCompactController) canCompactOnSwitch(key taperTaskKey, gen uint64, pol ContextCompactPolicy) bool {
	if c == nil || !pol.CompactOnModelSwitch {
		return false
	}
	elasticMode := EffectiveContextElasticMode(pol)
	if pol.Mode == TaperModeOff && !elasticMode.CanMutate() {
		return false
	}
	if elasticMode != contextelastic.ModeOff || pol.ElasticArm != "" {
		effArm := EffectiveContextElasticArm(pol, key.swarmID, key.taskName)
		if ok, _ := CheckArmAllows(effArm, contextelastic.ActionCompact, true); !ok {
			return false
		}
	}
	var el *swarmContextElastic
	if c.mgr != nil {
		el = c.mgr.ContextElastic()
	} else {
		el = c.elastic.Load()
	}
	if el != nil && el.gate != nil {
		effArm := EffectiveContextElasticArm(pol, key.swarmID, key.taskName)
		if ok, _ := el.gate.CanPiggybackCompact(ContextActionPreconditions{
			SwarmID:     key.swarmID,
			TaskName:    key.taskName,
			Arm:         effArm,
			Generation:  gen,
			IsPiggyback: true,
		}); !ok {
			return false
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.trials[key]
	if st == nil {
		return true
	}
	return !st.Finalized && !st.Reported && st.Generation == gen &&
		st.CompactionsInGen < pol.MaxCompactionsPerGen &&
		(st.LastCompactAt.IsZero() || c.nowUTC().Sub(st.LastCompactAt) >= time.Duration(pol.CooldownSec)*time.Second)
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

func (c *contextCompactController) resolveCheckpointModel(
	ctx context.Context,
	pol ContextCompactPolicy,
	metering string,
	rank int,
	curEnum string,
	models []lsclient.ModelInfo,
	forceIfOffload bool,
) string {
	if !pol.OffloadCheckpointModel || rank == 1 {
		return ""
	}
	if !forceIfOffload && decisions.NormalizeMeteringClass(metering) != decisions.MeteringClassWTU && rank < 3 {
		return ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if explicit := strings.TrimSpace(pol.CheckpointModel); explicit != "" {
		resolved := c.resolveExplicitCheckpointModel(ctx, explicit, models)
		if resolved != "" && !strings.EqualFold(resolved, curEnum) {
			return resolved
		}
		return ""
	}
	if len(models) == 0 && c != nil && c.mgr != nil {
		if c.mgr.bucketCtrl != nil {
			models = c.mgr.bucketCtrl.ModelsSnapshot()
		}
		if len(models) == 0 && c.mgr.ls != nil {
			mCtx, mCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			models, _ = fetchBucketCatalog(mCtx, c.mgr.ls, c.mgr.bucketCtrl, "")
			mCancel()
		}
	}
	var profile string
	if c != nil && c.mgr != nil {
		profile = driverModelProfile(c.mgr.ls)
	}
	if len(models) > 0 && (IsClaudeModelCatalog(models, profile) || IsOpenCodeModelCatalog(models, profile) || IsCursorModelCatalog(models, profile) || IsCodexModelCatalog(models)) {
		return ""
	}
	floorPct := LiteQuotaFloorPct()
	if best, ok := SelectHighestLiteModel(models, floorPct); ok && strings.TrimSpace(best.ModelEnum) != "" {
		if strings.EqualFold(best.ModelEnum, curEnum) {
			return ""
		}
		return best.ModelEnum
	}
	fb := c.resolveFlashNextFallback(ctx, models, floorPct)
	if fb != "" && !strings.EqualFold(fb, curEnum) {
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
	prof := currentCompiledProfile()
	var flashEnum string
	if e, ok := prof.lookup("flash-next"); ok {
		flashEnum = strings.TrimSpace(e.enum)
	}
	for _, m := range models {
		if m.Disabled || (m.QuotaKnown && m.QuotaPct <= floorPct) {
			continue
		}
		if (flashEnum != "" && strings.EqualFold(strings.TrimSpace(m.ModelEnum), flashEnum)) ||
			strings.Contains(strings.ToLower(m.Label), "flash next") ||
			slices.ContainsFunc(m.AliasHints, func(a string) bool { return strings.EqualFold(strings.TrimSpace(a), "flash-next") }) {
			return m.ModelEnum
		}
	}
	isBlockedInModels := func(enum string) bool {
		if enum == "" {
			return false
		}
		for _, m := range models {
			if strings.EqualFold(strings.TrimSpace(m.ModelEnum), enum) {
				return m.Disabled || (m.QuotaKnown && m.QuotaPct <= floorPct)
			}
		}
		return false
	}
	if c != nil && c.mgr != nil && c.mgr.ls != nil {
		rCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		res, err := c.mgr.ls.ResolveModel(rCtx, "flash-next")
		cancel()
		if err == nil && strings.TrimSpace(res.Enum) != "" && !isBlockedInModels(res.Enum) {
			return res.Enum
		}
	}
	if flashEnum != "" && !isBlockedInModels(flashEnum) {
		return flashEnum
	}
	return ""
}

func (c *contextCompactController) waitForSafeStep(
	ctx context.Context,
	swarmID, convID, normMem, canonTask string,
	snapGen uint64,
	pol ContextCompactPolicy,
	isRemote bool,
) bool {
	fetch := func() (*lsclient.SessionState, bool) {
		if isRemote {
			if c.mgr.dynamicModel == nil {
				return nil, false
			}
			rSnap, ok := c.mgr.dynamicModel.latestFreshRemoteProgressForTask(swarmID, normMem, canonTask, snapGen)
			if !ok || rSnap.Killed {
				return nil, false
			}
			return remoteProgressToSessionState(rSnap, convID), true
		}
		curSS, err := c.fetchSessionState(ctx, convID)
		if err != nil || curSS == nil {
			return nil, false
		}
		return curSS, true
	}

	curSS, ok := fetch()
	if !ok {
		return false
	}
	reporting, unsafe := sessionStateUnsafeToInterrupt(curSS)
	if reporting {
		return false
	}
	if !unsafe {
		return true
	}
	if !pol.SafeStepGate {
		return false
	}
	deadline := time.Now().Add(c.safeStepGrace)
	for unsafe {
		if time.Until(deadline) <= 0 {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(min(c.safeStepPoll, time.Until(deadline))):
		}
		nextSS, okNext := fetch()
		if !okNext {
			return false
		}
		reporting, unsafe = sessionStateUnsafeToInterrupt(nextSS)
		if reporting {
			return false
		}
	}
	return true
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
	ss, err := c.fetchSessionState(ctx, convID)
	if err != nil || ss == nil || !strings.Contains(strings.ToUpper(ss.Status), "IDLE") {
		return false
	}
	reporting, unsafe := sessionStateUnsafeToInterrupt(ss)
	return !reporting && !unsafe
}

func (c *contextCompactController) recordCompactBoardEntry(
	ls *liveSwarm,
	normMem, canonTask, comlinkPeer, ckptModel, triggerPoint, decisionID string,
	snapGen uint64,
	ctxBefore int64,
	conf float64,
	isMidTask, isRemote bool,
) {
	ls.mu.Lock()
	if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
		meta := map[string]string{
			"trigger":           triggerPoint,
			"ctx_before_tokens": strconv.FormatInt(ctxBefore, 10),
			"confidence":        fmt.Sprintf("%.3f", conf),
			"decision_id":       decisionID,
			"compact_only":      strconv.FormatBool(!isMidTask),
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
			Kind:     BoardKindSystem,
			Action:   "context_compacted",
			Author:   RoleCoordinator,
			Mentions: []string{normMem},
			TaskName: canonTask,
			Channel:  "task:" + canonTask,
			Text:     fmt.Sprintf("Compacted @%s (%s, gen %d, ctx_before=%d, conf=%.2f, trigger=%s)", normMem, canonTask, snapGen, ctxBefore, conf, triggerPoint),
			Meta:     meta,
		})
		c.mgr.scheduleDirtyFlushLocked(ls)
	}
	ls.mu.Unlock()
}

func (c *contextCompactController) applyLocalCompaction(
	ctx context.Context,
	ls *liveSwarm,
	swarmID, convID, normMem, canonTask string,
	snapGen uint64,
	curEnum, metering string,
	rank int,
	triggerPoint string,
	seq int,
	ctxBefore int64,
	conf float64,
	decisionID string,
	pol ContextCompactPolicy,
) (int64, bool) {
	if !lsclient.SupportsContextCompact(c.mgr.ls, convID) {
		return 0, false
	}
	isMidTask := triggerPoint == "mid_task"
	ckptModel := c.resolveCheckpointModel(ctx, pol, metering, rank, curEnum, nil, false)
	if isMidTask {
		if !c.waitForSafeStep(ctx, swarmID, convID, normMem, canonTask, snapGen, pol, false) ||
			!activeWorkerSession(ls, canonTask, normMem, convID, snapGen) {
			return 0, false
		}
	} else if !c.safeIdle(ctx, convID) || !compactBoundaryCurrent(ls, canonTask, normMem, convID, snapGen) {
		// A queued boundary evaluation may outlive the worker's idle period.
		return 0, false
	}

	el := c.mgr.ContextElastic()
	ticket, gateOK := el.acquireCompactExecutionGate(ActionOwnerCompact, contextelastic.ActionCompact, false, isMidTask, swarmID, convID, normMem, canonTask, "", snapGen, fmt.Sprintf("c%d", seq), decisionID, pol, ls)
	if !gateOK {
		return 0, false
	}
	var (
		compactSuccess bool
		rpcErr         error
	)
	defer func() {
		el.releaseCompactExecutionGate(ticket, swarmID, decisionID, contextelastic.ActionCompact, pol, compactSuccess, rpcErr, c.nowUTC())
	}()

	flightKey := activeTaskKey(swarmID, canonTask, snapGen, normMem)
	c.setCompactInFlight(flightKey)
	defer c.clearCompactInFlight(flightKey)

	start := time.Now()
	if isMidTask {
		cCtx, cancel := context.WithTimeout(ctx, c.actionRPCTime)
		err := c.mgr.ls.CancelCascadeInvocation(cCtx, convID, false)
		cancel()
		if err != nil {
			rpcErr = err
			return 0, false
		}
		wCtx, wCancel := context.WithTimeout(ctx, c.waitIdleTimeout)
		timedOut, waitErr := c.mgr.ls.WaitForConversationFullyIdle(wCtx, convID, true)
		wCancel()
		if (waitErr != nil || timedOut) && (c.mgr.dynamicModel == nil || !c.mgr.dynamicModel.confirmConversationIdle(ctx, convID)) {
			rpcErr = waitErr
			return 0, false
		}
		// Re-check task is still active at the same generation to avoid compacting after report.
		if !activeWorkerSession(ls, canonTask, normMem, convID, snapGen) {
			return 0, false
		}
	}
	if okFence, _ := el.Gate().VerifyCommitFence(ticket, snapGen, false, false, false); !okFence {
		return 0, false
	}

	var contPrompt, resumePrompt string
	if isMidTask {
		resumePrompt = fmt.Sprintf(
			"Continue executing your leased task %q (gen %d) from the exact step where you left off without redoing finished work or re-reading unchanged files.\nSubmit your completed deliverable via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\", park=true)`.",
			canonTask, snapGen, swarmID, canonTask,
		)
		contPrompt = fmt.Sprintf("[Context Compaction #%d]\n%s", seq, resumePrompt)
	}
	msgID := fmt.Sprintf("nectere-compact-%s-%s-g%d-c%d", swarmID, sanitizeName(nonEmpty(canonTask, normMem)), snapGen, seq)
	sCtx, sCancel := context.WithTimeout(ctx, c.actionRPCTime)
	sendErr := c.mgr.ls.SendUserCascadeMessage(sCtx, lsclient.SendMessageParams{
		CascadeID:       convID,
		Prompt:          contPrompt,
		PlanModel:       curEnum,
		CheckpointModel: ckptModel,
		Compact:         true,
		ClientMessageID: msgID,
	})
	sCancel()
	if sendErr != nil {
		rpcErr = sendErr
		// The host might have accepted the turn before the error. Resume only
		// a still-idle leased worker, without the rejected slash command or
		// checkpoint override. A plain continuation never counts as a compact.
		if isMidTask && ctx.Err() == nil && c.safeIdle(ctx, convID) && activeWorkerSession(ls, canonTask, normMem, convID, snapGen) {
			fCtx, cancel := context.WithTimeout(ctx, c.actionRPCTime)
			_ = c.mgr.ls.SendUserCascadeMessage(fCtx, lsclient.SendMessageParams{
				CascadeID: convID, Prompt: resumePrompt, PlanModel: curEnum, ClientMessageID: msgID + "-fallback",
			})
			cancel()
		}
		return 0, false
	}

	compactSuccess = true
	overheadMs := time.Since(start).Milliseconds()
	c.recordCompactBoardEntry(ls, normMem, canonTask, "", ckptModel, triggerPoint, decisionID, snapGen, ctxBefore, conf, isMidTask, false)
	return overheadMs, true
}

func (c *contextCompactController) applyRemoteCompaction(
	ctx context.Context,
	ls *liveSwarm,
	swarmID, convID, comlinkPeer, normMem, canonTask string,
	snapGen uint64,
	curEnum, curLabel, metering string,
	rank int,
	triggerPoint string,
	seq int,
	ctxBefore int64,
	conf float64,
	decisionID string,
	pol ContextCompactPolicy,
) (int64, bool) {
	if triggerPoint != "mid_task" || c.mgr.dynamicModel == nil {
		return 0, false
	}
	remoteFn := c.mgr.dynamicModel.remoteMidTaskTaperFunc()
	if remoteFn == nil {
		return 0, false
	}
	if !c.waitForSafeStep(ctx, swarmID, convID, normMem, canonTask, snapGen, pol, true) {
		return 0, false
	}
	if !activeWorkerSession(ls, canonTask, normMem, convID, snapGen) {
		return 0, false
	}

	el := c.mgr.ContextElastic()
	ticket, gateOK := el.acquireCompactExecutionGate(ActionOwnerRemote, contextelastic.ActionCompact, false, true, swarmID, convID, normMem, canonTask, "", snapGen, fmt.Sprintf("c%d", seq), decisionID, pol, ls)
	if !gateOK {
		return 0, false
	}
	var (
		compactSuccess bool
		rpcErr         error
	)
	defer func() {
		el.releaseCompactExecutionGate(ticket, swarmID, decisionID, contextelastic.ActionCompact, pol, compactSuccess, rpcErr, c.nowUTC())
	}()

	flightKey := activeTaskKey(swarmID, canonTask, snapGen, normMem)
	c.setCompactInFlight(flightKey)
	defer c.clearCompactInFlight(flightKey)

	if okFence, _ := el.Gate().VerifyCommitFence(ticket, snapGen, false, false, false); !okFence {
		return 0, false
	}

	ckptModel := c.resolveCheckpointModel(ctx, pol, metering, rank, curEnum, nil, false)
	rpcTimeout := defaultRemoteTaperRPCTimeout
	if c.actionRPCTime > rpcTimeout {
		rpcTimeout = c.actionRPCTime
	}
	start := time.Now()
	rCtx, rCancel := context.WithTimeout(ctx, rpcTimeout)
	remoteRes, remoteErr := remoteFn(rCtx, RemoteMidTaskTaperRequest{
		SwarmID:          swarmID,
		Peer:             comlinkPeer,
		MemberName:       normMem,
		TaskName:         canonTask,
		ConvID:           convID,
		Action:           decisions.CompactActionCompactNow,
		FromModelEnum:    curEnum,
		FromModelLabel:   curLabel,
		TargetModelEnum:  nonEmpty(curEnum, nonEmpty(curLabel, "default")),
		TargetModelLabel: curLabel,
		CheckpointModel:  ckptModel,
		DecisionID:       decisionID,
		Reason:           "context_compact",
		ClientMessageID:  fmt.Sprintf("nectere-compact-%s-%s-g%d-c%d", swarmID, sanitizeName(nonEmpty(canonTask, normMem)), snapGen, seq),
		Generation:       snapGen,
		Confidence:       conf,
		SafeStepGate:     pol.SafeStepGate,
		Compact:          true,
	})
	rCancel()
	if remoteErr != nil || !remoteRes.Applied || remoteRes.CompactSkipped {
		rpcErr = remoteErr
		return 0, false
	}
	compactSuccess = true

	overheadMs := time.Since(start).Milliseconds()
	if remoteRes.InterruptOverheadMs > 0 {
		overheadMs = remoteRes.InterruptOverheadMs
	}
	if remoteRes.Usage != nil {
		c.mgr.dynamicModel.mu.Lock()
		if rp := c.mgr.dynamicModel.remoteProgress[remoteMemberKey{swarmID: swarmID, memberName: normMem}]; rp != nil {
			merged := clampMonotonicTokenUsage(*remoteRes.Usage, rp.usage)
			rp.usage = merged
			rp.hasUsage = hasAnyTokenUsage(merged)
			uCopy := merged
			rp.snap.Usage = &uCopy
		}
		c.mgr.dynamicModel.mu.Unlock()
	}
	c.recordCompactBoardEntry(ls, normMem, canonTask, comlinkPeer, ckptModel, triggerPoint, decisionID, snapGen, ctxBefore, conf, true, true)
	return overheadMs, true
}
