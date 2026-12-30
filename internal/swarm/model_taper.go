package swarm

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

const (
	// TaperModeAB enables deterministic A/B active treatment splits alongside
	// TaperModeOff, TaperModeShadow, and TaperModeActive.
	TaperModeAB = routing.ModeAB

	// DefaultTaperExperimentID identifies the dynamic tapering ledger cohort.
	DefaultTaperExperimentID = "dynamic-model-taper-v1"
	taperActionStart         = routing.ActionStart

	defaultSafeStepGraceTimeout       = 5 * time.Second
	defaultSafeStepPollInterval       = 150 * time.Millisecond
	defaultTaperWaitIdleTimeout       = 4 * time.Second
	defaultTaperActionRPCTimeout      = 3 * time.Second
	defaultRemoteProgressFreshTTL     = 45 * time.Second
	defaultRemoteTaperRPCTimeout      = 10 * time.Second
	defaultPendingTaperSwitchTTL      = 60 * time.Second
	defaultDDPMinPrior                = routing.DefaultDDPMinPrior
	defaultDDPMaxPrior                = routing.DefaultDDPMaxPrior
	defaultGraphSplitMinOwnedPaths    = routing.DefaultGraphSplitMinOwnedPaths
	defaultGraphSplitMinRecentErrors  = routing.DefaultGraphSplitMinRecentErrors
	defaultGraphSplitMinStillHardRuns = routing.DefaultGraphSplitMinStillHardRuns
)

type taperTaskKey struct {
	swarmID  string
	taskName string
}

type taperStartKey struct {
	swarmID    string
	taskName   string
	memberName string
}

// taperTrialState tracks per-task dynamic tapering state, usage accounting, and switches.
// Pointer-containing fields precede the scalar tail to keep GC ptrdata minimal.
type taperTrialState struct {
	SwarmID             string
	TaskName            string
	MemberName          string
	ConvID              string
	ExperimentID        string
	Category            string
	CheckpointGroup     string
	Arm                 string
	Mode                string
	Strategy            string
	StartProfile        string
	BaselineProfile     string
	InitialModel        string
	FinalModel          string
	StartDecisionID     string
	CurrentEnum         string
	CurrentLabel        string
	CurrentRequested    string
	Notes               string
	GraphMemory         cogitamus.Memory
	TaperDecisionIDs    []taperDecisionRecord
	ExtraStartDecisions []taperStartDecisionRecord
	Switches            []decisions.TaperSwitchEvent
	StartedAt           time.Time
	CompletedAt         time.Time
	LastCheckAt         time.Time
	LastSwitchAt        time.Time

	// Pointer-free scalar tail.
	LastAccountedUsage         lsclient.TokenUsage
	TaskUsage                  lsclient.TokenUsage
	TaskWTU                    float64
	Generation                 uint64
	InitialDifficulty          float64
	CostEstimateUSD            float64
	InterruptOverheadMs        int64
	LastSwitchPreContextTokens int64
	HeavyModelCalls            int
	LightModelCalls            int
	TotalModelCalls            int
	ShadowSwitchCount          int
	EscalationCount            int
	DissentCount               int
	MaxCostTierRank            int
	GraphDifficultyPrior       int
	LastCheckCalls             int
	SwitchesThisGen            int
	StillHardChurn             int
	LastSwitchAccountedCalls   int
	LastSwitchIndex            int
	LastCheckStep              uint32
	ReadOnly                   bool
	ContractPosted             bool
	Reported                   bool
	Finalized                  bool
	StartSwitched              bool
	StartExpectedTaper         bool
	DurationDelta              int8
	IsRemote                   bool
	HasPendingCacheObservation bool
}

type taperStartDecisionRecord struct {
	DecisionID      string
	StartProfile    string
	BaselineProfile string

	// Pointer-free scalar tail.
	Generation    uint64
	StartSwitched bool
}

type taperDecisionRecord struct {
	DecisionID     string
	Action         string
	BaselineAction string
	FromModel      string
	ToModel        string
	Confidence     float64
	Generation     uint64
	Actuated       bool
}

// startRouterPrepared caches an evaluated task_start_router decision prior to ClaimTask commit.
// Pointer-containing fields precede the scalar tail.
type startRouterPrepared struct {
	SwarmID          string
	TaskName         string
	MemberName       string
	ExperimentID     string
	Category         string
	CheckpointGroup  string
	Arm              string
	Mode             string
	Strategy         string
	StartProfile     string
	BaselineProfile  string
	StartDecisionID  string
	Notes            string
	AppliedFromModel string
	AppliedToModel   string
	PolicySHA        string
	Target           TaperRungDecision
	EvaluatedAt      time.Time
	AppliedAt        time.Time

	// Pointer-free scalar tail.
	TaskGen            uint64
	InitialDifficulty  float64
	StartConfidence    float64
	DurationDelta      int8
	ShouldSwitch       bool
	ExpectMidTaskTaper bool
	Applied            bool
}

type taperDecisionOutcome struct {
	DecisionID    string
	Hook          string
	BaselineLabel string
	ActualLabel   string
	Notes         string

	// Pointer-free scalar tail.
	Success bool
}

type taperTrialFlushPayload struct {
	Runner   *decisions.ShadowRunner
	ConvID   string
	Member   string
	CurEnum  string
	CurLabel string
	CurReq   string
	Trial    decisions.TaperTrial
	Outcomes []taperDecisionOutcome

	// Pointer-free scalar tail.
	HasTrial bool
	IsRemote bool
}

// pendingTaperSwitch queues a deferred mid-task switch when ActivePlannerResponse
// or another unsafe step prevents immediate actuation without cancelling in-flight
// generation. Pointer-containing fields precede the scalar tail.
type pendingTaperSwitch struct {
	SwarmID         string
	TaskName        string
	MemberName      string
	ConvID          string
	ComlinkPeer     string
	Action          string
	Category        string
	CheckpointGroup string
	TargetCategory  string
	TargetGroup     string
	Arm             string
	DecisionID      string
	FromEnum        string
	FromLabel       string
	FromRequested   string
	PolicySHA       string
	Target          TaperRungDecision
	BreakEven       routing.CacheBreakEvenResult
	QueuedAt        time.Time
	ExpiresAt       time.Time

	// Pointer-free scalar tail.
	Generation         uint64
	Confidence         float64
	ContextTokens      int64
	ModelCalls         int
	StepCount          uint32
	IsRemote           bool
	IsEscalation       bool
	CrossTier          bool
	VerifierOnly       bool
	CacheColdBefore    bool
	DeferredForPlanner bool
	IsSingleJump       bool
}

// dynamicModelController orchestrates task_start_router evaluation, safe-step
// mid-task interrupt-switch-continue tapering, watchdog taperInFlight suppression,
// autonomous kernel DDP, and jev_taper_trials / jev_outcomes correlation.
// Pointer-containing fields precede the scalar/sync tail to satisfy pointer-grouping invariants.
type dynamicModelController struct {
	mgr                  *Manager
	policyPtr            atomic.Pointer[DynamicModelPolicy]
	trials               map[taperTaskKey]*taperTrialState
	preparedStarts       map[taperStartKey]*startRouterPrepared
	evalInFlight         map[string]struct{}
	taperInFlight        map[string]time.Time
	lastEvalStep         map[string]uint32
	taskContracts        map[taperTaskKey]bool
	ddpSeen              map[string]bool
	splitHinted          map[string]bool
	remoteProgress       map[remoteMemberKey]*remoteProgressState
	kvCachePreserved     map[string]bool
	pendingSwitches      map[string]*pendingTaperSwitch
	pendingFlushDone     map[string]chan struct{}
	verifierSwitches     map[string]int
	remoteMidTaskTaperFn RemoteMidTaskTaperFunc

	// Pointer-free scalar / synchronization tail.
	mu                   sync.Mutex
	wg                   sync.WaitGroup
	safeStepGraceTimeout time.Duration
	safeStepPollInterval time.Duration
	waitIdleTimeout      time.Duration
	actionRPCTimeout     time.Duration
	remoteProgressTTL    time.Duration
	pendingSwitchCount   atomic.Int32
	residentDefault      atomic.Bool
	closed               atomic.Bool
}

func newDynamicModelController(mgr *Manager) *dynamicModelController {
	c := &dynamicModelController{
		mgr:                  mgr,
		trials:               make(map[taperTaskKey]*taperTrialState),
		preparedStarts:       make(map[taperStartKey]*startRouterPrepared),
		evalInFlight:         make(map[string]struct{}),
		taperInFlight:        make(map[string]time.Time),
		lastEvalStep:         make(map[string]uint32),
		taskContracts:        make(map[taperTaskKey]bool),
		ddpSeen:              make(map[string]bool),
		splitHinted:          make(map[string]bool),
		remoteProgress:       make(map[remoteMemberKey]*remoteProgressState),
		kvCachePreserved:     make(map[string]bool),
		pendingSwitches:      make(map[string]*pendingTaperSwitch),
		pendingFlushDone:     make(map[string]chan struct{}),
		verifierSwitches:     make(map[string]int),
		safeStepGraceTimeout: defaultSafeStepGraceTimeout,
		safeStepPollInterval: defaultSafeStepPollInterval,
		waitIdleTimeout:      defaultTaperWaitIdleTimeout,
		actionRPCTimeout:     defaultTaperActionRPCTimeout,
		remoteProgressTTL:    defaultRemoteProgressFreshTTL,
	}
	pol := normalizeControllerPolicy(DynamicModelPolicyFromEnv())
	c.policyPtr.Store(&pol)
	if mgr != nil {
		c.seedKVCacheFromCodevents(mgr.dataDir)
	}
	c.residentDefault.Store(true)
	return c
}

func normalizeControllerPolicy(p DynamicModelPolicy) DynamicModelPolicy {
	rawMode := strings.ToLower(strings.TrimSpace(p.Mode))
	norm := NormalizeDynamicModelPolicy(p)
	if rawMode == TaperModeAB {
		norm.Mode = TaperModeAB
	}
	return norm
}

func normalizeControllerPolicyPtr(p *DynamicModelPolicy) *DynamicModelPolicy {
	if p == nil {
		return nil
	}
	norm := normalizeControllerPolicy(*p)
	return &norm
}

func isTaperEnabledMode(mode string) bool {
	return routing.IsEnabledMode(mode)
}

func isTaperActuatingMode(mode string) bool {
	return routing.IsActuatingMode(mode)
}

func (c *dynamicModelController) policy() DynamicModelPolicy {
	if c == nil {
		return normalizeControllerPolicy(DynamicModelPolicyFromEnv())
	}
	if p := c.policyPtr.Load(); p != nil {
		return *p
	}
	return normalizeControllerPolicy(DynamicModelPolicyFromEnv())
}

func (c *dynamicModelController) effectivePolicyLocked(ls *liveSwarm) DynamicModelPolicy {
	p := c.policy()
	if ls != nil && ls.aggregate.Hydrated() {
		if pol := ls.aggregate.DynamicModelPolicy(); pol != nil {
			p = normalizeControllerPolicy(*pol)
		}
	}
	if decisions.CogitamusTaperShadowOnly() && isTaperEnabledMode(p.Mode) {
		p.Mode = TaperModeShadow
	}
	return p
}

// SetResidentTaperDefault selects the backend for manually planned swarms.
// New managers use resident inference. Explicit environment overrides win.
func (m *Manager) SetResidentTaperDefault(enabled bool) {
	if m != nil && m.dynamicModel != nil {
		m.dynamicModel.residentDefault.Store(enabled)
	}
}

// Called under ls.mu. Preserve the isolation of any optional observation sink.
// A resident prediction needs neither a runner nor a transport.
func (m *Manager) taperBackendLocked(ls *liveSwarm) (decisions.TaperBackend, string) {
	resident := decisions.UseResidentTaper((m.dynamicModel != nil && m.dynamicModel.residentDefault.Load()) ||
		(ls != nil && ls.aggregate.Hydrated() && ls.aggregate.Planner() == PlannerCogitamus))
	runner, source := m.taperRunnerLocked(ls)
	if source == "" {
		source = m.classifySwarmDecisionTrafficLocked(ls)
	}
	if isNonLiveDecisionSource(source) && runner == nil {
		return decisions.TaperBackend{}, source
	}
	return decisions.TaperBackend{Resident: resident, Runner: runner}, source
}

// SetDynamicModelPolicy sets (or resets to env defaults when nil) the Manager's
// dynamic model & thinking-level tapering policy.
func (m *Manager) SetDynamicModelPolicy(p *DynamicModelPolicy) {
	if m == nil || m.dynamicModel == nil {
		return
	}
	defer m.recordFariPolicyChange()
	if p == nil {
		pol := normalizeControllerPolicy(DynamicModelPolicyFromEnv())
		m.dynamicModel.policyPtr.Store(&pol)
		return
	}
	pol := normalizeControllerPolicy(*p)
	m.dynamicModel.policyPtr.Store(&pol)
}

// liveQuotaPressureSnapshot summarizes live quota bucket remaining %, recent
// 429 bursts, and congestion state for the member's current model (or across
// primary worker buckets when current model identifiers are empty).
func (c *dynamicModelController) liveQuotaPressureSnapshot(
	modelsSnap []lsclient.ModelInfo,
	curEnum, curLabel, curRequested string,
	now time.Time,
) (configured bool, remPct float64, recent429s int, congested bool) {
	if c == nil || c.mgr == nil {
		return false, 0, 0, false
	}
	return c.mgr.quotaPressureSnapshot(modelsSnap, curEnum, curLabel, curRequested, now)
}

func (m *Manager) quotaPressureSnapshot(
	modelsSnap []lsclient.ModelInfo,
	curEnum, curLabel, curRequested string,
	now time.Time,
) (configured bool, remPct float64, recent429s int, congested bool) {
	if m == nil {
		return false, 0, 0, false
	}
	cong := m.CongestionSnapshot()
	if curEnum != "" || curLabel != "" {
		congested = cong.IsDegraded(curEnum, curLabel)
	} else if cong.Available && !cong.Stale {
		for _, p := range cong.Pools {
			if p.DegradedArmShare >= DegradedArmShareThreshold {
				congested = true
				break
			}
		}
	}
	if len(modelsSnap) == 0 && modelsSnap == nil && m.bucketCtrl != nil {
		modelsSnap = m.bucketCtrl.ModelsSnapshot()
	}
	if len(modelsSnap) == 0 {
		return false, 0, 0, congested
	}
	eval := buildCascadeEvalContext(modelsSnap, m.bucketCtrl, cong, now)
	if eval == nil {
		return false, 0, 0, congested
	}
	// Try matching the worker's exact model bucket first.
	for _, raw := range []string{curEnum, curLabel, curRequested} {
		q := strings.TrimSpace(raw)
		if q == "" {
			continue
		}
		if mod, ok := eval.modelByEnum(q); ok {
			if bv := eval.bucketOfModel(mod); bv != nil {
				if bv.quotaKnown && !bv.expired {
					configured = true
					remPct = bv.quotaPct
				}
				recent429s = bv.recent429s
				return configured, remPct, recent429s, congested || bv.frozen
			}
		}
		if mod, ok := eval.byLabel[strings.ToLower(q)]; ok {
			if bv := eval.bucketOfModel(mod); bv != nil {
				if bv.quotaKnown && !bv.expired {
					configured = true
					remPct = bv.quotaPct
				}
				recent429s = bv.recent429s
				return configured, remPct, recent429s, congested || bv.frozen
			}
		}
	}
	// Fallback: aggregate across active non-lite buckets for swarm-level cost control.
	minPct := 101.0
	for _, bv := range eval.buckets {
		if bv == nil || !bv.anyEnabled {
			continue
		}
		if bv.recent429s > recent429s {
			recent429s = bv.recent429s
		}
		if bv.quotaKnown && !bv.expired && bv.quotaPct < minPct {
			minPct = bv.quotaPct
			configured = true
		}
		if bv.frozen {
			congested = true
		}
	}
	if configured {
		remPct = minPct
	}
	return configured, remPct, recent429s, congested
}

// DynamicModelPolicy returns a concurrency-safe copy of the Manager's active
// dynamic model tapering policy.
func (m *Manager) DynamicModelPolicy() *DynamicModelPolicy {
	if m == nil || m.dynamicModel == nil {
		pol := normalizeControllerPolicy(DynamicModelPolicyFromEnv())
		return &pol
	}
	pol := m.dynamicModel.policy()
	return &pol
}

// TaperExperimentReport returns the strictly category-isolated tapering
// experiment report from the attached Jev ShadowRunner store.
func (m *Manager) TaperExperimentReport(ctx context.Context, filter decisions.TaperExperimentFilter) (decisions.TaperExperimentReport, error) {
	if m == nil {
		return decisions.TaperExperimentReport{
			Cohorts:          []decisions.TaperCohortReport{},
			CategoryCounts:   map[string]int{},
			GeneratedAt:      time.Now().UTC(),
			CategoryIsolated: true,
		}, nil
	}
	runner := m.JevRunner()
	if runner == nil {
		return decisions.TaperExperimentReport{
			Cohorts:          []decisions.TaperCohortReport{},
			CategoryCounts:   map[string]int{},
			GeneratedAt:      time.Now().UTC(),
			CategoryIsolated: true,
		}, nil
	}
	return runner.TaperExperimentReport(ctx, filter)
}

func (m *Manager) applyNestedDynamicModelPolicy(childSwarmID, parentSwarmID string, override *DynamicModelPolicy, parentMidTaskComlink *bool) *SwarmSnapshot {
	if m == nil || childSwarmID == "" {
		return nil
	}
	var eff *DynamicModelPolicy
	if override != nil {
		eff = resolveInitDynamicModelPolicy(override, parentMidTaskComlink)
	} else {
		if parentSwarmID != "" {
			if pls, err := m.getLiveShallow(parentSwarmID); err == nil && pls != nil {
				pls.mu.RLock()
				if pls.aggregate.Hydrated() {
					if pol := pls.aggregate.DynamicModelPolicy(); pol != nil {
						eff = pol
					}
				}
				pls.mu.RUnlock()
			}
		}
		if parentMidTaskComlink != nil {
			eff = resolveInitDynamicModelPolicy(eff, parentMidTaskComlink)
		}
	}
	cls, err := m.getLiveShallow(childSwarmID)
	if err != nil || cls == nil {
		return nil
	}
	cls.mu.Lock()
	if eff != nil && cls.aggregate.Hydrated() {
		cls.aggregate.SetDynamicModelPolicy(eff)
		cls.dirtySet.MarkMeta()
		_ = cls.flushDirtyLocked()
	}
	snap := cls.snapshotLocked()
	cls.mu.Unlock()
	return snap
}

func resolveInitDynamicModelPolicy(override *DynamicModelPolicy, parentMidTaskComlink *bool) *DynamicModelPolicy {
	if override == nil && parentMidTaskComlink == nil {
		return nil
	}
	var base DynamicModelPolicy
	if override != nil {
		base = *override
	} else {
		base = DefaultDynamicModelPolicy()
	}
	if parentMidTaskComlink != nil {
		base.ParentMidTaskComlinkEnabled = *parentMidTaskComlink
	}
	norm := normalizeControllerPolicy(base)
	return &norm
}

// NotifyPostToolUse triggers a non-blocking flush of any deferred mid-task taper
// switch queued for convID once a tool boundary completes. Zero-alloc when no
// deferred switches are pending.
func (m *Manager) NotifyPostToolUse(convID string) {
	if m == nil || m.dynamicModel == nil || convID == "" || !m.dynamicModel.hasPendingSwitches() {
		return
	}
	m.dynamicModel.maybeFlushPendingForConv(convID)
}

// FlushDeferredTaperSwitches synchronously attempts to flush all queued deferred
// mid-task taper switches that are now at a safe boundary, returning the number applied.
func (m *Manager) FlushDeferredTaperSwitches(ctx context.Context) int {
	if m == nil || m.dynamicModel == nil || !m.dynamicModel.hasPendingSwitches() {
		return 0
	}
	return m.dynamicModel.flushAllPendingSwitchesSync(ctx)
}

func (c *dynamicModelController) close() {
	if c == nil {
		return
	}
	c.closed.Store(true)
	c.wg.Wait()
}

func (c *dynamicModelController) flush(ctx context.Context) error {
	if c == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *dynamicModelController) nowUTC() time.Time {
	if c != nil && c.mgr != nil {
		return c.mgr.nowForLineage().UTC()
	}
	return time.Now().UTC()
}

func (c *dynamicModelController) isTaperInFlight(swarmID, taskName string, gen uint64, assignee string) bool {
	if c == nil || swarmID == "" || taskName == "" || assignee == "" {
		return false
	}
	key := activeTaskKey(swarmID, taskName, gen, assignee)
	c.mu.Lock()
	_, ok := c.taperInFlight[key]
	c.mu.Unlock()
	return ok
}

func (c *dynamicModelController) setTaperInFlight(key string) {
	if c == nil || key == "" {
		return
	}
	now := c.nowUTC()
	c.mu.Lock()
	if c.taperInFlight == nil {
		c.taperInFlight = make(map[string]time.Time)
	}
	c.taperInFlight[key] = now
	c.mu.Unlock()
}

func (c *dynamicModelController) clearTaperInFlight(key string) {
	if c == nil || key == "" {
		return
	}
	c.mu.Lock()
	delete(c.taperInFlight, key)
	c.mu.Unlock()
}

func classifyTaperCategoryAndGroup(label, enum, requested string, readOnly, allowLiteTail bool) (category, checkpointGroup string) {
	category = ClassifyModelExperimentCategory(label, enum, requested, readOnly, allowLiteTail)
	switch category {
	case ModelExpCategoryThinkingEffort:
		_, cp, _ := resolveTaperModelIdentity(label, enum, requested)
		return category, cp
	case ModelExpCategoryModelTier:
		return category, "next-tier"
	default:
		return "", ""
	}
}

func isMemberHardPinnedFromTaper(mem *MemberRecord) bool {
	res, err := ModelTaperHardPinned(ModelTaperHardPinnedInput{
		MemberPresent:  mem != nil,
		ExplicitPin:    mem != nil && mem.ExplicitModelPin,
		AllowSpillover: mem != nil && mem.AllowSpillover,
	})
	return err != nil || res.Ruling != "grant" || res.Value
}

// isMemberProtectedFromStartTaper gates task-start routing and taper trial recording.
// Remote Comlink workers are eligible (routing updates MemberRecord prior to remote
// task_dispatch without needing local LS session state); coordinators, verifiers,
// and zero-token/exec members remain unconditionally excluded.
func isMemberProtectedFromStartTaper(mem *MemberRecord) bool {
	in := ModelTaperStartProtectedInput{MemberPresent: mem != nil}
	if mem != nil {
		in.State = faritext.Exact(mem.State)
		in.Name = faritext.Exact(mem.Name)
		in.Role = faritext.Exact(mem.Role)
		in.Transport = faritext.Exact(mem.Transport)
		quota := resolveMemberQuota(mem.QuotaClass, mem.Role)
		in.UsesVerifierReserve = quota.UsesReserve
		in.QuotaClass = faritext.Exact(quota.Effective)
		in.IsExecConv = activeconv.IsExecConvID(mem.ConversationID)
	}
	res, err := ModelTaperStartProtected(in)
	return err != nil || res.Ruling != "grant" || res.Value
}

func isVerifierTaperMember(mem *MemberRecord) bool {
	return mem != nil && (mem.Role == RoleVerifier || UsesVerifierReserve(mem.QuotaClass, mem.Role))
}

// isMemberProtectedFromTaper excludes coordinators and zero-token/exec members
// from mid-task tapering, excludes verifiers unless pol.EscalationAllRoles is
// enabled (in which case mid-task evaluation is restricted strictly to upward,
// same-family escalation), and excludes remote Comlink members whenever
// pol.ParentMidTaskComlinkEnabled is false.
func isMemberProtectedFromTaper(mem *MemberRecord, pol DynamicModelPolicy) bool {
	startProt := isMemberProtectedFromStartTaper(mem)
	if startProt && pol.EscalationAllRoles && isVerifierTaperMember(mem) &&
		mem.State != MemberStateKilled &&
		mem.Name != RoleCoordinator && mem.Role != RoleCoordinator &&
		mem.Transport != TransportExec && !activeconv.IsExecConvID(mem.ConversationID) &&
		EffectiveQuotaClass(mem.QuotaClass, mem.Role) != QuotaClassZeroToken {
		startProt = false
	}
	res, err := ModelTaperMidProtected(ModelTaperMidProtectedInput{
		StartProtected:   startProt,
		IsComlink:        isComlinkMember(mem),
		ParentMidComlink: pol.ParentMidTaskComlinkEnabled,
	})
	return err != nil || res.Ruling != "grant" || res.Value
}

func (c *dynamicModelController) currentMemberTokenUsage(ls *liveSwarm, mem *MemberRecord) (usage lsclient.TokenUsage, ok bool, isRemote bool) {
	return c.currentMemberTokenUsageForTask(ls, mem, "", 0)
}

func (c *dynamicModelController) currentMemberTokenUsageForTask(ls *liveSwarm, mem *MemberRecord, taskName string, gen uint64) (usage lsclient.TokenUsage, ok bool, isRemote bool) {
	if c == nil || c.mgr == nil || mem == nil || mem.ConversationID == "" {
		return lsclient.TokenUsage{}, false, false
	}
	if isComlinkMember(mem) {
		if ls != nil {
			if ru, hasSplit := c.latestRemoteUsage(ls.aggregate.SwarmID(), mem.Name, mem.ConversationID, taskName, gen); hasSplit {
				return ru, true, true
			}
		}
		if ls == nil || ls.treeTracker == nil {
			return lsclient.TokenUsage{}, false, true
		}
		rt := ls.treeTracker.RemoteTokensForConvs([]string{mem.ConversationID})
		return lsclient.TokenUsage{InputTokens: int64(min(rt, uint64(math.MaxInt64)))}, true, true
	}
	if c.mgr.usageTracker == nil {
		return lsclient.TokenUsage{}, false, false
	}
	return c.mgr.usageTracker.HighWater(mem.ConversationID), true, false
}

func (c *dynamicModelController) syncUsageTrackerBaselineOffLock(ctx context.Context, convID string) {
	if c == nil || c.mgr == nil || c.mgr.usageTracker == nil || c.mgr.ls == nil || convID == "" ||
		isComlinkConvID(convID) || activeconv.IsExecConvID(convID) {
		return
	}
	if up, ok := c.mgr.ls.(lsclient.TokenUsageProvider); ok {
		uCtx, uCancel := context.WithTimeout(ctx, time.Second)
		if u, err := up.GetCascadeTokenUsage(uCtx, convID); err == nil && u != nil {
			c.mgr.usageTracker.ApplyMonotonicUsage(convID, *u)
		}
		uCancel()
	}
}

func strategyForCategory(cat string) string {
	return routing.StrategyForCategory(cat)
}

func isStartEvalClaimableStatus(status string) bool {
	return routing.IsStartEvalClaimableStatus(status)
}

func baselineStartProfileForModel(cat, cpGroup, enum, label, requested string) string {
	prof := currentCompiledProfile()
	ce, _, isLite := resolveTaperModelIdentityWithProfile(prof, label, enum, requested)
	if ce == "" {
		ce = strings.ToUpper(strings.TrimSpace(enum))
	}
	ladderIdx, ladderLen := -1, 0
	switch cat {
	case ModelExpCategoryModelTier:
		liteEnum, _, _ := prof.defaultLiteSpec()
		isLite = isLite || (liteEnum != "" && strings.EqualFold(ce, liteEnum))
		ladderLen = len(prof.nextModelTierEnums)
		if ladderLen > 0 && strings.EqualFold(ce, prof.nextModelTierEnums[ladderLen-1]) {
			ladderIdx = ladderLen - 1
		}
	case ModelExpCategoryThinkingEffort:
		rungs := prof.thinkingEffortLadders[cpGroup]
		ladderLen = len(rungs)
		ladderIdx = slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, ce) })
	}
	costRank := 0
	if cat != ModelExpCategoryModelTier && (cat != ModelExpCategoryThinkingEffort || ladderIdx < 0) {
		costRank = InferModelCostRank(label, enum, requested)
	}
	return routing.BaselineStartProfile(cat, isLite, ladderIdx, ladderLen, costRank)
}

func selectStartProfileRung(
	req TaperRungRequest,
	cat, cpGroup, profile string,
	noTaperDown bool,
	floorRank, curRank int,
) (TaperRungDecision, bool) {
	models, eval, hasCatalog, foreign := taperCatalogAndEval(req)
	if foreign || (!hasCatalog && (req.ModelsExplicit || req.Models != nil)) {
		return TaperRungDecision{}, false
	}
	prof := currentCompiledProfile()
	if eval != nil && eval.prof != nil {
		prof = eval.prof
	}
	curEnum, _, curIsLite := resolveCurrentIdentityWithCatalog(prof, req, eval, hasCatalog)

	switch cat {
	case ModelExpCategoryThinkingEffort:
		rungs := prof.thinkingEffortLadders[cpGroup]
		if len(rungs) == 0 {
			return TaperRungDecision{}, false
		}
		curIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, curEnum) })
		for _, idx := range routing.ThinkingStartCandidateIndices(len(rungs), curIdx, profile, noTaperDown) {
			if dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, rungs[idx], false, ModelExpCategoryThinkingEffort, "task_start_router:"+profile); ok {
				if !routing.PassesRankFloor(curRank, dec.CostRank, floorRank) {
					continue
				}
				return dec, true
			}
		}
		return TaperRungDecision{}, false

	case ModelExpCategoryModelTier:
		allowLite := req.ReadOnly || req.AllowLiteTail
		var liteEnums []string
		if allowLite {
			liteEnums = orderedLiteTailCandidates(prof, models, req.ModelsExplicit || req.Models != nil)
		}
		candidates := routing.ModelTierStartCandidates(prof.nextModelTierEnums, liteEnums, curEnum, curIsLite, allowLite, profile, noTaperDown)
		for _, cnd := range candidates {
			if dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, cnd.Enum, cnd.IsLite, ModelExpCategoryModelTier, "task_start_router:"+profile); ok {
				if !routing.PassesRankFloor(curRank, dec.CostRank, floorRank) {
					continue
				}
				return dec, true
			}
		}
		return TaperRungDecision{}, false
	default:
		return TaperRungDecision{}, false
	}
}

func computeTaskStartDAGMetricsLocked(st *SwarmSnapshot, targetTask string) (depth, maxDepth, critRemain int, onCritPath bool, fanOut, transFanOut int) {
	if st == nil || len(st.Tasks) == 0 || len(st.TaskOrder) == 0 {
		return 1, 1, 0, true, 0, 0
	}
	nodes := make([]routing.DAGNode, 0, len(st.TaskOrder))
	for _, tn := range st.TaskOrder {
		rec := st.Tasks[tn]
		if rec == nil {
			continue
		}
		deps := make([]routing.DAGDep, 0, len(rec.PendingDeps))
		for _, dep := range rec.PendingDeps {
			upRaw := nonEmpty(dep.TaskName, dep.Input)
			deps = append(deps, routing.DAGDep{
				Primary:  sanitizeName(upRaw),
				Fallback: upRaw,
			})
		}
		nodes = append(nodes, routing.DAGNode{
			Key:  tn,
			Name: rec.Name,
			Deps: deps,
		})
	}
	m := routing.ComputeDAGMetrics(nodes, sanitizeName(targetTask), targetTask)
	return m.Depth, m.MaxDepth, m.CriticalRemain, m.OnCriticalPath, m.FanOut, m.TransitiveFanOut
}

func (c *dynamicModelController) targetPassesCommitGuardsLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, target TaperRungDecision) bool {
	taskName := ""
	if rec != nil {
		taskName = rec.Name
	}
	if _, err := ls.checkMemberExecutionEligibilityLocked(mem, taskName, mem != nil && mem.Role == RoleVerifier, target.Enum, target.Label, target.Alias); err != nil {
		return false
	}
	maxRank := ls.maxCostTierRankLocked()
	if isTrivialReadOnlyScoutMemberOrTask(mem, rec) && (maxRank <= 0 || maxRank > 2) {
		maxRank = 2
	}
	tgtRank := target.CostRank
	if tgtRank <= 0 {
		tgtRank = InferModelCostRank(target.Label, target.Enum, target.Alias)
	}
	if maxRank > 0 && tgtRank > maxRank {
		return false
	}
	if rec != nil && mem != nil {
		if floorRank := annealMinRank(rec.CostTier); floorRank > 0 {
			curRank := InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
			if tgtRank < floorRank && tgtRank < curRank {
				return false
			}
		}
	}
	if c.mgr != nil && c.mgr.bucketCtrl != nil && target.BucketID != "" {
		if c.mgr.bucketCtrl.IsBucketFrozen(target.BucketID) ||
			c.mgr.bucketCtrl.IsBucketDegradedQuota(target.BucketID) ||
			c.mgr.bucketCtrl.Recent429Count(target.BucketID) >= 2 {
			return false
		}
		if !UsesVerifierReserve(mem.QuotaClass, mem.Role) && c.mgr.bucketCtrl.IsVerifierReserveActive(target.BucketID) {
			return false
		}
	}
	if c.mgr != nil {
		if c.mgr.CongestionSnapshot().IsDegraded(target.Enum, target.Label) {
			return false
		}
		fam := nonEmpty(target.Family, inferModelFamily(target.Label, target.Enum, target.Alias))
		if c.mgr.quotaCtrl != nil && isTrackedQuotaFamily(fam) && c.mgr.quotaCtrl.IsFrozen(fam) {
			return false
		}
	}
	return true
}

// activeWorkerSession pins both the lease and the delivery target. A worker can
// rotate conversations while an asynchronous taper or compact check is pending.
func activeWorkerSession(ls *liveSwarm, taskName, assignee, convID string, gen uint64) bool {
	if ls == nil {
		return false
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		return false
	}
	rec := ls.aggregate.Task(taskName)
	mem := ls.aggregate.Member(assignee)
	return rec != nil && rec.Status == TaskStatusActive && rec.Generation == gen && rec.Assignee == assignee &&
		mem != nil && mem.State != MemberStateKilled && !mem.WaitingExplicit && mem.ConversationID == convID
}

// checkMemberExecutionEligibilityLocked evaluates fari/model-eligibility/v1 for
// mem (or candidate model names=(enum, label, requested) overriding mem's model
// and recomputed provider/model family) across all active assignments, any
// in-flight claim, all unreviewed assigned witness tasks, and optional explicit
// taskName (including active/reported/reviewed and verifier tasks).
// Caller MUST hold ls.mu (R or W).
func (ls *liveSwarm) checkMemberExecutionEligibilityLocked(mem *MemberRecord, taskName string, isReview bool, names ...string) (modelguide.EligibilityDecision, error) {
	wantSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	failHold := func(reason string) (modelguide.EligibilityDecision, error) {
		dec := modelguide.EligibilityDecision{
			Schema:    modelguide.EligibilitySchema,
			Verdict:   "hold",
			Reason:    reason,
			Code:      modelguide.OutcomeHoldUnavailable,
			Allowed:   false,
			PolicySHA: wantSHA,
		}
		return dec, fmt.Errorf("%s: %s", dec.Code, reason)
	}
	if wantSHA == "" {
		return failHold("eligibility_policy_sha_missing")
	}
	if ls == nil || !ls.aggregate.Hydrated() {
		return failHold("swarm_unavailable")
	}
	if mem == nil {
		return failHold("member_missing")
	}
	if mem.State == MemberStateKilled {
		return failHold("member_killed")
	}
	if EffectiveQuotaClass(mem.QuotaClass, mem.Role) == QuotaClassZeroToken {
		return modelguide.EligibilityDecision{
			Schema:    modelguide.EligibilitySchema,
			Verdict:   "allow",
			Code:      modelguide.OutcomeAllow,
			Allowed:   true,
			PolicySHA: wantSHA,
		}, nil
	}
	cand := *mem
	if len(names) > 0 {
		cand.ModelEnum = names[0]
		cand.ModelLabel = ""
		cand.ModelRequested = ""
		if len(names) > 1 {
			cand.ModelLabel = names[1]
		}
		if len(names) > 2 {
			cand.ModelRequested = names[2]
		}
		cand.ModelFamily = inferModelFamily(cand.ModelLabel, cand.ModelEnum, cand.ModelRequested)
		cand.ProviderFamily = inferModelIDProviderFamily(cand.ModelLabel, cand.ModelEnum, cand.ModelRequested)
	}
	checkDec := func(dec modelguide.EligibilityDecision, role, label string) error {
		if strings.TrimSpace(dec.PolicySHA) != wantSHA {
			return fmt.Errorf("%s: stale eligibility policy digest (got=%q want=%q)", modelguide.OutcomeHoldUnattested, dec.PolicySHA, wantSHA)
		}
		if err := checkEligibility(dec, role); err != nil {
			if label != "" {
				return fmt.Errorf("%s: %w", label, err)
			}
			return err
		}
		return nil
	}

	var lastDec modelguide.EligibilityDecision
	checked := false
	seenWork := make(map[string]bool)
	seenRev := make(map[string]bool)

	for _, task := range ls.aggregate.ActiveAssignments(mem.Name) {
		taskRec := ls.aggregate.Task(task.Name)
		if taskRec == nil {
			taskRec = &TaskRecord{
				Name:          task.Name,
				Purpose:       task.Purpose,
				CostTier:      task.CostTier,
				ReadOnly:      task.ReadOnly,
				RequiredAgent: task.RequiredAgent,
			}
		}
		dec := ls.eligibilityForTaskLocked(&cand, taskRec)
		if err := checkDec(dec, RoleWorker, fmt.Sprintf("task %q", taskRec.Name)); err != nil {
			return dec, err
		}
		seenWork[taskRec.Name] = true
		lastDec = dec
		checked = true
	}
	if inf := ls.inFlightClaimByAssignee[mem.Name]; inf != "" && !seenWork[inf] {
		if t := ls.aggregate.Task(inf); t != nil && !IsTaskTerminalStatus(t.Status) {
			dec := ls.eligibilityForTaskLocked(&cand, t)
			if err := checkDec(dec, RoleWorker, fmt.Sprintf("in-flight task %q", t.Name)); err != nil {
				return dec, err
			}
			seenWork[t.Name] = true
			lastDec = dec
			checked = true
		}
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || (t.Status != TaskStatusActive && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed) {
			continue
		}
		if !slices.Contains(t.RequiredWitnesses, mem.Name) || hasMemberReviewedTask(t, mem.Name) {
			continue
		}
		dec := ls.reviewEligibilityLocked(&cand, t)
		if err := checkDec(dec, RoleVerifier, fmt.Sprintf("review task %q", t.Name)); err != nil {
			return dec, err
		}
		seenRev[t.Name] = true
		lastDec = dec
		checked = true
	}
	if tn := sanitizeName(taskName); tn != "" {
		if t := ls.aggregate.Task(tn); t != nil && !IsTaskTerminalStatus(t.Status) {
			reviewTask := isReview || mem.Role == RoleVerifier || (slices.Contains(t.RequiredWitnesses, mem.Name) && t.Assignee != mem.Name)
			if reviewTask {
				if !seenRev[t.Name] {
					dec := ls.reviewEligibilityLocked(&cand, t)
					if err := checkDec(dec, RoleVerifier, fmt.Sprintf("review task %q", t.Name)); err != nil {
						return dec, err
					}
					lastDec = dec
				}
			} else if !seenWork[t.Name] {
				dec := ls.eligibilityForTaskLocked(&cand, t)
				if err := checkDec(dec, RoleWorker, fmt.Sprintf("task %q", t.Name)); err != nil {
					return dec, err
				}
				lastDec = dec
			}
			checked = true
		}
	}
	if !checked {
		if isReview || mem.Role == RoleVerifier {
			dec := ls.reviewEligibilityLocked(&cand, nil)
			if err := checkDec(dec, RoleVerifier, ""); err != nil {
				return dec, err
			}
			lastDec = dec
		} else {
			dec := ls.eligibilityForTaskLocked(&cand, nil)
			if err := checkDec(dec, mem.Role, ""); err != nil {
				return dec, err
			}
			lastDec = dec
		}
	}
	return lastDec, nil
}

func (ls *liveSwarm) memberCursorGuardLocked(mem *MemberRecord, taskName string, isReview bool) lifecycle.MemberCursorGuard {
	wantSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	dec, err := ls.checkMemberExecutionEligibilityLocked(mem, taskName, isReview)
	if err != nil {
		return lifecycle.MemberCursorGuard{
			PolicySHA:         dec.PolicySHA,
			ExpectedPolicySHA: wantSHA,
			Code:              dec.Code,
			Reason:            err.Error(),
			Allowed:           false,
		}
	}
	return lifecycle.MemberCursorGuard{
		PolicySHA:         dec.PolicySHA,
		ExpectedPolicySHA: wantSHA,
		Code:              dec.Code,
		Reason:            dec.Reason,
		Allowed:           dec.Allowed,
	}
}

func (ls *liveSwarm) filterModelsForMemberLocked(models []lsclient.ModelInfo, mem *MemberRecord, taskName string, isReview bool) []lsclient.ModelInfo {
	out := make([]lsclient.ModelInfo, 0, len(models))
	if ls == nil || mem == nil {
		return out
	}
	prof := currentCompiledProfile()
	for _, mod := range models {
		if mod.Disabled || strings.TrimSpace(mod.ModelEnum) == "" {
			continue
		}
		alias := prof.canonicalAliasForEnum(mod.ModelEnum)
		if _, err := ls.checkMemberExecutionEligibilityLocked(mem, taskName, isReview, mod.ModelEnum, mod.Label, nonEmpty(alias, mod.ModelEnum)); err != nil {
			continue
		}
		out = append(out, mod)
	}
	return out
}

func (m *Manager) buildTaperEligibilityPredicate(ls *liveSwarm, memberName, taskName string, isReview bool) func(enum, label, alias string) bool {
	if ls == nil {
		return func(string, string, string) bool { return false }
	}
	return func(enum, label, alias string) bool {
		// Caller MUST NOT hold ls.mu.
		ls.mu.RLock()
		defer ls.mu.RUnlock()
		if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
			return false
		}
		mem := ls.aggregate.Member(memberName)
		_, err := ls.checkMemberExecutionEligibilityLocked(mem, taskName, isReview, enum, label, alias)
		return err == nil
	}
}

// verifyWakeTargetEligibility refreshes child lineage off-lock, re-checks the
// live member's current model against fari/model-eligibility/v1 (and optional
// snapshot policySHA), and returns the fresh modelEnum (never a stale snapshot).
func (m *Manager) verifyWakeTargetEligibility(swarmID, memberName, convID, expectedPolicySHA string, taskNames []string, reviewNames []string) (freshModel string, ok bool) {
	if m == nil {
		return "", false
	}
	if expectedPolicySHA != "" && strings.TrimSpace(expectedPolicySHA) != strings.TrimSpace(modelguide.EligibilityPolicySHA()) {
		return "", false
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || ls == nil || !ls.active.Load() {
		return "", false
	}
	m.refreshChildEligibilitySnapshot(ls)
	if m.rlockHydrated(ls) != nil {
		return "", false
	}
	defer ls.mu.RUnlock()
	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
		return "", false
	}
	mem := ls.aggregate.Member(memberName)
	if mem == nil || mem.State == MemberStateKilled {
		return "", false
	}
	if convID != "" && mem.ConversationID != convID {
		return "", false
	}
	if _, err := ls.checkMemberExecutionEligibilityLocked(mem, "", mem.Role == RoleVerifier); err != nil {
		return "", false
	}
	for _, tn := range taskNames {
		if _, err := ls.checkMemberExecutionEligibilityLocked(mem, tn, false); err != nil {
			return "", false
		}
	}
	for _, rn := range reviewNames {
		if _, err := ls.checkMemberExecutionEligibilityLocked(mem, rn, true); err != nil {
			return "", false
		}
	}
	return mem.ModelEnum, true
}

func (m *Manager) filterEligibleWakeRequests(ls *liveSwarm, wakes []wakeRequest) []wakeRequest {
	if m == nil || len(wakes) == 0 {
		return nil
	}
	if ls != nil {
		m.refreshChildEligibilitySnapshot(ls)
	}
	out := make([]wakeRequest, 0, len(wakes))
	for _, wk := range wakes {
		var tasks []string
		if wk.taskName != "" {
			tasks = []string{wk.taskName}
		}
		freshModel, ok := m.verifyWakeTargetEligibility(wk.swarmID, wk.memberName, wk.convID, "", tasks, nil)
		if !ok {
			continue
		}
		wk.modelEnum = freshModel
		out = append(out, wk)
	}
	return out
}
