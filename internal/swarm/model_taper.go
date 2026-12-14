package swarm

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// TaperModeAB enables deterministic A/B active treatment splits alongside
	// TaperModeOff, TaperModeShadow, and TaperModeActive.
	TaperModeAB = "ab"

	// DefaultTaperExperimentID identifies the dynamic tapering ledger cohort.
	DefaultTaperExperimentID = "dynamic-model-taper-v1"
	taperActionStart         = "taper_start"

	defaultSafeStepGraceTimeout       = 5 * time.Second
	defaultSafeStepPollInterval       = 150 * time.Millisecond
	defaultTaperWaitIdleTimeout       = 4 * time.Second
	defaultTaperActionRPCTimeout      = 3 * time.Second
	defaultRemoteProgressFreshTTL     = 45 * time.Second
	defaultRemoteTaperRPCTimeout      = 10 * time.Second
	defaultDDPMinPrior                = -2
	defaultDDPMaxPrior                = 2
	defaultGraphSplitMinOwnedPaths    = 4
	defaultGraphSplitMinRecentErrors  = 2
	defaultGraphSplitMinStillHardRuns = 2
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

type remoteMemberKey struct {
	swarmID    string
	memberName string
}

// RemoteTaskProgressSnapshot carries a decoupled live execution progress and
// split token-usage snapshot reported by a remote Comlink worker host.
// Pointer-containing fields precede the scalar tail to keep GC ptrdata minimal.
type RemoteTaskProgressSnapshot struct {
	SwarmID          string                        `json:"swarm_id"`
	MemberName       string                        `json:"member_name"`
	TaskName         string                        `json:"task_name,omitempty"`
	ConvID           string                        `json:"conv_id,omitempty"`
	Peer             string                        `json:"peer,omitempty"`
	Status           string                        `json:"status,omitempty"`
	CurrentModelEnum string                        `json:"current_model_enum,omitempty"`
	LastReplyExcerpt string                        `json:"last_reply_excerpt,omitempty"`
	LastError        string                        `json:"last_error,omitempty"`
	RecentTools      []string                      `json:"recent_tools,omitempty"`
	RecentSteps      []lsclient.SessionStepSummary `json:"recent_steps,omitempty"`
	Usage            *lsclient.TokenUsage          `json:"usage,omitempty"`
	ObservedAt       time.Time                     `json:"observed_at,omitempty"`
	ReceivedAt       time.Time                     `json:"received_at,omitempty"`

	// Pointer-free scalar tail.
	Generation         uint64 `json:"generation,omitempty"`
	StepCount          int    `json:"step_count,omitempty"`
	ReadSteps          int    `json:"read_steps,omitempty"`
	EditSteps          int    `json:"edit_steps,omitempty"`
	CommandSteps       int    `json:"command_steps,omitempty"`
	MCPSteps           int    `json:"mcp_steps,omitempty"`
	ErrorSteps         int    `json:"error_steps,omitempty"`
	RecentErrors       int    `json:"recent_errors,omitempty"`
	WaitingStepCount   int    `json:"waiting_step_count,omitempty"`
	ActiveMutatingTool bool   `json:"active_mutating_tool,omitempty"`
	ReportingWork      bool   `json:"reporting_work,omitempty"`
	ContractToolCalled bool   `json:"contract_tool_called,omitempty"`
	Killed             bool   `json:"killed,omitempty"`
}

// RemoteMidTaskTaperRequest carries a parent-initiated mid-task model/thinking
// switch command for an active remote Comlink worker.
// Pointer-containing fields precede the scalar tail to keep GC ptrdata minimal.
type RemoteMidTaskTaperRequest struct {
	SwarmID          string `json:"swarm_id"`
	Peer             string `json:"peer,omitempty"`
	MemberName       string `json:"member_name"`
	TaskName         string `json:"task_name"`
	ConvID           string `json:"conv_id,omitempty"`
	Action           string `json:"action"`
	FromModelEnum    string `json:"from_model_enum,omitempty"`
	FromModelLabel   string `json:"from_model_label,omitempty"`
	TargetModelEnum  string `json:"target_model_enum"`
	TargetModelAlias string `json:"target_model_alias,omitempty"`
	TargetModelLabel string `json:"target_model_label,omitempty"`
	Category         string `json:"category,omitempty"`
	CheckpointGroup  string `json:"checkpoint_group,omitempty"`
	DecisionID       string `json:"decision_id,omitempty"`
	Reason           string `json:"reason,omitempty"`
	ClientMessageID  string `json:"client_message_id,omitempty"`

	// Pointer-free scalar tail.
	Generation   uint64  `json:"generation"`
	Confidence   float64 `json:"confidence,omitempty"`
	SafeStepGate bool    `json:"safe_step_gate,omitempty"`
}

// RemoteMidTaskTaperResult reports the outcome of a parent-driven remote
// Comlink mid-task taper switch. Parent commits MemberRecord and TaperSwitchEvent
// ONLY when Applied == true (fail-open otherwise).
// Pointer-containing fields precede the scalar tail to keep GC ptrdata minimal.
type RemoteMidTaskTaperResult struct {
	Reason           string               `json:"reason,omitempty"`
	ActualModelEnum  string               `json:"actual_model_enum,omitempty"`
	ActualModelLabel string               `json:"actual_model_label,omitempty"`
	Usage            *lsclient.TokenUsage `json:"usage,omitempty"`

	// Pointer-free scalar tail.
	InterruptOverheadMs int64  `json:"interrupt_overhead_ms,omitempty"`
	StepCount           uint32 `json:"step_count,omitempty"`
	Applied             bool   `json:"applied"`
}

// RemoteMidTaskTaperFunc dispatches a parent-driven mid-task taper switch to a
// remote Comlink peer. Nil, error, or Applied==false fails open safely.
type RemoteMidTaskTaperFunc func(ctx context.Context, req RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error)

type remoteProgressState struct {
	snap RemoteTaskProgressSnapshot

	// Pointer-free scalar tail.
	usage    lsclient.TokenUsage
	hasUsage bool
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
	TaperDecisionIDs    []taperDecisionRecord
	ExtraStartDecisions []taperStartDecisionRecord
	Switches            []decisions.TaperSwitchEvent
	StartedAt           time.Time
	CompletedAt         time.Time
	LastCheckAt         time.Time
	LastSwitchAt        time.Time

	// Pointer-free scalar tail.
	LastAccountedUsage   lsclient.TokenUsage
	TaskUsage            lsclient.TokenUsage
	Generation           uint64
	InitialDifficulty    float64
	CostEstimateUSD      float64
	InterruptOverheadMs  int64
	HeavyModelCalls      int
	LightModelCalls      int
	TotalModelCalls      int
	ShadowSwitchCount    int
	EscalationCount      int
	DissentCount         int
	MaxCostTierRank      int
	GraphDifficultyPrior int
	LastCheckCalls       int
	SwitchesThisGen      int
	StillHardChurn       int
	LastCheckStep        uint32
	ReadOnly             bool
	ContractPosted       bool
	Reported             bool
	Finalized            bool
	StartSwitched        bool
	IsRemote             bool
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
	Target           TaperRungDecision
	EvaluatedAt      time.Time
	AppliedAt        time.Time

	// Pointer-free scalar tail.
	TaskGen           uint64
	InitialDifficulty float64
	StartConfidence   float64
	ShouldSwitch      bool
	Applied           bool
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
	remoteMidTaskTaperFn RemoteMidTaskTaperFunc

	// Pointer-free scalar / synchronization tail.
	mu                   sync.Mutex
	wg                   sync.WaitGroup
	safeStepGraceTimeout time.Duration
	safeStepPollInterval time.Duration
	waitIdleTimeout      time.Duration
	actionRPCTimeout     time.Duration
	remoteProgressTTL    time.Duration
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
		safeStepGraceTimeout: defaultSafeStepGraceTimeout,
		safeStepPollInterval: defaultSafeStepPollInterval,
		waitIdleTimeout:      defaultTaperWaitIdleTimeout,
		actionRPCTimeout:     defaultTaperActionRPCTimeout,
		remoteProgressTTL:    defaultRemoteProgressFreshTTL,
	}
	pol := normalizeControllerPolicy(DynamicModelPolicyFromEnv())
	c.policyPtr.Store(&pol)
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
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case TaperModeShadow, TaperModeAB, TaperModeActive:
		return true
	default:
		return false
	}
}

func isTaperActuatingMode(mode string) bool {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case TaperModeAB, TaperModeActive:
		return true
	default:
		return false
	}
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
	if ls != nil && ls.aggregate.Hydrated() {
		if pol := ls.aggregate.DynamicModelPolicy(); pol != nil {
			return normalizeControllerPolicy(*pol)
		}
	}
	return c.policy()
}

// SetDynamicModelPolicy sets (or resets to env defaults when nil) the Manager's
// dynamic model & thinking-level tapering policy.
func (m *Manager) SetDynamicModelPolicy(p *DynamicModelPolicy) {
	if m == nil || m.dynamicModel == nil {
		return
	}
	if p == nil {
		pol := normalizeControllerPolicy(DynamicModelPolicyFromEnv())
		m.dynamicModel.policyPtr.Store(&pol)
		return
	}
	pol := normalizeControllerPolicy(*p)
	m.dynamicModel.policyPtr.Store(&pol)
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

// RecordRemoteTaskProgress caches the latest live execution progress and split
// lsclient.TokenUsage snapshot reported for a remote Comlink worker so parent-driven
// mid-task tapering and real split-token CostEstimateUSD accounting can operate
// without importing internal/comlinkbridge.
func (m *Manager) RecordRemoteTaskProgress(snap RemoteTaskProgressSnapshot) {
	if m == nil || m.dynamicModel == nil {
		return
	}
	m.dynamicModel.recordRemoteTaskProgress(snap)
}

// SetRemoteMidTaskTaperFunc installs (or clears when nil) the decoupled callback
// used by parent-driven mid-task tapering to actuate safe-step switches on remote
// Comlink workers.
func (m *Manager) SetRemoteMidTaskTaperFunc(fn RemoteMidTaskTaperFunc) {
	if m == nil || m.dynamicModel == nil {
		return
	}
	m.dynamicModel.setRemoteMidTaskTaperFunc(fn)
}

func hasAnyTokenUsage(u lsclient.TokenUsage) bool {
	return u.InputTokens > 0 || u.OutputTokens > 0 || u.CacheReadTokens > 0 ||
		u.CacheWriteTokens > 0 || u.ThinkingTokens > 0 || u.ModelCalls > 0
}

func cloneRemoteTaskProgressSnapshot(snap RemoteTaskProgressSnapshot) RemoteTaskProgressSnapshot {
	out := snap
	if snap.Usage != nil {
		u := *snap.Usage
		out.Usage = &u
	}
	out.RecentTools = slices.Clone(snap.RecentTools)
	out.RecentSteps = slices.Clone(snap.RecentSteps)
	return out
}

func (c *dynamicModelController) setRemoteMidTaskTaperFunc(fn RemoteMidTaskTaperFunc) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.remoteMidTaskTaperFn = fn
	c.mu.Unlock()
}

func (c *dynamicModelController) remoteMidTaskTaperFunc() RemoteMidTaskTaperFunc {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	fn := c.remoteMidTaskTaperFn
	c.mu.Unlock()
	return fn
}

func (c *dynamicModelController) recordRemoteTaskProgress(snap RemoteTaskProgressSnapshot) {
	if c == nil || c.closed.Load() {
		return
	}
	swarmID := strings.TrimSpace(snap.SwarmID)
	normMem := normalizeMemberName(snap.MemberName)
	if swarmID == "" || normMem == "" {
		return
	}
	cp := cloneRemoteTaskProgressSnapshot(snap)
	cp.SwarmID = swarmID
	cp.MemberName = normMem
	cp.TaskName = strings.TrimSpace(cp.TaskName)
	cp.ConvID = strings.TrimSpace(cp.ConvID)
	cp.Peer = strings.TrimSpace(cp.Peer)
	if c.mgr != nil {
		if ls, err := c.mgr.getLiveShallow(swarmID); err == nil && ls != nil {
			ls.mu.RLock()
			if mem := ls.aggregate.Member(normMem); mem != nil && isComlinkMember(mem) && strings.TrimSpace(mem.ConversationID) != "" {
				// Normalize remote cascade UUIDs onto the parent's canonical comlink:*
				// MemberRecord.ConversationID so RecordRemoteTokenUsage, activity touches,
				// and latestRemoteUsage all agree on the same key.
				cp.ConvID = strings.TrimSpace(mem.ConversationID)
			}
			ls.mu.RUnlock()
		}
	}

	now := c.nowUTC()
	if cp.ReceivedAt.IsZero() {
		cp.ReceivedAt = now
	}
	if cp.ObservedAt.IsZero() {
		cp.ObservedAt = cp.ReceivedAt
	}

	key := remoteMemberKey{swarmID: swarmID, memberName: normMem}
	var (
		prevStep    int
		mergedUsage lsclient.TokenUsage
		hasUsage    bool
		convID      string
	)
	c.mu.Lock()
	if c.remoteProgress == nil {
		c.remoteProgress = make(map[remoteMemberKey]*remoteProgressState)
	}
	prev := c.remoteProgress[key]
	sameRun := prev != nil &&
		(cp.ConvID == "" || prev.snap.ConvID == "" || cp.ConvID == prev.snap.ConvID) &&
		(cp.TaskName == "" || prev.snap.TaskName == "" || sanitizeName(cp.TaskName) == sanitizeName(prev.snap.TaskName)) &&
		(cp.Generation == 0 || prev.snap.Generation == 0 || cp.Generation == prev.snap.Generation)
	if sameRun {
		prevStep = prev.snap.StepCount
		if cp.ConvID == "" {
			cp.ConvID = prev.snap.ConvID
		}
		if cp.TaskName == "" {
			cp.TaskName = prev.snap.TaskName
		}
		if cp.Generation == 0 {
			cp.Generation = prev.snap.Generation
		}
		if cp.Peer == "" {
			cp.Peer = prev.snap.Peer
		}
		// Usage-only final updates (e.g. OpWorkReport UsageDetail) carry no step/status
		// metadata; preserve the previous run's monotonic execution snapshot.
		if cp.StepCount == 0 && prev.snap.StepCount > 0 && cp.Status == "" && !cp.Killed {
			cp.Status = prev.snap.Status
			if cp.CurrentModelEnum == "" {
				cp.CurrentModelEnum = prev.snap.CurrentModelEnum
			}
			if cp.LastReplyExcerpt == "" {
				cp.LastReplyExcerpt = prev.snap.LastReplyExcerpt
			}
			if cp.LastError == "" {
				cp.LastError = prev.snap.LastError
			}
			if len(cp.RecentTools) == 0 {
				cp.RecentTools = slices.Clone(prev.snap.RecentTools)
			}
			if len(cp.RecentSteps) == 0 {
				cp.RecentSteps = slices.Clone(prev.snap.RecentSteps)
			}
			cp.StepCount = prev.snap.StepCount
			cp.ReadSteps = prev.snap.ReadSteps
			cp.EditSteps = prev.snap.EditSteps
			cp.CommandSteps = prev.snap.CommandSteps
			cp.MCPSteps = prev.snap.MCPSteps
			cp.ErrorSteps = prev.snap.ErrorSteps
			cp.RecentErrors = prev.snap.RecentErrors
			cp.WaitingStepCount = prev.snap.WaitingStepCount
			cp.ActiveMutatingTool = prev.snap.ActiveMutatingTool
			cp.ReportingWork = prev.snap.ReportingWork
			cp.ContractToolCalled = prev.snap.ContractToolCalled
		}
	}
	if cp.Usage != nil {
		if sameRun && prev.hasUsage {
			mergedUsage = clampMonotonicTokenUsage(*cp.Usage, prev.usage)
		} else {
			mergedUsage = *cp.Usage
		}
		hasUsage = hasAnyTokenUsage(mergedUsage)
	} else if sameRun && prev.hasUsage {
		mergedUsage = prev.usage
		hasUsage = true
	}
	if hasUsage {
		uCopy := mergedUsage
		cp.Usage = &uCopy
	}
	convID = cp.ConvID
	c.remoteProgress[key] = &remoteProgressState{
		snap:     cp,
		usage:    mergedUsage,
		hasUsage: hasUsage,
	}
	c.mu.Unlock()

	if c.mgr != nil && convID != "" {
		if hasUsage {
			totalTok := mergedUsage.InputTokens + mergedUsage.OutputTokens + mergedUsage.CacheReadTokens
			if totalTok > 0 {
				c.mgr.RecordRemoteTokenUsage(swarmID, convID, uint64(totalTok))
			}
		}
		if !cp.Killed && cp.StepCount > prevStep {
			c.mgr.touchMemberActivityAtomic(swarmID, normMem, convID, now)
			c.mgr.touchSubtreeActivity(swarmID, now)
		}
	}
}

func (c *dynamicModelController) isRemoteProgressFresh(snap RemoteTaskProgressSnapshot, now time.Time) bool {
	if c == nil {
		return false
	}
	ttl := c.remoteProgressTTL
	if ttl <= 0 {
		ttl = defaultRemoteProgressFreshTTL
	}
	ref := snap.ObservedAt
	if ref.IsZero() || (!snap.ReceivedAt.IsZero() && snap.ReceivedAt.Before(ref)) {
		ref = snap.ReceivedAt
	}
	if ref.IsZero() {
		return false
	}
	if now.IsZero() {
		now = c.nowUTC()
	}
	return now.Sub(ref) <= ttl
}

func remoteProgressRunnableForTaper(snap RemoteTaskProgressSnapshot) bool {
	if snap.Killed || snap.ReportingWork || snap.WaitingStepCount > 0 {
		return false
	}
	if st := strings.ToUpper(strings.TrimSpace(snap.Status)); st != "" && !strings.Contains(st, "RUNNING") {
		return false
	}
	return true
}

func (c *dynamicModelController) latestFreshRemoteProgress(swarmID, memberName string) (RemoteTaskProgressSnapshot, bool) {
	return c.latestFreshRemoteProgressForTask(swarmID, memberName, "", 0)
}

func (c *dynamicModelController) latestFreshRemoteProgressForTask(swarmID, memberName, taskName string, gen uint64) (RemoteTaskProgressSnapshot, bool) {
	if c == nil {
		return RemoteTaskProgressSnapshot{}, false
	}
	normSwarm := strings.TrimSpace(swarmID)
	normMem := normalizeMemberName(memberName)
	if normSwarm == "" || normMem == "" {
		return RemoteTaskProgressSnapshot{}, false
	}
	now := c.nowUTC()
	c.mu.Lock()
	st := c.remoteProgress[remoteMemberKey{swarmID: normSwarm, memberName: normMem}]
	var snap RemoteTaskProgressSnapshot
	found := false
	if st != nil {
		snap = cloneRemoteTaskProgressSnapshot(st.snap)
		found = true
	}
	c.mu.Unlock()
	if !found || !c.isRemoteProgressFresh(snap, now) {
		return RemoteTaskProgressSnapshot{}, false
	}
	if taskName != "" && snap.TaskName != "" && sanitizeName(snap.TaskName) != sanitizeName(taskName) {
		return RemoteTaskProgressSnapshot{}, false
	}
	if gen > 0 && snap.Generation > 0 && snap.Generation != gen {
		return RemoteTaskProgressSnapshot{}, false
	}
	return snap, true
}

func (c *dynamicModelController) hasFreshRemoteProgress(swarmID, memberName string) bool {
	snap, ok := c.latestFreshRemoteProgress(swarmID, memberName)
	return ok && remoteProgressRunnableForTaper(snap)
}

func (c *dynamicModelController) latestRemoteUsage(swarmID, memberName, convID, taskName string, gen uint64) (lsclient.TokenUsage, bool) {
	if c == nil {
		return lsclient.TokenUsage{}, false
	}
	normSwarm := strings.TrimSpace(swarmID)
	normMem := normalizeMemberName(memberName)
	if normSwarm == "" || normMem == "" {
		return lsclient.TokenUsage{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.remoteProgress[remoteMemberKey{swarmID: normSwarm, memberName: normMem}]
	if st == nil || !st.hasUsage {
		return lsclient.TokenUsage{}, false
	}
	if convID != "" && st.snap.ConvID != "" && st.snap.ConvID != convID {
		return lsclient.TokenUsage{}, false
	}
	if taskName != "" && st.snap.TaskName != "" && sanitizeName(st.snap.TaskName) != sanitizeName(taskName) {
		return lsclient.TokenUsage{}, false
	}
	if gen > 0 && st.snap.Generation > 0 && st.snap.Generation != gen {
		return lsclient.TokenUsage{}, false
	}
	return st.usage, true
}

func (c *dynamicModelController) isParentMidTaskComlinkEnabled(swarmID string) bool {
	if c == nil {
		return false
	}
	if c.mgr != nil && strings.TrimSpace(swarmID) != "" {
		if ls, err := c.mgr.getLiveShallow(swarmID); err == nil && ls != nil {
			ls.mu.RLock()
			pol := c.effectivePolicyLocked(ls)
			ls.mu.RUnlock()
			return pol.ParentMidTaskComlinkEnabled
		}
	}
	return c.policy().ParentMidTaskComlinkEnabled
}

func remoteProgressToSessionState(snap RemoteTaskProgressSnapshot, fallbackConvID string) *lsclient.SessionState {
	ss := &lsclient.SessionState{
		CascadeID:          nonEmpty(snap.ConvID, fallbackConvID),
		Status:             nonEmpty(snap.Status, "CASCADE_RUN_STATUS_RUNNING"),
		LastReplyExcerpt:   snap.LastReplyExcerpt,
		LastError:          snap.LastError,
		StepCount:          snap.StepCount,
		ReadSteps:          snap.ReadSteps,
		EditSteps:          snap.EditSteps,
		CommandSteps:       snap.CommandSteps,
		MCPSteps:           snap.MCPSteps,
		ErrorSteps:         snap.ErrorSteps,
		RecentErrors:       snap.RecentErrors,
		WaitingStepCount:   snap.WaitingStepCount,
		ActiveMutatingTool: snap.ActiveMutatingTool,
		ReportingWork:      snap.ReportingWork,
		ContractToolCalled: snap.ContractToolCalled,
	}
	if snap.Usage != nil {
		u := *snap.Usage
		ss.Usage = &u
	}
	if len(snap.RecentSteps) > 0 {
		ss.RecentSteps = slices.Clone(snap.RecentSteps)
	} else if len(snap.RecentTools) > 0 {
		steps := make([]lsclient.SessionStepSummary, 0, len(snap.RecentTools))
		for i, tool := range snap.RecentTools {
			steps = append(steps, lsclient.SessionStepSummary{ToolName: tool, StepIndex: i})
		}
		ss.RecentSteps = steps
	}
	return ss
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
	key := watchdogActiveTaskKey(swarmID, taskName, gen, assignee)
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
	return mem != nil && mem.ExplicitModelPin && !mem.AllowSpillover
}

// isMemberProtectedFromStartTaper gates task-start routing and taper trial recording.
// Remote Comlink workers are eligible (routing updates MemberRecord prior to remote
// task_dispatch without needing local LS session state); coordinators, verifiers,
// and zero-token/exec members remain unconditionally excluded.
func isMemberProtectedFromStartTaper(mem *MemberRecord) bool {
	if mem == nil || mem.State == MemberStateKilled {
		return true
	}
	if mem.Name == RoleCoordinator || mem.Role == RoleCoordinator || mem.Role == RoleVerifier || UsesVerifierReserve(mem.QuotaClass, mem.Role) {
		return true
	}
	if mem.Transport == TransportExec ||
		EffectiveQuotaClass(mem.QuotaClass, mem.Role) == QuotaClassZeroToken ||
		activeconv.IsExecConvID(mem.ConversationID) {
		return true
	}
	return false
}

func isComlinkMember(mem *MemberRecord) bool {
	return mem != nil && (mem.Transport == TransportComlink || isComlinkConvID(mem.ConversationID))
}

// isMemberProtectedFromTaper excludes coordinators, verifiers, and zero-token/exec
// members from mid-task tapering, and excludes remote Comlink workers whenever
// pol.ParentMidTaskComlinkEnabled is false.
func isMemberProtectedFromTaper(mem *MemberRecord, pol DynamicModelPolicy) bool {
	if isMemberProtectedFromStartTaper(mem) {
		return true
	}
	if isComlinkMember(mem) {
		return !pol.ParentMidTaskComlinkEnabled
	}
	return false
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

func strategyForCategory(cat string) string {
	switch cat {
	case ModelExpCategoryThinkingEffort:
		return "thinking_only"
	case ModelExpCategoryModelTier:
		return "model_tier"
	default:
		return "auto"
	}
}

func baselineStartProfileForModel(cat, cpGroup, enum, label, requested string) string {
	prof := currentCompiledProfile()
	ce, _, isLite := resolveTaperModelIdentityWithProfile(prof, label, enum, requested)
	if ce == "" {
		ce = strings.ToUpper(strings.TrimSpace(enum))
	}
	if cat == ModelExpCategoryModelTier {
		liteEnum, _, _ := prof.defaultLiteSpec()
		if isLite || (liteEnum != "" && strings.EqualFold(ce, liteEnum)) {
			return "lite_mechanical"
		}
		if len(prof.nextModelTierEnums) > 0 && strings.EqualFold(ce, prof.nextModelTierEnums[len(prof.nextModelTierEnums)-1]) {
			return "fast_standard"
		}
		return "frontier_heavy"
	}
	if cat == ModelExpCategoryThinkingEffort {
		rungs := prof.thinkingEffortLadders[cpGroup]
		idx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, ce) })
		switch {
		case idx == 0:
			return "frontier_heavy"
		case idx == len(rungs)-1 && idx >= 0:
			return "lite_mechanical"
		case idx == 1 && len(rungs) == 4:
			return "reasoning_high"
		case idx == 1 && len(rungs) > 4:
			return "frontier_heavy"
		case idx == 2 && len(rungs) > 4:
			return "reasoning_high"
		case idx >= 0:
			return "fast_standard"
		}
	}
	switch InferModelCostRank(label, enum, requested) {
	case 4:
		return "frontier_heavy"
	case 3:
		return "reasoning_high"
	case 1:
		return "lite_mechanical"
	default:
		return "fast_standard"
	}
}

func selectStartProfileRung(
	req TaperRungRequest,
	cat, cpGroup, profile string,
	noTaperDown bool,
	floorRank, curRank int,
) (TaperRungDecision, bool) {
	models, eval, hasCatalog, foreign := taperCatalogAndEval(req)
	if foreign {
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
		if curIdx < 0 {
			return TaperRungDecision{}, false
		}
		targetIdx := curIdx
		switch profile {
		case "frontier_heavy":
			targetIdx = 0
		case "reasoning_high":
			if len(rungs) >= 5 {
				targetIdx = 2
			} else {
				targetIdx = 1
			}
		case "fast_standard":
			if len(rungs) >= 5 {
				targetIdx = 3
			} else {
				targetIdx = min(2, len(rungs)-1)
			}
		case "lite_mechanical":
			targetIdx = len(rungs) - 1
		default:
			return TaperRungDecision{}, false
		}
		// Mesh Bug #3 / AnnealBlockedGen: higher index is lower thinking effort -> forbidden.
		if noTaperDown && targetIdx > curIdx {
			targetIdx = curIdx
		}
		if targetIdx == curIdx {
			return TaperRungDecision{}, false
		}
		// Build ordered candidate indices starting at targetIdx, walking toward safety.
		var order []int
		if targetIdx > curIdx {
			for i := targetIdx; i < len(rungs); i++ {
				order = append(order, i)
			}
			for i := targetIdx - 1; i >= 0; i-- {
				if noTaperDown && i > curIdx {
					continue
				}
				order = append(order, i)
			}
		} else {
			for i := targetIdx; i < len(rungs); i++ {
				if noTaperDown && i > curIdx {
					continue
				}
				order = append(order, i)
			}
		}
		for _, idx := range order {
			if idx == curIdx {
				return TaperRungDecision{}, false
			}
			if dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, rungs[idx], false, ModelExpCategoryThinkingEffort, "task_start_router:"+profile); ok {
				if floorRank > 0 && dec.CostRank < floorRank && dec.CostRank < curRank {
					continue
				}
				return dec, true
			}
		}
		return TaperRungDecision{}, false

	case ModelExpCategoryModelTier:
		nextEnums := prof.nextModelTierEnums
		if len(nextEnums) == 0 {
			return TaperRungDecision{}, false
		}
		allowLite := req.ReadOnly || req.AllowLiteTail
		curIdx := slices.IndexFunc(nextEnums, func(e string) bool { return strings.EqualFold(e, curEnum) })
		if curIdx < 0 {
			if curIsLite && allowLite {
				curIdx = len(nextEnums)
			} else {
				return TaperRungDecision{}, false
			}
		}

		// Candidate sequence in strictly isolated Next-role tier order: 0=top, len-1=standard, len+=lite tail.
		type tierCand struct {
			enum   string
			tierIx int
			isLite bool
		}
		var candidates []tierCand
		addStd := func(ix int) {
			if ix >= 0 && ix < len(nextEnums) {
				candidates = append(candidates, tierCand{enum: nextEnums[ix], tierIx: ix, isLite: false})
			}
		}
		addLite := func() {
			if !allowLite {
				return
			}
			for _, le := range orderedLiteTailCandidates(prof, models) {
				candidates = append(candidates, tierCand{enum: le, tierIx: len(nextEnums), isLite: true})
			}
		}
		lowStdIdx := len(nextEnums) - 1
		switch profile {
		case "frontier_heavy", "reasoning_high":
			for i := 0; i < len(nextEnums); i++ {
				addStd(i)
			}
		case "fast_standard":
			for i := lowStdIdx; i >= 0; i-- {
				addStd(i)
			}
		case "lite_mechanical":
			addLite()
			addStd(lowStdIdx)
		default:
			return TaperRungDecision{}, false
		}

		for _, cnd := range candidates {
			if noTaperDown && cnd.tierIx > curIdx {
				continue
			}
			if strings.EqualFold(cnd.enum, curEnum) {
				return TaperRungDecision{}, false
			}
			if dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, cnd.enum, cnd.isLite, ModelExpCategoryModelTier, "task_start_router:"+profile); ok {
				if floorRank > 0 && dec.CostRank < floorRank && dec.CostRank < curRank {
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
	if st == nil || len(st.Tasks) == 0 {
		return 1, 1, 0, true, 0, 0
	}
	n := len(st.TaskOrder)
	if n == 0 {
		return 1, 1, 0, true, 0, 0
	}
	idxByName := make(map[string]int, n*2)
	names := make([]string, 0, n)
	for _, tn := range st.TaskOrder {
		t := st.Tasks[tn]
		if t == nil {
			continue
		}
		idx := len(names)
		names = append(names, tn)
		idxByName[tn] = idx
		if t.Name != "" {
			idxByName[t.Name] = idx
		}
	}
	m := len(names)
	targetIdx, ok := idxByName[sanitizeName(targetTask)]
	if !ok {
		targetIdx, ok = idxByName[targetTask]
	}
	if !ok {
		return 1, 1, 0, false, 0, 0
	}
	adj := make([][]int, m)
	inDeg := make([]int, m)
	for vIdx, tn := range names {
		rec := st.Tasks[tn]
		if rec == nil {
			continue
		}
		seen := make(map[int]struct{}, len(rec.PendingDeps))
		for _, dep := range rec.PendingDeps {
			upRaw := nonEmpty(dep.TaskName, dep.Input)
			uIdx, found := idxByName[sanitizeName(upRaw)]
			if !found {
				uIdx, found = idxByName[upRaw]
			}
			if !found || uIdx == vIdx {
				continue
			}
			if _, dup := seen[uIdx]; dup {
				continue
			}
			seen[uIdx] = struct{}{}
			adj[uIdx] = append(adj[uIdx], vIdx)
			inDeg[vIdx]++
		}
	}

	// Kahn topological order for longest-prefix depth and longest-suffix critical path.
	remIn := slices.Clone(inDeg)
	var queue []int
	depthTo := make([]int, m)
	for i := 0; i < m; i++ {
		depthTo[i] = 1
		if remIn[i] == 0 {
			queue = append(queue, i)
		}
	}
	topo := make([]int, 0, m)
	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		topo = append(topo, u)
		for _, v := range adj[u] {
			if depthTo[u]+1 > depthTo[v] {
				depthTo[v] = depthTo[u] + 1
			}
			remIn[v]--
			if remIn[v] == 0 {
				queue = append(queue, v)
			}
		}
	}

	critAfter := make([]int, m)
	for i := len(topo) - 1; i >= 0; i-- {
		u := topo[i]
		for _, v := range adj[u] {
			if critAfter[v]+1 > critAfter[u] {
				critAfter[u] = critAfter[v] + 1
			}
		}
	}

	maxDepth = 1
	for i := 0; i < m; i++ {
		if total := depthTo[i] + critAfter[i]; total > maxDepth {
			maxDepth = total
		}
	}
	depth = depthTo[targetIdx]
	critRemain = critAfter[targetIdx]
	onCritPath = (depth + critRemain) == maxDepth
	fanOut = len(adj[targetIdx])

	visited := make([]bool, m)
	bfs := slices.Clone(adj[targetIdx])
	for _, nb := range bfs {
		visited[nb] = true
	}
	for len(bfs) > 0 {
		u := bfs[0]
		bfs = bfs[1:]
		transFanOut++
		for _, v := range adj[u] {
			if !visited[v] {
				visited[v] = true
				bfs = append(bfs, v)
			}
		}
	}
	return depth, maxDepth, critRemain, onCritPath, fanOut, transFanOut
}

func isStartEvalClaimableStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case TaskStatusUnclaimed, TaskStatusWaitingPaths:
		return true
	default:
		return false
	}
}

func (c *dynamicModelController) needsStartEvalLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) bool {
	if c == nil || c.mgr == nil || c.closed.Load() || ls == nil || !ls.aggregate.Hydrated() || rec == nil || mem == nil {
		return false
	}
	if c.mgr.JevRunner() == nil {
		return false
	}
	pol := c.effectivePolicyLocked(ls)
	if !isTaperEnabledMode(pol.Mode) || !pol.StartRoutingEnabled {
		return false
	}
	if isMemberProtectedFromStartTaper(mem) || isMemberHardPinnedFromTaper(mem) {
		return false
	}
	if !isStartEvalClaimableStatus(rec.Status) {
		return false
	}
	cat, _ := classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, rec.ReadOnly, pol.AllowLiteTail)
	return cat != ""
}

func (c *dynamicModelController) prepareClaimTask(ls *liveSwarm, caller string, req ClaimTaskRequest) {
	if c == nil || c.mgr == nil || c.closed.Load() || ls == nil {
		return
	}
	if c.mgr.JevRunner() == nil {
		return
	}
	ls.mu.RLock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		ls.mu.RUnlock()
		return
	}
	pol := c.effectivePolicyLocked(ls)
	if !isTaperEnabledMode(pol.Mode) {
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

func (c *dynamicModelController) syncUsageTrackerBaselineOffLock(ctx context.Context, convID string) {
	if c == nil || c.mgr == nil || c.mgr.usageTracker == nil || c.mgr.ls == nil || convID == "" ||
		c.mgr.JevRunner() == nil || isComlinkConvID(convID) || activeconv.IsExecConvID(convID) {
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
	if c.mgr.JevRunner() == nil {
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
	if !isTaperEnabledMode(pol.Mode) || !pol.StartRoutingEnabled {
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

// EvaluateTaskStart executes bounded synchronous task_start_router evaluation via
// Decisions EvaluateSync using DAG depth, critical-path, fan-out, upstream contracts,
// and autonomous kernel DDP GraphDifficultyPrior. It caches the prepared start decision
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
	runner := c.mgr.JevRunner()
	if runner == nil {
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
	if !isStartEvalClaimableStatus(rec.Status) {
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
	isRework = rec.Generation >= 2 ||
		(rec.Status == TaskStatusRejected && rec.Generation >= 1) ||
		(mem.AnnealBlockedGen > 0 && rec.Generation+1 <= mem.AnnealBlockedGen)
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
		if up := dagSnap.Tasks[sanitizeName(upName)]; up != nil {
			sum := truncateText(up.ReportSummary, 90)
			if sum != "" {
				depSummaries = append(depSummaries, fmt.Sprintf("%s(gen=%d,ddp=%+d): %s", up.Name, up.Generation, up.GraphDifficultyPrior, sum))
			} else {
				depSummaries = append(depSummaries, fmt.Sprintf("%s(status=%s,gen=%d,ddp=%+d)", up.Name, up.Status, up.Generation, up.GraphDifficultyPrior))
			}
		}
	}
	for _, cr := range rec.ContextRefs {
		if cr.BlackboardID != "" || cr.TaskName != "" || cr.Note != "" {
			ctxRefSummary = append(ctxRefSummary, strings.TrimSpace(fmt.Sprintf("%s:%s %s", nonEmpty(cr.BlackboardID, cr.TaskName), cr.Slot, truncateText(cr.Note, 60))))
		}
	}
	seededBB = ls.aggregate.SeededBlackboard()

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

	c.syncUsageTrackerBaselineOffLock(ctx, curConvID)

	if len(modelsSnap) == 0 && c.mgr.ls != nil {
		mCtx, mCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		if liveModels, mErr := c.mgr.ls.GetModels(mCtx); mErr == nil && len(liveModels) > 0 {
			modelsSnap = liveModels
			if c.mgr.bucketCtrl != nil {
				c.mgr.bucketCtrl.UpdateFromModels(liveModels)
			}
		}
		mCancel()
	}

	expID := DefaultTaperExperimentID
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

	spec := decisions.BuildTaskStartRouterPrompt(in)
	res, evalErr := runner.EvaluateSync(evalCtx, spec, decisions.ShadowMeta{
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
	if isTaperActuatingMode(pol.Mode) && arm == TaperArmTreatment && !(memExplicit && !memAllowSpill) {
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
			if floorRank <= 0 || dec.CostRank >= floorRank || dec.CostRank >= curRank {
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
	nextGen := rec.Generation + 1
	isRework := rec.Generation >= 2 ||
		(rec.Status == TaskStatusRejected && rec.Generation >= 1) ||
		(mem.AnnealBlockedGen > 0 && nextGen <= mem.AnnealBlockedGen)
	if isRework && newRank < curRank {
		return nil, nil, nil, 0, false
	}
	if floorRank := annealMinRank(rec.CostTier); floorRank > 0 && newRank < floorRank && newRank < curRank {
		return nil, nil, nil, 0, false
	}
	if isRework && cat == ModelExpCategoryThinkingEffort {
		rungs := currentCompiledProfile().thinkingEffortLadders[cpGroup]
		curIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, mem.ModelEnum) })
		tgtIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, prep.Target.Enum) })
		if curIdx >= 0 && tgtIdx > curIdx {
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
	if c == nil || c.mgr == nil || c.mgr.JevRunner() == nil || ls == nil || !ls.aggregate.Hydrated() || mem == nil {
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
		expID := DefaultTaperExperimentID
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

func minConfForStartSwitch(pol DynamicModelPolicy, cat string, isStepUp bool) float64 {
	if isStepUp {
		return pol.MinConfEscalate
	}
	if cat == ModelExpCategoryThinkingEffort {
		return pol.MinConfThinking
	}
	return pol.MinConfModel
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

func (c *dynamicModelController) onBlackboardPut(entry BlackboardEntry) {
	if c == nil || entry.SwarmID == "" {
		return
	}
	if entry.Kind != BlackboardKindContract && entry.Kind != BlackboardKindInterfaceReservation {
		return
	}
	ls, err := c.mgr.getLiveShallow(entry.SwarmID)
	if err != nil || ls == nil {
		return
	}
	author := normalizeMemberName(entry.Author)
	var affectedTasks []string
	ls.mu.RLock()
	if ls.aggregate.Hydrated() {
		tasks := ls.aggregate.Tasks()
		for _, tn := range ls.aggregate.TaskOrder() {
			t := tasks[tn]
			if t == nil {
				continue
			}
			if author != "" && t.Assignee == author && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
				affectedTasks = append(affectedTasks, t.Name)
				continue
			}
			if len(entry.Files) > 0 && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
				for _, ef := range entry.Files {
					if slices.Contains(t.OwnedPaths, ef) {
						affectedTasks = append(affectedTasks, t.Name)
						break
					}
				}
			}
		}
	}
	ls.mu.RUnlock()

	if len(affectedTasks) == 0 {
		return
	}
	c.mu.Lock()
	if c.taskContracts == nil {
		c.taskContracts = make(map[taperTaskKey]bool)
	}
	for _, tn := range affectedTasks {
		k := taperTaskKey{swarmID: entry.SwarmID, taskName: tn}
		c.taskContracts[k] = true
		if st := c.trials[k]; st != nil {
			st.ContractPosted = true
		}
	}
	c.mu.Unlock()
}

func (c *dynamicModelController) onTaskClaimedLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil || mem == nil {
		return
	}
	if c.mgr.JevRunner() == nil {
		return
	}
	pol := c.effectivePolicyLocked(ls)
	if !isTaperEnabledMode(pol.Mode) || isMemberProtectedFromStartTaper(mem) || isMemberHardPinnedFromTaper(mem) {
		return
	}
	cat, cpGroup := classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, rec.ReadOnly, pol.AllowLiteTail)
	if cat == "" {
		return
	}

	swarmID := ls.aggregate.SwarmID()
	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}
	now := c.nowUTC()

	curUsage, _, isRemote := c.currentMemberTokenUsageForTask(ls, mem, rec.Name, rec.Generation)

	c.mu.Lock()
	startKey := taperStartKey{swarmID: swarmID, taskName: rec.Name, memberName: mem.Name}
	prep := c.preparedStarts[startKey]
	for k := range c.preparedStarts {
		if k.swarmID == swarmID && k.taskName == rec.Name {
			delete(c.preparedStarts, k)
		}
	}
	existing := c.trials[key]
	expID := DefaultTaperExperimentID
	if existing != nil && !existing.Finalized && strings.TrimSpace(existing.ExperimentID) != "" {
		expID = existing.ExperimentID
	} else if prep != nil && strings.TrimSpace(prep.ExperimentID) != "" {
		expID = prep.ExperimentID
	}
	arm, _ := AssignExperimentArmForExperiment(expID, swarmID+":"+rec.Name, pol.TreatmentPct)
	if existing == nil || existing.Finalized {
		initEnum := nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
		existing = &taperTrialState{
			SwarmID:              swarmID,
			TaskName:             rec.Name,
			MemberName:           mem.Name,
			ConvID:               mem.ConversationID,
			ExperimentID:         expID,
			Category:             cat,
			CheckpointGroup:      cpGroup,
			Arm:                  arm,
			Mode:                 pol.Mode,
			Strategy:             strategyForCategory(cat),
			InitialModel:         initEnum,
			FinalModel:           initEnum,
			CurrentEnum:          mem.ModelEnum,
			CurrentLabel:         mem.ModelLabel,
			CurrentRequested:     mem.ModelRequested,
			StartedAt:            now,
			LastAccountedUsage:   curUsage,
			Generation:           rec.Generation,
			MaxCostTierRank:      ls.maxCostTierRankLocked(),
			GraphDifficultyPrior: rec.GraphDifficultyPrior,
			ReadOnly:             rec.ReadOnly,
			ContractPosted:       c.taskContracts[key] || mem.ContractPosted,
			IsRemote:             isRemote,
		}
		if prep != nil && prep.Category == cat && prep.CheckpointGroup == cpGroup {
			existing.StartProfile = prep.StartProfile
			existing.BaselineProfile = prep.BaselineProfile
			existing.StartDecisionID = prep.StartDecisionID
			existing.InitialDifficulty = prep.InitialDifficulty
			existing.Notes = prep.Notes
			existing.StartSwitched = prep.Applied
			if ev, ok := buildStartSwitchEvent(prep, now); ok {
				existing.InitialModel = prep.AppliedFromModel
				existing.Switches = append(existing.Switches, ev)
			}
		} else {
			existing.StartProfile = baselineStartProfileForModel(cat, cpGroup, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
			existing.BaselineProfile = existing.StartProfile
		}
		c.trials[key] = existing
	} else {
		// Rework generation on existing trial: preserve InitialModel, Switches, DissentCount, cost & TaskUsage totals.
		if existing.Generation != rec.Generation {
			existing.SwitchesThisGen = 0
		}
		if isRemote {
			existing.IsRemote = true
		}
		if prep != nil && prep.Category == cat && prep.CheckpointGroup == cpGroup && prep.StartDecisionID != "" {
			if existing.StartDecisionID == "" {
				existing.StartProfile = prep.StartProfile
				existing.BaselineProfile = prep.BaselineProfile
				existing.StartDecisionID = prep.StartDecisionID
				existing.InitialDifficulty = prep.InitialDifficulty
				existing.StartSwitched = prep.Applied
				if existing.Notes == "" {
					existing.Notes = prep.Notes
				}
			} else if prep.StartDecisionID != existing.StartDecisionID &&
				!slices.ContainsFunc(existing.ExtraStartDecisions, func(sd taperStartDecisionRecord) bool {
					return sd.DecisionID == prep.StartDecisionID
				}) {
				existing.ExtraStartDecisions = append(existing.ExtraStartDecisions, taperStartDecisionRecord{
					DecisionID:      prep.StartDecisionID,
					StartProfile:    prep.StartProfile,
					BaselineProfile: prep.BaselineProfile,
					Generation:      rec.Generation,
					StartSwitched:   prep.Applied,
				})
			}
			if ev, ok := buildStartSwitchEvent(prep, now); ok &&
				!slices.ContainsFunc(existing.Switches, func(sw decisions.TaperSwitchEvent) bool {
					return sw.Action == taperActionStart && sw.DecisionID != "" && sw.DecisionID == ev.DecisionID
				}) {
				existing.Switches = append(existing.Switches, ev)
			}
		}
		existing.MemberName = mem.Name
		existing.ConvID = mem.ConversationID
		existing.Generation = rec.Generation
		existing.CurrentEnum = mem.ModelEnum
		existing.CurrentLabel = mem.ModelLabel
		existing.CurrentRequested = mem.ModelRequested
		existing.FinalModel = nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
		existing.LastAccountedUsage = curUsage
		existing.Reported = false
	}
	c.mu.Unlock()
}

func (c *dynamicModelController) onTaskReportedLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, _ nex.WorkOutcome) {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	key := taperTaskKey{swarmID: ls.aggregate.SwarmID(), taskName: rec.Name}
	curUsage, hasUsage, isRemote := c.currentMemberTokenUsageForTask(ls, mem, rec.Name, rec.Generation)

	c.mu.Lock()
	st := c.trials[key]
	if st != nil {
		st.Reported = true
		if mem != nil {
			st.FinalModel = nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
			st.CurrentEnum = mem.ModelEnum
			st.CurrentLabel = mem.ModelLabel
			st.CurrentRequested = mem.ModelRequested
			if mem.ContractPosted {
				st.ContractPosted = true
			}
		}
		if c.taskContracts[key] {
			st.ContractPosted = true
		}
		effectiveRemote := isRemote || st.IsRemote || isComlinkConvID(st.ConvID)
		if effectiveRemote {
			st.IsRemote = true
		}
		if hasUsage {
			accountUsageDeltaLocked(st, curUsage, st.CurrentEnum, st.CurrentLabel, st.CurrentRequested, effectiveRemote)
			if effectiveRemote && st.TaskUsage.InputTokens > 0 && st.TaskUsage.OutputTokens == 0 && st.TaskUsage.CacheReadTokens == 0 && st.TaskUsage.CacheWriteTokens == 0 && st.TaskUsage.ThinkingTokens == 0 {
				appendUniqueTrialNote(st, "remote_total_tokens_only")
			}
		}
	}
	c.mu.Unlock()
}

func (c *dynamicModelController) onWitnessReviewLocked(ls *liveSwarm, rec *TaskRecord, witnessName string, effectiveDissent, isBlockPolicy, _ bool) {
	if c == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}

	if effectiveDissent {
		c.mu.Lock()
		if st := c.trials[key]; st != nil {
			st.DissentCount++
		}
		c.mu.Unlock()
	}
	if effectiveDissent && isBlockPolicy {
		c.applyDDPDeltaLocked(ls, rec, +1, fmt.Sprintf("blocking_dissent:@%s", witnessName), fmt.Sprintf("dissent:%s:%s:g%d", swarmID, rec.Name, rec.Generation))
	}
}

func (c *dynamicModelController) onTaskEscalatedLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, reason string) {
	if c == nil || ls == nil || !ls.aggregate.Hydrated() {
		return
	}
	if rec == nil && mem != nil {
		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t != nil && t.Assignee == mem.Name && (t.Status == TaskStatusActive || t.Status == TaskStatusRejected || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
				rec = t
				break
			}
		}
	}
	if rec == nil {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}
	c.mu.Lock()
	if st := c.trials[key]; st != nil {
		st.EscalationCount++
		if mem != nil {
			st.FinalModel = nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
			st.CurrentEnum = mem.ModelEnum
			st.CurrentLabel = mem.ModelLabel
			st.CurrentRequested = mem.ModelRequested
		}
	}
	c.mu.Unlock()
	c.applyDDPDeltaLocked(ls, rec, +1, "escalation:"+reason, fmt.Sprintf("escalate:%s:%s:g%d", swarmID, rec.Name, rec.Generation))
}

func (c *dynamicModelController) applyDDPDeltaLocked(ls *liveSwarm, srcRec *TaskRecord, delta int, reason, dedupKey string) {
	if c == nil || ls == nil || !ls.aggregate.Hydrated() || srcRec == nil || delta == 0 {
		return
	}
	pol := c.effectivePolicyLocked(ls)
	if !isTaperEnabledMode(pol.Mode) || !pol.GraphPropagationEnabled {
		return
	}
	if dedupKey != "" {
		c.mu.Lock()
		seen := c.ddpSeen[dedupKey]
		if !seen {
			if c.ddpSeen == nil {
				c.ddpSeen = make(map[string]bool)
			}
			c.ddpSeen[dedupKey] = true
		}
		c.mu.Unlock()
		if seen {
			return
		}
	}

	now := c.nowUTC()
	srcNorm := sanitizeName(srcRec.Name)
	tasks := ls.aggregate.Tasks()
	for _, tn := range ls.aggregate.TaskOrder() {
		dt := tasks[tn]
		if dt == nil || dt.Name == srcRec.Name || IsTaskTerminalStatus(dt.Status) {
			continue
		}
		isDirect := false
		for _, dep := range dt.PendingDeps {
			up := nonEmpty(dep.TaskName, dep.Input)
			if sanitizeName(up) == srcNorm || up == srcRec.Name {
				isDirect = true
				break
			}
		}
		if !isDirect && srcRec.TaskID != "" {
			for _, pd := range dt.PinnedDeps {
				if pd.TaskID == srcRec.TaskID {
					isDirect = true
					break
				}
			}
		}
		if !isDirect {
			continue
		}
		oldPrior := dt.GraphDifficultyPrior
		newPrior := clampIntRange(oldPrior+delta, defaultDDPMinPrior, defaultDDPMaxPrior)
		if newPrior == oldPrior {
			continue
		}
		if _, ok := ls.aggregate.SetTaskGraphDifficultyPrior(dt.Name, newPrior, now); !ok {
			continue
		}
		ls.dirtySet.MarkTask(dt.Name)
		ls.dirtySet.MarkMeta()
		_, _ = c.mgr.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "ddp_prior_updated",
			Author:   RoleCoordinator,
			TaskName: dt.Name,
			Channel:  "task:" + dt.Name,
			Text:     fmt.Sprintf("DDP updated %q GraphDifficultyPrior %+d -> %+d (from %q: %s)", dt.Name, oldPrior, newPrior, srcRec.Name, reason),
			Meta: map[string]string{
				"silent":      "true",
				"source_task": srcRec.Name,
				"delta":       fmt.Sprintf("%+d", delta),
				"old_prior":   strconv.Itoa(oldPrior),
				"new_prior":   strconv.Itoa(newPrior),
				"reason":      reason,
			},
		})
	}
}

func (c *dynamicModelController) onTaskFinalizedLocked(ls *liveSwarm, rec *TaskRecord, priorAssignee, outcome string, autoReclaim bool) {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}
	mem := ls.aggregate.Member(priorAssignee)

	// Autonomous zero-token kernel DDP:
	// - +1 on blocking dissent / reject / incomplete (deduped with witnessReviewLocked per gen)
	// - -1 on contract + clean gen-1 accept (no dissents, no escalations)
	switch outcome {
	case "accept":
		anyDissent := slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })
		c.mu.Lock()
		st := c.trials[key]
		hasContract := c.taskContracts[key] || (mem != nil && mem.ContractPosted) || (st != nil && st.ContractPosted)
		hadEsc := st != nil && st.EscalationCount > 0
		c.mu.Unlock()
		if !hadEsc && mem != nil && mem.EscalationRung > 0 && mem.AnnealBlockedGen >= rec.Generation {
			hadEsc = true
		}
		if rec.Generation == 1 && !anyDissent && !hadEsc && hasContract {
			c.applyDDPDeltaLocked(ls, rec, -1, "contract_clean_gen1_accept", fmt.Sprintf("accept:%s:%s:g1", swarmID, rec.Name))
		}
	case "reject", "incomplete":
		c.applyDDPDeltaLocked(ls, rec, +1, "finalize_"+outcome, fmt.Sprintf("dissent:%s:%s:g%d", swarmID, rec.Name, rec.Generation))
	}

	// On intermediate AutoReclaim reject, rework continues on gen+1 — do not finalize trial yet.
	if outcome == "reject" && autoReclaim {
		return
	}

	runner := c.mgr.JevRunner()
	if runner == nil {
		return
	}

	curUsage, hasUsage, isRemote := c.currentMemberTokenUsageForTask(ls, mem, rec.Name, rec.Generation)

	now := c.nowUTC()
	var payload *taperTrialFlushPayload

	c.mu.Lock()
	st := c.trials[key]
	if st != nil && !st.Finalized {
		st.Finalized = true
		st.CompletedAt = now
		if mem != nil {
			st.FinalModel = nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
			st.CurrentEnum = mem.ModelEnum
			st.CurrentLabel = mem.ModelLabel
			st.CurrentRequested = mem.ModelRequested
		}
		if st.FinalModel == "" {
			st.FinalModel = st.InitialModel
		}
		effectiveRemote := isRemote || st.IsRemote || isComlinkConvID(st.ConvID)
		if effectiveRemote {
			st.IsRemote = true
		}
		if hasUsage {
			accountUsageDeltaLocked(st, curUsage, st.CurrentEnum, st.CurrentLabel, st.CurrentRequested, effectiveRemote)
			if effectiveRemote && st.TaskUsage.InputTokens > 0 && st.TaskUsage.OutputTokens == 0 && st.TaskUsage.CacheReadTokens == 0 && st.TaskUsage.CacheWriteTokens == 0 && st.TaskUsage.ThinkingTokens == 0 {
				appendUniqueTrialNote(st, "remote_total_tokens_only")
			}
		}
		if effectiveRemote && st.TaskUsage.InputTokens == 0 && st.TaskUsage.OutputTokens == 0 && st.TaskUsage.CacheReadTokens == 0 {
			appendUniqueTrialNote(st, "remote_tokens_unavailable")
		}

		accepted := outcome == "accept"
		anyDissent := slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })
		gen1Accepted := accepted && rec.Generation == 1 && !anyDissent && st.DissentCount == 0
		reworkCount := int(rec.Generation) - 1
		if reworkCount < 0 {
			reworkCount = 0
		}
		durationMs := int64(0)
		if !st.StartedAt.IsZero() && !st.CompletedAt.Before(st.StartedAt) {
			durationMs = st.CompletedAt.Sub(st.StartedAt).Milliseconds()
		}
		totalTok := st.TaskUsage.InputTokens + st.TaskUsage.OutputTokens + st.TaskUsage.CacheReadTokens
		if st.TotalModelCalls == 0 && (totalTok > 0 || st.TaskUsage.ThinkingTokens > 0 || st.TaskUsage.ModelCalls > 0) {
			st.TotalModelCalls = max(1, st.TaskUsage.ModelCalls)
		}

		trial := decisions.TaperTrial{
			TrialID:              fmt.Sprintf("%s:%s:%s:%s", st.ExperimentID, st.Category, st.SwarmID, st.TaskName),
			ExperimentID:         st.ExperimentID,
			Category:             st.Category,
			CheckpointGroup:      st.CheckpointGroup,
			Arm:                  st.Arm,
			SwarmID:              st.SwarmID,
			TaskName:             st.TaskName,
			Mode:                 st.Mode,
			Strategy:             st.Strategy,
			StartProfile:         st.StartProfile,
			InitialModel:         st.InitialModel,
			FinalModel:           st.FinalModel,
			StartDecisionID:      st.StartDecisionID,
			OutcomeStatus:        outcomeToTrialStatus(outcome),
			Notes:                st.Notes,
			Switches:             slices.Clone(st.Switches),
			StartedAt:            st.StartedAt,
			CompletedAt:          st.CompletedAt,
			CreatedAt:            st.CompletedAt,
			CostEstimateUSD:      st.CostEstimateUSD,
			InitialDifficulty:    st.InitialDifficulty,
			InterruptOverheadMs:  st.InterruptOverheadMs,
			DurationMs:           durationMs,
			TotalTokens:          totalTok,
			InputTokens:          st.TaskUsage.InputTokens,
			OutputTokens:         st.TaskUsage.OutputTokens,
			ThinkingTokens:       st.TaskUsage.ThinkingTokens,
			TotalModelCalls:      st.TotalModelCalls,
			HeavyModelCalls:      st.HeavyModelCalls,
			LightModelCalls:      st.LightModelCalls,
			SwitchCount:          len(st.Switches),
			ShadowSwitchCount:    st.ShadowSwitchCount,
			EscalationCount:      st.EscalationCount,
			Generation:           int(rec.Generation),
			DissentCount:         st.DissentCount,
			ReworkCount:          reworkCount,
			GraphDifficultyPrior: rec.GraphDifficultyPrior,
			Accepted:             accepted,
			Gen1Accepted:         gen1Accepted,
		}

		isNonWorkTerminal := !accepted && outcome != "reject" && outcome != "incomplete"
		midSwitches := countMidTaskSwitches(st.Switches)
		var outcomes []taperDecisionOutcome
		if st.StartDecisionID != "" {
			outcomes = append(outcomes, correlateStartDecisionOutcome(
				st.StartDecisionID, st.StartProfile, st.BaselineProfile, st.StartSwitched,
				outcome, accepted, gen1Accepted, isNonWorkTerminal,
				st.EscalationCount, midSwitches, rec.Generation,
			))
		}
		for _, sd := range st.ExtraStartDecisions {
			if sd.DecisionID == "" || sd.DecisionID == st.StartDecisionID {
				continue
			}
			outcomes = append(outcomes, correlateStartDecisionOutcome(
				sd.DecisionID, sd.StartProfile, sd.BaselineProfile, sd.StartSwitched,
				outcome, accepted, gen1Accepted, isNonWorkTerminal,
				st.EscalationCount, midSwitches, rec.Generation,
			))
		}
		for _, dr := range st.TaperDecisionIDs {
			if dr.DecisionID == "" {
				continue
			}
			outcomes = append(outcomes, correlateMidTaperOutcome(
				dr, outcome, accepted, gen1Accepted, isNonWorkTerminal, st.EscalationCount, rec.Generation,
			))
		}

		payload = &taperTrialFlushPayload{
			Runner:   runner,
			ConvID:   st.ConvID,
			Member:   st.MemberName,
			CurEnum:  st.CurrentEnum,
			CurLabel: st.CurrentLabel,
			CurReq:   st.CurrentRequested,
			Trial:    trial,
			Outcomes: outcomes,
			HasTrial: true,
			IsRemote: effectiveRemote,
		}
	}
	c.mu.Unlock()

	if payload != nil {
		c.enqueueTrialFlush(payload)
	}
}

func correlateStartDecisionOutcome(
	decisionID, startProfile, baselineProfile string, startSwitched bool,
	outcome string,
	accepted, gen1Accepted, isNonWorkTerminal bool,
	escalationCount, switchCount int,
	gen uint64,
) taperDecisionOutcome {
	baseProfile := nonEmpty(baselineProfile, "reasoning_high")
	actualProfile := baseProfile
	if startSwitched {
		actualProfile = nonEmpty(startProfile, baseProfile)
	}
	startSuccess := accepted
	switch {
	case isNonWorkTerminal:
		actualProfile = ""
		startSuccess = false
	case !gen1Accepted || escalationCount > 0:
		actualProfile = "frontier_heavy"
		startSuccess = false
	case accepted && switchCount > 0 && escalationCount == 0:
		actualProfile = "fast_standard"
	}
	return taperDecisionOutcome{
		DecisionID:    decisionID,
		Hook:          decisions.HookTaskStartRouter,
		BaselineLabel: baseProfile,
		ActualLabel:   actualProfile,
		Success:       startSuccess,
		Notes:         fmt.Sprintf("outcome=%s gen=%d switches=%d start_switched=%t", outcome, gen, switchCount, startSwitched),
	}
}

func correlateMidTaperOutcome(
	dr taperDecisionRecord,
	outcome string,
	accepted, gen1Accepted, isNonWorkTerminal bool,
	escalationCount int,
	gen uint64,
) taperDecisionOutcome {
	actualAct := dr.Action
	okAct := accepted
	switch {
	case isNonWorkTerminal:
		actualAct = ""
		okAct = false
	case dr.Action == "keep":
		if !accepted || !gen1Accepted || escalationCount > 0 {
			actualAct = "escalate"
			okAct = false
		} else {
			actualAct = "keep"
			okAct = true
		}
	case dr.Action == "taper_thinking" || dr.Action == "taper_model":
		if !accepted || !gen1Accepted || escalationCount > 0 {
			actualAct = "escalate"
			okAct = false
		}
	case dr.Action == "escalate":
		actualAct = "escalate"
		okAct = accepted
	}
	return taperDecisionOutcome{
		DecisionID:    dr.DecisionID,
		Hook:          decisions.HookModelTaper,
		BaselineLabel: nonEmpty(dr.BaselineAction, "keep"),
		ActualLabel:   actualAct,
		Success:       okAct,
		Notes:         fmt.Sprintf("outcome=%s gen=%d %s->%s", outcome, gen, dr.FromModel, dr.ToModel),
	}
}

func outcomeToTrialStatus(outcome string) string {
	switch strings.ToLower(strings.TrimSpace(outcome)) {
	case "accept":
		return TaskStatusAccepted
	case "reject":
		return TaskStatusRejected
	case "incomplete":
		return TaskStatusIncomplete
	case "skip":
		return TaskStatusSkipped
	case "supersede":
		return TaskStatusSuperseded
	case "cancel":
		return TaskStatusCancelled
	default:
		return outcome
	}
}

func (c *dynamicModelController) enqueueTrialFlush(payload *taperTrialFlushPayload) {
	if c == nil || payload == nil || payload.Runner == nil || c.closed.Load() {
		return
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		for _, out := range payload.Outcomes {
			okCopy := out.Success
			payload.Runner.RecordOutcomeAsync(decisions.Outcome{
				DecisionID:     out.DecisionID,
				Hook:           out.Hook,
				BaselineLabel:  out.BaselineLabel,
				ActualLabel:    out.ActualLabel,
				OutcomeSuccess: &okCopy,
				Notes:          out.Notes,
			})
		}

		if payload.HasTrial {
			trial := payload.Trial
			// Refresh live usage once off-lock for local conversations if LS implements TokenUsageProvider.
			if !payload.IsRemote && !isComlinkConvID(payload.ConvID) && !activeconv.IsExecConvID(payload.ConvID) &&
				c.mgr != nil && c.mgr.ls != nil && payload.ConvID != "" {
				if up, ok := c.mgr.ls.(lsclient.TokenUsageProvider); ok {
					uCtx, uCancel := context.WithTimeout(ctx, 1200*time.Millisecond)
					if u, uErr := up.GetCascadeTokenUsage(uCtx, payload.ConvID); uErr == nil && u != nil {
						if c.mgr.usageTracker != nil {
							clamped := c.mgr.usageTracker.ApplyMonotonicUsage(payload.ConvID, *u)
							u = &clamped
						}
						c.mu.Lock()
						if st := c.trials[taperTaskKey{swarmID: trial.SwarmID, taskName: trial.TaskName}]; st != nil {
							accountUsageDeltaLocked(st, *u, payload.CurEnum, payload.CurLabel, payload.CurReq, st.IsRemote || payload.IsRemote)
							trial.CostEstimateUSD = st.CostEstimateUSD
							trial.Notes = st.Notes
							trial.InputTokens = st.TaskUsage.InputTokens
							trial.OutputTokens = st.TaskUsage.OutputTokens
							trial.ThinkingTokens = st.TaskUsage.ThinkingTokens
							trial.TotalTokens = st.TaskUsage.InputTokens + st.TaskUsage.OutputTokens + st.TaskUsage.CacheReadTokens
							if st.TotalModelCalls == 0 && (trial.TotalTokens > 0 || trial.ThinkingTokens > 0 || st.TaskUsage.ModelCalls > 0) {
								st.TotalModelCalls = max(1, st.TaskUsage.ModelCalls)
							}
							trial.TotalModelCalls = st.TotalModelCalls
							trial.HeavyModelCalls = st.HeavyModelCalls
							trial.LightModelCalls = st.LightModelCalls
						}
						c.mu.Unlock()
					}
					uCancel()
				}
			}
			if trial.Category != "" && trial.CheckpointGroup != "" {
				_ = payload.Runner.RecordTaperTrial(ctx, trial)
			}
		}
	}()
}

func appendUniqueTrialNote(st *taperTrialState, note string) {
	if st == nil || note == "" || strings.Contains(st.Notes, note) {
		return
	}
	if st.Notes == "" {
		st.Notes = note
	} else {
		st.Notes += "; " + note
	}
}

func accountUsageDeltaLocked(st *taperTrialState, cur lsclient.TokenUsage, enum, label, requested string, isRemote bool) {
	if st == nil {
		return
	}
	prev := st.LastAccountedUsage
	dIn := max(int64(0), cur.InputTokens-prev.InputTokens)
	dCache := max(int64(0), cur.CacheReadTokens-prev.CacheReadTokens)
	dCacheWrite := max(int64(0), cur.CacheWriteTokens-prev.CacheWriteTokens)
	dOut := max(int64(0), cur.OutputTokens-prev.OutputTokens)
	dThink := max(int64(0), cur.ThinkingTokens-prev.ThinkingTokens)
	dCalls := max(0, cur.ModelCalls-prev.ModelCalls)

	if dIn == 0 && dCache == 0 && dCacheWrite == 0 && dOut == 0 && dThink == 0 && dCalls == 0 {
		return
	}
	rank := InferModelCostRank(label, enum, requested)
	if rank >= 3 {
		st.HeavyModelCalls += dCalls
	} else {
		st.LightModelCalls += dCalls
	}
	st.TotalModelCalls += dCalls
	st.TaskUsage.InputTokens += dIn
	st.TaskUsage.CacheReadTokens += dCache
	st.TaskUsage.CacheWriteTokens += dCacheWrite
	st.TaskUsage.OutputTokens += dOut
	st.TaskUsage.ThinkingTokens += dThink
	st.TaskUsage.ModelCalls += dCalls
	aggregateOnlyRemote := isRemote && dIn > 0 && dCache == 0 && dCacheWrite == 0 && dOut == 0 && dThink == 0
	if aggregateOnlyRemote {
		appendUniqueTrialNote(st, "remote_aggregate_only")
	} else {
		st.CostEstimateUSD += estimateTaperSegmentCostUSD(rank, dIn, dCache, dCacheWrite, dOut, dThink, dCalls)
	}
	st.LastAccountedUsage = clampMonotonicTokenUsage(cur, prev)
}

// estimateTaperSegmentCostUSD computes an approximate USD segment cost using
// proxy list-price rates per cost-tier rank (not contractual billing rates).
// Cache writes are priced explicitly at 1.25x inPerM per rank.
func estimateTaperSegmentCostUSD(rank int, dIn, dCache, dCacheWrite, dOut, dThink int64, dCalls int) float64 {
	var inPerM, cachePerM, outPerM, perCallFloor float64
	switch rank {
	case 4:
		inPerM, cachePerM, outPerM, perCallFloor = 10.0, 1.0, 30.0, 0.002
	case 3:
		inPerM, cachePerM, outPerM, perCallFloor = 3.0, 0.30, 12.0, 0.001
	case 1:
		inPerM, cachePerM, outPerM, perCallFloor = 0.10, 0.01, 0.40, 0.0001
	default: // rank 2
		inPerM, cachePerM, outPerM, perCallFloor = 0.50, 0.05, 2.50, 0.0003
	}
	cacheWritePerM := 1.25 * inPerM
	tokCost := (float64(dIn)*inPerM + float64(dCache)*cachePerM + float64(dCacheWrite)*cacheWritePerM + float64(dOut+dThink)*outPerM) / 1_000_000.0
	if tokCost <= 0 && dCalls > 0 {
		return float64(dCalls) * perCallFloor
	}
	return tokCost
}

// maybeTriggerWatchdogTaper is called non-blockingly from swarmWatchdog.tick on
// step milestones for active local RUNNING workers and eligible remote Comlink
// workers with fresh cached progress.
func (c *dynamicModelController) maybeTriggerWatchdogTaper(w *swarmWatchdog, target watchedMember, sum lsclient.TrajectorySummary) {
	if c == nil || c.mgr == nil || c.closed.Load() || !target.taperEligible || target.activeTaskName == "" {
		return
	}
	if c.mgr.JevRunner() == nil {
		return
	}
	if activeconv.IsExecConvID(target.convID) {
		return
	}

	var stepCount uint32
	if isComlinkConvID(target.convID) {
		if !c.isParentMidTaskComlinkEnabled(target.swarmID) {
			return
		}
		rSnap, ok := c.latestFreshRemoteProgressForTask(target.swarmID, target.memberName, target.activeTaskName, 0)
		if !ok || !remoteProgressRunnableForTaper(rSnap) {
			return
		}
		stepCount = uint32(max(0, rSnap.StepCount))
	} else {
		if sum.Killed || len(sum.WaitingSteps) > 0 {
			return
		}
		if !strings.Contains(strings.ToUpper(sum.Status), "RUNNING") {
			return
		}
		stepCount = sum.StepCount
	}

	pol := c.policy()
	if target.swarmPolicyMode != "" {
		pol.Mode = target.swarmPolicyMode
	}
	if !isTaperEnabledMode(pol.Mode) {
		return
	}
	minSteps := pol.MinStepsBeforeTaper
	if target.taperMinSteps > 0 {
		minSteps = target.taperMinSteps
	}
	if int(stepCount) < minSteps {
		return
	}
	checkInterval := pol.CheckIntervalSteps
	if target.taperCheckIntervalSteps > 0 {
		checkInterval = target.taperCheckIntervalSteps
	}

	scKey := target.swarmID + ":" + target.memberName
	c.mu.Lock()
	if _, busy := c.evalInFlight[scKey]; busy {
		c.mu.Unlock()
		return
	}
	prevStep := c.lastEvalStep[scKey]
	if prevStep > 0 && stepCount >= prevStep && stepCount < prevStep+uint32(max(1, checkInterval)) {
		c.mu.Unlock()
		return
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
		_, _, _ = c.evaluateMidTaskTaperCore(evalCtx, target.swarmID, target.activeTaskName, target.memberName, stepCount, true)
	}
	if w != nil && w.Watchdog != nil {
		w.Go(run)
	} else {
		go run(context.Background())
	}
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
	runner := c.mgr.JevRunner()
	if runner == nil {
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

	if int(stepCount) < pol.MinStepsBeforeTaper || modelCalls < pol.MinModelCallsBeforeTaper {
		return false, "", nil
	}
	if !fromWatchdog && prevStep > 0 && int(stepCount-prevStep) < pol.CheckIntervalSteps &&
		(prevCalls == 0 || modelCalls-prevCalls < pol.CheckIntervalCalls) {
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
		if liveModels, mErr := c.mgr.ls.GetModels(mCtx); mErr == nil && len(liveModels) > 0 {
			modelsSnap = liveModels
			if c.mgr.bucketCtrl != nil {
				c.mgr.bucketCtrl.UpdateFromModels(liveModels)
			}
		}
		mCancel()
	}

	noTaperDown := snapGen >= 2 ||
		(annealBlocked > 0 && snapGen <= annealBlocked) ||
		(memExplicit && !memAllowSpill)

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

	recordedAction := nonEmpty(taperAction, "keep")
	recordTaperDecision := func(from, to string) {
		if res.DecisionID == "" {
			return
		}
		c.mu.Lock()
		if st := c.trials[key]; st != nil {
			st.TaperDecisionIDs = append(st.TaperDecisionIDs, taperDecisionRecord{
				DecisionID:     res.DecisionID,
				Action:         recordedAction,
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
		sustained := churnCount >= defaultGraphSplitMinStillHardRuns || (priorSwitches >= 1 && churnCount >= 1)
		if sustained && len(ownedPaths) >= defaultGraphSplitMinOwnedPaths && ss.RecentErrors >= defaultGraphSplitMinRecentErrors {
			c.maybeEmitGraphSplitHint(ls, canonTask, snapGen, len(ownedPaths), ss.RecentErrors, churnCount)
		}
	}

	if !hasAct || taperAction == "" || taperAction == "keep" {
		recordedAction = "keep"
		recordTaperDecision(nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
		return false, "keep", nil
	}

	var target TaperRungDecision
	switch taperAction {
	case "taper_thinking":
		if cat != ModelExpCategoryThinkingEffort || !canTaperThinking || conf < pol.MinConfThinking {
			recordTaperDecision(nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
			return false, "keep", nil
		}
		target = nextDownDec
	case "taper_model":
		if cat != ModelExpCategoryModelTier || !canTaperModel || conf < pol.MinConfModel {
			recordTaperDecision(nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
			return false, "keep", nil
		}
		target = nextDownDec
	case "escalate":
		if !canEscalate || conf < pol.MinConfEscalate {
			recordTaperDecision(nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
			return false, "keep", nil
		}
		target = nextUpDec
	default:
		recordedAction = "keep"
		recordTaperDecision(nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
		return false, "keep", nil
	}

	if target.Enum == "" || strings.EqualFold(target.Enum, curEnum) {
		recordTaperDecision(nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
		return false, "keep", nil
	}
	// Final category-isolation check on resolved target before recording or actuating.
	tgtCat, tgtGroup := classifyTaperCategoryAndGroup(target.Label, target.Enum, target.Alias, readOnly, pol.AllowLiteTail)
	if tgtCat != cat || tgtGroup != cpGroup {
		recordTaperDecision(nonEmpty(curEnum, curLabel), nonEmpty(curEnum, curLabel))
		return false, "keep", nil
	}

	recordTaperDecision(nonEmpty(curEnum, curLabel), target.Enum)

	if !isTaperActuatingMode(pol.Mode) || arm != TaperArmTreatment {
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
		remoteRes      RemoteMidTaskTaperResult
		interruptStart time.Time
		flightKey      = watchdogActiveTaskKey(swarmID, canonTask, snapGen, normMem)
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
				if !c.isTaskStillActiveSameGen(ls, canonTask, snapGen, normMem) {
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
		if !c.isTaskStillActiveSameGen(ls, canonTask, snapGen, normMem) {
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
			Category:         cat,
			CheckpointGroup:  cpGroup,
			DecisionID:       res.DecisionID,
			Reason:           target.Note,
			ClientMessageID:  fmt.Sprintf("nectere-taper-%s-%s-g%d-s%d-%s", swarmID, sanitizeName(canonTask), snapGen, switchesInGen+1, sanitizeName(target.Enum)),
			Generation:       snapGen,
			Confidence:       conf,
			SafeStepGate:     pol.SafeStepGate,
		})
		rCancel()
		// Fail-open on remote error or Applied==false: never commit AdaptMemberModel or TaperSwitchEvent.
		if remoteErr != nil {
			return false, "", remoteErr
		}
		if !remoteRes.Applied {
			return false, "", nil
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
				if !c.isTaskStillActiveSameGen(ls, canonTask, snapGen, normMem) {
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

		if !c.isTaskStillActiveSameGen(ls, canonTask, snapGen, normMem) {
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
			curMem != nil && curMem.State != MemberStateKilled && !curMem.WaitingExplicit && !isMemberProtectedFromTaper(curMem, curPol) {
			curNoTaperDown := curTask.Generation >= 2 ||
				(curMem.AnnealBlockedGen > 0 && curTask.Generation <= curMem.AnnealBlockedGen) ||
				(curMem.ExplicitModelPin && !curMem.AllowSpillover)
			downOK := taperAction != "escalate" && !curNoTaperDown
			upOK := taperAction == "escalate" && !(curMem.ExplicitModelPin && !curMem.AllowSpillover)
			if (downOK || upOK) && c.targetPassesCommitGuardsLocked(ls, curTask, curMem, target) {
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
			ClientMessageID: msgID,
		})
		sCancel()
		if sendErr != nil && lsclient.IsRateLimitErr(sendErr) {
			c.mgr.handleMemberRateLimit(swarmID, normMem, target.Enum)
		}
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

func (c *dynamicModelController) targetPassesCommitGuardsLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, target TaperRungDecision) bool {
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
		if c.mgr.quotaCtrl != nil && (fam == "google" || fam == "anthropic") && c.mgr.quotaCtrl.IsFrozen(fam) {
			return false
		}
	}
	return true
}

func (c *dynamicModelController) isTaskStillActiveSameGen(ls *liveSwarm, taskName string, gen uint64, assignee string) bool {
	if ls == nil {
		return false
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return false
	}
	rec := ls.aggregate.Task(taskName)
	mem := ls.aggregate.Member(assignee)
	return rec != nil && rec.Status == TaskStatusActive && rec.Generation == gen && rec.Assignee == assignee &&
		mem != nil && mem.State != MemberStateKilled && !mem.WaitingExplicit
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
	if ss == nil || ss.ReportingWork {
		return true, true
	}
	upper := strings.ToUpper(strings.TrimSpace(ss.Status))
	unsafeStep = ss.WaitingStepCount > 0 || ss.ActiveMutatingTool || strings.Contains(upper, "WAITING")
	return false, unsafeStep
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
