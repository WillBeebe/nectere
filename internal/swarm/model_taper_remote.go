package swarm

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
)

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
	PolicySHA        string                        `json:"policy_sha,omitempty"`
	ModelAttestation string                        `json:"model_attestation,omitempty"`
	IneligibleReason string                        `json:"ineligible_reason,omitempty"`
	RecentTools      []string                      `json:"recent_tools,omitempty"`
	RecentSteps      []lsclient.SessionStepSummary `json:"recent_steps,omitempty"`
	Usage            *lsclient.TokenUsage          `json:"usage,omitempty"`
	ObservedAt       time.Time                     `json:"observed_at,omitempty"`
	ReceivedAt       time.Time                     `json:"received_at,omitempty"`

	// Pointer-free scalar tail.
	Generation            uint64 `json:"generation,omitempty"`
	StepCount             int    `json:"step_count,omitempty"`
	ReadSteps             int    `json:"read_steps,omitempty"`
	EditSteps             int    `json:"edit_steps,omitempty"`
	CommandSteps          int    `json:"command_steps,omitempty"`
	MCPSteps              int    `json:"mcp_steps,omitempty"`
	ErrorSteps            int    `json:"error_steps,omitempty"`
	RecentErrors          int    `json:"recent_errors,omitempty"`
	WaitingStepCount      int    `json:"waiting_step_count,omitempty"`
	CheckpointCount       int    `json:"checkpoint_count,omitempty"`
	LastCheckpointStep    int    `json:"last_checkpoint_step,omitempty"`
	StepsSinceCheckpoint  int    `json:"steps_since_checkpoint,omitempty"`
	ActiveMutatingTool    bool   `json:"active_mutating_tool,omitempty"`
	ActivePlannerResponse bool   `json:"active_planner_response,omitempty"`
	ReportingWork         bool   `json:"reporting_work,omitempty"`
	ContractToolCalled    bool   `json:"contract_tool_called,omitempty"`
	Killed                bool   `json:"killed,omitempty"`
	MixedChain            bool   `json:"mixed_chain,omitempty"`
	EligibilityStale      bool   `json:"eligibility_stale,omitempty"`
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
	CheckpointModel  string `json:"checkpoint_model,omitempty"`
	Category         string `json:"category,omitempty"`
	CheckpointGroup  string `json:"checkpoint_group,omitempty"`
	DecisionID       string `json:"decision_id,omitempty"`
	Reason           string `json:"reason,omitempty"`
	ClientMessageID  string `json:"client_message_id,omitempty"`
	PolicySHA        string `json:"policy_sha,omitempty"`
	ModelAttestation string `json:"model_attestation,omitempty"`
	IneligibleReason string `json:"ineligible_reason,omitempty"`
	ActualEffort     string `json:"actual_effort,omitempty"`

	// Pointer-free scalar tail.
	Generation       uint64  `json:"generation"`
	Confidence       float64 `json:"confidence,omitempty"`
	SafeStepGate     bool    `json:"safe_step_gate,omitempty"`
	Compact          bool    `json:"compact,omitempty"`
	MixedChain       bool    `json:"mixed_chain,omitempty"`
	EligibilityStale bool    `json:"eligibility_stale,omitempty"`
}

// RemoteMidTaskTaperResult reports the outcome of a parent-driven remote
// Comlink mid-task taper switch. Parent commits MemberRecord and TaperSwitchEvent
// ONLY when Applied == true (fail-open otherwise).
// Pointer-containing fields precede the scalar tail to keep GC ptrdata minimal.
type RemoteMidTaskTaperResult struct {
	Reason           string               `json:"reason,omitempty"`
	ActualModelEnum  string               `json:"actual_model_enum,omitempty"`
	ActualModelLabel string               `json:"actual_model_label,omitempty"`
	ActualEffort     string               `json:"actual_effort,omitempty"`
	PolicySHA        string               `json:"policy_sha,omitempty"`
	ModelAttestation string               `json:"model_attestation,omitempty"`
	IneligibleReason string               `json:"ineligible_reason,omitempty"`
	Usage            *lsclient.TokenUsage `json:"usage,omitempty"`

	// Pointer-free scalar tail.
	InterruptOverheadMs int64  `json:"interrupt_overhead_ms,omitempty"`
	StepCount           uint32 `json:"step_count,omitempty"`
	Applied             bool   `json:"applied"`
	CompactSkipped      bool   `json:"compact_skipped,omitempty"`
	MixedChain          bool   `json:"mixed_chain,omitempty"`
	EligibilityStale    bool   `json:"eligibility_stale,omitempty"`
}

// RemoteMidTaskTaperFunc dispatches a parent-driven mid-task taper switch to a
// remote Comlink peer. Nil, error, or Applied==false fails open safely.
type RemoteMidTaskTaperFunc func(ctx context.Context, req RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error)

type remoteProgressState struct {
	snap           RemoteTaskProgressSnapshot
	usageUpdatedAt time.Time

	// Pointer-free scalar tail (descending alignment).
	usage        lsclient.TokenUsage
	version      uint64
	hasUsage     bool
	hasExecution bool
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

func isUsageOnlyRemoteProgress(snap RemoteTaskProgressSnapshot) bool {
	return snap.StepCount == 0 &&
		strings.TrimSpace(snap.Status) == "" &&
		!snap.Killed &&
		!snap.ReportingWork &&
		!snap.ActiveMutatingTool &&
		!snap.ActivePlannerResponse &&
		snap.WaitingStepCount == 0 &&
		snap.CheckpointCount == 0 &&
		len(snap.RecentSteps) == 0 &&
		len(snap.RecentTools) == 0 &&
		snap.LastReplyExcerpt == "" &&
		snap.LastError == ""
}

func cloneRemoteProgressState(st *remoteProgressState) *remoteProgressState {
	if st == nil {
		return nil
	}
	cp := *st
	cp.snap = cloneRemoteTaskProgressSnapshot(st.snap)
	return &cp
}

func mergeEvidenceField(prevHasExec, usageOnly bool, prevVal, curVal, missingReason, mismatchReason string) (merged string, stale bool, reason string) {
	if usageOnly {
		switch {
		case curVal == "":
			return prevVal, false, ""
		case prevVal == "" && prevHasExec:
			return curVal, true, missingReason
		case prevVal != "" && curVal != prevVal:
			return curVal, true, mismatchReason
		default:
			return curVal, false, ""
		}
	}
	switch {
	case prevVal != "" && curVal == "":
		return "", true, missingReason
	case prevVal == "" && curVal != "" && prevHasExec:
		return curVal, true, missingReason
	case prevVal != "" && curVal != "" && curVal != prevVal:
		return curVal, true, mismatchReason
	default:
		return curVal, false, ""
	}
}

type mergedRemoteProgress struct {
	snap                 RemoteTaskProgressSnapshot
	usageUpdatedAt       time.Time
	usage                lsclient.TokenUsage
	prevStep             int
	hasUsage             bool
	hasExecution         bool
	usageOnly            bool
	modelChangedFromPrev bool
}

func mergeRemoteProgress(base RemoteTaskProgressSnapshot, prev *remoteProgressState, now time.Time) mergedRemoteProgress {
	cp := cloneRemoteTaskProgressSnapshot(base)
	usageOnly := isUsageOnlyRemoteProgress(cp)
	sameRun := prev != nil &&
		(cp.ConvID == "" || prev.snap.ConvID == "" || cp.ConvID == prev.snap.ConvID) &&
		(cp.TaskName == "" || prev.snap.TaskName == "" || sanitizeName(cp.TaskName) == sanitizeName(prev.snap.TaskName)) &&
		(cp.Generation == 0 || prev.snap.Generation == 0 || cp.Generation == prev.snap.Generation)

	var (
		prevStep             int
		hasExec              bool
		usageUpdatedAt       time.Time
		mergedUsage          lsclient.TokenUsage
		hasUsage             bool
		modelChangedFromPrev bool
	)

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
		if prev.snap.Killed {
			cp.Killed = true
		}
		if prev.snap.MixedChain {
			cp.MixedChain = true
		}
		if prev.snap.EligibilityStale {
			cp.EligibilityStale = true
			cp.IneligibleReason = nonEmpty(cp.IneligibleReason, prev.snap.IneligibleReason)
		}

		if polSHA, stale, reason := mergeEvidenceField(prev.hasExecution, usageOnly, strings.TrimSpace(prev.snap.PolicySHA), cp.PolicySHA, "policy_sha_missing", "policy_sha_mismatch"); true {
			cp.PolicySHA = polSHA
			if stale {
				cp.EligibilityStale = true
				cp.IneligibleReason = nonEmpty(cp.IneligibleReason, reason)
			}
		}
		if att, stale, reason := mergeEvidenceField(prev.hasExecution, usageOnly, strings.TrimSpace(prev.snap.ModelAttestation), cp.ModelAttestation, "attestation_missing", "attestation_mismatch"); true {
			cp.ModelAttestation = att
			if stale {
				cp.EligibilityStale = true
				cp.IneligibleReason = nonEmpty(cp.IneligibleReason, reason)
			}
		}

		if usageOnly {
			// Usage-only accounting frames (e.g. OpWorkReport UsageDetail) carry no
			// new execution evidence; preserve prior execution timestamps, status,
			// killed state, counters, and model identity without refreshing TTL.
			hasExec = prev.hasExecution
			cp.ObservedAt = prev.snap.ObservedAt
			cp.ReceivedAt = prev.snap.ReceivedAt
			cp.Status = prev.snap.Status
			cp.Killed = prev.snap.Killed
			if cp.CurrentModelEnum == "" {
				cp.CurrentModelEnum = prev.snap.CurrentModelEnum
			} else if prev.snap.CurrentModelEnum == "" {
				if prev.hasExecution {
					cp.EligibilityStale = true
					cp.IneligibleReason = nonEmpty(cp.IneligibleReason, "missing_model_enum")
				}
			} else if !strings.EqualFold(cp.CurrentModelEnum, strings.TrimSpace(prev.snap.CurrentModelEnum)) {
				cp.MixedChain = true
				cp.EligibilityStale = true
				cp.IneligibleReason = nonEmpty(cp.IneligibleReason, "mixed_chain_model_drift")
			}
			cp.LastReplyExcerpt = prev.snap.LastReplyExcerpt
			cp.LastError = prev.snap.LastError
			cp.RecentTools = slices.Clone(prev.snap.RecentTools)
			cp.RecentSteps = slices.Clone(prev.snap.RecentSteps)
			cp.StepCount = prev.snap.StepCount
			cp.ReadSteps = prev.snap.ReadSteps
			cp.EditSteps = prev.snap.EditSteps
			cp.CommandSteps = prev.snap.CommandSteps
			cp.MCPSteps = prev.snap.MCPSteps
			cp.ErrorSteps = prev.snap.ErrorSteps
			cp.RecentErrors = prev.snap.RecentErrors
			cp.WaitingStepCount = prev.snap.WaitingStepCount
			cp.CheckpointCount = prev.snap.CheckpointCount
			cp.LastCheckpointStep = prev.snap.LastCheckpointStep
			cp.StepsSinceCheckpoint = prev.snap.StepsSinceCheckpoint
			cp.ActiveMutatingTool = prev.snap.ActiveMutatingTool
			cp.ActivePlannerResponse = prev.snap.ActivePlannerResponse
			cp.ReportingWork = prev.snap.ReportingWork
			cp.ContractToolCalled = prev.snap.ContractToolCalled
			if cp.Usage != nil {
				usageUpdatedAt = now
			} else {
				usageUpdatedAt = prev.usageUpdatedAt
			}
		} else {
			hasExec = true
			if cp.ReceivedAt.IsZero() {
				cp.ReceivedAt = now
			}
			if cp.ObservedAt.IsZero() {
				cp.ObservedAt = cp.ReceivedAt
			}
			if cp.CurrentModelEnum != "" && prev.snap.CurrentModelEnum != "" &&
				!strings.EqualFold(cp.CurrentModelEnum, strings.TrimSpace(prev.snap.CurrentModelEnum)) {
				modelChangedFromPrev = true
			}
			if cp.Usage != nil {
				usageUpdatedAt = now
			} else {
				usageUpdatedAt = prev.usageUpdatedAt
			}
		}
	} else if usageOnly {
		// Standalone usage-only accounting frame without prior execution evidence.
		hasExec = false
		cp.ObservedAt = time.Time{}
		cp.ReceivedAt = time.Time{}
		if cp.Usage != nil {
			usageUpdatedAt = now
		}
	} else {
		hasExec = true
		if cp.ReceivedAt.IsZero() {
			cp.ReceivedAt = now
		}
		if cp.ObservedAt.IsZero() {
			cp.ObservedAt = cp.ReceivedAt
		}
		if cp.Usage != nil {
			usageUpdatedAt = now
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

	return mergedRemoteProgress{
		snap:                 cp,
		usageUpdatedAt:       usageUpdatedAt,
		usage:                mergedUsage,
		prevStep:             prevStep,
		hasUsage:             hasUsage,
		hasExecution:         hasExec,
		usageOnly:            usageOnly,
		modelChangedFromPrev: modelChangedFromPrev,
	}
}

func (ls *liveSwarm) isRemoteProgressProtectedLocked(mem *MemberRecord, taskName string, names ...string) bool {
	if ls == nil || !ls.aggregate.Hydrated() {
		return true
	}
	check := func(work modelguide.Work, task *TaskRecord) bool {
		opt := ls.computeEligibilityOptionsLocked(mem, task, false)
		facts, _ := buildEligibilityFactsWithMeta(work, mem, task, opt, names...)
		return isProtectedScope(facts.ProtectedScope) ||
			isProtectedScope(facts.ParentLinkage.Scopes) ||
			isProtectedScope(opt.ParentScope) ||
			opt.PinnedDepsScopeUnresolved ||
			facts.Authority.ExplorerOnly ||
			facts.Authority.Role == "explorer" ||
			isExplorerContext(mem, task, opt) ||
			isExplorerOnlyCandidate(facts.Provenance.CanonicalModelID, names...)
	}
	workFor := func(task *TaskRecord, isRev bool) modelguide.Work {
		if isRev {
			if task == nil {
				return modelGuideWork(RoleVerifier, "", true)
			}
			return modelGuideWork(RoleVerifier, task.CostTier, true, task.RequiredAgent, task.Name, task.Purpose)
		}
		if task == nil {
			role, tier, agent, brief := RoleWorker, "", "", ""
			if mem != nil {
				role, tier, agent, brief = mem.Role, mem.CostTier, mem.Agent, mem.Brief
			}
			return modelGuideWork(role, tier, false, agent, brief)
		}
		return modelGuideWork(RoleWorker, task.CostTier, task.ReadOnly, task.RequiredAgent, task.Name, task.Purpose)
	}

	seen := make(map[string]bool)
	isRevMem := mem != nil && mem.Role == RoleVerifier
	if tn := sanitizeName(taskName); tn != "" {
		if t := ls.aggregate.Task(tn); t != nil {
			isRev := isRevMem || (mem != nil && slices.Contains(t.RequiredWitnesses, mem.Name) && t.Assignee != mem.Name)
			if check(workFor(t, isRev), t) {
				return true
			}
			seen[t.Name] = true
		}
	}
	if mem != nil {
		for _, a := range ls.aggregate.ActiveAssignments(mem.Name) {
			if seen[a.Name] {
				continue
			}
			t := ls.aggregate.Task(a.Name)
			if t == nil {
				t = &TaskRecord{Name: a.Name, Purpose: a.Purpose, CostTier: a.CostTier, ReadOnly: a.ReadOnly, RequiredAgent: a.RequiredAgent}
			}
			if check(workFor(t, false), t) {
				return true
			}
			seen[a.Name] = true
		}
		if inf := ls.inFlightClaimByAssignee[mem.Name]; inf != "" && !seen[inf] {
			if t := ls.aggregate.Task(inf); t != nil && !IsTaskTerminalStatus(t.Status) {
				if check(workFor(t, false), t) {
					return true
				}
				seen[t.Name] = true
			}
		}
		for _, tn := range ls.aggregate.TaskOrder() {
			if seen[tn] {
				continue
			}
			t := ls.aggregate.Task(tn)
			if t == nil || (t.Status != TaskStatusActive && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed) {
				continue
			}
			if !slices.Contains(t.RequiredWitnesses, mem.Name) || hasMemberReviewedTask(t, mem.Name) {
				continue
			}
			if check(workFor(t, true), t) {
				return true
			}
			seen[tn] = true
		}
	}
	return check(workFor(nil, isRevMem), nil)
}

// validateRemoteProgressLive validates a merged remote progress snapshot against
// live swarm membership, inherited/pinned protected scope, attested evidence, and
// fari/model-eligibility/v1. Caller MUST NOT hold c.mu. When allowBlocking is
// false, callers that may already hold ls.mu (e.g. prompt_supervisor or
// watch_port) are served via strictly non-blocking TryRLock acquisitions
// (failing closed on contention) to prevent recursive RWMutex.RLock deadlocks
// when a writer is waiting, or m.mu/ls.mu lock-order inversion.
func (c *dynamicModelController) validateRemoteProgressLive(snap RemoteTaskProgressSnapshot, reqTaskName string, allowBlocking bool) (reason string, mixed bool, liveModelEnum string) {
	wantSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	snapSHA := strings.TrimSpace(snap.PolicySHA)
	if snapSHA != "" && (wantSHA == "" || snapSHA != wantSHA) {
		return "policy_sha_stale", false, ""
	}
	if c == nil || c.mgr == nil {
		return "swarm_unavailable", false, ""
	}
	normSwarm := strings.TrimSpace(snap.SwarmID)
	if allowBlocking {
		ls, err := c.mgr.getLiveShallow(normSwarm)
		if err != nil || ls == nil {
			return "swarm_unavailable", false, ""
		}
		if !ls.active.Load() {
			return "swarm_inactive", false, ""
		}
		c.mgr.refreshChildEligibilitySnapshot(ls)
		if c.mgr.rlockHydrated(ls) != nil {
			return "swarm_unavailable", false, ""
		}
		defer ls.mu.RUnlock()
		return validateRemoteProgressWithSwarmLocked(ls, snap, reqTaskName, wantSHA)
	}
	if !c.mgr.mu.TryRLock() {
		return "swarm_lock_busy", false, ""
	}
	ls := c.mgr.swarms[normSwarm]
	c.mgr.mu.RUnlock()
	if ls == nil {
		return "swarm_unavailable", false, ""
	}
	if !ls.active.Load() {
		return "swarm_inactive", false, ""
	}
	if !ls.mu.TryRLock() {
		return "swarm_lock_busy", false, ""
	}
	defer ls.mu.RUnlock()
	if !ls.aggregate.Hydrated() {
		return "swarm_unavailable", false, ""
	}
	return validateRemoteProgressWithSwarmLocked(ls, snap, reqTaskName, wantSHA)
}

func validateRemoteProgressWithSwarmLocked(ls *liveSwarm, snap RemoteTaskProgressSnapshot, reqTaskName, wantSHA string) (reason string, mixed bool, liveModelEnum string) {
	snapSHA := strings.TrimSpace(snap.PolicySHA)
	if snapSHA != "" && (wantSHA == "" || snapSHA != wantSHA) {
		return "policy_sha_stale", false, ""
	}
	if ls == nil || !ls.active.Load() || !ls.aggregate.Hydrated() {
		return "swarm_unavailable", false, ""
	}
	if snapSwarm := strings.TrimSpace(snap.SwarmID); snapSwarm != "" && strings.TrimSpace(ls.aggregate.SwarmID()) != snapSwarm {
		return "swarm_mismatch", false, ""
	}
	if ls.aggregate.Status() != SwarmStatusActive {
		return "swarm_inactive", false, ""
	}
	normMem := normalizeMemberName(snap.MemberName)
	mem := ls.aggregate.Member(normMem)
	if mem == nil {
		return "member_missing", false, ""
	}
	if mem.State == MemberStateKilled {
		return "member_killed", false, ""
	}
	liveModelEnum = strings.TrimSpace(mem.ModelEnum)
	livePeer := strings.TrimSpace(mem.ComlinkPeer)
	liveConv := strings.TrimSpace(mem.ConversationID)
	snapModel := strings.TrimSpace(snap.CurrentModelEnum)
	snapPeer := strings.TrimSpace(snap.Peer)
	snapConv := strings.TrimSpace(snap.ConvID)
	snapAtt := strings.TrimSpace(snap.ModelAttestation)

	if isComlinkMember(mem) && liveConv != "" && snapConv != "" && snapConv != liveConv {
		return "conv_id_mismatch", false, liveModelEnum
	}
	if livePeer != "" && snapPeer != "" && snapPeer != livePeer {
		return "peer_mismatch", false, liveModelEnum
	}
	if snapModel != "" && liveModelEnum != "" && !strings.EqualFold(snapModel, liveModelEnum) {
		return "model_enum_mismatch", true, liveModelEnum
	}

	effectiveTask := nonEmpty(sanitizeName(reqTaskName), sanitizeName(snap.TaskName))
	protected := ls.isRemoteProgressProtectedLocked(mem, effectiveTask, nonEmpty(snapModel, liveModelEnum), mem.ModelLabel, mem.ModelRequested)
	if protected {
		if wantSHA == "" {
			return "policy_sha_missing", false, liveModelEnum
		}
		if snapModel == "" {
			return "missing_model_enum", false, liveModelEnum
		}
		if snapSHA == "" {
			return "policy_sha_missing", false, liveModelEnum
		}
		if snapSHA != wantSHA {
			return "policy_sha_stale", false, liveModelEnum
		}
		if snapAtt == "" {
			return "attestation_missing", false, liveModelEnum
		}
		if livePeer != "" && snapPeer == "" {
			return "peer_missing", false, liveModelEnum
		}
	}

	if snapModel != "" {
		lbl := ""
		reqName := snapModel
		if strings.EqualFold(snapModel, liveModelEnum) {
			lbl = mem.ModelLabel
			reqName = nonEmpty(mem.ModelRequested, snapModel)
		}
		if _, elErr := ls.checkMemberExecutionEligibilityLocked(mem, effectiveTask, mem.Role == RoleVerifier, snapModel, lbl, reqName); elErr != nil {
			return "ineligible:" + elErr.Error(), false, liveModelEnum
		}
	} else {
		if _, elErr := ls.checkMemberExecutionEligibilityLocked(mem, effectiveTask, mem.Role == RoleVerifier); elErr != nil {
			return "ineligible:" + elErr.Error(), false, liveModelEnum
		}
	}
	return "", false, liveModelEnum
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
	baseCP := cloneRemoteTaskProgressSnapshot(snap)
	baseCP.SwarmID = swarmID
	baseCP.MemberName = normMem
	baseCP.TaskName = strings.TrimSpace(baseCP.TaskName)
	baseCP.ConvID = strings.TrimSpace(baseCP.ConvID)
	baseCP.Peer = strings.TrimSpace(baseCP.Peer)
	baseCP.CurrentModelEnum = strings.TrimSpace(baseCP.CurrentModelEnum)
	baseCP.PolicySHA = strings.TrimSpace(baseCP.PolicySHA)
	baseCP.ModelAttestation = strings.TrimSpace(baseCP.ModelAttestation)
	if c.mgr != nil {
		if ls, err := c.mgr.getLiveShallow(swarmID); err == nil && ls != nil {
			ls.mu.RLock()
			if mem := ls.aggregate.Member(normMem); mem != nil && isComlinkMember(mem) && strings.TrimSpace(mem.ConversationID) != "" {
				// Normalize remote cascade UUIDs onto the parent's canonical comlink:*
				// MemberRecord.ConversationID so RecordRemoteTokenUsage, activity touches,
				// sameRun matching, and latestRemoteUsage all agree on the same key.
				baseCP.ConvID = strings.TrimSpace(mem.ConversationID)
			}
			ls.mu.RUnlock()
		}
	}

	now := c.nowUTC()
	key := remoteMemberKey{swarmID: swarmID, memberName: normMem}
	scKey := swarmID + ":" + normMem
	var (
		res    mergedRemoteProgress
		stored bool
	)
	for range 8 {
		c.mu.Lock()
		prev := cloneRemoteProgressState(c.remoteProgress[key])
		c.mu.Unlock()

		var prevVer uint64
		if prev != nil {
			prevVer = prev.version
		}
		cand := mergeRemoteProgress(baseCP, prev, now)
		if cand.hasExecution && !cand.snap.Killed {
			reason, mixed, liveModelEnum := c.validateRemoteProgressLive(cand.snap, "", true)
			if cand.modelChangedFromPrev && (liveModelEnum == "" || !strings.EqualFold(cand.snap.CurrentModelEnum, liveModelEnum)) {
				cand.snap.MixedChain = true
				cand.snap.EligibilityStale = true
				cand.snap.IneligibleReason = nonEmpty(cand.snap.IneligibleReason, "mixed_chain_model_drift")
			}
			if reason != "" {
				cand.snap.EligibilityStale = true
				cand.snap.IneligibleReason = nonEmpty(cand.snap.IneligibleReason, reason)
				if mixed {
					cand.snap.MixedChain = true
				}
			}
		} else if !cand.hasExecution {
			// Still enforce PolicySHA consistency and mark non-execution usage-only frames
			// stale so they can never be promoted without fresh execution evidence.
			if wantSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA()); cand.snap.PolicySHA != "" && (wantSHA == "" || cand.snap.PolicySHA != wantSHA) {
				cand.snap.EligibilityStale = true
				cand.snap.IneligibleReason = nonEmpty(cand.snap.IneligibleReason, "policy_sha_stale")
			}
		}

		c.mu.Lock()
		if c.remoteProgress == nil {
			c.remoteProgress = make(map[remoteMemberKey]*remoteProgressState)
		}
		cur := c.remoteProgress[key]
		var curVer uint64
		if cur != nil {
			curVer = cur.version
		}
		if curVer == prevVer {
			c.remoteProgress[key] = &remoteProgressState{
				snap:           cand.snap,
				usageUpdatedAt: cand.usageUpdatedAt,
				usage:          cand.usage,
				version:        curVer + 1,
				hasUsage:       cand.hasUsage,
				hasExecution:   cand.hasExecution,
			}
			if cand.snap.Killed {
				c.deletePendingSwitchLocked(scKey)
			}
			c.mu.Unlock()
			res = cand
			stored = true
			break
		}
		c.mu.Unlock()
	}
	if !stored {
		c.mu.Lock()
		if c.remoteProgress == nil {
			c.remoteProgress = make(map[remoteMemberKey]*remoteProgressState)
		}
		cur := c.remoteProgress[key]
		var curVer uint64
		if cur != nil {
			curVer = cur.version
		}
		cand := mergeRemoteProgress(baseCP, cur, now)
		cand.snap.EligibilityStale = true
		cand.snap.IneligibleReason = nonEmpty(cand.snap.IneligibleReason, "concurrent_progress_conflict")
		c.remoteProgress[key] = &remoteProgressState{
			snap:           cand.snap,
			usageUpdatedAt: cand.usageUpdatedAt,
			usage:          cand.usage,
			version:        curVer + 1,
			hasUsage:       cand.hasUsage,
			hasExecution:   cand.hasExecution,
		}
		if cand.snap.Killed {
			c.deletePendingSwitchLocked(scKey)
		}
		c.mu.Unlock()
		res = cand
	}

	if c.mgr != nil && res.snap.ConvID != "" {
		if res.hasUsage {
			totalTok := res.usage.InputTokens + res.usage.OutputTokens + res.usage.CacheReadTokens
			if totalTok > 0 {
				c.mgr.RecordRemoteTokenUsage(swarmID, res.snap.ConvID, uint64(totalTok))
			}
		}
		if !res.usageOnly && !res.snap.Killed && res.snap.StepCount > res.prevStep {
			c.mgr.touchMemberActivityAtomic(swarmID, normMem, res.snap.ConvID, now)
			c.mgr.touchSubtreeActivity(swarmID, now)
		}
	}
	if !res.usageOnly && res.hasExecution && !res.snap.Killed && !res.snap.EligibilityStale && !res.snap.MixedChain &&
		!res.snap.ReportingWork && !res.snap.ActiveMutatingTool && !res.snap.ActivePlannerResponse &&
		res.snap.WaitingStepCount == 0 && c.isRemoteProgressFresh(res.snap, now) {
		if c.hasPendingSwitch(scKey) {
			c.maybeFlushPendingSwitch(nil, scKey)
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
	in := DecideRemoteProgressRunnableInput{
		Killed:        snap.Killed,
		ReportingWork: snap.ReportingWork,
		WaitingSteps:  uint64(max(0, snap.WaitingStepCount)),
	}
	status := faritext.Substring(strings.ToUpper(strings.TrimSpace(snap.Status)))
	for _, window := range faritext.Windows(status, len("RUNNING")-1) {
		in.Status = window
		runnable, err := DecideRemoteProgressRunnable(in)
		if err != nil {
			return false
		}
		if runnable {
			return true
		}
	}
	return false
}

// latestFreshRemoteProgress is called by off-lock callers (e.g. watch_probe)
// and performs blocking hydration/refresh; callers holding ls.mu must use
// latestFreshRemoteProgressForTask or hasFreshRemoteProgress (non-blocking) or
// the *Locked variants.
func (c *dynamicModelController) latestFreshRemoteProgress(swarmID, memberName string) (RemoteTaskProgressSnapshot, bool) {
	return c.latestFreshRemoteProgressForTaskUnlocked(swarmID, memberName, "", 0)
}

func (c *dynamicModelController) latestFreshRemoteProgressForTask(swarmID, memberName, taskName string, gen uint64) (RemoteTaskProgressSnapshot, bool) {
	return c.latestFreshRemoteProgressForTaskInternal(nil, swarmID, memberName, taskName, gen, false)
}

// latestFreshRemoteProgressForTaskUnlocked performs blocking hydration and child
// parent-snapshot refresh; callers MUST NOT hold c.mu, m.mu, or ls.mu.
func (c *dynamicModelController) latestFreshRemoteProgressForTaskUnlocked(swarmID, memberName, taskName string, gen uint64) (RemoteTaskProgressSnapshot, bool) {
	return c.latestFreshRemoteProgressForTaskInternal(nil, swarmID, memberName, taskName, gen, true)
}

// latestFreshRemoteProgressForTaskLocked validates against an already-locked
// (ls.mu R or W) hydrated liveSwarm without re-acquiring m.mu or ls.mu.
func (c *dynamicModelController) latestFreshRemoteProgressForTaskLocked(ls *liveSwarm, swarmID, memberName, taskName string, gen uint64) (RemoteTaskProgressSnapshot, bool) {
	if ls == nil {
		return RemoteTaskProgressSnapshot{}, false
	}
	return c.latestFreshRemoteProgressForTaskInternal(ls, swarmID, memberName, taskName, gen, false)
}

func (c *dynamicModelController) latestFreshRemoteProgressForTaskInternal(lockedLS *liveSwarm, swarmID, memberName, taskName string, gen uint64, allowBlocking bool) (RemoteTaskProgressSnapshot, bool) {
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
	var (
		snap    RemoteTaskProgressSnapshot
		found   bool
		hasExec bool
	)
	if st != nil {
		snap = cloneRemoteTaskProgressSnapshot(st.snap)
		found = true
		hasExec = st.hasExecution
	}
	c.mu.Unlock()
	if !found || !hasExec || snap.Killed || !c.isRemoteProgressFresh(snap, now) || snap.EligibilityStale || snap.MixedChain {
		return RemoteTaskProgressSnapshot{}, false
	}
	if taskName != "" && snap.TaskName != "" && sanitizeName(snap.TaskName) != sanitizeName(taskName) {
		return RemoteTaskProgressSnapshot{}, false
	}
	if gen > 0 && snap.Generation > 0 && snap.Generation != gen {
		return RemoteTaskProgressSnapshot{}, false
	}
	if lockedLS != nil {
		if reason, _, _ := validateRemoteProgressWithSwarmLocked(lockedLS, snap, taskName, strings.TrimSpace(modelguide.EligibilityPolicySHA())); reason != "" {
			return RemoteTaskProgressSnapshot{}, false
		}
		return snap, true
	}
	if reason, _, _ := c.validateRemoteProgressLive(snap, taskName, allowBlocking); reason != "" {
		return RemoteTaskProgressSnapshot{}, false
	}
	return snap, true
}

func (c *dynamicModelController) hasFreshRemoteProgress(swarmID, memberName string) bool {
	snap, ok := c.latestFreshRemoteProgressForTask(swarmID, memberName, "", 0)
	return ok && remoteProgressRunnableForTaper(snap)
}

func (c *dynamicModelController) hasFreshRemoteProgressLocked(ls *liveSwarm, swarmID, memberName string) bool {
	snap, ok := c.latestFreshRemoteProgressForTaskLocked(ls, swarmID, memberName, "", 0)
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
		CascadeID:             nonEmpty(snap.ConvID, fallbackConvID),
		Status:                nonEmpty(snap.Status, "CASCADE_RUN_STATUS_RUNNING"),
		LastReplyExcerpt:      snap.LastReplyExcerpt,
		LastError:             snap.LastError,
		StepCount:             snap.StepCount,
		ReadSteps:             snap.ReadSteps,
		EditSteps:             snap.EditSteps,
		CommandSteps:          snap.CommandSteps,
		MCPSteps:              snap.MCPSteps,
		ErrorSteps:            snap.ErrorSteps,
		RecentErrors:          snap.RecentErrors,
		WaitingStepCount:      snap.WaitingStepCount,
		CheckpointCount:       snap.CheckpointCount,
		LastCheckpointStep:    snap.LastCheckpointStep,
		StepsSinceCheckpoint:  snap.StepsSinceCheckpoint,
		ActiveMutatingTool:    snap.ActiveMutatingTool,
		ActivePlannerResponse: snap.ActivePlannerResponse,
		ReportingWork:         snap.ReportingWork,
		ContractToolCalled:    snap.ContractToolCalled,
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

func isComlinkMember(mem *MemberRecord) bool {
	return mem != nil && (mem.Transport == TransportComlink || isComlinkConvID(mem.ConversationID))
}
