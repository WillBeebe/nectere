package swarm

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
)

// ContextActionOwner identifies which subsystem currently holds the single-owner
// serialization lease for a conversation/task session.
type ContextActionOwner string

const (
	ActionOwnerSupervisor     ContextActionOwner = "supervisor"
	ActionOwnerCompact        ContextActionOwner = "compact"
	ActionOwnerTaper          ContextActionOwner = "taper"
	ActionOwnerContextElastic ContextActionOwner = "context_elastic"
	ActionOwnerRotation       ContextActionOwner = "rotation"
	ActionOwnerRemote         ContextActionOwner = "remote"
)

// ContextActionPreconditions captures live session safety and fence metadata
// checked before acquiring or committing any mutating context/model action.
type ContextActionPreconditions struct {
	SwarmID             string
	TaskName            string
	MemberName          string
	ConvID              string
	Role                string
	Arm                 contextelastic.ArmID
	Generation          uint64
	PolicyRevision      string
	ReportingWork       bool
	Reported            bool
	PendingReviewOrVote bool
	Streaming           bool
	IsPiggyback         bool
	TargetModel         string
	StepKey             string
}

// ContextActionTicket represents an exclusive single-owner lock for a session.
// Callers must always call Release / CommitAndRelease (including on abort paths).
type ContextActionTicket struct {
	TicketID       uint64
	ScopeKey       string
	TaskKey        string
	ConvID         string
	SwarmID        string
	TaskName       string
	MemberName     string
	Owner          ContextActionOwner
	Action         contextelastic.ActionKind
	Arm            contextelastic.ArmID
	Generation     uint64
	PolicyRevision string
	PolicyEpoch    uint64
	DecisionID     string
	IsPiggyback    bool
	Pending        bool
	CheckpointKey  string
	AcquiredAt     time.Time

	released atomic.Bool
}

// ContextActionGate serializes all standalone compaction, model-switch
// piggyback compaction, watchdog interruption, context-elastic, rotation, and
// remote actions per session so concurrent controllers never mutate the same
// conversation simultaneously.
type ContextActionGate struct {
	mu               sync.Mutex
	nextTicketID     uint64
	closed           bool
	policyRev        string
	policyEpoch      uint64
	rollout          *contextelastic.RolloutController
	leasesByScope    map[string]*ContextActionTicket
	leasesByTask     map[string]*ContextActionTicket
	pendingActions   map[uint64]*ContextActionTicket
	unresolvedByConv map[string]contextelastic.EffectReceipt
	highestGenByTask map[string]uint64
	checkpointSeen   map[string]struct{}
}

// NewContextActionGate creates a single-owner gate defaulting to ModeOff.
func NewContextActionGate(rolloutCfg contextelastic.RolloutConfig) (*ContextActionGate, error) {
	if strings.TrimSpace(string(rolloutCfg.Mode)) == "" {
		rolloutCfg.Mode = contextelastic.ModeOff
	}
	if strings.TrimSpace(rolloutCfg.PolicyRevision) == "" {
		rolloutCfg.PolicyRevision = "pol_baseline_v1"
	}
	rc, err := contextelastic.NewRolloutController(rolloutCfg)
	if err != nil {
		return nil, err
	}
	return &ContextActionGate{
		policyRev:        rolloutCfg.PolicyRevision,
		policyEpoch:      1,
		rollout:          rc,
		leasesByScope:    make(map[string]*ContextActionTicket),
		leasesByTask:     make(map[string]*ContextActionTicket),
		pendingActions:   make(map[uint64]*ContextActionTicket),
		unresolvedByConv: make(map[string]contextelastic.EffectReceipt),
		highestGenByTask: make(map[string]uint64),
		checkpointSeen:   make(map[string]struct{}),
	}, nil
}

func (g *ContextActionGate) canonicalKeys(swarmID, convID, taskName, memberName string) (scopeKey, taskKey string) {
	conv := strings.TrimSpace(convID)
	task := sanitizeName(strings.TrimSpace(taskName))
	mem := normalizeMemberName(memberName)
	if conv != "" {
		scopeKey = conv
	} else {
		scopeKey = fmt.Sprintf("%s:%s:%s", swarmID, task, mem)
	}
	if task != "" || mem != "" {
		taskKey = fmt.Sprintf("%s:%s:%s", swarmID, task, mem)
	}
	return scopeKey, taskKey
}

// CheckArmAllows verifies whether arm permits action (both standalone and
// model-switch piggyback compaction). Arms A and B explicitly forbid both
// standalone compaction and model-switch piggyback compaction.
func CheckArmAllows(arm contextelastic.ArmID, action contextelastic.ActionKind, isPiggyback bool) (bool, contextelastic.ReasonCode) {
	if arm == "" {
		return true, contextelastic.ReasonOK
	}
	mask, err := contextelastic.ArmMaskFor(arm)
	if err != nil {
		return false, contextelastic.ReasonArmDisallowed
	}
	if isPiggyback {
		if mask.ProductionRef {
			return true, contextelastic.ReasonOK
		}
		if mask.ModelTaper && mask.ContextManage && mask.AllowsAction(contextelastic.ActionJointTransition) {
			return true, contextelastic.ReasonOK
		}
		return false, contextelastic.ReasonArmDisallowed
	}
	if !mask.AllowsAction(action) {
		return false, contextelastic.ReasonArmDisallowed
	}
	return true, contextelastic.ReasonOK
}

// PolicyRevision returns the current hot-reloadable policy revision and monotonic epoch.
func (g *ContextActionGate) PolicyRevision() (string, uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.policyRev, g.policyEpoch
}

// UpdatePolicyRevision atomically bumps the gate's policy revision & epoch and
// synchronizes RolloutController toggles when not emergency-stopped.
func (g *ContextActionGate) UpdatePolicyRevision(rev string, mode contextelastic.Mode, toggles contextelastic.FeatureToggles) uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	trimmed := strings.TrimSpace(rev)
	if trimmed != "" && trimmed != g.policyRev {
		g.policyRev = trimmed
	}
	g.policyEpoch++
	if g.rollout != nil {
		_, _, stopped := g.rollout.State()
		if !stopped {
			if err := g.rollout.ClearEmergencyStop(nonEmpty(trimmed, g.policyRev), mode.OrDefault(), toggles); err != nil {
				// Best effort keep rollout state monotonic even if clear was no-op.
				_ = err
			}
		}
	}
	return g.policyEpoch
}

// CanPiggybackCompact verifies ArmMask and live session fences (emergency stop,
// unresolved ambiguous RPC, concurrent owner, stale gen, pending review/ballot)
// without acquiring an exclusive lock.
func (g *ContextActionGate) CanPiggybackCompact(pre ContextActionPreconditions) (bool, contextelastic.ReasonCode) {
	if pre.Arm != "" {
		if ok, reason := CheckArmAllows(pre.Arm, contextelastic.ActionCompact, true); !ok {
			return false, reason
		}
	}
	if g == nil {
		return true, contextelastic.ReasonOK
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.canProceedLocked(pre)
}

func (g *ContextActionGate) canProceedLocked(pre ContextActionPreconditions) (bool, contextelastic.ReasonCode) {
	if g.closed {
		return false, contextelastic.ReasonEmergencyStop
	}
	if g.rollout != nil {
		_, _, stopped := g.rollout.State()
		if stopped {
			return false, contextelastic.ReasonEmergencyStop
		}
	}
	scopeKey, taskKey := g.canonicalKeys(pre.SwarmID, pre.ConvID, pre.TaskName, pre.MemberName)
	if scopeKey != "" {
		if _, blocked := g.unresolvedByConv[scopeKey]; blocked {
			return false, contextelastic.ReasonAmbiguousOutcome
		}
	}
	if pre.PolicyRevision != "" && pre.PolicyRevision != g.policyRev {
		return false, contextelastic.ReasonStaleRevision
	}
	if pre.ReportingWork || pre.Reported {
		return false, contextelastic.ReasonUnsafeBoundary
	}
	if pre.PendingReviewOrVote {
		return false, contextelastic.ReasonPendingReviewOrVote
	}
	if pre.Streaming {
		return false, contextelastic.ReasonStreamingActive
	}
	if taskKey != "" && pre.Generation > 0 {
		if prev := g.highestGenByTask[taskKey]; prev > 0 && pre.Generation < prev {
			return false, contextelastic.ReasonStaleRevision
		}
	}
	if scopeKey != "" && g.leasesByScope[scopeKey] != nil {
		return false, contextelastic.ReasonUnsafeBoundary
	}
	if taskKey != "" && g.leasesByTask[taskKey] != nil {
		return false, contextelastic.ReasonUnsafeBoundary
	}
	return true, contextelastic.ReasonOK
}

// ObserveGeneration updates the highest observed task generation for stale-gen fencing.
func (g *ContextActionGate) ObserveGeneration(swarmID, taskName, memberName string, gen uint64) {
	if g == nil || gen == 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	_, taskKey := g.canonicalKeys(swarmID, "", taskName, memberName)
	if taskKey != "" && gen > g.highestGenByTask[taskKey] {
		g.highestGenByTask[taskKey] = gen
	}
}

// TryAcquire acquires the exclusive single-owner lock for a session mutation.
func (g *ContextActionGate) TryAcquire(owner ContextActionOwner, action contextelastic.ActionKind, decisionID string, pre ContextActionPreconditions) (*ContextActionTicket, contextelastic.ReasonCode, error) {
	if pre.Arm != "" {
		if ok, reason := CheckArmAllows(pre.Arm, action, pre.IsPiggyback); !ok {
			return nil, reason, nil
		}
	}
	if g == nil {
		return &ContextActionTicket{Owner: owner, Action: action, Arm: pre.Arm}, contextelastic.ReasonOK, nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	if ok, reason := g.canProceedLocked(pre); !ok {
		return nil, reason, nil
	}
	scopeKey, taskKey := g.canonicalKeys(pre.SwarmID, pre.ConvID, pre.TaskName, pre.MemberName)
	if taskKey != "" && pre.Generation > g.highestGenByTask[taskKey] {
		g.highestGenByTask[taskKey] = pre.Generation
	}
	g.nextTicketID++
	t := &ContextActionTicket{
		TicketID:       g.nextTicketID,
		ScopeKey:       scopeKey,
		TaskKey:        taskKey,
		ConvID:         strings.TrimSpace(pre.ConvID),
		SwarmID:        pre.SwarmID,
		TaskName:       pre.TaskName,
		MemberName:     normalizeMemberName(pre.MemberName),
		Owner:          owner,
		Action:         action,
		Arm:            pre.Arm,
		Generation:     pre.Generation,
		PolicyRevision: g.policyRev,
		PolicyEpoch:    g.policyEpoch,
		DecisionID:     decisionID,
		IsPiggyback:    pre.IsPiggyback,
		AcquiredAt:     time.Now().UTC(),
	}
	if scopeKey != "" {
		g.leasesByScope[scopeKey] = t
	}
	if taskKey != "" {
		g.leasesByTask[taskKey] = t
	}
	return t, contextelastic.ReasonOK, nil
}

// BeginPending registers a pending/deferred action (such as remote dispatch or
// queued step-boundary action) that must be re-validated on ResumePending before committing.
func (g *ContextActionGate) BeginPending(owner ContextActionOwner, action contextelastic.ActionKind, decisionID string, pre ContextActionPreconditions) (*ContextActionTicket, contextelastic.ReasonCode) {
	if pre.Arm != "" {
		if ok, reason := CheckArmAllows(pre.Arm, action, pre.IsPiggyback); !ok {
			return nil, reason
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if ok, reason := g.canProceedLocked(pre); !ok {
		return nil, reason
	}
	scopeKey, taskKey := g.canonicalKeys(pre.SwarmID, pre.ConvID, pre.TaskName, pre.MemberName)
	g.nextTicketID++
	t := &ContextActionTicket{
		TicketID:       g.nextTicketID,
		ScopeKey:       scopeKey,
		TaskKey:        taskKey,
		ConvID:         strings.TrimSpace(pre.ConvID),
		SwarmID:        pre.SwarmID,
		TaskName:       pre.TaskName,
		MemberName:     normalizeMemberName(pre.MemberName),
		Owner:          owner,
		Action:         action,
		Arm:            pre.Arm,
		Generation:     pre.Generation,
		PolicyRevision: g.policyRev,
		PolicyEpoch:    g.policyEpoch,
		DecisionID:     decisionID,
		IsPiggyback:    pre.IsPiggyback,
		Pending:        true,
		AcquiredAt:     time.Now().UTC(),
	}
	g.pendingActions[t.TicketID] = t
	return t, contextelastic.ReasonOK
}

// ResumePending promotes a previously staged pending action into an exclusive
// active lease if all fences, policy revision, and generation checks still match.
func (g *ContextActionGate) ResumePending(ticketID uint64, curPre ContextActionPreconditions) (*ContextActionTicket, contextelastic.ReasonCode) {
	g.mu.Lock()
	defer g.mu.Unlock()
	t, ok := g.pendingActions[ticketID]
	if !ok {
		return nil, contextelastic.ReasonStaleRevision
	}
	delete(g.pendingActions, ticketID)
	if t.PolicyEpoch != g.policyEpoch || t.PolicyRevision != g.policyRev {
		return nil, contextelastic.ReasonStaleRevision
	}
	if curPre.Generation != 0 && t.Generation != 0 && curPre.Generation != t.Generation {
		return nil, contextelastic.ReasonStaleRevision
	}
	if curPre.Arm == "" {
		curPre.Arm = t.Arm
	}
	if okArm, reason := CheckArmAllows(curPre.Arm, t.Action, t.IsPiggyback); !okArm {
		return nil, reason
	}
	curPre.PolicyRevision = g.policyRev
	if okFence, reason := g.canProceedLocked(curPre); !okFence {
		return nil, reason
	}
	t.Pending = false
	if t.ScopeKey != "" {
		g.leasesByScope[t.ScopeKey] = t
	}
	if t.TaskKey != "" {
		g.leasesByTask[t.TaskKey] = t
	}
	return t, contextelastic.ReasonOK
}

// VerifyCommitFence validates right before external side-effect dispatch/commit
// that ticket still owns the session lock and no hot reload, emergency stop,
// report, stale generation, pending ballot, or shutdown intervened.
func (g *ContextActionGate) VerifyCommitFence(ticket *ContextActionTicket, currentGen uint64, reported, pendingReviewOrVote, streaming bool) (bool, contextelastic.ReasonCode) {
	if ticket == nil || ticket.released.Load() {
		return false, contextelastic.ReasonStaleRevision
	}
	if g == nil {
		return !reported && !pendingReviewOrVote && !streaming, contextelastic.ReasonOK
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.closed {
		return false, contextelastic.ReasonEmergencyStop
	}
	if g.rollout != nil {
		_, _, stopped := g.rollout.State()
		if stopped {
			return false, contextelastic.ReasonEmergencyStop
		}
	}
	if ticket.PolicyEpoch != g.policyEpoch || ticket.PolicyRevision != g.policyRev {
		return false, contextelastic.ReasonStaleRevision
	}
	if currentGen > 0 && ticket.Generation > 0 && currentGen != ticket.Generation {
		return false, contextelastic.ReasonStaleRevision
	}
	if ticket.TaskKey != "" && currentGen > 0 && g.highestGenByTask[ticket.TaskKey] > currentGen {
		return false, contextelastic.ReasonStaleRevision
	}
	if reported {
		return false, contextelastic.ReasonUnsafeBoundary
	}
	if pendingReviewOrVote {
		return false, contextelastic.ReasonPendingReviewOrVote
	}
	if streaming {
		return false, contextelastic.ReasonStreamingActive
	}
	if ticket.ScopeKey != "" && g.leasesByScope[ticket.ScopeKey] != ticket {
		return false, contextelastic.ReasonStaleRevision
	}
	if ticket.ScopeKey != "" {
		if _, blocked := g.unresolvedByConv[ticket.ScopeKey]; blocked {
			return false, contextelastic.ReasonAmbiguousOutcome
		}
	}
	return true, contextelastic.ReasonOK
}

func checkpointKey(swarmID, taskName string, gen uint64, stepKey string) string {
	return fmt.Sprintf("%s:%s:g%d:%s", swarmID, sanitizeName(taskName), gen, strings.TrimSpace(stepKey))
}

// ReserveCheckpointOnce atomically claims an idempotency token for a
// checkpoint so concurrent triggers cannot emit duplicate checkpoints on the
// same (swarm, task, gen, stepKey). Returns false if already reserved.
func (g *ContextActionGate) ReserveCheckpointOnce(swarmID, taskName string, gen uint64, stepKey string) bool {
	if g == nil {
		return true
	}
	key := checkpointKey(swarmID, taskName, gen, stepKey)
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, dup := g.checkpointSeen[key]; dup {
		return false
	}
	g.checkpointSeen[key] = struct{}{}
	return true
}

// ReserveTicketCheckpoint atomically reserves a checkpoint idempotency token
// bound to ticket. If ticket later releases without confirmation or ambiguity
// (Release / EffectFailed), CommitAndRelease atomically unreserves the key so
// transient failures do not permanently burn the sequence slot.
func (g *ContextActionGate) ReserveTicketCheckpoint(ticket *ContextActionTicket, swarmID, taskName string, gen uint64, stepKey string) bool {
	if g == nil {
		return true
	}
	key := checkpointKey(swarmID, taskName, gen, stepKey)
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, dup := g.checkpointSeen[key]; dup {
		return false
	}
	g.checkpointSeen[key] = struct{}{}
	if ticket != nil {
		ticket.CheckpointKey = key
	}
	return true
}

// ReleaseTicketCheckpoint explicitly unreserves a checkpoint token bound to
// ticket (for example, when a piggyback compaction was skipped while its parent
// model switch succeeded).
func (g *ContextActionGate) ReleaseTicketCheckpoint(ticket *ContextActionTicket) {
	if g == nil || ticket == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if ticket.CheckpointKey != "" {
		delete(g.checkpointSeen, ticket.CheckpointKey)
		ticket.CheckpointKey = ""
	}
}

// CommitAndRelease releases ticket and records the final EffectReceipt.
// If receipt.State == EffectUnknown (ambiguous RPC), further mutating actions on
// the session remain fenced until ReconcileAmbiguousReceipt is called.
// On EffectFailed or nil receipt (pre-commit abort), any checkpoint token bound
// to ticket is atomically released so retries can reuse that sequence key.
func (g *ContextActionGate) CommitAndRelease(ticket *ContextActionTicket, receipt *contextelastic.EffectReceipt) {
	if ticket == nil || !ticket.released.CompareAndSwap(false, true) {
		return
	}
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	if ticket.ScopeKey != "" && g.leasesByScope[ticket.ScopeKey] == ticket {
		delete(g.leasesByScope, ticket.ScopeKey)
	}
	if ticket.TaskKey != "" && g.leasesByTask[ticket.TaskKey] == ticket {
		delete(g.leasesByTask, ticket.TaskKey)
	}
	keepCheckpoint := false
	if receipt != nil {
		cp := normalizeGateReceipt(*receipt, ticket)
		if cp.State == contextelastic.EffectUnknown {
			keepCheckpoint = true
			if ticket.ScopeKey != "" {
				g.unresolvedByConv[ticket.ScopeKey] = cp
			}
			if g.rollout != nil {
				_, _, _ = g.rollout.TriggerEmergencyStop("ambiguous_rpc", []contextelastic.EffectReceipt{cp}, cp.RecordedAt)
			}
		} else if cp.State == contextelastic.EffectConfirmed {
			keepCheckpoint = true
			if g.rollout != nil {
				_ = g.rollout.RecordConfirmedEffect(cp)
			}
		}
	}
	if !keepCheckpoint && ticket.CheckpointKey != "" {
		delete(g.checkpointSeen, ticket.CheckpointKey)
		ticket.CheckpointKey = ""
	}
}

// Release releases ticket cleanly without a persistent receipt.
func (g *ContextActionGate) Release(ticket *ContextActionTicket) {
	g.CommitAndRelease(ticket, nil)
}

// MarkAmbiguous records an uncertain/ambiguous RPC outcome for convID and fences
// subsequent mutations on that conversation until reconciled.
func (g *ContextActionGate) MarkAmbiguous(convID, swarmID string, action contextelastic.ActionKind, decisionID string, now time.Time) (contextelastic.EffectReceipt, error) {
	if g == nil {
		return contextelastic.EffectReceipt{}, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	scopeKey, _ := g.canonicalKeys(swarmID, convID, "", "")
	receipt := normalizeGateReceipt(contextelastic.EffectReceipt{
		SchemaVersion:      contextelastic.SchemaVersion,
		ReceiptID:          contextelastic.OpaqueToken("rcpt", fmt.Sprintf("%s:%s:%d", scopeKey, decisionID, now.UnixNano()), true),
		DecisionID:         nonEmpty(decisionID, "dec_ambiguous"),
		ScopeID:            nonEmpty(swarmID, "scope_default"),
		Action:             action,
		State:              contextelastic.EffectUnknown,
		Reason:             contextelastic.ReasonAmbiguousOutcome,
		Mode:               contextelastic.ModeActive,
		Arm:                contextelastic.ArmH,
		HostSurface:        contextelastic.HostAntigravity,
		Metering:           contextelastic.MeteringToken,
		Source:             "swarm_gate",
		ObservationHorizon: "immediate",
		RecordedAt:         now.UTC(),
	}, nil)
	g.mu.Lock()
	if scopeKey != "" {
		g.unresolvedByConv[scopeKey] = receipt
	}
	rc := g.rollout
	g.mu.Unlock()
	if rc != nil {
		_, _, err := rc.TriggerEmergencyStop("ambiguous_rpc", []contextelastic.EffectReceipt{receipt}, now.UTC())
		if err != nil {
			return receipt, err
		}
	}
	return receipt, nil
}

// ReconcileAmbiguousReceipt marks an ambiguous/uncertain receipt resolved with
// its terminal state and lifts the per-conversation ambiguity quarantine.
func (g *ContextActionGate) ReconcileAmbiguousReceipt(convID, receiptID string, terminal contextelastic.EffectState, handoffID string, now time.Time) (contextelastic.EffectReceipt, error) {
	if g == nil {
		return contextelastic.EffectReceipt{}, nil
	}
	g.mu.Lock()
	scopeKey, _ := g.canonicalKeys("", convID, "", "")
	if receiptID == "" && scopeKey != "" {
		receiptID = g.unresolvedByConv[scopeKey].ReceiptID
	}
	rc := g.rollout
	g.mu.Unlock()

	var resolved contextelastic.EffectReceipt
	if rc != nil && receiptID != "" {
		var err error
		resolved, err = rc.ResolveInFlightReceipt(receiptID, terminal, handoffID, now)
		if err != nil {
			return resolved, err
		}
	}
	g.mu.Lock()
	if scopeKey != "" {
		delete(g.unresolvedByConv, scopeKey)
	}
	g.mu.Unlock()
	return resolved, nil
}

// TriggerEmergencyStop freezes all future proposals and moves all currently
// in-flight leases into RolloutController reconciliation (marking in-flight
// native compacts EffectUnknown) while preserving explicit retrieval of
// still-authorized handles until expiry.
func (g *ContextActionGate) TriggerEmergencyStop(reason string, now time.Time) (contextelastic.RollbackReconciliation, error) {
	if g == nil || g.rollout == nil {
		return contextelastic.RollbackReconciliation{}, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	g.mu.Lock()
	var inFlight []contextelastic.EffectReceipt
	for _, t := range g.leasesByScope {
		if t == nil {
			continue
		}
		state := contextelastic.EffectDispatched
		if t.Action == contextelastic.ActionCompact {
			state = contextelastic.EffectDispatched
		}
		inFlight = append(inFlight, normalizeGateReceipt(contextelastic.EffectReceipt{
			SchemaVersion:      contextelastic.SchemaVersion,
			ReceiptID:          fmt.Sprintf("rcpt_inflight_%d", t.TicketID),
			DecisionID:         nonEmpty(t.DecisionID, fmt.Sprintf("dec_%d", t.TicketID)),
			ScopeID:            nonEmpty(t.SwarmID, "scope_default"),
			Action:             t.Action,
			State:              state,
			Reason:             contextelastic.ReasonEmergencyStop,
			Mode:               contextelastic.ModeActive,
			Arm:                orDefaultArm(t.Arm),
			HostSurface:        contextelastic.HostAntigravity,
			Metering:           contextelastic.MeteringToken,
			Source:             "swarm_gate",
			ObservationHorizon: "immediate",
			RecordedAt:         now,
		}, t))
	}
	// Clear pending staged actions so none can later promote across the stop fence.
	clear(g.pendingActions)
	rc := g.rollout
	g.mu.Unlock()

	_, recon, err := rc.TriggerEmergencyStop(reason, inFlight, now)
	return recon, err
}

// ClearEmergencyStop lifts an emergency stop after in-flight receipts have been
// reconciled and transitions RolloutController to targetMode/newPolicyRev.
func (g *ContextActionGate) ClearEmergencyStop(newPolicyRev string, targetMode contextelastic.Mode, toggles contextelastic.FeatureToggles) error {
	if g == nil || g.rollout == nil {
		return nil
	}
	if err := g.rollout.ClearEmergencyStop(newPolicyRev, targetMode, toggles); err != nil {
		return err
	}
	g.mu.Lock()
	if strings.TrimSpace(newPolicyRev) != "" {
		g.policyRev = strings.TrimSpace(newPolicyRev)
	}
	g.policyEpoch++
	g.mu.Unlock()
	return nil
}

func normalizeRetrievalScopeID(scopeID string) string {
	trimmed := strings.TrimSpace(scopeID)
	if trimmed == "" {
		return scopeID
	}
	if err := contextelastic.ValidateOpaqueToken("scope_id", scopeID, true); err != nil {
		return contextelastic.OpaqueToken("scope", scopeID, false)
	}
	return scopeID
}

// RegisterRetrievalHandle registers a ScopeHandle with the gate's RolloutController
// so explicit retrieval remains permitted even under emergency stop or off mode.
func (g *ContextActionGate) RegisterRetrievalHandle(h contextelastic.ScopeHandle) error {
	if g == nil || g.rollout == nil {
		return fmt.Errorf("rollout controller unavailable")
	}
	h.ScopeID = normalizeRetrievalScopeID(h.ScopeID)
	return g.rollout.RegisterHandle(h)
}

// CanRetrieveHandle reports whether explicit retrieval of handleID is authorized
// at now (strictly preserved during ModeOff and emergency stops until ExpiresAt).
func (g *ContextActionGate) CanRetrieveHandle(now time.Time, scopeID, role, purpose, handleID string) (contextelastic.ScopeHandle, bool, contextelastic.ReasonCode) {
	if g == nil || g.rollout == nil {
		return contextelastic.ScopeHandle{}, false, contextelastic.ReasonAuthorityDenied
	}
	normScopeID := normalizeRetrievalScopeID(scopeID)
	h, err := g.rollout.CanRetrieveHandle(handleID, now, normScopeID, role, purpose)
	if err != nil {
		return contextelastic.ScopeHandle{}, false, contextelastic.ReasonAuthorityDenied
	}
	return h, true, contextelastic.ReasonOK
}

// Close fences new acquisitions and clears pending actions on controller shutdown.
func (g *ContextActionGate) Close(now time.Time) {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.closed = true
	clear(g.pendingActions)
	hasInFlight := len(g.leasesByScope) > 0 || len(g.leasesByTask) > 0
	g.mu.Unlock()
	if hasInFlight {
		_, _ = g.TriggerEmergencyStop("shutdown", now)
	}
}

func orDefaultArm(arm contextelastic.ArmID) contextelastic.ArmID {
	if arm.Valid() {
		return arm
	}
	return contextelastic.ArmProductionRef
}

func normalizeGateReceipt(in contextelastic.EffectReceipt, ticket *ContextActionTicket) contextelastic.EffectReceipt {
	cp := in
	cp.SchemaVersion = contextelastic.SchemaVersion
	if cp.ReceiptID == "" {
		if ticket != nil {
			cp.ReceiptID = fmt.Sprintf("rcpt_%d", ticket.TicketID)
		} else {
			cp.ReceiptID = "rcpt_gate"
		}
	}
	if cp.DecisionID == "" {
		if ticket != nil && ticket.DecisionID != "" {
			cp.DecisionID = ticket.DecisionID
		} else {
			cp.DecisionID = nonEmpty(cp.ReceiptID, "dec_gate")
		}
	}
	if err := contextelastic.ValidateOpaqueToken("receipt.decision_id", cp.DecisionID, true); err != nil {
		cp.DecisionID = contextelastic.OpaqueToken("dec", cp.DecisionID, false)
	}
	if cp.ScopeID == "" {
		if ticket != nil && ticket.SwarmID != "" {
			cp.ScopeID = ticket.SwarmID
		} else {
			cp.ScopeID = "scope_default"
		}
	}
	if err := contextelastic.ValidateOpaqueToken("receipt.scope_id", cp.ScopeID, true); err != nil {
		cp.ScopeID = contextelastic.OpaqueToken("scope", cp.ScopeID, false)
	}
	if cp.Source == "" {
		cp.Source = "swarm_gate"
	}
	if cp.ObservationHorizon == "" {
		cp.ObservationHorizon = "immediate"
	}
	if !cp.Action.Valid() {
		if ticket != nil && ticket.Action.Valid() {
			cp.Action = ticket.Action
		} else {
			cp.Action = contextelastic.ActionKeep
		}
	}
	if !cp.State.Valid() {
		cp.State = contextelastic.EffectUnchanged
	}
	if !cp.Reason.Valid() {
		cp.Reason = contextelastic.ReasonOK
	}
	cp.Mode = cp.Mode.OrDefault()
	cp.Arm = orDefaultArm(cp.Arm)
	if !cp.HostSurface.Valid() {
		cp.HostSurface = contextelastic.HostAntigravity
	}
	if !cp.Metering.Valid() {
		cp.Metering = contextelastic.MeteringToken
	}
	if cp.RecordedAt.IsZero() {
		cp.RecordedAt = time.Now().UTC()
	} else {
		cp.RecordedAt = cp.RecordedAt.UTC()
	}
	return cp
}
