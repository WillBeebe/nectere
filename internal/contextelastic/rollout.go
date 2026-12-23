package contextelastic

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// FeatureToggles independently gates each Context Elasticity mechanism.
// All toggles default false in ModeOff.
type FeatureToggles struct {
	Admission         bool `json:"admission"`
	Projection        bool `json:"projection"`
	NativeCompact     bool `json:"native_compact"`
	FreshAssignment   bool `json:"fresh_assignment"`
	RestorationAdvice bool `json:"restoration_advice"`
	JointDecisions    bool `json:"joint_decisions"`
	Affinity          bool `json:"affinity"`
}

// RolloutConfig configures rollout mode, feature toggles, cohort scope, and
// pinned revisions for RolloutController.
type RolloutConfig struct {
	Mode                   Mode           `json:"mode"`
	Toggles                FeatureToggles `json:"toggles"`
	PolicyRevision         string         `json:"policy_revision"`
	ModelRevision          string         `json:"model_revision"`
	AffectedCohort         string         `json:"affected_cohort"`
	CanaryHost             HostSurface    `json:"canary_host,omitempty"`
	CanaryRole             string         `json:"canary_role,omitempty"`
	LastLawfulProjectionID string         `json:"last_lawful_projection_id,omitempty"`
	LastLawfulHandoffID    string         `json:"last_lawful_handoff_id,omitempty"`
}

// DefaultRolloutConfig returns the fail-safe default configuration: ModeOff with
// all optimization toggles disabled.
func DefaultRolloutConfig() RolloutConfig {
	return RolloutConfig{
		Mode:           ModeOff,
		PolicyRevision: "pol_baseline_v1",
		ModelRevision:  "model_baseline_v1",
		AffectedCohort: "cohort_default",
	}
}

// EmergencyStopRecord captures a redacted audit entry for an emergency stop event.
type EmergencyStopRecord struct {
	Reason              string     `json:"reason"`
	AffectedCohort      string     `json:"affected_cohort"`
	ModelRevision       string     `json:"model_revision"`
	PriorPolicyRevision string     `json:"prior_policy_revision"`
	FencedPolicyRev     string     `json:"fenced_policy_revision"`
	FenceEpoch          uint64     `json:"fence_epoch"`
	LastConfirmedAction ActionKind `json:"last_confirmed_action,omitempty"`
	RecordedAt          time.Time  `json:"recorded_at"`
}

// RollbackReconciliation summarizes how in-flight receipts were reconciled
// during an emergency stop or rollback rehearsal.
type RollbackReconciliation struct {
	FencedPolicyRevision      string          `json:"fenced_policy_revision"`
	FenceEpoch                uint64          `json:"fence_epoch"`
	ReconciledReceipts        []EffectReceipt `json:"reconciled_receipts"`
	RestoredProjectionID      string          `json:"restored_projection_id,omitempty"`
	HandoffFallbackID         string          `json:"handoff_fallback_id,omitempty"`
	UncertainNativeCompacts   int             `json:"uncertain_native_compacts"`
	RequiresOperatorOrHandoff bool            `json:"requires_operator_or_handoff"`
	LegacyOwnerResumable      bool            `json:"legacy_owner_resumable"`
	ExplicitRetrievalActive   bool            `json:"explicit_retrieval_active"`
	RecordedAt                time.Time       `json:"recorded_at"`
}

// RolloutController manages mode gating, per-feature toggles, policy-revision
// fencing, emergency stop, rollback reconciliation, and always-on explicit
// retrieval for still-authorized ScopeHandles.
type RolloutController struct {
	mu                     sync.RWMutex
	cfg                    RolloutConfig
	fenceEpoch             uint64
	emergencyStopped       bool
	stopHistory            []EmergencyStopRecord
	outstandingHandles     map[string]ScopeHandle
	lastConfirmedAction    ActionKind
	lastLawfulProjectionID string
	lastLawfulHandoffID    string
	activeUnresolved       map[string]EffectReceipt
}

// NewRolloutController constructs a RolloutController, defaulting empty mode to ModeOff.
func NewRolloutController(cfg RolloutConfig) (*RolloutController, error) {
	cfg.Mode = cfg.Mode.OrDefault()
	if !cfg.Mode.Valid() {
		return nil, fmt.Errorf("%w: invalid rollout mode %q", ErrInvalidRecord, cfg.Mode)
	}
	if strings.TrimSpace(cfg.PolicyRevision) == "" {
		cfg.PolicyRevision = "pol_baseline_v1"
	}
	if err := validateRequiredOpaqueTokens([]opaqueField{
		{"rollout.policy_revision", cfg.PolicyRevision},
		{"rollout.affected_cohort", orDefaultToken(cfg.AffectedCohort, "cohort_default")},
	}); err != nil {
		return nil, err
	}
	cfg.AffectedCohort = orDefaultToken(cfg.AffectedCohort, "cohort_default")
	if cfg.ModelRevision == "" {
		cfg.ModelRevision = "model_baseline_v1"
	}
	if err := ValidateOpaqueToken("rollout.model_revision", cfg.ModelRevision, true); err != nil {
		return nil, err
	}
	if cfg.CanaryHost != "" && !cfg.CanaryHost.Valid() {
		return nil, fmt.Errorf("%w: invalid canary_host %q", ErrInvalidRecord, cfg.CanaryHost)
	}
	if cfg.CanaryRole != "" && !checkRoleValid(cfg.CanaryRole) {
		return nil, fmt.Errorf("%w: invalid canary_role %q", ErrInvalidRecord, cfg.CanaryRole)
	}
	if cfg.Mode == ModeOff {
		cfg.Toggles = FeatureToggles{}
	}
	return &RolloutController{
		cfg:                    cfg,
		fenceEpoch:             1,
		outstandingHandles:     make(map[string]ScopeHandle),
		lastLawfulProjectionID: cfg.LastLawfulProjectionID,
		lastLawfulHandoffID:    cfg.LastLawfulHandoffID,
		activeUnresolved:       make(map[string]EffectReceipt),
	}, nil
}

// State returns a snapshot of the current RolloutConfig, fence epoch, and emergency stop flag.
func (rc *RolloutController) State() (RolloutConfig, uint64, bool) {
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	return rc.cfg, rc.fenceEpoch, rc.emergencyStopped
}

// StopHistory returns copies of recorded emergency stop audit records.
func (rc *RolloutController) StopHistory() []EmergencyStopRecord {
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	return slices.Clone(rc.stopHistory)
}

// RegisterHandle tracks an outstanding authorized reference handle so explicit
// retrieval remains available until its expiry even if optimization is stopped.
func (rc *RolloutController) RegisterHandle(h ScopeHandle) error {
	if err := h.Validate(); err != nil {
		return err
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.outstandingHandles[h.HandleID] = h.Clone()
	return nil
}

// CanRetrieveHandle verifies that an already-referenced handle may still be
// retrieved explicitly. Explicit retrieval NEVER turns off due to ModeOff,
// disabled optimization toggles, or EmergencyStop; it still enforces full
// scope, role, purpose, revocation, and expiry reauthorization.
func (rc *RolloutController) CanRetrieveHandle(handleID string, now time.Time, callerScopeID, callerRole, callerPurpose string) (ScopeHandle, error) {
	rc.mu.RLock()
	h, ok := rc.outstandingHandles[handleID]
	rc.mu.RUnlock()
	if !ok {
		return ScopeHandle{}, fmt.Errorf("%w: handle %q not found", ErrAuthorityDenied, handleID)
	}
	if err := h.CanMaterialize(now, callerScopeID, callerRole, callerPurpose); err != nil {
		return ScopeHandle{}, err
	}
	return h.Clone(), nil
}

// FeatureEnabled reports whether a specific optimization feature is currently
// active for host and role under the active mode and emergency-stop fence.
func (rc *RolloutController) FeatureEnabled(feature string, host HostSurface, role string) bool {
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	ok, err := TryF5RolloutFeatureEnabled(F5RolloutFeatureIn{
		EmergencyStopped: rc.emergencyStopped, Mode: fariUtf8(string(rc.cfg.Mode), 32),
		CanaryHost: fariUtf8(string(rc.cfg.CanaryHost), 32), CanaryRole: fariUtf8(rc.cfg.CanaryRole, 32),
		Host: fariUtf8(string(host), 32), Role: fariUtf8(role, 32), Feature: fariUtf8(feature, 32),
		ToggleAdmission: rc.cfg.Toggles.Admission, ToggleProjection: rc.cfg.Toggles.Projection,
		ToggleNativeCompact: rc.cfg.Toggles.NativeCompact, ToggleFreshAssignment: rc.cfg.Toggles.FreshAssignment,
		ToggleRestorationAdvice: rc.cfg.Toggles.RestorationAdvice, ToggleJointDecisions: rc.cfg.Toggles.JointDecisions,
		ToggleAffinity: rc.cfg.Toggles.Affinity,
	})
	return err == nil && ok
}

// CheckProposalAllowed fences pending proposals against current policy revision,
// fence epoch, emergency stop state, mode, and feature toggles.
// ActionRestore remains permitted for already authorized retrieval.
func (rc *RolloutController) CheckProposalAllowed(dec Decision, proposalFenceEpoch uint64) error {
	if err := dec.Validate(); err != nil {
		return err
	}
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	res, err := TryF5CheckRolloutProposal(F5RolloutProposalIn{
		ProposalFenceEpoch: proposalFenceEpoch, ActiveFenceEpoch: rc.fenceEpoch,
		DecPolicyRev: fariUtf8(dec.PolicyRevision, 128), ActivePolicyRev: fariUtf8(rc.cfg.PolicyRevision, 128),
		Action: fariUtf8(string(dec.SelectedCandidate.Action), 32), EmergencyStopped: rc.emergencyStopped,
		ModeCanMutate: rc.cfg.Mode.CanMutate(), ToggleAdmission: rc.cfg.Toggles.Admission,
		ToggleProjection: rc.cfg.Toggles.Projection, ToggleNativeCompact: rc.cfg.Toggles.NativeCompact,
		ToggleFreshAssignment: rc.cfg.Toggles.FreshAssignment, ToggleJointDecisions: rc.cfg.Toggles.JointDecisions,
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrPolicyDenied, err)
	}
	if !res.Ok {
		return fmt.Errorf("%w: %s", ErrPolicyDenied, res.Message)
	}
	return nil
}

// RecordConfirmedEffect tracks the latest confirmed action and lawful projection
// for rollback reference, and clears non-compact resolved receipts.
func (rc *RolloutController) RecordConfirmedEffect(receipt EffectReceipt) error {
	if err := receipt.Validate(); err != nil {
		return err
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if receipt.State == EffectConfirmed {
		rc.lastConfirmedAction = receipt.Action
		if receipt.AfterProjectionID != "" {
			rc.lastLawfulProjectionID = receipt.AfterProjectionID
		}
		if receipt.Action != ActionCompact {
			delete(rc.activeUnresolved, receipt.ReceiptID)
		}
	}
	return nil
}

// UnresolvedReceipts returns a sorted copy of unresolved in-flight receipts
// blocking emergency-stop clearance.
func (rc *RolloutController) UnresolvedReceipts() []EffectReceipt {
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	out := make([]EffectReceipt, 0, len(rc.activeUnresolved))
	for _, r := range rc.activeUnresolved {
		out = append(out, r.Clone())
	}
	slices.SortFunc(out, func(a, b EffectReceipt) int {
		return strings.Compare(a.ReceiptID, b.ReceiptID)
	})
	return out
}

// ResolveInFlightReceipt reconciles an unresolved in-flight receipt to a
// terminal state (and optional verified handoff ID for uncertain native compacts),
// unblocking ClearEmergencyStop once all unresolved receipts settle.
func (rc *RolloutController) ResolveInFlightReceipt(receiptID string, terminalState EffectState, resolvedByHandoffID string, now time.Time) (EffectReceipt, error) {
	if err := ValidateOpaqueToken("rollout.receipt_id", receiptID, true); err != nil {
		return EffectReceipt{}, err
	}
	if !terminalState.Valid() || !terminalState.IsTerminal() || terminalState == EffectUnknown {
		return EffectReceipt{}, fmt.Errorf("%w: resolve requires non-unknown terminal state, got %q", ErrInvalidTransition, terminalState)
	}
	if now.IsZero() {
		return EffectReceipt{}, fmt.Errorf("%w: resolve requires non-zero timestamp", ErrInvalidRecord)
	}
	if resolvedByHandoffID != "" {
		if err := ValidateOpaqueToken("rollout.handoff_id", resolvedByHandoffID, true); err != nil {
			return EffectReceipt{}, err
		}
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rec, ok := rc.activeUnresolved[receiptID]
	if !ok {
		return EffectReceipt{}, fmt.Errorf("%w: receipt %q is not unresolved", ErrInvalidRecord, receiptID)
	}
	if rec.Action == ActionCompact && terminalState == EffectConfirmed && resolvedByHandoffID == "" {
		return EffectReceipt{}, fmt.Errorf("%w: confirming uncertain native compact %q requires handoff ID", ErrPolicyDenied, receiptID)
	}
	cp := rec.Clone()
	cp.State = terminalState
	cp.RecordedAt = now.UTC()
	if resolvedByHandoffID != "" {
		rc.lastLawfulHandoffID = resolvedByHandoffID
	}
	delete(rc.activeUnresolved, receiptID)
	return cp, nil
}

// TriggerEmergencyStop immediately halts all new transformations, bumps the
// fence epoch and policy revision, disables optimization toggles while
// preserving explicit retrieval of registered handles, and reconciles in-flight effects.
func (rc *RolloutController) TriggerEmergencyStop(reason string, inFlight []EffectReceipt, now time.Time) (EmergencyStopRecord, RollbackReconciliation, error) {
	cleanReason := RedactSummary(reason, 256)
	if cleanReason == "" {
		cleanReason = "operator_emergency_stop"
	}
	if err := ValidateRedactedText("rollout.emergency_stop_reason", cleanReason); err != nil {
		return EmergencyStopRecord{}, RollbackReconciliation{}, err
	}
	if now.IsZero() {
		return EmergencyStopRecord{}, RollbackReconciliation{}, fmt.Errorf("%w: emergency stop requires non-zero timestamp", ErrInvalidRecord)
	}

	rc.mu.Lock()
	defer rc.mu.Unlock()

	priorRev := rc.cfg.PolicyRevision
	rc.fenceEpoch++
	fencedRev := fmt.Sprintf("pol_stop_ep_%d", rc.fenceEpoch)
	rc.cfg.Mode = ModeOff
	rc.cfg.Toggles = FeatureToggles{}
	rc.cfg.PolicyRevision = fencedRev
	rc.emergencyStopped = true

	stopRec := EmergencyStopRecord{
		Reason:              cleanReason,
		AffectedCohort:      rc.cfg.AffectedCohort,
		ModelRevision:       rc.cfg.ModelRevision,
		PriorPolicyRevision: priorRev,
		FencedPolicyRev:     fencedRev,
		FenceEpoch:          rc.fenceEpoch,
		LastConfirmedAction: rc.lastConfirmedAction,
		RecordedAt:          now.UTC(),
	}
	rc.stopHistory = append(rc.stopHistory, stopRec)

	reconciled := make([]EffectReceipt, 0, len(inFlight))

	for _, r := range inFlight {
		if err := r.Validate(); err != nil {
			return EmergencyStopRecord{}, RollbackReconciliation{}, err
		}
		cp := r.Clone()
		cls, cErr := TryF5ClassifyInflightReceiptOnStop(F5InFlightReceiptIn{
			ReceiptId: fariUtf8(cp.ReceiptID, 128), Action: fariUtf8(string(cp.Action), 32),
			State: fariUtf8(string(cp.State), 32), IsTerminal: cp.State.IsTerminal(),
		})
		if cErr != nil {
			return EmergencyStopRecord{}, RollbackReconciliation{}, fmt.Errorf("%w: %v", ErrInvalidRecord, cErr)
		}
		cp.State = EffectState(cls.NewState)
		if cls.SetEmergencyReason {
			cp.Reason = ReasonEmergencyStop
			cp.RecordedAt = now.UTC()
		}
		if cls.TrackUnresolved {
			rc.activeUnresolved[cp.ReceiptID] = cp
		} else if cls.DeleteUnresolved {
			delete(rc.activeUnresolved, cp.ReceiptID)
		}
		reconciled = append(reconciled, cp)
	}

	unresolved := len(rc.activeUnresolved)
	uncertainCompacts := 0
	for _, r := range rc.activeUnresolved {
		if r.Action == ActionCompact {
			uncertainCompacts++
		}
	}

	needsHandoff := uncertainCompacts > 0 || (unresolved > 0 && rc.lastLawfulProjectionID == "")
	rec := RollbackReconciliation{
		FencedPolicyRevision:      fencedRev,
		FenceEpoch:                rc.fenceEpoch,
		ReconciledReceipts:        reconciled,
		RestoredProjectionID:      rc.lastLawfulProjectionID,
		HandoffFallbackID:         rc.lastLawfulHandoffID,
		UncertainNativeCompacts:   uncertainCompacts,
		RequiresOperatorOrHandoff: needsHandoff,
		LegacyOwnerResumable:      unresolved == 0 && uncertainCompacts == 0,
		ExplicitRetrievalActive:   true,
		RecordedAt:                now.UTC(),
	}
	return stopRec, rec, nil
}

// ClearEmergencyStop clears the emergency-stop state with an explicit new
// policy revision only when zero unresolved conflicting actions remain.
func (rc *RolloutController) ClearEmergencyStop(newPolicyRev string, targetMode Mode, toggles FeatureToggles) error {
	if err := ValidateOpaqueToken("rollout.new_policy_revision", newPolicyRev, true); err != nil {
		return err
	}
	targetMode = targetMode.OrDefault()
	if !targetMode.Valid() {
		return fmt.Errorf("%w: invalid target mode %q", ErrInvalidRecord, targetMode)
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if len(rc.activeUnresolved) > 0 {
		return fmt.Errorf("%w: cannot clear emergency stop while %d unresolved in-flight actions remain", ErrPolicyDenied, len(rc.activeUnresolved))
	}
	if newPolicyRev == rc.cfg.PolicyRevision {
		return fmt.Errorf("%w: clearing emergency stop requires a new policy revision", ErrPolicyDenied)
	}
	rc.fenceEpoch++
	rc.cfg.PolicyRevision = newPolicyRev
	rc.cfg.Mode = targetMode
	if targetMode == ModeOff {
		rc.cfg.Toggles = FeatureToggles{}
	} else {
		rc.cfg.Toggles = toggles
	}
	rc.emergencyStopped = false
	return nil
}

func orDefaultToken(v, def string) string {
	if strings.TrimSpace(v) == "" {
		return def
	}
	return v
}
