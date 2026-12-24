// Package revision implements authorized concrete graph mutation proposals,
// read-only validation, pure Nexum v3 PlanRevision compilation, and the
// journaled visibility-point ApplyBoundary handoff for Catena Revision 5
// Package D (graph subtrack).
//
// Architectural invariant:
//   - Validation and compilation are strictly pure and never mutate GraphState
//     or nex.GoalStore.
//   - State becomes visible across the swarm at nex.GoalStore.Apply (advancing
//     GoalPlan.Head). CommitCoordinator journals intent before crossing that
//     point and reconciles deterministically on interruption from either side.
//   - Zero imports of internal/swarm, SQLite, cgo, or unsafe so Package I can
//     bind this package cleanly without import cycles.
package revision

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision/internal/revw5"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// DefaultMaxRevisionChunkTasks matches Nectere's per-PlanRevision task cap.
	DefaultMaxRevisionChunkTasks = 256

	// DefaultMinSplitSpeedup requires parallel splits to offer meaningful
	// speedup above join/coordination overhead unless explicitly overridden.
	DefaultMinSplitSpeedup = 1.25

	// ActionID prefixes aligned with sibling Package D/E/I conventions.
	ActionPrefixSplit       = "rev:split:"
	ActionPrefixMerge       = "rev:merge:"
	ActionPrefixConsolidate = "rev:consolidate:"
	ActionPrefixPropose     = "rev:propose:"
)

type sentinelError struct {
	msg         string
	contractErr error
	reason      contract.ReasonCode
}

func (e *sentinelError) Error() string { return e.msg }
func (e *sentinelError) Unwrap() error { return e.contractErr }

// Sentinel errors returned by graph mutation validation, compilation, and apply.
// Each wraps a frozen Package B contract.Err* sentinel so callers can match
// either revision-specific or contract-level errors via errors.Is.
var (
	ErrInvalidProposal                  = &sentinelError{msg: "turnloop/revision: invalid graph mutation proposal", contractErr: contract.ErrInvalidDecision, reason: contract.ReasonUnknownResult}
	ErrScopeWidened                     = &sentinelError{msg: "turnloop/revision: proposal widens task or swarm scope", contractErr: contract.ErrInvalidDecision, reason: contract.ReasonWorkspaceConflict}
	ErrAcceptanceNotPreserved           = &sentinelError{msg: "turnloop/revision: proposal fails to preserve acceptance criteria or required checks", contractErr: contract.ErrInvalidDecision, reason: contract.ReasonMissingEvidence}
	ErrDependencyDroppedWithoutEvidence = &sentinelError{msg: "turnloop/revision: real dependency dropped without explicit evidence and authorization", contractErr: contract.ErrInvalidDecision, reason: contract.ReasonMissingEvidence}
	ErrReviewPolicyWeakened             = &sentinelError{msg: "turnloop/revision: proposal weakens review or verification policy", contractErr: contract.ErrAuthorityDenied, reason: contract.ReasonAuthorityExceeded}
	ErrWitnessIndependenceViolation     = &sentinelError{msg: "turnloop/revision: witness independence violation", contractErr: contract.ErrAuthorityDenied, reason: contract.ReasonAuthorityExceeded}
	ErrGraphCycle                       = &sentinelError{msg: "turnloop/revision: graph mutation introduces a dependency cycle", contractErr: contract.ErrActionDependencyCycle, reason: contract.ReasonWaitingDependency}
	ErrActiveLeaseMutation              = &sentinelError{msg: "turnloop/revision: active task lease cannot be rewritten in place", contractErr: contract.ErrActiveLeaseRewrite, reason: contract.ReasonRequestConflict}
	ErrOperationInFlight                = &sentinelError{msg: "turnloop/revision: target task has an active in-flight operation", contractErr: contract.ErrRequestConflict, reason: contract.ReasonRequestConflict}
	ErrBudgetExceeded                   = &sentinelError{msg: "turnloop/revision: graph mutation exceeds remaining or single-revision budget", contractErr: contract.ErrAuthorityDenied, reason: contract.ReasonBudgetExhausted}
	ErrDuplicatedCharge                 = &sentinelError{msg: "turnloop/revision: duplicated budget charge detected", contractErr: contract.ErrInvalidDecision, reason: contract.ReasonRequestConflict}
	ErrNotAutoApplicable                = &sentinelError{msg: "turnloop/revision: proposal requires explicit approval before apply", contractErr: contract.ErrAuthorityDenied, reason: contract.ReasonAuthorityExceeded}
	ErrConflictingWriter                = &sentinelError{msg: "turnloop/revision: conflicting concurrent plan writer", contractErr: contract.ErrStalePlanHead, reason: contract.ReasonStalePlanHead}
	ErrStaleGeneration                  = &sentinelError{msg: "turnloop/revision: stale task lease generation", contractErr: contract.ErrStaleTaskGeneration, reason: contract.ReasonStaleLeaseGeneration}
	ErrUnaccountedState                 = &sentinelError{msg: "turnloop/revision: consolidation leaves unaccounted work, review, or artifact state", contractErr: contract.ErrInvalidDecision, reason: contract.ReasonMissingEvidence}
	ErrSpeculationUnsafe                = &sentinelError{msg: "turnloop/revision: speculative branch violates cancellation or external-effect guardrails", contractErr: contract.ErrInvalidDecision, reason: contract.ReasonAuthorityExceeded}
	ErrSplitNotCostEffective            = &sentinelError{msg: "turnloop/revision: split overhead outweighs parallel benefit", contractErr: contract.ErrInvalidDecision, reason: contract.ReasonNoChange}
	ErrCommitRecoveryFailed             = &sentinelError{msg: "turnloop/revision: commit recovery invariant check failed", contractErr: contract.ErrInvalidDecision, reason: contract.ReasonUnknownResult}
)

// ReasonCodeForError maps any revision or contract error into a frozen,
// Fari-valid contract.ReasonCode for DecisionBatch / board reporting.
func ReasonCodeForError(err error) contract.ReasonCode {
	if err == nil {
		return contract.ReasonOK
	}
	var se *sentinelError
	if errors.As(err, &se) && se.reason.Valid() {
		return se.reason
	}
	switch {
	case errors.Is(err, contract.ErrStalePlanHead):
		return contract.ReasonStalePlanHead
	case errors.Is(err, contract.ErrStaleTaskGeneration):
		return contract.ReasonStaleLeaseGeneration
	case errors.Is(err, contract.ErrStaleDemandRevision):
		return contract.ReasonStaleDemandRevision
	case errors.Is(err, contract.ErrStaleWorkforceRevision):
		return contract.ReasonStaleWorkforceRev
	case errors.Is(err, contract.ErrStalePoolRevision):
		return contract.ReasonStalePoolRevision
	case errors.Is(err, contract.ErrStaleAuthority):
		return contract.ReasonStaleAuthority
	case errors.Is(err, contract.ErrActiveLeaseRewrite), errors.Is(err, contract.ErrRequestConflict):
		return contract.ReasonRequestConflict
	case errors.Is(err, contract.ErrAuthorityDenied):
		return contract.ReasonAuthorityExceeded
	case errors.Is(err, contract.ErrActionDependencyCycle):
		return contract.ReasonWaitingDependency
	case errors.Is(err, contract.ErrIncompatibleActions):
		return contract.ReasonWorkspaceConflict
	default:
		return contract.ReasonUnknownResult
	}
}

// TaskStatus mirrors Nectere task lifecycle states without importing internal/swarm.
type TaskStatus string

const (
	StatusUnclaimed    TaskStatus = "unclaimed"
	StatusWaitingDeps  TaskStatus = "waiting_deps"
	StatusWaitingGate  TaskStatus = "waiting_gate"
	StatusWaitingPaths TaskStatus = "waiting_paths"
	StatusWaitingHold  TaskStatus = "waiting_hold"
	StatusLeased       TaskStatus = "leased"
	StatusSubmitted    TaskStatus = "submitted"
	StatusUnderReview  TaskStatus = "under_review"
	StatusAccepted     TaskStatus = "accepted"
	StatusFailed       TaskStatus = "failed"
	StatusCancelled    TaskStatus = "cancelled"
	StatusSkipped      TaskStatus = "skipped"
	StatusSuperseded   TaskStatus = "superseded"
	StatusBypassed     TaskStatus = "bypassed"
)

// IsEditable reports whether a task without an active lease can undergo DAG surgery.
func (s TaskStatus) IsEditable() bool {
	raw := string(s)
	if len(raw) > 32 || !utf8.ValidString(raw) {
		return false
	}
	ok, err := revw5.TryTaskStatusIsEditable(raw)
	if err != nil {
		return false
	}
	return ok
}

// IsTerminal reports whether the task has reached a terminal outcome.
func (s TaskStatus) IsTerminal() bool {
	raw := string(s)
	if len(raw) > 32 || !utf8.ValidString(raw) {
		return false
	}
	ok, err := revw5.TryTaskStatusIsTerminal(raw)
	if err != nil {
		return false
	}
	return ok
}

// TaskKind classifies a task's responsibility so verification/review work can
// never be conflated with implementation work.
type TaskKind string

const (
	TaskKindImplementation TaskKind = "implementation"
	TaskKindReview         TaskKind = "review"
	TaskKindVerification   TaskKind = "verification"
	TaskKindJoin           TaskKind = "join"
	TaskKindSpeculation    TaskKind = "speculation"
)

// IsVerificationLike reports whether the task performs independent review or verification.
func (k TaskKind) IsVerificationLike() bool {
	raw := string(k)
	if len(raw) > 32 || !utf8.ValidString(raw) {
		return false
	}
	ok, err := revw5.TryTaskKindIsVerificationLike(raw)
	if err != nil {
		return false
	}
	return ok
}

// DissentPolicy controls multi-witness settlement blocking behavior.
type DissentPolicy string

const (
	DissentPolicyBlockFast DissentPolicy = "block_fast"
	DissentPolicyMajority  DissentPolicy = "majority"
	DissentPolicyRecord    DissentPolicy = "record"
)

func (d DissentPolicy) strength() int {
	raw := string(d)
	if raw == "" {
		res, err := revw5.TryDissentPolicyStrength("", false)
		if err != nil {
			return 1
		}
		return int(res)
	}
	if len(raw) > 32 || !utf8.ValidString(raw) {
		res, err := revw5.TryDissentPolicyStrength("__unknown__", true)
		if err != nil {
			return 0
		}
		return int(res)
	}
	res, err := revw5.TryDissentPolicyStrength(raw, true)
	if err != nil {
		return 0
	}
	return int(res)
}

// VerificationPolicy captures required witness counts, dissent semantics, and
// Nexum verification method commitments that mutations must preserve.
type VerificationPolicy struct {
	MinWitnessCount          int           `json:"min_witness_count"`
	RequiredWitnesses        []string      `json:"required_witnesses,omitempty"`
	DissentPolicy            DissentPolicy `json:"dissent_policy,omitempty"`
	RequireReproduction      bool          `json:"require_reproduction,omitempty"`
	ReproductionMethodHash   string        `json:"reproduction_method_hash,omitempty"`
	RequireAggregation       bool          `json:"require_aggregation,omitempty"`
	AggregationMethodHash    string        `json:"aggregation_method_hash,omitempty"`
	RequireCounterexample    bool          `json:"require_counterexample,omitempty"`
	CounterexampleMethodHash string        `json:"counterexample_method_hash,omitempty"`
}

// Clone returns a deep copy of VerificationPolicy.
func (v VerificationPolicy) Clone() VerificationPolicy {
	out := v
	out.RequiredWitnesses = slices.Clone(v.RequiredWitnesses)
	return out
}

// EffectiveDissentPolicy returns the effective policy (multi-witness defaults to block_fast).
func (v VerificationPolicy) EffectiveDissentPolicy() DissentPolicy {
	if v.DissentPolicy != "" {
		return v.DissentPolicy
	}
	def, err := revw5.TryEffectiveDissentPolicyDefault(int64(v.MinWitnessCount), int64(len(v.RequiredWitnesses)))
	if err != nil {
		if v.MinWitnessCount >= 2 || len(v.RequiredWitnesses) >= 2 {
			return DissentPolicyBlockFast
		}
		return DissentPolicyRecord
	}
	return DissentPolicy(def)
}

// EffectiveMinWitnessCount returns the minimum witness requirement implied by
// either MinWitnessCount or explicit RequiredWitnesses.
func (v VerificationPolicy) EffectiveMinWitnessCount() int {
	n, err := revw5.TryEffectiveMinWitnessCount(int64(v.MinWitnessCount), int64(len(v.RequiredWitnesses)))
	if err != nil {
		if len(v.RequiredWitnesses) > v.MinWitnessCount {
			return len(v.RequiredWitnesses)
		}
		return v.MinWitnessCount
	}
	return int(n)
}

// ActiveLeaseInfo describes a currently active worker/verifier lease.
type ActiveLeaseInfo struct {
	LeaseID          string              `json:"lease_id"`
	MemberName       string              `json:"member_name"`
	MemberRole       contract.MemberRole `json:"member_role"`
	Generation       uint64              `json:"generation"`
	SafeHandoffPoint bool                `json:"safe_handoff_point,omitempty"`
	SafeYieldPoint   bool                `json:"safe_yield_point,omitempty"`
}

// TaskEdge describes one directed dependency from a task to an upstream task slot.
type TaskEdge struct {
	TaskName       string          `json:"task_name"`
	Slot           string          `json:"slot,omitempty"`
	InputName      string          `json:"input_name,omitempty"`
	Outcome        nex.TaskOutcome `json:"outcome,omitempty"`
	OnSkip         string          `json:"on_skip,omitempty"` // "fail" (default) or "continue"
	Required       bool            `json:"required"`
	ArtifactDigest string          `json:"artifact_digest,omitempty"`
	ProtocolID     string          `json:"protocol_id,omitempty"`
	Head           string          `json:"head,omitempty"`
}

// EffectiveSlot returns the normalized artifact slot name (default "output").
func (e TaskEdge) EffectiveSlot() string {
	if s := strings.TrimSpace(e.Slot); s != "" {
		return s
	}
	return "output"
}

// EffectiveOutcome returns the normalized Nexum TaskOutcome (default TaskAccepted).
func (e TaskEdge) EffectiveOutcome() nex.TaskOutcome {
	if e.Outcome != "" {
		return e.Outcome
	}
	return nex.TaskAccepted
}

// GateDep binds a task to an Accord gate outcome in Nexum.
type GateDep struct {
	GateID                 string             `json:"gate_id"`
	RequiredPhase          nex.AccordPhase    `json:"required_phase"`
	OptionID               string             `json:"option_id,omitempty"`
	ExpectedCommitment     string             `json:"expected_commitment,omitempty"`
	ExpectedDeadlockReason nex.DeadlockReason `json:"expected_deadlock_reason,omitempty"`
}

// TaskNode is the revision package's pure, decoupled projection of one swarm task.
type TaskNode struct {
	Name                 string              `json:"name"`
	TaskID               string              `json:"task_id,omitempty"`
	SpecRevision         int                 `json:"spec_revision,omitempty"`
	PlanRegistered       bool                `json:"plan_registered,omitempty"`
	Kind                 TaskKind            `json:"kind"`
	Status               TaskStatus          `json:"status"`
	Purpose              string              `json:"purpose"`
	Scope                string              `json:"scope"`
	SpecificationHash    string              `json:"specification_hash,omitempty"`
	AcceptanceCriteria   []string            `json:"acceptance_criteria,omitempty"`
	RequiredChecks       []string            `json:"required_checks,omitempty"`
	FailurePolicyHash    string              `json:"failure_policy_hash,omitempty"`
	OwnedPaths           []string            `json:"owned_paths,omitempty"`
	ReadPaths            []string            `json:"read_paths,omitempty"`
	ReadOnly             bool                `json:"read_only,omitempty"`
	Outputs              []string            `json:"outputs,omitempty"`
	FailureOutputs       []string            `json:"failure_outputs,omitempty"`
	Deps                 []TaskEdge          `json:"deps,omitempty"`
	GateDeps             []GateDep           `json:"gate_deps,omitempty"`
	Verification         VerificationPolicy  `json:"verification"`
	Generation           uint64              `json:"generation"`
	ActiveLease          *ActiveLeaseInfo    `json:"active_lease,omitempty"`
	ActiveOperationToken uint64              `json:"active_operation_token,omitempty"`
	AuthorMember         string              `json:"author_member,omitempty"`
	AssignedMember       string              `json:"assigned_member,omitempty"`
	EstimatedCostUnits   uint64              `json:"estimated_cost_units,omitempty"`
	CostTier             string              `json:"cost_tier,omitempty"`
	SpeculativeGroup     string              `json:"speculative_group,omitempty"`
	ProvenanceLinks      []string            `json:"provenance_links,omitempty"`
	PriorTaskIDs         []string            `json:"prior_task_ids,omitempty"`
	SupersededBy         []string            `json:"superseded_by,omitempty"`
	SupersededReason     string              `json:"superseded_reason,omitempty"`
	PreservedArtifacts   []PreservedArtifact `json:"preserved_artifacts,omitempty"`
}

// Clone returns a deep copy of TaskNode so validation and compilation never alias caller state.
func (t *TaskNode) Clone() *TaskNode {
	if t == nil {
		return nil
	}
	cp := *t
	cp.AcceptanceCriteria = slices.Clone(t.AcceptanceCriteria)
	cp.RequiredChecks = slices.Clone(t.RequiredChecks)
	cp.OwnedPaths = slices.Clone(t.OwnedPaths)
	cp.ReadPaths = slices.Clone(t.ReadPaths)
	cp.Outputs = slices.Clone(t.Outputs)
	cp.FailureOutputs = slices.Clone(t.FailureOutputs)
	cp.Deps = slices.Clone(t.Deps)
	cp.GateDeps = slices.Clone(t.GateDeps)
	cp.Verification = t.Verification.Clone()
	if t.ActiveLease != nil {
		al := *t.ActiveLease
		cp.ActiveLease = &al
	}
	cp.ProvenanceLinks = slices.Clone(t.ProvenanceLinks)
	cp.PriorTaskIDs = slices.Clone(t.PriorTaskIDs)
	cp.SupersededBy = slices.Clone(t.SupersededBy)
	cp.PreservedArtifacts = slices.Clone(t.PreservedArtifacts)
	return &cp
}

// EffectiveOutputs returns the task's declared success output slots (default ["output"]).
func (t *TaskNode) EffectiveOutputs() []string {
	if len(t.Outputs) > 0 {
		return slices.Clone(t.Outputs)
	}
	return []string{"output"}
}

// EffectiveFailureOutputs returns failure output slots (default ["failure"]).
func (t *TaskNode) EffectiveFailureOutputs() []string {
	if len(t.FailureOutputs) > 0 {
		return slices.Clone(t.FailureOutputs)
	}
	return []string{"failure"}
}

// MemberDescriptor describes one enrolled swarm member for authority, witness
// independence, and consolidation retirement checks.
type MemberDescriptor struct {
	Name               string              `json:"name"`
	Role               contract.MemberRole `json:"role"`
	SubRole            string              `json:"sub_role,omitempty"` // e.g. "planner", "attenuated_scout"
	State              string              `json:"state,omitempty"`    // "active", "idle", "parked", "draining", "retired"
	CanAssignWitnesses bool                `json:"can_assign_witnesses,omitempty"`
	ActiveTasks        []string            `json:"active_tasks,omitempty"`
	PendingReviews     []string            `json:"pending_reviews,omitempty"`
	UnsettledArtifacts []string            `json:"unsettled_artifacts,omitempty"`
	PendingHandoffs    []string            `json:"pending_handoffs,omitempty"`
	StrictPinned       bool                `json:"strict_pinned,omitempty"`
	ModelFamily        string              `json:"model_family,omitempty"`
}

// Clone returns a deep copy of MemberDescriptor.
func (m *MemberDescriptor) Clone() *MemberDescriptor {
	if m == nil {
		return nil
	}
	cp := *m
	cp.ActiveTasks = slices.Clone(m.ActiveTasks)
	cp.PendingReviews = slices.Clone(m.PendingReviews)
	cp.UnsettledArtifacts = slices.Clone(m.UnsettledArtifacts)
	cp.PendingHandoffs = slices.Clone(m.PendingHandoffs)
	return &cp
}

// IsAttenuatedOrPlanner reports whether the member is forbidden from witnessing.
func (m *MemberDescriptor) IsAttenuatedOrPlanner() bool {
	if m == nil {
		return false
	}
	sr := strings.ToLower(strings.TrimSpace(m.SubRole))
	if len(sr) > 128 || !utf8.ValidString(sr) {
		return strings.HasPrefix(sr, "attenuated")
	}
	ok, err := revw5.TryIsAttenuatedOrPlannerSubrole(sr)
	if err != nil {
		return sr == "planner" || strings.HasPrefix(sr, "attenuated") || sr == "micro-shard-scout"
	}
	return ok
}

// BudgetCharge records one named proposal/sub-merge budget charge applied
// atomically as part of a compiled commit.
type BudgetCharge struct {
	ProposalID string `json:"proposal_id"`
	Units      uint64 `json:"units"`
}

// BudgetState tracks authoritative swarm budget units and charged revision IDs
// to prevent budget overruns and duplicated charges across splits/merges.
type BudgetState struct {
	TotalUnits             uint64            `json:"total_units"`
	SpentUnits             uint64            `json:"spent_units"`
	ReservedUnits          uint64            `json:"reserved_units"`
	MaxSingleRevisionUnits uint64            `json:"max_single_revision_units,omitempty"`
	AllowExpansion         bool              `json:"allow_expansion,omitempty"`
	ChargedActionIDs       map[string]uint64 `json:"charged_action_ids,omitempty"`
}

// RemainingUnits returns remaining unspent, unreserved budget units.
func (b BudgetState) RemainingUnits() uint64 {
	rem, err := revw5.TryBudgetRemainingUnits(b.TotalUnits, b.SpentUnits, b.ReservedUnits)
	if err != nil {
		used := b.SpentUnits + b.ReservedUnits
		if used >= b.TotalUnits {
			return 0
		}
		return b.TotalUnits - used
	}
	return rem
}

// Clone returns a deep copy of BudgetState.
func (b BudgetState) Clone() BudgetState {
	out := b
	if b.ChargedActionIDs != nil {
		out.ChargedActionIDs = maps.Clone(b.ChargedActionIDs)
	}
	return out
}

// GraphState is the complete, immutable-when-validated local projection of a
// swarm's task DAG, signed plan head, members, path envelope, and budget.
type GraphState struct {
	SwarmID            string                              `json:"swarm_id"`
	RootSwarmID        string                              `json:"root_swarm_id"`
	GoalID             string                              `json:"goal_id"`
	Depth              int                                 `json:"depth"`
	PlanHead           string                              `json:"plan_head"`
	PlanHeight         uint64                              `json:"plan_height"`
	SteeringEpoch      uint64                              `json:"steering_epoch"`
	WorkforceRev       uint64                              `json:"workforce_rev"`
	DemandRev          uint64                              `json:"demand_rev"`
	PoolRev            uint64                              `json:"pool_rev"`
	TargetSlots        int                                 `json:"target_slots"`
	SwarmPathEnvelope  []string                            `json:"swarm_path_envelope,omitempty"`
	PlannerAuthority   nex.Public                          `json:"planner_authority"`
	Tasks              map[string]*TaskNode                `json:"tasks"`
	TaskOrder          []string                            `json:"task_order,omitempty"`
	Members            map[string]*MemberDescriptor        `json:"members,omitempty"`
	Budget             BudgetState                         `json:"budget"`
	ActiveSpeculations map[string]contract.SpeculationSpec `json:"active_speculations,omitempty"`
}

// Clone returns a full deep copy of GraphState.
func (g GraphState) Clone() GraphState {
	out := g
	out.SwarmPathEnvelope = slices.Clone(g.SwarmPathEnvelope)
	out.PlannerAuthority = clonePublic(g.PlannerAuthority)
	out.TaskOrder = slices.Clone(g.TaskOrder)
	out.Budget = g.Budget.Clone()
	if g.Tasks != nil {
		out.Tasks = make(map[string]*TaskNode, len(g.Tasks))
		for k, v := range g.Tasks {
			out.Tasks[k] = v.Clone()
		}
	}
	if g.Members != nil {
		out.Members = make(map[string]*MemberDescriptor, len(g.Members))
		for k, v := range g.Members {
			out.Members[k] = v.Clone()
		}
	}
	if g.ActiveSpeculations != nil {
		out.ActiveSpeculations = maps.Clone(g.ActiveSpeculations)
	}
	return out
}

// LiveRevisionState extracts the Package B optimistic concurrency state from g.
func (g GraphState) LiveRevisionState() contract.LiveRevisionState {
	gens := make(map[string]uint64, len(g.Tasks))
	active := make(map[string]bool)
	for name, task := range g.Tasks {
		if task == nil {
			continue
		}
		if task.Generation > 0 {
			gens[name] = task.Generation
		}
		if task.ActiveLease != nil || task.Status == StatusLeased {
			active[name] = true
		}
	}
	return contract.LiveRevisionState{
		PlanHead:        g.PlanHead,
		TaskGenerations: gens,
		ActiveLeases:    active,
		DemandRev:       g.DemandRev,
		WorkforceRev:    g.WorkforceRev,
		PoolRev:         g.PoolRev,
	}
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of GraphState.
// Used to verify zero mutation on validation/compilation and post-commit
// recovery convergence.
func (g GraphState) CanonicalDigest() (string, error) {
	return canonicalSHA256(g)
}

// OrderedTaskNames returns all task names in deterministic order.
func (g GraphState) OrderedTaskNames() []string {
	seen := make(map[string]bool, len(g.Tasks))
	out := make([]string, 0, len(g.Tasks))
	for _, n := range g.TaskOrder {
		if _, ok := g.Tasks[n]; ok && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	var extra []string
	for n := range g.Tasks {
		if !seen[n] {
			extra = append(extra, n)
		}
	}
	slices.Sort(extra)
	out = append(out, extra...)
	return out
}

// ApprovalAttestation records explicit human or Accord approval required to
// apply a proposal_only graph revision.
type ApprovalAttestation struct {
	ApprovalID     string    `json:"approval_id"`
	ApprovedBy     string    `json:"approved_by"`
	ProposalDigest string    `json:"proposal_digest"`
	AccordGateID   string    `json:"accord_gate_id,omitempty"`
	ApprovedAt     time.Time `json:"approved_at"`
}

// ActorContext identifies the member requesting a graph mutation and their
// verified authorization permits.
type ActorContext struct {
	MemberName         string               `json:"member_name"`
	Role               contract.MemberRole  `json:"role"`
	SubRole            string               `json:"sub_role,omitempty"`
	CanAssignWitnesses bool                 `json:"can_assign_witnesses,omitempty"`
	Approval           *ApprovalAttestation `json:"approval,omitempty"`
}

// RevisionPreconditions pins live state revisions required for safe apply.
type RevisionPreconditions struct {
	ExpectedPlanHead        string            `json:"expected_plan_head"`
	ExpectedPlanHeight      uint64            `json:"expected_plan_height,omitempty"`
	ExpectedSteeringEpoch   uint64            `json:"expected_steering_epoch,omitempty"`
	ExpectedTaskGenerations map[string]uint64 `json:"expected_task_generations,omitempty"`
	ExpectedWorkforceRev    uint64            `json:"expected_workforce_rev,omitempty"`
	ExpectedDemandRev       uint64            `json:"expected_demand_rev,omitempty"`
	ExpectedPoolRev         uint64            `json:"expected_pool_rev,omitempty"`
}

// SplitCostBenefit quantifies whether splitting a task yields net speedup over
// join and coordination overhead (Revision 5 §1.4).
type SplitCostBenefit struct {
	ParentEstimatedUnits      uint64  `json:"parent_estimated_units"`
	ChildrenEstimatedUnits    uint64  `json:"children_estimated_units"`
	JoinOverheadUnits         uint64  `json:"join_overhead_units"`
	CoordinationOverheadUnits uint64  `json:"coordination_overhead_units"`
	EstimatedSpeedupFactor    float64 `json:"estimated_speedup_factor"`
	MinSpeedupThreshold       float64 `json:"min_speedup_threshold,omitempty"`
}

// SafeHandoffSpec documents an explicit, verified handoff from a safe yield
// point without rewriting an active lease in place.
type SafeHandoffSpec struct {
	HandoffID                string   `json:"handoff_id"`
	FromTaskName             string   `json:"from_task_name"`
	FromMember               string   `json:"from_member"`
	FromGeneration           uint64   `json:"from_generation"`
	ToTaskName               string   `json:"to_task_name"`
	ToMember                 string   `json:"to_member"`
	CheckpointDigest         string   `json:"checkpoint_digest"`
	PreservedArtifactDigests []string `json:"preserved_artifact_digests,omitempty"`
	SafePointVerified        bool     `json:"safe_point_verified"`
}

// ProposedChildTask defines one shard inside a concrete split/join proposal.
type ProposedChildTask struct {
	Name               string                    `json:"name"`
	Purpose            string                    `json:"purpose"`
	Scope              string                    `json:"scope"`
	InputPinDigest     string                    `json:"input_pin_digest"`
	AcceptanceCriteria []string                  `json:"acceptance_criteria"`
	RequiredChecks     []string                  `json:"required_checks,omitempty"`
	OwnedPaths         []string                  `json:"owned_paths,omitempty"`
	ReadPaths          []string                  `json:"read_paths,omitempty"`
	ReadOnly           bool                      `json:"read_only,omitempty"`
	IsolatedOutputSlot string                    `json:"isolated_output_slot"`
	ExtraDeps          []TaskEdge                `json:"extra_deps,omitempty"`
	EstimatedCostUnits uint64                    `json:"estimated_cost_units,omitempty"`
	CostTier           string                    `json:"cost_tier,omitempty"`
	AssignedMember     string                    `json:"assigned_member,omitempty"`
	Verification       *VerificationPolicy       `json:"verification,omitempty"`
	Speculation        *contract.SpeculationSpec `json:"speculation,omitempty"`
}

// ProposedJoinTask defines the mandatory join task that aggregates every split
// child's isolated output slot and preserves parent checks and review policy.
type ProposedJoinTask struct {
	Name               string             `json:"name"`
	Owner              string             `json:"owner"`
	Purpose            string             `json:"purpose"`
	Scope              string             `json:"scope"`
	AcceptanceCriteria []string           `json:"acceptance_criteria"`
	RequiredChecks     []string           `json:"required_checks,omitempty"`
	OwnedPaths         []string           `json:"owned_paths,omitempty"`
	ReadPaths          []string           `json:"read_paths,omitempty"`
	ReadOnly           bool               `json:"read_only,omitempty"`
	OutputSlot         string             `json:"output_slot,omitempty"`
	AdditionalOutputs  []string           `json:"additional_outputs,omitempty"`
	EstimatedCostUnits uint64             `json:"estimated_cost_units,omitempty"`
	CostTier           string             `json:"cost_tier,omitempty"`
	Verification       VerificationPolicy `json:"verification"`
	// ConsumedChildSlots maps child task name -> child IsolatedOutputSlot.
	ConsumedChildSlots map[string]string `json:"consumed_child_slots"`
}

// SplitJoinProposal is a concrete authorized proposal to split one parent task
// into >=2 independent child shards plus a mandatory join task.
type SplitJoinProposal struct {
	ProposalID          string                    `json:"proposal_id"`
	SwarmID             string                    `json:"swarm_id"`
	Actor               ActorContext              `json:"actor"`
	Preconditions       RevisionPreconditions     `json:"preconditions"`
	ParentTaskName      string                    `json:"parent_task_name"`
	Reason              string                    `json:"reason"`
	Children            []ProposedChildTask       `json:"children"`
	Join                ProposedJoinTask          `json:"join"`
	SharedMutableOutput bool                      `json:"shared_mutable_output,omitempty"`
	AuthorizedMergeStep bool                      `json:"authorized_merge_step,omitempty"`
	RewritesActiveLease bool                      `json:"rewrites_active_lease,omitempty"`
	SafeHandoff         *SafeHandoffSpec          `json:"safe_handoff,omitempty"`
	CostBenefit         SplitCostBenefit          `json:"cost_benefit"`
	BudgetDeltaUnits    uint64                    `json:"budget_delta_units"`
	EvidenceRefs        []contract.EvidenceRef    `json:"evidence_refs,omitempty"`
	Speculation         *contract.SpeculationSpec `json:"speculation,omitempty"`
}

// DependencyDropEvidence justifies dropping a real upstream dependency during
// a merge or consolidation (Revision 5 §1.4: real dependencies may not be
// dropped without explicit evidence and authorized revision).
type DependencyDropEvidence struct {
	DroppedTaskName      string               `json:"dropped_task_name"`
	Reason               string               `json:"reason"`
	EvidenceRef          contract.EvidenceRef `json:"evidence_ref"`
	AuthorizedRevisionID string               `json:"authorized_revision_id"`
}

// ProposedMergedTask defines the resulting single task of a MergeProposal.
type ProposedMergedTask struct {
	Name               string             `json:"name"`
	Kind               TaskKind           `json:"kind"`
	Purpose            string             `json:"purpose"`
	Scope              string             `json:"scope"`
	AcceptanceCriteria []string           `json:"acceptance_criteria"`
	RequiredChecks     []string           `json:"required_checks,omitempty"`
	OwnedPaths         []string           `json:"owned_paths,omitempty"`
	ReadPaths          []string           `json:"read_paths,omitempty"`
	ReadOnly           bool               `json:"read_only,omitempty"`
	Outputs            []string           `json:"outputs,omitempty"`
	Deps               []TaskEdge         `json:"deps,omitempty"`
	GateDeps           []GateDep          `json:"gate_deps,omitempty"`
	Verification       VerificationPolicy `json:"verification"`
	AssignedMember     string             `json:"assigned_member,omitempty"`
	EstimatedCostUnits uint64             `json:"estimated_cost_units,omitempty"`
	CostTier           string             `json:"cost_tier,omitempty"`
	ProvenanceLinks    []string           `json:"provenance_links,omitempty"`
}

// MergeProposal merges >=2 pending redundant/overlapping tasks into one task
// while preserving checks, provenance, dependencies, and witness independence.
type MergeProposal struct {
	ProposalID               string                   `json:"proposal_id"`
	SwarmID                  string                   `json:"swarm_id"`
	Actor                    ActorContext             `json:"actor"`
	Preconditions            RevisionPreconditions    `json:"preconditions"`
	SourceTaskNames          []string                 `json:"source_task_names"`
	MergedTask               ProposedMergedTask       `json:"merged_task"`
	Reason                   string                   `json:"reason"`
	PreservesAllChecks       bool                     `json:"preserves_all_checks"`
	PreservesProvenanceLinks bool                     `json:"preserves_provenance_links"`
	DroppedDependencies      []DependencyDropEvidence `json:"dropped_dependencies,omitempty"`
	RewritesActiveLease      bool                     `json:"rewrites_active_lease,omitempty"`
	SafeHandoff              *SafeHandoffSpec         `json:"safe_handoff,omitempty"`
	BudgetDeltaUnits         uint64                   `json:"budget_delta_units"`
	EvidenceRefs             []contract.EvidenceRef   `json:"evidence_refs,omitempty"`
}

// PreservedArtifact binds an intermediate artifact produced prior to
// consolidation so nothing is lost when tasks merge or members retire.
type PreservedArtifact struct {
	ArtifactID      string `json:"artifact_id"`
	SourceTaskName  string `json:"source_task_name"`
	Slot            string `json:"slot"`
	SHA256Digest    string `json:"sha256_digest"`
	BoundToTaskName string `json:"bound_to_task_name"`
}

// SpeculativeDrain cancels unneeded speculative branches safely without
// duplicating external effects.
type SpeculativeDrain struct {
	GroupID                    string   `json:"group_id"`
	CancelTaskNames            []string `json:"cancel_task_names"`
	WinningTaskName            string   `json:"winning_task_name,omitempty"`
	PreservedEvidenceDigest    string   `json:"preserved_evidence_digest,omitempty"`
	NoDuplicateExternalEffects bool     `json:"no_duplicate_external_effects"`
}

// MemberRetirement records the clean retirement of a swarm member during
// consolidation after all active work, reviews, handoffs, and artifacts are accounted for.
type MemberRetirement struct {
	MemberName           string   `json:"member_name"`
	Reason               string   `json:"reason"`
	PreservedArtifactIDs []string `json:"preserved_artifact_ids,omitempty"`
	HandoffIDs           []string `json:"handoff_ids,omitempty"`
	ChangesTargetSlots   bool     `json:"changes_target_slots,omitempty"`
}

// ConsolidationProposal combines pending task merges, artifact preservation,
// safe responsibility handoffs, speculative branch drains, and safe member
// retirements into one coherent, atomic graph revision.
type ConsolidationProposal struct {
	ProposalID         string                 `json:"proposal_id"`
	SwarmID            string                 `json:"swarm_id"`
	Actor              ActorContext           `json:"actor"`
	Preconditions      RevisionPreconditions  `json:"preconditions"`
	Reason             string                 `json:"reason"`
	Merges             []MergeProposal        `json:"merges,omitempty"`
	PreservedArtifacts []PreservedArtifact    `json:"preserved_artifacts,omitempty"`
	Handoffs           []SafeHandoffSpec      `json:"handoffs,omitempty"`
	SpeculativeDrains  []SpeculativeDrain     `json:"speculative_drains,omitempty"`
	Retirements        []MemberRetirement     `json:"retirements,omitempty"`
	TargetSlotsAfter   *int                   `json:"target_slots_after,omitempty"`
	BudgetDeltaUnits   uint64                 `json:"budget_delta_units"`
	EvidenceRefs       []contract.EvidenceRef `json:"evidence_refs,omitempty"`
}

// TestMatrixEntry defines one independent suite/adapter shard for a real
// independent test matrix split/join proposal.
type TestMatrixEntry struct {
	ShardID            string   `json:"shard_id"`
	SuiteName          string   `json:"suite_name"`
	TargetLabel        string   `json:"target_label"`
	InputPinDigest     string   `json:"input_pin_digest"`
	ReadPaths          []string `json:"read_paths,omitempty"`
	WritePaths         []string `json:"write_paths,omitempty"`
	RequiredChecks     []string `json:"required_checks"`
	AcceptanceCriteria []string `json:"acceptance_criteria"`
	EstimatedCostUnits uint64   `json:"estimated_cost_units"`
}

// TestMatrixSplitRequest builds a concrete SplitJoinProposal for an independent
// test matrix parent task (e.g., per-adapter / per-suite validation matrix).
type TestMatrixSplitRequest struct {
	ProposalID                string                 `json:"proposal_id"`
	Actor                     ActorContext           `json:"actor"`
	ParentTaskName            string                 `json:"parent_task_name"`
	JoinTaskName              string                 `json:"join_task_name"`
	JoinOwner                 string                 `json:"join_owner"`
	Reason                    string                 `json:"reason"`
	Entries                   []TestMatrixEntry      `json:"entries"`
	JoinOverheadUnits         uint64                 `json:"join_overhead_units"`
	CoordinationOverheadUnits uint64                 `json:"coordination_overhead_units"`
	EvidenceRefs              []contract.EvidenceRef `json:"evidence_refs,omitempty"`
}

// AuthorityDecision records whether a validated proposal may auto-apply under
// delegated coordinator authority or must be emitted as proposal_only.
type AuthorityDecision struct {
	Mode           contract.AuthorityMode `json:"mode"`
	WithinBudget   bool                   `json:"within_budget"`
	WithinScope    bool                   `json:"within_scope"`
	ApprovedBy     string                 `json:"approved_by,omitempty"`
	ProposalDigest string                 `json:"proposal_digest"`
	Reason         contract.ReasonCode    `json:"reason"`
}

// ValidationReport summarizes a read-only validation pass without mutating any graph.
type ValidationReport struct {
	ProposalID          string            `json:"proposal_id"`
	ProposalDigest      string            `json:"proposal_digest"`
	Kind                string            `json:"kind"` // "split_join", "merge", "consolidation"
	Authority           AuthorityDecision `json:"authority"`
	RewiredDownstream   []string          `json:"rewired_downstream,omitempty"`
	SupersededTasks     []string          `json:"superseded_tasks,omitempty"`
	CreatedTasks        []string          `json:"created_tasks,omitempty"`
	NetBudgetDeltaUnits uint64            `json:"net_budget_delta_units"`
}

func canonicalSHA256(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("canonical marshal: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func isLowerHex64(s string) bool {
	if len(s) > 128 || !utf8.ValidString(s) {
		return false
	}
	ok, err := revw5.TryIsLowerHex64(s, int64(len(s)))
	if err != nil {
		return false
	}
	return ok
}

func clonePublic(p nex.Public) nex.Public {
	return nex.Public{
		Signing:    slices.Clone(p.Signing),
		Encryption: slices.Clone(p.Encryption),
	}
}

func normalizePathFallback(trimmed string) string {
	trimmed = strings.ReplaceAll(trimmed, "\\", "/")
	for strings.HasPrefix(trimmed, "./") {
		trimmed = strings.TrimPrefix(trimmed, "./")
	}
	trimmed = strings.Trim(trimmed, "/")
	for strings.Contains(trimmed, "//") {
		trimmed = strings.ReplaceAll(trimmed, "//", "/")
	}
	return trimmed
}

func normalizePath(p string) string {
	trimmed := strings.TrimSpace(p)
	if len(trimmed) <= 1024 && utf8.ValidString(trimmed) {
		res, err := revw5.TryNormalizePath(trimmed)
		if err == nil && !res.Overflow {
			return res.Path
		}
	}
	return normalizePathFallback(trimmed)
}

func pathWithin(child, parent string) bool {
	c := normalizePath(child)
	p := normalizePath(parent)
	if len(c) <= 1024 && len(p) <= 1024 && utf8.ValidString(c) && utf8.ValidString(p) {
		ok, err := revw5.TryPathWithinNormalized(c, p)
		if err == nil {
			return ok
		}
	}
	if c == "" || p == "" {
		return false
	}
	return c == p || strings.HasPrefix(c, p+"/")
}

func pathsOverlap(a, b string) bool {
	na := normalizePath(a)
	nb := normalizePath(b)
	if len(na) <= 1024 && len(nb) <= 1024 && utf8.ValidString(na) && utf8.ValidString(nb) {
		ok, err := revw5.TryPathsOverlapNormalized(na, nb)
		if err == nil {
			return ok
		}
	}
	if na == "" || nb == "" {
		return false
	}
	return na == nb || strings.HasPrefix(na, nb+"/") || strings.HasPrefix(nb, na+"/")
}

func pathAllowedByEnvelope(path string, envelope []string) bool {
	if len(envelope) == 0 {
		return true
	}
	for _, allowed := range envelope {
		if pathWithin(path, allowed) {
			return true
		}
	}
	return false
}

func sanitizeNexumNameFallback(raw string) string {
	s := strings.TrimSpace(strings.ToLower(raw))
	var b strings.Builder
	b.Grow(len(s))
	lastSep := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if isAlphaNum {
			b.WriteByte(c)
			lastSep = false
		} else if c == '-' || c == '_' || c == '.' || c == ':' || c == '/' || c == ' ' {
			if b.Len() > 0 && !lastSep {
				b.WriteByte('_')
				lastSep = true
			}
		}
	}
	out := strings.Trim(b.String(), "_-")
	if len(out) > 64 {
		out = out[:64]
	}
	return out
}

func sanitizeNexumName(raw string) string {
	s := strings.TrimSpace(strings.ToLower(raw))
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	st := revw5.SanitizeState{}
	for len(s) > 0 && len(st.Out) < 65 {
		chunkEnd := len(s)
		if chunkEnd > 512 {
			chunkEnd = 512
			for chunkEnd > 0 && !utf8.RuneStart(s[chunkEnd]) {
				chunkEnd--
			}
		}
		next, err := revw5.TrySanitizeNexumStep(st, s[:chunkEnd])
		if err != nil || next.Overflow {
			return sanitizeNexumNameFallback(raw)
		}
		st = next
		s = s[chunkEnd:]
	}
	out, err := revw5.TrySanitizeNexumFinish(st)
	if err != nil {
		return sanitizeNexumNameFallback(raw)
	}
	return out
}

func isValidNexumSlotName(s string) bool {
	if len(s) > 128 || !utf8.ValidString(s) {
		return false
	}
	ok, err := revw5.TryIsValidNexumSlotName(s, int64(len(s)))
	if err != nil {
		return false
	}
	return ok
}
