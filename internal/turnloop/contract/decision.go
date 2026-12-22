package contract

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Dimension identifies one of the eight mandatory evaluation dimensions checked
// on every managed turn (Revision 5 §1.2).
type Dimension string

const (
	DimWorkforce    Dimension = "workforce"
	DimGraph        Dimension = "graph"
	DimProgress     Dimension = "progress"
	DimResources    Dimension = "resources"
	DimModels       Dimension = "models"
	DimVerification Dimension = "verification"
	DimCooperation  Dimension = "cooperation"
	DimCompletion   Dimension = "completion"
)

// AllDimensions returns the eight evaluation dimensions in canonical order.
func AllDimensions() []Dimension {
	return []Dimension{
		DimWorkforce, DimGraph, DimProgress, DimResources,
		DimModels, DimVerification, DimCooperation, DimCompletion,
	}
}

// Valid reports whether d is in the Fari-compiled closed dimension vocabulary.
func (d Dimension) Valid() bool {
	res, err := TurnLoopPolicyDimensionValid(TurnLoopPolicyDimensionValidInput{
		Dimension: exactASCII(string(d)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// DispositionStatus is the four-valued outcome for each of the eight checks.
type DispositionStatus string

const (
	DispositionAct     DispositionStatus = "act"
	DispositionKeep    DispositionStatus = "keep"
	DispositionBlocked DispositionStatus = "blocked"
	DispositionUnknown DispositionStatus = "unknown"
)

// AllDispositionStatuses returns the closed list of disposition statuses.
func AllDispositionStatuses() []DispositionStatus {
	return []DispositionStatus{
		DispositionAct, DispositionKeep, DispositionBlocked, DispositionUnknown,
	}
}

// Valid reports whether s is in the Fari-compiled disposition vocabulary.
func (s DispositionStatus) Valid() bool {
	res, err := TurnLoopPolicyDispositionValid(TurnLoopPolicyDispositionValidInput{
		Disposition: exactASCII(string(s)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// DimensionDisposition captures the result of one of the eight local checks.
// Unchanged inputs may reuse a validated calculation (indicated by
// ReusedFromSnapshotID), never silently skip a dimension.
type DimensionDisposition struct {
	Dimension            Dimension         `json:"dimension"`
	Status               DispositionStatus `json:"status"`
	Reason               ReasonCode        `json:"reason"`
	LimitingDimension    string            `json:"limiting_dimension,omitempty"`
	EvidenceRefs         []EvidenceRef     `json:"evidence_refs,omitempty"`
	ReusedFromSnapshotID string            `json:"reused_from_snapshot_id,omitempty"`
	Summary              string            `json:"summary,omitempty"`
	BlockerOverlay       *BlockerOverlay   `json:"blocker_overlay,omitempty"`
}

// Validate enforces that d has a valid dimension, status, reason, and evidence
// discipline (missing evidence means unknown, never permission to act).
func (d DimensionDisposition) Validate(expected Dimension) error {
	if !d.Dimension.Valid() || d.Dimension != expected {
		return fmt.Errorf("%w: expected dimension %q, got %q", ErrMissingDisposition, expected, d.Dimension)
	}
	if !d.Status.Valid() {
		return fmt.Errorf("%w: dimension %q has invalid status %q", ErrMissingDisposition, d.Dimension, d.Status)
	}
	if !d.Reason.Valid() {
		return fmt.Errorf("%w: dimension %q has invalid reason %q", ErrMissingDisposition, d.Dimension, d.Reason)
	}
	if d.Status == DispositionAct && d.Reason == ReasonMissingEvidence {
		return fmt.Errorf("%w: dimension %q cannot act on missing_evidence", ErrInvalidDecision, d.Dimension)
	}
	if d.Summary != "" {
		if err := ValidatePublicText("disposition.summary", d.Summary); err != nil {
			return err
		}
	}
	for i, ref := range d.EvidenceRefs {
		if err := ref.Validate(); err != nil {
			return fmt.Errorf("disposition.%s.evidence_refs[%d]: %w", d.Dimension, i, err)
		}
	}
	if d.BlockerOverlay != nil {
		if err := d.BlockerOverlay.Validate(); err != nil {
			return fmt.Errorf("disposition.%s.blocker_overlay: %w", d.Dimension, err)
		}
	}
	return nil
}

// EightDispositions guarantees all eight dimensions are explicitly returned on
// every reasoning cycle.
type EightDispositions struct {
	Workforce    DimensionDisposition `json:"workforce"`
	Graph        DimensionDisposition `json:"graph"`
	Progress     DimensionDisposition `json:"progress"`
	Resources    DimensionDisposition `json:"resources"`
	Models       DimensionDisposition `json:"models"`
	Verification DimensionDisposition `json:"verification"`
	Cooperation  DimensionDisposition `json:"cooperation"`
	Completion   DimensionDisposition `json:"completion"`
}

// Slice returns all eight dispositions in canonical order.
func (e EightDispositions) Slice() [8]DimensionDisposition {
	return [8]DimensionDisposition{
		e.Workforce, e.Graph, e.Progress, e.Resources,
		e.Models, e.Verification, e.Cooperation, e.Completion,
	}
}

// Validate checks every one of the eight dimensions.
func (e EightDispositions) Validate() error {
	dims := AllDimensions()
	items := e.Slice()
	for i, d := range dims {
		if err := items[i].Validate(d); err != nil {
			return err
		}
	}
	return nil
}

// HasUnknown reports whether any of the eight dimensions returned unknown.
func (e EightDispositions) HasUnknown() bool {
	for _, d := range e.Slice() {
		if d.Status == DispositionUnknown {
			return true
		}
	}
	return false
}

// ActionKind enumerates the closed set of native elasticity, graph, dispatch,
// routing, verification, and settlement actions.
type ActionKind string

const (
	ActionExpand              ActionKind = "expand"
	ActionContract            ActionKind = "contract"
	ActionConsolidate         ActionKind = "consolidate"
	ActionYield               ActionKind = "yield"
	ActionSplitTask           ActionKind = "split_task"
	ActionMergeTasks          ActionKind = "merge_tasks"
	ActionReorderTasks        ActionKind = "reorder_tasks"
	ActionAssignMember        ActionKind = "assign_member"
	ActionWakeMember          ActionKind = "wake_member"
	ActionRetireMember        ActionKind = "retire_member"
	ActionTaperModel          ActionKind = "taper_model"
	ActionEscalateModel       ActionKind = "escalate_model"
	ActionInvokeHelper        ActionKind = "invoke_helper"
	ActionStartVerification   ActionKind = "start_verification"
	ActionRequestReproduction ActionKind = "request_reproduction"
	ActionRouteDiscrepancy    ActionKind = "route_discrepancy"
	ActionProposeSettlement   ActionKind = "propose_settlement"
	ActionEmitProposal        ActionKind = "emit_proposal"
)

// AllActionKinds returns the frozen list of supported action kinds.
func AllActionKinds() []ActionKind {
	return []ActionKind{
		ActionExpand, ActionContract, ActionConsolidate, ActionYield,
		ActionSplitTask, ActionMergeTasks, ActionReorderTasks,
		ActionAssignMember, ActionWakeMember, ActionRetireMember,
		ActionTaperModel, ActionEscalateModel, ActionInvokeHelper,
		ActionStartVerification, ActionRequestReproduction, ActionRouteDiscrepancy,
		ActionProposeSettlement, ActionEmitProposal,
	}
}

// Valid reports whether k is in the Fari-compiled closed action vocabulary.
func (k ActionKind) Valid() bool {
	res, err := TurnLoopPolicyActionValid(TurnLoopPolicyActionValidInput{
		Action: exactASCII(string(k)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// PhaseRank returns the Fari-compiled execution phase order (1..7) per
// Revision 5 §1.3.
func (k ActionKind) PhaseRank() (int, error) {
	res, err := TurnLoopPolicyActionPhaseRank(TurnLoopPolicyActionPhaseRankInput{
		Action: exactASCII(string(k)),
	})
	if err != nil || res.Ruling != "grant" {
		return 0, fmt.Errorf("%w: unknown action kind %q", ErrInvalidDecision, k)
	}
	rank, convErr := strconv.Atoi(res.Value)
	if convErr != nil || rank <= 0 {
		return 0, fmt.Errorf("%w: invalid compiled phase rank %q", ErrInvalidDecision, res.Value)
	}
	return rank, nil
}

// CheckActionPairCompatible evaluates the Fari pairwise compatibility rule for
// two actions acting on the same subject key.
func CheckActionPairCompatible(left, right ActionKind) error {
	res, err := TurnLoopPolicyActionPairCompatible(TurnLoopPolicyActionPairCompatibleInput{
		Left:  exactASCII(string(left)),
		Right: exactASCII(string(right)),
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrIncompatibleActions, err)
	}
	if res.Ruling != "grant" || res.Value != "compatible" {
		return fmt.Errorf("%w: %s vs %s (%s)", ErrIncompatibleActions, left, right, res.Reason)
	}
	return nil
}

// CheckActionAuthority evaluates the Fari delegated-authority vs proposal-only
// rule for one action (Revision 5 §1.4 and §9).
func CheckActionAuthority(kind ActionKind, actor MemberRole, withinBudget, withinScope, activeLeaseRewrite bool) (AuthorityMode, error) {
	res, err := TurnLoopPolicyActionAuthority(TurnLoopPolicyActionAuthorityInput{
		Action:             exactASCII(string(kind)),
		ActorRole:          exactASCII(string(actor)),
		WithinBudget:       withinBudget,
		WithinScope:        withinScope,
		ActiveLeaseRewrite: activeLeaseRewrite,
	})
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrAuthorityDenied, err)
	}
	if res.Ruling != "grant" {
		if activeLeaseRewrite {
			return "", fmt.Errorf("%w: %s", ErrActiveLeaseRewrite, res.Reason)
		}
		return "", fmt.Errorf("%w: action %q by %q rejected (%s)", ErrAuthorityDenied, kind, actor, res.Reason)
	}
	return AuthorityMode(res.Value), nil
}

// ActionSubject scopes an action to a group, swarm, task, member, or review.
type ActionSubject struct {
	GroupID    string `json:"group_id,omitempty"`
	SwarmID    string `json:"swarm_id,omitempty"`
	TaskName   string `json:"task_name,omitempty"`
	MemberName string `json:"member_name,omitempty"`
	ReviewID   string `json:"review_id,omitempty"`
	ProfileID  string `json:"profile_id,omitempty"`
}

// ConflictKeys returns every canonical subject key present on s so multi-field
// subjects are checked for pairwise compatibility across all shared targets.
func (s ActionSubject) ConflictKeys() []string {
	keys := make([]string, 0, 5)
	if s.MemberName != "" {
		keys = append(keys, "member:"+s.MemberName)
	}
	if s.TaskName != "" {
		keys = append(keys, "task:"+s.TaskName)
	}
	if s.ReviewID != "" {
		keys = append(keys, "review:"+s.ReviewID)
	}
	if s.GroupID != "" {
		keys = append(keys, "group:"+s.GroupID)
	}
	if s.SwarmID != "" {
		keys = append(keys, "swarm:"+s.SwarmID)
	}
	return keys
}

// ActionPreconditions pins optimistic concurrency checks validated by Nectere
// before committing an action (Revision 5 §5:263).
type ActionPreconditions struct {
	ExpectedPlanHead     string `json:"expected_plan_head,omitempty"`
	ExpectedTaskGen      uint64 `json:"expected_task_gen,omitempty"`
	ExpectedDemandRev    uint64 `json:"expected_demand_rev,omitempty"`
	ExpectedWorkforceRev uint64 `json:"expected_workforce_rev,omitempty"`
	ExpectedPoolRev      uint64 `json:"expected_pool_rev,omitempty"`
	RequiresLeaseStopped bool   `json:"requires_lease_stopped,omitempty"`
}

// LiveRevisionState carries the current authoritative revisions checked against
// ActionPreconditions when rebasing or committing an action.
type LiveRevisionState struct {
	PlanHead        string
	TaskGenerations map[string]uint64
	ActiveLeases    map[string]bool
	DemandRev       uint64
	WorkforceRev    uint64
	PoolRev         uint64
}

// CheckActionPreconditions verifies an action against live authoritative state.
func CheckActionPreconditions(a Action, live LiveRevisionState) error {
	p := a.Preconditions
	if p.ExpectedPlanHead != "" && p.ExpectedPlanHead != live.PlanHead {
		return fmt.Errorf("%w: action %s expected plan %q, live %q", ErrStalePlanHead, a.ActionID, p.ExpectedPlanHead, live.PlanHead)
	}
	if p.ExpectedDemandRev > 0 && p.ExpectedDemandRev != live.DemandRev {
		return fmt.Errorf("%w: action %s expected demand_rev %d, live %d", ErrStaleDemandRevision, a.ActionID, p.ExpectedDemandRev, live.DemandRev)
	}
	if p.ExpectedWorkforceRev > 0 && p.ExpectedWorkforceRev != live.WorkforceRev {
		return fmt.Errorf("%w: action %s expected workforce_rev %d, live %d", ErrStaleWorkforceRevision, a.ActionID, p.ExpectedWorkforceRev, live.WorkforceRev)
	}
	if p.ExpectedPoolRev > 0 && p.ExpectedPoolRev != live.PoolRev {
		return fmt.Errorf("%w: action %s expected pool_rev %d, live %d", ErrStalePoolRevision, a.ActionID, p.ExpectedPoolRev, live.PoolRev)
	}
	if a.Subject.TaskName != "" {
		if p.ExpectedTaskGen > 0 {
			if liveGen := live.TaskGenerations[a.Subject.TaskName]; liveGen != p.ExpectedTaskGen {
				return fmt.Errorf("%w: action %s task %q expected gen %d, live %d",
					ErrStaleTaskGeneration, a.ActionID, a.Subject.TaskName, p.ExpectedTaskGen, liveGen)
			}
		}
		if p.RequiresLeaseStopped && live.ActiveLeases[a.Subject.TaskName] {
			return fmt.Errorf("%w: action %s cannot mutate active lease on task %q", ErrActiveLeaseRewrite, a.ActionID, a.Subject.TaskName)
		}
	}
	return nil
}

// SplitChildSpec defines one child produced by an authorized task split.
type SplitChildSpec struct {
	ChildTaskName      string   `json:"child_task_name"`
	InputPinDigest     string   `json:"input_pin_digest"`
	WritePaths         []string `json:"write_paths,omitempty"`
	IsolatedOutputSlot string   `json:"isolated_output_slot"`
	AcceptanceCriteria string   `json:"acceptance_criteria"`
}

// SplitSpec enforces Revision 5 §1.4 invariants for graph splits.
type SplitSpec struct {
	ParentTaskName        string           `json:"parent_task_name"`
	ParentPlanHead        string           `json:"parent_plan_head"`
	Children              []SplitChildSpec `json:"children"`
	JoinTaskName          string           `json:"join_task_name"`
	JoinOwner             string           `json:"join_owner"`
	ReviewPolicyPreserved bool             `json:"review_policy_preserved"`
	SharedMutableOutput   bool             `json:"shared_mutable_output,omitempty"`
	AuthorizedMergeStep   bool             `json:"authorized_merge_step,omitempty"`
	RewritesActiveLease   bool             `json:"rewrites_active_lease,omitempty"`
}

// Validate checks every Revision 5 §1.4 split safety rule.
func (s SplitSpec) Validate() error {
	if s.RewritesActiveLease {
		return fmt.Errorf("%w: split of %q must hand off or wait", ErrActiveLeaseRewrite, s.ParentTaskName)
	}
	if strings.TrimSpace(s.ParentTaskName) == "" || strings.TrimSpace(s.ParentPlanHead) == "" {
		return fmt.Errorf("%w: split requires parent_task_name and parent_plan_head", ErrInvalidDecision)
	}
	if len(s.Children) < 2 {
		return fmt.Errorf("%w: split requires at least 2 children", ErrInvalidDecision)
	}
	if strings.TrimSpace(s.JoinTaskName) == "" || strings.TrimSpace(s.JoinOwner) == "" {
		return fmt.Errorf("%w: split requires join_task_name and join_owner", ErrInvalidDecision)
	}
	if !s.ReviewPolicyPreserved {
		return fmt.Errorf("%w: split must preserve review policy", ErrInvalidDecision)
	}
	if s.SharedMutableOutput && !s.AuthorizedMergeStep {
		return fmt.Errorf("%w: shared mutable output invalidates split without isolated outputs and authorized merge step", ErrInvalidDecision)
	}
	seenNames := map[string]struct{}{s.ParentTaskName: {}}
	seenSlots := make(map[string]struct{}, len(s.Children))
	seenPaths := make(map[string]string)
	for i, c := range s.Children {
		if strings.TrimSpace(c.ChildTaskName) == "" || strings.TrimSpace(c.InputPinDigest) == "" ||
			strings.TrimSpace(c.IsolatedOutputSlot) == "" || strings.TrimSpace(c.AcceptanceCriteria) == "" {
			return fmt.Errorf("%w: split child[%d] missing required fields", ErrInvalidDecision, i)
		}
		if c.ChildTaskName == s.JoinTaskName {
			return fmt.Errorf("%w: split child %q cycles with join task", ErrActionDependencyCycle, c.ChildTaskName)
		}
		if _, dup := seenNames[c.ChildTaskName]; dup {
			return fmt.Errorf("%w: duplicate split child %q", ErrInvalidDecision, c.ChildTaskName)
		}
		seenNames[c.ChildTaskName] = struct{}{}
		if _, dup := seenSlots[c.IsolatedOutputSlot]; dup {
			return fmt.Errorf("%w: duplicate isolated_output_slot %q", ErrInvalidDecision, c.IsolatedOutputSlot)
		}
		seenSlots[c.IsolatedOutputSlot] = struct{}{}
		for _, wp := range c.WritePaths {
			norm := strings.Trim(strings.TrimSpace(wp), "/")
			if norm == "" {
				return fmt.Errorf("%w: empty write path in split child %q", ErrInvalidDecision, c.ChildTaskName)
			}
			for prevPath, prevChild := range seenPaths {
				if pathsOverlap(norm, prevPath) {
					return fmt.Errorf("%w: split child %q write path %q overlaps %q (%q)",
						ErrIncompatibleActions, c.ChildTaskName, norm, prevChild, prevPath)
				}
			}
			seenPaths[norm] = c.ChildTaskName
		}
	}
	return nil
}

func pathsOverlap(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// MergeSpec enforces Revision 5 §1.4 invariants for graph merges.
type MergeSpec struct {
	SourceTaskNames             []string `json:"source_task_names"`
	MergedTaskName              string   `json:"merged_task_name"`
	PreservesAllChecks          bool     `json:"preserves_all_checks"`
	PreservesProvenanceLinks    bool     `json:"preserves_provenance_links"`
	ConvertsReviewerToImplement bool     `json:"converts_reviewer_to_implement,omitempty"`
}

// Validate checks every Revision 5 §1.4 merge invariant.
func (m MergeSpec) Validate() error {
	if len(m.SourceTaskNames) < 2 || strings.TrimSpace(m.MergedTaskName) == "" {
		return fmt.Errorf("%w: merge requires >= 2 source tasks and merged_task_name", ErrInvalidDecision)
	}
	if !m.PreservesAllChecks || !m.PreservesProvenanceLinks {
		return fmt.Errorf("%w: merge must retain all required checks and provenance links", ErrInvalidDecision)
	}
	if m.ConvertsReviewerToImplement {
		return fmt.Errorf("%w: merge cannot convert independent reviewers into implementers", ErrAuthorityDenied)
	}
	return nil
}

// SpeculationSpec enforces Revision 5 §1.4 bounds for speculative branches.
type SpeculationSpec struct {
	GroupID                  string `json:"group_id"`
	BudgetLimitUnits         uint64 `json:"budget_limit_units"`
	Hypothesis               string `json:"hypothesis"`
	EvidenceTarget           string `json:"evidence_target"`
	StopRule                 string `json:"stop_rule"`
	SafeCancellation         bool   `json:"safe_cancellation"`
	DuplicateExternalEffects bool   `json:"duplicate_external_effects,omitempty"`
}

// Validate enforces Revision 5 §1.4 speculation guardrails.
func (s SpeculationSpec) Validate() error {
	if strings.TrimSpace(s.GroupID) == "" || s.BudgetLimitUnits == 0 ||
		strings.TrimSpace(s.Hypothesis) == "" || strings.TrimSpace(s.EvidenceTarget) == "" ||
		strings.TrimSpace(s.StopRule) == "" {
		return fmt.Errorf("%w: speculation requires group, positive budget, hypothesis, evidence target, and stop rule", ErrInvalidDecision)
	}
	if !s.SafeCancellation {
		return fmt.Errorf("%w: speculation requires safe_cancellation", ErrInvalidDecision)
	}
	if s.DuplicateExternalEffects {
		return fmt.Errorf("%w: speculation forbids duplicate external effects", ErrInvalidDecision)
	}
	return nil
}

// ActionParams carries typed parameters for an Action without untyped maps.
type ActionParams struct {
	TargetSlots     int              `json:"target_slots,omitempty"`
	DeltaSlots      int              `json:"delta_slots,omitempty"`
	ReuseIdleCount  int              `json:"reuse_idle_count,omitempty"`
	SpawnBatchCount int              `json:"spawn_batch_count,omitempty"`
	AssignTaskNames []string         `json:"assign_task_names,omitempty"`
	ReviewTaskNames []string         `json:"review_task_names,omitempty"`
	ProfileID       string           `json:"profile_id,omitempty"`
	TargetModel     string           `json:"target_model,omitempty"`
	HelperName      string           `json:"helper_name,omitempty"`
	ProposalGateID  string           `json:"proposal_gate_id,omitempty"`
	Split           *SplitSpec       `json:"split,omitempty"`
	Merge           *MergeSpec       `json:"merge,omitempty"`
	Speculation     *SpeculationSpec `json:"speculation,omitempty"`
}

// Action is one ordered, compatibility-checked operation inside a DecisionBatch.
type Action struct {
	ActionID         string              `json:"action_id"`
	Kind             ActionKind          `json:"kind"`
	Dimension        Dimension           `json:"dimension"`
	Subject          ActionSubject       `json:"subject"`
	AuthorityMode    AuthorityMode       `json:"authority_mode"`
	Preconditions    ActionPreconditions `json:"preconditions"`
	DependsOnActions []string            `json:"depends_on_actions,omitempty"`
	Reason           ReasonCode          `json:"reason"`
	EvidenceRefs     []EvidenceRef       `json:"evidence_refs,omitempty"`
	Params           ActionParams        `json:"params,omitempty"`
}

// Validate verifies structural, vocabulary, and sub-spec invariants for a.
func (a Action) Validate() error {
	if strings.TrimSpace(a.ActionID) == "" {
		return fmt.Errorf("%w: action requires action_id", ErrInvalidDecision)
	}
	if !a.Kind.Valid() {
		return fmt.Errorf("%w: action %s has unknown kind %q", ErrInvalidDecision, a.ActionID, a.Kind)
	}
	if !a.Dimension.Valid() {
		return fmt.Errorf("%w: action %s has unknown dimension %q", ErrInvalidDecision, a.ActionID, a.Dimension)
	}
	if !a.AuthorityMode.Valid() {
		return fmt.Errorf("%w: action %s has invalid authority_mode %q", ErrInvalidDecision, a.ActionID, a.AuthorityMode)
	}
	if !a.Reason.Valid() {
		return fmt.Errorf("%w: action %s has unknown reason %q", ErrInvalidDecision, a.ActionID, a.Reason)
	}
	if a.Kind == ActionProposeSettlement && a.AuthorityMode != AuthorityProposalOnly {
		return fmt.Errorf("%w: propose_settlement must be proposal_only", ErrAuthorityDenied)
	}
	if a.Kind == ActionSplitTask {
		if a.Params.Split == nil {
			return fmt.Errorf("%w: split_task %s requires params.split", ErrInvalidDecision, a.ActionID)
		}
		if err := a.Params.Split.Validate(); err != nil {
			return err
		}
	}
	if a.Kind == ActionMergeTasks {
		if a.Params.Merge == nil {
			return fmt.Errorf("%w: merge_tasks %s requires params.merge", ErrInvalidDecision, a.ActionID)
		}
		if err := a.Params.Merge.Validate(); err != nil {
			return err
		}
	}
	if a.Params.Speculation != nil {
		if err := a.Params.Speculation.Validate(); err != nil {
			return err
		}
	}
	if a.Params.ReuseIdleCount < 0 || a.Params.SpawnBatchCount < 0 || a.Params.TargetSlots < 0 {
		return fmt.Errorf("%w: action %s slot counts cannot be negative", ErrInvalidDecision, a.ActionID)
	}
	for i, ref := range a.EvidenceRefs {
		if err := ref.Validate(); err != nil {
			return fmt.Errorf("action.%s.evidence_refs[%d]: %w", a.ActionID, i, err)
		}
	}
	return nil
}

// ValidateActionCompatibility checks uniqueness, acyclicity of dependencies,
// and pairwise Fari compatibility across all actions targeting the same subject.
func ValidateActionCompatibility(actions []Action) error {
	byID := make(map[string]Action, len(actions))
	for _, a := range actions {
		if err := a.Validate(); err != nil {
			return err
		}
		if _, dup := byID[a.ActionID]; dup {
			return fmt.Errorf("%w: duplicate action_id %q", ErrInvalidDecision, a.ActionID)
		}
		byID[a.ActionID] = a
	}

	// Detect missing or cyclic dependencies via DFS color marking.
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[string]int, len(actions))
	var visit func(id string) error
	visit = func(id string) error {
		switch state[id] {
		case visiting:
			return fmt.Errorf("%w: cycle involving %q", ErrActionDependencyCycle, id)
		case visited:
			return nil
		}
		state[id] = visiting
		for _, dep := range byID[id].DependsOnActions {
			if _, ok := byID[dep]; !ok {
				return fmt.Errorf("%w: action %q depends on unknown action %q", ErrActionDependencyCycle, id, dep)
			}
			if err := visit(dep); err != nil {
				return err
			}
		}
		state[id] = visited
		return nil
	}
	for _, a := range actions {
		if err := visit(a.ActionID); err != nil {
			return err
		}
	}

	// Pairwise compatibility across every shared subject key (deterministic key order).
	bySubject := make(map[string][]int)
	for idx, a := range actions {
		for _, key := range a.Subject.ConflictKeys() {
			bySubject[key] = append(bySubject[key], idx)
		}
	}
	subjectKeys := make([]string, 0, len(bySubject))
	for k := range bySubject {
		subjectKeys = append(subjectKeys, k)
	}
	slices.Sort(subjectKeys)

	type actionPair struct{ i, j int }
	checked := make(map[actionPair]struct{})
	for _, subj := range subjectKeys {
		indices := bySubject[subj]
		for aIdx := 0; aIdx < len(indices); aIdx++ {
			for bIdx := aIdx + 1; bIdx < len(indices); bIdx++ {
				i, j := indices[aIdx], indices[bIdx]
				if i > j {
					i, j = j, i
				}
				pair := actionPair{i: i, j: j}
				if _, done := checked[pair]; done {
					continue
				}
				checked[pair] = struct{}{}
				if err := CheckActionPairCompatible(actions[i].Kind, actions[j].Kind); err != nil {
					return fmt.Errorf("subject %s (%s vs %s): %w", subj, actions[i].ActionID, actions[j].ActionID, err)
				}
			}
		}
	}
	return nil
}

// SortActionsForExecution returns a deterministically ordered copy of actions
// matching Revision 5 §1.3 phase priority, breaking ties by ActionID.
func SortActionsForExecution(actions []Action) ([]Action, error) {
	if err := ValidateActionCompatibility(actions); err != nil {
		return nil, err
	}
	out := slices.Clone(actions)
	ranks := make(map[string]int, len(out))
	for _, a := range out {
		r, err := a.Kind.PhaseRank()
		if err != nil {
			return nil, err
		}
		ranks[a.ActionID] = r
	}
	slices.SortStableFunc(out, func(a, b Action) int {
		if ra, rb := ranks[a.ActionID], ranks[b.ActionID]; ra != rb {
			if ra < rb {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ActionID, b.ActionID)
	})
	return out, nil
}

// DecisionBatch is the single versioned output emitted per managed turn or
// non-turn trigger containing all eight dispositions and zero or more
// compatible actions (Revision 5 §5:251,259).
type DecisionBatch struct {
	SchemaVersion          string            `json:"schema_version"`
	VocabularyVersion      string            `json:"vocabulary_version"`
	VocabularyDigest       string            `json:"vocabulary_digest"`
	DecisionID             string            `json:"decision_id"`
	SnapshotID             string            `json:"snapshot_id"`
	SnapshotDigest         string            `json:"snapshot_digest"`
	TriggerEventID         string            `json:"trigger_event_id"`
	SwarmID                string            `json:"swarm_id"`
	PolicyVersion          string            `json:"policy_version"`
	Fallback               bool              `json:"fallback,omitempty"`
	FallbackReason         ReasonCode        `json:"fallback_reason,omitempty"`
	Dispositions           EightDispositions `json:"dispositions"`
	TargetActive           int               `json:"target_active"`
	ExpectedWorkforceRev   uint64            `json:"expected_workforce_rev"`
	ExpectedDemandRev      uint64            `json:"expected_demand_rev"`
	ExpectedPlanHead       string            `json:"expected_plan_head"`
	Actions                []Action          `json:"actions,omitempty"`
	NoChangeReason         ReasonCode        `json:"no_change_reason,omitempty"`
	NoChangeExplanation    string            `json:"no_change_explanation,omitempty"`
	UnusedSlotsExplanation string               `json:"unused_slots_explanation,omitempty"`
	Deliberation           *DeliberationSummary `json:"deliberation,omitempty"`
	EvaluatedAt            time.Time            `json:"evaluated_at"`
	EvaluationLatency      time.Duration        `json:"evaluation_latency_ns"`
}

// Validate enforces all eight dispositions, version compatibility, action
// compatibility, no-change explanation, and safe fallback abstention rules.
func (b DecisionBatch) Validate() error {
	if err := CheckVersionCompatibility(b.SchemaVersion, b.VocabularyVersion, b.VocabularyDigest, true); err != nil {
		return err
	}
	if strings.TrimSpace(b.DecisionID) == "" || strings.TrimSpace(b.SnapshotID) == "" ||
		strings.TrimSpace(b.TriggerEventID) == "" || strings.TrimSpace(b.SwarmID) == "" ||
		strings.TrimSpace(b.PolicyVersion) == "" || strings.TrimSpace(b.ExpectedPlanHead) == "" {
		return fmt.Errorf("%w: missing required decision batch identity fields", ErrInvalidDecision)
	}
	if !isLowerHex64(b.SnapshotDigest) {
		return fmt.Errorf("%w: snapshot_digest must be 64 lowercase hex chars", ErrInvalidDecision)
	}
	if b.TargetActive < 0 {
		return fmt.Errorf("%w: target_active cannot be negative", ErrInvalidDecision)
	}
	if b.EvaluatedAt.IsZero() || b.EvaluationLatency < 0 {
		return fmt.Errorf("%w: invalid evaluated_at or evaluation_latency_ns", ErrInvalidDecision)
	}
	if b.Fallback && b.FallbackReason != "" && !b.FallbackReason.Valid() {
		return fmt.Errorf("%w: invalid fallback_reason %q", ErrInvalidDecision, b.FallbackReason)
	}
	if err := b.Dispositions.Validate(); err != nil {
		return err
	}
	if err := ValidateActionCompatibility(b.Actions); err != nil {
		return err
	}
	if b.Dispositions.HasUnknown() || b.Fallback {
		for _, a := range b.Actions {
			if a.Params.Speculation != nil || a.Kind == ActionSplitTask || a.Kind == ActionMergeTasks || a.Kind == ActionProposeSettlement {
				return fmt.Errorf("%w: action %s (%s) forbidden on unknown disposition or degraded fallback",
					ErrInvalidDecision, a.ActionID, a.Kind)
			}
		}
	}
	if len(b.Actions) == 0 {
		if !b.NoChangeReason.Valid() || strings.TrimSpace(b.NoChangeExplanation) == "" {
			return fmt.Errorf("%w: zero-action decision requires valid no_change_reason and no_change_explanation", ErrInvalidDecision)
		}
		if err := ValidatePublicText("no_change_explanation", b.NoChangeExplanation); err != nil {
			return err
		}
	}
	if b.UnusedSlotsExplanation != "" {
		if err := ValidatePublicText("unused_slots_explanation", b.UnusedSlotsExplanation); err != nil {
			return err
		}
	}
	if b.Deliberation != nil {
		if err := b.Deliberation.Validate(); err != nil {
			return fmt.Errorf("decision_batch.deliberation: %w", err)
		}
	}
	return nil
}

// ActionApplyStatus records the execution outcome of a committed or skipped action.
type ActionApplyStatus string

const (
	ApplyApplied  ActionApplyStatus = "applied"
	ApplyPending  ActionApplyStatus = "pending"
	ApplyRejected ActionApplyStatus = "rejected"
	ApplyStale    ActionApplyStatus = "stale"
	ApplyUnknown  ActionApplyStatus = "unknown"
)

// Valid reports whether s is a valid action apply status.
func (s ActionApplyStatus) Valid() bool {
	switch s {
	case ApplyApplied, ApplyPending, ApplyRejected, ApplyStale, ApplyUnknown:
		return true
	default:
		return false
	}
}

// ActionResult links an Action to its commit or deferral status (Revision 5 §5:260).
// An issued spawn counts as PendingLaunchCount immediately, not as a free slot
// or a confirmed active member.
type ActionResult struct {
	DecisionID            string            `json:"decision_id"`
	ActionID              string            `json:"action_id"`
	Status                ActionApplyStatus `json:"status"`
	Reason                ReasonCode        `json:"reason"`
	ReceiptRef            string            `json:"receipt_ref,omitempty"`
	ResultingPlanHead     string            `json:"resulting_plan_head,omitempty"`
	ResultingDemandRev    uint64            `json:"resulting_demand_rev,omitempty"`
	ResultingWorkforceRev uint64            `json:"resulting_workforce_rev,omitempty"`
	PendingLaunchCount    int               `json:"pending_launch_count,omitempty"`
	ActualClaimedCount    *int              `json:"actual_claimed_count,omitempty"`
	ZeroClaimNoOp         bool              `json:"zero_claim_no_op,omitempty"`
	RejectionReasons      []PairRejection   `json:"rejection_reasons,omitempty"`
	RecordedAt            time.Time         `json:"recorded_at"`
}

// Validate checks required result identifiers and status invariants.
func (r ActionResult) Validate() error {
	if strings.TrimSpace(r.DecisionID) == "" || strings.TrimSpace(r.ActionID) == "" {
		return fmt.Errorf("%w: action result requires decision_id and action_id", ErrInvalidDecision)
	}
	if !r.Status.Valid() || !r.Reason.Valid() {
		return fmt.Errorf("%w: action result has invalid status %q or reason %q", ErrInvalidDecision, r.Status, r.Reason)
	}
	if r.PendingLaunchCount < 0 || r.RecordedAt.IsZero() {
		return fmt.Errorf("%w: invalid pending_launch_count or recorded_at", ErrInvalidDecision)
	}
	if r.ActualClaimedCount != nil && *r.ActualClaimedCount < 0 {
		return fmt.Errorf("%w: actual_claimed_count cannot be negative (%d)", ErrInvalidDecision, *r.ActualClaimedCount)
	}
	if r.ZeroClaimNoOp && r.ActualClaimedCount != nil && *r.ActualClaimedCount > 0 {
		return fmt.Errorf("%w: zero_claim_no_op cannot be true when actual_claimed_count is %d", ErrInvalidDecision, *r.ActualClaimedCount)
	}
	for i, pr := range r.RejectionReasons {
		if err := pr.Validate(); err != nil {
			return fmt.Errorf("action_result.rejection_reasons[%d]: %w", i, err)
		}
	}
	return nil
}

// OutcomeStatus categorizes observed downstream consequences of committed actions.
type OutcomeStatus string

const (
	OutcomeVerifiedProgress OutcomeStatus = "verified_progress"
	OutcomeRejected         OutcomeStatus = "rejected"
	OutcomeTimeout          OutcomeStatus = "timeout"
	OutcomeInconclusive     OutcomeStatus = "inconclusive"
	OutcomeRolledBack       OutcomeStatus = "rolled_back"
)

// Valid reports whether s is a valid outcome status.
func (s OutcomeStatus) Valid() bool {
	switch s {
	case OutcomeVerifiedProgress, OutcomeRejected, OutcomeTimeout, OutcomeInconclusive, OutcomeRolledBack:
		return true
	default:
		return false
	}
}

// Outcome connects later verified progress or failure to committed actions
// while keeping forecasts and unchosen alternatives strictly separate
// (Revision 5 §§5:261 and 8.3).
type Outcome struct {
	SchemaVersion        string                 `json:"schema_version"`
	OutcomeID            string                 `json:"outcome_id"`
	DecisionID           string                 `json:"decision_id"`
	ActionIDs            []string               `json:"action_ids"`
	SwarmID              string                 `json:"swarm_id"`
	PolicyVersion        string                 `json:"policy_version"`
	WorkloadClass        WorkClass              `json:"workload_class,omitempty"`
	ProfileID            string                 `json:"profile_id,omitempty"`
	Status               OutcomeStatus          `json:"status"`
	VerifiedProgress     ProgressDelta          `json:"verified_progress"`
	ObservedUsage        *ObservedResourceUsage `json:"observed_usage,omitempty"`
	ForecastRef          string                 `json:"forecast_ref,omitempty"`
	UnchosenAlternatives []string               `json:"unchosen_alternatives,omitempty"`
	EvidenceRefs         []EvidenceRef          `json:"evidence_refs,omitempty"`
	RecordedAt           time.Time              `json:"recorded_at"`
}

// Validate checks outcome invariants and observed-vs-forecast separation.
func (o Outcome) Validate() error {
	if o.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: outcome schema %q", ErrIncompatibleSchema, o.SchemaVersion)
	}
	if strings.TrimSpace(o.OutcomeID) == "" || strings.TrimSpace(o.DecisionID) == "" ||
		strings.TrimSpace(o.SwarmID) == "" || strings.TrimSpace(o.PolicyVersion) == "" ||
		len(o.ActionIDs) == 0 || o.RecordedAt.IsZero() {
		return fmt.Errorf("%w: incomplete outcome record", ErrInvalidDecision)
	}
	if !o.Status.Valid() {
		return fmt.Errorf("%w: invalid outcome status %q", ErrInvalidDecision, o.Status)
	}
	if o.WorkloadClass != "" && !o.WorkloadClass.Valid() {
		return fmt.Errorf("%w: invalid workload_class %q", ErrInvalidDecision, o.WorkloadClass)
	}
	if err := o.VerifiedProgress.Validate(); err != nil {
		return err
	}
	if o.Status == OutcomeVerifiedProgress && !o.VerifiedProgress.HasVerifiedProgress() {
		return fmt.Errorf("%w: verified_progress outcome requires at least one verified progress count", ErrInvalidDecision)
	}
	if o.ObservedUsage != nil {
		if err := o.ObservedUsage.Validate(); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidDecision, err)
		}
	}
	for i, ref := range o.EvidenceRefs {
		if err := ref.Validate(); err != nil {
			return fmt.Errorf("outcome.evidence_refs[%d]: %w", i, err)
		}
	}
	return nil
}

// DecisionCard is the privacy-safe operator projection rendered in AuxPane and
// status views (Revision 5 §8.2). It never carries raw prompts, transcripts,
// host paths, or sibling swarm task text.
type DecisionCard struct {
	DecisionID             string             `json:"decision_id"`
	TurnSequence           uint64             `json:"turn_sequence"`
	Phase                  TurnPhase          `json:"phase"`
	PolicyVersion          string             `json:"policy_version"`
	Fallback               bool               `json:"fallback,omitempty"`
	Workforce              WorkforceCounts    `json:"workforce"`
	ReadyWorkCount         int                `json:"ready_work_count"`
	EligibleReviewCount    int                `json:"eligible_review_count"`
	SplitCandidateCount    int                `json:"split_candidate_count"`
	TargetActive           int                `json:"target_active"`
	Dispositions           EightDispositions  `json:"dispositions"`
	BlockerCounts          map[ReasonCode]int `json:"blocker_counts,omitempty"`
	ActionSummary          []string           `json:"action_summary,omitempty"`
	OutcomeSummary         string             `json:"outcome_summary"`
	UnusedSlotsExplanation string             `json:"unused_slots_explanation,omitempty"`
}

// ValidatePublicSafe enforces Revision 5 §§8.2 and 8.5 privacy rules on c.
func (c DecisionCard) ValidatePublicSafe() error {
	if strings.TrimSpace(c.DecisionID) == "" || !c.Phase.Valid() || strings.TrimSpace(c.PolicyVersion) == "" {
		return fmt.Errorf("%w: incomplete decision card metadata", ErrInvalidDecision)
	}
	if err := c.Workforce.Validate(); err != nil {
		return err
	}
	if err := c.Dispositions.Validate(); err != nil {
		return err
	}
	for rc, cnt := range c.BlockerCounts {
		if !rc.Valid() || cnt < 0 {
			return fmt.Errorf("%w: invalid blocker count (%q=%d)", ErrInvalidDecision, rc, cnt)
		}
	}
	for i, line := range c.ActionSummary {
		if err := ValidatePublicText(fmt.Sprintf("action_summary[%d]", i), line); err != nil {
			return err
		}
	}
	if err := ValidatePublicText("outcome_summary", c.OutcomeSummary); err != nil {
		return err
	}
	if c.UnusedSlotsExplanation != "" {
		if err := ValidatePublicText("unused_slots_explanation", c.UnusedSlotsExplanation); err != nil {
			return err
		}
	}
	return nil
}

// MissedParallelismSample measures interval-integrated jointly feasible
// unassigned work excluding pending launches (Revision 5 §8.1).
type MissedParallelismSample struct {
	IntervalStart        time.Time          `json:"interval_start"`
	IntervalEnd          time.Time          `json:"interval_end"`
	ReadyTotal           int                `json:"ready_total"`
	RunningCount         int                `json:"running_count"`
	PendingLaunchCount   int                `json:"pending_launch_count"`
	JointlyFeasibleExtra int                `json:"jointly_feasible_extra"`
	MissedTaskSeconds    float64            `json:"missed_task_seconds"`
	LatentSplitCount     int                `json:"latent_split_count,omitempty"`
	IsLowerBound         bool               `json:"is_lower_bound,omitempty"`
	UnknownInterval      bool               `json:"unknown_interval,omitempty"`
	BlockersByReason     map[ReasonCode]int `json:"blockers_by_reason,omitempty"`
}

// ComputeMissedTaskSeconds returns the exact Revision 5 §8.1 product of
// jointly feasible extra assignments (excluding pending launches) and interval
// duration in seconds. Unknown intervals return 0 so callers track them separately.
func (m MissedParallelismSample) ComputeMissedTaskSeconds() (float64, error) {
	if m.IntervalEnd.Before(m.IntervalStart) {
		return 0, fmt.Errorf("%w: interval_end precedes interval_start", ErrInvalidDecision)
	}
	if m.ReadyTotal < 0 || m.RunningCount < 0 || m.PendingLaunchCount < 0 || m.JointlyFeasibleExtra < 0 {
		return 0, fmt.Errorf("%w: negative counts in missed parallelism sample", ErrInvalidDecision)
	}
	if m.UnknownInterval {
		return 0, nil
	}
	unassigned := m.ReadyTotal - m.RunningCount - m.PendingLaunchCount
	if unassigned < 0 {
		unassigned = 0
	}
	missed := m.JointlyFeasibleExtra
	if missed > unassigned {
		missed = unassigned
	}
	return float64(missed) * m.IntervalEnd.Sub(m.IntervalStart).Seconds(), nil
}

// PhaseLatencySample separates decision, launch, execution, and contraction
// latencies per Revision 5 §§8.1 and 8.5.
type PhaseLatencySample struct {
	FitToDecision       time.Duration `json:"fit_to_decision_ns"`
	DecisionToStart     time.Duration `json:"decision_to_start_ns"`
	StartToUsefulResult time.Duration `json:"start_to_useful_result_ns"`
	ContractToRelease   time.Duration `json:"contract_to_release_ns"`
	AdmissionLatency    time.Duration `json:"admission_latency_ns"`
	QueueDelay          time.Duration `json:"queue_delay_ns"`
}

func validateOpaqueToken(field, val string) error {
	s := strings.TrimSpace(val)
	if s == "" || len(s) > 128 {
		return fmt.Errorf("%w: %s must be 1..128 chars", ErrPublicSafetyViolation, field)
	}
	if strings.ContainsAny(s, " \t\r\n/\\@") || strings.Contains(s, "..") {
		return fmt.Errorf("%w: %s contains disallowed path or whitespace characters", ErrPublicSafetyViolation, field)
	}
	return nil
}

// ValidatePublicText rejects raw host paths, email addresses, swarm IDs, or
// control characters in operator-facing text fields.
func ValidatePublicText(field, text string) error {
	if len(text) > 512 {
		return fmt.Errorf("%w: %s exceeds 512 chars", ErrPublicSafetyViolation, field)
	}
	for i := 0; i < len(text); i++ {
		if text[i] < 0x20 && text[i] != '\n' && text[i] != '\t' {
			return fmt.Errorf("%w: %s contains control byte", ErrPublicSafetyViolation, field)
		}
	}
	lower := strings.ToLower(text)
	for _, forbidden := range []string{"/usr/", "/home/", "/var/", "/tmp/", "/etc/", "c:\\", "swm-", "prompt:", "transcript:"} {
		if strings.Contains(lower, forbidden) {
			return fmt.Errorf("%w: %s contains forbidden public token %q", ErrPublicSafetyViolation, field, forbidden)
		}
	}
	if containsEmailPattern(text) {
		return fmt.Errorf("%w: %s contains email-like identifier", ErrPublicSafetyViolation, field)
	}
	return nil
}

func containsEmailPattern(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] != '@' || i == 0 || i+3 >= len(s) {
			continue
		}
		prev := s[i-1]
		if !isIdentChar(prev) {
			continue
		}
		rest := s[i+1:]
		dot := strings.IndexByte(rest, '.')
		if dot > 0 && dot+1 < len(rest) && isIdentChar(rest[0]) && isIdentChar(rest[dot+1]) {
			return true
		}
	}
	return false
}

func isIdentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.'
}
