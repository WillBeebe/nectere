package contract

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract/internal/decw5"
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

// Validate enforces dimension, status, reason, and evidence discipline via Fari 5.
func (d DimensionDisposition) Validate(expected Dimension) error {
	if res := AppValidateDispositionCore(d.Dimension.Valid(), d.Dimension == expected, d.Status.Valid(), d.Reason.Valid(), d.Status == DispositionAct && d.Reason == ReasonMissingEvidence); !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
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
	items := e.Slice()
	statuses := make([]string, len(items))
	allFit := true
	for i, d := range items {
		s := string(d.Status)
		if len(s) > 32 || !utf8.ValidString(s) {
			allFit = false
			break
		}
		statuses[i] = s
	}
	if allFit {
		if unk, err := decw5.TryDispositionsHasUnknown(statuses); err == nil {
			return unk
		}
	}
	for _, d := range items {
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

// CheckActionPreconditions verifies an action against live authoritative state via Fari 5.
func CheckActionPreconditions(a Action, live LiveRevisionState) error {
	p := a.Preconditions
	taskGenBad := a.Subject.TaskName != "" && p.ExpectedTaskGen > 0 && live.TaskGenerations[a.Subject.TaskName] != p.ExpectedTaskGen
	activeLeaseBlk := a.Subject.TaskName != "" && p.RequiresLeaseStopped && live.ActiveLeases[a.Subject.TaskName]
	res := AppCheckActionPreconditions(
		p.ExpectedPlanHead != "" && p.ExpectedPlanHead != live.PlanHead,
		p.ExpectedDemandRev > 0 && p.ExpectedDemandRev != live.DemandRev,
		p.ExpectedWorkforceRev > 0 && p.ExpectedWorkforceRev != live.WorkforceRev,
		p.ExpectedPoolRev > 0 && p.ExpectedPoolRev != live.PoolRev,
		taskGenBad, activeLeaseBlk,
	)
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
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

// Validate checks every Revision 5 §1.4 split safety rule via Fari 5.
func (s SplitSpec) Validate() error {
	if res := AppValidateSplitSpecHeader(
		s.RewritesActiveLease, strings.TrimSpace(s.ParentTaskName) != "", strings.TrimSpace(s.ParentPlanHead) != "",
		int64(len(s.Children)), strings.TrimSpace(s.JoinTaskName) != "", strings.TrimSpace(s.JoinOwner) != "",
		s.ReviewPolicyPreserved, s.SharedMutableOutput, s.AuthorizedMergeStep,
	); !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	if ok, err := validateSplitChildrenDecW5(s); ok {
		return err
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

func validateSplitChildrenDecW5(s SplitSpec) (bool, error) {
	if len(s.Children) > 64 || len(s.ParentTaskName) > 256 || len(s.JoinTaskName) > 256 ||
		!utf8.ValidString(s.ParentTaskName) || !utf8.ValidString(s.JoinTaskName) {
		return false, nil
	}
	childrenIn := make([]decw5.SplitChildIn, len(s.Children))
	writePathsIn := make([]decw5.SplitWritePathIn, 0, len(s.Children))
	type wpMeta struct {
		childName string
		norm      string
	}
	wpMetaList := make([]wpMeta, 0, len(s.Children))
	for i, c := range s.Children {
		if len(c.ChildTaskName) > 256 || len(c.IsolatedOutputSlot) > 256 ||
			!utf8.ValidString(c.ChildTaskName) || !utf8.ValidString(c.IsolatedOutputSlot) {
			return false, nil
		}
		childrenIn[i] = decw5.SplitChildIn{
			HasRequiredFields: strings.TrimSpace(c.ChildTaskName) != "" &&
				strings.TrimSpace(c.InputPinDigest) != "" &&
				strings.TrimSpace(c.IsolatedOutputSlot) != "" &&
				strings.TrimSpace(c.AcceptanceCriteria) != "",
			ChildTaskName:      c.ChildTaskName,
			IsolatedOutputSlot: c.IsolatedOutputSlot,
		}
		for _, wp := range c.WritePaths {
			if len(writePathsIn) >= 128 {
				return false, nil
			}
			norm := strings.Trim(strings.TrimSpace(wp), "/")
			if len(norm) > 512 || !utf8.ValidString(norm) {
				return false, nil
			}
			writePathsIn = append(writePathsIn, decw5.SplitWritePathIn{
				ChildIndex: int64(i),
				NormPath:   norm,
				IsEmpty:    norm == "",
			})
			wpMetaList = append(wpMetaList, wpMeta{childName: c.ChildTaskName, norm: norm})
		}
	}
	res, err := decw5.TryValidateSplitChildren(s.ParentTaskName, s.JoinTaskName, childrenIn, writePathsIn)
	if err != nil {
		return false, nil
	}
	if res.Ok {
		return true, nil
	}
	i1, i2 := int(res.BadIndex), int(res.BadIndex2)
	switch res.Msg {
	case "missing_required":
		return true, fmt.Errorf("%w: split child[%d] missing required fields", ErrInvalidDecision, i1)
	case "join_cycle":
		return true, fmt.Errorf("%w: split child %q cycles with join task", ErrActionDependencyCycle, s.Children[i1].ChildTaskName)
	case "dup_child":
		return true, fmt.Errorf("%w: duplicate split child %q", ErrInvalidDecision, s.Children[i1].ChildTaskName)
	case "dup_slot":
		return true, fmt.Errorf("%w: duplicate isolated_output_slot %q", ErrInvalidDecision, s.Children[i1].IsolatedOutputSlot)
	case "empty_write_path":
		return true, fmt.Errorf("%w: empty write path in split child %q", ErrInvalidDecision, s.Children[i1].ChildTaskName)
	case "path_overlap":
		return true, fmt.Errorf("%w: split child %q write path %q overlaps %q (%q)",
			ErrIncompatibleActions, wpMetaList[i1].childName, wpMetaList[i1].norm, wpMetaList[i2].childName, wpMetaList[i2].norm)
	default:
		return true, contractErr(res.ErrCode, res.Msg)
	}
}

func pathsOverlap(a, b string) bool {
	if len(a) <= 512 && len(b) <= 512 && utf8.ValidString(a) && utf8.ValidString(b) {
		if overlap, err := decw5.TryPathsOverlap(a, b); err == nil {
			return overlap
		}
	}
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

// Validate checks every Revision 5 §1.4 merge invariant via Fari 5.
func (m MergeSpec) Validate() error {
	if res := AppValidateMergeSpec(int64(len(m.SourceTaskNames)), strings.TrimSpace(m.MergedTaskName) != "", m.PreservesAllChecks, m.PreservesProvenanceLinks, m.ConvertsReviewerToImplement); !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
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

// Validate enforces Revision 5 §1.4 speculation guardrails via Fari 5.
func (s SpeculationSpec) Validate() error {
	if res := AppValidateSpeculationSpec(
		strings.TrimSpace(s.GroupID) != "", s.BudgetLimitUnits, strings.TrimSpace(s.Hypothesis) != "",
		strings.TrimSpace(s.EvidenceTarget) != "", strings.TrimSpace(s.StopRule) != "", s.SafeCancellation, s.DuplicateExternalEffects,
	); !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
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

// Validate verifies structural, vocabulary, and sub-spec invariants via Fari 5.
func (a Action) Validate() error {
	if res := AppValidateActionCore(
		strings.TrimSpace(a.ActionID) != "", a.Kind.Valid(), a.Dimension.Valid(), a.AuthorityMode.Valid(), a.Reason.Valid(),
		a.Kind == ActionProposeSettlement && a.AuthorityMode != AuthorityProposalOnly,
		a.Kind == ActionSplitTask && a.Params.Split == nil, a.Kind == ActionMergeTasks && a.Params.Merge == nil,
		a.Params.ReuseIdleCount < 0 || a.Params.SpawnBatchCount < 0 || a.Params.TargetSlots < 0,
	); !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	if a.Kind == ActionSplitTask {
		if err := a.Params.Split.Validate(); err != nil {
			return err
		}
	}
	if a.Kind == ActionMergeTasks {
		if err := a.Params.Merge.Validate(); err != nil {
			return err
		}
	}
	if a.Params.Speculation != nil {
		if err := a.Params.Speculation.Validate(); err != nil {
			return err
		}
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
	idxByID := make(map[string]int, len(actions))
	ids := make([]string, len(actions))
	allIDsFit := len(actions) <= 64
	for i, a := range actions {
		if err := a.Validate(); err != nil {
			return err
		}
		if _, dup := idxByID[a.ActionID]; dup {
			return fmt.Errorf("%w: duplicate action_id %q", ErrInvalidDecision, a.ActionID)
		}
		idxByID[a.ActionID] = i
		ids[i] = a.ActionID
		if len(a.ActionID) > 128 || !utf8.ValidString(a.ActionID) {
			allIDsFit = false
		}
	}

	if ok, err := checkActionDAGDecW5(actions, ids, idxByID, allIDsFit); ok {
		if err != nil {
			return err
		}
	} else if err := checkActionDAGFallback(actions, idxByID); err != nil {
		return err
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

func checkActionDAGDecW5(actions []Action, ids []string, idxByID map[string]int, allIDsFit bool) (bool, error) {
	if !allIDsFit {
		return false, nil
	}
	edges := make([]decw5.ActionDepEdge, 0, len(actions))
	for i, a := range actions {
		for _, dep := range a.DependsOnActions {
			depIdx, ok := idxByID[dep]
			if !ok {
				return true, fmt.Errorf("%w: action %q depends on unknown action %q", ErrActionDependencyCycle, a.ActionID, dep)
			}
			if len(edges) >= 256 {
				return false, nil
			}
			edges = append(edges, decw5.ActionDepEdge{FromIdx: int64(i), ToIdx: int64(depIdx)})
		}
	}
	res, err := decw5.TryCheckActionIdsAndCycles(ids, edges)
	if err != nil {
		return false, nil
	}
	if res.Ok {
		return true, nil
	}
	idx := int(res.BadIndex)
	switch res.Msg {
	case "dup_action_id":
		return true, fmt.Errorf("%w: duplicate action_id %q", ErrInvalidDecision, actions[idx].ActionID)
	case "cycle":
		return true, fmt.Errorf("%w: cycle involving %q", ErrActionDependencyCycle, actions[idx].ActionID)
	default:
		return true, contractErr(res.ErrCode, res.Msg)
	}
}

func checkActionDAGFallback(actions []Action, idxByID map[string]int) error {
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[string]int, len(actions))
	var visit func(idx int) error
	visit = func(idx int) error {
		id := actions[idx].ActionID
		switch state[id] {
		case visiting:
			return fmt.Errorf("%w: cycle involving %q", ErrActionDependencyCycle, id)
		case visited:
			return nil
		}
		state[id] = visiting
		for _, dep := range actions[idx].DependsOnActions {
			depIdx, ok := idxByID[dep]
			if !ok {
				return fmt.Errorf("%w: action %q depends on unknown action %q", ErrActionDependencyCycle, id, dep)
			}
			if err := visit(depIdx); err != nil {
				return err
			}
		}
		state[id] = visited
		return nil
	}
	for i := range actions {
		if err := visit(i); err != nil {
			return err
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
	items := make([]decw5.ActionSortItem, len(out))
	canF5 := len(out) <= 64
	for i, a := range out {
		r, err := a.Kind.PhaseRank()
		if err != nil {
			return nil, err
		}
		ranks[a.ActionID] = r
		if len(a.ActionID) > 128 || !utf8.ValidString(a.ActionID) {
			canF5 = false
		}
		items[i] = decw5.ActionSortItem{OrigIdx: int64(i), PhaseRank: int64(r), ActionId: a.ActionID}
	}
	if canF5 {
		if order, err := decw5.TrySortActionIndices(items); err == nil && len(order) == len(out) {
			sorted := make([]Action, len(out))
			for i, idx := range order {
				sorted[i] = out[idx]
			}
			return sorted, nil
		}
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
	SchemaVersion          string               `json:"schema_version"`
	VocabularyVersion      string               `json:"vocabulary_version"`
	VocabularyDigest       string               `json:"vocabulary_digest"`
	DecisionID             string               `json:"decision_id"`
	SnapshotID             string               `json:"snapshot_id"`
	SnapshotDigest         string               `json:"snapshot_digest"`
	TriggerEventID         string               `json:"trigger_event_id"`
	SwarmID                string               `json:"swarm_id"`
	PolicyVersion          string               `json:"policy_version"`
	Fallback               bool                 `json:"fallback,omitempty"`
	FallbackReason         ReasonCode           `json:"fallback_reason,omitempty"`
	Dispositions           EightDispositions    `json:"dispositions"`
	TargetActive           int                  `json:"target_active"`
	ExpectedWorkforceRev   uint64               `json:"expected_workforce_rev"`
	ExpectedDemandRev      uint64               `json:"expected_demand_rev"`
	ExpectedPlanHead       string               `json:"expected_plan_head"`
	Actions                []Action             `json:"actions,omitempty"`
	NoChangeReason         ReasonCode           `json:"no_change_reason,omitempty"`
	NoChangeExplanation    string               `json:"no_change_explanation,omitempty"`
	UnusedSlotsExplanation string               `json:"unused_slots_explanation,omitempty"`
	Deliberation           *DeliberationSummary `json:"deliberation,omitempty"`
	EvaluatedAt            time.Time            `json:"evaluated_at"`
	EvaluationLatency      time.Duration        `json:"evaluation_latency_ns"`
}

// Validate enforces all eight dispositions, version compatibility, action
// compatibility, no-change explanation, and safe fallback abstention via Fari 5.
func (b DecisionBatch) Validate() error {
	if err := CheckVersionCompatibility(b.SchemaVersion, b.VocabularyVersion, b.VocabularyDigest, true); err != nil {
		return err
	}
	hasIDs := strings.TrimSpace(b.DecisionID) != "" && strings.TrimSpace(b.SnapshotID) != "" &&
		strings.TrimSpace(b.TriggerEventID) != "" && strings.TrimSpace(b.SwarmID) != "" &&
		strings.TrimSpace(b.PolicyVersion) != "" && strings.TrimSpace(b.ExpectedPlanHead) != ""
	if res := AppValidateDecisionBatchCore(
		hasIDs, isLowerHex64(b.SnapshotDigest), int64(b.TargetActive), b.EvaluatedAt.IsZero(), int64(b.EvaluationLatency),
		b.Fallback && b.FallbackReason != "" && !b.FallbackReason.Valid(),
		len(b.Actions) == 0, b.NoChangeReason.Valid() && strings.TrimSpace(b.NoChangeExplanation) != "",
	); !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	if err := b.Dispositions.Validate(); err != nil {
		return err
	}
	if err := ValidateActionCompatibility(b.Actions); err != nil {
		return err
	}
	hasUnknown := b.Dispositions.HasUnknown()
	if hasUnknown || b.Fallback {
		if ok, err := checkDecisionBatchSafetyDecW5(hasUnknown, b.Fallback, b.Actions); ok {
			if err != nil {
				return err
			}
		} else {
			for _, a := range b.Actions {
				if a.Params.Speculation != nil || a.Kind == ActionSplitTask || a.Kind == ActionMergeTasks || a.Kind == ActionProposeSettlement {
					return fmt.Errorf("%w: action %s (%s) forbidden on unknown disposition or degraded fallback", ErrInvalidDecision, a.ActionID, a.Kind)
				}
			}
		}
	}
	if len(b.Actions) == 0 {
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

// Valid reports whether s is a valid action apply status via Fari 5.
func (s ActionApplyStatus) Valid() bool {
	return AppActionApplyStatusValid(contractClampStr(string(s), 32))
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

// Validate checks required result identifiers and status invariants via Fari 5.
func (r ActionResult) Validate() error {
	var hasClaimed bool
	var claimed int64
	if r.ActualClaimedCount != nil {
		hasClaimed, claimed = true, int64(*r.ActualClaimedCount)
	}
	if res := AppValidateActionResultCore(
		strings.TrimSpace(r.DecisionID) != "" && strings.TrimSpace(r.ActionID) != "",
		r.Status.Valid(), r.Reason.Valid(), int64(r.PendingLaunchCount), r.RecordedAt.IsZero(),
		hasClaimed, claimed, r.ZeroClaimNoOp,
	); !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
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

// Valid reports whether s is a valid outcome status via Fari 5.
func (s OutcomeStatus) Valid() bool {
	return AppOutcomeStatusValid(contractClampStr(string(s), 32))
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

// Validate checks outcome invariants and observed-vs-forecast separation via Fari 5.
func (o Outcome) Validate() error {
	hasReq := strings.TrimSpace(o.OutcomeID) != "" && strings.TrimSpace(o.DecisionID) != "" &&
		strings.TrimSpace(o.SwarmID) != "" && strings.TrimSpace(o.PolicyVersion) != "" &&
		len(o.ActionIDs) > 0 && !o.RecordedAt.IsZero()
	if res := AppValidateOutcomeCore(
		o.SchemaVersion == SchemaVersion, hasReq, o.Status.Valid(),
		o.WorkloadClass == "" || o.WorkloadClass.Valid(),
		o.Status == OutcomeVerifiedProgress && !o.VerifiedProgress.HasVerifiedProgress(),
	); !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	if err := o.VerifiedProgress.Validate(); err != nil {
		return err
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
	if res, err := decw5.TryValidateDecisionCardHeader(
		strings.TrimSpace(c.DecisionID) != "", c.Phase.Valid(), strings.TrimSpace(c.PolicyVersion) != "",
	); err == nil {
		if !res.Ok {
			return contractErr(res.ErrCode, res.Msg)
		}
	} else if strings.TrimSpace(c.DecisionID) == "" || !c.Phase.Valid() || strings.TrimSpace(c.PolicyVersion) == "" {
		return fmt.Errorf("%w: incomplete decision card metadata", ErrInvalidDecision)
	}
	if err := c.Workforce.Validate(); err != nil {
		return err
	}
	if err := c.Dispositions.Validate(); err != nil {
		return err
	}
	if len(c.BlockerCounts) > 0 && len(c.BlockerCounts) <= 128 {
		keys := make([]string, 0, len(c.BlockerCounts))
		for rc := range c.BlockerCounts {
			keys = append(keys, string(rc))
		}
		slices.Sort(keys)
		in := make([]decw5.BlockerCountIn, len(keys))
		for i, k := range keys {
			rc := ReasonCode(k)
			in[i] = decw5.BlockerCountIn{ReasonValid: rc.Valid(), Count: int64(c.BlockerCounts[rc])}
		}
		if res, err := decw5.TryValidateBlockerCounts(in); err == nil {
			if !res.Ok {
				rc := ReasonCode(keys[res.BadIndex])
				return fmt.Errorf("%w: invalid blocker count (%q=%d)", ErrInvalidDecision, rc, c.BlockerCounts[rc])
			}
			keys = nil
		}
		if keys != nil {
			for rc, cnt := range c.BlockerCounts {
				if !rc.Valid() || cnt < 0 {
					return fmt.Errorf("%w: invalid blocker count (%q=%d)", ErrInvalidDecision, rc, cnt)
				}
			}
		}
	} else {
		for rc, cnt := range c.BlockerCounts {
			if !rc.Valid() || cnt < 0 {
				return fmt.Errorf("%w: invalid blocker count (%q=%d)", ErrInvalidDecision, rc, cnt)
			}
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

// ComputeMissedTaskSeconds returns the exact Revision 5 §8.1 product via Fari 5.
func (m MissedParallelismSample) ComputeMissedTaskSeconds() (float64, error) {
	dur := m.IntervalEnd.Sub(m.IntervalStart).Seconds()
	if dur < 0 {
		dur = 0
	}
	res := AppComputeMissedTaskSeconds(
		m.IntervalEnd.Before(m.IntervalStart), int64(m.ReadyTotal), int64(m.RunningCount),
		int64(m.PendingLaunchCount), int64(m.JointlyFeasibleExtra), m.UnknownInterval, dur,
	)
	if !res.F0 {
		return 0, fmt.Errorf("%w: invalid missed parallelism sample", ErrInvalidDecision)
	}
	return res.F1, nil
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
	res := AppValidateOpaqueToken(contractClampStr(field, 64), contractClampStr(strings.TrimSpace(val), 256))
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	return nil
}

func checkDecisionBatchSafetyDecW5(hasUnknown, fallback bool, actions []Action) (bool, error) {
	if len(actions) > 128 {
		return false, nil
	}
	in := make([]decw5.BatchActionSafetyIn, len(actions))
	for i, a := range actions {
		k := string(a.Kind)
		if len(k) > 32 || !utf8.ValidString(k) {
			return false, nil
		}
		in[i] = decw5.BatchActionSafetyIn{
			HasSpeculation: a.Params.Speculation != nil,
			Kind:           k,
		}
	}
	res, err := decw5.TryValidateDecisionBatchSafety(hasUnknown, fallback, in)
	if err != nil {
		return false, nil
	}
	if res.Ok {
		return true, nil
	}
	a := actions[res.BadIndex]
	return true, fmt.Errorf("%w: action %s (%s) forbidden on unknown disposition or degraded fallback", ErrInvalidDecision, a.ActionID, a.Kind)
}

// control characters in operator-facing text fields via Fari 5 AppValidatePublicText.
func ValidatePublicText(field, text string) error {
	c := contractClampStr(text, 512)
	res := AppValidatePublicText(contractClampStr(field, 64), int64(len(text)), c, contractClampStr(strings.ToLower(c), 512))
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	return nil
}
