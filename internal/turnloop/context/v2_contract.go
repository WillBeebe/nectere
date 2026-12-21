package context

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// ContractVersionV2 identifies the v2 turnloop contract line.
	ContractVersionV2 = "v2"

	// SchemaVersionV2 identifies v2 wire/snapshot payloads.
	SchemaVersionV2 = "nectere/turnloop-contract/v2"

	// VocabularyVersionV2 identifies the closed v2 Fari decision vocabulary.
	VocabularyVersionV2 = "nectere/turnloop-fari/v2"
)

var (
	// ErrUnknownAction is returned fail-closed when an unknown action kind is encountered.
	// Unknown actions are never silently discarded.
	ErrUnknownAction = errors.New("turnloop/context: unknown action kind (never silently discarded)")
)

// DimensionV2 extends v1's eight dimensions with the ninth dimension "context".
type DimensionV2 string

const (
	DimWorkforceV2    DimensionV2 = DimensionV2(contract.DimWorkforce)
	DimGraphV2        DimensionV2 = DimensionV2(contract.DimGraph)
	DimProgressV2     DimensionV2 = DimensionV2(contract.DimProgress)
	DimResourcesV2    DimensionV2 = DimensionV2(contract.DimResources)
	DimModelsV2       DimensionV2 = DimensionV2(contract.DimModels)
	DimVerificationV2 DimensionV2 = DimensionV2(contract.DimVerification)
	DimCooperationV2  DimensionV2 = DimensionV2(contract.DimCooperation)
	DimCompletionV2   DimensionV2 = DimensionV2(contract.DimCompletion)
	DimContextV2      DimensionV2 = "context"
)

// AllDimensionsV2 returns all nine v2 dimensions in canonical order.
func AllDimensionsV2() []DimensionV2 {
	return []DimensionV2{
		DimWorkforceV2, DimGraphV2, DimProgressV2, DimResourcesV2,
		DimModelsV2, DimVerificationV2, DimCooperationV2, DimCompletionV2,
		DimContextV2,
	}
}

// Valid reports whether d is in the Fari-compiled v2 dimension vocabulary.
func (d DimensionV2) Valid() bool {
	res, err := TurnLoopV2PolicyDimensionValid(TurnLoopV2PolicyDimensionValidInput{
		Dimension: exactASCII(string(d)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// ActionKindV2 enumerates all 18 v1 actions plus the 8 typed v2 context actions.
type ActionKindV2 string

const (
	ActionExpandV2              ActionKindV2 = ActionKindV2(contract.ActionExpand)
	ActionContractV2            ActionKindV2 = ActionKindV2(contract.ActionContract)
	ActionConsolidateV2         ActionKindV2 = ActionKindV2(contract.ActionConsolidate)
	ActionYieldV2               ActionKindV2 = ActionKindV2(contract.ActionYield)
	ActionSplitTaskV2           ActionKindV2 = ActionKindV2(contract.ActionSplitTask)
	ActionMergeTasksV2          ActionKindV2 = ActionKindV2(contract.ActionMergeTasks)
	ActionReorderTasksV2        ActionKindV2 = ActionKindV2(contract.ActionReorderTasks)
	ActionAssignMemberV2        ActionKindV2 = ActionKindV2(contract.ActionAssignMember)
	ActionWakeMemberV2          ActionKindV2 = ActionKindV2(contract.ActionWakeMember)
	ActionRetireMemberV2        ActionKindV2 = ActionKindV2(contract.ActionRetireMember)
	ActionTaperModelV2          ActionKindV2 = ActionKindV2(contract.ActionTaperModel)
	ActionEscalateModelV2       ActionKindV2 = ActionKindV2(contract.ActionEscalateModel)
	ActionInvokeHelperV2        ActionKindV2 = ActionKindV2(contract.ActionInvokeHelper)
	ActionStartVerificationV2   ActionKindV2 = ActionKindV2(contract.ActionStartVerification)
	ActionRequestReproductionV2 ActionKindV2 = ActionKindV2(contract.ActionRequestReproduction)
	ActionRouteDiscrepancyV2    ActionKindV2 = ActionKindV2(contract.ActionRouteDiscrepancy)
	ActionProposeSettlementV2   ActionKindV2 = ActionKindV2(contract.ActionProposeSettlement)
	ActionEmitProposalV2        ActionKindV2 = ActionKindV2(contract.ActionEmitProposal)

	ActionContextAdmitV2     ActionKindV2 = "context_admit"
	ActionContextDemoteV2    ActionKindV2 = "context_demote"
	ActionContextProjectV2   ActionKindV2 = "context_project"
	ActionContextCompactV2   ActionKindV2 = "context_compact"
	ActionContextRotateV2    ActionKindV2 = "context_rotate"
	ActionContextRestoreV2   ActionKindV2 = "context_restore"
	ActionJointModelCompact  ActionKindV2 = "joint_model_compact"
	ActionContextEffortV2    ActionKindV2 = "context_effort"
)

// AllActionKindsV2 returns all 26 closed v2 action kinds.
func AllActionKindsV2() []ActionKindV2 {
	return []ActionKindV2{
		ActionExpandV2, ActionContractV2, ActionConsolidateV2, ActionYieldV2,
		ActionSplitTaskV2, ActionMergeTasksV2, ActionReorderTasksV2,
		ActionAssignMemberV2, ActionWakeMemberV2, ActionRetireMemberV2,
		ActionTaperModelV2, ActionEscalateModelV2, ActionInvokeHelperV2,
		ActionStartVerificationV2, ActionRequestReproductionV2, ActionRouteDiscrepancyV2,
		ActionProposeSettlementV2, ActionEmitProposalV2,
		ActionContextAdmitV2, ActionContextDemoteV2, ActionContextProjectV2,
		ActionContextCompactV2, ActionContextRotateV2, ActionContextRestoreV2,
		ActionJointModelCompact, ActionContextEffortV2,
	}
}

// Valid reports whether a is in the Fari-compiled v2 action vocabulary.
func (a ActionKindV2) Valid() bool {
	res, err := TurnLoopV2PolicyActionValid(TurnLoopV2PolicyActionValidInput{
		Action: exactASCII(string(a)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// PhaseRank returns the Fari-compiled v2 execution phase order (1..9).
// context_restore has rank 1 so authorized evidence restores run BEFORE
// dependent projections, model switches, or new dispatches.
func (a ActionKindV2) PhaseRank() (int, error) {
	res, err := TurnLoopV2PolicyActionPhaseRank(TurnLoopV2PolicyActionPhaseRankInput{
		Action: exactASCII(string(a)),
	})
	if err != nil || res.Ruling != "grant" {
		return 0, fmt.Errorf("%w: %q", ErrUnknownAction, a)
	}
	rank, convErr := strconv.Atoi(res.Value)
	if convErr != nil || rank <= 0 {
		return 0, fmt.Errorf("%w: invalid phase rank %q", contract.ErrInvalidDecision, res.Value)
	}
	return rank, nil
}

// ReasonCodeV2 extends v1 reason codes with Context Elasticity reasons.
type ReasonCodeV2 string

// AllReasonCodesV2 returns all closed v2 reason codes.
func AllReasonCodesV2() []ReasonCodeV2 {
	v1 := contract.AllReasonCodes()
	out := make([]ReasonCodeV2, 0, len(v1)+32)
	for _, r := range v1 {
		out = append(out, ReasonCodeV2(r))
	}
	out = append(out,
		ReasonCodeV2(contextelastic.ReasonModeOff),
		ReasonCodeV2(contextelastic.ReasonShadowOnly),
		ReasonCodeV2(contextelastic.ReasonArmDisallowed),
		ReasonCodeV2(contextelastic.ReasonBreakEvenWin),
		ReasonCodeV2(contextelastic.ReasonBreakEvenLoss),
		ReasonCodeV2(contextelastic.ReasonWarmShortTail),
		ReasonCodeV2(contextelastic.ReasonCacheCold),
		ReasonCodeV2(contextelastic.ReasonCachePreserved),
		ReasonCodeV2(contextelastic.ReasonActiveGroupProtected),
		ReasonCodeV2(contextelastic.ReasonUnsupportedHost),
		ReasonCodeV2(contextelastic.ReasonCapabilityMissing),
		ReasonCodeV2(contextelastic.ReasonUnknownCostOrCache),
		ReasonCodeV2(contextelastic.ReasonWindowLimit),
		ReasonCodeV2(contextelastic.ReasonRestoreRequested),
		ReasonCodeV2(contextelastic.ReasonRestoreCooldown),
		ReasonCodeV2(contextelastic.ReasonRepeatedMiss),
		ReasonCodeV2(contextelastic.ReasonEvidenceInvalidated),
		ReasonCodeV2(contextelastic.ReasonDissentReopened),
		ReasonCodeV2(contextelastic.ReasonReworkDetected),
		"stale_working_set_rev",
		"stale_budget_rev",
		ReasonCodeV2(contextelastic.ReasonUnsafeBoundary),
		ReasonCodeV2(contextelastic.ReasonStreamingActive),
		ReasonCodeV2(contextelastic.ReasonPendingReviewOrVote),
		ReasonCodeV2(contextelastic.ReasonAmbiguousOutcome),
		ReasonCodeV2(contextelastic.ReasonEmergencyStop),
		ReasonCodeV2(contextelastic.ReasonUncertainBenefit),
		ReasonCodeV2(contextelastic.ReasonCallMeteredGuard),
		ReasonCodeV2(contextelastic.ReasonEscalationRescue),
		ReasonCodeV2(contextelastic.ReasonIrrecoverableSource),
		ReasonCodeV2(contextelastic.ReasonHardLimitSplitNeeded),
	)
	return out
}

// Valid reports whether r is in the Fari-compiled v2 reason vocabulary.
func (r ReasonCodeV2) Valid() bool {
	res, err := TurnLoopV2PolicyReasonValid(TurnLoopV2PolicyReasonValidInput{
		Reason: exactASCII(string(r)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// CheckActionPairCompatibleV2 evaluates the Fari v2 conflict matrix for two
// actions targeting the same subject key.
func CheckActionPairCompatibleV2(left, right ActionKindV2) error {
	if !left.Valid() {
		return fmt.Errorf("%w: left=%q", ErrUnknownAction, left)
	}
	if !right.Valid() {
		return fmt.Errorf("%w: right=%q", ErrUnknownAction, right)
	}
	res, err := TurnLoopV2PolicyActionPairCompatible(TurnLoopV2PolicyActionPairCompatibleInput{
		Left:  exactASCII(string(left)),
		Right: exactASCII(string(right)),
	})
	if err != nil {
		return fmt.Errorf("%w: %v", contract.ErrIncompatibleActions, err)
	}
	if res.Ruling != "grant" || res.Value != "compatible" {
		return fmt.Errorf("%w: %s vs %s (%s)", contract.ErrIncompatibleActions, left, right, res.Reason)
	}
	return nil
}

// CheckActionAuthorityV2 enforces v2 role authority (including active lease
// invariance and verifier context non-mutation) via Fari.
func CheckActionAuthorityV2(kind ActionKindV2, actor contract.MemberRole, withinBudget, withinScope, activeLeaseRewrite bool) (contract.AuthorityMode, error) {
	if !kind.Valid() {
		return "", fmt.Errorf("%w: %q", ErrUnknownAction, kind)
	}
	res, err := TurnLoopV2PolicyActionAuthority(TurnLoopV2PolicyActionAuthorityInput{
		Action:             exactASCII(string(kind)),
		ActorRole:          exactASCII(string(actor)),
		WithinBudget:       withinBudget,
		WithinScope:        withinScope,
		ActiveLeaseRewrite: activeLeaseRewrite,
	})
	if err != nil {
		return "", fmt.Errorf("%w: %v", contract.ErrAuthorityDenied, err)
	}
	if res.Ruling != "grant" {
		if activeLeaseRewrite {
			return "", fmt.Errorf("%w: %s", contract.ErrActiveLeaseRewrite, res.Reason)
		}
		return "", fmt.Errorf("%w: action %q by %q rejected (%s)", contract.ErrAuthorityDenied, kind, actor, res.Reason)
	}
	return contract.AuthorityMode(res.Value), nil
}

// DimensionDispositionV2 represents one of the nine v2 dimension evaluations.
type DimensionDispositionV2 struct {
	Dimension            DimensionV2                `json:"dimension"`
	Status               contract.DispositionStatus `json:"status"`
	Reason               ReasonCodeV2               `json:"reason"`
	LimitingDimension    string                     `json:"limiting_dimension,omitempty"`
	EvidenceRefs         []contract.EvidenceRef     `json:"evidence_refs,omitempty"`
	ReusedFromSnapshotID string                     `json:"reused_from_snapshot_id,omitempty"`
	Summary              string                     `json:"summary,omitempty"`
}

// Validate checks dimension, status, v2 reason, and privacy invariants.
func (d DimensionDispositionV2) Validate(expected DimensionV2) error {
	if !d.Dimension.Valid() || d.Dimension != expected {
		return fmt.Errorf("%w: expected dimension %q, got %q", contract.ErrMissingDisposition, expected, d.Dimension)
	}
	if !d.Status.Valid() {
		return fmt.Errorf("%w: dimension %q invalid status %q", contract.ErrMissingDisposition, d.Dimension, d.Status)
	}
	if !d.Reason.Valid() {
		return fmt.Errorf("%w: dimension %q invalid reason %q", contract.ErrMissingDisposition, d.Dimension, d.Reason)
	}
	if d.Status == contract.DispositionAct && d.Reason == ReasonCodeV2(contract.ReasonMissingEvidence) {
		return fmt.Errorf("%w: dimension %q cannot act on missing_evidence", contract.ErrInvalidDecision, d.Dimension)
	}
	if d.Summary != "" {
		if err := contextelastic.ValidatePublicText("disposition_v2.summary", d.Summary); err != nil {
			return err
		}
	}
	for i, ref := range d.EvidenceRefs {
		if err := ref.Validate(); err != nil {
			return fmt.Errorf("disposition_v2.%s.evidence_refs[%d]: %w", d.Dimension, i, err)
		}
	}
	return nil
}

// NineDispositions holds all eight v1 dimensions plus the 9th dimension Context.
type NineDispositions struct {
	Workforce    DimensionDispositionV2 `json:"workforce"`
	Graph        DimensionDispositionV2 `json:"graph"`
	Progress     DimensionDispositionV2 `json:"progress"`
	Resources    DimensionDispositionV2 `json:"resources"`
	Models       DimensionDispositionV2 `json:"models"`
	Verification DimensionDispositionV2 `json:"verification"`
	Cooperation  DimensionDispositionV2 `json:"cooperation"`
	Completion   DimensionDispositionV2 `json:"completion"`
	Context      DimensionDispositionV2 `json:"context"`
}

// Slice returns all nine dispositions in canonical order.
func (n NineDispositions) Slice() [9]DimensionDispositionV2 {
	return [9]DimensionDispositionV2{
		n.Workforce, n.Graph, n.Progress, n.Resources,
		n.Models, n.Verification, n.Cooperation, n.Completion, n.Context,
	}
}

// Validate validates every one of the nine dimensions.
func (n NineDispositions) Validate() error {
	dims := AllDimensionsV2()
	items := n.Slice()
	for i, dim := range dims {
		if err := items[i].Validate(dim); err != nil {
			return err
		}
	}
	return nil
}

// HasUnknown reports whether any of the nine dimensions returned unknown.
func (n NineDispositions) HasUnknown() bool {
	for _, d := range n.Slice() {
		if d.Status == contract.DispositionUnknown {
			return true
		}
	}
	return false
}

// ActionPreconditionsV2 pins v1 preconditions plus working-set, budget, and
// clean-boundary checks.
type ActionPreconditionsV2 struct {
	ExpectedPlanHead           string `json:"expected_plan_head,omitempty"`
	ExpectedTaskGen            uint64 `json:"expected_task_gen,omitempty"`
	ExpectedDemandRev          uint64 `json:"expected_demand_rev,omitempty"`
	ExpectedWorkforceRev       uint64 `json:"expected_workforce_rev,omitempty"`
	ExpectedPoolRev            uint64 `json:"expected_pool_rev,omitempty"`
	ExpectedWorkingSetRev      uint64 `json:"expected_working_set_rev,omitempty"`
	ExpectedBudgetRev          uint64 `json:"expected_budget_rev,omitempty"`
	RequiresLeaseStopped       bool   `json:"requires_lease_stopped,omitempty"`
	RequiresNonStreaming       bool   `json:"requires_non_streaming,omitempty"`
	RequiresCompleteToolGroups bool   `json:"requires_complete_tool_groups,omitempty"`
	RequiresIdleBoundary       bool   `json:"requires_idle_boundary,omitempty"`
}

// ActionV2 is one typed, compatibility-checked v2 action. Unknown action kinds
// always fail Validate() instead of being silently dropped.
type ActionV2 struct {
	ActionID         string                   `json:"action_id"`
	Kind             ActionKindV2             `json:"kind"`
	Dimension        DimensionV2              `json:"dimension"`
	Subject          contract.ActionSubject   `json:"subject"`
	AuthorityMode    contract.AuthorityMode   `json:"authority_mode"`
	Preconditions    ActionPreconditionsV2    `json:"preconditions"`
	DependsOnActions []string                 `json:"depends_on_actions,omitempty"`
	Reason           ReasonCodeV2             `json:"reason"`
	EvidenceRefs     []contract.EvidenceRef   `json:"evidence_refs,omitempty"`
	Params           contract.ActionParams    `json:"params,omitempty"`
	ContextDecision  *contextelastic.Decision `json:"context_decision,omitempty"`
}

// Validate enforces closed v2 vocabulary (failing closed on unknown actions),
// split/merge invariants, and optional embedded ContextDecision validity.
func (a ActionV2) Validate() error {
	if strings.TrimSpace(a.ActionID) == "" {
		return fmt.Errorf("%w: action_v2 requires action_id", contract.ErrInvalidDecision)
	}
	if !a.Kind.Valid() {
		return fmt.Errorf("%w: %q", ErrUnknownAction, a.Kind)
	}
	if !a.Dimension.Valid() {
		return fmt.Errorf("%w: action_v2 %s invalid dimension %q", contract.ErrInvalidDecision, a.ActionID, a.Dimension)
	}
	if !a.AuthorityMode.Valid() {
		return fmt.Errorf("%w: action_v2 %s invalid authority_mode %q", contract.ErrInvalidDecision, a.ActionID, a.AuthorityMode)
	}
	if !a.Reason.Valid() {
		return fmt.Errorf("%w: action_v2 %s invalid reason %q", contract.ErrInvalidDecision, a.ActionID, a.Reason)
	}
	if a.Kind == ActionProposeSettlementV2 && a.AuthorityMode != contract.AuthorityProposalOnly {
		return fmt.Errorf("%w: propose_settlement must be proposal_only", contract.ErrAuthorityDenied)
	}
	if a.Kind == ActionSplitTaskV2 {
		if a.Params.Split == nil {
			return fmt.Errorf("%w: split_task %s requires params.split", contract.ErrInvalidDecision, a.ActionID)
		}
		if err := a.Params.Split.Validate(); err != nil {
			return err
		}
	}
	if a.Kind == ActionMergeTasksV2 {
		if a.Params.Merge == nil {
			return fmt.Errorf("%w: merge_tasks %s requires params.merge", contract.ErrInvalidDecision, a.ActionID)
		}
		if err := a.Params.Merge.Validate(); err != nil {
			return err
		}
	}
	if a.Params.ReuseIdleCount < 0 || a.Params.SpawnBatchCount < 0 || a.Params.TargetSlots < 0 {
		return fmt.Errorf("%w: action_v2 %s slot counts cannot be negative", contract.ErrInvalidDecision, a.ActionID)
	}
	if a.Params.Speculation != nil {
		if err := a.Params.Speculation.Validate(); err != nil {
			return err
		}
	}
	if a.ContextDecision != nil {
		if err := a.ContextDecision.Validate(); err != nil {
			return err
		}
	}
	for i, ref := range a.EvidenceRefs {
		if err := ref.Validate(); err != nil {
			return fmt.Errorf("action_v2.%s.evidence_refs[%d]: %w", a.ActionID, i, err)
		}
	}
	return nil
}

// ValidateActionCompatibilityV2 validates uniqueness, dependency acyclicity,
// and pairwise Fari v2 compatibility across shared subjects.
func ValidateActionCompatibilityV2(actions []ActionV2) error {
	byID := make(map[string]ActionV2, len(actions))
	for _, a := range actions {
		if err := a.Validate(); err != nil {
			return err
		}
		if _, dup := byID[a.ActionID]; dup {
			return fmt.Errorf("%w: duplicate action_id %q", contract.ErrInvalidDecision, a.ActionID)
		}
		byID[a.ActionID] = a
	}

	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[string]int, len(actions))
	var visit func(string) error
	visit = func(id string) error {
		switch state[id] {
		case visiting:
			return fmt.Errorf("%w: cycle involving %q", contract.ErrActionDependencyCycle, id)
		case visited:
			return nil
		}
		state[id] = visiting
		for _, dep := range byID[id].DependsOnActions {
			if _, ok := byID[dep]; !ok {
				return fmt.Errorf("%w: action %q depends on unknown action %q", contract.ErrActionDependencyCycle, id, dep)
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

	type pair struct{ i, j int }
	checked := make(map[pair]struct{})
	for _, subj := range subjectKeys {
		indices := bySubject[subj]
		for aIdx := 0; aIdx < len(indices); aIdx++ {
			for bIdx := aIdx + 1; bIdx < len(indices); bIdx++ {
				i, j := indices[aIdx], indices[bIdx]
				if i > j {
					i, j = j, i
				}
				p := pair{i: i, j: j}
				if _, done := checked[p]; done {
					continue
				}
				checked[p] = struct{}{}
				if err := CheckActionPairCompatibleV2(actions[i].Kind, actions[j].Kind); err != nil {
					return fmt.Errorf("subject %s (%s vs %s): %w", subj, actions[i].ActionID, actions[j].ActionID, err)
				}
			}
		}
	}
	return nil
}

// SortActionsForExecutionV2 orders actions deterministically by Fari v2
// PhaseRank (context_restore first, then contract/retire, graph, verify,
// dispatch, workforce, context ops, model/joint, proposals), breaking ties by ActionID.
func SortActionsForExecutionV2(actions []ActionV2) ([]ActionV2, error) {
	if err := ValidateActionCompatibilityV2(actions); err != nil {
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
	slices.SortStableFunc(out, func(a, b ActionV2) int {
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

// DecisionBatchV2 is the negotiated v2 nine-dimension output batch.
type DecisionBatchV2 struct {
	SchemaVersion          string           `json:"schema_version"`
	VocabularyVersion      string           `json:"vocabulary_version"`
	VocabularyDigest       string           `json:"vocabulary_digest"`
	DecisionID             string           `json:"decision_id"`
	SnapshotID             string           `json:"snapshot_id"`
	SnapshotDigest         string           `json:"snapshot_digest"`
	TriggerEventID         string           `json:"trigger_event_id"`
	SwarmID                string           `json:"swarm_id"`
	PolicyVersion          string           `json:"policy_version"`
	Fallback               bool             `json:"fallback,omitempty"`
	FallbackReason         ReasonCodeV2     `json:"fallback_reason,omitempty"`
	Dispositions           NineDispositions `json:"dispositions"`
	TargetActive           int              `json:"target_active"`
	ExpectedWorkforceRev   uint64           `json:"expected_workforce_rev"`
	ExpectedDemandRev      uint64           `json:"expected_demand_rev"`
	ExpectedPlanHead       string           `json:"expected_plan_head"`
	Actions                []ActionV2       `json:"actions,omitempty"`
	NoChangeReason         ReasonCodeV2     `json:"no_change_reason,omitempty"`
	NoChangeExplanation    string           `json:"no_change_explanation,omitempty"`
	UnusedSlotsExplanation string           `json:"unused_slots_explanation,omitempty"`
	ReplayFromV1           bool             `json:"replay_from_v1,omitempty"`
	ShadowOnly             bool             `json:"shadow_only,omitempty"`
	EvaluatedAt            time.Time        `json:"evaluated_at"`
	EvaluationLatency      time.Duration    `json:"evaluation_latency_ns"`
}

// Validate checks v2 schema/vocabulary compatibility, nine dispositions, action
// compatibility, unknown-action rejection, and redacted text invariants.
func (b DecisionBatchV2) Validate() error {
	if err := CheckVersionCompatibilityV2(b.SchemaVersion, b.VocabularyVersion, b.VocabularyDigest, true); err != nil {
		return err
	}
	if strings.TrimSpace(b.DecisionID) == "" || strings.TrimSpace(b.SnapshotID) == "" ||
		strings.TrimSpace(b.TriggerEventID) == "" || strings.TrimSpace(b.SwarmID) == "" ||
		strings.TrimSpace(b.PolicyVersion) == "" || strings.TrimSpace(b.ExpectedPlanHead) == "" {
		return fmt.Errorf("%w: missing required v2 decision batch identity fields", contract.ErrInvalidDecision)
	}
	if !isLowerHex64(b.SnapshotDigest) {
		return fmt.Errorf("%w: snapshot_digest must be 64 lowercase hex chars", contract.ErrInvalidDecision)
	}
	if b.TargetActive < 0 || b.EvaluatedAt.IsZero() || b.EvaluationLatency < 0 {
		return fmt.Errorf("%w: invalid v2 batch bounds or timestamps", contract.ErrInvalidDecision)
	}
	if b.Fallback && b.FallbackReason != "" && !b.FallbackReason.Valid() {
		return fmt.Errorf("%w: invalid fallback_reason %q", contract.ErrInvalidDecision, b.FallbackReason)
	}
	if err := b.Dispositions.Validate(); err != nil {
		return err
	}
	if err := ValidateActionCompatibilityV2(b.Actions); err != nil {
		return err
	}
	if b.Dispositions.HasUnknown() || b.Fallback {
		for _, a := range b.Actions {
			if a.Params.Speculation != nil {
				return fmt.Errorf("%w: speculative action %s forbidden under unknown disposition or fallback", contract.ErrInvalidDecision, a.ActionID)
			}
			switch a.Kind {
			case ActionSplitTaskV2, ActionMergeTasksV2, ActionProposeSettlementV2,
				ActionContextAdmitV2, ActionContextDemoteV2, ActionContextProjectV2,
				ActionContextCompactV2, ActionContextRotateV2, ActionJointModelCompact,
				ActionContextEffortV2:
				return fmt.Errorf("%w: mutating action %s (%s) forbidden under unknown disposition or fallback", contract.ErrInvalidDecision, a.ActionID, a.Kind)
			}
		}
	}
	if len(b.Actions) == 0 {
		if !b.NoChangeReason.Valid() || strings.TrimSpace(b.NoChangeExplanation) == "" {
			return fmt.Errorf("%w: zero-action v2 decision requires valid no_change_reason and no_change_explanation", contract.ErrInvalidDecision)
		}
		if err := contextelastic.ValidatePublicText("v2.no_change_explanation", b.NoChangeExplanation); err != nil {
			return err
		}
	}
	if b.UnusedSlotsExplanation != "" {
		if err := contextelastic.ValidatePublicText("v2.unused_slots_explanation", b.UnusedSlotsExplanation); err != nil {
			return err
		}
	}
	return nil
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of b.
func (b DecisionBatchV2) CanonicalDigest() (string, error) {
	if err := b.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(b)
}

// PeerVersionAnnouncement advertises a peer's contract schema, vocabulary, and digest.
type PeerVersionAnnouncement struct {
	SchemaVersion     string `json:"schema_version"`
	VocabularyVersion string `json:"vocabulary_version"`
	VocabularyDigest  string `json:"vocabulary_digest,omitempty"`
}

// NegotiationMode represents the resolved peer interoperability level.
type NegotiationMode string

const (
	NegotiationV2Active    NegotiationMode = "v2_active"
	NegotiationV1ShadowOff NegotiationMode = "v1_shadow_off"
)

// NegotiationOutcome reports the result of peer contract negotiation.
type NegotiationOutcome struct {
	Mode               NegotiationMode `json:"mode"`
	AllowV2Enforcement bool            `json:"allow_v2_enforcement"`
	ShadowOnly         bool            `json:"shadow_only"`
	Reason             string          `json:"reason"`
}

// NegotiateVersion enforces strict Fari v2 version negotiation:
// v2 <-> v2 activates v2; mixed v1 <-> v2 or v1 <-> v1 stays v1 shadow/off;
// any unknown schema, vocabulary, or digest mismatch fails closed.
func NegotiateVersion(local, remote PeerVersionAnnouncement) (NegotiationOutcome, error) {
	if err := validateAnnouncementDigest(local); err != nil {
		return NegotiationOutcome{}, err
	}
	if err := validateAnnouncementDigest(remote); err != nil {
		return NegotiationOutcome{}, err
	}
	res, err := TurnLoopV2PolicyNegotiateVersion(TurnLoopV2PolicyNegotiateVersionInput{
		LocalSchema:  exactASCII(local.SchemaVersion),
		LocalVocab:   exactASCII(local.VocabularyVersion),
		RemoteSchema: exactASCII(remote.SchemaVersion),
		RemoteVocab:  exactASCII(remote.VocabularyVersion),
	})
	if err != nil {
		return NegotiationOutcome{}, fmt.Errorf("%w: %v", contract.ErrIncompatibleSchema, err)
	}
	if res.Ruling != "grant" {
		return NegotiationOutcome{}, fmt.Errorf("%w: %s", contract.ErrIncompatibleSchema, res.Reason)
	}
	mode := NegotiationMode(res.Value)
	return NegotiationOutcome{
		Mode:               mode,
		AllowV2Enforcement: mode == NegotiationV2Active,
		ShadowOnly:         mode != NegotiationV2Active,
		Reason:             res.Reason,
	}, nil
}

func validateAnnouncementDigest(ann PeerVersionAnnouncement) error {
	switch ann.SchemaVersion {
	case SchemaVersionV2:
		return CheckVersionCompatibilityV2(ann.SchemaVersion, ann.VocabularyVersion, ann.VocabularyDigest, false)
	case contract.SchemaVersion:
		return contract.CheckVersionCompatibility(ann.SchemaVersion, ann.VocabularyVersion, ann.VocabularyDigest, false)
	default:
		return fmt.Errorf("%w: unknown schema %q", contract.ErrIncompatibleSchema, ann.SchemaVersion)
	}
}

// ReplayV1Snapshot validates a frozen v1 DecisionSnapshot and DecisionBatch
// under v1 rules and lifts them into a read-only DecisionBatchV2 without
// altering any v1 digest or dropping actions.
func ReplayV1Snapshot(v1Snap contract.DecisionSnapshot, v1Batch contract.DecisionBatch) (DecisionBatchV2, error) {
	if err := v1Snap.Validate(); err != nil {
		return DecisionBatchV2{}, err
	}
	if err := v1Batch.Validate(); err != nil {
		return DecisionBatchV2{}, err
	}
	v1Digest, err := v1Snap.CanonicalDigest()
	if err != nil {
		return DecisionBatchV2{}, err
	}
	if v1Batch.SnapshotDigest != v1Digest {
		return DecisionBatchV2{}, fmt.Errorf("%w: v1 batch snapshot_digest %q != %q",
			contract.ErrInvalidDecision, v1Batch.SnapshotDigest, v1Digest)
	}

	liftDisp := func(d contract.DimensionDisposition) DimensionDispositionV2 {
		return DimensionDispositionV2{
			Dimension:            DimensionV2(d.Dimension),
			Status:               d.Status,
			Reason:               ReasonCodeV2(d.Reason),
			LimitingDimension:    d.LimitingDimension,
			EvidenceRefs:         slices.Clone(d.EvidenceRefs),
			ReusedFromSnapshotID: d.ReusedFromSnapshotID,
			Summary:              d.Summary,
		}
	}

	actionsV2 := make([]ActionV2, 0, len(v1Batch.Actions))
	for _, a := range v1Batch.Actions {
		actionsV2 = append(actionsV2, ActionV2{
			ActionID:         a.ActionID,
			Kind:             ActionKindV2(a.Kind),
			Dimension:        DimensionV2(a.Dimension),
			Subject:          a.Subject,
			AuthorityMode:    a.AuthorityMode,
			DependsOnActions: slices.Clone(a.DependsOnActions),
			Reason:           ReasonCodeV2(a.Reason),
			EvidenceRefs:     slices.Clone(a.EvidenceRefs),
			Params:           a.Params,
			Preconditions: ActionPreconditionsV2{
				ExpectedPlanHead:     a.Preconditions.ExpectedPlanHead,
				ExpectedTaskGen:      a.Preconditions.ExpectedTaskGen,
				ExpectedDemandRev:    a.Preconditions.ExpectedDemandRev,
				ExpectedWorkforceRev: a.Preconditions.ExpectedWorkforceRev,
				ExpectedPoolRev:      a.Preconditions.ExpectedPoolRev,
				RequiresLeaseStopped: a.Preconditions.RequiresLeaseStopped,
			},
		})
	}

	noChangeReason := ReasonCodeV2(v1Batch.NoChangeReason)
	if len(actionsV2) == 0 && noChangeReason == "" {
		noChangeReason = ReasonCodeV2(contract.ReasonNoChange)
	}

	out := DecisionBatchV2{
		SchemaVersion:          SchemaVersionV2,
		VocabularyVersion:      VocabularyVersionV2,
		VocabularyDigest:       VocabularyDigestV2(),
		DecisionID:             v1Batch.DecisionID,
		SnapshotID:             v1Batch.SnapshotID,
		SnapshotDigest:         v1Batch.SnapshotDigest,
		TriggerEventID:         v1Batch.TriggerEventID,
		SwarmID:                v1Batch.SwarmID,
		PolicyVersion:          v1Batch.PolicyVersion,
		Fallback:               v1Batch.Fallback,
		FallbackReason:         ReasonCodeV2(v1Batch.FallbackReason),
		TargetActive:           v1Batch.TargetActive,
		ExpectedWorkforceRev:   v1Batch.ExpectedWorkforceRev,
		ExpectedDemandRev:      v1Batch.ExpectedDemandRev,
		ExpectedPlanHead:       v1Batch.ExpectedPlanHead,
		Actions:                actionsV2,
		NoChangeReason:         noChangeReason,
		NoChangeExplanation:    v1Batch.NoChangeExplanation,
		UnusedSlotsExplanation: v1Batch.UnusedSlotsExplanation,
		ReplayFromV1:           true,
		ShadowOnly:             true,
		EvaluatedAt:            v1Batch.EvaluatedAt,
		EvaluationLatency:      v1Batch.EvaluationLatency,
		Dispositions: NineDispositions{
			Workforce:    liftDisp(v1Batch.Dispositions.Workforce),
			Graph:        liftDisp(v1Batch.Dispositions.Graph),
			Progress:     liftDisp(v1Batch.Dispositions.Progress),
			Resources:    liftDisp(v1Batch.Dispositions.Resources),
			Models:       liftDisp(v1Batch.Dispositions.Models),
			Verification: liftDisp(v1Batch.Dispositions.Verification),
			Cooperation:  liftDisp(v1Batch.Dispositions.Cooperation),
			Completion:   liftDisp(v1Batch.Dispositions.Completion),
			Context: DimensionDispositionV2{
				Dimension: DimContextV2,
				Status:    contract.DispositionKeep,
				Reason:    ReasonCodeV2(contract.ReasonNoChange),
				Summary:   "v1 replay baseline; context dimension shadow-only",
			},
		},
	}
	if err := out.Validate(); err != nil {
		return DecisionBatchV2{}, err
	}
	return out, nil
}

// PolicySourceSHA256V2 returns the exact SHA-256 of turnloop/context/policy.fari.
func PolicySourceSHA256V2() string {
	return (TurnLoopV2PolicyDimensionValidResult{}).SourceSHA256()
}

// VocabularyDigestV2 computes a deterministic SHA-256 commitment over v2
// schema, vocabulary, compiled Fari digest, and all closed v2 tables.
func VocabularyDigestV2() string {
	payload := struct {
		Schema       string                       `json:"schema"`
		Vocabulary   string                       `json:"vocabulary"`
		PolicySHA    string                       `json:"policy_sha256"`
		Dimensions   []DimensionV2                `json:"dimensions"`
		Dispositions []contract.DispositionStatus `json:"dispositions"`
		Actions      []ActionKindV2               `json:"actions"`
		Reasons      []ReasonCodeV2               `json:"reasons"`
	}{
		Schema:       SchemaVersionV2,
		Vocabulary:   VocabularyVersionV2,
		PolicySHA:    PolicySourceSHA256V2(),
		Dimensions:   AllDimensionsV2(),
		Dispositions: contract.AllDispositionStatuses(),
		Actions:      AllActionKindsV2(),
		Reasons:      AllReasonCodesV2(),
	}
	d, err := canonicalSHA256(payload)
	if err != nil {
		panic("turnloop/context: marshal v2 vocabulary digest: " + err.Error())
	}
	return d
}

// CheckVersionCompatibilityV2 validates v2 schema, vocabulary, and digest.
func CheckVersionCompatibilityV2(schema, vocab, digest string, requireDigest bool) error {
	if schema != SchemaVersionV2 {
		return fmt.Errorf("%w: got %q, want %q", contract.ErrIncompatibleSchema, schema, SchemaVersionV2)
	}
	if vocab != VocabularyVersionV2 {
		return fmt.Errorf("%w: got %q, want %q", contract.ErrIncompatibleVocabulary, vocab, VocabularyVersionV2)
	}
	want := VocabularyDigestV2()
	if digest == "" {
		if requireDigest {
			return fmt.Errorf("%w: missing v2 vocabulary digest (want %s)", contract.ErrIncompatibleVocabulary, want)
		}
		return nil
	}
	if digest != want {
		return fmt.Errorf("%w: v2 digest %q != %q", contract.ErrIncompatibleVocabulary, digest, want)
	}
	return nil
}

func exactASCII(s string) string {
	if len(s) > contract.MaxFariTextBytes {
		return "!"
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return "!"
		}
	}
	return s
}

func canonicalSHA256(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

var _ = maps.Clone[map[string]string]
