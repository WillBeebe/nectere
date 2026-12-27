package shadow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// PayloadFormatVersion identifies the canonical JSON envelope version carried
	// inside every Mater kernel DataValue / SourceEntry payload in N01.
	PayloadFormatVersion = "turnloop.shadow/v1"

	// Node and slot identifiers inside the N01 Mater graph.
	NodeDemand             = "demand"
	NodeResources          = "resources"
	NodeQuota              = "quota"
	NodeAuthority          = "authority"
	NodeAdvice             = "advice"
	NodePriorContext       = "prior_context"
	NodePackingView        = "packing_view"
	NodeAvailabilityView   = "availability_view"
	NodeWorkforceView      = "workforce_view"
	NodeReviewEligView     = "review_eligibility_view"
	NodeVerifyDecision     = "verification_decision"
	SlotStartVerification  = "start_verification"
	SlotCapabilityReview   = "review"
	SlotPurposeStartVerify = "start_verification"

	// Reducer names bound in Mater kernel.Bind.
	ReducerPackFrontier          = "pack_frontier"
	ReducerEvalAvailability      = "eval_availability"
	ReducerEvalWorkforce         = "eval_workforce"
	ReducerEvalReviewEligibility = "eval_review_eligibility"
	ReducerDecideVerification    = "decide_verification"

	// Schema IDs (ASCII [a-z][a-z0-9_-]{0,63}).
	SchemaDemandV1         = "turnloop_demand_v1"
	SchemaResourcesV1      = "turnloop_resources_v1"
	SchemaQuotaV1          = "turnloop_quota_v1"
	SchemaAuthorityV1      = "turnloop_authority_v1"
	SchemaAdviceV1         = "turnloop_advice_v1"
	SchemaPriorV1          = "turnloop_prior_v1"
	SchemaPackingV1        = "turnloop_packing_v1"
	SchemaAvailabilityV1   = "turnloop_availability_v1"
	SchemaWorkforceV1      = "turnloop_workforce_v1"
	SchemaReviewEligV1     = "turnloop_review_elig_v1"
	SchemaVerifyDecisionV1 = "turnloop_verify_decision_v1"
	SchemaVerifyActionV1   = "turnloop_verify_action_v1"
	SchemaSnapshotInputV1  = "turnloop_snapshot_v1"
)

// DemandInput captures the versioned demand, frontier, and driver coverage input
// for one turn shadow pass, distinguishing absent optional state from zero.
type DemandInput struct {
	FormatVersion     string                          `json:"format_version"`
	SnapshotID        string                          `json:"snapshot_id"`
	TriggerEventID    string                          `json:"trigger_event_id"`
	TriggerPhase      contract.TurnPhase              `json:"trigger_phase"`
	ObservedAtUnixNs  int64                           `json:"observed_at_unix_ns"`
	SwarmID           string                          `json:"swarm_id"`
	RootSwarmID       string                          `json:"root_swarm_id"`
	PlanHead          string                          `json:"plan_head"`
	WorkforceRev      uint64                          `json:"workforce_rev"`
	DemandRev         uint64                          `json:"demand_rev"`
	TrustedSource     bool                            `json:"trusted_source"`
	HasMaxMemberSlots bool                            `json:"has_max_member_slots"`
	Workforce         contract.WorkforceCounts        `json:"workforce"`
	Frontier          contract.FrontierSummary        `json:"frontier"`
	TaskGenerations   map[string]uint64               `json:"task_generations,omitempty"`
	DriverCoverage    []contract.DriverCoverageStatus `json:"driver_coverage,omitempty"`
	LiveRevisions     *contract.LiveRevisionState     `json:"live_revisions,omitempty"`
}

// ResourcesInput captures the versioned pool resource envelope and pressure state.
type ResourcesInput struct {
	FormatVersion string                        `json:"format_version"`
	PoolRev       uint64                        `json:"pool_rev"`
	Pool          contract.PoolCapacitySnapshot `json:"pool"`
}

// QuotaInput captures the versioned quota/budget configuration while explicitly
// distinguishing an unconfigured/absent quota (Configured=false) from 0%.
type QuotaInput struct {
	FormatVersion  string                 `json:"format_version"`
	Configured     bool                   `json:"configured"`
	SnapQuotaRev   uint64                 `json:"snap_quota_rev"`
	Quota          contract.QuotaSnapshot `json:"quota"`
	HasTightConfig bool                   `json:"has_tight_config"`
	BudgetTightPct int                    `json:"budget_tight_pct"`
	QuotaTightPct  int                    `json:"quota_tight_pct"`
}

// AuthorityInput captures the versioned actor role and scope authorization input.
type AuthorityInput struct {
	FormatVersion        string              `json:"format_version"`
	ActorRole            contract.MemberRole `json:"actor_role"`
	WithinScopeSpecified bool                `json:"within_scope_specified"`
	WithinScope          bool                `json:"within_scope"`
	CapabilityRev        uint64              `json:"capability_rev"`
}

// ArbitratorOutcome freezes the pure outcome of an optional external
// WorkforceArbitrator so Mater reducers remain callback-free and replayable.
type ArbitratorOutcome struct {
	Present   bool                    `json:"present"`
	Errored   bool                    `json:"errored"`
	ErrorText string                  `json:"error_text,omitempty"`
	Plan      *contract.WorkforcePlan `json:"plan,omitempty"`
}

// AdviceInput captures pinned Memoria advice, optional local inference advice,
// and frozen external arbitrator success/fallback outcomes.
type AdviceInput struct {
	FormatVersion      string                      `json:"format_version"`
	HasMemoryPin       bool                        `json:"has_memory_pin"`
	MemoryPin          *contract.MemoriaPin        `json:"memory_pin,omitempty"`
	EvaluatedAtUnixNs  int64                       `json:"evaluated_at_unix_ns"`
	HasInferenceAdvice bool                        `json:"has_inference_advice"`
	Fallback           bool                        `json:"fallback"`
	FallbackReason     contract.ReasonCode         `json:"fallback_reason,omitempty"`
	Advice             *collective.InferenceAdvice `json:"advice,omitempty"`
	Arbitrator         ArbitratorOutcome           `json:"arbitrator"`
}

// PriorEventSummary captures the bounded read-only prior turn event state needed
// for progress and coverage evaluation without referencing a live index.
type PriorEventSummary struct {
	HasLatestEvent         bool                 `json:"has_latest_event"`
	Phase                  contract.TurnPhase   `json:"phase,omitempty"`
	Runtime                contract.RuntimeKind `json:"runtime,omitempty"`
	MemberRole             contract.MemberRole  `json:"member_role,omitempty"`
	MissingHook            bool                 `json:"missing_hook,omitempty"`
	CoverageGapReason      contract.ReasonCode  `json:"coverage_gap_reason,omitempty"`
	EventVerifiedProgress  bool                 `json:"event_verified_progress,omitempty"`
	EventRetries           int                  `json:"event_retries,omitempty"`
	HasCogito              bool                 `json:"has_cogito,omitempty"`
	CogitoBlocker          contract.BlockerKind `json:"cogito_blocker,omitempty"`
	CogitoBlockerReason    contract.ReasonCode  `json:"cogito_blocker_reason,omitempty"`
	CogitoMissingFactRef   string               `json:"cogito_missing_fact_ref,omitempty"`
	CogitoVerifiedProgress bool                 `json:"cogito_verified_progress,omitempty"`
}

// PriorContextInput captures the versioned prior index/context state while
// distinguishing absent prior context (Present=false) from zero counters.
type PriorContextInput struct {
	FormatVersion       string            `json:"format_version"`
	Present             bool              `json:"present"`
	IndexEpoch          uint64            `json:"index_epoch"`
	TurnsSinceProgress  int               `json:"turns_since_progress"`
	HasStallThreshold   bool              `json:"has_stall_threshold"`
	StallTurnThreshold  int               `json:"stall_turn_threshold"`
	MissingEvents       uint64            `json:"missing_events"`
	OwnerConflictCount  int               `json:"owner_conflict_count"`
	PriorZeroClaim      bool              `json:"prior_zero_claim"`
	LastDirection       string            `json:"last_direction,omitempty"`
	DisableDamping      bool              `json:"disable_damping,omitempty"`
	LastMaterialMatches bool              `json:"last_material_matches,omitempty"`
	LatestEvent         PriorEventSummary `json:"latest_event"`
}

// PackingView is the pure output of packing_view.
type PackingView struct {
	FormatVersion string                   `json:"format_version"`
	Packing       collective.PackingResult `json:"packing"`
	Contracting   bool                     `json:"contracting"`
	Pending       int                      `json:"pending"`
	Occupied      int                      `json:"occupied"`
	HasDemand     bool                     `json:"has_demand"`
}

// AvailabilityView is the pure output of availability_view, carrying quota/pool
// availability alongside domain-level Progress disposition (including 'unknown').
type AvailabilityView struct {
	FormatVersion     string                        `json:"format_version"`
	PoolRev           uint64                        `json:"pool_rev"`
	QuotaConfigured   bool                          `json:"quota_configured"`
	BudgetExhausted   bool                          `json:"budget_exhausted"`
	QuotaExhausted    bool                          `json:"quota_exhausted"`
	BudgetTight       bool                          `json:"budget_tight"`
	QuotaTight        bool                          `json:"quota_tight"`
	HasHelpers        bool                          `json:"has_helpers"`
	WithinBudget      bool                          `json:"within_budget"`
	PoolBlocked       bool                          `json:"pool_blocked"`
	ResourceDisp      contract.DimensionDisposition `json:"resource_disp"`
	ResLimitingDim    string                        `json:"res_limiting_dim,omitempty"`
	ResLimitingReason contract.ReasonCode           `json:"res_limiting_reason,omitempty"`
	ProgressDisp      contract.DimensionDisposition `json:"progress_disp"`
}

// WorkforceView is the pure output of workforce_view across external arbitrator
// success and builtin fallback paths.
type WorkforceView struct {
	FormatVersion          string                        `json:"format_version"`
	ArbitratorMode         string                        `json:"arbitrator_mode"` // "success" | "fallback" | "builtin"
	MemoryAbstained        bool                          `json:"memory_abstained"`
	MemoryAbstainReason    contract.ReasonCode           `json:"memory_abstain_reason,omitempty"`
	Contracting            bool                          `json:"contracting"`
	StartedVerify          bool                          `json:"started_verify"`
	ExpandingWorkers       bool                          `json:"expanding_workers"`
	TargetActive           int                           `json:"target_active"`
	Direction              string                        `json:"direction,omitempty"`
	UnusedSlotsExplanation string                        `json:"unused_slots_explanation,omitempty"`
	WorkforceDisp          contract.DimensionDisposition `json:"workforce_disp"`
	PreFinalVerifyDisp     contract.DimensionDisposition `json:"pre_final_verify_disp"`
	CandidateVerifyActions []contract.Action             `json:"candidate_verify_actions,omitempty"`
}

// ReviewEligibilityView is the pure output of review_eligibility_view.
type ReviewEligibilityView struct {
	FormatVersion           string                        `json:"format_version"`
	SwarmID                 string                        `json:"swarm_id"`
	SnapshotID              string                        `json:"snapshot_id"`
	TriggerEventID          string                        `json:"trigger_event_id"`
	ArbitratorMode          string                        `json:"arbitrator_mode"`
	VerificationDisposition contract.DimensionDisposition `json:"verification_disposition"`
	ProgressDisposition     contract.DimensionDisposition `json:"progress_disposition"`
	ProposedActions         []contract.Action             `json:"proposed_actions,omitempty"`
	StaleFilteredReviews    []string                      `json:"stale_filtered_reviews,omitempty"`
	StaleBlocked            bool                          `json:"stale_blocked,omitempty"`
	StaleReason             contract.ReasonCode           `json:"stale_reason,omitempty"`
	AuthorityMode           contract.AuthorityMode        `json:"authority_mode,omitempty"`
	RoleValid               bool                          `json:"role_valid"`
	DenyAuthority           bool                          `json:"deny_authority"`
	DomainUnknownProgress   bool                          `json:"domain_unknown_progress"`
	EmitsEightDispositions  bool                          `json:"emits_eight_dispositions"`
}

// VerificationDecision is the terminal payload emitted by verification_decision.
type VerificationDecision struct {
	FormatVersion           string                        `json:"format_version"`
	SwarmID                 string                        `json:"swarm_id"`
	SnapshotID              string                        `json:"snapshot_id"`
	TriggerEventID          string                        `json:"trigger_event_id"`
	ArbitratorMode          string                        `json:"arbitrator_mode"`
	VerificationDisposition contract.DimensionDisposition `json:"verification_disposition"`
	ProgressDisposition     contract.DimensionDisposition `json:"progress_disposition"`
	ProposedActions         []contract.Action             `json:"proposed_actions,omitempty"`
	StaleFilteredReviews    []string                      `json:"stale_filtered_reviews,omitempty"`
	StaleBlocked            bool                          `json:"stale_blocked,omitempty"`
	StaleReason             contract.ReasonCode           `json:"stale_reason,omitempty"`
	AuthorityMode           contract.AuthorityMode        `json:"authority_mode,omitempty"`
	DomainUnknownProgress   bool                          `json:"domain_unknown_progress"`
	EmitsEightDispositions  bool                          `json:"emits_eight_dispositions"`
}

// VerificationSlotPayload is the inert proposal metadata placed inside the
// start_verification slot when verification actions are proposed.
type VerificationSlotPayload struct {
	FormatVersion   string                 `json:"format_version"`
	SwarmID         string                 `json:"swarm_id"`
	SnapshotID      string                 `json:"snapshot_id"`
	TriggerEventID  string                 `json:"trigger_event_id"`
	AuthorityMode   contract.AuthorityMode `json:"authority_mode"`
	ProposedActions []contract.Action      `json:"proposed_actions"`
}

func encodeCanonical(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if !utf8.Valid(b) {
		return nil, errors.New("shadow: encoded payload is not valid UTF-8")
	}
	return b, nil
}

func decodeStrict(raw []byte, dst any) error {
	if len(raw) == 0 || !utf8.Valid(raw) {
		return errors.New("shadow: empty or non-UTF-8 payload")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("shadow: trailing JSON tokens in payload")
	}
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); err == nil {
		return errors.New("shadow: trailing JSON value in payload")
	}
	return nil
}

func validateDemandBytes(b []byte) error {
	var d DemandInput
	if err := decodeStrict(b, &d); err != nil {
		return err
	}
	if d.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected demand format %q", d.FormatVersion)
	}
	if strings.TrimSpace(d.SnapshotID) == "" || strings.TrimSpace(d.TriggerEventID) == "" ||
		strings.TrimSpace(d.SwarmID) == "" || strings.TrimSpace(d.RootSwarmID) == "" ||
		strings.TrimSpace(d.PlanHead) == "" || !d.TriggerPhase.Valid() || !d.TrustedSource {
		return errors.New("shadow: demand missing required validated snapshot identity")
	}
	return d.Workforce.Validate()
}

func validateResourcesBytes(b []byte) error {
	var r ResourcesInput
	if err := decodeStrict(b, &r); err != nil {
		return err
	}
	if r.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected resources format %q", r.FormatVersion)
	}
	return r.Pool.Validate()
}

func validateQuotaBytes(b []byte) error {
	var q QuotaInput
	if err := decodeStrict(b, &q); err != nil {
		return err
	}
	if q.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected quota format %q", q.FormatVersion)
	}
	if q.Quota.BudgetRemainingPct < 0 || q.Quota.QuotaRemainingPct < 0 ||
		q.Quota.BudgetRemainingPct > 100 || q.Quota.QuotaRemainingPct > 100 {
		return errors.New("shadow: quota percentages out of [0,100] bounds")
	}
	return nil
}

func validateAuthorityBytes(b []byte) error {
	var a AuthorityInput
	if err := decodeStrict(b, &a); err != nil {
		return err
	}
	if a.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected authority format %q", a.FormatVersion)
	}
	return nil
}

func validateAdviceBytes(b []byte) error {
	var a AdviceInput
	if err := decodeStrict(b, &a); err != nil {
		return err
	}
	if a.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected advice format %q", a.FormatVersion)
	}
	if a.Advice != nil {
		if err := a.Advice.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func validatePriorBytes(b []byte) error {
	var p PriorContextInput
	if err := decodeStrict(b, &p); err != nil {
		return err
	}
	if p.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected prior format %q", p.FormatVersion)
	}
	return nil
}

func validatePackingBytes(b []byte) error {
	var v PackingView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if v.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected packing format %q", v.FormatVersion)
	}
	return nil
}

func validateAvailabilityBytes(b []byte) error {
	var v AvailabilityView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if v.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected availability format %q", v.FormatVersion)
	}
	if err := v.ResourceDisp.Validate(contract.DimResources); err != nil {
		return err
	}
	return v.ProgressDisp.Validate(contract.DimProgress)
}

func validateWorkforceBytes(b []byte) error {
	var v WorkforceView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if v.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected workforce format %q", v.FormatVersion)
	}
	if err := v.WorkforceDisp.Validate(contract.DimWorkforce); err != nil {
		return err
	}
	return v.PreFinalVerifyDisp.Validate(contract.DimVerification)
}

func validateReviewEligBytes(b []byte) error {
	var v ReviewEligibilityView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if v.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected review_eligibility format %q", v.FormatVersion)
	}
	return v.VerificationDisposition.Validate(contract.DimVerification)
}

func validateVerifyDecisionBytes(b []byte) error {
	var v VerificationDecision
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if v.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected verification_decision format %q", v.FormatVersion)
	}
	if err := v.VerificationDisposition.Validate(contract.DimVerification); err != nil {
		return err
	}
	return v.ProgressDisposition.Validate(contract.DimProgress)
}

func validateVerifyActionBytes(b []byte) error {
	var v VerificationSlotPayload
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if v.FormatVersion != PayloadFormatVersion {
		return fmt.Errorf("shadow: unexpected slot payload format %q", v.FormatVersion)
	}
	if len(v.ProposedActions) == 0 {
		return errors.New("shadow: verification slot payload requires at least one proposed action")
	}
	for _, a := range v.ProposedActions {
		if a.Kind != contract.ActionStartVerification {
			return fmt.Errorf("shadow: verification slot payload forbids action kind %q", a.Kind)
		}
		if err := a.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func cloneWorkforcePlan(p *contract.WorkforcePlan) *contract.WorkforcePlan {
	if p == nil {
		return nil
	}
	cp := *p
	cp.ReuseIdleMembers = slices.Clone(p.ReuseIdleMembers)
	cp.WakeParkedMembers = slices.Clone(p.WakeParkedMembers)
	if len(p.Actions) > 0 {
		cp.Actions = cloneActions(p.Actions)
	}
	return &cp
}

func cloneActions(in []contract.Action) []contract.Action {
	if len(in) == 0 {
		return nil
	}
	out := make([]contract.Action, len(in))
	for i, a := range in {
		cp := a
		cp.DependsOnActions = slices.Clone(a.DependsOnActions)
		cp.EvidenceRefs = slices.Clone(a.EvidenceRefs)
		cp.Params.AssignTaskNames = slices.Clone(a.Params.AssignTaskNames)
		cp.Params.ReviewTaskNames = slices.Clone(a.Params.ReviewTaskNames)
		if a.Params.Split != nil {
			sp := *a.Params.Split
			sp.Children = slices.Clone(a.Params.Split.Children)
			for j := range sp.Children {
				sp.Children[j].WritePaths = slices.Clone(sp.Children[j].WritePaths)
			}
			cp.Params.Split = &sp
		}
		if a.Params.Merge != nil {
			mg := *a.Params.Merge
			mg.SourceTaskNames = slices.Clone(a.Params.Merge.SourceTaskNames)
			cp.Params.Merge = &mg
		}
		if a.Params.Speculation != nil {
			spec := *a.Params.Speculation
			cp.Params.Speculation = &spec
		}
		out[i] = cp
	}
	return out
}

func cloneLiveRevisions(l *contract.LiveRevisionState) *contract.LiveRevisionState {
	if l == nil {
		return nil
	}
	cp := *l
	cp.TaskGenerations = maps.Clone(l.TaskGenerations)
	cp.ActiveLeases = maps.Clone(l.ActiveLeases)
	return &cp
}

func rebuildSnapshotForPack(d DemandInput, r ResourcesInput) contract.DecisionSnapshot {
	return contract.DecisionSnapshot{
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  contract.VocabularyDigest(),
		SnapshotID:        d.SnapshotID,
		TriggerEventID:    d.TriggerEventID,
		TriggerPhase:      d.TriggerPhase,
		ObservedAt:        time.Unix(0, d.ObservedAtUnixNs).UTC(),
		BootID:            "shadow-boot",
		SwarmID:           d.SwarmID,
		RootSwarmID:       d.RootSwarmID,
		PlanHead:          d.PlanHead,
		TaskGenerations:   maps.Clone(d.TaskGenerations),
		WorkforceRev:      d.WorkforceRev,
		DemandRev:         d.DemandRev,
		PolicyVersion:     PayloadFormatVersion,
		PoolRev:           r.PoolRev,
		Workforce:         d.Workforce,
		Frontier:          d.Frontier,
		Pool:              r.Pool,
		DriverCoverage:    slices.Clone(d.DriverCoverage),
		TrustedSource:     d.TrustedSource,
	}
}
