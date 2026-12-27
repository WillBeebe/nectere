package shadow

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// WholeTurnFormatVersion identifies the canonical JSON envelope version
	// carried inside every Mater kernel DataValue / SourceEntry payload in N02.
	WholeTurnFormatVersion = "turnloop.whole_turn/v1"

	// DefaultWholeTurnMaxActions bounds dynamic emitted action lists per turn
	// (matching the bounded host contract; only N04 acquires an effect slot).
	DefaultWholeTurnMaxActions = 512

	// MaxWholeTurnCachedBatches matches FrontierIndex maxCachedBatchesPerSwarm.
	MaxWholeTurnCachedBatches = 32

	// MaxWholeTurnCachedPolicies matches FrontierIndex maxCachedPoliciesPerSwarm.
	MaxWholeTurnCachedPolicies = 4

	// MaxWholeTurnCachedSwarms bounds independent per-swarm shadow session caches.
	MaxWholeTurnCachedSwarms = 64

	// Whole-turn Mater graph input node IDs (fixed, bounded topology).
	WTNodeDemand          = "wt_demand"
	WTNodeResources       = "wt_resources"
	WTNodeQuota           = "wt_quota"
	WTNodeAuthority       = "wt_authority"
	WTNodeAdvice          = "wt_advice"
	WTNodePriorContext    = "wt_prior_context"
	WTNodePriorCache      = "wt_prior_cache"
	WTNodeGraphCandidates = "wt_graph_candidates"
	WTNodeEvalConfig      = "wt_eval_config"
	WTNodeClock           = "wt_clock"

	// Stage 1 (Read) view node IDs.
	WTNodeReadContextView = "wt_read_context_view"
	WTNodePackingView     = "wt_packing_view"

	// Stage 2 (Derive) view node IDs.
	WTNodeProgressView       = "wt_progress_view"
	WTNodeQuotaResourcesView = "wt_quota_resources_view"
	WTNodeWorkforceView      = "wt_workforce_view"
	WTNodeModelsView         = "wt_models_view"
	WTNodeCooperationView    = "wt_cooperation_view"

	// Stage 3 (Check) view node IDs.
	WTNodeGraphView           = "wt_graph_view"
	WTNodeCompletionView      = "wt_completion_view"
	WTNodeDampingCoverageView = "wt_damping_coverage_view"
	WTNodeActionFilterView    = "wt_action_filter_view"

	// Stage 4 (Finalize) terminal decision node ID (zero effect slots).
	WTNodeDecision = "wt_decision"

	// Whole-turn reducer identifiers bound in kernel.Bind.
	WTReducerReadContext     = "wt_read_context"
	WTReducerPackFrontier    = "wt_pack_frontier"
	WTReducerProgress        = "wt_eval_progress"
	WTReducerQuotaResources  = "wt_eval_quota_resources"
	WTReducerWorkforce       = "wt_eval_workforce"
	WTReducerModels          = "wt_eval_models"
	WTReducerCooperation     = "wt_eval_cooperation"
	WTReducerGraph           = "wt_eval_graph"
	WTReducerCompletion      = "wt_eval_completion"
	WTReducerDampingCoverage = "wt_eval_damping_coverage"
	WTReducerActionFilter    = "wt_eval_action_filter"
	WTReducerDecision        = "wt_finalize_decision"

	// Whole-turn schema IDs (ASCII [a-z][a-z0-9_-]{0,63}).
	WTSchemaSnapshotEnvelopeV1 = "turnloop_wt_envelope_v1"
	WTSchemaDemandV1           = "turnloop_wt_demand_v1"
	WTSchemaResourcesV1        = "turnloop_wt_resources_v1"
	WTSchemaQuotaV1            = "turnloop_wt_quota_v1"
	WTSchemaAuthorityV1        = "turnloop_wt_authority_v1"
	WTSchemaAdviceV1           = "turnloop_wt_advice_v1"
	WTSchemaPriorContextV1     = "turnloop_wt_prior_context_v1"
	WTSchemaPriorCacheV1       = "turnloop_wt_prior_cache_v1"
	WTSchemaGraphCandidatesV1  = "turnloop_wt_graph_candidates_v1"
	WTSchemaEvalConfigV1       = "turnloop_wt_eval_config_v1"
	WTSchemaClockV1            = "turnloop_wt_clock_v1"
	WTSchemaReadContextViewV1  = "turnloop_wt_read_context_view_v1"
	WTSchemaPackingViewV1      = "turnloop_wt_packing_view_v1"
	WTSchemaProgressViewV1     = "turnloop_wt_progress_view_v1"
	WTSchemaQuotaResViewV1     = "turnloop_wt_quota_res_view_v1"
	WTSchemaWorkforceViewV1    = "turnloop_wt_workforce_view_v1"
	WTSchemaModelsViewV1       = "turnloop_wt_models_view_v1"
	WTSchemaCooperationViewV1  = "turnloop_wt_cooperation_view_v1"
	WTSchemaGraphViewV1        = "turnloop_wt_graph_view_v1"
	WTSchemaCompletionViewV1   = "turnloop_wt_completion_view_v1"
	WTSchemaDampingCovViewV1   = "turnloop_wt_damping_cov_view_v1"
	WTSchemaActionFilterViewV1 = "turnloop_wt_action_filter_view_v1"
	WTSchemaDecisionV1         = "turnloop_wt_decision_v1"
)

var wtInputNodeOrder = []string{
	WTNodeDemand,
	WTNodeResources,
	WTNodeQuota,
	WTNodeAuthority,
	WTNodeAdvice,
	WTNodePriorContext,
	WTNodePriorCache,
	WTNodeGraphCandidates,
	WTNodeEvalConfig,
	WTNodeClock,
}

const wtTotalViewNodes = 11

// WTDemandInput carries the versioned snapshot header, digest pin, demand,
// workforce counts, frontier, and driver coverage for one whole-turn pass.
type WTDemandInput struct {
	FormatVersion         string                          `json:"format_version"`
	SchemaVersion         string                          `json:"schema_version"`
	VocabularyVersion     string                          `json:"vocabulary_version"`
	VocabularyDigest      string                          `json:"vocabulary_digest"`
	SnapshotID            string                          `json:"snapshot_id"`
	SnapshotDigest        string                          `json:"snapshot_digest"`
	TriggerEventID        string                          `json:"trigger_event_id"`
	TriggerPhase          contract.TurnPhase              `json:"trigger_phase"`
	ObservedAt            time.Time                       `json:"observed_at"`
	BootID                string                          `json:"boot_id"`
	BootElapsedNs         int64                           `json:"boot_elapsed_ns"`
	SwarmID               string                          `json:"swarm_id"`
	RootSwarmID           string                          `json:"root_swarm_id"`
	PlanHead              string                          `json:"plan_head"`
	SnapshotPolicyVersion string                          `json:"snapshot_policy_version"`
	ModelVersion          string                          `json:"model_version,omitempty"`
	WorkforceRev          uint64                          `json:"workforce_rev"`
	DemandRev             uint64                          `json:"demand_rev"`
	CapabilityRev         uint64                          `json:"capability_rev"`
	QuotaRev              uint64                          `json:"quota_rev"`
	TrustedSource         bool                            `json:"trusted_source"`
	Workforce             contract.WorkforceCounts        `json:"workforce"`
	Frontier              contract.FrontierSummary        `json:"frontier"`
	TaskGenerations       map[string]uint64               `json:"task_generations,omitempty"`
	DriverCoverage        []contract.DriverCoverageStatus `json:"driver_coverage,omitempty"`
}

// WTResourcesInput captures pool resource capacity, pressure, and contention.
type WTResourcesInput struct {
	FormatVersion string                        `json:"format_version"`
	PoolRev       uint64                        `json:"pool_rev"`
	Pool          contract.PoolCapacitySnapshot `json:"pool"`
}

// WTQuotaInput captures quota/budget configuration while distinguishing absent
// quota (Configured=false) from explicitly configured 0%.
type WTQuotaInput struct {
	FormatVersion  string                 `json:"format_version"`
	Configured     bool                   `json:"configured"`
	SnapQuotaRev   uint64                 `json:"snap_quota_rev"`
	Quota          contract.QuotaSnapshot `json:"quota"`
	BudgetTightPct int                    `json:"budget_tight_pct"`
	QuotaTightPct  int                    `json:"quota_tight_pct"`
}

// WTAuthorityInput captures actor role and scope authorization for one turn.
type WTAuthorityInput struct {
	FormatVersion        string              `json:"format_version"`
	ActorRole            contract.MemberRole `json:"actor_role"`
	WithinScopeSpecified bool                `json:"within_scope_specified"`
	WithinScope          bool                `json:"within_scope"`
	CapabilityRev        uint64              `json:"capability_rev"`
}

// WTAdviceInput captures pinned Memoria advice, optional local inference advice
// (preserving PolicyVersionOverride explicitly because InferenceAdvice tags it
// json:"-"), fallback state, and frozen external arbitrator outcome.
type WTAdviceInput struct {
	FormatVersion         string                      `json:"format_version"`
	HasMemoryPin          bool                        `json:"has_memory_pin"`
	MemoryPin             *contract.MemoriaPin        `json:"memory_pin,omitempty"`
	HasInferenceAdvice    bool                        `json:"has_inference_advice"`
	Advice                *collective.InferenceAdvice `json:"advice,omitempty"`
	PolicyVersionOverride string                      `json:"policy_version_override,omitempty"`
	Fallback              bool                        `json:"fallback"`
	FallbackReason        contract.ReasonCode         `json:"fallback_reason,omitempty"`
	Arbitrator            ArbitratorOutcome           `json:"arbitrator"`
}

// WTPriorContextInput captures the immutable read-only index context consulted
// by evaluation, including whether an index is attached at all.
type WTPriorContextInput struct {
	FormatVersion        string                           `json:"format_version"`
	IndexAttached        bool                             `json:"index_attached"`
	Present              bool                             `json:"present"`
	IndexEpoch           uint64                           `json:"index_epoch"`
	TurnsSinceProgress   int                              `json:"turns_since_progress"`
	MissingEvents        uint64                           `json:"missing_events"`
	OwnerConflictCount   int                              `json:"owner_conflict_count"`
	PriorZeroClaimOnHead bool                             `json:"prior_zero_claim_on_head"`
	LastDirection        string                           `json:"last_direction,omitempty"`
	LastMaterial         collective.MaterialStateSnapshot `json:"last_material"`
	LatestEvent          *contract.TurnEvent              `json:"latest_event,omitempty"`
}

// WTPriorCacheInput carries bounded, canonically sorted previous batch and
// dimension reuse cache entries (supplied strictly from an independent shadow
// cache or an explicit read-only pre-evaluation snapshot).
type WTPriorCacheInput struct {
	FormatVersion string                               `json:"format_version"`
	Batches       []collective.CachedBatchSnapshot     `json:"batches,omitempty"`
	Dimensions    []collective.CachedDimensionSnapshot `json:"dimensions,omitempty"`
}

// FrozenSplitCandidate freezes one candidate SplitSpec and its pre-evaluated
// external GraphMutationValidator outcome outside the pure Mater package.
type FrozenSplitCandidate struct {
	Spec                  contract.SplitSpec  `json:"spec"`
	ValidatorRejected     bool                `json:"validator_rejected,omitempty"`
	ValidatorRejectReason contract.ReasonCode `json:"validator_reject_reason,omitempty"`
}

// FrozenMergeCandidate freezes one candidate MergeSpec and its pre-evaluated
// external GraphMutationValidator outcome outside the pure Mater package.
type FrozenMergeCandidate struct {
	Spec                  contract.MergeSpec  `json:"spec"`
	ValidatorRejected     bool                `json:"validator_rejected,omitempty"`
	ValidatorRejectReason contract.ReasonCode `json:"validator_reject_reason,omitempty"`
}

// WTGraphCandidatesInput carries frozen candidate splits/merges and validator
// outcomes so Mater reducers never invoke host callbacks.
type WTGraphCandidatesInput struct {
	FormatVersion      string                 `json:"format_version"`
	HasCandidateSplits bool                   `json:"has_candidate_splits"`
	HasCandidateMerges bool                   `json:"has_candidate_merges"`
	ProbeHasSplits     *bool                  `json:"probe_has_splits,omitempty"`
	ProbeHasMerges     *bool                  `json:"probe_has_merges,omitempty"`
	Splits             []FrozenSplitCandidate `json:"splits,omitempty"`
	Merges             []FrozenMergeCandidate `json:"merges,omitempty"`
}

// WTEvalConfigInput captures static evaluator policy version, thresholds, pins,
// and action bounds.
type WTEvalConfigInput struct {
	FormatVersion             string `json:"format_version"`
	PolicyVersion             string `json:"policy_version"`
	ExpectedPolicyPin         string `json:"expected_policy_pin"`
	ExpectedCollectiveSHA     string `json:"expected_collective_sha"`
	DisableCoalescing         bool   `json:"disable_coalescing"`
	DisableDamping            bool   `json:"disable_damping"`
	StarvationWaitThresholdNs int64  `json:"starvation_wait_threshold_ns"`
	StallTurnThreshold        int    `json:"stall_turn_threshold"`
	MaxActions                int    `json:"max_actions"`
}

// WTClockInput isolates the injected wall clock so advancing EvaluatedAt on a
// cached coalesced pass does not invalidate unaffected derive/check views.
type WTClockInput struct {
	FormatVersion string    `json:"format_version"`
	HasClock      bool      `json:"has_clock"`
	EvaluatedAt   time.Time `json:"evaluated_at"`
}

// WTReadContextView is the output of Stage 1 (wt_read_context_view).
type WTReadContextView struct {
	FormatVersion          string                  `json:"format_version"`
	OK                     bool                    `json:"ok"`
	DenyReason             string                  `json:"deny_reason,omitempty"`
	EffectivePolicyVersion string                  `json:"effective_policy_version"`
	SnapDigest             string                  `json:"snap_digest"`
	SnapTag                string                  `json:"snap_tag"`
	MemoryAbstained        bool                    `json:"memory_abstained"`
	MemoryAbstainReason    contract.ReasonCode     `json:"memory_abstain_reason,omitempty"`
	CoalesceEligible       bool                    `json:"coalesce_eligible"`
	StoreBatchEligible     bool                    `json:"store_batch_eligible"`
	StoreDimsEligible      bool                    `json:"store_dims_eligible"`
	CoalescedHit           bool                    `json:"coalesced_hit"`
	CoalescedBatch         *contract.DecisionBatch `json:"coalesced_batch,omitempty"`
}

// WTPackingView is the output of Stage 1 (wt_packing_view).
type WTPackingView struct {
	FormatVersion string                   `json:"format_version"`
	Packing       collective.PackingResult `json:"packing"`
	Contracting   bool                     `json:"contracting"`
	Pending       int                      `json:"pending"`
	Occupied      int                      `json:"occupied"`
	HasDemand     bool                     `json:"has_demand"`
}

// WTProgressView is the output of Stage 2 (wt_progress_view).
type WTProgressView struct {
	FormatVersion string                        `json:"format_version"`
	Disposition   contract.DimensionDisposition `json:"disposition"`
}

// WTQuotaResourcesView is the output of Stage 2 (wt_quota_resources_view).
type WTQuotaResourcesView struct {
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
}

// WTWorkforceView is the output of Stage 2 (wt_workforce_view).
type WTWorkforceView struct {
	FormatVersion          string                        `json:"format_version"`
	ArbitratorMode         string                        `json:"arbitrator_mode"` // "success" | "fallback" | "builtin"
	TargetActive           int                           `json:"target_active"`
	UnusedSlotsExplanation string                        `json:"unused_slots_explanation,omitempty"`
	WorkforceDisp          contract.DimensionDisposition `json:"workforce_disp"`
	VerificationDisp       contract.DimensionDisposition `json:"verification_disp"`
	Direction              string                        `json:"direction,omitempty"`
	ExpandingWorkers       bool                          `json:"expanding_workers"`
	Actions                []contract.Action             `json:"actions,omitempty"`
}

// WTModelsView is the output of Stage 2 (wt_models_view).
type WTModelsView struct {
	FormatVersion string                        `json:"format_version"`
	Disposition   contract.DimensionDisposition `json:"disposition"`
	Actions       []contract.Action             `json:"actions,omitempty"`
}

// WTCooperationView is the output of Stage 2 (wt_cooperation_view).
type WTCooperationView struct {
	FormatVersion string                        `json:"format_version"`
	Disposition   contract.DimensionDisposition `json:"disposition"`
	Actions       []contract.Action             `json:"actions,omitempty"`
	Yielded       bool                          `json:"yielded"`
}

// WTGraphView is the output of Stage 3 (wt_graph_view).
type WTGraphView struct {
	FormatVersion      string                        `json:"format_version"`
	Disposition        contract.DimensionDisposition `json:"disposition"`
	Actions            []contract.Action             `json:"actions,omitempty"`
	HasUnknownPreGraph bool                          `json:"has_unknown_pre_graph"`
	HasUnknown         bool                          `json:"has_unknown"`
}

// WTCompletionView is the output of Stage 3 (wt_completion_view).
type WTCompletionView struct {
	FormatVersion string                        `json:"format_version"`
	Disposition   contract.DimensionDisposition `json:"disposition"`
	Actions       []contract.Action             `json:"actions,omitempty"`
}

// WTDampingCoverageView is the output of Stage 3 (wt_damping_coverage_view).
type WTDampingCoverageView struct {
	FormatVersion     string                        `json:"format_version"`
	WorkforceDisp     contract.DimensionDisposition `json:"workforce_disp"`
	ProgressDisp      contract.DimensionDisposition `json:"progress_disp"`
	TargetActive      int                           `json:"target_active"`
	Direction         string                        `json:"direction,omitempty"`
	Dampened          bool                          `json:"dampened"`
	CoverageCorrected bool                          `json:"coverage_corrected"`
	RawActions        []contract.Action             `json:"raw_actions,omitempty"`
}

// WTActionFilterView is the output of Stage 3 (wt_action_filter_view).
type WTActionFilterView struct {
	FormatVersion      string            `json:"format_version"`
	StripDegraded      bool              `json:"strip_degraded"`
	ActionsWithinBound bool              `json:"actions_within_bound"`
	UnboundedCount     int               `json:"unbounded_count"`
	Actions            []contract.Action `json:"actions,omitempty"`
}

// WholeTurnDecision is the terminal Stage 4 (wt_decision) output. All host
// actions remain strictly typed proposal data; zero effect slots are acquired.
type WholeTurnDecision struct {
	FormatVersion          string                 `json:"format_version"`
	PolicyPin              string                 `json:"policy_pin"`
	EffectivePolicyVersion string                 `json:"effective_policy_version"`
	ActorRole              contract.MemberRole    `json:"actor_role"`
	SnapshotDigest         string                 `json:"snapshot_digest"`
	IndexEpoch             uint64                 `json:"index_epoch"`
	Coalesced              bool                   `json:"coalesced"`
	Dampened               bool                   `json:"dampened"`
	CoverageCorrected      bool                   `json:"coverage_corrected"`
	ArbitratorMode         string                 `json:"arbitrator_mode,omitempty"`
	MemoryAbstained        bool                   `json:"memory_abstained"`
	MemoryAbstainReason    contract.ReasonCode    `json:"memory_abstain_reason,omitempty"`
	ReusedDimensions       []contract.Dimension   `json:"reused_dimensions,omitempty"`
	ComputedDimDigests     [8]string              `json:"computed_dim_digests,omitempty"`
	ShouldStoreBatch       bool                   `json:"should_store_batch"`
	ShouldStoreDims        bool                   `json:"should_store_dims"`
	Batch                  contract.DecisionBatch `json:"batch"`
}

func wtValidateFormat(name, got string) error {
	if got != WholeTurnFormatVersion {
		return fmt.Errorf("shadow: unexpected %s format %q", name, got)
	}
	return nil
}

func wtValidateDemandBytes(b []byte) error {
	var v WTDemandInput
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	return wtValidateFormat("wt_demand", v.FormatVersion)
}

func wtValidateResourcesBytes(b []byte) error {
	var v WTResourcesInput
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	return wtValidateFormat("wt_resources", v.FormatVersion)
}

func wtValidateQuotaBytes(b []byte) error {
	var v WTQuotaInput
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	return wtValidateFormat("wt_quota", v.FormatVersion)
}

func wtValidateAuthorityBytes(b []byte) error {
	var v WTAuthorityInput
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	return wtValidateFormat("wt_authority", v.FormatVersion)
}

func wtValidateAdviceBytes(b []byte) error {
	var v WTAdviceInput
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	return wtValidateFormat("wt_advice", v.FormatVersion)
}

func wtValidatePriorContextBytes(b []byte) error {
	var v WTPriorContextInput
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	return wtValidateFormat("wt_prior_context", v.FormatVersion)
}

func wtValidatePriorCacheBytes(b []byte) error {
	var v WTPriorCacheInput
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if err := wtValidateFormat("wt_prior_cache", v.FormatVersion); err != nil {
		return err
	}
	if len(v.Batches) > MaxWholeTurnCachedBatches {
		return fmt.Errorf("shadow: wt_prior_cache batches %d exceeds cap %d", len(v.Batches), MaxWholeTurnCachedBatches)
	}
	if len(v.Dimensions) > MaxWholeTurnCachedPolicies*8 {
		return fmt.Errorf("shadow: wt_prior_cache dimensions %d exceeds cap %d", len(v.Dimensions), MaxWholeTurnCachedPolicies*8)
	}
	return nil
}

func wtValidateGraphCandidatesBytes(b []byte) error {
	var v WTGraphCandidatesInput
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	return wtValidateFormat("wt_graph_candidates", v.FormatVersion)
}

func wtValidateEvalConfigBytes(b []byte) error {
	var v WTEvalConfigInput
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if err := wtValidateFormat("wt_eval_config", v.FormatVersion); err != nil {
		return err
	}
	if v.MaxActions <= 0 || v.MaxActions > DefaultWholeTurnMaxActions*4 {
		return fmt.Errorf("shadow: wt_eval_config max_actions %d out of bounds", v.MaxActions)
	}
	return nil
}

func wtValidateClockBytes(b []byte) error {
	var v WTClockInput
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	return wtValidateFormat("wt_clock", v.FormatVersion)
}

func wtValidateReadContextViewBytes(b []byte) error {
	var v WTReadContextView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	return wtValidateFormat("wt_read_context_view", v.FormatVersion)
}

func wtValidatePackingViewBytes(b []byte) error {
	var v WTPackingView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	return wtValidateFormat("wt_packing_view", v.FormatVersion)
}

func wtValidateProgressViewBytes(b []byte) error {
	var v WTProgressView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if err := wtValidateFormat("wt_progress_view", v.FormatVersion); err != nil {
		return err
	}
	return v.Disposition.Validate(contract.DimProgress)
}

func wtValidateQuotaResViewBytes(b []byte) error {
	var v WTQuotaResourcesView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if err := wtValidateFormat("wt_quota_resources_view", v.FormatVersion); err != nil {
		return err
	}
	return v.ResourceDisp.Validate(contract.DimResources)
}

func wtValidateWorkforceViewBytes(b []byte) error {
	var v WTWorkforceView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if err := wtValidateFormat("wt_workforce_view", v.FormatVersion); err != nil {
		return err
	}
	if err := v.WorkforceDisp.Validate(contract.DimWorkforce); err != nil {
		return err
	}
	return v.VerificationDisp.Validate(contract.DimVerification)
}

func wtValidateModelsViewBytes(b []byte) error {
	var v WTModelsView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if err := wtValidateFormat("wt_models_view", v.FormatVersion); err != nil {
		return err
	}
	return v.Disposition.Validate(contract.DimModels)
}

func wtValidateCooperationViewBytes(b []byte) error {
	var v WTCooperationView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if err := wtValidateFormat("wt_cooperation_view", v.FormatVersion); err != nil {
		return err
	}
	return v.Disposition.Validate(contract.DimCooperation)
}

func wtValidateGraphViewBytes(b []byte) error {
	var v WTGraphView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if err := wtValidateFormat("wt_graph_view", v.FormatVersion); err != nil {
		return err
	}
	return v.Disposition.Validate(contract.DimGraph)
}

func wtValidateCompletionViewBytes(b []byte) error {
	var v WTCompletionView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if err := wtValidateFormat("wt_completion_view", v.FormatVersion); err != nil {
		return err
	}
	return v.Disposition.Validate(contract.DimCompletion)
}

func wtValidateDampingCovViewBytes(b []byte) error {
	var v WTDampingCoverageView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if err := wtValidateFormat("wt_damping_coverage_view", v.FormatVersion); err != nil {
		return err
	}
	if err := v.WorkforceDisp.Validate(contract.DimWorkforce); err != nil {
		return err
	}
	return v.ProgressDisp.Validate(contract.DimProgress)
}

func wtValidateActionFilterViewBytes(b []byte) error {
	var v WTActionFilterView
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	return wtValidateFormat("wt_action_filter_view", v.FormatVersion)
}

func wtValidateDecisionBytes(b []byte) error {
	var v WholeTurnDecision
	if err := decodeStrict(b, &v); err != nil {
		return err
	}
	if err := wtValidateFormat("wt_decision", v.FormatVersion); err != nil {
		return err
	}
	if err := v.Batch.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(v.EffectivePolicyVersion) == "" {
		return errors.New("shadow: wt_decision missing effective_policy_version")
	}
	return nil
}

func cloneTurnEvent(ev *contract.TurnEvent) *contract.TurnEvent {
	if ev == nil {
		return nil
	}
	cp := *ev
	cp.EvidenceRefs = slices.Clone(ev.EvidenceRefs)
	if ev.Cogito != nil {
		c := *ev.Cogito
		c.SplitCandidates = slices.Clone(ev.Cogito.SplitCandidates)
		c.EvidenceRefs = slices.Clone(ev.Cogito.EvidenceRefs)
		cp.Cogito = &c
	}
	return &cp
}

func cloneFrozenSplits(in []FrozenSplitCandidate) []FrozenSplitCandidate {
	if len(in) == 0 {
		return nil
	}
	out := make([]FrozenSplitCandidate, len(in))
	for i, c := range in {
		cp := c
		cp.Spec.Children = slices.Clone(c.Spec.Children)
		for j := range cp.Spec.Children {
			cp.Spec.Children[j].WritePaths = slices.Clone(c.Spec.Children[j].WritePaths)
		}
		out[i] = cp
	}
	return out
}

func cloneFrozenMerges(in []FrozenMergeCandidate) []FrozenMergeCandidate {
	if len(in) == 0 {
		return nil
	}
	out := make([]FrozenMergeCandidate, len(in))
	for i, c := range in {
		cp := c
		cp.Spec.SourceTaskNames = slices.Clone(c.Spec.SourceTaskNames)
		out[i] = cp
	}
	return out
}

func clonePriorCacheInput(in collective.IndexCacheSnapshot) WTPriorCacheInput {
	out := WTPriorCacheInput{FormatVersion: WholeTurnFormatVersion}
	if len(in.Batches) > 0 {
		n := min(len(in.Batches), MaxWholeTurnCachedBatches)
		out.Batches = make([]collective.CachedBatchSnapshot, n)
		for i := 0; i < n; i++ {
			b := in.Batches[i]
			b.Batch = collective.CloneDecisionBatch(b.Batch)
			out.Batches[i] = b
		}
		slices.SortFunc(out.Batches, func(a, b collective.CachedBatchSnapshot) int {
			if c := cmp.Compare(a.PolicyVersion, b.PolicyVersion); c != 0 {
				return c
			}
			if c := cmp.Compare(string(a.ActorRole), string(b.ActorRole)); c != 0 {
				return c
			}
			if c := cmp.Compare(a.SnapshotDigest, b.SnapshotDigest); c != 0 {
				return c
			}
			return cmp.Compare(a.IndexEpoch, b.IndexEpoch)
		})
	}
	if len(in.Dimensions) > 0 {
		n := min(len(in.Dimensions), MaxWholeTurnCachedPolicies*8)
		out.Dimensions = make([]collective.CachedDimensionSnapshot, n)
		for i := 0; i < n; i++ {
			d := in.Dimensions[i]
			d.Disposition.EvidenceRefs = slices.Clone(d.Disposition.EvidenceRefs)
			d.Disposition.BlockerOverlay = d.Disposition.BlockerOverlay.Clone()
			out.Dimensions[i] = d
		}
		slices.SortFunc(out.Dimensions, func(a, b collective.CachedDimensionSnapshot) int {
			if c := cmp.Compare(a.PolicyVersion, b.PolicyVersion); c != 0 {
				return c
			}
			return cmp.Compare(string(a.Dimension), string(b.Dimension))
		})
	}
	return out
}

func rebuildWholeTurnSnapshot(d WTDemandInput, r WTResourcesInput, q WTQuotaInput, adv WTAdviceInput) contract.DecisionSnapshot {
	return contract.DecisionSnapshot{
		SchemaVersion:     d.SchemaVersion,
		VocabularyVersion: d.VocabularyVersion,
		VocabularyDigest:  d.VocabularyDigest,
		SnapshotID:        d.SnapshotID,
		TriggerEventID:    d.TriggerEventID,
		TriggerPhase:      d.TriggerPhase,
		ObservedAt:        d.ObservedAt,
		BootID:            d.BootID,
		BootElapsed:       time.Duration(d.BootElapsedNs),
		SwarmID:           d.SwarmID,
		RootSwarmID:       d.RootSwarmID,
		PlanHead:          d.PlanHead,
		TaskGenerations:   maps.Clone(d.TaskGenerations),
		WorkforceRev:      d.WorkforceRev,
		DemandRev:         d.DemandRev,
		PolicyVersion:     d.SnapshotPolicyVersion,
		ModelVersion:      d.ModelVersion,
		PoolRev:           r.PoolRev,
		CapabilityRev:     d.CapabilityRev,
		QuotaRev:          d.QuotaRev,
		MemoryPin:         cloneMemoriaPin(adv.MemoryPin),
		Workforce:         d.Workforce,
		Frontier:          d.Frontier,
		Pool:              r.Pool,
		Quota:             cloneQuotaSnapshot(q.Quota),
		DriverCoverage:    slices.Clone(d.DriverCoverage),
		TrustedSource:     d.TrustedSource,
	}
}
