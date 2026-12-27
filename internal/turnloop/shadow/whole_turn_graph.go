package shadow

import (
	"sync/atomic"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow/internal/shadowf5"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow/internal/wholeturnf5"
)

// WholeTurnCallCounters tracks per-reducer executions inside the N02 four-stage
// Mater graph for branch-independence and incremental reuse proofs.
type WholeTurnCallCounters struct {
	ReadContext     atomic.Int64
	Packing         atomic.Int64
	Progress        atomic.Int64
	QuotaResources  atomic.Int64
	Workforce       atomic.Int64
	Models          atomic.Int64
	Cooperation     atomic.Int64
	Graph           atomic.Int64
	Completion      atomic.Int64
	DampingCoverage atomic.Int64
	ActionFilter    atomic.Int64
	Decision        atomic.Int64
}

// WholeTurnCallSnapshot is an immutable snapshot of per-node reducer call counts.
type WholeTurnCallSnapshot struct {
	ReadContext     int64 `json:"read_context"`
	Packing         int64 `json:"packing"`
	Progress        int64 `json:"progress"`
	QuotaResources  int64 `json:"quota_resources"`
	Workforce       int64 `json:"workforce"`
	Models          int64 `json:"models"`
	Cooperation     int64 `json:"cooperation"`
	Graph           int64 `json:"graph"`
	Completion      int64 `json:"completion"`
	DampingCoverage int64 `json:"damping_coverage"`
	ActionFilter    int64 `json:"action_filter"`
	Decision        int64 `json:"decision"`
}

// TotalViews returns the sum of view reducer executions across Stages 1-3.
func (s WholeTurnCallSnapshot) TotalViews() int64 {
	return s.ReadContext + s.Packing + s.Progress + s.QuotaResources +
		s.Workforce + s.Models + s.Cooperation + s.Graph +
		s.Completion + s.DampingCoverage + s.ActionFilter
}

// Total returns the total number of executed reducer nodes across all four stages.
func (s WholeTurnCallSnapshot) Total() int64 {
	return s.TotalViews() + s.Decision
}

// Snapshot returns a point-in-time copy of all whole-turn reducer call counters.
func (c *WholeTurnCallCounters) Snapshot() WholeTurnCallSnapshot {
	if c == nil {
		return WholeTurnCallSnapshot{}
	}
	return WholeTurnCallSnapshot{
		ReadContext:     c.ReadContext.Load(),
		Packing:         c.Packing.Load(),
		Progress:        c.Progress.Load(),
		QuotaResources:  c.QuotaResources.Load(),
		Workforce:       c.Workforce.Load(),
		Models:          c.Models.Load(),
		Cooperation:     c.Cooperation.Load(),
		Graph:           c.Graph.Load(),
		Completion:      c.Completion.Load(),
		DampingCoverage: c.DampingCoverage.Load(),
		ActionFilter:    c.ActionFilter.Load(),
		Decision:        c.Decision.Load(),
	}
}

// Reset zeroes all counters for sequential delta measurements.
func (c *WholeTurnCallCounters) Reset() {
	if c == nil {
		return
	}
	c.ReadContext.Store(0)
	c.Packing.Store(0)
	c.Progress.Store(0)
	c.QuotaResources.Store(0)
	c.Workforce.Store(0)
	c.Models.Store(0)
	c.Cooperation.Store(0)
	c.Graph.Store(0)
	c.Completion.Store(0)
	c.DampingCoverage.Store(0)
	c.ActionFilter.Store(0)
	c.Decision.Store(0)
}

func diffWTCounters(after, before WholeTurnCallSnapshot) WholeTurnCallSnapshot {
	return WholeTurnCallSnapshot{
		ReadContext:     after.ReadContext - before.ReadContext,
		Packing:         after.Packing - before.Packing,
		Progress:        after.Progress - before.Progress,
		QuotaResources:  after.QuotaResources - before.QuotaResources,
		Workforce:       after.Workforce - before.Workforce,
		Models:          after.Models - before.Models,
		Cooperation:     after.Cooperation - before.Cooperation,
		Graph:           after.Graph - before.Graph,
		Completion:      after.Completion - before.Completion,
		DampingCoverage: after.DampingCoverage - before.DampingCoverage,
		ActionFilter:    after.ActionFilter - before.ActionFilter,
		Decision:        after.Decision - before.Decision,
	}
}

func addWTCallSnapshot(dst *WholeTurnCallCounters, d WholeTurnCallSnapshot) {
	if dst == nil {
		return
	}
	if d.ReadContext != 0 {
		dst.ReadContext.Add(d.ReadContext)
	}
	if d.Packing != 0 {
		dst.Packing.Add(d.Packing)
	}
	if d.Progress != 0 {
		dst.Progress.Add(d.Progress)
	}
	if d.QuotaResources != 0 {
		dst.QuotaResources.Add(d.QuotaResources)
	}
	if d.Workforce != 0 {
		dst.Workforce.Add(d.Workforce)
	}
	if d.Models != 0 {
		dst.Models.Add(d.Models)
	}
	if d.Cooperation != 0 {
		dst.Cooperation.Add(d.Cooperation)
	}
	if d.Graph != 0 {
		dst.Graph.Add(d.Graph)
	}
	if d.Completion != 0 {
		dst.Completion.Add(d.Completion)
	}
	if d.DampingCoverage != 0 {
		dst.DampingCoverage.Add(d.DampingCoverage)
	}
	if d.ActionFilter != 0 {
		dst.ActionFilter.Add(d.ActionFilter)
	}
	if d.Decision != 0 {
		dst.Decision.Add(d.Decision)
	}
}

// WholeTurnPolicyPin returns the canonical 64-hex SHA-256 policy pin binding the
// compiled N02 Fari 5 gate policy, N01 Fari 5 policy, and collective Fari policy.
func WholeTurnPolicyPin() string {
	return mater.TupleDigest(
		"turnloop.whole_turn.policy/v1",
		wholeturnf5.FariSourceDigest,
		shadowf5.FariSourceDigest,
		collective.PolicySourceSHA256(),
	)
}

// DefaultWholeTurnScope returns the default read-only Mater Projection scope for
// N02 whole-turn shadow evaluation (zero effect slots; idle reconciliation emits
// zero reducer evaluations).
func DefaultWholeTurnScope() mater.Scope {
	return mater.Scope{
		Tenant:      "nectere",
		Application: "turnloop",
		Subject:     "shadow_whole_turn",
		Kind:        mater.Projection,
	}
}

// DefaultWholeTurnLimits returns strict static bounds for the 22-node, 90-edge
// four-stage whole-turn Mater graph (MaxSlots=1 satisfies Mater's positive limit
// requirement while PassLimits.MaxProposedSlots=0 and empty AllowedSlotPairs
// forbid proposing any effect slot).
func DefaultWholeTurnLimits() graph.Limits {
	return graph.Limits{
		MaxSpecBytes: 131072,
		MaxNodes:     32,
		MaxEdges:     128,
		MaxFanOut:    32,
		MaxSlots:     1,
	}
}

// BuildWholeTurnSpec constructs the canonical Mater v1 four-stage whole-turn
// graph specification:
//   - 10 versioned KindInput nodes (fixed static topology; no arbitrary edges)
//   - Stage 1 (Read): wt_read_context_view, wt_packing_view
//   - Stage 2 (Derive): wt_progress_view, wt_quota_resources_view, wt_workforce_view, wt_models_view, wt_cooperation_view
//   - Stage 3 (Check): wt_graph_view, wt_completion_view, wt_damping_coverage_view, wt_action_filter_view
//   - Stage 4 (Finalize): wt_decision (terminal KindDecision, zero effect slots)
func BuildWholeTurnSpec() graph.Spec {
	pin := WholeTurnPolicyPin()
	return graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: WTNodeAdvice, Kind: graph.KindInput, Output: WTSchemaAdviceV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: WTNodeAuthority, Kind: graph.KindInput, Output: WTSchemaAuthorityV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: WTNodeClock, Kind: graph.KindInput, Output: WTSchemaClockV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: WTNodeDemand, Kind: graph.KindInput, Output: WTSchemaDemandV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: WTNodeEvalConfig, Kind: graph.KindInput, Output: WTSchemaEvalConfigV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: WTNodeGraphCandidates, Kind: graph.KindInput, Output: WTSchemaGraphCandidatesV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: WTNodePriorCache, Kind: graph.KindInput, Output: WTSchemaPriorCacheV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: WTNodePriorContext, Kind: graph.KindInput, Output: WTSchemaPriorContextV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: WTNodeQuota, Kind: graph.KindInput, Output: WTSchemaQuotaV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: WTNodeResources, Kind: graph.KindInput, Output: WTSchemaResourcesV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},

			// Stage 1: Read.
			{
				ID:      WTNodeReadContextView,
				Kind:    graph.KindView,
				Output:  WTSchemaReadContextViewV1,
				Reducer: WTReducerReadContext,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "advice", From: WTNodeAdvice, Schema: WTSchemaAdviceV1},
					{Name: "authority", From: WTNodeAuthority, Schema: WTSchemaAuthorityV1},
					{Name: "clock", From: WTNodeClock, Schema: WTSchemaClockV1},
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "eval_config", From: WTNodeEvalConfig, Schema: WTSchemaEvalConfigV1},
					{Name: "prior_cache", From: WTNodePriorCache, Schema: WTSchemaPriorCacheV1},
					{Name: "prior_context", From: WTNodePriorContext, Schema: WTSchemaPriorContextV1},
					{Name: "quota", From: WTNodeQuota, Schema: WTSchemaQuotaV1},
					{Name: "resources", From: WTNodeResources, Schema: WTSchemaResourcesV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      WTNodePackingView,
				Kind:    graph.KindView,
				Output:  WTSchemaPackingViewV1,
				Reducer: WTReducerPackFrontier,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "resources", From: WTNodeResources, Schema: WTSchemaResourcesV1},
				},
				Slots: []graph.Slot{},
			},

			// Stage 2: Derive.
			{
				ID:      WTNodeProgressView,
				Kind:    graph.KindView,
				Output:  WTSchemaProgressViewV1,
				Reducer: WTReducerProgress,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "eval_config", From: WTNodeEvalConfig, Schema: WTSchemaEvalConfigV1},
					{Name: "graph_candidates", From: WTNodeGraphCandidates, Schema: WTSchemaGraphCandidatesV1},
					{Name: "prior_context", From: WTNodePriorContext, Schema: WTSchemaPriorContextV1},
					{Name: "resources", From: WTNodeResources, Schema: WTSchemaResourcesV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      WTNodeQuotaResourcesView,
				Kind:    graph.KindView,
				Output:  WTSchemaQuotaResViewV1,
				Reducer: WTReducerQuotaResources,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "packing", From: WTNodePackingView, Schema: WTSchemaPackingViewV1},
					{Name: "quota", From: WTNodeQuota, Schema: WTSchemaQuotaV1},
					{Name: "resources", From: WTNodeResources, Schema: WTSchemaResourcesV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      WTNodeWorkforceView,
				Kind:    graph.KindView,
				Output:  WTSchemaWorkforceViewV1,
				Reducer: WTReducerWorkforce,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "advice", From: WTNodeAdvice, Schema: WTSchemaAdviceV1},
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "packing", From: WTNodePackingView, Schema: WTSchemaPackingViewV1},
					{Name: "quota_resources", From: WTNodeQuotaResourcesView, Schema: WTSchemaQuotaResViewV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      WTNodeModelsView,
				Kind:    graph.KindView,
				Output:  WTSchemaModelsViewV1,
				Reducer: WTReducerModels,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "advice", From: WTNodeAdvice, Schema: WTSchemaAdviceV1},
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "prior_context", From: WTNodePriorContext, Schema: WTSchemaPriorContextV1},
					{Name: "quota", From: WTNodeQuota, Schema: WTSchemaQuotaV1},
					{Name: "quota_resources", From: WTNodeQuotaResourcesView, Schema: WTSchemaQuotaResViewV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      WTNodeCooperationView,
				Kind:    graph.KindView,
				Output:  WTSchemaCooperationViewV1,
				Reducer: WTReducerCooperation,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "advice", From: WTNodeAdvice, Schema: WTSchemaAdviceV1},
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "eval_config", From: WTNodeEvalConfig, Schema: WTSchemaEvalConfigV1},
					{Name: "packing", From: WTNodePackingView, Schema: WTSchemaPackingViewV1},
					{Name: "prior_context", From: WTNodePriorContext, Schema: WTSchemaPriorContextV1},
					{Name: "progress", From: WTNodeProgressView, Schema: WTSchemaProgressViewV1},
					{Name: "resources", From: WTNodeResources, Schema: WTSchemaResourcesV1},
					{Name: "workforce", From: WTNodeWorkforceView, Schema: WTSchemaWorkforceViewV1},
				},
				Slots: []graph.Slot{},
			},

			// Stage 3: Check.
			{
				ID:      WTNodeGraphView,
				Kind:    graph.KindView,
				Output:  WTSchemaGraphViewV1,
				Reducer: WTReducerGraph,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "advice", From: WTNodeAdvice, Schema: WTSchemaAdviceV1},
					{Name: "authority", From: WTNodeAuthority, Schema: WTSchemaAuthorityV1},
					{Name: "cooperation", From: WTNodeCooperationView, Schema: WTSchemaCooperationViewV1},
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "graph_candidates", From: WTNodeGraphCandidates, Schema: WTSchemaGraphCandidatesV1},
					{Name: "models", From: WTNodeModelsView, Schema: WTSchemaModelsViewV1},
					{Name: "prior_context", From: WTNodePriorContext, Schema: WTSchemaPriorContextV1},
					{Name: "progress", From: WTNodeProgressView, Schema: WTSchemaProgressViewV1},
					{Name: "quota_resources", From: WTNodeQuotaResourcesView, Schema: WTSchemaQuotaResViewV1},
					{Name: "workforce", From: WTNodeWorkforceView, Schema: WTSchemaWorkforceViewV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      WTNodeCompletionView,
				Kind:    graph.KindView,
				Output:  WTSchemaCompletionViewV1,
				Reducer: WTReducerCompletion,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "advice", From: WTNodeAdvice, Schema: WTSchemaAdviceV1},
					{Name: "authority", From: WTNodeAuthority, Schema: WTSchemaAuthorityV1},
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "graph", From: WTNodeGraphView, Schema: WTSchemaGraphViewV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      WTNodeDampingCoverageView,
				Kind:    graph.KindView,
				Output:  WTSchemaDampingCovViewV1,
				Reducer: WTReducerDampingCoverage,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "completion", From: WTNodeCompletionView, Schema: WTSchemaCompletionViewV1},
					{Name: "cooperation", From: WTNodeCooperationView, Schema: WTSchemaCooperationViewV1},
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "eval_config", From: WTNodeEvalConfig, Schema: WTSchemaEvalConfigV1},
					{Name: "graph", From: WTNodeGraphView, Schema: WTSchemaGraphViewV1},
					{Name: "models", From: WTNodeModelsView, Schema: WTSchemaModelsViewV1},
					{Name: "prior_context", From: WTNodePriorContext, Schema: WTSchemaPriorContextV1},
					{Name: "progress", From: WTNodeProgressView, Schema: WTSchemaProgressViewV1},
					{Name: "resources", From: WTNodeResources, Schema: WTSchemaResourcesV1},
					{Name: "workforce", From: WTNodeWorkforceView, Schema: WTSchemaWorkforceViewV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      WTNodeActionFilterView,
				Kind:    graph.KindView,
				Output:  WTSchemaActionFilterViewV1,
				Reducer: WTReducerActionFilter,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "advice", From: WTNodeAdvice, Schema: WTSchemaAdviceV1},
					{Name: "authority", From: WTNodeAuthority, Schema: WTSchemaAuthorityV1},
					{Name: "completion", From: WTNodeCompletionView, Schema: WTSchemaCompletionViewV1},
					{Name: "cooperation", From: WTNodeCooperationView, Schema: WTSchemaCooperationViewV1},
					{Name: "damping_coverage", From: WTNodeDampingCoverageView, Schema: WTSchemaDampingCovViewV1},
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "eval_config", From: WTNodeEvalConfig, Schema: WTSchemaEvalConfigV1},
					{Name: "graph", From: WTNodeGraphView, Schema: WTSchemaGraphViewV1},
					{Name: "models", From: WTNodeModelsView, Schema: WTSchemaModelsViewV1},
					{Name: "quota_resources", From: WTNodeQuotaResourcesView, Schema: WTSchemaQuotaResViewV1},
					{Name: "workforce", From: WTNodeWorkforceView, Schema: WTSchemaWorkforceViewV1},
				},
				Slots: []graph.Slot{},
			},

			// Stage 4: Finalize (typed proposal data only; zero effect slots).
			{
				ID:      WTNodeDecision,
				Kind:    graph.KindDecision,
				Output:  WTSchemaDecisionV1,
				Reducer: WTReducerDecision,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "action_filter", From: WTNodeActionFilterView, Schema: WTSchemaActionFilterViewV1},
					{Name: "advice", From: WTNodeAdvice, Schema: WTSchemaAdviceV1},
					{Name: "authority", From: WTNodeAuthority, Schema: WTSchemaAuthorityV1},
					{Name: "clock", From: WTNodeClock, Schema: WTSchemaClockV1},
					{Name: "completion", From: WTNodeCompletionView, Schema: WTSchemaCompletionViewV1},
					{Name: "cooperation", From: WTNodeCooperationView, Schema: WTSchemaCooperationViewV1},
					{Name: "damping_coverage", From: WTNodeDampingCoverageView, Schema: WTSchemaDampingCovViewV1},
					{Name: "demand", From: WTNodeDemand, Schema: WTSchemaDemandV1},
					{Name: "graph", From: WTNodeGraphView, Schema: WTSchemaGraphViewV1},
					{Name: "models", From: WTNodeModelsView, Schema: WTSchemaModelsViewV1},
					{Name: "packing", From: WTNodePackingView, Schema: WTSchemaPackingViewV1},
					{Name: "prior_cache", From: WTNodePriorCache, Schema: WTSchemaPriorCacheV1},
					{Name: "prior_context", From: WTNodePriorContext, Schema: WTSchemaPriorContextV1},
					{Name: "quota", From: WTNodeQuota, Schema: WTSchemaQuotaV1},
					{Name: "quota_resources", From: WTNodeQuotaResourcesView, Schema: WTSchemaQuotaResViewV1},
					{Name: "read_context", From: WTNodeReadContextView, Schema: WTSchemaReadContextViewV1},
					{Name: "resources", From: WTNodeResources, Schema: WTSchemaResourcesV1},
					{Name: "workforce", From: WTNodeWorkforceView, Schema: WTSchemaWorkforceViewV1},
				},
				Slots: []graph.Slot{},
			},
		},
	}
}

func wtCodec(schema string, fn func([]byte) error) kernel.CodecSpec {
	return kernel.CodecSpec{
		Schema:   schema,
		Version:  "1",
		Digest:   mater.TupleDigest("turnloop.whole_turn.codec/v1", schema, "1"),
		Validate: fn,
	}
}

func wtApproval(reducer, pin string) kernel.PolicyApproval {
	return kernel.PolicyApproval{
		Reducer:              reducer,
		Policy:               pin,
		ImplementationDigest: mater.TupleDigest("turnloop.whole_turn.reducer/v1", reducer, pin),
	}
}

// DefaultWholeTurnProfileSpec constructs the host-approved Mater v0.5.0 profile
// spec for N02. AllowedSlotPairs is explicitly non-nil empty and MaxProposedSlots
// is 0 so no effect slot can ever be bound or proposed (only N04 acquires a slot).
func DefaultWholeTurnProfileSpec(scope mater.Scope) kernel.ProfileSpec {
	if scope == (mater.Scope{}) {
		scope = DefaultWholeTurnScope()
	}
	pin := WholeTurnPolicyPin()
	codecs := []kernel.CodecSpec{
		wtCodec(WTSchemaActionFilterViewV1, wtValidateActionFilterViewBytes),
		wtCodec(WTSchemaAdviceV1, wtValidateAdviceBytes),
		wtCodec(WTSchemaAuthorityV1, wtValidateAuthorityBytes),
		wtCodec(WTSchemaClockV1, wtValidateClockBytes),
		wtCodec(WTSchemaCompletionViewV1, wtValidateCompletionViewBytes),
		wtCodec(WTSchemaCooperationViewV1, wtValidateCooperationViewBytes),
		wtCodec(WTSchemaDampingCovViewV1, wtValidateDampingCovViewBytes),
		wtCodec(WTSchemaDecisionV1, wtValidateDecisionBytes),
		wtCodec(WTSchemaDemandV1, wtValidateDemandBytes),
		wtCodec(WTSchemaEvalConfigV1, wtValidateEvalConfigBytes),
		wtCodec(WTSchemaGraphCandidatesV1, wtValidateGraphCandidatesBytes),
		wtCodec(WTSchemaGraphViewV1, wtValidateGraphViewBytes),
		wtCodec(WTSchemaModelsViewV1, wtValidateModelsViewBytes),
		wtCodec(WTSchemaPackingViewV1, wtValidatePackingViewBytes),
		wtCodec(WTSchemaPriorCacheV1, wtValidatePriorCacheBytes),
		wtCodec(WTSchemaPriorContextV1, wtValidatePriorContextBytes),
		wtCodec(WTSchemaProgressViewV1, wtValidateProgressViewBytes),
		wtCodec(WTSchemaQuotaResViewV1, wtValidateQuotaResViewBytes),
		wtCodec(WTSchemaQuotaV1, wtValidateQuotaBytes),
		wtCodec(WTSchemaReadContextViewV1, wtValidateReadContextViewBytes),
		wtCodec(WTSchemaResourcesV1, wtValidateResourcesBytes),
		wtCodec(WTSchemaWorkforceViewV1, wtValidateWorkforceViewBytes),
	}
	policies := []kernel.PolicyApproval{
		wtApproval(WTReducerActionFilter, pin),
		wtApproval(WTReducerCompletion, pin),
		wtApproval(WTReducerCooperation, pin),
		wtApproval(WTReducerDampingCoverage, pin),
		wtApproval(WTReducerDecision, pin),
		wtApproval(WTReducerGraph, pin),
		wtApproval(WTReducerModels, pin),
		wtApproval(WTReducerPackFrontier, pin),
		wtApproval(WTReducerProgress, pin),
		wtApproval(WTReducerQuotaResources, pin),
		wtApproval(WTReducerReadContext, pin),
		wtApproval(WTReducerWorkforce, pin),
	}
	return kernel.ProfileSpec{
		Manifest: mater.ProfileManifest{
			Scope:          scope,
			ProfileVersion: WholeTurnFormatVersion,
			InputSchema:    WTSchemaSnapshotEnvelopeV1,
			OutputSchema:   WTSchemaDecisionV1,
			PermittedEvidence: []string{
				WTSchemaDemandV1, WTSchemaResourcesV1, WTSchemaQuotaV1,
				WTSchemaAuthorityV1, WTSchemaAdviceV1, WTSchemaPriorContextV1,
				WTSchemaPriorCacheV1, WTSchemaGraphCandidatesV1,
				WTSchemaEvalConfigV1, WTSchemaClockV1,
			},
			PermittedOutputs: []string{WTSchemaDecisionV1},
			AllowedRights:    []string{},
			Limits: mater.Limits{
				MaxItems:     64,
				MaxBytes:     32 << 20,
				PassTimeout:  5 * time.Second,
				Reconcile:    time.Minute,
				Yield:        time.Millisecond,
				StaleRetries: 1,
			},
		},
		GraphLimits: DefaultWholeTurnLimits(),
		PassLimits: kernel.PassLimits{
			MaxEvaluations:    32,
			MaxPayloadBytes:   4 << 20,
			MaxTransientBytes: 24 << 20,
			MaxTraceEntries:   32,
			MaxProposedSlots:  0,
			MaxSlotCost:       0,
		},
		CostUnit:         "proposal_only",
		Codecs:           codecs,
		AllowedPurposes:  []string{},
		AllowedSlotPairs: []kernel.CapabilityPurpose{},
		ApprovedPolicies: policies,
	}
}

func wtBinding(spec graph.Spec, nodeID, pin string, counter *atomic.Int64, fn kernel.Reducer) kernel.Binding {
	for _, n := range spec.Nodes {
		if n.ID != nodeID {
			continue
		}
		ports := make([]kernel.PortSpec, len(n.Inputs))
		for i, p := range n.Inputs {
			ports[i] = kernel.PortSpec{Name: p.Name, Schema: p.Schema}
		}
		return kernel.Binding{
			Reducer: n.Reducer,
			Policy:  pin,
			Inputs:  ports,
			Output:  n.Output,
			Slots:   []graph.Slot{},
			Fn: func(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
				if counter != nil {
					counter.Add(1)
				}
				return fn(inputs)
			},
		}
	}
	panic("shadow: missing whole-turn node " + nodeID)
}

func buildWholeTurnBindings(counters *WholeTurnCallCounters) []kernel.Binding {
	spec := BuildWholeTurnSpec()
	pin := WholeTurnPolicyPin()
	var (
		cRead, cPack, cProg, cQuotaRes, cWf, cMod *atomic.Int64
		cCoop, cGraph, cComp, cDamp, cFilt, cDec  *atomic.Int64
	)
	if counters != nil {
		cRead = &counters.ReadContext
		cPack = &counters.Packing
		cProg = &counters.Progress
		cQuotaRes = &counters.QuotaResources
		cWf = &counters.Workforce
		cMod = &counters.Models
		cCoop = &counters.Cooperation
		cGraph = &counters.Graph
		cComp = &counters.Completion
		cDamp = &counters.DampingCoverage
		cFilt = &counters.ActionFilter
		cDec = &counters.Decision
	}
	return []kernel.Binding{
		wtBinding(spec, WTNodeReadContextView, pin, cRead, reduceWTReadContext),
		wtBinding(spec, WTNodePackingView, pin, cPack, reduceWTPacking),
		wtBinding(spec, WTNodeProgressView, pin, cProg, reduceWTProgress),
		wtBinding(spec, WTNodeQuotaResourcesView, pin, cQuotaRes, reduceWTQuotaResources),
		wtBinding(spec, WTNodeWorkforceView, pin, cWf, reduceWTWorkforce),
		wtBinding(spec, WTNodeModelsView, pin, cMod, reduceWTModels),
		wtBinding(spec, WTNodeCooperationView, pin, cCoop, reduceWTCooperation),
		wtBinding(spec, WTNodeGraphView, pin, cGraph, reduceWTGraph),
		wtBinding(spec, WTNodeCompletionView, pin, cComp, reduceWTCompletion),
		wtBinding(spec, WTNodeDampingCoverageView, pin, cDamp, reduceWTDampingCoverage),
		wtBinding(spec, WTNodeActionFilterView, pin, cFilt, reduceWTActionFilter),
		wtBinding(spec, WTNodeDecision, pin, cDec, reduceWTDecision),
	}
}
