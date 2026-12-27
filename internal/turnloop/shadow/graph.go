package shadow

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow/internal/shadowf5"
)

// CallCounters tracks per-reducer invocations for branch-independence proofs.
// Counters only observe pure reducer executions and never alter outputs.
type CallCounters struct {
	Packing           atomic.Int64
	Availability      atomic.Int64
	Workforce         atomic.Int64
	ReviewEligibility atomic.Int64
	Decision          atomic.Int64
}

// CallSnapshot is an immutable snapshot of CallCounters values.
type CallSnapshot struct {
	Packing           int64
	Availability      int64
	Workforce         int64
	ReviewEligibility int64
	Decision          int64
}

// Snapshot returns a point-in-time copy of all reducer call counters.
func (c *CallCounters) Snapshot() CallSnapshot {
	if c == nil {
		return CallSnapshot{}
	}
	return CallSnapshot{
		Packing:           c.Packing.Load(),
		Availability:      c.Availability.Load(),
		Workforce:         c.Workforce.Load(),
		ReviewEligibility: c.ReviewEligibility.Load(),
		Decision:          c.Decision.Load(),
	}
}

// Reset zeroes all counters for sequential delta measurements in tests.
func (c *CallCounters) Reset() {
	if c == nil {
		return
	}
	c.Packing.Store(0)
	c.Availability.Store(0)
	c.Workforce.Store(0)
	c.ReviewEligibility.Store(0)
	c.Decision.Store(0)
}

// PolicyPin returns the verified Fari 5 SHA-256 policy source digest governing
// the N01 shadow eligibility rules.
func PolicyPin() string {
	return shadowf5.FariSourceDigest
}

// DefaultScope returns the default Mater Obligation scope for N01 shadow
// verification eligibility.
func DefaultScope() mater.Scope {
	return mater.Scope{
		Tenant:      "nectere",
		Application: "turnloop",
		Subject:     "shadow_review_eligibility",
		Kind:        mater.Obligation,
	}
}

// DefaultLimits returns bounded graph limits for the N01 shadow graph.
func DefaultLimits() graph.Limits {
	return graph.Limits{
		MaxSpecBytes: 65536,
		MaxNodes:     32,
		MaxEdges:     64,
		MaxFanOut:    16,
		MaxSlots:     4,
	}
}

// BuildSpec constructs the canonical Mater v1 graph specification decomposing
// TurnLoop review eligibility into 6 versioned inputs, 4 pure views, and 1
// terminal decision node with 1 capability/purpose slot.
func BuildSpec() graph.Spec {
	pin := PolicyPin()
	return graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: NodeAdvice, Kind: graph.KindInput, Output: SchemaAdviceV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: NodeAuthority, Kind: graph.KindInput, Output: SchemaAuthorityV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: NodeDemand, Kind: graph.KindInput, Output: SchemaDemandV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: NodePriorContext, Kind: graph.KindInput, Output: SchemaPriorV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: NodeQuota, Kind: graph.KindInput, Output: SchemaQuotaV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: NodeResources, Kind: graph.KindInput, Output: SchemaResourcesV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{
				ID:      NodePackingView,
				Kind:    graph.KindView,
				Output:  SchemaPackingV1,
				Reducer: ReducerPackFrontier,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "demand", From: NodeDemand, Schema: SchemaDemandV1},
					{Name: "resources", From: NodeResources, Schema: SchemaResourcesV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      NodeAvailabilityView,
				Kind:    graph.KindView,
				Output:  SchemaAvailabilityV1,
				Reducer: ReducerEvalAvailability,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "demand", From: NodeDemand, Schema: SchemaDemandV1},
					{Name: "packing", From: NodePackingView, Schema: SchemaPackingV1},
					{Name: "prior", From: NodePriorContext, Schema: SchemaPriorV1},
					{Name: "quota", From: NodeQuota, Schema: SchemaQuotaV1},
					{Name: "resources", From: NodeResources, Schema: SchemaResourcesV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      NodeWorkforceView,
				Kind:    graph.KindView,
				Output:  SchemaWorkforceV1,
				Reducer: ReducerEvalWorkforce,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "advice", From: NodeAdvice, Schema: SchemaAdviceV1},
					{Name: "availability", From: NodeAvailabilityView, Schema: SchemaAvailabilityV1},
					{Name: "demand", From: NodeDemand, Schema: SchemaDemandV1},
					{Name: "packing", From: NodePackingView, Schema: SchemaPackingV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      NodeReviewEligView,
				Kind:    graph.KindView,
				Output:  SchemaReviewEligV1,
				Reducer: ReducerEvalReviewEligibility,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "authority", From: NodeAuthority, Schema: SchemaAuthorityV1},
					{Name: "availability", From: NodeAvailabilityView, Schema: SchemaAvailabilityV1},
					{Name: "demand", From: NodeDemand, Schema: SchemaDemandV1},
					{Name: "packing", From: NodePackingView, Schema: SchemaPackingV1},
					{Name: "workforce", From: NodeWorkforceView, Schema: SchemaWorkforceV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      NodeVerifyDecision,
				Kind:    graph.KindDecision,
				Output:  SchemaVerifyDecisionV1,
				Reducer: ReducerDecideVerification,
				Policy:  pin,
				Inputs: []graph.Port{
					{Name: "authority", From: NodeAuthority, Schema: SchemaAuthorityV1},
					{Name: "review_eligibility", From: NodeReviewEligView, Schema: SchemaReviewEligV1},
				},
				Slots: []graph.Slot{
					{
						Name:       SlotStartVerification,
						Capability: SlotCapabilityReview,
						Purpose:    SlotPurposeStartVerify,
						Schema:     SchemaVerifyActionV1,
						Ceiling:    1,
					},
				},
			},
		},
	}
}

// DefaultProfileSpec builds the host-approved kernel.ProfileSpec with explicit
// capability/purpose pairs, schema codecs, and policy approvals.
func DefaultProfileSpec(scope mater.Scope) kernel.ProfileSpec {
	if scope == (mater.Scope{}) {
		scope = DefaultScope()
	}
	pin := PolicyPin()
	codecs := []kernel.CodecSpec{
		{Schema: SchemaAdviceV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaAdviceV1, "1"), Validate: validateAdviceBytes},
		{Schema: SchemaAuthorityV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaAuthorityV1, "1"), Validate: validateAuthorityBytes},
		{Schema: SchemaAvailabilityV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaAvailabilityV1, "1"), Validate: validateAvailabilityBytes},
		{Schema: SchemaDemandV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaDemandV1, "1"), Validate: validateDemandBytes},
		{Schema: SchemaPackingV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaPackingV1, "1"), Validate: validatePackingBytes},
		{Schema: SchemaPriorV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaPriorV1, "1"), Validate: validatePriorBytes},
		{Schema: SchemaQuotaV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaQuotaV1, "1"), Validate: validateQuotaBytes},
		{Schema: SchemaResourcesV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaResourcesV1, "1"), Validate: validateResourcesBytes},
		{Schema: SchemaReviewEligV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaReviewEligV1, "1"), Validate: validateReviewEligBytes},
		{Schema: SchemaVerifyActionV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaVerifyActionV1, "1"), Validate: validateVerifyActionBytes},
		{Schema: SchemaVerifyDecisionV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaVerifyDecisionV1, "1"), Validate: validateVerifyDecisionBytes},
		{Schema: SchemaWorkforceV1, Version: "1", Digest: mater.TupleDigest("turnloop.shadow.codec/v1", SchemaWorkforceV1, "1"), Validate: validateWorkforceBytes},
	}
	policies := []kernel.PolicyApproval{
		{Reducer: ReducerDecideVerification, Policy: pin, ImplementationDigest: mater.TupleDigest("turnloop.shadow.reducer/v1", ReducerDecideVerification, pin)},
		{Reducer: ReducerEvalAvailability, Policy: pin, ImplementationDigest: mater.TupleDigest("turnloop.shadow.reducer/v1", ReducerEvalAvailability, pin)},
		{Reducer: ReducerEvalReviewEligibility, Policy: pin, ImplementationDigest: mater.TupleDigest("turnloop.shadow.reducer/v1", ReducerEvalReviewEligibility, pin)},
		{Reducer: ReducerEvalWorkforce, Policy: pin, ImplementationDigest: mater.TupleDigest("turnloop.shadow.reducer/v1", ReducerEvalWorkforce, pin)},
		{Reducer: ReducerPackFrontier, Policy: pin, ImplementationDigest: mater.TupleDigest("turnloop.shadow.reducer/v1", ReducerPackFrontier, pin)},
	}
	return kernel.ProfileSpec{
		Manifest: mater.ProfileManifest{
			Scope:             scope,
			ProfileVersion:    PayloadFormatVersion,
			InputSchema:       SchemaSnapshotInputV1,
			OutputSchema:      SchemaVerifyDecisionV1,
			PermittedEvidence: []string{SchemaDemandV1, SchemaResourcesV1, SchemaQuotaV1, SchemaAuthorityV1, SchemaAdviceV1, SchemaPriorV1},
			PermittedOutputs:  []string{SchemaVerifyDecisionV1},
			AllowedRights:     []string{SlotCapabilityReview},
			Limits: mater.Limits{
				MaxItems:     32,
				MaxBytes:     4 << 20,
				PassTimeout:  5 * time.Second,
				Reconcile:    time.Minute,
				Yield:        time.Millisecond,
				StaleRetries: 1,
			},
		},
		GraphLimits: DefaultLimits(),
		PassLimits: kernel.PassLimits{
			MaxEvaluations:    16,
			MaxPayloadBytes:   262144,
			MaxTransientBytes: 2097152,
			MaxTraceEntries:   16,
			MaxProposedSlots:  1,
			MaxSlotCost:       1,
		},
		CostUnit:        "reviewer_slot",
		Codecs:          codecs,
		AllowedPurposes: []string{SlotPurposeStartVerify},
		AllowedSlotPairs: []kernel.CapabilityPurpose{
			{Capability: SlotCapabilityReview, Purpose: SlotPurposeStartVerify},
		},
		ApprovedPolicies: policies,
	}
}

func buildBindings(counters *CallCounters) []kernel.Binding {
	pin := PolicyPin()
	return []kernel.Binding{
		{
			Reducer: ReducerPackFrontier,
			Policy:  pin,
			Inputs: []kernel.PortSpec{
				{Name: "demand", Schema: SchemaDemandV1},
				{Name: "resources", Schema: SchemaResourcesV1},
			},
			Output: SchemaPackingV1,
			Fn: func(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
				counters.Packing.Add(1)
				return reducePackingView(inputs)
			},
		},
		{
			Reducer: ReducerEvalAvailability,
			Policy:  pin,
			Inputs: []kernel.PortSpec{
				{Name: "demand", Schema: SchemaDemandV1},
				{Name: "packing", Schema: SchemaPackingV1},
				{Name: "prior", Schema: SchemaPriorV1},
				{Name: "quota", Schema: SchemaQuotaV1},
				{Name: "resources", Schema: SchemaResourcesV1},
			},
			Output: SchemaAvailabilityV1,
			Fn: func(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
				counters.Availability.Add(1)
				return reduceAvailabilityView(inputs)
			},
		},
		{
			Reducer: ReducerEvalWorkforce,
			Policy:  pin,
			Inputs: []kernel.PortSpec{
				{Name: "advice", Schema: SchemaAdviceV1},
				{Name: "availability", Schema: SchemaAvailabilityV1},
				{Name: "demand", Schema: SchemaDemandV1},
				{Name: "packing", Schema: SchemaPackingV1},
			},
			Output: SchemaWorkforceV1,
			Fn: func(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
				counters.Workforce.Add(1)
				return reduceWorkforceView(inputs)
			},
		},
		{
			Reducer: ReducerEvalReviewEligibility,
			Policy:  pin,
			Inputs: []kernel.PortSpec{
				{Name: "authority", Schema: SchemaAuthorityV1},
				{Name: "availability", Schema: SchemaAvailabilityV1},
				{Name: "demand", Schema: SchemaDemandV1},
				{Name: "packing", Schema: SchemaPackingV1},
				{Name: "workforce", Schema: SchemaWorkforceV1},
			},
			Output: SchemaReviewEligV1,
			Fn: func(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
				counters.ReviewEligibility.Add(1)
				return reduceReviewEligibilityView(inputs)
			},
		},
		{
			Reducer: ReducerDecideVerification,
			Policy:  pin,
			Inputs: []kernel.PortSpec{
				{Name: "authority", Schema: SchemaAuthorityV1},
				{Name: "review_eligibility", Schema: SchemaReviewEligV1},
			},
			Output: SchemaVerifyDecisionV1,
			Slots: []graph.Slot{
				{
					Name:       SlotStartVerification,
					Capability: SlotCapabilityReview,
					Purpose:    SlotPurposeStartVerify,
					Schema:     SchemaVerifyActionV1,
					Ceiling:    1,
				},
			},
			Fn: func(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
				counters.Decision.Add(1)
				return reduceVerificationDecision(inputs)
			},
		},
	}
}

func findNamedPort(inputs []kernel.NamedValue, name string, dst any) error {
	for _, nv := range inputs {
		if nv.Port() == name {
			return decodeStrict(nv.Value().Bytes(), dst)
		}
	}
	return fmt.Errorf("shadow: missing input port %q", name)
}

func reducePackingView(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var demand DemandInput
	if err := findNamedPort(inputs, "demand", &demand); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var resources ResourcesInput
	if err := findNamedPort(inputs, "resources", &resources); err != nil {
		return kernel.ReducerOutput{}, err
	}

	snap := rebuildSnapshotForPack(demand, resources)
	pack := collective.PackFrontier(snap)
	pending := max(demand.Workforce.Starting, demand.Frontier.PendingLaunches)
	occupied := demand.Workforce.Active + pending
	contracting := demand.Workforce.Desired < occupied &&
		(demand.Workforce.Desired > 0 || (pack.EffectiveOpenings == 0 && len(demand.Frontier.ReadyTasks) == 0 && len(demand.Frontier.EligibleReviews) == 0))
	hasDemand := !contracting && pack.EligibleDemandCount > 0

	view := PackingView{
		FormatVersion: PayloadFormatVersion,
		Packing:       pack,
		Contracting:   contracting,
		Pending:       pending,
		Occupied:      occupied,
		HasDemand:     hasDemand,
	}
	raw, err := encodeCanonical(view)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}
	return kernel.ReducerOutput{
		Outcome: kernel.OutcomeValue,
		Reason:  "ok",
		Value:   kernel.NewDataValue(SchemaPackingV1, raw),
	}, nil
}

func reduceAvailabilityView(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var demand DemandInput
	if err := findNamedPort(inputs, "demand", &demand); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var packing PackingView
	if err := findNamedPort(inputs, "packing", &packing); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var prior PriorContextInput
	if err := findNamedPort(inputs, "prior", &prior); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var quota QuotaInput
	if err := findNamedPort(inputs, "quota", &quota); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var resources ResourcesInput
	if err := findNamedPort(inputs, "resources", &resources); err != nil {
		return kernel.ReducerOutput{}, err
	}

	budgetTightPct := quota.BudgetTightPct
	if budgetTightPct <= 0 {
		budgetTightPct = 20
	}
	quotaTightPct := quota.QuotaTightPct
	if quotaTightPct <= 0 {
		quotaTightPct = 20
	}
	hasHelpers := len(quota.Quota.AvailableHelpers) > 0

	qs, err := shadowf5.TryClassifyQuotaState(
		quota.Configured,
		int64(quota.Quota.BudgetRemainingPct),
		int64(quota.Quota.QuotaRemainingPct),
		int64(budgetTightPct),
		int64(quotaTightPct),
		hasHelpers,
		packing.Contracting,
		packing.HasDemand,
		packing.Packing.PoolBlocked,
	)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}

	hasDemandWithOpenings := !packing.Contracting && packing.Packing.EligibleDemandCount > 0 && packing.Packing.EffectiveOpenings > 0
	fitZero := packing.Packing.TotalFitting() == 0
	partialFit := packing.Packing.TotalFitting() > 0 && packing.Packing.TotalDeferred() > 0 && packing.Packing.LimitingDimension != ""

	rdOut, err := shadowf5.TryClassifyResourceDisposition(
		resources.Pool.Cordoned,
		clampUTF8(string(resources.Pool.CordonReason), 64),
		resources.Pool.CordonReason.Valid(),
		resources.Pool.Pressure.PauseStarts,
		qs.BudgetExhausted && !hasHelpers,
		qs.QuotaExhausted && !hasHelpers,
		packing.Packing.HasImpossibleProfiles,
		hasDemandWithOpenings,
		fitZero,
		partialFit,
		clampUTF8(packing.Packing.LimitingDimension, 128),
		clampUTF8(string(packing.Packing.LimitingReason), 64),
		packing.Packing.LimitingReason.Valid(),
	)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}

	resSummary := formatResourceSummary(rdOut.SummaryTag, rdOut.LimDim, packing.Packing)
	resDisp := contract.DimensionDisposition{
		Dimension:         contract.DimResources,
		Status:            contract.DispositionStatus(rdOut.Status),
		Reason:            contract.ReasonCode(rdOut.Reason),
		LimitingDimension: rdOut.LimDim,
		Summary:           resSummary,
	}

	progressDisp := evaluatePureProgress(demand, resources, prior)

	view := AvailabilityView{
		FormatVersion:     PayloadFormatVersion,
		PoolRev:           resources.PoolRev,
		QuotaConfigured:   quota.Configured,
		BudgetExhausted:   qs.BudgetExhausted,
		QuotaExhausted:    qs.QuotaExhausted,
		BudgetTight:       qs.BudgetTight,
		QuotaTight:        qs.QuotaTight,
		HasHelpers:        hasHelpers,
		WithinBudget:      qs.WithinBudget,
		PoolBlocked:       qs.PoolBlocked,
		ResourceDisp:      resDisp,
		ResLimitingDim:    rdOut.LimDim,
		ResLimitingReason: contract.ReasonCode(rdOut.Reason),
		ProgressDisp:      progressDisp,
	}
	raw, err := encodeCanonical(view)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}
	return kernel.ReducerOutput{
		Outcome: kernel.OutcomeValue,
		Reason:  "ok",
		Value:   kernel.NewDataValue(SchemaAvailabilityV1, raw),
	}, nil
}

func formatResourceSummary(tag, limDim string, pack collective.PackingResult) string {
	switch tag {
	case "blocked_cordoned":
		return "pool cordoned pending reconciliation; new physical starts stopped"
	case "blocked_pressure":
		return "host resource pressure paused new starts without enlarging envelope"
	case "blocked_budget":
		return "swarm budget exhausted; blocking new billable launches"
	case "blocked_quota":
		return "model quota exhausted; blocking new billable launches"
	case "blocked_impossible":
		return fmt.Sprintf("%d profile(s) exceed pool envelope", len(pack.ImpossibleProfiles))
	case "blocked_capacity":
		return fmt.Sprintf("zero ready profiles fit free pool capacity (%s binding); reconsider on release", limDim)
	case "blocked_partial":
		return fmt.Sprintf("%s fits %d profiles; %d deferred until capacity release", limDim, pack.TotalFitting(), pack.TotalDeferred())
	case "act_fit":
		return fmt.Sprintf("all %d selected profiles fit in local pool", pack.TotalFitting())
	default:
		return "capacity fits"
	}
}

func evaluatePureProgress(demand DemandInput, resources ResourcesInput, prior PriorContextInput) contract.DimensionDisposition {
	var latestEv *contract.TurnEvent
	if prior.Present && prior.LatestEvent.HasLatestEvent {
		ev := contract.TurnEvent{
			SchemaVersion:     contract.SchemaVersion,
			Phase:             prior.LatestEvent.Phase,
			Runtime:           prior.LatestEvent.Runtime,
			MemberRole:        prior.LatestEvent.MemberRole,
			MissingHook:       prior.LatestEvent.MissingHook,
			CoverageGapReason: prior.LatestEvent.CoverageGapReason,
		}
		if prior.LatestEvent.EventVerifiedProgress {
			ev.Progress.AcceptedOutputs = 1
		}
		ev.Progress.Retries = prior.LatestEvent.EventRetries
		if prior.LatestEvent.HasCogito {
			cog := &contract.CogitoObservation{
				Blocker:        prior.LatestEvent.CogitoBlocker,
				BlockerReason:  prior.LatestEvent.CogitoBlockerReason,
				MissingFactRef: prior.LatestEvent.CogitoMissingFactRef,
			}
			if prior.LatestEvent.CogitoVerifiedProgress {
				cog.Progress.AcceptedOutputs = 1
			}
			ev.Cogito = cog
		}
		latestEv = &ev
	}

	cov := contract.AssessScopedCoverage(demand.TriggerPhase, latestEv, demand.DriverCoverage)
	hasVerified := prior.Present && prior.LatestEvent.HasLatestEvent &&
		(prior.LatestEvent.EventVerifiedProgress || (prior.LatestEvent.HasCogito && prior.LatestEvent.CogitoVerifiedProgress))

	proposedSpecOrSettle := false
	if cov.ScopedCoverageGap || cov.GlobalCoverageGap {
		noReady := len(demand.Frontier.ReadyTasks) == 0
		noReviews := len(demand.Frontier.EligibleReviews) == 0
		noBlocked := len(demand.Frontier.BlockedTasks) == 0
		noActive := len(demand.Frontier.ActiveLeases) == 0 && demand.Workforce.Active == 0 &&
			demand.Workforce.Starting == 0 && demand.Workforce.Draining == 0 && demand.Frontier.PendingLaunches == 0
		if (noReady && noReviews && noBlocked && noActive) || resources.Pool.Contention.CoalescableWorkHint {
			proposedSpecOrSettle = true
		}
	}

	blockerPresent := false
	blockerReason := contract.ReasonOK
	blockerKind := contract.BlockerNone
	var missingFactRef string
	var blockerOverlay *contract.BlockerOverlay

	if latestEv != nil && latestEv.Cogito != nil && latestEv.Cogito.HasBlocker() {
		blockerPresent = true
		blockerKind = latestEv.Cogito.Blocker
		blockerReason = mapPureBlockerToReason(blockerKind, latestEv.Cogito.BlockerReason)
		blockerOverlay = latestEv.Cogito.ToBlockerOverlay(blockerReason, cov.ScopedCoverageGap, cov.EventCoverageKnown)
		missingFactRef = latestEv.Cogito.MissingFactRef
	}
	if !blockerPresent && len(demand.Frontier.ActiveLeases) == 0 && len(demand.Frontier.ReadyTasks) == 0 &&
		len(demand.Frontier.EligibleReviews) == 0 && len(demand.Frontier.BlockedTasks) > 0 {
		bt := demand.Frontier.BlockedTasks[0]
		if bt.Blocker.Valid() && bt.Blocker != contract.BlockerNone {
			blockerPresent = true
			blockerKind = bt.Blocker
			blockerReason = mapPureBlockerToReason(bt.Blocker, bt.Reason)
			blockerOverlay = &contract.BlockerOverlay{
				Blocker:            blockerKind,
				Reason:             blockerReason,
				ScopedCoverageGap:  cov.ScopedCoverageGap,
				EventCoverageKnown: cov.EventCoverageKnown,
			}
		}
	}

	stallThresh := 3
	if prior.HasStallThreshold && prior.StallTurnThreshold > 0 {
		stallThresh = prior.StallTurnThreshold
	}
	failedOrInterrupted := demand.TriggerPhase == contract.PhaseFailed || demand.TriggerPhase == contract.PhaseInterrupted
	stalledChatter := false
	if prior.Present && prior.TurnsSinceProgress >= stallThresh && !hasVerified {
		stalledChatter = true
	}
	if latestEv != nil && !hasVerified && latestEv.Progress.Retries >= stallThresh {
		stalledChatter = true
	}

	scopedDec, err := contract.EvaluateScopedProgressStatus(contract.DeliberationPolicyScopedProgressStatusInput{
		IsNonTurnTrigger:                cov.IsNonTurnTrigger,
		EventCoverageKnown:              cov.EventCoverageKnown,
		ScopedCoverageGap:               cov.ScopedCoverageGap,
		GlobalCoverageGap:               cov.GlobalCoverageGap,
		ProposedSpeculativeOrSettlement: proposedSpecOrSettle,
		HasVerifiedProgress:             hasVerified,
		BlockerPresent:                  blockerPresent,
		FailedOrInterrupted:             failedOrInterrupted,
		StalledChatter:                  stalledChatter,
	})
	if err != nil {
		return contract.DimensionDisposition{
			Dimension:      contract.DimProgress,
			Status:         contract.DispositionUnknown,
			Reason:         contract.ReasonMissingEvidence,
			Summary:        "progress policy unavailable; abstaining from speculative changes",
			BlockerOverlay: blockerOverlay.Clone(),
		}
	}

	gapReason := cov.GapReason
	if !gapReason.Valid() {
		gapReason = contract.ReasonMissingEvidence
	}

	switch scopedDec.Outcome {
	case contract.ScopedProgressUnknownWithBlocker:
		summary := "driver hook coverage gap or missing turn evidence; abstaining from speculative changes"
		if blockerOverlay != nil {
			summary = fmt.Sprintf("driver hook coverage gap with explicit local blocker %s (%s) preserved in overlay; abstaining from speculative changes",
				blockerOverlay.Blocker, blockerOverlay.Reason)
		}
		return contract.DimensionDisposition{
			Dimension:      contract.DimProgress,
			Status:         contract.DispositionUnknown,
			Reason:         gapReason,
			Summary:        summary,
			BlockerOverlay: blockerOverlay.Clone(),
		}
	case contract.ScopedProgressUnknown:
		return contract.DimensionDisposition{
			Dimension: contract.DimProgress,
			Status:    contract.DispositionUnknown,
			Reason:    gapReason,
			Summary:   "driver hook coverage gap or missing turn evidence; abstaining from speculative changes",
		}
	case contract.ScopedProgressBlocked:
		if blockerPresent {
			summary := fmt.Sprintf("progress blocked by %s (%s)", blockerKind, blockerReason)
			if missingFactRef != "" {
				summary = fmt.Sprintf("progress blocked by %s; one missing fact identified", blockerKind)
			}
			return contract.DimensionDisposition{
				Dimension:      contract.DimProgress,
				Status:         contract.DispositionBlocked,
				Reason:         blockerReason,
				Summary:        summary,
				BlockerOverlay: blockerOverlay.Clone(),
			}
		}
		if failedOrInterrupted {
			return contract.DimensionDisposition{
				Dimension: contract.DimProgress,
				Status:    contract.DispositionBlocked,
				Reason:    contract.ReasonUnknownResult,
				Summary:   fmt.Sprintf("turn %s without verified progress; preserving valid ready work", demand.TriggerPhase),
			}
		}
		return contract.DimensionDisposition{
			Dimension: contract.DimProgress,
			Status:    contract.DispositionBlocked,
			Reason:    contract.ReasonMissingEvidence,
			Summary:   "repeated turns or retries without verified progress; messages and heartbeats are not progress",
		}
	default:
		summary := "verified progress active"
		if demand.TriggerPhase == contract.PhaseStartup || demand.TriggerPhase == contract.PhasePreTurn {
			summary = "planning frontier evaluated with no progress blockers"
		} else if demand.TriggerPhase.IsNonTurnTrigger() {
			summary = "non-turn trigger evaluated without spending model turns"
		}
		return contract.DimensionDisposition{
			Dimension: contract.DimProgress,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonOK,
			Summary:   summary,
		}
	}
}

func mapPureBlockerToReason(b contract.BlockerKind, explicit contract.ReasonCode) contract.ReasonCode {
	if explicit.Valid() {
		return explicit
	}
	switch b {
	case contract.BlockerCompute:
		return contract.ReasonWaitingCapacity
	case contract.BlockerEvidence:
		return contract.ReasonMissingEvidence
	case contract.BlockerDependency:
		return contract.ReasonWaitingDependency
	case contract.BlockerPermission:
		return contract.ReasonAuthorityExceeded
	case contract.BlockerInput:
		return contract.ReasonWaitingInput
	case contract.BlockerQuota:
		return contract.ReasonQuotaExhausted
	case contract.BlockerWorkspaceConflict:
		return contract.ReasonWorkspaceConflict
	default:
		return contract.ReasonNoChange
	}
}

func reduceWorkforceView(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var advice AdviceInput
	if err := findNamedPort(inputs, "advice", &advice); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var avail AvailabilityView
	if err := findNamedPort(inputs, "availability", &avail); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var demand DemandInput
	if err := findNamedPort(inputs, "demand", &demand); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var packing PackingView
	if err := findNamedPort(inputs, "packing", &packing); err != nil {
		return kernel.ReducerOutput{}, err
	}

	var memAbstained bool
	var memReason contract.ReasonCode
	if advice.HasMemoryPin && advice.MemoryPin != nil {
		memAbstained, memReason = advice.MemoryPin.ShouldAbstain(time.Unix(0, advice.EvaluatedAtUnixNs).UTC())
	} else {
		memAbstained = true
		memReason = contract.ReasonMissingEvidence
	}

	snapTag := sanitizeSnapToken(demand.SnapshotID)
	var view WorkforceView

	if advice.Arbitrator.Present && !advice.Arbitrator.Errored && advice.Arbitrator.Plan != nil {
		view = buildArbitratorSuccessWorkforceView(demand, packing, avail, *advice.Arbitrator.Plan, snapTag)
	} else {
		mode := "builtin"
		if advice.Arbitrator.Present && advice.Arbitrator.Errored {
			mode = "fallback"
		}
		view = buildBuiltinWorkforceView(demand, packing, avail, advice, snapTag, mode)
	}
	view.FormatVersion = PayloadFormatVersion
	view.MemoryAbstained = memAbstained
	view.MemoryAbstainReason = memReason

	raw, err := encodeCanonical(view)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}
	return kernel.ReducerOutput{
		Outcome: kernel.OutcomeValue,
		Reason:  "ok",
		Value:   kernel.NewDataValue(SchemaWorkforceV1, raw),
	}, nil
}

func buildArbitratorSuccessWorkforceView(
	demand DemandInput,
	packing PackingView,
	avail AvailabilityView,
	plan contract.WorkforcePlan,
	snapTag string,
) WorkforceView {
	pack := packing.Packing
	pending := packing.Pending
	occupied := packing.Occupied

	var verifyActions []contract.Action
	hasExpand := false
	hasContract := false
	hasYield := false
	hasVerify := false
	hasWakeOrAssign := false
	keptCount := 0

	for _, a := range plan.Actions {
		if err := a.Validate(); err != nil {
			continue
		}
		if avail.PoolBlocked {
			switch a.Kind {
			case contract.ActionExpand, contract.ActionWakeMember, contract.ActionAssignMember, contract.ActionStartVerification:
				continue
			}
		}
		keptCount++
		switch a.Kind {
		case contract.ActionExpand:
			hasExpand = true
		case contract.ActionContract:
			hasContract = true
		case contract.ActionYield:
			hasYield = true
		case contract.ActionStartVerification:
			hasVerify = true
			verifyActions = append(verifyActions, a)
		case contract.ActionWakeMember, contract.ActionAssignMember:
			hasWakeOrAssign = true
		}
	}

	if keptCount == 0 {
		if plan.DrainExcessCount > 0 {
			hasContract = true
		} else if !avail.PoolBlocked {
			wakeCnt := len(plan.WakeParkedMembers) + len(plan.ReuseIdleMembers)
			if plan.SpawnMissingReviewers > 0 {
				verifyActions = append(verifyActions, contract.Action{
					ActionID:      "collective-verify-" + snapTag,
					Kind:          contract.ActionStartVerification,
					Dimension:     contract.DimVerification,
					Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
					AuthorityMode: contract.AuthorityAutoApply,
					Preconditions: contract.ActionPreconditions{
						ExpectedWorkforceRev: demand.WorkforceRev,
						ExpectedDemandRev:    demand.DemandRev,
						ExpectedPoolRev:      avail.PoolRev,
					},
					Reason: contract.ReasonOK,
					Params: contract.ActionParams{
						SpawnBatchCount: plan.SpawnMissingReviewers,
						ProfileID:       pack.PrimaryReviewProfile,
					},
				})
				hasVerify = true
			}
			if wakeCnt > 0 || plan.SpawnMissingWorkers > 0 {
				hasWakeOrAssign = wakeCnt > 0
				hasExpand = true
			}
		}
	}

	contracting := hasContract || plan.DrainExcessCount > 0
	if !hasVerify && !contracting && !avail.PoolBlocked && len(pack.FittingReviews) > 0 && plan.SpawnMissingReviewers == 0 {
		reviewNames := make([]string, len(pack.FittingReviews))
		for i, rv := range pack.FittingReviews {
			reviewNames[i] = rv.TaskName
		}
		verifyActions = append(verifyActions, contract.Action{
			ActionID:      "collective-verify-" + snapTag,
			Kind:          contract.ActionStartVerification,
			Dimension:     contract.DimVerification,
			Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: contract.ActionPreconditions{
				ExpectedWorkforceRev: demand.WorkforceRev,
				ExpectedDemandRev:    demand.DemandRev,
				ExpectedPoolRev:      avail.PoolRev,
			},
			Reason: contract.ReasonOK,
			Params: contract.ActionParams{
				SpawnBatchCount: len(pack.FittingReviews),
				ReviewTaskNames: reviewNames,
				ProfileID:       pack.PrimaryReviewProfile,
			},
		})
		hasVerify = true
	}

	targetActive := plan.TargetActive
	if targetActive < 0 || (avail.PoolBlocked && !contracting) {
		targetActive = occupied
	}

	var wfDisp contract.DimensionDisposition
	var dir string
	switch {
	case contracting:
		excess := max(0, occupied-targetActive)
		if excess == 0 {
			excess = plan.DrainExcessCount
		}
		cancelPending := min(pending, excess)
		drainRunning := max(0, excess-cancelPending)
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("contract target from %d to %d: cancel %d pending starts and drain %d running", occupied, targetActive, cancelPending, drainRunning),
		}
		dir = "contract"
	case avail.PoolBlocked && (len(demand.Frontier.ReadyTasks) > 0 || len(demand.Frontier.EligibleReviews) > 0):
		wfDisp = contract.DimensionDisposition{
			Dimension:         contract.DimWorkforce,
			Status:            contract.DispositionBlocked,
			Reason:            avail.ResLimitingReason,
			LimitingDimension: avail.ResLimitingDim,
			Summary:           fmt.Sprintf("workforce expansion blocked by %s", avail.ResLimitingDim),
		}
	case hasExpand || hasWakeOrAssign || plan.SpawnMissingWorkers > 0 || plan.SpawnMissingReviewers > 0:
		reason := contract.ReasonOK
		if avail.ResLimitingDim != "" && pack.TotalDeferred() > 0 {
			reason = avail.ResLimitingReason
		}
		wfDisp = contract.DimensionDisposition{
			Dimension:         contract.DimWorkforce,
			Status:            contract.DispositionAct,
			Reason:            reason,
			LimitingDimension: avail.ResLimitingDim,
			Summary:           fmt.Sprintf("workforce target %d via arbitrator plan", targetActive),
		}
		dir = "expand"
	case hasYield:
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "voluntarily yield refill opportunity",
		}
		dir = "yield"
	case demand.Frontier.SerialFrontier && len(demand.Frontier.ReadyTasks) == 0 && len(demand.Frontier.EligibleReviews) == 0:
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonSerialFrontier,
			Summary:   fmt.Sprintf("stay at %d; serial frontier cannot use additional members", occupied),
		}
	default:
		reason := contract.ReasonNoChange
		if len(demand.Frontier.ReadyTasks) == 0 && len(demand.Frontier.EligibleReviews) == 0 {
			reason = contract.ReasonNoReadyWork
		}
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    reason,
			Summary:   "workforce aligned",
		}
	}

	preVerify := contract.DimensionDisposition{
		Dimension: contract.DimVerification,
		Status:    contract.DispositionKeep,
		Reason:    contract.ReasonNoChange,
		Summary:   "pre-finalization review check pending",
	}

	return WorkforceView{
		ArbitratorMode:         "success",
		Contracting:            contracting,
		StartedVerify:          hasVerify,
		ExpandingWorkers:       hasExpand,
		TargetActive:           targetActive,
		Direction:              dir,
		UnusedSlotsExplanation: plan.UnusedSlotsExplanation,
		WorkforceDisp:          wfDisp,
		PreFinalVerifyDisp:     preVerify,
		CandidateVerifyActions: cloneActions(verifyActions),
	}
}

func clampUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func buildBuiltinWorkforceView(
	demand DemandInput,
	packing PackingView,
	avail AvailabilityView,
	advice AdviceInput,
	snapTag, mode string,
) WorkforceView {
	pack := packing.Packing
	occupied := packing.Occupied

	hasReady := len(demand.Frontier.ReadyTasks) > 0 && pack.EligibleDemandCount > 0
	hasReviews := len(demand.Frontier.EligibleReviews) > 0 && pack.EligibleDemandCount > 0
	hasOpenings := pack.EffectiveOpenings > 0
	hasFit := pack.TotalFitting() > 0
	overTarget := packing.Contracting
	yieldPreferred := advice.HasInferenceAdvice && !advice.Fallback && advice.Advice != nil && advice.Advice.PreferYield && !hasReady && !hasReviews

	wfMode, _ := shadowf5.TryWorkforceMode(
		demand.Frontier.SerialFrontier,
		avail.PoolBlocked,
		hasReady,
		hasReviews,
		hasOpenings,
		hasFit,
		overTarget,
		yieldPreferred,
	)

	var verifyActions []contract.Action
	targetActive := occupied
	startedVerify := false
	expandingWorkers := false
	var dir string
	wfDisp := contract.DimensionDisposition{
		Dimension: contract.DimWorkforce,
		Status:    contract.DispositionKeep,
		Reason:    contract.ReasonNoChange,
		Summary:   "workforce aligned",
	}

	switch wfMode {
	case "expand":
		newReviews := len(pack.FittingReviews)
		newWorkers := len(pack.FittingTasks)
		totalNew := newReviews + newWorkers
		targetActive = occupied + totalNew
		if newReviews > 0 {
			reviewNames := make([]string, newReviews)
			for i, rv := range pack.FittingReviews {
				reviewNames[i] = rv.TaskName
			}
			verifyActions = append(verifyActions, contract.Action{
				ActionID:      "collective-verify-" + snapTag,
				Kind:          contract.ActionStartVerification,
				Dimension:     contract.DimVerification,
				Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
				AuthorityMode: contract.AuthorityAutoApply,
				Preconditions: contract.ActionPreconditions{
					ExpectedWorkforceRev: demand.WorkforceRev,
					ExpectedDemandRev:    demand.DemandRev,
					ExpectedPoolRev:      avail.PoolRev,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{
					SpawnBatchCount: newReviews,
					ReviewTaskNames: reviewNames,
					ProfileID:       pack.PrimaryReviewProfile,
				},
			})
			startedVerify = true
		}
		expandingWorkers = newWorkers > 0
		dir = "expand"
		wfDisp.Status = contract.DispositionAct
		wfDisp.Reason = contract.ReasonOK
		wfDisp.Summary = fmt.Sprintf("builtin expand to %d", targetActive)
	case "contract":
		targetActive = demand.Workforce.Desired
		dir = "contract"
		wfDisp.Status = contract.DispositionAct
		wfDisp.Reason = contract.ReasonOK
		wfDisp.Summary = fmt.Sprintf("contract target to %d", targetActive)
	case "blocked":
		wfDisp.Status = contract.DispositionBlocked
		wfDisp.Reason = avail.ResLimitingReason
		if !wfDisp.Reason.Valid() || wfDisp.Reason == contract.ReasonOK {
			wfDisp.Reason = contract.ReasonWaitingCapacity
		}
		wfDisp.LimitingDimension = avail.ResLimitingDim
		wfDisp.Summary = "workforce expansion blocked"
	case "serial_restraint":
		wfDisp.Reason = contract.ReasonSerialFrontier
		wfDisp.Summary = "serial frontier restraint"
	}

	return WorkforceView{
		ArbitratorMode:         mode,
		Contracting:            overTarget,
		StartedVerify:          startedVerify,
		ExpandingWorkers:       expandingWorkers,
		TargetActive:           targetActive,
		Direction:              dir,
		WorkforceDisp:          wfDisp,
		PreFinalVerifyDisp:     contract.DimensionDisposition{Dimension: contract.DimVerification, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "pre-finalization"},
		CandidateVerifyActions: verifyActions,
	}
}

func reduceReviewEligibilityView(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var auth AuthorityInput
	if err := findNamedPort(inputs, "authority", &auth); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var avail AvailabilityView
	if err := findNamedPort(inputs, "availability", &avail); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var demand DemandInput
	if err := findNamedPort(inputs, "demand", &demand); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var packing PackingView
	if err := findNamedPort(inputs, "packing", &packing); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var wf WorkforceView
	if err := findNamedPort(inputs, "workforce", &wf); err != nil {
		return kernel.ReducerOutput{}, err
	}

	withinScope := true
	if auth.WithinScopeSpecified {
		withinScope = auth.WithinScope
	}

	proposed := cloneActions(wf.CandidateVerifyActions)
	staleBlocked, staleReason, staleFiltered, filteredActions := applyStaleReviewChecks(demand, avail.PoolRev, proposed)

	fittingCount := len(packing.Packing.FittingReviews)
	deferredCount := packing.Packing.DeferredReviewCount
	startedVerify := wf.StartedVerify
	if staleBlocked {
		fittingCount = 0
		deferredCount = len(demand.Frontier.EligibleReviews)
		startedVerify = false
		filteredActions = nil
	} else if len(staleFiltered) > 0 {
		staleFitting := 0
		for _, rv := range packing.Packing.FittingReviews {
			if slices.Contains(staleFiltered, rv.TaskName) {
				staleFitting++
			}
		}
		staleDeferred := len(staleFiltered) - staleFitting
		fittingCount = max(0, fittingCount-staleFitting)
		deferredCount = max(0, deferredCount-staleDeferred)
		if startedVerify && len(filteredActions) == 0 {
			startedVerify = false
		}
	}

	eligOut, err := shadowf5.TryEvaluateReviewEligibility(
		int64(len(demand.Frontier.EligibleReviews)),
		int64(fittingCount),
		int64(deferredCount),
		wf.Contracting,
		avail.PoolBlocked || staleBlocked,
		startedVerify,
		clampUTF8(avail.ResLimitingDim, 128),
		clampUTF8(string(avail.ResLimitingReason), 64),
		avail.ResLimitingReason.Valid(),
		clampUTF8(string(auth.ActorRole), 32),
		avail.WithinBudget,
		withinScope,
		string(avail.ProgressDisp.Status),
		int64(len(filteredActions)),
		false,
	)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}

	var verifyDisp contract.DimensionDisposition
	if staleBlocked {
		verifyDisp = contract.DimensionDisposition{
			Dimension:         contract.DimVerification,
			Status:            contract.DispositionBlocked,
			Reason:            staleReason,
			LimitingDimension: "stale_input",
			Summary:           fmt.Sprintf("eligible reviews blocked by %s", staleReason),
		}
	} else {
		verifyDisp = contract.DimensionDisposition{
			Dimension:         contract.DimVerification,
			Status:            contract.DispositionStatus(eligOut.DispStatus),
			Reason:            contract.ReasonCode(eligOut.DispReason),
			LimitingDimension: eligOut.DispLimDim,
			Summary:           formatVerifySummary(eligOut.DispSummaryTag, len(demand.Frontier.EligibleReviews), fittingCount, avail.ResLimitingDim, eligOut.DispReason),
		}
	}

	view := ReviewEligibilityView{
		FormatVersion:           PayloadFormatVersion,
		SwarmID:                 demand.SwarmID,
		SnapshotID:              demand.SnapshotID,
		TriggerEventID:          demand.TriggerEventID,
		ArbitratorMode:          wf.ArbitratorMode,
		VerificationDisposition: verifyDisp,
		ProgressDisposition:     avail.ProgressDisp,
		ProposedActions:         filteredActions,
		StaleFilteredReviews:    staleFiltered,
		StaleBlocked:            staleBlocked,
		StaleReason:             staleReason,
		AuthorityMode:           contract.AuthorityMode(eligOut.AuthorityMode),
		RoleValid:               eligOut.RoleValid,
		DenyAuthority:           eligOut.DenyAuthority,
		DomainUnknownProgress:   eligOut.DomainUnknownProgress,
		EmitsEightDispositions:  eligOut.EmitsEightDispositions,
	}
	raw, err := encodeCanonical(view)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}
	return kernel.ReducerOutput{
		Outcome: kernel.OutcomeValue,
		Reason:  "ok",
		Value:   kernel.NewDataValue(SchemaReviewEligV1, raw),
	}, nil
}

func applyStaleReviewChecks(demand DemandInput, poolRev uint64, actions []contract.Action) (blocked bool, reason contract.ReasonCode, filtered []string, out []contract.Action) {
	if demand.LiveRevisions == nil {
		return false, "", nil, actions
	}
	live := *demand.LiveRevisions
	if live.PlanHead != "" && demand.PlanHead != live.PlanHead {
		return true, contract.ReasonStalePlanHead, nil, nil
	}
	if live.WorkforceRev > 0 && demand.WorkforceRev < live.WorkforceRev {
		return true, contract.ReasonStaleWorkforceRev, nil, nil
	}
	if live.DemandRev > 0 && demand.DemandRev < live.DemandRev {
		return true, contract.ReasonStaleDemandRevision, nil, nil
	}
	if live.PoolRev > 0 && poolRev < live.PoolRev {
		return true, contract.ReasonStalePoolRevision, nil, nil
	}

	staleTasks := make(map[string]struct{})
	for _, rv := range demand.Frontier.EligibleReviews {
		if liveGen, ok := live.TaskGenerations[rv.TaskName]; ok && rv.Generation != liveGen {
			staleTasks[rv.TaskName] = struct{}{}
			filtered = append(filtered, rv.TaskName)
		}
	}
	if len(staleTasks) == 0 {
		return false, "", nil, actions
	}
	slices.Sort(filtered)
	if len(demand.Frontier.EligibleReviews) > 0 && len(staleTasks) >= len(demand.Frontier.EligibleReviews) {
		return true, contract.ReasonStaleLeaseGeneration, filtered, nil
	}

	for _, a := range actions {
		if len(a.Params.ReviewTaskNames) == 0 {
			out = append(out, a)
			continue
		}
		kept := make([]string, 0, len(a.Params.ReviewTaskNames))
		for _, tn := range a.Params.ReviewTaskNames {
			if _, isStale := staleTasks[tn]; !isStale {
				kept = append(kept, tn)
			}
		}
		if len(kept) == 0 {
			continue
		}
		cp := a
		cp.Params.ReviewTaskNames = kept
		if cp.Params.SpawnBatchCount > len(kept) {
			cp.Params.SpawnBatchCount = len(kept)
		}
		out = append(out, cp)
	}
	if len(out) == 0 && len(demand.Frontier.EligibleReviews) > 0 && len(staleTasks) >= len(demand.Frontier.EligibleReviews) {
		return true, contract.ReasonStaleLeaseGeneration, filtered, nil
	}
	return false, "", filtered, out
}

func formatVerifySummary(tag string, eligLen, fitLen int, resLimDim, dispReason string) string {
	switch tag {
	case "none":
		return "no pending reviews"
	case "contracting":
		return "contraction active; deferring new reviewer launches"
	case "start_rev":
		return fmt.Sprintf("start %d eligible independent reviews in parallel without lowering quorum", fitLen)
	case "def_rev":
		dim := resLimDim
		if strings.TrimSpace(dim) == "" {
			dim = dispReason
		}
		return fmt.Sprintf("%d eligible reviews deferred pending capacity (%s)", eligLen, dim)
	default:
		return "eligible reviews already covered by pending starts"
	}
}

func reduceVerificationDecision(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var auth AuthorityInput
	if err := findNamedPort(inputs, "authority", &auth); err != nil {
		return kernel.ReducerOutput{}, err
	}
	var elig ReviewEligibilityView
	if err := findNamedPort(inputs, "review_eligibility", &elig); err != nil {
		return kernel.ReducerOutput{}, err
	}

	if elig.DenyAuthority || !elig.RoleValid {
		return kernel.ReducerOutput{
			Outcome: kernel.OutcomeDeny,
			Reason:  "authority_exceeded",
		}, nil
	}

	dec := VerificationDecision{
		FormatVersion:           PayloadFormatVersion,
		SwarmID:                 elig.SwarmID,
		SnapshotID:              elig.SnapshotID,
		TriggerEventID:          elig.TriggerEventID,
		ArbitratorMode:          elig.ArbitratorMode,
		VerificationDisposition: elig.VerificationDisposition,
		ProgressDisposition:     elig.ProgressDisposition,
		ProposedActions:         cloneActions(elig.ProposedActions),
		StaleFilteredReviews:    slices.Clone(elig.StaleFilteredReviews),
		StaleBlocked:            elig.StaleBlocked,
		StaleReason:             elig.StaleReason,
		AuthorityMode:           elig.AuthorityMode,
		DomainUnknownProgress:   elig.DomainUnknownProgress,
		EmitsEightDispositions:  elig.EmitsEightDispositions,
	}
	raw, err := encodeCanonical(dec)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}

	var slots []kernel.SlotProposal
	if len(dec.ProposedActions) > 0 && !dec.StaleBlocked {
		slotPayload := VerificationSlotPayload{
			FormatVersion:   PayloadFormatVersion,
			SwarmID:         dec.SwarmID,
			SnapshotID:      dec.SnapshotID,
			TriggerEventID:  dec.TriggerEventID,
			AuthorityMode:   dec.AuthorityMode,
			ProposedActions: cloneActions(dec.ProposedActions),
		}
		slotBytes, err := encodeCanonical(slotPayload)
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		slots = []kernel.SlotProposal{
			{
				Name:    SlotStartVerification,
				Payload: kernel.NewDataValue(SchemaVerifyActionV1, slotBytes),
				Cost:    1,
			},
		}
	}

	return kernel.ReducerOutput{
		Outcome: kernel.OutcomeValue,
		Reason:  "ok",
		Value:   kernel.NewDataValue(SchemaVerifyDecisionV1, raw),
		Slots:   slots,
	}, nil
}

func sanitizeSnapToken(s string) string {
	var b strings.Builder
	for i := 0; i < len(s) && b.Len() < 48; i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		}
	}
	if b.Len() == 0 {
		return "snap"
	}
	return b.String()
}
