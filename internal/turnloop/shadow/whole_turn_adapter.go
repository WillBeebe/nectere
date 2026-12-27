package shadow

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow/internal/wholeturnf5"
)

// WholeTurnConfig configures the read-only N02 Mater v0.5.0 four-stage shadow
// evaluator. Neither WholeTurnConfig nor WholeTurnEvaluator holds callbacks,
// writes durable state, acquires effect slots, or invokes external models.
type WholeTurnConfig struct {
	Scope                   mater.Scope
	Limits                  graph.Limits
	ActorRole               contract.MemberRole
	WithinScope             *bool
	CapabilityRev           uint64
	PolicyVersion           string
	DisableCoalescing       bool
	DisableDamping          bool
	BudgetTightPct          int
	QuotaTightPct           int
	StarvationWaitThreshold time.Duration
	StallTurnThreshold      int
	MaxActions              int
}

// WholeTurnInputOptions supplies clone-isolated inputs and frozen external
// outcomes for one whole-turn shadow pass.
type WholeTurnInputOptions struct {
	Trigger               string
	TriggerBindingDigest  string
	ReadOnlyRebuild       bool
	PriorSources          []kernel.SourceEntry
	CachedValues          []kernel.CachedValue
	Changed               []string
	SourceOverrides       map[string]SourceOverride
	EvaluatedAt           time.Time
	PolicyVersion         string
	ExpectedPolicyPin     string
	ExpectedCollectiveSHA string
	SnapshotDigest        string
	ActorRole             contract.MemberRole
	KeepEmptyActorRole    bool
	WithinScope           *bool
	IndexAttached         bool
	EvalContext           *collective.EvalContextSnapshot
	PriorCache            *collective.IndexCacheSnapshot
	ArbitratorOutcome     *ArbitratorOutcome
	InferenceAdvice       *collective.InferenceAdvice
	Fallback              bool
	FallbackReason        contract.ReasonCode
	HasCandidateSplits    bool
	HasCandidateMerges    bool
	ProbeHasSplits        *bool
	ProbeHasMerges        *bool
	Splits                []FrozenSplitCandidate
	Merges                []FrozenMergeCandidate
	DisableCoalescing     *bool
	DisableDamping        *bool
	AutoMonotonicRevs     bool
}

// WholeTurnPassMetrics reports deterministic node-evaluation and source-support
// change counts for one whole-turn pass.
type WholeTurnPassMetrics struct {
	CacheMode          string                `json:"cache_mode"` // cold | incremental | coalesced | idle | rebuild
	EvaluatedNodes     int64                 `json:"evaluated_nodes"`
	EvaluatedViews     int64                 `json:"evaluated_views"`
	EvaluatedDecisions int64                 `json:"evaluated_decisions"`
	PropagatedNodes    int                   `json:"propagated_nodes"`
	CachedViewHits     int                   `json:"cached_view_hits"`
	SourceChangeCount  int                   `json:"source_change_count"`
	SupportChangeCount int                   `json:"support_change_count"`
	ChangedSources     []string              `json:"changed_sources,omitempty"`
	DirtyNodes         []string              `json:"dirty_nodes,omitempty"`
	AffectedNodes      []string              `json:"affected_nodes,omitempty"`
	PerNode            WholeTurnCallSnapshot `json:"per_node"`
}

// WholeTurnResult captures the complete, clone-isolated, zero-slot outcome of
// one N02 four-stage whole-turn shadow pass.
type WholeTurnResult struct {
	Inputs          kernel.Input
	Sources         []kernel.SourceEntry
	PreparedVersion string
	ProposalVersion string
	ReadOnlyRebuild bool
	IdleReconcile   bool
	Views           []kernel.ViewDelta
	Decisions       []kernel.DecisionRecord
	Trace           []kernel.TraceEntry
	Slots           []kernel.RequestedSlot
	DecisionRecord  *kernel.DecisionRecord
	Decision        *WholeTurnDecision
	ReadContext     *WTReadContextView
	Metrics         WholeTurnPassMetrics
}

// WholeTurnEvaluator compiles and binds the bounded four-stage N02 Mater graph
// once and executes strictly pure, side-effect-free, zero-slot shadow passes.
type WholeTurnEvaluator struct {
	cfg         WholeTurnConfig
	plan        *graph.Plan
	profile     kernel.Profile
	program     *kernel.Program
	evalMu      sync.Mutex
	rawCounters *WholeTurnCallCounters
	counters    *WholeTurnCallCounters
}

// NewWholeTurnEvaluator constructs a WholeTurnEvaluator using
// DefaultWholeTurnProfileSpec (empty AllowedSlotPairs, MaxProposedSlots=0).
func NewWholeTurnEvaluator(cfg WholeTurnConfig) (*WholeTurnEvaluator, error) {
	norm := normalizeWholeTurnConfig(cfg)
	return NewWholeTurnEvaluatorWithProfile(norm, DefaultWholeTurnProfileSpec(norm.Scope))
}

// NewWholeTurnEvaluatorWithProfile constructs a WholeTurnEvaluator against an
// explicit kernel.ProfileSpec and rejects cross-scope profiles or profiles that
// permit proposing effect slots.
func NewWholeTurnEvaluatorWithProfile(cfg WholeTurnConfig, profSpec kernel.ProfileSpec) (*WholeTurnEvaluator, error) {
	norm := normalizeWholeTurnConfig(cfg)
	if err := norm.Scope.Validate(); err != nil {
		return nil, fmt.Errorf("shadow: whole-turn scope: %w", err)
	}
	if profSpec.Manifest.Scope != norm.Scope {
		return nil, fmt.Errorf("shadow: whole-turn profile scope %+v does not match config scope %+v: %w",
			profSpec.Manifest.Scope, norm.Scope, kernel.ErrInvalidProfile)
	}
	if profSpec.AllowedSlotPairs == nil || len(profSpec.AllowedSlotPairs) != 0 || profSpec.PassLimits.MaxProposedSlots != 0 {
		return nil, fmt.Errorf("shadow: whole-turn profile must forbid effect slots (got pairs=%v max_proposed_slots=%d): %w",
			profSpec.AllowedSlotPairs, profSpec.PassLimits.MaxProposedSlots, kernel.ErrInvalidProfile)
	}
	plan, err := graph.Compile(BuildWholeTurnSpec(), norm.Limits)
	if err != nil {
		return nil, fmt.Errorf("shadow: compile whole-turn graph: %w", err)
	}
	prof, err := kernel.NewProfile(profSpec)
	if err != nil {
		return nil, fmt.Errorf("shadow: whole-turn profile: %w", err)
	}
	rawCounters := &WholeTurnCallCounters{}
	counters := &WholeTurnCallCounters{}
	prog, err := kernel.Bind(plan, prof, buildWholeTurnBindings(rawCounters))
	if err != nil {
		return nil, fmt.Errorf("shadow: bind whole-turn program: %w", err)
	}
	return &WholeTurnEvaluator{
		cfg:         norm,
		plan:        plan,
		profile:     prof,
		program:     prog,
		rawCounters: rawCounters,
		counters:    counters,
	}, nil
}

func normalizeWholeTurnConfig(cfg WholeTurnConfig) WholeTurnConfig {
	if cfg.Scope == (mater.Scope{}) {
		cfg.Scope = DefaultWholeTurnScope()
	}
	if cfg.Limits == (graph.Limits{}) {
		cfg.Limits = DefaultWholeTurnLimits()
	}
	if cfg.ActorRole == "" {
		cfg.ActorRole = contract.RoleCoordinator
	}
	if cfg.WithinScope != nil {
		v := *cfg.WithinScope
		cfg.WithinScope = &v
	}
	if strings.TrimSpace(cfg.PolicyVersion) == "" {
		cfg.PolicyVersion = collective.DefaultDeterministicPolicyVersion
	}
	if cfg.BudgetTightPct <= 0 {
		cfg.BudgetTightPct = 20
	}
	if cfg.QuotaTightPct <= 0 {
		cfg.QuotaTightPct = 20
	}
	if cfg.StarvationWaitThreshold <= 0 {
		cfg.StarvationWaitThreshold = 60 * time.Second
	}
	if cfg.StallTurnThreshold <= 0 {
		cfg.StallTurnThreshold = 3
	}
	if cfg.MaxActions <= 0 {
		cfg.MaxActions = DefaultWholeTurnMaxActions
	}
	return cfg
}

// Plan returns the immutable compiled four-stage Mater graph plan.
func (e *WholeTurnEvaluator) Plan() *graph.Plan { return e.plan }

// Profile returns the immutable bound Mater kernel profile.
func (e *WholeTurnEvaluator) Profile() kernel.Profile { return e.profile }

// Counters returns cumulative per-reducer execution counters.
func (e *WholeTurnEvaluator) Counters() *WholeTurnCallCounters { return e.counters }

// BuildWholeTurnInputs constructs clone-isolated, canonical versioned kernel
// inputs from snap and opts without mutating any caller state.
func (e *WholeTurnEvaluator) BuildWholeTurnInputs(snap contract.DecisionSnapshot, opts WholeTurnInputOptions) (kernel.Input, error) {
	clonedSnap := snap.Clone()

	role := e.cfg.ActorRole
	if opts.KeepEmptyActorRole || opts.ActorRole != "" {
		role = opts.ActorRole
	}

	var withinScopePtr *bool
	if opts.WithinScope != nil {
		v := *opts.WithinScope
		withinScopePtr = &v
	} else if e.cfg.WithinScope != nil {
		v := *e.cfg.WithinScope
		withinScopePtr = &v
	}

	snapDigest := strings.TrimSpace(opts.SnapshotDigest)
	if snapDigest == "" {
		if d, err := clonedSnap.CanonicalDigest(); err == nil {
			snapDigest = d
		}
	}

	demand := WTDemandInput{
		FormatVersion:         WholeTurnFormatVersion,
		SchemaVersion:         clonedSnap.SchemaVersion,
		VocabularyVersion:     clonedSnap.VocabularyVersion,
		VocabularyDigest:      clonedSnap.VocabularyDigest,
		SnapshotID:            clonedSnap.SnapshotID,
		SnapshotDigest:        snapDigest,
		TriggerEventID:        clonedSnap.TriggerEventID,
		TriggerPhase:          clonedSnap.TriggerPhase,
		ObservedAt:            clonedSnap.ObservedAt,
		BootID:                clonedSnap.BootID,
		BootElapsedNs:         int64(clonedSnap.BootElapsed),
		SwarmID:               clonedSnap.SwarmID,
		RootSwarmID:           clonedSnap.RootSwarmID,
		PlanHead:              clonedSnap.PlanHead,
		SnapshotPolicyVersion: clonedSnap.PolicyVersion,
		ModelVersion:          clonedSnap.ModelVersion,
		WorkforceRev:          clonedSnap.WorkforceRev,
		DemandRev:             clonedSnap.DemandRev,
		CapabilityRev:         clonedSnap.CapabilityRev,
		QuotaRev:              clonedSnap.QuotaRev,
		TrustedSource:         clonedSnap.TrustedSource,
		Workforce:             clonedSnap.Workforce,
		Frontier:              clonedSnap.Frontier,
		TaskGenerations:       maps.Clone(clonedSnap.TaskGenerations),
		DriverCoverage:        slices.Clone(clonedSnap.DriverCoverage),
	}

	resources := WTResourcesInput{
		FormatVersion: WholeTurnFormatVersion,
		PoolRev:       clonedSnap.PoolRev,
		Pool:          clonedSnap.Pool,
	}

	quotaConfigured := clonedSnap.QuotaRev > 0 ||
		clonedSnap.Quota.QuotaRev > 0 ||
		clonedSnap.Quota.BudgetRemainingPct > 0 ||
		clonedSnap.Quota.QuotaRemainingPct > 0
	quota := WTQuotaInput{
		FormatVersion:  WholeTurnFormatVersion,
		Configured:     quotaConfigured,
		SnapQuotaRev:   clonedSnap.QuotaRev,
		Quota:          cloneQuotaSnapshot(clonedSnap.Quota),
		BudgetTightPct: e.cfg.BudgetTightPct,
		QuotaTightPct:  e.cfg.QuotaTightPct,
	}

	auth := WTAuthorityInput{
		FormatVersion:        WholeTurnFormatVersion,
		ActorRole:            role,
		WithinScopeSpecified: withinScopePtr != nil,
		WithinScope:          withinScopePtr != nil && *withinScopePtr,
		CapabilityRev:        max(e.cfg.CapabilityRev, clonedSnap.CapabilityRev),
	}

	var advCopy *collective.InferenceAdvice
	policyVerOverride := ""
	if opts.InferenceAdvice != nil {
		cp := *opts.InferenceAdvice
		policyVerOverride = cp.PolicyVersionOverride
		advCopy = &cp
	}
	advice := WTAdviceInput{
		FormatVersion:         WholeTurnFormatVersion,
		HasMemoryPin:          clonedSnap.MemoryPin != nil,
		MemoryPin:             cloneMemoriaPin(clonedSnap.MemoryPin),
		HasInferenceAdvice:    advCopy != nil,
		Advice:                advCopy,
		PolicyVersionOverride: policyVerOverride,
		Fallback:              opts.Fallback,
		FallbackReason:        opts.FallbackReason,
		Arbitrator:            cloneArbitratorOutcome(opts.ArbitratorOutcome),
	}

	priorCtx := WTPriorContextInput{
		FormatVersion: WholeTurnFormatVersion,
		IndexAttached: opts.IndexAttached || opts.EvalContext != nil,
	}
	if opts.EvalContext != nil {
		ec := opts.EvalContext
		priorCtx.Present = ec.Present
		priorCtx.IndexEpoch = ec.IndexEpoch
		priorCtx.TurnsSinceProgress = ec.TurnsSinceProgress
		priorCtx.MissingEvents = ec.MissingEvents
		priorCtx.OwnerConflictCount = ec.OwnerConflictCount
		priorCtx.PriorZeroClaimOnHead = ec.PriorZeroClaimOnHead
		priorCtx.LastDirection = ec.LastDirection
		priorCtx.LastMaterial = ec.LastMaterial
		priorCtx.LatestEvent = cloneTurnEvent(ec.LatestEvent)
	}

	var priorCache WTPriorCacheInput
	if opts.PriorCache != nil {
		priorCache = clonePriorCacheInput(*opts.PriorCache)
	} else {
		priorCache = WTPriorCacheInput{FormatVersion: WholeTurnFormatVersion}
	}

	graphCands := WTGraphCandidatesInput{
		FormatVersion:      WholeTurnFormatVersion,
		HasCandidateSplits: opts.HasCandidateSplits || len(opts.Splits) > 0,
		HasCandidateMerges: opts.HasCandidateMerges || len(opts.Merges) > 0,
		Splits:             cloneFrozenSplits(opts.Splits),
		Merges:             cloneFrozenMerges(opts.Merges),
	}
	if opts.ProbeHasSplits != nil {
		v := *opts.ProbeHasSplits
		graphCands.ProbeHasSplits = &v
	}
	if opts.ProbeHasMerges != nil {
		v := *opts.ProbeHasMerges
		graphCands.ProbeHasMerges = &v
	}

	policyVer := e.cfg.PolicyVersion
	if strings.TrimSpace(opts.PolicyVersion) != "" {
		policyVer = strings.TrimSpace(opts.PolicyVersion)
	}
	expectedPin := opts.ExpectedPolicyPin
	if expectedPin == "" {
		expectedPin = WholeTurnPolicyPin()
	}
	expectedCollective := opts.ExpectedCollectiveSHA
	if expectedCollective == "" {
		expectedCollective = collective.PolicySourceSHA256()
	}
	disableCoalescing := e.cfg.DisableCoalescing
	if opts.DisableCoalescing != nil {
		disableCoalescing = *opts.DisableCoalescing
	}
	disableDamping := e.cfg.DisableDamping
	if opts.DisableDamping != nil {
		disableDamping = *opts.DisableDamping
	}
	evalCfg := WTEvalConfigInput{
		FormatVersion:             WholeTurnFormatVersion,
		PolicyVersion:             policyVer,
		ExpectedPolicyPin:         expectedPin,
		ExpectedCollectiveSHA:     expectedCollective,
		DisableCoalescing:         disableCoalescing,
		DisableDamping:            disableDamping,
		StarvationWaitThresholdNs: int64(e.cfg.StarvationWaitThreshold),
		StallTurnThreshold:        e.cfg.StallTurnThreshold,
		MaxActions:                e.cfg.MaxActions,
	}

	clk := WTClockInput{
		FormatVersion: WholeTurnFormatVersion,
		HasClock:      !opts.EvaluatedAt.IsZero(),
		EvaluatedAt:   opts.EvaluatedAt,
	}

	prior := cloneSourceEntries(opts.PriorSources)
	priorByID := make(map[string]kernel.SourceEntry, len(prior))
	for _, p := range prior {
		priorByID[p.ID] = p
	}

	type nodeDef struct {
		id      string
		schema  string
		rev     uint64
		lineage string
		payload any
	}
	defs := []nodeDef{
		{WTNodeDemand, WTSchemaDemandV1, nonZeroRev(clonedSnap.DemandRev, clonedSnap.WorkforceRev), defaultLineage("", "wt.demand", clonedSnap.SwarmID), demand},
		{WTNodeResources, WTSchemaResourcesV1, nonZeroRev(clonedSnap.PoolRev, 1), defaultLineage("", "wt.resources", clonedSnap.SwarmID), resources},
		{WTNodeQuota, WTSchemaQuotaV1, nonZeroRev(clonedSnap.QuotaRev, clonedSnap.Quota.QuotaRev), defaultLineage("", "wt.quota", clonedSnap.SwarmID), quota},
		{WTNodeAuthority, WTSchemaAuthorityV1, nonZeroRev(auth.CapabilityRev, 1), defaultLineage("", "wt.authority", clonedSnap.SwarmID), auth},
		{WTNodeAdvice, WTSchemaAdviceV1, nonZeroRev(clonedSnap.DemandRev, clonedSnap.WorkforceRev, clonedSnap.PoolRev), defaultLineage("", "wt.advice", clonedSnap.SwarmID), advice},
		{WTNodePriorContext, WTSchemaPriorContextV1, nonZeroRev(priorCtx.IndexEpoch, 1), defaultLineage("", "wt.prior_context", clonedSnap.SwarmID), priorCtx},
		{WTNodePriorCache, WTSchemaPriorCacheV1, 1, defaultLineage("", "wt.prior_cache", clonedSnap.SwarmID), priorCache},
		{WTNodeGraphCandidates, WTSchemaGraphCandidatesV1, nonZeroRev(clonedSnap.DemandRev, 1), defaultLineage("", "wt.graph_candidates", clonedSnap.SwarmID), graphCands},
		{WTNodeEvalConfig, WTSchemaEvalConfigV1, 1, defaultLineage("", "wt.eval_config", clonedSnap.SwarmID), evalCfg},
		{WTNodeClock, WTSchemaClockV1, 1, defaultLineage("", "wt.clock", clonedSnap.SwarmID), clk},
	}

	sources := make([]kernel.SourceEntry, 0, len(defs))
	for _, def := range defs {
		raw, err := encodeCanonical(def.payload)
		if err != nil {
			return kernel.Input{}, fmt.Errorf("shadow: encode %s: %w", def.id, err)
		}
		digest := kernel.ContentDigest(raw)
		status := kernel.SourceValid
		rev := def.rev
		lineage := def.lineage

		ov, hasOv := opts.SourceOverrides[def.id]
		if opts.AutoMonotonicRevs && !hasOv {
			if prev, ok := priorByID[def.id]; ok {
				if prev.Status == kernel.SourceValid && prev.ContentDigest == digest && bytes.Equal(prev.Bytes, raw) {
					rev = prev.Revision
				} else if rev <= prev.Revision {
					rev = prev.Revision + 1
				}
			}
		}
		if hasOv {
			if ov.Status != "" {
				status = ov.Status
			}
			if ov.HasRevision {
				rev = ov.Revision
			}
			if ov.LineageDigest != "" {
				lineage = ov.LineageDigest
			}
			if ov.OverrideBytes {
				raw = slices.Clone(ov.Bytes)
				digest = kernel.ContentDigest(raw)
			}
		}
		entry := kernel.SourceEntry{
			ID:            def.id,
			Revision:      rev,
			LineageDigest: lineage,
			Schema:        def.schema,
			Status:        status,
		}
		if status == kernel.SourceValid {
			entry.Bytes = raw
			entry.ContentDigest = digest
		}
		sources = append(sources, entry)
	}

	changed := slices.Clone(opts.Changed)
	if changed == nil {
		if len(prior) > 0 {
			changed = diffChangedSourceIDs(prior, sources)
		} else if !opts.ReadOnlyRebuild {
			changed = slices.Clone(wtInputNodeOrder)
		}
	}

	trigger := strings.TrimSpace(opts.Trigger)
	if trigger == "" {
		trigger = strings.TrimSpace(clonedSnap.SnapshotID)
	}
	if trigger == "" {
		trigger = strings.TrimSpace(clonedSnap.TriggerEventID)
	}
	if trigger == "" {
		trigger = "wt-shadow"
	}

	trigBinding := strings.TrimSpace(opts.TriggerBindingDigest)
	if trigBinding == "" {
		rawDigest := ""
		if dEntry, ok := findSourceEntry(sources, WTNodeDemand); ok {
			rawDigest = dEntry.ContentDigest
		}
		trigBinding = mater.TupleDigest(
			"turnloop.whole_turn.trigger-binding/v1",
			e.cfg.Scope.Tenant,
			e.cfg.Scope.Application,
			e.cfg.Scope.Subject,
			trigger,
			rawDigest,
		)
	}

	return kernel.Input{
		Trigger:              trigger,
		TriggerBindingDigest: trigBinding,
		Sources:              sources,
		PriorSources:         prior,
		Changed:              changed,
		CachedValues:         cloneCachedValues(opts.CachedValues),
		ReadOnlyRebuild:      opts.ReadOnlyRebuild,
	}, nil
}

// EvaluateWholeTurn executes one clone-isolated, side-effect-free whole-turn
// pass against snap and opts.
func (e *WholeTurnEvaluator) EvaluateWholeTurn(snap contract.DecisionSnapshot, opts WholeTurnInputOptions) (WholeTurnResult, error) {
	in, err := e.BuildWholeTurnInputs(snap, opts)
	if err != nil {
		return WholeTurnResult{}, err
	}
	return e.EvaluateWholeTurnPrepared(in)
}

// EvaluateWholeTurnPrepared prepares and decides an explicit kernel.Input and
// computes isolated per-pass reducer and source-support change counters.
func (e *WholeTurnEvaluator) EvaluateWholeTurnPrepared(in kernel.Input) (WholeTurnResult, error) {
	var (
		prep      kernel.Prepared
		prop      kernel.Proposal
		passDelta WholeTurnCallSnapshot
		prepErr   error
		decideErr error
	)
	func() {
		e.evalMu.Lock()
		defer e.evalMu.Unlock()
		before := e.rawCounters.Snapshot()
		prep, prepErr = e.program.Prepare(in)
		if prepErr != nil {
			return
		}
		prop, decideErr = e.program.Decide(prep)
		passDelta = diffWTCounters(e.rawCounters.Snapshot(), before)
		addWTCallSnapshot(e.counters, passDelta)
	}()
	if prepErr != nil {
		return WholeTurnResult{Inputs: cloneKernelInput(in)}, prepErr
	}
	if decideErr != nil {
		return WholeTurnResult{
			Inputs:          cloneKernelInput(in),
			PreparedVersion: prep.Version(),
			Metrics: WholeTurnPassMetrics{
				EvaluatedNodes:     passDelta.Total(),
				EvaluatedViews:     passDelta.TotalViews(),
				EvaluatedDecisions: passDelta.Decision,
				PerNode:            passDelta,
			},
		}, decideErr
	}

	views := prop.Views()
	decisions := prop.Decisions()
	trace := prop.Trace()
	slots := prop.Slots()
	changed := prep.Changed()
	dirty := prep.Dirty()
	affected := prop.Affected()

	propagated := 0
	for _, tr := range trace {
		if tr.Propagated {
			propagated++
		}
	}
	cachedHits := 0
	if len(in.PriorSources) > 0 && !prop.IsReadOnlyRebuild() {
		propViews := 0
		for _, tr := range trace {
			if tr.Propagated && tr.NodeID != WTNodeDecision {
				propViews++
			}
		}
		cachedHits = max(0, wtTotalViewNodes-int(passDelta.TotalViews())-propViews)
	}
	supportChanges := countSupportChanges(in.CachedValues, views)

	res := WholeTurnResult{
		Inputs:          cloneKernelInput(in),
		Sources:         prep.Sources(),
		PreparedVersion: prep.Version(),
		ProposalVersion: prop.Version(),
		ReadOnlyRebuild: prop.IsReadOnlyRebuild(),
		IdleReconcile:   prop.IsEmpty(),
		Views:           views,
		Decisions:       decisions,
		Trace:           trace,
		Slots:           slots,
		Metrics: WholeTurnPassMetrics{
			EvaluatedNodes:     passDelta.Total(),
			EvaluatedViews:     passDelta.TotalViews(),
			EvaluatedDecisions: passDelta.Decision,
			PropagatedNodes:    propagated,
			CachedViewHits:     cachedHits,
			SourceChangeCount:  len(changed),
			SupportChangeCount: supportChanges,
			ChangedSources:     changed,
			DirtyNodes:         dirty,
			AffectedNodes:      affected,
			PerNode:            passDelta,
		},
	}

	for _, vd := range views {
		if vd.NodeID == WTNodeReadContextView && vd.Outcome == kernel.OutcomeValue && vd.Value.Len() > 0 {
			var rc WTReadContextView
			if err := decodeStrict(vd.Value.Bytes(), &rc); err != nil {
				return res, fmt.Errorf("shadow: decode wt_read_context_view: %w", err)
			}
			res.ReadContext = &rc
		}
	}
	for _, dr := range decisions {
		if dr.NodeID == WTNodeDecision {
			cp := dr
			cp.SlotNames = slices.Clone(dr.SlotNames)
			res.DecisionRecord = &cp
			if dr.Outcome == kernel.OutcomeValue && dr.Value.Len() > 0 {
				var dec WholeTurnDecision
				if err := decodeStrict(dr.Value.Bytes(), &dec); err != nil {
					return res, fmt.Errorf("shadow: decode wt_decision: %w", err)
				}
				res.Decision = &dec
			}
		}
	}

	switch {
	case res.ReadOnlyRebuild:
		res.Metrics.CacheMode = "rebuild"
	case res.IdleReconcile:
		res.Metrics.CacheMode = "idle"
	case res.Decision != nil && res.Decision.Coalesced:
		res.Metrics.CacheMode = "coalesced"
	case len(in.PriorSources) > 0:
		res.Metrics.CacheMode = "incremental"
	default:
		res.Metrics.CacheMode = "cold"
	}
	return res, nil
}

// EvaluateWholeTurnWithCache runs a whole-turn pass backed strictly by an
// independent WholeTurnCache (never touching any legacy FrontierIndex cache),
// enabling incremental Mater view reuse, dimension reuse, and coalescing.
func (e *WholeTurnEvaluator) EvaluateWholeTurnWithCache(
	cache *WholeTurnCache,
	snap contract.DecisionSnapshot,
	opts WholeTurnInputOptions,
) (WholeTurnResult, error) {
	if cache == nil {
		return e.EvaluateWholeTurn(snap, opts)
	}
	st := cache.readState(snap.SwarmID)
	runOpts := opts
	runOpts.AutoMonotonicRevs = true
	if runOpts.PriorCache == nil && (len(st.snapshot.Batches) > 0 || len(st.snapshot.Dimensions) > 0) {
		snapCopy := st.snapshot
		runOpts.PriorCache = &snapCopy
	}
	if len(runOpts.PriorSources) == 0 && len(st.priorSources) > 0 {
		runOpts.PriorSources = st.priorSources
		runOpts.CachedValues = st.cachedValues
	}

	res, err := e.EvaluateWholeTurn(snap, runOpts)
	if err != nil {
		return res, err
	}
	if res.IdleReconcile && st.lastDecision != nil && !res.ReadOnlyRebuild {
		dec := cloneWholeTurnDecision(st.lastDecision)
		nowUTC := snap.ObservedAt
		if !opts.EvaluatedAt.IsZero() {
			nowUTC = opts.EvaluatedAt
		}
		dec.Batch.EvaluatedAt = nowUTC
		dec.Batch.EvaluationLatency = 0
		dec.ShouldStoreBatch = false
		dec.ShouldStoreDims = false
		disableCoal := e.cfg.DisableCoalescing
		if opts.DisableCoalescing != nil {
			disableCoal = *opts.DisableCoalescing
		}
		idxAttached := opts.IndexAttached || opts.EvalContext != nil
		dec.Coalesced = !disableCoal && idxAttached && opts.InferenceAdvice == nil && !opts.Fallback
		res.Decision = dec
		res.Metrics.CacheMode = "idle"
		res.Metrics.CachedViewHits = wtTotalViewNodes
	}
	if res.IdleReconcile || (res.DecisionRecord != nil && res.DecisionRecord.Outcome == kernel.OutcomeValue) {
		cache.recordPass(snap.SwarmID, res)
	}
	return res, nil
}

func countSupportChanges(priorCached []kernel.CachedValue, deltas []kernel.ViewDelta) int {
	priorByNode := make(map[string]map[string]kernel.SourceSupport, len(priorCached))
	for _, cv := range priorCached {
		m := make(map[string]kernel.SourceSupport, len(cv.Support))
		for _, ss := range cv.Support {
			m[ss.ID] = ss
		}
		priorByNode[cv.NodeID] = m
	}
	changes := 0
	for _, vd := range deltas {
		prevMap := priorByNode[vd.NodeID]
		if len(prevMap) == 0 {
			changes += len(vd.Support)
			continue
		}
		seen := make(map[string]struct{}, len(vd.Support))
		for _, ss := range vd.Support {
			seen[ss.ID] = struct{}{}
			prev, ok := prevMap[ss.ID]
			if !ok || prev != ss {
				changes++
			}
		}
		for id := range prevMap {
			if _, ok := seen[id]; !ok {
				changes++
			}
		}
	}
	return changes
}

// RuntimeShadowAdmission is the Fari 5 admission decision exported for
// internal/turnloop/runtime without exposing internal/wholeturnf5 directly.
type RuntimeShadowAdmission = wholeturnf5.ShadowAdmissionOut

// ComparisonTransition is the Fari 5 comparison state-machine transition.
type ComparisonTransition = wholeturnf5.ComparisonTransitionOut

// ClassifyRuntimeShadowAdmission invokes the compiled Fari 5 whole-turn runtime
// shadow admission and queue-drop policy.
func ClassifyRuntimeShadowAdmission(
	enabled, closed, evaluatorSupported, deliberatedPass2 bool,
	queueDepth, queueCapacity int,
	priorGapOnSwarm bool,
) (RuntimeShadowAdmission, error) {
	return wholeturnf5.TryClassifyRuntimeShadowAdmission(
		enabled, closed, evaluatorSupported, deliberatedPass2,
		int64(queueDepth), int64(queueCapacity), priorGapOnSwarm,
	)
}

// TransitionComparisonState invokes the compiled Fari 5 comparison FSM.
func TransitionComparisonState(prevState, event string, priorGapOnSwarm bool) (ComparisonTransition, error) {
	return wholeturnf5.TryTransitionComparisonState(
		clampUTF8(prevState, 32),
		clampUTF8(event, 32),
		priorGapOnSwarm,
	)
}
