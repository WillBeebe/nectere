package shadow

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	defaultTriggerPurpose = "shadow.turnloop.verification.evaluate"
	defaultAuthSource     = "turnloop.shadow"
)

var inputNodeOrder = []string{
	NodeDemand,
	NodeResources,
	NodeQuota,
	NodeAuthority,
	NodeAdvice,
	NodePriorContext,
}

// ShadowConfig configures the read-only N01 Mater v0.5.0 shadow adapter.
// Neither ShadowConfig nor ShadowEvaluator accepts live callbacks, writes any
// durable state, executes actuators, mutates reservations, or calls models.
// External arbitrator outcomes must be frozen outside this package and passed
// via ShadowInputOptions.ArbitratorOutcome.
type ShadowConfig struct {
	Scope              mater.Scope
	Limits             graph.Limits
	ActorRole          contract.MemberRole
	WithinScope        *bool
	CapabilityRev      uint64
	BudgetTightPct     int
	QuotaTightPct      int
	StallTurnThreshold int
}

// SourceOverride injects an explicit source status, revision, lineage, or raw
// payload override for offline testing (missing/revoked/expired/contested,
// same-revision payload drift, or revision rollback).
type SourceOverride struct {
	Status        kernel.SourceStatus
	HasRevision   bool
	Revision      uint64
	LineageDigest string
	Bytes         []byte
	OverrideBytes bool
}

// ShadowInputOptions controls clone-isolated versioned input construction for
// one shadow pass, including incremental FollowUp / CachedValues / ReadOnlyRebuild
// and read-only index context injection.
type ShadowInputOptions struct {
	Trigger                string
	TriggerBindingDigest   string
	RequestID              string
	RequestSource          string
	FollowUp               bool
	ReadOnlyRebuild        bool
	PriorSources           []kernel.SourceEntry
	CachedValues           []kernel.CachedValue
	Changed                []string
	SourceOverrides        map[string]SourceOverride
	LiveRevisions          *contract.LiveRevisionState
	PriorContext           *PriorContextInput
	Index                  *collective.FrontierIndex
	ArbitratorOutcome      *ArbitratorOutcome
	InferenceAdvice        *collective.InferenceAdvice
	Fallback               bool
	FallbackReason         contract.ReasonCode
	ForceQuotaConfigured   bool
	ForceQuotaUnconfigured bool
	ActorRole              contract.MemberRole
	KeepEmptyActorRole     bool
	WithinScope            *bool
	AdviceRev              uint64
	DemandLineage          string
	ResourcesLineage       string
	QuotaLineage           string
	AuthorityLineage       string
	AdviceLineage          string
	PriorLineage           string
}

// ShadowResult captures the full clone-isolated outcome of one shadow pass
// without executing any external effect or durable host write.
type ShadowResult struct {
	Inputs            kernel.Input
	Sources           []kernel.SourceEntry
	PreparedVersion   string
	Dirty             []string
	Changed           []string
	ProposalVersion   string
	Affected          []string
	ReadOnlyRebuild   bool
	Views             []kernel.ViewDelta
	Decisions         []kernel.DecisionRecord
	Trace             []kernel.TraceEntry
	Packing           *PackingView
	Availability      *AvailabilityView
	Workforce         *WorkforceView
	ReviewEligibility *ReviewEligibilityView
	DecisionRecord    *kernel.DecisionRecord
	Decision          *VerificationDecision
	Slots             []kernel.RequestedSlot
	SlotPayloads      []VerificationSlotPayload
	RequestKey        mater.RequestKey
	RequestBinding    mater.RequestBinding
	Guard             mater.Guard
	DecisionKey       mater.DecisionKey
	OperationIDs      map[string]string
	PassCounters      CallSnapshot
}

// ShadowEvaluator compiles and binds the pure N01 Mater v0.5.0 graph once and
// executes clone-isolated, side-effect-free shadow passes.
type ShadowEvaluator struct {
	cfg         ShadowConfig
	plan        *graph.Plan
	profile     kernel.Profile
	program     *kernel.Program
	evalMu      sync.Mutex
	rawCounters *CallCounters
	counters    *CallCounters
}

// NewEvaluator builds a ShadowEvaluator using DefaultProfileSpec(cfg.Scope)
// with the explicit AllowedSlotPairs {review, start_verification}.
func NewEvaluator(cfg ShadowConfig) (*ShadowEvaluator, error) {
	norm := normalizeShadowConfig(cfg)
	profSpec := DefaultProfileSpec(norm.Scope)
	return NewEvaluatorWithProfile(norm, profSpec)
}

// NewEvaluatorWithProfile builds a ShadowEvaluator against an explicit
// kernel.ProfileSpec so callers and tests can verify Mater v0.5.0 profile
// binding checks (e.g., empty vs populated AllowedSlotPairs). The profile
// manifest scope must exactly match the normalized config scope.
func NewEvaluatorWithProfile(cfg ShadowConfig, profSpec kernel.ProfileSpec) (*ShadowEvaluator, error) {
	norm := normalizeShadowConfig(cfg)
	if err := norm.Scope.Validate(); err != nil {
		return nil, fmt.Errorf("shadow: scope: %w", err)
	}
	if profSpec.Manifest.Scope != norm.Scope {
		return nil, fmt.Errorf("shadow: profile scope %+v does not match config scope %+v: %w", profSpec.Manifest.Scope, norm.Scope, kernel.ErrInvalidProfile)
	}
	plan, err := graph.Compile(BuildSpec(), norm.Limits)
	if err != nil {
		return nil, fmt.Errorf("shadow: compile graph: %w", err)
	}
	prof, err := kernel.NewProfile(profSpec)
	if err != nil {
		return nil, fmt.Errorf("shadow: profile: %w", err)
	}
	rawCounters := &CallCounters{}
	counters := &CallCounters{}
	prog, err := kernel.Bind(plan, prof, buildBindings(rawCounters))
	if err != nil {
		return nil, fmt.Errorf("shadow: bind program: %w", err)
	}
	return &ShadowEvaluator{
		cfg:         norm,
		plan:        plan,
		profile:     prof,
		program:     prog,
		rawCounters: rawCounters,
		counters:    counters,
	}, nil
}

func normalizeShadowConfig(cfg ShadowConfig) ShadowConfig {
	if cfg.Scope == (mater.Scope{}) {
		cfg.Scope = DefaultScope()
	}
	if cfg.Limits == (graph.Limits{}) {
		cfg.Limits = DefaultLimits()
	}
	if cfg.ActorRole == "" {
		cfg.ActorRole = contract.RoleCoordinator
	}
	if cfg.WithinScope != nil {
		v := *cfg.WithinScope
		cfg.WithinScope = &v
	}
	if cfg.BudgetTightPct <= 0 {
		cfg.BudgetTightPct = 20
	}
	if cfg.QuotaTightPct <= 0 {
		cfg.QuotaTightPct = 20
	}
	if cfg.StallTurnThreshold <= 0 {
		cfg.StallTurnThreshold = 3
	}
	return cfg
}

// Plan returns the immutable compiled Mater graph plan.
func (s *ShadowEvaluator) Plan() *graph.Plan { return s.plan }

// Profile returns the immutable bound Mater kernel profile.
func (s *ShadowEvaluator) Profile() kernel.Profile { return s.profile }

// Counters returns the evaluator's reducer call counters for branch proofs.
func (s *ShadowEvaluator) Counters() *CallCounters { return s.counters }

// BuildInputs builds clone-isolated, canonical versioned kernel inputs from a
// frozen DecisionSnapshot and read-only options without mutating any host state.
func (s *ShadowEvaluator) BuildInputs(snap contract.DecisionSnapshot, opts ShadowInputOptions) (kernel.Input, error) {
	clonedSnap := snap.Clone()

	role := s.cfg.ActorRole
	if opts.KeepEmptyActorRole || opts.ActorRole != "" {
		role = opts.ActorRole
	}

	var withinScopePtr *bool
	if opts.WithinScope != nil {
		v := *opts.WithinScope
		withinScopePtr = &v
	} else if s.cfg.WithinScope != nil {
		v := *s.cfg.WithinScope
		withinScopePtr = &v
	}

	arbOutcome := cloneArbitratorOutcome(opts.ArbitratorOutcome)

	priorCtx := buildPriorContextInput(clonedSnap, opts, s.cfg.StallTurnThreshold)

	var liveRevs *contract.LiveRevisionState
	if opts.LiveRevisions != nil {
		liveRevs = cloneLiveRevisions(opts.LiveRevisions)
	} else if opts.Index != nil {
		if st, ok := opts.Index.LiveRevisionState(clonedSnap.SwarmID); ok {
			liveRevs = cloneLiveRevisions(&st)
		}
	}

	var advCopy *collective.InferenceAdvice
	if opts.InferenceAdvice != nil {
		adv := *opts.InferenceAdvice
		advCopy = &adv
	}

	obsNs := clonedSnap.ObservedAt.UTC().UnixNano()
	if clonedSnap.ObservedAt.IsZero() {
		obsNs = 0
	}

	demandPayload := DemandInput{
		FormatVersion:     PayloadFormatVersion,
		SnapshotID:        clonedSnap.SnapshotID,
		TriggerEventID:    clonedSnap.TriggerEventID,
		TriggerPhase:      clonedSnap.TriggerPhase,
		ObservedAtUnixNs:  obsNs,
		SwarmID:           clonedSnap.SwarmID,
		RootSwarmID:       clonedSnap.RootSwarmID,
		PlanHead:          clonedSnap.PlanHead,
		WorkforceRev:      clonedSnap.WorkforceRev,
		DemandRev:         clonedSnap.DemandRev,
		TrustedSource:     clonedSnap.TrustedSource,
		HasMaxMemberSlots: clonedSnap.Workforce.MaxMemberSlots > 0,
		Workforce:         clonedSnap.Workforce,
		Frontier:          clonedSnap.Frontier,
		TaskGenerations:   maps.Clone(clonedSnap.TaskGenerations),
		DriverCoverage:    slices.Clone(clonedSnap.DriverCoverage),
		LiveRevisions:     liveRevs,
	}

	resourcesPayload := ResourcesInput{
		FormatVersion: PayloadFormatVersion,
		PoolRev:       clonedSnap.PoolRev,
		Pool:          clonedSnap.Pool,
	}

	quotaConfigured := !opts.ForceQuotaUnconfigured &&
		(opts.ForceQuotaConfigured ||
			clonedSnap.QuotaRev > 0 ||
			clonedSnap.Quota.QuotaRev > 0 ||
			clonedSnap.Quota.BudgetRemainingPct > 0 ||
			clonedSnap.Quota.QuotaRemainingPct > 0)
	quotaPayload := QuotaInput{
		FormatVersion:  PayloadFormatVersion,
		Configured:     quotaConfigured,
		SnapQuotaRev:   clonedSnap.QuotaRev,
		Quota:          cloneQuotaSnapshot(clonedSnap.Quota),
		HasTightConfig: true,
		BudgetTightPct: s.cfg.BudgetTightPct,
		QuotaTightPct:  s.cfg.QuotaTightPct,
	}

	authPayload := AuthorityInput{
		FormatVersion:        PayloadFormatVersion,
		ActorRole:            role,
		WithinScopeSpecified: withinScopePtr != nil,
		WithinScope:          withinScopePtr != nil && *withinScopePtr,
		CapabilityRev:        max(s.cfg.CapabilityRev, clonedSnap.CapabilityRev),
	}

	advicePayload := AdviceInput{
		FormatVersion:      PayloadFormatVersion,
		HasMemoryPin:       clonedSnap.MemoryPin != nil,
		MemoryPin:          cloneMemoriaPin(clonedSnap.MemoryPin),
		EvaluatedAtUnixNs:  obsNs,
		HasInferenceAdvice: advCopy != nil,
		Fallback:           opts.Fallback,
		FallbackReason:     opts.FallbackReason,
		Advice:             advCopy,
		Arbitrator:         arbOutcome,
	}

	sources, err := buildSourceEntries(clonedSnap, demandPayload, resourcesPayload, quotaPayload, authPayload, advicePayload, priorCtx, opts)
	if err != nil {
		return kernel.Input{}, err
	}

	trigger := strings.TrimSpace(opts.Trigger)
	if trigger == "" {
		trigger = strings.TrimSpace(clonedSnap.SnapshotID)
	}
	if trigger == "" {
		trigger = strings.TrimSpace(clonedSnap.TriggerEventID)
	}

	prior := cloneSourceEntries(opts.PriorSources)
	changed := slices.Clone(opts.Changed)
	if changed == nil {
		if len(prior) > 0 {
			changed = diffChangedSourceIDs(prior, sources)
		} else if !opts.FollowUp && !opts.ReadOnlyRebuild {
			changed = slices.Clone(inputNodeOrder)
		}
	}

	reqSource := strings.TrimSpace(opts.RequestSource)
	if reqSource == "" && !opts.FollowUp && !opts.ReadOnlyRebuild && len(prior) == 0 && s.cfg.Scope.Kind == mater.Obligation {
		reqSource = NodeDemand
	}

	trigBinding := strings.TrimSpace(opts.TriggerBindingDigest)
	if trigBinding == "" {
		rawDigest := ""
		bindingTag := reqSource
		if reqSource != "" {
			if reqEntry, ok := findSourceEntry(sources, reqSource); ok {
				rawDigest = reqEntry.ContentDigest
			}
		} else {
			if dEntry, ok := findSourceEntry(sources, NodeDemand); ok {
				rawDigest = dEntry.ContentDigest
			}
			bindingTag = "followup"
			if opts.ReadOnlyRebuild {
				bindingTag = "rebuild"
			}
		}
		trigBinding = mater.TupleDigest(
			"turnloop.shadow.trigger-binding/v1",
			s.cfg.Scope.Tenant,
			s.cfg.Scope.Application,
			s.cfg.Scope.Subject,
			trigger,
			bindingTag,
			rawDigest,
		)
	}

	return kernel.Input{
		Trigger:              trigger,
		TriggerBindingDigest: trigBinding,
		RequestSource:        reqSource,
		FollowUp:             opts.FollowUp,
		Sources:              sources,
		PriorSources:         prior,
		Changed:              changed,
		CachedValues:         cloneCachedValues(opts.CachedValues),
		ReadOnlyRebuild:      opts.ReadOnlyRebuild,
	}, nil
}

func cloneArbitratorOutcome(in *ArbitratorOutcome) ArbitratorOutcome {
	if in == nil || !in.Present {
		return ArbitratorOutcome{Present: false}
	}
	out := *in
	if out.Errored {
		out.Plan = nil
		return out
	}
	out.Plan = cloneWorkforcePlan(in.Plan)
	return out
}

func buildPriorContextInput(snap contract.DecisionSnapshot, opts ShadowInputOptions, stallThresh int) PriorContextInput {
	if opts.PriorContext != nil {
		return *opts.PriorContext
	}
	if opts.Index != nil {
		if st, ok := opts.Index.Summary(snap.SwarmID); ok {
			return PriorContextInput{
				FormatVersion:      PayloadFormatVersion,
				Present:            true,
				IndexEpoch:         st.IndexEpoch,
				TurnsSinceProgress: st.TurnsSinceProgress,
				HasStallThreshold:  stallThresh > 0,
				StallTurnThreshold: stallThresh,
				MissingEvents:      st.MissingEvents,
				OwnerConflictCount: st.OwnerConflictCount,
			}
		}
	}
	return PriorContextInput{
		FormatVersion:      PayloadFormatVersion,
		Present:            false,
		HasStallThreshold:  stallThresh > 0,
		StallTurnThreshold: stallThresh,
	}
}

func buildSourceEntries(
	snap contract.DecisionSnapshot,
	demand DemandInput,
	resources ResourcesInput,
	quota QuotaInput,
	auth AuthorityInput,
	advice AdviceInput,
	prior PriorContextInput,
	opts ShadowInputOptions,
) ([]kernel.SourceEntry, error) {
	type nodeDef struct {
		id      string
		schema  string
		rev     uint64
		lineage string
		payload any
	}
	defs := []nodeDef{
		{
			id:      NodeDemand,
			schema:  SchemaDemandV1,
			rev:     nonZeroRev(snap.DemandRev, snap.WorkforceRev),
			lineage: defaultLineage(opts.DemandLineage, "shadow.demand", snap.SwarmID),
			payload: demand,
		},
		{
			id:      NodeResources,
			schema:  SchemaResourcesV1,
			rev:     nonZeroRev(snap.PoolRev, 1),
			lineage: defaultLineage(opts.ResourcesLineage, "shadow.resources", snap.SwarmID),
			payload: resources,
		},
		{
			id:      NodeQuota,
			schema:  SchemaQuotaV1,
			rev:     nonZeroRev(snap.QuotaRev, snap.Quota.QuotaRev),
			lineage: defaultLineage(opts.QuotaLineage, "shadow.quota", snap.SwarmID),
			payload: quota,
		},
		{
			id:      NodeAuthority,
			schema:  SchemaAuthorityV1,
			rev:     nonZeroRev(auth.CapabilityRev, 1),
			lineage: defaultLineage(opts.AuthorityLineage, "shadow.authority", snap.SwarmID),
			payload: auth,
		},
		{
			id:      NodeAdvice,
			schema:  SchemaAdviceV1,
			rev:     adviceRevision(snap, opts),
			lineage: defaultLineage(opts.AdviceLineage, "shadow.advice", snap.SwarmID),
			payload: advice,
		},
		{
			id:      NodePriorContext,
			schema:  SchemaPriorV1,
			rev:     nonZeroRev(prior.IndexEpoch, 1),
			lineage: defaultLineage(opts.PriorLineage, "shadow.prior", snap.SwarmID),
			payload: prior,
		},
	}

	entries := make([]kernel.SourceEntry, 0, len(defs))
	for _, def := range defs {
		raw, err := encodeCanonical(def.payload)
		if err != nil {
			return nil, fmt.Errorf("shadow: encode %s: %w", def.id, err)
		}
		status := kernel.SourceValid
		rev := def.rev
		lineage := def.lineage
		if ov, hasOv := opts.SourceOverrides[def.id]; hasOv {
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
			entry.ContentDigest = kernel.ContentDigest(raw)
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func nonZeroRev(vals ...uint64) uint64 {
	for _, v := range vals {
		if v > 0 {
			return v
		}
	}
	return 1
}

func adviceRevision(snap contract.DecisionSnapshot, opts ShadowInputOptions) uint64 {
	if opts.AdviceRev > 0 {
		return opts.AdviceRev
	}
	return nonZeroRev(snap.DemandRev, snap.WorkforceRev, snap.PoolRev, 1)
}

func defaultLineage(override, prefix, swarmID string) string {
	if strings.TrimSpace(override) != "" {
		return strings.TrimSpace(override)
	}
	return mater.TupleDigest("turnloop.shadow.lineage/v1", prefix, swarmID)
}

// EvaluateShadow constructs clone-isolated Mater v0.5.0 inputs from snap and
// evaluates a pure read-only pass without mutating any host state.
func (s *ShadowEvaluator) EvaluateShadow(snap contract.DecisionSnapshot, opts ShadowInputOptions) (ShadowResult, error) {
	in, err := s.BuildInputs(snap, opts)
	if err != nil {
		return ShadowResult{}, err
	}
	return s.EvaluatePrepared(in, opts.RequestID)
}

// EvaluatePrepared prepares and decides an explicit kernel.Input against the
// bound Mater v0.5.0 Program, capturing strictly isolated per-pass call-counter
// deltas and guard metadata. Kernel execution is serialized per evaluator against
// internal counters so concurrent evaluations or external Counters().Reset calls
// cannot contaminate another pass's PassCounters.
func (s *ShadowEvaluator) EvaluatePrepared(in kernel.Input, requestID string) (ShadowResult, error) {
	var (
		prep         kernel.Prepared
		prop         kernel.Proposal
		passCounters CallSnapshot
		prepErr      error
		decideErr    error
	)
	func() {
		s.evalMu.Lock()
		defer s.evalMu.Unlock()
		before := s.rawCounters.Snapshot()
		prep, prepErr = s.program.Prepare(in)
		if prepErr != nil {
			return
		}
		prop, decideErr = s.program.Decide(prep)
		passCounters = diffCounters(s.rawCounters.Snapshot(), before)
		addCallSnapshot(s.counters, passCounters)
	}()
	if prepErr != nil {
		return ShadowResult{Inputs: cloneKernelInput(in)}, prepErr
	}
	if decideErr != nil {
		return ShadowResult{
			Inputs:          cloneKernelInput(in),
			PreparedVersion: prep.Version(),
			PassCounters:    passCounters,
		}, decideErr
	}

	res := ShadowResult{
		Inputs:          cloneKernelInput(in),
		Sources:         prep.Sources(),
		PreparedVersion: prep.Version(),
		Dirty:           prep.Dirty(),
		Changed:         prep.Changed(),
		ProposalVersion: prop.Version(),
		Affected:        prop.Affected(),
		ReadOnlyRebuild: prop.IsReadOnlyRebuild(),
		Views:           prop.Views(),
		Decisions:       prop.Decisions(),
		Trace:           prop.Trace(),
		Slots:           prop.Slots(),
		OperationIDs:    make(map[string]string),
		PassCounters:    passCounters,
	}

	if err := decodeResultPayloads(&res); err != nil {
		return res, err
	}

	reqSource := in.RequestSource
	if reqSource == "" {
		reqSource = defaultAuthSource
	}
	reqID := strings.TrimSpace(requestID)
	if reqID == "" {
		reqID = in.Trigger
	}
	if reqID == "" {
		reqID = prop.Version()
	}

	res.RequestKey = mater.RequestKey{
		Scope:      s.cfg.Scope,
		AuthSource: reqSource,
		RequestID:  reqID,
	}
	res.RequestBinding = mater.RequestBinding{
		Destination:  s.cfg.Scope.Subject,
		Conversation: in.Trigger,
		Purpose:      defaultTriggerPurpose,
		BodyDigest:   res.PreparedVersion,
	}
	res.Guard = mater.Guard{
		Owner:    mater.Owner{Scope: s.cfg.Scope, Epoch: 1},
		Revision: 1,
		Trigger:  in.Trigger,
		Version:  prop.Version(),
		Step:     1,
	}
	res.DecisionKey = mater.DecisionKeyFromGuard(res.Guard)
	decDigest := res.DecisionKey.Digest()
	for _, sl := range res.Slots {
		opID := mater.OperationID(decDigest, sl.Name)
		if opID != "" {
			res.OperationIDs[sl.Name] = opID
		}
	}

	return res, nil
}

func decodeResultPayloads(res *ShadowResult) error {
	for _, vd := range res.Views {
		if vd.Outcome != kernel.OutcomeValue || vd.Value.Len() == 0 {
			continue
		}
		raw := vd.Value.Bytes()
		switch vd.NodeID {
		case NodePackingView:
			var v PackingView
			if err := decodeStrict(raw, &v); err != nil {
				return fmt.Errorf("shadow: decode packing_view: %w", err)
			}
			res.Packing = &v
		case NodeAvailabilityView:
			var v AvailabilityView
			if err := decodeStrict(raw, &v); err != nil {
				return fmt.Errorf("shadow: decode availability_view: %w", err)
			}
			res.Availability = &v
		case NodeWorkforceView:
			var v WorkforceView
			if err := decodeStrict(raw, &v); err != nil {
				return fmt.Errorf("shadow: decode workforce_view: %w", err)
			}
			res.Workforce = &v
		case NodeReviewEligView:
			var v ReviewEligibilityView
			if err := decodeStrict(raw, &v); err != nil {
				return fmt.Errorf("shadow: decode review_eligibility_view: %w", err)
			}
			res.ReviewEligibility = &v
		}
	}

	for _, dr := range res.Decisions {
		if dr.NodeID == NodeVerifyDecision {
			cp := dr
			cp.SlotNames = slices.Clone(dr.SlotNames)
			res.DecisionRecord = &cp
			if dr.Outcome == kernel.OutcomeValue && dr.Value.Len() > 0 {
				var dec VerificationDecision
				if err := decodeStrict(dr.Value.Bytes(), &dec); err != nil {
					return fmt.Errorf("shadow: decode verification_decision: %w", err)
				}
				res.Decision = &dec
			}
		}
	}

	for _, sl := range res.Slots {
		if sl.Payload.Len() == 0 {
			continue
		}
		var sp VerificationSlotPayload
		if err := decodeStrict(sl.Payload.Bytes(), &sp); err != nil {
			return fmt.Errorf("shadow: decode slot %q: %w", sl.Name, err)
		}
		res.SlotPayloads = append(res.SlotPayloads, sp)
	}
	return nil
}

// CachedValuesForNextPass extracts cacheable ViewDelta entries emitted by this
// pass for feeding into Input.CachedValues on a subsequent incremental FollowUp pass.
func (s ShadowResult) CachedValuesForNextPass() []kernel.CachedValue {
	return MergeCachedValues(nil, s.Views)
}

// MergeCachedValues overlays newly computed clean ViewDelta results onto a prior
// cache slice so clean parent boundaries remain available across multi-turn
// FollowUp passes. Only OutcomeValue deltas are cached.
func MergeCachedValues(prior []kernel.CachedValue, deltas []kernel.ViewDelta) []kernel.CachedValue {
	byNode := make(map[string]kernel.CachedValue, len(prior)+len(deltas))
	for _, c := range prior {
		cp := c
		cp.Value = kernel.NewDataValue(c.Value.Schema(), c.Value.Bytes())
		cp.Support = slices.Clone(c.Support)
		byNode[c.NodeID] = cp
	}
	for _, d := range deltas {
		if d.Outcome != kernel.OutcomeValue || d.Value.Len() == 0 {
			delete(byNode, d.NodeID)
			continue
		}
		cv := d.CachedValue()
		byNode[d.NodeID] = cv
	}
	out := make([]kernel.CachedValue, 0, len(byNode))
	for _, c := range byNode {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b kernel.CachedValue) int {
		return strings.Compare(a.NodeID, b.NodeID)
	})
	return out
}

// CheckRequestReplay checks duplicate/conflicting intake behavior using Mater
// v0.5.0 CheckRequestReplay against a prior ShadowResult binding.
func CheckRequestReplay(prev *ShadowResult, incoming ShadowResult) mater.RequestReplayVerdict {
	var prevBinding *mater.RequestBinding
	if prev != nil {
		b := prev.RequestBinding
		prevBinding = &b
	}
	return mater.CheckRequestReplay(prevBinding, incoming.RequestBinding)
}

// ComparePreFinalizationVerification compares the offline Mater shadow outcome
// against the raw pre-finalization oracle verification disposition and raw
// action list captured prior to finalizeActions and applyDimensionReuse (i.e.
// at collective DeterministicEvaluator deterministic.go:215).
// It preserves raw action order, duplicate ActionIDs, unresolved
// DependsOnActions, and raw Action.AuthorityMode, and checks complete metadata
// with no post-finalization normalization.
func ComparePreFinalizationVerification(wantDisp contract.DimensionDisposition, wantActions []contract.Action, got ShadowResult) error {
	if got.DecisionRecord == nil {
		return errors.New("shadow compare: missing verification_decision record")
	}
	if got.DecisionRecord.Outcome != kernel.OutcomeValue || got.Decision == nil {
		return fmt.Errorf("shadow compare: verification_decision outcome=%q reason=%q, want value", got.DecisionRecord.Outcome, got.DecisionRecord.Reason)
	}
	gotDisp := got.Decision.VerificationDisposition
	if wantDisp.Dimension != gotDisp.Dimension ||
		wantDisp.Status != gotDisp.Status ||
		wantDisp.Reason != gotDisp.Reason ||
		wantDisp.LimitingDimension != gotDisp.LimitingDimension ||
		wantDisp.Summary != gotDisp.Summary ||
		wantDisp.ReusedFromSnapshotID != gotDisp.ReusedFromSnapshotID ||
		!slices.Equal(wantDisp.EvidenceRefs, gotDisp.EvidenceRefs) ||
		!blockerOverlayEqual(wantDisp.BlockerOverlay, gotDisp.BlockerOverlay) {
		return fmt.Errorf(
			"shadow compare verification disposition mismatch: want=(dim=%s status=%s reason=%s lim=%q summary=%q reused=%q) got=(dim=%s status=%s reason=%s lim=%q summary=%q reused=%q)",
			wantDisp.Dimension, wantDisp.Status, wantDisp.Reason, wantDisp.LimitingDimension, wantDisp.Summary, wantDisp.ReusedFromSnapshotID,
			gotDisp.Dimension, gotDisp.Status, gotDisp.Reason, gotDisp.LimitingDimension, gotDisp.Summary, gotDisp.ReusedFromSnapshotID,
		)
	}
	wantDispBytes, err := encodeCanonical(wantDisp)
	if err != nil {
		return fmt.Errorf("shadow compare: encode want disposition: %w", err)
	}
	gotDispBytes, err := encodeCanonical(gotDisp)
	if err != nil {
		return fmt.Errorf("shadow compare: encode got disposition: %w", err)
	}
	if !bytes.Equal(wantDispBytes, gotDispBytes) {
		return fmt.Errorf("shadow compare verification disposition canonical mismatch:\n  want=%s\n  got=%s", wantDispBytes, gotDispBytes)
	}

	var wantVerify []contract.Action
	for _, a := range wantActions {
		if a.Kind == contract.ActionStartVerification {
			wantVerify = append(wantVerify, a)
		}
	}
	gotVerify := got.Decision.ProposedActions
	if len(wantVerify) != len(gotVerify) {
		return fmt.Errorf("shadow compare start_verification action count mismatch: want=%d got=%d", len(wantVerify), len(gotVerify))
	}
	for i := range wantVerify {
		w := wantVerify[i]
		g := gotVerify[i]
		if w.AuthorityMode != g.AuthorityMode {
			return fmt.Errorf(
				"shadow compare action[%d] raw authority mismatch: want=%s got=%s",
				i, w.AuthorityMode, g.AuthorityMode,
			)
		}
		if w.ActionID != g.ActionID ||
			w.Kind != g.Kind ||
			w.Dimension != g.Dimension ||
			w.Subject != g.Subject ||
			w.Reason != g.Reason ||
			w.Preconditions != g.Preconditions ||
			!slices.Equal(w.DependsOnActions, g.DependsOnActions) ||
			!slices.Equal(w.EvidenceRefs, g.EvidenceRefs) ||
			w.Params.TargetSlots != g.Params.TargetSlots ||
			w.Params.DeltaSlots != g.Params.DeltaSlots ||
			w.Params.ReuseIdleCount != g.Params.ReuseIdleCount ||
			w.Params.SpawnBatchCount != g.Params.SpawnBatchCount ||
			w.Params.ProfileID != g.Params.ProfileID ||
			w.Params.TargetModel != g.Params.TargetModel ||
			w.Params.HelperName != g.Params.HelperName ||
			w.Params.ProposalGateID != g.Params.ProposalGateID ||
			!slices.Equal(w.Params.AssignTaskNames, g.Params.AssignTaskNames) ||
			!slices.Equal(w.Params.ReviewTaskNames, g.Params.ReviewTaskNames) {
			return fmt.Errorf(
				"shadow compare action[%d] mismatch:\n  want=%+v\n  got=%+v",
				i, w, g,
			)
		}
		wBytes, err := encodeCanonical(w)
		if err != nil {
			return fmt.Errorf("shadow compare: encode want action[%d]: %w", i, err)
		}
		gBytes, err := encodeCanonical(g)
		if err != nil {
			return fmt.Errorf("shadow compare: encode got action[%d]: %w", i, err)
		}
		if !bytes.Equal(wBytes, gBytes) {
			return fmt.Errorf("shadow compare action[%d] canonical metadata mismatch:\n  want=%s\n  got=%s", i, wBytes, gBytes)
		}
	}
	return nil
}

func blockerOverlayEqual(a, b *contract.BlockerOverlay) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func cloneQuotaSnapshot(q contract.QuotaSnapshot) contract.QuotaSnapshot {
	cp := q
	cp.PinnedMembers = slices.Clone(q.PinnedMembers)
	cp.AvailableHelpers = slices.Clone(q.AvailableHelpers)
	return cp
}

func cloneMemoriaPin(m *contract.MemoriaPin) *contract.MemoriaPin {
	if m == nil {
		return nil
	}
	cp := *m
	return &cp
}

func cloneSourceEntries(in []kernel.SourceEntry) []kernel.SourceEntry {
	if len(in) == 0 {
		return nil
	}
	out := make([]kernel.SourceEntry, len(in))
	for i, s := range in {
		cp := s
		cp.Bytes = slices.Clone(s.Bytes)
		out[i] = cp
	}
	return out
}

func cloneCachedValues(in []kernel.CachedValue) []kernel.CachedValue {
	if len(in) == 0 {
		return nil
	}
	out := make([]kernel.CachedValue, len(in))
	for i, c := range in {
		cp := c
		cp.Value = kernel.NewDataValue(c.Value.Schema(), c.Value.Bytes())
		cp.Support = slices.Clone(c.Support)
		out[i] = cp
	}
	return out
}

func cloneKernelInput(in kernel.Input) kernel.Input {
	cp := in
	cp.Sources = cloneSourceEntries(in.Sources)
	cp.PriorSources = cloneSourceEntries(in.PriorSources)
	cp.Changed = slices.Clone(in.Changed)
	cp.CachedValues = cloneCachedValues(in.CachedValues)
	return cp
}

func diffChangedSourceIDs(prior, current []kernel.SourceEntry) []string {
	priorMap := make(map[string]kernel.SourceEntry, len(prior))
	for _, p := range prior {
		priorMap[p.ID] = p
	}
	var changed []string
	for _, cur := range current {
		prev, ok := priorMap[cur.ID]
		if !ok ||
			prev.Status != cur.Status ||
			prev.Revision != cur.Revision ||
			prev.LineageDigest != cur.LineageDigest ||
			prev.Schema != cur.Schema ||
			prev.ContentDigest != cur.ContentDigest ||
			!bytes.Equal(prev.Bytes, cur.Bytes) {
			changed = append(changed, cur.ID)
		}
	}
	slices.Sort(changed)
	return changed
}

func findSourceEntry(entries []kernel.SourceEntry, id string) (kernel.SourceEntry, bool) {
	for _, e := range entries {
		if e.ID == id {
			return e, true
		}
	}
	return kernel.SourceEntry{}, false
}

func diffCounters(after, before CallSnapshot) CallSnapshot {
	return CallSnapshot{
		Packing:           after.Packing - before.Packing,
		Availability:      after.Availability - before.Availability,
		Workforce:         after.Workforce - before.Workforce,
		ReviewEligibility: after.ReviewEligibility - before.ReviewEligibility,
		Decision:          after.Decision - before.Decision,
	}
}

func addCallSnapshot(dst *CallCounters, d CallSnapshot) {
	if dst == nil {
		return
	}
	if d.Packing != 0 {
		dst.Packing.Add(d.Packing)
	}
	if d.Availability != 0 {
		dst.Availability.Add(d.Availability)
	}
	if d.Workforce != 0 {
		dst.Workforce.Add(d.Workforce)
	}
	if d.ReviewEligibility != 0 {
		dst.ReviewEligibility.Add(d.ReviewEligibility)
	}
	if d.Decision != 0 {
		dst.Decision.Add(d.Decision)
	}
}
