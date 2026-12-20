package contextelastic

import (
	"fmt"
	"math"
	"slices"
	"time"
)

// DefaultBreakEvenMargin enforces the conservative 1.1x avoided-vs-incremental
// cost ratio before switching working-set or model configuration.
const DefaultBreakEvenMargin = 1.10

// CacheContinuity describes provider KV-cache state at the current boundary.
type CacheContinuity string

const (
	CacheContinuityWarm    CacheContinuity = "warm"
	CacheContinuityCold    CacheContinuity = "cold"
	CacheContinuityUnknown CacheContinuity = "unknown"
)

// SerializedBlock describes one ordered block in the serialized provider request
// so shared cache rewrites are computed once from the first differing block.
type SerializedBlock struct {
	BlockID string `json:"block_id"`
	Tokens  int64  `json:"tokens"`
	Tier    Tier   `json:"tier"`
	Changed bool   `json:"changed"`
	Pinned  bool   `json:"pinned"`
}

// JointOption represents one candidate action evaluated by JointSolver against
// unchanged keep behavior (and switch_alone when proposing a model/effort switch).
type JointOption struct {
	CandidateID            string              `json:"candidate_id"`
	Action                 ActionKind          `json:"action"`
	TargetModel            string              `json:"target_model,omitempty"`
	TargetEffort           string              `json:"target_effort,omitempty"`
	BlockOps               []BlockOp           `json:"block_ops,omitempty"`
	TokensRemoved          int64               `json:"tokens_removed,omitempty"`
	SharedPrefixPreserved  int64               `json:"shared_prefix_preserved,omitempty"`
	FirstDifferingBlockIdx int                 `json:"first_differing_block_idx,omitempty"`
	RequiresSummaryCall    bool                `json:"requires_summary_call,omitempty"`
	SummaryInputTokens     int64               `json:"summary_input_tokens,omitempty"`
	SummaryOutputTokens    int64               `json:"summary_output_tokens,omitempty"`
	ExpectedRetrievalCalls float64             `json:"expected_retrieval_calls,omitempty"`
	RetrievalTokensPerCall int64               `json:"retrieval_tokens_per_call,omitempty"`
	ExpectedReworkProb     float64             `json:"expected_rework_prob,omitempty"`
	ReworkPenaltyUSD       float64             `json:"rework_penalty_usd,omitempty"`
	CacheSurvivesSwitch    bool                `json:"cache_survives_switch,omitempty"`
	UpwardRescue           bool                `json:"upward_rescue,omitempty"`
	RequiredCaps           []CapabilityFlag    `json:"required_capabilities,omitempty"`
	Preconditions          SafetyPreconditions `json:"preconditions"`
	Confidence             float64             `json:"confidence"`
}

// JointSolveRequest supplies the immutable state, serialized layout, pricing,
// capabilities, cooldowns, and candidate options for JointSolver.Solve.
type JointSolveRequest struct {
	Snapshot                   ContextSnapshot
	Capabilities               HostCapabilities
	Pricing                    *PriceSchedule
	CurrentModel               string
	CurrentEffort              string
	ActiveModelPinned          bool
	CurrentContextTokens       int64
	ExpectedOutputTokens       int64
	Metering                   MeteringClass
	CacheState                 CacheContinuity
	CacheGranularityTokens     int64
	SystemToolsPrefixTokens    int64
	SerializedBlocks           []SerializedBlock
	RemainingCalls             Int64Range
	BreakEvenMargin            float64
	BudgetRemainingUSD         float64
	BudgetConfigured           bool
	BudgetExhausted            bool
	DistressActive             bool
	NeedsHardWindowRescue      bool
	CoverageComplete           bool
	Streaming                  bool
	PendingReview              bool
	IncompleteGroup            bool
	RestoreAvailable           bool
	HasPendingAction           bool
	CurrentTurn                uint64
	LastModelSwitchTurn        uint64
	LastContextTurn            uint64
	ModelCooldownTurns         uint64
	ContextCooldownTurns       uint64
	RecentModelSwitches        int
	MaxModelSwitches           int
	AllowCallMeteredSummary    bool
	SwitchAloneReferenceOption *JointOption
	Options                    []JointOption
	Now                        time.Time
}

// EvaluatedCandidate records the hard-constraint admissibility and cost breakdown
// of a single JointOption relative to keep (and switch_alone when applicable).
type EvaluatedCandidate struct {
	Candidate              Candidate     `json:"candidate"`
	Eligible               bool          `json:"eligible"`
	RejectionReason        ReasonCode    `json:"rejection_reason,omitempty"`
	BaselineCost           CostEstimate  `json:"baseline_cost"`
	SwitchAloneCost        *CostEstimate `json:"switch_alone_cost,omitempty"`
	FirstCallRewriteTokens int64         `json:"first_call_rewrite_tokens"`
	WarmFollowCalls        int64         `json:"warm_follow_calls"`
	BreakEvenRatio         float64       `json:"break_even_ratio"`
	PassedBreakEven        bool          `json:"passed_break_even"`
	EstimatedTokensSaved   int64         `json:"estimated_tokens_saved"`
	EstimatedCallsSaved    int64         `json:"estimated_calls_saved"`
}

// JointSolveResult returns the chosen validated Decision and full candidate audit.
type JointSolveResult struct {
	Decision         Decision             `json:"decision"`
	Selected         EvaluatedCandidate   `json:"selected"`
	Evaluated        []EvaluatedCandidate `json:"evaluated"`
	BaselineKeepCost CostEstimate         `json:"baseline_keep_cost"`
	SwitchAloneCost  *CostEstimate        `json:"switch_alone_cost,omitempty"`
	ReasonCodes      []ReasonCode         `json:"reason_codes"`
}

// JointSolver performs deterministic constrained cost minimization across
// model, thinking effort, and working-set transitions without extra LLM calls.
type JointSolver struct{}

// NewJointSolver constructs a JointSolver.
func NewJointSolver() *JointSolver { return &JointSolver{} }

// Solve evaluates all candidates against hard constraints, keep baseline, and
// switch_alone reference, returning one deterministic, redacted Decision.
func (s *JointSolver) Solve(req JointSolveRequest) (JointSolveResult, error) {
	if s == nil {
		return JointSolveResult{}, fmt.Errorf("%w: nil JointSolver", ErrInvalidRecord)
	}
	if err := req.Snapshot.Validate(); err != nil {
		return JointSolveResult{}, err
	}
	if err := req.Capabilities.Validate(); err != nil {
		return JointSolveResult{}, err
	}
	if err := req.RemainingCalls.Validate("remaining_calls"); err != nil {
		return JointSolveResult{}, err
	}
	margin := req.BreakEvenMargin
	if margin <= 0 {
		margin = DefaultBreakEvenMargin
	}
	if math.IsNaN(margin) || math.IsInf(margin, 0) {
		return JointSolveResult{}, fmt.Errorf("%w: invalid break_even_margin", ErrInvalidRecord)
	}
	now := req.Now
	if now.IsZero() {
		now = req.Snapshot.ObservedAt
	}
	metering := req.Metering
	if metering == "" {
		metering = req.Snapshot.Metering
	}
	if metering == "" {
		metering = MeteringUnknown
	}
	cacheState := req.CacheState
	if cacheState == "" {
		cacheState = CacheContinuityUnknown
	}
	ctxTokens := req.CurrentContextTokens
	if ctxTokens <= 0 {
		ctxTokens = req.Snapshot.ActiveTokensEstimate
	}
	outTokens := req.ExpectedOutputTokens
	if outTokens <= 0 {
		outTokens = 400
	}
	granularity := req.CacheGranularityTokens
	if granularity <= 0 {
		granularity = 1
	}

	// Build baseline Keep option and price it first under unmodified behavior.
	keepOpt := JointOption{
		CandidateID:   "cand_keep",
		Action:        ActionKeep,
		TargetModel:   req.CurrentModel,
		TargetEffort:  req.CurrentEffort,
		Confidence:    1.0,
		Preconditions: defaultSafetyPreconditions(req.Snapshot),
	}
	keepCost, _, _ := priceOption(req, keepOpt, ctxTokens, outTokens, granularity, metering, cacheState, nil)

	// Build matching switch_alone lookup keyed by effective (TargetModel, TargetEffort).
	type switchTarget struct {
		model  string
		effort string
	}
	effTarget := func(m, e string) switchTarget {
		if m == "" {
			m = req.CurrentModel
		}
		if e == "" {
			e = req.CurrentEffort
		}
		return switchTarget{model: m, effort: e}
	}

	explicitSwitches := make(map[switchTarget]CostEstimate)
	var defaultSwitchAloneCost *CostEstimate
	for i := range req.Options {
		opt := req.Options[i]
		if opt.Action == ActionChangeModel || opt.Action == ActionChangeEffort {
			c, _, _ := priceOption(req, opt, ctxTokens, outTokens, granularity, metering, cacheState, &keepCost)
			k := effTarget(opt.TargetModel, opt.TargetEffort)
			if _, exists := explicitSwitches[k]; !exists {
				explicitSwitches[k] = c
			}
			if defaultSwitchAloneCost == nil {
				cp := c
				defaultSwitchAloneCost = &cp
			}
		}
	}
	if req.SwitchAloneReferenceOption != nil {
		ref := *req.SwitchAloneReferenceOption
		c, _, _ := priceOption(req, ref, ctxTokens, outTokens, granularity, metering, cacheState, &keepCost)
		k := effTarget(ref.TargetModel, ref.TargetEffort)
		explicitSwitches[k] = c
		defaultSwitchAloneCost = &c
	}

	// Match explicit switch_alone by (TargetModel, TargetEffort) or synthesize per-option.
	switchAloneFor := func(opt JointOption) *CostEstimate {
		if opt.Action != ActionJointTransition {
			return nil
		}
		k := effTarget(opt.TargetModel, opt.TargetEffort)
		if c, ok := explicitSwitches[k]; ok {
			cp := c
			return &cp
		}
		baseK := effTarget(req.CurrentModel, req.CurrentEffort)
		if k == baseK {
			return nil
		}
		act := ActionChangeEffort
		if k.model != req.CurrentModel {
			act = ActionChangeModel
		}
		sa := JointOption{
			CandidateID:         "cand_switch_alone",
			Action:              act,
			TargetModel:         opt.TargetModel,
			TargetEffort:        opt.TargetEffort,
			CacheSurvivesSwitch: opt.CacheSurvivesSwitch,
			Confidence:          opt.Confidence,
			Preconditions:       opt.Preconditions,
		}
		c, _, _ := priceOption(req, sa, ctxTokens, outTokens, granularity, metering, cacheState, &keepCost)
		return &c
	}

	allOpts := make([]JointOption, 0, len(req.Options)+1)
	hasKeep := false
	for _, opt := range req.Options {
		if opt.Action == ActionKeep {
			hasKeep = true
		}
		allOpts = append(allOpts, opt)
	}
	if !hasKeep {
		allOpts = append(allOpts, keepOpt)
	}

	evaluated := make([]EvaluatedCandidate, 0, len(allOpts))
	var best *EvaluatedCandidate

	for _, opt := range allOpts {
		if opt.Preconditions.ExpectedPlanHead == "" {
			opt.Preconditions = defaultSafetyPreconditions(req.Snapshot)
		}
		ev := evaluateOneOption(req, opt, keepCost, switchAloneFor(opt), ctxTokens, outTokens, granularity, metering, cacheState, margin)
		evaluated = append(evaluated, ev)

		if !ev.Eligible {
			continue
		}
		if best == nil {
			cp := ev
			best = &cp
			continue
		}
		if prefersCandidate(ev, *best) {
			cp := ev
			best = &cp
		}
	}

	if best == nil {
		fallback := evaluateOneOption(req, keepOpt, keepCost, nil, ctxTokens, outTokens, granularity, metering, cacheState, margin)
		fallback.Eligible = true
		best = &fallback
	}

	resultSwitchAlone := best.SwitchAloneCost
	if resultSwitchAlone == nil {
		resultSwitchAlone = defaultSwitchAloneCost
	}

	reasons := deriveReasons(req, *best, evaluated)
	snapDigest, err := req.Snapshot.CanonicalDigest()
	if err != nil {
		return JointSolveResult{}, err
	}
	decID, err := ComputeDecisionID(req.Snapshot.ScopeID, req.Snapshot.EventID, snapDigest, req.Snapshot.PolicyRevision, req.Snapshot.Arm.Arm)
	if err != nil {
		return JointSolveResult{}, err
	}

	shadowOnly := !req.Snapshot.Mode.CanMutate()
	if best.Candidate.Action == ActionRestore {
		shadowOnly = false
	}

	dec := Decision{
		SchemaVersion:       SchemaVersion,
		VocabularyVersion:   VocabularyVersion,
		VocabularyDigest:    VocabularyDigest(),
		DecisionID:          decID,
		ScopeID:             req.Snapshot.ScopeID,
		EventID:             req.Snapshot.EventID,
		SnapshotID:          req.Snapshot.SnapshotID,
		SnapshotDigest:      snapDigest,
		TriggerPoint:        req.Snapshot.TriggerPoint,
		Mode:                req.Snapshot.Mode,
		Arm:                 req.Snapshot.Arm,
		PolicyRevision:      req.Snapshot.PolicyRevision,
		SelectedCandidate:   best.Candidate,
		ReasonCodes:         reasons,
		TargetWorkingSetRev: req.Snapshot.WorkingSetRevision,
		Deadline:            now.Add(5 * time.Second),
		RequiredCaps:        best.Candidate.RequiredCaps,
		ShadowOnly:          shadowOnly,
		Summary:             RedactSummary(fmt.Sprintf("%s_%s_%s", req.Snapshot.Mode, req.Snapshot.Arm.Arm, best.Candidate.Action), 160),
		CreatedAt:           now,
	}
	if err := dec.Validate(); err != nil {
		return JointSolveResult{}, err
	}

	return JointSolveResult{
		Decision:         dec,
		Selected:         *best,
		Evaluated:        evaluated,
		BaselineKeepCost: keepCost,
		SwitchAloneCost:  resultSwitchAlone,
		ReasonCodes:      reasons,
	}, nil
}

func defaultSafetyPreconditions(snap ContextSnapshot) SafetyPreconditions {
	return SafetyPreconditions{
		ExpectedPlanHead:           snap.PlanHead,
		ExpectedAuthorityEpoch:     snap.AuthorityEpoch,
		ExpectedTaskGeneration:     snap.TaskGeneration,
		ExpectedWorkingSetRevision: snap.WorkingSetRevision,
		ExpectedBudgetRevision:     snap.BudgetRevision,
		RequiresNonStreaming:       true,
		RequiresCompleteToolGroups: true,
	}
}

func evaluateOneOption(
	req JointSolveRequest,
	opt JointOption,
	keepCost CostEstimate,
	switchAlone *CostEstimate,
	ctxTokens, outTokens, granularity int64,
	metering MeteringClass,
	cacheState CacheContinuity,
	margin float64,
) EvaluatedCandidate {
	costEst, rewriteTok, followCalls := priceOption(req, opt, ctxTokens, outTokens, granularity, metering, cacheState, &keepCost)
	reqCaps := opt.RequiredCaps
	if len(reqCaps) == 0 {
		reqCaps = RequiredCapabilitiesForAction(opt.Action)
	}
	conf := opt.Confidence
	if math.IsNaN(conf) || math.IsInf(conf, 0) || conf < 0 || conf > 1 {
		conf = 0
	}
	if conf == 0 {
		conf = 1.0
	}

	cand := Candidate{
		CandidateID:          opt.CandidateID,
		Action:               opt.Action,
		TargetModel:          opt.TargetModel,
		TargetEffort:         opt.TargetEffort,
		BlockOps:             slices.Clone(opt.BlockOps),
		RetainedPrefix:       Int64Range{Min: max(0, opt.SharedPrefixPreserved), Max: max(0, ctxTokens-opt.TokensRemoved)},
		PredictedFutureCalls: req.RemainingCalls,
		PredictedReuse:       Int64Range{Min: max(0, opt.SharedPrefixPreserved), Max: max(0, ctxTokens-opt.TokensRemoved)},
		EstimatedCost:        costEst,
		Confidence:           conf,
		Preconditions:        opt.Preconditions,
		FallbackAction:       ActionKeep,
		IsUnchanged:          opt.Action == ActionKeep,
		RequiredCaps:         slices.Clone(reqCaps),
	}

	ev := EvaluatedCandidate{
		Candidate:              cand,
		BaselineCost:           keepCost,
		SwitchAloneCost:        switchAlone,
		FirstCallRewriteTokens: rewriteTok,
		WarmFollowCalls:        followCalls,
		EstimatedTokensSaved:   max(0, opt.TokensRemoved) * max(1, req.RemainingCalls.Min),
	}

	if !validOptionScalars(opt) {
		ev.RejectionReason = ReasonUnsafeBoundary
		return ev
	}
	if err := cand.Validate(); err != nil {
		ev.RejectionReason = ReasonUnsafeBoundary
		return ev
	}

	// Hard ModeOff gate: only Keep (and Restore if needed) passes as unchanged.
	if req.Snapshot.Mode == ModeOff && opt.Action != ActionKeep && opt.Action != ActionRestore {
		ev.RejectionReason = ReasonModeOff
		return ev
	}

	// Factorial ArmMask check + joint decomposition check.
	if !req.Snapshot.Arm.AllowsAction(opt.Action) {
		ev.RejectionReason = ReasonArmDisallowed
		return ev
	}
	if opt.Action == ActionJointTransition {
		if !req.Snapshot.Arm.ModelTaper || !req.Snapshot.Arm.ContextManage {
			ev.RejectionReason = ReasonArmDisallowed
			return ev
		}
	}

	// Role and safety gates via Fari.
	if _, err := CheckRoleActionAllowed(req.Snapshot.Role, opt.Action, req.Snapshot.Mode); err != nil {
		if opt.Action != ActionKeep && opt.Action != ActionRestore {
			ev.RejectionReason = ReasonAuthorityDenied
			return ev
		}
	}

	// Always enforce capability checks and L0-pin/group-preservation invariants across ALL actions.
	if opt.Action != ActionKeep {
		if err := req.Capabilities.CheckAction(opt.Action); err != nil {
			ev.RejectionReason = ReasonCapabilityMissing
			return ev
		}
	}
	for _, bop := range opt.BlockOps {
		if bop.FromTier == TierL0 || !bop.PreservesGroup {
			ev.RejectionReason = ReasonPinProtected
			return ev
		}
	}

	// Only safe_invariant_actions (ActionEscalate, ActionRestore) may bypass boundary freezes and cooldowns.
	isSafeInvariant := opt.Action == ActionEscalate || opt.Action == ActionRestore
	if !isSafeInvariant && opt.Action != ActionKeep {
		if req.Snapshot.Mode.CanMutate() {
			if _, err := CheckMutationSafetyGate(MutationGateInput{
				Mode:             req.Snapshot.Mode,
				Arm:              req.Snapshot.Arm,
				Role:             req.Snapshot.Role,
				Action:           opt.Action,
				Streaming:        req.Streaming,
				PendingReview:    req.PendingReview,
				IncompleteGroup:  req.IncompleteGroup,
				CoverageGap:      !req.CoverageComplete || len(req.Snapshot.CoverageGaps) > 0,
				RestoreAvailable: req.RestoreAvailable,
			}); err != nil {
				ev.RejectionReason = ReasonUnsafeBoundary
				return ev
			}
		}
		if req.Streaming || req.PendingReview || req.IncompleteGroup || req.HasPendingAction {
			ev.RejectionReason = ReasonUnsafeBoundary
			return ev
		}
		if !req.CoverageComplete || len(req.Snapshot.CoverageGaps) > 0 {
			ev.RejectionReason = ReasonCoverageGap
			return ev
		}
		// Restore availability required for shortened admission and reversible context reductions.
		if (opt.Action == ActionAdmit || opt.Action == ActionDemote || opt.Action == ActionProject || opt.Action == ActionCompact || opt.Action == ActionRotate) && !req.RestoreAvailable {
			ev.RejectionReason = ReasonIrrecoverableSource
			return ev
		}
		// Call-metered cohort: default to no extra paid summary call unless explicitly allowed or hard window rescue.
		if metering == MeteringCall && opt.RequiresSummaryCall && !req.AllowCallMeteredSummary && !req.NeedsHardWindowRescue {
			ev.RejectionReason = ReasonCallMeteredGuard
			return ev
		}
		// Model pin and anti-oscillation cooldowns (never block upward rescue).
		if (opt.Action == ActionChangeModel || opt.Action == ActionJointTransition) && req.ActiveModelPinned && opt.TargetModel != "" && opt.TargetModel != req.CurrentModel {
			ev.RejectionReason = ReasonPinProtected
			return ev
		}
		if (opt.Action == ActionChangeModel || opt.Action == ActionChangeEffort || opt.Action == ActionJointTransition) &&
			req.ModelCooldownTurns > 0 && req.LastModelSwitchTurn > 0 && req.CurrentTurn > req.LastModelSwitchTurn &&
			req.CurrentTurn-req.LastModelSwitchTurn < req.ModelCooldownTurns {
			ev.RejectionReason = ReasonWarmShortTail
			return ev
		}
		if (opt.Action == ActionChangeModel || opt.Action == ActionJointTransition) &&
			req.MaxModelSwitches > 0 && req.RecentModelSwitches >= req.MaxModelSwitches {
			ev.RejectionReason = ReasonWarmShortTail
			return ev
		}
		if (opt.Action == ActionDemote || opt.Action == ActionProject || opt.Action == ActionCompact || opt.Action == ActionRotate) &&
			req.ContextCooldownTurns > 0 && req.LastContextTurn > 0 && req.CurrentTurn > req.LastContextTurn &&
			req.CurrentTurn-req.LastContextTurn < req.ContextCooldownTurns {
			ev.RejectionReason = ReasonWarmShortTail
			return ev
		}
	}

	// Safe invariant actions (Escalate / Restore) bypass cost break-even checks.
	if isSafeInvariant {
		ev.Eligible = true
		ev.PassedBreakEven = true
		return ev
	}

	if opt.Action == ActionKeep {
		ev.Eligible = true
		ev.PassedBreakEven = true
		return ev
	}

	// Unknown metering or unknown cache blocks speculative cost-saving reductions (except hard-window rescue).
	if (metering == MeteringUnknown || cacheState == CacheContinuityUnknown || costEst.UnknownPricing) && !req.NeedsHardWindowRescue {
		ev.RejectionReason = ReasonUnknownCostOrCache
		return ev
	}

	// No model or effort change merely to make pruning appear profitable:
	// joint transition must beat BOTH keep AND switch_alone!
	if opt.Action == ActionJointTransition && switchAlone != nil && !switchAlone.UnknownPricing {
		if costEst.TotalUnits >= switchAlone.TotalUnits-1e-9 {
			ev.RejectionReason = ReasonBreakEvenLoss
			return ev
		}
	}

	// Conservative 1.1x break-even guard: avoided cost > margin * incremental cost (ties -> keep).
	if costEst.ConservativeIncrementalValid() {
		avoided := costEst.ConservativeSave
		incr := costEst.ConservativeCost
		if incr <= 0 {
			if avoided > 1e-9 {
				ev.BreakEvenRatio = math.Inf(1)
				ev.PassedBreakEven = true
			} else {
				ev.RejectionReason = ReasonNoChange
				return ev
			}
		} else {
			ev.BreakEvenRatio = avoided / incr
			if avoided <= margin*incr {
				ev.RejectionReason = ReasonBreakEvenLoss
				return ev
			}
			ev.PassedBreakEven = true
		}
	}

	// Strict tie-breaker against Keep: must strictly improve total expected cost (or hard window rescue).
	if !req.NeedsHardWindowRescue && costEst.TotalUnits >= keepCost.TotalUnits-1e-9 {
		ev.RejectionReason = ReasonBreakEvenLoss
		return ev
	}

	ev.Eligible = true
	return ev
}

func (c CostEstimate) ConservativeIncrementalValid() bool {
	return !c.UnknownPricing && !math.IsNaN(c.ConservativeSave) && !math.IsNaN(c.ConservativeCost)
}

func priceOption(
	req JointSolveRequest,
	opt JointOption,
	ctxTokens, outTokens, granularity int64,
	metering MeteringClass,
	cacheState CacheContinuity,
	keepBaseline *CostEstimate,
) (est CostEstimate, rewriteTokens int64, warmFollowCalls int64) {
	calls := max(1, req.RemainingCalls.Min)
	if calls > 1 {
		warmFollowCalls = calls - 1
	}

	// Compute shared cache rewrite once starting from first differing serialized block,
	// excluding global system/tools prefix from conversation KV hit attribution.
	convContext := max(0, ctxTokens-req.SystemToolsPrefixTokens)
	if len(req.SerializedBlocks) > 0 {
		rewriteTokens = computeRewriteFromBlocks(req.SerializedBlocks, opt.BlockOps, granularity)
	} else if opt.Action != ActionKeep {
		preserved := min(convContext, max(0, opt.SharedPrefixPreserved))
		rewriteTokens = alignUp(max(0, convContext-preserved-opt.TokensRemoved), granularity)
	}

	targetModel := opt.TargetModel
	if targetModel == "" {
		targetModel = req.CurrentModel
	}

	if req.Pricing == nil || metering == MeteringUnknown || !validOptionScalars(opt) {
		est.UnknownPricing = true
		return est, rewriteTokens, warmFollowCalls
	}
	mp, ok := req.Pricing.Models[targetModel]
	if !ok || (mp.Metering != "" && mp.Metering != metering) || !validPricingRates(mp) {
		est.UnknownPricing = true
		return est, rewriteTokens, warmFollowCalls
	}
	if metering == MeteringCall {
		if mp.PerCallUnitUSD <= 0 {
			est.UnknownPricing = true
			return est, rewriteTokens, warmFollowCalls
		}
		summaryCalls := int64(0)
		if opt.RequiresSummaryCall {
			summaryCalls = 1
		}
		retrCalls := opt.ExpectedRetrievalCalls
		compCost := float64(summaryCalls) * mp.PerCallUnitUSD
		retrCost := retrCalls * mp.PerCallUnitUSD
		reworkCost := opt.ExpectedReworkProb * opt.ReworkPenaltyUSD
		infCost := float64(calls) * mp.PerCallUnitUSD
		total := infCost + compCost + retrCost + reworkCost
		est = CostEstimate{
			InferenceUnits:  infCost,
			CompactionUnits: compCost,
			RetrievalUnits:  retrCost,
			ReworkUnits:     reworkCost,
			TotalUnits:      total,
			FirstCallUnits:  mp.PerCallUnitUSD + compCost,
			WarmFollowUnits: float64(warmFollowCalls) * mp.PerCallUnitUSD,
		}
		if keepBaseline != nil {
			est.ConservativeSave = max(0, keepBaseline.TotalUnits-infCost)
			est.ConservativeCost = compCost + retrCost + reworkCost
		}
		return est, rewriteTokens, warmFollowCalls
	}

	// Token-metered pricing: separate first changed call from warm follow-ups.
	reducedConv := max(0, convContext-opt.TokensRemoved)
	sysTokens := max(0, req.SystemToolsPrefixTokens)

	var firstUncached, firstCacheRead, firstCacheWrite int64
	var followUncached, followCacheRead int64

	switch {
	case opt.Action == ActionKeep:
		if cacheState == CacheContinuityWarm {
			firstCacheRead = convContext + sysTokens
			followCacheRead = convContext + sysTokens
		} else {
			firstUncached = convContext
			firstCacheRead = sysTokens
			followCacheRead = convContext + sysTokens
		}
	case (opt.Action == ActionChangeModel || opt.Action == ActionJointTransition) && !opt.CacheSurvivesSwitch && targetModel != req.CurrentModel:
		// Directional cache miss on incompatible model switch: rewrite entire conversation suffix once.
		firstUncached = reducedConv
		firstCacheRead = sysTokens
		followCacheRead = reducedConv + sysTokens
	case cacheState == CacheContinuityWarm:
		// Warm tail edit: preserved prefix before first differing block stays cached; changed suffix rewritten once.
		preserved := max(0, reducedConv-rewriteTokens)
		firstCacheRead = preserved + sysTokens
		firstCacheWrite = rewriteTokens
		followCacheRead = reducedConv + sysTokens
	default:
		// Cold or unknown: first request pays uncached on reduced conversation, follow-ups read cache.
		firstUncached = reducedConv
		firstCacheRead = sysTokens
		followCacheRead = reducedConv + sysTokens
	}

	callCost := func(uncached, cr, cw, outTok int64) float64 {
		c := (float64(uncached)*mp.UncachedInputPer1M +
			float64(cr)*mp.CacheReadPer1M +
			float64(cw)*mp.CacheWritePer1M +
			float64(outTok)*mp.OutputPer1M) / 1_000_000.0
		if mp.CallFloorUSD > 0 && mp.CallFloorUSD > c {
			return mp.CallFloorUSD
		}
		return c
	}

	firstCallCost := callCost(firstUncached, firstCacheRead, firstCacheWrite, outTokens)
	followPerCall := callCost(followUncached, followCacheRead, 0, outTokens)
	warmFollowTotal := float64(warmFollowCalls) * followPerCall

	// Separate cache-write / rewrite surcharge relative to warm read.
	cachePenalty := float64(firstCacheWrite)*mp.CacheWritePer1M/1_000_000.0 +
		float64(firstUncached)*mp.UncachedInputPer1M/1_000_000.0
	if opt.Action == ActionKeep && cacheState == CacheContinuityCold {
		cachePenalty = float64(firstUncached) * mp.UncachedInputPer1M / 1_000_000.0
	}

	var compactionCost float64
	if opt.RequiresSummaryCall {
		compactionCost = callCost(opt.SummaryInputTokens, 0, 0, opt.SummaryOutputTokens)
	}
	retrievalCost := opt.ExpectedRetrievalCalls * callCost(opt.RetrievalTokensPerCall, 0, 0, outTokens/2)
	reworkCost := opt.ExpectedReworkProb * opt.ReworkPenaltyUSD

	infCost := firstCallCost + warmFollowTotal
	total := infCost + compactionCost + retrievalCost + reworkCost

	est = CostEstimate{
		InferenceUnits:  infCost,
		CacheUnits:      cachePenalty,
		CompactionUnits: compactionCost,
		RetrievalUnits:  retrievalCost,
		ReworkUnits:     reworkCost,
		TotalUnits:      total,
		FirstCallUnits:  firstCallCost + compactionCost,
		WarmFollowUnits: warmFollowTotal,
	}

	if keepBaseline != nil {
		// Conservative avoided cost = savings on steady inference calls;
		// conservative incremental cost = compaction + retrieval + rework + first-call cache rewrite penalty above baseline first call.
		steadyAvoided := max(0, keepBaseline.InferenceUnits-infCost)
		rewriteDelta := max(0, cachePenalty-keepBaseline.CacheUnits)
		est.ConservativeSave = steadyAvoided + rewriteDelta // avoid double-subtracting rewriteDelta inside steadyAvoided
		if steadyAvoided > 0 && rewriteDelta > 0 {
			// Separate gross token savings from first-call rewrite penalty cleanly:
			grossInfSave := max(0, keepBaseline.WarmFollowUnits-warmFollowTotal) + max(0, (keepBaseline.FirstCallUnits-keepBaseline.CacheUnits)-(firstCallCost-cachePenalty))
			est.ConservativeSave = max(0, grossInfSave)
			est.ConservativeCost = compactionCost + retrievalCost + reworkCost + rewriteDelta
		} else {
			est.ConservativeSave = steadyAvoided
			est.ConservativeCost = compactionCost + retrievalCost + reworkCost
		}
	}
	return est, rewriteTokens, warmFollowCalls
}

func computeRewriteFromBlocks(blocks []SerializedBlock, ops []BlockOp, granularity int64) int64 {
	changedAfter := make(map[string]int64, len(ops))
	for _, op := range ops {
		if op.Op != BlockOpKeep && op.Op != BlockOpPromote {
			changedAfter[op.BlockID] = max(0, op.AfterTokens)
		}
	}
	firstIdx := -1
	for i, b := range blocks {
		if _, modified := changedAfter[b.BlockID]; modified || b.Changed {
			firstIdx = i
			break
		}
	}
	if firstIdx < 0 {
		return 0
	}
	var suffixTokens int64
	for i := firstIdx; i < len(blocks); i++ {
		if afterTok, modified := changedAfter[blocks[i].BlockID]; modified {
			suffixTokens += afterTok
		} else {
			suffixTokens += max(0, blocks[i].Tokens)
		}
	}
	return alignUp(suffixTokens, granularity)
}

func validPricingRates(mp ModelPricing) bool {
	for _, r := range []float64{
		mp.UncachedInputPer1M, mp.CacheReadPer1M, mp.CacheWritePer1M,
		mp.OutputPer1M, mp.ThinkingPer1M, mp.CallFloorUSD, mp.PerCallUnitUSD,
	} {
		if math.IsNaN(r) || math.IsInf(r, 0) || r < 0 {
			return false
		}
	}
	return true
}

func validOptionScalars(opt JointOption) bool {
	if opt.TokensRemoved < 0 || opt.SharedPrefixPreserved < 0 ||
		opt.SummaryInputTokens < 0 || opt.SummaryOutputTokens < 0 ||
		opt.RetrievalTokensPerCall < 0 || opt.FirstDifferingBlockIdx < 0 {
		return false
	}
	for _, v := range []float64{
		opt.ExpectedRetrievalCalls, opt.ExpectedReworkProb, opt.ReworkPenaltyUSD,
	} {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return false
		}
	}
	if opt.ExpectedReworkProb > 1 {
		return false
	}
	if math.IsNaN(opt.Confidence) || math.IsInf(opt.Confidence, 0) || opt.Confidence < 0 || opt.Confidence > 1 {
		return false
	}
	return true
}

func alignUp(v, gran int64) int64 {
	if v <= 0 || gran <= 1 {
		return max(0, v)
	}
	rem := v % gran
	if rem == 0 {
		return v
	}
	return v + (gran - rem)
}

func prefersCandidate(a, b EvaluatedCandidate) bool {
	// Upward distress/restore wins over Keep when eligible.
	aRescue := a.Candidate.Action == ActionEscalate || a.Candidate.Action == ActionRestore
	bRescue := b.Candidate.Action == ActionEscalate || b.Candidate.Action == ActionRestore
	if aRescue != bRescue {
		return aRescue
	}
	diff := a.Candidate.EstimatedCost.TotalUnits - b.Candidate.EstimatedCost.TotalUnits
	if math.Abs(diff) <= 1e-9 {
		// Tie -> Keep!
		if a.Candidate.Action == ActionKeep && b.Candidate.Action != ActionKeep {
			return true
		}
		if b.Candidate.Action == ActionKeep && a.Candidate.Action != ActionKeep {
			return false
		}
		return a.Candidate.CandidateID < b.Candidate.CandidateID
	}
	return diff < 0
}

func deriveReasons(req JointSolveRequest, chosen EvaluatedCandidate, evaluated []EvaluatedCandidate) []ReasonCode {
	if req.Snapshot.Mode == ModeOff {
		return []ReasonCode{ReasonModeOff}
	}
	switch chosen.Candidate.Action {
	case ActionEscalate:
		return []ReasonCode{ReasonEscalationRescue}
	case ActionRestore:
		return []ReasonCode{ReasonRestoreRequested}
	case ActionKeep:
		if req.DistressActive {
			return []ReasonCode{ReasonReworkDetected}
		}
		if !req.CoverageComplete || len(req.Snapshot.CoverageGaps) > 0 {
			return []ReasonCode{ReasonCoverageGap}
		}
		if req.CacheState == CacheContinuityUnknown || req.Metering == MeteringUnknown {
			return []ReasonCode{ReasonUnknownCostOrCache}
		}
		for _, ev := range evaluated {
			if !ev.Eligible && ev.RejectionReason != "" && ev.Candidate.Action != ActionKeep {
				return []ReasonCode{ev.RejectionReason}
			}
		}
		if req.Snapshot.Mode == ModeShadow {
			return []ReasonCode{ReasonShadowOnly}
		}
		return []ReasonCode{ReasonNoChange}
	default:
		if chosen.PassedBreakEven {
			if req.Snapshot.Mode == ModeShadow {
				return []ReasonCode{ReasonBreakEvenWin, ReasonShadowOnly}
			}
			return []ReasonCode{ReasonBreakEvenWin}
		}
		return []ReasonCode{ReasonOK}
	}
}
