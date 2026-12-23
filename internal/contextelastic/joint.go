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

	if len(req.Options) > 128 || len(req.SerializedBlocks) > 512 {
		return JointSolveResult{}, fmt.Errorf("%w: joint solver input exceeds Fari bounds (options=%d, blocks=%d)", ErrInvalidRecord, len(req.Options), len(req.SerializedBlocks))
	}
	keepOpt := JointOption{
		CandidateID: "cand_keep", Action: ActionKeep, TargetModel: req.CurrentModel,
		TargetEffort: req.CurrentEffort, Confidence: 1.0, Preconditions: defaultSafetyPreconditions(req.Snapshot),
	}
	toFariOpt := func(opt JointOption, checkCand bool) (F5JointOptionIn, error) {
		if len(opt.BlockOps) > 256 {
			return F5JointOptionIn{}, fmt.Errorf("%w: block_ops length %d exceeds 256", ErrInvalidRecord, len(opt.BlockOps))
		}
		if opt.Preconditions.ExpectedPlanHead == "" {
			opt.Preconditions = defaultSafetyPreconditions(req.Snapshot)
		}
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
		candStaticValid := true
		if checkCand {
			probeCand := Candidate{
				CandidateID: opt.CandidateID, Action: opt.Action, TargetModel: opt.TargetModel, TargetEffort: opt.TargetEffort,
				BlockOps: opt.BlockOps, RetainedPrefix: Int64Range{Min: max(0, opt.SharedPrefixPreserved), Max: max(0, ctxTokens-opt.TokensRemoved)},
				PredictedFutureCalls: req.RemainingCalls, PredictedReuse: Int64Range{Min: max(0, opt.SharedPrefixPreserved), Max: max(0, ctxTokens-opt.TokensRemoved)},
				Confidence: conf, Preconditions: opt.Preconditions, FallbackAction: ActionKeep, IsUnchanged: opt.Action == ActionKeep, RequiredCaps: reqCaps,
			}
			candStaticValid = probeCand.Validate() == nil
		}
		armAllows := req.Snapshot.Arm.AllowsAction(opt.Action)
		roleAllowed, capsOK, mutOK := true, true, true
		if opt.Action != ActionKeep && armAllows {
			_, roleErr := CheckRoleActionAllowed(req.Snapshot.Role, opt.Action, req.Snapshot.Mode)
			roleAllowed = roleErr == nil
			capsOK = req.Capabilities.CheckAction(opt.Action) == nil
			if req.Snapshot.Mode.CanMutate() && opt.Action != ActionEscalate && opt.Action != ActionRestore {
				_, mutErr := CheckMutationSafetyGate(MutationGateInput{
					Mode: req.Snapshot.Mode, Arm: req.Snapshot.Arm, Role: req.Snapshot.Role, Action: opt.Action,
					Streaming: req.Streaming, PendingReview: req.PendingReview, IncompleteGroup: req.IncompleteGroup,
					CoverageGap: !req.CoverageComplete || len(req.Snapshot.CoverageGaps) > 0, RestoreAvailable: req.RestoreAvailable,
				})
				mutOK = mutErr == nil
			}
		}
		bops := make([]F5BlockOpRewriteIn, 0, len(opt.BlockOps))
		for _, bop := range opt.BlockOps {
			bops = append(bops, F5BlockOpRewriteIn{
				BlockId: fariUtf8(bop.BlockID, 128), Op: fariUtf8(string(bop.Op), 32),
				AfterTokens: bop.AfterTokens, FromTier: fariUtf8(string(bop.FromTier), 16), PreservesGroup: bop.PreservesGroup,
			})
		}
		return F5JointOptionIn{
			CandidateId: fariUtf8(opt.CandidateID, 128), Action: fariUtf8(string(opt.Action), 32),
			TargetModel: fariUtf8(opt.TargetModel, 128), TargetEffort: fariUtf8(opt.TargetEffort, 64),
			BlockOps: bops, TokensRemoved: opt.TokensRemoved, SharedPrefixPreserved: opt.SharedPrefixPreserved,
			FirstDifferingBlockIdx: int64(opt.FirstDifferingBlockIdx), RequiresSummaryCall: opt.RequiresSummaryCall,
			SummaryInputTokens: opt.SummaryInputTokens, SummaryOutputTokens: opt.SummaryOutputTokens,
			ExpectedRetrievalCalls: opt.ExpectedRetrievalCalls, RetrievalTokensPerCall: opt.RetrievalTokensPerCall,
			ExpectedReworkProb: opt.ExpectedReworkProb, ReworkPenaltyUsd: opt.ReworkPenaltyUSD,
			CacheSurvivesSwitch: opt.CacheSurvivesSwitch, UpwardRescue: opt.UpwardRescue, Confidence: opt.Confidence,
			CandStaticValid: candStaticValid, ArmAllows: armAllows,
			RoleAllowed: roleAllowed, CapsOk: capsOK, MutGateOk: mutOK,
		}, nil
	}

	var models []F5ModelPricingIn
	if req.Pricing != nil {
		seenModels := make(map[string]struct{}, 4)
		addModel := func(name string) {
			if name == "" {
				return
			}
			if _, dup := seenModels[name]; dup {
				return
			}
			if mp, ok := req.Pricing.Models[name]; ok {
				seenModels[name] = struct{}{}
				fmp := toFariModelPricing(mp)
				fmp.Model = fariUtf8(name, 128)
				models = append(models, fmp)
			}
		}
		addModel(req.CurrentModel)
		for _, opt := range req.Options {
			addModel(opt.TargetModel)
		}
		if req.SwitchAloneReferenceOption != nil {
			addModel(req.SwitchAloneReferenceOption.TargetModel)
		}
		if len(models) > 128 {
			return JointSolveResult{}, fmt.Errorf("%w: referenced models %d exceeds 128", ErrInvalidRecord, len(models))
		}
	}
	serBlocks := make([]F5SerBlockIn, 0, len(req.SerializedBlocks))
	for _, b := range req.SerializedBlocks {
		serBlocks = append(serBlocks, F5SerBlockIn{BlockId: fariUtf8(b.BlockID, 128), Tokens: b.Tokens, Changed: b.Changed})
	}
	fKeep, err := toFariOpt(keepOpt, false)
	if err != nil {
		return JointSolveResult{}, err
	}
	fOpts := make([]F5JointOptionIn, 0, len(req.Options))
	for _, opt := range req.Options {
		fo, oErr := toFariOpt(opt, true)
		if oErr != nil {
			return JointSolveResult{}, oErr
		}
		fOpts = append(fOpts, fo)
	}
	solveIn := F5JointSolveInput{
		Mode: fariUtf8(string(req.Snapshot.Mode), 32), ModeCanMutate: req.Snapshot.Mode.CanMutate(),
		ArmModelTaper: req.Snapshot.Arm.ModelTaper, ArmContextManage: req.Snapshot.Arm.ContextManage,
		CurrentModel: fariUtf8(req.CurrentModel, 128), CurrentEffort: fariUtf8(req.CurrentEffort, 64),
		ActiveModelPinned: req.ActiveModelPinned, CtxTokens: ctxTokens, OutTokens: outTokens,
		Granularity: granularity, SystemToolsPrefixTokens: req.SystemToolsPrefixTokens,
		Metering: fariUtf8(string(metering), 32), CacheState: fariUtf8(string(cacheState), 32),
		RemainingCallsMin: req.RemainingCalls.Min, BreakEvenMargin: margin, DistressActive: req.DistressActive,
		NeedsHardWindowRescue: req.NeedsHardWindowRescue, CoverageComplete: req.CoverageComplete,
		HasCoverageGaps: len(req.Snapshot.CoverageGaps) > 0, Streaming: req.Streaming, PendingReview: req.PendingReview,
		IncompleteGroup: req.IncompleteGroup, RestoreAvailable: req.RestoreAvailable, HasPendingAction: req.HasPendingAction,
		CurrentTurn: req.CurrentTurn, LastModelSwitchTurn: req.LastModelSwitchTurn, LastContextTurn: req.LastContextTurn,
		ModelCooldownTurns: req.ModelCooldownTurns, ContextCooldownTurns: req.ContextCooldownTurns,
		RecentModelSwitches: int64(req.RecentModelSwitches), MaxModelSwitches: int64(req.MaxModelSwitches),
		AllowCallMeteredSummary: req.AllowCallMeteredSummary, HasPricing: req.Pricing != nil,
		Models: models, SerializedBlocks: serBlocks, KeepOpt: fKeep, Options: fOpts,
	}
	if req.SwitchAloneReferenceOption != nil {
		solveIn.HasSwitchAloneRef = true
		fSA, saErr := toFariOpt(*req.SwitchAloneReferenceOption, false)
		if saErr != nil {
			return JointSolveResult{}, saErr
		}
		solveIn.SwitchAloneRef = fSA
	}
	sol, err := TryF5SolveJointOptions(solveIn)
	if err != nil {
		return JointSolveResult{}, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	fromCost := func(c F5CostEstData) CostEstimate {
		return CostEstimate{
			InferenceUnits: c.InferenceUnits, CacheUnits: c.CacheUnits, CompactionUnits: c.CompactionUnits,
			RetrievalUnits: c.RetrievalUnits, ReworkUnits: c.ReworkUnits, TotalUnits: c.TotalUnits,
			FirstCallUnits: c.FirstCallUnits, WarmFollowUnits: c.WarmFollowUnits,
			ConservativeSave: c.ConservativeSave, ConservativeCost: c.ConservativeCost, UnknownPricing: c.UnknownPricing,
		}
	}
	fromEval := func(fe F5JointEvalOut) EvaluatedCandidate {
		opt := keepOpt
		if !fe.IsSynthesizedKeep && fe.OptionIdx >= 0 && int(fe.OptionIdx) < len(req.Options) {
			opt = req.Options[fe.OptionIdx]
		}
		if opt.Preconditions.ExpectedPlanHead == "" {
			opt.Preconditions = defaultSafetyPreconditions(req.Snapshot)
		}
		reqCaps := opt.RequiredCaps
		if len(reqCaps) == 0 {
			reqCaps = RequiredCapabilitiesForAction(opt.Action)
		}
		ratio := fe.BreakEvenRatio
		if fe.BreakEvenInf {
			ratio = math.Inf(1)
		}
		var saPtr *CostEstimate
		if fe.HasSwitchAlone {
			sc := fromCost(fe.SwitchAloneCost)
			saPtr = &sc
		}
		return EvaluatedCandidate{
			Candidate: Candidate{
				CandidateID: opt.CandidateID, Action: opt.Action, TargetModel: opt.TargetModel, TargetEffort: opt.TargetEffort,
				BlockOps: slices.Clone(opt.BlockOps), RetainedPrefix: Int64Range{Min: max(0, opt.SharedPrefixPreserved), Max: max(0, ctxTokens-opt.TokensRemoved)},
				PredictedFutureCalls: req.RemainingCalls, PredictedReuse: Int64Range{Min: max(0, opt.SharedPrefixPreserved), Max: max(0, ctxTokens-opt.TokensRemoved)},
				EstimatedCost: fromCost(fe.EstimatedCost), Confidence: fe.Confidence, Preconditions: opt.Preconditions,
				FallbackAction: ActionKeep, IsUnchanged: opt.Action == ActionKeep, RequiredCaps: slices.Clone(reqCaps),
			},
			Eligible: fe.Eligible, RejectionReason: ReasonCode(fe.RejectionReason), BaselineCost: fromCost(fe.BaselineCost),
			SwitchAloneCost: saPtr, FirstCallRewriteTokens: fe.FirstCallRewriteTokens, WarmFollowCalls: fe.WarmFollowCalls,
			BreakEvenRatio: ratio, PassedBreakEven: fe.PassedBreakEven, EstimatedTokensSaved: fe.EstimatedTokensSaved,
		}
	}
	evaluated := make([]EvaluatedCandidate, len(sol.Evaluated))
	for i, fe := range sol.Evaluated {
		evaluated[i] = fromEval(fe)
	}
	best := fromEval(sol.Selected)
	keepCost := fromCost(sol.BaselineKeepCost)
	var resultSwitchAlone *CostEstimate
	if sol.HasSwitchAloneCost {
		sc := fromCost(sol.SwitchAloneCost)
		resultSwitchAlone = &sc
	}
	reasons := make([]ReasonCode, len(sol.ReasonCodes))
	for i, rc := range sol.ReasonCodes {
		reasons[i] = ReasonCode(rc)
	}
	snapDigest, err := req.Snapshot.CanonicalDigest()
	if err != nil {
		return JointSolveResult{}, err
	}
	decID, err := ComputeDecisionID(req.Snapshot.ScopeID, req.Snapshot.EventID, snapDigest, req.Snapshot.PolicyRevision, req.Snapshot.Arm.Arm)
	if err != nil {
		return JointSolveResult{}, err
	}
	shadowOnly := !req.Snapshot.Mode.CanMutate() && best.Candidate.Action != ActionRestore
	dec := Decision{
		SchemaVersion: SchemaVersion, VocabularyVersion: VocabularyVersion, VocabularyDigest: VocabularyDigest(),
		DecisionID: decID, ScopeID: req.Snapshot.ScopeID, EventID: req.Snapshot.EventID,
		SnapshotID: req.Snapshot.SnapshotID, SnapshotDigest: snapDigest, TriggerPoint: req.Snapshot.TriggerPoint,
		Mode: req.Snapshot.Mode, Arm: req.Snapshot.Arm, PolicyRevision: req.Snapshot.PolicyRevision,
		SelectedCandidate: best.Candidate, ReasonCodes: reasons, TargetWorkingSetRev: req.Snapshot.WorkingSetRevision,
		Deadline: now.Add(5 * time.Second), RequiredCaps: best.Candidate.RequiredCaps, ShadowOnly: shadowOnly,
		Summary: RedactSummary(fmt.Sprintf("%s_%s_%s", req.Snapshot.Mode, req.Snapshot.Arm.Arm, best.Candidate.Action), 160), CreatedAt: now,
	}
	if err := dec.Validate(); err != nil {
		return JointSolveResult{}, err
	}
	return JointSolveResult{
		Decision: dec, Selected: best, Evaluated: evaluated,
		BaselineKeepCost: keepCost, SwitchAloneCost: resultSwitchAlone, ReasonCodes: reasons,
	}, nil
}

func defaultSafetyPreconditions(snap ContextSnapshot) SafetyPreconditions {
	return SafetyPreconditions{
		ExpectedPlanHead: snap.PlanHead, ExpectedAuthorityEpoch: snap.AuthorityEpoch,
		ExpectedTaskGeneration: snap.TaskGeneration, ExpectedWorkingSetRevision: snap.WorkingSetRevision,
		ExpectedBudgetRevision: snap.BudgetRevision, RequiresNonStreaming: true, RequiresCompleteToolGroups: true,
	}
}

func (c CostEstimate) ConservativeIncrementalValid() bool {
	return !c.UnknownPricing && !math.IsNaN(c.ConservativeSave) && !math.IsNaN(c.ConservativeCost)
}

func computeRewriteFromBlocks(blocks []SerializedBlock, ops []BlockOp, granularity int64) int64 {
	if len(blocks) <= 512 && len(ops) <= 256 {
		fb := make([]F5SerBlockIn, len(blocks))
		for i, b := range blocks {
			fb[i] = F5SerBlockIn{BlockId: fariUtf8(b.BlockID, 128), Tokens: b.Tokens, Changed: b.Changed}
		}
		fo := make([]F5BlockOpRewriteIn, len(ops))
		for i, op := range ops {
			fo[i] = F5BlockOpRewriteIn{BlockId: fariUtf8(op.BlockID, 128), Op: fariUtf8(string(op.Op), 32), AfterTokens: op.AfterTokens}
		}
		if v, err := TryF5ComputeRewriteFromBlocks(fb, fo, granularity); err == nil {
			return v
		}
	}
	changedAfter := make(map[string]int64, len(ops))
	for _, op := range ops {
		if op.Op != BlockOpKeep && op.Op != BlockOpPromote {
			changedAfter[op.BlockID] = max(int64(0), op.AfterTokens)
		}
	}
	firstDiff := -1
	for i, b := range blocks {
		if _, ok := changedAfter[b.BlockID]; ok || b.Changed {
			firstDiff = i
			break
		}
	}
	if firstDiff < 0 {
		return 0
	}
	var sum int64
	for i := firstDiff; i < len(blocks); i++ {
		if after, ok := changedAfter[blocks[i].BlockID]; ok {
			sum += after
		} else {
			sum += max(int64(0), blocks[i].Tokens)
		}
	}
	if granularity > 1 && sum > 0 {
		if r := sum % granularity; r != 0 {
			sum += granularity - r
		}
	}
	return sum
}
