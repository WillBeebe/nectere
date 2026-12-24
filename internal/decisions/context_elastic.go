package decisions

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/decisions/internal/ceadaptf5"
)

const (
	// Canonical hook names for resident Context Elasticity observations.
	HookContextElasticAdmission = "context_elastic_admission"
	HookContextElasticValue     = "context_elastic_value"
	HookContextElasticTaper     = "context_elastic_taper"
	HookContextElasticRestore   = "context_elastic_restore"
	HookContextElasticAffinity  = "context_elastic_affinity"
	HookContextElasticArbiter   = "context_elastic_arbiter"

	// EnvContextElasticMode configures Context Elasticity rollout mode.
	// Unset/empty defaults to ModeShadow (Q10: observation-only shadow mode);
	// explicit "off" or unknown values resolve fail-safe to contextelastic.ModeOff.
	EnvContextElasticMode = "NECTERE_CONTEXT_ELASTIC_MODE"

	// DefaultContextElasticMode is the default rollout mode when EnvContextElasticMode
	// is unset (Q10: observation-only shadow mode with zero outbound mutations).
	DefaultContextElasticMode = contextelastic.ModeShadow

	// DefaultContextElasticMinConfidence is the minimum specialist probability
	// required before falling back to the deterministic local reference.
	DefaultContextElasticMinConfidence = 0.50

	// DefaultContextElasticTimeout bounds each resident Fari evaluation call.
	DefaultContextElasticTimeout = 50 * time.Millisecond

	// DefaultContextElasticMaxBatch caps resident specialist calls per batch.
	DefaultContextElasticMaxBatch = 64

	// MaxContextElasticBatchCap is the hard upper bound on resident batch calls.
	MaxContextElasticBatchCap = 512

	// ContextElasticFallbackModelID tags observations handled by local fallback.
	ContextElasticFallbackModelID = "deterministic-local-fallback"
)

var (
	cogitamusContextAdmissionModel = cogitamus.ContextAdmissionModelID()
	cogitamusContextValueModel     = cogitamus.ContextValueModelID()
	cogitamusContextTaperModel     = cogitamus.ContextTaperModelID()
	cogitamusContextRestoreModel   = cogitamus.ContextRestoreModelID()
	cogitamusContextAffinityModel  = cogitamus.ContextAffinityModelID()
	cogitamusContextArbiterV2Model = cogitamus.ContextArbiterV2ModelID()

	fallbackSeq atomic.Uint64

	// Compile-time check: ContextElasticBackend satisfies contextelastic.BlockValueScorer.
	_ contextelastic.BlockValueScorer = ContextElasticBackend{}
)

// ContextElasticMode resolves the Context Elasticity rollout mode from
// NECTERE_CONTEXT_ELASTIC_MODE, defaulting to ModeShadow when unset/empty (Q10)
// and failing safe to contextelastic.ModeOff for unknown values.
func ContextElasticMode() contextelastic.Mode {
	envVal := strings.ToLower(strings.TrimSpace(os.Getenv(EnvContextElasticMode)))
	if envVal == "" {
		return DefaultContextElasticMode
	}
	raw := contextelastic.Mode(envVal)
	if !raw.Valid() {
		return contextelastic.ModeOff
	}
	return raw
}

// contextElasticHooks enables deterministic in-process fault injection in tests
// (timeouts, panics, non-finite outputs, bad frames, and low confidence).
type contextElasticHooks struct {
	admission func(context.Context, cogitamus.ContextAdmissionInput) (cogitamus.ContextAdmissionResult, error)
	value     func(context.Context, cogitamus.ContextValueInput) (cogitamus.ContextValueResult, error)
	taper     func(context.Context, cogitamus.ContextTaperInput) (cogitamus.ContextTaperResult, error)
	restore   func(context.Context, cogitamus.ContextRestoreInput) (cogitamus.ContextRestoreResult, error)
	affinity  func(context.Context, cogitamus.ContextAffinityInput) (cogitamus.ContextAffinityResult, error)
	arbiter   func(context.Context, cogitamus.ContextArbiterV2Input) (cogitamus.ContextArbiterV2Result, error)
}

// ContextElasticBackend mirrors TaperBackend for the 6 resident Context
// Elasticity specialists in internal/cogitamus. It works with Runner == nil,
// NEVER silently falls back to Runner.EvaluateSync, optionally persists
// redacted observations asynchronously when Runner != nil, and degrades to a
// deterministic local fallback on invalid inputs, timeout, panic, non-finite
// outputs, bad frames, or low confidence.
type ContextElasticBackend struct {
	Runner        *ShadowRunner
	Resident      bool
	Mode          contextelastic.Mode
	MinConfidence float64
	CallTimeout   time.Duration
	MaxBatch      int
	hooks         *contextElasticHooks
}

var contextElasticWarmOnce sync.Once

// warmContextElasticResidentOnce parses embedded specialist weights and
// initializes Fari peer keys once outside the per-call evaluation timeout.
func warmContextElasticResidentOnce() {
	contextElasticWarmOnce.Do(func() {
		_, _ = cogitamus.ContextAdmission(cogitamus.ContextAdmissionInput{})
		_, _ = cogitamus.ContextValue(cogitamus.ContextValueInput{})
		_, _ = cogitamus.ContextTaper(cogitamus.ContextTaperInput{})
		_, _ = cogitamus.ContextRestore(cogitamus.ContextRestoreInput{})
		_, _ = cogitamus.ContextAffinity(cogitamus.ContextAffinityInput{})
		_, _ = cogitamus.ContextArbitrateV2(cogitamus.ContextArbiterV2Input{})
	})
}

// NewContextElasticBackend constructs a ContextElasticBackend seeded from ContextElasticMode().
func NewContextElasticBackend(runner *ShadowRunner, resident bool) ContextElasticBackend {
	if resident {
		warmContextElasticResidentOnce()
	}
	return ContextElasticBackend{
		Runner:        runner,
		Resident:      resident,
		Mode:          ContextElasticMode(),
		MinConfidence: DefaultContextElasticMinConfidence,
		CallTimeout:   DefaultContextElasticTimeout,
		MaxBatch:      DefaultContextElasticMaxBatch,
	}
}

// Available reports true because deterministic local fallback operates without
// an external decision runner.
func (b ContextElasticBackend) Available() bool { return true }

// ContextElasticAdmissionInput adapts contextelastic admission inputs for context_admission_v1.
type ContextElasticAdmissionInput struct {
	Policy        contextelastic.AdmissionPolicy
	Snapshot      contextelastic.ContextSnapshot
	Live          contextelastic.AdmissionLiveState
	Request       contextelastic.AdmissionRequest
	Budget        *contextelastic.BudgetNodeSnapshot
	IsToolGeneric bool
}

// ContextElasticAdmissionResult bundles the adapted AdmissionPreview, SyncDecisionResult, and fallback state.
type ContextElasticAdmissionResult struct {
	Decision       SyncDecisionResult
	Preview        contextelastic.AdmissionPreview
	Specialist     *cogitamus.ContextAdmissionResult
	FallbackReason contextelastic.ReasonCode
	FallbackUsed   bool
}

// ContextElasticValueResult adapts context_value_v1 output into BlockValueScore.
type ContextElasticValueResult struct {
	Decision       SyncDecisionResult
	Score          contextelastic.BlockValueScore
	Specialist     *cogitamus.ContextValueResult
	FallbackReason contextelastic.ReasonCode
	FallbackUsed   bool
}

// ContextElasticBatchOptions bounds resident specialist evaluations per batch.
type ContextElasticBatchOptions struct {
	MaxResidentBlocks int
	Deadline          time.Duration
	FallbackScorer    contextelastic.BlockValueScorer
}

// ContextElasticValueBatchResult returns bounded batch block scores and counts.
type ContextElasticValueBatchResult struct {
	Decision       SyncDecisionResult
	Scores         []contextelastic.BlockValueScore
	ProcessedCount int
	ResidentCount  int
	FallbackCount  int
	LatencyMs      int64
	FallbackReason contextelastic.ReasonCode
	Bounded        bool
	FallbackUsed   bool
}

// ContextElasticTaperInput adapts contextelastic state for context_taper_v1.
type ContextElasticTaperInput struct {
	Snapshot             contextelastic.ContextSnapshot
	Capabilities         contextelastic.HostCapabilities
	CacheState           contextelastic.CacheContinuity
	RemainingCalls       contextelastic.Int64Range
	Budget               *contextelastic.BudgetNodeSnapshot
	TaskCostTier         string
	BudgetRemainingPct   float64
	QuotaRemainingPct    float64
	CacheBustUSD         float64
	ExpectedSavingsUSD   float64
	BreakEvenMargin      float64
	DormantTokens        int64
	DormantBlockCount    int
	RecentErrorCount     int
	DissentCount         int
	QuotaRecent429s      int
	GraphDifficultyPrior int
	CachePreserved       bool
	GenRework            bool
	BudgetConfigured     bool
	QuotaConfigured      bool
	QuotaCongested       bool
	Streaming            bool
	PendingReview        bool
	IncompleteGroup      bool
	AtIdleBoundary       bool
	CleanLease           bool
	RestoreAvailable     bool
}

// ContextElasticTaperResult adapts context_taper_v1 back to contextelastic.
type ContextElasticTaperResult struct {
	Decision       SyncDecisionResult
	Action         contextelastic.ActionKind
	Specialist     *cogitamus.ContextTaperResult
	Urgency        int
	FallbackReason contextelastic.ReasonCode
	ShadowOnly     bool
	FallbackUsed   bool
}

// ContextElasticRestoreInput adapts contextelastic restore inputs for context_restore_v1.
type ContextElasticRestoreInput struct {
	Snapshot              contextelastic.ContextSnapshot
	Request               contextelastic.RestoreRequest
	Record                *contextelastic.MemoryRecord
	PolicyConfig          contextelastic.MemoryPolicyConfig
	Budget                *contextelastic.BudgetNodeSnapshot
	LastRestoreAt         time.Time
	InCooldown            bool
	VersionMismatch       bool
	ExpiredOrMissing      bool
	CheckFailureOrDissent bool
	RepeatedReadSignal    bool
}

// ContextElasticRestoreResult adapts context_restore_v1 back to contextelastic.
type ContextElasticRestoreResult struct {
	Decision        SyncDecisionResult
	Action          contextelastic.ActionKind
	Specialist      *cogitamus.ContextRestoreResult
	PriorityRank    int
	FallbackReason  contextelastic.ReasonCode
	Authorized      bool
	DisableEviction bool
	FallbackUsed    bool
}

// ContextElasticAffinityInput adapts contextelastic worker affinity inputs for context_affinity_v1.
type ContextElasticAffinityInput struct {
	Request          contextelastic.AffinityRequest
	Config           contextelastic.AffinityConfig
	Candidate        *contextelastic.WorkerCandidate
	CoverageComplete bool
}

// ContextElasticAffinityResult adapts context_affinity_v1 back to contextelastic.
type ContextElasticAffinityResult struct {
	Decision       SyncDecisionResult
	Affinity       contextelastic.AffinityResult
	Choice         contextelastic.AffinityChoice
	Specialist     *cogitamus.ContextAffinityResult
	FallbackReason contextelastic.ReasonCode
	FallbackUsed   bool
}

// ContextElasticArbiterInput adapts contextelastic joint decision inputs for context_arbiter_v2.
type ContextElasticArbiterInput struct {
	Snapshot             contextelastic.ContextSnapshot
	Capabilities         contextelastic.HostCapabilities
	JointRequest         *contextelastic.JointSolveRequest
	Budget               *contextelastic.BudgetNodeSnapshot
	JointBreakEvenBin    *int
	DistressBin          *int
	StakesBin            *int
	TaskCostTier         string
	AdmissionProposal    int
	ContextTaperProposal int
	ModelTaperProposal   int
	RecentErrorCount     int
	DissentCount         int
	QuotaRecent429s      int
	GraphDifficultyPrior int
	BudgetRemainingPct   float64
	QuotaRemainingPct    float64
	CacheBustUSD         float64
	ExpectedSavingsUSD   float64
	BreakEvenMargin      float64
	BudgetConfigured     bool
	QuotaConfigured      bool
	QuotaCongested       bool
	GenRework            bool
	RestoreUrgent        bool
	Streaming            bool
	PendingReview        bool
	IncompleteGroup      bool
	AtIdleBoundary       bool
	CleanLease           bool
	RestoreAvailable     bool
	CanEscalate          bool
	CacheCold            bool
	CachePreserved       bool
}

// ContextElasticArbiterResult adapts context_arbiter_v2 output back to contextelastic.Decision.
type ContextElasticArbiterResult struct {
	Decision        SyncDecisionResult
	ElasticDecision *contextelastic.Decision
	JointResult     *contextelastic.JointSolveResult
	Specialist      *cogitamus.ContextArbiterV2Result
	Action          contextelastic.ActionKind
	TierCap         int
	EffortCap       int
	FallbackReason  contextelastic.ReasonCode
	ShadowOnly      bool
	FallbackUsed    bool
}

// ============================================================================
// 1. Pre-Inclusion Admission Specialist Adapter (context_admission_v1)
// ============================================================================

// EvaluateAdmission scores pre-inclusion typed admission via context_admission_v1
// and deterministic contextelastic.EvaluateAdmission fallback.
func (b ContextElasticBackend) EvaluateAdmission(ctx context.Context, in ContextElasticAdmissionInput, meta ShadowMeta) (ContextElasticAdmissionResult, error) {
	start := time.Now()
	mode := effectiveModeForAdmission(b.Mode, in.Policy.Mode, in.Snapshot.Mode)
	shadowOnly := !mode.CanMutate()

	effIn := in
	effIn.Policy.Mode = mode
	if effIn.Snapshot.Mode != "" {
		effIn.Snapshot.Mode = mode
	}

	basePreview, baseErr := buildAdmissionBaseline(effIn)
	if baseErr != nil || !validBudgetSnapshot(effIn.Budget) {
		return b.admissionFallback(effIn, meta, start, basePreview, mode, shadowOnly, "invalid_input", ""), nil
	}

	feat, err := encodeAdmissionFeatures(effIn, basePreview)
	if err != nil {
		return b.admissionFallback(effIn, meta, start, basePreview, mode, shadowOnly, "invalid_input", ""), nil
	}
	if !b.Resident {
		return b.admissionFallback(effIn, meta, start, basePreview, mode, shadowOnly, "resident_disabled", ""), nil
	}

	digest := digestText(cogitamusContextAdmissionModel, fmt.Sprint(feat))
	res, faultTag := evalBounded(ctx, b, func(callCtx context.Context) (cogitamus.ContextAdmissionResult, error) {
		if b.hooks != nil && b.hooks.admission != nil {
			return b.hooks.admission(callCtx, feat)
		}
		return cogitamus.ContextAdmission(feat)
	}, validateAdmissionSpecialistResult)
	if faultTag != "" {
		return b.admissionFallback(effIn, meta, start, basePreview, mode, shadowOnly, faultTag, digest), nil
	}

	preview := reconcileAdmissionPreview(basePreview, effIn.Policy, admissionRawFallback(effIn.Request), res)
	choice := res.ActionName()
	if mode == contextelastic.ModeOff && !preview.Result.Blocked {
		choice = "keep"
	}
	resp := singleChoiceResp("admission_action", choice, res.Confidence)
	addNoulAnswer(&resp, "needs_split", res.NeedsSplit, res.NeedsSplitProb, res.Confidence)
	addScoreAnswer(&resp, "size_class", res.SizeClass, res.Confidence)
	syncRes := b.recordSuccess(HookContextElasticAdmission, "admission_action", cogitamusContextAdmissionModel, digest, res.Receipt, resp, meta, start)
	return ContextElasticAdmissionResult{Decision: syncRes, Preview: preview, Specialist: &res}, nil
}

func (b ContextElasticBackend) admissionFallback(
	in ContextElasticAdmissionInput,
	meta ShadowMeta,
	start time.Time,
	basePreview contextelastic.AdmissionPreview,
	mode contextelastic.Mode,
	shadowOnly bool,
	faultTag string,
	digest string,
) ContextElasticAdmissionResult {
	basePreview.Mode = mode
	basePreview.ShadowOnly = shadowOnly
	if !mode.CanMutate() {
		basePreview.Mutated = false
		if !basePreview.Result.Blocked {
			basePreview.OutboundText = admissionRawFallback(in.Request)
		}
	}
	choice := admissionActionChoiceFromPreview(basePreview)
	if mode == contextelastic.ModeOff && !basePreview.Result.Blocked {
		choice = "keep"
	}
	if digest == "" {
		digest = digestText(ContextElasticFallbackModelID, "admission:"+choice)
	}
	splitProb := 0.0
	if basePreview.Result.Blocked {
		splitProb = 1.0
	}
	resp := singleChoiceResp("admission_action", choice, 1.0)
	addNoulAnswer(&resp, "needs_split", basePreview.Result.Blocked, splitProb, 1.0)
	sizeCls, err := ceadaptf5.TryBinI643(basePreview.Result.OriginalExtent.Tokens, 512, 2048, 8192)
	if err != nil {
		sizeCls = 3
	}
	addScoreAnswer(&resp, "size_class", int(sizeCls), 1.0)
	syncRes := b.recordFallback(HookContextElasticAdmission, "admission_action", digest, resp, faultTag, meta, start)
	return ContextElasticAdmissionResult{
		Decision:       syncRes,
		Preview:        basePreview,
		FallbackUsed:   true,
		FallbackReason: contextelastic.ReasonFallbackDeterministic,
	}
}

func buildAdmissionBaseline(in ContextElasticAdmissionInput) (contextelastic.AdmissionPreview, error) {
	if err := in.Policy.Validate(); err != nil {
		return safePassThroughAdmissionPreview(in.Request), err
	}
	if err := in.Snapshot.Validate(); err != nil {
		return safePassThroughAdmissionPreview(in.Request), err
	}
	if !in.Request.Kind.Valid() {
		return safePassThroughAdmissionPreview(in.Request), fmt.Errorf("%w: invalid admission kind", contextelastic.ErrInvalidRecord)
	}
	if in.Request.Handle != nil {
		if err := in.Request.Handle.Validate(); err != nil {
			return safePassThroughAdmissionPreview(in.Request), err
		}
	}
	if err := validateAdmissionPayloadBounds(in.Request); err != nil {
		return safePassThroughAdmissionPreview(in.Request), err
	}
	prev, err := contextelastic.EvaluateAdmission(in.Policy, in.Snapshot, in.Live, in.Request)
	if err != nil {
		return safePassThroughAdmissionPreview(in.Request), err
	}
	return prev, nil
}

func safePassThroughAdmissionPreview(req contextelastic.AdmissionRequest) contextelastic.AdmissionPreview {
	raw := admissionRawFallback(req)
	kind := req.Kind
	if !kind.Valid() {
		kind = contextelastic.AdmissionKindUnknown
	}
	toks := contextelastic.EstimateTokens(raw)
	bytesLen := int64(len(raw))
	return contextelastic.AdmissionPreview{
		Mode:          contextelastic.ModeOff,
		ShadowOnly:    true,
		OutboundText:  raw,
		OriginalBytes: bytesLen,
		PreviewBytes:  bytesLen,
		Result: contextelastic.AdmissionResult{
			Kind:            kind,
			Outcome:         contextelastic.AdmissionPassThrough,
			Action:          contextelastic.ActionKeep,
			Reason:          contextelastic.ReasonFallbackDeterministic,
			OriginalExtent:  contextelastic.OriginalExtent{Bytes: bytesLen, Tokens: toks, Items: 1},
			ProjectedTokens: toks,
			ProjectedBytes:  bytesLen,
			RenderedText:    raw,
		},
	}
}

func admissionRawFallback(req contextelastic.AdmissionRequest) string {
	switch req.Kind {
	case contextelastic.AdmissionKindBuildSuccess:
		if req.BuildSuccess != nil && req.BuildSuccess.RawOutput != "" {
			return req.BuildSuccess.RawOutput
		}
	case contextelastic.AdmissionKindFailedTest:
		if req.FailedTest != nil && req.FailedTest.RawOutput != "" {
			return req.FailedTest.RawOutput
		}
	case contextelastic.AdmissionKindUnchangedRead:
		if req.UnchangedRead != nil && req.UnchangedRead.RawOutput != "" {
			return req.UnchangedRead.RawOutput
		}
	case contextelastic.AdmissionKindBoardDelta:
		if req.BoardDelta != nil && req.BoardDelta.RawOutput != "" {
			return req.BoardDelta.RawOutput
		}
	}
	return req.RawFallback
}

func validateAdmissionPayloadBounds(req contextelastic.AdmissionRequest) error {
	var counts []int64
	switch req.Kind {
	case contextelastic.AdmissionKindBuildSuccess:
		if b := req.BuildSuccess; b != nil {
			counts = []int64{b.ExactTokens, int64(b.TotalLines), b.HardLimitTokens}
		}
	case contextelastic.AdmissionKindFailedTest:
		if f := req.FailedTest; f != nil {
			counts = []int64{f.ExactTokens, int64(f.TotalLines), f.HardLimitTokens, int64(f.PassedCount), int64(f.FailedCount), int64(f.SkippedCount)}
		}
	case contextelastic.AdmissionKindUnchangedRead:
		if u := req.UnchangedRead; u != nil {
			counts = []int64{u.ExactTokens, int64(u.TotalLines), u.HardLimitTokens}
		}
	case contextelastic.AdmissionKindBoardDelta:
		if bd := req.BoardDelta; bd != nil {
			counts = []int64{bd.ExactTokens, bd.TargetTokens, bd.HardLimitTokens}
		}
	}
	if len(counts) == 0 {
		return nil
	}
	code, err := ceadaptf5.TryValidateCountsAndFloats(counts, nil)
	if err != nil || code != 0 {
		return fmt.Errorf("negative %s counts", req.Kind)
	}
	return nil
}

func encodeAdmissionFeatures(in ContextElasticAdmissionInput, base contextelastic.AdmissionPreview) (cogitamus.ContextAdmissionInput, error) {
	fIn := ceadaptf5.AdmissionFeatIn{
		ReqKind:            decFariUtf8(string(in.Request.Kind), 32),
		ReqKindValid:       in.Request.Kind.Valid(),
		IsToolGeneric:      in.IsToolGeneric,
		LiveUnsafe:         in.Live.Streaming || in.Live.PendingReview || in.Live.IncompleteGroup,
		OmittedObligations: int64(base.Result.OmittedObligations),
		HandlePresent:      in.Request.Handle != nil,
		OrigTokens:         base.Result.OriginalExtent.Tokens,
		HardWindowTokens:   in.Snapshot.HardWindowTokens,
		BaseBlocked:        base.Result.Blocked,
	}
	var purpose string
	switch in.Request.Kind {
	case contextelastic.AdmissionKindBuildSuccess:
		if b := in.Request.BuildSuccess; b != nil {
			fIn.RestoreAvail, fIn.ExactReq, purpose = b.RestoreAvailable, b.ExactContentRequested, b.Purpose
			fIn.PayloadPartialOrMal = b.Partial || b.Malformed || b.UnknownFormat || b.HasUnclassifiedError || b.IncompleteGroup || !b.Succeeded
		}
	case contextelastic.AdmissionKindFailedTest:
		if f := in.Request.FailedTest; f != nil {
			fIn.RestoreAvail, fIn.ExactReq, purpose = f.RestoreAvailable, f.ExactContentRequested, f.Purpose
			fIn.PayloadPartialOrMal = f.Partial || f.Malformed || f.UnknownFormat || f.HasUnclassifiedError || f.IncompleteGroup
		}
	case contextelastic.AdmissionKindUnchangedRead:
		if u := in.Request.UnchangedRead; u != nil {
			fIn.RestoreAvail, fIn.StillVisible, fIn.ExactReq, purpose = u.RestoreAvailable, u.StillVisibleInWorkingSet, u.ExactContentRequested, u.Purpose
			fIn.PayloadPartialOrMal = u.Partial || u.Malformed || u.UnknownFormat || u.HasUnclassifiedError || u.IncompleteGroup
			fIn.PriorVer, fIn.CurrVer = u.PriorVersion, u.CurrentVersion
			if len(u.PriorDigest) <= 128 && len(u.CurrentDigest) <= 128 {
				fIn.PriorDig, fIn.CurrDig = u.PriorDigest, u.CurrentDigest
			} else if u.PriorDigest == u.CurrentDigest {
				fIn.PriorDig, fIn.CurrDig = "eq", "eq"
			} else {
				fIn.PriorDig, fIn.CurrDig = "a", "b"
			}
		}
	case contextelastic.AdmissionKindBoardDelta:
		if bd := in.Request.BoardDelta; bd != nil {
			fIn.RestoreAvail, fIn.ExactReq, purpose = bd.RestoreAvailable, bd.ExactContentRequested, bd.Purpose
			fIn.PayloadPartialOrMal = bd.Partial || bd.Malformed || bd.UnknownFormat || bd.HasUnclassifiedError || bd.IncompleteGroup
			for _, e := range bd.Entries {
				if e.IsUnknown || e.IsPartialOrMalformed || strings.TrimSpace(e.EntryID) == "" || strings.TrimSpace(e.RenderedText) == "" {
					fIn.BoardPartialOrMal = true
				}
				if e.MentionsMe || e.IsCorrection || e.IsReview || e.IsBallot || e.IsPin {
					fIn.BoardUrgentOblig = true
				}
			}
		}
	}
	if in.Request.Handle != nil {
		if purpose == "" {
			purpose = in.Request.Handle.Purpose
		}
		fIn.HandleCanMaterialize = in.Request.Handle.CanMaterialize(in.Snapshot.ObservedAt, in.Snapshot.ScopeID, in.Snapshot.Role, purpose) == nil
	}
	o, err := ceadaptf5.TryEncodeAdmissionFeatures(fIn)
	if err != nil {
		return cogitamus.ContextAdmissionInput{}, err
	}
	return cogitamus.ContextAdmissionInput{
		Kind:                 int(o.Kind),
		SizeBin:              int(o.SizeBin),
		PressureBin:          binContextPressure(in.Snapshot.ActiveTokensEstimate+fIn.OrigTokens, in.Snapshot.ElasticTargetTokens, in.Snapshot.HardWindowTokens),
		BudgetBin:            binBudgetFromNode(in.Budget, false, 0),
		HasValidRef:          o.HasValidRef,
		IsExactRequest:       o.IsExactRequest,
		IsPartialOrMalformed: o.IsPartialOrMalformed,
		HasUrgentObligation:  o.HasUrgentObligation,
		IsDuplicateVersion:   o.IsDuplicateVersion,
		ExceedsHardLimit:     o.ExceedsHardLimit,
		Allowlisted:          o.Allowlisted,
	}, nil
}

func validateAdmissionSpecialistResult(res cogitamus.ContextAdmissionResult, minConf float64) string {
	ok, err := ceadaptf5.TryValidateSpecialistBounds("admission", int64(res.Action), int64(res.SizeClass), 0)
	return validateSpecialistCommon(res.Receipt, res.Confidence, minConf, []float64{res.NeedsSplitProb}, err == nil && ok)
}

func reconcileAdmissionPreview(base contextelastic.AdmissionPreview, policy contextelastic.AdmissionPolicy, rawInput string, res cogitamus.ContextAdmissionResult) contextelastic.AdmissionPreview {
	out := base
	rec, err := ceadaptf5.TryReconcileAdmissionDecision(out.Result.Blocked, int64(res.Action), out.Mutated, policy.Mode.CanMutate())
	if err != nil || !rec.ShouldRevert {
		return out
	}
	out.Mutated = false
	out.OutboundText, out.Result.RenderedText = rawInput, rawInput
	out.PreviewBytes, out.Result.ProjectedBytes = out.OriginalBytes, out.OriginalBytes
	out.Result.ProjectedTokens, out.Result.OmittedCount = out.Result.OriginalExtent.Tokens, 0
	if rec.ResetOutcome {
		out.Result.Outcome, out.Result.Action, out.Result.Reason = contextelastic.AdmissionPassThrough, contextelastic.ActionKeep, contextelastic.ReasonNoChange
		out.Result.Shortened = false
		out.Decision.SelectedCandidate.Action, out.Decision.SelectedCandidate.IsUnchanged = contextelastic.ActionKeep, true
	}
	return out
}

func admissionActionChoiceFromPreview(prev contextelastic.AdmissionPreview) string {
	ch, err := ceadaptf5.TryAdmissionActionChoice(decFariUtf8(string(prev.Mode), 32), prev.Result.Blocked, decFariUtf8(string(prev.Result.Outcome), 32))
	if err != nil {
		return "full"
	}
	return ch
}

// ============================================================================
// 2. Multi-Horizon Value Specialist Adapter (context_value_v1)
// ============================================================================

// EvaluateValue scores a single ContextBlockFeatures item via context_value_v1
// and DeterministicValueScorer fallback.
func (b ContextElasticBackend) EvaluateValue(ctx context.Context, feats contextelastic.ContextBlockFeatures, meta ShadowMeta) (ContextElasticValueResult, error) {
	start := time.Now()
	if err := feats.Validate(); err != nil {
		return b.valueFallback(feats, true, meta, start, "invalid_input", ""), nil
	}
	featIn := encodeValueFeatures(feats)
	if !b.Resident {
		return b.valueFallback(feats, false, meta, start, "resident_disabled", ""), nil
	}
	digest := digestText(cogitamusContextValueModel, fmt.Sprint(featIn))
	res, faultTag := evalBounded(ctx, b, func(callCtx context.Context) (cogitamus.ContextValueResult, error) {
		if b.hooks != nil && b.hooks.value != nil {
			return b.hooks.value(callCtx, featIn)
		}
		return cogitamus.ContextValue(featIn)
	}, validateValueSpecialistResult)
	if faultTag != "" {
		return b.valueFallback(feats, false, meta, start, faultTag, digest), nil
	}

	score := adaptValueScore(feats, res)
	resp := CreateDecisionResponse{Answers: map[string]Answer{}}
	addNoulAnswer(&resp, "keep_recommended", score.KeepRecommended, res.MissRiskProb, res.RestoreCostConf)
	addScoreAnswer(&resp, "restore_cost_class", res.RestoreCostClass, res.RestoreCostConf)
	addNoulAnswer(&resp, "reuse_16", res.Reuse16TurnsProb >= 0.5, res.Reuse16TurnsProb, res.RestoreCostConf)
	syncRes := b.recordSuccess(HookContextElasticValue, "keep_recommended", cogitamusContextValueModel, digest, res.Receipt, resp, meta, start)
	return ContextElasticValueResult{Decision: syncRes, Score: score, Specialist: &res}, nil
}

// ScoreBlock implements contextelastic.BlockValueScorer using the resident
// specialist when healthy and deterministic local fallback otherwise.
func (b ContextElasticBackend) ScoreBlock(feats contextelastic.ContextBlockFeatures) contextelastic.BlockValueScore {
	res, _ := b.EvaluateValue(context.Background(), feats, ShadowMeta{})
	return res.Score
}

// EvaluateValueBatch scores a slice of ContextBlockFeatures under strict
// resident count and deadline bounds, falling back cleanly to
// DeterministicValueScorer for excess items or faults, and emitting at most
// one redacted summary observation.
func (b ContextElasticBackend) EvaluateValueBatch(
	ctx context.Context,
	blocks []contextelastic.ContextBlockFeatures,
	opts ContextElasticBatchOptions,
	meta ShadowMeta,
) (ContextElasticValueBatchResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	maxRes64, err := ceadaptf5.TryResolveBatchLimit(int64(opts.MaxResidentBlocks), int64(b.MaxBatch), DefaultContextElasticMaxBatch, MaxContextElasticBatchCap)
	maxRes := int(maxRes64)
	if err != nil {
		maxRes = DefaultContextElasticMaxBatch
	}
	fallbackScorer := opts.FallbackScorer
	if fallbackScorer == nil {
		fallbackScorer = contextelastic.DeterministicValueScorer{}
	}

	deadline := opts.Deadline
	if deadline <= 0 {
		deadline = b.effectiveTimeout()
	}
	batchCtx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()

	scores := make([]contextelastic.BlockValueScore, len(blocks))
	var residentCnt, fallbackCnt int
	var bounded bool
	var lastFault string

	noSink := b
	noSink.Runner = nil

	for i, feat := range blocks {
		if err := feat.Validate(); err != nil {
			scores[i] = safeFallbackBlockScore(feat)
			fallbackCnt++
			if lastFault == "" {
				lastFault = "invalid_input"
			}
			continue
		}
		if !b.Resident || residentCnt >= maxRes || batchCtx.Err() != nil {
			if residentCnt >= maxRes || batchCtx.Err() != nil {
				bounded = true
				if batchCtx.Err() != nil && lastFault == "" {
					lastFault = "timeout"
				}
			}
			scores[i] = fallbackScorer.ScoreBlock(feat)
			fallbackCnt++
			continue
		}
		featIn := encodeValueFeatures(feat)
		res, faultTag := evalBounded(batchCtx, noSink, func(callCtx context.Context) (cogitamus.ContextValueResult, error) {
			if b.hooks != nil && b.hooks.value != nil {
				return b.hooks.value(callCtx, featIn)
			}
			return cogitamus.ContextValue(featIn)
		}, validateValueSpecialistResult)
		if faultTag != "" {
			scores[i] = fallbackScorer.ScoreBlock(feat)
			fallbackCnt++
			lastFault = faultTag
			continue
		}
		scores[i] = adaptValueScore(feat, res)
		residentCnt++
	}

	latencyMs := time.Since(start).Milliseconds()
	keepCnt := 0
	for _, s := range scores {
		if s.KeepRecommended {
			keepCnt++
		}
	}
	keepProb := 0.0
	if len(scores) > 0 {
		keepProb = float64(keepCnt) / float64(len(scores))
	}
	digest := digestText(cogitamusContextValueModel, fmt.Sprintf("batch:n=%d:res=%d:fb=%d:keep=%d", len(blocks), residentCnt, fallbackCnt, keepCnt))
	resp := CreateDecisionResponse{Answers: map[string]Answer{}}
	addNoulAnswer(&resp, "keep_recommended", keepCnt > 0, keepProb, 1.0)

	var syncRes SyncDecisionResult
	if fallbackCnt > 0 && residentCnt == 0 {
		if lastFault == "" {
			lastFault = "fallback"
		}
		syncRes = b.recordFallback(HookContextElasticValue, "keep_recommended", digest, resp, lastFault, meta, start)
	} else {
		syncRes = b.recordSuccess(HookContextElasticValue, "keep_recommended", cogitamusContextValueModel, digest, "", resp, meta, start)
		if fallbackCnt > 0 {
			syncRes.FallbackUsed = true
			syncRes.Observation.FallbackUsed = true
		}
	}
	var fbReason contextelastic.ReasonCode
	if fallbackCnt > 0 {
		fbReason = contextelastic.ReasonFallbackDeterministic
	}
	return ContextElasticValueBatchResult{
		Decision:       syncRes,
		Scores:         scores,
		ProcessedCount: len(blocks),
		ResidentCount:  residentCnt,
		FallbackCount:  fallbackCnt,
		Bounded:        bounded,
		LatencyMs:      latencyMs,
		FallbackUsed:   fallbackCnt > 0,
		FallbackReason: fbReason,
	}, nil
}

func (b ContextElasticBackend) valueFallback(
	feats contextelastic.ContextBlockFeatures,
	invalid bool,
	meta ShadowMeta,
	start time.Time,
	faultTag string,
	digest string,
) ContextElasticValueResult {
	var score contextelastic.BlockValueScore
	if invalid {
		score = safeFallbackBlockScore(feats)
	} else {
		score = contextelastic.DeterministicValueScorer{}.ScoreBlock(feats)
	}
	if digest == "" {
		digest = digestText(ContextElasticFallbackModelID, fmt.Sprintf("val:%t:%s", invalid, score.Reason))
	}
	resp := CreateDecisionResponse{Answers: map[string]Answer{}}
	addNoulAnswer(&resp, "keep_recommended", score.KeepRecommended, score.MissRisk, 1.0)
	syncRes := b.recordFallback(HookContextElasticValue, "keep_recommended", digest, resp, faultTag, meta, start)
	return ContextElasticValueResult{
		Decision:       syncRes,
		Score:          score,
		FallbackUsed:   true,
		FallbackReason: contextelastic.ReasonFallbackDeterministic,
	}
}

func safeFallbackBlockScore(feats contextelastic.ContextBlockFeatures) contextelastic.BlockValueScore {
	return contextelastic.BlockValueScore{
		BlockID:         contextelastic.OpaqueToken("blk", feats.BlockID, true),
		ReuseProb1:      1,
		ReuseProb4:      1,
		ReuseProb16:     1,
		ReuseProbClose:  1,
		MissRisk:        1,
		KeepRecommended: true,
		Reason:          contextelastic.ReasonFallbackDeterministic,
	}
}

func encodeValueFeatures(f contextelastic.ContextBlockFeatures) cogitamus.ContextValueInput {
	o, err := ceadaptf5.TryEncodeValueFeatures(ceadaptf5.ValueFeatIn{
		TierRank: int64(f.Tier.Rank()), LogSizeBucket: int64(f.LogSizeBucket),
		InventoryComplete: f.InventoryComplete, Liveness: decFariUtf8(string(f.Liveness), 32),
		HasUnknown: f.HasUnknown, LiveConsumerCount: int64(f.LiveConsumerCount),
		DepDistance: int64(f.DependencyDistance), RecentErrorNearby: f.RecentErrorNearby,
		RecentEditNearby: f.RecentEditNearby, VersionChanges: int64(f.VersionChanges),
		CachePosRatio: f.CachePositionRatio, TurnsSinceUse: f.TurnsSinceExplicitUse,
		RepeatedAddrCount: int64(f.RepeatedAddressCount), ReconCostTokens: f.ReconstructionCostTokens,
	})
	if err != nil {
		return cogitamus.ContextValueInput{Recoverable: f.RestoreAvailable, Superseded: f.Superseded, Pinned: f.Pinned}
	}
	return cogitamus.ContextValueInput{
		Tier: int(o.Tier), Kind: encodeSourceKind(f.SourceKind), SizeBin: int(o.SizeBin),
		AgeLastUseBin: int(o.AgeBin), ReuseCountBin: int(o.ReuseBin), LiveConsumersBin: int(o.ConsBin),
		DepDistanceBin: int(o.DepBin), ErrorOrReworkBin: int(o.ErrBin), CachePosBin: int(o.CachePos),
		RestoreCostBin: int(o.RestoreCostBin), Recoverable: f.RestoreAvailable, Superseded: f.Superseded, Pinned: f.Pinned,
	}
}

func validateValueSpecialistResult(res cogitamus.ContextValueResult, minConf float64) string {
	probs := []float64{res.Reuse1TurnProb, res.Reuse4TurnsProb, res.Reuse16TurnsProb, res.MissRiskProb}
	ok, err := ceadaptf5.TryValidateSpecialistBounds("value", int64(res.RestoreCostClass), 0, 0)
	return validateSpecialistCommon(res.Receipt, res.RestoreCostConf, minConf, probs, err == nil && ok)
}

func adaptValueScore(f contextelastic.ContextBlockFeatures, res cogitamus.ContextValueResult) contextelastic.BlockValueScore {
	o, err := ceadaptf5.TryAdaptValueScore(ceadaptf5.AdaptValueIn{
		R1: res.Reuse1TurnProb, R4: res.Reuse4TurnsProb, R16: res.Reuse16TurnsProb, MissRisk: res.MissRiskProb,
		ResKeep: res.KeepRecommended, Certainty: f.Certainty, InventoryComplete: f.InventoryComplete,
		Liveness: decFariUtf8(string(f.Liveness), 32), HasUnknown: f.HasUnknown, LiveConsumerCount: int64(f.LiveConsumerCount),
		RecentErrorNearby: f.RecentErrorNearby, Pinned: f.Pinned, RestoreAvailable: f.RestoreAvailable,
		SizeTokens: f.SizeTokens, ReconCostTokens: f.ReconstructionCostTokens,
	})
	if err != nil {
		return safeFallbackBlockScore(f)
	}
	return contextelastic.BlockValueScore{
		BlockID: f.BlockID, ReuseProb1: o.P1, ReuseProb4: o.P4, ReuseProb16: o.P16, ReuseProbClose: o.PClose,
		ExpectedRestoreCost: o.ExpectedRestoreCost, MissRisk: o.Miss, EvictionPriority: o.EvictionPriority,
		KeepRecommended: o.Keep, Reason: contextelastic.ReasonCode(o.Reason),
	}
}

// ============================================================================
// 3. Working-Set Taper Specialist Adapter (context_taper_v1)
// ============================================================================

// EvaluateContextTaper scores post-turn working-set transitions via context_taper_v1
// with conservative ActionKeep deterministic fallback.
func (b ContextElasticBackend) EvaluateContextTaper(ctx context.Context, in ContextElasticTaperInput, meta ShadowMeta) (ContextElasticTaperResult, error) {
	start := time.Now()
	mode := effectiveModeForSnapshot(b.Mode, in.Snapshot.Mode)
	shadowOnly := !mode.CanMutate()

	if err := validateCommonControlInputs(
		in.Snapshot, in.Capabilities, in.Budget,
		[]int64{int64(in.DormantBlockCount), in.DormantTokens, int64(in.RecentErrorCount), int64(in.DissentCount), int64(in.QuotaRecent429s)},
		[]float64{in.BudgetRemainingPct, in.QuotaRemainingPct, in.CacheBustUSD, in.ExpectedSavingsUSD, in.BreakEvenMargin},
	); err != nil || in.RemainingCalls.Validate("remaining_calls") != nil {
		return b.taperFallback(meta, start, shadowOnly, "invalid_input", ""), nil
	}

	feat := encodeContextTaperFeatures(in)
	if !b.Resident {
		return b.taperFallback(meta, start, shadowOnly, "resident_disabled", ""), nil
	}

	digest := digestText(cogitamusContextTaperModel, fmt.Sprint(feat))
	res, faultTag := evalBounded(ctx, b, func(callCtx context.Context) (cogitamus.ContextTaperResult, error) {
		if b.hooks != nil && b.hooks.taper != nil {
			return b.hooks.taper(callCtx, feat)
		}
		return cogitamus.ContextTaper(feat)
	}, validateTaperSpecialistResult)
	if faultTag != "" {
		return b.taperFallback(meta, start, shadowOnly, faultTag, digest), nil
	}

	mappedAction := mapTaperAction(res.Action, in, mode)
	actionName := res.ActionName()
	if mappedAction == contextelastic.ActionKeep {
		actionName = "keep"
	}
	resp := singleChoiceResp("taper_action", actionName, res.Confidence)
	addScoreAnswer(&resp, "taper_urgency", res.Urgency, res.UrgencyConf)
	syncRes := b.recordSuccess(HookContextElasticTaper, "taper_action", cogitamusContextTaperModel, digest, res.Receipt, resp, meta, start)
	return ContextElasticTaperResult{
		Decision:   syncRes,
		Action:     mappedAction,
		Specialist: &res,
		Urgency:    res.Urgency,
		ShadowOnly: shadowOnly,
	}, nil
}

func (b ContextElasticBackend) taperFallback(meta ShadowMeta, start time.Time, shadowOnly bool, faultTag, digest string) ContextElasticTaperResult {
	if digest == "" {
		digest = digestText(ContextElasticFallbackModelID, "taper:keep")
	}
	resp := singleChoiceResp("taper_action", "keep", 1.0)
	syncRes := b.recordFallback(HookContextElasticTaper, "taper_action", digest, resp, faultTag, meta, start)
	return ContextElasticTaperResult{
		Decision:       syncRes,
		Action:         contextelastic.ActionKeep,
		ShadowOnly:     shadowOnly,
		FallbackUsed:   true,
		FallbackReason: contextelastic.ReasonFallbackDeterministic,
	}
}

func encodeContextTaperFeatures(in ContextElasticTaperInput) cogitamus.ContextTaperInput {
	o, err := ceadaptf5.TryEncodeTaperFeatures(ceadaptf5.TaperFeatIn{
		CachePreserved: in.CachePreserved, CacheStateStr: decFariUtf8(string(in.CacheState), 32),
		ArmAllowsProject: in.Snapshot.Arm.AllowsAction(contextelastic.ActionProject),
		CapSupportsProject: in.Capabilities.SupportsAction(contextelastic.ActionProject),
		CapSupportsDemote: in.Capabilities.SupportsAction(contextelastic.ActionDemote),
		ArmAllowsCompact: in.Snapshot.Arm.AllowsAction(contextelastic.ActionCompact),
		CapSupportsCompact: in.Capabilities.SupportsAction(contextelastic.ActionCompact),
		ArmAllowsRotate: in.Snapshot.Arm.AllowsAction(contextelastic.ActionRotate),
		CapSupportsRotate: in.Capabilities.SupportsAction(contextelastic.ActionRotate),
		AtIdleBoundary: in.AtIdleBoundary, CleanLease: in.CleanLease,
		RemMin: in.RemainingCalls.Min, RemMax: in.RemainingCalls.Max,
		DormantBlockCount: int64(in.DormantBlockCount), DormantTokens: in.DormantTokens,
		RecentErrorCount: int64(in.RecentErrorCount), DissentCount: int64(in.DissentCount),
		GenRework: in.GenRework, Streaming: in.Streaming, PendingReview: in.PendingReview,
		IncompleteGroup: in.IncompleteGroup, ObservedCovPct: int64(in.Snapshot.ObservedCoveragePct),
		CovGapCount: int64(len(in.Snapshot.CoverageGaps)), Metering: decFariUtf8(string(in.Snapshot.Metering), 32),
	})
	if err != nil {
		return cogitamus.ContextTaperInput{HasCoverageGap: true}
	}
	kvEcon := cogitamus.KVEconUnknown
	if o.UseKvEcon {
		kvEcon = cogitamus.BinKVEconomics(o.CanPrune || o.CanCompact || o.CanRotate, in.CacheState == contextelastic.CacheContinuityCold, in.CachePreserved, in.CacheBustUSD, in.ExpectedSavingsUSD, in.BreakEvenMargin)
	}
	remBin := 1
	if o.HasRemCalls {
		remBin = binRemainingCalls(int(o.RemCallsEst))
	}
	return cogitamus.ContextTaperInput{
		ContextBin: binContextTokens(in.Snapshot.ActiveTokensEstimate), CacheState: int(o.CacheState),
		KVEconBin: kvEcon, RemainingCallsBin: remBin, DormantGroupBin: int(o.DormantBin), ErrorOrDissentBin: int(o.ErrBin),
		BudgetBin: binBudgetFromNode(in.Budget, in.BudgetConfigured, in.BudgetRemainingPct),
		QuotaBin: cogitamus.BinQuotaPressure(in.QuotaConfigured, in.QuotaRemainingPct, in.QuotaRecent429s, in.QuotaCongested, 25, 8),
		StakesBin: deriveStakesBin(in.TaskCostTier, in.Snapshot.Role, in.GraphDifficultyPrior),
		IsCleanBoundary: o.CleanBoundary, HasRecoverablePath: in.RestoreAvailable, HasCoverageGap: o.HasGap,
		CallMetered: o.CallMetered, CanPrune: o.CanPrune, CanNativeCompact: o.CanCompact, CanRotate: o.CanRotate,
	}
}

func validateTaperSpecialistResult(res cogitamus.ContextTaperResult, minConf float64) string {
	ok, err := ceadaptf5.TryValidateSpecialistBounds("taper", int64(res.Action), int64(res.Urgency), 0)
	return validateSpecialistCommon(res.Receipt, res.Confidence, minConf, []float64{res.UrgencyConf}, err == nil && ok)
}

func mapTaperAction(act int, in ContextElasticTaperInput, mode contextelastic.Mode) contextelastic.ActionKind {
	cand, err := ceadaptf5.TryResolveTaperCandidateAction(
		int64(act), in.Streaming || in.PendingReview || in.IncompleteGroup,
		in.Capabilities.SupportsAction(contextelastic.ActionProject),
		in.Capabilities.SupportsAction(contextelastic.ActionDemote),
		in.AtIdleBoundary, in.CleanLease, mode == contextelastic.ModeOff,
	)
	out := contextelastic.ActionKind(cand)
	if err != nil || out == contextelastic.ActionKeep || !in.Snapshot.Arm.AllowsAction(out) || in.Capabilities.CheckAction(out) != nil {
		return contextelastic.ActionKeep
	}
	if _, err := contextelastic.CheckRoleActionAllowed(in.Snapshot.Role, out, mode); err != nil {
		return contextelastic.ActionKeep
	}
	return out
}

// ============================================================================
// 4. Evidence Restoration Specialist Adapter (context_restore_v1)
// ============================================================================

// EvaluateRestore scores authorized evidence restoration via context_restore_v1
// while strictly enforcing AuthzChecker, exact version, and expiry invariants.
func (b ContextElasticBackend) EvaluateRestore(ctx context.Context, in ContextElasticRestoreInput, meta ShadowMeta) (ContextElasticRestoreResult, error) {
	start := time.Now()
	if err := validateRestoreAdapterInput(in); err != nil {
		return b.restoreFallback(in, false, false, false, false, meta, start, "invalid_input", ""), nil
	}

	authorized, versionExact, expiredOrMissing, inCooldown := evaluateRestoreAuthz(in)
	if !b.Resident {
		return b.restoreFallback(in, authorized, versionExact, expiredOrMissing, inCooldown, meta, start, "resident_disabled", ""), nil
	}

	feat := encodeRestoreFeatures(in, authorized, versionExact, expiredOrMissing, inCooldown)
	digest := digestText(cogitamusContextRestoreModel, fmt.Sprint(feat))
	res, faultTag := evalBounded(ctx, b, func(callCtx context.Context) (cogitamus.ContextRestoreResult, error) {
		if b.hooks != nil && b.hooks.restore != nil {
			return b.hooks.restore(callCtx, feat)
		}
		return cogitamus.ContextRestore(feat)
	}, validateRestoreSpecialistResult)
	if faultTag != "" {
		return b.restoreFallback(in, authorized, versionExact, expiredOrMissing, inCooldown, meta, start, faultTag, digest), nil
	}

	// Hard authorization mask: specialist output never grants access or bypasses expiry/version checks.
	mask, mErr := ceadaptf5.TryResolveRestoreOutcome(false, int64(res.Action), int64(res.PriorityRank), res.DisableEviction,
		authorized, versionExact, expiredOrMissing, inCooldown, false, in.Record != nil, 0, 0)
	if mErr != nil {
		return b.restoreFallback(in, authorized, versionExact, expiredOrMissing, inCooldown, meta, start, "bad_frame", digest), nil
	}
	res.Action, res.PriorityRank, res.DisableEviction = int(mask.ResAction), int(mask.PriorityRank), mask.DisableEviction
	mapped := contextelastic.ActionKind(mask.ActionKind)
	resp := singleChoiceResp("restore_action", res.ActionName(), res.Confidence)
	addNoulAnswer(&resp, "disable_eviction", res.DisableEviction, res.DisableEvictionProb, res.Confidence)
	addScoreAnswer(&resp, "priority_rank", res.PriorityRank, res.RankConf)
	syncRes := b.recordSuccess(HookContextElasticRestore, "restore_action", cogitamusContextRestoreModel, digest, res.Receipt, resp, meta, start)
	return ContextElasticRestoreResult{
		Decision:        syncRes,
		Action:          mapped,
		Specialist:      &res,
		PriorityRank:    res.PriorityRank,
		Authorized:      authorized,
		DisableEviction: res.DisableEviction,
	}, nil
}

func (b ContextElasticBackend) restoreFallback(
	in ContextElasticRestoreInput,
	authorized, versionExact, expiredOrMissing, inCooldown bool,
	meta ShadowMeta,
	start time.Time,
	faultTag string,
	digest string,
) ContextElasticRestoreResult {
	missCnt := int64(0)
	if in.Record != nil {
		missCnt = int64(in.Record.MissCount)
	}
	ro, roErr := ceadaptf5.TryResolveRestoreOutcome(true, 0, 0, false, authorized, versionExact, expiredOrMissing, inCooldown,
		in.Request.Reason == contextelastic.ReasonRestoreRequested, in.Record != nil, missCnt, int64(in.PolicyConfig.RepeatedMissThreshold))
	action, actName, rank, disableEviction, reason := contextelastic.ActionKeep, "abstain", 0, false, contextelastic.ReasonFallbackDeterministic
	if roErr == nil {
		action, actName, rank, disableEviction, reason = contextelastic.ActionKind(ro.ActionKind), ro.ActionName, int(ro.PriorityRank), ro.DisableEviction, contextelastic.ReasonCode(ro.FallbackReason)
	}
	if digest == "" {
		digest = digestText(ContextElasticFallbackModelID, "restore:"+actName)
	}
	resp := singleChoiceResp("restore_action", actName, 1.0)
	syncRes := b.recordFallback(HookContextElasticRestore, "restore_action", digest, resp, faultTag, meta, start)
	return ContextElasticRestoreResult{
		Decision:        syncRes,
		Action:          action,
		PriorityRank:    rank,
		Authorized:      authorized,
		DisableEviction: disableEviction,
		FallbackUsed:    true,
		FallbackReason:  reason,
	}
}

func validateRestoreAdapterInput(in ContextElasticRestoreInput) error {
	if err := in.Snapshot.Validate(); err != nil {
		return err
	}
	if !validBudgetSnapshot(in.Budget) {
		return errors.New("invalid budget snapshot")
	}
	if in.Record != nil {
		if err := in.Record.Meta.Validate(); err != nil {
			return err
		}
	}
	if in.Request.Now.IsZero() && in.Snapshot.ObservedAt.IsZero() {
		return errors.New("missing restore clock")
	}
	return nil
}

func evalRestoreF5(in ContextElasticRestoreInput) ceadaptf5.RestoreAuthzFeatOut {
	fIn := ceadaptf5.RestoreAuthzFeatIn{
		HasRecord:             in.Record != nil,
		ExpiredOrMissingIn:    in.ExpiredOrMissing,
		VersionMismatch:       in.VersionMismatch,
		ExpectedVer:           in.Request.ExpectedSourceVersion,
		InCooldownIn:          in.InCooldown,
		ReqIsRestoreRequested: in.Request.Reason == contextelastic.ReasonRestoreRequested,
	}
	if in.Budget != nil {
		fIn.HasBudget, fIn.BudgetEff, fIn.BudgetAvail = true, in.Budget.EffectiveAllowance(), in.Budget.RemainingAvailable()
	}
	if in.Record != nil {
		authz := in.Request.Authz
		if authz.Now.IsZero() {
			authz.Now = in.Request.Now
		}
		if authz.Now.IsZero() {
			authz.Now = in.Snapshot.ObservedAt
		}
		exp := in.Record.Meta.ExpiresAt
		if !in.Record.Meta.Scope.ExpiresAt.IsZero() && (exp.IsZero() || in.Record.Meta.Scope.ExpiresAt.Before(exp)) {
			exp = in.Record.Meta.Scope.ExpiresAt
		}
		cooldown := in.PolicyConfig.RestoreCooldown
		if cooldown <= 0 {
			cooldown = contextelastic.DefaultMemoryPolicyConfig().RestoreCooldown
		}
		fIn.AuthzOk = (contextelastic.AuthzChecker{}).CheckMaterialize(in.Record.Meta.Scope, authz) == nil
		fIn.RestoreAvail, fIn.HasExpiry, fIn.NowBeforeExp = in.Record.Meta.RestoreAvailable, !exp.IsZero(), authz.Now.Before(exp)
		fIn.RecordVer, fIn.MissCount = in.Record.Meta.SourceVersion, int64(in.Record.MissCount)
		fIn.RecTokens = max(in.Record.Meta.TokenEstimate, in.Record.Meta.OriginalTokens)
		fIn.HasLastRestore, fIn.HasNow = !in.LastRestoreAt.IsZero(), !authz.Now.IsZero()
		fIn.ElapsedNs, fIn.CooldownNs = int64(authz.Now.Sub(in.LastRestoreAt)), int64(cooldown)
	}
	o, err := ceadaptf5.TryEvalRestoreAuthzAndFeatures(fIn)
	if err != nil {
		return ceadaptf5.RestoreAuthzFeatOut{ExpiredOrMissing: true}
	}
	return o
}

func evaluateRestoreAuthz(in ContextElasticRestoreInput) (authorized, versionExact, expiredOrMissing, inCooldown bool) {
	o := evalRestoreF5(in)
	return o.Authorized, o.VersionExact, o.ExpiredOrMissing, o.InCooldown
}

func encodeRestoreFeatures(in ContextElasticRestoreInput, authorized, versionExact, expiredOrMissing, inCooldown bool) cogitamus.ContextRestoreInput {
	o := evalRestoreF5(in)
	trustCls := 1
	if in.Record != nil {
		trustCls = encodeTrustClass(in.Record.Meta.Trust)
	}
	return cogitamus.ContextRestoreInput{
		RepeatedMissCount: int(o.MissCnt), SizeBin: int(o.SizeBin), BudgetHeadroomBin: int(o.Headroom),
		PriorTrustClass: trustCls, ExplicitRequest: o.ExplicitReq, Authorized: authorized,
		VersionExact: versionExact, ExpiredOrMissing: expiredOrMissing, InCooldown: inCooldown,
		CheckFailureOrDissent: in.CheckFailureOrDissent, RepeatedReadSignal: in.RepeatedReadSignal,
	}
}

func validateRestoreSpecialistResult(res cogitamus.ContextRestoreResult, minConf float64) string {
	ok, err := ceadaptf5.TryValidateSpecialistBounds("restore", int64(res.Action), int64(res.PriorityRank), 0)
	return validateSpecialistCommon(res.Receipt, res.Confidence, minConf, []float64{res.RankConf, res.DisableEvictionProb}, err == nil && ok)
}

// ============================================================================
// 5. Worker Affinity Specialist Adapter (context_affinity_v1)
// ============================================================================

// EvaluateAffinity scores eligible worker placement via context_affinity_v1
// and deterministic contextelastic.AffinityRanker fallback.
func (b ContextElasticBackend) EvaluateAffinity(ctx context.Context, in ContextElasticAffinityInput, meta ShadowMeta) (ContextElasticAffinityResult, error) {
	start := time.Now()
	ranker := contextelastic.NewAffinityRanker(in.Config)
	baseRes, baseErr := ranker.Rank(in.Request)
	if baseErr != nil {
		return b.affinityFallback(baseRes, meta, start, "invalid_input", ""), nil
	}

	feat, topChoice := encodeAffinityFeatures(in, baseRes)
	if !b.Resident {
		return b.affinityFallback(baseRes, meta, start, "resident_disabled", ""), nil
	}

	digest := digestText(cogitamusContextAffinityModel, fmt.Sprint(feat))
	res, faultTag := evalBounded(ctx, b, func(callCtx context.Context) (cogitamus.ContextAffinityResult, error) {
		if b.hooks != nil && b.hooks.affinity != nil {
			return b.hooks.affinity(callCtx, feat)
		}
		return cogitamus.ContextAffinity(feat)
	}, validateAffinitySpecialistResult)
	if faultTag != "" {
		return b.affinityFallback(baseRes, meta, start, faultTag, digest), nil
	}

	ao, aoErr := ceadaptf5.TryResolveAffinityOutcome(false, int64(res.Choice), decFariUtf8(string(topChoice), 32),
		baseRes.StarvationGuarded, feat.Eligible, feat.HasCoverage, feat.ModelPinMatch, false, false, false)
	choice := topChoice
	if aoErr == nil {
		choice = contextelastic.AffinityChoice(ao.Choice)
		if ao.MarkUsedFallback {
			baseRes.UsedFallback = true
		}
	}

	resp := singleChoiceResp("affinity_choice", res.ChoiceName(), res.Confidence)
	addNoulAnswer(&resp, "high_risk", res.HighRisk, res.RiskProb, res.Confidence)
	addScoreAnswer(&resp, "predicted_savings", res.PredictedSavingsBin, res.SavingsConf)
	syncRes := b.recordSuccess(HookContextElasticAffinity, "affinity_choice", cogitamusContextAffinityModel, digest, res.Receipt, resp, meta, start)
	return ContextElasticAffinityResult{Decision: syncRes, Affinity: baseRes, Choice: choice, Specialist: &res}, nil
}

func (b ContextElasticBackend) affinityFallback(baseRes contextelastic.AffinityResult, meta ShadowMeta, start time.Time, faultTag, digest string) ContextElasticAffinityResult {
	var recChoice string
	recPres, recElig := baseRes.Recommended != nil, baseRes.Recommended != nil && baseRes.Recommended.Eligible
	if recPres {
		recChoice = decFariUtf8(string(baseRes.Recommended.Choice), 32)
	}
	ao, aoErr := ceadaptf5.TryResolveAffinityOutcome(true, 0, recChoice, false, false, false, false, recPres, recElig, baseRes.UsedFallback)
	choice, choiceName := contextelastic.AffinityChoiceFreshDispatch, "abstain_fairness"
	if aoErr == nil {
		choice, choiceName = contextelastic.AffinityChoice(ao.Choice), ao.ChoiceName
	}
	if digest == "" {
		digest = digestText(ContextElasticFallbackModelID, "affinity:"+choiceName)
	}
	resp := singleChoiceResp("affinity_choice", choiceName, 1.0)
	syncRes := b.recordFallback(HookContextElasticAffinity, "affinity_choice", digest, resp, faultTag, meta, start)
	return ContextElasticAffinityResult{
		Decision:       syncRes,
		Affinity:       baseRes,
		Choice:         choice,
		FallbackUsed:   true,
		FallbackReason: contextelastic.ReasonFallbackDeterministic,
	}
}

func encodeAffinityFeatures(in ContextElasticAffinityInput, base contextelastic.AffinityResult) (cogitamus.ContextAffinityInput, contextelastic.AffinityChoice) {
	rec := base.Recommended
	fIn := ceadaptf5.AffinityFeatIn{
		RecPresent: rec != nil, RecEligible: rec != nil && rec.Eligible,
		StarvationGuarded: base.StarvationGuarded, CoverageComplete: in.CoverageComplete, UsedFallback: base.UsedFallback,
	}
	var topChoice contextelastic.AffinityChoice = contextelastic.AffinityChoiceFreshDispatch
	if rec != nil && rec.Eligible {
		topChoice = rec.Choice
		fIn.OverlapTokens, fIn.OverlapPathHits, fIn.BoundedScoreUnits = rec.OverlapTokens, int64(rec.OverlapPathHits), rec.BoundedScoreUnits
		var cand *contextelastic.WorkerCandidate
		if in.Candidate != nil && in.Candidate.WorkerID == rec.WorkerID {
			cand = in.Candidate
		} else {
			for i := range in.Request.Candidates {
				if in.Request.Candidates[i].WorkerID == rec.WorkerID {
					cand = &in.Request.Candidates[i]
					break
				}
			}
		}
		if cand != nil {
			fIn.HasCand, fIn.StaleBaggageTokens = true, cand.StaleBaggageTokens
			fIn.CacheCompatible, fIn.ProjectionSupported = cand.CacheCompatible, cand.ProjectionSupported
			fIn.StartupCostUnits, fIn.QueueDelayUnits = cand.StartupCostUnits, cand.QueueDelayUnits
			fIn.PinMismatch = in.Request.RequiredModelPin != "" && cand.Model != in.Request.RequiredModelPin
		}
	}
	o, err := ceadaptf5.TryEncodeAffinityFeatures(fIn)
	if err != nil {
		return cogitamus.ContextAffinityInput{HasCoverage: in.CoverageComplete}, contextelastic.AffinityChoiceFreshDispatch
	}
	return cogitamus.ContextAffinityInput{
		OverlapBin: int(o.OverlapBin), StaleBaggageBin: int(o.BaggageBin), CacheCompatBin: int(o.CacheCompat),
		StartupCostBin: int(o.StartupBin), QueueDelayBin: int(o.QueueBin), ProjectedSavingsBin: int(o.ProjSavBin),
		Eligible: o.Eligible, HasCoverage: o.HasCoverage, ModelPinMatch: o.PinMatch,
	}, topChoice
}

func validateAffinitySpecialistResult(res cogitamus.ContextAffinityResult, minConf float64) string {
	ok, err := ceadaptf5.TryValidateSpecialistBounds("affinity", int64(res.Choice), int64(res.PredictedSavingsBin), 0)
	return validateSpecialistCommon(res.Receipt, res.Confidence, minConf, []float64{res.SavingsConf, res.RiskProb}, err == nil && ok)
}

// ============================================================================
// 6. Joint Model + Effort + Context Arbiter V2 Adapter (context_arbiter_v2)
// ============================================================================

// EvaluateArbiterV2 coordinates admission, context, and model transitions via
// context_arbiter_v2 and deterministic contextelastic.JointSolver fallback.
func (b ContextElasticBackend) EvaluateArbiterV2(ctx context.Context, in ContextElasticArbiterInput, meta ShadowMeta) (ContextElasticArbiterResult, error) {
	start := time.Now()
	if err := fillArbiterDefaults(&in); err != nil {
		return b.arbiterFallback(in, nil, meta, start, "invalid_input", ""), nil
	}

	mode := effectiveModeForSnapshot(b.Mode, in.Snapshot.Mode)
	shadowOnly := !mode.CanMutate()

	var baseJoint *contextelastic.JointSolveResult
	if in.JointRequest != nil {
		req := *in.JointRequest
		if req.Snapshot.Mode != "" {
			req.Snapshot.Mode = mode
		}
		jr, jErr := contextelastic.NewJointSolver().Solve(req)
		if jErr != nil {
			return b.arbiterFallback(in, nil, meta, start, "invalid_input", ""), nil
		}
		baseJoint = &jr
	}

	feat, err := encodeArbiterFeatures(in, baseJoint)
	if err != nil {
		return b.arbiterFallback(in, baseJoint, meta, start, "invalid_input", ""), nil
	}
	if !b.Resident {
		return b.arbiterFallback(in, baseJoint, meta, start, "resident_disabled", ""), nil
	}

	digest := digestText(cogitamusContextArbiterV2Model, fmt.Sprint(feat))
	res, faultTag := evalBounded(ctx, b, func(callCtx context.Context) (cogitamus.ContextArbiterV2Result, error) {
		if b.hooks != nil && b.hooks.arbiter != nil {
			return b.hooks.arbiter(callCtx, feat)
		}
		return cogitamus.ContextArbitrateV2(feat)
	}, validateArbiterSpecialistResult)
	if faultTag != "" {
		return b.arbiterFallback(in, baseJoint, meta, start, faultTag, digest), nil
	}

	mappedAction, reason := mapArbiterAction(res.Directive, in, mode, baseJoint)
	if mappedAction == contextelastic.ActionRestore && (mode.CanMutate() || in.RestoreUrgent) {
		shadowOnly = false
	}
	dirName := res.DirectiveName()
	if mappedAction == contextelastic.ActionKeep && res.Directive != cogitamus.ContextArbiterHold {
		dirName = "hold"
	}

	var elasticDec *contextelastic.Decision
	if baseJoint != nil && baseJoint.Decision.SelectedCandidate.Action == mappedAction {
		cp := baseJoint.Decision.Clone()
		cp.ShadowOnly = shadowOnly
		if cp.Validate() == nil {
			elasticDec = &cp
		}
	}
	if elasticDec == nil {
		elasticDec = buildArbiterElasticDecision(in.Snapshot, mode, mappedAction, reason, shadowOnly, res.Confidence, res.Receipt, start)
	}
	resp := singleChoiceResp("arbiter_directive", dirName, res.Confidence)
	addScoreAnswer(&resp, "tier_cap", res.TierCap, res.Confidence)
	addScoreAnswer(&resp, "effort_cap", res.EffortCap, res.Confidence)
	syncRes := b.recordSuccess(HookContextElasticArbiter, "arbiter_directive", cogitamusContextArbiterV2Model, digest, res.Receipt, resp, meta, start)
	return ContextElasticArbiterResult{
		Decision:        syncRes,
		ElasticDecision: elasticDec,
		JointResult:     baseJoint,
		Specialist:      &res,
		Action:          mappedAction,
		TierCap:         res.TierCap,
		EffortCap:       res.EffortCap,
		ShadowOnly:      shadowOnly,
	}, nil
}

func (b ContextElasticBackend) arbiterFallback(
	in ContextElasticArbiterInput,
	baseJoint *contextelastic.JointSolveResult,
	meta ShadowMeta,
	start time.Time,
	faultTag string,
	digest string,
) ContextElasticArbiterResult {
	mode := effectiveModeForSnapshot(b.Mode, in.Snapshot.Mode)
	action := contextelastic.ActionKeep
	dirName := "hold"
	reason := contextelastic.ReasonFallbackDeterministic
	shadowOnly := !mode.CanMutate()

	var elasticDec *contextelastic.Decision
	if in.RestoreUrgent && arbiterRestoreAuthorized(in, mode) == contextelastic.ReasonRestoreRequested {
		action, dirName, reason, shadowOnly = contextelastic.ActionRestore, "restore", contextelastic.ReasonRestoreRequested, false
	} else if baseJoint != nil {
		cp := baseJoint.Decision.Clone()
		elasticDec = &cp
		action, shadowOnly = cp.SelectedCandidate.Action, cp.ShadowOnly
		dirName = directiveNameForAction(action)
	}
	if elasticDec == nil && in.Snapshot.Validate() == nil {
		elasticDec = buildArbiterElasticDecision(in.Snapshot, mode, action, reason, shadowOnly, 1.0, "", start)
	}
	if digest == "" {
		digest = digestText(ContextElasticFallbackModelID, "arbiter:"+dirName)
	}
	resp := singleChoiceResp("arbiter_directive", dirName, 1.0)
	syncRes := b.recordFallback(HookContextElasticArbiter, "arbiter_directive", digest, resp, faultTag, meta, start)
	return ContextElasticArbiterResult{
		Decision:        syncRes,
		ElasticDecision: elasticDec,
		JointResult:     baseJoint,
		Action:          action,
		TierCap:         4,
		EffortCap:       3,
		ShadowOnly:      shadowOnly,
		FallbackUsed:    true,
		FallbackReason:  contextelastic.ReasonFallbackDeterministic,
	}
}

func fillArbiterDefaults(in *ContextElasticArbiterInput) error {
	if in.JointRequest != nil {
		if in.Snapshot.SnapshotID == "" {
			in.Snapshot = in.JointRequest.Snapshot
		}
		if in.Capabilities.Surface == "" {
			in.Capabilities = in.JointRequest.Capabilities
		}
	}
	return validateCommonControlInputs(
		in.Snapshot, in.Capabilities, in.Budget,
		[]int64{int64(in.RecentErrorCount), int64(in.DissentCount), int64(in.QuotaRecent429s)},
		[]float64{in.BudgetRemainingPct, in.QuotaRemainingPct, in.CacheBustUSD, in.ExpectedSavingsUSD, in.BreakEvenMargin},
	)
}

func encodeArbiterFeatures(in ContextElasticArbiterInput, baseJoint *contextelastic.JointSolveResult) (cogitamus.ContextArbiterV2Input, error) {
	fIn := ceadaptf5.ArbiterFeatIn{
		AdmissionProp: int64(in.AdmissionProposal), ContextTaperProp: int64(in.ContextTaperProposal), ModelTaperProp: int64(in.ModelTaperProposal),
		ArmModelTaper: in.Snapshot.Arm.ModelTaper, ArmContextManage: in.Snapshot.Arm.ContextManage, ArmAdmission: in.Snapshot.Arm.Admission,
		RecentErrorCount: int64(in.RecentErrorCount), DissentCount: int64(in.DissentCount), GenRework: in.GenRework,
		JointDistressActive: in.JointRequest != nil && in.JointRequest.DistressActive,
		DerivedStakes: int64(deriveStakesBin(in.TaskCostTier, in.Snapshot.Role, in.GraphDifficultyPrior)),
		ObservedCovPct: int64(in.Snapshot.ObservedCoveragePct), CovGapCount: int64(len(in.Snapshot.CoverageGaps)),
		Streaming: in.Streaming, PendingReview: in.PendingReview, IncompleteGroup: in.IncompleteGroup,
		JointCovIncomplete: in.JointRequest != nil && !in.JointRequest.CoverageComplete,
		AtIdleBoundary: in.AtIdleBoundary, CleanLease: in.CleanLease, Metering: decFariUtf8(string(in.Snapshot.Metering), 32),
	}
	if in.JointBreakEvenBin != nil {
		fIn.HasBeOverride, fIn.BeOverride = true, int64(*in.JointBreakEvenBin)
	} else if baseJoint != nil && baseJoint.Selected.Candidate.Action != contextelastic.ActionKeep {
		fIn.HasJointNonkeep, fIn.JointBeRatio = true, baseJoint.Selected.BreakEvenRatio
	} else if in.ExpectedSavingsUSD > 0 || in.CacheBustUSD > 0 {
		fIn.HasUsdSignal = true
		fIn.ComputedKvEcon = int64(cogitamus.BinKVEconomics(true, in.CacheCold, in.CachePreserved, in.CacheBustUSD, in.ExpectedSavingsUSD, in.BreakEvenMargin))
	}
	if in.DistressBin != nil {
		fIn.HasDistressOverride, fIn.DistressOverride = true, int64(*in.DistressBin)
	}
	if in.StakesBin != nil {
		fIn.HasStakesOverride, fIn.StakesOverride = true, int64(*in.StakesBin)
	}
	o, err := ceadaptf5.TryEncodeArbiterFeatures(fIn)
	if err != nil {
		return cogitamus.ContextArbiterV2Input{}, err
	}
	if !o.Ok {
		return cogitamus.ContextArbiterV2Input{}, errors.New(o.ErrMsg)
	}
	return cogitamus.ContextArbiterV2Input{
		ArmMask: int(o.ArmMask), AdmissionProp: in.AdmissionProposal, ContextTaperProp: in.ContextTaperProposal,
		ModelTaperProp: in.ModelTaperProposal, JointBreakEvenBin: int(o.KvBin),
		BudgetBin: binBudgetFromNode(in.Budget, in.BudgetConfigured, in.BudgetRemainingPct),
		QuotaBin: cogitamus.BinQuotaPressure(in.QuotaConfigured, in.QuotaRemainingPct, in.QuotaRecent429s, in.QuotaCongested, 25, 8),
		DistressBin: int(o.Distress), StakesBin: int(o.Stakes), RestoreUrgent: in.RestoreUrgent,
		HasCoverageGap: o.HasGap, IsCleanBoundary: o.CleanBoundary, IsCallMetered: o.CallMetered, CanEscalate: in.CanEscalate,
	}, nil
}

func validateArbiterSpecialistResult(res cogitamus.ContextArbiterV2Result, minConf float64) string {
	ok, err := ceadaptf5.TryValidateSpecialistBounds("arbiter", int64(res.Directive), int64(res.TierCap), int64(res.EffortCap))
	return validateSpecialistCommon(res.Receipt, res.Confidence, minConf, nil, err == nil && ok)
}

func arbiterRestoreAuthorized(in ContextElasticArbiterInput, mode contextelastic.Mode) contextelastic.ReasonCode {
	_, roleErr := contextelastic.CheckRoleActionAllowed(in.Snapshot.Role, contextelastic.ActionRestore, mode)
	r, err := ceadaptf5.TryArbiterRestoreReason(in.Snapshot.Arm.AllowsAction(contextelastic.ActionRestore), in.Capabilities.CheckAction(contextelastic.ActionRestore) == nil, roleErr == nil)
	if err != nil {
		return contextelastic.ReasonAuthorityDenied
	}
	return contextelastic.ReasonCode(r)
}

func mapArbiterAction(dir int, in ContextElasticArbiterInput, mode contextelastic.Mode, baseJoint *contextelastic.JointSolveResult) (contextelastic.ActionKind, contextelastic.ReasonCode) {
	restoreReason := ""
	if in.RestoreUrgent || dir == cogitamus.ContextArbiterRestore {
		restoreReason = string(arbiterRestoreAuthorized(in, mode))
	}
	pre, err := ceadaptf5.TryResolveArbiterCandidate(
		int64(dir), in.RestoreUrgent, decFariUtf8(restoreReason, 64), mode == contextelastic.ModeOff,
		int64(in.ContextTaperProposal), int64(in.ModelTaperProposal),
		in.Capabilities.SupportsAction(contextelastic.ActionProject), in.CanEscalate,
		in.Streaming || in.PendingReview || in.IncompleteGroup, in.AtIdleBoundary, in.CleanLease,
	)
	if err != nil {
		return contextelastic.ActionKeep, contextelastic.ReasonNoChange
	}
	if pre.Done {
		return contextelastic.ActionKind(pre.Action), contextelastic.ReasonCode(pre.Reason)
	}
	act := contextelastic.ActionKind(pre.Action)
	_, roleErr := contextelastic.CheckRoleActionAllowed(in.Snapshot.Role, act, mode)
	fin, fErr := ceadaptf5.TryFinalizeArbiterAction(
		pre.Action, in.Snapshot.Arm.AllowsAction(act), in.Capabilities.CheckAction(act) == nil,
		roleErr == nil, baseJoint != nil && baseJoint.Selected.Candidate.Action == contextelastic.ActionKeep,
	)
	if fErr != nil {
		return contextelastic.ActionKeep, contextelastic.ReasonNoChange
	}
	return contextelastic.ActionKind(fin.Action), contextelastic.ReasonCode(fin.Reason)
}

func buildArbiterElasticDecision(
	snap contextelastic.ContextSnapshot,
	mode contextelastic.Mode,
	action contextelastic.ActionKind,
	reason contextelastic.ReasonCode,
	shadowOnly bool,
	conf float64,
	receipt string,
	now time.Time,
) *contextelastic.Decision {
	snap.Mode = mode
	snapDigest, err := snap.CanonicalDigest()
	if err != nil {
		return nil
	}
	decID, err := contextelastic.ComputeDecisionID(snap.ScopeID, snap.EventID, snapDigest, snap.PolicyRevision, snap.Arm.Arm)
	if err != nil {
		return nil
	}
	if now.IsZero() {
		now = snap.ObservedAt
	}
	candID := contextelastic.OpaqueToken("cand_arb", string(action), true)
	if receipt != "" {
		candID = contextelastic.OpaqueToken("cand_arb", receipt, true)
	}
	dec := contextelastic.Decision{
		SchemaVersion:     contextelastic.SchemaVersion,
		VocabularyVersion: contextelastic.VocabularyVersion,
		VocabularyDigest:  contextelastic.VocabularyDigest(),
		DecisionID:        decID,
		ScopeID:           snap.ScopeID,
		EventID:           snap.EventID,
		SnapshotID:        snap.SnapshotID,
		SnapshotDigest:    snapDigest,
		TriggerPoint:      snap.TriggerPoint,
		Mode:              mode,
		Arm:               snap.Arm.Clone(),
		PolicyRevision:    snap.PolicyRevision,
		SelectedCandidate: contextelastic.Candidate{
			CandidateID:    candID,
			Action:         action,
			Confidence:     clampUnit(conf),
			FallbackAction: contextelastic.ActionKeep,
			IsUnchanged:    action == contextelastic.ActionKeep,
			RequiredCaps:   contextelastic.RequiredCapabilitiesForAction(action),
			Preconditions: contextelastic.SafetyPreconditions{
				ExpectedPlanHead:           snap.PlanHead,
				ExpectedAuthorityEpoch:     snap.AuthorityEpoch,
				ExpectedTaskGeneration:     snap.TaskGeneration,
				ExpectedWorkingSetRevision: snap.WorkingSetRevision,
				ExpectedBudgetRevision:     snap.BudgetRevision,
				RequiresNonStreaming:       true,
				RequiresCompleteToolGroups: true,
			},
		},
		ReasonCodes:         []contextelastic.ReasonCode{reason},
		TargetWorkingSetRev: snap.WorkingSetRevision,
		Deadline:            now.UTC().Add(5 * time.Second),
		RequiredCaps:        contextelastic.RequiredCapabilitiesForAction(action),
		ShadowOnly:          shadowOnly,
		Summary:             contextelastic.RedactSummary(fmt.Sprintf("%s_%s_%s", mode, snap.Arm.Arm, action), 160),
		CreatedAt:           now.UTC(),
	}
	if dec.Validate() != nil {
		return nil
	}
	return &dec
}

func directiveNameForAction(a contextelastic.ActionKind) string {
	d, err := ceadaptf5.TryDirectiveNameForAction(decFariUtf8(string(a), 32))
	if err != nil {
		return "hold"
	}
	return d
}

// ============================================================================
// Shared Bounded Execution, Validation & Redacted Async Sink Helpers
// ============================================================================

type boundedEvalOutcome[T any] struct {
	res T
	err error
}

var errPanicRecovered = errors.New("contextelastic: panic recovered")

func (b ContextElasticBackend) effectiveMinConfidence() (float64, bool) {
	r, err := TryF5CeEffectiveMinConf(b.MinConfidence, DefaultContextElasticMinConfidence)
	if err != nil {
		return 0, false
	}
	return r.F0, r.F1
}

func (b ContextElasticBackend) effectiveTimeout() time.Duration {
	if b.CallTimeout <= 0 {
		return DefaultContextElasticTimeout
	}
	return b.CallTimeout
}

func evalBounded[T any](
	ctx context.Context,
	b ContextElasticBackend,
	fn func(context.Context) (T, error),
	validate func(T, float64) string,
) (T, string) {
	var zero T
	minConf, ok := b.effectiveMinConfidence()
	if !ok {
		return zero, "invalid_input"
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return zero, "timeout"
	}
	if b.Resident && b.hooks == nil {
		warmContextElasticResidentOnce()
	}
	callCtx, cancel := context.WithTimeout(ctx, b.effectiveTimeout())
	defer cancel()

	ch := make(chan boundedEvalOutcome[T], 1)
	go func() {
		var out boundedEvalOutcome[T]
		defer func() {
			if r := recover(); r != nil {
				out.err = errPanicRecovered
			}
			ch <- out
		}()
		out.res, out.err = fn(callCtx)
	}()

	select {
	case <-callCtx.Done():
		return zero, "timeout"
	case out := <-ch:
		if out.err != nil {
			if errors.Is(out.err, errPanicRecovered) {
				return zero, "panic"
			}
			if errors.Is(out.err, context.DeadlineExceeded) || errors.Is(out.err, context.Canceled) {
				return zero, "timeout"
			}
			return zero, classifySpecialistError(out.err)
		}
		if fault := validate(out.res, minConf); fault != "" {
			return zero, fault
		}
		return out.res, ""
	}
}

func classifySpecialistError(err error) string {
	v, fErr := TryF5CeClassifySpecialistError(decFariNorm(err.Error(), 512))
	if fErr != nil {
		return "bad_frame"
	}
	return v
}

func validateSpecialistCommon(receipt string, conf, minConf float64, probs []float64, boundsOK bool) string {
	if len(probs) <= 64 {
		v, err := TryF5CeValidateSpecialistCommon(validateReceiptToken(receipt), boundsOK, conf, minConf, probs)
		if err == nil {
			return v
		}
	}
	if !validateReceiptToken(receipt) || !boundsOK {
		return "bad_frame"
	}
	for _, p := range probs {
		if !isFiniteProb(p) {
			return "non_finite"
		}
	}
	if !isFiniteProb(conf) {
		return "non_finite"
	}
	if conf < minConf {
		return "low_confidence"
	}
	return ""
}

func (b ContextElasticBackend) recordSuccess(hook, primaryQID, model, digest, receipt string, resp CreateDecisionResponse, meta ShadowMeta, start time.Time) SyncDecisionResult {
	return b.emitObservation(hook, primaryQID, model, digest, receipt, resp, false, "", meta, start)
}

func (b ContextElasticBackend) recordFallback(hook, primaryQID, digest string, resp CreateDecisionResponse, faultTag string, meta ShadowMeta, start time.Time) SyncDecisionResult {
	return b.emitObservation(hook, primaryQID, ContextElasticFallbackModelID, digest, "", resp, true, "fallback_deterministic:"+faultTag, meta, start)
}

func (b ContextElasticBackend) emitObservation(
	hook, primaryQID, model, digest, receipt string,
	resp CreateDecisionResponse,
	fallbackUsed bool,
	redactedErr string,
	meta ShadowMeta,
	start time.Time,
) SyncDecisionResult {
	cleanMeta := redactShadowMeta(hook, meta, receipt)
	spec := PromptSpec{
		Hook:              hook,
		PrimaryQuestionID: primaryQID,
		InputDigest:       digest,
		Request: CreateDecisionRequest{
			Model:         model,
			Input:         []Content{NewTextContent(fmt.Sprintf("hook=%s digest=%s", hook, digest))},
			Questions:     map[string]Question{primaryQID: questionSchemaForResponse(resp, primaryQID)},
			QuestionOrder: []string{primaryQID},
		},
	}
	latency := max(int64(0), time.Since(start).Milliseconds())
	var obsErr error
	if redactedErr != "" {
		obsErr = errors.New(contextelastic.RedactSummary(redactedErr, 128))
	}
	obs := buildObservation(ShadowRequest{Spec: spec, Meta: cleanMeta}, resp, latency, model, "", fallbackUsed, obsErr, time.Now().UTC())
	obs.InputTokens = 0
	obs.FallbackUsed = fallbackUsed
	if redactedErr != "" {
		obs.ErrorText = contextelastic.RedactSummary(redactedErr, 128)
		populateObservationAnswerFields(&obs, resp, primaryQID)
	}
	sanitizeObservationFields(&obs)

	if b.Runner != nil {
		// Async redacted sink ONLY: NEVER calls EvaluateSync or Transport.CreateDecision.
		b.Runner.enqueueSyncPersist(obs, cleanMeta)
		b.Runner.completed.Add(1)
		if fallbackUsed {
			b.Runner.fallbacks.Add(1)
		}
	}
	return SyncDecisionResult{
		Observation:  obs,
		Response:     resp,
		DecisionID:   cleanMeta.DecisionID,
		UsedModel:    model,
		LatencyMs:    latency,
		FallbackUsed: fallbackUsed,
	}
}

func singleChoiceResp(qid, choice string, conf float64) CreateDecisionResponse {
	return CreateDecisionResponse{
		Answers: map[string]Answer{
			qid: {
				Choice:        &ChoiceAnswer{Choice: choice, Probabilities: map[string]float64{choice: conf}},
				Confidence:    conf,
				Applicability: 1,
			},
		},
	}
}

func addNoulAnswer(resp *CreateDecisionResponse, qid string, val bool, prob, conf float64) {
	resp.Answers[qid] = Answer{
		Noul:          noulAnswer(val, prob),
		Confidence:    conf,
		Applicability: 1,
	}
}

func addScoreAnswer(resp *CreateDecisionResponse, qid string, level int, conf float64) {
	resp.Answers[qid] = Answer{
		Score:         &ScoreAnswer{Score: float64(level), MostLikelyLevel: level},
		Confidence:    conf,
		Applicability: 1,
	}
}

func questionSchemaForResponse(resp CreateDecisionResponse, primaryQID string) Question {
	if ans, ok := resp.Answers[primaryQID]; ok {
		switch {
		case ans.Choice != nil:
			return Question{Choice: &ChoiceQuestion{Criteria: map[string]string{ans.Choice.Choice: ans.Choice.Choice}}}
		case ans.Noul != nil:
			return Question{Noul: &NoulQuestion{}}
		case ans.Score != nil:
			return Question{Score: &ScoreQuestion{Criteria: []string{"0", "1", "2", "3"}}}
		}
	}
	return Question{Choice: &ChoiceQuestion{Criteria: map[string]string{"keep": "keep"}}}
}

func populateObservationAnswerFields(obs *Observation, resp CreateDecisionResponse, primaryQID string) {
	ans, ok := resp.Answers[primaryQID]
	if !ok {
		return
	}
	obs.Confidence = ans.Confidence
	obs.Applicability = ans.Applicability
	switch {
	case ans.Noul != nil:
		obs.QuestionType = string(QuestionTypeNoul)
		val := ans.Noul.Value
		obs.PredictedBool = &val
		obs.PredictedLabel = strconv.FormatBool(val)
		obs.PredictedProb = ans.Noul.TrueProbability
	case ans.Choice != nil:
		obs.QuestionType = string(QuestionTypeChoice)
		obs.PredictedLabel = ans.Choice.Choice
		obs.PredictedBool = nil
		obs.Probabilities = cloneProbMap(ans.Choice.Probabilities)
		obs.PredictedProb = ans.Choice.Probabilities[ans.Choice.Choice]
	case ans.Score != nil:
		obs.QuestionType = string(QuestionTypeScore)
		sc := ans.Score.Score
		obs.PredictedScore = &sc
		obs.PredictedLabel = strconv.Itoa(ans.Score.MostLikelyLevel)
	}
}

func redactShadowMeta(hook string, meta ShadowMeta, receipt string) ShadowMeta {
	out := ShadowMeta{BaselineBool: meta.BaselineBool}
	switch {
	case receipt != "" && validateReceiptToken(receipt):
		out.DecisionID = receipt
	case strings.TrimSpace(meta.DecisionID) != "":
		out.DecisionID = contextelastic.OpaqueToken("dec", meta.DecisionID, true)
	default:
		out.DecisionID = fmt.Sprintf("ce-fb-%s-%d-%d", strings.TrimPrefix(hook, "context_elastic_"), time.Now().UTC().UnixNano(), fallbackSeq.Add(1))
	}
	if strings.TrimSpace(meta.SwarmID) != "" {
		out.SwarmID = contextelastic.OpaqueToken("scope", meta.SwarmID, true)
	}
	if strings.TrimSpace(meta.TaskName) != "" {
		out.TaskName = contextelastic.OpaqueToken("task", meta.TaskName, true)
	}
	if strings.TrimSpace(meta.RunID) != "" {
		out.RunID = contextelastic.OpaqueToken("run", meta.RunID, true)
	}
	if strings.TrimSpace(meta.NodeID) != "" {
		out.NodeID = contextelastic.OpaqueToken("node", meta.NodeID, true)
	}
	if strings.TrimSpace(meta.BaselineLabel) != "" {
		out.BaselineLabel = contextelastic.RedactSummary(meta.BaselineLabel, 128)
	}
	return out
}

func sanitizeObservationFields(obs *Observation) {
	if obs.SwarmID != "" {
		obs.SwarmID = contextelastic.OpaqueToken("scope", obs.SwarmID, true)
	}
	if obs.TaskName != "" {
		obs.TaskName = contextelastic.OpaqueToken("task", obs.TaskName, true)
	}
	if obs.RunID != "" {
		obs.RunID = contextelastic.OpaqueToken("run", obs.RunID, true)
	}
	if obs.NodeID != "" {
		obs.NodeID = contextelastic.OpaqueToken("node", obs.NodeID, true)
	}
	if obs.PredictedLabel != "" {
		obs.PredictedLabel = contextelastic.RedactSummary(obs.PredictedLabel, 128)
	}
	if obs.ErrorText != "" {
		obs.ErrorText = contextelastic.RedactSummary(obs.ErrorText, 256)
	}
	if obs.BlockReason != "" {
		obs.BlockReason = contextelastic.RedactSummary(obs.BlockReason, 128)
	}
}

func validateCommonControlInputs(
	snap contextelastic.ContextSnapshot,
	caps contextelastic.HostCapabilities,
	budget *contextelastic.BudgetNodeSnapshot,
	counts []int64,
	floats []float64,
) error {
	if err := snap.Validate(); err != nil {
		return err
	}
	if err := caps.Validate(); err != nil {
		return err
	}
	if !validBudgetSnapshot(budget) {
		return errors.New("invalid budget snapshot")
	}
	code, err := ceadaptf5.TryValidateCountsAndFloats(counts, floats)
	if err != nil || code == 1 {
		return errors.New("negative counts")
	}
	if code == 2 {
		return errors.New("invalid float input")
	}
	return nil
}

func effectiveModeForAdmission(backendMode, policyMode, snapMode contextelastic.Mode) contextelastic.Mode {
	v, err := TryF5CeEffectiveModeAdmission(decFariUtf8(string(backendMode), 32), decFariUtf8(string(policyMode), 32),
		decFariUtf8(string(snapMode), 32), policyMode.Valid(), snapMode.Valid(), decFariUtf8(string(backendMode.OrDefault()), 32))
	if err != nil {
		return backendMode.OrDefault()
	}
	return contextelastic.Mode(v)
}

func effectiveModeForSnapshot(backendMode, snapMode contextelastic.Mode) contextelastic.Mode {
	v, err := TryF5CeEffectiveModeSnapshot(decFariUtf8(string(backendMode), 32), decFariUtf8(string(snapMode), 32),
		snapMode.Valid(), decFariUtf8(string(backendMode.OrDefault()), 32))
	if err != nil {
		return backendMode.OrDefault()
	}
	return contextelastic.Mode(v)
}

func validBudgetSnapshot(b *contextelastic.BudgetNodeSnapshot) bool {
	return b == nil || (b.AllocatedUnits >= 0 && b.SubtreeSpentUnits >= 0 && b.ReservedUnits >= 0)
}

func binBudgetFromNode(b *contextelastic.BudgetNodeSnapshot, configured bool, remPct float64) int {
	var eff, spent int64
	if b != nil {
		eff, spent = b.EffectiveAllowance(), b.SubtreeSpentUnits
	}
	o, err := ceadaptf5.TryComputeBudgetRemPct(b != nil, eff, spent, configured, remPct)
	if err != nil || o.Exhausted {
		return cogitamus.BudgetExhausted
	}
	return cogitamus.BinBudgetRemaining(o.Configured, o.RemPct, 30, 10)
}

func binContextPressure(total, elastic, hard int64) int {
	v, _ := TryF5CeBinContextPressure(total, elastic, hard)
	return int(v)
}

func encodeSourceKind(kind string) int {
	v, _ := TryF5CeEncodeSourceKind(decFariNorm(kind, 64))
	return int(v)
}

func encodeTrustClass(t contextelastic.TrustClass) int {
	v, _ := TryF5CeEncodeTrustClass(decFariUtf8(string(t), 32))
	return int(v)
}

func deriveStakesBin(costTier, role string, ddpPrior int) int {
	v, _ := TryF5CeDeriveStakesBin(int64(costRankFromTier(costTier)), decFariUtf8(role, 32), int64(ddpPrior))
	return int(v)
}

func validateReceiptToken(receipt string) bool {
	return strings.TrimSpace(receipt) != "" &&
		contextelastic.ValidateOpaqueToken("specialist.receipt", receipt, true) == nil
}

func isFiniteProb(v float64) bool {
	ok, err := TryF5IsValidUnitProb(v)
	return err == nil && ok
}

func clampUnit(v float64) float64 {
	r, _ := TryF5CeClampUnit(v)
	return r
}
