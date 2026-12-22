package decisions

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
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
	addScoreAnswer(&resp, "size_class", binInt64(basePreview.Result.OriginalExtent.Tokens, 512, 2048, 8192), 1.0)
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
	switch req.Kind {
	case contextelastic.AdmissionKindBuildSuccess:
		if b := req.BuildSuccess; b != nil && hasNegativeInt64(b.ExactTokens, int64(b.TotalLines), b.HardLimitTokens) {
			return errors.New("negative build_success counts")
		}
	case contextelastic.AdmissionKindFailedTest:
		if f := req.FailedTest; f != nil && hasNegativeInt64(f.ExactTokens, int64(f.TotalLines), f.HardLimitTokens, int64(f.PassedCount), int64(f.FailedCount), int64(f.SkippedCount)) {
			return errors.New("negative failed_test counts")
		}
	case contextelastic.AdmissionKindUnchangedRead:
		if u := req.UnchangedRead; u != nil && hasNegativeInt64(u.ExactTokens, int64(u.TotalLines), u.HardLimitTokens) {
			return errors.New("negative unchanged_read counts")
		}
	case contextelastic.AdmissionKindBoardDelta:
		if bd := req.BoardDelta; bd != nil && hasNegativeInt64(bd.ExactTokens, bd.TargetTokens, bd.HardLimitTokens) {
			return errors.New("negative board_delta counts")
		}
	}
	return nil
}

func encodeAdmissionFeatures(in ContextElasticAdmissionInput, base contextelastic.AdmissionPreview) (cogitamus.ContextAdmissionInput, error) {
	kind := cogitamus.ContextAdmissionKindUnknown
	switch in.Request.Kind {
	case contextelastic.AdmissionKindBuildSuccess:
		kind = cogitamus.ContextAdmissionKindBuildOK
	case contextelastic.AdmissionKindFailedTest:
		kind = cogitamus.ContextAdmissionKindTestFail
	case contextelastic.AdmissionKindUnchangedRead:
		kind = cogitamus.ContextAdmissionKindUnchangedRead
	case contextelastic.AdmissionKindBoardDelta:
		kind = cogitamus.ContextAdmissionKindBoardDelta
	case contextelastic.AdmissionKindUnknown:
		if in.IsToolGeneric {
			kind = cogitamus.ContextAdmissionKindToolGeneric
		}
	}

	var restoreAvail, exactReq, partialOrMal, urgentOblig, dupVersion bool
	var purpose string
	switch in.Request.Kind {
	case contextelastic.AdmissionKindBuildSuccess:
		if b := in.Request.BuildSuccess; b != nil {
			restoreAvail, exactReq, purpose = b.RestoreAvailable, b.ExactContentRequested, b.Purpose
			partialOrMal = b.Partial || b.Malformed || b.UnknownFormat || b.HasUnclassifiedError || b.IncompleteGroup || !b.Succeeded
		}
	case contextelastic.AdmissionKindFailedTest:
		if f := in.Request.FailedTest; f != nil {
			restoreAvail, exactReq, purpose = f.RestoreAvailable, f.ExactContentRequested, f.Purpose
			partialOrMal = f.Partial || f.Malformed || f.UnknownFormat || f.HasUnclassifiedError || f.IncompleteGroup
		}
	case contextelastic.AdmissionKindUnchangedRead:
		if u := in.Request.UnchangedRead; u != nil {
			restoreAvail = u.RestoreAvailable || u.StillVisibleInWorkingSet
			exactReq, purpose = u.ExactContentRequested, u.Purpose
			partialOrMal = u.Partial || u.Malformed || u.UnknownFormat || u.HasUnclassifiedError || u.IncompleteGroup
			dupVersion = u.PriorVersion > 0 && u.PriorVersion == u.CurrentVersion && (u.PriorDigest == "" && u.CurrentDigest == "" || u.PriorDigest == u.CurrentDigest)
		}
	case contextelastic.AdmissionKindBoardDelta:
		if bd := in.Request.BoardDelta; bd != nil {
			restoreAvail, exactReq, purpose = bd.RestoreAvailable, bd.ExactContentRequested, bd.Purpose
			partialOrMal = bd.Partial || bd.Malformed || bd.UnknownFormat || bd.HasUnclassifiedError || bd.IncompleteGroup
			for _, e := range bd.Entries {
				if e.IsUnknown || e.IsPartialOrMalformed || strings.TrimSpace(e.EntryID) == "" || strings.TrimSpace(e.RenderedText) == "" {
					partialOrMal = true
				}
				if e.MentionsMe || e.IsCorrection || e.IsReview || e.IsBallot || e.IsPin {
					urgentOblig = true
				}
			}
		}
	}
	if in.Live.Streaming || in.Live.PendingReview || in.Live.IncompleteGroup {
		partialOrMal = true
	}
	if base.Result.OmittedObligations > 0 {
		urgentOblig = true
	}

	hasValidRef := restoreAvail && in.Request.Handle != nil
	if hasValidRef {
		if purpose == "" {
			purpose = in.Request.Handle.Purpose
		}
		if err := in.Request.Handle.CanMaterialize(in.Snapshot.ObservedAt, in.Snapshot.ScopeID, in.Snapshot.Role, purpose); err != nil {
			hasValidRef = false
		}
	} else if in.Request.Kind == contextelastic.AdmissionKindUnchangedRead && in.Request.UnchangedRead != nil && in.Request.UnchangedRead.StillVisibleInWorkingSet {
		hasValidRef = true
	}

	origTokens := base.Result.OriginalExtent.Tokens
	return cogitamus.ContextAdmissionInput{
		Kind:                 kind,
		SizeBin:              binInt64(origTokens, 512, 2048, 8192),
		PressureBin:          binContextPressure(in.Snapshot.ActiveTokensEstimate+origTokens, in.Snapshot.ElasticTargetTokens, in.Snapshot.HardWindowTokens),
		BudgetBin:            binBudgetFromNode(in.Budget, false, 0),
		HasValidRef:          hasValidRef,
		IsExactRequest:       exactReq,
		IsPartialOrMalformed: partialOrMal,
		HasUrgentObligation:  urgentOblig,
		IsDuplicateVersion:   dupVersion,
		ExceedsHardLimit:     base.Result.Blocked || (in.Snapshot.HardWindowTokens > 0 && origTokens > in.Snapshot.HardWindowTokens),
		Allowlisted:          in.Request.Kind != contextelastic.AdmissionKindUnknown && in.Request.Kind.Valid(),
	}, nil
}

func validateAdmissionSpecialistResult(res cogitamus.ContextAdmissionResult, minConf float64) string {
	boundsOK := res.Action >= cogitamus.ContextAdmissionFull && res.Action <= cogitamus.ContextAdmissionBlockSplit &&
		res.SizeClass >= 0 && res.SizeClass <= 3
	return validateSpecialistCommon(res.Receipt, res.Confidence, minConf, []float64{res.NeedsSplitProb}, boundsOK)
}

func reconcileAdmissionPreview(base contextelastic.AdmissionPreview, policy contextelastic.AdmissionPolicy, rawInput string, res cogitamus.ContextAdmissionResult) contextelastic.AdmissionPreview {
	out := base
	if out.Result.Blocked || res.Action != cogitamus.ContextAdmissionFull || !out.Mutated {
		return out
	}
	out.Mutated = false
	out.OutboundText = rawInput
	out.Result.RenderedText = rawInput
	out.PreviewBytes = out.OriginalBytes
	out.Result.ProjectedBytes = out.OriginalBytes
	out.Result.ProjectedTokens = out.Result.OriginalExtent.Tokens
	out.Result.OmittedCount = 0
	if policy.Mode.CanMutate() {
		out.Result.Outcome = contextelastic.AdmissionPassThrough
		out.Result.Action = contextelastic.ActionKeep
		out.Result.Reason = contextelastic.ReasonNoChange
		out.Result.Shortened = false
		out.Decision.SelectedCandidate.Action = contextelastic.ActionKeep
		out.Decision.SelectedCandidate.IsUnchanged = true
	}
	return out
}

func admissionActionChoiceFromPreview(prev contextelastic.AdmissionPreview) string {
	if prev.Mode == contextelastic.ModeOff && !prev.Result.Blocked {
		return "keep"
	}
	switch prev.Result.Outcome {
	case contextelastic.AdmissionShortened:
		return "excerpt"
	case contextelastic.AdmissionDeduped:
		return "dedupe_ref"
	case contextelastic.AdmissionBlockHardLimit:
		return "block_split"
	default:
		return "full"
	}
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
	maxRes := opts.MaxResidentBlocks
	if maxRes <= 0 {
		maxRes = b.MaxBatch
	}
	if maxRes <= 0 {
		maxRes = DefaultContextElasticMaxBatch
	}
	if maxRes > MaxContextElasticBatchCap {
		maxRes = MaxContextElasticBatchCap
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
	sizeBin := min(3, max(0, f.LogSizeBucket-1))
	consBin := 0
	switch {
	case !f.InventoryComplete || f.Liveness == contextelastic.LivenessUnknown || f.HasUnknown:
		consBin = 3
	case f.LiveConsumerCount >= 2:
		consBin = 2
	case f.LiveConsumerCount == 1 || f.Liveness == contextelastic.LivenessLive:
		consBin = 1
	}
	depBin := 3
	if f.DependencyDistance >= 0 {
		depBin = binInt64(int64(f.DependencyDistance), 1, 3, 8)
	}
	errBin := 0
	if f.RecentErrorNearby {
		errBin = 2
		if f.VersionChanges > 0 {
			errBin = 3
		}
	} else if f.RecentEditNearby || f.VersionChanges > 0 {
		errBin = 1
	}
	cachePos := 1
	if f.CachePositionRatio < 0.33 {
		cachePos = 0
	} else if f.CachePositionRatio >= 0.67 {
		cachePos = 2
	}

	return cogitamus.ContextValueInput{
		Tier:             max(0, min(4, f.Tier.Rank())),
		Kind:             encodeSourceKind(f.SourceKind),
		SizeBin:          sizeBin,
		AgeLastUseBin:    binInt64(int64(min(uint64(1000), f.TurnsSinceExplicitUse)), 1, 4, 12),
		ReuseCountBin:    binInt64(int64(f.RepeatedAddressCount), 0, 2, 5),
		LiveConsumersBin: consBin,
		DepDistanceBin:   depBin,
		ErrorOrReworkBin: errBin,
		CachePosBin:      cachePos,
		RestoreCostBin:   binInt64(f.ReconstructionCostTokens, 512, 2048, 8192),
		Recoverable:      f.RestoreAvailable,
		Superseded:       f.Superseded,
		Pinned:           f.Pinned,
	}
}

func validateValueSpecialistResult(res cogitamus.ContextValueResult, minConf float64) string {
	probs := []float64{res.Reuse1TurnProb, res.Reuse4TurnsProb, res.Reuse16TurnsProb, res.MissRiskProb}
	return validateSpecialistCommon(res.Receipt, res.RestoreCostConf, minConf, probs, res.RestoreCostClass >= 0 && res.RestoreCostClass <= 3)
}

func adaptValueScore(f contextelastic.ContextBlockFeatures, res cogitamus.ContextValueResult) contextelastic.BlockValueScore {
	p1 := clampUnit(res.Reuse1TurnProb)
	p4 := max(p1, clampUnit(res.Reuse4TurnsProb))
	p16 := max(p4, clampUnit(res.Reuse16TurnsProb))
	pClose := max(p16, min(1.0, p16+0.05))
	miss := clampUnit(res.MissRiskProb)

	uncertain := f.Certainty < 0.5
	missingEv := !f.InventoryComplete || f.Liveness == contextelastic.LivenessUnknown || f.HasUnknown
	activeProtected := f.LiveConsumerCount > 0 || f.RecentErrorNearby
	keep := res.KeepRecommended || f.Pinned || missingEv || !f.RestoreAvailable || uncertain || activeProtected
	reason := contextelastic.ReasonOK
	switch {
	case f.Pinned:
		reason = contextelastic.ReasonPinProtected
	case missingEv:
		reason = contextelastic.ReasonMissingEvidence
	case !f.RestoreAvailable:
		reason = contextelastic.ReasonIrrecoverableSource
	case uncertain:
		reason = contextelastic.ReasonUncertainBenefit
	case keep:
		reason = contextelastic.ReasonActiveGroupProtected
	}

	evictPrio := clampUnit((1.0-miss)*0.75 + clampUnit(float64(f.SizeTokens)/32000.0)*0.25)
	if keep {
		evictPrio = 0
	}
	return contextelastic.BlockValueScore{
		BlockID:             f.BlockID,
		ReuseProb1:          p1,
		ReuseProb4:          p4,
		ReuseProb16:         p16,
		ReuseProbClose:      pClose,
		ExpectedRestoreCost: miss * float64(f.ReconstructionCostTokens),
		MissRisk:            miss,
		EvictionPriority:    evictPrio,
		KeepRecommended:     keep,
		Reason:              reason,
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
	cacheState := 0
	if in.CachePreserved {
		cacheState = 2
	} else if in.CacheState == contextelastic.CacheContinuityCold {
		cacheState = 1
	}

	canPrune := in.Snapshot.Arm.AllowsAction(contextelastic.ActionProject) &&
		(in.Capabilities.SupportsAction(contextelastic.ActionProject) || in.Capabilities.SupportsAction(contextelastic.ActionDemote))
	canCompact := in.Snapshot.Arm.AllowsAction(contextelastic.ActionCompact) && in.Capabilities.SupportsAction(contextelastic.ActionCompact)
	canRotate := in.Snapshot.Arm.AllowsAction(contextelastic.ActionRotate) && in.Capabilities.SupportsAction(contextelastic.ActionRotate) && in.AtIdleBoundary && in.CleanLease

	kvEcon := cogitamus.KVEconUnknown
	if in.CacheState == contextelastic.CacheContinuityWarm || in.CacheState == contextelastic.CacheContinuityCold || in.CachePreserved {
		kvEcon = cogitamus.BinKVEconomics(canPrune || canCompact || canRotate, in.CacheState == contextelastic.CacheContinuityCold, in.CachePreserved, in.CacheBustUSD, in.ExpectedSavingsUSD, in.BreakEvenMargin)
	}

	remBin := 1
	if in.RemainingCalls.Max > 0 || in.RemainingCalls.Min > 0 {
		remBin = binRemainingCalls(int(max(in.RemainingCalls.Min, (in.RemainingCalls.Min+in.RemainingCalls.Max)/2)))
	}

	dormantBin := 3
	switch {
	case in.DormantBlockCount == 0 && in.DormantTokens == 0:
		dormantBin = 0
	case in.DormantBlockCount <= 2 && in.DormantTokens <= 2048:
		dormantBin = 1
	case in.DormantBlockCount <= 6 && in.DormantTokens <= 8192:
		dormantBin = 2
	}

	errBin := min(3, in.RecentErrorCount)
	if in.DissentCount > 0 {
		errBin = max(2, min(3, in.DissentCount+1))
	} else if in.GenRework && errBin == 0 {
		errBin = 1
	}

	cleanBoundary := !in.Streaming && !in.PendingReview && !in.IncompleteGroup && (in.AtIdleBoundary || in.CleanLease)
	hasGap := in.Snapshot.ObservedCoveragePct < 100 || len(in.Snapshot.CoverageGaps) > 0 || in.Streaming || in.PendingReview || in.IncompleteGroup

	return cogitamus.ContextTaperInput{
		ContextBin:         binContextTokens(in.Snapshot.ActiveTokensEstimate),
		CacheState:         cacheState,
		KVEconBin:          kvEcon,
		RemainingCallsBin:  remBin,
		DormantGroupBin:    dormantBin,
		ErrorOrDissentBin:  errBin,
		BudgetBin:          binBudgetFromNode(in.Budget, in.BudgetConfigured, in.BudgetRemainingPct),
		QuotaBin:           cogitamus.BinQuotaPressure(in.QuotaConfigured, in.QuotaRemainingPct, in.QuotaRecent429s, in.QuotaCongested, 25, 8),
		StakesBin:          deriveStakesBin(in.TaskCostTier, in.Snapshot.Role, in.GraphDifficultyPrior),
		IsCleanBoundary:    cleanBoundary,
		HasRecoverablePath: in.RestoreAvailable,
		HasCoverageGap:     hasGap,
		CallMetered:        in.Snapshot.Metering == contextelastic.MeteringCall,
		CanPrune:           canPrune,
		CanNativeCompact:   canCompact,
		CanRotate:          canRotate,
	}
}

func validateTaperSpecialistResult(res cogitamus.ContextTaperResult, minConf float64) string {
	boundsOK := res.Action >= cogitamus.ContextTaperKeep && res.Action <= cogitamus.ContextTaperRotate &&
		res.Urgency >= 0 && res.Urgency <= 3
	return validateSpecialistCommon(res.Receipt, res.Confidence, minConf, []float64{res.UrgencyConf}, boundsOK)
}

func mapTaperAction(act int, in ContextElasticTaperInput, mode contextelastic.Mode) contextelastic.ActionKind {
	if in.Streaming || in.PendingReview || in.IncompleteGroup {
		return contextelastic.ActionKeep
	}
	var out contextelastic.ActionKind
	switch act {
	case cogitamus.ContextTaperDefer:
		out = contextelastic.ActionDefer
	case cogitamus.ContextTaperPrune:
		if in.Capabilities.SupportsAction(contextelastic.ActionProject) {
			out = contextelastic.ActionProject
		} else if in.Capabilities.SupportsAction(contextelastic.ActionDemote) {
			out = contextelastic.ActionDemote
		} else {
			return contextelastic.ActionKeep
		}
	case cogitamus.ContextTaperCompact:
		out = contextelastic.ActionCompact
	case cogitamus.ContextTaperRotate:
		if !in.AtIdleBoundary || !in.CleanLease {
			return contextelastic.ActionKeep
		}
		out = contextelastic.ActionRotate
	default:
		return contextelastic.ActionKeep
	}
	if mode == contextelastic.ModeOff || !in.Snapshot.Arm.AllowsAction(out) || in.Capabilities.CheckAction(out) != nil {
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
	if !authorized || !versionExact || expiredOrMissing {
		res.Action = cogitamus.ContextRestoreAbstain
		res.PriorityRank = 0
		res.DisableEviction = false
	}

	mapped := contextelastic.ActionKeep
	if res.Action != cogitamus.ContextRestoreAbstain && authorized && versionExact && !expiredOrMissing {
		mapped = contextelastic.ActionRestore
	}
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
	action := contextelastic.ActionKeep
	actName := "abstain"
	rank := 0
	disableEviction := false
	reason := contextelastic.ReasonFallbackDeterministic

	if !authorized {
		reason = contextelastic.ReasonAuthorityDenied
	} else if !versionExact || expiredOrMissing {
		reason = contextelastic.ReasonMissingEvidence
	} else if in.Request.Reason == contextelastic.ReasonRestoreRequested && !inCooldown {
		action = contextelastic.ActionRestore
		actName = "immediate"
		rank = 3
		if in.Record != nil && in.PolicyConfig.RepeatedMissThreshold > 0 && in.Record.MissCount >= in.PolicyConfig.RepeatedMissThreshold {
			disableEviction = true
		}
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

func evaluateRestoreAuthz(in ContextElasticRestoreInput) (authorized, versionExact, expiredOrMissing, inCooldown bool) {
	if in.Record == nil || in.ExpiredOrMissing {
		return false, false, true, in.InCooldown
	}
	authz := in.Request.Authz
	if authz.Now.IsZero() {
		authz.Now = in.Request.Now
	}
	if authz.Now.IsZero() {
		authz.Now = in.Snapshot.ObservedAt
	}
	authorized = (contextelastic.AuthzChecker{}).CheckMaterialize(in.Record.Meta.Scope, authz) == nil

	exp := in.Record.Meta.ExpiresAt
	if !in.Record.Meta.Scope.ExpiresAt.IsZero() && (exp.IsZero() || in.Record.Meta.Scope.ExpiresAt.Before(exp)) {
		exp = in.Record.Meta.Scope.ExpiresAt
	}
	expiredOrMissing = in.ExpiredOrMissing || !in.Record.Meta.RestoreAvailable || (!exp.IsZero() && !authz.Now.Before(exp))

	targetVer := in.Request.ExpectedSourceVersion
	if targetVer == 0 {
		targetVer = in.Record.Meta.SourceVersion
	}
	versionExact = !in.VersionMismatch && targetVer == in.Record.Meta.SourceVersion

	cooldown := in.PolicyConfig.RestoreCooldown
	if cooldown <= 0 {
		cooldown = contextelastic.DefaultMemoryPolicyConfig().RestoreCooldown
	}
	inCooldown = in.InCooldown || (!in.LastRestoreAt.IsZero() && !authz.Now.IsZero() && authz.Now.Sub(in.LastRestoreAt) < cooldown)
	return authorized, versionExact, expiredOrMissing, inCooldown
}

func encodeRestoreFeatures(in ContextElasticRestoreInput, authorized, versionExact, expiredOrMissing, inCooldown bool) cogitamus.ContextRestoreInput {
	missCnt, sizeBin, trustCls := 0, 0, 1
	if in.Record != nil {
		missCnt = min(3, max(0, in.Record.MissCount))
		sizeBin = binInt64(max(in.Record.Meta.TokenEstimate, in.Record.Meta.OriginalTokens), 512, 2048, 8192)
		trustCls = encodeTrustClass(in.Record.Meta.Trust)
	}
	headroom := 2
	if in.Budget != nil {
		eff := in.Budget.EffectiveAllowance()
		avail := in.Budget.RemainingAvailable()
		switch {
		case avail <= 0 || (in.Record != nil && avail < max(in.Record.Meta.OriginalTokens, in.Record.Meta.TokenEstimate)):
			headroom = 0
		case float64(avail) < 0.20*float64(max(int64(1), eff)):
			headroom = 1
		case float64(avail) >= 0.50*float64(max(int64(1), eff)):
			headroom = 3
		}
	}
	return cogitamus.ContextRestoreInput{
		RepeatedMissCount:     missCnt,
		SizeBin:               sizeBin,
		BudgetHeadroomBin:     headroom,
		PriorTrustClass:       trustCls,
		ExplicitRequest:       in.Request.Reason == contextelastic.ReasonRestoreRequested,
		Authorized:            authorized,
		VersionExact:          versionExact,
		ExpiredOrMissing:      expiredOrMissing,
		InCooldown:            inCooldown,
		CheckFailureOrDissent: in.CheckFailureOrDissent,
		RepeatedReadSignal:    in.RepeatedReadSignal,
	}
}

func validateRestoreSpecialistResult(res cogitamus.ContextRestoreResult, minConf float64) string {
	boundsOK := res.Action >= cogitamus.ContextRestoreAbstain && res.Action <= cogitamus.ContextRestoreWidenAndPin &&
		res.PriorityRank >= 0 && res.PriorityRank <= 3
	return validateSpecialistCommon(res.Receipt, res.Confidence, minConf, []float64{res.RankConf, res.DisableEvictionProb}, boundsOK)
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

	choice := topChoice
	switch res.Choice {
	case cogitamus.ContextAffinityFreshDispatch:
		choice = contextelastic.AffinityChoiceFreshDispatch
	case cogitamus.ContextAffinityReuseDirect:
		if !baseRes.StarvationGuarded && feat.Eligible && feat.HasCoverage && feat.ModelPinMatch {
			choice = contextelastic.AffinityChoiceReuseDirect
		}
	case cogitamus.ContextAffinityReuseProjected:
		if !baseRes.StarvationGuarded && feat.Eligible && feat.HasCoverage && feat.ModelPinMatch {
			choice = contextelastic.AffinityChoiceReuseProjected
		}
	case cogitamus.ContextAffinityAbstainFairness:
		choice = contextelastic.AffinityChoiceFreshDispatch
		baseRes.UsedFallback = true
	}

	resp := singleChoiceResp("affinity_choice", res.ChoiceName(), res.Confidence)
	addNoulAnswer(&resp, "high_risk", res.HighRisk, res.RiskProb, res.Confidence)
	addScoreAnswer(&resp, "predicted_savings", res.PredictedSavingsBin, res.SavingsConf)
	syncRes := b.recordSuccess(HookContextElasticAffinity, "affinity_choice", cogitamusContextAffinityModel, digest, res.Receipt, resp, meta, start)
	return ContextElasticAffinityResult{Decision: syncRes, Affinity: baseRes, Choice: choice, Specialist: &res}, nil
}

func (b ContextElasticBackend) affinityFallback(baseRes contextelastic.AffinityResult, meta ShadowMeta, start time.Time, faultTag, digest string) ContextElasticAffinityResult {
	choice := contextelastic.AffinityChoiceFreshDispatch
	choiceName := "abstain_fairness"
	if baseRes.Recommended != nil && baseRes.Recommended.Eligible && !baseRes.UsedFallback {
		choice = baseRes.Recommended.Choice
		if choice != "" {
			choiceName = string(choice)
		} else {
			choiceName = "fresh_dispatch"
		}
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
	if rec == nil || !rec.Eligible {
		return cogitamus.ContextAffinityInput{Eligible: false, HasCoverage: in.CoverageComplete}, contextelastic.AffinityChoiceFreshDispatch
	}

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

	overlapBin := 0
	switch {
	case rec.OverlapTokens >= 4000 || rec.OverlapPathHits >= 3:
		overlapBin = 3
	case rec.OverlapTokens >= 1500 || rec.OverlapPathHits >= 2:
		overlapBin = 2
	case rec.OverlapTokens > 0 || rec.OverlapPathHits > 0:
		overlapBin = 1
	}

	baggageBin, cacheCompat, startupBin, queueBin, pinMatch := 0, 0, 1, 0, true
	if cand != nil {
		baggageBin = binInt64(cand.StaleBaggageTokens, 0, 1000, 4000)
		if cand.CacheCompatible {
			cacheCompat = 2
		} else if cand.ProjectionSupported {
			cacheCompat = 1
		}
		startupBin = binFloat(cand.StartupCostUnits, 0, 1.499, 2.999)
		queueBin = binFloat(cand.QueueDelayUnits, 0, 1.499, 2.999)
		if base.StarvationGuarded {
			queueBin = 3
		}
		if in.Request.RequiredModelPin != "" && cand.Model != in.Request.RequiredModelPin {
			pinMatch = false
		}
	} else if base.StarvationGuarded {
		queueBin = 3
	}

	return cogitamus.ContextAffinityInput{
		OverlapBin:          overlapBin,
		StaleBaggageBin:     baggageBin,
		CacheCompatBin:      cacheCompat,
		StartupCostBin:      startupBin,
		QueueDelayBin:       queueBin,
		ProjectedSavingsBin: binFloat(rec.BoundedScoreUnits, 0, 1.499, 3.499),
		Eligible:            rec.Eligible,
		HasCoverage:         in.CoverageComplete && !base.UsedFallback,
		ModelPinMatch:       pinMatch,
	}, rec.Choice
}

func validateAffinitySpecialistResult(res cogitamus.ContextAffinityResult, minConf float64) string {
	boundsOK := res.Choice >= cogitamus.ContextAffinityFreshDispatch && res.Choice <= cogitamus.ContextAffinityAbstainFairness &&
		res.PredictedSavingsBin >= 0 && res.PredictedSavingsBin <= 3
	return validateSpecialistCommon(res.Receipt, res.Confidence, minConf, []float64{res.SavingsConf, res.RiskProb}, boundsOK)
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
	if in.AdmissionProposal < 0 || in.AdmissionProposal > 3 ||
		in.ContextTaperProposal < 0 || in.ContextTaperProposal > 4 ||
		in.ModelTaperProposal < 0 || in.ModelTaperProposal > 3 {
		return cogitamus.ContextArbiterV2Input{}, errors.New("out-of-range proposal")
	}

	armMask := 0
	if in.Snapshot.Arm.ModelTaper {
		armMask |= cogitamus.ContextArmMaskM
	}
	if in.Snapshot.Arm.ContextManage {
		armMask |= cogitamus.ContextArmMaskC
	}
	if in.Snapshot.Arm.Admission {
		armMask |= cogitamus.ContextArmMaskA
	}

	kvBin := cogitamus.KVEconUnknown
	if in.JointBreakEvenBin != nil {
		if *in.JointBreakEvenBin < 0 || *in.JointBreakEvenBin > 4 {
			return cogitamus.ContextArbiterV2Input{}, errors.New("out-of-range break-even bin")
		}
		kvBin = *in.JointBreakEvenBin
	} else if baseJoint != nil && baseJoint.Selected.Candidate.Action != contextelastic.ActionKeep {
		r := baseJoint.Selected.BreakEvenRatio
		switch {
		case math.IsInf(r, 1) || r > 2.5:
			kvBin = cogitamus.KVEconHugeWin
		case r > 1.25:
			kvBin = cogitamus.KVEconClearWin
		case r >= 1.0:
			kvBin = cogitamus.KVEconMarginal
		default:
			kvBin = cogitamus.KVEconNetLoss
		}
	} else if in.ExpectedSavingsUSD > 0 || in.CacheBustUSD > 0 {
		kvBin = cogitamus.BinKVEconomics(true, in.CacheCold, in.CachePreserved, in.CacheBustUSD, in.ExpectedSavingsUSD, in.BreakEvenMargin)
	}

	distress := 0
	if in.DistressBin != nil {
		if *in.DistressBin < 0 || *in.DistressBin > 3 {
			return cogitamus.ContextArbiterV2Input{}, errors.New("out-of-range distress bin")
		}
		distress = *in.DistressBin
	} else {
		switch {
		case in.RecentErrorCount >= 3 || in.DissentCount >= 2 || (in.GenRework && in.RecentErrorCount >= 2):
			distress = 3
		case in.RecentErrorCount >= 2 || in.DissentCount == 1 || (in.GenRework && in.RecentErrorCount >= 1):
			distress = 2
		case in.RecentErrorCount == 1 || in.GenRework || (in.JointRequest != nil && in.JointRequest.DistressActive):
			distress = 1
		}
	}

	stakes := deriveStakesBin(in.TaskCostTier, in.Snapshot.Role, in.GraphDifficultyPrior)
	if in.StakesBin != nil {
		if *in.StakesBin < 0 || *in.StakesBin > 3 {
			return cogitamus.ContextArbiterV2Input{}, errors.New("out-of-range stakes bin")
		}
		stakes = *in.StakesBin
	}

	hasGap := in.Snapshot.ObservedCoveragePct < 100 || len(in.Snapshot.CoverageGaps) > 0 ||
		in.Streaming || in.PendingReview || in.IncompleteGroup ||
		(in.JointRequest != nil && !in.JointRequest.CoverageComplete)

	return cogitamus.ContextArbiterV2Input{
		ArmMask:           armMask,
		AdmissionProp:     in.AdmissionProposal,
		ContextTaperProp:  in.ContextTaperProposal,
		ModelTaperProp:    in.ModelTaperProposal,
		JointBreakEvenBin: kvBin,
		BudgetBin:         binBudgetFromNode(in.Budget, in.BudgetConfigured, in.BudgetRemainingPct),
		QuotaBin:          cogitamus.BinQuotaPressure(in.QuotaConfigured, in.QuotaRemainingPct, in.QuotaRecent429s, in.QuotaCongested, 25, 8),
		DistressBin:       distress,
		StakesBin:         stakes,
		RestoreUrgent:     in.RestoreUrgent,
		HasCoverageGap:    hasGap,
		IsCleanBoundary:   !in.Streaming && !in.PendingReview && !in.IncompleteGroup && (in.AtIdleBoundary || in.CleanLease),
		IsCallMetered:     in.Snapshot.Metering == contextelastic.MeteringCall,
		CanEscalate:       in.CanEscalate,
	}, nil
}

func validateArbiterSpecialistResult(res cogitamus.ContextArbiterV2Result, minConf float64) string {
	boundsOK := res.Directive >= cogitamus.ContextArbiterHold && res.Directive <= cogitamus.ContextArbiterRescueEscalate &&
		res.TierCap >= 1 && res.TierCap <= 4 && res.EffortCap >= 0 && res.EffortCap <= 3
	return validateSpecialistCommon(res.Receipt, res.Confidence, minConf, nil, boundsOK)
}

func arbiterRestoreAuthorized(in ContextElasticArbiterInput, mode contextelastic.Mode) contextelastic.ReasonCode {
	if !in.Snapshot.Arm.AllowsAction(contextelastic.ActionRestore) {
		return contextelastic.ReasonArmDisallowed
	}
	if in.Capabilities.CheckAction(contextelastic.ActionRestore) != nil {
		return contextelastic.ReasonCapabilityMissing
	}
	if _, err := contextelastic.CheckRoleActionAllowed(in.Snapshot.Role, contextelastic.ActionRestore, mode); err != nil {
		return contextelastic.ReasonAuthorityDenied
	}
	return contextelastic.ReasonRestoreRequested
}

func mapArbiterAction(dir int, in ContextElasticArbiterInput, mode contextelastic.Mode, baseJoint *contextelastic.JointSolveResult) (contextelastic.ActionKind, contextelastic.ReasonCode) {
	if in.RestoreUrgent {
		if r := arbiterRestoreAuthorized(in, mode); r != contextelastic.ReasonRestoreRequested {
			return contextelastic.ActionKeep, r
		}
		return contextelastic.ActionRestore, contextelastic.ReasonRestoreRequested
	}
	if mode == contextelastic.ModeOff {
		return contextelastic.ActionKeep, contextelastic.ReasonModeOff
	}
	var act contextelastic.ActionKind
	switch dir {
	case cogitamus.ContextArbiterAdmitOnly:
		act = contextelastic.ActionAdmit
	case cogitamus.ContextArbiterContextStep:
		switch in.ContextTaperProposal {
		case cogitamus.ContextTaperCompact:
			act = contextelastic.ActionCompact
		case cogitamus.ContextTaperRotate:
			act = contextelastic.ActionRotate
		case cogitamus.ContextTaperDefer:
			act = contextelastic.ActionDefer
		default:
			if in.Capabilities.SupportsAction(contextelastic.ActionProject) {
				act = contextelastic.ActionProject
			} else {
				act = contextelastic.ActionDemote
			}
		}
	case cogitamus.ContextArbiterModelStep:
		if in.ModelTaperProposal == cogitamus.TaperActionThinking {
			act = contextelastic.ActionChangeEffort
		} else {
			act = contextelastic.ActionChangeModel
		}
	case cogitamus.ContextArbiterJointTransition:
		act = contextelastic.ActionJointTransition
	case cogitamus.ContextArbiterRestore:
		act = contextelastic.ActionRestore
	case cogitamus.ContextArbiterRescueEscalate:
		if !in.CanEscalate {
			return contextelastic.ActionKeep, contextelastic.ReasonAuthorityDenied
		}
		return contextelastic.ActionEscalate, contextelastic.ReasonEscalationRescue
	default:
		return contextelastic.ActionKeep, contextelastic.ReasonNoChange
	}

	if act == contextelastic.ActionRestore {
		if r := arbiterRestoreAuthorized(in, mode); r != contextelastic.ReasonRestoreRequested {
			return contextelastic.ActionKeep, r
		}
		return contextelastic.ActionRestore, contextelastic.ReasonRestoreRequested
	}
	if in.Streaming || in.PendingReview || in.IncompleteGroup {
		return contextelastic.ActionKeep, contextelastic.ReasonUnsafeBoundary
	}
	if act == contextelastic.ActionRotate && (!in.AtIdleBoundary || !in.CleanLease) {
		return contextelastic.ActionKeep, contextelastic.ReasonUnsafeBoundary
	}
	if act == contextelastic.ActionJointTransition && in.ContextTaperProposal == cogitamus.ContextTaperRotate && (!in.AtIdleBoundary || !in.CleanLease) {
		return contextelastic.ActionKeep, contextelastic.ReasonUnsafeBoundary
	}
	if !in.Snapshot.Arm.AllowsAction(act) {
		return contextelastic.ActionKeep, contextelastic.ReasonArmDisallowed
	}
	if in.Capabilities.CheckAction(act) != nil {
		return contextelastic.ActionKeep, contextelastic.ReasonCapabilityMissing
	}
	if _, err := contextelastic.CheckRoleActionAllowed(in.Snapshot.Role, act, mode); err != nil {
		return contextelastic.ActionKeep, contextelastic.ReasonAuthorityDenied
	}
	if baseJoint != nil && baseJoint.Selected.Candidate.Action == contextelastic.ActionKeep && act != contextelastic.ActionEscalate {
		return contextelastic.ActionKeep, contextelastic.ReasonBreakEvenLoss
	}
	return act, contextelastic.ReasonOK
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
	switch a {
	case contextelastic.ActionAdmit:
		return "admit_only"
	case contextelastic.ActionDemote, contextelastic.ActionProject, contextelastic.ActionCompact, contextelastic.ActionRotate:
		return "context_step"
	case contextelastic.ActionChangeEffort, contextelastic.ActionChangeModel:
		return "model_step"
	case contextelastic.ActionJointTransition:
		return "joint_transition"
	case contextelastic.ActionRestore:
		return "restore"
	case contextelastic.ActionEscalate:
		return "rescue_escalate"
	default:
		return "hold"
	}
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
	if b.MinConfidence == 0 {
		return DefaultContextElasticMinConfidence, true
	}
	if !isFiniteProb(b.MinConfidence) {
		return 0, false
	}
	return b.MinConfidence, true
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
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "invalid") && strings.Contains(msg, "features"):
		return "invalid_input"
	case strings.Contains(msg, "non-finite"):
		return "non_finite"
	default:
		return "bad_frame"
	}
}

func validateSpecialistCommon(receipt string, conf, minConf float64, probs []float64, boundsOK bool) string {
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
	if hasNegativeInt64(counts...) {
		return errors.New("negative counts")
	}
	for _, v := range floats {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return errors.New("invalid float input")
		}
	}
	return nil
}

func hasNegativeInt64(vals ...int64) bool {
	for _, v := range vals {
		if v < 0 {
			return true
		}
	}
	return false
}

func effectiveModeForAdmission(backendMode, policyMode, snapMode contextelastic.Mode) contextelastic.Mode {
	if backendMode == contextelastic.ModeOff || policyMode == contextelastic.ModeOff || snapMode == contextelastic.ModeOff {
		return contextelastic.ModeOff
	}
	if policyMode.Valid() && policyMode != "" {
		return policyMode
	}
	if snapMode.Valid() && snapMode != "" {
		return snapMode
	}
	return backendMode.OrDefault()
}

func effectiveModeForSnapshot(backendMode, snapMode contextelastic.Mode) contextelastic.Mode {
	if backendMode == contextelastic.ModeOff || snapMode == contextelastic.ModeOff {
		return contextelastic.ModeOff
	}
	if snapMode.Valid() && snapMode != "" {
		return snapMode
	}
	return backendMode.OrDefault()
}

func validBudgetSnapshot(b *contextelastic.BudgetNodeSnapshot) bool {
	return b == nil || (b.AllocatedUnits >= 0 && b.SubtreeSpentUnits >= 0 && b.ReservedUnits >= 0)
}

func binBudgetFromNode(b *contextelastic.BudgetNodeSnapshot, configured bool, remPct float64) int {
	if b != nil {
		eff := b.EffectiveAllowance()
		if eff <= 0 {
			return cogitamus.BudgetExhausted
		}
		rem := float64(max(int64(0), eff-b.SubtreeSpentUnits)) / float64(eff) * 100.0
		return cogitamus.BinBudgetRemaining(true, rem, 30, 10)
	}
	return cogitamus.BinBudgetRemaining(configured, remPct, 30, 10)
}

func binInt64(v int64, cuts ...int64) int {
	for i, c := range cuts {
		if v <= c {
			return i
		}
	}
	return len(cuts)
}

func binFloat(v float64, cuts ...float64) int {
	for i, c := range cuts {
		if v <= c {
			return i
		}
	}
	return len(cuts)
}

func binContextPressure(total, elastic, hard int64) int {
	if hard > 0 && total >= hard {
		return 3
	}
	if elastic > 0 {
		switch {
		case total >= elastic:
			return 2
		case total*4 >= elastic*3:
			return 1
		default:
			return 0
		}
	}
	return binInt64(total/8, 512, 2048, 8192)
}

func encodeSourceKind(kind string) int {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "", "unknown":
		return cogitamus.ContextAdmissionKindUnknown
	case "build_success", "build", "build_ok":
		return cogitamus.ContextAdmissionKindBuildOK
	case "failed_test", "test", "test_fail", "test_result":
		return cogitamus.ContextAdmissionKindTestFail
	case "unchanged_read", "read", "file_read":
		return cogitamus.ContextAdmissionKindUnchangedRead
	case "board_delta", "board", "nexum":
		return cogitamus.ContextAdmissionKindBoardDelta
	default:
		return cogitamus.ContextAdmissionKindToolGeneric
	}
}

func encodeTrustClass(t contextelastic.TrustClass) int {
	switch t {
	case contextelastic.TrustAuthoritative:
		return 3
	case contextelastic.TrustVerified:
		return 2
	case contextelastic.TrustObserved:
		return 1
	default:
		return 0
	}
}

func deriveStakesBin(costTier, role string, ddpPrior int) int {
	rank := costRankFromTier(costTier)
	switch {
	case rank == 4 || ddpPrior >= 2:
		return 3
	case rank == 3:
		return 2
	case rank == 1 || role == "coordinator":
		return 0
	default:
		return 1
	}
}

func validateReceiptToken(receipt string) bool {
	return strings.TrimSpace(receipt) != "" &&
		contextelastic.ValidateOpaqueToken("specialist.receipt", receipt, true) == nil
}

func isFiniteProb(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 && v <= 1
}

func clampUnit(v float64) float64 {
	if math.IsNaN(v) || v <= 0 {
		return 0
	}
	if math.IsInf(v, 1) || v >= 1 {
		return 1
	}
	return v
}
