package placement

import (
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/placement/internal/placew5"
)

const (
	// quotaJumpFallbackPct is the minimum upward percentage jump required for a
	// provisional rollover classification when reset anchors are missing.
	quotaJumpFallbackPct = 15.0

	// demandShrinkagePriorSamples controls empirical Bayes shrinkage toward the
	// pooled prior for low-sample work classes.
	demandShrinkagePriorSamples = 5.0
)

// QuotaWindowAnchor records the previously observed window boundary and percentage.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type QuotaWindowAnchor struct {
	ResetAt         time.Time
	ObservedAt      time.Time
	ProviderEpochID string
	RemPct          float64
	Known           bool
}

// QuotaWindowSample describes the newly polled quota snapshot for a bucket.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type QuotaWindowSample struct {
	ResetAt         time.Time
	ObservedAt      time.Time
	ProviderEpochID string
	RemPct          float64
	Known           bool
	Expired         bool
	Stale           bool
}

// WindowRollover captures the classified window transition between prev and sample.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type WindowRollover struct {
	PrevResetAt        time.Time
	ObservedRolloverAt time.Time
	PreviousEpochKey   string
	EvidenceSource     string
	Confidence         string
	ExpiredUnusedPct   float64
	ResetToPct         float64
	SkippedEpochs      int
	Confirmed          bool
	Pending            bool
	Provisional        bool
	Partial            bool
}

// WorkClassStats holds historical per-work-class consumption and arrival rates.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type WorkClassStats struct {
	WorkClass        string
	MedianCalls      float64
	P90Calls         float64
	ArrivalRatePerHr float64
	SampleCount      int
}

// DemandForecast holds the [Low, Mid, High] remaining natural-call bands.
type DemandForecast struct {
	NaturalCallsLow  float64
	NaturalCallsMid  float64
	NaturalCallsHigh float64
	PooledFallback   bool
}

// ShadowBucketState captures a bucket's native-unit telemetry for shadow window evaluation.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type ShadowBucketState struct {
	ResetAt                time.Time
	BucketID               string
	Unit                   string
	Capacity               float64
	RemainingUnits         float64
	TargetReserveUnits     float64
	OutstandingCommitUnits float64
	WindowHours            float64
	Fresh                  bool
	KnownDeadline          bool
	Frozen                 bool
	Degraded               bool
}

// ShadowCandidate describes a placement candidate assessed by EvaluateShadowWindowPolicy.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type ShadowCandidate struct {
	ModelEnum           string
	ModelLabel          string
	Alias               string
	BucketID            string
	Family              string
	Rank                int
	QualityEligible     bool
	SameWindow          bool
	HardPinned          bool
	StrictFamilyBlocked bool
	RankFloorBlocked    bool
	ReworkBlocked       bool
}

// ShadowWindowInput aggregates baseline context, bucket states, candidates, and forecasts.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type ShadowWindowInput struct {
	Now              time.Time
	BaselineModel    string
	BaselineBucket   string
	Buckets          map[string]ShadowBucketState
	Candidates       []ShadowCandidate
	ForecastByBucket map[string]DemandForecast
}

// ShadowWindowDecision reports the pure shadow window recommendation and economics.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type ShadowWindowDecision struct {
	RecommendedModel  string
	RecommendedBucket string
	Reason            string
	GuardRuling       string
	StrandedUnits     float64
	SpendableUnits    float64
	RequiredRatePerHr float64
	Differs           bool
}

func finiteFloat(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

func clampStr(s string, maxBytes int) string {
	s = strings.ToValidUTF8(s, "!")
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// ClassifyQuotaWindow classifies whether prev -> sample represents a confirmed,
// partial multi-epoch, provisional, pending, or ignored quota window rollover via Fari 5.
func ClassifyQuotaWindow(
	scopeKey, bucketID string,
	prev QuotaWindowAnchor,
	sample QuotaWindowSample,
	period time.Duration,
	now time.Time,
) WindowRollover {
	res, err := TryAppClassifyQuotaWindow(
		F5WindowAnchor{
			ResetAtNs:       prev.ResetAt.UnixNano(),
			ObservedAtNs:    prev.ObservedAt.UnixNano(),
			HasResetAt:      !prev.ResetAt.IsZero(),
			HasObservedAt:   !prev.ObservedAt.IsZero(),
			ProviderEpochId: clampStr(prev.ProviderEpochID, 128),
			RemPct:          finiteFloat(prev.RemPct),
			Known:           prev.Known,
		},
		F5WindowSample{
			ResetAtNs:       sample.ResetAt.UnixNano(),
			ObservedAtNs:    sample.ObservedAt.UnixNano(),
			HasResetAt:      !sample.ResetAt.IsZero(),
			HasObservedAt:   !sample.ObservedAt.IsZero(),
			ProviderEpochId: clampStr(sample.ProviderEpochID, 128),
			RemPct:          finiteFloat(sample.RemPct),
			Known:           sample.Known,
			Expired:         sample.Expired,
			Stale:           sample.Stale,
		},
		int64(period),
		now.UnixNano(),
		!now.IsZero(),
	)
	if err != nil {
		return WindowRollover{
			PrevResetAt:      prev.ResetAt,
			PreviousEpochKey: buildWindowEpochKey(scopeKey, bucketID, prev),
			Confidence:       "ignore",
		}
	}
	var obsRoll time.Time
	if res.HasObservedRollover {
		obsRoll = time.Unix(0, res.ObservedRolloverNs).UTC()
	}
	return WindowRollover{
		PrevResetAt:        prev.ResetAt,
		ObservedRolloverAt: obsRoll,
		PreviousEpochKey:   buildWindowEpochKey(scopeKey, bucketID, prev),
		EvidenceSource:     res.EvidenceSource,
		Confidence:         res.Confidence,
		ExpiredUnusedPct:   res.ExpiredUnusedPct,
		ResetToPct:         res.ResetToPct,
		SkippedEpochs:      int(res.SkippedEpochs),
		Confirmed:          res.Confirmed,
		Pending:            res.Pending,
		Provisional:        res.Provisional,
		Partial:            res.Partial,
	}
}

func buildWindowEpochKey(scopeKey, bucketID string, prev QuotaWindowAnchor) string {
	anchorPart := "0"
	switch {
	case !prev.ResetAt.IsZero():
		anchorPart = strconv.FormatInt(prev.ResetAt.UTC().UnixNano(), 10)
	case strings.TrimSpace(prev.ProviderEpochID) != "":
		anchorPart = "epoch:" + strings.TrimSpace(prev.ProviderEpochID)
	case !prev.ObservedAt.IsZero():
		anchorPart = "obs:" + strconv.FormatInt(prev.ObservedAt.UTC().UnixNano(), 10)
	}
	return scopeKey + "|" + bucketID + "|" + anchorPart
}

func clampPct(v float64) float64 {
	if out, err := TryAppClampPct(finiteFloat(v)); err == nil {
		return out
	}
	f := finiteFloat(v)
	return max(0.0, min(100.0, f))
}

func sanitizeNonNeg(v float64) float64 {
	if out, err := TryAppSanitizeNonNeg(finiteFloat(v)); err == nil {
		return out
	}
	return max(0.0, finiteFloat(v))
}

// EstimateDemandForecast computes empirical-Bayes shrunk [Low, Mid, High] remaining
// natural-call bands via Fari 5.
func EstimateDemandForecast(
	hoursLeft float64,
	queuedEligible int,
	classStats []WorkClassStats,
	pooledMedianCalls, pooledP90Calls float64,
) DemandForecast {
	stats := make([]F5WorkClassStat, 0, min(len(classStats), 64))
	for _, cs := range classStats {
		if len(stats) >= 64 {
			break
		}
		stats = append(stats, F5WorkClassStat{
			MedianCalls:      finiteFloat(cs.MedianCalls),
			P90Calls:         finiteFloat(cs.P90Calls),
			ArrivalRatePerHr: finiteFloat(cs.ArrivalRatePerHr),
			SampleCount:      int64(cs.SampleCount),
		})
	}
	res, err := TryAppEstimateDemandForecast(
		finiteFloat(hoursLeft),
		int64(queuedEligible),
		stats,
		finiteFloat(pooledMedianCalls),
		finiteFloat(pooledP90Calls),
	)
	if err != nil {
		return DemandForecast{PooledFallback: true}
	}
	return DemandForecast{
		NaturalCallsLow:  res.NaturalCallsLow,
		NaturalCallsMid:  res.NaturalCallsMid,
		NaturalCallsHigh: res.NaturalCallsHigh,
		PooledFallback:   res.PooledFallback,
	}
}

type evaluatedShadowCandidate struct {
	cand              ShadowCandidate
	modelID           string
	guard             placew5.W5WindowGuardOut
	spendableUnits    float64
	strandedUnits     float64
	requiredRatePerHr float64
	hasBucket         bool
	unitMatches       bool
}

// EvaluateShadowWindowPolicy evaluates candidate switches in native quota units
// using Fari DecideWindowGuard + Fari 5 selection rules.
func EvaluateShadowWindowPolicy(in ShadowWindowInput) ShadowWindowDecision {
	baselineHardPinned := false
	for _, cand := range in.Candidates {
		if isSameShadowModel(cand, in.BaselineModel) && cand.HardPinned {
			baselineHardPinned = true
			break
		}
	}

	evals := make([]F5EvaluatedShadowCand, 0, min(len(in.Candidates), 64))
	for idx, cand := range in.Candidates {
		if len(evals) >= 64 {
			break
		}
		ev := evaluateShadowCandidate(in, cand, baselineHardPinned)
		evals = append(evals, F5EvaluatedShadowCand{
			Index:             int64(idx),
			ModelId:           clampStr(ev.modelID, 128),
			BucketId:          clampStr(cand.BucketID, 128),
			Rank:              int64(cand.Rank),
			QualityEligible:   cand.QualityEligible,
			SameWindow:        cand.SameWindow,
			SameModel:         isSameShadowModel(cand, in.BaselineModel),
			SameBucket:        isSameShadowBucket(cand, in.BaselineBucket),
			GuardRuling:       clampStr(ev.guard.Ruling, 32),
			GuardValue:        ev.guard.Value,
			GuardReason:       clampStr(ev.guard.Reason, 128),
			SpendableUnits:    finiteFloat(ev.spendableUnits),
			StrandedUnits:     finiteFloat(ev.strandedUnits),
			RequiredRatePerHr: finiteFloat(ev.requiredRatePerHr),
			HasBucket:         ev.hasBucket,
			UnitMatches:       ev.unitMatches,
		})
	}

	sel, selErr := TryAppSelectShadowWindowDecision(evals, clampStr(in.BaselineModel, 128), clampStr(in.BaselineBucket, 128))
	if selErr != nil {
		guardRes, gErr := placew5.TryW5EvalWindowGuard(placew5.W5WindowGuardIn{})
		if gErr != nil {
			guardRes = placew5.W5WindowGuardOut{Ruling: "deny", Reason: gErr.Error()}
		}
		return ShadowWindowDecision{
			RecommendedModel:  in.BaselineModel,
			RecommendedBucket: in.BaselineBucket,
			Reason:            guardRes.Reason,
			GuardRuling:       guardRes.Ruling,
		}
	}
	out := ShadowWindowDecision{
		RecommendedModel:  sel.RecommendedModel,
		RecommendedBucket: sel.RecommendedBucket,
		Reason:            sel.Reason,
		GuardRuling:       sel.GuardRuling,
		StrandedUnits:     sel.StrandedUnits,
		SpendableUnits:    sel.SpendableUnits,
		RequiredRatePerHr: sel.RequiredRatePerHr,
		Differs:           sel.Differs,
	}
	if !sel.UsedDefaultGuard {
		return out
	}

	if guardRes, err := placew5.TryW5EvalWindowGuard(placew5.W5WindowGuardIn{}); err == nil {
		out.Reason = guardRes.Reason
		out.GuardRuling = guardRes.Ruling
	} else {
		out.Reason = err.Error()
		out.GuardRuling = "deny"
	}
	if !sel.HasBaselineEval {
		if baseBucket, okB := in.Buckets[in.BaselineBucket]; okB {
			baseForecast, okF := in.ForecastByBucket[in.BaselineBucket]
			spendable, stranded, reqRate, _, unitOK := computeBucketEconomics(in.Now, baseBucket, baseForecast, okF)
			if unitOK {
				out.SpendableUnits = spendable
				out.StrandedUnits = stranded
				out.RequiredRatePerHr = reqRate
			}
		}
	}
	return out
}

func normGuardUnit(s string) string {
	t := strings.Trim(s, " ")
	if t == "" {
		return ""
	}
	if len(t) > 32 {
		return "!"
	}
	for i := range len(t) {
		if t[i] < 0x20 || t[i] > 0x7e {
			return "!"
		}
	}
	return strings.ToLower(t)
}

func evaluateShadowCandidate(in ShadowWindowInput, cand ShadowCandidate, baselineHardPinned bool) evaluatedShadowCandidate {
	modelID := shadowCandidateIdentifier(cand)
	bucket, okBucket := in.Buckets[cand.BucketID]
	forecast, okForecast := in.ForecastByBucket[cand.BucketID]

	guardIn := placew5.W5WindowGuardIn{
		CandidatePresent:    true,
		SameModel:           isSameShadowModel(cand, in.BaselineModel),
		QualityEligible:     cand.QualityEligible,
		SameWindow:          cand.SameWindow,
		HardPinned:          cand.HardPinned || baselineHardPinned,
		StrictFamilyBlocked: cand.StrictFamilyBlocked,
		RankFloorBlocked:    cand.RankFloorBlocked,
		ReworkBlocked:       cand.ReworkBlocked,
		BucketPresent:       okBucket,
		HasForecast:         okForecast,
		ForecastUnitLow:     "calls",
	}

	var spendable, stranded, reqRate float64
	var expired, unitOK bool
	if okBucket {
		guardIn.Fresh = bucket.Fresh
		guardIn.KnownDeadline = bucket.KnownDeadline
		guardIn.Frozen = bucket.Frozen
		guardIn.Degraded = bucket.Degraded
		guardIn.BucketUnitLow = normGuardUnit(bucket.Unit)

		spendable, stranded, reqRate, expired, unitOK = computeBucketEconomics(in.Now, bucket, forecast, okForecast)
		guardIn.DeadlineExpired = expired
		if unitOK {
			spendableMilli := unitsToMilliRound(spendable)
			forecastHighMilli := unitsToMilliRound(forecast.NaturalCallsHigh)
			var strandedMilli uint64
			if spendableMilli > forecastHighMilli {
				strandedMilli = spendableMilli - forecastHighMilli
			}
			guardIn.SpendableMilli = spendableMilli
			guardIn.ForecastHighMilli = forecastHighMilli
			guardIn.StrandedMilli = strandedMilli
		}
	}

	guardRes, err := placew5.TryW5EvalWindowGuard(guardIn)
	if err != nil {
		guardRes = placew5.W5WindowGuardOut{Ruling: "deny", Value: false, Reason: err.Error()}
	}
	return evaluatedShadowCandidate{
		cand:              cand,
		modelID:           modelID,
		guard:             guardRes,
		spendableUnits:    spendable,
		strandedUnits:     stranded,
		requiredRatePerHr: reqRate,
		hasBucket:         okBucket,
		unitMatches:       unitOK,
	}
}

func computeBucketEconomics(
	now time.Time,
	bucket ShadowBucketState,
	forecast DemandForecast,
	hasForecast bool,
) (spendable, stranded, reqRate float64, expired, unitOK bool) {
	hoursUntilReset := 0.0
	if !bucket.ResetAt.IsZero() {
		hoursUntilReset = finiteFloat(bucket.ResetAt.Sub(now).Hours())
	}
	res, err := TryAppComputeBucketEconomics(
		clampStr(strings.ToLower(strings.TrimSpace(bucket.Unit)), 32),
		finiteFloat(bucket.RemainingUnits),
		finiteFloat(bucket.TargetReserveUnits),
		finiteFloat(bucket.OutstandingCommitUnits),
		bucket.KnownDeadline,
		!bucket.ResetAt.IsZero(),
		hoursUntilReset,
		finiteFloat(forecast.NaturalCallsHigh),
		hasForecast,
	)
	if err != nil {
		return 0, 0, 0, false, false
	}
	return res.Spendable, res.Stranded, res.ReqRate, res.Expired, res.UnitOk
}

func shadowCandidateIdentifier(c ShadowCandidate) string {
	e := strings.TrimSpace(c.ModelEnum)
	l := strings.TrimSpace(c.ModelLabel)
	a := strings.TrimSpace(c.Alias)
	if len(e) <= 256 && len(l) <= 256 && len(a) <= 256 && utf8.ValidString(e) && utf8.ValidString(l) && utf8.ValidString(a) {
		if id, err := placew5.TryW5ShadowCandId(e, l, a); err == nil {
			return id
		}
	}
	for _, s := range []string{e, l, a} {
		if s != "" {
			return s
		}
	}
	return ""
}

func isSameShadowModel(c ShadowCandidate, baseline string) bool {
	b := strings.TrimSpace(baseline)
	if b == "" {
		return false
	}
	for _, s := range []string{c.ModelEnum, c.ModelLabel, c.Alias} {
		if trimmed := strings.TrimSpace(s); trimmed != "" && strings.EqualFold(trimmed, b) {
			return true
		}
	}
	return false
}

func isSameShadowBucket(c ShadowCandidate, baselineBucket string) bool {
	base := strings.TrimSpace(baselineBucket)
	cand := strings.TrimSpace(c.BucketID)
	return base != "" && cand != "" && strings.EqualFold(cand, base)
}

func unitsToMilliRound(v float64) uint64 {
	if out, err := TryAppUnitsToMilliRound(finiteFloat(v)); err == nil {
		return out
	}
	return 0
}
