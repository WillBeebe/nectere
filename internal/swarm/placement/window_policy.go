package placement

import (
	"math"
	"strconv"
	"strings"
	"time"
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

// ClassifyQuotaWindow classifies whether prev -> sample represents a confirmed,
// partial multi-epoch, provisional, pending, or ignored quota window rollover.
func ClassifyQuotaWindow(
	scopeKey, bucketID string,
	prev QuotaWindowAnchor,
	sample QuotaWindowSample,
	period time.Duration,
	now time.Time,
) WindowRollover {
	if period <= 0 {
		period = time.Duration(DefaultUrgencyHorizonHours * float64(time.Hour))
	}
	refNow := now
	if refNow.IsZero() {
		refNow = sample.ObservedAt
	}
	obsAt := sample.ObservedAt
	if obsAt.IsZero() {
		obsAt = refNow
	}

	prevEpoch := strings.TrimSpace(prev.ProviderEpochID)
	curEpoch := strings.TrimSpace(sample.ProviderEpochID)
	prevKey := buildWindowEpochKey(scopeKey, bucketID, prev)

	base := WindowRollover{
		PrevResetAt:      prev.ResetAt,
		PreviousEpochKey: prevKey,
		EvidenceSource:   "none",
		Confidence:       "ignored",
	}

	if !prev.Known || !sample.Known {
		return base
	}

	prevPct := clampPct(prev.RemPct)
	curPct := clampPct(sample.RemPct)

	skewTol := min(15*time.Minute, period/8)
	strictlyPastAnchor := !prev.ResetAt.IsZero() && !refNow.IsZero() && !refNow.Before(prev.ResetAt)
	anchorElapsedWithinSkew := !prev.ResetAt.IsZero() && (refNow.IsZero() || !refNow.Add(skewTol).Before(prev.ResetAt))

	anchorKnown := !prev.ResetAt.IsZero() && !sample.ResetAt.IsZero()
	epochChanged := prevEpoch != "" && curEpoch != "" && prevEpoch != curEpoch

	var anchorJump time.Duration
	anchorAdvanced := false
	if anchorKnown {
		anchorJump = sample.ResetAt.Sub(prev.ResetAt)
		anchorAdvanced = anchorJump >= period/2 && anchorElapsedWithinSkew
	}

	obsRegressed := !obsAt.IsZero() && !prev.ObservedAt.IsZero() && obsAt.Before(prev.ObservedAt)
	anchorRegressed := anchorKnown && anchorJump < -skewTol
	exactDuplicate := !epochChanged &&
		sample.ResetAt.Equal(prev.ResetAt) &&
		math.Abs(curPct-prevPct) < 1e-9 &&
		((!sample.ObservedAt.IsZero() && !prev.ObservedAt.IsZero() && sample.ObservedAt.Equal(prev.ObservedAt)) || (anchorKnown && strictlyPastAnchor))

	// Reject stale, out-of-order (regressed observation or anchor), and post-anchor
	// duplicate snapshots unconditionally before any epoch, anchor, or fallback transition.
	if sample.Stale || obsRegressed || anchorRegressed || (exactDuplicate && (strictlyPastAnchor || sample.Expired)) {
		if strictlyPastAnchor || sample.Expired {
			base.Pending = true
			base.Confidence = "pending"
		}
		return base
	}

	// Untouched ~100% sliding windows reset forward continuously without consumption;
	// keep 99.9 -> 100 eligible to confirm via strict > 99.9 threshold.
	if prevPct > 99.9 && curPct > 99.9 {
		return base
	}

	if epochChanged {
		return classifyRolloverTransition(prev, prevKey, "provider_epoch", prevPct, curPct, obsAt, anchorKnown, anchorJump, period)
	}

	if anchorAdvanced {
		return classifyRolloverTransition(prev, prevKey, "anchor_advance", prevPct, curPct, obsAt, anchorKnown, anchorJump, period)
	}

	if anchorKnown {
		if strictlyPastAnchor || sample.Expired {
			base.Pending = true
			base.Confidence = "pending"
		}
		return base
	}

	// Missing reset anchor fallback: provisional rollover only on >= 15% upward jump.
	if !exactDuplicate && curPct-prevPct >= quotaJumpFallbackPct {
		base.ObservedRolloverAt = obsAt
		base.EvidenceSource = "jump_fallback"
		base.Confidence = "provisional"
		base.ExpiredUnusedPct = prevPct
		base.ResetToPct = curPct
		base.Provisional = true
		return base
	}

	if strictlyPastAnchor || sample.Expired {
		base.Pending = true
		base.Confidence = "pending"
	}
	return base
}

func classifyRolloverTransition(
	prev QuotaWindowAnchor,
	prevKey, evidence string,
	prevPct, curPct float64,
	obsAt time.Time,
	anchorKnown bool,
	anchorJump, period time.Duration,
) WindowRollover {
	out := WindowRollover{
		PrevResetAt:        prev.ResetAt,
		ObservedRolloverAt: obsAt,
		PreviousEpochKey:   prevKey,
		EvidenceSource:     evidence,
		ExpiredUnusedPct:   prevPct,
		ResetToPct:         curPct,
	}
	if anchorKnown && period > 0 && anchorJump > period+period/2 {
		epochs := max(2, int(math.Round(float64(anchorJump)/float64(period))))
		out.SkippedEpochs = epochs - 1
		out.Partial = true
		out.Confidence = "partial"
		return out
	}
	out.Confirmed = true
	out.Confidence = "confirmed"
	return out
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
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return max(0, min(100, v))
}

func sanitizeNonNeg(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	return v
}

// EstimateDemandForecast computes empirical-Bayes shrunk [Low, Mid, High] remaining
// natural-call bands from queued eligible tasks and expected future arrivals.
func EstimateDemandForecast(
	hoursLeft float64,
	queuedEligible int,
	classStats []WorkClassStats,
	pooledMedianCalls, pooledP90Calls float64,
) DemandForecast {
	h := sanitizeNonNeg(hoursLeft)
	q := max(0, queuedEligible)
	pMed := sanitizeNonNeg(pooledMedianCalls)
	pP90 := max(pMed, sanitizeNonNeg(pooledP90Calls))

	if len(classStats) == 0 {
		qMed := float64(q) * pMed
		qHigh := float64(q) * pP90
		return finalizeDemandForecast(0.5*qMed, qMed, qHigh, true)
	}

	var (
		totalSamples     int
		totalRate        float64
		rateWeightedMed  float64
		rateWeightedP90  float64
		sampleWeightSum  float64
		sampleWeightMed  float64
		sampleWeightP90  float64
		futureLow        float64
		futureMid        float64
		futureHigh       float64
	)

	for _, cs := range classStats {
		n := max(0, cs.SampleCount)
		totalSamples += n
		nf := float64(n)
		w := nf / (nf + demandShrinkagePriorSamples)

		clsMed := sanitizeNonNeg(cs.MedianCalls)
		clsP90 := max(clsMed, sanitizeNonNeg(cs.P90Calls))
		shrunkMed := w*clsMed + (1.0-w)*pMed
		shrunkP90 := max(shrunkMed, w*clsP90+(1.0-w)*pP90)

		rate := sanitizeNonNeg(cs.ArrivalRatePerHr)
		if rate > 0 {
			totalRate += rate
			rateWeightedMed += rate * shrunkMed
			rateWeightedP90 += rate * shrunkP90
			arrMid := h * rate * shrunkMed
			futureLow += 0.5 * arrMid
			futureMid += arrMid
			futureHigh += h * rate * shrunkP90
		}

		sampleWeightSum += nf
		sampleWeightMed += nf * shrunkMed
		sampleWeightP90 += nf * shrunkP90
	}

	mixMed, mixP90 := pMed, pP90
	switch {
	case totalRate > 0:
		mixMed = rateWeightedMed / totalRate
		mixP90 = max(mixMed, rateWeightedP90/totalRate)
	case sampleWeightSum > 0:
		mixMed = sampleWeightMed / sampleWeightSum
		mixP90 = max(mixMed, sampleWeightP90/sampleWeightSum)
	}

	queuedMid := float64(q) * mixMed
	queuedLow := 0.5 * queuedMid
	queuedHigh := float64(q) * mixP90

	return finalizeDemandForecast(
		queuedLow+futureLow,
		queuedMid+futureMid,
		queuedHigh+futureHigh,
		totalSamples == 0,
	)
}

func finalizeDemandForecast(low, mid, high float64, pooledFallback bool) DemandForecast {
	low = sanitizeNonNeg(low)
	mid = max(low, sanitizeNonNeg(mid))
	high = max(mid, sanitizeNonNeg(high))
	return DemandForecast{
		NaturalCallsLow:  low,
		NaturalCallsMid:  mid,
		NaturalCallsHigh: high,
		PooledFallback:   pooledFallback,
	}
}

type evaluatedShadowCandidate struct {
	cand              ShadowCandidate
	modelID           string
	guard             DecideWindowGuardResult
	spendableUnits    float64
	strandedUnits     float64
	requiredRatePerHr float64
	hasBucket         bool
	unitMatches       bool
}

// EvaluateShadowWindowPolicy evaluates candidate switches in native quota units
// using the [Low, Mid, High] demand uncertainty band and Fari DecideWindowGuard.
func EvaluateShadowWindowPolicy(in ShadowWindowInput) ShadowWindowDecision {
	var bestGrant *evaluatedShadowCandidate
	var bestNonGrant *evaluatedShadowCandidate
	var baselineEval *evaluatedShadowCandidate

	baselineHardPinned := false
	for _, cand := range in.Candidates {
		if isSameShadowModel(cand, in.BaselineModel) && cand.HardPinned {
			baselineHardPinned = true
			break
		}
	}

	for _, cand := range in.Candidates {
		eval := evaluateShadowCandidate(in, cand, baselineHardPinned)
		if isSameShadowModel(cand, in.BaselineModel) {
			if baselineEval == nil || eval.strandedUnits > baselineEval.strandedUnits {
				c := eval
				baselineEval = &c
			}
			continue
		}
		if isSameShadowBucket(cand, in.BaselineBucket) {
			if eval.guard.Ruling == "grant" && eval.guard.Value {
				eval.guard.Ruling = "deny"
				eval.guard.Value = false
				eval.guard.Reason = "same_bucket_as_baseline"
			}
			if bestNonGrant == nil || preferBlockedSummary(eval, *bestNonGrant) {
				c := eval
				bestNonGrant = &c
			}
			continue
		}
		if eval.guard.Ruling == "grant" && eval.guard.Value {
			if bestGrant == nil || preferGrantedCandidate(eval, *bestGrant) {
				c := eval
				bestGrant = &c
			}
			continue
		}
		if bestNonGrant == nil || preferBlockedSummary(eval, *bestNonGrant) {
			c := eval
			bestNonGrant = &c
		}
	}

	if bestGrant != nil {
		return ShadowWindowDecision{
			RecommendedModel:  bestGrant.modelID,
			RecommendedBucket: bestGrant.cand.BucketID,
			Reason:            bestGrant.guard.Reason,
			GuardRuling:       bestGrant.guard.Ruling,
			StrandedUnits:     bestGrant.strandedUnits,
			SpendableUnits:    bestGrant.spendableUnits,
			RequiredRatePerHr: bestGrant.requiredRatePerHr,
			Differs:           true,
		}
	}

	out := ShadowWindowDecision{
		RecommendedModel:  in.BaselineModel,
		RecommendedBucket: in.BaselineBucket,
		Differs:           false,
	}

	if bestNonGrant != nil {
		out.Reason = bestNonGrant.guard.Reason
		out.GuardRuling = bestNonGrant.guard.Ruling
		out.StrandedUnits = bestNonGrant.strandedUnits
		out.SpendableUnits = bestNonGrant.spendableUnits
		out.RequiredRatePerHr = bestNonGrant.requiredRatePerHr
		return out
	}

	guardIn := DefaultDecideWindowGuardInput()
	if guardRes, err := DecideWindowGuard(guardIn); err == nil {
		out.Reason = guardRes.Reason
		out.GuardRuling = guardRes.Ruling
	} else {
		out.Reason = err.Error()
		out.GuardRuling = "deny"
	}
	if baselineEval != nil {
		out.StrandedUnits = baselineEval.strandedUnits
		out.SpendableUnits = baselineEval.spendableUnits
		out.RequiredRatePerHr = baselineEval.requiredRatePerHr
	} else if baseBucket, okB := in.Buckets[in.BaselineBucket]; okB {
		baseForecast, okF := in.ForecastByBucket[in.BaselineBucket]
		spendable, stranded, reqRate, _, unitOK := computeBucketEconomics(in.Now, baseBucket, baseForecast, okF)
		if unitOK {
			out.SpendableUnits = spendable
			out.StrandedUnits = stranded
			out.RequiredRatePerHr = reqRate
		}
	}
	return out
}

func evaluateShadowCandidate(in ShadowWindowInput, cand ShadowCandidate, baselineHardPinned bool) evaluatedShadowCandidate {
	modelID := shadowCandidateIdentifier(cand)
	bucket, okBucket := in.Buckets[cand.BucketID]
	forecast, okForecast := in.ForecastByBucket[cand.BucketID]

	guardIn := DefaultDecideWindowGuardInput()
	guardIn.CandidatePresent = true
	guardIn.SameModel = isSameShadowModel(cand, in.BaselineModel)
	guardIn.QualityEligible = cand.QualityEligible
	guardIn.SameWindow = cand.SameWindow
	guardIn.HardPinned = cand.HardPinned || baselineHardPinned
	guardIn.StrictFamilyBlocked = cand.StrictFamilyBlocked
	guardIn.RankFloorBlocked = cand.RankFloorBlocked
	guardIn.ReworkBlocked = cand.ReworkBlocked
	guardIn.BucketPresent = okBucket
	guardIn.HasForecast = okForecast
	guardIn.ForecastUnit = "calls"

	var spendable, stranded, reqRate float64
	var expired, unitOK bool

	if okBucket {
		guardIn.Fresh = bucket.Fresh
		guardIn.KnownDeadline = bucket.KnownDeadline
		guardIn.Frozen = bucket.Frozen
		guardIn.Degraded = bucket.Degraded
		guardIn.BucketUnit = bucket.Unit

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

	guardRes, err := DecideWindowGuard(guardIn)
	if err != nil {
		guardRes = DecideWindowGuardResult{
			Ruling: "deny",
			Value:  false,
			Reason: err.Error(),
		}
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
	unitOK = strings.EqualFold(strings.TrimSpace(bucket.Unit), "calls")

	rem := sanitizeNonNeg(bucket.RemainingUnits)
	reserve := sanitizeNonNeg(bucket.TargetReserveUnits)
	committed := sanitizeNonNeg(bucket.OutstandingCommitUnits)
	spendable = max(0, rem-reserve-committed)

	var hoursLeft float64
	if bucket.KnownDeadline {
		if bucket.ResetAt.IsZero() {
			expired = true
		} else {
			hoursLeft = bucket.ResetAt.Sub(now).Hours()
			if hoursLeft <= 0 || math.IsNaN(hoursLeft) || math.IsInf(hoursLeft, 0) {
				expired = true
				hoursLeft = 0
			}
		}
	}

	if !unitOK || !hasForecast {
		return spendable, 0, 0, expired, unitOK
	}

	highBand := sanitizeNonNeg(forecast.NaturalCallsHigh)
	stranded = max(0, spendable-highBand)
	if stranded > 0 && hoursLeft > 0 {
		reqRate = stranded / hoursLeft
	}
	return spendable, stranded, reqRate, expired, true
}

func preferGrantedCandidate(a, b evaluatedShadowCandidate) bool {
	if math.Abs(a.strandedUnits-b.strandedUnits) > 1e-6 {
		return a.strandedUnits > b.strandedUnits
	}
	if a.cand.SameWindow != b.cand.SameWindow {
		return a.cand.SameWindow
	}
	if a.cand.Rank != b.cand.Rank {
		return a.cand.Rank < b.cand.Rank
	}
	return a.modelID < b.modelID
}

func preferBlockedSummary(a, b evaluatedShadowCandidate) bool {
	if a.unitMatches != b.unitMatches {
		return a.unitMatches
	}
	if math.Abs(a.strandedUnits-b.strandedUnits) > 1e-6 {
		return a.strandedUnits > b.strandedUnits
	}
	return a.cand.QualityEligible && !b.cand.QualityEligible
}

func shadowCandidateIdentifier(c ShadowCandidate) string {
	for _, s := range []string{c.ModelEnum, c.ModelLabel, c.Alias} {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			return trimmed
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
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	scaled := math.Round(v * 1000.0)
	if scaled >= float64(math.MaxUint64/2) {
		return math.MaxUint64 / 2
	}
	return uint64(scaled)
}
