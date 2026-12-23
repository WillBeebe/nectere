package decisions

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"
)

func decFariUtf8(s string, maxBytes int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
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

func decFariNorm(s string, maxBytes int) string {
	return decFariUtf8(strings.ToLower(strings.TrimSpace(s)), maxBytes)
}

func decFariOptBool(p *bool) F5Option[bool] {
	if p == nil {
		return F5Option[bool]{}
	}
	return F5Option[bool]{Some: true, Val: *p}
}

func toF5ScorecardThresholds(t ScorecardThresholds) F5ScorecardThresholds {
	return F5ScorecardThresholds{
		MinSamples: int64(t.MinSamples), MaxErrorRateForKeep: t.MaxErrorRateForKeep,
		MaxErrorRateForTune: t.MaxErrorRateForTune, MinAccuracyForKeep: t.MinAccuracyForKeep,
		MinAccuracyForToss: t.MinAccuracyForToss, MinHiConfPrecKeep: t.MinHiConfPrecKeep,
		MaxBrierForKeep: t.MaxBrierForKeep, MaxBrierForToss: t.MaxBrierForToss,
		MaxEceForKeep: t.MaxECEForKeep, MaxFalseAcceptKeep: t.MaxFalseAcceptKeep,
		MaxFalseAcceptToss: t.MaxFalseAcceptToss, MaxP95LatencyMsToss: t.MaxP95LatencyMsToss,
	}
}

const defaultHiConfThreshold = 0.80
const defaultDisagreementLimit = 20

// ComputeScorecard loads observations & outcomes from store and computes the full scorecard.
func ComputeScorecard(ctx context.Context, store *Store, filter ScorecardFilter) (Scorecard, error) {
	return ComputeScorecardWithThresholds(ctx, store, filter, DefaultScorecardThresholds())
}

// ComputeScorecardWithThresholds loads evaluations from store and evaluates verdict against thresholds.
func ComputeScorecardWithThresholds(ctx context.Context, store *Store, filter ScorecardFilter, thresholds ScorecardThresholds) (Scorecard, error) {
	if store == nil {
		return Scorecard{
			Hook:            filter.Hook,
			Verdict:         VerdictInsufficientData,
			VerdictReason:   "shadow store unavailable",
			HiConfThreshold: resolveHiConf(filter.HiConfThreshold),
		}, nil
	}
	evals, err := store.ListJoinedEvaluations(ctx, filter)
	if err != nil {
		return Scorecard{}, err
	}
	return ComputeScorecardFromEvaluations(evals, filter, thresholds), nil
}

// ComputeScorecardFromEvaluations computes Scorecard purely in-memory over joined records.
func ComputeScorecardFromEvaluations(evals []JoinedEvaluation, filter ScorecardFilter, thresholds ScorecardThresholds) Scorecard {
	hiConf := resolveHiConf(filter.HiConfThreshold)
	disLimit := filter.DisagreementLimit
	if disLimit <= 0 {
		disLimit = defaultDisagreementLimit
	}
	thresholds = normalizeThresholds(thresholds)

	filtered := filterEvaluations(evals, filter)
	overall := summarizeEvaluations(filtered, hiConf, disLimit, filter.IncludeBaselineFallback)
	overall.Hook = strings.TrimSpace(filter.Hook)
	overall.HiConfThreshold = hiConf

	var v5xsEvals, v4xsEvals []JoinedEvaluation
	for _, ev := range filtered {
		switch classifyABArm(ev.Observation) {
		case "v5xs":
			v5xsEvals = append(v5xsEvals, ev)
		case "v4xs":
			v4xsEvals = append(v4xsEvals, ev)
		}
	}

	v5Summary := summarizeEvaluations(v5xsEvals, hiConf, 0, filter.IncludeBaselineFallback)
	v4Summary := summarizeEvaluations(v4xsEvals, hiConf, 0, filter.IncludeBaselineFallback)

	ab := ABComparison{
		V5XS: toABArmStats(DefaultModel, v5Summary),
		V4XS: toABArmStats(DefaultABModel, v4Summary),
	}
	if ab.V5XS.N > 0 && ab.V4XS.N > 0 {
		ab.Delta = ABDelta{
			AgreementPct:       ab.V5XS.AgreementPct - ab.V4XS.AgreementPct,
			OutcomeAccuracyPct: ab.V5XS.OutcomeAccuracyPct - ab.V4XS.OutcomeAccuracyPct,
			PrecisionHiConf:    ab.V5XS.PrecisionHiConf - ab.V4XS.PrecisionHiConf,
			P50LatencyMs:       ab.V5XS.P50LatencyMs - ab.V4XS.P50LatencyMs,
			P95LatencyMs:       ab.V5XS.P95LatencyMs - ab.V4XS.P95LatencyMs,
			P50Tokens:          ab.V5XS.P50Tokens - ab.V4XS.P50Tokens,
			Brier:              ab.V5XS.Brier - ab.V4XS.Brier,
			ECE:                ab.V5XS.ECE - ab.V4XS.ECE,
			ErrorRate:          ab.V5XS.ErrorRate - ab.V4XS.ErrorRate,
		}
	}
	overall.AB = ab
	overall.Verdict, overall.VerdictReason = evaluateVerdict(overall, thresholds, filter.IncludeBaselineFallback)
	return overall
}

func resolveHiConf(v float64) float64 {
	r, err := TryF5ResolveHiConf(v)
	if err != nil {
		return defaultHiConfThreshold
	}
	return r
}

func normalizeThresholds(t ScorecardThresholds) ScorecardThresholds {
	o, err := TryF5NormalizeScorecardThresholds(toF5ScorecardThresholds(t))
	if err != nil {
		return DefaultScorecardThresholds()
	}
	return ScorecardThresholds{
		MinSamples: int(o.MinSamples), MaxErrorRateForKeep: o.MaxErrorRateForKeep,
		MaxErrorRateForTune: o.MaxErrorRateForTune, MinAccuracyForKeep: o.MinAccuracyForKeep,
		MinAccuracyForToss: o.MinAccuracyForToss, MinHiConfPrecKeep: o.MinHiConfPrecKeep,
		MaxBrierForKeep: o.MaxBrierForKeep, MaxBrierForToss: o.MaxBrierForToss,
		MaxECEForKeep: o.MaxEceForKeep, MaxFalseAcceptKeep: o.MaxFalseAcceptKeep,
		MaxFalseAcceptToss: o.MaxFalseAcceptToss, MaxP95LatencyMsToss: o.MaxP95LatencyMsToss,
	}
}

func filterEvaluations(evals []JoinedEvaluation, filter ScorecardFilter) []JoinedEvaluation {
	hook := strings.TrimSpace(filter.Hook)
	model := strings.TrimSpace(filter.Model)
	var excludeRunIDs map[string]struct{}
	for _, raw := range filter.ExcludeRunIDs {
		if id := strings.TrimSpace(raw); id != "" {
			if excludeRunIDs == nil {
				excludeRunIDs = make(map[string]struct{}, len(filter.ExcludeRunIDs))
			}
			excludeRunIDs[id] = struct{}{}
		}
	}
	if hook == "" && model == "" && filter.Since.IsZero() && len(excludeRunIDs) == 0 {
		return evals
	}
	out := make([]JoinedEvaluation, 0, len(evals))
	for _, ev := range evals {
		if hook != "" && ev.Observation.Hook != hook {
			continue
		}
		if model != "" && ev.Observation.Model != model {
			continue
		}
		if !filter.Since.IsZero() && ev.Observation.CreatedAt.Before(filter.Since) {
			continue
		}
		if len(excludeRunIDs) > 0 {
			if _, excluded := excludeRunIDs[strings.TrimSpace(ev.Observation.RunID)]; excluded {
				continue
			}
		}
		out = append(out, ev)
	}
	return out
}

func classifyABArm(obs Observation) string {
	arm, err := TryF5ClassifyAbArm(decFariNorm(obs.Model, 128), decFariNorm(obs.ABGroup, 64), obs.FallbackUsed)
	if err != nil {
		return ""
	}
	return arm
}

func toABArmStats(model string, s Scorecard) ABArmStats {
	return ABArmStats{
		Model:              model,
		N:                  s.N,
		ErrorCount:         s.ErrorCount,
		ErrorRate:          s.ErrorRate,
		P50LatencyMs:       s.P50LatencyMs,
		P95LatencyMs:       s.P95LatencyMs,
		P50Tokens:          s.P50Tokens,
		P95Tokens:          s.P95Tokens,
		AgreementPct:       s.AgreementPct,
		OutcomeAccuracyPct: s.OutcomeAccuracyPct,
		PrecisionHiConf:    s.PrecisionHiConf,
		Brier:              s.Brier,
		ECE:                s.ECE,
	}
}

func formatTargetLabel(lbl string, b *bool) string {
	t := strings.TrimSpace(lbl)
	if t == "" && b != nil {
		if *b {
			return "true"
		}
		return "false"
	}
	return t
}

func summarizeEvaluations(evals []JoinedEvaluation, hiConf float64, disLimit int, includeBaselineFallback bool) Scorecard {
	sc := Scorecard{N: len(evals), HiConfThreshold: hiConf}
	if len(evals) == 0 {
		return sc
	}
	toF5 := func(ev JoinedEvaluation) F5ScoreEvalIn {
		obs := ev.Observation
		in := F5ScoreEvalIn{
			LatencyMs: obs.LatencyMs, InputTokens: obs.InputTokens, Blocked: obs.Blocked,
			HasError: strings.TrimSpace(obs.ErrorText) != "", HasOutcome: ev.Outcome != nil,
			QuestionType: decFariUtf8(obs.QuestionType, 32), Confidence: obs.Confidence,
			PredictedProb: obs.PredictedProb, PredLabelNorm: decFariNorm(obs.PredictedLabel, 128),
			PredBool: decFariOptBool(obs.PredictedBool),
		}
		if ev.Outcome != nil {
			in.BaseLabelNorm = decFariNorm(ev.Outcome.BaselineLabel, 128)
			in.BaseBool = decFariOptBool(ev.Outcome.BaselineBool)
			in.ActualLabelNorm = decFariNorm(ev.Outcome.ActualLabel, 128)
			in.ActualBool = decFariOptBool(ev.Outcome.ActualBool)
		}
		return in
	}
	var disagrees []DisagreementRecord
	appendDis := func(offset int, flags []F5DisagreementFlag) {
		for _, fl := range flags {
			ev := evals[offset+int(fl.EvalIdx)]
			obs, out := ev.Observation, ev.Outcome
			tLbl := formatTargetLabel(out.ActualLabel, out.ActualBool)
			if fl.UseBaselineTarget {
				tLbl = formatTargetLabel(out.BaselineLabel, out.BaselineBool)
			}
			disagrees = append(disagrees, DisagreementRecord{
				CreatedAt: obs.CreatedAt, DecisionID: obs.DecisionID, Hook: obs.Hook, Model: obs.Model,
				QuestionType: obs.QuestionType, PredictedLabel: obs.PredictedLabel,
				BaselineLabel: out.BaselineLabel, ActualLabel: out.ActualLabel, TargetLabel: tLbl,
				SwarmID: obs.SwarmID, TaskName: obs.TaskName, Confidence: fl.Confidence,
			})
		}
	}
	var s F5ScoreSummaryOut
	if len(evals) <= 4096 {
		in := make([]F5ScoreEvalIn, len(evals))
		for i, ev := range evals {
			in[i] = toF5(ev)
		}
		s, _ = TryF5SummarizeEvaluations(in, hiConf, disLimit > 0, includeBaselineFallback)
		appendDis(0, s.Disagreements)
	} else {
		latencies, allLatencies, tokens := make([]float64, 0, len(evals)), make([]float64, 0, len(evals)), make([]float64, 0, len(evals))
		chunks := make([]F5ScoreSummaryOut, 0, (len(evals)+4095)/4096)
		for off := 0; off < len(evals); off += 4096 {
			end := min(len(evals), off+4096)
			in := make([]F5ScoreEvalIn, end-off)
			for i, ev := range evals[off:end] {
				in[i] = toF5(ev)
				allLatencies = append(allLatencies, float64(ev.Observation.LatencyMs))
				if !in[i].HasError {
					latencies = append(latencies, float64(ev.Observation.LatencyMs))
					if ev.Observation.InputTokens > 0 || !ev.Observation.Blocked {
						tokens = append(tokens, float64(ev.Observation.InputTokens))
					}
				}
			}
			c, _ := TryF5SummarizeEvaluations(in, hiConf, disLimit > 0, includeBaselineFallback)
			appendDis(off, c.Disagreements)
			c.Disagreements = nil
			chunks = append(chunks, c)
		}
		for len(chunks) > 256 {
			next := make([]F5ScoreSummaryOut, 0, (len(chunks)+255)/256)
			for off := 0; off < len(chunks); off += 256 {
				mc, _ := TryF5MergeScorecardChunks(chunks[off:min(len(chunks), off+256)])
				next = append(next, mc)
			}
			chunks = next
		}
		s, _ = TryF5MergeScorecardChunks(chunks)
		latSrc := latencies
		if len(latSrc) == 0 {
			latSrc = allLatencies
		}
		s.P50LatencyMs, s.P95LatencyMs = percentileFloat64(latSrc, 0.50), percentileFloat64(latSrc, 0.95)
		s.P50Tokens, s.P95Tokens = percentileFloat64(tokens, 0.50), percentileFloat64(tokens, 0.95)
	}
	sc.ErrorCount, sc.BlockedCount = int(s.ErrorCount), int(s.BlockedCount)
	sc.MatchedBaselineCount, sc.AgreementCount = int(s.MatchedBaselineCount), int(s.AgreementCount)
	sc.MatchedOutcomeCount, sc.OutcomeCorrectCount = int(s.MatchedOutcomeCount), int(s.OutcomeCorrectCount)
	sc.HiConfCount, sc.HiConfCorrectCount = int(s.HiConfCount), int(s.HiConfCorrectCount)
	sc.FalseAcceptCount, sc.FalseDenyCount = int(s.FalseAcceptCount), int(s.FalseDenyCount)
	sc.ErrorRate, sc.ErrorRatePct = s.ErrorRate, s.ErrorRatePct
	sc.P50LatencyMs, sc.P95LatencyMs, sc.P50Tokens, sc.P95Tokens = s.P50LatencyMs, s.P95LatencyMs, s.P50Tokens, s.P95Tokens
	sc.AgreementPct, sc.OutcomeAccuracyPct = s.AgreementPct, s.OutcomeAccuracyPct
	sc.PrecisionHiConf, sc.PrecisionHiConfPct = s.PrecisionHiConf, s.PrecisionHiConfPct
	sc.FalseAcceptRate, sc.FalseDenyRate = s.FalseAcceptRate, s.FalseDenyRate
	sc.Brier, sc.ECE = s.Brier, s.Ece
	if len(s.EceBins) > 0 {
		sc.ECEBins = make([]ECEBin, len(s.EceBins))
		for i, b := range s.EceBins {
			sc.ECEBins[i] = ECEBin{BinIndex: int(b.BinIndex), Lower: b.Lower, Upper: b.Upper, Count: int(b.Count), AvgConfidence: b.AvgConfidence, Accuracy: b.Accuracy}
		}
	}
	if disLimit > 0 && len(disagrees) > 0 {
		slices.SortFunc(disagrees, func(a, b DisagreementRecord) int {
			if !a.CreatedAt.Equal(b.CreatedAt) {
				if a.CreatedAt.After(b.CreatedAt) {
					return -1
				}
				return 1
			}
			return strings.Compare(b.DecisionID, a.DecisionID)
		})
		if len(disagrees) > disLimit {
			disagrees = disagrees[:disLimit]
		}
		sc.RecentDisagreements = disagrees
	}
	return sc
}

func effectiveConfidence(obs Observation) float64 {
	v, err := TryF5EffectiveConfidence(obs.Confidence, obs.PredictedProb, decFariUtf8(obs.QuestionType, 32))
	if err != nil {
		return 0
	}
	return v
}

func evaluateVerdict(sc Scorecard, th ScorecardThresholds, includeBaselineFallback bool) (string, string) {
	v, err := TryF5EvaluateScorecardVerdict(F5ScoreVerdictIn{
		N: int64(sc.N), ErrorRate: sc.ErrorRate, MatchedOutcomeCount: int64(sc.MatchedOutcomeCount),
		OutcomeAccuracyPct: sc.OutcomeAccuracyPct, MatchedBaselineCount: int64(sc.MatchedBaselineCount),
		AgreementPct: sc.AgreementPct, HiConfCount: int64(sc.HiConfCount), PrecisionHiConf: sc.PrecisionHiConf,
		Brier: sc.Brier, Ece: sc.ECE, FalseAcceptRate: sc.FalseAcceptRate, P95LatencyMs: sc.P95LatencyMs,
		IncludeBaselineFallback: includeBaselineFallback,
	}, toF5ScorecardThresholds(th))
	if err != nil {
		return VerdictInsufficientData, "fari_eval_error"
	}
	switch v.Code {
	case "insufficient_observations":
		return v.Verdict, fmt.Sprintf("insufficient observations (%d < %d)", sc.N, th.MinSamples)
	case "error_rate":
		return v.Verdict, fmt.Sprintf("error_rate %.1f%% exceeds %.1f%%", sc.ErrorRate*100, th.MaxErrorRateForTune*100)
	case "insufficient_outcomes":
		return v.Verdict, fmt.Sprintf("insufficient labeled outcomes (%d < %d)", v.ObservedOutcomes, th.MinSamples)
	case "accuracy_toss":
		return v.Verdict, fmt.Sprintf("%s %.1f%% below toss floor %.1f%%", v.AccSrc, v.AccPct, th.MinAccuracyForToss)
	case "brier_toss":
		return v.Verdict, fmt.Sprintf("brier %.3f exceeds toss threshold %.3f", sc.Brier, th.MaxBrierForToss)
	case "false_accept_toss":
		return v.Verdict, fmt.Sprintf("false_accept_rate %.1f%% exceeds %.1f%%", sc.FalseAcceptRate*100, th.MaxFalseAcceptToss*100)
	case "latency_toss":
		return v.Verdict, fmt.Sprintf("p95_latency %.0fms exceeds %.0fms", sc.P95LatencyMs, th.MaxP95LatencyMsToss)
	case "tune":
		var reasons []string
		if v.TuneErrorRate {
			reasons = append(reasons, fmt.Sprintf("error_rate %.1f%% > %.1f%%", sc.ErrorRate*100, th.MaxErrorRateForKeep*100))
		}
		if v.TuneAccuracy {
			reasons = append(reasons, fmt.Sprintf("%s %.1f%% < %.1f%%", v.AccSrc, v.AccPct, th.MinAccuracyForKeep))
		}
		if v.TuneHiConf {
			reasons = append(reasons, fmt.Sprintf("precision@hi_conf %.1f%% < %.1f%%", sc.PrecisionHiConf*100, th.MinHiConfPrecKeep*100))
		}
		if v.TuneBrier {
			reasons = append(reasons, fmt.Sprintf("brier %.3f > %.3f", sc.Brier, th.MaxBrierForKeep))
		}
		if v.TuneEce {
			reasons = append(reasons, fmt.Sprintf("ece %.3f > %.3f", sc.ECE, th.MaxECEForKeep))
		}
		if v.TuneFalseAccept {
			reasons = append(reasons, fmt.Sprintf("false_accept_rate %.1f%% > %.1f%%", sc.FalseAcceptRate*100, th.MaxFalseAcceptKeep*100))
		}
		return v.Verdict, strings.Join(reasons, "; ")
	default:
		return v.Verdict, fmt.Sprintf("healthy (%s=%.1f%%, brier=%.3f, ece=%.3f, n=%d)", v.AccSrc, v.AccPct, sc.Brier, sc.ECE, v.EvalCount)
	}
}

func percentileFloat64(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	if len(vals) <= 8192 {
		if v, err := TryF5PercentileF64(vals, p); err == nil {
			return v
		}
	}
	cp := slices.Clone(vals)
	slices.Sort(cp)
	if len(cp) == 1 || p <= 0 {
		return cp[0]
	}
	if p >= 1 {
		return cp[len(cp)-1]
	}
	pos := p * float64(len(cp)-1)
	lo, hi := int(math.Floor(pos)), int(math.Ceil(pos))
	if lo == hi {
		return cp[lo]
	}
	return cp[lo] + (pos-float64(lo))*(cp[hi]-cp[lo])
}

func normalizeDecisionLabel(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

func isExplicitBoolToken(s string) bool {
	ok, err := TryF5IsExplicitBoolToken(decFariNorm(s, 128))
	return err == nil && ok
}

// labelPolarity maps explicit boolean strings and gate/action polarity terms onto bool.
func labelPolarity(label string, explicit *bool) (bool, bool) {
	t, err := TryF5LabelPolarity(decFariNorm(label, 128), decFariOptBool(explicit))
	if err != nil {
		return false, false
	}
	return t.F0, t.F1
}

// acceptDenyPolarity classifies binary gate/triage decisions for false-accept / false-deny metrics.
func acceptDenyPolarity(label string, explicit *bool) (bool, bool) {
	t, err := TryF5AcceptDenyPolarity(decFariNorm(label, 128), decFariOptBool(explicit))
	if err != nil {
		return false, false
	}
	return t.F0, t.F1
}

// predictionsMatch compares predicted vs target (baseline/actual) labels.
// When both labels are non-empty and neither is an explicit boolean token,
// distinct multi-class action labels are NEVER conflated via boolean polarity.
func predictionsMatch(predLabel string, predBool *bool, targetLabel string, targetBool *bool) bool {
	ok, err := TryF5PredictionsMatch(decFariNorm(predLabel, 128), decFariOptBool(predBool), decFariNorm(targetLabel, 128), decFariOptBool(targetBool))
	return err == nil && ok
}
