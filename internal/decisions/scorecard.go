package decisions

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
)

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
	if v <= 0 || v > 1 || math.IsNaN(v) {
		return defaultHiConfThreshold
	}
	return v
}

func normalizeThresholds(t ScorecardThresholds) ScorecardThresholds {
	def := DefaultScorecardThresholds()
	if t.MinSamples <= 0 {
		t.MinSamples = def.MinSamples
	}
	if t.MaxErrorRateForKeep <= 0 {
		t.MaxErrorRateForKeep = def.MaxErrorRateForKeep
	}
	if t.MaxErrorRateForTune <= 0 {
		t.MaxErrorRateForTune = def.MaxErrorRateForTune
	}
	if t.MinAccuracyForKeep <= 0 {
		t.MinAccuracyForKeep = def.MinAccuracyForKeep
	}
	if t.MinAccuracyForToss <= 0 {
		t.MinAccuracyForToss = def.MinAccuracyForToss
	}
	if t.MinHiConfPrecKeep <= 0 {
		t.MinHiConfPrecKeep = def.MinHiConfPrecKeep
	}
	if t.MaxBrierForKeep <= 0 {
		t.MaxBrierForKeep = def.MaxBrierForKeep
	}
	if t.MaxBrierForToss <= 0 {
		t.MaxBrierForToss = def.MaxBrierForToss
	}
	if t.MaxECEForKeep <= 0 {
		t.MaxECEForKeep = def.MaxECEForKeep
	}
	if t.MaxFalseAcceptKeep <= 0 {
		t.MaxFalseAcceptKeep = def.MaxFalseAcceptKeep
	}
	if t.MaxFalseAcceptToss <= 0 {
		t.MaxFalseAcceptToss = def.MaxFalseAcceptToss
	}
	if t.MaxP95LatencyMsToss <= 0 {
		t.MaxP95LatencyMsToss = def.MaxP95LatencyMsToss
	}
	return t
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
	m := strings.ToLower(strings.TrimSpace(obs.Model))
	g := strings.ToLower(strings.TrimSpace(obs.ABGroup))
	// Inspect the actual serving model before ab_group so v5xs->v4xs fallback
	// executions are never attributed to the v5xs arm.
	switch {
	case strings.Contains(m, "v4xs"):
		if obs.FallbackUsed && g == "v5xs" {
			return "v4xs_fallback"
		}
		return "v4xs"
	case strings.Contains(m, "v5xs"):
		return "v5xs"
	case g == "v5xs":
		return "v5xs"
	case g == "v4xs":
		return "v4xs"
	default:
		return ""
	}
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

func summarizeEvaluations(evals []JoinedEvaluation, hiConf float64, disLimit int, includeBaselineFallback bool) Scorecard {
	sc := Scorecard{
		N:               len(evals),
		HiConfThreshold: hiConf,
	}
	if len(evals) == 0 {
		return sc
	}

	latencies := make([]float64, 0, len(evals))
	allLatencies := make([]float64, 0, len(evals))
	tokens := make([]float64, 0, len(evals))

	var (
		binCount   [10]int
		binSumConf [10]float64
		binSumAcc  [10]float64
		brierSum   float64
		calibCount int
		actualPos  int
		actualNeg  int
		disagrees  []DisagreementRecord
	)

	for _, ev := range evals {
		obs := ev.Observation
		allLatencies = append(allLatencies, float64(obs.LatencyMs))
		if obs.Blocked {
			sc.BlockedCount++
		}
		if strings.TrimSpace(obs.ErrorText) != "" {
			sc.ErrorCount++
			continue
		}
		latencies = append(latencies, float64(obs.LatencyMs))
		if obs.InputTokens > 0 || !obs.Blocked {
			tokens = append(tokens, float64(obs.InputTokens))
		}
		if obs.Blocked || ev.Outcome == nil {
			continue
		}

		out := ev.Outcome
		hasBaseline := strings.TrimSpace(out.BaselineLabel) != "" || out.BaselineBool != nil
		hasActual := strings.TrimSpace(out.ActualLabel) != "" || out.ActualBool != nil

		baselineMatched := false
		if hasBaseline {
			sc.MatchedBaselineCount++
			baselineMatched = predictionsMatch(obs.PredictedLabel, obs.PredictedBool, out.BaselineLabel, out.BaselineBool)
			if baselineMatched {
				sc.AgreementCount++
			}
		}

		actualMatched := false
		if hasActual {
			sc.MatchedOutcomeCount++
			actualMatched = predictionsMatch(obs.PredictedLabel, obs.PredictedBool, out.ActualLabel, out.ActualBool)
			if actualMatched {
				sc.OutcomeCorrectCount++
			}
		}

		// Use ground-truth actual outcome for calibration/Brier; only fall back
		// to baseline target when IncludeBaselineFallback is explicitly enabled.
		var targetLabel string
		var targetBool *bool
		var targetMatched bool
		hasTarget := false
		if hasActual {
			targetLabel = out.ActualLabel
			targetBool = out.ActualBool
			targetMatched = actualMatched
			hasTarget = true
		} else if includeBaselineFallback && hasBaseline {
			targetLabel = out.BaselineLabel
			targetBool = out.BaselineBool
			targetMatched = baselineMatched
			hasTarget = true
		}

		if hasTarget {
			conf := effectiveConfidence(obs)
			y := 0.0
			if targetMatched {
				y = 1.0
			}
			brierSum += (conf - y) * (conf - y)
			calibCount++

			bin := int(math.Floor(conf * 10.0))
			if bin < 0 {
				bin = 0
			} else if bin >= 10 {
				bin = 9
			}
			binCount[bin]++
			binSumConf[bin] += conf
			binSumAcc[bin] += y

			if conf >= hiConf {
				sc.HiConfCount++
				if targetMatched {
					sc.HiConfCorrectCount++
				}
			}

			if predPos, pOK := acceptDenyPolarity(obs.PredictedLabel, obs.PredictedBool); pOK {
				if targPos, tOK := acceptDenyPolarity(targetLabel, targetBool); tOK {
					if targPos {
						actualPos++
						if !predPos {
							sc.FalseDenyCount++
						}
					} else {
						actualNeg++
						if predPos {
							sc.FalseAcceptCount++
						}
					}
				}
			}

			if disLimit > 0 && (!targetMatched || (hasBaseline && !baselineMatched)) {
				tLbl := strings.TrimSpace(targetLabel)
				if tLbl == "" && targetBool != nil {
					if *targetBool {
						tLbl = "true"
					} else {
						tLbl = "false"
					}
				}
				if hasBaseline && !baselineMatched && hasActual && actualMatched {
					tLbl = strings.TrimSpace(out.BaselineLabel)
					if tLbl == "" && out.BaselineBool != nil {
						if *out.BaselineBool {
							tLbl = "true"
						} else {
							tLbl = "false"
						}
					}
				}
				disagrees = append(disagrees, DisagreementRecord{
					CreatedAt:      obs.CreatedAt,
					DecisionID:     obs.DecisionID,
					Hook:           obs.Hook,
					Model:          obs.Model,
					QuestionType:   obs.QuestionType,
					PredictedLabel: obs.PredictedLabel,
					BaselineLabel:  out.BaselineLabel,
					ActualLabel:    out.ActualLabel,
					TargetLabel:    tLbl,
					SwarmID:        obs.SwarmID,
					TaskName:       obs.TaskName,
					Confidence:     conf,
				})
			}
		}
	}

	sc.ErrorRate = float64(sc.ErrorCount) / float64(sc.N)
	sc.ErrorRatePct = sc.ErrorRate * 100.0

	if len(latencies) > 0 {
		sc.P50LatencyMs = percentileFloat64(latencies, 0.50)
		sc.P95LatencyMs = percentileFloat64(latencies, 0.95)
	} else if len(allLatencies) > 0 {
		sc.P50LatencyMs = percentileFloat64(allLatencies, 0.50)
		sc.P95LatencyMs = percentileFloat64(allLatencies, 0.95)
	}
	if len(tokens) > 0 {
		sc.P50Tokens = percentileFloat64(tokens, 0.50)
		sc.P95Tokens = percentileFloat64(tokens, 0.95)
	}

	if sc.MatchedBaselineCount > 0 {
		sc.AgreementPct = 100.0 * float64(sc.AgreementCount) / float64(sc.MatchedBaselineCount)
	}
	if sc.MatchedOutcomeCount > 0 {
		sc.OutcomeAccuracyPct = 100.0 * float64(sc.OutcomeCorrectCount) / float64(sc.MatchedOutcomeCount)
	}
	if sc.HiConfCount > 0 {
		sc.PrecisionHiConf = float64(sc.HiConfCorrectCount) / float64(sc.HiConfCount)
		sc.PrecisionHiConfPct = sc.PrecisionHiConf * 100.0
	}
	if actualNeg > 0 {
		sc.FalseAcceptRate = float64(sc.FalseAcceptCount) / float64(actualNeg)
	}
	if actualPos > 0 {
		sc.FalseDenyRate = float64(sc.FalseDenyCount) / float64(actualPos)
	}
	if calibCount > 0 {
		sc.Brier = brierSum / float64(calibCount)
		bins := make([]ECEBin, 10)
		var ece float64
		for i := 0; i < 10; i++ {
			b := ECEBin{
				BinIndex: i,
				Lower:    float64(i) * 0.1,
				Upper:    float64(i+1) * 0.1,
				Count:    binCount[i],
			}
			if binCount[i] > 0 {
				b.AvgConfidence = binSumConf[i] / float64(binCount[i])
				b.Accuracy = binSumAcc[i] / float64(binCount[i])
				ece += (float64(binCount[i]) / float64(calibCount)) * math.Abs(b.Accuracy-b.AvgConfidence)
			}
			bins[i] = b
		}
		sc.ECE = ece
		sc.ECEBins = bins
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
	c := obs.Confidence
	if c <= 0 && obs.PredictedProb > 0 {
		if obs.QuestionType == string(QuestionTypeNoul) {
			c = max(obs.PredictedProb, 1.0-obs.PredictedProb)
		} else {
			c = obs.PredictedProb
		}
	}
	if math.IsNaN(c) || c < 0 {
		return 0
	}
	if c > 1 {
		return 1
	}
	return c
}

func evaluateVerdict(sc Scorecard, th ScorecardThresholds, includeBaselineFallback bool) (string, string) {
	if sc.N < th.MinSamples {
		return VerdictInsufficientData, fmt.Sprintf("insufficient observations (%d < %d)", sc.N, th.MinSamples)
	}
	if sc.ErrorRate > th.MaxErrorRateForTune {
		return VerdictToss, fmt.Sprintf("error_rate %.1f%% exceeds %.1f%%", sc.ErrorRate*100, th.MaxErrorRateForTune*100)
	}

	evalCount := sc.MatchedOutcomeCount
	accPct := sc.OutcomeAccuracyPct
	accSrc := "outcome_accuracy"
	if evalCount < th.MinSamples {
		if includeBaselineFallback && sc.MatchedBaselineCount >= th.MinSamples {
			evalCount = sc.MatchedBaselineCount
			accPct = sc.AgreementPct
			accSrc = "baseline_agreement"
		} else {
			observed := sc.MatchedOutcomeCount
			if includeBaselineFallback {
				observed = max(sc.MatchedOutcomeCount, sc.MatchedBaselineCount)
			}
			return VerdictInsufficientData, fmt.Sprintf("insufficient labeled outcomes (%d < %d)", observed, th.MinSamples)
		}
	}

	if accPct < th.MinAccuracyForToss {
		return VerdictToss, fmt.Sprintf("%s %.1f%% below toss floor %.1f%%", accSrc, accPct, th.MinAccuracyForToss)
	}
	if sc.Brier > th.MaxBrierForToss {
		return VerdictToss, fmt.Sprintf("brier %.3f exceeds toss threshold %.3f", sc.Brier, th.MaxBrierForToss)
	}
	if sc.FalseAcceptRate > th.MaxFalseAcceptToss {
		return VerdictToss, fmt.Sprintf("false_accept_rate %.1f%% exceeds %.1f%%", sc.FalseAcceptRate*100, th.MaxFalseAcceptToss*100)
	}
	if sc.P95LatencyMs > th.MaxP95LatencyMsToss {
		return VerdictToss, fmt.Sprintf("p95_latency %.0fms exceeds %.0fms", sc.P95LatencyMs, th.MaxP95LatencyMsToss)
	}

	var tuneReasons []string
	if sc.ErrorRate > th.MaxErrorRateForKeep {
		tuneReasons = append(tuneReasons, fmt.Sprintf("error_rate %.1f%% > %.1f%%", sc.ErrorRate*100, th.MaxErrorRateForKeep*100))
	}
	if accPct < th.MinAccuracyForKeep {
		tuneReasons = append(tuneReasons, fmt.Sprintf("%s %.1f%% < %.1f%%", accSrc, accPct, th.MinAccuracyForKeep))
	}
	if sc.HiConfCount > 0 && sc.PrecisionHiConf < th.MinHiConfPrecKeep {
		tuneReasons = append(tuneReasons, fmt.Sprintf("precision@hi_conf %.1f%% < %.1f%%", sc.PrecisionHiConf*100, th.MinHiConfPrecKeep*100))
	}
	if sc.Brier > th.MaxBrierForKeep {
		tuneReasons = append(tuneReasons, fmt.Sprintf("brier %.3f > %.3f", sc.Brier, th.MaxBrierForKeep))
	}
	if sc.ECE > th.MaxECEForKeep {
		tuneReasons = append(tuneReasons, fmt.Sprintf("ece %.3f > %.3f", sc.ECE, th.MaxECEForKeep))
	}
	if sc.FalseAcceptRate > th.MaxFalseAcceptKeep {
		tuneReasons = append(tuneReasons, fmt.Sprintf("false_accept_rate %.1f%% > %.1f%%", sc.FalseAcceptRate*100, th.MaxFalseAcceptKeep*100))
	}
	if len(tuneReasons) > 0 {
		return VerdictTune, strings.Join(tuneReasons, "; ")
	}
	return VerdictKeep, fmt.Sprintf("healthy (%s=%.1f%%, brier=%.3f, ece=%.3f, n=%d)", accSrc, accPct, sc.Brier, sc.ECE, evalCount)
}

func percentileFloat64(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := slices.Clone(vals)
	slices.Sort(cp)
	if len(cp) == 1 {
		return cp[0]
	}
	if p <= 0 {
		return cp[0]
	}
	if p >= 1 {
		return cp[len(cp)-1]
	}
	pos := p * float64(len(cp)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return cp[lo]
	}
	frac := pos - float64(lo)
	return cp[lo] + frac*(cp[hi]-cp[lo])
}

func normalizeDecisionLabel(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

func isExplicitBoolToken(s string) bool {
	switch normalizeDecisionLabel(s) {
	case "true", "false", "yes", "no", "1", "0", "t", "f", "y", "n":
		return true
	default:
		return false
	}
}

// labelPolarity maps explicit boolean strings and gate/action polarity terms onto bool.
func labelPolarity(label string, explicit *bool) (bool, bool) {
	norm := normalizeDecisionLabel(label)
	if (norm == "" || isExplicitBoolToken(norm)) && explicit != nil {
		return *explicit, true
	}
	switch norm {
	case "true", "yes", "1", "t", "y",
		"allow", "allow_once", "allow_conversation",
		"accept", "override_accept", "approve", "approved",
		"keep", "pass", "passed", "ok", "none",
		"plan_sound", "recoverable", "safe", "skip_continue",
		"should_prune", "prune", "prune_lost", "prune_stalled":
		return true, true
	case "false", "no", "0", "f", "n",
		"deny", "denied",
		"reject", "reject_or_abort",
		"block", "blocked",
		"fail", "failed", "fail_fast", "abort",
		"unsafe", "unrecoverable":
		return false, true
	default:
		if norm == "" && explicit != nil {
			return *explicit, true
		}
		return false, false
	}
}

// acceptDenyPolarity classifies binary gate/triage decisions for false-accept / false-deny metrics.
func acceptDenyPolarity(label string, explicit *bool) (bool, bool) {
	norm := normalizeDecisionLabel(label)
	if (norm == "" || isExplicitBoolToken(norm)) && explicit != nil {
		return *explicit, true
	}
	switch norm {
	case "true", "yes", "1", "t", "y",
		"allow", "allow_once", "allow_conversation",
		"accept", "override_accept", "approve", "approved",
		"keep", "pass", "passed", "none", "skip_continue":
		return true, true
	case "false", "no", "0", "f", "n",
		"deny", "denied",
		"reject", "reject_or_abort", "continue", "rework",
		"block", "blocked",
		"fail", "failed", "fail_fast", "abort",
		"prune", "prune_lost", "prune_stalled":
		return false, true
	default:
		return false, false
	}
}

// predictionsMatch compares predicted vs target (baseline/actual) labels.
// When both labels are non-empty and neither is an explicit boolean token,
// distinct multi-class action labels are NEVER conflated via boolean polarity.
func predictionsMatch(predLabel string, predBool *bool, targetLabel string, targetBool *bool) bool {
	pNorm := normalizeDecisionLabel(predLabel)
	tNorm := normalizeDecisionLabel(targetLabel)
	// Never conflate distinct multi-class action labels via boolean polarity.
	if pNorm != "" && tNorm != "" && !isExplicitBoolToken(pNorm) && !isExplicitBoolToken(tNorm) {
		return pNorm == tNorm
	}
	if predBool != nil && targetBool != nil {
		return *predBool == *targetBool
	}
	if pNorm != "" && tNorm != "" && pNorm == tNorm {
		return true
	}
	if predBool != nil || targetBool != nil || isExplicitBoolToken(pNorm) || isExplicitBoolToken(tNorm) {
		pb, pok := labelPolarity(pNorm, predBool)
		tb, tok := labelPolarity(tNorm, targetBool)
		if pok && tok {
			return pb == tb
		}
	}
	return false
}
