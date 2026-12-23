package decisions

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

func TestFariBounds_NumericalPrecisionParity(t *testing.T) {
	for _, x := range []float64{0, 1e-6, 0.25, 0.5, 1.0, 2.0, 3.5, 5.0, 8.0, 10.0} {
		gotErfc, err := TryF5ErfcF64(x)
		if err != nil {
			t.Fatalf("TryF5ErfcF64(%v): %v", x, err)
		}
		if diff := math.Abs(gotErfc - math.Erfc(x)); diff > 1e-12 {
			t.Fatalf("erfc(%v) got=%v want=%v diff=%g", x, gotErfc, math.Erfc(x), diff)
		}
		gotExp, err := TryF5ExpNegF64(x)
		if err != nil {
			t.Fatalf("TryF5ExpNegF64(%v): %v", x, err)
		}
		if diff := math.Abs(gotExp - math.Exp(-x)); diff > 1e-12 {
			t.Fatalf("exp(-%v) got=%v want=%v diff=%g", x, gotExp, math.Exp(-x), diff)
		}
		if x > 0 {
			gotSqrt, err := TryF5SqrtF64(x)
			if err != nil {
				t.Fatalf("TryF5SqrtF64(%v): %v", x, err)
			}
			if diff := math.Abs(gotSqrt - math.Sqrt(x)); diff > 1e-12 {
				t.Fatalf("sqrt(%v) got=%v want=%v diff=%g", x, gotSqrt, math.Sqrt(x), diff)
			}
			gotLn, err := TryF5LnF64(x)
			if err != nil {
				t.Fatalf("TryF5LnF64(%v): %v", x, err)
			}
			if diff := math.Abs(gotLn - math.Log(x)); diff > 1e-12 {
				t.Fatalf("ln(%v) got=%v want=%v diff=%g", x, gotLn, math.Log(x), diff)
			}
		}
	}
}

func TestFariBounds_OversizedChunkedAggregations(t *testing.T) {
	const n = 4200
	now := time.Unix(1700000000, 0).UTC()
	evals := make([]JoinedEvaluation, n)
	trTrue, trFalse := true, false
	for i := range n {
		pb, ab := &trTrue, &trTrue
		if i%4 == 0 {
			ab = &trFalse
		}
		evals[i] = JoinedEvaluation{
			Observation: Observation{
				CreatedAt: now.Add(time.Duration(i) * time.Millisecond), DecisionID: "d", Hook: "h",
				QuestionType: string(QuestionTypeNoul), PredictedLabel: "true", PredictedBool: pb,
				PredictedProb: 0.85, Confidence: 0.85, LatencyMs: int64(10 + i%100), InputTokens: 100,
			},
			Outcome: &Outcome{BaselineLabel: "true", BaselineBool: pb, ActualLabel: "true", ActualBool: ab},
		}
	}
	sc := summarizeEvaluations(evals, 0.80, 10, false)
	if sc.N != n || sc.MatchedOutcomeCount != n || sc.OutcomeCorrectCount != n*3/4 {
		t.Fatalf("unexpected chunked scorecard: n=%d matched=%d correct=%d", sc.N, sc.MatchedOutcomeCount, sc.OutcomeCorrectCount)
	}
	if len(sc.ECEBins) != 10 || sc.ECEBins[8].Count != n {
		t.Fatalf("unexpected ECE bins: %+v", sc.ECEBins)
	}

	taperTrials := make([]TaperTrial, n)
	for i := range n {
		taperTrials[i] = TaperTrial{
			Accepted: true, Gen1Accepted: i%2 == 0, CostEstimateUSD: 0.50,
			HeavyModelCalls: 2, TotalModelCalls: 4, ThinkingTokens: 100, TotalTokens: 500,
			InputTokens: 300, DurationMs: int64(100 + i%50),
		}
	}
	ts := summarizeTaperArm("treat", taperTrials)
	if ts.N != n || ts.CostValidCount != n || ts.Gen1AcceptedCount != n/2 || math.Abs(ts.MeanCostUSD-0.50) > 1e-9 {
		t.Fatalf("unexpected chunked taper stats: %+v", ts)
	}

	compactTrials := make([]CompactTrial, n)
	for i := range n {
		compactTrials[i] = CompactTrial{
			Accepted: true, Gen1Accepted: i%2 == 0, CostEstimateUSD: 1.0,
			PeakCtxTokens: 4000, CacheReadTokens: 2000, ReadSteps: 10, InterruptOverheadMs: 20,
		}
	}
	cs := summarizeCompactArm("treat", compactTrials)
	if cs.N != n || cs.CostValidCount != n || math.Abs(cs.MeanPeakCtxTokens-4000) > 1e-9 || math.Abs(cs.MeanCacheReadTokens-2000) > 1e-9 {
		t.Fatalf("unexpected chunked compact stats: %+v", cs)
	}

	acc := newArmStatsAccum()
	for i := range n {
		acc.add(true, i%2 == 0, 1.0, true, 100, 2000, 1, 0, 0, 0, 0, "b1", 2.0, true, 0, false, 0.5)
	}
	eas := acc.finish()
	if eas.N != n || eas.CostValidN != n || eas.WTUValidN != n || math.Abs(eas.MeanCostUSD-1.0) > 1e-9 || math.Abs(eas.MeanWTUConsumed-2.0) > 1e-9 {
		t.Fatalf("unexpected chunked experiment arm stats: %+v", eas)
	}
}

func TestFariBounds_NonUTF8NaNInfAndCronSanitizers(t *testing.T) {
	// Invalid UTF-8 and oversized non-ASCII into sanitizers.
	badUTF8 := string([]byte{0xff, 0xfe, 'a', 'b', '!'})
	if got := SanitizeQuestionID(badUTF8); got != "__ab_" {
		t.Fatalf("SanitizeQuestionID(badUTF8)=%q want %q", got, "__ab_")
	}
	longEmoji := strings.Repeat("\U0001f680", 200) + "keep_me-1"
	if got := SanitizeOptionID(longEmoji); got != "keep_me-1" {
		t.Fatalf("SanitizeOptionID(longEmoji)=%q want %q", got, "keep_me-1")
	}
	// Cron invalid UTF-8 rejected cleanly, valid schedule accepted.
	if _, err := parseCronExpr(badUTF8 + " * * * *"); err == nil {
		t.Fatalf("expected cron rejection for invalid UTF-8")
	}
	sched, err := parseCronExpr("*/15 0-23/2 1,15 1-6 0,7")
	if err != nil || !sched.dayMatch(1, 3) || !sched.dayMatch(2, 0) || sched.dayMatch(2, 3) {
		t.Fatalf("unexpected cron parse result: sched=%+v err=%v", sched, err)
	}
	// NaN / +/-Inf guards.
	if v := clampUnit(math.NaN()); v != 0 {
		t.Fatalf("clampUnit(NaN)=%v want 0", v)
	}
	if v := clampUnit(math.Inf(1)); v != 1 {
		t.Fatalf("clampUnit(+Inf)=%v want 1", v)
	}
	if isFiniteProb(math.NaN()) || isFiniteProb(math.Inf(1)) || isFiniteProb(-0.1) || isFiniteProb(1.1) {
		t.Fatalf("isFiniteProb accepted invalid float")
	}
	if p := MSPRTContinuous(10, math.NaN(), 1, 10, 0, 1, 0.1); p != 1.0 {
		t.Fatalf("MSPRTContinuous(NaN)=%v want 1.0", p)
	}
	if r := ComputeBanditReward(ExperimentTrial{Accepted: true, CostUSD: math.NaN()}); math.IsNaN(r) || math.IsInf(r, 0) {
		t.Fatalf("ComputeBanditReward returned non-finite: %v", r)
	}
}

func TestFariBounds_HedgeOver128ProbKeysNoClobber(t *testing.T) {
	// Verify >128 probability keys never clobber take_0..take_k or none_of_the_above
	// across repeated randomized map iterations, and still fail-closed on bad extra keys.
	for iter := range 20 {
		probs := make(map[string]float64, 200)
		for j := range 196 {
			probs[fmt.Sprintf("extra_key_%03d", j)] = 0.001
		}
		probs["take_0"] = 0.20
		probs["take_1"] = 0.45
		probs["take_2"] = 0.25
		probs["none_of_the_above"] = 0.10
		resp := CreateDecisionResponse{
			Answers: map[string]Answer{
				"sound_0": {Noul: &NoulAnswer{Noul: 0.7}},
				"done_0":  {Noul: &NoulAnswer{Noul: 0.6}},
				"sound_1": {Noul: &NoulAnswer{Noul: 0.8}},
				"done_1":  {Noul: &NoulAnswer{Noul: 0.7}},
				"sound_2": {Noul: &NoulAnswer{Noul: 0.9}},
				"done_2":  {Noul: &NoulAnswer{Noul: 0.8}},
				"best":    {Choice: &ChoiceAnswer{Choice: "take_1", Probabilities: probs}},
			},
		}
		marks, err := ParseHedgeRoundResponse(resp, 3)
		if err != nil {
			t.Fatalf("iter %d: ParseHedgeRoundResponse failed: %v", iter, err)
		}
		if math.Abs(marks.TakeProbs[0]-0.20) > 1e-9 || math.Abs(marks.TakeProbs[1]-0.45) > 1e-9 ||
			math.Abs(marks.TakeProbs[2]-0.25) > 1e-9 || math.Abs(marks.NoneProb-0.10) > 1e-9 ||
			marks.BestIndex != 1 || marks.BestIsNone {
			t.Fatalf("iter %d: unexpected marks (clobbered?): %+v", iter, marks)
		}
	}

	// Out-of-range extra key beyond 128 must still fail closed.
	badProbs := make(map[string]float64, 150)
	for j := range 148 {
		badProbs[fmt.Sprintf("extra_%03d", j)] = 0.001
	}
	badProbs["take_0"] = 0.6
	badProbs["take_1"] = 0.3
	badProbs["extra_bad"] = 1.5
	badResp := CreateDecisionResponse{
		Answers: map[string]Answer{
			"sound_0": {Noul: &NoulAnswer{Noul: 0.7}},
			"done_0":  {Noul: &NoulAnswer{Noul: 0.6}},
			"sound_1": {Noul: &NoulAnswer{Noul: 0.8}},
			"done_1":  {Noul: &NoulAnswer{Noul: 0.7}},
			"best":    {Choice: &ChoiceAnswer{Choice: "take_0", Probabilities: badProbs}},
		},
	}
	if _, err := ParseHedgeRoundResponse(badResp, 2); err == nil {
		t.Fatalf("expected fail-closed error for >128 map with out-of-range extra key")
	}
}

func TestFariBounds_CompactCohortVerdictFirstToss(t *testing.T) {
	got, err := TryF5SummarizeCompactCohortVerdict([]string{"INSUFFICIENT_DATA", "TOSS", "TUNE", "TOSS"})
	if err != nil {
		t.Fatalf("TryF5SummarizeCompactCohortVerdict: %v", err)
	}
	if got.F0 != "TOSS" || got.F1 != 1 {
		t.Fatalf("first TOSS must win: got=(%q, %d) want=(TOSS, 1)", got.F0, got.F1)
	}
	gotKeep, err := TryF5SummarizeCompactCohortVerdict([]string{"TOSS", "KEEP", "KEEP"})
	if err != nil {
		t.Fatalf("TryF5SummarizeCompactCohortVerdict(KEEP): %v", err)
	}
	if gotKeep.F0 != "KEEP" || gotKeep.F1 != 1 {
		t.Fatalf("first KEEP must win over TOSS: got=(%q, %d) want=(KEEP, 1)", gotKeep.F0, gotKeep.F1)
	}
}

func TestFariBounds_HedgeBestIsNoneIndexAlignment(t *testing.T) {
	// takeCount == 1 when BestIsNone == true -> BestIndex == -1.
	resp1 := CreateDecisionResponse{
		Answers: map[string]Answer{
			"sound_0": {Noul: &NoulAnswer{Noul: 0.4}},
			"done_0":  {Noul: &NoulAnswer{Noul: 0.3}},
			"any_fit": {Noul: &NoulAnswer{Noul: 0.2}},
		},
	}
	m1, err := ParseHedgeRoundResponse(resp1, 1)
	if err != nil {
		t.Fatalf("n=1 failed: %v", err)
	}
	if !m1.BestIsNone || m1.BestIndex != -1 || m1.BestChoice != "none_of_the_above" {
		t.Fatalf("n=1 BestIsNone mismatch: %+v", m1)
	}

	// takeCount == 2 when none_prob > best take prob -> BestIndex == -1.
	resp2Prob := CreateDecisionResponse{
		Answers: map[string]Answer{
			"sound_0": {Noul: &NoulAnswer{Noul: 0.8}},
			"done_0":  {Noul: &NoulAnswer{Noul: 0.7}},
			"sound_1": {Noul: &NoulAnswer{Noul: 0.6}},
			"done_1":  {Noul: &NoulAnswer{Noul: 0.5}},
			"best": {Choice: &ChoiceAnswer{
				Choice:        "",
				Probabilities: map[string]float64{"take_0": 0.20, "take_1": 0.15, "none_of_the_above": 0.65},
			}},
		},
	}
	m2Prob, err := ParseHedgeRoundResponse(resp2Prob, 2)
	if err != nil {
		t.Fatalf("n=2 prob-none failed: %v", err)
	}
	if !m2Prob.BestIsNone || m2Prob.BestIndex != -1 || m2Prob.BestChoice != "none_of_the_above" {
		t.Fatalf("n=2 prob-none BestIndex must align with n=1 (-1): %+v", m2Prob)
	}

	// takeCount == 2 when explicit Choice is "none_of_the_above" -> BestIndex == -1.
	resp2Choice := CreateDecisionResponse{
		Answers: map[string]Answer{
			"sound_0": {Noul: &NoulAnswer{Noul: 0.8}},
			"done_0":  {Noul: &NoulAnswer{Noul: 0.7}},
			"sound_1": {Noul: &NoulAnswer{Noul: 0.6}},
			"done_1":  {Noul: &NoulAnswer{Noul: 0.5}},
			"best": {Choice: &ChoiceAnswer{
				Choice:        "none_of_the_above",
				Probabilities: map[string]float64{"take_0": 0.45, "take_1": 0.35, "none_of_the_above": 0.20},
			}},
		},
	}
	m2Choice, err := ParseHedgeRoundResponse(resp2Choice, 2)
	if err != nil {
		t.Fatalf("n=2 choice-none failed: %v", err)
	}
	if !m2Choice.BestIsNone || m2Choice.BestIndex != -1 || m2Choice.BestChoice != "none_of_the_above" {
		t.Fatalf("n=2 choice-none BestIndex must align with n=1 (-1): %+v", m2Choice)
	}
}
