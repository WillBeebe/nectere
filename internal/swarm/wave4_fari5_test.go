package swarm

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/cascade"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/costprof"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/governance"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/hedge"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/reviewsettle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/tapercompact"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/taskflow"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/telemetry"
)

func makeExactUTF8Bytes(prefix string, totalBytes int) string {
	if len(prefix) > totalBytes {
		return f5ClampUTF8(prefix, totalBytes)
	}
	return prefix + strings.Repeat("x", totalBytes-len(prefix))
}

func TestWave4Fari5BoundariesAndUTF8(t *testing.T) {
	multiByte := "α/β/日本語/"

	// Validate f5ClampUTF8, f5LowUTF8, and f5LowSlice on multi-byte UTF-8 and invalid bytes.
	for _, limit := range []int{0, 1, 2, 3, 4, 7, 10, 13} {
		clamped := f5ClampUTF8("α/β/日本語/ABC", limit)
		if len(clamped) > limit || !utf8.ValidString(clamped) {
			t.Fatalf("f5ClampUTF8(limit=%d) produced len=%d valid=%v (%q)", limit, len(clamped), utf8.ValidString(clamped), clamped)
		}
	}
	sanitized := f5LowUTF8("ABC\xff\xfeα/β/日本語", 64)
	if !utf8.ValidString(sanitized) || strings.HasPrefix(sanitized, "ABC") {
		t.Fatalf("f5LowUTF8 failed lowercase/UTF-8 cleanup: %q", sanitized)
	}
	lowSlice := f5LowSlice([]string{"FOO\xffBar", multiByte + "TAIL"}, 8)
	if len(lowSlice) != 2 || len(lowSlice[0]) > 8 || len(lowSlice[1]) > 8 || !utf8.ValidString(lowSlice[0]) || !utf8.ValidString(lowSlice[1]) {
		t.Fatalf("f5LowSlice unexpected output: %+v", lowSlice)
	}

	// 1. cascade: N=256 / N=128 slice caps & M=32 / M=128 UTF-8 byte caps.
	op256 := make([]cascade.F5CascadeOpCandIn, 256)
	op256[255] = cascade.F5CascadeOpCandIn{OrigIdx: 7, Eligible: true}
	if got, err := cascade.TryAppPickFirstOpCand(op256); err != nil || got != 7 {
		t.Fatalf("TryAppPickFirstOpCand(256) = (%d, %v), want (7, nil)", got, err)
	}
	op257 := make([]cascade.F5CascadeOpCandIn, 257)
	if _, err := cascade.TryAppPickFirstOpCand(op257); err == nil {
		t.Fatal("TryAppPickFirstOpCand(257) expected bound error, got nil")
	}
	utf32 := makeExactUTF8Bytes(multiByte, 32)
	if _, err := cascade.TryAppResolveExternalAutoIdx(utf32, "standard"); err != nil {
		t.Fatalf("TryAppResolveExternalAutoIdx(32 bytes) unexpected error: %v", err)
	}
	if _, err := cascade.TryAppResolveExternalAutoIdx(makeExactUTF8Bytes(multiByte, 33), "standard"); err == nil {
		t.Fatal("TryAppResolveExternalAutoIdx(33 bytes) expected bound error, got nil")
	}
	step128 := make([]cascade.F5Step7CandIn, 128)
	for i := range step128 {
		step128[i] = cascade.F5Step7CandIn{OrigIdx: int64(i), BucketId: "b", Available: true, AllowStep7: true, Score: float64(i)}
	}
	if _, err := cascade.TryAppEvalStep7Candidates(makeExactUTF8Bytes(multiByte, 128), false, -1, step128); err != nil {
		t.Fatalf("TryAppEvalStep7Candidates(128) unexpected error: %v", err)
	}
	if _, err := cascade.TryAppEvalStep7Candidates("b", false, -1, make([]cascade.F5Step7CandIn, 129)); err == nil {
		t.Fatal("TryAppEvalStep7Candidates(129) expected bound error, got nil")
	}
	if _, err := cascade.TryAppEvalStep7Candidates(makeExactUTF8Bytes(multiByte, 129), false, -1, nil); err == nil {
		t.Fatal("TryAppEvalStep7Candidates(129 bytes) expected bound error, got nil")
	}

	// 2. costprof: N=128 slice cap & M=64 / M=512 UTF-8 caps.
	rep128 := make([]costprof.F5ReplacementCandIn, 128)
	for i := range rep128 {
		rep128[i] = costprof.F5ReplacementCandIn{OrigIdx: int64(i), EffortScore: int64(i), Rank: 2}
	}
	if got, err := costprof.TryAppRankFariReplacements(1, 2, rep128); err != nil || len(got) != 128 {
		t.Fatalf("TryAppRankFariReplacements(128) = (len=%d, %v), want (128, nil)", len(got), err)
	}
	if _, err := costprof.TryAppRankFariReplacements(1, 2, make([]costprof.F5ReplacementCandIn, 129)); err == nil {
		t.Fatal("TryAppRankFariReplacements(129) expected bound error, got nil")
	}
	if _, err := costprof.TryAppPublicRankRule(makeExactUTF8Bytes(multiByte, 512)); err != nil {
		t.Fatalf("TryAppPublicRankRule(512 bytes) unexpected error: %v", err)
	}
	if _, err := costprof.TryAppPublicRankRule(makeExactUTF8Bytes(multiByte, 513)); err == nil {
		t.Fatal("TryAppPublicRankRule(513 bytes) expected bound error, got nil")
	}
	if _, err := costprof.TryAppModelRoleTag(costprof.F5RoleTagIn{Rank: 2, Known: true}, makeExactUTF8Bytes(multiByte, 64)); err != nil {
		t.Fatalf("TryAppModelRoleTag(64 bytes) unexpected error: %v", err)
	}
	if _, err := costprof.TryAppModelRoleTag(costprof.F5RoleTagIn{Rank: 2, Known: true}, makeExactUTF8Bytes(multiByte, 65)); err == nil {
		t.Fatal("TryAppModelRoleTag(65 bytes) expected bound error, got nil")
	}

	// 3. governance: N=256 / N=1024 slice caps & M=64 / M=192 UTF-8 caps.
	b256 := make([]bool, 256)
	for i := range b256 {
		b256[i] = true
	}
	t256 := make([]bool, 256)
	if out, err := governance.TryAppSelectRollupAccords(t256, t256, b256, t256); err != nil || len(out.IncludedIndices) != 256 {
		t.Fatalf("TryAppSelectRollupAccords(256) = (%d, %v), want (256, nil)", len(out.IncludedIndices), err)
	}
	if _, err := governance.TryAppSelectRollupAccords(make([]bool, 257), nil, nil, nil); err == nil {
		t.Fatal("TryAppSelectRollupAccords(257) expected bound error, got nil")
	}
	keys1024 := make([]string, 1024)
	for i := range keys1024 {
		keys1024[i] = makeExactUTF8Bytes(fmt.Sprintf("%s%d-", multiByte, i), 192)
	}
	if out, err := governance.TryAppFilterDedupStrings(keys1024, nil); err != nil || len(out.KeepIndices) != 1024 {
		t.Fatalf("TryAppFilterDedupStrings(1024x192B) = (%d, %v), want (1024, nil)", len(out.KeepIndices), err)
	}
	if _, err := governance.TryAppFilterDedupStrings(make([]string, 1025), nil); err == nil {
		t.Fatal("TryAppFilterDedupStrings(1025) expected bound error, got nil")
	}
	if _, err := governance.TryAppFilterDedupStrings([]string{makeExactUTF8Bytes(multiByte, 193)}, nil); err == nil {
		t.Fatal("TryAppFilterDedupStrings(193B) expected bound error, got nil")
	}
	if _, err := governance.TryAppHasPendingDeferredEvidence([]string{makeExactUTF8Bytes(multiByte, 64)}, nil, nil, nil); err != nil {
		t.Fatalf("TryAppHasPendingDeferredEvidence(64B) unexpected error: %v", err)
	}
	if _, err := governance.TryAppHasPendingDeferredEvidence([]string{makeExactUTF8Bytes(multiByte, 65)}, nil, nil, nil); err == nil {
		t.Fatal("TryAppHasPendingDeferredEvidence(65B) expected bound error, got nil")
	}

	// 4. hedge: N=64 and N=256 slice caps.
	f64 := make([]float64, 64)
	f64[0] = 1.0
	if _, err := hedge.TryAppValidateHedgeMarks(0.0, f64, f64, f64, 64); err != nil {
		t.Fatalf("TryAppValidateHedgeMarks(64) unexpected error: %v", err)
	}
	if _, err := hedge.TryAppValidateHedgeMarks(0.0, make([]float64, 65), f64, f64, 65); err == nil {
		t.Fatal("TryAppValidateHedgeMarks(65) expected bound error, got nil")
	}
	hc256 := make([]hedge.F5GrantOrDeferCandIn, 256)
	hc256[255] = hedge.F5GrantOrDeferCandIn{RoundIdx: 3, TakeIdx: 9, Score: 99.5}
	if out, err := hedge.TryAppPickBestRoundCand(hc256); err != nil || !out.Found || out.RoundIdx != 3 || out.TakeIdx != 9 {
		t.Fatalf("TryAppPickBestRoundCand(256) = (%+v, %v), want (RoundIdx=3,TakeIdx=9)", out, err)
	}
	if _, err := hedge.TryAppPickBestRoundCand(make([]hedge.F5GrantOrDeferCandIn, 257)); err == nil {
		t.Fatal("TryAppPickBestRoundCand(257) expected bound error, got nil")
	}

	// 5. reviewsettle: N=256 / N=1024 slice caps & M=32 / M=64 UTF-8 caps.
	w256 := make([]string, 256)
	for i := range w256 {
		w256[i] = makeExactUTF8Bytes(fmt.Sprintf("%s%d-", multiByte, i), 64)
	}
	if _, err := reviewsettle.TryAppEvalPrecheckDeferredState(w256, nil, w256, make([]bool, 256), false); err != nil {
		t.Fatalf("TryAppEvalPrecheckDeferredState(256x64B) unexpected error: %v", err)
	}
	if _, err := reviewsettle.TryAppEvalPrecheckDeferredState(make([]string, 257), nil, nil, nil, false); err == nil {
		t.Fatal("TryAppEvalPrecheckDeferredState(257) expected bound error, got nil")
	}
	if _, err := reviewsettle.TryAppEvalPrecheckDeferredState([]string{makeExactUTF8Bytes(multiByte, 65)}, nil, nil, nil, false); err == nil {
		t.Fatal("TryAppEvalPrecheckDeferredState(65B) expected bound error, got nil")
	}
	out1024 := make([]string, 1024)
	for i := range out1024 {
		out1024[i] = makeExactUTF8Bytes(multiByte, 32)
	}
	if _, err := reviewsettle.TryAppEvalResolveAuth(true, false, true, out1024); err != nil {
		t.Fatalf("TryAppEvalResolveAuth(1024x32B) unexpected error: %v", err)
	}
	if _, err := reviewsettle.TryAppEvalResolveAuth(true, false, true, make([]string, 1025)); err == nil {
		t.Fatal("TryAppEvalResolveAuth(1025) expected bound error, got nil")
	}

	// 6. tapercompact: N=256 slice cap & M=128 UTF-8 cap.
	ev256 := make([]tapercompact.F5CompactTrialEvIn, 256)
	for i := range ev256 {
		ev256[i] = tapercompact.F5CompactTrialEvIn{OrigIdx: int64(i), Action: "none", BaselineAction: "none"}
	}
	if _, err := tapercompact.TryAppSummarizeCompactTrial(ev256, true, 1, 1000, true); err != nil {
		t.Fatalf("TryAppSummarizeCompactTrial(256) unexpected error: %v", err)
	}
	if _, err := tapercompact.TryAppSummarizeCompactTrial(make([]tapercompact.F5CompactTrialEvIn, 257), true, 1, 1000, true); err == nil {
		t.Fatal("TryAppSummarizeCompactTrial(257) expected bound error, got nil")
	}
	if _, err := tapercompact.TryAppClassifyModelMetering(makeExactUTF8Bytes(multiByte, 128), false, false, false); err != nil {
		t.Fatalf("TryAppClassifyModelMetering(128B) unexpected error: %v", err)
	}
	if _, err := tapercompact.TryAppClassifyModelMetering(makeExactUTF8Bytes(multiByte, 129), false, false, false); err == nil {
		t.Fatal("TryAppClassifyModelMetering(129B) expected bound error, got nil")
	}

	// 7. taskflow: N=512 / N=256 slice caps & M=256 UTF-8 cap.
	dw512 := make([]taskflow.F5DispatchWorkerIn, 512)
	for i := range dw512 {
		dw512[i] = taskflow.F5DispatchWorkerIn{OrigIdx: int64(i), IsWaitingUnbusy: true, HasCaps: true, GuideAllowed: true, PfxOk: true, ObligationOk: true}
	}
	if _, err := taskflow.TryAppSelectDispatchWorker(dw512, false); err != nil {
		t.Fatalf("TryAppSelectDispatchWorker(512) unexpected error: %v", err)
	}
	if _, err := taskflow.TryAppSelectDispatchWorker(make([]taskflow.F5DispatchWorkerIn, 513), false); err == nil {
		t.Fatal("TryAppSelectDispatchWorker(513) expected bound error, got nil")
	}
	rw256 := make([]taskflow.F5ReworkWorkerIn, 256)
	if _, err := taskflow.TryAppPickBestReworkWorker(rw256); err != nil {
		t.Fatalf("TryAppPickBestReworkWorker(256) unexpected error: %v", err)
	}
	if _, err := taskflow.TryAppPickBestReworkWorker(make([]taskflow.F5ReworkWorkerIn, 257)); err == nil {
		t.Fatal("TryAppPickBestReworkWorker(257) expected bound error, got nil")
	}
	s256 := make([]string, 256)
	for i := range s256 {
		s256[i] = makeExactUTF8Bytes(multiByte, 256)
	}
	if res, err := taskflow.TryAppCheckAnyStringOverlap(s256, []string{s256[255]}); err != nil || !res.Overlap {
		t.Fatalf("TryAppCheckAnyStringOverlap(256x256B) = (%+v, %v), want Overlap=true", res, err)
	}
	if _, err := taskflow.TryAppCheckAnyStringOverlap(make([]string, 257), nil); err == nil {
		t.Fatal("TryAppCheckAnyStringOverlap(257) expected bound error, got nil")
	}
	if _, err := taskflow.TryAppCheckAnyStringOverlap([]string{makeExactUTF8Bytes(multiByte, 257)}, nil); err == nil {
		t.Fatal("TryAppCheckAnyStringOverlap(257B) expected bound error, got nil")
	}

	// 8. telemetry: N=1024 / N=256 / N=512 slice caps & M=32 UTF-8 cap.
	if _, err := telemetry.TryAppPruneSampleStart(make([]int64, 1024), 10, 50); err != nil {
		t.Fatalf("TryAppPruneSampleStart(1024) unexpected error: %v", err)
	}
	if _, err := telemetry.TryAppPruneSampleStart(make([]int64, 1025), 10, 50); err == nil {
		t.Fatal("TryAppPruneSampleStart(1025) expected bound error, got nil")
	}
	if _, err := telemetry.TryAppFilterRouteCandidates(make([]telemetry.F5RouteCandidateIn, 256)); err != nil {
		t.Fatalf("TryAppFilterRouteCandidates(256) unexpected error: %v", err)
	}
	if _, err := telemetry.TryAppFilterRouteCandidates(make([]telemetry.F5RouteCandidateIn, 257)); err == nil {
		t.Fatal("TryAppFilterRouteCandidates(257) expected bound error, got nil")
	}
	if _, err := telemetry.TryAppComputeQueueBreakdown(make([]telemetry.F5RouteQueueTaskIn, 512), false, 0); err != nil {
		t.Fatalf("TryAppComputeQueueBreakdown(512) unexpected error: %v", err)
	}
	if _, err := telemetry.TryAppComputeQueueBreakdown(make([]telemetry.F5RouteQueueTaskIn, 513), false, 0); err == nil {
		t.Fatal("TryAppComputeQueueBreakdown(513) expected bound error, got nil")
	}
	if _, err := telemetry.TryAppBaselineProfileForTier(makeExactUTF8Bytes(multiByte, 32), false); err != nil {
		t.Fatalf("TryAppBaselineProfileForTier(32B) unexpected error: %v", err)
	}
	if _, err := telemetry.TryAppBaselineProfileForTier(makeExactUTF8Bytes(multiByte, 33), false); err == nil {
		t.Fatal("TryAppBaselineProfileForTier(33B) expected bound error, got nil")
	}
}

func TestWave4FloatNaNAndInfGuards(t *testing.T) {
	badFloats := []float64{math.NaN(), math.Inf(1), math.Inf(-1)}
	for _, bad := range badFloats {
		if f5FiniteOrZero(bad) != 0 {
			t.Fatalf("f5FiniteOrZero(%v) != 0", bad)
		}
		if _, err := cascade.TryAppEvalPrimaryRank3Headroom(nil, bad, false); err == nil {
			t.Fatalf("TryAppEvalPrimaryRank3Headroom(floor=%v) expected reject error", bad)
		}
		if _, err := cascade.TryAppEvalStep7Candidates("b", false, bad, nil); err == nil {
			t.Fatalf("TryAppEvalStep7Candidates(bestScoreInit=%v) expected reject error", bad)
		}
		if _, err := costprof.TryAppLatencyEma(true, 100, bad, 0.3); err == nil {
			t.Fatalf("TryAppLatencyEma(sample=%v) expected reject error", bad)
		}
		if _, err := costprof.TryAppLatencyScore(bad, 1, 0); err == nil {
			t.Fatalf("TryAppLatencyScore(ema=%v) expected reject error", bad)
		}
		if _, err := hedge.TryAppProbToPercent(bad); err == nil {
			t.Fatalf("TryAppProbToPercent(%v) expected reject error", bad)
		}
		if _, err := hedge.TryAppPickBestRoundCand([]hedge.F5GrantOrDeferCandIn{{RoundIdx: 0, TakeIdx: 0, Score: bad}}); err == nil {
			t.Fatalf("TryAppPickBestRoundCand(Score=%v) expected reject error", bad)
		}
		if _, err := tapercompact.TryAppPickFlashNextFallback(bad, "flash", "pro", nil); err == nil {
			t.Fatalf("TryAppPickFlashNextFallback(floor=%v) expected reject error", bad)
		}
		if _, err := taskflow.TryAppEvalAutoPause(1, 0, bad, 0, 1, false, 0); err == nil {
			t.Fatalf("TryAppEvalAutoPause(maxRatio=%v) expected reject error", bad)
		}
		if _, err := taskflow.TryAppSelectDispatchWorker([]taskflow.F5DispatchWorkerIn{{MemBonus: bad}}, false); err == nil {
			t.Fatalf("TryAppSelectDispatchWorker(MemBonus=%v) expected reject error", bad)
		}
		if _, err := telemetry.TryAppBurnedPctInWindow(nil, 0, 10, bad, 3600); err == nil {
			t.Fatalf("TryAppBurnedPctInWindow(jump=%v) expected reject error", bad)
		}
		if got := probToPercent(bad); got > 100 {
			t.Fatalf("probToPercent(%v) = %d, want <= 100 without panic", bad, got)
		}
	}
	if f5FiniteOrZero(-3.5) != -3.5 || f5FiniteOrZero(42.25) != 42.25 {
		t.Fatal("f5FiniteOrZero altered finite value")
	}

	// LatencyTracker must guard NaN/Inf inputs cleanly and match Fari EMA/Score for finite inputs.
	lt := &LatencyTracker{}
	lt.Record("google", 2*time.Second)
	ema1 := lt.EMAMs("google")
	wantEMA1, err := costprof.TryAppLatencyEma(false, 0, 2000, 0.3)
	if err != nil || math.Abs(ema1-wantEMA1) > 1e-6 {
		t.Fatalf("LatencyTracker first EMA = %v (want %v, err=%v)", ema1, wantEMA1, err)
	}
	lt.Record("google", -time.Duration(1))
	wantScore, err := costprof.TryAppLatencyScore(ema1, 2, 5)
	if err != nil || math.Abs(lt.Score("google", 2, 5)-wantScore) > 1e-6 {
		t.Fatalf("LatencyTracker.Score mismatch: got %v want %v (err=%v)", lt.Score("google", 2, 5), wantScore, err)
	}
}

func TestWave4GoWrapperParityAndChunking(t *testing.T) {
	// Chunking >256 hedge candidates across multiple Fari 5 calls via pickBestHedgeCandChunked.
	cands := make([]hedge.F5GrantOrDeferCandIn, 320)
	for i := range cands {
		cands[i] = hedge.F5GrantOrDeferCandIn{
			RoundIdx: int64(i / 4),
			TakeIdx:  int64(i % 4),
			Score:    float64(i) * 0.25,
		}
	}
	cands[287].Score = 999.75
	cands[287].RoundIdx = 42
	cands[287].TakeIdx = 3
	out, err := pickBestHedgeCandChunked(cands)
	if err != nil || !out.Found || out.RoundIdx != 42 || out.TakeIdx != 3 {
		t.Fatalf("pickBestHedgeCandChunked(320) = (%+v, %v), want Found=true Round=42 Take=3", out, err)
	}

	// Empty pickBestHedgeCandChunked -> Found=false, no error.
	if emptyOut, err := pickBestHedgeCandChunked(nil); err != nil || emptyOut.Found {
		t.Fatalf("pickBestHedgeCandChunked(nil) = (%+v, %v), want Found=false", emptyOut, err)
	}

	// Hedge policy normalization parity.
	pol, err := normalizeHedgePolicy(FariHedgePolicy{}, false)
	wantPol, perr := hedge.TryAppNormalizeHedgePolicy(0, 0, 0, 0, false)
	if err != nil || perr != nil || !wantPol.Valid || pol.Floor != wantPol.Floor || pol.WidenAt != wantPol.WidenAt || pol.Stop != wantPol.Stop || pol.Clear != wantPol.Clear {
		t.Fatalf("normalizeHedgePolicy parity mismatch: go=%+v (%v) fari=%+v (%v)", pol, err, wantPol, perr)
	}
	for _, p := range []float64{-0.2, 0.0, 0.404, 0.406, 1.0, 1.7} {
		fp, ferr := hedge.TryAppProbToPercent(p)
		if ferr != nil || probToPercent(p) != fp {
			t.Fatalf("probToPercent(%v) mismatch: go=%d fari=%d err=%v", p, probToPercent(p), fp, ferr)
		}
	}

	// Start complexity parity.
	comp := AssessTaskStartComplexity(TaskStartComplexityInput{
		CostTier:             "standard",
		Purpose:              "Refactor mutex race and SQLite WAL lock",
		AcceptanceCriteria:   "Pass go test -race",
		OwnedPaths:           []string{"internal/swarm/a.go", "internal/swarm/b.go", "internal/cost/c.go"},
		GraphDifficultyPrior: 1,
		DownstreamCount:      2,
	})
	fComp, cerr := cascade.TryAppAssessTaskStartComplexity(cascade.F5StartComplexityIn{
		TierLow:          "standard",
		OwnedCount:       3,
		PkgCount:         2,
		HasConcurrency:   true,
		HasSqlite:        true,
		HasSplit:         true,
		DdpPrior:         1,
		DownstreamCount:  2,
		CutVertexMinDown: int64(DefaultPlanLintCutVertexMinDownstream),
	})
	if cerr != nil || int64(comp.Score) != fComp.Score || comp.EffectiveCostTier != fComp.EffectiveTier || int64(comp.MinRank) != fComp.MinRank || comp.ForceRank3 != fComp.ForceRank3 {
		t.Fatalf("AssessTaskStartComplexity parity mismatch: go=%+v fari=%+v err=%v", comp, fComp, cerr)
	}

	// Telemetry burnedPctInWindow parity with jump resets & multi-window >1024 samples fallback/chunking.
	baseTime := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	samples := make([]quotaSample, 1200)
	for i := range samples {
		samples[i] = quotaSample{
			Ts:     baseTime.Add(time.Duration(i) * time.Second),
			RemPct: 100.0 - float64(i)*0.02,
		}
	}
	burned, cov := burnedPctInWindow(samples, baseTime, baseTime.Add(1500*time.Second))
	if burned <= 0 || cov != 1199*time.Second {
		t.Fatalf("burnedPctInWindow(1200) = (%.4f, %v), want >0 and 1199s", burned, cov)
	}

	// Smoke parity checks for governance, reviewsettle, tapercompact, taskflow, and cascade Step7.
	if opRej, gerr := governance.TryAppEvalV3OpenParams(false, 2, 16, true, false, true, true, 2, 3, false, 0, 0, 3, 2048, 3072, 0, false, true); gerr != nil || opRej.ErrCode != 3 {
		t.Fatalf("TryAppEvalV3OpenParams veto rejection unexpected: %+v err=%v", opRej, gerr)
	}
	op, gerr := governance.TryAppEvalV3OpenParams(false, 2, 16, false, false, true, true, 2, 3, false, 0, 0, 3, 2048, 3072, 0, false, true)
	if gerr != nil || op.ErrCode != 0 || !op.ThresholdEnabled || op.EffThreshold != 2 {
		t.Fatalf("TryAppEvalV3OpenParams unexpected: %+v err=%v", op, gerr)
	}
	sched, serr := governance.TryAppEvalV3OpenSchedule(true, false, false, 3, 2)
	if serr != nil || sched.ConsensusMode != "threshold_paillier_local_split" || sched.VoteBy <= 0 || sched.ResolveBy <= sched.VoteBy {
		t.Fatalf("TryAppEvalV3OpenSchedule unexpected: %+v err=%v", sched, serr)
	}
	bp, rerr := reviewsettle.TryAppEvalReviewBoardPlan(true, true, false, "block_fast", true, false, true, true, true, false, 400, 300)
	if rerr != nil || bp.VerdictLabel != "DISSENTED (block_fast)" || bp.BoardTextCap != 300 || !bp.PostWitnessThread || bp.MentionCoordinator || bp.MentionAssignee {
		t.Fatalf("TryAppEvalReviewBoardPlan(block_fast) unexpected: %+v err=%v", bp, rerr)
	}
	bpApp, rerr2 := reviewsettle.TryAppEvalReviewBoardPlan(false, true, true, "block_fast", false, true, false, true, false, false, 400, 300)
	if rerr2 != nil || bpApp.VerdictLabel != "APPROVED" || !bpApp.MentionCoordinator || !bpApp.MentionAssignee || bpApp.BoardTextCap != 400 {
		t.Fatalf("TryAppEvalReviewBoardPlan(approved) unexpected: %+v err=%v", bpApp, rerr2)
	}
	met, terr := tapercompact.TryAppEvalCompactSessionMetrics(tapercompact.F5CompactMetricsIn{
		LastIn:            80000,
		LastCacheR:        40000,
		ModelCalls:        6,
		StepsSinceCkpt:    5,
		MinCtxForMetering: 10000,
		RotateBoundaryCtx: 120000,
		MinStepsSinceCkpt: 3,
	})
	if terr != nil || !met.Allow || met.LastCtx != 120000 {
		t.Fatalf("TryAppEvalCompactSessionMetrics unexpected: %+v err=%v", met, terr)
	}
	pre, herr := taskflow.TryAppEvalHealerSwapPreconditions(true, true, true, true, false, false, int64(5*time.Minute), int64(2*time.Minute), true, "block_fast", true, 1)
	if herr != nil || pre.ErrCode != 0 || pre.DissentPolicy != "block_fast" {
		t.Fatalf("TryAppEvalHealerSwapPreconditions unexpected: %+v err=%v", pre, herr)
	}
	if ok, oerr := taskflow.TryAppIsSurgeryResolveOutcome("completed"); oerr != nil || ok {
		t.Fatalf("TryAppIsSurgeryResolveOutcome(\"completed\") = (%v, %v), want (false, nil)", ok, oerr)
	}
	if ok, oerr := taskflow.TryAppIsSurgeryResolveOutcome("supersede"); oerr != nil || !ok {
		t.Fatalf("TryAppIsSurgeryResolveOutcome(\"supersede\") = (%v, %v), want (true, nil)", ok, oerr)
	}
	if prof, perr := telemetry.TryAppBaselineProfileForTier("critical", false); perr != nil || prof == "" {
		t.Fatalf("TryAppBaselineProfileForTier(\"critical\") = (%q, %v)", prof, perr)
	}
	s7, s7err := cascade.TryAppEvalStep7Candidates("bucket-a", false, -1, []cascade.F5Step7CandIn{
		{OrigIdx: 0, BucketId: "bucket-a", IsGoogle: true, SameAsPrimBucket: true, Available: true, AllowStep7: true, Score: 10},
		{OrigIdx: 1, BucketId: "bucket-b", IsGoogle: true, Available: true, AllowStep7: true, Score: 5},
	})
	if s7err != nil || s7.ErrCode != 0 || s7.WinnerIdx != 1 || s7.SameBucketSkipped != 1 {
		t.Fatalf("TryAppEvalStep7Candidates = (%+v, %v), want WinnerIdx=1 SameBucketSkipped=1", s7, s7err)
	}
	nominees := make([]hedgeNominee, 260)
	for i := range nominees {
		nominees[i] = hedgeNominee{score: float64(i), order: i, node: hedgeFrontierNode{}}
	}
	if front := rankHedgeFrontier(nominees, 256); len(front) == 0 || len(front) > 256 {
		t.Fatalf("rankHedgeFrontier(260, keep=256) returned len=%d, want 1..256", len(front))
	}
}

func FuzzWave4FariWrappers(f *testing.F) {
	f.Add("critical", 0.5, int64(100), true)
	f.Add("α/β/日本語/MODEL_OPUS_MAX", math.NaN(), int64(-5), false)
	f.Add("bad\xffutf8-\xfe-STANDARD", math.Inf(1), int64(0), true)
	f.Add(strings.Repeat("z", 600), math.Inf(-1), int64(999999), false)

	f.Fuzz(func(t *testing.T, s string, fl float64, n int64, b bool) {
		for _, maxB := range []int{0, 1, 16, 32, 64, 128} {
			c := f5ClampUTF8(s, maxB)
			if len(c) > maxB || !utf8.ValidString(c) {
				t.Fatalf("f5ClampUTF8(%d) invalid: len=%d valid=%v", maxB, len(c), utf8.ValidString(c))
			}
			l := f5LowUTF8(s, maxB)
			if len(l) > maxB || !utf8.ValidString(l) {
				t.Fatalf("f5LowUTF8(%d) invalid: len=%d valid=%v", maxB, len(l), utf8.ValidString(l))
			}
		}
		fin := f5FiniteOrZero(fl)
		if math.IsNaN(fin) || math.IsInf(fin, 0) {
			t.Fatalf("f5FiniteOrZero(%v) returned non-finite %v", fl, fin)
		}

		s32 := f5LowUTF8(s, 32)
		s128 := f5LowUTF8(s, 128)
		s512 := f5LowUTF8(s, 512)

		_, _ = cascade.TryAppResolveExternalAutoIdx(s32, s32)
		_, _ = costprof.TryAppPublicRankRule(s512)
		_, _ = costprof.TryAppLatencyEma(b, fin, fin, 0.3)
		_, _ = hedge.TryAppProbToPercent(fl)
		_ = probToPercent(fl)
		_, _ = tapercompact.TryAppClassifyModelMetering(s128, b, !b, b)
		_, _ = taskflow.TryAppIsSurgeryResolveOutcome(s32)
		_, _ = telemetry.TryAppBaselineProfileForTier(s32, b)
		_, _ = telemetry.TryAppPruneSampleStart([]int64{n, n + 1}, n, 10)
	})
}
