package replay

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
)

func TestCogitamusFallbackAdversarialSuite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	res := RunCogitamusFallbackAdversarialSuite(ctx)
	if !res.Passed {
		t.Fatalf("RunCogitamusFallbackAdversarialSuite failed: %s", res.Error)
	}
	if res.Counts["healthy_tiers_verified"] != 3 {
		t.Fatalf("expected 3 healthy tiers verified, got %v", res.Counts)
	}
	if res.Counts["production_2ms_default_verified"] != 1 || res.Counts["pre_entry_deadline_reproduced"] != 1 {
		t.Fatalf("expected production 2ms default and pre-entry deadline checks, got %v", res.Counts)
	}
	if res.Counts["deadline_fallback_cases_passed"] != 3 {
		t.Fatalf("expected 3 deadline fallback cases, got %v", res.Counts)
	}
	if res.Counts["non_timeout_fallback_cases_passed"] != 6 {
		t.Fatalf("expected 6 non-timeout fallback cases, got %v", res.Counts)
	}
	if res.Counts["visibility_boundary_and_recovery_checks"] != 3 {
		t.Fatalf("expected 3 visibility boundary & recovery checks, got %v", res.Counts)
	}
	t.Logf("[PASS] %s: %s | counts=%v", res.Name, res.Details, res.Counts)
}

func TestClassifyScaleFallbackStrictness(t *testing.T) {
	cases := []struct {
		name        string
		obs         observedInferenceCall
		wantTimeout bool
		wantPre     bool
	}{
		{
			name:        "model_not_invoked_never_masked",
			obs:         observedInferenceCall{invoked: false},
			wantTimeout: false,
		},
		{
			name: "panic_never_masked_even_if_slow",
			obs: observedInferenceCall{
				invoked: true, panicked: true, panicVal: "boom",
				hasDeadline: true, deadlineRem1: -5 * time.Millisecond, inferDur: 7 * time.Millisecond,
			},
			wantTimeout: false,
		},
		{
			name: "model_error_never_masked_even_after_deadline",
			obs: observedInferenceCall{
				invoked: true, callErr: errors.New("corrupt weights"),
				hasDeadline: true, deadlineRem1: -1 * time.Millisecond, inferDur: 3 * time.Millisecond,
			},
			wantTimeout: false,
		},
		{
			name: "nan_advice_never_masked_even_if_slow",
			obs: observedInferenceCall{
				invoked: true, advice: collective.InferenceAdvice{Confidence: math.NaN()},
				hasDeadline: true, deadlineRem1: -1 * time.Millisecond, inferDur: 3 * time.Millisecond,
			},
			wantTimeout: false,
		},
		{
			name: "low_confidence_never_masked_even_if_slow",
			obs: observedInferenceCall{
				invoked: true, advice: collective.InferenceAdvice{Confidence: 0.25},
				hasDeadline: true, deadlineRem1: -1 * time.Millisecond, inferDur: 3 * time.Millisecond,
			},
			wantTimeout: false,
		},
		{
			name: "unexplained_fallback_with_positive_headroom_never_masked",
			obs: observedInferenceCall{
				invoked: true, advice: collective.InferenceAdvice{Confidence: 0.83},
				hasDeadline: true, deadlineRem0: 1900 * time.Microsecond, deadlineRem1: 1850 * time.Microsecond,
				inferDur: 50 * time.Microsecond,
			},
			wantTimeout: false,
		},
		{
			name: "pre_entry_deadline_exceeded_tier5_signature",
			obs: observedInferenceCall{
				invoked: true, entryErr: context.DeadlineExceeded, exitErr: context.DeadlineExceeded,
				hasDeadline: true, deadlineRem0: -12 * time.Microsecond, deadlineRem1: -13 * time.Microsecond,
				inferDur: 3500 * time.Nanosecond, callErr: context.DeadlineExceeded,
			},
			wantTimeout: true,
			wantPre:     true,
		},
		{
			name: "pre_entry_negative_rem_valid_advice_discarded_signature",
			obs: observedInferenceCall{
				invoked: true, entryErr: nil, exitErr: context.DeadlineExceeded,
				hasDeadline: true, deadlineRem0: -1941 * time.Microsecond, deadlineRem1: -4831 * time.Microsecond,
				inferDur: 2886 * time.Microsecond, callErr: nil,
				advice: collective.InferenceAdvice{Confidence: 0.832},
			},
			wantTimeout: true,
			wantPre:     true,
		},
		{
			name: "mid_call_preemption_deadline_exceeded_signature",
			obs: observedInferenceCall{
				invoked: true, entryErr: nil, exitErr: context.DeadlineExceeded,
				hasDeadline: true, deadlineRem0: 1793 * time.Microsecond, deadlineRem1: -1114 * time.Microsecond,
				inferDur: 2907 * time.Microsecond, callErr: context.DeadlineExceeded,
			},
			wantTimeout: true,
			wantPre:     false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isTimeout, isPre, cause := classifyScaleFallback(tc.obs, productionDefaultInferenceTimeout, defaultCogitamusMinConfidence)
			if isTimeout != tc.wantTimeout || isPre != tc.wantPre {
				t.Fatalf("classifyScaleFallback: got (isTimeout=%t, preEntry=%t, cause=%q), want (%t, %t)",
					isTimeout, isPre, cause, tc.wantTimeout, tc.wantPre)
			}
		})
	}
}

func TestScaleTierReportSeparatesLearnedFromProductionDefault2ms(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	rep, err := RunScaleTier(ctx, t.TempDir(), 5)
	if err != nil {
		t.Fatalf("RunScaleTier(5): %v", err)
	}
	if rep.LearnedPathConformance.TestOnlyInferenceTimeoutMs != 100 {
		t.Fatalf("expected 100ms test-only conformance timeout, got %+v", rep.LearnedPathConformance)
	}
	if rep.LearnedPathConformance.FallbackCount != 0 ||
		rep.LearnedPathConformance.InferenceSuccessCount != uint64(rep.LearnedPathConformance.Samples) ||
		rep.LearnedPathConformance.MinObservedConfidence < defaultCogitamusMinConfidence {
		t.Fatalf("unexpected learned-path conformance report: %+v", rep.LearnedPathConformance)
	}
	if rep.ProductionDefaultHotPath.ProductionTimeoutMs != 2 ||
		rep.ProductionDefaultHotPath.Samples != 100 ||
		rep.HotPathCogitamus.Samples != 100 ||
		rep.HotPathCogitamus.TargetP95Ms != 5 {
		t.Fatalf("unexpected production-default 2ms metadata: hot=%+v prod=%+v",
			rep.HotPathCogitamus, rep.ProductionDefaultHotPath)
	}
	if rep.ProductionDefaultHotPath.NonTimeoutFallbackCount != 0 {
		t.Fatalf("expected 0 non-timeout fallbacks, got %+v", rep.ProductionDefaultHotPath)
	}
	if rep.ProductionDefaultHotPath.InferenceSuccessCount+rep.ProductionDefaultHotPath.TimeoutFallbackCount != 100 ||
		rep.ProductionDefaultHotPath.InferenceSuccessCount == 0 {
		t.Fatalf("production-default 2ms counts inconsistent: %+v", rep.ProductionDefaultHotPath)
	}
	if rep.FallbackCount != rep.ProductionDefaultHotPath.TimeoutFallbackCount || rep.ExtraProviderCalls != 0 {
		t.Fatalf("top-level fallback/provider counts mismatch: fb=%d prod=%+v extra=%d",
			rep.FallbackCount, rep.ProductionDefaultHotPath, rep.ExtraProviderCalls)
	}
	t.Logf("[TIER5] prod2ms(p50=%.3fms p95=%.3fms p99=%.3fms meets5ms=%t timeout_fb=%d/100[pre=%d mid=%d] non_timeout=%d maxInfer=%.3fms) learned100ms(ok=%d/100 fb=%d minConf=%.4f)",
		rep.HotPathCogitamus.P50Ms, rep.HotPathCogitamus.P95Ms, rep.HotPathCogitamus.P99Ms,
		rep.HotPathCogitamus.MeetsTarget,
		rep.ProductionDefaultHotPath.TimeoutFallbackCount,
		rep.ProductionDefaultHotPath.PreEntryTimeoutCount, rep.ProductionDefaultHotPath.MidCallTimeoutCount,
		rep.ProductionDefaultHotPath.NonTimeoutFallbackCount, rep.ProductionDefaultHotPath.MaxObservedInferMs,
		rep.LearnedPathConformance.InferenceSuccessCount, rep.LearnedPathConformance.FallbackCount,
		rep.LearnedPathConformance.MinObservedConfidence,
	)
}
