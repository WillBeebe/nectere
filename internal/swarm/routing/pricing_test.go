package routing_test

import (
	"math"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

func almostEq(a, b, tol float64) bool {
	return math.Abs(a-b) <= tol
}

func TestPriceRatesForRank(t *testing.T) {
	cases := []struct {
		rank int
		want routing.PriceRates
	}{
		{1, routing.PriceRates{InputPerM: 0.10, CacheReadPerM: 0.01, CacheWritePerM: 0.125, OutputPerM: 0.40, PerCallFloor: 0.0001}},
		{2, routing.PriceRates{InputPerM: 0.50, CacheReadPerM: 0.05, CacheWritePerM: 0.625, OutputPerM: 2.50, PerCallFloor: 0.0003}},
		{3, routing.PriceRates{InputPerM: 3.0, CacheReadPerM: 0.30, CacheWritePerM: 3.75, OutputPerM: 12.0, PerCallFloor: 0.001}},
		{4, routing.PriceRates{InputPerM: 10.0, CacheReadPerM: 1.0, CacheWritePerM: 12.5, OutputPerM: 30.0, PerCallFloor: 0.002}},
		{0, routing.PriceRatesForRank(3)},
		{-1, routing.PriceRatesForRank(3)},
		{5, routing.PriceRatesForRank(3)},
	}
	for _, tc := range cases {
		got := routing.PriceRatesForRank(tc.rank)
		if !almostEq(got.InputPerM, tc.want.InputPerM, 1e-12) ||
			!almostEq(got.CacheReadPerM, tc.want.CacheReadPerM, 1e-12) ||
			!almostEq(got.CacheWritePerM, tc.want.CacheWritePerM, 1e-12) ||
			!almostEq(got.OutputPerM, tc.want.OutputPerM, 1e-12) ||
			!almostEq(got.PerCallFloor, tc.want.PerCallFloor, 1e-12) {
			t.Errorf("PriceRatesForRank(%d) = %+v, want %+v", tc.rank, got, tc.want)
		}
		if !almostEq(got.CacheWritePerM, 1.25*got.InputPerM, 1e-12) {
			t.Errorf("PriceRatesForRank(%d) CacheWritePerM=%v != 1.25*InputPerM=%v", tc.rank, got.CacheWritePerM, 1.25*got.InputPerM)
		}
	}
}

func TestCheckpointPricingRank(t *testing.T) {
	cases := []struct {
		name string
		in   routing.CheckpointPricingInput
		want int
	}{
		{
			name: "model_tier always uses fallback rank",
			in: routing.CheckpointPricingInput{
				Category: routing.CategoryModelTier, Checkpoint: "opus",
				BucketRoles: []string{"3p_reserve"}, BaseRank: 4, FallbackRank: 2,
			},
			want: 2,
		},
		{
			name: "next-tier checkpoint group uses fallback rank",
			in:   routing.CheckpointPricingInput{Checkpoint: "next-tier", BaseRank: 3, FallbackRank: 4},
			want: 4,
		},
		{
			name: "next bucket role without secondary uses fallback when category omitted",
			in: routing.CheckpointPricingInput{
				Checkpoint: "pro", Model: "pro-max", BucketRoles: []string{"next"}, FallbackRank: 4,
			},
			want: 4,
		},
		{
			name: "explicit BaseRank wins and clamps at 4",
			in:   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "custom", BaseRank: 3, FallbackRank: 1},
			want: 3,
		},
		{
			name: "explicit BaseRank > 4 clamps to 4",
			in:   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "custom", BaseRank: 7, FallbackRank: 1},
			want: 4,
		},
		{
			name: "opus-low stays rank 4 in thinking_effort",
			in:   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "opus", Model: "opus-low", FallbackRank: 2},
			want: 4,
		},
		{
			name: "opus detected from model when checkpoint empty",
			in:   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Model: "MODEL_SYNTH_OPUS_LOW", FallbackRank: 2},
			want: 4,
		},
		{
			name: "opus versioned checkpoint",
			in:   routing.CheckpointPricingInput{Checkpoint: "claude-opus-4-6", FallbackRank: 2},
			want: 4,
		},
		{
			name: "sonnet stays rank 3 even inside 3p_reserve bucket",
			in:   routing.CheckpointPricingInput{Checkpoint: "sonnet", BucketRoles: []string{"3p_reserve"}, Family: "anthropic", BucketUnit: "WTU", FallbackRank: 3},
			want: 3,
		},
		{
			name: "haiku stays rank 2",
			in:   routing.CheckpointPricingInput{Checkpoint: "claude-haiku", FallbackRank: 2},
			want: 2,
		},
		{
			name: "flash-lite beats flash",
			in:   routing.CheckpointPricingInput{Checkpoint: "flash-lite", Model: "flash-lite-high", FallbackRank: 2},
			want: 1,
		},
		{
			name: "flash checkpoint is rank 2",
			in:   routing.CheckpointPricingInput{Checkpoint: "flash", FallbackRank: 3},
			want: 2,
		},
		{
			name: "pro thinking_effort rungs stay rank 3",
			in:   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "pro", Model: "pro-max", FallbackRank: 4},
			want: 3,
		},
		{
			name: "pro-max outside thinking_effort is rank 4",
			in:   routing.CheckpointPricingInput{Checkpoint: "pro", Model: "pro-max", FallbackRank: 3},
			want: 4,
		},
		{
			name: "codex is rank 3",
			in:   routing.CheckpointPricingInput{Checkpoint: "codex", FallbackRank: 2},
			want: 3,
		},
		{
			name: "flash_trust secondary thinking ladder xhigh collapses to rank 2",
			in: routing.CheckpointPricingInput{
				Category: routing.CategoryThinkingEffort, Checkpoint: "alpha", Model: "MODEL_SYNTH_ALPHA_XHIGH",
				BucketRoles: []string{"flash_trust, secondary"}, Family: "google", BucketUnit: "calls", FallbackRank: 4,
			},
			want: 2,
		},
		{
			name: "secondary wtu_offload thinking ladder low/xhigh collapse to rank 3",
			in: routing.CheckpointPricingInput{
				Category: routing.CategoryThinkingEffort, Checkpoint: "beta", Model: "MODEL_SYNTH_BETA_LOW",
				BucketRoles: []string{"secondary", "wtu_offload"}, Family: "google", BucketUnit: "WTU", FallbackRank: 2,
			},
			want: 3,
		},
		{
			name: "3p_reserve thinking ladder low collapses to rank 4",
			in: routing.CheckpointPricingInput{
				Category: routing.CategoryThinkingEffort, Checkpoint: "peer-v2", Model: "MODEL_SYNTH_PEER2_LOW",
				BucketRoles: []string{"3p_reserve"}, Family: "anthropic", BucketUnit: "WTU", FallbackRank: 2,
			},
			want: 4,
		},
		{
			name: "lite bucket role collapses to rank 1",
			in:   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "zeta", BucketRoles: []string{"lite"}, FallbackRank: 3},
			want: 1,
		},
		{
			name: "google WTU fallback without roles is rank 3",
			in:   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "zeta", Family: "google", BucketUnit: "WTU", FallbackRank: 4},
			want: 3,
		},
		{
			name: "anthropic WTU fallback without roles is rank 4",
			in:   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "zeta", Family: "anthropic", BucketUnit: "WTU", FallbackRank: 2},
			want: 4,
		},
		{
			name: "whole-token match avoids substring false positives",
			in:   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "other", Model: "octopus-profile-flashlight-elite", FallbackRank: 1},
			want: 1,
		},
		{
			name: "unrecognized checkpoint falls back and normalizes out-of-range rank",
			in:   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "unknown", FallbackRank: 0},
			want: 3,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := routing.CheckpointPricingRank(tc.in); got != tc.want {
				t.Fatalf("CheckpointPricingRank() = %d, want %d (in=%+v)", got, tc.want, tc.in)
			}
		})
	}
}

func TestBillableOutputTokensAndModelSegmentCost(t *testing.T) {
	if got := routing.BillableOutputTokens(1000, 700, false); got != 1700 {
		t.Fatalf("disjoint billableOut = %d, want 1700", got)
	}
	if got := routing.BillableOutputTokens(1000, 700, true); got != 1000 {
		t.Fatalf("included billableOut = %d, want 1000", got)
	}
	if got := routing.BillableOutputTokens(600, 700, true); got != 700 {
		t.Fatalf("included lagged-out billableOut = %d, want 700", got)
	}
	if got := routing.BillableOutputTokens(-50, 300, true); got != 300 {
		t.Fatalf("negative out billableOut = %d, want 300", got)
	}

	// Same checkpoint across low (rank 2) and xhigh (rank 4) MUST bill identically.
	alphaLow := routing.EstimateModelSegmentCostUSD(routing.SegmentCostInput{
		Pricing: routing.CheckpointPricingInput{
			Category: routing.CategoryThinkingEffort, Checkpoint: "alpha",
			BucketRoles: []string{"flash_trust", "secondary"}, FallbackRank: 2,
		},
		InputTokens: 1_000_000, CacheReadTokens: 1_000_000, OutputTokens: 1_000_000, ThinkingTokens: 600_000,
		Calls: 1, ThinkIncludedInOutput: true,
	})
	alphaXHigh := routing.EstimateModelSegmentCostUSD(routing.SegmentCostInput{
		Pricing: routing.CheckpointPricingInput{
			Category: routing.CategoryThinkingEffort, Checkpoint: "alpha",
			BucketRoles: []string{"flash_trust", "secondary"}, FallbackRank: 4,
		},
		InputTokens: 1_000_000, CacheReadTokens: 1_000_000, OutputTokens: 1_000_000, ThinkingTokens: 600_000,
		Calls: 1, ThinkIncludedInOutput: true,
	})
	// Rank 2: 0.50 + 0.05 + 2.50 = 3.05 (thinking NOT double-counted).
	if !almostEq(alphaLow, 3.05, 1e-9) || !almostEq(alphaXHigh, 3.05, 1e-9) {
		t.Fatalf("same-checkpoint alpha cost mismatch: low=%v xhigh=%v want 3.05", alphaLow, alphaXHigh)
	}

	// Disjoint thinking tokens add to output.
	alphaDisjoint := routing.EstimateModelSegmentCostUSD(routing.SegmentCostInput{
		Pricing: routing.CheckpointPricingInput{
			Category: routing.CategoryThinkingEffort, Checkpoint: "alpha",
			BucketRoles: []string{"flash_trust", "secondary"}, FallbackRank: 4,
		},
		OutputTokens: 1_000_000, ThinkingTokens: 600_000, ThinkIncludedInOutput: false,
	})
	if !almostEq(alphaDisjoint, 4.0, 1e-9) {
		t.Fatalf("disjoint alpha cost = %v, want 4.0", alphaDisjoint)
	}

	// Zero-token floor uses resolved checkpoint rank (opus-low -> rank 4 floor 0.002/call).
	floor := routing.EstimateModelSegmentCostUSD(routing.SegmentCostInput{
		Pricing: routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "opus", FallbackRank: 2},
		Calls:   3,
	})
	if !almostEq(floor, 0.006, 1e-9) {
		t.Fatalf("opus-low floor = %v, want 0.006", floor)
	}

	// ComputeModelUsageDelta respects checkpoint rank for both pricing and heavy/light call counts.
	prev := routing.TokenUsage{InputTokens: 1000, OutputTokens: 500, ThinkingTokens: 300, ModelCalls: 1}
	cur := routing.TokenUsage{InputTokens: 1_001_000, OutputTokens: 1_000_500, ThinkingTokens: 800_300, ModelCalls: 3}
	delta := routing.ComputeModelUsageDelta(prev, cur, routing.CheckpointPricingInput{
		Category: routing.CategoryThinkingEffort, Checkpoint: "alpha",
		BucketRoles: []string{"flash_trust", "secondary"}, FallbackRank: 4,
	}, false, true)
	if !delta.HasDelta || delta.PricingRank != 2 || delta.BillableOutputTokens != 1_000_000 || delta.HeavyCalls != 0 || delta.LightCalls != 2 {
		t.Fatalf("unexpected ComputeModelUsageDelta: %+v", delta)
	}
	if !almostEq(delta.CostUSD, 3.0, 1e-9) {
		t.Fatalf("ComputeModelUsageDelta CostUSD = %v, want 3.0", delta.CostUSD)
	}

	// Remote aggregate-only remains 0 USD.
	rem := routing.ComputeModelUsageDelta(
		routing.TokenUsage{}, routing.TokenUsage{InputTokens: 50_000, ModelCalls: 1},
		routing.CheckpointPricingInput{Checkpoint: "opus", FallbackRank: 4}, true, true,
	)
	if !rem.AggregateOnlyRemote || rem.CostUSD != 0 {
		t.Fatalf("expected remote aggregate-only cost 0, got %+v", rem)
	}
}

func TestEvaluateTaperCacheBreakEven(t *testing.T) {
	// 1. Cold, preserved, and zero-context all yield CacheBustUSD == 0 and CacheBustTokens == 0.
	for _, tc := range []struct {
		name string
		in   routing.CacheBreakEvenInput
	}{
		{"cold", routing.CacheBreakEvenInput{FromRank: 4, ToRank: 3, ContextTokens: 100_000, ExpectedRemainingCalls: 1, CacheCold: true}},
		{"preserved", routing.CacheBreakEvenInput{FromRank: 4, ToRank: 4, ContextTokens: 100_000, ExpectedSavedThinkingTokens: 1000, CachePreserved: true}},
		{"zero_ctx", routing.CacheBreakEvenInput{FromRank: 4, ToRank: 2, ContextTokens: 0, ExpectedRemainingCalls: 2, ExpectedOutputPerCall: 1000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := routing.EvaluateTaperCacheBreakEven(tc.in)
			if got.CacheBustUSD != 0 || got.CacheBustTokens != 0 || !got.Allow {
				t.Fatalf("got %+v, want CacheBustUSD=0 CacheBustTokens=0 Allow=true", got)
			}
		})
	}

	// 2. Warm rank 4 -> rank 3: bust = 100k * (3.0 - 1.0) / 1e6 = 0.20, required (1.1x) = 0.22.
	// With 1 remaining call, warmPrefixCalls=0 -> savings=0 -> blocked.
	r4to3Short := routing.EvaluateTaperCacheBreakEven(routing.CacheBreakEvenInput{
		FromRank: 4, ToRank: 3, ContextTokens: 100_000, ExpectedRemainingCalls: 1,
	})
	if !almostEq(r4to3Short.CacheBustUSD, 0.20, 1e-9) || !almostEq(r4to3Short.RequiredSavingsUSD, 0.22, 1e-9) ||
		r4to3Short.CacheBustTokens != 100_000 || r4to3Short.Allow || !r4to3Short.BlockedByCacheBust {
		t.Fatalf("r4to3Short = %+v", r4to3Short)
	}

	// With 5 remaining calls, 4 warm calls save 4 * 100k * (1.0 - 0.30) / 1e6 = 0.28 > 0.22 -> allowed.
	r4to3Long := routing.EvaluateTaperCacheBreakEven(routing.CacheBreakEvenInput{
		FromRank: 4, ToRank: 3, ContextTokens: 100_000, ExpectedRemainingCalls: 5,
	})
	if !almostEq(r4to3Long.ExpectedSavingsUSD, 0.28, 1e-9) || !almostEq(r4to3Long.NetSavingsUSD, 0.08, 1e-9) ||
		!r4to3Long.Allow || r4to3Long.BlockedByCacheBust {
		t.Fatalf("r4to3Long = %+v", r4to3Long)
	}

	// 3. Same-checkpoint thinking_effort (opus high -> low): both resolve to rank 4.
	// Bust = 10k * (10.0 - 1.0) / 1e6 = 0.09, required (1.1x) = 0.099.
	// 3,300 saved thinking tokens * $30/M = $0.099 -> strictly-greater check blocks exact equality!
	opusTie := routing.EvaluateTaperCacheBreakEven(routing.CacheBreakEvenInput{
		FromPricing:                 routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "opus", FallbackRank: 4},
		ToPricing:                   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "opus", FallbackRank: 2},
		ContextTokens:               10_000,
		ExpectedRemainingCalls:      5,
		ExpectedSavedThinkingTokens: 3_300,
	})
	if opusTie.FromRank != 4 || opusTie.ToRank != 4 || !almostEq(opusTie.CacheBustUSD, 0.09, 1e-9) ||
		!almostEq(opusTie.ExpectedSavingsUSD, 0.099, 1e-9) || opusTie.Allow || !opusTie.BlockedByCacheBust {
		t.Fatalf("opusTie = %+v", opusTie)
	}

	// Lowering margin to 1.0 lets 0.099 > 0.09 pass.
	opusMargin1 := routing.EvaluateTaperCacheBreakEven(routing.CacheBreakEvenInput{
		FromPricing:                 routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "opus", FallbackRank: 4},
		ToPricing:                   routing.CheckpointPricingInput{Category: routing.CategoryThinkingEffort, Checkpoint: "opus", FallbackRank: 2},
		ContextTokens:               10_000,
		ExpectedSavedThinkingTokens: 3_300,
		Margin:                      1.0,
	})
	if !opusMargin1.Allow || opusMargin1.Margin != 1.0 {
		t.Fatalf("opusMargin1 = %+v", opusMargin1)
	}

	// 4. Negative raw bust (rank 4 cache=1.0 -> rank 2 in=0.50): bust USD clamped to 0, immediate gain credited.
	r4to2 := routing.EvaluateTaperCacheBreakEven(routing.CacheBreakEvenInput{
		FromRank: 4, ToRank: 2, ContextTokens: 100_000, ExpectedRemainingCalls: 1,
	})
	if r4to2.CacheBustUSD != 0 || r4to2.CacheBustTokens != 100_000 || !almostEq(r4to2.ExpectedSavingsUSD, 0.05, 1e-9) || !r4to2.Allow {
		t.Fatalf("r4to2 = %+v", r4to2)
	}

	// 5. Output rate diff + saved tokens do NOT double-count.
	// Rank 4 (out=30) -> Rank 2 (out=2.5), baseOut=100k, saved=40k -> targetOut=60k.
	// Exact: 100k*30 - 60k*2.5 = 3.0 - 0.15 = 2.85.
	noDouble := routing.EvaluateTaperCacheBreakEven(routing.CacheBreakEvenInput{
		FromRank: 4, ToRank: 2, ContextTokens: 0, ExpectedRemainingCalls: 2,
		ExpectedOutputPerCall: 50_000, ExpectedSavedOutputTokens: 10_000, ExpectedSavedThinkingTokens: 30_000,
	})
	if !almostEq(noDouble.ExpectedSavingsUSD, 2.85, 1e-9) {
		t.Fatalf("noDouble ExpectedSavingsUSD = %v, want 2.85", noDouble.ExpectedSavingsUSD)
	}

	// 6. Escalation is NEVER blocked even when bust is huge and savings are negative.
	esc := routing.EvaluateTaperCacheBreakEven(routing.CacheBreakEvenInput{
		FromRank: 2, ToRank: 4, ContextTokens: 200_000, ExpectedRemainingCalls: 10,
		ExpectedOutputPerCall: 5_000, IsEscalation: true, Margin: math.NaN(),
	})
	// Bust = 200k * (10.0 - 0.05) / 1e6 = 1.99; NaN margin defaults to 1.1.
	if !esc.Allow || esc.BlockedByCacheBust || !almostEq(esc.CacheBustUSD, 1.99, 1e-9) ||
		esc.CacheBustTokens != 200_000 || !almostEq(esc.Margin, routing.DefaultCacheBreakEvenMargin, 1e-9) || esc.ExpectedSavingsUSD >= 0 {
		t.Fatalf("esc = %+v", esc)
	}

	// 7. Zero bust + zero expected savings is rejected without claiming BlockedByCacheBust.
	zero := routing.EvaluateTaperCacheBreakEven(routing.CacheBreakEvenInput{FromRank: 3, ToRank: 3})
	if zero.Allow || zero.BlockedByCacheBust {
		t.Fatalf("zero = %+v", zero)
	}
}

func TestRoutingStructs_PointerBeforeScalarLayout(t *testing.T) {
	var containsPtr func(reflect.Type) bool
	containsPtr = func(rt reflect.Type) bool {
		switch rt.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
			return true
		case reflect.Array:
			return rt.Len() > 0 && containsPtr(rt.Elem())
		case reflect.Struct:
			for i := 0; i < rt.NumField(); i++ {
				if containsPtr(rt.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}
	for _, typ := range []reflect.Type{
		reflect.TypeOf(routing.PriceRates{}),
		reflect.TypeOf(routing.CheckpointPricingInput{}),
		reflect.TypeOf(routing.SegmentCostInput{}),
		reflect.TypeOf(routing.CacheBreakEvenInput{}),
		reflect.TypeOf(routing.CacheBreakEvenResult{}),
		reflect.TypeOf(routing.TokenUsage{}),
		reflect.TypeOf(routing.UsageDelta{}),
		reflect.TypeOf(routing.DecisionOutcome{}),
		reflect.TypeOf(routing.StartOutcomeInput{}),
		reflect.TypeOf(routing.MidTaperOutcomeInput{}),
	} {
		seenScalar := false
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			if !containsPtr(f.Type) {
				seenScalar = true
			} else if seenScalar {
				t.Fatalf("struct %s has pointer-containing field %s (%s) after scalar field", typ.Name(), f.Name, f.Type)
			}
		}
	}
}
