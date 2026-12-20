package contextelastic

import (
	"math"
	"slices"
	"testing"
)

func TestAccountingGoldenInclusiveExclusiveAndPricing(t *testing.T) {
	ps := goldenPriceSchedule()

	cases := []struct {
		name             string
		in               UsageCounter
		wantUncached     int64
		wantCacheRead    int64
		wantCacheWrite   int64
		wantTotalIn      int64
		wantVisibleOut   int64
		wantThinking     int64
		wantTotalOut     int64
		wantProcessed    int64
		wantCostUSD      float64
		wantFloorApplied bool
		wantSavingsKnown bool
		wantAnomalous    bool
	}{
		{
			name: "inclusive_cache_and_thinking",
			in: UsageCounter{
				ScopeID:               "scope_1",
				SessionIncarnation:    "sess_1",
				Model:                 "model-tier-a",
				Metering:              MeteringToken,
				PromptTokens:          Int64Ptr(10_000), // includes 7000 read + 1000 write
				CacheReadTokens:       Int64Ptr(7_000),
				CacheWriteTokens:      Int64Ptr(1_000),
				CompletionTokens:      Int64Ptr(1_500), // includes 900 thinking
				ThinkingTokens:        Int64Ptr(900),
				CallCount:             Int64Ptr(1),
				TotalsIncludeCached:   BoolPtr(true),
				TotalsIncludeThinking: BoolPtr(true),
			},
			wantUncached:     2_000,
			wantCacheRead:    7_000,
			wantCacheWrite:   1_000,
			wantTotalIn:      10_000,
			wantVisibleOut:   600,
			wantThinking:     900,
			wantTotalOut:     1_500,
			wantProcessed:    11_500,
			wantCostUSD:      (2000*3.0 + 7000*0.30 + 1000*3.75 + 600*15.0 + 900*15.0) / 1_000_000.0,
			wantSavingsKnown: true,
		},
		{
			name: "exclusive_cache_and_thinking",
			in: UsageCounter{
				ScopeID:               "scope_1",
				SessionIncarnation:    "sess_2",
				Model:                 "model-tier-a",
				Metering:              MeteringToken,
				PromptTokens:          Int64Ptr(2_000), // excludes cache
				CacheReadTokens:       Int64Ptr(7_000),
				CacheWriteTokens:      Int64Ptr(1_000),
				CompletionTokens:      Int64Ptr(600), // excludes thinking
				ThinkingTokens:        Int64Ptr(900),
				CallCount:             Int64Ptr(1),
				TotalsIncludeCached:   BoolPtr(false),
				TotalsIncludeThinking: BoolPtr(false),
			},
			wantUncached:     2_000,
			wantCacheRead:    7_000,
			wantCacheWrite:   1_000,
			wantTotalIn:      10_000,
			wantVisibleOut:   600,
			wantThinking:     900,
			wantTotalOut:     1_500,
			wantProcessed:    11_500,
			wantCostUSD:      (2000*3.0 + 7000*0.30 + 1000*3.75 + 600*15.0 + 900*15.0) / 1_000_000.0,
			wantSavingsKnown: true,
		},
		{
			name: "call_floor_pricing_triggers_minimum",
			in: UsageCounter{
				ScopeID:               "scope_1",
				SessionIncarnation:    "sess_3",
				Model:                 "model-floor-b",
				Metering:              MeteringToken,
				PromptTokens:          Int64Ptr(500),
				CacheReadTokens:       Int64Ptr(0),
				CacheWriteTokens:      Int64Ptr(0),
				CompletionTokens:      Int64Ptr(100),
				ThinkingTokens:        Int64Ptr(0),
				CallCount:             Int64Ptr(2),
				TotalsIncludeCached:   BoolPtr(true),
				TotalsIncludeThinking: BoolPtr(true),
			},
			wantUncached:     500,
			wantTotalIn:      500,
			wantVisibleOut:   100,
			wantTotalOut:     100,
			wantProcessed:    600,
			wantCostUSD:      0.02, // 2 calls * $0.01 call floor > $0.0009 token cost
			wantFloorApplied: true,
			wantSavingsKnown: true,
		},
		{
			name: "observed_zero_is_known_not_unknown",
			in: UsageCounter{
				ScopeID:               "scope_1",
				SessionIncarnation:    "sess_4",
				Model:                 "model-tier-a",
				Metering:              MeteringToken,
				PromptTokens:          Int64Ptr(0),
				CacheReadTokens:       Int64Ptr(0),
				CacheWriteTokens:      Int64Ptr(0),
				CompletionTokens:      Int64Ptr(0),
				ThinkingTokens:        Int64Ptr(0),
				CallCount:             Int64Ptr(0),
				TotalsIncludeCached:   BoolPtr(true),
				TotalsIncludeThinking: BoolPtr(true),
			},
			wantSavingsKnown: true,
		},
		{
			name: "missing_inclusion_flag_never_double_counts_or_fabricates_saving",
			in: UsageCounter{
				ScopeID:            "scope_1",
				SessionIncarnation: "sess_5",
				Model:              "model-tier-a",
				Metering:           MeteringToken,
				PromptTokens:       Int64Ptr(5_000),
				CacheReadTokens:    Int64Ptr(3_000),
				CacheWriteTokens:   Int64Ptr(0),
				CompletionTokens:   Int64Ptr(400),
				ThinkingTokens:     Int64Ptr(100),
				CallCount:          Int64Ptr(1),
				// TotalsIncludeCached & TotalsIncludeThinking intentionally nil
			},
			wantCacheRead:    3_000,
			wantTotalIn:      5_000, // did NOT add 5000+3000=8000!
			wantThinking:     100,
			wantTotalOut:     400, // did NOT add 400+100=500!
			wantProcessed:    5_400,
			wantCostUSD:      (3000*0.30 + 100*15.0) / 1_000_000.0,
			wantSavingsKnown: false,
		},
		{
			name: "anomalous_prompt_less_than_cache_fails_closed",
			in: UsageCounter{
				ScopeID:               "scope_1",
				SessionIncarnation:    "sess_6",
				Model:                 "model-tier-a",
				Metering:              MeteringToken,
				PromptTokens:          Int64Ptr(1_000),
				CacheReadTokens:       Int64Ptr(3_000),
				CacheWriteTokens:      Int64Ptr(0),
				CompletionTokens:      Int64Ptr(200),
				ThinkingTokens:        Int64Ptr(0),
				CallCount:             Int64Ptr(1),
				TotalsIncludeCached:   BoolPtr(true),
				TotalsIncludeThinking: BoolPtr(true),
			},
			wantCacheRead:    3_000,
			wantTotalIn:      3_000,
			wantVisibleOut:   200,
			wantTotalOut:     200,
			wantProcessed:    3_200,
			wantAnomalous:    true,
			wantSavingsKnown: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			norm := NewUsageNormalizer(ps)
			got, err := norm.Normalize(tc.in)
			if err != nil {
				t.Fatalf("Normalize error: %v", err)
			}
			if got.UncachedInputTokens != tc.wantUncached ||
				got.CacheReadTokens != tc.wantCacheRead ||
				got.CacheWriteTokens != tc.wantCacheWrite ||
				got.TotalInputTokens != tc.wantTotalIn ||
				got.VisibleOutputTokens != tc.wantVisibleOut ||
				got.ThinkingTokens != tc.wantThinking ||
				got.TotalOutputTokens != tc.wantTotalOut ||
				got.ProcessedTokens != tc.wantProcessed ||
				got.CallFloorApplied != tc.wantFloorApplied ||
				got.Anomalous != tc.wantAnomalous ||
				got.SavingsKnown != tc.wantSavingsKnown {
				t.Fatalf("normalized mismatch:\n got=%+v\nwant uncached=%d cr=%d cw=%d totIn=%d vis=%d thk=%d totOut=%d proc=%d floor=%v anom=%v known=%v",
					got, tc.wantUncached, tc.wantCacheRead, tc.wantCacheWrite, tc.wantTotalIn,
					tc.wantVisibleOut, tc.wantThinking, tc.wantTotalOut, tc.wantProcessed,
					tc.wantFloorApplied, tc.wantAnomalous, tc.wantSavingsKnown)
			}
			if math.Abs(got.EstimatedCostUSD-tc.wantCostUSD) > 1e-12 {
				t.Fatalf("EstimatedCostUSD got %.12f, want %.12f", got.EstimatedCostUSD, tc.wantCostUSD)
			}
		})
	}
}

func TestAccountingCumulativeAndProviderCounterReset(t *testing.T) {
	norm := NewUsageNormalizer(goldenPriceSchedule())

	step1 := UsageCounter{
		ScopeID:               "scope_cum",
		SessionIncarnation:    "sess_a",
		Model:                 "model-tier-a",
		Metering:              MeteringToken,
		IsCumulative:          true,
		PromptTokens:          Int64Ptr(1_000),
		CacheReadTokens:       Int64Ptr(400),
		CacheWriteTokens:      Int64Ptr(0),
		CompletionTokens:      Int64Ptr(200),
		ThinkingTokens:        Int64Ptr(50),
		CallCount:             Int64Ptr(1),
		TotalsIncludeCached:   BoolPtr(true),
		TotalsIncludeThinking: BoolPtr(true),
	}
	step2 := step1
	step2.PromptTokens = Int64Ptr(2_500)
	step2.CacheReadTokens = Int64Ptr(1_600)
	step2.CompletionTokens = Int64Ptr(500)
	step2.ThinkingTokens = Int64Ptr(150)
	step2.CallCount = Int64Ptr(2)

	// Counter reset: provider counters drop back down!
	step3Reset := step1
	step3Reset.PromptTokens = Int64Ptr(700)
	step3Reset.CacheReadTokens = Int64Ptr(200)
	step3Reset.CompletionTokens = Int64Ptr(120)
	step3Reset.ThinkingTokens = Int64Ptr(20)
	step3Reset.CallCount = Int64Ptr(1)

	g1, err := norm.Normalize(step1)
	if err != nil || g1.ResetDetected || g1.TotalInputTokens != 1_000 || g1.TotalOutputTokens != 200 || g1.Calls != 1 {
		t.Fatalf("step1 unexpected: %+v, err=%v", g1, err)
	}
	g2, err := norm.Normalize(step2)
	if err != nil || g2.ResetDetected || g2.TotalInputTokens != 1_500 || g2.CacheReadTokens != 1_200 || g2.UncachedInputTokens != 300 || g2.TotalOutputTokens != 300 || g2.Calls != 1 {
		t.Fatalf("step2 delta unexpected: %+v, err=%v", g2, err)
	}
	g3, err := norm.Normalize(step3Reset)
	if err != nil || !g3.ResetDetected || g3.TotalInputTokens != 700 || g3.UncachedInputTokens != 500 || g3.TotalOutputTokens != 120 || g3.Calls != 1 {
		t.Fatalf("step3 reset recovery unexpected: %+v, err=%v", g3, err)
	}

	agg := AggregateNormalizedUsage([]NormalizedUsage{g1, g2, g3})
	if agg.TotalInputTokens != 3_200 || agg.TotalOutputTokens != 620 || agg.ProcessedTokens != 3_820 || agg.Calls != 3 || !agg.ResetDetected {
		t.Fatalf("tree aggregation mismatch: %+v", agg)
	}
}

func TestAccountingCallMeteredIsolationAndAmplification(t *testing.T) {
	norm := NewUsageNormalizer(goldenPriceSchedule())
	callEv, err := norm.Normalize(UsageCounter{
		ScopeID:               "scope_call",
		SessionIncarnation:    "sess_c",
		Model:                 "model-call-c",
		Metering:              MeteringCall,
		PromptTokens:          Int64Ptr(4_000),
		CacheReadTokens:       Int64Ptr(0),
		CacheWriteTokens:      Int64Ptr(0),
		CompletionTokens:      Int64Ptr(500),
		ThinkingTokens:        Int64Ptr(0),
		CallCount:             Int64Ptr(2),
		TotalsIncludeCached:   BoolPtr(true),
		TotalsIncludeThinking: BoolPtr(true),
	})
	if err != nil {
		t.Fatal(err)
	}
	if callEv.BillableCalls != 2 || callEv.EstimatedCostUSD != 0 || callEv.SavingsKnown || !slices.Contains(callEv.UnknownFields, "pricing") {
		t.Fatalf("call-metered pricing must remain separated from USD without unit fee: %+v", callEv)
	}

	// Missing fields explicitly populate UnknownFields and SavingsKnown=false.
	missing, err := norm.Normalize(UsageCounter{
		ScopeID:            "scope_miss",
		SessionIncarnation: "sess_m",
	})
	if err != nil || missing.SavingsKnown || !slices.Contains(missing.UnknownFields, "prompt_tokens") || !slices.Contains(missing.UnknownFields, "metering_class") {
		t.Fatalf("missing counters must surface unknown fields: %+v, err=%v", missing, err)
	}

	// Amplification ledger separates untracked provider prefixes and deduplicates same block version.
	ledger := NewAmplificationLedger("scope_amp")
	if _, ok := ledger.Ratio(); ok {
		t.Fatal("empty amplification ratio must be undefined")
	}
	if err := ledger.RecordFirstIncluded("blk_1", 1, 1000, 1000); err != nil {
		t.Fatal(err)
	}
	if err := ledger.RecordFirstIncluded("blk_1", 1, 1000, 1500); err != nil { // duplicate version must NOT double-count UniqueFirstIncluded
		t.Fatal(err)
	}
	if err := ledger.RecordRequest(NormalizedUsage{
		TotalInputTokens:      3500,
		UntrackedPrefixTokens: 500,
		ProcessedTokens:       3800,
	}); err != nil {
		t.Fatal(err)
	}
	ratio, ok := ledger.Ratio()
	if !ok || math.Abs(ratio-3.0) > 1e-9 || ledger.UntrackedPrefixSum != 500 || ledger.PeakResidentTokens != 1500 || ledger.CumulativeProcessedSum != 3800 {
		t.Fatalf("amplification mismatch: ratio=%.3f ok=%v ledger=%+v", ratio, ok, ledger)
	}
}

func TestAccountingCumulativePrefixResetAndFromUsageCounters(t *testing.T) {
	norm := NewUsageNormalizer(goldenPriceSchedule())
	u1 := UsageCounter{
		ScopeID:                       "s1",
		SessionIncarnation:            "sess1",
		Model:                         "model-tier-a",
		Metering:                      MeteringToken,
		IsCumulative:                  true,
		PromptTokens:                  Int64Ptr(1000),
		CacheReadTokens:               Int64Ptr(0),
		CacheWriteTokens:              Int64Ptr(0),
		CompletionTokens:              Int64Ptr(100),
		ThinkingTokens:                Int64Ptr(0),
		CallCount:                     Int64Ptr(1),
		TotalsIncludeCached:           BoolPtr(true),
		TotalsIncludeThinking:         BoolPtr(true),
		UntrackedProviderPrefixTokens: Int64Ptr(500),
	}
	u2 := u1
	u2.PromptTokens = Int64Ptr(2000)
	u2.CompletionTokens = Int64Ptr(200)
	u2.CallCount = Int64Ptr(2)
	u2.UntrackedProviderPrefixTokens = Int64Ptr(300) // decreased -> provider counter reset!

	n1, err := norm.Normalize(u1)
	if err != nil || n1.ResetDetected || n1.UntrackedPrefixTokens != 500 {
		t.Fatalf("n1 unexpected: %+v, err=%v", n1, err)
	}
	n2, err := norm.Normalize(u2)
	if err != nil || !n2.ResetDetected || n2.UntrackedPrefixTokens != 300 || n2.TotalInputTokens != 2000 {
		t.Fatalf("n2 must detect reset and avoid negative prefix tokens: %+v, err=%v", n2, err)
	}

	ledger := NewAmplificationLedger("s1")
	if err := ledger.RecordFirstIncluded("blk_a", 1, 1000, 1000); err != nil {
		t.Fatal(err)
	}
	if err := ledger.RecordRequest(n1); err != nil {
		t.Fatal(err)
	}
	if err := ledger.RecordRequest(n2); err != nil {
		t.Fatal(err)
	}
	if ledger.VisibleInputSum > n1.TotalInputTokens+n2.TotalInputTokens || ledger.VisibleInputSum != 2200 || ledger.UntrackedPrefixSum != 800 {
		t.Fatalf("amplification ledger corrupted on prefix reset: %+v", ledger)
	}

	// FromUsageCounters with omitted UncachedInputTokens (0) when TotalsIncludeCached=true
	// must derive uncached = InputTokens - CacheReadTokens without false Anomalous=true.
	adapted := FromUsageCounters(UsageCounters{
		InputTokens:           10000,
		CacheReadTokens:       7000,
		OutputTokens:          500,
		TotalsIncludeCached:   true,
		TotalsIncludeThinking: true,
	}, "s2", "sess2", "model-tier-a", MeteringToken)
	na, err := norm.Normalize(adapted)
	if err != nil || na.Anomalous || na.UncachedInputTokens != 3000 || na.TotalInputTokens != 10000 || !na.SavingsKnown {
		t.Fatalf("FromUsageCounters derived uncached failed: %+v, err=%v", na, err)
	}
}
