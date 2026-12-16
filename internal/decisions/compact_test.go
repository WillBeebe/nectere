package decisions

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestCompactStore_RoundTripAndMeteringIsolation(t *testing.T) {
	st, err := OpenStore(filepath.Join(t.TempDir(), ShadowDBFileName))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = st.Close() }()

	ctx := context.Background()
	now := time.Now().UTC()
	// 5 WTU control (cost 1.00, 100% gen1) vs 5 WTU treatment (cost 0.70, 100% gen1) -> KEEP.
	for i := range 5 {
		if err := st.RecordCompactTrial(ctx, CompactTrial{
			TrialID:         "wtu-c-" + string(rune('a'+i)),
			ExperimentID:    "context-compact-v1",
			MeteringClass:   MeteringClassWTU,
			Role:            "worker",
			Arm:             "control",
			Mode:            "ab",
			CostEstimateUSD: 1.00,
			CacheReadTokens: 1_000_000,
			PeakCtxTokens:   200_000,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       now,
		}); err != nil {
			t.Fatalf("record control %d: %v", i, err)
		}
		if err := st.RecordCompactTrial(ctx, CompactTrial{
			TrialID:             "wtu-t-" + string(rune('a'+i)),
			ExperimentID:        "context-compact-v1",
			MeteringClass:       MeteringClassWTU,
			Role:                "worker",
			Arm:                 "treatment",
			Mode:                "ab",
			CostEstimateUSD:     0.70,
			CacheReadTokens:     600_000,
			PeakCtxTokens:       110_000,
			AppliedCompactCount: 1,
			Accepted:            true,
			Gen1Accepted:        true,
			CreatedAt:           now,
			Events: []CompactEvalEvent{{
				At:              now,
				TriggerPoint:    "mid_task",
				Action:          CompactActionCompactNow,
				BaselineAction:  CompactActionDeferBoundary,
				Confidence:      0.85,
				CtxBeforeTokens: 180_000,
				Applied:         true,
			}},
		}); err != nil {
			t.Fatalf("record treatment %d: %v", i, err)
		}
	}
	// Separate call-metered shadow trial must stay in its own cohort.
	if err := st.RecordCompactTrial(ctx, CompactTrial{
		TrialID:                   "call-s-1",
		ExperimentID:              "context-compact-v1",
		MeteringClass:             MeteringClassCall,
		Role:                      "worker",
		Arm:                       "control",
		Mode:                      "shadow",
		ShadowCompactCount:        1,
		CounterfactualSavedTokens: -50_000,
		CreatedAt:                 now,
	}); err != nil {
		t.Fatalf("record call trial: %v", err)
	}

	rep, err := ComputeCompactExperimentReport(ctx, st, CompactExperimentFilter{})
	if err != nil {
		t.Fatalf("ComputeCompactExperimentReport: %v", err)
	}
	if !rep.MeteringIsolated || rep.TotalTrials != 11 || len(rep.Cohorts) != 2 {
		t.Fatalf("unexpected report summary: %+v", rep)
	}
	var foundWTU bool
	for _, c := range rep.Cohorts {
		if c.MeteringClass == MeteringClassWTU && c.Mode == "ab" {
			foundWTU = true
			if c.Verdict != VerdictKeep || len(c.Treatments) != 1 || c.Treatments[0].CostSavedPct < 29.0 {
				t.Fatalf("expected WTU KEEP ~30%% saved, got %+v", c)
			}
		}
	}
	if !foundWTU {
		t.Fatalf("missing WTU cohort in %+v", rep.Cohorts)
	}

	rows, err := st.ListCompactTrials(ctx, CompactExperimentFilter{MeteringClass: MeteringClassWTU, Arm: "treatment", Limit: 1})
	if err != nil || len(rows) != 1 || len(rows[0].Events) != 1 || !rows[0].Events[0].Applied {
		t.Fatalf("event JSON round-trip failed: err=%v rows=%+v", err, rows)
	}
}

func TestCompactArmSkipsUnpricedTrials(t *testing.T) {
	stats := summarizeCompactArm("control", []CompactTrial{
		{CostEstimateUSD: 1.25, CacheReadTokens: 20000, Accepted: true, Events: []CompactEvalEvent{{TriggerPoint: "model_switch", Applied: true}}},
		{CostEstimateUSD: 0},
	})
	if stats.N != 2 || stats.CostValidCount != 1 || stats.MeanCostUSD != 1.25 || stats.MeanCacheReadTokens != 20000 ||
		stats.AcceptRatePct != 50 || stats.TotalSwitchCompacts != 1 {
		t.Fatalf("unpriced trials should affect acceptance but never lower cost: %+v", stats)
	}
}
