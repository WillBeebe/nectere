package placement

import (
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestPlacementUTF8ClampRegression(t *testing.T) {
	bad := "ep\xff" + strings.Repeat("é", 80) + "🚀"
	got := clampStr(bad, 128)
	if !utf8.ValidString(got) || len(got) > 128 {
		t.Fatalf("clampStr invalid UTF-8: valid=%v len=%d", utf8.ValidString(got), len(got))
	}
	now := time.Now().UTC()
	_ = ClassifyQuotaWindow("s", "b", QuotaWindowAnchor{ProviderEpochID: bad, Known: true}, QuotaWindowSample{ProviderEpochID: bad, Known: true}, time.Hour, now)
	_ = EvaluateShadowWindowPolicy(ShadowWindowInput{
		Now:            now,
		BaselineModel:  bad,
		BaselineBucket: bad,
		Candidates:     []ShadowCandidate{{ModelEnum: bad, BucketID: bad}},
	})
}

func TestPlacementLongAndMultibyteTierBoundsRegression(t *testing.T) {
	inputs := []string{
		strings.Repeat("x", 40),
		strings.Repeat("x", 65),
		strings.Repeat("x", 128),
		strings.Repeat("x", 200),
		strings.Repeat("é", 40) + "\xff\xfe" + "🚀",
		strings.Repeat("İ", 70),
		"tier\xff" + strings.Repeat("🚀", 35),
	}
	defaultOrder := []int{2, 3, 1, 4}
	cands := []ModelCandidate{{Index: 0, Enum: "M1", Rank: 2, QuotaKnown: true, QuotaPct: 90}}

	for _, s := range inputs {
		// 1) InferTargetTier must not panic on 65..200B or multibyte/invalid UTF-8 CostTier / Requested / Role / QuotaClass.
		if tier := InferTargetTier(TargetTierRequest{
			Requested:  s,
			CostTier:   s,
			Role:       s,
			QuotaClass: s,
		}); tier == "" {
			t.Fatalf("InferTargetTier returned empty tier for len=%d", len(s))
		}

		// 2) AnnealTargetRanks must not panic on 65..200B or multibyte/invalid UTF-8 taskTier / quotaClass.
		ranks, minRank := AnnealTargetRanks(4, s, s, false, true)
		if minRank < 1 || minRank > 4 || len(ranks) == 0 {
			t.Fatalf("AnnealTargetRanks unexpected result for len=%d: ranks=%v minRank=%d", len(s), ranks, minRank)
		}

		// 3) TierRankOrder and SelectForTier must not panic on 33..200B unrecognized tiers (must use default [2,3,1,4]).
		order := TierRankOrder(s)
		if !slices.Equal(order, defaultOrder) {
			t.Fatalf("TierRankOrder(len=%d) = %v, want %v", len(s), order, defaultOrder)
		}
		if picked, ok := SelectForTier(cands, s, nil); !ok || picked.Enum != "M1" {
			t.Fatalf("SelectForTier(len=%d) failed: ok=%v picked=%+v", len(s), ok, picked)
		}

		// 4) Additional placement entry points with long/multibyte/invalid UTF-8 strings.
		_ = NormalizeCostTier(s)
		_, _ = ParseAutoRequest(s, s, true)
		_ = SelectSpilloverFamily(SpilloverFamilyInput{CurrentFamily: s, PreferredFamily: s})
		_, _ = EvaluateStickiness(StickinessInput{Operator: s, CurHasBucket: true, CurQuotaKnown: true, CurQuotaPct: 80, CandFound: true})
		_ = EvaluateE1FlashNextRelief(E1ReliefInput{
			Config:           Phase2WindowPolicyConfig{Mode: s},
			Arm:              s,
			DeclaredCostTier: s,
			StartV2Profile:   s,
		})
	}
}
