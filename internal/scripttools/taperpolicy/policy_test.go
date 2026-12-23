package taperpolicy

import "testing"

func TestClassifyModelRankAndFariPolicies(t *testing.T) {
	idx := LoadProfileIndex("")
	if got := ClassifyModelRank("flash-lite", idx).Rank; got != 1 {
		t.Fatalf("flash-lite rank = %d, want 1", got)
	}
	if got := ClassifyModelRank("flash", idx).Rank; got != 2 {
		t.Fatalf("flash rank = %d, want 2", got)
	}
	if got := ClassifyModelRank("pro", idx).Rank; got != 3 {
		t.Fatalf("pro rank = %d, want 3", got)
	}
	if got := ClassifyModelRank("opus", idx).Rank; got != 4 {
		t.Fatalf("opus rank = %d, want 4", got)
	}

	if !IsModelTierGroup("next") || !IsModelTierGroup("flash-lite") || IsModelTierGroup("pro") {
		t.Fatal("unexpected IsModelTierGroup classification")
	}

	tune, err := PromotionVerdict(PromotionVerdictInput{
		ArmComplete:    true,
		Gen1WithinKeep: true,
		CostSavedOk:    false,
	})
	if err != nil || tune.Value != "TUNE" {
		t.Fatalf("expected TUNE, got %+v err=%v", tune, err)
	}
}
