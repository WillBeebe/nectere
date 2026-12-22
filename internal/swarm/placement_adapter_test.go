package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

func TestSwarmPlacementPolicyDelegationParity(t *testing.T) {
	if CostTierTrivial != placement.CostTierTrivial ||
		CostTierStandard != placement.CostTierStandard ||
		CostTierComplex != placement.CostTierComplex ||
		CostTierCritical != placement.CostTierCritical ||
		AnnealingModeOff != placement.AnnealingModeOff ||
		AnnealingModeBalanced != placement.AnnealingModeBalanced ||
		AnnealingModeAggressive != placement.AnnealingModeAggressive ||
		DefaultHardQuotaFloorPct != placement.DefaultHardQuotaFloorPct ||
		MinSwitchCooldown != placement.MinSwitchCooldown ||
		MaxHorizontalSwitchesPerLease != placement.MaxHorizontalSwitchesPerLease {
		t.Fatal("swarm exported policy constants diverged from placement")
	}
	for _, raw := range []string{"", "auto", "  SCOUT ", "Med", "HARD", "Frontier", "unknown_x"} {
		if NormalizeCostTier(raw) != placement.NormalizeCostTier(raw) ||
			CostTierRank(raw) != placement.CostTierRank(raw) ||
			CostTierWeight(raw) != placement.CostTierWeight(raw) {
			t.Fatalf("tier delegation mismatch for %q", raw)
		}
	}
	for _, rank := range []int{-2, 0, 1, 2, 3, 4, 9} {
		if CostTierFromRank(rank) != placement.CostTierFromRank(rank) {
			t.Fatalf("CostTierFromRank(%d) diverged from placement", rank)
		}
	}
}

func TestQuotaControllersFenceStaleHostObservations(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	bc := NewBucketQuotaController(32)
	bc.SetClockForTests(func() time.Time { return now })
	fc := NewFamilyQuotaController(32)
	fc.SetClockForTests(func() time.Time { return now })

	oldCat := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: 0.0, synthBucket3P: 0.0})
	newCat := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: 85.0, synthBucket3P: 90.0})

	bOld, fOld := bc.BeginObservation(), fc.BeginObservation()
	bNew, fNew := bc.BeginObservation(), fc.BeginObservation()

	if !bc.UpdateFromModelsSeq(bNew, newCat) || !fc.UpdateFromModelsSeq(fNew, newCat) {
		t.Fatal("newer observations should apply")
	}
	if bc.UpdateFromModelsSeq(bOld, oldCat) || fc.UpdateFromModelsSeq(fOld, oldCat) {
		t.Fatal("stale observations should be rejected")
	}
	if bc.ForgetModelsSnapshotSeq(bOld) {
		t.Fatal("stale forget should be rejected")
	}
	if bc.IsBucketFrozen(synthBucketFlashNext) || fc.IsFrozen("google") || fc.IsFrozen("anthropic") {
		t.Fatal("stale host observation froze healthy controllers")
	}
	if snap := bc.ModelsSnapshot(); len(snap) != len(newCat) {
		t.Fatalf("models snapshot size=%d, want %d", len(snap), len(newCat))
	}

	// Verify nil-receiver safety on newly added sequence methods.
	var nilBC *BucketQuotaController
	var nilFC *FamilyQuotaController
	if nilBC.BeginObservation() != 0 || nilBC.UpdateFromModelsSeq(1, []lsclient.ModelInfo{{ModelEnum: "m"}}) || nilBC.ForgetModelsSnapshotSeq(1) {
		t.Fatal("nil BucketQuotaController should be a safe no-op")
	}
	if nilFC.BeginObservation() != 0 || nilFC.UpdateFromModelsSeq(1, []lsclient.ModelInfo{{ModelEnum: "m"}}) {
		t.Fatal("nil FamilyQuotaController should be a safe no-op")
	}
}
