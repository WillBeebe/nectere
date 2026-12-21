package placement

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestInferTargetTierAndWidthDowngrade(t *testing.T) {
	if got := InferTargetTier(TargetTierRequest{CostTier: "complex", Role: model.RoleWorker, WorkerWidth: 8, AllowWidthDowngrade: true}); got != CostTierStandard {
		t.Fatalf("wide worker complex tier = %q, want standard", got)
	}
	if got := InferTargetTier(TargetTierRequest{CostTier: "complex", Role: model.RoleWorker, WorkerWidth: 8, AllowWidthDowngrade: false}); got != CostTierComplex {
		t.Fatalf("NoWidthDowngrade worker complex tier = %q, want complex", got)
	}
	if got := InferTargetTier(TargetTierRequest{Requested: "auto:critical", Role: model.RoleWorker, WorkerWidth: 8, AllowWidthDowngrade: true}); got != CostTierCritical {
		t.Fatalf("auto:critical = %q, want critical", got)
	}
	if got := InferTargetTier(TargetTierRequest{Requested: "flash-lite", Role: model.RoleWorker}); got != CostTierTrivial {
		t.Fatalf("flash-lite = %q, want trivial", got)
	}
	if got := InferTargetTier(TargetTierRequest{Role: model.RoleCoordinator}); got != CostTierCritical {
		t.Fatalf("coordinator default = %q, want critical", got)
	}
	if got := InferTargetTier(TargetTierRequest{Role: model.RoleVerifier}); got != CostTierComplex {
		t.Fatalf("verifier default = %q, want complex", got)
	}
	if got := InferTargetTier(TargetTierRequest{Role: model.RoleWorker, QuotaClass: model.QuotaClassComplex, WorkerWidth: 6, AllowWidthDowngrade: true}); got != CostTierStandard {
		t.Fatalf("quota-class wide worker = %q, want standard", got)
	}
}

func TestSelectForTierVerticalAndAnneal(t *testing.T) {
	cands := []ModelCandidate{
		{Index: 0, Enum: "m-lite", Rank: 1, Affinity: 50, QuotaKnown: true, QuotaPct: 90},
		{Index: 1, Enum: "m-std-b", Rank: 2, Affinity: 70, QuotaKnown: true, QuotaPct: 80},
		{Index: 2, Enum: "m-std-a", Rank: 2, Affinity: 70, QuotaKnown: true, QuotaPct: 80},
		{Index: 3, Enum: "m-complex-avoid", Rank: 3, Affinity: 90, QuotaKnown: true, QuotaPct: 95, Avoid: true},
		{Index: 4, Enum: "m-complex-alt", Rank: 3, Affinity: 80, QuotaKnown: true, QuotaPct: 70},
		{Index: 5, Enum: "m-crit-deg", Rank: 4, Affinity: 95, QuotaKnown: true, QuotaPct: 90, Degraded: true},
	}

	// Tie-break at equal affinity & quota picks lexicographically smaller enum.
	gotStd, ok := SelectForTier(cands, CostTierStandard, nil)
	if !ok || gotStd.Enum != "m-std-a" {
		t.Fatalf("SelectForTier(standard) = (%+v, %v), want m-std-a", gotStd, ok)
	}
	// Verifier diversity: avoids flagged checkpoint before falling back to it.
	gotComp, ok := SelectForTier(cands, CostTierComplex, nil)
	if !ok || gotComp.Enum != "m-complex-alt" {
		t.Fatalf("SelectForTier(complex) = (%+v, %v), want m-complex-alt", gotComp, ok)
	}
	// Critical spills to non-degraded R3 before picking degraded R4 in pass 3.
	gotCrit, ok := SelectForTier(cands, CostTierCritical, nil)
	if !ok || gotCrit.Enum != "m-complex-alt" {
		t.Fatalf("SelectForTier(critical) = (%+v, %v), want m-complex-alt", gotCrit, ok)
	}

	// Jump-to-ceiling selects non-degraded R3 over degraded R4, then respects degraded fallback flag if only R4 exists.
	gotJump, r, deg, ok := SelectVertical(cands, 2, 4, true, nil)
	if !ok || gotJump.Enum != "m-complex-alt" || r != 3 || deg {
		t.Fatalf("SelectVertical(jump) = (%+v, r=%d, deg=%v, ok=%v), want m-complex-alt r=3", gotJump, r, deg, ok)
	}
	onlyDeg := []ModelCandidate{{Index: 0, Enum: "m-crit-deg", Rank: 4, Degraded: true}}
	gotDeg, r2, deg2, ok2 := SelectVertical(onlyDeg, 2, 4, true, nil)
	if !ok2 || gotDeg.Enum != "m-crit-deg" || r2 != 4 || !deg2 {
		t.Fatalf("SelectVertical(degraded fallback) = (%+v, r=%d, deg=%v, ok=%v)", gotDeg, r2, deg2, ok2)
	}

	// Annealing preserves R2 floor for standard write tasks, unlocks R1 for read-only/trivial.
	if _, _, ok := SelectAnneal(cands, 2, "", model.QuotaClassWorker, false, false, nil); ok {
		t.Fatal("warm non-trivial R2 task must not anneal below R2")
	}
	gotR1, r1, ok := SelectAnneal(cands, 2, "", model.QuotaClassWorker, true, false, nil)
	if !ok || gotR1.Enum != "m-lite" || r1 != 1 {
		t.Fatalf("read-only R2 anneal = (%+v, r=%d, ok=%v), want m-lite", gotR1, r1, ok)
	}
	gotR4to2, r4, ok := SelectAnneal(cands, 4, "", model.QuotaClassWorker, false, false, nil)
	if !ok || gotR4to2.Enum != "m-std-a" || r4 != 2 {
		t.Fatalf("R4 anneal = (%+v, r=%d, ok=%v), want m-std-a", gotR4to2, r4, ok)
	}
}

func TestSelectHighestLiteFallbackSpilloverAndVerifierDiversity(t *testing.T) {
	lites := []LiteCandidate{
		{Index: 0, IsLite: true, FamilyGen: 350, ThinkingScore: 3, QuotaKnown: true, QuotaPct: 90},
		{Index: 1, IsLite: true, IsNextGen: true, FamilyGen: 400, ThinkingScore: 3, QuotaKnown: true, QuotaPct: 5.0}, // at floor -> excluded
		{Index: 2, IsLite: true, IsNextGen: true, FamilyGen: 400, ThinkingScore: 2, QuotaKnown: true, QuotaPct: 40},
		{Index: 3, IsLite: true, IsNextGen: true, FamilyGen: 400, ThinkingScore: 5, QuotaKnown: true, QuotaPct: 20},
	}
	bestLite, ok := SelectHighestLite(lites, 5.0)
	if !ok || bestLite.Index != 3 {
		t.Fatalf("SelectHighestLite = (%+v, %v), want index 3", bestLite, ok)
	}

	primary := []FallbackCandidate{
		{Index: 0, Rank: 3, Avoid: true, QuotaKnown: true, QuotaPct: 95},
		{Index: 1, Rank: 3, QuotaKnown: true, QuotaPct: 60},
		{Index: 2, Rank: 3, QuotaKnown: true, QuotaPct: 4.0, IsWTU: true},
	}
	fb, ok := SelectGoogleFallbackFor3P(primary, nil, 3, 4.0)
	if !ok || fb.Index != 1 {
		t.Fatalf("SelectGoogleFallbackFor3P = (%+v, %v), want index 1", fb, ok)
	}

	if got := SelectSpilloverFamily(SpilloverFamilyInput{
		CurrentFamily: "anthropic",
		IsFrozen:      func(f string) bool { return f == "anthropic" },
	}); got != "google" {
		t.Fatalf("SelectSpilloverFamily(frozen anthropic) = %q, want google", got)
	}
	if got := SelectSpilloverFamily(SpilloverFamilyInput{
		CurrentFamily: "anthropic",
		IsFrozen:      func(f string) bool { return f == "anthropic" || f == "google" },
	}); got != "" {
		t.Fatalf("SelectSpilloverFamily(both frozen) = %q, want empty", got)
	}

	if !PreferTwoToOneAnthropic(3, true, true, 2000, 1000) || PreferTwoToOneAnthropic(2, true, true, 2000, 1000) {
		t.Fatal("PreferTwoToOneAnthropic threshold mismatch")
	}
	// 1:1 alternating diversity vs 2:1 Anthropic ratio
	if VerifierFamilyForSlot(0, 2, false) != "anthropic" || VerifierFamilyForSlot(1, 2, false) != "google" {
		t.Fatal("1:1 verifier slot diversity mismatch")
	}
	if VerifierFamilyForSlot(0, 3, true) != "anthropic" || VerifierFamilyForSlot(1, 3, true) != "anthropic" || VerifierFamilyForSlot(2, 3, true) != "google" {
		t.Fatal("2:1 verifier slot diversity mismatch")
	}
}

func TestCascadeScoreStep7GuardsAndStickiness(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	sNext := ScoreCascadeCandidate(CascadeScoreInput{
		HasBucket: true, QuotaKnown: true, QuotaPct: 80, ResetAt: now.Add(4 * time.Hour), Now: now,
		LeadMarginPct: 2.0, RungIdx: 0, PrimIsNext: true, CandIsNext: true,
	})
	sWTU := ScoreCascadeCandidate(CascadeScoreInput{
		HasBucket: true, IsWTU: true, QuotaKnown: true, QuotaPct: 80, ResetAt: now.Add(4 * time.Hour), Now: now,
		LeadMarginPct: 2.0, RungIdx: 1, PrimIsNext: true, CandIsSecondary: true, WorkerWidth: 8, EstCtxTokens: 128000,
	})
	if sNext <= sWTU {
		t.Fatalf("expected healthy Next score (%v) > wide/large-ctx WTU score (%v)", sNext, sWTU)
	}

	// Guard 1 blocks secondary stealing off healthy Next within lead margin unless expiring rapidly.
	if AllowStep7Candidate(Step7GuardInput{
		PrimIsNext: true, PrimQuotaKnown: true, PrimQuotaPct: 70, PrimResetAt: now.Add(10 * time.Hour),
		CandIsSecondary: true, CandQuotaKnown: true, CandQuotaPct: 71, CandResetAt: now.Add(10 * time.Hour),
		LeadMarginPct: 2.0, SoftFloorPct: 4.0, Now: now,
	}) {
		t.Fatal("Guard 1 should block secondary within lead margin")
	}
	if !AllowStep7Candidate(Step7GuardInput{
		PrimIsNext: true, PrimQuotaKnown: true, PrimQuotaPct: 70, PrimResetAt: now.Add(15 * time.Hour),
		CandIsSecondary: true, CandQuotaKnown: true, CandQuotaPct: 70, CandResetAt: now.Add(2 * time.Hour),
		LeadMarginPct: 2.0, SoftFloorPct: 4.0, Now: now,
	}) {
		t.Fatal("Guard 1 expiring bypass should allow high-burn expiring secondary")
	}
	// Guard 3 blocks NoWidthDowngrade demoting R3/R4 below R3.
	if AllowStep7Candidate(Step7GuardInput{
		PrimRank: 3, CandRank: 2, PrimQuotaKnown: true, PrimQuotaPct: 80,
		SoftFloorPct: 4.0, NoWidthDowngrade: true, Now: now,
	}) {
		t.Fatal("Guard 3 should block R3->R2 demotion under NoWidthDowngrade")
	}

	// Stickiness keeps active warm lease within cooldown, switch cap, or hysteresis delta.
	if keep, _ := EvaluateStickiness(StickinessInput{
		Operator: "score", CurAlias: "flash-next", HorizontalSwitches: MaxHorizontalSwitchesPerLease, Now: now,
	}); !keep {
		t.Fatal("expected stickiness to hold at MaxHorizontalSwitchesPerLease")
	}
	if keep, _ := EvaluateStickiness(StickinessInput{
		Operator: "score", CurAlias: "flash-next", LastSwitchAt: now.Add(-30 * time.Second), Now: now,
	}); !keep {
		t.Fatal("expected stickiness to hold inside MinSwitchCooldown")
	}
	if keep, _ := EvaluateStickiness(StickinessInput{
		Operator: "score", CurAlias: "flash-next", CurFamily: "google", CandFamily: "anthropic",
		CandFound: true, CurBaseScore: 2.0, CandBaseScore: 2.50, Now: now,
	}); !keep {
		t.Fatal("expected cross-family hysteresis (0.25 cache + 0.35 delta = 0.60) to keep current model")
	}
	if keep, _ := EvaluateStickiness(StickinessInput{
		Operator: "wtu_soft_offload", CurAlias: "beta-high", CurFamily: "google", CandFamily: "google",
		CandFound: true, CurBaseScore: 2.0, CandBaseScore: 1.0, Now: now,
	}); keep {
		t.Fatal("expected wtu_soft_offload +2.50 bonus to overcome stickiness")
	}
}
