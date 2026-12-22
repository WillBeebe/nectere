package placement

import (
	"math"
	"reflect"
	"testing"
	"time"
)

func TestTargetPaceRemainingPct(t *testing.T) {
	approx := func(name string, got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-9 {
			t.Fatalf("%s = %.12f, want %.12f", name, got, want)
		}
	}

	// Full window with 10% slack and 2% floor: 2 + 98*1 - 10 = 90%.
	approx("full_window", TargetPaceRemainingPct(2.0, 20.0, 20.0, 10.0), 90.0)
	// Half window with 10% slack and 2% floor: 2 + 98*0.5 - 10 = 41%.
	approx("half_window", TargetPaceRemainingPct(2.0, 10.0, 20.0, 10.0), 41.0)
	// Near reset clamps to floor (never goes below floorPct).
	approx("near_reset_floor", TargetPaceRemainingPct(15.0, 0.0, 20.0, 10.0), 15.0)
	// Negative hoursLeft clamps to 0.
	approx("negative_hours", TargetPaceRemainingPct(10.0, -3.0, 20.0, 0.0), 10.0)
	// Hours above windowHours clamps to windowHours.
	approx("above_window", TargetPaceRemainingPct(2.0, 35.0, 20.0, 10.0), 90.0)
	// Non-positive windowHours defaults to DefaultUrgencyHorizonHours (20h).
	approx("default_window", TargetPaceRemainingPct(2.0, 10.0, 0.0, 10.0), 41.0)
	// Negative slack treated as 0; NaN inputs fail safely without NaN output.
	approx("negative_slack", TargetPaceRemainingPct(2.0, 10.0, 20.0, -5.0), 51.0)
	approx("nan_safe", TargetPaceRemainingPct(math.NaN(), math.NaN(), math.NaN(), math.NaN()), 0.0)
}

func TestScoreCascadeCandidate_CallBalanceAndLegacyParity(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	t.Run("legacy_parity_when_disabled", func(t *testing.T) {
		base := CascadeScoreInput{
			HasBucket: true, QuotaKnown: true, QuotaPct: 80.0,
			ResetAt: now.Add(10 * time.Hour), Now: now,
			LeadMarginPct: 2.0, RungIdx: 1,
			PrimIsNext: true, PrimIsProNext: true, CandIsNext: true, CandIsFlashNext: true,
		}
		withUnusedBalanceFields := base
		withUnusedBalanceFields.PrimCallsRem = 500
		withUnusedBalanceFields.CandCallsRem = 20000
		withUnusedBalanceFields.PrimQuotaPct = 10.0
		withUnusedBalanceFields.CallBalanceEnabled = false

		if got, want := ScoreCascadeCandidate(withUnusedBalanceFields), ScoreCascadeCandidate(base); got != want {
			t.Fatalf("CallBalanceEnabled=false changed score: got %v, want %v", got, want)
		}
	})

	t.Run("zeroes_penalties_when_prim_below_40_and_cand_above_60", func(t *testing.T) {
		inProToFlash := CascadeScoreInput{
			HasBucket: true, QuotaKnown: true, QuotaPct: 75.0,
			ResetAt: now.Add(10 * time.Hour), Now: now,
			RungIdx: 1, PrimIsNext: true, PrimIsProNext: true,
			CandIsNext: true, CandIsFlashNext: true,
			PrimQuotaPct: 35.0, PrimCallsRem: 1750, CandCallsRem: 15000,
		}
		legacy := ScoreCascadeCandidate(inProToFlash)
		inProToFlash.CallBalanceEnabled = true
		balanced := ScoreCascadeCandidate(inProToFlash)
		if diff := (balanced - legacy) - DefaultProToFlashNextPenalty; math.Abs(diff) > 1e-9 {
			t.Fatalf("expected Pro->Flash penalty (%v) zeroed, diff=%v (legacy=%v balanced=%v)",
				DefaultProToFlashNextPenalty, diff, legacy, balanced)
		}

		inNextToSec := CascadeScoreInput{
			HasBucket: true, QuotaKnown: true, QuotaPct: 75.0,
			ResetAt: now.Add(10 * time.Hour), Now: now,
			LeadMarginPct: 2.0, RungIdx: 1,
			PrimIsNext: true, CandIsSecondary: true,
			PrimQuotaPct: 35.0,
		}
		legacySec := ScoreCascadeCandidate(inNextToSec)
		inNextToSec.CallBalanceEnabled = true
		balancedSec := ScoreCascadeCandidate(inNextToSec)
		if diff := (balancedSec - legacySec) - DefaultNextToSecondaryPenalty; math.Abs(diff) > 1e-9 {
			t.Fatalf("expected Next->Secondary penalty (%v) zeroed, diff=%v", DefaultNextToSecondaryPenalty, diff)
		}
	})

	t.Run("scales_penalties_by_calls_rem_ratio", func(t *testing.T) {
		in := CascadeScoreInput{
			HasBucket: true, QuotaKnown: true, QuotaPct: 55.0,
			ResetAt: now.Add(10 * time.Hour), Now: now,
			RungIdx: 1, PrimIsNext: true, PrimIsProNext: true,
			CandIsNext: true, CandIsFlashNext: true,
			PrimQuotaPct: 50.0, PrimCallsRem: 2500, CandCallsRem: 10000,
		}
		legacy := ScoreCascadeCandidate(in)
		in.CallBalanceEnabled = true
		balanced := ScoreCascadeCandidate(in)
		wantBoost := DefaultProToFlashNextPenalty * (1.0 - 2500.0/10000.0)
		if diff := (balanced - legacy) - wantBoost; math.Abs(diff) > 1e-9 {
			t.Fatalf("expected scaled boost %v, got %v", wantBoost, balanced-legacy)
		}
	})

	t.Run("wtu_and_rung0_unchanged", func(t *testing.T) {
		wtuIn := CascadeScoreInput{
			HasBucket: true, IsWTU: true, QuotaKnown: true, QuotaPct: 80.0,
			ResetAt: now.Add(10 * time.Hour), Now: now,
			RungIdx: 1, PrimIsNext: true, CandIsSecondary: true,
			PrimQuotaPct: 20.0, PrimCallsRem: 100, CandCallsRem: 10000,
		}
		legacy := ScoreCascadeCandidate(wtuIn)
		wtuIn.CallBalanceEnabled = true
		if got := ScoreCascadeCandidate(wtuIn); got != legacy {
			t.Fatalf("IsWTU candidate must not apply call balance: got %v, want %v", got, legacy)
		}

		rung0 := CascadeScoreInput{
			HasBucket: true, QuotaKnown: true, QuotaPct: 80.0,
			ResetAt: now.Add(10 * time.Hour), Now: now,
			RungIdx: 0, PrimQuotaPct: 20.0, PrimCallsRem: 100, CandCallsRem: 10000,
		}
		legacy0 := ScoreCascadeCandidate(rung0)
		rung0.CallBalanceEnabled = true
		if got := ScoreCascadeCandidate(rung0); got != legacy0 {
			t.Fatalf("RungIdx=0 must not change under call balance: got %v, want %v", got, legacy0)
		}
	})
}

func TestCascadeScoreInput_StructLayout(t *testing.T) {
	var hasPtr func(reflect.Type) bool
	hasPtr = func(rt reflect.Type) bool {
		switch rt.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
			return true
		case reflect.Array:
			return rt.Len() > 0 && hasPtr(rt.Elem())
		case reflect.Struct:
			for i := range rt.NumField() {
				if hasPtr(rt.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}

	rt := reflect.TypeOf(CascadeScoreInput{})
	seenScalar := false
	for i := range rt.NumField() {
		f := rt.Field(i)
		if !hasPtr(f.Type) {
			seenScalar = true
		} else if seenScalar {
			t.Fatalf("CascadeScoreInput field %s (%s) contains pointer after scalar field", f.Name, f.Type)
		}
	}
}

func TestPerFamilyHardFloorAndReserveRamp(t *testing.T) {
	if DefaultHardQuotaFloorPct != 2.0 || Default3PHardQuotaFloorPct != 2.0 || DefaultNon3PHardQuotaFloorPct != 0.0 || DefaultSecondaryScoreFloorPct != 0.0 {
		t.Fatalf("unexpected hard floor defaults: hard=%v 3p=%v non3p=%v sec=%v",
			DefaultHardQuotaFloorPct, Default3PHardQuotaFloorPct, DefaultNon3PHardQuotaFloorPct, DefaultSecondaryScoreFloorPct)
	}
	for _, fam := range []string{"anthropic", "claude", "openai", "gpt", "codex", "astra", "sol"} {
		if got := HardQuotaFloorPctForFamily(fam); got != 2.0 {
			t.Fatalf("HardQuotaFloorPctForFamily(%q) = %v, want 2.0", fam, got)
		}
		if got := FamilyQuotaPool(fam); got != "3p" {
			t.Fatalf("FamilyQuotaPool(%q) = %q, want 3p", fam, got)
		}
	}
	for _, fam := range []string{"google", "xai", ""} {
		if got := HardQuotaFloorPctForFamily(fam); got != 0.0 {
			t.Fatalf("HardQuotaFloorPctForFamily(%q) = %v, want 0.0", fam, got)
		}
	}
	envMap := map[string]string{
		Env3PHardFloorPct:     "3.5",
		EnvGeminiHardFloorPct: "1.25",
	}
	lookup := func(k string) string { return envMap[k] }
	if got := HardQuotaFloorPctForFamilyWithLookup("anthropic", lookup); got != 3.5 {
		t.Fatalf("3P env override (anthropic) = %v, want 3.5", got)
	}
	if got := HardQuotaFloorPctForFamilyWithLookup("openai", lookup); got != 3.5 {
		t.Fatalf("3P env override (openai) = %v, want 3.5", got)
	}
	if got := HardQuotaFloorPctForFamilyWithLookup("google", lookup); got != 1.25 {
		t.Fatalf("gemini env override = %v, want 1.25", got)
	}
	envMap[EnvGeminiHardFloorPct] = ""
	envMap[EnvNon3PHardFloorPct] = "0.75"
	if got := HardQuotaFloorPctForFamilyWithLookup("google", lookup); got != 0.75 {
		t.Fatalf("non3p env override = %v, want 0.75", got)
	}

	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	base := CascadeScoreInput{
		HasBucket: true, QuotaKnown: true, QuotaPct: 1.5,
		ResetAt: now.Add(5 * time.Hour), Now: now, RungIdx: 0,
	}
	// Legacy caller without HardFloorSet defaults to 2.0% -> reserveRamp=0 at 1.5%.
	if s := ScoreCascadeCandidate(base); s != 0.0 {
		t.Fatalf("expected unset HardFloorSet at 1.5%% to score 0.0, got %v", s)
	}
	// Gemini caller setting HardFloorPct=0.0, HardFloorSet=true gets positive reserveRamp at 1.5%.
	gemini := base
	gemini.HardFloorPct = 0.0
	gemini.HardFloorSet = true
	if s := ScoreCascadeCandidate(gemini); s <= 0.0 {
		t.Fatalf("expected Gemini 0%% floor score > 0 at 1.5%%, got %v", s)
	}
	// Stickiness honors HardFloorSet and single-429 fast-freeze <= 1.0%.
	keep25, _ := EvaluateStickiness(StickinessInput{
		Operator: "3p_google_fallback", CurHasBucket: true, CurBucketID: "3p", CurBucketFamily: "anthropic",
		CurQuotaKnown: true, CurQuotaPct: 2.5, HardFloorPct: 2.0, HardFloorSet: true,
	})
	if !keep25 {
		t.Fatal("expected warm 3P lease at 2.5% > 2.0% floor to keep")
	}
	keep20, _ := EvaluateStickiness(StickinessInput{
		Operator: "3p_google_fallback", CurHasBucket: true, CurBucketID: "3p", CurBucketFamily: "anthropic",
		CurQuotaKnown: true, CurQuotaPct: 2.0, HardFloorPct: 2.0, HardFloorSet: true,
	})
	if keep20 {
		t.Fatal("expected warm 3P lease at 2.0% <= 2.0% floor to bypass stickiness")
	}
	keepSingle429, _ := EvaluateStickiness(StickinessInput{
		Operator: "3p_google_fallback", CurHasBucket: true, CurBucketID: "3p", CurBucketFamily: "anthropic",
		CurQuotaKnown: true, CurQuotaPct: 0.8, CurRecent429s: 1, HardFloorPct: 0.0, HardFloorSet: true,
	})
	if keepSingle429 {
		t.Fatal("expected single 429 at 0.8% <= 1.0% to bypass stickiness")
	}
}

func TestResolveWindowHours(t *testing.T) {
	cases := []struct {
		window string
		want   float64
	}{
		{window: "20h", want: 20.0},
		{window: "24h", want: 24.0},
		{window: "12h", want: 12.0},
		{window: " 30m ", want: 0.5},
		{window: "1d", want: 24.0},
		{window: "", want: DefaultUrgencyHorizonHours},
		{window: "invalid", want: DefaultUrgencyHorizonHours},
		{window: "0h", want: DefaultUrgencyHorizonHours},
		{window: "-4h", want: DefaultUrgencyHorizonHours},
	}
	for _, tc := range cases {
		if got := ResolveWindowHours(tc.window); math.Abs(got-tc.want) > 1e-9 {
			t.Fatalf("ResolveWindowHours(%q) = %v, want %v", tc.window, got, tc.want)
		}
	}
}

func TestStep7GuardInput_StructLayoutAndPhase2E1Bypass(t *testing.T) {
	t.Run("pointer before scalar layout", func(t *testing.T) {
		var hasPtr func(reflect.Type) bool
		hasPtr = func(typ reflect.Type) bool {
			switch typ.Kind() {
			case reflect.Pointer, reflect.UnsafePointer, reflect.Slice, reflect.Map, reflect.String, reflect.Chan, reflect.Func, reflect.Interface:
				return true
			case reflect.Array:
				return hasPtr(typ.Elem())
			case reflect.Struct:
				for i := range typ.NumField() {
					if hasPtr(typ.Field(i).Type) {
						return true
					}
				}
			}
			return false
		}
		rt := reflect.TypeOf(Step7GuardInput{})
		seenScalar := false
		for i := range rt.NumField() {
			f := rt.Field(i)
			if !hasPtr(f.Type) {
				seenScalar = true
			} else if seenScalar {
				t.Fatalf("Step7GuardInput field %s (%s) contains pointer after scalar field", f.Name, f.Type)
			}
		}
	})

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	t.Run("default false preserves Guard 2 percentage veto", func(t *testing.T) {
		in := Step7GuardInput{
			PrimIsProNext:   true,
			PrimQuotaKnown:  true,
			PrimQuotaPct:    80,
			PrimResetAt:     now.Add(10 * time.Hour),
			PrimRank:        3,
			CandIsFlashNext: true,
			CandQuotaKnown:  true,
			CandQuotaPct:    60,
			CandResetAt:     now.Add(5 * time.Hour),
			CandRank:        2,
			SoftFloorPct:    4,
			Now:             now,
		}
		if AllowStep7Candidate(in) {
			t.Fatal("expected Guard 2 to block Pro Next -> Flash Next when Flash Next <= Pro Next and grant is false")
		}
	})

	t.Run("grant bypasses only Guard 2 percentage veto outside near-reset window", func(t *testing.T) {
		in := Step7GuardInput{
			PrimIsProNext:             true,
			PrimQuotaKnown:            true,
			PrimQuotaPct:              80,
			PrimResetAt:               now.Add(10 * time.Hour),
			PrimRank:                  3,
			CandIsFlashNext:           true,
			CandQuotaKnown:            true,
			CandQuotaPct:              60,
			CandResetAt:               now.Add(5 * time.Hour),
			CandRank:                  2,
			SoftFloorPct:              4,
			Now:                       now,
			Phase2E1FlashSurplusGrant: true,
		}
		if !AllowStep7Candidate(in) {
			t.Fatal("expected Phase2E1FlashSurplusGrant to bypass Guard 2 percentage veto outside near-reset window")
		}
	})

	t.Run("grant preserves Pro near-reset protection", func(t *testing.T) {
		in := Step7GuardInput{
			PrimIsProNext:             true,
			PrimQuotaKnown:            true,
			PrimQuotaPct:              80,
			PrimResetAt:               now.Add(2 * time.Hour),
			PrimRank:                  3,
			CandIsFlashNext:           true,
			CandQuotaKnown:            true,
			CandQuotaPct:              60,
			CandResetAt:               now.Add(5 * time.Hour),
			CandRank:                  2,
			SoftFloorPct:              4,
			Now:                       now,
			Phase2E1FlashSurplusGrant: true,
		}
		if AllowStep7Candidate(in) {
			t.Fatal("expected Pro Next near-reset protection (<=3h) to block despite Phase2E1FlashSurplusGrant")
		}
	})

	t.Run("grant preserves Guard 3 NoWidthDowngrade", func(t *testing.T) {
		in := Step7GuardInput{
			PrimIsProNext:             true,
			PrimQuotaKnown:            true,
			PrimQuotaPct:              80,
			PrimResetAt:               now.Add(10 * time.Hour),
			PrimRank:                  3,
			CandIsFlashNext:           true,
			CandQuotaKnown:            true,
			CandQuotaPct:              60,
			CandResetAt:               now.Add(5 * time.Hour),
			CandRank:                  2,
			SoftFloorPct:              4,
			NoWidthDowngrade:          true,
			Now:                       now,
			Phase2E1FlashSurplusGrant: true,
		}
		if AllowStep7Candidate(in) {
			t.Fatal("expected NoWidthDowngrade to still block R3->R2 despite Phase2E1FlashSurplusGrant")
		}
	})

	t.Run("grant preserves Guard 1 secondary veto", func(t *testing.T) {
		in := Step7GuardInput{
			PrimIsNext:                true,
			PrimQuotaKnown:            true,
			PrimQuotaPct:              80,
			PrimResetAt:               now.Add(10 * time.Hour),
			CandIsSecondary:           true,
			CandQuotaKnown:            true,
			CandQuotaPct:              60,
			CandResetAt:               now.Add(10 * time.Hour),
			LeadMarginPct:             5,
			SoftFloorPct:              4,
			Now:                       now,
			Phase2E1FlashSurplusGrant: true,
		}
		if AllowStep7Candidate(in) {
			t.Fatal("expected Guard 1 to still block secondary off healthy Next despite Phase2E1FlashSurplusGrant")
		}
	})
}
