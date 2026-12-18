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
