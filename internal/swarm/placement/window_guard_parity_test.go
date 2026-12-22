package placement

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"strings"
	"testing"
)

func oracleDecideWindowGuard(in DecideWindowGuardInput) (ruling string, value bool, reason string) {
	if !in.CandidatePresent {
		return "deny", false, "no_candidate"
	}
	if in.SameModel {
		return "deny", false, "already_baseline"
	}
	if in.HardPinned {
		return "deny", false, "hard_pinned"
	}
	if in.StrictFamilyBlocked {
		return "deny", false, "strict_family_blocked"
	}
	if in.RankFloorBlocked {
		return "deny", false, "rank_floor_blocked"
	}
	if in.ReworkBlocked {
		return "deny", false, "rework_blocked"
	}
	if !in.QualityEligible {
		return "deny", false, "no_eligible_work"
	}
	if !in.BucketPresent {
		return "defer", false, "missing_bucket_state"
	}
	if in.Frozen {
		return "deny", false, "bucket_frozen"
	}
	if in.Degraded {
		return "deny", false, "bucket_degraded"
	}
	if !in.Fresh {
		return "defer", false, "stale_bucket_telemetry"
	}
	if !in.KnownDeadline {
		return "defer", false, "unknown_window_deadline"
	}
	if in.DeadlineExpired {
		return "deny", false, "window_deadline_expired"
	}
	if !in.HasForecast {
		return "defer", false, "missing_demand_forecast"
	}

	bUnit := strings.ToLower(trimASCIISpaces(in.BucketUnit))
	fUnit := strings.ToLower(trimASCIISpaces(in.ForecastUnit))
	if bUnit == "" || fUnit == "" {
		return "deny", false, "missing_unit"
	}
	if bUnit != "calls" || bUnit != fUnit {
		return "deny", false, "native_unit_mismatch"
	}
	if in.StrandedMilli == 0 || in.SpendableMilli <= in.ForecastHighMilli {
		return "defer", false, "no_stranded_units_above_forecast_high"
	}
	if in.SameWindow {
		return "grant", true, "stranded_same_window_surplus"
	}
	return "grant", true, "stranded_window_surplus"
}

func trimASCIISpaces(s string) string {
	return strings.Trim(s, " ")
}

func validWindowGuardBaseInput() DecideWindowGuardInput {
	in := DefaultDecideWindowGuardInput()
	in.CandidatePresent = true
	in.QualityEligible = true
	in.BucketPresent = true
	in.Fresh = true
	in.KnownDeadline = true
	in.HasForecast = true
	in.BucketUnit = "calls"
	in.ForecastUnit = "calls"
	in.SpendableMilli = 150_000
	in.ForecastHighMilli = 50_000
	in.StrandedMilli = 100_000
	return in
}

func TestWindowGuard_SourceSHA256MatchesGenerated(t *testing.T) {
	fariBytes, err := os.ReadFile("window_guard.fari")
	if err != nil {
		t.Fatalf("read window_guard.fari: %v", err)
	}
	genBytes, err := os.ReadFile("window_guard_gen.go")
	if err != nil {
		t.Fatalf("read window_guard_gen.go: %v", err)
	}
	sum := sha256.Sum256(fariBytes)
	wantHeader := "// Source SHA256: " + hex.EncodeToString(sum[:])
	if !strings.Contains(string(genBytes), wantHeader) {
		t.Fatalf("window_guard_gen.go missing expected header %q", wantHeader)
	}
}

func TestWindowGuard_GoFariParityMatrix(t *testing.T) {
	makeCase := func(mut func(*DecideWindowGuardInput)) DecideWindowGuardInput {
		in := validWindowGuardBaseInput()
		mut(&in)
		return in
	}

	cases := []struct {
		name   string
		in     DecideWindowGuardInput
		ruling string
		val    bool
		reason string
	}{
		{
			name:   "no_candidate",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.CandidatePresent = false }),
			ruling: "deny", val: false, reason: "no_candidate",
		},
		{
			name:   "already_baseline",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.SameModel = true }),
			ruling: "deny", val: false, reason: "already_baseline",
		},
		{
			name:   "hard_pinned",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.HardPinned = true }),
			ruling: "deny", val: false, reason: "hard_pinned",
		},
		{
			name:   "strict_family_blocked",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.StrictFamilyBlocked = true }),
			ruling: "deny", val: false, reason: "strict_family_blocked",
		},
		{
			name:   "rank_floor_blocked",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.RankFloorBlocked = true }),
			ruling: "deny", val: false, reason: "rank_floor_blocked",
		},
		{
			name:   "rework_blocked",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.ReworkBlocked = true }),
			ruling: "deny", val: false, reason: "rework_blocked",
		},
		{
			name:   "no_eligible_work",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.QualityEligible = false }),
			ruling: "deny", val: false, reason: "no_eligible_work",
		},
		{
			name:   "missing_bucket_state",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.BucketPresent = false }),
			ruling: "defer", val: false, reason: "missing_bucket_state",
		},
		{
			name:   "bucket_frozen",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.Frozen = true }),
			ruling: "deny", val: false, reason: "bucket_frozen",
		},
		{
			name:   "bucket_degraded",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.Degraded = true }),
			ruling: "deny", val: false, reason: "bucket_degraded",
		},
		{
			name:   "stale_bucket_telemetry",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.Fresh = false }),
			ruling: "defer", val: false, reason: "stale_bucket_telemetry",
		},
		{
			name:   "unknown_window_deadline",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.KnownDeadline = false }),
			ruling: "defer", val: false, reason: "unknown_window_deadline",
		},
		{
			name:   "window_deadline_expired",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.DeadlineExpired = true }),
			ruling: "deny", val: false, reason: "window_deadline_expired",
		},
		{
			name:   "missing_demand_forecast",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.HasForecast = false }),
			ruling: "defer", val: false, reason: "missing_demand_forecast",
		},
		{
			name:   "missing_bucket_unit",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.BucketUnit = "   " }),
			ruling: "deny", val: false, reason: "missing_unit",
		},
		{
			name:   "wtu_unit_mismatch",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.BucketUnit = "WTU" }),
			ruling: "deny", val: false, reason: "native_unit_mismatch",
		},
		{
			name: "no_stranded_above_high",
			in: makeCase(func(in *DecideWindowGuardInput) {
				in.SpendableMilli = 50_000
				in.ForecastHighMilli = 50_000
				in.StrandedMilli = 0
			}),
			ruling: "defer", val: false, reason: "no_stranded_units_above_forecast_high",
		},
		{
			name: "spendable_le_forecast_high_even_if_stranded_nonzero",
			in: makeCase(func(in *DecideWindowGuardInput) {
				in.SpendableMilli = 40_000
				in.ForecastHighMilli = 50_000
				in.StrandedMilli = 1
			}),
			ruling: "defer", val: false, reason: "no_stranded_units_above_forecast_high",
		},
		{
			name:   "grant_cross_window_calls_norm",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.BucketUnit = " Calls "; in.SameWindow = false }),
			ruling: "grant", val: true, reason: "stranded_window_surplus",
		},
		{
			name:   "grant_same_window",
			in:     makeCase(func(in *DecideWindowGuardInput) { in.SameWindow = true }),
			ruling: "grant", val: true, reason: "stranded_same_window_surplus",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecideWindowGuard(tc.in)
			if err != nil {
				t.Fatalf("DecideWindowGuard error: %v", err)
			}
			wantRuling, wantVal, wantReason := oracleDecideWindowGuard(tc.in)
			if got.Ruling != tc.ruling || got.Value != tc.val || got.Reason != tc.reason {
				t.Fatalf("got (%q, %v, %q), expected (%q, %v, %q)", got.Ruling, got.Value, got.Reason, tc.ruling, tc.val, tc.reason)
			}
			if got.Ruling != wantRuling || got.Value != wantVal || got.Reason != wantReason {
				t.Fatalf("Fari (%q, %v, %q) != Go oracle (%q, %v, %q)", got.Ruling, got.Value, got.Reason, wantRuling, wantVal, wantReason)
			}
		})
	}
}

func TestWindowGuard_GoFariExhaustiveBooleanSweepAndInvalidText(t *testing.T) {
	units := []string{"", " ", "calls", " Calls ", "WTU", "wtu", "pct"}
	amounts := [][3]uint64{
		{0, 0, 0},
		{100, 100, 0},
		{99, 100, 1},
		{101, 100, 1},
		{101, 100, 0},
		{250_000, 75_000, 175_000},
	}

	// Deterministic sweep over all 13 booleans (1<<13 = 8192 states) paired with rotating units and amounts.
	for mask := 0; mask < (1 << 13); mask++ {
		amt := amounts[mask%len(amounts)]
		in := DecideWindowGuardInput{
			CandidatePresent:    mask&(1<<0) != 0,
			SameModel:           mask&(1<<1) != 0,
			QualityEligible:     mask&(1<<2) != 0,
			SameWindow:          mask&(1<<3) != 0,
			HardPinned:          mask&(1<<4) != 0,
			StrictFamilyBlocked: mask&(1<<5) != 0,
			RankFloorBlocked:    mask&(1<<6) != 0,
			ReworkBlocked:       mask&(1<<7) != 0,
			BucketPresent:       mask&(1<<8) != 0,
			Fresh:               mask&(1<<9) != 0,
			KnownDeadline:       mask&(1<<10) != 0,
			DeadlineExpired:     mask&(1<<11) != 0,
			Frozen:              mask&(1<<12) != 0,
			Degraded:            (mask>>3)&(1) != 0 && mask%7 == 0,
			HasForecast:         mask%11 != 0,
			BucketUnit:          units[mask%len(units)],
			ForecastUnit:        "calls",
			SpendableMilli:      amt[0],
			ForecastHighMilli:   amt[1],
			StrandedMilli:       amt[2],
		}
		got, err := DecideWindowGuard(in)
		if err != nil {
			t.Fatalf("mask=%d unexpected error: %v", mask, err)
		}
		wantRuling, wantVal, wantReason := oracleDecideWindowGuard(in)
		if got.Ruling != wantRuling || got.Value != wantVal || got.Reason != wantReason {
			t.Fatalf("mask=%d mismatch: fari=(%q,%v,%q) oracle=(%q,%v,%q)", mask, got.Ruling, got.Value, got.Reason, wantRuling, wantVal, wantReason)
		}
	}

	// Verify non-printable ASCII fails closed with an error.
	bad := validWindowGuardBaseInput()
	bad.BucketUnit = "calls\x01"
	if _, err := DecideWindowGuard(bad); err == nil {
		t.Fatal("expected non-printable ASCII BucketUnit to fail validation")
	}
}
