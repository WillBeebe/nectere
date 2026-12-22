package placement

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestWindowPolicy_StructLayout(t *testing.T) {
	var typeContainsPtr func(reflect.Type) bool
	typeContainsPtr = func(typ reflect.Type) bool {
		switch typ.Kind() {
		case reflect.Pointer, reflect.String, reflect.Slice, reflect.Map, reflect.Func, reflect.Interface, reflect.Chan, reflect.UnsafePointer:
			return true
		case reflect.Array:
			return typeContainsPtr(typ.Elem())
		case reflect.Struct:
			for i := 0; i < typ.NumField(); i++ {
				if typeContainsPtr(typ.Field(i).Type) {
					return true
				}
			}
			return false
		default:
			return false
		}
	}

	types := []reflect.Type{
		reflect.TypeOf(QuotaWindowAnchor{}),
		reflect.TypeOf(QuotaWindowSample{}),
		reflect.TypeOf(WindowRollover{}),
		reflect.TypeOf(WorkClassStats{}),
		reflect.TypeOf(DemandForecast{}),
		reflect.TypeOf(ShadowBucketState{}),
		reflect.TypeOf(ShadowCandidate{}),
		reflect.TypeOf(ShadowWindowInput{}),
		reflect.TypeOf(ShadowWindowDecision{}),
	}

	for _, typ := range types {
		seenScalar := false
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			hasPtr := typeContainsPtr(f.Type)
			if seenScalar && hasPtr {
				t.Fatalf("%s field %s (%s) contains pointer after scalar field", typ.Name(), f.Name, f.Type)
			}
			if !hasPtr {
				seenScalar = true
			}
		}
	}
}

func TestClassifyQuotaWindow(t *testing.T) {
	t0 := time.Date(2026, 12, 22, 20, 0, 0, 0, time.UTC)
	period := 20 * time.Hour

	cases := []struct {
		name           string
		scopeKey       string
		bucketID       string
		prev           QuotaWindowAnchor
		sample         QuotaWindowSample
		period         time.Duration
		now            time.Time
		wantConf       bool
		wantPend       bool
		wantProv       bool
		wantPart       bool
		wantSkipped    int
		wantConfidence string
		wantEvidence   string
		wantExpiredPct float64
		wantResetToPct float64
	}{
		{
			name:     "88.98_to_100_delayed_rollover_pending_then_confirmed",
			scopeKey: "acct-a", bucketID: "google-pro",
			prev: QuotaWindowAnchor{
				ResetAt: t0, ObservedAt: t0.Add(-5 * time.Minute), RemPct: 88.98, Known: true,
			},
			sample: QuotaWindowSample{
				ResetAt: t0.Add(period), ObservedAt: t0.Add(10 * time.Minute), RemPct: 100.0, Known: true,
			},
			period:         period,
			now:            t0.Add(10 * time.Minute),
			wantConf:       true,
			wantConfidence: "confirmed",
			wantEvidence:   "anchor_advance",
			wantExpiredPct: 88.98,
			wantResetToPct: 100.0,
		},
		{
			name:     "99.9_to_100_confirmed",
			scopeKey: "acct-a", bucketID: "google-pro",
			prev: QuotaWindowAnchor{
				ResetAt: t0, ObservedAt: t0.Add(-2 * time.Minute), RemPct: 99.9, Known: true,
			},
			sample: QuotaWindowSample{
				ResetAt: t0.Add(period), ObservedAt: t0.Add(time.Minute), RemPct: 100.0, Known: true,
			},
			period:         period,
			now:            t0.Add(time.Minute),
			wantConf:       true,
			wantConfidence: "confirmed",
			wantEvidence:   "anchor_advance",
			wantExpiredPct: 99.9,
			wantResetToPct: 100.0,
		},
		{
			name:     "untouched_100_sliding_ignore",
			scopeKey: "acct-a", bucketID: "google-flash",
			prev: QuotaWindowAnchor{
				ResetAt: t0, ObservedAt: t0.Add(-time.Hour), RemPct: 100.0, Known: true,
			},
			sample: QuotaWindowSample{
				ResetAt: t0.Add(period), ObservedAt: t0.Add(time.Minute), RemPct: 100.0, Known: true,
			},
			period:         period,
			now:            t0.Add(time.Minute),
			wantConfidence: "ignored",
			wantEvidence:   "none",
		},
		{
			name:     "60.84_to_62_upward_correction_ignore",
			scopeKey: "acct-a", bucketID: "google-pro",
			prev: QuotaWindowAnchor{
				ResetAt: t0, ObservedAt: t0.Add(-3 * time.Hour), RemPct: 60.84, Known: true,
			},
			sample: QuotaWindowSample{
				ResetAt: t0.Add(2 * time.Minute), ObservedAt: t0.Add(-2 * time.Hour), RemPct: 62.0, Known: true,
			},
			period:         period,
			now:            t0.Add(-2 * time.Hour),
			wantConfidence: "ignored",
			wantEvidence:   "none",
		},
		{
			name:     "stale_sample_past_anchor_pending",
			scopeKey: "acct-a", bucketID: "google-pro",
			prev: QuotaWindowAnchor{
				ResetAt: t0, ObservedAt: t0.Add(-5 * time.Minute), RemPct: 88.98, Known: true,
			},
			sample: QuotaWindowSample{
				ResetAt: t0.Add(period), ObservedAt: t0.Add(2 * time.Minute), RemPct: 100.0, Known: true, Stale: true,
			},
			period:         period,
			now:            t0.Add(2 * time.Minute),
			wantPend:       true,
			wantConfidence: "pending",
			wantEvidence:   "none",
		},
		{
			name:     "duplicate_snapshot_past_anchor_pending",
			scopeKey: "acct-a", bucketID: "google-pro",
			prev: QuotaWindowAnchor{
				ResetAt: t0, ObservedAt: t0.Add(-5 * time.Minute), RemPct: 88.98, Known: true,
			},
			sample: QuotaWindowSample{
				ResetAt: t0, ObservedAt: t0.Add(-5 * time.Minute), RemPct: 88.98, Known: true,
			},
			period:         period,
			now:            t0.Add(3 * time.Minute),
			wantPend:       true,
			wantConfidence: "pending",
			wantEvidence:   "none",
		},
		{
			name:     "immediate_post_reset_consumption_88.98_to_96",
			scopeKey: "acct-a", bucketID: "google-pro",
			prev: QuotaWindowAnchor{
				ResetAt: t0, ObservedAt: t0.Add(-1 * time.Minute), RemPct: 88.98, Known: true,
			},
			sample: QuotaWindowSample{
				ResetAt: t0.Add(period), ObservedAt: t0.Add(2 * time.Minute), RemPct: 96.0, Known: true,
			},
			period:         period,
			now:            t0.Add(2 * time.Minute),
			wantConf:       true,
			wantConfidence: "confirmed",
			wantEvidence:   "anchor_advance",
			wantExpiredPct: 88.98,
			wantResetToPct: 96.0,
		},
		{
			name:     "multi_epoch_partial_gap_skipped_2",
			scopeKey: "acct-a", bucketID: "google-pro",
			prev: QuotaWindowAnchor{
				ResetAt: t0, ObservedAt: t0.Add(-1 * time.Hour), RemPct: 72.5, Known: true,
			},
			sample: QuotaWindowSample{
				ResetAt: t0.Add(3 * period), ObservedAt: t0.Add(2*period + 5*time.Minute), RemPct: 100.0, Known: true,
			},
			period:         period,
			now:            t0.Add(2*period + 5*time.Minute),
			wantPart:       true,
			wantSkipped:    2,
			wantConfidence: "partial",
			wantEvidence:   "anchor_advance",
			wantExpiredPct: 72.5,
			wantResetToPct: 100.0,
		},
		{
			name:     "clock_skew_local_behind_provider_confirmed",
			scopeKey: "acct-a", bucketID: "google-pro",
			prev: QuotaWindowAnchor{
				ResetAt: t0, ObservedAt: t0.Add(-10 * time.Minute), RemPct: 81.0, Known: true,
			},
			sample: QuotaWindowSample{
				ResetAt: t0.Add(period), ObservedAt: t0.Add(-4 * time.Minute), RemPct: 100.0, Known: true,
			},
			period:         period,
			now:            t0.Add(-4 * time.Minute),
			wantConf:       true,
			wantConfidence: "confirmed",
			wantEvidence:   "anchor_advance",
			wantExpiredPct: 81.0,
			wantResetToPct: 100.0,
		},
		{
			name:     "provisional_fallback_ge_15pct_missing_anchor",
			scopeKey: "acct-a", bucketID: "anthropic-3p",
			prev: QuotaWindowAnchor{
				ObservedAt: t0.Add(-10 * time.Minute), RemPct: 70.0, Known: true,
			},
			sample: QuotaWindowSample{
				ObservedAt: t0.Add(time.Minute), RemPct: 85.0, Known: true,
			},
			period:         period,
			now:            t0.Add(time.Minute),
			wantProv:       true,
			wantConfidence: "provisional",
			wantEvidence:   "jump_fallback",
			wantExpiredPct: 70.0,
			wantResetToPct: 85.0,
		},
		{
			name:     "missing_anchor_below_15pct_ignored",
			scopeKey: "acct-a", bucketID: "anthropic-3p",
			prev: QuotaWindowAnchor{
				ObservedAt: t0.Add(-10 * time.Minute), RemPct: 70.0, Known: true,
			},
			sample: QuotaWindowSample{
				ObservedAt: t0.Add(time.Minute), RemPct: 84.9, Known: true,
			},
			period:         period,
			now:            t0.Add(time.Minute),
			wantConfidence: "ignored",
			wantEvidence:   "none",
		},
		{
			name:     "provider_epoch_confirmed",
			scopeKey: "acct-a", bucketID: "google-flash",
			prev: QuotaWindowAnchor{
				ResetAt: t0, ObservedAt: t0.Add(-2 * time.Minute), ProviderEpochID: "ep-1", RemPct: 55.0, Known: true,
			},
			sample: QuotaWindowSample{
				ResetAt: t0.Add(period), ObservedAt: t0.Add(time.Minute), ProviderEpochID: "ep-2", RemPct: 100.0, Known: true,
			},
			period:         period,
			now:            t0.Add(time.Minute),
			wantConf:       true,
			wantConfidence: "confirmed",
			wantEvidence:   "provider_epoch",
			wantExpiredPct: 55.0,
			wantResetToPct: 100.0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyQuotaWindow(tc.scopeKey, tc.bucketID, tc.prev, tc.sample, tc.period, tc.now)
			if got.Confirmed != tc.wantConf || got.Pending != tc.wantPend || got.Provisional != tc.wantProv || got.Partial != tc.wantPart {
				t.Fatalf("flags = (conf=%v, pend=%v, prov=%v, part=%v), want (%v, %v, %v, %v)",
					got.Confirmed, got.Pending, got.Provisional, got.Partial,
					tc.wantConf, tc.wantPend, tc.wantProv, tc.wantPart)
			}
			if got.SkippedEpochs != tc.wantSkipped {
				t.Fatalf("SkippedEpochs = %d, want %d", got.SkippedEpochs, tc.wantSkipped)
			}
			if got.Confidence != tc.wantConfidence || got.EvidenceSource != tc.wantEvidence {
				t.Fatalf("classification = (%q, %q), want (%q, %q)", got.Confidence, got.EvidenceSource, tc.wantConfidence, tc.wantEvidence)
			}
			if math.Abs(got.ExpiredUnusedPct-tc.wantExpiredPct) > 1e-9 || math.Abs(got.ResetToPct-tc.wantResetToPct) > 1e-9 {
				t.Fatalf("pcts = (expired=%.4f, resetTo=%.4f), want (%.4f, %.4f)", got.ExpiredUnusedPct, got.ResetToPct, tc.wantExpiredPct, tc.wantResetToPct)
			}
			if !strings.HasPrefix(got.PreviousEpochKey, tc.scopeKey+"|"+tc.bucketID+"|") {
				t.Fatalf("PreviousEpochKey = %q missing scope/bucket prefix", got.PreviousEpochKey)
			}
		})
	}

	t.Run("simultaneous_resets_distinct_keys", func(t *testing.T) {
		r1 := ClassifyQuotaWindow("acct-a", "google-flash",
			QuotaWindowAnchor{ResetAt: t0, ObservedAt: t0.Add(-time.Minute), RemPct: 45.0, Known: true},
			QuotaWindowSample{ResetAt: t0.Add(period), ObservedAt: t0.Add(time.Minute), RemPct: 100.0, Known: true},
			period, t0.Add(time.Minute),
		)
		r2 := ClassifyQuotaWindow("acct-a", "google-pro",
			QuotaWindowAnchor{ResetAt: t0, ObservedAt: t0.Add(-time.Minute), RemPct: 78.0, Known: true},
			QuotaWindowSample{ResetAt: t0.Add(period), ObservedAt: t0.Add(time.Minute), RemPct: 100.0, Known: true},
			period, t0.Add(time.Minute),
		)
		if !r1.Confirmed || !r2.Confirmed {
			t.Fatalf("both simultaneous resets must confirm: r1=%+v r2=%+v", r1, r2)
		}
		if r1.PreviousEpochKey == r2.PreviousEpochKey {
			t.Fatalf("simultaneous resets collided on PreviousEpochKey=%q", r1.PreviousEpochKey)
		}
		if math.Abs(r1.ExpiredUnusedPct-45.0) > 1e-9 || math.Abs(r2.ExpiredUnusedPct-78.0) > 1e-9 {
			t.Fatalf("expired unused pcts mismatched: r1=%.2f r2=%.2f", r1.ExpiredUnusedPct, r2.ExpiredUnusedPct)
		}
	})

	t.Run("88.98_delayed_rollover_pending_first_then_confirms", func(t *testing.T) {
		prev := QuotaWindowAnchor{ResetAt: t0, ObservedAt: t0.Add(-5 * time.Minute), RemPct: 88.98, Known: true}
		pend := ClassifyQuotaWindow("acct-a", "google-pro", prev,
			QuotaWindowSample{ResetAt: t0, ObservedAt: t0.Add(2 * time.Minute), RemPct: 88.98, Known: true},
			period, t0.Add(2*time.Minute),
		)
		if !pend.Pending || pend.Confirmed || pend.Confidence != "pending" {
			t.Fatalf("expected pending before provider advances anchor, got %+v", pend)
		}
		conf := ClassifyQuotaWindow("acct-a", "google-pro", prev,
			QuotaWindowSample{ResetAt: t0.Add(period), ObservedAt: t0.Add(10 * time.Minute), RemPct: 100.0, Known: true},
			period, t0.Add(10*time.Minute),
		)
		if !conf.Confirmed || conf.Confidence != "confirmed" || math.Abs(conf.ExpiredUnusedPct-88.98) > 1e-9 || math.Abs(conf.ResetToPct-100.0) > 1e-9 {
			t.Fatalf("expected confirmed after delayed anchor advance, got %+v", conf)
		}
	})

	t.Run("regressed_observation_reversed_epoch_ids_rejected", func(t *testing.T) {
		t11 := time.Date(2026, 12, 22, 11, 0, 0, 0, time.UTC)
		t12 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		t13 := time.Date(2026, 12, 22, 13, 0, 0, 0, time.UTC)
		prev := QuotaWindowAnchor{
			ResetAt: t13, ObservedAt: t12, ProviderEpochID: "epoch-B", RemPct: 60.0, Known: true,
		}
		delayedSample := QuotaWindowSample{
			ResetAt: t12, ObservedAt: t11, ProviderEpochID: "epoch-A", RemPct: 40.0, Known: true, Stale: false,
		}

		// Elapsed past prev.ResetAt (13:05): must reject transition and mark pending.
		gotElapsed := ClassifyQuotaWindow("acct-a", "google-pro", prev, delayedSample, time.Hour, t13.Add(5*time.Minute))
		if !gotElapsed.Pending || gotElapsed.Confirmed || gotElapsed.Partial || gotElapsed.Provisional ||
			gotElapsed.Confidence != "pending" || gotElapsed.EvidenceSource != "none" {
			t.Fatalf("expected pending (not confirmed) on regressed reversed epoch past reset, got %+v", gotElapsed)
		}

		// Before prev.ResetAt (12:30): must ignore without closing epoch B.
		gotBefore := ClassifyQuotaWindow("acct-a", "google-pro", prev, delayedSample, time.Hour, t12.Add(30*time.Minute))
		if gotBefore.Pending || gotBefore.Confirmed || gotBefore.Partial || gotBefore.Provisional ||
			gotBefore.Confidence != "ignored" || gotBefore.EvidenceSource != "none" {
			t.Fatalf("expected ignored on regressed reversed epoch before reset, got %+v", gotBefore)
		}

		// Reversed epoch IDs with regressed reset anchor even when ObservedAt is later (delayed body).
		delayedBodySample := QuotaWindowSample{
			ResetAt: t12, ObservedAt: t13.Add(5 * time.Minute), ProviderEpochID: "epoch-A", RemPct: 40.0, Known: true,
		}
		gotRegressedAnchor := ClassifyQuotaWindow("acct-a", "google-pro", prev, delayedBodySample, time.Hour, t13.Add(5*time.Minute))
		if !gotRegressedAnchor.Pending || gotRegressedAnchor.Confirmed || gotRegressedAnchor.Confidence != "pending" {
			t.Fatalf("expected pending on reversed epoch with regressed reset anchor, got %+v", gotRegressedAnchor)
		}
	})

	t.Run("regressed_observation_advanced_anchor_and_provisional_rejected", func(t *testing.T) {
		t1130 := time.Date(2026, 12, 22, 11, 30, 0, 0, time.UTC)
		t12 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		t13 := time.Date(2026, 12, 22, 13, 0, 0, 0, time.UTC)
		prev := QuotaWindowAnchor{
			ResetAt: t13, ObservedAt: t12, RemPct: 60.0, Known: true,
		}
		olderWithAdvancedAnchor := QuotaWindowSample{
			ResetAt: t13.Add(period), ObservedAt: t1130, RemPct: 100.0, Known: true, Stale: false,
		}

		// Elapsed past prev.ResetAt (13:05): older timestamp must NOT confirm anchor advance; must be pending.
		gotElapsed := ClassifyQuotaWindow("acct-a", "google-pro", prev, olderWithAdvancedAnchor, period, t13.Add(5*time.Minute))
		if !gotElapsed.Pending || gotElapsed.Confirmed || gotElapsed.Partial || gotElapsed.Provisional ||
			gotElapsed.Confidence != "pending" || gotElapsed.EvidenceSource != "none" {
			t.Fatalf("expected pending on advanced anchor with older timestamp past reset, got %+v", gotElapsed)
		}

		// Before prev.ResetAt (12:30): older timestamp must be ignored.
		gotBefore := ClassifyQuotaWindow("acct-a", "google-pro", prev, olderWithAdvancedAnchor, period, t12.Add(30*time.Minute))
		if gotBefore.Pending || gotBefore.Confirmed || gotBefore.Partial || gotBefore.Provisional ||
			gotBefore.Confidence != "ignored" || gotBefore.EvidenceSource != "none" {
			t.Fatalf("expected ignored on advanced anchor with older timestamp before reset, got %+v", gotBefore)
		}

		// Missing-anchor >=15% jump with older timestamp must NOT emit provisional rollover.
		gotNoAnchor := ClassifyQuotaWindow("acct-a", "anthropic-3p",
			QuotaWindowAnchor{ObservedAt: t12, RemPct: 60.0, Known: true},
			QuotaWindowSample{ObservedAt: t1130, RemPct: 95.0, Known: true},
			period, t13.Add(5*time.Minute),
		)
		if gotNoAnchor.Provisional || gotNoAnchor.Confirmed || gotNoAnchor.Confidence != "ignored" {
			t.Fatalf("expected ignored on missing-anchor jump with older timestamp, got %+v", gotNoAnchor)
		}
	})

	t.Run("elapsed_prev_anchor_missing_sample_anchor_subthreshold_pending", func(t *testing.T) {
		t12 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		t13 := time.Date(2026, 12, 22, 13, 0, 0, 0, time.UTC)
		prev := QuotaWindowAnchor{
			ResetAt: t13, ObservedAt: t12, RemPct: 60.0, Known: true,
		}

		// Elapsed past prev.ResetAt (13:05), fresh sample with zero ResetAt, Expired=false,
		// and subthreshold +2% change (60 -> 62): must be Pending, not ignored.
		gotPending := ClassifyQuotaWindow("acct-a", "google-pro", prev,
			QuotaWindowSample{ObservedAt: t13.Add(5 * time.Minute), RemPct: 62.0, Known: true, Expired: false, Stale: false},
			period, t13.Add(5*time.Minute),
		)
		if !gotPending.Pending || gotPending.Confirmed || gotPending.Provisional || gotPending.Partial ||
			gotPending.Confidence != "pending" || gotPending.EvidenceSource != "none" {
			t.Fatalf("expected pending on elapsed anchor with missing sample ResetAt and subthreshold delta, got %+v", gotPending)
		}

		// Before prev.ResetAt (12:30) with zero sample ResetAt and subthreshold +2% change: stays ignored.
		gotIgnored := ClassifyQuotaWindow("acct-a", "google-pro", prev,
			QuotaWindowSample{ObservedAt: t12.Add(30 * time.Minute), RemPct: 62.0, Known: true, Expired: false, Stale: false},
			period, t12.Add(30*time.Minute),
		)
		if gotIgnored.Pending || gotIgnored.Confirmed || gotIgnored.Provisional || gotIgnored.Partial ||
			gotIgnored.Confidence != "ignored" || gotIgnored.EvidenceSource != "none" {
			t.Fatalf("expected ignored before reset with missing sample ResetAt and subthreshold delta, got %+v", gotIgnored)
		}

		// Elapsed past prev.ResetAt (13:05) with zero sample ResetAt and >=15% jump (60 -> 80): provisional fallback wins.
		gotProv := ClassifyQuotaWindow("acct-a", "google-pro", prev,
			QuotaWindowSample{ObservedAt: t13.Add(5 * time.Minute), RemPct: 80.0, Known: true, Expired: false, Stale: false},
			period, t13.Add(5*time.Minute),
		)
		if !gotProv.Provisional || gotProv.Pending || gotProv.Confidence != "provisional" || gotProv.EvidenceSource != "jump_fallback" {
			t.Fatalf("expected provisional fallback on >=15%% jump with missing sample ResetAt, got %+v", gotProv)
		}
	})
}

func TestEstimateDemandForecast(t *testing.T) {
	// Pooled fallback with empty classStats.
	pooled := EstimateDemandForecast(2.0, 4, nil, 6.0, 12.0)
	if !pooled.PooledFallback {
		t.Fatal("expected PooledFallback=true for empty classStats")
	}
	if !(pooled.NaturalCallsLow == 12.0 && pooled.NaturalCallsMid == 24.0 && pooled.NaturalCallsHigh == 48.0) {
		t.Fatalf("unexpected pooled bands: %+v", pooled)
	}

	// Empirical Bayes shrinkage: single-sample outlier (Median=100) shrinks strongly toward pooled=10.
	lowSample := EstimateDemandForecast(3.0, 0, []WorkClassStats{
		{WorkClass: "rare", MedianCalls: 100.0, P90Calls: 200.0, ArrivalRatePerHr: 1.0, SampleCount: 1},
	}, 10.0, 20.0)
	if lowSample.PooledFallback {
		t.Fatal("did not expect PooledFallback=true when SampleCount > 0")
	}
	// w = 1/6 -> shrunkMed = 100/6 + 50/6 = 25.0 -> 3h * 1/hr * 25 = 75.0
	if math.Abs(lowSample.NaturalCallsMid-75.0) > 1e-9 {
		t.Fatalf("shrunk Mid = %.6f, want 75.0", lowSample.NaturalCallsMid)
	}
	if !(0 <= lowSample.NaturalCallsLow && lowSample.NaturalCallsLow < lowSample.NaturalCallsMid && lowSample.NaturalCallsMid < lowSample.NaturalCallsHigh) {
		t.Fatalf("expected strict band ordering 0 <= Low < Mid < High, got %+v", lowSample)
	}

	// Heavy-sample class approaches empirical class rate closely.
	highSample := EstimateDemandForecast(3.0, 0, []WorkClassStats{
		{WorkClass: "steady", MedianCalls: 100.0, P90Calls: 200.0, ArrivalRatePerHr: 1.0, SampleCount: 95},
	}, 10.0, 20.0)
	// w = 95/100 = 0.95 -> shrunkMed = 95.5 -> Mid = 286.5
	if math.Abs(highSample.NaturalCallsMid-286.5) > 1e-9 {
		t.Fatalf("high-sample Mid = %.6f, want 286.5", highSample.NaturalCallsMid)
	}
}

func TestEvaluateShadowWindowPolicy_1700And1925Fixtures(t *testing.T) {
	resetAt := time.Date(2026, 12, 22, 20, 0, 0, 0, time.UTC)
	now1700 := time.Date(2026, 12, 22, 17, 0, 0, 0, time.UTC)  // 3.0h left
	now1925 := time.Date(2026, 12, 22, 19, 25, 0, 0, time.UTC) // 35m left

	stats := []WorkClassStats{
		{WorkClass: "worker", MedianCalls: 8.0, P90Calls: 16.0, ArrivalRatePerHr: 4.0, SampleCount: 45},
	}
	// At 17:00 (3h left, 2 queued): Low=54.6, Mid=109.2, High=218.4
	forecast1700 := EstimateDemandForecast(resetAt.Sub(now1700).Hours(), 2, stats, 6.0, 12.0)
	// At 19:25 (35m left, 0 queued): High ~ 36.4
	forecast1925 := EstimateDemandForecast(resetAt.Sub(now1925).Hours(), 0, stats, 6.0, 12.0)

	makeBucket := func(rem, reserve, commit float64, unit string) ShadowBucketState {
		return ShadowBucketState{
			ResetAt:                resetAt,
			BucketID:               "google-pro",
			Unit:                   unit,
			Capacity:               500,
			RemainingUnits:         rem,
			TargetReserveUnits:     reserve,
			OutstandingCommitUnits: commit,
			WindowHours:            20.0,
			Fresh:                  true,
			KnownDeadline:          true,
		}
	}

	makeCand := func(eligible bool) ShadowCandidate {
		return ShadowCandidate{
			ModelEnum:       "pro-next",
			ModelLabel:      "google-pro",
			BucketID:        "google-pro",
			Family:          "google",
			Rank:            1,
			QualityEligible: eligible,
			SameWindow:      false,
		}
	}

	t.Run("17:00_covered_by_uncertainty_band_stays_on_baseline", func(t *testing.T) {
		// Spendable = 220 - 30 - 30 = 160 calls. Above Mid (109.2) but below High (218.4)!
		dec := EvaluateShadowWindowPolicy(ShadowWindowInput{
			Now:              now1700,
			BaselineModel:    "flash-next",
			BaselineBucket:   "google-flash",
			Buckets:          map[string]ShadowBucketState{"google-pro": makeBucket(220, 30, 30, "calls")},
			Candidates:       []ShadowCandidate{makeCand(true)},
			ForecastByBucket: map[string]DemandForecast{"google-pro": forecast1700},
		})
		if dec.Differs || dec.RecommendedModel != "flash-next" || dec.GuardRuling != "defer" {
			t.Fatalf("expected baseline hold under High uncertainty band, got %+v", dec)
		}
		if dec.StrandedUnits != 0 || math.Abs(dec.SpendableUnits-160.0) > 1e-9 {
			t.Fatalf("expected Stranded=0 Spendable=160, got %+v", dec)
		}
	})

	t.Run("17:00_with_eligible_work_and_surplus_above_high_band", func(t *testing.T) {
		// Spendable = 360 - 20 - 20 = 320 calls > High (218.4) -> 101.6 stranded over 3h.
		dec := EvaluateShadowWindowPolicy(ShadowWindowInput{
			Now:              now1700,
			BaselineModel:    "flash-next",
			BaselineBucket:   "google-flash",
			Buckets:          map[string]ShadowBucketState{"google-pro": makeBucket(360, 20, 20, "calls")},
			Candidates:       []ShadowCandidate{makeCand(true)},
			ForecastByBucket: map[string]DemandForecast{"google-pro": forecast1700},
		})
		if !dec.Differs || dec.RecommendedModel != "pro-next" || dec.GuardRuling != "grant" {
			t.Fatalf("expected switch at 17:00 with surplus above High band, got %+v", dec)
		}
		wantStranded := 320.0 - forecast1700.NaturalCallsHigh
		if math.Abs(dec.StrandedUnits-wantStranded) > 1e-6 {
			t.Fatalf("StrandedUnits = %.4f, want %.4f", dec.StrandedUnits, wantStranded)
		}
		if math.Abs(dec.RequiredRatePerHr-(wantStranded/3.0)) > 1e-6 {
			t.Fatalf("RequiredRatePerHr = %.4f, want %.4f", dec.RequiredRatePerHr, wantStranded/3.0)
		}
	})

	t.Run("17:00_without_eligible_work_holds_baseline", func(t *testing.T) {
		dec := EvaluateShadowWindowPolicy(ShadowWindowInput{
			Now:              now1700,
			BaselineModel:    "flash-next",
			BaselineBucket:   "google-flash",
			Buckets:          map[string]ShadowBucketState{"google-pro": makeBucket(360, 20, 20, "calls")},
			Candidates:       []ShadowCandidate{makeCand(false)},
			ForecastByBucket: map[string]DemandForecast{"google-pro": forecast1700},
		})
		if dec.Differs || dec.RecommendedModel != "flash-next" || dec.GuardRuling != "deny" || dec.Reason != "no_eligible_work" {
			t.Fatalf("expected deny no_eligible_work at 17:00 without eligible work, got %+v", dec)
		}
	})

	t.Run("19:25_with_eligible_work_recommends_switch", func(t *testing.T) {
		// Spendable = 180 - 20 - 10 = 150 calls > High (~36.4).
		dec := EvaluateShadowWindowPolicy(ShadowWindowInput{
			Now:              now1925,
			BaselineModel:    "flash-next",
			BaselineBucket:   "google-flash",
			Buckets:          map[string]ShadowBucketState{"google-pro": makeBucket(180, 20, 10, "calls")},
			Candidates:       []ShadowCandidate{makeCand(true)},
			ForecastByBucket: map[string]DemandForecast{"google-pro": forecast1925},
		})
		if !dec.Differs || dec.RecommendedModel != "pro-next" || dec.GuardRuling != "grant" {
			t.Fatalf("expected 19:25 switch with eligible work, got %+v", dec)
		}
		hoursLeft := resetAt.Sub(now1925).Hours()
		wantStranded := 150.0 - forecast1925.NaturalCallsHigh
		if math.Abs(dec.RequiredRatePerHr-(wantStranded/hoursLeft)) > 1e-6 {
			t.Fatalf("RequiredRatePerHr = %.4f, want %.4f", dec.RequiredRatePerHr, wantStranded/hoursLeft)
		}
	})

	t.Run("19:25_without_eligible_work_holds_baseline", func(t *testing.T) {
		dec := EvaluateShadowWindowPolicy(ShadowWindowInput{
			Now:              now1925,
			BaselineModel:    "flash-next",
			BaselineBucket:   "google-flash",
			Buckets:          map[string]ShadowBucketState{"google-pro": makeBucket(180, 20, 10, "calls")},
			Candidates:       []ShadowCandidate{makeCand(false)},
			ForecastByBucket: map[string]DemandForecast{"google-pro": forecast1925},
		})
		if dec.Differs || dec.RecommendedModel != "flash-next" || dec.GuardRuling != "deny" || dec.Reason != "no_eligible_work" {
			t.Fatalf("expected deny no_eligible_work at 19:25, got %+v", dec)
		}
	})

	t.Run("native_unit_enforcement_blocks_wtu_and_ranks_by_native_calls_not_pct", func(t *testing.T) {
		wtuDec := EvaluateShadowWindowPolicy(ShadowWindowInput{
			Now:              now1925,
			BaselineModel:    "flash-next",
			BaselineBucket:   "google-flash",
			Buckets:          map[string]ShadowBucketState{"google-pro": makeBucket(500000, 0, 0, "WTU")},
			Candidates:       []ShadowCandidate{makeCand(true)},
			ForecastByBucket: map[string]DemandForecast{"google-pro": forecast1925},
		})
		if wtuDec.Differs || wtuDec.GuardRuling != "deny" || wtuDec.Reason != "native_unit_mismatch" {
			t.Fatalf("expected WTU vs calls native_unit_mismatch deny, got %+v", wtuDec)
		}

		// Bucket A: 20% remaining (200/1000 calls) vs Bucket B: 60% remaining (60/100 calls).
		// Native units must choose Bucket A (200 calls > 60 calls) despite lower %.
		bucketA := ShadowBucketState{
			ResetAt: resetAt, BucketID: "bucket-large", Unit: "calls", Capacity: 1000,
			RemainingUnits: 200, Fresh: true, KnownDeadline: true,
		}
		bucketB := ShadowBucketState{
			ResetAt: resetAt, BucketID: "bucket-small", Unit: "calls", Capacity: 100,
			RemainingUnits: 60, Fresh: true, KnownDeadline: true,
		}
		dec := EvaluateShadowWindowPolicy(ShadowWindowInput{
			Now:           now1925,
			BaselineModel: "flash-lite",
			Buckets: map[string]ShadowBucketState{
				"bucket-large": bucketA,
				"bucket-small": bucketB,
			},
			Candidates: []ShadowCandidate{
				{ModelEnum: "flash-next", BucketID: "bucket-small", QualityEligible: true},
				{ModelEnum: "pro-next", BucketID: "bucket-large", QualityEligible: true},
			},
			ForecastByBucket: map[string]DemandForecast{
				"bucket-large": {NaturalCallsHigh: 30},
				"bucket-small": {NaturalCallsHigh: 30},
			},
		})
		if !dec.Differs || dec.RecommendedModel != "pro-next" || dec.RecommendedBucket != "bucket-large" {
			t.Fatalf("expected native units to prefer bucket-large (170 stranded vs 30 stranded), got %+v", dec)
		}
		if math.Abs(dec.StrandedUnits-170.0) > 1e-9 {
			t.Fatalf("StrandedUnits = %.4f, want 170.0", dec.StrandedUnits)
		}
	})

	t.Run("non_printable_unit_and_hard_pinned_baseline_fail_closed", func(t *testing.T) {
		badUnitDec := EvaluateShadowWindowPolicy(ShadowWindowInput{
			Now:              now1925,
			BaselineModel:    "flash-next",
			BaselineBucket:   "google-flash",
			Buckets:          map[string]ShadowBucketState{"google-pro": makeBucket(180, 20, 10, "calls\x01")},
			Candidates:       []ShadowCandidate{makeCand(true)},
			ForecastByBucket: map[string]DemandForecast{"google-pro": forecast1925},
		})
		if badUnitDec.Differs || badUnitDec.GuardRuling != "deny" {
			t.Fatalf("expected non-printable unit to fail closed with deny, got %+v", badUnitDec)
		}

		pinnedDec := EvaluateShadowWindowPolicy(ShadowWindowInput{
			Now:            now1925,
			BaselineModel:  "flash-next",
			BaselineBucket: "google-flash",
			Buckets:        map[string]ShadowBucketState{"google-pro": makeBucket(180, 20, 10, "calls")},
			Candidates: []ShadowCandidate{
				{ModelEnum: "flash-next", BucketID: "google-flash", HardPinned: true, QualityEligible: true},
				makeCand(true),
			},
			ForecastByBucket: map[string]DemandForecast{"google-pro": forecast1925},
		})
		if pinnedDec.Differs || pinnedDec.GuardRuling != "deny" || pinnedDec.Reason != "hard_pinned" {
			t.Fatalf("expected hard-pinned baseline to prevent switch, got %+v", pinnedDec)
		}

		// Same-bucket candidate sharing BaselineBucket (case-insensitive) must not trigger Differs=true.
		sameBucketDec := EvaluateShadowWindowPolicy(ShadowWindowInput{
			Now:            now1925,
			BaselineModel:  "pro-next",
			BaselineBucket: "GOOGLE-PRO",
			Buckets:        map[string]ShadowBucketState{"google-pro": makeBucket(180, 20, 10, "calls")},
			Candidates: []ShadowCandidate{
				{ModelEnum: "pro-next", BucketID: "google-pro", QualityEligible: true},
				{ModelEnum: "pro-other", BucketID: "google-pro", QualityEligible: true, SameWindow: true},
			},
			ForecastByBucket: map[string]DemandForecast{"google-pro": forecast1925},
		})
		if sameBucketDec.Differs {
			t.Fatalf("expected same-bucket candidate never to trigger Differs=true, got %+v", sameBucketDec)
		}
		if sameBucketDec.RecommendedModel != "pro-next" || sameBucketDec.RecommendedBucket != "GOOGLE-PRO" {
			t.Fatalf("expected baseline model/bucket preserved, got %+v", sameBucketDec)
		}
		if sameBucketDec.GuardRuling != "deny" || sameBucketDec.Reason != "same_bucket_as_baseline" {
			t.Fatalf("expected deny reason same_bucket_as_baseline, got %+v", sameBucketDec)
		}

		// Suppressing intra-bucket churn must still allow a valid cross-bucket surplus candidate.
		crossBucketDec := EvaluateShadowWindowPolicy(ShadowWindowInput{
			Now:            now1925,
			BaselineModel:  "flash-next",
			BaselineBucket: "google-flash",
			Buckets: map[string]ShadowBucketState{
				"google-flash": makeBucket(180, 20, 10, "calls"),
				"google-pro":   makeBucket(180, 20, 10, "calls"),
			},
			Candidates: []ShadowCandidate{
				{ModelEnum: "flash-next", BucketID: "google-flash", QualityEligible: true},
				{ModelEnum: "flash-lite", BucketID: "google-flash", QualityEligible: true, SameWindow: true},
				makeCand(true),
			},
			ForecastByBucket: map[string]DemandForecast{
				"google-flash": forecast1925,
				"google-pro":   forecast1925,
			},
		})
		if !crossBucketDec.Differs || crossBucketDec.GuardRuling != "grant" || crossBucketDec.RecommendedBucket != "google-pro" {
			t.Fatalf("expected cross-bucket grant despite same-bucket suppression, got %+v", crossBucketDec)
		}
	})
}
