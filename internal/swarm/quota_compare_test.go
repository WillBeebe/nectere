package swarm

import (
	"math"
	"reflect"
	"testing"
	"time"
)

func floatPtr(v float64) *float64 { return &v }

func TestQuotaCompareErrors(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Minute)
	reset := t1.Add(4 * time.Hour)

	basePrev := func() QuotaReport {
		return QuotaReport{
			SwarmID:    "swm-1",
			Harness:    "antigravity",
			ObservedAt: t0,
			Pools: []QuotaPool{{
				BucketID:     "pro",
				RemainingPct: floatPtr(80),
				ResetAt:      reset,
			}},
		}
	}
	baseCur := func() QuotaReport {
		staleSince := t0.Add(-time.Hour)
		return QuotaReport{
			SwarmID:    "swm-1",
			Harness:    "antigravity",
			ObservedAt: t1,
			Since:      &staleSince,
			Pools: []QuotaPool{{
				BucketID:     "pro",
				RemainingPct: floatPtr(75),
				ResetAt:      reset,
				DrawdownPP:   floatPtr(99),
				Comparison:   "stale",
			}},
		}
	}

	var nilReport *QuotaReport
	if err := nilReport.Compare(basePrev()); err == nil {
		t.Fatal("expected error for nil receiver")
	}

	cases := []struct {
		name string
		edit func(prev, cur *QuotaReport)
	}{
		{
			name: "foreign swarm",
			edit: func(prev, _ *QuotaReport) { prev.SwarmID = "swm-other" },
		},
		{
			name: "missing current swarm",
			edit: func(_, cur *QuotaReport) { cur.SwarmID = "   " },
		},
		{
			name: "missing previous swarm",
			edit: func(prev, _ *QuotaReport) { prev.SwarmID = "" },
		},
		{
			name: "foreign harness",
			edit: func(prev, _ *QuotaReport) { prev.Harness = "codex" },
		},
		{
			name: "missing current harness",
			edit: func(_, cur *QuotaReport) { cur.Harness = "" },
		},
		{
			name: "missing previous harness",
			edit: func(prev, _ *QuotaReport) { prev.Harness = "  " },
		},
		{
			name: "missing current observed_at",
			edit: func(_, cur *QuotaReport) { cur.ObservedAt = time.Time{} },
		},
		{
			name: "missing previous observed_at",
			edit: func(prev, _ *QuotaReport) { prev.ObservedAt = time.Time{} },
		},
		{
			name: "reversed timestamps",
			edit: func(prev, cur *QuotaReport) {
				prev.ObservedAt = t1
				cur.ObservedAt = t0
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			prev := basePrev()
			cur := baseCur()
			tc.edit(&prev, &cur)

			if err := cur.Compare(prev); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if cur.Since != nil {
				t.Fatalf("expected stale Since to be cleared on error, got %v", cur.Since)
			}
			if cur.Pools[0].DrawdownPP != nil || cur.Pools[0].Comparison != "" {
				t.Fatalf("expected stale pool comparison fields to be cleared, got drawdown=%v comparison=%q", cur.Pools[0].DrawdownPP, cur.Pools[0].Comparison)
			}
		})
	}
}

func TestQuotaCompareExactAndZeroDelta(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	t1 := t0.Add(15 * time.Minute)
	resetUTC := t1.Add(3 * time.Hour)
	pst := time.FixedZone("PST", -8*3600)
	resetPST := resetUTC.In(pst)

	prev := QuotaReport{
		SwarmID:    "swm-1",
		Harness:    "Codex",
		ObservedAt: t0,
		Pools: []QuotaPool{
			{
				BucketID:     "bucket-5h",
				Models:       []QuotaModel{{ID: "model-a", Label: "A"}},
				RemainingPct: floatPtr(82.5),
				ResetAt:      resetUTC,
				Window:       "5h",
				Unit:         "WTU",
			},
			{
				BucketID:     "bucket-7d",
				Models:       []QuotaModel{{ID: "model-a", Label: "A"}},
				RemainingPct: floatPtr(40.0),
				ResetAt:      resetUTC,
				Window:       "7d",
				Unit:         "wtu",
			},
			{
				BucketID:     "bucket-full-drain",
				RemainingPct: floatPtr(100.0),
				ResetAt:      resetUTC,
			},
			{
				BucketID:     "bucket-neg-zero",
				RemainingPct: floatPtr(math.Copysign(0, -1)),
				ResetAt:      resetUTC,
			},
		},
	}

	cur := QuotaReport{
		SwarmID:    "swm-1",
		Harness:    "codex",
		ObservedAt: t1,
		Pools: []QuotaPool{
			{
				BucketID:     "bucket-5h",
				Models:       []QuotaModel{{ID: "model-a", Label: "A"}},
				RemainingPct: floatPtr(70.0),
				ResetAt:      resetPST,
				Window:       "5H",
				Unit:         "wtu",
			},
			{
				BucketID:     "bucket-7d",
				Models:       []QuotaModel{{ID: "model-a", Label: "A"}},
				RemainingPct: floatPtr(40.0),
				ResetAt:      resetUTC,
				Window:       "7D",
				Unit:         "WTU",
			},
			{
				BucketID:     "bucket-full-drain",
				RemainingPct: floatPtr(0.0),
				ResetAt:      resetUTC,
			},
			{
				BucketID:     "bucket-neg-zero",
				RemainingPct: floatPtr(0.0),
				ResetAt:      resetUTC,
			},
		},
	}

	if err := cur.Compare(prev); err != nil {
		t.Fatalf("Compare returned unexpected error: %v", err)
	}
	if cur.Since == nil || !cur.Since.Equal(t0) {
		t.Fatalf("expected Since=%v, got %v", t0, cur.Since)
	}

	wantDeltas := []float64{12.5, 0.0, 100.0, 0.0}
	for i, want := range wantDeltas {
		p := cur.Pools[i]
		if p.DrawdownPP == nil {
			t.Fatalf("pool %q: expected drawdown %v, got nil (comparison=%q)", p.BucketID, want, p.Comparison)
		}
		if *p.DrawdownPP != want {
			t.Fatalf("pool %q: expected drawdown %v, got %v", p.BucketID, want, *p.DrawdownPP)
		}
		if want == 0 && math.Signbit(*p.DrawdownPP) {
			t.Fatalf("pool %q: expected +0.0, got -0.0", p.BucketID)
		}
		if p.Comparison == "" {
			t.Fatalf("pool %q: expected non-empty Comparison reason", p.BucketID)
		}
	}

	// Equal ObservedAt timestamps are allowed (not reversed) and yield observed zero.
	sameTime := cur
	sameTime.Pools = []QuotaPool{{
		BucketID:     "bucket-7d",
		RemainingPct: floatPtr(40.0),
		ResetAt:      resetUTC,
		Window:       "7d",
		Unit:         "WTU",
	}}
	sameTime.ObservedAt = t0
	if err := sameTime.Compare(prev); err != nil {
		t.Fatalf("expected equal timestamps to succeed, got %v", err)
	}
	if sameTime.Pools[0].DrawdownPP == nil || *sameTime.Pools[0].DrawdownPP != 0 {
		t.Fatalf("expected observed zero drawdown at equal timestamp, got %v (%q)", sameTime.Pools[0].DrawdownPP, sameTime.Pools[0].Comparison)
	}
}

func TestQuotaCompareInferredChangedBucketID(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	t1 := t0.Add(5 * time.Minute)
	reset := t1.Add(2 * time.Hour)

	prev := QuotaReport{
		SwarmID:    "swm-1",
		Harness:    "antigravity",
		ObservedAt: t0,
		Pools: []QuotaPool{
			{
				BucketID:     "inferred:80.0:2026-12-14T03:05:00Z",
				Inferred:     true,
				Models:       []QuotaModel{{ID: "gemini-pro", Label: "Pro (Old)"}, {ID: "gemini-pro-exp", Label: "Pro Exp"}},
				RemainingPct: floatPtr(80.0),
				ResetAt:      reset,
			},
			{
				BucketID:     "inferred:100.0:2026-12-14T03:05:00Z",
				Inferred:     true,
				Models:       []QuotaModel{{ID: "gemini-flash", Label: "Flash"}},
				RemainingPct: floatPtr(100.0),
				ResetAt:      reset,
			},
			{
				BucketID:     "provider-explicit",
				Inferred:     false,
				Models:       []QuotaModel{{ID: "explicit-only", Label: "Explicit"}},
				RemainingPct: floatPtr(50.0),
				ResetAt:      reset,
			},
		},
	}

	cur := QuotaReport{
		SwarmID:    "swm-1",
		Harness:    "antigravity",
		ObservedAt: t1,
		Pools: []QuotaPool{
			{
				BucketID:     "inferred:62.5:2026-12-14T03:05:00Z",
				Inferred:     true,
				Models:       []QuotaModel{{ID: "gemini-pro", Label: "Pro (Renamed)"}, {ID: "gemini-pro-new", Label: "Pro New"}},
				RemainingPct: floatPtr(62.5),
				ResetAt:      reset,
			},
			{
				BucketID:     "inferred:100.0:2026-12-14T03:05:00Z",
				Inferred:     true,
				Models:       []QuotaModel{{ID: "gemini-flash", Label: "Flash"}},
				RemainingPct: floatPtr(100.0),
				ResetAt:      reset,
			},
			{
				// Inferred pool must not cross-match a non-inferred previous pool.
				BucketID:     "inferred:40.0:2026-12-14T03:05:00Z",
				Inferred:     true,
				Models:       []QuotaModel{{ID: "explicit-only", Label: "Explicit"}},
				RemainingPct: floatPtr(40.0),
				ResetAt:      reset,
			},
			{
				// Inferred pool without model IDs cannot be matched.
				BucketID:     "inferred:100.0:empty",
				Inferred:     true,
				Models:       []QuotaModel{{ID: "   ", Label: "Blank"}},
				RemainingPct: floatPtr(100.0),
				ResetAt:      reset,
			},
		},
	}

	if err := cur.Compare(prev); err != nil {
		t.Fatalf("Compare returned error: %v", err)
	}

	if cur.Pools[0].DrawdownPP == nil || *cur.Pools[0].DrawdownPP != 17.5 {
		t.Fatalf("expected changed inferred bucket ID to match with drawdown 17.5, got %v (%q)", cur.Pools[0].DrawdownPP, cur.Pools[0].Comparison)
	}
	if cur.Pools[1].DrawdownPP == nil || *cur.Pools[1].DrawdownPP != 0.0 {
		t.Fatalf("expected inferred pool observed zero drawdown, got %v (%q)", cur.Pools[1].DrawdownPP, cur.Pools[1].Comparison)
	}
	if cur.Pools[2].DrawdownPP != nil || cur.Pools[2].Comparison != "no previous pool" {
		t.Fatalf("expected inferred pool not to match non-inferred pool, got drawdown=%v comparison=%q", cur.Pools[2].DrawdownPP, cur.Pools[2].Comparison)
	}
	if cur.Pools[3].DrawdownPP != nil || cur.Pools[3].Comparison != "missing model ids" {
		t.Fatalf("expected missing model ids reason, got drawdown=%v comparison=%q", cur.Pools[3].DrawdownPP, cur.Pools[3].Comparison)
	}
}

func TestQuotaCompareAmbiguity(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	t1 := t0.Add(5 * time.Minute)
	reset := t1.Add(2 * time.Hour)

	t.Run("inferred split", func(t *testing.T) {
		prev := QuotaReport{
			SwarmID:    "swm-1",
			Harness:    "antigravity",
			ObservedAt: t0,
			Pools: []QuotaPool{{
				BucketID:     "inferred:100",
				Inferred:     true,
				Models:       []QuotaModel{{ID: "m1"}, {ID: "m2"}},
				RemainingPct: floatPtr(100),
				ResetAt:      reset,
			}},
		}
		cur := QuotaReport{
			SwarmID:    "swm-1",
			Harness:    "antigravity",
			ObservedAt: t1,
			Pools: []QuotaPool{
				{BucketID: "inferred:80", Inferred: true, Models: []QuotaModel{{ID: "m1"}}, RemainingPct: floatPtr(80), ResetAt: reset},
				{BucketID: "inferred:100", Inferred: true, Models: []QuotaModel{{ID: "m2"}}, RemainingPct: floatPtr(100), ResetAt: reset},
			},
		}
		if err := cur.Compare(prev); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		for i, p := range cur.Pools {
			if p.DrawdownPP != nil || p.Comparison != "ambiguous split" {
				t.Fatalf("pool %d: expected nil drawdown and ambiguous split, got drawdown=%v comparison=%q", i, p.DrawdownPP, p.Comparison)
			}
		}
	})

	t.Run("inferred merge", func(t *testing.T) {
		prev := QuotaReport{
			SwarmID:    "swm-1",
			Harness:    "antigravity",
			ObservedAt: t0,
			Pools: []QuotaPool{
				{BucketID: "inferred:80", Inferred: true, Models: []QuotaModel{{ID: "m1"}}, RemainingPct: floatPtr(80), ResetAt: reset},
				{BucketID: "inferred:90", Inferred: true, Models: []QuotaModel{{ID: "m2"}}, RemainingPct: floatPtr(90), ResetAt: reset},
			},
		}
		cur := QuotaReport{
			SwarmID:    "swm-1",
			Harness:    "antigravity",
			ObservedAt: t1,
			Pools: []QuotaPool{{
				BucketID:     "inferred:70",
				Inferred:     true,
				Models:       []QuotaModel{{ID: "m1"}, {ID: "m2"}},
				RemainingPct: floatPtr(70),
				ResetAt:      reset,
			}},
		}
		if err := cur.Compare(prev); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cur.Pools[0].DrawdownPP != nil || cur.Pools[0].Comparison != "ambiguous merge" {
			t.Fatalf("expected ambiguous merge, got drawdown=%v comparison=%q", cur.Pools[0].DrawdownPP, cur.Pools[0].Comparison)
		}
	})

	t.Run("inferred merge and split chain", func(t *testing.T) {
		prev := QuotaReport{
			SwarmID:    "swm-1",
			Harness:    "antigravity",
			ObservedAt: t0,
			Pools: []QuotaPool{
				{BucketID: "inferred:a", Inferred: true, Models: []QuotaModel{{ID: "m1"}, {ID: "m2"}}, RemainingPct: floatPtr(80), ResetAt: reset},
				{BucketID: "inferred:b", Inferred: true, Models: []QuotaModel{{ID: "m3"}}, RemainingPct: floatPtr(90), ResetAt: reset},
			},
		}
		cur := QuotaReport{
			SwarmID:    "swm-1",
			Harness:    "antigravity",
			ObservedAt: t1,
			Pools: []QuotaPool{
				{BucketID: "inferred:c", Inferred: true, Models: []QuotaModel{{ID: "m1"}, {ID: "m3"}}, RemainingPct: floatPtr(70), ResetAt: reset},
				{BucketID: "inferred:d", Inferred: true, Models: []QuotaModel{{ID: "m2"}}, RemainingPct: floatPtr(75), ResetAt: reset},
			},
		}
		if err := cur.Compare(prev); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cur.Pools[0].DrawdownPP != nil || cur.Pools[0].Comparison != "ambiguous merge/split" {
			t.Fatalf("pool 0: expected ambiguous merge/split, got drawdown=%v comparison=%q", cur.Pools[0].DrawdownPP, cur.Pools[0].Comparison)
		}
		if cur.Pools[1].DrawdownPP != nil || cur.Pools[1].Comparison != "ambiguous split" {
			t.Fatalf("pool 1: expected ambiguous split, got drawdown=%v comparison=%q", cur.Pools[1].DrawdownPP, cur.Pools[1].Comparison)
		}
	})

	t.Run("non-inferred duplicate and missing bucket IDs", func(t *testing.T) {
		prev := QuotaReport{
			SwarmID:    "swm-1",
			Harness:    "codex",
			ObservedAt: t0,
			Pools: []QuotaPool{
				{BucketID: "dup-prev", RemainingPct: floatPtr(80), ResetAt: reset},
				{BucketID: "dup-prev", RemainingPct: floatPtr(70), ResetAt: reset},
				{BucketID: "dup-cur", RemainingPct: floatPtr(90), ResetAt: reset},
			},
		}
		cur := QuotaReport{
			SwarmID:    "swm-1",
			Harness:    "codex",
			ObservedAt: t1,
			Pools: []QuotaPool{
				{BucketID: "dup-prev", RemainingPct: floatPtr(60), ResetAt: reset},
				{BucketID: "dup-cur", RemainingPct: floatPtr(85), ResetAt: reset},
				{BucketID: "dup-cur", RemainingPct: floatPtr(80), ResetAt: reset},
				{BucketID: "   ", RemainingPct: floatPtr(50), ResetAt: reset},
			},
		}
		if err := cur.Compare(prev); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		wantReasons := []string{
			"ambiguous bucket match",
			"ambiguous bucket match",
			"ambiguous bucket match",
			"missing bucket id",
		}
		for i, want := range wantReasons {
			if cur.Pools[i].DrawdownPP != nil || cur.Pools[i].Comparison != want {
				t.Fatalf("pool %d: expected nil drawdown and %q, got drawdown=%v comparison=%q", i, want, cur.Pools[i].DrawdownPP, cur.Pools[i].Comparison)
			}
		}
	})
}

func TestQuotaCompareIncomparableConditions(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Minute)
	futureReset := t1.Add(2 * time.Hour)

	cases := []struct {
		name       string
		prevPool   *QuotaPool
		curPool    QuotaPool
		wantReason string
	}{
		{
			name:       "no previous pool",
			prevPool:   nil,
			curPool:    QuotaPool{BucketID: "new", RemainingPct: floatPtr(80), ResetAt: futureReset},
			wantReason: "no previous pool",
		},
		{
			name:       "incompatible unit",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: futureReset, Unit: "WTU"},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: futureReset, Unit: "tokens"},
			wantReason: "incompatible unit",
		},
		{
			name:       "one-sided missing unit",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: futureReset, Unit: "WTU"},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: futureReset, Unit: ""},
			wantReason: "incompatible unit",
		},
		{
			name:       "incompatible window",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: futureReset, Window: "5h"},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: futureReset, Window: "7d"},
			wantReason: "incompatible window",
		},
		{
			name:       "one-sided missing window",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: futureReset, Window: ""},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: futureReset, Window: "5h"},
			wantReason: "incompatible window",
		},
		{
			name:       "missing current remaining pct",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: futureReset},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: nil, ResetAt: futureReset},
			wantReason: "missing remaining pct",
		},
		{
			name:       "missing previous remaining pct",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: nil, ResetAt: futureReset},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: futureReset},
			wantReason: "missing remaining pct",
		},
		{
			name:       "negative remaining pct",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: futureReset},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(-1), ResetAt: futureReset},
			wantReason: "invalid remaining pct",
		},
		{
			name:       "over 100 remaining pct",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(100.1), ResetAt: futureReset},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: futureReset},
			wantReason: "invalid remaining pct",
		},
		{
			name:       "NaN remaining pct",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(math.NaN()), ResetAt: futureReset},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: futureReset},
			wantReason: "invalid remaining pct",
		},
		{
			name:       "Inf remaining pct",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: futureReset},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(math.Inf(1)), ResetAt: futureReset},
			wantReason: "invalid remaining pct",
		},
		{
			name:       "missing current reset time",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: futureReset},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70)},
			wantReason: "missing reset time",
		},
		{
			name:       "missing previous reset time",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80)},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: futureReset},
			wantReason: "missing reset time",
		},
		{
			name:       "quota reset moved forward with higher pct",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(30), ResetAt: futureReset},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(100), ResetAt: futureReset.Add(5 * time.Hour)},
			wantReason: "quota reset",
		},
		{
			name:       "quota reset moved forward with lower pct",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: futureReset},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: futureReset.Add(5 * time.Hour)},
			wantReason: "quota reset",
		},
		{
			name:       "reset time moved backward",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: futureReset},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: futureReset.Add(-1 * time.Minute)},
			wantReason: "reset time changed",
		},
		{
			name:       "reset time passed before observed_at",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: t1.Add(-1 * time.Second)},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: t1.Add(-1 * time.Second)},
			wantReason: "reset time passed",
		},
		{
			name:       "reset time equal to observed_at",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(80), ResetAt: t1},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(70), ResetAt: t1},
			wantReason: "reset time passed",
		},
		{
			name:       "replenished within same window",
			prevPool:   &QuotaPool{BucketID: "b", RemainingPct: floatPtr(60), ResetAt: futureReset},
			curPool:    QuotaPool{BucketID: "b", RemainingPct: floatPtr(75), ResetAt: futureReset},
			wantReason: "quota replenished",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			prev := QuotaReport{
				SwarmID:    "swm-1",
				Harness:    "claude",
				ObservedAt: t0,
			}
			if tc.prevPool != nil {
				prev.Pools = []QuotaPool{*tc.prevPool}
			}
			cur := QuotaReport{
				SwarmID:    "swm-1",
				Harness:    "claude",
				ObservedAt: t1,
				Pools:      []QuotaPool{tc.curPool},
			}
			if err := cur.Compare(prev); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if cur.Since == nil || !cur.Since.Equal(t0) {
				t.Fatalf("expected Since=%v, got %v", t0, cur.Since)
			}
			if cur.Pools[0].DrawdownPP != nil {
				t.Fatalf("expected nil DrawdownPP, got %v", *cur.Pools[0].DrawdownPP)
			}
			if cur.Pools[0].Comparison != tc.wantReason {
				t.Fatalf("expected Comparison=%q, got %q", tc.wantReason, cur.Pools[0].Comparison)
			}
		})
	}
}

func TestQuotaCompareClearsOldFieldsAndNoSideEffectsOnPrevious(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Minute)
	reset := t1.Add(3 * time.Hour)
	oldSince := t0.Add(-2 * time.Hour)

	prevSince := t0.Add(-time.Hour)
	prev := QuotaReport{
		SwarmID:    "swm-1",
		Harness:    "antigravity",
		ObservedAt: t0,
		Since:      &prevSince,
		Pools: []QuotaPool{
			{
				BucketID:     "inferred:80",
				Inferred:     true,
				Models:       []QuotaModel{{ID: "m2"}, {ID: "m1"}},
				RemainingPct: floatPtr(80),
				ResetAt:      reset,
				DrawdownPP:   floatPtr(5),
				Comparison:   "prior",
			},
		},
	}
	prevSnapshot := QuotaReport{
		SwarmID:    prev.SwarmID,
		Harness:    prev.Harness,
		ObservedAt: prev.ObservedAt,
		Since:      func() *time.Time { v := *prev.Since; return &v }(),
		Pools: []QuotaPool{
			{
				BucketID:     prev.Pools[0].BucketID,
				Inferred:     prev.Pools[0].Inferred,
				Models:       append([]QuotaModel(nil), prev.Pools[0].Models...),
				RemainingPct: floatPtr(*prev.Pools[0].RemainingPct),
				ResetAt:      prev.Pools[0].ResetAt,
				DrawdownPP:   floatPtr(*prev.Pools[0].DrawdownPP),
				Comparison:   prev.Pools[0].Comparison,
			},
		},
	}

	cur := QuotaReport{
		SwarmID:    "swm-1",
		Harness:    "antigravity",
		ObservedAt: t1,
		Since:      &oldSince,
		Pools: []QuotaPool{
			{
				BucketID:     "inferred:72",
				Inferred:     true,
				Models:       []QuotaModel{{ID: "m1"}},
				RemainingPct: floatPtr(72),
				ResetAt:      reset,
				DrawdownPP:   floatPtr(99),
				Comparison:   "stale-matched",
			},
			{
				BucketID:     "orphan",
				RemainingPct: floatPtr(50),
				ResetAt:      reset,
				DrawdownPP:   floatPtr(42),
				Comparison:   "stale-unmatched",
			},
		},
	}

	if err := cur.Compare(prev); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cur.Since == nil || !cur.Since.Equal(t0) {
		t.Fatalf("expected Since=%v, got %v", t0, cur.Since)
	}
	if cur.Pools[0].DrawdownPP == nil || *cur.Pools[0].DrawdownPP != 8 {
		t.Fatalf("expected updated drawdown 8, got %v (%q)", cur.Pools[0].DrawdownPP, cur.Pools[0].Comparison)
	}
	if cur.Pools[1].DrawdownPP != nil || cur.Pools[1].Comparison != "no previous pool" {
		t.Fatalf("expected stale drawdown cleared on unmatched pool, got drawdown=%v comparison=%q", cur.Pools[1].DrawdownPP, cur.Pools[1].Comparison)
	}
	if !reflect.DeepEqual(prev, prevSnapshot) {
		t.Fatalf("previous report was mutated:\ngot:  %+v\nwant: %+v", prev, prevSnapshot)
	}
}
