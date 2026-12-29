package training

import (
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

func TestStarterSplitChronologicalCutoffsPurgeAndInvariance(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)

	// 10 chronological roots: 6 train, 2 val, 2 test; plus 2 boundary-spanning roots to purge:
	// - root 0..5 end <= base+6h (trainCutoff = base+6h)
	// - root_span_t1 starts at base+5h30m and ends at base+6h30m (spans trainCutoff=base+6h)
	// - root 6..7 in [base+6h, base+8h] (valCutoff = base+8h)
	// - root_span_t2 starts at base+7h30m and ends at base+8h30m (spans valCutoff=base+8h)
	// - root 8..9 start >= base+8h
	var rows []StarterObservationRow
	for i := 0; i < 10; i++ {
		st := base.Add(time.Duration(i) * time.Hour)
		en := st.Add(45 * time.Minute)
		rk := "rt_" + string(rune('a'+i))
		for k := 0; k < 2; k++ {
			rows = append(rows,
				StarterObservationRow{
					RootKey:        rk,
					TaskKey:        "tk_dur_" + string(rune('0'+k)),
					RootStartedUTC: st,
					RootEndedUTC:   en,
					Specialist:     startermemoria.SpecialistDuration,
					Context:        (i + k) % startermemoria.DurationContexts,
					Outcome:        (i + k) % startermemoria.DurationClasses,
					LabelKnown:     true,
					Source:         "swarm_history",
				},
				StarterObservationRow{
					RootKey:        rk,
					TaskKey:        "tk_rw_" + string(rune('0'+k)),
					RootStartedUTC: st,
					RootEndedUTC:   en,
					Specialist:     startermemoria.SpecialistReworkRisk,
					Context:        (i + k) % startermemoria.ReworkRiskContexts,
					Outcome:        (i + k) % startermemoria.ReworkRiskClasses,
					LabelKnown:     true,
					Source:         "exposure_record",
				},
			)
		}
	}

	// Inject boundary-spanning roots (plus child/retry tasks sharing same RootKey).
	rows = append(rows,
		StarterObservationRow{
			RootKey:        "rt_span_t1",
			TaskKey:        "tk_child_1",
			RootStartedUTC: base.Add(5*time.Hour + 30*time.Minute),
			RootEndedUTC:   base.Add(6*time.Hour + 30*time.Minute),
			Specialist:     startermemoria.SpecialistDuration,
			Context:        0,
			Outcome:        1,
			LabelKnown:     true,
			Source:         "swarm_history",
		},
		StarterObservationRow{
			RootKey:        "rt_span_t2",
			TaskKey:        "tk_child_2",
			RootStartedUTC: base.Add(7*time.Hour + 30*time.Minute),
			RootEndedUTC:   base.Add(8*time.Hour + 30*time.Minute),
			Specialist:     startermemoria.SpecialistReworkRisk,
			Context:        3,
			Outcome:        1,
			LabelKnown:     true,
			Source:         "exposure_record",
		},
	)

	// Freeze explicit 60/20/20 chronological cutoffs at +6h and +8h, and verify invariance under shuffling.
	opts := StarterSplitOptions{
		DatasetID:      "starter-chrono-fixture",
		SourceClass:    StarterSourceReleaseEligible,
		TrainCutoffUTC: base.Add(6 * time.Hour),
		ValCutoffUTC:   base.Add(8 * time.Hour),
	}

	res1, err := BuildStarterSplit(rows, opts)
	if err != nil {
		t.Fatalf("BuildStarterSplit: %v", err)
	}
	if !res1.Manifest.ReleaseEligible || res1.Manifest.SourceClass != StarterSourceReleaseEligible {
		t.Fatalf("expected release-eligible manifest, got %+v", res1.Manifest)
	}
	if res1.Manifest.Exclusions.BoundarySpanningPurged != 2 {
		t.Fatalf("expected 2 boundary-spanning roots purged, got %d", res1.Manifest.Exclusions.BoundarySpanningPurged)
	}
	if res1.Train.DistinctRoots != 6 || res1.Validation.DistinctRoots != 2 || res1.Test.DistinctRoots != 2 {
		t.Fatalf("expected 6/2/2 split, got %d/%d/%d", res1.Train.DistinctRoots, res1.Validation.DistinctRoots, res1.Test.DistinctRoots)
	}

	// Verify strict no-root-overlap and no-future-leakage.
	trainRoots := collectRootSet(res1.Train.Rows)
	valRoots := collectRootSet(res1.Validation.Rows)
	testRoots := collectRootSet(res1.Test.Rows)
	for r := range trainRoots {
		if valRoots[r] || testRoots[r] {
			t.Fatalf("root overlap detected for %q", r)
		}
	}
	for r := range valRoots {
		if testRoots[r] {
			t.Fatalf("root overlap detected between val and test for %q", r)
		}
	}
	if trainRoots["rt_span_t1"] || valRoots["rt_span_t1"] || testRoots["rt_span_t1"] {
		t.Fatal("boundary-spanning root rt_span_t1 survived into split")
	}
	if trainRoots["rt_span_t2"] || valRoots["rt_span_t2"] || testRoots["rt_span_t2"] {
		t.Fatal("boundary-spanning root rt_span_t2 survived into split")
	}

	b := res1.Manifest.CohortBoundaries
	if b.Train.MaxEndedUTC.After(b.TrainCutoffUTC) {
		t.Fatalf("future leak in train: max_ended=%v > train_cutoff=%v", b.Train.MaxEndedUTC, b.TrainCutoffUTC)
	}
	if b.Validation.MinStartedUTC.Before(b.TrainCutoffUTC) || b.Validation.MaxEndedUTC.After(b.ValCutoffUTC) {
		t.Fatalf("future leak in validation: window=[%v,%v] outside [%v,%v]",
			b.Validation.MinStartedUTC, b.Validation.MaxEndedUTC, b.TrainCutoffUTC, b.ValCutoffUTC)
	}
	if b.Test.MinStartedUTC.Before(b.ValCutoffUTC) {
		t.Fatalf("future leak in test: min_started=%v < val_cutoff=%v", b.Test.MinStartedUTC, b.ValCutoffUTC)
	}

	// Verify carried-forward annotations on unmeasured tables.
	if !res1.Manifest.AggregateSupport.EligibilityWake.CarriedForward ||
		res1.Manifest.AggregateSupport.EligibilityWake.CarriedForwardReason != CarriedForwardNoDirectLabels {
		t.Fatalf("expected eligibility_wake carried forward, got %+v", res1.Manifest.AggregateSupport.EligibilityWake)
	}
	if !res1.Manifest.AggregateSupport.TaperCache.CarriedForward ||
		res1.Manifest.AggregateSupport.TaperCache.CarriedForwardReason != CarriedForwardNoDirectLabels {
		t.Fatalf("expected taper_cache carried forward, got %+v", res1.Manifest.AggregateSupport.TaperCache)
	}

	// Permute input order repeatedly and verify exact canonical byte & digest invariance.
	canon1, err := res1.Manifest.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}
	parsed1, err := ParseStarterSplitManifestJSON(canon1)
	if err != nil {
		t.Fatalf("ParseStarterSplitManifestJSON: %v", err)
	}
	if parsed1.ManifestSHA256 != res1.Manifest.ManifestSHA256 {
		t.Fatalf("round-trip digest mismatch: %q vs %q", parsed1.ManifestSHA256, res1.Manifest.ManifestSHA256)
	}

	rng := rand.New(rand.NewPCG(20261226, 42))
	for trial := 0; trial < 5; trial++ {
		shuffled := slices.Clone(rows)
		rng.Shuffle(len(shuffled), func(i, j int) {
			shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
		})
		res2, err := BuildStarterSplit(shuffled, opts)
		if err != nil {
			t.Fatalf("shuffled BuildStarterSplit[%d]: %v", trial, err)
		}
		canon2, err := res2.Manifest.CanonicalBytes()
		if err != nil {
			t.Fatalf("shuffled CanonicalBytes[%d]: %v", trial, err)
		}
		if string(canon1) != string(canon2) {
			t.Fatalf("ordering invariance violated on shuffle %d:\nwant=%s\ngot=%s", trial, string(canon1), string(canon2))
		}
		if res1.Manifest.InputDigest != res2.Manifest.InputDigest {
			t.Fatalf("input digest changed on shuffle %d: %q vs %q", trial, res1.Manifest.InputDigest, res2.Manifest.InputDigest)
		}
	}

	// Tamper check on sealed manifest.
	tampered := append([]byte(nil), canon1...)
	tampered = []byte(strings.Replace(string(tampered), `"starter-chrono-fixture"`, `"starter-tamper-fixture"`, 1))
	if _, err := ParseStarterSplitManifestJSON(tampered); !errors.Is(err, ErrStarterManifestDigest) {
		t.Fatalf("expected ErrStarterManifestDigest on tampered manifest, got %v", err)
	}
}

func TestStarterSplitAuto602020AndTieBreakSorting(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)

	// 10 roots with tie on root_started_utc at index 6/7 to verify stable private key tie-break.
	var rows []StarterObservationRow
	for i := 0; i < 10; i++ {
		st := base.Add(time.Duration(i) * time.Hour)
		if i == 7 {
			st = base.Add(6 * time.Hour) // same start as i=6
		}
		en := st.Add(30 * time.Minute)
		rk := "rt_" + string(rune('a'+i))
		rows = append(rows, StarterObservationRow{
			RootKey:        rk,
			TaskKey:        "tk_1",
			RootStartedUTC: st,
			RootEndedUTC:   en,
			Specialist:     startermemoria.SpecialistDuration,
			Context:        0,
			Outcome:        0,
			LabelKnown:     true,
			Source:         "swarm_history",
		})
	}

	res, err := BuildStarterSplit(rows, StarterSplitOptions{
		SourceClass: StarterSourceLocalOnly,
	})
	if err != nil {
		t.Fatalf("BuildStarterSplit auto: %v", err)
	}
	if res.Train.DistinctRoots != 6 || res.Validation.DistinctRoots != 2 || res.Test.DistinctRoots != 2 {
		t.Fatalf("expected automatic 6/2/2 chronological split, got %d/%d/%d",
			res.Train.DistinctRoots, res.Validation.DistinctRoots, res.Test.DistinctRoots)
	}
	// Verify local-only propagation through every single output layer.
	assertLocalOnlyPropagated(t, res)
}

func TestStarterSplitUnitMassWeightingDedupUnknownsAndConflicts(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC)

	// Root A has 10 duration tasks (each weight 0.1 -> total 1.0).
	// Root B has 1 duration task (weight 1.0 -> total 1.0) plus 1 duplicate fact (must NOT become 2.0)
	// plus 1 unknown rework label (must be excluded, NOT counted as negative).
	// Root C has 1 duration task with missing timestamp (excluded).
	var rows []StarterObservationRow
	for i := 0; i < 10; i++ {
		rows = append(rows, StarterObservationRow{
			RootKey:        "rt_big",
			TaskKey:        "tk_" + string(rune('a'+i)),
			RootStartedUTC: base,
			RootEndedUTC:   base.Add(20 * time.Minute),
			Specialist:     startermemoria.SpecialistDuration,
			Context:        2,
			Outcome:        1,
			LabelKnown:     true,
			Source:         "swarm_history",
		})
	}
	rows = append(rows,
		StarterObservationRow{
			RootKey:        "rt_small",
			TaskKey:        "tk_only",
			RootStartedUTC: base.Add(time.Hour),
			RootEndedUTC:   base.Add(80 * time.Minute),
			Specialist:     startermemoria.SpecialistDuration,
			Context:        2,
			Outcome:        0,
			LabelKnown:     true,
			Source:         "swarm_history",
		},
		// Exact duplicate fact from second source (must dedup before weighting).
		StarterObservationRow{
			RootKey:        "rt_small",
			TaskKey:        "tk_only",
			RootStartedUTC: base.Add(time.Hour),
			RootEndedUTC:   base.Add(80 * time.Minute),
			Specialist:     startermemoria.SpecialistDuration,
			Context:        2,
			Outcome:        0,
			LabelKnown:     true,
			Source:         "local_events",
		},
		// Unknown rework verdict (absence of verdict must NOT count as negative).
		StarterObservationRow{
			RootKey:        "rt_small",
			TaskKey:        "tk_only",
			RootStartedUTC: base.Add(time.Hour),
			RootEndedUTC:   base.Add(80 * time.Minute),
			Specialist:     startermemoria.SpecialistReworkRisk,
			Context:        1,
			Outcome:        0,
			LabelKnown:     false,
			Source:         "swarm_history",
		},
		// Missing root timestamp -> excluded cleanly.
		StarterObservationRow{
			RootKey:    "rt_notime",
			TaskKey:    "tk_x",
			Specialist: startermemoria.SpecialistDuration,
			Context:    0,
			Outcome:    0,
			LabelKnown: true,
			Source:     "swarm_history",
		},
		// Missing lineage -> excluded cleanly.
		StarterObservationRow{
			RootKey:        "",
			TaskKey:        "tk_orphan",
			RootStartedUTC: base,
			RootEndedUTC:   base.Add(10 * time.Minute),
			Specialist:     startermemoria.SpecialistDuration,
			Context:        0,
			Outcome:        0,
			LabelKnown:     true,
			Source:         "swarm_history",
		},
	)

	res, err := BuildStarterSplit(rows, StarterSplitOptions{
		SourceClass:    StarterSourceLocalOnly,
		TrainCutoffUTC: base.Add(3 * time.Hour),
		ValCutoffUTC:   base.Add(4 * time.Hour),
	})
	if err != nil {
		t.Fatalf("BuildStarterSplit: %v", err)
	}
	dur := res.Manifest.AggregateSupport.Duration.Train
	if dur.DistinctRoots != 2 || dur.TaskCount != 11 {
		t.Fatalf("expected 2 distinct roots and 11 tasks, got roots=%d tasks=%d", dur.DistinctRoots, dur.TaskCount)
	}
	if math.Abs(dur.WeightedMass-2.0) > 1e-9 {
		t.Fatalf("expected unit mass per root (total 2.0), got %.9f", dur.WeightedMass)
	}
	if math.Abs(dur.WeightedCounts[2][1]-1.0) > 1e-9 || math.Abs(dur.WeightedCounts[2][0]-1.0) > 1e-9 {
		t.Fatalf("expected 1.0 mass in outcome 1 and 1.0 in outcome 0 (equal per root, deduped), got %v", dur.WeightedCounts[2])
	}
	if dur.ContextSupport[2] != 2 || dur.ContextTasks[2] != 11 {
		t.Fatalf("expected context[2] root support=2 tasks=11, got support=%d tasks=%d", dur.ContextSupport[2], dur.ContextTasks[2])
	}
	if res.Manifest.AggregateSupport.ReworkRisk.Train.TaskCount != 0 {
		t.Fatalf("unknown rework verdict leaked into rework counts: %+v", res.Manifest.AggregateSupport.ReworkRisk.Train)
	}
	ex := res.Manifest.Exclusions
	if ex.DuplicateFacts != 1 || ex.UnknownLabel != 1 || ex.MissingTimestamp != 1 || ex.MissingLineage != 1 {
		t.Fatalf("unexpected exclusion counts: %+v", ex)
	}

	// Conflict on outcome -> ErrStarterSplitConflict.
	conflictOutcome := append(slices.Clone(rows[:1]), StarterObservationRow{
		RootKey:        "rt_big",
		TaskKey:        "tk_a",
		RootStartedUTC: base,
		RootEndedUTC:   base.Add(20 * time.Minute),
		Specialist:     startermemoria.SpecialistDuration,
		Context:        2,
		Outcome:        0, // conflicts with Outcome=1 above
		LabelKnown:     true,
		Source:         "local_events",
	})
	if _, err := BuildStarterSplit(conflictOutcome, StarterSplitOptions{SourceClass: StarterSourceLocalOnly}); !errors.Is(err, ErrStarterSplitConflict) {
		t.Fatalf("expected ErrStarterSplitConflict on differing outcome, got %v", err)
	}

	// Conflict on root timestamps -> ErrStarterSplitConflict.
	conflictWindow := []StarterObservationRow{
		{
			RootKey:        "rt_w",
			TaskKey:        "tk_1",
			RootStartedUTC: base,
			RootEndedUTC:   base.Add(10 * time.Minute),
			Specialist:     startermemoria.SpecialistDuration,
			Context:        0,
			Outcome:        0,
			LabelKnown:     true,
			Source:         "swarm_history",
		},
		{
			RootKey:        "rt_w",
			TaskKey:        "tk_2",
			RootStartedUTC: base,
			RootEndedUTC:   base.Add(25 * time.Minute), // conflicting root end
			Specialist:     startermemoria.SpecialistDuration,
			Context:        0,
			Outcome:        0,
			LabelKnown:     true,
			Source:         "swarm_history",
		},
	}
	if _, err := BuildStarterSplit(conflictWindow, StarterSplitOptions{SourceClass: StarterSourceLocalOnly}); !errors.Is(err, ErrStarterSplitConflict) {
		t.Fatalf("expected ErrStarterSplitConflict on differing root window, got %v", err)
	}
}

func TestStarterSplitGuardrailsRedactionAndSourceClass(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 11, 4, 0, 0, 0, 0, time.UTC)

	cleanRow := StarterObservationRow{
		RootKey:        "rt_clean_1",
		TaskKey:        "tk_clean_1",
		RootStartedUTC: base,
		RootEndedUTC:   base.Add(10 * time.Minute),
		Specialist:     startermemoria.SpecialistDuration,
		Context:        1,
		Outcome:        0,
		LabelKnown:     true,
		Source:         "swarm_history",
	}

	// 1. Mixing cumulative snapshots with underlying events must fail closed.
	if _, err := BuildStarterSplit([]StarterObservationRow{cleanRow}, StarterSplitOptions{
		SourceClass:            StarterSourceLocalOnly,
		HasCumulativeSnapshots: true,
		HasUnderlyingEvents:    true,
	}); !errors.Is(err, ErrCumulativeSnapshotMixed) {
		t.Fatalf("expected ErrCumulativeSnapshotMixed, got %v", err)
	}

	if _, err := BuildStarterSplit([]StarterObservationRow{
		cleanRow,
		{
			RootKey:        "rt_agg",
			TaskKey:        "tk_agg",
			RootStartedUTC: base,
			RootEndedUTC:   base.Add(10 * time.Minute),
			Specialist:     startermemoria.SpecialistDuration,
			Context:        0,
			Outcome:        0,
			LabelKnown:     true,
			Source:         "cumulative_snapshot",
		},
	}, StarterSplitOptions{SourceClass: StarterSourceLocalOnly}); !errors.Is(err, ErrCumulativeSnapshotMixed) {
		t.Fatalf("expected ErrCumulativeSnapshotMixed when cumulative_snapshot row mixed with event row, got %v", err)
	}

	// 2. Aggregate-only data without provable split is ineligible for release evaluation.
	if _, err := BuildStarterSplit(nil, StarterSplitOptions{
		SourceClass:         StarterSourceReleaseEligible,
		AggregateOnlyInputs: 1,
	}); !errors.Is(err, ErrAggregateIneligible) {
		t.Fatalf("expected ErrAggregateIneligible, got %v", err)
	}

	// 3. Local-only row cannot be promoted to release-eligible manifest.
	localRow := cleanRow
	localRow.SourceClass = StarterSourceLocalOnly
	if _, err := BuildStarterSplit([]StarterObservationRow{localRow}, StarterSplitOptions{
		SourceClass: StarterSourceReleaseEligible,
	}); !errors.Is(err, ErrLocalOnlyReleaseRejected) {
		t.Fatalf("expected ErrLocalOnlyReleaseRejected, got %v", err)
	}

	// 4. Synthetic proxy / hindsight sources must fail closed.
	proxyRow := cleanRow
	proxyRow.Source = "synthetic_proxy"
	if _, err := BuildStarterSplit([]StarterObservationRow{proxyRow}, StarterSplitOptions{
		SourceClass: StarterSourceLocalOnly,
	}); !errors.Is(err, ErrSyntheticProxyRejected) {
		t.Fatalf("expected ErrSyntheticProxyRejected, got %v", err)
	}

	// 5. Redaction: unredacted swarm ID, host path, email, or free text must be rejected,
	// and sealed manifest JSON must never contain row-level keys.
	badTokens := []struct {
		name   string
		mutate func(*StarterObservationRow)
	}{
		{"raw_swarm_id", func(r *StarterObservationRow) { r.RootKey = "swm-20261226-secret" }},
		{"host_path", func(r *StarterObservationRow) { r.TaskKey = "/var/workspace/secret.go" }},
		{"email", func(r *StarterObservationRow) { r.RootKey = "alice@example.com" }},
		{"free_text", func(r *StarterObservationRow) { r.Source = "task description with spaces" }},
	}
	for _, tc := range badTokens {
		r := cleanRow
		tc.mutate(&r)
		if _, err := BuildStarterSplit([]StarterObservationRow{r}, StarterSplitOptions{
			SourceClass: StarterSourceLocalOnly,
		}); !errors.Is(err, ErrPublicSafetyViolation) {
			t.Fatalf("%s: expected ErrPublicSafetyViolation, got %v", tc.name, err)
		}
	}

	res, err := BuildStarterSplit([]StarterObservationRow{cleanRow}, StarterSplitOptions{
		DatasetID:   "redaction-check",
		SourceClass: StarterSourceLocalOnly,
	})
	if err != nil {
		t.Fatalf("BuildStarterSplit clean: %v", err)
	}
	rawManifest, err := json.Marshal(res.Manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	if strings.Contains(string(rawManifest), "rt_clean_1") || strings.Contains(string(rawManifest), "tk_clean_1") {
		t.Fatalf("manifest leaked row-level identifiers: %s", string(rawManifest))
	}
}

func collectRootSet(rows []StarterWeightedRow) map[string]bool {
	out := make(map[string]bool)
	for _, wr := range rows {
		out[wr.Row.RootKey] = true
	}
	return out
}

func assertLocalOnlyPropagated(t *testing.T, res StarterSplitResult) {
	t.Helper()
	m := res.Manifest
	if m.SourceClass != StarterSourceLocalOnly || m.ReleaseEligible {
		t.Fatalf("manifest must stay local-only and not release-eligible: %+v", m)
	}
	for _, c := range []StarterSplitCohort{res.Train, res.Validation, res.Test} {
		if c.SourceClass != StarterSourceLocalOnly {
			t.Fatalf("cohort %s source_class=%q, want local-only", c.Split, c.SourceClass)
		}
		for _, wr := range c.Rows {
			if wr.Row.SourceClass != StarterSourceLocalOnly {
				t.Fatalf("row source_class=%q, want local-only", wr.Row.SourceClass)
			}
		}
	}
	for _, sp := range []StarterSpecialistSupport{
		m.AggregateSupport.Duration,
		m.AggregateSupport.ReworkRisk,
		m.AggregateSupport.EligibilityWake,
		m.AggregateSupport.TaperCache,
	} {
		if sp.SourceClass != StarterSourceLocalOnly ||
			sp.Train.SourceClass != StarterSourceLocalOnly ||
			sp.Validation.SourceClass != StarterSourceLocalOnly ||
			sp.Test.SourceClass != StarterSourceLocalOnly {
			t.Fatalf("specialist %s did not propagate local-only: %+v", sp.Specialist, sp)
		}
	}
}
