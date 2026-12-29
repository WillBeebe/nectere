package experience

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func makeD2ProtocolSpec(id string, targetRoots int) ProtocolSpec {
	return ProtocolSpec{
		ProtocolID:         id,
		PolicyDigest:       "policy-duration-up-d2-test",
		BinaryCohort:       "2.6.2+test00000001",
		HostCohort:         "test-host",
		ModelCatalogDigest: "catalog-d2-test",
		LocalRoomSHA256:    "",
		StarterMode:        "off",
		StarterDisabled:    true,
		ExperimentSeed:     "seed-" + id,
		HorizonSeconds:     TrialEvalDefaultHorizonSeconds,
		TargetSampleSize:   targetRoots,
		RolloutScope:       "resident_live_roots",
	}
}

func freezeD2Protocol(t *testing.T, s *Store, id string, targetRoots int, frozenAt time.Time) ProtocolState {
	t.Helper()
	spec := makeD2ProtocolSpec(id, targetRoots)
	st, _, _, err := s.EnsureProtocol(spec, StarterOptions{DisableStarter: true}, frozenAt)
	if err != nil {
		t.Fatalf("EnsureProtocol(%s): %v", id, err)
	}
	return st
}

func makeD2SignOff(st ProtocolState, signedAt time.Time) *TrialSignOff {
	return &TrialSignOff{
		ProtocolID:             st.Protocol.ProtocolID,
		ProtocolDigest:         st.Protocol.Digest,
		Reviewer:               "secret-reviewer-alice@example.invalid",
		SignedAtUnix:           signedAt.UTC().Unix(),
		CohortApproved:         true,
		BudgetApproved:         true,
		MeterCoverageApproved:  true,
		FrozenAnalysisApproved: true,
		Independent:            true,
		CostSource:             "synthetic-meter-v1",
		Note:                   "confidential-signoff-note-xyz",
	}
}

type pairSpec struct {
	startF, startA time.Time
	outF, outA     Outcome
	omitRootF      bool
	omitRootA      bool
	childF         *Outcome
	childA         *Outcome
	firstAssist    bool
}

func defaultPassingOutcome(start time.Time, elapsedSec int, isAssist bool, cost float64) Outcome {
	o := Outcome{
		Finished:   start.Add(time.Duration(elapsedSec) * time.Second),
		Completed:  true,
		Tasks:      10,
		Accepted:   10,
		FirstPass:  10,
		Reworks:    0,
		Evaluated:  2,
		WouldRaise: 1,
		CostKnown:  true,
		CostUnit:   "usd",
		CostValue:  cost,
	}
	if isAssist {
		o.Raised = 1
		o.Switched = 1
	}
	return o
}

func buildEnrollmentRows(pairs []pairSpec) []enrollment {
	rows := make([]enrollment, 0, len(pairs)*2)
	for i, ps := range pairs {
		kf := digest([]byte(fmt.Sprintf("private-root-f-%04d", i)))
		ka := digest([]byte(fmt.Sprintf("private-root-a-%04d", i)))
		mf := map[string]Outcome{}
		ma := map[string]Outcome{}
		if !ps.omitRootF {
			mf[kf] = ps.outF
		}
		if !ps.omitRootA {
			ma[ka] = ps.outA
		}
		if ps.childF != nil {
			mf[digest([]byte(fmt.Sprintf("private-child-f-%04d", i)))] = *ps.childF
		}
		if ps.childA != nil {
			ma[digest([]byte(fmt.Sprintf("private-child-a-%04d", i)))] = *ps.childA
		}
		rf := enrollment{Key: kf, Arm: ForecastArm, Started: ps.startF.UTC(), Samples: 30, Members: mf}
		ra := enrollment{Key: ka, Arm: AssistArm, Started: ps.startA.UTC(), Samples: 30, Members: ma}
		if ps.firstAssist {
			rows = append(rows, ra, rf)
		} else {
			rows = append(rows, rf, ra)
		}
	}
	return rows
}

func writeD2Rows(t *testing.T, s *Store, protoID string, rows []enrollment) {
	t.Helper()
	raw, err := json.Marshal(rows)
	if err != nil {
		t.Fatalf("marshal rows: %v", err)
	}
	if err := os.WriteFile(filepath.Join(s.dir, protoID+".json"), raw, 0600); err != nil {
		t.Fatalf("write ledger: %v", err)
	}
}

func makeUniformPairs(n int, start time.Time, fSec, aSec int, fCost, aCost float64) []pairSpec {
	ps := make([]pairSpec, n)
	for i := range n {
		st := start.Add(time.Duration(i) * time.Second)
		ps[i] = pairSpec{
			startF:      st,
			startA:      st,
			outF:        defaultPassingOutcome(st, fSec, false, fCost),
			outA:        defaultPassingOutcome(st, aSec, true, aCost),
			firstAssist: i%2 == 1,
		}
	}
	return ps
}

func hasReason(rep TrialEvaluationReport, want string) bool {
	return slices.Contains(rep.Reasons, want)
}

func TestD2_ClearBenefitEndToEndAndPrivacy(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir)
	frozenAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	start := frozenAt.Add(time.Minute)
	asOf := start.Add(3 * time.Hour)
	st := freezeD2Protocol(t, s, DurationUpTrialID, 200, frozenAt)

	for i := range 100 {
		ts := start.Add(time.Duration(i) * time.Second)
		r1 := fmt.Sprintf("secret-root-alpha-%03d", i)
		r2 := fmt.Sprintf("secret-root-beta-%03d", i)
		a1, err := s.AssignForProtocol(DurationUpTrialID, r1, ts, 32, i%2 == 1, ts)
		if err != nil {
			t.Fatalf("Assign r1[%d]: %v", i, err)
		}
		a2, err := s.AssignForProtocol(DurationUpTrialID, r2, ts, 32, false, ts)
		if err != nil {
			t.Fatalf("Assign r2[%d]: %v", i, err)
		}
		if a1 == a2 {
			t.Fatalf("pair %d received same arm %q", i, a1)
		}
		for _, item := range []struct {
			id  string
			arm string
		}{{r1, a1}, {r2, a2}} {
			sec := 1000
			cost := 1.00
			if item.arm == AssistArm {
				sec = 900
				cost = 1.01
			}
			out := defaultPassingOutcome(ts, sec, item.arm == AssistArm, cost)
			// Leave one assist pair unfired to verify it stays in assist arm (no reclassification).
			if item.arm == AssistArm && i == 0 {
				out.Raised = 0
				out.Switched = 0
			}
			if err := s.RecordForTrial(DurationUpTrialID, item.id, item.id, out); err != nil {
				t.Fatalf("Record %s: %v", item.id, err)
			}
			// Duplicate idempotent RecordForTrial must be ignored cleanly.
			if err := s.RecordForTrial(DurationUpTrialID, item.id, item.id, out); err != nil {
				t.Fatalf("duplicate Record %s: %v", item.id, err)
			}
		}
	}
	// Trigger normal terminal stop at TargetSampleSize.
	if arm, err := s.AssignForProtocol(DurationUpTrialID, "overflow-root", start.Add(time.Hour), 32, false, start.Add(time.Hour)); err != nil || arm != "" {
		t.Fatalf("expected stopped empty arm, got (%q, %v)", arm, err)
	}

	protoBefore, _ := os.ReadFile(s.protocolPath(DurationUpTrialID))
	ledgerBefore, _ := os.ReadFile(filepath.Join(dir, DurationUpTrialID+".json"))

	so := makeD2SignOff(st, frozenAt)
	rep, err := s.EvaluateTrial(DurationUpTrialID, TrialEvalOptions{
		Now:                    asOf,
		ExpectedProtocolDigest: st.Protocol.Digest,
		SignOff:                so,
	})
	if err != nil {
		t.Fatalf("EvaluateTrial: %v", err)
	}
	if rep.Verdict != TrialVerdictEligibleForReview || !rep.EligibleForReview {
		t.Fatalf("expected eligible_for_review, got verdict=%s eligible=%v reasons=%v", rep.Verdict, rep.EligibleForReview, rep.Reasons)
	}
	if rep.AnalysisStatus != "final" || rep.PilotOnly || rep.FixtureOnly || rep.EarlyInspection {
		t.Fatalf("unexpected flags: status=%s pilot=%v fixture=%v early=%v", rep.AnalysisStatus, rep.PilotOnly, rep.FixtureOnly, rep.EarlyInspection)
	}
	if !rep.DefaultUnchanged || rep.CanChangeDefaults {
		t.Fatalf("report must never claim default change")
	}
	if rep.MaturedPairs != 100 || rep.Enrolled.ForecastRoots != 100 || rep.Enrolled.AssistRoots != 100 {
		t.Fatalf("unexpected counts: matured=%d enrolled=%+v", rep.MaturedPairs, rep.Enrolled)
	}
	if rep.Exposure.Assist.RootsWithRaised != 99 || rep.Exposure.Assist.Raised != 99 {
		t.Fatalf("expected 99 raised assist roots (no reclassification), got %+v", rep.Exposure.Assist)
	}
	if rep.Coverage.OutcomeCoverage != 1.0 || rep.Coverage.CostCoverage != 1.0 || rep.Coverage.CostSource != "synthetic-meter-v1" || rep.Coverage.CostUnit != "usd" {
		t.Fatalf("unexpected coverage: %+v", rep.Coverage)
	}
	if !rep.ExploratoryCompletedOnly.ExploratoryOnly || rep.ExploratoryCompletedOnly.CompletedPairs != 100 {
		t.Fatalf("unexpected exploratory block: %+v", rep.ExploratoryCompletedOnly)
	}
	if rep.BonferroniLowerQuantile != 0.01 || rep.BonferroniUpperQuantile != 0.99 || rep.NumGatedTests != 5 || rep.Resamples != 5000 {
		t.Fatalf("unexpected Bonferroni config: %+v", rep)
	}

	raw, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("marshal report: %v", err)
	}
	parsed, err := ParseTrialEvaluationReportJSON(raw)
	if err != nil {
		t.Fatalf("ParseTrialEvaluationReportJSON: %v", err)
	}
	if parsed.ReportSHA256 != rep.ReportSHA256 {
		t.Fatalf("digest mismatch after round-trip")
	}
	// Privacy: no raw root IDs, reviewer name, note, or temp path.
	text := string(raw)
	for _, forbidden := range []string{"secret-root", "secret-reviewer", "alice@example", "confidential-signoff-note", dir} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("report leaked %q", forbidden)
		}
	}
	// Read-only invariant.
	protoAfter, _ := os.ReadFile(s.protocolPath(DurationUpTrialID))
	ledgerAfter, _ := os.ReadFile(filepath.Join(dir, DurationUpTrialID+".json"))
	if !bytes.Equal(protoBefore, protoAfter) || !bytes.Equal(ledgerBefore, ledgerAfter) {
		t.Fatalf("EvaluateTrial mutated store files")
	}
	// Deterministic across repeated invocations.
	rep2, err := s.EvaluateTrial(DurationUpTrialID, TrialEvalOptions{
		Now:                    asOf,
		ExpectedProtocolDigest: st.Protocol.Digest,
		SignOff:                so,
	})
	if err != nil || rep2.ReportSHA256 != rep.ReportSHA256 {
		t.Fatalf("non-deterministic report: err=%v d1=%s d2=%s", err, rep.ReportSHA256, rep2.ReportSHA256)
	}
}

func TestD2_ExactMarginsAndZeroVariance(t *testing.T) {
	frozenAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	start := frozenAt.Add(time.Minute)
	asOf := start.Add(3 * time.Hour)

	eval := func(t *testing.T, pairs []pairSpec) TrialEvaluationReport {
		t.Helper()
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-margin", len(pairs)*2, frozenAt)
		writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(pairs))
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{
			Now:     asOf,
			SignOff: makeD2SignOff(st, frozenAt),
		})
		if err != nil {
			t.Fatalf("EvaluateTrial: %v", err)
		}
		return rep
	}

	t.Run("exact_pass_primary_5pct_fp_neg2pp_cost_pos3pct_non_dyadic", func(t *testing.T) {
		pairs := makeUniformPairs(100, start, 1000, 950, 10.0, 10.3)
		for i := range pairs {
			// Exact -2pp in non-dyadic float64 (49/50 - 50/50 = -0.020000000000000018).
			pairs[i].outF.Tasks, pairs[i].outF.Accepted, pairs[i].outF.FirstPass = 50, 50, 50
			pairs[i].outA.Tasks, pairs[i].outA.Accepted, pairs[i].outA.FirstPass = 50, 49, 49
		}
		rep := eval(t, pairs)
		if rep.Verdict != TrialVerdictEligibleForReview || rep.PairedEffects.PrimaryCappedSeconds.StdError != 0 {
			t.Fatalf("expected exact-margin pass with zero SE, got verdict=%s se=%v reasons=%v",
				rep.Verdict, rep.PairedEffects.PrimaryCappedSeconds.StdError, rep.Reasons)
		}
	})

	t.Run("primary_4_9pct_rejects", func(t *testing.T) {
		rep := eval(t, makeUniformPairs(100, start, 1000, 951, 100, 100))
		if rep.Verdict != TrialVerdictReject || !hasReason(rep, "primary_reduction_below_5pct") {
			t.Fatalf("expected reject primary_reduction_below_5pct, got %s %v", rep.Verdict, rep.Reasons)
		}
	})

	t.Run("no_effect_zero_variance_rejects", func(t *testing.T) {
		rep := eval(t, makeUniformPairs(100, start, 1000, 1000, 100, 100))
		if rep.Verdict != TrialVerdictReject || !hasReason(rep, "primary_reduction_below_5pct") || !hasReason(rep, "primary_ci_hi_not_negative") {
			t.Fatalf("expected reject no effect, got %s %v", rep.Verdict, rep.Reasons)
		}
	})

	t.Run("first_pass_neg2_1pp_rejects", func(t *testing.T) {
		pairs := makeUniformPairs(100, start, 1000, 900, 100, 100)
		for i := range pairs {
			pairs[i].outF.Tasks, pairs[i].outF.Accepted, pairs[i].outF.FirstPass = 1000, 1000, 1000
			pairs[i].outA.Tasks, pairs[i].outA.Accepted, pairs[i].outA.FirstPass = 1000, 979, 979
		}
		rep := eval(t, pairs)
		if rep.Verdict != TrialVerdictReject || !hasReason(rep, "guardrail_first_pass_failed") {
			t.Fatalf("expected reject first_pass, got %s %v", rep.Verdict, rep.Reasons)
		}
	})

	t.Run("completion_2_of_100_is_inconclusive_not_reject", func(t *testing.T) {
		pairs := makeUniformPairs(100, start, 1000, 800, 100, 100)
		// 2/100 failed -> point is -0.02, CI_lo < -0.02, CI_hi = 0.0 >= -0.02 (inconclusive, not demonstrated breach).
		for i := range 2 {
			pairs[i].outA.Completed = false
		}
		rep := eval(t, pairs)
		if rep.Verdict != TrialVerdictInsufficient || rep.HasGuardrailBreach || !hasReason(rep, "guardrail_completion_inconclusive") {
			t.Fatalf("expected insufficient guardrail_completion_inconclusive, got %s breach=%v reasons=%v", rep.Verdict, rep.HasGuardrailBreach, rep.Reasons)
		}
	})

	t.Run("equal_independent_failures_inconclusive", func(t *testing.T) {
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-eqfail", 200, frozenAt)
		pairs := makeUniformPairs(100, start, 1000, 800, 100, 100)
		// 5 independent failures per arm -> observed delta 0, SE ~0.032, CI_lo ~-7pp, CI_hi ~+7pp.
		for i := range 5 {
			pairs[i].outF.Completed = false
		}
		for i := 5; i < 10; i++ {
			pairs[i].outA.Completed = false
		}
		writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(pairs))
		// Must stay insufficient (not reject/guardrail_regression) even when sign-off is missing.
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Verdict != TrialVerdictInsufficient || rep.HasGuardrailBreach || !hasReason(rep, "guardrail_completion_inconclusive") {
			t.Fatalf("expected insufficient on equal independent failures, got %s breach=%v reasons=%v", rep.Verdict, rep.HasGuardrailBreach, rep.Reasons)
		}
	})

	t.Run("primary_ge_5pct_ci_hi_nonnegative_inconclusive", func(t *testing.T) {
		pairs := makeUniformPairs(100, start, 1000, 1000, 100, 100)
		// Mean assist = 900s (+10% reduction), but wide variance keeps CI_hi >= 0.
		for i := range 50 {
			pairs[i].outA.Finished = pairs[i].startA.Add(1400 * time.Second)
		}
		for i := 50; i < 100; i++ {
			pairs[i].outA.Finished = pairs[i].startA.Add(400 * time.Second)
		}
		rep := eval(t, pairs)
		if rep.Verdict != TrialVerdictInsufficient || !hasReason(rep, "primary_inconclusive") || !hasReason(rep, "primary_ci_hi_not_negative") {
			t.Fatalf("expected insufficient primary_inconclusive, got %s reasons=%v", rep.Verdict, rep.Reasons)
		}
	})

	t.Run("rework_within_inconclusive_and_breach", func(t *testing.T) {
		pairs := makeUniformPairs(100, start, 1000, 900, 100, 100)
		pairs[0].outA.Reworks = 1
		rep := eval(t, pairs)
		if rep.Verdict != TrialVerdictEligibleForReview {
			t.Fatalf("expected single rework across 100 roots to pass, got %s %v", rep.Verdict, rep.Reasons)
		}
		// 10/100 extra reworks -> point 0.10, CI_hi > 0.10, CI_lo <= 0.10 -> inconclusive.
		for i := range 10 {
			pairs[i].outA.Reworks = 1
		}
		rep2 := eval(t, pairs)
		if rep2.Verdict != TrialVerdictInsufficient || rep2.HasGuardrailBreach || !hasReason(rep2, "guardrail_rework_inconclusive") {
			t.Fatalf("expected 10/100 extra reworks to be insufficient, got %s breach=%v reasons=%v", rep2.Verdict, rep2.HasGuardrailBreach, rep2.Reasons)
		}
		// 25/100 extra reworks -> CI_lo > 0.10 -> demonstrated breach -> reject.
		for i := range 25 {
			pairs[i].outA.Reworks = 1
		}
		rep3 := eval(t, pairs)
		if rep3.Verdict != TrialVerdictReject || !rep3.HasGuardrailBreach || !hasReason(rep3, "guardrail_rework_failed") {
			t.Fatalf("expected 25/100 extra reworks to reject, got %s breach=%v reasons=%v", rep3.Verdict, rep3.HasGuardrailBreach, rep3.Reasons)
		}
	})

	t.Run("first_pass_and_cost_inconclusive", func(t *testing.T) {
		pairs := makeUniformPairs(100, start, 1000, 900, 100, 100)
		for i := range 50 {
			pairs[i].outF.Tasks, pairs[i].outF.Accepted, pairs[i].outF.FirstPass = 50, 50, 50
			pairs[i].outA.Tasks, pairs[i].outA.Accepted, pairs[i].outA.FirstPass = 50, 48, 48
			pairs[i].outA.CostValue = 80
		}
		for i := 50; i < 100; i++ {
			pairs[i].outF.Tasks, pairs[i].outF.Accepted, pairs[i].outF.FirstPass = 50, 50, 50
			pairs[i].outA.Tasks, pairs[i].outA.Accepted, pairs[i].outA.FirstPass = 50, 50, 50
			pairs[i].outA.CostValue = 120
		}
		rep := eval(t, pairs)
		if rep.Verdict != TrialVerdictInsufficient || rep.HasGuardrailBreach ||
			!hasReason(rep, "guardrail_first_pass_inconclusive") || !hasReason(rep, "guardrail_cost_inconclusive") {
			t.Fatalf("expected inconclusive fp & cost, got %s breach=%v reasons=%v", rep.Verdict, rep.HasGuardrailBreach, rep.Reasons)
		}
	})

	t.Run("cost_pos3_01pct_rejects", func(t *testing.T) {
		rep := eval(t, makeUniformPairs(100, start, 1000, 900, 100.0, 103.01))
		if rep.Verdict != TrialVerdictReject || !hasReason(rep, "guardrail_cost_failed") {
			t.Fatalf("expected reject cost, got %s %v", rep.Verdict, rep.Reasons)
		}
	})
}

func TestD2_PowerPilotFixtureAndRegressionPrecedence(t *testing.T) {
	frozenAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	start := frozenAt.Add(time.Minute)
	asOf := start.Add(3 * time.Hour)

	t.Run("pilot_only_underpowered_50_pairs_is_insufficient", func(t *testing.T) {
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-pilot", 100, frozenAt)
		pairs := makeUniformPairs(50, start, 1000, 1200, 100, 120)
		writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(pairs))
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{
			Now:     asOf,
			SignOff: makeD2SignOff(st, frozenAt),
		})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Verdict != TrialVerdictInsufficient || !rep.PilotOnly || rep.AnalysisStatus != "pilot_only" || rep.LockedPairs != 50 {
			t.Fatalf("expected pilot_only insufficient, got verdict=%s pilot=%v status=%s locked=%d",
				rep.Verdict, rep.PilotOnly, rep.AnalysisStatus, rep.LockedPairs)
		}
	})

	t.Run("early_inspection_100_of_150_underpowered_is_insufficient", func(t *testing.T) {
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-early150", 300, frozenAt)
		pairs := makeUniformPairs(100, start, 1000, 800, 100, 100)
		for i := range 3 {
			pairs[i].outA.Completed = false
		}
		writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(pairs))
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Verdict != TrialVerdictInsufficient || !rep.EarlyInspection || rep.MissingPairs != 50 {
			t.Fatalf("expected early_inspection insufficient, got verdict=%s early=%v missing=%d reasons=%v",
				rep.Verdict, rep.EarlyInspection, rep.MissingPairs, rep.Reasons)
		}
	})

	t.Run("quality_regression_not_masked_by_missing_signoff", func(t *testing.T) {
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-reg", 200, frozenAt)
		pairs := makeUniformPairs(100, start, 1000, 800, 100, 100)
		for i := range 10 {
			pairs[i].outA.Completed = false
		}
		writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(pairs))
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, SignOff: nil})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Verdict != TrialVerdictReject || !rep.HasGuardrailBreach {
			t.Fatalf("expected reject on quality regression without sign-off, got %s %v", rep.Verdict, rep.Reasons)
		}
	})

	t.Run("fixture_only_cannot_promote_and_forged_seal_rejected", func(t *testing.T) {
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-fix", 200, frozenAt)
		writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(makeUniformPairs(100, start, 1000, 900, 100, 100)))
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{
			Now:         asOf,
			SignOff:     makeD2SignOff(st, frozenAt),
			FixtureOnly: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Verdict != TrialVerdictInsufficient || rep.EligibleForReview || !rep.FixtureOnly {
			t.Fatalf("expected fixture_only insufficient, got %s eligible=%v", rep.Verdict, rep.EligibleForReview)
		}
		// Forge verdict + eligible with recomputed digest.
		forged := rep
		forged.Verdict = TrialVerdictEligibleForReview
		forged.EligibleForReview = true
		d, err := forged.ComputeDigest()
		if err != nil {
			t.Fatal(err)
		}
		forged.ReportSHA256 = d
		raw, _ := json.Marshal(forged)
		if _, err := ParseTrialEvaluationReportJSON(raw); !errors.Is(err, ErrTrialEvalInvalid) {
			t.Fatalf("expected ErrTrialEvalInvalid on forged fixture report, got %v", err)
		}
		// Forge FixtureOnly=false with low MaturedPairs and recomputed digest.
		forged2 := forged
		forged2.FixtureOnly = false
		forged2.MaturedPairs = 10
		d2, _ := forged2.ComputeDigest()
		forged2.ReportSHA256 = d2
		raw2, _ := json.Marshal(forged2)
		if _, err := ParseTrialEvaluationReportJSON(raw2); !errors.Is(err, ErrTrialEvalInvalid) {
			t.Fatalf("expected ErrTrialEvalInvalid on forged low-pair report, got %v", err)
		}
		// Trailing JSON token rejected.
		if _, err := ParseTrialEvaluationReportJSON(append(raw, []byte(" {}")...)); !errors.Is(err, ErrTrialEvalInvalid) {
			t.Fatalf("expected error on trailing JSON, got %v", err)
		}
		// Forge non-frozen resamples, mismatched seed, and unspecified/mismatched cost source.
		for _, mutate := range []func(*TrialEvaluationReport){
			func(r *TrialEvaluationReport) { r.Resamples = 6000 },
			func(r *TrialEvaluationReport) { r.Seed = r.ExpectedSeed ^ 1 },
			func(r *TrialEvaluationReport) { r.FrozenAnalysis = false },
			func(r *TrialEvaluationReport) { r.Coverage.CostSource = "unspecified" },
			func(r *TrialEvaluationReport) { r.SignOff.CostSource = "" },
			func(r *TrialEvaluationReport) { r.Coverage.CostSource = "other-meter" },
		} {
			f := forged
			f.FixtureOnly = false
			mutate(&f)
			fd, _ := f.ComputeDigest()
			f.ReportSHA256 = fd
			fRaw, _ := json.Marshal(f)
			if _, err := ParseTrialEvaluationReportJSON(fRaw); !errors.Is(err, ErrTrialEvalInvalid) {
				t.Fatalf("expected ErrTrialEvalInvalid on forged eligible report, got %v", err)
			}
		}
	})
}

func TestD2_CostCoverageAndZeroBaselines(t *testing.T) {
	frozenAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	start := frozenAt.Add(time.Minute)
	asOf := start.Add(3 * time.Hour)

	run := func(t *testing.T, mutate func([]pairSpec)) TrialEvaluationReport {
		t.Helper()
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-cost", 200, frozenAt)
		pairs := makeUniformPairs(100, start, 1000, 900, 100, 100)
		mutate(pairs)
		writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(pairs))
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{
			Now:     asOf,
			SignOff: makeD2SignOff(st, frozenAt),
		})
		if err != nil {
			t.Fatal(err)
		}
		return rep
	}

	if rep := run(t, func(ps []pairSpec) {
		for i := range ps {
			ps[i].outF.CostKnown = false
			ps[i].outA.CostKnown = false
		}
	}); rep.Verdict != TrialVerdictInsufficient || rep.PairedEffects.CostPerRoot != nil || !hasReason(rep, "missing_cost_coverage") {
		t.Fatalf("null cost: got %s cost=%v reasons=%v", rep.Verdict, rep.PairedEffects.CostPerRoot, rep.Reasons)
	}

	if rep := run(t, func(ps []pairSpec) {
		ps[0].outA.CostKnown = false
	}); rep.Verdict != TrialVerdictInsufficient || rep.Coverage.CostUnknownRoots != 1 || rep.Exclusions.MissingCostPairsExcludedCost != 1 {
		t.Fatalf("partial cost: got %s cov=%+v excl=%+v", rep.Verdict, rep.Coverage, rep.Exclusions)
	}

	if rep := run(t, func(ps []pairSpec) {
		ps[50].outF.CostUnit = "tokens"
	}); rep.Verdict != TrialVerdictInsufficient || !rep.Coverage.CostMixedUnits || rep.PairedEffects.CostPerRoot != nil {
		t.Fatalf("mixed units: got %s cov=%+v cost=%v", rep.Verdict, rep.Coverage, rep.PairedEffects.CostPerRoot)
	}

	if rep := run(t, func(ps []pairSpec) {
		ps[0].outF.CostUnit = "model_tier"
	}); rep.Verdict != TrialVerdictReject || rep.IntegrityOK || !hasReason(rep, "invalid_cost_unit") {
		t.Fatalf("tier as cost: got %s integrity=%v reasons=%v", rep.Verdict, rep.IntegrityOK, rep.Reasons)
	}

	if rep := run(t, func(ps []pairSpec) {
		for i := range ps {
			ps[i].outF.Finished = ps[i].startF
		}
	}); rep.Verdict != TrialVerdictInsufficient || !hasReason(rep, "zero_primary_baseline") {
		t.Fatalf("zero primary baseline: got %s reasons=%v", rep.Verdict, rep.Reasons)
	}

	if rep := run(t, func(ps []pairSpec) {
		for i := range ps {
			ps[i].outF.CostValue = 0
		}
	}); rep.Verdict != TrialVerdictInsufficient || !hasReason(rep, "zero_cost_baseline") {
		t.Fatalf("zero cost baseline: got %s reasons=%v", rep.Verdict, rep.Reasons)
	}

	if rep := run(t, func(ps []pairSpec) {
		for i := range ps {
			ps[i].outF.CostValue = 1e308
			ps[i].outA.CostValue = 1e308
		}
	}); rep.Verdict != TrialVerdictInsufficient || rep.PairedEffects.CostPerRoot.Finite {
		t.Fatalf("overflow cost: got %s cost=%+v", rep.Verdict, rep.PairedEffects.CostPerRoot)
	}
}

func TestD2_OutcomesCensoringIntegrityAndGuards(t *testing.T) {
	frozenAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	start := frozenAt.Add(time.Minute)
	asOf := start.Add(3 * time.Hour)

	t.Run("failed_late_child_only_open_and_exploratory", func(t *testing.T) {
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-out", 6, frozenAt)
		childDone := defaultPassingOutcome(start, 60, true, 10)
		pairs := []pairSpec{
			// Pair 0: both completed fast within 1h.
			{startF: start, startA: start, outF: defaultPassingOutcome(start, 1000, false, 10), outA: defaultPassingOutcome(start, 800, true, 10)},
			// Pair 1: forecast failed at 10s (scored 3600s), assist completed late at 4000s (scored 3600s, completed1h=0).
			{startF: start, startA: start, outF: func() Outcome { o := defaultPassingOutcome(start, 10, false, 10); o.Completed = false; return o }(), outA: defaultPassingOutcome(start, 4000, true, 10)},
			// Pair 2: forecast completed, assist has ONLY completed child (root missing -> open/unresolved, scored 3600s).
			{startF: start, startA: start, outF: defaultPassingOutcome(start, 500, false, 10), omitRootA: true, childA: &childDone},
		}
		writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(pairs))
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, Resamples: 200, Seed: 7})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Coverage.FailedOrCancelledRoots != 1 || rep.Coverage.OpenUnresolvedRoots != 1 ||
			rep.Coverage.CompletedRoots != 4 || rep.Coverage.CompletedWithinHorizonRoots != 3 {
			t.Fatalf("unexpected outcome coverage: %+v", rep.Coverage)
		}
		// Forecast capped: (1000+3600+500)/3 = 1700; Assist capped: (800+3600+3600)/3 = 2666.6667.
		if math.Abs(rep.PairedEffects.PrimaryCappedSeconds.ForecastMean-1700) > 1e-6 {
			t.Fatalf("forecast capped mean = %v, want 1700", rep.PairedEffects.PrimaryCappedSeconds.ForecastMean)
		}
		if rep.ExploratoryCompletedOnly.CompletedPairs != 1 || !rep.ExploratoryCompletedOnly.ExploratoryOnly {
			t.Fatalf("unexpected exploratory completed pairs: %+v", rep.ExploratoryCompletedOnly)
		}
		if !hasReason(rep, "unresolved_outcome_coverage") || rep.Exclusions.UnresolvedPairsExcludedQual != 1 {
			t.Fatalf("expected unresolved outcome block, reasons=%v excl=%+v", rep.Reasons, rep.Exclusions)
		}
	})

	t.Run("immature_and_unpaired_and_early_inspection", func(t *testing.T) {
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-imm", 6, frozenAt)
		pairs := makeUniformPairs(2, start, 1000, 900, 10, 10)
		// Pair 1 starts 30m before asOf -> immature.
		pairs[1].startA = asOf.Add(-30 * time.Minute)
		rows := buildEnrollmentRows(pairs)
		// Trailing unpaired root.
		rows = append(rows, enrollment{Key: digest([]byte("unpaired")), Arm: ForecastArm, Started: start, Samples: 10, Members: map[string]Outcome{}})
		writeD2Rows(t, s, st.Protocol.ProtocolID, rows)
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, Resamples: 200})
		if err != nil {
			t.Fatal(err)
		}
		if rep.MaturedPairs != 1 || rep.ImmaturePairs != 1 || rep.Enrolled.UnpairedRoots != 1 || !rep.EarlyInspection {
			t.Fatalf("unexpected maturity: matured=%d immature=%d unpaired=%d early=%v",
				rep.MaturedPairs, rep.ImmaturePairs, rep.Enrolled.UnpairedRoots, rep.EarlyInspection)
		}
		if rep.Verdict != TrialVerdictInsufficient {
			t.Fatalf("expected insufficient, got %s", rep.Verdict)
		}
	})

	t.Run("immature_assist_lowered_rejects_immediately", func(t *testing.T) {
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-immsafe", 200, frozenAt)
		recent := asOf.Add(-10 * time.Minute)
		pairs := makeUniformPairs(1, recent, 100, 100, 10, 10)
		pairs[0].outA.Lowered = 1
		writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(pairs))
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, Resamples: 200})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Verdict != TrialVerdictReject || rep.SafetyOK || rep.AnalysisStatus != "safety_stopped" {
			t.Fatalf("expected immediate safety reject on immature root, got %s safety=%v status=%s",
				rep.Verdict, rep.SafetyOK, rep.AnalysisStatus)
		}
	})

	t.Run("missing_board_no_raised_low_resamples_insufficient", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			mutate func([]pairSpec, *TrialEvalOptions)
			reason string
		}{
			{"missing_board", func(ps []pairSpec, _ *TrialEvalOptions) { ps[0].outF.MissingBoard = 1 }, "missing_board_measurement_gap"},
			{"no_raised", func(ps []pairSpec, _ *TrialEvalOptions) {
				for i := range ps {
					ps[i].outA.Raised = 0
				}
			}, "no_raised_inputs"},
			{"low_resamples", func(_ []pairSpec, o *TrialEvalOptions) { o.Resamples = 1000 }, "insufficient_resamples"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := NewStore(t.TempDir())
				st := freezeD2Protocol(t, s, "memoria-duration-up-"+tc.name, 200, frozenAt)
				pairs := makeUniformPairs(100, start, 1000, 900, 100, 100)
				opts := TrialEvalOptions{Now: asOf, SignOff: makeD2SignOff(st, frozenAt)}
				tc.mutate(pairs, &opts)
				writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(pairs))
				rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, opts)
				if err != nil {
					t.Fatal(err)
				}
				if rep.Verdict != TrialVerdictInsufficient || !hasReason(rep, tc.reason) {
					t.Fatalf("%s: got %s reasons=%v", tc.name, rep.Verdict, rep.Reasons)
				}
			})
		}
	})

	t.Run("inconsistent_arms_dup_keys_and_dup_json_member", func(t *testing.T) {
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-bad", 4, frozenAt)
		rows := buildEnrollmentRows(makeUniformPairs(2, start, 1000, 900, 10, 10))
		rows[0].Arm, rows[1].Arm = AssistArm, AssistArm
		rows[3].Key = rows[2].Key
		writeD2Rows(t, s, st.Protocol.ProtocolID, rows)
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, Resamples: 200})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Verdict != TrialVerdictReject || rep.IntegrityOK || rep.Exclusions.InconsistentArmPairs != 1 || rep.Exclusions.DuplicateRootRows != 1 || rep.MaturedPairs != 0 {
			t.Fatalf("expected reject with 0 matured pairs, got %s matured=%d excl=%+v", rep.Verdict, rep.MaturedPairs, rep.Exclusions)
		}

		// Duplicate JSON object key inside Members.
		k := digest([]byte("dup-json-root"))
		k2 := digest([]byte("dup-json-root-2"))
		raw := fmt.Sprintf(`[{"Key":%q,"Arm":"forecast","Started":%q,"Samples":1,"Members":{%q:{"Finished":%q,"Completed":true},%q:{"Finished":%q,"Completed":false}}},{"Key":%q,"Arm":"assist","Started":%q,"Samples":1,"Members":{}}]`,
			k, start.Format(time.RFC3339), k, start.Add(time.Minute).Format(time.RFC3339), k, start.Add(time.Hour).Format(time.RFC3339), k2, start.Format(time.RFC3339))
		if err := os.WriteFile(filepath.Join(s.dir, st.Protocol.ProtocolID+".json"), []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		rep2, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, Resamples: 200})
		if err != nil {
			t.Fatal(err)
		}
		if rep2.Verdict != TrialVerdictReject || !rep2.Exclusions.DuplicateMemberKeyDetected {
			t.Fatalf("expected reject duplicate member key, got %s dup=%v", rep2.Verdict, rep2.Exclusions.DuplicateMemberKeyDetected)
		}
	})

	t.Run("invalid_numerics_and_nan_cost_and_exceeds_target", func(t *testing.T) {
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-num", 2, frozenAt)
		rows := buildEnrollmentRows(makeUniformPairs(1, start, 1000, 900, 10, 10))
		o := rows[0].Members[rows[0].Key]
		o.FirstPass = o.Tasks + 1
		rows[0].Members[rows[0].Key] = o
		writeD2Rows(t, s, st.Protocol.ProtocolID, rows)
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, Resamples: 200})
		if err != nil || rep.Verdict != TrialVerdictReject || !hasReason(rep, "invalid_numerics") {
			t.Fatalf("first_pass>tasks: err=%v rep=%s %v", err, rep.Verdict, rep.Reasons)
		}

		// NaN cost via evaluateTrialState directly (also checks Finished < Started & negative reworks).
		rows2 := buildEnrollmentRows(makeUniformPairs(2, start, 1000, 900, 10, 10))
		o2 := rows2[0].Members[rows2[0].Key]
		o2.CostValue = math.NaN()
		o2.Reworks = -1
		rows2[0].Members[rows2[0].Key] = o2
		o3 := rows2[1].Members[rows2[1].Key]
		o3.Finished = rows2[1].Started.Add(-time.Second)
		rows2[1].Members[rows2[1].Key] = o3
		rep2, err := evaluateTrialState(st, rows2, false, TrialEvalOptions{Now: asOf, Resamples: 200})
		if err != nil || rep2.Verdict != TrialVerdictReject || !hasReason(rep2, "invalid_numerics") || !hasReason(rep2, "enrollment_exceeds_locked_target") {
			t.Fatalf("nan/exceeds: err=%v rep=%s %v", err, rep2.Verdict, rep2.Reasons)
		}
	})

	t.Run("forecast_actuated_drift_safety_stop_and_before_freeze", func(t *testing.T) {
		s := NewStore(t.TempDir())
		st := freezeD2Protocol(t, s, "memoria-duration-up-grd", 200, frozenAt)
		pairs := makeUniformPairs(100, start, 1000, 900, 100, 100)
		pairs[0].outF.Raised = 1
		writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(pairs))
		rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, SignOff: makeD2SignOff(st, frozenAt)})
		if err != nil || rep.Verdict != TrialVerdictReject || !hasReason(rep, "forecast_arm_actuated") {
			t.Fatalf("forecast actuated: err=%v %s %v", err, rep.Verdict, rep.Reasons)
		}

		// Protocol drift stop.
		s2 := NewStore(t.TempDir())
		st2 := freezeD2Protocol(t, s2, "memoria-duration-up-drift", 200, frozenAt)
		writeD2Rows(t, s2, st2.Protocol.ProtocolID, buildEnrollmentRows(makeUniformPairs(100, start, 1000, 900, 100, 100)))
		if err := s2.StopProtocol(st2.Protocol.ProtocolID, "policy_changed", asOf); err != nil {
			t.Fatal(err)
		}
		rep2, err := s2.EvaluateTrial(st2.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, SignOff: makeD2SignOff(st2, frozenAt)})
		if err != nil || rep2.Verdict != TrialVerdictReject || !hasReason(rep2, "protocol_drift:policy_changed") {
			t.Fatalf("drift: err=%v %s %v", err, rep2.Verdict, rep2.Reasons)
		}

		// Safety stop.
		s3 := NewStore(t.TempDir())
		st3 := freezeD2Protocol(t, s3, "memoria-duration-up-sstop", 200, frozenAt)
		if err := s3.StopProtocol(st3.Protocol.ProtocolID, "safety_failure", asOf); err != nil {
			t.Fatal(err)
		}
		rep3, err := s3.EvaluateTrial(st3.Protocol.ProtocolID, TrialEvalOptions{Now: asOf})
		if err != nil || rep3.Verdict != TrialVerdictReject || rep3.SafetyOK {
			t.Fatalf("safety stop: err=%v %s safety=%v", err, rep3.Verdict, rep3.SafetyOK)
		}

		// Root started before protocol freeze.
		s4 := NewStore(t.TempDir())
		st4 := freezeD2Protocol(t, s4, "memoria-duration-up-pre", 2, frozenAt)
		writeD2Rows(t, s4, st4.Protocol.ProtocolID, buildEnrollmentRows(makeUniformPairs(1, frozenAt.Add(-time.Minute), 1000, 900, 10, 10)))
		rep4, err := s4.EvaluateTrial(st4.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, Resamples: 200})
		if err != nil || rep4.Verdict != TrialVerdictReject || !hasReason(rep4, "root_started_before_protocol_freeze") {
			t.Fatalf("pre-freeze root: err=%v %s %v", err, rep4.Verdict, rep4.Reasons)
		}
	})
}

func TestD2_SignOffDigestAndLegacyRejection(t *testing.T) {
	frozenAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	start := frozenAt.Add(time.Minute)
	asOf := start.Add(3 * time.Hour)
	s := NewStore(t.TempDir())
	st := freezeD2Protocol(t, s, "memoria-duration-up-gov", 200, frozenAt)
	writeD2Rows(t, s, st.Protocol.ProtocolID, buildEnrollmentRows(makeUniformPairs(100, start, 1000, 900, 100, 100)))

	// Legacy TrialID rejected.
	if _, err := s.EvaluateTrial(TrialID, TrialEvalOptions{Now: asOf}); !errors.Is(err, ErrTrialEvalInvalid) {
		t.Fatalf("expected legacy trial rejection, got %v", err)
	}
	// Expected digest mismatch -> reject.
	repMis, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{
		Now:                    asOf,
		ExpectedProtocolDigest: strings.Repeat("a", 64),
		SignOff:                makeD2SignOff(st, frozenAt),
	})
	if err != nil || repMis.Verdict != TrialVerdictReject || !hasReason(repMis, "protocol_digest_mismatch") {
		t.Fatalf("digest mismatch: err=%v %s %v", err, repMis.Verdict, repMis.Reasons)
	}

	cases := []struct {
		name   string
		mutate func(*TrialSignOff)
		reason string
	}{
		{"late_after_freeze", func(so *TrialSignOff) { so.SignedAtUnix = frozenAt.Unix() + 1 }, "signoff_not_before_start"},
		{"wrong_digest", func(so *TrialSignOff) { so.ProtocolDigest = strings.Repeat("b", 64) }, "signoff_protocol_digest_mismatch"},
		{"not_independent", func(so *TrialSignOff) { so.Independent = false }, "signoff_not_independent"},
		{"missing_budget", func(so *TrialSignOff) { so.BudgetApproved = false }, "signoff_incomplete_approvals"},
		{"missing_reviewer", func(so *TrialSignOff) { so.Reviewer = "   " }, "signoff_missing_reviewer"},
		{"wrong_id", func(so *TrialSignOff) { so.ProtocolID = "memoria-duration-up-other" }, "signoff_protocol_id_mismatch"},
		{"missing_cost_source", func(so *TrialSignOff) { so.CostSource = "" }, "signoff_missing_cost_source"},
		{"unspecified_cost_source", func(so *TrialSignOff) { so.CostSource = "Unspecified" }, "signoff_missing_cost_source"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			so := makeD2SignOff(st, frozenAt)
			tc.mutate(so)
			rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, SignOff: so})
			if err != nil {
				t.Fatal(err)
			}
			if rep.Verdict != TrialVerdictInsufficient || !hasReason(rep, tc.reason) {
				t.Fatalf("%s: got %s reasons=%v", tc.name, rep.Verdict, rep.Reasons)
			}
		})
	}
	// CostSource mismatch against signed meter fails governance.
	repCSM, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{
		Now: asOf, SignOff: makeD2SignOff(st, frozenAt), CostSource: "different-meter-v2",
	})
	if err != nil || repCSM.Verdict != TrialVerdictInsufficient || !hasReason(repCSM, "signoff_cost_source_mismatch") {
		t.Fatalf("cost source mismatch: err=%v %s %v", err, repCSM.Verdict, repCSM.Reasons)
	}
	// Seed override and non-5000 resamples mark nonfrozen_analysis and block eligibility on passing data.
	baseRep, err := s.EvaluateTrial(st.Protocol.ProtocolID, TrialEvalOptions{Now: asOf, SignOff: makeD2SignOff(st, frozenAt)})
	if err != nil || baseRep.Verdict != TrialVerdictEligibleForReview || !baseRep.FrozenAnalysis {
		t.Fatalf("baseline passing run failed: err=%v %s frozen=%v", err, baseRep.Verdict, baseRep.FrozenAnalysis)
	}
	for _, tc := range []struct {
		name string
		opts TrialEvalOptions
	}{
		{"seed_override", TrialEvalOptions{Now: asOf, SignOff: makeD2SignOff(st, frozenAt), Seed: baseRep.ExpectedSeed ^ 1}},
		{"resamples_6000", TrialEvalOptions{Now: asOf, SignOff: makeD2SignOff(st, frozenAt), Resamples: 6000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rep, err := s.EvaluateTrial(st.Protocol.ProtocolID, tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			if rep.Verdict != TrialVerdictInsufficient || rep.FrozenAnalysis || !hasReason(rep, "nonfrozen_analysis") {
				t.Fatalf("%s: got %s frozen=%v reasons=%v", tc.name, rep.Verdict, rep.FrozenAnalysis, rep.Reasons)
			}
		})
	}

	// Null ledger rejected; duplicate key in protocol file rejected.
	sBad := NewStore(t.TempDir())
	stBad := freezeD2Protocol(t, sBad, "memoria-duration-up-badjson", 2, frozenAt)
	if err := os.WriteFile(filepath.Join(sBad.dir, stBad.Protocol.ProtocolID+".json"), []byte("null"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := sBad.EvaluateTrial(stBad.Protocol.ProtocolID, TrialEvalOptions{Now: asOf}); !errors.Is(err, ErrTrialEvalInvalid) {
		t.Fatalf("expected error on null ledger, got %v", err)
	}
	protoRaw, _ := os.ReadFile(sBad.protocolPath(stBad.Protocol.ProtocolID))
	dupProto := strings.Replace(string(protoRaw), `"frozen_at_unix":`, `"stopped":true,"frozen_at_unix":`, 1)
	if idx := strings.LastIndex(dupProto, "}"); idx >= 0 {
		dupProto = dupProto[:idx] + `,"stopped":false}` + dupProto[idx+1:]
	}
	if err := os.WriteFile(sBad.protocolPath(stBad.Protocol.ProtocolID), []byte(dupProto), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := sBad.EvaluateTrial(stBad.Protocol.ProtocolID, TrialEvalOptions{Now: asOf}); !errors.Is(err, ErrTrialEvalInvalid) {
		t.Fatalf("expected error on duplicate protocol JSON key, got %v", err)
	}
	// Restore protocol and check trailing ledger JSON token.
	if err := os.WriteFile(sBad.protocolPath(stBad.Protocol.ProtocolID), protoRaw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sBad.dir, stBad.Protocol.ProtocolID+".json"), []byte("[] {}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := sBad.EvaluateTrial(stBad.Protocol.ProtocolID, TrialEvalOptions{Now: asOf}); !errors.Is(err, ErrTrialEvalInvalid) {
		t.Fatalf("expected error on trailing ledger JSON, got %v", err)
	}
}
