package training

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

var (
	testScoreAsOfUTC = time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	testScoreBaseUTC = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
)

func testScoreKeyPair(seedByte byte) (ed25519.PrivateKey, ed25519.PublicKey) {
	seed := make([]byte, ed25519.SeedSize)
	for i := range seed {
		seed[i] = seedByte + byte(i)
	}
	priv := ed25519.NewKeyFromSeed(seed)
	return priv, priv.Public().(ed25519.PublicKey)
}

func makeExactScoreSplit(
	t *testing.T,
	datasetID string,
	sc StarterSourceClass,
	nTrain, nVal, nTest int,
	addRoot func(split string, idx int, rootKey string, start, end time.Time) []StarterObservationRow,
) StarterSplitResult {
	t.Helper()
	var rows []StarterObservationRow
	cursor := testScoreBaseUTC
	addPhase := func(phase string, count int) {
		for i := 0; i < count; i++ {
			st := cursor
			en := st.Add(5 * time.Minute)
			cursor = cursor.Add(10 * time.Minute)
			rk := fmt.Sprintf("rt_%s_%04d", phase, i)
			rows = append(rows, addRoot(phase, i, rk, st, en)...)
		}
	}
	addPhase("tr", nTrain)
	trainCut := cursor
	cursor = cursor.Add(30 * time.Minute)
	addPhase("va", nVal)
	valCut := cursor
	cursor = cursor.Add(30 * time.Minute)
	addPhase("te", nTest)

	res, err := BuildStarterSplit(rows, StarterSplitOptions{
		DatasetID:      datasetID,
		SourceClass:    sc,
		TrainCutoffUTC: trainCut,
		ValCutoffUTC:   valCut,
	})
	if err != nil {
		t.Fatalf("BuildStarterSplit(%s): %v", datasetID, err)
	}
	return res
}

func buildSignedCandidateForScore(
	t *testing.T,
	split StarterSplitResult,
	priv ed25519.PrivateKey,
	keyID string,
) StarterCandidateResult {
	t.Helper()
	res, err := BuildStarterCandidate(split, StarterBuilderOptions{
		AsOfUTC:     testScoreAsOfUTC,
		Seed:        DefaultBootstrapSeed,
		SigningKey:  priv,
		SignerKeyID: keyID,
	})
	if err != nil {
		t.Fatalf("BuildStarterCandidate: %v", err)
	}
	return res
}

func TestStarterScorecardVerdictsAndGates(t *testing.T) {
	priv, pub := testScoreKeyPair(0x41)
	_, roguePub := testScoreKeyPair(0x99)
	trust := startermemoria.TrustAnchor{
		TrustedKeys: map[string]ed25519.PublicKey{"score-k1": pub},
	}
	rogueTrust := startermemoria.TrustAnchor{
		TrustedKeys: map[string]ed25519.PublicKey{"score-k1": roguePub},
	}

	// Strong improvement on duration[0]: incumbent is [0.72, 0.21, 0.07];
	// synthetic true outcomes are heavily class 2 (deterministic pattern).
	durClass2Heavy := func(phase string, rIdx int, rk string, st, en time.Time) []StarterObservationRow {
		var out []StarterObservationRow
		for k := 0; k < 3; k++ {
			outcome := 2
			if (rIdx*3+k)%10 == 0 {
				outcome = 1
			} else if (rIdx*3+k)%20 == 1 {
				outcome = 0
			}
			out = append(out, StarterObservationRow{
				RootKey:        rk,
				TaskKey:        fmt.Sprintf("tk_%s_%04d_%d", phase, rIdx, k),
				RootStartedUTC: st,
				RootEndedUTC:   en,
				Specialist:     startermemoria.SpecialistDuration,
				Source:         "live_swarm_event",
				Context:        0,
				Outcome:        outcome,
				LabelKnown:     true,
			})
		}
		return out
	}

	t.Run("pass_improved_release_eligible", func(t *testing.T) {
		split := makeExactScoreSplit(t, "synth-pass-v1", StarterSourceReleaseEligible, 120, 40, 60, durClass2Heavy)
		cand := buildSignedCandidateForScore(t, split, priv, "score-k1")
		sc, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
			CandidateTrust: trust,
			EvalUTC:        testScoreAsOfUTC,
			FixtureOnly:    true,
		})
		if err != nil {
			t.Fatalf("ScoreStarterCandidate: %v", err)
		}
		if sc.Verdict != StarterVerdictPass || !sc.FixtureOnly || sc.CanPromoteRelease || !sc.ReleaseEligible {
			t.Fatalf("expected non-promotable fixture-only pass, got verdict=%s fixture=%v promote=%v reasons=%v", sc.Verdict, sc.FixtureOnly, sc.CanPromoteRelease, sc.Reasons)
		}
		if sc.DeclaredComparisonCount != 3 || math.Abs(sc.PerComparisonAlpha-(0.05/3.0)) > 1e-12 {
			t.Fatalf("unexpected Bonferroni setup: count=%d alpha=%g", sc.DeclaredComparisonCount, sc.PerComparisonAlpha)
		}
		if sc.Bootstrap.Resamples != DefaultBootstrapResamples {
			t.Fatalf("expected 5000 resamples, got %d", sc.Bootstrap.Resamples)
		}
		if sc.ShiftedSynthetic.IsHoldoutEvidence || !sc.ShiftedSynthetic.Passed || sc.ShiftedSynthetic.LocalEvidenceAt23999 != 23 {
			t.Fatalf("shifted synthetic invariant unexpected: %+v", sc.ShiftedSynthetic)
		}
		dur := sc.Specialists[0]
		if !dur.Changed || dur.Cold.LogLoss.BonferroniOneSidedUB >= 0 || dur.Cold.Brier.BonferroniOneSidedUB > 0.005 || dur.Warm.StratumHigh.LogLoss.BonferroniOneSidedUB > 0.005 {
			t.Fatalf("duration gate bounds failed: coldLL=%+v coldBrier=%+v warmLL=%+v", dur.Cold.LogLoss, dur.Cold.Brier, dur.Warm.StratumHigh.LogLoss)
		}
		// Ensure canonical round-trip and zero row-level key leakage.
		raw, err := sc.CanonicalBytes()
		if err != nil {
			t.Fatalf("CanonicalBytes: %v", err)
		}
		if _, err := ParseStarterScorecardJSON(raw); err != nil {
			t.Fatalf("ParseStarterScorecardJSON: %v", err)
		}
		if bytes.Contains(raw, []byte("rt_te_")) || bytes.Contains(raw, []byte("tk_te_")) {
			t.Fatal("scorecard JSON leaked row-level RootKey/TaskKey")
		}

		// Forged seal setting FixtureOnly=true && CanPromoteRelease=true must fail Seal and Parse.
		forged := sc
		forged.CanPromoteRelease = true
		if err := forged.Seal(); !errors.Is(err, ErrStarterScorecardInvalid) {
			t.Fatalf("expected forged Seal rejection, got %v", err)
		}
		forgedDigest, err := forged.ComputeDigest()
		if err != nil {
			t.Fatalf("ComputeDigest: %v", err)
		}
		forged.ScorecardSHA256 = forgedDigest
		forgedRaw, err := json.Marshal(forged)
		if err != nil {
			t.Fatalf("json.Marshal forged: %v", err)
		}
		if _, err := ParseStarterScorecardJSON(forgedRaw); !errors.Is(err, ErrStarterScorecardInvalid) {
			t.Fatalf("expected ParseStarterScorecardJSON rejection for forged fixture-only promote, got %v", err)
		}

		// Non-fixture pass on a release-eligible split is promotable.
		scProd, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
			CandidateTrust: trust,
			EvalUTC:        testScoreAsOfUTC,
			FixtureOnly:    false,
		})
		if err != nil {
			t.Fatalf("ScoreStarterCandidate non-fixture: %v", err)
		}
		if scProd.Verdict != StarterVerdictPass || scProd.FixtureOnly || !scProd.CanPromoteRelease || !scProd.ReleaseEligible {
			t.Fatalf("expected promotable non-fixture pass, got verdict=%s fixture=%v promote=%v reasons=%v", scProd.Verdict, scProd.FixtureOnly, scProd.CanPromoteRelease, scProd.Reasons)
		}
	})

	t.Run("local_only_cannot_pass_release", func(t *testing.T) {
		split := makeExactScoreSplit(t, "synth-local-v1", StarterSourceLocalOnly, 120, 40, 60, durClass2Heavy)
		cand := buildSignedCandidateForScore(t, split, priv, "score-k1")
		sc, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
			CandidateTrust: trust,
			EvalUTC:        testScoreAsOfUTC,
		})
		if err != nil {
			t.Fatalf("ScoreStarterCandidate: %v", err)
		}
		if sc.Verdict != StarterVerdictReject || sc.CanPromoteRelease || sc.ReleaseEligible {
			t.Fatalf("local-only must be rejected for release, got verdict=%s promote=%v", sc.Verdict, sc.CanPromoteRelease)
		}
		if !slices.Contains(sc.Reasons, "reject:local_only_not_release_eligible") {
			t.Fatalf("missing local-only rejection reason: %v", sc.Reasons)
		}
		if !sc.AllGatedMetricsPassed || !sc.AllSupportFloorsMet {
			t.Fatalf("expected underlying local-only metrics & support to pass: metrics=%v support=%v", sc.AllGatedMetricsPassed, sc.AllSupportFloorsMet)
		}
	})

	t.Run("worse_candidate_rejected", func(t *testing.T) {
		split := makeExactScoreSplit(t, "synth-worse-v1", StarterSourceReleaseEligible, 120, 40, 60, func(phase string, rIdx int, rk string, st, en time.Time) []StarterObservationRow {
			var out []StarterObservationRow
			for k := 0; k < 3; k++ {
				outcome := 2 // train pulls candidate toward class 2
				if phase == "te" {
					outcome = 0 // test favors incumbent class 0
					if (rIdx+k)%5 == 0 {
						outcome = 1
					}
				}
				out = append(out, StarterObservationRow{
					RootKey: rk, TaskKey: fmt.Sprintf("tk_%s_%04d_%d", phase, rIdx, k),
					RootStartedUTC: st, RootEndedUTC: en,
					Specialist: startermemoria.SpecialistDuration, Source: "live_swarm_event",
					Context: 0, Outcome: outcome, LabelKnown: true,
				})
			}
			return out
		})
		cand := buildSignedCandidateForScore(t, split, priv, "score-k1")
		sc, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
			CandidateTrust: trust, EvalUTC: testScoreAsOfUTC,
		})
		if err != nil {
			t.Fatal(err)
		}
		if sc.Verdict != StarterVerdictReject || sc.CanPromoteRelease || sc.AllGatedMetricsPassed {
			t.Fatalf("worse candidate should reject, got verdict=%s reasons=%v", sc.Verdict, sc.Reasons)
		}
	})

	t.Run("tied_candidate_rejected_by_strict_cold_ll_ub", func(t *testing.T) {
		// Train on exact incumbent proportions (approx 72/21/7) with slight perturbation; test matches incumbent.
		split := makeExactScoreSplit(t, "synth-tied-v1", StarterSourceReleaseEligible, 60, 20, 60, func(phase string, rIdx int, rk string, st, en time.Time) []StarterObservationRow {
			var out []StarterObservationRow
			for k := 0; k < 3; k++ {
				m := (rIdx*3 + k) % 100
				outcome := 0
				if m >= 72 && m < 93 {
					outcome = 1
				} else if m >= 93 {
					outcome = 2
				}
				out = append(out, StarterObservationRow{
					RootKey: rk, TaskKey: fmt.Sprintf("tk_%s_%04d_%d", phase, rIdx, k),
					RootStartedUTC: st, RootEndedUTC: en,
					Specialist: startermemoria.SpecialistDuration, Source: "live_swarm_event",
					Context: 0, Outcome: outcome, LabelKnown: true,
				})
			}
			return out
		})
		cand := buildSignedCandidateForScore(t, split, priv, "score-k1")
		sc, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
			CandidateTrust: trust, EvalUTC: testScoreAsOfUTC,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !sc.Specialists[0].Changed {
			t.Fatal("expected tied fixture to actually change at least one duration row from incumbent")
		}
		if sc.Verdict != StarterVerdictReject {
			t.Fatalf("tied candidate must be rejected by strict cold LL UB < 0, got verdict=%s reasons=%v", sc.Verdict, sc.Reasons)
		}
		if sc.CanPromoteRelease {
			t.Fatal("tied candidate cannot promote")
		}
	})

	t.Run("insufficient_roots_tasks_and_changed_row_floor", func(t *testing.T) {
		// 1. Only 30 test roots (< 50).
		spSmall := makeExactScoreSplit(t, "synth-insuff-roots", StarterSourceReleaseEligible, 120, 40, 30, durClass2Heavy)
		candSmall := buildSignedCandidateForScore(t, spSmall, priv, "score-k1")
		scSmall, err := ScoreStarterCandidate(spSmall, &candSmall.Bundle, candSmall.Provenance, StarterScorecardOptions{
			CandidateTrust: trust, EvalUTC: testScoreAsOfUTC,
		})
		if err != nil || scSmall.Verdict != StarterVerdictInsufficient {
			t.Fatalf("expected insufficient for 30 roots, got verdict=%s err=%v reasons=%v", scSmall.Verdict, err, scSmall.Reasons)
		}

		// 2. 60 test roots, 2 tasks/root = 120 tasks (< 150).
		spTasks := makeExactScoreSplit(t, "synth-insuff-tasks", StarterSourceReleaseEligible, 120, 40, 60, func(phase string, rIdx int, rk string, st, en time.Time) []StarterObservationRow {
			n := 3
			if phase == "te" {
				n = 2
			}
			var out []StarterObservationRow
			for k := 0; k < n; k++ {
				out = append(out, StarterObservationRow{
					RootKey: rk, TaskKey: fmt.Sprintf("tk_%s_%04d_%d", phase, rIdx, k),
					RootStartedUTC: st, RootEndedUTC: en,
					Specialist: startermemoria.SpecialistDuration, Source: "live_swarm_event",
					Context: 0, Outcome: 2, LabelKnown: true,
				})
			}
			return out
		})
		candTasks := buildSignedCandidateForScore(t, spTasks, priv, "score-k1")
		scTasks, err := ScoreStarterCandidate(spTasks, &candTasks.Bundle, candTasks.Provenance, StarterScorecardOptions{
			CandidateTrust: trust, EvalUTC: testScoreAsOfUTC,
		})
		if err != nil || scTasks.Verdict != StarterVerdictInsufficient {
			t.Fatalf("expected insufficient for 120 tasks, got verdict=%s err=%v reasons=%v", scTasks.Verdict, err, scTasks.Reasons)
		}

		// 3. Changed row 1 has only 2 test roots (< 5).
		spRow := makeExactScoreSplit(t, "synth-insuff-row", StarterSourceReleaseEligible, 60, 20, 60, func(phase string, rIdx int, rk string, st, en time.Time) []StarterObservationRow {
			out := durClass2Heavy(phase, rIdx, rk, st, en)
			if phase == "tr" || (phase == "te" && rIdx < 2) {
				out = append(out, StarterObservationRow{
					RootKey: rk, TaskKey: fmt.Sprintf("tk_r1_%s_%04d", phase, rIdx),
					RootStartedUTC: st, RootEndedUTC: en,
					Specialist: startermemoria.SpecialistDuration, Source: "live_swarm_event",
					Context: 1, Outcome: 2, LabelKnown: true,
				})
			}
			return out
		})
		candRow := buildSignedCandidateForScore(t, spRow, priv, "score-k1")
		scRow, err := ScoreStarterCandidate(spRow, &candRow.Bundle, candRow.Provenance, StarterScorecardOptions{
			CandidateTrust: trust, EvalUTC: testScoreAsOfUTC,
		})
		if err != nil || scRow.Verdict != StarterVerdictInsufficient {
			t.Fatalf("expected insufficient for changed row < 5 roots, got verdict=%s err=%v reasons=%v", scRow.Verdict, err, scRow.Reasons)
		}

		// 4. >=50 test roots, >=150 tasks, changed row >=5 roots, but warm >=24 stratum has <20 roots.
		spWarm := makeExactScoreSplit(t, "synth-insuff-warm", StarterSourceReleaseEligible, 60, 20, 50, func(phase string, rIdx int, rk string, st, en time.Time) []StarterObservationRow {
			var out []StarterObservationRow
			// Spread test tasks across contexts 0..4 (10 roots per context = 30 tasks -> only 2 roots >=24 per context, 10 total <20).
			ctx := 0
			if phase == "tr" {
				ctx = rIdx % 2 // train fits rows 0 and 1 (30 roots each)
			} else if phase == "te" {
				ctx = rIdx % 5
			}
			for k := 0; k < 3; k++ {
				out = append(out, StarterObservationRow{
					RootKey: rk, TaskKey: fmt.Sprintf("tk_w_%s_%04d_%d", phase, rIdx, k),
					RootStartedUTC: st, RootEndedUTC: en,
					Specialist: startermemoria.SpecialistDuration, Source: "live_swarm_event",
					Context: ctx, Outcome: 2, LabelKnown: true,
				})
			}
			return out
		})
		candWarm := buildSignedCandidateForScore(t, spWarm, priv, "score-k1")
		seedFalse := false
		scWarm, err := ScoreStarterCandidate(spWarm, &candWarm.Bundle, candWarm.Provenance, StarterScorecardOptions{
			CandidateTrust:          trust,
			EvalUTC:                 testScoreAsOfUTC,
			SeedWarmFromPriorSplits: &seedFalse,
		})
		if err != nil || scWarm.Verdict != StarterVerdictInsufficient || scWarm.Specialists[0].Warm.StratumHigh.DistinctRoots >= StarterScorecardMinWarmGE24Roots {
			t.Fatalf("expected insufficient for warm >=24 roots < 20, got verdict=%s warmRoots=%d err=%v reasons=%v",
				scWarm.Verdict, scWarm.Specialists[0].Warm.StratumHigh.DistinctRoots, err, scWarm.Reasons)
		}
	})

	t.Run("unchanged_when_no_row_meets_train_floor", func(t *testing.T) {
		split := makeExactScoreSplit(t, "synth-unchanged", StarterSourceReleaseEligible, 5, 5, 60, durClass2Heavy)
		cand := buildSignedCandidateForScore(t, split, priv, "score-k1")
		sc, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
			CandidateTrust: trust, EvalUTC: testScoreAsOfUTC,
		})
		if err != nil || sc.Verdict != StarterVerdictUnchanged || sc.DeclaredComparisonCount != 0 || sc.CanPromoteRelease {
			t.Fatalf("expected unchanged, got verdict=%s comps=%d err=%v", sc.Verdict, sc.DeclaredComparisonCount, err)
		}
	})

	t.Run("whole_candidate_rejected_when_one_specialist_fails", func(t *testing.T) {
		split := makeExactScoreSplit(t, "synth-mixed-2spec", StarterSourceReleaseEligible, 120, 40, 60, func(phase string, rIdx int, rk string, st, en time.Time) []StarterObservationRow {
			out := durClass2Heavy(phase, rIdx, rk, st, en)
			// ReworkRisk[0] incumbent is [0.91, 0.09]. Train pulls toward class 1; test favors class 0 (worse!).
			for k := 0; k < 3; k++ {
				rwOut := 1
				if phase == "te" {
					rwOut = 0
				}
				out = append(out, StarterObservationRow{
					RootKey: rk, TaskKey: fmt.Sprintf("tk_rw_%s_%04d_%d", phase, rIdx, k),
					RootStartedUTC: st, RootEndedUTC: en,
					Specialist: startermemoria.SpecialistReworkRisk, Source: "live_swarm_event",
					Context: 0, Outcome: rwOut, LabelKnown: true,
				})
			}
			return out
		})
		cand := buildSignedCandidateForScore(t, split, priv, "score-k1")
		sc, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
			CandidateTrust: trust, EvalUTC: testScoreAsOfUTC,
		})
		if err != nil {
			t.Fatal(err)
		}
		if sc.DeclaredComparisonCount != 6 || math.Abs(sc.PerComparisonAlpha-(0.05/6.0)) > 1e-12 {
			t.Fatalf("expected 6 Bonferroni comparisons, got %d alpha=%g", sc.DeclaredComparisonCount, sc.PerComparisonAlpha)
		}
		if sc.Verdict != StarterVerdictReject || sc.CanPromoteRelease {
			t.Fatalf("whole candidate must be rejected when rework_risk fails, got verdict=%s", sc.Verdict)
		}
		if !slices.Contains(sc.PassedSpecialists, "duration") || !slices.Contains(sc.FailedSpecialists, "rework_risk") {
			t.Fatalf("expected duration pass + rework_risk fail, got passed=%v failed=%v", sc.PassedSpecialists, sc.FailedSpecialists)
		}
	})

	t.Run("definite_failure_not_masked_by_undersupported_specialist", func(t *testing.T) {
		// duration has full support (60 test roots) and fails cold log loss (trained on 2, tested on 0);
		// rework_risk is changed in train/val but has only 30 test roots (<50, under-supported).
		// Must return reject, NOT insufficient.
		split := makeExactScoreSplit(t, "synth-fail-vs-insuff", StarterSourceReleaseEligible, 120, 40, 60, func(phase string, rIdx int, rk string, st, en time.Time) []StarterObservationRow {
			var out []StarterObservationRow
			durOut := 2
			if phase == "te" {
				durOut = 0
			}
			for k := 0; k < 3; k++ {
				out = append(out, StarterObservationRow{
					RootKey: rk, TaskKey: fmt.Sprintf("tk_d_%s_%04d_%d", phase, rIdx, k),
					RootStartedUTC: st, RootEndedUTC: en,
					Specialist: startermemoria.SpecialistDuration, Source: "live_swarm_event",
					Context: 0, Outcome: durOut, LabelKnown: true,
				})
			}
			if phase != "te" || rIdx < 30 {
				for k := 0; k < 3; k++ {
					out = append(out, StarterObservationRow{
						RootKey: rk, TaskKey: fmt.Sprintf("tk_rw_%s_%04d_%d", phase, rIdx, k),
						RootStartedUTC: st, RootEndedUTC: en,
						Specialist: startermemoria.SpecialistReworkRisk, Source: "live_swarm_event",
						Context: 0, Outcome: 1, LabelKnown: true,
					})
				}
			}
			return out
		})
		cand := buildSignedCandidateForScore(t, split, priv, "score-k1")
		sc, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
			CandidateTrust: trust, EvalUTC: testScoreAsOfUTC,
		})
		if err != nil {
			t.Fatal(err)
		}
		if sc.Verdict != StarterVerdictReject || sc.CanPromoteRelease {
			t.Fatalf("definite duration failure must not be masked by under-supported rework_risk: verdict=%s reasons=%v", sc.Verdict, sc.Reasons)
		}

		// When the ONLY changed specialist is under-supported and fails metrics, stay insufficient.
		splitOnlyUnder := makeExactScoreSplit(t, "synth-only-under-fail", StarterSourceReleaseEligible, 120, 40, 60, func(phase string, rIdx int, rk string, st, en time.Time) []StarterObservationRow {
			if phase == "te" && rIdx >= 30 {
				return nil
			}
			rwOut := 1
			if phase == "te" {
				rwOut = 0
			}
			var out []StarterObservationRow
			for k := 0; k < 3; k++ {
				out = append(out, StarterObservationRow{
					RootKey: rk, TaskKey: fmt.Sprintf("tk_rwu_%s_%04d_%d", phase, rIdx, k),
					RootStartedUTC: st, RootEndedUTC: en,
					Specialist: startermemoria.SpecialistReworkRisk, Source: "live_swarm_event",
					Context: 0, Outcome: rwOut, LabelKnown: true,
				})
			}
			return out
		})
		candUnder := buildSignedCandidateForScore(t, splitOnlyUnder, priv, "score-k1")
		scUnder, err := ScoreStarterCandidate(splitOnlyUnder, &candUnder.Bundle, candUnder.Provenance, StarterScorecardOptions{
			CandidateTrust: trust, EvalUTC: testScoreAsOfUTC,
		})
		if err != nil {
			t.Fatal(err)
		}
		if scUnder.Verdict != StarterVerdictInsufficient || scUnder.CanPromoteRelease {
			t.Fatalf("under-supported metric failure alone must remain insufficient, got verdict=%s reasons=%v", scUnder.Verdict, scUnder.Reasons)
		}
	})

	t.Run("baseline_export_trust_anchor_and_tamper_guards", func(t *testing.T) {
		split := makeExactScoreSplit(t, "synth-guards", StarterSourceReleaseEligible, 120, 40, 60, durClass2Heavy)
		cand := buildSignedCandidateForScore(t, split, priv, "score-k1")

		// --allow-baseline-export is never promotion.
		scBase, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
			CandidateTrust:      trust,
			EvalUTC:             testScoreAsOfUTC,
			AllowBaselineExport: true,
		})
		if err != nil || scBase.Verdict != StarterVerdictReject || scBase.CanPromoteRelease || !slices.Contains(scBase.Reasons, "reject:baseline_export_not_promotion") {
			t.Fatalf("allow-baseline-export must reject: verdict=%s err=%v reasons=%v", scBase.Verdict, err, scBase.Reasons)
		}

		// Missing test-only trust anchor.
		if _, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{}); !errors.Is(err, ErrStarterScorecardInvalid) {
			t.Fatalf("expected ErrStarterScorecardInvalid for empty trust anchor, got %v", err)
		}
		// Rogue trust anchor.
		if _, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{CandidateTrust: rogueTrust}); !errors.Is(err, ErrStarterScorecardConflict) {
			t.Fatalf("expected ErrStarterScorecardConflict for rogue trust anchor, got %v", err)
		}
		// Tampered candidate bundle digest.
		badCand := cand.Bundle
		badCand.Duration[0] = [3]float64{0.1, 0.2, 0.7}
		if _, err := ScoreStarterCandidate(split, &badCand, cand.Provenance, StarterScorecardOptions{CandidateTrust: trust}); !errors.Is(err, ErrStarterScorecardConflict) {
			t.Fatalf("expected ErrStarterScorecardConflict for tampered candidate, got %v", err)
		}
		// Flipped Test outcome leaving manifest counts and digests intact must be rejected.
		flippedSplit := split
		flippedSplit.Test.Rows = slices.Clone(split.Test.Rows)
		flippedSplit.Test.Rows[0].Row.Outcome = 0
		if _, err := ScoreStarterCandidate(flippedSplit, &cand.Bundle, cand.Provenance, StarterScorecardOptions{CandidateTrust: trust}); !errors.Is(err, ErrStarterScorecardConflict) {
			t.Fatalf("expected ErrStarterScorecardConflict for flipped Test outcome, got %v", err)
		}
		// Tampered Test row context leaving cohort unsealed support field intact must be rejected.
		ctxSplit := split
		ctxSplit.Test.Rows = slices.Clone(split.Test.Rows)
		ctxSplit.Test.Rows[0].Row.Context = 1
		if _, err := ScoreStarterCandidate(ctxSplit, &cand.Bundle, cand.Provenance, StarterScorecardOptions{CandidateTrust: trust}); !errors.Is(err, ErrStarterScorecardConflict) {
			t.Fatalf("expected ErrStarterScorecardConflict for tampered Test context, got %v", err)
		}
		// Embedded production pin untouched.
		if startermemoria.EmbeddedBundleSHA256 != "473eef5584e2eee81b0f00ba6a9b0a43877cc61df8b9e6d5fb030dc4cc80c8d9" {
			t.Fatal("EmbeddedBundleSHA256 mutated")
		}
	})
}

func TestStarterScorecardWarmReplayPreRootHistoryAndStrata(t *testing.T) {
	priv, pub := testScoreKeyPair(0x52)
	trust := startermemoria.TrustAnchor{TrustedKeys: map[string]ed25519.PublicKey{"k-warm": pub}}

	// 30 sequential test roots, 2 tasks/root on duration[0], starting from 0 prior history.
	split := makeExactScoreSplit(t, "synth-warm-strata", StarterSourceReleaseEligible, 2, 2, 30, func(phase string, rIdx int, rk string, st, en time.Time) []StarterObservationRow {
		if phase != "te" {
			return nil
		}
		return []StarterObservationRow{
			{RootKey: rk, TaskKey: fmt.Sprintf("tk_%02d_a", rIdx), RootStartedUTC: st, RootEndedUTC: en, Specialist: startermemoria.SpecialistDuration, Source: "live_swarm_event", Context: 0, Outcome: 0, LabelKnown: true},
			{RootKey: rk, TaskKey: fmt.Sprintf("tk_%02d_b", rIdx), RootStartedUTC: st, RootEndedUTC: en, Specialist: startermemoria.SpecialistDuration, Source: "live_swarm_event", Context: 0, Outcome: 1, LabelKnown: true},
		}
	})
	cand := buildSignedCandidateForScore(t, split, priv, "k-warm")
	seedFalse := false
	sc, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
		CandidateTrust:          trust,
		EvalUTC:                 testScoreAsOfUTC,
		SeedWarmFromPriorSplits: &seedFalse,
	})
	if err != nil {
		t.Fatal(err)
	}
	w := sc.Specialists[0].Warm
	// Root 0 -> prior 0 (1 root, 2 tasks); roots 1..11 -> prior 2..22 (11 roots, 22 tasks); roots 12..29 -> prior 24..58 (18 roots, 36 tasks).
	if w.StratumZero.DistinctRoots != 1 || w.StratumZero.TaskCount != 2 {
		t.Fatalf("stratum 0 = %d roots / %d tasks, want 1/2 (score-before-advance violated)", w.StratumZero.DistinctRoots, w.StratumZero.TaskCount)
	}
	if w.StratumMid.DistinctRoots != 11 || w.StratumMid.TaskCount != 22 {
		t.Fatalf("stratum 1-23 = %d roots / %d tasks, want 11/22", w.StratumMid.DistinctRoots, w.StratumMid.TaskCount)
	}
	if w.StratumHigh.DistinctRoots != 18 || w.StratumHigh.TaskCount != 36 {
		t.Fatalf("stratum >=24 = %d roots / %d tasks, want 18/36", w.StratumHigh.DistinctRoots, w.StratumHigh.TaskCount)
	}
	if w.Overall.TaskCount != 60 || w.Overall.DistinctRoots != 30 {
		t.Fatalf("warm overall = %d roots / %d tasks, want 30/60", w.Overall.DistinctRoots, w.Overall.TaskCount)
	}
}

func TestStarterScorecardIncumbentParityWithAblationAndShuffleInvariance(t *testing.T) {
	priv, pub := testScoreKeyPair(0x63)
	trust := startermemoria.TrustAnchor{TrustedKeys: map[string]ed25519.PublicKey{"k-par": pub}}

	seed := DefaultBootstrapSeed ^ 0x55aa55aa11223344
	evalDS, _ := BuildCleanSyntheticStarterDataset(seed)
	embedded, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}

	// Build B1 rows from evalDS.Records (same seed & records as internal/turnloop/replay/ablation/starter.go).
	rootOrder := make(map[string]int)
	var rows []StarterObservationRow
	for _, rec := range evalDS.Records {
		ctx := rec.Proposal.ContextIndex
		act := rec.Outcome.ActualDurationBucket
		if ctx < 0 || ctx >= startermemoria.DurationContexts || act < 0 || act >= startermemoria.DurationClasses {
			continue
		}
		if _, ok := rootOrder[rec.RootID]; !ok {
			rootOrder[rec.RootID] = len(rootOrder)
		}
		st := testScoreBaseUTC.Add(time.Duration(rootOrder[rec.RootID]) * 10 * time.Minute)
		rows = append(rows, StarterObservationRow{
			RootKey:        "rt_" + strings.ReplaceAll(rec.RootID, "/", "_"),
			TaskKey:        "tk_" + strings.ReplaceAll(rec.TaskID, "/", "_"),
			RootStartedUTC: st,
			RootEndedUTC:   st.Add(5 * time.Minute),
			Specialist:     startermemoria.SpecialistDuration,
			Source:         "live_swarm_event",
			Context:        ctx,
			Outcome:        act,
			LabelKnown:     true,
		})
	}
	// Put all evalDS roots into Test by setting train/val cutoffs before testScoreBaseUTC.
	split, err := BuildStarterSplit(rows, StarterSplitOptions{
		DatasetID:      "synth-ablation-parity",
		SourceClass:    StarterSourceReleaseEligible,
		TrainCutoffUTC: testScoreBaseUTC.Add(-2 * time.Hour),
		ValCutoffUTC:   testScoreBaseUTC.Add(-1 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	cand := buildSignedCandidateForScore(t, split, priv, "k-par")
	sc, err := ScoreStarterCandidate(split, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
		CandidateTrust: trust,
		EvalUTC:        testScoreAsOfUTC,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Reference calculation matching internal/turnloop/replay/ablation/starter.go (root-averaged, eps=1e-6).
	env := startermemoria.DefaultCompatEnv()
	cfg := startermemoria.DefaultBlendConfig()
	byRoot := make(map[string][][2]float64)
	for _, r := range rows {
		res := startermemoria.BlendPosterior(embedded, startermemoria.SpecialistDuration, r.Context, nil, env, testScoreAsOfUTC.Unix(), cfg)
		p := res.Probabilities
		pAct := p[r.Outcome]
		if pAct < 1e-6 {
			pAct = 1e-6
		}
		ll := -math.Log(pAct)
		var bs float64
		for k := 0; k < 3; k++ {
			y := 0.0
			if k == r.Outcome {
				y = 1.0
			}
			d := p[k] - y
			bs += d * d
		}
		byRoot[r.RootKey] = append(byRoot[r.RootKey], [2]float64{ll, bs})
	}
	var sumLL, sumBS float64
	for _, vals := range byRoot {
		var rLL, rBS float64
		for _, v := range vals {
			rLL += v[0]
			rBS += v[1]
		}
		sumLL += rLL / float64(len(vals))
		sumBS += rBS / float64(len(vals))
	}
	wantLL := sumLL / float64(len(byRoot))
	wantBS := sumBS / float64(len(byRoot))

	got := sc.Specialists[0].Cold.Incumbent
	if math.Abs(got.LogLoss-wantLL) > 1e-12 || math.Abs(got.Brier-wantBS) > 1e-12 {
		t.Fatalf("ablation parity mismatch: got LL=%.15f Brier=%.15f, want LL=%.15f Brier=%.15f", got.LogLoss, got.Brier, wantLL, wantBS)
	}

	// Shuffle invariance of Test.Rows -> identical canonical scorecard & digest.
	shuffled := split
	shuffled.Test.Rows = slices.Clone(split.Test.Rows)
	slices.Reverse(shuffled.Test.Rows)
	sc2, err := ScoreStarterCandidate(shuffled, &cand.Bundle, cand.Provenance, StarterScorecardOptions{
		CandidateTrust: trust,
		EvalUTC:        testScoreAsOfUTC,
	})
	if err != nil {
		t.Fatal(err)
	}
	if sc.ScorecardSHA256 != sc2.ScorecardSHA256 {
		t.Fatalf("shuffle changed scorecard digest: %s vs %s", sc.ScorecardSHA256, sc2.ScorecardSHA256)
	}

	// Ensure Scorecard marshals cleanly via standard json.Marshal.
	if _, err := json.Marshal(sc); err != nil {
		t.Fatalf("json.Marshal(sc): %v", err)
	}
}
