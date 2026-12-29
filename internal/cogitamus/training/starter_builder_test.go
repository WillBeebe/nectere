package training

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

func testBuilderAsOf() time.Time {
	return time.Date(2026, 12, 26, 16, 0, 0, 0, time.UTC)
}

func cloneTestStarterBundle(b *startermemoria.StarterBundle) *startermemoria.StarterBundle {
	cp := *b
	return &cp
}

func makeSynthStarterObsRows(
	base time.Time,
	numTrain, numVal, numTest int,
	sp startermemoria.SpecialistID,
	ctx, outcome int,
	prefix string,
) []StarterObservationRow {
	total := numTrain + numVal + numTest
	rows := make([]StarterObservationRow, 0, total)
	for i := 0; i < total; i++ {
		st := base.Add(time.Duration(i) * time.Hour)
		en := st.Add(30 * time.Minute)
		rows = append(rows, StarterObservationRow{
			RootKey:        fmt.Sprintf("rt_%s_%04d", prefix, i),
			TaskKey:        fmt.Sprintf("tk_%s_%04d", prefix, i),
			RootStartedUTC: st,
			RootEndedUTC:   en,
			Specialist:     sp,
			Context:        ctx,
			Outcome:        outcome,
			LabelKnown:     true,
			Source:         "exposure_record",
		})
	}
	return rows
}

func buildCutoffsSplit(
	t *testing.T,
	rows []StarterObservationRow,
	sc StarterSourceClass,
	trainCut, valCut time.Time,
) StarterSplitResult {
	t.Helper()
	res, err := BuildStarterSplit(rows, StarterSplitOptions{
		DatasetID:      "starter-b2-fixture",
		SourceClass:    sc,
		TrainCutoffUTC: trainCut,
		ValCutoffUTC:   valCut,
	})
	if err != nil {
		t.Fatalf("BuildStarterSplit: %v", err)
	}
	return res
}

func findRowDecision(t *testing.T, decisions []StarterRowDecision, sp startermemoria.SpecialistID, ctx int) StarterRowDecision {
	t.Helper()
	for _, d := range decisions {
		if d.Specialist == sp && d.Context == ctx {
			return d
		}
	}
	t.Fatalf("missing row decision for (%s, %d)", sp, ctx)
	return StarterRowDecision{}
}

func TestStarterBuilderEmptyDataPreservesIncumbent(t *testing.T) {
	t.Parallel()
	embBefore := startermemoria.EmbeddedBundleJSON()
	embSumBefore := sha256.Sum256(embBefore)

	split, err := BuildStarterSplit(nil, StarterSplitOptions{
		DatasetID:   "empty-starter-corpus",
		SourceClass: StarterSourceReleaseEligible,
	})
	if err != nil {
		t.Fatalf("BuildStarterSplit(empty): %v", err)
	}

	inc, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	incSnap := cloneTestStarterBundle(inc)

	res, err := BuildStarterCandidate(split, StarterBuilderOptions{
		Incumbent:      inc,
		AsOfUTC:        testBuilderAsOf(),
		SourceRevision: "rev_empty_01",
	})
	if err != nil {
		t.Fatalf("BuildStarterCandidate(empty): %v", err)
	}

	if *inc != *incSnap {
		t.Fatal("BuildStarterCandidate mutated caller incumbent struct")
	}
	if res.Bundle.Source == startermemoria.SourceEmbeddedPinned {
		t.Fatalf("candidate bundle must not use %q source", startermemoria.SourceEmbeddedPinned)
	}
	if res.Bundle.Source != startermemoria.SourceVerifiedArtifact {
		t.Fatalf("expected source %q, got %q", startermemoria.SourceVerifiedArtifact, res.Bundle.Source)
	}
	if res.Bundle.Duration != inc.Duration ||
		res.Bundle.ReworkRisk != inc.ReworkRisk ||
		res.Bundle.EligibilityWake != inc.EligibilityWake ||
		res.Bundle.TaperCache != inc.TaperCache {
		t.Fatal("empty dataset must copy all incumbent probabilities unchanged")
	}

	if err := res.Provenance.Validate(); err != nil {
		t.Fatalf("Provenance.Validate: %v", err)
	}
	parsedProv, err := ParseStarterCandidateProvenanceJSON(res.ProvenanceJSON)
	if err != nil {
		t.Fatalf("ParseStarterCandidateProvenanceJSON: %v", err)
	}
	if !parsedProv.CandidateFrozenBeforeTest || parsedProv.PriorMass != 12.0 || parsedProv.MinRowRoots != 10 {
		t.Fatalf("unexpected provenance constants: %+v", parsedProv)
	}
	for _, spSum := range parsedProv.Specialists {
		switch spSum.Specialist {
		case startermemoria.SpecialistEligibilityWake, startermemoria.SpecialistTaperCache:
			if !spSum.CarriedForward || spSum.CarriedForwardReason != CarriedForwardNoDirectLabels {
				t.Fatalf("expected %s carried_forward:no_direct_labels, got %+v", spSum.Specialist, spSum)
			}
		default:
			if spSum.CarriedForward || spSum.FittedRows != 0 {
				t.Fatalf("expected zero fitted rows on empty %s, got %+v", spSum.Specialist, spSum)
			}
		}
	}

	embAfter := startermemoria.EmbeddedBundleJSON()
	if sha256.Sum256(embAfter) != embSumBefore {
		t.Fatal("embedded bundle asset bytes changed")
	}
}

func TestStarterBuilderFixedPriorUnsupportedAndCarriedForward(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)

	// Duration ctx=0: 12 train roots (all class 2) -> >=10 roots, MUST fit with 12-unit prior.
	// Duration ctx=1: 9 train roots (all class 2) -> <10 roots, MUST copy incumbent verbatim (no cross-row leakage).
	// ReworkRisk ctx=4: 10 train roots (8 outcome 0, 2 outcome 1) -> >=10 roots, MUST fit.
	// Validation ctx=0: 2 roots; Test ctx=0: 2 roots.
	var rows []StarterObservationRow
	rows = append(rows, makeSynthStarterObsRows(base, 12, 2, 2, startermemoria.SpecialistDuration, 0, 2, "dur0")...)
	for i := 0; i < 9; i++ {
		st := base.Add(time.Duration(i) * time.Hour)
		en := st.Add(15 * time.Minute)
		rows = append(rows, StarterObservationRow{
			RootKey:        fmt.Sprintf("rt_dur1_%02d", i),
			TaskKey:        "tk_0",
			RootStartedUTC: st,
			RootEndedUTC:   en,
			Specialist:     startermemoria.SpecialistDuration,
			Context:        1,
			Outcome:        2,
			LabelKnown:     true,
			Source:         "swarm_history",
		})
	}
	for i := 0; i < 10; i++ {
		st := base.Add(time.Duration(i) * time.Hour)
		en := st.Add(20 * time.Minute)
		out := 0
		if i >= 8 {
			out = 1
		}
		rows = append(rows, StarterObservationRow{
			RootKey:        fmt.Sprintf("rt_rw4_%02d", i),
			TaskKey:        "tk_rw",
			RootStartedUTC: st,
			RootEndedUTC:   en,
			Specialist:     startermemoria.SpecialistReworkRisk,
			Context:        4,
			Outcome:        out,
			LabelKnown:     true,
			Source:         "exposure_record",
		})
	}

	trainCut := base.Add(12 * time.Hour)
	valCut := base.Add(14 * time.Hour)
	split := buildCutoffsSplit(t, rows, StarterSourceReleaseEligible, trainCut, valCut)

	inc, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	incSnap := cloneTestStarterBundle(inc)

	res, err := BuildStarterCandidate(split, StarterBuilderOptions{
		Incumbent:      inc,
		AsOfUTC:        testBuilderAsOf(),
		SourceRevision: "commit_4867882",
	})
	if err != nil {
		t.Fatalf("BuildStarterCandidate: %v", err)
	}

	// Verify exact 12-unit prior formula on Duration[0]: obs=[0,0,12], inc=[0.72, 0.21, 0.07]
	wantDur0 := [3]float64{
		(0 + 12*incSnap.Duration[0][0]) / 24.0,
		(0 + 12*incSnap.Duration[0][1]) / 24.0,
		(12 + 12*incSnap.Duration[0][2]) / 24.0,
	}
	for k := 0; k < 3; k++ {
		if math.Abs(res.Bundle.Duration[0][k]-wantDur0[k]) > 1e-12 {
			t.Fatalf("Duration[0][%d] = %.15f, want %.15f", k, res.Bundle.Duration[0][k], wantDur0[k])
		}
	}

	// Unsupported Duration ctx=1 (9 roots < 10) and ctx=2..8 (0 roots) must match incumbent verbatim.
	for ctx := 1; ctx < startermemoria.DurationContexts; ctx++ {
		if res.Bundle.Duration[ctx] != incSnap.Duration[ctx] {
			t.Fatalf("Duration[%d] changed despite <10 roots: got %v, want %v", ctx, res.Bundle.Duration[ctx], incSnap.Duration[ctx])
		}
	}
	d1Dec := findRowDecision(t, res.Provenance.RowDecisions, startermemoria.SpecialistDuration, 1)
	if d1Dec.Decision != StarterRowCopiedUnchanged || d1Dec.Reason != StarterReasonInsufficientRoots || d1Dec.DistinctTrainRoots != 9 {
		t.Fatalf("unexpected Duration[1] decision: %+v", d1Dec)
	}

	// Verify ReworkRisk[4]: obs=[8,2], inc=[0.74, 0.26] -> 10 + 12 = 22 total mass.
	wantRW4 := [2]float64{
		(8 + 12*incSnap.ReworkRisk[4][0]) / 22.0,
		(2 + 12*incSnap.ReworkRisk[4][1]) / 22.0,
	}
	for k := 0; k < 2; k++ {
		if math.Abs(res.Bundle.ReworkRisk[4][k]-wantRW4[k]) > 1e-12 {
			t.Fatalf("ReworkRisk[4][%d] = %.15f, want %.15f", k, res.Bundle.ReworkRisk[4][k], wantRW4[k])
		}
	}
	for ctx := 0; ctx < startermemoria.ReworkRiskContexts; ctx++ {
		if ctx != 4 && res.Bundle.ReworkRisk[ctx] != incSnap.ReworkRisk[ctx] {
			t.Fatalf("unsupported ReworkRisk[%d] mutated", ctx)
		}
	}

	// EligibilityWake and TaperCache must remain unchanged and marked carried_forward:no_direct_labels.
	if res.Bundle.EligibilityWake != incSnap.EligibilityWake || res.Bundle.TaperCache != incSnap.TaperCache {
		t.Fatal("carried-forward tables must match incumbent verbatim")
	}
	if !res.Provenance.Specialists[2].CarriedForward || res.Provenance.Specialists[2].CarriedForwardReason != CarriedForwardNoDirectLabels {
		t.Fatalf("expected EligibilityWake carried forward, got %+v", res.Provenance.Specialists[2])
	}
	if !res.Provenance.Specialists[3].CarriedForward || res.Provenance.Specialists[3].CarriedForwardReason != CarriedForwardNoDirectLabels {
		t.Fatalf("expected TaperCache carried forward, got %+v", res.Provenance.Specialists[3])
	}
	if res.Provenance.ValidationSanity.EvaluatedTasks != 2 || res.Provenance.ValidationSanity.HasTiedCandidateRow {
		t.Fatalf("unexpected validation sanity: %+v", res.Provenance.ValidationSanity)
	}

	// Candidate frozen before test scoring: altering Test split must not change candidate BundleJSON.
	rowsChangedTest := append([]StarterObservationRow(nil), rows...)
	for i := range rowsChangedTest {
		if rowsChangedTest[i].RootStartedUTC.Compare(valCut) >= 0 {
			rowsChangedTest[i].Outcome = 0
		}
	}
	split2 := buildCutoffsSplit(t, rowsChangedTest, StarterSourceReleaseEligible, trainCut, valCut)
	res2, err := BuildStarterCandidate(split2, StarterBuilderOptions{
		Incumbent:             inc,
		AsOfUTC:               testBuilderAsOf(),
		SourceRevision:        "commit_4867882",
		ExpectedManifestSHA256: split2.Manifest.ManifestSHA256,
	})
	if err != nil {
		t.Fatalf("BuildStarterCandidate(modified test): %v", err)
	}
	if !bytes.Equal(res.BundleJSON, res2.BundleJSON) {
		t.Fatal("modifying held-out test split altered candidate bundle bytes")
	}
}

func TestStarterBuilderLargeRootDominationBounded(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)

	var rows []StarterObservationRow
	// 10 single-task roots in ReworkRisk ctx=0 with outcome 0 -> weighted mass [10, 0].
	rows = append(rows, makeSynthStarterObsRows(base, 10, 1, 1, startermemoria.SpecialistReworkRisk, 0, 0, "small")...)
	// 1 giant root in train with 500 tasks in ReworkRisk ctx=0 all outcome 1 -> unit mass 1.0 total!
	stGiant := base.Add(30 * time.Minute)
	enGiant := stGiant.Add(15 * time.Minute)
	for k := 0; k < 500; k++ {
		rows = append(rows, StarterObservationRow{
			RootKey:        "rt_giant_domination",
			TaskKey:        fmt.Sprintf("tk_giant_%04d", k),
			RootStartedUTC: stGiant,
			RootEndedUTC:   enGiant,
			Specialist:     startermemoria.SpecialistReworkRisk,
			Context:        0,
			Outcome:        1,
			LabelKnown:     true,
			Source:         "swarm_history",
		})
	}
	// Another giant root alone in Duration ctx=5 (300 tasks, but only 1 distinct root < 10) -> must stay unchanged.
	for k := 0; k < 300; k++ {
		rows = append(rows, StarterObservationRow{
			RootKey:        "rt_giant_single_ctx5",
			TaskKey:        fmt.Sprintf("tk_dur5_%04d", k),
			RootStartedUTC: base.Add(40 * time.Minute),
			RootEndedUTC:   base.Add(55 * time.Minute),
			Specialist:     startermemoria.SpecialistDuration,
			Context:        5,
			Outcome:        2,
			LabelKnown:     true,
			Source:         "swarm_history",
		})
	}

	split := buildCutoffsSplit(t, rows, StarterSourceReleaseEligible, base.Add(10*time.Hour), base.Add(11*time.Hour))
	inc, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	res, err := BuildStarterCandidate(split, StarterBuilderOptions{
		Incumbent: inc,
		AsOfUTC:   testBuilderAsOf(),
	})
	if err != nil {
		t.Fatalf("BuildStarterCandidate: %v", err)
	}

	// Unit mass: [10, 1] + 12*[0.91, 0.09] = [20.92, 2.08] / 23.0 -> clean dominates defect (~0.9095 vs ~0.0904).
	wantP0 := (10.0 + 12.0*inc.ReworkRisk[0][0]) / 23.0
	if math.Abs(res.Bundle.ReworkRisk[0][0]-wantP0) > 1e-12 {
		t.Fatalf("large-root domination check failed: p0=%.15f want=%.15f", res.Bundle.ReworkRisk[0][0], wantP0)
	}
	if res.Bundle.ReworkRisk[0][0] <= 0.90 {
		t.Fatalf("giant root overwhelmed 10 clean roots: %v", res.Bundle.ReworkRisk[0])
	}
	// Giant single root in Duration[5] must NOT trigger fitting (1 < 10 distinct roots).
	if res.Bundle.Duration[5] != inc.Duration[5] {
		t.Fatalf("Duration[5] mutated from single 300-task root: got %v, want %v", res.Bundle.Duration[5], inc.Duration[5])
	}
}

func TestStarterBuilderTiedFittedRowRetainsIncumbentWithReason(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC)
	inc, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	// ReworkRisk[0] incumbent is [0.91, 0.09]; 12*inc = [10.92, 1.08].
	// Construct 11 train roots summing to obs=[0.58, 10.42] so posterior = [11.50, 11.50] / 23 = [0.5, 0.5] (exact tie!).
	var rows []StarterObservationRow
	for i := 0; i < 10; i++ {
		st := base.Add(time.Duration(i) * time.Hour)
		rows = append(rows, StarterObservationRow{
			RootKey:        fmt.Sprintf("rt_tie_%02d", i),
			TaskKey:        "tk_0",
			RootStartedUTC: st,
			RootEndedUTC:   st.Add(15 * time.Minute),
			Specialist:     startermemoria.SpecialistReworkRisk,
			Context:        0,
			Outcome:        1,
			LabelKnown:     true,
			Source:         "exposure_record",
		})
	}
	stMix := base.Add(10 * time.Hour)
	for k := 0; k < 100; k++ {
		outcome := 1
		if k < 58 {
			outcome = 0
		}
		rows = append(rows, StarterObservationRow{
			RootKey:        "rt_tie_mixed",
			TaskKey:        fmt.Sprintf("tk_mix_%03d", k),
			RootStartedUTC: stMix,
			RootEndedUTC:   stMix.Add(15 * time.Minute),
			Specialist:     startermemoria.SpecialistReworkRisk,
			Context:        0,
			Outcome:        outcome,
			LabelKnown:     true,
			Source:         "exposure_record",
		})
	}

	split := buildCutoffsSplit(t, rows, StarterSourceReleaseEligible, base.Add(12*time.Hour), base.Add(13*time.Hour))
	res, err := BuildStarterCandidate(split, StarterBuilderOptions{
		Incumbent: inc,
		AsOfUTC:   testBuilderAsOf(),
	})
	if err != nil {
		t.Fatalf("BuildStarterCandidate(tie): %v", err)
	}

	if res.Bundle.ReworkRisk[0] != inc.ReworkRisk[0] {
		t.Fatalf("tied fitted row was not reverted to incumbent: got %v, want %v", res.Bundle.ReworkRisk[0], inc.ReworkRisk[0])
	}
	dec := findRowDecision(t, res.Provenance.RowDecisions, startermemoria.SpecialistReworkRisk, 0)
	if dec.Decision != StarterRowRetainedIncumbent || dec.Reason != StarterReasonTiedPosterior || dec.Detail == "" {
		t.Fatalf("expected retained_incumbent tie decision with detail, got %+v", dec)
	}
	if res.Provenance.Specialists[1].TiedRetainedRows != 1 || res.Provenance.Specialists[1].FittedRows != 0 {
		t.Fatalf("unexpected ReworkRisk summary on tie: %+v", res.Provenance.Specialists[1])
	}

	// Verify SmoothStarterPriorRow also flags near-ties within TieEpsilon (3e-10 < 1e-9) and 3-class top-2 ties.
	_, tiedNear, _, err := SmoothStarterPriorRow([]float64{5.0 + 1e-10, 5.0}, []float64{0.5, 0.5}, StarterCandidatePriorMass)
	if err != nil || !tiedNear {
		t.Fatalf("expected near-tie within TieEpsilon, got tied=%v err=%v", tiedNear, err)
	}
	_, tied3Class, _, err := SmoothStarterPriorRow([]float64{8.5, 8.5, 1.0}, []float64{0.35, 0.35, 0.30}, StarterCandidatePriorMass)
	if err != nil || !tied3Class {
		t.Fatalf("expected 3-class top-2 tie within TieEpsilon, got tied=%v err=%v", tied3Class, err)
	}
}

func TestStarterBuilderRejectsNonFiniteMalformedAndConflictingDigests(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 11, 4, 0, 0, 0, 0, time.UTC)
	rows := makeSynthStarterObsRows(base, 10, 1, 1, startermemoria.SpecialistDuration, 0, 2, "valid")
	split := buildCutoffsSplit(t, rows, StarterSourceReleaseEligible, base.Add(10*time.Hour), base.Add(11*time.Hour))
	inc, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	incBundleSHA, err := inc.CanonicalBundleSHA256()
	if err != nil {
		t.Fatal(err)
	}

	// 1. Conflicting immutable digests.
	badHex := "0000000000000000000000000000000000000000000000000000000000000000"
	for _, tc := range []struct {
		name string
		opts StarterBuilderOptions
	}{
		{"wrong_manifest_sha", StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf(), ExpectedManifestSHA256: badHex}},
		{"wrong_input_digest", StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf(), ExpectedInputDigest: badHex}},
		{"wrong_incumbent_bundle_sha", StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf(), ExpectedIncumbentBundleSHA256: badHex}},
		{"wrong_incumbent_payload_sha", StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf(), ExpectedIncumbentPayloadSHA256: badHex}},
		{"zero_as_of", StarterBuilderOptions{Incumbent: inc}},
		{"embedded_pinned_relabel", StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf(), Source: startermemoria.SourceEmbeddedPinned}},
		{"wrong_signature_id", StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf(), SigningKey: make(ed25519.PrivateKey, ed25519.PrivateKeySize)}},
	} {
		if _, err := BuildStarterCandidate(split, tc.opts); err == nil {
			t.Fatalf("%s: expected error, got nil", tc.name)
		}
	}

	// Matching pins succeed.
	if _, err := BuildStarterCandidate(split, StarterBuilderOptions{
		Incumbent:                      inc,
		AsOfUTC:                        testBuilderAsOf(),
		ExpectedManifestSHA256:         split.Manifest.ManifestSHA256,
		ExpectedInputDigest:            split.Manifest.InputDigest,
		ExpectedIncumbentBundleSHA256:  incBundleSHA,
		ExpectedIncumbentPayloadSHA256: inc.BundleSHA256,
		RequireReleaseEligible:         true,
	}); err != nil {
		t.Fatalf("matching digest pins failed: %v", err)
	}

	// 2. Tampered manifest digest rejected.
	badManifestSplit := split
	badManifestSplit.Manifest.DatasetID = "tampered"
	if _, err := BuildStarterCandidate(badManifestSplit, StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf()}); !errors.Is(err, ErrStarterManifestDigest) {
		t.Fatalf("tampered manifest got err=%v, want ErrStarterManifestDigest", err)
	}

	// 3. Non-finite weight / count rejected.
	nanRowSplit := split
	nanRowSplit.Train.Rows = append([]StarterWeightedRow(nil), split.Train.Rows...)
	nanRowSplit.Train.Rows[0].Weight = math.NaN()
	if _, err := BuildStarterCandidate(nanRowSplit, StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf()}); !errors.Is(err, ErrStarterBuilderInvalid) {
		t.Fatalf("NaN weight got err=%v, want ErrStarterBuilderInvalid", err)
	}

	infCountSplit := split
	infCountSplit.Train.Counts.Duration[0][0] = math.Inf(1)
	if _, err := BuildStarterCandidate(infCountSplit, StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf()}); !errors.Is(err, ErrStarterBuilderInvalid) {
		t.Fatalf("Inf count got err=%v, want ErrStarterBuilderInvalid", err)
	}

	// 4. Malformed row (unlabeled observation, bad context, duplicate, non-unit mass).
	unlabeledSplit := split
	unlabeledSplit.Train.Rows = append([]StarterWeightedRow(nil), split.Train.Rows...)
	unlabeledSplit.Train.Rows[0].Row.LabelKnown = false
	if _, err := BuildStarterCandidate(unlabeledSplit, StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf()}); !errors.Is(err, ErrStarterBuilderInvalid) {
		t.Fatalf("unlabeled row got err=%v, want ErrStarterBuilderInvalid", err)
	}

	// 5. SmoothStarterPriorRow rejects non-finite, negative, malformed incumbent, or invalid priorMass.
	if _, _, _, err := SmoothStarterPriorRow([]float64{1, math.NaN()}, []float64{0.5, 0.5}, 12); !errors.Is(err, ErrStarterBuilderInvalid) {
		t.Fatalf("SmoothStarterPriorRow NaN got err=%v", err)
	}
	if _, _, _, err := SmoothStarterPriorRow([]float64{-1, 2}, []float64{0.5, 0.5}, 12); !errors.Is(err, ErrStarterBuilderInvalid) {
		t.Fatalf("SmoothStarterPriorRow negative got err=%v", err)
	}
	if _, _, _, err := SmoothStarterPriorRow([]float64{1, 1}, []float64{0.6, 0.6}, 12); !errors.Is(err, ErrStarterBuilderInvalid) {
		t.Fatalf("SmoothStarterPriorRow bad incumbent sum got err=%v", err)
	}

	// 6. Local-only rejection when RequireReleaseEligible=true, and SourceVerifiedArtifact forbidden on local-only.
	localSplit := buildCutoffsSplit(t, rows, StarterSourceLocalOnly, base.Add(10*time.Hour), base.Add(11*time.Hour))
	if _, err := BuildStarterCandidate(localSplit, StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf(), RequireReleaseEligible: true}); !errors.Is(err, ErrLocalOnlyReleaseRejected) {
		t.Fatalf("local-only + RequireReleaseEligible got err=%v", err)
	}
	if _, err := BuildStarterCandidate(localSplit, StarterBuilderOptions{Incumbent: inc, AsOfUTC: testBuilderAsOf(), Source: startermemoria.SourceVerifiedArtifact}); !errors.Is(err, ErrLocalOnlyReleaseRejected) {
		t.Fatalf("local-only + verified-artifact got err=%v", err)
	}
}

func TestStarterBuilderDeterminismAndNoIncumbentOrEmbeddedMutation(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)

	var rows []StarterObservationRow
	for i := 0; i < 15; i++ {
		st := base.Add(time.Duration(i) * time.Hour)
		en := st.Add(25 * time.Minute)
		// Multiple tasks per root with varying weights so float summation order matters.
		tasks := (i % 5) + 1
		for k := 0; k < tasks; k++ {
			rows = append(rows,
				StarterObservationRow{
					RootKey:        fmt.Sprintf("rt_det_%03d", i),
					TaskKey:        fmt.Sprintf("tk_dur_%02d", k),
					RootStartedUTC: st,
					RootEndedUTC:   en,
					Specialist:     startermemoria.SpecialistDuration,
					Context:        0,
					Outcome:        (i + k) % 3,
					LabelKnown:     true,
					Source:         "swarm_history",
				},
				StarterObservationRow{
					RootKey:        fmt.Sprintf("rt_det_%03d", i),
					TaskKey:        fmt.Sprintf("tk_rw_%02d", k),
					RootStartedUTC: st,
					RootEndedUTC:   en,
					Specialist:     startermemoria.SpecialistReworkRisk,
					Context:        2,
					Outcome:        (i + k) % 2,
					LabelKnown:     true,
					Source:         "exposure_record",
				},
			)
		}
	}

	rawAsset, err := os.ReadFile(filepath.Join("..", "startermemoria", "starter_bundle_v1.json"))
	if err != nil {
		t.Fatalf("read starter_bundle_v1.json: %v", err)
	}
	assetSumBefore := sha256.Sum256(rawAsset)

	seed := uint64(20261226)
	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x42}, ed25519.SeedSize))
	inc, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	incSnap := cloneTestStarterBundle(inc)

	var firstBundle, firstProv, firstManifest []byte
	for runIdx := 0; runIdx < 5; runIdx++ {
		shuffled := append([]StarterObservationRow(nil), rows...)
		rng := rand.New(rand.NewPCG(seed+uint64(runIdx), uint64(runIdx*7+1)))
		rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })

		split := buildCutoffsSplit(t, shuffled, StarterSourceReleaseEligible, base.Add(10*time.Hour), base.Add(12*time.Hour))
		// Permute Train.Rows directly as well before building candidate.
		if runIdx > 0 {
			permTrain := append([]StarterWeightedRow(nil), split.Train.Rows...)
			rng.Shuffle(len(permTrain), func(i, j int) { permTrain[i], permTrain[j] = permTrain[j], permTrain[i] })
			split.Train.Rows = permTrain
		}

		res, err := BuildStarterCandidate(split, StarterBuilderOptions{
			Incumbent:      inc,
			AsOfUTC:        testBuilderAsOf(),
			Seed:           seed,
			SourceRevision: "rev_det_pin_01",
			SigningKey:     priv,
			SignerKeyID:    "release-ops-v1",
		})
		if err != nil {
			t.Fatalf("run %d BuildStarterCandidate: %v", runIdx, err)
		}
		if runIdx == 0 {
			firstBundle = res.BundleJSON
			firstProv = res.ProvenanceJSON
			firstManifest = res.SplitManifestJSON
		} else {
			if !bytes.Equal(firstBundle, res.BundleJSON) {
				t.Fatalf("run %d bundle bytes differ from run 0", runIdx)
			}
			if !bytes.Equal(firstProv, res.ProvenanceJSON) {
				t.Fatalf("run %d provenance bytes differ from run 0", runIdx)
			}
			if !bytes.Equal(firstManifest, res.SplitManifestJSON) {
				t.Fatalf("run %d manifest bytes differ from run 0", runIdx)
			}
		}
	}

	if *inc != *incSnap {
		t.Fatal("incumbent bundle mutated during determinism loop")
	}
	rawAssetAfter, err := os.ReadFile(filepath.Join("..", "startermemoria", "starter_bundle_v1.json"))
	if err != nil {
		t.Fatalf("re-read starter_bundle_v1.json: %v", err)
	}
	if sha256.Sum256(rawAssetAfter) != assetSumBefore {
		t.Fatal("starter_bundle_v1.json was modified")
	}
}
