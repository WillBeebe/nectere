package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	cogmemoria "github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
)

func renewalTestKeyPair(seedByte byte) (ed25519.PrivateKey, ed25519.PublicKey) {
	seed := make([]byte, ed25519.SeedSize)
	for i := range seed {
		seed[i] = seedByte + byte(i)
	}
	priv := ed25519.NewKeyFromSeed(seed)
	return priv, priv.Public().(ed25519.PublicKey)
}

func mustLoadEmbeddedForTest(t *testing.T) *startermemoria.StarterBundle {
	t.Helper()
	emb, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	return emb
}

// renewalProofAsOf returns a deterministic UTC timestamp strictly inside emb's
// freshness window (never derived from wall-clock time.Now()).
func renewalProofAsOf(emb *startermemoria.StarterBundle) time.Time {
	deadline := emb.ExpiresAtUnix
	maxSec := int64(startermemoria.DefaultMaxAge / time.Second)
	if emb.CreatedAtUnix <= (1<<63-1)-maxSec {
		if ageEnd := emb.CreatedAtUnix + maxSec; ageEnd < deadline {
			deadline = ageEnd
		}
	}
	span := deadline - emb.CreatedAtUnix
	offset := int64(6*86400 + 17*3600)
	if span <= 2 || offset >= span-3600 {
		offset = span / 2
	}
	return time.Unix(emb.CreatedAtUnix+offset, 0).UTC()
}

// opposingOutcome selects the lowest-probability class in row (breaking ties
// toward the highest index) so synthetic proofs diverge from any incumbent row.
func opposingOutcome(row [3]float64) int {
	best := 2
	for _, idx := range []int{1, 0} {
		if row[idx] < row[best] {
			best = idx
		}
	}
	return best
}

func makePromotableReleaseSplitAndCand(t *testing.T, priv ed25519.PrivateKey, keyID string, sc training.StarterSourceClass, fixtureOnly bool) (
	split training.StarterSplitResult,
	candRes training.StarterCandidateResult,
	scorecard training.StarterScorecard,
) {
	t.Helper()
	return makeReleaseSplitAndCandWithRev(t, priv, keyID, sc, fixtureOnly, "e3_proof_rev_01")
}

func makeReleaseSplitAndCandWithRev(t *testing.T, priv ed25519.PrivateKey, keyID string, sc training.StarterSourceClass, fixtureOnly bool, sourceRev string) (
	split training.StarterSplitResult,
	candRes training.StarterCandidateResult,
	scorecard training.StarterScorecard,
) {
	t.Helper()
	emb := mustLoadEmbeddedForTest(t)
	asOf := renewalProofAsOf(emb)
	base := asOf.Add(-55 * 24 * time.Hour)
	cursor := base
	primary := opposingOutcome(emb.Duration[0])
	mid := (primary + 1) % 3
	low := (primary + 2) % 3

	var obs []training.StarterObservationRow
	addPhase := func(phase string, count int) {
		for i := 0; i < count; i++ {
			st := cursor
			en := st.Add(5 * time.Minute)
			cursor = cursor.Add(10 * time.Minute)
			rk := fmt.Sprintf("rt_%s_%04d", phase, i)
			for k := 0; k < 3; k++ {
				outcome := primary
				if (i*3+k)%10 == 0 {
					outcome = mid
				} else if (i*3+k)%20 == 1 {
					outcome = low
				}
				obs = append(obs, training.StarterObservationRow{
					RootKey:        rk,
					TaskKey:        fmt.Sprintf("tk_%s_%04d_%d", phase, i, k),
					RootStartedUTC: st,
					RootEndedUTC:   en,
					Specialist:     startermemoria.SpecialistDuration,
					Source:         "live_swarm_event",
					Context:        0,
					Outcome:        outcome,
					LabelKnown:     true,
				})
			}
		}
	}
	addPhase("tr", 120)
	trainCut := cursor
	cursor = cursor.Add(30 * time.Minute)
	addPhase("va", 40)
	valCut := cursor
	cursor = cursor.Add(30 * time.Minute)
	addPhase("te", 60)

	var err error
	split, err = training.BuildStarterSplit(obs, training.StarterSplitOptions{
		DatasetID:      "e3-renewal-proof",
		SourceClass:    sc,
		TrainCutoffUTC: trainCut,
		ValCutoffUTC:   valCut,
	})
	if err != nil {
		t.Fatalf("BuildStarterSplit: %v", err)
	}
	candRes, err = training.BuildStarterCandidate(split, training.StarterBuilderOptions{
		AsOfUTC:        asOf,
		Seed:           training.DefaultBootstrapSeed,
		SourceRevision: sourceRev,
		SigningKey:     priv,
		SignerKeyID:    keyID,
	})
	if err != nil {
		t.Fatalf("BuildStarterCandidate: %v", err)
	}
	pub := priv.Public().(ed25519.PublicKey)
	scorecard, err = training.ScoreStarterCandidate(split, &candRes.Bundle, candRes.Provenance, training.StarterScorecardOptions{
		CandidateTrust: startermemoria.TrustAnchor{TrustedKeys: map[string]ed25519.PublicKey{keyID: pub}},
		EvalUTC:        asOf,
		FixtureOnly:    fixtureOnly,
	})
	if err != nil {
		t.Fatalf("ScoreStarterCandidate: %v", err)
	}
	return split, candRes, scorecard
}

func TestStarterRenewalContractEMilestonesAndNoCandidateBlocked(t *testing.T) {
	t.Parallel()
	emb := mustLoadEmbeddedForTest(t)

	// Verify dynamic Contract E milestone derivation against a fixed baseline fixture copy
	// (2026-12-20T00:00:00Z -> 2027-03-20T00:00:00Z) so replacing the live embedded asset
	// during promotion does not break this schedule-table assertion.
	baseline := *emb
	baseline.CreatedAtUnix = 1797724800
	baseline.ExpiresAtUnix = 1805500800
	for _, tc := range []struct {
		ts        time.Time
		wantPhase string
	}{
		{time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC), "fresh"},
		{time.Date(2027, 2, 3, 0, 0, 0, 0, time.UTC), "review_45d"},
		{time.Date(2027, 2, 18, 0, 0, 0, 0, time.UTC), "candidate_due_30d"},
		{time.Date(2027, 3, 6, 0, 0, 0, 0, time.UTC), "release_block_14d"},
		{time.Date(2027, 3, 13, 0, 0, 0, 0, time.UTC), "escalate_7d"},
		{time.Date(2027, 3, 20, 0, 0, 0, 0, time.UTC), "expired_or_stale"},
	} {
		m := DeriveStarterMilestones(&baseline, tc.ts, startermemoria.DefaultMaxAge)
		if m.Phase != tc.wantPhase {
			t.Fatalf("at %s: phase=%q, want %q", tc.ts.Format(time.RFC3339), m.Phase, tc.wantPhase)
		}
		if !m.ExpiryUTC.Equal(time.Date(2027, 3, 20, 0, 0, 0, 0, time.UTC)) {
			t.Fatalf("unexpected derived expiry: %s", m.ExpiryUTC)
		}
	}

	tmp := t.TempDir()
	asOf := renewalProofAsOf(emb)
	outDir := filepath.Join(tmp, "blocked-renewal")
	var outBuf bytes.Buffer
	if err := run([]string{
		"starter", "renew",
		"--no-candidate",
		"--as-of", asOf.Format(time.RFC3339),
		"--builder-revision", "f0bc0994",
		"--out-dir", outDir,
		"--json",
	}, defaultArtifactPath(), &outBuf); err != nil {
		t.Fatalf("--no-candidate starter renew failed: %v", err)
	}

	manRaw, err := os.ReadFile(filepath.Join(outDir, starterRenewalManifestFileName))
	if err != nil {
		t.Fatalf("read %s: %v", starterRenewalManifestFileName, err)
	}
	if !bytes.Equal(bytes.TrimSpace(outBuf.Bytes()), manRaw) {
		t.Fatal("stdout JSON differs from persisted renewal_manifest.json")
	}
	man, err := ParseStarterRenewalManifestJSON(manRaw)
	if err != nil {
		t.Fatalf("ParseStarterRenewalManifestJSON: %v", err)
	}
	if man.Status != StarterRenewalStatusBlocked || man.Promotable || man.AuthorizedForRelease || !man.ApprovalRequired {
		t.Fatalf("unexpected blocked manifest posture: %+v", man)
	}
	if man.HasCandidate || man.Candidate != nil {
		t.Fatalf("blocked no-candidate receipt must not fabricate a candidate: %+v", man)
	}
	wantExpiry := time.Unix(emb.ExpiresAtUnix, 0).UTC()
	wantMilestones := DeriveStarterMilestones(emb, asOf, startermemoria.DefaultMaxAge)
	if man.Incumbent.FullBundleSHA256 != startermemoria.EmbeddedBundleSHA256 ||
		man.Incumbent.PayloadSHA256 != emb.BundleSHA256 ||
		!man.Incumbent.ExpiresAtUTC.Equal(wantExpiry) ||
		man.Incumbent.Milestones != wantMilestones {
		t.Fatalf("incumbent digest/expiry/milestones mismatch: got=%+v want_expiry=%s want_milestones=%+v",
			man.Incumbent, wantExpiry, wantMilestones)
	}
	if !man.FallbackProof.Demonstrated || !man.FallbackProof.DisabledFallbackMatched || !man.FallbackProof.ExpiredFallbackMatched || man.FallbackProof.MeetsMin24WithStarterOnly {
		t.Fatalf("fallback demonstration incomplete: %+v", man.FallbackProof)
	}
	if _, statErr := os.Stat(filepath.Join(outDir, starterStagedEmbeddedSubdir)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("blocked renewal must not create %s", starterStagedEmbeddedSubdir)
	}

	// --require-promotable fails non-zero when no qualified data exists.
	if err := run([]string{
		"starter", "renew",
		"--no-candidate",
		"--as-of", asOf.Format(time.RFC3339),
		"--out-dir", filepath.Join(tmp, "blocked-require"),
		"--require-promotable",
	}, defaultArtifactPath(), &bytes.Buffer{}); err == nil {
		t.Fatal("expected --require-promotable to fail on --no-candidate")
	}
}

func TestStarterRenewalGatingSignedLocalFixtureAndConflicts(t *testing.T) {
	t.Parallel()
	priv, pub := renewalTestKeyPair(0x51)
	asOf := renewalProofAsOf(mustLoadEmbeddedForTest(t))

	// 1. Preserve overlay_cli signed-local overlay path strictly as local-only (must never package as embedded).
	var localCounts training.StarterCountTables
	localCounts.Duration[0] = [3]float64{10, 2, 1}
	localOverlayBundle, err := buildSignedStarterBundle(
		localCounts, "local-20261226-170000", "local-ops-v1",
		asOf.Unix(), asOf.Add(30*24*time.Hour).Unix(), priv,
	)
	if err != nil {
		t.Fatalf("buildSignedStarterBundle: %v", err)
	}
	if localOverlayBundle.Source != startermemoria.SourceSignedLocal {
		t.Fatalf("expected SourceSignedLocal, got %q", localOverlayBundle.Source)
	}
	if _, _, _, _, err := PackageCandidateAsEmbedded(localOverlayBundle); !errors.Is(err, ErrStarterRenewalInvalid) {
		t.Fatalf("PackageCandidateAsEmbedded must reject signed-local overlay, got err=%v", err)
	}

	trustK1 := startermemoria.TrustAnchor{TrustedKeys: map[string]ed25519.PublicKey{"e3-k1": pub}}

	// 2. Fixture-only B3 pass emits blocked renewal receipt (never promotable).
	_, candFix, scFix := makePromotableReleaseSplitAndCand(t, priv, "e3-k1", training.StarterSourceReleaseEligible, true)
	resFix, err := BuildStarterRenewalManifest(StarterRenewalOptions{
		AsOfUTC:         asOf,
		BuilderRevision: "f0bc0994",
		Candidate:       &candFix.Bundle,
		Provenance:      &candFix.Provenance,
		Scorecard:       &scFix,
		CandidateTrust:  trustK1,
	})
	if err != nil {
		t.Fatalf("BuildStarterRenewalManifest(fixture): %v", err)
	}
	if resFix.Manifest.Status != StarterRenewalStatusBlocked || resFix.Manifest.Promotable || resFix.PackagedBundle != nil {
		t.Fatalf("fixture-only candidate must block promotion: %+v", resFix.Manifest)
	}

	// 3. Local-only corpus candidate emits blocked renewal receipt.
	_, candLoc, scLoc := makePromotableReleaseSplitAndCand(t, priv, "e3-k1", training.StarterSourceLocalOnly, false)
	resLoc, err := BuildStarterRenewalManifest(StarterRenewalOptions{
		AsOfUTC:         asOf,
		BuilderRevision: "f0bc0994",
		Candidate:       &candLoc.Bundle,
		Provenance:      &candLoc.Provenance,
		Scorecard:       &scLoc,
		CandidateTrust:  trustK1,
	})
	if err != nil {
		t.Fatalf("BuildStarterRenewalManifest(local-only): %v", err)
	}
	if resLoc.Manifest.Status != StarterRenewalStatusBlocked || resLoc.Manifest.Promotable {
		t.Fatalf("local-only candidate must block promotion: %+v", resLoc.Manifest)
	}

	// 4. Tampered candidate fails closed with ErrStarterRenewalConflict; invalid schema fails with ErrStarterRenewalInvalid.
	_, candGood, scGood := makePromotableReleaseSplitAndCand(t, priv, "e3-k1", training.StarterSourceReleaseEligible, false)
	tampered := candGood.Bundle
	tampered.Duration[0][0] += 0.01
	if _, err := BuildStarterRenewalManifest(StarterRenewalOptions{
		AsOfUTC:         asOf,
		BuilderRevision: "f0bc0994",
		Candidate:       &tampered,
		Provenance:      &candGood.Provenance,
		Scorecard:       &scGood,
		CandidateTrust:  trustK1,
	}); !errors.Is(err, ErrStarterRenewalConflict) {
		t.Fatalf("tampered candidate got err=%v, want ErrStarterRenewalConflict", err)
	}
	var emptyCand startermemoria.StarterBundle
	if _, err := BuildStarterRenewalManifest(StarterRenewalOptions{
		AsOfUTC:         asOf,
		BuilderRevision: "f0bc0994",
		Candidate:       &emptyCand,
		Provenance:      &candGood.Provenance,
		Scorecard:       &scGood,
		CandidateTrust:  trustK1,
	}); !errors.Is(err, ErrStarterRenewalInvalid) {
		t.Fatalf("empty schema candidate got err=%v, want ErrStarterRenewalInvalid", err)
	}

	// 5. Missing or mismatched CandidateTrust fails closed in BuildStarterRenewalManifest.
	if _, err := BuildStarterRenewalManifest(StarterRenewalOptions{
		AsOfUTC:         asOf,
		BuilderRevision: "f0bc0994",
		Candidate:       &candGood.Bundle,
		Provenance:      &candGood.Provenance,
		Scorecard:       &scGood,
	}); !errors.Is(err, ErrStarterRenewalConflict) {
		t.Fatalf("missing CandidateTrust got err=%v, want ErrStarterRenewalConflict", err)
	}
	_, wrongPub := renewalTestKeyPair(0x99)
	if _, err := BuildStarterRenewalManifest(StarterRenewalOptions{
		AsOfUTC:         asOf,
		BuilderRevision: "f0bc0994",
		Candidate:       &candGood.Bundle,
		Provenance:      &candGood.Provenance,
		Scorecard:       &scGood,
		CandidateTrust:  startermemoria.TrustAnchor{TrustedKeys: map[string]ed25519.PublicKey{"e3-k1": wrongPub}},
	}); !errors.Is(err, ErrStarterRenewalConflict) {
		t.Fatalf("wrong CandidateTrust got err=%v, want ErrStarterRenewalConflict", err)
	}

	// 6. Missing or "unspecified" builder_revision / provenance source_revision blocks promotion (BLOCKER 2).
	for _, badBuilder := range []string{"", "unspecified", "UNSPECIFIED"} {
		resNoBuilder, err := BuildStarterRenewalManifest(StarterRenewalOptions{
			AsOfUTC:         asOf,
			BuilderRevision: badBuilder,
			Candidate:       &candGood.Bundle,
			Provenance:      &candGood.Provenance,
			Scorecard:       &scGood,
			CandidateTrust:  trustK1,
		})
		if err != nil {
			t.Fatalf("BuildStarterRenewalManifest(builder=%q): %v", badBuilder, err)
		}
		if resNoBuilder.Manifest.Status != StarterRenewalStatusBlocked || resNoBuilder.Manifest.Promotable || resNoBuilder.PackagedBundle != nil {
			t.Fatalf("builder=%q must block promotion: %+v", badBuilder, resNoBuilder.Manifest)
		}
	}
	for _, badSrc := range []string{"", "unspecified"} {
		_, candNoSrc, scNoSrc := makeReleaseSplitAndCandWithRev(t, priv, "e3-k1", training.StarterSourceReleaseEligible, false, badSrc)
		resNoSrc, err := BuildStarterRenewalManifest(StarterRenewalOptions{
			AsOfUTC:         asOf,
			BuilderRevision: "f0bc0994",
			Candidate:       &candNoSrc.Bundle,
			Provenance:      &candNoSrc.Provenance,
			Scorecard:       &scNoSrc,
			CandidateTrust:  trustK1,
		})
		if err != nil {
			t.Fatalf("BuildStarterRenewalManifest(source_rev=%q): %v", badSrc, err)
		}
		if resNoSrc.Manifest.Status != StarterRenewalStatusBlocked || resNoSrc.Manifest.Promotable || resNoSrc.PackagedBundle != nil {
			t.Fatalf("source_revision=%q must block promotion: %+v", badSrc, resNoSrc.Manifest)
		}
	}

	// 7. Inconsistent promotable scorecards are rejected with ErrStarterRenewalConflict (non-blocking b).
	inconsistentCases := []struct {
		name   string
		mutate func(*training.StarterScorecard)
	}{
		{"gated_metrics_false", func(s *training.StarterScorecard) { s.AllGatedMetricsPassed = false }},
		{"support_floors_false", func(s *training.StarterScorecard) { s.AllSupportFloorsMet = false }},
		{"resamples_below_5000", func(s *training.StarterScorecard) { s.Bootstrap.Resamples = 200 }},
		{"shifted_failed", func(s *training.StarterScorecard) { s.ShiftedSynthetic.Passed = false }},
		{"gate_comparison_failed", func(s *training.StarterScorecard) { s.GateComparisons[0].Passed = false }},
	}
	for _, tc := range inconsistentCases {
		scBad := scGood
		scBad.GateComparisons = append([]training.StarterGateComparison(nil), scGood.GateComparisons...)
		tc.mutate(&scBad)
		if err := scBad.Seal(); err != nil {
			t.Fatalf("seal %s: %v", tc.name, err)
		}
		if _, err := BuildStarterRenewalManifest(StarterRenewalOptions{
			AsOfUTC:         asOf,
			BuilderRevision: "f0bc0994",
			Candidate:       &candGood.Bundle,
			Provenance:      &candGood.Provenance,
			Scorecard:       &scBad,
			CandidateTrust:  trustK1,
		}); !errors.Is(err, ErrStarterRenewalConflict) {
			t.Fatalf("inconsistent scorecard %s got err=%v, want ErrStarterRenewalConflict", tc.name, err)
		}
	}

	// 8. Forged promotable manifest checks fail closed in Seal/Validate (BLOCKER 2 & 3).
	goodRes, err := BuildStarterRenewalManifest(StarterRenewalOptions{
		AsOfUTC:         asOf,
		BuilderRevision: "f0bc0994",
		Candidate:       &candGood.Bundle,
		Provenance:      &candGood.Provenance,
		Scorecard:       &scGood,
		CandidateTrust:  trustK1,
	})
	if err != nil || !goodRes.Manifest.Promotable {
		t.Fatalf("baseline promotable build failed: res=%+v err=%v", goodRes, err)
	}
	forgedCases := []struct {
		name  string
		forge func(*StarterRenewalManifest)
	}{
		{"builder_empty", func(m *StarterRenewalManifest) { m.BuilderRevision = "" }},
		{"builder_unspecified", func(m *StarterRenewalManifest) { m.BuilderRevision = "unspecified" }},
		{"source_rev_empty", func(m *StarterRenewalManifest) { m.Candidate.SourceRevision = "" }},
		{"source_rev_unspecified", func(m *StarterRenewalManifest) { m.Candidate.SourceRevision = "unspecified" }},
		{"fallback_not_demonstrated", func(m *StarterRenewalManifest) { m.FallbackProof.Demonstrated = false }},
		{"fallback_disabled_false", func(m *StarterRenewalManifest) { m.FallbackProof.DisabledFallbackMatched = false }},
		{"fallback_expired_false", func(m *StarterRenewalManifest) { m.FallbackProof.ExpiredFallbackMatched = false }},
		{"fallback_min24_true", func(m *StarterRenewalManifest) { m.FallbackProof.MeetsMin24WithStarterOnly = true }},
		{"exact_tables_false", func(m *StarterRenewalManifest) { m.Candidate.ExactTablesPreserved = false }},
		{"old_pin_distinct_false", func(m *StarterRenewalManifest) { m.Candidate.OldPinDistinct = false }},
		{"old_pin_abstains_false", func(m *StarterRenewalManifest) { m.Candidate.OldPinAbstainsOnNew = false }},
		{"packaged_not_fresh", func(m *StarterRenewalManifest) { m.Candidate.PackagedEmbedded.FreshAtAsOf = false }},
		{"packaged_wrong_source", func(m *StarterRenewalManifest) {
			m.Candidate.PackagedEmbedded.Source = startermemoria.SourceSignedLocal
		}},
	}
	for _, tc := range forgedCases {
		forged := goodRes.Manifest
		candCopy := *goodRes.Manifest.Candidate
		pkgCopy := *goodRes.Manifest.Candidate.PackagedEmbedded
		candCopy.PackagedEmbedded = &pkgCopy
		forged.Candidate = &candCopy
		tc.forge(&forged)
		if err := forged.Seal(); !errors.Is(err, ErrStarterRenewalInvalid) {
			t.Fatalf("forged promotable manifest %s Seal got err=%v, want ErrStarterRenewalInvalid", tc.name, err)
		}
		if sum, cErr := forged.ComputeDigest(); cErr == nil {
			forged.ManifestSHA256 = sum
			if raw, mErr := json.Marshal(forged); mErr == nil {
				if _, pErr := ParseStarterRenewalManifestJSON(raw); !errors.Is(pErr, ErrStarterRenewalInvalid) {
					t.Fatalf("forged promotable manifest %s Parse got err=%v, want ErrStarterRenewalInvalid", tc.name, pErr)
				}
			}
		}
	}
}

func TestStarterRenewalSyntheticTempPackagingOldPinAndUnchangedArtifacts(t *testing.T) {
	t.Parallel()
	priv, pub := renewalTestKeyPair(0x61)
	pubHex := hex.EncodeToString(pub)
	asOf := renewalProofAsOf(mustLoadEmbeddedForTest(t))

	embBefore := startermemoria.EmbeddedBundleJSON()
	embBeforeSum := sha256.Sum256(embBefore)
	artifactsBefore := SnapshotModelArtifacts()

	_, candRes, sc := makePromotableReleaseSplitAndCand(t, priv, "e3-k2", training.StarterSourceReleaseEligible, false)
	if sc.Verdict != training.StarterVerdictPass || !sc.CanPromoteRelease || sc.FixtureOnly {
		t.Fatalf("expected non-fixture pass scorecard, got verdict=%s promote=%v fixture=%v", sc.Verdict, sc.CanPromoteRelease, sc.FixtureOnly)
	}

	tmp := t.TempDir()
	candPath := filepath.Join(tmp, starterCandidateFileName)
	provPath := filepath.Join(tmp, starterProvenanceFileName)
	scPath := filepath.Join(tmp, starterScorecardFileName)
	scBytes, err := sc.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(candPath, candRes.BundleJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(provPath, candRes.ProvenanceJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(scPath, scBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	outDir := filepath.Join(tmp, "promotable-stage")
	if err := run([]string{
		"starter", "renew",
		"--candidate-json", candPath,
		"--provenance-json", provPath,
		"--scorecard-json", scPath,
		"--candidate-pubkey", pubHex,
		"--candidate-key-id", "e3-k2",
		"--as-of", asOf.Format(time.RFC3339),
		"--builder-revision", "f0bc0994",
		"--stage-embedded-copy",
		"--require-promotable",
		"--out-dir", outDir,
	}, defaultArtifactPath(), &bytes.Buffer{}); err != nil {
		t.Fatalf("promotable starter renew failed: %v", err)
	}

	manRaw, err := os.ReadFile(filepath.Join(outDir, starterRenewalManifestFileName))
	if err != nil {
		t.Fatal(err)
	}
	man, err := ParseStarterRenewalManifestJSON(manRaw)
	if err != nil {
		t.Fatalf("ParseStarterRenewalManifestJSON: %v", err)
	}
	if man.Status != StarterRenewalStatusPromotable || !man.Promotable || man.AuthorizedForRelease {
		t.Fatalf("unexpected promotable manifest: %+v", man)
	}
	if man.Candidate == nil || man.Candidate.PackagedEmbedded == nil || !man.Candidate.ExactTablesPreserved || !man.Candidate.OldPinAbstainsOnNew {
		t.Fatalf("incomplete packaging binding: %+v", man.Candidate)
	}
	if man.BuilderRevision != "f0bc0994" || man.Candidate.SourceRevision != "e3_proof_rev_01" {
		t.Fatalf("unexpected revision bindings: builder=%q source=%q", man.BuilderRevision, man.Candidate.SourceRevision)
	}

	// Verify canonical payload->full-byte packaging on an isolated synthetic copy of startermemoria files in t.TempDir().
	synthPkgDir := filepath.Join(tmp, "synth-startermemoria")
	if err := os.MkdirAll(synthPkgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	stagedAssetPath := filepath.Join(outDir, starterStagedEmbeddedSubdir, "starter_bundle_v1.json")
	stagedBytes, err := os.ReadFile(stagedAssetPath)
	if err != nil {
		t.Fatal(err)
	}
	stagedSum := sha256.Sum256(stagedBytes)
	stagedFullHex := hex.EncodeToString(stagedSum[:])
	if stagedFullHex != man.Candidate.PackagedEmbedded.FullBundleSHA256 {
		t.Fatalf("staged asset full SHA-256 %s != manifest %s", stagedFullHex, man.Candidate.PackagedEmbedded.FullBundleSHA256)
	}

	// Recompute inner payload digest before full-byte pinning and patch temp bundle.go copy.
	parsedStaged, err := startermemoria.ParseStarterBundle(stagedBytes, startermemoria.WithPinnedDigest(stagedFullHex))
	if err != nil {
		t.Fatalf("ParseStarterBundle(staged): %v", err)
	}
	if parsedStaged.Source != startermemoria.SourceEmbeddedPinned || parsedStaged.Signature != "" || parsedStaged.SignerKeyID != "" {
		t.Fatalf("unexpected packaged embedded fields: %+v", parsedStaged)
	}
	if parsedStaged.Duration != candRes.Bundle.Duration || parsedStaged.ReworkRisk != candRes.Bundle.ReworkRisk ||
		parsedStaged.EligibilityWake != candRes.Bundle.EligibilityWake || parsedStaged.TaperCache != candRes.Bundle.TaperCache {
		t.Fatal("reviewed probabilities altered during embedded packaging")
	}

	origBundleGo, err := os.ReadFile(filepath.Join("..", "..", "startermemoria", "bundle.go"))
	if err != nil {
		t.Fatalf("read repo bundle.go: %v", err)
	}
	if !bytes.Contains(origBundleGo, []byte(startermemoria.EmbeddedBundleSHA256)) {
		t.Fatal("repo bundle.go missing EmbeddedBundleSHA256 pin")
	}
	patchedBundleGo := bytes.ReplaceAll(origBundleGo, []byte(startermemoria.EmbeddedBundleSHA256), []byte(stagedFullHex))
	if err := os.WriteFile(filepath.Join(synthPkgDir, "starter_bundle_v1.json"), stagedBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(synthPkgDir, "bundle.go"), patchedBundleGo, 0o600); err != nil {
		t.Fatal(err)
	}

	// Verify old pin recovery and abstention on restart.
	pinStoreDir := filepath.Join(tmp, "pin-recovery-store")
	stOld := experience.NewStore(pinStoreDir)
	pinEvents := make([]cogmemoria.Event, 12)
	for i := range pinEvents {
		pinEvents[i] = cogmemoria.Event{A: 0, B: 0, Outcome: i % 3}
	}
	if err := stOld.Learn("root-old-v1", pinEvents); err != nil {
		t.Fatal(err)
	}
	inc, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	incFreshAt := time.Unix(inc.CreatedAtUnix+60, 0).UTC()
	_, dpOld, err := stOld.PinWithStarter("root-old-v1", experience.StarterOptions{Bundle: inc, Now: incFreshAt})
	if err != nil || dpOld.StarterBundleSHA256 != startermemoria.EmbeddedBundleSHA256 {
		t.Fatalf("pin v1 failed: dp=%+v err=%v", dpOld, err)
	}
	// Switching binary asset to packaged v2 triggers fail-closed abstention on v1 pin while preserving local counts.
	stUpgrade := experience.NewStore(pinStoreDir)
	mUpgrade, _, err := stUpgrade.PinWithStarter("root-old-v1", experience.StarterOptions{
		BundleJSON: stagedBytes,
		Blend:      startermemoria.BlendConfig{Trust: startermemoria.TrustAnchor{PinnedDigests: []string{stagedFullHex}}},
		Now:        asOf,
	})
	if err != nil {
		t.Fatalf("PinWithStarter upgrade check: %v", err)
	}
	fcUpgrade := mUpgrade.ForecastWithStarter(0, 0)
	if fcUpgrade.UsedStarter || !fcUpgrade.Abstained || fcUpgrade.AbstainReason != startermemoria.AbstainDigestMismatch || fcUpgrade.Forecast.Evidence != 12 {
		t.Fatalf("expected fail-closed digest_mismatch + local recovery on upgrade, got %+v", fcUpgrade)
	}
	// Rolling back to still-valid v1 binary/asset recovers pinned starter cleanly.
	stRollback := experience.NewStore(pinStoreDir)
	mRollback, _, err := stRollback.PinWithStarter("root-old-v1", experience.StarterOptions{
		BundleJSON: embBefore,
		Now:        incFreshAt,
	})
	if err != nil {
		t.Fatalf("PinWithStarter v1 rollback: %v", err)
	}
	fcRollback := mRollback.ForecastWithStarter(0, 0)
	if !fcRollback.UsedStarter || fcRollback.Abstained || fcRollback.Forecast.Evidence != 12 {
		t.Fatalf("expected clean rollback recovery on still-valid v1 pin, got %+v", fcRollback)
	}
	// Guard protected paths & overwrite attempts.
	overlayRoot := filepath.Join(tmp, "host-overlay")
	if err := os.MkdirAll(overlayRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(overlayRoot, "plugin.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	sidecarRoot := filepath.Join(tmp, "host-sidecar")
	if err := os.MkdirAll(sidecarRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sidecarRoot, "sidecar.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path    string
		wantErr error
	}{
		{outDir, os.ErrExist},
		{filepath.Join("..", "..", "startermemoria", "e3-blocked"), training.ErrStarterBuilderInvalid},
		{filepath.Join(tmp, "plugins", "host-overlay", "e3-blocked"), training.ErrStarterBuilderInvalid},
		{filepath.Join(tmp, "sidecars", "dag_runner", "e3-blocked"), training.ErrStarterBuilderInvalid},
		{filepath.Join(overlayRoot, "e3-blocked"), training.ErrStarterBuilderInvalid},
		{filepath.Join(overlayRoot, "nested", "e3-blocked"), training.ErrStarterBuilderInvalid},
		{filepath.Join(sidecarRoot, "e3-blocked"), training.ErrStarterBuilderInvalid},
		{filepath.Join(tmp, ".gemini", "config", "plugins", "e3-blocked"), training.ErrStarterBuilderInvalid},
		{filepath.Join(tmp, ".gemini", "other", "e3-blocked"), training.ErrStarterBuilderInvalid},
	} {
		err := run([]string{"starter", "renew", "--no-candidate", "--as-of", asOf.Format(time.RFC3339), "--out-dir", tc.path}, defaultArtifactPath(), &bytes.Buffer{})
		if !errors.Is(err, tc.wantErr) {
			t.Fatalf("expected %v for %s, got %v", tc.wantErr, tc.path, err)
		}
	}
	for _, untouched := range []string{
		filepath.Join(tmp, "plugins"),
		filepath.Join(tmp, "sidecars"),
		filepath.Join(tmp, ".gemini"),
		filepath.Join(overlayRoot, "e3-blocked"),
		filepath.Join(overlayRoot, "nested"),
		filepath.Join(sidecarRoot, "e3-blocked"),
	} {
		if _, err := os.Lstat(untouched); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed renewal created %s (err=%v)", untouched, err)
		}
	}

	// Verify model artifacts & embedded starter_bundle_v1.json remained untouched.
	artifactsAfter := SnapshotModelArtifacts()
	if artifactsAfter != artifactsBefore {
		t.Fatalf("model artifacts mutated: before=%+v after=%+v", artifactsBefore, artifactsAfter)
	}
	if sha256.Sum256(startermemoria.EmbeddedBundleJSON()) != embBeforeSum {
		t.Fatal("real embedded starter_bundle_v1.json bytes changed during dry-run renewal")
	}
}

func TestStarterRenewalRuntimeModesSmoke(t *testing.T) {
	origTaper := modeltaper.Active()
	origOverlay := overlay.Active()
	t.Cleanup(func() {
		_, _ = overlay.Reload("", overlay.WithForceBuiltin(false))
		if origTaper != nil {
			modeltaper.SetActive(origTaper)
		}
		if origOverlay != nil {
			overlay.SetActive(origOverlay)
		}
	})

	emb, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	embCanon := startermemoria.EmbeddedBundleJSON()
	freshNow := renewalProofAsOf(emb)
	staleNow := time.Unix(DeriveStarterMilestones(emb, freshNow, startermemoria.DefaultMaxAge).EffectiveDeadlineUnix+60, 0).UTC()

	// 1. fresh
	t.Run("fresh", func(t *testing.T) {
		st := experience.NewStore(t.TempDir())
		m, _, err := st.PinWithStarter("smoke-fresh", experience.StarterOptions{Now: freshNow})
		if err != nil {
			t.Fatal(err)
		}
		fc := m.ForecastWithStarter(0, 0)
		if !fc.UsedStarter || fc.Abstained || fc.AdvisoryMode != startermemoria.ModeStarterActive || fc.EffectivePriorWeight != 12 {
			t.Fatalf("fresh smoke unexpected: %+v", fc)
		}
	})

	// 2. stale
	t.Run("stale", func(t *testing.T) {
		st := experience.NewStore(t.TempDir())
		evs := make([]cogmemoria.Event, 12)
		for i := range evs {
			evs[i] = cogmemoria.Event{A: 0, B: 0, Outcome: 1}
		}
		if err := st.Learn("smoke-stale", evs); err != nil {
			t.Fatal(err)
		}
		m, _, err := st.PinWithStarter("smoke-stale", experience.StarterOptions{Now: staleNow})
		if err != nil {
			t.Fatal(err)
		}
		fc := m.ForecastWithStarterAt(0, 0, staleNow)
		if fc.UsedStarter || !fc.Abstained || fc.AbstainReason != startermemoria.AbstainExpiredOrStale || fc.Forecast.Evidence != 12 {
			t.Fatalf("stale smoke unexpected: %+v", fc)
		}
	})

	// 3. tampered
	t.Run("tampered", func(t *testing.T) {
		tampered := append([]byte(nil), embCanon...)
		idx := bytes.Index(tampered, []byte(emb.BundleSHA256))
		if idx < 0 {
			t.Fatal("missing bundle_sha256 in embedded canonical JSON")
		}
		if tampered[idx] == 'a' {
			tampered[idx] = 'b'
		} else {
			tampered[idx] = 'a'
		}
		st := experience.NewStore(t.TempDir())
		m, _, err := st.PinWithStarter("smoke-tamper", experience.StarterOptions{BundleJSON: tampered, Now: freshNow})
		if err != nil {
			t.Fatal(err)
		}
		fc := m.ForecastWithStarter(0, 0)
		if fc.UsedStarter || !fc.Abstained || fc.AbstainReason != startermemoria.AbstainDigestMismatch {
			t.Fatalf("tampered starter smoke unexpected: %+v", fc)
		}
		badOverlayPath := filepath.Join(t.TempDir(), "bad-overlay.json")
		if err := os.WriteFile(badOverlayPath, tampered, 0o600); err != nil {
			t.Fatal(err)
		}
		if cat, relErr := overlay.Reload(badOverlayPath); relErr == nil || cat.Status().UsingOverlay {
			t.Fatalf("tampered overlay must fail closed to builtin, got cat=%+v err=%v", cat.Status(), relErr)
		}
	})

	// 4. absent
	t.Run("absent", func(t *testing.T) {
		missingPath := filepath.Join(t.TempDir(), "missing-overlay.json")
		cat, err := overlay.Reload(missingPath)
		if err != nil {
			t.Fatalf("absent overlay fallback failed: %v", err)
		}
		if cat.Status().UsingOverlay {
			t.Fatalf("absent overlay unexpectedly marked UsingOverlay=true")
		}
		if b, parseErr := startermemoria.ParseStarterBundle(nil); parseErr == nil || startermemoria.AbstainReasonOf(parseErr) != startermemoria.AbstainDigestMismatch || b != nil {
			t.Fatalf("absent bundle bytes should fail closed with digest_mismatch, got err=%v", parseErr)
		}
	})

	// 5. shadow
	t.Run("shadow", func(t *testing.T) {
		t.Setenv(decisions.EnvStarterMemoria, "shadow")
		cfg, err := bootstrap.ConfigFromEnv(bootstrap.EnvOptions{DataDir: t.TempDir()})
		if err != nil {
			t.Fatalf("ConfigFromEnv shadow: %v", err)
		}
		if cfg.StarterMemoriaMode != taperpolicy.ModelModeShadow || cfg.StarterEnabled == nil || *cfg.StarterEnabled {
			t.Fatalf("shadow mode mismatch: mode=%q enabled=%v", cfg.StarterMemoriaMode, cfg.StarterEnabled)
		}
	})

	// 6. off
	t.Run("off", func(t *testing.T) {
		t.Setenv(decisions.EnvStarterMemoria, "off")
		if got := decisions.CogitoStarterMemoriaMode(); got != taperpolicy.ModelModeOff {
			t.Fatalf("CogitoStarterMemoriaMode=%q, want off", got)
		}
		cfg, err := bootstrap.ConfigFromEnv(bootstrap.EnvOptions{DataDir: t.TempDir()})
		if err != nil {
			t.Fatalf("ConfigFromEnv off: %v", err)
		}
		if cfg.StarterMemoriaMode != taperpolicy.ModelModeOff || cfg.StarterEnabled == nil || *cfg.StarterEnabled {
			t.Fatalf("off mode mismatch: %+v", cfg)
		}
		st := experience.NewStore(t.TempDir())
		evs := make([]cogmemoria.Event, 12)
		for i := range evs {
			evs[i] = cogmemoria.Event{A: 0, B: 0, Outcome: 1}
		}
		if err := st.Learn("smoke-off", evs); err != nil {
			t.Fatal(err)
		}
		m, _, err := st.PinWithStarter("smoke-off", experience.StarterOptions{DisableStarter: true, Now: freshNow})
		if err != nil {
			t.Fatal(err)
		}
		fc := m.ForecastWithStarter(0, 0)
		if fc.UsedStarter || !fc.Abstained || fc.Forecast.Evidence != 12 {
			t.Fatalf("off starter forecast unexpected: %+v", fc)
		}
	})

	// 7. local-takeover
	t.Run("local-takeover", func(t *testing.T) {
		targetOutcome := opposingOutcome(emb.Duration[0])
		st := experience.NewStore(t.TempDir())
		evs23 := make([]cogmemoria.Event, 23)
		for i := range evs23 {
			evs23[i] = cogmemoria.Event{A: 0, B: 0, Outcome: targetOutcome}
		}
		if err := st.Learn("takeover-23", evs23); err != nil {
			t.Fatal(err)
		}
		m23, _, err := st.PinWithStarter("takeover-23", experience.StarterOptions{Now: freshNow})
		if err != nil {
			t.Fatal(err)
		}
		fc23 := m23.ForecastWithStarter(0, 0)
		if fc23.MeetsMinEvidence(24) {
			t.Fatalf("starter weight prematurely satisfied Evidence>=24 at n=23")
		}

		evs48 := make([]cogmemoria.Event, 48)
		for i := range evs48 {
			evs48[i] = cogmemoria.Event{A: 0, B: 0, Outcome: targetOutcome}
		}
		if err := st.Learn("takeover-48", evs48); err != nil {
			t.Fatal(err)
		}
		m48, _, err := st.PinWithStarter("takeover-48", experience.StarterOptions{Now: freshNow})
		if err != nil {
			t.Fatal(err)
		}
		fc48 := m48.ForecastWithStarter(0, 0)
		if !fc48.MeetsMinEvidence(24) || !fc48.UsedStarter || fc48.AdvisoryMode != startermemoria.ModeShiftDamped {
			t.Fatalf("expected shift_damped local takeover at n=48, got %+v", fc48)
		}
		p := fc48.Forecast.Probabilities
		if fc48.ShiftGuardFactor >= 0.5 || math.Abs(p[0]+p[1]+p[2]-1.0) > 1e-6 {
			t.Fatalf("unexpected local takeover shift/posterior: %+v", fc48)
		}
	})
}

func TestStarterRenewalDagRunnerBuildAndSmoke(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cmd/dag-runner binary compilation proof in -short mode")
	}

	tmp := t.TempDir()
	repoRoot, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	// Stage a synthetic promotable candidate and overlay it into startermemoria without modifying repo files.
	priv, pub := renewalTestKeyPair(0x73)
	pubHex := hex.EncodeToString(pub)
	asOf := renewalProofAsOf(mustLoadEmbeddedForTest(t))
	incBefore := startermemoria.EmbeddedBundleJSON()
	incBeforeSum := sha256.Sum256(incBefore)

	_, candRes, sc := makePromotableReleaseSplitAndCand(t, priv, "e3-bin-k1", training.StarterSourceReleaseEligible, false)
	candPath := filepath.Join(tmp, starterCandidateFileName)
	provPath := filepath.Join(tmp, starterProvenanceFileName)
	scPath := filepath.Join(tmp, starterScorecardFileName)
	scBytes, err := sc.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(candPath, candRes.BundleJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(provPath, candRes.ProvenanceJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(scPath, scBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	renewOut := filepath.Join(tmp, "renew-stage")
	if err := run([]string{
		"starter", "renew",
		"--candidate-json", candPath,
		"--provenance-json", provPath,
		"--scorecard-json", scPath,
		"--candidate-pubkey", pubHex,
		"--candidate-key-id", "e3-bin-k1",
		"--as-of", asOf.Format(time.RFC3339),
		"--builder-revision", "f0bc0994",
		"--stage-embedded-copy",
		"--require-promotable",
		"--out-dir", renewOut,
	}, defaultArtifactPath(), &bytes.Buffer{}); err != nil {
		t.Fatalf("stage promotable renewal for binary overlay: %v", err)
	}

	manRaw, err := os.ReadFile(filepath.Join(renewOut, starterRenewalManifestFileName))
	if err != nil {
		t.Fatal(err)
	}
	man, err := ParseStarterRenewalManifestJSON(manRaw)
	if err != nil {
		t.Fatal(err)
	}
	stagedBytes, err := os.ReadFile(filepath.Join(renewOut, starterStagedEmbeddedSubdir, "starter_bundle_v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	stagedSum := sha256.Sum256(stagedBytes)
	stagedFullHex := hex.EncodeToString(stagedSum[:])
	if stagedFullHex != man.Candidate.PackagedEmbedded.FullBundleSHA256 || stagedFullHex == startermemoria.EmbeddedBundleSHA256 {
		t.Fatalf("unexpected staged full SHA-256 %s (manifest=%s, incumbent=%s)", stagedFullHex, man.Candidate.PackagedEmbedded.FullBundleSHA256, startermemoria.EmbeddedBundleSHA256)
	}

	origBundleGoPath := filepath.Join(repoRoot, "internal", "cogitamus", "startermemoria", "bundle.go")
	origBundleJSONPath := filepath.Join(repoRoot, "internal", "cogitamus", "startermemoria", "starter_bundle_v1.json")
	origBundleGo, err := os.ReadFile(origBundleGoPath)
	if err != nil {
		t.Fatal(err)
	}
	patchedBundleGo := bytes.ReplaceAll(origBundleGo, []byte(startermemoria.EmbeddedBundleSHA256), []byte(stagedFullHex))

	overlayDir := filepath.Join(tmp, "overlay-pkg")
	if err := os.MkdirAll(overlayDir, 0o700); err != nil {
		t.Fatal(err)
	}
	overlayBundleGoPath := filepath.Join(overlayDir, "bundle.go")
	overlayBundleJSONPath := filepath.Join(overlayDir, "starter_bundle_v1.json")
	if err := os.WriteFile(overlayBundleGoPath, patchedBundleGo, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(overlayBundleJSONPath, stagedBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	overlaySpec := struct {
		Replace map[string]string
	}{
		Replace: map[string]string{
			origBundleGoPath:   overlayBundleGoPath,
			origBundleJSONPath: overlayBundleJSONPath,
		},
	}
	overlayJSONBytes, err := json.Marshal(overlaySpec)
	if err != nil {
		t.Fatal(err)
	}
	overlayFile := filepath.Join(tmp, "overlay.json")
	if err := os.WriteFile(overlayFile, overlayJSONBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	// Build ./cmd/dag-runner with -overlay into t.TempDir() and verify exact embedded candidate bytes & pin.
	binPath := filepath.Join(tmp, "dag-runner")
	buildCmd := exec.Command("go", "build", "-mod=readonly", "-overlay", overlayFile, "-o", binPath, "./cmd/dag-runner")
	buildCmd.Dir = repoRoot
	buildCmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build -overlay ./cmd/dag-runner: %v\n%s", err, out)
	}

	binBytes, err := os.ReadFile(binPath)
	if err != nil {
		t.Fatalf("read compiled dag-runner binary: %v", err)
	}
	if !bytes.Contains(binBytes, stagedBytes) {
		t.Fatal("compiled dag-runner binary does not contain exact staged candidate starter_bundle_v1.json bytes")
	}
	if !bytes.Contains(binBytes, []byte(stagedFullHex)) {
		t.Fatal("compiled dag-runner binary does not contain candidate EmbeddedBundleSHA256 pin")
	}
	if bytes.Contains(binBytes, incBefore) {
		t.Fatal("compiled dag-runner binary still contains incumbent starter_bundle_v1.json bytes")
	}

	// Assert candidate freshness strictly against the fixed injected asOf clock (never wall-clock time.Now()).
	parsedStaged, err := startermemoria.ParseStarterBundle(stagedBytes, startermemoria.WithPinnedDigest(stagedFullHex))
	if err != nil {
		t.Fatalf("ParseStarterBundle(staged): %v", err)
	}
	if !man.Candidate.PackagedEmbedded.FreshAtAsOf || !parsedStaged.IsFresh(asOf.Unix(), startermemoria.DefaultMaxAge) {
		t.Fatalf("staged candidate not fresh at fixed asOf=%s", asOf.Format(time.RFC3339))
	}

	// Build ./cmd/starter-check with the exact same overlay to prove LoadEmbeddedStarterBundle loads & verifies
	// the candidate digest. starter-check evaluates freshness against wall-clock time.Now() with no --as-of flag,
	// so parse stdout JSON even on exit code 1 (expired/release-blocked) and assert only clock-independent fields.
	checkBin := filepath.Join(tmp, "starter-check")
	checkBuildCmd := exec.Command("go", "build", "-mod=readonly", "-overlay", overlayFile, "-o", checkBin, "./cmd/starter-check")
	checkBuildCmd.Dir = repoRoot
	checkBuildCmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := checkBuildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build -overlay ./cmd/starter-check: %v\n%s", err, out)
	}
	var checkStdout, checkStderr bytes.Buffer
	checkRunCmd := exec.Command(checkBin, "--mode=release", "--json")
	checkRunCmd.Stdout = &checkStdout
	checkRunCmd.Stderr = &checkStderr
	if runErr := checkRunCmd.Run(); runErr != nil {
		var exitErr *exec.ExitError
		if !errors.As(runErr, &exitErr) || exitErr.ExitCode() != 1 {
			t.Fatalf("overlaid starter-check --mode=release --json failed unexpectedly: %v\nstdout=%s\nstderr=%s",
				runErr, checkStdout.String(), checkStderr.String())
		}
	}
	var checkRep struct {
		Source           string `json:"source"`
		FullBundleSHA256 string `json:"full_bundle_sha256"`
		PayloadSHA256    string `json:"payload_sha256"`
		DigestOK         bool   `json:"digest_ok"`
		SchemaOK         bool   `json:"schema_ok"`
		ProvenanceOK     bool   `json:"provenance_ok"`
		EnvOK            bool   `json:"env_ok"`
	}
	if err := json.Unmarshal(checkStdout.Bytes(), &checkRep); err != nil {
		t.Fatalf("parse overlaid starter-check JSON: %v\nstdout=%s\nstderr=%s",
			err, checkStdout.String(), checkStderr.String())
	}
	if !checkRep.DigestOK || !checkRep.SchemaOK || !checkRep.ProvenanceOK || !checkRep.EnvOK ||
		checkRep.Source != startermemoria.SourceEmbeddedPinned ||
		checkRep.FullBundleSHA256 != stagedFullHex ||
		checkRep.PayloadSHA256 != man.Candidate.PackagedEmbedded.PayloadSHA256 {
		t.Fatalf("overlaid LoadEmbeddedStarterBundle report mismatch: %+v (want full=%s payload=%s)",
			checkRep, stagedFullHex, man.Candidate.PackagedEmbedded.PayloadSHA256)
	}

	fakeHome := filepath.Join(tmp, "home")
	dataDir := filepath.Join(tmp, "data")
	swarmsDir := filepath.Join(dataDir, "swarms")
	if err := os.MkdirAll(fakeHome, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(swarmsDir, 0o700); err != nil {
		t.Fatal(err)
	}

	runBinary := func(extraEnv []string, args ...string) string {
		t.Helper()
		cmd := exec.Command(binPath, args...)
		cmd.Env = append([]string{
			"HOME=" + fakeHome,
			"PATH=" + os.Getenv("PATH"),
			"NECTERE_DATA_DIR=" + dataDir,
		}, extraEnv...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("dag-runner %v (env=%v) failed: %v\n%s", args, extraEnv, err, out)
		}
		return string(out)
	}

	verOut := runBinary(nil, "--version")
	if !strings.HasPrefix(strings.TrimSpace(verOut), "dag-runner ") {
		t.Fatalf("unexpected --version output: %q", verOut)
	}

	// Exercise dry-run offline invocations on the candidate-embedded binary under active, shadow, off, absent, and tampered overlay env configurations.
	tamperedOverlay := filepath.Join(tmp, "tampered-overlay.json")
	if err := os.WriteFile(tamperedOverlay, []byte(`{"broken":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		env  []string
	}{
		{"active", []string{"NECTERE_STARTER_MEMORIA=active"}},
		{"shadow", []string{"NECTERE_STARTER_MEMORIA=shadow"}},
		{"off", []string{"NECTERE_STARTER_MEMORIA=off"}},
		{"absent_overlay", []string{"NECTERE_STARTER_MEMORIA=active", "NECTERE_COGITO_OVERLAY=" + filepath.Join(tmp, "absent.json")}},
		{"tampered_overlay", []string{"NECTERE_STARTER_MEMORIA=active", "NECTERE_COGITO_OVERLAY=" + tamperedOverlay}},
	} {
		out := runBinary(tc.env, "--jev-replay", "--dry-run", "--data-dir", dataDir, "--swarms-dir", swarmsDir)
		if !strings.Contains(out, `"dry_run": true`) {
			t.Fatalf("%s dag-runner --jev-replay unexpected output: %s", tc.name, out)
		}
	}

	// Verify repo embedded files remained untouched on disk.
	repoJSONAfter, err := os.ReadFile(origBundleJSONPath)
	if err != nil || sha256.Sum256(repoJSONAfter) != incBeforeSum {
		t.Fatalf("repo starter_bundle_v1.json modified during overlay build test (err=%v)", err)
	}
}
