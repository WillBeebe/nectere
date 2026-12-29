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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

func legacyReferenceBuildSignedStarterBundle(
	counts training.StarterCountTables,
	bundleVersion, keyID string,
	nowUnix, expiresAtUnix int64,
	priv ed25519.PrivateKey,
) (*startermemoria.StarterBundle, error) {
	base, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		return nil, err
	}
	dur := mergeDurationStarterTable(counts.Duration, base.Duration)

	legacyBinary := func(c, b [][2]float64) [][2]float64 {
		const (
			priorMass = 2.0
			minProb   = 1e-4
		)
		out := make([][2]float64, len(b))
		copy(out, b)
		for i := range c {
			c0 := maxFiniteNonNeg(c[i][0])
			c1 := maxFiniteNonNeg(c[i][1])
			if c0+c1 <= 0 {
				continue
			}
			m0 := c0 + priorMass*b[i][0]
			m1 := c1 + priorMass*b[i][1]
			p0 := m0 / (m0 + m1)
			if p0 < minProb {
				p0 = minProb
			}
			if p0 > 1.0-minProb {
				p0 = 1.0 - minProb
			}
			cand := [2]float64{p0, 1.0 - p0}
			if !startermemoria.CheckTie(cand[:], startermemoria.TieEpsilon) {
				out[i] = cand
			}
		}
		return out
	}

	rw := legacyBinary(counts.ReworkRisk[:], base.ReworkRisk[:])
	wake := legacyBinary(counts.EligibilityWake[:], base.EligibilityWake[:])
	taper := legacyBinary(counts.TaperCache[:], base.TaperCache[:])

	sb := &startermemoria.StarterBundle{
		StarterPayload: startermemoria.StarterPayload{
			SchemaVersion:   startermemoria.SchemaVersion,
			BundleVersion:   bundleVersion,
			Source:          startermemoria.SourceSignedLocal,
			CompatEnv:       startermemoria.DefaultCompatEnv(),
			CreatedAtUnix:   nowUnix,
			ExpiresAtUnix:   expiresAtUnix,
			Duration:        dur,
			ReworkRisk:      toReworkRiskMatrix(rw),
			EligibilityWake: toEligibilityWakeMatrix(wake),
			TaperCache:      toTaperCacheMatrix(taper),
		},
	}
	if err := sb.Sign(priv, keyID); err != nil {
		return nil, err
	}
	if err := sb.ValidateSchema(); err != nil {
		return nil, err
	}
	return sb, nil
}

func TestOverlaySignedLocalStarterBundleByteParity(t *testing.T) {
	t.Parallel()
	seed := bytes.Repeat([]byte{0x19}, ed25519.SeedSize)
	priv := ed25519.NewKeyFromSeed(seed)

	var counts training.StarterCountTables
	counts.Duration[0] = [3]float64{8.5, 2.0, 1.5}
	counts.Duration[4] = [3]float64{1.0, 6.0, 3.0}
	counts.ReworkRisk[0] = [2]float64{15.0, 3.0}
	counts.ReworkRisk[5] = [2]float64{0, math.NaN()}
	counts.EligibilityWake[2] = [2]float64{4.0, 12.0}

	nowUnix := int64(1798300000)
	expUnix := nowUnix + 14*86400

	got, err := buildSignedStarterBundle(counts, "local-20261226-160000", "local-ops-v1", nowUnix, expUnix, priv)
	if err != nil {
		t.Fatalf("buildSignedStarterBundle: %v", err)
	}
	want, err := legacyReferenceBuildSignedStarterBundle(counts, "local-20261226-160000", "local-ops-v1", nowUnix, expUnix, priv)
	if err != nil {
		t.Fatalf("legacyReferenceBuildSignedStarterBundle: %v", err)
	}
	gotBytes, err := got.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	wantBytes, err := want.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotBytes, wantBytes) {
		t.Fatalf("signed-local overlay byte parity mismatch:\ngot =%s\nwant=%s", gotBytes, wantBytes)
	}
}

func makeCLIStarterRows(base time.Time, count int) []training.StarterObservationRow {
	rows := make([]training.StarterObservationRow, 0, count*2)
	for i := 0; i < count; i++ {
		st := base.Add(time.Duration(i) * time.Hour)
		en := st.Add(30 * time.Minute)
		rows = append(rows,
			training.StarterObservationRow{
				RootKey:        fmt.Sprintf("rt_cli_%03d", i),
				TaskKey:        "tk_dur_0",
				RootStartedUTC: st,
				RootEndedUTC:   en,
				Specialist:     startermemoria.SpecialistDuration,
				Context:        0,
				Outcome:        2,
				LabelKnown:     true,
				Source:         "swarm_history",
			},
			training.StarterObservationRow{
				RootKey:        fmt.Sprintf("rt_cli_%03d", i),
				TaskKey:        "tk_rw_0",
				RootStartedUTC: st,
				RootEndedUTC:   en,
				Specialist:     startermemoria.SpecialistReworkRisk,
				Context:        3,
				Outcome:        1,
				LabelKnown:     true,
				Source:         "exposure_record",
			},
		)
	}
	return rows
}

func TestStarterCLIBuildSplitDeterminismAndTrust(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	base := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)

	split, err := training.BuildStarterSplit(makeCLIStarterRows(base, 14), training.StarterSplitOptions{
		DatasetID:      "cli-release-fixture",
		SourceClass:    training.StarterSourceReleaseEligible,
		TrainCutoffUTC: base.Add(11 * time.Hour),
		ValCutoffUTC:   base.Add(13 * time.Hour),
	})
	if err != nil {
		t.Fatalf("BuildStarterSplit: %v", err)
	}
	splitBytes, err := json.Marshal(split)
	if err != nil {
		t.Fatal(err)
	}
	splitPath := filepath.Join(tmp, "split.json")
	if err := os.WriteFile(splitPath, splitBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	rawAssetBefore := startermemoria.EmbeddedBundleJSON()
	embBeforeSum := sha256.Sum256(rawAssetBefore)

	outDir1 := filepath.Join(tmp, "cand-out-1")
	outDir2 := filepath.Join(tmp, "cand-out-2")

	var buf1, buf2 bytes.Buffer
	args1 := []string{
		"starter", "build",
		"--split-json", splitPath,
		"--as-of", "2026-12-26T16:00:00Z",
		"--seed", "20261226",
		"--source-revision", "rev_cli_01",
		"--manifest-sha256", split.Manifest.ManifestSHA256,
		"--input-digest", split.Manifest.InputDigest,
		"--incumbent-sha256", startermemoria.EmbeddedBundleSHA256,
		"--require-release-eligible",
		"--out-dir", outDir1,
		"--json",
	}
	args2 := append([]string(nil), args1...)
	args2[len(args2)-2] = outDir2

	if err := run(args1, defaultArtifactPath(), &buf1); err != nil {
		t.Fatalf("run 1 starter build failed: %v", err)
	}
	if err := run(args2, defaultArtifactPath(), &buf2); err != nil {
		t.Fatalf("run 2 starter build failed: %v", err)
	}

	var sum1 starterBuildSummary
	if err := json.Unmarshal(buf1.Bytes(), &sum1); err != nil {
		t.Fatalf("unmarshal CLI summary: %v", err)
	}
	if sum1.Mode != "build" || sum1.CandidateSource != startermemoria.SourceVerifiedArtifact || !sum1.ReleaseEligible {
		t.Fatalf("unexpected CLI summary: %+v", sum1)
	}

	for _, name := range []string{starterCandidateFileName, starterProvenanceFileName, starterSplitManifestFile} {
		b1, err := os.ReadFile(filepath.Join(outDir1, name))
		if err != nil {
			t.Fatalf("read %s run 1: %v", name, err)
		}
		b2, err := os.ReadFile(filepath.Join(outDir2, name))
		if err != nil {
			t.Fatalf("read %s run 2: %v", name, err)
		}
		if !bytes.Equal(b1, b2) {
			t.Fatalf("determinism mismatch on %s between run 1 and run 2", name)
		}
		info, err := os.Stat(filepath.Join(outDir1, name))
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("%s permissions=%v err=%v, want 0600", name, info.Mode().Perm(), err)
		}
	}
	dirInfo, err := os.Stat(outDir1)
	if err != nil || dirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("outDir permissions=%v err=%v, want 0700", dirInfo.Mode().Perm(), err)
	}

	candRaw, err := os.ReadFile(filepath.Join(outDir1, starterCandidateFileName))
	if err != nil {
		t.Fatal(err)
	}
	parsedCand, err := startermemoria.ParseStarterBundle(candRaw, startermemoria.WithPinnedDigest(sum1.CandidateBundleSHA256))
	if err != nil {
		t.Fatalf("ParseStarterBundle(candidate): %v", err)
	}
	blendRes := startermemoria.BlendPosterior(
		parsedCand,
		startermemoria.SpecialistDuration,
		0,
		nil,
		startermemoria.DefaultCompatEnv(),
		time.Date(2026, 12, 26, 16, 1, 0, 0, time.UTC).Unix(),
		startermemoria.BlendConfig{Trust: startermemoria.TrustAnchor{PinnedDigests: []string{sum1.CandidateBundleSHA256}}},
	)
	if blendRes.Abstained || !blendRes.UsedStarter {
		t.Fatalf("expected BlendPosterior to use verified starter candidate cleanly, got %+v", blendRes)
	}

	provRaw, err := os.ReadFile(filepath.Join(outDir1, starterProvenanceFileName))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := training.ParseStarterCandidateProvenanceJSON(provRaw); err != nil {
		t.Fatalf("ParseStarterCandidateProvenanceJSON: %v", err)
	}

	manRaw, err := os.ReadFile(filepath.Join(outDir1, starterSplitManifestFile))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := training.ParseStarterSplitManifestJSON(manRaw); err != nil {
		t.Fatalf("ParseStarterSplitManifestJSON: %v", err)
	}

	if sha256.Sum256(startermemoria.EmbeddedBundleJSON()) != embBeforeSum {
		t.Fatal("embedded starter bundle mutated by CLI")
	}
}

func TestStarterCLIBuildEmptyObservationsAndDataDirLocalOnly(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()

	// 1. Empty observations array succeeds and preserves incumbent verbatim.
	emptyObsPath := filepath.Join(tmp, "empty_obs.json")
	if err := os.WriteFile(emptyObsPath, []byte("[]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyOut := filepath.Join(tmp, "empty-out")
	if err := run([]string{
		"starter", "build",
		"--observations-json", emptyObsPath,
		"--source-class", "release-eligible",
		"--as-of", "2026-12-26T16:00:00Z",
		"--out-dir", emptyOut,
	}, defaultArtifactPath(), &bytes.Buffer{}); err != nil {
		t.Fatalf("empty observations starter build failed: %v", err)
	}
	candRaw, err := os.ReadFile(filepath.Join(emptyOut, starterCandidateFileName))
	if err != nil {
		t.Fatal(err)
	}
	var cand startermemoria.StarterBundle
	if err := json.Unmarshal(candRaw, &cand); err != nil {
		t.Fatal(err)
	}
	inc, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	if cand.Duration != inc.Duration || cand.ReworkRisk != inc.ReworkRisk || cand.EligibilityWake != inc.EligibilityWake || cand.TaperCache != inc.TaperCache {
		t.Fatal("CLI empty build did not copy incumbent tables verbatim")
	}

	// 2. --from-data-dir defaults to local-only and rejects release-eligible escalation.
	dataDir := filepath.Join(tmp, "local-data")
	writeSyntheticRunsFixture(t, dataDir, 3, 2)
	if err := run([]string{
		"starter", "build",
		"--from-data-dir", dataDir,
		"--source-class", "release-eligible",
		"--as-of", "2026-12-26T16:00:00Z",
		"--out-dir", filepath.Join(tmp, "should-not-create"),
	}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, training.ErrLocalOnlyReleaseRejected) {
		t.Fatalf("--from-data-dir + release-eligible got %v, want ErrLocalOnlyReleaseRejected", err)
	}

	// Local-only dataDir succeeds reproducibly with identical seed+clock+key and signed local label.
	keyPath := filepath.Join(tmp, "local.key")
	if err := run([]string{"--keygen", keyPath, "--key-id", "cli-local-signer"}, defaultArtifactPath(), &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	localOut := filepath.Join(tmp, "local-out")
	if err := run([]string{
		"starter", "build",
		"--from-data-dir", dataDir,
		"--sign-key", keyPath,
		"--as-of", "2026-12-26T16:00:00Z",
		"--seed", "42",
		"--out-dir", localOut,
	}, defaultArtifactPath(), &bytes.Buffer{}); err != nil {
		t.Fatalf("local-only --from-data-dir starter build failed: %v", err)
	}
	provRaw, err := os.ReadFile(filepath.Join(localOut, starterProvenanceFileName))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(provRaw), tmp) || strings.Contains(string(provRaw), "raw-secret-task") {
		t.Fatal("provenance leaked local path or raw task ID")
	}

	// Verify signed candidate from --from-data-dir parses via TrustedKey and never uses embedded-pinned.
	_, pub, _, err := loadSigningKey(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	candLocalRaw, err := os.ReadFile(filepath.Join(localOut, starterCandidateFileName))
	if err != nil {
		t.Fatal(err)
	}
	parsedLocal, err := startermemoria.ParseStarterBundle(candLocalRaw, startermemoria.WithTrustedKey("cli-local-signer", pub))
	if err != nil {
		t.Fatalf("ParseStarterBundle(signed local candidate): %v", err)
	}
	if parsedLocal.Source != startermemoria.SourceSignedLocal || !parsedLocal.VerifySignature(pub) {
		t.Fatalf("unexpected signed candidate metadata: source=%q", parsedLocal.Source)
	}

	// 3. --swarm-history-json determinism with explicit seed.
	histPath := filepath.Join(tmp, "swarm_history.json")
	histTime := time.Date(2026, 11, 12, 0, 0, 0, 0, time.UTC)
	snaps := make([]HistorySwarmSnapshot, 0, 11)
	for i := 0; i < 11; i++ {
		st := histTime.Add(time.Duration(i) * time.Hour)
		en := st.Add(20 * time.Minute)
		snaps = append(snaps, HistorySwarmSnapshot{
			SwarmID:   fmt.Sprintf("swm-20261112-%04d", i),
			Status:    "completed",
			CreatedAt: st,
			UpdatedAt: en,
			Tasks: map[string]*HistoryTaskRecord{
				"t1": {
					Name:        "t1",
					Status:      "accepted",
					CostTier:    "standard",
					OwnedPaths:  []string{"internal/cogitamus/a.go"},
					ReadOnly:    false,
					CreatedAt:   st,
					UpdatedAt:   en,
					WitnessID:   "ver-1",
					WitnessRole: "verifier",
				},
			},
		})
	}
	histRaw, err := json.Marshal(snaps)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(histPath, histRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	histOut1 := filepath.Join(tmp, "hist-out-1")
	histOut2 := filepath.Join(tmp, "hist-out-2")
	for _, outDir := range []string{histOut1, histOut2} {
		if err := run([]string{
			"starter", "build",
			"--swarm-history-json", histPath,
			"--source-class", "local-only",
			"--as-of", "2026-12-26T16:00:00Z",
			"--seed", "99",
			"--out-dir", outDir,
		}, defaultArtifactPath(), &bytes.Buffer{}); err != nil {
			t.Fatalf("--swarm-history-json starter build(%s): %v", outDir, err)
		}
	}
	bHist1, err := os.ReadFile(filepath.Join(histOut1, starterCandidateFileName))
	if err != nil {
		t.Fatal(err)
	}
	bHist2, err := os.ReadFile(filepath.Join(histOut2, starterCandidateFileName))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bHist1, bHist2) {
		t.Fatal("--swarm-history-json determinism mismatch across equal-seed runs")
	}
}

func TestStarterCLIRejectsProtectedPathsOverwritesAndConflicts(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	base := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)

	split, err := training.BuildStarterSplit(makeCLIStarterRows(base, 12), training.StarterSplitOptions{
		DatasetID:      "cli-guard-fixture",
		SourceClass:    training.StarterSourceReleaseEligible,
		TrainCutoffUTC: base.Add(10 * time.Hour),
		ValCutoffUTC:   base.Add(11 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	splitBytes, err := json.Marshal(split)
	if err != nil {
		t.Fatal(err)
	}
	splitPath := filepath.Join(tmp, "split.json")
	if err := os.WriteFile(splitPath, splitBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	existingDir := filepath.Join(tmp, "existing-dir")
	if err := os.MkdirAll(existingDir, 0o700); err != nil {
		t.Fatal(err)
	}
	existingFile := filepath.Join(tmp, "existing-file")
	if err := os.WriteFile(existingFile, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	symParent := filepath.Join(tmp, "sym-parent")
	if err := os.Symlink(existingDir, symParent); err != nil {
		t.Fatal(err)
	}
	hostOverlay := filepath.Join(tmp, "arbitrary-overlay-root")
	if err := os.MkdirAll(hostOverlay, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hostOverlay, "plugin.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	sidecarOverlay := filepath.Join(tmp, "arbitrary-sidecar-root")
	if err := os.MkdirAll(sidecarOverlay, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sidecarOverlay, "sidecar.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}

	badDig := strings.Repeat("f", 64)
	badCases := []struct {
		name    string
		args    []string
		wantErr error
	}{
		{
			name: "missing_as_of",
			args: []string{"starter", "build", "--split-json", splitPath, "--out-dir", filepath.Join(tmp, "o1")},
		},
		{
			name:    "wrong_manifest_digest",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--manifest-sha256", badDig, "--out-dir", filepath.Join(tmp, "o2")},
			wantErr: training.ErrStarterBuilderConflict,
		},
		{
			name:    "wrong_input_digest",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--input-digest", badDig, "--out-dir", filepath.Join(tmp, "o2b")},
			wantErr: training.ErrStarterBuilderConflict,
		},
		{
			name:    "wrong_incumbent_digest",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--incumbent-sha256", badDig, "--out-dir", filepath.Join(tmp, "o3")},
			wantErr: training.ErrStarterBuilderConflict,
		},
		{
			name:    "relabel_embedded",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--source", startermemoria.SourceEmbeddedPinned, "--out-dir", filepath.Join(tmp, "o4")},
			wantErr: training.ErrStarterBuilderInvalid,
		},
		{
			name:    "existing_dir_overwrite",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", existingDir},
			wantErr: os.ErrExist,
		},
		{
			name:    "existing_file_overwrite",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", existingFile},
			wantErr: os.ErrExist,
		},
		{
			name:    "symlink_parent",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", filepath.Join(symParent, "child")},
			wantErr: overlay.ErrSymlinkRejected,
		},
		{
			name:    "plugins_path_blocked",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", filepath.Join(tmp, "plugins", "host-overlay", "out")},
			wantErr: training.ErrStarterBuilderInvalid,
		},
		{
			name:    "sidecars_dag_runner_path_blocked",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", filepath.Join(tmp, "sidecars", "dag_runner", "out")},
			wantErr: training.ErrStarterBuilderInvalid,
		},
		{
			name:    "overlay_plugin_json_direct_blocked",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", filepath.Join(hostOverlay, "cand")},
			wantErr: training.ErrStarterBuilderInvalid,
		},
		{
			name:    "overlay_plugin_json_nested_blocked",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", filepath.Join(hostOverlay, "nested", "cand")},
			wantErr: training.ErrStarterBuilderInvalid,
		},
		{
			name:    "overlay_sidecar_json_blocked",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", filepath.Join(sidecarOverlay, "cand")},
			wantErr: training.ErrStarterBuilderInvalid,
		},
		{
			name:    "gemini_plugin_path_blocked",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", filepath.Join(tmp, ".gemini", "config", "plugins", "cand")},
			wantErr: training.ErrStarterBuilderInvalid,
		},
		{
			name:    "gemini_other_path_blocked",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", filepath.Join(tmp, ".gemini", "other", "cand")},
			wantErr: training.ErrStarterBuilderInvalid,
		},
		{
			name:    "gemini_root_path_blocked",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", filepath.Join(tmp, ".gemini")},
			wantErr: training.ErrStarterBuilderInvalid,
		},
		{
			name:    "source_asset_path_blocked",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", filepath.Join("..", "..", "startermemoria", "cand-out")},
			wantErr: training.ErrStarterBuilderInvalid,
		},
		{
			name:    "starter_bundle_v1_name_blocked",
			args:    []string{"starter", "build", "--split-json", splitPath, "--as-of", "2026-12-26T16:00:00Z", "--out-dir", filepath.Join(tmp, "starter_bundle_v1.json")},
			wantErr: training.ErrStarterBuilderInvalid,
		},
		{
			name: "unknown_starter_subcommand",
			args: []string{"starter", "bogus"},
		},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			err := run(tc.args, defaultArtifactPath(), &bytes.Buffer{})
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err=%v, want errors.Is(_, %v)", err, tc.wantErr)
			}
		})
	}

	// Ensure existing file and existing dir were completely untouched.
	afterFile, err := os.ReadFile(existingFile)
	if err != nil || string(afterFile) != "keep" {
		t.Fatalf("existingFile mutated: %v %q", err, string(afterFile))
	}
	entries, err := os.ReadDir(existingDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("existingDir mutated: err=%v len=%d", err, len(entries))
	}
	for _, untouched := range []string{
		filepath.Join(tmp, "o1"),
		filepath.Join(tmp, "o2"),
		filepath.Join(tmp, "o3"),
		filepath.Join(tmp, "o4"),
		filepath.Join(tmp, "plugins"),
		filepath.Join(tmp, "sidecars"),
		filepath.Join(tmp, ".gemini"),
		filepath.Join(hostOverlay, "cand"),
		filepath.Join(hostOverlay, "nested"),
		filepath.Join(sidecarOverlay, "cand"),
	} {
		if _, err := os.Lstat(untouched); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed invocation created %s (err=%v)", untouched, err)
		}
	}
	if overlayEntries, err := os.ReadDir(hostOverlay); err != nil || len(overlayEntries) != 1 || overlayEntries[0].Name() != "plugin.json" {
		t.Fatalf("hostOverlay mutated: err=%v entries=%v", err, overlayEntries)
	}
	if sidecarEntries, err := os.ReadDir(sidecarOverlay); err != nil || len(sidecarEntries) != 1 || sidecarEntries[0].Name() != "sidecar.json" {
		t.Fatalf("sidecarOverlay mutated: err=%v entries=%v", err, sidecarEntries)
	}
	if err := rejectProtectedStarterPath(filepath.Join(existingFile, "cand")); !errors.Is(err, training.ErrStarterBuilderInvalid) {
		t.Fatalf("expected fail-closed ErrStarterBuilderInvalid on non-ErrNotExist marker lstat, got %v", err)
	}
	_ = hex.EncodeToString(nil)
}

func TestStarterScoreCLIAndGuards(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()

	// Generate Ed25519 test keyfile using existing --keygen command.
	keyPath := filepath.Join(tmp, "test-key.json")
	var kgOut bytes.Buffer
	if err := run([]string{"--keygen", keyPath, "--key-id", "cli-score-k1", "--json"}, defaultArtifactPath(), &kgOut); err != nil {
		t.Fatalf("keygen: %v", err)
	}
	var kg keygenReport
	if err := json.Unmarshal(kgOut.Bytes(), &kg); err != nil {
		t.Fatalf("decode keygen: %v", err)
	}

	// Build a release-eligible split where duration[0] improves sharply (class 2 heavy).
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	cursor := base
	var rows []training.StarterObservationRow
	add := func(phase string, n int) {
		for i := 0; i < n; i++ {
			st := cursor
			en := st.Add(5 * time.Minute)
			cursor = cursor.Add(10 * time.Minute)
			for k := 0; k < 3; k++ {
				rows = append(rows, training.StarterObservationRow{
					RootKey: fmt.Sprintf("rt_%s_%04d", phase, i), TaskKey: fmt.Sprintf("tk_%s_%04d_%d", phase, i, k),
					RootStartedUTC: st, RootEndedUTC: en,
					Specialist: startermemoria.SpecialistDuration, Source: "live_swarm_event",
					Context: 0, Outcome: 2, LabelKnown: true,
				})
			}
		}
	}
	add("tr", 120)
	trCut := cursor
	cursor = cursor.Add(30 * time.Minute)
	add("va", 40)
	vaCut := cursor
	cursor = cursor.Add(30 * time.Minute)
	add("te", 60)

	split, err := training.BuildStarterSplit(rows, training.StarterSplitOptions{
		DatasetID:      "cli-score-pass",
		SourceClass:    training.StarterSourceReleaseEligible,
		TrainCutoffUTC: trCut,
		ValCutoffUTC:   vaCut,
	})
	if err != nil {
		t.Fatal(err)
	}
	splitBytes, err := json.Marshal(split)
	if err != nil {
		t.Fatal(err)
	}
	splitPath := filepath.Join(tmp, "split.json")
	if err := os.WriteFile(splitPath, splitBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	buildDir := filepath.Join(tmp, "build-out")
	if err := run([]string{
		"starter", "build",
		"--as-of", "2026-12-26T12:00:00Z",
		"--split-json", splitPath,
		"--sign-key", keyPath,
		"--key-id", "cli-score-k1",
		"--out-dir", buildDir,
		"--json",
	}, defaultArtifactPath(), &bytes.Buffer{}); err != nil {
		t.Fatalf("starter build: %v", err)
	}

	candPath := filepath.Join(buildDir, starterCandidateFileName)
	provPath := filepath.Join(buildDir, starterProvenanceFileName)
	scoreDir := filepath.Join(tmp, "score-out")

	// --fixture-only + --require-pass must fail because fixture-only passes cannot promote.
	if err := run([]string{
		"starter", "score",
		"--split-json", splitPath,
		"--candidate-json", candPath,
		"--provenance-json", provPath,
		"--candidate-pubkey", kg.PublicKeyHex,
		"--candidate-key-id", "cli-score-k1",
		"--fixture-only",
		"--require-pass",
	}, defaultArtifactPath(), &bytes.Buffer{}); err == nil {
		t.Fatal("expected --fixture-only --require-pass to fail when can_promote=false")
	}

	// --fixture-only without --require-pass succeeds with verdict=pass and can_promote=false.
	var fixOut bytes.Buffer
	if err := run([]string{
		"starter", "score",
		"--split-json", splitPath,
		"--candidate-json", candPath,
		"--provenance-json", provPath,
		"--candidate-pubkey", kg.PublicKeyHex,
		"--candidate-key-id", "cli-score-k1",
		"--fixture-only",
		"--json",
	}, defaultArtifactPath(), &fixOut); err != nil {
		t.Fatalf("starter score --fixture-only: %v", err)
	}
	scFix, err := training.ParseStarterScorecardJSON(bytes.TrimSpace(fixOut.Bytes()))
	if err != nil {
		t.Fatalf("ParseStarterScorecardJSON (fixture): %v", err)
	}
	if scFix.Verdict != training.StarterVerdictPass || !scFix.FixtureOnly || scFix.CanPromoteRelease {
		t.Fatalf("expected fixture-only pass with can_promote=false, got verdict=%s fixture=%v promote=%v", scFix.Verdict, scFix.FixtureOnly, scFix.CanPromoteRelease)
	}

	// Non-fixture --require-pass succeeds with verdict=pass and can_promote=true.
	var scoreOut bytes.Buffer
	if err := run([]string{
		"starter", "score",
		"--split-json", splitPath,
		"--candidate-json", candPath,
		"--provenance-json", provPath,
		"--candidate-pubkey", kg.PublicKeyHex,
		"--candidate-key-id", "cli-score-k1",
		"--require-pass",
		"--out-dir", scoreDir,
		"--json",
	}, defaultArtifactPath(), &scoreOut); err != nil {
		t.Fatalf("starter score: %v", err)
	}

	sc, err := training.ParseStarterScorecardJSON(bytes.TrimSpace(scoreOut.Bytes()))
	if err != nil {
		t.Fatalf("ParseStarterScorecardJSON: %v", err)
	}
	if sc.Verdict != training.StarterVerdictPass || sc.FixtureOnly || !sc.CanPromoteRelease {
		t.Fatalf("expected promotable pass verdict, got %s fixture=%v promote=%v reasons=%v", sc.Verdict, sc.FixtureOnly, sc.CanPromoteRelease, sc.Reasons)
	}
	savedRaw, err := os.ReadFile(filepath.Join(scoreDir, starterScorecardFileName))
	if err != nil || !bytes.Equal(savedRaw, bytes.TrimSpace(scoreOut.Bytes())) {
		t.Fatalf("saved scorecard mismatch: err=%v", err)
	}

	// Guards: --allow-baseline-export rejected, missing trust anchor rejected, --from-data-dir rejected, overwrite rejected.
	if err := run([]string{
		"starter", "score",
		"--split-json", splitPath, "--candidate-json", candPath, "--provenance-json", provPath,
		"--candidate-pubkey", kg.PublicKeyHex, "--allow-baseline-export",
	}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, training.ErrBaselineExportNotPromotion) {
		t.Fatalf("expected ErrBaselineExportNotPromotion, got %v", err)
	}
	if err := run([]string{
		"starter", "score",
		"--split-json", splitPath, "--candidate-json", candPath, "--provenance-json", provPath,
	}, defaultArtifactPath(), &bytes.Buffer{}); err == nil {
		t.Fatal("expected error when test-only trust anchor is omitted")
	}
	if err := run([]string{
		"starter", "score", "--from-data-dir", tmp,
	}, defaultArtifactPath(), &bytes.Buffer{}); err == nil {
		t.Fatal("expected error for --from-data-dir in starter score")
	}
	if err := run([]string{
		"starter", "score",
		"--split-json", splitPath, "--candidate-json", candPath, "--provenance-json", provPath,
		"--candidate-pubkey", kg.PublicKeyHex, "--out-dir", scoreDir,
	}, defaultArtifactPath(), &bytes.Buffer{}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected os.ErrExist on existing --out-dir, got %v", err)
	}
}
