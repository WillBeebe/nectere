package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/meshbalance"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

func TestTrainerDeterministicAndMatchesEmbeddedV1(t *testing.T) {
	t.Parallel()
	samples := DefaultBootstrapSamples()
	if len(samples) < 500 {
		t.Fatalf("expected >=500 bootstrap samples, got %d", len(samples))
	}

	cfg := TrainConfig{
		Seed:   DefaultTrainSeed,
		Epochs: DefaultTrainEpochs,
	}
	b1, rep1, err := TrainModel(samples, cfg)
	if err != nil {
		t.Fatalf("TrainModel run 1: %v", err)
	}
	b2, rep2, err := TrainModel(samples, cfg)
	if err != nil {
		t.Fatalf("TrainModel run 2: %v", err)
	}
	if !bytes.Equal(b1, b2) || rep1.ModelSHA256 != rep2.ModelSHA256 {
		t.Fatalf("non-deterministic training output: %s != %s", rep1.ModelSHA256, rep2.ModelSHA256)
	}
	if len(b1) < 1024 || len(b1) >= 64*1024 {
		t.Fatalf("unexpected model byte size %d", len(b1))
	}
	if rep1.FillAccuracy < 0.95 || rep1.HedgeAccuracy < 0.95 || rep1.HedgeArmsAccuracy < 0.90 || rep1.EvictTierAccuracy < 0.95 {
		t.Fatalf("training accuracy below expectations: %+v", rep1)
	}

	embeddedPath := filepath.Join("..", "..", "meshbalance", meshbalance.ModelFilename)
	onDisk, err := os.ReadFile(embeddedPath)
	if err != nil {
		t.Fatalf("read %s: %v", embeddedPath, err)
	}
	if !bytes.Equal(onDisk, b1) {
		t.Fatalf("checked-in %s differs from deterministic TrainModel output", embeddedPath)
	}
	sum := sha256.Sum256(onDisk)
	if hex.EncodeToString(sum[:]) != meshbalance.ModelSHA256() {
		t.Fatalf("embedded ModelSHA256 mismatch")
	}
}

func TestTrainMeshBalanceCLIAndLocalRuntimeExport(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)

	dir := t.TempDir()
	outF32 := filepath.Join(dir, "meshbalance_test.f32")
	jsonPath := filepath.Join(dir, "obs.json")
	ndjsonPath := filepath.Join(dir, "obs.ndjson")

	if err := os.WriteFile(jsonPath, []byte(`[{"features":{"ready_tasks":4,"idle_mesh_slots":8,"remote_free_slots":6,"local_busy_ratio":0.6,"peer_health_score":0.95,"peer_capacity_norm":0.9,"difficulty_score":80,"compile_heavy":true},"fill_action":2,"fill_urgency":0.85,"hedge_target":true,"hedge_arms":2,"shed_score":0.1,"evict_tier":0}]`), 0o600); err != nil {
		t.Fatalf("write json: %v", err)
	}
	if err := os.WriteFile(ndjsonPath, []byte(`{"features":{"ready_tasks":1,"idle_mesh_slots":4,"slot_priority":0.1,"active_hedges":2},"fill_action":1,"fill_urgency":0.4,"hedge_target":false,"hedge_arms":0,"shed_score":0.95,"evict_tier":2}`+"\n"), 0o600); err != nil {
		t.Fatalf("write ndjson: %v", err)
	}

	var outBuf bytes.Buffer
	if err := run([]string{"-bootstrap", "-json", jsonPath, "-seed", "42", "-epochs", "30", "-out", outF32}, &outBuf); err != nil {
		t.Fatalf("run CLI write: %v", err)
	}
	if !strings.Contains(outBuf.String(), `"model_sha256"`) || !strings.Contains(outBuf.String(), `"samples": 721`) {
		t.Fatalf("unexpected CLI output:\n%s", outBuf.String())
	}

	var verifyBuf bytes.Buffer
	if err := run([]string{"-bootstrap", "-json", jsonPath, "-seed", "42", "-epochs", "30", "-out", outF32, "-verify"}, &verifyBuf); err != nil {
		t.Fatalf("run CLI -verify: %v", err)
	}
	if !strings.Contains(verifyBuf.String(), `"verified": true`) {
		t.Fatalf("expected verified=true in verify output:\n%s", verifyBuf.String())
	}

	// NDJSON load check.
	ndSamples, err := LoadSamplesFromJSON(ndjsonPath)
	if err != nil || len(ndSamples) != 1 || ndSamples[0].EvictTier != meshbalance.SlotDuplicateHedge {
		t.Fatalf("LoadSamplesFromJSON ndjson unexpected: samples=%+v err=%v", ndSamples, err)
	}

	// -local-runtime export to $NECTERE_MODEL_DIR + verification via meshbalance.LoadRuntimeFromDir.
	runtimeDir := filepath.Join(dir, "runtime-models")
	t.Setenv(meshbalance.EnvModelDir, runtimeDir)
	t.Setenv(overlay.EnvModelPins, "")
	t.Setenv(overlay.EnvModelPinSHA256, "")
	var rtBuf bytes.Buffer
	if err := run([]string{"-bootstrap", "-seed", "42", "-epochs", "30", "-local-runtime"}, &rtBuf); err != nil {
		t.Fatalf("run -local-runtime: %v", err)
	}
	var rtRep cliReport
	if err := json.Unmarshal(rtBuf.Bytes(), &rtRep); err != nil {
		t.Fatalf("unmarshal -local-runtime report: %v\n%s", err, rtBuf.String())
	}
	if !rtRep.LocalRuntime || rtRep.ModelSHA256 == "" {
		t.Fatalf("expected local_runtime=true in output:\n%s", rtBuf.String())
	}
	rtF32 := filepath.Join(runtimeDir, meshbalance.ModelFilename)
	rtSHA := rtF32 + ".sha256"
	if _, err := os.Stat(rtF32); err != nil {
		t.Fatalf("missing runtime .f32: %v", err)
	}
	if _, err := os.Stat(rtSHA); err != nil {
		t.Fatalf("missing runtime .sha256: %v", err)
	}

	var rtVerifyBuf bytes.Buffer
	if err := run([]string{"-bootstrap", "-seed", "42", "-epochs", "30", "-local-runtime", "-verify"}, &rtVerifyBuf); err != nil {
		t.Fatalf("run -local-runtime -verify: %v", err)
	}
	// Diagnostic .sha256 sidecar alone must NOT grant runtime trust without an overlay anchor.
	if _, err := meshbalance.LoadRuntimeFromDir(runtimeDir); !errors.Is(err, overlay.ErrUntrustedBundle) {
		t.Fatalf("expected untrusted rejection without anchor, got %v", err)
	}
	if _, err := meshbalance.LoadRuntimeFromDir(runtimeDir, overlay.WithModelPin(meshbalance.ModelFilename, rtRep.ModelSHA256)); err != nil {
		t.Fatalf("meshbalance.LoadRuntimeFromDir with explicit pin: %v", err)
	}

	// Symlink rejection on -json and -out.
	symJSON := filepath.Join(dir, "sym.json")
	if err := os.Symlink(jsonPath, symJSON); err != nil {
		t.Fatalf("symlink json: %v", err)
	}
	if err := run([]string{"-json", symJSON, "-out", outF32}, &bytes.Buffer{}); !errors.Is(err, errSymlink) {
		t.Fatalf("expected errSymlink for json symlink, got %v", err)
	}
	symOut := filepath.Join(dir, "sym.f32")
	if err := os.Symlink(outF32, symOut); err != nil {
		t.Fatalf("symlink out: %v", err)
	}
	if err := run([]string{"-out", symOut}, &bytes.Buffer{}); !errors.Is(err, errSymlink) {
		t.Fatalf("expected errSymlink for out symlink, got %v", err)
	}

	// builtin env var without -runtime-dir fails cleanly rather than writing a "builtin" directory.
	t.Setenv(meshbalance.EnvModelDir, "builtin")
	if err := run([]string{"-local-runtime"}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected error when NECTERE_MODEL_DIR=builtin and -runtime-dir omitted")
	}
}

func TestTrainMeshbalanceSignedLocalRuntimeManifestAndFlagValidation(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		meshbalance.ResetActiveModel()
	})

	dir := t.TempDir()
	rtDir := filepath.Join(dir, "models")
	if err := os.MkdirAll(rtDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	t.Setenv(meshbalance.EnvModelDir, rtDir)
	t.Setenv(overlay.EnvModelPins, "")
	t.Setenv(overlay.EnvModelPinSHA256, "")

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	keyPath := filepath.Join(dir, "ops.key.json")
	kf := keyFilePayload{
		SchemaVersion:     keyFileSchemaVersion,
		KeyID:             "ops-mesh-1",
		PublicKeyHex:      hex.EncodeToString(pub),
		PrivateKeySeedHex: hex.EncodeToString(priv.Seed()),
		CreatedAtUnix:     time.Now().UTC().Unix(),
	}
	kfRaw, _ := json.MarshalIndent(kf, "", "  ")
	if err := os.WriteFile(keyPath, kfRaw, 0o600); err != nil {
		t.Fatalf("write keyfile: %v", err)
	}

	// Pre-seed manifest.json with a sibling entry to confirm -sign-key preserves other models
	// without advancing CreatedAtUnix or extending ExpiresAtUnix.
	nowUnix := time.Now().UTC().Unix()
	siblingManifest := overlay.F32Manifest{
		F32ManifestPayload: overlay.F32ManifestPayload{
			SchemaVersion: overlay.F32ManifestSchemaVersion,
			Source:        overlay.SourceSignedLocalOverlay,
			KeyID:         "ops-mesh-1",
			CompatEnv:     startermemoria.DefaultCompatEnv(),
			Models: []overlay.F32ManifestEntry{
				{
					Name:    "difficulty_v1.f32",
					SHA256:  strings.Repeat("a", 64),
					Bytes:   4128,
					Version: "existing-v1",
				},
			},
			CreatedAtUnix: nowUnix - 1800,
			ExpiresAtUnix: nowUnix + 3600,
		},
	}
	if err := overlay.SignF32Manifest(&siblingManifest, priv, "ops-mesh-1"); err != nil {
		t.Fatalf("SignF32Manifest sibling: %v", err)
	}
	sibRaw, _ := siblingManifest.CanonicalBytes()
	if err := os.WriteFile(filepath.Join(rtDir, overlay.F32ManifestFileName), sibRaw, 0o600); err != nil {
		t.Fatalf("write sibling manifest: %v", err)
	}

	var outBuf bytes.Buffer
	if err := run([]string{"-bootstrap", "-seed", "77", "-epochs", "15", "-local-runtime", "-sign-key", keyPath}, &outBuf); err != nil {
		t.Fatalf("run -local-runtime -sign-key: %v", err)
	}
	var rep cliReport
	if err := json.Unmarshal(outBuf.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal cliReport: %v\n%s", err, outBuf.String())
	}
	if !rep.Signed || rep.KeyID != "ops-mesh-1" || rep.ManifestSHA256 == "" ||
		rep.ManifestPath != filepath.Join(rtDir, overlay.F32ManifestFileName) {
		t.Fatalf("unexpected signed cliReport: %+v", rep)
	}

	// Verify sibling entry is still present in manifest.json.
	savedRaw, err := os.ReadFile(rep.ManifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	savedMan, err := overlay.ParseStrictF32Manifest(savedRaw)
	if err != nil {
		t.Fatalf("ParseStrictF32Manifest: %v", err)
	}
	if _, ok := savedMan.Entry("difficulty_v1.f32"); !ok {
		t.Fatalf("expected existing difficulty_v1.f32 entry preserved: %+v", savedMan.Models)
	}
	if _, ok := savedMan.Entry(meshbalance.ModelFilename); !ok {
		t.Fatalf("expected %s entry in manifest: %+v", meshbalance.ModelFilename, savedMan.Models)
	}
	if savedMan.CreatedAtUnix != siblingManifest.CreatedAtUnix {
		t.Fatalf("merged manifest advanced sibling created_at_unix: got %d want %d", savedMan.CreatedAtUnix, siblingManifest.CreatedAtUnix)
	}
	if savedMan.ExpiresAtUnix != siblingManifest.ExpiresAtUnix {
		t.Fatalf("merged manifest extended sibling expires_at_unix: got %d want %d", savedMan.ExpiresAtUnix, siblingManifest.ExpiresAtUnix)
	}

	// Reload through shared overlay verifier with trusted key.
	st, err := meshbalance.Reload(overlay.WithTrustedKey("ops-mesh-1", pub))
	if err != nil || !st.UsingOverride || !st.Signed || st.SHA256 != rep.ModelSHA256 {
		t.Fatalf("meshbalance.Reload signed failed: st=%+v err=%v", st, err)
	}

	// Conflicting flags must be rejected.
	if err := run([]string{"-local-runtime", "-out", filepath.Join(dir, "x.f32")}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected error combining -local-runtime and -out")
	}
	if err := run([]string{"-sign-key", keyPath}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected error using -sign-key without -local-runtime")
	}
	if err := run([]string{"-local-runtime", "-key-id", "ops-1"}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected error using -key-id without -sign-key")
	}
}

func writeTestKeyFile(t *testing.T, dir, name, keyID string) (string, ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	keyPath := filepath.Join(dir, name)
	kf := keyFilePayload{
		SchemaVersion:     keyFileSchemaVersion,
		KeyID:             keyID,
		PublicKeyHex:      hex.EncodeToString(pub),
		PrivateKeySeedHex: hex.EncodeToString(priv.Seed()),
		CreatedAtUnix:     time.Now().UTC().Unix(),
	}
	kfRaw, err := json.MarshalIndent(kf, "", "  ")
	if err != nil {
		t.Fatalf("marshal keyfile: %v", err)
	}
	if err := os.WriteFile(keyPath, kfRaw, 0o600); err != nil {
		t.Fatalf("write keyfile: %v", err)
	}
	return keyPath, pub, priv
}

func assertFilesUnchangedNoTemp(t *testing.T, dir string, want map[string][]byte) {
	t.Helper()
	for name, wantBytes := range want {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("read %s after failed run: %v", name, err)
		}
		if !bytes.Equal(got, wantBytes) {
			t.Fatalf("file %s was modified on failure (got %d bytes, want %d bytes)", name, len(got), len(wantBytes))
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".meshbalance-") {
			t.Fatalf("leftover temp file in %s: %s", dir, e.Name())
		}
	}
}

func TestTrainMeshbalancePreflightRejectsMalformedManifestWithoutMutatingFiles(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		meshbalance.ResetActiveModel()
	})

	dir := t.TempDir()
	keyPath, _, priv := writeTestKeyFile(t, dir, "ops.key.json", "ops-mesh-1")

	badDigestMan := overlay.F32Manifest{
		F32ManifestPayload: overlay.F32ManifestPayload{
			SchemaVersion: overlay.F32ManifestSchemaVersion,
			Source:        overlay.SourceSignedLocalOverlay,
			KeyID:         "ops-mesh-1",
			CompatEnv:     startermemoria.DefaultCompatEnv(),
			Models: []overlay.F32ManifestEntry{
				{
					Name:    "difficulty_v1.f32",
					SHA256:  strings.Repeat("b", 64),
					Bytes:   4096,
					Version: "existing-v1",
				},
			},
			CreatedAtUnix: time.Now().UTC().Unix() - 60,
			ExpiresAtUnix: time.Now().UTC().Unix() + 3600,
		},
	}
	if err := overlay.SignF32Manifest(&badDigestMan, priv, "ops-mesh-1"); err != nil {
		t.Fatalf("SignF32Manifest: %v", err)
	}
	badDigestMan.PayloadSHA256 = strings.Repeat("0", 64)
	badDigestRaw, err := badDigestMan.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}

	cases := []struct {
		name        string
		manifestRaw []byte
		withSignKey bool
	}{
		{
			name:        "malformed_json_signed",
			manifestRaw: []byte(`{"schema_version": "nectere/f32-manifest/v1",`),
			withSignKey: true,
		},
		{
			name:        "malformed_json_unsigned",
			manifestRaw: []byte(`{"schema_version": "nectere/f32-manifest/v1",`),
			withSignKey: false,
		},
		{
			name:        "tampered_digest_signed",
			manifestRaw: badDigestRaw,
			withSignKey: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rtDir := filepath.Join(t.TempDir(), "models")
			if err := os.MkdirAll(rtDir, 0o700); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			sentinelF32 := []byte("sentinel-previous-f32-bytes")
			sentinelSHA := []byte("0000000000000000000000000000000000000000000000000000000000000000  " + meshbalance.ModelFilename + "\n")
			if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename), sentinelF32, 0o600); err != nil {
				t.Fatalf("write sentinel f32: %v", err)
			}
			if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename+".sha256"), sentinelSHA, 0o600); err != nil {
				t.Fatalf("write sentinel sha256: %v", err)
			}
			if err := os.WriteFile(filepath.Join(rtDir, overlay.F32ManifestFileName), tc.manifestRaw, 0o600); err != nil {
				t.Fatalf("write malformed manifest: %v", err)
			}

			args := []string{"-bootstrap", "-seed", "77", "-epochs", "10", "-local-runtime", "-runtime-dir", rtDir}
			if tc.withSignKey {
				args = append(args, "-sign-key", keyPath)
			}
			err := run(args, &bytes.Buffer{})
			if !errors.Is(err, overlay.ErrInvalidBundle) {
				t.Fatalf("expected ErrInvalidBundle for %s, got %v", tc.name, err)
			}
			assertFilesUnchangedNoTemp(t, rtDir, map[string][]byte{
				meshbalance.ModelFilename:             sentinelF32,
				meshbalance.ModelFilename + ".sha256": sentinelSHA,
				overlay.F32ManifestFileName:           tc.manifestRaw,
			})
		})
	}
}

func TestTrainMeshbalancePreflightRejectsExpiredAndUntrustedSiblingManifestWithoutMutatingFiles(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		meshbalance.ResetActiveModel()
	})

	dir := t.TempDir()
	keyPath, pub, priv := writeTestKeyFile(t, dir, "ops.key.json", "ops-mesh-1")
	_, _, otherPriv := writeTestKeyFile(t, dir, "other.key.json", "ops-other-2")

	nowUnix := time.Now().UTC().Unix()
	makeSiblingManifest := func(source, keyID string, signer ed25519.PrivateKey, env startermemoria.CompatEnv, createdAt, expiresAt int64, models []overlay.F32ManifestEntry) []byte {
		t.Helper()
		m := overlay.F32Manifest{
			F32ManifestPayload: overlay.F32ManifestPayload{
				SchemaVersion: overlay.F32ManifestSchemaVersion,
				Source:        source,
				KeyID:         keyID,
				CompatEnv:     env,
				Models:        models,
				CreatedAtUnix: createdAt,
				ExpiresAtUnix: expiresAt,
			},
		}
		if signer != nil {
			if err := overlay.SignF32Manifest(&m, signer, keyID); err != nil {
				t.Fatalf("SignF32Manifest: %v", err)
			}
		} else {
			if err := m.SetDigest(); err != nil {
				t.Fatalf("SetDigest: %v", err)
			}
		}
		raw, err := m.CanonicalBytes()
		if err != nil {
			t.Fatalf("CanonicalBytes: %v", err)
		}
		return raw
	}

	siblingModels := []overlay.F32ManifestEntry{
		{
			Name:    "difficulty_v1.f32",
			SHA256:  strings.Repeat("c", 64),
			Bytes:   4128,
			Version: "existing-v1",
		},
	}
	incompatEnv := startermemoria.DefaultCompatEnv()
	incompatEnv.ProtocolFamily = "incompatible-proto-v99"

	rejectCases := []struct {
		name        string
		manifestRaw []byte
		wantErr     error
	}{
		{
			name: "expired_sibling_manifest",
			manifestRaw: makeSiblingManifest(
				overlay.SourceSignedLocalOverlay,
				"ops-mesh-1",
				priv,
				startermemoria.DefaultCompatEnv(),
				nowUnix-7200,
				nowUnix-60,
				siblingModels,
			),
			wantErr: overlay.ErrExpiredBundle,
		},
		{
			name: "wrong_signer_key_same_key_id",
			manifestRaw: makeSiblingManifest(
				overlay.SourceSignedLocalOverlay,
				"ops-mesh-1",
				otherPriv,
				startermemoria.DefaultCompatEnv(),
				nowUnix-60,
				nowUnix+3600,
				siblingModels,
			),
			wantErr: overlay.ErrUntrustedBundle,
		},
		{
			name: "different_signer_key_id",
			manifestRaw: makeSiblingManifest(
				overlay.SourceSignedLocalOverlay,
				"ops-other-2",
				otherPriv,
				startermemoria.DefaultCompatEnv(),
				nowUnix-60,
				nowUnix+3600,
				siblingModels,
			),
			wantErr: overlay.ErrUntrustedBundle,
		},
		{
			name: "unsigned_pinned_sibling_manifest",
			manifestRaw: makeSiblingManifest(
				overlay.SourcePinnedLocalOverlay,
				"",
				nil,
				startermemoria.DefaultCompatEnv(),
				nowUnix-60,
				nowUnix+3600,
				siblingModels,
			),
			wantErr: overlay.ErrUntrustedBundle,
		},
		{
			name: "incompatible_env_sibling_manifest",
			manifestRaw: makeSiblingManifest(
				overlay.SourceSignedLocalOverlay,
				"ops-mesh-1",
				priv,
				incompatEnv,
				nowUnix-60,
				nowUnix+3600,
				siblingModels,
			),
			wantErr: overlay.ErrIncompatibleEnv,
		},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			rtDir := filepath.Join(t.TempDir(), "models")
			if err := os.MkdirAll(rtDir, 0o700); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			sentinelF32 := []byte("sentinel-previous-f32-bytes")
			sentinelSHA := []byte("1111111111111111111111111111111111111111111111111111111111111111  " + meshbalance.ModelFilename + "\n")
			if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename), sentinelF32, 0o600); err != nil {
				t.Fatalf("write sentinel f32: %v", err)
			}
			if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename+".sha256"), sentinelSHA, 0o600); err != nil {
				t.Fatalf("write sentinel sha256: %v", err)
			}
			if err := os.WriteFile(filepath.Join(rtDir, overlay.F32ManifestFileName), tc.manifestRaw, 0o600); err != nil {
				t.Fatalf("write manifest: %v", err)
			}

			err := run([]string{"-bootstrap", "-seed", "77", "-epochs", "10", "-local-runtime", "-runtime-dir", rtDir, "-sign-key", keyPath}, &bytes.Buffer{})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v for %s, got %v", tc.wantErr, tc.name, err)
			}
			assertFilesUnchangedNoTemp(t, rtDir, map[string][]byte{
				meshbalance.ModelFilename:             sentinelF32,
				meshbalance.ModelFilename + ".sha256": sentinelSHA,
				overlay.F32ManifestFileName:           tc.manifestRaw,
			})
		})
	}

	// Self-only expired manifest signed by the same key has no sibling entries to renew and may be cleanly replaced.
	t.Run("expired_self_only_manifest_replaced_cleanly", func(t *testing.T) {
		rtDir := filepath.Join(t.TempDir(), "models")
		if err := os.MkdirAll(rtDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		selfOnlyRaw := makeSiblingManifest(
			overlay.SourceSignedLocalOverlay,
			"ops-mesh-1",
			priv,
			startermemoria.DefaultCompatEnv(),
			nowUnix-7200,
			nowUnix-60,
			[]overlay.F32ManifestEntry{
				{
					Name:    meshbalance.ModelFilename,
					SHA256:  strings.Repeat("d", 64),
					Bytes:   4072,
					Version: "old-self-v1",
				},
			},
		)
		if err := os.WriteFile(filepath.Join(rtDir, overlay.F32ManifestFileName), selfOnlyRaw, 0o600); err != nil {
			t.Fatalf("write self-only manifest: %v", err)
		}
		t.Setenv(meshbalance.EnvModelDir, rtDir)
		t.Setenv(overlay.EnvModelPins, "")
		t.Setenv(overlay.EnvModelPinSHA256, "")
		var outBuf bytes.Buffer
		if err := run([]string{"-bootstrap", "-seed", "77", "-epochs", "10", "-local-runtime", "-runtime-dir", rtDir, "-sign-key", keyPath}, &outBuf); err != nil {
			t.Fatalf("expected self-only expired manifest replacement to succeed, got %v", err)
		}
		st, err := meshbalance.Reload(overlay.WithTrustedKey("ops-mesh-1", pub))
		if err != nil || !st.UsingOverride || !st.Signed {
			t.Fatalf("Reload after self-only replacement failed: st=%+v err=%v", st, err)
		}
	})
}

func assertDirExactFilesNoLeftovers(t *testing.T, dir string, want map[string][]byte) {
	t.Helper()
	assertFilesUnchangedNoTemp(t, dir, want)
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	if len(entries) != len(want) {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("unexpected directory contents in %s: got %v, want %d files", dir, names, len(want))
	}
}

func TestTrainMeshbalanceRollbackOnSecondRenameAndFinalVerifyFailures(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		meshbalance.ResetActiveModel()
	})

	dir := t.TempDir()
	keyPath, _, priv := writeTestKeyFile(t, dir, "ops.key.json", "ops-mesh-1")

	nowUnix := time.Now().UTC().Unix()
	validMan := overlay.F32Manifest{
		F32ManifestPayload: overlay.F32ManifestPayload{
			SchemaVersion: overlay.F32ManifestSchemaVersion,
			Source:        overlay.SourceSignedLocalOverlay,
			KeyID:         "ops-mesh-1",
			CompatEnv:     startermemoria.DefaultCompatEnv(),
			Models: []overlay.F32ManifestEntry{
				{
					Name:    "difficulty_v1.f32",
					SHA256:  strings.Repeat("e", 64),
					Bytes:   4128,
					Version: "existing-v1",
				},
			},
			CreatedAtUnix: nowUnix - 1800,
			ExpiresAtUnix: nowUnix + 3600,
		},
	}
	if err := overlay.SignF32Manifest(&validMan, priv, "ops-mesh-1"); err != nil {
		t.Fatalf("SignF32Manifest: %v", err)
	}
	validManRaw, err := validMan.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}

	sentinelF32 := []byte("original-runtime-f32-bytes")
	sentinelSHA := []byte("2222222222222222222222222222222222222222222222222222222222222222  " + meshbalance.ModelFilename + "\n")

	t.Run("second_rename_eio_restores_existing_files_signed", func(t *testing.T) {
		rtDir := filepath.Join(t.TempDir(), "models")
		if err := os.MkdirAll(rtDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		t.Setenv(meshbalance.EnvModelDir, rtDir)
		t.Setenv(overlay.EnvOverlayPath, "")
		t.Setenv(overlay.EnvModelPins, "")
		t.Setenv(overlay.EnvModelPinSHA256, "")

		if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename), sentinelF32, 0o600); err != nil {
			t.Fatalf("write sentinel f32: %v", err)
		}
		if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename+".sha256"), sentinelSHA, 0o600); err != nil {
			t.Fatalf("write sentinel sha256: %v", err)
		}
		if err := os.WriteFile(filepath.Join(rtDir, overlay.F32ManifestFileName), validManRaw, 0o600); err != nil {
			t.Fatalf("write sentinel manifest: %v", err)
		}

		forwardRenameCalls := 0
		restoreRenameCalls := 0
		verifyCalled := false
		hooks := publishHooks{
			renameFile: func(oldpath, newpath string) error {
				if strings.Contains(filepath.Base(oldpath), ".meshbalance-bak-") {
					restoreRenameCalls++
					return os.Rename(oldpath, newpath)
				}
				forwardRenameCalls++
				if forwardRenameCalls == 2 {
					return syscall.EIO
				}
				return os.Rename(oldpath, newpath)
			},
			verifyRuntimeDir: func(dir, modelName string, opts ...overlay.VerifyOption) ([]byte, overlay.F32LoadStatus, error) {
				verifyCalled = true
				return overlay.LoadF32ModelFromDir(dir, modelName, opts...)
			},
		}

		err := runWithHooks([]string{"-bootstrap", "-seed", "77", "-epochs", "10", "-local-runtime", "-runtime-dir", rtDir, "-sign-key", keyPath}, &bytes.Buffer{}, hooks)
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("expected syscall.EIO on second rename, got %v", err)
		}
		if forwardRenameCalls != 2 || restoreRenameCalls != 1 {
			t.Fatalf("expected 2 forward + 1 restore rename attempts, got forward=%d restore=%d", forwardRenameCalls, restoreRenameCalls)
		}
		if verifyCalled {
			t.Fatal("final verification should not run after failed rename")
		}
		assertDirExactFilesNoLeftovers(t, rtDir, map[string][]byte{
			meshbalance.ModelFilename:             sentinelF32,
			meshbalance.ModelFilename + ".sha256": sentinelSHA,
			overlay.F32ManifestFileName:           validManRaw,
		})
	})

	t.Run("second_rename_eio_restores_existing_files_unsigned", func(t *testing.T) {
		rtDir := filepath.Join(t.TempDir(), "models")
		if err := os.MkdirAll(rtDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		t.Setenv(meshbalance.EnvModelDir, rtDir)
		t.Setenv(overlay.EnvOverlayPath, "")

		if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename), sentinelF32, 0o600); err != nil {
			t.Fatalf("write sentinel f32: %v", err)
		}
		if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename+".sha256"), sentinelSHA, 0o600); err != nil {
			t.Fatalf("write sentinel sha256: %v", err)
		}

		renameCalls := 0
		hooks := publishHooks{
			renameFile: func(oldpath, newpath string) error {
				renameCalls++
				if renameCalls == 2 {
					return syscall.EIO
				}
				return os.Rename(oldpath, newpath)
			},
		}

		err := runWithHooks([]string{"-bootstrap", "-seed", "77", "-epochs", "10", "-local-runtime", "-runtime-dir", rtDir}, &bytes.Buffer{}, hooks)
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("expected syscall.EIO on second rename, got %v", err)
		}
		assertDirExactFilesNoLeftovers(t, rtDir, map[string][]byte{
			meshbalance.ModelFilename:             sentinelF32,
			meshbalance.ModelFilename + ".sha256": sentinelSHA,
		})
	})

	t.Run("second_rename_eio_removes_newly_created_files", func(t *testing.T) {
		rtDir := filepath.Join(t.TempDir(), "models")
		if err := os.MkdirAll(rtDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		t.Setenv(meshbalance.EnvModelDir, rtDir)
		t.Setenv(overlay.EnvOverlayPath, "")

		renameCalls := 0
		hooks := publishHooks{
			renameFile: func(oldpath, newpath string) error {
				renameCalls++
				if renameCalls == 2 {
					return syscall.EIO
				}
				return os.Rename(oldpath, newpath)
			},
		}

		err := runWithHooks([]string{"-bootstrap", "-seed", "77", "-epochs", "10", "-local-runtime", "-runtime-dir", rtDir, "-sign-key", keyPath}, &bytes.Buffer{}, hooks)
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("expected syscall.EIO on second rename, got %v", err)
		}
		assertDirExactFilesNoLeftovers(t, rtDir, map[string][]byte{})
	})

	t.Run("final_verify_failure_restores_existing_files", func(t *testing.T) {
		rtDir := filepath.Join(t.TempDir(), "models")
		if err := os.MkdirAll(rtDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		t.Setenv(meshbalance.EnvModelDir, rtDir)
		t.Setenv(overlay.EnvOverlayPath, "")
		t.Setenv(overlay.EnvModelPins, "")
		t.Setenv(overlay.EnvModelPinSHA256, "")

		if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename), sentinelF32, 0o600); err != nil {
			t.Fatalf("write sentinel f32: %v", err)
		}
		if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename+".sha256"), sentinelSHA, 0o600); err != nil {
			t.Fatalf("write sentinel sha256: %v", err)
		}
		if err := os.WriteFile(filepath.Join(rtDir, overlay.F32ManifestFileName), validManRaw, 0o600); err != nil {
			t.Fatalf("write sentinel manifest: %v", err)
		}

		sentinelVerifyErr := errors.New("injected final runtime verify failure")
		verifyCalls := 0
		hooks := publishHooks{
			verifyRuntimeDir: func(dir, modelName string, opts ...overlay.VerifyOption) ([]byte, overlay.F32LoadStatus, error) {
				verifyCalls++
				return nil, overlay.F32LoadStatus{}, sentinelVerifyErr
			},
		}

		err := runWithHooks([]string{"-bootstrap", "-seed", "77", "-epochs", "10", "-local-runtime", "-runtime-dir", rtDir, "-sign-key", keyPath}, &bytes.Buffer{}, hooks)
		if !errors.Is(err, sentinelVerifyErr) {
			t.Fatalf("expected injected final verify error, got %v", err)
		}
		if verifyCalls != 1 {
			t.Fatalf("expected 1 final verify attempt, got %d", verifyCalls)
		}
		assertDirExactFilesNoLeftovers(t, rtDir, map[string][]byte{
			meshbalance.ModelFilename:             sentinelF32,
			meshbalance.ModelFilename + ".sha256": sentinelSHA,
			overlay.F32ManifestFileName:           validManRaw,
		})
	})

	t.Run("final_verify_failure_removes_newly_created_files", func(t *testing.T) {
		rtDir := filepath.Join(t.TempDir(), "models")
		if err := os.MkdirAll(rtDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		t.Setenv(meshbalance.EnvModelDir, rtDir)
		t.Setenv(overlay.EnvOverlayPath, "")
		t.Setenv(overlay.EnvModelPins, "")
		t.Setenv(overlay.EnvModelPinSHA256, "")

		hooks := publishHooks{
			verifyRuntimeDir: func(dir, modelName string, opts ...overlay.VerifyOption) ([]byte, overlay.F32LoadStatus, error) {
				// Simulate silent fallback status without explicit error -> must still fail and roll back.
				return nil, overlay.F32LoadStatus{UsingOverride: false, Verified: true}, nil
			},
		}

		err := runWithHooks([]string{"-bootstrap", "-seed", "77", "-epochs", "10", "-local-runtime", "-runtime-dir", rtDir, "-sign-key", keyPath}, &bytes.Buffer{}, hooks)
		if err == nil || !strings.Contains(err.Error(), "self-verify runtime manifest mismatch") {
			t.Fatalf("expected self-verify mismatch error, got %v", err)
		}
		assertDirExactFilesNoLeftovers(t, rtDir, map[string][]byte{})
	})

	t.Run("restore_failure_preserves_backup_and_reports_recovery_path", func(t *testing.T) {
		rtDir := filepath.Join(t.TempDir(), "models")
		if err := os.MkdirAll(rtDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		t.Setenv(meshbalance.EnvModelDir, rtDir)
		t.Setenv(overlay.EnvOverlayPath, "")
		t.Setenv(overlay.EnvModelPins, "")
		t.Setenv(overlay.EnvModelPinSHA256, "")

		modelDst := filepath.Join(rtDir, meshbalance.ModelFilename)
		if err := os.WriteFile(modelDst, sentinelF32, 0o600); err != nil {
			t.Fatalf("write sentinel f32: %v", err)
		}
		if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename+".sha256"), sentinelSHA, 0o600); err != nil {
			t.Fatalf("write sentinel sha256: %v", err)
		}
		if err := os.WriteFile(filepath.Join(rtDir, overlay.F32ManifestFileName), validManRaw, 0o600); err != nil {
			t.Fatalf("write sentinel manifest: %v", err)
		}

		renameCalls := 0
		restoreErr := errors.New("injected restore rename failure")
		hooks := publishHooks{
			renameFile: func(oldpath, newpath string) error {
				renameCalls++
				if renameCalls == 2 {
					return syscall.EIO
				}
				if strings.Contains(filepath.Base(oldpath), ".meshbalance-bak-") && newpath == modelDst {
					return restoreErr
				}
				return os.Rename(oldpath, newpath)
			},
		}

		err := runWithHooks([]string{"-bootstrap", "-seed", "77", "-epochs", "10", "-local-runtime", "-runtime-dir", rtDir, "-sign-key", keyPath}, &bytes.Buffer{}, hooks)
		if !errors.Is(err, syscall.EIO) || !errors.Is(err, restoreErr) {
			t.Fatalf("expected joined syscall.EIO and restore error, got %v", err)
		}

		entries, readDirErr := os.ReadDir(rtDir)
		if readDirErr != nil {
			t.Fatalf("ReadDir: %v", readDirErr)
		}
		var preservedBaks []string
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".meshbalance-bak-") {
				preservedBaks = append(preservedBaks, filepath.Join(rtDir, e.Name()))
			} else if strings.HasPrefix(e.Name(), ".meshbalance-") {
				t.Fatalf("unexpected non-backup temp file left behind: %s", e.Name())
			}
		}
		if len(preservedBaks) != 1 {
			t.Fatalf("expected exactly 1 preserved backup file, got %v", preservedBaks)
		}
		bakBytes, readBakErr := os.ReadFile(preservedBaks[0])
		if readBakErr != nil {
			t.Fatalf("read preserved backup: %v", readBakErr)
		}
		if !bytes.Equal(bakBytes, sentinelF32) {
			t.Fatalf("preserved backup bytes altered: got %q want %q", bakBytes, sentinelF32)
		}
		if !strings.Contains(err.Error(), modelDst) || !strings.Contains(err.Error(), preservedBaks[0]) {
			t.Fatalf("error %q missing destination %q or preserved backup recovery path %q", err.Error(), modelDst, preservedBaks[0])
		}

		// Untouched second and third targets must remain identical to their originals.
		gotSHA, err := os.ReadFile(filepath.Join(rtDir, meshbalance.ModelFilename+".sha256"))
		if err != nil || !bytes.Equal(gotSHA, sentinelSHA) {
			t.Fatalf("sha256 sidecar modified or unreadable: err=%v", err)
		}
		gotMan, err := os.ReadFile(filepath.Join(rtDir, overlay.F32ManifestFileName))
		if err != nil || !bytes.Equal(gotMan, validManRaw) {
			t.Fatalf("manifest modified or unreadable: err=%v", err)
		}
	})

	t.Run("backup_write_failure_cleans_partial_backup_without_leaks", func(t *testing.T) {
		rtDir := filepath.Join(t.TempDir(), "models")
		if err := os.MkdirAll(rtDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		t.Setenv(meshbalance.EnvModelDir, rtDir)
		t.Setenv(overlay.EnvOverlayPath, "")
		t.Setenv(overlay.EnvModelPins, "")
		t.Setenv(overlay.EnvModelPinSHA256, "")

		if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename), sentinelF32, 0o600); err != nil {
			t.Fatalf("write sentinel f32: %v", err)
		}
		if err := os.WriteFile(filepath.Join(rtDir, meshbalance.ModelFilename+".sha256"), sentinelSHA, 0o600); err != nil {
			t.Fatalf("write sentinel sha256: %v", err)
		}
		if err := os.WriteFile(filepath.Join(rtDir, overlay.F32ManifestFileName), validManRaw, 0o600); err != nil {
			t.Fatalf("write sentinel manifest: %v", err)
		}

		copyCalls := 0
		hooks := publishHooks{
			copyBackup: func(dst io.Writer, src io.Reader) (int64, error) {
				copyCalls++
				if copyCalls == 2 {
					// Write partial bytes to the backup temp before failing so cleanup of partial file is exercised.
					n, _ := dst.Write([]byte("partial-backup-bytes"))
					return int64(n), syscall.EIO
				}
				return io.Copy(dst, src)
			},
		}

		err := runWithHooks([]string{"-bootstrap", "-seed", "77", "-epochs", "10", "-local-runtime", "-runtime-dir", rtDir, "-sign-key", keyPath}, &bytes.Buffer{}, hooks)
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("expected syscall.EIO on backup copy failure, got %v", err)
		}
		assertDirExactFilesNoLeftovers(t, rtDir, map[string][]byte{
			meshbalance.ModelFilename:             sentinelF32,
			meshbalance.ModelFilename + ".sha256": sentinelSHA,
			overlay.F32ManifestFileName:           validManRaw,
		})
	})
}

func TestNoUnsafeOrCgoImportsInTrainer(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") {
			continue
		}
		pf, err := parser.ParseFile(fset, e.Name(), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", e.Name(), err)
		}
		for _, imp := range pf.Imports {
			val := strings.Trim(imp.Path.Value, `"`)
			if val == "unsafe" || val == "C" {
				t.Fatalf("%s imports forbidden %q", e.Name(), val)
			}
		}
	}
}
