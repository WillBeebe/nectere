package overlay

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

func generateTestKeypair(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}
	return pub, priv
}

func makeTestStarterBundle(t *testing.T, priv ed25519.PrivateKey, keyID string, bias float64, createdAt int64) *startermemoria.StarterBundle {
	t.Helper()
	emb, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("load embedded starter bundle: %v", err)
	}
	raw, err := json.Marshal(emb)
	if err != nil {
		t.Fatalf("marshal embedded starter bundle: %v", err)
	}
	var sb startermemoria.StarterBundle
	if err := json.Unmarshal(raw, &sb); err != nil {
		t.Fatalf("unmarshal starter bundle: %v", err)
	}
	sb.BundleVersion = "starter-test-v1"
	sb.Source = startermemoria.SourceSignedLocal
	sb.CreatedAtUnix = createdAt
	sb.ExpiresAtUnix = createdAt + 3600
	// Shift rework prior strongly so downstream BlendPosterior visibly moves.
	for i := range sb.ReworkRisk {
		p := math.Min(0.92, math.Max(0.08, 0.50+bias))
		sb.ReworkRisk[i] = [2]float64{1.0 - p, p}
	}
	if priv != nil {
		if err := sb.Sign(priv, keyID); err != nil {
			t.Fatalf("sign starter bundle: %v", err)
		}
	} else {
		sb.Source = startermemoria.SourceVerifiedArtifact
		sb.SignerKeyID = ""
		sb.Signature = ""
		if err := sb.SetDigest(); err != nil {
			t.Fatalf("set starter bundle digest: %v", err)
		}
	}
	return &sb
}

func makeSignedTestBundle(t *testing.T, priv ed25519.PrivateKey, keyID string, now int64, deltaWeight float64) Bundle {
	t.Helper()
	rw := rework.DefaultModelV2()
	rw.CalibrationBias += deltaWeight
	rw.Weights[0] += deltaWeight

	pw := critic.DefaultPanelWeights()
	pw.Primary.CalibrationBias += deltaWeight

	sb := makeTestStarterBundle(t, priv, keyID, 0.30, now)
	b := Bundle{
		Payload: Payload{
			SchemaVersion:  SchemaVersion,
			BundleVersion:  "overlay-test-2026.12.22",
			Source:         SourceSignedLocalOverlay,
			KeyID:          keyID,
			CompatEnv:      startermemoria.DefaultCompatEnv(),
			StarterMemoria: sb,
			ReworkV2:       &rw,
			EvidenceCritic: &pw,
			CreatedAtUnix:  now,
			ExpiresAtUnix:  now + 3600,
		},
	}
	if err := SignBundle(&b, priv, keyID); err != nil {
		t.Fatalf("SignBundle: %v", err)
	}
	return b
}

func TestCogitoOverlayGateTable(t *testing.T) {
	cases := []struct {
		name    string
		in      EvalCogitoOverlayGateInput
		verdict string
		basis   string
	}{
		{
			name: "admit_all_checks_pass",
			in: EvalCogitoOverlayGateInput{
				FilePresent:  true,
				SchemaOk:     true,
				DigestOk:     true,
				ProvenanceOk: true,
				NotExpired:   true,
				EnvOk:        true,
				WeightsValid: true,
			},
			verdict: VerdictAdmit,
			basis:   "admitted",
		},
		{
			name:    "forced_builtin_wins_all",
			in:      EvalCogitoOverlayGateInput{ForcedBuiltin: true, FilePresent: true, SchemaOk: true, DigestOk: true, ProvenanceOk: true, NotExpired: true, EnvOk: true, WeightsValid: true},
			verdict: VerdictFallback,
			basis:   "forced_builtin",
		},
		{
			name:    "symlink_rejected",
			in:      EvalCogitoOverlayGateInput{FilePresent: true, IsSymlink: true},
			verdict: VerdictFallback,
			basis:   "symlink_rejected",
		},
		{
			name:    "not_found",
			in:      EvalCogitoOverlayGateInput{FilePresent: false},
			verdict: VerdictFallback,
			basis:   "not_found",
		},
		{
			name:    "schema_mismatch",
			in:      EvalCogitoOverlayGateInput{FilePresent: true},
			verdict: VerdictFallback,
			basis:   "schema_mismatch",
		},
		{
			name:    "digest_mismatch",
			in:      EvalCogitoOverlayGateInput{FilePresent: true, SchemaOk: true},
			verdict: VerdictFallback,
			basis:   "digest_mismatch",
		},
		{
			name:    "untrusted_provenance",
			in:      EvalCogitoOverlayGateInput{FilePresent: true, SchemaOk: true, DigestOk: true},
			verdict: VerdictFallback,
			basis:   "untrusted_provenance",
		},
		{
			name:    "expired",
			in:      EvalCogitoOverlayGateInput{FilePresent: true, SchemaOk: true, DigestOk: true, ProvenanceOk: true},
			verdict: VerdictFallback,
			basis:   "expired",
		},
		{
			name:    "env_mismatch",
			in:      EvalCogitoOverlayGateInput{FilePresent: true, SchemaOk: true, DigestOk: true, ProvenanceOk: true, NotExpired: true},
			verdict: VerdictFallback,
			basis:   "env_mismatch",
		},
		{
			name:    "invalid_weights",
			in:      EvalCogitoOverlayGateInput{FilePresent: true, SchemaOk: true, DigestOk: true, ProvenanceOk: true, NotExpired: true, EnvOk: true},
			verdict: VerdictFallback,
			basis:   "invalid_weights",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := EvalCogitoOverlayGate(tc.in)
			if err != nil {
				t.Fatalf("EvalCogitoOverlayGate: %v", err)
			}
			if got.Verdict != tc.verdict || got.Basis != tc.basis {
				t.Fatalf("got=(%s,%s), want=(%s,%s)", got.Verdict, got.Basis, tc.verdict, tc.basis)
			}
		})
	}
}

func TestDefaultPathResolution(t *testing.T) {
	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)
	t.Setenv(EnvOverlayPath, "")
	t.Setenv(EnvModelTapers, "")

	wantDefault := filepath.Join(homeDir, ".config", "nectere", "cogitos", "bundle.json")
	if got := DefaultPath(); got != wantDefault {
		t.Fatalf("default path=%q, want %q", got, wantDefault)
	}

	// Sibling of NECTERE_MODEL_TAPERS directory/file variants.
	tapersDir := filepath.Join(homeDir, "cfg", "tapers")
	t.Setenv(EnvModelTapers, filepath.Join(tapersDir, "bundle.json"))
	wantSibling := filepath.Join(homeDir, "cfg", "cogitos", "bundle.json")
	if got := DefaultPath(); got != wantSibling {
		t.Fatalf("sibling file path=%q, want %q", got, wantSibling)
	}

	t.Setenv(EnvModelTapers, tapersDir)
	if got := DefaultPath(); got != wantSibling {
		t.Fatalf("sibling dir path=%q, want %q", got, wantSibling)
	}

	t.Setenv(EnvModelTapers, filepath.Join(homeDir, "cfg", "model_tapers.json"))
	if got := DefaultPath(); got != wantSibling {
		t.Fatalf("sibling flat file path=%q, want %q", got, wantSibling)
	}

	// Explicit NECTERE_COGITO_OVERLAY directory appends bundle.json.
	customDir := t.TempDir()
	t.Setenv(EnvOverlayPath, customDir)
	if got := DefaultPath(); got != filepath.Join(customDir, "bundle.json") {
		t.Fatalf("overlay dir=%q, want bundle.json inside dir", got)
	}

	// Explicit file override.
	customFile := filepath.Join(customDir, "private.json")
	t.Setenv(EnvOverlayPath, customFile)
	if got := DefaultPath(); got != customFile {
		t.Fatalf("overlay file=%q, want %q", got, customFile)
	}

	// Forced builtin returns empty path and sets IsForcedBuiltin.
	t.Setenv(EnvOverlayPath, "Builtin")
	if IsForcedBuiltin() != true {
		t.Fatalf("expected IsForcedBuiltin() == true")
	}
	if got := DefaultPath(); got != "" {
		t.Fatalf("forced builtin DefaultPath=%q, want empty", got)
	}
}

func TestSignBundleAndParseAndVerifyFailClosed(t *testing.T) {
	pub, priv := generateTestKeypair(t)
	otherPub, otherPriv := generateTestKeypair(t)
	now := int64(1800000000)

	b := makeSignedTestBundle(t, priv, "ops-key-1", now, 0.35)
	raw, err := b.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}

	// Happy paths: WithTrustedKey, WithTrustedPublicKey, WithTrustedKeyHex.
	if _, err := ParseAndVerify(raw, WithTrustedKey("ops-key-1", pub), WithNowUnix(now)); err != nil {
		t.Fatalf("ParseAndVerify(WithTrustedKey): %v", err)
	}
	if _, err := ParseAndVerify(raw, WithTrustedPublicKey(pub), WithNowUnix(now)); err != nil {
		t.Fatalf("ParseAndVerify(WithTrustedPublicKey): %v", err)
	}
	if _, err := ParseAndVerify(raw, WithTrustedKeyHex("ops-key-1", hex.EncodeToString(pub)), WithNowUnix(now)); err != nil {
		t.Fatalf("ParseAndVerify(WithTrustedKeyHex): %v", err)
	}

	// Unsigned / no trust anchor must fail closed.
	if _, err := ParseAndVerify(raw, WithNowUnix(now)); !errors.Is(err, ErrUntrustedBundle) {
		t.Fatalf("missing trust anchor: err=%v, want %v", err, ErrUntrustedBundle)
	}

	// Wrong key must fail closed.
	if _, err := ParseAndVerify(raw, WithTrustedKey("ops-key-1", otherPub), WithNowUnix(now)); !errors.Is(err, ErrUntrustedBundle) {
		t.Fatalf("wrong key: err=%v, want %v", err, ErrUntrustedBundle)
	}

	// Signed by wrong private key claiming trusted key ID fails.
	badSigBundle := makeSignedTestBundle(t, otherPriv, "ops-key-1", now, 0.25)
	badSigRaw, _ := badSigBundle.CanonicalBytes()
	if _, err := ParseAndVerify(badSigRaw, WithTrustedKey("ops-key-1", pub), WithNowUnix(now)); !errors.Is(err, ErrUntrustedBundle) {
		t.Fatalf("spoofed key_id: err=%v, want %v", err, ErrUntrustedBundle)
	}

	// Unsigned pinned local overlay requires pin.
	unsigned := makeSignedTestBundle(t, priv, "ops-key-1", now, 0.25)
	unsigned.Source = SourcePinnedLocalOverlay
	unsigned.SignatureEd25519 = ""
	unsigned.KeyID = ""
	if err := unsigned.SetDigest(); err != nil {
		t.Fatalf("SetDigest: %v", err)
	}
	unsignedRaw, _ := unsigned.CanonicalBytes()
	if _, err := ParseAndVerify(unsignedRaw, WithNowUnix(now)); !errors.Is(err, ErrUntrustedBundle) {
		t.Fatalf("unpinned unsigned: err=%v, want %v", err, ErrUntrustedBundle)
	}
	if _, err := ParseAndVerify(unsignedRaw, WithPinnedDigest(unsigned.PayloadSHA256), WithNowUnix(now)); err != nil {
		t.Fatalf("pinned unsigned failed: %v", err)
	}

	// Reject forged embedded-pinned source externally.
	forgedSrc := b
	forgedSrc.Source = SourceEmbeddedPinned
	forgedRaw, _ := json.Marshal(forgedSrc)
	if _, err := ParseAndVerify(forgedRaw, WithTrustedKey("ops-key-1", pub), WithNowUnix(now)); !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("forged embedded-pinned source: err=%v, want %v", err, ErrInvalidBundle)
	}

	// Reject trailing bytes and extra JSON objects.
	if _, err := ParseAndVerify(append(append([]byte(nil), raw...), []byte(" garbage")...), WithTrustedKey("ops-key-1", pub), WithNowUnix(now)); !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("trailing garbage: err=%v, want %v", err, ErrInvalidBundle)
	}
	if _, err := ParseAndVerify(append(append([]byte(nil), raw...), []byte(`{"extra":1}`)...), WithTrustedKey("ops-key-1", pub), WithNowUnix(now)); !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("trailing JSON object: err=%v, want %v", err, ErrInvalidBundle)
	}

	// Reject unknown JSON field.
	var rawMap map[string]any
	if err := json.Unmarshal(raw, &rawMap); err != nil {
		t.Fatalf("unmarshal rawMap: %v", err)
	}
	rawMap["unexpected_field"] = true
	unknownRaw, _ := json.Marshal(rawMap)
	if _, err := ParseAndVerify(unknownRaw, WithTrustedKey("ops-key-1", pub), WithNowUnix(now)); !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("unknown JSON field: err=%v, want %v", err, ErrInvalidBundle)
	}

	// Reject digest mismatch.
	tampered := b
	tamperedRW := *b.ReworkV2
	tamperedRW.CalibrationBias += 0.1
	tampered.ReworkV2 = &tamperedRW
	tamperedRaw, _ := json.Marshal(tampered)
	if _, err := ParseAndVerify(tamperedRaw, WithTrustedKey("ops-key-1", pub), WithNowUnix(now)); !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("digest mismatch: err=%v, want %v", err, ErrInvalidBundle)
	}

	// Reject expired & MaxAge & far-future.
	if _, err := ParseAndVerify(raw, WithTrustedKey("ops-key-1", pub), WithNowUnix(now+3600)); !errors.Is(err, ErrExpiredBundle) {
		t.Fatalf("expired: err=%v, want %v", err, ErrExpiredBundle)
	}
	if _, err := ParseAndVerify(raw, WithTrustedKey("ops-key-1", pub), WithNowUnix(now+600), WithMaxAge(5*time.Minute)); !errors.Is(err, ErrExpiredBundle) {
		t.Fatalf("max age exceeded: err=%v, want %v", err, ErrExpiredBundle)
	}
	if _, err := ParseAndVerify(raw, WithTrustedKey("ops-key-1", pub), WithNowUnix(now-1000)); !errors.Is(err, ErrExpiredBundle) {
		t.Fatalf("future created_at: err=%v, want %v", err, ErrExpiredBundle)
	}

	// Reject env mismatch.
	wrongEnv := startermemoria.DefaultCompatEnv()
	wrongEnv.FeatureSpace = "mismatch-space"
	if _, err := ParseAndVerify(raw, WithTrustedKey("ops-key-1", pub), WithNowUnix(now), WithCompatEnv(wrongEnv)); !errors.Is(err, ErrIncompatibleEnv) {
		t.Fatalf("env mismatch: err=%v, want %v", err, ErrIncompatibleEnv)
	}

	// Reject out-of-bounds, NaN, and Inf weights cleanly.
	oobRW := rework.DefaultModelV2()
	oobRW.Weights[0] = 999.0
	oob := b
	oob.ReworkV2 = &oobRW
	if err := SignBundle(&oob, priv, "ops-key-1"); err == nil {
		t.Fatalf("expected SignBundle to reject out-of-bounds weight")
	}
	oobRW.Weights[0] = math.NaN()
	if err := rework.ValidateModelV2(oobRW); err == nil {
		t.Fatalf("expected ValidateModelV2 to reject NaN")
	}
	oobRW.Weights[0] = math.Inf(1)
	if err := rework.ValidateModelV2(oobRW); err == nil {
		t.Fatalf("expected ValidateModelV2 to reject +Inf")
	}
	oobCritic := critic.DefaultPanelWeights()
	oobCritic.Primary.Weights[0] = 250.0
	if err := critic.ValidatePanelWeights(oobCritic); err == nil {
		t.Fatalf("expected ValidatePanelWeights to reject out-of-bounds weight")
	}
	// Construct out-of-bounds JSON payload and verify ParseAndVerify and Reload
	// reach the Fari gate's "invalid_weights" basis (not "digest_mismatch").
	oobJSONBundle := Bundle{
		Payload: Payload{
			SchemaVersion:  SchemaVersion,
			BundleVersion:  "bad-weights",
			Source:         SourcePinnedLocalOverlay,
			CompatEnv:      startermemoria.DefaultCompatEnv(),
			ReworkV2:       &rework.ModelV2{SchemaVersion: rework.SchemaVersionV2, Temperature: 1, BaseRate: 0.3, ChecklistBPS: 4200, EffortBPS: 6800, Weights: rework.FeaturesV2{500}},
			CreatedAtUnix:  now,
			ExpiresAtUnix:  now + 60,
		},
	}
	oobPayloadRaw, _ := json.Marshal(oobJSONBundle.Payload)
	oobJSONBundle.PayloadSHA256 = sha256Hex(oobPayloadRaw)
	oobBytes, _ := json.Marshal(oobJSONBundle)
	if _, err := ParseAndVerify(oobBytes, WithPinnedDigest(oobJSONBundle.PayloadSHA256), WithNowUnix(now)); !errors.Is(err, ErrInvalidBundle) || !strings.Contains(err.Error(), "invalid_weights") {
		t.Fatalf("expected ParseAndVerify invalid_weights error, got %v", err)
	}
	oobDir := t.TempDir()
	oobPath := filepath.Join(oobDir, "bundle.json")
	if err := os.WriteFile(oobPath, oobBytes, 0o600); err != nil {
		t.Fatalf("write oobPath: %v", err)
	}
	defer SetActive(nil)
	oobCat, oobReloadErr := Reload(oobPath, WithPinnedDigest(oobJSONBundle.PayloadSHA256), WithNowUnix(now))
	if !errors.Is(oobReloadErr, ErrInvalidBundle) || !strings.Contains(oobReloadErr.Error(), "invalid_weights") {
		t.Fatalf("expected Reload invalid_weights error, got %v", oobReloadErr)
	}
	if oobCat.Status().UsingOverlay || oobCat.Status().FallbackReason != "invalid_weights" || oobCat.Status().LastErrorRedacted != "overlay fallback: invalid_weights" {
		t.Fatalf("expected Reload invalid_weights fallback status, got %+v", oobCat.Status())
	}

	// Signed external bundle with matching digest + valid Ed25519 signature but
	// out-of-bounds EvidenceCritic weights must also hit "invalid_weights".
	oobSigned := Bundle{
		Payload: Payload{
			SchemaVersion:  SchemaVersion,
			BundleVersion:  "signed-bad-critic",
			Source:         SourceSignedLocalOverlay,
			KeyID:          "ops-key-1",
			CompatEnv:      startermemoria.DefaultCompatEnv(),
			EvidenceCritic: &oobCritic,
			CreatedAtUnix:  now,
			ExpiresAtUnix:  now + 60,
		},
	}
	oobSignedDigest, err := oobSigned.ComputePayloadSHA256()
	if err != nil {
		t.Fatalf("ComputePayloadSHA256 on finite out-of-bounds payload: %v", err)
	}
	oobSigned.PayloadSHA256 = oobSignedDigest
	oobSigInput, err := oobSigned.SigningBytes()
	if err != nil {
		t.Fatalf("SigningBytes on finite out-of-bounds payload: %v", err)
	}
	oobSigned.SignatureEd25519 = base64.StdEncoding.EncodeToString(ed25519.Sign(priv, oobSigInput))
	oobSignedRaw, err := oobSigned.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes on finite out-of-bounds payload: %v", err)
	}
	oobSignedPath := filepath.Join(oobDir, "signed-oob.json")
	if err := os.WriteFile(oobSignedPath, oobSignedRaw, 0o600); err != nil {
		t.Fatalf("write oobSignedPath: %v", err)
	}
	oobSignedCat, oobSignedErr := Reload(oobSignedPath, WithTrustedKey("ops-key-1", pub), WithNowUnix(now))
	if !errors.Is(oobSignedErr, ErrInvalidBundle) || !strings.Contains(oobSignedErr.Error(), "invalid_weights") {
		t.Fatalf("expected signed out-of-bounds Reload invalid_weights error, got %v", oobSignedErr)
	}
	if oobSignedCat.Status().UsingOverlay || oobSignedCat.Status().FallbackReason != "invalid_weights" {
		t.Fatalf("expected signed out-of-bounds fallback invalid_weights, got %+v", oobSignedCat.Status())
	}

	// Reject forced builtin.
	if _, err := ParseAndVerify(raw, WithTrustedKey("ops-key-1", pub), WithNowUnix(now), WithForceBuiltin(true)); !errors.Is(err, ErrForcedBuiltin) {
		t.Fatalf("force builtin: err=%v, want %v", err, ErrForcedBuiltin)
	}
}

func TestReloadFailClosedSymlinkAndAtomicConcurrency(t *testing.T) {
	defer SetActive(nil)
	t.Setenv(EnvOverlayPath, "")
	t.Setenv(EnvModelTapers, "")

	pub, priv := generateTestKeypair(t)
	now := time.Now().Unix()
	dir := t.TempDir()
	missingPath := filepath.Join(dir, "missing", "bundle.json")

	// Missing optional file falls back cleanly to embedded public baselines with err==nil.
	cat, err := Reload(missingPath, WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil {
		t.Fatalf("missing Reload err=%v, want nil", err)
	}
	if cat.Status().UsingOverlay || cat.Status().FallbackReason != "not_found" {
		t.Fatalf("unexpected missing status: %+v", cat.Status())
	}

	// Write valid signed bundle and reload.
	b := makeSignedTestBundle(t, priv, "k1", now, 0.40)
	raw, err := b.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}
	realPath := filepath.Join(dir, "bundle.json")
	if err := os.WriteFile(realPath, raw, 0o600); err != nil {
		t.Fatalf("write realPath: %v", err)
	}
	cat, err = Reload(realPath, WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil {
		t.Fatalf("valid Reload: %v", err)
	}
	if !cat.Status().UsingOverlay || !cat.Status().Verified || !cat.Status().Signed {
		t.Fatalf("expected active overlay status, got %+v", cat.Status())
	}
	if Active().Status().BundleSHA256 != cat.Status().BundleSHA256 {
		t.Fatalf("Active() did not atomically swap")
	}

	// Symlink to valid file MUST be rejected and fall back to builtin.
	symPath := filepath.Join(dir, "sym-bundle.json")
	if err := os.Symlink(realPath, symPath); err != nil {
		t.Skipf("symlink creation unsupported: %v", err)
	}
	cat, err = Reload(symPath, WithTrustedKey("k1", pub), WithNowUnix(now))
	if !errors.Is(err, ErrSymlinkRejected) {
		t.Fatalf("symlink Reload: err=%v, want %v", err, ErrSymlinkRejected)
	}
	if cat.Status().UsingOverlay || cat.Status().FallbackReason != "symlink_rejected" {
		t.Fatalf("expected symlink fallback, got %+v", cat.Status())
	}
	if Active().Status().UsingOverlay {
		t.Fatalf("Active() stayed on overlay after symlink rejection")
	}

	// Reload valid again, then force builtin via env var.
	if _, err := Reload(realPath, WithTrustedKey("k1", pub), WithNowUnix(now)); err != nil {
		t.Fatalf("reload valid: %v", err)
	}
	t.Setenv(EnvOverlayPath, "builtin")
	cat, err = Reload(realPath, WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil {
		t.Fatalf("builtin Reload err=%v, want nil", err)
	}
	if cat.Status().UsingOverlay || cat.Status().FallbackReason != "forced_builtin" {
		t.Fatalf("expected forced_builtin fallback, got %+v", cat.Status())
	}
	t.Setenv(EnvOverlayPath, "")

	// Concurrency stress check across Active/SetActive/Reload under -race.
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				_ = Active().ReworkV2()
				_ = Active().EvidenceCritic()
				_ = Active().Status()
				if idx%2 == 0 {
					_, _ = Reload(realPath, WithTrustedKey("k1", pub), WithNowUnix(now))
				} else {
					SetActive(LoadOrFallback(missingPath))
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestApplyRollbackVerifyHistoryAndInterruptionRecovery(t *testing.T) {
	defer SetActive(nil)
	t.Setenv(EnvOverlayPath, "")

	pub, priv := generateTestKeypair(t)
	now := time.Now().Unix()
	dir := t.TempDir()
	overlayPath := filepath.Join(dir, "cogitos", "bundle.json")
	if err := os.MkdirAll(filepath.Dir(overlayPath), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	// Pre-place an unrecorded valid signed bundle on disk to verify lossless seeding.
	seedBundle := makeSignedTestBundle(t, priv, "k1", now, 0.11)
	seedRaw, _ := seedBundle.CanonicalBytes()
	if err := os.WriteFile(overlayPath, seedRaw, 0o600); err != nil {
		t.Fatalf("write seed: %v", err)
	}

	b1 := makeSignedTestBundle(t, priv, "k1", now, 0.22)
	b1.BundleVersion = "v1"
	if err := SignBundle(&b1, priv, "k1"); err != nil {
		t.Fatalf("sign b1: %v", err)
	}
	b2 := makeSignedTestBundle(t, priv, "k1", now, 0.55)
	b2.BundleVersion = "v2"
	if err := SignBundle(&b2, priv, "k1"); err != nil {
		t.Fatalf("sign b2: %v", err)
	}

	// Apply b1 -> seeds pre-existing bundle at seq=1 and applies b1 at seq=2.
	e1, c1, err := ApplyOverlay(overlayPath, b1, "tester", "promote v1", WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil {
		t.Fatalf("ApplyOverlay b1: %v", err)
	}
	if e1.Seq != 2 || e1.Kind != "apply" || c1.Status().BundleVersion != "v1" {
		t.Fatalf("unexpected apply1 result: entry=%+v status=%+v", e1, c1.Status())
	}

	// Apply b2 -> seq=3.
	e2, c2, err := ApplyOverlay(overlayPath, b2, "tester", "promote v2", WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil {
		t.Fatalf("ApplyOverlay b2: %v", err)
	}
	if e2.Seq != 3 || c2.Status().BundleVersion != "v2" {
		t.Fatalf("unexpected apply2 result: entry=%+v status=%+v", e2, c2.Status())
	}

	// Verify 0600 file permissions on bundle.json and overlay-history.jsonl.
	for _, p := range []string{overlayPath, filepath.Join(filepath.Dir(overlayPath), historyFileName)} {
		info, statErr := os.Stat(p)
		if statErr != nil {
			t.Fatalf("stat %s: %v", p, statErr)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 perm on %s, got %o", p, info.Mode().Perm())
		}
	}

	entries, err := VerifyHistory(overlayPath)
	if err != nil {
		t.Fatalf("VerifyHistory: %v", err)
	}
	if len(entries) != 3 || entries[0].Kind != "seed" || entries[1].Kind != "apply" || entries[2].Kind != "apply" {
		t.Fatalf("unexpected entries: %+v", entries)
	}

	// Interruption simulation 1: orphan pre-commit snapshot file must not break VerifyHistory.
	orphanSnap := filepath.Join(filepath.Dir(overlayPath), snapshotsDirName, "000099-orphan.json")
	if err := os.WriteFile(orphanSnap, []byte(`{"partial":true}`), 0o600); err != nil {
		t.Fatalf("write orphan: %v", err)
	}
	if _, err := VerifyHistory(overlayPath); err != nil {
		t.Fatalf("VerifyHistory failed on orphan snapshot: %v", err)
	}
	_ = os.Remove(orphanSnap)

	// Fail closed if RollbackOverlay called without trust anchor.
	if _, _, err := RollbackOverlay(overlayPath, 0, "tester", "untrusted"); !errors.Is(err, ErrUntrustedBundle) {
		t.Fatalf("expected ErrUntrustedBundle on rollback without trust anchor, got %v", err)
	}

	// Rollback to immediately preceding (seq=2 -> v1), recording seq=4.
	rb, cRB, err := RollbackOverlay(overlayPath, 0, "tester", "revert v2", WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil {
		t.Fatalf("RollbackOverlay(0): %v", err)
	}
	if rb.Seq != 4 || rb.Kind != "rollback" || rb.RollbackToSeq != 2 || cRB.Status().BundleVersion != "v1" {
		t.Fatalf("unexpected rollback: entry=%+v status=%+v", rb, cRB.Status())
	}

	// Rollback explicitly to seeded seq=1.
	rbSeed, cSeed, err := RollbackOverlay(overlayPath, 1, "tester", "revert seed", WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil {
		t.Fatalf("RollbackOverlay(1): %v", err)
	}
	if rbSeed.Seq != 5 || rbSeed.RollbackToSeq != 1 || cSeed.ReworkV2().CalibrationBias != seedBundle.ReworkV2.CalibrationBias {
		t.Fatalf("unexpected rollback to seed: entry=%+v", rbSeed)
	}

	// Interruption simulation 2: simulate crash between writing history and bundle.json
	// by verifying Reload still loads previous consistent file on disk while VerifyHistory stays valid.
	diskRaw, err := os.ReadFile(overlayPath)
	if err != nil || string(diskRaw) == "" {
		t.Fatalf("read disk bundle: %v", err)
	}
	reloaded, err := Reload(overlayPath, WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil || !reloaded.Status().UsingOverlay || reloaded.Status().HistoryEntries != 5 {
		t.Fatalf("Reload after rollback failed: err=%v status=%+v", err, reloaded.Status())
	}

	// Tamper snapshot file -> VerifyHistory detects tampering and refuses ApplyOverlay.
	snap0 := filepath.Join(filepath.Dir(overlayPath), snapshotsDirName, entries[0].SnapshotFile)
	if err := os.WriteFile(snap0, []byte(`{"tampered":true}`), 0o600); err != nil {
		t.Fatalf("tamper snapshot: %v", err)
	}
	if _, err := VerifyHistory(overlayPath); !errors.Is(err, ErrHistoryTampered) {
		t.Fatalf("expected ErrHistoryTampered, got %v", err)
	}
	if _, _, err := ApplyOverlay(overlayPath, b1, "tester", "blocked", WithTrustedKey("k1", pub), WithNowUnix(now)); !errors.Is(err, ErrHistoryTampered) {
		t.Fatalf("expected ApplyOverlay to refuse tampered ledger, got %v", err)
	}
}

func TestRollbackSingleEntryToBuiltinAndForcedBuiltinSkipsHistory(t *testing.T) {
	defer SetActive(nil)
	t.Setenv(EnvOverlayPath, "")

	pub, priv := generateTestKeypair(t)
	now := time.Now().Unix()
	dir := t.TempDir()
	freshPath := filepath.Join(dir, "cogitos", "bundle.json")

	b1 := makeSignedTestBundle(t, priv, "k1", now, 0.33)
	b1.BundleVersion = "single-v1"
	if err := SignBundle(&b1, priv, "k1"); err != nil {
		t.Fatalf("sign b1: %v", err)
	}

	// Single apply into fresh dir -> seq=1.
	e1, c1, err := ApplyOverlay(freshPath, b1, "tester", "initial", WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil {
		t.Fatalf("ApplyOverlay fresh: %v", err)
	}
	if e1.Seq != 1 || !c1.Status().UsingOverlay || c1.Status().HistoryEntries != 1 {
		t.Fatalf("unexpected initial apply: entry=%+v status=%+v", e1, c1.Status())
	}

	// Forced builtin Reload must skip reading disk history completely (HistoryEntries==0).
	forcedCat, err := Reload(freshPath, WithForceBuiltin(true))
	if err != nil {
		t.Fatalf("Reload WithForceBuiltin err=%v, want nil", err)
	}
	if forcedCat.Status().UsingOverlay || forcedCat.Status().FallbackReason != "forced_builtin" || forcedCat.Status().HistoryEntries != 0 {
		t.Fatalf("expected forced_builtin with HistoryEntries=0, got %+v", forcedCat.Status())
	}

	// RollbackOverlay(path, 0, ...) with only 1 entry rolls back cleanly to embedded builtin.
	rb, cBuiltin, err := RollbackOverlay(freshPath, 0, "tester", "revert first overlay", WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil {
		t.Fatalf("RollbackOverlay(0) on 1 entry: %v", err)
	}
	if rb.Seq != 2 || rb.Kind != "rollback" || rb.RollbackToSeq != 0 || rb.SnapshotFile != "" {
		t.Fatalf("unexpected builtin rollback entry: %+v", rb)
	}
	if cBuiltin.Status().UsingOverlay || cBuiltin.Status().Source != SourceEmbeddedPinned || cBuiltin.Status().HistoryEntries != 2 {
		t.Fatalf("unexpected builtin rollback status: %+v", cBuiltin.Status())
	}
	if Active().Status().UsingOverlay {
		t.Fatalf("Active() still using overlay after rollback to builtin")
	}
	if _, statErr := os.Lstat(freshPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected bundle.json removed after builtin rollback, statErr=%v", statErr)
	}

	// VerifyHistory validates both apply and builtin rollback marker.
	entries, err := VerifyHistory(freshPath)
	if err != nil || len(entries) != 2 {
		t.Fatalf("VerifyHistory after builtin rollback: len=%d err=%v", len(entries), err)
	}

	// Reload on removed bundle.json returns embedded baseline with verified HistoryEntries=2.
	reloaded, err := Reload(freshPath, WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil || reloaded.Status().UsingOverlay || reloaded.Status().FallbackReason != "not_found" || reloaded.Status().HistoryEntries != 2 {
		t.Fatalf("Reload after builtin rollback: err=%v status=%+v", err, reloaded.Status())
	}

	// Subsequent ApplyOverlay chains cleanly at seq=3, and explicit RollbackOverlay(targetSeq=2) restores builtin again at seq=4.
	e3, c3, err := ApplyOverlay(freshPath, b1, "tester", "reapply", WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil || e3.Seq != 3 || !c3.Status().UsingOverlay {
		t.Fatalf("reapply after builtin rollback: entry=%+v err=%v", e3, err)
	}
	e4, c4, err := RollbackOverlay(freshPath, 2, "tester", "rollback to builtin marker", WithTrustedKey("k1", pub), WithNowUnix(now))
	if err != nil || e4.Seq != 4 || e4.SnapshotFile != "" || c4.Status().UsingOverlay {
		t.Fatalf("explicit rollback to builtin marker: entry=%+v status=%+v err=%v", e4, c4.Status(), err)
	}

	// Tamper check: clearing SnapshotFile on an apply entry must still be rejected.
	histPath := filepath.Join(filepath.Dir(freshPath), historyFileName)
	tamperedEntries, err := VerifyHistory(freshPath)
	if err != nil || len(tamperedEntries) != 4 {
		t.Fatalf("VerifyHistory before tamper: len=%d err=%v", len(tamperedEntries), err)
	}
	tamperedEntries[0].SnapshotFile = ""
	tamperedEntries[0].EntrySHA256, _ = computeEntrySHA256(tamperedEntries[0])
	tamperedBytes, _ := serializeHistoryJSONL(tamperedEntries[:1])
	if err := os.WriteFile(histPath, tamperedBytes, 0o600); err != nil {
		t.Fatalf("write tampered history: %v", err)
	}
	if _, err := VerifyHistory(freshPath); !errors.Is(err, ErrHistoryTampered) {
		t.Fatalf("expected ErrHistoryTampered when apply entry omits snapshot_file, got %v", err)
	}
}

func TestRedactedStatusHasZeroPathsOrSecrets(t *testing.T) {
	defer SetActive(nil)
	t.Setenv(EnvOverlayPath, "")

	pub, priv := generateTestKeypair(t)
	now := time.Now().Unix()
	baseDir := t.TempDir()
	sentinelSegment := "sentinel-private-host-path-xyz"
	secretDir := filepath.Join(baseDir, sentinelSegment)
	if err := os.MkdirAll(secretDir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	secretPrivHex := hex.EncodeToString(priv)
	secretPubHex := hex.EncodeToString(pub)

	assertNoLeaks := func(label string, st Status) {
		raw, err := json.Marshal(st)
		if err != nil {
			t.Fatalf("%s marshal status: %v", label, err)
		}
		text := string(raw)
		for _, forbidden := range []string{baseDir, sentinelSegment, secretPrivHex, secretPubHex, "/", `\`} {
			if strings.Contains(text, forbidden) {
				t.Fatalf("%s leaked forbidden substring %q in status JSON: %s", label, forbidden, text)
			}
		}
	}

	// Admitted overlay status.
	b := makeSignedTestBundle(t, priv, "pub-key-id-only", now, 0.25)
	raw, _ := b.CanonicalBytes()
	goodPath := filepath.Join(secretDir, "bundle.json")
	if err := os.WriteFile(goodPath, raw, 0o600); err != nil {
		t.Fatalf("write goodPath: %v", err)
	}
	catGood, err := Reload(goodPath, WithTrustedKey("pub-key-id-only", pub), WithNowUnix(now))
	if err != nil {
		t.Fatalf("Reload good: %v", err)
	}
	assertNoLeaks("admitted", catGood.Status())

	// Rejected/error fallback status must still omit path and keys.
	badPath := filepath.Join(secretDir, "corrupt.json")
	if err := os.WriteFile(badPath, []byte("{bad-json"), 0o600); err != nil {
		t.Fatalf("write badPath: %v", err)
	}
	catBad, badErr := Reload(badPath, WithTrustedKey("pub-key-id-only", pub), WithNowUnix(now))
	if badErr == nil {
		t.Fatalf("expected error on corrupt JSON")
	}
	assertNoLeaks("corrupt_fallback", catBad.Status())
	if catBad.Status().LastErrorRedacted == "" || catBad.Status().FallbackReason != "schema_mismatch" {
		t.Fatalf("expected redacted fallback reason, got %+v", catBad.Status())
	}
}

func TestDisjointHooksReworkAndCritic(t *testing.T) {
	// Baseline embedded defaults must pass strict hook validators.
	baseRW := rework.DefaultModelV2()
	if err := rework.ValidateModelV2(baseRW); err != nil {
		t.Fatalf("ValidateModelV2(DefaultModelV2): %v", err)
	}
	trained, err := rework.TrainCanonicalModelV2()
	if err != nil {
		t.Fatalf("TrainCanonicalModelV2: %v", err)
	}
	if err := rework.ValidateModelV2(trained.Model); err != nil {
		t.Fatalf("ValidateModelV2(trained): %v", err)
	}

	baseCritic := critic.DefaultPanelWeights()
	if err := critic.ValidatePanelWeights(baseCritic); err != nil {
		t.Fatalf("ValidatePanelWeights(DefaultPanelWeights): %v", err)
	}

	// Sign an overlay with shifted rework + critic + starter weights and verify
	// runtime evaluation changes cleanly without mutating defaults.
	pub, priv := generateTestKeypair(t)
	now := time.Now().Unix()
	b := makeSignedTestBundle(t, priv, "hook-key", now, 1.25)
	cat, err := CatalogFromBundle(&b, TrustAnchor{
		TrustedKeys: map[string]ed25519.PublicKey{"hook-key": pub},
		Env:         startermemoria.DefaultCompatEnv(),
		NowUnix:     now,
	}, 0)
	if err != nil {
		t.Fatalf("CatalogFromBundle: %v", err)
	}

	feat := rework.TaskBriefFeatures{
		Purpose:        "refactor overlay subsystem across multiple files",
		CostTier:       "standard",
		ChecklistBPS:   4200,
		EffortBPS:      6800,
		OwnedPathCount: 3,
		DAGDepth:       2,
		CanRaiseEffort: true,
	}
	origFeat := feat
	baseRes := rework.PredictV2WithModel(rework.DefaultModelV2(), rework.VersionV2(), feat)
	cfg := startermemoria.DefaultBlendConfig()
	cfg.Trust = cat.StarterTrustAnchor()
	blendCheck := startermemoria.BlendPosterior(cat.StarterMemoria(), startermemoria.SpecialistReworkRisk, rework.StarterContext12(feat), []float64{2, 2}, startermemoria.DefaultCompatEnv(), now, cfg)
	if blendCheck.Abstained {
		t.Fatalf("unexpected BlendPosterior abstention: %+v", blendCheck)
	}
	injRes := rework.PredictV2WithModelAndStarter(
		cat.ReworkV2(),
		cat.Status().BundleVersion,
		feat,
		cat.StarterMemoria(),
		[]float64{2, 2},
		startermemoria.DefaultCompatEnv(),
		now,
		cfg,
	)
	if injRes.PriorAbstained || !injRes.PriorApplied {
		t.Fatalf("expected verified starter prior to apply cleanly, got %+v", injRes)
	}
	if injRes.RiskBPS == baseRes.RiskBPS {
		t.Fatalf("expected injected weights + starter prior to shift risk from %d, got %d", baseRes.RiskBPS, injRes.RiskBPS)
	}
	if feat.StarterPrior != origFeat.StarterPrior {
		t.Fatalf("PredictV2WithModelAndStarter mutated caller TaskBriefFeatures")
	}
	if rework.DefaultModelV2().CalibrationBias != baseRW.CalibrationBias {
		t.Fatalf("DefaultModelV2 mutated")
	}

	// Corrupt ModelV2 fails closed back to DefaultModelV2().
	corruptRW := rework.DefaultModelV2()
	corruptRW.Temperature = 0
	fallbackRes := rework.PredictV2WithModelAndStarter(
		corruptRW,
		"bad",
		feat,
		nil,
		nil,
		startermemoria.DefaultCompatEnv(),
		now,
		cfg,
	)
	if fallbackRes.RiskBPS != baseRes.RiskBPS {
		t.Fatalf("corrupt ModelV2 did not fail closed to baseline: got %d want %d", fallbackRes.RiskBPS, baseRes.RiskBPS)
	}

	// Untrusted StarterBundle fails closed on starter prior while keeping valid ModelV2 prediction.
	untrustedCfg := startermemoria.DefaultBlendConfig()
	untrustedStarter := makeTestStarterBundle(t, priv, "wrong-key", 0.30, now)
	untrustedRes := rework.PredictV2WithModelAndStarter(
		cat.ReworkV2(),
		cat.Status().BundleVersion,
		feat,
		untrustedStarter,
		nil,
		startermemoria.DefaultCompatEnv(),
		now,
		untrustedCfg,
	)
	if untrustedRes.PriorApplied {
		t.Fatalf("expected untrusted starter bundle not to apply prior: %+v", untrustedRes)
	}

	// Evidence Critic hook evaluates with injected weights without mutating DefaultPanel().
	injPanel, err := critic.NewPanelWithWeights(cat.EvidenceCritic(), cat.Status().BundleVersion, false)
	if err != nil {
		t.Fatalf("NewPanelWithWeights: %v", err)
	}
	sub := critic.SubmissionInput{
		TaskName:           "t2_test",
		Purpose:            "verify evidence critic overlay hook",
		AcceptanceCriteria: "1. go test passes cleanly. 2. docs updated.",
		ArtifactBody:       "## Summary\nTests pass locally.\n",
		ArtifactHeadings:   []string{"Summary"},
		CostTier:           "standard",
		Stage:              critic.StagePreSubmission,
		Outcome:            "completed",
	}
	baseCriticRes, err := critic.DefaultPanel().Evaluate(context.Background(), sub)
	if err != nil {
		t.Fatalf("DefaultPanel.Evaluate: %v", err)
	}
	injCriticRes, err := injPanel.Evaluate(context.Background(), sub)
	if err != nil {
		t.Fatalf("injPanel.Evaluate: %v", err)
	}
	if injCriticRes.CanAcceptTask || injCriticRes.CanReplaceWitness || injCriticRes.UsedLLM {
		t.Fatalf("authority invariant violated: %+v", injCriticRes)
	}
	if injCriticRes.LearnedRiskBPS == baseCriticRes.LearnedRiskBPS {
		t.Fatalf("expected injected critic weights to shift learned risk (%d vs %d)", injCriticRes.LearnedRiskBPS, baseCriticRes.LearnedRiskBPS)
	}
	if critic.DefaultPanelWeights().Primary.CalibrationBias != baseCritic.Primary.CalibrationBias {
		t.Fatalf("DefaultPanelWeights mutated")
	}

	// Empty modelVersion in both hooks must derive the injected weights' digest,
	// never the embedded baseline version.
	emptyVerRW := rework.PredictV2WithModelAndStarter(
		cat.ReworkV2(),
		"",
		feat,
		nil,
		nil,
		startermemoria.DefaultCompatEnv(),
		now,
		cfg,
	)
	wantRWDigest, err := rework.ModelV2Digest(cat.ReworkV2())
	if err != nil {
		t.Fatalf("ModelV2Digest: %v", err)
	}
	if emptyVerRW.ModelVersion != wantRWDigest || emptyVerRW.ModelVersion == rework.VersionV2() {
		t.Fatalf("empty modelVersion rework hook got %q, want %q (!=%q)", emptyVerRW.ModelVersion, wantRWDigest, rework.VersionV2())
	}

	emptyVerPanel, err := critic.NewPanelWithWeights(cat.EvidenceCritic(), "", false)
	if err != nil {
		t.Fatalf("NewPanelWithWeights(empty modelVersion): %v", err)
	}
	emptyVerCriticRes, err := emptyVerPanel.Evaluate(context.Background(), sub)
	if err != nil {
		t.Fatalf("emptyVerPanel.Evaluate: %v", err)
	}
	if emptyVerCriticRes.ModelVersion == "" || emptyVerCriticRes.ModelVersion == critic.Version() {
		t.Fatalf("empty modelVersion critic hook got %q, must differ from embedded %q", emptyVerCriticRes.ModelVersion, critic.Version())
	}
}

func TestPinEnforcementOnSignedAndSlugValidation(t *testing.T) {
	pub, priv := generateTestKeypair(t)
	now := int64(1800000000)

	b := makeSignedTestBundle(t, priv, "pin-key-1", now, 0.45)
	raw, err := b.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}
	fullSHA, err := b.CanonicalBundleSHA256()
	if err != nil {
		t.Fatalf("CanonicalBundleSHA256: %v", err)
	}

	// 1. Trusted key + matching payload_sha256 pin -> admitted.
	if _, err := ParseAndVerify(raw, WithTrustedPublicKey(pub), WithPinnedDigest(b.PayloadSHA256), WithNowUnix(now)); err != nil {
		t.Fatalf("trusted key + payload pin: %v", err)
	}

	// 2. Trusted key + matching canonical full-bundle pin -> admitted.
	if _, err := ParseAndVerify(raw, WithTrustedKey("pin-key-1", pub), WithPinnedDigest(fullSHA), WithNowUnix(now)); err != nil {
		t.Fatalf("trusted key + full pin: %v", err)
	}

	// 3. Trusted key + non-matching pin -> MUST reject as ErrUntrustedBundle.
	wrongPin := strings.Repeat("a", 64)
	if _, err := ParseAndVerify(raw, WithTrustedKey("pin-key-1", pub), WithPinnedDigest(wrongPin), WithNowUnix(now)); !errors.Is(err, ErrUntrustedBundle) {
		t.Fatalf("trusted key + wrong pin: got %v, want %v", err, ErrUntrustedBundle)
	}
	if _, err := ParseAndVerify(raw, WithTrustedPublicKey(pub), WithPinnedDigest(wrongPin), WithNowUnix(now)); !errors.Is(err, ErrUntrustedBundle) {
		t.Fatalf("trusted pubkey + wrong pin: got %v, want %v", err, ErrUntrustedBundle)
	}

	// 4. Signed bundle with ONLY its payload_sha256 pin -> admitted.
	if _, err := ParseAndVerify(raw, WithPinnedDigest(b.PayloadSHA256), WithNowUnix(now)); err != nil {
		t.Fatalf("signed bundle with payload pin only: %v", err)
	}

	// 5. Unsigned signed-local-overlay with matching payload pin -> MUST reject.
	unsignedSigned := b
	unsignedSigned.SignatureEd25519 = ""
	unsignedSignedRaw, _ := unsignedSigned.CanonicalBytes()
	if _, err := ParseAndVerify(unsignedSignedRaw, WithPinnedDigest(b.PayloadSHA256), WithNowUnix(now)); !errors.Is(err, ErrUntrustedBundle) {
		t.Fatalf("unsigned signed-local-overlay with payload pin: got %v, want %v", err, ErrUntrustedBundle)
	}

	// 6. Reject non-slug bundle_version / key_id containing paths or "..".
	badVer := b
	badVer.BundleVersion = "../escape/path"
	badVer.PayloadSHA256, _ = badVer.ComputePayloadSHA256()
	badVerRaw, _ := json.Marshal(badVer)
	if _, err := ParseAndVerify(badVerRaw, WithPinnedDigest(badVer.PayloadSHA256), WithNowUnix(now)); !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("expected non-slug bundle_version rejected, got %v", err)
	}

	badKey := b
	badKey.KeyID = "keys/../../secret"
	badKey.PayloadSHA256, _ = badKey.ComputePayloadSHA256()
	badKeyRaw, _ := json.Marshal(badKey)
	if _, err := ParseAndVerify(badKeyRaw, WithPinnedDigest(badKey.PayloadSHA256), WithNowUnix(now)); !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("expected non-slug key_id rejected, got %v", err)
	}
}

func TestRuntimeExpirySwapsActiveWithoutSecondReload(t *testing.T) {
	defer SetActive(nil)
	t.Setenv(EnvOverlayPath, "")
	t.Setenv(EnvModelTapers, "")

	var mockNow atomic.Int64
	t0 := int64(1800000000)
	mockNow.Store(t0)
	restoreClock := SetClock(mockNow.Load)
	defer restoreClock()

	pub, priv := generateTestKeypair(t)
	b := makeSignedTestBundle(t, priv, "exp-key-1", t0, 0.75)
	// Outer bundle expires at t0+7200; nested StarterMemoria expires earlier at t0+3600.
	b.ExpiresAtUnix = t0 + 7200
	b.StarterMemoria = makeTestStarterBundle(t, priv, "exp-key-1", 0.30, t0)
	b.StarterMemoria.ExpiresAtUnix = t0 + 3600
	if err := b.StarterMemoria.Sign(priv, "exp-key-1"); err != nil {
		t.Fatalf("Sign starter: %v", err)
	}
	if err := SignBundle(&b, priv, "exp-key-1"); err != nil {
		t.Fatalf("SignBundle: %v", err)
	}
	raw, err := b.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "bundle.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("write bundle: %v", err)
	}

	cat, err := Reload(path, WithTrustedKey("exp-key-1", pub))
	if err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if !cat.Status().UsingOverlay || cat.Status().ExpiresAtUnix != t0+3600 {
		t.Fatalf("expected active overlay expiring at %d (earlier nested starter expiry), got %+v", t0+3600, cat.Status())
	}
	if !Active().Status().UsingOverlay {
		t.Fatalf("expected Active().Status().UsingOverlay == true before expiry")
	}

	// Advance injectable clock to exact expiry without calling Reload again.
	mockNow.Store(t0 + 3600)

	// Concurrently read Active() under -race and verify every caller sees
	// embedded baselines with FallbackReason="expired".
	var wg sync.WaitGroup
	errs := make(chan string, 16)
	embStarter, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got := Active()
			st := got.Status()
			if st.UsingOverlay || st.FallbackReason != "expired" || st.LastErrorRedacted != "overlay fallback: expired" {
				errs <- "active catalog did not swap to expired fallback: " + st.FallbackReason
				return
			}
			if got.ReworkV2().CalibrationBias != rework.DefaultModelV2().CalibrationBias {
				errs <- "rework weights did not revert to DefaultModelV2"
				return
			}
			if got.EvidenceCritic().Primary.CalibrationBias != critic.DefaultPanelWeights().Primary.CalibrationBias {
				errs <- "critic weights did not revert to DefaultPanelWeights"
				return
			}
			if got.StarterMemoria().BundleSHA256 != embStarter.BundleSHA256 || got.StarterMemoria().Source != startermemoria.SourceEmbeddedPinned {
				errs <- "starter bundle did not revert to embedded baseline"
				return
			}
		}()
	}
	wg.Wait()
	close(errs)
	for msg := range errs {
		t.Fatal(msg)
	}
}
