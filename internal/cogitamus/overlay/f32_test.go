package overlay

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

func sha256HexBytes(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func makeSignedF32Manifest(t *testing.T, priv ed25519.PrivateKey, keyID string, now int64, entries []F32ManifestEntry) []byte {
	t.Helper()
	m := F32Manifest{
		F32ManifestPayload: F32ManifestPayload{
			SchemaVersion: F32ManifestSchemaVersion,
			Source:        SourceSignedLocalOverlay,
			KeyID:         keyID,
			CompatEnv:     startermemoria.DefaultCompatEnv(),
			Models:        entries,
			CreatedAtUnix: now,
			ExpiresAtUnix: now + 3600,
		},
	}
	if err := SignF32Manifest(&m, priv, keyID); err != nil {
		t.Fatalf("SignF32Manifest: %v", err)
	}
	raw, err := m.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}
	return raw
}

func TestDefaultModelDirAndKillSwitch(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv(EnvModelDir, "")
	t.Setenv(EnvModelPinSHA256, "")

	want := filepath.Join(home, ".config", "nectere", "models")
	if got := DefaultModelDir(); got != want {
		t.Fatalf("DefaultModelDir = %q, want %q", got, want)
	}

	custom := filepath.Join(home, "custom-models")
	t.Setenv(EnvModelDir, custom)
	if got := DefaultModelDir(); got != custom {
		t.Fatalf("DefaultModelDir override = %q, want %q", got, custom)
	}

	t.Setenv(EnvModelDir, "Builtin")
	if !IsModelDirForcedBuiltin() {
		t.Fatal("expected IsModelDirForcedBuiltin() == true for Builtin")
	}
	if got := DefaultModelDir(); got != "" {
		t.Fatalf("DefaultModelDir builtin = %q, want empty", got)
	}
}

func TestLoadF32ModelSignedPinnedSymlinkAndFailures(t *testing.T) {
	defer SetActive(nil)
	t.Setenv(EnvOverlayPath, "")
	t.Setenv(EnvModelDir, "")
	t.Setenv(EnvModelPins, "")
	t.Setenv(EnvModelPinSHA256, "")
	t.Setenv(envCogitoTrustPubkey, "")
	t.Setenv(envCogitoTrustKeyID, "")
	t.Setenv(envCogitoOverlayPinSHA, "")

	pub, priv := generateTestKeypair(t)
	otherPub, otherPriv := generateTestKeypair(t)
	now := int64(1800000000)

	dir := t.TempDir()
	t.Setenv(EnvModelDir, dir)
	modelName := "difficulty_v1.f32"
	modelBytes := []byte("synthetic-test-f32-payload")
	modelSHA := sha256HexBytes(modelBytes)
	modelPath := filepath.Join(dir, modelName)

	// 1. Missing model falls back cleanly with nil error.
	got, st, err := LoadF32Model(modelName, WithTrustedKey("ops-1", pub), WithNowUnix(now))
	if err != nil || got != nil || st.UsingOverride || st.FallbackReason != "not_found" {
		t.Fatalf("missing model mismatch: got=%v st=%+v err=%v", got, st, err)
	}

	// 2. Raw unmanifested file without pin fails closed with ErrUntrustedBundle.
	if err := os.WriteFile(modelPath, modelBytes, 0o600); err != nil {
		t.Fatalf("write model: %v", err)
	}
	if _, st, err := LoadF32Model(modelName, WithTrustedKey("ops-1", pub), WithNowUnix(now)); !errors.Is(err, ErrUntrustedBundle) || st.UsingOverride {
		t.Fatalf("unmanifested unpinned file should fail closed: st=%+v err=%v", st, err)
	}

	// 3. Raw unmanifested file with matching explicit SHA-256 pin succeeds.
	got, st, err = LoadF32Model(modelName, WithPinnedDigest(modelSHA), WithNowUnix(now))
	if err != nil || string(got) != string(modelBytes) || !st.UsingOverride || st.Source != SourcePinnedLocalOverlay || st.Signed {
		t.Fatalf("pinned raw model failed: got=%q st=%+v err=%v", got, st, err)
	}

	// 4. Wrong SHA-256 pin fails closed.
	wrongSHA := sha256HexBytes([]byte("other"))
	if _, st, err := LoadF32Model(modelName, WithModelPin(modelName, wrongSHA), WithNowUnix(now)); !errors.Is(err, ErrUntrustedBundle) || st.UsingOverride {
		t.Fatalf("wrong pin should fail closed: st=%+v err=%v", st, err)
	}

	// 5. Signed manifest admits model under trusted key (and env trust anchor).
	manBytes := makeSignedF32Manifest(t, priv, "ops-1", now, []F32ManifestEntry{
		{Name: modelName, SHA256: modelSHA, Bytes: int64(len(modelBytes)), Version: "v1"},
	})
	manPath := filepath.Join(dir, F32ManifestFileName)
	if err := os.WriteFile(manPath, manBytes, 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	got, st, err = LoadF32Model(modelName, WithTrustedKey("ops-1", pub), WithNowUnix(now))
	if err != nil || string(got) != string(modelBytes) || !st.UsingOverride || !st.Signed || !st.Verified || st.KeyID != "ops-1" {
		t.Fatalf("signed manifest load failed: st=%+v err=%v", st, err)
	}

	// 6. Wrong trusted key rejects signed manifest.
	if _, st, err := LoadF32Model(modelName, WithTrustedKey("ops-1", otherPub), WithNowUnix(now)); !errors.Is(err, ErrUntrustedBundle) || st.UsingOverride {
		t.Fatalf("wrong trusted key should fail: st=%+v err=%v", st, err)
	}

	// 7. Spoofed signer claiming trusted key_id fails.
	badMan := makeSignedF32Manifest(t, otherPriv, "ops-1", now, []F32ManifestEntry{
		{Name: modelName, SHA256: modelSHA, Bytes: int64(len(modelBytes))},
	})
	if err := os.WriteFile(manPath, badMan, 0o600); err != nil {
		t.Fatalf("write spoofed manifest: %v", err)
	}
	if _, st, err := LoadF32Model(modelName, WithTrustedKey("ops-1", pub), WithNowUnix(now)); !errors.Is(err, ErrUntrustedBundle) || st.UsingOverride {
		t.Fatalf("spoofed signature should fail: st=%+v err=%v", st, err)
	}

	// Restore valid manifest.
	if err := os.WriteFile(manPath, manBytes, 0o600); err != nil {
		t.Fatalf("restore manifest: %v", err)
	}

	// 8. Expired manifest fails closed with ErrExpiredBundle.
	if _, st, err := LoadF32Model(modelName, WithTrustedKey("ops-1", pub), WithNowUnix(now+3600)); !errors.Is(err, ErrExpiredBundle) || st.UsingOverride {
		t.Fatalf("expired manifest should fail: st=%+v err=%v", st, err)
	}

	// 9. Corrupt .f32 bytes on disk fail digest check against manifest.
	if err := os.WriteFile(modelPath, []byte("tampered-weights"), 0o600); err != nil {
		t.Fatalf("write tampered model: %v", err)
	}
	if _, st, err := LoadF32Model(modelName, WithTrustedKey("ops-1", pub), WithNowUnix(now)); !errors.Is(err, ErrInvalidBundle) || st.FallbackReason != "digest_mismatch" {
		t.Fatalf("tampered model should return digest_mismatch: st=%+v err=%v", st, err)
	}
	if err := os.WriteFile(modelPath, modelBytes, 0o600); err != nil {
		t.Fatalf("restore model: %v", err)
	}

	// 10. Symlink model file rejected.
	symTarget := filepath.Join(t.TempDir(), "outside.f32")
	if err := os.WriteFile(symTarget, modelBytes, 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	_ = os.Remove(modelPath)
	if err := os.Symlink(symTarget, modelPath); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	if _, st, err := LoadF32Model(modelName, WithTrustedKey("ops-1", pub), WithNowUnix(now)); !errors.Is(err, ErrSymlinkRejected) || st.FallbackReason != "symlink_rejected" {
		t.Fatalf("symlink model should fail with ErrSymlinkRejected: st=%+v err=%v", st, err)
	}
	_ = os.Remove(modelPath)
	if err := os.WriteFile(modelPath, modelBytes, 0o600); err != nil {
		t.Fatalf("restore model: %v", err)
	}

	// 11. Symlinked model directory rejected.
	symDir := filepath.Join(t.TempDir(), "sym-models")
	if err := os.Symlink(dir, symDir); err != nil {
		t.Skipf("dir symlink unsupported: %v", err)
	}
	if _, st, err := LoadF32ModelFromDir(symDir, modelName, WithTrustedKey("ops-1", pub), WithNowUnix(now)); !errors.Is(err, ErrSymlinkRejected) || st.FallbackReason != "symlink_rejected" {
		t.Fatalf("symlink dir should fail with ErrSymlinkRejected: st=%+v err=%v", st, err)
	}

	// 12. Kill-switch NECTERE_MODEL_DIR=builtin overrides everything cleanly.
	t.Setenv(EnvModelDir, "builtin")
	got, st, err = LoadF32Model(modelName, WithTrustedKey("ops-1", pub), WithNowUnix(now))
	if err != nil || got != nil || st.UsingOverride || st.FallbackReason != "forced_builtin" {
		t.Fatalf("builtin kill-switch mismatch: got=%v st=%+v err=%v", got, st, err)
	}

	// 13. Path traversal in model filename rejected.
	t.Setenv(EnvModelDir, dir)
	if _, _, err := LoadF32Model("../escape.f32", WithTrustedKey("ops-1", pub), WithNowUnix(now)); !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("expected invalid model filename error, got %v", err)
	}

	// 14. Trailing garbage in manifest rejected.
	if err := os.WriteFile(manPath, append(append([]byte(nil), manBytes...), []byte("trailing")...), 0o600); err != nil {
		t.Fatalf("write trailing manifest: %v", err)
	}
	if _, st, err := LoadF32Model(modelName, WithTrustedKey("ops-1", pub), WithNowUnix(now)); !errors.Is(err, ErrInvalidBundle) || st.FallbackReason != "schema_mismatch" {
		t.Fatalf("trailing manifest should fail schema_mismatch: st=%+v err=%v", st, err)
	}
}

func TestWatchF32SIGHUPAndEnvPinsConcurrency(t *testing.T) {
	defer SetActive(nil)
	t.Setenv(EnvOverlayPath, "")
	t.Setenv(EnvModelDir, "")
	t.Setenv(EnvModelPins, "")

	dir := t.TempDir()
	t.Setenv(EnvModelDir, dir)
	modelName := "test_slot_v1.f32"
	v1 := []byte("weights-v1")
	v2 := []byte("weights-v2")
	if err := os.WriteFile(filepath.Join(dir, modelName), v1, 0o600); err != nil {
		t.Fatalf("write v1: %v", err)
	}
	t.Setenv(EnvModelPins, modelName+"="+sha256HexBytes(v1))

	var activeBytes atomic.Value
	activeBytes.Store(string(v1))

	RegisterF32Reloader("test_slot_v1_reloader", func(opts ...VerifyOption) (F32LoadStatus, error) {
		raw, st, err := LoadF32Model(modelName, opts...)
		if err == nil && st.UsingOverride {
			activeBytes.Store(string(raw))
		} else {
			activeBytes.Store("embedded")
		}
		return st, err
	})
	defer func() {
		f32ReloadMu.Lock()
		delete(f32Reloaders, "test_slot_v1_reloader")
		f32ReloadOrder = f32ReloadOrder[:0]
		for k := range f32Reloaders {
			f32ReloadOrder = append(f32ReloadOrder, k)
		}
		f32ReloadMu.Unlock()
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reloaded := make(chan []F32LoadStatus, 4)
	ch := make(chan os.Signal, 4)
	go watchF32SignalCh(ctx, ch, func(sts []F32LoadStatus, err error) {
		reloaded <- sts
	})

	ch <- syscall.SIGHUP
	select {
	case <-reloaded:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SIGHUP v1")
	}
	if activeBytes.Load().(string) != string(v1) {
		t.Fatalf("expected v1 active, got %q", activeBytes.Load())
	}

	// Swap weights and pin concurrently while readers execute.
	if err := os.WriteFile(filepath.Join(dir, modelName), v2, 0o600); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	t.Setenv(EnvModelPins, modelName+"="+sha256HexBytes(v2))

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = activeBytes.Load().(string)
			}
		}()
	}
	ch <- syscall.SIGHUP
	select {
	case <-reloaded:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SIGHUP v2")
	}
	wg.Wait()
	if activeBytes.Load().(string) != string(v2) {
		t.Fatalf("expected v2 active after SIGHUP, got %q", activeBytes.Load())
	}

	// Verify manifest JSON disallow unknown fields.
	if _, err := ParseStrictF32Manifest([]byte(`{"unknown":1}`)); !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("expected ErrInvalidBundle for unknown manifest field, got %v", err)
	}
	_ = json.Valid([]byte("{}"))
}
