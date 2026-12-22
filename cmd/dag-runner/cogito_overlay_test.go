package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func writeTestTaperFile(t *testing.T, path string, fn func(*taperpolicy.Params)) {
	t.Helper()
	var bundle taperpolicy.Bundle
	if err := json.Unmarshal(modeltaper.Builtin(), &bundle); err != nil {
		t.Fatalf("unmarshal builtin taper bundle: %v", err)
	}
	tp := bundle.Tapers["default"]
	fn(&tp.Params)
	bundle.Tapers["default"] = tp
	raw, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		t.Fatalf("marshal taper bundle: %v", err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("write taper file: %v", err)
	}
}

func writeSignedTestOverlayFile(t *testing.T, path, version, keyID string, priv ed25519.PrivateKey, bias float64) {
	t.Helper()
	rw := rework.DefaultModelV2()
	rw.CalibrationBias = bias
	now := time.Now().UTC().Unix()
	b := overlay.Bundle{
		Payload: overlay.Payload{
			SchemaVersion: overlay.SchemaVersion,
			BundleVersion: version,
			Source:        overlay.SourceSignedLocalOverlay,
			KeyID:         keyID,
			CompatEnv:     startermemoria.DefaultCompatEnv(),
			CreatedAtUnix: now,
			ExpiresAtUnix: now + 86400,
			ReworkV2:      &rw,
		},
	}
	if err := overlay.SignBundle(&b, priv, keyID); err != nil {
		t.Fatalf("overlay.SignBundle: %v", err)
	}
	raw, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		t.Fatalf("marshal overlay bundle: %v", err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("write overlay file: %v", err)
	}
}

func TestDagRunnerStartupAndSIGHUPReloadCogitoOverlay(t *testing.T) {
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

	dir := t.TempDir()
	taperPath := filepath.Join(dir, "model-taper.json")
	overlayPath := filepath.Join(dir, "cogito-overlay.json")
	t.Setenv("NECTERE_MODEL_TAPERS", taperPath)
	t.Setenv(overlay.EnvOverlayPath, overlayPath)

	pub1, priv1, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey 1: %v", err)
	}
	pub2, priv2, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey 2: %v", err)
	}

	writeTestTaperFile(t, taperPath, func(p *taperpolicy.Params) {
		p.ReworkV2Mode = taperpolicy.ModelModeActive
		p.CogitoTrustPubkeyHex = hex.EncodeToString(pub1)
		p.CogitoTrustKeyID = "key-1"
	})
	writeSignedTestOverlayFile(t, overlayPath, "overlay-v1", "key-1", priv1, 0.25)

	// Startup reload loads v1 with key-1.
	cat1, err := reloadCogitoRuntime("", "")
	if err != nil {
		t.Fatalf("startup reloadCogitoRuntime: %v", err)
	}
	st1 := cat1.Status()
	if !st1.UsingOverlay || !st1.Verified || st1.BundleVersion != "overlay-v1" || st1.KeyID != "key-1" {
		t.Fatalf("unexpected v1 overlay status: %+v", st1)
	}
	if decisions.CogitoReworkV2Mode() != taperpolicy.ModelModeActive {
		t.Fatalf("expected rework_v2_mode=active after startup reload, got %q", decisions.CogitoReworkV2Mode())
	}

	// Rotate trust anchor + mode in Fari bundle and swap signed overlay to v2 via SIGHUP.
	writeTestTaperFile(t, taperPath, func(p *taperpolicy.Params) {
		p.ReworkV2Mode = taperpolicy.ModelModeShadow
		p.CogitoTrustPubkeyHex = hex.EncodeToString(pub2)
		p.CogitoTrustKeyID = "key-2"
	})
	writeSignedTestOverlayFile(t, overlayPath, "overlay-v2", "key-2", priv2, 0.45)

	hupCh := make(chan os.Signal, 2)
	stopCh := make(chan struct{})
	reloaded := make(chan struct{}, 2)
	go runComlinkSIGHUPWatcher(hupCh, stopCh, func() swarm.FederationLifecycleStatus {
		return swarm.FederationLifecycleStatus{}
	}, func() {
		_, _ = reloadCogitoRuntime("", "")
		reloaded <- struct{}{}
	})
	defer close(stopCh)

	hupCh <- syscall.SIGHUP
	select {
	case <-reloaded:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for SIGHUP reload")
	}

	st2 := overlay.Active().Status()
	if !st2.UsingOverlay || !st2.Verified || st2.BundleVersion != "overlay-v2" || st2.KeyID != "key-2" {
		t.Fatalf("unexpected v2 overlay status after SIGHUP: %+v", st2)
	}
	if st2.BundleSHA256 == st1.BundleSHA256 {
		t.Fatalf("expected v2 digest != v1 digest")
	}
	if decisions.CogitoReworkV2Mode() != taperpolicy.ModelModeShadow {
		t.Fatalf("expected rework_v2_mode=shadow after SIGHUP, got %q", decisions.CogitoReworkV2Mode())
	}

	// Writing an overlay signed by revoked key-1 fails closed onto embedded builtin on SIGHUP.
	writeSignedTestOverlayFile(t, overlayPath, "overlay-revoked", "key-1", priv1, 0.65)
	hupCh <- syscall.SIGHUP
	select {
	case <-reloaded:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for revoked-key SIGHUP reload")
	}
	stRevoked := overlay.Active().Status()
	if stRevoked.UsingOverlay || stRevoked.FallbackReason == "" {
		t.Fatalf("expected fail-closed builtin fallback on revoked key, got %+v", stRevoked)
	}
	if strings.Contains(stRevoked.LastErrorRedacted, dir) {
		t.Fatalf("redacted error must not leak temp dir %q: %q", dir, stRevoked.LastErrorRedacted)
	}

	// Restore valid v2, verify loaded, then corrupt taper file and confirm fail-closed builtin.
	writeSignedTestOverlayFile(t, overlayPath, "overlay-v2", "key-2", priv2, 0.45)
	if catRestored, rErr := reloadCogitoRuntime("", ""); rErr != nil || !catRestored.Status().UsingOverlay {
		t.Fatalf("expected restored v2 overlay, got err=%v status=%+v", rErr, catRestored.Status())
	}
	if err := os.WriteFile(taperPath, []byte("{corrupt json"), 0o600); err != nil {
		t.Fatalf("corrupt taper file: %v", err)
	}
	catBroken, brokenErr := reloadCogitoRuntime("", "")
	if brokenErr == nil {
		t.Fatalf("expected error on corrupt taper file")
	}
	if catBroken.Status().UsingOverlay || overlay.Active().Status().UsingOverlay || catBroken.Status().FallbackReason != "forced_builtin" {
		t.Fatalf("corrupt taper reload must fail closed to builtin, got cat=%+v active=%+v", catBroken.Status(), overlay.Active().Status())
	}
}
