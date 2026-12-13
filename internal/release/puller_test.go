package release

import (
	"context"
	"crypto/ed25519"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPullerPollSkipsBadAndCurrentAndRejectsRollback(t *testing.T) {
	mirrorDir := t.TempDir()
	pub, priv, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}

	writeMirrorVersion := func(ver string, privKey ed25519.PrivateKey) Manifest {
		t.Helper()
		m, _, _, _ := buildSignedTestRelease(t, mirrorDir, ver, "stable", "https://releases.example.com")
		sig, err := SignManifestDetached(m, privKey)
		if err != nil {
			t.Fatalf("SignManifestDetached: %v", err)
		}
		sigHex, _ := EncodeSignatureHex(sig)
		rawJSON, _ := m.MarshalJSONIndent()
		chDir := filepath.Join(mirrorDir, "stable")
		_ = os.MkdirAll(chDir, 0o755)
		_ = os.WriteFile(filepath.Join(chDir, ManifestFilename), rawJSON, 0o644)
		_ = os.WriteFile(filepath.Join(chDir, ManifestSigFilename), []byte(sigHex), 0o644)
		return m
	}

	src, err := NewDirSource(DirSourceConfig{RootDir: mirrorDir})
	if err != nil {
		t.Fatalf("NewDirSource: %v", err)
	}

	releasesDir := filepath.Join(t.TempDir(), "releases")
	var staged []StagedRelease
	var stagedMu sync.Mutex

	puller, err := NewPuller(PullerConfig{
		Source:          src,
		TrustedKeys:     []ed25519.PublicKey{pub},
		Channel:         "stable",
		ReleasesDir:     releasesDir,
		CurrentVersion:  "v1.3.0",
		SupportedProtoV: 2,
		BadVersions:     map[string]string{"v1.3.1": "crash loop"},
		OnVersionStaged: func(_ context.Context, s StagedRelease) error {
			stagedMu.Lock()
			staged = append(staged, s)
			stagedMu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewPuller: %v", err)
	}

	if puller.cfg.PollInterval != 5*time.Minute {
		t.Fatalf("default PollInterval = %s, want 5m", puller.cfg.PollInterval)
	}
	// Verify jitter stays within +/- 10% of 5m.
	for i := 0; i < 40; i++ {
		d := puller.nextPollDelay()
		if d < 270*time.Second || d > 330*time.Second {
			t.Fatalf("jittered poll delay %s outside [4m30s, 5m30s]", d)
		}
	}

	ctx := context.Background()

	// 1. Current version v1.3.0 is skipped cleanly.
	writeMirrorVersion("v1.3.0", priv)
	if res, err := puller.PollOnce(ctx); err != nil || res != nil {
		t.Fatalf("expected current version skipped, got res=%v err=%v", res, err)
	}

	// 2. Bad version v1.3.1 is skipped cleanly.
	writeMirrorVersion("v1.3.1", priv)
	if res, err := puller.PollOnce(ctx); err != nil || res != nil {
		t.Fatalf("expected bad version skipped, got res=%v err=%v", res, err)
	}

	// 3. Downgrade v1.2.9 is rejected by monotonic anti-rollback guard.
	writeMirrorVersion("v1.2.9", priv)
	if _, err := puller.PollOnce(ctx); !errors.Is(err, ErrRollbackRejected) {
		t.Fatalf("expected ErrRollbackRejected for v1.2.9, got %v", err)
	}

	// 4. Untrusted signature is rejected fail-closed.
	_, roguePriv, _ := GenerateKeyPair()
	writeMirrorVersion("v1.3.2", roguePriv)
	if _, err := puller.PollOnce(ctx); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature for rogue key, got %v", err)
	}

	// 5. Valid upgrade v1.3.2 stages and fires OnVersionStaged once.
	writeMirrorVersion("v1.3.2", priv)
	res, err := puller.PollOnce(ctx)
	if err != nil || res == nil || res.Manifest.Version != "v1.3.2" {
		t.Fatalf("expected v1.3.2 staged, got res=%+v err=%v", res, err)
	}
	// Second poll returns NotModified and does not re-notify.
	if res2, err := puller.PollOnce(ctx); err != nil || res2 != nil {
		t.Fatalf("expected NotModified skip on repeat poll, got res=%v err=%v", res2, err)
	}
	stagedMu.Lock()
	stagedCount := len(staged)
	stagedMu.Unlock()
	if stagedCount != 1 {
		t.Fatalf("OnVersionStaged called %d times, want 1", stagedCount)
	}

	// 6. HighWater (v1.3.2) rejects intermediate replay v1.3.1-rc.1 even before Current advances,
	// and once Current advances to v1.3.2, replay of v1.3.0 is rejected.
	writeMirrorVersion("v1.3.1-rc.1", priv)
	if _, err := puller.PollOnce(ctx); !errors.Is(err, ErrRollbackRejected) {
		t.Fatalf("expected ErrRollbackRejected for replay v1.3.1-rc.1 below HighWater, got %v", err)
	}
	if err := puller.SetCurrentVersion("v1.3.2"); err != nil {
		t.Fatalf("SetCurrentVersion(v1.3.2): %v", err)
	}
	writeMirrorVersion("v1.3.0", priv)
	if _, err := puller.PollOnce(ctx); !errors.Is(err, ErrRollbackRejected) {
		t.Fatalf("expected ErrRollbackRejected for replay v1.3.0, got %v", err)
	}

	// 7. Marking v1.3.3 bad prevents staging.
	if err := puller.MarkBadVersion("v1.3.3", "canary regression"); err != nil {
		t.Fatalf("MarkBadVersion: %v", err)
	}
	writeMirrorVersion("v1.3.3", priv)
	if res3, err := puller.PollOnce(ctx); err != nil || res3 != nil {
		t.Fatalf("expected v1.3.3 skipped after MarkBadVersion, got res=%v err=%v", res3, err)
	}

	// Verify state.json supports array and supervisor BadVersionInfo object formats,
	// and Puller overlays <releasesDir>/state.json read-only without overwriting it.
	var bv BadVersionSet
	if err := bv.UnmarshalJSON([]byte(`["v1.4.0","v1.4.1"]`)); err != nil {
		t.Fatalf("BadVersionSet.UnmarshalJSON array: %v", err)
	}
	if bv["v1.4.0"] == "" || bv["v1.4.1"] == "" {
		t.Fatalf("unexpected BadVersionSet from array: %+v", bv)
	}

	supStateJSON := `{
  "current": "v1.3.2",
  "lkg": "v1.3.0",
  "probation": {"version": "v1.3.2", "previous_version": "v1.3.0", "started_at": "2026-12-12T22:00:00Z", "stable_at": "2026-12-12T22:00:30Z"},
  "bad_versions": {"v1.3.4": {"version": "v1.3.4", "reason": "health probe failed", "quarantined_at": "2026-12-12T22:01:00Z"}},
  "rollback_count": 1,
  "updated_at": "2026-12-12T22:01:00Z"
}`
	supStatePath := filepath.Join(releasesDir, StateFilename)
	if err := os.WriteFile(supStatePath, []byte(supStateJSON), 0o600); err != nil {
		t.Fatalf("write supervisor state.json: %v", err)
	}
	writeMirrorVersion("v1.3.4", priv)
	if res4, err := puller.PollOnce(ctx); err != nil || res4 != nil {
		t.Fatalf("expected v1.3.4 skipped via supervisor state.json bad_versions, got res=%v err=%v", res4, err)
	}
	afterRaw, err := os.ReadFile(supStatePath)
	if err != nil || string(afterRaw) != supStateJSON {
		t.Fatalf("Puller must never overwrite supervisor state.json (err=%v)", err)
	}
	mergedState, err := puller.State()
	if err != nil || mergedState.RollbackCount != 1 || mergedState.BadVersions["v1.3.4"] != "health probe failed" {
		t.Fatalf("unexpected merged state: %+v (err=%v)", mergedState, err)
	}
}

func TestPullerNotifyAnnouncementInstantWakeAndRace(t *testing.T) {
	dir := t.TempDir()
	pub, priv, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}

	var curMu sync.Mutex
	var curJSON []byte
	var curSig string
	var curETag string

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		curMu.Lock()
		mj, ms, et := curJSON, curSig, curETag
		curMu.Unlock()

		switch r.URL.Path {
		case "/stable/release-manifest.json":
			if r.Header.Get("If-None-Match") == et {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", et)
			_, _ = w.Write(mj)
		case "/stable/release-manifest.json.sig":
			_, _ = w.Write([]byte(ms))
		default:
			data, err := os.ReadFile(filepath.Join(dir, filepath.Base(r.URL.Path)))
			if err != nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write(data)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	setVersion := func(ver string) Manifest {
		m, _, _, _ := buildSignedTestRelease(t, dir, ver, "stable", srvURL)
		sig, err := SignManifestDetached(m, priv)
		if err != nil {
			t.Fatalf("SignManifestDetached: %v", err)
		}
		sh, _ := EncodeSignatureHex(sig)
		raw, _ := m.MarshalJSONIndent()
		curMu.Lock()
		curJSON = raw
		curSig = sh
		curETag = `"` + ver + `"`
		curMu.Unlock()
		return m
	}

	// Start server on v1.3.0 (current).
	setVersion("v1.3.0")

	src, err := NewHTTPSource(HTTPSourceConfig{BaseURL: srvURL})
	if err != nil {
		t.Fatalf("NewHTTPSource: %v", err)
	}

	stagedCh := make(chan StagedRelease, 4)
	var polls atomic.Int32
	puller, err := NewPuller(PullerConfig{
		Source:         src,
		TrustedKeys:    []ed25519.PublicKey{pub},
		Channel:        "stable",
		ReleasesDir:    filepath.Join(t.TempDir(), "releases"),
		CurrentVersion: "v1.3.0",
		PollInterval:   1 * time.Hour, // Long interval proves instant wake on announcement.
		DisableJitter:  true,
		OnVersionStaged: func(_ context.Context, s StagedRelease) error {
			polls.Add(1)
			stagedCh <- s
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewPuller: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- puller.Run(ctx)
	}()

	// Advance server to v1.4.0 and send forged announcement first -> must fail & not wake.
	m140 := setVersion("v1.4.0")
	ann140, err := NewReleaseAnnouncement(m140, srvURL+"/stable/release-manifest.json")
	if err != nil {
		t.Fatalf("NewReleaseAnnouncement: %v", err)
	}
	if err := puller.NotifyAnnouncement(ann140); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature for unsigned announcement, got %v", err)
	}

	// Send signed valid announcement -> wakes Run immediately!
	signedAnn, err := SignAnnouncement(ann140, priv)
	if err != nil {
		t.Fatalf("SignAnnouncement: %v", err)
	}
	if err := puller.NotifyAnnouncement(signedAnn); err != nil {
		t.Fatalf("NotifyAnnouncement: %v", err)
	}

	select {
	case got := <-stagedCh:
		if got.Manifest.Version != "v1.4.0" {
			t.Fatalf("staged version = %q, want v1.4.0", got.Manifest.Version)
		}
		if _, err := os.Stat(filepath.Join(got.VersionDir, "bin", "nectere-exec")); err != nil {
			t.Fatalf("missing staged binary: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for NotifyAnnouncement instant wake")
	}

	// Concurrent readers + wake checks under -race.
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = puller.State()
			_ = puller.Metrics()
			_ = puller.NotifyAnnouncement(signedAnn)
		}()
	}
	wg.Wait()

	cancel()
	select {
	case err := <-doneCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run exit err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Puller.Run did not exit on cancel")
	}
	_ = runtime.GOOS
}

func TestPullerTransientOnVersionStagedRetryDoesNotWedge(t *testing.T) {
	mirrorDir := t.TempDir()
	pub, priv, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}

	m, _, _, _ := buildSignedTestRelease(t, mirrorDir, "v1.3.2", "stable", "https://releases.example.com")
	sig, err := SignManifestDetached(m, priv)
	if err != nil {
		t.Fatalf("SignManifestDetached: %v", err)
	}
	sigHex, _ := EncodeSignatureHex(sig)
	rawJSON, _ := m.MarshalJSONIndent()
	chDir := filepath.Join(mirrorDir, "stable")
	if err := os.MkdirAll(chDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(chDir, ManifestFilename), rawJSON, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(chDir, ManifestSigFilename), []byte(sigHex), 0o644); err != nil {
		t.Fatalf("write sig: %v", err)
	}

	src, err := NewDirSource(DirSourceConfig{RootDir: mirrorDir})
	if err != nil {
		t.Fatalf("NewDirSource: %v", err)
	}

	errTransient := errors.New("rollout drain busy")
	var attempts atomic.Int32
	puller, err := NewPuller(PullerConfig{
		Source:         src,
		TrustedKeys:    []ed25519.PublicKey{pub},
		Channel:        "stable",
		ReleasesDir:    filepath.Join(t.TempDir(), "releases"),
		CurrentVersion: "v1.3.0",
		OnVersionStaged: func(_ context.Context, s StagedRelease) error {
			if attempts.Add(1) == 1 {
				return errTransient
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewPuller: %v", err)
	}

	ctx := context.Background()

	// 1. First PollOnce stages v1.3.2, fails transiently in OnVersionStaged,
	// and must keep HighWater at v1.3.0 so retries do not wedge with ErrRollbackRejected.
	staged1, err := puller.PollOnce(ctx)
	if !errors.Is(err, errTransient) || staged1 == nil || staged1.Manifest.Version != "v1.3.2" {
		t.Fatalf("expected transient callback error on staged v1.3.2, got staged=%+v err=%v", staged1, err)
	}
	stAfterFail, err := puller.State()
	if err != nil {
		t.Fatalf("State after transient error: %v", err)
	}
	if stAfterFail.Staged != "v1.3.2" || stAfterFail.HighWater != "v1.3.0" || stAfterFail.NotifiedVersion != "" {
		t.Fatalf("unexpected state after transient failure: %+v", stAfterFail)
	}

	// 2. NotifyAnnouncement on retry must pass anti-rollback guard and accept wake.
	ann, err := NewReleaseAnnouncement(m, "https://releases.example.com/stable/release-manifest.json")
	if err != nil {
		t.Fatalf("NewReleaseAnnouncement: %v", err)
	}
	signedAnn, err := SignAnnouncement(ann, priv)
	if err != nil {
		t.Fatalf("SignAnnouncement: %v", err)
	}
	if err := puller.NotifyAnnouncement(signedAnn); err != nil {
		t.Fatalf("NotifyAnnouncement retry failed: %v", err)
	}

	// 3. Retry PollOnce reuses staged v1.3.2 without re-extracting and invokes OnVersionStaged cleanly.
	staged2, err := puller.PollOnce(ctx)
	if err != nil || staged2 == nil || staged2.Manifest.Version != "v1.3.2" {
		t.Fatalf("expected retry PollOnce to succeed for v1.3.2, got staged=%+v err=%v", staged2, err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("OnVersionStaged attempts = %d, want 2", attempts.Load())
	}
	if mtr := puller.Metrics(); mtr.StagedCount != 1 {
		t.Fatalf("StagedCount = %d, want 1 (should reuse verified staged dir on retry)", mtr.StagedCount)
	}
	stAfterSuccess, err := puller.State()
	if err != nil {
		t.Fatalf("State after retry success: %v", err)
	}
	if stAfterSuccess.HighWater != "v1.3.2" || stAfterSuccess.NotifiedVersion != "v1.3.2" {
		t.Fatalf("unexpected state after retry success: %+v", stAfterSuccess)
	}

	// 4. Subsequent NotifyAnnouncement & un-cached PollOnce while awaiting activation must be idempotent no-ops.
	if err := puller.NotifyAnnouncement(signedAnn); err != nil {
		t.Fatalf("idempotent NotifyAnnouncement failed: %v", err)
	}
	_, _ = puller.store.Update(time.Now().UTC(), func(s *ReleaseState) error {
		s.LastETag = ""
		return nil
	})
	if res, err := puller.PollOnce(ctx); err != nil || res != nil {
		t.Fatalf("expected idempotent no-op PollOnce after notification, got res=%+v err=%v", res, err)
	}
}
