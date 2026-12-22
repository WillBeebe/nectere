package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/release"
	"github.com/WillBeebe/nectere/v2/internal/supervisor"
)

func TestParseConfigDefaultsAndEnvPrecedence(t *testing.T) {
	t.Run("defaults_and_version", func(t *testing.T) {
		for _, envKey := range []string{
			"NECTERE_HOST",
			"PLUGIN_ROOT",
			"CURSOR_PLUGIN_ROOT",
			"NECTERE_DAG_RUNNER",
			"NECTERE_DATA_DIR",
			"NECTERE_RELEASES_DIR",
			"NECTERE_RELEASE_CHANNEL",
			"NECTERE_RELEASE_SOURCES",
			"NECTERE_RELEASE_ROOT_PUBS",
			"NECTERE_ROLLOUT_MODE",
			"NECTERE_DRAIN_TIMEOUT",
			"NECTERE_DRAIN_TIMEOUT_SEC",
			"NECTERE_SUP_STARTUP_TIMEOUT",
			"NECTERE_SUP_MIN_STABLE",
			"NECTERE_RELEASE_POLL_INTERVAL",
			"NECTERE_SUP_RESTART_WINDOW",
			"NECTERE_SUP_MAX_RESTARTS",
			supervisor.DefaultPortEnvVar,
			"NECTERE_HOST_LABEL",
			"NECTERE_HOST_ROLE",
			"NECTERE_RELEASE_CANARY",
		} {
			t.Setenv(envKey, "")
		}

		var out, errOut bytes.Buffer
		if code := run([]string{"--version"}, &out, &errOut); code != 0 || out.String() != "nectere-sup "+activeconv.BinaryVersion+"\n" {
			t.Fatalf("unexpected --version: code=%d out=%q err=%q", code, out.String(), errOut.String())
		}

		dataDir := filepath.Join(t.TempDir(), "data")
		cfg, showVer, showHelp, err := parseConfig([]string{"--data-dir", dataDir})
		if err != nil || showVer || showHelp {
			t.Fatalf("parseConfig failed: err=%v ver=%v help=%v", err, showVer, showHelp)
		}
		if cfg.RolloutMode != release.RolloutModeGracefulThenRequeue {
			t.Fatalf("RolloutMode = %q, want %q", cfg.RolloutMode, release.RolloutModeGracefulThenRequeue)
		}
		if cfg.DrainTimeout != 180*time.Second {
			t.Fatalf("DrainTimeout = %s, want 180s", cfg.DrainTimeout)
		}
		if cfg.StartupTimeout != 15*time.Second {
			t.Fatalf("StartupTimeout = %s, want 15s", cfg.StartupTimeout)
		}
		if cfg.MinStable != 30*time.Second {
			t.Fatalf("MinStable = %s, want 30s", cfg.MinStable)
		}
		if cfg.PollInterval != 5*time.Minute {
			t.Fatalf("PollInterval = %s, want 5m", cfg.PollInterval)
		}
		if cfg.MaxRestarts != 4 || cfg.RestartWindow != 120*time.Second {
			t.Fatalf("MaxRestarts/Window = %d/%s, want 4/120s", cfg.MaxRestarts, cfg.RestartWindow)
		}
		if cfg.Channel != "stable" || cfg.Host != "auto" {
			t.Fatalf("Channel/Host = %q/%q, want stable/auto", cfg.Channel, cfg.Host)
		}
		if cfg.ReleasesDir != filepath.Join(dataDir, "releases") {
			t.Fatalf("ReleasesDir = %q, want %q", cfg.ReleasesDir, filepath.Join(dataDir, "releases"))
		}
	})

	t.Run("env_vars_and_cli_overrides", func(t *testing.T) {
		tmp := t.TempDir()
		t.Setenv("NECTERE_HOST", "codex")
		t.Setenv("NECTERE_DATA_DIR", filepath.Join(tmp, "env-data"))
		t.Setenv("NECTERE_RELEASES_DIR", filepath.Join(tmp, "env-releases"))
		t.Setenv("NECTERE_RELEASE_CHANNEL", "canary")
		t.Setenv("NECTERE_RELEASE_SOURCES", "https://releases.example.com/a,file:///var/tmp/mirror")
		t.Setenv("NECTERE_RELEASE_ROOT_PUBS", strings.Repeat("a", 64))
		t.Setenv("NECTERE_ROLLOUT_MODE", "opportunistic_idle")
		t.Setenv("NECTERE_DRAIN_TIMEOUT_SEC", "90")
		t.Setenv("NECTERE_SUP_STARTUP_TIMEOUT", "22s")
		t.Setenv("NECTERE_SUP_MIN_STABLE", "45s")
		t.Setenv("NECTERE_RELEASE_POLL_INTERVAL", "2m")
		t.Setenv("NECTERE_SUP_MAX_RESTARTS", "7")
		t.Setenv("NECTERE_SUP_RESTART_WINDOW", "180s")
		t.Setenv("ANTIGRAVITY_SIDECAR_WEB_PORT", "43123")
		t.Setenv("NECTERE_HOST_LABEL", "node-alpha")
		t.Setenv("NECTERE_HOST_ROLE", "edge")
		t.Setenv("NECTERE_RELEASE_CANARY", "1")

		cfg, _, _, err := parseConfig(nil)
		if err != nil {
			t.Fatalf("parseConfig env: %v", err)
		}
		if cfg.Host != "codex" || cfg.Channel != "canary" || cfg.RolloutMode != "opportunistic_idle" {
			t.Fatalf("unexpected env parsed config: %+v", cfg)
		}
		if cfg.DrainTimeout != 90*time.Second || cfg.StartupTimeout != 22*time.Second || cfg.MinStable != 45*time.Second {
			t.Fatalf("unexpected env timeouts: drain=%s startup=%s stable=%s", cfg.DrainTimeout, cfg.StartupTimeout, cfg.MinStable)
		}
		if cfg.PollInterval != 2*time.Minute || cfg.MaxRestarts != 7 || cfg.RestartWindow != 180*time.Second {
			t.Fatalf("unexpected env poll/restart: poll=%s max=%d win=%s", cfg.PollInterval, cfg.MaxRestarts, cfg.RestartWindow)
		}
		if cfg.Port != 43123 || cfg.HostLabel != "node-alpha" || cfg.HostRole != "edge" || !cfg.CanaryTag {
			t.Fatalf("unexpected env port/host: port=%d label=%q role=%q canary=%v", cfg.Port, cfg.HostLabel, cfg.HostRole, cfg.CanaryTag)
		}
		if len(cfg.Sources) != 2 || len(cfg.RootPubSpecs) != 1 {
			t.Fatalf("unexpected env sources/pubs: %v / %v", cfg.Sources, cfg.RootPubSpecs)
		}

		// CLI flags override env vars.
		cliCfg, _, _, err := parseConfig([]string{
			"--rollout-mode", "fast_requeue",
			"--drain-timeout", "180s",
			"--port", "44556",
		})
		if err != nil {
			t.Fatalf("parseConfig override: %v", err)
		}
		if cliCfg.RolloutMode != "fast_requeue" || cliCfg.DrainTimeout != 180*time.Second || cliCfg.Port != 44556 {
			t.Fatalf("CLI override failed: %+v", cliCfg)
		}
	})

	t.Run("fail_closed_without_root_pub_and_bad_host", func(t *testing.T) {
		tmp := t.TempDir()
		if _, _, _, err := parseConfig([]string{"--host", "invalid-bogus", "--data-dir", filepath.Join(tmp, "data")}); err == nil {
			t.Fatal("expected parseConfig to reject unsupported --host")
		}
		_, err := NewFleetSupervisor(Config{
			DataDir: filepath.Join(tmp, "data"),
			Sources: []string{filepath.Join(tmp, "mirror")},
		})
		if err == nil {
			t.Fatal("expected NewFleetSupervisor to fail closed when Sources is set without RootPubSpecs")
		}
	})
}

func TestE2E_ProbationPromotion_PinnedPort_And_GracefulDrain(t *testing.T) {
	tmp := t.TempDir()
	pub, priv, err := release.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	pubHex, err := release.EncodePublicKeyHex(pub)
	if err != nil {
		t.Fatal(err)
	}

	mirrorDir := filepath.Join(tmp, "mirror")
	dataDir := filepath.Join(tmp, "data")
	eventsPath := filepath.Join(tmp, "child-events.jsonl")

	fallbackBin := buildHelperRunner(t, filepath.Join(tmp, "fallback", "dag-runner"), helperConfig{
		Version:    "fallback",
		Mode:       "healthy",
		EventsPath: eventsPath,
	})
	v100Bin := buildHelperRunner(t, filepath.Join(tmp, "build-v1.0.0", "dag-runner"), helperConfig{
		Version:           "v1.0.0",
		Mode:              "healthy",
		EventsPath:        eventsPath,
		InitialActiveTask: 1, // Forces graceful_then_requeue drain hook on upgrade to v1.2.0!
	})
	v120Bin := buildHelperRunner(t, filepath.Join(tmp, "build-v1.2.0", "dag-runner"), helperConfig{
		Version:    "v1.2.0",
		Mode:       "healthy",
		EventsPath: eventsPath,
	})

	sup, err := NewFleetSupervisor(Config{
		Host:            "antigravity",
		DataDir:         dataDir,
		FallbackRunner:  fallbackBin,
		Channel:         "stable",
		Sources:         []string{mirrorDir},
		RootPubSpecs:    []string{pubHex},
		RolloutMode:     release.RolloutModeGracefulThenRequeue,
		DrainTimeout:    10 * time.Second,
		StartupTimeout:  5 * time.Second,
		MinStable:       250 * time.Millisecond,
		PollInterval:    30 * time.Second,
		DisableJitter:   true,
		MaxRestarts:     4,
		RestartWindow:   30 * time.Second,
		HostLabel:       "test-node-1",
		HostRole:        "worker",
		AllowStandalone: true,
		HealthTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("NewFleetSupervisor: %v", err)
	}
	defer sup.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- sup.Run(ctx)
	}()

	// 1. Wait for fallback child to boot and publish runtime.json.
	fbEvent := waitForChildEvent(t, eventsPath, func(ev childEvent) bool {
		return ev.Event == "start" && ev.Version == "fallback"
	}, 8*time.Second)
	pinnedPort := fbEvent.Port
	if pinnedPort <= 0 || fbEvent.Supervised != "1" || fbEvent.BootGen != "1" || fbEvent.HeartbeatFD == "" {
		t.Fatalf("unexpected fallback child startup event: %+v", fbEvent)
	}
	waitHealthVersion(t, filepath.Join(dataDir, "runtime.json"), "fallback", 5*time.Second)

	// 2. Publish signed v1.0.0 -> trigger immediate pull -> verify pinned port + probation promotion.
	publishSignedMirrorRelease(t, mirrorDir, "v1.0.0", "stable", v100Bin, priv)
	sup.TriggerPull()

	v100Start := waitForChildEvent(t, eventsPath, func(ev childEvent) bool {
		return ev.Event == "start" && ev.Version == "v1.0.0"
	}, 8*time.Second)
	if v100Start.Port != pinnedPort {
		t.Fatalf("v1.0.0 port = %d, want pinned port %d", v100Start.Port, pinnedPort)
	}
	if v100Start.PrevToken == "" {
		t.Fatal("expected v1.0.0 to preserve PreviousToken from fallback runtime.json")
	}

	waitForCondition(t, 8*time.Second, "v1.0.0 promoted to LKG", func() bool {
		st := sup.RollbackManager().State()
		return st.Current == "v1.0.0" && st.LKG == "v1.0.0" && st.Probation == nil && st.RollbackCount == 0
	})

	// 3. Publish signed v1.2.0 while v1.0.0 has active_tasks=1 -> verify POST /api/daemon/drain + upgrade!
	publishSignedMirrorRelease(t, mirrorDir, "v1.2.0", "stable", v120Bin, priv)
	sup.TriggerPull()

	waitForChildEvent(t, eventsPath, func(ev childEvent) bool {
		return ev.Event == "drain" && ev.Version == "v1.0.0"
	}, 8*time.Second)

	v120Start := waitForChildEvent(t, eventsPath, func(ev childEvent) bool {
		return ev.Event == "start" && ev.Version == "v1.2.0"
	}, 8*time.Second)
	if v120Start.Port != pinnedPort {
		t.Fatalf("v1.2.0 port = %d, want pinned port %d", v120Start.Port, pinnedPort)
	}

	waitForCondition(t, 8*time.Second, "v1.2.0 promoted to LKG", func() bool {
		st := sup.RollbackManager().State()
		curLink, err1 := sup.RollbackManager().CurrentVersion()
		lkgLink, err2 := sup.RollbackManager().LKGVersion()
		return err1 == nil && err2 == nil && curLink == "v1.2.0" && lkgLink == "v1.2.0" && st.Probation == nil && st.RollbackCount == 0
	})

	if err := sup.RollbackManager().VerifyHygiene(); err != nil {
		t.Fatalf("VerifyHygiene failed: %v", err)
	}

	cancel()
	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("sup.Run returned error on clean shutdown: %v", err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for supervisor shutdown")
	}
}

func TestE2E_CrashLoop_And_HealthProbe_LKG_AutoRollback(t *testing.T) {
	tmp := t.TempDir()
	pub, priv, err := release.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	pubHex, err := release.EncodePublicKeyHex(pub)
	if err != nil {
		t.Fatal(err)
	}

	mirrorDir := filepath.Join(tmp, "mirror")
	dataDir := filepath.Join(tmp, "data")
	eventsPath := filepath.Join(tmp, "child-events.jsonl")

	v100Bin := buildHelperRunner(t, filepath.Join(tmp, "build-v1.0.0", "dag-runner"), helperConfig{
		Version:    "v1.0.0",
		Mode:       "healthy",
		EventsPath: eventsPath,
	})
	v110BadBin := buildHelperRunner(t, filepath.Join(tmp, "build-v1.1.0", "dag-runner"), helperConfig{
		Version:    "v1.1.0",
		Mode:       "crash_after_ready",
		EventsPath: eventsPath,
	})
	v120ProbeBadBin := buildHelperRunner(t, filepath.Join(tmp, "build-v1.2.0", "dag-runner"), helperConfig{
		Version:    "v1.2.0",
		Mode:       "fail_health_after_ready",
		EventsPath: eventsPath,
	})

	// Publish initial healthy v1.0.0 BEFORE booting so supervisor bootstraps v1.0.0 -> LKG.
	publishSignedMirrorRelease(t, mirrorDir, "v1.0.0", "stable", v100Bin, priv)

	sup, err := NewFleetSupervisor(Config{
		Host:            "antigravity",
		DataDir:         dataDir,
		Channel:         "stable",
		Sources:         []string{mirrorDir},
		RootPubSpecs:    []string{pubHex},
		RolloutMode:     release.RolloutModeFastRequeue,
		DrainTimeout:    5 * time.Second,
		StartupTimeout:  4 * time.Second,
		MinStable:       300 * time.Millisecond,
		PollInterval:    30 * time.Second,
		DisableJitter:   true,
		MaxRestarts:     2,
		RestartWindow:   30 * time.Second,
		HostLabel:       "rollback-node",
		HostRole:        "edge",
		AllowStandalone: true,
		HealthTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("NewFleetSupervisor: %v", err)
	}
	defer sup.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- sup.Run(ctx)
	}()

	v100Start := waitForChildEvent(t, eventsPath, func(ev childEvent) bool {
		return ev.Event == "start" && ev.Version == "v1.0.0"
	}, 8*time.Second)
	pinnedPort := v100Start.Port
	waitForCondition(t, 8*time.Second, "baseline v1.0.0 LKG", func() bool {
		st := sup.RollbackManager().State()
		return st.Current == "v1.0.0" && st.LKG == "v1.0.0" && st.Probation == nil
	})

	// 1. Publish crash-looping v1.1.0 -> must auto-rollback to v1.0.0 on pinned port!
	publishSignedMirrorRelease(t, mirrorDir, "v1.1.0", "stable", v110BadBin, priv)
	sup.TriggerPull()

	waitForCondition(t, 12*time.Second, "v1.1.0 quarantined and rolled back to v1.0.0", func() bool {
		st := sup.RollbackManager().State()
		_, bad := st.BadVersions["v1.1.0"]
		return bad && st.Current == "v1.0.0" && st.LKG == "v1.0.0" && st.RollbackCount == 1 && st.Probation == nil
	})

	// Ensure v1.0.0 is actually live and serving /api/health on the SAME pinned port.
	rtPort := waitHealthVersion(t, filepath.Join(dataDir, "runtime.json"), "v1.0.0", 8*time.Second)
	if rtPort != pinnedPort {
		t.Fatalf("restored v1.0.0 port = %d, want pinned port %d", rtPort, pinnedPort)
	}

	// Subsequent poll must skip quarantined v1.1.0 cleanly.
	if staged, perr := sup.Puller().PollOnce(ctx); perr != nil || staged != nil {
		t.Fatalf("expected PollOnce to skip quarantined v1.1.0, got staged=%+v err=%v", staged, perr)
	}

	// 2. Publish v1.2.0 that passes initial startup then fails /api/health -> auto-rollback to v1.0.0!
	publishSignedMirrorRelease(t, mirrorDir, "v1.2.0", "stable", v120ProbeBadBin, priv)
	sup.TriggerPull()

	waitForCondition(t, 12*time.Second, "v1.2.0 quarantined after health failure and rolled back to v1.0.0", func() bool {
		st := sup.RollbackManager().State()
		_, bad110 := st.BadVersions["v1.1.0"]
		_, bad120 := st.BadVersions["v1.2.0"]
		return bad110 && bad120 && st.Current == "v1.0.0" && st.LKG == "v1.0.0" && st.RollbackCount == 2 && st.Probation == nil
	})

	rtPort2 := waitHealthVersion(t, filepath.Join(dataDir, "runtime.json"), "v1.0.0", 8*time.Second)
	if rtPort2 != pinnedPort {
		t.Fatalf("restored v1.0.0 port after v1.2.0 rollback = %d, want %d", rtPort2, pinnedPort)
	}

	cancel()
	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("sup.Run returned error on shutdown: %v", err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for supervisor shutdown")
	}
}

func TestE2E_CompiledBinary_SIGHUP_SIGTERM_CleanStop_And_Daemon(t *testing.T) {
	tmp := t.TempDir()
	supBin := filepath.Join(tmp, "bin", "nectere-sup")
	if err := os.MkdirAll(filepath.Dir(supBin), 0o755); err != nil {
		t.Fatal(err)
	}
	buildCmd := exec.Command("go", "build", "-race", "-o", supBin, ".")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build nectere-sup: %v\n%s", err, string(out))
	}

	pub, priv, err := release.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	pubPath := filepath.Join(tmp, "root.pub")
	if err := release.SavePublicKey(pubPath, pub); err != nil {
		t.Fatal(err)
	}

	mirrorDir := filepath.Join(tmp, "mirror")
	dataDir := filepath.Join(tmp, "data")
	releasesDir := filepath.Join(dataDir, "releases")
	eventsPath := filepath.Join(tmp, "events.jsonl")

	fallbackBin := buildHelperRunner(t, filepath.Join(tmp, "fallback", "dag-runner"), helperConfig{
		Version:    "fallback",
		Mode:       "healthy",
		EventsPath: eventsPath,
	})
	v100Bin := buildHelperRunner(t, filepath.Join(tmp, "build-v1.0.0", "dag-runner"), helperConfig{
		Version:    "v1.0.0",
		Mode:       "healthy",
		EventsPath: eventsPath,
	})

	// 1. Run compiled nectere-sup in foreground mode.
	var supOut bytes.Buffer
	cmd := exec.Command(supBin,
		"--host", "antigravity",
		"--data-dir", dataDir,
		"--releases-dir", releasesDir,
		"--runner", fallbackBin,
		"--channel", "stable",
		"--source", mirrorDir,
		"--root-pub", "file:"+pubPath,
		"--rollout-mode", "graceful_then_requeue",
		"--drain-timeout", "10s",
		"--startup-timeout", "5s",
		"--min-stable", "250ms",
		"--poll-interval", "1h",
	)
	cmd.Stdout = &supOut
	cmd.Stderr = &supOut
	if err := cmd.Start(); err != nil {
		t.Fatalf("start nectere-sup: %v", err)
	}
	supDone := make(chan error, 1)
	go func() {
		supDone <- cmd.Wait()
	}()
	defer func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	}()

	fbEvent := waitForChildEvent(t, eventsPath, func(ev childEvent) bool {
		return ev.Event == "start" && ev.Version == "fallback"
	}, 8*time.Second)
	pinnedPort := fbEvent.Port

	// 2. Publish v1.0.0 and send SIGHUP to trigger immediate pull without stopping until swap.
	publishSignedMirrorRelease(t, mirrorDir, "v1.0.0", "stable", v100Bin, priv)
	if err := cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatalf("send SIGHUP: %v", err)
	}

	v100Start := waitForChildEvent(t, eventsPath, func(ev childEvent) bool {
		return ev.Event == "start" && ev.Version == "v1.0.0"
	}, 10*time.Second)
	if v100Start.Port != pinnedPort {
		t.Fatalf("upgraded v1.0.0 port = %d, want pinned %d", v100Start.Port, pinnedPort)
	}

	waitForCondition(t, 8*time.Second, "compiled binary promotes v1.0.0 to LKG", func() bool {
		raw, err := os.ReadFile(filepath.Join(releasesDir, "state.json"))
		if err != nil {
			return false
		}
		var st supervisor.ReleaseState
		return json.Unmarshal(raw, &st) == nil && st.Current == "v1.0.0" && st.LKG == "v1.0.0" && st.Probation == nil
	})

	// 3. Send SIGTERM -> graceful drain + clean exit 0 without respawn!
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	select {
	case werr := <-supDone:
		if werr != nil {
			t.Fatalf("nectere-sup exited with error on SIGTERM: %v\nlogs:\n%s", werr, supOut.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for nectere-sup SIGTERM exit\nlogs:\n%s", supOut.String())
	}

	waitForChildEvent(t, eventsPath, func(ev childEvent) bool {
		return ev.Event == "drain" && ev.Version == "v1.0.0"
	}, 3*time.Second)

	// Confirm child process is dead and was NOT respawned.
	time.Sleep(250 * time.Millisecond)
	if err := syscall.Kill(v100Start.PID, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("expected child pid %d dead after supervisor SIGTERM, got err=%v", v100Start.PID, err)
	}
	allEvents := readChildEvents(t, eventsPath)
	startCount := 0
	for _, ev := range allEvents {
		if ev.Event == "start" {
			startCount++
		}
	}
	if startCount != 2 {
		t.Fatalf("expected exactly 2 child starts (fallback + v1.0.0), got %d (respawn leak?)", startCount)
	}

	// Verify runtime.json preserved and PGID store clean.
	if _, err := os.Stat(filepath.Join(dataDir, "runtime.json")); err != nil {
		t.Fatalf("expected runtime.json preserved after stop: %v", err)
	}
	pgStore, err := supervisor.OpenPGIDStore(filepath.Join(dataDir, "child_procs.db"))
	if err != nil {
		t.Fatalf("OpenPGIDStore: %v", err)
	}
	recs, err := pgStore.List(context.Background())
	_ = pgStore.Close()
	if err != nil || len(recs) != 0 {
		t.Fatalf("expected 0 remaining child_procs rows, got %+v (err=%v)", recs, err)
	}

	// 4. Test --daemon (Setsid detach) mode with compiled binary when a staged
	// release (with current/lkg symlinks) ALREADY exists under <data-dir>/releases.
	daemonDataDir := filepath.Join(tmp, "daemon-data")
	daemonReleasesDir := filepath.Join(daemonDataDir, "releases")
	daemonEvents := filepath.Join(tmp, "daemon-events.jsonl")
	daemonFallbackRunner := buildHelperRunner(t, filepath.Join(tmp, "daemon-runner-fb", "dag-runner"), helperConfig{
		Version:    "daemon-fb",
		Mode:       "healthy",
		EventsPath: daemonEvents,
	})
	daemonStagedRunner := buildHelperRunner(t, filepath.Join(tmp, "daemon-runner-staged", "dag-runner"), helperConfig{
		Version:    "v1.0.0-daemon",
		Mode:       "healthy",
		EventsPath: daemonEvents,
	})
	stagedBytes, err := os.ReadFile(daemonStagedRunner)
	if err != nil {
		t.Fatal(err)
	}
	rmPre, err := supervisor.NewRollbackManager(supervisor.RollbackConfig{
		ReleasesDir: daemonReleasesDir,
		DataDir:     daemonDataDir,
	})
	if err != nil {
		t.Fatalf("NewRollbackManager pre-stage: %v", err)
	}
	if _, err := rmPre.StageVersion("v1.0.0-daemon", func(stageDir string) error {
		binDir := filepath.Join(stageDir, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(binDir, "dag-runner"), stagedBytes, 0o555)
	}); err != nil {
		t.Fatalf("StageVersion v1.0.0-daemon: %v", err)
	}
	if err := rmPre.Activate("v1.0.0-daemon", 200*time.Millisecond); err != nil {
		t.Fatalf("Activate v1.0.0-daemon: %v", err)
	}
	if err := rmPre.PromoteCurrent("v1.0.0-daemon"); err != nil {
		t.Fatalf("PromoteCurrent v1.0.0-daemon: %v", err)
	}

	dCmd := exec.Command(supBin,
		"--daemon",
		"--data-dir", daemonDataDir,
		"--runner", daemonFallbackRunner,
		"--startup-timeout", "5s",
	)
	dOut, err := dCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("nectere-sup --daemon failed with existing staged release: %v\n%s", err, string(dOut))
	}
	var supDaemonPID int
	if idx := strings.Index(string(dOut), "pid="); idx >= 0 {
		rest := string(dOut)[idx+len("pid="):]
		if comma := strings.IndexByte(rest, ','); comma > 0 {
			supDaemonPID, _ = strconv.Atoi(strings.TrimSpace(rest[:comma]))
		}
	}
	if supDaemonPID <= 0 {
		t.Fatalf("failed to parse detached pid from %q", string(dOut))
	}
	defer func() {
		_ = syscall.Kill(supDaemonPID, syscall.SIGTERM)
	}()

	dEv := waitForChildEvent(t, daemonEvents, func(ev childEvent) bool {
		return ev.Event == "start" && ev.Version == "v1.0.0-daemon"
	}, 8*time.Second)
	if dEv.SupPID != strconv.Itoa(supDaemonPID) {
		t.Fatalf("child SupPID=%q, want %d", dEv.SupPID, supDaemonPID)
	}

	if err := syscall.Kill(supDaemonPID, syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM detached nectere-sup %d: %v", supDaemonPID, err)
	}
	waitForCondition(t, 8*time.Second, "detached nectere-sup and child exit cleanly", func() bool {
		errSup := syscall.Kill(supDaemonPID, 0)
		errChild := syscall.Kill(dEv.PID, 0)
		return errors.Is(errSup, syscall.ESRCH) && errors.Is(errChild, syscall.ESRCH)
	})

	// Forbidden symlink inside <data-dir> outside releases/ must still fail --daemon closed.
	activeConvsDir := filepath.Join(daemonDataDir, "active_convs")
	if err := os.MkdirAll(activeConvsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(tmp, "elsewhere"), filepath.Join(activeConvsDir, "bad-link")); err != nil {
		t.Fatal(err)
	}
	badDaemonCmd := exec.Command(supBin,
		"--daemon",
		"--data-dir", daemonDataDir,
		"--runner", daemonFallbackRunner,
	)
	if badOut, badErr := badDaemonCmd.CombinedOutput(); badErr == nil {
		t.Fatalf("expected --daemon with forbidden symlink in active_convs to fail, got ok: %s", string(badOut))
	}
}

type helperConfig struct {
	Version           string
	Mode              string // "healthy", "crash_after_ready", "fail_health_after_ready"
	EventsPath        string
	InitialActiveTask int
}

type childEvent struct {
	Event       string `json:"event"`
	Version     string `json:"version"`
	PID         int    `json:"pid"`
	Port        int    `json:"port"`
	PrevToken   string `json:"prev_token"`
	Supervised  string `json:"supervised"`
	SupPID      string `json:"sup_pid"`
	BootGen     string `json:"boot_gen"`
	HeartbeatFD string `json:"heartbeat_fd"`
}

func buildHelperRunner(t *testing.T, outPath string, cfg helperConfig) string {
	t.Helper()
	srcDir := filepath.Dir(outPath)
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	repl := strings.NewReplacer(
		"__HELPER_VERSION__", strconv.Quote(cfg.Version),
		"__HELPER_MODE__", strconv.Quote(cfg.Mode),
		"__HELPER_EVENTS_PATH__", strconv.Quote(cfg.EventsPath),
		"__INIT_ACTIVE_TASKS__", strconv.Itoa(cfg.InitialActiveTask),
	)
	src := repl.Replace(helperRunnerTemplate)
	srcFile := filepath.Join(srcDir, "main.go")
	if err := os.WriteFile(srcFile, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("go", "build", "-o", outPath, srcFile)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build helper runner %s: %v\n%s", cfg.Version, err, string(out))
	}
	return outPath
}

const helperRunnerTemplate = `package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	helperVersion    = __HELPER_VERSION__
	helperMode       = __HELPER_MODE__
	helperEventsPath = __HELPER_EVENTS_PATH__
	initActiveTasks  = __INIT_ACTIVE_TASKS__
)

type runtimeInfo struct {
	Port          int       ` + "`json:\"port\"`" + `
	Token         string    ` + "`json:\"token\"`" + `
	PreviousToken string    ` + "`json:\"previous_token,omitempty\"`" + `
	PID           int       ` + "`json:\"pid\"`" + `
	Version       string    ` + "`json:\"version,omitempty\"`" + `
	StartedAt     time.Time ` + "`json:\"started_at\"`" + `
}

func appendEvent(ev map[string]any) {
	if helperEventsPath == "" {
		return
	}
	b, _ := json.Marshal(ev)
	f, err := os.OpenFile(helperEventsPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	_, _ = f.Write(append(b, '\n'))
	_ = f.Close()
}

func main() {
	dataDir := os.Getenv("NECTERE_DATA_DIR")
	rtPath := filepath.Join(dataDir, "runtime.json")
	var prevToken string
	if raw, err := os.ReadFile(rtPath); err == nil {
		var prev runtimeInfo
		if json.Unmarshal(raw, &prev) == nil {
			prevToken = prev.Token
		}
	}

	port, _ := strconv.Atoi(os.Getenv("ANTIGRAVITY_SIDECAR_WEB_PORT"))
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%s", strconv.Itoa(port)))
	if err != nil {
		os.Exit(11)
	}
	actualPort := ln.Addr().(*net.TCPAddr).Port
	pid := os.Getpid()
	tok := fmt.Sprintf("tok-%s-%d-%s", helperVersion, pid, os.Getenv("NECTERE_SUP_BOOT_GEN"))

	var activeTasks atomic.Int32
	activeTasks.Store(int32(initActiveTasks))
	var healthChecks atomic.Int32

	mux := http.NewServeMux()
	mux.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != tok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		n := healthChecks.Add(1)
		if helperMode == "fail_health_after_ready" && n > 1 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(` + "`{\"status\":\"unhealthy\"}`" + `))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":       "ok",
			"version":      helperVersion,
			"active_tasks": activeTasks.Load(),
		})
	})
	mux.HandleFunc("/api/daemon/drain", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != tok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		activeTasks.Store(0)
		appendEvent(map[string]any{
			"event":   "drain",
			"version": helperVersion,
			"pid":     pid,
			"port":    actualPort,
		})
		_, _ = w.Write([]byte(` + "`{\"drained\":true}`" + `))
	})

	srv := &http.Server{Handler: mux}
	go func() {
		_ = srv.Serve(ln)
	}()

	rt := runtimeInfo{
		Port:          actualPort,
		Token:         tok,
		PreviousToken: prevToken,
		PID:           pid,
		Version:       helperVersion,
		StartedAt:     time.Now().UTC(),
	}
	b, _ := json.Marshal(rt)
	tmpRT := fmt.Sprintf("%s.tmp.%d", rtPath, pid)
	_ = os.WriteFile(tmpRT, b, 0o600)
	_ = os.Rename(tmpRT, rtPath)

	if fdStr := os.Getenv("NECTERE_SUP_HEARTBEAT_FD"); fdStr != "" {
		if fd, ferr := strconv.Atoi(fdStr); ferr == nil && fd >= 3 {
			hb := os.NewFile(uintptr(fd), "hb")
			_, _ = hb.WriteString("ok\n")
			defer hb.Close()
		}
	}

	appendEvent(map[string]any{
		"event":        "start",
		"version":      helperVersion,
		"pid":          pid,
		"port":         actualPort,
		"prev_token":   prevToken,
		"supervised":   os.Getenv("NECTERE_SUPERVISED"),
		"sup_pid":      os.Getenv("NECTERE_SUP_PID"),
		"boot_gen":     os.Getenv("NECTERE_SUP_BOOT_GEN"),
		"heartbeat_fd": os.Getenv("NECTERE_SUP_HEARTBEAT_FD"),
	})

	if helperMode == "crash_after_ready" {
		time.Sleep(100 * time.Millisecond)
		os.Exit(1)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	<-sigCh
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
`

func publishSignedMirrorRelease(t *testing.T, mirrorDir, version, channel, binPath string, priv ed25519.PrivateKey) {
	t.Helper()
	binBytes, err := os.ReadFile(binPath)
	if err != nil {
		t.Fatal(err)
	}
	binSum := sha256.Sum256(binBytes)
	binSHA := hex.EncodeToString(binSum[:])

	plat := runtime.GOOS + "/" + runtime.GOARCH
	tarName := release.TarballFilename(version, runtime.GOOS, runtime.GOARCH)
	chDir := filepath.Join(mirrorDir, channel)
	if err := os.MkdirAll(chDir, 0o755); err != nil {
		t.Fatal(err)
	}
	tarPath := filepath.Join(chDir, tarName)

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Name: "bin", Typeflag: tar.TypeDir, Mode: 0o755})
	_ = tw.WriteHeader(&tar.Header{Name: "bin/dag-runner", Typeflag: tar.TypeReg, Size: int64(len(binBytes)), Mode: 0o755})
	_, _ = tw.Write(binBytes)
	_ = tw.Close()
	_ = gz.Close()

	tarData := buf.Bytes()
	if err := os.WriteFile(tarPath, tarData, 0o644); err != nil {
		t.Fatal(err)
	}
	tarSum := sha256.Sum256(tarData)

	m := release.Manifest{
		Schema:  release.ManifestSchemaVersion,
		Version: version,
		Channel: channel,
		GitSHA:  "abc123def456",
		BuiltAt: time.Now().UTC(),
		Rollout: release.RolloutPolicy{
			Waves:           []int{1, 25, 50, 100},
			SoakSeconds:     0,
			Mode:            release.RolloutModeGracefulThenRequeue,
			DrainTimeoutSec: 10,
		},
		Platforms: map[string]release.PlatformBundle{
			plat: {
				URL:    channel + "/" + tarName,
				SHA256: hex.EncodeToString(tarSum[:]),
				Size:   int64(len(tarData)),
				Binaries: map[string]string{
					"bin/dag-runner": binSHA,
				},
			},
		},
	}
	m.ApplyDefaults()
	sig, err := release.SignManifestDetached(m, priv)
	if err != nil {
		t.Fatal(err)
	}
	sigHex, err := release.EncodeSignatureHex(sig)
	if err != nil {
		t.Fatal(err)
	}
	rawM, err := m.MarshalJSONIndent()
	if err != nil {
		t.Fatal(err)
	}
	// Write manifest atomically after tarball so readers never observe partial manifests.
	tmpM := filepath.Join(chDir, release.ManifestFilename+".tmp")
	tmpS := filepath.Join(chDir, release.ManifestSigFilename+".tmp")
	if err := os.WriteFile(tmpS, []byte(sigHex+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpS, filepath.Join(chDir, release.ManifestSigFilename)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tmpM, rawM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpM, filepath.Join(chDir, release.ManifestFilename)); err != nil {
		t.Fatal(err)
	}
}

func readChildEvents(t *testing.T, path string) []childEvent {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out []childEvent
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var ev childEvent
		if json.Unmarshal([]byte(line), &ev) == nil {
			out = append(out, ev)
		}
	}
	return out
}

func waitForChildEvent(t *testing.T, path string, pred func(childEvent) bool, timeout time.Duration) childEvent {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, ev := range readChildEvents(t, path) {
			if pred(ev) {
				return ev
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for child event (events=%+v)", timeout, readChildEvents(t, path))
	return childEvent{}
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, desc)
}

func waitHealthVersion(t *testing.T, rtPath, wantVersion string, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	for time.Now().Before(deadline) {
		rt, err := supervisor.ReadRuntimeInfo(rtPath)
		if err == nil && rt.Port > 0 && rt.Token != "" {
			req, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/api/health", rt.Port), nil)
			req.Header.Set("X-Sidecar-Token", rt.Token)
			if resp, herr := client.Do(req); herr == nil {
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					var payload map[string]any
					if json.Unmarshal(body, &payload) == nil && payload["version"] == wantVersion {
						return rt.Port
					}
				}
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for /api/health version %q at %s", wantVersion, rtPath)
	return 0
}
