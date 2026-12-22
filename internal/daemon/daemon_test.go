package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func TestMain(m *testing.M) {
	if os.Getenv("NECTERE_DAEMON_TEST_HELPER") == "1" {
		os.Exit(runTestDaemonHelper())
	}
	os.Exit(m.Run())
}

func runTestDaemonHelper() int {
	if countFile := strings.TrimSpace(os.Getenv("NECTERE_TEST_SPAWN_COUNT_FILE")); countFile != "" {
		f, err := os.OpenFile(countFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err == nil {
			_, _ = f.WriteString("spawn\n")
			_ = f.Close()
		}
	}

	if delayStr := strings.TrimSpace(os.Getenv("NECTERE_TEST_START_DELAY_MS")); delayStr != "" {
		if ms, err := strconv.Atoi(delayStr); err == nil && ms > 0 {
			time.Sleep(time.Duration(ms) * time.Millisecond)
		}
	}

	if os.Getenv("NECTERE_TEST_FAIL_EXIT") == "1" {
		fmt.Fprintln(os.Stderr, "simulated fatal startup failure in test helper")
		return 2
	}

	if envDump := strings.TrimSpace(os.Getenv("NECTERE_TEST_ENV_DUMP_FILE")); envDump != "" {
		_ = os.WriteFile(envDump, []byte(strings.Join(os.Environ(), "\n")), 0o600)
	}

	dataDir := strings.TrimSpace(os.Getenv("NECTERE_DATA_DIR"))
	if dataDir == "" {
		dataDir = strings.TrimSpace(os.Getenv("PLUGIN_DATA"))
	}
	if dataDir == "" {
		fmt.Fprintln(os.Stderr, "missing data dir")
		return 3
	}
	host := strings.TrimSpace(os.Getenv("NECTERE_HOST"))
	for _, arg := range os.Args[1:] {
		if strings.HasPrefix(arg, "--host=") {
			host = strings.TrimPrefix(arg, "--host=")
		}
	}

	port := 0
	if pStr := strings.TrimSpace(os.Getenv("ANTIGRAVITY_SIDECAR_WEB_PORT")); pStr != "" {
		if n, err := strconv.Atoi(pStr); err == nil && n > 0 {
			port = n
		}
	}

	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen failed: %v\n", err)
		return 4
	}
	actualPort := ln.Addr().(*net.TCPAddr).Port
	token := fmt.Sprintf("tok-%d", os.Getpid())

	mux := http.NewServeMux()
	mux.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != token {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "ok",
			"host":   host,
			"pid":    os.Getpid(),
		})
	})

	srv := &http.Server{Handler: mux}
	rt := activeconv.RuntimeInfo{
		Port:      actualPort,
		Token:     token,
		Host:      host,
		PID:       os.Getpid(),
		StartedAt: time.Now().UTC(),
	}
	raw, _ := json.MarshalIndent(rt, "", "  ")
	rtPath := filepath.Join(dataDir, "runtime.json")
	tmp := fmt.Sprintf("%s.tmp.%d", rtPath, os.Getpid())
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "write tmp runtime: %v\n", err)
		return 5
	}
	if err := os.Rename(tmp, rtPath); err != nil {
		fmt.Fprintf(os.Stderr, "rename runtime: %v\n", err)
		return 6
	}

	fmt.Printf("[test-daemon] listening port=%d host=%s pid=%d\n", actualPort, host, os.Getpid())

	sigCh := make(chan os.Signal, 1)
	if os.Getenv("NECTERE_TEST_IGNORE_SIGTERM") == "1" {
		signal.Ignore(syscall.SIGTERM)
	} else {
		signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	}
	go func() {
		<-sigCh
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		fmt.Fprintf(os.Stderr, "serve error: %v\n", err)
		return 7
	}
	return 0
}

func clearHostEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"NECTERE_HOST", "NECTERE_DATA_DIR", "PLUGIN_DATA", "PLUGIN_ROOT",
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR", "ANTIGRAVITY_LS_ADDRESS",
		"ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_SIDECAR_UI_TOKEN",
		"NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE",
		"CODEX_HOME", "CODEX_THREAD_ID", "CODEX_SANDBOX",
		"CODEX_APP_SERVER_URL", "CODEX_CI", "CODEX_MANAGED_BY_NPM",
		"CURSOR_AGENT", "CURSOR_CLI", "CURSOR_TRACE_ID", "CURSOR_CONFIG_DIR",
		"CURSOR_INVOKED_AS", "CURSOR_API_KEY", "CURSOR_PLUGIN_ROOT", "TERM_PROGRAM",
		"CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CODE_SSE_PORT", "CLAUDE_CODE_SESSION_ID",
		"CLAUDE_CONFIG_DIR", "CLAUDE_PLUGIN_ROOT", "CLAUDE_PLUGIN_DATA", "ANTHROPIC_API_KEY",
		"OPENCODE", "OPENCODE_CONFIG", "OPENCODE_CONFIG_DIR", "OPENCODE_CONFIG_CONTENT",
		"OPENCODE_CLIENT", "OPENCODE_SERVER_URL", "OPENCODE_BIN_PATH", "OPENCODE_NECTERE_ROOT",
		"XDG_DATA_HOME",
	} {
		t.Setenv(k, "")
	}
}

func registerHostAliasForTest(t *testing.T, alias, canonical, defaultDataDir string) {
	t.Helper()
	key := strings.ToLower(strings.TrimSpace(alias))
	hostAliasMu.Lock()
	prev, hadPrev := hostAliases[key]
	hostAliasMu.Unlock()

	RegisterHostAlias(alias, canonical, defaultDataDir)
	t.Cleanup(func() {
		hostAliasMu.Lock()
		if hadPrev {
			hostAliases[key] = prev
		} else {
			delete(hostAliases, key)
		}
		hostAliasMu.Unlock()
	})
}

func TestResolveHostAndDataDir(t *testing.T) {
	clearHostEnv(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	if got := ResolveHost(""); got != HostAntigravity {
		t.Fatalf("ResolveHost('') = %q, want %q", got, HostAntigravity)
	}
	if got := ResolveHost("agy"); got != HostAntigravity {
		t.Fatalf("ResolveHost('agy') = %q, want %q", got, HostAntigravity)
	}
	if got := ResolveHost("codex"); got != HostCodex {
		t.Fatalf("ResolveHost('codex') = %q, want %q", got, HostCodex)
	}

	t.Setenv("CODEX_THREAD_ID", "thr-123")
	if got := ResolveHost("auto"); got != HostCodex {
		t.Fatalf("ResolveHost('auto') with CODEX_THREAD_ID = %q, want %q", got, HostCodex)
	}
	wantCodexDefault := filepath.Join(home, ".codex", "plugin_data", "codex-nectere")
	if got := ResolveDataDir(Options{Host: HostCodex}); got != wantCodexDefault {
		t.Fatalf("ResolveDataDir(codex) = %q, want %q", got, wantCodexDefault)
	}

	codexHome := filepath.Join(t.TempDir(), "codex-home")
	t.Setenv("CODEX_HOME", codexHome)
	wantCodexHome := filepath.Join(codexHome, "plugin_data", "codex-nectere")
	if got := ResolveDataDir(Options{Host: HostCodex}); got != wantCodexHome {
		t.Fatalf("ResolveDataDir(codex with CODEX_HOME) = %q, want %q", got, wantCodexHome)
	}

	nectereDir := filepath.Join(t.TempDir(), "nectere-data")
	t.Setenv("NECTERE_DATA_DIR", nectereDir)
	if got := ResolveDataDir(Options{Host: HostCodex}); got != nectereDir {
		t.Fatalf("ResolveDataDir(NECTERE_DATA_DIR) = %q, want %q", got, nectereDir)
	}

	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:4444")
	if got := ResolveHost("auto"); got != HostAntigravity {
		t.Fatalf("ResolveHost('auto') with Antigravity LS = %q, want %q", got, HostAntigravity)
	}

	if _, err := resolveConfig(Options{Host: "unknown-host"}); err == nil {
		t.Fatal("expected error for unsupported host")
	}
}

func TestRegisterHostAlias_ResolveDataDirGuardsAndLifecycle(t *testing.T) {
	clearHostEnv(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	assertPanics := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s: expected panic", name)
			}
		}()
		fn()
	}
	assertPanics("empty alias", func() { RegisterHostAlias("", HostAntigravity, "") })
	assertPanics("auto alias", func() { RegisterHostAlias(HostAuto, HostAntigravity, "") })
	assertPanics("default alias", func() { RegisterHostAlias("default", HostAntigravity, "") })
	assertPanics("empty canonical", func() { RegisterHostAlias("priv-empty", "", "") })
	assertPanics("auto canonical", func() { RegisterHostAlias("priv-auto", HostAuto, "") })
	assertPanics("rebind builtin", func() { RegisterHostAlias(HostAntigravity, HostCodex, "") })

	customAbsDir := filepath.Join(t.TempDir(), "overlay-data")
	registerHostAliasForTest(t, " Private-Host ", HostAntigravity, customAbsDir)
	registerHostAliasForTest(t, "overlay-home", "agy", "~/custom-overlay-data")
	registerHostAliasForTest(t, "overlay-default-dir", HostAntigravity, "")
	registerHostAliasForTest(t, "cycle-a", "cycle-b", "")
	assertPanics("cyclic host alias", func() { RegisterHostAlias("cycle-b", "cycle-a", "") })

	if got := NormalizeHost("PRIVATE-HOST"); got != HostAntigravity {
		t.Fatalf("NormalizeHost(PRIVATE-HOST) = %q, want %q", got, HostAntigravity)
	}
	if got := ResolveHost("private-host"); got != HostAntigravity {
		t.Fatalf("ResolveHost(private-host) = %q, want %q", got, HostAntigravity)
	}
	if got := ResolveDataDir(Options{Host: "private-host"}); got != customAbsDir {
		t.Fatalf("ResolveDataDir(private-host) = %q, want %q", got, customAbsDir)
	}

	// Home-relative defaultDataDir expands lazily against HOME.
	wantHomeDir := filepath.Join(home, "custom-overlay-data")
	if got := ResolveDataDir(Options{Host: "overlay-home"}); got != wantHomeDir {
		t.Fatalf("ResolveDataDir(overlay-home) = %q, want %q", got, wantHomeDir)
	}

	// Empty defaultDataDir falls back to canonical Antigravity data dir.
	wantCanonicalDir := activeconv.DefaultSidecarDataDir(home)
	if got := ResolveDataDir(Options{Host: "overlay-default-dir"}); got != wantCanonicalDir {
		t.Fatalf("ResolveDataDir(overlay-default-dir) = %q, want %q", got, wantCanonicalDir)
	}
	// Canonical host itself keeps its standard default data dir.
	if got := ResolveDataDir(Options{Host: HostAntigravity}); got != wantCanonicalDir {
		t.Fatalf("ResolveDataDir(antigravity) = %q, want %q", got, wantCanonicalDir)
	}

	// NECTERE_HOST resolves through the registered alias and picks up its defaultDataDir.
	t.Setenv("NECTERE_HOST", "private-host")
	if got := ResolveHost(""); got != HostAntigravity {
		t.Fatalf("ResolveHost('') with NECTERE_HOST=private-host = %q, want %q", got, HostAntigravity)
	}
	if got := ResolveDataDir(Options{}); got != customAbsDir {
		t.Fatalf("ResolveDataDir({}) with NECTERE_HOST=private-host = %q, want %q", got, customAbsDir)
	}

	// Explicit Options.DataDir overrides alias defaultDataDir.
	explicitDir := filepath.Join(t.TempDir(), "explicit-data")
	if got := ResolveDataDir(Options{Host: "private-host", DataDir: explicitDir}); got != explicitDir {
		t.Fatalf("ResolveDataDir(explicit DataDir) = %q, want %q", got, explicitDir)
	}

	// hostCompatible accepts canonical host or alias resolving to the same canonical host.
	cfg, err := resolveConfig(Options{Host: "private-host"})
	if err != nil {
		t.Fatalf("resolveConfig(private-host): %v", err)
	}
	if !hostCompatible(cfg, &activeconv.RuntimeInfo{Host: HostAntigravity}) {
		t.Fatal("expected canonical antigravity runtime to be compatible with private-host")
	}
	if !hostCompatible(cfg, &activeconv.RuntimeInfo{Host: "private-host"}) {
		t.Fatal("expected private-host runtime to be compatible with private-host")
	}
	if hostCompatible(cfg, &activeconv.RuntimeInfo{Host: HostCodex}) {
		t.Fatal("expected codex runtime to be incompatible with private-host")
	}

	// Concurrency safety under -race.
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for range 20 {
				if got := ResolveHost("private-host"); got != HostAntigravity {
					t.Errorf("worker %d ResolveHost = %q", id, got)
					return
				}
				if got := ResolveDataDir(Options{Host: "private-host"}); got != customAbsDir {
					t.Errorf("worker %d ResolveDataDir = %q", id, got)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestDashboardURL(t *testing.T) {
	if got := DashboardURL(nil, "swm-1"); got != "" {
		t.Fatalf("DashboardURL(nil) = %q, want empty", got)
	}
	if got := DashboardURL(&activeconv.RuntimeInfo{Port: 0, Token: "t"}, "swm-1"); got != "" {
		t.Fatalf("DashboardURL(port=0) = %q, want empty", got)
	}
	rt := &activeconv.RuntimeInfo{Port: 51234, Token: "abc+123"}
	if got := DashboardURL(rt, ""); got != "http://127.0.0.1:51234/?token=abc%2B123" {
		t.Fatalf("DashboardURL(no swarm) = %q", got)
	}
	if got := DashboardURL(rt, "swm-2026"); got != "http://127.0.0.1:51234/?token=abc%2B123&swarm=swm-2026" {
		t.Fatalf("DashboardURL(with swarm) = %q", got)
	}
}

func TestEnsureRunning_Status_Stop_And_Setsid_LogRedirection(t *testing.T) {
	clearHostEnv(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	dataDir := t.TempDir()
	envDump := filepath.Join(t.TempDir(), "child.env")
	t.Setenv("ANTIGRAVITY_SIDECAR_UI_TOKEN", "secret-master-ui")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "secret-csrf")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:9999")

	opts := Options{
		Host:           HostCodex,
		DataDir:        dataDir,
		RunnerPath:     exe,
		StartupTimeout: 10 * time.Second,
		StopTimeout:    3 * time.Second,
		HealthTimeout:  500 * time.Millisecond,
		ExtraEnv: []string{
			"NECTERE_DAEMON_TEST_HELPER=1",
			"NECTERE_TEST_ENV_DUMP_FILE=" + envDump,
		},
	}
	t.Cleanup(func() {
		_, _ = Stop(context.Background(), opts)
	})

	ctx := context.Background()
	stBefore, err := Status(ctx, opts)
	if err != nil {
		t.Fatalf("Status before start: %v", err)
	}
	if stBefore.Running || stBefore.Healthy {
		t.Fatalf("expected stopped status before start, got %+v", stBefore)
	}

	rt1, started1, err := EnsureRunning(ctx, opts)
	if err != nil {
		t.Fatalf("EnsureRunning #1: %v", err)
	}
	if !started1 {
		t.Fatal("expected started1=true")
	}
	if rt1.Port <= 0 || rt1.PID <= 0 || rt1.Host != HostCodex {
		t.Fatalf("unexpected RuntimeInfo: %+v", rt1)
	}

	pgid, err := syscall.Getpgid(rt1.PID)
	parentPGID, _ := syscall.Getpgid(os.Getpid())
	if err != nil || pgid != rt1.PID || pgid == parentPGID {
		t.Fatalf("expected detached setsid child process group (pgid==pid=%d, parentPGID=%d), got pgid=%d err=%v", rt1.PID, parentPGID, pgid, err)
	}

	envBytes, err := os.ReadFile(envDump)
	if err != nil {
		t.Fatalf("read env dump: %v", err)
	}
	envStr := string(envBytes)
	for _, forbidden := range []string{"ANTIGRAVITY_SIDECAR_UI_TOKEN=", "ANTIGRAVITY_CSRF_TOKEN=", "ANTIGRAVITY_LS_ADDRESS="} {
		if strings.Contains(envStr, forbidden) {
			t.Fatalf("codex daemon inherited forbidden env %q", forbidden)
		}
	}

	logBytes, err := os.ReadFile(filepath.Join(dataDir, "daemon.log"))
	if err != nil || !strings.Contains(string(logBytes), "[test-daemon] listening") {
		t.Fatalf("expected redirected daemon.log output, err=%v log=%q", err, string(logBytes))
	}

	rt2, started2, err := EnsureRunning(ctx, opts)
	if err != nil {
		t.Fatalf("EnsureRunning #2: %v", err)
	}
	if started2 {
		t.Fatal("expected started2=false (reuse existing healthy daemon)")
	}
	if rt2.Port != rt1.Port || rt2.PID != rt1.PID || rt2.Token != rt1.Token {
		t.Fatalf("reused runtime mismatch: %+v vs %+v", rt2, rt1)
	}

	stLive, err := Status(ctx, opts)
	if err != nil {
		t.Fatalf("Status live: %v", err)
	}
	if !stLive.Running || !stLive.Healthy || stLive.PID != rt1.PID || stLive.Port != rt1.Port || stLive.Host != HostCodex {
		t.Fatalf("unexpected live Status: %+v", stLive)
	}
	if wantURL := DashboardURL(rt1, ""); stLive.DashboardURL != wantURL {
		t.Fatalf("Status.DashboardURL = %q, want %q", stLive.DashboardURL, wantURL)
	}

	// Host mismatch in same explicit DataDir must fail loudly.
	if _, _, err := EnsureRunning(ctx, Options{
		Host:       HostAntigravity,
		DataDir:    dataDir,
		RunnerPath: exe,
	}); err == nil {
		t.Fatal("expected host mismatch error when starting antigravity in active codex DataDir")
	}

	stopped, err := Stop(ctx, opts)
	if err != nil || !stopped {
		t.Fatalf("Stop: stopped=%v err=%v", stopped, err)
	}
	if isProcessAlive(rt1.PID) {
		t.Fatalf("daemon pid %d still alive after Stop", rt1.PID)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "runtime.json")); !os.IsNotExist(err) {
		t.Fatalf("expected runtime.json removed after Stop, stat err=%v", err)
	}

	stoppedAgain, err := Stop(ctx, opts)
	if err != nil || stoppedAgain {
		t.Fatalf("idempotent Stop: stopped=%v err=%v", stoppedAgain, err)
	}
}

func TestEnsureRunning_ConcurrentFlockSingleSpawn(t *testing.T) {
	clearHostEnv(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	dataDir := t.TempDir()
	countFile := filepath.Join(t.TempDir(), "spawns.txt")

	opts := Options{
		Host:           HostCodex,
		DataDir:        dataDir,
		RunnerPath:     exe,
		StartupTimeout: 10 * time.Second,
		StopTimeout:    3 * time.Second,
		HealthTimeout:  500 * time.Millisecond,
		ExtraEnv: []string{
			"NECTERE_DAEMON_TEST_HELPER=1",
			"NECTERE_TEST_SPAWN_COUNT_FILE=" + countFile,
			"NECTERE_TEST_START_DELAY_MS=150",
		},
	}
	t.Cleanup(func() {
		_, _ = Stop(context.Background(), opts)
	})

	const workers = 6
	type result struct {
		rt      *activeconv.RuntimeInfo
		started bool
		err     error
	}
	results := make([]result, workers)
	var wg sync.WaitGroup
	startGate := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startGate
			rt, started, err := EnsureRunning(context.Background(), opts)
			results[idx] = result{rt: rt, started: started, err: err}
		}(i)
	}
	close(startGate)
	wg.Wait()

	startedCount := 0
	var firstRT *activeconv.RuntimeInfo
	for i, res := range results {
		if res.err != nil {
			t.Fatalf("worker[%d] EnsureRunning failed: %v", i, res.err)
		}
		if res.started {
			startedCount++
		}
		if firstRT == nil {
			firstRT = res.rt
		} else if res.rt.Port != firstRT.Port || res.rt.PID != firstRT.PID || res.rt.Token != firstRT.Token {
			t.Fatalf("worker[%d] got mismatched runtime %+v vs %+v", i, res.rt, firstRT)
		}
	}
	if startedCount != 1 {
		t.Fatalf("expected exactly 1 caller to start daemon, got startedCount=%d", startedCount)
	}

	rawCount, err := os.ReadFile(countFile)
	if err != nil {
		t.Fatalf("read spawn count file: %v", err)
	}
	lines := strings.Fields(strings.TrimSpace(string(rawCount)))
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 spawn under flock, got %d (%q)", len(lines), string(rawCount))
	}
}

func TestEnsureRunning_StaleRuntimeCrashAndSIGKILLFallback(t *testing.T) {
	clearHostEnv(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	// 1. Stale dead runtime.json is detected by Status and replaced by EnsureRunning.
	dataDir := t.TempDir()
	staleRT := activeconv.RuntimeInfo{
		Port:      59999,
		Token:     "dead-tok",
		Host:      HostCodex,
		PID:       99999991,
		StartedAt: time.Now().UTC().Add(-time.Hour),
	}
	staleBytes, _ := json.Marshal(staleRT)
	if err := os.WriteFile(filepath.Join(dataDir, "runtime.json"), staleBytes, 0o600); err != nil {
		t.Fatalf("write stale runtime.json: %v", err)
	}

	opts := Options{
		Host:           HostCodex,
		DataDir:        dataDir,
		RunnerPath:     exe,
		StartupTimeout: 10 * time.Second,
		StopTimeout:    150 * time.Millisecond,
		HealthTimeout:  300 * time.Millisecond,
		ExtraEnv: []string{
			"NECTERE_DAEMON_TEST_HELPER=1",
			"NECTERE_TEST_IGNORE_SIGTERM=1",
		},
	}
	t.Cleanup(func() {
		_, _ = Stop(context.Background(), opts)
	})

	st, err := Status(context.Background(), opts)
	if err != nil {
		t.Fatalf("Status on stale runtime: %v", err)
	}
	if st.Running || st.Healthy || st.Error == "" {
		t.Fatalf("expected stopped status with stale error, got %+v", st)
	}

	rt, started, err := EnsureRunning(context.Background(), opts)
	if err != nil || !started {
		t.Fatalf("EnsureRunning after stale runtime: started=%v err=%v", started, err)
	}
	if rt.PID == staleRT.PID || rt.Port == staleRT.Port {
		t.Fatalf("expected fresh daemon runtime, got %+v", rt)
	}

	// Verify Stop escalates to SIGKILL when SIGTERM is ignored.
	stopped, err := Stop(context.Background(), opts)
	if err != nil || !stopped {
		t.Fatalf("Stop with SIGKILL fallback: stopped=%v err=%v", stopped, err)
	}
	if isProcessAlive(rt.PID) {
		t.Fatalf("daemon pid %d survived SIGKILL fallback", rt.PID)
	}

	// 2. Crash before readiness surfaces log tail cleanly.
	crashDir := t.TempDir()
	_, _, crashErr := EnsureRunning(context.Background(), Options{
		Host:           HostCodex,
		DataDir:        crashDir,
		RunnerPath:     exe,
		StartupTimeout: 5 * time.Second,
		ExtraEnv: []string{
			"NECTERE_DAEMON_TEST_HELPER=1",
			"NECTERE_TEST_FAIL_EXIT=1",
		},
	})
	if crashErr == nil || !strings.Contains(crashErr.Error(), "simulated fatal startup failure") {
		t.Fatalf("expected crash error with daemon.log tail, got %v", crashErr)
	}

	// 3. Stop skips a stale candidate and still stops a live daemon in fallback candidates.
	clearHostEnv(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	codexHome := filepath.Join(t.TempDir(), "codex-home")
	t.Setenv("CODEX_HOME", codexHome)
	staleEnvDir := filepath.Join(t.TempDir(), "stale-nectere")
	if err := os.MkdirAll(staleEnvDir, 0o700); err != nil {
		t.Fatalf("mkdir staleEnvDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(staleEnvDir, "runtime.json"), staleBytes, 0o600); err != nil {
		t.Fatalf("write stale fallback runtime.json: %v", err)
	}
	liveCodexDir := filepath.Join(codexHome, "plugin_data", "codex-nectere")
	liveOpts := Options{
		Host:           HostCodex,
		DataDir:        liveCodexDir,
		RunnerPath:     exe,
		StartupTimeout: 10 * time.Second,
		StopTimeout:    3 * time.Second,
		HealthTimeout:  500 * time.Millisecond,
		ExtraEnv:       []string{"NECTERE_DAEMON_TEST_HELPER=1"},
	}
	t.Cleanup(func() {
		_, _ = Stop(context.Background(), liveOpts)
	})
	liveRT, liveStarted, err := EnsureRunning(context.Background(), liveOpts)
	if err != nil || !liveStarted {
		t.Fatalf("EnsureRunning live fallback: started=%v err=%v", liveStarted, err)
	}
	t.Setenv("NECTERE_DATA_DIR", staleEnvDir)
	stoppedLive, err := Stop(context.Background(), Options{Host: HostCodex, StopTimeout: 3 * time.Second})
	if err != nil || !stoppedLive {
		t.Fatalf("Stop across stale+live candidates: stopped=%v err=%v", stoppedLive, err)
	}
	if isProcessAlive(liveRT.PID) {
		t.Fatalf("live fallback daemon pid %d still alive", liveRT.PID)
	}
	if _, err := os.Stat(filepath.Join(staleEnvDir, "runtime.json")); !os.IsNotExist(err) {
		t.Fatalf("expected stale candidate runtime.json pruned, stat err=%v", err)
	}
}

func TestResolveHostAndDataDir_Cursor(t *testing.T) {
	clearHostEnv(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	for _, alias := range []string{"cursor", "cursor-cli", "cursor-agent", "CURSOR"} {
		if got := ResolveHost(alias); got != HostCursor {
			t.Fatalf("ResolveHost(%q) = %q, want %q", alias, got, HostCursor)
		}
	}

	// Bare TERM_PROGRAM=vscode must NOT resolve to cursor.
	t.Setenv("TERM_PROGRAM", "vscode")
	if got := ResolveHost("auto"); got != HostAntigravity {
		t.Fatalf("ResolveHost(auto) with TERM_PROGRAM=vscode = %q, want %q", got, HostAntigravity)
	}
	t.Setenv("TERM_PROGRAM", "cursor")
	if got := ResolveHost("auto"); got != HostCursor {
		t.Fatalf("ResolveHost(auto) with TERM_PROGRAM=cursor = %q, want %q", got, HostCursor)
	}

	// Cursor env vars resolve to HostCursor, while Codex and Antigravity outrank Cursor in auto mode.
	t.Setenv("TERM_PROGRAM", "")
	t.Setenv("CURSOR_AGENT", "1")
	if got := ResolveHost("auto"); got != HostCursor {
		t.Fatalf("ResolveHost(auto) with CURSOR_AGENT = %q, want %q", got, HostCursor)
	}
	wantCursorDefault := filepath.Join(home, ".cursor", "plugin_data", "cursor-nectere")
	if got := ResolveDataDir(Options{Host: HostCursor}); got != wantCursorDefault {
		t.Fatalf("ResolveDataDir(cursor) = %q, want %q", got, wantCursorDefault)
	}

	// RegisterHostAlias seam works with HostCursor and custom default data dir.
	customCursorAliasDir := filepath.Join(t.TempDir(), "cursor-enterprise-data")
	registerHostAliasForTest(t, "cursor-enterprise", HostCursor, customCursorAliasDir)
	if got := ResolveHost("cursor-enterprise"); got != HostCursor {
		t.Fatalf("ResolveHost(cursor-enterprise) = %q, want %q", got, HostCursor)
	}
	if got := ResolveDataDir(Options{Host: "cursor-enterprise"}); got != customCursorAliasDir {
		t.Fatalf("ResolveDataDir(cursor-enterprise) = %q, want %q", got, customCursorAliasDir)
	}

	cursorCfg := filepath.Join(t.TempDir(), "cursor-config")
	t.Setenv("CURSOR_CONFIG_DIR", cursorCfg)
	wantCursorCfg := filepath.Join(cursorCfg, "plugin_data", "cursor-nectere")
	if got := ResolveDataDir(Options{Host: HostCursor}); got != wantCursorCfg {
		t.Fatalf("ResolveDataDir(cursor with CURSOR_CONFIG_DIR) = %q, want %q", got, wantCursorCfg)
	}

	// Precedence: explicit > NECTERE_HOST > active launch markers (Antigravity > Codex > Cursor) > ambient config vars.
	// Ambient CODEX_HOME must NOT override active CURSOR_AGENT.
	t.Setenv("CODEX_HOME", filepath.Join(t.TempDir(), "codex"))
	if got := ResolveHost("auto"); got != HostCursor {
		t.Fatalf("ResolveHost(auto) with ambient CODEX_HOME+active CURSOR_AGENT = %q, want %q", got, HostCursor)
	}
	t.Setenv("CODEX_THREAD_ID", "thr-active-1")
	if got := ResolveHost("auto"); got != HostCodex {
		t.Fatalf("ResolveHost(auto) with active CODEX_THREAD_ID+CURSOR_AGENT = %q, want %q", got, HostCodex)
	}
	t.Setenv("NECTERE_HOST", "cursor")
	if got := ResolveHost("auto"); got != HostCursor {
		t.Fatalf("ResolveHost(auto) with NECTERE_HOST=cursor = %q, want %q", got, HostCursor)
	}

	// Plugin root marker detection for .cursor-plugin/plugin.json and CURSOR_PLUGIN_ROOT.
	cursorPlugin := filepath.Join(t.TempDir(), "cursor-bundle")
	if err := os.MkdirAll(filepath.Join(cursorPlugin, ".cursor-plugin"), 0o755); err != nil {
		t.Fatalf("mkdir .cursor-plugin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cursorPlugin, ".cursor-plugin", "plugin.json"), []byte(`{"name":"cursor-nectere"}`), 0o644); err != nil {
		t.Fatalf("write cursor plugin.json: %v", err)
	}
	if !hasPluginMarker(cursorPlugin) {
		t.Fatalf("expected hasPluginMarker(%q) = true", cursorPlugin)
	}
	if got := inferPluginRoot(HostCursor, filepath.Join(cursorPlugin, "bin", "dag-runner")); got != cursorPlugin {
		t.Fatalf("inferPluginRoot(cursor bin) = %q, want %q", got, cursorPlugin)
	}
	t.Setenv("CURSOR_PLUGIN_ROOT", cursorPlugin)
	if got := inferPluginRoot(HostCursor, ""); got != cursorPlugin {
		t.Fatalf("inferPluginRoot with CURSOR_PLUGIN_ROOT = %q, want %q", got, cursorPlugin)
	}

	// Candidate isolation: explicit HostAntigravity skips Cursor runtime paths, and HostCursor only searches Cursor/NECTERE_DATA_DIR paths.
	agyCfg, err := resolveConfig(Options{Host: HostAntigravity})
	if err != nil {
		t.Fatalf("resolveConfig(antigravity): %v", err)
	}
	for _, cand := range agyCfg.runtimeCandidates {
		if strings.Contains(cand, "cursor-nectere") {
			t.Fatalf("HostAntigravity runtime candidates leaked cursor path: %q", cand)
		}
	}
	cursorResCfg, err := resolveConfig(Options{Host: HostCursor})
	if err != nil {
		t.Fatalf("resolveConfig(cursor): %v", err)
	}
	if len(cursorResCfg.runtimeCandidates) == 0 || !strings.Contains(cursorResCfg.runtimeCandidates[0], "cursor-nectere") {
		t.Fatalf("unexpected HostCursor runtimeCandidates: %v", cursorResCfg.runtimeCandidates)
	}
}

func TestEnsureRunning_Cursor_SanitizedEnvAndHostMismatch(t *testing.T) {
	clearHostEnv(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	dataDir := t.TempDir()
	envDump := filepath.Join(t.TempDir(), "cursor-child.env")
	t.Setenv("ANTIGRAVITY_SIDECAR_UI_TOKEN", "secret-master-ui")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "secret-csrf")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:9999")
	t.Setenv("CURSOR_CONFIG_DIR", filepath.Join(t.TempDir(), "cursor-cfg"))

	opts := Options{
		Host:           HostCursor,
		DataDir:        dataDir,
		RunnerPath:     exe,
		StartupTimeout: 10 * time.Second,
		StopTimeout:    3 * time.Second,
		HealthTimeout:  500 * time.Millisecond,
		ExtraEnv: []string{
			"NECTERE_DAEMON_TEST_HELPER=1",
			"NECTERE_TEST_ENV_DUMP_FILE=" + envDump,
		},
	}
	t.Cleanup(func() {
		_, _ = Stop(context.Background(), opts)
	})

	ctx := context.Background()
	rt, started, err := EnsureRunning(ctx, opts)
	if err != nil || !started {
		t.Fatalf("EnsureRunning(cursor): started=%v err=%v", started, err)
	}
	if rt.Host != HostCursor || rt.PID <= 0 || rt.Port <= 0 {
		t.Fatalf("unexpected cursor RuntimeInfo: %+v", rt)
	}

	envBytes, err := os.ReadFile(envDump)
	if err != nil {
		t.Fatalf("read cursor env dump: %v", err)
	}
	envStr := string(envBytes)
	for _, forbidden := range []string{"ANTIGRAVITY_SIDECAR_UI_TOKEN=", "ANTIGRAVITY_CSRF_TOKEN=", "ANTIGRAVITY_LS_ADDRESS="} {
		if strings.Contains(envStr, forbidden) {
			t.Fatalf("cursor daemon inherited forbidden env %q", forbidden)
		}
	}
	if !strings.Contains(envStr, "NECTERE_HOST=cursor") || !strings.Contains(envStr, "CURSOR_CONFIG_DIR=") {
		t.Fatalf("cursor daemon missing expected env entries: %s", envStr)
	}

	// Host mismatch in same explicit DataDir must fail loudly for codex and antigravity.
	for _, wrongHost := range []string{HostCodex, HostAntigravity} {
		if _, _, err := EnsureRunning(ctx, Options{
			Host:       wrongHost,
			DataDir:    dataDir,
			RunnerPath: exe,
		}); err == nil {
			t.Fatalf("expected host mismatch error when starting %s in active cursor DataDir", wrongHost)
		}
	}

	st, err := Status(ctx, opts)
	if err != nil || !st.Running || !st.Healthy || st.Host != HostCursor {
		t.Fatalf("unexpected cursor Status: st=%+v err=%v", st, err)
	}

	stopped, err := Stop(ctx, opts)
	if err != nil || !stopped {
		t.Fatalf("Stop(cursor): stopped=%v err=%v", stopped, err)
	}
}

func TestResolveHostAndDataDir_ClaudeAndOpenCode(t *testing.T) {
	clearHostEnv(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	for _, tc := range []struct {
		alias, want string
	}{
		{"claude", HostClaude},
		{"claude-code", HostClaude},
		{"claude-cli", HostClaude},
		{"CLAUDE", HostClaude},
		{"opencode", HostOpenCode},
		{"opencode-cli", HostOpenCode},
		{"OPENCODE", HostOpenCode},
	} {
		if got := ResolveHost(tc.alias); got != tc.want {
			t.Fatalf("ResolveHost(%q) = %q, want %q", tc.alias, got, tc.want)
		}
	}

	// Bare ANTHROPIC_API_KEY must NOT trigger Claude detection.
	t.Setenv("ANTHROPIC_API_KEY", "sk-ant-bare")
	if got := ResolveHost("auto"); got != HostAntigravity {
		t.Fatalf("ResolveHost(auto) with bare ANTHROPIC_API_KEY = %q, want %q", got, HostAntigravity)
	}

	// Unsupported host error lists all canonical hosts.
	if _, err := resolveConfig(Options{Host: "bogus"}); err == nil || !strings.Contains(err.Error(), "auto|antigravity|codex|cursor|claude|opencode") {
		t.Fatalf("expected updated host usage error, got %v", err)
	}

	// Claude env markers and data dir precedence: CLAUDE_PLUGIN_DATA > CLAUDE_CONFIG_DIR > DefaultClaudeDataDir.
	for _, k := range []string{
		"CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CONFIG_DIR",
		"CLAUDE_PLUGIN_ROOT", "CLAUDE_PLUGIN_DATA", "CLAUDE_CODE_SESSION_ID",
	} {
		clearHostEnv(t)
		t.Setenv("HOME", home)
		t.Setenv(k, "1")
		if got := ResolveHost("auto"); got != HostClaude {
			t.Fatalf("ResolveHost(auto) with %s = %q, want %q", k, got, HostClaude)
		}
	}

	clearHostEnv(t)
	t.Setenv("HOME", home)
	wantClaudeDefault := filepath.Join(home, ".claude", "plugin_data", "claude-nectere")
	if got := ResolveDataDir(Options{Host: HostClaude}); got != wantClaudeDefault {
		t.Fatalf("ResolveDataDir(claude) = %q, want %q", got, wantClaudeDefault)
	}
	claudeCfg := filepath.Join(t.TempDir(), "claude-cfg")
	t.Setenv("CLAUDE_CONFIG_DIR", claudeCfg)
	wantClaudeCfg := filepath.Join(claudeCfg, "plugin_data", "claude-nectere")
	if got := ResolveDataDir(Options{Host: HostClaude}); got != wantClaudeCfg {
		t.Fatalf("ResolveDataDir(claude with CLAUDE_CONFIG_DIR) = %q, want %q", got, wantClaudeCfg)
	}
	claudePluginData := filepath.Join(t.TempDir(), "claude-plugin-data")
	t.Setenv("CLAUDE_PLUGIN_DATA", claudePluginData)
	if got := ResolveDataDir(Options{Host: HostClaude}); got != claudePluginData {
		t.Fatalf("ResolveDataDir(claude with CLAUDE_PLUGIN_DATA) = %q, want %q", got, claudePluginData)
	}

	// OpenCode env markers and data dir precedence: OPENCODE_CONFIG_DIR > XDG_DATA_HOME > DefaultOpenCodeDataDir.
	for _, k := range []string{
		"OPENCODE", "OPENCODE_CONFIG", "OPENCODE_CONFIG_DIR",
		"OPENCODE_CONFIG_CONTENT", "OPENCODE_CLIENT", "OPENCODE_SERVER_URL", "OPENCODE_BIN_PATH",
	} {
		clearHostEnv(t)
		t.Setenv("HOME", home)
		t.Setenv(k, "1")
		if got := ResolveHost("auto"); got != HostOpenCode {
			t.Fatalf("ResolveHost(auto) with %s = %q, want %q", k, got, HostOpenCode)
		}
	}

	clearHostEnv(t)
	t.Setenv("HOME", home)
	wantOCDefault := filepath.Join(home, ".local", "share", "opencode", "plugin_data", "opencode-nectere")
	if got := ResolveDataDir(Options{Host: HostOpenCode}); got != wantOCDefault {
		t.Fatalf("ResolveDataDir(opencode) = %q, want %q", got, wantOCDefault)
	}
	xdgData := filepath.Join(t.TempDir(), "xdg-data")
	t.Setenv("XDG_DATA_HOME", xdgData)
	wantOCXDG := filepath.Join(xdgData, "opencode", "plugin_data", "opencode-nectere")
	if got := ResolveDataDir(Options{Host: HostOpenCode}); got != wantOCXDG {
		t.Fatalf("ResolveDataDir(opencode with XDG_DATA_HOME) = %q, want %q", got, wantOCXDG)
	}
	ocCfg := filepath.Join(t.TempDir(), "oc-cfg")
	t.Setenv("OPENCODE_CONFIG_DIR", ocCfg)
	wantOCCfg := filepath.Join(ocCfg, "plugin_data", "opencode-nectere")
	if got := ResolveDataDir(Options{Host: HostOpenCode}); got != wantOCCfg {
		t.Fatalf("ResolveDataDir(opencode with OPENCODE_CONFIG_DIR) = %q, want %q", got, wantOCCfg)
	}

	// Precedence: Antigravity > Codex > Cursor > Claude > OpenCode.
	clearHostEnv(t)
	t.Setenv("HOME", home)
	t.Setenv("OPENCODE", "1")
	if got := ResolveHost("auto"); got != HostOpenCode {
		t.Fatalf("ResolveHost(auto) OpenCode = %q, want %q", got, HostOpenCode)
	}
	t.Setenv("CLAUDECODE", "1")
	if got := ResolveHost("auto"); got != HostClaude {
		t.Fatalf("ResolveHost(auto) Claude+OpenCode = %q, want %q", got, HostClaude)
	}
	t.Setenv("CURSOR_AGENT", "1")
	if got := ResolveHost("auto"); got != HostCursor {
		t.Fatalf("ResolveHost(auto) Cursor+Claude = %q, want %q", got, HostCursor)
	}

	// Plugin root marker detection for Claude and OpenCode.
	for _, rel := range []string{
		filepath.Join(".claude-plugin", "plugin.json"),
		filepath.Join("claude", ".claude-plugin", "plugin.json"),
		filepath.Join("plugins", "nectere.ts"),
		filepath.Join("opencode", "plugins", "nectere.ts"),
	} {
		root := filepath.Join(t.TempDir(), "bundle")
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", p, err)
		}
		if err := os.WriteFile(p, []byte("{}"), 0o644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
		if !hasPluginMarker(root) {
			t.Fatalf("expected hasPluginMarker(%q) for %s = true", root, rel)
		}
		if got := inferPluginRoot(HostClaude, filepath.Join(root, "bin", "dag-runner")); got != root {
			t.Fatalf("inferPluginRoot(%s) = %q, want %q", rel, got, root)
		}
	}

	clearHostEnv(t)
	t.Setenv("CLAUDE_PLUGIN_ROOT", "/tmp/claude-plugin-root")
	if got := inferPluginRoot(HostClaude, ""); got != "/tmp/claude-plugin-root" {
		t.Fatalf("inferPluginRoot(CLAUDE_PLUGIN_ROOT) = %q", got)
	}
	// Host-prioritized plugin root: Claude prefers CLAUDE_PLUGIN_ROOT over stale CURSOR_PLUGIN_ROOT.
	t.Setenv("CURSOR_PLUGIN_ROOT", "/tmp/stale-cursor-root")
	if got := inferPluginRoot(HostClaude, ""); got != "/tmp/claude-plugin-root" {
		t.Fatalf("inferPluginRoot(HostClaude with stale CURSOR_PLUGIN_ROOT) = %q, want /tmp/claude-plugin-root", got)
	}
	if got := inferPluginRoot(HostCursor, ""); got != "/tmp/stale-cursor-root" {
		t.Fatalf("inferPluginRoot(HostCursor with CLAUDE_PLUGIN_ROOT) = %q, want /tmp/stale-cursor-root", got)
	}
	t.Setenv("OPENCODE_NECTERE_ROOT", "/tmp/opencode-plugin-root")
	if got := inferPluginRoot(HostOpenCode, ""); got != "/tmp/opencode-plugin-root" {
		t.Fatalf("inferPluginRoot(HostOpenCode) = %q, want /tmp/opencode-plugin-root", got)
	}
	t.Setenv("CLAUDE_PLUGIN_ROOT", "")
	t.Setenv("CURSOR_PLUGIN_ROOT", "")
	if got := inferPluginRoot("", ""); got != "/tmp/opencode-plugin-root" {
		t.Fatalf("inferPluginRoot(OPENCODE_NECTERE_ROOT) = %q", got)
	}

	// Candidate isolation: explicit HostAntigravity skips Claude and OpenCode runtime paths.
	clearHostEnv(t)
	t.Setenv("HOME", home)
	t.Setenv("CLAUDE_PLUGIN_DATA", claudePluginData)
	t.Setenv("CLAUDE_CONFIG_DIR", claudeCfg)
	t.Setenv("OPENCODE_CONFIG_DIR", ocCfg)
	t.Setenv("XDG_DATA_HOME", xdgData)
	agCfg, err := resolveConfig(Options{Host: HostAntigravity})
	if err != nil {
		t.Fatalf("resolveConfig(antigravity): %v", err)
	}
	for _, cand := range agCfg.runtimeCandidates {
		for _, forbidden := range []string{"claude-nectere", "opencode-nectere", claudePluginData} {
			if strings.Contains(cand, forbidden) {
				t.Fatalf("HostAntigravity runtime candidates leaked %q path: %q", forbidden, cand)
			}
		}
	}
	claudeResCfg, err := resolveConfig(Options{Host: HostClaude})
	if err != nil || len(claudeResCfg.runtimeCandidates) == 0 || !strings.Contains(claudeResCfg.runtimeCandidates[0], filepath.Base(claudePluginData)) {
		t.Fatalf("unexpected HostClaude runtimeCandidates: cfg=%+v err=%v", claudeResCfg, err)
	}
	ocResCfg, err := resolveConfig(Options{Host: HostOpenCode})
	if err != nil || len(ocResCfg.runtimeCandidates) == 0 || !strings.Contains(ocResCfg.runtimeCandidates[0], "opencode-nectere") {
		t.Fatalf("unexpected HostOpenCode runtimeCandidates: cfg=%+v err=%v", ocResCfg, err)
	}
}

func TestEnsureRunning_ClaudeAndOpenCode_SanitizedEnvAndHostMismatch(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	for _, tc := range []struct {
		host     string
		cfgKey   string
		cfgVal   string
		mismatch string
	}{
		{HostClaude, "CLAUDE_CONFIG_DIR", filepath.Join(t.TempDir(), "claude-cfg"), HostOpenCode},
		{HostOpenCode, "OPENCODE_CONFIG_DIR", filepath.Join(t.TempDir(), "opencode-cfg"), HostClaude},
	} {
		t.Run(tc.host, func(t *testing.T) {
			clearHostEnv(t)
			dataDir := t.TempDir()
			envDump := filepath.Join(t.TempDir(), tc.host+"-child.env")
			t.Setenv("ANTIGRAVITY_SIDECAR_UI_TOKEN", "secret-master-ui")
			t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "secret-csrf")
			t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:9999")
			t.Setenv("CLAUDECODE", "1")
			t.Setenv("CLAUDE_CODE_ENTRYPOINT", "cli")
			t.Setenv("CLAUDE_CODE_SSE_PORT", "12345")
			t.Setenv("CLAUDE_CODE_SESSION_ID", "sess-parent")
			t.Setenv(tc.cfgKey, tc.cfgVal)

			opts := Options{
				Host:           tc.host,
				DataDir:        dataDir,
				RunnerPath:     exe,
				StartupTimeout: 10 * time.Second,
				StopTimeout:    3 * time.Second,
				HealthTimeout:  500 * time.Millisecond,
				ExtraEnv: []string{
					"NECTERE_DAEMON_TEST_HELPER=1",
					"NECTERE_TEST_ENV_DUMP_FILE=" + envDump,
				},
			}
			t.Cleanup(func() {
				_, _ = Stop(context.Background(), opts)
			})

			ctx := context.Background()
			rt, started, err := EnsureRunning(ctx, opts)
			if err != nil || !started {
				t.Fatalf("EnsureRunning(%s): started=%v err=%v", tc.host, started, err)
			}
			if rt.Host != tc.host || rt.PID <= 0 || rt.Port <= 0 {
				t.Fatalf("unexpected %s RuntimeInfo: %+v", tc.host, rt)
			}

			envBytes, err := os.ReadFile(envDump)
			if err != nil {
				t.Fatalf("read %s env dump: %v", tc.host, err)
			}
			envStr := string(envBytes)
			for _, forbidden := range []string{
				"ANTIGRAVITY_SIDECAR_UI_TOKEN=",
				"ANTIGRAVITY_CSRF_TOKEN=",
				"ANTIGRAVITY_LS_ADDRESS=",
				"CLAUDECODE=",
				"CLAUDE_CODE_ENTRYPOINT=",
				"CLAUDE_CODE_SSE_PORT=",
				"CLAUDE_CODE_SESSION_ID=",
			} {
				if strings.Contains(envStr, forbidden) {
					t.Fatalf("%s daemon inherited forbidden env %q", tc.host, forbidden)
				}
			}
			if !strings.Contains(envStr, "NECTERE_HOST="+tc.host) || !strings.Contains(envStr, tc.cfgKey+"="+tc.cfgVal) {
				t.Fatalf("%s daemon missing expected env entries: %s", tc.host, envStr)
			}

			for _, wrongHost := range []string{tc.mismatch, HostAntigravity, HostCursor} {
				if _, _, err := EnsureRunning(ctx, Options{
					Host:       wrongHost,
					DataDir:    dataDir,
					RunnerPath: exe,
				}); err == nil {
					t.Fatalf("expected host mismatch error when starting %s in active %s DataDir", wrongHost, tc.host)
				}
			}

			st, err := Status(ctx, opts)
			if err != nil || !st.Running || !st.Healthy || st.Host != tc.host {
				t.Fatalf("unexpected %s Status: st=%+v err=%v", tc.host, st, err)
			}

			stopped, err := Stop(ctx, opts)
			if err != nil || !stopped {
				t.Fatalf("Stop(%s): stopped=%v err=%v", tc.host, stopped, err)
			}
		})
	}
}

func TestResolveHost_ActiveLaunchMarkersBeforeAmbientVars(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{
			name: "codex_home_plus_claudecode",
			env:  map[string]string{"CODEX_HOME": "/tmp/codex", "CLAUDECODE": "1"},
			want: HostClaude,
		},
		{
			name: "cursor_api_key_plus_claudecode",
			env:  map[string]string{"CURSOR_API_KEY": "sk-cursor", "CLAUDECODE": "1"},
			want: HostClaude,
		},
		{
			name: "cursor_config_dir_plus_claude_plugin_root",
			env:  map[string]string{"CURSOR_CONFIG_DIR": "/tmp/cursor-cfg", "CLAUDE_PLUGIN_ROOT": "/tmp/claude-plugin"},
			want: HostClaude,
		},
		{
			name: "term_program_cursor_plus_claudecode",
			env:  map[string]string{"TERM_PROGRAM": "cursor", "CLAUDECODE": "1"},
			want: HostClaude,
		},
		{
			name: "nectere_runtime_file_plus_claudecode",
			env:  map[string]string{"NECTERE_RUNTIME_FILE": "/tmp/rt.json", "CLAUDECODE": "1"},
			want: HostClaude,
		},
		{
			name: "claude_config_dir_plus_codex_thread",
			env:  map[string]string{"CLAUDE_CONFIG_DIR": "/tmp/claude-cfg", "CODEX_THREAD_ID": "thr-1"},
			want: HostCodex,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearHostEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			if got := ResolveHost(HostAuto); got != tc.want {
				t.Fatalf("ResolveHost(auto) with %v = %q, want %q", tc.env, got, tc.want)
			}
		})
	}
}

func TestBuildDaemonEnv_UnconditionallyStripsClaudeCodeVars(t *testing.T) {
	for _, host := range []string{HostAntigravity, HostCodex, HostCursor, HostClaude, HostOpenCode, HostAgentPlugins} {
		t.Run(host, func(t *testing.T) {
			clearHostEnv(t)
			t.Setenv("CLAUDECODE", "1")
			t.Setenv("CLAUDE_CODE_ENTRYPOINT", "cli")
			t.Setenv("CLAUDE_CODE_SSE_PORT", "12345")
			t.Setenv("CLAUDE_CODE_SESSION_ID", "sess-parent")
			env := buildDaemonEnv(resolvedConfig{
				host:          host,
				dataDir:       t.TempDir(),
				pluginDataDir: t.TempDir(),
			})
			joined := "\n" + strings.Join(env, "\n") + "\n"
			for _, forbidden := range []string{
				"\nCLAUDECODE=",
				"\nCLAUDE_CODE_ENTRYPOINT=",
				"\nCLAUDE_CODE_SSE_PORT=",
				"\nCLAUDE_CODE_SESSION_ID=",
			} {
				if strings.Contains(joined, forbidden) {
					t.Fatalf("buildDaemonEnv(%s) leaked %q", host, strings.TrimSpace(forbidden))
				}
			}
		})
	}
}

func TestStaleReusedPID_DoesNotSignalUnrelatedProcessOrBlockRespawn(t *testing.T) {
	clearHostEnv(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	sleepPath, err := exec.LookPath("sleep")
	if err != nil {
		t.Skip("sleep binary unavailable")
	}

	// Spawn a benign unrelated process whose live PID simulates OS PID reuse.
	unrelated := exec.Command(sleepPath, "30")
	if err := unrelated.Start(); err != nil {
		t.Fatalf("start unrelated sleep process: %v", err)
	}
	unrelatedPID := unrelated.Process.Pid
	t.Cleanup(func() {
		_ = unrelated.Process.Kill()
		_ = unrelated.Wait()
	})

	dataDir := t.TempDir()
	rtPath := filepath.Join(dataDir, "runtime.json")
	writeStale := func() {
		staleRT := activeconv.RuntimeInfo{
			Port:      59997,
			Token:     "reused-pid-stale-tok",
			Host:      HostClaude,
			PID:       unrelatedPID,
			StartedAt: time.Now().UTC(),
		}
		raw, _ := json.Marshal(staleRT)
		if err := os.WriteFile(rtPath, raw, 0o600); err != nil {
			t.Fatalf("write stale runtime.json: %v", err)
		}
	}
	writeStale()

	opts := Options{
		Host:           HostClaude,
		DataDir:        dataDir,
		RunnerPath:     exe,
		StartupTimeout: 10 * time.Second,
		StopTimeout:    3 * time.Second,
		HealthTimeout:  200 * time.Millisecond,
		ExtraEnv:       []string{"NECTERE_DAEMON_TEST_HELPER=1"},
	}
	t.Cleanup(func() {
		_, _ = Stop(context.Background(), opts)
	})

	// 1. Status must NOT report an unrelated reused PID as running.
	st, err := Status(context.Background(), opts)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.Running || st.Healthy || st.Error == "" {
		t.Fatalf("expected stale non-running Status for reused PID %d, got %+v", unrelatedPID, st)
	}

	// 2. Stop must NOT signal the unrelated process, and must clean up stale runtime.json.
	stopped, err := Stop(context.Background(), opts)
	if err != nil || stopped {
		t.Fatalf("Stop on reused PID: stopped=%v err=%v, want (false, nil)", stopped, err)
	}
	if !isProcessAlive(unrelatedPID) {
		t.Fatalf("Stop killed unrelated process pid %d!", unrelatedPID)
	}
	if _, statErr := os.Stat(rtPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected stale runtime.json removed by Stop, stat err=%v", statErr)
	}

	// 3. EnsureRunning must clean up the stale reused-PID runtime.json and respawn a fresh daemon.
	writeStale()
	rt, started, err := EnsureRunning(context.Background(), opts)
	if err != nil || !started {
		t.Fatalf("EnsureRunning after reused PID: started=%v err=%v", started, err)
	}
	if rt.PID == unrelatedPID || rt.PID <= 0 || rt.Port == 59997 {
		t.Fatalf("expected fresh daemon runtime, got %+v", rt)
	}
	if !isProcessAlive(unrelatedPID) {
		t.Fatalf("EnsureRunning disturbed unrelated process pid %d!", unrelatedPID)
	}
}
