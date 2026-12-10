package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/nexumledger"
	"github.com/WillBeebe/nectere/internal/server"
	"github.com/WillBeebe/nectere/internal/swarm"
)

func main() {
	if len(os.Args) == 2 && (os.Args[1] == "--version" || os.Args[1] == "-version") {
		fmt.Printf("dag-runner %s\n", activeconv.BinaryVersion)
		return
	}
	bootStart := time.Now()

	portStr := os.Getenv("ANTIGRAVITY_SIDECAR_WEB_PORT")
	if portStr == "" {
		portStr = "0"
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		log.Fatalf("invalid ANTIGRAVITY_SIDECAR_WEB_PORT %q: %v", portStr, err)
	}

	token := os.Getenv("ANTIGRAVITY_SIDECAR_UI_TOKEN")
	if token == "" {
		var b [16]byte
		_, _ = rand.Read(b[:])
		token = hex.EncodeToString(b[:])
	}

	pluginRoot := os.Getenv("PLUGIN_ROOT")
	if pluginRoot == "" {
		exe, _ := os.Executable()
		// sidecars/dag_runner/dag-runner -> ../../
		pluginRoot = filepath.Clean(filepath.Join(filepath.Dir(exe), "..", ".."))
	}

	pluginDataDir := strings.TrimSpace(os.Getenv("PLUGIN_DATA"))
	dataDir := strings.TrimSpace(os.Getenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR"))
	if dataDir == "" {
		if pluginDataDir != "" {
			dataDir = pluginDataDir
		} else {
			home, _ := os.UserHomeDir()
			dataDir = activeconv.DefaultSidecarDataDir(home)
		}
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		log.Fatalf("create dataDir %q: %v", dataDir, err)
	}
	if pluginDataDir == "" {
		pluginDataDir = dataDir
	}
	if err := os.MkdirAll(pluginDataDir, 0o700); err != nil {
		log.Fatalf("create pluginDataDir %q: %v", pluginDataDir, err)
	}
	loadNectereEnvFiles(nectereEnvCandidatePaths(pluginDataDir, dataDir))

	// Load or create persisted 0600 HMAC key so binary restarts never invalidate
	// in-flight PreToolUse caller signatures.
	hmacKey, err := mcp.LoadOrCreateHMACKey(dataDir)
	if err != nil {
		log.Printf("[dag-runner] warning: load/create hmac key failed: %v (falling back to bearer token)", err)
		hmacKey = token
	}

	// Rotate previous runtime token into a 60s grace window across sidecar restarts.
	now := time.Now().UTC()
	prevRT := readPreviousRuntime(pluginDataDir, dataDir)
	prevToken, prevExpiresAt := mcp.RotateRuntimeTokens(prevRT, token, now)
	restarted := prevRT != nil && prevRT.PID > 0

	ls, err := lsclient.NewFromEnv()
	if err != nil {
		log.Printf("[dag-runner] warning: %v (starting in degraded offline mode)", err)
	}

	mgr, err := engine.NewManager(ls, dataDir)
	if err != nil {
		log.Fatalf("init DAG manager: %v", err)
	}

	vaultKey, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	if err != nil {
		log.Fatalf("load/create vault key: %v", err)
	}
	backendMode := strings.ToLower(strings.TrimSpace(os.Getenv(swarm.EnvStoreBackend)))
	if backendMode == "" {
		backendMode = swarm.StoreBackendSQLite
	}
	storeBackend, err := swarm.DefaultStoreBackendFromEnv(filepath.Join(dataDir, "swarms"), vaultKey)
	if err != nil {
		log.Fatalf("init store backend (%s=%q): %v", swarm.EnvStoreBackend, backendMode, err)
	}

	swarmMgr, err := swarm.NewManager(ls, dataDir, pluginDataDir, storeBackend)
	if err != nil {
		log.Fatalf("init Nexum swarm manager: %v", err)
	}
	if regErr := swarmMgr.LoadAgentRegistry(pluginRoot); regErr != nil {
		log.Printf("[dag-runner] warning: load agent registry from %q failed: %v", pluginRoot, regErr)
	}
	var comlinkBridge *comlinkbridge.Bridge
	if cbCfg, enabled := comlinkbridge.ConfigFromEnv(); enabled {
		cb, cbErr := comlinkbridge.Start(context.Background(), cbCfg, swarmMgr)
		if cbErr != nil {
			log.Printf("[dag-runner] warning: comlink bridge unavailable (%v); continuing without Comlink federation/escalation", cbErr)
		} else {
			comlinkBridge = cb
			gitRefRemote := strings.TrimSpace(os.Getenv(comlinkbridge.EnvComlinkGitRemote))
			log.Printf("[dag-runner] comlink_bridge connected number=%.16s... max_calls=%d owner_escalation=%v git_ref_remote=%q",
				cb.Number, cb.MaxCalls, cbCfg.OwnerContact != "", gitRefRemote)
		}
	}
	var closeOnce sync.Once
	shutdownSwarms := func(reason string) {
		closeOnce.Do(func() {
			t0 := time.Now()
			if comlinkBridge != nil {
				comlinkBridge.Close()
			}
			swarmMgr.FlushDirty()
			swarmMgr.Close()
			log.Printf("[dag-runner] swarm_shutdown reason=%s flush_close_ms=%d", reason, time.Since(t0).Milliseconds())
		})
	}
	defer shutdownSwarms("exit")
	mgr.SetSwarmManager(swarmMgr)

	var execIssuer *execauth.Issuer
	if iss, iErr := execauth.NewIssuer(hmacKey); iErr == nil {
		if prevToken != "" && !prevExpiresAt.IsZero() {
			iss.SetPreviousKey(prevToken, prevExpiresAt)
		}
		execIssuer = iss
		swarmMgr.SetExecAuthIssuer(execIssuer)
	} else {
		log.Printf("[dag-runner] warning: init NC-2 execauth issuer failed: %v", iErr)
	}

	mcpExec := &mcp.Executor{
		Swarms:                 swarmMgr,
		LS:                     ls,
		Token:                  token,
		HMACKey:                hmacKey,
		PreviousToken:          prevToken,
		PreviousTokenExpiresAt: prevExpiresAt,
		ExecAuth:               execIssuer,
	}

	srv := server.New(server.Config{
		PluginRoot:             pluginRoot,
		DataDir:                dataDir,
		Token:                  token,
		HMACKey:                hmacKey,
		PreviousToken:          prevToken,
		PreviousTokenExpiresAt: prevExpiresAt,
		LS:                     ls,
		Manager:                mgr,
		Swarms:                 swarmMgr,
		MCP:                    mcpExec,
	})

	// Bind strictly to 127.0.0.1 loopback (Antigravity Sidecar security invariant).
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		log.Fatalf("listen 127.0.0.1:%d: %v", port, err)
	}
	actualPort := ln.Addr().(*net.TCPAddr).Port
	_ = swarmMgr.SetSidecarURL(fmt.Sprintf("http://127.0.0.1:%d", actualPort))

	rt := mcp.RuntimeInfo{
		Port:                   actualPort,
		Token:                  token,
		PreviousToken:          prevToken,
		PreviousTokenExpiresAt: prevExpiresAt,
		HMACKey:                hmacKey,
		PID:                    os.Getpid(),
		PIDNamespaced:          os.Getpid() <= 2,
		StartedAt:              now,
	}
	rtBytes, err := json.MarshalIndent(rt, "", "  ")
	if err != nil {
		log.Fatalf("marshal runtime.json: %v", err)
	}
	writeRuntimeFile(filepath.Join(pluginDataDir, "runtime.json"), rtBytes)
	if filepath.Clean(pluginDataDir) != filepath.Clean(dataDir) {
		writeRuntimeFile(filepath.Join(dataDir, "runtime.json"), rtBytes)
	}

	httpSrv := &http.Server{
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// Watch binary mtime/size and optional .runtime_version file so local rebuilds
	// and decoupled BinFS/release promotions trigger a graceful WAL drain & restart.
	stopWatcher := make(chan struct{})
	var stopWatcherOnce sync.Once
	closeWatcher := func() { stopWatcherOnce.Do(func() { close(stopWatcher) }) }
	var shutdownOnce sync.Once
	shutdownDone := make(chan struct{})
	initiateShutdown := func(reason string, timeout time.Duration) {
		shutdownOnce.Do(func() {
			defer close(shutdownDone)
			closeWatcher()
			srv.Close()
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			_ = httpSrv.Shutdown(ctx)
			shutdownSwarms(reason)
		})
	}
	runtimeVersionPath := strings.TrimSpace(os.Getenv("NECTERE_RUNTIME_VERSION_FILE"))
	if runtimeVersionPath == "" && pluginRoot != "" {
		runtimeVersionPath = filepath.Join(pluginRoot, ".runtime_version")
	}
	go watchSelfBinary(stopWatcher, runtimeVersionPath, func() { initiateShutdown("binary_reload", 3*time.Second) })

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	go func() {
		select {
		case sig := <-sigCh:
			log.Printf("[dag-runner] shutdown_signal signal=%s", sig.String())
			initiateShutdown("signal:"+sig.String(), 5*time.Second)
		case <-shutdownDone:
		}
	}()

	bootMS := time.Since(bootStart).Milliseconds()
	prevPID := 0
	if prevRT != nil {
		prevPID = prevRT.PID
	}
	counts := swarmMgr.SwarmCounts()
	sqliteLayout := "n/a"
	if backendMode == swarm.StoreBackendSQLite {
		sqliteLayout = swarm.SQLiteLayoutFromEnv()
	}
	log.Printf("[dag-runner] listening on http://127.0.0.1:%d boot_ms=%d backend=%s sqlite_layout=%s restarted=%v prev_pid=%d token_rotated=%v active_swarms=%d total_swarms=%d (plugin=%s data=%s plugin_data=%s)",
		actualPort, bootMS, backendMode, sqliteLayout, restarted, prevPID, prevToken != "", counts.Active, counts.Total, pluginRoot, dataDir, pluginDataDir)
	if err := httpSrv.Serve(ln); err != nil && err != http.ErrServerClosed {
		closeWatcher()
		srv.Close()
		shutdownSwarms("serve_error")
		log.Fatalf("serve failed: %v", err)
	}
	initiateShutdown("server_closed", 5*time.Second)
	<-shutdownDone
}

func readPreviousRuntime(pluginDataDir, dataDir string) *mcp.RuntimeInfo {
	candidates := []string{filepath.Join(pluginDataDir, "runtime.json")}
	if filepath.Clean(pluginDataDir) != filepath.Clean(dataDir) {
		candidates = append(candidates, filepath.Join(dataDir, "runtime.json"))
	}
	var best *mcp.RuntimeInfo
	for _, p := range candidates {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var rt mcp.RuntimeInfo
		if json.Unmarshal(raw, &rt) == nil && rt.Token != "" {
			if best == nil || rt.StartedAt.After(best.StartedAt) {
				cp := rt
				best = &cp
			}
		}
	}
	return best
}

func writeRuntimeFile(path string, data []byte) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		logDiskErr("write_runtime_mkdir", path, err)
		return
	}
	tmp := fmt.Sprintf("%s.tmp.%d", path, os.Getpid())
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		logDiskErr("write_runtime_tmp", tmp, err)
		return
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		logDiskErr("write_runtime_rename", path, err)
	}
}

func logDiskErr(op, path string, err error) {
	if err == nil {
		return
	}
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.EROFS) || errors.Is(err, syscall.EIO) {
		log.Printf("[nectere/error] disk_error op=%s path=%q error=%q", op, path, err.Error())
		return
	}
	log.Printf("[dag-runner] warning: %s path=%q err=%v", op, path, err)
}

func watchSelfBinary(stop <-chan struct{}, runtimeVersionPath string, onTrigger func()) {
	exe := strings.TrimSpace(os.Getenv("NECTERE_WATCH_BINARY"))
	var exeErr error
	if exe == "" {
		exe, exeErr = os.Executable()
	}
	var initInfo os.FileInfo
	if exeErr == nil {
		initInfo, exeErr = os.Stat(exe)
	}
	initVer, initVerOK := readRuntimeVersionStamp(runtimeVersionPath)
	if exeErr != nil && !initVerOK {
		return
	}
	trigger := func() {
		if onTrigger != nil {
			onTrigger()
		}
	}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if exeErr == nil {
				cur, err := os.Stat(exe)
				if err == nil && (cur.ModTime() != initInfo.ModTime() || cur.Size() != initInfo.Size()) {
					log.Printf("[dag-runner] reload_trigger reason=binary_updated exe=%q old_size=%d new_size=%d old_mtime=%s new_mtime=%s",
						exe, initInfo.Size(), cur.Size(), initInfo.ModTime().UTC().Format(time.RFC3339), cur.ModTime().UTC().Format(time.RFC3339))
					trigger()
					return
				}
			}
			if runtimeVersionPath != "" {
				if curVer, ok := readRuntimeVersionStamp(runtimeVersionPath); ok && (!initVerOK || curVer != initVer) {
					log.Printf("[dag-runner] reload_trigger reason=runtime_version_updated path=%q old=%q new=%q",
						runtimeVersionPath, initVer, curVer)
					trigger()
					return
				}
			}
		}
	}
}

func readRuntimeVersionStamp(path string) (string, bool) {
	if strings.TrimSpace(path) == "" {
		return "", false
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", false
	}
	if len(raw) > 64 {
		raw = raw[:64]
	}
	line := strings.TrimSpace(strings.SplitN(string(raw), "\n", 2)[0])
	if line == "" {
		return "", false
	}
	return line, true
}

func nectereEnvCandidatePaths(pluginDataDir, dataDir string) []string {
	var paths []string
	seen := make(map[string]struct{}, 3)
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" {
			return
		}
		clean := filepath.Clean(p)
		if _, dup := seen[clean]; dup {
			return
		}
		seen[clean] = struct{}{}
		paths = append(paths, clean)
	}
	if pluginDataDir != "" {
		add(filepath.Join(pluginDataDir, "nectere.env"))
	}
	if dataDir != "" {
		add(filepath.Join(dataDir, "nectere.env"))
	}
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		add(filepath.Join(home, ".config", "antigravity", "hub.env"))
	}
	return paths
}

func isSafeNectereEnvKey(k string) bool {
	if !strings.HasPrefix(k, "NECTERE_") || len(k) <= len("NECTERE_") || len(k) > 96 {
		return false
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		if !((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

// loadNectereEnvFiles fills unset NECTERE_* environment variables from optional
// runtime env files (e.g. ~/.config/antigravity/hub.env or <pluginDataDir>/nectere.env)
// so binary hot-reloads pick up newly added Nectere settings without restarting
// the parent Antigravity hub service. Already-set process env vars always win.
func loadNectereEnvFiles(paths []string) {
	const maxEnvFileBytes = 64 * 1024
	hintTarget := "${PLUGIN_DATA}/nectere.env"
	if len(paths) > 0 && strings.TrimSpace(paths[0]) != "" {
		hintTarget = paths[0]
	}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			if errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM) {
				target := hintTarget
				if target == p {
					target = "${PLUGIN_DATA}/nectere.env"
				}
				log.Printf("[dag-runner] sandbox_hint: cannot read %s (%v); place NECTERE_* overrides in %s instead", p, err, target)
			}
			continue
		}
		if len(raw) == 0 {
			continue
		}
		if len(raw) > maxEnvFileBytes {
			raw = raw[:maxEnvFileBytes]
		}
		var loaded []string
		for _, rawLine := range strings.Split(string(raw), "\n") {
			line := strings.TrimSpace(rawLine)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			if strings.HasPrefix(line, "export ") {
				line = strings.TrimSpace(strings.TrimPrefix(line, "export "))
			}
			eq := strings.IndexByte(line, '=')
			if eq <= 0 {
				continue
			}
			key := strings.TrimSpace(line[:eq])
			if !isSafeNectereEnvKey(key) {
				continue
			}
			if _, exists := os.LookupEnv(key); exists {
				continue
			}
			val := strings.TrimSpace(line[eq+1:])
			if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
				val = val[1 : len(val)-1]
			}
			if val == "" {
				continue
			}
			if err := os.Setenv(key, val); err == nil {
				loaded = append(loaded, key)
			}
		}
		if len(loaded) > 0 {
			log.Printf("[dag-runner] loaded %d NECTERE_* env default(s) from %s: %s", len(loaded), p, strings.Join(loaded, ", "))
		}
	}
}
