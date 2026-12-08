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
	var comlinkBridge *comlinkbridge.Bridge
	if cbCfg, enabled := comlinkbridge.ConfigFromEnv(); enabled {
		cb, cbErr := comlinkbridge.Start(context.Background(), cbCfg, swarmMgr)
		if cbErr != nil {
			log.Printf("[dag-runner] warning: comlink bridge unavailable (%v); continuing without Comlink federation/escalation", cbErr)
		} else {
			comlinkBridge = cb
			log.Printf("[dag-runner] comlink_bridge connected number=%.16s... max_calls=%d owner_escalation=%v",
				cb.Number, cb.MaxCalls, cbCfg.OwnerContact != "")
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

	mcpExec := &mcp.Executor{
		Swarms:                 swarmMgr,
		LS:                     ls,
		Token:                  token,
		HMACKey:                hmacKey,
		PreviousToken:          prevToken,
		PreviousTokenExpiresAt: prevExpiresAt,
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
	// and staged runtime updates trigger a graceful WAL drain & restart.
	stopWatcher := make(chan struct{})
	var stopWatcherOnce sync.Once
	closeWatcher := func() { stopWatcherOnce.Do(func() { close(stopWatcher) }) }
	runtimeVersionPath := strings.TrimSpace(os.Getenv("NECTERE_RUNTIME_VERSION_FILE"))
	if runtimeVersionPath == "" && pluginRoot != "" {
		runtimeVersionPath = filepath.Join(pluginRoot, ".runtime_version")
	}
	go watchSelfBinary(stopWatcher, runtimeVersionPath, httpSrv, srv.Close, func() { shutdownSwarms("binary_reload") })

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		closeWatcher()
		log.Printf("[dag-runner] shutdown_signal signal=%s", sig.String())
		srv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
		shutdownSwarms("signal:" + sig.String())
	}()

	bootMS := time.Since(bootStart).Milliseconds()
	prevPID := 0
	if prevRT != nil {
		prevPID = prevRT.PID
	}
	counts := swarmMgr.SwarmCounts()
	log.Printf("[dag-runner] listening on http://127.0.0.1:%d boot_ms=%d backend=%s restarted=%v prev_pid=%d token_rotated=%v active_swarms=%d total_swarms=%d (plugin=%s data=%s plugin_data=%s)",
		actualPort, bootMS, backendMode, restarted, prevPID, prevToken != "", counts.Active, counts.Total, pluginRoot, dataDir, pluginDataDir)
	if err := httpSrv.Serve(ln); err != nil && err != http.ErrServerClosed {
		closeWatcher()
		shutdownSwarms("serve_error")
		log.Fatalf("serve failed: %v", err)
	}
	closeWatcher()
	shutdownSwarms("server_closed")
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

func watchSelfBinary(stop <-chan struct{}, runtimeVersionPath string, srv *http.Server, beforeShutdown func(), onReload func()) {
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
		if beforeShutdown != nil {
			beforeShutdown()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = srv.Shutdown(ctx)
		cancel()
		if onReload != nil {
			onReload()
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
