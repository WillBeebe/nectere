package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/harness/codex"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/server"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type fakeCodexTransport struct {
	inCh     chan []byte
	outCh    chan []byte
	closedCh chan struct{}
	once     sync.Once

	mu           sync.Mutex
	methods      []string
	threadParams map[string]any
	closed       atomic.Bool
}

func newFakeCodexTransport() *fakeCodexTransport {
	tr := &fakeCodexTransport{
		inCh:     make(chan []byte, 32),
		outCh:    make(chan []byte, 32),
		closedCh: make(chan struct{}),
	}
	go tr.serve()
	return tr
}

func (f *fakeCodexTransport) serve() {
	for {
		select {
		case <-f.closedCh:
			return
		case raw := <-f.inCh:
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params map[string]any  `json:"params"`
			}
			if json.Unmarshal(raw, &req) != nil {
				continue
			}
			f.mu.Lock()
			f.methods = append(f.methods, req.Method)
			if req.Method == "thread/start" {
				f.threadParams = req.Params
			}
			f.mu.Unlock()
			if len(req.ID) == 0 || string(req.ID) == "null" {
				continue
			}
			var result any
			switch req.Method {
			case "initialize":
				result = map[string]any{"userAgent": "codex-test"}
			case "thread/start":
				result = map[string]any{
					"thread": map[string]any{"id": "thr-driver-test"},
				}
			case "model/list":
				result = map[string]any{
					"data": []map[string]any{
						{"id": "gpt-5.2-codex", "displayName": "GPT-5.2 Codex", "isDefault": true},
					},
				}
			default:
				result = map[string]any{}
			}
			resp, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  result,
			})
			select {
			case f.outCh <- resp:
			case <-f.closedCh:
				return
			}
		}
	}
}

func (f *fakeCodexTransport) Send(ctx context.Context, payload []byte) error {
	select {
	case <-f.closedCh:
		return io.EOF
	default:
	}
	select {
	case f.inCh <- slices.Clone(payload):
		return nil
	case <-f.closedCh:
		return io.EOF
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *fakeCodexTransport) Receive(ctx context.Context) ([]byte, error) {
	select {
	case msg := <-f.outCh:
		return msg, nil
	case <-f.closedCh:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *fakeCodexTransport) Close() error {
	f.closed.Store(true)
	f.once.Do(func() {
		close(f.closedCh)
	})
	return nil
}

func TestParseRunnerFlags(t *testing.T) {
	opts, ver, err := parseRunnerFlags([]string{"--host=codex", "--daemon"})
	drReq(t, err == nil && !ver && opts.Host == harness.HostCodex && opts.Daemon, "opts=%+v ver=%t err=%v", opts, ver, err)

	opts, ver, err = parseRunnerFlags([]string{"--host", "antigravity"})
	drReq(t, err == nil && !ver && opts.Host == harness.HostAntigravity && !opts.Daemon, "opts=%+v ver=%t err=%v", opts, ver, err)

	opts, ver, err = parseRunnerFlags([]string{"--host", "agy"})
	drReq(t, err == nil && !ver && opts.Host == harness.HostAntigravity && !opts.Daemon, "agy opts=%+v ver=%t err=%v", opts, ver, err)

	opts, ver, err = parseRunnerFlags(nil)
	drReq(t, err == nil && !ver && opts.Host == harness.HostAuto, "default opts=%+v err=%v", opts, err)

	_, ver, err = parseRunnerFlags([]string{"--version"})
	drReq(t, err == nil && ver, "version flag failed: ver=%t err=%v", ver, err)

	_, _, err = parseRunnerFlags([]string{"--host=invalid-host"})
	drReq(t, err != nil && strings.Contains(err.Error(), "unsupported --host"), "expected invalid host error, got %v", err)
}

func TestResolveRunnerPaths_CodexAndAntigravity(t *testing.T) {
	tmp := t.TempDir()
	pluginRoot := filepath.Join(tmp, "plugin")
	drReq(t, os.MkdirAll(filepath.Join(pluginRoot, "codex", "agents"), 0o755) == nil, "mkdir codex/agents")
	drReq(t, os.MkdirAll(filepath.Join(pluginRoot, "agents"), 0o755) == nil, "mkdir agents")
	drReq(t, os.WriteFile(filepath.Join(pluginRoot, "plugin.json"), []byte(`{"name":"nectere"}`), 0o644) == nil, "write plugin.json")

	unsetTestEnvs(t, "PLUGIN_ROOT", "PLUGIN_DATA", "NECTERE_DATA_DIR", "ANTIGRAVITY_EXECUTABLE_DATA_DIR", "CODEX_HOME")
	codexHome := filepath.Join(tmp, "codex-home")
	t.Setenv("CODEX_HOME", codexHome)

	exeBin := filepath.Join(pluginRoot, "bin", "dag-runner")
	pr, dd, pd, ad := resolveRunnerPaths(harness.HostCodex, exeBin)
	drReq(t, pr == pluginRoot, "pluginRoot=%q want %q", pr, pluginRoot)
	wantCodexData := filepath.Join(codexHome, "plugin_data", "codex-nectere")
	drReq(t, dd == wantCodexData && pd == wantCodexData, "codex data=%q pluginData=%q want %q", dd, pd, wantCodexData)
	drReq(t, ad == filepath.Join(pluginRoot, "codex", "agents"), "codex agentsDir=%q", ad)

	unsetTestEnvs(t, "CODEX_HOME")
	t.Setenv("NECTERE_DATA_DIR", filepath.Join(tmp, "override-data"))
	_, ddOverride, _, _ := resolveRunnerPaths(harness.HostCodex, exeBin)
	drReq(t, ddOverride == filepath.Join(tmp, "override-data"), "override dataDir=%q", ddOverride)

	unsetTestEnvs(t, "NECTERE_DATA_DIR")
	sidecarExe := filepath.Join(pluginRoot, "sidecars", "dag_runner", "dag-runner")
	home := filepath.Join(tmp, "home")
	t.Setenv("HOME", home)
	prA, ddA, _, adA := resolveRunnerPaths(harness.HostAntigravity, sidecarExe)
	drReq(t, prA == pluginRoot, "antigravity pluginRoot=%q want %q", prA, pluginRoot)
	drReq(t, ddA == activeconv.DefaultSidecarDataDir(home), "antigravity dataDir=%q want %q", ddA, activeconv.DefaultSidecarDataDir(home))
	drReq(t, adA == filepath.Join(pluginRoot, "agents"), "antigravity agentsDir=%q", adA)
}

func TestOpenRuntimeDriver_AntigravityCodexOfflineAndServerRoutes(t *testing.T) {
	// 1. Registered drivers include both antigravity and codex via blank imports.
	reg := harness.Registered()
	drReq(t, slices.Contains(reg, harness.HostAntigravity) && slices.Contains(reg, harness.HostCodex), "registered=%v", reg)

	// 2. Antigravity degraded offline open + clean close.
	unsetTestEnvs(t, "ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN", "NECTERE_HOST")
	aDrv := openRuntimeDriver(context.Background(), harness.Config{Host: harness.HostAntigravity})
	drReq(t, aDrv != nil && aDrv.DriverMeta().Name == harness.HostAntigravity && !aDrv.DriverMeta().Connected, "antigravity meta=%+v", aDrv.DriverMeta())
	drReq(t, executionClient(aDrv) == nil, "unconfigured Antigravity must allow local offline enrollment")
	drReq(t, aDrv.Close() == nil, "antigravity Close")

	// 3. Codex offline fallback when codex binary is missing.
	offDrv := openRuntimeDriver(context.Background(), harness.Config{
		Host:     harness.HostCodex,
		CodexBin: filepath.Join(t.TempDir(), "missing-codex-bin"),
	})
	drReq(t, offDrv != nil && offDrv.DriverMeta().Name == harness.HostCodex && !offDrv.DriverMeta().Connected, "offline codex meta=%+v", offDrv.DriverMeta())
	drReq(t, executionClient(offDrv) == offDrv, "disconnected Codex must report live execution errors")
	_, offErr := offDrv.GetModels(context.Background())
	drReq(t, offErr != nil, "expected offline error from degraded driver")
	drReq(t, offDrv.Close() == nil, "offline codex Close")

	// 4. Codex live driver via harness.Open + AgentRegistry prompt resolution + /api/driver + runtime.json Host.
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	drReq(t, err == nil, "repoRoot: %v", err)
	dataDir := t.TempDir()
	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	drReq(t, err == nil, "swarm.NewManager: %v", err)
	defer sm.Close()
	drReq(t, sm.LoadAgentRegistry(repoRoot) == nil, "LoadAgentRegistry")

	var smRef atomic.Pointer[swarm.Manager]
	smRef.Store(sm)

	tr := newFakeCodexTransport()
	var _ codex.Transport = tr
	cDrv := openRuntimeDriver(context.Background(), harness.Config{
		Host:       harness.HostCodex,
		PluginRoot: repoRoot,
		DataDir:    dataDir,
		AgentsDir:  filepath.Join(repoRoot, "agents"),
		MCPURL:     "http://127.0.0.1:44444/mcp",
		AgentPromptResolver: func(agentName string) string {
			return resolveAgentPrompt(smRef.Load(), repoRoot, filepath.Join(repoRoot, "agents"), agentName)
		},
		Options: map[string]any{"transport": tr},
	})
	meta := cDrv.DriverMeta()
	drReq(t, meta.Name == harness.HostCodex && meta.Connected && meta.Capabilities.SupportsStreamableHTTPMCP, "codex meta=%+v", meta)
	drReq(t, executionClient(cDrv) == cDrv, "connected Codex must execute via its driver")

	// Exercise StartCascade -> thread/start with AgentRegistry prompt resolution.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	tid, err := cDrv.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:     "nexum-worker",
		WorkspaceURIs: []string{"file://" + dataDir},
	})
	drReq(t, err == nil && tid == "thr-driver-test", "StartCascade tid=%q err=%v", tid, err)

	tr.mu.Lock()
	methods := slices.Clone(tr.methods)
	tp := tr.threadParams
	tr.mu.Unlock()
	drReq(t, slices.Contains(methods, "initialize") && slices.Contains(methods, "thread/start"), "methods=%v", methods)
	devInst, _ := tp["developerInstructions"].(string)
	drReq(t, strings.Contains(devInst, "nexum-worker"), "expected AgentRegistry prompt for nexum-worker, got %q", devInst)

	// Verify Server exposes GET /api/driver alongside core swarm routes.
	srv := server.New(server.Config{
		PluginRoot: repoRoot,
		DataDir:    dataDir,
		Token:      "tok-drv",
		LS:         cDrv,
		Swarms:     sm,
	})
	defer srv.Close()

	req := httptest.NewRequest(http.MethodGet, "/api/driver", nil)
	req.Header.Set("X-Sidecar-Token", "tok-drv")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	drReq(t, rec.Code == http.StatusOK, "GET /api/driver status=%d body=%s", rec.Code, rec.Body.String())
	var gotMeta harness.Meta
	drReq(t, json.Unmarshal(rec.Body.Bytes(), &gotMeta) == nil, "decode /api/driver")
	drReq(t, gotMeta.Name == harness.HostCodex && gotMeta.Connected, "api/driver=%+v", gotMeta)

	// Verify core swarm route preservation on the same Server mux.
	swarmsReq := httptest.NewRequest(http.MethodGet, "/api/swarms", nil)
	swarmsReq.Header.Set("X-Sidecar-Token", "tok-drv")
	swarmsRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(swarmsRec, swarmsReq)
	drReq(t, swarmsRec.Code == http.StatusOK, "GET /api/swarms status=%d body=%s", swarmsRec.Code, swarmsRec.Body.String())

	// Verify MCP route is registered (rejects unauthenticated request with 401 instead of 404).
	mcpReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{}`))
	mcpRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(mcpRec, mcpReq)
	drReq(t, mcpRec.Code == http.StatusUnauthorized, "POST /mcp unauth=%d want 401", mcpRec.Code)

	// Verify RegisterDriverAndMCPRoutes is idempotent on a single ServeMux.
	customMux := http.NewServeMux()
	srv.RegisterDriverAndMCPRoutes(customMux)
	srv.RegisterDriverAndMCPRoutes(customMux)
	mcpRec2 := httptest.NewRecorder()
	customMux.ServeHTTP(mcpRec2, mcpReq)
	drReq(t, mcpRec2.Code == http.StatusUnauthorized, "idempotent customMux POST /mcp=%d", mcpRec2.Code)

	// Verify RuntimeInfo.Host round-trips through runtime.json.
	rt := mcp.RuntimeInfo{Port: 44444, Token: "tok-drv", Host: meta.Name, PID: os.Getpid(), StartedAt: time.Now().UTC()}
	rawRT, err := json.Marshal(rt)
	drReq(t, err == nil, "marshal RuntimeInfo: %v", err)
	rtPath := filepath.Join(dataDir, "runtime.json")
	writeRuntimeFile(rtPath, rawRT)
	t.Setenv("NECTERE_RUNTIME_FILE", rtPath)
	gotRT, _, err := activeconv.DiscoverRuntime()
	drReq(t, err == nil && gotRT.Host == harness.HostCodex, "DiscoverRuntime Host=%q err=%v", gotRT.Host, err)

	// Verify clean driver Close on shutdown.
	drReq(t, cDrv.Close() == nil, "codex driver Close")
	drReq(t, tr.closed.Load(), "expected fakeCodexTransport to be closed on driver Close")
}
