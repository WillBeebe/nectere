package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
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

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/harness/antigravity"
	"github.com/WillBeebe/nectere/v2/internal/harness/claude"
	"github.com/WillBeebe/nectere/v2/internal/harness/codex"
	"github.com/WillBeebe/nectere/v2/internal/harness/cursor"
	"github.com/WillBeebe/nectere/v2/internal/harness/opencode"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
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

	for _, host := range []string{"antigravity", "agy", harness.HostAntigravity} {
		opts, ver, err = parseRunnerFlags([]string{"--host", host})
		drReq(t, err == nil && !ver && opts.Host == harness.HostAntigravity && !opts.Daemon, "host=%q opts=%+v ver=%t err=%v", host, opts, ver, err)
	}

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

type stubDriverDecisionTransport struct{}

func (stubDriverDecisionTransport) Name() string { return "stub_driver_decisions" }

func (stubDriverDecisionTransport) CreateDecision(_ context.Context, _ decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	return decisions.CreateDecisionResponse{
		Answers: map[string]decisions.Answer{
			"cost_tier": {
				Choice:     &decisions.ChoiceAnswer{Choice: "standard"},
				Confidence: 0.95,
			},
		},
	}, nil
}

type noopRemoteBridge struct{}

func (noopRemoteBridge) ListRemoteSwarms(context.Context, string, swarm.RemoteSwarmListRequest) (swarm.RemoteSwarmListResult, error) {
	return swarm.RemoteSwarmListResult{}, nil
}

func (noopRemoteBridge) InitRemoteSwarm(context.Context, string, swarm.RemoteSwarmInitRequest) (swarm.RemoteSwarmInitResult, error) {
	return swarm.RemoteSwarmInitResult{}, nil
}

func (noopRemoteBridge) JoinRemoteSwarm(context.Context, string, swarm.JoinExternalMemberRequest) (swarm.JoinExternalMemberResult, error) {
	return swarm.JoinExternalMemberResult{}, nil
}

func (noopRemoteBridge) CallRemoteSwarmRPC(context.Context, string, swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
	return swarm.RemoteSwarmRPCResult{OK: true}, nil
}

func (noopRemoteBridge) WakeRemoteMember(context.Context, string, swarm.MemberWakeNotification) error {
	return nil
}

type noopRemoteDecisionEvaluator struct{}

func (noopRemoteDecisionEvaluator) EvaluateRemoteDecision(context.Context, string, decisions.PromptSpec, decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
	return decisions.SyncDecisionResult{DecisionID: "dec-noop-1"}, "stub_remote_eval", nil
}

func TestDagRunner_DecisionsAndRemoteAttachmentWiringAndShutdown(t *testing.T) {
	unsetTestEnvs(t, "NECTERE_JEV_MODE", "NECTERE_DECISIONS_MODE", "NECTERE_DECISIONS_DB", "NECTERE_JEV_DB", swarm.EnvStoreBackend)
	dataDir := t.TempDir()
	t.Setenv("NECTERE_DECISIONS_MODE", decisions.ModeShadow)
	t.Setenv("NECTERE_DECISIONS_DB", filepath.Join(dataDir, "decisions.sqlite"))
	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)

	engMgr, err := engine.NewManager(nil, dataDir)
	drReq(t, err == nil, "engine.NewManager: %v", err)
	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	drReq(t, err == nil, "swarm.NewManager: %v", err)
	t.Cleanup(func() { sm.Close() })

	runner := wireJevShadowRunner(dataDir, sm, engMgr)
	drReq(t, runner != nil, "expected non-nil ShadowRunner when NECTERE_DECISIONS_MODE=shadow")
	drReq(t, engMgr.JevRunner() == runner, "expected engine.Manager.JevRunner() wired")
	drReq(t, sm.JevRunner() == runner, "expected swarm.Manager.JevRunner() wired")
	drReq(t, sm.DecisionsRunner() == runner, "expected swarm.Manager.DecisionsRunner() wired")

	attStore := wireRemoteAttachmentStore(sm, dataDir)
	drReq(t, attStore != nil, "expected RemoteAttachmentStore initialized")
	drReq(t, attStore.Set(swarm.RemoteAttachment{
		LocalConvID:   "local-conv-att",
		SwarmID:       "swm-remote-att",
		RemoteSwarmID: "swm-remote-att",
		Peer:          "peer-att-1",
		MemberName:    "worker-1",
		Role:          swarm.RoleWorker,
		SessionToken:  "nst1.tok",
		HostKind:      harness.HostCodex,
	}) == nil, "persist RemoteAttachment")
	gotStore, sErr := sm.RemoteAttachmentStore()
	drReq(t, sErr == nil && gotStore == attStore, "expected swarm.Manager.RemoteAttachmentStore() wired")
	attPath := filepath.Join(dataDir, "remote_attachments.json")
	_, statErr := os.Stat(attPath)
	drReq(t, statErr == nil, "expected %s created on disk: %v", attPath, statErr)

	sm.SetRemoteControlBridge(noopRemoteBridge{})
	sm.SetRemoteDecisionEvaluator(noopRemoteDecisionEvaluator{})
	clearSwarmAndEngineRunners(sm, engMgr)
	closeJevShadowRunner(runner)

	drReq(t, sm.RemoteControlBridge() == nil, "expected RemoteControlBridge cleared on shutdown")
	drReq(t, sm.RemoteDecisionEvaluator() == nil, "expected RemoteDecisionEvaluator cleared on shutdown")
	drReq(t, sm.DecisionsRunner() == nil, "expected swarm.DecisionsRunner cleared on shutdown")
	drReq(t, sm.JevRunner() == nil, "expected swarm.JevRunner cleared on shutdown")
	drReq(t, engMgr.JevRunner() == nil, "expected engine.JevRunner cleared on shutdown")
}

func TestDagRunner_ComlinkStartupHookAndSwarmRPCHandler(t *testing.T) {
	unsetTestEnvs(t, swarm.EnvStoreBackend)
	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)

	dataDir := t.TempDir()
	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	drReq(t, err == nil, "swarm.NewManager: %v", err)
	defer sm.Close()

	snap, err := sm.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "DAG Runner Hook Swarm",
		GoalPurpose:       "Test Comlink startup wiring & verified OpSwarmRPC execution",
		CoordinatorConvID: "coord-conv-hook",
	})
	drReq(t, err == nil, "InitSwarm: %v", err)
	joinRes, err := sm.JoinExternalMember(context.Background(), swarm.JoinExternalMemberRequest{
		SwarmID:      snap.SwarmID,
		MemberName:   "ext-rpc-worker",
		Role:         swarm.RoleWorker,
		HostKind:     harness.HostCodex,
		Peer:         "peer-rpc-1",
		RemoteConvID: "ext-conv-hook",
		Brief:        "Remote worker calling MCP via OpSwarmRPC",
	})
	drReq(t, err == nil, "JoinExternalMember: %v", err)

	mcpExec := &mcp.Executor{
		Swarms:  sm,
		DataDir: dataDir,
		Token:   "tok-rpc-hook",
		HMACKey: "hmac-rpc-hook-secret",
	}
	decRunner, err := decisions.NewShadowRunner(decisions.Config{
		Mode:      decisions.ModeShadow,
		Transport: stubDriverDecisionTransport{},
		DBPath:    filepath.Join(dataDir, "hook_decisions.sqlite"),
	})
	drReq(t, err == nil && decRunner != nil, "decisions.NewShadowRunner: %v", err)

	var cbCreated *comlinkbridge.Bridge
	hookDone := make(chan struct{})
	lc := newComlinkLifecycle()
	lc.startAsync(true, comlinkbridge.Config{}, sm, func(ctx context.Context, _ comlinkbridge.Config, swarmMgr *swarm.Manager) (*comlinkbridge.Bridge, error) {
		cbCreated = comlinkbridge.StartWithClientOptions(ctx, nil, nil, "", swarmMgr, comlinkbridge.FederationOptions{
			DataDir:    dataDir,
			SelfNumber: "9001000000000001",
			HostLabel:  "agy-hub",
		})
		return cbCreated, nil
	}, func(cb *comlinkbridge.Bridge) {
		wireComlinkBridgeHandlers(cb, sm, mcpExec, decRunner)
		close(hookDone)
	})
	<-lc.bootDone
	<-hookDone

	drReq(t, cbCreated != nil, "expected Bridge initialized")
	drReq(t, cbCreated.DecisionsRunner() == decRunner, "expected cb.DecisionsRunner wired")
	drReq(t, sm.RemoteControlBridge() == cbCreated.Federation, "expected RemoteControlBridge wired to cb.Federation")
	drReq(t, sm.RemoteDecisionEvaluator() == cbCreated.Federation, "expected RemoteDecisionEvaluator wired to cb.Federation")

	// Verify the wired SwarmRPCHandler authenticates and executes nex_swarm_status via mcpExec,
	// stripping any spoofed _caller_* fields from params.
	rpcHandler := newComlinkSwarmRPCHandler(sm, mcpExec)
	meta := comlinkbridge.InboundMessageContext{PeerNumber: "peer-rpc-1"}
	for _, tc := range []struct{ method, params string }{
		{"mcp_nectere_nex_fari", `{"action":"inbox"}`},
		{"mcp_nectere_nex_codex", `{"action":"status"}`},
		{"nex_workspace", `{"Action":"scriptum_open","backend":"codex"}`},
		{"nex_workspace", `{"action":["scriptum_read"]}`},
	} {
		private, err := rpcHandler(context.Background(), meta, swarm.RemoteSwarmRPCRequest{
			SwarmID: snap.SwarmID, Method: tc.method, Params: json.RawMessage(tc.params),
		})
		drReq(t, err == nil && !private.OK && strings.Contains(private.Error, "local-only"), "%s must stay local: %v", tc.method, err)
	}
	params, err := json.Marshal(map[string]any{
		mcp.CallerSigField:  "spoofed-sig",
		mcp.CallerConvField: "spoofed-conv",
	})
	drReq(t, err == nil, "marshal RPC params: %v", err)

	rpcRes, err := rpcHandler(context.Background(), meta, swarm.RemoteSwarmRPCRequest{
		SwarmID:    snap.SwarmID,
		Method:     "nex_swarm_status",
		MemberName: joinRes.Member.Name,
		ConvID:     joinRes.ConvID,
		Params:     params,
	})
	drReq(t, err == nil && rpcRes.OK, "expected verified OpSwarmRPC nex_swarm_status OK, got res=%+v err=%v", rpcRes, err)
	var callRes mcp.CallResult
	drReq(t, json.Unmarshal(rpcRes.Result, &callRes) == nil && !callRes.IsError && len(callRes.Content) > 0,
		"expected CallResult JSON from mcpExec, got %s", string(rpcRes.Result))

	// Coordinator invocation from a remote initiator convID resolves to local CoordinatorConvID.
	coordRes, err := rpcHandler(context.Background(), meta, swarm.RemoteSwarmRPCRequest{
		SwarmID:    snap.SwarmID,
		Method:     "nex_swarm_status",
		MemberName: swarm.RoleCoordinator,
		ConvID:     "remote-initiator-conv",
		Params:     json.RawMessage(`{}`),
	})
	drReq(t, err == nil && coordRes.OK, "expected coordinator OpSwarmRPC OK, got %+v err=%v", coordRes, err)

	// Invalid MCP tool returns OK=false cleanly without dropping RPC error metadata.
	badRes, err := rpcHandler(context.Background(), meta, swarm.RemoteSwarmRPCRequest{
		SwarmID:    snap.SwarmID,
		Method:     "nex_nonexistent_tool",
		MemberName: swarm.RoleCoordinator,
		Params:     json.RawMessage(`{}`),
	})
	drReq(t, err == nil && !badRes.OK && badRes.Error != "", "expected error CallResult mapped to OK=false, got %+v err=%v", badRes, err)

	// Verify shutdown clears bridges and runners cleanly before closing ShadowRunner.
	lc.shutdownWith(func() {
		sm.SetRemoteControlBridge(nil)
		sm.SetRemoteDecisionEvaluator(nil)
		sm.FlushDirty()
		sm.Close()
		clearSwarmAndEngineRunners(sm, nil)
	})
	closeJevShadowRunner(decRunner)
	drReq(t, cbCreated.DecisionsRunner() == nil, "expected cb.DecisionsRunner cleared on close")
	drReq(t, sm.RemoteControlBridge() == nil, "expected RemoteControlBridge cleared on close")
	drReq(t, sm.RemoteDecisionEvaluator() == nil, "expected RemoteDecisionEvaluator cleared on close")
}

func TestDagRunner_ExecTokenResolverAllHosts(t *testing.T) {
	unsetTestEnvs(t, swarm.EnvStoreBackend)
	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)

	dataDir := t.TempDir()
	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	drReq(t, err == nil, "swarm.NewManager: %v", err)
	defer sm.Close()

	iss, err := execauth.NewIssuer("hmac-all-hosts-test-secret")
	drReq(t, err == nil, "execauth.NewIssuer: %v", err)
	sm.SetExecAuthIssuer(iss)

	snap, err := sm.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "All Hosts Exec Token Swarm",
		GoalPurpose:       "Verify ExecTokenResolver across codex/cursor/claude/opencode",
		CoordinatorConvID: "coord-all-hosts",
	})
	drReq(t, err == nil, "InitSwarm: %v", err)

	env, err := comlinkbridge.EnsureChildCoordinatorExecToken(sm, snap.SwarmID, snap.CoordinatorConvID, time.Hour)
	drReq(t, err == nil && env.ExecToken != "", "EnsureChildCoordinatorExecToken: %v", err)

	var smRef atomic.Pointer[swarm.Manager]
	for _, host := range []string{harness.HostCodex, harness.HostCursor, harness.HostClaude, harness.HostOpenCode} {
		t.Run(host, func(t *testing.T) {
			smRef.Store(nil)
			cfg := buildDriverConfig(host, "/plugin-root", dataDir, dataDir, "", "http://127.0.0.1:18080/mcp", "tok-"+host, "hmac-all-hosts-test-secret", &smRef)
			drReq(t, cfg.ExecTokenResolver != nil && cfg.ExecTokenResolver(snap.CoordinatorConvID) == "", "expected empty token before swarmMgrRef store")

			smRef.Store(sm)
			drReq(t, cfg.ExecTokenResolver(snap.CoordinatorConvID) == env.ExecToken,
				"host=%s expected resolved coordinator exec token, got %q", host, cfg.ExecTokenResolver(snap.CoordinatorConvID))
			drReq(t, cfg.ExecTokenResolver("conv-unknown") == "", "host=%s expected empty token for unknown conv", host)
		})
	}
}

func TestComlinkOperatorReadHandler_StripsCallerFieldsAndRejectsDecisionEval(t *testing.T) {
	dataDir := t.TempDir()
	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	drReq(t, err == nil, "swarm.NewManager: %v", err)
	defer sm.Close()

	tok := "tok-opread-test"
	hmacKey := "hmac-opread-test"
	exec := &mcp.Executor{
		Swarms:  sm,
		DataDir: dataDir,
		Token:   tok,
		HMACKey: hmacKey,
	}

	coord := "conv-opread-coord"
	initSig := activeconv.SignCaller(hmacKey, coord, 1, "nex_swarm_init")
	initRes := exec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"title":                    "Operator Read Test Swarm",
		"goal_purpose":             "Verify dag-runner newComlinkOperatorReadHandler",
		activeconv.CallerConvField: coord,
		activeconv.CallerStepField: 1,
		activeconv.CallerSigField:  initSig,
	})
	drReq(t, !initRes.IsError, "nex_swarm_init: %+v", initRes)
	snap, ok := initRes.StructuredContent.(*swarm.SwarmSnapshot)
	drReq(t, ok && snap != nil, "expected *swarm.SwarmSnapshot")

	handler := newComlinkOperatorReadHandler(exec)

	// 1. Rejects nex_decision_eval fail-closed.
	_, evalErr := handler(context.Background(), comlinkbridge.InboundMessageContext{}, comlinkbridge.OperatorReadRequest{
		SwarmID: snap.SwarmID,
		Method:  "nex_decision_eval",
		Params:  json.RawMessage(`{"question":"test"}`),
	})
	drReq(t, errors.Is(evalErr, comlinkbridge.ErrOperatorReadDenied), "expected ErrOperatorReadDenied for nex_decision_eval, got %v", evalErr)

	// 2. Rejects mutating methods even with spoofed _caller_* fields.
	_, mutErr := handler(context.Background(), comlinkbridge.InboundMessageContext{}, comlinkbridge.OperatorReadRequest{
		SwarmID: snap.SwarmID,
		Method:  "nex_task_create",
		Params: json.RawMessage(`{"name":"evil","_caller_conv_id":"` + coord + `","_caller_step_idx":2,"_caller_sig":"` +
			activeconv.SignCaller(hmacKey, coord, 2, "nex_task_create") + `"}`),
	})
	drReq(t, errors.Is(mutErr, comlinkbridge.ErrOperatorReadDenied), "expected ErrOperatorReadDenied for nex_task_create, got %v", mutErr)

	// 3. Executes allowlisted read-only methods even if spoofed _caller_* fields were sent (stripped cleanly).
	res, err := handler(context.Background(), comlinkbridge.InboundMessageContext{}, comlinkbridge.OperatorReadRequest{
		SwarmID: snap.SwarmID,
		Method:  "nex_swarm_status",
		Params: json.RawMessage(`{
			"_caller_conv_id":"spoof-evil",
			"_caller_step_idx":99,
			"_caller_sig":"bad-sig"
		}`),
	})
	drReq(t, err == nil && res.OK, "nex_swarm_status failed: err=%v res=%+v", err, res)

	// 4. JSON null params must not panic when assigning swarm_id.
	nullRes, nullErr := handler(context.Background(), comlinkbridge.InboundMessageContext{}, comlinkbridge.OperatorReadRequest{
		SwarmID: snap.SwarmID,
		Method:  "nex_swarm_status",
		Params:  json.RawMessage(`null`),
	})
	drReq(t, nullErr == nil && nullRes.OK, "nex_swarm_status with null params failed: err=%v res=%+v", nullErr, nullRes)

	// 5. nex_blackboard_query succeeds via OperatorReadHandler.
	bbRes, bbErr := handler(context.Background(), comlinkbridge.InboundMessageContext{}, comlinkbridge.OperatorReadRequest{
		SwarmID: snap.SwarmID,
		Method:  "nex_blackboard_query",
		Params:  json.RawMessage(`{}`),
	})
	drReq(t, bbErr == nil && bbRes.OK, "nex_blackboard_query failed: err=%v res=%+v", bbErr, bbRes)

	// 6. nex_worker_manage(Action=models) succeeds via OperatorReadHandler when LS is present.
	exec.LS = &wakeWiringMockDriver{}
	modRes, modErr := handler(context.Background(), comlinkbridge.InboundMessageContext{}, comlinkbridge.OperatorReadRequest{
		Method: "nex_worker_manage",
		Params: json.RawMessage(`{"Action":"models"}`),
	})
	drReq(t, modErr == nil && modRes.OK, "nex_worker_manage(Action=models) failed: err=%v res=%+v", modErr, modRes)
}

type wakeWiringMockDriver struct {
	sent     atomic.Int64
	canceled atomic.Int64
	closed   atomic.Int64
}

func (m *wakeWiringMockDriver) DriverMeta() harness.Meta { return harness.Meta{Name: "codex"} }
func (m *wakeWiringMockDriver) Close() error {
	m.closed.Add(1)
	return nil
}
func (m *wakeWiringMockDriver) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return nil, nil
}
func (m *wakeWiringMockDriver) ResolveModel(context.Context, string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{}, nil
}
func (m *wakeWiringMockDriver) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	return "", nil
}
func (m *wakeWiringMockDriver) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	m.sent.Add(1)
	return nil
}
func (m *wakeWiringMockDriver) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}
func (m *wakeWiringMockDriver) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return nil, nil
}
func (m *wakeWiringMockDriver) GetCascadeTrajectory(context.Context, string) (*lsclient.TrajectorySnapshot, error) {
	return nil, nil
}
func (m *wakeWiringMockDriver) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (m *wakeWiringMockDriver) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (m *wakeWiringMockDriver) CancelCascadeInvocation(context.Context, string, bool) error {
	m.canceled.Add(1)
	return nil
}
func (m *wakeWiringMockDriver) GetTranscript(context.Context, string) (*harness.Transcript, error) {
	return &harness.Transcript{}, nil
}
func (m *wakeWiringMockDriver) GetTranscriptTail(context.Context, string, int) (*harness.Transcript, error) {
	return &harness.Transcript{}, nil
}

func readRunnerSSEEvent(t *testing.T, r *bufio.Reader, timeout time.Duration) (event, data string) {
	t.Helper()
	type res struct {
		line string
		err  error
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ch := make(chan res, 1)
		go func() {
			l, err := r.ReadString('\n')
			ch <- res{l, err}
		}()
		select {
		case got := <-ch:
			if got.err != nil {
				t.Fatalf("SSE read: %v", got.err)
			}
			line := strings.TrimRight(got.line, "\r\n")
			if line == "" {
				if event != "" || data != "" {
					return event, data
				}
				continue
			}
			if strings.HasPrefix(line, ":") {
				continue
			}
			if v, ok := strings.CutPrefix(line, "event:"); ok {
				event = strings.TrimSpace(v)
			} else if v, ok := strings.CutPrefix(line, "data:"); ok {
				data = strings.TrimSpace(v)
			}
		case <-time.After(time.Until(deadline)):
			t.Fatalf("timed out waiting for SSE event")
		}
	}
	t.Fatalf("timed out waiting for complete SSE event")
	return "", ""
}

func TestInteractiveWakeWiring_PreManagerHubSharedClientAndShutdown(t *testing.T) {
	base := &wakeWiringMockDriver{}
	wakeHub, sharedLS, executionLS := prepareInteractiveWakeClients(base)
	drReq(t, wakeHub != nil && sharedLS != nil && executionLS == sharedLS, "expected one hub and shared decorated client")

	if _, ok := sharedLS.(harness.Driver); !ok {
		t.Fatal("shared LS must preserve harness.Driver")
	}
	if _, ok := sharedLS.(harness.TranscriptProvider); !ok {
		t.Fatal("shared LS must preserve harness.TranscriptProvider")
	}
	if _, ok := sharedLS.(harness.TailTranscriptProvider); !ok {
		t.Fatal("shared LS must preserve harness.TailTranscriptProvider")
	}
	if _, ok := sharedLS.(lsclient.ModelStatusProvider); ok {
		t.Fatal("shared LS must NOT fabricate unimplemented lsclient.ModelStatusProvider")
	}

	dataDir := t.TempDir()
	engMgr, err := engine.NewManager(executionLS, dataDir)
	drReq(t, err == nil, "engine.NewManager: %v", err)
	sm, err := swarm.NewManager(executionLS, dataDir, dataDir, nil)
	drReq(t, err == nil, "swarm.NewManager: %v", err)
	defer sm.Close()

	mcpExec := &mcp.Executor{
		Swarms:  sm,
		LS:      sharedLS,
		DataDir: dataDir,
		Token:   "tok-wake",
	}
	srv := server.New(server.Config{
		PluginRoot:       t.TempDir(),
		DataDir:          dataDir,
		Token:            "tok-wake",
		LS:               sharedLS,
		InteractiveWakes: wakeHub,
		Manager:          engMgr,
		Swarms:           sm,
		MCP:              mcpExec,
	})
	t.Cleanup(srv.Close)

	drReq(t, srv.WrapLSWithInteractiveWakes(sharedLS) == sharedLS, "server must share injected wake hub without double-wrapping")

	// Verify headless fallback delivers strictly once when no SSE wake subscriber is connected.
	err = executionLS.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
		CascadeID: "conv-no-sub",
		Prompt:    "hello",
	})
	drReq(t, err == nil && base.sent.Load() == 1, "expected single fallback to base driver, err=%v sent=%d", err, base.sent.Load())

	// Start real test HTTP server with wake SSE subscriber and verify interception.
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/api/sessions/conv-sse-live/wakes", nil)
	drReq(t, err == nil, "NewRequest: %v", err)
	req.Header.Set("X-Sidecar-Token", "tok-wake")
	resp, err := http.DefaultClient.Do(req)
	drReq(t, err == nil && resp.StatusCode == http.StatusOK, "SSE connect failed: resp=%v err=%v", resp, err)
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	connLine, err := reader.ReadString('\n')
	drReq(t, err == nil && strings.HasPrefix(connLine, ": connected"), "expected : connected, got %q err=%v", connLine, err)

	// Send wake -> intercepted and NOT forwarded to base headless SendUserCascadeMessage (times out if unacked).
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	wakeErr := executionLS.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID:       "conv-sse-live",
		Prompt:          "interactive wake",
		ClientMessageID: "cmsg-dag-1",
	})
	drReq(t, errors.Is(wakeErr, context.DeadlineExceeded), "expected timeout error from interactive wake interception, got %v", wakeErr)
	drReq(t, base.sent.Load() == 1, "base headless SendUserCascadeMessage must NOT run when SSE subscriber attached")
	evName, _ := readRunnerSSEEvent(t, reader, time.Second)
	drReq(t, evName == "wake", "expected timed-out wake frame, got %q", evName)

	// Send wake and ack via HTTP -> succeeds without calling base.
	ackErrCh := make(chan error, 1)
	go func() {
		ackErrCh <- sharedLS.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
			CascadeID:       "conv-sse-live",
			Prompt:          "acked wake",
			ClientMessageID: "cmsg-dag-ack",
		})
	}()
	evName, rawData := readRunnerSSEEvent(t, reader, time.Second)
	drReq(t, evName == "wake", "expected ack wake frame, got %q", evName)
	var wakeEv struct {
		ID string `json:"id"`
	}
	drReq(t, json.Unmarshal([]byte(rawData), &wakeEv) == nil && wakeEv.ID != "", "decode wake id: %s", rawData)
	ackReq, err := http.NewRequest(http.MethodPost, ts.URL+"/api/sessions/conv-sse-live/wakes/"+wakeEv.ID+"/ack", nil)
	drReq(t, err == nil, "NewRequest ack: %v", err)
	ackReq.Header.Set("X-Sidecar-Token", "tok-wake")
	ackResp, err := http.DefaultClient.Do(ackReq)
	drReq(t, err == nil && ackResp.StatusCode == http.StatusOK, "POST ack failed: resp=%v err=%v", ackResp, err)
	ackResp.Body.Close()
	drReq(t, <-ackErrCh == nil, "acked wake must succeed")
	drReq(t, base.sent.Load() == 1, "acked wake must not reach base")

	// Cancel routes through interactive SSE when attached.
	drReq(t, executionLS.CancelCascadeInvocation(context.Background(), "conv-sse-live", true) == nil, "interactive cancel")
	cancelEv, _ := readRunnerSSEEvent(t, reader, time.Second)
	drReq(t, cancelEv == "cancel" && base.canceled.Load() == 0, "expected SSE cancel without base cancel, ev=%q baseCanceled=%d", cancelEv, base.canceled.Load())

	// Server owns hub shutdown and does not close the underlying driver; runner closes driver once.
	srv.Close()
	drReq(t, base.closed.Load() == 0, "srv.Close() must not close driver")

	closedReq, err := http.NewRequest(http.MethodGet, ts.URL+"/api/sessions/conv-sse-live/wakes", nil)
	drReq(t, err == nil, "NewRequest after close: %v", err)
	closedReq.Header.Set("X-Sidecar-Token", "tok-wake")
	closedResp, err := http.DefaultClient.Do(closedReq)
	drReq(t, err == nil && closedResp.StatusCode == http.StatusServiceUnavailable, "expected 503 after srv.Close(), got resp=%v err=%v", closedResp, err)
	closedResp.Body.Close()

	drReq(t, base.Close() == nil && base.closed.Load() == 1, "driver must be closed once")
}

func assertDriverCapsExact(t *testing.T, label string, base, got lsclient.API) {
	t.Helper()
	eq := func(name string, want, have bool) {
		t.Helper()
		if want != have {
			t.Fatalf("%s: %s=%v, want %v", label, name, have, want)
		}
	}
	_, wDrv := base.(harness.Driver)
	_, gDrv := got.(harness.Driver)
	eq("Driver", wDrv, gDrv)
	_, wTP := base.(harness.TranscriptProvider)
	_, gTP := got.(harness.TranscriptProvider)
	eq("TranscriptProvider", wTP, gTP)
	_, wTTP := base.(harness.TailTranscriptProvider)
	_, gTTP := got.(harness.TailTranscriptProvider)
	eq("TailTranscriptProvider", wTTP, gTTP)
	_, wTUP := base.(lsclient.TokenUsageProvider)
	_, gTUP := got.(lsclient.TokenUsageProvider)
	eq("TokenUsageProvider", wTUP, gTUP)
	_, wSSP := base.(lsclient.SessionStateProvider)
	_, gSSP := got.(lsclient.SessionStateProvider)
	eq("SessionStateProvider", wSSP, gSSP)
	_, wFTP := base.(lsclient.FreshTrajectoriesProvider)
	_, gFTP := got.(lsclient.FreshTrajectoriesProvider)
	eq("FreshTrajectoriesProvider", wFTP, gFTP)
	_, wMCI := base.(lsclient.ModelsCacheInvalidator)
	_, gMCI := got.(lsclient.ModelsCacheInvalidator)
	eq("ModelsCacheInvalidator", wMCI, gMCI)
	_, wRLH := base.(lsclient.RateLimitHookSetter)
	_, gRLH := got.(lsclient.RateLimitHookSetter)
	eq("RateLimitHookSetter", wRLH, gRLH)
	_, wMSP := base.(lsclient.ModelStatusProvider)
	_, gMSP := got.(lsclient.ModelStatusProvider)
	eq("ModelStatusProvider", wMSP, gMSP)
}

func TestInteractiveWakeWiring_AllSixDriversExactCapabilities(t *testing.T) {
	drivers := []struct {
		name        string
		drv         harness.Driver
		wantNilExec bool
	}{
		{"antigravity", antigravity.New(nil), true},
		{"antigravity_online", antigravity.New(&lsclient.Client{}), false},
		{"codex", codex.New(nil), false},
		{"claude", claude.New(nil), false},
		{"cursor", cursor.New(nil), false},
		{"opencode", opencode.New(nil), false},
		{"offline", newOfflineDriver(harness.HostAntigravity), false},
	}
	for _, tc := range drivers {
		t.Run(tc.name, func(t *testing.T) {
			defer tc.drv.Close()

			wakeHub, sharedLS, executionLS := prepareInteractiveWakeClients(tc.drv)
			srv := server.New(server.Config{
				PluginRoot:       t.TempDir(),
				DataDir:          t.TempDir(),
				Token:            "tok-all-drv",
				LS:               sharedLS,
				InteractiveWakes: wakeHub,
			})
			defer srv.Close()

			assertDriverCapsExact(t, tc.name+"/shared", tc.drv, sharedLS)
			drReq(t, srv.WrapLSWithInteractiveWakes(sharedLS) == sharedLS, "%s: expected idempotent injected hub wrap", tc.name)

			if tc.wantNilExec {
				drReq(t, executionLS == nil, "%s: offline Antigravity must keep nil execution client", tc.name)
			} else {
				drReq(t, executionLS == sharedLS, "%s: execution client must share decorated client", tc.name)
				assertDriverCapsExact(t, tc.name+"/exec", tc.drv, executionLS)
			}
		})
	}
}

func TestResolveAgentPluginsWorkerHost(t *testing.T) {
	clearHostIndicators := func(t *testing.T) {
		t.Helper()
		for _, k := range []string{
			harness.EnvHost, "NECTERE_WORKER_HOST",
			"ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_SIDECAR_UI_TOKEN",
			"ANTIGRAVITY_EXECUTABLE_DATA_DIR", "NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE",
			"CODEX_THREAD_ID", "CODEX_SANDBOX", "CODEX_APP_SERVER_URL", "CODEX_CI", "CODEX_MANAGED_BY_NPM", "CODEX_HOME",
			"CURSOR_AGENT", "CURSOR_CLI", "CURSOR_TRACE_ID", "CURSOR_CONFIG_DIR", "CURSOR_INVOKED_AS", "CURSOR_API_KEY", "TERM_PROGRAM",
			"CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CONFIG_DIR", "CLAUDE_PLUGIN_ROOT", "CLAUDE_PLUGIN_DATA", "CLAUDE_CODE_SESSION_ID",
			"OPENCODE", "OPENCODE_CONFIG", "OPENCODE_CONFIG_DIR", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CLIENT", "OPENCODE_SERVER_URL", "OPENCODE_BIN_PATH",
			"NECTERE_VERTEX_MAAS_ENDPOINT", "VERTEX_MAAS_ENDPOINT",
		} {
			t.Setenv(k, "")
		}
	}

	t.Run("explicit_non_agent_plugins_unchanged", func(t *testing.T) {
		clearHostIndicators(t)
		drReq(t, resolveAgentPluginsWorkerHost(harness.HostClaude) == harness.HostClaude, "expected passthrough for native host")
	})

	t.Run("explicit_worker_host_wins", func(t *testing.T) {
		clearHostIndicators(t)
		t.Setenv(harness.EnvHost, "agent-plugins")
		t.Setenv("NECTERE_WORKER_HOST", "claude-code")
		drReq(t, resolveAgentPluginsWorkerHost("agent-plugins") == harness.HostClaude, "expected NECTERE_WORKER_HOST to resolve to claude")
	})

	t.Run("auto_detects_codex_even_with_nectere_host_agent_plugins", func(t *testing.T) {
		clearHostIndicators(t)
		t.Setenv(harness.EnvHost, "agent-plugins")
		t.Setenv("CODEX_CI", "1")
		got := resolveAgentPluginsWorkerHost("agent-plugins")
		drReq(t, got == harness.HostCodex, "got %q, want %q", got, harness.HostCodex)
		drReq(t, os.Getenv(harness.EnvHost) == "agent-plugins", "NECTERE_HOST must remain agent-plugins after detection")

		drvCfg := buildDriverConfig(got, t.TempDir(), t.TempDir(), t.TempDir(), "", "http://127.0.0.1:0/mcp", "tok", "hmac", &atomic.Pointer[swarm.Manager]{})
		drv := openRuntimeDriver(context.Background(), drvCfg)
		defer drv.Close()
		drReq(t, drv.DriverMeta().Name == harness.HostCodex, "driver = %q, want real %s driver (not offline)", drv.DriverMeta().Name, harness.HostCodex)
	})

	t.Run("auto_keyword_in_worker_host_detects_opencode", func(t *testing.T) {
		clearHostIndicators(t)
		t.Setenv(harness.EnvHost, "agent-plugins")
		t.Setenv("NECTERE_WORKER_HOST", "auto")
		t.Setenv("OPENCODE", "1")
		got := resolveAgentPluginsWorkerHost("agent-plugins")
		drReq(t, got == harness.HostOpenCode, "got %q, want %q", got, harness.HostOpenCode)
	})
}
