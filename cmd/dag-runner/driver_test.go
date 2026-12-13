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
	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/execauth"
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
