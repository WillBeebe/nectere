package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/fabricaadmit"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	turnloopbootstrap "github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

func TestDagRunnerTurnLoop_DefaultLiveAndExplicitDisableRollback(t *testing.T) {
	dataDir := t.TempDir()

	// 1. Default posture on main (empty env) activates live (never shadow mode):
	//    managed compute when Linux confinement is available, reasoning-only otherwise.
	defaultCfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-default-live", func(string) string { return "" })
	if err != nil {
		t.Fatalf("loadDagRunnerTurnLoopConfig default-live: %v", err)
	}
	if !defaultCfg.Active() || defaultCfg.ShadowMode {
		t.Fatalf("expected Active=true ShadowMode=false on default-live main, got %+v", defaultCfg)
	}

	// 2. Explicit NECTERE_TURNLOOP_ENABLE=0 performs clean §8.4 rollback (zero activation).
	envMap := map[string]string{turnloopbootstrap.EnvEnable: "0"}
	getenv := func(k string) string { return envMap[k] }

	cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-explicit-off", getenv)
	if err != nil {
		t.Fatalf("loadDagRunnerTurnLoopConfig explicit off: %v", err)
	}
	if cfg.Enabled || cfg.ReasoningOnly || cfg.Active() {
		t.Fatalf("expected disabled cfg when NECTERE_TURNLOOP_ENABLE=0, got %+v", cfg)
	}

	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer sm.Close()

	stack, _, err := startDagRunnerTurnLoop(context.Background(), sm, dataDir, cfg, nil)
	if err != nil {
		t.Fatalf("startDagRunnerTurnLoop default off: %v", err)
	}
	if stack != nil {
		t.Fatalf("expected nil stack when disabled")
	}
	if !canStartDagRunnerExchangeServe(stack) {
		t.Fatalf("disabled stack must preserve legacy exchange serve gating")
	}
	if sm.TurnLoop() != nil {
		t.Fatalf("default-off must not enable TurnLoop on swarm.Manager")
	}

	// Verify UI endpoint serves clean disabled read-only zero-state.
	swSnap, err := sm.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Default Off Swarm",
		GoalPurpose:       "Verify disabled decision cards response",
		CoordinatorConvID: "conv-default-off",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	srv := server.New(server.Config{
		DataDir: dataDir,
		Token:   "test-token",
		Swarms:  sm,
	})
	defer srv.Close()

	req := httptest.NewRequest(http.MethodGet, "/api/swarms/"+swSnap.SwarmID+"/decision-cards", nil)
	req.Header.Set("Authorization", "Bearer test-token")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET decision-cards status=%d body=%s", rec.Code, rec.Body.String())
	}
	var payload server.DecisionCardsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode decision-cards: %v", err)
	}
	if payload.Available || !payload.ReadOnly {
		t.Fatalf("expected available=false read_only=true when disabled, got %+v", payload)
	}
}

func TestDagRunnerTurnLoop_FailClosedOnOverlapGPUShadowAndTestDouble(t *testing.T) {
	dataDir := t.TempDir()
	wsDir := t.TempDir()

	baseEnv := map[string]string{
		turnloopbootstrap.EnvEnable:          "1",
		turnloopbootstrap.EnvCPUMilli:        "4000",
		turnloopbootstrap.EnvMemoryMiB:       "4096",
		turnloopbootstrap.EnvParentCPUMilli:  "8000",
		turnloopbootstrap.EnvParentMemoryMiB: "8192",
		turnloopbootstrap.EnvWorkspaces:      wsDir,
		turnloopbootstrap.EnvEnforcementMode: string(contract.EnforcementCgroupV2SystemdBwrap),
	}
	cloneEnv := func(overrides map[string]string) func(string) string {
		m := make(map[string]string, len(baseEnv)+len(overrides))
		for k, v := range baseEnv {
			m[k] = v
		}
		for k, v := range overrides {
			m[k] = v
		}
		return func(k string) string { return m[k] }
	}

	cases := []struct {
		name      string
		overrides map[string]string
		wantErr   error
	}{
		{
			name:      "shadow mode forbidden",
			overrides: map[string]string{turnloopbootstrap.EnvShadowMode: "true"},
			wantErr:   turnloopbootstrap.ErrShadowModeForbidden,
		},
		{
			name:      "gpu advertising forbidden",
			overrides: map[string]string{turnloopbootstrap.EnvGPUCaps: "nvidia-a100:1"},
			wantErr:   turnloopbootstrap.ErrUnsupportedGPUAdvertising,
		},
		{
			name:      "test double forbidden",
			overrides: map[string]string{turnloopbootstrap.EnvEnforcementMode: string(contract.EnforcementTestDouble)},
			wantErr:   turnloopbootstrap.ErrProductionTestDoubleForbidden,
		},
		{
			name:      "legacy fabrica inventory overlap rejected",
			overrides: map[string]string{fabricaadmit.InventoryEnv: filepath.Join(dataDir, "inv.json")},
			wantErr:   turnloopbootstrap.ErrInventoryOverlap,
		},
		{
			name:      "unreadable compute exchange overlap rejected",
			overrides: map[string]string{exchange.ConfigEnv: filepath.Join(dataDir, "missing-compute.json")},
			wantErr:   turnloopbootstrap.ErrInventoryOverlap,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-fc", cloneEnv(tc.overrides))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err=%v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestDagRunnerTurnLoop_EndToEndStartupDispatchAndDecisionCardUI(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend integration test")
	}
	ctx := context.Background()
	dataDir := t.TempDir()
	wsDir := t.TempDir()
	token := "dag-runner-turnloop-ui-token"

	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer sm.Close()

	dagMgr, err := engine.NewManager(nil, dataDir)
	if err != nil {
		t.Fatalf("engine.NewManager: %v", err)
	}
	dagMgr.SetSwarmManager(sm)

	clk, err := supervisor.NewExplicitBootClock("boot-dag-runner-test", time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatalf("NewExplicitBootClock: %v", err)
	}

	envMap := map[string]string{
		turnloopbootstrap.EnvEnable:            "1",
		turnloopbootstrap.EnvPoolID:            "pool-dag-runner-ui",
		turnloopbootstrap.EnvPoolIncarnation:   "inc-dag-runner-1",
		turnloopbootstrap.EnvCPUMilli:          "4000",
		turnloopbootstrap.EnvMemoryMiB:         "4096",
		turnloopbootstrap.EnvParentCPUMilli:    "8000",
		turnloopbootstrap.EnvParentMemoryMiB:   "8192",
		turnloopbootstrap.EnvEnforcementMode:   string(contract.EnforcementProcessGroupBounded),
		turnloopbootstrap.EnvAllowPGIDFallback: "true",
		turnloopbootstrap.EnvWorkspaces:        wsDir,
		turnloopbootstrap.EnvOperatorPrincipal: "local:dag-runner-test",
	}
	cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-dag-test", func(k string) string { return envMap[k] })
	if err != nil {
		t.Fatalf("loadDagRunnerTurnLoopConfig: %v", err)
	}
	cfg.Clock = clk
	cfg.BrokerConfig = buildbroker.Config{
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return "commit-ui-test", strings.Repeat("c", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("d", 64), nil
		},
	}

	stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
	if err != nil {
		t.Fatalf("startDagRunnerTurnLoop: %v", err)
	}
	defer closeDagRunnerTurnLoop(stack, 5*time.Second)

	if rep.PoolID != "pool-dag-runner-ui" || rep.OwnerEpoch != 1 {
		t.Fatalf("unexpected start report: %+v", rep)
	}

	mcpExec := &mcp.Executor{
		Swarms:      sm,
		BuildBroker: stack.Broker(),
		DataDir:     dataDir,
		Host:        "antigravity",
		Token:       token,
	}
	srv := server.New(server.Config{
		DataDir:   dataDir,
		Token:     token,
		Manager:   dagMgr,
		Swarms:    sm,
		MCP:       mcpExec,
		HostLabel: "runner-dag-test",
		HostKind:  "antigravity",
	})
	defer srv.Close()
	srv.SetBuildBroker(stack.Broker())
	sm.SetBuildBroker(stack.Broker())
	defer sm.SetBuildBroker(nil)
	wireDagRunnerTurnLoopServer(stack, srv)

	// Start real loopback HTTP test server to verify live SSE decision_card push
	// AND GET /api/swarms/{id}/decision-cards + detail + ETag 304.
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Subscribe to SSE before creating swarm/task so we verify live push wiring.
	sseCtx, sseCancel := context.WithTimeout(ctx, 5*time.Second)
	defer sseCancel()
	sseReq, err := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/api/events", nil)
	if err != nil {
		t.Fatalf("NewRequest SSE: %v", err)
	}
	sseReq.Header.Set("Authorization", "Bearer "+token)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("connect SSE: %v", err)
	}
	defer sseResp.Body.Close()

	decisionSSECh := make(chan string, 8)
	go func() {
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.Contains(line, "decision_card") {
				decisionSSECh <- line
			}
		}
	}()

	// Wait briefly for SSE subscriber registration.
	time.Sleep(50 * time.Millisecond)

	swSnap, err := sm.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "DAG Runner Full Stack Swarm",
		GoalPurpose:       "Verify UI decision cards, SSE push, and managed BuildBroker",
		CoordinatorConvID: "conv-dag-ui",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if _, err := sm.CreateTasksBatch(swSnap.SwarmID, "conv-dag-ui", []swarm.CreateTaskRequest{
		{Name: "t_verify", Purpose: "Run verification", CostTier: "standard"},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	// Verify live SSE decision_card event arrives from wireDagRunnerTurnLoopServer!
	select {
	case line := <-decisionSSECh:
		if !strings.Contains(line, swSnap.SwarmID) {
			t.Fatalf("SSE decision_card did not target swarm %q: %s", swSnap.SwarmID, line)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for SSE decision_card push via wireDagRunnerTurnLoopServer")
	}

	// Verify GET /api/swarms/{id}/decision-cards returns live available payload + ETag 304.
	listURL := ts.URL + "/api/swarms/" + swSnap.SwarmID + "/decision-cards"
	httpReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, listURL, nil)
	httpReq.Header.Set("Authorization", "Bearer "+token)
	httpResp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("GET decision-cards: %v", err)
	}
	var listPayload server.DecisionCardsResponse
	if err := json.NewDecoder(httpResp.Body).Decode(&listPayload); err != nil {
		t.Fatalf("decode decision-cards: %v", err)
	}
	etag := httpResp.Header.Get("ETag")
	httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusOK {
		t.Fatalf("decision-cards status=%d, want 200", httpResp.StatusCode)
	}
	if !listPayload.Available || !listPayload.ReadOnly || len(listPayload.Cards) == 0 {
		t.Fatalf("expected available read-only decision cards, got %+v", listPayload)
	}
	if listPayload.Pool == nil || !listPayload.Pool.Known || listPayload.Pool.OwnerEpoch != 1 {
		t.Fatalf("expected live pool projection in decision-cards response, got %+v", listPayload.Pool)
	}
	if len(listPayload.CoverageGaps) == 0 {
		t.Fatalf("expected truthful runtime coverage gaps surfaced in UI payload")
	}
	if etag == "" {
		t.Fatalf("expected non-empty ETag on decision-cards")
	}

	// Verify 304 Not Modified on unchanged ETag (tolerating an in-flight async
	// decision/pool update advancing ETag between GET #1 and GET #2).
	curETag := etag
	got304 := false
	for attempt := 0; attempt < 4; attempt++ {
		req304, _ := http.NewRequestWithContext(ctx, http.MethodGet, listURL, nil)
		req304.Header.Set("Authorization", "Bearer "+token)
		req304.Header.Set("If-None-Match", curETag)
		resp304, err := http.DefaultClient.Do(req304)
		if err != nil {
			t.Fatalf("GET 304 decision-cards (attempt %d): %v", attempt+1, err)
		}
		nextETag := resp304.Header.Get("ETag")
		resp304.Body.Close()
		if resp304.StatusCode == http.StatusNotModified {
			got304 = true
			break
		}
		if resp304.StatusCode == http.StatusOK && nextETag != "" && nextETag != curETag {
			curETag = nextETag
			continue
		}
		t.Fatalf("expected 304 Not Modified for unchanged ETag %q, got status=%d etag=%q", curETag, resp304.StatusCode, nextETag)
	}
	if !got304 {
		t.Fatalf("did not observe 304 Not Modified after ETag stabilized (last=%q)", curETag)
	}

	// Verify GET /api/swarms/{id}/decision-cards/{decision_id} detail endpoint.
	decID := listPayload.Cards[len(listPayload.Cards)-1].DecisionID
	detailReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, listURL+"/"+decID, nil)
	detailReq.Header.Set("Authorization", "Bearer "+token)
	detailResp, err := http.DefaultClient.Do(detailReq)
	if err != nil {
		t.Fatalf("GET decision-card detail: %v", err)
	}
	var detailPayload server.DecisionCardDetailResponse
	if err := json.NewDecoder(detailResp.Body).Decode(&detailPayload); err != nil {
		t.Fatalf("decode detail: %v", err)
	}
	detailResp.Body.Close()
	if detailResp.StatusCode != http.StatusOK || !detailPayload.ReadOnly || detailPayload.Detail.Card.DecisionID != decID {
		t.Fatalf("unexpected detail response: status=%d payload=%+v", detailResp.StatusCode, detailPayload)
	}

	// Verify managed BuildBroker wired into dag-runner runs authorized builds
	// and rejects unauthenticated requests fail-closed.
	if _, err := stack.Broker().Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "version"},
	}); err == nil {
		t.Fatalf("expected unauthenticated broker run denied fail-closed")
	}

	authRes, err := stack.Broker().Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "version"},
		CallerMeta: map[string]string{
			brokeradapter.MetaAuthKind:     string(contract.AuthBoundedLocalRun),
			brokeradapter.MetaLocalRunID:   "dag-runner-run-1",
			brokeradapter.MetaAuthorizedBy: "local:dag-runner-test",
			brokeradapter.MetaRunExpiresAt: clk.NowUTC().Add(time.Hour).Format(time.RFC3339Nano),
			brokeradapter.MetaRootSwarmID:  swSnap.SwarmID,
		},
	})
	if err != nil {
		t.Fatalf("authorized dag-runner managed broker.Run: %v", err)
	}
	if err := buildbroker.VerifyExecutionReceipt(authRes.Receipt, stack.Broker().PublicKey()); err != nil {
		t.Fatalf("VerifyReceipt: %v", err)
	}

	diag, err := stack.Diagnostics(ctx)
	if err != nil {
		t.Fatalf("Diagnostics: %v", err)
	}
	if diag.TurnLoopStats.ExtraInferenceCalls != 0 || diag.AdapterStats.GrantsIssued != 1 {
		t.Fatalf("unexpected diagnostics counters: tl=%+v adapter=%+v", diag.TurnLoopStats, diag.AdapterStats)
	}
}

func makeDagRunnerExchangeConfigs(t *testing.T) func(enabled bool, cpuMilli, memMiB int64, stateDir string) string {
	t.Helper()
	hostRoot := t.TempDir()
	hostRes, err := exchange.InitConfig(exchange.InitOptions{
		BaseDir:        hostRoot,
		MachineID:      "dag-runner-exchange-host",
		CPUMilli:       2000,
		MemoryMiB:      2048,
		ProfileName:    "verify",
		Command:        []string{"/bin/true"},
		TimeoutSeconds: 30,
	})
	if err != nil {
		t.Fatalf("exchange.InitConfig host: %v", err)
	}
	peerRoot := t.TempDir()
	peerRes, err := exchange.InitConfig(exchange.InitOptions{
		BaseDir:        peerRoot,
		MachineID:      "dag-runner-exchange-peer",
		CPUMilli:       1000,
		MemoryMiB:      512,
		ProfileName:    "verify",
		Command:        []string{"/bin/true"},
		TimeoutSeconds: 30,
	})
	if err != nil {
		t.Fatalf("exchange.InitConfig peer: %v", err)
	}
	card, err := exchange.BuildPeerCard(peerRes.Config, strings.Repeat("a", 128), peerRes.DaemonID, peerRes.Pins)
	if err != nil {
		t.Fatalf("exchange.BuildPeerCard: %v", err)
	}
	paired, err := exchange.AddPeerToConfig(hostRes.ConfigPath, card, nil)
	if err != nil {
		t.Fatalf("exchange.AddPeerToConfig: %v", err)
	}

	return func(enabled bool, cpuMilli, memMiB int64, stateDir string) string {
		t.Helper()
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			t.Fatalf("mkdir exchange stateDir: %v", err)
		}
		if err := os.Chmod(stateDir, 0o700); err != nil {
			t.Fatalf("chmod exchange stateDir: %v", err)
		}
		if resolved, err := filepath.EvalSymlinks(stateDir); err == nil {
			stateDir = resolved
		}
		cfg := paired
		cfg.Enabled = enabled
		cfg.Dir = stateDir
		cfg.Machine.CPUMilli = cpuMilli
		cfg.Machine.MemoryMiB = memMiB
		cfg.Profile.Spec.CPUPercent = int(cpuMilli / 10)
		cfg.Profile.Spec.MemoryBytes = memMiB << 20
		cfgPath := filepath.Join(t.TempDir(), "compute.json")
		raw, err := json.MarshalIndent(cfg, "", "  ")
		if err != nil {
			t.Fatalf("marshal exchange config: %v", err)
		}
		if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
			t.Fatalf("write exchange config: %v", err)
		}
		if _, err := exchange.Load(cfgPath); err != nil {
			t.Fatalf("exchange.Load verify failed: %v", err)
		}
		return cfgPath
	}
}

func TestDagRunnerTurnLoop_ExchangeServeGuardMatrix(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend integration test")
	}
	ctx := context.Background()
	clk, err := supervisor.NewExplicitBootClock("boot-dag-runner-exchange-guard", time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatalf("NewExplicitBootClock: %v", err)
	}
	writeExCfg := makeDagRunnerExchangeConfigs(t)

	basePGIDEnv := func(wsDir string, extra map[string]string) func(string) string {
		m := map[string]string{
			turnloopbootstrap.EnvEnable:            "1",
			turnloopbootstrap.EnvPoolID:            "pool-dag-ex-guard",
			turnloopbootstrap.EnvPoolIncarnation:   "inc-dag-ex-1",
			turnloopbootstrap.EnvCPUMilli:          "4000",
			turnloopbootstrap.EnvMemoryMiB:         "4096",
			turnloopbootstrap.EnvParentCPUMilli:    "8000",
			turnloopbootstrap.EnvParentMemoryMiB:   "8192",
			turnloopbootstrap.EnvEnforcementMode:   string(contract.EnforcementProcessGroupBounded),
			turnloopbootstrap.EnvAllowPGIDFallback: "true",
			turnloopbootstrap.EnvWorkspaces:        wsDir,
			turnloopbootstrap.EnvOperatorPrincipal: "local:dag-runner-test",
		}
		for k, v := range extra {
			m[k] = v
		}
		return func(k string) string { return m[k] }
	}

	t.Run("absent_exchange_config_never_starts_serve", func(t *testing.T) {
		dataDir := t.TempDir()
		wsDir := t.TempDir()
		sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
		if err != nil {
			t.Fatalf("swarm.NewManager: %v", err)
		}
		defer sm.Close()

		cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-ex-absent", basePGIDEnv(wsDir, nil))
		if err != nil {
			t.Fatalf("loadDagRunnerTurnLoopConfig: %v", err)
		}
		cfg.Clock = clk
		stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
		if err != nil {
			t.Fatalf("startDagRunnerTurnLoop: %v", err)
		}
		defer closeDagRunnerTurnLoop(stack, 5*time.Second)

		if rep.AllowsExchange || canStartDagRunnerExchangeServe(stack) {
			t.Fatalf("absent exchange config must disallow exchange.Serve (rep=%v canStart=%v)", rep.AllowsExchange, canStartDagRunnerExchangeServe(stack))
		}
		lc := newComlinkLifecycle()
		defer lc.cancel()
		var calls atomic.Int32
		started := maybeStartDagRunnerExchangeServe(lc, nil, "", stack, func(context.Context, *comlinkbridge.Bridge, string) error {
			calls.Add(1)
			return nil
		})
		if started || lc.computeDone != nil || calls.Load() != 0 {
			t.Fatalf("expected no exchange.Serve launch for absent config (started=%v computeDone=%v calls=%d)", started, lc.computeDone != nil, calls.Load())
		}
	})

	t.Run("disabled_exchange_config_blocks_serve_db_and_socket", func(t *testing.T) {
		dataDir := t.TempDir()
		wsDir := t.TempDir()
		exStateDir := filepath.Join(t.TempDir(), "disabled-provider-state")
		disabledPath := writeExCfg(false, 2000, 2048, exStateDir)

		sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
		if err != nil {
			t.Fatalf("swarm.NewManager: %v", err)
		}
		defer sm.Close()

		cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-ex-disabled", basePGIDEnv(wsDir, map[string]string{
			exchange.ConfigEnv: disabledPath,
		}))
		if err != nil {
			t.Fatalf("loadDagRunnerTurnLoopConfig disabled exchange: %v", err)
		}
		cfg.Clock = clk
		stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
		if err != nil {
			t.Fatalf("startDagRunnerTurnLoop disabled exchange: %v", err)
		}
		defer closeDagRunnerTurnLoop(stack, 5*time.Second)

		if !rep.InventoryCheck.ExchangeConfigChecked || rep.InventoryCheck.ExchangeEnabled {
			t.Fatalf("expected checked disabled exchange report, got %+v", rep.InventoryCheck)
		}
		if rep.AllowsExchange || canStartDagRunnerExchangeServe(stack) {
			t.Fatalf("disabled exchange config MUST NOT permit exchange.Serve (rep=%v canStart=%v)", rep.AllowsExchange, canStartDagRunnerExchangeServe(stack))
		}

		lc := newComlinkLifecycle()
		defer lc.cancel()
		var serveCalls atomic.Int32
		started := maybeStartDagRunnerExchangeServe(lc, nil, disabledPath, stack, func(c context.Context, b *comlinkbridge.Bridge, p string) error {
			serveCalls.Add(1)
			return exchange.Serve(c, b, p)
		})
		if started || lc.computeDone != nil || serveCalls.Load() != 0 {
			t.Fatalf("disabled exchange must never start Serve (started=%v computeDone=%v calls=%d)", started, lc.computeDone != nil, serveCalls.Load())
		}

		// Verify zero provider DB, socket, or sidecar files were created in exStateDir.
		for _, forbidden := range []string{"provider.sqlite", "compute.sock"} {
			if _, statErr := os.Stat(filepath.Join(exStateDir, forbidden)); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("disabled exchange must not create %s (statErr=%v)", forbidden, statErr)
			}
		}
		entries, err := os.ReadDir(exStateDir)
		if err != nil {
			t.Fatalf("ReadDir disabled exchange stateDir: %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("disabled exchange stateDir must remain empty, got %d entries", len(entries))
		}
	})

	t.Run("enabled_overlapping_exchange_refused_fail_closed", func(t *testing.T) {
		dataDir := t.TempDir()
		wsDir := t.TempDir()
		enabledOverlapPath := writeExCfg(true, 5000, 2048, filepath.Join(t.TempDir(), "overlap-provider-state"))

		// 1. Strict Linux systemd+bwrap rejects any enabled exchange provider.
		_, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-ex-strict", func(k string) string {
			m := map[string]string{
				turnloopbootstrap.EnvEnable:                "1",
				turnloopbootstrap.EnvCPUMilli:              "4000",
				turnloopbootstrap.EnvMemoryMiB:             "4096",
				turnloopbootstrap.EnvParentCPUMilli:        "8000",
				turnloopbootstrap.EnvParentMemoryMiB:       "8192",
				turnloopbootstrap.EnvEnforcementMode:       string(contract.EnforcementCgroupV2SystemdBwrap),
				turnloopbootstrap.EnvWorkspaces:            wsDir,
				turnloopbootstrap.EnvAllowDisjointExchange: "true",
				exchange.ConfigEnv:                         enabledOverlapPath,
			}
			return m[k]
		})
		if !errors.Is(err, turnloopbootstrap.ErrInventoryOverlap) {
			t.Fatalf("strict systemd enabled exchange: got %v, want ErrInventoryOverlap", err)
		}

		// 2. PGID fallback without AllowDisjointExchange rejects enabled exchange.
		_, err = loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-ex-noopt", basePGIDEnv(wsDir, map[string]string{
			exchange.ConfigEnv: enabledOverlapPath,
		}))
		if !errors.Is(err, turnloopbootstrap.ErrInventoryOverlap) {
			t.Fatalf("PGID without disjoint opt-in: got %v, want ErrInventoryOverlap", err)
		}

		// 3. PGID fallback with AllowDisjointExchange but Commons(4000m) + Exchange(5000m) > Parent(8000m) rejects.
		_, err = loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-ex-overcap", basePGIDEnv(wsDir, map[string]string{
			turnloopbootstrap.EnvAllowDisjointExchange: "true",
			exchange.ConfigEnv:                         enabledOverlapPath,
		}))
		if !errors.Is(err, turnloopbootstrap.ErrInventoryOverlap) {
			t.Fatalf("PGID over-capacity exchange: got %v, want ErrInventoryOverlap", err)
		}
	})

	t.Run("enabled_disjoint_exchange_starts_through_guard", func(t *testing.T) {
		dataDir := t.TempDir()
		wsDir := t.TempDir()
		exStateDir := filepath.Join(t.TempDir(), "disjoint-provider-state")
		disjointPath := writeExCfg(true, 2000, 2048, exStateDir)

		sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
		if err != nil {
			t.Fatalf("swarm.NewManager: %v", err)
		}
		defer sm.Close()

		cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-ex-disjoint", basePGIDEnv(wsDir, map[string]string{
			turnloopbootstrap.EnvAllowDisjointExchange: "true",
			exchange.ConfigEnv:                         disjointPath,
		}))
		if err != nil {
			t.Fatalf("loadDagRunnerTurnLoopConfig disjoint exchange: %v", err)
		}
		cfg.Clock = clk
		stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
		if err != nil {
			t.Fatalf("startDagRunnerTurnLoop disjoint exchange: %v", err)
		}
		defer closeDagRunnerTurnLoop(stack, 5*time.Second)

		if !rep.InventoryCheck.ExchangeEnabled || !rep.InventoryCheck.ExchangeDisjointProven || !rep.AllowsExchange || !canStartDagRunnerExchangeServe(stack) {
			t.Fatalf("expected enabled disjoint exchange allowed: rep=%+v canStart=%v", rep, canStartDagRunnerExchangeServe(stack))
		}

		lc := newComlinkLifecycle()
		defer lc.cancel()
		var gotPath atomic.Value
		var serveCalls atomic.Int32
		started := maybeStartDagRunnerExchangeServe(lc, nil, disjointPath, stack, func(_ context.Context, _ *comlinkbridge.Bridge, p string) error {
			serveCalls.Add(1)
			gotPath.Store(p)
			return nil
		})
		if !started || lc.computeDone == nil {
			t.Fatalf("expected enabled disjoint exchange to launch Serve goroutine (started=%v computeDone=%v)", started, lc.computeDone != nil)
		}
		select {
		case <-lc.computeDone:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for computeDone")
		}
		if serveCalls.Load() != 1 {
			t.Fatalf("expected exactly 1 Serve invocation, got %d", serveCalls.Load())
		}
		if got, _ := gotPath.Load().(string); got != disjointPath {
			t.Fatalf("Serve received path=%q, want %q", got, disjointPath)
		}
	})
}
