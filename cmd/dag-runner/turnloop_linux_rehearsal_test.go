//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	turnloopbootstrap "github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// TestDagRunnerTurnLoop_RealLinuxSystemdBwrapRehearsal exercises the full
// Revision 5 §8.4 authoritative default-live production stack on a real Linux
// host with delegated cgroup v2 + systemd-run --user + bwrap:
//   1. Default-live zero-env bootstrap -> Enabled=true, EnforcementCgroupV2SystemdBwrap,
//      bounded CPU/RAM-only envelope (zero accelerators).
//   2. Real managed BuildBroker -> brokeradapter -> admission.Coordinator ->
//      commons.Service -> LinuxSystemdBackend -> real systemd-run/bwrap cgroup v2 scope
//      with Ed25519 receipt verification and ScopeEmptyEvidence clean release.
//   3. Real live HTTP /api/hooks/turn-event + /api/swarms/{id}/decision-cards.
//   4. Real restart epoch advance (OwnerEpoch 1 -> 2) + Recover() zero orphans.
//   5. Real deliberate §8.4 Rollback leaving zero leaked nectere-lease-*.service units.
func TestDagRunnerTurnLoop_RealLinuxSystemdBwrapRehearsal(t *testing.T) {
	if os.Getenv("NECTERE_TEST_TURNLOOP_LINUX") != "1" && os.Getenv("NECTERE_TEST_LEASE_WORKER") != "1" {
		t.Skip("set NECTERE_TEST_TURNLOOP_LINUX=1 or NECTERE_TEST_LEASE_WORKER=1 to run real Linux systemd+bwrap TurnLoop rehearsal")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Confirm host meets real Linux confinement prerequisites.
	if err := turnloopbootstrap.ProbeLinuxConfinement(ctx); err != nil {
		t.Fatalf("ProbeLinuxConfinement failed on Linux host: %v", err)
	}

	dataDir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(dataDir): %v", err)
	}
	wsDir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(wsDir): %v", err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, "go.mod"), []byte("module example.com/rehearsal\n\ngo 1.26.0\n"), 0o600); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}

	// 1. Default-live zero-env config (only NECTERE_TURNLOOP_WORKSPACES pinned to isolated wsDir;
	//    NECTERE_TURNLOOP_ENABLE, CPU, RAM, and EnforcementMode are ALL UNSET!).
	envMap := map[string]string{
		turnloopbootstrap.EnvWorkspaces: wsDir,
	}
	cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "codex", "linux-rehearsal-runner", func(k string) string {
		return envMap[k]
	})
	if err != nil {
		t.Fatalf("loadDagRunnerTurnLoopConfig(default-live): %v", err)
	}
	if !cfg.Enabled || cfg.ReasoningOnly || cfg.ShadowMode {
		t.Fatalf("expected default-live Enabled=true ReasoningOnly=false ShadowMode=false, got %+v", cfg)
	}
	if cfg.EnforcementMode != contract.EnforcementCgroupV2SystemdBwrap {
		t.Fatalf("expected strict Linux enforcement mode %s, got %s", contract.EnforcementCgroupV2SystemdBwrap, cfg.EnforcementMode)
	}
	if len(cfg.OperatorCaps.Accelerators) != 0 || len(cfg.ParentLimits.Accelerators) != 0 {
		t.Fatalf("default-live envelope must be strictly CPU/RAM-only, got caps=%+v parent=%+v", cfg.OperatorCaps, cfg.ParentLimits)
	}
	if cfg.OperatorCaps.CPUMilli <= 0 || cfg.OperatorCaps.MemoryMiB <= 0 ||
		cfg.OperatorCaps.CPUMilli > cfg.ParentLimits.CPUMilli || cfg.OperatorCaps.MemoryMiB > cfg.ParentLimits.MemoryMiB {
		t.Fatalf("invalid bounded default caps: caps=%+v parent=%+v", cfg.OperatorCaps, cfg.ParentLimits)
	}
	t.Logf("default-live Linux envelope: caps=%dm/%dMiB parent=%dm/%dMiB mode=%s",
		cfg.OperatorCaps.CPUMilli, cfg.OperatorCaps.MemoryMiB,
		cfg.ParentLimits.CPUMilli, cfg.ParentLimits.MemoryMiB, cfg.EnforcementMode)

	// Provide deterministic tree/pkg hashers so isolated wsDir needs no git repo,
	// while command execution itself runs 100% REAL through LinuxSystemdBackend -> systemd-run + bwrap!
	cfg.BrokerConfig = buildbroker.Config{
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return "rehearsal-head", strings.Repeat("a", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("b", 64), nil
		},
	}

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

	// 2. Boot real authoritative Revision 5 Stack on Linux cgroup v2 + systemd-run + bwrap.
	stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
	if err != nil {
		t.Fatalf("startDagRunnerTurnLoop(real Linux): %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			closeDagRunnerTurnLoop(stack, 10*time.Second)
		}
	}()

	if !rep.ReasoningActive || !rep.ManagedComputeEnrolled || rep.OwnerEpoch != 1 ||
		rep.EnforcementMode != contract.EnforcementCgroupV2SystemdBwrap {
		t.Fatalf("unexpected real Linux StartReport: %+v", rep)
	}

	// 3. Wire real Server + MCP and run an authorized task-lease verification command
	//    through Managed BuildBroker -> brokeradapter -> admission -> commons ->
	//    REAL LinuxSystemdBackend (systemd-run --user + bwrap + cgroup v2)!
	token := "linux-rehearsal-token"
	mcpExec := &mcp.Executor{
		Swarms:      sm,
		BuildBroker: stack.Broker(),
		DataDir:     dataDir,
		Host:        "codex",
		Token:       token,
	}
	srv := server.New(server.Config{
		DataDir:   dataDir,
		Token:     token,
		Manager:   dagMgr,
		Swarms:    sm,
		MCP:       mcpExec,
		HostLabel: "linux-rehearsal-runner",
		HostKind:  "codex",
	})
	defer srv.Close()
	srv.SetBuildBroker(stack.Broker())
	sm.SetBuildBroker(stack.Broker())
	defer sm.SetBuildBroker(nil)
	wireDagRunnerTurnLoopServer(stack, srv)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	coordConv := "conv-linux-rehearsal-coord"
	swSnap, err := sm.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Real Linux Systemd+Bwrap Rehearsal",
		GoalPurpose:       "Verify live Linux cgroup v2 confinement and TurnLoop decision cards",
		CoordinatorConvID: coordConv,
		WorkspaceURIs:     []string{"file://" + wsDir},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// Resolve trusted TaskLease/BoundedLocalRun CallerMeta for coordinator via ResolveVerifyAuthority.
	authRes, err := sm.ResolveVerifyAuthority(swarm.VerifyAuthorityRequest{
		CallerConvID:    coordConv,
		ExplicitSwarmID: swSnap.SwarmID,
		WorkspaceDir:    wsDir,
	})
	if err != nil || !authRes.Authorized {
		t.Fatalf("ResolveVerifyAuthority: res=%+v err=%v", authRes, err)
	}

	// Execute a real command inside real systemd-run + bwrap via BuildBroker!
	// BuildBroker requires bare allowlisted executables (e.g. "go version").
	runRes, err := stack.Broker().Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "version"},
		Timeout:      30 * time.Second,
		CallerMeta:   authRes.CallerMeta,
	})
	if err != nil {
		t.Fatalf("real Linux managed BuildBroker.Run(go version): %v", err)
	}
	if runRes.Receipt.ExitCode != 0 || !strings.Contains(runRes.Receipt.StdoutTail, "go version") {
		t.Fatalf("unexpected real Linux BuildBroker receipt: exit=%d stdout=%q", runRes.Receipt.ExitCode, runRes.Receipt.StdoutTail)
	}
	if err := buildbroker.VerifyExecutionReceipt(runRes.Receipt, stack.Broker().PublicKey()); err != nil {
		t.Fatalf("VerifyExecutionReceipt: %v", err)
	}
	t.Logf("real Linux systemd+bwrap BuildBroker receipt PASS: exit=%d dur=%dms stdout=%q",
		runRes.Receipt.ExitCode, runRes.Receipt.DurationMs, strings.TrimSpace(runRes.Receipt.StdoutTail))

	// Confirm Commons pool drained cleanly via real ScopeEmptyEvidence (0 running, 0 held, 0 quarantined).
	diag, err := stack.Diagnostics(ctx)
	if err != nil {
		t.Fatalf("Diagnostics: %v", err)
	}
	if diag.AdapterStats.GrantsIssued != 1 || diag.PoolStatus.RunningCount != 0 ||
		diag.PoolStatus.HeldCount != 0 || diag.PoolStatus.QuarantinedCount != 0 {
		t.Fatalf("unexpected post-run pool/adapter state: adapter=%+v pool=%+v", diag.AdapterStats, diag.PoolStatus)
	}

	// 4. Verify live interactive hook turn-event + GET /api/swarms/{id}/decision-cards over loopback HTTP!
	hookBody := `{"host":"codex","conversation_id":"` + coordConv + `","event":"stop","event_seq":"rehearsal-1","logical_turn_id":"turn-rehearsal-1"}`
	hookReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/api/hooks/turn-event", strings.NewReader(hookBody))
	hookReq.Header.Set("X-Sidecar-Token", token)
	hookReq.Header.Set("Content-Type", "application/json")
	hookResp, err := http.DefaultClient.Do(hookReq)
	if err != nil {
		t.Fatalf("POST /api/hooks/turn-event: %v", err)
	}
	hookResp.Body.Close()
	if hookResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/hooks/turn-event status=%d, want 200", hookResp.StatusCode)
	}

	cardReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/swarms/"+swSnap.SwarmID+"/decision-cards", nil)
	cardReq.Header.Set("Authorization", "Bearer "+token)
	cardResp, err := http.DefaultClient.Do(cardReq)
	if err != nil {
		t.Fatalf("GET decision-cards: %v", err)
	}
	var cards server.DecisionCardsResponse
	if err := json.NewDecoder(cardResp.Body).Decode(&cards); err != nil {
		t.Fatalf("decode decision-cards: %v", err)
	}
	cardResp.Body.Close()
	if cardResp.StatusCode != http.StatusOK || !cards.Available || !cards.ReadOnly || len(cards.Cards) == 0 {
		t.Fatalf("expected live available read-only decision cards, got status=%d payload=%+v", cardResp.StatusCode, cards)
	}
	if cards.Pool == nil || !cards.Pool.Known || cards.Pool.OwnerEpoch != 1 {
		t.Fatalf("expected live Linux pool projection in decision-cards, got %+v", cards.Pool)
	}

	// 5. Close cleanly, restart on same durable SQLite DB -> verify OwnerEpoch advances 1 -> 2 & Recover() has 0 orphans.
	if err := stack.Close(ctx); err != nil {
		t.Fatalf("stack.Close(1): %v", err)
	}
	closed = true

	stack2, rep2, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
	if err != nil {
		t.Fatalf("restart startDagRunnerTurnLoop(2): %v", err)
	}
	if rep2.OwnerEpoch != 2 {
		t.Fatalf("expected OwnerEpoch=2 after restart, got %d", rep2.OwnerEpoch)
	}
	recRep, err := stack2.Recover(ctx)
	if err != nil {
		t.Fatalf("stack2.Recover: %v", err)
	}
	if len(recRep.Admission.Reconcile.DrainedAndClosed) != 0 ||
		len(recRep.Admission.Reconcile.Quarantined) != 0 ||
		len(recRep.Admission.Reconcile.UnknownScopes) != 0 ||
		len(recRep.Admission.Reconcile.AccountingMismatches) != 0 ||
		recRep.Admission.Reconcile.PoolCordoned {
		t.Fatalf("expected 0 leaked orphans/quarantined holds after real Linux run, got %+v", recRep.Admission.Reconcile)
	}

	// 6. Execute real deliberate Revision 5 §8.4 Rollback -> verify sealed cleanly and zero leaked systemd lease units.
	rbRep, err := stack2.Rollback(ctx)
	if err != nil {
		t.Fatalf("stack2.Rollback: %v", err)
	}
	if !rbRep.TurnLoopClosed || !rbRep.BrokerClosed {
		t.Fatalf("expected Rollback to close TurnLoop and Broker, got %+v", rbRep)
	}

	// Verify zero active nectere-lease-*.service units leaked on the host.
	clk, err := supervisor.NewHostClock()
	if err != nil {
		t.Fatalf("NewHostClock: %v", err)
	}
	backend, err := supervisor.NewLinuxSystemdBackend(clk, nil)
	if err != nil {
		t.Fatalf("NewLinuxSystemdBackend: %v", err)
	}
	probes, err := backend.Enumerate(ctx)
	if err != nil {
		t.Fatalf("LinuxSystemdBackend.Enumerate: %v", err)
	}
	if len(probes) != 0 {
		t.Fatalf("expected 0 leaked nectere-lease-*.service units after rehearsal, found %+v", probes)
	}
	if err := sm.DisableTurnLoop(); err != nil && !errors.Is(err, swarm.ErrTurnLoopDisabled) {
		t.Fatalf("DisableTurnLoop cleanup: %v", err)
	}
}
