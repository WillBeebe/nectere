package mcp_test

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

func testVerifyProfiles() map[string]contract.ResourceProfile {
	return map[string]contract.ResourceProfile{
		bootstrap.DefaultVerifyProfileID: {
			ProfileID:       bootstrap.DefaultVerifyProfileID,
			ProfileRevision: 1,
			WorkClass:       contract.WorkClassVerification,
			Vector:          contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
			MaxRuntime:      5 * time.Minute,
			ZeroPriced:      true,
		},
	}
}

func startManagedBootstrapForMCPTest(
	t *testing.T,
	h *mcpExtHarness,
	permittedRoots []string,
	runner buildbroker.CommandRunner,
) *bootstrap.Stack {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID managed bootstrap test")
	}
	sockDir, err := os.MkdirTemp("", "mcpva-")
	if err != nil {
		t.Fatalf("MkdirTemp sock: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	clk, err := supervisor.NewExplicitBootClock("boot-mcp-verify-auth", time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatalf("NewExplicitBootClock: %v", err)
	}

	brokerCfg := buildbroker.Config{
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return "commit-mcp-va", strings.Repeat("a", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("b", 64), nil
		},
	}
	if runner != nil {
		brokerCfg.Runner = runner
	}

	cfg := bootstrap.Config{
		Enabled:                 true,
		DataDir:                 filepath.Join(h.Dir, "turnloop-bootstrap"),
		SocketPath:              filepath.Join(sockDir, "p.sock"),
		PoolID:                  "pool-mcp-va",
		PoolIncarnation:         "inc-mcp-va-1",
		RunnerID:                "runner-mcp-va",
		OperatorPrincipal:       "local:tester",
		HostRuntime:             contract.RuntimeAntigravity,
		OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		Profiles:                testVerifyProfiles(),
		DefaultProfileID:        bootstrap.DefaultVerifyProfileID,
		EnforcementMode:         contract.EnforcementProcessGroupBounded,
		HostOS:                  runtime.GOOS,
		AllowPGIDFallback:       true,
		PermittedWorkspaceRoots: permittedRoots,
		Clock:                   clk,
		BrokerConfig:            brokerCfg,
		DisableAutoHooks:        true,
		// DefaultBoundedLocalRun intentionally nil (strict default TTL).
	}

	stack, _, err := bootstrap.Start(context.Background(), h.Mgr, cfg)
	if err != nil {
		t.Fatalf("bootstrap.Start: %v", err)
	}
	t.Cleanup(func() { _ = stack.Close(context.Background()) })
	h.Exec.BuildBroker = stack.Broker()
	return stack
}

func TestVerifyAuthority_MCP_StrictDefaultEndToEndWorkerReviewerCoalesceCacheAndNegatives(t *testing.T) {
	h := newMCPExtHarness(t, true, nil)

	parentRoot := t.TempDir()
	wsA := filepath.Join(parentRoot, "swarm-a")
	wsB := filepath.Join(parentRoot, "swarm-b")
	for _, d := range []string{wsA, wsB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	var execCount atomic.Int32
	gate := make(chan struct{})
	started := make(chan struct{}, 2)

	stack := startManagedBootstrapForMCPTest(t, h, []string{parentRoot}, func(_ context.Context, spec buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
		execCount.Add(1)
		if slices.Contains(spec.Argv, "coalesce-pkg") {
			select {
			case started <- struct{}{}:
			default:
			}
			<-gate
		}
		return makeStubExecOutput(spec, 0, "ok managed-verify\n", 9), nil
	})
	broker := stack.Broker()

	ad := false
	coordA := "conv-mcp-va-coord-a"
	snapInitA, err := h.Mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "MCP Managed Verify A",
		GoalPurpose:       "End-to-end strict authority",
		CoordinatorConvID: coordA,
		WorkspaceURIs:     []string{"file://" + wsA},
		AutoDispatch:      &ad,
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	sidA := snapInitA.SwarmID
	coordB := "conv-mcp-va-coord-b"
	snapInitB, err := h.Mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "MCP Managed Verify B",
		GoalPurpose:       "Foreign swarm",
		CoordinatorConvID: coordB,
		WorkspaceURIs:     []string{"file://" + wsB},
		AutoDispatch:      &ad,
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}
	sidB := snapInitB.SwarmID
	convsA := h.spawnMap(t, coordA, sidA,
		map[string]any{"name": "w1", "role": "worker", "brief": "worker 1"},
		map[string]any{"name": "v1", "role": "verifier", "brief": "verifier 1", "start_parked": true},
		map[string]any{"name": "v2", "role": "verifier", "brief": "verifier 2", "start_parked": true},
	)
	convsB := h.spawnMap(t, coordB, sidB,
		map[string]any{"name": "wb", "role": "worker", "brief": "foreign worker"},
	)

	// 1. Negative: idle worker & idle verifier (before any task exists) fail closed under strict default (zero executions).
	h.assertErr(t, convsA["w1"], "nex_verify_run", map[string]any{"swarm_id": sidA, "argv": []string{"go", "version"}}, "no active task lease")
	h.assertErr(t, convsA["v1"], "nex_verify_run", map[string]any{"swarm_id": sidA, "argv": []string{"go", "version"}}, "no pending witness review")
	if execCount.Load() != 0 {
		t.Fatalf("expected 0 executions after denied idle calls, got %d", execCount.Load())
	}

	ensureClaimed := func(sid, workerConv, taskName, wantAssignee string) {
		t.Helper()
		if snap, ok := h.Mgr.GetSwarm(sid); ok && snap != nil && snap.Tasks[taskName] != nil && snap.Tasks[taskName].Status == swarm.TaskStatusActive {
			if snap.Tasks[taskName].Assignee != wantAssignee {
				t.Fatalf("task %s auto-claimed by %q, want %q", taskName, snap.Tasks[taskName].Assignee, wantAssignee)
			}
			return
		}
		h.mustCall(t, workerConv, "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": taskName})
	}

	// 2. Create t1 (claimed by w1), spawn w2 + create t2 (claimed by w2) -> report t2 so v1 has an active pending witness review while w1 holds an active lease.
	h.mustCall(t, coordA, "nex_task_create", map[string]any{"swarm_id": sidA, "name": "t1", "purpose": "Worker active task", "witnesses": []string{"v1"}})
	ensureClaimed(sidA, convsA["w1"], "t1", "w1")

	convsA2 := h.spawnMap(t, coordA, sidA,
		map[string]any{"name": "w2", "role": "worker", "brief": "worker 2"},
	)
	convsA["w2"] = convsA2["w2"]
	h.mustCall(t, coordA, "nex_task_create", map[string]any{"swarm_id": sidA, "name": "t2", "purpose": "Reported review task", "witnesses": []string{"v1"}})
	ensureClaimed(sidA, convsA["w2"], "t2", "w2")
	h.mustCall(t, convsA["w2"], "nex_work_report", map[string]any{"swarm_id": sidA, "task_name": "t2", "content": "t2 done", "summary": "t2 ready"})

	h.mustCall(t, coordB, "nex_task_create", map[string]any{"swarm_id": sidB, "name": "tb", "purpose": "Foreign task"})
	ensureClaimed(sidB, convsB["wb"], "tb", "wb")

	// 3. Coalescing check: authorized worker w1 (AuthTaskLease) + authorized reviewer v1 (AuthBoundedLocalRun) coalesce into 1 execution.
	var wg sync.WaitGroup
	results := make([]mcp.CallResult, 2)
	callers := []string{convsA["w1"], convsA["v1"]}
	for i, cid := range callers {
		wg.Add(1)
		go func(idx int, convID string) {
			defer wg.Done()
			results[idx] = h.call(convID, "nex_verify_run", map[string]any{
				"swarm_id": sidA,
				"argv":     []string{"go", "test", "coalesce-pkg"},
			})
		}(i, cid)
	}
	<-started
	deadline := time.Now().Add(5 * time.Second)
	for broker.Stats().CoalescedHits < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(gate)
	wg.Wait()

	if got := execCount.Load(); got != 1 {
		t.Fatalf("expected single-flight coalesced execution count=1, got %d", got)
	}
	coalescedSeen := false
	for i, res := range results {
		if res.IsError {
			t.Fatalf("caller[%d] nex_verify_run failed: %s", i, firstText(res))
		}
		sc := res.StructuredContent.(map[string]any)
		rcpt := sc["receipt"].(buildbroker.ExecutionReceipt)
		if err := buildbroker.VerifyExecutionReceipt(rcpt, broker.PublicKey()); err != nil {
			t.Fatalf("caller[%d] VerifyExecutionReceipt: %v", i, err)
		}
		if pubHex, _ := sc["broker_public_key"].(string); pubHex != hex.EncodeToString(broker.PublicKey()) {
			t.Fatalf("caller[%d] broker_public_key mismatch", i)
		}
		if c, _ := sc["coalesced"].(bool); c {
			coalescedSeen = true
		}
	}
	if !coalescedSeen {
		t.Fatalf("expected coalesced=true on follower between worker and verifier")
	}

	// 4. Cache hit check: verifier v1 calling via signed exec token hits ReceiptCache with 0 new launches.
	grantsBefore := stack.BrokerAdapter().Stats().GrantsIssued
	verTok := mintMemberExecToken(t, h, sidA, "v1")
	cacheRes := h.execTok(verTok, "nex_verify_run", map[string]any{
		"argv": []string{"go", "test", "coalesce-pkg"},
	})
	if cacheRes.IsError {
		t.Fatalf("verifier exec-token cached nex_verify_run failed: %s", firstText(cacheRes))
	}
	if hit, _ := cacheRes.StructuredContent.(map[string]any)["cache_hit"].(bool); !hit {
		t.Fatalf("expected cache_hit=true for authorized verifier repeat call")
	}
	if execCount.Load() != 1 || stack.BrokerAdapter().Stats().GrantsIssued != grantsBefore {
		t.Fatalf("cache hit must not re-execute or reserve a grant: exec=%d grants=%d->%d",
			execCount.Load(), grantsBefore, stack.BrokerAdapter().Stats().GrantsIssued)
	}

	// 5. Negative: unauthorized callers MUST be denied BEFORE cache lookup (no cache leak!).
	// 5a. w2 already reported t2 (no active lease left).
	h.assertErr(t, convsA["w2"], "nex_verify_run", map[string]any{
		"swarm_id": sidA,
		"argv":     []string{"go", "test", "coalesce-pkg"},
	}, "no active task lease")
	// 5b. Unassigned verifier v2.
	h.assertErr(t, convsA["v2"], "nex_verify_run", map[string]any{
		"swarm_id": sidA,
		"argv":     []string{"go", "test", "coalesce-pkg"},
	}, "no pending witness review")
	// 5c. Foreign swarm worker wb targeting sidA (and omitting workspace_dir so inferVerifyWorkspaceDir is exercised).
	h.assertErr(t, convsB["wb"], "nex_verify_run", map[string]any{
		"swarm_id": sidA,
		"argv":     []string{"go", "test", "coalesce-pkg"},
	}, "not an enrolled member")
	// 5d. Scope broadening: w1 (swarm A) trying to verify swarm B's workspace (even though wsB is inside parentRoot!).
	h.assertErr(t, convsA["w1"], "nex_verify_run", map[string]any{
		"swarm_id":      sidA,
		"workspace_dir": wsB,
		"argv":          []string{"go", "version"},
	}, "outside member")
	// 5e. Forged caller_meta / auth_kind / run_expires_at in MCP args rejected fail-closed
	// (strict schema additionalProperties:false + dispatchVerifyRun CheckForgedVerifyAuthorityArgs defense-in-depth).
	for _, forged := range []map[string]any{
		{"swarm_id": sidA, "argv": []string{"go", "version"}, "caller_meta": map[string]any{"auth_kind": "bounded_local_run", "local_run_id": "forged"}},
		{"swarm_id": sidA, "argv": []string{"go", "version"}, "auth_kind": "bounded_local_run", "run_expires_at": time.Now().Add(time.Hour).Format(time.RFC3339)},
		{"swarm_id": sidA, "argv": []string{"go", "version"}, "profile_id": "local-verify-default"},
	} {
		h.assertErr(t, convsA["w1"], "nex_verify_run", forged, "unknown")
		h.assertErr(t, convsA["w2"], "nex_verify_run", forged, "unknown")
	}
	// 5f. Expired exec token rejected fail-closed.
	snapA, _ := h.Mgr.GetSwarm(sidA)
	w1Rec := snapA.Members["w1"]
	expIss, err := execauth.NewIssuerWithClock("test-mcp-harness-hmac-key-32bytes!", func() time.Time { return time.Now().UTC().Add(-2 * time.Hour) })
	if err != nil {
		t.Fatalf("NewIssuerWithClock: %v", err)
	}
	expiredTok, _, err := expIss.Mint(execauth.MintRequest{
		SwarmID:        sidA,
		MemberName:     w1Rec.Name,
		Role:           w1Rec.Role,
		PublicID:       w1Rec.PublicID,
		ConversationID: w1Rec.ConversationID,
		TTL:            time.Minute,
	})
	if err != nil {
		t.Fatalf("Mint expired token: %v", err)
	}
	if res := h.execTok(expiredTok, "nex_verify_run", map[string]any{"argv": []string{"go", "version"}}); !res.IsError {
		t.Fatalf("expected expired exec token to fail closed, got %+v", res)
	}

	// 6. State visibility transition: after v1 submits witness review on t2, v1 loses verification authority immediately.
	h.mustCall(t, convsA["v1"], "nex_witness_review", map[string]any{"swarm_id": sidA, "task_name": "t2", "dissent": false, "assessment": "looks good"})
	h.assertErr(t, convsA["v1"], "nex_verify_run", map[string]any{
		"swarm_id": sidA,
		"argv":     []string{"go", "test", "coalesce-pkg"},
	}, "no pending witness review")
}

func TestVerifyAuthority_MCP_RealIsolatedProcessExecution(t *testing.T) {
	h := newMCPExtHarness(t, true, nil)
	ws := t.TempDir()

	// Real isolated OS process execution (`go version`) through real bootstrap.Start
	// PGID backend with nil custom Runner and default strict DefaultBoundedLocalRun == nil.
	stack := startManagedBootstrapForMCPTest(t, h, []string{ws}, nil)
	broker := stack.Broker()

	ad := false
	coord := "conv-mcp-va-real-coord"
	snapInit, err := h.Mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "MCP Real Managed Exec",
		GoalPurpose:       "Real OS execution under strict authority",
		CoordinatorConvID: coord,
		WorkspaceURIs:     []string{"file://" + ws},
		AutoDispatch:      &ad,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snapInit.SwarmID
	convs := h.spawnMap(t, coord, sid,
		map[string]any{"name": "w1", "role": "worker", "brief": "worker"},
	)
	h.mustCall(t, coord, "nex_task_create", map[string]any{"swarm_id": sid, "name": "t_real", "purpose": "Run real go version"})
	if snap, ok := h.Mgr.GetSwarm(sid); !ok || snap == nil || snap.Tasks["t_real"] == nil || snap.Tasks["t_real"].Status != swarm.TaskStatusActive {
		h.mustCall(t, convs["w1"], "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_real"})
	}

	res := h.mustCall(t, convs["w1"], "nex_verify_run", map[string]any{
		"swarm_id": sid,
		"argv":     []string{"go", "version"},
	})
	sc := res.StructuredContent.(map[string]any)
	rcpt := sc["receipt"].(buildbroker.ExecutionReceipt)
	if rcpt.ExitCode != 0 || !strings.Contains(rcpt.StdoutTail, "go version") {
		t.Fatalf("unexpected real managed receipt: %+v", rcpt)
	}
	if err := buildbroker.VerifyExecutionReceipt(rcpt, broker.PublicKey()); err != nil {
		t.Fatalf("VerifyExecutionReceipt: %v", err)
	}
	if st := stack.BrokerAdapter().Stats(); st.AuthorizedCalls < 1 || st.CommandsExecuted < 1 || st.GrantsIssued < 1 {
		t.Fatalf("expected managed adapter authorization+grant+exec stats > 0, got %+v", st)
	}

	// Ensure standalone managed broker (without EnableTurnLoop) ALSO denies idle worker even if DefaultBoundedLocalRun != nil.
	if err := h.Mgr.DisableTurnLoop(); err != nil {
		t.Fatalf("DisableTurnLoop: %v", err)
	}
	h.mustCall(t, convs["w1"], "nex_work_report", map[string]any{"swarm_id": sid, "task_name": "t_real", "content": "done", "summary": "done"})

	// Re-wire a managed broker with DefaultBoundedLocalRun != nil while TurnLoop is disabled.
	permissiveAuth, err := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
		PoolID:                  stack.StartReport().PoolID,
		PoolIncarnation:         stack.StartReport().PoolIncarnation,
		ExpectedRunnerID:        "runner-standalone-perm",
		OperatorPrincipal:       "local:tester",
		DefaultRootSwarmID:      "local-root",
		DefaultProfileID:        bootstrap.DefaultVerifyProfileID,
		Profiles:                testVerifyProfiles(),
		PermittedWorkspaceRoots: []string{ws},
		DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
			LocalRunID:   "operator-optin-1",
			AuthorizedBy: "operator:cli",
			RunExpiresAt: time.Now().UTC().Add(5 * time.Minute),
		},
	})
	if err != nil {
		t.Fatalf("NewLocalRunAuthResolver: %v", err)
	}
	clk, _ := supervisor.NewExplicitBootClock("boot-mcp-perm", time.Now().UTC().Add(-time.Hour))
	permAdapter, err := brokeradapter.NewCoordinatorAdapter(stack.Coordinator(), brokeradapter.Config{
		Clock:        clk,
		AuthResolver: permissiveAuth,
	})
	if err != nil {
		t.Fatalf("NewCoordinatorAdapter: %v", err)
	}
	priv, _, err := buildbroker.LoadOrCreateSigningKey(filepath.Join(h.Dir, "perm_key"))
	if err != nil {
		t.Fatalf("LoadOrCreateSigningKey: %v", err)
	}
	permBroker, err := brokeradapter.NewManagedBroker(permAdapter, buildbroker.Config{
		RunnerID:    "runner-standalone-perm",
		SigningKey:  priv,
		CacheDBPath: filepath.Join(h.Dir, "perm_cache.db"),
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return "c", strings.Repeat("c", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("d", 64), nil
		},
	})
	if err != nil {
		t.Fatalf("NewManagedBroker: %v", err)
	}
	t.Cleanup(func() { _ = permBroker.Close() })
	h.Exec.BuildBroker = permBroker

	// Reported worker w1 (no active lease) MUST STILL fail closed and never fall back to DefaultBoundedLocalRun!
	h.assertErr(t, convs["w1"], "nex_verify_run", map[string]any{
		"swarm_id": sid,
		"argv":     []string{"go", "version"},
	}, "denied")
}
