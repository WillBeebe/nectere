package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

func testServerVerifyProfiles() map[string]contract.ResourceProfile {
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

func startManagedBootstrapForServerTest(
	t *testing.T,
	h *serverTestHarness,
	permittedRoots []string,
	runner buildbroker.CommandRunner,
) *bootstrap.Stack {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID managed bootstrap test")
	}
	sockDir, err := os.MkdirTemp("", "srvva-")
	if err != nil {
		t.Fatalf("MkdirTemp sock: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	clk, err := supervisor.NewExplicitBootClock("boot-srv-verify-auth", time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatalf("NewExplicitBootClock: %v", err)
	}
	brokerCfg := buildbroker.Config{
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return "commit-srv-va", strings.Repeat("1", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("2", 64), nil
		},
	}
	if runner != nil {
		brokerCfg.Runner = runner
	}

	cfg := bootstrap.Config{
		Enabled:                 true,
		DataDir:                 filepath.Join(h.DataDir, "turnloop-bootstrap"),
		SocketPath:              filepath.Join(sockDir, "p.sock"),
		PoolID:                  "pool-srv-va",
		PoolIncarnation:         "inc-srv-va-1",
		RunnerID:                "runner-srv-va",
		OperatorPrincipal:       "local:tester",
		HostRuntime:             contract.RuntimeAntigravity,
		OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		Profiles:                testServerVerifyProfiles(),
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

	stack, _, err := bootstrap.Start(context.Background(), h.Swarms, cfg)
	if err != nil {
		t.Fatalf("bootstrap.Start: %v", err)
	}
	t.Cleanup(func() { _ = stack.Close(context.Background()) })
	h.Srv.SetBuildBroker(stack.Broker())
	return stack
}

func TestVerifyAuthority_HTTP_StrictDefaultEndToEndWorkerReviewerCoalesceCacheAndNegatives(t *testing.T) {
	hmacKey := "test-hmac-key-srv-verify-auth-32b!!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-srv-va"
		c.HMACKey = hmacKey
		c.LS = &tkStubLS{idle: true}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	parentRoot := t.TempDir()
	wsA := filepath.Join(parentRoot, "ws-a")
	wsB := filepath.Join(parentRoot, "ws-b")
	for _, d := range []string{wsA, wsB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	var execCount atomic.Int32
	gate := make(chan struct{})
	started := make(chan struct{}, 2)

	stack := startManagedBootstrapForServerTest(t, h, []string{parentRoot}, func(_ context.Context, spec buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
		execCount.Add(1)
		if slices.Contains(spec.Argv, "coalesce-http") {
			select {
			case started <- struct{}{}:
			default:
			}
			<-gate
		}
		out := "ok http-managed-verify\n"
		sum := sha256.Sum256([]byte(out))
		return buildbroker.ExecOutput{
			ExitCode:     0,
			StdoutSHA256: hex.EncodeToString(sum[:]),
			StdoutTail:   out,
			StdoutBytes:  int64(len(out)),
			DurationMs:   8,
		}, nil
	})
	broker := stack.Broker()

	ad := false
	coordA := "conv-srv-va-coord-a"
	snapA := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "HTTP Verify A", GoalPurpose: "Strict HTTP verify authority",
		CoordinatorConvID: coordA, AutoDispatch: &ad, WorkspaceURIs: []string{wsA},
	})
	coordB := "conv-srv-va-coord-b"
	snapB := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "HTTP Verify B", GoalPurpose: "Foreign HTTP swarm",
		CoordinatorConvID: coordB, AutoDispatch: &ad, WorkspaceURIs: []string{wsB},
	})

	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "w1", Role: swarm.RoleWorker, Brief: "worker 1"})
	v1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "v1", Role: swarm.RoleVerifier, Brief: "verifier 1", StartParked: true})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "v2", Role: swarm.RoleVerifier, Brief: "verifier 2", StartParked: true})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "wb", Role: swarm.RoleWorker, Brief: "foreign worker"})

	curA, _ := h.Swarms.GetSwarm(snapA.SwarmID)
	curB, _ := h.Swarms.GetSwarm(snapB.SwarmID)
	w1Tok := mintExecTokenForTestMember(t, iss, curA, "w1")
	v1Tok := mintExecTokenForTestMember(t, iss, curA, "v1")
	v2Tok := mintExecTokenForTestMember(t, iss, curA, "v2")
	wbTok := mintExecTokenForTestMember(t, iss, curB, "wb")

	// 1. Bare X-Sidecar-Token under default strict TTL MUST FAIL CLOSED (403 Forbidden, zero permissive default!).
	if code, raw := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsA,
		"argv":          []string{"go", "version"},
	}, map[string]string{"X-Sidecar-Token": "tok-srv-va"}); code != http.StatusForbidden {
		t.Fatalf("bare X-Sidecar-Token under strict managed mode = %d body=%s, want 403", code, string(raw))
	}

	// 2. Idle worker and idle verifier (before any tasks exist) fail closed (403).
	for label, tok := range map[string]string{"idle-w1": w1Tok, "idle-v1": v1Tok} {
		if code, raw := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
			"workspace_dir": wsA,
			"argv":          []string{"go", "version"},
		}, map[string]string{execauth.HeaderExecToken: tok}); code != http.StatusForbidden {
			t.Fatalf("%s POST /api/verify/run = %d body=%s, want 403", label, code, string(raw))
		}
	}

	ensureClaimed := func(sid, coordConv, taskName, assignee string) {
		t.Helper()
		if snap, ok := h.Swarms.GetSwarm(sid); ok && snap != nil && snap.Tasks[taskName] != nil && snap.Tasks[taskName].Status == swarm.TaskStatusActive {
			if snap.Tasks[taskName].Assignee != assignee {
				t.Fatalf("task %s auto-claimed by %q, want %q", taskName, snap.Tasks[taskName].Assignee, assignee)
			}
			return
		}
		tryV(h.Swarms.ClaimTask(swarm.ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: taskName, Assignee: assignee}))(t, "ClaimTask "+taskName)
	}

	// 3. Create t1 (claimed by w1), spawn w2 + create t2 (claimed by w2), report t2 so v1 has an active review while w1 holds active lease.
	tryV(h.Swarms.CreateTasksBatch(snapA.SwarmID, coordA, []swarm.CreateTaskRequest{
		{Name: "t1", Purpose: "Active worker task", Witnesses: []string{"v1"}},
	}))(t, "CreateTask t1")
	ensureClaimed(snapA.SwarmID, coordA, "t1", "w1")

	w2 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "w2", Role: swarm.RoleWorker, Brief: "worker 2"})
	curA2, _ := h.Swarms.GetSwarm(snapA.SwarmID)
	w2Tok := mintExecTokenForTestMember(t, iss, curA2, "w2")
	tryV(h.Swarms.CreateTasksBatch(snapA.SwarmID, coordA, []swarm.CreateTaskRequest{
		{Name: "t2", Purpose: "Reported review task", Witnesses: []string{"v1"}},
	}))(t, "CreateTask t2")
	ensureClaimed(snapA.SwarmID, coordA, "t2", "w2")
	tryV(h.Swarms.ReportWork(swarm.ReportWorkRequest{SwarmID: snapA.SwarmID, CallerConvID: w2.ConversationID, TaskName: "t2", Content: "done", Summary: "t2 ready"}))(t, "ReportWork t2")

	tryV(h.Swarms.CreateTasksBatch(snapB.SwarmID, coordB, []swarm.CreateTaskRequest{
		{Name: "tb", Purpose: "Foreign task"},
	}))(t, "CreateTasksBatch B")
	ensureClaimed(snapB.SwarmID, coordB, "tb", "wb")

	// 4. Concurrent HTTP worker (Bearer) + read-only verifier (X-Nectere-Exec-Token) coalesce into 1 execution.
	var wg sync.WaitGroup
	codes := make([]int, 2)
	bodies := make([][]byte, 2)
	hdrsList := []map[string]string{
		{"Authorization": "Bearer " + w1Tok},
		{execauth.HeaderExecToken: v1Tok},
	}
	payloads := []map[string]any{
		{"workspace_dir": wsA, "task_name": "t1", "argv": []string{"go", "test", "coalesce-http"}},
		{"workspace_dir": wsA, "task_name": "t2", "argv": []string{"go", "test", "coalesce-http"}},
	}
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			codes[idx], bodies[idx] = doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", payloads[idx], hdrsList[idx])
		}(i)
	}
	<-started
	deadline := time.Now().Add(5 * time.Second)
	for broker.Stats().CoalescedHits < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(gate)
	wg.Wait()

	if got := execCount.Load(); got != 1 {
		t.Fatalf("expected coalesced HTTP execution count=1, got %d", got)
	}
	coalescedSeen := false
	for i := 0; i < 2; i++ {
		if codes[i] != http.StatusOK {
			t.Fatalf("caller[%d] status=%d body=%s", i, codes[i], string(bodies[i]))
		}
		var rr buildbroker.RunResult
		if err := json.Unmarshal(bodies[i], &rr); err != nil {
			t.Fatalf("caller[%d] unmarshal RunResult: %v", i, err)
		}
		if err := buildbroker.VerifyExecutionReceipt(rr.Receipt, broker.PublicKey()); err != nil {
			t.Fatalf("caller[%d] VerifyExecutionReceipt: %v", i, err)
		}
		if rr.Coalesced {
			coalescedSeen = true
		}
	}
	if !coalescedSeen {
		t.Fatal("expected coalesced=true on HTTP follower")
	}

	// 5. Authorized signed X-Sidecar-Token + HeaderConvID/HeaderConvSig for w1 hits ReceiptCache (0 new executions).
	w1Sig := activeconv.SignCaller(hmacKey, w1.ConversationID, 0, "mcp_conv_header")
	code, raw := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsA,
		"argv":          []string{"go", "test", "coalesce-http"},
	}, map[string]string{
		"X-Sidecar-Token": "tok-srv-va",
		HeaderConvID:      w1.ConversationID,
		HeaderConvSig:     w1Sig,
	})
	if code != http.StatusOK {
		t.Fatalf("sidecar+signed-conv POST /api/verify/run = %d body=%s, want 200", code, string(raw))
	}
	var cachedRR buildbroker.RunResult
	if err := json.Unmarshal(raw, &cachedRR); err != nil || !cachedRR.CacheHit || execCount.Load() != 1 {
		t.Fatalf("expected cache_hit=true and execCount=1, got hit=%v exec=%d err=%v", cachedRR.CacheHit, execCount.Load(), err)
	}

	// 6. Negative security checks:
	// 6a. Tampered HeaderConvSig -> 401.
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsA, "argv": []string{"go", "version"},
	}, map[string]string{
		"X-Sidecar-Token": "tok-srv-va",
		HeaderConvID:      w1.ConversationID,
		HeaderConvSig:     "deadbeef",
	}); code != http.StatusUnauthorized {
		t.Fatalf("tampered HeaderConvSig = %d, want 401", code)
	}
	// 6b. Mixing X-Sidecar-Token + X-Nectere-Exec-Token -> 401.
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsA, "argv": []string{"go", "version"},
	}, map[string]string{
		"X-Sidecar-Token":        "tok-srv-va",
		execauth.HeaderExecToken: w1Tok,
	}); code != http.StatusUnauthorized {
		t.Fatalf("mixed X-Sidecar-Token + X-Nectere-Exec-Token = %d, want 401", code)
	}
	// 6c. Forged CallerMeta / caller_meta / auth_kind in HTTP JSON body -> 403 (even with authorized w1 token!).
	for label, body := range map[string]map[string]any{
		"forged-CallerMeta": {
			"workspace_dir": wsA, "argv": []string{"go", "version"},
			"CallerMeta": map[string]string{"auth_kind": "bounded_local_run", "local_run_id": "forged"},
		},
		"forged-caller_meta": {
			"workspace_dir": wsA, "argv": []string{"go", "version"},
			"caller_meta": map[string]any{"auth_kind": "task_lease", "lease_id": "forged"},
		},
		"forged-run_expires_at": {
			"workspace_dir": wsA, "argv": []string{"go", "version"},
			"run_expires_at": time.Now().Add(time.Hour).Format(time.RFC3339),
		},
	} {
		if code, raw := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", body, map[string]string{
			execauth.HeaderExecToken: w1Tok,
		}); code != http.StatusForbidden {
			t.Fatalf("%s POST /api/verify/run = %d body=%s, want 403", label, code, string(raw))
		}
	}
	// 6d. Foreign swarm_id in body with valid w1 exec token -> 403.
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"swarm_id": snapB.SwarmID, "workspace_dir": wsA, "argv": []string{"go", "version"},
	}, map[string]string{execauth.HeaderExecToken: w1Tok}); code != http.StatusForbidden {
		t.Fatalf("foreign swarm_id = %d, want 403", code)
	}
	// 6e. Scope broadening: w1 targeting wsB (inside parentRoot!) and wb targeting wsA -> 403.
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsB, "argv": []string{"go", "version"},
	}, map[string]string{execauth.HeaderExecToken: w1Tok}); code != http.StatusForbidden {
		t.Fatalf("w1 scope broadening to wsB = %d, want 403", code)
	}
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsA, "argv": []string{"go", "test", "coalesce-http"},
	}, map[string]string{execauth.HeaderExecToken: wbTok}); code != http.StatusForbidden {
		t.Fatalf("foreign wb cache probe on wsA = %d, want 403", code)
	}
	// 6f. Reported worker w2 and unassigned verifier v2 denied BEFORE cache hit -> 403.
	for label, tok := range map[string]string{"reported-w2": w2Tok, "unassigned-v2": v2Tok} {
		if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
			"workspace_dir": wsA, "argv": []string{"go", "test", "coalesce-http"},
		}, map[string]string{execauth.HeaderExecToken: tok}); code != http.StatusForbidden {
			t.Fatalf("%s cached command = %d, want 403", label, code)
		}
	}
	// 6g. Unowned task_name with w1 -> 403.
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsA, "task_name": "t2", "argv": []string{"go", "version"},
	}, map[string]string{execauth.HeaderExecToken: w1Tok}); code != http.StatusForbidden {
		t.Fatalf("unowned task_name = %d, want 403", code)
	}
	// 6h. Expired exec token -> 401.
	expIss, err := execauth.NewIssuerWithClock(hmacKey, func() time.Time { return time.Now().UTC().Add(-2 * time.Hour) })
	if err != nil {
		t.Fatalf("NewIssuerWithClock: %v", err)
	}
	expiredTok, _, err := expIss.Mint(execauth.MintRequest{
		SwarmID:        snapA.SwarmID,
		MemberName:     w1.Name,
		Role:           w1.Role,
		PublicID:       w1.PublicID,
		ConversationID: w1.ConversationID,
		TTL:            time.Minute,
	})
	if err != nil {
		t.Fatalf("Mint expired token: %v", err)
	}
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsA, "argv": []string{"go", "version"},
	}, map[string]string{execauth.HeaderExecToken: expiredTok}); code != http.StatusUnauthorized {
		t.Fatalf("expired exec token = %d, want 401", code)
	}

	// 7. Visibility transition: after v1 submits WitnessReview on t2, v1 is immediately denied (401/403).
	tryV(h.Swarms.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: snapA.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t2", Assessment: "ok",
	}))(t, "WitnessReview t2")
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsA, "task_name": "t2", "argv": []string{"go", "test", "coalesce-http"},
	}, map[string]string{execauth.HeaderExecToken: v1Tok}); code != http.StatusUnauthorized {
		t.Fatalf("v1 after reviewing t2 = %d, want 401 (stale authority)", code)
	}

	// 8. Killed member w1 fails closed (401).
	tryV(h.Swarms.KillMember(context.Background(), snapA.SwarmID, coordA, "w1", true))(t, "KillMember w1")
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsA, "argv": []string{"go", "version"},
	}, map[string]string{execauth.HeaderExecToken: w1Tok}); code != http.StatusUnauthorized {
		t.Fatalf("killed w1 = %d, want 401", code)
	}
}

func TestVerifyAuthority_HTTP_RealIsolatedExecAndStandaloneDeniedFallbackGuard(t *testing.T) {
	hmacKey := "test-hmac-key-srv-real-exec-32bytes"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-srv-real"
		c.HMACKey = hmacKey
		c.LS = &tkStubLS{idle: true}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	ws := t.TempDir()
	// Real OS isolated command execution (`go version`), nil custom Runner, strict DefaultBoundedLocalRun == nil.
	stack := startManagedBootstrapForServerTest(t, h, []string{ws}, nil)
	broker := stack.Broker()

	ad := false
	coord := "conv-srv-real-coord"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "HTTP Real Exec", GoalPurpose: "Real managed HTTP execution",
		CoordinatorConvID: coord, AutoDispatch: &ad, WorkspaceURIs: []string{ws},
	})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: "w1", Role: swarm.RoleWorker, Brief: "worker"})
	tryV(h.Swarms.CreateTasksBatch(snap.SwarmID, coord, []swarm.CreateTaskRequest{{Name: "t_real", Purpose: "Run go version"}}))(t, "CreateTask")
	if curSnap, ok := h.Swarms.GetSwarm(snap.SwarmID); !ok || curSnap == nil || curSnap.Tasks["t_real"] == nil || curSnap.Tasks["t_real"].Status != swarm.TaskStatusActive {
		tryV(h.Swarms.ClaimTask(swarm.ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: "t_real", Assignee: "w1"}))(t, "ClaimTask")
	}

	cur, _ := h.Swarms.GetSwarm(snap.SwarmID)
	w1Tok := mintExecTokenForTestMember(t, iss, cur, "w1")

	code, raw := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": ws,
		"task_name":     "t_real",
		"argv":          []string{"go", "version"},
	}, map[string]string{execauth.HeaderExecToken: w1Tok})
	if code != http.StatusOK {
		t.Fatalf("real managed HTTP POST /api/verify/run = %d body=%s, want 200", code, string(raw))
	}
	var rr buildbroker.RunResult
	if err := json.Unmarshal(raw, &rr); err != nil {
		t.Fatalf("unmarshal RunResult: %v", err)
	}
	if rr.Receipt.ExitCode != 0 || !strings.Contains(rr.Receipt.StdoutTail, "go version") {
		t.Fatalf("unexpected real managed HTTP receipt: %+v", rr.Receipt)
	}
	if err := buildbroker.VerifyExecutionReceipt(rr.Receipt, broker.PublicKey()); err != nil {
		t.Fatalf("VerifyExecutionReceipt: %v", err)
	}
	if st := stack.BrokerAdapter().Stats(); st.AuthorizedCalls < 1 || st.CommandsExecuted < 1 || st.GrantsIssued < 1 {
		t.Fatalf("expected managed adapter stats > 0, got %+v", st)
	}

	// Report task (revoking w1's lease) and detach TurnLoop while mounting a managed broker with DefaultBoundedLocalRun != nil:
	// w1 MUST STILL fail closed (403) via DeniedVerifyCallerMeta and never fall back to DefaultBoundedLocalRun!
	tryV(h.Swarms.ReportWork(swarm.ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_real", Content: "done", Summary: "done",
	}))(t, "ReportWork")
	if err := h.Swarms.DisableTurnLoop(); err != nil {
		t.Fatalf("DisableTurnLoop: %v", err)
	}

	permAuth, err := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
		PoolID:                  stack.StartReport().PoolID,
		PoolIncarnation:         stack.StartReport().PoolIncarnation,
		ExpectedRunnerID:        "runner-srv-perm",
		OperatorPrincipal:       "local:tester",
		DefaultRootSwarmID:      "local-root",
		DefaultProfileID:        bootstrap.DefaultVerifyProfileID,
		Profiles:                testServerVerifyProfiles(),
		PermittedWorkspaceRoots: []string{ws},
		DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
			LocalRunID:   "operator-optin-http",
			AuthorizedBy: "operator:cli",
			RunExpiresAt: time.Now().UTC().Add(5 * time.Minute),
		},
	})
	if err != nil {
		t.Fatalf("NewLocalRunAuthResolver: %v", err)
	}
	clk, _ := supervisor.NewExplicitBootClock("boot-srv-perm", time.Now().UTC().Add(-time.Hour))
	permAdapter, err := brokeradapter.NewCoordinatorAdapter(stack.Coordinator(), brokeradapter.Config{
		Clock:        clk,
		AuthResolver: permAuth,
	})
	if err != nil {
		t.Fatalf("NewCoordinatorAdapter: %v", err)
	}
	priv, _, err := buildbroker.LoadOrCreateSigningKey(filepath.Join(h.DataDir, "srv_perm_key"))
	if err != nil {
		t.Fatalf("LoadOrCreateSigningKey: %v", err)
	}
	permBroker, err := brokeradapter.NewManagedBroker(permAdapter, buildbroker.Config{
		RunnerID:    "runner-srv-perm",
		SigningKey:  priv,
		CacheDBPath: filepath.Join(h.DataDir, "srv_perm_cache.db"),
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return "c", strings.Repeat("e", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("f", 64), nil
		},
	})
	if err != nil {
		t.Fatalf("NewManagedBroker: %v", err)
	}
	t.Cleanup(func() { _ = permBroker.Close() })
	h.Srv.SetBuildBroker(permBroker)

	// Reported worker w1 (no active lease) fails closed (403) instead of falling back to DefaultBoundedLocalRun!
	if code, raw := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": ws, "argv": []string{"go", "version"},
	}, map[string]string{execauth.HeaderExecToken: w1Tok}); code != http.StatusForbidden {
		t.Fatalf("reported worker on permissive managed broker = %d body=%s, want 403", code, string(raw))
	}
	// Bare X-Sidecar-Token with explicit operator DefaultBoundedLocalRun succeeds within permitted root.
	if code, raw := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": ws, "argv": []string{"go", "version"},
	}, map[string]string{"X-Sidecar-Token": "tok-srv-real"}); code != http.StatusOK {
		t.Fatalf("bare X-Sidecar-Token with explicit operator DefaultBoundedLocalRun = %d body=%s, want 200", code, string(raw))
	}
}
