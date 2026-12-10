package mcp_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execagents"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/server"
	"github.com/WillBeebe/nectere/internal/swarm"
	"gopkg.in/yaml.v3"
)

func signedCall(t *testing.T, exec *mcp.Executor, hmacKey, convID, tool string, args map[string]any) mcp.CallResult {
	t.Helper()
	cp := make(map[string]any, len(args)+3)
	for k, v := range args {
		cp[k] = v
	}
	cp[mcp.CallerConvField] = convID
	cp[mcp.CallerStepField] = 1
	cp[mcp.CallerSigField] = mcp.SignCaller(hmacKey, convID, 1, tool)
	return exec.Execute(context.Background(), tool, cp)
}

func firstText(res mcp.CallResult) string {
	for _, b := range res.Content {
		if t := strings.TrimSpace(b.Text); t != "" {
			return t
		}
	}
	return ""
}

func TestExecAuth_UnsignedDirectLoopbackMutationsStillFailClosed(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	hmacKey := "test-hmac-key-nc2-32-bytes-minimum!!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	mgr.SetExecAuthIssuer(iss)

	exec := &mcp.Executor{
		Swarms:   mgr,
		Token:    "host-master-token-32-bytes-minimum!",
		HMACKey:  hmacKey,
		ExecAuth: iss,
	}

	coordConv := "conv-coord-unsigned-guard"
	initRes := signedCall(t, exec, hmacKey, coordConv, "nex_swarm_init", map[string]any{
		"title":        "Fail Closed Unsigned Test",
		"goal_purpose": "Verify unsigned direct loopback mutations fail closed",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %s", firstText(initRes))
	}
	snap := initRes.StructuredContent.(*swarm.SwarmSnapshot)

	// Every mutating tool called WITHOUT PreToolUse HMAC OR valid exec token MUST fail closed.
	mutations := []struct {
		tool string
		args map[string]any
	}{
		{"nex_witness_review", map[string]any{"swarm_id": snap.SwarmID, "task_name": "t1", "dissent": false, "assessment": "forged"}},
		{"nex_work_report", map[string]any{"swarm_id": snap.SwarmID, "task_name": "t1", "content": "forged", "summary": "forged"}},
		{"nex_task_claim", map[string]any{"swarm_id": snap.SwarmID, "task_name": "t1"}},
		{"nex_task_create", map[string]any{"swarm_id": snap.SwarmID, "name": "t1", "purpose": "forged"}},
		{"nex_board_post", map[string]any{"swarm_id": snap.SwarmID, "text": "forged"}},
		{"nex_blackboard_put", map[string]any{"swarm_id": snap.SwarmID, "kind": "finding", "domain": "sec", "title": "x", "body": "y"}},
		{"nex_worker_manage", map[string]any{"swarm_id": snap.SwarmID, "action": "kill", "name": "w1"}},
		{"nex_worker_manage", map[string]any{"swarm_id": snap.SwarmID, "action": "swap_stalled_witness", "task_name": "t1", "stalled_witness": "v1"}},
		{"nex_worker_manage", map[string]any{"swarm_id": snap.SwarmID, "action": "break_review_pin_livelock", "task_name": "t1"}},
	}
	for _, tc := range mutations {
		res := exec.Execute(context.Background(), tc.tool, tc.args)
		if !res.IsError || !strings.Contains(strings.ToLower(firstText(res)), "unverified caller identity") {
			t.Fatalf("expected unsigned %s to fail closed with unverified caller identity, got isError=%v text=%q", tc.tool, res.IsError, firstText(res))
		}
	}

	// Read-only status lookup with explicit swarm_id remains allowed.
	statusRes := exec.Execute(context.Background(), "nex_swarm_status", map[string]any{"swarm_id": snap.SwarmID})
	if statusRes.IsError {
		t.Fatalf("expected unsigned read-only nex_swarm_status allowed, got error: %s", firstText(statusRes))
	}
}

func TestExecAuth_Style3GateWitnessSignedReviewSub500msZeroTokens(t *testing.T) {
	dir := t.TempDir()
	wsDir := t.TempDir()
	// Create a deterministic target file & valid JSON file for gate-witness checks.
	targetJSON := filepath.Join(wsDir, "manifest.json")
	if err := os.WriteFile(targetJSON, []byte(`{"status":"ok","version":1}`), 0o600); err != nil {
		t.Fatalf("write manifest.json: %v", err)
	}

	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	hmacKey := "nc2-e2e-hmac-key-at-least-32-bytes!!"
	hostToken := "nc2-host-master-token-32-bytes-long!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	mgr.SetExecAuthIssuer(iss)

	mcpExec := &mcp.Executor{
		Swarms:   mgr,
		Token:    hostToken,
		HMACKey:  hmacKey,
		ExecAuth: iss,
	}
	srv := server.New(server.Config{
		DataDir: dir,
		Token:   hostToken,
		HMACKey: hmacKey,
		Swarms:  mgr,
		MCP:     mcpExec,
	})
	t.Cleanup(func() { srv.Close() })

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	if err := mgr.SetSidecarURL(ts.URL); err != nil {
		t.Fatalf("SetSidecarURL: %v", err)
	}

	coordConv := "conv-coord-nc2-e2e"
	ctx := context.Background()
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "NC-2 Style #3 Gate Witness E2E",
		GoalPurpose:       "Execute signed Ed25519 WitnessReview in <500ms at 0 LLM tokens",
		CoordinatorConvID: coordConv,
		WorkspaceURIs:     []string{"file://" + wsDir},
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	// Spawn a Style #3 executable verifier (auto-detects TransportExec from agent name too).
	gateWit, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "gate-wit",
		Role:         swarm.RoleVerifier,
		Agent:        "zero-token-gate-witness",
		Brief:        "Deterministic zero-token gate witness",
	})
	if err != nil {
		t.Fatalf("SpawnMember(gate-wit): %v", err)
	}
	wantConvID := activeconv.ExecConvID(sid, "gate-wit")
	if gateWit.Transport != swarm.TransportExec {
		t.Fatalf("expected Transport=%q, got %q", swarm.TransportExec, gateWit.Transport)
	}
	if gateWit.ConversationID != wantConvID || !activeconv.IsExecConvID(gateWit.ConversationID) || !activeconv.IsSyntheticConvID(gateWit.ConversationID) {
		t.Fatalf("unexpected Style #3 convID %q (want %q)", gateWit.ConversationID, wantConvID)
	}
	if gateWit.ExecTokenID == "" || gateWit.ExecTokenExpiresAt == nil {
		t.Fatalf("expected non-secret exec token audit metadata on MemberRecord, got %+v", gateWit)
	}

	// Verify active_convs/ shards NEVER write a shard for exec: synthetic convID!
	if shard := activeconv.ShardPath(dir, gateWit.ConversationID); shard != "" {
		t.Fatalf("expected ShardPath empty for exec: synthetic convID, got %q", shard)
	}

	// Retrieve minted in-memory ExecAuthEnvelope and verify bearer token is NOT leaked in SwarmSnapshot JSON.
	env, ok := mgr.ExecAuthEnvelope(sid, "gate-wit")
	if !ok {
		t.Fatal("expected ExecAuthEnvelope stored for Style #3 member gate-wit")
	}
	if env.SidecarURL != ts.URL || env.SwarmID != sid || env.MemberName != "gate-wit" || env.Role != swarm.RoleVerifier || env.PublicID != gateWit.PublicID {
		t.Fatalf("unexpected ExecAuthEnvelope binding: %+v", env)
	}
	snapNow, _ := mgr.GetSwarm(sid)
	snapJSON, _ := json.Marshal(snapNow)
	if strings.Contains(string(snapJSON), env.ExecToken) {
		t.Fatal("security violation: raw exec bearer token leaked into SwarmSnapshot JSON!")
	}

	// Spawn a normal worker, create + claim + report task t_gate.
	w1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        "Implement manifest deliverable",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            sid,
		CallerConvID:       coordConv,
		Name:               "t_gate",
		Purpose:            "Deliver verified manifest",
		AcceptanceCriteria: "manifest.json exists with status=ok",
		Witnesses:          []string{"gate-wit"},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_gate",
		Assignee:     w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID:      sid,
		CallerConvID: w1.ConversationID,
		TaskName:     "t_gate",
		Content:      "Deliverable verified: manifest.json written with status=ok.",
		Summary:      "Manifest ready",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}

	// Execute real Style #3 GateWitnessEngine over loopback HTTPClient with member-scoped exec token!
	client, err := execagents.NewHTTPClient(env)
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	engine := execagents.NewGateWitnessEngine()
	payloadRaw, _ := json.Marshal(execagents.GateWitnessPayload{
		SwarmID:  sid,
		TaskName: "t_gate",
		WorkDir:  wsDir,
		Checks: []execagents.GateCheckSpec{
			{Name: "manifest_exists", Kind: "file_exists", Path: "manifest.json", MustContain: []string{`"status":"ok"`}},
			{Name: "manifest_json", Kind: "json_valid", Path: "manifest.json", RequiredKeys: []string{"status", "version"}},
			{Name: "artifact_readback", Kind: "artifact_check", MustContain: []string{"Deliverable verified"}},
		},
	})

	start := time.Now()
	turnResp, err := engine.HandleTurn(ctx, client, env, execagents.TurnRequest{
		ID:            "turn-1",
		Type:          "turn",
		SwarmID:       sid,
		TaskName:      "t_gate",
		WorkspaceRoot: wsDir,
		Payload:       payloadRaw,
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("GateWitnessEngine.HandleTurn failed: %v (resp=%+v)", err, turnResp)
	}
	t.Logf("Style #3 signed WitnessReview completed in %v (0 LLM tokens, budget=%v)", elapsed, execReviewLatencyBudget)
	if elapsed >= execReviewLatencyBudget {
		t.Fatalf("expected Style #3 signed WitnessReview in <%v, took %v", execReviewLatencyBudget, elapsed)
	}
	if turnResp.Action != "approve" {
		t.Fatalf("expected action=approve, got %+v", turnResp)
	}
	gateData, ok := turnResp.Data.(execagents.GateWitnessResult)
	if !ok || !gateData.ReviewSubmitted || !gateData.Passed || gateData.Dissent {
		t.Fatalf("unexpected GateWitnessResult: %+v", turnResp.Data)
	}

	// Verify real Ed25519 WitnessReview settled t_gate cleanly and passes offline Nexum proof verification!
	after, _ := mgr.GetSwarm(sid)
	taskRec := after.Tasks["t_gate"]
	if taskRec == nil || len(taskRec.Reviews) != 1 || taskRec.Reviews[0].Witness != "gate-wit" || taskRec.Reviews[0].WitnessID != gateWit.PublicID {
		t.Fatalf("expected signed WitnessReview by @gate-wit (%s), got %+v", gateWit.PublicID, taskRec)
	}
	if taskRec.Status != swarm.TaskStatusAccepted {
		t.Fatalf("expected AutoSettle to accept t_gate after Style #3 witness approval, got status=%s", taskRec.Status)
	}
	vReport, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil || !vReport.AllVerified {
		t.Fatalf("VerifySwarmProofs offline proof failed: err=%v report=%+v", err, vReport)
	}

	// Verify HTTP route least-privilege scoping for member-scoped exec tokens:
	// 1. Allowed: GET /api/swarms/{own_swarm}
	var swarmResp map[string]any
	if err := client.GetJSON(ctx, "/api/swarms/"+sid, &swarmResp); err != nil {
		t.Fatalf("expected GET own swarm allowed for exec token, got err=%v", err)
	}
	// 2. Forbidden: GET /api/swarms/{other_swarm}
	if err := client.GetJSON(ctx, "/api/swarms/swm-other-unauthorized", &swarmResp); err == nil || !strings.Contains(err.Error(), "HTTP 403") {
		t.Fatalf("expected HTTP 403 on cross-swarm GET with exec token, got err=%v", err)
	}
	// 3. Forbidden: POST /api/swarms/{own_swarm}/finish (host-only endpoint)
	if err := client.PostJSON(ctx, "/api/swarms/"+sid+"/finish", map[string]any{"status": "completed"}, nil); err == nil || !strings.Contains(err.Error(), "HTTP 403") {
		t.Fatalf("expected HTTP 403 on host-only finish endpoint with exec token, got err=%v", err)
	}
	// 4. Forbidden: mismatched header token vs body _caller_exec_token
	otherToken, _, err := iss.Mint(execauth.MintRequest{
		SwarmID: sid, MemberName: "gate-wit", Role: swarm.RoleVerifier, PublicID: gateWit.PublicID, ConversationID: gateWit.ConversationID,
	})
	if err != nil {
		t.Fatalf("Mint otherToken: %v", err)
	}
	bodyBytes, _ := json.Marshal(map[string]any{
		"name": "nex_board_post",
		"arguments": map[string]any{
			"swarm_id":                       sid,
			"text":                           "mismatch",
			activeconv.CallerExecTokenField: otherToken,
		},
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/api/mcp/call", strings.NewReader(string(bodyBytes)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(execauth.HeaderExecToken, env.ExecToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP mismatch request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected HTTP 403 on header/body exec token mismatch, got %d", resp.StatusCode)
	}
}

func TestExecAuth_FailClosedOnForgedExpiredRevokedCrossSwarmAndCombined(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	now := time.Now().UTC()
	hmacKey := "nc2-security-matrix-key-32-bytes!!!!"
	iss, err := execauth.NewIssuerWithClock(hmacKey, func() time.Time { return now })
	if err != nil {
		t.Fatalf("NewIssuerWithClock: %v", err)
	}
	mgr.SetExecAuthIssuer(iss)

	exec := &mcp.Executor{
		Swarms:   mgr,
		Token:    "host-token-security-matrix-32-bytes!",
		HMACKey:  hmacKey,
		ExecAuth: iss,
	}

	ctx := context.Background()
	coordA := "conv-coord-sec-a"
	coordB := "conv-coord-sec-b"
	snapA, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Swarm A", GoalPurpose: "Sec A", CoordinatorConvID: coordA})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	snapB, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Swarm B", GoalPurpose: "Sec B", CoordinatorConvID: coordB})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}

	memA, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snapA.SwarmID,
		CallerConvID: coordA,
		Name:         "exec-a",
		Role:         swarm.RoleVerifier,
		Agent:        "zero-token-gate-witness",
		Transport:    swarm.TransportExec,
		Brief:        "Style #3 verifier A",
	})
	if err != nil {
		t.Fatalf("SpawnMember exec-a: %v", err)
	}
	envA, ok := mgr.ExecAuthEnvelope(snapA.SwarmID, "exec-a")
	if !ok {
		t.Fatal("missing ExecAuthEnvelope for exec-a")
	}

	// 1. Valid exec token succeeds on own swarm board post.
	okRes := exec.Execute(ctx, "nex_board_post", map[string]any{
		activeconv.CallerExecTokenField: envA.ExecToken,
		"text":                          "valid exec board check-in",
		"silent":                        true,
	})
	if okRes.IsError {
		t.Fatalf("expected valid exec token to succeed on own swarm, got error: %s", firstText(okRes))
	}

	// 2. Empty/malformed exec token fails closed.
	for _, bad := range []any{"", "   ", 12345, "nexexec1.bad.sig"} {
		res := exec.Execute(ctx, "nex_board_post", map[string]any{
			activeconv.CallerExecTokenField: bad,
			"swarm_id":                      snapA.SwarmID,
			"text":                          "bad",
		})
		if !res.IsError {
			t.Fatalf("expected bad exec token %v to fail closed", bad)
		}
	}

	// 3. Wrong signing key (forged token) fails closed.
	wrongIss, _ := execauth.NewIssuer("completely-different-secret-key-32b!")
	forgedTok, _, err := wrongIss.Mint(execauth.MintRequest{
		SwarmID: snapA.SwarmID, MemberName: "exec-a", Role: swarm.RoleVerifier, PublicID: memA.PublicID, ConversationID: memA.ConversationID,
	})
	if err != nil {
		t.Fatalf("wrongIss.Mint: %v", err)
	}
	if res := exec.Execute(ctx, "nex_board_post", map[string]any{
		activeconv.CallerExecTokenField: forgedTok,
		"text":                          "forged",
	}); !res.IsError || !strings.Contains(firstText(res), "invalid token signature") {
		t.Fatalf("expected forged signature rejection, got isError=%v text=%q", res.IsError, firstText(res))
	}

	// 4. Cross-swarm scope escape fails closed (both top-level and batch items[]).
	if res := exec.Execute(ctx, "nex_board_post", map[string]any{
		activeconv.CallerExecTokenField: envA.ExecToken,
		"swarm_id":                      snapB.SwarmID,
		"text":                          "cross-swarm escape",
	}); !res.IsError || !strings.Contains(firstText(res), "scope mismatch") {
		t.Fatalf("expected cross-swarm scope mismatch, got isError=%v text=%q", res.IsError, firstText(res))
	}
	if res := exec.Execute(ctx, "nex_witness_review", map[string]any{
		activeconv.CallerExecTokenField: envA.ExecToken,
		"reviews": []any{
			map[string]any{"swarm_id": snapB.SwarmID, "task_name": "t_foreign", "dissent": false, "assessment": "smuggled"},
		},
	}); !res.IsError || !strings.Contains(firstText(res), "scope mismatch") {
		t.Fatalf("expected batch reviews[] cross-swarm scope mismatch, got isError=%v text=%q", res.IsError, firstText(res))
	}

	// 5. Combined PreToolUse HMAC + exec token fails closed.
	if res := exec.Execute(ctx, "nex_board_post", map[string]any{
		mcp.CallerConvField:             coordA,
		mcp.CallerStepField:             1,
		mcp.CallerSigField:              mcp.SignCaller(hmacKey, coordA, 1, "nex_board_post"),
		activeconv.CallerExecTokenField: envA.ExecToken,
		"text":                          "dual auth",
	}); !res.IsError || !strings.Contains(firstText(res), "ambiguous authentication") {
		t.Fatalf("expected ambiguous auth rejection, got isError=%v text=%q", res.IsError, firstText(res))
	}

	// 6. Token rotation immediately invalidates prior token; new token succeeds.
	rotEnv, err := mgr.RotateExecToken(snapA.SwarmID, "exec-a", 2*time.Minute)
	if err != nil {
		t.Fatalf("RotateExecToken: %v", err)
	}
	if res := exec.Execute(ctx, "nex_board_post", map[string]any{
		activeconv.CallerExecTokenField: envA.ExecToken,
		"text":                          "stale rotated token",
	}); !res.IsError || !strings.Contains(firstText(res), "revoked") {
		t.Fatalf("expected pre-rotation token revoked, got isError=%v text=%q", res.IsError, firstText(res))
	}
	// 6b. Restart-persistence: even with a brand-new execauth.Issuer (empty in-memory
	//     revocation tables after daemon restart), persisted MemberRecord.ExecTokenGeneration
	//     MUST still reject pre-rotation tokens fail-closed!
	restartedIss, err := execauth.NewIssuerWithClock(hmacKey, func() time.Time { return now })
	if err != nil {
		t.Fatalf("restarted NewIssuerWithClock: %v", err)
	}
	restartedExec := &mcp.Executor{Swarms: mgr, Token: exec.Token, HMACKey: hmacKey, ExecAuth: restartedIss}
	if res := restartedExec.Execute(ctx, "nex_board_post", map[string]any{
		activeconv.CallerExecTokenField: envA.ExecToken,
		"text":                          "pre-rotation token replayed after restart",
	}); !res.IsError || !strings.Contains(firstText(res), "superseded by persisted member generation") {
		t.Fatalf("expected persisted generation floor to reject stale token post-restart, got isError=%v text=%q", res.IsError, firstText(res))
	}
	if res := exec.Execute(ctx, "nex_board_post", map[string]any{
		activeconv.CallerExecTokenField: rotEnv.ExecToken,
		"text":                          "rotated token ok",
		"silent":                        true,
	}); res.IsError {
		t.Fatalf("expected rotated token to succeed, got %s", firstText(res))
	}

	// 7. Expiration fails closed.
	now = now.Add(5 * time.Minute)
	if res := exec.Execute(ctx, "nex_board_post", map[string]any{
		activeconv.CallerExecTokenField: rotEnv.ExecToken,
		"text":                          "expired token",
	}); !res.IsError || !strings.Contains(firstText(res), "expired") {
		t.Fatalf("expected expired token rejected, got isError=%v text=%q", res.IsError, firstText(res))
	}

	// 8. Mint fresh token, then KillMember -> immediately revoked and member killed.
	rotEnv2, err := mgr.RotateExecToken(snapA.SwarmID, "exec-a", 10*time.Minute)
	if err != nil {
		t.Fatalf("RotateExecToken 2: %v", err)
	}
	if _, err := mgr.KillMember(ctx, snapA.SwarmID, coordA, "exec-a", false); err != nil {
		t.Fatalf("KillMember(exec-a): %v", err)
	}
	if res := exec.Execute(ctx, "nex_board_post", map[string]any{
		activeconv.CallerExecTokenField: rotEnv2.ExecToken,
		"text":                          "killed member token",
	}); !res.IsError {
		t.Fatalf("expected killed member exec token rejected, got success")
	}
}

func TestMCP_HealerActionsDispatchAndSchema(t *testing.T) {
	// 1. Verify nex_worker_manage ToolDefinition advertises swap_stalled_witness and break_review_pin_livelock.
	var found bool
	for _, td := range mcp.ToolDefinitions() {
		if td.Name != "nex_worker_manage" {
			continue
		}
		found = true
		props, _ := td.InputSchema["properties"].(map[string]any)
		for _, k := range []string{"task_name", "stalled_witness", "replacement_witness"} {
			if _, ok := props[k]; !ok {
				t.Fatalf("nex_worker_manage missing property %q", k)
			}
		}
		if !strings.Contains(td.Description, "swap_stalled_witness") || !strings.Contains(td.Description, "break_review_pin_livelock") {
			t.Fatalf("nex_worker_manage description missing healer verbs: %s", td.Description)
		}
	}
	if !found {
		t.Fatal("nex_worker_manage tool definition not found")
	}

	// 2. Verify MCP dispatch rejects worker caller and enforces stall/pin guards for RoleHealer.
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	hmacKey := "nc2-healer-mcp-dispatch-key-32bytes!"
	exec := &mcp.Executor{Swarms: mgr, HMACKey: hmacKey, Token: hmacKey}

	coordConv := "conv-coord-healer-mcp"
	initRes := signedCall(t, exec, hmacKey, coordConv, "nex_swarm_init", map[string]any{
		"title":        "Healer MCP Test",
		"goal_purpose": "Verify MCP healer action dispatch",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init: %s", firstText(initRes))
	}
	sid := initRes.StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	healer, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "h1", Role: swarm.RoleHealer, Brief: "healer",
	})
	if err != nil {
		t.Fatalf("SpawnMember(h1): %v", err)
	}
	w1, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	v1, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, StartParked: true, Brief: "v1",
	})
	if err != nil {
		t.Fatalf("SpawnMember(v1): %v", err)
	}
	v2, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "v2", Role: swarm.RoleVerifier, StartParked: true, Brief: "v2",
	})
	if err != nil {
		t.Fatalf("SpawnMember(v2): %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_mcp_h", Purpose: "Test", Witnesses: []string{v1.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_mcp_h", Assignee: w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_mcp_h", Content: "done", Summary: "done",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}

	// Worker calling swap_stalled_witness via MCP MUST fail closed.
	wRes := signedCall(t, exec, hmacKey, w1.ConversationID, "nex_worker_manage", map[string]any{
		"action":              "swap_stalled_witness",
		"task_name":           "t_mcp_h",
		"stalled_witness":     v1.Name,
		"replacement_witness": v2.Name,
	})
	if !wRes.IsError || !strings.Contains(firstText(wRes), "only healer or coordinator") {
		t.Fatalf("expected worker rejected on swap_stalled_witness, got isError=%v text=%q", wRes.IsError, firstText(wRes))
	}

	// Healer calling swap_stalled_witness at <90s MUST hit kernel stall guard cleanly (proving MCP routing + RoleHealer auth).
	hRes := signedCall(t, exec, hmacKey, healer.ConversationID, "nex_worker_manage", map[string]any{
		"action":              "swap_stalled_witness",
		"task_name":           "t_mcp_h",
		"stalled_witness":     v1.Name,
		"replacement_witness": v2.Name,
	})
	if !hRes.IsError || !strings.Contains(firstText(hRes), "kernel stall guard") {
		t.Fatalf("expected healer to reach kernel stall guard, got isError=%v text=%q", hRes.IsError, firstText(hRes))
	}

	// Healer calling break_review_pin_livelock on task without review_pin reaches kernel check cleanly.
	pRes := signedCall(t, exec, hmacKey, healer.ConversationID, "nex_worker_manage", map[string]any{
		"action":    "break_review_pin_livelock",
		"task_name": "t_mcp_h",
	})
	if !pRes.IsError || !strings.Contains(firstText(pRes), "does not hold an active review_pin") {
		t.Fatalf("expected healer to reach review_pin check, got isError=%v text=%q", pRes.IsError, firstText(pRes))
	}
}

func TestWave1AgentManifests_MCPConfigAndCommandSpec(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	// 1. Validate the 4 pure Style #3 command_spec manifests.
	style3Want := map[string]string{
		"zero-token-gate-witness": "bin/nectere-gate-witness",
		"crypto-proof-verifier":   "bin/nectere-proof-verifier",
		"throughput-pacer-daemon": "bin/nectere-pacer",
		"tree-budget-treasurer":   "bin/nectere-budget-treasurer",
	}
	for name, wantCmd := range style3Want {
		raw, err := os.ReadFile(filepath.Join(root, "agents", name, "agent.json"))
		if err != nil {
			t.Fatalf("read %s/agent.json: %v", name, err)
		}
		var m struct {
			Name        string `json:"name"`
			MainAgent   bool   `json:"main_agent"`
			Subagent    bool   `json:"subagent"`
			CommandSpec struct {
				Command string `json:"command"`
			} `json:"command_spec"`
		}
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal %s/agent.json: %v", name, err)
		}
		if m.Name != name || m.MainAgent || !m.Subagent || m.CommandSpec.Command != wantCmd {
			t.Fatalf("unexpected Style #3 manifest for %s: %+v", name, m)
		}
	}

	// 2. Validate the 2 Wave-1 LLM agent manifests (liveness-deadlock-healer, kv-prefix-primer)
	//    use portable agent.md with inheritMcp: true and remain strictly read-only at the tool boundary.
	forbiddenTools := map[string]bool{
		"write_file": true, "edit_file": true, "run_command": true,
		"swarm_manage": true, "swarm_post_message": true, "swarm_read_board": true, "swarm_wait": true,
	}
	for _, name := range []string{"liveness-deadlock-healer", "kv-prefix-primer"} {
		rawMD, err := os.ReadFile(filepath.Join(root, "agents", name, "agent.md"))
		if err != nil {
			t.Fatalf("read agents/%s/agent.md: %v", name, err)
		}
		parts := strings.SplitN(string(rawMD), "---\n", 3)
		if len(parts) < 3 {
			t.Fatalf("agents_portable/%s/agent.md missing YAML frontmatter", name)
		}
		var fm struct {
			Name       string   `yaml:"name"`
			Tools      []string `yaml:"tools"`
			InheritMCP bool     `yaml:"inheritMcp"`
		}
		if err := yaml.Unmarshal([]byte(parts[1]), &fm); err != nil {
			t.Fatalf("unmarshal agents_portable/%s/agent.md frontmatter: %v", name, err)
		}
		if fm.Name != name || !fm.InheritMCP {
			t.Fatalf("agents_portable/%s/agent.md unexpected frontmatter: %+v", name, fm)
		}
		for _, tool := range fm.Tools {
			if forbiddenTools[tool] {
				t.Fatalf("agents_portable/%s/agent.md must not mount mutating/shell/swarm tool %q", name, tool)
			}
		}
	}
}
