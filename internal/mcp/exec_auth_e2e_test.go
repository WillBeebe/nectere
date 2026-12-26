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

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"gopkg.in/yaml.v3"
)

func mustReadExt(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func firstText(res mcp.CallResult) string {
	for _, b := range res.Content {
		if t := strings.TrimSpace(b.Text); t != "" {
			return t
		}
	}
	return ""
}

type mcpExtHarness struct {
	Dir, HMACKey, Token string
	Mgr                 *swarm.Manager
	Iss                 *execauth.Issuer
	Exec                *mcp.Executor
}

func newMCPExtHarness(t *testing.T, withIssuer bool, clock func() time.Time) *mcpExtHarness {
	t.Helper()
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	hmacKey, tok := "test-hmac-key-ext-mcp-32-bytes-min!!", "host-master-token-32-bytes-minimum!"
	var iss *execauth.Issuer
	if withIssuer {
		if clock != nil {
			iss, err = execauth.NewIssuerWithClock(hmacKey, clock)
		} else {
			iss, err = execauth.NewIssuer(hmacKey)
		}
		if err != nil {
			t.Fatalf("NewIssuer: %v", err)
		}
		mgr.SetExecAuthIssuer(iss)
	}
	return &mcpExtHarness{Dir: dir, Mgr: mgr, Iss: iss, HMACKey: hmacKey, Token: tok,
		Exec: &mcp.Executor{Swarms: mgr, Token: tok, HMACKey: hmacKey, ExecAuth: iss}}
}

func mergeExtArgs(maps ...map[string]any) map[string]any {
	out := map[string]any{}
	for _, m := range maps {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

func assertExtText(t *testing.T, label, hay string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(hay, w) {
			t.Fatalf("%s missing %q:\n%s", label, w, hay)
		}
	}
}

func (h *mcpExtHarness) call(convID, tool string, args map[string]any) mcp.CallResult {
	return h.Exec.Execute(context.Background(), tool, mergeExtArgs(args, map[string]any{
		mcp.CallerConvField: convID, mcp.CallerStepField: 1, mcp.CallerSigField: mcp.SignCaller(h.HMACKey, convID, 1, tool),
	}))
}

func (h *mcpExtHarness) mustCall(t *testing.T, convID, tool string, args map[string]any) mcp.CallResult {
	t.Helper()
	res := h.call(convID, tool, args)
	if res.IsError {
		t.Fatalf("%s failed: %s", tool, firstText(res))
	}
	return res
}

func (h *mcpExtHarness) mustText(t *testing.T, convID, tool string, args map[string]any, wants ...string) mcp.CallResult {
	t.Helper()
	res := h.mustCall(t, convID, tool, args)
	assertExtText(t, tool, firstText(res), wants...)
	return res
}

func (h *mcpExtHarness) assertErr(t *testing.T, convID, tool string, args map[string]any, want string) {
	t.Helper()
	if res := h.call(convID, tool, args); !res.IsError || (want != "" && !strings.Contains(firstText(res), want)) {
		t.Fatalf("%s expected error %q, got %q", tool, want, firstText(res))
	}
}

type mcpStep struct {
	conv, tool string
	args       map[string]any
}

func (h *mcpExtHarness) initSwarm(t *testing.T, convID, title, purpose string, extra map[string]any) string {
	t.Helper()
	return h.mustCall(t, convID, "nex_swarm_init", mergeExtArgs(map[string]any{"title": title, "goal_purpose": purpose}, extra)).StructuredContent.(*swarm.SwarmSnapshot).SwarmID
}

func (h *mcpExtHarness) spawnMap(t *testing.T, convID, sid string, members ...map[string]any) map[string]string {
	t.Helper()
	h.mustCall(t, convID, "nex_worker_spawn", map[string]any{"swarm_id": sid, "members": members})
	snap, _ := h.Mgr.GetSwarm(sid)
	out := make(map[string]string, len(snap.Members))
	for n, m := range snap.Members {
		out[n] = m.ConversationID
	}
	return out
}

func (h *mcpExtHarness) callAll(t *testing.T, sid string, steps ...mcpStep) {
	t.Helper()
	for _, st := range steps {
		h.mustCall(t, st.conv, st.tool, mergeExtArgs(map[string]any{"swarm_id": sid}, st.args))
	}
}

func (h *mcpExtHarness) execTok(tok, tool string, args map[string]any) mcp.CallResult {
	return h.Exec.Execute(context.Background(), tool, mergeExtArgs(args, map[string]any{activeconv.CallerExecTokenField: tok}))
}

func (h *mcpExtHarness) setupReportedTask(t *testing.T, sid, coordConv, wConv, worker, witness, task, purpose, ac, content, summary string) {
	t.Helper()
	tryExtV(h.Mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: sid, CallerConvID: coordConv, Name: task, Purpose: purpose, AcceptanceCriteria: ac, Witnesses: []string{witness}}))(t, "CreateTask")
	tryExtV(h.Mgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: task, Assignee: worker}))(t, "ClaimTask")
	tryExtV(h.Mgr.ReportWork(swarm.ReportWorkRequest{SwarmID: sid, CallerConvID: wConv, TaskName: task, Content: content, Summary: summary}))(t, "ReportWork")
}

func tryExtV[T any](v T, err error) func(*testing.T, string) T {
	return func(t *testing.T, op string) T {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		return v
	}
}

func assertExecErr(t *testing.T, exec *mcp.Executor, tool string, args map[string]any, want string) {
	t.Helper()
	if res := exec.Execute(context.Background(), tool, args); !res.IsError || (want != "" && !strings.Contains(strings.ToLower(firstText(res)), want)) {
		t.Fatalf("%s expected error %q, got %q", tool, want, firstText(res))
	}
}

func (h *mcpExtHarness) mustSpawn(t *testing.T, req swarm.SpawnMemberRequest) *swarm.MemberRecord {
	t.Helper()
	m, err := h.Mgr.SpawnMember(context.Background(), req)
	if err != nil {
		t.Fatalf("SpawnMember(%s): %v", req.Name, err)
	}
	return m
}

func assertExtToolProps(t *testing.T, name string, want ...string) mcp.ToolDef {
	t.Helper()
	for _, td := range mcp.ToolDefinitions() {
		if td.Name == name {
			props, _ := td.InputSchema["properties"].(map[string]any)
			for _, k := range want {
				if _, exists := props[k]; !exists {
					t.Fatalf("%s schema missing property %q", name, k)
				}
			}
			return td
		}
	}
	t.Fatalf("%s missing from mcp.ToolDefinitions()", name)
	return mcp.ToolDef{}
}

func TestExecAuth_UnsignedDirectLoopbackMutationsStillFailClosed(t *testing.T) {
	h := newMCPExtHarness(t, true, nil)
	sid := h.initSwarm(t, "conv-coord-unsigned-guard", "Fail Closed Unsigned Test", "Verify unsigned direct loopback mutations fail closed", nil)

	for _, tc := range []struct {
		tool string
		args map[string]any
	}{
		{"nex_witness_review", map[string]any{"swarm_id": sid, "task_name": "t1", "dissent": false, "assessment": "forged"}},
		{"nex_work_report", map[string]any{"swarm_id": sid, "task_name": "t1", "content": "forged", "summary": "forged"}},
		{"nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t1"}},
		{"nex_task_create", map[string]any{"swarm_id": sid, "name": "t1", "purpose": "forged"}},
		{"nex_board_post", map[string]any{"swarm_id": sid, "text": "forged"}},
		{"nex_blackboard_put", map[string]any{"swarm_id": sid, "kind": "finding", "domain": "sec", "title": "x", "body": "y"}},
		{"nex_worker_manage", map[string]any{"swarm_id": sid, "action": "kill", "name": "w1"}},
		{"nex_worker_manage", map[string]any{"swarm_id": sid, "action": "swap_stalled_witness", "task_name": "t1", "stalled_witness": "v1"}},
		{"nex_worker_manage", map[string]any{"swarm_id": sid, "action": "break_review_pin_livelock", "task_name": "t1"}},
	} {
		assertExecErr(t, h.Exec, tc.tool, tc.args, "unverified caller identity")
	}
	if statusRes := h.Exec.Execute(context.Background(), "nex_swarm_status", map[string]any{"swarm_id": sid}); statusRes.IsError {
		t.Fatalf("unsigned read-only status failed: %s", firstText(statusRes))
	}
}

func TestExecAuth_Style3GateWitnessSignedReviewSub500msZeroTokens(t *testing.T) {
	wsDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(wsDir, "manifest.json"), []byte(`{"status":"ok","version":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	h := newMCPExtHarness(t, true, nil)
	srv := server.New(server.Config{DataDir: h.Dir, Token: h.Token, HMACKey: h.HMACKey, Swarms: h.Mgr, MCP: h.Exec})
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() { ts.Close(); srv.Close() })
	if err := h.Mgr.SetSidecarURL(ts.URL); err != nil {
		t.Fatal(err)
	}

	ctx, coordConv := context.Background(), "conv-coord-nc2-e2e"
	sid := h.initSwarm(t, coordConv, "NC-2 Style #3 Gate Witness E2E", "Execute signed Ed25519 WitnessReview in <500ms at 0 LLM tokens", map[string]any{
		"workspace_uris": []string{"file://" + wsDir}, "auto_settle": true,
	})
	gateWit := h.mustSpawn(t, swarm.SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "gate-wit", Role: swarm.RoleVerifier, Agent: "zero-token-gate-witness", Brief: "witness"})
	if gateWit.Transport != swarm.TransportExec || gateWit.ConversationID != activeconv.ExecConvID(sid, "gate-wit") ||
		!activeconv.IsExecConvID(gateWit.ConversationID) || !activeconv.IsSyntheticConvID(gateWit.ConversationID) ||
		gateWit.ExecTokenID == "" || gateWit.ExecTokenExpiresAt == nil || activeconv.ShardPath(h.Dir, gateWit.ConversationID) != "" {
		t.Fatalf("unexpected Style #3 member metadata: %+v", gateWit)
	}
	env, ok := h.Mgr.ExecAuthEnvelope(sid, "gate-wit")
	if !ok || env.SidecarURL != ts.URL || env.SwarmID != sid || env.MemberName != "gate-wit" || env.Role != swarm.RoleVerifier || env.PublicID != gateWit.PublicID {
		t.Fatalf("unexpected ExecAuthEnvelope: ok=%t env=%+v", ok, env)
	}
	snapNow, _ := h.Mgr.GetSwarm(sid)
	if snapJSON, _ := json.Marshal(snapNow); strings.Contains(string(snapJSON), env.ExecToken) {
		t.Fatal("raw exec bearer token leaked into SwarmSnapshot JSON")
	}

	w1 := h.mustSpawn(t, swarm.SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "worker"})
	h.setupReportedTask(t, sid, coordConv, w1.ConversationID, w1.Name, "gate-wit", "t_gate", "Deliver", "manifest.json ok", "Deliverable verified: manifest.json written with status=ok.", "Manifest ready")

	client := tryExtV(execagents.NewHTTPClient(env))(t, "NewHTTPClient")
	payloadRaw, _ := json.Marshal(execagents.GateWitnessPayload{
		SwarmID: sid, TaskName: "t_gate",
		Checks: []execagents.GateCheckSpec{
			{Name: "manifest_exists", Kind: "file_exists"},
			{Name: "artifact_readback", Kind: "artifact_check"},
		},
	})
	start := time.Now()
	turnResp, err := (&fakeGateWitnessEngine{}).HandleTurn(ctx, client, env, execagents.TurnRequest{
		ID: "turn-1", Type: "turn", SwarmID: sid, TaskName: "t_gate", WorkspaceRoot: wsDir, Payload: payloadRaw,
	})
	elapsed := time.Since(start)
	t.Logf("Style #3 signed WitnessReview completed in %v (0 LLM tokens, budget=%v)", elapsed, execReviewLatencyBudget)
	if err != nil || elapsed >= execReviewLatencyBudget || turnResp.Action != "approve" {
		t.Fatalf("HandleTurn err=%v elapsed=%v budget=%v resp=%+v", err, elapsed, execReviewLatencyBudget, turnResp)
	}
	if gd, ok := turnResp.Data.(fakeGateWitnessResult); !ok || !gd.ReviewSubmitted || !gd.Passed || gd.Dissent {
		t.Fatalf("unexpected GateWitnessResult: %+v", turnResp.Data)
	}
	after, _ := h.Mgr.GetSwarm(sid)
	tr := after.Tasks["t_gate"]
	if tr == nil || len(tr.Reviews) != 1 || tr.Reviews[0].Witness != "gate-wit" || tr.Reviews[0].WitnessID != gateWit.PublicID || tr.Status != swarm.TaskStatusAccepted {
		t.Fatalf("unexpected settled t_gate: %+v", tr)
	}
	if vr, err := h.Mgr.VerifySwarmProofs(sid, false); err != nil || !vr.AllVerified {
		t.Fatalf("VerifySwarmProofs failed: err=%v report=%+v", err, vr)
	}

	var swarmResp map[string]any
	if err := client.GetJSON(ctx, "/api/swarms/"+sid, &swarmResp); err != nil {
		t.Fatalf("GET own swarm failed: %v", err)
	}
	for _, errCall := range []error{
		client.GetJSON(ctx, "/api/swarms/swm-other-unauthorized", &swarmResp),
		client.PostJSON(ctx, "/api/swarms/"+sid+"/finish", map[string]any{"status": "completed"}, nil),
	} {
		if errCall == nil || !strings.Contains(errCall.Error(), "HTTP 403") {
			t.Fatalf("expected HTTP 403, got %v", errCall)
		}
	}
	otherToken, _, err := h.Iss.Mint(execauth.MintRequest{SwarmID: sid, MemberName: "gate-wit", Role: swarm.RoleVerifier, PublicID: gateWit.PublicID, ConversationID: gateWit.ConversationID})
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes, _ := json.Marshal(map[string]any{"name": "nex_board_post", "arguments": map[string]any{"swarm_id": sid, "text": "mismatch", activeconv.CallerExecTokenField: otherToken}})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/api/mcp/call", strings.NewReader(string(bodyBytes)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(execauth.HeaderExecToken, env.ExecToken)
	resp := tryExtV(http.DefaultClient.Do(req))(t, "POST /api/mcp/call")
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected HTTP 403 on header/body mismatch, got %d", resp.StatusCode)
	}
}

func TestExecAuth_FailClosedOnForgedExpiredRevokedCrossSwarmAndCombined(t *testing.T) {
	now := time.Now().UTC()
	h := newMCPExtHarness(t, true, func() time.Time { return now })
	ctx, coordA, coordB := context.Background(), "conv-coord-sec-a", "conv-coord-sec-b"
	sidA, sidB := h.initSwarm(t, coordA, "Swarm A", "Sec A", nil), h.initSwarm(t, coordB, "Swarm B", "Sec B", nil)
	memA := h.mustSpawn(t, swarm.SpawnMemberRequest{SwarmID: sidA, CallerConvID: coordA, Name: "exec-a", Role: swarm.RoleVerifier, Agent: "zero-token-gate-witness", Transport: swarm.TransportExec, Brief: "vA"})
	envA, ok := h.Mgr.ExecAuthEnvelope(sidA, "exec-a")
	if !ok {
		t.Fatal("missing ExecAuthEnvelope for exec-a")
	}
	if okRes := h.execTok(envA.ExecToken, "nex_board_post", map[string]any{"text": "valid check-in", "silent": true}); okRes.IsError {
		t.Fatalf("valid exec token failed: %s", firstText(okRes))
	}

	wrongIss, _ := execauth.NewIssuer("completely-different-secret-key-32b!")
	forgedTok, _, err := wrongIss.Mint(execauth.MintRequest{SwarmID: sidA, MemberName: "exec-a", Role: swarm.RoleVerifier, PublicID: memA.PublicID, ConversationID: memA.ConversationID})
	if err != nil {
		t.Fatal(err)
	}
	for _, badTok := range []any{"", "   ", 12345, "nexexec1.bad.sig"} {
		assertExecErr(t, h.Exec, "nex_board_post", map[string]any{activeconv.CallerExecTokenField: badTok, "swarm_id": sidA, "text": "bad"}, "")
	}
	for _, tc := range []struct {
		tool, want string
		args       map[string]any
	}{
		{"nex_board_post", "invalid token signature", map[string]any{activeconv.CallerExecTokenField: forgedTok, "text": "forged"}},
		{"nex_board_post", "scope mismatch", map[string]any{activeconv.CallerExecTokenField: envA.ExecToken, "swarm_id": sidB, "text": "cross"}},
		{"nex_codex", "explicit swarm_id", map[string]any{activeconv.CallerExecTokenField: envA.ExecToken, "action": "status"}},
		{"nex_codex", "explicit swarm_id", map[string]any{activeconv.CallerExecTokenField: envA.ExecToken, "action": "status", "SwarmID": sidB}},
		{"nex_codex", "scope mismatch", map[string]any{activeconv.CallerExecTokenField: envA.ExecToken, "action": "status", "swarm_id": sidB}},
		{"nex_witness_review", "scope mismatch", map[string]any{activeconv.CallerExecTokenField: envA.ExecToken, "reviews": []any{map[string]any{"swarm_id": sidB, "task_name": "t_foreign", "dissent": false, "assessment": "smuggled"}}}},
		{"nex_board_post", "ambiguous authentication", map[string]any{mcp.CallerConvField: coordA, mcp.CallerStepField: 1, mcp.CallerSigField: mcp.SignCaller(h.HMACKey, coordA, 1, "nex_board_post"), activeconv.CallerExecTokenField: envA.ExecToken, "text": "dual"}},
	} {
		assertExecErr(t, h.Exec, tc.tool, tc.args, tc.want)
	}

	rotEnv := tryExtV(h.Mgr.RotateExecToken(sidA, "exec-a", 2*time.Minute))(t, "RotateExecToken1")
	restartedIss, _ := execauth.NewIssuerWithClock(h.HMACKey, func() time.Time { return now })
	restartedExec := &mcp.Executor{Swarms: h.Mgr, Token: h.Token, HMACKey: h.HMACKey, ExecAuth: restartedIss}
	assertPost := func(ex *mcp.Executor, tok, text, wantErr string) {
		t.Helper()
		args := map[string]any{activeconv.CallerExecTokenField: tok, "text": text, "silent": wantErr == ""}
		if wantErr != "" {
			assertExecErr(t, ex, "nex_board_post", args, wantErr)
		} else if res := ex.Execute(ctx, "nex_board_post", args); res.IsError {
			t.Fatalf("unexpected fail for %q: %s", text, firstText(res))
		}
	}
	assertPost(restartedExec, envA.ExecToken, "replay", "superseded by persisted member generation")
	assertPost(h.Exec, envA.ExecToken, "stale", "revoked")
	assertPost(h.Exec, rotEnv.ExecToken, "ok", "")
	now = now.Add(5 * time.Minute)
	assertPost(h.Exec, rotEnv.ExecToken, "expired", "expired")
	rotEnv2 := tryExtV(h.Mgr.RotateExecToken(sidA, "exec-a", 10*time.Minute))(t, "RotateExecToken2")
	tryExtV(h.Mgr.KillMember(ctx, sidA, coordA, "exec-a", false))(t, "KillMember")
	assertPost(h.Exec, rotEnv2.ExecToken, "killed", "revoked")
}

func TestMCP_HealerActionsDispatchAndSchema(t *testing.T) {
	td := assertExtToolProps(t, "nex_worker_manage", "task_name", "stalled_witness", "replacement_witness", "reason_code", "evidence_ref")
	if !strings.Contains(td.Description, "swap_stalled_witness") || !strings.Contains(td.Description, "break_review_pin_livelock") {
		t.Fatalf("nex_worker_manage description missing healer verbs")
	}
	props := td.InputSchema["properties"].(map[string]any)
	swDesc, _ := props["stalled_witness"].(map[string]any)["description"].(string)
	if strings.Contains(swDesc, ">90s") {
		t.Fatalf("stalled_witness description must not advertise legacy >90s wall-clock stall semantics: %q", swDesc)
	}
	h, coordConv := newMCPExtHarness(t, false, nil), "conv-coord-healer-mcp"
	sid := h.initSwarm(t, coordConv, "Healer MCP Test", "Verify healer dispatch", nil)
	convs := h.spawnMap(t, coordConv, sid,
		map[string]any{"name": "h1", "role": swarm.RoleHealer, "brief": "h1"},
		map[string]any{"name": "w1", "role": swarm.RoleWorker, "brief": "w1"},
		map[string]any{"name": "v1", "role": swarm.RoleVerifier, "start_parked": true, "brief": "v1"},
		map[string]any{"name": "v2", "role": swarm.RoleVerifier, "start_parked": true, "brief": "v2"},
	)
	h.setupReportedTask(t, sid, coordConv, convs["w1"], "w1", "v1", "t_mcp_h", "Test", "", "done", "done")

	for _, tc := range []struct {
		conv, want string
		args       map[string]any
	}{
		{convs["w1"], "only healer or coordinator", map[string]any{"action": "swap_stalled_witness", "task_name": "t_mcp_h", "stalled_witness": "v1", "replacement_witness": "v2", "reason_code": "confirmed_terminal_loss"}},
		{convs["h1"], "reason_code is required", map[string]any{"action": "swap_stalled_witness", "task_name": "t_mcp_h", "stalled_witness": "v1", "replacement_witness": "v2"}},
		{convs["h1"], "invalid reason_code", map[string]any{"action": "swap_stalled_witness", "task_name": "t_mcp_h", "stalled_witness": "v1", "replacement_witness": "v2", "reason_code": "elapsed_90s"}},
		{convs["h1"], "without confirmed terminal loss evidence", map[string]any{"action": "swap_stalled_witness", "task_name": "t_mcp_h", "stalled_witness": "v1", "replacement_witness": "v2", "reason_code": "confirmed_terminal_loss"}},
		{convs["h1"], "does not hold an active review_pin", map[string]any{"action": "break_review_pin_livelock", "task_name": "t_mcp_h"}},
	} {
		h.assertErr(t, tc.conv, "nex_worker_manage", tc.args, tc.want)
	}

	// Explicit explicit_release executes an in-place P2A review-slot transition on the same generation (no >90s fabrication).
	swapRes := h.mustCall(t, convs["h1"], "nex_worker_manage", map[string]any{
		"swarm_id":            sid,
		"action":              "swap_stalled_witness",
		"task_name":           "t_mcp_h",
		"stalled_witness":     "v1",
		"replacement_witness": "v2",
		"reason_code":         "explicit_release",
		"evidence_ref":        "operator-release-1",
		"reason":              "operator released v1 review slot",
	})
	swapTxt := firstText(swapRes)
	if strings.Contains(swapTxt, "> 90s") || !strings.Contains(swapTxt, "in_place_slot=true") || !strings.Contains(swapTxt, "explicit_release") {
		t.Fatalf("unexpected swap_stalled_witness output text: %q", swapTxt)
	}
	swapped, ok := swapRes.StructuredContent.(*swarm.SwapStalledWitnessResult)
	if !ok || swapped == nil {
		t.Fatalf("unexpected StructuredContent type %T", swapRes.StructuredContent)
	}
	if swapped.PriorGeneration != 1 || swapped.NewGeneration != 1 || swapped.ReplacementWitness != "v2" {
		t.Fatalf("expected in-place gen 1->1 swap to v2, got %+v", swapped)
	}
}

func TestWave1AgentManifests_MCPConfigAndCommandSpec(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	for name, wantCmd := range map[string]string{
		"zero-token-gate-witness": "bin/nectere-gate-witness", "crypto-proof-verifier": "bin/nectere-exec",
		"throughput-pacer-daemon": "bin/nectere-pacer", "tree-budget-treasurer": "bin/nectere-exec",
	} {
		var m struct {
			Name        string                   `json:"name"`
			MainAgent   bool                     `json:"main_agent"`
			Subagent    bool                     `json:"subagent"`
			CommandSpec struct{ Command string } `json:"command_spec"`
		}
		if json.Unmarshal(mustReadExt(t, filepath.Join(root, "agents", name, "agent.json")), &m) != nil ||
			m.Name != name || m.MainAgent || !m.Subagent || m.CommandSpec.Command != wantCmd {
			t.Fatalf("unexpected Style #3 manifest %s: %+v", name, m)
		}
	}
	forbidden := map[string]bool{"write_file": true, "edit_file": true, "run_command": true, "swarm_manage": true, "swarm_post_message": true, "swarm_read_board": true, "swarm_wait": true}
	for _, name := range []string{"liveness-deadlock-healer", "kv-prefix-primer"} {
		parts := strings.SplitN(string(mustReadExt(t, filepath.Join(root, "agents", name, "agent.md"))), "---\n", 3)
		var fm struct {
			Name       string
			Tools      []string
			InheritMCP bool `yaml:"inheritMcp"`
		}
		if len(parts) < 3 || yaml.Unmarshal([]byte(parts[1]), &fm) != nil || fm.Name != name || !fm.InheritMCP {
			t.Fatalf("agents/%s/agent.md invalid frontmatter: %+v", name, fm)
		}
		for _, tool := range fm.Tools {
			if forbidden[tool] {
				t.Fatalf("agents/%s/agent.md forbidden tool %q", name, tool)
			}
		}
	}
}

type fakeGateWitnessResult struct {
	ReviewSubmitted bool `json:"review_submitted"`
	Passed          bool `json:"passed"`
	Dissent         bool `json:"dissent"`
}

type fakeGateWitnessEngine struct{}

func (*fakeGateWitnessEngine) Name() string           { return "zero-token-gate-witness" }
func (*fakeGateWitnessEngine) Capabilities() []string { return []string{"witness/gate"} }
func (*fakeGateWitnessEngine) HandleTurn(ctx context.Context, client execagents.SidecarClient, auth activeconv.ExecAuthEnvelope, req execagents.TurnRequest) (execagents.TurnResponse, error) {
	var in execagents.GateWitnessPayload
	if err := req.DecodePayload(&in); err != nil {
		return execagents.TurnResponse{}, err
	}
	raw, err := os.ReadFile(filepath.Join(req.WorkspaceRoot, "manifest.json"))
	if err != nil || !strings.Contains(string(raw), `"status":"ok"`) {
		return execagents.TurnResponse{Action: "reject", Summary: "manifest check failed"}, nil
	}
	artRes, err := client.CallMCP(ctx, "nex_artifact_read", map[string]any{
		"swarm_id":  auth.SwarmID,
		"task_name": in.TaskName,
	})
	if err != nil {
		return execagents.TurnResponse{}, err
	}
	artText := artRes.FirstText()
	if sc, ok := artRes.StructuredContent.(map[string]any); ok {
		if c, ok := sc["content"].(string); ok && c != "" {
			artText = c
		}
	}
	if !strings.Contains(artText, "Deliverable verified") {
		return execagents.TurnResponse{Action: "reject", Summary: "artifact check failed"}, nil
	}
	if _, err := client.CallMCP(ctx, "nex_witness_review", map[string]any{
		"swarm_id":             auth.SwarmID,
		"task_name":            in.TaskName,
		"dissent":              false,
		"assessment":           "fake gate witness verified manifest.json and artifact",
		"expected_report_hash": in.ExpectedReportHash,
	}); err != nil {
		return execagents.TurnResponse{}, err
	}
	return execagents.TurnResponse{
		Action:   "approve",
		Summary:  "fake gate witness approved",
		Data:     fakeGateWitnessResult{ReviewSubmitted: true, Passed: true},
		MCPCalls: 2,
	}, nil
}
