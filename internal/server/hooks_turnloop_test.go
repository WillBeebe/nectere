package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type recordingHookCogitoEval struct {
	inner contract.CogitoEvaluator
	mu    sync.Mutex
	seen  []contract.TurnEvent
}

func (r *recordingHookCogitoEval) EvaluateLocal(ctx context.Context, input contract.CogitoInput) (contract.CogitoObservation, error) {
	r.mu.Lock()
	r.seen = append(r.seen, input.Event)
	r.mu.Unlock()
	return r.inner.EvaluateLocal(ctx, input)
}

func (r *recordingHookCogitoEval) snapshot() []contract.TurnEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]contract.TurnEvent, len(r.seen))
	copy(out, r.seen)
	return out
}

func (r *recordingHookCogitoEval) filter(fn func(contract.TurnEvent) bool) []contract.TurnEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []contract.TurnEvent
	for _, ev := range r.seen {
		if fn(ev) {
			out = append(out, ev)
		}
	}
	return out
}

func postRawJSON(t *testing.T, url string, body any, headers map[string]string) (int, map[string]any, string) {
	t.Helper()
	var raw []byte
	switch v := body.(type) {
	case string:
		raw = []byte(v)
	default:
		var err error
		raw, err = json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	var decoded map[string]any
	_ = json.Unmarshal(buf.Bytes(), &decoded)
	return resp.StatusCode, decoded, buf.String()
}

type hookTestLS struct {
	stubLS
	mu   sync.Mutex
	next int
}

func (f *hookTestLS) StartCascade(_ context.Context, _ lsclient.StartCascadeParams) (string, error) {
	f.mu.Lock()
	f.next++
	id := "conv-spawned-" + strconv.Itoa(f.next)
	f.mu.Unlock()
	return id, nil
}

func (f *hookTestLS) SendUserCascadeMessage(_ context.Context, _ lsclient.SendMessageParams) error {
	return nil
}

func (f *hookTestLS) CancelCascadeInvocation(_ context.Context, _ string, _ bool) error {
	return nil
}

func (f *hookTestLS) GetModels(_ context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_PRO_MAX", Label: "Gemini Pro Next"},
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next"},
		{ModelEnum: "MODEL_CLAUDE_SONNET", Label: "Claude Sonnet"},
	}, nil
}

func TestHandleHookTurnEvent_AuthPrivacyScopeDisabledAndUnavailable(t *testing.T) {
	const sidecarTok = "tok-hook-turn-auth"

	// 1. Unavailable state (Swarms == nil) -> 503 Service Unavailable.
	hUnavail := newServerTestHarness(t, false, func(c *Config) { c.Token = sidecarTok })
	tsUnavail := mustLiveServer(t, hUnavail.Handler)
	code, _, raw := postRawJSON(t, tsUnavail.URL+"/api/hooks/turn-event", map[string]any{
		"host": "claude", "conversation_id": "conv-1", "event": "post_tool_use_failure",
	}, map[string]string{"X-Sidecar-Token": sidecarTok})
	if code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when Swarms == nil, got %d (%s)", code, raw)
	}

	// 2. Live harness with ExecAuthIssuer for testing zero privilege escalation.
	iss, err := execauth.NewIssuer(strings.Repeat("k", execauth.MinKeyBytes))
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.LS = &hookTestLS{}
		c.Token = sidecarTok
	})
	h.Swarms.SetExecAuthIssuer(iss)
	ts := mustLiveServer(t, h.Handler)

	coordConv := "conv-coord-auth"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Hook Auth & Scope", GoalPurpose: "Verify host auth, privacy, scope, and disabled states",
		CoordinatorConvID: coordConv,
	})
	otherSnap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Other Swarm", GoalPurpose: "Cross-swarm scope isolation target",
		CoordinatorConvID: "conv-other-coord",
	})

	// Mint a valid exec token and verify it CANNOT call /api/hooks/turn-event.
	execTok, _, err := iss.Mint(execauth.MintRequest{
		SwarmID:    snap.SwarmID,
		MemberName: "exec-w1",
		Role:       swarm.RoleWorker,
		PublicID:   "pub-exec-w1",
		TTL:        10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Mint exec token: %v", err)
	}

	validBody := map[string]any{
		"host": "claude", "conversation_id": coordConv, "event": "post_tool_use_failure", "event_seq": "tu-auth-1",
	}

	// Auth failure matrix: missing, wrong, ?token= query param, Authorization Bearer, Exec Bearer -> all 401.
	for _, tc := range []struct {
		name    string
		url     string
		headers map[string]string
	}{
		{"missing_token", ts.URL + "/api/hooks/turn-event", nil},
		{"wrong_token", ts.URL + "/api/hooks/turn-event", map[string]string{"X-Sidecar-Token": "wrong"}},
		{"query_token_rejected", ts.URL + "/api/hooks/turn-event?token=" + sidecarTok, nil},
		{"bearer_sidecar_rejected", ts.URL + "/api/hooks/turn-event", map[string]string{"Authorization": "Bearer " + sidecarTok}},
		{"exec_bearer_rejected", ts.URL + "/api/hooks/turn-event", map[string]string{"Authorization": "Bearer " + execTok}},
	} {
		c, _, b := postRawJSON(t, tc.url, validBody, tc.headers)
		if c != http.StatusUnauthorized {
			t.Fatalf("%s: expected 401, got %d (%s)", tc.name, c, b)
		}
	}

	// 3. Disabled state (default-off TurnLoop == nil) -> 200 OK with enabled=false, ingested=0.
	code, resp, raw := postRawJSON(t, ts.URL+"/api/hooks/turn-event", validBody, map[string]string{"X-Sidecar-Token": sidecarTok})
	if code != http.StatusOK || resp["enabled"] != false || resp["skipped"] != "turnloop_disabled" {
		t.Fatalf("disabled TurnLoop expected 200 enabled=false, got %d (%s)", code, raw)
	}

	// Enable TurnLoop with recording CogitoEvaluator.
	recEval := &recordingHookCogitoEval{inner: cogito.NewEvaluator(cogito.EvaluatorConfig{})}
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-hook-auth")
	if _, err := h.Swarms.EnableTurnLoop(context.Background(), swarm.TurnLoopConfig{
		DBPath:           filepath.Join(t.TempDir(), "tl-hook-auth.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeClaude,
		DriverHooksWired: false,
		CogitoEvaluator:  recEval,
		DisableAutoHooks: true,
	}); err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// 4. Privacy & payload validation: unknown fields (raw prompt/transcript/output) and free-form error text rejected with 400.
	for _, tc := range []struct {
		name string
		body map[string]any
	}{
		{"raw_prompt_rejected", map[string]any{"host": "claude", "conversation_id": coordConv, "event": "post_tool_use_failure", "prompt": "TOP_SECRET_PROMPT"}},
		{"raw_transcript_rejected", map[string]any{"host": "claude", "conversation_id": coordConv, "event": "post_tool_use_failure", "transcript": "secret transcript"}},
		{"raw_tool_output_rejected", map[string]any{"host": "claude", "conversation_id": coordConv, "event": "post_tool_use_failure", "tool_output": "/var/private/key.pem"}},
		{"free_form_error_class_rejected", map[string]any{"host": "claude", "conversation_id": coordConv, "event": "post_tool_use_failure", "error_class": "failed reading /var/private/secret.pem"}},
		{"free_form_signal_rejected", map[string]any{"host": "claude", "conversation_id": coordConv, "event": "post_tool_use_failure", "signal": "bad signal with spaces"}},
		{"exec_host_rejected", map[string]any{"host": "exec", "conversation_id": coordConv, "event": "post_tool_use_failure"}},
		{"unknown_host_rejected", map[string]any{"host": "evil-host", "conversation_id": coordConv, "event": "post_tool_use_failure"}},
		{"unknown_event_rejected", map[string]any{"host": "claude", "conversation_id": coordConv, "event": "arbitrary_cmd"}},
		{"synthetic_conv_rejected", map[string]any{"host": "claude", "conversation_id": "exec:" + snap.SwarmID + ":w1", "event": "post_tool_use_failure"}},
	} {
		c, _, b := postRawJSON(t, ts.URL+"/api/hooks/turn-event", tc.body, map[string]string{"X-Sidecar-Token": sidecarTok})
		if c != http.StatusBadRequest {
			t.Fatalf("%s: expected 400, got %d (%s)", tc.name, c, b)
		}
	}

	// 5. Scope checks: unenrolled solo -> safe no-op; spoofed swarm_id / member_name -> 403 Forbidden.
	code, resp, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
		"host": "claude", "conversation_id": "conv-solo-unenrolled", "event": "post_tool_use_failure", "event_seq": "s1",
	}, map[string]string{"X-Sidecar-Token": sidecarTok})
	if code != http.StatusOK || resp["skipped"] != "not_enrolled" {
		t.Fatalf("unenrolled solo expected 200 not_enrolled, got %d (%s)", code, raw)
	}
	for _, tc := range []struct {
		name string
		body map[string]any
	}{
		{"unenrolled_with_spoofed_swarm", map[string]any{"host": "claude", "conversation_id": "conv-solo-unenrolled", "swarm_id": snap.SwarmID, "member_name": swarm.RoleCoordinator, "event": "post_tool_use_failure"}},
		{"cross_swarm_spoof", map[string]any{"host": "claude", "conversation_id": coordConv, "swarm_id": otherSnap.SwarmID, "event": "post_tool_use_failure"}},
		{"wrong_member_spoof", map[string]any{"host": "claude", "conversation_id": coordConv, "swarm_id": snap.SwarmID, "member_name": "worker-other", "event": "post_tool_use_failure"}},
	} {
		c, _, b := postRawJSON(t, ts.URL+"/api/hooks/turn-event", tc.body, map[string]string{"X-Sidecar-Token": sidecarTok})
		if c != http.StatusForbidden {
			t.Fatalf("%s: expected 403, got %d (%s)", tc.name, c, b)
		}
	}

	// 6. Valid enrolled interactive coordinator event succeeds and passes privacy audit.
	code, resp, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
		"host":            "claude",
		"conversation_id": coordConv,
		"swarm_id":        snap.SwarmID,
		"member_name":     swarm.RoleCoordinator,
		"event":           "post_tool_use_failure",
		"event_seq":       "tu-valid-1",
		"logical_turn_id": "gen-1",
		"is_error":        true,
		"error_class":     "timeout",
	}, map[string]string{"X-Sidecar-Token": sidecarTok})
	if code != http.StatusOK || resp["enabled"] != true || resp["ingested"] != float64(1) {
		t.Fatalf("valid hook event expected 200 ingested=1, got %d (%s)", code, raw)
	}
	evs := recEval.filter(func(ev contract.TurnEvent) bool {
		return ev.SwarmID == snap.SwarmID && ev.Source == contract.SourceHook && ev.Phase == contract.PhaseFailed
	})
	if len(evs) != 1 || evs[0].Runtime != contract.RuntimeClaude || evs[0].MemberRole != contract.RoleCoordinator {
		t.Fatalf("expected 1 Claude coordinator PhaseFailed SourceHook event, got %+v", evs)
	}
	if err := h.Swarms.TurnLoopEvidence().AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews: %v", err)
	}
}

func TestHandleHookTurnEvent_DedupeMultiSwarmAndLifecycleHooks(t *testing.T) {
	const sidecarTok = "tok-hook-dedupe"
	h := newServerTestHarness(t, true, func(c *Config) {
		c.LS = &hookTestLS{}
		c.Token = sidecarTok
	})
	ts := mustLiveServer(t, h.Handler)

	rootCoord := "conv-multi-root"
	sw1 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Multi Swarm Root", GoalPurpose: "Dedupe Root", CoordinatorConvID: rootCoord,
	})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: sw1.SwarmID, CallerConvID: rootCoord, Name: "w-multi", Role: swarm.RoleWorker, Brief: "Delegated child coordinator", StartParked: true,
	})
	if _, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sw1.SwarmID, CallerConvID: rootCoord, Name: "t_child", Purpose: "Delegate child swarm", ReadOnly: true,
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sw1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_child",
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	sw2 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Multi Swarm Child", GoalPurpose: "Dedupe Child",
		CoordinatorConvID: w1.ConversationID, ParentSwarmID: sw1.SwarmID, ParentTaskName: "t_child",
	})
	coordConv := w1.ConversationID

	recEval := &recordingHookCogitoEval{inner: cogito.NewEvaluator(cogito.EvaluatorConfig{})}
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 10, 0, 0, time.UTC), "boot-hook-dedupe")
	if _, err := h.Swarms.EnableTurnLoop(context.Background(), swarm.TurnLoopConfig{
		DBPath:           filepath.Join(t.TempDir(), "tl-hook-dedupe.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeOpenCode,
		DriverHooksWired: false,
		CogitoEvaluator:  recEval,
		DisableAutoHooks: true,
	}); err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	hdrs := map[string]string{"X-Sidecar-Token": sidecarTok}

	// 1. Multi-swarm fanout + exact replay dedupe with zero sequence gaps.
	payload := map[string]any{
		"host":            "opencode",
		"conversation_id": coordConv,
		"event":           "session_error",
		"event_seq":       "err-seq-1",
		"logical_turn_id": "oc-turn-1",
		"is_error":        true,
		"error_class":     "network_error",
	}
	code, resp, raw := postRawJSON(t, ts.URL+"/api/hooks/turn-event", payload, hdrs)
	if code != http.StatusOK || resp["ingested"] != float64(2) || resp["duplicates"] != float64(0) {
		t.Fatalf("expected multi-swarm ingested=2, got %d (%s)", code, raw)
	}
	code, resp, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", payload, hdrs)
	if code != http.StatusOK || resp["ingested"] != float64(0) || resp["duplicates"] != float64(2) {
		t.Fatalf("expected multi-swarm replay duplicates=2, got %d (%s)", code, raw)
	}

	// OpenCode message_aborted -> PhaseInterrupted across both swarms.
	code, resp, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
		"host": "opencode", "conversation_id": coordConv, "event": "message_aborted", "event_seq": "abort-1",
	}, hdrs)
	if code != http.StatusOK || resp["ingested"] != float64(2) {
		t.Fatalf("expected opencode message_aborted ingested=2, got %d (%s)", code, raw)
	}

	// Unsupported failure events on Antigravity stay honest (400, zero fabrication / silent ignore).
	for _, tc := range []struct {
		name string
		body map[string]any
	}{
		{"antigravity_session_error", map[string]any{
			"host": "antigravity", "conversation_id": coordConv, "swarm_id": sw1.SwarmID, "event": "session_error", "event_seq": "ag-err-1",
		}},
		{"antigravity_hostid_post_tool_use_error", map[string]any{
			"host": activeconv.AntigravityHostID, "conversation_id": coordConv, "event": "post_tool_use", "event_seq": "ag-ptu-err-1", "is_error": true, "error_class": "tool_failure",
		}},
	} {
		code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", tc.body, hdrs)
		if code != http.StatusBadRequest {
			t.Fatalf("%s: expected 400 for unsupported Antigravity failure event, got %d (%s)", tc.name, code, raw)
		}
	}

	// Portable agent-plugins post_tool_use error (host="") resolves per-member runtime:
	// sw1's spawned worker w-multi carries Antigravity HostKind (inferred from hookTestLS catalog) -> honest 400;
	// sw2's coordinator falls back to ctrl.hostRT (OpenCode) -> ingests PhaseFailed (200 ingested=1).
	code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
		"host": "", "conversation_id": coordConv, "swarm_id": sw1.SwarmID, "event": "post_tool_use", "event_seq": "ap-ag-err-1", "is_error": true, "error_class": "tool_failure",
	}, hdrs)
	if code != http.StatusBadRequest {
		t.Fatalf("expected portable post_tool_use is_error=true on Antigravity member (sw1) to return 400, got %d (%s)", code, raw)
	}
	beforeAPErr := len(recEval.filter(func(ev contract.TurnEvent) bool {
		return ev.Runtime == contract.RuntimeOpenCode && ev.Phase == contract.PhaseFailed
	}))
	code, resp, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
		"host": "", "conversation_id": coordConv, "swarm_id": sw2.SwarmID, "event": "post_tool_use", "event_seq": "ap-oc-err-1", "is_error": true, "error_class": "tool_failure",
	}, hdrs)
	if code != http.StatusOK || resp["ingested"] != float64(1) {
		t.Fatalf("expected portable agent-plugins post_tool_use is_error=true on OpenCode (sw2) to ingest=1, got %d (%s)", code, raw)
	}
	afterAPErr := len(recEval.filter(func(ev contract.TurnEvent) bool {
		return ev.Runtime == contract.RuntimeOpenCode && ev.Phase == contract.PhaseFailed
	}))
	if afterAPErr != beforeAPErr+1 {
		t.Fatalf("expected +1 OpenCode PhaseFailed event from portable post_tool_use error on sw2, before=%d after=%d", beforeAPErr, afterAPErr)
	}

	// 2. Existing /api/hooks/session-start, /pre-invocation, and /stop feed shared TurnLoop without breaking payloads.
	beforeCount := len(recEval.snapshot())
	code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/session-start", map[string]any{
		"conversationId": coordConv, "host": "opencode",
	}, hdrs)
	if code != http.StatusOK {
		t.Fatalf("session-start failed: %d (%s)", code, raw)
	}
	// ContextOnly=true on /api/hooks/pre-invocation MUST NOT mint a pre_turn event!
	afterStart := len(recEval.snapshot())
	if afterStart != beforeCount+2 {
		t.Fatalf("expected +2 startup events across sw1/sw2, before=%d after=%d", beforeCount, afterStart)
	}
	code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/pre-invocation", map[string]any{
		"conversationId": coordConv, "host": "opencode", "invocationNum": 7, "contextOnly": true,
	}, hdrs)
	if code != http.StatusOK {
		t.Fatalf("pre-invocation contextOnly failed: %d (%s)", code, raw)
	}
	if len(recEval.snapshot()) != afterStart {
		t.Fatalf("contextOnly=true pre-invocation must not emit turn events, before=%d after=%d", afterStart, len(recEval.snapshot()))
	}
	// Real pre-invocation (contextOnly=false) emits PhasePreTurn on both swarms and deduplicates on same invocationNum.
	code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/pre-invocation", map[string]any{
		"conversationId": coordConv, "host": "opencode", "invocationNum": 7,
	}, hdrs)
	if code != http.StatusOK {
		t.Fatalf("pre-invocation failed: %d (%s)", code, raw)
	}
	afterPre := len(recEval.snapshot())
	if afterPre != afterStart+2 {
		t.Fatalf("expected +2 pre_turn events across sw1/sw2, before=%d after=%d", afterStart, afterPre)
	}
	// Replay same invocationNum=7 -> duplicate suppressed, no extra Cogito evaluations.
	code, _, _ = postRawJSON(t, ts.URL+"/api/hooks/pre-invocation", map[string]any{
		"conversationId": coordConv, "host": "opencode", "invocationNum": 7,
	}, hdrs)
	if code != http.StatusOK || len(recEval.snapshot()) != afterPre {
		t.Fatalf("expected duplicate invocationNum=7 suppressed, got len=%d want=%d", len(recEval.snapshot()), afterPre)
	}

	// Stop hook emits PhasePostTurn on both swarms.
	code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/stop", map[string]any{
		"conversationId": coordConv, "host": "opencode", "eventSeq": "stop-7",
	}, hdrs)
	if code != http.StatusOK {
		t.Fatalf("stop hook failed: %d (%s)", code, raw)
	}
	if len(recEval.filter(func(ev contract.TurnEvent) bool { return ev.Phase == contract.PhasePostTurn })) != 2 {
		t.Fatalf("expected 2 stop post_turn events across sw1=%s and sw2=%s", sw1.SwarmID, sw2.SwarmID)
	}

	stats, ok := h.Swarms.TurnLoopStats()
	if !ok || stats.Observer.GapsDetected != 0 || stats.ExtraInferenceCalls != 0 {
		t.Fatalf("expected 0 sequence gaps and 0 extra inference calls, got %+v", stats)
	}
}

func TestHandleHookTurnEvent_SpawnedWorkerNoDriverDuplicationAndExecLifecycle(t *testing.T) {
	const sidecarTok = "tok-hook-workers"
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("abs repo: %v", err)
	}
	shippedManifest, err := os.ReadFile(filepath.Join(repo, "agents", "brokered-verify-worker", "agent.json"))
	if err != nil {
		t.Fatalf("read brokered-verify-worker manifest: %v", err)
	}

	pluginRoot := t.TempDir()
	execBin := filepath.Join(pluginRoot, "bin", "nectere-exec")
	if err := os.MkdirAll(filepath.Dir(execBin), 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	stagedManifest := filepath.Join(pluginRoot, "sidecars", "dag_runner", "executable-agents", "brokered-verify-worker", "agent.json")
	if err := os.MkdirAll(filepath.Dir(stagedManifest), 0o755); err != nil {
		t.Fatalf("mkdir manifest dir: %v", err)
	}
	if err := os.WriteFile(stagedManifest, shippedManifest, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	// Stub executable binary controlled by flag files to test BOTH sides of init_ack visibility.
	crashFlag := filepath.Join(pluginRoot, "crash-init")
	errFlag := filepath.Join(pluginRoot, "error-init")
	stubScript := `#!/bin/sh
while IFS= read -r frame; do
  id=$(printf '%s\n' "$frame" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
  case "$frame" in
    *"\"type\":\"ping\""*)
      printf '{"id":"%s","type":"pong","ok":true,"agent":"brokered-verify-worker","protocol_version":` + strconv.Itoa(execagents.ProtocolVersion) + `,"zero_llm_tokens":true}\n' "$id"
      ;;
    *"\"type\":\"init\""*)
      if [ -f "` + crashFlag + `" ]; then
        exit 7
      fi
      if [ -f "` + errFlag + `" ]; then
        printf '{"id":"%s","type":"init_ack","ok":false,"error":"init rejected","agent":"brokered-verify-worker","protocol_version":` + strconv.Itoa(execagents.ProtocolVersion) + `,"zero_llm_tokens":true}\n' "$id"
        continue
      fi
      printf '{"id":"%s","type":"init_ack","ok":true,"agent":"brokered-verify-worker","protocol_version":` + strconv.Itoa(execagents.ProtocolVersion) + `,"zero_llm_tokens":true}\n' "$id"
      ;;
    *"\"type\":\"shutdown\""*)
      printf '{"id":"%s","type":"shutdown_ack","ok":true,"agent":"brokered-verify-worker","protocol_version":` + strconv.Itoa(execagents.ProtocolVersion) + `,"zero_llm_tokens":true}\n' "$id"
      exit 0
      ;;
  esac
done
`
	if err := os.WriteFile(execBin, []byte(stubScript), 0o755); err != nil {
		t.Fatalf("write stub nectere-exec: %v", err)
	}

	iss, err := execauth.NewIssuer(strings.Repeat("e", execauth.MinKeyBytes))
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.LS = &hookTestLS{}
		c.Token = sidecarTok
	})
	h.Swarms.SetExecAuthIssuer(iss)
	if err := h.Swarms.SetSidecarURL("http://127.0.0.1:18089"); err != nil {
		t.Fatalf("SetSidecarURL: %v", err)
	}
	if err := h.Swarms.LoadAgentRegistry(pluginRoot); err != nil {
		t.Fatalf("LoadAgentRegistry: %v", err)
	}
	if err := h.Swarms.EnableExecutableRuntime(pluginRoot); err != nil {
		t.Fatalf("EnableExecutableRuntime: %v", err)
	}
	ts := mustLiveServer(t, h.Handler)

	coordConv := "conv-coord-workers"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Spawned & Exec Coverage", GoalPurpose: "Verify driver dedupe and exec init lifecycle",
		CoordinatorConvID: coordConv,
	})
	recEval := &recordingHookCogitoEval{inner: cogito.NewEvaluator(cogito.EvaluatorConfig{})}
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 20, 0, 0, time.UTC), "boot-hook-workers")
	ctrl, err := h.Swarms.EnableTurnLoop(context.Background(), swarm.TurnLoopConfig{
		DBPath:           filepath.Join(t.TempDir(), "tl-hook-workers.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		CogitoEvaluator:  recEval,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}
	// Register Antigravity driver coverage (partial: CoverageGap=true, SupportsPreTurn=true, SupportsFailure=false)
	// and Claude worker coverage (full: ModeDriver, CoverageGap=false).
	ctrl.RegisterDriverCoverage(contract.RuntimeAntigravity, []contract.MemberRole{contract.RoleWorker}, cogito.ModeDriver)
	ctrl.RegisterDriverCoverage(contract.RuntimeClaude, []contract.MemberRole{contract.RoleWorker, contract.RoleVerifier}, cogito.ModeDriver)

	// Spawn a local worker -> enrolled in Codex/Claude ModeDriver coverage.
	worker, err := h.Swarms.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-spawned",
		Role: swarm.RoleWorker, StartParked: true, Brief: "Spawned worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-spawned): %v", err)
	}
	hdrs := map[string]string{"X-Sidecar-Token": sidecarTok}

	// 1. Spawned worker on fully driver-covered Claude/Codex runtime: interactive hooks MUST be suppressed (no duplicate events).
	for _, host := range []string{"codex", "claude"} {
		for _, evName := range []string{"pre_invocation", "stop"} {
			code, resp, raw := postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
				"host": host, "conversation_id": worker.ConversationID, "event": evName, "event_seq": host + "-" + evName,
			}, hdrs)
			if code != http.StatusOK || resp["suppressed"] != true || resp["skipped"] != "driver_covered" || resp["ingested"] != float64(0) {
				t.Fatalf("spawned worker %s/%s expected suppressed driver_covered, got %d (%s)", host, evName, code, raw)
			}
		}
	}
	// Interactive coordinator on the SAME host (Codex) stays ModeHookInteractive and IS ingested!
	code, resp, raw := postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
		"host": "codex", "conversation_id": coordConv, "event": "pre_invocation", "event_seq": "coord-codex-1",
	}, hdrs)
	if code != http.StatusOK || resp["ingested"] != float64(1) {
		t.Fatalf("interactive codex coordinator expected ingested=1, got %d (%s)", code, raw)
	}
	// Worker-bearer flag always suppresses interactive hooks even for coordinator.
	code, resp, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
		"host": "claude", "conversation_id": coordConv, "event": "stop", "event_seq": "wb-1", "worker_bearer": true,
	}, hdrs)
	if code != http.StatusOK || resp["suppressed"] != true || resp["ingested"] != float64(0) {
		t.Fatalf("worker_bearer=true expected suppressed, got %d (%s)", code, raw)
	}

	// 2. Spawned worker on Antigravity (partial ModeDriver, CoverageGap=true):
	// pre_invocation is suppressed (driver covers SendUserCascadeMessage), while stop IS ingested (fills missing push completion).
	// Use canonical activeconv.AntigravityHostID (emitted by cmd/nectere-hook) to prove end-to-end host ID parity.
	code, resp, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
		"host": activeconv.AntigravityHostID, "conversation_id": worker.ConversationID, "event": "pre_invocation", "event_seq": "ag-pre-1",
	}, hdrs)
	if code != http.StatusOK || resp["suppressed"] != true || resp["ingested"] != float64(0) {
		t.Fatalf("antigravity worker pre_invocation expected suppressed, got %d (%s)", code, raw)
	}
	code, resp, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
		"host": activeconv.AntigravityHostID, "conversation_id": worker.ConversationID, "event": "stop", "event_seq": "ag-stop-1",
	}, hdrs)
	if code != http.StatusOK || resp["ingested"] != float64(1) {
		t.Fatalf("antigravity worker stop expected ingested=1 to fill missing push post_turn, got %d (%s)", code, raw)
	}

	// 3. Real TransportExec lifecycle coverage on BOTH sides of init_ack visibility!
	// Side A1: crash before init_ack (ErrOutcomeUnknown) -> fail-closed PhaseInterrupted recorded via SourceExec & enrollment rolled back.
	if err := os.WriteFile(crashFlag, []byte("crash"), 0o600); err != nil {
		t.Fatalf("write crashFlag: %v", err)
	}
	if _, err := h.Swarms.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "exec-crash",
		Role: swarm.RoleWorker, Agent: "brokered-verify-worker", Brief: "Crashes before init_ack", StartParked: true,
	}); err == nil {
		t.Fatal("expected SpawnMember to fail when exec crashes before init_ack")
	}
	execCrashEvs := recEval.filter(func(ev contract.TurnEvent) bool {
		return ev.Runtime == contract.RuntimeExec && ev.Source == contract.SourceExec && ev.MemberName == "exec-crash" && ev.Phase == contract.PhaseInterrupted
	})
	if len(execCrashEvs) != 1 {
		t.Fatalf("expected 1 SourceExec PhaseInterrupted on crashed exec init, got %+v", execCrashEvs)
	}
	afterCrash, _ := h.Swarms.GetSwarm(snap.SwarmID)
	if m := afterCrash.Members["exec-crash"]; m != nil && m.State != swarm.MemberStateKilled {
		t.Fatalf("expected crashed exec-crash enrollment killed, got state=%q", m.State)
	}
	if err := os.Remove(crashFlag); err != nil {
		t.Fatalf("remove crashFlag: %v", err)
	}

	// Side A2: explicit error frame before init_ack -> PhaseFailed recorded via SourceExec & enrollment rolled back.
	if err := os.WriteFile(errFlag, []byte("err"), 0o600); err != nil {
		t.Fatalf("write errFlag: %v", err)
	}
	if _, err := h.Swarms.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "exec-fail",
		Role: swarm.RoleWorker, Agent: "brokered-verify-worker", Brief: "Returns error frame before init_ack", StartParked: true,
	}); err == nil {
		t.Fatal("expected SpawnMember to fail when exec returns error frame before init_ack")
	}
	execFailEvs := recEval.filter(func(ev contract.TurnEvent) bool {
		return ev.Runtime == contract.RuntimeExec && ev.Source == contract.SourceExec && ev.MemberName == "exec-fail" && ev.Phase == contract.PhaseFailed
	})
	if len(execFailEvs) != 1 {
		t.Fatalf("expected 1 SourceExec PhaseFailed on error-frame exec init, got %+v", execFailEvs)
	}
	afterFail, _ := h.Swarms.GetSwarm(snap.SwarmID)
	if m := afterFail.Members["exec-fail"]; m != nil && m.State != swarm.MemberStateKilled {
		t.Fatalf("expected failed exec-fail enrollment killed, got state=%q", m.State)
	}
	if err := os.Remove(errFlag); err != nil {
		t.Fatalf("remove errFlag: %v", err)
	}

	// Side B: init_ack succeeds -> PhaseStartup recorded via SourceExec with zero extra LLM calls.
	execMem, err := h.Swarms.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "exec-ok",
		Role: swarm.RoleWorker, Agent: "brokered-verify-worker", Brief: "Succeeds init", StartParked: true,
	})
	if err != nil {
		t.Fatalf("SpawnMember(exec-ok): %v", err)
	}
	if execMem.Transport != swarm.TransportExec {
		t.Fatalf("expected TransportExec, got %q", execMem.Transport)
	}
	execStartEvs := recEval.filter(func(ev contract.TurnEvent) bool {
		return ev.Runtime == contract.RuntimeExec && ev.Source == contract.SourceExec && ev.MemberName == "exec-ok" && ev.Phase == contract.PhaseStartup
	})
	if len(execStartEvs) != 1 {
		t.Fatalf("expected 1 SourceExec PhaseStartup on successful exec init_ack, got %+v", execStartEvs)
	}
	// Live bound exec bearer token MUST NOT be able to invoke /api/hooks/turn-event (zero privilege escalation).
	if env, ok := h.Swarms.ExecAuthEnvelope(snap.SwarmID, execMem.Name); !ok || env.ExecToken == "" {
		t.Fatalf("expected live ExecAuthEnvelope for %s", execMem.Name)
	} else {
		code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
			"host": "codex", "conversation_id": coordConv, "event": "stop", "event_seq": "exec-live-tok",
		}, map[string]string{execauth.HeaderExecToken: env.ExecToken})
		if code != http.StatusForbidden && code != http.StatusUnauthorized {
			t.Fatalf("expected 401/403 rejecting live bound exec token on /api/hooks/turn-event, got %d (%s)", code, raw)
		}
	}
	// Interactive hook endpoint must reject exec member conversation IDs (synthetic exec: prefix).
	code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
		"host": "codex", "conversation_id": execMem.ConversationID, "event": "stop", "event_seq": "exec-hook-1",
	}, hdrs)
	if code != http.StatusBadRequest {
		t.Fatalf("expected 400 rejecting exec conversation_id on interactive hook endpoint, got %d (%s)", code, raw)
	}

	// Verify truthful per-role coverage matrix: interactive coordinators stay CoverageGap=true,
	// spawned Claude/Codex workers & Exec are CoverageGap=false, Antigravity worker stays CoverageGap=true.
	roleMatrix := h.Swarms.TurnLoopRoleCoverageMatrix()
	byKey := make(map[string]swarm.RuntimeCoverageEntry, len(roleMatrix))
	for _, entry := range roleMatrix {
		byKey[string(entry.Runtime)+"|"+string(entry.Role)] = entry
	}
	if e := byKey["exec|exec"]; e.AdapterMode != cogito.ModeDriver || e.Status.CoverageGap {
		t.Fatalf("expected exec|exec full ModeDriver coverage, got %+v", e)
	}
	if e := byKey["codex|worker"]; e.AdapterMode != cogito.ModeDriver || e.Status.CoverageGap {
		t.Fatalf("expected codex|worker full ModeDriver coverage, got %+v", e)
	}
	if e := byKey["codex|coordinator"]; e.AdapterMode != cogito.ModeHookInteractive || !e.Status.CoverageGap {
		t.Fatalf("expected codex|coordinator ModeHookInteractive CoverageGap=true, got %+v", e)
	}
	if e := byKey["antigravity|worker"]; !e.Status.CoverageGap {
		t.Fatalf("expected antigravity|worker honest CoverageGap=true, got %+v", e)
	}
	if stats, ok := h.Swarms.TurnLoopStats(); !ok || stats.Observer.GapsDetected != 0 || stats.ExtraInferenceCalls != 0 {
		t.Fatalf("expected 0 sequence gaps and 0 extra LLM calls, got %+v", stats)
	}
}

func TestHandleHookTurnEvent_AntigravityHostIDAndErrorHonesty(t *testing.T) {
	const sidecarTok = "tok-hook-ag-hostid"
	h := newServerTestHarness(t, true, func(c *Config) {
		c.LS = &hookTestLS{}
		c.Token = sidecarTok
	})
	ts := mustLiveServer(t, h.Handler)

	coordConv := "conv-ag-hostid-coord"
	_ = mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Antigravity HostID Parity", GoalPurpose: "Verify canonical AntigravityHostID and honest 400 on failure hooks",
		CoordinatorConvID: coordConv,
	})

	recEval := &recordingHookCogitoEval{inner: cogito.NewEvaluator(cogito.EvaluatorConfig{})}
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 30, 0, 0, time.UTC), "boot-hook-ag-hostid")
	if _, err := h.Swarms.EnableTurnLoop(context.Background(), swarm.TurnLoopConfig{
		DBPath:           filepath.Join(t.TempDir(), "tl-hook-ag.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeAntigravity,
		DriverHooksWired: false,
		CogitoEvaluator:  recEval,
		DisableAutoHooks: true,
	}); err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	hdrs := map[string]string{"X-Sidecar-Token": sidecarTok}

	// 1. Existing Antigravity IDE lifecycle endpoints emit host=activeconv.AntigravityHostID
	// and MUST ingest (never silently drop in observeLifecycleHookTurn).
	code, _, raw := postRawJSON(t, ts.URL+"/api/hooks/session-start", map[string]any{
		"conversationId": coordConv, "host": activeconv.AntigravityHostID,
	}, hdrs)
	if code != http.StatusOK {
		t.Fatalf("session-start failed: %d (%s)", code, raw)
	}
	if got := recEval.filter(func(ev contract.TurnEvent) bool {
		return ev.Runtime == contract.RuntimeAntigravity && ev.Phase == contract.PhaseStartup
	}); len(got) != 1 {
		t.Fatalf("expected 1 Antigravity PhaseStartup from session-start with AntigravityHostID, got %+v", got)
	}

	code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/pre-invocation", map[string]any{
		"conversationId": coordConv, "host": activeconv.AntigravityHostID, "invocationNum": 3,
	}, hdrs)
	if code != http.StatusOK {
		t.Fatalf("pre-invocation failed: %d (%s)", code, raw)
	}
	if got := recEval.filter(func(ev contract.TurnEvent) bool {
		return ev.Runtime == contract.RuntimeAntigravity && ev.Phase == contract.PhasePreTurn
	}); len(got) != 1 {
		t.Fatalf("expected 1 Antigravity PhasePreTurn from pre-invocation with AntigravityHostID, got %+v", got)
	}

	code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/stop", map[string]any{
		"conversationId": coordConv, "host": activeconv.AntigravityHostID, "eventSeq": "ag-stop-3",
	}, hdrs)
	if code != http.StatusOK {
		t.Fatalf("stop failed: %d (%s)", code, raw)
	}
	if got := recEval.filter(func(ev contract.TurnEvent) bool {
		return ev.Runtime == contract.RuntimeAntigravity && ev.Phase == contract.PhasePostTurn
	}); len(got) != 1 {
		t.Fatalf("expected 1 Antigravity PhasePostTurn from stop with AntigravityHostID, got %+v", got)
	}

	// 2. Direct /api/hooks/turn-event with canonical AntigravityHostID ingests and deduplicates cleanly.
	turnPayload := map[string]any{
		"host": activeconv.AntigravityHostID, "conversation_id": coordConv, "event": "pre_invocation", "event_seq": "ag-direct-4",
	}
	code, resp, raw := postRawJSON(t, ts.URL+"/api/hooks/turn-event", turnPayload, hdrs)
	if code != http.StatusOK || resp["ingested"] != float64(1) || resp["duplicates"] != float64(0) {
		t.Fatalf("expected AntigravityHostID turn-event ingested=1, got %d (%s)", code, raw)
	}
	code, resp, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", turnPayload, hdrs)
	if code != http.StatusOK || resp["ingested"] != float64(0) || resp["duplicates"] != float64(1) {
		t.Fatalf("expected AntigravityHostID turn-event replay duplicates=1, got %d (%s)", code, raw)
	}

	// 3. Antigravity has no mid-turn failure signal: post_tool_use with is_error=true
	// (including via portable "" / "agent-plugins" on Antigravity default runtime)
	// MUST return honest 400 ErrUnsupportedRawEvent, never silent 200 ignored=1.
	for i, host := range []string{"", "agent-plugins", "antigravity", activeconv.AntigravityHostID} {
		code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/turn-event", map[string]any{
			"host":            host,
			"conversation_id": coordConv,
			"event":           "post_tool_use",
			"event_seq":       "ag-fail-" + strconv.Itoa(i),
			"is_error":        true,
			"error_class":     "tool_failure",
		}, hdrs)
		if code != http.StatusBadRequest {
			t.Fatalf("host=%q post_tool_use is_error=true on Antigravity expected 400, got %d (%s)", host, code, raw)
		}
	}

	if stats, ok := h.Swarms.TurnLoopStats(); !ok || stats.Observer.GapsDetected != 0 || stats.ExtraInferenceCalls != 0 {
		t.Fatalf("expected 0 sequence gaps and 0 extra LLM calls, got %+v", stats)
	}
}

func TestHookTurnCommitSurvivesDisconnectButStopsOnShutdown(t *testing.T) {
	h := newServerTestHarness(t, true)
	const conv = "oc-disconnect"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Hook disconnect", GoalPurpose: "Check durable commits", CoordinatorConvID: conv,
	})
	if _, err := h.Swarms.EnableTurnLoop(context.Background(), swarm.TurnLoopConfig{
		DBPath:           filepath.Join(t.TempDir(), "turnloop.sqlite"),
		HostRuntime:      contract.RuntimeOpenCode,
		DisableAutoHooks: true,
	}); err != nil {
		t.Fatal(err)
	}

	// Model the hook process exiting after writing its complete request.
	post := func(path, token, body string) int {
		t.Helper()
		req, err := h.buildReq(http.MethodPost, "/api/hooks/"+path, body, token)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(req.Context())
		cancel()
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req.WithContext(ctx))
		return rec.Code
	}
	stop := `{"conversationId":"oc-disconnect","host":"opencode","eventSeq":"stop-1"}`
	failure := `{"conversation_id":"oc-disconnect","host":"opencode","event":"session_error","event_seq":"err-2"}`
	before := h.Swarms.TurnLoopRevision()
	for path, body := range map[string]string{"stop": stop, "turn-event": failure} {
		if code := post(path, "invalid", body); code != http.StatusUnauthorized {
			t.Fatalf("%s with invalid credentials returned %d", path, code)
		}
	}
	if got := h.Swarms.TurnLoopRevision(); got != before {
		t.Fatalf("unauthorized request changed revision %d to %d", before, got)
	}
	if code := post("stop", h.Token, stop); code != http.StatusOK {
		t.Fatalf("stop status = %d", code)
	}
	if code := post("turn-event", h.Token, failure); code != http.StatusOK {
		t.Fatalf("turn-event status = %d", code)
	}
	rec := h.doRec(http.MethodGet, "/api/swarms/"+snap.SwarmID+"/decision-cards", nil)
	var result DecisionCardsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	seen := map[contract.TurnPhase]bool{}
	for _, card := range result.Cards {
		seen[card.Phase] = true
	}
	if len(result.Cards) != 2 || !seen[contract.PhasePostTurn] || !seen[contract.PhaseFailed] {
		t.Fatalf("expected one stop and one failure after disconnect, got %v", seen)
	}

	before = h.Swarms.TurnLoopRevision()
	h.Srv.Close()
	post("stop", h.Token, strings.Replace(stop, "stop-1", "stop-3", 1))
	if got := h.Swarms.TurnLoopRevision(); got != before {
		t.Fatalf("request after shutdown changed revision %d to %d", before, got)
	}
}

func TestHandleHookStop_FullyIdleBehavior(t *testing.T) {
	const sidecarTok = "tok-stop-fully-idle"
	h := newServerTestHarness(t, true, func(c *Config) {
		c.LS = &hookTestLS{}
		c.Token = sidecarTok
	})
	ts := mustLiveServer(t, h.Handler)

	coordConv := "conv-coord-fully-idle"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Stop FullyIdle Guard", GoalPurpose: "Verify fullyIdle=false skips StopGuard, step clearing, and stop turn event",
		CoordinatorConvID: coordConv,
	})
	w1, err := h.Swarms.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1",
		Role: swarm.RoleWorker, Brief: "Worker holding active lease",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	if _, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_reactive", Purpose: "Wait on background task", ReadOnly: true,
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_reactive",
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	recEval := &recordingHookCogitoEval{inner: cogito.NewEvaluator(cogito.EvaluatorConfig{})}
	clk := contract.NewFakeClock(time.Date(2026, 12, 26, 13, 0, 0, 0, time.UTC), "boot-stop-idle")
	if _, err := h.Swarms.EnableTurnLoop(context.Background(), swarm.TurnLoopConfig{
		DBPath:           filepath.Join(t.TempDir(), "tl-stop-idle.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeAntigravity,
		DriverHooksWired: false,
		CogitoEvaluator:  recEval,
		DisableAutoHooks: true,
	}); err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	hdrs := map[string]string{"X-Sidecar-Token": sidecarTok}
	seedStep := func() {
		t.Helper()
		code, _, raw := postRawJSON(t, ts.URL+"/api/hooks/post-tool-use", map[string]any{
			"conversationId": w1.ConversationID,
			"toolCall": map[string]any{
				"name": "edit_file",
				"args": map[string]any{"Path": "/workspace/repo/foo.go"},
			},
		}, hdrs)
		if code != http.StatusOK {
			t.Fatalf("post-tool-use failed: %d (%s)", code, raw)
		}
	}
	getW1Summary := func() (state, summary string) {
		t.Helper()
		rec := h.doRec(http.MethodGet, "/api/swarms/"+snap.SwarmID+"?view=ui", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET ui status=%d body=%s", rec.Code, rec.Body.String())
		}
		var ui struct {
			Swarm struct {
				Members map[string]struct {
					State           string `json:"state"`
					LastStepSummary string `json:"last_step_summary"`
				} `json:"members"`
			} `json:"swarm"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &ui); err != nil {
			t.Fatalf("decode ui: %v", err)
		}
		m := ui.Swarm.Members["w1"]
		return m.State, m.LastStepSummary
	}

	seedStep()
	if _, sum := getW1Summary(); sum != "Editing foo.go…" {
		t.Fatalf("expected seeded step summary Editing foo.go…, got %q", sum)
	}

	// (a) Repeated fullyIdle=false calls skip CheckStopGuard (no strikes/mcp_detached),
	// skip clearStepActivity, and skip terminal stop lifecycle turn events.
	for i := range 4 {
		code, resp, raw := postRawJSON(t, ts.URL+"/api/hooks/stop", map[string]any{
			"conversationId": w1.ConversationID,
			"host":           activeconv.AntigravityHostID,
			"eventSeq":       "stop-nonidle-" + strconv.Itoa(i),
			"fullyIdle":      false,
		}, hdrs)
		if code != http.StatusOK || len(resp) != 0 {
			t.Fatalf("iter %d fullyIdle=false expected 200 {}, got %d (%s)", i, code, raw)
		}
	}
	state, sum := getW1Summary()
	if state == string(swarm.MemberStateMCPDetached) {
		t.Fatalf("fullyIdle=false must not mark member mcp_detached")
	}
	if sum != "Editing foo.go…" {
		t.Fatalf("fullyIdle=false must not clear step activity, got %q", sum)
	}
	if got := recEval.filter(func(ev contract.TurnEvent) bool { return ev.Phase == contract.PhasePostTurn }); len(got) != 0 {
		t.Fatalf("fullyIdle=false must not emit stop PhasePostTurn event, got %+v", got)
	}

	// (b1) fullyIdle=true preserves exact existing behavior: runs CheckStopGuard (Strike 1,
	// proving earlier fullyIdle=false calls did not count), clears step activity, and emits stop event.
	code, resp, raw := postRawJSON(t, ts.URL+"/api/hooks/stop", map[string]any{
		"conversationId": w1.ConversationID,
		"host":           activeconv.AntigravityHostID,
		"eventSeq":       "stop-idle-true",
		"fullyIdle":      true,
	}, hdrs)
	reasonTrue, _ := resp["reason"].(string)
	if code != http.StatusOK || resp["decision"] != "continue" || reasonTrue == "" || strings.Contains(reasonTrue, "Strike 2/3") {
		t.Fatalf("fullyIdle=true expected Strike 1 continue decision, got %d (%s)", code, raw)
	}
	if _, sum := getW1Summary(); sum != "" {
		t.Fatalf("fullyIdle=true must clear step activity, got %q", sum)
	}
	if got := recEval.filter(func(ev contract.TurnEvent) bool { return ev.Phase == contract.PhasePostTurn }); len(got) != 1 {
		t.Fatalf("fullyIdle=true expected 1 PhasePostTurn event, got %d", len(got))
	}

	// (b2) Omitted fullyIdle (nil) preserves exact existing behavior (advances to Strike 2,
	// clears step activity, and emits stop event).
	seedStep()
	code, resp, raw = postRawJSON(t, ts.URL+"/api/hooks/stop", map[string]any{
		"conversationId": w1.ConversationID,
		"host":           activeconv.AntigravityHostID,
		"eventSeq":       "stop-idle-omitted",
	}, hdrs)
	reasonNil, _ := resp["reason"].(string)
	if code != http.StatusOK || resp["decision"] != "continue" || !strings.Contains(reasonNil, "Strike 2/3") {
		t.Fatalf("omitted fullyIdle expected Strike 2/3 continue decision, got %d (%s)", code, raw)
	}
	if _, sum := getW1Summary(); sum != "" {
		t.Fatalf("omitted fullyIdle must clear step activity, got %q", sum)
	}
	if got := recEval.filter(func(ev contract.TurnEvent) bool { return ev.Phase == contract.PhasePostTurn }); len(got) != 2 {
		t.Fatalf("omitted fullyIdle expected 2 PhasePostTurn events, got %d", len(got))
	}
}

type stopFlushWakeLS struct {
	hookTestLS
	mu      sync.Mutex
	sent    []lsclient.SendMessageParams
	status  string
	target  string
	started []string
}

func (f *stopFlushWakeLS) StartCascade(ctx context.Context, p lsclient.StartCascadeParams) (string, error) {
	id, err := f.hookTestLS.StartCascade(ctx, p)
	if err == nil {
		f.mu.Lock()
		f.started = append(f.started, id)
		f.mu.Unlock()
	}
	return id, err
}

func (f *stopFlushWakeLS) GetAllCascadeTrajectories(_ context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st := f.status
	if st == "" {
		st = "CASCADE_RUN_STATUS_IDLE"
	}
	out := make(map[string]lsclient.TrajectorySummary, len(f.started)+1)
	for _, cid := range f.started {
		out[cid] = lsclient.TrajectorySummary{CascadeID: cid, Status: st}
	}
	if f.target != "" {
		out[f.target] = lsclient.TrajectorySummary{CascadeID: f.target, Status: st}
	}
	return out, nil
}

func (f *stopFlushWakeLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	f.mu.Lock()
	f.sent = append(f.sent, p)
	f.mu.Unlock()
	return nil
}

func (f *stopFlushWakeLS) sentFor(convID string) []lsclient.SendMessageParams {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []lsclient.SendMessageParams
	for _, m := range f.sent {
		if m.CascadeID == convID {
			out = append(out, m)
		}
	}
	return out
}

func TestHandleHookStop_FlushesPendingWakeOnlyWhenIdle(t *testing.T) {
	const sidecarTok = "tok-stop-flush-wake"
	recLS := &stopFlushWakeLS{status: "CASCADE_RUN_STATUS_RUNNING"}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.LS = recLS
		c.Token = sidecarTok
	})
	ts := mustLiveServer(t, h.Handler)

	coordConv := "conv-coord-stop-flush"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Stop Pending Wake Flush", GoalPurpose: "Flush PendingWakeSeq when local worker stops idle",
		CoordinatorConvID: coordConv,
	})
	w1, err := h.Swarms.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1",
		Role: swarm.RoleWorker, Brief: "Idle wake target",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	recLS.mu.Lock()
	recLS.target = w1.ConversationID
	recLS.mu.Unlock()

	if _, err := h.Swarms.MarkWait(snap.SwarmID, w1.ConversationID, "mentions"); err != nil {
		t.Fatalf("MarkWait: %v", err)
	}
	if _, err := h.Swarms.PostBoard(swarm.PostBoardRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Text: "@w1 auto-reclaim ready #214",
	}); err != nil {
		t.Fatalf("PostBoard: %v", err)
	}
	// Wait until WakeRouter observes RUNNING and records PendingWakeSeq on w1.
	pendDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(pendDeadline) {
		cur, ok := h.Swarms.GetSwarm(snap.SwarmID)
		if ok && cur != nil && cur.Members["w1"] != nil && cur.Members["w1"].PendingWakeSeq > 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	recLS.mu.Lock()
	beforeSent := len(recLS.sent)
	recLS.status = "CASCADE_RUN_STATUS_IDLE"
	recLS.mu.Unlock()

	hdrs := map[string]string{"X-Sidecar-Token": sidecarTok}
	// fullyIdle=false must NOT flush or alter stop handling.
	code, _, raw := postRawJSON(t, ts.URL+"/api/hooks/stop", map[string]any{
		"conversationId": w1.ConversationID,
		"host":           activeconv.AntigravityHostID,
		"eventSeq":       "stop-flush-nonidle",
		"fullyIdle":      false,
	}, hdrs)
	if code != http.StatusOK {
		t.Fatalf("fullyIdle=false stop expected 200, got %d (%s)", code, raw)
	}
	time.Sleep(40 * time.Millisecond)
	if got := len(recLS.sentFor(w1.ConversationID)); got != beforeSent {
		t.Fatalf("fullyIdle=false unexpectedly flushed pending wake: sent %d -> %d", beforeSent, got)
	}

	// Real idle Stop (fullyIdle=true, no blocking StopGuard lease) must flush the pending wake.
	code, _, raw = postRawJSON(t, ts.URL+"/api/hooks/stop", map[string]any{
		"conversationId": w1.ConversationID,
		"host":           activeconv.AntigravityHostID,
		"eventSeq":       "stop-flush-idle",
		"fullyIdle":      true,
	}, hdrs)
	if code != http.StatusOK {
		t.Fatalf("fullyIdle=true stop expected 200, got %d (%s)", code, raw)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(recLS.sentFor(w1.ConversationID)) > beforeSent {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected FlushPendingMemberWake on idle Stop to deliver wake for %s", w1.ConversationID)
}
