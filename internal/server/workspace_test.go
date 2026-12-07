package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestServer_WorkspaceHooksAPIsAndSSE(t *testing.T) {
	dir := t.TempDir()
	wsDir := t.TempDir()
	token := "ws-tok-123"

	swarmMgr, err := swarm.NewManager(stubLS{}, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swarmMgr.Close()

	ctx := context.Background()
	coordConv := "conv-ws-coord"
	snap, err := swarmMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Workspace Peer Swarm",
		GoalPurpose:       "Verify HTTP workspace hooks, endpoints, and SSE",
		CoordinatorConvID: coordConv,
		WorkspaceURIs:     []string{"file://" + wsDir},
	})
	if err != nil {
		t.Fatal(err)
	}
	w1, err := swarmMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        "Work on pkg/a.go",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := swarmMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "t_a",
		Purpose:      "Edit pkg/a.go",
		OwnedPaths:   []string{"pkg/a.go"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := swarmMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t_a",
	}); err != nil {
		t.Fatal(err)
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      token,
		LS:         stubLS{},
		Swarms:     swarmMgr,
	})
	srv.events.coalesce = 10 * time.Millisecond
	srv.events.ping = time.Second
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Unauthenticated requests must fail closed (401).
	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/api/workspaces", ""},
		{http.MethodGet, "/api/workspaces/events?ws=" + wsDir, ""},
		{http.MethodPost, "/api/workspaces/message", `{"ws_key":"` + wsDir + `","text":"hi"}`},
		{http.MethodPost, "/api/hooks/post-tool-use", `{"conversationId":"c1"}`},
	} {
		var rdr io.Reader
		if tc.body != "" {
			rdr = strings.NewReader(tc.body)
		}
		req, _ := http.NewRequest(tc.method, ts.URL+tc.path, rdr)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s unauth failed: %v", tc.method, tc.path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 for unauth %s %s, got %d", tc.method, tc.path, resp.StatusCode)
		}
	}

	doJSON := func(method, path string, body any) (int, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, ts.URL+path, rdr)
		req.Header.Set("X-Sidecar-Token", token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, out
	}

	// 2. SessionStart injects <nectere_workspace> for solo conversation sharing wsDir.
	soloConv := "conv-solo-user-1"
	code, out := doJSON(http.MethodPost, "/api/hooks/session-start", map[string]any{
		"conversationId":     soloConv,
		"rootConversationId": soloConv,
		"workspacePaths":     []string{wsDir},
	})
	if code != http.StatusOK {
		t.Fatalf("session-start failed: %d %s", code, out)
	}
	var hookResp struct {
		InjectSteps []struct {
			SystemMessage struct {
				SystemMessage string `json:"systemMessage"`
			} `json:"systemMessage"`
		} `json:"injectSteps"`
	}
	if err := json.Unmarshal(out, &hookResp); err != nil || len(hookResp.InjectSteps) != 1 {
		t.Fatalf("expected 1 injectStep on session-start, got %d body=%s err=%v", len(hookResp.InjectSteps), out, err)
	}
	msg := hookResp.InjectSteps[0].SystemMessage.SystemMessage
	if !strings.Contains(msg, "<nectere_workspace") || !strings.Contains(msg, snap.SwarmID) || !strings.Contains(msg, "pkg/a.go") {
		t.Fatalf("unexpected workspace session-start injection: %s", msg)
	}

	// 3. Unchanged PreInvocation skips injection ({}).
	code, out = doJSON(http.MethodPost, "/api/hooks/pre-invocation", map[string]any{
		"conversationId":     soloConv,
		"rootConversationId": soloConv,
		"workspacePaths":     []string{wsDir},
		"invocationNum":      1,
	})
	if code != http.StatusOK || strings.TrimSpace(string(out)) != "{}" {
		t.Fatalf("expected empty {} on unchanged pre-invocation, got %d %s", code, out)
	}

	// 4. Open SSE stream and verify POST /api/workspaces/message triggers live invalidation + bumps PreInvocation.
	sseCtx, sseCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer sseCancel()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/api/events", nil)
	sseReq.Header.Set("X-Sidecar-Token", token)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("GET /api/events failed: %v", err)
	}
	defer sseResp.Body.Close()
	br := bufio.NewReader(sseResp.Body)
	if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, ": connected") {
		t.Fatalf("expected SSE connected comment, got %q err=%v", line, err)
	}
	_, _ = br.ReadString('\n')

	code, out = doJSON(http.MethodPost, "/api/workspaces/message", map[string]any{
		"ws_key":     wsDir,
		"to":         "all",
		"intent":     "fyi",
		"paths":      []string{"pkg/c.go"},
		"text":       "Heads up from UI operator",
		"from_label": "ui-op",
		"silent":     true,
	})
	if code != http.StatusOK {
		t.Fatalf("POST /api/workspaces/message failed: %d %s", code, out)
	}
	var sentEv swarm.WorkspaceEvent
	if err := json.Unmarshal(out, &sentEv); err != nil {
		t.Fatal(err)
	}
	if sentEv.Seq == 0 || sentEv.Body != "Heads up from UI operator" || sentEv.FromLabel != "ui-op" {
		t.Fatalf("unexpected workspace message response: %+v", sentEv)
	}

	// Drain SSE until we see the workspace sentinel update.
	foundWorkspaceSSE := false
	for range 8 {
		evLine, err := br.ReadString('\n')
		if err != nil {
			break
		}
		if strings.HasPrefix(evLine, ":") {
			continue
		}
		dataLine, err := br.ReadString('\n')
		if err != nil {
			break
		}
		_, _ = br.ReadString('\n')
		if strings.TrimSpace(evLine) == "event: swarm" && strings.Contains(dataLine, "workspace:") {
			foundWorkspaceSSE = true
			break
		}
	}
	if !foundWorkspaceSSE {
		t.Fatalf("expected SSE event for workspace mutation")
	}
	sseCancel()

	// Next PreInvocation surfaces the new workspace bus message.
	code, out = doJSON(http.MethodPost, "/api/hooks/pre-invocation", map[string]any{
		"conversationId":     soloConv,
		"rootConversationId": soloConv,
		"workspacePaths":     []string{wsDir},
		"invocationNum":      2,
	})
	if code != http.StatusOK {
		t.Fatalf("pre-invocation failed: %d %s", code, out)
	}
	hookResp.InjectSteps = nil
	if err := json.Unmarshal(out, &hookResp); err != nil || len(hookResp.InjectSteps) != 1 || !strings.Contains(hookResp.InjectSteps[0].SystemMessage.SystemMessage, "Heads up from UI operator") {
		t.Fatalf("expected workspace message in pre-invocation delta, got %s", out)
	}

	// 5. PostToolUse returns {} on disjoint edit, {} on error, and overwriteResult (never additionalContext/injectSteps) on overlap.
	if err := os.MkdirAll(filepath.Join(wsDir, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	code, out = doJSON(http.MethodPost, "/api/hooks/post-tool-use", map[string]any{
		"conversationId":     soloConv,
		"rootConversationId": soloConv,
		"workspacePaths":     []string{wsDir},
		"stepIdx":            3,
		"result":             "Updated pkg/b.go",
		"toolCall": map[string]any{
			"id":   "tc-1",
			"name": "edit_file",
			"args": map[string]any{"Path": filepath.Join(wsDir, "pkg", "b.go")},
		},
	})
	if code != http.StatusOK || strings.TrimSpace(string(out)) != "{}" {
		t.Fatalf("expected {} for disjoint post-tool-use, got %d %s", code, out)
	}

	// Subagent sharing rootConversationId does not self-overlap on pkg/b.go.
	code, out = doJSON(http.MethodPost, "/api/hooks/post-tool-use", map[string]any{
		"conversationId":     "conv-solo-subagent-1",
		"rootConversationId": soloConv,
		"workspacePaths":     []string{wsDir},
		"stepIdx":            1,
		"result":             "Subagent updated pkg/b.go",
		"toolCall": map[string]any{
			"id":   "tc-2",
			"name": "edit_file",
			"args": map[string]any{"Path": filepath.Join(wsDir, "pkg", "b.go")},
		},
	})
	if code != http.StatusOK || strings.TrimSpace(string(out)) != "{}" {
		t.Fatalf("expected {} for same-root subagent edit, got %d %s", code, out)
	}

	// Failed tool edit returns {} even on leased path.
	code, out = doJSON(http.MethodPost, "/api/hooks/post-tool-use", map[string]any{
		"conversationId": soloConv,
		"workspacePaths": []string{wsDir},
		"error":          "write failed",
		"toolCall": map[string]any{
			"id":   "tc-3",
			"name": "edit_file",
			"args": map[string]any{"Path": filepath.Join(wsDir, "pkg", "a.go")},
		},
	})
	if code != http.StatusOK || strings.TrimSpace(string(out)) != "{}" {
		t.Fatalf("expected {} on errored tool call, got %d %s", code, out)
	}

	// Overlapping edit via TargetFile emits overwriteResult preserving Result + <nectere_workspace_advisory>.
	code, out = doJSON(http.MethodPost, "/api/hooks/post-tool-use", map[string]any{
		"conversationId":     soloConv,
		"rootConversationId": soloConv,
		"workspacePaths":     []string{wsDir},
		"stepIdx":            4,
		"result":             "Replaced pkg/a.go",
		"toolCall": map[string]any{
			"id":   "tc-4",
			"name": "replace_file_content",
			"args": map[string]any{"TargetFile": filepath.Join(wsDir, "pkg", "a.go")},
		},
	})
	if code != http.StatusOK {
		t.Fatalf("overlapping post-tool-use failed: %d %s", code, out)
	}
	var ptuResp map[string]any
	if err := json.Unmarshal(out, &ptuResp); err != nil {
		t.Fatal(err)
	}
	ow, _ := ptuResp["overwriteResult"].(string)
	if !strings.Contains(ow, "Replaced pkg/a.go") || !strings.Contains(ow, "<nectere_workspace_advisory") || !strings.Contains(ow, snap.SwarmID) {
		t.Fatalf("unexpected overwriteResult: %q (raw=%s)", ow, out)
	}
	if _, bad := ptuResp["additionalContext"]; bad {
		t.Fatalf("post-tool-use must never emit additionalContext: %s", out)
	}
	if _, bad := ptuResp["injectSteps"]; bad {
		t.Fatalf("post-tool-use must never emit injectSteps: %s", out)
	}

	// 6. GET /api/workspaces and GET /api/workspaces/events reflect active peers, solos, leases, and events.
	code, out = doJSON(http.MethodGet, "/api/workspaces", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /api/workspaces failed: %d %s", code, out)
	}
	var wsList struct {
		Workspaces []swarm.WorkspaceStatusReport `json:"workspaces"`
	}
	if err := json.Unmarshal(out, &wsList); err != nil {
		t.Fatal(err)
	}
	if len(wsList.Workspaces) != 1 || wsList.Workspaces[0].WSKey != wsDir || len(wsList.Workspaces[0].Swarms) != 1 || len(wsList.Workspaces[0].Solos) != 2 || len(wsList.Workspaces[0].Leases) != 1 {
		t.Fatalf("unexpected GET /api/workspaces response: %+v raw=%s", wsList.Workspaces, out)
	}

	code, out = doJSON(http.MethodGet, "/api/workspaces/events?ws="+wsDir+"&since_seq=0&limit=10", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /api/workspaces/events failed: %d %s", code, out)
	}
	var evRes swarm.WorkspaceReadResult
	if err := json.Unmarshal(out, &evRes); err != nil {
		t.Fatal(err)
	}
	if evRes.WSKey != wsDir || len(evRes.Events) < 2 {
		t.Fatalf("expected >=2 events (message + overlap_notice), got %+v", evRes)
	}

	// Bad parameters fail cleanly with 400.
	if code, _ := doJSON(http.MethodGet, "/api/workspaces/events?ws="+wsDir+"&since_seq=abc", nil); code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid since_seq, got %d", code)
	}
	if code, _ := doJSON(http.MethodPost, "/api/workspaces/message", map[string]any{"ws_key": wsDir, "text": ""}); code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty workspace message, got %d", code)
	}

	// Spoofed swarm_id / caller_conv_id in HTTP message body must never impersonate a swarm; empty from_label defaults to "ui".
	code, out = doJSON(http.MethodPost, "/api/workspaces/message", map[string]any{
		"ws_key":         wsDir,
		"swarm_id":       snap.SwarmID,
		"caller_conv_id": coordConv,
		"to":             "all",
		"text":           "Operator check without from_label",
		"silent":         true,
	})
	if code != http.StatusOK {
		t.Fatalf("POST /api/workspaces/message with empty from_label failed: %d %s", code, out)
	}
	var opEv swarm.WorkspaceEvent
	if err := json.Unmarshal(out, &opEv); err != nil {
		t.Fatal(err)
	}
	if opEv.FromSession != "ui" || opEv.FromLabel != "ui" || opEv.FromSession == snap.SwarmID {
		t.Fatalf("expected FromSession=ui and no swarm_id impersonation, got %+v", opEv)
	}
}
