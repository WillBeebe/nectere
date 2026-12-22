package server

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestServer_WorkspaceHooksAPIsAndSSE(t *testing.T) {
	wsDir := t.TempDir()
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = "ws-tok-123" })
	h.Srv.events.coalesce, h.Srv.events.ping = 10*time.Millisecond, time.Second

	coordConv := "conv-ws-coord"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Workspace Peer Swarm", GoalPurpose: "Verify HTTP workspace hooks, endpoints, and SSE",
		CoordinatorConvID: coordConv, WorkspaceURIs: []string{"file://" + wsDir},
	})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "Work on pkg/a.go"})
	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_a", Purpose: "Edit pkg/a.go", OwnedPaths: []string{"pkg/a.go"}}))(t, "CreateTask")
	tryV(h.Swarms.ClaimTask(swarm.ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_a"}))(t, "ClaimTask")

	ts := mustLiveServer(t, h.Handler)
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodGet, "/api/workspaces", ""},
		{http.MethodGet, "/api/workspaces/events?ws=" + wsDir, ""},
		{http.MethodPost, "/api/workspaces/message", `{"ws_key":"` + wsDir + `","text":"hi"}`},
		{http.MethodPost, "/api/hooks/post-tool-use", `{"conversationId":"c1"}`},
	} {
		if code, _, _ := h.doLive(t, ts.URL, tc.method, tc.path, tc.body, ""); code != http.StatusUnauthorized {
			t.Fatalf("expected 401 for unauth %s %s, got %d", tc.method, tc.path, code)
		}
	}

	decodeHooks := func(path string, body any) (int, []string) {
		var resp struct {
			InjectSteps []struct {
				SystemMessage struct {
					SystemMessage string `json:"systemMessage"`
				} `json:"systemMessage"`
			} `json:"injectSteps"`
		}
		code := h.liveJSON(t, ts.URL, http.MethodPost, path, body, &resp)
		out := make([]string, len(resp.InjectSteps))
		for i, s := range resp.InjectSteps {
			out[i] = s.SystemMessage.SystemMessage
		}
		return code, out
	}

	soloConv := "conv-solo-user-1"
	code, msgs := decodeHooks("/api/hooks/session-start", map[string]any{"conversationId": soloConv, "rootConversationId": soloConv, "workspacePaths": []string{wsDir}})
	if code != http.StatusOK || len(msgs) != 1 || !strings.Contains(msgs[0], "<nectere_workspace") || !strings.Contains(msgs[0], snap.SwarmID) || !strings.Contains(msgs[0], "pkg/a.go") {
		t.Fatalf("unexpected workspace session-start: code=%d msgs=%v", code, msgs)
	}
	if code, _, out := h.doLive(t, ts.URL, http.MethodPost, "/api/hooks/pre-invocation", map[string]any{"conversationId": soloConv, "rootConversationId": soloConv, "workspacePaths": []string{wsDir}, "invocationNum": 1}); code != http.StatusOK || strings.TrimSpace(string(out)) != "{}" {
		t.Fatalf("expected empty {} on unchanged pre-invocation, got %d %s", code, out)
	}

	sub := openSSEStream(t, ts.Client(), ts.URL, h.Token, 3*time.Second)
	var sentEv swarm.WorkspaceEvent
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/workspaces/message", map[string]any{"ws_key": wsDir, "to": "all", "intent": "fyi", "paths": []string{"pkg/c.go"}, "text": "Heads up from UI operator", "from_label": "ui-op", "silent": true}, &sentEv); code != http.StatusOK || sentEv.Seq == 0 || sentEv.Body != "Heads up from UI operator" || sentEv.FromLabel != "ui-op" {
		t.Fatalf("POST /api/workspaces/message failed: %d ev=%+v", code, sentEv)
	}
	foundWorkspaceSSE := false
	for range 8 {
		ev, data, err := readSSEEvent(t, sub.br)
		if err != nil {
			break
		}
		if ev == "swarm" && strings.Contains(data, "workspace:") {
			foundWorkspaceSSE = true
			break
		}
	}
	sub.close()
	if !foundWorkspaceSSE {
		t.Fatalf("expected SSE event for workspace mutation")
	}
	if code, msgs := decodeHooks("/api/hooks/pre-invocation", map[string]any{"conversationId": soloConv, "rootConversationId": soloConv, "workspacePaths": []string{wsDir}, "invocationNum": 2}); code != http.StatusOK || len(msgs) != 1 || !strings.Contains(msgs[0], "Heads up from UI operator") {
		t.Fatalf("expected workspace message in pre-invocation delta: code=%d msgs=%v", code, msgs)
	}

	mustOK(t, "MkdirAll", os.MkdirAll(filepath.Join(wsDir, "pkg"), 0o755))
	ptuBody := func(cid, root, key, file, result, errStr string, step int) map[string]any {
		m := map[string]any{"conversationId": cid, "workspacePaths": []string{wsDir}, "toolCall": map[string]any{"id": "tc", "name": "edit_file", "args": map[string]any{key: filepath.Join(wsDir, "pkg", file)}}}
		for k, v := range map[string]string{"rootConversationId": root, "result": result, "error": errStr} {
			if v != "" {
				m[k] = v
			}
		}
		if step > 0 {
			m["stepIdx"] = step
		}
		return m
	}
	for _, tc := range []struct {
		name string
		body map[string]any
	}{
		{"disjoint", ptuBody(soloConv, soloConv, "Path", "b.go", "Updated pkg/b.go", "", 3)},
		{"same_root_subagent", ptuBody("conv-solo-subagent-1", soloConv, "Path", "b.go", "Subagent updated", "", 1)},
		{"errored_tool", ptuBody(soloConv, "", "Path", "a.go", "", "write failed", 0)},
	} {
		if code, _, out := h.doLive(t, ts.URL, http.MethodPost, "/api/hooks/post-tool-use", tc.body); code != http.StatusOK || strings.TrimSpace(string(out)) != "{}" {
			t.Fatalf("%s expected {} got %d %s", tc.name, code, out)
		}
	}
	var ptuResp map[string]any
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/hooks/post-tool-use", ptuBody(soloConv, soloConv, "TargetFile", "a.go", "Replaced pkg/a.go", "", 4), &ptuResp); code != http.StatusOK || ptuResp == nil {
		t.Fatalf("overlapping post-tool-use failed: %d %+v", code, ptuResp)
	}
	if ow, _ := ptuResp["overwriteResult"].(string); !strings.Contains(ow, "Replaced pkg/a.go") || !strings.Contains(ow, "<nectere_workspace_advisory") || !strings.Contains(ow, snap.SwarmID) {
		t.Fatalf("unexpected overwriteResult: %q (resp=%+v)", ow, ptuResp)
	}
	for _, forbiddenKey := range []string{"additionalContext", "injectSteps"} {
		if _, bad := ptuResp[forbiddenKey]; bad {
			t.Fatalf("post-tool-use must never emit %s: %+v", forbiddenKey, ptuResp)
		}
	}

	var wsList struct {
		Workspaces []swarm.WorkspaceStatusReport `json:"workspaces"`
	}
	if code := h.liveJSON(t, ts.URL, http.MethodGet, "/api/workspaces", nil, &wsList); code != http.StatusOK || len(wsList.Workspaces) != 1 ||
		wsList.Workspaces[0].WSKey != wsDir || len(wsList.Workspaces[0].Swarms) != 1 ||
		len(wsList.Workspaces[0].Solos) != 2 || len(wsList.Workspaces[0].Leases) != 1 {
		t.Fatalf("unexpected GET /api/workspaces: code=%d ws=%+v", code, wsList)
	}
	var evRes swarm.WorkspaceReadResult
	if code := h.liveJSON(t, ts.URL, http.MethodGet, "/api/workspaces/events?ws="+wsDir+"&since_seq=0&limit=10", nil, &evRes); code != http.StatusOK || evRes.WSKey != wsDir || len(evRes.Events) < 2 {
		t.Fatalf("unexpected GET /api/workspaces/events: code=%d evRes=%+v", code, evRes)
	}
	for _, bad := range []struct {
		method, path string
		body         any
	}{
		{http.MethodGet, "/api/workspaces/events?ws=" + wsDir + "&since_seq=abc", nil},
		{http.MethodPost, "/api/workspaces/message", map[string]any{"ws_key": wsDir, "text": ""}},
	} {
		if code, _, _ := h.doLive(t, ts.URL, bad.method, bad.path, bad.body); code != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s %s, got %d", bad.method, bad.path, code)
		}
	}
	var opEv swarm.WorkspaceEvent
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/workspaces/message", map[string]any{"ws_key": wsDir, "swarm_id": snap.SwarmID, "caller_conv_id": coordConv, "to": "all", "text": "Operator check without from_label", "silent": true}, &opEv); code != http.StatusOK || opEv.FromSession != "ui" || opEv.FromLabel != "ui" || opEv.FromSession == snap.SwarmID {
		t.Fatalf("expected FromSession=ui without impersonation: code=%d ev=%+v", code, opEv)
	}
}
