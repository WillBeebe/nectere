package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestHandleAgents_RichRegistryMetadata(t *testing.T) {
	h := newServerTestHarness(t, false, func(c *Config) { c.Token = "tok-agents"; c.LS = nil })
	mustWriteTestFile(t, filepath.Join(h.PluginRoot, "agents", "conflict-broker", "agent.json"), []byte(`{"name":"conflict-broker","description":"Brokers path reservations","main_agent":false,"subagent":true,"provider_name":"nectere","quota_class":"standard","default_role":"broker","default_permission_policy":"strict","capability_tags":["workspace_bus"],"domain_roles":["arbiter"],"kickoff_template":"Reserve paths cleanly.","configPath":{"relativePathToConfig":"config.yaml"}}`))
	mustWriteTestFile(t, filepath.Join(h.PluginRoot, "agents", "conflict-broker", "config.yaml"), []byte("agent_config:\n  model: MODEL_GEMINI_PRO_MEDIUM\n  mixin_config:\n    tools:\n      - name: read_file\n        builtin: true\n"))
	mustWriteTestFile(t, filepath.Join(h.PluginRoot, "agents", "liveness-exec", "agent.json"), []byte(`{"name":"liveness-exec","description":"Zero-token liveness healer","main_agent":false,"subagent":true,"default_role":"healer","command_spec":{"command":"nectere-liveness-detector","protocol":"ndjson"}}`))

	var resp struct {
		Agents []swarm.AgentDescriptor `json:"agents"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/agents", nil, &resp); code != http.StatusOK || len(resp.Agents) != 2 {
		t.Fatalf("GET /api/agents code=%d agents=%+v", code, resp.Agents)
	}
	byName := make(map[string]swarm.AgentDescriptor, len(resp.Agents))
	for _, a := range resp.Agents {
		byName[a.Name] = a
	}
	cb := byName["conflict-broker"]
	if cb.DefaultRole != swarm.RoleBroker || cb.QuotaClass != swarm.QuotaClassStandard ||
		cb.ProviderName != "nectere" || cb.DefaultPermissionPolicy != "strict" ||
		cb.Model != "MODEL_GEMINI_PRO_MEDIUM" || cb.KickoffTemplate != "Reserve paths cleanly." || !cb.ReadOnly {
		t.Fatalf("unexpected conflict-broker payload: %+v", cb)
	}
	le := byName["liveness-exec"]
	if le.Style != "executable" || le.QuotaClass != swarm.QuotaClassZeroToken ||
		le.DefaultRole != swarm.RoleHealer || le.CommandSpec == nil || le.CommandSpec.Command != "nectere-liveness-detector" {
		t.Fatalf("unexpected liveness-exec payload: %+v", le)
	}
}

func TestHandleSwarmWaitFor_Endpoint(t *testing.T) {
	ctx := context.Background()
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = "tok-wf"; c.LS = nil })

	coordConv := "conv-coord-wf"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "WaitFor API Test", GoalPurpose: "Verify wait-for graph HTTP endpoint", CoordinatorConvID: coordConv,
	})
	mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "worker 1"})
	mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, Brief: "verifier 1", StartParked: true})
	tryV(h.Swarms.CreateTasksBatch(snap.SwarmID, coordConv, []swarm.CreateTaskRequest{
		{Name: "t1", Purpose: "first task", Witnesses: []string{"v1"}},
		{Name: "t2", Purpose: "second task", Witnesses: []string{"v1"}, DependsOn: []swarm.PendingTaskDep{{TaskName: "t1"}}},
	}))(t, "CreateTasksBatch")
	tryV(h.Swarms.ClaimTask(swarm.ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t1", Assignee: "w1"}))(t, "ClaimTask")

	var rep swarm.WaitForGraphReport
	if code := h.recJSON(t, http.MethodGet, "/api/swarms/"+snap.SwarmID+"/waitfor?stall_seconds=600", nil, &rep); code != http.StatusOK || rep.SwarmID != snap.SwarmID || !rep.Healthy || rep.StallThresholdSeconds != 600 || rep.NodeCount < 4 || rep.EdgeCount < 2 {
		t.Fatalf("unexpected healthy waitfor code=%d rep=%+v", code, rep)
	}

	tryV(h.Swarms.KillMember(ctx, snap.SwarmID, coordConv, "w1", true))(t, "KillMember")
	var rep2 swarm.WaitForGraphReport
	if code2 := h.recJSON(t, http.MethodGet, "/api/swarms/"+snap.SwarmID+"/waitfor", nil, &rep2); code2 != http.StatusOK || rep2.Healthy || len(rep2.Stalls) == 0 {
		t.Fatalf("expected unhealthy orphan stall after kill: code=%d rep=%+v", code2, rep2)
	}
	foundOrphan := false
	for _, st := range rep2.Stalls {
		if st.Kind == "orphan_assignee" && st.Node == "task:t1" {
			foundOrphan = true
			if len(st.ImpactedNodes) == 0 || st.ImpactedNodes[0] != "task:t2" {
				t.Fatalf("expected reverse-BFS impacted node task:t2, got %v", st.ImpactedNodes)
			}
		}
	}
	if !foundOrphan {
		t.Fatalf("expected orphan_assignee stall on task:t1, got %+v", rep2.Stalls)
	}

	if code404 := h.recJSON(t, http.MethodGet, "/api/swarms/swm-does-not-exist/waitfor", nil, nil); code404 != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown swarm, got %d", code404)
	}
	hNoSw := newServerTestHarness(t, false, func(c *Config) { c.Token = "tok-wf"; c.LS = nil })
	if code503 := hNoSw.recJSON(t, http.MethodGet, "/api/swarms/any/waitfor", nil, nil); code503 != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when Swarms is nil, got %d", code503)
	}
}

func TestHandleSwarmBoardFormatAndBlackboardLimit(t *testing.T) {
	ctx := context.Background()
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = "tok-bb-fmt"; c.LS = nil })
	coordConv := "conv-coord-bbfmt"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Board Format & BB Limit Test", GoalPurpose: "Verify board compact/full format and blackboard default limit=200", CoordinatorConvID: coordConv,
	})
	longText := strings.Repeat("board-entry-payload-", 40)
	_, err := h.Swarms.PostBoard(swarm.PostBoardRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Text: longText,
	})
	srvMust(t, err)
	for i := 0; i < 205; i++ {
		_, err := h.Swarms.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Kind: swarm.BlackboardKindFinding,
			Domain: "scale", Title: "BB entry " + strconv.Itoa(i), Body: "body",
		})
		srvMust(t, err)
	}

	authedGet := func(path string, inm string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Sidecar-Token", "tok-bb-fmt")
		req.Header.Set("Accept-Encoding", "gzip")
		if inm != "" {
			req.Header.Set("If-None-Match", inm)
		}
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		return rec
	}

	// Board: ?format=compact (and default when ?view=ui) vs ?format=full, with ETag/304 & X-Uncompressed-Bytes.
	bCompact := authedGet("/api/swarms/"+snap.SwarmID+"/board?format=compact", "")
	if bCompact.Code != http.StatusOK || bCompact.Header().Get("ETag") == "" || bCompact.Header().Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("board compact code=%d etag=%q uncomp=%q", bCompact.Code, bCompact.Header().Get("ETag"), bCompact.Header().Get("X-Uncompressed-Bytes"))
	}
	if b304 := authedGet("/api/swarms/"+snap.SwarmID+"/board?format=compact", bCompact.Header().Get("ETag")); b304.Code != http.StatusNotModified {
		t.Fatalf("board compact 304 got %d", b304.Code)
	}
	bUI := authedGet("/api/swarms/"+snap.SwarmID+"/board?view=ui", "")
	bFull := authedGet("/api/swarms/"+snap.SwarmID+"/board?format=full", "")
	var rCompact, rUI, rFull swarm.BoardWindowResult
	if json.Unmarshal(decodeRecBody(t, bCompact), &rCompact) != nil ||
		json.Unmarshal(decodeRecBody(t, bUI), &rUI) != nil ||
		json.Unmarshal(decodeRecBody(t, bFull), &rFull) != nil {
		t.Fatalf("failed decoding board responses")
	}
	if rCompact.Format != "compact" || rUI.Format != "compact" || rFull.Format != "full" {
		t.Fatalf("board formats mismatch: compact=%q ui=%q full=%q", rCompact.Format, rUI.Format, rFull.Format)
	}

	// Blackboard: default limit=200 (205 stored -> returns 200), compressed + ETag/304 + X-Uncompressed-Bytes.
	bbDef := authedGet("/api/swarms/"+snap.SwarmID+"/blackboard", "")
	if bbDef.Code != http.StatusOK || bbDef.Header().Get("ETag") == "" || bbDef.Header().Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("blackboard default code=%d etag=%q uncomp=%q", bbDef.Code, bbDef.Header().Get("ETag"), bbDef.Header().Get("X-Uncompressed-Bytes"))
	}
	var bbResp struct {
		Entries []swarm.BlackboardEntry `json:"entries"`
	}
	if err := json.Unmarshal(decodeRecBody(t, bbDef), &bbResp); err != nil || len(bbResp.Entries) != 200 {
		t.Fatalf("blackboard default limit expected 200 entries, got %d err=%v", len(bbResp.Entries), err)
	}
	if bb304 := authedGet("/api/swarms/"+snap.SwarmID+"/blackboard", bbDef.Header().Get("ETag")); bb304.Code != http.StatusNotModified {
		t.Fatalf("blackboard 304 got %d", bb304.Code)
	}
	bbAll := authedGet("/api/swarms/"+snap.SwarmID+"/blackboard?limit=5000", "")
	bbResp.Entries = nil
	if bbAll.Code != http.StatusOK || json.Unmarshal(decodeRecBody(t, bbAll), &bbResp) != nil || len(bbResp.Entries) != 205 {
		t.Fatalf("blackboard explicit limit=5000 (clamped to 1000) expected 205 entries, got %d code=%d", len(bbResp.Entries), bbAll.Code)
	}
}
