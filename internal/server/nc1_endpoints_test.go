package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestHandleAgents_RichRegistryMetadata(t *testing.T) {
	pluginRoot := t.TempDir()
	agentsDir := filepath.Join(pluginRoot, "agents")

	// Style #2 agent with provider_name + NC-1 metadata.
	s2Dir := filepath.Join(agentsDir, "conflict-broker")
	if err := os.MkdirAll(s2Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s2Dir, "agent.json"), []byte(`{
		"name": "conflict-broker",
		"description": "Brokers path reservations",
		"main_agent": false,
		"subagent": true,
		"provider_name": "nectere",
		"quota_class": "standard",
		"default_role": "broker",
		"default_permission_policy": "strict",
		"capability_tags": ["workspace_bus"],
		"domain_roles": ["arbiter"],
		"kickoff_template": "Reserve paths cleanly.",
		"configPath": {"relativePathToConfig": "config.yaml"}
	}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s2Dir, "config.yaml"), []byte("agent_config:\n  model: MODEL_GEMINI_4_HYDROGEN_MEDIUM\n  mixin_config:\n    tools:\n      - name: read_file\n        builtin: true\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Style #3 executable command_spec agent.
	s3Dir := filepath.Join(agentsDir, "liveness-exec")
	if err := os.MkdirAll(s3Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s3Dir, "agent.json"), []byte(`{
		"name": "liveness-exec",
		"description": "Zero-token liveness healer",
		"main_agent": false,
		"subagent": true,
		"default_role": "healer",
		"command_spec": {"command": "nectere-liveness-detector", "protocol": "ndjson"}
	}`), 0o644); err != nil {
		t.Fatal(err)
	}

	srv := New(Config{PluginRoot: pluginRoot, DataDir: t.TempDir(), Token: "tok-agents"})
	defer srv.Close()

	req := httptest.NewRequest(http.MethodGet, "/api/agents", nil)
	req.Header.Set("Authorization", "Bearer tok-agents")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/agents status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Agents []swarm.AgentDescriptor `json:"agents"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal /api/agents: %v", err)
	}
	if len(resp.Agents) != 2 {
		t.Fatalf("expected 2 agents, got %d: %+v", len(resp.Agents), resp.Agents)
	}
	byName := make(map[string]swarm.AgentDescriptor, len(resp.Agents))
	for _, a := range resp.Agents {
		byName[a.Name] = a
	}

	cb := byName["conflict-broker"]
	if cb.DefaultRole != swarm.RoleBroker || cb.QuotaClass != swarm.QuotaClassStandard ||
		cb.ProviderName != "nectere" || cb.DefaultPermissionPolicy != "strict" ||
		cb.Model != "MODEL_GEMINI_4_HYDROGEN_MEDIUM" || cb.KickoffTemplate != "Reserve paths cleanly." || !cb.ReadOnly {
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
	dir := t.TempDir()
	swMgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swMgr.Close()

	coordConv := "conv-coord-wf"
	snap, err := swMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "WaitFor API Test",
		GoalPurpose:       "Verify wait-for graph HTTP endpoint",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = swMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        "worker 1",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = swMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "v1",
		Role:         swarm.RoleVerifier,
		Brief:        "verifier 1",
		StartParked:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = swMgr.CreateTasksBatch(snap.SwarmID, coordConv, []swarm.CreateTaskRequest{
		{Name: "t1", Purpose: "first task", Witnesses: []string{"v1"}},
		{Name: "t2", Purpose: "second task", Witnesses: []string{"v1"}, DependsOn: []swarm.PendingTaskDep{{TaskName: "t1"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := swMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "t1",
		Assignee:     "w1",
	}); err != nil {
		t.Fatal(err)
	}

	srv := New(Config{PluginRoot: t.TempDir(), DataDir: dir, Token: "tok-wf", Swarms: swMgr})
	defer srv.Close()

	// 1. Healthy graph request.
	req := httptest.NewRequest(http.MethodGet, "/api/swarms/"+snap.SwarmID+"/waitfor?stall_seconds=600", nil)
	req.Header.Set("Authorization", "Bearer tok-wf")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/swarms/%s/waitfor status=%d body=%s", snap.SwarmID, rec.Code, rec.Body.String())
	}
	var rep swarm.WaitForGraphReport
	if err := json.Unmarshal(rec.Body.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal waitfor: %v", err)
	}
	if rep.SwarmID != snap.SwarmID || !rep.Healthy || rep.StallThresholdSeconds != 600 || rep.NodeCount < 4 || rep.EdgeCount < 2 {
		t.Fatalf("unexpected healthy waitfor report: %+v", rep)
	}

	// 2. Kill active assignee -> orphan_assignee stall detected via HTTP endpoint.
	if _, err := swMgr.KillMember(ctx, snap.SwarmID, coordConv, "w1", true); err != nil {
		t.Fatal(err)
	}
	req2 := httptest.NewRequest(http.MethodGet, "/api/swarms/"+snap.SwarmID+"/waitfor", nil)
	req2.Header.Set("Authorization", "Bearer tok-wf")
	rec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("GET /waitfor after kill status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var rep2 swarm.WaitForGraphReport
	if err := json.Unmarshal(rec2.Body.Bytes(), &rep2); err != nil {
		t.Fatal(err)
	}
	if rep2.Healthy || len(rep2.Stalls) == 0 {
		t.Fatalf("expected unhealthy orphan stall after killing active assignee, got %+v", rep2)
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

	// 3. Unknown swarm -> 404.
	req404 := httptest.NewRequest(http.MethodGet, "/api/swarms/swm-does-not-exist/waitfor", nil)
	req404.Header.Set("Authorization", "Bearer tok-wf")
	rec404 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec404, req404)
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown swarm, got %d", rec404.Code)
	}

	// 4. Nil Swarms manager -> 503.
	srvNoSwarms := New(Config{PluginRoot: t.TempDir(), DataDir: t.TempDir(), Token: "tok-wf"})
	defer srvNoSwarms.Close()
	req503 := httptest.NewRequest(http.MethodGet, "/api/swarms/any/waitfor", nil)
	req503.Header.Set("Authorization", "Bearer tok-wf")
	rec503 := httptest.NewRecorder()
	srvNoSwarms.Handler().ServeHTTP(rec503, req503)
	if rec503.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when Swarms is nil, got %d", rec503.Code)
	}
	_ = time.Second
}
