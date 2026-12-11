package server

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestHandleAgents_RichRegistryMetadata(t *testing.T) {
	h := newServerTestHarness(t, false, func(c *Config) { c.Token = "tok-agents"; c.LS = nil })
	mustWriteTestFile(t, filepath.Join(h.PluginRoot, "agents", "conflict-broker", "agent.json"), []byte(`{"name":"conflict-broker","description":"Brokers path reservations","main_agent":false,"subagent":true,"provider_name":"nectere","quota_class":"standard","default_role":"broker","default_permission_policy":"strict","capability_tags":["workspace_bus"],"domain_roles":["arbiter"],"kickoff_template":"Reserve paths cleanly.","configPath":{"relativePathToConfig":"config.yaml"}}`))
	mustWriteTestFile(t, filepath.Join(h.PluginRoot, "agents", "conflict-broker", "config.yaml"), []byte("agent_config:\n  model: MODEL_GEMINI_4_HYDROGEN_MEDIUM\n  mixin_config:\n    tools:\n      - name: read_file\n        builtin: true\n"))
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
