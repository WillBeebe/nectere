package mcp

import (
	"context"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestUnverifiedReadOnlySwitch_AllowsBlackboardQueryWithExplicitSwarmID(t *testing.T) {
	t.Parallel()
	h := newMCPTestHarness(t, func(e *Executor, _ *swarm.Manager) {
		e.Token = "test-sidecar-token"
		e.AllowUnverified = false
	})

	// Create a swarm and put a blackboard entry as verified coordinator.
	initRes := h.mustCall(t, "conv-bb-coord", "nex_swarm_init", map[string]any{
		"title":        "BB Query Seam Swarm",
		"goal_purpose": "Verify unverified nex_blackboard_query seam",
	})
	snap, ok := initRes.StructuredContent.(*swarm.SwarmSnapshot)
	if !ok || snap == nil {
		t.Fatalf("unexpected init result: %+v", initRes)
	}
	h.mustCall(t, "conv-bb-coord", "nex_blackboard_put", map[string]any{
		"swarm_id": snap.SwarmID,
		"kind":     swarm.BlackboardKindContract,
		"domain":   "relay",
		"title":    "Operator Read Seam",
		"body":     "Allow read-only blackboard query with explicit swarm_id",
	})

	// Unverified nex_blackboard_query WITHOUT swarm_id must fail closed.
	missingRes := h.Exec.Execute(context.Background(), "nex_blackboard_query", map[string]any{
		"domain": "relay",
	})
	if !missingRes.IsError || !strings.Contains(missingRes.Content[0].Text, "explicit swarm_id") {
		t.Fatalf("expected error without swarm_id, got %+v", missingRes)
	}

	// Unverified nex_blackboard_query WITH explicit swarm_id must succeed.
	okRes := h.Exec.Execute(context.Background(), "nex_blackboard_query", map[string]any{
		"swarm_id": snap.SwarmID,
		"domain":   "relay",
	})
	if okRes.IsError {
		t.Fatalf("expected unverified nex_blackboard_query with explicit swarm_id to succeed, got %+v", okRes)
	}
	outMap, ok := okRes.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("unexpected structured content: %T", okRes.StructuredContent)
	}
	if cnt, _ := outMap["count"].(int); cnt != 1 {
		t.Fatalf("expected 1 blackboard entry, got count=%v (%+v)", outMap["count"], outMap)
	}
}

func TestUnverifiedReadOnlySwitch_WorkerManageModelsAndWorkspaceStatus(t *testing.T) {
	t.Parallel()
	h := newMCPTestHarness(t, func(e *Executor, _ *swarm.Manager) {
		e.Token = "test-sidecar-token"
		e.AllowUnverified = false
		e.LS = &tkMCPStubLS{models: []lsclient.ModelInfo{{Label: "Test Model", ModelEnum: "MODEL_TEST"}}}
	})

	// Allow nex_worker_manage with action=models (any casing of "action").
	for _, key := range []string{"action", "Action"} {
		res := h.Exec.Execute(context.Background(), "nex_worker_manage", map[string]any{key: "models"})
		if res.IsError {
			t.Fatalf("nex_worker_manage(%s=models) failed unverified: %+v", key, res)
		}
	}
	// Reject conflicting action casings and mutating actions.
	for _, args := range []map[string]any{
		{"action": "models", "Action": "kill"},
		{"action": "kill", "name": "w1"},
		{},
	} {
		res := h.Exec.Execute(context.Background(), "nex_worker_manage", args)
		if !res.IsError || !strings.Contains(res.Content[0].Text, "unverified caller identity") {
			t.Fatalf("expected unverified error for nex_worker_manage(%v), got %+v", args, res)
		}
	}

	// Allow nex_workspace with action=status (any casing of "action") and reject mutating/conflicting.
	wsKey := t.TempDir()
	for _, key := range []string{"action", "Action"} {
		res := h.Exec.Execute(context.Background(), "nex_workspace", map[string]any{key: "status", "ws_key": wsKey})
		if res.IsError {
			t.Fatalf("nex_workspace(%s=status) failed unverified: %+v", key, res)
		}
	}
	for _, args := range []map[string]any{
		{"action": "status", "Action": "join"},
		{"action": "join"},
	} {
		res := h.Exec.Execute(context.Background(), "nex_workspace", args)
		if !res.IsError || !strings.Contains(res.Content[0].Text, "unverified caller identity") {
			t.Fatalf("expected unverified error for nex_workspace(%v), got %+v", args, res)
		}
	}
}

func TestBuildInitSwarmRequest_ValidatesAndPreservesCallerMap(t *testing.T) {
	t.Parallel()
	callerConv := activeconv.RelayConvIDPrefix + "coord-1"
	input := map[string]any{
		"title":             "Relay Swarm",
		"goal":              "Relay swarm goal via alias",
		"placement_policy":  "prefer_mesh",
		"max_infra_retries": 4,
		"dynamic_model_policy": map[string]any{
			"mode":              "shadow",
			"min_conf_thinking": 0.75,
		},
		"auto_pause_policy": map[string]any{
			"max_failed_tasks": 2,
			"max_issue_ratio":  0.5,
		},
		"coordinator_conversation_id": "spoofed-coord",
	}

	req, err := BuildInitSwarmRequest(input, callerConv, "root-conv-ignored")
	if err != nil {
		t.Fatalf("BuildInitSwarmRequest valid input failed: %v", err)
	}
	if req.CoordinatorConvID != callerConv {
		t.Fatalf("CoordinatorConvID=%q, want %q", req.CoordinatorConvID, callerConv)
	}
	if req.GoalPurpose != "Relay swarm goal via alias" {
		t.Fatalf("GoalPurpose=%q", req.GoalPurpose)
	}
	if req.PlacementPolicy != MeshPlacementPreferMesh {
		t.Fatalf("PlacementPolicy=%q, want %q", req.PlacementPolicy, MeshPlacementPreferMesh)
	}
	if req.InfraRetryBudget != 4 {
		t.Fatalf("InfraRetryBudget=%d, want 4", req.InfraRetryBudget)
	}
	if req.DynamicModelPolicy == nil || req.DynamicModelPolicy.Mode != swarm.TaperModeShadow || req.DynamicModelPolicy.MinConfThinking != 0.75 {
		t.Fatalf("unexpected DynamicModelPolicy: %+v", req.DynamicModelPolicy)
	}
	if req.AutoPausePolicy == nil || req.AutoPausePolicy.MaxFailedTasks != 2 || req.AutoPausePolicy.MaxIssueRatio != 0.5 {
		t.Fatalf("unexpected AutoPausePolicy: %+v", req.AutoPausePolicy)
	}
	if _, stillHasDMP := input["dynamic_model_policy"]; !stillHasDMP {
		t.Fatal("BuildInitSwarmRequest mutated caller's input map (deleted dynamic_model_policy)")
	}

	// Invalid inputs fail cleanly.
	for _, tc := range []struct {
		name string
		args map[string]any
	}{
		{name: "bad_placement", args: map[string]any{"goal": "x", "placement_policy": "invalid_zone"}},
		{name: "bad_dynamic_model_policy", args: map[string]any{"goal": "x", "dynamic_model_policy": "not_an_object"}},
		{name: "negative_max_failed_tasks", args: map[string]any{"goal": "x", "auto_pause_policy": map[string]any{"max_failed_tasks": -1}}},
		{name: "out_of_range_issue_ratio", args: map[string]any{"goal": "x", "auto_pause_policy": map[string]any{"max_issue_ratio": 1.5}}},
	} {
		if _, err := BuildInitSwarmRequest(tc.args, callerConv, ""); err == nil {
			t.Fatalf("%s unexpectedly succeeded", tc.name)
		}
	}
}
