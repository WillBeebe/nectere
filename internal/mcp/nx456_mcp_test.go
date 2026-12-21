package mcp

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestNX456_MCPToolsBudgetTransferSteerAndPrefixSteal(t *testing.T) {
	assertToolProps(t, "nex_budget_transfer")
	assertToolProps(t, "nex_steer")
	assertToolProps(t, "nex_swarm_init", "allow_prefix_steal_after_sec", "auto_pause_policy")
	assertToolProps(t, "nex_worker_spawn", "permissions")

	h, coordConv := newMCPTestHarness(t), "conv-mcp-coord"
	h.assertErr(t, coordConv, "nex_swarm_init", map[string]any{
		"title": "Bad AutoPause", "goal_purpose": "Verify ratio bounds",
		"auto_pause_policy": map[string]any{"max_issue_ratio": 1.5},
	}, "max_issue_ratio")
	snap := h.init(t, coordConv, "MCP NX456 Swarm", "Test MCP nex_budget_transfer, nex_steer, auto_pause_policy, and AllowPrefixStealAfterSec", map[string]any{
		"allow_prefix_steal_after_sec": 45, "constitutional_l0": "Immutable L0 MCP Constitution",
		"auto_pause_policy": map[string]any{"max_failed_tasks": 3, "max_issue_ratio": 0.5, "pause_on_tampered_rationale": true},
		"recursion_policy":  map[string]any{"max_depth": 3, "allow_parallel_branches": true},
		"tree_budget":       map[string]any{"max_tokens": 10000},
	})
	if snap.AllowPrefixStealAfterSec != 45 || snap.ConstitutionalL0 != "Immutable L0 MCP Constitution" ||
		snap.AutoPausePolicy == nil || snap.AutoPausePolicy.MaxFailedTasks != 3 || snap.AutoPausePolicy.MaxIssueRatio != 0.5 || !snap.AutoPausePolicy.PauseOnTamperedRationale {
		t.Fatalf("unexpected init snap: %+v", snap)
	}
	sid := snap.SwarmID
	convs := h.spawnMap(t, coordConv, sid, nil, []map[string]any{
		{"name": "w1", "role": swarm.RoleWorker, "capability_tags": []string{"go"}, "brief": "w1"},
		{"name": "v1", "role": swarm.RoleVerifier, "brief": "v1"},
		{"name": "broker1", "role": swarm.RoleBroker, "brief": "broker1"},
		{"name": "op1", "role": swarm.RoleOperator, "permissions": []string{swarm.PermitSteer}, "brief": "op1"},
	})
	w1Conv, v1Conv, broker1Conv, op1Conv := convs["w1"], convs["v1"], convs["broker1"], convs["op1"]

	h.runAll(t, sid,
		stepMCP{coordConv, "nex_task_create", map[string]any{"name": "t_mcp_parent", "purpose": "Parent task", "witnesses": []string{"v1"}}},
		stepMCP{coordConv, "nex_task_claim", map[string]any{"task_name": "t_mcp_parent", "assignee": "w1", "witnesses": []string{"v1"}}},
	)
	cAID := h.init(t, w1Conv, "Child A", "Child A", map[string]any{"parent_swarm_id": sid, "parent_task_name": "t_mcp_parent"}).SwarmID
	cBID := h.init(t, w1Conv, "Child B", "Child B", map[string]any{"parent_swarm_id": sid, "parent_task_name": "t_mcp_parent"}).SwarmID
	caBrokerConv := h.spawn(t, cAID, w1Conv, swarm.SpawnMemberRequest{Name: "ca-broker", Role: swarm.RoleBroker, Brief: "ca-broker"}).ConversationID

	// Denied budget transfers / steals / over-budget fails closed.
	for _, tc := range []struct {
		conv, want string
		args       map[string]any
	}{
		{w1Conv, "unauthorized", map[string]any{"swarm_id": sid, "action": "transfer", "from_swarm_id": sid, "to_swarm_id": cAID, "amount": 500}},
		{v1Conv, "unauthorized", map[string]any{"swarm_id": sid, "action": "status"}},
		{caBrokerConv, "unauthorized", map[string]any{"action": "transfer", "from_swarm_id": sid, "to_swarm_id": cAID, "amount": 500}},
		{caBrokerConv, "unauthorized", map[string]any{"action": "reclaim", "from_swarm_id": cBID, "to_swarm_id": cAID}},
		{w1Conv, "", map[string]any{"swarm_id": cAID, "action": "transfer", "to_swarm_id": cAID, "amount": 500}},
	} {
		h.assertErr(t, tc.conv, "nex_budget_transfer", tc.args, tc.want)
	}

	h.mustText(t, broker1Conv, "nex_budget_transfer", map[string]any{
		"action": "transfer", "from_swarm_id": sid, "to_swarm_id": cAID, "amount": 4000, "reason": "allocate branch A",
	}, "conservation=true", "signed=true")
	h.assertErr(t, op1Conv, "nex_budget_transfer", map[string]any{"action": "transfer", "from_swarm_id": sid, "to_swarm_id": cBID, "amount": 7000}, "conservation")
	h.mustCall(t, op1Conv, "nex_budget_transfer", map[string]any{"swarm_id": sid, "action": "reclaim", "from_swarm_id": cAID, "to_swarm_id": sid, "amount": 1500, "reason": "reclaim unused"})
	if bStatus, ok := h.mustCall(t, coordConv, "nex_budget_transfer", map[string]any{"swarm_id": sid, "action": "status"}).StructuredContent.(*swarm.BudgetTransferResult); !ok || !bStatus.ConservationOK || !bStatus.ReceiptChainOK || bStatus.ChildGrantsTotal != 2500 {
		t.Fatalf("unexpected budget status: %+v", bStatus)
	}

	// nex_steer L0 lock, worker guard, & PermitSteer L3..L5 cap fail closed; L1 + L3 set, compose, revoke, list.
	h.assertErr(t, coordConv, "nex_steer", map[string]any{"swarm_id": sid, "action": "set", "layer": 0, "op": "replace", "content": "bypass L0"}, "constitutional")
	h.assertErr(t, w1Conv, "nex_steer", map[string]any{"swarm_id": sid, "action": "set", "layer": 2, "content": "worker sneak"}, "")
	h.assertErr(t, op1Conv, "nex_steer", map[string]any{"swarm_id": sid, "action": "set", "layer": 2, "content": "operator L2 disallowed"}, "layers 3..5")
	h.runAll(t, sid,
		stepMCP{coordConv, "nex_steer", map[string]any{"action": "set", "directive_id": "mcp-l1", "layer": 1, "op": "append", "priority": 10, "content": "Always cite file:line."}},
		stepMCP{op1Conv, "nex_steer", map[string]any{"action": "set", "directive_id": "mcp-l3-go", "layer": 3, "op": "replace", "priority": 5, "selector": map[string]any{"roles": []string{"worker"}, "tags": []string{"go"}}, "content": "Zero new go.mod deps."}},
	)
	sr := h.mustCall(t, coordConv, "nex_steer", map[string]any{"swarm_id": sid, "action": "compose", "member": "w1"}).StructuredContent.(*swarm.SteerResult)
	if len(sr.Layers) != 2 || sr.Layers[0].DirectiveID != "mcp-l1" || sr.Layers[1].DirectiveID != "mcp-l3-go" {
		t.Fatalf("unexpected composed MCP layers: %+v", sr)
	}
	h.mustCall(t, coordConv, "nex_steer", map[string]any{"swarm_id": sid, "action": "revoke", "directive_id": "mcp-l3-go"})
	srAfter := h.mustCall(t, coordConv, "nex_steer", map[string]any{"swarm_id": sid, "action": "compose", "member": "w1"}).StructuredContent.(*swarm.SteerResult)
	if len(srAfter.Layers) != 1 || srAfter.Layers[0].DirectiveID != "mcp-l1" {
		t.Fatalf("expected only mcp-l1 after revoke, got %+v", srAfter)
	}
	h.mustCall(t, coordConv, "nex_steer", map[string]any{"swarm_id": sid, "action": "list"})
}
