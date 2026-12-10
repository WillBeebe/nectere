package mcp

import (
	"context"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestNX456_MCPToolsBudgetTransferSteerAndPrefixSteal(t *testing.T) {
	// 1. Verify ToolDefinitions exposes nex_budget_transfer, nex_steer, and allow_prefix_steal_after_sec.
	defs := ToolDefinitions()
	byName := make(map[string]ToolDef, len(defs))
	for _, d := range defs {
		byName[d.Name] = d
	}
	for _, want := range []string{"nex_budget_transfer", "nex_steer"} {
		if _, ok := byName[want]; !ok {
			t.Fatalf("expected %s in ToolDefinitions()", want)
		}
	}
	initProps, _ := byName["nex_swarm_init"].InputSchema["properties"].(map[string]any)
	if _, ok := initProps["allow_prefix_steal_after_sec"]; !ok {
		t.Fatal("expected allow_prefix_steal_after_sec on nex_swarm_init schema")
	}

	// 2. End-to-end MCP Executor test for nex_swarm_init + nex_budget_transfer + nex_steer!
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	token := "nx456-mcp-test-token"
	exec := &Executor{Swarms: mgr, Token: token}
	callSigned := func(convID, tool string, args map[string]any) CallResult {
		t.Helper()
		a := make(map[string]any, len(args)+3)
		for k, v := range args {
			a[k] = v
		}
		a[CallerConvField] = convID
		a[CallerStepField] = 1
		a[CallerSigField] = SignCaller(token, convID, 1, tool)
		return exec.Execute(context.Background(), tool, a)
	}

	coordConv := "conv-mcp-coord"
	initRes := callSigned(coordConv, "nex_swarm_init", map[string]any{
		"title":                        "MCP NX456 Swarm",
		"goal_purpose":                 "Test MCP nex_budget_transfer, nex_steer, and AllowPrefixStealAfterSec",
		"allow_prefix_steal_after_sec": 45,
		"constitutional_l0":            "Immutable L0 MCP Constitution",
		"recursion_policy": map[string]any{
			"max_depth":               3,
			"allow_parallel_branches": true,
		},
		"tree_budget": map[string]any{
			"max_tokens": 10000,
		},
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %+v", initRes)
	}
	snap, ok := initRes.StructuredContent.(*swarm.SwarmSnapshot)
	if !ok || snap == nil {
		t.Fatalf("unexpected init StructuredContent: %T", initRes.StructuredContent)
	}
	if snap.AllowPrefixStealAfterSec != 45 || snap.ConstitutionalL0 != "Immutable L0 MCP Constitution" {
		t.Fatalf("expected AllowPrefixStealAfterSec=45 & ConstitutionalL0 set, got %d / %q",
			snap.AllowPrefixStealAfterSec, snap.ConstitutionalL0)
	}
	sid := snap.SwarmID

	// Spawn worker, verifier, broker, and operator.
	w1, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, CapabilityTags: []string{"go"}, Brief: "MCP worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, Brief: "MCP verifier",
	})
	if err != nil {
		t.Fatal(err)
	}
	broker1, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "broker1", Role: swarm.RoleBroker, Brief: "MCP broker",
	})
	if err != nil {
		t.Fatal(err)
	}
	op1, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "op1", Role: swarm.RoleOperator, Brief: "MCP operator",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Sprout two real nested child swarms cA and cB under w1 to exercise subtree-scoped MCP transfers.
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_mcp_parent", Purpose: "Parent task", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_mcp_parent", Assignee: "w1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	cA, err := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title: "Child A", GoalPurpose: "Branch A", CoordinatorConvID: w1.ConversationID,
		ParentSwarmID: sid, ParentTaskName: "t_mcp_parent",
	})
	if err != nil {
		t.Fatal(err)
	}
	cB, err := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title: "Child B", GoalPurpose: "Branch B", CoordinatorConvID: w1.ConversationID,
		ParentSwarmID: sid, ParentTaskName: "t_mcp_parent",
	})
	if err != nil {
		t.Fatal(err)
	}
	cABroker, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: cA.SwarmID, CallerConvID: w1.ConversationID, Name: "ca-broker", Role: swarm.RoleBroker, Brief: "Child A broker",
	})
	if err != nil {
		t.Fatal(err)
	}

	// --- nex_budget_transfer via MCP ---
	// Denied for worker & verifier!
	if r := callSigned(w1.ConversationID, "nex_budget_transfer", map[string]any{
		"swarm_id": sid, "action": "transfer", "from_swarm_id": sid, "to_swarm_id": cA.SwarmID, "amount": 500,
	}); !r.IsError || !strings.Contains(r.Content[0].Text, "unauthorized") {
		t.Fatalf("expected worker denied nex_budget_transfer, got %+v", r)
	}
	if r := callSigned(v1.ConversationID, "nex_budget_transfer", map[string]any{
		"swarm_id": sid, "action": "status",
	}); !r.IsError || !strings.Contains(r.Content[0].Text, "unauthorized") {
		t.Fatalf("expected verifier denied nex_budget_transfer, got %+v", r)
	}

	// Root broker transfers 4000 tokens root -> cA (auto-routed without explicit swarm_id) -> succeeds!
	txRes := callSigned(broker1.ConversationID, "nex_budget_transfer", map[string]any{
		"action":        "transfer",
		"from_swarm_id": sid,
		"to_swarm_id":   cA.SwarmID,
		"amount":        4000,
		"reason":        "allocate branch A",
	})
	if txRes.IsError {
		t.Fatalf("broker nex_budget_transfer failed: %+v", txRes)
	}
	if !strings.Contains(txRes.Content[0].Text, "conservation=true") || !strings.Contains(txRes.Content[0].Text, "signed=true") {
		t.Fatalf("unexpected transfer text: %s", txRes.Content[0].Text)
	}

	// Subtree escape via MCP: child A broker (auto-routed via lineage.go Step 3) MUST NOT pull from root or drain sibling cB!
	if r := callSigned(cABroker.ConversationID, "nex_budget_transfer", map[string]any{
		"action":        "transfer",
		"from_swarm_id": sid,
		"to_swarm_id":   cA.SwarmID,
		"amount":        500,
	}); !r.IsError || !strings.Contains(r.Content[0].Text, "unauthorized") {
		t.Fatalf("expected child broker denied pulling from root via MCP, got %+v", r)
	}
	if r := callSigned(cABroker.ConversationID, "nex_budget_transfer", map[string]any{
		"action":        "reclaim",
		"from_swarm_id": cB.SwarmID,
		"to_swarm_id":   cA.SwarmID,
	}); !r.IsError || !strings.Contains(r.Content[0].Text, "unauthorized") {
		t.Fatalf("expected child broker denied draining sibling cB via MCP reclaim, got %+v", r)
	}
	if r := callSigned(w1.ConversationID, "nex_budget_transfer", map[string]any{
		"swarm_id":    cA.SwarmID,
		"action":      "transfer",
		"to_swarm_id": cA.SwarmID,
		"amount":      500,
	}); !r.IsError {
		t.Fatalf("expected child coordinator denied omitted-from self-pull via MCP, got %+v", r)
	}

	// Over-budget transfer (7000 > 6000 remaining) fails closed!
	if r := callSigned(op1.ConversationID, "nex_budget_transfer", map[string]any{
		"action":        "transfer",
		"from_swarm_id": sid,
		"to_swarm_id":   cB.SwarmID,
		"amount":        7000,
	}); !r.IsError || !strings.Contains(r.Content[0].Text, "conservation") {
		t.Fatalf("expected conservation error on over-budget MCP transfer, got %+v", r)
	}

	// Reclaim & status via MCP.
	recRes := callSigned(op1.ConversationID, "nex_budget_transfer", map[string]any{
		"swarm_id":      sid,
		"action":        "reclaim",
		"from_swarm_id": cA.SwarmID,
		"to_swarm_id":   sid,
		"amount":        1500,
		"reason":        "reclaim unused",
	})
	if recRes.IsError {
		t.Fatalf("operator nex_budget_transfer reclaim failed: %+v", recRes)
	}
	stRes := callSigned(coordConv, "nex_budget_transfer", map[string]any{
		"swarm_id": sid,
		"action":   "status",
	})
	if stRes.IsError {
		t.Fatalf("coordinator nex_budget_transfer status failed: %+v", stRes)
	}
	bStatus, ok := stRes.StructuredContent.(*swarm.BudgetTransferResult)
	if !ok || !bStatus.ConservationOK || !bStatus.ReceiptChainOK || bStatus.ChildGrantsTotal != 2500 {
		t.Fatalf("unexpected budget status: %+v", stRes.StructuredContent)
	}

	// --- nex_steer via MCP ---
	// L0 constitutional lock MUST fail closed!
	if r := callSigned(coordConv, "nex_steer", map[string]any{
		"swarm_id": sid,
		"action":   "set",
		"layer":    0,
		"op":       "replace",
		"content":  "bypass L0",
	}); !r.IsError || !strings.Contains(r.Content[0].Text, "constitutional") {
		t.Fatalf("expected ErrConstitutionalLock on L0 nex_steer, got %+v", r)
	}

	// Worker denied nex_steer set!
	if r := callSigned(w1.ConversationID, "nex_steer", map[string]any{
		"swarm_id": sid,
		"action":   "set",
		"layer":    2,
		"content":  "worker sneak",
	}); !r.IsError {
		t.Fatalf("expected worker denied nex_steer set, got %+v", r)
	}

	// Coordinator sets L1 + L3 (snake_case selector), Operator sets L2, compose for w1, then revoke!
	if r := callSigned(coordConv, "nex_steer", map[string]any{
		"swarm_id":     sid,
		"action":       "set",
		"directive_id": "mcp-l1",
		"layer":        1,
		"op":           "append",
		"priority":     10,
		"content":      "Always cite file:line.",
	}); r.IsError {
		t.Fatalf("nex_steer set mcp-l1 failed: %+v", r)
	}
	if r := callSigned(op1.ConversationID, "nex_steer", map[string]any{
		"swarm_id":     sid,
		"action":       "set",
		"directive_id": "mcp-l3-go",
		"layer":        3,
		"op":           "replace",
		"priority":     5,
		"selector": map[string]any{
			"roles": []string{"worker"},
			"tags":  []string{"go"},
		},
		"content": "Zero new go.mod deps.",
	}); r.IsError {
		t.Fatalf("nex_steer set mcp-l3-go failed: %+v", r)
	}

	compRes := callSigned(coordConv, "nex_steer", map[string]any{
		"swarm_id": sid,
		"action":   "compose",
		"member":   "w1",
	})
	if compRes.IsError {
		t.Fatalf("nex_steer compose failed: %+v", compRes)
	}
	sr, ok := compRes.StructuredContent.(*swarm.SteerResult)
	if !ok || len(sr.Layers) != 2 || sr.Layers[0].DirectiveID != "mcp-l1" || sr.Layers[1].DirectiveID != "mcp-l3-go" {
		t.Fatalf("unexpected composed MCP layers: %+v", sr)
	}

	if r := callSigned(coordConv, "nex_steer", map[string]any{
		"swarm_id":     sid,
		"action":       "revoke",
		"directive_id": "mcp-l3-go",
	}); r.IsError {
		t.Fatalf("nex_steer revoke failed: %+v", r)
	}
	compAfter := callSigned(coordConv, "nex_steer", map[string]any{
		"swarm_id": sid,
		"action":   "compose",
		"member":   "w1",
	})
	if compAfter.IsError {
		t.Fatalf("nex_steer compose after revoke failed: %+v", compAfter)
	}
	srAfter, ok := compAfter.StructuredContent.(*swarm.SteerResult)
	if !ok || len(srAfter.Layers) != 1 || srAfter.Layers[0].DirectiveID != "mcp-l1" {
		t.Fatalf("expected only mcp-l1 after revoking mcp-l3-go, got %+v", srAfter)
	}
	listRes := callSigned(coordConv, "nex_steer", map[string]any{
		"swarm_id": sid,
		"action":   "list",
	})
	if listRes.IsError {
		t.Fatalf("nex_steer list failed: %+v", listRes)
	}
}
