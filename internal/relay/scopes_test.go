package relay

import (
	"errors"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func TestScopes_AllToolsPlusDashboardLinkClassified(t *testing.T) {
	baseDefs := mcp.ToolDefinitions()
	if len(baseDefs) != 38 {
		t.Fatalf("expected 38 canonical MCP tools, got %d", len(baseDefs))
	}
	appDefs := mcp.AppToolDefinitions()
	if len(appDefs) != len(baseDefs)+1 {
		t.Fatalf("expected canonical MCP tools plus nex_dashboard_link, got %d", len(appDefs))
	}

	var readCount, actionCount, coordCount, blockedCount int
	seen := make(map[string]struct{}, len(appDefs))
	for _, td := range appDefs {
		seen[td.Name] = struct{}{}
		pol, ok := toolPolicies[td.Name]
		if !ok {
			t.Fatalf("tool %q missing from toolPolicies", td.Name)
		}
		switch pol {
		case toolScopeRead:
			readCount++
		case toolScopeActionAware:
			actionCount++
		case toolScopeCoord:
			coordCount++
		case toolScopeHardBlocked:
			blockedCount++
		default:
			t.Fatalf("unexpected policy %v for tool %q", pol, td.Name)
		}
	}
	if len(seen) != len(appDefs) || len(seen) != len(toolPolicies) {
		t.Fatalf("expected one policy per unique app tool, got %d tools and %d policies", len(seen), len(toolPolicies))
	}
	if readCount != 6 || actionCount != 2 || coordCount != 25 || blockedCount != 6 {
		t.Fatalf("unexpected scope counts: read=%d action=%d coord=%d blocked=%d (want 6, 2, 25, 6)",
			readCount, actionCount, coordCount, blockedCount)
	}
}

func TestFilterToolsForScopes(t *testing.T) {
	all := mcp.AppToolDefinitions()

	if got := FilterToolsForScopes(all, nil); len(got) != 0 {
		t.Fatalf("empty scopes should yield 0 tools, got %d", len(got))
	}
	if got := FilterToolsForScopes(all, []string{"unknown:scope"}); len(got) != 0 {
		t.Fatalf("unknown scope should yield 0 tools, got %d", len(got))
	}

	readOnly := FilterToolsForScopes(all, []string{ScopeRead})
	if len(readOnly) != 8 {
		t.Fatalf("mcp:read should yield 8 tools (6 full + 2 action-aware), got %d", len(readOnly))
	}
	readNames := make([]string, len(readOnly))
	for i, td := range readOnly {
		readNames[i] = td.Name
	}
	for _, want := range []string{
		"nex_swarm_status", "nex_board_read", "nex_artifact_read",
		"nex_blackboard_query", "nex_proof_export", "nex_federation_peers",
		"nex_workspace", "nex_worker_manage",
	} {
		if !slices.Contains(readNames, want) {
			t.Fatalf("mcp:read filtered tools missing %q: %v", want, readNames)
		}
	}
	for _, forbid := range []string{"nex_swarm_init", "nex_task_create", "nex_codex", "nex_fari", "nex_scriptum", "nex_decision_eval", "nex_compute", "nex_dashboard_link"} {
		if slices.Contains(readNames, forbid) {
			t.Fatalf("mcp:read must not include %q", forbid)
		}
	}

	coordOnly := FilterToolsForScopes(all, []string{ScopeCoord})
	if len(coordOnly) != len(all)-6 {
		t.Fatalf("mcp:coord should exclude exactly 6 hard-blocked tools, got %d", len(coordOnly))
	}
	for _, td := range coordOnly {
		if td.Name == "nex_decision_eval" || td.Name == "nex_compute" || td.Name == "nex_tool_discover" || td.Name == "nex_inbox" || td.Name == "nex_continuity" || td.Name == "nex_dashboard_link" {
			t.Fatalf("hard-blocked tool %q leaked into FilterToolsForScopes", td.Name)
		}
	}
}

func TestAuthorizeToolCall(t *testing.T) {
	fullRead := []string{
		"nex_swarm_status", "nex_board_read", "nex_artifact_read",
		"nex_blackboard_query", "nex_proof_export", "nex_federation_peers",
	}
	mutating := []string{
		"nex_swarm_init", "nex_worker_spawn", "nex_task_create", "nex_task_claim",
		"nex_work_report", "nex_witness_review", "nex_task_resolve", "nex_task_mutate",
		"nex_accord_open", "nex_accord_propose", "nex_accord_vote", "nex_accord_resolve",
		"nex_accord_attest", "nex_board_post", "nex_wait", "nex_blackboard_put",
		"nex_accord_promote", "nex_external_effect", "nex_budget_transfer", "nex_steer",
		"nex_verify_run", "nex_swarm_join", "nex_codex", "nex_fari", "nex_scriptum",
	}
	hardBlocked := []string{"nex_decision_eval", "nex_compute", "nex_tool_discover", "nex_inbox", "nex_continuity", "nex_dashboard_link"}

	for _, name := range fullRead {
		if err := AuthorizeToolCall([]string{ScopeRead}, name, nil); err != nil {
			t.Fatalf("mcp:read should allow %q: %v", name, err)
		}
		if err := AuthorizeToolCall([]string{ScopeCoord}, name, nil); err != nil {
			t.Fatalf("mcp:coord should allow %q: %v", name, err)
		}
		if err := AuthorizeToolCall(nil, name, nil); !errors.Is(err, ErrInsufficientScope) {
			t.Fatalf("empty scopes should fail %q with ErrInsufficientScope, got %v", name, err)
		}
	}

	for _, name := range mutating {
		if err := AuthorizeToolCall([]string{ScopeRead}, name, nil); !errors.Is(err, ErrInsufficientScope) {
			t.Fatalf("mcp:read should deny %q with ErrInsufficientScope, got %v", name, err)
		}
		if err := AuthorizeToolCall([]string{ScopeCoord}, name, nil); err != nil {
			t.Fatalf("mcp:coord should allow %q: %v", name, err)
		}
	}

	// Action-aware checks for nex_workspace & nex_worker_manage.
	if err := AuthorizeToolCall([]string{ScopeRead}, "nex_workspace", map[string]any{"action": "status"}); err != nil {
		t.Fatalf("mcp:read should allow nex_workspace(status): %v", err)
	}
	if err := AuthorizeToolCall([]string{ScopeRead}, "nex_workspace", map[string]any{"Action": " STATUS "}); err != nil {
		t.Fatalf("mcp:read should allow case-insensitive nex_workspace(STATUS): %v", err)
	}
	for _, badArgs := range []map[string]any{
		nil,
		{},
		{"action": "join"},
		{"action": "claim"},
		{"action": "message"},
		{"action": "read"},
		{"action": 123},
		{"action": "status", "Action": "join"},
	} {
		if err := AuthorizeToolCall([]string{ScopeRead}, "nex_workspace", badArgs); !errors.Is(err, ErrInsufficientScope) {
			t.Fatalf("mcp:read should deny nex_workspace(%v), got %v", badArgs, err)
		}
		if err := AuthorizeToolCall([]string{ScopeCoord}, "nex_workspace", badArgs); err != nil {
			t.Fatalf("mcp:coord should allow nex_workspace(%v), got %v", badArgs, err)
		}
	}

	if err := AuthorizeToolCall([]string{ScopeRead}, "nex_worker_manage", map[string]any{"action": "models"}); err != nil {
		t.Fatalf("mcp:read should allow nex_worker_manage(models): %v", err)
	}
	for _, badArgs := range []map[string]any{
		nil,
		{"action": "kill"},
		{"action": "finish"},
		{"action": "switch_model"},
		{"action": "models", "Action": "kill"},
	} {
		if err := AuthorizeToolCall([]string{ScopeRead}, "nex_worker_manage", badArgs); !errors.Is(err, ErrInsufficientScope) {
			t.Fatalf("mcp:read should deny nex_worker_manage(%v), got %v", badArgs, err)
		}
		if err := AuthorizeToolCall([]string{ScopeCoord}, "nex_worker_manage", badArgs); err != nil {
			t.Fatalf("mcp:coord should allow nex_worker_manage(%v), got %v", badArgs, err)
		}
	}

	// Hard-blocked tools (including prefixed MCP tool names).
	for _, name := range append(hardBlocked, "mcp_nectere_nex_decision_eval", "mcp_nectere_nex_compute", "mcp_nectere_nectere_nex_dashboard_link") {
		if err := AuthorizeToolCall([]string{ScopeRead, ScopeCoord}, name, nil); !errors.Is(err, ErrToolHardBlocked) {
			t.Fatalf("hard-blocked tool %q must fail with ErrToolHardBlocked, got %v", name, err)
		}
	}

	// Prefix normalization cannot bypass scope checks.
	if err := AuthorizeToolCall([]string{ScopeRead}, "mcp_nectere_nex_swarm_init", nil); !errors.Is(err, ErrInsufficientScope) {
		t.Fatalf("prefixed mutating tool must fail under mcp:read, got %v", err)
	}

	// Unknown tool fails closed.
	if err := AuthorizeToolCall([]string{ScopeCoord}, "nex_nonexistent_tool", nil); !errors.Is(err, ErrUnknownTool) {
		t.Fatalf("unknown tool must fail closed with ErrUnknownTool, got %v", err)
	}
}
