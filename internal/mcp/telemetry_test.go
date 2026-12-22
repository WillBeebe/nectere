package mcp

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestExecuteTelemetry_SuccessErrorAndClosedVocab(t *testing.T) {
	mgr := newMCPTestHarness(t).Mgr
	before := telemetry.Default().MCP.Snapshot()
	unauthExec := &Executor{Swarms: mgr, Token: "test-token"}
	nilMgrExec := &Executor{}
	exec := &Executor{Swarms: mgr, AllowUnverified: true}

	const missingSwarm = "swm-20261207-000000-deadbeef"
	for _, tc := range []struct {
		ex   *Executor
		tool string
		args map[string]any
		err  bool
	}{
		{unauthExec, "nex_swarm_init", map[string]any{"goal_purpose": "Unauthorized init"}, true},
		{nilMgrExec, "mcp_nectere_nex_swarm_status", map[string]any{}, true},
		{exec, "nex_swarm_init", map[string]any{"title": "Telemetry Test Swarm", "goal_purpose": "Verify MCP execute telemetry", "caller_conv_id": "conv-coord-1"}, false},
		{exec, "secret_customer_repo", map[string]any{"caller_conv_id": "conv-coord-1"}, true},
		{exec, "/etc/passwd", map[string]any{"caller_conv_id": "conv-coord-1"}, true},
		{exec, "nex_swarm_status", map[string]any{"swarm_id": missingSwarm}, true},
	} {
		if res := tc.ex.Execute(context.Background(), tc.tool, tc.args); res.IsError != tc.err {
			t.Fatalf("%s IsError=%t, want %t (%+v)", tc.tool, res.IsError, tc.err, res)
		}
	}

	panicked := false
	func() {
		defer func() { panicked = recover() != nil }()
		var nilExec *Executor
		_ = nilExec.Execute(context.Background(), "nex_board_read", nil)
	}()
	if !panicked {
		t.Fatal("expected nil Executor.Execute to panic")
	}

	after := telemetry.Default().MCP.Snapshot()
	if after.TotalCalls-before.TotalCalls != 7 || after.TotalErrors-before.TotalErrors != 6 || after.Latency.Count-before.Latency.Count != 7 {
		t.Fatalf("unexpected totals delta: before=%+v after=%+v", before, after)
	}
	for tool, want := range map[string][3]uint64{
		"nex_swarm_init":   {2, 1, 2},
		"nex_swarm_status": {2, 2, 2},
		"other":            {2, 2, 2},
	} {
		if c, e, l := after.ByTool[tool].Calls-before.ByTool[tool].Calls,
			after.ByTool[tool].Errors-before.ByTool[tool].Errors,
			after.ByTool[tool].Latency.Count-before.ByTool[tool].Latency.Count; c != want[0] || e != want[1] || l != want[2] {
			t.Fatalf("%s delta = (%d,%d,%d), want %v", tool, c, e, l, want)
		}
	}
	for cls, want := range map[string]uint64{"permission_denied": 1, "unavailable": 1, "not_found": 3, "internal": 1} {
		if got := after.ErrorClasses[cls] - before.ErrorClasses[cls]; got != want {
			t.Fatalf("ErrorClasses[%s] delta = %d, want %d", cls, got, want)
		}
	}

	raw, err := json.Marshal(after)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	for _, forbidden := range []string{"secret_customer_repo", "/etc/passwd", missingSwarm, "Telemetry Test Swarm", "conv-coord-1"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("telemetry snapshot leaked %q: %s", forbidden, raw)
		}
	}
}

func TestExecuteTelemetry_DisabledEnv(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "1")
	before := telemetry.Default().MCP.Snapshot()
	_ = (&Executor{}).Execute(context.Background(), "nex_swarm_status", nil)
	if after := telemetry.Default().MCP.Snapshot(); after.TotalCalls != before.TotalCalls || after.TotalErrors != before.TotalErrors {
		t.Fatalf("expected disabled telemetry unchanged, before=%+v after=%+v", before, after)
	}
}

func TestFirstTextBlock(t *testing.T) {
	for _, tc := range []struct {
		in   []ContentBlock
		want string
	}{
		{nil, ""},
		{[]ContentBlock{{Type: "image", Text: "ignored"}, {Type: "text", Text: "   "}, {Type: "text", Text: "Error: task not found"}, {Type: "text", Text: "second"}}, "Error: task not found"},
		{[]ContentBlock{{Text: "implicit text"}}, "implicit text"},
	} {
		if got := firstTextBlock(tc.in); got != tc.want {
			t.Fatalf("firstTextBlock(%+v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
