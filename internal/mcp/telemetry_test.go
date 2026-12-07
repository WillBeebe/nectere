package mcp

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/telemetry"
)

func TestExecuteTelemetry_SuccessErrorAndClosedVocab(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	before := telemetry.Default().MCP.Snapshot()

	// 1. Unverified caller on mutating tool -> permission_denied.
	unauthExec := &Executor{Swarms: mgr, Token: "test-token"}
	res := unauthExec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"goal_purpose": "Unauthorized init",
	})
	if !res.IsError {
		t.Fatalf("expected error for unverified nex_swarm_init, got %+v", res)
	}

	// 2. Nil swarm manager on read-only tool -> unavailable.
	nilMgrExec := &Executor{}
	res = nilMgrExec.Execute(context.Background(), "mcp_nectere_nex_swarm_status", map[string]any{})
	if !res.IsError {
		t.Fatalf("expected error for nil Swarms, got %+v", res)
	}

	// 3. Valid call -> success (no error count increment).
	exec := &Executor{Swarms: mgr, AllowUnverified: true}
	res = exec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"title":          "Telemetry Test Swarm",
		"goal_purpose":   "Verify MCP execute telemetry",
		"caller_conv_id": "conv-coord-1",
	})
	if res.IsError {
		t.Fatalf("expected nex_swarm_init success, got %+v", res)
	}

	// 4. Unknown/PII-like tool names -> collapsed strictly to "other" + not_found.
	res = exec.Execute(context.Background(), "secret_customer_repo", map[string]any{
		"caller_conv_id": "conv-coord-1",
	})
	if !res.IsError {
		t.Fatalf("expected error for unknown tool, got %+v", res)
	}
	res = exec.Execute(context.Background(), "/etc/passwd", map[string]any{
		"caller_conv_id": "conv-coord-1",
	})
	if !res.IsError {
		t.Fatalf("expected error for path-like tool, got %+v", res)
	}

	// 5. Missing/non-existent swarm ID -> not_found without leaking swarmID.
	const missingSwarm = "swm-20261207-000000-deadbeef"
	res = exec.Execute(context.Background(), "nex_swarm_status", map[string]any{
		"swarm_id": missingSwarm,
	})
	if !res.IsError {
		t.Fatalf("expected error for missing swarm, got %+v", res)
	}

	// 6. Panic path -> recorded as "internal" error (never a false success) and re-panics.
	panicked := false
	func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
		}()
		var nilExec *Executor
		_ = nilExec.Execute(context.Background(), "nex_board_read", nil)
	}()
	if !panicked {
		t.Fatal("expected nil Executor.Execute to panic")
	}

	after := telemetry.Default().MCP.Snapshot()
	if got := after.TotalCalls - before.TotalCalls; got != 7 {
		t.Fatalf("TotalCalls delta = %d, want 7", got)
	}
	if got := after.TotalErrors - before.TotalErrors; got != 6 {
		t.Fatalf("TotalErrors delta = %d, want 6", got)
	}
	if got := after.Latency.Count - before.Latency.Count; got != 7 {
		t.Fatalf("Latency.Count delta = %d, want 7", got)
	}

	initCalls := after.ByTool["nex_swarm_init"].Calls - before.ByTool["nex_swarm_init"].Calls
	initErrs := after.ByTool["nex_swarm_init"].Errors - before.ByTool["nex_swarm_init"].Errors
	initLat := after.ByTool["nex_swarm_init"].Latency.Count - before.ByTool["nex_swarm_init"].Latency.Count
	if initCalls != 2 || initErrs != 1 || initLat != 2 {
		t.Fatalf("nex_swarm_init delta = (calls=%d errs=%d lat=%d), want (2, 1, 2)", initCalls, initErrs, initLat)
	}

	statusCalls := after.ByTool["nex_swarm_status"].Calls - before.ByTool["nex_swarm_status"].Calls
	statusErrs := after.ByTool["nex_swarm_status"].Errors - before.ByTool["nex_swarm_status"].Errors
	if statusCalls != 2 || statusErrs != 2 {
		t.Fatalf("nex_swarm_status delta = (calls=%d errs=%d), want (2, 2)", statusCalls, statusErrs)
	}

	otherCalls := after.ByTool["other"].Calls - before.ByTool["other"].Calls
	otherErrs := after.ByTool["other"].Errors - before.ByTool["other"].Errors
	if otherCalls != 2 || otherErrs != 2 {
		t.Fatalf("other delta = (calls=%d errs=%d), want (2, 2)", otherCalls, otherErrs)
	}

	if got := after.ErrorClasses["permission_denied"] - before.ErrorClasses["permission_denied"]; got != 1 {
		t.Fatalf("permission_denied delta = %d, want 1", got)
	}
	if got := after.ErrorClasses["unavailable"] - before.ErrorClasses["unavailable"]; got != 1 {
		t.Fatalf("unavailable delta = %d, want 1", got)
	}
	if got := after.ErrorClasses["not_found"] - before.ErrorClasses["not_found"]; got != 3 {
		t.Fatalf("not_found delta = %d, want 3", got)
	}
	if got := after.ErrorClasses["internal"] - before.ErrorClasses["internal"]; got != 1 {
		t.Fatalf("internal delta = %d, want 1", got)
	}

	raw, err := json.Marshal(after)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	s := string(raw)
	for _, forbidden := range []string{"secret_customer_repo", "/etc/passwd", missingSwarm, "Telemetry Test Swarm", "conv-coord-1"} {
		if strings.Contains(s, forbidden) {
			t.Fatalf("telemetry snapshot leaked %q: %s", forbidden, s)
		}
	}
}

func TestExecuteTelemetry_DisabledEnv(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "1")
	before := telemetry.Default().MCP.Snapshot()
	exec := &Executor{}
	_ = exec.Execute(context.Background(), "nex_swarm_status", nil)
	after := telemetry.Default().MCP.Snapshot()
	if after.TotalCalls != before.TotalCalls || after.TotalErrors != before.TotalErrors {
		t.Fatalf("expected disabled telemetry unchanged, before=%+v after=%+v", before, after)
	}
}

func TestFirstTextBlock(t *testing.T) {
	if got := firstTextBlock(nil); got != "" {
		t.Fatalf("firstTextBlock(nil) = %q, want empty", got)
	}
	blocks := []ContentBlock{
		{Type: "image", Text: "ignored"},
		{Type: "text", Text: "   "},
		{Type: "text", Text: "Error: task not found"},
		{Type: "text", Text: "second"},
	}
	if got := firstTextBlock(blocks); got != "Error: task not found" {
		t.Fatalf("firstTextBlock = %q, want %q", got, "Error: task not found")
	}
	if got := firstTextBlock([]ContentBlock{{Text: "implicit text"}}); got != "implicit text" {
		t.Fatalf("firstTextBlock(implicit) = %q, want %q", got, "implicit text")
	}
}
