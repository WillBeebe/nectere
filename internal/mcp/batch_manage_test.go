package mcp

import (
	"strings"
	"testing"
)

// L36: switch_model accepts names[] and swap_stalled_witness accepts swaps[], reporting
// per-item errors without failing the whole batch.
func TestMCP_BatchSwitchModelAndSwapErrors(t *testing.T) {
	h := newMCPTestHarnessWithLS(t, &tkMCPStubLS{startPrefix: "conv-mcp-batch-", idle: true}, false)
	coordConv := "conv-coord-mcp-batch"
	sid, _ := h.initWithMembers(t, coordConv, "MCP Batch Manage", "Batch switch_model and swap_stalled_witness", nil, []map[string]any{
		{"name": "v1", "role": "verifier", "brief": "Verifier v1", "start_parked": true},
		{"name": "v2", "role": "verifier", "brief": "Verifier v2", "start_parked": true},
	})
	h.mustText(t, coordConv, "nex_worker_manage", map[string]any{
		"swarm_id": sid, "action": "switch_model", "model": "flash", "names": []string{"v1", "v2", "missing-member"},
	}, "switched 2/3", "missing-member")
	res := h.call(coordConv, "nex_worker_manage", map[string]any{
		"swarm_id": sid, "action": "swap_stalled_witness", "reason": "batch",
		"swaps": []any{
			map[string]any{"task_name": "nope", "stalled_witness": "v1"},
			map[string]any{"task_name": "t2"},
		},
	})
	if !res.IsError || len(res.Content) == 0 || !strings.Contains(res.Content[0].Text, "failed for all 2 swap(s)") || !strings.Contains(res.Content[0].Text, "swaps[1]") {
		t.Fatalf("expected aggregated batch swap error, got %+v", res)
	}
}
