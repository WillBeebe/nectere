package mcp

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestMCP_DismissAttentionAndStatusListing(t *testing.T) {
	h := newMCPTestHarnessWithLS(t, &tkMCPStubLS{startPrefix: "conv-mcp-attn-", idle: true}, false)
	coordConv := "conv-coord-mcp"
	sid, _ := h.initWithMembers(t, coordConv, "MCP Attention Test", "Verify dismiss_attention and pending attention status output", nil, []map[string]any{
		{"name": "v1", "role": "verifier", "brief": "Voter v1", "start_parked": true},
		{"name": "v2", "role": "verifier", "brief": "Voter v2", "start_parked": true},
	})
	h.runAll(t, sid,
		stepMCP{coordConv, "nex_accord_open", map[string]any{"gate_id": "slate_s1_public", "purpose": "Pick option", "voters": []string{"v1", "v2"}, "auto_resolve": false, "options": []map[string]any{{"id": "opt_a", "title": "Option A"}, {"id": "opt_b", "title": "Option B"}}}},
		stepMCP{coordConv, "nex_accord_resolve", map[string]any{"gate_id": "slate_s1_public"}},
	)
	if statusDeadlock := h.mustCall(t, coordConv, "nex_swarm_status", map[string]any{"swarm_id": sid}); strings.Contains(statusDeadlock.Content[0].Text, "### Pending Attention") {
		t.Fatalf("deadlocked accord must not create Pending Attention section:\n%s", statusDeadlock.Content[0].Text)
	}

	const evID = "esc-budget-mcp-1"
	if err := h.Mgr.EmitEscalation(sid, swarm.AttentionEvent{
		ID:      evID,
		Kind:    swarm.EscalationKindBudgetThreshold,
		Summary: "Budget threshold 85% reached",
	}); err != nil {
		t.Fatalf("EmitEscalation: %v", err)
	}
	h.mustText(t, coordConv, "nex_swarm_status", map[string]any{"swarm_id": sid}, "### Pending Attention", evID)

	h.mustText(t, coordConv, "nex_worker_manage", map[string]any{
		"swarm_id": sid, "action": "dismiss_attention", "event_id": evID, "reason": "Approved budget extension",
	}, evID)
	if statusAfter := h.mustCall(t, coordConv, "nex_swarm_status", map[string]any{"swarm_id": sid}); strings.Contains(statusAfter.Content[0].Text, "### Pending Attention") {
		t.Fatalf("expected Pending Attention section cleared after dismissal:\n%s", statusAfter.Content[0].Text)
	}
}
