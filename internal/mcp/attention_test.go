package mcp

import (
	"strings"
	"testing"
)

func TestMCP_DismissAttentionAndStatusListing(t *testing.T) {
	h := newMCPTestHarnessWithLS(t, &tkMCPStubLS{startPrefix: "conv-mcp-attn-", idle: true}, false)
	coordConv := "conv-coord-mcp"
	sid, convs := h.initWithMembers(t, coordConv, "MCP Attention Test", "Verify dismiss_attention and pending attention status output", nil, []map[string]any{
		{"name": "v1", "role": "verifier", "brief": "Voter v1", "start_parked": true},
		{"name": "v2", "role": "verifier", "brief": "Voter v2", "start_parked": true},
	})
	h.runAll(t, sid,
		stepMCP{coordConv, "nex_accord_open", map[string]any{"gate_id": "slate_s1_public", "purpose": "Pick option", "voters": []string{"v1", "v2"}, "auto_resolve": false, "options": []map[string]any{{"id": "opt_a", "title": "Option A"}, {"id": "opt_b", "title": "Option B"}}}},
		stepMCP{convs["v1"], "nex_accord_vote", map[string]any{"gate_id": "slate_s1_public", "option_id": "opt_a", "rationale": "Vote A"}},
		stepMCP{convs["v2"], "nex_accord_vote", map[string]any{"gate_id": "slate_s1_public", "option_id": "opt_b", "rationale": "Vote B"}},
		stepMCP{coordConv, "nex_accord_resolve", map[string]any{"gate_id": "slate_s1_public"}},
	)
	h.mustText(t, coordConv, "nex_swarm_status", map[string]any{"swarm_id": sid}, "### Pending Attention", "accord-deadlock-slate_s1_public-")

	cur, _ := h.Mgr.GetSwarm(sid)
	var evID string
	for _, ev := range cur.Attention {
		if ev.Pending && ev.Kind == "accord_deadlocked" {
			evID = ev.ID
			break
		}
	}
	if evID == "" {
		t.Fatalf("missing pending accord_deadlocked event")
	}

	h.mustText(t, coordConv, "nex_worker_manage", map[string]any{
		"swarm_id": sid, "action": "dismiss_attention", "event_id": evID, "reason": "Superseded by slate_s2_sealed",
	}, evID)
	if statusAfter := h.mustCall(t, coordConv, "nex_swarm_status", map[string]any{"swarm_id": sid}); strings.Contains(statusAfter.Content[0].Text, "### Pending Attention") {
		t.Fatalf("expected Pending Attention section cleared after dismissal:\n%s", statusAfter.Content[0].Text)
	}
}
