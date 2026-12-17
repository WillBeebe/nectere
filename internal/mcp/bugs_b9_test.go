package mcp

import (
	"strings"
	"testing"
)

func TestB9_MCPQueueEmptyWordingWhenOtherReadyTasksRemain(t *testing.T) {
	t.Parallel()
	h := newMCPTestHarness(t)
	coordConv := "conv-b9-coord"
	sid := h.init(t, coordConv, "B9 QueueEmpty Wording", "Clarify eligible vs total ready tasks", nil).SwarmID

	h.mustCall(t, coordConv, "nex_task_create", map[string]any{
		"tasks": []map[string]any{
			{"name": "lane_1", "purpose": "L1", "witnesses": []string{"ver-1"}},
			{"name": "other_1", "purpose": "Other", "witnesses": []string{"ver-1"}},
		},
	})
	convs := h.spawnMap(t, coordConv, sid, map[string]any{"witness_pool": []string{"ver-1"}}, []map[string]any{
		{"name": "ver-1", "role": "verifier", "brief": "Verify"},
		{"name": "dev-1", "role": "worker", "brief": "Execute lane"},
	})
	dev1Conv := convs["dev-1"]

	h.mustCall(t, dev1Conv, "nex_task_claim", map[string]any{"task_name": "lane_1"})
	rep := h.mustText(t, dev1Conv, "nex_work_report", map[string]any{
		"task_name": "lane_1", "content": "done", "summary": "done",
		"claim_next_ready": true, "task_prefix": "lane_",
	}, "no eligible ready tasks for this caller/filter")
	if strings.Contains(rep.Content[0].Text, "no unclaimed ready tasks") {
		t.Fatalf("contradictory queue_empty wording alongside Remaining ready_tasks: %s", rep.Content[0].Text)
	}
	if !strings.Contains(rep.Content[0].Text, "Remaining ready_tasks (1): other_1") {
		t.Fatalf("expected Remaining ready_tasks listing other_1, got: %s", rep.Content[0].Text)
	}

	claim := h.mustText(t, dev1Conv, "nex_task_claim", map[string]any{
		"next_ready": true, "task_prefix": "lane_",
	}, "No eligible ready unclaimed tasks")
	if !strings.Contains(claim.Content[0].Text, "1 other ready task(s) remain") {
		t.Fatalf("expected direct claim wording mentioning 1 other ready task, got: %s", claim.Content[0].Text)
	}
}
