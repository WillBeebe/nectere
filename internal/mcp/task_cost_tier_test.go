package mcp

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestMCPTaskCostTierRouting(t *testing.T) {
	const acceptance = "Verify authorization checks, authentication protocol, signature enforcement and access control."
	for _, tc := range []struct {
		name, mode, single, batch string
		cap                       int
	}{
		{"resident", "", "critical", "critical", 0},
		{"capped", "", "complex", "complex", 3},
		{"shadow", "shadow", "standard", "trivial", 0},
		{"legacy", "0", "standard", "trivial", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", tc.mode)
			h := newMCPTestHarness(t)
			const coord = "cost-tier-coordinator"
			options := map[string]any{
				// Q8 enables StartRoutingEnabled by default (which suppresses cost_router);
				// disable start-routing here to exercise resident cogitamus cost_router tiers.
				"dynamic_model_policy": map[string]any{"start_routing_enabled": false},
			}
			if tc.cap != 0 {
				options["recursion_policy"] = map[string]any{"max_depth": 3, "max_cost_tier_rank": tc.cap}
			}
			h.init(t, coord, "Task tiers", "Review proposed changes", options)
			single := h.mustText(t, coord, "nex_task_create", map[string]any{
				"name": "helper", "purpose": "Small helper update", "acceptance_criteria": acceptance,
			}, fmt.Sprintf("cost_tier=%q", tc.single))
			if got := single.StructuredContent.(*swarm.TaskRecord).CostTier; got != tc.single {
				t.Fatalf("single: got %q, want %q", got, tc.single)
			}
			if tc.single != "standard" && strings.Contains(firstTextBlock(single.Content), `cost_tier="standard"`) {
				t.Fatal("single advisory reported the old heuristic")
			}
			batch := h.mustText(t, coord, "nex_task_create", map[string]any{"tasks": []map[string]any{
				{"name": "scout", "purpose": "Scan repository layout", "cost_tier": "auto", "acceptance_criteria": acceptance},
				{"name": "manual", "purpose": "Scan repository layout", "cost_tier": "standard", "acceptance_criteria": acceptance},
			}}, fmt.Sprintf("cost_tier=%q", tc.batch))
			// Spoofing internal-only auto_cost_tier over MCP must be rejected by strict schema validation.
			h.assertErr(t, coord, "nex_task_create", map[string]any{"tasks": []map[string]any{
				{"name": "spoof", "purpose": "Scan repository layout", "cost_tier": "standard", "acceptance_criteria": acceptance, "auto_cost_tier": true},
			}}, `unknown key "auto_cost_tier"`)
			out := batch.StructuredContent.(map[string]any)
			records := out["tasks"].([]*swarm.TaskRecord)
			if len(records) != 2 || records[0].CostTier != tc.batch || records[1].CostTier != swarm.CostTierStandard {
				t.Fatalf("unexpected batch tiers: %+v", records)
			}
			key := "auto_" + tc.batch + "_tasks"
			if tc.batch == swarm.CostTierTrivial {
				key = "suggested_lite_tasks"
			} else if out["suggested_lite_tasks"] != nil || strings.Contains(firstTextBlock(batch.Content), `cost_tier="trivial"`) {
				t.Fatal("batch advisory reported the old heuristic")
			}
			if names, _ := out[key].([]string); !slices.Equal(names, []string{"scout"}) || out["auto_standard_tasks"] != nil {
				t.Fatalf("incorrect automatic tasks: %v", out)
			}
		})
	}
}

func TestMCPAutomaticCostTierConcurrencyFloor(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "")
	h := newMCPTestHarness(t)
	const coord = "floor-coordinator"
	h.init(t, coord, "Concurrency", "Review updates", nil)
	result := h.mustText(t, coord, "nex_task_create", map[string]any{
		"name": "patch_helper", "purpose": "Small helper update", "owned_paths": []string{"pkg/**"},
		"capability_tags": []string{"concurrency"},
	}, `cost_tier="complex"`)
	if got := result.StructuredContent.(*swarm.TaskRecord).CostTier; got != swarm.CostTierComplex {
		t.Fatalf("missing concurrency floor on an automatic standard tier: %q", got)
	}
}
