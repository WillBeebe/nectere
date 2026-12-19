package mcp

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestCogitamusInit(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_REFINER_MODEL", "")
	h := newMCPTestHarness(t)
	const conv = "conv-planner"
	res := h.mustCall(t, conv, "nex_swarm_init", map[string]any{
		"title": "Water quality", "goal_purpose": "Compare monthly river samples and design a quality dashboard",
		"planner": "cogitamus", "guided_review": true,
	})
	s := res.StructuredContent.(*swarm.SwarmSnapshot)
	if s.Planner != swarm.PlannerCogitamus || s.RefinePlan || s.RefinementPasses != 0 || len(s.Tasks) < 2 ||
		s.NexumGoalID == s.NexumPlanHead || !strings.Contains(firstTextBlock(res.Content), s.NexumPlanHead) {
		t.Fatal("MCP omitted the signed task graph")
	}
	withRefinement := h.mustCall(t, "conv-refine", "nex_swarm_init", map[string]any{
		"title": "Rainfall", "goal_purpose": "Measure rainfall", "planner": "cogitamus",
		"refine_plan": true, "refinement_passes": 5,
	})
	if got := withRefinement.StructuredContent.(*swarm.SwarmSnapshot); !got.RefinePlan || got.RefinementPasses != 5 {
		t.Fatal("missing refinement pass limit")
	}
	for _, args := range []map[string]any{
		{"planner": "other"}, {"refine_plan": true}, {"planner": "cogitamus", "host_peer": "peer"},
		{"planner": "cogitamus", "refine_plan": "maybe"},
		{"planner": "cogitamus", "refinement_passes": 2},
		{"planner": "cogitamus", "refine_plan": true, "refinement_passes": 0},
		{"planner": "cogitamus", "refine_plan": true, "refinement_passes": nil},
		{"planner": "cogitamus", "refine_plan": true, "refinement_passes": 6},
		{"planner": "cogitamus", "refine_plan": true, "refinement_passes": 1.5},
	} {
		args["goal_purpose"] = "Test planner options"
		if _, err := BuildInitSwarmRequest(args, "another-conv", ""); err == nil {
			t.Errorf("accepted invalid options %v", args)
		}
	}
}
