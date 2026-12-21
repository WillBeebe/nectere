package mcp

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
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

func TestMCPLocalRootPlannerDefault(t *testing.T) {
	h := newMCPTestHarness(t)
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "")
	t.Setenv("NECTERE_COGITAMUS_TAPER", "")
	before := cogitamus.Stats().SwarmGraph
	const goal = "Compare local storage and plan a library catalog"
	const constraints = "Support offline use"
	args := map[string]any{"goal_purpose": goal, "constraints": constraints, "guided_review": true}
	out := h.mustCall(t, "default-plan", "nex_swarm_init", args)
	snap := out.StructuredContent.(*swarm.SwarmSnapshot)
	if snap.Planner != swarm.PlannerCogitamus || len(snap.Tasks) < 2 || snap.NexumGoalID == snap.NexumPlanHead || !strings.Contains(firstTextBlock(out.Content), snap.NexumPlanHead) {
		t.Fatal("missing signed default plan")
	}
	after := cogitamus.Stats().SwarmGraph
	if !strings.Contains(firstTextBlock(out.Content), "Review the dependencies of") || after.Traversals <= before.Traversals || after.SettledPairs+after.ThirdReads <= before.SettledPairs+before.ThirdReads {
		t.Fatalf("missing dependency review from resident readers: before=%+v after=%+v", before, after)
	}
	if snap.Constraints != constraints || !snap.GuidedReview || snap.RefinePlan || snap.RefinementPasses != 0 || len(snap.Members) != 1 {
		t.Fatal("planning lost constraints, changed review, or launched workers")
	}
	for _, task := range snap.Tasks {
		if !task.ReadOnly || len(task.OwnedPaths) > 0 || task.HeavyCompute || task.Assignee != "" || !task.PlanRegistered {
			t.Fatalf("unexpected authority or unregistered assignment for %q", task.Name)
		}
	}
	proof, err := h.Mgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil || !proof.AllVerified || !proof.GoalPlanVerified || proof.PlanHead != snap.NexumPlanHead {
		t.Fatal("unverified default plan", err)
	}
	retry := h.mustCall(t, "default-plan", "nex_swarm_init", args).StructuredContent.(*swarm.SwarmSnapshot)
	if retry.SwarmID != snap.SwarmID || retry.NexumPlanHead != snap.NexumPlanHead {
		t.Fatal("retry created another plan")
	}
}

func TestMCPManualPlan(t *testing.T) {
	h := newMCPTestHarness(t)
	const conv = "manual-plan"
	const goal = "Check a hand-authored graph"
	s := h.mustCall(t, conv, "nex_swarm_init", map[string]any{"goal_purpose": goal, "planner": "manual"}).StructuredContent.(*swarm.SwarmSnapshot)
	if s.Planner != "" || len(s.Tasks) != 0 || s.RefinePlan {
		t.Fatal("manual planning created work")
	}
	h.mustCall(t, conv, "nex_task_create", map[string]any{"name": "inspect", "purpose": "Review the design", "read_only": true})
	retry := h.mustCall(t, conv, "nex_swarm_init", map[string]any{"goal_purpose": goal}).StructuredContent.(*swarm.SwarmSnapshot)
	if retry.SwarmID != s.SwarmID || retry.Planner != "" || len(retry.Tasks) != 1 || retry.Tasks["inspect"] == nil {
		t.Fatal("omitted planner changed a previously signed manual graph")
	}
	for _, args := range []map[string]any{{"planner": "manual", "refine_plan": true}, {"planner": nil}, {"planner": ""}, {"planner": true}} {
		if _, err := BuildInitSwarmRequest(args, conv, ""); err == nil {
			t.Fatal("accepted malformed planner options", args)
		}
	}
	// Relay calls also use the builder and may specify the host out of band.
	for _, args := range []map[string]any{{"goal": goal}, {"goal": goal, "host_peer": "other"}, {"goal": goal, "planner": "manual", "host_peer": "other"}} {
		req, err := BuildInitSwarmRequest(args, conv, "")
		if err != nil || req.Planner != "" || req.DefaultPlanner {
			t.Fatal("relay inherited local default", args, err)
		}
	}
}
