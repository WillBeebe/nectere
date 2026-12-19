package swarm

import (
	"slices"
	"testing"
)

func TestPlanReviewFocus(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "")
	t.Setenv("NECTERE_COGITAMUS_TAPER", "")
	s := &SwarmSnapshot{Planner: PlannerCogitamus, NexumPlanHead: "head", Tasks: map[string]*TaskRecord{
		"source": {Name: "source", PlanRegistered: true},
		"join":   {Name: "join", PlanRegistered: true, PendingDeps: []PendingTaskDep{{TaskName: "source"}}},
	}}
	if got := PlanReviewFocus(t.Context(), s); !slices.Equal(got, []string{"join"}) {
		t.Fatal(got)
	}
	s.Tasks["source"].PlanRegistered = false
	if got := PlanReviewFocus(t.Context(), s); len(got) != 0 {
		t.Fatal("used unsigned plan", got)
	}
	s.Tasks["source"].PlanRegistered = true
	s.Planner = ""
	if got := PlanReviewFocus(t.Context(), s); len(got) != 0 {
		t.Fatal("changed manual plan", got)
	}
	s.Planner = PlannerCogitamus
	for _, mode := range []string{"shadow", "off"} {
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", mode)
		if got := PlanReviewFocus(t.Context(), s); len(got) != 0 {
			t.Fatal(mode, got)
		}
	}
}
