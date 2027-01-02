package swarm

import (
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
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

func TestReviewShadowPreservesCoordinatorFocus(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "")
	t.Setenv("NECTERE_COGITAMUS_TAPER", "")
	s := &SwarmSnapshot{Planner: PlannerCogitamus, NexumPlanHead: "revision", Tasks: map[string]*TaskRecord{}}
	var branches []cogitamus.Branch
	for i, names := range []string{"", "", "", "", "", "", "", "abcd", "abe", "cdf", "g"} {
		name := string(rune('a' + i))
		task := &TaskRecord{Name: name, PlanRegistered: true}
		for _, r := range names {
			task.PendingDeps = append(task.PendingDeps, PendingTaskDep{TaskName: string(r)})
		}
		s.Tasks[name] = task
		branches = append(branches, dependencyBranch(task))
	}
	base, err := cogitamus.ReviewFocus(t.Context(), branches)
	if err != nil {
		t.Fatal(err)
	}
	_, shadow, ok := cogitamus.ReviewShadow(branches, base)
	if !ok || shadow.After <= shadow.Before {
		t.Fatalf("expected alternative: %v %+v", base, shadow)
	}
	if got := PlanReviewFocus(t.Context(), s); !slices.Equal(got, base) {
		t.Fatalf("shadow leaked %v vs %v", got, base)
	}
}
