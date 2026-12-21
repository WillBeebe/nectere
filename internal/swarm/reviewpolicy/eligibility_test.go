package reviewpolicy

import (
	"math"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestReviewEligibilityAndGradedInput(t *testing.T) {
	task := &model.TaskRecord{Name: "task", Status: model.TaskStatusReported, Assignee: "worker", RequiredWitnesses: []string{"witness"}}
	for _, caller := range []string{"worker", "outsider"} {
		if ValidateAssignment(task, caller) == nil {
			t.Fatalf("admitted %s", caller)
		}
	}
	if err := ValidateAssignment(task, "witness"); err != nil {
		t.Fatal(err)
	}
	task.Status = model.TaskStatusAccepted
	if ValidateAssignment(task, "witness") == nil {
		t.Fatal("accepted task was reviewable")
	}
	if ValidateIdentity("task", "witness", IdentityFacts{Role: model.RolePlanner, RestrictedRole: true, CrossTreeDisjoint: true}) == nil {
		t.Fatal("planner admitted")
	}
	if ValidateIdentity("task", "witness", IdentityFacts{}) == nil {
		t.Fatal("overlapping identity admitted")
	}
	if err := ValidateIdentity("task", "witness", IdentityFacts{CrossTreeDisjoint: true}); err != nil {
		t.Fatal(err)
	}
	for _, score := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -.1, 1.1} {
		if _, _, err := NormalizeGradedInput(GradedInput{Score: score}); err == nil {
			t.Fatalf("accepted invalid score %v", score)
		}
	}
	for _, tc := range []struct {
		in      GradedInput
		want    int
		invalid bool
	}{
		{GradedInput{}, 0, false},
		{GradedInput{TaskVersion: 2, SwarmVersion: 3}, 0, true},
		{GradedInput{SwarmVersion: 2}, 0, true},
		{GradedInput{TaskVersion: 3}, 3, false},
		{GradedInput{SwarmVersion: 3}, 3, false},
		{GradedInput{RequestedVersion: 2, TaskVersion: 3}, 0, true},
		{GradedInput{RequestedVersion: 3, TaskVersion: 3}, 3, false},
		{GradedInput{Severity: " MAJOR "}, 3, false},
		{GradedInput{ChallengeDigest: "digest"}, 3, false},
		{GradedInput{Score: .5}, 3, false},
		{GradedInput{RequestedVersion: 4}, 0, true},
		{GradedInput{Severity: "unknown"}, 0, true},
		{GradedInput{Severity: nex.SeverityBlocking}, 0, true},
		{GradedInput{Severity: nex.SeverityBlocking, Dissent: true}, 3, false},
	} {
		version, _, err := NormalizeGradedInput(tc.in)
		if (err != nil) != tc.invalid || (!tc.invalid && version != tc.want) {
			t.Fatalf("input %+v: version=%d err=%v", tc.in, version, err)
		}
	}
}
