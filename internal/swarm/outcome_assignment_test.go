package swarm

import (
	"strings"
	"testing"
)

func TestOutcomeShowsOutstandingAssignment(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	task := &TaskRecord{Name: "fix", Status: TaskStatusUnclaimed}
	s := &SwarmSnapshot{SwarmID: "test", Status: SwarmStatusActive, TaskOrder: []string{"fix"}, Tasks: map[string]*TaskRecord{"fix": task}, Members: map[string]*MemberRecord{}}
	read := func() Outcome { return BuildOutcome(s, ComputeEffectiveTaskStats(s)) }
	if got := read(); got.Work == "blocked" {
		t.Fatal("changed legacy fallback")
	}
	s.GuidedReview = true
	first := read()
	if first.Work != "blocked" || !strings.Contains(first.Summary, "independent verifier") || first.AttentionCount != 0 {
		t.Fatal(first)
	}
	s.Members["backup"] = &MemberRecord{Role: RoleVerifier, State: MemberStateWaiting}
	if got := read(); got.Work == "blocked" || got.ViewToken == first.ViewToken {
		t.Fatal(got)
	}
	s.RequireStrictCrossFamily = true
	if got := read(); got.Work != "blocked" || !strings.Contains(got.Summary, "2 verifiers") {
		t.Fatal(got)
	}
	s.DefaultWitnessCount = 1
	if got := read(); got.Work == "blocked" {
		t.Fatal("explicit count overridden by strategy defaults", got)
	}
	s.RequireStrictCrossFamily = false
	task.RequiredWitnesses = []string{"review"}
	if got := read(); got.Work != "blocked" || !strings.Contains(got.Summary, "@review") {
		t.Fatal(got)
	}
	s.Members["review"] = &MemberRecord{Role: RoleVerifier, State: MemberStateWaiting}
	task.RequiredAgent = "cross-repo-conductor"
	if got := read(); got.Work != "blocked" || !strings.Contains(got.Summary, task.RequiredAgent) {
		t.Fatal(got)
	}
	s.Members["helper"] = &MemberRecord{Role: RoleWorker, State: MemberStateWaiting, Agent: task.RequiredAgent}
	if got := read(); got.Work == "blocked" {
		t.Fatal(got)
	}
	s.Members["review"].State = MemberStateKilled
	if got := read(); got.Work != "blocked" || !strings.Contains(got.Summary, "@review") {
		t.Fatal(got)
	}
	task.Status = TaskStatusActive
	if got := read(); strings.Contains(got.Summary, "@review") {
		t.Fatal("enrollment check leaked into active lease")
	}
}
