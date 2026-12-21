package swarm

import (
	"slices"
	"testing"
)

func TestGuidedWitnessReworkNeverSubstitutesOrShrinksPins(t *testing.T) {
	t.Setenv(EnvGuidedReview, "1")
	f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
		"rework-guided", "Guided rework", "Keep both independent reviewers", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) })
	worker := f.spawn("implement", RoleWorker, "")
	for _, name := range []string{"alice", "bob", "backup"} {
		f.spawn(name, RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	}
	f.task("edit", "Implement a change", func(r *CreateTaskRequest) { r.Witnesses = []string{"alice", "bob"} })
	selectReviewers := func() ([]string, bool) {
		ls := f.live()
		ls.mu.Lock()
		defer ls.mu.Unlock()
		return f.mgr.selectIndependentReworkWitnessesLocked(ls, ls.aggregate.Task("edit"), worker.Name)
	}
	if wits, ok := selectReviewers(); !ok || len(wits) != 2 {
		t.Fatalf("eligible set lost: %v", wits)
	}
	if _, err := f.mgr.KillMember(t.Context(), f.id, f.coordConv, "bob", false); err != nil {
		t.Fatal(err)
	}
	if wits, ok := selectReviewers(); ok || len(wits) != 0 {
		t.Fatalf("missing pinned reviewer replaced: %v", wits)
	}
}

func TestGuidedReviewDeferredReworkKeepsNamedVerifier(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	f := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true)).initSwarm(
		"deferred-guided", "Guided rework", "Keep the named reviewer through a busy worker", func(r *InitSwarmRequest) {
			r.GuidedReview = true
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(false)
			r.MaxAutoRework = 2
		})
	f.spawn("implement", RoleWorker, "")
	f.spawn("original", RoleVerifier, "", parked)
	f.spawn("alternate", RoleVerifier, "", parked)
	f.tasks(
		CreateTaskRequest{Name: "edit", Purpose: "First change", Witnesses: []string{"original"}},
		CreateTaskRequest{Name: "busy", Purpose: "Next change", Witnesses: []string{"alternate"}},
	)
	f.claim("edit", "implement")
	f.report("implement", "edit", "first attempt")
	f.claim("busy", "implement")
	f.review("original", "edit", true, "regression in first attempt")
	deferRec := f.state().Tasks["edit"]
	if deferRec.Status != TaskStatusUnclaimed || !slices.Equal(deferRec.RequiredWitnesses, []string{"original"}) {
		t.Fatalf("deferred work lost its pin: %s %v", deferRec.Status, deferRec.RequiredWitnesses)
	}
	f.report("implement", "busy", "second change")
	_, err := f.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "edit", Assignee: "implement", Witnesses: []string{"alternate"}})
	requireGuidedBlockedErr(t, err, "policy_weakening_blocked", "original")
	retry := f.claim("edit", "implement")
	if retry.Generation != 2 || !slices.Equal(retry.RequiredWitnesses, []string{"original"}) {
		t.Fatalf("wrong review on retry: generation %d witnesses %v", retry.Generation, retry.RequiredWitnesses)
	}
}

func TestGuidedReviewNestedPolicySurvivesReplay(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	enableClaimJournal(t, StoreBackendSQLite)
	f := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker()).initSwarm(
		"guided-root", "Parent", "Keep the parent policy", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.GuidedReview = true
			r.DefaultWitnessCount = 2
		})
	f.spawn("worker", RoleWorker, "flash-lite", parked)
	f.spawn("first", RoleVerifier, "flash-lite", parked)
	f.spawn("second", RoleVerifier, "flash-lite", parked)
	f.task("task", "Delegate a review", func(r *CreateTaskRequest) { r.ReadOnly = true; r.Witnesses = []string{"first", "second"} })
	f.claim("task", "worker")
	req := InitSwarmRequest{Title: "Child", GoalPurpose: "Keep both reviews", CoordinatorConvID: f.conv("worker"), ParentSwarmID: f.id, ParentTaskName: "task", ReadOnly: true, DefaultWitnessCount: 1, ChildRequestID: "guided-child"}
	child, err := f.mgr.InitSwarm(t.Context(), req)
	noErr(t, err, "guided child")
	if !child.GuidedReview || child.DefaultWitnessCount != 2 {
		t.Fatal("child weakened parent policy")
	}
	f = f.bind(f.h.reopen())
	loaded, ok := f.mgr.GetSwarm(child.SwarmID)
	if !ok || !loaded.GuidedReview || loaded.DefaultWitnessCount != 2 {
		t.Fatal("child policy missing on reload")
	}
	adopted, err := f.mgr.InitSwarm(t.Context(), req)
	noErr(t, err, "replay guided child")
	if adopted.SwarmID != child.SwarmID || !adopted.GuidedReview {
		t.Fatal("replay changed child policy")
	}
}
