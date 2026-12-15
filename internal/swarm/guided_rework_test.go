package swarm

import "testing"

func TestGuidedWitnessReworkNeverSubstitutesOrShrinksPins(t *testing.T) {
	t.Setenv(EnvGuidedReview, "1")
	f := newTestHarness(t, withNoLS(), withStoppedWatchdog()).initSwarm(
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
