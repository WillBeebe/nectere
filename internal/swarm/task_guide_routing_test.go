package swarm

import (
	"strings"
	"testing"
)

func guideRoutingFixture(t *testing.T) *swarmFixture {
	t.Helper()
	f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm("coord-guide", "Model routing", "Check task routing", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	f.spawn("witness", RoleVerifier, "", parked)
	return f
}

// Inject an already enrolled member. A warm member may predate the current
// guide, so neither spawn-time model resolution nor pinning can enforce this.
func addGuideWorker(f *swarmFixture, name, model string, warm bool) {
	f.t.Helper()
	f.spawn(name, RoleWorker, "", parked)
	ls := f.live()
	ls.mu.Lock()
	defer ls.mu.Unlock()
	editMemberFixtureLocked(ls, name, func(mem *MemberRecord) {
		mem.ModelEnum, mem.ModelLabel, mem.ModelRequested = model, model, model
		mem.CostTier = CostTierStandard
		mem.KickoffDelivered = warm
	})
}

func TestGuideRoutingRejectsWarmImplementation(t *testing.T) {
	f := guideRoutingFixture(t)
	addGuideWorker(f, "warm", "review-specialist", true)
	f.task("patch", "Implement handler", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"handler.go"}
	})
	for _, req := range []ClaimTaskRequest{
		{SwarmID: f.id, CallerConvID: f.coordConv, Assignee: "warm", TaskName: "patch"},
		{SwarmID: f.id, CallerConvID: f.conv("warm"), TaskName: "patch"},
	} {
		wantErr(t, drop(f.mgr.ClaimTask(req)), "model guide")
	}
	next, err := f.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.conv("warm")})
	noErr(t, err, "ClaimNextReady")
	if next.Claimed || !next.QueueEmpty {
		t.Fatalf("denied task appeared in queue: %+v", next)
	}
	ls := f.live()
	ls.mu.Lock()
	defer ls.mu.Unlock()
	editMemberFixtureLocked(ls, "warm", func(mem *MemberRecord) { mem.TaskPrefix = "patch" })
	w := ls.aggregate.Member("warm")
	task := ls.aggregate.Task("patch")
	if f.mgr.findAutoDispatchTaskForWorkerLocked(ls, w) != nil || !f.mgr.reworkAssigneeUnavailableLocked(ls, task, w.Name) {
		t.Fatal("a warm prefix owner was eligible to implement")
	}
	if f.mgr.findIdleReworkWorkerLocked(ls, task, "") != nil || f.mgr.peekIdleReworkWorkerRLocked(ls, task, "") != nil {
		t.Fatal("rework selected the excluded worker")
	}
	f.mgr.autoDispatchUnlockedLocked(ls, true)
	task = ls.aggregate.Task(task.Name)
	if task.Status != TaskStatusUnclaimed || task.Lease != nil || !strings.Contains(ls.readyDispatchErr[task.Name], "model guide") {
		t.Fatalf("status=%s lease=%t diagnostic=%q", task.Status, task.Lease != nil, ls.readyDispatchErr[task.Name])
	}
}

func TestGuideRoutingPrefersWorkWithinAllowedQueue(t *testing.T) {
	f := guideRoutingFixture(t)
	addGuideWorker(f, "reader", "review-specialist", true)
	// Hold the cost gate constant. Automatic routing can classify a review
	// as critical, which would exclude it from this standard worker's queue.
	standard := func(r *CreateTaskRequest) { r.CostTier = CostTierStandard }
	f.task("patch", "Implement handler", standard)
	f.task("outline", "Plan rollout", standard, roTask)
	f.task("inspect", "Review patch", standard, roTask)
	ls := f.live()
	ls.mu.Lock()
	best := f.mgr.findAutoDispatchTaskForWorkerLocked(ls, ls.aggregate.Member("reader"))
	ls.mu.Unlock()
	if best == nil || best.Name != "inspect" {
		t.Fatalf("warm worker picked %+v", best)
	}
	next, err := f.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.conv("reader"), SuppressWake: true})
	noErr(t, err, "ClaimNextReady")
	if !next.Claimed || next.Task.Name != "inspect" || next.RemainingReady != 1 {
		t.Fatalf("queue should prefer a review, with only the plan left: %+v", next)
	}
}

func TestGuideRoutingIdleWorkers(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		first, second, prefix, want string
	}{
		{"higher fit beats warm neutral", "neutral", "implementation-specialist", "", "beta"},
		{"equal fit keeps warm order", "neutral", "neutral", "", "alpha"},
		{"dedicated prefix keeps priority", "neutral", "implementation-specialist", "patch", "alpha"},
		{"denied warm member skipped", "review-specialist", "neutral", "", "beta"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := guideRoutingFixture(t)
			addGuideWorker(f, "alpha", tc.first, true)
			addGuideWorker(f, "beta", tc.second, false)
			f.task("patch", "Implement handler", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard })
			ls := f.live()
			ls.mu.Lock()
			defer ls.mu.Unlock()
			editMemberFixtureLocked(ls, "alpha", func(mem *MemberRecord) { mem.TaskPrefix = tc.prefix })
			task := ls.aggregate.Task("patch")
			peek := f.mgr.peekIdleReworkWorkerRLocked(ls, task, "")
			rework := f.mgr.findIdleReworkWorkerLocked(ls, task, "")
			if peek == nil || rework == nil || peek.Name != tc.want || rework.Name != tc.want {
				t.Fatalf("rework disagrees with expected route %q: preview=%v commit=%v", tc.want, peek, rework)
			}
			f.mgr.autoDispatchUnlockedLocked(ls, true)
			if got := ls.aggregate.Task("patch").Assignee; got != tc.want {
				t.Fatalf("got @%s, want @%s (dispatch diagnostics: %v)", got, tc.want, ls.readyDispatchErr)
			}
		})
	}
}
