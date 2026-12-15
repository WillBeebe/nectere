package swarm

import (
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const r2InfraSummary = "remote worker isolated git worktree setup failed: apply incoming code_sync into base repo: git fetch: exit status 128"

func r2StalledReviewNames(h *testHarness) []string {
	_, _, stalled, _, _ := h.mgr.collectWatchdogSnapshot(time.Nanosecond, 0)
	names := make([]string, 0, len(stalled))
	for _, sr := range stalled {
		names = append(names, sr.taskName)
	}
	return names
}

// L30: an infra failed_safely report that skipped its witness wake must be retryable via
// reject+auto_reclaim without any witness review, and must never look like a stalled witness.
func TestInfraFailedSafely_SkippedWitnessRejectAutoReclaimClosesIncomplete(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-r2-l30", "L30 infra reclaim", "reject+auto_reclaim retries skipped-witness infra failures", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnParked(f, "w1", RoleWorker, "flash")
	v := spawnParked(f, "v1", RoleVerifier, "pro")
	f.task("t_infra", "Remote work", func(r *CreateTaskRequest) { r.Witnesses = []string{v.Name} })
	f.claim("t_infra", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{v.Name} })
	f.report(w.Name, "t_infra", r2InfraSummary, func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkFailedSafely
		r.Summary = r2InfraSummary
	})

	rec := f.state().Tasks["t_infra"]
	if !rec.WitnessWakeSkipped || rec.Status != TaskStatusReported {
		t.Fatalf("expected reported task with WitnessWakeSkipped=true, got status=%s skipped=%v", rec.Status, rec.WitnessWakeSkipped)
	}
	if slices.Contains(r2StalledReviewNames(h), "t_infra") {
		t.Fatalf("watchdog must not treat never-woken witness on t_infra as stalled")
	}

	got := f.resolve("t_infra", "reject", "retry after infra failure", func(r *ResolveTaskRequest) { r.AutoReclaim = true })
	if got.Generation != 2 || got.Status != TaskStatusActive || got.WitnessWakeSkipped {
		t.Fatalf("expected active gen=2 with flag cleared, got gen=%d status=%s skipped=%v", got.Generation, got.Status, got.WitnessWakeSkipped)
	}
	if !slices.Contains(got.RequiredWitnesses, v.Name) {
		t.Fatalf("gen=2 must keep independent witness @%s, got %v", v.Name, got.RequiredWitnesses)
	}
	entries, _, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "t_infra", "", 50)
	noErr(t, err, "ReadBoard t_infra")
	found := false
	for _, e := range entries {
		if e.Action == "task_finalized" && e.Meta["infra_incomplete_reclaim"] == "true" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected task_finalized with infra_incomplete_reclaim=true")
	}
}

// L30 guard: an ordinary (non-infra) failed_safely report keeps the Nexum witness requirement.
func TestNonInfraFailedSafely_RejectStillRequiresWitnessReview(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-r2-l30-guard", "L30 guard", "non-infra reject still needs witness", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnParked(f, "w1", RoleWorker, "flash")
	v := spawnParked(f, "v1", RoleVerifier, "pro")
	f.task("t_code", "Code work", func(r *CreateTaskRequest) { r.Witnesses = []string{v.Name} })
	f.claim("t_code", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{v.Name} })
	f.report(w.Name, "t_code", "could not satisfy acceptance criteria", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkFailedSafely
		r.Summary = "could not satisfy acceptance criteria"
	})
	if f.state().Tasks["t_code"].WitnessWakeSkipped {
		t.Fatalf("non-infra failed_safely must not skip witness wake")
	}
	if _, err := f.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_code", Outcome: "reject", Reason: "retry", AutoReclaim: true}); err == nil {
		t.Fatalf("reject without witness review on a non-infra report must still fail")
	}
}

// L32/L33: a paused swarm emits no watchdog stall candidates and lets @coordinator park.
func TestPausedSwarm_WatchdogSilentAndCoordinatorParks(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-r2-l32", "L32 paused", "paused swarm stays silent", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnParked(f, "w1", RoleWorker, "flash")
	v := spawnParked(f, "v1", RoleVerifier, "pro")
	v2 := spawnParked(f, "v2", RoleVerifier, "pro")
	f.task("t_rep", "Reported", func(r *CreateTaskRequest) { r.Witnesses = []string{v.Name} })
	f.claim("t_rep", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{v.Name} })
	f.report(w.Name, "t_rep", "done")
	f.task("t_rev", "Reviewed", func(r *CreateTaskRequest) { r.Witnesses = []string{v2.Name} })
	w2 := spawnParked(f, "w2", RoleWorker, "flash")
	f.claim("t_rev", w2.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{v2.Name} })
	f.report(w2.Name, "t_rev", "done")
	f.review(v2.Name, "t_rev", false, "approve")

	if !slices.Contains(r2StalledReviewNames(h), "t_rep") {
		t.Fatalf("sanity: unpaused reported task should be a watchdog stall candidate")
	}
	_, err := f.mgr.SetSwarmPaused(f.id, f.coordConv, true, "quota hold")
	noErr(t, err, "SetSwarmPaused")
	if names := r2StalledReviewNames(h); len(names) != 0 {
		t.Fatalf("paused swarm must yield zero stalled reviews, got %v", names)
	}
	res, err := f.mgr.MarkWait(f.id, f.coordConv, "mentions")
	noErr(t, err, "MarkWait coordinator")
	if !res.Parked {
		t.Fatalf("paused swarm: @coordinator must park despite reviewed tasks: %s", res.Reason)
	}
	resV, err := f.mgr.MarkWait(f.id, f.conv(v.Name), "mentions")
	noErr(t, err, "MarkWait verifier")
	if !resV.Parked {
		t.Fatalf("paused swarm: witness must park despite pending review: %s", resV.Reason)
	}
}

// L32: witness-stall escalation dedups on the persisted attention log (survives watchdog resets).
func TestEscalateStalledWitness_DedupsAcrossWatchdogResets(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-r2-l32-dedup", "L32 dedup", "escalate once per task/gen/witness", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	sr := stalledReviewTask{swarmID: f.id, taskName: "t_x", generation: 4, assignee: "w1", coordConvID: f.coordConv}
	h.mgr.escalateStalledWitness(sr, "v1", "unresponsive")
	h.mgr.escalateStalledWitness(sr, "v1", "unresponsive")
	sr.generation = 5
	h.mgr.escalateStalledWitness(sr, "v1", "unresponsive")
	counts := map[string]int{}
	for _, ev := range f.live().aggregate.Attention() {
		counts[ev.ID]++
	}
	if counts["witness-stall-t_x-4-v1"] != 1 || counts["witness-stall-t_x-5-v1"] != 1 {
		t.Fatalf("expected exactly one escalation per generation, got %v", counts)
	}
}
