package swarm

import (
	"slices"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

const r2InfraSummary = "remote worker isolated git worktree setup failed: apply incoming code_sync into base repo: git fetch: exit status 128"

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
