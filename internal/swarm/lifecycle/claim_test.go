package lifecycle

import (
	"reflect"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestApplyClaimFencesAndResetsOnlyAttemptState(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	prior := now.Add(-time.Minute)
	current := &model.TaskRecord{
		Name: "task", TaskID: "task-id", Generation: 1, Status: model.TaskStatusRejected, ProtocolHead: "old-head",
		Assignee: "old-worker", RequiredWitnesses: []string{"old-witness"}, DissentPolicy: "block",
		PendingReclaim: &model.PendingReclaimSpec{Witnesses: []string{"old-witness"}},
		Reviews:        []model.ReviewRecord{{Witness: "old-witness", Dissent: true}}, ChallengeCount: 1,
		Artifacts: map[string]nex.ArtifactRef{"report": {Digest: "old-artifact"}}, ReportHash: "old-report", ReportOutcome: nex.WorkCompleted,
		ReportSummary: "old summary", ReportedAt: &prior, ResolutionOutcome: "reject", ResolutionReason: "rework",
		ResolutionDisposition: "retry", PriorSplitCalibration: "preserve", SpecRevision: 2, ClaimedAt: &prior,
		PinnedDeps: []nex.TaskDependency{{TaskID: "previous-dependency"}},
	}
	baseline := model.CloneTask(current)
	in := ClaimTransition{
		Expected: VersionOf(current), Assignee: "worker", Witnesses: []string{"witness"}, DissentPolicy: "block_fast", Height: 10, WorkBy: 10010, ReturnBy: 20010, Now: now,
		Receipt: ClaimReceipt{Lease: nex.TaskLease{TaskID: "task-id", ProtocolID: "new-protocol", Generation: 2}, ProtocolHead: "new-head", ResolvedDependencies: []nex.TaskDependency{{TaskID: "new-dependency"}}},
	}
	result, err := ApplyClaim(current, in)
	if err != nil {
		t.Fatal(err)
	}
	got := result.Task
	if got.Status != model.TaskStatusActive || got.Generation != 2 || got.ProtocolID != "new-protocol" || got.ProtocolHead != "new-head" || got.AttemptHeight != 11 || got.Assignee != "worker" {
		t.Fatalf("bad claim projection: %+v", got)
	}
	if got.PendingReclaim != nil || got.Reviews != nil || got.ChallengeCount != 0 || len(got.Artifacts) != 0 || got.ReportHash != "" || got.ReportOutcome != "" || got.ReportSummary != "" || got.ReportedAt != nil || got.ResolutionOutcome != "" || got.ResolutionReason != "" {
		t.Fatalf("old attempt state leaked into new claim: %+v", got)
	}
	if got.PriorSplitCalibration != "preserve" || got.SpecRevision != 2 || got.ResolutionDisposition != "retry" || !got.ClaimedAt.Equal(prior) || got.PinnedDeps[0].TaskID != "new-dependency" {
		t.Fatal("claim changed retained lineage/history or lost dependency pins")
	}
	got.RequiredWitnesses[0] = "mutated"
	got.PinnedDeps[0].TaskID = "mutated"
	if !reflect.DeepEqual(current, baseline) || in.Witnesses[0] != "witness" || in.Receipt.ResolvedDependencies[0].TaskID != "new-dependency" {
		t.Fatal("claim projection aliases its inputs")
	}
	for _, change := range []func(*model.TaskRecord){
		func(r *model.TaskRecord) { r.Generation++ }, func(r *model.TaskRecord) { r.ProtocolHead = "changed" }, func(r *model.TaskRecord) { r.Status = model.TaskStatusCancelled },
	} {
		stale := model.CloneTask(current)
		change(stale)
		if _, err := ApplyClaim(stale, in); err == nil {
			t.Fatal("stale claim receipt accepted")
		}
	}
	bad := in
	bad.Receipt.Lease.Generation = 3
	if _, err := ApplyClaim(current, bad); err == nil {
		t.Fatal("wrong-generation receipt accepted")
	}
}

func TestApplyInitialClaimPreservesStagedArtifactsAndUnchangedPins(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	phase := now.Add(-2 * time.Second)
	current := &model.TaskRecord{Name: "task", TaskID: "task-id", Status: model.TaskStatusUnclaimed, PhaseEnteredAt: &phase, Artifacts: map[string]nex.ArtifactRef{"seed": {Digest: "staged"}}, PinnedDeps: []nex.TaskDependency{{TaskID: "pin"}}}
	result, err := ApplyClaim(current, ClaimTransition{Expected: VersionOf(current), Assignee: "worker", Witnesses: []string{"witness"}, Now: now, Receipt: ClaimReceipt{Lease: nex.TaskLease{TaskID: "task-id", ProtocolID: "protocol", Generation: 1}, ProtocolHead: "head"}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Task.Artifacts["seed"].Digest != "staged" || result.Task.PinnedDeps[0].TaskID != "pin" || result.Task.PhaseDurationsMs[model.TaskStatusUnclaimed] != 2000 || !result.Task.ClaimedAt.Equal(now) {
		t.Fatalf("initial claim changed staging/telemetry: %+v", result.Task)
	}
}
