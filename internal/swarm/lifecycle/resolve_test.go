package lifecycle

import (
	"reflect"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestApplyResolveFencesDetachedTerminalState(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	prior := now.Add(-time.Minute)
	lease := nex.TaskLease{TaskID: "task-id", ProtocolID: "protocol", Generation: 2}
	current := &model.TaskRecord{Name: "task", TaskID: lease.TaskID, ProtocolID: lease.ProtocolID, Generation: lease.Generation,
		ProtocolHead: "review-head", Status: model.TaskStatusReviewed, PhaseEnteredAt: &prior, Lease: &lease,
		Artifacts: map[string]nex.ArtifactRef{"report": {Digest: "report"}}, Reviews: []model.ReviewRecord{{Witness: "witness", Dissent: true}},
		ResolutionDisposition: "retry", SuccessorSpecs: []string{"old-successor"}, MissingObligations: []string{"old-obligation"}}
	baseline := model.CloneTask(current)
	for _, tc := range []struct {
		request, status string
		outcome         nex.TaskOutcome
	}{{"accept", model.TaskStatusAccepted, nex.TaskAccepted}, {"reject", model.TaskStatusRejected, nex.TaskRejected}, {"incomplete", model.TaskStatusIncomplete, nex.TaskIncomplete}} {
		t.Run(tc.request, func(t *testing.T) {
			in := ResolveTransition{Expected: VersionOf(current), Outcome: tc.request, Disposition: "continue", Reason: "resolution reason", SuccessorSpecs: []string{"successor"}, Now: now,
				Receipt: ResolveReceipt{FinalHead: "final-head", FinalizeHeight: 5, Result: nex.TaskResult{Lease: lease, Head: "final-head", Outcome: tc.outcome, Artifacts: []nex.TaskArtifact{{Slot: "report", Digest: "digest"}}},
					AddedPartialSlot: "partial", AddedPartialRef: nex.ArtifactRef{Digest: "partial-digest"}, IncompleteObligations: []string{"review"}}}
			out, err := ApplyResolve(current, in)
			if err != nil {
				t.Fatal(err)
			}
			got := out.Task
			if got.Status != tc.status || got.ProtocolHead != "final-head" || got.ResultHash != nex.Hash(in.Receipt.Result) || got.PhaseDurationsMs[model.TaskStatusReviewed] != 60000 || got.ResolutionReason != in.Reason || got.Artifacts["partial"].Digest != "partial-digest" {
				t.Fatalf("unexpected terminal task: %+v", got)
			}
			if tc.request == "incomplete" {
				if got.ResolutionDisposition != "" || got.SuccessorSpecs != nil || !reflect.DeepEqual(got.MissingObligations, []string{"review"}) {
					t.Fatalf("incomplete task retained success disposition: %+v", got)
				}
				got.MissingObligations[0] = "mutated"
			} else if got.ResolutionDisposition != "continue" || got.SuccessorSpecs[0] != "successor" || got.MissingObligations != nil {
				t.Fatalf("resolution metadata changed: %+v", got)
			}
			got.Result.Artifacts[0].Digest = "mutated"
			got.Result.Lease.TaskID = "mutated"
			got.Reviews[0].Assessment = "mutated"
			got.Artifacts["report"] = nex.ArtifactRef{Digest: "mutated"}
			if !reflect.DeepEqual(current, baseline) || in.Receipt.Result.Artifacts[0].Digest != "digest" || in.Receipt.Result.Lease.TaskID != "task-id" || in.Receipt.IncompleteObligations[0] != "review" {
				t.Fatal("resolution aliases current state or receipt")
			}
			for _, mutate := range []func(*model.TaskRecord){func(r *model.TaskRecord) { r.Generation++ }, func(r *model.TaskRecord) { r.ProtocolHead = "new-head" }, func(r *model.TaskRecord) { r.Status = model.TaskStatusCancelled }} {
				stale := model.CloneTask(current)
				mutate(stale)
				if _, err := ApplyResolve(stale, in); err == nil {
					t.Fatal("stale receipt accepted")
				}
			}
			bad := in
			bad.Receipt.Result.Lease.Generation++
			if _, err := ApplyResolve(current, bad); err == nil {
				t.Fatal("receipt for different attempt accepted")
			}
		})
	}
}

func TestReworkTransitionsPreserveEvidenceAndDetachInputs(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	current := &model.TaskRecord{Name: "task", Status: model.TaskStatusRejected, Generation: 3, Assignee: "worker",
		Lease: &nex.TaskLease{Generation: 3}, RequiredWitnesses: []string{"old-witness"}, Result: &nex.TaskResult{Outcome: nex.TaskRejected},
		ProtocolHead: "final-head", ResultHash: "result-hash", Reviews: []model.ReviewRecord{{Witness: "old-witness"}}}
	baseline := model.CloneTask(current)
	witnesses := []string{"new-witness"}
	queued := QueueRework(current, "coordinator", "new-worker", witnesses, "path blocked", now)
	if queued.Status != model.TaskStatusWaitingPaths || queued.Generation != 3 || queued.Lease == nil || queued.ResultHash != current.ResultHash || queued.PendingReclaim.Assignee != "new-worker" || queued.PendingReclaim.Reason != "path blocked" || !queued.PendingReclaim.QueuedAt.Equal(now) {
		t.Fatalf("bad queued rework: %+v", queued)
	}
	queued.PendingReclaim.Witnesses[0] = "mutated"
	deferred := DeferRework(queued, "worker busy", now.Add(time.Second), false)
	if deferred.Status != model.TaskStatusUnclaimed || deferred.Lease != nil || deferred.Assignee != "" || deferred.RequiredWitnesses != nil || deferred.PendingReclaim != nil || deferred.ResolutionReason != "worker busy" || deferred.ProtocolHead != "final-head" || deferred.Generation != 3 || deferred.Result.Outcome != nex.TaskRejected {
		t.Fatalf("bad deferred rework: %+v", deferred)
	}
	if !reflect.DeepEqual(current, baseline) || witnesses[0] != "new-witness" || queued.PendingReclaim == nil || queued.Lease == nil {
		t.Fatal("rework transition mutated inputs")
	}
}
