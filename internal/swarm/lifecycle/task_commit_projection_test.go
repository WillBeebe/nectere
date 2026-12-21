package lifecycle

import (
	"reflect"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func reservedProjectionTask(t *testing.T, current *model.TaskRecord) (*Aggregate, uint64) {
	t.Helper()
	a := &Aggregate{}
	a.RestoreTasks(map[string]*model.TaskRecord{current.Name: current}, []string{current.Name})
	token, _, err := a.AcquireTaskOperation(current.Name, 0)
	if err != nil {
		t.Fatal(err)
	}
	return a, token
}

func TestAggregateReportProjectionValidatesBeforeMutationAndDetaches(t *testing.T) {
	current := &model.TaskRecord{Name: "task", Status: model.TaskStatusActive, ProtocolID: "protocol", Generation: 2,
		Lease: &nex.TaskLease{ProtocolID: "protocol", Generation: 2}, Artifacts: map[string]nex.ArtifactRef{"prior": {Digest: "prior"}}}
	ref := nex.ArtifactRef{Digest: "output"}
	in := ReportTransition{Expected: VersionOf(current), Slot: "output", PrimaryArtifact: ref,
		ChildSwarmIDs: []string{"child"}, ChildRollupDigests: []string{"rollup"}, Now: time.Unix(100, 0),
		Receipt: ReportReceipt{TaskName: "task", ProtocolID: "protocol", Generation: 2, ProtocolHead: "reported", StageID: "work",
			Report: nex.StageReport{ProtocolID: "protocol", StageID: "work", Digest: nex.Hash("payload")}, Outcome: nex.WorkCompleted,
			Attestation: &nex.ExecutionAttestation{ModelID: "model"},
			Manifest:    &nex.EvidenceManifest{Outputs: []nex.NamedArtifact{{Name: "output", Ref: ref}}},
		}}
	a, token := reservedProjectionTask(t, current)
	for _, change := range []func(*ReportTransition){
		func(in *ReportTransition) { in.Receipt.Height++ },
		func(in *ReportTransition) { in.ExtraArtifacts = map[string]nex.ArtifactRef{"unsigned": ref} },
		func(in *ReportTransition) { in.Now = time.Time{} },
	} {
		bad := in
		change(&bad)
		if _, err := a.CommitReport("task", token, bad); err == nil || !reflect.DeepEqual(a.Task("task"), current) {
			t.Fatal("rejected report changed the private task")
		}
	}
	want, err := ApplyReport(current, in)
	if err != nil {
		t.Fatal(err)
	}
	got, err := a.CommitReport("task", token, in)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("owner/pure report mismatch: %v", err)
	}
	in.ChildSwarmIDs[0], in.ChildRollupDigests[0] = "changed", "changed"
	in.Receipt.Attestation.ModelID = "changed"
	got.Task.Artifacts["output"] = nex.ArtifactRef{Digest: "changed"}
	got.Task.ReportAttestation.ModelID = "changed"
	if !reflect.DeepEqual(a.Task("task"), want.Task) {
		t.Fatal("report input/output mutation escaped into private state")
	}
}

func TestAggregateReviewProjectionValidatesBeforeMutationAndDetaches(t *testing.T) {
	current, in := reviewFixture()
	a, token := reservedProjectionTask(t, current)
	bad := in
	bad.Receipt.Height++
	if _, err := a.CommitReview("task", token, bad); err == nil || !reflect.DeepEqual(a.Task("task"), current) {
		t.Fatal("rejected review changed the private task")
	}
	want, err := ApplyReview(current, in)
	if err != nil {
		t.Fatal(err)
	}
	got, err := a.CommitReview("task", token, in)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("owner/pure review mismatch: %v", err)
	}
	in.Commit.Attestation.ModelID = "changed"
	got.Task.Reviews[0].Attestation.ModelID = "changed"
	got.Task.Reviews[1].Attestation.ModelID = "changed"
	got.Decision.SplitApprovers[0] = "changed"
	got.Decision.SplitDissents[0] = "changed"
	if !reflect.DeepEqual(a.Task("task"), want.Task) {
		t.Fatal("review input/output mutation escaped into private state")
	}
}

func TestAggregateResolveProjectionValidatesBeforeMutationAndDetaches(t *testing.T) {
	current := &model.TaskRecord{Name: "task", TaskID: "task-id", Status: model.TaskStatusReviewed, ProtocolID: "protocol", Generation: 2}
	lease := nex.TaskLease{TaskID: current.TaskID, ProtocolID: current.ProtocolID, Generation: current.Generation,
		ParentLease: &nex.ParentLeaseRef{AncestorWorkers: []string{"parent"}}}
	in := ResolveTransition{Expected: VersionOf(current), Outcome: "accept", Now: time.Unix(100, 0),
		Receipt: ResolveReceipt{FinalHead: "resolved", Result: nex.TaskResult{Lease: lease, Head: "resolved", Outcome: nex.TaskAccepted,
			Artifacts: []nex.TaskArtifact{{Slot: "output", Digest: "digest"}}}}}
	a, token := reservedProjectionTask(t, current)
	bad := in
	bad.Receipt.Result.Lease.Generation++
	if _, err := a.CommitResolve("task", token, bad); err == nil || !reflect.DeepEqual(a.Task("task"), current) {
		t.Fatal("rejected settlement changed the private task")
	}
	want, err := ApplyResolve(current, in)
	if err != nil {
		t.Fatal(err)
	}
	got, err := a.CommitResolve("task", token, in)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("owner/pure settlement mismatch: %v", err)
	}
	in.Receipt.Result.Lease.ParentLease.AncestorWorkers[0] = "changed"
	in.Receipt.Result.Artifacts[0].Digest = "changed"
	got.Task.Result.Lease.ParentLease.AncestorWorkers[0] = "changed-again"
	got.Task.Result.Artifacts[0].Digest = "changed-again"
	if !reflect.DeepEqual(a.Task("task"), want.Task) {
		t.Fatal("settlement input/output mutation escaped into private state")
	}
}
