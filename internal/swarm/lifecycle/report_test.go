package lifecycle

import (
	"reflect"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestApplyReportPreservesAttemptAndDetachesCommittedState(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	phase := now.Add(-3 * time.Second)
	current := &model.TaskRecord{
		Name: "task", TaskID: "task-id", Generation: 2, ProtocolID: "protocol", ProtocolHead: "claim-head", Status: model.TaskStatusActive,
		PhaseEnteredAt: &phase, Assignee: "worker", RequiredWitnesses: []string{"witness"}, Artifacts: map[string]nex.ArtifactRef{"staged": {Digest: "keep"}},
		ChildSwarmIDs: []string{"old-child"}, DelegatedChildSwarmID: "old-child", PinnedDeps: []nex.TaskDependency{{Digest: "input"}},
	}
	current.Lease = &nex.TaskLease{Generation: 2, ProtocolID: "protocol"}
	baseline := model.CloneTask(current)
	report := nex.StageReport{ProtocolID: "protocol", StageID: "work", Digest: nex.Hash("payload"), Summary: "summary"}
	att := &nex.ExecutionAttestation{ProviderFamily: "provider", MetadataHash: "server-hash"}
	in := ReportTransition{
		Expected: VersionOf(current), Height: 9, Receipt: ReportReceipt{
			TaskName: "task", ProtocolID: "protocol", Generation: 2, Height: 9, ProtocolHead: "report-head",
			StageID: "work", Report: report, Outcome: nex.WorkCompleted,
			Manifest:    &nex.EvidenceManifest{Outputs: []nex.NamedArtifact{{Name: "output", Ref: nex.ArtifactRef{Digest: "primary"}}, {Name: "streaming_report", Ref: nex.ArtifactRef{Digest: "stream"}}}},
			Attestation: att,
		},
		Summary: "summary", Slot: "output", PrimaryArtifact: nex.ArtifactRef{Digest: "primary"}, ExtraArtifacts: map[string]nex.ArtifactRef{"streaming_report": {Digest: "stream"}},
		ProtocolVersion: 3, CausalStageID: "task-g2", Streaming: &ReportStreamingMetadata{CheckpointCount: 4, RootDigest: "root"},
		SpeculativeGroup: " group ", SpeculativeAttemptID: " attempt ", SpeculativeWinner: true,
		ChildSwarmIDs: []string{"child"}, ChildRollupDigests: []string{"rollup"}, Now: now,
	}
	result, err := ApplyReport(current, in)
	if err != nil {
		t.Fatal(err)
	}
	got := result.Task
	if got.Status != model.TaskStatusReported || got.Generation != 2 || got.ProtocolHead != "report-head" || got.AttemptHeight != 10 || got.ReportHash != nex.Hash(report) || got.ReportOutcome != nex.WorkCompleted || got.ReportSummary != "summary" || !got.ReportedAt.Equal(now) || got.PhaseDurationsMs[model.TaskStatusActive] != 3000 {
		t.Fatalf("report projection changed: %+v", got)
	}
	if got.Assignee != "worker" || got.RequiredWitnesses[0] != "witness" || got.PinnedDeps[0].Digest != "input" || got.Artifacts["staged"].Digest != "keep" || got.Artifacts["output"].Digest != "primary" || got.Artifacts["streaming_report"].Digest != "stream" {
		t.Fatalf("attempt or artifact state lost: %+v", got)
	}
	if got.ProtocolVersion != 3 || got.CausalStageID != "task-g2" || got.StreamingChunks != 4 || got.StreamingRootDigest != "root" || got.SpeculativeGroup != "group" || got.SpeculativeAttemptID != "attempt" || !got.SpeculativeWinner || got.DelegatedChildSwarmID != "" || got.ChildSwarmIDs[0] != "child" || got.ChildRollupDigests[0] != "rollup" {
		t.Fatalf("report metadata lost: %+v", got)
	}
	got.ReportAttestation.MetadataHash = "changed"
	got.ChildSwarmIDs[0] = "changed"
	got.ChildRollupDigests[0] = "changed"
	got.Artifacts["streaming_report"] = nex.ArtifactRef{Digest: "changed"}
	got.RequiredWitnesses[0] = "changed"
	if !reflect.DeepEqual(current, baseline) || att.MetadataHash != "server-hash" || in.ChildSwarmIDs[0] != "child" || in.ChildRollupDigests[0] != "rollup" || in.ExtraArtifacts["streaming_report"].Digest != "stream" {
		t.Fatal("report transition aliases mutable inputs")
	}
}

func TestApplyReportRejectsStaleOrWrongProtocolReceipts(t *testing.T) {
	current := &model.TaskRecord{Name: "task", Generation: 2, ProtocolID: "protocol", ProtocolHead: "old", Status: model.TaskStatusActive, Lease: &nex.TaskLease{Generation: 2, ProtocolID: "protocol"}}
	in := ReportTransition{Expected: VersionOf(current), Receipt: ReportReceipt{TaskName: "task", ProtocolID: "protocol", Generation: 2, ProtocolHead: "new", StageID: "work", Report: nex.StageReport{ProtocolID: "protocol", StageID: "work"}, Outcome: nex.WorkCompleted, Manifest: &nex.EvidenceManifest{Outputs: []nex.NamedArtifact{{Name: "output", Ref: nex.ArtifactRef{Digest: "primary"}}}}}, Slot: "output", PrimaryArtifact: nex.ArtifactRef{Digest: "primary"}, Now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	if _, err := ApplyReport(current, in); err != nil {
		t.Fatalf("valid fixture rejected: %v", err)
	}
	for _, change := range []func(*model.TaskRecord){
		func(r *model.TaskRecord) { r.Generation++ }, func(r *model.TaskRecord) { r.ProtocolHead = "changed" }, func(r *model.TaskRecord) { r.Status = model.TaskStatusCancelled },
	} {
		stale := model.CloneTask(current)
		change(stale)
		if _, err := ApplyReport(stale, in); err == nil {
			t.Fatal("stale report receipt accepted")
		}
	}
	for _, change := range []func(*ReportTransition){
		func(r *ReportTransition) { r.Receipt.TaskName = "other" }, func(r *ReportTransition) { r.Receipt.Height++ }, func(r *ReportTransition) { r.PrimaryArtifact.Digest = "other" }, func(r *ReportTransition) {
			r.ExtraArtifacts = map[string]nex.ArtifactRef{"unsigned": {Digest: "other"}}
		}, func(r *ReportTransition) { r.Receipt.Generation++ }, func(r *ReportTransition) { r.Receipt.ProtocolID = "other" }, func(r *ReportTransition) { r.Receipt.Report.ProtocolID = "" }, func(r *ReportTransition) { r.Receipt.Report.ProtocolID = "other" }, func(r *ReportTransition) { r.Receipt.Report.StageID = "wrong-stage" }, func(r *ReportTransition) { r.Receipt.Outcome = "" }, func(r *ReportTransition) { r.Receipt.ProtocolHead = "" }, func(r *ReportTransition) { r.Now = time.Time{} },
	} {
		bad := in
		change(&bad)
		if _, err := ApplyReport(current, bad); err == nil {
			t.Fatal("invalid report receipt accepted")
		}
	}
}

func TestApplyReportRetainsUnspecifiedOptionalMetadata(t *testing.T) {
	current := &model.TaskRecord{Name: "task", Generation: 1, ProtocolID: "protocol", Status: model.TaskStatusActive, Lease: &nex.TaskLease{Generation: 1, ProtocolID: "protocol"}, ProtocolVersion: 3, CausalStageID: "prior", StreamingChunks: 2, StreamingRootDigest: "root", SpeculativeGroup: "group", SpeculativeAttemptID: "attempt", SpeculativeWinner: true, ChildSwarmIDs: []string{"child"}, DelegatedChildSwarmID: "child", ChildRollupDigests: []string{"rollup"}}
	result, err := ApplyReport(current, ReportTransition{Expected: VersionOf(current), Receipt: ReportReceipt{TaskName: "task", ProtocolID: "protocol", Generation: 1, ProtocolHead: "new", StageID: "work", Report: nex.StageReport{ProtocolID: "protocol", StageID: "work"}, Outcome: nex.WorkAttempted, Manifest: &nex.EvidenceManifest{Outputs: []nex.NamedArtifact{{Name: "output", Ref: nex.ArtifactRef{Digest: "primary"}}}}}, Slot: "output", PrimaryArtifact: nex.ArtifactRef{Digest: "primary"}, Now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	got := result.Task
	if got.ProtocolVersion != 3 || got.CausalStageID != "prior" || got.StreamingChunks != 2 || got.StreamingRootDigest != "root" || got.SpeculativeGroup != "group" || got.SpeculativeAttemptID != "attempt" || !got.SpeculativeWinner || got.ChildSwarmIDs[0] != "child" || got.DelegatedChildSwarmID != "child" || got.ChildRollupDigests[0] != "rollup" {
		t.Fatal("unspecified optional metadata was cleared")
	}
}

func TestApplyContributionStagesWithoutCompletingAndRejectsStaleGeneration(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	current := &model.TaskRecord{Name: "task", Generation: 2, ProtocolID: "protocol", ProtocolHead: "head", Status: model.TaskStatusActive, Lease: &nex.TaskLease{Generation: 2, ProtocolID: "protocol"}, Outputs: []string{"output", "secondary"}, Assignee: "worker", AttemptHeight: 8, Artifacts: map[string]nex.ArtifactRef{"earlier": {Digest: "keep"}}}
	in := ContributionTransition{TaskName: "task", Expected: VersionOf(current), Slot: "secondary", Artifact: nex.ArtifactRef{Digest: "new"}, Now: now}
	result, err := ApplyContribution(current, in)
	if err != nil {
		t.Fatal(err)
	}
	got := result.Task
	if got.Status != model.TaskStatusActive || got.Generation != 2 || got.AttemptHeight != 8 || got.ProtocolHead != "head" || got.ReportHash != "" || got.ReportedAt != nil || got.Artifacts["secondary"].Digest != "new" || !got.UpdatedAt.Equal(now) {
		t.Fatalf("staged contribution changed report state: %+v", got)
	}
	got.Artifacts["earlier"] = nex.ArtifactRef{Digest: "changed"}
	if current.Artifacts["earlier"].Digest != "keep" || len(current.Artifacts) != 1 {
		t.Fatal("contribution mutated the aggregate before install")
	}
	for _, change := range []func(*model.TaskRecord){
		func(r *model.TaskRecord) { r.Name = "other" }, func(r *model.TaskRecord) { r.Status = model.TaskStatusReported },
		func(r *model.TaskRecord) { r.Lease = nil }, func(r *model.TaskRecord) { r.Lease.Generation++ }, func(r *model.TaskRecord) { r.Outputs = []string{"output"} },
	} {
		invalid := model.CloneTask(current)
		change(invalid)
		bad := in
		bad.Expected = VersionOf(invalid)
		if _, err := ApplyContribution(invalid, bad); err == nil {
			t.Fatal("ineligible task accepted despite matching snapshot")
		}
	}
	current.Generation++
	if _, err := ApplyContribution(current, in); err == nil {
		t.Fatal("late contribution crossed generation")
	}
}
