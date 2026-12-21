package lifecycle

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestWitnessSwapProgressRejectsStaleAndDetachesLease(t *testing.T) {
	current := &model.TaskRecord{Name: "task", TaskID: "id", Generation: 4, ProtocolID: "old", ProtocolHead: "old-head", Status: model.TaskStatusReviewed, RequiredWitnesses: []string{"old-witness"}, Reviews: []model.ReviewRecord{{Witness: "old-witness"}}, ChallengeCount: 3, ReportHash: "old-report", Artifacts: map[string]nex.ArtifactRef{"out": {Digest: "artifact"}}}
	cmd := WitnessSwapTransition{Expected: VersionOf(current), TaskID: "id", Stage: WitnessSwapReported, Lease: &nex.TaskLease{TaskID: "id", ProtocolID: "successor", Generation: 5}, ProtocolHead: "new-head", Witnesses: []string{"new-witness"}, ReportHash: "new-report", AttemptHeight: 42, WorkByHeight: 100, ReturnByHeight: 200, Now: time.Unix(500, 0)}
	next, err := ApplyWitnessSwap(current, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if next.Generation != 5 || next.Status != model.TaskStatusReported || len(next.Reviews) != 0 || next.ChallengeCount != 0 || next.ReportHash != "new-report" || next.Artifacts["out"].Digest != "artifact" {
		t.Fatalf("incorrect successor: %+v", next)
	}
	cmd.Witnesses[0] = "changed"
	cmd.Lease.ProtocolID = "changed"
	if next.RequiredWitnesses[0] != "new-witness" || next.Lease.ProtocolID != "successor" || current.Generation != 4 || current.ReportHash != "old-report" {
		t.Fatal("transition retained caller aliases or mutated preimage")
	}
	current.Generation++
	if _, err = ApplyWitnessSwap(current, cmd); err == nil {
		t.Fatal("delayed partial/success receipt replaced successor")
	}
}
func TestWitnessSwapPriorClosurePreservesEvidence(t *testing.T) {
	current := &model.TaskRecord{Name: "task", TaskID: "id", Generation: 1, ProtocolHead: "head", Status: model.TaskStatusReported, ReportHash: "report", RequiredWitnesses: []string{"witness"}}
	next, err := ApplyWitnessSwap(current, WitnessSwapTransition{Expected: VersionOf(current), TaskID: "id", Stage: WitnessSwapPriorClosed, ProtocolHead: "incomplete-head", Reason: "failed to acquire successor", Now: time.Unix(700, 0)})
	if err != nil {
		t.Fatal(err)
	}
	if next.Generation != 1 || next.Status != model.TaskStatusIncomplete || next.ReportHash != "report" || next.RequiredWitnesses[0] != "witness" || next.ResolutionOutcome != "incomplete" {
		t.Fatalf("closure lost prior evidence: %+v", next)
	}
}
