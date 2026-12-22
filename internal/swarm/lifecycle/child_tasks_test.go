package lifecycle

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func childTaskAggregate() *Aggregate {
	a := &Aggregate{}
	a.RestoreTasks(map[string]*model.TaskRecord{"parent": {Name: "parent", TaskID: "id", Assignee: "worker", Generation: 2, ProtocolID: "protocol", ProtocolHead: "head", Status: model.TaskStatusActive, Lease: &nex.TaskLease{TaskID: "id", Generation: 2}}}, []string{"parent"})
	return a
}
func TestChildTaskCommandsBindReservationGenerationAndGrant(t *testing.T) {
	a := childTaskAggregate()
	before := a.Task("parent")
	now := time.Unix(20, 0)
	token, owned, err := a.AcquireTaskOperation("parent", 0)
	if err != nil {
		t.Fatal(err)
	}
	cmd := ChildTaskAttachment{Expected: VersionOf(before), TaskID: "id", Worker: "worker", ChildSwarmID: "child", Now: now, Grant: model.DelegationGrant{ParentTaskID: "id", ParentGeneration: 2, ChildSwarmID: "child"}}
	if _, err = a.AttachChildTask("parent", 0, cmd); err == nil {
		t.Fatal("unreserved attachment crossed active operation")
	}
	bad := cmd
	bad.Grant.ParentGeneration = 1
	if _, err = a.AttachChildTask("parent", token, bad); err == nil {
		t.Fatal("stale grant attached")
	}
	next, err := a.AttachChildTask("parent", token, cmd)
	if err != nil {
		t.Fatal(err)
	}
	next.ChildSwarmIDs[0] = "caller mutation"
	next.DelegatedChildSwarmID = "caller mutation"
	if current := a.Task("parent"); current.DelegatedChildSwarmID != "child" || current.ChildSwarmIDs[0] != "child" {
		t.Fatal("command output aliases private task")
	}
	if _, err = a.AttachChildTask("parent", token, cmd); err != nil {
		t.Fatal(err)
	}
	if len(a.Task("parent").ChildSwarmIDs) != 1 {
		t.Fatal("duplicate child history")
	}
	if _, err = a.RecordPrunedChild("parent", token, PrunedChildTask{Expected: cmd.Expected, TaskID: "id", ChildSwarmID: "other-child", Now: now}); err != nil {
		t.Fatal(err)
	}
	if a.Task("parent").DelegatedChildSwarmID != "child" {
		t.Fatal("another child prune cleared current delegation")
	}
	a.ReleaseTaskOperation("parent", token, owned)
	if _, err = a.RecordPrunedChild("parent", token, PrunedChildTask{Expected: cmd.Expected, TaskID: "id", ChildSwarmID: "child", Now: now}); err == nil {
		t.Fatal("released reservation still authorized prune")
	}
}

func TestChildTaskRollupRejectsStaleAndOwnsArtifacts(t *testing.T) {
	a := childTaskAggregate()
	expected := VersionOf(a.Task("parent"))
	cmd := ChildTaskRollup{Expected: expected, Rollup: model.ChildSwarmProofRollup{ParentTaskID: "id", ParentGeneration: 2, ChildSwarmID: "child"}, RollupRef: nex.ArtifactRef{Digest: "rollup"}, ArchiveRef: nex.ArtifactRef{Digest: "archive"}}
	next, err := a.AttachChildTaskRollup("parent", 0, cmd)
	if err != nil {
		t.Fatal(err)
	}
	next.Artifacts["child_rollup:child"] = nex.ArtifactRef{Digest: "changed"}
	next.ChildRollupDigests[0] = "changed"
	if current := a.Task("parent"); current.Artifacts["child_rollup:child"].Digest != "rollup" || current.ChildRollupDigests[0] != "rollup" {
		t.Fatal("rollup projection aliases caller")
	}
	cmd.Expected.Generation++
	if _, err = a.AttachChildTaskRollup("parent", 0, cmd); err == nil {
		t.Fatal("stale rollup accepted")
	}
}

func TestFinishAndPruneTaskQueuesPreserveTerminalEvidence(t *testing.T) {
	a := &Aggregate{}
	now := time.Unix(25, 0)
	a.RestoreTasks(map[string]*model.TaskRecord{"accepted": {Name: "accepted", Status: model.TaskStatusAccepted, ResultHash: "result"}, "waiting": {Name: "waiting", Status: model.TaskStatusWaitingPaths, PendingReclaim: &model.PendingReclaimSpec{Assignee: "worker"}}, "active": {Name: "active", Status: model.TaskStatusActive}}, nil)
	if accepted := a.FinishTaskReclaims(model.SwarmStatusCancelled, now); accepted != 1 {
		t.Fatalf("accepted count=%d", accepted)
	}
	if task := a.Task("waiting"); task.Status != model.TaskStatusCancelled || task.PendingReclaim != nil {
		t.Fatalf("cancel did not drain pending reclaim: %+v", task)
	}
	if a.Task("active").Status != model.TaskStatusActive || a.Task("accepted").ResultHash != "result" {
		t.Fatal("finish changed unrelated task evidence")
	}
	a = childTaskAggregate()
	tasks := a.Tasks()
	tasks["parent"].Status = model.TaskStatusWaitingPaths
	tasks["parent"].PendingReclaim = &model.PendingReclaimSpec{Assignee: "worker"}
	a.RestoreTasks(tasks, []string{"parent"})
	a.PruneQueuedTasks(now)
	if task := a.Task("parent"); task.Status != model.TaskStatusIncomplete || task.PendingReclaim != nil || task.Generation != 2 {
		t.Fatalf("prune queue projection: %+v", task)
	}
}
