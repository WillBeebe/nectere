package lifecycle

import (
	"reflect"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

func surgeryOwnerFixture() (*Aggregate, *model.TaskRecord, time.Time) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	rec := &model.TaskRecord{Name: "task", Purpose: "purpose", AcceptanceCriteria: "criteria", Status: model.TaskStatusUnclaimed, Generation: 3, TaskID: "old-spec", PlanRegistered: true, CreatedAt: now, UpdatedAt: now}
	a := new(Aggregate)
	a.RestoreTasks(map[string]*model.TaskRecord{"task": rec}, []string{"task"})
	return a, rec, now
}
func TestSurgeryOwnerRejectsReservationsAndReceiptMismatch(t *testing.T) {
	a, rec, now := surgeryOwnerFixture()
	receipt := &model.TaskLifecycleReceipt{TaskName: rec.Name, TaskID: rec.TaskID, FromStatus: rec.Status, ToStatus: model.TaskStatusSkipped, Timestamp: now, Signature: "verified-by-adapter"}
	commands := map[string]func() error{
		"complete": func() error { _, err := a.CompleteSurgeryTask(rec.Name, VersionOf(rec), receipt); return err },
		"rewire":   func() error { _, err := a.RewireSurgeryTask(rec.Name, VersionOf(rec), nil, nil, now); return err },
		"edit": func() error {
			_, err := a.EditSurgeryTask(rec.Name, VersionOf(rec), SurgeryTaskEdit{Purpose: "changed", AcceptanceCriteria: "criteria", Now: now})
			return err
		},
		"hold": func() error { _, err := a.HoldSurgeryTask(rec.Name, VersionOf(rec), "hold", now); return err },
		"anchor": func() error {
			_, err := a.ReanchorSurgeryTask(TaskPlanRegistration{Name: rec.Name, Expected: VersionOf(rec), TaskID: "new-spec", Now: now}, rec.TaskID, 1)
			return err
		},
		"split": func() error {
			return a.DeclareSplitTasks(rec.Name, VersionOf(rec), []*model.TaskRecord{{Name: "child", Status: model.TaskStatusWaitingDeps, SupersededFrom: rec.Name}})
		},
	}
	token, owned, err := a.AcquireTaskOperation(rec.Name, 0)
	if err != nil {
		t.Fatal(err)
	}
	for name, command := range commands {
		if err := command(); err == nil {
			t.Errorf("%s changed reserved task", name)
		}
	}
	if !reflect.DeepEqual(a.Task(rec.Name), rec) || a.TaskCount() != 1 {
		t.Fatal("rejected command mutated owner")
	}
	a.ReleaseTaskOperation(rec.Name, token, owned)
	receipt.TaskID = "wrong-task"
	if _, err := a.CompleteSurgeryTask(rec.Name, VersionOf(rec), receipt); err == nil {
		t.Fatal("accepted receipt for different task ID")
	}
	receipt.TaskID = rec.TaskID
	next, err := a.CompleteSurgeryTask(rec.Name, VersionOf(rec), receipt)
	if err != nil {
		t.Fatal(err)
	}
	next.LifecycleReceipt.Reason = "mutated-output"
	receipt.Reason = "mutated-input"
	if a.Task(rec.Name).LifecycleReceipt.Reason != "" {
		t.Fatal("receipt alias crossed owner boundary")
	}
	if _, err := a.HoldSurgeryTask(rec.Name, VersionOf(rec), "stale", now); err == nil {
		t.Fatal("stale status admitted")
	}
}
func TestSurgeryRollbackPreservesOnlyCommittedPlanChunks(t *testing.T) {
	a, rec, now := surgeryOwnerFixture()
	checkpoint := a.BeginSurgery()
	children := []*model.TaskRecord{{Name: "committed", Status: model.TaskStatusWaitingDeps, SupersededFrom: rec.Name}, {Name: "uncommitted", Status: model.TaskStatusWaitingDeps, SupersededFrom: rec.Name}}
	if err := a.DeclareSplitTasks(rec.Name, VersionOf(rec), children); err != nil {
		t.Fatal(err)
	}
	children[0].Purpose = "mutated-input"
	if a.Task("committed").Purpose != "" {
		t.Fatal("declaration input aliased owner")
	}
	child := a.Task("committed")
	if _, err := a.ReanchorSurgeryTask(TaskPlanRegistration{Name: child.Name, Expected: VersionOf(child), TaskID: "child-spec", Now: now}, "", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := a.HoldSurgeryTask(rec.Name, VersionOf(rec), "temporary", now); err != nil {
		t.Fatal(err)
	}
	if err := a.RollbackSurgery(checkpoint, []string{"committed"}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a.Task(rec.Name), rec) || a.HasTask("uncommitted") || a.Task("committed").TaskID != "child-spec" {
		t.Fatal("rollback lost committed plan or retained uncommitted edits")
	}
	if got := a.TaskOrder(); !reflect.DeepEqual(got, []string{"task", "committed"}) {
		t.Fatalf("order=%v", got)
	}
	other, _, _ := surgeryOwnerFixture()
	if err := other.RollbackSurgery(checkpoint, nil); err == nil {
		t.Fatal("cross-owner rollback admitted")
	}
	token, owned, err := a.AcquireTaskOperation(rec.Name, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer a.ReleaseTaskOperation(rec.Name, token, owned)
	if err := a.RollbackSurgery(checkpoint, nil); err == nil {
		t.Fatal("rollback crossed operation reservation")
	}
}

func TestSurgeryReanchorPreservesHeldState(t *testing.T) {
	a, rec, now := surgeryOwnerFixture()
	held, err := a.HoldSurgeryTask(rec.Name, VersionOf(rec), "await operator", now)
	if err != nil {
		t.Fatal(err)
	}
	next, err := a.ReanchorSurgeryTask(TaskPlanRegistration{Name: rec.Name, Expected: VersionOf(held), TaskID: "revised-spec", Now: now.Add(time.Second)}, rec.TaskID, 1)
	if err != nil {
		t.Fatal(err)
	}
	if next.Status != model.TaskStatusWaitingHold || next.HoldReason != "await operator" || next.TaskID != "revised-spec" || next.PriorTaskIDs[0] != rec.TaskID {
		t.Fatalf("held revision lost state: %+v", next)
	}
}

func TestSurgeryRollbackRejectsNewerCommitment(t *testing.T) {
	a, rec, _ := surgeryOwnerFixture()
	checkpoint := a.BeginSurgery()
	a.tasks[rec.Name].Generation++
	if err := a.RollbackSurgery(checkpoint, nil); err == nil {
		t.Fatal("rollback erased successor generation")
	}
	if a.Task(rec.Name).Generation != rec.Generation+1 {
		t.Fatal("rejected rollback changed owner")
	}
}
