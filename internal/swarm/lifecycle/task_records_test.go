package lifecycle

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestAggregateTaskRecordsDetachEveryBoundary(t *testing.T) {
	rec, transition := reviewFixture()
	var a Aggregate
	a.RestoreTasks(map[string]*model.TaskRecord{rec.Name: rec}, []string{rec.Name})
	original := a.Task(rec.Name)
	rec.RequiredWitnesses[0] = "changed-input"
	if a.Task(rec.Name).RequiredWitnesses[0] != original.RequiredWitnesses[0] {
		t.Fatal("restore retained input alias")
	}
	view := a.Tasks()
	view[rec.Name].RequiredWitnesses[0] = "changed-output"
	delete(view, rec.Name)
	order := a.TaskOrder()
	order[0] = "changed-order"
	if a.Task(rec.Name).RequiredWitnesses[0] != original.RequiredWitnesses[0] || a.TaskOrder()[0] != rec.Name {
		t.Fatal("read leaked mutable state")
	}
	token, owned, err := a.AcquireTaskOperation(rec.Name, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer a.ReleaseTaskOperation(rec.Name, token, owned)
	result, err := a.CommitReview(rec.Name, token, transition)
	if err != nil {
		t.Fatal(err)
	}
	result.Task.Reviews[0].Assessment = "mutated result"
	if a.Task(rec.Name).Reviews[0].Assessment == "mutated result" {
		t.Fatal("command result aliased canonical record")
	}
	if _, err = a.CommitReview(rec.Name, token, transition); err == nil {
		t.Fatal("stale review replay accepted")
	}
}

func TestAggregateTaskCommandsRespectReservation(t *testing.T) {
	var a Aggregate
	now := time.Now().UTC()
	rec := &model.TaskRecord{Name: "task", Status: model.TaskStatusWaitingDeps, CreatedAt: now, UpdatedAt: now}
	if err := a.DeclareTasks([]*model.TaskRecord{rec}); err != nil {
		t.Fatal(err)
	}
	token, owned, err := a.AcquireTaskOperation("task", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.MarkTaskAwaitingDependencies("task", VersionOf(rec), now); err == nil {
		t.Fatal("unreserved command changed busy task")
	}
	if _, _, err = a.RefreshTaskReadiness("task", VersionOf(rec), token+1, nil, true, true, false, now); err == nil {
		t.Fatal("wrong token accepted")
	}
	a.ReleaseTaskOperation("task", token, owned)
	registered, err := a.RegisterTaskPlan(TaskPlanRegistration{Name: "task", Expected: VersionOf(rec), TaskID: "spec", Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if registered.Status != model.TaskStatusUnclaimed {
		t.Fatalf("status=%s", registered.Status)
	}
	a.RollbackUnregisteredTasks([]string{"task"})
	if !a.HasTask("task") {
		t.Fatal("rollback deleted committed task")
	}
}
