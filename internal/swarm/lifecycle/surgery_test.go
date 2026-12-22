package lifecycle

import (
	"reflect"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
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

func TestSurgeryCheckpointRestoresMetadataAndSubscriptions(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	a := new(Aggregate)
	a.RestoreMetadata(&model.SwarmSnapshot{
		SwarmID:       "swm-cp",
		NexumGoalID:   "goal-1",
		NexumPlanHead: "head-0",
		Height:        4,
		UpdatedAt:     now,
		Paused:        false,
		Archived:      false,
	})
	a.RestoreMembers(map[string]*model.MemberRecord{
		"worker1": {
			Name:           "worker1",
			Role:           model.RoleWorker,
			State:          model.MemberStateWorking,
			ConversationID: "conv-w1",
			PublicID:       "pub-w1",
			Subscriptions:  []string{"task:root"},
			CreatedAt:      now,
		},
	})
	root := &model.TaskRecord{
		Name:               "root",
		Purpose:            "root task",
		AcceptanceCriteria: "criteria",
		Status:             model.TaskStatusUnclaimed,
		TaskID:             "spec-root",
		PlanRegistered:     true,
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	a.RestoreTasks(map[string]*model.TaskRecord{"root": root}, []string{"root"})

	// 1. Dry-run / full rollback (no committed chunks) restores Height, NexumPlanHead,
	// UpdatedAt, Paused, Archived, and member Subscriptions cleanly.
	cpFull := a.BeginSurgery()
	a.AdvanceCommitmentHeight(9)
	a.InstallPlanHead("head-9")
	a.SetPaused(true)
	a.SetArchived(true)
	a.Touch(now.Add(time.Minute))
	obs := ObserveEnrollment(a.Member("worker1"))
	if _, err := a.ReplaceMemberSubscriptions(obs, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := a.HoldSurgeryTask("root", VersionOf(root), "dry-run hold", now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := a.RollbackSurgery(cpFull, nil); err != nil {
		t.Fatalf("full rollback failed: %v", err)
	}
	if a.Height() != 4 || a.NexumPlanHead() != "head-0" || a.Paused() || a.Archived() || !a.UpdatedAt().Equal(now) {
		t.Fatalf("full rollback did not restore metadata: height=%d head=%q paused=%v archived=%v updated=%v",
			a.Height(), a.NexumPlanHead(), a.Paused(), a.Archived(), a.UpdatedAt())
	}
	if got := a.Member("worker1").Subscriptions; !reflect.DeepEqual(got, []string{"task:root"}) {
		t.Fatalf("full rollback lost member subscriptions: %v", got)
	}
	if a.Task("root").Status != model.TaskStatusUnclaimed {
		t.Fatalf("full rollback did not restore root task status: %s", a.Task("root").Status)
	}

	// 2. Partial rollback with committed chunks preserves advanced Height and NexumPlanHead
	// along with committed child tasks while still rolling back uncommitted tasks and metadata flags.
	cpPartial := a.BeginSurgery()
	if err := a.DeclareSplitTasks("root", VersionOf(root), []*model.TaskRecord{
		{Name: "sub1", Status: model.TaskStatusWaitingDeps, SupersededFrom: "root"},
		{Name: "sub2", Status: model.TaskStatusWaitingDeps, SupersededFrom: "root"},
	}); err != nil {
		t.Fatal(err)
	}
	sub1 := a.Task("sub1")
	if _, err := a.ReanchorSurgeryTask(TaskPlanRegistration{Name: "sub1", Expected: VersionOf(sub1), TaskID: "spec-sub1", Now: now.Add(2 * time.Minute)}, "", 0); err != nil {
		t.Fatal(err)
	}
	a.AdvanceCommitmentHeight(5)
	a.InstallPlanHead("head-5")
	a.SetPaused(true)
	a.Touch(now.Add(2 * time.Minute))
	if err := a.RollbackSurgery(cpPartial, []string{"sub1"}); err != nil {
		t.Fatalf("partial rollback failed: %v", err)
	}
	if a.Height() != 5 || a.NexumPlanHead() != "head-5" {
		t.Fatalf("partial rollback lost committed plan head/height: height=%d head=%q", a.Height(), a.NexumPlanHead())
	}
	if a.Paused() || !a.UpdatedAt().Equal(now) {
		t.Fatalf("partial rollback failed to restore non-plan metadata: paused=%v updated=%v", a.Paused(), a.UpdatedAt())
	}
	if !a.HasTask("sub1") || a.HasTask("sub2") {
		t.Fatalf("partial rollback expected sub1 kept and sub2 removed: hasSub1=%v hasSub2=%v", a.HasTask("sub1"), a.HasTask("sub2"))
	}
}

func TestAllTasksTerminal(t *testing.T) {
	a := new(Aggregate)
	if a.AllTasksTerminal() {
		t.Fatal("empty aggregate must not report AllTasksTerminal")
	}
	a.RestoreTasks(map[string]*model.TaskRecord{
		"t1": {Name: "t1", Status: model.TaskStatusAccepted},
		"t2": {Name: "t2", Status: model.TaskStatusUnclaimed},
	}, []string{"t1", "t2"})
	if a.AllTasksTerminal() {
		t.Fatal("aggregate with unclaimed task must not report AllTasksTerminal")
	}
	a.RestoreTasks(map[string]*model.TaskRecord{
		"t1": {Name: "t1", Status: model.TaskStatusAccepted},
		"t2": {Name: "t2", Status: model.TaskStatusSkipped},
		"t3": {Name: "t3", Status: model.TaskStatusBypassed},
		"t4": {Name: "t4", Status: model.TaskStatusSuperseded},
		"t5": {Name: "t5", Status: model.TaskStatusCancelled},
	}, []string{"t1", "t2", "t3", "t4", "t5"})
	if !a.AllTasksTerminal() {
		t.Fatal("expected AllTasksTerminal true when every task is terminal")
	}
}
