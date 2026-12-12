package lifecycle

import (
	"fmt"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

func TestMemberTaskPolicyPreservesOrderExplicitSelectionAndPrefixScope(t *testing.T) {
	a := new(Aggregate)
	tasks := map[string]*model.TaskRecord{
		"reported":       {Name: "reported", Assignee: "worker", Status: model.TaskStatusReported, CostTier: "complex", Generation: 2},
		"active":         {Name: "active", Assignee: "worker", Status: model.TaskStatusActive, ReadOnly: true, CostTier: "standard", Generation: 3},
		"outside-order":  {Name: "outside-order", Assignee: "worker", Status: model.TaskStatusActive, CostTier: "critical", Generation: 10},
		"queue_ready":    {Name: "queue_ready", Status: model.TaskStatusUnclaimed, ReadOnly: true, CostTier: "trivial"},
		"queue_held":     {Name: "queue_held", Status: model.TaskStatusWaitingHold, CostTier: "critical"},
		"queue_assigned": {Name: "queue_assigned", Assignee: "someone", Status: model.TaskStatusWaitingDeps, CostTier: "critical"},
	}
	a.RestoreTasks(tasks, []string{"reported", "active"})
	c := a.MemberTaskContext("worker", "", "")
	if c.Selected == nil || !c.Selected.ReadOnly || c.Selected.CostTier != "standard" || c.Requested {
		t.Fatalf("active order precedence lost: %+v", c)
	}
	c.Selected.CostTier = "changed"
	if a.Task("active").CostTier != "standard" {
		t.Fatal("task policy leaks mutable owner")
	}
	c = a.MemberTaskContext("worker", "reported", "")
	if !c.Requested || c.Selected.CostTier != "complex" {
		t.Fatal("explicit target lost precedence")
	}
	c = a.MemberTaskContext("idle", "", "queue_")
	if len(c.Prefix) != 1 || !c.Prefix[0].ReadOnly || c.Prefix[0].CostTier != "trivial" {
		t.Fatalf("prefix included held/assigned task: %+v", c)
	}
	if got := a.ActiveMemberTaskGeneration("worker", ""); got != 3 {
		t.Fatalf("generation changed ordering scope: %d", got)
	}
	if got := a.ActiveMemberTaskGeneration("worker", "outside-order"); got != 10 {
		t.Fatalf("explicit generation=%d", got)
	}
}
func TestMemberTaskPolicyDoesNotCloneWholeTaskRecords(t *testing.T) {
	a := new(Aggregate)
	tasks := make(map[string]*model.TaskRecord, 4096)
	order := make([]string, 4096)
	for i := range order {
		name := fmt.Sprintf("task-%d", i)
		order[i] = name
		tasks[name] = &model.TaskRecord{Name: name, Status: model.TaskStatusAccepted, PriorTaskIDs: []string{"one", "two"}, OwnedPaths: []string{"a", "b"}}
	}
	tasks[order[4095]].Assignee = "worker"
	tasks[order[4095]].Status = model.TaskStatusActive
	a.RestoreTasks(tasks, order)
	allocations := testing.AllocsPerRun(20, func() {
		c := a.MemberTaskContext("worker", "", "")
		if c.Selected == nil {
			panic("selected task missing")
		}
	})
	if allocations > 2 {
		t.Fatalf("task policy copied unrelated records: %.0f allocations", allocations)
	}
}
