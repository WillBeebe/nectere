package lifecycle

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestTaskOperationsDurableHoldSurvivesInheritedCleanup(t *testing.T) {
	var operations TaskOperations
	token, owned, err := operations.Acquire("task", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := operations.SetWitnesses("task", token, []string{"witness"}); err != nil {
		t.Fatal(err)
	}
	if err := operations.Hold("task", token, "durable-claim"); err != nil {
		t.Fatal(err)
	}
	operations.ClearWitnesses("task", token)
	operations.Release("task", token, owned)
	if operations.Token("task") != token || operations.ProvisionalWitnessLoads(nil, []string{"witness"})["witness"] != 1 {
		t.Fatal("cleanup released unresolved command or provisional witness load")
	}
	if _, _, err := operations.Acquire("task", token); err == nil {
		t.Fatal("inherited token bypassed durable hold")
	}
	if err := operations.CompleteHold("task", token, "other-claim"); err == nil {
		t.Fatal("different operation released durable hold")
	}
	if err := operations.CompleteHold("task", token, "durable-claim"); err != nil {
		t.Fatal(err)
	}
	operations.Release("task", token, owned)
	if operations.Token("task") != 0 {
		t.Fatal("completed operation retained reservation")
	}
}

func TestTaskOperationsPreserveOwnerAcrossBorrowAndStaleRelease(t *testing.T) {
	var operations TaskOperations
	first, owned, err := operations.Acquire("task", 0)
	if err != nil || !owned || first == 0 {
		t.Fatalf("acquire=%d,%v,%v", first, owned, err)
	}
	if _, _, err := operations.Acquire("task", 0); err == nil {
		t.Fatal("concurrent command admitted")
	}
	borrowed, borrowOwn, err := operations.Acquire("task", first)
	if err != nil || borrowOwn || borrowed != first {
		t.Fatal("reservation inheritance failed")
	}
	operations.Release("task", borrowed, borrowOwn)
	if operations.Token("task") != first {
		t.Fatal("borrowed command released its parent reservation")
	}
	operations.Release("task", first, owned)
	second, _, err := operations.Acquire("task", 0)
	if err != nil || second == first {
		t.Fatal("replacement reused operation identity")
	}
	operations.Release("task", first, true)
	if operations.Token("task") != second || operations.Len() != 1 {
		t.Fatal("late release removed replacement reservation")
	}
	if _, _, err := operations.Acquire("task", first); err == nil {
		t.Fatal("stale inherited token admitted")
	}
}

func TestTaskOperationsOwnWitnessAssignments(t *testing.T) {
	var operations TaskOperations
	token, _, _ := operations.Acquire("pending", 0)
	witnesses := []string{"a", "b"}
	if err := operations.SetWitnesses("pending", token, witnesses); err != nil {
		t.Fatal(err)
	}
	witnesses[0] = "changed"
	tasks := map[string]*model.TaskRecord{"pending": {Status: model.TaskStatusUnclaimed}}
	loads := operations.ProvisionalWitnessLoads(tasks, []string{"a", "b"})
	if loads["a"] != 1 || loads["b"] != 1 {
		t.Fatalf("witness input retained: %v", loads)
	}
	loads["a"] = 99
	if operations.ProvisionalWitnessLoads(tasks, []string{"a"})["a"] != 1 {
		t.Fatal("witness load result aliases owner")
	}
	operations.ClearWitnesses("pending", token+1)
	if operations.ProvisionalWitnessLoads(tasks, []string{"a"})["a"] != 1 {
		t.Fatal("stale clear removed owner assignment")
	}
	tasks["pending"].Status = model.TaskStatusActive
	if len(operations.ProvisionalWitnessLoads(tasks, []string{"a", "b"})) != 0 {
		t.Fatal("committed witness assignment counted twice")
	}
	tasks["pending"].Status = model.TaskStatusUnclaimed
	operations.Release("pending", token, true)
	if len(operations.ProvisionalWitnessLoads(tasks, []string{"a", "b"})) != 0 {
		t.Fatal("released reservation retained witness assignment")
	}
}
