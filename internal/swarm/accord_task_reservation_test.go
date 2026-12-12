package swarm

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAccordRefusalReservesWholeTaskMutationSet(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	ls := &liveSwarm{state: &SwarmSnapshot{Tasks: map[string]*TaskRecord{
		"first":  {Name: "first", Status: TaskStatusWaitingGate},
		"busy":   {Name: "busy", Status: TaskStatusUnclaimed},
		"active": {Name: "active", Status: TaskStatusActive},
	}}}
	rec := &AccordRecord{GateID: "refusal", EvidenceTasks: []string{"first", "first", "busy", "active", "missing"}}
	res := &AccordActuationResult{Disposition: "refuse", WinningOptionID: "stop"}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	token, owned, err := ls.acquireTaskOpLocked("busy", 0)
	if err != nil {
		t.Fatal(err)
	}
	firstBefore, busyBefore := cloneTask(ls.state.Tasks["first"]), cloneTask(ls.state.Tasks["busy"])
	err = ls.actuateDispositionLocked(rec, res, now)
	if err == nil || !strings.Contains(err.Error(), "another operation already in progress") {
		t.Fatalf("reserved task did not defer refusal: %v", err)
	}
	if !reflect.DeepEqual(firstBefore, ls.state.Tasks["first"]) || !reflect.DeepEqual(busyBefore, ls.state.Tasks["busy"]) || len(ls.aggregate.Attention()) != 0 || res.Actuated || res.AppliedDisposition != "" || len(res.AffectedTasks) != 0 {
		t.Fatalf("refusal partially applied before all reservations succeeded: result=%+v state=%+v", res, ls.state)
	}
	if ls.aggregate.TaskOperationCount() != 1 || ls.aggregate.TaskOperationToken("busy") != token {
		t.Fatalf("refusal leaked a reservation or stole the existing one: %v", ls.aggregate)
	}
	ls.releaseTaskOpLocked("busy", token, owned)
	if err := ls.actuateDispositionLocked(rec, res, now); err != nil {
		t.Fatal(err)
	}
	if !res.Actuated || !reflect.DeepEqual(res.AffectedTasks, []string{"first", "busy"}) || len(ls.aggregate.Attention()) != 1 || ls.aggregate.TaskOperationCount() != 0 {
		t.Fatalf("retry did not apply once and release all reservations: result=%+v reservations=%v", res, ls.aggregate)
	}
	if ls.state.Tasks["first"].Status != TaskStatusBlocked || ls.state.Tasks["busy"].ResolutionDisposition != "refuse" || ls.state.Tasks["active"].Status != TaskStatusActive {
		t.Fatal("refusal retry changed the wrong task set")
	}
}

func TestAccordGateReconciliationPreservesReservedTask(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	task := &TaskRecord{Name: "task", Status: TaskStatusWaitingGate, PlanRegistered: true, GateDeps: []TaskGateDepSpec{{GateID: "gate", OptionID: "yes"}}}
	ls := &liveSwarm{state: &SwarmSnapshot{Tasks: map[string]*TaskRecord{"task": task}, TaskOrder: []string{"task"}, Accords: map[string]*AccordRecord{"gate": {GateID: "gate", Phase: nex.AccordPhaseDecided, Outcome: &nex.AccordOutcome{WinningOptionID: "yes"}}}}}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	token, owned, err := ls.acquireTaskOpLocked("task", 0)
	if err != nil {
		t.Fatal(err)
	}
	before := cloneTask(task)
	unlocked, blocked := (*Manager)(nil).reconcileGateDependentTasksLocked(ls, "gate", now)
	if !reflect.DeepEqual(before, task) || len(unlocked) != 0 || len(blocked) != 0 || ls.aggregate.TaskOperationToken("task") != token {
		t.Fatal("gate reconciliation crossed the existing task reservation")
	}
	ls.releaseTaskOpLocked("task", token, owned)
	unlocked, blocked = (*Manager)(nil).reconcileGateDependentTasksLocked(ls, "gate", now)
	if task.Status != TaskStatusUnclaimed || !reflect.DeepEqual(unlocked, []string{"task"}) || len(blocked) != 0 {
		t.Fatalf("unreserved gate reconciliation did not unlock task: status=%s unlocked=%v blocked=%v", task.Status, unlocked, blocked)
	}
}
