package lifecycle

import (
	"reflect"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestDependenciesPreservePinsAndSurgerySemantics(t *testing.T) {
	up := &model.TaskRecord{Name: "up", TaskID: "task", ProtocolID: "protocol", Status: model.TaskStatusAccepted, Outcome: nex.TaskAccepted,
		Result: &nex.TaskResult{Head: "head", Artifacts: []nex.TaskArtifact{{Slot: "report", Digest: "digest"}}}}
	task := &model.TaskRecord{Name: "down", PendingDeps: []model.PendingTaskDep{{TaskName: "up", Input: "source", Slot: "report", Outcome: nex.TaskAccepted}}}
	tasks := map[string]*model.TaskRecord{"up": up, "down": task}
	before := model.CloneTask(task)
	pins, ready, dead, soft, err := ResolveDependencies(tasks, task)
	if err != nil || !ready || dead != "" || soft || len(pins) != 1 || pins[0].TaskID != "task" || pins[0].ProtocolID != "protocol" || pins[0].Head != "head" || pins[0].Digest != "digest" {
		t.Fatalf("pins=%+v ready=%v dead=%q soft=%v err=%v", pins, ready, dead, soft, err)
	}
	if !reflect.DeepEqual(task, before) {
		t.Fatal("dependency evaluation mutated input")
	}
	up.Status, up.Outcome, up.Result = model.TaskStatusSuperseded, "", nil
	if _, ready, dead, _, err = ResolveDependencies(tasks, task); err != nil || ready || dead != "up" {
		t.Fatalf("hard dependency unexpectedly ready: %v %q %v", ready, dead, err)
	}
	task.PendingDeps[0].OnSkip = "continue"
	if pins, ready, dead, soft, err = ResolveDependencies(tasks, task); err != nil || !ready || !soft || dead != "" || len(pins) != 0 {
		t.Fatalf("soft skip: %+v %v %q %v %v", pins, ready, dead, soft, err)
	}
	up.Status = model.TaskStatusRejected
	if _, ready, dead, soft, err = ResolveDependencies(tasks, task); err != nil || ready || soft || dead != "up" {
		t.Fatal("rejected task must remain hard-dead, not a soft omitted task")
	}
}

func TestReadinessHonorsHoldsGatesAndDetachedPins(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	for _, status := range []string{model.TaskStatusWaitingHold, model.TaskStatusAccepted, model.TaskStatusSkipped, model.TaskStatusCancelled, model.TaskStatusSuperseded, model.TaskStatusBypassed, model.TaskStatusBlocked} {
		current := &model.TaskRecord{Status: status}
		if _, changed := ApplyReadiness(current, nil, true, true, false, now); changed || current.Status != status {
			t.Fatalf("reopened %s", status)
		}
	}
	task := &model.TaskRecord{Name: "task", Status: model.TaskStatusWaitingDeps, GateDeps: []model.TaskGateDepSpec{{GateID: "gate", OptionID: "yes"}}}
	for _, tc := range []struct {
		ready, mismatch bool
		want            string
	}{{false, false, model.TaskStatusWaitingGate}, {false, true, model.TaskStatusBlocked}, {true, false, model.TaskStatusUnclaimed}} {
		pins := []nex.TaskDependency{{Digest: "digest"}}
		next, changed := ApplyReadiness(task, pins, true, tc.ready, tc.mismatch, now)
		if !changed || next.Status != tc.want || task.Status != model.TaskStatusWaitingDeps {
			t.Fatalf("readiness %+v: %+v", tc, next)
		}
		pins[0].Digest = "changed"
		if next.PinnedDeps[0].Digest != "digest" {
			t.Fatal("retained caller pin slice")
		}
	}
}

func TestGateReadinessRequiresMatchingFinalDecision(t *testing.T) {
	task := &model.TaskRecord{GateDeps: []model.TaskGateDepSpec{{GateID: "gate", OptionID: "yes"}}}
	gate := &model.AccordRecord{Phase: nex.AccordPhaseOpen}
	accords := map[string]*model.AccordRecord{"gate": gate}
	if ready, mismatch := EvaluateGates(accords, task); ready || mismatch {
		t.Fatal("open gate must wait")
	}
	gate.Phase = nex.AccordPhaseDecided
	gate.Outcome = &model.AccordOutcome{WinningOptionID: "no"}
	if ready, mismatch := EvaluateGates(accords, task); ready || !mismatch {
		t.Fatal("different decision must block")
	}
	gate.Outcome.WinningOptionID = "yes"
	if ready, mismatch := EvaluateGates(accords, task); !ready || mismatch {
		t.Fatal("matching final gate must open")
	}
}
