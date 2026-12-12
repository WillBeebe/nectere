package lifecycle

import (
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
	"reflect"
	"testing"
	"time"
)

func TestGateTaskDecisionAndDetachedTransition(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	task := &model.TaskRecord{Name: "task", Status: model.TaskStatusWaitingGate, Generation: 4, GateDeps: []model.TaskGateDepSpec{{GateID: "choice", OptionID: "yes"}}, PlanRegistered: true}
	gate := &model.AccordRecord{GateID: "choice", Phase: nex.AccordPhaseDecided, Outcome: &nex.AccordOutcome{WinningOptionID: "yes"}}
	cases := []struct {
		name  string
		gates map[string]*model.AccordRecord
		want  GateDecision
	}{{"pending", nil, GatePending}, {"ready", map[string]*model.AccordRecord{"choice": gate}, GateReady}, {"mismatch", map[string]*model.AccordRecord{"choice": {Phase: nex.AccordPhaseDecided, Outcome: &nex.AccordOutcome{WinningOptionID: "no"}}}, GateBlocked}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := model.CloneTask(task)
			decision := EvaluateGateTask(task, tc.gates, "choice")
			if decision != tc.want {
				t.Fatalf("decision=%v", decision)
			}
			next, err := ApplyGateTask(task, VersionOf(task), decision, now)
			if err != nil || next == nil {
				t.Fatalf("next=%+v err=%v", next, err)
			}
			if !reflect.DeepEqual(task, before) {
				t.Fatal("input mutated")
			}
			next.GateDeps[0].GateID = "changed"
			if task.GateDeps[0].GateID != "choice" {
				t.Fatal("output aliases input")
			}
		})
	}
	task.PlanRegistered = false
	if next, err := ApplyGateTask(task, VersionOf(task), GateReady, now); err != nil || next != nil {
		t.Fatal("unregistered task unlocked")
	}
	stale := VersionOf(task)
	stale.Generation++
	if _, err := ApplyGateTask(task, stale, GateBlocked, now); err == nil {
		t.Fatal("stale generation accepted")
	}
}
func TestAccordResolutionReceiptFenceAndDetachment(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	current := &model.AccordRecord{GateID: "g", AccordID: "a", Head: "old", Height: 3, Phase: nex.AccordPhaseOpen, ProposalPolicy: &model.AccordProposalPolicy{}}
	outcome := &nex.AccordOutcome{Phase: nex.AccordPhaseDecided, WinningOptionID: "yes"}
	receipt := AccordResolution{Expected: AccordVersionOf(current), GateID: "g", AccordID: "a", Head: "new", Height: 4, Phase: nex.AccordPhaseDecided, Outcome: outcome, Gate: nex.GateResolution{GateID: "g", AccordID: "a", Head: "new", Phase: nex.AccordPhaseDecided, OutcomeHash: outcome.Hash()}, UpdateFreeze: true, FreezePhase: nex.TwoPhaseAccordPhase("resolved"), Now: now}
	v3Receipt := receipt
	v3Receipt.OutcomeHashStyle = ProjectedV3OutcomeHash
	v3Receipt.Gate.OutcomeHash = nex.Hash(outcome)
	if _, err := ApplyAccordResolution(current, v3Receipt); err != nil {
		t.Fatalf("V3 projection: %v", err)
	}
	next, err := ApplyAccordResolution(current, receipt)
	if err != nil {
		t.Fatal(err)
	}
	if current.Phase != nex.AccordPhaseOpen || current.ProposalPolicy.Closed || next.Head != "new" || !next.ProposalPolicy.Closed {
		t.Fatalf("projection=%+v current=%+v", next, current)
	}
	next.Outcome.WinningOptionID = "modified"
	if receipt.Outcome.WinningOptionID != "yes" {
		t.Fatal("receipt outcome aliases result")
	}
	stale := receipt
	stale.Expected.Head = "other"
	if _, err := ApplyAccordResolution(current, stale); err == nil {
		t.Fatal("stale head accepted")
	}
	wrong := receipt
	wrong.Gate.OutcomeHash = "wrong"
	if _, err := ApplyAccordResolution(current, wrong); err == nil {
		t.Fatal("wrong receipt hash accepted")
	}
	if _, err := ApplyAccordResolution(next, receipt); err == nil {
		t.Fatal("terminal replay accepted")
	}
}
