package lifecycle

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
	"reflect"
	"testing"
	"time"
)

func TestGateTaskDecisionAndDetachedTransition(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	task := &model.TaskRecord{Name: "task", Status: model.TaskStatusWaitingGate, Generation: 4, GateDeps: []model.TaskGateDepSpec{{GateID: "choice", OptionID: "yes"}}, PlanRegistered: true}
	gate := &model.AccordRecord{GateID: "choice", Phase: nex.AccordPhaseDecided, Outcome: &model.AccordOutcome{WinningOptionID: "yes"}}
	cases := []struct {
		name  string
		gates map[string]*model.AccordRecord
		want  GateDecision
	}{{"pending", nil, GatePending}, {"ready", map[string]*model.AccordRecord{"choice": gate}, GateReady}, {"mismatch", map[string]*model.AccordRecord{"choice": {Phase: nex.AccordPhaseDecided, Outcome: &model.AccordOutcome{WinningOptionID: "no"}}}, GateBlocked}}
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
	outcome := &model.AccordOutcome{Phase: nex.AccordPhaseDecided, WinningOptionID: "yes", WinningCommitment: nex.Hash("commit-yes")}
	receipt := AccordResolution{Expected: AccordVersionOf(current), GateID: "g", AccordID: "a", Head: "new", Height: 4, Phase: nex.AccordPhaseDecided, Outcome: outcome, Gate: nex.GateResolution{GateID: "g", AccordID: "a", Head: "new", Phase: nex.AccordPhaseDecided, WinningOptionID: "yes", WinningCommitment: outcome.WinningCommitment, OutcomeHash: outcome.Hash()}, UpdateFreeze: true, FreezePhase: nex.TwoPhaseAccordPhase("resolved"), Now: now}

	// ProjectedV3OutcomeHash: PublicAccordV3 binds GateResolution.OutcomeHash == Outcome.OutcomeHash (distinct from nex.Hash(outcome)).
	pubOutcome := model.CloneAccordOutcome(outcome)
	pubOutcome.OutcomeHash = nex.Hash("public-v3-outcome")
	pubReceipt := receipt
	pubReceipt.OutcomeHashStyle = ProjectedV3OutcomeHash
	pubReceipt.Outcome = pubOutcome
	pubReceipt.Gate.OutcomeHash = pubOutcome.OutcomeHash
	if _, err := ApplyAccordResolution(current, pubReceipt); err != nil {
		t.Fatalf("PublicAccordV3 projection failed: %v", err)
	}

	// ProjectedV3OutcomeHash: TwoPhaseSealed/Threshold leaves Outcome.OutcomeHash empty and binds Gate.OutcomeHash == Head/TallyDigest.
	sealedReceipt := receipt
	sealedReceipt.OutcomeHashStyle = ProjectedV3OutcomeHash
	sealedReceipt.Gate.OutcomeHash = sealedReceipt.Head
	if _, err := ApplyAccordResolution(current, sealedReceipt); err != nil {
		t.Fatalf("TwoPhaseSealed/Threshold projection failed: %v", err)
	}

	// ProjectedV3OutcomeHash fallback: Gate.OutcomeHash == nex.Hash(outcome) when Outcome.OutcomeHash is empty.
	fallbackReceipt := receipt
	fallbackReceipt.OutcomeHashStyle = ProjectedV3OutcomeHash
	fallbackReceipt.Gate.OutcomeHash = nex.Hash(outcome)
	if _, err := ApplyAccordResolution(current, fallbackReceipt); err != nil {
		t.Fatalf("ProjectedV3OutcomeHash fallback failed: %v", err)
	}

	// Reject mismatched Gate/Outcome alignment and hash mismatches under ProjectedV3OutcomeHash.
	for name, mutate := range map[string]func(*AccordResolution){
		"winning_option_mismatch":     func(r *AccordResolution) { r.Gate.WinningOptionID = "no" },
		"winning_commitment_mismatch": func(r *AccordResolution) { r.Gate.WinningCommitment = nex.Hash("other") },
		"outcome_phase_mismatch": func(r *AccordResolution) {
			cp := model.CloneAccordOutcome(r.Outcome)
			cp.Phase = nex.AccordPhaseDeadlocked
			r.Outcome = cp
		},
		"deadlock_reason_mismatch": func(r *AccordResolution) { r.Gate.DeadlockReason = nex.DeadlockTie },
		"public_hash_mismatch":     func(r *AccordResolution) { r.Gate.OutcomeHash = nex.Hash("tampered") },
	} {
		bad := pubReceipt
		mutate(&bad)
		if _, err := ApplyAccordResolution(current, bad); err == nil {
			t.Fatalf("%s unexpectedly accepted", name)
		}
	}
	badSealed := sealedReceipt
	badSealed.Gate.OutcomeHash = nex.Hash("wrong-head")
	if _, err := ApplyAccordResolution(current, badSealed); err == nil {
		t.Fatal("mismatched sealed head/outcome hash unexpectedly accepted")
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
