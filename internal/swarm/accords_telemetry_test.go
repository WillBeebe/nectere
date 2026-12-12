package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAccordsTelemetryGateTaskTransitions(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	tUnlock := t0.Add(250 * time.Millisecond)

	t1 := &TaskRecord{Name: "t_gate_ok", PlanRegistered: true, GateDeps: []TaskGateDepSpec{{GateID: "g1", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_a"}}}
	initTaskPhaseLocked(t1, accordTaskStatusWaitingGate, t0)

	t2 := &TaskRecord{Name: "t_gate_blocked", PlanRegistered: true, GateDeps: []TaskGateDepSpec{{GateID: "g1", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}}}
	initTaskPhaseLocked(t2, accordTaskStatusWaitingGate, t0)

	ls := liveFromSnapshotForTest(&liveSwarm{}, &SwarmSnapshot{
		SwarmID:   "swm-gate-tel",
		TaskOrder: []string{"t_gate_ok", "t_gate_blocked"},
		Tasks: map[string]*TaskRecord{
			"t_gate_ok":      t1,
			"t_gate_blocked": t2,
		},
		Accords: map[string]*AccordRecord{
			"g1": {
				GateID: "g1",
				Phase:  nex.AccordPhaseDecided,
				Outcome: &nex.AccordOutcome{
					WinningOptionID: "opt_a",
				},
			},
		},
	})

	unlocked, blocked := (*Manager)(nil).reconcileGateDependentTasksLocked(ls, "g1", tUnlock)
	if len(unlocked) != 1 || unlocked[0] != "t_gate_ok" {
		t.Fatalf("expected [t_gate_ok] unlocked, got %v", unlocked)
	}
	if len(blocked) != 1 || blocked[0] != "t_gate_blocked" {
		t.Fatalf("expected [t_gate_blocked] blocked, got %v", blocked)
	}
	t1, t2 = ls.aggregate.Task(t1.Name), ls.aggregate.Task(t2.Name)
	if t1.FirstReadyAt == nil || !t1.FirstReadyAt.Equal(tUnlock) {
		t.Fatalf("expected t1.FirstReadyAt=%v, got %v", tUnlock, t1.FirstReadyAt)
	}
	if t1.PhaseDurationsMs[accordTaskStatusWaitingGate] != 250 {
		t.Fatalf("expected t1 waiting_gate duration 250ms, got %d", t1.PhaseDurationsMs[accordTaskStatusWaitingGate])
	}
	if t2.PhaseDurationsMs[accordTaskStatusWaitingGate] != 250 {
		t.Fatalf("expected t2 waiting_gate duration 250ms, got %d", t2.PhaseDurationsMs[accordTaskStatusWaitingGate])
	}
}

func TestAccordsTelemetrySealedPaillierAndVerifyProofs(t *testing.T) {
	before := telemetry.Default().Nexum.Snapshot()

	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "v1", "v2")
	autoResTrue := true
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_tel_sealed",
		Purpose:      "Telemetry test sealed accord",
		Privacy:      nex.BallotPrivacySealedPaillier,
		AutoResolve:  &autoResTrue,
		Voters:       []string{"v1", "v2"},
		Options: []AccordOptionSpec{
			{ID: "opt_a", Title: "Option A"},
			{ID: "opt_b", Title: "Option B"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}

	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      sid,
		CallerConvID: convs["v1"],
		GateID:       "g_tel_sealed",
		OptionID:     "opt_a",
		Rationale:    "prefer opt_a",
	}); err != nil {
		t.Fatalf("CastAccordBallot(v1): %v", err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      sid,
		CallerConvID: convs["v2"],
		GateID:       "g_tel_sealed",
		OptionID:     "opt_a",
		Rationale:    "agree opt_a",
	}); err != nil {
		t.Fatalf("CastAccordBallot(v2): %v", err)
	}

	rep, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil {
		t.Fatalf("VerifySwarmProofs: %v", err)
	}
	if !rep.AllVerified {
		t.Fatalf("expected AllVerified=true, got %+v", rep)
	}

	after := telemetry.Default().Nexum.Snapshot()
	if after.PaillierEncrypt.Count < before.PaillierEncrypt.Count+2 {
		t.Fatalf("expected PaillierEncrypt.Count >= %d, got %d", before.PaillierEncrypt.Count+2, after.PaillierEncrypt.Count)
	}
	if after.PaillierProve.Count != before.PaillierProve.Count {
		t.Fatalf("expected PaillierProve.Count unchanged (%d) since EncryptSealedBallotWithOpenings is a single SDK call, got %d", before.PaillierProve.Count, after.PaillierProve.Count)
	}
	if after.PaillierTally.Count < before.PaillierTally.Count+1 {
		t.Fatalf("expected PaillierTally.Count >= %d, got %d", before.PaillierTally.Count+1, after.PaillierTally.Count)
	}
	if after.VerifySwarmProofs.Count < before.VerifySwarmProofs.Count+1 {
		t.Fatalf("expected VerifySwarmProofs.Count >= %d, got %d", before.VerifySwarmProofs.Count+1, after.VerifySwarmProofs.Count)
	}
}
