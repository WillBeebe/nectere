package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

type captureEscalationNotifier struct {
	mu     sync.Mutex
	events []EscalationEvent
}

func (c *captureEscalationNotifier) NotifyEscalation(ev EscalationEvent) {
	c.mu.Lock()
	c.events = append(c.events, ev)
	c.mu.Unlock()
}

func (c *captureEscalationNotifier) snapshot() []EscalationEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.events)
}

func TestCoordinatorOnlyAndEscalatableAttentionKinds(t *testing.T) {
	cases := []struct {
		name            string
		kind            string
		wantCoordOnly   bool
		wantEscalatable bool
	}{
		{name: "rework_exhausted", kind: EscalationKindReworkExhausted, wantCoordOnly: true, wantEscalatable: false},
		{name: "accord_deadlocked", kind: EscalationKindAccordDeadlocked, wantCoordOnly: true, wantEscalatable: false},
		{name: "spec_defect", kind: EscalationKindSpecDefect, wantCoordOnly: true, wantEscalatable: false},
		{name: "spec_defect_reported", kind: EscalationKindSpecDefectReported, wantCoordOnly: true, wantEscalatable: false},
		{name: "spec_defect_renegotiate", kind: EscalationKindSpecDefectRenegotiate, wantCoordOnly: true, wantEscalatable: false},
		{name: "accord_refused", kind: EscalationKindAccordRefused, wantCoordOnly: true, wantEscalatable: false},
		{name: "accord_hold", kind: EscalationKindAccordHold, wantCoordOnly: true, wantEscalatable: false},
		{name: "accord_renegotiate", kind: EscalationKindAccordRenegotiate, wantCoordOnly: true, wantEscalatable: false},
		{name: "case_and_space_trimmed", kind: "  SPEC_DEFECT_RENEGOTIATE \t", wantCoordOnly: true, wantEscalatable: false},
		{name: "rework_upper", kind: "REWORK_EXHAUSTED", wantCoordOnly: true, wantEscalatable: false},

		{name: "pending_permission", kind: EscalationKindPendingPermission, wantCoordOnly: false, wantEscalatable: true},
		{name: "pending_question", kind: EscalationKindPendingQuestion, wantCoordOnly: false, wantEscalatable: true},
		{name: "budget_threshold", kind: EscalationKindBudgetThreshold, wantCoordOnly: false, wantEscalatable: true},
		{name: "effect_quarantined", kind: EscalationKindEffectQuarantined, wantCoordOnly: false, wantEscalatable: true},
		{name: "custom", kind: EscalationKindCustom, wantCoordOnly: false, wantEscalatable: true},
		{name: "custom_subkind", kind: "custom:deploy_gate", wantCoordOnly: false, wantEscalatable: true},
		{name: "human_upper_trimmed", kind: "  Pending_Permission ", wantCoordOnly: false, wantEscalatable: true},

		{name: "empty", kind: "", wantCoordOnly: false, wantEscalatable: false},
		{name: "wake", kind: "wake", wantCoordOnly: false, wantEscalatable: false},
		{name: "system", kind: "system", wantCoordOnly: false, wantEscalatable: false},
		{name: "info", kind: "info", wantCoordOnly: false, wantEscalatable: false},
		{name: "permission_resolved", kind: "permission_resolved", wantCoordOnly: false, wantEscalatable: false},
		{name: "question_answered", kind: "question_answered", wantCoordOnly: false, wantEscalatable: false},
		{name: "model_escalated", kind: "model_escalated", wantCoordOnly: false, wantEscalatable: false},
		{name: "model_cascaded", kind: "model_cascaded", wantCoordOnly: false, wantEscalatable: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsCoordinatorOnlyAttentionKind(tc.kind); got != tc.wantCoordOnly {
				t.Fatalf("IsCoordinatorOnlyAttentionKind(%q) = %v, want %v", tc.kind, got, tc.wantCoordOnly)
			}
			if got := IsEscalatableAttentionKind(tc.kind); got != tc.wantEscalatable {
				t.Fatalf("IsEscalatableAttentionKind(%q) = %v, want %v", tc.kind, got, tc.wantEscalatable)
			}
		})
	}
}

func TestEmitEscalation_RejectsCoordinatorOnlyKinds(t *testing.T) {
	f := newTestHarness(t, withNoLS()).initSwarm("conv-coord-emit", "EmitEscalation filter", "Reject coordinator-only kinds")
	notif := &captureEscalationNotifier{}
	f.mgr.SetEscalationNotifier(notif)

	for _, kind := range []string{
		EscalationKindReworkExhausted,
		EscalationKindAccordDeadlocked,
		EscalationKindSpecDefect,
		EscalationKindSpecDefectReported,
		EscalationKindSpecDefectRenegotiate,
		EscalationKindAccordRefused,
		EscalationKindAccordHold,
		EscalationKindAccordRenegotiate,
	} {
		if err := f.mgr.EmitEscalation(f.id, AttentionEvent{ID: "bad-" + kind, Kind: kind, Summary: "should fail"}); err == nil {
			t.Fatalf("EmitEscalation(%q) succeeded, want error", kind)
		}
	}
	if got := notif.snapshot(); len(got) != 0 {
		t.Fatalf("expected 0 escalation notifications, got %+v", got)
	}
}

func TestAccordActuationAndSpecDefect_InformationalAndUrgentCoordWake(t *testing.T) {
	ctx := context.Background()
	ls := newTestFakeLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	noErr(t, err, "NewManager")
	t.Cleanup(mgr.Close)
	mgr.SetTimingForTests(10*time.Millisecond, 5*time.Millisecond)
	notif := &captureEscalationNotifier{}
	mgr.SetEscalationNotifier(notif)

	coordConv := "conv-coord-route"
	ls.setStatus(coordConv, "CASCADE_RUN_STATUS_IDLE")
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Coordinator-Only Routing Test",
		GoalPurpose:       "Verify accord refused/hold/renegotiate and spec_defect routes",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
	})
	noErr(t, err, "InitSwarm")
	sid := snap.SwarmID
	_, _ = mgr.MarkWait(sid, coordConv, WakeModeEvents)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker", StartParked: true})
	noErr(t, err, "SpawnMember(w1)")
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verifier", StartParked: true})
	noErr(t, err, "SpawnMember(v1)")

	for _, disp := range []string{"refuse", "renegotiate", "hold"} {
		gateID := "g-" + disp
		autoRes := true
		_, err := mgr.OpenAccord(OpenAccordRequest{
			SwarmID:            sid,
			CallerConvID:       coordConv,
			GateID:             gateID,
			Purpose:            "Test disposition " + disp,
			Voters:             []string{"v1"},
			AutoResolve:        &autoRes,
			AutoActuateBinding: true,
			Options: []AccordOptionSpec{
				{ID: "opt_" + disp, Title: "Choose " + disp, Disposition: disp},
			},
			OptionBindings: map[string]nex.OptionBinding{
				"opt_" + disp: {
					Kind:           nex.BindingDisposition,
					Disposition:    disp,
					ActionHash:     nex.Hash(disp + ":" + gateID),
					ParametersHash: nex.Hash(`{"gate":"` + gateID + `"}`),
				},
			},
		})
		noErr(t, err, "OpenAccord "+disp)
		_, err = mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: v1.ConversationID, GateID: gateID,
			OptionID: "opt_" + disp, Position: nex.BallotApprove, Rationale: "Choose " + disp,
		})
		noErr(t, err, "CastAccordBallot "+disp)
	}

	_, err = mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_spec", Purpose: "Spec defect task",
		Witnesses: []string{"v1"}, DissentPolicy: "block",
	})
	noErr(t, err, "CreateTask(t_spec)")
	_, err = mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_spec", Assignee: "w1", Witness: "v1",
	})
	noErr(t, err, "ClaimTask(t_spec)")
	_, err = mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_spec",
		Outcome: nex.WorkSpecDefect, Content: "Spec contradiction", Summary: "Contradictory spec",
	})
	noErr(t, err, "ReportWork(WorkSpecDefect)")
	_, err = mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_spec",
		Dissent: true, Assessment: "Confirmed spec contradiction",
	})
	noErr(t, err, "WitnessReview(t_spec)")

	cur, ok := mgr.GetSwarm(sid)
	wantTrue(t, ok, "GetSwarm")
	wantKinds := map[string]bool{
		EscalationKindAccordRefused:         false,
		EscalationKindAccordRenegotiate:     false,
		EscalationKindAccordHold:            false,
		EscalationKindSpecDefectReported:    false,
		EscalationKindSpecDefectRenegotiate: false,
	}
	for _, ev := range cur.Attention {
		if ev.Pending {
			t.Fatalf("expected 0 pending attention events, found pending: %+v", ev)
		}
		if _, tracked := wantKinds[ev.Kind]; tracked {
			wantKinds[ev.Kind] = true
		}
	}
	for k, seen := range wantKinds {
		wantTrue(t, seen, "missing informational attention row for %q", k)
	}
	if got := notif.snapshot(); len(got) != 0 {
		t.Fatalf("expected 0 escalation notifications, got %+v", got)
	}

	unreadFalse := false
	sysBoard, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: sid, CallerConvID: coordConv, UnreadOnly: &unreadFalse, Kinds: []string{BoardKindSystem},
	})
	noErr(t, err, "ReadBoardWithOptions(system)")
	sysSeen := map[string]bool{}
	for _, e := range sysBoard.Entries {
		sysSeen[e.Action] = true
		if _, tracked := wantKinds[e.Action]; tracked {
			if len(e.Mentions) != 1 || e.Mentions[0] != RoleCoordinator {
				t.Fatalf("system audit entry %q must mention only @coordinator, got %v", e.Action, e.Mentions)
			}
		}
	}
	for k := range wantKinds {
		wantTrue(t, sysSeen[k], "missing BoardKindSystem audit entry for %q", k)
	}

	checkUrgentHint := func(substr string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			for _, msg := range ls.sentFor(coordConv) {
				if strings.Contains(fmt.Sprint(msg), substr) {
					return
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("missing urgent @coordinator wake containing %q; got %+v", substr, ls.sentFor(coordConv))
	}
	checkUrgentHint("[ACCORD REFUSED]")
	checkUrgentHint(`outcome="reject", disposition="refuse"`)
	checkUrgentHint("[ACCORD RENEGOTIATE]")
	checkUrgentHint("[ACCORD HOLD]")
	checkUrgentHint("reported specification_defect_reported")
	checkUrgentHint("SPEC DEFECT RENEGOTIATION")
}
