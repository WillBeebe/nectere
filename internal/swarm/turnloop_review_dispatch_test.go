package swarm

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestTurnLoop_TwoWitnessTaskWakesBothInSingleDecision(t *testing.T) {
	ctx := context.Background()
	mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC), "boot-dual-wit")
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "dual-witness-wake", false)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1",
		Role: RoleWorker, Brief: "Worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-a",
		Role: RoleVerifier, Model: "opus-high", StartParked: true, Brief: "Cross-family verifier A",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-a): %v", err)
	}
	v2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-b",
		Role: RoleVerifier, Model: "pro", StartParked: true, Brief: "Cross-family verifier B",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-b): %v", err)
	}

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-dual-wit.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   16,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t-dual",
		Purpose:   "Require 2 independent cross-family witnesses",
		Witnesses: []string{v1.Name, v2.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t-dual", Assignee: w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t-dual",
		Content: "dual-witness deliverable", Summary: "ready for 2/2 review", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}

	// Both verifiers are deferred to TurnLoop (0 wakes before ObserveLogicalTurn).
	if len(fakeLS.sentFor(v1.ConversationID)) != 0 || len(fakeLS.sentFor(v2.ConversationID)) != 0 {
		t.Fatalf("expected 0 pre-TurnLoop wakes, got v1=%d v2=%d",
			len(fakeLS.sentFor(v1.ConversationID)), len(fakeLS.sentFor(v2.ConversationID)))
	}

	// ONE single TurnLoop decision must budget and wake BOTH assigned verifiers!
	cyc, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
		EventID:       "turn-dual-1",
		Source:        contract.SourceDriver,
		Runtime:       contract.RuntimeCodex,
		SwarmID:       snap.SwarmID,
		MemberName:    w1.Name,
		MemberRole:    contract.RoleWorker,
		LogicalTurnID: "turn-dual-1",
		Phase:         contract.PhasePostTurn,
		TaskName:      "t-dual",
		TaskGeneration: 1,
		Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
	})
	if err != nil {
		t.Fatalf("ObserveLogicalTurn: %v", err)
	}
	if len(cyc.Snapshot.Frontier.EligibleReviews) != 2 {
		t.Fatalf("expected 2 EligibleReviewView slots for 2 unwoken witnesses, got %d (%+v)",
			len(cyc.Snapshot.Frontier.EligibleReviews), cyc.Snapshot.Frontier.EligibleReviews)
	}

	foundVerify2 := false
	for _, r := range cyc.ActionResults {
		if r.ReceiptRef == "verify:woken=2,spawned=0" {
			foundVerify2 = true
		}
	}
	if !foundVerify2 {
		t.Fatalf("expected ActionStartVerification receipt verify:woken=2,spawned=0, got results=%+v", cyc.ActionResults)
	}
	fakeLS.waitSentContains(t, v1.ConversationID, "t-dual", 2*time.Second)
	fakeLS.waitSentContains(t, v2.ConversationID, "t-dual", 2*time.Second)
}

func TestTurnLoop_PostReworkWitnessReviewUsesPreReworkGenNoDedupCollision(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 22, 9, 30, 0, 0, time.UTC), "boot-rework-dedup")

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "rework-gen-dedup", false)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1",
		Role: RoleWorker, Brief: "Worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-1",
		Role: RoleVerifier, Model: "opus-high", StartParked: true, Brief: "Verifier",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-1): %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t-rework",
		Purpose:   "Verify gen-1 dissent does not collide with gen-2 review EventID",
		Witnesses: []string{v1.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t-rework", Assignee: w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-rework-dedup.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   16,
		DisableAutoHooks: false,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// Gen 1 report + blocking dissent -> AutoSettle triggers AutoReclaim -> bumps Generation to 2!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t-rework",
		Content: "gen-1 draft with bug", Summary: "gen-1", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork(gen1): %v", err)
	}
	afterDissent, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t-rework",
		Dissent: true, Assessment: "gen-1 missing edge case handling",
	})
	if err != nil {
		t.Fatalf("WitnessReview(gen1 dissent): %v", err)
	}
	if afterDissent.Generation != 2 || afterDissent.Status != TaskStatusActive {
		t.Fatalf("expected auto-rework to bump gen to 2 Active, got gen=%d status=%s", afterDissent.Generation, afterDissent.Status)
	}

	// Gen 2 report + approval -> AutoSettle accepts task.
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t-rework",
		Content: "gen-2 fixed implementation", Summary: "gen-2", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork(gen2): %v", err)
	}
	afterApprove, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t-rework",
		Dissent: false, Assessment: "gen-2 verified clean",
	})
	if err != nil {
		t.Fatalf("WitnessReview(gen2 approve): %v", err)
	}
	if afterApprove.Status != TaskStatusAccepted || afterApprove.Generation != 2 {
		t.Fatalf("expected Accepted gen 2, got status=%s gen=%d", afterApprove.Status, afterApprove.Generation)
	}

	obs, err := ctrl.svc.Outbox().LoadAllTurnObservations(ctx)
	if err != nil {
		t.Fatalf("LoadAllTurnObservations: %v", err)
	}

	foundG1 := false
	foundG2 := false
	var ids []string
	for _, ob := range obs {
		id := ob.Event.EventID
		ids = append(ids, id)
		if strings.HasPrefix(id, "mgr-review-") && strings.Contains(id, "-g1-") && ob.Event.TaskGeneration == 1 {
			foundG1 = true
		}
		if strings.HasPrefix(id, "mgr-review-") && strings.Contains(id, "-g2-") && ob.Event.TaskGeneration == 2 {
			foundG2 = true
		}
	}
	if !foundG1 || !foundG2 {
		t.Fatalf("expected BOTH gen-1 and gen-2 mgr-review TurnEvents (no dedup collision), foundG1=%v foundG2=%v ids=%v",
			foundG1, foundG2, ids)
	}
}

func TestTurnLoop_SharedVerifiersDoNotOvercountAndLongTaskNamesKeepDistinctReviewIDs(t *testing.T) {
	ctx := context.Background()
	mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 22, 9, 45, 0, 0, time.UTC), "boot-shared-ver")
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "shared-verifiers-pack", false)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1",
		Role: RoleWorker, Brief: "Worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	vA, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-a",
		Role: RoleVerifier, Model: "opus-high", StartParked: true, Brief: "Verifier A",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-a): %v", err)
	}
	vB, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-b",
		Role: RoleVerifier, Model: "pro", StartParked: true, Brief: "Verifier B",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-b): %v", err)
	}
	vC, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-c",
		Role: RoleVerifier, Model: "pro", StartParked: true, Brief: "Verifier C",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-c): %v", err)
	}

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-shared-ver.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   16,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// Three long task names sharing a >28-char prefix:
	// - task1 uses ver-a + ver-b (2 distinct verifiers)
	// - task2 shares ver-a + adds ver-c (1 new distinct verifier)
	// - task3 shares ver-a + ver-b (0 new distinct verifiers; piggybacks on the same wave)
	t1 := "long_shared_prefix_task_name_alpha_001"
	t2 := "long_shared_prefix_task_name_alpha_002"
	t3 := "long_shared_prefix_task_name_alpha_003"
	for _, spec := range []struct {
		name string
		wits []string
	}{
		{t1, []string{vA.Name, vB.Name}},
		{t2, []string{vA.Name, vC.Name}},
		{t3, []string{vA.Name, vB.Name}},
	} {
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: spec.name,
			Purpose: "Shared verifier test", Witnesses: spec.wits,
		}); err != nil {
			t.Fatalf("CreateTask(%s): %v", spec.name, err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: spec.name, Assignee: w1.Name,
		}); err != nil {
			t.Fatalf("ClaimTask(%s): %v", spec.name, err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: spec.name,
			Content: "deliverable " + spec.name, Summary: "done", Outcome: nex.WorkCompleted,
		}); err != nil {
			t.Fatalf("ReportWork(%s): %v", spec.name, err)
		}
	}

	live, err := ctrl.ReadSwarmState(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReadSwarmState: %v", err)
	}
	if len(live.Frontier.EligibleReviews) != 3 {
		t.Fatalf("expected exactly 3 distinct verifier slots (ver-a, ver-b, ver-c), got %d (%+v)",
			len(live.Frontier.EligibleReviews), live.Frontier.EligibleReviews)
	}
	seenIDs := make(map[string]bool)
	for _, rv := range live.Frontier.EligibleReviews {
		if seenIDs[rv.ReviewID] {
			t.Fatalf("duplicate ReviewID detected for long prefix task names: %q (%+v)", rv.ReviewID, live.Frontier.EligibleReviews)
		}
		seenIDs[rv.ReviewID] = true
	}

	// Execute ONE single TurnLoop decision and verify ALL 3 tasks (including shared-verifier t3)
	// are dispatched to their assigned verifiers with verify:woken=3,spawned=0!
	cyc, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
		EventID:       "turn-shared-ver-1",
		Source:        contract.SourceDriver,
		Runtime:       contract.RuntimeCodex,
		SwarmID:       snap.SwarmID,
		MemberName:    w1.Name,
		MemberRole:    contract.RoleWorker,
		LogicalTurnID: "turn-shared-ver-1",
		Phase:         contract.PhasePostTurn,
		TaskName:      t3,
		TaskGeneration: 1,
		Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
	})
	if err != nil {
		t.Fatalf("ObserveLogicalTurn: %v", err)
	}
	foundVerify3 := false
	for _, r := range cyc.ActionResults {
		if r.ReceiptRef == "verify:woken=3,spawned=0" {
			foundVerify3 = true
		}
	}
	if !foundVerify3 {
		t.Fatalf("expected verify:woken=3,spawned=0, got results=%+v", cyc.ActionResults)
	}
	for _, tc := range []struct {
		convID   string
		taskName string
	}{
		{vA.ConversationID, t1},
		{vA.ConversationID, t2},
		{vA.ConversationID, t3},
		{vB.ConversationID, t1},
		{vB.ConversationID, t3},
		{vC.ConversationID, t2},
	} {
		fakeLS.waitSentContains(t, tc.convID, tc.taskName, 2*time.Second)
	}
}

func TestTurnLoop_StartupRecoverySettlesCancelledSwarmOutboxWithoutFailing(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 22, 13, 30, 0, 0, time.UTC), "boot-cancel-rec-1")
	dbPath := filepath.Join(dir, "tl-cancel-rec.sqlite")

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "cancel-outbox-recovery", false)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t-cancel-1", Purpose: "Pending work before cancel",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}

	ctrl1, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           dbPath,
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   16,
		DisableAutoHooks: true,
		Faults: &TurnLoopFaultHooks{
			Runtime: &turnloopruntime.FaultHooks{
				AfterMarkDispatched: func(context.Context, string, contract.Action) error {
					return errors.New("crash strictly after outbox mark dispatched before ExecuteAction")
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop(1): %v", err)
	}

	// Commit a real decision into turnloop.sqlite, then interrupt before actuation
	// so an incomplete outbox row remains persisted for snap.SwarmID.
	_, _ = ctrl1.ObserveLogicalTurn(ctx, contract.TurnEvent{
		EventID:       "turn-cancel-pre-crash",
		Source:        contract.SourceDriver,
		Runtime:       contract.RuntimeCodex,
		SwarmID:       snap.SwarmID,
		MemberName:    RoleCoordinator,
		MemberRole:    contract.RoleCoordinator,
		LogicalTurnID: "turn-cancel-pre-crash",
		Phase:         contract.PhasePostTurn,
		Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
	})
	incBefore, err := ctrl1.svc.Outbox().LoadIncompleteDecisions(ctx, snap.SwarmID)
	if err != nil || len(incBefore) == 0 {
		t.Fatalf("expected >=1 incomplete outbox decision before crash/cancel, got len=%d err=%v", len(incBefore), err)
	}

	// Simulate daemon shutdown + swarm cancelled before restart.
	if err := ctrl1.Close(); err != nil {
		t.Fatalf("ctrl1.Close: %v", err)
	}
	mgr.turnLoop.Store(nil)
	if _, err := mgr.FinishSwarm(snap.SwarmID, coordConv, SwarmStatusCancelled); err != nil {
		t.Fatalf("FinishSwarm(cancelled): %v", err)
	}

	// Restart TurnLoop against the SAME SQLite DB: RecoverAll MUST settle the
	// cancelled swarm's stale outbox rows without failing startup!
	ctrl2, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           dbPath,
		Clock:            contract.NewFakeClock(time.Date(2026, 12, 22, 13, 31, 0, 0, time.UTC), "boot-cancel-rec-2"),
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   16,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop(2) must not fail closed on cancelled swarm outbox: %v", err)
	}
	incAfter, err := ctrl2.svc.Outbox().LoadIncompleteDecisions(ctx, "")
	if err != nil {
		t.Fatalf("LoadIncompleteDecisions(after): %v", err)
	}
	if len(incAfter) != 0 {
		t.Fatalf("expected 0 incomplete decisions after settling cancelled swarm, got %d", len(incAfter))
	}
}
