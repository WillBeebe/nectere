package swarm

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestN04Host_RealEndToEndReportWorkToAccepted(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	recvDB := filepath.Join(dir, "local_review_receiver.sqlite")
	fakeLS := newConfirmingTestLS(t, recvDB, n04ReceiverConfirm)
	mgr, err := NewManager(fakeLS, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetTimingForTests(5*time.Second, 5*time.Millisecond)
	t.Cleanup(mgr.Close)
	clk := contract.NewFakeClock(time.Date(2026, 12, 27, 13, 0, 0, 0, time.UTC), "boot-e2e-n04")

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:                filepath.Join(dir, "tl-e2e-n04.sqlite"),
		Clock:                 clk,
		HostRuntime:           contract.RuntimeCodex,
		DriverHooksWired:      true,
		PublishBoardDecisions: true,
		LocalReview: &LocalReviewConfig{
			Enabled:        true,
			ReceiverDBPath: recvDB,
			AllowNewLocal:  true,
		},
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}
	fakeLS.ctrl.Store(ctrl)

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "n04-e2e", true)
	ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-e2e",
		Role: RoleVerifier, StartParked: true, Brief: "independent local witness",
	})
	if err != nil {
		t.Fatalf("SpawnMember(verifier): %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "task-e2e", Purpose: "Implement N04 checked task", Witnesses: []string{ver.Name}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	afterCreate, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok || afterCreate.Tasks["task-e2e"] == nil || afterCreate.Tasks["task-e2e"].Assignee == "" {
		t.Fatalf("expected CreateTasksBatch auto-dispatch to assign worker, got %+v", afterCreate.Tasks["task-e2e"])
	}
	worker := afterCreate.Members[afterCreate.Tasks["task-e2e"].Assignee]

	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "task-e2e",
		Content: "verified implementation", Summary: "done", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	fakeLS.waitSentContains(t, ver.ConversationID, "task-e2e", 2*time.Second)

	// Confirm the verification message arrived ONCE (no duplicate delivery).
	if msgs := fakeLS.sentFor(ver.ConversationID); len(msgs) != 1 {
		t.Fatalf("expected exactly 1 wake sent to %s, got %d (%+v)", ver.Name, len(msgs), msgs)
	}

	// Verify candidate ownership & local review binding in durable SQLite outbox.
	decs, err := ctrl.Service().Outbox().LoadAllDecisions(ctx)
	if err != nil {
		t.Fatalf("LoadAllDecisions: %v", err)
	}
	foundCandidate := false
	for _, d := range decs {
		if d.SwarmID != snap.SwarmID {
			continue
		}
		assign, hasA, _ := ctrl.Service().Outbox().LookupExecutionAssignment(ctx, d.SwarmID, d.TriggerSource, d.TriggerEventID)
		if hasA && assign.OwnerPath == turnloopruntime.OwnerPathCandidate {
			for _, a := range d.Batch.Actions {
				if b, hasB, _ := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, d.DecisionID, a.ActionID); hasB {
					foundCandidate = true
					if b.TaskName != "task-e2e" || b.WitnessName != ver.Name || b.State != "applied" {
						t.Fatalf("unexpected N04 binding: %+v", b)
					}
					if p, found, rErr := fakeLS.recvStore.LookupByMaterOp(ctx, b.MaterOpID); rErr != nil || !found || p.AttemptCount != 1 || p.Status != "applied" {
						t.Fatalf("expected receiver proof count=1 status=applied, got found=%v p=%+v err=%v", found, p, rErr)
					}
				}
			}
		}
	}
	if !foundCandidate {
		t.Fatal("expected ReportWork verification turn to admit OwnerPathCandidate with local review binding")
	}

	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: ver.ConversationID, TaskName: "task-e2e",
		Dissent: false, Assessment: "Verified cleanly",
	}); err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}
	settled, _ := mgr.GetSwarm(snap.SwarmID)
	if settled.Tasks["task-e2e"].Status != TaskStatusAccepted {
		t.Fatalf("expected task-e2e accepted, got %s", settled.Tasks["task-e2e"].Status)
	}
}

func TestN04Host_ManagerCrashUnavailableLookupLostReplyAndLateVerifiedReceipt(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "tl-crash.sqlite")
	recvDB := filepath.Join(dir, "local_review_receiver.sqlite")
	fakeLS := newConfirmingTestLS(t, recvDB, n04ReceiverConfirm)
	clk := contract.NewFakeClock(time.Date(2026, 12, 27, 13, 30, 0, 0, time.UTC), "boot-host-crash")

	// Phase 1: Boot real Manager + TurnLoop, drop reply AFTER receiver applied + delivered to fakeLS!
	mgr1, err := NewManager(fakeLS, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(1): %v", err)
	}
	mgr1.SetTimingForTests(5*time.Second, 5*time.Millisecond)
	ctrl1, err := mgr1.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           dbPath,
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
		Faults: &TurnLoopFaultHooks{
			Runtime: &turnloopruntime.FaultHooks{
				AfterActuatorBeforePersist: func(_ context.Context, _ contract.ActionResult) error {
					return errors.New("simulated manager crash after receiver applied wake")
				},
			},
		},
		LocalReview: &LocalReviewConfig{
			Enabled:        true,
			ReceiverDBPath: recvDB,
			AllowNewLocal:  true,
		},
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop(1): %v", err)
	}
	fakeLS.ctrl.Store(ctrl1)
	snap, _, worker, wits := setupReportedSingleReviewSwarm(t, mgr1, "crash-recovery", []string{"ver-1"})
	ev := n04BoundaryTurnEvent(snap.SwarmID, "ev-crash-1", worker.Name, 1, clk)
	_, err = ctrl1.Service().ObserveTurnWithResult(ctx, ev)
	if !errors.Is(err, turnloopruntime.ErrInterruptedInFlight) {
		t.Fatalf("expected ErrInterruptedInFlight on crash before sender persist, got %v", err)
	}
	if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
		t.Fatalf("expected 1 wake delivered to receiver fakeLS before crash")
	}
	mgr1.Close()

	// Phase 2: Reopen Manager cleanly on SAME dir/DB, with receiver lookup UNAVAILABLE -> MUST HOLD cleanly!
	mgr2, err := NewManager(fakeLS, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(2): %v", err)
	}
	mgr2.SetTimingForTests(5*time.Second, 5*time.Millisecond)
	lookupUnavailable := true
	gateRevoked := false
	ctrl2, err := mgr2.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           dbPath,
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
		LocalReview: &LocalReviewConfig{
			Enabled:        true,
			ReceiverDBPath: recvDB,
			AllowNewLocal:  true,
			AuthorizeGate: func(_ context.Context, _ string, _ contract.Action, _ contract.DecisionSnapshot) error {
				if gateRevoked {
					return contract.ErrAuthorityDenied
				}
				return nil
			},
			Faults: &LocalReviewFaultHooks{
				OnLookup: func(_ context.Context, _, _, _ string) error {
					if lookupUnavailable {
						return errors.New("receiver lookup temporarily unavailable")
					}
					return nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop(2) must not fail when candidate lookup holds: %v", err)
	}
	fakeLS.ctrl.Store(ctrl2)
	dec, found, err := ctrl2.Service().Outbox().LookupDecisionByTrigger(ctx, snap.SwarmID, ev.Source, ev.EventID)
	if err != nil || !found || len(dec.Batch.Actions) != 1 {
		t.Fatalf("LookupDecisionByTrigger after reopen failed: found=%v err=%v dec=%+v", found, err, dec)
	}
	bHeld, hasB, _ := ctrl2.Service().Outbox().LoadLocalReviewBinding(ctx, dec.DecisionID, dec.Batch.Actions[0].ActionID)
	if !hasB || bHeld.State != "held" {
		t.Fatalf("expected held binding across unavailable lookup recovery, got hasB=%v b=%+v", hasB, bHeld)
	}
	if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
		t.Fatalf("held recovery MUST NOT re-wake witness; sends=%d", len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
	}

	// Phase 3: Revoke authorization gate, restore receiver lookup -> late verified proof closes old op cleanly!
	gateRevoked = true
	lookupUnavailable = false
	sum, err := ctrl2.ReconcileLocalReviews(ctx)
	if err != nil || sum.ActionsReconciledByID != 1 {
		t.Fatalf("late recovery reconciliation while gate revoked failed: err=%v sum=%+v", err, sum)
	}
	bClosed, _, _ := ctrl2.Service().Outbox().LoadLocalReviewBinding(ctx, dec.DecisionID, bHeld.ActionID)
	if bClosed.State != "applied" {
		t.Fatalf("expected binding settled to applied after late lookup proof, got %+v", bClosed)
	}
	if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
		t.Fatalf("late receipt reconciliation MUST produce zero duplicate wakes, got %d", len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
	}
	mgr2.Close()
}

func TestN04Host_CancelledClientConcurrentRaceAndRollbackPendingReceipt(t *testing.T) {
	ctx := context.Background()

	// 1. Cancelled client before delivery confirms proven absence & zero wake.
	t.Run("CancelledClientBeforeDelivery", func(t *testing.T) {
		mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 27, 13, 45, 0, 0, time.UTC), "boot-cancel")
		var cancelOnce sync.Once
		turnCtx, cancelTurn := context.WithCancel(ctx)

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-cancel.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			LocalReview: &LocalReviewConfig{
				Enabled:       true,
				AllowNewLocal: true,
				Faults: &LocalReviewFaultHooks{
					BeforeMutationLock: func(_ context.Context, _, _, _ string) {
						cancelOnce.Do(cancelTurn)
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		snap, coordCancel, worker, wits := setupReportedSingleReviewSwarm(t, mgr, "cancel-host", []string{"ver-1"})
		beforeBoard, _, _ := mgr.ReadBoard(snap.SwarmID, coordCancel, 0, "review_wake", "", "", 100)
		ev := n04BoundaryTurnEvent(snap.SwarmID, "ev-cancel", worker.Name, 1, clk)
		res, err := ctrl.Service().ObserveTurnWithResult(turnCtx, ev)
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected error on canceled turn: %v", err)
		}
		_ = res
		afterBoard, _, _ := mgr.ReadBoard(snap.SwarmID, coordCancel, 0, "review_wake", "", "", 100)
		if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 0 || len(afterBoard) != len(beforeBoard) {
			t.Fatalf("canceled turn before send must deliver 0 wakes and 0 review_wake board entries, got wakes=%d board=%d->%d",
				len(fakeLS.sentFor(wits["ver-1"].ConversationID)), len(beforeBoard), len(afterBoard))
		}
	})

	// 2. Rollback with pending held receipt on real Manager: proves second sender CANNOT start!
	t.Run("RollbackWithPendingReceiptRefusesSecondSender", func(t *testing.T) {
		dir := t.TempDir()
		fakeLS := newTestFakeLS()
		fakeLS.setModels(defaultFakeModels())
		dbPath := filepath.Join(dir, "tl-rollback.sqlite")
		recvDB := filepath.Join(dir, "local_review_receiver.sqlite")
		clk := contract.NewFakeClock(time.Date(2026, 12, 27, 13, 55, 0, 0, time.UTC), "boot-rb-host")

		mgr1, err := NewManager(fakeLS, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager(1): %v", err)
		}
		mgr1.SetTimingForTests(5*time.Second, 5*time.Millisecond)
		ctrl1, err := mgr1.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			Faults: &TurnLoopFaultHooks{
				Runtime: &turnloopruntime.FaultHooks{
					AfterMarkDispatched: func(_ context.Context, _ string, _ contract.Action) error {
						return errors.New("crash right after claim before send (pending receipt open)")
					},
				},
			},
			LocalReview: &LocalReviewConfig{
				Enabled:        true,
				ReceiverDBPath: recvDB,
				AllowNewLocal:  true,
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop(1): %v", err)
		}
		snap, coordRB, worker, wits := setupReportedSingleReviewSwarm(t, mgr1, "rb-host", []string{"ver-1"})
		ev1 := n04BoundaryTurnEvent(snap.SwarmID, "ev-rb-host-1", worker.Name, 1, clk)
		if _, err := ctrl1.Service().ObserveTurnWithResult(ctx, ev1); !errors.Is(err, turnloopruntime.ErrInterruptedInFlight) {
			t.Fatalf("expected ErrInterruptedInFlight after mark dispatched, got %v", err)
		}
		mgr1.Close()

		// Reopen rolled back (`RollbackDrainOnly: true`, `Enabled: false`):
		// Hold keeps open duty without retrying, and second sender MUST fail closed!
		mgr2, err := NewManager(fakeLS, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager(2): %v", err)
		}
		mgr2.SetTimingForTests(5*time.Second, 5*time.Millisecond)
		ctrl2, err := mgr2.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			LocalReview: &LocalReviewConfig{
				Enabled:           false,
				RollbackDrainOnly: true,
				ReceiverDBPath:    recvDB,
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop(rollback): %v", err)
		}
		ev2 := n04BoundaryTurnEvent(snap.SwarmID, "ev-rb-host-2", worker.Name, 2, clk)
		if _, err := ctrl2.Service().ObserveTurnWithResult(ctx, ev2); !errors.Is(err, turnloopruntime.ErrDutyLockedByPendingOp) {
			t.Fatalf("rollback with open pending receipt MUST refuse second sender, got err=%v", err)
		}
		if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 0 {
			t.Fatalf("second sender must not wake witness, got %d wakes", len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
		}

		// Multi-task, wildcard, and shared-witness piggyback legacy StartVerification
		// must also fail closed during rollback while t1's receipt is held; an unrelated
		// task with a disjoint witness remains allowed.
		ver2, err := mgr2.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordRB, Name: "ver-2",
			Role: RoleVerifier, StartParked: true, Brief: "disjoint witness",
		})
		if err != nil {
			t.Fatalf("SpawnMember(ver-2): %v", err)
		}
		if _, err := mgr2.CreateTasksBatch(snap.SwarmID, coordRB, []CreateTaskRequest{
			{Name: "t-shared", Purpose: "Shares ver-1", Witnesses: []string{"ver-1"}},
			{Name: "t-disjoint", Purpose: "Uses ver-2", Witnesses: []string{ver2.Name}},
		}); err != nil {
			t.Fatalf("CreateTasksBatch(extra): %v", err)
		}
		for _, tn := range []string{"t-shared", "t-disjoint"} {
			if _, err := mgr2.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: tn}); err != nil {
				t.Fatalf("ClaimTask(%s): %v", tn, err)
			}
			if _, err := mgr2.ReportWork(ReportWorkRequest{
				SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: tn,
				Content: "done", Summary: "done", Outcome: nex.WorkCompleted,
			}); err != nil {
				t.Fatalf("ReportWork(%s): %v", tn, err)
			}
		}
		for _, tc := range []struct {
			name  string
			tasks []string
		}{
			{name: "multi_task", tasks: []string{"t-disjoint", "t1"}},
			{name: "wildcard", tasks: nil},
			{name: "shared_witness", tasks: []string{"t-shared"}},
		} {
			act := contract.Action{
				ActionID: "act-rb-" + tc.name, Kind: contract.ActionStartVerification, Dimension: contract.DimVerification,
				Subject: contract.ActionSubject{GroupID: "reviewers-main"}, AuthorityMode: contract.AuthorityAutoApply,
				Reason: contract.ReasonOK, Params: contract.ActionParams{ReuseIdleCount: 1, ReviewTaskNames: tc.tasks},
			}
			if aErr := ctrl2.LocalReviewAuthorizer().AuthorizeAction(ctx, snap.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap.SwarmID}, act, contract.LiveRevisionState{}); !errors.Is(aErr, turnloopruntime.ErrDutyLockedByPendingOp) {
				t.Fatalf("rollback %s expected ErrDutyLockedByPendingOp, got %v", tc.name, aErr)
			}
		}
		disjointAct := contract.Action{
			ActionID: "act-rb-disjoint", Kind: contract.ActionStartVerification, Dimension: contract.DimVerification,
			Subject: contract.ActionSubject{GroupID: "reviewers-main", TaskName: "t-disjoint"}, AuthorityMode: contract.AuthorityAutoApply,
			Reason: contract.ReasonOK, Params: contract.ActionParams{ReuseIdleCount: 1, ReviewTaskNames: []string{"t-disjoint"}},
		}
		if aErr := ctrl2.LocalReviewAuthorizer().AuthorizeAction(ctx, snap.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap.SwarmID}, disjointAct, contract.LiveRevisionState{}); aErr != nil {
			t.Fatalf("unrelated disjoint-witness task should remain allowed during rollback, got %v", aErr)
		}
		mgr2.Close()
	})

	// 3. Concurrent wake race under -race -> single wake delivered!
	t.Run("ConcurrentObserveRaceSingleWake", func(t *testing.T) {
		mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 27, 13, 59, 0, 0, time.UTC), "boot-race")
		var wakeCalls atomic.Int64
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-race.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			LocalReview: &LocalReviewConfig{
				Enabled:       true,
				AllowNewLocal: true,
				Faults: &LocalReviewFaultHooks{
					BeforeMutationLock: func(_ context.Context, _, _, _ string) {
						wakeCalls.Add(1)
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		snap, _, worker, wits := setupReportedSingleReviewSwarm(t, mgr, "race-host", []string{"ver-1"})
		ev := n04BoundaryTurnEvent(snap.SwarmID, "ev-race", worker.Name, 1, clk)
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = ctrl.Service().ObserveTurnWithResult(ctx, ev)
			}()
		}
		wg.Wait()
		if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 || wakeCalls.Load() != 1 {
			t.Fatalf("expected exactly 1 wake and 1 mutation attempt, got sent=%d wakeCalls=%d",
				len(fakeLS.sentFor(wits["ver-1"].ConversationID)), wakeCalls.Load())
		}
	})
}

func TestN04Host_ReceiverProofInvariants(t *testing.T) {
	ctx := context.Background()

	// 1. Transport acceptance (nil RPC error) WITHOUT receiver-owned durable confirmation
	// MUST hold open (never synthesize applied, never even create the receiver DB file,
	// never mark witness woken, and never resend on reconcile) until receiver confirms.
	t.Run("TransportAcceptedWithoutReceiverConfirmationHolds", func(t *testing.T) {
		dir := t.TempDir()
		recvDB := filepath.Join(dir, "receiver", "local_review_receiver.sqlite")
		fakeLS := newConfirmingTestLS(t, recvDB, n04ReceiverAcceptNoConfirm)
		mgr, err := NewManager(fakeLS, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		mgr.SetTimingForTests(5*time.Second, 5*time.Millisecond)
		t.Cleanup(mgr.Close)
		clk := contract.NewFakeClock(time.Date(2026, 12, 27, 14, 10, 0, 0, time.UTC), "boot-noconfirm")
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-noconfirm.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			LocalReview: &LocalReviewConfig{
				Enabled:        true,
				ReceiverDBPath: recvDB,
				AllowNewLocal:  true,
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		snap, _, worker, wits := setupReportedSingleReviewSwarm(t, mgr, "no-confirm", []string{"ver-1"})
		ev := n04BoundaryTurnEvent(snap.SwarmID, "ev-noconfirm", worker.Name, 1, clk)
		cyc, err := ctrl.Service().ObserveTurnWithResult(ctx, ev)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if cyc.DecisionStatus != turnloopruntime.DecisionCandidateCommitted ||
			len(cyc.ActionResults) != 1 ||
			cyc.ActionResults[0].Status != contract.ApplyUnknown ||
			cyc.ActionResults[0].ReceiptRef != "held:awaiting-receiver-proof" {
			t.Fatalf("transport accept without receiver confirmation must hold, got st=%s res=%+v", cyc.DecisionStatus, cyc.ActionResults)
		}
		if _, statErr := os.Stat(recvDB); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("sending adapter must not create receiver DB file, stat err=%v", statErr)
		}
		if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
			t.Fatalf("expected 1 transport send, got %d", len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
		}
		mid, _ := mgr.GetSwarm(snap.SwarmID)
		if mid.Members["ver-1"].State == MemberStateWorking {
			t.Fatal("witness must not transition to working before receiver-owned confirmation")
		}
		bHeld, hasB, _ := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, cyc.Batch.DecisionID, cyc.ActionResults[0].ActionID)
		if !hasB || bHeld.State != "held" {
			t.Fatalf("expected held binding, got hasB=%v b=%+v", hasB, bHeld)
		}
		// Repeated reconciliation without receiver confirmation keeps holding with 0 resends.
		for range 2 {
			sum, rErr := ctrl.ReconcileLocalReviews(ctx)
			if rErr != nil || sum.ActionsHeld == 0 || sum.ActionsReconciledByID != 0 {
				t.Fatalf("expected hold with 0 settled, got err=%v sum=%+v", rErr, sum)
			}
		}
		if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
			t.Fatalf("reconcile without confirmation must not resend, got %d", len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
		}
		// Receiver-owned store later records durable confirmation -> settles once with 0 resends.
		recvStore, err := OpenLocalReviewReceiverStore(ctx, recvDB)
		if err != nil {
			t.Fatalf("OpenLocalReviewReceiverStore: %v", err)
		}
		defer func() { _ = recvStore.Close() }()
		if err := recvStore.RecordConfirmation(ctx, LocalReviewReceiverProof{
			MaterOpID:           bHeld.MaterOpID,
			DecisionID:          bHeld.DecisionID,
			ActionID:            bHeld.ActionID,
			SwarmID:             bHeld.SwarmID,
			TaskName:            bHeld.TaskName,
			TaskGeneration:      bHeld.TaskGeneration,
			WitnessName:         bHeld.WitnessName,
			WitnessConvID:       bHeld.WitnessConvID,
			WitnessEnrollmentNs: bHeld.WitnessEnrollmentNs,
			ClientMessageID:     "nectere-n04-" + bHeld.MaterOpID,
			Status:              "applied",
			ReceiptRef:          "verify:woken=1,spawned=0",
		}); err != nil {
			t.Fatalf("RecordConfirmation: %v", err)
		}
		sumDone, err := ctrl.ReconcileLocalReviews(ctx)
		if err != nil || sumDone.ActionsReconciledByID != 1 || len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
			t.Fatalf("expected late receiver confirmation settlement with 0 resends, got err=%v sum=%+v sends=%d",
				err, sumDone, len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
		}
	})

	// 2. Receiver durably applies inside transport, then transport reply is lost (error)
	// AND lookup is initially offline -> holds, then settles without resend even if gate revoked.
	t.Run("ReceiverApplyFollowedByLostTransportReplyRecoversWithoutResend", func(t *testing.T) {
		dir := t.TempDir()
		recvDB := filepath.Join(dir, "local_review_receiver.sqlite")
		fakeLS := newConfirmingTestLS(t, recvDB, n04ReceiverConfirmThenDropReply)
		var lookupOffline atomic.Bool
		var gateRevoked atomic.Bool
		fakeLS.onConfirm = func() {
			lookupOffline.Store(true)
		}
		mgr, err := NewManager(fakeLS, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		mgr.SetTimingForTests(5*time.Second, 5*time.Millisecond)
		t.Cleanup(mgr.Close)
		clk := contract.NewFakeClock(time.Date(2026, 12, 27, 14, 20, 0, 0, time.UTC), "boot-lostreply")
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-lostreply.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			LocalReview: &LocalReviewConfig{
				Enabled:        true,
				ReceiverDBPath: recvDB,
				AllowNewLocal:  true,
				AuthorizeGate: func(_ context.Context, _ string, _ contract.Action, _ contract.DecisionSnapshot) error {
					if gateRevoked.Load() {
						return contract.ErrAuthorityDenied
					}
					return nil
				},
				Faults: &LocalReviewFaultHooks{
					OnLookup: func(_ context.Context, _, _, _ string) error {
						if lookupOffline.Load() {
							return errors.New("receiver lookup offline")
						}
						return nil
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		fakeLS.ctrl.Store(ctrl)
		snap, _, worker, wits := setupReportedSingleReviewSwarm(t, mgr, "lost-reply", []string{"ver-1"})
		ev := n04BoundaryTurnEvent(snap.SwarmID, "ev-lostreply", worker.Name, 1, clk)
		cyc, err := ctrl.Service().ObserveTurnWithResult(ctx, ev)
		if err != nil || cyc.DecisionStatus != turnloopruntime.DecisionCandidateCommitted {
			t.Fatalf("expected held candidate decision after lost transport reply + offline lookup, got err=%v st=%s", err, cyc.DecisionStatus)
		}
		if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
			t.Fatalf("expected 1 send, got %d", len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
		}
		// Revoke gate and restore lookup -> settles from receiver's own durable proof with 0 resends.
		gateRevoked.Store(true)
		lookupOffline.Store(false)
		sum, err := ctrl.ReconcileLocalReviews(ctx)
		if err != nil || sum.ActionsReconciledByID != 1 || len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
			t.Fatalf("expected recovery from receiver proof without resend, got err=%v sum=%+v sends=%d",
				err, sum, len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
		}
		bDone, _, _ := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, cyc.Batch.DecisionID, cyc.ActionResults[0].ActionID)
		if bDone.State != "applied" {
			t.Fatalf("expected applied binding, got %+v", bDone)
		}
	})

	// 3. Stale/mismatched receiver proof (different enrollment, decision, action, or client ID)
	// is quarantined on BOTH ExecuteAction pre-send cache path AND LookupActionResult path,
	// and SettleVerifiedLocalReviewReceipt rejects mismatched enrollment/empty conv ID.
	t.Run("MismatchedEnrollmentAndIdentityRejectedOnBothLookupAndExecute", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			mutate func(p *LocalReviewReceiverProof)
		}{
			{name: "enrollment", mutate: func(p *LocalReviewReceiverProof) { p.WitnessEnrollmentNs-- }},
			{name: "decision_id", mutate: func(p *LocalReviewReceiverProof) { p.DecisionID = "dec-stale" }},
			{name: "action_id", mutate: func(p *LocalReviewReceiverProof) { p.ActionID = "act-stale" }},
			{name: "client_message_id", mutate: func(p *LocalReviewReceiverProof) { p.ClientMessageID = "nectere-n04-wrong" }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				recvDB := filepath.Join(dir, "local_review_receiver.sqlite")
				fakeLS := newConfirmingTestLS(t, recvDB, n04ReceiverAcceptNoConfirm)
				mgr, err := NewManager(fakeLS, dir, dir, nil)
				if err != nil {
					t.Fatalf("NewManager: %v", err)
				}
				mgr.SetTimingForTests(5*time.Second, 5*time.Millisecond)
				t.Cleanup(mgr.Close)
				clk := contract.NewFakeClock(time.Date(2026, 12, 27, 14, 30, 0, 0, time.UTC), "boot-mismatch")
				pauseCommit := true
				ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
					DBPath:           filepath.Join(dir, "tl-mm.sqlite"),
					Clock:            clk,
					HostRuntime:      contract.RuntimeCodex,
					DriverHooksWired: true,
					DisableAutoHooks: true,
					Faults: &TurnLoopFaultHooks{
						Runtime: &turnloopruntime.FaultHooks{
							AfterDecisionCommit: func(_ context.Context, _ turnloopruntime.CommittedDecision) error {
								if pauseCommit {
									pauseCommit = false
									return errors.New("pause right after commit")
								}
								return nil
							},
						},
					},
					LocalReview: &LocalReviewConfig{
						Enabled:        true,
						ReceiverDBPath: recvDB,
						AllowNewLocal:  true,
					},
				})
				if err != nil {
					t.Fatalf("EnableTurnLoop: %v", err)
				}
				snap, _, worker, wits := setupReportedSingleReviewSwarm(t, mgr, "mm-"+tc.name, []string{"ver-1"})
				ev := n04BoundaryTurnEvent(snap.SwarmID, "ev-mm-"+tc.name, worker.Name, 1, clk)
				if _, err := ctrl.Service().ObserveTurnWithResult(ctx, ev); !errors.Is(err, turnloopruntime.ErrInterruptedPostVisible) {
					t.Fatalf("expected post-visible pause, got %v", err)
				}
				dec, ok, err := ctrl.Service().Outbox().LookupDecisionByTrigger(ctx, snap.SwarmID, ev.Source, ev.EventID)
				if err != nil || !ok || len(dec.Batch.Actions) != 1 {
					t.Fatalf("lookup dec failed: ok=%v err=%v", ok, err)
				}
				actID := dec.Batch.Actions[0].ActionID
				b, hasB, err := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, dec.DecisionID, actID)
				if err != nil || !hasB {
					t.Fatalf("load binding failed: hasB=%v err=%v", hasB, err)
				}
				recvStore, err := OpenLocalReviewReceiverStore(ctx, recvDB)
				if err != nil {
					t.Fatalf("OpenLocalReviewReceiverStore: %v", err)
				}
				defer func() { _ = recvStore.Close() }()
				stale := LocalReviewReceiverProof{
					MaterOpID:           b.MaterOpID,
					DecisionID:          b.DecisionID,
					ActionID:            b.ActionID,
					SwarmID:             b.SwarmID,
					TaskName:            b.TaskName,
					TaskGeneration:      b.TaskGeneration,
					WitnessName:         b.WitnessName,
					WitnessConvID:       b.WitnessConvID,
					WitnessEnrollmentNs: b.WitnessEnrollmentNs,
					ClientMessageID:     "nectere-n04-" + b.MaterOpID,
					Status:              "applied",
					ReceiptRef:          "verify:woken=1,spawned=0",
				}
				tc.mutate(&stale)
				if err := recvStore.RecordConfirmation(ctx, stale); err != nil {
					t.Fatalf("RecordConfirmation(stale): %v", err)
				}
				// (a) LookupActionResult path MUST quarantine.
				lRes, found, lErr := ctrl.LocalReviewActuator().LookupActionResult(ctx, snap.SwarmID, dec.DecisionID, actID)
				if lErr != nil || !found || lRes.Status != contract.ApplyUnknown || lRes.Reason != contract.ReasonQuarantined {
					t.Fatalf("LookupActionResult must quarantine mismatched %s, got found=%v err=%v res=%+v", tc.name, found, lErr, lRes)
				}
				// (b) ExecuteAction pre-send cache path MUST quarantine with 0 sends (no settle, no wake).
				if _, err := ctrl.ReconcileLocalReviews(ctx); err != nil {
					t.Fatalf("ReconcileLocalReviews: %v", err)
				}
				bAfter, _, _ := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, dec.DecisionID, actID)
				if bAfter.State != "held" || len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 0 {
					t.Fatalf("ExecuteAction pre-send cache must quarantine mismatched %s with 0 sends, got state=%s sends=%d",
						tc.name, bAfter.State, len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
				}
				// (c) SettleVerifiedLocalReviewReceipt rejects mismatched enrollment, empty conv ID, and blank client ID.
				if tc.name == "enrollment" {
					baseRC := turnloopruntime.LocalReviewReceipt{
						MaterOpID: b.MaterOpID, DecisionID: b.DecisionID, ActionID: b.ActionID,
						SwarmID: b.SwarmID, TaskName: b.TaskName, TaskGeneration: b.TaskGeneration,
						WitnessName: b.WitnessName, WitnessConvID: b.WitnessConvID,
						WitnessEnrollmentNs: b.WitnessEnrollmentNs,
						ClientMessageID:     expectedLocalReviewClientMessageID(b.MaterOpID),
						Status:              contract.ApplyApplied, Reason: contract.ReasonOK, ReceiptRef: "verify:woken=1,spawned=0",
					}
					for _, sub := range []struct {
						label string
						mut   func(*turnloopruntime.LocalReviewReceipt)
					}{
						{"wrong_enrollment", func(r *turnloopruntime.LocalReviewReceipt) { r.WitnessEnrollmentNs-- }},
						{"empty_conv_id", func(r *turnloopruntime.LocalReviewReceipt) { r.WitnessConvID = "" }},
						{"blank_client_id", func(r *turnloopruntime.LocalReviewReceipt) { r.ClientMessageID = "" }},
					} {
						cand := baseRC
						sub.mut(&cand)
						cand.ReceiptDigest = turnloopruntime.ComputeLocalReviewReceiptDigest(cand)
						if sErr := ctrl.SettleVerifiedLocalReviewReceipt(ctx, cand); !errors.Is(sErr, turnloopruntime.ErrReceiptConflict) {
							t.Fatalf("expected ErrReceiptConflict on %s receipt, got %v", sub.label, sErr)
						}
					}
				}
			})
		}
	})

	// 4. absent_proven recorded on attempt 1 MUST be fenced/consumed before attempt 2 sends,
	// so an uncertain attempt 2 delivery cannot reuse attempt 1's absence to authorize attempt 3+.
	t.Run("AbsentProvenConsumedBeforeRetryBlocksReplayAfterUncertainDelivery", func(t *testing.T) {
		dir := t.TempDir()
		recvDB := filepath.Join(dir, "local_review_receiver.sqlite")
		fakeLS := newConfirmingTestLS(t, recvDB, n04ReceiverDropNoConfirm)
		mgr, err := NewManager(fakeLS, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		mgr.SetTimingForTests(5*time.Second, 5*time.Millisecond)
		t.Cleanup(mgr.Close)
		clk := contract.NewFakeClock(time.Date(2026, 12, 27, 14, 40, 0, 0, time.UTC), "boot-fence")
		var failPreSend atomic.Bool
		failPreSend.Store(true)
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-fence.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			LocalReview: &LocalReviewConfig{
				Enabled:        true,
				ReceiverDBPath: recvDB,
				AllowNewLocal:  true,
				Faults: &LocalReviewFaultHooks{
					BeforeReceiverDelivery: func(_ context.Context, _ turnloopruntime.ResolvedLocalReviewTarget) error {
						if failPreSend.CompareAndSwap(true, false) {
							return errors.New("pre-send abort before attempt 1 transport")
						}
						return nil
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		snap, _, worker, wits := setupReportedSingleReviewSwarm(t, mgr, "fence-absent", []string{"ver-1"})
		ev := n04BoundaryTurnEvent(snap.SwarmID, "ev-fence", worker.Name, 1, clk)
		// Attempt 1 aborts before send -> absent_proven recorded for attempt 1, 0 sends.
		cyc, err := ctrl.Service().ObserveTurnWithResult(ctx, ev)
		if err != nil || cyc.DecisionStatus != turnloopruntime.DecisionCandidateCommitted {
			t.Fatalf("attempt 1 pre-send abort unexpected: err=%v st=%s", err, cyc.DecisionStatus)
		}
		if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 0 {
			t.Fatalf("attempt 1 must not send, got %d", len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
		}
		// Reconcile 1 consumes attempt 1's absent_proven -> reclaims to attempt 2 ->
		// consumes fence before sending -> transport drops uncertainly (1 send total).
		if _, err := ctrl.ReconcileLocalReviews(ctx); err != nil {
			t.Fatalf("reconcile 1: %v", err)
		}
		if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
			t.Fatalf("expected exactly 1 send on attempt 2, got %d", len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
		}
		// Reconcile 2 & 3 MUST hold at 1 send (old absent_proven was consumed before attempt 2!).
		for pass := 2; pass <= 3; pass++ {
			sum, rErr := ctrl.ReconcileLocalReviews(ctx)
			if rErr != nil || sum.ActionsHeld == 0 {
				t.Fatalf("reconcile %d must hold after uncertain attempt 2, got err=%v sum=%+v", pass, rErr, sum)
			}
			if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
				t.Fatalf("reconcile %d replayed using stale absent_proven! sends=%d", pass, len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
			}
		}
		// Sender assertion MUST NOT overwrite consumed attempt 2 back to absent_proven
		// or allow a second send on the same consumed attempt (no production override).
		bHeld, _, _ := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, cyc.Batch.DecisionID, cyc.ActionResults[0].ActionID)
		if rErr := ctrl.localReview.fences.RecordAbsent(ctx, bHeld, expectedLocalReviewClientMessageID(bHeld.MaterOpID), "absent:sender-asserted", 2, clk.NowUTC()); !errors.Is(rErr, turnloopruntime.ErrClaimLost) {
			t.Fatalf("sender RecordAbsent on consumed attempt 2 must fail with ErrClaimLost, got %v", rErr)
		}
		badBinding := bHeld
		badBinding.WitnessName = "ver-other"
		if rErr := ctrl.localReview.fences.RecordAbsent(ctx, badBinding, expectedLocalReviewClientMessageID(bHeld.MaterOpID), "absent:sender-asserted", 2, clk.NowUTC()); !errors.Is(rErr, turnloopruntime.ErrReceiptConflict) {
			t.Fatalf("sender RecordAbsent with mismatched witness must fail with ErrReceiptConflict, got %v", rErr)
		}
		badSwarm := bHeld
		badSwarm.SwarmID = "swm-other"
		if rErr := ctrl.localReview.fences.RecordAbsent(ctx, badSwarm, expectedLocalReviewClientMessageID(bHeld.MaterOpID), "absent:sender-asserted", 2, clk.NowUTC()); !errors.Is(rErr, turnloopruntime.ErrMalformedCandidateState) {
			t.Fatalf("sender RecordAbsent with mismatched swarm must fail with ErrMalformedCandidateState, got %v", rErr)
		}
		if cErr := ctrl.localReview.fences.ConsumeBeforeSend(ctx, bHeld, expectedLocalReviewClientMessageID(bHeld.MaterOpID), 2, clk.NowUTC()); !errors.Is(cErr, turnloopruntime.ErrClaimLost) {
			t.Fatalf("re-consuming attempt 2 must fail with ErrClaimLost, got %v", cErr)
		}
		if fRec, ok, fErr := ctrl.localReview.fences.Lookup(ctx, bHeld.MaterOpID); fErr != nil || !ok || fRec.Status != "consumed_sending" || fRec.AttemptCount != 2 {
			t.Fatalf("fence must remain consumed_sending at attempt 2, got ok=%v err=%v rec=%+v", ok, fErr, fRec)
		}
		if sum, rErr := ctrl.ReconcileLocalReviews(ctx); rErr != nil || sum.ActionsHeld == 0 || len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
			t.Fatalf("reconcile after rejected sender absence assertion must hold at 1 send, got err=%v sum=%+v sends=%d",
				rErr, sum, len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
		}
		// Once receiver actually confirms attempt 2 arrived, reconcile settles cleanly with 1 send.
		if err := fakeLS.recvStore.RecordConfirmation(ctx, LocalReviewReceiverProof{
			MaterOpID:           bHeld.MaterOpID,
			DecisionID:          bHeld.DecisionID,
			ActionID:            bHeld.ActionID,
			SwarmID:             bHeld.SwarmID,
			TaskName:            bHeld.TaskName,
			TaskGeneration:      bHeld.TaskGeneration,
			WitnessName:         bHeld.WitnessName,
			WitnessConvID:       bHeld.WitnessConvID,
			WitnessEnrollmentNs: bHeld.WitnessEnrollmentNs,
			ClientMessageID:     "nectere-n04-" + bHeld.MaterOpID,
			Status:              "applied",
			ReceiptRef:          "verify:woken=1,spawned=0",
		}); err != nil {
			t.Fatalf("RecordConfirmation: %v", err)
		}
		sumDone, err := ctrl.ReconcileLocalReviews(ctx)
		if err != nil || sumDone.ActionsReconciledByID != 1 || sumDone.ActionsDispatched != 0 || len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
			t.Fatalf("final reconcile failed: err=%v sum=%+v sends=%d", err, sumDone, len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
		}
	})

	// 5. Complete late-receipt settlement path across TurnLoopController, runtime.Service,
	// and runtime.OutboxStore: requires exact identity/client_message_id/receipt_digest and
	// receiver-owned durable confirmation, keeps pending/unconfirmed/conflicting unresolved
	// cases held, allows legitimate late confirmation after revocation, and preserves
	// verified terminal accounting on conflicting repeats.
	t.Run("LateSettlementEnforcesExactIdentityReceiverProofAndPreservesTerminal", func(t *testing.T) {
		dir := t.TempDir()
		recvDB := filepath.Join(dir, "receiver", "local_review_receiver.sqlite")
		fakeLS := newConfirmingTestLS(t, recvDB, n04ReceiverAcceptNoConfirm)
		var gateRevoked atomic.Bool
		mgr, err := NewManager(fakeLS, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		mgr.SetTimingForTests(5*time.Second, 5*time.Millisecond)
		t.Cleanup(mgr.Close)
		clk := contract.NewFakeClock(time.Date(2026, 12, 27, 14, 50, 0, 0, time.UTC), "boot-late-settle")
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-late.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			LocalReview: &LocalReviewConfig{
				Enabled:        true,
				ReceiverDBPath: recvDB,
				AllowNewLocal:  true,
				AuthorizeGate: func(_ context.Context, _ string, _ contract.Action, _ contract.DecisionSnapshot) error {
					if gateRevoked.Load() {
						return contract.ErrAuthorityDenied
					}
					return nil
				},
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		snap, _, worker, wits := setupReportedSingleReviewSwarm(t, mgr, "late-settle", []string{"ver-1"})
		ev := n04BoundaryTurnEvent(snap.SwarmID, "ev-late-settle", worker.Name, 1, clk)
		cyc, err := ctrl.Service().ObserveTurnWithResult(ctx, ev)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		b, hasB, err := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, cyc.Batch.DecisionID, cyc.ActionResults[0].ActionID)
		if err != nil || !hasB || b.State != "held" {
			t.Fatalf("expected held binding, got hasB=%v err=%v b=%+v", hasB, err, b)
		}
		mHeld, _, _ := ctrl.Service().Outbox().LoadActionOperationMapping(ctx, b.DecisionID, b.ActionID)
		exactRC := turnloopruntime.LocalReviewReceipt{
			MaterOpID:           b.MaterOpID,
			DecisionID:          b.DecisionID,
			ActionID:            b.ActionID,
			SwarmID:             b.SwarmID,
			TaskName:            b.TaskName,
			TaskGeneration:      b.TaskGeneration,
			WitnessName:         b.WitnessName,
			WitnessConvID:       b.WitnessConvID,
			WitnessEnrollmentNs: b.WitnessEnrollmentNs,
			ClientMessageID:     expectedLocalReviewClientMessageID(b.MaterOpID),
			Status:              contract.ApplyApplied,
			Reason:              contract.ReasonOK,
			ReceiptRef:          "verify:woken=1,spawned=0",
			RecordedAtUTC:       clk.NowUTC(),
		}
		exactRC.ReceiptDigest = turnloopruntime.ComputeLocalReviewReceiptDigest(exactRC)

		// Without receiver-owned durable confirmation, BOTH controller and direct Service refuse.
		if err := ctrl.SettleVerifiedLocalReviewReceipt(ctx, exactRC); !errors.Is(err, turnloopruntime.ErrReceiptUnverified) {
			t.Fatalf("controller settle without receiver proof: got %v, want ErrReceiptUnverified", err)
		}
		if err := ctrl.Service().SettleVerifiedLocalReviewReceipt(ctx, exactRC); !errors.Is(err, turnloopruntime.ErrReceiptUnverified) {
			t.Fatalf("service settle without receiver proof: got %v, want ErrReceiptUnverified", err)
		}
		if _, statErr := os.Stat(recvDB); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("verification check must not create receiver DB, stat err=%v", statErr)
		}
		// Direct OutboxStore bypasses must also be refused.
		fakeRes := contract.ActionResult{
			DecisionID: b.DecisionID, ActionID: b.ActionID,
			Status: contract.ApplyApplied, Reason: contract.ReasonOK,
			ReceiptRef: "verify:woken=1,spawned=0", RecordedAt: clk.NowUTC(),
		}
		if err := ctrl.Service().Outbox().RecordActionOutcome(ctx, fakeRes, clk.NowUTC()); !errors.Is(err, turnloopruntime.ErrReceiptConflict) {
			t.Fatalf("OutboxStore.RecordActionOutcome bypass must fail, got %v", err)
		}
		if err := ctrl.Service().Outbox().RecordActionOutcomeFenced(ctx, fakeRes, 1, mHeld.ReservationID, clk.NowUTC()); !errors.Is(err, turnloopruntime.ErrReceiptConflict) {
			t.Fatalf("OutboxStore.RecordActionOutcomeFenced bypass must fail, got %v", err)
		}
		if err := ctrl.Service().Outbox().UpdateDecisionStatus(ctx, b.DecisionID, turnloopruntime.DecisionSettled, clk.NowUTC()); !errors.Is(err, turnloopruntime.ErrReceiptConflict) {
			t.Fatalf("OutboxStore.UpdateDecisionStatus bypass must fail, got %v", err)
		}

		// Record durable receiver confirmation; revoke authorization gate.
		recvStore, err := OpenLocalReviewReceiverStore(ctx, recvDB)
		if err != nil {
			t.Fatalf("OpenLocalReviewReceiverStore: %v", err)
		}
		defer func() { _ = recvStore.Close() }()
		if err := recvStore.RecordConfirmation(ctx, LocalReviewReceiverProof{
			MaterOpID:           b.MaterOpID,
			DecisionID:          b.DecisionID,
			ActionID:            b.ActionID,
			SwarmID:             b.SwarmID,
			TaskName:            b.TaskName,
			TaskGeneration:      b.TaskGeneration,
			WitnessName:         b.WitnessName,
			WitnessConvID:       b.WitnessConvID,
			WitnessEnrollmentNs: b.WitnessEnrollmentNs,
			ClientMessageID:     expectedLocalReviewClientMessageID(b.MaterOpID),
			Status:              "applied",
			ReceiptRef:          "verify:woken=1,spawned=0",
		}); err != nil {
			t.Fatalf("RecordConfirmation: %v", err)
		}
		gateRevoked.Store(true)

		// Incomplete, blank-client-ID, blank/wrong-digest, stale, or contradictory receipts fail and hold.
		badCases := []struct {
			name string
			mut  func(*turnloopruntime.LocalReviewReceipt)
		}{
			{"blank_client_id", func(r *turnloopruntime.LocalReviewReceipt) { r.ClientMessageID = "" }},
			{"wrong_client_id", func(r *turnloopruntime.LocalReviewReceipt) { r.ClientMessageID = "nectere-n04-wrong" }},
			{"omitted_decision", func(r *turnloopruntime.LocalReviewReceipt) { r.DecisionID = "" }},
			{"omitted_action", func(r *turnloopruntime.LocalReviewReceipt) { r.ActionID = "" }},
			{"blank_digest", func(r *turnloopruntime.LocalReviewReceipt) { r.ReceiptDigest = "" }},
			{"wrong_digest", func(r *turnloopruntime.LocalReviewReceipt) { r.ReceiptDigest = "bad-digest" }},
			{"wrong_enrollment", func(r *turnloopruntime.LocalReviewReceipt) {
				r.WitnessEnrollmentNs--
				r.ReceiptDigest = turnloopruntime.ComputeLocalReviewReceiptDigest(*r)
			}},
			{"blank_conv_id", func(r *turnloopruntime.LocalReviewReceipt) {
				r.WitnessConvID = ""
				r.ReceiptDigest = turnloopruntime.ComputeLocalReviewReceiptDigest(*r)
			}},
			{"stale_status", func(r *turnloopruntime.LocalReviewReceipt) {
				r.Status = contract.ApplyStale
				r.ReceiptDigest = turnloopruntime.ComputeLocalReviewReceiptDigest(*r)
			}},
			{"wrong_reason", func(r *turnloopruntime.LocalReviewReceipt) { r.Reason = contract.ReasonNoChange }},
			{"contradictory_status", func(r *turnloopruntime.LocalReviewReceipt) {
				r.Status = contract.ApplyRejected
				r.Reason = contract.ReasonAuthorityExceeded
				r.ReceiptDigest = turnloopruntime.ComputeLocalReviewReceiptDigest(*r)
			}},
		}
		for _, tc := range badCases {
			cand := exactRC
			tc.mut(&cand)
			if err := ctrl.SettleVerifiedLocalReviewReceipt(ctx, cand); !errors.Is(err, turnloopruntime.ErrReceiptConflict) {
				t.Fatalf("unresolved controller %s: got %v, want ErrReceiptConflict", tc.name, err)
			}
			if err := ctrl.Service().SettleVerifiedLocalReviewReceipt(ctx, cand); !errors.Is(err, turnloopruntime.ErrReceiptConflict) {
				t.Fatalf("unresolved service %s: got %v, want ErrReceiptConflict", tc.name, err)
			}
			bNow, _, _ := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, b.DecisionID, b.ActionID)
			if bNow.State != "held" {
				t.Fatalf("unresolved %s must keep binding held, got %s", tc.name, bNow.State)
			}
		}

		// Legitimate late verified receipt succeeds while gate is revoked; duplicates are idempotent.
		if err := ctrl.SettleVerifiedLocalReviewReceipt(ctx, exactRC); err != nil {
			t.Fatalf("legitimate late receipt after revocation failed: %v", err)
		}
		if err := ctrl.SettleVerifiedLocalReviewReceipt(ctx, exactRC); err != nil {
			t.Fatalf("duplicate controller receipt must be idempotent, got %v", err)
		}
		if err := ctrl.Service().SettleVerifiedLocalReviewReceipt(ctx, exactRC); err != nil {
			t.Fatalf("duplicate service receipt must be idempotent, got %v", err)
		}

		// Conflicting repeats AFTER terminal settlement MUST preserve verified terminal accounting!
		for _, tc := range badCases {
			cand := exactRC
			tc.mut(&cand)
			if err := ctrl.SettleVerifiedLocalReviewReceipt(ctx, cand); !errors.Is(err, turnloopruntime.ErrReceiptConflict) {
				t.Fatalf("terminal controller %s: got %v, want ErrReceiptConflict", tc.name, err)
			}
			if err := ctrl.Service().SettleVerifiedLocalReviewReceipt(ctx, cand); !errors.Is(err, turnloopruntime.ErrReceiptConflict) {
				t.Fatalf("terminal service %s: got %v, want ErrReceiptConflict", tc.name, err)
			}
			bTerm, _, _ := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, b.DecisionID, b.ActionID)
			mTerm, _, _ := ctrl.Service().Outbox().LoadActionOperationMapping(ctx, b.DecisionID, b.ActionID)
			oTerm, _, _ := ctrl.Service().Outbox().LoadOutboxAction(ctx, b.DecisionID, b.ActionID)
			dTerm, _, _ := ctrl.Service().Outbox().LoadDecision(ctx, b.DecisionID)
			if bTerm.State != "applied" || bTerm.ReceiptDigest != exactRC.ReceiptDigest ||
				mTerm.State != turnloopruntime.MappingApplied ||
				oTerm.Status != turnloopruntime.OutboxApplied ||
				dTerm.Status != turnloopruntime.DecisionSettled {
				t.Fatalf("terminal %s corrupted accounting: b=%+v m=%+v out=%s dec=%s",
					tc.name, bTerm, mTerm, oTerm.Status, dTerm.Status)
			}
		}
		if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 1 {
			t.Fatalf("late settlement must not resend, got %d sends", len(fakeLS.sentFor(wits["ver-1"].ConversationID)))
		}
	})

	// 6. A 'pending' receiver proof is non-terminal and cannot settle a held operation.
	t.Run("PendingReceiverProofCannotSettleAsTerminal", func(t *testing.T) {
		dir := t.TempDir()
		recvDB := filepath.Join(dir, "local_review_receiver.sqlite")
		fakeLS := newConfirmingTestLS(t, recvDB, n04ReceiverAcceptNoConfirm)
		mgr, err := NewManager(fakeLS, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		mgr.SetTimingForTests(5*time.Second, 5*time.Millisecond)
		t.Cleanup(mgr.Close)
		clk := contract.NewFakeClock(time.Date(2026, 12, 27, 14, 55, 0, 0, time.UTC), "boot-pending-proof")
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-pend.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			LocalReview: &LocalReviewConfig{
				Enabled:        true,
				ReceiverDBPath: recvDB,
				AllowNewLocal:  true,
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		snap, _, worker, _ := setupReportedSingleReviewSwarm(t, mgr, "pending-proof", []string{"ver-1"})
		cyc, err := ctrl.Service().ObserveTurnWithResult(ctx, n04BoundaryTurnEvent(snap.SwarmID, "ev-pend", worker.Name, 1, clk))
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		b, _, _ := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, cyc.Batch.DecisionID, cyc.ActionResults[0].ActionID)
		recvStore, err := OpenLocalReviewReceiverStore(ctx, recvDB)
		if err != nil {
			t.Fatalf("OpenLocalReviewReceiverStore: %v", err)
		}
		defer func() { _ = recvStore.Close() }()
		if err := recvStore.RecordConfirmation(ctx, LocalReviewReceiverProof{
			MaterOpID: b.MaterOpID, DecisionID: b.DecisionID, ActionID: b.ActionID,
			SwarmID: b.SwarmID, TaskName: b.TaskName, TaskGeneration: b.TaskGeneration,
			WitnessName: b.WitnessName, WitnessConvID: b.WitnessConvID,
			WitnessEnrollmentNs: b.WitnessEnrollmentNs,
			ClientMessageID:     expectedLocalReviewClientMessageID(b.MaterOpID),
			Status:              "pending", ReceiptRef: "verify:pending",
		}); err != nil {
			t.Fatalf("RecordConfirmation(pending): %v", err)
		}
		rc := turnloopruntime.LocalReviewReceipt{
			MaterOpID: b.MaterOpID, DecisionID: b.DecisionID, ActionID: b.ActionID,
			SwarmID: b.SwarmID, TaskName: b.TaskName, TaskGeneration: b.TaskGeneration,
			WitnessName: b.WitnessName, WitnessConvID: b.WitnessConvID,
			WitnessEnrollmentNs: b.WitnessEnrollmentNs,
			ClientMessageID:     expectedLocalReviewClientMessageID(b.MaterOpID),
			Status:              contract.ApplyApplied, Reason: contract.ReasonOK,
			ReceiptRef: "verify:woken=1,spawned=0", RecordedAtUTC: clk.NowUTC(),
		}
		rc.ReceiptDigest = turnloopruntime.ComputeLocalReviewReceiptDigest(rc)
		if err := ctrl.SettleVerifiedLocalReviewReceipt(ctx, rc); !errors.Is(err, turnloopruntime.ErrReceiptUnverified) {
			t.Fatalf("pending receiver proof must return ErrReceiptUnverified, got %v", err)
		}
		bAfter, _, _ := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, b.DecisionID, b.ActionID)
		if bAfter.State != "held" {
			t.Fatalf("binding must stay held while receiver proof is pending, got %+v", bAfter)
		}
	})
}

func defaultFakeModels() []lsclient.ModelInfo {
	return []lsclient.ModelInfo{
		{Label: "Gemini Pro Max", ModelEnum: "MODEL_GEMINI_PRO_MAX"},
		{Label: "Gemini Pro", ModelEnum: "MODEL_GEMINI_PRO"},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_GEMINI_FLASH_NEXT"},
		{Label: "Gemini Flash Lite", ModelEnum: "MODEL_GEMINI_FLASH_LITE"},
	}
}
