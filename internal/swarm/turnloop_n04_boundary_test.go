package swarm

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

type n04ReceiverMode int32

const (
	n04ReceiverConfirm n04ReceiverMode = iota
	n04ReceiverAcceptNoConfirm
	n04ReceiverConfirmThenDropReply
	n04ReceiverDropNoConfirm
)

// confirmingTestLS wraps testFakeLS as a receiver-side test double owning a
// separate LocalReviewReceiverStore. Only this receiver writes durable
// confirmations into recvStore; the sending adapter reads them query-only.
type confirmingTestLS struct {
	*testFakeLS
	recvStore *LocalReviewReceiverStore
	ctrl      atomic.Pointer[TurnLoopController]
	mode      atomic.Int32
	onConfirm func()
}

func newConfirmingTestLS(t *testing.T, recvDBPath string, mode n04ReceiverMode) *confirmingTestLS {
	t.Helper()
	fake := newTestFakeLS()
	fake.setModels(defaultFakeModels())
	var store *LocalReviewReceiverStore
	if recvDBPath != "" && mode != n04ReceiverAcceptNoConfirm {
		var err error
		store, err = OpenLocalReviewReceiverStore(context.Background(), recvDBPath)
		if err != nil {
			t.Fatalf("OpenLocalReviewReceiverStore: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
	}
	c := &confirmingTestLS{testFakeLS: fake, recvStore: store}
	c.mode.Store(int32(mode))
	return c
}

func (c *confirmingTestLS) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	if err := c.testFakeLS.SendUserCascadeMessage(ctx, p); err != nil {
		return err
	}
	m := n04ReceiverMode(c.mode.Load())
	if m == n04ReceiverDropNoConfirm {
		return errors.New("simulated uncertain transport drop without receiver confirmation")
	}
	if m == n04ReceiverAcceptNoConfirm || !strings.HasPrefix(p.ClientMessageID, "nectere-n04-") {
		return nil
	}
	materOpID := strings.TrimPrefix(p.ClientMessageID, "nectere-n04-")
	if err := c.confirmMaterOp(context.Background(), materOpID, p.CascadeID, p.ClientMessageID); err != nil {
		return err
	}
	if c.onConfirm != nil {
		c.onConfirm()
	}
	if m == n04ReceiverConfirmThenDropReply {
		return errors.New("simulated lost transport reply after receiver durable apply")
	}
	return nil
}

func (c *confirmingTestLS) confirmMaterOp(ctx context.Context, materOpID, convID, clientMsgID string) error {
	ctrl := c.ctrl.Load()
	if ctrl == nil || ctrl.Service() == nil || c.recvStore == nil {
		return errors.New("confirming receiver missing controller or store")
	}
	decs, err := ctrl.Service().Outbox().LoadAllDecisions(ctx)
	if err != nil {
		return err
	}
	for _, d := range decs {
		for _, a := range d.Batch.Actions {
			b, ok, bErr := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, d.DecisionID, a.ActionID)
			if bErr == nil && ok && b.MaterOpID == materOpID {
				return c.recvStore.RecordConfirmation(ctx, LocalReviewReceiverProof{
					MaterOpID:           b.MaterOpID,
					DecisionID:          b.DecisionID,
					ActionID:            b.ActionID,
					SwarmID:             b.SwarmID,
					TaskName:            b.TaskName,
					TaskGeneration:      b.TaskGeneration,
					WitnessName:         b.WitnessName,
					WitnessConvID:       convID,
					WitnessEnrollmentNs: b.WitnessEnrollmentNs,
					ClientMessageID:     clientMsgID,
					Status:              "applied",
					ReceiptRef:          "verify:woken=1,spawned=0",
					AttemptCount:        1,
					RecordedAt:          time.Now().UTC(),
				})
			}
		}
	}
	return errors.New("binding not found for receiver confirmation: " + materOpID)
}

func n04BoundaryTurnEvent(swarmID, evID, member string, seq uint64, clk contract.Clock) contract.TurnEvent {
	return contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            evID,
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeCodex,
		SessionIncarnation: "inc-n04-boundary",
		SwarmID:            swarmID,
		RootSwarmID:        swarmID,
		MemberName:         member,
		MemberRole:         contract.RoleWorker,
		LogicalTurnID:      "turn-" + evID,
		Phase:              contract.PhasePostTurn,
		MonotonicSeq:       seq,
		ObservedAt:         clk.NowUTC(),
		BootElapsed:        clk.BootElapsed(),
		CoverageGapReason:  contract.ReasonOK,
	}
}

func setupReportedSingleReviewSwarm(
	t *testing.T,
	mgr *Manager,
	title string,
	witnesses []string,
) (*SwarmSnapshot, string, *MemberRecord, map[string]*MemberRecord) {
	t.Helper()
	ctx := context.Background()
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, title, false)
	worker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "worker-1",
		Role: RoleWorker, StartParked: true, Brief: "worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(worker-1): %v", err)
	}
	wits := make(map[string]*MemberRecord, len(witnesses))
	for _, wn := range witnesses {
		ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: wn,
			Role: RoleVerifier, StartParked: true, Brief: "independent witness " + wn,
		})
		if err != nil {
			t.Fatalf("SpawnMember(%s): %v", wn, err)
		}
		wits[wn] = ver
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "t1", Purpose: "Implement t1", Witnesses: witnesses},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "t1",
	}); err != nil {
		t.Fatalf("ClaimTask(t1): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "t1",
		Content: "t1 ready", Summary: "t1 done", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork(t1): %v", err)
	}
	return snap, coordConv, worker, wits
}

func TestN04Boundary_DefaultOffAndLegacyCutover(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "tl-default.sqlite")
	recvDB := filepath.Join(dir, "local_review_receiver.sqlite")
	recvLS := newConfirmingTestLS(t, recvDB, n04ReceiverConfirm)
	mgr, err := NewManager(recvLS, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetTimingForTests(5*time.Second, 5*time.Millisecond)
	t.Cleanup(mgr.Close)
	clk := contract.NewFakeClock(time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC), "boot-default-off")

	// Default EnableTurnLoop: LocalReview == nil -> legacy only.
	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           dbPath,
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}
	snapPre, _, workerPre, _ := setupReportedSingleReviewSwarm(t, mgr, "pre-cutover", []string{"ver-1"})
	evPre := n04BoundaryTurnEvent(snapPre.SwarmID, "ev-pre-1", workerPre.Name, 1, clk)
	cycPre, err := ctrl.Service().ObserveTurnWithResult(ctx, evPre)
	if err != nil {
		t.Fatalf("default legacy cycle: %v", err)
	}
	aPre, ok, err := ctrl.Service().Outbox().LookupExecutionAssignment(ctx, snapPre.SwarmID, evPre.Source, evPre.EventID)
	if err != nil || !ok || aPre.OwnerPath != turnloopruntime.OwnerPathLegacy {
		t.Fatalf("expected OwnerPathLegacy when default-off, got ok=%v err=%v assign=%+v", ok, err, aPre)
	}
	if _, hasB, _ := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, cycPre.Batch.DecisionID, "collective-verify-"+snapPre.SwarmID); hasB {
		t.Fatal("default-off must not persist N04 local review bindings")
	}
	if err := mgr.DisableTurnLoop(); err != nil {
		t.Fatalf("DisableTurnLoop: %v", err)
	}

	// Re-enable WITH opt-in LocalReview: pre-existing swarm stays legacy; new swarm enters candidate!
	ctrl2, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           dbPath,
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
		t.Fatalf("EnableTurnLoop(opt-in): %v", err)
	}
	recvLS.ctrl.Store(ctrl2)
	evPre2 := n04BoundaryTurnEvent(snapPre.SwarmID, "ev-pre-2", workerPre.Name, 2, clk)
	if _, err := ctrl2.Service().ObserveTurnWithResult(ctx, evPre2); err != nil {
		t.Fatalf("pre-cutover swarm turn: %v", err)
	}
	if a2, ok, _ := ctrl2.Service().Outbox().LookupExecutionAssignment(ctx, snapPre.SwarmID, evPre2.Source, evPre2.EventID); !ok || a2.OwnerPath != turnloopruntime.OwnerPathLegacy {
		t.Fatalf("pre-existing swarm must stay legacy after opt-in cutover, got ok=%v %+v", ok, a2)
	}

	snapNew, _, workerNew, _ := setupReportedSingleReviewSwarm(t, mgr, "post-cutover-new", []string{"ver-1"})
	evNew := n04BoundaryTurnEvent(snapNew.SwarmID, "ev-new-1", workerNew.Name, 1, clk)
	cycNew, err := ctrl2.Service().ObserveTurnWithResult(ctx, evNew)
	if err != nil {
		t.Fatalf("new opted-in swarm turn: %v", err)
	}
	if aNew, ok, _ := ctrl2.Service().Outbox().LookupExecutionAssignment(ctx, snapNew.SwarmID, evNew.Source, evNew.EventID); !ok || aNew.OwnerPath != turnloopruntime.OwnerPathCandidate {
		t.Fatalf("new opted-in swarm should enter OwnerPathCandidate, got ok=%v %+v", ok, aNew)
	}
	if len(cycNew.ActionResults) != 1 || cycNew.ActionResults[0].Status != contract.ApplyApplied {
		t.Fatalf("expected ApplyApplied on new opted-in swarm, got %+v", cycNew.ActionResults)
	}
}

func TestN04Boundary_NoMultiTaskPiggybackAndLegacyContrast(t *testing.T) {
	ctx := context.Background()
	mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 27, 10, 15, 0, 0, time.UTC), "boot-piggyback")

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-piggyback.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
		LocalReview: &LocalReviewConfig{
			Enabled:       true,
			AllowNewLocal: true,
		},
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "piggyback", false)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "worker-1",
		Role: RoleWorker, StartParked: true, Brief: "worker 1",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "worker-2",
		Role: RoleWorker, StartParked: true, Brief: "worker 2",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w2): %v", err)
	}
	ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-1",
		Role: RoleVerifier, StartParked: true, Brief: "independent witness 1",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-1): %v", err)
	}
	ver2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-2",
		Role: RoleVerifier, StartParked: true, Brief: "independent witness 2",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-2): %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "t1", Purpose: "Task 1", Witnesses: []string{ver.Name}},
		{Name: "t2", Purpose: "Task 2", Witnesses: []string{ver2.Name}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	for _, pair := range []struct{ conv, task string }{{w1.ConversationID, "t1"}, {w2.ConversationID, "t2"}} {
		if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: pair.conv, TaskName: pair.task}); err != nil {
			t.Fatalf("ClaimTask(%s): %v", pair.task, err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: pair.conv, TaskName: pair.task,
			Content: "done " + pair.task, Summary: "done", Outcome: nex.WorkCompleted,
		}); err != nil {
			t.Fatalf("ReportWork(%s): %v", pair.task, err)
		}
	}

	// Pre-intake sees 2 eligible reviews (>1) -> unsupported before intake -> stays legacy!
	ev := n04BoundaryTurnEvent(snap.SwarmID, "ev-multi", w1.Name, 1, clk)
	_, err = ctrl.Service().ObserveTurnWithResult(ctx, ev)
	if err != nil {
		t.Fatalf("ObserveTurnWithResult(multi): %v", err)
	}
	if a, ok, _ := ctrl.Service().Outbox().LookupExecutionAssignment(ctx, snap.SwarmID, ev.Source, ev.EventID); !ok || a.OwnerPath != turnloopruntime.OwnerPathLegacy {
		t.Fatalf("2-review batch must stay legacy before intake, got ok=%v %+v", ok, a)
	}
	// Multi-task ActionStartVerification directly against N04 authorizer/actuator rejects!
	multiAct := contract.Action{
		ActionID:      "act-multi",
		Kind:          contract.ActionStartVerification,
		Dimension:     contract.DimVerification,
		Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{ReuseIdleCount: 1, ReviewTaskNames: []string{"t1", "t2"}},
	}
	if err := ctrl.LocalReviewAuthorizer().AuthorizeAction(ctx, snap.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap.SwarmID}, multiAct, contract.LiveRevisionState{}); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("LocalReviewAuthorizer must reject multi-task ReviewTaskNames, got %v", err)
	}
	for _, ov := range []contract.ActionParams{
		{SpawnBatchCount: math.MaxInt, ReuseIdleCount: 1, ReviewTaskNames: []string{"t1"}},
		{SpawnBatchCount: 1, ReuseIdleCount: math.MaxInt, ReviewTaskNames: []string{"t1"}},
	} {
		badAct := contract.Action{
			ActionID:      "act-maxint",
			Kind:          contract.ActionStartVerification,
			Dimension:     contract.DimVerification,
			Subject:       contract.ActionSubject{GroupID: "reviewers-main", TaskName: "t1"},
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
			Params:        ov,
		}
		if err := ctrl.LocalReviewAuthorizer().AuthorizeAction(ctx, snap.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap.SwarmID}, badAct, contract.LiveRevisionState{}); !errors.Is(err, contract.ErrAuthorityDenied) {
			t.Fatalf("LocalReviewAuthorizer must reject MaxInt overflow slot params %+v, got %v", ov, err)
		}
	}
	_ = fakeLS
}

func TestN04Boundary_ExtraWitnessBetweenPlanAndMutationTime(t *testing.T) {
	ctx := context.Background()
	mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 27, 10, 30, 0, 0, time.UTC), "boot-mut-boundary")

	var injectedOnce bool
	var injectedSwarm string
	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-mut.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
		LocalReview: &LocalReviewConfig{
			Enabled:       true,
			AllowNewLocal: true,
			Faults: &LocalReviewFaultHooks{
				// Runs AFTER Evaluate, AuthorizeAction, AND ClaimActionForDispatch passed,
				// right BEFORE ExecuteAction acquires ls.mu at the mutation boundary!
				BeforeMutationLock: func(_ context.Context, swarmID, taskName, witnessName string) {
					if injectedOnce || swarmID != injectedSwarm {
						return
					}
					injectedOnce = true
					ls, lErr := mgr.getLive(swarmID)
					if lErr != nil {
						return
					}
					ls.mu.Lock()
					ls.aggregate.RewritePreClaimTaskWitnesses(taskName, []string{witnessName, "ver-2"}, true, nil, false, clk.NowUTC())
					ls.mu.Unlock()
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	snap, coordConv, worker, wits := setupReportedSingleReviewSwarm(t, mgr, "mut-extra-witness", []string{"ver-1"})
	injectedSwarm = snap.SwarmID
	ver2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-2",
		Role: RoleVerifier, StartParked: true, Brief: "sneaky second witness",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-2): %v", err)
	}

	ev := n04BoundaryTurnEvent(snap.SwarmID, "ev-mut-1", worker.Name, 1, clk)
	beforeSnap, _ := mgr.GetSwarm(snap.SwarmID)
	fakeLS.mu.Lock()
	beforeStarts := len(fakeLS.started)
	fakeLS.mu.Unlock()
	cyc, err := ctrl.Service().ObserveTurnWithResult(ctx, ev)
	if err != nil {
		t.Fatalf("ObserveTurnWithResult: %v", err)
	}
	if !injectedOnce {
		t.Fatal("expected BeforeMutationLock hook to execute")
	}
	if len(cyc.ActionResults) != 1 || cyc.ActionResults[0].Status != contract.ApplyRejected || cyc.ActionResults[0].Reason != contract.ReasonAuthorityExceeded {
		t.Fatalf("mutation boundary MUST reject expanded witness set, got %+v", cyc.ActionResults)
	}
	if len(fakeLS.sentFor(wits["ver-1"].ConversationID)) != 0 || len(fakeLS.sentFor(ver2.ConversationID)) != 0 {
		t.Fatalf("zero wakes permitted when witness set expanded before mutation (ver1=%d ver2=%d)",
			len(fakeLS.sentFor(wits["ver-1"].ConversationID)), len(fakeLS.sentFor(ver2.ConversationID)))
	}
	fakeLS.mu.Lock()
	afterStarts := len(fakeLS.started)
	fakeLS.mu.Unlock()
	after, _ := mgr.GetSwarm(snap.SwarmID)
	if len(after.Members) != len(beforeSnap.Members) || afterStarts != beforeStarts {
		t.Fatalf("zero spawns permitted on rejection, members=%d->%d starts=%d->%d", len(beforeSnap.Members), len(after.Members), beforeStarts, afterStarts)
	}

	// Also prove expansion/veto AFTER BeforeMutationLock & claim/AuthorizeGate, right before actual delivery,
	// aborts with 0 wakes & 0 spawns!
	t.Run("ExpansionAfterClaimBeforeActualDeliveryRejected", func(t *testing.T) {
		mgrD, lsD, dirD := newTurnLoopTestManager(t, 16)
		clkD := contract.NewFakeClock(time.Date(2026, 12, 27, 10, 45, 0, 0, time.UTC), "boot-pre-send")
		var swmD string
		var postHookMutated bool
		ctrlD, err := mgrD.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dirD, "tl-presend.sqlite"),
			Clock:            clkD,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			LocalReview: &LocalReviewConfig{
				Enabled:       true,
				AllowNewLocal: true,
				Faults: &LocalReviewFaultHooks{
					BeforeReceiverDelivery: func(_ context.Context, tgt turnloopruntime.ResolvedLocalReviewTarget) error {
						if tgt.SwarmID == swmD && !postHookMutated {
							postHookMutated = true
							if ls, lErr := mgrD.getLive(tgt.SwarmID); lErr == nil {
								ls.mu.Lock()
								ls.aggregate.RewritePreClaimTaskWitnesses(tgt.TaskName, []string{tgt.WitnessName, "ver-2"}, true, nil, false, clkD.NowUTC())
								ls.mu.Unlock()
							}
						}
						return nil
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		snapD, coordD, workerD, witsD := setupReportedSingleReviewSwarm(t, mgrD, "pre-send-mut", []string{"ver-1"})
		swmD = snapD.SwarmID
		ver2D, _ := mgrD.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snapD.SwarmID, CallerConvID: coordD, Name: "ver-2",
			Role: RoleVerifier, StartParked: true, Brief: "late witness 2",
		})
		beforeBoard, _, _ := mgrD.ReadBoard(snapD.SwarmID, coordD, 0, "review_wake", "", "", 100)
		lsD.mu.Lock()
		startsPre := len(lsD.started)
		lsD.mu.Unlock()
		cycD, err := ctrlD.Service().ObserveTurnWithResult(ctx, n04BoundaryTurnEvent(snapD.SwarmID, "ev-presend", workerD.Name, 1, clkD))
		if err != nil {
			t.Fatalf("ObserveTurnWithResult(presend): %v", err)
		}
		if !postHookMutated || len(cycD.ActionResults) != 1 || cycD.ActionResults[0].Status != contract.ApplyRejected {
			t.Fatalf("expected pre-delivery expansion to reject cleanly, got mutated=%v results=%+v", postHookMutated, cycD.ActionResults)
		}
		lsD.mu.Lock()
		startsPost := len(lsD.started)
		lsD.mu.Unlock()
		afterBoard, _, _ := mgrD.ReadBoard(snapD.SwarmID, coordD, 0, "review_wake", "", "", 100)
		if startsPost != startsPre || len(lsD.sentFor(witsD["ver-1"].ConversationID)) != 0 || len(lsD.sentFor(ver2D.ConversationID)) != 0 || len(afterBoard) != len(beforeBoard) {
			t.Fatalf("pre-delivery veto must permit 0 wakes, 0 spawns, and 0 review_wake board entries (board %d->%d)", len(beforeBoard), len(afterBoard))
		}
	})
}

func TestN04Boundary_WitnessIndependenceForkTaintAndRemoteRejection(t *testing.T) {
	ctx := context.Background()
	mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 27, 11, 0, 0, 0, time.UTC), "boot-indep")

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-indep.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
		LocalReview: &LocalReviewConfig{
			Enabled:       true,
			AllowNewLocal: true,
		},
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// 1. Author == Witness (with Subject.MemberName == ""!): must stay non-candidate or reject cleanly with 0 wakes.
	t.Run("AuthorSelfReviewRejectedEvenWithoutSubjectMember", func(t *testing.T) {
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "self-rev", false)
		worker, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-author",
			Role: RoleWorker, StartParked: true, Brief: "author",
		})
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t-self", Purpose: "self work"},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "t-self"}); err != nil {
			t.Fatalf("ClaimTask: %v", err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "t-self",
			Content: "done", Summary: "done", Outcome: nex.WorkCompleted,
		}); err != nil {
			t.Fatalf("ReportWork: %v", err)
		}
		ls, _ := mgr.getLive(snap.SwarmID)
		ls.mu.Lock()
		ls.aggregate.RewritePreClaimTaskWitnesses("t-self", []string{worker.Name}, true, nil, false, clk.NowUTC())
		ls.mu.Unlock()

		act := contract.Action{
			ActionID: "act-self", Kind: contract.ActionStartVerification, Dimension: contract.DimVerification,
			Subject: contract.ActionSubject{GroupID: "reviewers-main", TaskName: "t-self"}, AuthorityMode: contract.AuthorityAutoApply,
			Reason: contract.ReasonOK, Params: contract.ActionParams{ReuseIdleCount: 1, ReviewTaskNames: []string{"t-self"}},
		}
		// Note legacy ctrl.AuthorizeAction skips empty Subject.MemberName; LocalReviewAuthorizer MUST reject!
		if err := ctrl.LocalReviewAuthorizer().AuthorizeAction(ctx, snap.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap.SwarmID}, act, contract.LiveRevisionState{}); !errors.Is(err, contract.ErrAuthorityDenied) {
			t.Fatalf("LocalReviewAuthorizer must reject author==witness even when Subject.MemberName is empty, got %v", err)
		}
	})

	// 2. Fork-tainted witness rejected by LocalReviewAuthorizer!
	t.Run("ForkTaintedWitnessRejected", func(t *testing.T) {
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "fork-rev", false)
		worker, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "worker-fork",
			Role: RoleWorker, StartParked: true, Brief: "worker",
		})
		forkedW, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-fork",
			Role: RoleWorker, StartParked: true, ForkFrom: worker.Name, Brief: "forked member",
		})
		if err != nil {
			t.Fatalf("SpawnMember(forked): %v", err)
		}
		cleanVer, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-clean",
			Role: RoleVerifier, StartParked: true, Brief: "clean verifier",
		})
		if err != nil {
			t.Fatalf("SpawnMember(clean): %v", err)
		}
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t-fork", Purpose: "fork check", Witnesses: []string{cleanVer.Name}},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "t-fork"}); err != nil {
			t.Fatalf("ClaimTask: %v", err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "t-fork",
			Content: "done", Summary: "done", Outcome: nex.WorkCompleted,
		}); err != nil {
			t.Fatalf("ReportWork: %v", err)
		}
		lsFork, _ := mgr.getLive(snap.SwarmID)
		lsFork.mu.Lock()
		lsFork.aggregate.RewritePreClaimTaskWitnesses("t-fork", []string{forkedW.Name}, true, nil, false, clk.NowUTC())
		lsFork.mu.Unlock()
		act := contract.Action{
			ActionID: "act-fork", Kind: contract.ActionStartVerification, Dimension: contract.DimVerification,
			Subject: contract.ActionSubject{GroupID: "reviewers-main", TaskName: "t-fork"}, AuthorityMode: contract.AuthorityAutoApply,
			Reason: contract.ReasonOK, Params: contract.ActionParams{ReuseIdleCount: 1, ReviewTaskNames: []string{"t-fork"}},
		}
		if err := ctrl.LocalReviewAuthorizer().AuthorizeAction(ctx, snap.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap.SwarmID}, act, contract.LiveRevisionState{}); !errors.Is(err, contract.ErrAuthorityDenied) {
			t.Fatalf("expected fork-tainted witness rejected, got %v", err)
		}
		if len(fakeLS.sentFor(forkedW.ConversationID)) != 0 {
			t.Fatal("fork-tainted witness must receive 0 wakes")
		}
	})

	// 3. Missing/killed assigned witness refused with 0 spawns and no spawn fallback!
	t.Run("MissingOrKilledWitnessRefusedZeroSpawnFallback", func(t *testing.T) {
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "missing-wit", false)
		worker, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "worker-miss",
			Role: RoleWorker, StartParked: true, Brief: "worker",
		})
		deadVer, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-dead",
			Role: RoleVerifier, StartParked: true, Brief: "verifier later killed",
		})
		if err != nil {
			t.Fatalf("SpawnMember(ver-dead): %v", err)
		}
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t-miss", Purpose: "missing witness", Witnesses: []string{deadVer.Name}},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "t-miss"}); err != nil {
			t.Fatalf("ClaimTask: %v", err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "t-miss",
			Content: "done", Summary: "done", Outcome: nex.WorkCompleted,
		}); err != nil {
			t.Fatalf("ReportWork: %v", err)
		}
		if _, err := mgr.KillMember(ctx, snap.SwarmID, coordConv, deadVer.Name, false); err != nil {
			t.Fatalf("KillMember: %v", err)
		}
		fakeLS.mu.Lock()
		startsBefore := len(fakeLS.started)
		fakeLS.mu.Unlock()
		beforeSnap, _ := mgr.GetSwarm(snap.SwarmID)

		act := contract.Action{
			ActionID: "act-miss", Kind: contract.ActionStartVerification, Dimension: contract.DimVerification,
			Subject: contract.ActionSubject{GroupID: "reviewers-main", TaskName: "t-miss"}, AuthorityMode: contract.AuthorityAutoApply,
			Reason: contract.ReasonOK, Params: contract.ActionParams{SpawnBatchCount: 1, ReviewTaskNames: []string{"t-miss"}},
		}
		if err := ctrl.LocalReviewAuthorizer().AuthorizeAction(ctx, snap.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap.SwarmID}, act, contract.LiveRevisionState{}); !errors.Is(err, contract.ErrAuthorityDenied) {
			t.Fatalf("killed/missing witness MUST be refused without spawn fallback, got %v", err)
		}
		fakeLS.mu.Lock()
		startsAfter := len(fakeLS.started)
		fakeLS.mu.Unlock()
		afterSnap, _ := mgr.GetSwarm(snap.SwarmID)
		if startsAfter != startsBefore || len(afterSnap.Members) != len(beforeSnap.Members) {
			t.Fatalf("missing target refusal must spawn 0 members: starts %d->%d members %d->%d",
				startsBefore, startsAfter, len(beforeSnap.Members), len(afterSnap.Members))
		}
	})
}

func TestN04Boundary_NonePendingZeroWakeBudgetAndStaleLease(t *testing.T) {
	ctx := context.Background()
	mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 27, 11, 30, 0, 0, time.UTC), "boot-zero-wake")

	var capacityZeroHook bool
	var targetSwarmCap string
	var capVerConv string
	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-zero.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
		LocalReview: &LocalReviewConfig{
			Enabled:              true,
			AllowNewLocal:        true,
			AdmitZeroReviewTurns: true,
			Faults: &LocalReviewFaultHooks{
				BeforeMutationLock: func(_ context.Context, swarmID, _, _ string) {
					if capacityZeroHook && swarmID == targetSwarmCap {
						// Inject working/busy member state right before mutation lock to verify woken=0,spawned=0!
						ls, lErr := mgr.getLive(swarmID)
						if lErr == nil {
							ls.mu.Lock()
							_ = ls.aggregate.ApplyWakeDelivered(lifecycle.WakeDeliveredCommand{
								Member: lifecycle.MemberIdentity{Name: "ver-1", ConversationID: capVerConv},
								Seq:    99,
								Reason: "already busy",
								Now:    clk.NowUTC(),
							})
							ls.mu.Unlock()
						}
					}
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// 1. Busy witness / zero capacity preserves verify:woken=0,spawned=0 cleanly with zero wakes.
	snapCap, _, workerCap, witsCap := setupReportedSingleReviewSwarm(t, mgr, "cap-zero", []string{"ver-1"})
	targetSwarmCap = snapCap.SwarmID
	capVerConv = witsCap["ver-1"].ConversationID
	capacityZeroHook = true
	evBusy := n04BoundaryTurnEvent(snapCap.SwarmID, "ev-busy", workerCap.Name, 1, clk)
	cycBusy, err := ctrl.Service().ObserveTurnWithResult(ctx, evBusy)
	if err != nil || len(cycBusy.ActionResults) != 1 || cycBusy.ActionResults[0].ReceiptRef != "verify:woken=0,spawned=0" ||
		cycBusy.ActionResults[0].Reason != contract.ReasonNoChange || !cycBusy.ActionResults[0].ZeroClaimNoOp {
		t.Fatalf("expected verify:woken=0,spawned=0 (ReasonNoChange, ZeroClaimNoOp) on busy witness, got err=%v results=%+v", err, cycBusy.ActionResults)
	}
	if len(fakeLS.sentFor(witsCap["ver-1"].ConversationID)) != 0 {
		t.Fatal("busy witness must receive 0 wakes")
	}
	capacityZeroHook = false

	// 2. Budget exhaustion blocks new review turns cleanly.
	snapBud, _, workerBud, witsBud := setupReportedSingleReviewSwarm(t, mgr, "bud-zero", []string{"ver-1"})
	lsBud, _ := mgr.getLive(snapBud.SwarmID)
	lsBud.mu.Lock()
	lsBud.treeTracker.SetRootBudget(TreeBudget{MaxWeightedUnits: 1, UsedWeightedUnits: 1})
	lsBud.mu.Unlock()

	evBud := n04BoundaryTurnEvent(snapBud.SwarmID, "ev-bud", workerBud.Name, 1, clk)
	cycBud, err := ctrl.Service().ObserveTurnWithResult(ctx, evBud)
	if err != nil {
		t.Fatalf("budget exhausted turn err=%v", err)
	}
	if len(cycBud.ActionResults) != 0 || len(fakeLS.sentFor(witsBud["ver-1"].ConversationID)) != 0 {
		t.Fatalf("budget exhaustion must emit/wake zero actions, got results=%+v wakes=%d",
			cycBud.ActionResults, len(fakeLS.sentFor(witsBud["ver-1"].ConversationID)))
	}

	// Restore budget, witness reviews & accepts task BEFORE ObserveTurn -> none-pending preserved cleanly!
	lsBud.mu.Lock()
	lsBud.treeTracker.SetRootBudget(TreeBudget{MaxWeightedUnits: 100, UsedWeightedUnits: 0})
	lsBud.mu.Unlock()
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snapBud.SwarmID, CallerConvID: witsBud["ver-1"].ConversationID, TaskName: "t1",
		Dissent: false, Assessment: "ok",
	}); err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}
	evNone := n04BoundaryTurnEvent(snapBud.SwarmID, "ev-none", workerBud.Name, 2, clk)
	cycNone, err := ctrl.Service().ObserveTurnWithResult(ctx, evNone)
	if err != nil || cycNone.DecisionStatus != turnloopruntime.DecisionSettled || len(cycNone.ActionResults) != 0 {
		t.Fatalf("none-pending must settle cleanly with zero actions/wakes, got err=%v cyc=%+v", err, cycNone)
	}
}
