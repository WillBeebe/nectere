package swarm

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/execruntime"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestTurnLoopIntegration_RealManagerLifecycleHooksEndToEnd(t *testing.T) {
	ctx := context.Background()
	mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 8, 30, 0, 0, time.UTC), "boot-int-e2e")

	_, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:                filepath.Join(dir, "tl-int-e2e.sqlite"),
		Clock:                 clk,
		HostRuntime:           contract.RuntimeCodex,
		DriverHooksWired:      true,
		PublishBoardDecisions: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// 1. InitSwarm -> fires PhaseStartup automatically.
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "int-lifecycle", false)
	if mgr.TurnLoopRevision() == 0 {
		t.Fatal("expected InitSwarm hook to record startup decision")
	}

	// Spawn a parked independent verifier (zero tokens spent until work is reported).
	ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-int",
		Role: RoleVerifier, StartParked: true, Brief: "Independent reviewer",
	})
	if err != nil {
		t.Fatalf("SpawnMember(verifier): %v", err)
	}
	if len(fakeLS.sentFor(ver.ConversationID)) != 0 {
		t.Fatal("expected parked verifier to receive 0 messages before work report")
	}

	// 2. CreateTasksBatch -> fires PhaseDemandChange automatically -> expands worker for task-a.
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "task-a", Purpose: "Implement module A", Witnesses: []string{"ver-int"}},
		{Name: "task-b", Purpose: "Follow-up module B", DependsOn: []PendingTaskDep{{TaskName: "task-a"}}, Witnesses: []string{"ver-int"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	afterCreate, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatalf("GetSwarm(%s) not found", snap.SwarmID)
	}
	taskA := afterCreate.Tasks["task-a"]
	if taskA == nil || taskA.Status != TaskStatusActive || taskA.Assignee == "" {
		t.Fatalf("expected CreateTasksBatch hook to auto-expand and lease task-a, got %+v", taskA)
	}
	if afterCreate.Tasks["task-b"].Status != TaskStatusWaitingDeps {
		t.Fatalf("expected task-b still waiting_deps, got %s", afterCreate.Tasks["task-b"].Status)
	}
	workerA := afterCreate.Members[taskA.Assignee]
	if workerA == nil {
		t.Fatalf("expected assignee @%s present", taskA.Assignee)
	}

	// 3. ReportWork -> fires normalized post_turn hook -> wakes parked verifier!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: workerA.ConversationID, TaskName: "task-a",
		Content: "verified implementation A", Summary: "done A", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	fakeLS.waitSentContains(t, ver.ConversationID, "task-a", 2*time.Second)

	// Worker parks cleanly via MarkWait -> fires safe handoff boundary hook.
	if _, err := mgr.MarkWait(snap.SwarmID, workerA.ConversationID, WakeModeMentions); err != nil {
		t.Fatalf("MarkWait(workerA): %v", err)
	}

	// 4. WitnessReview(approve) -> fires normalized post_turn hook -> auto-settles task-a,
	// unlocks task-b, and reuses parked workerA for task-b!
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: ver.ConversationID, TaskName: "task-a",
		Dissent: false, Assessment: "Verified primary sources",
	}); err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}

	afterReview, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatalf("GetSwarm(afterReview) not found")
	}
	if afterReview.Tasks["task-a"].Status != TaskStatusAccepted {
		t.Fatalf("expected task-a accepted, got %s", afterReview.Tasks["task-a"].Status)
	}
	taskB := afterReview.Tasks["task-b"]
	if taskB == nil || taskB.Status != TaskStatusActive {
		t.Fatalf("expected unlocked task-b to be dispatched automatically via WitnessReview hook, got %+v", taskB)
	}

	// 5. ResolveTask (cancel task-b) -> fires PhaseCancellation non-turn hook.
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "task-b",
		Outcome: "cancel", Reason: "scope superseded",
	}); err != nil {
		t.Fatalf("ResolveTask(cancel): %v", err)
	}

	// 6. Wake rate-limit observation fires async PhasePressureChange without deadlocking.
	mgr.onTurnLoopWakeObserved(swarmruntime.WakeObservation{
		Kind:      swarmruntime.WakeRateLimited,
		SwarmID:   snap.SwarmID,
		ModelEnum: "MODEL_GEMINI_PRO_MAX",
	})

	// Verify invariants: zero extra LLM calls, all public views safe, multiple decisions recorded.
	stats, ok := mgr.TurnLoopStats()
	if !ok || stats.ExtraInferenceCalls != 0 {
		t.Fatalf("expected ExtraInferenceCalls==0, got ok=%v stats=%+v", ok, stats)
	}
	if stats.TurnsProcessed == 0 || stats.NonTurnTriggers == 0 {
		t.Fatalf("expected both turns and between-turn triggers processed, got %+v", stats)
	}
	if err := mgr.TurnLoopEvidence().AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews failed: %v", err)
	}
}

func TestTurnLoopIntegration_LiveCommonsPoolOwnerWakeOnRelease(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 8, 40, 0, 0, time.UTC), "boot-commons-int")

	// Open REAL Package F commons.Service with a 2-core, 2-GiB local pool envelope.
	sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
	prof := contract.ResourceProfile{
		ProfileID:       "worker-2c",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassVerification,
		Vector:          contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048},
		MaxRuntime:      5 * time.Minute,
	}
	profDigest, err := prof.CanonicalDigest()
	if err != nil {
		t.Fatalf("prof.CanonicalDigest: %v", err)
	}
	autoAdmit := true
	poolSvc, err := commons.Open(ctx, commons.Config{
		DBPath:          filepath.Join(dir, "commons.sqlite"),
		PoolID:          "local-commons-test",
		PoolIncarnation: "inc-commons-1",
		OperatorCaps:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048},
		ParentLimits:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048},
		EnforcementMode: contract.EnforcementTestDouble,
		HostOS:          "linux",
		Clock:           clk,
		Profiles:        map[string]contract.ResourceProfile{"worker-2c": prof},
		Arbitrator:      elastic.NewArbitrator(elastic.Config{}),
		Supervisor:      sup,
		AutoAdmit:       &autoAdmit,
	})
	if err != nil {
		t.Fatalf("commons.Open: %v", err)
	}
	t.Cleanup(func() { _ = poolSvc.Close() })

	// Occupy the entire 2-core, 2-GiB pool with an active grant so free capacity is 0.
	scopeDigest := strings.Repeat("5", 64)
	auth := contract.CallerAuthority{
		PoolID:            "local-commons-test",
		PoolIncarnation:   "inc-commons-1",
		RunnerID:          "runner-a",
		OperatorPrincipal: "op-local",
		RootSwarmID:       "other-root",
		AuthKind:          contract.AuthBoundedLocalRun,
		LocalRunID:        "run-occupy-1",
		AuthorizedBy:      "op-local",
		RunExpiresAt:      clk.NowUTC().Add(10 * time.Minute),
		ScopeDigest:       scopeDigest,
	}
	key := contract.ExecutionKey{
		Authority:    auth,
		InvocationID: "inv-occupy-1",
		Attempt:      1,
	}
	req := contract.ExecutionRequest{
		SchemaVersion:        contract.SchemaVersion,
		Key:                  key,
		RecipeDigest:         strings.Repeat("1", 64),
		InputSnapshotDigest:  strings.Repeat("2", 64),
		ProfileID:            "worker-2c",
		ProfileRevision:      1,
		ProfileDigest:        profDigest,
		Vector:               prof.Vector,
		MaxRuntime:           5 * time.Minute,
		LatestStartUTC:       clk.NowUTC().Add(2 * time.Minute),
		HardStopUTC:          clk.NowUTC().Add(10 * time.Minute),
		BootDeadline:         clk.BootElapsed() + 10*time.Minute,
		PermittedScopeDigest: scopeDigest,
		WorkClass:            contract.WorkClassVerification,
		PriorityBand:         contract.PriorityNormal,
	}
	subRec, err := poolSvc.Submit(ctx, req)
	if err != nil || subRec.Grant == nil {
		t.Fatalf("poolSvc.Submit: rec=%+v err=%v", subRec, err)
	}
	grant := *subRec.Grant
	scope, err := sup.PrepareScope(ctx, grant)
	if err != nil {
		t.Fatalf("sup.PrepareScope: %v", err)
	}
	authStart, err := poolSvc.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
		Caller:        contract.CallerSupervisor,
		Key:           key,
		OwnerEpoch:    grant.OwnerEpoch,
		ReservationID: grant.ReservationID,
		FenceToken:    grant.FenceToken,
		ScopeName:     grant.ScopeName,
		BootID:        clk.BootID(),
	})
	if err != nil || !authStart.Authorized {
		t.Fatalf("AuthorizeStart: auth=%+v err=%v", authStart, err)
	}
	if _, err := sup.Launch(ctx, scope, authStart); err != nil {
		t.Fatalf("sup.Launch: %v", err)
	}

	// Attach Manager to live commons.Service PoolOwner.
	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:                 filepath.Join(dir, "tl-commons.sqlite"),
		PoolOwner:              poolSvc,
		PoolID:                 "local-commons-test",
		DefaultProfileID:       "worker-2c",
		DefaultReviewProfileID: "worker-2c",
		DefaultTaskVector:      prof.Vector,
		DefaultReviewVector:    prof.Vector,
		Clock:                  clk,
		HostRuntime:            contract.RuntimeCodex,
		DriverHooksWired:       true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}
	// Advance watch cursor past the initial grant event.
	if _, err := ctrl.PollPoolOnce(ctx); err != nil {
		t.Fatalf("initial PollPoolOnce: %v", err)
	}

	// Create swarm + ready task while pool is 100% full -> must block cleanly, 0 workers spawned.
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "pool-waiter", false)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "wait-for-pool", Purpose: "Needs 2c/2GiB",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	blockedSnap, _ := mgr.GetSwarm(snap.SwarmID)
	if len(blockedSnap.Members)-1 != 0 {
		t.Fatalf("expected 0 workers while real commons.Service pool is full, got %d", len(blockedSnap.Members)-1)
	}

	// Close the occupied hold in commons.Service -> releases 2 cores / 2 GiB and emits hold_closed PoolEvent.
	emptyEv, err := sup.SealAndDrain(ctx, scope, contract.TerminationSucceeded)
	if err != nil || !emptyEv.ProvesSafeReuse() {
		t.Fatalf("sup.SealAndDrain: ev=%+v err=%v", emptyEv, err)
	}
	if _, err := poolSvc.CloseHold(ctx, contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               key,
		OwnerEpoch:        grant.OwnerEpoch,
		ReservationID:     grant.ReservationID,
		FenceToken:        grant.FenceToken,
		TerminationReason: contract.TerminationSucceeded,
		Disposition:       contract.ReasonOK,
		Usage:             contract.ObservedResourceUsage{Known: true, PeakCPUMilli: 1500, PeakMemoryMiB: 1024},
		ScopeEvidence:     &emptyEv,
	}); err != nil {
		t.Fatalf("poolSvc.CloseHold: %v", err)
	}

	// Trigger watchdog periodic maintenance (zero model turns!) -> polls PoolOwner,
	// wakes parked swarm on hold_closed event, and immediately expands wait-for-pool!
	mgr.onTurnLoopPeriodic(ctx)

	afterRelease, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatalf("GetSwarm(afterRelease) not found")
	}
	if tk := afterRelease.Tasks["wait-for-pool"]; tk == nil || tk.Status != TaskStatusActive {
		t.Fatalf("expected parked swarm to launch wait-for-pool upon real commons release, got %+v", tk)
	}
}

func TestTurnLoopIntegration_ContractionNoForcedPreemption(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 32)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 8, 50, 0, 0, time.UTC), "boot-contract")
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "contraction-drain", false)

	// Start 10 active workers on 10 tasks + 4 extra idle parked workers (14 total).
	reqs := make([]CreateTaskRequest, 12)
	for i := range reqs {
		reqs[i] = CreateTaskRequest{Name: fmt.Sprintf("c-task-%02d", i+1), Purpose: "Elastic job"}
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, reqs); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	activeNames := make([]string, 10)
	for i := 0; i < 10; i++ {
		activeNames[i] = fmt.Sprintf("c-task-%02d", i+1)
	}
	if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "cw",
		Tasks: activeNames, Role: RoleWorker, Brief: "Active worker",
	}); err != nil {
		t.Fatalf("SpawnMemberBatch(active): %v", err)
	}
	if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "cidle",
		N: 4, Role: RoleWorker, StartParked: true, Brief: "Idle worker",
	}); err != nil {
		t.Fatalf("SpawnMemberBatch(idle): %v", err)
	}

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-contract.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   32,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// Contract target from 10 active down to 4 (Revision 5 §5:231: stop refills,
	// drain excess running without forced preemption, retire strictly idle excess).
	cyc, err := ctrl.SetDesiredTarget(ctx, snap.SwarmID, 4)
	if err != nil {
		t.Fatalf("SetDesiredTarget(4): %v", err)
	}
	if cyc.Batch.TargetActive != 4 {
		t.Fatalf("expected TargetActive=4 on contraction, got %d", cyc.Batch.TargetActive)
	}
	afterContract, _ := mgr.GetSwarm(snap.SwarmID)
	// All 10 running leases MUST stay intact (zero forced preemption!).
	stillActive := 0
	for _, tn := range activeNames {
		if tk := afterContract.Tasks[tn]; tk != nil && tk.Status == TaskStatusActive {
			stillActive++
		}
	}
	if stillActive != 10 {
		t.Fatalf("contraction must NOT force-preempt running leases: expected 10 still active, got %d", stillActive)
	}
	// Excess idle workers should have been safely retired.
	liveIdle := 0
	for i := 1; i <= 4; i++ {
		if mRec := afterContract.Members[fmt.Sprintf("cidle-%d", i)]; mRec != nil && mRec.State != MemberStateKilled {
			liveIdle++
		}
	}
	if liveIdle != 0 {
		t.Fatalf("expected 4 excess idle workers safely retired on contraction, got %d remaining", liveIdle)
	}
	// Remaining unclaimed c-task-11 and c-task-12 must NOT be refilled while over target!
	if afterContract.Tasks["c-task-11"].Status != TaskStatusUnclaimed || afterContract.Tasks["c-task-12"].Status != TaskStatusUnclaimed {
		t.Fatal("contraction must stop refilling excess pending tasks")
	}
	liveState, err := ctrl.ReadSwarmState(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReadSwarmState: %v", err)
	}
	if liveState.Workforce.Draining != 6 {
		t.Fatalf("expected 6 excess active workers tracked as draining, got %d", liveState.Workforce.Draining)
	}
}

func TestTurnLoopIntegration_ExecutableMembersRealTurnHooks(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC), "boot-exec")

	_, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-exec.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}
	snap, _ := initTestSwarmForTurnLoop(t, mgr, "exec-hooks", false)

	execMem := &MemberRecord{
		Name:      "exec-sentinel-1",
		Role:      RoleWorker,
		Agent:     "comlink-event-sentinel",
		Transport: TransportExec,
	}

	// Normal pre-turn + post-turn + ErrOutcomeUnknown fail-closed interrupt path.
	mgr.onTurnLoopExecTurn(snap.SwarmID, execMem, "dispatch", "wake-1", "", 0, contract.ProgressDelta{}, nil)
	mgr.onTurnLoopExecTurn(snap.SwarmID, execMem, "completed", "wake-1", "", 0, contract.ProgressDelta{VerifiedCheckpoints: 1}, nil)
	mgr.onTurnLoopExecTurn(snap.SwarmID, execMem, "dispatch", "wake-2", "", 0, contract.ProgressDelta{}, nil)
	mgr.onTurnLoopExecTurn(snap.SwarmID, execMem, "completed", "wake-2", "", 0, contract.ProgressDelta{}, execruntime.ErrOutcomeUnknown)

	stats, ok := mgr.TurnLoopStats()
	if !ok || stats.TurnsProcessed < 4 || stats.ExtraInferenceCalls != 0 {
		t.Fatalf("expected >=4 exec turns processed with 0 extra LLM calls, got %+v", stats)
	}
	if err := mgr.TurnLoopEvidence().AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews(exec): %v", err)
	}
}

func TestTurnLoopIntegration_DefaultOffDuplicateDriverAndStaleRebase(t *testing.T) {
	t.Run("default_off_no_activation_and_ui_zero_state", func(t *testing.T) {
		mgr, _, _ := newTurnLoopTestManager(t, 16)
		if mgr.TurnLoop() != nil || mgr.TurnLoopService() != nil || mgr.TurnLoopEvidence() != nil {
			t.Fatal("expected native turn-loop to remain unactivated by default")
		}
		if mgr.TurnLoopRevision() != 0 {
			t.Fatalf("expected TurnLoopRevision==0 when disabled, got %d", mgr.TurnLoopRevision())
		}
		if _, ok := mgr.TurnLoopOverview(0, 10); ok {
			t.Fatal("expected TurnLoopOverview ok=false when disabled")
		}
		if _, _, _, ok := mgr.TurnLoopCards(0, 10); ok {
			t.Fatal("expected TurnLoopCards ok=false when disabled")
		}
		if _, ok := mgr.TurnLoopDecisionDetail("missing"); ok {
			t.Fatal("expected TurnLoopDecisionDetail ok=false when disabled")
		}
		if _, _, _, ok := mgr.TurnLoopTimeline(0, 10); ok {
			t.Fatal("expected TurnLoopTimeline ok=false when disabled")
		}
		if _, ok := mgr.TurnLoopMetrics(); ok {
			t.Fatal("expected TurnLoopMetrics ok=false when disabled")
		}
		if _, ok := mgr.TurnLoopMissedParallelism(); ok {
			t.Fatal("expected TurnLoopMissedParallelism ok=false when disabled")
		}
		if _, ok := mgr.TurnLoopStats(); ok {
			t.Fatal("expected TurnLoopStats ok=false when disabled")
		}
		if matrix := mgr.TurnLoopCoverageMatrix(); len(matrix) != 7 {
			t.Fatalf("expected 7 baseline coverage entries when disabled, got %d", len(matrix))
		}

		// Standard Manager lifecycle must operate normally without activating turn-loop.
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "default-off", false)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "off-1", Purpose: "Task with turnloop disabled"},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		if mgr.TurnLoop() != nil || mgr.TurnLoopRevision() != 0 {
			t.Fatal("expected Manager lifecycle hooks to be no-ops while turn-loop is disabled")
		}
	})

	t.Run("fake_driver_ignored_noise_and_duplicate_suppression", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 9, 10, 0, 0, time.UTC), "boot-drv-dup")
		dbPath := filepath.Join(dir, "tl-drv.sqlite")
		ledgerPath := filepath.Join(dir, "tl-drv-actions.sqlite")

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			ActionLedgerPath: ledgerPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "drv-dup", false)
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "drv-task-1", Purpose: "Driver normalization task",
		}); err != nil {
			t.Fatalf("CreateTask: %v", err)
		}

		sid := cogito.StreamIdentity{
			Runtime:    contract.RuntimeCodex,
			Source:     contract.SourceDriver,
			Mode:       cogito.ModeDriver,
			SwarmID:    snap.SwarmID,
			MemberName: RoleCoordinator,
			MemberRole: contract.RoleCoordinator,
		}
		// 1. Token delta noise is ignored cleanly without advancing revisions, turns, or spawning workers.
		revBeforeDelta := mgr.TurnLoopRevision()
		noiseNorm, _, noiseErr := ctrl.ObserveDriverEvent(ctx, sid, cogito.CodexRawEvent{
			Method: "item/agentMessage/delta",
			RawMetadata: cogito.RawMetadata{
				RawPrompt: "streaming delta should never emit or leak",
			},
		})
		if noiseErr != nil || noiseNorm.Emitted || !noiseNorm.Ignored {
			t.Fatalf("expected ignored delta with nil err, got norm=%+v err=%v", noiseNorm, noiseErr)
		}
		if gotRev := mgr.TurnLoopRevision(); gotRev != revBeforeDelta {
			t.Fatalf("expected TurnLoopRevision unchanged across ignored delta (%d), got %d", revBeforeDelta, gotRev)
		}
		if st, ok := mgr.TurnLoopStats(); !ok || st.TurnsProcessed != 0 || st.NonTurnTriggers != 0 {
			t.Fatalf("expected 0 processed turns/triggers after ignored delta, got ok=%v stats=%+v", ok, st)
		}

		// 2. Real normalized Codex driver turn commits and expands once.
		turnRaw := cogito.CodexRawEvent{
			Method: "turn/completed",
			RawMetadata: cogito.RawMetadata{
				NativeEventID: "codex-native-dup-1",
				LogicalTurnID: "lt-codex-dup-1",
				Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
			},
		}
		n1, cyc1, err := ctrl.ObserveDriverEvent(ctx, sid, turnRaw)
		if err != nil || !n1.Emitted || cyc1.Duplicate {
			t.Fatalf("first ObserveDriverEvent failed: n=%+v cyc=%+v err=%v", n1, cyc1, err)
		}
		after1, _ := mgr.GetSwarm(snap.SwarmID)
		if len(after1.Members)-1 != 1 {
			t.Fatalf("expected 1 worker after first driver turn, got %d", len(after1.Members)-1)
		}

		// 3. Replay identical NativeEventID across controller restart -> strictly suppressed as Duplicate!
		if err := mgr.DisableTurnLoop(); err != nil {
			t.Fatalf("DisableTurnLoop: %v", err)
		}
		ctrl2, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			ActionLedgerPath: ledgerPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("reopen EnableTurnLoop: %v", err)
		}
		n2, cyc2, err := ctrl2.ObserveDriverEvent(ctx, sid, turnRaw)
		if err != nil || !n2.Emitted || !cyc2.Duplicate {
			t.Fatalf("expected Duplicate=true on replayed NativeEventID across restart, got n=%+v cyc=%+v err=%v", n2, cyc2, err)
		}
		after2, _ := mgr.GetSwarm(snap.SwarmID)
		if len(after2.Members)-1 != 1 {
			t.Fatalf("expected 0 duplicate workers on replayed driver event, got %d", len(after2.Members)-1)
		}
		if stats, ok := mgr.TurnLoopStats(); !ok || stats.DuplicatesSuppressed == 0 || stats.ExtraInferenceCalls != 0 {
			t.Fatalf("expected DuplicatesSuppressed>=1 and ExtraInferenceCalls==0, got ok=%v stats=%+v", ok, stats)
		}
	})

	t.Run("stale_revision_concurrent_claim_triggers_safe_rebase", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 9, 20, 0, 0, time.UTC), "boot-stale-rebase")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "stale-rebase", false)

		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "stale-a", Purpose: "Task A"},
			{Name: "stale-b", Purpose: "Task B"},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		idleW, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-idle",
			Role: RoleWorker, StartParked: true, Brief: "Idle reusable worker",
		})
		if err != nil {
			t.Fatalf("SpawnMember(w-idle): %v", err)
		}

		// After the first decision commits (which planned for 2 unclaimed tasks) and
		// strictly before its outbox dispatches, concurrently claim stale-a on live
		// Manager -> live revisions drift -> i_loop detects ApplyStale and rebases cleanly!
		var injected atomic.Bool
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-stale-rebase.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			Faults: &TurnLoopFaultHooks{
				Runtime: &turnloopruntime.FaultHooks{
					AfterDecisionCommit: func(_ context.Context, rec turnloopruntime.CommittedDecision) error {
						if rec.RebaseCount == 0 && injected.CompareAndSwap(false, true) {
							if _, cErr := mgr.ClaimTask(ClaimTaskRequest{
								SwarmID: snap.SwarmID, CallerConvID: coordConv,
								TaskName: "stale-a", Assignee: idleW.Name,
							}); cErr != nil {
								return fmt.Errorf("concurrent ClaimTask: %w", cErr)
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

		cyc, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
			EventID:       "ev-stale-rebase-1",
			Source:        contract.SourceDriver,
			Runtime:       contract.RuntimeCodex,
			SwarmID:       snap.SwarmID,
			MemberName:    RoleCoordinator,
			MemberRole:    contract.RoleCoordinator,
			LogicalTurnID: "lt-stale-rebase-1",
			Phase:         contract.PhasePostTurn,
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		})
		if err != nil {
			t.Fatalf("ObserveLogicalTurn(stale rebase): %v", err)
		}
		if !cyc.StaleDetected || cyc.RebaseCount < 1 {
			t.Fatalf("expected StaleDetected=true and RebaseCount>=1 after concurrent ClaimTask, got %+v", cyc)
		}
		after, _ := mgr.GetSwarm(snap.SwarmID)
		if after.Tasks["stale-a"].Status != TaskStatusActive || after.Tasks["stale-a"].Assignee != idleW.Name {
			t.Fatalf("expected stale-a to stay claimed by %s, got %+v", idleW.Name, after.Tasks["stale-a"])
		}
		if after.Tasks["stale-b"].Status != TaskStatusActive || after.Tasks["stale-b"].Assignee == "" || after.Tasks["stale-b"].Assignee == idleW.Name {
			t.Fatalf("expected stale-b to be claimed by 1 rebased worker, got %+v", after.Tasks["stale-b"])
		}
		if nonCoord := len(after.Members) - 1; nonCoord != 2 {
			t.Fatalf("expected exactly 2 workers (1 pre-claimed + 1 rebased) with zero overspawn, got %d", nonCoord)
		}
		if stats, ok := mgr.TurnLoopStats(); !ok || stats.StaleRebases == 0 || stats.ExtraInferenceCalls != 0 {
			t.Fatalf("expected StaleRebases>=1 and ExtraInferenceCalls==0, got ok=%v stats=%+v", ok, stats)
		}
	})
}

func TestTurnLoopIntegration_AdaptiveChallengeEliminatesZeroClaimChurnAndCriticStaysAdvisory(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 1)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC), "boot-int-delib")

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:            filepath.Join(dir, "tl-int-delib.sqlite"),
		Clock:             clk,
		HostRuntime:       contract.RuntimeCodex,
		DriverHooksWired:  true,
		MaxMemberSlots:    1,
		ChallengeDeadline: 250 * time.Millisecond,
		DisableAutoHooks:  true,
		DisableCoalescing: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	coordConv := "conv-int-delib-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Adaptive Deliberation Integration",
		GoalPurpose:       "Verify Pass 2 eligibility challenge stops zero-claim wake churn and Evidence Critic stays advisory",
		CoordinatorConvID: coordConv,
		AutoDispatch:      boolPtr(false),
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-int", Role: RoleVerifier, StartParked: true, Brief: "verifier",
	}); err != nil {
		t.Fatalf("SpawnMember(ver-int): %v", err)
	}
	// Spawn 1 parked worker bound to prefix "other_" while ready task is "backend_1"
	// with MaxMemberSlots=1 (so expansion is capped and only wake would be proposed).
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-other", Role: RoleWorker, TaskPrefix: "other_", StartParked: true, Brief: "other worker",
	}); err != nil {
		t.Fatalf("SpawnMember(w-other): %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{{
		Name:               "backend_1",
		Purpose:            "Implement backend feature",
		AcceptanceCriteria: "1) go test -race -count=1 ./internal/swarm PASS.",
		ReadOnly:           true,
	}}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	// Turn 1: Pass 1 proposes wake -> execWakeOrAssign tries w-other, gets ZeroClaimNoOp
	// (no workforceRev bump), and records the outcome in FrontierIndex.
	// Turn 2 (unchanged state): Layer 1 (damping_guard + no workforceRev bump) suppresses
	// redundant wake in Pass 1 with 0 actions and 0 extra zero-claim executions.
	// Turns 3..5: Simulate unrelated WorkforceRev changes (e.g. another peer parking)
	// while backend_1 stays ready at the same (planHead, gen=1). Layer 2 (Pass 2
	// challenge_prior_zero_claim via TurnLoopController.ProbeWakeEligibility) fires and
	// suppresses redundant wakes cleanly!
	zeroNoOpExecs := 0
	dampenedUnchanged := 0
	challengeSuppressed := 0
	var wfRevAfterTurn1 uint64
	for i := 1; i <= 5; i++ {
		if i >= 3 {
			// Organic unrelated WorkforceRev bump (another parked verifier joins) while
			// backend_1 stays untouched at the same planHead and generation=1.
			if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
				SwarmID: snap.SwarmID, CallerConvID: coordConv,
				Name: fmt.Sprintf("ver-peer-%d", i), Role: RoleVerifier, StartParked: true, Brief: "peer verifier",
			}); err != nil {
				t.Fatalf("SpawnMember(ver-peer-%d): %v", i, err)
			}
			ctrl.bumpWorkforceRev(snap.SwarmID)
		}
		clk.Advance(time.Second)
		cyc, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
			EventID:       fmt.Sprintf("ev-int-delib-%d", i),
			Source:        contract.SourceDriver,
			Runtime:       contract.RuntimeCodex,
			SwarmID:       snap.SwarmID,
			MemberName:    RoleCoordinator,
			MemberRole:    contract.RoleCoordinator,
			LogicalTurnID: fmt.Sprintf("lt-int-delib-%d", i),
			Phase:         contract.PhasePostTurn,
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		})
		if err != nil {
			t.Fatalf("ObserveLogicalTurn(%d): %v", i, err)
		}
		for _, ar := range cyc.ActionResults {
			if ar.IsZeroClaimNoOp() {
				zeroNoOpExecs++
			}
		}
		switch {
		case i == 1:
			ctrl.mu.Lock()
			wfRevAfterTurn1 = ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
			ctrl.mu.Unlock()
		case i == 2:
			ctrl.mu.Lock()
			wfRevAfterTurn2 := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
			ctrl.mu.Unlock()
			if wfRevAfterTurn2 != wfRevAfterTurn1 {
				t.Fatalf("workforceRev churned from %d to %d despite zero claims", wfRevAfterTurn1, wfRevAfterTurn2)
			}
			if len(cyc.Batch.Actions) == 0 {
				dampenedUnchanged++
			}
		default:
			if cyc.Batch.Deliberation != nil && cyc.Batch.Deliberation.Depth == 2 &&
				cyc.Batch.Deliberation.ChallengeChanged && len(cyc.Batch.Actions) == 0 {
				challengeSuppressed++
			}
		}
	}
	if zeroNoOpExecs != 1 {
		t.Fatalf("expected exactly 1 initial zero-claim no-op followed by suppression, got %d zero-claim executions", zeroNoOpExecs)
	}
	if dampenedUnchanged != 1 {
		t.Fatalf("expected Turn 2 unchanged state to be dampened with 0 actions, got %d", dampenedUnchanged)
	}
	if challengeSuppressed != 3 {
		t.Fatalf("expected Turns 3..5 to suppress redundant wakes via Pass 2 challenge, got %d/3", challengeSuppressed)
	}
	stats, ok := mgr.TurnLoopStats()
	if !ok || stats.DeliberationPasses != 8 || stats.StaleRebases != 0 || stats.ExtraInferenceCalls != 0 {
		t.Fatalf("expected DeliberationPasses=8 (1+1+3*2) strictly separate from StaleRebases=0, got ok=%v stats=%+v", ok, stats)
	}
	if st, ok := ctrl.Evidence().StarterMemoriaStatus(); !ok || st.AdvisoryMode == "" {
		t.Fatalf("expected Evidence store to hold redacted StarterMemoriaStatus, got ok=%v st=%+v", ok, st)
	}

	// Verify Evidence Critic hook on work report remains strictly advisory (never accepts
	// task or bypasses independent witness review).
	backendWorker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		Name: "w-backend", Role: RoleWorker, TaskPrefix: "backend_", StartParked: true, Brief: "backend worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-backend): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: backendWorker.ConversationID, TaskName: "backend_1",
	}); err != nil {
		t.Fatalf("ClaimTask(backend_1): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: backendWorker.ConversationID,
		TaskName:     "backend_1",
		Content:      "Done. Everything looks fine.",
		Summary:      "Implemented backend feature",
	}); err != nil {
		t.Fatalf("ReportWork(backend_1): %v", err)
	}
	afterReport, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok || afterReport.Tasks["backend_1"].Status != TaskStatusReported {
		t.Fatalf("expected backend_1 to remain reported awaiting independent witness, got %+v", afterReport.Tasks["backend_1"])
	}
	adv, err := mgr.EvaluateEvidenceCriticAdvisory(ctx, PreSubmissionAdvisoryRequest{
		SwarmID:      snap.SwarmID,
		TaskName:     "backend_1",
		ArtifactBody: "Done. Everything looks fine.",
		Summary:      "Implemented backend feature",
	})
	if err != nil {
		t.Fatalf("EvaluateEvidenceCriticAdvisory: %v", err)
	}
	if adv.Verdict != critic.VerdictRequestCheck || adv.CanAcceptTask || adv.CanReplaceWitness || adv.UsedLLM || adv.MissingCount == 0 {
		t.Fatalf("expected advisory request_check Evidence Critic flag on weak report (no LLM/accept/witness bypass), got %+v", adv)
	}
}
