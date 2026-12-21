package swarm

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestTurnLoopDriverIngestion_MultiSwarmFanoutAndCrossRestartDedupe(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 15, 0, 0, 0, time.UTC), "boot-multi-fanout")
	dbPath := filepath.Join(dir, "tl-fanout.sqlite")
	ledgerPath := filepath.Join(dir, "tl-fanout-actions.sqlite")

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

	// Enroll the SAME convID into two distinct active swarms:
	// - swarmA (depth 0, as active leased worker)
	// - swarmB (depth 1, sprouted child swarm where that worker's convID is coordinator)
	ad := false
	wsDir := t.TempDir()
	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "multi-swarm-a",
		GoalPurpose:       "Root swarm A",
		CoordinatorConvID: "conv-root-coord-multi",
		AutoDispatch:      &ad,
		WorkspaceURIs:     []string{wsDir},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-root-coord-multi", Name: "parent-task", Purpose: "Parent task for child sprout",
	}); err != nil {
		t.Fatalf("CreateTask parent-task: %v", err)
	}
	spawnedA, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-root-coord-multi", Name: "lead", Tasks: []string{"parent-task"}, Role: RoleWorker, Brief: "Parent worker",
	})
	if err != nil || len(spawnedA) != 1 {
		t.Fatalf("SpawnMemberBatch parent worker: %v", err)
	}
	sharedConv := spawnedA[0].ConversationID
	snapB, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "multi-swarm-b",
		GoalPurpose:       "Child swarm B sharing worker convID",
		CoordinatorConvID: sharedConv,
		ParentSwarmID:     snapA.SwarmID,
		ParentTaskName:    "parent-task",
		AutoDispatch:      &ad,
		WorkspaceURIs:     []string{wsDir},
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}

	// 1. Driver event fanout across both swarms must NOT collide on global (Source, EventID).
	drvEv := harness.DriverTurnEvent{
		Host:           harness.HostCodex,
		ConversationID: sharedConv,
		TurnID:         "turn-multi-1",
		Kind:           harness.TurnEventTurnCompleted,
		TurnStatus:     "completed",
		ObservedAtUTC:  clk.NowUTC(),
	}
	out1, err := mgr.ObserveHarnessTurnEventSync(ctx, drvEv)
	if err != nil {
		t.Fatalf("ObserveHarnessTurnEventSync first: %v", err)
	}
	if len(out1) != 2 {
		t.Fatalf("expected 2 swarm outcomes for shared convID, got %d: %+v", len(out1), out1)
	}
	// Ascending (Depth, SwarmID) order: parent snapA (depth 0) before child snapB (depth 1).
	if out1[0].SwarmID != snapA.SwarmID || out1[1].SwarmID != snapB.SwarmID {
		t.Fatalf("expected ascending depth order [%s, %s], got [%s, %s]", snapA.SwarmID, snapB.SwarmID, out1[0].SwarmID, out1[1].SwarmID)
	}
	if out1[0].Normalized.Event.EventID == out1[1].Normalized.Event.EventID {
		t.Fatalf("global (Source, EventID) collision across swarms sharing convID: both got %q", out1[0].Normalized.Event.EventID)
	}
	if out1[0].Cycle.Duplicate || out1[1].Cycle.Duplicate {
		t.Fatalf("expected neither swarm duplicate on first delivery, got %+v", out1)
	}
	if out1[0].Normalized.Event.SwarmID != snapA.SwarmID || out1[1].Normalized.Event.SwarmID != snapB.SwarmID {
		t.Fatalf("expected isolated per-swarm TurnEvents, got %q and %q", out1[0].Normalized.Event.SwarmID, out1[1].Normalized.Event.SwarmID)
	}

	// 2. Interactive hook fanout on the same shared convID must also stay swarm-isolated and honest MissingHook=true.
	hookEv := HookTurnEvent{
		Host:           harness.HostCodex,
		ConversationID: sharedConv,
		Event:          "Stop",
		EventSeq:       "step-9",
		LogicalTurnID:  "turn-multi-1",
		ObservedAtUTC:  clk.NowUTC(),
	}
	hookOut1, err := mgr.ObserveInteractiveHookEvent(ctx, hookEv)
	if err != nil || len(hookOut1) != 2 {
		t.Fatalf("ObserveInteractiveHookEvent first: len=%d err=%v", len(hookOut1), err)
	}
	if hookOut1[0].Normalized.Event.EventID == hookOut1[1].Normalized.Event.EventID {
		t.Fatalf("hook EventID collided across swarms: %q", hookOut1[0].Normalized.Event.EventID)
	}
	for i, o := range hookOut1 {
		if !o.Normalized.Event.MissingHook || o.Normalized.Event.Source != contract.SourceHook {
			t.Fatalf("hook outcome %d must record SourceHook + MissingHook=true, got %+v", i, o.Normalized.Event)
		}
		if o.Normalized.Event.MonotonicSeq != 2 {
			t.Fatalf("hook outcome %d expected contiguous MonotonicSeq=2 after driver seq=1, got %d", i, o.Normalized.Event.MonotonicSeq)
		}
	}

	// 3. Replay BOTH the driver event and the hook event across a full controller restart.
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
	_ = ctrl

	outReplay, err := mgr.ObserveHarnessTurnEventSync(ctx, drvEv)
	if err != nil || len(outReplay) != 2 {
		t.Fatalf("replayed ObserveHarnessTurnEventSync: len=%d err=%v", len(outReplay), err)
	}
	for i, o := range outReplay {
		if !o.Cycle.Duplicate || o.Normalized.Event.MonotonicSeq != 1 {
			t.Fatalf("expected swarm %d driver replay Duplicate=true seq=1, got dup=%v seq=%d", i, o.Cycle.Duplicate, o.Normalized.Event.MonotonicSeq)
		}
	}
	hookReplay, err := mgr.ObserveInteractiveHookEvent(ctx, hookEv)
	if err != nil || len(hookReplay) != 2 {
		t.Fatalf("replayed ObserveInteractiveHookEvent: len=%d err=%v", len(hookReplay), err)
	}
	for i, o := range hookReplay {
		if !o.Cycle.Duplicate || o.Normalized.Event.MonotonicSeq != 2 {
			t.Fatalf("expected swarm %d hook replay Duplicate=true seq=2, got dup=%v seq=%d", i, o.Cycle.Duplicate, o.Normalized.Event.MonotonicSeq)
		}
	}

	// 4. Pre-enrollment fallback using StartCascade tags before convID is in byConv.
	preEnrollOut, err := mgr.ObserveHarnessTurnEventSync(ctx, harness.DriverTurnEvent{
		Host:           harness.HostCodex,
		ConversationID: "conv-not-yet-enrolled",
		SwarmID:        snapA.SwarmID,
		MemberName:     "pre-worker-1",
		TurnID:         "init-0",
		Kind:           harness.TurnEventThreadStarted,
	})
	if err != nil || len(preEnrollOut) != 1 || !preEnrollOut[0].Normalized.Emitted || preEnrollOut[0].Normalized.Event.Phase != contract.PhaseStartup {
		t.Fatalf("expected pre-enrollment tag fallback to emit PhaseStartup, got out=%+v err=%v", preEnrollOut, err)
	}

	if st := ctrl2.Service().Stats(); st.Observer.GapsDetected != 0 || st.ExtraInferenceCalls != 0 {
		t.Fatalf("expected 0 gaps and 0 extra inference calls, got %+v", st)
	}
}

func TestTurnLoopDriverIngestion_SharedHookNativeMCPInterleavedSingleSequence(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 15, 10, 0, 0, time.UTC), "boot-interleave")

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-interleave.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeClaude,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "interleave", false)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t-interleave", Purpose: "Interleaved sequence test",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	spawned, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w", Tasks: []string{"t-interleave"}, Role: RoleWorker, Brief: "Worker",
	})
	if err != nil || len(spawned) != 1 {
		t.Fatalf("SpawnMemberBatch: %+v err=%v", spawned, err)
	}
	w := spawned[0]

	// Step 1: Driver pre_turn (seq=1)
	o1, err := mgr.ObserveHarnessTurnEventSync(ctx, harness.DriverTurnEvent{
		Host: harness.HostClaude, ConversationID: w.ConversationID, TurnID: "gen-1", Kind: harness.TurnEventTurnStart,
	})
	if err != nil || len(o1) != 1 || o1[0].Normalized.Event.MonotonicSeq != 1 {
		t.Fatalf("step 1 driver pre_turn: out=%+v err=%v", o1, err)
	}

	// Step 2: Interactive hook event on same member stream (seq=2), then duplicate hook retry (still seq=2, Duplicate=true)
	hookReq := HookTurnEvent{
		Host: harness.HostClaude, ConversationID: w.ConversationID, Event: "PostToolUseFailure", EventSeq: "toolu_01", LogicalTurnID: "gen-1", ErrorClass: "tool failed",
	}
	o2, err := mgr.ObserveInteractiveHookEvent(ctx, hookReq)
	if err != nil || len(o2) != 1 || o2[0].Normalized.Event.MonotonicSeq != 2 || o2[0].Normalized.Event.Phase != contract.PhaseFailed {
		t.Fatalf("step 2 hook failure: out=%+v err=%v", o2, err)
	}
	o2Dup, err := mgr.ObserveInteractiveHookEvent(ctx, hookReq)
	if err != nil || len(o2Dup) != 1 || !o2Dup[0].Cycle.Duplicate || o2Dup[0].Normalized.Event.MonotonicSeq != 2 {
		t.Fatalf("step 2b duplicate hook retry: out=%+v err=%v", o2Dup, err)
	}

	// Step 3: Manager MCP logical turn on the EXACT SAME member TurnStreamKey (seq=3)
	cyc3, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
		EventID:        "mgr-report-interleave-1",
		Source:         contract.SourceDriver,
		Runtime:        contract.RuntimeClaude,
		SwarmID:        snap.SwarmID,
		MemberName:     w.Name,
		MemberRole:     contract.RoleWorker,
		LogicalTurnID:  "gen-1",
		Phase:          contract.PhasePostTurn,
		TaskName:       "t-interleave",
		TaskGeneration: 1,
		Progress:       contract.ProgressDelta{VerifiedCheckpoints: 1},
	})
	if err != nil || cyc3.Duplicate {
		t.Fatalf("step 3 ObserveLogicalTurn: cyc=%+v err=%v", cyc3, err)
	}

	// Step 4: Native driver cancel (seq=4), then duplicate native cancel from pumpTurnStream racing CancelCascadeInvocation (still seq=4, Duplicate=true)
	cancelEv := harness.DriverTurnEvent{
		Host: harness.HostClaude, ConversationID: w.ConversationID, TurnID: "gen-1", Kind: harness.TurnEventCanceled,
	}
	o4, err := mgr.ObserveHarnessTurnEventSync(ctx, cancelEv)
	if err != nil || len(o4) != 1 || o4[0].Normalized.Event.MonotonicSeq != 4 {
		t.Fatalf("step 4 driver cancel expected seq=4 (after MCP seq=3): out=%+v err=%v", o4, err)
	}
	o4Dup, err := mgr.ObserveHarnessTurnEventSync(ctx, cancelEv)
	if err != nil || len(o4Dup) != 1 || !o4Dup[0].Cycle.Duplicate || o4Dup[0].Normalized.Event.MonotonicSeq != 4 {
		t.Fatalf("step 4b duplicate native cancel retry: out=%+v err=%v", o4Dup, err)
	}

	// Verify ExecNativeEventID determinism as well.
	if got := ExecNativeEventID(snap.SwarmID, "exec-1", "wake-9", "turn_result"); got != "exec:"+snap.SwarmID+":exec-1:wake-9:turn_result" {
		t.Fatalf("unexpected ExecNativeEventID: %q", got)
	}

	if st := ctrl.Service().Stats(); st.Observer.GapsDetected != 0 || st.DuplicatesSuppressed < 2 || st.ExtraInferenceCalls != 0 {
		t.Fatalf("expected 0 gaps, >=2 duplicates suppressed, 0 extra inference calls, got %+v", st)
	}
}

func TestTurnLoopDriverIngestion_VisibilityBoundaryInterruptionsAndRecovery(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 15, 20, 0, 0, time.UTC), "boot-vis-int")
	dbPath := filepath.Join(dir, "tl-vis.sqlite")
	ledgerPath := filepath.Join(dir, "tl-vis-actions.sqlite")

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "vis-boundary", false)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "vis-task-1", Purpose: "Visibility boundary task",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}

	// Side A: Interruption BEFORE turn_observations becomes visible (unknown swarm ReadSwarmState failure).
	// Invariant: in-memory adapter sequence/checkpoint rolls back cleanly; next valid event on the stream has no gap.
	visCfg := func(inc string, faults *TurnLoopFaultHooks) TurnLoopConfig {
		return TurnLoopConfig{
			DBPath:             dbPath,
			ActionLedgerPath:   ledgerPath,
			SessionIncarnation: inc,
			Clock:              clk,
			HostRuntime:        contract.RuntimeCodex,
			DriverHooksWired:   true,
			DisableAutoHooks:   true,
			Faults:             faults,
		}
	}
	const visIncarnation = "inc-vis-boundary"
	ctrl, err := mgr.EnableTurnLoop(ctx, visCfg(visIncarnation, nil))
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	badStreamID := cogito.StreamIdentity{
		Runtime: contract.RuntimeCodex, Source: contract.SourceDriver, Mode: cogito.ModeDriver,
		SwarmID: "swm-nonexistent", MemberName: "w-ghost", MemberRole: contract.RoleWorker,
	}
	if _, _, preErr := mgr.ObserveDriverEvent(ctx, badStreamID, cogito.CodexRawEvent{
		Method: "turn/started", RawMetadata: cogito.RawMetadata{NativeEventID: "pre-vis-1", LogicalTurnID: "t-pre"},
	}); preErr == nil {
		t.Fatal("expected pre-visibility error for unknown swarm")
	}
	// Verify in-memory adapter rolled back to LastSeq==0 because turn_observations was never written.
	adapter, _ := ctrl.adapterForStream(cogito.StreamIdentity{
		Runtime: contract.RuntimeCodex, SessionIncarnation: ctrl.incID, SwarmID: "swm-nonexistent", MemberName: "w-ghost",
	})
	if adapter.LastSeq() != 0 {
		t.Fatalf("expected adapter LastSeq rolled back to 0 on pre-visibility failure, got %d", adapter.LastSeq())
	}

	// Side B: Interruption AFTER turn_observations commits and BEFORE decision commits (BeforeDecisionCommit fault).
	faultBeforeDecision := errors.New("injected crash after turn_observations before decision commit")
	var firedBeforeDecision atomic.Bool
	if err := mgr.DisableTurnLoop(); err != nil {
		t.Fatalf("DisableTurnLoop(B): %v", err)
	}
	_, err = mgr.EnableTurnLoop(ctx, visCfg(visIncarnation, &TurnLoopFaultHooks{
		Runtime: &turnloopruntime.FaultHooks{
			BeforeDecisionCommit: func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) error {
				if firedBeforeDecision.CompareAndSwap(false, true) {
					return faultBeforeDecision
				}
				return nil
			},
		},
	}))
	if err != nil {
		t.Fatalf("EnableTurnLoop(Side B): %v", err)
	}

	evB := harness.DriverTurnEvent{
		Host: harness.HostCodex, ConversationID: coordConv, TurnID: "turn-side-b", Kind: harness.TurnEventTurnCompleted, TurnStatus: "completed",
	}
	if _, fErr := mgr.ObserveHarnessTurnEventSync(ctx, evB); !errors.Is(fErr, turnloopruntime.ErrInterruptedPreVisible) || !strings.Contains(fErr.Error(), faultBeforeDecision.Error()) {
		t.Fatalf("expected BeforeDecisionCommit fault, got %v", fErr)
	}
	// Restart without fault and replay exact evB -> must reuse committed seq=1, commit ONE decision, 0 gaps.
	if err := mgr.DisableTurnLoop(); err != nil {
		t.Fatalf("DisableTurnLoop(B2): %v", err)
	}
	ctrlB, err := mgr.EnableTurnLoop(ctx, visCfg(visIncarnation, nil))
	if err != nil {
		t.Fatalf("EnableTurnLoop(Side B recovery): %v", err)
	}
	outB, err := mgr.ObserveHarnessTurnEventSync(ctx, evB)
	if err != nil || len(outB) != 1 || outB[0].Normalized.Event.MonotonicSeq != 1 || outB[0].Cycle.Batch.DecisionID == "" {
		t.Fatalf("Side B recovery failed: out=%+v err=%v", outB, err)
	}
	if st := ctrlB.Service().Stats(); st.Observer.GapsDetected != 0 {
		t.Fatalf("Side B recovery produced sequence gap: %+v", st)
	}

	// Side C: Interruption AFTER decision commits and BEFORE actuation dispatch (AfterDecisionCommit).
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "vis-task-2", Purpose: "Side C task",
	}); err != nil {
		t.Fatalf("CreateTask(vis-task-2): %v", err)
	}
	faultAfterDecision := errors.New("injected crash after decision commit before dispatch")
	var firedAfterDecision atomic.Bool
	if err := mgr.DisableTurnLoop(); err != nil {
		t.Fatalf("DisableTurnLoop(C): %v", err)
	}
	_, err = mgr.EnableTurnLoop(ctx, visCfg(visIncarnation, &TurnLoopFaultHooks{
		Runtime: &turnloopruntime.FaultHooks{
			AfterDecisionCommit: func(context.Context, turnloopruntime.CommittedDecision) error {
				if firedAfterDecision.CompareAndSwap(false, true) {
					return faultAfterDecision
				}
				return nil
			},
		},
	}))
	if err != nil {
		t.Fatalf("EnableTurnLoop(Side C): %v", err)
	}
	evC := harness.DriverTurnEvent{
		Host: harness.HostCodex, ConversationID: coordConv, TurnID: "turn-side-c", Kind: harness.TurnEventTurnCompleted, TurnStatus: "completed",
	}
	if _, fErr := mgr.ObserveHarnessTurnEventSync(ctx, evC); !errors.Is(fErr, turnloopruntime.ErrInterruptedPostVisible) || !strings.Contains(fErr.Error(), faultAfterDecision.Error()) {
		t.Fatalf("expected AfterDecisionCommitBeforeDispatch fault, got %v", fErr)
	}
	// Restart without fault (RecoverAll settles pending outbox) + replay evC -> Duplicate=true, exact 2 non-coord workers total, 0 gaps.
	if err := mgr.DisableTurnLoop(); err != nil {
		t.Fatalf("DisableTurnLoop(C2): %v", err)
	}
	ctrlC, err := mgr.EnableTurnLoop(ctx, visCfg(visIncarnation, nil))
	if err != nil {
		t.Fatalf("EnableTurnLoop(Side C recovery): %v", err)
	}
	outC, err := mgr.ObserveHarnessTurnEventSync(ctx, evC)
	if err != nil || len(outC) != 1 || !outC[0].Cycle.Duplicate || outC[0].Normalized.Event.MonotonicSeq != 2 {
		t.Fatalf("Side C recovery replay expected Duplicate=true seq=2, got out=%+v err=%v", outC, err)
	}
	// Also verify cross-incarnation boot restart still deduplicates evC cleanly without sequence gaps.
	if err := mgr.DisableTurnLoop(); err != nil {
		t.Fatalf("DisableTurnLoop(C3): %v", err)
	}
	ctrlD, err := mgr.EnableTurnLoop(ctx, visCfg("inc-vis-boundary-boot-2", nil))
	if err != nil {
		t.Fatalf("EnableTurnLoop(Side C new incarnation): %v", err)
	}
	outD, err := mgr.ObserveHarnessTurnEventSync(ctx, evC)
	if err != nil || len(outD) != 1 || !outD[0].Cycle.Duplicate || outD[0].Normalized.Event.MonotonicSeq != 2 {
		t.Fatalf("cross-incarnation replay expected Duplicate=true seq=2, got out=%+v err=%v", outD, err)
	}
	afterSwarm, _ := mgr.GetSwarm(snap.SwarmID)
	if nonCoord := len(afterSwarm.Members) - 1; nonCoord != 2 {
		t.Fatalf("expected exactly 2 workers after Side B + Side C recovery (0 duplicate spawns), got %d", nonCoord)
	}
	if st := ctrlD.Service().Stats(); st.Observer.GapsDetected != 0 || st.ExtraInferenceCalls != 0 {
		t.Fatalf("Side C recovery unexpected stats: %+v", st)
	}
	_ = ctrlC
}

func TestTurnLoopDriverIngestion_TaskReassignmentAndLiveGenerationRefresh(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 15, 30, 0, 0, time.UTC), "boot-reassign")

	_, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-reassign.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeOpenCode,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "reassign-gen", false)
	spawnedVer, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver", N: 1, Role: RoleVerifier, StartParked: true, Brief: "Verifier",
	})
	if err != nil || len(spawnedVer) != 1 {
		t.Fatalf("SpawnMemberBatch(ver): %v", err)
	}
	ver := spawnedVer[0]

	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "task-one", Purpose: "First task", Witnesses: []string{ver.Name}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	spawnedW, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "worker", Tasks: []string{"task-one"}, Role: RoleWorker, Brief: "Worker",
	})
	if err != nil || len(spawnedW) != 1 {
		t.Fatalf("SpawnMemberBatch(worker): %v", err)
	}
	w := spawnedW[0]

	// 1. Worker currently holds task-one gen 1.
	o1, err := mgr.ObserveHarnessTurnEventSync(ctx, harness.DriverTurnEvent{
		Host: harness.HostOpenCode, ConversationID: w.ConversationID, TurnID: "t1", Kind: harness.TurnEventTurnStart,
	})
	if err != nil || len(o1) != 1 || o1[0].Normalized.Event.TaskName != "task-one" || o1[0].Normalized.Event.TaskGeneration != 1 {
		t.Fatalf("expected task-one@1, got %+v err=%v", o1, err)
	}

	// 2. Worker reports task-one; verifier now sees task-one@1 as pending review!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "task-one",
		Content: "deliverable v1", Summary: "v1 ready", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork(task-one): %v", err)
	}
	ov, err := mgr.ObserveHarnessTurnEventSync(ctx, harness.DriverTurnEvent{
		Host: harness.HostOpenCode, ConversationID: ver.ConversationID, TurnID: "vt1", Kind: harness.TurnEventTurnStart,
	})
	if err != nil || len(ov) != 1 || ov[0].Normalized.Event.TaskName != "task-one" || ov[0].Normalized.Event.TaskGeneration != 1 {
		t.Fatalf("expected verifier to refresh pending review task-one@1, got %+v err=%v", ov, err)
	}

	// 3. Verifier dissents -> task-one is rejected and re-leased as gen 2!
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: ver.ConversationID, TaskName: "task-one",
		Dissent: true, Assessment: "Needs rework gen 2",
	}); err != nil {
		t.Fatalf("WitnessReview(dissent): %v", err)
	}
	o2, err := mgr.ObserveHarnessTurnEventSync(ctx, harness.DriverTurnEvent{
		Host: harness.HostOpenCode, ConversationID: w.ConversationID, TurnID: "t2", Kind: harness.TurnEventTurnStart,
	})
	if err != nil || len(o2) != 1 || o2[0].Normalized.Event.TaskName != "task-one" || o2[0].Normalized.Event.TaskGeneration != 2 {
		t.Fatalf("expected refreshed task-one@2 after rework, got %+v err=%v", o2, err)
	}

	// 4. Complete/accept task-one gen 2 -> worker becomes idle (TaskName="" gen=0), then claims task-two@1!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "task-one",
		Content: "deliverable v2", Summary: "v2 fixed", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork(task-one g2): %v", err)
	}
	oIdle, err := mgr.ObserveHarnessTurnEventSync(ctx, harness.DriverTurnEvent{
		Host: harness.HostOpenCode, ConversationID: w.ConversationID, TurnID: "t3", Kind: harness.TurnEventResult,
	})
	if err != nil || len(oIdle) != 1 || oIdle[0].Normalized.Event.TaskName != "" || oIdle[0].Normalized.Event.TaskGeneration != 0 {
		t.Fatalf("expected idle cleared task metadata (\"\", 0) after report, got %+v err=%v", oIdle, err)
	}

	// Create task-two now (so TurnLoop did not auto-dispatch it to another worker earlier) and reassign w.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "task-two", Purpose: "Second task", Witnesses: []string{ver.Name},
	}); err != nil {
		t.Fatalf("CreateTask(task-two): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "task-two",
	}); err != nil {
		t.Fatalf("ClaimTask(task-two): %v", err)
	}
	oReassign, err := mgr.ObserveHarnessTurnEventSync(ctx, harness.DriverTurnEvent{
		Host: harness.HostOpenCode, ConversationID: w.ConversationID, TurnID: "t4", Kind: harness.TurnEventTurnStart,
	})
	if err != nil || len(oReassign) != 1 || oReassign[0].Normalized.Event.TaskName != "task-two" || oReassign[0].Normalized.Event.TaskGeneration != 1 {
		t.Fatalf("expected reassigned task-two@1, got %+v err=%v", oReassign, err)
	}
}

func TestTurnLoopDriverIngestion_DisabledMissingHooksActiveConvFlagAndRoleCoverage(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 15, 40, 0, 0, time.UTC), "boot-cov-meta")

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "cov-and-flag", false)

	// 1. While TurnLoop is disabled: active_convs shard has TurnLoopActive=false, and driver/hook ingress fails cleanly.
	metaBefore, found, err := activeconv.ReadConvMeta(dir, coordConv)
	if err != nil || !found {
		t.Fatalf("ReadConvMeta(before): found=%v err=%v", found, err)
	}
	if metaBefore.TurnLoopActive {
		t.Fatalf("expected TurnLoopActive=false while TurnLoop disabled, got %+v", metaBefore)
	}
	if _, _, err := mgr.ObserveDriverEvent(ctx, cogito.StreamIdentity{SwarmID: snap.SwarmID}, cogito.CodexRawEvent{Method: "turn/started"}); !errors.Is(err, ErrTurnLoopDisabled) {
		t.Fatalf("expected ErrTurnLoopDisabled on Manager.ObserveDriverEvent, got %v", err)
	}
	if _, err := mgr.ObserveHarnessTurnEventSync(ctx, harness.DriverTurnEvent{Host: harness.HostCodex, ConversationID: coordConv, TurnID: "t0", Kind: harness.TurnEventTurnStarted}); !errors.Is(err, ErrTurnLoopDisabled) {
		t.Fatalf("expected ErrTurnLoopDisabled on ObserveHarnessTurnEventSync, got %v", err)
	}
	if _, err := mgr.ObserveInteractiveHookEvent(ctx, HookTurnEvent{Host: harness.HostCodex, ConversationID: coordConv, Event: "Stop", EventSeq: "1"}); !errors.Is(err, ErrTurnLoopDisabled) {
		t.Fatalf("expected ErrTurnLoopDisabled on ObserveInteractiveHookEvent, got %v", err)
	}

	// 2. Enable TurnLoop with DriverHooksWired=true on Claude -> shard flips to TurnLoopActive=true.
	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-cov-role.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeClaude,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}
	metaEnabled, found, err := activeconv.ReadConvMeta(dir, coordConv)
	if err != nil || !found || !metaEnabled.TurnLoopActive {
		t.Fatalf("expected TurnLoopActive=true in active_convs shard after EnableTurnLoop, found=%v meta=%+v err=%v", found, metaEnabled, err)
	}

	// 3. Verify honest per-(runtime, role) coverage matrix (19 rows):
	//    - (claude, worker/verifier) = ModeDriver, CoverageGap=false
	//    - (claude, coordinator) = ModeHookInteractive, CoverageGap=true (NEVER false-green!)
	//    - (opencode, coordinator) = ModeHookInteractive, CoverageGap=false (V2 plugin wires all 4 boundaries!)
	//    - (antigravity, *) = CoverageGap=true (even if registered ModeDriver -> SupportsFailure=false)
	//    - (exec, exec) = ModeDriver, CoverageGap=false
	ctrl.RegisterDriverCoverage(contract.RuntimeAntigravity, []contract.MemberRole{contract.RoleWorker, contract.RoleVerifier}, cogito.ModeDriver)
	roleMatrix := mgr.TurnLoopRoleCoverageMatrix()
	if len(roleMatrix) != 19 {
		t.Fatalf("expected 19 (runtime, role) rows in TurnLoopRoleCoverageMatrix, got %d", len(roleMatrix))
	}
	byKey := make(map[string]RuntimeCoverageEntry, len(roleMatrix))
	for _, e := range roleMatrix {
		byKey[string(e.Runtime)+"|"+string(e.Role)] = e
	}
	if e := byKey["claude|coordinator"]; e.AdapterMode != cogito.ModeHookInteractive || !e.Status.CoverageGap {
		t.Fatalf("interactive claude coordinator must stay ModeHookInteractive + CoverageGap=true, got %+v", e)
	}
	if e := byKey["opencode|coordinator"]; e.AdapterMode != cogito.ModeHookInteractive || e.Status.CoverageGap || !cogito.IsFullTurnCovered(e.Status) {
		t.Fatalf("interactive opencode coordinator expected full ModeHookInteractive coverage, got %+v", e)
	}
	for _, role := range []string{"worker", "verifier"} {
		if e := byKey["claude|"+role]; e.AdapterMode != cogito.ModeDriver || e.Status.CoverageGap || !cogito.IsFullTurnCovered(e.Status) {
			t.Fatalf("wired claude %s expected full ModeDriver coverage, got %+v", role, e)
		}
	}
	if e := byKey["antigravity|worker"]; e.AdapterMode != cogito.ModeDriver || !e.Status.CoverageGap || e.Status.SupportsFailure {
		t.Fatalf("antigravity ModeDriver must honestly keep SupportsFailure=false + CoverageGap=true, got %+v", e)
	}
	if e := byKey["exec|exec"]; e.AdapterMode != cogito.ModeDriver || e.Status.CoverageGap {
		t.Fatalf("exec expected full ModeDriver coverage, got %+v", e)
	}
	// Canonical 7-row TurnLoopCoverageMatrix covers all 6 model runtimes + exec.
	if sumMatrix := mgr.TurnLoopCoverageMatrix(); len(sumMatrix) != 7 {
		t.Fatalf("expected 7 summary entries in TurnLoopCoverageMatrix, got %d", len(sumMatrix))
	}

	// 4. Disabled/bearer-bypassed hook states honestly set MissingHook=true + ReasonCoverageGap & scrub canary PII.
	canaryErr := "secret failure for alice@example.com at /workspace/private/token.key"
	hookOut, err := mgr.ObserveInteractiveHookEvent(ctx, HookTurnEvent{
		Host:                 harness.HostClaude,
		ConversationID:       coordConv,
		Event:                "PostToolUseFailure",
		EventSeq:             "toolu_fail_1",
		DisableAllHooks:      true,
		WorkerBearer:         true,
		PreInvocationSkipped: true,
		ErrorClass:           canaryErr,
	})
	if err != nil || len(hookOut) != 1 {
		t.Fatalf("ObserveInteractiveHookEvent(bearer bypass): out=%+v err=%v", hookOut, err)
	}
	ev := hookOut[0].Normalized.Event
	if !ev.MissingHook || ev.CoverageGapReason != contract.ReasonCoverageGap || ev.Phase != contract.PhaseFailed {
		t.Fatalf("expected MissingHook=true ReasonCoverageGap PhaseFailed, got %+v", ev)
	}
	for _, ref := range ev.EvidenceRefs {
		if strings.Contains(ref.RefID, "alice@example.com") || strings.Contains(ref.RefID, "token.key") {
			t.Fatalf("canary PII leaked into EvidenceRef: %+v", ref)
		}
	}
	if err := mgr.TurnLoopEvidence().AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews failed: %v", err)
	}

	// 5. DisableTurnLoop flips active_convs shard back to TurnLoopActive=false.
	if err := mgr.DisableTurnLoop(); err != nil {
		t.Fatalf("DisableTurnLoop: %v", err)
	}
	metaDisabled, found, err := activeconv.ReadConvMeta(dir, coordConv)
	if err != nil || !found || metaDisabled.TurnLoopActive {
		t.Fatalf("expected TurnLoopActive=false after DisableTurnLoop, found=%v meta=%+v err=%v", found, metaDisabled, err)
	}
}

func TestTurnLoopDriverIngestion_ConcurrentSameStreamRaceSafety(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 15, 50, 0, 0, time.UTC), "boot-race")

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-race.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "race-safety", false)
	spawned, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rworker", N: 1, Role: RoleWorker, StartParked: true, Brief: "Race worker",
	})
	if err != nil || len(spawned) != 1 {
		t.Fatalf("SpawnMemberBatch: %v", err)
	}
	w := spawned[0]

	// Hammer the EXACT SAME TurnStreamKey concurrently from:
	//  - async ObserveHarnessTurnEvent (driver pump goroutine)
	//  - sync ObserveHarnessTurnEventSync (driver cancel/EOF)
	//  - ObserveInteractiveHookEvent (loopback hook handler)
	//  - ObserveLogicalTurn (MCP nex_work_report / nex_wait boundary)
	//  - TriggerBetweenTurnEvent (watchdog/demand triggers)
	//  - noise deltas (must never contend or emit)
	const iters = 10
	var wg sync.WaitGroup
	errCh := make(chan error, iters*6)

	wg.Add(5)
	go func() {
		defer wg.Done()
		for i := 0; i < iters; i++ {
			mgr.ObserveHarnessTurnEvent(harness.DriverTurnEvent{
				Host: harness.HostCodex, ConversationID: w.ConversationID, TurnID: fmt.Sprintf("async-%d", i), Kind: harness.TurnEventTurnStarted,
			})
			// Interleave delta chatter.
			mgr.ObserveHarnessTurnEvent(harness.DriverTurnEvent{
				Host: harness.HostCodex, ConversationID: w.ConversationID, TurnID: fmt.Sprintf("async-%d", i), Kind: "item/agentMessage/delta", IsDelta: true,
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iters; i++ {
			if _, err := mgr.ObserveHarnessTurnEventSync(ctx, harness.DriverTurnEvent{
				Host: harness.HostCodex, ConversationID: w.ConversationID, TurnID: fmt.Sprintf("sync-%d", i), Kind: harness.TurnEventTurnCompleted, TurnStatus: "completed",
			}); err != nil {
				errCh <- fmt.Errorf("sync driver %d: %w", i, err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iters; i++ {
			if _, err := mgr.ObserveInteractiveHookEvent(ctx, HookTurnEvent{
				Host: harness.HostCodex, ConversationID: w.ConversationID, Event: "Stop", EventSeq: fmt.Sprintf("hseq-%d", i),
			}); err != nil {
				errCh <- fmt.Errorf("hook %d: %w", i, err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iters; i++ {
			if _, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
				EventID:       fmt.Sprintf("mgr-race-%d", i),
				Source:        contract.SourceDriver,
				Runtime:       contract.RuntimeCodex,
				SwarmID:       snap.SwarmID,
				MemberName:    w.Name,
				MemberRole:    contract.RoleWorker,
				LogicalTurnID: fmt.Sprintf("mcp-%d", i),
				Phase:         contract.PhasePostTurn,
				Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
			}); err != nil {
				errCh <- fmt.Errorf("logical %d: %w", i, err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iters; i++ {
			if _, err := ctrl.TriggerBetweenTurnEvent(ctx, snap.SwarmID, contract.PhaseDemandChange, "", 0, nil); err != nil {
				errCh <- fmt.Errorf("between-turn %d: %w", i, err)
			}
		}
	}()

	wg.Wait()
	if err := ctrl.FlushDriverEvents(ctx); err != nil {
		t.Fatalf("FlushDriverEvents: %v", err)
	}
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent ingestion error: %v", err)
	}

	st := ctrl.Service().Stats()
	if st.Observer.GapsDetected != 0 {
		t.Fatalf("expected 0 GapsDetected under concurrent same-stream ingestion, got %+v", st)
	}
	if st.ExtraInferenceCalls != 0 {
		t.Fatalf("expected 0 ExtraInferenceCalls, got %+v", st)
	}
	if got := ctrl.DroppedDriverEvents(); got != 0 {
		t.Fatalf("expected 0 dropped driver events, got %d", got)
	}
}
