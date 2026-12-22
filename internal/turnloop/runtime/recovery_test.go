package runtime_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

// TestVisibilityBoundary_InterruptBeforeDecisionCommit proves the pre-visibility
// invariant: an interruption strictly BEFORE the SQLite WAL visibility commit
// leaves zero decision rows, zero outbox actions, zero actuator calls, and zero
// evidence projections; retrying after restart converges cleanly to one result.
func TestVisibilityBoundary_InterruptBeforeDecisionCommit(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 0)

	h := newHarness(t)
	h.seedFromSnapshot(tc.Snapshot)
	dbPath := filepath.Join(t.TempDir(), "pre_visible.db")

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
		Faults: &runtime.FaultHooks{
			BeforeDecisionCommit: func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) error {
				return errors.New("simulated crash before SQLite WAL commit")
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}

	_, err = svc.ObserveTurnWithResult(ctx, tc.Event)
	if !errors.Is(err, runtime.ErrInterruptedPreVisible) {
		t.Fatalf("expected ErrInterruptedPreVisible, got %v", err)
	}

	// Verify ZERO visible state leaked across the decision visibility boundary.
	decs, err := svc.Outbox().LoadAllDecisions(ctx)
	if err != nil {
		t.Fatalf("LoadAllDecisions: %v", err)
	}
	if len(decs) != 0 {
		t.Fatalf("expected 0 committed decisions on pre-visibility abort, got %d", len(decs))
	}
	if h.totalExecutions() != 0 {
		t.Fatalf("expected 0 actuator executions on pre-visibility abort, got %d", h.totalExecutions())
	}
	if svc.Evidence().Overview(0, 10).LatestCard != nil {
		t.Fatalf("expected nil evidence card on pre-visibility abort")
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Restart from the same SQLite WAL DB without the fault and retry the turn.
	svc2, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("reopen OpenService: %v", err)
	}
	defer svc2.Close()

	res, err := svc2.ObserveTurnWithResult(ctx, tc.Event)
	if err != nil {
		t.Fatalf("retry ObserveTurnWithResult: %v", err)
	}
	if res.Duplicate || res.DecisionStatus != runtime.DecisionSettled || res.Batch.TargetActive != 65 {
		t.Fatalf("unexpected retry outcome: dup=%v status=%q target=%d", res.Duplicate, res.DecisionStatus, res.Batch.TargetActive)
	}
	decsAfter, err := svc2.Outbox().LoadAllDecisions(ctx)
	if err != nil {
		t.Fatalf("LoadAllDecisions after retry: %v", err)
	}
	if len(decsAfter) != 1 {
		t.Fatalf("expected exactly 1 committed decision after recovery, got %d", len(decsAfter))
	}
	if h.totalExecutions() != len(res.Batch.Actions) {
		t.Fatalf("expected each action executed exactly once (%d), got %d", len(res.Batch.Actions), h.totalExecutions())
	}
}

// TestVisibilityBoundary_InterruptAfterDecisionCommit_RestartRecovery proves
// the post-visibility invariant: an interruption strictly AFTER the SQLite WAL
// decision+outbox commit (before actuation or caller reply) leaves durable
// pending outbox rows that RecoverAll settles cleanly after restart, with zero
// duplicate decisions or duplicate spawns even if the caller replays the turn.
func TestVisibilityBoundary_InterruptAfterDecisionCommit_RestartRecovery(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 0)

	h := newHarness(t)
	h.seedFromSnapshot(tc.Snapshot)
	dbPath := filepath.Join(t.TempDir(), "post_visible.db")

	var committedID string
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
		Faults: &runtime.FaultHooks{
			AfterDecisionCommit: func(_ context.Context, rec runtime.CommittedDecision) error {
				committedID = rec.DecisionID
				return errors.New("simulated crash immediately after SQLite WAL commit")
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}

	_, err = svc.ObserveTurnWithResult(ctx, tc.Event)
	if !errors.Is(err, runtime.ErrInterruptedPostVisible) {
		t.Fatalf("expected ErrInterruptedPostVisible, got %v", err)
	}
	if committedID == "" {
		t.Fatalf("expected committed decision ID before post-commit interrupt")
	}
	if h.totalExecutions() != 0 {
		t.Fatalf("expected 0 actuator executions before crash, got %d", h.totalExecutions())
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Restart from the same SQLite WAL DB and run RecoverAll.
	svc2, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("reopen OpenService: %v", err)
	}
	defer svc2.Close()

	summary, err := svc2.RecoverAll(ctx)
	if err != nil {
		t.Fatalf("RecoverAll: %v", err)
	}
	if summary.DecisionsReconciled != 1 || summary.ActionsDispatched != 2 {
		t.Fatalf("unexpected recovery summary: %+v", summary)
	}
	if h.totalExecutions() != 2 {
		t.Fatalf("expected 2 actions dispatched exactly once, got %d", h.totalExecutions())
	}

	// Replaying the original TurnEvent after recovery deduplicates idempotently.
	replayRes, err := svc2.ObserveTurnWithResult(ctx, tc.Event)
	if err != nil {
		t.Fatalf("replay ObserveTurnWithResult: %v", err)
	}
	if !replayRes.Duplicate || replayRes.Batch.DecisionID != committedID {
		t.Fatalf("expected idempotent duplicate of %q, got dup=%v id=%q", committedID, replayRes.Duplicate, replayRes.Batch.DecisionID)
	}
	if h.totalExecutions() != 2 {
		t.Fatalf("replay must not re-execute actions, got %d", h.totalExecutions())
	}
	if svc2.Evidence().Overview(0, 10).LatestCard == nil {
		t.Fatalf("expected rehydrated & updated evidence card after restart recovery")
	}
}

// TestLostReply_AfterActuatorBeforePersist_ReconcilesByActionID simulates a
// crash AFTER Actuator executed Action 1 (ActionWakeMember) of a 2-action batch
// and BEFORE Service persisted Action 1's result to SQLite. Restart recovery
// must reconcile Action 1 via LookupActionResult (0 duplicate executions) AND
// dispatch pending Action 2 (ActionExpand) ONCE with self-advanced revisions.
func TestLostReply_AfterActuatorBeforePersist_ReconcilesByActionID(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 0)

	h := newHarness(t)
	h.seedFromSnapshot(tc.Snapshot)
	dbPath := filepath.Join(t.TempDir(), "lost_reply.db")

	var firstActionID, committedDecisionID string
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
		Faults: &runtime.FaultHooks{
			AfterActuatorBeforePersist: func(_ context.Context, res contract.ActionResult) error {
				committedDecisionID = res.DecisionID
				firstActionID = res.ActionID
				return errors.New("simulated crash after actuator applied action 1, before outbox persist")
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}

	_, err = svc.ObserveTurnWithResult(ctx, tc.Event)
	if !errors.Is(err, runtime.ErrInterruptedInFlight) {
		t.Fatalf("expected ErrInterruptedInFlight, got %v", err)
	}
	if h.totalExecutions() != 1 {
		t.Fatalf("expected exactly 1 actuator execution before crash, got %d", h.totalExecutions())
	}

	// Verify SQLite outbox shows Action 1 = dispatched (ambiguous) and Action 2 = pending.
	rowsBefore, err := svc.Outbox().LoadOutboxActions(ctx, committedDecisionID)
	if err != nil {
		t.Fatalf("LoadOutboxActions: %v", err)
	}
	if len(rowsBefore) != 2 || rowsBefore[0].Status != runtime.OutboxDispatched || rowsBefore[1].Status != runtime.OutboxPending {
		t.Fatalf("unexpected pre-recovery outbox states: %+v", rowsBefore)
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen Service and run RecoverAll.
	svc2, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("reopen OpenService: %v", err)
	}
	defer svc2.Close()

	summary, err := svc2.RecoverAll(ctx)
	if err != nil {
		t.Fatalf("RecoverAll: %v", err)
	}
	if summary.ActionsReconciledByID != 1 || summary.ActionsDispatched != 1 {
		t.Fatalf("expected 1 reconciled by ID + 1 pending dispatched, got %+v", summary)
	}
	// Action 1 MUST NOT have been executed a second time!
	if got := h.executionCountFor(tc.Snapshot.SwarmID, committedDecisionID, firstActionID); got != 1 {
		t.Fatalf("action 1 execution count = %d, want 1 (zero duplicate spawn)", got)
	}
	if h.totalExecutions() != 2 {
		t.Fatalf("total executions across both actions = %d, want 2", h.totalExecutions())
	}

	rowsAfter, err := svc2.Outbox().LoadOutboxActions(ctx, committedDecisionID)
	if err != nil {
		t.Fatalf("LoadOutboxActions after recovery: %v", err)
	}
	for _, r := range rowsAfter {
		if r.Status != runtime.OutboxApplied {
			t.Fatalf("action %s status = %q, want applied", r.ActionID, r.Status)
		}
	}
}

// TestCrashAfterMarkDispatched_ConfirmedNotExecuted_AndUnsupportedLookupFailClosed
// tests both outcomes when a process crashes AFTER marking an outbox action
// "dispatched" and BEFORE invoking Actuator.ExecuteAction:
//  1. Lookup confirms not executed + live state fresh -> dispatches cleanly once.
//  2. Lookup unsupported/error -> fails closed as ApplyUnknown (never blindly
//     retries an ambiguous spawn).
func TestCrashAfterMarkDispatched_ConfirmedNotExecuted_AndUnsupportedLookupFailClosed(t *testing.T) {
	ctx := context.Background()

	t.Run("lookup_confirms_never_executed_dispatches_once", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		dbPath := filepath.Join(t.TempDir(), "after_mark_ok.db")

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Faults: &runtime.FaultHooks{
				AfterMarkDispatched: func(context.Context, string, contract.Action) error {
					return errors.New("crash right after marking dispatched, before actuator")
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		if _, err := svc.ObserveTurnWithResult(ctx, tc.Event); !errors.Is(err, runtime.ErrInterruptedInFlight) {
			t.Fatalf("expected ErrInterruptedInFlight, got %v", err)
		}
		if h.totalExecutions() != 0 {
			t.Fatalf("expected 0 actuator executions before crash")
		}
		_ = svc.Close()

		svc2, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("reopen OpenService: %v", err)
		}
		defer svc2.Close()

		summary, err := svc2.RecoverAll(ctx)
		if err != nil {
			t.Fatalf("RecoverAll: %v", err)
		}
		if summary.ActionsDispatched != 2 || h.totalExecutions() != 2 {
			t.Fatalf("expected both actions dispatched once after authoritative not-found lookup, summary=%+v execs=%d", summary, h.totalExecutions())
		}
	})

	t.Run("lookup_unavailable_never_blindly_retries_ambiguous_spawn", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		dbPath := filepath.Join(t.TempDir(), "after_mark_unknown.db")

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Faults: &runtime.FaultHooks{
				AfterMarkDispatched: func(context.Context, string, contract.Action) error {
					return errors.New("crash right after marking dispatched")
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		if _, err := svc.ObserveTurnWithResult(ctx, tc.Event); !errors.Is(err, runtime.ErrInterruptedInFlight) {
			t.Fatalf("expected ErrInterruptedInFlight, got %v", err)
		}
		_ = svc.Close()

		// Actuator cannot confirm whether the ambiguous action executed.
		h.mu.Lock()
		h.lookupErr = runtime.ErrLookupUnsupported
		h.mu.Unlock()

		svc2, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("reopen OpenService: %v", err)
		}
		defer svc2.Close()

		summary, err := svc2.RecoverAll(ctx)
		if err != nil {
			t.Fatalf("RecoverAll: %v", err)
		}
		if summary.ActionsMarkedUnknown != 1 {
			t.Fatalf("expected ambiguous action marked unknown without blind retry, got %+v", summary)
		}
		// Only the non-ambiguous second action (if independent) ran; the ambiguous
		// Action 1 was NEVER blindly retried!
		decs, _ := svc2.Outbox().LoadAllDecisions(ctx)
		rows, _ := svc2.Outbox().LoadOutboxActions(ctx, decs[0].DecisionID)
		if rows[0].Status != runtime.OutboxUnknown {
			t.Fatalf("ambiguous row 0 status = %q, want unknown", rows[0].Status)
		}
		if h.executionCountFor(tc.Snapshot.SwarmID, decs[0].DecisionID, rows[0].ActionID) != 0 {
			t.Fatalf("ambiguous action must NEVER be blindly retried when lookup fails")
		}
	})

	t.Run("restart_recovery_detects_stale_drift_while_down_and_rebases", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		dbPath := filepath.Join(t.TempDir(), "restart_stale_rebase.db")

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Faults: &runtime.FaultHooks{
				AfterDecisionCommit: func(context.Context, runtime.CommittedDecision) error {
					return errors.New("crash immediately after decision commit")
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		if _, err := svc.ObserveTurnWithResult(ctx, tc.Event); !errors.Is(err, runtime.ErrInterruptedPostVisible) {
			t.Fatalf("expected ErrInterruptedPostVisible, got %v", err)
		}
		_ = svc.Close()

		// While process was down, external writer bumped WorkforceRev and claimed 30 openings.
		h.mu.Lock()
		entry := h.swarms[tc.Snapshot.SwarmID]
		entry.live.WorkforceRev += 4
		entry.live.Workforce.Starting += 30
		entry.live.Workforce.AdditionalOpenings -= 30
		entry.live.Frontier.PendingLaunches += 30
		h.mu.Unlock()

		svc2, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("reopen OpenService: %v", err)
		}
		defer svc2.Close()

		summary, err := svc2.RecoverAll(ctx)
		if err != nil {
			t.Fatalf("RecoverAll: %v", err)
		}
		if summary.ActionsMarkedStale != 2 || summary.RebasedDecisions != 1 {
			t.Fatalf("expected 2 stale actions and 1 rebased decision on recovery, got %+v", summary)
		}
		if h.extraWorkers > 30 {
			t.Fatalf("rebased recovery launched %d starts, want <= 30 remaining openings", h.extraWorkers)
		}
	})
}

// TestAsyncApplyPending_SettlesOnRecoveryWithoutReexecuting proves that an
// accepted asynchronous spawn returning contract.ApplyPending remains
// OutboxDispatched (never regresses to OutboxPending), holds dependent actions
// pending until it finishes, and settles cleanly on RecoverAll via
// LookupActionResult with zero duplicate execution.
func TestAsyncApplyPending_SettlesOnRecoveryWithoutReexecuting(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 0)

	h := newHarness(t)
	h.seedFromSnapshot(tc.Snapshot)
	dbPath := filepath.Join(t.TempDir(), "async_pending.db")

	var wakeActionID, decisionID string
	h.onExecute = func(swarmID, decID string, action contract.Action, entry *swarmStateEntry) (contract.ActionResult, bool, error) {
		if action.Kind == contract.ActionWakeMember {
			decisionID = decID
			wakeActionID = action.ActionID
			return contract.ActionResult{
				DecisionID:         decID,
				ActionID:           action.ActionID,
				Status:             contract.ApplyPending,
				Reason:             contract.ReasonOK,
				ReceiptRef:         "async-wake-ticket-1",
				PendingLaunchCount: 4,
				RecordedAt:         h.clock.NowUTC(),
			}, true, nil
		}
		return contract.ActionResult{}, false, nil
	}

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}

	res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
	if err != nil {
		t.Fatalf("ObserveTurnWithResult: %v", err)
	}
	if res.DecisionStatus != runtime.DecisionCommitted {
		t.Fatalf("decision status = %q, want committed while async wake is pending", res.DecisionStatus)
	}
	if h.totalExecutions() != 1 {
		t.Fatalf("expected only ActionWakeMember dispatched while pending, got %d", h.totalExecutions())
	}
	rows, err := svc.Outbox().LoadOutboxActions(ctx, decisionID)
	if err != nil {
		t.Fatalf("LoadOutboxActions: %v", err)
	}
	if rows[0].Status != runtime.OutboxDispatched || rows[1].Status != runtime.OutboxPending {
		t.Fatalf("expected row0=dispatched and row1=pending, got %q and %q", rows[0].Status, rows[1].Status)
	}
	_ = svc.Close()

	// Simulate async wake completing in the actuator while service restarts.
	h.mu.Lock()
	entry := h.swarms[tc.Snapshot.SwarmID]
	entry.live.Workforce.Parked -= 4
	entry.live.Workforce.Starting += 4
	entry.live.Workforce.AdditionalOpenings -= 4
	entry.live.Frontier.PendingLaunches += 4
	entry.live.WorkforceRev++
	entry.live.DemandRev++
	h.byActionKey[actionLookupKey(tc.Snapshot.SwarmID, decisionID, wakeActionID)] = contract.ActionResult{
		DecisionID:            decisionID,
		ActionID:              wakeActionID,
		Status:                contract.ApplyApplied,
		Reason:                contract.ReasonOK,
		ReceiptRef:            "async-wake-ticket-1",
		ResultingPlanHead:     entry.live.PlanHead,
		ResultingDemandRev:    entry.live.DemandRev,
		ResultingWorkforceRev: entry.live.WorkforceRev,
		PendingLaunchCount:    4,
		RecordedAt:            h.clock.NowUTC(),
	}
	h.onExecute = nil
	h.mu.Unlock()

	svc2, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("reopen OpenService: %v", err)
	}
	defer svc2.Close()

	summary, err := svc2.RecoverAll(ctx)
	if err != nil {
		t.Fatalf("RecoverAll: %v", err)
	}
	if summary.ActionsReconciledByID != 1 || summary.ActionsDispatched != 1 {
		t.Fatalf("expected 1 async action reconciled + 1 dependent dispatched, got %+v", summary)
	}
	if got := h.executionCountFor(tc.Snapshot.SwarmID, decisionID, wakeActionID); got != 1 {
		t.Fatalf("async wake execution count = %d, want 1 (zero duplicate spawn)", got)
	}
	if h.totalExecutions() != 2 {
		t.Fatalf("total executions = %d, want 2", h.totalExecutions())
	}
}

// TestTurnOneProfileContextWiredBeforeCogitoAndClearedWhenNil proves that
// LiveSwarmState.ProfileContext is loaded and wired into cogito.Observer BEFORE
// Turn 1 local Cogito evaluation runs, and is cleared when a subsequent turn
// reports ProfileContext == nil so stale profiles never leak across turns.
func TestTurnOneProfileContextWiredBeforeCogitoAndClearedWhenNil(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 2) // serial_restraint for clean single-turn eval

	h := newHarness(t)
	h.seedFromSnapshot(tc.Snapshot)

	largeVec := contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}
	smallVec := contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}
	profiles := map[string]contract.ResourceProfile{
		"prof-large": {
			ProfileID:       "prof-large",
			ProfileRevision: 1,
			Vector:          largeVec,
			WorkClass:       contract.WorkClassLeaseWorker,
			MaxRuntime:      10 * time.Minute,
		},
		"prof-small": {
			ProfileID:       "prof-small",
			ProfileRevision: 1,
			Vector:          smallVec,
			WorkClass:       contract.WorkClassLeaseWorker,
			MaxRuntime:      10 * time.Minute,
		},
	}
	for id, p := range profiles {
		if err := p.Validate(); err != nil {
			t.Fatalf("test profile %s invalid: %v", id, err)
		}
	}

	h.mu.Lock()
	h.swarms[tc.Snapshot.SwarmID].live.ProfileContext = &cogito.StreamProfileContext{
		ActiveProfileID:   "prof-large",
		ActiveVector:      largeVec,
		AvailableProfiles: []string{"prof-large", "prof-small"},
		ObservedPeakUsage: &contract.ObservedResourceUsage{
			Known:         true,
			PeakCPUMilli:  400,
			PeakMemoryMiB: 300,
		},
	}
	h.mu.Unlock()

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:          filepath.Join(t.TempDir(), "profile_ctx.db"),
		StateProvider:   h,
		Actuator:        h,
		Clock:           h.clock,
		CogitoEvaluator: cogito.NewEvaluator(cogito.EvaluatorConfig{Profiles: profiles}),
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	// Turn 1: ev.Cogito == nil so Package C evaluates using LiveSwarmState.ProfileContext.
	ev1 := tc.Event
	ev1.EventID = "evt-prof-turn-1"
	ev1.LogicalTurnID = "turn-prof-1"
	ev1.Phase = contract.PhasePostTurn
	ev1.MonotonicSeq = 1
	ev1.Cogito = nil

	if _, err := svc.ObserveTurnWithResult(ctx, ev1); err != nil {
		t.Fatalf("Turn 1 ObserveTurnWithResult: %v", err)
	}
	obs1, found, err := svc.Outbox().LookupTurnObservation(ctx, ev1.Source, ev1.EventID)
	if err != nil || !found || obs1.Event.Cogito == nil {
		t.Fatalf("expected committed CogitoObservation on Turn 1, found=%v err=%v", found, err)
	}
	if !obs1.Event.Cogito.SmallerProfileFeasible || obs1.Event.Cogito.SuggestedProfileID != "prof-small" {
		t.Fatalf("Turn 1 Cogito missed LiveSwarmState.ProfileContext: feasible=%v suggested=%q",
			obs1.Event.Cogito.SmallerProfileFeasible, obs1.Event.Cogito.SuggestedProfileID)
	}

	// Turn 2: clear ProfileContext to nil; cogito must NOT read stale Turn-1 ProfileContext.
	h.mu.Lock()
	h.swarms[tc.Snapshot.SwarmID].live.ProfileContext = nil
	h.mu.Unlock()

	ev2 := ev1
	ev2.EventID = "evt-prof-turn-2"
	ev2.LogicalTurnID = "turn-prof-2"
	ev2.MonotonicSeq = 2
	ev2.Cogito = nil

	if _, err := svc.ObserveTurnWithResult(ctx, ev2); err != nil {
		t.Fatalf("Turn 2 ObserveTurnWithResult: %v", err)
	}
	obs2, found, err := svc.Outbox().LookupTurnObservation(ctx, ev2.Source, ev2.EventID)
	if err != nil || !found || obs2.Event.Cogito == nil {
		t.Fatalf("expected committed CogitoObservation on Turn 2, found=%v err=%v", found, err)
	}
	if obs2.Event.Cogito.SmallerProfileFeasible || obs2.Event.Cogito.SuggestedProfileID != "" {
		t.Fatalf("Turn 2 leaked stale ProfileContext after nil clear: feasible=%v suggested=%q",
			obs2.Event.Cogito.SmallerProfileFeasible, obs2.Event.Cogito.SuggestedProfileID)
	}
}

// TestPollPoolOnce_MultiSwarmAndOwnerEpochBump_ZeroFalseSequenceGaps proves
// that PollPoolOnce allocates contiguous MonotonicSeq per TurnStreamKey across
// multiple target swarms, owner epoch transitions, and process restarts with
// zero fabricated sequence gaps in cogito.Observer or evidence.Store.
func TestPollPoolOnce_MultiSwarmAndOwnerEpochBump_ZeroFalseSequenceGaps(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 2)

	h := newHarness(t)
	snapA := tc.Snapshot.Clone()
	snapA.SwarmID = "swm-pool-a"
	snapA.RootSwarmID = "swm-pool-a"
	snapA.Pool.PoolID = "pool-shared"
	snapA.Pool.PoolIncarnation = "inc-1"
	snapA.Pool.OwnerEpoch = 1
	h.seedFromSnapshot(snapA)

	snapB := snapA.Clone()
	snapB.SwarmID = "swm-pool-b"
	snapB.RootSwarmID = "swm-pool-b"
	h.seedFromSnapshot(snapB)

	poolOwner := &stubPoolOwner{
		status: contract.PoolStatusSnapshot{
			PoolID:          "pool-shared",
			PoolIncarnation: "inc-1",
			OwnerEpoch:      1,
			PoolRev:         10,
			Capacity:        snapA.Pool,
			LastReconcileAt: h.clock.NowUTC(),
		},
		events: []contract.PoolEvent{
			{Seq: 1, PoolID: "pool-shared", OwnerEpoch: 1, Kind: "capacity_release", OccurredAtUTC: h.clock.NowUTC()},
			{Seq: 2, PoolID: "pool-shared", OwnerEpoch: 1, Kind: "demand_updated", OccurredAtUTC: h.clock.NowUTC()},
		},
	}

	dbPath := filepath.Join(t.TempDir(), "pool_streams.db")
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		PoolOwner:     poolOwner,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}

	poll1, err := svc.PollPoolOnce(ctx, "pool-shared")
	if err != nil {
		t.Fatalf("PollPoolOnce(1): %v", err)
	}
	if len(poll1.TriggeredCycles) != 4 {
		t.Fatalf("expected 4 triggered cycles (2 events x 2 swarms), got %d", len(poll1.TriggeredCycles))
	}

	// Bump OwnerEpoch 1 -> 2 (starts fresh TurnStreamKey per swarm expecting MonotonicSeq=1).
	poolOwner.mu.Lock()
	poolOwner.status.OwnerEpoch = 2
	poolOwner.status.PoolRev = 11
	poolOwner.events = append(poolOwner.events, contract.PoolEvent{
		Seq: 3, PoolID: "pool-shared", OwnerEpoch: 2, Kind: "capacity_release", OccurredAtUTC: h.clock.NowUTC(),
	})
	poolOwner.mu.Unlock()

	poll2, err := svc.PollPoolOnce(ctx, "pool-shared")
	if err != nil {
		t.Fatalf("PollPoolOnce(2): %v", err)
	}
	if len(poll2.TriggeredCycles) != 2 {
		t.Fatalf("expected 2 triggered cycles on epoch 2 event, got %d", len(poll2.TriggeredCycles))
	}

	assertZeroGaps := func(label string, s *runtime.Service) {
		t.Helper()
		obsStats := s.Stats().Observer
		if obsStats.GapsDetected != 0 || obsStats.TotalMissingEvents != 0 || obsStats.OutOfOrderEvents != 0 {
			t.Fatalf("%s: cogito.Observer reported false gaps: %+v", label, obsStats)
		}
		for _, rc := range s.Evidence().MetricsSnapshot().RuntimeCoverage {
			if rc.SequenceGaps != 0 || rc.MissingEvents != 0 || rc.OutOfOrderEvents != 0 {
				t.Fatalf("%s: evidence.Store reported false gaps on %+v", label, rc)
			}
		}
	}
	assertZeroGaps("before_restart", svc)
	if err := svc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Restart service and consume seq=4 still in epoch 2 -> must continue at MonotonicSeq=2.
	poolOwner.mu.Lock()
	poolOwner.events = append(poolOwner.events, contract.PoolEvent{
		Seq: 4, PoolID: "pool-shared", OwnerEpoch: 2, Kind: "pressure_change", OccurredAtUTC: h.clock.NowUTC(),
	})
	poolOwner.mu.Unlock()

	svc2, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		PoolOwner:     poolOwner,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("reopen OpenService: %v", err)
	}
	defer svc2.Close()

	poll3, err := svc2.PollPoolOnce(ctx, "pool-shared")
	if err != nil {
		t.Fatalf("PollPoolOnce(3 after restart): %v", err)
	}
	if len(poll3.TriggeredCycles) != 2 {
		t.Fatalf("expected 2 triggered cycles after restart, got %d", len(poll3.TriggeredCycles))
	}
	assertZeroGaps("after_restart", svc2)
}

// TestPostCommitRebaseLimitExhausted_ReturnsErrRebaseLimitExceeded proves that
// exhausting MaxRebases on post-commit dispatch staleness returns
// ErrRebaseLimitExceeded (matching pre-commit staleness) and stamps the final
// un-rebased decision as DecisionStaleExhausted rather than DecisionStaleRebased.
func TestPostCommitRebaseLimitExhausted_ReturnsErrRebaseLimitExceeded(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 0)

	h := newHarness(t)
	h.seedFromSnapshot(tc.Snapshot)
	dbPath := filepath.Join(t.TempDir(), "stale_exhausted.db")

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
		MaxRebases:    1,
		Faults: &runtime.FaultHooks{
			AfterDecisionCommit: func(context.Context, runtime.CommittedDecision) error {
				// Bump WorkforceRev after EVERY commit so both attempt 0 and rebase 1 go stale.
				h.mu.Lock()
				h.swarms[tc.Snapshot.SwarmID].live.WorkforceRev++
				h.mu.Unlock()
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
	if !errors.Is(err, runtime.ErrRebaseLimitExceeded) {
		t.Fatalf("expected ErrRebaseLimitExceeded on post-commit rebase exhaustion, got err=%v res=%+v", err, res)
	}
	if res.DecisionStatus != runtime.DecisionStaleExhausted || !res.StaleDetected {
		t.Fatalf("expected DecisionStaleExhausted & StaleDetected=true, got status=%q stale=%v", res.DecisionStatus, res.StaleDetected)
	}
	if h.totalExecutions() != 0 {
		t.Fatalf("stale exhausted decisions must never invoke actuator, got %d executions", h.totalExecutions())
	}

	decs, err := svc.Outbox().LoadAllDecisions(ctx)
	if err != nil {
		t.Fatalf("LoadAllDecisions: %v", err)
	}
	if len(decs) != 2 {
		t.Fatalf("expected 2 decisions (attempt 0 + rebase 1), got %d", len(decs))
	}
	if decs[0].Status != runtime.DecisionStaleRebased {
		t.Fatalf("attempt 0 status = %q, want stale_rebased", decs[0].Status)
	}
	if decs[1].Status != runtime.DecisionStaleExhausted {
		t.Fatalf("exhausted rebase 1 status = %q, want stale_exhausted", decs[1].Status)
	}

	// Replaying the same event after exhaustion deduplicates cleanly without looping.
	replayRes, err := svc.ObserveTurnWithResult(ctx, tc.Event)
	if err != nil {
		t.Fatalf("replay after exhaustion err = %v", err)
	}
	if !replayRes.Duplicate || replayRes.DecisionStatus != runtime.DecisionStaleExhausted {
		t.Fatalf("expected duplicate DecisionStaleExhausted, got dup=%v status=%q", replayRes.Duplicate, replayRes.DecisionStatus)
	}
}

// TestAuthorityQuotaAlignment_UnconfiguredAndQuotaExhausted verifies that
// runtime.authorizeActionLocked matches collective/deterministic.go:
//  1. Unconfigured zero-value QuotaSnapshot{} allows AuthorityAutoApply.
//  2. Configured QuotaRemainingPct == 0 (even with BudgetRemainingPct == 100)
//     denies AuthorityAutoApply with ReasonAuthorityExceeded.
func TestAuthorityQuotaAlignment_UnconfiguredAndQuotaExhausted(t *testing.T) {
	ctx := context.Background()

	t.Run("unconfigured_zero_value_quota_allows_auto_apply", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 0)
		snap := tc.Snapshot.Clone()
		snap.QuotaRev = 0
		snap.Quota = contract.QuotaSnapshot{}

		h := newHarness(t)
		h.seedFromSnapshot(snap)

		// Use collective's built-in evaluator (which emits AuthorityAutoApply when
		// QuotaSnapshot{} is unconfigured) to prove runtime.authorizeActionLocked
		// agrees with collective and executes all actions instead of rejecting them.
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "quota_unconf.db"),
			StateProvider: h,
			Actuator:      h,
			Evaluator:     collective.NewDeterministicEvaluator(collective.Config{}),
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if res.DecisionStatus != runtime.DecisionSettled || res.PartialFailure {
			t.Fatalf("expected settled turn on unconfigured quota, got status=%q partial=%v results=%+v",
				res.DecisionStatus, res.PartialFailure, res.ActionResults)
		}
		if len(res.ActionResults) == 0 {
			t.Fatalf("expected actions applied on unconfigured quota")
		}
		for _, ar := range res.ActionResults {
			if ar.Status != contract.ApplyApplied {
				t.Fatalf("action %s status = %q (%s), want applied", ar.ActionID, ar.Status, ar.Reason)
			}
		}
	})

	t.Run("configured_zero_quota_remaining_denies_auto_apply", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 0)
		snap := tc.Snapshot.Clone()
		snap.QuotaRev = 5
		snap.Quota = contract.QuotaSnapshot{
			QuotaRev:           5,
			BudgetRemainingPct: 100,
			QuotaRemainingPct:  0,
		}

		h := newHarness(t)
		h.seedFromSnapshot(snap)

		autoEval := fixedBatchEvaluator{
			build: func(s contract.DecisionSnapshot) contract.DecisionBatch {
				digest, _ := s.CanonicalDigest()
				return contract.DecisionBatch{
					SchemaVersion:     contract.SchemaVersion,
					VocabularyVersion: contract.VocabularyVersion,
					VocabularyDigest:  contract.VocabularyDigest(),
					DecisionID:        "dec-quota-exhausted-1",
					SnapshotID:        s.SnapshotID,
					SnapshotDigest:    digest,
					TriggerEventID:    s.TriggerEventID,
					SwarmID:           s.SwarmID,
					PolicyVersion:     "test-quota/v1",
					Dispositions:      tc.ExpectedDecision.Dispositions,
					TargetActive:      10,
					ExpectedPlanHead:  s.PlanHead,
					Actions: []contract.Action{
						{
							ActionID:      "act-quota-expand",
							Kind:          contract.ActionExpand,
							Dimension:     contract.DimWorkforce,
							Subject:       contract.ActionSubject{GroupID: "workers-main"},
							AuthorityMode: contract.AuthorityAutoApply,
							Reason:        contract.ReasonOK,
							Params:        contract.ActionParams{SpawnBatchCount: 2},
						},
					},
					EvaluatedAt:       h.clock.NowUTC(),
					EvaluationLatency: time.Millisecond,
				}
			},
		}

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "quota_zero.db"),
			StateProvider: h,
			Actuator:      h,
			Evaluator:     autoEval,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if h.totalExecutions() != 0 {
			t.Fatalf("zero QuotaRemainingPct must block auto_apply, got %d actuator executions", h.totalExecutions())
		}
		if len(res.ActionResults) != 1 || res.ActionResults[0].Status != contract.ApplyRejected ||
			res.ActionResults[0].Reason != contract.ReasonAuthorityExceeded {
			t.Fatalf("expected ApplyRejected/ReasonAuthorityExceeded, got %+v", res.ActionResults)
		}
	})
}

// TestCombinedPreAndPostCommitRebase_ReplayAndCrashCapEnforcement proves that
// combining pre-commit and post-commit rebases:
//  1. Resolves to the latest settled decision (#rebase:2) on replay even when
//     #rebase:1 was consumed pre-commit.
//  2. Strictly enforces MaxRebases across crash recovery of a DecisionStalePendingRebase
//     parent decision without allowing extra rebases or trigger suffix collisions.
func TestCombinedPreAndPostCommitRebase_ReplayAndCrashCapEnforcement(t *testing.T) {
	ctx := context.Background()

	t.Run("one_pre_plus_one_post_rebase_replays_settled_decision", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)

		preDrifted := false
		h.onReadRevs = func(swarmID string, entry *swarmStateEntry) {
			if !preDrifted && swarmID == tc.Snapshot.SwarmID {
				preDrifted = true
				entry.live.WorkforceRev++
				entry.live.Workforce.Starting += 10
				entry.live.Workforce.AdditionalOpenings -= 10
				entry.live.Frontier.PendingLaunches += 10
			}
		}

		postDrifted := false
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "combo_replay.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			MaxRebases:    2,
			Faults: &runtime.FaultHooks{
				AfterDecisionCommit: func(context.Context, runtime.CommittedDecision) error {
					if !postDrifted {
						postDrifted = true
						h.mu.Lock()
						entry := h.swarms[tc.Snapshot.SwarmID]
						entry.live.WorkforceRev++
						entry.live.Workforce.Starting += 10
						entry.live.Workforce.AdditionalOpenings -= 10
						entry.live.Frontier.PendingLaunches += 10
						h.mu.Unlock()
					}
					return nil
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if res.DecisionStatus != runtime.DecisionSettled || res.RebaseCount != 2 || res.RebasedFromID == "" {
			t.Fatalf("expected settled decision at RebaseCount=2, got status=%q rebase=%d from=%q",
				res.DecisionStatus, res.RebaseCount, res.RebasedFromID)
		}

		// Replay must return the settled #rebase:2 decision, NOT stale dec0!
		replay, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("replay ObserveTurnWithResult: %v", err)
		}
		if !replay.Duplicate || replay.Batch.DecisionID != res.Batch.DecisionID || replay.DecisionStatus != runtime.DecisionSettled {
			t.Fatalf("replay returned wrong decision: dup=%v id=%q (want %q) status=%q",
				replay.Duplicate, replay.Batch.DecisionID, res.Batch.DecisionID, replay.DecisionStatus)
		}
	})

	t.Run("crash_after_pre_commit_and_stale_pending_rebase_enforces_max_rebases", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		dbPath := filepath.Join(t.TempDir(), "combo_crash_cap.db")

		preDrifted := false
		h.onReadRevs = func(swarmID string, entry *swarmStateEntry) {
			if !preDrifted && swarmID == tc.Snapshot.SwarmID {
				preDrifted = true
				entry.live.WorkforceRev++
			}
		}

		commitsAttempted := 0
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			MaxRebases:    2,
			Faults: &runtime.FaultHooks{
				BeforeDecisionCommit: func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) error {
					commitsAttempted++
					if commitsAttempted == 2 {
						return errors.New("crash right before rebase #2 commit")
					}
					return nil
				},
				AfterDecisionCommit: func(context.Context, runtime.CommittedDecision) error {
					// Drift immediately after dec0 commits so dec0 enters DecisionStalePendingRebase.
					h.mu.Lock()
					h.swarms[tc.Snapshot.SwarmID].live.WorkforceRev++
					h.mu.Unlock()
					return nil
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}

		_, err = svc.ObserveTurnWithResult(ctx, tc.Event)
		if !errors.Is(err, runtime.ErrInterruptedPreVisible) {
			t.Fatalf("expected ErrInterruptedPreVisible before rebase #2 commit, got %v", err)
		}
		_ = svc.Close()

		// Reopen without BeforeDecisionCommit crash, still drifting after commit
		// so rebase #2 hits post-commit staleness -> MUST exhaust at MaxRebases=2!
		svc2, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			MaxRebases:    2,
			Faults: &runtime.FaultHooks{
				AfterDecisionCommit: func(context.Context, runtime.CommittedDecision) error {
					h.mu.Lock()
					h.swarms[tc.Snapshot.SwarmID].live.WorkforceRev++
					h.mu.Unlock()
					return nil
				},
			},
		})
		if err != nil {
			t.Fatalf("reopen OpenService: %v", err)
		}
		defer svc2.Close()

		res, err := svc2.ObserveTurnWithResult(ctx, tc.Event)
		if !errors.Is(err, runtime.ErrRebaseLimitExceeded) {
			t.Fatalf("expected ErrRebaseLimitExceeded enforcing MaxRebases=2, got err=%v res=%+v", err, res)
		}
		if res.DecisionStatus != runtime.DecisionStaleExhausted || res.RebaseCount != 2 {
			t.Fatalf("expected DecisionStaleExhausted at RebaseCount=2, got status=%q rebase=%d", res.DecisionStatus, res.RebaseCount)
		}

		decs, err := svc2.Outbox().LoadAllDecisions(ctx)
		if err != nil {
			t.Fatalf("LoadAllDecisions: %v", err)
		}
		if len(decs) != 2 {
			t.Fatalf("expected exactly 2 decisions (no MaxRebases bypass), got %d", len(decs))
		}
		if decs[1].TriggerEventID != tc.Event.EventID+"#rebase:2" {
			t.Fatalf("second decision trigger = %q, want %q", decs[1].TriggerEventID, tc.Event.EventID+"#rebase:2")
		}
	})
}

// TestPollPoolOnce_ErrorPropagation_AndUnseededTaskGenerations_AndInvalidRole
// verifies strict error propagation on PoolOwner.Status / EvidenceSink,
// preservation of TaskGenerations on unseeded Frontier==nil turns, and rejection
// of invalid non-empty ActorRole in OpenService.
func TestPollPoolOnce_ErrorPropagation_AndUnseededTaskGenerations_AndInvalidRole(t *testing.T) {
	ctx := context.Background()

	t.Run("poll_propagates_status_and_receipt_errors", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 2)
		h := newHarness(t)
		snap := tc.Snapshot.Clone()
		snap.Pool.PoolID = "pool-err"
		snap.Pool.PoolIncarnation = "inc-real"
		snap.Pool.OwnerEpoch = 1
		h.seedFromSnapshot(snap)

		poolOwner := &stubPoolOwner{
			status: contract.PoolStatusSnapshot{
				PoolID:          "pool-err",
				PoolIncarnation: "inc-real",
				OwnerEpoch:      1,
				PoolRev:         10,
				Capacity:        snap.Pool,
				LastReconcileAt: h.clock.NowUTC(),
			},
			statusErr: errors.New("transient status RPC failure"),
			events: []contract.PoolEvent{
				{Seq: 1, PoolID: "pool-err", OwnerEpoch: 1, Kind: "capacity_release", OccurredAtUTC: h.clock.NowUTC()},
			},
		}

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "poll_err.db"),
			StateProvider: h,
			Actuator:      h,
			PoolOwner:     poolOwner,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		// Status error must fail fast without writing a fallback incarnation or advancing cursor.
		if _, err := svc.PollPoolOnce(ctx, "pool-err"); err == nil {
			t.Fatalf("expected PollPoolOnce to propagate Status error")
		}
		obs, _ := svc.Outbox().LoadAllTurnObservations(ctx)
		if len(obs) != 0 {
			t.Fatalf("expected 0 observations persisted when Status failed, got %d", len(obs))
		}

		// Recovery on retry succeeds cleanly with real PoolIncarnation and zero gaps.
		poolOwner.mu.Lock()
		poolOwner.statusErr = nil
		poolOwner.mu.Unlock()

		pollRes, err := svc.PollPoolOnce(ctx, "pool-err")
		if err != nil {
			t.Fatalf("retry PollPoolOnce: %v", err)
		}
		if len(pollRes.TriggeredCycles) != 1 || svc.Stats().Observer.GapsDetected != 0 {
			t.Fatalf("expected 1 cycle and 0 gaps on recovery, got cycles=%d gaps=%d",
				len(pollRes.TriggeredCycles), svc.Stats().Observer.GapsDetected)
		}

		// Invalid terminal receipt error must propagate instead of being swallowed.
		badReceipt := contract.TerminalReceipt{} // missing required fields
		poolOwner.mu.Lock()
		poolOwner.events = append(poolOwner.events, contract.PoolEvent{
			Seq: 2, PoolID: "pool-err", OwnerEpoch: 1, Kind: "capacity_release",
			OccurredAtUTC: h.clock.NowUTC(), Receipt: &badReceipt,
		})
		poolOwner.mu.Unlock()

		if _, err := svc.PollPoolOnce(ctx, "pool-err"); err == nil {
			t.Fatalf("expected PollPoolOnce to propagate invalid TerminalReceipt error")
		}
	})

	t.Run("unseeded_nil_frontier_retains_plan_head_and_task_generations", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 2)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)

		h.mu.Lock()
		entry := h.swarms[tc.Snapshot.SwarmID]
		entry.live.Frontier = nil
		entry.live.FrontierDelta = nil
		entry.live.PlanHead = "plan-unseeded-v1"
		entry.live.TaskGenerations = map[string]uint64{
			"task-alpha": 3,
			"task-beta":  7,
		}
		h.mu.Unlock()

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "unseeded.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if res.Snapshot.PlanHead != "plan-unseeded-v1" {
			t.Fatalf("PlanHead = %q, want plan-unseeded-v1", res.Snapshot.PlanHead)
		}
		if res.Snapshot.TaskGenerations["task-alpha"] != 3 || res.Snapshot.TaskGenerations["task-beta"] != 7 {
			t.Fatalf("TaskGenerations lost on nil-frontier first turn: %+v", res.Snapshot.TaskGenerations)
		}
	})

	t.Run("invalid_non_empty_actor_role_rejected", func(t *testing.T) {
		h := newHarness(t)
		_, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "bad_role.db"),
			StateProvider: h,
			Actuator:      h,
			ActorRole:     contract.MemberRole("invalid-role"),
		})
		if !errors.Is(err, runtime.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for invalid ActorRole, got %v", err)
		}
	})
}

type inactiveOverrideStateProvider struct {
	runtime.StateProvider
	inactiveSwarm string
}

func (p inactiveOverrideStateProvider) ReadSwarmState(ctx context.Context, swarmID string) (runtime.LiveSwarmState, error) {
	if swarmID == p.inactiveSwarm {
		return runtime.LiveSwarmState{}, errors.Join(errors.New("test swarm cancelled"), runtime.ErrSwarmInactive)
	}
	return p.StateProvider.ReadSwarmState(ctx, swarmID)
}

func (p inactiveOverrideStateProvider) ReadLiveRevisions(ctx context.Context, swarmID string) (contract.LiveRevisionState, error) {
	if swarmID == p.inactiveSwarm {
		return contract.LiveRevisionState{}, errors.Join(errors.New("test swarm cancelled"), runtime.ErrSwarmInactive)
	}
	return p.StateProvider.ReadLiveRevisions(ctx, swarmID)
}

// TestRecoverAll_InactiveSwarmSettlesStaleWithoutFailingStartup proves that
// leftover pending outbox actions for a cancelled/terminal swarm settle cleanly
// to stale/stale_exhausted on startup instead of failing RecoverAll closed.
func TestRecoverAll_InactiveSwarmSettlesStaleWithoutFailingStartup(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 0)

	h := newHarness(t)
	h.seedFromSnapshot(tc.Snapshot)
	dbPath := filepath.Join(t.TempDir(), "inactive_recover.db")

	var committedID string
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
		Faults: &runtime.FaultHooks{
			AfterDecisionCommit: func(_ context.Context, rec runtime.CommittedDecision) error {
				committedID = rec.DecisionID
				return errors.New("crash before dispatch")
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	if _, err := svc.ObserveTurnWithResult(ctx, tc.Event); !errors.Is(err, runtime.ErrInterruptedPostVisible) {
		t.Fatalf("expected ErrInterruptedPostVisible, got %v", err)
	}
	if committedID == "" {
		t.Fatalf("expected committed decision ID")
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate swarm becoming cancelled/terminal before restart.
	svc2, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: inactiveOverrideStateProvider{StateProvider: h, inactiveSwarm: tc.Snapshot.SwarmID},
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("reopen OpenService: %v", err)
	}
	defer svc2.Close()

	summary, err := svc2.RecoverAll(ctx)
	if err != nil {
		t.Fatalf("RecoverAll must settle inactive swarm cleanly, got err: %v", err)
	}
	if summary.DecisionsReconciled != 1 || summary.ActionsMarkedStale == 0 || summary.ActionsDispatched != 0 {
		t.Fatalf("unexpected recovery summary for inactive swarm: %+v", summary)
	}
	if h.totalExecutions() != 0 {
		t.Fatalf("must not dispatch actions for inactive swarm, got %d executions", h.totalExecutions())
	}

	// Second RecoverAll must be a clean no-op (zero incomplete decisions remaining).
	summary2, err := svc2.RecoverAll(ctx)
	if err != nil {
		t.Fatalf("second RecoverAll: %v", err)
	}
	if summary2.DecisionsReconciled != 0 {
		t.Fatalf("expected 0 incomplete decisions on second RecoverAll, got %+v", summary2)
	}

	// Bulk action loader used during startup rehydration must return the settled rows.
	allByDec, err := svc2.Outbox().LoadAllOutboxActions(ctx)
	if err != nil {
		t.Fatalf("LoadAllOutboxActions: %v", err)
	}
	rows := allByDec[committedID]
	if len(rows) == 0 {
		t.Fatalf("expected outbox rows for %s in LoadAllOutboxActions", committedID)
	}
	for _, r := range rows {
		if r.Status != runtime.OutboxStale {
			t.Fatalf("row %s status=%s, want stale", r.ActionID, r.Status)
		}
	}
}
