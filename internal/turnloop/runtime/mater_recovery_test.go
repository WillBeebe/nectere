package runtime_test

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

func TestMaterRecoveryContractMatrix(t *testing.T) {
	contracttest.Recovery(t, runtime.ClassifyTurnLoopRecovery)

	// Verify unrecognized lookup inputs fail closed to Hold even with open gate + dedup.
	openDedup := effect.Replay{GateCurrent: true, DurableDeduplication: true}
	for _, unknown := range []effect.Lookup{"", "timeout", "canceled", "not_found"} {
		if got := runtime.ClassifyTurnLoopRecovery(unknown, openDedup); got != effect.Hold {
			t.Fatalf("unknown lookup %q: got %q, want %q", unknown, got, effect.Hold)
		}
	}
}

func TestMaterShadowParityVerifier(t *testing.T) {
	verifier := runtime.NewShadowParityVerifier()
	replays := []effect.Replay{
		{GateCurrent: false, DurableDeduplication: false},
		{GateCurrent: false, DurableDeduplication: true},
		{GateCurrent: true, DurableDeduplication: false},
		{GateCurrent: true, DurableDeduplication: true},
	}
	cases := []struct {
		name      string
		lookedUp  contract.ActionResult
		found     bool
		lookupErr error
	}{
		{name: "applied", lookedUp: contract.ActionResult{Status: contract.ApplyApplied}, found: true},
		{name: "rejected", lookedUp: contract.ActionResult{Status: contract.ApplyRejected}, found: true},
		{name: "stale", lookedUp: contract.ActionResult{Status: contract.ApplyStale}, found: true},
		{name: "pending", lookedUp: contract.ActionResult{Status: contract.ApplyPending}, found: true},
		{name: "unknown_status", lookedUp: contract.ActionResult{Status: contract.ApplyUnknown}, found: true},
		{name: "proven_absent", found: false},
		{name: "lookup_error", found: false, lookupErr: runtime.ErrLookupUnsupported},
	}

	for _, tc := range cases {
		for _, replay := range replays {
			cmp := verifier.VerifyLookup(tc.lookedUp, tc.found, tc.lookupErr, replay, tc.name)
			if !cmp.Match {
				t.Fatalf("parity mismatch for %s replay=%+v: %+v", tc.name, replay, cmp)
			}
		}
	}
	report := verifier.Report()
	wantTotal := len(cases) * len(replays)
	if report.Total != wantTotal || report.Matches != wantTotal || report.Disagreements != 0 {
		t.Fatalf("unexpected parity report: %+v", report)
	}

	// Verify shadow verifier flags a diverging host disposition cleanly.
	mismatch := verifier.VerifyDisposition(
		effect.RetrySame,
		effect.Uncertain,
		effect.Replay{GateCurrent: true, DurableDeduplication: false},
		"unsafe_retry_without_dedup",
	)
	if mismatch.Match || mismatch.Mater != effect.Hold || mismatch.Host != effect.RetrySame {
		t.Fatalf("expected disagreement against Hold, got %+v", mismatch)
	}
	after := verifier.Report()
	if after.Disagreements != 1 || after.Total != wantTotal+1 {
		t.Fatalf("unexpected post-mismatch report: %+v", after)
	}
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestMaterTurnLoopSQLiteCrashRecoveryParity(t *testing.T) {
	materLimits := mater.Limits{
		MaxItems:     16,
		MaxBytes:     64 * 1024,
		PassTimeout:  5 * time.Second,
		Reconcile:    time.Hour,
		Yield:        5 * time.Millisecond,
		StaleRetries: 2,
	}

	t.Run("after_actuator_before_persist_reconciles_applied_zero_dup", func(t *testing.T) {
		ctx := context.Background()
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		dbPath := filepath.Join(t.TempDir(), "mater_after_actuator.db")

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
					return errors.New("crash after actuator apply, before outbox persist")
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		if _, err := svc.ObserveTurnWithResult(ctx, tc.Event); !errors.Is(err, runtime.ErrInterruptedInFlight) {
			t.Fatalf("expected ErrInterruptedInFlight, got %v", err)
		}
		if err := svc.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Reopen SQLite store and drive recovery via Mater Obligation Ada lifecycle.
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

		var trMu sync.Mutex
		var transitions []mater.LifecycleState
		adapter, err := runtime.NewMaterRecoveryAdapter(svc2, "catena", tc.Snapshot.SwarmID, materLimits, mater.Options{
			OnTransition: func(s mater.LifecycleState) {
				trMu.Lock()
				transitions = append(transitions, s)
				trMu.Unlock()
			},
		})
		if err != nil {
			t.Fatalf("NewMaterRecoveryAdapter: %v", err)
		}
		if adapter.State() != mater.StateIdle {
			t.Fatalf("initial state=%v, want idle", adapter.State())
		}

		runDone := make(chan error, 1)
		go func() { runDone <- adapter.Run(ctx) }()

		waitUntil(t, 5*time.Second, "mater recovery commit", func() bool {
			return adapter.Stats().PassesCommitted >= 1
		})
		if err := adapter.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if err := <-runDone; err != nil {
			t.Fatalf("Run: %v", err)
		}

		if adapter.State() != mater.StateStopped {
			t.Fatalf("final state=%v, want stopped", adapter.State())
		}
		wantSeq := []mater.LifecycleState{mater.StateRecovering, mater.StateReady, mater.StateDraining, mater.StateStopped}
		trMu.Lock()
		gotSeq := slices.Clone(transitions)
		trMu.Unlock()
		if !slices.Equal(gotSeq, wantSeq) {
			t.Fatalf("transitions=%v, want %v", gotSeq, wantSeq)
		}

		// Verify Action 1 reconciled via effect.Recover(Applied) with 0 duplicate spawns,
		// and Action 2 dispatched exactly once.
		if got := h.executionCountFor(tc.Snapshot.SwarmID, committedDecisionID, firstActionID); got != 1 {
			t.Fatalf("action 1 exec count=%d, want 1", got)
		}
		if h.totalExecutions() != 2 {
			t.Fatalf("total executions=%d, want 2", h.totalExecutions())
		}
		stats := adapter.Stats()
		if stats.ActionsReconciledID != 1 || stats.ActionsDispatched != 1 || stats.Releases != 1 {
			t.Fatalf("unexpected adapter stats: %+v", stats)
		}
		rows, err := svc2.Outbox().LoadOutboxActions(ctx, committedDecisionID)
		if err != nil {
			t.Fatalf("LoadOutboxActions: %v", err)
		}
		for _, r := range rows {
			if r.Status != runtime.OutboxApplied {
				t.Fatalf("row %s status=%q, want applied", r.ActionID, r.Status)
			}
		}
	})

	t.Run("after_mark_dispatched_proven_absent_retries_once", func(t *testing.T) {
		ctx := context.Background()
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		dbPath := filepath.Join(t.TempDir(), "mater_proven_absent.db")

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Faults: &runtime.FaultHooks{
				AfterMarkDispatched: func(context.Context, string, contract.Action) error {
					return errors.New("crash after mark dispatched, before actuator")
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

		adapter, err := runtime.NewMaterRecoveryAdapter(svc2, "catena", tc.Snapshot.SwarmID, materLimits, mater.Options{})
		if err != nil {
			t.Fatalf("NewMaterRecoveryAdapter: %v", err)
		}
		runDone := make(chan error, 1)
		go func() { runDone <- adapter.Run(ctx) }()
		waitUntil(t, 5*time.Second, "proven-absent recovery", func() bool {
			return adapter.Stats().ActionsDispatched == 2
		})
		if err := adapter.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if err := <-runDone; err != nil {
			t.Fatalf("Run: %v", err)
		}
		if h.totalExecutions() != 2 {
			t.Fatalf("total executions=%d, want 2", h.totalExecutions())
		}
	})

	t.Run("after_mark_dispatched_uncertain_holds_without_retry", func(t *testing.T) {
		ctx := context.Background()
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		dbPath := filepath.Join(t.TempDir(), "mater_uncertain_hold.db")

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Faults: &runtime.FaultHooks{
				AfterMarkDispatched: func(context.Context, string, contract.Action) error {
					return errors.New("crash after mark dispatched")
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

		adapter, err := runtime.NewMaterRecoveryAdapter(svc2, "catena", tc.Snapshot.SwarmID, materLimits, mater.Options{})
		if err != nil {
			t.Fatalf("NewMaterRecoveryAdapter: %v", err)
		}
		runDone := make(chan error, 1)
		go func() { runDone <- adapter.Run(ctx) }()
		waitUntil(t, 5*time.Second, "uncertain hold recovery", func() bool {
			return adapter.Stats().ActionsMarkedUnk == 1
		})
		if err := adapter.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if err := <-runDone; err != nil {
			t.Fatalf("Run: %v", err)
		}

		decs, err := svc2.Outbox().LoadAllDecisions(ctx)
		if err != nil || len(decs) != 1 {
			t.Fatalf("LoadAllDecisions: len=%d err=%v", len(decs), err)
		}
		rows, err := svc2.Outbox().LoadOutboxActions(ctx, decs[0].DecisionID)
		if err != nil {
			t.Fatalf("LoadOutboxActions: %v", err)
		}
		if rows[0].Status != runtime.OutboxUnknown {
			t.Fatalf("row 0 status=%q, want unknown", rows[0].Status)
		}
		if h.executionCountFor(tc.Snapshot.SwarmID, decs[0].DecisionID, rows[0].ActionID) != 0 {
			t.Fatalf("uncertain action was retried without durable dedup")
		}
	})

	t.Run("async_pending_observes_then_settles_on_signal", func(t *testing.T) {
		ctx := context.Background()
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		dbPath := filepath.Join(t.TempDir(), "mater_async_pending.db")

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
					ReceiptRef:         "async-ticket-mater",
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
		if err != nil || res.DecisionStatus != runtime.DecisionCommitted {
			t.Fatalf("ObserveTurnWithResult: status=%q err=%v", res.DecisionStatus, err)
		}
		_ = svc.Close()

		// Keep actuator reporting ApplyPending on restart so first Mater pass observes without re-executing.
		h.mu.Lock()
		h.onExecute = nil
		h.byActionKey[actionLookupKey(tc.Snapshot.SwarmID, decisionID, wakeActionID)] = contract.ActionResult{
			DecisionID:         decisionID,
			ActionID:           wakeActionID,
			Status:             contract.ApplyPending,
			Reason:             contract.ReasonOK,
			ReceiptRef:         "async-ticket-mater",
			PendingLaunchCount: 4,
			RecordedAt:         h.clock.NowUTC(),
		}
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

		adapter, err := runtime.NewMaterRecoveryAdapter(svc2, "catena", tc.Snapshot.SwarmID, materLimits, mater.Options{})
		if err != nil {
			t.Fatalf("NewMaterRecoveryAdapter: %v", err)
		}
		runDone := make(chan error, 1)
		go func() { runDone <- adapter.Run(ctx) }()

		waitUntil(t, 5*time.Second, "first observe pass", func() bool {
			return adapter.Stats().PassesCommitted == 1
		})
		if h.totalExecutions() != 1 {
			t.Fatalf("pending pass must not re-execute action, totalExecs=%d", h.totalExecutions())
		}

		// Now flip actuator lookup to ApplyApplied and wake Mater with Signal().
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
			ReceiptRef:            "async-ticket-mater",
			ResultingPlanHead:     entry.live.PlanHead,
			ResultingDemandRev:    entry.live.DemandRev,
			ResultingWorkforceRev: entry.live.WorkforceRev,
			RecordedAt:            h.clock.NowUTC(),
		}
		h.mu.Unlock()

		adapter.Signal()
		waitUntil(t, 5*time.Second, "settled second pass", func() bool {
			return adapter.Stats().PassesCommitted >= 2 && adapter.Stats().ActionsDispatched == 1
		})
		if err := adapter.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if err := <-runDone; err != nil {
			t.Fatalf("Run: %v", err)
		}
		if got := h.executionCountFor(tc.Snapshot.SwarmID, decisionID, wakeActionID); got != 1 {
			t.Fatalf("wake action exec count=%d, want 1", got)
		}
		if h.totalExecutions() != 2 {
			t.Fatalf("total executions=%d, want 2", h.totalExecutions())
		}
	})
}
