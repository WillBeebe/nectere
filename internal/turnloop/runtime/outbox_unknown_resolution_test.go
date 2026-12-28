package runtime_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

func TestRecordActionOutcome_OutboxUnknownForwardResolution(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 16, 40, 0, 0, time.UTC)

	commitUnknown := func(t *testing.T, store *runtime.OutboxStore, suffix string) (string, string, contract.ActionResult) {
		t.Helper()
		decID := "dec-unk-" + suffix
		actID := "act-unk-" + suffix
		snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-unk", decID, actID, "ev-unk-"+suffix)
		if _, _, err := store.CommitDecisionAndOutbox(
			ctx, contract.SourceDriver, "ev-unk-"+suffix, snap, batch, actions, 0, "", now,
		); err != nil {
			t.Fatalf("commit %s: %v", suffix, err)
		}
		unk := contract.ActionResult{
			DecisionID: decID,
			ActionID:   actID,
			Status:     contract.ApplyUnknown,
			Reason:     contract.ReasonUnknownResult,
			ReceiptRef: "rcpt-unk-" + suffix,
			RecordedAt: now.Add(time.Second),
		}
		if err := store.RecordActionOutcome(ctx, unk, now.Add(time.Second)); err != nil {
			t.Fatalf("record unknown %s: %v", suffix, err)
		}
		return decID, actID, unk
	}

	forwardCases := []struct {
		name       string
		status     contract.ActionApplyStatus
		reason     contract.ReasonCode
		wantStatus runtime.OutboxActionStatus
		conflict   contract.ActionApplyStatus
		conflictR  contract.ReasonCode
	}{
		{
			name:       "applied",
			status:     contract.ApplyApplied,
			reason:     contract.ReasonOK,
			wantStatus: runtime.OutboxApplied,
			conflict:   contract.ApplyRejected,
			conflictR:  contract.ReasonRequestConflict,
		},
		{
			name:       "rejected",
			status:     contract.ApplyRejected,
			reason:     contract.ReasonRequestConflict,
			wantStatus: runtime.OutboxRejected,
			conflict:   contract.ApplyApplied,
			conflictR:  contract.ReasonOK,
		},
		{
			name:       "stale",
			status:     contract.ApplyStale,
			reason:     contract.ReasonRequestConflict,
			wantStatus: runtime.OutboxStale,
			conflict:   contract.ApplyApplied,
			conflictR:  contract.ReasonOK,
		},
	}

	for _, tc := range forwardCases {
		t.Run("forward_"+tc.name, func(t *testing.T) {
			store, err := runtime.OpenOutboxStore(ctx, filepath.Join(t.TempDir(), "outbox.db"))
			if err != nil {
				t.Fatalf("open outbox: %v", err)
			}
			defer func() { _ = store.Close() }()

			decID, actID, unk := commitUnknown(t, store, tc.name)

			// Identical OutboxUnknown replay succeeds without mutating updated_at.
			before, err := store.LoadOutboxActions(ctx, decID)
			if err != nil || len(before) != 1 || before[0].Status != runtime.OutboxUnknown {
				t.Fatalf("before = (%+v, %v), want unknown", before, err)
			}
			if err := store.RecordActionOutcome(ctx, unk, now.Add(2*time.Second)); err != nil {
				t.Fatalf("idempotent unknown replay failed: %v", err)
			}
			afterReplay, err := store.LoadOutboxActions(ctx, decID)
			if err != nil || !afterReplay[0].UpdatedAtUTC.Equal(before[0].UpdatedAtUTC) {
				t.Fatalf("idempotent replay mutated updated_at: before=%v after=%v err=%v", before[0].UpdatedAtUTC, afterReplay[0].UpdatedAtUTC, err)
			}

			// Conflicting unknown write fails closed.
			badUnk := unk
			badUnk.ReceiptRef = "rcpt-other"
			if err := store.RecordActionOutcome(ctx, badUnk, now.Add(3*time.Second)); !errors.Is(err, runtime.ErrStaleOutcomeWrite) {
				t.Fatalf("conflicting unknown err = %v, want ErrStaleOutcomeWrite", err)
			}

			// Backward transition to pending/dispatched fails closed.
			back := contract.ActionResult{
				DecisionID: decID,
				ActionID:   actID,
				Status:     contract.ApplyPending,
				Reason:     contract.ReasonOK,
				RecordedAt: now.Add(3 * time.Second),
			}
			if err := store.RecordActionOutcome(ctx, back, now.Add(3*time.Second)); !errors.Is(err, runtime.ErrStaleOutcomeWrite) {
				t.Fatalf("backward unknown->pending err = %v, want ErrStaleOutcomeWrite", err)
			}

			// Fenced outcome write against OutboxUnknown still fails closed.
			settled := contract.ActionResult{
				DecisionID: decID,
				ActionID:   actID,
				Status:     tc.status,
				Reason:     tc.reason,
				ReceiptRef: "rcpt-settled-" + tc.name,
				RecordedAt: now.Add(4 * time.Second),
			}
			if err := store.RecordActionOutcomeFenced(ctx, settled, 0, "", now.Add(4*time.Second)); !errors.Is(err, runtime.ErrStaleOutcomeWrite) {
				t.Fatalf("fenced unknown->%s err = %v, want ErrStaleOutcomeWrite", tc.name, err)
			}

			// Unfenced strictly forward resolution succeeds and persists.
			if err := store.RecordActionOutcome(ctx, settled, now.Add(5*time.Second)); err != nil {
				t.Fatalf("forward unknown->%s failed: %v", tc.name, err)
			}
			rows, err := store.LoadOutboxActions(ctx, decID)
			if err != nil || len(rows) != 1 || rows[0].Status != tc.wantStatus || rows[0].ReceiptRef != settled.ReceiptRef {
				t.Fatalf("after resolve = (%+v, %v), want status=%s receipt=%s", rows, err, tc.wantStatus, settled.ReceiptRef)
			}

			// Exact replay of settled outcome succeeds.
			if err := store.RecordActionOutcome(ctx, settled, now.Add(6*time.Second)); err != nil {
				t.Fatalf("idempotent settled replay failed: %v", err)
			}

			// Once settled, conflicting terminal, unknown, receipt, or pending writes all fail closed.
			for _, bad := range []contract.ActionResult{
				{DecisionID: decID, ActionID: actID, Status: tc.conflict, Reason: tc.conflictR, ReceiptRef: "rcpt-conf", RecordedAt: now.Add(7 * time.Second)},
				{DecisionID: decID, ActionID: actID, Status: contract.ApplyUnknown, Reason: contract.ReasonUnknownResult, ReceiptRef: "rcpt-back-unk", RecordedAt: now.Add(7 * time.Second)},
				{DecisionID: decID, ActionID: actID, Status: contract.ApplyPending, Reason: contract.ReasonOK, RecordedAt: now.Add(7 * time.Second)},
				{DecisionID: decID, ActionID: actID, Status: tc.status, Reason: tc.reason, ReceiptRef: "rcpt-diff", RecordedAt: now.Add(7 * time.Second)},
			} {
				if err := store.RecordActionOutcome(ctx, bad, now.Add(7*time.Second)); !errors.Is(err, runtime.ErrStaleOutcomeWrite) {
					t.Fatalf("settled %s -> %s (receipt=%s) err = %v, want ErrStaleOutcomeWrite", tc.name, bad.Status, bad.ReceiptRef, err)
				}
			}
		})
	}
}
