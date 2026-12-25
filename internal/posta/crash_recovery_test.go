package posta

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	libposta "github.com/WillBeebe/posta"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

var errSimulatedCrash = errors.New("simulated process crash")

func (h *testHarness) armCrashAt(point string) {
	h.svc.crashHook = func(p string) error {
		if p == point {
			return errSimulatedCrash
		}
		return nil
	}
}

func TestCrashRecoveryAdmissionBoundaries(t *testing.T) {
	ctx := context.Background()

	// Boundary 1A: crash AFTER spool write, BEFORE SQLite commit.
	t.Run("after_spool_before_db", func(t *testing.T) {
		h := newTestHarness(t, true)
		inv := sampleReproduceInvitation(t, "work-crash-adm-1a", "crash before db commit")
		env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 4*time.Hour)

		h.armCrashAt("admit_after_spool_before_db")
		if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}

		// Reopen fresh service instance (simulates process restart).
		h.reopen(true)
		if _, err := h.svc.GetInboxItem(ctx, env.EnvelopeID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected no committed row before recovery, got err=%v", err)
		}

		// Recovery via retry adopts durable spool file cleanly and commits 1 row.
		res, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{})
		if err != nil || !res.Admitted || res.IdempotentDuplicate || res.Receipt == nil {
			t.Fatalf("recovery admit = (%+v, %v)", res, err)
		}
		items, err := h.svc.ListInbox(ctx, ListInboxFilter{IncludeTerminal: true})
		if err != nil || len(items) != 1 || items[0].EnvelopeID != env.EnvelopeID {
			t.Fatalf("inbox after recovery = %+v err=%v", items, err)
		}
	})

	// Boundary 1B: crash AFTER DB commit, BEFORE external checkpoint sync.
	t.Run("after_db_before_checkpoint", func(t *testing.T) {
		h := newTestHarness(t, true)
		inv := sampleReproduceInvitation(t, "work-crash-adm-1b", "crash after db before cp")
		env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 4*time.Hour)

		h.armCrashAt("admit_after_db_before_checkpoint")
		if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}

		// Restart heals checkpoint forward without false backup-restore alarm.
		h.reopen(true)
		st, err := h.svc.Status(ctx)
		if err != nil || st.ReviewOnlyMode {
			t.Fatalf("forward crash wrongly triggered review-only mode: %+v err=%v", st, err)
		}
		// Lost ack retry returns idempotent existing receipt with zero duplication.
		dup, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{})
		if err != nil || !dup.Admitted || !dup.IdempotentDuplicate || dup.Receipt == nil {
			t.Fatalf("retry after db commit = (%+v, %v)", dup, err)
		}
		if _, err := h.svc.GetInboxItem(ctx, env.EnvelopeID); err != nil {
			t.Fatalf("admitted item lost on restart: %v", err)
		}
	})

	// Boundary 1C: crash AFTER commit+checkpoint, BEFORE returning receipt (lost ack).
	t.Run("after_commit_before_return", func(t *testing.T) {
		h := newTestHarness(t, true)
		inv := sampleReproduceInvitation(t, "work-crash-adm-1c", "lost ack crash")
		env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 4*time.Hour)

		h.armCrashAt("admit_after_commit_before_return")
		if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}

		h.reopen(true)
		dup, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{})
		if err != nil || !dup.Admitted || !dup.IdempotentDuplicate || dup.Receipt == nil {
			t.Fatalf("lost-ack retry = (%+v, %v)", dup, err)
		}
		if err := libposta.VerifyDepositReceipt(dup.Receipt, h.bob.Public, h.alice.Public, h.bob.Public, libposta.OpenOptions{Now: h.clock.Now()}); err != nil {
			t.Fatalf("verify recovered receipt: %v", err)
		}
		if item, err := h.svc.GetInboxItem(ctx, env.EnvelopeID); err != nil || item.Revision != 0 {
			t.Fatalf("recovered item = (%+v, %v)", item, err)
		}
	})
}

func TestCrashRecoveryConsumingOpenBoundaries(t *testing.T) {
	ctx := context.Background()

	// Boundary 2A: crash BEFORE single-tx open commit (after decrypt + seal review copy).
	t.Run("before_tx_commit", func(t *testing.T) {
		h := newTestHarness(t, true)
		inv := sampleReproduceInvitation(t, "work-crash-open-2a", "crash before open tx commit")
		env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 4*time.Hour)
		if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); err != nil {
			t.Fatalf("admit: %v", err)
		}

		h.armCrashAt("open_before_tx_commit")
		if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true}); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}

		h.reopen(true)
		item, err := h.svc.GetInboxItem(ctx, env.EnvelopeID)
		if err != nil || item.State != policy.DecisionReceived || item.LogicalOpenCount != 0 || item.Revision != 0 {
			t.Fatalf("item should remain cleanly unopened after pre-commit crash: %+v err=%v", item, err)
		}
		var replayCnt, reviewCnt int
		_ = h.svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM replay_claims`).Scan(&replayCnt)
		_ = h.svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM local_review_copies`).Scan(&reviewCnt)
		if replayCnt != 0 || reviewCnt != 0 {
			t.Fatalf("partial state leaked on pre-commit crash: replay=%d review=%d", replayCnt, reviewCnt)
		}

		// Retrying open succeeds cleanly with exactly 1 logical open.
		openRes, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true})
		if err != nil || !openRes.ConsumedOriginal || openRes.Item.LogicalOpenCount != 1 {
			t.Fatalf("recovery open = (%+v, %v)", openRes, err)
		}
	})

	// Boundary 2B: crash AFTER single-tx open commit, BEFORE checkpoint/return.
	t.Run("after_tx_commit_before_checkpoint", func(t *testing.T) {
		h := newTestHarness(t, true)
		inv := sampleReproduceInvitation(t, "work-crash-open-2b", "crash after open tx commit")
		env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 4*time.Hour)
		if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); err != nil {
			t.Fatalf("admit: %v", err)
		}

		h.armCrashAt("open_after_tx_commit_before_checkpoint")
		if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true}); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}

		h.reopen(true)
		st, err := h.svc.Status(ctx)
		if err != nil || st.ReviewOnlyMode {
			t.Fatalf("forward crash wrongly entered review-only: %+v err=%v", st, err)
		}

		// Retrying open serves from durable sealed local review copy without re-consuming original!
		openRes, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true})
		if err != nil || openRes.ConsumedOriginal || !openRes.FromReviewCopy || openRes.Item.LogicalOpenCount != 1 || openRes.Item.Revision != 1 {
			t.Fatalf("post-commit recovery open = (%+v, %v)", openRes, err)
		}
		if openRes.Opened.Invitation.Summary != "crash after open tx commit" {
			t.Fatalf("unexpected invitation summary after recovery: %q", openRes.Opened.Invitation.Summary)
		}
	})
}

func TestCrashRecoveryDecisionAndOutboxBoundaries(t *testing.T) {
	ctx := context.Background()

	// Boundary 3A: crash after writing reply spool file, BEFORE CAS decision commit.
	t.Run("decide_after_reply_spool_before_db", func(t *testing.T) {
		h := newTestHarness(t, true)
		inv := sampleReproduceInvitation(t, "work-crash-dec-3a", "crash before decide commit")
		env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 4*time.Hour)
		if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); err != nil {
			t.Fatalf("admit: %v", err)
		}
		if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true}); err != nil {
			t.Fatalf("open: %v", err)
		}

		decReq := DecisionRequest{
			EnvelopeID:       env.EnvelopeID,
			TargetState:      policy.DecisionAcceptedOffline,
			ExpectedRevision: 1,
			RequestID:        "req-dec-3a",
			ActorIsHuman:     true,
			OperationBinding: &OperationBinding{
				WorkflowKind:     "speculum_verify",
				InputDigestsHash: sha256Domain("in", "3a"),
				PolicyRevision:   "pol-1",
			},
			ReplyIntent: &ReplyIntentInput{
				RouteID:            RouteDirectSSH,
				Decision:           "accept",
				ReplyPolicyEnabled: true,
				EnqueueImmediately: true,
			},
		}

		h.armCrashAt("decide_after_reply_spool_before_db")
		if _, err := h.svc.DecideInvitation(ctx, decReq); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}

		h.reopen(true)
		rep, err := h.svc.ReconcileOnce(ctx)
		if err != nil {
			t.Fatalf("ReconcileOnce: %v", err)
		}
		if rep.OrphanOutboxFilesCleaned != 1 {
			t.Fatalf("expected 1 orphan reply outbox file cleaned, got %d", rep.OrphanOutboxFilesCleaned)
		}
		// Retry with same RequestID + ExpectedRevision=1 succeeds cleanly!
		res, err := h.svc.DecideInvitation(ctx, decReq)
		if err != nil || res.IdempotentReplay || res.Item.State != policy.DecisionAcceptedOffline || res.Operation == nil || res.OutboxItem == nil {
			t.Fatalf("recovery decide = (%+v, %v)", res, err)
		}
	})

	// Boundary 3B: crash AFTER CAS decision commit, BEFORE checkpoint.
	t.Run("decide_after_db_before_checkpoint", func(t *testing.T) {
		h := newTestHarness(t, true)
		inv := sampleReproduceInvitation(t, "work-crash-dec-3b", "crash after decide commit")
		env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 4*time.Hour)
		if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); err != nil {
			t.Fatalf("admit: %v", err)
		}
		if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true}); err != nil {
			t.Fatalf("open: %v", err)
		}

		decReq := DecisionRequest{
			EnvelopeID:       env.EnvelopeID,
			TargetState:      policy.DecisionAcceptedOffline,
			ExpectedRevision: 1,
			RequestID:        "req-dec-3b",
			ActorIsHuman:     true,
			OperationBinding: &OperationBinding{
				WorkflowKind:     "speculum_verify",
				InputDigestsHash: sha256Domain("in", "3b"),
				PolicyRevision:   "pol-1",
			},
			ReplyIntent: &ReplyIntentInput{
				RouteID:            RouteDirectSSH,
				Decision:           "accept",
				ReplyPolicyEnabled: true,
				EnqueueImmediately: true,
			},
		}

		h.armCrashAt("decide_after_db_before_checkpoint")
		if _, err := h.svc.DecideInvitation(ctx, decReq); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}

		h.reopen(true)
		// Retrying same request_id returns idempotent replay with exact durable operation & outbox!
		res, err := h.svc.DecideInvitation(ctx, decReq)
		if err != nil || !res.IdempotentReplay || res.Item.State != policy.DecisionAcceptedOffline || res.Operation == nil || res.OutboxItem == nil {
			t.Fatalf("post-commit recovery decide = (%+v, %v)", res, err)
		}
	})

	// Boundary 4: crash during outbox enqueue and in-flight transferring!
	t.Run("outbox_boundaries_and_transferring_recovery", func(t *testing.T) {
		h := newTestHarness(t, true)
		enqReq := EnqueueRequest{
			ContactID:  "alice",
			Invitation: sampleReproduceInvitation(t, "work-crash-ob-4", "outbox crash recovery"),
			RequestID:  "req-ob-4",
		}

		// 4A: crash after outbox spool write before DB commit.
		h.armCrashAt("outbox_after_spool_before_db")
		if _, err := h.svc.EnqueueOutbox(ctx, enqReq); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}
		h.reopen(true)
		rep, err := h.svc.ReconcileOnce(ctx)
		if err != nil || rep.OrphanOutboxFilesCleaned != 1 {
			t.Fatalf("reconcile orphan outbox = (%+v, %v)", rep, err)
		}

		// 4B: crash after outbox DB commit before checkpoint.
		h.armCrashAt("outbox_after_db_before_checkpoint")
		if _, err := h.svc.EnqueueOutbox(ctx, enqReq); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}
		h.reopen(true)
		ob, err := h.svc.EnqueueOutbox(ctx, enqReq) // idempotent replay by RequestID!
		if err != nil || ob.State != policy.OutboxQueued {
			t.Fatalf("recovered outbox = (%+v, %v)", ob, err)
		}

		// 4C: crash after moving to transferring (in-flight).
		h.armCrashAt("outbox_after_transferring_before_send")
		if _, _, err := h.svc.BeginOutboxTransfer(ctx, ob.OutboxID, ob.Revision); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}
		h.reopen(true)
		recRep, err := h.svc.ReconcileOnce(ctx)
		if err != nil || recRep.RecoveredTransferringCount != 1 {
			t.Fatalf("expected 1 interrupted transfer moved to delivery_uncertain: (%+v, %v)", recRep, err)
		}
		obAfter, err := h.svc.GetOutboxItem(ctx, ob.OutboxID)
		if err != nil || obAfter.State != policy.OutboxDeliveryUncertain {
			t.Fatalf("expected delivery_uncertain after crash recovery, got %+v err=%v", obAfter, err)
		}
	})
}

func TestTombstoneRetentionAndClockRollbackPruningPause(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)
	h.tombstoneW = 2 * time.Hour
	h.reopen(true)

	inv := sampleReproduceInvitation(t, "work-tombstone-1", "tombstone retention test")
	env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{}); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env.EnvelopeID, ActorIsHuman: true}); err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       env.EnvelopeID,
		TargetState:      policy.DecisionDeclined,
		ExpectedRevision: 1,
		RequestID:        "dec-tomb-1",
		ActorIsHuman:     true,
	}); err != nil {
		t.Fatalf("decline: %v", err)
	}

	// Advance 90m (past envelope 1h expiry, still inside 2h retention window): tombstones retained.
	h.clock.Advance(90 * time.Minute)
	rep1, err := h.svc.ReconcileOnce(ctx)
	if err != nil || rep1.TombstonesPruned != 0 || rep1.ReplayClaimsPruned != 0 {
		t.Fatalf("should retain tombstones within window: (%+v, %v)", rep1, err)
	}

	// Simulate clock rollback: move clock backwards by 30m -> pruning MUST pause!
	highWater := h.clock.Now()
	h.clock.Set(highWater.Add(-30 * time.Minute))
	repRB, err := h.svc.ReconcileOnce(ctx)
	if err != nil || !repRB.PruningPausedClockRollback || repRB.TombstonesPruned != 0 || repRB.ReplayClaimsPruned != 0 {
		t.Fatalf("clock rollback must pause pruning: (%+v, %v)", repRB, err)
	}
	if h.svc.Metrics().PrunePausedClockRollbackTotal < 1 {
		t.Fatalf("expected PrunePausedClockRollbackTotal >= 1")
	}
	// New admissions also denied during clock rollback.
	invRB := sampleReproduceInvitation(t, "work-rb-blocked", "blocked on clock rollback")
	_, rawRB := sealInvitation(t, h.alice, h.bob.Public, invRB, h.clock.Now(), 2*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, rawRB, AdmitOptions{}); !errors.Is(err, ErrClockRollback) {
		t.Fatalf("admit during clock rollback err = %v, want ErrClockRollback", err)
	}

	// Advance clock forward past high-water AND past retain_until -> pruning resumes cleanly.
	h.clock.Set(highWater.Add(4 * time.Hour))
	rep2, err := h.svc.ReconcileOnce(ctx)
	if err != nil || rep2.PruningPausedClockRollback || rep2.TombstonesPruned != 1 || rep2.ReplayClaimsPruned != 1 {
		t.Fatalf("expected tombstones and replay claims pruned after retention: (%+v, %v)", rep2, err)
	}
}

func TestBackupRestoreForcesReviewOnlyModeUntilReconciled(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true)

	// Admit item #1 and checkpoint SQLite cleanly before taking backup snapshot.
	inv1 := sampleReproduceInvitation(t, "work-backup-1", "before backup snapshot")
	env1, raw1 := sealInvitation(t, h.alice, h.bob.Public, inv1, h.clock.Now(), 6*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw1, AdmitOptions{}); err != nil {
		t.Fatalf("admit 1: %v", err)
	}
	if err := h.svc.Close(); err != nil {
		t.Fatalf("close before backup: %v", err)
	}
	h.svc = nil

	dbPath := filepath.Join(h.spoolDir, defaultDBFileName)
	backupBytes, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read db backup: %v", err)
	}

	// Reopen and advance state further (updates external service checkpoint beyond backup state_seq).
	h.reopen(true)
	inv2 := sampleReproduceInvitation(t, "work-backup-2", "after backup snapshot")
	_, raw2 := sealInvitation(t, h.alice, h.bob.Public, inv2, h.clock.Now(), 6*time.Hour)
	if _, err := h.svc.AdmitEnvelopeBytes(ctx, raw2, AdmitOptions{}); err != nil {
		t.Fatalf("admit 2: %v", err)
	}
	if err := h.svc.Close(); err != nil {
		t.Fatalf("close before restore: %v", err)
	}
	h.svc = nil

	// Restore older SQLite backup (removing WAL/SHM sidecars while keeping newer external checkpoint).
	_ = os.Remove(dbPath + "-wal")
	_ = os.Remove(dbPath + "-shm")
	if err := os.WriteFile(dbPath, backupBytes, 0o600); err != nil {
		t.Fatalf("restore db backup: %v", err)
	}

	// Reopen: MUST automatically enter review-only mode!
	h.reopen(true)
	st, err := h.svc.Status(ctx)
	if err != nil || !st.ReviewOnlyMode || st.ReviewOnlyReason != "backup_restore_detected" {
		t.Fatalf("expected backup_restore_detected review-only mode, got %+v err=%v", st, err)
	}

	// Opening for human review IS allowed in review-only mode.
	openRes, err := h.svc.OpenInvitation(ctx, OpenRequest{EnvelopeID: env1.EnvelopeID, ActorIsHuman: true})
	if err != nil || openRes.Opened.Invitation.WorkRef != "work-backup-1" {
		t.Fatalf("open in review-only mode failed: (%+v, %v)", openRes, err)
	}

	// Committing accept and outbound enqueue MUST be blocked in review-only mode!
	if _, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       env1.EnvelopeID,
		TargetState:      policy.DecisionAcceptedOffline,
		ExpectedRevision: 1,
		RequestID:        "req-blocked-ro",
		ActorIsHuman:     true,
		OperationBinding: &OperationBinding{
			WorkflowKind:     "speculum_verify",
			InputDigestsHash: sha256Domain("in", "ro"),
			PolicyRevision:   "pol-1",
		},
	}); !errors.Is(err, ErrReviewOnlyMode) {
		t.Fatalf("accept in review-only err = %v, want ErrReviewOnlyMode", err)
	}
	if _, err := h.svc.EnqueueOutbox(ctx, EnqueueRequest{ContactID: "alice", Invitation: inv1}); !errors.Is(err, ErrReviewOnlyMode) {
		t.Fatalf("outbox in review-only err = %v, want ErrReviewOnlyMode", err)
	}

	// Complete operator reconciliation -> review-only mode clears and commits work again!
	if err := h.svc.CompleteBackupReconciliation(ctx, "op-bob", "verified trust and ledger"); err != nil {
		t.Fatalf("CompleteBackupReconciliation: %v", err)
	}
	stAfter, err := h.svc.Status(ctx)
	if err != nil || stAfter.ReviewOnlyMode {
		t.Fatalf("expected review-only cleared, got %+v err=%v", stAfter, err)
	}
	if _, err := h.svc.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       env1.EnvelopeID,
		TargetState:      policy.DecisionAcceptedOffline,
		ExpectedRevision: 1,
		RequestID:        "req-after-ro",
		ActorIsHuman:     true,
		OperationBinding: &OperationBinding{
			WorkflowKind:     "speculum_verify",
			InputDigestsHash: sha256Domain("in", "ro"),
			PolicyRevision:   "pol-1",
		},
	}); err != nil {
		t.Fatalf("accept after reconciliation failed: %v", err)
	}
}

func TestWatcherBoundedScanQuarantineAndGracefulLifecycle(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, true, policy.PilotConfig{
		ContactCap:           100,
		ContactReserved:      10,
		GlobalCap:            1000,
		GlobalReserved:       100,
		ScanBatchLimit:       50,
		ReconcileIntervalSec: 1,
	})

	inDir := filepath.Join(h.spoolDir, incomingDirName)

	// Drop 52 valid envelopes + 2 malformed/oversized files into incoming/.
	if err := os.WriteFile(filepath.Join(inDir, "000-bad-json.posta.json"), []byte("{corrupt"), 0o600); err != nil {
		t.Fatalf("write bad json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(inDir, "001-junk.txt"), []byte("not an envelope"), 0o600); err != nil {
		t.Fatalf("write junk: %v", err)
	}
	for i := 0; i < 52; i++ {
		inv := sampleReproduceInvitation(t, fmt.Sprintf("work-scan-%02d", i), "watcher bounded scan")
		env, raw := sealInvitation(t, h.alice, h.bob.Public, inv, h.clock.Now(), 4*time.Hour)
		if err := os.WriteFile(filepath.Join(inDir, env.EnvelopeID+envelopeFileSuffix), raw, 0o600); err != nil {
			t.Fatalf("write valid %d: %v", i, err)
		}
	}

	// First scan MUST cap at 50 files, quarantine the 2 bad files, and admit 48 valid ones.
	rep1, err := h.svc.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce 1: %v", err)
	}
	if rep1.ScannedFiles != 50 || rep1.QuarantinedCount != 2 || rep1.AdmittedCount != 48 {
		t.Fatalf("scan 1 = %+v, want scanned=50 quarantined=2 admitted=48", rep1)
	}

	// Second scan admits the remaining 4 valid files.
	rep2, err := h.svc.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce 2: %v", err)
	}
	if rep2.ScannedFiles != 4 || rep2.AdmittedCount != 4 || rep2.QuarantinedCount != 0 {
		t.Fatalf("scan 2 = %+v, want scanned=4 admitted=4 quarantined=0", rep2)
	}

	// Exercise Watcher.Start + NotifyHint + Stop lifecycle cleanly under -race.
	w := NewWatcher(h.svc)
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Watcher.Start: %v", err)
	}
	w.NotifyHint()
	time.Sleep(25 * time.Millisecond)
	w.Stop()
}
