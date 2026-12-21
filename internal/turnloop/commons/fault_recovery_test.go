package commons

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestRestartStaleEpochReconciliationAndReboot(t *testing.T) {
	ctx := context.Background()

	t.Run("crash_after_grant_before_authorize_start_stale_epoch_rejected", func(t *testing.T) {
		clk := testClock()
		cfg := newTestConfig(t, clk, "pool-rec-1", "inc-01", 4000, 8192)
		svc1, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open 1: %v", err)
		}

		req := makeTaskReq(clk, "pool-rec-1", "inc-01", "runner-a", "root-a", "swarm-a", "inv-before-start", 1, 2000, 4096, 60*time.Second)
		sub, err := svc1.Submit(ctx, req)
		if err != nil || sub.State != contract.ExecHeld || sub.Grant == nil {
			t.Fatalf("Submit: %+v err=%v", sub, err)
		}
		grant1 := *sub.Grant

		sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
		if _, err := sup.PrepareScope(ctx, grant1); err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}

		// Owner crashes BEFORE AuthorizeStart; new owner restarts at epoch 2.
		if err := svc1.Close(); err != nil {
			t.Fatalf("Close 1: %v", err)
		}
		svc2, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open 2: %v", err)
		}
		defer svc2.Close()

		if svc2.OwnerEpoch() != 2 {
			t.Fatalf("expected owner epoch 2 after restart, got %d", svc2.OwnerEpoch())
		}

		// New admissions blocked until Reconcile completes.
		reqBlocked := makeTaskReq(clk, "pool-rec-1", "inc-01", "runner-b", "root-b", "swarm-b", "inv-new", 1, 1000, 2048, 60*time.Second)
		if _, err := svc2.Submit(ctx, reqBlocked); !errors.Is(err, ErrReconcileRequired) {
			t.Fatalf("expected ErrReconcileRequired before reconcile, got %v", err)
		}

		// Delayed epoch-1 AuthorizeStart MUST be rejected even after reconcile (or before).
		if _, err := svc2.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
			Caller:        contract.CallerSupervisor,
			Key:           grant1.Key,
			OwnerEpoch:    1,
			ReservationID: grant1.ReservationID,
			FenceToken:    grant1.FenceToken,
			ScopeName:     grant1.ScopeName,
			BootID:        grant1.BootID,
		}); !errors.Is(err, ErrReconcileRequired) && !errors.Is(err, contract.ErrStaleAuthority) {
			t.Fatalf("expected rejection of stale epoch-1 start, got %v", err)
		}

		rep, err := svc2.Reconcile(ctx, sup)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if len(rep.SealedNoStart) != 1 || rep.PoolCordoned {
			t.Fatalf("expected 1 sealed no-start and uncordoned pool, got %+v", rep)
		}
		if sup.LaunchCount(grant1.Key) != 0 {
			t.Fatalf("expected 0 physical launches after pre-start crash, got %d", sup.LaunchCount(grant1.Key))
		}

		// Stale epoch-1 AuthorizeStart after reconciliation still fails closed!
		if _, err := svc2.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
			Caller:        contract.CallerSupervisor,
			Key:           grant1.Key,
			OwnerEpoch:    1,
			ReservationID: grant1.ReservationID,
			FenceToken:    grant1.FenceToken,
			ScopeName:     grant1.ScopeName,
			BootID:        grant1.BootID,
		}); !errors.Is(err, contract.ErrStaleAuthority) {
			t.Fatalf("expected ErrStaleAuthority on stale epoch start, got %v", err)
		}

		// Pool now accepts new work and full 4000m/8192MiB capacity is reclaimed.
		subNew, err := svc2.Submit(ctx, reqBlocked)
		if err != nil || subNew.State != contract.ExecHeld || subNew.Grant == nil || subNew.Grant.OwnerEpoch != 2 {
			t.Fatalf("post-reconcile submit failed: %+v err=%v", subNew, err)
		}
	})

	t.Run("crash_after_authorize_start_escaped_cleanup_quarantine_and_recovery", func(t *testing.T) {
		clk := testClock()
		cfg := newTestConfig(t, clk, "pool-rec-2", "inc-01", 4000, 8192)
		svc1, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open 1: %v", err)
		}

		req := makeTaskReq(clk, "pool-rec-2", "inc-01", "runner-a", "root-a", "swarm-a", "inv-after-start", 1, 3000, 6144, 60*time.Second)
		sub, err := svc1.Submit(ctx, req)
		if err != nil || sub.Grant == nil {
			t.Fatalf("Submit: %+v err=%v", sub, err)
		}
		grant1 := *sub.Grant

		sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{
			CrashAfterLaunchBeforeAck: true,
			EscapeCleanupProcs:        2,
		})
		scope1, err := sup.PrepareScope(ctx, grant1)
		if err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}
		auth, err := svc1.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
			Caller:        contract.CallerSupervisor,
			Key:           grant1.Key,
			OwnerEpoch:    grant1.OwnerEpoch,
			ReservationID: grant1.ReservationID,
			FenceToken:    grant1.FenceToken,
			ScopeName:     grant1.ScopeName,
			BootID:        clk.BootID(),
		})
		if err != nil || !auth.Authorized {
			t.Fatalf("AuthorizeStart: %+v err=%v", auth, err)
		}
		// Supervisor starts process then crashes before acking ReportScopeState!
		if _, err := sup.Launch(ctx, scope1, auth); !errors.Is(err, contract.ErrOwnerUnavailable) {
			t.Fatalf("expected CrashAfterLaunchBeforeAck, got %v", err)
		}

		// Owner restarts with cfg.Supervisor attached -> automatic reconciliation runs!
		if err := svc1.Close(); err != nil {
			t.Fatalf("Close 1: %v", err)
		}
		cfg2 := cfg
		cfg2.Supervisor = sup
		svc2, err := Open(ctx, cfg2)
		if err != nil {
			t.Fatalf("Open 2 with supervisor: %v", err)
		}
		defer svc2.Close()

		// Escaped processes MUST quarantine the hold and KEEP its 3000m/6144MiB blocked!
		st, err := svc2.Status(ctx)
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if st.QuarantinedCount != 1 || st.Capacity.Free.CPUMilli != 1000 {
			t.Fatalf("expected 1 quarantined hold blocking 3000m (free=1000m), got quarantined=%d free=%+v", st.QuarantinedCount, st.Capacity.Free)
		}

		// Request needing 2000m stays queued (no overcommit while quarantined!).
		req2 := makeTaskReq(clk, "pool-rec-2", "inc-01", "runner-b", "root-b", "swarm-b", "inv-wait-q", 1, 2000, 4096, 60*time.Second)
		sub2, err := svc2.Submit(ctx, req2)
		if err != nil || sub2.State != contract.ExecQueued || sub2.Grant != nil {
			t.Fatalf("expected req2 queued while quarantined hold retains capacity, got %+v err=%v", sub2, err)
		}

		// Once escaped processes terminate, Reconcile closes quarantined -> closed and admits req2!
		sup.SetFaults(contract.SupervisorFaults{EscapeCleanupProcs: 0})
		rep, err := svc2.Reconcile(ctx, sup)
		if err != nil || len(rep.DrainedAndClosed) != 1 {
			t.Fatalf("expected quarantined hold drained & closed on second reconcile, got %+v err=%v", rep, err)
		}
		exec1, _, err := svc2.GetExecution(ctx, grant1.Key)
		if err != nil || exec1.State != contract.ExecClosed || exec1.TerminalReceipt == nil || exec1.TerminalReceipt.TerminationReason != contract.TerminationResultUnknown {
			t.Fatalf("expected result_unknown terminal receipt after crash, got %+v err=%v", exec1, err)
		}
		exec2, _, err := svc2.GetExecution(ctx, req2.Key)
		if err != nil || exec2.State != contract.ExecHeld || exec2.Grant == nil {
			t.Fatalf("expected req2 admitted after quarantine cleared, got %+v err=%v", exec2, err)
		}
		if sup.LaunchCount(grant1.Key) != 1 {
			t.Fatalf("at-most-once violation: launch count=%d", sup.LaunchCount(grant1.Key))
		}
	})

	t.Run("unknown_orphan_scope_cordons_pool_fail_closed", func(t *testing.T) {
		clk := testClock()
		cfg := newTestConfig(t, clk, "pool-orphan-1", "inc-01", 4000, 8192)
		sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
		sup.InjectUnrecognizedScope("nectere-lease-ffffffffffffffffffffffffffffffff.service", clk.BootID(), 1)
		cfg.Supervisor = sup

		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open should stay available for inspection when cordoned: %v", err)
		}
		defer svc.Close()

		st, err := svc.Status(ctx)
		if err != nil || !st.Capacity.Cordoned || st.Capacity.CordonReason != contract.ReasonPoolCordoned {
			t.Fatalf("expected cordoned pool on orphan scope, got %+v err=%v", st, err)
		}
		req := makeTaskReq(clk, "pool-orphan-1", "inc-01", "runner-a", "root-a", "swarm-a", "inv-blocked", 1, 1000, 2048, 60*time.Second)
		if _, err := svc.Submit(ctx, req); !errors.Is(err, contract.ErrPoolCordoned) {
			t.Fatalf("expected ErrPoolCordoned on submit, got %v", err)
		}
	})

	t.Run("clock_jump_suspend_expiry_and_reboot_invalidation", func(t *testing.T) {
		clk := testClock()
		cfg := newTestConfig(t, clk, "pool-boot-1", "inc-01", 4000, 8192)
		cfg.StartWindow = 30 * time.Second
		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}

		req := makeTaskReq(clk, "pool-boot-1", "inc-01", "runner-a", "root-a", "swarm-a", "inv-clk", 1, 1000, 2048, 120*time.Second)
		sub, err := svc.Submit(ctx, req)
		if err != nil || sub.Grant == nil {
			t.Fatalf("Submit: %+v err=%v", sub, err)
		}

		// Backward UTC jump does NOT defeat suspend-inclusive boot deadline!
		clk.JumpUTC(-30 * time.Minute)
		clk.AdvanceSuspend(40 * time.Second)
		if _, err := svc.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
			Caller:        contract.CallerSupervisor,
			Key:           sub.Grant.Key,
			OwnerEpoch:    sub.Grant.OwnerEpoch,
			ReservationID: sub.Grant.ReservationID,
			FenceToken:    sub.Grant.FenceToken,
			ScopeName:     sub.Grant.ScopeName,
			BootID:        clk.BootID(),
		}); !errors.Is(err, contract.ErrStaleAuthority) {
			t.Fatalf("suspend expiry should reject AuthorizeStart despite backward UTC jump, got %v", err)
		}

		// Reboot changes BootID; restart & reconcile must preserve record and invalidate old boot!
		if err := svc.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		clk.Reboot("boot-test-02", time.Date(2026, 12, 20, 12, 5, 0, 0, time.UTC))
		freshSup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
		svc2, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open after reboot: %v", err)
		}
		defer svc2.Close()
		rep, err := svc2.Reconcile(ctx, freshSup)
		if err != nil || !rep.RebootDetected || len(rep.SealedNoStart) != 1 || rep.PoolCordoned {
			t.Fatalf("expected reboot detected and clean reconciliation, got %+v err=%v", rep, err)
		}
	})
}

func TestStorageFailureOnBothSidesOfCommitVisibilityBoundary(t *testing.T) {
	ctx := context.Background()

	t.Run("failure_before_commit_rolls_back_and_cordons", func(t *testing.T) {
		clk := testClock()
		var failNext atomic.Bool
		cfg := newTestConfig(t, clk, "pool-fault-pre", "inc-01", 4000, 8192)
		cfg.FaultHooks = &FaultHooks{
			BeforeCommit: func(op string) error {
				if op == "admit" && failNext.Load() {
					return errors.New("simulated ENOSPC before commit")
				}
				return nil
			},
		}
		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer svc.Close()

		failNext.Store(true)
		req := makeTaskReq(clk, "pool-fault-pre", "inc-01", "runner-a", "root-a", "swarm-a", "inv-pre", 1, 1000, 2048, 60*time.Second)
		sub, err := svc.Submit(ctx, req)
		if !errors.Is(err, ErrStorageFailure) {
			t.Fatalf("expected ErrStorageFailure on pre-commit fault, got rec=%+v err=%v", sub, err)
		}

		// Status stays inspectable, reports cordoned, and Fabrica in-memory state was NOT mutated!
		st, err := svc.Status(ctx)
		if err != nil || !st.Capacity.Cordoned || st.HeldCount != 0 || st.Capacity.Used.CPUMilli != 0 {
			t.Fatalf("pre-commit fault must leave zero grants and cordon pool, got %+v err=%v", st, err)
		}
		charges, err := svc.ListCharges(ctx)
		if err != nil || len(charges) != 0 {
			t.Fatalf("pre-commit fault must leave zero charges, got %+v err=%v", charges, err)
		}

		// Clear storage fault and reconcile -> queued request admits cleanly once!
		failNext.Store(false)
		sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
		if _, err := svc.Reconcile(ctx, sup); err != nil {
			t.Fatalf("Reconcile after storage recovery: %v", err)
		}
		rec, found, err := svc.GetExecution(ctx, req.Key)
		if err != nil || !found || rec.State != contract.ExecHeld || rec.Grant == nil {
			t.Fatalf("expected queued job admitted cleanly after recovery, got %+v err=%v", rec, err)
		}
	})

	t.Run("failure_after_commit_before_publish_recovers_idempotently", func(t *testing.T) {
		clk := testClock()
		var failOnce atomic.Bool
		failOnce.Store(true)
		cfg := newTestConfig(t, clk, "pool-fault-post", "inc-01", 4000, 8192)
		cfg.FaultHooks = &FaultHooks{
			AfterCommitBeforePublish: func(op string) error {
				if op == "admit" && failOnce.CompareAndSwap(true, false) {
					return errors.New("simulated lost reply after commit")
				}
				return nil
			},
		}
		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer svc.Close()

		req := makeTaskReq(clk, "pool-fault-post", "inc-01", "runner-a", "root-a", "swarm-a", "inv-post", 1, 1000, 2048, 60*time.Second)
		_, err = svc.Submit(ctx, req)
		if !errors.Is(err, ErrStorageFailure) {
			t.Fatalf("expected post-commit simulated failure, got %v", err)
		}

		// Retry with identical key recovers the committed grant idempotently with single charge!
		retry, err := svc.Submit(ctx, req)
		if err != nil || retry.Status != contract.SubmitExisting || retry.State != contract.ExecHeld || retry.Grant == nil {
			t.Fatalf("retry after post-commit fault must return existing committed grant, got %+v err=%v", retry, err)
		}
		charges, err := svc.ListCharges(ctx)
		if err != nil || len(charges) != 1 || charges[0].ChargeCount != 1 {
			t.Fatalf("expected exactly 1 charge after lost-reply retry, got %+v err=%v", charges, err)
		}
	})

	t.Run("corrupt_persisted_fabrica_state_fails_closed_on_open", func(t *testing.T) {
		clk := testClock()
		cfg := newTestConfig(t, clk, "pool-corrupt", "inc-01", 4000, 8192)
		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		// Corrupt persisted fabrica_state_json with inconsistent total_spent.
		if _, err := svc.db.ExecContext(ctx, `UPDATE pool_meta SET fabrica_state_json = '{"schema":"fabrica/state/v1","inventory":{"machines":[{"id":"pool-corrupt","cpu_milli":4000,"memory_mib":8192}]},"total_spent":999}' WHERE id = 1`); err != nil {
			t.Fatalf("corrupt meta: %v", err)
		}
		if err := svc.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, err := Open(ctx, cfg); !errors.Is(err, ErrStorageFailure) || !errors.Is(err, fabrica.ErrCorruptState) {
			t.Fatalf("expected ErrStorageFailure/fabrica.ErrCorruptState on corrupt snapshot, got %v", err)
		}
	})
}

func TestBoundedStorageHighWaterOutboxGapAndIncarnationRotation(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	cfg := newTestConfig(t, clk, "pool-rot-1", "inc-01", 4000, 8192)
	cfg.StorageLimits = StorageLimits{
		MaxQueueDepth:           64,
		MaxFabricaSnapshotBytes: 1 << 20,
		MaxFabricaReservations:  2, // Hit high-water after 2 reservations.
		MaxOutboxEvents:         4, // Trigger outbox compaction + GapSnapshot.
		DedupeRetentionWindow:   1 * time.Hour,
	}

	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()
	sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})

	var keys []contract.ExecutionKey
	var grants []contract.ComputeGrant
	for i := 1; i <= 2; i++ {
		req := makeTaskReq(clk, "pool-rot-1", "inc-01", "runner-a", "root-a", "swarm-a", fmt.Sprintf("rot-%d", i), 1, 1000, 2048, 60*time.Second)
		sub, err := svc.Submit(ctx, req)
		if err != nil || sub.State != contract.ExecHeld || sub.Grant == nil {
			t.Fatalf("Submit %d failed: %+v err=%v", i, sub, err)
		}
		keys = append(keys, req.Key)
		grants = append(grants, *sub.Grant)
	}

	// 3rd request triggers MaxFabricaReservations high-water mark: admissions pause!
	req3 := makeTaskReq(clk, "pool-rot-1", "inc-01", "runner-a", "root-a", "swarm-a", "rot-3", 1, 1000, 2048, 60*time.Second)
	sub3, err := svc.Submit(ctx, req3)
	if err != nil {
		t.Fatalf("Submit 3 should queue before hitting high-water during admit: %v", err)
	}
	if sub3.State != contract.ExecQueued || sub3.Grant != nil {
		t.Fatalf("3rd reservation should pause at high-water mark, got %+v", sub3)
	}
	stats, err := svc.StorageStats(ctx)
	if err != nil || !stats.HighWaterReached {
		t.Fatalf("expected HighWaterReached=true, got %+v err=%v", stats, err)
	}

	// 4th submit rejected cleanly with ErrStorageHighWater while space stays reserved for closes!
	req4 := makeTaskReq(clk, "pool-rot-1", "inc-01", "runner-a", "root-a", "swarm-a", "rot-4", 1, 1000, 2048, 60*time.Second)
	if _, err := svc.Submit(ctx, req4); !errors.Is(err, ErrStorageHighWater) {
		t.Fatalf("expected ErrStorageHighWater on new submit, got %v", err)
	}

	// Rotation MUST fail while active or queued executions remain.
	if _, err := svc.RotateIncarnation(ctx, "inc-02"); !errors.Is(err, ErrNotDrained) {
		t.Fatalf("expected ErrNotDrained while pool has active/queued work, got %v", err)
	}

	// Cancel queued req3 and close both held grants (closes ALWAYS succeed even at high-water!).
	if _, err := svc.Cancel(ctx, req3.Key.Authority, req3.Key, contract.ReasonOK); err != nil {
		t.Fatalf("Cancel req3: %v", err)
	}
	for i, g := range grants {
		sc, err := sup.PrepareScope(ctx, g)
		if err != nil {
			t.Fatalf("PrepareScope %d: %v", i, err)
		}
		ev, err := sup.SealAndDrain(ctx, sc, contract.TerminationSucceeded)
		if err != nil {
			t.Fatalf("SealAndDrain %d: %v", i, err)
		}
		if _, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
			Caller:            contract.CallerSupervisor,
			Key:               keys[i],
			OwnerEpoch:        g.OwnerEpoch,
			ReservationID:     g.ReservationID,
			FenceToken:        g.FenceToken,
			TerminationReason: contract.TerminationSucceeded,
			Disposition:       contract.ReasonOK,
			ScopeEvidence:     &ev,
		}); err != nil {
			t.Fatalf("CloseHold %d must succeed at high-water: %v", i, err)
		}
	}

	// Watch from seq=1 after >4 events must return a GapSnapshot!
	batch, err := svc.Watch(ctx, "pool-rot-1", 1)
	if err != nil || batch.GapSnapshot == nil || batch.NextSeq == 0 {
		t.Fatalf("expected GapSnapshot on pruned watch cursor, got %+v err=%v", batch, err)
	}

	// Drain complete -> RotateIncarnation succeeds, archives sealed state, clears high-water, retains in-window dedupe!
	rot, err := svc.RotateIncarnation(ctx, "inc-02")
	if err != nil {
		t.Fatalf("RotateIncarnation: %v", err)
	}
	if rot.OldIncarnation != "inc-01" || rot.NewIncarnation != "inc-02" || rot.ArchivedReservations != 2 || rot.RetainedDedupeKeys != 3 || rot.ArchivedStateSHA256 == "" {
		t.Fatalf("unexpected rotation result: %+v", rot)
	}

	statsAfter, err := svc.StorageStats(ctx)
	if err != nil || statsAfter.HighWaterReached || statsAfter.FabricaReservations != 0 || statsAfter.ArchiveCount != 1 {
		t.Fatalf("unexpected post-rotation stats: %+v err=%v", statsAfter, err)
	}

	// Old incarnation new submit rejected; old terminal key replay STILL returns SubmitExisting!
	staleNew := makeTaskReq(clk, "pool-rot-1", "inc-01", "runner-a", "root-a", "swarm-a", "rot-stale-new", 1, 1000, 2048, 60*time.Second)
	if _, err := svc.Submit(ctx, staleNew); !errors.Is(err, ErrIncarnationMismatch) {
		t.Fatalf("expected ErrIncarnationMismatch for stale incarnation submit, got %v", err)
	}
	replayOld := makeTaskReq(clk, "pool-rot-1", "inc-01", "runner-a", "root-a", "swarm-a", "rot-1", 1, 1000, 2048, 60*time.Second)
	if repSub, err := svc.Submit(ctx, replayOld); err != nil || repSub.Status != contract.SubmitExisting || repSub.State != contract.ExecClosed {
		t.Fatalf("expected retained in-window dedupe replay after rotation, got %+v err=%v", repSub, err)
	}

	// New incarnation admits fresh work cleanly with strictly monotonic fence token > prior incarnation!
	freshReq := makeTaskReq(clk, "pool-rot-1", "inc-02", "runner-a", "root-a", "swarm-a", "rot-inc2-1", 1, 1000, 2048, 60*time.Second)
	freshSub, err := svc.Submit(ctx, freshReq)
	if err != nil || freshSub.State != contract.ExecHeld || freshSub.Grant == nil {
		t.Fatalf("expected fresh inc-02 submit to succeed, got %+v err=%v", freshSub, err)
	}
	if freshSub.Grant.FenceToken <= 2 {
		t.Fatalf("expected strictly monotonic fence token > 2 after rotation, got %d", freshSub.Grant.FenceToken)
	}

	// Close fresh inc-02 job, advance past DedupeRetentionWindow, rotate to inc-03 -> expired dedupe records pruned!
	scFresh, err := sup.PrepareScope(ctx, *freshSub.Grant)
	if err != nil {
		t.Fatalf("PrepareScope fresh: %v", err)
	}
	evFresh, err := sup.SealAndDrain(ctx, scFresh, contract.TerminationSucceeded)
	if err != nil {
		t.Fatalf("SealAndDrain fresh: %v", err)
	}
	if _, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
		Caller: contract.CallerSupervisor, Key: freshReq.Key, OwnerEpoch: freshSub.Grant.OwnerEpoch,
		ReservationID: freshSub.Grant.ReservationID, FenceToken: freshSub.Grant.FenceToken,
		TerminationReason: contract.TerminationSucceeded, Disposition: contract.ReasonOK,
		ScopeEvidence: &evFresh,
	}); err != nil {
		t.Fatalf("CloseHold fresh: %v", err)
	}
	clk.Advance(2 * time.Hour)
	rot2, err := svc.RotateIncarnation(ctx, "inc-03")
	if err != nil {
		t.Fatalf("second RotateIncarnation: %v", err)
	}
	if rot2.PrunedDedupeKeys != 4 || rot2.RetainedDedupeKeys != 0 {
		t.Fatalf("expected all 4 expired dedupe keys pruned after retention window, got %+v", rot2)
	}

	// Reopening rotated pool with AllowExistingIncarnation adopts inc-03 cleanly.
	if err := svc.Close(); err != nil {
		t.Fatalf("Close before reopen: %v", err)
	}
	reopenCfg := cfg
	reopenCfg.PoolIncarnation = ""
	reopenCfg.AllowExistingIncarnation = true
	svcReopen, err := Open(ctx, reopenCfg)
	if err != nil {
		t.Fatalf("Reopen rotated pool: %v", err)
	}
	defer svcReopen.Close()
	if svcReopen.PoolIncarnation() != "inc-03" {
		t.Fatalf("expected reopened incarnation inc-03, got %q", svcReopen.PoolIncarnation())
	}
}

func TestRealSQLiteWriteErrorStorageFailure(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	cfg := newTestConfig(t, clk, "pool-sqlite-err", "inc-01", 4000, 8192)
	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	// Install a real SQLite BEFORE INSERT ABORT trigger on charges to simulate
	// a real database I/O / disk failure inside SQLite during admission!
	if _, err := svc.db.ExecContext(ctx, `
		CREATE TRIGGER fail_charges_io BEFORE INSERT ON charges
		BEGIN
			SELECT RAISE(ABORT, 'simulated sqlite disk full');
		END;
	`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}

	req := makeTaskReq(clk, "pool-sqlite-err", "inc-01", "runner-a", "root-a", "swarm-a", "inv-io-1", 1, 1000, 2048, 60*time.Second)
	_, err = svc.Submit(ctx, req)
	if !errors.Is(err, ErrStorageFailure) {
		t.Fatalf("expected ErrStorageFailure from real SQLite abort, got %v", err)
	}
	// Verify in-memory Fabrica scheduler was NOT mutated and zero charges were written.
	st, err := svc.Status(ctx)
	if err != nil || st.HeldCount != 0 || st.Capacity.Used.CPUMilli != 0 {
		t.Fatalf("real SQLite write failure must not leak in-memory grant: %+v err=%v", st, err)
	}
	charges, err := svc.ListCharges(ctx)
	if err != nil || len(charges) != 0 {
		t.Fatalf("expected zero charges after SQLite rollback, got %+v err=%v", charges, err)
	}

	// Remove fault trigger and verify AdmitNext recovers cleanly.
	if _, err := svc.db.ExecContext(ctx, `DROP TRIGGER fail_charges_io`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
	grants, err := svc.AdmitNext(ctx)
	if err != nil || len(grants) != 1 {
		t.Fatalf("expected clean AdmitNext recovery after SQLite fault cleared, got grants=%d err=%v", len(grants), err)
	}
}

func TestConcurrentCancelVsAuthorizeStartSerialized(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	cfg := newTestConfig(t, clk, "pool-race-cs", "inc-01", 8000, 16384)
	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
	for iter := 0; iter < 32; iter++ {
		req := makeTaskReq(clk, "pool-race-cs", "inc-01", "runner-a", "root-a", "swarm-a", fmt.Sprintf("race-%02d", iter), 1, 1000, 2048, 60*time.Second)
		sub, err := svc.Submit(ctx, req)
		if err != nil || sub.Grant == nil {
			t.Fatalf("iter %d Submit: %+v err=%v", iter, sub, err)
		}
		g := *sub.Grant
		sc, err := sup.PrepareScope(ctx, g)
		if err != nil {
			t.Fatalf("iter %d PrepareScope: %v", iter, err)
		}

		barrier := make(chan struct{})
		var (
			wg        sync.WaitGroup
			authRes   contract.StartAuthorization
			authErr   error
			cancelRes contract.CancelReceipt
			cancelErr error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-barrier
			authRes, authErr = svc.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
				Caller:        contract.CallerSupervisor,
				Key:           g.Key,
				OwnerEpoch:    g.OwnerEpoch,
				ReservationID: g.ReservationID,
				FenceToken:    g.FenceToken,
				ScopeName:     g.ScopeName,
				BootID:        clk.BootID(),
			})
		}()
		go func() {
			defer wg.Done()
			<-barrier
			cancelRes, cancelErr = svc.Cancel(ctx, req.Key.Authority, g.Key, contract.ReasonSponsorRevoked)
		}()
		close(barrier)
		wg.Wait()

		if cancelErr != nil || !cancelRes.GateSealed {
			t.Fatalf("iter %d Cancel failed: %+v err=%v", iter, cancelRes, cancelErr)
		}
		if authErr == nil {
			// Start won -> Cancel MUST have observed WasStarted=true!
			if !authRes.Authorized || !cancelRes.WasStarted {
				t.Fatalf("iter %d invariant violated: start won (%+v) but cancel reported WasStarted=%v", iter, authRes, cancelRes.WasStarted)
			}
		} else {
			// Cancel won -> AuthorizeStart MUST have failed with ErrLaunchGateSealed and WasStarted=false!
			if !errors.Is(authErr, contract.ErrLaunchGateSealed) || cancelRes.WasStarted {
				t.Fatalf("iter %d invariant violated: authErr=%v cancel=%+v", iter, authErr, cancelRes)
			}
		}

		// Cleanly seal & close hold so capacity returns for next iteration.
		ev, err := sup.SealAndDrain(ctx, sc, contract.TerminationCancelled)
		if err != nil {
			t.Fatalf("iter %d SealAndDrain: %v", iter, err)
		}
		if _, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
			Caller:            contract.CallerSupervisor,
			Key:               g.Key,
			OwnerEpoch:        g.OwnerEpoch,
			ReservationID:     g.ReservationID,
			FenceToken:        g.FenceToken,
			TerminationReason: contract.TerminationCancelled,
			Disposition:       contract.ReasonSponsorRevoked,
			ScopeEvidence:     &ev,
		}); err != nil {
			t.Fatalf("iter %d CloseHold: %v", iter, err)
		}
	}
}
