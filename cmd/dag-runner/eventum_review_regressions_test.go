package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/eventum/trigger"
)

type hookedReviewPort struct {
	evnectere.ReviewPort
	mu           sync.Mutex
	onObserve    func(scope evnectere.ReviewScope, after evnectere.ReviewCursor)
	onRepair     func(req evnectere.RepairPendingSlotRequest)
	observeCalls atomic.Int64
	repairCalls  atomic.Int64
}

func (p *hookedReviewPort) setOnObserve(fn func(evnectere.ReviewScope, evnectere.ReviewCursor)) {
	p.mu.Lock()
	p.onObserve = fn
	p.mu.Unlock()
}

func (p *hookedReviewPort) setOnRepair(fn func(evnectere.RepairPendingSlotRequest)) {
	p.mu.Lock()
	p.onRepair = fn
	p.mu.Unlock()
}

func (p *hookedReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, afterCursor evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	p.observeCalls.Add(1)
	p.mu.Lock()
	fn := p.onObserve
	p.mu.Unlock()
	if fn != nil {
		fn(scope, afterCursor)
	}
	return p.ReviewPort.ObserveReviews(ctx, scope, afterCursor)
}

func (p *hookedReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	p.repairCalls.Add(1)
	p.mu.Lock()
	fn := p.onRepair
	p.mu.Unlock()
	if fn != nil {
		fn(req)
	}
	return p.ReviewPort.RepairPendingSlot(ctx, req)
}

type reviewRegFixture struct {
	dir     string
	clk     *wakeTestClock
	memPort *evnectere.MemoryReviewPort
	realWP  trigger.WakePort
	recWP   *recordingWriterWakePort
	hostDB  string
	srcID   string
}

func newReviewRegFixture(t *testing.T, tag string) *reviewRegFixture {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 6, 0, 0, 0, time.UTC))
	srcID := "src-" + tag
	memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{
		Clock:                    clk,
		SourceID:                 srcID,
		ConditionalRepairEnabled: true,
	})
	wakeDB := filepath.Join(dir, "eventum", "shared_review_wake.db")
	if err := os.MkdirAll(filepath.Dir(wakeDB), 0o755); err != nil {
		t.Fatal(err)
	}
	realWP, err := trigger.OpenWakePort(ctx, trigger.WakeConfig{
		DBPath:             wakeDB,
		Namespace:          defaultEventumReviewNamespace,
		Principal:          defaultEventumReviewPrincipal,
		OwnerID:            "host-" + tag,
		Clock:              clk,
		Executor:           newEventumReviewWakeExecutor(clk, nil),
		TargetID:           defaultEventumWakeTargetID,
		WorkflowID:         trigger.DefaultChangeWorkflowID,
		AllowedSources:     append(trigger.DefaultChangeSources(), defaultEventumReviewFactSource),
		AllowedRefPrefixes: []string{"review."},
	})
	if err != nil {
		t.Fatalf("OpenWakePort: %v", err)
	}
	t.Cleanup(func() { _ = realWP.Close() })
	return &reviewRegFixture{
		dir:     dir,
		clk:     clk,
		memPort: memPort,
		realWP:  realWP,
		recWP:   &recordingWriterWakePort{WakePort: realWP},
		hostDB:  filepath.Join(dir, "eventum", "shared_review_host.db"),
		srcID:   srcID,
	}
}

func (f *reviewRegFixture) openRec(t *testing.T, port evnectere.ReviewPort, writerID, legacyOwner string, crashPt eventumReviewCrashPoint) *eventumReviewReconciler {
	t.Helper()
	if port == nil {
		port = f.memPort
	}
	var hook func(context.Context, eventumReviewCrashPoint, string) error
	if crashPt != "" {
		hook = func(_ context.Context, pt eventumReviewCrashPoint, _ string) error {
			if pt == crashPt {
				return errors.New("crash:" + string(pt))
			}
			return nil
		}
	}
	r, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir: f.dir,
		Port:    port,
		Clock:   f.clk,
		Mode:    eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{
			WakePort:      f.recWP,
			HostDBPath:    f.hostDB,
			WriterID:      writerID,
			LegacyOwnerID: legacyOwner,
			AutoHandoff:   false,
			CrashHook:     hook,
		},
	})
	if err != nil {
		t.Fatalf("newEventumReviewReconciler(%q,%q): %v", writerID, legacyOwner, err)
	}
	t.Cleanup(r.Stop)
	return r
}

func (f *reviewRegFixture) recordOpen(t *testing.T, swarmID string, seq uint64) {
	t.Helper()
	ev := newWakeReviewEvent(f.srcID, swarmID, fmt.Sprintf("task-%d", seq), "slot-1", seq, 1,
		evnectere.EventSlotOpened, evnectere.SlotPending, f.clk.Now(), "rev-a", fmt.Sprintf("asg-%d", seq), nil, false)
	if _, err := f.memPort.RecordEvent(ev); err != nil {
		t.Fatalf("RecordEvent open %d: %v", seq, err)
	}
}

func (f *reviewRegFixture) recordRepairableLoss(t *testing.T, swarmID, taskName string, openSeq, lostSeq uint64) {
	t.Helper()
	cands := []evnectere.ReviewerIdentity{
		{MemberName: "rev-b", AgentID: "rev-b-agent", ModelFamily: "claude", Eligible: true, Active: true},
	}
	evOpen := newWakeReviewEvent(f.srcID, swarmID, taskName, "slot-1", openSeq, 1,
		evnectere.EventSlotOpened, evnectere.SlotPending, f.clk.Now(), "rev-a", "asg-1", nil, false)
	evOpen.Slot.PinnedReviewer = ""
	evOpen.Slot.PolicyAllowsSubstitution = true
	evOpen.CandidateReplacements = cands
	if _, err := f.memPort.RecordEvent(evOpen); err != nil {
		t.Fatalf("RecordEvent open %d: %v", openSeq, err)
	}
	evLost := newWakeReviewEvent(f.srcID, swarmID, taskName, "slot-1", lostSeq, 1,
		evnectere.EventAttemptLost, evnectere.SlotPending, f.clk.Now(), "rev-a", "asg-1", nil, false)
	evLost.Slot.PinnedReviewer = ""
	evLost.Slot.PolicyAllowsSubstitution = true
	evLost.CandidateReplacements = cands
	f.memPort.UpsertSlotSeed(evnectere.ReviewSlotProjection{
		Subject:               evLost.Subject,
		Slot:                  evLost.Slot,
		Epoch:                 1,
		Status:                evLost.SlotStatus,
		CurrentAssignment:     evLost.Assignment,
		CandidateReplacements: cands,
	})
	if _, err := f.memPort.RecordEvent(evLost); err != nil {
		t.Fatalf("RecordEvent lost %d: %v", lostSeq, err)
	}
}

func waitForReviewSchedulerState(t *testing.T, ctx context.Context, hs *eventumReviewHostStore, sid, desc string, pred func(eventumReviewSchedulerState) bool) eventumReviewSchedulerState {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, found, err := hs.GetSchedulerState(ctx, sid)
		if err != nil {
			t.Fatalf("GetSchedulerState(%s): %v", desc, err)
		}
		if found && pred(st) {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s; last found=%t st=%+v", desc, found, st)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func mustReviewFenced(t *testing.T, label string, err error) {
	t.Helper()
	if !errors.Is(err, errReviewSchedulerFenced) {
		t.Fatalf("%s: expected errReviewSchedulerFenced, got %v", label, err)
	}
}

func reviewScopeKeyFor(sid string) string {
	return reviewwatch.ScopeKey(evnectere.ReviewScope{
		SwarmID:         sid,
		CallerPrincipal: defaultEventumReviewPrincipal,
	})
}

// TestEventumReviewWake_PausedDispatchRollbackNoActiveWake reproduces the exact
// #406 race: Eventum admits a pass with no active wake, pauses before acquiring
// the dispatch lock, RollbackToLegacy completes and admits legacy work, and on
// resume the Eventum path rechecks under scopeSchedulerLock and aborts with
// zero ingest, zero read, zero repair, and zero ack.
func TestEventumReviewWake_PausedDispatchRollbackNoActiveWake(t *testing.T) {
	ctx := context.Background()

	t.Run("cross_instance_pause_after_admission", func(t *testing.T) {
		fx := newReviewRegFixture(t, "pause-x")
		sid := "swm-pause-x"
		portA := &hookedReviewPort{ReviewPort: fx.memPort}
		portB := &hookedReviewPort{ReviewPort: fx.memPort}
		recA := fx.openRec(t, portA, "owner-A", "legacy-A", "")
		recB := fx.openRec(t, portB, "owner-B", "legacy-B", "")

		if st, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-A"); err != nil || st.SchedulerEpoch != 2 {
			t.Fatalf("handoff: st=%+v err=%v", st, err)
		}
		// Confirm zero active wake exists before pause (no generation to fence).
		cScope := recA.wakeBridge.consumerScope(sid)
		if ws, found, err := fx.realWP.LookupScopedWake(ctx, cScope); err != nil || (found && ws.ActiveGeneration != 0) {
			t.Fatalf("expected no active wake generation, got found=%t ws=%+v err=%v", found, ws, err)
		}
		fx.recordRepairableLoss(t, sid, "task-loss", 1, 2)

		entered, release := make(chan struct{}), make(chan struct{})
		recA.beforeDispatchLockHook = func(string) {
			close(entered)
			<-release
		}
		errCh := make(chan error, 1)
		go func() {
			_, err := recA.ReconcileViaScheduler(ctx, sid)
			errCh <- err
		}()
		select {
		case <-entered:
		case err := <-errCh:
			t.Fatalf("recA returned before pause hook: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for recA pause hook")
		}

		// While recA is paused post-admission, recB rolls back and executes legacy repair.
		rb, err := recB.RollbackToLegacy(ctx, sid, "legacy-B")
		if err != nil || rb.ActiveScheduler != "legacy" || rb.OwnerID != "legacy-B" || rb.SchedulerEpoch != 3 {
			t.Fatalf("recB RollbackToLegacy: st=%+v err=%v", rb, err)
		}
		repLeg, err := recB.ReconcileLegacySwarm(ctx, sid)
		if err != nil || repLeg.RepairsApplied != 1 {
			t.Fatalf("recB legacy reconcile: rep=%+v err=%v", repLeg, err)
		}
		// Add one more event so if recA erroneously resumed ingest it would observe/submit it.
		fx.recordOpen(t, sid, 4)

		obsABefore := portA.observeCalls.Load()
		repABefore := portA.repairCalls.Load()
		opsBefore := len(fx.recWP.snapshot())
		ingBefore, ingOKBefore, _ := recB.wakeBridge.hostStore.GetIngress(ctx, sid)
		curBefore, _, _ := recB.store.LoadCursor(ctx, reviewScopeKeyFor(sid))

		close(release)
		mustReviewFenced(t, "resumed recA ReconcileViaScheduler", <-errCh)

		mA := recA.MetricsSnapshot()
		if mA.FactsSubmitted != 0 || mA.WakeReadCalls != 0 || mA.ConsumerRuns != 0 || mA.AckCalls != 0 || mA.ReviewPortObserveCalls != 0 {
			t.Fatalf("paused recA performed work after rollback: %+v", mA)
		}
		if portA.observeCalls.Load() != obsABefore || portA.repairCalls.Load() != repABefore {
			t.Fatalf("paused recA touched ReviewPort: obs %d->%d rep %d->%d",
				obsABefore, portA.observeCalls.Load(), repABefore, portA.repairCalls.Load())
		}
		if len(fx.recWP.snapshot()) != opsBefore {
			t.Fatalf("paused recA issued WakePort ops: %+v", fx.recWP.snapshot()[opsBefore:])
		}
		if ws, found, _ := fx.realWP.LookupScopedWake(ctx, cScope); found && ws.HighestFactSeq != 0 {
			t.Fatalf("paused recA ingested facts into WakePort: %+v", ws)
		}
		ingAfter, ingOKAfter, _ := recB.wakeBridge.hostStore.GetIngress(ctx, sid)
		if ingOKAfter != ingOKBefore || ingAfter.SubmittedSeq != ingBefore.SubmittedSeq || ingAfter.PendingEventID != "" {
			t.Fatalf("paused recA mutated ingress row: before=(%t,%+v) after=(%t,%+v)", ingOKBefore, ingBefore, ingOKAfter, ingAfter)
		}
		if curAfter, _, _ := recB.store.LoadCursor(ctx, reviewScopeKeyFor(sid)); curAfter != curBefore {
			t.Fatalf("paused recA mutated reviewwatch cursor: %q -> %q", curBefore, curAfter)
		}
	})

	t.Run("same_instance_pause_after_admission", func(t *testing.T) {
		fx := newReviewRegFixture(t, "pause-same")
		sid := "swm-pause-same"
		rec := fx.openRec(t, nil, "owner-S", "", "")
		if _, err := rec.SchedulerHandoffToEventum(ctx, sid, "owner-S"); err != nil {
			t.Fatal(err)
		}
		fx.recordOpen(t, sid, 1)

		entered, release := make(chan struct{}), make(chan struct{})
		rec.beforeDispatchLockHook = func(string) {
			close(entered)
			<-release
		}
		errCh := make(chan error, 1)
		go func() {
			_, err := rec.ReconcileViaScheduler(ctx, sid)
			errCh <- err
		}()
		<-entered
		if rb, err := rec.RollbackToLegacy(ctx, sid, "legacy-same"); err != nil || rb.SchedulerEpoch != 3 {
			t.Fatalf("same-instance rollback failed: st=%+v err=%v", rb, err)
		}
		close(release)
		mustReviewFenced(t, "same-instance resumed rec", <-errCh)
		if m := rec.MetricsSnapshot(); m.FactsSubmitted != 0 || m.WakeReadCalls != 0 || m.ConsumerRuns != 0 || m.AckCalls != 0 {
			t.Fatalf("resumed same-instance rec performed work: %+v", m)
		}
	})

	t.Run("direct_bridge_reconcile_and_ingest_pause_before_lock", func(t *testing.T) {
		fx := newReviewRegFixture(t, "pause-bridge")
		for _, op := range []string{"reconcile", "ingest"} {
			t.Run(op, func(t *testing.T) {
				sid := "swm-bridge-" + op
				portA := &hookedReviewPort{ReviewPort: fx.memPort}
				recA := fx.openRec(t, portA, "owner-A", "legacy-A", "")
				recB := fx.openRec(t, nil, "owner-B", "legacy-B", "")
				if _, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-A"); err != nil {
					t.Fatal(err)
				}
				fx.recordOpen(t, sid, 1)
				entered, release := make(chan struct{}), make(chan struct{})
				recA.wakeBridge.beforeLockHook = func(string) {
					close(entered)
					<-release
				}
				errCh := make(chan error, 1)
				go func() {
					var err error
					if op == "reconcile" {
						_, err = recA.wakeBridge.ReconcileViaWakePort(ctx, sid)
					} else {
						_, err = recA.wakeBridge.IngestSwarm(ctx, sid)
					}
					errCh <- err
				}()
				<-entered
				if _, err := recB.RollbackToLegacy(ctx, sid, "legacy-B"); err != nil {
					t.Fatal(err)
				}
				close(release)
				mustReviewFenced(t, "direct bridge "+op, <-errCh)
				if portA.observeCalls.Load() != 0 {
					t.Fatalf("direct bridge %s called ObserveReviews %d times after rollback", op, portA.observeCalls.Load())
				}
				if m := recA.MetricsSnapshot(); m.FactsSubmitted != 0 || m.WakeReadCalls != 0 || m.AckCalls != 0 {
					t.Fatalf("direct bridge %s performed work after rollback: %+v", op, m)
				}
			})
		}
	})
}

// TestEventumReviewWake_CrossInstanceQuiescenceAndLockSemantics verifies real
// OS flock cross-instance serialization across ReconcileViaScheduler,
// ReconcileLegacySwarm, SchedulerHandoffToEventum, and RollbackToLegacy, plus
// mid-pass freeze fencing, per-swarm concurrency, path safety, and no unlink.
func TestEventumReviewWake_CrossInstanceQuiescenceAndLockSemantics(t *testing.T) {
	ctx := context.Background()

	t.Run("paused_in_repair_blocks_rollback_until_release", func(t *testing.T) {
		fx := newReviewRegFixture(t, "quiesce-rep")
		sid := "swm-quiesce-rep"
		portA := &hookedReviewPort{ReviewPort: fx.memPort}
		portB := &hookedReviewPort{ReviewPort: fx.memPort}
		recA := fx.openRec(t, portA, "owner-A", "", "")
		recB := fx.openRec(t, portB, "owner-B", "legacy-B", "")
		recC := fx.openRec(t, nil, "owner-C", "legacy-B", "")

		if st, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-A"); err != nil || st.SchedulerEpoch != 2 {
			t.Fatalf("handoff: st=%+v err=%v", st, err)
		}
		fx.recordRepairableLoss(t, sid, "task-rep", 1, 2)

		entered, release := make(chan struct{}), make(chan struct{})
		var relOnce sync.Once
		doRelease := func() { relOnce.Do(func() { close(release) }) }
		var once atomic.Bool
		portA.setOnRepair(func(evnectere.RepairPendingSlotRequest) {
			if once.CompareAndSwap(false, true) {
				close(entered)
				<-release
			}
		})
		recAErr := make(chan error, 1)
		recADone := make(chan struct{})
		go func() {
			defer close(recADone)
			_, err := recA.ReconcileViaScheduler(ctx, sid)
			recAErr <- err
		}()
		t.Cleanup(func() { doRelease(); <-recADone })
		select {
		case <-entered:
		case err := <-recAErr:
			t.Fatalf("recA exited before repair pause: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for recA RepairPendingSlot pause")
		}

		wantFence := reviewFencedEpochWriterID("owner-A", 2)
		var fenceSawLockHeld atomic.Bool
		var sawFenceWriter atomic.Bool
		fx.recWP.setOnFence(func(_ trigger.ConsumerScope, _ uint64, writerID string) {
			if writerID == wantFence {
				sawFenceWriter.Store(true)
				shortCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
				_, lErr := recC.acquireScopeSchedulerLock(shortCtx, sid)
				cancel()
				if contract.IsReason(lErr, contract.ReasonLockHeld) {
					fenceSawLockHeld.Store(true)
				}
			}
		})
		t.Cleanup(func() { fx.recWP.setOnFence(nil) })

		type rbRes struct {
			st  eventumReviewSchedulerState
			err error
		}
		rbCh := make(chan rbRes, 1)
		rbDone := make(chan struct{})
		go func() {
			defer close(rbDone)
			st, err := recB.RollbackToLegacy(ctx, sid, "legacy-B")
			rbCh <- rbRes{st: st, err: err}
		}()
		t.Cleanup(func() { doRelease(); <-rbDone })

		frozen := waitForReviewSchedulerState(t, ctx, recC.wakeBridge.hostStore, sid, "frozen-during-repair", func(st eventumReviewSchedulerState) bool {
			return st.AdmissionFrozen
		})
		if frozen.ActiveScheduler != "eventum" || frozen.SchedulerEpoch != 2 {
			t.Fatalf("unexpected frozen state: %+v", frozen)
		}
		// Third handle fails with ReasonLockHeld + DeadlineExceeded proving lock blocks rollback.
		shortCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		_, shortErr := recC.RollbackToLegacy(shortCtx, sid, "legacy-B")
		cancel()
		if shortErr == nil || !contract.IsReason(shortErr, contract.ReasonLockHeld) || !errors.Is(shortErr, context.DeadlineExceeded) {
			t.Fatalf("expected ReasonLockHeld+DeadlineExceeded, got %v", shortErr)
		}
		select {
		case res := <-rbCh:
			t.Fatalf("recB committed rollback while recA held lock in RepairPendingSlot! res=%+v", res)
		default:
		}
		// Legacy admission fails fast while frozen/waiting.
		_, legErr := recC.ReconcileLegacySwarm(ctx, sid)
		mustReviewFenced(t, "recC legacy while frozen", legErr)

		// Release recA: completes repair, gets fenced before SavePendingScopedAck/ack, drops lock.
		doRelease()
		res := <-rbCh
		if res.err != nil || res.st.ActiveScheduler != "legacy" || res.st.OwnerID != "legacy-B" || res.st.SchedulerEpoch != 3 || res.st.AdmissionFrozen {
			t.Fatalf("recB rollback after release failed: %+v", res)
		}
		if !sawFenceWriter.Load() || !fenceSawLockHeld.Load() {
			t.Fatalf("expected fence %q held under scope lock (sawWriter=%t sawLock=%t)", wantFence, sawFenceWriter.Load(), fenceSawLockHeld.Load())
		}
		mustReviewFenced(t, "recA after repair during freeze", <-recAErr)
		if prog, ok, _ := recC.wakeBridge.hostStore.GetConsumerProgress(ctx, sid); ok && prog.PendingAckThroughSeq != 0 {
			t.Fatalf("fenced recA left pending ack: %+v", prog)
		}
		if mA := recA.MetricsSnapshot(); mA.AckCalls != 0 {
			t.Fatalf("fenced recA called AcknowledgeScoped %d times", mA.AckCalls)
		}
		ws, _, _ := fx.realWP.LookupScopedWake(ctx, recA.wakeBridge.consumerScope(sid))
		if ws.ActiveWriterID != wantFence {
			t.Fatalf("ActiveWriterID=%q, want %q", ws.ActiveWriterID, wantFence)
		}
		// Legacy catches up without duplicating the already-applied repair.
		if rep, err := recB.ReconcileLegacySwarm(ctx, sid); err != nil || rep.RepairsApplied != 0 || portB.repairCalls.Load() != 0 {
			t.Fatalf("legacy duplicated repair after rollback: rep=%+v err=%v portBRepairs=%d", rep, err, portB.repairCalls.Load())
		}
	})

	t.Run("paused_in_observe_aborts_before_repair_on_freeze", func(t *testing.T) {
		fx := newReviewRegFixture(t, "quiesce-obs")
		sid := "swm-quiesce-obs"
		portA := &hookedReviewPort{ReviewPort: fx.memPort}
		portB := &hookedReviewPort{ReviewPort: fx.memPort}
		recA := fx.openRec(t, portA, "owner-A", "", "")
		recB := fx.openRec(t, portB, "owner-B", "legacy-B", "")
		if _, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-A"); err != nil {
			t.Fatal(err)
		}
		fx.recordRepairableLoss(t, sid, "task-obs", 1, 2)

		entered, release := make(chan struct{}), make(chan struct{})
		var once atomic.Bool
		portA.setOnObserve(func(evnectere.ReviewScope, evnectere.ReviewCursor) {
			if once.CompareAndSwap(false, true) {
				close(entered)
				<-release
			}
		})
		recAErr := make(chan error, 1)
		go func() { _, err := recA.ReconcileViaScheduler(ctx, sid); recAErr <- err }()
		<-entered

		rbErr := make(chan error, 1)
		go func() { _, err := recB.RollbackToLegacy(ctx, sid, "legacy-B"); rbErr <- err }()
		waitForReviewSchedulerState(t, ctx, recB.wakeBridge.hostStore, sid, "frozen-during-observe", func(st eventumReviewSchedulerState) bool {
			return st.AdmissionFrozen
		})
		close(release)
		mustReviewFenced(t, "recA paused in observe", <-recAErr)
		if err := <-rbErr; err != nil {
			t.Fatalf("rollback failed: %v", err)
		}
		if portA.repairCalls.Load() != 0 {
			t.Fatalf("fenced recA still issued %d repair(s)", portA.repairCalls.Load())
		}
		if rep, err := recB.ReconcileLegacySwarm(ctx, sid); err != nil || rep.RepairsApplied != 1 {
			t.Fatalf("legacy repair after aborted Eventum pass failed: rep=%+v err=%v", rep, err)
		}
	})

	t.Run("legacy_paused_blocks_handoff_and_before_lock_recheck", func(t *testing.T) {
		fx := newReviewRegFixture(t, "quiesce-leg")
		sid := "swm-quiesce-leg"
		portLeg := &hookedReviewPort{ReviewPort: fx.memPort}
		recLeg := fx.openRec(t, portLeg, "owner-L", "legacy-L", "")
		recEv := fx.openRec(t, nil, "owner-E", "legacy-L", "")
		recC := fx.openRec(t, nil, "owner-C", "legacy-L", "")

		// Prime cursor so legacy uses ObserveReviews instead of SnapshotReviews.
		fx.recordOpen(t, sid, 1)
		if _, err := recLeg.ReconcileLegacySwarm(ctx, sid); err != nil {
			t.Fatal(err)
		}
		fx.recordRepairableLoss(t, sid, "task-leg", 2, 3)

		entered, release := make(chan struct{}), make(chan struct{})
		var relOnce sync.Once
		doRelease := func() { relOnce.Do(func() { close(release) }) }
		var once atomic.Bool
		portLeg.setOnObserve(func(evnectere.ReviewScope, evnectere.ReviewCursor) {
			if once.CompareAndSwap(false, true) {
				close(entered)
				<-release
			}
		})
		legErr := make(chan error, 1)
		legDone := make(chan struct{})
		go func() { defer close(legDone); _, err := recLeg.ReconcileLegacySwarm(ctx, sid); legErr <- err }()
		t.Cleanup(func() { doRelease(); <-legDone })
		<-entered

		hoErr := make(chan error, 1)
		hoDone := make(chan struct{})
		go func() {
			defer close(hoDone)
			_, err := recEv.SchedulerHandoffToEventum(ctx, sid, "owner-E")
			hoErr <- err
		}()
		t.Cleanup(func() { doRelease(); <-hoDone })
		waitForReviewSchedulerState(t, ctx, recC.wakeBridge.hostStore, sid, "frozen-for-handoff", func(st eventumReviewSchedulerState) bool {
			return st.AdmissionFrozen
		})
		shortCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		_, shortErr := recC.SchedulerHandoffToEventum(shortCtx, sid, "owner-E")
		cancel()
		if shortErr == nil || !contract.IsReason(shortErr, contract.ReasonLockHeld) || !errors.Is(shortErr, context.DeadlineExceeded) {
			t.Fatalf("expected handoff blocked on ReasonLockHeld+DeadlineExceeded, got %v", shortErr)
		}
		_, evFastErr := recC.ReconcileViaScheduler(ctx, sid)
		mustReviewFenced(t, "recC eventum while legacy frozen", evFastErr)

		doRelease()
		mustReviewFenced(t, "legacy paused in observe during handoff", <-legErr)
		if err := <-hoErr; err != nil {
			t.Fatalf("handoff after legacy release failed: %v", err)
		}
		if portLeg.repairCalls.Load() != 0 {
			t.Fatalf("fenced legacy issued %d repair(s)", portLeg.repairCalls.Load())
		}

		// Pause fresh legacy instance at beforeLegacyLockHook -> rollback then handoff commits -> legacy rechecks and aborts.
		if _, err := recEv.RollbackToLegacy(ctx, sid, "legacy-L"); err != nil {
			t.Fatal(err)
		}
		portLeg2 := &hookedReviewPort{ReviewPort: fx.memPort}
		recLeg2 := fx.openRec(t, portLeg2, "owner-L2", "legacy-L", "")
		blIn, blOut := make(chan struct{}), make(chan struct{})
		recLeg2.beforeLegacyLockHook = func(string) { close(blIn); <-blOut }
		go func() { _, err := recLeg2.ReconcileLegacySwarm(ctx, sid); legErr <- err }()
		<-blIn
		if st, err := recEv.SchedulerHandoffToEventum(ctx, sid, "owner-E"); err != nil || st.SchedulerEpoch != 4 {
			t.Fatalf("re-handoff epoch 4: st=%+v err=%v", st, err)
		}
		close(blOut)
		mustReviewFenced(t, "legacy2 paused before lock", <-legErr)
		if portLeg2.observeCalls.Load() != 0 || portLeg2.repairCalls.Load() != 0 {
			t.Fatalf("fenced legacy2 touched port: obs=%d rep=%d", portLeg2.observeCalls.Load(), portLeg2.repairCalls.Load())
		}
	})

	t.Run("distinct_swarms_concurrent_and_lock_path_safety", func(t *testing.T) {
		fx := newReviewRegFixture(t, "lock-safe")
		sidA := "swm-alpha-A"
		sidB := "swm-other-B"
		portA := &hookedReviewPort{ReviewPort: fx.memPort}
		recA := fx.openRec(t, portA, "owner-A", "", "")
		recB := fx.openRec(t, nil, "owner-B", "", "")
		if _, err := recA.SchedulerHandoffToEventum(ctx, sidA, "owner-A"); err != nil {
			t.Fatal(err)
		}
		if _, err := recB.SchedulerHandoffToEventum(ctx, sidB, "owner-B"); err != nil {
			t.Fatal(err)
		}
		fx.recordOpen(t, sidB, 1)

		entered, release := make(chan struct{}), make(chan struct{})
		var once atomic.Bool
		portA.setOnObserve(func(scope evnectere.ReviewScope, _ evnectere.ReviewCursor) {
			if scope.SwarmID == sidA && once.CompareAndSwap(false, true) {
				close(entered)
				<-release
			}
		})
		aDone := make(chan error, 1)
		go func() { _, err := recA.ReconcileViaScheduler(ctx, sidA); aDone <- err }()
		<-entered

		// Distinct swarm B on a second instance sharing the same host DB MUST proceed concurrently.
		bDone := make(chan error, 1)
		go func() { _, err := recB.ReconcileViaScheduler(ctx, sidB); bDone <- err }()
		select {
		case err := <-bDone:
			if err != nil {
				t.Fatalf("distinct swarm B failed while A held lock: %v", err)
			}
		case <-time.After(3 * time.Second):
			close(release)
			t.Fatal("distinct swarm B blocked behind swarm A lock")
		}
		close(release)
		if err := <-aDone; err != nil {
			t.Fatalf("swarm A reconcile failed: %v", err)
		}

		// Verify lock filename for slash/traversal swarmIDs is SHA-256 hex under
		// <canonHostDB>.reviewlocks (no traversal) and is NOT unlinked on Release.
		canonHost := recA.wakeBridge.hostStore.Path()
		slashSwarm := "swm/with/../slashes"
		lkSlash, err := acquireReviewScopeLock(ctx, canonHost, slashSwarm)
		if err != nil {
			t.Fatalf("acquireReviewScopeLock(slashSwarm): %v", err)
		}
		sum := sha256.Sum256([]byte(slashSwarm))
		wantLock := filepath.Join(canonHost+reviewScopeLockDirSuffix, hex.EncodeToString(sum[:])+".lock")
		if err := lkSlash.Release(); err != nil {
			t.Fatalf("Release(slashSwarm): %v", err)
		}
		if fi, err := os.Lstat(wantLock); err != nil || !fi.Mode().IsRegular() {
			t.Fatalf("expected retained regular lock file at %s, got fi=%v err=%v", wantLock, fi, err)
		}
		// Empty and :memory: fail closed.
		for _, bad := range []string{"", "   ", ":memory:", "file:/tmp/x.db"} {
			if _, err := acquireReviewScopeLock(ctx, bad, "swm-x"); err == nil {
				t.Fatalf("expected acquireReviewScopeLock(%q) to fail closed", bad)
			}
		}
		// Symlink lock file and symlink lock dir fail closed; hardlinked host DB fails closed.
		tmp := t.TempDir()
		symHost := filepath.Join(tmp, "h1.db")
		if err := os.WriteFile(symHost, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		realTarget := filepath.Join(tmp, "target")
		if err := os.WriteFile(realTarget, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		lockDir, lockPath := reviewScopeLockPath(symHost, "swm-sym")
		if err := os.MkdirAll(lockDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(realTarget, lockPath); err != nil {
			t.Fatal(err)
		}
		if _, err := acquireReviewScopeLock(ctx, symHost, "swm-sym"); err == nil {
			t.Fatal("expected symlink lock file to be rejected")
		}
		symDirHost := filepath.Join(tmp, "h2.db")
		if err := os.WriteFile(symDirHost, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(tmp, symDirHost+reviewScopeLockDirSuffix); err != nil {
			t.Fatal(err)
		}
		if _, err := acquireReviewScopeLock(ctx, symDirHost, "swm-symdir"); err == nil {
			t.Fatal("expected symlink lock dir to be rejected")
		}
		linkHost := filepath.Join(tmp, "h1_hardlink.db")
		if err := os.Link(symHost, linkHost); err != nil {
			t.Fatal(err)
		}
		if _, err := openEventumReviewHostStore(linkHost, fx.clk); err == nil {
			t.Fatal("expected hardlinked host DB to be rejected before open")
		}
	})

	t.Run("cross_os_process_lock_exclusion", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("unix subprocess lock helper")
		}
		dir := t.TempDir()
		hostDB := filepath.Join(dir, "proc_host.db")
		hs, err := openEventumReviewHostStore(hostDB, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = hs.Close() }()
		readyFile := filepath.Join(dir, "ready")
		releaseFile := filepath.Join(dir, "release")
		cmd := exec.Command(os.Args[0], "-test.run=^TestEventumReviewLock_SubprocessHelper$")
		cmd.Env = append(os.Environ(),
			"NECTERE_TEST_REVIEW_LOCK_HELPER=1",
			"NECTERE_TEST_REVIEW_LOCK_DB="+hs.Path(),
			"NECTERE_TEST_REVIEW_LOCK_SWARM=swm-proc",
			"NECTERE_TEST_REVIEW_LOCK_READY="+readyFile,
			"NECTERE_TEST_REVIEW_LOCK_RELEASE="+releaseFile,
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start helper: %v", err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			if _, err := os.Stat(readyFile); err == nil {
				break
			}
			if time.Now().After(deadline) {
				_ = cmd.Process.Kill()
				t.Fatal("timed out waiting for subprocess lock ready")
			}
			time.Sleep(5 * time.Millisecond)
		}
		shortCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		_, err = hs.AcquireScopeLock(shortCtx, "swm-proc")
		cancel()
		if err == nil || !contract.IsReason(err, contract.ReasonLockHeld) {
			_ = os.WriteFile(releaseFile, []byte("go"), 0o600)
			_ = cmd.Wait()
			t.Fatalf("expected ReasonLockHeld against child process, got %v", err)
		}
		if err := os.WriteFile(releaseFile, []byte("go"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Wait(); err != nil {
			t.Fatalf("helper process failed: %v", err)
		}
		lk, err := hs.AcquireScopeLock(ctx, "swm-proc")
		if err != nil {
			t.Fatalf("expected lock acquirable after child release, got %v", err)
		}
		_ = lk.Release()
	})
}

func TestEventumReviewLock_SubprocessHelper(t *testing.T) {
	if os.Getenv("NECTERE_TEST_REVIEW_LOCK_HELPER") != "1" {
		return
	}
	lk, err := acquireReviewScopeLock(context.Background(), os.Getenv("NECTERE_TEST_REVIEW_LOCK_DB"), os.Getenv("NECTERE_TEST_REVIEW_LOCK_SWARM"))
	if err != nil {
		t.Fatalf("helper acquire: %v", err)
	}
	defer func() { _ = lk.Release() }()
	if err := os.WriteFile(os.Getenv("NECTERE_TEST_REVIEW_LOCK_READY"), []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	releaseFile := os.Getenv("NECTERE_TEST_REVIEW_LOCK_RELEASE")
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(releaseFile); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("helper timed out waiting for release")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestEventumReviewWake_ABASameTypeStaleInstanceAndCustomLegacyBinding covers
// legacy ABA (1->2->3), BindLegacyScope/LegacyOwnerID restart binding and
// fail-closed rejection, Eventum ABA (2->3->4 same and distinct owners),
// WakePort stale writer rejection, and retired/missing pending-ack handling.
func TestEventumReviewWake_ABASameTypeStaleInstanceAndCustomLegacyBinding(t *testing.T) {
	ctx := context.Background()

	t.Run("legacy_aba_1_2_3_and_bind_legacy_scope", func(t *testing.T) {
		fx := newReviewRegFixture(t, "aba-leg")
		sid := "swm-aba-leg"
		recL1 := fx.openRec(t, nil, "owner-E", "legacy-A", "")
		recCtrl := fx.openRec(t, nil, "owner-E", "legacy-A", "")
		recProbe := fx.openRec(t, nil, "", "", "")

		fx.recordOpen(t, sid, 1)
		if _, err := recL1.ReconcileLegacySwarm(ctx, sid); err != nil {
			t.Fatalf("recL1 epoch 1: %v", err)
		}
		if st, err := recCtrl.SchedulerHandoffToEventum(ctx, sid, "owner-E"); err != nil || st.SchedulerEpoch != 2 {
			t.Fatalf("handoff epoch 2: st=%+v err=%v", st, err)
		}
		_, err := recProbe.BindLegacyScope(ctx, sid, "legacy-A", 2)
		mustReviewFenced(t, "bind while eventum-owned", err)
		if _, err := recCtrl.wakeBridge.hostStore.FreezeSchedulerAdmission(ctx, sid, "eventum", 2); err != nil {
			t.Fatal(err)
		}
		_, err = recProbe.BindLegacyScope(ctx, sid, "legacy-A", 2)
		mustReviewFenced(t, "bind while frozen", err)

		rb3, err := recCtrl.RollbackToLegacy(ctx, sid, "legacy-A")
		if err != nil || rb3.ActiveScheduler != "legacy" || rb3.OwnerID != "legacy-A" || rb3.SchedulerEpoch != 3 {
			t.Fatalf("rollback epoch 3: st=%+v err=%v", rb3, err)
		}
		// Stale epoch-1 legacy instance must fail across reconcile, idempotent rollback, and rebind.
		_, err = recL1.ReconcileLegacySwarm(ctx, sid)
		mustReviewFenced(t, "stale recL1 reconcile", err)
		_, err = recL1.RollbackToLegacy(ctx, sid, "legacy-A")
		mustReviewFenced(t, "stale recL1 idempotent rollback", err)
		_, err = recL1.BindLegacyScope(ctx, sid, "legacy-A", 3)
		mustReviewFenced(t, "stale recL1 rebind", err)

		// Wrong explicit LegacyOwnerID rejected.
		recWrong := fx.openRec(t, nil, "", "legacy-B", "")
		_, err = recWrong.ReconcileLegacySwarm(ctx, sid)
		mustReviewFenced(t, "recWrong reconcile", err)
		_, err = recWrong.BindLegacyScope(ctx, sid, "legacy-A", 3)
		mustReviewFenced(t, "recWrong bind", err)

		// Blank restart stays fenced until explicit BindLegacyScope(owner, 3).
		recBlank := fx.openRec(t, nil, "", "", "")
		_, err = recBlank.ReconcileLegacySwarm(ctx, sid)
		mustReviewFenced(t, "recBlank unbound reconcile", err)
		if _, err := recBlank.BindLegacyScope(ctx, "", "legacy-A", 3); err == nil {
			t.Fatal("expected empty swarm_id error")
		}
		if _, err := recBlank.BindLegacyScope(ctx, sid, "", 3); err == nil {
			t.Fatal("expected empty owner_id error")
		}
		if _, err := recBlank.BindLegacyScope(ctx, sid, "legacy-A", 0); err == nil {
			t.Fatal("expected zero epoch error")
		}
		_, err = recBlank.BindLegacyScope(ctx, "swm-missing", "legacy-A", 1)
		mustReviewFenced(t, "bind missing swarm", err)
		for _, tc := range []reviewScopeLease{{"legacy-B", 3}, {"legacy-A", 1}, {"legacy-A", 5}} {
			_, err = recBlank.BindLegacyScope(ctx, sid, tc.ownerID, tc.epoch)
			mustReviewFenced(t, fmt.Sprintf("bind(%q,%d)", tc.ownerID, tc.epoch), err)
		}
		bound, err := recBlank.BindLegacyScope(ctx, sid, "legacy-A", 3)
		if err != nil || bound.SchedulerEpoch != 3 || bound.OwnerID != "legacy-A" {
			t.Fatalf("BindLegacyScope exact failed: st=%+v err=%v", bound, err)
		}
		// Idempotent bind & idempotent rollback do not bump epoch.
		if b2, err := recBlank.BindLegacyScope(ctx, sid, "legacy-A", 3); err != nil || b2.SchedulerEpoch != 3 {
			t.Fatalf("idempotent bind failed: st=%+v err=%v", b2, err)
		}
		if rbAgain, err := recBlank.RollbackToLegacy(ctx, sid, "legacy-A"); err != nil || rbAgain.SchedulerEpoch != 3 {
			t.Fatalf("idempotent rollback failed: st=%+v err=%v", rbAgain, err)
		}
		fx.recordOpen(t, sid, 2)
		if rep, err := recBlank.ReconcileLegacySwarm(ctx, sid); err != nil || rep.EventsConsumed != 1 {
			t.Fatalf("bound recBlank reconcile failed: rep=%+v err=%v", rep, err)
		}

		// Explicit owner transferring to distinct legacy-C does not self-bind; matching restart succeeds.
		rb4, err := recCtrl.RollbackToLegacy(ctx, sid, "legacy-C")
		if err != nil || rb4.SchedulerEpoch != 4 || rb4.OwnerID != "legacy-C" {
			t.Fatalf("rollback epoch 4: st=%+v err=%v", rb4, err)
		}
		_, err = recCtrl.ReconcileLegacySwarm(ctx, sid)
		mustReviewFenced(t, "recCtrl after transfer to legacy-C", err)
		_, err = recBlank.ReconcileLegacySwarm(ctx, sid)
		mustReviewFenced(t, "recBlank retired after epoch 4", err)
		recC := fx.openRec(t, nil, "", "legacy-C", "")
		fx.recordOpen(t, sid, 3)
		if rep, err := recC.ReconcileLegacySwarm(ctx, sid); err != nil || rep.EventsConsumed != 1 {
			t.Fatalf("recC reconcile failed: rep=%+v err=%v", rep, err)
		}
		recCRestart := fx.openRec(t, nil, "", "legacy-C", "")
		fx.recordOpen(t, sid, 4)
		if rep, err := recCRestart.ReconcileLegacySwarm(ctx, sid); err != nil || rep.EventsConsumed != 1 {
			t.Fatalf("recCRestart reconcile failed: rep=%+v err=%v", rep, err)
		}
	})

	t.Run("eventum_aba_2_3_4_and_pending_ack_fencing", func(t *testing.T) {
		fx := newReviewRegFixture(t, "aba-ev")
		sid := "swm-aba-ev"
		recX1 := fx.openRec(t, nil, "owner-X", "", "")
		recX2 := fx.openRec(t, nil, "owner-X", "", "")
		recY := fx.openRec(t, nil, "owner-Y", "", "")
		cScope := recX1.wakeBridge.consumerScope(sid)

		if st, err := recX1.SchedulerHandoffToEventum(ctx, sid, "owner-X"); err != nil || st.SchedulerEpoch != 2 {
			t.Fatalf("handoff epoch 2: st=%+v err=%v", st, err)
		}
		fx.recordOpen(t, sid, 1)
		if _, err := recX1.ReconcileViaScheduler(ctx, sid); err != nil {
			t.Fatal(err)
		}
		ws2, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)
		if ws2.ActiveWriterID != scopedEpochWriterID("owner-X", 2) {
			t.Fatalf("epoch 2 ActiveWriterID=%q, want %q", ws2.ActiveWriterID, scopedEpochWriterID("owner-X", 2))
		}

		// Rollback 2->3 and verify epoch-bound fenced writer.
		if rb, err := recX2.RollbackToLegacy(ctx, sid, "legacy-1"); err != nil || rb.SchedulerEpoch != 3 {
			t.Fatalf("rollback epoch 3: st=%+v err=%v", rb, err)
		}
		ws3, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)
		if ws3.ActiveWriterID != fencedEpochWriterID("owner-X", 2) {
			t.Fatalf("rollback ActiveWriterID=%q, want %q", ws3.ActiveWriterID, fencedEpochWriterID("owner-X", 2))
		}

		// Re-handoff 3->4 to SAME owner string "owner-X" (ABA).
		if st, err := recX2.SchedulerHandoffToEventum(ctx, sid, "owner-X"); err != nil || st.SchedulerEpoch != 4 {
			t.Fatalf("re-handoff epoch 4: st=%+v err=%v", st, err)
		}
		ws4Pre, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)
		if ws4Pre.ActiveWriterID != fencedEpochWriterID("legacy-1", 3) {
			t.Fatalf("post-handoff ActiveWriterID=%q, want %q", ws4Pre.ActiveWriterID, fencedEpochWriterID("legacy-1", 3))
		}
		// Stale recX1 (bound to owner-X@e2) must be rejected everywhere.
		_, err := recX1.ReconcileViaScheduler(ctx, sid)
		mustReviewFenced(t, "stale recX1 ReconcileViaScheduler", err)
		_, err = recX1.wakeBridge.IngestSwarm(ctx, sid)
		mustReviewFenced(t, "stale recX1 IngestSwarm", err)
		_, err = recX1.SchedulerHandoffToEventum(ctx, sid, "owner-X")
		mustReviewFenced(t, "stale recX1 idempotent handoff", err)
		// Wrong-owner and blank-owner restarts rejected.
		recZ := fx.openRec(t, nil, "owner-Z", "", "")
		_, err = recZ.ReconcileViaScheduler(ctx, sid)
		mustReviewFenced(t, "wrong owner recZ", err)
		recBlank := fx.openRec(t, nil, "", "", "")
		_, err = recBlank.ReconcileViaScheduler(ctx, sid)
		mustReviewFenced(t, "blank owner recBlank", err)

		fx.recordOpen(t, sid, 2)
		if _, err := recX2.ReconcileViaScheduler(ctx, sid); err != nil {
			t.Fatalf("recX2 epoch 4 reconcile: %v", err)
		}
		ws4, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)
		if ws4.ActiveWriterID != scopedEpochWriterID("owner-X", 4) {
			t.Fatalf("epoch 4 ActiveWriterID=%q, want %q", ws4.ActiveWriterID, scopedEpochWriterID("owner-X", 4))
		}
		// WakePort rejects stale epoch-2 writer and bare owner-X.
		for _, staleW := range []string{scopedEpochWriterID("owner-X", 2), "owner-X"} {
			if _, err := fx.realWP.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
				Scope: cScope, Generation: ws4.ActiveGeneration, ThroughSeq: ws4.HighestFactSeq,
				ReceiptRef: ws4.LastAckReceipt, WriterID: staleW,
			}); err == nil || contract.ReasonOf(err) != contract.ReasonStaleEpoch {
				t.Fatalf("expected ReasonStaleEpoch for stale writer %q, got %v", staleW, err)
			}
		}

		// Crash recXCrash after SavePendingScopedAck before ack, then transfer directly to owner-Y (epoch 5).
		recXCrash := fx.openRec(t, nil, "owner-X", "", reviewCrashAfterConsumerCommitNoAck)
		fx.recordOpen(t, sid, 3)
		if _, err := recXCrash.ReconcileViaScheduler(ctx, sid); err == nil || !strings.Contains(err.Error(), string(reviewCrashAfterConsumerCommitNoAck)) {
			t.Fatalf("expected crash before ack, got %v", err)
		}
		if st, err := recX2.SchedulerHandoffToEventum(ctx, sid, "owner-Y"); err != nil || st.SchedulerEpoch != 5 || st.OwnerID != "owner-Y" {
			t.Fatalf("takeover to owner-Y: st=%+v err=%v", st, err)
		}
		_, err = recX2.ReconcileViaScheduler(ctx, sid)
		mustReviewFenced(t, "recX2 after explicit transfer to owner-Y", err)
		if n, err := recXCrash.RecoverPendingAcks(ctx); n != 0 || !errors.Is(err, errReviewSchedulerFenced) {
			t.Fatalf("retired recXCrash.RecoverPendingAcks: n=%d err=%v", n, err)
		}
		if n, err := recX1.RecoverPendingAcks(ctx); n != 0 || !errors.Is(err, errReviewSchedulerFenced) {
			t.Fatalf("retired recX1.RecoverPendingAcks: n=%d err=%v", n, err)
		}
		ws5Pre, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)
		if ws5Pre.ActiveWriterID != fencedEpochWriterID("owner-X", 4) {
			t.Fatalf("takeover fence=%q, want %q", ws5Pre.ActiveWriterID, fencedEpochWriterID("owner-X", 4))
		}
		// recY discards stale owner-X@e4 pending ack and completes cleanly as owner-Y@e5.
		if _, err := recY.ReconcileViaScheduler(ctx, sid); err != nil {
			t.Fatalf("recY takeover reconcile: %v", err)
		}
		ws5, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)
		if ws5.ActiveWriterID != scopedEpochWriterID("owner-Y", 5) || ws5.AckedThroughSeq != ws5.HighestFactSeq {
			t.Fatalf("unexpected WakePort state after Y takeover: %+v", ws5)
		}
		sk, _ := cScope.CorrelationKey()
		for _, op := range fx.recWP.snapshot() {
			if op.scopeKey == sk && op.gen == ws5.ActiveGeneration && op.op == "ack" && op.writerID == scopedEpochWriterID("owner-X", 4) && op.err == nil {
				t.Fatalf("retired owner-X@e4 ack succeeded unexpectedly: %+v", op)
			}
		}

		// External same-generation writer fence must NOT be overwritten by ack refresh.
		if err := recY.wakeBridge.hostStore.SavePendingScopedAck(
			ctx, sid, sk, ws5.ActiveGeneration, ws5.HighestFactSeq, 3, ws5.LastAckReceipt, scopedEpochWriterID("owner-Y", 5), "{}", "owner-Y", 5,
		); err != nil {
			t.Fatal(err)
		}
		if _, err := fx.realWP.FenceScopedWriter(ctx, cScope, ws5.ActiveGeneration, "external-fence"); err != nil {
			t.Fatal(err)
		}
		if n, err := recY.RecoverPendingAcks(ctx); n != 0 || err == nil || contract.ReasonOf(err) != contract.ReasonStaleEpoch {
			t.Fatalf("expected external writer fence to fail closed with ReasonStaleEpoch, got n=%d err=%v", n, err)
		}
		if wsExt, _, _ := fx.realWP.LookupScopedWake(ctx, cScope); wsExt.ActiveWriterID != "external-fence" {
			t.Fatalf("ack refresh overwrote external fence: got %q", wsExt.ActiveWriterID)
		}

		// Corrupt/missing PendingAckWriterID fails closed without acking.
		if err := recY.wakeBridge.hostStore.SavePendingScopedAck(
			ctx, sid, sk, ws5.ActiveGeneration, ws5.HighestFactSeq, 3, "rcpt-empty-writer", "", "{}", "owner-Y", 5,
		); err != nil {
			t.Fatal(err)
		}
		acksBefore := recY.MetricsSnapshot().AckCalls
		if n, err := recY.RecoverPendingAcks(ctx); n != 0 || !errors.Is(err, errReviewSchedulerFenced) {
			t.Fatalf("expected empty PendingAckWriterID to fail closed, got n=%d err=%v", n, err)
		}
		if recY.MetricsSnapshot().AckCalls != acksBefore {
			t.Fatal("empty PendingAckWriterID unexpectedly called AcknowledgeScoped")
		}
	})
}

// TestEventumReviewWake_TwoScopeConcurrentHandoffAndDispatch verifies zero
// writer cross-talk and zero data races across concurrent handoffs, wakes, and
// acks for two scopes (single-host and multi-instance), plus selective
// RecoverPendingAcks across mixed-ownership scopes.
func TestEventumReviewWake_TwoScopeConcurrentHandoffAndDispatch(t *testing.T) {
	ctx := context.Background()

	t.Run("single_host_concurrent_two_scopes_no_crosstalk", func(t *testing.T) {
		fx := newReviewRegFixture(t, "two-single")
		sidA, sidB := "swm-two-A", "swm-two-B"
		rec := fx.openRec(t, nil, "", "", "")

		var (
			wg       sync.WaitGroup
			errA     error
			errB     error
			stA, stB eventumReviewSchedulerState
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			stA, errA = rec.SchedulerHandoffToEventum(ctx, sidA, "owner-X")
		}()
		go func() {
			defer wg.Done()
			stB, errB = rec.SchedulerHandoffToEventum(ctx, sidB, "owner-Y")
		}()
		wg.Wait()
		if errA != nil || errB != nil {
			t.Fatalf("concurrent handoffs failed: errA=%v errB=%v", errA, errB)
		}

		for i := uint64(1); i <= 5; i++ {
			fx.recordOpen(t, sidA, i)
			fx.recordOpen(t, sidB, i)
			wg.Add(2)
			go func() {
				defer wg.Done()
				if _, err := rec.ReconcileViaScheduler(ctx, sidA); err != nil && errA == nil {
					errA = err
				}
			}()
			go func() {
				defer wg.Done()
				if _, err := rec.ReconcileViaScheduler(ctx, sidB); err != nil && errB == nil {
					errB = err
				}
			}()
			wg.Wait()
		}
		if errA != nil || errB != nil {
			t.Fatalf("concurrent dispatches failed: errA=%v errB=%v", errA, errB)
		}

		scA := rec.wakeBridge.consumerScope(sidA)
		scB := rec.wakeBridge.consumerScope(sidB)
		skA, _ := scA.CorrelationKey()
		skB, _ := scB.CorrelationKey()
		wantA := scopedEpochWriterID("owner-X", stA.SchedulerEpoch)
		wantB := scopedEpochWriterID("owner-Y", stB.SchedulerEpoch)
		var seenA, seenB int
		for _, op := range fx.recWP.snapshot() {
			switch op.scopeKey {
			case skA:
				seenA++
				if op.writerID != wantA {
					t.Fatalf("scope A %s used wrong writer %q, want %q", op.op, op.writerID, wantA)
				}
			case skB:
				seenB++
				if op.writerID != wantB {
					t.Fatalf("scope B %s used wrong writer %q, want %q", op.op, op.writerID, wantB)
				}
			}
		}
		if seenA < 2 || seenB < 2 {
			t.Fatalf("expected fence+ack on both scopes, got seenA=%d seenB=%d", seenA, seenB)
		}
		wsA, _, _ := fx.realWP.LookupScopedWake(ctx, scA)
		wsB, _, _ := fx.realWP.LookupScopedWake(ctx, scB)
		if wsA.ActiveWriterID != wantA || wsB.ActiveWriterID != wantB {
			t.Fatalf("ActiveWriterID mismatch: A=%q(want %q) B=%q(want %q)", wsA.ActiveWriterID, wantA, wsB.ActiveWriterID, wantB)
		}
	})

	t.Run("two_instances_concurrent_and_selective_pending_ack_recovery", func(t *testing.T) {
		fx := newReviewRegFixture(t, "two-multi")
		sidA, sidB := "swm-m-A", "swm-m-B"
		recX := fx.openRec(t, nil, "owner-X", "", "")
		recY := fx.openRec(t, nil, "owner-Y", "", "")

		stA, err := recX.SchedulerHandoffToEventum(ctx, sidA, "owner-X")
		if err != nil {
			t.Fatal(err)
		}
		stB, err := recY.SchedulerHandoffToEventum(ctx, sidB, "owner-Y")
		if err != nil {
			t.Fatal(err)
		}
		_, err = recX.ReconcileViaScheduler(ctx, sidB)
		mustReviewFenced(t, "recX on sidB", err)
		_, err = recY.ReconcileViaScheduler(ctx, sidA)
		mustReviewFenced(t, "recY on sidA", err)

		var wg sync.WaitGroup
		var errX, errY error
		for i := uint64(1); i <= 6; i++ {
			fx.recordOpen(t, sidA, i)
			fx.recordOpen(t, sidB, i)
			wg.Add(2)
			go func() {
				defer wg.Done()
				if _, err := recX.ReconcileViaScheduler(ctx, sidA); err != nil && errX == nil {
					errX = err
				}
			}()
			go func() {
				defer wg.Done()
				if _, err := recY.ReconcileViaScheduler(ctx, sidB); err != nil && errY == nil {
					errY = err
				}
			}()
			wg.Wait()
		}
		if errX != nil || errY != nil {
			t.Fatalf("multi-instance concurrent dispatch failed: errX=%v errY=%v", errX, errY)
		}

		// Stage pre-ack crash on BOTH sidA (owner-X) and sidB (owner-Y).
		recXCrash := fx.openRec(t, nil, "owner-X", "", reviewCrashAfterConsumerCommitNoAck)
		recYCrash := fx.openRec(t, nil, "owner-Y", "", reviewCrashAfterConsumerCommitNoAck)
		fx.recordOpen(t, sidA, 7)
		fx.recordOpen(t, sidB, 7)
		if _, err := recXCrash.ReconcileViaScheduler(ctx, sidA); err == nil {
			t.Fatal("expected recXCrash failure")
		}
		if _, err := recYCrash.ReconcileViaScheduler(ctx, sidB); err == nil {
			t.Fatal("expected recYCrash failure")
		}
		// recX recovers sidA (1) and reports errReviewSchedulerFenced for sidB without clearing sidB.
		recovered, err := recX.RecoverPendingAcks(ctx)
		if recovered != 1 || !errors.Is(err, errReviewSchedulerFenced) {
			t.Fatalf("recX.RecoverPendingAcks: recovered=%d err=%v", recovered, err)
		}
		if progB, ok, _ := recY.wakeBridge.hostStore.GetConsumerProgress(ctx, sidB); !ok || progB.PendingAckThroughSeq == 0 {
			t.Fatalf("recX erroneously cleared sidB pending ack: ok=%t prog=%+v", ok, progB)
		}
		// recY then cleanly recovers sidB.
		if recYCount, err := recY.RecoverPendingAcks(ctx); err != nil || recYCount != 1 {
			t.Fatalf("recY.RecoverPendingAcks: count=%d err=%v", recYCount, err)
		}
		scA := recX.wakeBridge.consumerScope(sidA)
		scB := recY.wakeBridge.consumerScope(sidB)
		skA, _ := scA.CorrelationKey()
		skB, _ := scB.CorrelationKey()
		wantA := scopedEpochWriterID("owner-X", stA.SchedulerEpoch)
		wantB := scopedEpochWriterID("owner-Y", stB.SchedulerEpoch)
		for _, op := range fx.recWP.snapshot() {
			if op.scopeKey == skA && op.writerID != wantA {
				t.Fatalf("multi-instance scope A %s used wrong writer %q, want %q", op.op, op.writerID, wantA)
			}
			if op.scopeKey == skB && op.writerID != wantB {
				t.Fatalf("multi-instance scope B %s used wrong writer %q, want %q", op.op, op.writerID, wantB)
			}
		}
		wsA, _, _ := fx.realWP.LookupScopedWake(ctx, scA)
		wsB, _, _ := fx.realWP.LookupScopedWake(ctx, scB)
		if wsA.ActiveWriterID != wantA || wsB.ActiveWriterID != wantB {
			t.Fatalf("writer mismatch after selective recovery: A=%q B=%q", wsA.ActiveWriterID, wsB.ActiveWriterID)
		}
	})
}

// TestEventumReviewWake_AtomicBaselineCursorParseAndNotFoundRollbackRace covers
// atomic handoff baseline rollback/commit, Freeze/Commit epoch CAS, after-freeze
// contention, strict ParseReviewCursorSeq failure on handoff/rollback, and the
// !found concurrent-insert race in RollbackToLegacy.
func TestEventumReviewWake_AtomicBaselineCursorParseAndNotFoundRollbackRace(t *testing.T) {
	ctx := context.Background()

	t.Run("atomic_baseline_seed_and_epoch_cas", func(t *testing.T) {
		fx := newReviewRegFixture(t, "atom")
		sid := "swm-atom"
		rec := fx.openRec(t, nil, "owner-A", "legacy-A", "")
		fx.recordOpen(t, sid, 1)
		fx.recordOpen(t, sid, 2)
		if _, err := rec.ReconcileLegacySwarm(ctx, sid); err != nil {
			t.Fatal(err)
		}

		// CommitSchedulerHandoff CAS fails when unfrozen or on wrong epoch, leaving ingress empty.
		hs := rec.wakeBridge.hostStore
		_, err := hs.CommitSchedulerHandoff(ctx, sid, "eventum", "owner-A", "legacy-A", 1, "2", 2, 0, &reviewHandoffBaseline{ScopeKey: "k", FloorSeq: 2})
		mustReviewFenced(t, "commit while unfrozen", err)
		_, err = hs.FreezeSchedulerAdmission(ctx, sid, "eventum", 1)
		mustReviewFenced(t, "freeze wrong scheduler", err)
		_, err = hs.FreezeSchedulerAdmission(ctx, sid, "legacy", 99)
		mustReviewFenced(t, "freeze wrong epoch", err)
		if _, found, _ := hs.GetIngress(ctx, sid); found {
			t.Fatal("failed CAS handoff unexpectedly seeded ingress row")
		}

		// Inject failure right before COMMIT inside CommitSchedulerHandoff: both registry and ingress roll back.
		boom := errors.New("injected-commit-failure")
		hs.beforeCommitHandoffHook = func(string) error { return boom }
		if _, err := rec.SchedulerHandoffToEventum(ctx, sid, "owner-A"); !errors.Is(err, boom) {
			t.Fatalf("expected boom on handoff commit, got %v", err)
		}
		hs.beforeCommitHandoffHook = nil
		stMid, found, _ := hs.GetSchedulerState(ctx, sid)
		if !found || !stMid.AdmissionFrozen || stMid.ActiveScheduler != "legacy" || stMid.SchedulerEpoch != 1 {
			t.Fatalf("expected registry frozen at legacy epoch 1 after rollback, got found=%t st=%+v", found, stMid)
		}
		if ing, ingFound, _ := hs.GetIngress(ctx, sid); ingFound {
			t.Fatalf("failed CommitSchedulerHandoff leaked ingress baseline: %+v", ing)
		}
		// Double-freeze while already frozen fails CAS.
		_, err = hs.FreezeSchedulerAdmission(ctx, sid, "legacy", 1)
		mustReviewFenced(t, "freeze already frozen", err)

		// Wrong prevEpoch CAS while frozen fails and keeps ingress empty.
		_, err = hs.CommitSchedulerHandoff(ctx, sid, "eventum", "owner-A", "legacy-A", 2, "2", 2, 0, &reviewHandoffBaseline{ScopeKey: "k", FloorSeq: 2})
		mustReviewFenced(t, "commit wrong prevEpoch", err)
		if _, ingFound, _ := hs.GetIngress(ctx, sid); ingFound {
			t.Fatal("wrong-epoch commit leaked ingress baseline")
		}

		// Retry completes atomically: epoch 2 and submitted_seq == 2.
		stOK, err := rec.SchedulerHandoffToEventum(ctx, sid, "owner-A")
		if err != nil || stOK.ActiveScheduler != "eventum" || stOK.SchedulerEpoch != 2 || stOK.AdmissionFrozen {
			t.Fatalf("retry handoff failed: st=%+v err=%v", stOK, err)
		}
		ingOK, ingFound, _ := hs.GetIngress(ctx, sid)
		if !ingFound || ingOK.SubmittedSeq != 2 || ingOK.DiscoveredSeq != 2 {
			t.Fatalf("expected atomic baseline floor 2, got found=%t ing=%+v", ingFound, ingOK)
		}
	})

	t.Run("after_freeze_contention_fails_stale_waiter", func(t *testing.T) {
		fx := newReviewRegFixture(t, "freeze-race")
		sid := "swm-freeze-race"
		recA := fx.openRec(t, nil, "owner-A", "legacy-A", "")
		recB := fx.openRec(t, nil, "owner-B", "legacy-A", "")
		if _, err := recA.ReconcileLegacySwarm(ctx, sid); err != nil {
			t.Fatal(err)
		}
		entered, release := make(chan struct{}), make(chan struct{})
		recA.afterFreezeHook = func(string, string) { close(entered); <-release }
		errCh := make(chan error, 1)
		go func() { _, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-A"); errCh <- err }()
		<-entered
		if st, err := recB.SchedulerHandoffToEventum(ctx, sid, "owner-B"); err != nil || st.OwnerID != "owner-B" || st.SchedulerEpoch != 2 {
			t.Fatalf("recB takeover of frozen handoff failed: st=%+v err=%v", st, err)
		}
		close(release)
		mustReviewFenced(t, "stale recA after recB committed handoff", <-errCh)
	})

	t.Run("parse_review_cursor_error_fails_closed", func(t *testing.T) {
		fx := newReviewRegFixture(t, "bad-cur")
		sid := "swm-bad-cur"
		rec := fx.openRec(t, nil, "owner-A", "legacy-A", "")
		if _, err := rec.ReconcileLegacySwarm(ctx, sid); err != nil {
			t.Fatal(err)
		}
		if err := rec.store.SaveCursor(ctx, reviewScopeKeyFor(sid), evnectere.ReviewCursor("corrupt-cursor"), fx.clk.Now()); err != nil {
			t.Fatal(err)
		}
		if _, err := rec.SchedulerHandoffToEventum(ctx, sid, "owner-A"); err == nil || !strings.Contains(err.Error(), "parse handoff cursor") {
			t.Fatalf("expected parse handoff cursor error, got %v", err)
		}
		// Repair cursor, complete handoff, corrupt again, verify RollbackToLegacy fails closed.
		if err := rec.store.SaveCursor(ctx, reviewScopeKeyFor(sid), evnectere.FormatReviewCursorSeq(1), fx.clk.Now()); err != nil {
			t.Fatal(err)
		}
		if _, err := rec.SchedulerHandoffToEventum(ctx, sid, "owner-A"); err != nil {
			t.Fatal(err)
		}
		if err := rec.store.SaveCursor(ctx, reviewScopeKeyFor(sid), evnectere.ReviewCursor("not-a-seq"), fx.clk.Now()); err != nil {
			t.Fatal(err)
		}
		if _, err := rec.RollbackToLegacy(ctx, sid, "legacy-A"); err == nil || !strings.Contains(err.Error(), "parse rollback cursor") {
			t.Fatalf("expected parse rollback cursor error, got %v", err)
		}
		st, found, _ := rec.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
		if !found || !st.AdmissionFrozen || st.ActiveScheduler != "eventum" || st.SchedulerEpoch != 2 {
			t.Fatalf("corrupt rollback cursor must leave scope frozen at eventum epoch 2, got found=%t st=%+v", found, st)
		}
	})

	t.Run("rollback_not_found_concurrent_insert_race", func(t *testing.T) {
		fx := newReviewRegFixture(t, "rb-race")
		recPeer := fx.openRec(t, nil, "owner-E", "other-legacy", "")
		for _, tc := range []struct {
			name        string
			insertSched string
			insertOwner string
			freeze      bool
		}{
			{name: "concurrent_eventum_row", insertSched: "eventum", insertOwner: "owner-E"},
			{name: "concurrent_other_legacy_owner", insertSched: "legacy", insertOwner: "other-legacy"},
			{name: "concurrent_frozen_same_owner", insertSched: "legacy", insertOwner: "legacy-target", freeze: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sid := "swm-rbrace-" + tc.name
				rec := fx.openRec(t, nil, "", "legacy-target", "")
				rec.afterRollbackLookupNotFoundHook = func(string) {
					if _, err := recPeer.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, tc.insertSched, tc.insertOwner); err != nil {
						t.Errorf("concurrent EnsureSchedulerState: %v", err)
					}
					if tc.freeze {
						if _, err := recPeer.wakeBridge.hostStore.FreezeSchedulerAdmission(ctx, sid, tc.insertSched, 1); err != nil {
							t.Errorf("concurrent FreezeSchedulerAdmission: %v", err)
						}
					}
				}
				st, err := rec.RollbackToLegacy(ctx, sid, "legacy-target")
				if err != nil {
					t.Fatalf("RollbackToLegacy: %v", err)
				}
				if st.ActiveScheduler != "legacy" || st.AdmissionFrozen || st.OwnerID != "legacy-target" || st.SchedulerEpoch != 2 {
					t.Fatalf("expected clean transition to unfrozen legacy-target epoch 2, got %+v", st)
				}
			})
		}
	})
}

// TestEventumReviewWake_StaleBoundCallerTakeoverRejectedBeforeFreeze verifies
// that an instance already holding a retired/mismatched per-scope lease cannot
// bypass idempotent admitScope by passing a different target owner (for either
// SchedulerHandoffToEventum or RollbackToLegacy), cannot freeze or alter the
// durable row, and cannot sneak back in via cross-side BindLegacyScope or
// dispatch — while unbound controller instances and unaffected scopes remain
// permitted.
func TestEventumReviewWake_StaleBoundCallerTakeoverRejectedBeforeFreeze(t *testing.T) {
	ctx := context.Background()

	assertDurable := func(t *testing.T, label string, hs *eventumReviewHostStore, sid, wantSched, wantOwner string, wantEpoch uint64, wantFrozen bool) {
		t.Helper()
		st, found, err := hs.GetSchedulerState(ctx, sid)
		if err != nil || !found {
			t.Fatalf("%s: GetSchedulerState found=%t err=%v", label, found, err)
		}
		if st.ActiveScheduler != wantSched || st.OwnerID != wantOwner || st.SchedulerEpoch != wantEpoch || st.AdmissionFrozen != wantFrozen {
			t.Fatalf("%s: durable state=%+v, want active=%s owner=%s epoch=%d frozen=%t",
				label, st, wantSched, wantOwner, wantEpoch, wantFrozen)
		}
	}

	t.Run("retired_eventum_different_target_and_cross_side_blocked", func(t *testing.T) {
		fx := newReviewRegFixture(t, "stale-takeover-ev")
		sid := "swm-stale-ev"
		sidOther := "swm-stale-other"
		// recA has matching LegacyOwnerID="legacy-A" to prove cross-side admission
		// cannot adopt legacy-A after retirement either.
		recA := fx.openRec(t, nil, "owner-A", "legacy-A", "")
		recB := fx.openRec(t, nil, "owner-B", "legacy-B", "")
		recCtrl := fx.openRec(t, nil, "", "", "")
		hs := recCtrl.wakeBridge.hostStore
		cScope := recA.wakeBridge.consumerScope(sid)

		// A takes epoch 2 and drives one event so WakePort pins owner-A@e2.
		if st, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-A"); err != nil || st.SchedulerEpoch != 2 {
			t.Fatalf("handoff A/2: st=%+v err=%v", st, err)
		}
		fx.recordOpen(t, sid, 1)
		if _, err := recA.ReconcileViaScheduler(ctx, sid); err != nil {
			t.Fatalf("recA reconcile: %v", err)
		}

		// Unbound B takes epoch 3 and reconciles event 2 (ActiveWriterID=owner-B@e3).
		if st, err := recB.SchedulerHandoffToEventum(ctx, sid, "owner-B"); err != nil || st.OwnerID != "owner-B" || st.SchedulerEpoch != 3 {
			t.Fatalf("handoff B/3: st=%+v err=%v", st, err)
		}
		fx.recordOpen(t, sid, 2)
		if _, err := recB.ReconcileViaScheduler(ctx, sid); err != nil {
			t.Fatalf("recB reconcile: %v", err)
		}
		wsBefore, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)

		// Retired A (bound to owner-A@e2) tries different targets ("owner-A", "owner-C")
		// and rollback ("legacy-A") while B holds unfrozen epoch 3.
		fencedBefore := recA.MetricsSnapshot().FencedRejections
		for _, tc := range []struct {
			label string
			fn    func() error
		}{
			{"handoff to self owner-A", func() error { _, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-A"); return err }},
			{"handoff to third owner-C", func() error { _, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-C"); return err }},
			{"rollback to legacy-A", func() error { _, err := recA.RollbackToLegacy(ctx, sid, "legacy-A"); return err }},
		} {
			mustReviewFenced(t, tc.label, tc.fn())
			assertDurable(t, tc.label, hs, sid, "eventum", "owner-B", 3, false)
		}
		if got := recA.MetricsSnapshot().FencedRejections - fencedBefore; got != 3 {
			t.Fatalf("expected 3 fenced rejections, got %d", got)
		}
		wsAfter, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)
		if wsAfter.ActiveWriterID != wsBefore.ActiveWriterID || wsAfter.ActiveGeneration != wsBefore.ActiveGeneration {
			t.Fatalf("WakePort mutated by retired caller: before=%+v after=%+v", wsBefore, wsAfter)
		}
		_, err := recA.ReconcileViaScheduler(ctx, sid)
		mustReviewFenced(t, "recA still fenced after rejected takeover", err)

		// Even if B/3 is already frozen, retired A must not commit A/4 on top of it.
		if _, err := hs.FreezeSchedulerAdmission(ctx, sid, "eventum", 3); err != nil {
			t.Fatalf("freeze B/3: %v", err)
		}
		_, err = recA.SchedulerHandoffToEventum(ctx, sid, "owner-A")
		mustReviewFenced(t, "retired A takeover of frozen B/3", err)
		assertDurable(t, "frozen B/3 unchanged", hs, sid, "eventum", "owner-B", 3, true)

		// Legitimate unbound controller can finish frozen B/3 -> C/4 and then C/4 -> D/5 -> legacy-A/6.
		st4, err := recCtrl.SchedulerHandoffToEventum(ctx, sid, "owner-C")
		if err != nil || st4.OwnerID != "owner-C" || st4.SchedulerEpoch != 4 || st4.AdmissionFrozen {
			t.Fatalf("unbound controller frozen handoff C/4: st=%+v err=%v", st4, err)
		}
		recCtrl2 := fx.openRec(t, nil, "", "", "")
		st5, err := recCtrl2.SchedulerHandoffToEventum(ctx, sid, "owner-D")
		if err != nil || st5.OwnerID != "owner-D" || st5.SchedulerEpoch != 5 || st5.AdmissionFrozen {
			t.Fatalf("unbound controller handoff D/5: st=%+v err=%v", st5, err)
		}
		recCtrl3 := fx.openRec(t, nil, "", "", "")
		rb6, err := recCtrl3.RollbackToLegacy(ctx, sid, "legacy-A")
		if err != nil || rb6.ActiveScheduler != "legacy" || rb6.OwnerID != "legacy-A" || rb6.SchedulerEpoch != 6 || rb6.AdmissionFrozen {
			t.Fatalf("unbound controller rollback legacy-A/6: st=%+v err=%v", rb6, err)
		}

		// Retired A (evLease=owner-A@e2) cannot hijack legacy-A/6, re-bind, or run legacy reconcile.
		for _, tc := range []struct {
			label string
			fn    func() error
		}{
			{"retired A handoff over legacy-A/6", func() error { _, err := recA.SchedulerHandoffToEventum(ctx, sid, "owner-A"); return err }},
			{"retired A rollback different target", func() error { _, err := recA.RollbackToLegacy(ctx, sid, "legacy-Z"); return err }},
			{"retired A BindLegacyScope", func() error { _, err := recA.BindLegacyScope(ctx, sid, "legacy-A", 6); return err }},
			{"retired A ReconcileLegacySwarm", func() error { _, err := recA.ReconcileLegacySwarm(ctx, sid); return err }},
		} {
			mustReviewFenced(t, tc.label, tc.fn())
			assertDurable(t, tc.label, hs, sid, "legacy", "legacy-A", 6, false)
		}

		// Scope isolation: retirement on sid does not block recA on unrelated sidOther.
		if stOther, err := recA.SchedulerHandoffToEventum(ctx, sidOther, "owner-A"); err != nil || stOther.OwnerID != "owner-A" || stOther.SchedulerEpoch != 2 {
			t.Fatalf("unrelated scope handoff failed: st=%+v err=%v", stOther, err)
		}
	})

	t.Run("retired_legacy_voluntary_transfer_and_missing_row", func(t *testing.T) {
		fx := newReviewRegFixture(t, "stale-takeover-leg")
		sid := "swm-stale-leg"
		recL1 := fx.openRec(t, nil, "owner-B", "legacy-A", "")
		recB := fx.openRec(t, nil, "owner-B", "legacy-B", "")
		recCtrl := fx.openRec(t, nil, "ctrl-id", "ctrl-leg", "")
		hs := recCtrl.wakeBridge.hostStore

		if _, err := recL1.ReconcileLegacySwarm(ctx, sid); err != nil {
			t.Fatalf("recL1 epoch 1: %v", err)
		}
		// Unbound explicit-ID controller transfers legacy-A/1 -> owner-B/2 without self-binding.
		if st, err := recCtrl.SchedulerHandoffToEventum(ctx, sid, "owner-B"); err != nil || st.OwnerID != "owner-B" || st.SchedulerEpoch != 2 {
			t.Fatalf("ctrl handoff B/2: st=%+v err=%v", st, err)
		}
		// Retired recL1 (even with matching WriterID="owner-B") is blocked from taking back or adopting B/2.
		for _, tc := range []struct {
			label string
			fn    func() error
		}{
			{"recL1 rollback to legacy-A", func() error { _, err := recL1.RollbackToLegacy(ctx, sid, "legacy-A"); return err }},
			{"recL1 rollback to legacy-Z", func() error { _, err := recL1.RollbackToLegacy(ctx, sid, "legacy-Z"); return err }},
			{"recL1 handoff to owner-B", func() error { _, err := recL1.SchedulerHandoffToEventum(ctx, sid, "owner-B"); return err }},
			{"recL1 handoff to owner-Z", func() error { _, err := recL1.SchedulerHandoffToEventum(ctx, sid, "owner-Z"); return err }},
			{"recL1 ReconcileViaScheduler", func() error { _, err := recL1.ReconcileViaScheduler(ctx, sid); return err }},
		} {
			mustReviewFenced(t, tc.label, tc.fn())
			assertDurable(t, tc.label, hs, sid, "eventum", "owner-B", 2, false)
		}

		// Active owner recB adopts owner-B/2, voluntarily transfers to owner-C/3 (no self-bind),
		// and is immediately retired against reclaiming B or rolling back.
		if _, err := recB.ReconcileViaScheduler(ctx, sid); err != nil {
			t.Fatalf("recB adopt B/2: %v", err)
		}
		if st, err := recB.SchedulerHandoffToEventum(ctx, sid, "owner-C"); err != nil || st.OwnerID != "owner-C" || st.SchedulerEpoch != 3 {
			t.Fatalf("recB voluntary transfer C/3: st=%+v err=%v", st, err)
		}
		_, err := recB.SchedulerHandoffToEventum(ctx, sid, "owner-B")
		mustReviewFenced(t, "recB reclaim after voluntary transfer", err)
		_, err = recB.RollbackToLegacy(ctx, sid, "legacy-B")
		mustReviewFenced(t, "recB rollback after voluntary transfer", err)
		assertDurable(t, "owner-C/3 unchanged", hs, sid, "eventum", "owner-C", 3, false)

		// Unbound explicit-ID controller remains unbound and rolls back owner-C/3 -> legacy-A/4 (ABA for recL1).
		if rb, err := recCtrl.RollbackToLegacy(ctx, sid, "legacy-A"); err != nil || rb.OwnerID != "legacy-A" || rb.SchedulerEpoch != 4 {
			t.Fatalf("ctrl rollback legacy-A/4: st=%+v err=%v", rb, err)
		}
		_, err = recL1.RollbackToLegacy(ctx, sid, "legacy-Z")
		mustReviewFenced(t, "recL1 different-target rollback after ABA", err)
		_, err = recL1.SchedulerHandoffToEventum(ctx, sid, "owner-Z")
		mustReviewFenced(t, "recL1 handoff after ABA", err)
		assertDurable(t, "legacy-A/4 unchanged", hs, sid, "legacy", "legacy-A", 4, false)

		// Unbound fresh instance with explicit LegacyOwnerID="legacy-L2" cannot adopt,
		// bind, or idempotently roll back to durable "legacy-A/4", leaving state unfrozen
		// and unchanged; it CAN transition to "legacy-L2/5" as an unbound replacement.
		recL2 := fx.openRec(t, nil, "owner-L2", "legacy-L2", "")
		for _, tc := range []struct {
			label string
			fn    func() error
		}{
			{"recL2 reconcile legacy-A/4", func() error { _, err := recL2.ReconcileLegacySwarm(ctx, sid); return err }},
			{"recL2 bind legacy-A/4", func() error { _, err := recL2.BindLegacyScope(ctx, sid, "legacy-A", 4); return err }},
			{"recL2 idempotent rollback legacy-A/4", func() error { _, err := recL2.RollbackToLegacy(ctx, sid, "legacy-A"); return err }},
		} {
			mustReviewFenced(t, tc.label, tc.fn())
			assertDurable(t, tc.label, hs, sid, "legacy", "legacy-A", 4, false)
		}
		if rb5, err := recL2.RollbackToLegacy(ctx, sid, "legacy-L2"); err != nil || rb5.OwnerID != "legacy-L2" || rb5.SchedulerEpoch != 5 || rb5.AdmissionFrozen {
			t.Fatalf("unbound legacy-L2 replacement rollback: st=%+v err=%v", rb5, err)
		}

		// Missing durable row with a held in-memory lease fails closed without inserting a row.
		sidGhost := "swm-stale-ghost"
		recB.wakeBridge.bindScopeAfterHandoff(sidGhost, "owner-B", 2)
		_, err = recB.SchedulerHandoffToEventum(ctx, sidGhost, "owner-B")
		mustReviewFenced(t, "ghost handoff", err)
		_, err = recB.RollbackToLegacy(ctx, sidGhost, "legacy-B")
		mustReviewFenced(t, "ghost rollback", err)
		if _, found, err := hs.GetSchedulerState(ctx, sidGhost); err != nil || found {
			t.Fatalf("stale caller inserted missing row: found=%t err=%v", found, err)
		}
	})
}
