package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type gapInjectReviewPort struct {
	evnectere.ReviewPort
	mu            sync.Mutex
	opaque        bool
	observeFn     func(scope evnectere.ReviewScope, after evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, bool, error)
	snapshotFn    func(scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, bool, error)
	observeCalls  atomic.Int64
	snapshotCalls atomic.Int64
	repairCalls   atomic.Int64
	lastSnapSlots atomic.Int64
}

func (p *gapInjectReviewPort) Unwrap() evnectere.ReviewPort {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	intercepted := p.opaque || p.observeFn != nil || p.snapshotFn != nil
	p.mu.Unlock()
	if intercepted {
		return nil
	}
	return p.ReviewPort
}

type opaqueReviewPort struct {
	inner evnectere.ReviewPort
}

func (o *opaqueReviewPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	return o.inner.ReviewCapabilities(ctx)
}

func (o *opaqueReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, afterCursor evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	return o.inner.ObserveReviews(ctx, scope, afterCursor)
}

func (o *opaqueReviewPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	return o.inner.SnapshotReviews(ctx, scope)
}

func (o *opaqueReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	return o.inner.RepairPendingSlot(ctx, req)
}

func (o *opaqueReviewPort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey, expectedCanonicalDigest string) (evnectere.RepairLookupResult, error) {
	return o.inner.LookupRepair(ctx, scope, effectKey, expectedCanonicalDigest)
}

type cycleReviewPort struct {
	evnectere.ReviewPort
	next evnectere.ReviewPort
}

func (c *cycleReviewPort) Unwrap() evnectere.ReviewPort {
	if c == nil {
		return nil
	}
	return c.next
}

func (p *gapInjectReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, afterCursor evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	p.observeCalls.Add(1)
	p.mu.Lock()
	fn := p.observeFn
	p.mu.Unlock()
	if fn != nil {
		if resp, handled, err := fn(scope, afterCursor); handled {
			return resp, err
		}
	}
	return p.ReviewPort.ObserveReviews(ctx, scope, afterCursor)
}

func (p *gapInjectReviewPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	p.snapshotCalls.Add(1)
	p.mu.Lock()
	fn := p.snapshotFn
	p.mu.Unlock()
	if fn != nil {
		if snap, handled, err := fn(scope); handled {
			p.lastSnapSlots.Store(int64(len(snap.Slots)))
			return snap, err
		}
	}
	snap, err := p.ReviewPort.SnapshotReviews(ctx, scope)
	p.lastSnapSlots.Store(int64(len(snap.Slots)))
	return snap, err
}

func (p *gapInjectReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	p.repairCalls.Add(1)
	return p.ReviewPort.RepairPendingSlot(ctx, req)
}

type gapTestFixture struct {
	dir     string
	clk     *wakeTestClock
	memPort *evnectere.MemoryReviewPort
	realWP  trigger.WakePort
	recWP   *recordingWriterWakePort
	hostDB  string
	srcID   string
}

func newGapTestFixture(t *testing.T, tag string, maxHistory int) *gapTestFixture {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC))
	srcID := "src-gap-" + tag
	memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{
		Clock:                    clk,
		SourceID:                 srcID,
		ConditionalRepairEnabled: true,
		MaxEventHistory:          maxHistory,
	})
	wakeDB := filepath.Join(dir, "eventum", "gap_wake.db")
	if err := os.MkdirAll(filepath.Dir(wakeDB), 0o755); err != nil {
		t.Fatal(err)
	}
	realWP, err := trigger.OpenWakePort(ctx, trigger.WakeConfig{
		DBPath:             wakeDB,
		Namespace:          defaultEventumReviewNamespace,
		Principal:          defaultEventumReviewPrincipal,
		OwnerID:            "host-gap-" + tag,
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
	return &gapTestFixture{
		dir:     dir,
		clk:     clk,
		memPort: memPort,
		realWP:  realWP,
		recWP:   &recordingWriterWakePort{WakePort: realWP},
		hostDB:  filepath.Join(dir, "eventum", "gap_host.db"),
		srcID:   srcID,
	}
}

func (f *gapTestFixture) openRec(
	t *testing.T,
	port evnectere.ReviewPort,
	mode eventumReviewMode,
	writerID, legacyOwner string,
	autoHandoff bool,
	crashHook func(context.Context, eventumReviewCrashPoint, string) error,
	limits eventumReviewPageLimits,
) *eventumReviewReconciler {
	t.Helper()
	if port == nil {
		port = f.memPort
	}
	cfg := eventumReviewConfig{
		DataDir: f.dir,
		Port:    port,
		Clock:   f.clk,
		Mode:    mode,
	}
	if mode != eventumReviewModeLegacy {
		cfg.Wake = &eventumReviewWakeOptions{
			WakePort:      f.recWP,
			HostDBPath:    f.hostDB,
			WriterID:      writerID,
			LegacyOwnerID: legacyOwner,
			AutoHandoff:   autoHandoff,
			CrashHook:     crashHook,
			PageLimits:    limits,
		}
		if mode == eventumReviewModeShadow {
			cfg.Wake.WakePort = nil
			cfg.Wake.HostDBPath = filepath.Join(f.dir, "eventum", "gap_shadow_host.db")
			cfg.Wake.WakeDBPath = filepath.Join(f.dir, "eventum", "gap_shadow_wake.db")
		}
	}
	r, err := newEventumReviewReconciler(cfg)
	if err != nil {
		t.Fatalf("newEventumReviewReconciler(%q,%q): %v", mode, writerID, err)
	}
	t.Cleanup(r.Stop)
	return r
}

func (f *gapTestFixture) recordOpen(t *testing.T, swarmID, taskName string, seqHint uint64) uint64 {
	t.Helper()
	ev := newWakeReviewEvent(f.srcID, swarmID, taskName, "slot-1", seqHint, 1,
		evnectere.EventSlotOpened, evnectere.SlotPending, f.clk.Now(), "rev-a", fmt.Sprintf("asg-%s", taskName), nil, false)
	ev.Slot.PinnedReviewer = ""
	ev.Slot.PolicyAllowsSubstitution = true
	ev.CandidateReplacements = []evnectere.ReviewerIdentity{
		{MemberName: "rev-b", AgentID: "rev-b-agent", ModelFamily: "claude", Eligible: true, Active: true},
	}
	got, err := f.memPort.RecordEvent(ev)
	if err != nil {
		t.Fatalf("RecordEvent open %s: %v", taskName, err)
	}
	return got.Seq
}

func (f *gapTestFixture) recordLoss(t *testing.T, swarmID, taskName string, seqHint uint64) uint64 {
	t.Helper()
	cands := []evnectere.ReviewerIdentity{
		{MemberName: "rev-b", AgentID: "rev-b-agent", ModelFamily: "claude", Eligible: true, Active: true},
	}
	ev := newWakeReviewEvent(f.srcID, swarmID, taskName, "slot-1", seqHint, 1,
		evnectere.EventAttemptLost, evnectere.SlotPending, f.clk.Now(), "rev-a", fmt.Sprintf("asg-%s", taskName), nil, false)
	ev.Slot.PinnedReviewer = ""
	ev.Slot.PolicyAllowsSubstitution = true
	ev.CandidateReplacements = cands
	got, err := f.memPort.RecordEvent(ev)
	if err != nil {
		t.Fatalf("RecordEvent loss %s: %v", taskName, err)
	}
	return got.Seq
}

func countAckOps(recWP *recordingWriterWakePort, scope trigger.ConsumerScope) int {
	sk, _ := scope.CorrelationKey()
	n := 0
	for _, op := range recWP.snapshot() {
		if op.op == "ack" && op.scopeKey == sk {
			n++
		}
	}
	return n
}

func crashAtPoint(target eventumReviewCrashPoint) func(context.Context, eventumReviewCrashPoint, string) error {
	return func(_ context.Context, pt eventumReviewCrashPoint, _ string) error {
		if pt == target {
			return errors.New("injected-crash:" + string(pt))
		}
		return nil
	}
}

func TestEventumReviewGap_BoundedReviewPortRejectsSnapshotsAndGaps(t *testing.T) {
	ctx := context.Background()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC))
	sid := "swm-bp"
	scope := evnectere.ReviewScope{SwarmID: sid, CallerPrincipal: defaultEventumReviewPrincipal}

	mem := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{
		Clock:                    clk,
		SourceID:                 "src-bp",
		ConditionalRepairEnabled: true,
	})
	for i := uint64(1); i <= 5; i++ {
		if _, err := mem.RecordEvent(newWakeReviewEvent("src-bp", sid, fmt.Sprintf("t-%d", i), "slot-1", i, 1,
			evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "rev-a", fmt.Sprintf("a-%d", i), nil, false)); err != nil {
			t.Fatal(err)
		}
	}
	inj := &gapInjectReviewPort{ReviewPort: mem}

	// Snapshot exceeding maxSeq is rejected with zero slots returned.
	bp := &boundedReviewPort{inner: inj, swarmID: sid, maxSeq: 3, enforceCap: true}
	snap, err := bp.SnapshotReviews(ctx, scope)
	if !errors.Is(err, errReviewSnapshotExceedsBoundary) {
		t.Fatalf("expected errReviewSnapshotExceedsBoundary, got %v", err)
	}
	if len(snap.Slots) != 0 || len(snap.Jobs) != 0 || snap.HighWaterSeq != 0 || snap.HighWaterCursor != "" {
		t.Fatalf("rejected snapshot leaked fields: %+v", snap)
	}
	if inj.lastSnapSlots.Load() != 5 {
		t.Fatalf("expected inner snapshot to hold 5 slots before rejection, got %d", inj.lastSnapSlots.Load())
	}

	// Snapshot equal to maxSeq succeeds when no gap was observed.
	bp5 := &boundedReviewPort{inner: inj, swarmID: sid, maxSeq: 5, enforceCap: true}
	snap5, err := bp5.SnapshotReviews(ctx, scope)
	if err != nil || len(snap5.Slots) != 5 || snap5.HighWaterSeq != 5 {
		t.Fatalf("expected valid snapshot at maxSeq=5, got len=%d hw=%d err=%v", len(snap5.Slots), snap5.HighWaterSeq, err)
	}

	// Missing cursor, unparseable cursor, cursor/seq mismatch, and zero-seq slots fail closed.
	for _, tc := range []struct {
		name   string
		maxSeq uint64
		snap   evnectere.ReviewSnapshot
	}{
		{"empty_cursor", 5, evnectere.ReviewSnapshot{HighWaterSeq: 3, Slots: snap5.Slots[:1]}},
		{"bad_cursor", 5, evnectere.ReviewSnapshot{HighWaterSeq: 3, HighWaterCursor: "abc", Slots: snap5.Slots[:1]}},
		{"mismatch_cursor", 5, evnectere.ReviewSnapshot{HighWaterSeq: 3, HighWaterCursor: "4", Slots: snap5.Slots[:1]}},
		{"zero_bound_nonempty", 0, evnectere.ReviewSnapshot{HighWaterSeq: 0, HighWaterCursor: "0", Slots: snap5.Slots[:1]}},
		{"zero_bound_seq1", 0, evnectere.ReviewSnapshot{HighWaterSeq: 1, HighWaterCursor: "1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inj.mu.Lock()
			inj.snapshotFn = func(evnectere.ReviewScope) (evnectere.ReviewSnapshot, bool, error) {
				return tc.snap, true, nil
			}
			inj.mu.Unlock()
			t.Cleanup(func() {
				inj.mu.Lock()
				inj.snapshotFn = nil
				inj.mu.Unlock()
			})
			got, sErr := (&boundedReviewPort{inner: inj, swarmID: sid, maxSeq: tc.maxSeq, enforceCap: true}).SnapshotReviews(ctx, scope)
			if !errors.Is(sErr, errReviewSnapshotExceedsBoundary) || len(got.Slots) != 0 {
				t.Fatalf("%s: expected boundary rejection with 0 slots, got len=%d err=%v", tc.name, len(got.Slots), sErr)
			}
		})
	}

	// Truncated=true below maxSeq is preserved; only cleared when trimming reaches maxSeq.
	caps := evnectere.LiveReviewCapabilities(evnectere.DefaultReviewPortVersion, true)
	caps.MaxBatchSize = 2
	mem.SetCapabilities(caps)
	bpPage := &boundedReviewPort{inner: mem, swarmID: sid, maxSeq: 3, enforceCap: true, expectedSeqs: []uint64{1, 2, 3}}
	r1, err := bpPage.ObserveReviews(ctx, scope, "0")
	if err != nil || !r1.Truncated || r1.HighWaterSeq != 2 || len(r1.Events) != 2 {
		t.Fatalf("batch 1 should stay truncated at 2: resp=%+v err=%v", r1, err)
	}
	r2, err := bpPage.ObserveReviews(ctx, scope, "2")
	if err != nil || r2.Truncated || r2.HighWaterSeq != 3 || len(r2.Events) != 1 {
		t.Fatalf("batch 2 should trim seq 4 and finish at 3: resp=%+v err=%v", r2, err)
	}
	// afterSeq > maxSeq does not regress cursor or leak events.
	rStale, err := bpPage.ObserveReviews(ctx, scope, "4")
	if err != nil || len(rStale.Events) != 0 || rStale.HighWaterSeq != 4 || rStale.Truncated {
		t.Fatalf("afterSeq>maxSeq should preserve cursor 4 without events: resp=%+v err=%v", rStale, err)
	}

	// Gap/expiry on ObserveReviews returns errReviewCursorGap and blocks subsequent SnapshotReviews.
	mem.ForceNextGap()
	if _, err := bpPage.ObserveReviews(ctx, scope, "1"); !errors.Is(err, errReviewCursorGap) {
		t.Fatalf("expected errReviewCursorGap on ForceNextGap, got %v", err)
	}
	if got, err := (&boundedReviewPort{inner: mem, swarmID: sid, maxSeq: 5, enforceCap: true}).ObserveReviews(ctx, scope, "0"); err != nil || len(got.Events) != 2 {
		t.Fatalf("fresh bounded port unaffected after one-shot gap: got=%d err=%v", len(got.Events), err)
	}
	if got, err := bpPage.SnapshotReviews(ctx, scope); !errors.Is(err, errReviewSnapshotExceedsBoundary) || len(got.Slots) != 0 {
		t.Fatalf("expected SnapshotReviews blocked after gap on same boundedReviewPort, got len=%d err=%v", len(got.Slots), err)
	}

	// Expected sequence check catches missing seq without GapDetected flag (afterSeq==0 ring rotation),
	// while permitting normal cross-scope sequence skips.
	inj.mu.Lock()
	inj.observeFn = func(evnectere.ReviewScope, evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, bool, error) {
		return evnectere.ObserveReviewsResponse{
			Scope:           scope,
			AfterCursor:     "0",
			HighWaterSeq:    5,
			HighWaterCursor: "5",
			Events:          []evnectere.ReviewEvent{{Seq: 2, Cursor: "2", Scope: scope}},
		}, true, nil
	}
	inj.mu.Unlock()
	if _, err := (&boundedReviewPort{inner: inj, swarmID: sid, maxSeq: 2, enforceCap: true, expectedSeqs: []uint64{1, 2}}).ObserveReviews(ctx, scope, "0"); !errors.Is(err, errReviewCursorGap) {
		t.Fatalf("expected errReviewCursorGap for missing expected seq 1, got %v", err)
	}
	// Cross-scope skip (seq 1 belonged to another swarm): expectedSeqs=[2] passes cleanly.
	if resp, err := (&boundedReviewPort{inner: inj, swarmID: sid, maxSeq: 2, enforceCap: true, expectedSeqs: []uint64{2}}).ObserveReviews(ctx, scope, "0"); err != nil || len(resp.Events) != 1 || resp.HighWaterSeq != 2 {
		t.Fatalf("cross-scope skip should not be falsely flagged: resp=%+v err=%v", resp, err)
	}
}

func TestEventumReviewGap_CaseA_MissingInitialCursorAndFutureChange(t *testing.T) {
	ctx := context.Background()

	t.Run("consumer_page_blocks_before_snapshot_and_survives_restart", func(t *testing.T) {
		// MaxEventHistory=2: ingest seq 1,2 (open t1, t2), pause before drain/consume,
		// then append seq 3 (loss t1, repairable!) -> lowWaterSeq=1, retained=[2,3].
		// Ingress afterSeq=2 sees 2>=lowWaterSeq(1) (no ingress gap), so consumer runs
		// the already-delivered page N=2 with missing initial reviewwatch cursor.
		fx := newGapTestFixture(t, "case-a", 2)
		sid := "swm-case-a"
		port := &gapInjectReviewPort{ReviewPort: fx.memPort}

		if s := fx.recordOpen(t, sid, "t1", 1); s != 1 {
			t.Fatalf("seq=%d want 1", s)
		}
		if s := fx.recordOpen(t, sid, "t2", 2); s != 2 {
			t.Fatalf("seq=%d want 2", s)
		}

		// Pause right after ingest & wake emission, before drain/consumption (cursor unset).
		rec1 := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-A", "", true,
			crashAtPoint(reviewCrashOnWakeExecutorBeforeDrain), eventumReviewPageLimits{MaxRows: 2})
		if _, err := rec1.ReconcileViaScheduler(ctx, sid); err == nil {
			t.Fatal("expected crash before drain")
		}
		rwKey := reviewScopeKeyFor(sid)
		if cur, ok, err := rec1.store.LoadCursor(ctx, rwKey); err != nil || ok {
			t.Fatalf("expected unset initial cursor before consume, got ok=%t cur=%q err=%v", ok, cur, err)
		}
		rec1.Stop()

		// Append N+1 (seq 3, repairable loss on same scope) rotating seq 1 out of ring (lowWaterSeq=1).
		if s := fx.recordLoss(t, sid, "t1", 3); s != 3 {
			t.Fatalf("seq=%d want 3", s)
		}

		// Bounded snapshot at N=2 must reject before returning any slots.
		directSnap, directErr := (&boundedReviewPort{inner: port, swarmID: sid, maxSeq: 2, enforceCap: true}).SnapshotReviews(ctx, evnectere.ReviewScope{SwarmID: sid, CallerPrincipal: defaultEventumReviewPrincipal})
		if !errors.Is(directErr, errReviewSnapshotExceedsBoundary) || len(directSnap.Slots) != 0 {
			t.Fatalf("bounded snapshot at N=2 must return 0 slots, got len=%d err=%v", len(directSnap.Slots), directErr)
		}

		// Reopen and execute consumer pass on boundary N=2.
		rec2 := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-A", "", true, nil, eventumReviewPageLimits{MaxRows: 2})
		cScope := rec2.wakeBridge.consumerScope(sid)
		acksBefore := countAckOps(fx.recWP, cScope)
		_, err := rec2.ReconcileViaScheduler(ctx, sid)
		if !errors.Is(err, errReviewGapBlocked) || !errors.Is(err, errReviewCursorGap) {
			t.Fatalf("expected errReviewGapBlocked wrapping errReviewCursorGap, got %v", err)
		}
		if cur, ok, err := rec2.store.LoadCursor(ctx, rwKey); err != nil || ok {
			t.Fatalf("cursor must remain unset on blocked gap, got ok=%t cur=%q err=%v", ok, cur, err)
		}
		if port.repairCalls.Load() != 0 {
			t.Fatalf("expected 0 RepairPendingSlot calls, got %d", port.repairCalls.Load())
		}
		if countAckOps(fx.recWP, cScope) != acksBefore {
			t.Fatalf("expected 0 AcknowledgeScoped calls while blocked")
		}
		ws, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)
		if ws.AckedThroughSeq != 0 {
			t.Fatalf("AckedThroughSeq=%d want 0", ws.AckedThroughSeq)
		}
		gap, ok, err := rec2.BlockedReviewGap(ctx, sid)
		if err != nil || !ok || gap.Source != "consumer" || gap.ExpectedAfterSeq != 0 || gap.PageMaxSeq != 2 || gap.ObservedHighWaterSeq != 3 {
			t.Fatalf("unexpected blocked gap: ok=%t gap=%+v err=%v", ok, gap, err)
		}
		rec2.Stop()

		// Survives restart; subsequent normal wake/tick stays blocked with 0 port observe calls.
		rec3 := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-A", "", true, nil, eventumReviewPageLimits{MaxRows: 2})
		gap3, ok3, err := rec3.BlockedReviewGap(ctx, sid)
		if err != nil || !ok3 || gap3.DetectedAt != gap.DetectedAt || gap3.PageMaxSeq != 2 {
			t.Fatalf("blocked gap did not survive restart: ok=%t gap=%+v err=%v", ok3, gap3, err)
		}
		obsBefore := port.observeCalls.Load()
		if _, err := rec3.ReconcileViaScheduler(ctx, sid); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("expected continued block on retry, got %v", err)
		}
		if port.observeCalls.Load() != obsBefore || port.repairCalls.Load() != 0 {
			t.Fatalf("blocked retry must not touch port: obs=%d->%d repairs=%d", obsBefore, port.observeCalls.Load(), port.repairCalls.Load())
		}
	})

	t.Run("missing_cursor_after_handoff_detects_rotation_with_zero_cursor_quirk", func(t *testing.T) {
		fx := newGapTestFixture(t, "case-a-ho", 0)
		sid := "swm-case-a-ho"
		fx.recordOpen(t, sid, "t1", 1)
		fx.recordOpen(t, sid, "t2", 2)

		// Legacy runs 1..2, then handoff to Eventum (handoffSeq=2, SubmittedSeq=2).
		rec1 := fx.openRec(t, nil, eventumReviewModeEventumScheduler, "owner-A", "legacy-A", false, nil, eventumReviewPageLimits{})
		if _, err := rec1.ReconcileLegacySwarm(ctx, sid); err != nil {
			t.Fatalf("legacy reconcile: %v", err)
		}
		st, err := rec1.SchedulerHandoffToEventum(ctx, sid, "owner-A")
		if err != nil || st.HandoffSeq != 2 {
			t.Fatalf("handoff: st=%+v err=%v", st, err)
		}
		rec1.Stop()

		// Simulate lost reviewwatch cursor DB on restart while host DB retains handoffSeq=2.
		if err := os.Remove(filepath.Join(fx.dir, "eventum", "reviewwatch.db")); err != nil {
			t.Fatalf("remove reviewwatch.db: %v", err)
		}
		fx.recordLoss(t, sid, "t1", 3)

		// Wrap port to mimic nectereReviewPort afterSeq==0 quirk (no GapDetected on 0,
		// GapDetected on 1, while seq 3 is retained for afterSeq=2).
		port := &gapInjectReviewPort{ReviewPort: fx.memPort}
		port.observeFn = func(scope evnectere.ReviewScope, after evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, bool, error) {
			aSeq, _ := evnectere.ParseReviewCursorSeq(after)
			if aSeq == 0 {
				return evnectere.ObserveReviewsResponse{
					Scope: scope, AfterCursor: after, HighWaterSeq: 3, HighWaterCursor: "3",
					Events: []evnectere.ReviewEvent{{Seq: 3, Cursor: "3", Scope: scope}},
				}, true, nil
			}
			if aSeq == 1 {
				return evnectere.ObserveReviewsResponse{
					Scope: scope, AfterCursor: after, HighWaterSeq: 3, HighWaterCursor: "3",
					GapDetected: true, CursorExpired: true, GapReason: "rotated past 1",
				}, true, nil
			}
			return evnectere.ObserveReviewsResponse{}, false, nil
		}
		rec2 := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-A", "legacy-A", false, nil, eventumReviewPageLimits{})
		if _, err := rec2.ReconcileViaScheduler(ctx, sid); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("expected blocked gap for missing cursor with handoffSeq>0 on rotated ring, got %v", err)
		}
		if _, ok, _ := rec2.store.LoadCursor(ctx, reviewScopeKeyFor(sid)); ok {
			t.Fatalf("cursor must remain unset")
		}
		if port.repairCalls.Load() != 0 {
			t.Fatalf("expected 0 repairs, got %d", port.repairCalls.Load())
		}
	})
}

func TestEventumReviewGap_CaseB_ExistingExpiredCursorAndFutureChange(t *testing.T) {
	ctx := context.Background()
	// MaxEventHistory=2:
	// 1. Ingest & consume M=1 (t1 open, cursor="1", acked).
	// 2. Append N=2 (t2 open), ingest & pause before drain/consume.
	// 3. Append N+1=3 (t1 loss, repairable!) -> lowWaterSeq=1, retained=[2,3].
	//    Wait: on MemoryReviewPort, afterSeq < lowWaterSeq triggers gap, so afterSeq=1
	//    is NOT < 1; append seq 4 (t3 open on another swarm) -> lowWaterSeq=2, retained=[3,4].
	//    To isolate the consumer expired-cursor path (where ingress N=2 is not expired while M=1 is),
	//    ingest N=2,3 with MaxEventHistory=3, pause before consume, append N+1=4 (t1 loss) and
	//    seq 5 (other swarm) -> lowWaterSeq=2, retained=[3,4,5]. Ingress afterSeq=3 >= 2 (OK!),
	//    consumer cursor M=1 < 2 -> GapDetected=true, CursorExpired=true!
	fx := newGapTestFixture(t, "case-b", 3)
	sid := "swm-case-b"
	otherSID := "swm-other"
	port := &gapInjectReviewPort{ReviewPort: fx.memPort}
	rwKey := reviewScopeKeyFor(sid)

	fx.recordOpen(t, sid, "t1", 1)
	rec1 := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-B", "", true, nil, eventumReviewPageLimits{MaxRows: 2})
	if _, err := rec1.ReconcileViaScheduler(ctx, sid); err != nil {
		t.Fatalf("consume M=1: %v", err)
	}
	if cur, ok, _ := rec1.store.LoadCursor(ctx, rwKey); !ok || string(cur) != "1" {
		t.Fatalf("expected cursor 1 after M=1, got (%t,%q)", ok, cur)
	}
	cScope := rec1.wakeBridge.consumerScope(sid)
	wsAfterM, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)
	ackedAfterM := wsAfterM.AckedThroughSeq
	acksAfterM := countAckOps(fx.recWP, cScope)
	rec1.Stop()

	// Append N=2,3, ingest and pause before consumption.
	fx.recordOpen(t, sid, "t2", 2)
	fx.recordOpen(t, sid, "t3", 3)
	rec2 := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-B", "", true,
		crashAtPoint(reviewCrashOnWakeExecutorBeforeDrain), eventumReviewPageLimits{MaxRows: 2})
	if _, err := rec2.ReconcileViaScheduler(ctx, sid); err == nil {
		t.Fatal("expected crash before drain")
	}
	rec2.Stop()

	// Append N+1=4 (same-scope repairable loss on t1) and seq 5 (other swarm) -> lowWaterSeq=2.
	fx.recordLoss(t, sid, "t1", 4)
	fx.recordOpen(t, otherSID, "to", 5)

	rec3 := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-B", "", true, nil, eventumReviewPageLimits{MaxRows: 2})
	_, err := rec3.ReconcileViaScheduler(ctx, sid)
	if !errors.Is(err, errReviewGapBlocked) || !errors.Is(err, errReviewCursorGap) {
		t.Fatalf("expected blocked gap for expired cursor M=1, got %v", err)
	}
	if cur, ok, _ := rec3.store.LoadCursor(ctx, rwKey); !ok || string(cur) != "1" {
		t.Fatalf("cursor must stay at M=1 (never >N=3), got (%t,%q)", ok, cur)
	}
	if port.repairCalls.Load() != 0 {
		t.Fatalf("expected 0 repairs for N+1, got %d", port.repairCalls.Load())
	}
	if countAckOps(fx.recWP, cScope) != acksAfterM {
		t.Fatalf("expected 0 new AcknowledgeScoped calls while blocked")
	}
	wsBlocked, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)
	if wsBlocked.AckedThroughSeq != ackedAfterM {
		t.Fatalf("AckedThroughSeq advanced from %d to %d", ackedAfterM, wsBlocked.AckedThroughSeq)
	}
	gap, ok, err := rec3.BlockedReviewGap(ctx, sid)
	if err != nil || !ok || gap.Source != "consumer" || gap.ExpectedAfterSeq != 1 || gap.PageMaxSeq != 3 {
		t.Fatalf("unexpected blocked gap: ok=%t gap=%+v err=%v", ok, gap, err)
	}
	if port.snapshotCalls.Load() != 0 {
		t.Fatalf("expected bounded ObserveReviews error to prevent SnapshotReviews fallback, got %d calls", port.snapshotCalls.Load())
	}
	rec3.Stop()

	// Reopen: gap persists, normal tick stays blocked, RecoverPendingAcks does not ack it.
	rec4 := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-B", "", true, nil, eventumReviewPageLimits{MaxRows: 2})
	if _, ok, _ := rec4.BlockedReviewGap(ctx, sid); !ok {
		t.Fatal("blocked gap must survive restart")
	}
	if _, err := rec4.ReconcileViaScheduler(ctx, sid); !errors.Is(err, errReviewGapBlocked) {
		t.Fatalf("subsequent wake while blocked must stay blocked, got %v", err)
	}
	if cur, _, _ := rec4.store.LoadCursor(ctx, rwKey); string(cur) != "1" {
		t.Fatalf("cursor changed on blocked retry: %q", cur)
	}
	if _, err := rec4.wakeBridge.IngestSwarm(ctx, sid); !errors.Is(err, errReviewGapBlocked) {
		t.Fatalf("IngestSwarm on blocked scope must stay blocked, got %v", err)
	}
	// Seed a synthetic pending ack on the blocked scope and confirm RecoverPendingAcks skips/blocks it.
	cScopeKey, _ := cScope.Encode()
	if err := rec4.wakeBridge.hostStore.SavePendingScopedAck(
		ctx, sid, cScopeKey, wsBlocked.ActiveGeneration, wsBlocked.DeliveredThroughSeq, 3,
		trigger.FormatScopedAckReceipt(wsBlocked.ScopeKey, wsBlocked.ActiveGeneration, wsBlocked.DeliveredThroughSeq, "synthetic"),
		reviewScopedEpochWriterID("owner-B", 1), "{}", "owner-B", 1,
	); err != nil {
		t.Fatalf("SavePendingScopedAck: %v", err)
	}
	if n, rErr := rec4.RecoverPendingAcks(ctx); n != 0 || !errors.Is(rErr, errReviewGapBlocked) {
		t.Fatalf("RecoverPendingAcks must not ack blocked scope: n=%d err=%v", n, rErr)
	}
	if countAckOps(fx.recWP, cScope) != acksAfterM {
		t.Fatalf("RecoverPendingAcks called AcknowledgeScoped on blocked scope")
	}
	// Pre-seeded unrelated scope at cursor 3 (not expired) remains unaffected while sid is blocked.
	if err := rec4.store.SaveCursor(ctx, reviewScopeKeyFor(otherSID), "3", fx.clk.Now()); err != nil {
		t.Fatalf("seed other cursor: %v", err)
	}
	if _, err := rec4.SchedulerHandoffToEventum(ctx, otherSID, "owner-B"); err != nil {
		t.Fatalf("handoff otherSID: %v", err)
	}
	if _, err := rec4.ReconcileViaScheduler(ctx, otherSID); err != nil {
		t.Fatalf("unrelated scope must reconcile cleanly while %s is blocked: %v", sid, err)
	}
	if cur, _, _ := rec4.store.LoadCursor(ctx, reviewScopeKeyFor(otherSID)); string(cur) != "5" {
		t.Fatalf("otherSID cursor=%q want 5", cur)
	}
}

func TestEventumReviewGap_CaseC_IngressEmptyGapAndShadowFailClosed(t *testing.T) {
	ctx := context.Background()
	fx := newGapTestFixture(t, "case-c", 2)
	sid := "swm-case-c"
	port := &gapInjectReviewPort{ReviewPort: fx.memPort}

	fx.recordOpen(t, sid, "t1", 1)
	rec := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-C", "", true, nil, eventumReviewPageLimits{})
	if n, err := rec.wakeBridge.IngestSwarm(ctx, sid); err != nil || n != 1 {
		t.Fatalf("initial ingest: n=%d err=%v", n, err)
	}
	wakesBefore := rec.MetricsSnapshot().WakesEmitted

	// Rotate ring past afterSeq=1 (append seq 2,3,4 on other swarm -> lowWaterSeq=2, afterSeq=1 < 2).
	fx.recordOpen(t, "swm-noise", "n2", 2)
	fx.recordOpen(t, "swm-noise", "n3", 3)
	fx.recordOpen(t, "swm-noise", "n4", 4)

	// Confirm underlying port returns empty Events + GapDetected + CursorExpired.
	raw, err := fx.memPort.ObserveReviews(ctx, evnectere.ReviewScope{SwarmID: sid, CallerPrincipal: defaultEventumReviewPrincipal}, "1")
	if err != nil || len(raw.Events) != 0 || !raw.GapDetected || !raw.CursorExpired {
		t.Fatalf("expected empty gap response, got %+v err=%v", raw, err)
	}

	// Ingress must NOT treat empty gap response as idle.
	n, err := rec.wakeBridge.IngestSwarm(ctx, sid)
	if n != 0 || !errors.Is(err, errReviewGapBlocked) || !errors.Is(err, errReviewCursorGap) {
		t.Fatalf("expected ingress blocked-gap error, got n=%d err=%v", n, err)
	}
	m := rec.MetricsSnapshot()
	if m.BlockedGapDetections != 1 {
		t.Fatalf("BlockedGapDetections=%d want 1", m.BlockedGapDetections)
	}
	if m.WakesEmitted != wakesBefore {
		t.Fatalf("ingress emitted wake hiding gap: %d -> %d", wakesBefore, m.WakesEmitted)
	}
	ing, ok, err := rec.wakeBridge.hostStore.GetIngress(ctx, sid)
	if err != nil || !ok || ing.SubmittedSeq != 1 {
		t.Fatalf("SubmittedSeq must stay 1, got ok=%t seq=%d err=%v", ok, ing.SubmittedSeq, err)
	}
	gap, ok, err := rec.BlockedReviewGap(ctx, sid)
	if err != nil || !ok || gap.Source != "ingress" || gap.ExpectedAfterSeq != 1 || gap.ObservedHighWaterSeq != 4 {
		t.Fatalf("unexpected ingress blocked gap: ok=%t gap=%+v err=%v", ok, gap, err)
	}
	rec.Stop()

	// Shadow mode on the same rotated ring fails closed with BlockedGap=true and zero actuator calls.
	shFx := newGapTestFixture(t, "case-c-sh", 2)
	shSID := "swm-sh-gap"
	shPort := &gapInjectReviewPort{ReviewPort: shFx.memPort}
	shFx.recordOpen(t, shSID, "t1", 1)
	shRec := shFx.openRec(t, shPort, eventumReviewModeShadow, "", "", false, nil, eventumReviewPageLimits{})
	if _, _, err := shRec.ReconcileShadow(ctx, shSID); err != nil {
		t.Fatalf("initial ReconcileShadow: %v", err)
	}
	shFx.recordLoss(t, shSID, "t1", 2)
	shFx.recordOpen(t, "swm-noise", "n3", 3)
	shFx.recordOpen(t, "swm-noise", "n4", 4)
	out, parity, sErr := shRec.ReconcileShadow(ctx, shSID)
	if !errors.Is(sErr, errReviewGapBlocked) || !out.Blocked || !parity.BlockedGap || parity.Matched {
		t.Fatalf("expected shadow blocked gap failure, got out=%+v parity=%+v err=%v", out, parity, sErr)
	}
	if shRec.MetricsSnapshot().ShadowActuatorAttempts != 0 || shPort.repairCalls.Load() != 0 {
		t.Fatalf("shadow mode must invoke 0 actuator calls")
	}
	if cur, _, _ := shRec.shadow.store.LoadCursor(ctx, reviewScopeKeyFor(shSID)); string(cur) != "1" {
		t.Fatalf("shadow cursor advanced past 1: %q", cur)
	}
	if sGap, ok, _ := shRec.BlockedReviewGap(ctx, shSID); !ok || sGap.Source != "shadow" {
		t.Fatalf("expected shadow blocked gap record, got ok=%t gap=%+v", ok, sGap)
	}
	if _, rErr := shRec.ResyncBlockedReviewGap(ctx, shSID, true); !contract.IsKind(rErr, contract.ErrKindUnsupported) {
		t.Fatalf("shadow ResyncBlockedReviewGap must return ErrKindUnsupported, got %v", rErr)
	}
	// CompareReviewStores directly on a rotated port reports BlockedGap=true, Matched=false.
	cmpRep, cmpErr := CompareReviewStores(ctx, shRec.store, shRec.shadow.store, shFx.memPort,
		evnectere.ReviewScope{SwarmID: shSID, CallerPrincipal: defaultEventumReviewPrincipal}, shRec.metrics)
	if cmpErr != nil || cmpRep.Matched || !cmpRep.BlockedGap {
		t.Fatalf("CompareReviewStores must report BlockedGap on rotated ring, got rep=%+v err=%v", cmpRep, cmpErr)
	}
}

func TestEventumReviewGap_CaseD_ExplicitFencedResyncAndBoundedReplay(t *testing.T) {
	ctx := context.Background()

	t.Run("fenced_resync_stale_caller_rejection_and_crash_retry", func(t *testing.T) {
		fx := newGapTestFixture(t, "case-d", 2)
		sid := "swm-case-d"
		port := &gapInjectReviewPort{ReviewPort: fx.memPort}
		rwKey := reviewScopeKeyFor(sid)

		fx.recordOpen(t, sid, "t1", 1)
		fx.recordOpen(t, sid, "t2", 2)

		// Legacy mode rejects ResyncBlockedReviewGap.
		legDir := t.TempDir()
		legRec, err := newEventumReviewReconciler(eventumReviewConfig{DataDir: legDir, Port: port, Clock: fx.clk, Mode: eventumReviewModeLegacy})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(legRec.Stop)
		if _, err := legRec.ResyncBlockedReviewGap(ctx, sid, true); !contract.IsKind(err, contract.ErrKindUnsupported) {
			t.Fatalf("legacy mode must reject ResyncBlockedReviewGap with ErrKindUnsupported, got %v", err)
		}

		// Missing scheduler registry row rejects ResyncBlockedReviewGap without inserting a row.
		recA := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-A", "", true,
			crashAtPoint(reviewCrashOnWakeExecutorBeforeDrain), eventumReviewPageLimits{MaxRows: 2})
		mustReviewFenced(t, "missing registry row", func() error {
			_, e := recA.ResyncBlockedReviewGap(ctx, sid, true)
			return e
		}())
		if _, found, _ := recA.wakeBridge.hostStore.GetSchedulerState(ctx, sid); found {
			t.Fatal("ResyncBlockedReviewGap must not auto-insert missing registry row")
		}

		// Ingest 1..2 as owner-A (epoch 1), pause before drain/consume.
		if _, err := recA.ReconcileViaScheduler(ctx, sid); err == nil {
			t.Fatal("expected crash before drain")
		}
		// Append repairable loss N+1=3 (rotates seq 1 out) and block consumer as owner-A.
		fx.recordLoss(t, sid, "t1", 3)
		recA2 := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-A", "", true, nil, eventumReviewPageLimits{MaxRows: 2})
		if _, err := recA2.ReconcileViaScheduler(ctx, sid); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("expected blocked gap, got %v", err)
		}

		// Hand off to owner-B (epoch 2); recA2 is now retired at owner-A/1.
		stB, err := recA2.SchedulerHandoffToEventum(ctx, sid, "owner-B")
		if err != nil || stB.SchedulerEpoch != 2 {
			t.Fatalf("handoff to owner-B: st=%+v err=%v", stB, err)
		}
		recWrong := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-C", "", false, nil, eventumReviewPageLimits{})
		for label, caller := range map[string]*eventumReviewReconciler{"retired-A": recA2, "wrong-C": recWrong} {
			if _, err := caller.ResyncBlockedReviewGap(ctx, sid, true); !errors.Is(err, errReviewSchedulerFenced) {
				t.Fatalf("%s: expected errReviewSchedulerFenced, got %v", label, err)
			}
		}
		// Frozen owner-B is also rejected until unfrozen.
		recB := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-B", "", false,
			crashAtPoint(reviewCrashAfterConsumerCommitNoAck), eventumReviewPageLimits{MaxRows: 2})
		if _, err := recA2.wakeBridge.hostStore.FreezeSchedulerAdmission(ctx, sid, "eventum", 2); err != nil {
			t.Fatalf("freeze: %v", err)
		}
		if _, err := recB.ResyncBlockedReviewGap(ctx, sid, true); !errors.Is(err, errReviewSchedulerFenced) {
			t.Fatalf("frozen owner-B must be fenced, got %v", err)
		}
		if _, err := recA2.wakeBridge.hostStore.CommitSchedulerHandoff(ctx, sid, "eventum", "owner-B", "owner-B", 2, "", 2, 0, nil); err != nil {
			t.Fatalf("unfreeze via handoff commit: %v", err)
		}
		if _, ok, _ := recA2.BlockedReviewGap(ctx, sid); !ok {
			t.Fatal("stale/wrong caller must leave gap blocked")
		}
		if _, ok, _ := recA2.store.LoadCursor(ctx, rwKey); ok || port.repairCalls.Load() != 0 {
			t.Fatalf("stale/wrong caller must not mutate cursor or repair: repairs=%d", port.repairCalls.Load())
		}

		// Active owner-B without allowSnapshotResync stays blocked while gap persists.
		if _, err := recB.ResyncBlockedReviewGap(ctx, sid, false); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("allowSnapshotResync=false must fail closed while gap persists, got %v", err)
		}
		if _, ok, _ := recB.BlockedReviewGap(ctx, sid); !ok {
			t.Fatal("gap must stay blocked when allowSnapshotResync=false")
		}
		if _, ok, _ := recB.store.LoadCursor(ctx, rwKey); ok || port.repairCalls.Load() != 0 {
			t.Fatalf("allowSnapshotResync=false must leave cursor unset and 0 repairs")
		}

		// Regressed/unparseable snapshot is rejected before clearing gap.
		port.mu.Lock()
		port.snapshotFn = func(evnectere.ReviewScope) (evnectere.ReviewSnapshot, bool, error) {
			return evnectere.ReviewSnapshot{Schema: evnectere.SchemaReviewSnapshotV1, Scope: evnectere.ReviewScope{SwarmID: sid}, HighWaterSeq: 2, HighWaterCursor: "2", Redacted: true}, true, nil
		}
		port.mu.Unlock()
		if _, err := recB.ResyncBlockedReviewGap(ctx, sid, true); !errors.Is(err, errReviewSnapshotExceedsBoundary) {
			t.Fatalf("regressed snapshot must fail closed, got %v", err)
		}
		port.mu.Lock()
		port.snapshotFn = nil
		port.mu.Unlock()

		// Interrupt AFTER snapshot commit & repair, BEFORE WakePort ack and CompleteGapResync.
		if _, err := recB.ResyncBlockedReviewGap(ctx, sid, true); err == nil {
			t.Fatal("expected injected crash before resync ack")
		}
		if _, ok, _ := recB.BlockedReviewGap(ctx, sid); !ok {
			t.Fatal("gap must stay blocked when resync crashes before ack/clear")
		}
		if port.repairCalls.Load() != 1 {
			t.Fatalf("expected 1 repair before crash, got %d", port.repairCalls.Load())
		}
		recB.Stop()

		// Retry on a fresh restarted owner-B instance: allowSnapshotResync=false must still
		// refuse to bypass Phase B after an interrupted snapshot resync; true completes with 0 duplicate repairs.
		recB2 := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-B", "", false, nil, eventumReviewPageLimits{MaxRows: 2})
		if _, err := recB2.ResyncBlockedReviewGap(ctx, sid, false); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("interrupted Phase B must not clear via allowSnapshotResync=false, got %v", err)
		}
		res, err := recB2.ResyncBlockedReviewGap(ctx, sid, true)
		if err != nil || !res.Recovered || res.Method != "fenced_snapshot_resync" || res.ToSeq < 3 {
			t.Fatalf("resync retry failed: res=%+v err=%v", res, err)
		}
		if port.repairCalls.Load() != 1 {
			t.Fatalf("resync retry duplicated RepairPendingSlot: calls=%d want 1", port.repairCalls.Load())
		}
		if _, ok, _ := recB2.BlockedReviewGap(ctx, sid); ok {
			t.Fatal("expected blocked gap cleared after successful resync")
		}
		if recB2.MetricsSnapshot().BlockedGapResyncs != 1 {
			t.Fatalf("BlockedGapResyncs=%d want 1", recB2.MetricsSnapshot().BlockedGapResyncs)
		}
		curAfter, okAfter, _ := recB2.store.LoadCursor(ctx, rwKey)
		if !okAfter || string(curAfter) != string(res.Cursor) {
			t.Fatalf("cursor=(%t,%q) want %q", okAfter, curAfter, res.Cursor)
		}
		cScope := recB2.wakeBridge.consumerScope(sid)
		ws, _, _ := fx.realWP.LookupScopedWake(ctx, cScope)
		if ws.AckedThroughSeq != ws.HighestFactSeq {
			t.Fatalf("expected WakePort acked through %d, got %d", ws.HighestFactSeq, ws.AckedThroughSeq)
		}
		recB2.Stop()

		// Fresh restart after resync resumes cleanly on the still-rotated ring and consumes N+2.
		newSeq := fx.recordOpen(t, sid, "t-post", 99)
		recB3 := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-B", "", false, nil, eventumReviewPageLimits{MaxRows: 2})
		if _, err := recB3.ReconcileViaScheduler(ctx, sid); err != nil {
			t.Fatalf("post-resync ReconcileViaScheduler failed: %v", err)
		}
		if port.repairCalls.Load() != 1 {
			t.Fatalf("post-resync pass duplicated repair: calls=%d", port.repairCalls.Load())
		}
		curFinal, _, _ := recB3.store.LoadCursor(ctx, rwKey)
		if string(curFinal) != string(evnectere.FormatReviewCursorSeq(newSeq)) {
			t.Fatalf("final cursor=%q want %d", curFinal, newSeq)
		}
	})

	t.Run("verified_bounded_replay_consumer_and_ingress", func(t *testing.T) {
		fx := newGapTestFixture(t, "case-d-replay", 0)
		sid := "swm-replay-c"
		port := &gapInjectReviewPort{ReviewPort: fx.memPort}
		rwKey := reviewScopeKeyFor(sid)

		fx.recordOpen(t, sid, "t1", 1)
		rec := fx.openRec(t, port, eventumReviewModeEventumScheduler, "owner-R", "", true,
			crashAtPoint(reviewCrashOnWakeExecutorBeforeDrain), eventumReviewPageLimits{MaxRows: 1})
		// Consume 1 first without crash.
		rec.wakeBridge.crashHook = nil
		if _, err := rec.ReconcileViaScheduler(ctx, sid); err != nil {
			t.Fatalf("consume 1: %v", err)
		}
		// Append 2,3; inject one-shot CursorExpired on afterSeq=1 so consumer page N=2 blocks.
		fx.recordOpen(t, sid, "t2", 2)
		fx.recordOpen(t, sid, "t3", 3)
		var injectOnce atomic.Bool
		injectOnce.Store(true)
		port.mu.Lock()
		port.observeFn = func(scope evnectere.ReviewScope, after evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, bool, error) {
			if aSeq, _ := evnectere.ParseReviewCursorSeq(after); aSeq == 1 && injectOnce.Load() {
				return evnectere.ObserveReviewsResponse{
					Scope: scope, AfterCursor: after, HighWaterSeq: 3, HighWaterCursor: "3",
					GapDetected: true, CursorExpired: true, GapReason: "transient ring miss",
				}, true, nil
			}
			return evnectere.ObserveReviewsResponse{}, false, nil
		}
		port.mu.Unlock()
		// Step 1: ingest 2 (via IngestSwarm while injectOnce only fires on afterSeq=1, so pause before ingesting 3?
		// Actually injectOnce triggers at ingress afterSeq=1 first — test ingress transient replay first!).
		if _, err := rec.wakeBridge.IngestSwarm(ctx, sid); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("expected transient ingress block, got %v", err)
		}
		// Heal transient fault and recover via bounded replay (allowSnapshotResync=false).
		injectOnce.Store(false)
		ingRes, err := rec.ResyncBlockedReviewGap(ctx, sid, false)
		if err != nil || !ingRes.Recovered || ingRes.Method != "bounded_replay" {
			t.Fatalf("ingress bounded replay failed: res=%+v err=%v", ingRes, err)
		}
		if ing, _, _ := rec.wakeBridge.hostStore.GetIngress(ctx, sid); ing.SubmittedSeq != 1 {
			t.Fatalf("ingress bounded replay must not skip uningested facts: SubmittedSeq=%d want 1", ing.SubmittedSeq)
		}
		// Now ingest 2 & 3, then inject transient consumer-only gap on afterSeq=1 (ingress is already at 3!).
		if n, err := rec.wakeBridge.IngestSwarm(ctx, sid); err != nil || n != 2 {
			t.Fatalf("ingest 2..3: n=%d err=%v", n, err)
		}
		injectOnce.Store(true)
		if _, err := rec.ReconcileViaScheduler(ctx, sid); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("expected transient consumer block, got %v", err)
		}
		injectOnce.Store(false)
		cRes, err := rec.ResyncBlockedReviewGap(ctx, sid, false)
		if err != nil || !cRes.Recovered || cRes.Method != "bounded_replay" || cRes.ToSeq != 2 {
			t.Fatalf("consumer bounded replay must advance strictly to page max 2: res=%+v err=%v", cRes, err)
		}
		if cur, _, _ := rec.store.LoadCursor(ctx, rwKey); string(cur) != "2" {
			t.Fatalf("cursor=%q want 2 (must not advance to 3)", cur)
		}
		if port.snapshotCalls.Load() != 0 {
			t.Fatalf("bounded replay must not call SnapshotReviews, got %d", port.snapshotCalls.Load())
		}
		if rec.MetricsSnapshot().BlockedGapReplays != 2 {
			t.Fatalf("BlockedGapReplays=%d want 2", rec.MetricsSnapshot().BlockedGapReplays)
		}
		// Normal wake finishes seq 3 cleanly.
		if _, err := rec.ReconcileViaScheduler(ctx, sid); err != nil {
			t.Fatalf("resume after bounded replay: %v", err)
		}
		if cur, _, _ := rec.store.LoadCursor(ctx, rwKey); string(cur) != "3" {
			t.Fatalf("final cursor=%q want 3", cur)
		}
	})

	t.Run("nil_and_closed_host_store_guards", func(t *testing.T) {
		var nilStore *eventumReviewHostStore
		if _, err := nilStore.RecordBlockedGap(ctx, eventumReviewBlockedGap{SwarmID: "s"}, "", 0); err == nil {
			t.Fatal("nil RecordBlockedGap must error")
		}
		if _, _, err := nilStore.GetBlockedGap(ctx, "s", "k"); err == nil {
			t.Fatal("nil GetBlockedGap must error")
		}
		if err := nilStore.ClearBlockedGap(ctx, "s", "k", "", 0, 0); err == nil {
			t.Fatal("nil ClearBlockedGap must error")
		}
		if err := nilStore.CompleteGapResync(ctx, "s", "k", 1, "1", "", 0, 0); err == nil {
			t.Fatal("nil CompleteGapResync must error")
		}
		if _, err := nilStore.GetLastGapResyncSeq(ctx, "s"); err == nil {
			t.Fatal("nil GetLastGapResyncSeq must error")
		}
		if _, err := nilStore.ListIngestedSourceSeqs(ctx, "s", 0, 1); err == nil {
			t.Fatal("nil ListIngestedSourceSeqs must error")
		}

		hs, err := openEventumReviewHostStore(filepath.Join(t.TempDir(), "closed.db"), contract.SystemClock{})
		if err != nil {
			t.Fatal(err)
		}
		_ = hs.Close()
		if _, _, err := hs.GetBlockedGap(ctx, "s", "k"); err == nil {
			t.Fatal("closed GetBlockedGap must error")
		}
		if _, err := hs.GetLastGapResyncSeq(ctx, "s"); err == nil {
			t.Fatal("closed GetLastGapResyncSeq must error")
		}
		if _, err := hs.ListIngestedSourceSeqs(ctx, "s", 0, 1); err == nil {
			t.Fatal("closed ListIngestedSourceSeqs must error")
		}
		if err := hs.ClearBlockedGap(ctx, "s", "k", "", 0, 0); err == nil {
			t.Fatal("closed ClearBlockedGap must error")
		}
	})
}

func appendNoiseReviewEventsJSONL(t *testing.T, dataDir string, startSeq, endSeq uint64, ts time.Time) {
	t.Helper()
	path := filepath.Join(dataDir, "review_port", "events.jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	bw := bufio.NewWriterSize(f, 256*1024)
	enc := json.NewEncoder(bw)
	for seq := startSeq; seq <= endSeq; seq++ {
		ev := evnectere.ReviewEvent{
			SourceID:   "nectere-local",
			Seq:        seq,
			Cursor:     evnectere.FormatReviewCursorSeq(seq),
			OccurredAt: ts,
			Kind:       evnectere.EventSlotOpened,
			Scope:      evnectere.ReviewScope{SwarmID: "swm-ring-noise", TaskName: "noise"},
			Subject:    evnectere.ReviewSubject{SwarmID: "swm-ring-noise", TaskName: "noise"},
			Slot:       evnectere.ReviewSlotRef{SlotID: "slot-1"},
			Epoch:      1,
			SlotStatus: evnectere.SlotPending,
		}
		if err := enc.Encode(ev); err != nil {
			_ = f.Close()
			t.Fatalf("encode noise event %d: %v", seq, err)
		}
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		t.Fatalf("flush noise events: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close noise events: %v", err)
	}
}

func appendScopedReviewEventsJSONL(t *testing.T, dataDir, swarmID string, startSeq, endSeq uint64, ts time.Time) {
	t.Helper()
	path := filepath.Join(dataDir, "review_port", "events.jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	bw := bufio.NewWriterSize(f, 256*1024)
	enc := json.NewEncoder(bw)
	for seq := startSeq; seq <= endSeq; seq++ {
		ev := newWakeReviewEvent(
			"nectere-local", swarmID, fmt.Sprintf("t_suf_%d", seq), "slot-1",
			seq, 1, evnectere.EventSlotOpened, evnectere.SlotPending,
			ts, "ver-a", fmt.Sprintf("asg-suf-%d", seq), nil, false,
		)
		ev.Slot.PinnedReviewer = ""
		ev.Slot.PolicyAllowsSubstitution = true
		if err := enc.Encode(ev); err != nil {
			_ = f.Close()
			t.Fatalf("encode scoped event %d: %v", seq, err)
		}
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		t.Fatalf("flush scoped events: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close scoped events: %v", err)
	}
}

func newRealRingTestLS() *recordingWakeLS {
	ls := newRecordingWakeLS()
	ls.setSnapshot("init", &lsclient.TrajectorySnapshot{})
	return ls
}

func TestEventumReviewGap_RealSwarmManagerFiniteRingRotation(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 9, 30, 0, 0, time.UTC))
	fakeLS := newRealRingTestLS()

	openMgr := func() *swarm.Manager {
		t.Helper()
		m, err := swarm.NewManager(fakeLS, dataDir, dataDir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		m.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
		return m
	}

	mgr := openMgr()
	coord := "coord-ring"
	sw, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title: "Real ring rotation", GoalPurpose: "Verify bounded gap recovery on real 4096 ring",
		CoordinatorConvID: coord,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := sw.SwarmID
	spawn := func(name, role, model string) *swarm.MemberRecord {
		t.Helper()
		m, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: sid, CallerConvID: coord, Name: name, Role: role, Model: model,
			Brief: "ring " + name, StartParked: role == swarm.RoleVerifier,
		})
		if err != nil {
			t.Fatalf("SpawnMember(%s): %v", name, err)
		}
		return m
	}
	w1 := spawn("w1", swarm.RoleWorker, "pro")
	vA := spawn("ver-a", swarm.RoleVerifier, "opus-high")
	spawn("ver-b", swarm.RoleVerifier, "opus-high")

	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sid, CallerConvID: coord, Name: "t_ring", Purpose: "ring gap", Witnesses: []string{vA.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coord, TaskName: "t_ring", Assignee: w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_ring", Content: "artifact 1",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}

	// Ensure seq 1 is recorded in review_port.
	rScope := evnectere.ReviewScope{SwarmID: sid, CallerPrincipal: defaultEventumReviewPrincipal}
	obs1, err := mgr.ReviewPort().ObserveReviews(ctx, rScope, "0")
	if err != nil || obs1.HighWaterSeq != 1 || len(obs1.Events) != 1 {
		t.Fatalf("expected initial real ReviewPort event seq 1, got %+v err=%v", obs1, err)
	}

	// Durably ingest N=1 and pause before drain/consume (missing initial reviewwatch cursor).
	recDir := t.TempDir()
	rec1, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir: recDir, Port: mgr.ReviewPort(), Clock: clk, Mode: eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{
			WriterID: "owner-real", AutoHandoff: true,
			CrashHook: crashAtPoint(reviewCrashOnWakeExecutorBeforeDrain),
		},
	})
	if err != nil {
		t.Fatalf("rec1: %v", err)
	}
	if _, err := rec1.ReconcileViaScheduler(ctx, sid); err == nil {
		t.Fatal("expected crash before drain")
	}
	rec1.Stop()

	// Append N+1=2 (confirmed loss of ver-a -> repairable to ver-b), then rotate the real 4096 ring
	// so minRetainedSeq=2 (seq 1 evicted, seq 2 still retained for afterSeq=1 ingress).
	if err := mgr.MarkReviewerConfirmedLoss(sid, "t_ring", vA.Name, "ring_loss", nex.TransitionReasonConfirmedTerminalLoss); err != nil {
		t.Fatalf("MarkReviewerConfirmedLoss: %v", err)
	}
	mgr.Close()
	appendNoiseReviewEventsJSONL(t, dataDir, 3, 4096, clk.Now())

	mgr2 := openMgr()
	t.Cleanup(mgr2.Close)
	// Create/report a second task on a separate swarm to trigger live appendEventErr rotation (seq 4097 -> minRetainedSeq=2).
	noiseSW, err := mgr2.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Noise", GoalPurpose: "Rotate", CoordinatorConvID: "coord-n"})
	if err != nil {
		t.Fatal(err)
	}
	nw, err := mgr2.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: noiseSW.SwarmID, CallerConvID: "coord-n", Name: "nw", Role: swarm.RoleWorker, Model: "pro", Brief: "nw", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}
	nv, err := mgr2.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: noiseSW.SwarmID, CallerConvID: "coord-n", Name: "nv", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "nv", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr2.CreateTask(swarm.CreateTaskRequest{SwarmID: noiseSW.SwarmID, CallerConvID: "coord-n", Name: "tn", Purpose: "rot", Witnesses: []string{nv.Name}}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr2.ClaimTask(swarm.ClaimTaskRequest{SwarmID: noiseSW.SwarmID, CallerConvID: "coord-n", TaskName: "tn", Assignee: nw.Name}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr2.ReportWork(swarm.ReportWorkRequest{SwarmID: noiseSW.SwarmID, CallerConvID: nw.ConversationID, TaskName: "tn", Content: "rot"}); err != nil {
		t.Fatal(err)
	}

	realPort := &gapInjectReviewPort{ReviewPort: mgr2.ReviewPort()}
	rwKey := reviewScopeKeyFor(sid)
	rec2, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir: recDir, Port: realPort, Clock: clk, Mode: eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{WriterID: "owner-real", AutoHandoff: true},
	})
	if err != nil {
		t.Fatalf("rec2: %v", err)
	}
	defer rec2.Stop()

	// Real nectereReviewPort omits GapDetected on afterSeq=0, yet expectedSeqs=[1] catches evicted seq 1!
	if _, err := rec2.ReconcileViaScheduler(ctx, sid); !errors.Is(err, errReviewGapBlocked) {
		t.Fatalf("expected blocked gap on real 4096-ring rotation, got %v", err)
	}
	if cur, ok, _ := rec2.store.LoadCursor(ctx, rwKey); ok {
		t.Fatalf("cursor must remain unset, got %q", cur)
	}
	if realPort.repairCalls.Load() != 0 {
		t.Fatalf("expected 0 repairs before recovery, got %d", realPort.repairCalls.Load())
	}
	if gap, ok, _ := rec2.BlockedReviewGap(ctx, sid); !ok || gap.Source != "consumer" || gap.PageMaxSeq != 1 {
		t.Fatalf("unexpected real-ring blocked gap: ok=%t gap=%+v", ok, gap)
	}

	// Bounded replay must fail closed while seq 1 remains evicted; explicit fenced resync succeeds.
	if _, err := rec2.ResyncBlockedReviewGap(ctx, sid, false); !errors.Is(err, errReviewGapBlocked) {
		t.Fatalf("allowSnapshotResync=false must stay blocked on evicted real ring, got %v", err)
	}
	res, err := rec2.ResyncBlockedReviewGap(ctx, sid, true)
	if err != nil || !res.Recovered || res.Method != "fenced_snapshot_resync" || res.ToSeq != 4097 {
		t.Fatalf("real-ring resync failed: res=%+v err=%v", res, err)
	}
	if realPort.repairCalls.Load() != 1 || res.Report.RepairsApplied != 1 {
		t.Fatalf("expected 1 repair on real-ring resync, got calls=%d applied=%d", realPort.repairCalls.Load(), res.Report.RepairsApplied)
	}
	if _, ok, _ := rec2.BlockedReviewGap(ctx, sid); ok {
		t.Fatal("blocked gap must be cleared after real-ring resync")
	}
	// Reopen and reconcile: consumes the repair event at seq 4098 with 0 duplicate repairs.
	rec2.Stop()
	rec3, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir: recDir, Port: realPort, Clock: clk, Mode: eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{WriterID: "owner-real", AutoHandoff: true},
	})
	if err != nil {
		t.Fatalf("rec3: %v", err)
	}
	defer rec3.Stop()
	if _, err := rec3.ReconcileViaScheduler(ctx, sid); err != nil {
		t.Fatalf("post-resync real-ring reconcile: %v", err)
	}
	if realPort.repairCalls.Load() != 1 {
		t.Fatalf("expected 0 duplicate repairs after post-resync reconcile, got %d", realPort.repairCalls.Load())
	}

	// Real nectereReviewPort ingress empty-gap response (afterSeq=4098 > 0, rotate 4097+ more -> minRetainedSeq=4100 > 4099).
	mgr2.Close()
	appendNoiseReviewEventsJSONL(t, dataDir, 4099, 8195, clk.Now())
	mgr3 := openMgr()
	t.Cleanup(mgr3.Close)
	rec3.Stop()
	rec4, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir: recDir, Port: mgr3.ReviewPort(), Clock: clk, Mode: eventumReviewModeEventumScheduler,
		Wake: &eventumReviewWakeOptions{WriterID: "owner-real", AutoHandoff: true},
	})
	if err != nil {
		t.Fatalf("rec4: %v", err)
	}
	defer rec4.Stop()
	if n, err := rec4.wakeBridge.IngestSwarm(ctx, sid); n != 0 || !errors.Is(err, errReviewGapBlocked) || !errors.Is(err, errReviewCursorGap) {
		t.Fatalf("expected real-ring ingress gap error, got n=%d err=%v", n, err)
	}
	if ing, _, _ := rec4.wakeBridge.hostStore.GetIngress(ctx, sid); ing.SubmittedSeq != 4098 {
		t.Fatalf("real-ring ingress advanced SubmittedSeq from 4098 to %d", ing.SubmittedSeq)
	}
	if gap, ok, _ := rec4.BlockedReviewGap(ctx, sid); !ok || gap.Source != "ingress" || gap.ExpectedAfterSeq != 4098 {
		t.Fatalf("unexpected real-ring ingress blocked gap: ok=%t gap=%+v", ok, gap)
	}
}

func TestEventumReviewGap_FirstIngressZeroCursorRetentionProbeRealRing(t *testing.T) {
	ctx := context.Background()
	clk := newWakeTestClock(time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC))

	setupRealSwarmWithTask := func(t *testing.T, mgr *swarm.Manager, title, coord, taskName string, extraVerifier bool) (string, string) {
		t.Helper()
		sw, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title: title, GoalPurpose: "Verify zero-cursor first-ingress retention probe", CoordinatorConvID: coord,
		})
		if err != nil {
			t.Fatalf("InitSwarm(%s): %v", title, err)
		}
		w, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: sw.SwarmID, CallerConvID: coord, Name: "w1", Role: swarm.RoleWorker, Model: "pro", Brief: "w1", StartParked: true,
		})
		if err != nil {
			t.Fatalf("SpawnMember w1: %v", err)
		}
		vA, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: sw.SwarmID, CallerConvID: coord, Name: "ver-a", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "vA", StartParked: true,
		})
		if err != nil {
			t.Fatalf("SpawnMember ver-a: %v", err)
		}
		if extraVerifier {
			if _, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
				SwarmID: sw.SwarmID, CallerConvID: coord, Name: "ver-b", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "vB", StartParked: true,
			}); err != nil {
				t.Fatalf("SpawnMember ver-b: %v", err)
			}
		}
		if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
			SwarmID: sw.SwarmID, CallerConvID: coord, Name: taskName, Purpose: taskName, Witnesses: []string{vA.Name},
		}); err != nil {
			t.Fatalf("CreateTask(%s): %v", taskName, err)
		}
		if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID: sw.SwarmID, CallerConvID: coord, TaskName: taskName, Assignee: w.Name,
		}); err != nil {
			t.Fatalf("ClaimTask(%s): %v", taskName, err)
		}
		if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
			SwarmID: sw.SwarmID, CallerConvID: w.ConversationID, TaskName: taskName, Content: "artifact-" + taskName,
		}); err != nil {
			t.Fatalf("ReportWork(%s): %v", taskName, err)
		}
		return sw.SwarmID, vA.Name
	}

	openRealMgr := func(t *testing.T, dataDir string, fakeLS *recordingWakeLS) *swarm.Manager {
		t.Helper()
		m, err := swarm.NewManager(fakeLS, dataDir, dataDir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		m.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
		return m
	}

	// Subtest 1: Empty unflagged after=0 response (swarm A seq 1, 4097 events for B -> minRetained=3, hw=4098)
	// with zero handoff_seq and zero submitted_seq MUST persist a conservative block (not idle).
	t.Run("empty_after_zero_min_retained_3_blocks_and_resyncs", func(t *testing.T) {
		dataDir := t.TempDir()
		fakeLS := newRealRingTestLS()
		mgr := openRealMgr(t, dataDir, fakeLS)
		sidA, _ := setupRealSwarmWithTask(t, mgr, "SwarmA", "coord-a", "t_a", true)
		mgr.Close()

		// Append 4096 noise events for B (2..4097), reopen, emit live event 4098 for B -> minRetained=3.
		appendNoiseReviewEventsJSONL(t, dataDir, 2, 4097, clk.Now())
		mgr2 := openRealMgr(t, dataDir, fakeLS)
		t.Cleanup(mgr2.Close)
		setupRealSwarmWithTask(t, mgr2, "SwarmB", "coord-b", "t_b", false)

		scopeA := evnectere.ReviewScope{SwarmID: sidA, CallerPrincipal: defaultEventumReviewPrincipal}
		raw0, err := mgr2.ReviewPort().ObserveReviews(ctx, scopeA, "0")
		if err != nil || len(raw0.Events) != 0 || raw0.GapDetected || raw0.CursorExpired || raw0.HighWaterSeq != 4098 {
			t.Fatalf("expected unflagged empty after=0 hw=4098, got %+v err=%v", raw0, err)
		}

		// Fresh reconciler: zero handoff_seq, zero submitted_seq, unset reviewwatch cursor.
		recDir := t.TempDir()
		portA := &gapInjectReviewPort{ReviewPort: mgr2.ReviewPort()}
		rec1, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: recDir, Port: portA, Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-first", AutoHandoff: true},
		})
		if err != nil {
			t.Fatalf("rec1: %v", err)
		}
		if _, err := rec1.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errReviewGapBlocked) || !errors.Is(err, errReviewCursorGap) {
			rec1.Stop()
			t.Fatalf("first ingress with minRetained=3 must block (not idle), got %v", err)
		}
		m1 := rec1.MetricsSnapshot()
		if m1.BlockedGapDetections != 1 || m1.FactsSubmitted != 0 || m1.WakesEmitted != 0 || portA.repairCalls.Load() != 0 {
			rec1.Stop()
			t.Fatalf("unexpected side effects on conservative block: metrics=%+v repairs=%d", m1, portA.repairCalls.Load())
		}
		if ing, ok, _ := rec1.wakeBridge.hostStore.GetIngress(ctx, sidA); ok && ing.SubmittedSeq != 0 {
			rec1.Stop()
			t.Fatalf("SubmittedSeq must stay 0, got %d", ing.SubmittedSeq)
		}
		if _, ok, _ := rec1.store.LoadCursor(ctx, reviewScopeKeyFor(sidA)); ok {
			rec1.Stop()
			t.Fatal("reviewwatch cursor must stay unset on conservative first-ingress block")
		}
		gap1, ok, err := rec1.BlockedReviewGap(ctx, sidA)
		if err != nil || !ok || gap1.Source != "ingress" || gap1.ExpectedAfterSeq != 0 || gap1.PageMaxSeq != 0 || gap1.ObservedHighWaterSeq != 4098 {
			rec1.Stop()
			t.Fatalf("unexpected blocked gap: ok=%t gap=%+v err=%v", ok, gap1, err)
		}
		rec1.Stop()

		// Survives restart; bounded replay fails closed; explicit fenced resync succeeds.
		rec2, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: recDir, Port: portA, Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-first", AutoHandoff: true},
		})
		if err != nil {
			t.Fatalf("rec2: %v", err)
		}
		defer rec2.Stop()
		if _, ok, _ := rec2.BlockedReviewGap(ctx, sidA); !ok {
			t.Fatal("conservative first-ingress blocked gap did not survive restart")
		}
		if _, err := rec2.ResyncBlockedReviewGap(ctx, sidA, false); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("allowSnapshotResync=false must stay blocked when completeness cannot be proved, got %v", err)
		}
		res, err := rec2.ResyncBlockedReviewGap(ctx, sidA, true)
		if err != nil || !res.Recovered || res.Method != "fenced_snapshot_resync" || res.ToSeq != 4098 {
			t.Fatalf("explicit fenced resync failed: res=%+v err=%v", res, err)
		}
		if _, ok, _ := rec2.BlockedReviewGap(ctx, sidA); ok {
			t.Fatal("blocked gap must be cleared after resync")
		}
		if ing, ok, _ := rec2.wakeBridge.hostStore.GetIngress(ctx, sidA); !ok || ing.SubmittedSeq != 4098 {
			t.Fatalf("SubmittedSeq after resync=(%t,%d) want 4098", ok, ing.SubmittedSeq)
		}
		if _, err := rec2.ReconcileViaScheduler(ctx, sidA); err != nil {
			t.Fatalf("post-resync reconcile failed: %v", err)
		}

		// Empty brand-new swarm C created after rotation also blocks conservatively and resyncs cleanly.
		swC, err := mgr2.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "SwarmC", GoalPurpose: "Empty", CoordinatorConvID: "coord-c"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rec2.ReconcileViaScheduler(ctx, swC.SwarmID); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("empty new swarm on rotated ring must conservatively block, got %v", err)
		}
		if _, err := rec2.ResyncBlockedReviewGap(ctx, swC.SwarmID, false); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("empty new swarm replay must fail closed, got %v", err)
		}
		resC, err := rec2.ResyncBlockedReviewGap(ctx, swC.SwarmID, true)
		if err != nil || !resC.Recovered || resC.ToSeq != 4098 {
			t.Fatalf("empty new swarm resync failed: res=%+v err=%v", resC, err)
		}
		if _, err := rec2.ReconcileViaScheduler(ctx, swC.SwarmID); err != nil {
			t.Fatalf("empty new swarm post-resync reconcile failed: %v", err)
		}
	})

	// Subtest 2: Suffix unflagged after=0 response (swarm A seq 1, 4096 events for B, swarm A loss seq 4098
	// -> minRetained=3) MUST block before ingesting the suffix or issuing any repair; shadow also fails closed.
	t.Run("suffix_after_zero_min_retained_3_blocks_before_ingest_and_repair", func(t *testing.T) {
		dataDir := t.TempDir()
		fakeLS := newRealRingTestLS()
		mgr := openRealMgr(t, dataDir, fakeLS)
		sidA, vAName := setupRealSwarmWithTask(t, mgr, "SwarmASuf", "coord-as", "t_as", true)
		mgr.Close()

		appendNoiseReviewEventsJSONL(t, dataDir, 2, 4097, clk.Now())
		mgr2 := openRealMgr(t, dataDir, fakeLS)
		t.Cleanup(mgr2.Close)
		// Seq 4098 is a repairable confirmed loss on swarm A (pushes minRetained to 3).
		if err := mgr2.MarkReviewerConfirmedLoss(sidA, "t_as", vAName, "suffix_loss", nex.TransitionReasonConfirmedTerminalLoss); err != nil {
			t.Fatalf("MarkReviewerConfirmedLoss: %v", err)
		}
		scopeA := evnectere.ReviewScope{SwarmID: sidA, CallerPrincipal: defaultEventumReviewPrincipal}
		raw0, err := mgr2.ReviewPort().ObserveReviews(ctx, scopeA, "0")
		if err != nil || len(raw0.Events) != 1 || raw0.Events[0].Seq != 4098 || raw0.GapDetected || raw0.CursorExpired || raw0.HighWaterSeq != 4098 {
			t.Fatalf("expected unflagged suffix [4098], got %+v err=%v", raw0, err)
		}

		recDir := t.TempDir()
		portA := &gapInjectReviewPort{ReviewPort: mgr2.ReviewPort()}
		rec, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: recDir, Port: portA, Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-suf", AutoHandoff: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rec.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errReviewGapBlocked) || !errors.Is(err, errReviewCursorGap) {
			rec.Stop()
			t.Fatalf("suffix after=0 with minRetained=3 must block before ingest, got %v", err)
		}
		if m := rec.MetricsSnapshot(); m.FactsSubmitted != 0 || m.WakesEmitted != 0 || portA.repairCalls.Load() != 0 {
			rec.Stop()
			t.Fatalf("suffix must not be ingested or repaired before resync: metrics=%+v repairs=%d", m, portA.repairCalls.Load())
		}
		if _, err := rec.ResyncBlockedReviewGap(ctx, sidA, false); !errors.Is(err, errReviewGapBlocked) {
			rec.Stop()
			t.Fatalf("bounded replay must stay blocked on suffix gap, got %v", err)
		}

		// Shadow mode and CompareReviewStores on the same rotated real ring fail closed with 0 actuator calls.
		shRec, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: t.TempDir(), Port: mgr2.ReviewPort(), Clock: clk, Mode: eventumReviewModeShadow,
		})
		if err != nil {
			rec.Stop()
			t.Fatal(err)
		}
		out, parity, sErr := shRec.ReconcileShadow(ctx, sidA)
		if !errors.Is(sErr, errReviewGapBlocked) || !out.Blocked || !parity.BlockedGap || parity.Matched {
			shRec.Stop()
			rec.Stop()
			t.Fatalf("shadow must block on rotated real ring suffix: out=%+v parity=%+v err=%v", out, parity, sErr)
		}
		if shRec.MetricsSnapshot().ShadowActuatorAttempts != 0 {
			shRec.Stop()
			rec.Stop()
			t.Fatal("shadow attempted actuator call")
		}
		cmpRep, cmpErr := CompareReviewStores(ctx, shRec.store, shRec.shadow.store, mgr2.ReviewPort(), scopeA, shRec.metrics)
		shRec.Stop()
		if cmpErr != nil || cmpRep.Matched || !cmpRep.BlockedGap {
			rec.Stop()
			t.Fatalf("CompareReviewStores must flag BlockedGap on real ring minRetained=3: rep=%+v err=%v", cmpRep, cmpErr)
		}

		// Explicit fenced resync repairs the lost slot once and clears the block; reopen does not duplicate.
		res, err := rec.ResyncBlockedReviewGap(ctx, sidA, true)
		if err != nil || !res.Recovered || res.ToSeq != 4098 || portA.repairCalls.Load() != 1 {
			rec.Stop()
			t.Fatalf("suffix resync failed: res=%+v repairs=%d err=%v", res, portA.repairCalls.Load(), err)
		}
		rec.Stop()
		rec2, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: recDir, Port: portA, Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-suf", AutoHandoff: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer rec2.Stop()
		if _, err := rec2.ReconcileViaScheduler(ctx, sidA); err != nil {
			t.Fatalf("post-resync reconcile failed: %v", err)
		}
		if portA.repairCalls.Load() != 1 {
			t.Fatalf("expected 0 duplicate repairs, got %d", portA.repairCalls.Load())
		}
	})

	// Subtest 3: Empty suffix at exact minRetained=2 (A has seq 1, B emits 2..4097, hw=4097).
	// Both raw ObserveReviews probes (after=0 and after=1) return empty and unflagged, yet
	// reconciliation (ingress, shadow, consumer, recovery) must fail closed, persist the gap
	// across restart without advancing cursor/acks, and recover A's seq-1 work via fenced resync.
	t.Run("empty_after_zero_min_retained_2_blocks_persists_and_resyncs", func(t *testing.T) {
		dataDir := t.TempDir()
		fakeLS := newRealRingTestLS()
		mgr := openRealMgr(t, dataDir, fakeLS)
		sidA, vAName := setupRealSwarmWithTask(t, mgr, "SwarmA_m2_empty", "coord-am2e", "t_am2e", true)
		mgr.Close()

		appendNoiseReviewEventsJSONL(t, dataDir, 2, 4096, clk.Now())
		mgr2 := openRealMgr(t, dataDir, fakeLS)
		t.Cleanup(mgr2.Close)
		// Live append seq 4097 for B triggers real ring rotation to minRetained=2, high=4097.
		setupRealSwarmWithTask(t, mgr2, "SwarmB_m2_empty", "coord-bm2e", "t_bm2e", false)

		scopeA := evnectere.ReviewScope{SwarmID: sidA, CallerPrincipal: defaultEventumReviewPrincipal}
		raw0, err := mgr2.ReviewPort().ObserveReviews(ctx, scopeA, "0")
		if err != nil || len(raw0.Events) != 0 || raw0.GapDetected || raw0.CursorExpired || raw0.HighWaterSeq != 4097 {
			t.Fatalf("expected unflagged empty after=0 hw=4097, got %+v err=%v", raw0, err)
		}
		raw1, err := mgr2.ReviewPort().ObserveReviews(ctx, scopeA, "1")
		if err != nil || len(raw1.Events) != 0 || raw1.GapDetected || raw1.CursorExpired || raw1.HighWaterSeq != 4097 {
			t.Fatalf("expected unflagged empty after=1 hw=4097, got %+v err=%v", raw1, err)
		}
		prov, ok := unwrapReviewRetentionWindow(mgr2.ReviewPort())
		if !ok {
			t.Fatal("real ReviewPort must expose reviewRetentionWindowProvider")
		}
		if minR, hw, capR := prov.ReviewRetentionWindow(); minR != 2 || hw != 4097 || capR != defaultReviewPortMaxRingSize {
			t.Fatalf("ReviewRetentionWindow=(%d,%d,%d), want (2,4097,%d)", minR, hw, capR, defaultReviewPortMaxRingSize)
		}

		recDir := t.TempDir()
		portA := &gapInjectReviewPort{ReviewPort: mgr2.ReviewPort()}
		if _, ok := unwrapReviewRetentionWindow(portA); !ok {
			t.Fatal("counting gapInjectReviewPort must unwrap to real reviewRetentionWindowProvider")
		}
		rec1, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: recDir, Port: portA, Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-m2e", AutoHandoff: true},
		})
		if err != nil {
			t.Fatalf("rec1: %v", err)
		}
		if _, err := rec1.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errReviewGapBlocked) || !errors.Is(err, errReviewCursorGap) {
			rec1.Stop()
			t.Fatalf("first ingress with minRetained=2 must block (not idle), got %v", err)
		}
		m1 := rec1.MetricsSnapshot()
		if m1.BlockedGapDetections != 1 || m1.FactsSubmitted != 0 || m1.WakesEmitted != 0 || m1.AckCalls != 0 ||
			portA.repairCalls.Load() != 0 || portA.snapshotCalls.Load() != 0 {
			rec1.Stop()
			t.Fatalf("unexpected side effects on minRetained=2 block: metrics=%+v repairs=%d snaps=%d",
				m1, portA.repairCalls.Load(), portA.snapshotCalls.Load())
		}
		if ing, ok, _ := rec1.wakeBridge.hostStore.GetIngress(ctx, sidA); ok && ing.SubmittedSeq != 0 {
			rec1.Stop()
			t.Fatalf("SubmittedSeq must stay 0, got %d", ing.SubmittedSeq)
		}
		if _, ok, _ := rec1.store.LoadCursor(ctx, reviewScopeKeyFor(sidA)); ok {
			rec1.Stop()
			t.Fatal("reviewwatch cursor must stay unset on minRetained=2 block")
		}
		if obs, err := rec1.store.ListObligations(ctx, sidA); err != nil || len(obs) != 0 {
			rec1.Stop()
			t.Fatalf("expected 0 obligations before recovery, got len=%d err=%v", len(obs), err)
		}
		if ws, found, err := rec1.wakeBridge.wakePort.LookupScopedWake(ctx, rec1.wakeBridge.consumerScope(sidA)); err != nil || (found && (ws.HighestFactSeq != 0 || ws.AckedThroughSeq != 0)) {
			rec1.Stop()
			t.Fatalf("unexpected wake progress before recovery: found=%t ws=%+v err=%v", found, ws, err)
		}
		gap1, ok, err := rec1.BlockedReviewGap(ctx, sidA)
		if err != nil || !ok || gap1.Source != "ingress" || gap1.ExpectedAfterSeq != 0 || gap1.PageMaxSeq != 0 ||
			gap1.MinRetainedSeq != 2 || gap1.ObservedHighWaterSeq != 4097 {
			rec1.Stop()
			t.Fatalf("unexpected blocked gap: ok=%t gap=%+v err=%v", ok, gap1, err)
		}

		// Shadow mode, CompareReviewStores, and consumer boundedReviewPort also fail closed.
		shRec, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: t.TempDir(), Port: mgr2.ReviewPort(), Clock: clk, Mode: eventumReviewModeShadow,
		})
		if err != nil {
			rec1.Stop()
			t.Fatal(err)
		}
		out, parity, sErr := shRec.ReconcileShadow(ctx, sidA)
		if !errors.Is(sErr, errReviewGapBlocked) || !out.Blocked || !parity.BlockedGap || parity.Matched ||
			shRec.MetricsSnapshot().ShadowActuatorAttempts != 0 {
			shRec.Stop()
			rec1.Stop()
			t.Fatalf("shadow must block on minRetained=2 empty: out=%+v parity=%+v err=%v", out, parity, sErr)
		}
		if _, ok, _ := shRec.shadow.store.LoadCursor(ctx, reviewScopeKeyFor(sidA)); ok {
			shRec.Stop()
			rec1.Stop()
			t.Fatal("shadow cursor must stay unset on minRetained=2 block")
		}
		cmpRep, cmpErr := CompareReviewStores(ctx, shRec.store, shRec.shadow.store, mgr2.ReviewPort(), scopeA, shRec.metrics)
		if cmpErr != nil || cmpRep.Matched || !cmpRep.BlockedGap || cmpRep.RetainedHighWaterSeq != 4097 {
			shRec.Stop()
			rec1.Stop()
			t.Fatalf("CompareReviewStores must block on minRetained=2 empty: rep=%+v err=%v", cmpRep, cmpErr)
		}
		if err := shRec.store.SaveCursor(ctx, reviewScopeKeyFor(sidA), "4097", clk.Now()); err != nil {
			shRec.Stop()
			rec1.Stop()
			t.Fatal(err)
		}
		if rErr := recoverSettledReviewsFrom(ctx, mgr2.ReviewPort(), shRec.store, clk, scopeA, 0); !errors.Is(rErr, errReviewCursorGap) {
			shRec.Stop()
			rec1.Stop()
			t.Fatalf("recoverSettledReviewsFrom must fail closed on minRetained=2, got %v", rErr)
		}
		shRec.Stop()
		bp := &boundedReviewPort{
			inner:      wrapFencedReviewPort(portA, func(context.Context) error { return nil }),
			swarmID:    sidA,
			maxSeq:     1,
			enforceCap: true,
		}
		if _, bErr := bp.ObserveReviews(ctx, scopeA, "0"); !errors.Is(bErr, errReviewCursorGap) || !bp.gapObserved.Load() {
			rec1.Stop()
			t.Fatalf("boundedReviewPort must fail closed on minRetained=2 empty, got err=%v gapObserved=%t", bErr, bp.gapObserved.Load())
		}
		if portA.snapshotCalls.Load() != 0 {
			rec1.Stop()
			t.Fatalf("provider path must not call SnapshotReviews, got %d", portA.snapshotCalls.Load())
		}

		// Reopen/restart: gap remains durably blocked; normal tick does not silently succeed or advance.
		obsBeforeRestart := portA.observeCalls.Load()
		rec1.Stop()
		rec2, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: recDir, Port: portA, Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-m2e", AutoHandoff: true},
		})
		if err != nil {
			t.Fatalf("rec2: %v", err)
		}
		defer rec2.Stop()
		gap2, ok, err := rec2.BlockedReviewGap(ctx, sidA)
		if err != nil || !ok || gap2.MinRetainedSeq != 2 || gap2.ObservedHighWaterSeq != 4097 {
			t.Fatalf("blocked gap did not survive restart intact: ok=%t gap=%+v err=%v", ok, gap2, err)
		}
		if _, err := rec2.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("post-restart normal reconcile must stay blocked, got %v", err)
		}
		if portA.observeCalls.Load() != obsBeforeRestart || rec2.MetricsSnapshot().AckCalls != 0 || portA.repairCalls.Load() != 0 {
			t.Fatalf("blocked post-restart tick touched port or acked: obs=%d->%d acks=%d repairs=%d",
				obsBeforeRestart, portA.observeCalls.Load(), rec2.MetricsSnapshot().AckCalls, portA.repairCalls.Load())
		}
		if _, ok, _ := rec2.store.LoadCursor(ctx, reviewScopeKeyFor(sidA)); ok {
			t.Fatal("cursor must stay unset after post-restart blocked tick")
		}
		if _, err := rec2.ResyncBlockedReviewGap(ctx, sidA, false); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("allowSnapshotResync=false must stay blocked at minRetained=2, got %v", err)
		}

		// Explicit fenced resync clears the gap and recovers A's missing seq-1 pending work.
		res, err := rec2.ResyncBlockedReviewGap(ctx, sidA, true)
		if err != nil || !res.Recovered || res.Method != "fenced_snapshot_resync" || res.ToSeq != 4097 {
			t.Fatalf("explicit fenced resync failed: res=%+v err=%v", res, err)
		}
		if _, ok, _ := rec2.BlockedReviewGap(ctx, sidA); ok {
			t.Fatal("blocked gap must be cleared after resync")
		}
		if cur, ok, _ := rec2.store.LoadCursor(ctx, reviewScopeKeyFor(sidA)); !ok || string(cur) != "4097" {
			t.Fatalf("cursor after resync=(%t,%q), want 4097", ok, cur)
		}
		if ing, ok, _ := rec2.wakeBridge.hostStore.GetIngress(ctx, sidA); !ok || ing.SubmittedSeq != 4097 {
			t.Fatalf("SubmittedSeq after resync=(%t,%d), want 4097", ok, ing.SubmittedSeq)
		}
		obs, err := rec2.store.ListObligations(ctx, sidA)
		if err != nil || len(obs) != 1 || obs[0].Subject.TaskName != "t_am2e" {
			t.Fatalf("expected missing seq-1 obligation t_am2e recovered from snapshot, got %+v err=%v", obs, err)
		}

		// Subsequent normal work for A (seq 4098) reconciles cleanly.
		if err := mgr2.MarkReviewerConfirmedLoss(sidA, "t_am2e", vAName, "post_resync_loss", nex.TransitionReasonConfirmedTerminalLoss); err != nil {
			t.Fatalf("MarkReviewerConfirmedLoss: %v", err)
		}
		if _, err := rec2.ReconcileViaScheduler(ctx, sidA); err != nil {
			t.Fatalf("post-resync normal reconcile failed: %v", err)
		}
		if portA.repairCalls.Load() != 1 {
			t.Fatalf("expected 1 repair for post-resync loss, got %d", portA.repairCalls.Load())
		}
		if cur, ok, _ := rec2.store.LoadCursor(ctx, reviewScopeKeyFor(sidA)); !ok || string(cur) != "4098" {
			t.Fatalf("cursor after normal work=(%t,%q), want 4098", ok, cur)
		}
	})

	// Subtest 4: Truncated suffix at exact minRetained=2 (A seq 1, B 2..3960, A 3961..4097 [137 > 128]).
	// ObserveReviews(0) and (1) return 128 events with Truncated=true and HighWaterSeq=4088 (<= 4096).
	// Reconciliation must block BEFORE ingesting/submitting/repairing/acking any of 3961..4088,
	// persist minRetained=2 and high=4097 across restart, and recover cleanly on fenced resync.
	t.Run("truncated_suffix_min_retained_2_blocks_before_ingest_and_resyncs", func(t *testing.T) {
		dataDir := t.TempDir()
		fakeLS := newRealRingTestLS()
		mgr := openRealMgr(t, dataDir, fakeLS)
		sidA, vAName := setupRealSwarmWithTask(t, mgr, "SwarmA_m2_trunc", "coord-am2t", "t_am2t", true)
		mgr.Close()

		appendNoiseReviewEventsJSONL(t, dataDir, 2, 3960, clk.Now())
		appendScopedReviewEventsJSONL(t, dataDir, sidA, 3961, 4096, clk.Now())
		mgr2 := openRealMgr(t, dataDir, fakeLS)
		t.Cleanup(mgr2.Close)
		// Live seq 4097 on A completes the 137-event suffix (3961..4097) and rotates ring to minRetained=2.
		if err := mgr2.MarkReviewerConfirmedLoss(sidA, "t_am2t", vAName, "trunc_loss", nex.TransitionReasonConfirmedTerminalLoss); err != nil {
			t.Fatalf("MarkReviewerConfirmedLoss: %v", err)
		}

		scopeA := evnectere.ReviewScope{SwarmID: sidA, CallerPrincipal: defaultEventumReviewPrincipal}
		raw0, err := mgr2.ReviewPort().ObserveReviews(ctx, scopeA, "0")
		if err != nil || len(raw0.Events) != 128 || !raw0.Truncated || raw0.HighWaterSeq != 4088 ||
			raw0.Events[0].Seq != 3961 || raw0.GapDetected || raw0.CursorExpired {
			t.Fatalf("expected truncated unflagged after=0 [3961..4088], got len=%d trunc=%t hw=%d gap=%t exp=%t err=%v",
				len(raw0.Events), raw0.Truncated, raw0.HighWaterSeq, raw0.GapDetected, raw0.CursorExpired, err)
		}
		raw1, err := mgr2.ReviewPort().ObserveReviews(ctx, scopeA, "1")
		if err != nil || len(raw1.Events) != 128 || !raw1.Truncated || raw1.HighWaterSeq != 4088 ||
			raw1.GapDetected || raw1.CursorExpired {
			t.Fatalf("expected truncated unflagged after=1 [3961..4088], got len=%d trunc=%t hw=%d gap=%t exp=%t err=%v",
				len(raw1.Events), raw1.Truncated, raw1.HighWaterSeq, raw1.GapDetected, raw1.CursorExpired, err)
		}

		recDir := t.TempDir()
		portA := &gapInjectReviewPort{ReviewPort: mgr2.ReviewPort()}
		rec1, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: recDir, Port: portA, Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-m2t", AutoHandoff: true},
		})
		if err != nil {
			t.Fatalf("rec1: %v", err)
		}
		if _, err := rec1.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errReviewGapBlocked) || !errors.Is(err, errReviewCursorGap) {
			rec1.Stop()
			t.Fatalf("truncated suffix at minRetained=2 must block before ingest, got %v", err)
		}
		m1 := rec1.MetricsSnapshot()
		if m1.EventsDiscovered != 0 || m1.FactsSubmitted != 0 || m1.WakesEmitted != 0 || m1.AckCalls != 0 ||
			portA.repairCalls.Load() != 0 || portA.snapshotCalls.Load() != 0 {
			rec1.Stop()
			t.Fatalf("truncated suffix leaked side effects before resync: metrics=%+v repairs=%d snaps=%d",
				m1, portA.repairCalls.Load(), portA.snapshotCalls.Load())
		}
		if seqs, err := rec1.wakeBridge.hostStore.ListIngestedSourceSeqs(ctx, sidA, 0, 5000); err != nil || len(seqs) != 0 {
			rec1.Stop()
			t.Fatalf("expected 0 ingested source seqs, got %v err=%v", seqs, err)
		}
		if obs, err := rec1.store.ListObligations(ctx, sidA); err != nil || len(obs) != 0 {
			rec1.Stop()
			t.Fatalf("expected 0 consumer obligations before resync, got %d err=%v", len(obs), err)
		}
		if ing, ok, _ := rec1.wakeBridge.hostStore.GetIngress(ctx, sidA); ok && ing.SubmittedSeq != 0 {
			rec1.Stop()
			t.Fatalf("SubmittedSeq must stay 0, got %d", ing.SubmittedSeq)
		}
		if _, ok, _ := rec1.store.LoadCursor(ctx, reviewScopeKeyFor(sidA)); ok {
			rec1.Stop()
			t.Fatal("cursor must stay unset on truncated minRetained=2 block")
		}
		gap1, ok, err := rec1.BlockedReviewGap(ctx, sidA)
		if err != nil || !ok || gap1.Source != "ingress" || gap1.ExpectedAfterSeq != 0 ||
			gap1.MinRetainedSeq != 2 || gap1.ObservedHighWaterSeq != 4097 {
			rec1.Stop()
			t.Fatalf("expected blocked gap minRetained=2 high=4097, got ok=%t gap=%+v err=%v", ok, gap1, err)
		}

		// Shadow, CompareReviewStores, and consumer boundedReviewPort all fail closed with high=4097.
		shRec, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: t.TempDir(), Port: mgr2.ReviewPort(), Clock: clk, Mode: eventumReviewModeShadow,
		})
		if err != nil {
			rec1.Stop()
			t.Fatal(err)
		}
		out, parity, sErr := shRec.ReconcileShadow(ctx, sidA)
		if !errors.Is(sErr, errReviewGapBlocked) || !out.Blocked || !parity.BlockedGap || parity.Matched ||
			shRec.MetricsSnapshot().ShadowActuatorAttempts != 0 {
			shRec.Stop()
			rec1.Stop()
			t.Fatalf("shadow must block on truncated minRetained=2: out=%+v parity=%+v err=%v", out, parity, sErr)
		}
		if obs, err := shRec.shadow.store.ListObligations(ctx, sidA); err != nil || len(obs) != 0 {
			shRec.Stop()
			rec1.Stop()
			t.Fatalf("shadow ingested truncated suffix before resync: len=%d err=%v", len(obs), err)
		}
		cmpRep, cmpErr := CompareReviewStores(ctx, shRec.store, shRec.shadow.store, mgr2.ReviewPort(), scopeA, shRec.metrics)
		shRec.Stop()
		if cmpErr != nil || cmpRep.Matched || !cmpRep.BlockedGap || cmpRep.RetainedHighWaterSeq != 4097 {
			rec1.Stop()
			t.Fatalf("CompareReviewStores must report BlockedGap hw=4097 on truncated suffix: rep=%+v err=%v", cmpRep, cmpErr)
		}
		bp := &boundedReviewPort{
			inner:      wrapFencedReviewPort(portA, func(context.Context) error { return nil }),
			swarmID:    sidA,
			maxSeq:     4088,
			enforceCap: true,
		}
		var bge *reviewCursorGapError
		if _, bErr := bp.ObserveReviews(ctx, scopeA, "0"); !errors.As(bErr, &bge) || bge.MinRetainedSeq != 2 || bge.HighWaterSeq != 4097 || !bp.gapObserved.Load() {
			rec1.Stop()
			t.Fatalf("boundedReviewPort must block truncated suffix with (2,4097), got err=%v", bErr)
		}

		// Restart: gap persists, normal reconcile stays blocked, allowSnapshotResync=false stays blocked.
		rec1.Stop()
		rec2, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: recDir, Port: portA, Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-m2t", AutoHandoff: true},
		})
		if err != nil {
			t.Fatalf("rec2: %v", err)
		}
		defer rec2.Stop()
		if g2, ok, _ := rec2.BlockedReviewGap(ctx, sidA); !ok || g2.MinRetainedSeq != 2 || g2.ObservedHighWaterSeq != 4097 {
			t.Fatalf("truncated blocked gap did not survive restart: ok=%t gap=%+v", ok, g2)
		}
		if _, err := rec2.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("post-restart normal reconcile must stay blocked, got %v", err)
		}
		if _, ok, _ := rec2.store.LoadCursor(ctx, reviewScopeKeyFor(sidA)); ok {
			t.Fatal("cursor must remain unset after restart while blocked")
		}
		if _, err := rec2.ResyncBlockedReviewGap(ctx, sidA, false); !errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("allowSnapshotResync=false must stay blocked on truncated minRetained=2, got %v", err)
		}

		// Explicit fenced resync repairs t_am2t once and clears the block; subsequent reconcile does not duplicate.
		res, err := rec2.ResyncBlockedReviewGap(ctx, sidA, true)
		if err != nil || !res.Recovered || res.Method != "fenced_snapshot_resync" || res.ToSeq != 4097 || portA.repairCalls.Load() != 1 {
			t.Fatalf("truncated suffix resync failed: res=%+v repairs=%d err=%v", res, portA.repairCalls.Load(), err)
		}
		if _, ok, _ := rec2.BlockedReviewGap(ctx, sidA); ok {
			t.Fatal("blocked gap must be cleared after truncated suffix resync")
		}
		if _, err := rec2.ReconcileViaScheduler(ctx, sidA); err != nil {
			t.Fatalf("post-resync reconcile failed: %v", err)
		}
		if portA.repairCalls.Load() != 1 {
			t.Fatalf("expected 0 duplicate repairs after resync, got %d", portA.repairCalls.Load())
		}
	})

	// Subtest 5: Unrotated cross-scope controls (small prefix, exact 4096 boundary single/empty/truncated)
	// must NOT produce false blocked gaps and must reconcile cleanly.
	t.Run("unrotated_cross_scope_controls_pass", func(t *testing.T) {
		// Control A: B seq 1, A seq 2.
		dirSmall := t.TempDir()
		mgrS := openRealMgr(t, dirSmall, newRealRingTestLS())
		t.Cleanup(mgrS.Close)
		setupRealSwarmWithTask(t, mgrS, "SwarmB1", "coord-b1", "t_b1", false)
		sidS, _ := setupRealSwarmWithTask(t, mgrS, "SwarmA2", "coord-a2", "t_a2", false)
		recS, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: t.TempDir(), Port: mgrS.ReviewPort(), Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-ok-s", AutoHandoff: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(recS.Stop)
		if _, err := recS.ReconcileViaScheduler(ctx, sidS); err != nil {
			t.Fatalf("unrotated cross-scope suffix [2] falsely blocked: %v", err)
		}
		if cur, ok, _ := recS.store.LoadCursor(ctx, reviewScopeKeyFor(sidS)); !ok || string(cur) != "2" {
			t.Fatalf("expected cursor 2, got (%t,%q)", ok, cur)
		}

		initIdleSwarm := func(t *testing.T, mgr *swarm.Manager, title, coord string) (string, string) {
			t.Helper()
			sw, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: title, GoalPurpose: title, CoordinatorConvID: coord})
			if err != nil {
				t.Fatal(err)
			}
			w, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
				SwarmID: sw.SwarmID, CallerConvID: coord, Name: "w1", Role: swarm.RoleWorker, Model: "pro", Brief: "w1", StartParked: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
				SwarmID: sw.SwarmID, CallerConvID: coord, Name: "ver-a", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "vA", StartParked: true,
			}); err != nil {
				t.Fatal(err)
			}
			return sw.SwarmID, w.ConversationID
		}
		emitTaskEvent := func(t *testing.T, mgr *swarm.Manager, sid, coord, wConv, taskName string) {
			t.Helper()
			if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
				SwarmID: sid, CallerConvID: coord, Name: taskName, Purpose: taskName, Witnesses: []string{"ver-a"},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
				SwarmID: sid, CallerConvID: coord, TaskName: taskName, Assignee: "w1",
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
				SwarmID: sid, CallerConvID: wConv, TaskName: taskName, Content: "art-" + taskName,
			}); err != nil {
				t.Fatal(err)
			}
		}

		// Control B: B emits 1..4095, A has seq 4096 (minRetained=1, high=4096).
		dir4096 := t.TempDir()
		ls4096 := newRealRingTestLS()
		mB := openRealMgr(t, dir4096, ls4096)
		sid4096, w4096 := initIdleSwarm(t, mB, "SwarmA_4096", "coord-a4096")
		mB.Close()
		appendNoiseReviewEventsJSONL(t, dir4096, 1, 4095, clk.Now())
		mB2 := openRealMgr(t, dir4096, ls4096)
		t.Cleanup(mB2.Close)
		emitTaskEvent(t, mB2, sid4096, "coord-a4096", w4096, "t_4096")
		rec4096, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: t.TempDir(), Port: mB2.ReviewPort(), Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-4096", AutoHandoff: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(rec4096.Stop)
		if _, err := rec4096.ReconcileViaScheduler(ctx, sid4096); err != nil {
			t.Fatalf("unrotated B=1..4095 A=4096 falsely blocked: %v", err)
		}
		if _, ok, _ := rec4096.BlockedReviewGap(ctx, sid4096); ok {
			t.Fatal("unexpected blocked gap at exact capacity 4096")
		}
		if cur, ok, _ := rec4096.store.LoadCursor(ctx, reviewScopeKeyFor(sid4096)); !ok || string(cur) != "4096" {
			t.Fatalf("expected cursor 4096, got (%t,%q)", ok, cur)
		}

		// Control C: B emits 1..4096, A has 0 events (minRetained=1, high=4096).
		dirEmpty := t.TempDir()
		lsEmpty := newRealRingTestLS()
		mC := openRealMgr(t, dirEmpty, lsEmpty)
		sidEmpty, _ := initIdleSwarm(t, mC, "SwarmA_empty4096", "coord-ae4096")
		mC.Close()
		appendNoiseReviewEventsJSONL(t, dirEmpty, 1, 4096, clk.Now())
		mC2 := openRealMgr(t, dirEmpty, lsEmpty)
		t.Cleanup(mC2.Close)
		recEmpty, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: t.TempDir(), Port: mC2.ReviewPort(), Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-e4096", AutoHandoff: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(recEmpty.Stop)
		if _, err := recEmpty.ReconcileViaScheduler(ctx, sidEmpty); err != nil {
			t.Fatalf("unrotated B=1..4096 A=empty falsely blocked: %v", err)
		}
		if _, ok, _ := recEmpty.BlockedReviewGap(ctx, sidEmpty); ok {
			t.Fatal("unexpected blocked gap for empty A at capacity 4096")
		}

		// Control D: B emits 1..3900, A emits 3901..4096 (196 events, truncated, minRetained=1, high=4096).
		dirTrunc := t.TempDir()
		lsTrunc := newRealRingTestLS()
		mD := openRealMgr(t, dirTrunc, lsTrunc)
		sidTrunc, wTrunc := initIdleSwarm(t, mD, "SwarmA_trunc4096", "coord-at4096")
		mD.Close()
		appendNoiseReviewEventsJSONL(t, dirTrunc, 1, 3900, clk.Now())
		appendScopedReviewEventsJSONL(t, dirTrunc, sidTrunc, 3901, 4095, clk.Now())
		mD2 := openRealMgr(t, dirTrunc, lsTrunc)
		t.Cleanup(mD2.Close)
		emitTaskEvent(t, mD2, sidTrunc, "coord-at4096", wTrunc, "t_at4096")
		scopeD := evnectere.ReviewScope{SwarmID: sidTrunc, CallerPrincipal: defaultEventumReviewPrincipal}
		rawD0, err := mD2.ReviewPort().ObserveReviews(ctx, scopeD, "0")
		if err != nil || len(rawD0.Events) != 128 || !rawD0.Truncated || rawD0.HighWaterSeq != 4028 {
			t.Fatalf("expected truncated unrotated page [3901..4028], got len=%d trunc=%t hw=%d err=%v",
				len(rawD0.Events), rawD0.Truncated, rawD0.HighWaterSeq, err)
		}
		recTrunc, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: t.TempDir(), Port: mD2.ReviewPort(), Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-t4096", AutoHandoff: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(recTrunc.Stop)
		if _, err := recTrunc.ReconcileViaScheduler(ctx, sidTrunc); err != nil {
			t.Fatalf("unrotated truncated B=1..3900 A=3901..4096 falsely blocked: %v", err)
		}
		if _, ok, _ := recTrunc.BlockedReviewGap(ctx, sidTrunc); ok {
			t.Fatal("unexpected blocked gap for unrotated truncated suffix at capacity 4096")
		}
		if cur, ok, _ := recTrunc.store.LoadCursor(ctx, reviewScopeKeyFor(sidTrunc)); !ok || string(cur) != "4096" {
			t.Fatalf("expected cursor 4096 after truncated unrotated ingest, got (%t,%q)", ok, cur)
		}
		if got := recTrunc.MetricsSnapshot().FactsSubmitted; got != 196 {
			t.Fatalf("FactsSubmitted=%d, want 196", got)
		}
		// Opaque non-provider fallback also permits unrotated truncated suffix at high=4096.
		opD := &opaqueReviewPort{inner: mD2.ReviewPort()}
		if err := probeZeroCursorRetention(ctx, opD, scopeD, 0, 4096, rawD0, nil, nil); err != nil {
			t.Fatalf("opaque fallback falsely blocked unrotated truncated 4096: %v", err)
		}
	})

	// Subtest 6: WAL-reloaded ring with minRetained=2 and high<=4096 still fails closed on provider path.
	t.Run("wal_reloaded_min_retained_2_below_capacity_blocks", func(t *testing.T) {
		dataDir := t.TempDir()
		fakeLS := newRealRingTestLS()
		mgr := openRealMgr(t, dataDir, fakeLS)
		sw, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "SwarmWAL", GoalPurpose: "WAL", CoordinatorConvID: "coord-wal"})
		if err != nil {
			t.Fatal(err)
		}
		mgr.Close()

		appendNoiseReviewEventsJSONL(t, dataDir, 2, 100, clk.Now())
		mgr2 := openRealMgr(t, dataDir, fakeLS)
		t.Cleanup(mgr2.Close)
		rec, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: t.TempDir(), Port: mgr2.ReviewPort(), Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-wal", AutoHandoff: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(rec.Stop)
		if _, err := rec.ReconcileViaScheduler(ctx, sw.SwarmID); !errors.Is(err, errReviewGapBlocked) || !errors.Is(err, errReviewCursorGap) {
			t.Fatalf("WAL-reloaded minRetained=2 (hw=100) must block, got %v", err)
		}
		if g, ok, _ := rec.BlockedReviewGap(ctx, sw.SwarmID); !ok || g.MinRetainedSeq != 2 || g.ObservedHighWaterSeq != 100 {
			t.Fatalf("unexpected WAL-reloaded blocked gap: ok=%t gap=%+v", ok, g)
		}
	})

	// Subtest 7: Non-provider wrapper fallback (empty & truncated high=4097), transient error controls,
	// owner fencing across unwrapped wrappers, and unwrap nil/cycle guards.
	t.Run("fallback_non_provider_and_transient_errors", func(t *testing.T) {
		// Unwrap nil, typed-nil, full wrapper chain, and cycle guards.
		var nilBP *boundedReviewPort
		var nilFP *fencedReviewPort
		var nilSP *shadowReadOnlyReviewPort
		var nilRP *resyncSnapshotReviewPort
		for _, p := range []evnectere.ReviewPort{nil, nilBP, nilFP, nilSP, nilRP} {
			if got, ok := unwrapReviewRetentionWindow(p); ok || got != nil {
				t.Fatalf("expected (nil,false) for %T, got (%v,%t)", p, got, ok)
			}
			_ = unwrapBaseReviewPort(p)
		}
		c1 := &cycleReviewPort{}
		c2 := &cycleReviewPort{next: c1}
		c1.next = c2
		if got, ok := unwrapReviewRetentionWindow(c1); ok || got != nil {
			t.Fatalf("expected cycle unwrap to return (nil,false), got (%v,%t)", got, ok)
		}
		if got := unwrapBaseReviewPort(c1); got != c1 {
			t.Fatalf("expected cycle unwrapBaseReviewPort to return original port")
		}

		// Real ring at minRetained=2, truncated suffix [3961..4088], global high=4097.
		dataDir := t.TempDir()
		fakeLS := newRealRingTestLS()
		mgr := openRealMgr(t, dataDir, fakeLS)
		sidA, vAName := setupRealSwarmWithTask(t, mgr, "SwarmA_op", "coord-aop", "t_aop", true)
		mgr.Close()
		appendNoiseReviewEventsJSONL(t, dataDir, 2, 3960, clk.Now())
		appendScopedReviewEventsJSONL(t, dataDir, sidA, 3961, 4096, clk.Now())
		mgr2 := openRealMgr(t, dataDir, fakeLS)
		t.Cleanup(mgr2.Close)
		if err := mgr2.MarkReviewerConfirmedLoss(sidA, "t_aop", vAName, "op_loss", nex.TransitionReasonConfirmedTerminalLoss); err != nil {
			t.Fatal(err)
		}
		scopeA := evnectere.ReviewScope{SwarmID: sidA, CallerPrincipal: defaultEventumReviewPrincipal}

		// Full prod wrapper stack unwraps cleanly to the real provider.
		stacked := &boundedReviewPort{
			inner: wrapFencedReviewPort(
				newShadowReadOnlyReviewPort(&resyncSnapshotReviewPort{inner: mgr2.ReviewPort()}, nil),
				func(context.Context) error { return nil },
			),
			swarmID:    sidA,
			maxSeq:     4088,
			enforceCap: true,
		}
		if prov, ok := unwrapReviewRetentionWindow(stacked); !ok || prov == nil {
			t.Fatal("expected full production wrapper chain to unwrap to reviewRetentionWindowProvider")
		}
		if base := unwrapBaseReviewPort(stacked); base != mgr2.ReviewPort() {
			if _, ok := base.(reviewRetentionWindowProvider); !ok {
				t.Fatalf("expected unwrapBaseReviewPort to reach provider, got %T", base)
			}
		}

		// Empty high=4097 through opaque wrapper (no Unwrap / no ReviewRetentionWindow) fails closed without SnapshotReviews.
		dirE := t.TempDir()
		lsE := newRealRingTestLS()
		mE := openRealMgr(t, dirE, lsE)
		sidE, _ := setupRealSwarmWithTask(t, mE, "SwarmE_op", "coord-eop", "t_eop", false)
		mE.Close()
		appendNoiseReviewEventsJSONL(t, dirE, 2, 4097, clk.Now())
		mE2 := openRealMgr(t, dirE, lsE)
		t.Cleanup(mE2.Close)
		injE := &gapInjectReviewPort{ReviewPort: mE2.ReviewPort(), opaque: true}
		opE := &opaqueReviewPort{inner: injE}
		recE, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: t.TempDir(), Port: opE, Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-ope", AutoHandoff: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(recE.Stop)
		if _, err := recE.ReconcileViaScheduler(ctx, sidE); !errors.Is(err, errReviewGapBlocked) || !errors.Is(err, errReviewCursorGap) {
			t.Fatalf("opaque empty hw=4097 must block, got %v", err)
		}
		if injE.snapshotCalls.Load() != 0 {
			t.Fatalf("opaque empty hw=4097 must not call SnapshotReviews, got %d", injE.snapshotCalls.Load())
		}
		if g, ok, _ := recE.BlockedReviewGap(ctx, sidE); !ok || g.MinRetainedSeq != 2 || g.ObservedHighWaterSeq != 4097 {
			t.Fatalf("unexpected opaque empty blocked gap: ok=%t gap=%+v", ok, g)
		}

		// Truncated high=4097 through opaque wrapper: transient SnapshotReviews error must NOT persist a gap.
		injT := &gapInjectReviewPort{ReviewPort: mgr2.ReviewPort(), opaque: true}
		transientErr := errors.New("transient snapshot io error")
		injT.mu.Lock()
		injT.snapshotFn = func(evnectere.ReviewScope) (evnectere.ReviewSnapshot, bool, error) {
			return evnectere.ReviewSnapshot{}, true, transientErr
		}
		injT.mu.Unlock()
		opT := &opaqueReviewPort{inner: injT}
		recT, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: t.TempDir(), Port: opT, Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{WriterID: "owner-opt", AutoHandoff: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(recT.Stop)
		if _, err := recT.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, transientErr) || errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("expected transient snapshot error without blocked gap, got %v", err)
		}
		if _, ok, _ := recT.BlockedReviewGap(ctx, sidA); ok {
			t.Fatal("transient SnapshotReviews error must not persist a false durable gap")
		}
		// Transient after=1 ObserveReviews error must NOT persist a gap.
		injT.mu.Lock()
		injT.snapshotFn = nil
		probeErr := errors.New("transient after=1 probe error")
		injT.observeFn = func(_ evnectere.ReviewScope, after evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, bool, error) {
			if after == "1" {
				return evnectere.ObserveReviewsResponse{}, true, probeErr
			}
			return evnectere.ObserveReviewsResponse{}, false, nil
		}
		injT.mu.Unlock()
		if _, err := recT.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, probeErr) || errors.Is(err, errReviewGapBlocked) {
			t.Fatalf("expected transient after=1 probe error without blocked gap, got %v", err)
		}
		if _, ok, _ := recT.BlockedReviewGap(ctx, sidA); ok {
			t.Fatal("transient after=1 probe error must not persist a false durable gap")
		}

		// Clear injected errors: opaque truncated hw=4097 reads snapshot watermark, discards slots, and blocks.
		injT.mu.Lock()
		injT.observeFn = nil
		injT.mu.Unlock()
		snapsBefore := injT.snapshotCalls.Load()
		if _, err := recT.ReconcileViaScheduler(ctx, sidA); !errors.Is(err, errReviewGapBlocked) || !errors.Is(err, errReviewCursorGap) {
			t.Fatalf("opaque truncated hw=4097 must block, got %v", err)
		}
		if injT.snapshotCalls.Load() != snapsBefore+1 || injT.lastSnapSlots.Load() == 0 {
			t.Fatalf("expected 1 authoritative snapshot read with slots discarded, snaps=%d->%d slots=%d",
				snapsBefore, injT.snapshotCalls.Load(), injT.lastSnapSlots.Load())
		}
		if obs, err := recT.store.ListObligations(ctx, sidA); err != nil || len(obs) != 0 {
			t.Fatalf("opaque fallback leaked snapshot slots into store: len=%d err=%v", len(obs), err)
		}
		if recT.MetricsSnapshot().FactsSubmitted != 0 || injT.repairCalls.Load() != 0 {
			t.Fatalf("opaque fallback submitted facts or repaired on block")
		}
		if g, ok, _ := recT.BlockedReviewGap(ctx, sidA); !ok || g.MinRetainedSeq != 2 || g.ObservedHighWaterSeq != 4097 {
			t.Fatalf("unexpected opaque truncated blocked gap: ok=%t gap=%+v", ok, g)
		}

		// Transient beforeProbe and owner fencing are respected without calling SnapshotReviews or persisting a gap.
		raw0, err := mgr2.ReviewPort().ObserveReviews(ctx, scopeA, "0")
		if err != nil {
			t.Fatal(err)
		}
		beforeErr := errors.New("transient beforeProbe")
		for _, tc := range []struct {
			name string
			port evnectere.ReviewPort
		}{
			{"provider", mgr2.ReviewPort()},
			{"opaque", opT},
		} {
			if err := probeZeroCursorRetention(ctx, tc.port, scopeA, 0, 4088, raw0, nil, func(context.Context) error {
				return beforeErr
			}); !errors.Is(err, beforeErr) || isReviewGapOrBoundaryError(err) {
				t.Fatalf("%s: expected transient beforeProbe error, got %v", tc.name, err)
			}
			fenced := wrapFencedReviewPort(tc.port, func(context.Context) error { return errReviewSchedulerFenced })
			sBefore := injT.snapshotCalls.Load()
			if err := probeZeroCursorRetention(ctx, fenced, scopeA, 0, 4088, raw0, nil, nil); !errors.Is(err, errReviewSchedulerFenced) {
				t.Fatalf("%s: expected errReviewSchedulerFenced, got %v", tc.name, err)
			}
			if injT.snapshotCalls.Load() != sBefore {
				t.Fatalf("%s: fenced caller triggered SnapshotReviews", tc.name)
			}
		}
		// boundedReviewPort wrapping fencedReviewPort wrapping opaqueReviewPort unwraps cleanly past boundedReviewPort.
		sBefore := injT.snapshotCalls.Load()
		bpOp := &boundedReviewPort{
			inner:      wrapFencedReviewPort(opT, func(context.Context) error { return nil }),
			swarmID:    sidA,
			maxSeq:     4088,
			enforceCap: true,
		}
		var opGE *reviewCursorGapError
		if _, err := bpOp.ObserveReviews(ctx, scopeA, "0"); !errors.As(err, &opGE) || opGE.MinRetainedSeq != 2 || opGE.HighWaterSeq != 4097 {
			t.Fatalf("bounded opaque truncated must return (2,4097), got %v", err)
		}
		if injT.snapshotCalls.Load() != sBefore+1 {
			t.Fatalf("expected 1 snapshot call through unwrapped opaque base, got %d->%d", sBefore, injT.snapshotCalls.Load())
		}
	})
}
