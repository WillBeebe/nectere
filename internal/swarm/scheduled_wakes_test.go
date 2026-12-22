package swarm

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type capturedWakeSink struct {
	mu    sync.Mutex
	wakes []wakeRequest
	ch    chan wakeRequest
}

func newCapturedWakeSink() *capturedWakeSink {
	return &capturedWakeSink{
		ch: make(chan wakeRequest, 64),
	}
}

func (s *capturedWakeSink) handle(r wakeRequest) bool {
	s.mu.Lock()
	s.wakes = append(s.wakes, r)
	s.mu.Unlock()
	select {
	case s.ch <- r:
	default:
	}
	return true
}

func (s *capturedWakeSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.wakes)
}

func (s *capturedWakeSink) snapshot() []wakeRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]wakeRequest, len(s.wakes))
	copy(out, s.wakes)
	return out
}

func (s *capturedWakeSink) waitOne(t *testing.T, timeout time.Duration) wakeRequest {
	t.Helper()
	select {
	case r := <-s.ch:
		return r
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for scheduled wake delivery (total=%d)", timeout, s.count())
		return wakeRequest{}
	}
}

func waitUntilCond(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}

func TestScheduledWakes_StructLayoutLifecycleAndNoDefaultAutoSeed(t *testing.T) {
	checkLayout := func(name string, rt reflect.Type) {
		t.Helper()
		seenScalar := false
		for i := range rt.NumField() {
			f := rt.Field(i)
			if !containsPointer(f.Type) {
				seenScalar = true
				continue
			}
			wantTrue(t, !seenScalar, "%s field %s (%s) contains pointer after scalar field", name, f.Name, f.Type)
		}
	}
	checkLayout("scheduledWakeManager", reflect.TypeOf(scheduledWakeManager{}))
	checkLayout("BanditStatusView", reflect.TypeOf(BanditStatusView{}))
	checkLayout("quotaResetAtEvent", reflect.TypeOf(quotaResetAtEvent{}))

	mgrRT := reflect.TypeOf(Manager{})
	swField, swOK := mgrRT.FieldByName("schedWakes")
	bmField, bmOK := mgrRT.FieldByName("banditModel")
	muField, muOK := mgrRT.FieldByName("mu")
	wantTrue(t, swOK && bmOK && muOK && swField.Offset < muField.Offset && bmField.Offset < muField.Offset,
		"Manager.schedWakes and Manager.banditModel must sit in pointer block before mu")

	// SetJevRunner must NEVER auto-create default scheduled wakes.
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	r := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
	defer func() { _ = r.Close() }()

	ctx := context.Background()
	// Pre-seed a bandit snapshot in the store before SetJevRunner to verify best-effort hydration.
	st := r.Store()
	wantTrue(t, st != nil, "expected test runner store")
	_, preMeta, err := st.RetrainBanditFromStore(ctx, time.Now().UTC(), "pre_seed")
	noErr(t, err, "pre-seed bandit snapshot")

	h.mgr.SetJevRunner(r)
	wantTrue(t, h.mgr.schedWakes.Load() != nil, "expected scheduledWakeManager started")
	wantTrue(t, h.mgr.banditModel.Load() != nil, "expected banditModel hydrated from latest snapshot")
	wantEq(t, h.mgr.banditModel.Load().SnapshotID, preMeta.SnapshotID, "hydrated bandit snapshot_id")

	wakes, err := h.mgr.ListScheduledWakes(ctx, "", false)
	noErr(t, err, "ListScheduledWakes")
	wantEq(t, len(wakes), 0, "SetJevRunner must NEVER auto-create default scheduled wakes")

	// Clearing JevRunner stops scheduledWakeManager and clears banditModel cleanly.
	h.mgr.SetJevRunner(nil)
	wantTrue(t, h.mgr.schedWakes.Load() == nil, "SetJevRunner(nil) must stop and clear schedWakes")
	wantTrue(t, h.mgr.banditModel.Load() == nil, "SetJevRunner(nil) must clear banditModel")
}

func TestScheduledWakes_OnceAtExactTimerAndDeleteCancel(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	r := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
	defer func() { _ = r.Close() }()
	h.mgr.SetJevRunner(r)

	sink := newCapturedWakeSink()
	h.mgr.waker.SetExternalWakeCallback(sink.handle)

	f := h.initSwarm("conv-coord-once", "OnceAt Wake", "Test exact once_at timer")

	// Schedule a second wake and delete it before it fires to verify timer cancellation.
	delFireAt := time.Now().UTC().Add(50 * time.Millisecond)
	toDel, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:  "once-deleted",
		SwarmID:     f.id,
		MemberName:  RoleCoordinator,
		TriggerKind: decisions.WakeTriggerOnceAt,
		TriggerExpr: delFireAt.Format(time.RFC3339Nano),
		ActionKind:  decisions.WakeActionWakeMember,
		Prompt:      "should never fire",
	})
	noErr(t, err, "ScheduleWake to delete")
	noErr(t, h.mgr.DeleteScheduledWake(ctx, toDel.ScheduleID), "DeleteScheduledWake")

	// Schedule exact once_at wake ~45ms from now.
	fireAt := time.Now().UTC().Add(45 * time.Millisecond)
	created, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:  "once-exact",
		SwarmID:     f.id,
		MemberName:  RoleCoordinator,
		TriggerKind: decisions.WakeTriggerOnceAt,
		TriggerExpr: fireAt.Format(time.RFC3339Nano),
		ActionKind:  decisions.WakeActionWakeMember,
		Prompt:      "check milestone",
	})
	noErr(t, err, "ScheduleWake once_at")

	got := sink.waitOne(t, 2*time.Second)
	wantEq(t, got.swarmID, f.id, "woken swarmID")
	wantEq(t, got.memberName, RoleCoordinator, "woken member")
	wantTrue(t, strings.Contains(got.actionPrompt, "check milestone"), "actionPrompt=%q", got.actionPrompt)

	waitUntilCond(t, time.Second, "once_at outcome recorded and auto-disabled", func() bool {
		w, err := r.Store().GetScheduledWake(ctx, created.ScheduleID)
		return err == nil && !w.Enabled && w.FireCount == 1 && w.LastStatus == "woke:@coordinator"
	})

	// Reloading after fire must NEVER double-fire.
	swm := h.mgr.schedWakes.Load()
	noErr(t, swm.Reload(ctx), "Reload after once_at")
	time.Sleep(80 * time.Millisecond)
	wantEq(t, sink.count(), 1, "once_at must fire exactly once (deleted wake must not fire)")
}

func TestScheduledWakes_CronNextFireAdvancement(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()

	var clockMu sync.Mutex
	curNow := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curNow
	}
	setNow := func(ts time.Time) {
		clockMu.Lock()
		curNow = ts
		clockMu.Unlock()
	}
	h.mgr.SetLineageClockForTests(getNow)

	r := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
	defer func() { _ = r.Close() }()
	h.mgr.SetJevRunner(r)

	sink := newCapturedWakeSink()
	h.mgr.waker.SetExternalWakeCallback(sink.handle)

	f := h.initSwarm("conv-coord-cron", "Cron Wake", "Test cron advancement")
	created, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:  "cron-5m",
		SwarmID:     f.id,
		TriggerKind: decisions.WakeTriggerCron,
		TriggerExpr: "*/5 * * * *",
		ActionKind:  decisions.WakeActionWakeMember,
		Prompt:      "periodic status check",
	})
	noErr(t, err, "ScheduleWake cron")

	firstDue := time.Date(2026, 12, 18, 12, 5, 0, 0, time.UTC)
	secondDue := time.Date(2026, 12, 18, 12, 10, 0, 0, time.UTC)
	thirdDue := time.Date(2026, 12, 18, 12, 15, 0, 0, time.UTC)
	wantEq(t, created.NextFireAtNs, firstDue.UnixNano(), "initial cron next_fire_at_ns")

	// Advance clock to firstDue and trigger reload -> fires once, advances to secondDue.
	setNow(firstDue)
	noErr(t, h.mgr.schedWakes.Load().Reload(ctx), "Reload at firstDue")
	_ = sink.waitOne(t, 2*time.Second)
	waitUntilCond(t, time.Second, "cron advanced to secondDue", func() bool {
		w, err := r.Store().GetScheduledWake(ctx, created.ScheduleID)
		return err == nil && w.Enabled && w.FireCount == 1 && w.NextFireAtNs == secondDue.UnixNano()
	})

	// Intermediate clock + reload must NOT double-fire.
	setNow(firstDue.Add(2 * time.Minute))
	noErr(t, h.mgr.schedWakes.Load().Reload(ctx), "Reload mid-interval")
	time.Sleep(50 * time.Millisecond)
	wantEq(t, sink.count(), 1, "no double-fire mid-interval")

	// Advance to secondDue -> fires second time, advances to thirdDue.
	setNow(secondDue)
	noErr(t, h.mgr.schedWakes.Load().Reload(ctx), "Reload at secondDue")
	_ = sink.waitOne(t, 2*time.Second)
	waitUntilCond(t, time.Second, "cron advanced to thirdDue", func() bool {
		w, err := r.Store().GetScheduledWake(ctx, created.ScheduleID)
		return err == nil && w.Enabled && w.FireCount == 2 && w.NextFireAtNs == thirdDue.UnixNano()
	})
}

func makeWakeTestModel(enum, label, bucketID string, pct float64, resetAt time.Time) lsclient.ModelInfo {
	rs := ""
	if !resetAt.IsZero() {
		rs = resetAt.UTC().Format(time.RFC3339Nano)
	}
	return lsclient.ModelInfo{
		ModelEnum:  enum,
		Label:      label,
		BucketID:   bucketID,
		QuotaKnown: true,
		QuotaPct:   pct,
		ResetTime:  rs,
	}
}

func TestScheduledWakes_OnQuotaResetTimerJumpWildcardAndDedup(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	r := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
	defer func() { _ = r.Close() }()
	h.mgr.SetJevRunner(r)

	sink := newCapturedWakeSink()
	h.mgr.waker.SetExternalWakeCallback(sink.handle)
	f := h.initSwarm("conv-coord-quota", "Quota Reset Wake", "Test exact resetAt + jump fallback")

	// Wildcard schedule watches ALL buckets.
	wild, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:  "quota-wild",
		SwarmID:     f.id,
		TriggerKind: decisions.WakeTriggerOnQuotaReset,
		BucketID:    "*",
		ActionKind:  decisions.WakeActionWakeMember,
		Prompt:      "quota refreshed",
	})
	noErr(t, err, "ScheduleWake wildcard on_quota_reset")

	// 1. Exact OnResetAt timer via BucketQuotaController.UpdateFromModels (short future duration with RFC3339Nano).
	now1 := time.Now().UTC()
	resetAtA := now1.Add(60 * time.Millisecond)
	models1 := []lsclient.ModelInfo{
		makeWakeTestModel("google/gemini-pro", "Gemini Pro", synthBucketProNext, 12.0, resetAtA),
		makeWakeTestModel("google/gemini-flash", "Gemini Flash", synthBucketFlashNext, 10.0, time.Time{}),
	}
	h.mgr.bucketCtrl.UpdateFromModels(models1)

	_ = sink.waitOne(t, 2*time.Second)
	waitUntilCond(t, time.Second, "exact resetAt fired once", func() bool {
		w, err := r.Store().GetScheduledWake(ctx, wild.ScheduleID)
		return err == nil && w.FireCount == 1
	})

	// Duplicate resetAt + immediate >=15% jump right after resetAt + Reload must NOT double-fire synthBucketProNext.
	now2 := time.Now().UTC()
	models2 := []lsclient.ModelInfo{
		makeWakeTestModel("google/gemini-pro", "Gemini Pro", synthBucketProNext, 100.0, now2.Add(5*time.Hour)),
		makeWakeTestModel("google/gemini-flash", "Gemini Flash", synthBucketFlashNext, 10.0, time.Time{}),
	}
	h.mgr.bucketCtrl.UpdateFromModels(models2)
	noErr(t, h.mgr.schedWakes.Load().Reload(ctx), "Reload after coalesced jump")
	time.Sleep(80 * time.Millisecond)
	wantEq(t, sink.count(), 1, "coalesced jump + reload after exact resetAt must not double-fire")

	// 2. Pure >=15% jump fallback on a second bucket (synthBucketFlashNext) with no prior resetAt.
	now3 := time.Now().UTC()
	models3 := []lsclient.ModelInfo{
		makeWakeTestModel("google/gemini-pro", "Gemini Pro", synthBucketProNext, 98.0, now2.Add(5*time.Hour)),
		makeWakeTestModel("google/gemini-flash", "Gemini Flash", synthBucketFlashNext, 95.0, time.Time{}),
	}
	h.mgr.bucketCtrl.UpdateFromModels(models3)

	_ = sink.waitOne(t, 2*time.Second)
	waitUntilCond(t, time.Second, "wildcard fired for second bucket jump", func() bool {
		w, err := r.Store().GetScheduledWake(ctx, wild.ScheduleID)
		return err == nil && w.FireCount == 2
	})

	// Replaying identical OnResetDetected summary must deduplicate cleanly.
	swm := h.mgr.schedWakes.Load()
	dupSummary := decisions.QuotaCycleSummary{
		BucketID:   synthBucketFlashNext,
		CycleEndNs: now3.Add(time.Hour).UnixNano(),
	}
	swm.OnResetDetected(synthBucketFlashNext, dupSummary)
	_ = sink.waitOne(t, 2*time.Second)
	swm.OnResetDetected(synthBucketFlashNext, dupSummary) // exact duplicate
	time.Sleep(60 * time.Millisecond)
	wantEq(t, sink.count(), 3, "duplicate OnResetDetected summary must deduplicate")
}

func TestScheduledWakes_OnQuotaResetRolloverPreservesNextCycleTimer(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	r := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
	defer func() { _ = r.Close() }()
	h.mgr.SetJevRunner(r)

	sink := newCapturedWakeSink()
	h.mgr.waker.SetExternalWakeCallback(sink.handle)
	f := h.initSwarm("conv-coord-rollover", "Quota Rollover Wake", "Ensure stale OnResetDetected does not cancel T2 timer")

	sched, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:  "quota-rollover",
		SwarmID:     f.id,
		TriggerKind: decisions.WakeTriggerOnQuotaReset,
		BucketID:    synthBucketProNext,
		ActionKind:  decisions.WakeActionWakeMember,
		Prompt:      "cycle rolled over",
	})
	noErr(t, err, "ScheduleWake rollover")

	// Poll 1: quota=12%, future resetAt T1 = now + 50ms. Exact timer fires at T1.
	t1 := time.Now().UTC().Add(50 * time.Millisecond)
	h.mgr.bucketCtrl.UpdateFromModels([]lsclient.ModelInfo{
		makeWakeTestModel("google/gemini-pro", "Gemini Pro", synthBucketProNext, 12.0, t1),
	})
	_ = sink.waitOne(t, 2*time.Second)
	waitUntilCond(t, time.Second, "T1 exact timer claimed once", func() bool {
		w, err := r.Store().GetScheduledWake(ctx, sched.ScheduleID)
		return err == nil && w.FireCount == 1
	})

	// Poll 2: quota jumps 12% -> 100% (>=15%, triggering async OnResetDetected for T1)
	// AND resetAt advances to a short future T2 = now + 110ms — with NO manual Reload()!
	// The stale OnResetDetected goroutine finishing ClaimDueWake(..., T1) MUST NOT
	// cancel the newly-armed T2 timer.
	t2 := time.Now().UTC().Add(110 * time.Millisecond)
	h.mgr.bucketCtrl.UpdateFromModels([]lsclient.ModelInfo{
		makeWakeTestModel("google/gemini-pro", "Gemini Pro", synthBucketProNext, 100.0, t2),
	})

	// T2 MUST fire automatically on its exact timer without Reload() or safety sweep.
	_ = sink.waitOne(t, 2*time.Second)
	waitUntilCond(t, time.Second, "T2 exact timer fired without Reload", func() bool {
		w, err := r.Store().GetScheduledWake(ctx, sched.ScheduleID)
		return err == nil && w.FireCount == 2 && w.LastFiredResetAtNs == t2.UnixNano()
	})
	wantEq(t, sink.count(), 2, "T1 and T2 must each fire exactly once")
}

func TestBucketQuotaController_ResetCallbacksInvokedOffLock(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t0 := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	curNow := t0
	ctrl := NewBucketQuotaController(4)
	ctrl.SetClockForTests(func() time.Time { return curNow })
	defer ctrl.CloseTelemetry()

	var (
		resetAtCalls  atomic.Int32
		detectedCalls atomic.Int32
		orderMu       sync.Mutex
		callOrder     []string
	)
	ctrl.SetQuotaResetCallbacks(
		func(bucketID string, resetAt time.Time) {
			resetAtCalls.Add(1)
			orderMu.Lock()
			callOrder = append(callOrder, "resetAt")
			orderMu.Unlock()
			// Re-entering telemetry methods inside callback proves t.mu is NOT held!
			_ = ctrl.KnownQuotaResetTimes(curNow)
			_ = ctrl.RollingBurnPctPerHr(bucketID, time.Hour, curNow)
		},
		func(bucketID string, summary decisions.QuotaCycleSummary) {
			detectedCalls.Add(1)
			orderMu.Lock()
			callOrder = append(callOrder, "detected")
			orderMu.Unlock()
			_ = ctrl.KnownQuotaResetTimes(curNow)
			_ = ctrl.LastQuotaPollAge(bucketID, curNow)
		},
	)

	r1 := t0.Add(2 * time.Hour)
	ctrl.UpdateFromModels([]lsclient.ModelInfo{
		makeWakeTestModel("anthropic/claude-opus", "Claude Opus", synthBucket3P, 10.0, r1),
	})
	wantEq(t, resetAtCalls.Load(), int32(1), "first future resetAt invokes callback once")
	wantEq(t, detectedCalls.Load(), int32(0), "no rollover yet")

	// Same resetAt does NOT re-invoke onResetAt.
	curNow = t0.Add(10 * time.Minute)
	ctrl.UpdateFromModels([]lsclient.ModelInfo{
		makeWakeTestModel("anthropic/claude-opus", "Claude Opus", synthBucket3P, 9.0, r1),
	})
	wantEq(t, resetAtCalls.Load(), int32(1), "unchanged resetAt must not re-fire")

	// Advance clock past r1 and deliver new anchor r1+20h -> invokes onResetDetected strictly BEFORE onResetAt off-lock.
	curNow = r1.Add(time.Minute)
	ctrl.UpdateFromModels([]lsclient.ModelInfo{
		makeWakeTestModel("anthropic/claude-opus", "Claude Opus", synthBucket3P, 95.0, r1.Add(20*time.Hour)),
	})
	wantEq(t, detectedCalls.Load(), int32(1), "confirmed rollover invokes onResetDetected")
	wantEq(t, resetAtCalls.Load(), int32(2), "changed future resetAt invokes onResetAt")
	orderMu.Lock()
	gotOrder := append([]string(nil), callOrder...)
	orderMu.Unlock()
	wantEq(t, strings.Join(gotOrder, ","), "resetAt,detected,resetAt", "callback order must invoke onResetDetected before onResetAt")
}

func TestScheduledWakes_TerminalAndMissingSwarmAutoDisable(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	r := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
	defer func() { _ = r.Close() }()
	h.mgr.SetJevRunner(r)

	sink := newCapturedWakeSink()
	h.mgr.waker.SetExternalWakeCallback(sink.handle)

	f := h.initSwarm("conv-coord-term", "Terminal Swarm", "Auto-disable on completed swarm")
	wTerm, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:  "term-wake",
		SwarmID:     f.id,
		TriggerKind: decisions.WakeTriggerOnQuotaReset,
		ActionKind:  decisions.WakeActionWakeMember,
	})
	noErr(t, err, "ScheduleWake terminal")

	// Complete the swarm before firing.
	f.finish(SwarmStatusCompleted, true)

	status, err := h.mgr.FireScheduledWakeNow(ctx, wTerm.ScheduleID)
	noErr(t, err, "FireScheduledWakeNow terminal")
	wantEq(t, status, "disabled:swarm_completed", "terminal swarm status")
	wantEq(t, sink.count(), 0, "terminal swarm must not be woken")

	reloaded, err := r.Store().GetScheduledWake(ctx, wTerm.ScheduleID)
	noErr(t, err, "GetScheduledWake terminal")
	wantTrue(t, !reloaded.Enabled, "terminal swarm wake must be auto-disabled")

	// Missing swarm auto-disables cleanly as well.
	wMissing, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:  "missing-swarm-wake",
		SwarmID:     "swm-does-not-exist",
		TriggerKind: decisions.WakeTriggerOnQuotaReset,
		ActionKind:  decisions.WakeActionWakeMember,
	})
	noErr(t, err, "ScheduleWake missing swarm")

	statusMissing, err := h.mgr.FireScheduledWakeNow(ctx, wMissing.ScheduleID)
	noErr(t, err, "FireScheduledWakeNow missing swarm")
	wantEq(t, statusMissing, "disabled:swarm_missing", "missing swarm status")
	reloadedMissing, err := r.Store().GetScheduledWake(ctx, wMissing.ScheduleID)
	noErr(t, err, "GetScheduledWake missing")
	wantTrue(t, !reloadedMissing.Enabled, "missing swarm wake must be auto-disabled")
}

func TestScheduledWakes_EvaluateAndRetrainZeroWakeAndBanditAPIs(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	r := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
	defer func() { _ = r.Close() }()
	h.mgr.SetJevRunner(r)

	sink := newCapturedWakeSink()
	h.mgr.waker.SetExternalWakeCallback(sink.handle)
	f := h.initSwarm("conv-coord-eval", "Eval Retrain", "Zero-token evaluate_and_retrain")

	st := r.Store()
	now := time.Now().UTC()
	_, err := st.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:            "exp-bandit-live",
		FlagKey:       "bandit.live",
		Layer:         "default",
		LayerMode:     decisions.LayerModeOrthogonal,
		TreatmentPct:  50,
		State:         decisions.ExperimentStateRunning,
		PrimaryMetric: "cost_usd",
	})
	noErr(t, err, "UpsertExperiment")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache")

	// Seed clear treatment win in trivial/worker context.
	for i := range 12 {
		noErr(t, st.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
			TrialID:         fmt.Sprintf("live-c-%d", i),
			ExperimentID:    "exp-bandit-live",
			Arm:             decisions.ArmControl,
			SwarmID:         f.id,
			TaskName:        fmt.Sprintf("tc-%d", i),
			Role:            RoleWorker,
			CostTier:        CostTierTrivial,
			QuotaPctAtClaim: 80,
			PeakCtxTokens:   8000,
			Accepted:        false,
			WTUConsumedEst:  900_000,
			DurationMs:      90_000,
			ErrorCount:      1,
			CreatedAtNs:     now.Add(time.Duration(i) * time.Second).UnixNano(),
		}), "record ctrl trial")
		noErr(t, st.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
			TrialID:         fmt.Sprintf("live-t-%d", i),
			ExperimentID:    "exp-bandit-live",
			Arm:             decisions.ArmTreatment,
			SwarmID:         f.id,
			TaskName:        fmt.Sprintf("tt-%d", i),
			Role:            RoleWorker,
			CostTier:        CostTierTrivial,
			QuotaPctAtClaim: 80,
			PeakCtxTokens:   8000,
			Accepted:        true,
			WTUConsumedEst:  40_000,
			DurationMs:      4_000,
			CreatedAtNs:     now.Add(time.Duration(i)*time.Second + time.Millisecond).UnixNano(),
		}), "record treat trial")
	}

	w, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:  "eval-retrain-only",
		SwarmID:     f.id,
		TriggerKind: decisions.WakeTriggerOnQuotaReset,
		ActionKind:  decisions.WakeActionEvaluateAndRetrain,
		ApplyEval:   false,
	})
	noErr(t, err, "ScheduleWake evaluate_and_retrain")

	status, err := h.mgr.FireScheduledWakeNow(ctx, w.ScheduleID)
	noErr(t, err, "FireScheduledWakeNow evaluate_and_retrain")
	wantTrue(t, strings.Contains(status, "bandit_snap=1") && strings.Contains(status, "trials=24"), "status=%q", status)
	wantEq(t, sink.count(), 0, "evaluate_and_retrain must wake zero LLM members")

	// Verify in-memory bandit swapped and BanditStatus reflects snapshot.
	view, err := h.mgr.BanditStatus(ctx)
	noErr(t, err, "BanditStatus")
	wantTrue(t, view.Loaded && view.Model != nil && view.Snapshot != nil && len(view.Snapshots) == 1, "view=%+v", view)
	wantEq(t, view.Snapshot.TotalTrials, 24, "snapshot total_trials")

	// SelectBanditArm uses learned weights while respecting outer experiment state.
	bctx := decisions.BinBanditContext(CostTierTrivial, RoleWorker, 80, 4, 8000)
	dec := h.mgr.SelectBanditArm("exp-bandit-live", bctx)
	wantEq(t, dec.Arm, decisions.ArmTreatment, "bandit should select treatment for winning context")
	wantEq(t, dec.Reason, decisions.BanditAlgorithmLinUCB, "bandit reason")

	// Killing the experiment in registry immediately blocks bandit via outer guardrail after cache refresh.
	_, err = st.SetExperimentState(ctx, "exp-bandit-live", decisions.ExperimentStateKilled)
	noErr(t, err, "kill experiment")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache after kill")
	decKilled := h.mgr.SelectBanditArm("exp-bandit-live", bctx)
	wantEq(t, decKilled.Arm, decisions.ArmControl, "killed experiment must fail closed to control")
	wantEq(t, decKilled.Reason, "guardrail_blocked", "killed reason")

	// Manual RetrainBandit creates snapshot #2.
	view2, err := h.mgr.RetrainBandit(ctx, "manual_cli")
	noErr(t, err, "RetrainBandit")
	wantTrue(t, view2.Loaded && view2.Snapshot != nil && view2.Snapshot.SnapshotID == 2 && len(view2.Snapshots) == 2, "view2=%+v", view2)

	// Missing schedule returns ErrScheduledWakeNotFound.
	if _, err := h.mgr.FireScheduledWakeNow(ctx, "unknown-id"); !errors.Is(err, decisions.ErrScheduledWakeNotFound) {
		t.Fatalf("FireScheduledWakeNow(unknown) err=%v, want ErrScheduledWakeNotFound", err)
	}
}

func TestScheduledWakes_EvaluateRetrainAndWakeConditionalTriggers(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	r := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
	defer func() { _ = r.Close() }()
	h.mgr.SetJevRunner(r)

	sink := newCapturedWakeSink()
	h.mgr.waker.SetExternalWakeCallback(sink.handle)
	f := h.initSwarm("conv-coord-cond", "Conditional Wake", "Test evaluate_retrain_and_wake")
	st := r.Store()
	now := time.Now().UTC()

	// Create a running experiment with 0 trials -> evaluates to "hold".
	_, err := st.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:            "exp-cond",
		FlagKey:       "cond.flag",
		Layer:         "default",
		LayerMode:     decisions.LayerModeOrthogonal,
		TreatmentPct:  50,
		State:         decisions.ExperimentStateRunning,
		PrimaryMetric: "cost_usd",
		Config: decisions.ExperimentConfig{
			MinTrialsPerArm: 10,
			CooldownSec:     1,
		},
	})
	noErr(t, err, "UpsertExperiment cond")

	// 1. All hold, 0 Fari candidates, AlwaysWake=false -> retrains bandit, SKIPS wake.
	wCond, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:        "cond-wake",
		SwarmID:           f.id,
		TriggerKind:       decisions.WakeTriggerOnQuotaReset,
		ActionKind:        decisions.WakeActionEvaluateRetrainAndWake,
		AlwaysWake:        false,
		ApplyEval:         true,
		MinFariCandidates: 3,
	})
	noErr(t, err, "ScheduleWake cond")

	st1, err := h.mgr.FireScheduledWakeNow(ctx, wCond.ScheduleID)
	noErr(t, err, "fire cond #1 (no trigger)")
	wantTrue(t, strings.Contains(st1, "wake=skipped(no_trigger)"), "st1=%q", st1)
	wantEq(t, sink.count(), 0, "must not wake when hold and below min Fari candidates")
	wantTrue(t, h.mgr.banditModel.Load() != nil, "bandit still retrained even when wake skipped")

	// 2. Record 2 Fari candidates >= 60 (still < 3) + 1 low-score candidate (score=50) -> still skips wake!
	for i := range 2 {
		noErr(t, st.RecordFariCandidate(ctx, decisions.FariCandidate{
			SwarmID:     f.id,
			TaskName:    fmt.Sprintf("tf-%d", i),
			FilePath:    fmt.Sprintf("internal/foo/f%d.go", i),
			FuncName:    fmt.Sprintf("decide%d", i),
			Score:       75,
			CreatedAtNs: now.UnixNano(),
		}), "record fari candidate >=60")
	}
	noErr(t, st.RecordFariCandidate(ctx, decisions.FariCandidate{
		SwarmID:     f.id,
		TaskName:    "tf-low",
		FilePath:    "internal/foo/low.go",
		FuncName:    "decideLow",
		Score:       50, // below 60 threshold
		CreatedAtNs: now.UnixNano(),
	}), "record low-score fari candidate")

	st2, err := h.mgr.FireScheduledWakeNow(ctx, wCond.ScheduleID)
	noErr(t, err, "fire cond #2 (2 candidates < 3)")
	wantTrue(t, strings.Contains(st2, "fari_candidates=2") && strings.Contains(st2, "wake=skipped(no_trigger)"), "st2=%q", st2)
	wantEq(t, sink.count(), 0, "2 qualifying candidates < MinFariCandidates(3) must not wake")

	// 3. Add 3rd qualifying Fari candidate (score=65) -> triggers conditional wake!
	noErr(t, st.RecordFariCandidate(ctx, decisions.FariCandidate{
		SwarmID:     f.id,
		TaskName:    "tf-2",
		FilePath:    "internal/foo/f2.go",
		FuncName:    "decide2",
		Score:       65,
		CreatedAtNs: now.UnixNano(),
	}), "record 3rd fari candidate")

	st3, err := h.mgr.FireScheduledWakeNow(ctx, wCond.ScheduleID)
	noErr(t, err, "fire cond #3 (3 Fari candidates)")
	wantTrue(t, strings.Contains(st3, "fari_candidates=3") && strings.Contains(st3, "woke:@coordinator"), "st3=%q", st3)
	wk3 := sink.waitOne(t, time.Second)
	wantTrue(t, strings.Contains(wk3.actionPrompt, "fari_candidates=3"), "wk3 prompt=%q", wk3.actionPrompt)

	// 4. Non-hold experiment action (hard-guardrail kill) triggers wake AND ApplyEval=true applies it!
	wNonHold, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:        "cond-nonhold",
		SwarmID:           f.id,
		TriggerKind:       decisions.WakeTriggerOnQuotaReset,
		ActionKind:        decisions.WakeActionEvaluateRetrainAndWake,
		AlwaysWake:        false,
		ApplyEval:         true,
		MinFariCandidates: 99, // disable Fari trigger so ONLY non-hold can wake
	})
	noErr(t, err, "ScheduleWake cond-nonhold")

	// Seed hard guardrail breach: control 100% accept, treatment 0% accept + 100% error (10 per arm).
	for i := range 10 {
		noErr(t, st.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
			TrialID:      fmt.Sprintf("nh-c-%d", i),
			ExperimentID: "exp-cond",
			Arm:          decisions.ArmControl,
			SwarmID:      f.id,
			TaskName:     fmt.Sprintf("nhc-%d", i),
			Accepted:     true,
			Gen1Accepted: true,
			CostUSD:      0.10,
			CostValid:    true,
			CreatedAtNs:  now.Add(time.Duration(i) * time.Second).UnixNano(),
		}), "record nonhold ctrl")
		noErr(t, st.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
			TrialID:      fmt.Sprintf("nh-t-%d", i),
			ExperimentID: "exp-cond",
			Arm:          decisions.ArmTreatment,
			SwarmID:      f.id,
			TaskName:     fmt.Sprintf("nht-%d", i),
			Accepted:     false,
			ErrorCount:   1,
			CostUSD:      0.10,
			CostValid:    true,
			CreatedAtNs:  now.Add(time.Duration(i)*time.Second + time.Millisecond).UnixNano(),
		}), "record nonhold treat")
	}

	st4, err := h.mgr.FireScheduledWakeNow(ctx, wNonHold.ScheduleID)
	noErr(t, err, "fire cond #4 (non-hold kill)")
	wantTrue(t, strings.Contains(st4, "non_hold=1") && strings.Contains(st4, "applied=1") && strings.Contains(st4, "woke:@coordinator"), "st4=%q", st4)
	_ = sink.waitOne(t, time.Second)

	// Verify ApplyEval transitioned exp-cond to killed AND refreshed cache so SelectBanditArm blocks it!
	expAfter, err := st.GetExperiment(ctx, "exp-cond")
	noErr(t, err, "GetExperiment after apply")
	wantEq(t, expAfter.State, decisions.ExperimentStateKilled, "ApplyEval must kill breached experiment")
	decAfter := h.mgr.SelectBanditArm("exp-cond", decisions.BinBanditContext(CostTierStandard, RoleWorker, 50, 4, 8000))
	wantEq(t, decAfter.Reason, "guardrail_blocked", "SelectBanditArm must immediately reflect applied kill")

	// 5. AlwaysWake=true wakes even with 0 non-hold and high MinFariCandidates.
	wAlways, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:        "cond-always",
		SwarmID:           f.id,
		TriggerKind:       decisions.WakeTriggerOnQuotaReset,
		ActionKind:        decisions.WakeActionEvaluateRetrainAndWake,
		AlwaysWake:        true,
		MinFariCandidates: 99,
	})
	noErr(t, err, "ScheduleWake always")
	st5, err := h.mgr.FireScheduledWakeNow(ctx, wAlways.ScheduleID)
	noErr(t, err, "fire always wake")
	wantTrue(t, strings.Contains(st5, "woke:@coordinator"), "st5=%q", st5)
	_ = sink.waitOne(t, time.Second)
}

func TestScheduledWakes_ReconciledAndImportedNeverWakeOrRetrain(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	r := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
	defer func() { _ = r.Close() }()
	h.mgr.SetJevRunner(r)

	sink := newCapturedWakeSink()
	h.mgr.waker.SetExternalWakeCallback(sink.handle)
	f := h.initSwarm("conv-coord-reconcile", "Idle Reconcile", "Verify reconciled closes never wake or retrain")

	_, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:  "reconcile-wake-member",
		SwarmID:     f.id,
		TriggerKind: decisions.WakeTriggerOnQuotaReset,
		BucketID:    "*",
		ActionKind:  decisions.WakeActionWakeMember,
		Prompt:      "should not fire on reconcile",
	})
	noErr(t, err, "ScheduleWake member")
	_, err = h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:  "reconcile-eval-retrain",
		SwarmID:     f.id,
		TriggerKind: decisions.WakeTriggerOnQuotaReset,
		BucketID:    "*",
		ActionKind:  decisions.WakeActionEvaluateAndRetrain,
	})
	noErr(t, err, "ScheduleWake retrain")

	// 1. Direct OnResetDetected with reconciled/imported/backfill evidence must be ignored.
	swm := h.mgr.schedWakes.Load()
	now := time.Date(2026, 12, 22, 20, 10, 0, 0, time.UTC)
	for _, src := range []string{"reconcile", "import", "imported", "backfill"} {
		swm.OnResetDetected(synthBucketProNext, decisions.QuotaCycleSummary{
			BucketID:       synthBucketProNext,
			EvidenceSource: src,
			CycleEndNs:     now.UnixNano(),
			PrevResetAtNs:  now.Add(-10 * time.Minute).UnixNano(),
		})
	}
	time.Sleep(60 * time.Millisecond)
	wantEq(t, sink.count(), 0, "reconciled/imported OnResetDetected must fire zero wakes")
	snaps, err := r.Store().ListBanditSnapshots(ctx, 10)
	noErr(t, err, "ListBanditSnapshots")
	wantEq(t, len(snaps), 0, "reconciled/imported OnResetDetected must trigger zero retrains")

	// 2. Bounded idle reconciliation closes an overdue anchor via RecordQuotaCycleSummaryIdempotent
	// with EvidenceSource="reconcile", zero wakes, zero retrains, and honors cooldown.
	t0 := time.Date(2026, 12, 22, 19, 50, 0, 0, time.UTC)
	resetAt := time.Date(2026, 12, 22, 20, 0, 0, 0, time.UTC)
	nextReset := resetAt.Add(20 * time.Hour)
	var clockMu sync.Mutex
	curNow := t0
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curNow
	}
	setNow := func(ts time.Time) {
		clockMu.Lock()
		curNow = ts
		clockMu.Unlock()
	}
	h.mgr.bucketCtrl.SetClockForTests(getNow)

	// Observe pre-reset reliable anchor at 88.98%.
	h.mgr.bucketCtrl.UpdateFromModels([]lsclient.ModelInfo{
		makeWakeTestModel("google/gemini-pro", "Gemini Pro", synthBucketProNext, 88.98, resetAt),
	})
	noErr(t, h.mgr.bucketCtrl.FlushTelemetry(ctx), "flush pre-reset cursor")

	// Advance past resetAt and run bounded idle reconciliation with metadata probe.
	setNow(resetAt.Add(10 * time.Minute))
	var probeCalls atomic.Int32
	probe := func(context.Context) ([]lsclient.ModelInfo, error) {
		probeCalls.Add(1)
		return []lsclient.ModelInfo{
			makeWakeTestModel("google/gemini-pro", "Gemini Pro", synthBucketProNext, 100.0, nextReset),
		}, nil
	}
	res1, err := h.mgr.bucketCtrl.ReconcileIdleQuotaCycles(ctx, getNow(), 5*time.Minute, probe)
	noErr(t, err, "ReconcileIdleQuotaCycles #1")
	wantTrue(t, res1.Probed && !res1.SkippedCooldown, "res1=%+v", res1)
	wantEq(t, len(res1.ClosedBuckets), 1, "closed 1 overdue bucket")
	wantEq(t, res1.ClosedBuckets[0], synthBucketProNext, "closed pro-next")
	wantEq(t, probeCalls.Load(), int32(1), "single metadata probe")

	// Verify persisted cycle has EvidenceSource="reconcile" and ExpiredUnusedPct=88.98.
	cycles, err := r.Store().ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucketProNext})
	noErr(t, err, "ListQuotaCycleSummaries reconciled")
	wantEq(t, len(cycles), 1, "1 reconciled cycle persisted")
	wantEq(t, cycles[0].EvidenceSource, "reconcile", "reconciled evidence_source")
	wantTrue(t, math.Abs(cycles[0].ExpiredUnusedPct-88.98) < 1e-6, "reconciled expired_unused=%v", cycles[0].ExpiredUnusedPct)

	// Second reconciliation call when no overdue buckets remain must skip probing.
	res2, err := h.mgr.bucketCtrl.ReconcileIdleQuotaCycles(ctx, getNow(), 5*time.Minute, probe)
	noErr(t, err, "ReconcileIdleQuotaCycles #2")
	wantTrue(t, !res2.Probed && len(res2.PendingBuckets) == 0, "res2=%+v", res2)
	wantEq(t, probeCalls.Load(), int32(1), "no extra probe when nothing overdue")

	// Verify cooldown bounding when a bucket remains overdue (probe returns still-expired sample).
	setNow(nextReset.Add(5 * time.Minute))
	pendingProbe := func(context.Context) ([]lsclient.ModelInfo, error) {
		probeCalls.Add(1)
		return []lsclient.ModelInfo{
			makeWakeTestModel("google/gemini-pro", "Gemini Pro", synthBucketProNext, 91.0, nextReset),
		}, nil
	}
	res3, err := h.mgr.bucketCtrl.ReconcileIdleQuotaCycles(ctx, getNow(), 5*time.Minute, pendingProbe)
	noErr(t, err, "ReconcileIdleQuotaCycles #3")
	wantTrue(t, res3.Probed, "res3 probed")
	res4, err := h.mgr.bucketCtrl.ReconcileIdleQuotaCycles(ctx, getNow().Add(time.Minute), 5*time.Minute, pendingProbe)
	noErr(t, err, "ReconcileIdleQuotaCycles #4 cooldown")
	wantTrue(t, !res4.Probed && res4.SkippedCooldown, "cooldown must bound idle probes: %+v", res4)
	wantEq(t, probeCalls.Load(), int32(2), "cooldown prevented third probe")

	// Zero wakes and zero retrains across the entire idle reconciliation sequence.
	time.Sleep(60 * time.Millisecond)
	wantEq(t, sink.count(), 0, "idle reconciliation must never fire wakes")
	snapsAfter, err := r.Store().ListBanditSnapshots(ctx, 10)
	noErr(t, err, "ListBanditSnapshots after reconcile")
	wantEq(t, len(snapsAfter), 0, "idle reconciliation must never trigger bandit retrains")
}
