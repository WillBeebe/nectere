package swarm

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/telemetry"
)

type wakeTelemetryFakeLS struct {
	*fakeSwarmLS
	tmu          sync.Mutex
	stepCounts   map[string]uint32
	trajCalls    atomic.Int64
	freshCalls   atomic.Int64
	trajErr      error
	customSendFn func(ctx context.Context, p lsclient.SendMessageParams) error
}

func newWakeTelemetryFakeLS() *wakeTelemetryFakeLS {
	return &wakeTelemetryFakeLS{
		fakeSwarmLS: newFakeSwarmLS(),
		stepCounts:  make(map[string]uint32),
	}
}

func (f *wakeTelemetryFakeLS) setStepCount(convID string, steps uint32) {
	f.tmu.Lock()
	f.stepCounts[convID] = steps
	f.tmu.Unlock()
}

func (f *wakeTelemetryFakeLS) setTrajErr(err error) {
	f.tmu.Lock()
	f.trajErr = err
	f.tmu.Unlock()
}

func (f *wakeTelemetryFakeLS) setCustomSend(fn func(ctx context.Context, p lsclient.SendMessageParams) error) {
	f.tmu.Lock()
	f.customSendFn = fn
	f.tmu.Unlock()
}

func (f *wakeTelemetryFakeLS) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	f.tmu.Lock()
	fn := f.customSendFn
	f.tmu.Unlock()
	if fn != nil {
		return fn(ctx, p)
	}
	return f.fakeSwarmLS.SendUserCascadeMessage(ctx, p)
}

func (f *wakeTelemetryFakeLS) snapshotTrajectories() (map[string]lsclient.TrajectorySummary, error) {
	f.tmu.Lock()
	err := f.trajErr
	steps := make(map[string]uint32, len(f.stepCounts))
	for k, v := range f.stepCounts {
		steps[k] = v
	}
	f.tmu.Unlock()
	if err != nil {
		return nil, err
	}
	out, err := f.fakeSwarmLS.GetAllCascadeTrajectories(context.Background())
	if err != nil {
		return nil, err
	}
	for cid, sum := range out {
		if sc, ok := steps[cid]; ok {
			sum.StepCount = sc
			out[cid] = sum
		}
	}
	return out, nil
}

func (f *wakeTelemetryFakeLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.trajCalls.Add(1)
	return f.snapshotTrajectories()
}

func (f *wakeTelemetryFakeLS) GetAllCascadeTrajectoriesFresh(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.freshCalls.Add(1)
	return f.snapshotTrajectories()
}

func waitForWakeCondition(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", msg)
}

func TestWakeTelemetry_BurstCoalescingAndCancelStale(t *testing.T) {
	ls := newWakeTelemetryFakeLS()
	ls.setStatus("conv-w1", "CASCADE_RUN_STATUS_IDLE")

	tm := telemetry.New()
	var woken atomic.Int64
	wr := newWakeRouter(ls, 40*time.Millisecond, func(swarmID, memberName string, seq uint64, reason string) {
		woken.Add(1)
	})
	defer wr.Stop()
	wr.SetWakeMetrics(tm.Wake)

	// Burst of 4 events for the same target collapses into 1 flush (3 coalesced).
	for seq := uint64(1); seq <= 4; seq++ {
		wr.ScheduleEvent(wakeRequest{
			swarmID:    "swm-1",
			memberName: "w1",
			convID:     "conv-w1",
			seq:        seq,
			reason:     fmt.Sprintf("msg_%d", seq),
		})
	}

	waitForWakeCondition(t, 2*time.Second, func() bool {
		return woken.Load() == 1
	}, "coalesced burst delivery")

	snap := tm.Wake.Snapshot()
	if snap.CoalescedTotal != 3 {
		t.Fatalf("CoalescedTotal = %d, want 3", snap.CoalescedTotal)
	}
	if snap.DispatchOutcomes["ok"] != 1 {
		t.Fatalf("DispatchOutcomes[ok] = %d, want 1", snap.DispatchOutcomes["ok"])
	}

	// CancelStale drops pending wake without calling SendUserCascadeMessage.
	wr.SetDebounce(2 * time.Second)
	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "w1",
		convID:     "conv-w1",
		seq:        10,
		reason:     "stale_check",
	})
	wr.CancelStale("swm-1", "w1", 10)

	snap = tm.Wake.Snapshot()
	if snap.DispatchOutcomes["canceled_stale"] != 1 {
		t.Fatalf("DispatchOutcomes[canceled_stale] = %d, want 1", snap.DispatchOutcomes["canceled_stale"])
	}
	if got := len(ls.sentFor("conv-w1")); got != 1 {
		t.Fatalf("sent count = %d, want 1", got)
	}
}

func TestWakeTelemetry_RunningRetriesDeferralsAndSkips(t *testing.T) {
	ls := newWakeTelemetryFakeLS()
	ls.setStatus("conv-skip", "CASCADE_RUN_STATUS_RUNNING")
	ls.setStatus("conv-dead", "CASCADE_RUN_STATUS_IDLE")
	ls.setKilled("conv-dead", true)
	ls.setStatus("conv-retry", "CASCADE_RUN_STATUS_RUNNING")
	ls.setStatus("conv-exhaust", "CASCADE_RUN_STATUS_RUNNING")

	tm := telemetry.New()
	var woken atomic.Int64
	wr := newWakeRouter(ls, 10*time.Millisecond, func(string, string, uint64, string) {
		woken.Add(1)
	})
	defer wr.Stop()
	wr.SetWakeMetrics(tm.Wake)
	wr.SetRetryBackoffs([]time.Duration{10 * time.Millisecond, 10 * time.Millisecond, 10 * time.Millisecond})

	// 1. Non-commitment RUNNING wake -> skipped_running.
	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "skip",
		convID:     "conv-skip",
		seq:        1,
		reason:     "chat_ping",
	})
	// 2. Killed member -> skipped_killed.
	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "dead",
		convID:     "conv-dead",
		seq:        2,
		reason:     "chat_ping",
	})
	waitForWakeCondition(t, 2*time.Second, func() bool {
		s := tm.Wake.Snapshot()
		return s.DispatchOutcomes["skipped_running"] == 1 && s.DispatchOutcomes["skipped_killed"] == 1
	}, "skipped_running and skipped_killed outcomes")

	// 3. Commitment wake deferred while RUNNING for 2 flushes, then delivered on IDLE.
	var deferrals atomic.Int64
	wr.SetCallbacks(func(string, string, uint64, string) {
		if n := deferrals.Add(1); n >= 2 {
			ls.setStatus("conv-retry", "CASCADE_RUN_STATUS_IDLE")
		}
	}, nil, nil)
	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "retry",
		convID:     "conv-retry",
		seq:        3,
		reason:     "task_leased",
		commitment: true,
		urgent:     true,
	})
	waitForWakeCondition(t, 2*time.Second, func() bool {
		return woken.Load() == 1
	}, "commitment retry delivery after RUNNING")

	snap := tm.Wake.Snapshot()
	if snap.DeferralsTotal != 2 || snap.DeferralReasons["running"] != 2 {
		t.Fatalf("unexpected deferrals after retry: total=%d reasons=%+v", snap.DeferralsTotal, snap.DeferralReasons)
	}
	if snap.RetriesTotal != 2 || snap.RetryReasons["running"] != 2 {
		t.Fatalf("unexpected retries: total=%d reasons=%+v", snap.RetriesTotal, snap.RetryReasons)
	}
	if snap.DispatchOutcomes["deferred_retry"] != 2 || snap.DispatchOutcomes["ok"] != 1 {
		t.Fatalf("unexpected dispatch outcomes: %+v", snap.DispatchOutcomes)
	}

	// 4. Exhaust retries -> deferred_exhausted.
	wr.SetCallbacks(nil, nil, nil)
	wr.SetRetryBackoffs([]time.Duration{10 * time.Millisecond})
	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "exhaust",
		convID:     "conv-exhaust",
		seq:        4,
		reason:     "task_leased",
		commitment: true,
		urgent:     true,
	})
	waitForWakeCondition(t, 2*time.Second, func() bool {
		return tm.Wake.Snapshot().DispatchOutcomes["deferred_exhausted"] == 1
	}, "deferred_exhausted outcome")

	snap = tm.Wake.Snapshot()
	if snap.DeferralsTotal != 4 || snap.RetriesTotal != 3 {
		t.Fatalf("unexpected totals after exhaustion: deferrals=%d retries=%d", snap.DeferralsTotal, snap.RetriesTotal)
	}
}

func TestWakeTelemetry_RequeueRetryMergeCoalesces(t *testing.T) {
	ls := newWakeTelemetryFakeLS()
	tm := telemetry.New()
	wr := newWakeRouter(ls, 20*time.Millisecond, nil)
	defer wr.Stop()
	wr.SetWakeMetrics(tm.Wake)

	wr.mu.Lock()
	wr.pending["swm-1:w1"] = &wakeTarget{
		swarmID:    "swm-1",
		memberName: "w1",
		convID:     "conv-w1",
		latestSeq:  5,
	}
	wr.mu.Unlock()

	wr.requeueRetry("swm-1:w1", &wakeTarget{
		swarmID:    "swm-1",
		memberName: "w1",
		convID:     "conv-w1",
		latestSeq:  6,
		retryCount: 1,
	}, time.Hour)

	if got := tm.Wake.Snapshot().CoalescedTotal; got != 1 {
		t.Fatalf("CoalescedTotal = %d, want 1", got)
	}
}

func TestWakeTelemetry_RateLimitAndSendError(t *testing.T) {
	err429 := makeReal429Error(t)
	ls := newWakeTelemetryFakeLS()
	ls.setStatus("conv-rl", "CASCADE_RUN_STATUS_IDLE")
	ls.setStatus("conv-err", "CASCADE_RUN_STATUS_IDLE")
	ls.setCustomSend(func(_ context.Context, p lsclient.SendMessageParams) error {
		if p.CascadeID == "conv-rl" {
			return err429
		}
		return errors.New("connection reset by peer")
	})

	tm := telemetry.New()
	var rlCount atomic.Int64
	wr := newWakeRouter(ls, 10*time.Millisecond, nil)
	defer wr.Stop()
	wr.SetWakeMetrics(tm.Wake)
	wr.SetRateLimitCallback(func(string, string, string) {
		rlCount.Add(1)
	})

	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "rl",
		convID:     "conv-rl",
		seq:        1,
		reason:     "mention",
		urgent:     true,
	})
	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "err",
		convID:     "conv-err",
		seq:        2,
		reason:     "mention",
		urgent:     true,
	})

	waitForWakeCondition(t, 2*time.Second, func() bool {
		s := tm.Wake.Snapshot()
		return s.DispatchOutcomes["rate_limited"] == 1 && s.DispatchOutcomes["error"] == 1
	}, "rate_limited and error outcomes")

	if rlCount.Load() != 1 {
		t.Fatalf("onRateLimit count = %d, want 1", rlCount.Load())
	}
	snap := tm.Wake.Snapshot()
	if snap.DeferralsTotal != 2 || snap.DeferralReasons["rate_limit"] != 1 || snap.DeferralReasons["send_error"] != 1 {
		t.Fatalf("unexpected deferral snapshot: %+v", snap)
	}
}

func TestWakeTelemetry_WakeToStepZeroExtraRPC(t *testing.T) {
	ls := newWakeTelemetryFakeLS()
	ls.setStatus("conv-1", "CASCADE_RUN_STATUS_IDLE")
	ls.setStepCount("conv-1", 5)
	ls.setStatus("conv-2", "CASCADE_RUN_STATUS_IDLE")
	ls.setStepCount("conv-2", 1)

	tm := telemetry.New()
	var woken atomic.Int64
	wr := newWakeRouter(ls, 10*time.Millisecond, func(string, string, uint64, string) {
		woken.Add(1)
	})
	defer wr.Stop()
	wr.SetWakeMetrics(tm.Wake)

	// 1. Wake conv-1: exactly 1 trajectory RPC during flush, 0 extra RPCs afterward.
	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "w1",
		convID:     "conv-1",
		seq:        1,
		reason:     "task_leased",
		urgent:     true,
	})
	waitForWakeCondition(t, 2*time.Second, func() bool {
		return woken.Load() == 1
	}, "first wake delivery")

	if got := ls.trajCalls.Load(); got != 1 {
		t.Fatalf("trajCalls after single wake = %d, want 1 (zero extra RPCs)", got)
	}
	if got := tm.Wake.Snapshot().WakeToStep.Count; got != 0 {
		t.Fatalf("WakeToStep.Count before step advance = %d, want 0", got)
	}

	// 2. Advance conv-1 StepCount and let cache expire; next normal wake for conv-2
	// piggybacks on its single GetAllCascadeTrajectories call to record conv-1's latency.
	ls.setStepCount("conv-1", 6)
	time.Sleep(wakeTrajCacheTTL + 10*time.Millisecond)

	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "w2",
		convID:     "conv-2",
		seq:        2,
		reason:     "task_leased",
		urgent:     true,
	})
	waitForWakeCondition(t, 2*time.Second, func() bool {
		return woken.Load() == 2 && tm.Wake.Snapshot().WakeToStep.Count == 1
	}, "wake-to-step observation on next flush")

	if got := ls.trajCalls.Load(); got != 2 {
		t.Fatalf("trajCalls after two flushes = %d, want 2 (zero extra RPCs)", got)
	}
	snap := tm.Wake.Snapshot()
	if snap.WakeToStep.MaxNs == 0 {
		t.Fatalf("expected positive WakeToStep.MaxNs, got %+v", snap.WakeToStep)
	}

	// 3. Direct ObserveTrajectories handles killed probes & missing pre-send baseline safely.
	ls.setTrajErr(errors.New("transient traj rpc err"))
	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "w1",
		convID:     "conv-1",
		seq:        3,
		reason:     "fallback",
		urgent:     true,
	})
	waitForWakeCondition(t, 2*time.Second, func() bool {
		return woken.Load() == 3
	}, "wake delivery when cachedSummaries errored")

	// First observation anchors baseStepCount=6 without falsely firing.
	wr.ObserveTrajectories(map[string]lsclient.TrajectorySummary{
		"conv-1": {CascadeID: "conv-1", StepCount: 6},
	})
	if got := tm.Wake.Snapshot().WakeToStep.Count; got != 1 {
		t.Fatalf("WakeToStep.Count after anchoring = %d, want 1", got)
	}
	// Step increment after anchor records latency.
	wr.ObserveTrajectories(map[string]lsclient.TrajectorySummary{
		"conv-1": {CascadeID: "conv-1", StepCount: 7},
	})
	if got := tm.Wake.Snapshot().WakeToStep.Count; got != 2 {
		t.Fatalf("WakeToStep.Count after anchored step advance = %d, want 2", got)
	}
}

func TestWakeTelemetry_DefaultFallbackAndDisabledEnv(t *testing.T) {
	ls := newWakeTelemetryFakeLS()
	ls.setStatus("conv-def", "CASCADE_RUN_STATUS_IDLE")

	before := telemetry.Default().Wake.Snapshot().DispatchOutcomes["ok"]
	var woken atomic.Int64
	wr := newWakeRouter(ls, 10*time.Millisecond, func(string, string, uint64, string) {
		woken.Add(1)
	})
	defer wr.Stop()
	// Nil resets back to telemetry.Default().Wake.
	wr.SetWakeMetrics(telemetry.New().Wake)
	wr.SetWakeMetrics(nil)

	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "def",
		convID:     "conv-def",
		seq:        1,
		reason:     "default_check",
		urgent:     true,
	})
	waitForWakeCondition(t, 2*time.Second, func() bool {
		return woken.Load() == 1
	}, "default collector delivery")

	after := telemetry.Default().Wake.Snapshot().DispatchOutcomes["ok"]
	if after <= before {
		t.Fatalf("expected telemetry.Default().Wake DispatchOutcomes[ok] to increase: before=%d after=%d", before, after)
	}

	// Disabled env suppresses further observations cleanly.
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "1")
	tm := telemetry.New()
	wr.SetWakeMetrics(tm.Wake)
	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "def",
		convID:     "conv-def",
		seq:        2,
		reason:     "disabled_a",
		urgent:     true,
	})
	wr.ScheduleEvent(wakeRequest{
		swarmID:    "swm-1",
		memberName: "def",
		convID:     "conv-def",
		seq:        3,
		reason:     "disabled_b",
		urgent:     true,
	})
	waitForWakeCondition(t, 2*time.Second, func() bool {
		return woken.Load() == 2
	}, "disabled delivery")
	if s := tm.Wake.Snapshot(); s.CoalescedTotal != 0 || len(s.DispatchOutcomes) != 0 {
		t.Fatalf("expected disabled telemetry to stay empty, got %+v", s)
	}
}

func TestWakeTelemetry_ConcurrentScheduleAndObserveUnderRace(t *testing.T) {
	ls := newWakeTelemetryFakeLS()
	for i := 0; i < 6; i++ {
		cid := fmt.Sprintf("conv-%d", i)
		ls.setStatus(cid, "CASCADE_RUN_STATUS_IDLE")
		ls.setStepCount(cid, 1)
	}
	tm := telemetry.New()
	var woken atomic.Int64
	wr := newWakeRouter(ls, 5*time.Millisecond, func(string, string, uint64, string) {
		woken.Add(1)
	})
	wr.SetAdaptiveDebounces(2*time.Millisecond, 5*time.Millisecond, 5*time.Millisecond)
	wr.SetWakeMetrics(tm.Wake)

	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cid := fmt.Sprintf("conv-%d", id)
			member := fmt.Sprintf("w%d", id)
			for i := 1; i <= 15; i++ {
				wr.ScheduleEvent(wakeRequest{
					swarmID:    "swm-race",
					memberName: member,
					convID:     cid,
					seq:        uint64(i),
					reason:     "race_burst",
					urgent:     i%2 == 0,
				})
				if i%5 == 0 {
					ls.setStepCount(cid, uint32(i+1))
					wr.ObserveTrajectories(map[string]lsclient.TrajectorySummary{
						cid: {CascadeID: cid, StepCount: uint32(i + 1)},
					})
				}
				if i%7 == 0 {
					wr.CancelStale("swm-race", member, uint64(i-1))
				}
				time.Sleep(4 * time.Millisecond)
			}
		}(g)
	}
	wg.Wait()
	waitForWakeCondition(t, 2*time.Second, func() bool {
		return woken.Load() >= 1
	}, "concurrent wake flushes")
	wr.Stop()

	snap := tm.Wake.Snapshot()
	if snap.DispatchOutcomes["ok"] == 0 {
		t.Fatalf("expected at least one ok dispatch in concurrent test, got %+v", snap)
	}
}
