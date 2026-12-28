package swarm

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const (
	scheduledWakeSweepInterval       = 60 * time.Second
	scheduledWakeOpTimeout           = 10 * time.Second
	scheduledWakeMaxTimerDelay       = 24 * time.Hour
	scheduledWakeResetCoalesceWindow = 15 * time.Minute
	scheduledWakeResetHistoryCap     = 2
	scheduledWakeFariMinScore        = 60
	scheduledWakeFariListLimit       = 256
	defaultBanditStatusSnapshotLimit = 20
)

// ErrDecisionsStoreUnavailable is returned by Manager scheduled-wake and bandit
// store operations when no decisions SQLite store is attached.
var ErrDecisionsStoreUnavailable = errors.New("swarm: decisions store unavailable")

// BanditStatusView summarizes the active in-memory contextual bandit model and
// persisted SQLite snapshots.
// Pointer-containing fields precede scalar fields for GC efficiency.
type BanditStatusView struct {
	Model     *decisions.BanditModel         `json:"model,omitempty"`
	Snapshot  *decisions.BanditSnapshotMeta  `json:"snapshot,omitempty"`
	Snapshots []decisions.BanditSnapshotMeta `json:"snapshots"`
	Loaded    bool                           `json:"loaded"`
}

// scheduledWakeManager arms exact time.AfterFunc timers (backed by a 60s safety
// sweep) for persisted once_at, cron, and on_quota_reset wakes and executes
// them idempotently via decisions.Store.ClaimDueWake.
// Pointer-containing fields precede scalar fields for GC efficiency.
type scheduledWakeManager struct {
	mgr            *Manager
	store          *decisions.Store
	nowFn          func() time.Time
	reconcileProbe func(context.Context) ([]lsclient.ModelInfo, error)
	schedules      map[string]decisions.ScheduledWake
	timers         map[string]*time.Timer
	knownResets    map[string]time.Time
	resetHistory   map[string][]time.Time
	stopCh         chan struct{}
	doneCh         chan struct{}

	mu                   sync.Mutex
	wg                   sync.WaitGroup
	stopOnce             sync.Once
	sweepInterval        time.Duration
	reconcileMinInterval time.Duration
	started              atomic.Bool
	stopped              atomic.Bool
	reconciling          atomic.Bool
}

func newScheduledWakeManager(mgr *Manager, store *decisions.Store) *scheduledWakeManager {
	return &scheduledWakeManager{
		mgr:                  mgr,
		store:                store,
		schedules:            make(map[string]decisions.ScheduledWake),
		timers:               make(map[string]*time.Timer),
		knownResets:          make(map[string]time.Time),
		resetHistory:         make(map[string][]time.Time),
		stopCh:               make(chan struct{}),
		doneCh:               make(chan struct{}),
		sweepInterval:        scheduledWakeSweepInterval,
		reconcileMinInterval: defaultIdleReconcileInterval,
	}
}

func (swm *scheduledWakeManager) now() time.Time {
	if swm != nil && swm.nowFn != nil {
		return swm.nowFn().UTC()
	}
	if swm != nil && swm.mgr != nil {
		return swm.mgr.nowForLineage().UTC()
	}
	return time.Now().UTC()
}

func wakeTimerKey(scheduleID, bucketID string) string {
	if bucketID == "" {
		return scheduleID
	}
	return scheduleID + "\x00" + bucketID
}

func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

// Start loads existing persisted enabled wakes (never creating defaults), seeds
// known future bucket reset times, arms timers, and launches the 60s safety sweep.
func (swm *scheduledWakeManager) Start(ctx context.Context) {
	if swm == nil || swm.store == nil || swm.stopped.Load() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	swm.mu.Lock()
	if swm.stopped.Load() || !swm.started.CompareAndSwap(false, true) {
		swm.mu.Unlock()
		return
	}
	go swm.runSweep()
	swm.mu.Unlock()
	if err := swm.Reload(ctx); err != nil && ctx.Err() == nil {
		log.Printf("[swarm] scheduled wakes initial reload: %v", err)
	}
}

// Stop cancels all armed timers, stops the safety sweep loop, and waits for any
// in-flight wake executions to complete cleanly.
func (swm *scheduledWakeManager) Stop() {
	if swm == nil {
		return
	}
	swm.stopOnce.Do(func() {
		swm.mu.Lock()
		swm.stopped.Store(true)
		for k, tm := range swm.timers {
			if tm != nil {
				tm.Stop()
			}
			delete(swm.timers, k)
		}
		swm.mu.Unlock()
		close(swm.stopCh)
	})
	if swm.started.Load() {
		<-swm.doneCh
	}
	swm.wg.Wait()
}

func (swm *scheduledWakeManager) launch(fn func()) bool {
	if swm == nil || fn == nil {
		return false
	}
	swm.mu.Lock()
	if swm.stopped.Load() {
		swm.mu.Unlock()
		return false
	}
	swm.wg.Add(1)
	swm.mu.Unlock()
	go func() {
		defer swm.wg.Done()
		fn()
	}()
	return true
}

func (swm *scheduledWakeManager) tryBeginFire() bool {
	if swm == nil {
		return false
	}
	swm.mu.Lock()
	if swm.stopped.Load() {
		swm.mu.Unlock()
		return false
	}
	swm.wg.Add(1)
	swm.mu.Unlock()
	return true
}

func (swm *scheduledWakeManager) runSweep() {
	defer close(swm.doneCh)
	interval := swm.sweepInterval
	if interval <= 0 {
		interval = scheduledWakeSweepInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-swm.stopCh:
			return
		case <-ticker.C:
			if swm.stopped.Load() {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), scheduledWakeOpTimeout)
			_ = swm.Reload(ctx)
			swm.maybeReconcileIdleQuota(ctx)
			if swm.mgr != nil {
				swm.mgr.sweepExpiredMaxWait(ctx)
			}
			cancel()
		}
	}
}

func (swm *scheduledWakeManager) recordResetHistoryLocked(bucketID string, ts time.Time) {
	if bucketID == "" || ts.IsZero() {
		return
	}
	ts = ts.UTC()
	hist := swm.resetHistory[bucketID]
	for _, prev := range hist {
		if prev.Equal(ts) {
			return
		}
	}
	hist = append(hist, ts)
	if len(hist) > scheduledWakeResetHistoryCap {
		hist = hist[len(hist)-scheduledWakeResetHistoryCap:]
	}
	swm.resetHistory[bucketID] = hist
}

func (swm *scheduledWakeManager) mergeKnownResetsLocked(known map[string]time.Time, now time.Time) {
	for bid, resetAt := range known {
		if bid == "" || resetAt.IsZero() || !resetAt.After(now) {
			continue
		}
		resetUTC := resetAt.UTC()
		if prev, ok := swm.knownResets[bid]; !ok || !prev.Equal(resetUTC) {
			swm.knownResets[bid] = resetUTC
			swm.recordResetHistoryLocked(bid, resetUTC)
		}
	}
}

// Reload queries all enabled scheduled wakes from SQLite and re-arms exact
// timers for once_at, cron, and known-reset on_quota_reset schedules.
func (swm *scheduledWakeManager) Reload(ctx context.Context) error {
	if swm == nil || swm.store == nil || swm.stopped.Load() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	wakes, err := swm.store.ListScheduledWakes(ctx, "", true)
	if err != nil {
		return err
	}
	now := swm.now()
	var known map[string]time.Time
	if swm.mgr != nil && swm.mgr.bucketCtrl != nil {
		known = swm.mgr.bucketCtrl.KnownQuotaResetTimes(now)
	}

	swm.mu.Lock()
	defer swm.mu.Unlock()
	if swm.stopped.Load() {
		return nil
	}

	swm.mergeKnownResetsLocked(known, now)
	for bid, resetAt := range swm.knownResets {
		if !resetAt.After(now) {
			delete(swm.knownResets, bid)
		}
	}

	for k, tm := range swm.timers {
		if tm != nil {
			tm.Stop()
		}
		delete(swm.timers, k)
	}

	nextSchedules := make(map[string]decisions.ScheduledWake, len(wakes))
	for _, w := range wakes {
		if !w.Enabled {
			continue
		}
		nextSchedules[w.ScheduleID] = w
	}
	swm.schedules = nextSchedules
	for _, w := range swm.schedules {
		swm.armScheduleLocked(w, now)
	}
	return nil
}

func (swm *scheduledWakeManager) removeSchedule(scheduleID string) {
	if swm == nil {
		return
	}
	id := strings.TrimSpace(scheduleID)
	if id == "" {
		return
	}
	swm.mu.Lock()
	delete(swm.schedules, id)
	swm.stopTimersForScheduleLocked(id)
	swm.mu.Unlock()
}

func (swm *scheduledWakeManager) stopTimersForScheduleLocked(scheduleID string) {
	prefix := scheduleID + "\x00"
	for k, tm := range swm.timers {
		if k == scheduleID || strings.HasPrefix(k, prefix) {
			if tm != nil {
				tm.Stop()
			}
			delete(swm.timers, k)
		}
	}
}

func (swm *scheduledWakeManager) armTimerLocked(key string, fireAt, now time.Time, scheduleID string, resetAtNs int64, fireBucket string) {
	if swm.stopped.Load() {
		return
	}
	if prev := swm.timers[key]; prev != nil {
		prev.Stop()
	}
	delay := fireAt.Sub(now)
	if delay < 0 {
		delay = 0
	} else if delay > 0 {
		// Pad positive timer delays by 1ms so monotonic time.AfterFunc never
		// wakes microseconds before wall-clock fireAt and retries ClaimDueWake.
		delay += time.Millisecond
	}
	if delay > scheduledWakeMaxTimerDelay {
		delay = scheduledWakeMaxTimerDelay
	}
	swm.timers[key] = time.AfterFunc(delay, func() {
		swm.onTimerFired(scheduleID, resetAtNs, fireBucket)
	})
}

func (swm *scheduledWakeManager) armScheduleLocked(w decisions.ScheduledWake, now time.Time) {
	if !w.Enabled || swm.stopped.Load() {
		return
	}
	switch w.TriggerKind {
	case decisions.WakeTriggerOnceAt:
		if w.NextFireAtNs <= 0 {
			return
		}
		fireAt := time.Unix(0, w.NextFireAtNs).UTC()
		swm.armTimerLocked(wakeTimerKey(w.ScheduleID, ""), fireAt, now, w.ScheduleID, 0, "")
	case decisions.WakeTriggerCron:
		var fireAt time.Time
		if w.NextFireAtNs > 0 {
			fireAt = time.Unix(0, w.NextFireAtNs).UTC()
		} else {
			nextFire, err := decisions.ComputeNextCronTime(w.TriggerExpr, now)
			if err != nil {
				return
			}
			fireAt = nextFire
		}
		swm.armTimerLocked(wakeTimerKey(w.ScheduleID, ""), fireAt, now, w.ScheduleID, 0, "")
	case decisions.WakeTriggerOnQuotaReset:
		if w.BucketID == decisions.DefaultWakeBucketID {
			for bid, resetAt := range swm.knownResets {
				if !resetAt.After(now) {
					continue
				}
				swm.armTimerLocked(wakeTimerKey(w.ScheduleID, bid), resetAt, now, w.ScheduleID, resetAt.UnixNano(), bid)
			}
			return
		}
		if resetAt, ok := swm.knownResets[w.BucketID]; ok && resetAt.After(now) {
			swm.armTimerLocked(wakeTimerKey(w.ScheduleID, w.BucketID), resetAt, now, w.ScheduleID, resetAt.UnixNano(), w.BucketID)
		}
	}
}

// OnResetAt records a bucket's newly observed future resetAt timestamp and arms
// exact timers for every matching enabled on_quota_reset schedule (including
// wildcard bucket_id='*'). Safe to call off-lock from BucketQuotaController.
func (swm *scheduledWakeManager) OnResetAt(bucketID string, resetAt time.Time) {
	if swm == nil {
		return
	}
	bid := strings.TrimSpace(bucketID)
	if bid == "" || resetAt.IsZero() {
		return
	}
	resetUTC := resetAt.UTC()
	now := swm.now()

	swm.mu.Lock()
	defer swm.mu.Unlock()
	if swm.stopped.Load() {
		return
	}
	swm.recordResetHistoryLocked(bid, resetUTC)
	if !resetUTC.After(now) {
		return
	}
	if prev, ok := swm.knownResets[bid]; ok && prev.Equal(resetUTC) {
		return
	}
	swm.knownResets[bid] = resetUTC

	resetAtNs := resetUTC.UnixNano()
	for _, w := range swm.schedules {
		if !w.Enabled || w.TriggerKind != decisions.WakeTriggerOnQuotaReset {
			continue
		}
		if w.BucketID != decisions.DefaultWakeBucketID && w.BucketID != bid {
			continue
		}
		swm.armTimerLocked(wakeTimerKey(w.ScheduleID, bid), resetUTC, now, w.ScheduleID, resetAtNs, bid)
	}
}

func (swm *scheduledWakeManager) setReconcileProbe(probeFn func(context.Context) ([]lsclient.ModelInfo, error), minInterval time.Duration) {
	if swm == nil {
		return
	}
	swm.mu.Lock()
	swm.reconcileProbe = probeFn
	if minInterval > 0 {
		swm.reconcileMinInterval = minInterval
	}
	swm.mu.Unlock()
}

func (swm *scheduledWakeManager) maybeReconcileIdleQuota(ctx context.Context) {
	if swm == nil || swm.mgr == nil || swm.mgr.bucketCtrl == nil || swm.stopped.Load() {
		return
	}
	if !swm.reconciling.CompareAndSwap(false, true) {
		return
	}
	defer swm.reconciling.Store(false)

	swm.mu.Lock()
	probeFn := swm.reconcileProbe
	minInterval := swm.reconcileMinInterval
	swm.mu.Unlock()
	if probeFn == nil {
		probeFn, minInterval = swm.mgr.bucketCtrl.idleReconcileProbe()
	}
	if probeFn == nil {
		return
	}
	_, _ = swm.mgr.bucketCtrl.ReconcileIdleQuotaCycles(ctx, swm.now(), minInterval, probeFn)
}

// OnResetDetected handles live quota rollover notifications from
// BucketQuotaController, coalescing with any recent exact resetAt for the same
// bucket so a timer fire and rollover poll never double-fire the same cycle.
// Reconciled, imported, or backfilled cycle closes NEVER fire wakes or retrains.
func (swm *scheduledWakeManager) OnResetDetected(bucketID string, summary decisions.QuotaCycleSummary) {
	if swm == nil {
		return
	}
	switch strings.ToLower(strings.TrimSpace(summary.EvidenceSource)) {
	case "reconcile", "import", "imported", "backfill":
		return
	}
	bid := strings.TrimSpace(bucketID)
	if bid == "" {
		bid = strings.TrimSpace(summary.BucketID)
	}
	if bid == "" {
		return
	}
	now := swm.now()
	eventTime := now
	if summary.PrevResetAtNs > 0 {
		eventTime = time.Unix(0, summary.PrevResetAtNs).UTC()
	} else if summary.CycleEndNs > 0 {
		eventTime = time.Unix(0, summary.CycleEndNs).UTC()
	}

	swm.mu.Lock()
	if swm.stopped.Load() {
		swm.mu.Unlock()
		return
	}
	dedupResetAtNs := summary.PrevResetAtNs
	if dedupResetAtNs <= 0 {
		dedupResetAtNs = summary.CycleEndNs
	}
	if dedupResetAtNs <= 0 {
		dedupResetAtNs = eventTime.UnixNano()
	}
	// If a recently observed resetAt for this bucket is within the coalesce window,
	// reuse its exact timestamp as the ClaimDueWake dedup key so early/late jumps
	// and exact timers cannot both claim the same reset cycle.
	if hist := swm.resetHistory[bid]; len(hist) > 0 {
		bestDiff := scheduledWakeResetCoalesceWindow + time.Nanosecond
		for _, ts := range hist {
			if diff := absDuration(eventTime.Sub(ts)); diff <= scheduledWakeResetCoalesceWindow && diff < bestDiff {
				bestDiff = diff
				dedupResetAtNs = ts.UnixNano()
			}
		}
	}

	var scheduleIDs []string
	for _, w := range swm.schedules {
		if !w.Enabled || w.TriggerKind != decisions.WakeTriggerOnQuotaReset {
			continue
		}
		if w.BucketID != decisions.DefaultWakeBucketID && w.BucketID != bid {
			continue
		}
		scheduleIDs = append(scheduleIDs, w.ScheduleID)
	}
	swm.mu.Unlock()

	for _, id := range scheduleIDs {
		schedID := id
		swm.launch(func() {
			swm.claimAndExecute(schedID, dedupResetAtNs, bid)
		})
	}
}

func (swm *scheduledWakeManager) onTimerFired(scheduleID string, resetAtNs int64, fireBucket string) {
	if !swm.tryBeginFire() {
		return
	}
	defer swm.wg.Done()
	swm.claimAndExecute(scheduleID, resetAtNs, fireBucket)
}

func (swm *scheduledWakeManager) claimAndExecute(scheduleID string, resetAtNs int64, fireBucket string) {
	if swm == nil || swm.store == nil || swm.stopped.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), scheduledWakeOpTimeout)
	defer cancel()

	now := swm.now()
	claimed, wake, err := swm.store.ClaimDueWake(ctx, scheduleID, now, resetAtNs, fireBucket)
	if err != nil {
		if errors.Is(err, decisions.ErrScheduledWakeNotFound) {
			swm.removeSchedule(scheduleID)
		}
		return
	}

	// Keep local schedule cache and timers aligned with the latest DB state.
	swm.syncScheduleAfterClaim(wake, now, resetAtNs, fireBucket)

	if !claimed {
		return
	}
	_, _ = swm.executeWake(ctx, wake, fireBucket, now)
}

func (swm *scheduledWakeManager) syncScheduleAfterClaim(wake decisions.ScheduledWake, now time.Time, resetAtNs int64, fireBucket string) {
	if swm == nil || wake.ScheduleID == "" {
		return
	}
	swm.mu.Lock()
	defer swm.mu.Unlock()
	if swm.stopped.Load() {
		return
	}
	if !wake.Enabled {
		delete(swm.schedules, wake.ScheduleID)
		swm.stopTimersForScheduleLocked(wake.ScheduleID)
		return
	}
	swm.schedules[wake.ScheduleID] = wake
	switch wake.TriggerKind {
	case decisions.WakeTriggerOnceAt, decisions.WakeTriggerCron:
		swm.stopTimersForScheduleLocked(wake.ScheduleID)
		swm.armScheduleLocked(wake, now)
	case decisions.WakeTriggerOnQuotaReset:
		if fireBucket != "" {
			// Only cancel/delete the armed timer when no newer future resetAt has
			// replaced resetAtNs; otherwise an async OnResetDetected goroutine for
			// the previous cycle (T1) would cancel the newly armed T2 timer.
			known, hasKnown := swm.knownResets[fireBucket]
			if !hasKnown || !known.After(now) || (resetAtNs > 0 && known.UnixNano() == resetAtNs) {
				key := wakeTimerKey(wake.ScheduleID, fireBucket)
				if tm := swm.timers[key]; tm != nil {
					tm.Stop()
					delete(swm.timers, key)
				}
				if hasKnown && !known.After(now) {
					delete(swm.knownResets, fireBucket)
				}
			}
		}
	}
}

// FireNow immediately executes scheduleID's configured action without waiting
// for its trigger window, persists the outcome status, and returns the status summary.
func (swm *scheduledWakeManager) FireNow(ctx context.Context, scheduleID string) (string, error) {
	if swm == nil || swm.store == nil {
		return "", ErrDecisionsStoreUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	wake, err := swm.store.GetScheduledWake(ctx, scheduleID)
	if err != nil {
		return "", err
	}
	return swm.executeWake(ctx, wake, wake.BucketID, swm.now())
}

func (swm *scheduledWakeManager) executeWake(ctx context.Context, wake decisions.ScheduledWake, fireBucket string, now time.Time) (string, error) {
	if now.IsZero() {
		now = swm.now()
	}
	switch wake.ActionKind {
	case "", decisions.WakeActionWakeMember:
		status, swarmGone := swm.wakeSwarmMember(wake, "")
		if swarmGone {
			_ = swm.store.DisableScheduledWake(ctx, wake.ScheduleID)
			swm.removeSchedule(wake.ScheduleID)
		}
		_ = swm.store.RecordScheduledWakeOutcome(ctx, wake.ScheduleID, status, now)
		return status, nil

	case decisions.WakeActionEvaluateAndRetrain:
		summary, _, err := swm.runEvaluateAndRetrain(ctx, wake, now)
		_ = swm.store.RecordScheduledWakeOutcome(ctx, wake.ScheduleID, summary, now)
		return summary, err

	case decisions.WakeActionEvaluateRetrainAndWake:
		summary, nonHoldCount, evalErr := swm.runEvaluateAndRetrain(ctx, wake, now)
		minCand := wake.MinFariCandidates
		if minCand <= 0 {
			minCand = decisions.DefaultWakeMinFariCandidates
		}
		fariCount := 0
		if cands, candErr := swm.store.ListFariCandidates(ctx, decisions.FariCandidateFilter{
			MinScore: scheduledWakeFariMinScore,
			Limit:    scheduledWakeFariListLimit,
		}); candErr == nil {
			fariCount = len(cands)
		}
		summary = fmt.Sprintf("%s fari_candidates=%d", summary, fariCount)
		shouldWake := wake.AlwaysWake || nonHoldCount > 0 || fariCount >= minCand
		if shouldWake {
			wakeStatus, swarmGone := swm.wakeSwarmMember(wake, summary)
			if swarmGone {
				_ = swm.store.DisableScheduledWake(ctx, wake.ScheduleID)
				swm.removeSchedule(wake.ScheduleID)
			}
			summary = summary + " " + wakeStatus
		} else {
			summary = summary + " wake=skipped(no_trigger)"
		}
		_ = swm.store.RecordScheduledWakeOutcome(ctx, wake.ScheduleID, summary, now)
		return summary, evalErr

	default:
		status := fmt.Sprintf("error:unsupported_action_%s", wake.ActionKind)
		_ = swm.store.RecordScheduledWakeOutcome(ctx, wake.ScheduleID, status, now)
		return status, fmt.Errorf("%w: unsupported action_kind %q", decisions.ErrInvalidScheduledWake, wake.ActionKind)
	}
}

func (swm *scheduledWakeManager) runEvaluateAndRetrain(ctx context.Context, wake decisions.ScheduledWake, now time.Time) (summary string, nonHoldCount int, retErr error) {
	evals, evalErr := swm.store.EvaluateAllExperiments(ctx, now)
	var (
		appliedCount int
		nonHoldTags  []string
		errNotes     []string
	)
	if evalErr != nil {
		errNotes = append(errNotes, fmt.Sprintf("eval_err=%v", evalErr))
	} else {
		for _, ev := range evals {
			if ev.Action == "" || ev.Action == decisions.ExperimentActionHold {
				continue
			}
			nonHoldCount++
			nonHoldTags = append(nonHoldTags, fmt.Sprintf("%s:%s", ev.ExperimentID, ev.Action))
			if wake.ApplyEval {
				if _, _, applyErr := swm.store.ApplyEvaluationAction(ctx, ev, "scheduled_wake:"+wake.ScheduleID, now); applyErr != nil {
					errNotes = append(errNotes, fmt.Sprintf("apply(%s)=%v", ev.ExperimentID, applyErr))
				} else {
					appliedCount++
				}
			}
		}
	}
	if appliedCount > 0 && swm.mgr != nil {
		_ = swm.mgr.RefreshExperimentCache(ctx)
	}

	model, snapMeta, retrainErr := swm.store.RetrainBanditFromStore(ctx, now, "scheduled_wake:"+wake.ScheduleID)
	if retrainErr != nil {
		errNotes = append(errNotes, fmt.Sprintf("retrain_err=%v", retrainErr))
	} else if model != nil && swm.mgr != nil {
		swm.mgr.banditModel.Store(model)
	}
	if swm.mgr != nil {
		swm.mgr.runPostRetrainHook(ctx, "scheduled_wake:"+wake.ScheduleID)
	}

	shortSHA := snapMeta.WeightsSHA256
	if len(shortSHA) > 12 {
		shortSHA = shortSHA[:12]
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "eval=%d non_hold=%d applied=%d bandit_snap=%d trials=%d sha=%s",
		len(evals), nonHoldCount, appliedCount, snapMeta.SnapshotID, snapMeta.TotalTrials, shortSHA)
	if len(nonHoldTags) > 0 {
		fmt.Fprintf(&sb, " actions=[%s]", strings.Join(nonHoldTags, ","))
	}
	if len(errNotes) > 0 {
		fmt.Fprintf(&sb, " errors=[%s]", strings.Join(errNotes, "; "))
	}
	return sb.String(), nonHoldCount, errors.Join(evalErr, retrainErr)
}

func (swm *scheduledWakeManager) wakeSwarmMember(wake decisions.ScheduledWake, body string) (status string, swarmGone bool) {
	if swm == nil || swm.mgr == nil {
		return "skipped:nil_manager", false
	}
	m := swm.mgr
	target := normalizeMemberName(wake.MemberName)
	if target == "" {
		target = RoleCoordinator
	}

	ls, err := m.getLiveShallow(wake.SwarmID)
	if err != nil {
		return "disabled:swarm_missing", true
	}
	if err := m.lockHydrated(ls); err != nil {
		return "disabled:swarm_missing", true
	}
	swarmStatus := ls.aggregate.Status()
	if swarmStatus != SwarmStatusActive {
		ls.mu.Unlock()
		return fmt.Sprintf("disabled:swarm_%s", swarmStatus), true
	}
	mem := ls.aggregate.Member(target)
	if mem == nil || mem.State == MemberStateKilled {
		ls.mu.Unlock()
		return fmt.Sprintf("skipped:member_%s_unavailable", target), false
	}
	convID := mem.ConversationID
	modelEnum := mem.ModelEnum
	swarmID := ls.aggregate.SwarmID()
	if swarmID == "" {
		swarmID = ls.swarmID
	}
	if m.waker == nil || (convID == "" && !m.waker.extSet.Load()) {
		ls.mu.Unlock()
		return "skipped:no_wake_target", false
	}

	reason := fmt.Sprintf("scheduled wake %s (%s)", wake.ScheduleID, wake.TriggerKind)
	if body != "" {
		reason = fmt.Sprintf("scheduled wake %s (%s): %s", wake.ScheduleID, wake.TriggerKind, truncateText(body, 200))
	}
	actionPrompt := strings.TrimSpace(wake.Prompt)
	if body != "" {
		if actionPrompt != "" {
			actionPrompt = actionPrompt + "\n\n" + body
		} else {
			actionPrompt = body
		}
	}
	seq := ls.aggregate.BoardSeq()
	now := m.nowForLineage().UTC()
	if entry, bErr := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "scheduled_wake_fired",
		Author:   RoleCoordinator,
		Mentions: []string{target},
		Channel:  "lifecycle",
		Text:     reason,
		Meta: map[string]string{
			"schedule_id":  wake.ScheduleID,
			"trigger_kind": string(wake.TriggerKind),
			"member":       target,
		},
	}); bErr == nil && entry.Seq > 0 {
		seq = entry.Seq
		ls.aggregate.Touch(now)
		m.dirtySetMarkMemberAndMetaLocked(ls, target)
		m.scheduleDirtyFlushLocked(ls)
	}
	ls.mu.Unlock()

	m.scheduleActiveConvsSync()
	deliveryKey := fmt.Sprintf("sched-%s-%d", sanitizeTurnLoopToken(wake.ScheduleID, 32), max(uint64(1), seq))
	if seq == 0 {
		deliveryKey = fmt.Sprintf("sched-%s-%d", sanitizeTurnLoopToken(wake.ScheduleID, 32), now.UnixNano())
	}
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      swarmID,
		memberName:   target,
		convID:       convID,
		modelEnum:    modelEnum,
		seq:          seq,
		deliveryKey:  deliveryKey,
		reason:       reason,
		actionPrompt: actionPrompt,
		urgent:       true,
		commitment:   true,
		freshStatus:  true,
	})
	return fmt.Sprintf("woke:@%s", target), false
}

// startScheduledWakesAndBandit loads existing persisted wakes (never creating
// default wakes), best-effort hydrates the latest bandit snapshot, wires
// BucketQuotaController reset callbacks, and starts scheduledWakeManager.
func (m *Manager) startScheduledWakesAndBandit(st *decisions.Store) {
	if m == nil || st == nil || m.closing.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), scheduledWakeOpTimeout)
	defer cancel()

	if model, _, err := st.LoadLatestBanditSnapshot(ctx); err != nil {
		log.Printf("[swarm] load latest bandit snapshot: %v", err)
	} else if model != nil {
		m.banditModel.Store(model)
	}

	swm := newScheduledWakeManager(m, st)
	m.schedWakes.Store(swm)
	if m.bucketCtrl != nil {
		m.bucketCtrl.SetQuotaResetCallbacks(swm.OnResetAt, swm.OnResetDetected)
	}
	swm.Start(ctx)
}

func (m *Manager) stopScheduledWakes() {
	if m == nil {
		return
	}
	if m.bucketCtrl != nil {
		m.bucketCtrl.SetQuotaResetCallbacks(nil, nil)
	}
	if old := m.schedWakes.Swap(nil); old != nil {
		old.Stop()
	}
}

// ScheduleWake persists w into jev_scheduled_wakes and arms its runtime timer
// when scheduledWakeManager is active.
func (m *Manager) ScheduleWake(ctx context.Context, w decisions.ScheduledWake) (decisions.ScheduledWake, error) {
	st := m.resolveTelemetryStore()
	if st == nil {
		return decisions.ScheduledWake{}, ErrDecisionsStoreUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if w.CreatedAtNs <= 0 {
		w.CreatedAtNs = m.nowForLineage().UTC().UnixNano()
	}
	created, err := st.CreateScheduledWake(ctx, w)
	if err != nil {
		return decisions.ScheduledWake{}, err
	}
	if swm := m.schedWakes.Load(); swm != nil {
		_ = swm.Reload(ctx)
	}
	return created, nil
}

// ListScheduledWakes returns persisted scheduled wakes filtered by optional
// swarmID and enabledOnly.
func (m *Manager) ListScheduledWakes(ctx context.Context, swarmID string, enabledOnly bool) ([]decisions.ScheduledWake, error) {
	st := m.resolveTelemetryStore()
	if st == nil {
		return nil, ErrDecisionsStoreUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return st.ListScheduledWakes(ctx, swarmID, enabledOnly)
}

// DeleteScheduledWake removes scheduleID from jev_scheduled_wakes and cancels
// any armed in-memory timers.
func (m *Manager) DeleteScheduledWake(ctx context.Context, scheduleID string) error {
	st := m.resolveTelemetryStore()
	if st == nil {
		return ErrDecisionsStoreUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := st.DeleteScheduledWake(ctx, scheduleID); err != nil {
		return err
	}
	if swm := m.schedWakes.Load(); swm != nil {
		swm.removeSchedule(scheduleID)
	}
	return nil
}

// FireScheduledWakeNow immediately executes scheduleID's configured action and
// returns its recorded status summary.
func (m *Manager) FireScheduledWakeNow(ctx context.Context, scheduleID string) (string, error) {
	st := m.resolveTelemetryStore()
	if st == nil {
		return "", ErrDecisionsStoreUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if swm := m.schedWakes.Load(); swm != nil {
		return swm.FireNow(ctx, scheduleID)
	}
	return newScheduledWakeManager(m, st).FireNow(ctx, scheduleID)
}

// BanditStatus returns the current in-memory BanditModel and persisted snapshot
// history from jev_bandit_snapshots.
func (m *Manager) BanditStatus(ctx context.Context) (BanditStatusView, error) {
	if m == nil {
		return BanditStatusView{}, errors.New("swarm: nil manager")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	model := m.banditModel.Load()
	st := m.resolveTelemetryStore()
	if st == nil {
		return BanditStatusView{
			Model:     model,
			Snapshots: []decisions.BanditSnapshotMeta{},
			Loaded:    model != nil,
		}, nil
	}
	snaps, err := st.ListBanditSnapshots(ctx, defaultBanditStatusSnapshotLimit)
	if err != nil {
		return BanditStatusView{}, err
	}
	var latestMeta *decisions.BanditSnapshotMeta
	if len(snaps) > 0 {
		cp := snaps[0]
		latestMeta = &cp
		if model == nil {
			loaded, meta, loadErr := st.LoadLatestBanditSnapshot(ctx)
			if loadErr != nil {
				return BanditStatusView{}, loadErr
			}
			if loaded != nil {
				m.banditModel.Store(loaded)
				model = loaded
			}
			if meta != nil {
				latestMeta = meta
			}
		}
	}
	return BanditStatusView{
		Model:     model,
		Snapshot:  latestMeta,
		Snapshots: snaps,
		Loaded:    model != nil,
	}, nil
}

// RetrainBandit fits a fresh contextual bandit model from jev_experiment_trials,
// persists a SHA-256 verified snapshot, swaps Manager.banditModel atomically,
// and returns the updated BanditStatusView.
func (m *Manager) RetrainBandit(ctx context.Context, reason string) (BanditStatusView, error) {
	if m == nil {
		return BanditStatusView{}, errors.New("swarm: nil manager")
	}
	st := m.resolveTelemetryStore()
	if st == nil {
		return BanditStatusView{}, ErrDecisionsStoreUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	model, meta, err := st.RetrainBanditFromStore(ctx, m.nowForLineage().UTC(), reason)
	if err != nil {
		return BanditStatusView{}, err
	}
	m.banditModel.Store(model)
	snaps, listErr := st.ListBanditSnapshots(ctx, defaultBanditStatusSnapshotLimit)
	if listErr != nil || len(snaps) == 0 {
		snaps = []decisions.BanditSnapshotMeta{meta}
	}
	metaCopy := meta
	return BanditStatusView{
		Model:     model,
		Snapshot:  &metaCopy,
		Snapshots: snaps,
		Loaded:    model != nil,
	}, nil
}

// SetIdleQuotaReconcileProbe configures the bounded metadata-only probe used
// by scheduledWakeManager's idle sweep to reconcile overdue quota window resets
// without LLM calls, wakes, or retrains.
func (m *Manager) SetIdleQuotaReconcileProbe(probeFn func(context.Context) ([]lsclient.ModelInfo, error), minInterval time.Duration) {
	if m == nil {
		return
	}
	if m.bucketCtrl != nil {
		m.bucketCtrl.setIdleReconcileProbe(probeFn, minInterval)
	}
	if swm := m.schedWakes.Load(); swm != nil {
		swm.setReconcileProbe(probeFn, minInterval)
	}
}

// ReconcileIdleQuotaCycles runs a bounded idle quota reconciliation pass using
// probeFn (zero LLM calls, zero OnResetDetected wakes/retrains).
func (m *Manager) ReconcileIdleQuotaCycles(ctx context.Context, probeFn func(context.Context) ([]lsclient.ModelInfo, error)) (QuotaIdleReconcileResult, error) {
	if m == nil || m.bucketCtrl == nil {
		return QuotaIdleReconcileResult{}, nil
	}
	return m.bucketCtrl.ReconcileIdleQuotaCycles(ctx, m.bucketCtrl.now(), defaultIdleReconcileInterval, probeFn)
}

// SelectBanditArm selects control or treatment for experimentID using the
// in-memory BanditModel while enforcing the experiment's outer lifecycle state
// from the lock-free experiment cache (zero SQLite I/O on the caller goroutine).
func (m *Manager) SelectBanditArm(experimentID string, bctx decisions.BanditContext) decisions.BanditDecision {
	expID := strings.TrimSpace(experimentID)
	var (
		specState decisions.ExperimentState
		model     *decisions.BanditModel
	)
	if m != nil {
		model = m.banditModel.Load()
		if rt := m.expRuntime(); rt != nil {
			if snap := rt.cfgCache.Load(); snap != nil {
				for _, sp := range snap.specs {
					if sp.ID == expID {
						specState = sp.State
						break
					}
				}
			} else {
				m.RefreshExperimentCacheAsync()
			}
		}
	}
	return model.SelectArm(expID, specState, bctx)
}
