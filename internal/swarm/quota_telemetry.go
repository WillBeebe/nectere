package swarm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/telemetry"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

const (
	telemetryQueueCap             = 4096
	telemetryOpTimeout            = 5 * time.Second
	maxTelemetrySamplesPerBucket  = 512
	telemetrySampleRetention      = 24 * time.Hour
	quotaResetJumpThresholdPct    = 15.0
	telemetryPeak5mBurnWindow     = 5 * time.Minute
	telemetryPeak1hBurnWindow     = 1 * time.Hour
	telemetryMinBurnSpan          = time.Millisecond
	telemetryDefaultPaceSlackPct  = 10.0
	telemetryMaxCoveredStep       = 60 * time.Minute
	defaultIdleReconcileInterval  = 5 * time.Minute
	telemetryRoleGroupWorker      = 0
	telemetryRoleGroupVerifier    = 1
	telemetryRoleGroupCoordinator = 2
)

type telemetryEventKind uint8

const (
	telemetryEvBarrier telemetryEventKind = iota + 1
	telemetryEvRouting
	telemetryEvOvershoot
	telemetryEvCycle
	telemetryEvCycleCursor
	telemetryEvBurnTick
	telemetryEvFariCandidate
	telemetryEv429
)

// QuotaTelemetryHealth reports async telemetry queue pressure, dropped events,
// and SQLite persistence write errors.
type QuotaTelemetryHealth struct {
	QueueDrops       uint64 `json:"queue_drops"`
	StoreWriteErrors uint64 `json:"store_write_errors"`
	QueueDepth       int    `json:"queue_depth"`
	QueueCapacity    int    `json:"queue_capacity"`
	StoreAttached    bool   `json:"store_attached"`
	WorkerRunning    bool   `json:"worker_running"`
}

// QuotaIdleReconcileResult summarizes a bounded idle quota reconciliation pass.
// Pointer-containing fields precede scalar fields for GC efficiency.
type QuotaIdleReconcileResult struct {
	PendingBuckets  []string `json:"pending_buckets,omitempty"`
	ClosedBuckets   []string `json:"closed_buckets,omitempty"`
	Probed          bool     `json:"probed"`
	SkippedCooldown bool     `json:"skipped_cooldown,omitempty"`
}

// Pointer-containing fields precede scalar fields for GC efficiency.
type quotaSample struct {
	Ts       time.Time
	ResetAt  time.Time
	Family   string
	RemPct   float64
	FloorPct float64
	Soft     bool
	Frozen   bool
}

// Pointer-containing fields precede scalar fields for GC efficiency.
type telemetryBucketState struct {
	samples            []quotaSample
	family             string
	unit               string
	lastClosedEpochKey string
	reliableAnchor     placement.QuotaWindowAnchor
	cycleStart         time.Time
	prevTs             time.Time
	prevResetAt        time.Time
	lastArmedResetAt   time.Time
	lastPollAt         time.Time
	firstFloorAt       time.Time
	capacity           float64
	prevRem            float64
	floorPct           float64
	minutesSoft        float64
	minutesFrozen      float64
	peak5mBurnPct      float64
	peak1hBurnPct      float64
	paceAreaError      float64
	coveredDur         time.Duration
	lastClosedResetNs  int64
	sampleCount        int
	prevSoft           bool
	prevFrozen         bool
	hitFloor           bool
	hasFloor           bool
}

// Pointer-containing fields precede scalar fields for GC efficiency.
type roleBurnConvPrev struct {
	bucketID    string
	tokens      uint64
	calls       int64
	tokensValid bool
	callsValid  bool
}

// Measured WTU are input plus output tokens times the per-token model
// weight. Keep the calculation identical for trials and quota burn ticks.
func weightedTokenUnits(tokens uint64, weight float64) float64 {
	return float64(tokens) * weight
}

// Pointer-containing fields precede scalar fields for GC efficiency.
type telemetryAsyncEvent struct {
	barrier   chan struct{}
	routing   *decisions.RoutingEvent
	overshoot *decisions.QuotaOvershoot
	cycle     *decisions.QuotaCycleSummary
	cursor    *decisions.QuotaCycleCursor
	burn      *decisions.QuotaBurnTick
	fariCand  *decisions.FariCandidate
	ev429     *decisions.Quota429Event
	kind      telemetryEventKind
}

// Pointer-containing fields precede scalar fields for GC efficiency.
type telemetryAsyncWorker struct {
	tracker  *quotaTelemetryTracker
	events   chan telemetryAsyncEvent
	stopCh   chan struct{}
	doneCh   chan struct{}
	stopOnce sync.Once
	closed   atomic.Bool
}

func newTelemetryAsyncWorker(tracker *quotaTelemetryTracker) *telemetryAsyncWorker {
	w := &telemetryAsyncWorker{tracker: tracker, events: make(chan telemetryAsyncEvent, telemetryQueueCap), stopCh: make(chan struct{}), doneCh: make(chan struct{})}
	go w.run()
	return w
}

func (w *telemetryAsyncWorker) enqueue(ev telemetryAsyncEvent) {
	if w == nil || w.closed.Load() {
		return
	}
	select {
	case w.events <- ev:
	default:
		if w.tracker != nil {
			w.tracker.dropped.Add(1)
		}
	}
}

func (w *telemetryAsyncWorker) flush(ctx context.Context) error {
	if w == nil || w.closed.Load() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ack := make(chan struct{})
	select {
	case w.events <- telemetryAsyncEvent{kind: telemetryEvBarrier, barrier: ack}:
	case <-w.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-ack:
		return nil
	case <-w.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *telemetryAsyncWorker) stop() {
	if w == nil {
		return
	}
	w.closed.Store(true)
	w.stopOnce.Do(func() { close(w.stopCh) })
	<-w.doneCh
}

func (w *telemetryAsyncWorker) run() {
	defer close(w.doneCh)
	for {
		select {
		case ev := <-w.events:
			w.dispatch(ev)
		case <-w.stopCh:
			for {
				select {
				case ev := <-w.events:
					w.dispatch(ev)
				default:
					return
				}
			}
		}
	}
}

func (w *telemetryAsyncWorker) dispatch(ev telemetryAsyncEvent) {
	if ev.kind == telemetryEvBarrier {
		if ev.barrier != nil {
			close(ev.barrier)
		}
		return
	}
	if w.tracker == nil {
		return
	}
	st := w.tracker.store.Load()
	if st == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), telemetryOpTimeout)
	defer cancel()
	var writeErr error
	switch ev.kind {
	case telemetryEvRouting:
		writeErr = st.RecordRoutingEvent(ctx, *ev.routing)
	case telemetryEvOvershoot:
		writeErr = st.RecordQuotaOvershoot(ctx, *ev.overshoot)
	case telemetryEvCycle:
		_, writeErr = st.RecordQuotaCycleSummaryIdempotent(ctx, *ev.cycle)
	case telemetryEvCycleCursor:
		writeErr = st.UpsertQuotaCycleCursor(ctx, *ev.cursor)
	case telemetryEvBurnTick:
		writeErr = st.RecordQuotaBurnTick(ctx, *ev.burn)
	case telemetryEvFariCandidate:
		writeErr = st.RecordFariCandidate(ctx, *ev.fariCand)
	case telemetryEv429:
		writeErr = st.RecordQuota429Event(ctx, *ev.ev429)
	}
	if writeErr != nil {
		w.tracker.writeErrors.Add(1)
	}
}

// PoolCooldownStatus reports the shared swarm-wide cooldown state for a model pool or bucket.
// Pointer-containing fields precede scalar fields for GC efficiency.
type PoolCooldownStatus struct {
	PoolID             string        `json:"pool_id"`
	BucketID           string        `json:"bucket_id,omitempty"`
	Reason             string        `json:"reason,omitempty"`
	RecordedAt         time.Time     `json:"recorded_at,omitzero"`
	CooldownUntil      time.Time     `json:"cooldown_until,omitzero"`
	Backoff            time.Duration `json:"backoff,omitempty"`
	Strikes            int           `json:"strikes,omitempty"`
	UsedDefaultBackoff bool          `json:"used_default_backoff,omitempty"`
	Active             bool          `json:"active"`
}

// Pointer-containing fields precede scalar fields for GC efficiency.
type poolCooldownEntry struct {
	poolID             string
	bucketID           string
	reason             string
	recordedAt         time.Time
	cooldownUntil      time.Time
	backoff            time.Duration
	strikes            int
	usedDefaultBackoff bool
}

// quotaTelemetryTracker maintains in-memory per-bucket quota sample rings and
// cycle accumulators and dispatches SQLite writes asynchronously off locks.
// Pointer-containing fields precede scalar fields for GC efficiency.
type quotaTelemetryTracker struct {
	poolCooldowns         map[string]*poolCooldownEntry
	buckets               map[string]*telemetryBucketState
	roleBurnPrev          map[string]roleBurnConvPrev
	worker                *telemetryAsyncWorker
	store                 atomic.Pointer[decisions.Store]
	onResetAt             func(bucketID string, resetAt time.Time)
	onResetDetected       func(bucketID string, summary decisions.QuotaCycleSummary)
	reconcileProbe        func(context.Context) ([]lsclient.ModelInfo, error)
	onBurnSampleAfterRead func()
	scopeKey              string
	lastIdleReconcile     time.Time
	burnSampleMu          sync.Mutex
	mu                    sync.Mutex
	workerMu              sync.Mutex
	reconcileMinInterval  time.Duration
	dropped               atomic.Uint64
	writeErrors           atomic.Uint64
	closed                atomic.Bool
}

// Pointer-containing fields precede scalar fields for GC efficiency.
type quotaResetAtEvent struct {
	resetAt  time.Time
	bucketID string
}

func newQuotaTelemetryTracker() *quotaTelemetryTracker {
	return &quotaTelemetryTracker{
		poolCooldowns: make(map[string]*poolCooldownEntry),
		buckets:       make(map[string]*telemetryBucketState),
		roleBurnPrev:  make(map[string]roleBurnConvPrev),
		scopeKey:      "default",
	}
}

func nsToUTCTime(ns int64) time.Time {
	if ns <= 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

func (t *quotaTelemetryTracker) effectiveScopeKeyLocked() string {
	return nonEmpty(strings.TrimSpace(t.scopeKey), "default")
}

func (t *quotaTelemetryTracker) peekWorker() *telemetryAsyncWorker {
	t.workerMu.Lock()
	w := t.worker
	t.workerMu.Unlock()
	return w
}

func (t *quotaTelemetryTracker) swapWorker(next *telemetryAsyncWorker) *telemetryAsyncWorker {
	t.workerMu.Lock()
	prev := t.worker
	t.worker = next
	t.workerMu.Unlock()
	return prev
}

func (t *quotaTelemetryTracker) setScopeKey(scopeKey string) {
	if t == nil {
		return
	}
	sk := nonEmpty(strings.TrimSpace(scopeKey), "default")
	t.mu.Lock()
	changed := t.scopeKey != sk
	t.scopeKey = sk
	t.mu.Unlock()
	if changed {
		if st := t.store.Load(); st != nil {
			t.hydrateCursorsFromStore(st, sk)
		}
	}
}

func (t *quotaTelemetryTracker) hydrateCursorsFromStore(s *decisions.Store, scopeKey string) {
	if t == nil || s == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), telemetryOpTimeout)
	defer cancel()
	cursors, err := s.LoadQuotaCycleCursors(ctx, scopeKey)
	if err != nil || len(cursors) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.buckets == nil {
		t.buckets = make(map[string]*telemetryBucketState, len(cursors))
	}
	for _, cur := range cursors {
		bid := strings.TrimSpace(cur.BucketID)
		if bid == "" {
			continue
		}
		b := t.buckets[bid]
		if b == nil {
			b = &telemetryBucketState{prevRem: -1}
			t.buckets[bid] = b
		}
		ch, chErr := telemetry.TryAppEvalCursorHydration(
			cur.LastClosedResetNs, b.lastClosedResetNs, cur.LastClosedEpochKey != "", b.lastClosedEpochKey != "",
			b.reliableAnchor.Known, b.reliableAnchor.ObservedAt.UnixNano(), cur.LastObservedNs,
			cur.LastReliableResetNs, cur.LastProviderEpoch != "", f5FiniteOrZero(cur.LastReliableRemPct),
		)
		if chErr != nil {
			continue
		}
		if ch.UpdateClosedReset {
			b.lastClosedResetNs = cur.LastClosedResetNs
		}
		if ch.TakeClosedEpoch {
			b.lastClosedEpochKey = cur.LastClosedEpochKey
		}
		if !ch.SkipAnchor && ch.HydrateAnchor {
			anchor := placement.QuotaWindowAnchor{ResetAt: nsToUTCTime(cur.LastReliableResetNs), ObservedAt: nsToUTCTime(cur.LastObservedNs), ProviderEpochID: cur.LastProviderEpoch, RemPct: cur.LastReliableRemPct, Known: true}
			b.reliableAnchor, b.prevRem, b.prevResetAt = anchor, cur.LastReliableRemPct, anchor.ResetAt
			if !anchor.ObservedAt.IsZero() {
				b.prevTs, b.cycleStart = anchor.ObservedAt, cmp.Or(b.cycleStart, anchor.ObservedAt)
			}
		}
	}
}

func (t *quotaTelemetryTracker) setStore(s *decisions.Store) {
	if t == nil || t.closed.Load() {
		return
	}
	if s != nil {
		t.store.Store(s)
		t.mu.Lock()
		sk := t.effectiveScopeKeyLocked()
		t.mu.Unlock()
		t.hydrateCursorsFromStore(s, sk)
		t.workerMu.Lock()
		if !t.closed.Load() && (t.worker == nil || t.worker.closed.Load()) {
			t.worker = newTelemetryAsyncWorker(t)
		}
		t.workerMu.Unlock()
		return
	}
	t.swapWorker(nil).stop()
	t.store.Store(nil)
}

func (t *quotaTelemetryTracker) health() QuotaTelemetryHealth {
	if t == nil {
		return QuotaTelemetryHealth{QueueCapacity: telemetryQueueCap}
	}
	st := t.store.Load()
	var storeErrs uint64
	if st != nil {
		storeErrs = st.QuotaTelemetryStoreStats().WriteErrors
	}
	w, depth, running := t.peekWorker(), 0, false
	if w != nil && !w.closed.Load() {
		running, depth = true, len(w.events)
	}
	return QuotaTelemetryHealth{QueueDrops: t.dropped.Load(), StoreWriteErrors: max(t.writeErrors.Load(), storeErrs), QueueDepth: depth, QueueCapacity: telemetryQueueCap, StoreAttached: st != nil, WorkerRunning: running}
}

func (t *quotaTelemetryTracker) flush(ctx context.Context) error {
	if t == nil {
		return nil
	}
	return t.peekWorker().flush(ctx)
}

func (t *quotaTelemetryTracker) setQuotaResetCallbacks(onResetAt func(string, time.Time), onResetDetected func(string, decisions.QuotaCycleSummary)) {
	if t != nil {
		t.mu.Lock()
		t.onResetAt, t.onResetDetected = onResetAt, onResetDetected
		t.mu.Unlock()
	}
}

func (t *quotaTelemetryTracker) knownResetTimes(now time.Time) map[string]time.Time {
	if t == nil {
		return nil
	}
	now = cmp.Or(now, time.Now())
	t.mu.Lock()
	out := make(map[string]time.Time, len(t.buckets))
	for bid, b := range t.buckets {
		if b != nil && !b.prevResetAt.IsZero() && b.prevResetAt.After(now) {
			out[bid] = b.prevResetAt.UTC()
		}
	}
	t.mu.Unlock()
	return out
}

func (t *quotaTelemetryTracker) close() {
	if t == nil {
		return
	}
	t.closed.Store(true)
	t.mu.Lock()
	t.onResetAt, t.onResetDetected = nil, nil
	t.mu.Unlock()
	t.swapWorker(nil).stop()
	t.store.Store(nil)
}

func (t *quotaTelemetryTracker) enqueue(ev telemetryAsyncEvent) {
	if t != nil && !t.closed.Load() && t.store.Load() != nil {
		t.peekWorker().enqueue(ev)
	}
}

func pruneTelemetrySamples(samples []quotaSample, cutoff time.Time) []quotaSample {
	if len(samples) == 0 {
		return samples
	}
	ts, start := make([]int64, len(samples)), 0
	for i, s := range samples {
		ts[i] = s.Ts.UnixNano()
	}
	for start < len(ts) {
		end := min(len(ts), start+1024)
		rel, err := telemetry.TryAppPruneSampleStart(ts[start:end], cutoff.UnixNano(), maxTelemetrySamplesPerBucket)
		if err != nil {
			break
		}
		if int(rel) < end-start || end == len(ts) {
			start += int(rel)
			break
		}
		start = end
	}
	if start = max(start, len(samples)-maxTelemetrySamplesPerBucket); start > 0 {
		samples = samples[start:]
	}
	if len(samples) > 0 && cap(samples) > 2*maxTelemetrySamplesPerBucket {
		return slices.Clone(samples)
	}
	return samples
}

func burnedPctInWindow(samples []quotaSample, startBound, endBound time.Time) (float64, time.Duration) {
	if len(samples) < 2 || !endBound.After(startBound) {
		return 0, 0
	}
	in := make([]telemetry.F5QuotaSampleIn, len(samples))
	for i, s := range samples {
		in[i] = telemetry.F5QuotaSampleIn{TsNs: s.Ts.UnixNano(), ResetNs: s.ResetAt.UnixNano(), HasReset: !s.ResetAt.IsZero(), RemPct: s.RemPct}
	}
	var totalBurn float64
	var totalCovered int64
	for start := 0; start < len(in)-1; start += 1023 {
		res, err := telemetry.TryAppBurnedPctInWindow(in[start:min(len(in), start+1024)], startBound.UnixNano(), endBound.UnixNano(), quotaResetJumpThresholdPct, int64(time.Hour))
		if err != nil {
			return 0, 0
		}
		totalBurn, totalCovered = totalBurn+res.BurnedPct, totalCovered+res.CoveredNs
	}
	return totalBurn, time.Duration(totalCovered)
}

func resetBucketCycleLocked(b *telemetryBucketState, now time.Time) {
	b.cycleStart, b.firstFloorAt = now, time.Time{}
	b.coveredDur, b.minutesSoft, b.minutesFrozen = 0, 0, 0
	b.peak5mBurnPct, b.peak1hBurnPct, b.paceAreaError = 0, 0, 0
	b.hitFloor, b.sampleCount = false, 0
}

func (t *quotaTelemetryTracker) observe(now time.Time, agg aggregatedBuckets) {
	_ = t.observeWithMode(now, agg, false)
}

func (t *quotaTelemetryTracker) observeWithMode(now time.Time, agg aggregatedBuckets, reconcile bool) []string {
	if t == nil || len(agg.byBucket) == 0 {
		return nil
	}
	now = cmp.Or(now, time.Now())
	nowNs, retentionCutoff := now.UTC().UnixNano(), now.Add(-telemetrySampleRetention)
	var cycles []*decisions.QuotaCycleSummary
	var cursors []*decisions.QuotaCycleCursor
	var resetAtEvents []quotaResetAtEvent
	var closedBuckets []string

	t.mu.Lock()
	if t.buckets == nil {
		t.buckets = make(map[string]*telemetryBucketState, len(agg.byBucket))
	}
	scopeKey := t.effectiveScopeKeyLocked()

	for bid, bv := range agg.byBucket {
		if bid == "" || bv == nil {
			continue
		}
		b := t.buckets[bid]
		if b == nil {
			b = &telemetryBucketState{cycleStart: now, prevRem: -1}
			t.buckets[bid] = b
		}
		b.lastPollAt, b.floorPct, b.hasFloor = now, bv.freezeFloorPct, true
		b.family = nonEmpty(strings.ToLower(strings.TrimSpace(bv.meta.Family)), b.family)
		b.unit = nonEmpty(strings.TrimSpace(bv.meta.Unit), nonEmpty(b.unit, inferUnitFromBucketID(bid)))
		if bv.meta.Capacity > 0 {
			b.capacity = bv.meta.Capacity
		}
		raw, hasRaw := agg.rawObs[bid]
		if !hasRaw {
			raw = rawBucketTelemetryObs{resetAt: bv.resetAt, quotaPct: bv.quotaPct, quotaKnown: bv.quotaKnown, expired: bv.expired}
		}
		if !raw.quotaKnown && !raw.expired {
			continue
		}

		remPct, periodHours := raw.quotaPct, placement.ResolveWindowHours(bv.meta.Window)
		periodDur, softFam := time.Duration(periodHours*float64(time.Hour)), b.family
		if bv.meta.Has3PFamily() {
			softFam = "anthropic"
		}
		rollover := placement.ClassifyQuotaWindow(scopeKey, bid, b.reliableAnchor, placement.QuotaWindowSample{ResetAt: raw.resetAt, ObservedAt: now, RemPct: remPct, Known: raw.quotaKnown, Expired: raw.expired}, periodDur, now)
		obsOut, obsErr := telemetry.TryAppEvalBucketObservation(telemetry.F5BucketObsEvalIn{
			NowNs: nowNs, AnchorKnown: b.reliableAnchor.Known, AnchorObservedNs: b.reliableAnchor.ObservedAt.UnixNano(), AnchorResetNs: b.reliableAnchor.ResetAt.UnixNano(),
			RawResetNs: raw.resetAt.UnixNano(), HasRawReset: !raw.resetAt.IsZero(), RawExpired: raw.expired, RawQuotaKnown: raw.quotaKnown, RawQuotaPct: f5FiniteOrZero(remPct),
			PeriodNs: int64(periodDur), PeriodHours: f5FiniteOrZero(periodHours), SoftFloorPct: f5FiniteOrZero(SoftQuotaFloorPctForFamily(softFam)),
			FreezeFloorPct: f5FiniteOrZero(bv.freezeFloorPct), BvFrozen: bv.frozen, BvExpired: bv.expired, BvHasReset: !bv.resetAt.IsZero(), BvResetNs: bv.resetAt.UnixNano(),
			HoursLeft: f5FiniteOrZero(placement.ClampUrgencyHorizonHours(bv.resetAt, now)), RolloverConfirmed: rollover.Confirmed, RolloverPartial: rollover.Partial,
			RolloverProvisional: rollover.Provisional, RolloverPending: rollover.Pending, RolloverPrevResetNs: rollover.PrevResetAt.UTC().UnixNano(),
			RolloverObsNs: rollover.ObservedRolloverAt.UTC().UnixNano(), RolloverHasObs: !rollover.ObservedRolloverAt.IsZero(),
			RolloverEpochKey: f5ClampUTF8(rollover.PreviousEpochKey, 128), RolloverEvidence: f5ClampUTF8(rollover.EvidenceSource, 64),
			RolloverSkippedEpochs: int64(rollover.SkippedEpochs), RolloverExpiredUnusedPct: f5FiniteOrZero(rollover.ExpiredUnusedPct), RolloverResetToPct: f5FiniteOrZero(rollover.ResetToPct),
			Reconcile: reconcile, PrevTsNs: b.prevTs.UnixNano(), PrevResetNs: b.prevResetAt.UnixNano(), PrevSoft: b.prevSoft, PrevFrozen: b.prevFrozen,
			CycleStartNs: b.cycleStart.UTC().UnixNano(), FirstFloorNs: b.firstFloorAt.UTC().UnixNano(), HitFloor: b.hitFloor, CoveredNs: int64(b.coveredDur),
			MinutesSoft: f5FiniteOrZero(b.minutesSoft), MinutesFrozen: f5FiniteOrZero(b.minutesFrozen), PaceAreaError: f5FiniteOrZero(b.paceAreaError),
			LastClosedEpochKey: f5ClampUTF8(b.lastClosedEpochKey, 128), LastClosedResetNs: b.lastClosedResetNs, PaceSlackPct: telemetryDefaultPaceSlackPct, MaxCoveredStepNs: int64(telemetryMaxCoveredStep),
		})
		if obsErr != nil || obsOut.Skip {
			continue
		}
		if !bv.resetAt.IsZero() && bv.resetAt.After(now) && !bv.resetAt.Equal(b.lastArmedResetAt) {
			resetAtEvents, b.lastArmedResetAt = append(resetAtEvents, quotaResetAtEvent{resetAt: bv.resetAt.UTC(), bucketID: bid}), bv.resetAt.UTC()
		}
		if obsOut.Pending {
			continue
		}
		b.coveredDur += time.Duration(obsOut.CoveredNsDelta)
		b.minutesSoft, b.minutesFrozen, b.paceAreaError = b.minutesSoft+obsOut.MinutesSoftDelta, b.minutesFrozen+obsOut.MinutesFrozenDelta, b.paceAreaError+obsOut.PaceAreaErrorDelta
		soft, frozen := obsOut.Soft, obsOut.Frozen

		if obsOut.ResetDetected {
			if obsOut.CloseCycle {
				epKey := strings.TrimSpace(rollover.PreviousEpochKey)
				cycles = append(cycles, &decisions.QuotaCycleSummary{
					BucketID: bid, Family: b.family, ScopeKey: scopeKey, CycleStartNs: b.cycleStart.UTC().UnixNano(), CycleEndNs: nowNs,
					PrevResetAtNs: obsOut.PrevResetNs, ObservedRolloverNs: obsOut.ObsRolloverNs, EvidenceSource: obsOut.Evidence, Confidence: rollover.Confidence,
					Unit: b.unit, Capacity: b.capacity, CoveragePct: obsOut.CoveragePct, SampleAgeSec: obsOut.SampleAgeSec, EpochKey: epKey,
					SkippedEpochs: rollover.SkippedEpochs, ExpiredUnusedPct: obsOut.ExpiredUnusedPct, ResetToPct: rollover.ResetToPct,
					MinutesAtOrBelowSoft: b.minutesSoft, MinutesFrozen: b.minutesFrozen, Peak5mBurnPct: b.peak5mBurnPct, Peak1hBurnPct: b.peak1hBurnPct,
					TimeToFirstFloorHr: obsOut.TimeToFloorHr, PaceAreaError: b.paceAreaError, SampleCount: b.sampleCount, CreatedAtNs: nowNs,
				})
				b.lastClosedEpochKey, b.lastClosedResetNs = epKey, max(b.lastClosedResetNs, obsOut.PrevResetNs)
				closedBuckets = append(closedBuckets, bid)
			}
			resetBucketCycleLocked(b, now)
		}
		b.samples = pruneTelemetrySamples(append(b.samples, quotaSample{Ts: now, ResetAt: raw.resetAt, Family: b.family, RemPct: remPct, FloorPct: bv.freezeFloorPct, Soft: soft, Frozen: frozen}), retentionCutoff)
		b.sampleCount++
		if !b.hitFloor && frozen {
			b.hitFloor, b.firstFloorAt = true, now
		}
		updatePeak := func(win time.Duration, dst *float64) {
			if burn, _ := burnedPctInWindow(b.samples, maxTime(b.cycleStart, now.Add(-win)), now); burn > *dst {
				*dst = burn
			}
		}
		updatePeak(telemetryPeak5mBurnWindow, &b.peak5mBurnPct)
		updatePeak(telemetryPeak1hBurnWindow, &b.peak1hBurnPct)
		b.prevRem, b.prevTs, b.prevSoft, b.prevFrozen, b.prevResetAt = remPct, now, soft, frozen, raw.resetAt
		b.cycleStart = cmp.Or(b.cycleStart, now)
		if !raw.expired && raw.quotaKnown {
			b.reliableAnchor = placement.QuotaWindowAnchor{ResetAt: raw.resetAt, ObservedAt: now, RemPct: remPct, Known: true}
			var relResetNs int64
			if !raw.resetAt.IsZero() {
				relResetNs = raw.resetAt.UTC().UnixNano()
			}
			cursors = append(cursors, &decisions.QuotaCycleCursor{
				ScopeKey: scopeKey, BucketID: bid, LastClosedEpochKey: b.lastClosedEpochKey, LastClosedResetNs: b.lastClosedResetNs,
				LastReliableRemPct: remPct, LastReliableResetNs: relResetNs, LastObservedNs: nowNs, UpdatedAtNs: nowNs,
			})
		}
	}
	onResetAt, onResetDetected := t.onResetAt, t.onResetDetected
	t.mu.Unlock()

	// Deliver callbacks off-lock: reconcile NEVER fires onResetDetected, and
	// live closes run onResetDetected before onResetAt.
	for _, cs := range cycles {
		t.enqueue(telemetryAsyncEvent{kind: telemetryEvCycle, cycle: cs})
		if !reconcile && onResetDetected != nil && cs != nil {
			onResetDetected(cs.BucketID, *cs)
		}
	}
	for _, cur := range cursors {
		t.enqueue(telemetryAsyncEvent{kind: telemetryEvCycleCursor, cursor: cur})
	}
	if onResetAt != nil {
		for _, ev := range resetAtEvents {
			onResetAt(ev.bucketID, ev.resetAt)
		}
	}
	slices.Sort(closedBuckets)
	return closedBuckets
}

func (t *quotaTelemetryTracker) overdueResetBuckets(now time.Time) []string {
	if t == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	t.mu.Lock()
	var overdue []string
	nowNs := now.UTC().UnixNano()
	for bid, b := range t.buckets {
		if b != nil {
			if ok, err := telemetry.TryAppEvalOverdueBucket(b.reliableAnchor.Known, b.reliableAnchor.ResetAt.UTC().UnixNano(), nowNs, b.lastClosedResetNs); err == nil && ok {
				overdue = append(overdue, bid)
			}
		}
	}
	t.mu.Unlock()
	slices.Sort(overdue)
	return overdue
}

func (t *quotaTelemetryTracker) getBucketLocked(bucketID string) *telemetryBucketState {
	if t == nil {
		return nil
	}
	return t.buckets[strings.TrimSpace(bucketID)]
}

func (t *quotaTelemetryTracker) rollingBurnPctPerHr(bucketID string, window time.Duration, now time.Time) float64 {
	if window <= 0 {
		return 0
	}
	t.mu.Lock()
	b := t.getBucketLocked(bucketID)
	if b == nil || len(b.samples) < 2 {
		t.mu.Unlock()
		return 0
	}
	if now.IsZero() {
		now = b.lastPollAt
	}
	burned, covered := burnedPctInWindow(b.samples, now.Add(-window), now)
	t.mu.Unlock()
	if covered < telemetryMinBurnSpan || burned <= 0 {
		return 0
	}
	return burned / covered.Hours()
}

func (t *quotaTelemetryTracker) lastPollAge(bucketID string, now time.Time) time.Duration {
	t.mu.Lock()
	b, last := t.getBucketLocked(bucketID), time.Time{}
	if b != nil {
		last = b.lastPollAt
	}
	t.mu.Unlock()
	if last.IsZero() {
		return 0
	}
	return max(0, cmp.Or(now, time.Now()).Sub(last))
}

func (t *quotaTelemetryTracker) freezeFloorPct(bucketID string) (float64, bool) {
	t.mu.Lock()
	b, floor, ok := t.getBucketLocked(bucketID), 0.0, false
	if b != nil && b.hasFloor {
		floor, ok = b.floorPct, true
	}
	t.mu.Unlock()
	return floor, ok
}

// SetTelemetryScopeKey configures scope_key for cycle cursors and hydrates saved cursors when attached.
func (c *BucketQuotaController) SetTelemetryScopeKey(scopeKey string) {
	if c != nil {
		c.ensureTelemetry().setScopeKey(scopeKey)
	}
}
func (c *BucketQuotaController) QuotaTelemetryHealth() QuotaTelemetryHealth {
	if c == nil {
		return QuotaTelemetryHealth{QueueCapacity: telemetryQueueCap}
	}
	return c.peekTelemetry().health()
}
func (c *BucketQuotaController) SetQuotaResetCallbacks(onResetAt func(string, time.Time), onResetDetected func(string, decisions.QuotaCycleSummary)) {
	if c != nil {
		c.ensureTelemetry().setQuotaResetCallbacks(onResetAt, onResetDetected)
	}
}
func (c *BucketQuotaController) KnownQuotaResetTimes(now time.Time) map[string]time.Time {
	if c == nil {
		return nil
	}
	return c.peekTelemetry().knownResetTimes(cmp.Or(now, c.now()))
}
func (c *BucketQuotaController) RollingBurnPctPerHr(bucketID string, window time.Duration, now time.Time) float64 {
	if c == nil {
		return 0
	}
	return c.peekTelemetry().rollingBurnPctPerHr(bucketID, window, cmp.Or(now, c.now()))
}
func (c *BucketQuotaController) LastQuotaPollAge(bucketID string, now time.Time) time.Duration {
	if c == nil {
		return 0
	}
	return c.peekTelemetry().lastPollAge(bucketID, cmp.Or(now, c.now()))
}
func (c *BucketQuotaController) FreezeFloorPct(bucketID string) (float64, bool) {
	return c.peekTelemetry().freezeFloorPct(bucketID)
}
func (c *BucketQuotaController) enqueueTelemetry(ev telemetryAsyncEvent) {
	c.peekTelemetry().enqueue(ev)
}
func (c *BucketQuotaController) RecordRoutingEvent(ev decisions.RoutingEvent) {
	c.enqueueTelemetry(telemetryAsyncEvent{kind: telemetryEvRouting, routing: &ev})
}
func (c *BucketQuotaController) RecordQuotaOvershoot(ov decisions.QuotaOvershoot) {
	c.enqueueTelemetry(telemetryAsyncEvent{kind: telemetryEvOvershoot, overshoot: &ov})
}
func (c *BucketQuotaController) RecordQuotaBurnTick(tick decisions.QuotaBurnTick) {
	c.enqueueTelemetry(telemetryAsyncEvent{kind: telemetryEvBurnTick, burn: &tick})
}
func (c *BucketQuotaController) RecordFariCandidate(cand decisions.FariCandidate) {
	c.enqueueTelemetry(telemetryAsyncEvent{kind: telemetryEvFariCandidate, fariCand: &cand})
}
func (c *BucketQuotaController) RecordQuota429Event(ev decisions.Quota429Event) {
	c.enqueueTelemetry(telemetryAsyncEvent{kind: telemetryEv429, ev429: &ev})
}

// ReconcileIdleQuotaCycles runs a bounded, metadata-only idle reconciliation pass
// when at least one tracked bucket's reset deadline has elapsed. Reconciled closes
// persist with EvidenceSource="reconcile" via RecordQuotaCycleSummaryIdempotent
// and NEVER invoke OnResetDetected (zero LLM calls, zero false wakes or retrains).
func (c *BucketQuotaController) ReconcileIdleQuotaCycles(ctx context.Context, now time.Time, minInterval time.Duration, probeFn func(context.Context) ([]lsclient.ModelInfo, error)) (QuotaIdleReconcileResult, error) {
	var res QuotaIdleReconcileResult
	if c == nil {
		return res, nil
	}
	t := c.ensureTelemetry()
	if t == nil {
		return res, nil
	}
	ctx, now = cmp.Or(ctx, context.Background()), cmp.Or(now, c.now()).UTC()
	if minInterval <= 0 {
		minInterval = defaultIdleReconcileInterval
	}
	res.PendingBuckets = t.overdueResetBuckets(now)
	t.mu.Lock()
	dec, dErr := telemetry.TryAppEvalReconcileDecision(int64(len(res.PendingBuckets)), probeFn != nil, !t.lastIdleReconcile.IsZero(), int64(now.Sub(t.lastIdleReconcile)), int64(minInterval))
	if dErr != nil || dec.Action != "probe" {
		t.mu.Unlock()
		res.SkippedCooldown = dec.Action == "cooldown"
		return res, nil
	}
	t.lastIdleReconcile = now
	t.mu.Unlock()
	res.Probed = true
	models, err := probeFn(ctx)
	if err != nil || len(models) == 0 {
		return res, err
	}
	res.ClosedBuckets = t.observeWithMode(now, aggregateModelBucketsWithProfile(models, now, currentCompiledProfile(), c.ModelProfile()), true)
	res.PendingBuckets = t.overdueResetBuckets(now)
	return res, t.flush(ctx)
}

func (c *BucketQuotaController) setIdleReconcileProbe(probeFn func(context.Context) ([]lsclient.ModelInfo, error), minInterval time.Duration) {
	if t := c.ensureTelemetry(); t != nil {
		t.mu.Lock()
		t.reconcileProbe, t.reconcileMinInterval = probeFn, minInterval
		t.mu.Unlock()
	}
}

func (c *BucketQuotaController) idleReconcileProbe() (fn func(context.Context) ([]lsclient.ModelInfo, error), iv time.Duration) {
	if t := c.peekTelemetry(); t != nil {
		t.mu.Lock()
		fn, iv = t.reconcileProbe, t.reconcileMinInterval
		t.mu.Unlock()
	}
	return fn, iv
}

func (c *BucketQuotaController) telemetryStore() *decisions.Store {
	if c == nil {
		return nil
	}
	if t := c.peekTelemetry(); t != nil {
		return t.store.Load()
	}
	return nil
}

// QuotaTelemetryHealth returns queue drop and store write-error health counters.
func (m *Manager) QuotaTelemetryHealth() QuotaTelemetryHealth {
	if m == nil {
		return QuotaTelemetryHealth{QueueCapacity: telemetryQueueCap}
	}
	h := m.bucketCtrl.QuotaTelemetryHealth()
	if !h.StoreAttached {
		if st := m.resolveTelemetryStore(); st != nil {
			h.StoreAttached, h.StoreWriteErrors = true, max(h.StoreWriteErrors, st.QuotaTelemetryStoreStats().WriteErrors)
		}
	}
	return h
}

func (m *Manager) resolveTelemetryStore() *decisions.Store {
	if m == nil {
		return nil
	}
	if st := m.bucketCtrl.telemetryStore(); st != nil {
		return st
	}
	if r := m.JevRunner(); r != nil {
		return r.Store()
	}
	return nil
}

// Pointer-containing fields precede scalar fields for GC efficiency.
type roleBurnConvSample struct {
	convID    string
	bucketID  string
	wtuWeight float64
	roleGroup uint8
	isWorking bool
}

// Pointer-containing fields precede scalar fields for GC efficiency.
type roleBurnMember struct {
	convID    string
	isRemote  bool
	isWorking bool
}

func usageHighWaterWithPresence(ut *UsageTracker, convID string) (lsclient.TokenUsage, bool) {
	if ut == nil || convID == "" {
		return lsclient.TokenUsage{}, false
	}
	ut.mu.Lock()
	entry, ok := ut.cache["conv:"+convID]
	ut.mu.Unlock()
	if !ok {
		return lsclient.TokenUsage{}, false
	}
	return entry.highWater, true
}

func classifyMemberRoleGroup(role string) uint8 {
	return cmp.Or(map[string]uint8{RoleCoordinator: telemetryRoleGroupCoordinator, RoleVerifier: telemetryRoleGroupVerifier}[strings.ToLower(strings.TrimSpace(role))], telemetryRoleGroupWorker)
}

func (m *Manager) resolveBucketUnitAndCapacity(bid string) (unit string, capacity float64) {
	if m != nil && m.bucketCtrl != nil && bid != "" {
		if st, ok := m.bucketCtrl.Status(bid); ok {
			unit, capacity = strings.TrimSpace(st.Unit), st.Capacity
		}
	}
	if (unit == "" || capacity <= 0) && bid != "" {
		if meta, ok := currentCompiledProfile().bucketMetaForID(bid); ok {
			unit = nonEmpty(unit, strings.TrimSpace(meta.Unit))
			if capacity <= 0 {
				capacity = meta.Capacity
			}
		}
	}
	if strings.EqualFold(nonEmpty(unit, inferUnitFromBucketID(bid)), "wtu") && bid != "" {
		return "WTU", capacity
	}
	return "calls", capacity
}

// SampleQuotaBurnAttribution snapshots active swarms' native-unit usage by role
// via m.usageTracker and m.bucketCtrl, separates pending vs executing members,
// records signed residual and invalidity reasons without blindly labeling every
// residual external, and persists the burn tick.
type burnAttributionInputs struct {
	members                                                      []roleBurnMember
	samples                                                      []roleBurnConvSample
	sampleIdx                                                    map[string]int
	allConvs                                                     map[string]struct{}
	workers, verifiers, coordinators, pending, executing, remote int
	missingUsageCounters                                         bool
}

func (m *Manager) collectBurnAttributionInputs(bid string) burnAttributionInputs {
	out := burnAttributionInputs{sampleIdx: make(map[string]int), allConvs: make(map[string]struct{})}
	for _, ls := range m.activeSwarmsSnapshot(nil, false) {
		ls.mu.RLock()
		if ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
			for _, mem := range ls.aggregate.Members() {
				if mem == nil || mem.State == MemberStateKilled {
					continue
				}
				cid := strings.TrimSpace(mem.ConversationID)
				if cid != "" {
					out.allConvs[cid] = struct{}{}
				}
				memBucket := strings.TrimSpace(mem.BucketID)
				if memBucket == "" && m.bucketCtrl != nil {
					memBucket = m.bucketCtrl.BucketForModel(nonEmpty(mem.ModelEnum, mem.ModelRequested), mem.ModelLabel)
				}
				if bid != "" && !strings.EqualFold(memBucket, bid) {
					continue
				}
				rg := classifyMemberRoleGroup(mem.Role)
				switch rg {
				case telemetryRoleGroupCoordinator:
					out.coordinators++
				case telemetryRoleGroupVerifier:
					out.verifiers++
				default:
					out.workers++
				}
				isRemote, isWorking := strings.EqualFold(strings.TrimSpace(mem.Transport), TransportComlink), mem.State == MemberStateWorking && !mem.WaitingExplicit
				if isWorking && cid != "" {
					out.executing++
				} else {
					out.pending++
				}
				if isRemote {
					out.remote++
				} else if cid == "" && isWorking {
					out.missingUsageCounters = true
				}
				out.members = append(out.members, roleBurnMember{convID: cid, isRemote: isRemote, isWorking: isWorking})
				if cid != "" && !isRemote {
					if idx, dup := out.sampleIdx[cid]; !dup {
						out.sampleIdx[cid] = len(out.samples)
						out.samples = append(out.samples, roleBurnConvSample{convID: cid, bucketID: nonEmpty(memBucket, bid), wtuWeight: ModelWTUWeight(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested), roleGroup: rg, isWorking: isWorking})
					} else if isWorking {
						out.samples[idx].isWorking = true
					}
				}
			}
		}
		ls.mu.RUnlock()
	}
	return out
}

type curBurnConvSnap struct {
	prev    roleBurnConvPrev
	hasSnap bool
}

func exchangeRoleBurnBaselines(tracker *quotaTelemetryTracker, samples []roleBurnConvSample, curSnaps map[string]curBurnConvSnap, allConvs map[string]struct{}) map[string]roleBurnConvPrev {
	prevSnaps := make(map[string]roleBurnConvPrev, len(samples))
	if tracker == nil {
		return prevSnaps
	}
	tracker.mu.Lock()
	hook := tracker.onBurnSampleAfterRead
	tracker.mu.Unlock()
	if hook != nil {
		hook()
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.roleBurnPrev == nil {
		tracker.roleBurnPrev = make(map[string]roleBurnConvPrev)
	}
	for _, s := range samples {
		if last, ok := tracker.roleBurnPrev[s.convID]; ok {
			prevSnaps[s.convID] = last
		}
		if cur := curSnaps[s.convID]; cur.hasSnap {
			tracker.roleBurnPrev[s.convID] = cur.prev
		} else {
			delete(tracker.roleBurnPrev, s.convID)
		}
	}
	if len(tracker.roleBurnPrev) > telemetryQueueCap {
		for k := range tracker.roleBurnPrev {
			if _, keep := allConvs[k]; !keep {
				delete(tracker.roleBurnPrev, k)
			}
		}
	}
	return prevSnaps
}

func (m *Manager) SampleQuotaBurnAttribution(ctx context.Context, bucketID string, remainingPct, totalDeltaPct, totalDeltaWTUEst float64) (decisions.QuotaBurnTick, error) {
	if m == nil {
		return decisions.QuotaBurnTick{}, errors.New("swarm: nil manager")
	}
	ctx = cmp.Or(ctx, context.Background())
	var tracker *quotaTelemetryTracker
	if tracker = m.bucketCtrl.ensureTelemetry(); tracker != nil {
		tracker.burnSampleMu.Lock()
		defer tracker.burnSampleMu.Unlock()
	}
	bid := strings.TrimSpace(bucketID)
	unit, capacity := m.resolveBucketUnitAndCapacity(bid)
	in, curSnaps := m.collectBurnAttributionInputs(bid), make(map[string]curBurnConvSnap)
	for _, s := range in.samples {
		hw, hasSnap := usageHighWaterWithPresence(m.usageTracker, s.convID)
		tokens, calls := convTotalTokens(hw), int64(max(0, hw.ModelCalls))
		bc, _ := telemetry.TryAppEvalBurnCounterValidity(hasSnap, tokens, calls)
		curSnaps[s.convID] = curBurnConvSnap{hasSnap: hasSnap, prev: roleBurnConvPrev{bucketID: s.bucketID, tokens: tokens, calls: calls, tokensValid: bc.TokensValid, callsValid: bc.CallsValid}}
	}
	prevSnaps := exchangeRoleBurnBaselines(tracker, in.samples, curSnaps, in.allConvs)
	f5Samples := make([]telemetry.F5BurnSampleIn, len(in.samples))
	for i, s := range in.samples {
		cur := curSnaps[s.convID]
		last, hasPrev := prevSnaps[s.convID]
		f5Samples[i] = telemetry.F5BurnSampleIn{
			ConvIdx: int64(i), HasSnap: cur.hasSnap, IsWorking: s.isWorking, HasPrev: hasPrev,
			CurTokens: cur.prev.tokens, PrevTokens: last.tokens, CurTokensValid: cur.prev.tokensValid, PrevTokensValid: last.tokensValid,
			CurCalls: uint64(max(int64(0), cur.prev.calls)), PrevCalls: uint64(max(int64(0), last.calls)),
			CurCallsValid: cur.prev.callsValid, PrevCallsValid: last.callsValid,
			BucketChanged: hasPrev && last.bucketID != "" && s.bucketID != "" && !strings.EqualFold(last.bucketID, s.bucketID),
			WtuWeight:     f5FiniteOrZero(s.wtuWeight), RoleGroup: int64(s.roleGroup),
		}
	}
	f5Members := make([]telemetry.F5BurnMemberIn, len(in.members))
	for i, mem := range in.members {
		idx := int64(-1)
		if si, ok := in.sampleIdx[mem.convID]; mem.convID != "" && ok {
			idx = int64(si)
		}
		f5Members[i] = telemetry.F5BurnMemberIn{IsRemote: mem.isRemote, HasConv: mem.convID != "", IsWorking: mem.isWorking, ConvIdx: idx}
	}
	attr, attrErr := telemetry.TryAppEvalBurnAttribution(telemetry.F5BurnAttributionIn{
		Unit: f5ClampUTF8(unit, 32), Capacity: f5FiniteOrZero(capacity), RemainingPct: f5FiniteOrZero(remainingPct),
		TotalDeltaPct: f5FiniteOrZero(totalDeltaPct), TotalDeltaWtuEst: f5FiniteOrZero(totalDeltaWTUEst),
		ActiveWorkers: int64(in.workers), ActiveVerifiers: int64(in.verifiers), ActiveCoordinators: int64(in.coordinators),
		RemoteMembers: int64(in.remote), MissingUsageInit: in.missingUsageCounters,
	}, f5Samples, f5Members)
	if attrErr != nil {
		return decisions.QuotaBurnTick{}, fmt.Errorf("telemetry attribution: %w", attrErr)
	}
	nowNs := m.bucketCtrl.now().UTC().UnixNano()
	tick := decisions.QuotaBurnTick{
		BucketID: bid, Unit: unit, InvalidityReason: attr.InvalidityReason, RemainingPct: remainingPct,
		TotalDeltaPct: totalDeltaPct, TotalDeltaWTUEst: totalDeltaWTUEst, NectereWorkerWTUDelta: attr.WorkerDelta,
		NectereVerifierWTUDelta: attr.VerifierDelta, NectereCoordinatorWTUDelta: attr.CoordinatorDelta,
		UnattributedExternalDelta: attr.Unattributed, KnownLocalDelta: attr.KnownLocalDelta,
		SignedResidual: attr.SignedResidual, CoveragePct: attr.CoveragePct, TsNs: nowNs, CreatedAtNs: nowNs,
		ActiveWorkers: in.workers, ActiveVerifiers: in.verifiers, ActiveCoordinators: in.coordinators,
		PendingMembers: in.pending, ExecutingMembers: in.executing,
	}
	if st := m.resolveTelemetryStore(); st != nil {
		if err := st.RecordQuotaBurnTick(ctx, tick); err != nil {
			return tick, err
		}
	}
	return tick, nil
}

// Record3POvershootIfBelowFloor records an async QuotaOvershoot telemetry event
// when bucketID is a 3P (anthropic) bucket whose current quota is at or below
// its freeze floor.
func (m *Manager) Record3POvershootIfBelowFloor(bucketID, family, modelID, origin, swarmID, taskName, memberName string, wtuEst float64) {
	if m == nil || m.bucketCtrl == nil {
		return
	}
	bid := strings.TrimSpace(bucketID)
	if bid == "" && strings.TrimSpace(modelID) != "" {
		bid = m.bucketCtrl.BucketForModel(modelID, "")
	}
	st, ok := m.bucketCtrl.Status(bid)
	if bid == "" || !ok {
		return
	}
	fam := nonEmpty(strings.TrimSpace(family), strings.ToLower(strings.TrimSpace(st.Family)))
	floorPct, knownFloor := m.bucketCtrl.FreezeFloorPct(bid)
	if !knownFloor {
		floorPct = DefaultHardQuotaFloorPct
		if Is3PQuotaFamily(fam) {
			floorPct = Verifier3PFloorPct()
		}
	}
	if elig, err := telemetry.TryAppEvalOvershootEligibility(fam != "", Is3PQuotaFamily(fam), st.QuotaKnown, f5FiniteOrZero(st.QuotaPct), f5FiniteOrZero(floorPct), st.Frozen); err != nil || !elig {
		return
	}
	now := m.bucketCtrl.now().UTC()
	m.bucketCtrl.RecordQuotaOvershoot(decisions.QuotaOvershoot{
		BucketID: bid, Family: fam, Origin: strings.TrimSpace(origin), SwarmID: strings.TrimSpace(swarmID),
		TaskName: strings.TrimSpace(taskName), MemberName: strings.TrimSpace(memberName), ModelID: strings.TrimSpace(modelID),
		BucketPct: st.QuotaPct, FreezeFloorPct: floorPct, StalePollAgeSec: m.bucketCtrl.LastQuotaPollAge(bid, now).Seconds(),
		WTUEst: max(0.0, wtuEst), CreatedAtNs: now.UnixNano(),
	})
}

// RecordRoutingDecisionTelemetry asynchronously persists a RoutingEvent
// derived from dec onto the Manager's BucketQuotaController telemetry tracker.
func (m *Manager) RecordRoutingDecisionTelemetry(swarmID, taskName, memberName, role, costTier, requested string, dec CascadeDecision, expID, arm string) {
	if m == nil || m.bucketCtrl == nil {
		return
	}
	bid, ref := strings.TrimSpace(dec.BucketID), cmp.Or(dec.Resolved.Enum, dec.Alias, requested)
	if bid == "" && ref != "" {
		bid = m.bucketCtrl.BucketForModel(ref, dec.Resolved.Label)
	}
	wtuWeight := dec.WTUWeight
	if wtuWeight <= 0 && ref != "" {
		wtuWeight = ModelWTUWeight(dec.Resolved.Label, dec.Resolved.Enum, ref)
	}
	m.bucketCtrl.RecordRoutingEvent(decisions.RoutingEvent{
		SwarmID: strings.TrimSpace(swarmID), TaskName: strings.TrimSpace(taskName), MemberName: strings.TrimSpace(memberName),
		Role: strings.TrimSpace(role), CostTier: strings.TrimSpace(costTier), RequestedModel: strings.TrimSpace(requested),
		ChosenModel: cmp.Or(dec.Alias, dec.Resolved.Enum, dec.Resolved.Label), BucketID: bid, BucketPct: dec.BucketPct,
		HoursToReset: dec.HoursToReset, TargetPacePct: dec.TargetPacePct, WTUWeight: wtuWeight, WTUAvoidedEst: dec.WTUAvoidedEst,
		Reason: nonEmpty(dec.TelemetryReason, dec.Operator), ExperimentID: strings.TrimSpace(expID), Arm: strings.TrimSpace(arm),
		CreatedAtNs: m.bucketCtrl.now().UTC().UnixNano(),
	})
}

func normalizeCooldownPoolKey(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func cooldownStatusFromEntry(e *poolCooldownEntry, now time.Time) PoolCooldownStatus {
	if e == nil {
		return PoolCooldownStatus{}
	}
	active := !e.cooldownUntil.IsZero() && now.UTC().Before(e.cooldownUntil.UTC())
	return PoolCooldownStatus{
		PoolID:             e.poolID,
		BucketID:           e.bucketID,
		Reason:             e.reason,
		RecordedAt:         e.recordedAt,
		CooldownUntil:      e.cooldownUntil,
		Backoff:            e.backoff,
		Strikes:            e.strikes,
		UsedDefaultBackoff: e.usedDefaultBackoff,
		Active:             active,
	}
}

func (t *quotaTelemetryTracker) setPoolCooldown(poolID, bucketID string, until time.Time, backoff time.Duration, reason string, usedDefault bool, strikes int, now time.Time) PoolCooldownStatus {
	if t == nil {
		return PoolCooldownStatus{}
	}
	now = cmp.Or(now, time.Now()).UTC()
	until = until.UTC()
	pKey := normalizeCooldownPoolKey(poolID)
	bKey := normalizeCooldownPoolKey(bucketID)
	canon := cmp.Or(bKey, pKey)
	if canon == "" || until.IsZero() {
		return PoolCooldownStatus{}
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.poolCooldowns == nil {
		t.poolCooldowns = make(map[string]*poolCooldownEntry)
	}
	// Prune expired entries opportunistically so long-lived coordinators stay bounded.
	for k, existing := range t.poolCooldowns {
		if existing == nil || !now.Before(existing.cooldownUntil.UTC()) {
			delete(t.poolCooldowns, k)
		}
	}
	prev := t.poolCooldowns[canon]
	if prev == nil && pKey != "" {
		prev = t.poolCooldowns[pKey]
	}
	nextStrikes := max(1, strikes)
	effUntil := until
	effBackoff := backoff
	if prev != nil && now.Before(prev.cooldownUntil.UTC()) {
		nextStrikes = max(nextStrikes, prev.strikes+1)
		if prev.cooldownUntil.UTC().After(effUntil) {
			effUntil = prev.cooldownUntil.UTC()
		}
		if prev.backoff > effBackoff && effUntil.Equal(prev.cooldownUntil.UTC()) {
			effBackoff = prev.backoff
		}
	}
	entry := &poolCooldownEntry{
		poolID:             cmp.Or(pKey, canon),
		bucketID:           bKey,
		reason:             strings.TrimSpace(reason),
		recordedAt:         now,
		cooldownUntil:      effUntil,
		backoff:            effBackoff,
		strikes:            nextStrikes,
		usedDefaultBackoff: usedDefault,
	}
	t.poolCooldowns[canon] = entry
	if pKey != "" && pKey != canon {
		t.poolCooldowns[pKey] = entry
	}
	if bKey != "" && bKey != canon {
		t.poolCooldowns[bKey] = entry
	}
	return cooldownStatusFromEntry(entry, now)
}

func (t *quotaTelemetryTracker) clearPoolCooldown(keys ...string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	for _, raw := range keys {
		if k := normalizeCooldownPoolKey(raw); k != "" {
			delete(t.poolCooldowns, k)
		}
	}
	t.mu.Unlock()
}

func (t *quotaTelemetryTracker) priorCooldownStrikes(now time.Time, keys ...string) int {
	if t == nil {
		return 0
	}
	now = cmp.Or(now, time.Now()).UTC()
	t.mu.Lock()
	defer t.mu.Unlock()
	best := 0
	for _, raw := range keys {
		k := normalizeCooldownPoolKey(raw)
		if k == "" {
			continue
		}
		if entry := t.poolCooldowns[k]; entry != nil && now.Before(entry.cooldownUntil.UTC()) {
			if entry.strikes > best {
				best = entry.strikes
			}
		}
	}
	return best
}

func (t *quotaTelemetryTracker) poolCooldownStatus(now time.Time, keys ...string) (PoolCooldownStatus, bool) {
	if t == nil {
		return PoolCooldownStatus{}, false
	}
	now = cmp.Or(now, time.Now()).UTC()
	t.mu.Lock()
	defer t.mu.Unlock()
	var latest *poolCooldownEntry
	for _, raw := range keys {
		k := normalizeCooldownPoolKey(raw)
		if k == "" {
			continue
		}
		entry := t.poolCooldowns[k]
		if entry == nil {
			continue
		}
		if !now.Before(entry.cooldownUntil.UTC()) {
			delete(t.poolCooldowns, k)
			continue
		}
		if latest == nil || entry.cooldownUntil.After(latest.cooldownUntil) {
			latest = entry
		}
	}
	if latest == nil {
		return PoolCooldownStatus{}, false
	}
	st := cooldownStatusFromEntry(latest, now)
	return st, st.Active
}

func (t *quotaTelemetryTracker) allPoolCooldowns(now time.Time) map[string]PoolCooldownStatus {
	out := make(map[string]PoolCooldownStatus)
	if t == nil {
		return out
	}
	now = cmp.Or(now, time.Now()).UTC()
	t.mu.Lock()
	for k, entry := range t.poolCooldowns {
		if entry == nil || !now.Before(entry.cooldownUntil.UTC()) {
			delete(t.poolCooldowns, k)
			continue
		}
		canon := cmp.Or(entry.bucketID, entry.poolID, k)
		if _, exists := out[canon]; !exists {
			out[canon] = cooldownStatusFromEntry(entry, now)
		}
	}
	t.mu.Unlock()
	return out
}
