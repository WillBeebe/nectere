package swarm

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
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

type burnUnitEval uint8

const (
	burnUnitOK burnUnitEval = iota
	burnUnitMissingCounter
	burnUnitBucketSwitchGap
	burnUnitCounterReset
)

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
	w := &telemetryAsyncWorker{
		tracker: tracker, events: make(chan telemetryAsyncEvent, telemetryQueueCap),
		stopCh: make(chan struct{}), doneCh: make(chan struct{}),
	}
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
	ev := telemetryAsyncEvent{kind: telemetryEvBarrier, barrier: ack}
	select {
	case w.events <- ev:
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
		if ev.routing != nil {
			writeErr = st.RecordRoutingEvent(ctx, *ev.routing)
		}
	case telemetryEvOvershoot:
		if ev.overshoot != nil {
			writeErr = st.RecordQuotaOvershoot(ctx, *ev.overshoot)
		}
	case telemetryEvCycle:
		if ev.cycle != nil {
			_, writeErr = st.RecordQuotaCycleSummaryIdempotent(ctx, *ev.cycle)
		}
	case telemetryEvCycleCursor:
		if ev.cursor != nil {
			writeErr = st.UpsertQuotaCycleCursor(ctx, *ev.cursor)
		}
	case telemetryEvBurnTick:
		if ev.burn != nil {
			writeErr = st.RecordQuotaBurnTick(ctx, *ev.burn)
		}
	case telemetryEvFariCandidate:
		if ev.fariCand != nil {
			writeErr = st.RecordFariCandidate(ctx, *ev.fariCand)
		}
	case telemetryEv429:
		if ev.ev429 != nil {
			writeErr = st.RecordQuota429Event(ctx, *ev.ev429)
		}
	}
	if writeErr != nil {
		w.tracker.writeErrors.Add(1)
	}
}

// quotaTelemetryTracker maintains in-memory per-bucket quota sample rings and
// cycle accumulators and dispatches SQLite writes asynchronously off locks.
// Pointer-containing fields precede scalar fields for GC efficiency.
type quotaTelemetryTracker struct {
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
		buckets:      make(map[string]*telemetryBucketState),
		roleBurnPrev: make(map[string]roleBurnConvPrev),
		scopeKey:     "default",
	}
}

func nsToUTCTime(ns int64) time.Time {
	if ns <= 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

func (t *quotaTelemetryTracker) effectiveScopeKeyLocked() string {
	if sk := strings.TrimSpace(t.scopeKey); sk != "" {
		return sk
	}
	return "default"
}

func (t *quotaTelemetryTracker) setScopeKey(scopeKey string) {
	if t == nil {
		return
	}
	sk := strings.TrimSpace(scopeKey)
	if sk == "" {
		sk = "default"
	}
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
			b = &telemetryBucketState{
				prevRem: -1,
			}
			t.buckets[bid] = b
		}
		if cur.LastClosedResetNs > b.lastClosedResetNs {
			b.lastClosedResetNs = cur.LastClosedResetNs
			if cur.LastClosedEpochKey != "" {
				b.lastClosedEpochKey = cur.LastClosedEpochKey
			}
		} else if cur.LastClosedEpochKey != "" && b.lastClosedEpochKey == "" {
			b.lastClosedEpochKey = cur.LastClosedEpochKey
		}
		if b.reliableAnchor.Known && !b.reliableAnchor.ObservedAt.IsZero() &&
			(cur.LastObservedNs <= 0 || cur.LastObservedNs <= b.reliableAnchor.ObservedAt.UnixNano()) {
			continue
		}
		// Never hydrate a placeholder 0%/zero-reset anchor created solely by
		// RecordQuotaCycleSummaryIdempotent prior to UpsertQuotaCycleCursor.
		closedPlaceholder := cur.LastClosedEpochKey != "" &&
			cur.LastReliableResetNs == 0 &&
			cur.LastProviderEpoch == "" &&
			cur.LastReliableRemPct == 0
		if !closedPlaceholder && (cur.LastReliableResetNs > 0 || cur.LastObservedNs > 0 || cur.LastProviderEpoch != "") {
			anchor := placement.QuotaWindowAnchor{
				ResetAt:         nsToUTCTime(cur.LastReliableResetNs),
				ObservedAt:      nsToUTCTime(cur.LastObservedNs),
				ProviderEpochID: cur.LastProviderEpoch,
				RemPct:          cur.LastReliableRemPct,
				Known:           true,
			}
			b.reliableAnchor = anchor
			b.prevRem = cur.LastReliableRemPct
			b.prevResetAt = anchor.ResetAt
			if !anchor.ObservedAt.IsZero() {
				b.prevTs = anchor.ObservedAt
				if b.cycleStart.IsZero() {
					b.cycleStart = anchor.ObservedAt
				}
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
	t.workerMu.Lock()
	w := t.worker
	t.worker = nil
	t.workerMu.Unlock()
	if w != nil {
		w.stop()
	}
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
	t.workerMu.Lock()
	w := t.worker
	var depth int
	running := false
	if w != nil && !w.closed.Load() {
		running = true
		depth = len(w.events)
	}
	t.workerMu.Unlock()

	return QuotaTelemetryHealth{
		QueueDrops:       t.dropped.Load(),
		StoreWriteErrors: max(t.writeErrors.Load(), storeErrs),
		QueueDepth:       depth,
		QueueCapacity:    telemetryQueueCap,
		StoreAttached:    st != nil,
		WorkerRunning:    running,
	}
}

func (t *quotaTelemetryTracker) flush(ctx context.Context) error {
	if t == nil {
		return nil
	}
	t.workerMu.Lock()
	w := t.worker
	t.workerMu.Unlock()
	if w == nil {
		return nil
	}
	return w.flush(ctx)
}

func (t *quotaTelemetryTracker) setQuotaResetCallbacks(onResetAt func(string, time.Time), onResetDetected func(string, decisions.QuotaCycleSummary)) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.onResetAt, t.onResetDetected = onResetAt, onResetDetected
	t.mu.Unlock()
}

func (t *quotaTelemetryTracker) knownResetTimes(now time.Time) map[string]time.Time {
	if t == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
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
	t.workerMu.Lock()
	w := t.worker
	t.worker = nil
	t.workerMu.Unlock()
	if w != nil {
		w.stop()
	}
	t.store.Store(nil)
}

func (t *quotaTelemetryTracker) enqueue(ev telemetryAsyncEvent) {
	if t == nil || t.closed.Load() || t.store.Load() == nil {
		return
	}
	t.workerMu.Lock()
	w := t.worker
	t.workerMu.Unlock()
	if w != nil {
		w.enqueue(ev)
	}
}

func pruneTelemetrySamples(samples []quotaSample, cutoff time.Time) []quotaSample {
	drop := 0
	for drop < len(samples) && samples[drop].Ts.Before(cutoff) {
		drop++
	}
	if drop > 0 {
		samples = samples[drop:]
	}
	if len(samples) > maxTelemetrySamplesPerBucket {
		samples = samples[len(samples)-maxTelemetrySamplesPerBucket:]
	}
	if len(samples) > 0 && cap(samples) > 2*maxTelemetrySamplesPerBucket {
		compacted := make([]quotaSample, len(samples))
		copy(compacted, samples)
		return compacted
	}
	return samples
}

func burnedPctInWindow(samples []quotaSample, startBound, endBound time.Time) (float64, time.Duration) {
	if len(samples) < 2 || !endBound.After(startBound) {
		return 0, 0
	}
	var burned float64
	var covered time.Duration
	for i := 1; i < len(samples); i++ {
		prev, cur := samples[i-1], samples[i]
		stepDur := cur.Ts.Sub(prev.Ts)
		if stepDur <= 0 {
			continue
		}
		if cur.Ts.Before(startBound) || !prev.Ts.Before(endBound) {
			continue
		}
		if cur.RemPct-prev.RemPct >= quotaResetJumpThresholdPct {
			continue
		}
		if !prev.ResetAt.IsZero() && !cur.ResetAt.IsZero() && cur.ResetAt.Sub(prev.ResetAt) >= time.Hour {
			continue
		}
		ovStart := maxTime(prev.Ts, startBound)
		ovEnd := cur.Ts
		if endBound.Before(ovEnd) {
			ovEnd = endBound
		}
		ovDur := ovEnd.Sub(ovStart)
		if ovDur <= 0 {
			continue
		}
		covered += ovDur
		if prev.RemPct > cur.RemPct {
			frac := float64(ovDur) / float64(stepDur)
			burned += (prev.RemPct - cur.RemPct) * frac
		}
	}
	return burned, covered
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
	if now.IsZero() {
		now = time.Now()
	}
	var (
		cycles        []*decisions.QuotaCycleSummary
		cursors       []*decisions.QuotaCycleCursor
		resetAtEvents []quotaResetAtEvent
		closedBuckets []string
	)

	t.mu.Lock()
	if t.buckets == nil {
		t.buckets = make(map[string]*telemetryBucketState, len(agg.byBucket))
	}
	scopeKey := t.effectiveScopeKeyLocked()
	retentionCutoff := now.Add(-telemetrySampleRetention)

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
		if fam := strings.ToLower(strings.TrimSpace(bv.meta.Family)); fam != "" {
			b.family = fam
		}
		if u := strings.TrimSpace(bv.meta.Unit); u != "" {
			b.unit = u
		} else if b.unit == "" {
			b.unit = inferUnitFromBucketID(bid)
		}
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

		periodHours := placement.ResolveWindowHours(bv.meta.Window)
		period := time.Duration(periodHours * float64(time.Hour))
		if b.reliableAnchor.Known {
			if !b.reliableAnchor.ObservedAt.IsZero() && now.Before(b.reliableAnchor.ObservedAt) {
				continue
			}
			skewTol := min(15*time.Minute, period/8)
			if !b.reliableAnchor.ResetAt.IsZero() && !raw.resetAt.IsZero() && raw.resetAt.Sub(b.reliableAnchor.ResetAt) < -skewTol {
				continue
			}
		}

		if !bv.resetAt.IsZero() && bv.resetAt.After(now) && !bv.resetAt.Equal(b.lastArmedResetAt) {
			resetAtEvents = append(resetAtEvents, quotaResetAtEvent{resetAt: bv.resetAt.UTC(), bucketID: bid})
			b.lastArmedResetAt = bv.resetAt.UTC()
		}

		softFam := b.family
		if bv.meta.Has3PFamily() {
			softFam = "anthropic"
		}
		softFloor := SoftQuotaFloorPctForFamily(softFam)
		remPct := raw.quotaPct
		soft := bv.frozen || (!raw.expired && raw.quotaKnown && remPct <= softFloor)
		frozen := bv.frozen

		sample := placement.QuotaWindowSample{ResetAt: raw.resetAt, ObservedAt: now, RemPct: remPct, Known: raw.quotaKnown, Expired: raw.expired}
		rollover := placement.ClassifyQuotaWindow(scopeKey, bid, b.reliableAnchor, sample, period, now)
		resetDetected := rollover.Confirmed || rollover.Partial || rollover.Provisional

		if rollover.Pending {
			continue
		}

		if !b.prevTs.IsZero() {
			endTs := now
			if resetDetected && !rollover.PrevResetAt.IsZero() && rollover.PrevResetAt.After(b.prevTs) && rollover.PrevResetAt.Before(now) {
				endTs = rollover.PrevResetAt
			} else if resetDetected && !b.prevResetAt.IsZero() && b.prevResetAt.After(b.prevTs) && b.prevResetAt.Before(now) {
				endTs = b.prevResetAt
			}
			if dt := endTs.Sub(b.prevTs); dt > 0 {
				if dt <= telemetryMaxCoveredStep {
					b.coveredDur += dt
				}
				if b.prevSoft {
					b.minutesSoft += dt.Minutes()
				}
				if b.prevFrozen {
					b.minutesFrozen += dt.Minutes()
				}
				if !resetDetected && !bv.expired && !bv.resetAt.IsZero() {
					hoursLeft := placement.ClampUrgencyHorizonHours(bv.resetAt, now)
					targetPace := placement.TargetPaceRemainingPct(bv.freezeFloorPct, hoursLeft, periodHours, telemetryDefaultPaceSlackPct)
					b.paceAreaError += math.Abs(remPct-targetPace) * dt.Hours()
				}
			}
		}

		if resetDetected {
			var prevResetNs int64
			if !rollover.PrevResetAt.IsZero() {
				prevResetNs = rollover.PrevResetAt.UTC().UnixNano()
			}
			epochKey := strings.TrimSpace(rollover.PreviousEpochKey)
			alreadyClosed := (b.lastClosedEpochKey != "" && epochKey != "" && b.lastClosedEpochKey == epochKey) ||
				(prevResetNs > 0 && b.lastClosedResetNs > 0 && prevResetNs <= b.lastClosedResetNs)

			if !alreadyClosed {
				timeToFloor := -1.0
				if b.hitFloor && !b.firstFloorAt.IsZero() && !b.cycleStart.IsZero() {
					timeToFloor = max(0.0, b.firstFloorAt.Sub(b.cycleStart).Hours())
				}
				nowNs := now.UTC().UnixNano()
				obsRolloverNs := nowNs
				if !rollover.ObservedRolloverAt.IsZero() {
					obsRolloverNs = rollover.ObservedRolloverAt.UTC().UnixNano()
				}
				sampleAgeSec := 0.0
				if !b.prevTs.IsZero() {
					sampleAgeSec = max(0.0, now.Sub(b.prevTs).Seconds())
				}
				coveragePct := 0.0
				totalWindowHrs := periodHours * float64(max(1, rollover.SkippedEpochs+1))
				if totalWindowHrs > 0 && b.coveredDur > 0 {
					coveragePct = min(100.0, (b.coveredDur.Hours()/totalWindowHrs)*100.0)
				}
				evidence := rollover.EvidenceSource
				if reconcile {
					evidence = "reconcile"
				}
				cycles = append(cycles, &decisions.QuotaCycleSummary{
					BucketID:             bid,
					Family:               b.family,
					ScopeKey:             scopeKey,
					CycleStartNs:         b.cycleStart.UTC().UnixNano(),
					CycleEndNs:           nowNs,
					PrevResetAtNs:        prevResetNs,
					ObservedRolloverNs:   obsRolloverNs,
					EvidenceSource:       evidence,
					Confidence:           rollover.Confidence,
					Unit:                 b.unit,
					Capacity:             b.capacity,
					CoveragePct:          coveragePct,
					SampleAgeSec:         sampleAgeSec,
					EpochKey:             epochKey,
					SkippedEpochs:        rollover.SkippedEpochs,
					ExpiredUnusedPct:     max(0.0, rollover.ExpiredUnusedPct),
					ResetToPct:           rollover.ResetToPct,
					MinutesAtOrBelowSoft: b.minutesSoft,
					MinutesFrozen:        b.minutesFrozen,
					Peak5mBurnPct:        b.peak5mBurnPct,
					Peak1hBurnPct:        b.peak1hBurnPct,
					TimeToFirstFloorHr:   timeToFloor,
					PaceAreaError:        b.paceAreaError,
					SampleCount:          b.sampleCount,
					CreatedAtNs:          nowNs,
				})
				b.lastClosedEpochKey = epochKey
				if prevResetNs > b.lastClosedResetNs {
					b.lastClosedResetNs = prevResetNs
				}
				closedBuckets = append(closedBuckets, bid)
			}

			resetBucketCycleLocked(b, now)
		}

		b.samples = append(b.samples, quotaSample{Ts: now, ResetAt: raw.resetAt, Family: b.family, RemPct: remPct, FloorPct: bv.freezeFloorPct, Soft: soft, Frozen: frozen})
		b.samples = pruneTelemetrySamples(b.samples, retentionCutoff)
		b.sampleCount++

		if !b.hitFloor && frozen {
			b.hitFloor, b.firstFloorAt = true, now
		}

		if burn5m, _ := burnedPctInWindow(b.samples, maxTime(b.cycleStart, now.Add(-telemetryPeak5mBurnWindow)), now); burn5m > b.peak5mBurnPct {
			b.peak5mBurnPct = burn5m
		}
		if burn1h, _ := burnedPctInWindow(b.samples, maxTime(b.cycleStart, now.Add(-telemetryPeak1hBurnWindow)), now); burn1h > b.peak1hBurnPct {
			b.peak1hBurnPct = burn1h
		}

		b.prevRem, b.prevTs, b.prevSoft, b.prevFrozen, b.prevResetAt = remPct, now, soft, frozen, raw.resetAt
		if b.cycleStart.IsZero() {
			b.cycleStart = now
		}

		if !raw.expired && raw.quotaKnown {
			b.reliableAnchor = placement.QuotaWindowAnchor{ResetAt: raw.resetAt, ObservedAt: now, RemPct: remPct, Known: true}
			var relResetNs int64
			if !raw.resetAt.IsZero() {
				relResetNs = raw.resetAt.UTC().UnixNano()
			}
			nowNs := now.UTC().UnixNano()
			cursors = append(cursors, &decisions.QuotaCycleCursor{
				ScopeKey: scopeKey, BucketID: bid, LastClosedEpochKey: b.lastClosedEpochKey, LastClosedResetNs: b.lastClosedResetNs,
				LastReliableRemPct: remPct, LastReliableResetNs: relResetNs, LastObservedNs: nowNs, UpdatedAtNs: nowNs,
			})
		}
	}
	onResetAt, onResetDetected := t.onResetAt, t.onResetDetected
	t.mu.Unlock()

	for _, cs := range cycles {
		t.enqueue(telemetryAsyncEvent{kind: telemetryEvCycle, cycle: cs})
	}
	for _, cur := range cursors {
		t.enqueue(telemetryAsyncEvent{kind: telemetryEvCycleCursor, cursor: cur})
	}
	// Deliver reset callbacks strictly outside t.mu. Reconciled/imported closes
	// NEVER invoke onResetDetected so idle reconciliation never fires spurious
	// wakes or retrains. Live observations keep onResetDetected before onResetAt
	// so cycle completion coalesces before arming the next cycle's future timer.
	if !reconcile && onResetDetected != nil {
		for _, cs := range cycles {
			if cs != nil {
				onResetDetected(cs.BucketID, *cs)
			}
		}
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
	for bid, b := range t.buckets {
		if b == nil || !b.reliableAnchor.Known || b.reliableAnchor.ResetAt.IsZero() {
			continue
		}
		resetNs := b.reliableAnchor.ResetAt.UTC().UnixNano()
		if !now.Before(b.reliableAnchor.ResetAt) && (b.lastClosedResetNs <= 0 || resetNs > b.lastClosedResetNs) {
			overdue = append(overdue, bid)
		}
	}
	t.mu.Unlock()
	slices.Sort(overdue)
	return overdue
}

func (t *quotaTelemetryTracker) rollingBurnPctPerHr(bucketID string, window time.Duration, now time.Time) float64 {
	if t == nil || window <= 0 {
		return 0
	}
	bid := strings.TrimSpace(bucketID)
	if bid == "" {
		return 0
	}
	t.mu.Lock()
	b := t.buckets[bid]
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
	if t == nil {
		return 0
	}
	bid := strings.TrimSpace(bucketID)
	if bid == "" {
		return 0
	}
	t.mu.Lock()
	b := t.buckets[bid]
	if b == nil || b.lastPollAt.IsZero() {
		t.mu.Unlock()
		return 0
	}
	last := b.lastPollAt
	t.mu.Unlock()
	if now.IsZero() {
		now = time.Now()
	}
	if age := now.Sub(last); age > 0 {
		return age
	}
	return 0
}

func (t *quotaTelemetryTracker) freezeFloorPct(bucketID string) (float64, bool) {
	if t == nil {
		return 0, false
	}
	bid := strings.TrimSpace(bucketID)
	if bid == "" {
		return 0, false
	}
	t.mu.Lock()
	b := t.buckets[bid]
	if b == nil || !b.hasFloor {
		t.mu.Unlock()
		return 0, false
	}
	floor := b.floorPct
	t.mu.Unlock()
	return floor, true
}

func (c *BucketQuotaController) getTelemetry() *quotaTelemetryTracker {
	if c == nil {
		return nil
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	return t
}

// SetTelemetryStore attaches or clears the SQLite store used for async quota telemetry persistence.
func (c *BucketQuotaController) SetTelemetryStore(s *decisions.Store) {
	if c != nil {
		c.ensureTelemetry().setStore(s)
	}
}

// SetTelemetryScopeKey configures scope_key for cycle cursors and hydrates saved cursors when attached.
func (c *BucketQuotaController) SetTelemetryScopeKey(scopeKey string) {
	if c != nil {
		c.ensureTelemetry().setScopeKey(scopeKey)
	}
}

// QuotaTelemetryHealth returns async queue depth, dropped events, and SQLite write errors.
func (c *BucketQuotaController) QuotaTelemetryHealth() QuotaTelemetryHealth {
	return c.getTelemetry().health()
}

// SetQuotaResetCallbacks registers callbacks invoked off-lock on future resetAt updates and live rollovers.
func (c *BucketQuotaController) SetQuotaResetCallbacks(onResetAt func(string, time.Time), onResetDetected func(string, decisions.QuotaCycleSummary)) {
	if c != nil {
		c.ensureTelemetry().setQuotaResetCallbacks(onResetAt, onResetDetected)
	}
}

// KnownQuotaResetTimes returns a snapshot of currently known future resetAt timestamps by bucket ID.
func (c *BucketQuotaController) KnownQuotaResetTimes(now time.Time) map[string]time.Time {
	if c == nil {
		return nil
	}
	if now.IsZero() {
		now = c.now()
	}
	return c.getTelemetry().knownResetTimes(now)
}

// FlushTelemetry blocks until previously enqueued async telemetry writes complete or ctx cancels.
func (c *BucketQuotaController) FlushTelemetry(ctx context.Context) error {
	return c.getTelemetry().flush(ctx)
}

// CloseTelemetry drains and stops the async telemetry worker if running.
func (c *BucketQuotaController) CloseTelemetry() { c.getTelemetry().close() }

// RollingBurnPctPerHr returns observed remaining-percentage burn rate (%/hr) for bucketID over window.
func (c *BucketQuotaController) RollingBurnPctPerHr(bucketID string, window time.Duration, now time.Time) float64 {
	if c == nil {
		return 0
	}
	if now.IsZero() {
		now = c.now()
	}
	return c.getTelemetry().rollingBurnPctPerHr(bucketID, window, now)
}

// LastQuotaPollAge returns how long ago bucketID was last observed, or 0 if unknown.
func (c *BucketQuotaController) LastQuotaPollAge(bucketID string, now time.Time) time.Duration {
	if c == nil {
		return 0
	}
	if now.IsZero() {
		now = c.now()
	}
	return c.getTelemetry().lastPollAge(bucketID, now)
}

// FreezeFloorPct returns the most recently observed freeze floor percentage for bucketID.
func (c *BucketQuotaController) FreezeFloorPct(bucketID string) (float64, bool) {
	return c.getTelemetry().freezeFloorPct(bucketID)
}

func (c *BucketQuotaController) enqueueTelemetry(ev telemetryAsyncEvent) {
	if t := c.getTelemetry(); t != nil {
		t.enqueue(ev)
	}
}

// RecordRoutingEvent asynchronously enqueues ev for SQLite persistence.
func (c *BucketQuotaController) RecordRoutingEvent(ev decisions.RoutingEvent) {
	c.enqueueTelemetry(telemetryAsyncEvent{kind: telemetryEvRouting, routing: &ev})
}

// RecordQuotaOvershoot asynchronously enqueues ov for SQLite persistence.
func (c *BucketQuotaController) RecordQuotaOvershoot(ov decisions.QuotaOvershoot) {
	c.enqueueTelemetry(telemetryAsyncEvent{kind: telemetryEvOvershoot, overshoot: &ov})
}

// RecordQuotaBurnTick asynchronously enqueues tick for SQLite persistence.
func (c *BucketQuotaController) RecordQuotaBurnTick(tick decisions.QuotaBurnTick) {
	c.enqueueTelemetry(telemetryAsyncEvent{kind: telemetryEvBurnTick, burn: &tick})
}

// RecordFariCandidate asynchronously enqueues cand for SQLite persistence.
func (c *BucketQuotaController) RecordFariCandidate(cand decisions.FariCandidate) {
	c.enqueueTelemetry(telemetryAsyncEvent{kind: telemetryEvFariCandidate, fariCand: &cand})
}

// RecordQuota429Event asynchronously enqueues ev into jev_quota_429_events.
func (c *BucketQuotaController) RecordQuota429Event(ev decisions.Quota429Event) {
	c.enqueueTelemetry(telemetryAsyncEvent{kind: telemetryEv429, ev429: &ev})
}

// ReconcileIdleQuotaCycles runs a bounded, metadata-only idle reconciliation pass
// when at least one tracked bucket's reset deadline has elapsed. Reconciled closes
// persist with EvidenceSource="reconcile" via RecordQuotaCycleSummaryIdempotent
// and NEVER invoke OnResetDetected (zero LLM calls, zero false wakes or retrains).
func (c *BucketQuotaController) ReconcileIdleQuotaCycles(
	ctx context.Context,
	now time.Time,
	minInterval time.Duration,
	probeFn func(context.Context) ([]lsclient.ModelInfo, error),
) (QuotaIdleReconcileResult, error) {
	var res QuotaIdleReconcileResult
	if c == nil {
		return res, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if now.IsZero() {
		now = c.now().UTC()
	} else {
		now = now.UTC()
	}
	if minInterval <= 0 {
		minInterval = defaultIdleReconcileInterval
	}
	t := c.ensureTelemetry()
	if t == nil {
		return res, nil
	}
	overdue := t.overdueResetBuckets(now)
	res.PendingBuckets = overdue
	if len(overdue) == 0 || probeFn == nil {
		return res, nil
	}
	t.mu.Lock()
	if !t.lastIdleReconcile.IsZero() && now.Sub(t.lastIdleReconcile) < minInterval {
		t.mu.Unlock()
		res.SkippedCooldown = true
		return res, nil
	}
	t.lastIdleReconcile = now
	t.mu.Unlock()
	res.Probed = true
	models, err := probeFn(ctx)
	if err != nil || len(models) == 0 {
		return res, err
	}
	agg := aggregateModelBucketsWithProfile(models, now, currentCompiledProfile(), c.ModelProfile())
	res.ClosedBuckets = t.observeWithMode(now, agg, true)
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

func (c *BucketQuotaController) idleReconcileProbe() (func(context.Context) ([]lsclient.ModelInfo, error), time.Duration) {
	t := c.getTelemetry()
	if t == nil {
		return nil, 0
	}
	t.mu.Lock()
	fn, iv := t.reconcileProbe, t.reconcileMinInterval
	t.mu.Unlock()
	return fn, iv
}

func (c *BucketQuotaController) telemetryStore() *decisions.Store {
	if t := c.getTelemetry(); t != nil {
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
			h.StoreAttached = true
			h.StoreWriteErrors = max(h.StoreWriteErrors, st.QuotaTelemetryStoreStats().WriteErrors)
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

func evalRoleBurnUnitDelta(curVal, prevVal uint64, curValid, hasPrev, prevValid, bucketChanged bool) (uint64, burnUnitEval) {
	if !curValid {
		return 0, burnUnitMissingCounter
	}
	if !hasPrev || !prevValid {
		if curVal == 0 {
			return 0, burnUnitOK
		}
		return 0, burnUnitMissingCounter
	}
	if curVal < prevVal {
		return 0, burnUnitCounterReset
	}
	if bucketChanged {
		if curVal == prevVal {
			return 0, burnUnitOK
		}
		return 0, burnUnitBucketSwitchGap
	}
	return curVal - prevVal, burnUnitOK
}

func classifyMemberRoleGroup(role string) uint8 {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleCoordinator:
		return telemetryRoleGroupCoordinator
	case RoleVerifier:
		return telemetryRoleGroupVerifier
	default:
		return telemetryRoleGroupWorker
	}
}

func (m *Manager) resolveBucketUnitAndCapacity(bid string) (unit string, capacity float64) {
	if m != nil && m.bucketCtrl != nil && bid != "" {
		if st, ok := m.bucketCtrl.Status(bid); ok {
			unit = strings.TrimSpace(st.Unit)
			capacity = st.Capacity
		}
	}
	if (unit == "" || capacity <= 0) && bid != "" {
		if meta, ok := currentCompiledProfile().bucketMetaForID(bid); ok {
			if unit == "" {
				unit = strings.TrimSpace(meta.Unit)
			}
			if capacity <= 0 {
				capacity = meta.Capacity
			}
		}
	}
	if unit == "" && bid != "" {
		unit = inferUnitFromBucketID(bid)
	}
	if strings.EqualFold(unit, "wtu") {
		return "WTU", capacity
	}
	return "calls", capacity
}

// SampleQuotaBurnAttribution snapshots active swarms' native-unit usage by role
// via m.usageTracker and m.bucketCtrl, separates pending vs executing members,
// records signed residual and invalidity reasons without blindly labeling every
// residual external, and persists the burn tick.
func (m *Manager) SampleQuotaBurnAttribution(ctx context.Context, bucketID string, remainingPct, totalDeltaPct, totalDeltaWTUEst float64) (decisions.QuotaBurnTick, error) {
	if m == nil {
		return decisions.QuotaBurnTick{}, errors.New("swarm: nil manager")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Serialize sampling through baseline commit (and store persistence) so
	// concurrent ticks cannot observe out-of-order UsageTracker updates and
	// overwrite a newer baseline or double-credit deltas.
	var tracker *quotaTelemetryTracker
	if m.bucketCtrl != nil {
		tracker = m.bucketCtrl.ensureTelemetry()
	}
	if tracker != nil {
		tracker.burnSampleMu.Lock()
		defer tracker.burnSampleMu.Unlock()
	}
	bid := strings.TrimSpace(bucketID)
	unit, capacity := m.resolveBucketUnitAndCapacity(bid)

	m.mu.RLock()
	swarms := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil {
			swarms = append(swarms, ls)
		}
	}
	m.mu.RUnlock()

	var (
		members              []roleBurnMember
		samples              []roleBurnConvSample
		sampleIdx            = make(map[string]int)
		allActiveConvs       = make(map[string]struct{})
		activeWorkers        int
		activeVerifiers      int
		activeCoordinators   int
		pendingMembers       int
		executingMembers     int
		remoteMembers        int
		missingUsageCounters bool
		crossBucketUnknown   bool
		counterReset         bool
	)

	for _, ls := range swarms {
		ls.mu.RLock()
		if ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
			for _, mem := range ls.aggregate.Members() {
				if mem == nil || mem.State == MemberStateKilled {
					continue
				}
				cid := strings.TrimSpace(mem.ConversationID)
				if cid != "" {
					allActiveConvs[cid] = struct{}{}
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
					activeCoordinators++
				case telemetryRoleGroupVerifier:
					activeVerifiers++
				default:
					activeWorkers++
				}

				isRemote := strings.EqualFold(strings.TrimSpace(mem.Transport), TransportComlink)
				isWorking := mem.State == MemberStateWorking && !mem.WaitingExplicit
				if isWorking && cid != "" {
					executingMembers++
				} else {
					pendingMembers++
				}
				if isRemote {
					remoteMembers++
				} else if cid == "" && isWorking {
					missingUsageCounters = true
				}
				members = append(members, roleBurnMember{convID: cid, isRemote: isRemote, isWorking: isWorking})

				if cid != "" && !isRemote {
					if idx, dup := sampleIdx[cid]; !dup {
						sampleIdx[cid] = len(samples)
						samples = append(samples, roleBurnConvSample{
							convID:    cid,
							bucketID:  nonEmpty(memBucket, bid),
							wtuWeight: ModelWTUWeight(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested),
							roleGroup: rg,
							isWorking: isWorking,
						})
					} else if isWorking {
						samples[idx].isWorking = true
					}
				}
			}
		}
		ls.mu.RUnlock()
	}

	// Snapshot presence and native-unit counter validity per conversation before
	// locking telemetry state, then read/update persistent per-conversation baselines
	// atomically so bucket switches never charge cumulative prior usage as a delta.
	type curConvSnap struct {
		prev    roleBurnConvPrev
		hasSnap bool
	}
	curSnaps := make(map[string]curConvSnap, len(samples))
	for _, s := range samples {
		hw, hasSnap := usageHighWaterWithPresence(m.usageTracker, s.convID)
		tokens := convTotalTokens(hw)
		calls := int64(max(0, hw.ModelCalls))
		curSnaps[s.convID] = curConvSnap{
			hasSnap: hasSnap,
			prev: roleBurnConvPrev{
				bucketID:    s.bucketID,
				tokens:      tokens,
				calls:       calls,
				tokensValid: hasSnap && (tokens > 0 || calls == 0),
				callsValid:  hasSnap && (calls > 0 || tokens == 0),
			},
		}
	}
	prevSnaps := make(map[string]roleBurnConvPrev, len(samples))
	if tracker != nil {
		tracker.mu.Lock()
		hook := tracker.onBurnSampleAfterRead
		tracker.mu.Unlock()
		if hook != nil {
			hook()
		}
		tracker.mu.Lock()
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
				// Invalidate stale baseline on snapshot loss so gap recovery
				// never charges cumulative jumps across missing ticks.
				delete(tracker.roleBurnPrev, s.convID)
			}
		}
		if len(tracker.roleBurnPrev) > telemetryQueueCap {
			for k := range tracker.roleBurnPrev {
				if _, keep := allActiveConvs[k]; !keep {
					delete(tracker.roleBurnPrev, k)
				}
			}
		}
		tracker.mu.Unlock()
	}

	var (
		workerDelta, verifierDelta, coordinatorDelta float64
		totalCallDelta                               uint64
		convCovered                                  = make(map[string]bool, len(samples))
	)
	for _, s := range samples {
		cur := curSnaps[s.convID]
		last, hasPrev := prevSnaps[s.convID]
		if !cur.hasSnap {
			if s.isWorking || hasPrev {
				missingUsageCounters = true
				convCovered[s.convID] = false
			} else {
				convCovered[s.convID] = true
			}
			continue
		}
		bucketChanged := hasPrev && last.bucketID != "" && s.bucketID != "" && !strings.EqualFold(last.bucketID, s.bucketID)
		tokDelta, wtuState := evalRoleBurnUnitDelta(cur.prev.tokens, last.tokens, cur.prev.tokensValid, hasPrev, last.tokensValid, bucketChanged)
		callDelta, callState := evalRoleBurnUnitDelta(uint64(max(int64(0), cur.prev.calls)), uint64(max(int64(0), last.calls)), cur.prev.callsValid, hasPrev, last.callsValid, bucketChanged)
		if wtuState == burnUnitOK && tokDelta > 0 {
			wtu := weightedTokenUnits(tokDelta, s.wtuWeight)
			switch s.roleGroup {
			case telemetryRoleGroupCoordinator:
				coordinatorDelta += wtu
			case telemetryRoleGroupVerifier:
				verifierDelta += wtu
			default:
				workerDelta += wtu
			}
		}
		if callState == burnUnitOK && callDelta > 0 {
			totalCallDelta += callDelta
		}
		nativeState := callState
		if unit == "WTU" {
			nativeState = wtuState
		}
		switch nativeState {
		case burnUnitOK:
			convCovered[s.convID] = true
		case burnUnitBucketSwitchGap:
			crossBucketUnknown = true
			convCovered[s.convID] = false
		case burnUnitCounterReset:
			counterReset = true
			convCovered[s.convID] = false
		default:
			missingUsageCounters = true
			convCovered[s.convID] = false
		}
	}

	coveredMembers := 0
	for _, mem := range members {
		if !mem.isRemote && ((mem.convID == "" && !mem.isWorking) || (mem.convID != "" && convCovered[mem.convID])) {
			coveredMembers++
		}
	}

	var knownLocalDelta, observedDelta float64
	if unit == "WTU" {
		knownLocalDelta = workerDelta + verifierDelta + coordinatorDelta
		observedDelta = totalDeltaWTUEst
		if observedDelta == 0 && totalDeltaPct < 0 && capacity > 0 {
			observedDelta = (-totalDeltaPct / 100.0) * capacity
		}
	} else {
		knownLocalDelta = float64(totalCallDelta)
		if capacity > 0 && totalDeltaPct != 0 {
			observedDelta = (-totalDeltaPct / 100.0) * capacity
		}
	}
	signedResidual := observedDelta - knownLocalDelta

	invalidityReason := ""
	switch {
	case totalDeltaPct > 0:
		invalidityReason = "reset_or_upward_delta"
	case unit == "calls" && capacity <= 0 && (totalDeltaPct != 0 || totalDeltaWTUEst != 0):
		invalidityReason = "unknown_capacity"
	case remoteMembers > 0:
		invalidityReason = "remote_gap"
	case missingUsageCounters:
		invalidityReason = "missing_usage_counters"
	case crossBucketUnknown:
		invalidityReason = "bucket_switch_gap"
	case counterReset:
		invalidityReason = "counter_reset"
	case signedResidual < -1e-6:
		invalidityReason = "negative_residual"
	}

	unattributed := 0.0
	if invalidityReason == "" && signedResidual > 0 {
		unattributed = signedResidual
	}

	totalMembers := activeWorkers + activeVerifiers + activeCoordinators
	coveragePct := 100.0
	if totalMembers > 0 {
		coveragePct = (float64(coveredMembers) / float64(totalMembers)) * 100.0
	} else if invalidityReason != "" {
		coveragePct = 0.0
	}

	now := time.Now().UTC()
	if m.bucketCtrl != nil {
		now = m.bucketCtrl.now().UTC()
	}
	nowNs := now.UnixNano()

	tick := decisions.QuotaBurnTick{
		BucketID: bid, Unit: unit, InvalidityReason: invalidityReason,
		RemainingPct: remainingPct, TotalDeltaPct: totalDeltaPct, TotalDeltaWTUEst: totalDeltaWTUEst,
		NectereWorkerWTUDelta: workerDelta, NectereVerifierWTUDelta: verifierDelta, NectereCoordinatorWTUDelta: coordinatorDelta,
		UnattributedExternalDelta: unattributed, KnownLocalDelta: knownLocalDelta, SignedResidual: signedResidual, CoveragePct: coveragePct,
		TsNs: nowNs, CreatedAtNs: nowNs,
		ActiveWorkers: activeWorkers, ActiveVerifiers: activeVerifiers, ActiveCoordinators: activeCoordinators,
		PendingMembers: pendingMembers, ExecutingMembers: executingMembers,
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
	if bid == "" {
		return
	}
	st, ok := m.bucketCtrl.Status(bid)
	if !ok {
		return
	}
	fam := nonEmpty(strings.TrimSpace(family), strings.ToLower(strings.TrimSpace(st.Family)))
	if fam != "" && !Is3PQuotaFamily(fam) {
		return
	}
	floorPct, knownFloor := m.bucketCtrl.FreezeFloorPct(bid)
	if !knownFloor {
		if Is3PQuotaFamily(fam) {
			floorPct = Verifier3PFloorPct()
		} else {
			floorPct = DefaultHardQuotaFloorPct
		}
	}
	if st.QuotaKnown {
		if st.QuotaPct > floorPct {
			return
		}
	} else if !st.Frozen {
		return
	}

	now := m.bucketCtrl.now().UTC()
	stalePollAgeSec := m.bucketCtrl.LastQuotaPollAge(bid, now).Seconds()
	m.bucketCtrl.RecordQuotaOvershoot(decisions.QuotaOvershoot{
		BucketID: bid, Family: fam, Origin: strings.TrimSpace(origin),
		SwarmID: strings.TrimSpace(swarmID), TaskName: strings.TrimSpace(taskName),
		MemberName: strings.TrimSpace(memberName), ModelID: strings.TrimSpace(modelID),
		BucketPct: st.QuotaPct, FreezeFloorPct: floorPct, StalePollAgeSec: stalePollAgeSec,
		WTUEst: max(0.0, wtuEst), CreatedAtNs: now.UnixNano(),
	})
}

// RecordRoutingDecisionTelemetry asynchronously persists a RoutingEvent
// derived from dec onto the Manager's BucketQuotaController telemetry tracker.
func (m *Manager) RecordRoutingDecisionTelemetry(swarmID, taskName, memberName, role, costTier, requested string, dec CascadeDecision, expID, arm string) {
	if m == nil || m.bucketCtrl == nil {
		return
	}
	bid := strings.TrimSpace(dec.BucketID)
	if bid == "" {
		if ref := cmp.Or(dec.Resolved.Enum, dec.Alias, requested); ref != "" {
			bid = m.bucketCtrl.BucketForModel(ref, dec.Resolved.Label)
		}
	}
	wtuWeight := dec.WTUWeight
	if wtuWeight <= 0 {
		if ref := cmp.Or(dec.Resolved.Enum, dec.Alias, requested); ref != "" {
			wtuWeight = ModelWTUWeight(dec.Resolved.Label, dec.Resolved.Enum, ref)
		}
	}
	now := m.bucketCtrl.now().UTC()
	m.bucketCtrl.RecordRoutingEvent(decisions.RoutingEvent{
		SwarmID: strings.TrimSpace(swarmID), TaskName: strings.TrimSpace(taskName),
		MemberName: strings.TrimSpace(memberName), Role: strings.TrimSpace(role),
		CostTier: strings.TrimSpace(costTier), RequestedModel: strings.TrimSpace(requested),
		ChosenModel: cmp.Or(dec.Alias, dec.Resolved.Enum, dec.Resolved.Label),
		BucketID:    bid, BucketPct: dec.BucketPct, HoursToReset: dec.HoursToReset,
		TargetPacePct: dec.TargetPacePct, WTUWeight: wtuWeight, WTUAvoidedEst: dec.WTUAvoidedEst,
		Reason:       nonEmpty(dec.TelemetryReason, dec.Operator),
		ExperimentID: strings.TrimSpace(expID), Arm: strings.TrimSpace(arm),
		CreatedAtNs: now.UnixNano(),
	})
}
