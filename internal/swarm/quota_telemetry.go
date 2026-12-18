package swarm

import (
	"cmp"
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/swarm/placement"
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
	telemetryEvBurnTick
	telemetryEvFariCandidate
)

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
	samples       []quotaSample
	family        string
	cycleStart    time.Time
	prevTs        time.Time
	prevResetAt   time.Time
	lastPollAt    time.Time
	firstFloorAt  time.Time
	prevRem       float64
	floorPct      float64
	minutesSoft   float64
	minutesFrozen float64
	peak5mBurnPct float64
	peak1hBurnPct float64
	paceAreaError float64
	sampleCount   int
	prevSoft      bool
	prevFrozen    bool
	hitFloor      bool
	hasFloor      bool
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
	burn      *decisions.QuotaBurnTick
	fariCand  *decisions.FariCandidate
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
		tracker: tracker,
		events:  make(chan telemetryAsyncEvent, telemetryQueueCap),
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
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
	ev := telemetryAsyncEvent{
		kind:    telemetryEvBarrier,
		barrier: ack,
	}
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
	w.stopOnce.Do(func() {
		close(w.stopCh)
	})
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
	switch ev.kind {
	case telemetryEvRouting:
		if ev.routing != nil {
			_ = st.RecordRoutingEvent(ctx, *ev.routing)
		}
	case telemetryEvOvershoot:
		if ev.overshoot != nil {
			_ = st.RecordQuotaOvershoot(ctx, *ev.overshoot)
		}
	case telemetryEvCycle:
		if ev.cycle != nil {
			_ = st.RecordQuotaCycleSummary(ctx, *ev.cycle)
		}
	case telemetryEvBurnTick:
		if ev.burn != nil {
			_ = st.RecordQuotaBurnTick(ctx, *ev.burn)
		}
	case telemetryEvFariCandidate:
		if ev.fariCand != nil {
			_ = st.RecordFariCandidate(ctx, *ev.fariCand)
		}
	}
}

// quotaTelemetryTracker maintains in-memory per-bucket quota sample rings and
// cycle accumulators and dispatches SQLite writes asynchronously off locks.
// Pointer-containing fields precede scalar fields for GC efficiency.
type quotaTelemetryTracker struct {
	buckets         map[string]*telemetryBucketState
	roleBurnPrev    map[string]map[string]uint64
	worker          *telemetryAsyncWorker
	store           atomic.Pointer[decisions.Store]
	onResetAt       func(bucketID string, resetAt time.Time)
	onResetDetected func(bucketID string, summary decisions.QuotaCycleSummary)
	mu              sync.Mutex
	workerMu        sync.Mutex
	dropped         atomic.Uint64
	closed          atomic.Bool
}

// Pointer-containing fields precede scalar fields for GC efficiency.
type quotaResetAtEvent struct {
	resetAt  time.Time
	bucketID string
}

func newQuotaTelemetryTracker() *quotaTelemetryTracker {
	return &quotaTelemetryTracker{
		buckets:      make(map[string]*telemetryBucketState),
		roleBurnPrev: make(map[string]map[string]uint64),
	}
}

func (t *quotaTelemetryTracker) setStore(s *decisions.Store) {
	if t == nil || t.closed.Load() {
		return
	}
	if s != nil {
		t.store.Store(s)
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

func (t *quotaTelemetryTracker) setQuotaResetCallbacks(
	onResetAt func(bucketID string, resetAt time.Time),
	onResetDetected func(bucketID string, summary decisions.QuotaCycleSummary),
) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.onResetAt = onResetAt
	t.onResetDetected = onResetDetected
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
	t.onResetAt = nil
	t.onResetDetected = nil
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

func (t *quotaTelemetryTracker) observe(now time.Time, agg aggregatedBuckets) {
	if t == nil || len(agg.byBucket) == 0 {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	softFloor := SoftQuotaFloorPct()
	var (
		cycles        []*decisions.QuotaCycleSummary
		resetAtEvents []quotaResetAtEvent
	)

	t.mu.Lock()
	if t.buckets == nil {
		t.buckets = make(map[string]*telemetryBucketState, len(agg.byBucket))
	}
	retentionCutoff := now.Add(-telemetrySampleRetention)

	for bid, bv := range agg.byBucket {
		if bid == "" || bv == nil {
			continue
		}
		b := t.buckets[bid]
		if b == nil {
			b = &telemetryBucketState{
				cycleStart: now,
				prevRem:    -1,
			}
			t.buckets[bid] = b
		}
		b.lastPollAt = now
		b.floorPct = bv.freezeFloorPct
		b.hasFloor = true
		if fam := strings.ToLower(strings.TrimSpace(bv.meta.Family)); fam != "" {
			b.family = fam
		}
		if !bv.quotaKnown {
			continue
		}

		if !bv.resetAt.IsZero() && bv.resetAt.After(now) && !bv.resetAt.Equal(b.prevResetAt) {
			resetAtEvents = append(resetAtEvents, quotaResetAtEvent{
				resetAt:  bv.resetAt.UTC(),
				bucketID: bid,
			})
		}

		remPct := bv.quotaPct
		soft := bv.frozen || (!bv.expired && remPct <= softFloor)
		frozen := bv.frozen
		resetDetected := b.prevRem >= 0 && remPct-b.prevRem >= quotaResetJumpThresholdPct

		if !b.prevTs.IsZero() {
			endTs := now
			if resetDetected && !b.prevResetAt.IsZero() && b.prevResetAt.After(b.prevTs) && b.prevResetAt.Before(now) {
				endTs = b.prevResetAt
			}
			if dt := endTs.Sub(b.prevTs); dt > 0 {
				if b.prevSoft {
					b.minutesSoft += dt.Minutes()
				}
				if b.prevFrozen {
					b.minutesFrozen += dt.Minutes()
				}
				if !resetDetected && !bv.expired && !bv.resetAt.IsZero() {
					hoursLeft := placement.ClampUrgencyHorizonHours(bv.resetAt, now)
					targetPace := placement.TargetPaceRemainingPct(bv.freezeFloorPct, hoursLeft, DefaultUrgencyHorizonHours, telemetryDefaultPaceSlackPct)
					b.paceAreaError += math.Abs(remPct-targetPace) * dt.Hours()
				}
			}
		}

		if resetDetected {
			timeToFloor := -1.0
			if b.hitFloor && !b.firstFloorAt.IsZero() && !b.cycleStart.IsZero() {
				timeToFloor = max(0.0, b.firstFloorAt.Sub(b.cycleStart).Hours())
			}
			nowNs := now.UTC().UnixNano()
			cycles = append(cycles, &decisions.QuotaCycleSummary{
				BucketID:             bid,
				Family:               b.family,
				CycleStartNs:         b.cycleStart.UTC().UnixNano(),
				CycleEndNs:           nowNs,
				ExpiredUnusedPct:     max(0.0, b.prevRem),
				ResetToPct:           remPct,
				MinutesAtOrBelowSoft: b.minutesSoft,
				MinutesFrozen:        b.minutesFrozen,
				Peak5mBurnPct:        b.peak5mBurnPct,
				Peak1hBurnPct:        b.peak1hBurnPct,
				TimeToFirstFloorHr:   timeToFloor,
				PaceAreaError:        b.paceAreaError,
				SampleCount:          b.sampleCount,
				CreatedAtNs:          nowNs,
			})
			b.cycleStart = now
			b.minutesSoft = 0
			b.minutesFrozen = 0
			b.peak5mBurnPct = 0
			b.peak1hBurnPct = 0
			b.paceAreaError = 0
			b.hitFloor = false
			b.firstFloorAt = time.Time{}
			b.sampleCount = 0
		}

		b.samples = append(b.samples, quotaSample{
			Ts:       now,
			ResetAt:  bv.resetAt,
			Family:   b.family,
			RemPct:   remPct,
			FloorPct: bv.freezeFloorPct,
			Soft:     soft,
			Frozen:   frozen,
		})
		b.samples = pruneTelemetrySamples(b.samples, retentionCutoff)
		b.sampleCount++

		if !b.hitFloor && frozen {
			b.hitFloor = true
			b.firstFloorAt = now
		}

		if burn5m, _ := burnedPctInWindow(b.samples, maxTime(b.cycleStart, now.Add(-telemetryPeak5mBurnWindow)), now); burn5m > b.peak5mBurnPct {
			b.peak5mBurnPct = burn5m
		}
		if burn1h, _ := burnedPctInWindow(b.samples, maxTime(b.cycleStart, now.Add(-telemetryPeak1hBurnWindow)), now); burn1h > b.peak1hBurnPct {
			b.peak1hBurnPct = burn1h
		}

		b.prevRem = remPct
		b.prevTs = now
		b.prevSoft = soft
		b.prevFrozen = frozen
		b.prevResetAt = bv.resetAt
	}
	onResetAt := t.onResetAt
	onResetDetected := t.onResetDetected
	t.mu.Unlock()

	for _, cs := range cycles {
		t.enqueue(telemetryAsyncEvent{
			kind:  telemetryEvCycle,
			cycle: cs,
		})
	}
	// Deliver reset callbacks strictly outside t.mu. Invoke onResetDetected
	// before onResetAt so a jump finishing the previous cycle coalesces cleanly
	// before the next cycle's future resetAt is armed.
	if onResetDetected != nil {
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

// SetTelemetryStore attaches or clears the SQLite store used for async quota
// telemetry persistence on BucketQuotaController.
func (c *BucketQuotaController) SetTelemetryStore(s *decisions.Store) {
	if c == nil {
		return
	}
	c.ensureTelemetry().setStore(s)
}

// SetQuotaResetCallbacks registers callbacks invoked off-lock whenever a
// bucket's observed resetAt changes to a new future time or a >=15% quota
// reset jump emits a QuotaCycleSummary. Passing nil clears the callbacks.
func (c *BucketQuotaController) SetQuotaResetCallbacks(
	onResetAt func(bucketID string, resetAt time.Time),
	onResetDetected func(bucketID string, summary decisions.QuotaCycleSummary),
) {
	if c == nil {
		return
	}
	c.ensureTelemetry().setQuotaResetCallbacks(onResetAt, onResetDetected)
}

// KnownQuotaResetTimes returns a snapshot of currently known future resetAt
// timestamps by bucket ID.
func (c *BucketQuotaController) KnownQuotaResetTimes(now time.Time) map[string]time.Time {
	if c == nil {
		return nil
	}
	if now.IsZero() {
		now = c.now()
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return nil
	}
	return t.knownResetTimes(now)
}

// FlushTelemetry blocks until all previously enqueued async telemetry writes
// complete, or until ctx is cancelled.
func (c *BucketQuotaController) FlushTelemetry(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return nil
	}
	return t.flush(ctx)
}

// CloseTelemetry drains and stops the async telemetry worker if running.
func (c *BucketQuotaController) CloseTelemetry() {
	if c == nil {
		return
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return
	}
	t.close()
}

// RollingBurnPctPerHr returns the observed remaining-percentage burn rate
// (%/hour) for bucketID over window ending at now (defaulting to c.now()).
func (c *BucketQuotaController) RollingBurnPctPerHr(bucketID string, window time.Duration, now time.Time) float64 {
	if c == nil {
		return 0
	}
	if now.IsZero() {
		now = c.now()
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return 0
	}
	return t.rollingBurnPctPerHr(bucketID, window, now)
}

// LastQuotaPollAge returns how long ago bucketID was last observed, or 0 if unknown.
func (c *BucketQuotaController) LastQuotaPollAge(bucketID string, now time.Time) time.Duration {
	if c == nil {
		return 0
	}
	if now.IsZero() {
		now = c.now()
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return 0
	}
	return t.lastPollAge(bucketID, now)
}

// FreezeFloorPct returns the most recently observed freeze floor percentage for bucketID.
func (c *BucketQuotaController) FreezeFloorPct(bucketID string) (float64, bool) {
	if c == nil {
		return 0, false
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return 0, false
	}
	return t.freezeFloorPct(bucketID)
}

// RecordRoutingEvent asynchronously enqueues ev for SQLite persistence.
func (c *BucketQuotaController) RecordRoutingEvent(ev decisions.RoutingEvent) {
	if c == nil {
		return
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return
	}
	cp := ev
	t.enqueue(telemetryAsyncEvent{kind: telemetryEvRouting, routing: &cp})
}

// RecordQuotaOvershoot asynchronously enqueues ov for SQLite persistence.
func (c *BucketQuotaController) RecordQuotaOvershoot(ov decisions.QuotaOvershoot) {
	if c == nil {
		return
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return
	}
	cp := ov
	t.enqueue(telemetryAsyncEvent{kind: telemetryEvOvershoot, overshoot: &cp})
}

// RecordQuotaBurnTick asynchronously enqueues tick for SQLite persistence.
func (c *BucketQuotaController) RecordQuotaBurnTick(tick decisions.QuotaBurnTick) {
	if c == nil {
		return
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return
	}
	cp := tick
	t.enqueue(telemetryAsyncEvent{kind: telemetryEvBurnTick, burn: &cp})
}

// RecordFariCandidate asynchronously enqueues cand for SQLite persistence.
func (c *BucketQuotaController) RecordFariCandidate(cand decisions.FariCandidate) {
	if c == nil {
		return
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return
	}
	cp := cand
	t.enqueue(telemetryAsyncEvent{kind: telemetryEvFariCandidate, fariCand: &cp})
}

func (c *BucketQuotaController) telemetryStore() *decisions.Store {
	if c == nil {
		return nil
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return nil
	}
	return t.store.Load()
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

type roleBurnConvSample struct {
	convID    string
	wtuWeight float64
	roleGroup uint8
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

// SampleQuotaBurnAttribution snapshots active swarms' cumulative WTU by role
// via m.usageTracker and m.bucketCtrl, computes per-role deltas since the prior
// sample for bucketID, attributes external demand, and persists the burn tick.
func (m *Manager) SampleQuotaBurnAttribution(ctx context.Context, bucketID string, remainingPct, totalDeltaPct, totalDeltaWTUEst float64) (decisions.QuotaBurnTick, error) {
	if m == nil {
		return decisions.QuotaBurnTick{}, errors.New("swarm: nil manager")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	bid := strings.TrimSpace(bucketID)

	m.mu.RLock()
	swarms := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil {
			swarms = append(swarms, ls)
		}
	}
	m.mu.RUnlock()

	var (
		samples            []roleBurnConvSample
		convIDs            []string
		seenConv           = make(map[string]struct{})
		activeWorkers      int
		activeVerifiers    int
		activeCoordinators int
	)

	for _, ls := range swarms {
		ls.mu.RLock()
		if ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
			for _, mem := range ls.aggregate.Members() {
				if mem == nil || mem.State == MemberStateKilled {
					continue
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
				if cid := strings.TrimSpace(mem.ConversationID); cid != "" {
					if _, dup := seenConv[cid]; !dup {
						seenConv[cid] = struct{}{}
						convIDs = append(convIDs, cid)
						samples = append(samples, roleBurnConvSample{
							convID:    cid,
							wtuWeight: ModelWTUWeight(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested),
							roleGroup: rg,
						})
					}
				}
			}
		}
		ls.mu.RUnlock()
	}

	// Delta each conversation before weighting. A model switch must not
	// reprice historical usage, and a departed member must not cancel out
	// the work of another member of the same role.
	tokensByConv, _ := m.usageTracker.TokensForConvsWithEpoch(convIDs)
	var prev map[string]uint64
	if t := m.bucketCtrl.ensureTelemetry(); t != nil {
		t.mu.Lock()
		if t.roleBurnPrev == nil {
			t.roleBurnPrev = make(map[string]map[string]uint64)
		}
		prev = t.roleBurnPrev[bid]
		t.roleBurnPrev[bid] = tokensByConv
		t.mu.Unlock()
	}

	var workerDelta, verifierDelta, coordinatorDelta float64
	for _, sample := range samples {
		cur, last := tokensByConv[sample.convID], prev[sample.convID]
		if cur <= last {
			continue
		}
		wtu := weightedTokenUnits(cur-last, sample.wtuWeight)
		switch sample.roleGroup {
		case telemetryRoleGroupCoordinator:
			coordinatorDelta += wtu
		case telemetryRoleGroupVerifier:
			verifierDelta += wtu
		default:
			workerDelta += wtu
		}
	}
	unattributed := totalDeltaWTUEst - (workerDelta + verifierDelta + coordinatorDelta)

	now := time.Now().UTC()
	if m.bucketCtrl != nil {
		now = m.bucketCtrl.now().UTC()
	}
	nowNs := now.UnixNano()

	tick := decisions.QuotaBurnTick{
		BucketID:                   bid,
		RemainingPct:               remainingPct,
		TotalDeltaPct:              totalDeltaPct,
		TotalDeltaWTUEst:           totalDeltaWTUEst,
		NectereWorkerWTUDelta:      workerDelta,
		NectereVerifierWTUDelta:    verifierDelta,
		NectereCoordinatorWTUDelta: coordinatorDelta,
		UnattributedExternalDelta:  unattributed,
		TsNs:                       nowNs,
		CreatedAtNs:                nowNs,
		ActiveWorkers:              activeWorkers,
		ActiveVerifiers:            activeVerifiers,
		ActiveCoordinators:         activeCoordinators,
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
	if fam != "" && !strings.EqualFold(fam, "anthropic") {
		return
	}
	floorPct, knownFloor := m.bucketCtrl.FreezeFloorPct(bid)
	if !knownFloor {
		if strings.EqualFold(fam, "anthropic") {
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
		BucketID:        bid,
		Family:          fam,
		Origin:          strings.TrimSpace(origin),
		SwarmID:         strings.TrimSpace(swarmID),
		TaskName:        strings.TrimSpace(taskName),
		MemberName:      strings.TrimSpace(memberName),
		ModelID:         strings.TrimSpace(modelID),
		BucketPct:       st.QuotaPct,
		FreezeFloorPct:  floorPct,
		StalePollAgeSec: stalePollAgeSec,
		WTUEst:          max(0.0, wtuEst),
		CreatedAtNs:     now.UnixNano(),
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
		SwarmID:        strings.TrimSpace(swarmID),
		TaskName:       strings.TrimSpace(taskName),
		MemberName:     strings.TrimSpace(memberName),
		Role:           strings.TrimSpace(role),
		CostTier:       strings.TrimSpace(costTier),
		RequestedModel: strings.TrimSpace(requested),
		ChosenModel:    cmp.Or(dec.Alias, dec.Resolved.Enum, dec.Resolved.Label),
		BucketID:       bid,
		BucketPct:      dec.BucketPct,
		HoursToReset:   dec.HoursToReset,
		TargetPacePct:  dec.TargetPacePct,
		WTUWeight:      wtuWeight,
		WTUAvoidedEst:  dec.WTUAvoidedEst,
		Reason:         nonEmpty(dec.TelemetryReason, dec.Operator),
		ExperimentID:   strings.TrimSpace(expID),
		Arm:            strings.TrimSpace(arm),
		CreatedAtNs:    now.UnixNano(),
	})
}
