package runtime

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow"
)

// DefaultWholeTurnShadowQueueSize is the bounded FIFO capacity used when
// WholeTurnShadowConfig.QueueSize is <= 0.
const DefaultWholeTurnShadowQueueSize = 64

// DefaultWholeTurnShadowMaxTrackedGapSwarms bounds distinct swarm IDs retained
// in the per-swarm gap-tracking map before overflowing to conservative sticky
// GlobalGapUnknown (matches shadow.MaxWholeTurnCachedSwarms).
const DefaultWholeTurnShadowMaxTrackedGapSwarms = shadow.MaxWholeTurnCachedSwarms

type wholeTurnShadowCapture struct {
	swarmID              string
	snap                 contract.DecisionSnapshot
	capturedAt           time.Time
	indexAttached        bool
	evalCtx              collective.EvalContextSnapshot
	hasEvalCtx           bool
	withinScope          bool
	hasCandidateSplits   bool
	hasCandidateMerges   bool
	probeHasSplits       *bool
	probeHasMerges       *bool
	splits               []shadow.FrozenSplitCandidate
	merges               []shadow.FrozenMergeCandidate
	arbOutcome           *shadow.ArbitratorOutcome
	policyVersion        string
	actorRole            contract.MemberRole
	disableCoalescing    bool
	disableDamping       bool
	hadOptionalCallbacks bool
	supported            bool
	isDeliberative       bool
	preClosed            bool
	preDroppedFull       bool
}

func (c *wholeTurnShadowCapture) traceRequested() bool {
	return c != nil && c.supported && !c.preClosed && !c.preDroppedFull
}

type wholeTurnShadowJob struct {
	capture              wholeTurnShadowCapture
	legacyBatch          contract.DecisionBatch
	evalAt               time.Time
	advice               *collective.InferenceAdvice
	fallback             bool
	fallbackReason       contract.ReasonCode
	coalescedHit         bool
	hadOptionalCallbacks bool
	supported            bool
	deliberatedPass2     bool
}

// WholeTurnShadowRunner runs opt-in, bounded, nonblocking, strictly read-only
// N02 whole-turn shadow comparisons off the active writer goroutine using an
// independent WholeTurnCache (never sharing FrontierIndex caches or writing to
// SQLite, outbox, evidence, or actuators).
type WholeTurnShadowRunner struct {
	evaluator      *shadow.WholeTurnEvaluator
	cache          *shadow.WholeTurnCache
	onResult       func(WholeTurnShadowObservation)
	beforeEvaluate func(context.Context)
	queueCap       int
	maxGapSwarms   int

	// mu guards closed/obsClosed, admission/completion accounting, gap tracking,
	// pending counts, drainBroadcast, and all counter reads in Stats() so every
	// state transition and snapshot is coherent. mu is NEVER held while running
	// evaluator passes, beforeEvaluate, or onResult.
	mu                  sync.Mutex
	closed              bool
	obsClosed           bool
	queue               chan wholeTurnShadowJob
	obsQueue            chan WholeTurnShadowObservation
	swarmHadGap         map[string]bool
	globalGapUnknown    bool
	pending             int
	obsPending          int
	drainBroadcast      chan struct{}
	submitted           uint64
	completed           uint64
	matched             uint64
	diverged            uint64
	errCount            uint64
	droppedQueueFull    uint64
	droppedClosed       uint64
	droppedObservations uint64
	skippedDeliberated  uint64
	skippedUnsupported  uint64
	comparisonGaps      uint64
	coldPasses          uint64
	incrementalPasses   uint64
	coalescedPasses     uint64
	idlePasses          uint64
	nodesEvaluated      uint64
	cachedViewHits      uint64
	sourceChanges       uint64
	supportChanges      uint64
	effectSlotsSeen     uint64
	totalDurationNs     uint64

	closeCtx context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	obsDone  chan struct{}
}

func newWholeTurnShadowRunner(cfg WholeTurnShadowConfig, baseCfg shadow.WholeTurnConfig) (*WholeTurnShadowRunner, error) {
	ev := cfg.Evaluator
	if ev == nil {
		var err error
		ev, err = shadow.NewWholeTurnEvaluator(baseCfg)
		if err != nil {
			return nil, fmt.Errorf("turnloop/runtime: init whole-turn shadow evaluator: %w", err)
		}
	}
	qSize := cfg.QueueSize
	if qSize <= 0 {
		qSize = DefaultWholeTurnShadowQueueSize
	}
	maxGap := cfg.MaxTrackedGapSwarms
	if maxGap <= 0 {
		maxGap = DefaultWholeTurnShadowMaxTrackedGapSwarms
	}
	closeCtx, cancel := context.WithCancel(context.Background())
	r := &WholeTurnShadowRunner{
		evaluator:      ev,
		cache:          shadow.NewWholeTurnCache(),
		onResult:       cfg.OnResult,
		beforeEvaluate: cfg.BeforeEvaluate,
		queueCap:       qSize,
		maxGapSwarms:   maxGap,
		queue:          make(chan wholeTurnShadowJob, qSize),
		swarmHadGap:    make(map[string]bool),
		drainBroadcast: make(chan struct{}),
		closeCtx:       closeCtx,
		cancel:         cancel,
		done:           make(chan struct{}),
	}
	close(r.drainBroadcast)
	if r.onResult != nil {
		r.obsQueue = make(chan WholeTurnShadowObservation, qSize)
		r.obsDone = make(chan struct{})
		go r.runObservations()
	}
	go r.run()
	return r, nil
}

func (r *WholeTurnShadowRunner) markGapLocked(swarmID string) {
	if r.globalGapUnknown || r.swarmHadGap[swarmID] {
		return
	}
	if len(r.swarmHadGap) >= r.maxGapSwarms {
		r.globalGapUnknown = true
		r.swarmHadGap = nil
		return
	}
	r.swarmHadGap[swarmID] = true
}

func (r *WholeTurnShadowRunner) hasGapLocked(swarmID string) bool {
	if r.globalGapUnknown {
		return true
	}
	return r.swarmHadGap[swarmID]
}

// adjustPendingLocked updates pending job/observation counts while maintaining
// the invariant that drainBroadcast is closed iff pending+obsPending == 0.
func (r *WholeTurnShadowRunner) adjustPendingLocked(dJobs, dObs int) {
	wasZero := r.pending+r.obsPending == 0
	r.pending += dJobs
	r.obsPending += dObs
	isZero := r.pending+r.obsPending == 0
	if wasZero && !isZero {
		r.drainBroadcast = make(chan struct{})
	} else if !wasZero && isZero {
		close(r.drainBroadcast)
	}
}

// enqueueObservationLocked attempts a strictly nonblocking send onto the
// bounded observation buffer. Returns 1 when queued (caller must pass it to
// adjustPendingLocked) and 0 when no callback is configured or the observation
// was dropped (incrementing droppedObservations when a callback is configured).
func (r *WholeTurnShadowRunner) enqueueObservationLocked(obs WholeTurnShadowObservation) int {
	if r.onResult == nil {
		return 0
	}
	if r.closed || r.obsClosed || r.obsQueue == nil {
		r.droppedObservations++
		return 0
	}
	select {
	case r.obsQueue <- obs:
		return 1
	default:
		r.droppedObservations++
		return 0
	}
}

func (r *WholeTurnShadowRunner) admissionState() (closed, full bool) {
	if r == nil {
		return true, true
	}
	r.mu.Lock()
	closed = r.closed
	full = len(r.queue) >= r.queueCap
	r.mu.Unlock()
	return closed, full
}

// Enqueue admits job via a strictly nonblocking send. When the queue is full,
// closed, or the evaluator path is unsupported/deliberated, shadow work is
// dropped and recorded as an explicit comparison gap without blocking the
// caller or invoking OnResult inline.
func (r *WholeTurnShadowRunner) Enqueue(job wholeTurnShadowJob) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	priorGap := r.hasGapLocked(job.capture.swarmID)
	closed := r.closed || job.capture.preClosed
	depth := len(r.queue)
	if job.capture.preDroppedFull && depth < r.queueCap {
		depth = r.queueCap
	}
	adm, err := shadow.ClassifyRuntimeShadowAdmission(
		true,
		closed,
		job.supported,
		job.deliberatedPass2,
		depth,
		r.queueCap,
		priorGap,
	)
	if err != nil {
		r.errCount++
		r.comparisonGaps++
		r.markGapLocked(job.capture.swarmID)
		return
	}
	switch adm.Action {
	case "drop_closed":
		r.droppedClosed++
		r.comparisonGaps++
		r.markGapLocked(job.capture.swarmID)
		r.adjustPendingLocked(0, r.enqueueObservationLocked(WholeTurnShadowObservation{
			SwarmID: job.capture.swarmID, SnapshotID: job.capture.snap.SnapshotID, DecisionID: job.legacyBatch.DecisionID,
			State: adm.ComparisonState, HasGap: true,
		}))
		return
	case "skip_deliberated":
		r.skippedDeliberated++
		r.comparisonGaps++
		r.markGapLocked(job.capture.swarmID)
		r.adjustPendingLocked(0, r.enqueueObservationLocked(WholeTurnShadowObservation{
			SwarmID: job.capture.swarmID, SnapshotID: job.capture.snap.SnapshotID, DecisionID: job.legacyBatch.DecisionID,
			State: adm.ComparisonState, HasGap: true,
		}))
		return
	case "skip_unsupported":
		r.skippedUnsupported++
		r.comparisonGaps++
		r.markGapLocked(job.capture.swarmID)
		r.adjustPendingLocked(0, r.enqueueObservationLocked(WholeTurnShadowObservation{
			SwarmID: job.capture.swarmID, SnapshotID: job.capture.snap.SnapshotID, DecisionID: job.legacyBatch.DecisionID,
			State: adm.ComparisonState, HasGap: true,
		}))
		return
	case "drop_queue_full":
		r.droppedQueueFull++
		r.comparisonGaps++
		r.markGapLocked(job.capture.swarmID)
		r.adjustPendingLocked(0, r.enqueueObservationLocked(WholeTurnShadowObservation{
			SwarmID: job.capture.swarmID, SnapshotID: job.capture.snap.SnapshotID, DecisionID: job.legacyBatch.DecisionID,
			State: adm.ComparisonState, HasGap: true,
		}))
		return
	}

	select {
	case r.queue <- job:
		r.submitted++
		r.adjustPendingLocked(1, 0)
	default:
		r.droppedQueueFull++
		r.comparisonGaps++
		r.markGapLocked(job.capture.swarmID)
		r.adjustPendingLocked(0, r.enqueueObservationLocked(WholeTurnShadowObservation{
			SwarmID: job.capture.swarmID, SnapshotID: job.capture.snap.SnapshotID, DecisionID: job.legacyBatch.DecisionID,
			State: "unknown_dropped", HasGap: true,
		}))
	}
}

func (r *WholeTurnShadowRunner) run() {
	defer func() {
		if r.obsQueue != nil {
			r.mu.Lock()
			if !r.obsClosed {
				r.obsClosed = true
				close(r.obsQueue)
			}
			r.mu.Unlock()
		}
		close(r.done)
	}()
	for job := range r.queue {
		r.processOne(job)
	}
}

func (r *WholeTurnShadowRunner) runObservations() {
	defer close(r.obsDone)
	for obs := range r.obsQueue {
		if r.closeCtx.Err() != nil {
			r.mu.Lock()
			r.droppedObservations++
			r.adjustPendingLocked(0, -1)
			r.mu.Unlock()
			continue
		}
		r.onResult(obs)
		r.mu.Lock()
		r.adjustPendingLocked(0, -1)
		r.mu.Unlock()
	}
}

func (r *WholeTurnShadowRunner) processOne(job wholeTurnShadowJob) {
	dropClosed := func() {
		r.mu.Lock()
		r.droppedClosed++
		r.comparisonGaps++
		r.markGapLocked(job.capture.swarmID)
		if r.onResult != nil {
			r.droppedObservations++
		}
		r.adjustPendingLocked(-1, 0)
		r.mu.Unlock()
	}
	if r.closeCtx.Err() != nil {
		dropClosed()
		return
	}
	if r.beforeEvaluate != nil {
		r.beforeEvaluate(r.closeCtx)
		if r.closeCtx.Err() != nil {
			dropClosed()
			return
		}
	}

	start := time.Now()
	capData := job.capture
	if job.coalescedHit && job.hadOptionalCallbacks &&
		!r.cache.HasCachedBatch(capData.swarmID, job.legacyBatch.PolicyVersion, capData.actorRole, job.legacyBatch.SnapshotDigest, capData.evalCtx.IndexEpoch) {
		// Legacy served this turn from its coalesced batch cache without
		// invoking optional callbacks, and our independent shadow cache does
		// not hold that batch (e.g. after a prior drop or eviction). Record an
		// explicit comparison gap rather than re-invoking callbacks or emitting
		// a spurious divergence.
		r.mu.Lock()
		r.skippedUnsupported++
		r.comparisonGaps++
		r.markGapLocked(capData.swarmID)
		dObs := r.enqueueObservationLocked(WholeTurnShadowObservation{
			SwarmID:    capData.swarmID,
			SnapshotID: capData.snap.SnapshotID,
			DecisionID: job.legacyBatch.DecisionID,
			State:      "unknown_unsupported",
			HasGap:     true,
		})
		r.adjustPendingLocked(-1, dObs)
		r.mu.Unlock()
		return
	}
	disableCoal := capData.disableCoalescing
	disableDamp := capData.disableDamping
	withinScope := capData.withinScope
	opts := shadow.WholeTurnInputOptions{
		EvaluatedAt:        job.evalAt,
		PolicyVersion:      capData.policyVersion,
		ActorRole:          capData.actorRole,
		WithinScope:        &withinScope,
		IndexAttached:      capData.indexAttached,
		ArbitratorOutcome:  capData.arbOutcome,
		InferenceAdvice:    job.advice,
		Fallback:           job.fallback,
		FallbackReason:     job.fallbackReason,
		HasCandidateSplits: capData.hasCandidateSplits,
		HasCandidateMerges: capData.hasCandidateMerges,
		ProbeHasSplits:     capData.probeHasSplits,
		ProbeHasMerges:     capData.probeHasMerges,
		Splits:             capData.splits,
		Merges:             capData.merges,
		DisableCoalescing:  &disableCoal,
		DisableDamping:     &disableDamp,
	}
	if capData.hasEvalCtx {
		ec := capData.evalCtx
		opts.EvalContext = &ec
	}

	res, evalErr := r.evaluator.EvaluateWholeTurnWithCache(r.cache, capData.snap.Clone(), opts)
	elapsed := time.Since(start)

	var (
		event string
		diff  *shadow.WholeTurnFieldDiff
	)
	if evalErr != nil {
		event = "error"
	} else {
		var cmpErr error
		diff, cmpErr = shadow.CompareWholeTurnResult(job.legacyBatch, res)
		if cmpErr != nil {
			evalErr = cmpErr
			event = "error"
		} else if diff != nil {
			event = "diverged"
		} else {
			event = "matched"
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.totalDurationNs += uint64(max(int64(0), elapsed.Nanoseconds()))
	r.completed++
	r.nodesEvaluated += uint64(max(0, res.Metrics.EvaluatedNodes))
	r.cachedViewHits += uint64(max(0, res.Metrics.CachedViewHits))
	r.sourceChanges += uint64(max(0, res.Metrics.SourceChangeCount))
	r.supportChanges += uint64(max(0, res.Metrics.SupportChangeCount))
	r.effectSlotsSeen += uint64(len(res.Slots))

	switch res.Metrics.CacheMode {
	case "cold":
		r.coldPasses++
	case "incremental":
		r.incrementalPasses++
	case "coalesced":
		r.coalescedPasses++
	case "idle":
		r.idlePasses++
	}

	priorGap := r.hasGapLocked(capData.swarmID)
	tr, trErr := shadow.TransitionComparisonState("pending", event, priorGap)
	if trErr != nil {
		event = "error"
		tr.NextState = "error"
		tr.AllowPromote = false
		tr.IsGap = true
	}
	switch event {
	case "error":
		r.errCount++
		r.comparisonGaps++
		r.markGapLocked(capData.swarmID)
	case "diverged":
		r.diverged++
	case "matched":
		r.matched++
	}
	// allowPromote is strictly a per-comparison snapshot at enqueue time; it
	// can become stale before OnResult consumes it and never authorizes
	// promotion. Callers must read Stats() for a coherent global snapshot.
	allowPromote := tr.AllowPromote && len(res.Slots) == 0 && !r.globalGapUnknown && r.droppedObservations == 0
	hasGap := tr.IsGap || r.hasGapLocked(capData.swarmID)

	dObs := r.enqueueObservationLocked(WholeTurnShadowObservation{
		SwarmID:      capData.swarmID,
		SnapshotID:   capData.snap.SnapshotID,
		DecisionID:   job.legacyBatch.DecisionID,
		State:        tr.NextState,
		CacheMode:    res.Metrics.CacheMode,
		Diff:         diff,
		Err:          evalErr,
		AllowPromote: allowPromote,
		HasGap:       hasGap,
		EffectSlots:  len(res.Slots),
		Metrics:      res.Metrics,
		Duration:     elapsed,
	})
	r.adjustPendingLocked(-1, dObs)
}

// Drain waits until all currently queued and in-flight shadow comparisons and
// queued/in-flight OnResult callbacks complete, or ctx expires.
func (r *WholeTurnShadowRunner) Drain(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	ch := r.drainBroadcast
	r.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops accepting new shadow work, cancels any stalled evaluation hook,
// accounts for unstarted queued jobs as DroppedClosed comparison gaps, cancels
// unstarted queued observations as DroppedObservations, and waits on done and
// obsDone for the background worker and any currently executing OnResult call
// to exit. Because Close waits on obsDone, OnResult must not synchronously call
// Close or Drain on its own runner (or owning Service).
func (r *WholeTurnShadowRunner) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		<-r.done
		if r.obsDone != nil {
			<-r.obsDone
		}
		return
	}
	r.closed = true
	r.cancel()
	close(r.queue)
	r.mu.Unlock()
	<-r.done
	if r.obsDone != nil {
		<-r.obsDone
	}
}

// Stats returns a single coherent, mutex-guarded point-in-time snapshot of all
// shadow runner counters.
func (r *WholeTurnShadowRunner) Stats() WholeTurnShadowStats {
	if r == nil {
		return WholeTurnShadowStats{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	tracked := len(r.swarmHadGap)
	promotable := r.completed > 0 &&
		r.pending == 0 &&
		r.obsPending == 0 &&
		r.submitted == r.completed &&
		r.matched == r.completed &&
		r.diverged == 0 &&
		r.errCount == 0 &&
		r.droppedQueueFull == 0 &&
		r.droppedClosed == 0 &&
		r.droppedObservations == 0 &&
		r.skippedDeliberated == 0 &&
		r.skippedUnsupported == 0 &&
		r.comparisonGaps == 0 &&
		!r.globalGapUnknown &&
		tracked == 0 &&
		r.effectSlotsSeen == 0
	return WholeTurnShadowStats{
		Enabled:             true,
		QueueCapacity:       r.queueCap,
		QueueDepth:          len(r.queue),
		Pending:             r.pending,
		PendingObservations: r.obsPending,
		Submitted:           r.submitted,
		Completed:           r.completed,
		Matched:             r.matched,
		Diverged:            r.diverged,
		Errors:              r.errCount,
		DroppedQueueFull:    r.droppedQueueFull,
		DroppedClosed:       r.droppedClosed,
		DroppedObservations: r.droppedObservations,
		SkippedDeliberated:  r.skippedDeliberated,
		SkippedUnsupported:  r.skippedUnsupported,
		ComparisonGaps:      r.comparisonGaps,
		TrackedGapSwarms:    tracked,
		GlobalGapUnknown:    r.globalGapUnknown,
		ColdPasses:          r.coldPasses,
		IncrementalPasses:   r.incrementalPasses,
		CoalescedPasses:     r.coalescedPasses,
		IdlePasses:          r.idlePasses,
		NodesEvaluated:      r.nodesEvaluated,
		CachedViewHits:      r.cachedViewHits,
		SourceChanges:       r.sourceChanges,
		SupportChanges:      r.supportChanges,
		EffectSlotsSeen:     r.effectSlotsSeen,
		TotalDurationNs:     r.totalDurationNs,
		Promotable:          promotable,
	}
}

func resolveRuntimeShadowBaseConfig(svc *Service) shadow.WholeTurnConfig {
	cfg := shadow.WholeTurnConfig{
		ActorRole:         svc.actorRole,
		DisableCoalescing: svc.disableCoalescing,
	}
	if de, ok := svc.evaluator.(*collective.DeterministicEvaluator); ok {
		st := de.Settings()
		cfg.ActorRole = st.ActorRole
		cfg.PolicyVersion = st.PolicyVersion
		cfg.DisableCoalescing = st.DisableCoalescing
		cfg.DisableDamping = st.DisableDamping
		cfg.BudgetTightPct = st.BudgetTightPct
		cfg.QuotaTightPct = st.QuotaTightPct
		cfg.StarvationWaitThreshold = st.StarvationWaitThreshold
		cfg.StallTurnThreshold = st.StallTurnThreshold
	} else if ce, ok := svc.evaluator.(*collective.CogitamusEvaluator); ok {
		st := ce.Settings()
		cfg.ActorRole = st.ActorRole
		cfg.PolicyVersion = st.PolicyVersion
		cfg.DisableCoalescing = st.DisableCoalescing
		cfg.DisableDamping = st.DisableDamping
		cfg.BudgetTightPct = st.BudgetTightPct
		cfg.QuotaTightPct = st.QuotaTightPct
		cfg.StarvationWaitThreshold = st.StarvationWaitThreshold
		cfg.StallTurnThreshold = st.StallTurnThreshold
	}
	return cfg
}

// captureWholeTurnShadowLocked snapshots an immutable, deep-cloned copy of the
// pre-evaluation inputs strictly BEFORE s.evaluator.Evaluate runs, with zero
// mutations and zero invocations of optional host callbacks (CandidateSplits,
// CandidateMerges, GraphValidator, WorkforceArbitrator, Clock.NowUTC, or
// inference models). Those callback outputs are captured once from the legacy
// evaluator's own EvaluationTrace / InferenceTrace in buildWholeTurnShadowJob.
func (s *Service) captureWholeTurnShadowLocked(builtSnap contract.DecisionSnapshot) *wholeTurnShadowCapture {
	minimal := &wholeTurnShadowCapture{
		swarmID: builtSnap.SwarmID,
		snap:    contract.DecisionSnapshot{SnapshotID: builtSnap.SnapshotID},
	}
	closed, full := s.shadow.admissionState()
	if closed {
		minimal.preClosed = true
		return minimal
	}

	var evalCfg collective.Config
	switch ev := s.evaluator.(type) {
	case *collective.DeterministicEvaluator:
		evalCfg = ev.Settings()
	case *collective.CogitamusEvaluator:
		evalCfg = ev.Settings()
	case *collective.DeliberativeEvaluator:
		minimal.isDeliberative = true
		minimal.supported = false
		return minimal
	default:
		minimal.supported = false
		return minimal
	}

	if full {
		minimal.supported = true
		minimal.preDroppedFull = true
		return minimal
	}

	policyVer := evalCfg.PolicyVersion
	if strings.TrimSpace(policyVer) == "" {
		policyVer = collective.DefaultDeterministicPolicyVersion
	}
	snap := builtSnap.Clone()
	capData := &wholeTurnShadowCapture{
		swarmID:              snap.SwarmID,
		snap:                 snap,
		capturedAt:           snap.ObservedAt,
		indexAttached:        evalCfg.Index != nil,
		withinScope:          true,
		policyVersion:        policyVer,
		actorRole:            evalCfg.ActorRole,
		disableCoalescing:    evalCfg.DisableCoalescing,
		disableDamping:       evalCfg.DisableDamping,
		hadOptionalCallbacks: evalCfg.WorkforceArbitrator != nil || evalCfg.CandidateSplits != nil || evalCfg.CandidateMerges != nil,
		supported:            true,
	}
	if evalCfg.Index != nil {
		capData.evalCtx = evalCfg.Index.ReadEvalContext(snap.SwarmID)
		capData.hasEvalCtx = true
	}
	return capData
}

func (s *Service) buildWholeTurnShadowJob(
	capData *wholeTurnShadowCapture,
	evaluated contract.DecisionBatch,
	trace *collective.InferenceTrace,
	detTrace *collective.EvaluationTrace,
) wholeTurnShadowJob {
	if capData.preClosed || capData.preDroppedFull || !capData.supported {
		return wholeTurnShadowJob{
			capture:          *capData,
			legacyBatch:      contract.DecisionBatch{DecisionID: evaluated.DecisionID},
			supported:        capData.supported,
			deliberatedPass2: capData.isDeliberative || evaluated.Deliberation != nil,
		}
	}
	if detTrace == nil {
		return wholeTurnShadowJob{
			capture:          *capData,
			legacyBatch:      contract.DecisionBatch{DecisionID: evaluated.DecisionID},
			supported:        false,
			deliberatedPass2: capData.isDeliberative || evaluated.Deliberation != nil,
		}
	}
	cp := *capData
	if detTrace.ArbitratorCalled {
		if detTrace.ArbitratorErrored {
			cp.arbOutcome = &shadow.ArbitratorOutcome{
				Present: true,
				Errored: true,
			}
		} else {
			planCopy := detTrace.ArbitratorPlan
			cp.arbOutcome = &shadow.ArbitratorOutcome{
				Present: true,
				Plan:    &planCopy,
			}
		}
	}
	if detTrace.ProbeSplitsCalled {
		v := detTrace.ProbeSplitsNonEmpty
		cp.probeHasSplits = &v
	}
	if detTrace.ProbeMergesCalled {
		v := detTrace.ProbeMergesNonEmpty
		cp.probeHasMerges = &v
	}
	if detTrace.GraphSplitsCalled {
		cp.hasCandidateSplits = true
		if len(detTrace.GraphSplits) > 0 {
			cp.splits = make([]shadow.FrozenSplitCandidate, len(detTrace.GraphSplits))
			for i, item := range detTrace.GraphSplits {
				cp.splits[i] = shadow.FrozenSplitCandidate{
					Spec:                  item.Spec,
					ValidatorRejected:     item.ValidatorRejected,
					ValidatorRejectReason: item.ValidatorRejectReason,
				}
			}
		}
	}
	if detTrace.GraphMergesCalled {
		cp.hasCandidateMerges = true
		if len(detTrace.GraphMerges) > 0 {
			cp.merges = make([]shadow.FrozenMergeCandidate, len(detTrace.GraphMerges))
			for i, item := range detTrace.GraphMerges {
				cp.merges[i] = shadow.FrozenMergeCandidate{
					Spec:                  item.Spec,
					ValidatorRejected:     item.ValidatorRejected,
					ValidatorRejectReason: item.ValidatorRejectReason,
				}
			}
		}
	}
	evalAt := cp.capturedAt
	if !evaluated.EvaluatedAt.IsZero() {
		evalAt = evaluated.EvaluatedAt
	}
	job := wholeTurnShadowJob{
		capture:              cp,
		legacyBatch:          collective.CloneDecisionBatch(evaluated),
		evalAt:               evalAt,
		coalescedHit:         detTrace.CoalescedHit,
		hadOptionalCallbacks: cp.hadOptionalCallbacks,
		supported:            cp.supported,
		deliberatedPass2:     cp.isDeliberative || evaluated.Deliberation != nil,
	}
	if trace != nil {
		if trace.Fallback {
			job.fallback = true
			job.fallbackReason = contract.ReasonFallbackDeterministic
		} else if trace.HasAdvice {
			adv := trace.Advice
			job.advice = &adv
		}
	} else if evaluated.Fallback {
		job.fallback = true
		job.fallbackReason = evaluated.FallbackReason
	}
	return job
}
