package evidence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// DefaultMaxTurns bounds retained full TurnDetail / DecisionCard records.
	DefaultMaxTurns = 256
	// DefaultMaxTimelinePoints bounds retained UI sparkline timeline samples.
	DefaultMaxTimelinePoints = 1024
	// DefaultMaxOutcomes bounds retained observed outcomes eligible for Memoria export.
	DefaultMaxOutcomes = 512
	// DefaultMaxReceipts bounds retained sanitized terminal receipt summaries.
	DefaultMaxReceipts = 512
	// DefaultMaxSeenIDs bounds idempotency/dedupe tables so long-running daemons
	// remain strictly O(1) bounded in memory.
	DefaultMaxSeenIDs = 4096
)

// Compile-time check that *Store satisfies Package B's frozen EvidenceSink.
var _ contract.EvidenceSink = (*Store)(nil)

// Config tunes bounded retention, packing limits, clock injection, and optional
// Memoria publication policy for Store. Zero values select safe bounded defaults.
type Config struct {
	MaxTurns           int
	MaxTimelinePoints  int
	MaxMissedIntervals int
	MaxOutcomes        int
	MaxReceipts        int
	MaxLatencySamples  int
	MaxTrackedSwarms   int
	MaxPolicyLabels    int
	MaxSeenIDs         int
	ExactPackingLimit  int
	MaxKnownGap        time.Duration
	MemoriaPolicy      MemoriaPolicy
	Clock              contract.Clock
}

func (c Config) withDefaults() Config {
	if c.MaxTurns <= 0 {
		c.MaxTurns = DefaultMaxTurns
	}
	if c.MaxTimelinePoints <= 0 {
		c.MaxTimelinePoints = DefaultMaxTimelinePoints
	}
	if c.MaxMissedIntervals <= 0 {
		c.MaxMissedIntervals = DefaultMaxMissedIntervals
	}
	if c.MaxOutcomes <= 0 {
		c.MaxOutcomes = DefaultMaxOutcomes
	}
	if c.MaxReceipts <= 0 {
		c.MaxReceipts = DefaultMaxReceipts
	}
	if c.MaxLatencySamples <= 0 {
		c.MaxLatencySamples = DefaultMaxLatencySamples
	}
	if c.MaxTrackedSwarms <= 0 {
		c.MaxTrackedSwarms = DefaultMaxTrackedSwarms
	}
	if c.MaxPolicyLabels <= 0 {
		c.MaxPolicyLabels = DefaultMaxPolicyLabels
	}
	if c.MaxSeenIDs <= 0 {
		c.MaxSeenIDs = DefaultMaxSeenIDs
	}
	if c.ExactPackingLimit <= 0 {
		c.ExactPackingLimit = DefaultExactPackingLimit
	}
	return c
}

// TimelinePoint is one compact bounded UI time-series entry suitable for
// AuxPane charts and delta streaming.
type TimelinePoint struct {
	Seq                 uint64             `json:"seq"`
	ObservedAt          time.Time          `json:"observed_at"`
	Phase               contract.TurnPhase `json:"phase"`
	Active              int                `json:"active"`
	Starting            int                `json:"starting"`
	Draining            int                `json:"draining"`
	AdditionalOpenings  int                `json:"additional_openings"`
	TargetActive        int                `json:"target_active"`
	ReadyWorkCount      int                `json:"ready_work_count"`
	EligibleReviewCount int                `json:"eligible_review_count"`
	EvaluationLatencyMs float64            `json:"evaluation_latency_ms"`
	Fallback            bool               `json:"fallback,omitempty"`
}

// MemoriaBoundaryStatus surfaces read-only advisory/export posture to AuxPane
// and status views without exposing raw private data or granting authority.
type MemoriaBoundaryStatus struct {
	LastAdvisoryCheck *AdvisoryCheckResult  `json:"last_advisory_check,omitempty"`
	LastExport        *ExportResult         `json:"last_export,omitempty"`
	StarterMemoria    *StarterMemoriaStatus `json:"starter_memoria,omitempty"`
	BufferedVerified  int                   `json:"buffered_verified_outcomes"`
	ForecastsRejected uint64                `json:"forecasts_rejected"`
	HeldOutExcluded   uint64                `json:"held_out_excluded"`
	ApprovedRoomCount int                   `json:"approved_room_count"`
}

// UIOverview is the single compact read-only payload intended for AuxPane
// initial hydration and ETag/since_seq delta refreshes (Revision 5 §8.2).
// Reading it makes zero model calls and grants zero capacity authority.
type UIOverview struct {
	SchemaVersion     string                     `json:"schema_version"`
	Revision          uint64                     `json:"revision"`
	DeltaTruncated    bool                       `json:"delta_truncated,omitempty"`
	LatestCard        *CardSummary               `json:"latest_card,omitempty"`
	Cards             []CardSummary              `json:"cards,omitempty"`
	Metrics           OperationalMetricsSnapshot `json:"metrics"`
	MissedParallelism MissedParallelismSummary   `json:"missed_parallelism"`
	Pool              *OperatorPoolView          `json:"pool,omitempty"`
	Memoria           MemoriaBoundaryStatus      `json:"memoria"`
	RetainedTurnCount int                        `json:"retained_turn_count"`
	RetainedTurnCap   int                        `json:"retained_turn_cap"`
	EvictedTurnCount  uint64                     `json:"evicted_turn_count,omitempty"`
}

type boundedStringMap struct {
	cap   int
	items map[string]string
	order []string
}

func newBoundedStringMap(capacity int) *boundedStringMap {
	if capacity <= 0 {
		capacity = DefaultMaxSeenIDs
	}
	return &boundedStringMap{
		cap:   capacity,
		items: make(map[string]string),
	}
}

func (b *boundedStringMap) get(k string) (string, bool) {
	v, ok := b.items[k]
	return v, ok
}

func (b *boundedStringMap) put(k, v string) {
	if _, exists := b.items[k]; exists {
		b.items[k] = v
		return
	}
	if len(b.order) >= b.cap {
		evict := b.order[0]
		b.order = b.order[1:]
		delete(b.items, evict)
	}
	b.items[k] = v
	b.order = append(b.order, k)
}

type boundedTurnSeqTracker struct {
	maxSeen int
	seen    map[contract.TurnDedupeKey]struct{}
	seenOrd []contract.TurnDedupeKey
	lastSeq map[contract.TurnStreamKey]uint64
	seqOrd  []contract.TurnStreamKey
}

func newBoundedTurnSeqTracker(maxSeen int) *boundedTurnSeqTracker {
	if maxSeen <= 0 {
		maxSeen = DefaultMaxSeenIDs
	}
	return &boundedTurnSeqTracker{
		maxSeen: maxSeen,
		seen:    make(map[contract.TurnDedupeKey]struct{}),
		lastSeq: make(map[contract.TurnStreamKey]uint64),
	}
}

func (t *boundedTurnSeqTracker) observe(ev contract.TurnEvent) contract.SequenceObserveResult {
	dk := ev.DedupeKey()
	sk := ev.StreamKey()
	if _, dup := t.seen[dk]; dup {
		return contract.SequenceObserveResult{
			Duplicate:   true,
			ExpectedSeq: t.lastSeq[sk] + 1,
			ObservedSeq: ev.MonotonicSeq,
		}
	}
	if len(t.seenOrd) >= t.maxSeen {
		evict := t.seenOrd[0]
		t.seenOrd = t.seenOrd[1:]
		delete(t.seen, evict)
	}
	t.seen[dk] = struct{}{}
	t.seenOrd = append(t.seenOrd, dk)

	prev, exists := t.lastSeq[sk]
	expected := prev + 1
	res := contract.SequenceObserveResult{
		ExpectedSeq: expected,
		ObservedSeq: ev.MonotonicSeq,
	}
	if ev.MonotonicSeq < expected {
		res.OutOfOrder = true
		return res
	}
	if ev.MonotonicSeq > expected {
		res.GapDetected = true
		res.MissingCount = ev.MonotonicSeq - expected
	}
	if !exists && len(t.seqOrd) >= t.maxSeen {
		evict := t.seqOrd[0]
		t.seqOrd = t.seqOrd[1:]
		delete(t.lastSeq, evict)
	}
	if !exists {
		t.seqOrd = append(t.seqOrd, sk)
	}
	t.lastSeq[sk] = ev.MonotonicSeq
	return res
}

type receiptSummary struct {
	ReceiptID         string                     `json:"receipt_id"`
	FinalState        contract.ExecutionState    `json:"final_state"`
	TerminationReason contract.TerminationReason `json:"termination_reason"`
	Disposition       contract.ReasonCode        `json:"disposition"`
	ClosedAtUTC       time.Time                  `json:"closed_at_utc"`
}

// Store is the concurrency-safe, strictly bounded Package H evidence store
// implementing contract.EvidenceSink and exposing read-only projections for
// AuxPane UI, status commands, operational telemetry, and optional Memoria export.
//
// Visibility-boundary invariant:
// Every mutating method validates inputs, enforces redaction/privacy, computes
// canonical digests, and checks idempotency/conflict rules BEFORE committing.
// Once inside the critical section, all linked views (turn cards, timeline,
// metrics, and monotonic Store revision) advance together atomically. An error,
// cancelled context, conflict, or pre-commit interruption leaves zero partial
// state visible.
type Store struct {
	cfg Config

	mu  sync.RWMutex
	seq uint64

	// Bounded turn decision cards & details (FIFO eviction).
	turns            []TurnDetail
	turnByDecisionID map[string]int // maps sanitized DecisionID -> index in turns
	rawToCleanDecID  map[string]string
	turnCounter      uint64
	evictedTurns     uint64
	oldestRetainedSq uint64

	// Bounded timeline points.
	timeline          []TimelinePoint
	oldestTimelineSeq uint64

	// Bounded idempotency / conflict trackers.
	seenDecisions     *boundedStringMap
	seenActionResults *boundedStringMap
	seenOutcomes      *boundedStringMap
	seenReceipts      *boundedStringMap

	// Bounded verified outcomes eligible for optional Memoria export.
	// Strictly excludes predicted/forecast outcomes and held-out traces.
	exportBuffer []ExportCandidate

	// Bounded sanitized receipt summaries.
	receipts []receiptSummary

	// Sub-trackers.
	missed   *MissedParallelismTracker
	metrics  *metricsCollector
	turnSeqs *boundedTurnSeqTracker

	// Read-only pool status projection.
	hasPool  bool
	poolView OperatorPoolView

	// Read-only Memoria advisory/export posture.
	lastAdvisory  *AdvisoryCheckResult
	lastExport    *ExportResult
	starterStatus *StarterMemoriaStatus

	// Optional unexported hooks for deterministic visibility-boundary tests.
	beforeCommitHook func() error
	afterCommitHook  func() error
}

// NewStore creates a strictly bounded Store configured with cfg defaults.
func NewStore(cfg Config) *Store {
	c := cfg.withDefaults()
	return &Store{
		cfg:               c,
		turns:             make([]TurnDetail, 0, min(c.MaxTurns, 64)),
		turnByDecisionID:  make(map[string]int),
		rawToCleanDecID:   make(map[string]string),
		timeline:          make([]TimelinePoint, 0, min(c.MaxTimelinePoints, 128)),
		seenDecisions:     newBoundedStringMap(c.MaxSeenIDs),
		seenActionResults: newBoundedStringMap(c.MaxSeenIDs),
		seenOutcomes:      newBoundedStringMap(c.MaxSeenIDs),
		seenReceipts:      newBoundedStringMap(c.MaxSeenIDs),
		exportBuffer:      make([]ExportCandidate, 0, min(c.MaxOutcomes, 64)),
		receipts:          make([]receiptSummary, 0, min(c.MaxReceipts, 64)),
		missed: NewMissedParallelismTracker(TrackerConfig{
			ExactPackingLimit: c.ExactPackingLimit,
			MaxIntervals:      c.MaxMissedIntervals,
			MaxTrackedSwarms:  c.MaxTrackedSwarms,
			MaxSeenEvents:     c.MaxSeenIDs,
			MaxKnownGap:       c.MaxKnownGap,
		}),
		metrics:  newMetricsCollector(c.MaxLatencySamples, c.MaxPolicyLabels),
		turnSeqs: newBoundedTurnSeqTracker(c.MaxSeenIDs),
	}
}

// RecordDecision validates snap + batch, projects a privacy-safe DecisionCard
// and TurnDetail, and atomically commits the card, timeline point, and
// operational metrics (contract.EvidenceSink).
func (s *Store) RecordDecision(ctx context.Context, snap contract.DecisionSnapshot, batch contract.DecisionBatch) error {
	return s.RecordDecisionWithOptions(ctx, snap, batch, ProjectOptions{})
}

// RecordDecisionWithOptions validates snap + batch with explicit ProjectOptions
// (such as a per-turn StarterMemoriaStatus snapshot) and commits atomically.
func (s *Store) RecordDecisionWithOptions(ctx context.Context, snap contract.DecisionSnapshot, batch contract.DecisionBatch, opts ProjectOptions) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	if err := snap.Validate(); err != nil {
		return err
	}
	if err := batch.Validate(); err != nil {
		return err
	}
	if snap.SwarmID != batch.SwarmID || snap.SnapshotID != batch.SnapshotID {
		return fmt.Errorf("%w: decision batch (%s/%s) does not match snapshot (%s/%s)",
			contract.ErrInvalidDecision, batch.SwarmID, batch.SnapshotID, snap.SwarmID, snap.SnapshotID)
	}
	batchDigest, err := canonicalDigest(struct {
		SnapshotDigest string                 `json:"snapshot_digest"`
		Batch          contract.DecisionBatch `json:"batch"`
	}{
		SnapshotDigest: batch.SnapshotDigest,
		Batch:          batch,
	})
	if err != nil {
		return err
	}

	// Prepare and validate full privacy-safe projection outside lock.
	prepared, err := ProjectDecision(snap, batch, opts)
	if err != nil {
		return err
	}
	if err := AuditPublicPayload(prepared); err != nil {
		return fmt.Errorf("decision projection audit failed: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if prevDigest, seen := s.seenDecisions.get(batch.DecisionID); seen {
		if prevDigest == batchDigest {
			return nil
		}
		return fmt.Errorf("%w: decision_id %q", ErrDecisionConflict, SanitizeMetricLabel(batch.DecisionID))
	}
	if s.beforeCommitHook != nil {
		if err := s.beforeCommitHook(); err != nil {
			return err
		}
	}

	// === VISIBILITY POINT ===
	s.seq++
	s.turnCounter++
	prepared.Seq = s.seq
	prepared.Card.TurnSequence = s.turnCounter
	prepared.RenderedText = RenderCardText(prepared.Card)
	if prepared.StarterMemoria == nil && s.starterStatus != nil {
		prepared.StarterMemoria = cloneStarterMemoriaStatus(s.starterStatus)
	}

	s.seenDecisions.put(batch.DecisionID, batchDigest)
	s.appendTurnLocked(batch.DecisionID, prepared)
	s.appendTimelineLocked(TimelinePoint{
		Seq:                 s.seq,
		ObservedAt:          batch.EvaluatedAt,
		Phase:               snap.TriggerPhase,
		Active:              prepared.Card.Workforce.Active,
		Starting:            prepared.Card.Workforce.Starting,
		Draining:            prepared.Card.Workforce.Draining,
		AdditionalOpenings:  prepared.Card.Workforce.AdditionalOpenings,
		TargetActive:        prepared.Card.TargetActive,
		ReadyWorkCount:      prepared.Card.ReadyWorkCount,
		EligibleReviewCount: prepared.Card.EligibleReviewCount,
		EvaluationLatencyMs: prepared.EvaluationLatencyMs,
		Fallback:            prepared.Card.Fallback,
	})
	s.metrics.recordDecision(snap, batch)

	if s.afterCommitHook != nil {
		if err := s.afterCommitHook(); err != nil {
			return err
		}
	}
	return nil
}

// RecordActionResult records an action dispatch/apply receipt, updating the
// corresponding TurnDetail card summary if still retained (contract.EvidenceSink).
func (s *Store) RecordActionResult(ctx context.Context, res contract.ActionResult) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	if err := res.Validate(); err != nil {
		return err
	}
	dedupeKey := res.DecisionID + "|" + res.ActionID + "|" + string(res.Status) + "|" + res.ReceiptRef
	digest, err := canonicalDigest(res)
	if err != nil {
		return err
	}
	cleanReceiptRef := ""
	if res.ReceiptRef != "" {
		cleanReceiptRef = SanitizeMetricLabel(res.ReceiptRef)
	}
	zeroClaim := res.IsZeroClaimNoOp()
	var claimedCopy *int
	if res.ActualClaimedCount != nil {
		v := *res.ActualClaimedCount
		claimedCopy = &v
	}
	cleanRejections, rejRedacted := SanitizePairRejections(res.RejectionReasons)
	if len(cleanRejections) > 0 {
		if err := AuditPublicPayload(cleanRejections); err != nil {
			return fmt.Errorf("action rejection reasons audit failed: %w", err)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if prev, seen := s.seenActionResults.get(dedupeKey); seen {
		if prev == digest {
			return nil
		}
	}
	if s.beforeCommitHook != nil {
		if err := s.beforeCommitHook(); err != nil {
			return err
		}
	}

	// === VISIBILITY POINT ===
	s.seq++
	s.seenActionResults.put(dedupeKey, digest)
	s.metrics.recordActionResult(res)

	if idx, ok := s.lookupTurnIndexLocked(res.DecisionID); ok {
		turn := &s.turns[idx]
		cleanActionID := SanitizeMetricLabel(res.ActionID)
		for i := range turn.Actions {
			if turn.Actions[i].ActionID == res.ActionID || turn.Actions[i].ActionID == cleanActionID {
				turn.Actions[i].Status = res.Status
				turn.Actions[i].StatusReason = res.Reason
				turn.Actions[i].ReceiptRef = cleanReceiptRef
				turn.Actions[i].PendingLaunchCount = res.PendingLaunchCount
				turn.Actions[i].ActualClaimedCount = claimedCopy
				turn.Actions[i].ZeroClaimNoOp = zeroClaim
				turn.Actions[i].RejectionReasons = clonePairRejectionViews(cleanRejections)
				turn.RedactedFields += rejRedacted
				break
			}
		}
		if res.PendingLaunchCount > turn.Card.Workforce.Starting {
			if turn.Card.Workforce.MaxMemberSlots == 0 ||
				turn.Card.Workforce.Active+res.PendingLaunchCount <= turn.Card.Workforce.MaxMemberSlots {
				turn.Card.Workforce.Starting = res.PendingLaunchCount
			}
		}
		turn.Seq = s.seq
		refreshOutcomeSummary(turn)
	}

	if s.afterCommitHook != nil {
		if err := s.afterCommitHook(); err != nil {
			return err
		}
	}
	return nil
}

// RecordOutcome records an observed downstream outcome (contract.EvidenceSink).
// Predicted/forecast outcomes are strictly rejected with ErrForecastAsObservation.
func (s *Store) RecordOutcome(ctx context.Context, outcome contract.Outcome) error {
	return s.RecordOutcomeCandidate(ctx, ExportCandidate{Outcome: outcome})
}

// RecordOutcomeCandidate records an observed outcome with explicit forecast and
// held-out provenance flags (Revision 5 §8.3):
//   - Predicted/forecast outcomes are rejected fail-closed with
//     ErrForecastAsObservation (leaving operational metrics and export buffer untouched).
//   - Held-out observed traces update private operational metrics and decision
//     cards, while staying strictly excluded from the Memoria export buffer.
func (s *Store) RecordOutcomeCandidate(ctx context.Context, cand ExportCandidate) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	if err := ValidateObservedOutcome(cand); err != nil {
		if errors.Is(err, ErrForecastAsObservation) {
			s.mu.Lock()
			s.metrics.forecastsRejected++
			if idx, ok := s.lookupTurnIndexLocked(cand.Outcome.DecisionID); ok {
				s.turns[idx].ForecastsExcluded++
			}
			s.mu.Unlock()
		}
		return err
	}

	digest, err := canonicalDigest(cand.Outcome)
	if err != nil {
		return err
	}
	cleanRefs, _ := SanitizeEvidenceRefs(cand.Outcome.EvidenceRefs)
	cleanPolicy := SanitizeMetricLabel(cand.Outcome.PolicyVersion)
	cleanProfile := ""
	if cand.Outcome.ProfileID != "" {
		cleanProfile = SanitizeMetricLabel(cand.Outcome.ProfileID)
	}
	cleanOutcomeID := SanitizeMetricLabel(cand.Outcome.OutcomeID)
	var usageCopy *contract.ObservedResourceUsage
	if cand.Outcome.ObservedUsage != nil {
		u := *cand.Outcome.ObservedUsage
		usageCopy = &u
	}
	view := OutcomeView{
		OutcomeID:         cleanOutcomeID,
		Status:            cand.Outcome.Status,
		PolicyVersion:     cleanPolicy,
		WorkloadClass:     cand.Outcome.WorkloadClass,
		ProfileID:         cleanProfile,
		VerifiedProgress:  cand.Outcome.VerifiedProgress,
		ObservedUsage:     usageCopy,
		EvidenceRefs:      cleanRefs,
		RecordedAt:        cand.Outcome.RecordedAt,
		ForecastSeparated: true,
	}
	if err := AuditPublicPayload(view); err != nil {
		return fmt.Errorf("outcome view audit failed: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if prev, seen := s.seenOutcomes.get(cand.Outcome.OutcomeID); seen {
		if prev == digest {
			return nil
		}
		return fmt.Errorf("%w: outcome_id %q", ErrOutcomeConflict, cleanOutcomeID)
	}
	if s.beforeCommitHook != nil {
		if err := s.beforeCommitHook(); err != nil {
			return err
		}
	}

	// === VISIBILITY POINT ===
	s.seq++
	s.seenOutcomes.put(cand.Outcome.OutcomeID, digest)
	s.metrics.recordOutcome(cand.Outcome)

	if cand.IsHeldOut {
		s.metrics.heldOutExcluded++
	} else if cand.Outcome.WorkloadClass.Valid() {
		// Strip ForecastRef and UnchosenAlternatives from export buffer copy.
		sanitizedCand := ExportCandidate{
			Outcome: contract.Outcome{
				SchemaVersion:    cand.Outcome.SchemaVersion,
				OutcomeID:        cleanOutcomeID,
				DecisionID:       SanitizeMetricLabel(cand.Outcome.DecisionID),
				ActionIDs:        []string{"observed"},
				SwarmID:          OpaqueSwarmKey(cand.Outcome.SwarmID),
				PolicyVersion:    cleanPolicy,
				WorkloadClass:    cand.Outcome.WorkloadClass,
				ProfileID:        cleanProfile,
				Status:           cand.Outcome.Status,
				VerifiedProgress: cand.Outcome.VerifiedProgress,
				ObservedUsage:    usageCopy,
				RecordedAt:       cand.Outcome.RecordedAt,
			},
		}
		if len(s.exportBuffer) >= s.cfg.MaxOutcomes {
			s.exportBuffer = s.exportBuffer[1:]
		}
		s.exportBuffer = append(s.exportBuffer, sanitizedCand)
	}

	if idx, ok := s.lookupTurnIndexLocked(cand.Outcome.DecisionID); ok {
		turn := &s.turns[idx]
		turn.Outcomes = append(turn.Outcomes, view)
		turn.Seq = s.seq
		refreshOutcomeSummary(turn)
	}

	if s.afterCommitHook != nil {
		if err := s.afterCommitHook(); err != nil {
			return err
		}
	}
	return nil
}

// RecordTerminalReceipt settles physical execution resource metrics and
// settlement counters while keeping task acceptance strictly separate
// (contract.EvidenceSink).
func (s *Store) RecordTerminalReceipt(ctx context.Context, receipt contract.TerminalReceipt) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	if err := receipt.Validate(); err != nil {
		return err
	}
	digest, err := canonicalDigest(receipt)
	if err != nil {
		return err
	}
	summary := receiptSummary{
		ReceiptID:         SanitizeMetricLabel(receipt.ReceiptID),
		FinalState:        receipt.FinalState,
		TerminationReason: receipt.TerminationReason,
		Disposition:       receipt.Disposition,
		ClosedAtUTC:       receipt.Lifecycle.ClosedAtUTC,
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if prev, seen := s.seenReceipts.get(receipt.ReceiptID); seen {
		if prev == digest {
			return nil
		}
		return fmt.Errorf("%w: receipt_id %q", ErrReceiptConflict, summary.ReceiptID)
	}
	if s.beforeCommitHook != nil {
		if err := s.beforeCommitHook(); err != nil {
			return err
		}
	}

	// === VISIBILITY POINT ===
	s.seq++
	s.seenReceipts.put(receipt.ReceiptID, digest)
	if len(s.receipts) >= s.cfg.MaxReceipts {
		s.receipts = s.receipts[1:]
	}
	s.receipts = append(s.receipts, summary)
	s.metrics.recordTerminalReceipt(receipt)
	if s.hasPool {
		s.poolView.LaunchFailures = s.metrics.quality.LaunchFailures
	}

	if s.afterCommitHook != nil {
		if err := s.afterCommitHook(); err != nil {
			return err
		}
	}
	return nil
}

// RecordMissedParallelism validates and stores a precomputed
// MissedParallelismSample (contract.EvidenceSink).
func (s *Store) RecordMissedParallelism(ctx context.Context, sample contract.MissedParallelismSample) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	if _, err := sample.ComputeMissedTaskSeconds(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.beforeCommitHook != nil {
		if err := s.beforeCommitHook(); err != nil {
			return err
		}
	}
	if err := s.missed.RecordSample(sample); err != nil {
		return err
	}
	s.seq++
	if s.afterCommitHook != nil {
		if err := s.afterCommitHook(); err != nil {
			return err
		}
	}
	return nil
}

// RecordPhaseLatency records decision, launch, execution, contraction,
// admission, and queue latencies (contract.EvidenceSink).
func (s *Store) RecordPhaseLatency(ctx context.Context, sample contract.PhaseLatencySample) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.metrics.recordPhaseLatency(sample); err != nil {
		return err
	}
	s.seq++
	return nil
}

// ObservePoolState evaluates an event-indexed shared-pool state transition and
// closes the preceding missed-parallelism interval without double-counting
// shared free CPU, RAM, or accelerators across swarms.
func (s *Store) ObservePoolState(ctx context.Context, ev PoolStateEvent) (*contract.MissedParallelismSample, JointFitResult, error) {
	if err := checkCtx(ctx); err != nil {
		return nil, JointFitResult{}, err
	}
	if err := ev.Validate(); err != nil {
		return nil, JointFitResult{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	sample, fit, err := s.missed.ObserveState(ev)
	if err != nil {
		return nil, JointFitResult{}, err
	}
	s.seq++
	return sample, fit, nil
}

// ObserveTurnEvent ingests a normalized contract.TurnEvent to update per-runtime
// coverage, missing hooks, sequence gaps, and duplicate/out-of-order counters.
func (s *Store) ObserveTurnEvent(ctx context.Context, ev contract.TurnEvent) (contract.SequenceObserveResult, error) {
	if err := checkCtx(ctx); err != nil {
		return contract.SequenceObserveResult{}, err
	}
	if err := ev.Validate(); err != nil {
		return contract.SequenceObserveResult{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	seqRes := s.turnSeqs.observe(ev)
	s.metrics.recordTurnEvent(ev, seqRes)
	s.seq++
	return seqRes, nil
}

// RecordDriverCoverage registers or updates driver turn-hook coverage metadata.
func (s *Store) RecordDriverCoverage(statuses []contract.DriverCoverageStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.metrics.recordDriverCoverage(statuses)
	s.seq++
}

// RecordPoolStatus projects a contract.PoolStatusSnapshot into the read-only
// OperatorPoolView.
func (s *Store) RecordPoolStatus(ctx context.Context, snap contract.PoolStatusSnapshot) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	view, err := ProjectPoolStatus(snap, s.metrics.quality.LaunchFailures)
	if err != nil {
		return err
	}
	if err := AuditPublicPayload(view); err != nil {
		return fmt.Errorf("pool status audit failed: %w", err)
	}
	s.poolView = view
	s.hasPool = true
	s.seq++
	return nil
}

// RecordGoalLifecycle records primary end-to-end goal progress/completion times.
func (s *Store) RecordGoalLifecycle(ctx context.Context, sample GoalLifecycleSample) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.metrics.recordGoalLifecycle(sample); err != nil {
		return err
	}
	s.seq++
	return nil
}

// RecordOperationalEvent increments one explicit separate quality/reliability
// counter (rework, abandoned runs, duplicate work, failed handoffs, dissent,
// reversals, launch failures, or extra billable calls).
func (s *Store) RecordOperationalEvent(ctx context.Context, kind OperationalEventKind, rt contract.RuntimeKind, role contract.MemberRole, count uint64) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.metrics.recordOperationalEvent(kind, rt, role, count); err != nil {
		return err
	}
	if s.hasPool {
		s.poolView.LaunchFailures = s.metrics.quality.LaunchFailures
	}
	s.seq++
	return nil
}

// CheckMemoriaAdvisory evaluates a MemoriaPin fail-closed and caches the
// read-only status for UI inspection without altering scheduling authority.
func (s *Store) CheckMemoriaAdvisory(pin *contract.MemoriaPin, nowUTC time.Time) AdvisoryCheckResult {
	if nowUTC.IsZero() {
		nowUTC = s.nowUTC()
	}
	res := CheckMemoriaPin(pin, nowUTC)
	s.mu.Lock()
	cp := res
	s.lastAdvisory = &cp
	s.seq++
	s.mu.Unlock()
	return res
}

// RecordStarterMemoriaStatus sanitizes, audits, and atomically publishes the
// read-only Pillar 2 Starter Memoria status for UI and diagnostic inspection.
// Recording status never grants routing or capacity authority.
func (s *Store) RecordStarterMemoriaStatus(ctx context.Context, status StarterMemoriaStatus) (StarterMemoriaStatus, error) {
	if err := checkCtx(ctx); err != nil {
		return StarterMemoriaStatus{}, err
	}
	if status.ObservedAt.IsZero() {
		status.ObservedAt = s.nowUTC()
	}
	clean := SanitizeStarterMemoriaStatus(status)
	if err := AuditPublicPayload(clean); err != nil {
		return StarterMemoriaStatus{}, fmt.Errorf("starter memoria status audit failed: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.beforeCommitHook != nil {
		if err := s.beforeCommitHook(); err != nil {
			return StarterMemoriaStatus{}, err
		}
	}

	// === VISIBILITY POINT ===
	s.starterStatus = cloneStarterMemoriaStatus(&clean)
	s.seq++

	if s.afterCommitHook != nil {
		if err := s.afterCommitHook(); err != nil {
			return clean, err
		}
	}
	return *cloneStarterMemoriaStatus(&clean), nil
}

// StarterMemoriaStatus returns a deep copy of the latest redacted Starter
// Memoria status, if one has been recorded.
func (s *Store) StarterMemoriaStatus() (StarterMemoriaStatus, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.starterStatus == nil {
		return StarterMemoriaStatus{}, false
	}
	return *cloneStarterMemoriaStatus(s.starterStatus), true
}

// ExportVerifiedOutcomes aggregates buffered observed, non-forecast,
// non-held-out outcomes and publishes an atomic SHA-256 snapshot to room when
// Store's MemoriaPolicy permits. When Memoria is missing or disallowed,
// publication is skipped cleanly while private operational metrics stay intact.
func (s *Store) ExportVerifiedOutcomes(
	ctx context.Context,
	dir string,
	room string,
	expectedPrev string,
	nowUTC time.Time,
	hook *PublishHook,
) (ExportResult, error) {
	if err := checkCtx(ctx); err != nil {
		return ExportResult{}, err
	}
	if nowUTC.IsZero() {
		nowUTC = s.nowUTC()
	}

	s.mu.RLock()
	policy := s.cfg.MemoriaPolicy
	buffered := slices.Clone(s.exportBuffer)
	s.mu.RUnlock()

	if err := policy.CheckPublishAllowed(room, MemoriaExportSchema); err != nil {
		cleanReason, _ := SanitizePublicText(err.Error(), "memoria export skipped")
		res := ExportResult{
			Published:  false,
			Skipped:    true,
			SkipReason: cleanReason,
			Room:       SanitizeMetricLabel(room),
		}
		s.mu.Lock()
		cp := res
		s.lastExport = &cp
		s.mu.Unlock()
		return res, err
	}
	if strings.TrimSpace(dir) == "" {
		res := ExportResult{
			Published:  false,
			Skipped:    true,
			SkipReason: "memoria directory not configured; skipping export",
			Room:       room,
		}
		s.mu.Lock()
		cp := res
		s.lastExport = &cp
		s.mu.Unlock()
		return res, nil
	}

	records, _, _, err := AggregateVerifiedOutcomes(buffered)
	if err != nil {
		return ExportResult{}, err
	}
	res, err := PublishVerifiedSnapshot(dir, room, expectedPrev, records, nowUTC, policy, hook)
	s.mu.Lock()
	if err == nil || res.Skipped {
		cp := res
		s.lastExport = &cp
		s.seq++
	}
	s.mu.Unlock()
	return res, err
}

// --- Read-Only UI and Package I Query API ---

// Revision returns the monotonic store revision for ETag / delta checks.
func (s *Store) Revision() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.seq
}

// Overview returns the compact read-only operator overview payload intended for
// AuxPane (GET /api/swarms/{id}?view=ui) and delta polling.
func (s *Store) Overview(sinceSeq uint64, maxCards int) UIOverview {
	s.mu.RLock()
	defer s.mu.RUnlock()

	cards, truncated := s.listCardsLocked(sinceSeq, maxCards)
	var latestCard *CardSummary
	if len(s.turns) > 0 {
		c := cardSummaryFromDetail(s.turns[len(s.turns)-1])
		latestCard = &c
	}
	var poolCopy *OperatorPoolView
	if s.hasPool {
		p := clonePoolView(s.poolView)
		poolCopy = &p
	}

	return UIOverview{
		SchemaVersion:     contract.SchemaVersion,
		Revision:          s.seq,
		DeltaTruncated:    truncated,
		LatestCard:        latestCard,
		Cards:             cards,
		Metrics:           s.metrics.snapshot(),
		MissedParallelism: s.missed.Snapshot(),
		Pool:              poolCopy,
		Memoria:           s.memoriaStatusLocked(),
		RetainedTurnCount: len(s.turns),
		RetainedTurnCap:   s.cfg.MaxTurns,
		EvictedTurnCount:  s.evictedTurns,
	}
}

// ListCards returns compact CardSummary entries strictly after sinceSeq,
// capped to limit (defaults to all retained when limit <= 0).
func (s *Store) ListCards(sinceSeq uint64, limit int) (cards []CardSummary, latestSeq uint64, truncated bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cards, truncated = s.listCardsLocked(sinceSeq, limit)
	return cards, s.seq, truncated
}

// TurnDetail returns a deep-copied full TurnDetail (all 8 dispositions,
// ordered action views, observed outcomes, "Why didn't we expand?", and §8.2
// rendered text) for lazy AuxPane detail hydration.
func (s *Store) TurnDetail(decisionID string) (TurnDetail, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	idx, ok := s.lookupTurnIndexLocked(decisionID)
	if !ok {
		return TurnDetail{}, false
	}
	return cloneTurnDetail(s.turns[idx]), true
}

// Timeline returns bounded time-series points strictly after sinceSeq.
func (s *Store) Timeline(sinceSeq uint64, limit int) (points []TimelinePoint, latestSeq uint64, truncated bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if sinceSeq > 0 && s.oldestTimelineSeq > 0 && sinceSeq+1 < s.oldestTimelineSeq {
		truncated = true
	}
	out := make([]TimelinePoint, 0, len(s.timeline))
	for _, pt := range s.timeline {
		if pt.Seq > sinceSeq {
			out = append(out, pt)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
		truncated = true
	}
	return out, s.seq, truncated
}

// MetricsSnapshot returns a deep copy of privacy-safe operational metrics.
func (s *Store) MetricsSnapshot() OperationalMetricsSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.metrics.snapshot()
}

// MissedParallelismSnapshot returns a deep copy of event-indexed missed
// parallelism metrics (exact, lower-bound, unknown gaps, and latent splits).
func (s *Store) MissedParallelismSnapshot() MissedParallelismSummary {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.missed.Snapshot()
}

// OperatorPoolSnapshot returns the latest read-only OperatorPoolView, if any.
func (s *Store) OperatorPoolSnapshot() (OperatorPoolView, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.hasPool {
		return OperatorPoolView{}, false
	}
	return clonePoolView(s.poolView), true
}

// MemoriaStatus returns the read-only Memoria advisory/export posture.
func (s *Store) MemoriaStatus() MemoriaBoundaryStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.memoriaStatusLocked()
}

// AuditAllPublicViews runs contract.DecisionCard.ValidatePublicSafe() and
// AuditPublicPayload across every read-only UI view in the store.
func (s *Store) AuditAllPublicViews() error {
	overview := s.Overview(0, 0)
	if err := AuditPublicPayload(overview); err != nil {
		return fmt.Errorf("overview audit: %w", err)
	}
	for _, cs := range overview.Cards {
		if err := cs.Card.ValidatePublicSafe(); err != nil {
			return fmt.Errorf("card %s ValidatePublicSafe: %w", cs.DecisionID, err)
		}
		if detail, ok := s.TurnDetail(cs.DecisionID); ok {
			if err := AuditPublicPayload(detail); err != nil {
				return fmt.Errorf("turn detail %s audit: %w", cs.DecisionID, err)
			}
		}
	}
	if st, ok := s.StarterMemoriaStatus(); ok {
		if err := AuditPublicPayload(st); err != nil {
			return fmt.Errorf("starter memoria status audit: %w", err)
		}
	}
	timeline, _, _ := s.Timeline(0, 0)
	if err := AuditPublicPayload(timeline); err != nil {
		return fmt.Errorf("timeline audit: %w", err)
	}
	return nil
}

// --- Internal helpers ---

func (s *Store) appendTurnLocked(rawDecisionID string, detail TurnDetail) {
	if len(s.turns) >= s.cfg.MaxTurns {
		evicted := s.turns[0]
		s.turns = s.turns[1:]
		s.evictedTurns++
		delete(s.turnByDecisionID, evicted.Card.DecisionID)
		for rawID, cleanID := range s.rawToCleanDecID {
			if cleanID == evicted.Card.DecisionID {
				delete(s.rawToCleanDecID, rawID)
			}
		}
		// Rebuild compact index after FIFO shift.
		for i := range s.turns {
			s.turnByDecisionID[s.turns[i].Card.DecisionID] = i
		}
		if len(s.turns) > 0 {
			s.oldestRetainedSq = s.turns[0].Seq
		}
	}
	idx := len(s.turns)
	s.turns = append(s.turns, detail)
	s.turnByDecisionID[detail.Card.DecisionID] = idx
	if rawDecisionID != detail.Card.DecisionID {
		s.rawToCleanDecID[rawDecisionID] = detail.Card.DecisionID
	}
	if len(s.turns) == 1 {
		s.oldestRetainedSq = detail.Seq
	}
}

func (s *Store) appendTimelineLocked(pt TimelinePoint) {
	if len(s.timeline) >= s.cfg.MaxTimelinePoints {
		s.timeline = s.timeline[1:]
		if len(s.timeline) > 0 {
			s.oldestTimelineSeq = s.timeline[0].Seq
		}
	}
	s.timeline = append(s.timeline, pt)
	if len(s.timeline) == 1 {
		s.oldestTimelineSeq = pt.Seq
	}
}

func (s *Store) lookupTurnIndexLocked(decisionID string) (int, bool) {
	if idx, ok := s.turnByDecisionID[decisionID]; ok {
		return idx, true
	}
	if cleanID, ok := s.rawToCleanDecID[decisionID]; ok {
		idx, ok2 := s.turnByDecisionID[cleanID]
		return idx, ok2
	}
	clean := SanitizeMetricLabel(decisionID)
	idx, ok := s.turnByDecisionID[clean]
	return idx, ok
}

func (s *Store) listCardsLocked(sinceSeq uint64, limit int) ([]CardSummary, bool) {
	truncated := sinceSeq > 0 && s.oldestRetainedSq > 0 && sinceSeq+1 < s.oldestRetainedSq
	out := make([]CardSummary, 0, len(s.turns))
	for _, d := range s.turns {
		if d.Seq > sinceSeq {
			out = append(out, cardSummaryFromDetail(d))
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
		truncated = true
	}
	return out, truncated
}

func (s *Store) memoriaStatusLocked() MemoriaBoundaryStatus {
	st := MemoriaBoundaryStatus{
		BufferedVerified:  len(s.exportBuffer),
		ForecastsRejected: s.metrics.forecastsRejected,
		HeldOutExcluded:   s.metrics.heldOutExcluded,
		ApprovedRoomCount: len(s.cfg.MemoriaPolicy.ApprovedRooms),
	}
	if s.lastAdvisory != nil {
		cp := *s.lastAdvisory
		st.LastAdvisoryCheck = &cp
	}
	if s.lastExport != nil {
		cp := *s.lastExport
		st.LastExport = &cp
	}
	if s.starterStatus != nil {
		st.StarterMemoria = cloneStarterMemoriaStatus(s.starterStatus)
	}
	return st
}

func (s *Store) nowUTC() time.Time {
	if s.cfg.Clock != nil {
		return s.cfg.Clock.NowUTC()
	}
	return time.Now().UTC()
}

func cardSummaryFromDetail(d TurnDetail) CardSummary {
	cardCopy := d.Card
	cardCopy.Dispositions = cloneEightDispositions(d.Card.Dispositions)
	cardCopy.BlockerCounts = maps.Clone(d.Card.BlockerCounts)
	cardCopy.ActionSummary = slices.Clone(d.Card.ActionSummary)

	var delibDepth int
	var challengeChanged, revertedToRule bool
	if d.Deliberation != nil {
		delibDepth = d.Deliberation.Depth
		challengeChanged = d.Deliberation.ChallengeChanged
		revertedToRule = d.Deliberation.RevertedToRule
	}
	hasBlockerOverlay := false
	for _, dv := range d.Dispositions {
		if dv.BlockerOverlay != nil {
			hasBlockerOverlay = true
			break
		}
	}
	zeroClaimNoOpCount := 0
	for _, av := range d.Actions {
		if av.ZeroClaimNoOp {
			zeroClaimNoOpCount++
		}
	}

	return CardSummary{
		Seq:                d.Seq,
		DecisionID:         d.Card.DecisionID,
		TurnSequence:       d.Card.TurnSequence,
		Phase:              d.Card.Phase,
		PolicyVersion:      d.Card.PolicyVersion,
		Fallback:           d.Card.Fallback,
		Active:             d.Card.Workforce.Active,
		PendingLaunches:    d.Card.Workforce.Starting,
		Draining:           d.Card.Workforce.Draining,
		AdditionalOpening:  d.Card.Workforce.AdditionalOpenings,
		ReadyWorkCount:     d.Card.ReadyWorkCount,
		EligibleReviews:    d.Card.EligibleReviewCount,
		TargetActive:       d.Card.TargetActive,
		ActionCount:        len(d.Actions),
		NoChangeReason:     d.NoChangeReason,
		OutcomeSummary:     d.Card.OutcomeSummary,
		EvaluatedAt:        d.EvaluatedAt,
		Card:               cardCopy,
		DeliberationDepth:  delibDepth,
		ChallengeChanged:   challengeChanged,
		RevertedToRule:     revertedToRule,
		HasBlockerOverlay:  hasBlockerOverlay,
		ZeroClaimNoOpCount: zeroClaimNoOpCount,
	}
}

func clonePoolView(v OperatorPoolView) OperatorPoolView {
	out := v
	out.Envelope = v.Envelope.Clone()
	out.Used = v.Used.Clone()
	out.HeldUnsettled = v.HeldUnsettled.Clone()
	out.Free = v.Free.Clone()
	return out
}

func canonicalDigest(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func checkCtx(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}
