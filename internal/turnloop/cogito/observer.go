package cogito

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Compile-time check that Observer satisfies contract.TurnObserver.
var _ contract.TurnObserver = (*Observer)(nil)

type inFlightObserverKey struct{}

// CommitStore optionally persists CommittedObservation records atomically at
// the Observer visibility boundary. If Commit returns an error, Observer leaves
// its in-memory state, TurnSequenceTracker, and downstream sinks untouched so
// retry recovers cleanly.
type CommitStore interface {
	Commit(ctx context.Context, rec CommittedObservation) error
}

// CommitStoreFunc adapts a function to CommitStore.
type CommitStoreFunc func(ctx context.Context, rec CommittedObservation) error

func (f CommitStoreFunc) Commit(ctx context.Context, rec CommittedObservation) error {
	return f(ctx, rec)
}

// EventSink receives committed observations strictly AFTER they cross the
// visibility boundary. The ctx passed to OnObserved carries an in-flight
// recursion guard so synchronous re-entry into Observer.ObserveTurn fails with
// ErrRecursiveEvent instead of recursing or deadlocking.
type EventSink interface {
	OnObserved(ctx context.Context, rec CommittedObservation) error
}

// EventSinkFunc adapts a function to EventSink.
type EventSinkFunc func(ctx context.Context, rec CommittedObservation) error

func (f EventSinkFunc) OnObserved(ctx context.Context, rec CommittedObservation) error {
	return f(ctx, rec)
}

// StreamProfileContext supplies optional active execution profile and usage
// metadata for a stream when Observer builds contract.CogitoInput.
type StreamProfileContext struct {
	ActiveProfileID   string
	ActiveVector      contract.ResourceVector
	AvailableProfiles []string
	ObservedPeakUsage *contract.ObservedResourceUsage
	OwnedPathsCount   int
}

// GapNotice describes an explicitly detected sequence gap or out-of-order
// delivery committed by Observer so upstream coordination can trigger resync.
type GapNotice struct {
	Stream        contract.TurnStreamKey
	EventID       string
	Source        contract.EventSource
	GapDetected   bool
	OutOfOrder    bool
	ExpectedSeq   uint64
	ObservedSeq   uint64
	MissingCount  uint64
	TotalMissing  uint64
	ObservedAtUTC time.Time
}

// CommittedObservation is the immutable visible record produced when one
// TurnEvent crosses the Observer visibility boundary.
type CommittedObservation struct {
	Event                      contract.TurnEvent
	Sequence                   contract.SequenceObserveResult
	RecordedAtUTC              time.Time
	RecordedBootElapsed        time.Duration
	PreviousCheckpointRef      string
	LastCheckpointRef          string
	CumulativeVerifiedProgress contract.ProgressDelta
}

// StreamSnapshot exposes a read-only point-in-time view of one observed turn
// stream.
type StreamSnapshot struct {
	Stream             contract.TurnStreamKey
	LastSeq            uint64
	CommittedCount     uint64
	MissingEvents      uint64
	GapCount           uint64
	OutOfOrderCount    uint64
	LastCheckpointRef  string
	LastLogicalTurnID  string
	LastEventID        string
	LastPhase          contract.TurnPhase
	RecentErrorCount   int
	CumulativeProgress contract.ProgressDelta
}

// ObserverStats reports deterministic diagnostic counters for one Observer.
// ExtraLLMCalls is structurally invariant at 0.
type ObserverStats struct {
	CommittedEvents      uint64
	NonTurnTriggers      uint64
	DuplicatesSuppressed uint64
	GapsDetected         uint64
	TotalMissingEvents   uint64
	OutOfOrderEvents     uint64
	CorrectionsApplied   uint64
	RecursiveBlocked     uint64
	SyntheticSuppressed  uint64
	PreCommitAborts      uint64
	PostCommitInterrupts uint64
	ExtraLLMCalls        uint64
}

// ObserverConfig configures a TurnObserver instance.
type ObserverConfig struct {
	Clock           contract.Clock
	Evaluator       contract.CogitoEvaluator
	Coverage        *CoverageRegistry
	CommitStore     CommitStore
	Sink            EventSink
	OnGap           func(ctx context.Context, notice GapNotice)
	ProfileResolver func(stream contract.TurnStreamKey) StreamProfileContext

	// BeforeVisibleHook runs strictly BEFORE the visibility commit point.
	// Returning an error aborts before any state becomes visible.
	BeforeVisibleHook func(ctx context.Context, ev contract.TurnEvent) error

	// AfterVisibleHook runs strictly AFTER the visibility commit point.
	// Returning an error simulates caller/ack interruption after visibility;
	// retrying the same (Source, EventID) deduplicates cleanly.
	AfterVisibleHook func(ctx context.Context, rec CommittedObservation) error
}

type streamState struct {
	version            uint64
	lastSeq            uint64
	hasSeq             bool
	committedCount     uint64
	missingEvents      uint64
	gapCount           uint64
	outOfOrderCount    uint64
	lastCheckpointRef  string
	lastLogicalTurnID  string
	lastEventID        string
	lastPhase          contract.TurnPhase
	recentErrorCount   int
	cumulativeProgress contract.ProgressDelta
}

// Observer implements contract.TurnObserver with strict deduplication, gap
// detection, privacy enforcement, non-recursive protection, honest coverage
// tracking, and an atomic visibility boundary.
type Observer struct {
	clock             contract.Clock
	evaluator         contract.CogitoEvaluator
	coverage          *CoverageRegistry
	commitStore       CommitStore
	sink              EventSink
	onGap             func(ctx context.Context, notice GapNotice)
	profileResolver   func(stream contract.TurnStreamKey) StreamProfileContext
	beforeVisibleHook func(ctx context.Context, ev contract.TurnEvent) error
	afterVisibleHook  func(ctx context.Context, rec CommittedObservation) error

	mu      sync.RWMutex
	tracker *contract.TurnSequenceTracker
	seen    map[contract.TurnDedupeKey]CommittedObservation
	streams map[contract.TurnStreamKey]*streamState
	history []CommittedObservation

	committedEvents      uint64
	nonTurnTriggers      uint64
	gapsDetected         uint64
	outOfOrderEvents     uint64
	correctionsApplied   uint64
	duplicatesSuppressed atomic.Uint64
	recursiveBlocked     atomic.Uint64
	syntheticSuppressed  atomic.Uint64
	preCommitAborts      atomic.Uint64
	postCommitInterrupts atomic.Uint64
}

type processClock struct {
	start  time.Time
	bootID string
}

func newDefaultClock() contract.Clock {
	return processClock{
		start:  time.Now(),
		bootID: "local-process",
	}
}

func (c processClock) Now() time.Time             { return time.Now().UTC() }
func (c processClock) NowUTC() time.Time          { return time.Now().UTC() }
func (c processClock) BootID() string             { return c.bootID }
func (c processClock) BootElapsed() time.Duration { return time.Since(c.start) }

// NewObserver constructs an Observer with safe, deterministic defaults.
func NewObserver(cfg ObserverConfig) *Observer {
	clk := cfg.Clock
	if clk == nil {
		clk = newDefaultClock()
	}
	eval := cfg.Evaluator
	if eval == nil {
		eval = NewEvaluator(EvaluatorConfig{})
	}
	cov := cfg.Coverage
	if cov == nil {
		cov = NewDefaultCoverageRegistry()
	}
	return &Observer{
		clock:             clk,
		evaluator:         eval,
		coverage:          cov,
		commitStore:       cfg.CommitStore,
		sink:              cfg.Sink,
		onGap:             cfg.OnGap,
		profileResolver:   cfg.ProfileResolver,
		beforeVisibleHook: cfg.BeforeVisibleHook,
		afterVisibleHook:  cfg.AfterVisibleHook,
		tracker:           contract.NewTurnSequenceTracker(),
		seen:              make(map[contract.TurnDedupeKey]CommittedObservation),
		streams:           make(map[contract.TurnStreamKey]*streamState),
	}
}

// ObserveTurn ingests one normalized TurnEvent through the visibility boundary:
//
//  1. Pre-visibility: checks recursion guard, context cancellation, synthetic
//     echo suppression, contract + privacy validation, fast-path read-only
//     dedupe, and pure local Cogito evaluation. No state mutates on error or
//     cancellation.
//  2. Visibility commit point: atomically deduplicates, stages sequence/gap
//     accounting, persists via optional CommitStore, and commits into
//     TurnSequenceTracker, stream state, and history together.
//  3. Post-visibility: invokes optional AfterVisibleHook, OnGap, and Sink with
//     a recursion-guarded context.
func (o *Observer) ObserveTurn(ctx context.Context, ev contract.TurnEvent) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Value(inFlightObserverKey{}) == o {
		o.recursiveBlocked.Add(1)
		return ErrRecursiveEvent
	}
	if err := ctx.Err(); err != nil {
		o.preCommitAborts.Add(1)
		return fmt.Errorf("%w: %v", ErrInterruptedPreCommit, err)
	}
	if isEcho, reason := isSyntheticEchoEvent(ev); isEcho {
		o.syntheticSuppressed.Add(1)
		o.recursiveBlocked.Add(1)
		return fmt.Errorf("%w: suppressed %s", ErrRecursiveEvent, reason)
	}
	if err := ValidateTurnEventPrivacy(ev); err != nil {
		return err
	}

	dedupeKey := ev.DedupeKey()
	streamKey := ev.StreamKey()
	needEval := ev.Cogito == nil && !ev.Phase.IsNonTurnTrigger()

	var prepared contract.TurnEvent
	var rec CommittedObservation
	var totalMissing uint64

	// Optimistic CAS loop over per-stream version ensures concurrent same-stream
	// calls never commit a CogitoObservation evaluated against stale
	// LastCheckpointRef / RecentErrorCount while keeping EvaluateLocal outside
	// o.mu so distinct streams never contend and pre-commit aborts mutate zero
	// visible state.
	for {
		if err := ctx.Err(); err != nil {
			o.preCommitAborts.Add(1)
			return fmt.Errorf("%w: %v", ErrInterruptedPreCommit, err)
		}

		// Pre-visibility read-only check: fast-path duplicate suppression and
		// versioned stream snapshot for pure Cogito evaluation.
		o.mu.RLock()
		if _, dup := o.seen[dedupeKey]; dup {
			o.mu.RUnlock()
			o.duplicatesSuppressed.Add(1)
			return nil
		}
		var lastCheckpoint string
		var recentErrors int
		var snapshotVer uint64
		if st, ok := o.streams[streamKey]; ok {
			lastCheckpoint = st.lastCheckpointRef
			recentErrors = st.recentErrorCount
			snapshotVer = st.version
		}
		o.mu.RUnlock()

		prepared = cloneTurnEvent(ev)
		if needEval {
			input := contract.CogitoInput{
				Event:             prepared,
				LastCheckpointRef: lastCheckpoint,
				RecentErrorCount:  recentErrors,
			}
			if o.profileResolver != nil {
				pctx := o.profileResolver(streamKey)
				input.ActiveProfileID = pctx.ActiveProfileID
				input.ActiveVector = pctx.ActiveVector.Clone()
				input.AvailableProfiles = slices.Clone(pctx.AvailableProfiles)
				if pctx.ObservedPeakUsage != nil {
					u := *pctx.ObservedPeakUsage
					input.ObservedPeakUsage = &u
				}
				input.OwnedPathsCount = pctx.OwnedPathsCount
			}

			obs, err := o.evaluator.EvaluateLocal(ctx, input)
			if err != nil {
				if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					o.preCommitAborts.Add(1)
					return fmt.Errorf("%w: %v", ErrInterruptedPreCommit, err)
				}
				return err
			}
			if err := ValidateObservationPrivacy(obs); err != nil {
				return err
			}
			prepared.Cogito = &obs
		}

		if o.beforeVisibleHook != nil {
			if err := o.beforeVisibleHook(ctx, cloneTurnEvent(prepared)); err != nil {
				o.preCommitAborts.Add(1)
				return fmt.Errorf("%w: %v", ErrInterruptedPreCommit, err)
			}
		}
		if err := ctx.Err(); err != nil {
			o.preCommitAborts.Add(1)
			return fmt.Errorf("%w: %v", ErrInterruptedPreCommit, err)
		}

		// ---- VISIBILITY COMMIT POINT ----
		o.mu.Lock()
		if _, dup := o.seen[dedupeKey]; dup {
			o.mu.Unlock()
			o.duplicatesSuppressed.Add(1)
			return nil
		}

		st := o.streams[streamKey]
		var currentVer uint64
		if st != nil {
			currentVer = st.version
		}
		if needEval && currentVer != snapshotVer {
			// Stream advanced concurrently while EvaluateLocal ran; refresh and
			// re-evaluate against the latest committed stream state.
			o.mu.Unlock()
			continue
		}

		prevCheckpoint := ""
		var prevCum contract.ProgressDelta
		if st != nil {
			prevCheckpoint = st.lastCheckpointRef
			prevCum = st.cumulativeProgress
		}

		seqRes := previewSequence(st, prepared.MonotonicSeq)
		nextCheckpoint := advanceCheckpointRef(prevCheckpoint, prepared)
		nextCum := addProgress(prevCum, prepared.Progress)

		rec = CommittedObservation{
			Event:                      prepared,
			Sequence:                   seqRes,
			RecordedAtUTC:              o.clock.NowUTC(),
			RecordedBootElapsed:        o.clock.BootElapsed(),
			PreviousCheckpointRef:      prevCheckpoint,
			LastCheckpointRef:          nextCheckpoint,
			CumulativeVerifiedProgress: nextCum,
		}

		if o.commitStore != nil {
			if err := o.commitStore.Commit(ctx, cloneCommittedObservation(rec)); err != nil {
				o.mu.Unlock()
				o.preCommitAborts.Add(1)
				return fmt.Errorf("%w: %v", ErrInterruptedPreCommit, err)
			}
		}

		// Apply in-memory state atomically now that visibility commit succeeded.
		trackerRes, err := o.tracker.Observe(prepared)
		if err != nil {
			o.mu.Unlock()
			return err
		}
		rec.Sequence = trackerRes
		o.applyCommittedLocked(streamKey, dedupeKey, rec)
		totalMissing = o.tracker.TotalMissingEvents()
		o.mu.Unlock()
		break
	}
	// ---- STATE IS NOW VISIBLE ----

	if prepared.MissingHook && prepared.MemberRole != "" && !prepared.Phase.IsNonTurnTrigger() {
		o.coverage.MarkGap(prepared.Runtime, prepared.MemberRole, coverageReasonOrDefault(prepared.CoverageGapReason))
	}

	if o.afterVisibleHook != nil {
		if err := o.afterVisibleHook(ctx, cloneCommittedObservation(rec)); err != nil {
			o.postCommitInterrupts.Add(1)
			return fmt.Errorf("%w: %v", ErrInterruptedPostCommit, err)
		}
	}
	if err := ctx.Err(); err != nil {
		o.postCommitInterrupts.Add(1)
		return fmt.Errorf("%w: %v", ErrInterruptedPostCommit, err)
	}

	guardedCtx := context.WithValue(ctx, inFlightObserverKey{}, o)
	if (rec.Sequence.GapDetected || rec.Sequence.OutOfOrder) && o.onGap != nil {
		o.onGap(guardedCtx, GapNotice{
			Stream:        streamKey,
			EventID:       prepared.EventID,
			Source:        prepared.Source,
			GapDetected:   rec.Sequence.GapDetected,
			OutOfOrder:    rec.Sequence.OutOfOrder,
			ExpectedSeq:   rec.Sequence.ExpectedSeq,
			ObservedSeq:   rec.Sequence.ObservedSeq,
			MissingCount:  rec.Sequence.MissingCount,
			TotalMissing:  totalMissing,
			ObservedAtUTC: rec.RecordedAtUTC,
		})
	}
	if o.sink != nil {
		if err := o.sink.OnObserved(guardedCtx, cloneCommittedObservation(rec)); err != nil {
			return err
		}
	}
	return nil
}

// Recover replays previously committed records (for example from a durable
// CommitStore after process crash/restart) into a fresh Observer without
// invoking CommitStore or Sink. Already-present (Source, EventID) records are
// ignored idempotently so recovery always leaves one consistent state.
func (o *Observer) Recover(records []CommittedObservation) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i, rec := range records {
		if err := ValidateTurnEventPrivacy(rec.Event); err != nil {
			return fmt.Errorf("recover record[%d]: %w", i, err)
		}
		dedupeKey := rec.Event.DedupeKey()
		if _, exists := o.seen[dedupeKey]; exists {
			continue
		}
		trackerRes, err := o.tracker.Observe(rec.Event)
		if err != nil {
			return fmt.Errorf("recover record[%d]: %w", i, err)
		}
		streamKey := rec.Event.StreamKey()
		st := o.streams[streamKey]
		prevCheckpoint := ""
		var prevCum contract.ProgressDelta
		if st != nil {
			prevCheckpoint = st.lastCheckpointRef
			prevCum = st.cumulativeProgress
		}
		cloned := cloneCommittedObservation(rec)
		cloned.Sequence = trackerRes
		cloned.PreviousCheckpointRef = prevCheckpoint
		cloned.LastCheckpointRef = advanceCheckpointRef(prevCheckpoint, cloned.Event)
		cloned.CumulativeVerifiedProgress = addProgress(prevCum, cloned.Event.Progress)
		o.applyCommittedLocked(streamKey, dedupeKey, cloned)
		if cloned.Event.MissingHook && cloned.Event.MemberRole != "" && !cloned.Event.Phase.IsNonTurnTrigger() {
			o.coverage.MarkGap(cloned.Event.Runtime, cloned.Event.MemberRole, coverageReasonOrDefault(cloned.Event.CoverageGapReason))
		}
	}
	return nil
}

// DriverCoverage returns the honest runtime-by-role coverage matrix.
func (o *Observer) DriverCoverage() []contract.DriverCoverageStatus {
	return o.coverage.Snapshot()
}

// CoverageRegistry returns the underlying CoverageRegistry so Package I can
// register exact wired driver/hook seams.
func (o *Observer) CoverageRegistry() *CoverageRegistry {
	return o.coverage
}

// Stats returns a point-in-time snapshot of observer metrics.
func (o *Observer) Stats() ObserverStats {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return ObserverStats{
		CommittedEvents:      o.committedEvents,
		NonTurnTriggers:      o.nonTurnTriggers,
		DuplicatesSuppressed: o.duplicatesSuppressed.Load(),
		GapsDetected:         o.gapsDetected,
		TotalMissingEvents:   o.tracker.TotalMissingEvents(),
		OutOfOrderEvents:     o.outOfOrderEvents,
		CorrectionsApplied:   o.correctionsApplied,
		RecursiveBlocked:     o.recursiveBlocked.Load(),
		SyntheticSuppressed:  o.syntheticSuppressed.Load(),
		PreCommitAborts:      o.preCommitAborts.Load(),
		PostCommitInterrupts: o.postCommitInterrupts.Load(),
		ExtraLLMCalls:        0,
	}
}

// StreamState returns a read-only snapshot of the committed state for stream.
func (o *Observer) StreamState(stream contract.TurnStreamKey) (StreamSnapshot, bool) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	st, ok := o.streams[stream]
	if !ok {
		return StreamSnapshot{}, false
	}
	return StreamSnapshot{
		Stream:             stream,
		LastSeq:            st.lastSeq,
		CommittedCount:     st.committedCount,
		MissingEvents:      st.missingEvents,
		GapCount:           st.gapCount,
		OutOfOrderCount:    st.outOfOrderCount,
		LastCheckpointRef:  st.lastCheckpointRef,
		LastLogicalTurnID:  st.lastLogicalTurnID,
		LastEventID:        st.lastEventID,
		LastPhase:          st.lastPhase,
		RecentErrorCount:   st.recentErrorCount,
		CumulativeProgress: st.cumulativeProgress,
	}, true
}

// Committed looks up one committed observation by its (Source, EventID) dedupe key.
func (o *Observer) Committed(source contract.EventSource, eventID string) (CommittedObservation, bool) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	rec, ok := o.seen[contract.TurnDedupeKey{Source: source, EventID: eventID}]
	if !ok {
		return CommittedObservation{}, false
	}
	return cloneCommittedObservation(rec), true
}

// History returns a deep-cloned slice of all committed observations in commit order.
func (o *Observer) History() []CommittedObservation {
	o.mu.RLock()
	defer o.mu.RUnlock()
	out := make([]CommittedObservation, len(o.history))
	for i, rec := range o.history {
		out[i] = cloneCommittedObservation(rec)
	}
	return out
}

// TotalMissingEvents returns the exact total number of missing monotonic
// sequence numbers recorded by the embedded contract.TurnSequenceTracker.
func (o *Observer) TotalMissingEvents() uint64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.tracker.TotalMissingEvents()
}

func (o *Observer) applyCommittedLocked(streamKey contract.TurnStreamKey, dedupeKey contract.TurnDedupeKey, rec CommittedObservation) {
	st, ok := o.streams[streamKey]
	if !ok {
		st = &streamState{}
		o.streams[streamKey] = st
	}
	st.version++
	if !st.hasSeq || rec.Event.MonotonicSeq > st.lastSeq {
		st.lastSeq = rec.Event.MonotonicSeq
		st.hasSeq = true
	}
	st.committedCount++
	if rec.Sequence.GapDetected {
		st.gapCount++
		st.missingEvents += rec.Sequence.MissingCount
		o.gapsDetected++
	}
	if rec.Sequence.OutOfOrder {
		st.outOfOrderCount++
		o.outOfOrderEvents++
	}
	st.lastCheckpointRef = rec.LastCheckpointRef
	if rec.Event.LogicalTurnID != "" {
		st.lastLogicalTurnID = rec.Event.LogicalTurnID
	}
	st.lastEventID = rec.Event.EventID
	st.lastPhase = rec.Event.Phase
	st.cumulativeProgress = rec.CumulativeVerifiedProgress

	switch rec.Event.Phase {
	case contract.PhaseFailed:
		st.recentErrorCount++
	case contract.PhaseCheckpoint, contract.PhasePostTurn:
		if rec.Event.Progress.HasVerifiedProgress() || (rec.Event.Cogito != nil && rec.Event.Cogito.ChangedSinceCheckpoint) {
			st.recentErrorCount = 0
		}
	}

	if rec.Event.Phase.IsNonTurnTrigger() {
		o.nonTurnTriggers++
	}
	if rec.Event.CorrectionOfEventID != "" {
		o.correctionsApplied++
	}
	o.committedEvents++

	stored := cloneCommittedObservation(rec)
	o.seen[dedupeKey] = stored
	o.history = append(o.history, stored)
}

func previewSequence(st *streamState, observedSeq uint64) contract.SequenceObserveResult {
	if st == nil || !st.hasSeq {
		res := contract.SequenceObserveResult{
			ExpectedSeq: 1,
			ObservedSeq: observedSeq,
		}
		if observedSeq > 1 {
			res.GapDetected = true
			res.MissingCount = observedSeq - 1
		}
		return res
	}
	expected := st.lastSeq + 1
	res := contract.SequenceObserveResult{
		ExpectedSeq: expected,
		ObservedSeq: observedSeq,
	}
	if observedSeq < expected {
		res.OutOfOrder = true
		return res
	}
	if observedSeq > expected {
		res.GapDetected = true
		res.MissingCount = observedSeq - expected
	}
	return res
}

func advanceCheckpointRef(prev string, ev contract.TurnEvent) string {
	if ev.Phase == contract.PhaseStartup || ev.Phase == contract.PhasePreTurn || ev.Phase.IsNonTurnTrigger() {
		return prev
	}
	if ref := ExtractCheckpointRef(ev.EvidenceRefs); ref != "" {
		return ref
	}
	if ev.Cogito != nil {
		if ref := ExtractCheckpointRef(ev.Cogito.EvidenceRefs); ref != "" {
			return ref
		}
	}
	return prev
}

func addProgress(a, b contract.ProgressDelta) contract.ProgressDelta {
	return contract.ProgressDelta{
		AcceptedOutputs:       a.AcceptedOutputs + b.AcceptedOutputs,
		VerifiedCheckpoints:   a.VerifiedCheckpoints + b.VerifiedCheckpoints,
		UnlockedDependencies:  a.UnlockedDependencies + b.UnlockedDependencies,
		ResolvedUncertainties: a.ResolvedUncertainties + b.ResolvedUncertainties,
		Elapsed:               a.Elapsed + b.Elapsed,
		Retries:               a.Retries + b.Retries,
		Messages:              a.Messages + b.Messages,
		Heartbeats:            a.Heartbeats + b.Heartbeats,
	}
}

func cloneTurnEvent(ev contract.TurnEvent) contract.TurnEvent {
	out := ev
	out.EvidenceRefs = slices.Clone(ev.EvidenceRefs)
	if ev.Cogito != nil {
		c := *ev.Cogito
		c.SplitCandidates = slices.Clone(ev.Cogito.SplitCandidates)
		c.EvidenceRefs = slices.Clone(ev.Cogito.EvidenceRefs)
		out.Cogito = &c
	}
	return out
}

func cloneCommittedObservation(rec CommittedObservation) CommittedObservation {
	out := rec
	out.Event = cloneTurnEvent(rec.Event)
	return out
}
