package contract

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

// EvidenceRef is an opaque, privacy-safe reference to a verified artifact,
// checkpoint, receipt, or diagnostic signal. Raw prompts, transcripts, and
// arbitrary host file paths are forbidden.
type EvidenceRef struct {
	Kind   string `json:"kind"`
	RefID  string `json:"ref_id"`
	Digest string `json:"digest,omitempty"`
}

// Validate checks that e is well-formed and free of unsafe raw path syntax.
func (e EvidenceRef) Validate() error {
	if strings.TrimSpace(e.Kind) == "" || strings.TrimSpace(e.RefID) == "" {
		return fmt.Errorf("%w: evidence ref requires kind and ref_id", ErrInvalidEvent)
	}
	if err := validateOpaqueToken("evidence.kind", e.Kind); err != nil {
		return err
	}
	if err := validateOpaqueToken("evidence.ref_id", e.RefID); err != nil {
		return err
	}
	if e.Digest != "" && !isLowerHex64(e.Digest) {
		return fmt.Errorf("%w: evidence digest %q must be 64 lowercase hex chars", ErrInvalidEvent, e.Digest)
	}
	return nil
}

// ProgressDelta tracks verified progress separately from chatter or retries.
// Per Revision 5 §§1.2 and 5, messages, heartbeats, and retries alone never
// constitute verified progress.
type ProgressDelta struct {
	AcceptedOutputs       int           `json:"accepted_outputs,omitempty"`
	VerifiedCheckpoints   int           `json:"verified_checkpoints,omitempty"`
	UnlockedDependencies  int           `json:"unlocked_dependencies,omitempty"`
	ResolvedUncertainties int           `json:"resolved_uncertainties,omitempty"`
	Elapsed               time.Duration `json:"elapsed_ns,omitempty"`
	Retries               int           `json:"retries,omitempty"`
	Messages              int           `json:"messages,omitempty"`
	Heartbeats            int           `json:"heartbeats,omitempty"`
}

// Validate checks that all counters are non-negative.
func (p ProgressDelta) Validate() error {
	if p.AcceptedOutputs < 0 || p.VerifiedCheckpoints < 0 ||
		p.UnlockedDependencies < 0 || p.ResolvedUncertainties < 0 ||
		p.Elapsed < 0 || p.Retries < 0 || p.Messages < 0 || p.Heartbeats < 0 {
		return fmt.Errorf("%w: progress delta counters must be non-negative", ErrInvalidEvent)
	}
	return nil
}

// HasVerifiedProgress reports whether any verifiable state advancement occurred.
// Messages, heartbeats, and retries are explicitly excluded.
func (p ProgressDelta) HasVerifiedProgress() bool {
	return p.AcceptedOutputs > 0 ||
		p.VerifiedCheckpoints > 0 ||
		p.UnlockedDependencies > 0 ||
		p.ResolvedUncertainties > 0
}

// SplitCandidateHint is a bounded local observation from Cogito suggesting that
// an active or pending task may contain independent parallel sub-work.
type SplitCandidateHint struct {
	CandidateID               string `json:"candidate_id"`
	ScopeDigest               string `json:"scope_digest"`
	EstimatedChildren         int    `json:"estimated_children"`
	SharedMutableOutput       bool   `json:"shared_mutable_output,omitempty"`
	HasIsolatedOutputsAndJoin bool   `json:"has_isolated_outputs_and_join,omitempty"`
}

// IsParallelSafe reports whether this hint respects the Revision 5 §1.4 shared
// mutable generated output rule.
func (h SplitCandidateHint) IsParallelSafe() bool {
	if h.EstimatedChildren < 2 {
		return false
	}
	if h.SharedMutableOutput && !h.HasIsolatedOutputsAndJoin {
		return false
	}
	return true
}

// CogitoObservation is the compact, zero-extra-LLM-call local evaluation
// produced by an individual agent at a logical turn boundary (Revision 5 §1.3).
type CogitoObservation struct {
	ChangedSinceCheckpoint bool                 `json:"changed_since_checkpoint"`
	Progress               ProgressDelta        `json:"progress"`
	Blocker                BlockerKind          `json:"blocker"`
	BlockerReason          ReasonCode           `json:"blocker_reason,omitempty"`
	SmallerProfileFeasible bool                 `json:"smaller_profile_feasible,omitempty"`
	SuggestedProfileID     string               `json:"suggested_profile_id,omitempty"`
	SplitCandidates        []SplitCandidateHint `json:"split_candidates,omitempty"`
	SafeHandoffPoint       bool                 `json:"safe_handoff_point,omitempty"`
	SafeYieldPoint         bool                 `json:"safe_yield_point,omitempty"`
	MissingFactRef         string               `json:"missing_fact_ref,omitempty"`
	EvidenceRefs           []EvidenceRef        `json:"evidence_refs,omitempty"`
}

// Validate checks that a CogitoObservation is well-formed and bounded.
func (o CogitoObservation) Validate() error {
	if err := o.Progress.Validate(); err != nil {
		return err
	}
	if !o.Blocker.Valid() {
		return fmt.Errorf("%w: unknown blocker kind %q", ErrInvalidEvent, o.Blocker)
	}
	if o.BlockerReason != "" && !o.BlockerReason.Valid() {
		return fmt.Errorf("%w: unknown blocker reason %q", ErrInvalidEvent, o.BlockerReason)
	}
	if o.SmallerProfileFeasible && strings.TrimSpace(o.SuggestedProfileID) == "" {
		return fmt.Errorf("%w: smaller_profile_feasible requires suggested_profile_id", ErrInvalidEvent)
	}
	if o.MissingFactRef != "" {
		if err := validateOpaqueToken("missing_fact_ref", o.MissingFactRef); err != nil {
			return err
		}
	}
	for i, ref := range o.EvidenceRefs {
		if err := ref.Validate(); err != nil {
			return fmt.Errorf("cogito.evidence_refs[%d]: %w", i, err)
		}
	}
	return nil
}

// HasBlocker reports whether o carries an explicit non-none local blocker.
func (o CogitoObservation) HasBlocker() bool {
	return o.Blocker != "" && o.Blocker != BlockerNone
}

// ToBlockerOverlay projects o's explicit local blocker into a BlockerOverlay
// annotated with scoped coverage flags, returning nil when no blocker is set.
func (o CogitoObservation) ToBlockerOverlay(fallbackReason ReasonCode, scopedCoverageGap, eventCoverageKnown bool) *BlockerOverlay {
	if !o.HasBlocker() || !o.Blocker.Valid() {
		return nil
	}
	reason := o.BlockerReason
	if !reason.Valid() {
		reason = fallbackReason
	}
	if !reason.Valid() {
		reason = ReasonMissingEvidence
	}
	return &BlockerOverlay{
		Blocker:            o.Blocker,
		Reason:             reason,
		MissingFactRef:     o.MissingFactRef,
		ScopedCoverageGap:  scopedCoverageGap,
		EventCoverageKnown: eventCoverageKnown,
	}
}

// TurnDedupeKey uniquely identifies an event emission for idempotent
// deduplication by source and event ID (Revision 5 §5).
type TurnDedupeKey struct {
	Source  EventSource `json:"source"`
	EventID string      `json:"event_id"`
}

// TurnStreamKey identifies a monotonic sequence stream for gap detection.
type TurnStreamKey struct {
	Runtime            RuntimeKind `json:"runtime"`
	SessionIncarnation string      `json:"session_incarnation"`
	SwarmID            string      `json:"swarm_id"`
	MemberName         string      `json:"member_name"`
}

// TurnEvent normalizes a managed planning/execution turn boundary or a
// non-turn capacity/lifecycle trigger into one versioned event record.
type TurnEvent struct {
	SchemaVersion       string             `json:"schema_version"`
	EventID             string             `json:"event_id"`
	Source              EventSource        `json:"source"`
	Runtime             RuntimeKind        `json:"runtime"`
	SessionIncarnation  string             `json:"session_incarnation"`
	SwarmID             string             `json:"swarm_id"`
	RootSwarmID         string             `json:"root_swarm_id"`
	MemberName          string             `json:"member_name,omitempty"`
	MemberRole          MemberRole         `json:"member_role,omitempty"`
	LogicalTurnID       string             `json:"logical_turn_id"`
	Phase               TurnPhase          `json:"phase"`
	MonotonicSeq        uint64             `json:"monotonic_seq"`
	TaskName            string             `json:"task_name,omitempty"`
	TaskGeneration      uint64             `json:"task_generation,omitempty"`
	ObservedAt          time.Time          `json:"observed_at"`
	BootElapsed         time.Duration      `json:"boot_elapsed_ns"`
	Progress            ProgressDelta      `json:"progress"`
	EvidenceRefs        []EvidenceRef      `json:"evidence_refs,omitempty"`
	MissingHook         bool               `json:"missing_hook,omitempty"`
	CoverageGapReason   ReasonCode         `json:"coverage_gap_reason,omitempty"`
	CorrectionOfEventID string             `json:"correction_of_event_id,omitempty"`
	Cogito              *CogitoObservation `json:"cogito,omitempty"`
}

// DedupeKey returns the (Source, EventID) key used for event deduplication.
func (e TurnEvent) DedupeKey() TurnDedupeKey {
	return TurnDedupeKey{Source: e.Source, EventID: e.EventID}
}

// StreamKey returns the stream identity over which MonotonicSeq must advance.
func (e TurnEvent) StreamKey() TurnStreamKey {
	return TurnStreamKey{
		Runtime:            e.Runtime,
		SessionIncarnation: e.SessionIncarnation,
		SwarmID:            e.SwarmID,
		MemberName:         e.MemberName,
	}
}

// Validate verifies required identity, schema, sequence, and privacy fields.
func (e TurnEvent) Validate() error {
	if e.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: turn event schema %q", ErrIncompatibleSchema, e.SchemaVersion)
	}
	if strings.TrimSpace(e.EventID) == "" {
		return fmt.Errorf("%w: missing event_id", ErrInvalidEvent)
	}
	if !e.Source.Valid() {
		return fmt.Errorf("%w: unknown source %q", ErrInvalidEvent, e.Source)
	}
	if !e.Runtime.Valid() {
		return fmt.Errorf("%w: unknown runtime %q", ErrInvalidEvent, e.Runtime)
	}
	if strings.TrimSpace(e.SessionIncarnation) == "" {
		return fmt.Errorf("%w: missing session_incarnation", ErrInvalidEvent)
	}
	if strings.TrimSpace(e.SwarmID) == "" || strings.TrimSpace(e.RootSwarmID) == "" {
		return fmt.Errorf("%w: missing swarm_id or root_swarm_id", ErrInvalidEvent)
	}
	if strings.TrimSpace(e.LogicalTurnID) == "" {
		return fmt.Errorf("%w: missing logical_turn_id", ErrInvalidEvent)
	}
	if !e.Phase.Valid() {
		return fmt.Errorf("%w: unknown phase %q", ErrInvalidEvent, e.Phase)
	}
	if !e.Phase.IsNonTurnTrigger() {
		if strings.TrimSpace(e.MemberName) == "" {
			return fmt.Errorf("%w: turn phase %q requires member_name", ErrInvalidEvent, e.Phase)
		}
		if !e.MemberRole.Valid() {
			return fmt.Errorf("%w: turn phase %q requires valid member_role", ErrInvalidEvent, e.Phase)
		}
	} else if e.MemberRole != "" && !e.MemberRole.Valid() {
		return fmt.Errorf("%w: invalid member_role %q", ErrInvalidEvent, e.MemberRole)
	}
	if e.MonotonicSeq == 0 {
		return fmt.Errorf("%w: monotonic_seq must be >= 1", ErrInvalidEvent)
	}
	if e.TaskName != "" && e.TaskGeneration == 0 {
		return fmt.Errorf("%w: task_name %q requires task_generation >= 1", ErrInvalidEvent, e.TaskName)
	}
	if e.ObservedAt.IsZero() {
		return fmt.Errorf("%w: missing observed_at", ErrInvalidEvent)
	}
	if e.BootElapsed < 0 {
		return fmt.Errorf("%w: negative boot_elapsed_ns", ErrInvalidEvent)
	}
	if err := e.Progress.Validate(); err != nil {
		return err
	}
	if e.MissingHook && e.CoverageGapReason != "" && !e.CoverageGapReason.Valid() {
		return fmt.Errorf("%w: invalid coverage_gap_reason %q", ErrInvalidEvent, e.CoverageGapReason)
	}
	if e.CorrectionOfEventID != "" && e.CorrectionOfEventID == e.EventID {
		return fmt.Errorf("%w: correction_of_event_id cannot equal event_id", ErrInvalidEvent)
	}
	for i, ref := range e.EvidenceRefs {
		if err := ref.Validate(); err != nil {
			return fmt.Errorf("evidence_refs[%d]: %w", i, err)
		}
	}
	if e.Cogito != nil {
		if err := e.Cogito.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// SequenceObserveResult reports how TurnSequenceTracker classified an event.
type SequenceObserveResult struct {
	Duplicate    bool   `json:"duplicate,omitempty"`
	OutOfOrder   bool   `json:"out_of_order,omitempty"`
	GapDetected  bool   `json:"gap_detected,omitempty"`
	ExpectedSeq  uint64 `json:"expected_seq"`
	ObservedSeq  uint64 `json:"observed_seq"`
	MissingCount uint64 `json:"missing_count,omitempty"`
}

// TurnSequenceTracker enforces TurnEvent deduplication by (Source, EventID)
// and detects monotonic sequence gaps per stream (Revision 5 §5:257,265).
type TurnSequenceTracker struct {
	mu          sync.Mutex
	seen        map[TurnDedupeKey]struct{}
	lastSeq     map[TurnStreamKey]uint64
	missingGaps uint64
}

// NewTurnSequenceTracker constructs an empty concurrency-safe event tracker.
func NewTurnSequenceTracker() *TurnSequenceTracker {
	return &TurnSequenceTracker{
		seen:    make(map[TurnDedupeKey]struct{}),
		lastSeq: make(map[TurnStreamKey]uint64),
	}
}

// Observe validates ev, deduplicates identical (Source, EventID) deliveries,
// and reports any sequence gap or stale out-of-order sequence number.
func (t *TurnSequenceTracker) Observe(ev TurnEvent) (SequenceObserveResult, error) {
	if err := ev.Validate(); err != nil {
		return SequenceObserveResult{}, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	dk := ev.DedupeKey()
	if _, dup := t.seen[dk]; dup {
		return SequenceObserveResult{
			Duplicate:   true,
			ExpectedSeq: t.lastSeq[ev.StreamKey()] + 1,
			ObservedSeq: ev.MonotonicSeq,
		}, nil
	}
	t.seen[dk] = struct{}{}

	sk := ev.StreamKey()
	prev := t.lastSeq[sk]
	expected := prev + 1
	res := SequenceObserveResult{
		ExpectedSeq: expected,
		ObservedSeq: ev.MonotonicSeq,
	}
	if ev.MonotonicSeq < expected {
		res.OutOfOrder = true
		return res, nil
	}
	if ev.MonotonicSeq > expected {
		res.GapDetected = true
		res.MissingCount = ev.MonotonicSeq - expected
		t.missingGaps += res.MissingCount
	}
	t.lastSeq[sk] = ev.MonotonicSeq
	return res, nil
}

// TotalMissingEvents returns the cumulative count of sequence gaps observed.
func (t *TurnSequenceTracker) TotalMissingEvents() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.missingGaps
}
