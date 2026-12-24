package contract

import (
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract/internal/decw5"
)

// EvidenceRef is an opaque, privacy-safe reference to a verified artifact,
// checkpoint, receipt, or diagnostic signal. Raw prompts, transcripts, and
// arbitrary host file paths are forbidden.
type EvidenceRef struct {
	Kind   string `json:"kind"`
	RefID  string `json:"ref_id"`
	Digest string `json:"digest,omitempty"`
}

// Validate checks that e is well-formed via Fari 5 AppValidateEvidenceRef.
func (e EvidenceRef) Validate() error {
	res := AppValidateEvidenceRef(contractClampStr(e.Kind, 256), contractClampStr(e.RefID, 256), contractClampStr(e.Digest, 256))
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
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

// Validate checks that all counters are non-negative via Fari 5 AppValidateProgressDelta.
func (p ProgressDelta) Validate() error {
	res := AppValidateProgressDelta(
		int64(p.AcceptedOutputs), int64(p.VerifiedCheckpoints), int64(p.UnlockedDependencies), int64(p.ResolvedUncertainties),
		int64(p.Elapsed), int64(p.Retries), int64(p.Messages), int64(p.Heartbeats),
	)
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	return nil
}

// HasVerifiedProgress reports whether any verifiable state advancement occurred via Fari 5.
func (p ProgressDelta) HasVerifiedProgress() bool {
	return AppProgressHasVerified(
		int64(p.AcceptedOutputs), int64(p.VerifiedCheckpoints), int64(p.UnlockedDependencies), int64(p.ResolvedUncertainties),
	)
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

// IsParallelSafe reports whether this hint respects Revision 5 §1.4 via Fari 5.
func (h SplitCandidateHint) IsParallelSafe() bool {
	return AppSplitHintParallelSafe(int64(h.EstimatedChildren), h.SharedMutableOutput, h.HasIsolatedOutputsAndJoin)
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
	if res, err := decw5.TryValidateCogitoHeader(
		o.Blocker.Valid(),
		o.BlockerReason == "",
		o.BlockerReason.Valid(),
		o.SmallerProfileFeasible,
		strings.TrimSpace(o.SuggestedProfileID) != "",
	); err == nil {
		if !res.Ok {
			switch res.Msg {
			case "bad_blocker":
				return fmt.Errorf("%w: unknown blocker kind %q", ErrInvalidEvent, o.Blocker)
			case "bad_blocker_reason":
				return fmt.Errorf("%w: unknown blocker reason %q", ErrInvalidEvent, o.BlockerReason)
			default:
				return contractErr(res.ErrCode, res.Msg)
			}
		}
	} else {
		if !o.Blocker.Valid() {
			return fmt.Errorf("%w: unknown blocker kind %q", ErrInvalidEvent, o.Blocker)
		}
		if o.BlockerReason != "" && !o.BlockerReason.Valid() {
			return fmt.Errorf("%w: unknown blocker reason %q", ErrInvalidEvent, o.BlockerReason)
		}
		if o.SmallerProfileFeasible && strings.TrimSpace(o.SuggestedProfileID) == "" {
			return fmt.Errorf("%w: smaller_profile_feasible requires suggested_profile_id", ErrInvalidEvent)
		}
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
	s := string(o.Blocker)
	if len(s) <= 64 && utf8.ValidString(s) {
		if ok, err := decw5.TryCogitoHasBlocker(s); err == nil {
			return ok
		}
	}
	return o.Blocker != "" && o.Blocker != BlockerNone
}

// ToBlockerOverlay projects o's explicit local blocker via Fari 5 AppCogitoBlockerOverlayReason.
func (o CogitoObservation) ToBlockerOverlay(fallbackReason ReasonCode, scopedCoverageGap, eventCoverageKnown bool) *BlockerOverlay {
	r := AppCogitoBlockerOverlayReason(
		contractClampStr(string(o.Blocker), 64), contractClampStr(string(o.BlockerReason), 64), o.BlockerReason.Valid(),
		contractClampStr(string(fallbackReason), 64), fallbackReason.Valid(),
	)
	if !r.F0 {
		return nil
	}
	return &BlockerOverlay{
		Blocker:            o.Blocker,
		Reason:             ReasonCode(r.F1),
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

// Validate verifies required identity, schema, sequence, and privacy fields via Fari 5.
func (e TurnEvent) Validate() error {
	res := AppValidateTurnEvent(F5TurnEventValidateIn{
		SchemaOk:            e.SchemaVersion == SchemaVersion,
		EventId:             contractClampStr(e.EventID, 256),
		Source:              contractClampStr(string(e.Source), 32),
		Runtime:             contractClampStr(string(e.Runtime), 32),
		SessionIncarnation:  contractClampStr(e.SessionIncarnation, 256),
		SwarmId:             contractClampStr(e.SwarmID, 256),
		RootSwarmId:         contractClampStr(e.RootSwarmID, 256),
		LogicalTurnId:       contractClampStr(e.LogicalTurnID, 256),
		Phase:               contractClampStr(string(e.Phase), 32),
		MemberName:          contractClampStr(e.MemberName, 256),
		MemberRole:          contractClampStr(string(e.MemberRole), 32),
		MonotonicSeq:        e.MonotonicSeq,
		TaskName:            contractClampStr(e.TaskName, 256),
		TaskGen:             e.TaskGeneration,
		ObservedZero:        e.ObservedAt.IsZero(),
		BootElapsed:         int64(e.BootElapsed),
		MissingHook:         e.MissingHook,
		CoverageGapReason:   contractClampStr(string(e.CoverageGapReason), 64),
		GapReasonValid:      e.CoverageGapReason.Valid(),
		CorrectionOfEventId: contractClampStr(e.CorrectionOfEventID, 256),
	})
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	if err := e.Progress.Validate(); err != nil {
		return err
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
	_, isDup := t.seen[dk]
	sk := ev.StreamKey()
	prev := t.lastSeq[sk]

	if out, err := decw5.TryObserveTurnSequence(isDup, prev, ev.MonotonicSeq, t.missingGaps); err == nil && !out.Overflow {
		if !isDup {
			t.seen[dk] = struct{}{}
			if out.RecordSeq {
				t.lastSeq[sk] = out.NextLastSeq
				t.missingGaps = out.NextMissingGaps
			}
		}
		return SequenceObserveResult{
			Duplicate:    out.Duplicate,
			OutOfOrder:   out.OutOfOrder,
			GapDetected:  out.GapDetected,
			ExpectedSeq:  out.ExpectedSeq,
			ObservedSeq:  out.ObservedSeq,
			MissingCount: out.MissingCount,
		}, nil
	}

	if isDup {
		return SequenceObserveResult{
			Duplicate:   true,
			ExpectedSeq: prev + 1,
			ObservedSeq: ev.MonotonicSeq,
		}, nil
	}
	t.seen[dk] = struct{}{}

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
