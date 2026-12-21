package cogito

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// StreamIdentity binds one normalized adapter to a runtime session stream.
type StreamIdentity struct {
	Runtime            contract.RuntimeKind
	Source             contract.EventSource
	Mode               AdapterMode
	SessionIncarnation string
	SwarmID            string
	RootSwarmID        string
	MemberName         string
	MemberRole         contract.MemberRole
	TaskName           string
	TaskGeneration     uint64
}

// NormalizeResult describes the outcome of adapting one raw runtime event.
// Ignored events (token deltas, heartbeats, pings, telemetry, receipts,
// decision echoes) set Ignored=true and Emitted=false and never advance
// MonotonicSeq or mint a TurnEvent.
type NormalizeResult struct {
	Emitted      bool
	Event        contract.TurnEvent
	Ignored      bool
	IgnoreReason IgnoreReason
}

// SequenceResolver provides the authoritative durable MonotonicSeq for an
// about-to-be-emitted TurnEvent (either reusing the existing sequence on
// (source, eventID) replay or allocating the next monotonic sequence for
// stream). It is invoked ONLY when an event will actually be emitted (never
// for ignored token deltas, heartbeats, pings, telemetry, or chatter).
type SequenceResolver func(stream contract.TurnStreamKey, source contract.EventSource, eventID string) (seq uint64, replay bool, err error)

// StreamNormalizerSnapshot captures a RuntimeAdapter's in-memory sequence and
// mid-turn checkpoint tracking state so callers can roll back cleanly if
// downstream durable persistence fails before the observation becomes visible.
type StreamNormalizerSnapshot struct {
	seq               uint64
	activeTurnID      string
	turnHasCheckpoint bool
	turnCheckpointRef contract.EvidenceRef
}

// DynamicRuntimeAdapter extends RuntimeAdapter for callers (such as
// swarm.TurnLoopController) that refresh live per-call StreamIdentity metadata
// (TaskName, TaskGeneration, MemberRole, Source, Mode), coordinate durable
// monotonic sequencing across shared TurnStreamKeys, and roll back in-memory
// adapter state on pre-visibility failures.
type DynamicRuntimeAdapter interface {
	RuntimeAdapter
	UpdateIdentity(id StreamIdentity)
	AdaptWithSequence(id StreamIdentity, raw any, resolveSeq SequenceResolver) (NormalizeResult, error)
	SnapshotState() StreamNormalizerSnapshot
	RestoreState(snap StreamNormalizerSnapshot)
}

// RuntimeAdapter is the uniform adapter interface implemented by all five
// model runtime adapters (antigravity, claude, codex, cursor, opencode) plus
// the non-model exec adapter.
type RuntimeAdapter interface {
	Runtime() contract.RuntimeKind
	Mode() AdapterMode
	CoverageStatus() contract.DriverCoverageStatus
	Adapt(raw any) (NormalizeResult, error)
	AdaptAndObserve(ctx context.Context, obs contract.TurnObserver, raw any) (NormalizeResult, error)
	LastSeq() uint64
}

// RawMetadata carries common optional fields across all six runtime event
// shapes. Raw sensitive fields (RawPrompt, RawTranscript, RawText,
// RawFilePaths, RawToolOutput, RawErrorMessage) are scrubbed/digested at the
// adapter edge so zero raw paths, prompts, transcripts, or PII ever enter a
// normalized contract.TurnEvent.
type RawMetadata struct {
	NativeEventID       string
	LogicalTurnID       string
	MonotonicSeq        uint64
	ObservedAtUTC       time.Time
	BootElapsed         time.Duration
	Progress            contract.ProgressDelta
	EvidenceRefs        []contract.EvidenceRef
	Signal              string
	CorrectionOfEventID string

	// Verified state payloads converted strictly into opaque SHA-256 refs.
	CheckpointPayload string
	ArtifactPayload   string
	RawFilePaths      []string

	// Untrusted sensitive payloads: strictly dropped or classified without
	// ever copying raw content into TurnEvent or EvidenceRef.RefID.
	RawPrompt       string
	RawTranscript   string
	RawText         string
	RawToolOutput   string
	RawErrorMessage string
}

// NonTurnTriggerSpec constructs a non-turn capacity or lifecycle TurnEvent
// (such as capacity_release for waking a parked reviewer without minting a
// model turn).
type NonTurnTriggerSpec struct {
	EventID            string
	Source             contract.EventSource
	Runtime            contract.RuntimeKind
	SessionIncarnation string
	SwarmID            string
	RootSwarmID        string
	LogicalTurnID      string
	Phase              contract.TurnPhase
	MonotonicSeq       uint64
	TaskName           string
	TaskGeneration     uint64
	EvidenceRefs       []contract.EvidenceRef
}

// NewNonTurnTriggerEvent builds and validates a non-turn trigger TurnEvent
// using clk for timestamps.
func NewNonTurnTriggerEvent(clk contract.Clock, spec NonTurnTriggerSpec) (contract.TurnEvent, error) {
	if !spec.Phase.IsNonTurnTrigger() {
		return contract.TurnEvent{}, fmt.Errorf("%w: phase %q is not a non-turn trigger", contract.ErrInvalidEvent, spec.Phase)
	}
	if clk == nil {
		clk = newDefaultClock()
	}
	seq := spec.MonotonicSeq
	if seq == 0 {
		seq = 1
	}
	evID := spec.EventID
	if evID == "" {
		evID = fmt.Sprintf("nonturn-%s-%d", spec.Phase, seq)
	}
	turnID := strings.TrimSpace(spec.LogicalTurnID)
	if turnID == "" {
		turnID = fmt.Sprintf("nonturn-%s-%d", spec.Phase, seq)
	} else {
		turnID = OpaqueToken("nonturn", turnID, true)
	}
	ev := contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            evID,
		Source:             spec.Source,
		Runtime:            spec.Runtime,
		SessionIncarnation: spec.SessionIncarnation,
		SwarmID:            spec.SwarmID,
		RootSwarmID:        spec.RootSwarmID,
		LogicalTurnID:      turnID,
		Phase:              spec.Phase,
		MonotonicSeq:       seq,
		TaskName:           spec.TaskName,
		TaskGeneration:     spec.TaskGeneration,
		ObservedAt:         clk.NowUTC(),
		BootElapsed:        clk.BootElapsed(),
		EvidenceRefs:       dedupeAndSortEvidenceRefs(spec.EvidenceRefs),
	}
	if err := ValidateTurnEventPrivacy(ev); err != nil {
		return contract.TurnEvent{}, err
	}
	return ev, nil
}

// streamNormalizer provides shared deterministic sequencing, checkpoint
// tracking, privacy scrubbing, and TurnEvent construction for every adapter.
type streamNormalizer struct {
	mu                sync.Mutex
	id                StreamIdentity
	clock             contract.Clock
	seq               uint64
	activeTurnID      string
	turnHasCheckpoint bool
	turnCheckpointRef contract.EvidenceRef
}

func newStreamNormalizer(id StreamIdentity, defaultRuntime contract.RuntimeKind, defaultSource contract.EventSource, clk contract.Clock) streamNormalizer {
	if id.Runtime == "" {
		id.Runtime = defaultRuntime
	}
	if id.Mode == "" {
		id.Mode = ModeDriver
	}
	if id.Source == "" {
		if id.Mode == ModeHookInteractive || id.Mode == ModeSpawnedWorkerBearerBypass {
			id.Source = contract.SourceHook
		} else {
			id.Source = defaultSource
		}
	}
	if id.MemberRole == "" {
		if defaultRuntime == contract.RuntimeExec {
			id.MemberRole = contract.RoleExec
		} else {
			id.MemberRole = contract.RoleWorker
		}
	}
	if clk == nil {
		clk = newDefaultClock()
	}
	return streamNormalizer{
		id:    id,
		clock: clk,
	}
}

func (n *streamNormalizer) Runtime() contract.RuntimeKind {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.id.Runtime
}

func (n *streamNormalizer) Mode() AdapterMode {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.id.Mode
}

func (n *streamNormalizer) effectiveMode(override *StreamIdentity) AdapterMode {
	if override != nil && override.Mode != "" {
		return override.Mode
	}
	return n.Mode()
}

func (n *streamNormalizer) effectiveRole(override *StreamIdentity) contract.MemberRole {
	if override != nil && override.MemberRole != "" {
		return override.MemberRole
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.id.MemberRole
}

func (n *streamNormalizer) CoverageStatus() contract.DriverCoverageStatus {
	n.mu.Lock()
	id := n.id
	n.mu.Unlock()
	return HonestCoverageStatus(id.Runtime, id.MemberRole, id.Mode)
}

func (n *streamNormalizer) LastSeq() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.seq
}

// UpdateIdentity refreshes mutable per-call StreamIdentity fields (including
// TaskName, TaskGeneration, MemberRole, Source, Mode, RootSwarmID) without
// resetting monotonic sequence or in-flight checkpoint tracking.
func (n *streamNormalizer) UpdateIdentity(id StreamIdentity) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.applyIdentityLocked(id)
}

// SnapshotState returns a copy of the adapter's in-memory sequence and
// checkpoint state for pre-visibility rollback.
func (n *streamNormalizer) SnapshotState() StreamNormalizerSnapshot {
	n.mu.Lock()
	defer n.mu.Unlock()
	return StreamNormalizerSnapshot{
		seq:               n.seq,
		activeTurnID:      n.activeTurnID,
		turnHasCheckpoint: n.turnHasCheckpoint,
		turnCheckpointRef: n.turnCheckpointRef,
	}
}

// RestoreState restores a previously captured StreamNormalizerSnapshot.
func (n *streamNormalizer) RestoreState(snap StreamNormalizerSnapshot) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.seq = snap.seq
	n.activeTurnID = snap.activeTurnID
	n.turnHasCheckpoint = snap.turnHasCheckpoint
	n.turnCheckpointRef = snap.turnCheckpointRef
}

func (n *streamNormalizer) applyIdentityLocked(id StreamIdentity) {
	if id.Runtime != "" {
		n.id.Runtime = id.Runtime
	}
	if id.Mode != "" {
		n.id.Mode = id.Mode
	}
	if id.Source != "" {
		n.id.Source = id.Source
	} else if id.Mode != "" {
		if id.Mode == ModeHookInteractive || id.Mode == ModeSpawnedWorkerBearerBypass {
			n.id.Source = contract.SourceHook
		} else if n.id.Runtime == contract.RuntimeExec {
			n.id.Source = contract.SourceExec
		} else {
			n.id.Source = contract.SourceDriver
		}
	}
	if id.SessionIncarnation != "" {
		n.id.SessionIncarnation = id.SessionIncarnation
	}
	if id.SwarmID != "" {
		n.id.SwarmID = id.SwarmID
	}
	if id.RootSwarmID != "" {
		n.id.RootSwarmID = id.RootSwarmID
	}
	if id.MemberName != "" {
		n.id.MemberName = id.MemberName
	}
	if id.MemberRole != "" {
		n.id.MemberRole = id.MemberRole
	}
	// Always refresh TaskName and TaskGeneration verbatim so task reassignment,
	// rework generation bumps, and idle lease release take effect immediately.
	n.id.TaskName = id.TaskName
	n.id.TaskGeneration = id.TaskGeneration
}

type adaptCall struct {
	id         *StreamIdentity
	resolveSeq SequenceResolver
}

func ignoredResult(reason IgnoreReason) NormalizeResult {
	return NormalizeResult{
		Emitted:      false,
		Ignored:      true,
		IgnoreReason: reason,
	}
}

type emitOptions struct {
	phase         contract.TurnPhase
	meta          RawMetadata
	extraSignals  []string
	missingHook   bool
	gapReason     contract.ReasonCode
	unknownResult bool
}

func (n *streamNormalizer) emit(opts emitOptions) (NormalizeResult, error) {
	return n.emitWith(adaptCall{}, opts)
}

func (n *streamNormalizer) emitWith(call adaptCall, opts emitOptions) (NormalizeResult, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if call.id != nil {
		n.applyIdentityLocked(*call.id)
	}
	effID := n.id

	evID := ""
	if strings.TrimSpace(opts.meta.NativeEventID) != "" {
		evID = OpaqueToken("ev", opts.meta.NativeEventID, true)
	}

	usedSeq := opts.meta.MonotonicSeq
	isReplay := false
	if usedSeq == 0 && call.resolveSeq != nil {
		streamKey := contract.TurnStreamKey{
			Runtime:            effID.Runtime,
			SessionIncarnation: effID.SessionIncarnation,
			SwarmID:            effID.SwarmID,
			MemberName:         effID.MemberName,
		}
		resolved, replay, err := call.resolveSeq(streamKey, effID.Source, evID)
		if err != nil {
			return NormalizeResult{}, err
		}
		usedSeq = resolved
		isReplay = replay
	}

	nextSeq := n.seq
	if usedSeq == 0 {
		nextSeq++
		usedSeq = nextSeq
	} else if usedSeq > nextSeq {
		nextSeq = usedSeq
	}

	if evID == "" {
		evID = fmt.Sprintf("%s-%s-%d", effID.Runtime, OpaqueToken("inc", effID.SessionIncarnation, true), usedSeq)
	}

	turnID := strings.TrimSpace(opts.meta.LogicalTurnID)
	if turnID != "" {
		turnID = OpaqueToken("turn", turnID, true)
	} else if opts.phase == contract.PhaseStartup {
		turnID = fmt.Sprintf("startup-%d", usedSeq)
	} else if n.activeTurnID != "" {
		turnID = n.activeTurnID
	} else {
		turnID = fmt.Sprintf("turn-%d", usedSeq)
	}

	// Build scrubbed evidence refs (raw prompts/transcripts/text are dropped).
	refs := make([]contract.EvidenceRef, 0, len(opts.meta.EvidenceRefs)+4)
	for _, ref := range opts.meta.EvidenceRefs {
		if err := ValidateEvidenceRefPrivacy("raw.evidence_ref", ref); err != nil {
			return NormalizeResult{}, err
		}
		refs = append(refs, ref)
	}
	if opts.meta.CheckpointPayload != "" {
		refs = append(refs, OpaqueRef("checkpoint", opts.meta.CheckpointPayload))
	}
	if opts.meta.ArtifactPayload != "" {
		refs = append(refs, OpaqueRef("artifact", opts.meta.ArtifactPayload))
	}
	for _, rawPath := range opts.meta.RawFilePaths {
		if strings.TrimSpace(rawPath) != "" {
			refs = append(refs, OpaqueRef("file_scope", rawPath))
		}
	}
	if opts.meta.Signal != "" {
		refs = append(refs, SignalRef(opts.meta.Signal))
	}
	for _, sig := range opts.extraSignals {
		if sig != "" {
			refs = append(refs, SignalRef(sig))
		}
	}
	if opts.unknownResult {
		refs = append(refs, SignalRef("unknown_result"))
	}
	if opts.meta.RawErrorMessage != "" {
		if inferred := classifyErrorSignal(opts.meta.RawErrorMessage); inferred != "" {
			refs = append(refs, SignalRef(inferred))
		}
		// Hash raw error text into an opaque digest ref without leaking paths/PII.
		refs = append(refs, OpaqueRef("error_signal", opts.meta.RawErrorMessage))
	}

	// Compute next mid-turn verified checkpoint state into locals so any
	// validation error leaves streamNormalizer state untouched. Replays of prior
	// committed events never clobber checkpoint state for a newer active turn.
	nextActiveTurnID := n.activeTurnID
	nextHasCP := n.turnHasCheckpoint
	nextCPRef := n.turnCheckpointRef
	if !isReplay {
		switch opts.phase {
		case contract.PhasePreTurn:
			nextActiveTurnID = turnID
			nextHasCP = false
			nextCPRef = contract.EvidenceRef{}
		case contract.PhaseCheckpoint:
			if turnID != "" {
				nextActiveTurnID = turnID
			}
			if opts.meta.Progress.HasVerifiedProgress() || ExtractCheckpointRef(refs) != "" {
				nextHasCP = true
				if cpID := ExtractCheckpointRef(refs); cpID != "" {
					for _, r := range refs {
						if r.RefID == cpID {
							nextCPRef = r
							break
						}
					}
				}
			}
		case contract.PhaseInterrupted:
			if !opts.unknownResult && nextHasCP && (turnID == "" || turnID == nextActiveTurnID) {
				refs = append(refs, SignalRef("checkpoint_intact"))
				if nextCPRef.RefID != "" {
					refs = append(refs, nextCPRef)
				}
			}
			nextHasCP = false
			nextCPRef = contract.EvidenceRef{}
		case contract.PhasePostTurn, contract.PhaseFailed:
			nextHasCP = false
			nextCPRef = contract.EvidenceRef{}
		}
	}

	obsAt := opts.meta.ObservedAtUTC
	if obsAt.IsZero() {
		obsAt = n.clock.NowUTC()
	}
	bootElapsed := opts.meta.BootElapsed
	if bootElapsed == 0 {
		bootElapsed = n.clock.BootElapsed()
	}

	missingHook := opts.missingHook
	gapReason := opts.gapReason
	if effID.Mode == ModeHookInteractive || effID.Mode == ModeSpawnedWorkerBearerBypass {
		missingHook = true
		if gapReason == "" {
			gapReason = contract.ReasonCoverageGap
		}
	}
	if missingHook && gapReason == "" {
		gapReason = contract.ReasonCoverageGap
	}

	correctionID := ""
	if strings.TrimSpace(opts.meta.CorrectionOfEventID) != "" {
		correctionID = OpaqueToken("ev", opts.meta.CorrectionOfEventID, true)
	}

	ev := contract.TurnEvent{
		SchemaVersion:       contract.SchemaVersion,
		EventID:             evID,
		Source:              effID.Source,
		Runtime:             effID.Runtime,
		SessionIncarnation:  effID.SessionIncarnation,
		SwarmID:             effID.SwarmID,
		RootSwarmID:         effID.RootSwarmID,
		MemberName:          effID.MemberName,
		MemberRole:          effID.MemberRole,
		LogicalTurnID:       turnID,
		Phase:               opts.phase,
		MonotonicSeq:        usedSeq,
		TaskName:            effID.TaskName,
		TaskGeneration:      effID.TaskGeneration,
		ObservedAt:          obsAt,
		BootElapsed:         bootElapsed,
		Progress:            opts.meta.Progress,
		EvidenceRefs:        dedupeAndSortEvidenceRefs(refs),
		MissingHook:         missingHook,
		CoverageGapReason:   gapReason,
		CorrectionOfEventID: correctionID,
	}

	if err := ValidateTurnEventPrivacy(ev); err != nil {
		return NormalizeResult{}, err
	}

	n.seq = nextSeq
	n.activeTurnID = nextActiveTurnID
	n.turnHasCheckpoint = nextHasCP
	n.turnCheckpointRef = nextCPRef

	return NormalizeResult{
		Emitted: true,
		Event:   ev,
	}, nil
}

func (n *streamNormalizer) emitHook(call adaptCall, phase contract.TurnPhase, meta RawMetadata) (NormalizeResult, error) {
	return n.emitWith(call, emitOptions{
		phase:       phase,
		meta:        meta,
		missingHook: true,
		gapReason:   contract.ReasonCoverageGap,
	})
}

func (n *streamNormalizer) emitToolOutcome(call adaptCall, meta RawMetadata, isError, verifiedCP, missingHook bool) (NormalizeResult, error) {
	if isError {
		return n.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: meta, missingHook: missingHook})
	}
	if !verifiedCP && !meta.Progress.HasVerifiedProgress() && meta.CheckpointPayload == "" {
		return ignoredResult(IgnoreStatusNoise), nil
	}
	return n.emitWith(call, emitOptions{phase: contract.PhaseCheckpoint, meta: meta, missingHook: missingHook})
}

func (n *streamNormalizer) emitResult(call adaptCall, meta RawMetadata, isError, missingHook bool) (NormalizeResult, error) {
	phase := contract.PhasePostTurn
	if isError {
		phase = contract.PhaseFailed
	}
	return n.emitWith(call, emitOptions{phase: phase, meta: meta, missingHook: missingHook})
}

func (n *streamNormalizer) emitEOF(call adaptCall, meta RawMetadata, unexpected, missingHook bool) (NormalizeResult, error) {
	phase := contract.PhasePostTurn
	if unexpected {
		phase = contract.PhaseInterrupted
	}
	return n.emitWith(call, emitOptions{phase: phase, meta: meta, missingHook: missingHook})
}

func adaptTyped[T any](raw any, adapterName, typeName string, call adaptCall, fn func(T, adaptCall) (NormalizeResult, error)) (NormalizeResult, error) {
	switch v := raw.(type) {
	case T:
		return fn(v, call)
	case *T:
		if v == nil {
			return NormalizeResult{}, fmt.Errorf("%w: nil %s", ErrUnsupportedRawEvent, typeName)
		}
		return fn(*v, call)
	default:
		return NormalizeResult{}, fmt.Errorf("%w: %s adapter got %T", ErrUnsupportedRawEvent, adapterName, raw)
	}
}

func adaptAndObserve(ctx context.Context, adapter RuntimeAdapter, obs contract.TurnObserver, raw any) (NormalizeResult, error) {
	res, err := adapter.Adapt(raw)
	if err != nil || !res.Emitted {
		return res, err
	}
	if obs == nil {
		return res, nil
	}
	if err := obs.ObserveTurn(ctx, res.Event); err != nil {
		return res, err
	}
	return res, nil
}

func classifyErrorSignal(rawErr string) string {
	lower := strings.ToLower(rawErr)
	switch {
	case strings.Contains(lower, "rate limit") || strings.Contains(lower, "429") || strings.Contains(lower, "quota"):
		return "quota_exhausted"
	case strings.Contains(lower, "out of memory") || strings.Contains(lower, "oom") || strings.Contains(lower, "killed (signal 9)"):
		return "oom"
	case strings.Contains(lower, "permission denied") || strings.Contains(lower, "approval"):
		return "permission_denied"
	case strings.Contains(lower, "workspace conflict") || strings.Contains(lower, "lease conflict"):
		return "workspace_conflict"
	case strings.Contains(lower, "outcome unknown") || strings.Contains(lower, "erroutcomeunknown") || strings.Contains(lower, "unknown outcome"):
		return "unknown_result"
	default:
		return ""
	}
}

func checkCommonIgnoredKind(kind string) (IgnoreReason, bool) {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "token_delta", "delta", "thinking", "text_delta":
		return IgnoreTokenDelta, true
	case "heartbeat":
		return IgnoreHeartbeat, true
	case "ping", "pong":
		return IgnorePing, true
	case "telemetry", "token_usage", "usage":
		return IgnoreTelemetry, true
	case "receipt", "terminal_receipt":
		return IgnoreReceipt, true
	case "decision_echo", "cogito_echo":
		return IgnoreDecisionEcho, true
	default:
		return IgnoreNone, false
	}
}

func isCodexErrorStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "error", "failed", "systemerror", "system_error":
		return true
	default:
		return false
	}
}

// IsIgnoredRawEvent reports in O(1) with zero locks whether raw is guaranteed
// non-boundary stream noise (token deltas, usage telemetry, step_finish,
// heartbeats, pings, receipts, decision echoes, or non-error non-checkpoint
// chatter) that will never emit a TurnEvent. Callers can use this as a fast
// pre-filter before acquiring per-stream locks or querying SQLite.
func IsIgnoredRawEvent(raw any) (IgnoreReason, bool) {
	switch v := raw.(type) {
	case AntigravityRawEvent:
		return isIgnoredAntigravityRaw(v)
	case *AntigravityRawEvent:
		if v == nil {
			return IgnoreNone, false
		}
		return isIgnoredAntigravityRaw(*v)
	case ClaudeRawEvent:
		return isIgnoredClaudeRaw(v)
	case *ClaudeRawEvent:
		if v == nil {
			return IgnoreNone, false
		}
		return isIgnoredClaudeRaw(*v)
	case CodexRawEvent:
		return isIgnoredCodexRaw(v)
	case *CodexRawEvent:
		if v == nil {
			return IgnoreNone, false
		}
		return isIgnoredCodexRaw(*v)
	case CursorRawEvent:
		return isIgnoredCursorRaw(v)
	case *CursorRawEvent:
		if v == nil {
			return IgnoreNone, false
		}
		return isIgnoredCursorRaw(*v)
	case OpenCodeRawEvent:
		return isIgnoredOpenCodeRaw(v)
	case *OpenCodeRawEvent:
		if v == nil {
			return IgnoreNone, false
		}
		return isIgnoredOpenCodeRaw(*v)
	case ExecRawEvent:
		return checkCommonIgnoredKind(v.Type)
	case *ExecRawEvent:
		if v == nil {
			return IgnoreNone, false
		}
		return checkCommonIgnoredKind(v.Type)
	default:
		return IgnoreNone, false
	}
}

func isIgnoredAntigravityRaw(raw AntigravityRawEvent) (IgnoreReason, bool) {
	if reason, ok := checkCommonIgnoredKind(raw.Kind); ok {
		return reason, true
	}
	if strings.EqualFold(strings.TrimSpace(raw.Kind), "hook_post_tool_use") &&
		!raw.VerifiedCheckpoint && !raw.Progress.HasVerifiedProgress() && raw.CheckpointPayload == "" {
		return IgnoreStatusNoise, true
	}
	return IgnoreNone, false
}

func isIgnoredClaudeRaw(raw ClaudeRawEvent) (IgnoreReason, bool) {
	if reason, ok := checkCommonIgnoredKind(raw.Type); ok {
		return reason, true
	}
	if raw.IsDelta {
		return IgnoreTokenDelta, true
	}
	typ := strings.ToLower(strings.TrimSpace(raw.Type))
	sub := strings.ToLower(strings.TrimSpace(raw.Subtype))
	switch typ {
	case "assistant":
		return IgnoreTokenDelta, true
	case "tool_call":
		return IgnoreStatusNoise, true
	case "system":
		if sub != "" && sub != "init" && sub != "failed_mcp_server" && raw.FailedMCPServer == "" && !raw.IsError {
			return IgnoreStatusNoise, true
		}
	case "tool_result", "hook_post_tool_use":
		if !raw.IsError && !raw.VerifiedCheckpoint && !raw.Progress.HasVerifiedProgress() && raw.CheckpointPayload == "" {
			return IgnoreStatusNoise, true
		}
	}
	return IgnoreNone, false
}

func isIgnoredCodexRaw(raw CodexRawEvent) (IgnoreReason, bool) {
	if reason, ok := checkCommonIgnoredKind(raw.Method); ok {
		return reason, true
	}
	switch strings.TrimSpace(raw.Method) {
	case "item/agentMessage/delta", "item/plan/delta", "item/commandExecution/outputDelta":
		return IgnoreTokenDelta, true
	case "thread/tokenUsage/updated":
		return IgnoreTelemetry, true
	case "item/started":
		return IgnoreStatusNoise, true
	case "thread/status/changed":
		if !raw.IsError && !isCodexErrorStatus(raw.TurnStatus) {
			return IgnoreStatusNoise, true
		}
	case "item/completed", "hook_post_tool_use":
		if !raw.IsError && !raw.VerifiedCheckpoint && !raw.Progress.HasVerifiedProgress() && raw.CheckpointPayload == "" {
			return IgnoreStatusNoise, true
		}
	}
	return IgnoreNone, false
}

func isIgnoredCursorRaw(raw CursorRawEvent) (IgnoreReason, bool) {
	if reason, ok := checkCommonIgnoredKind(raw.Type); ok {
		return reason, true
	}
	if raw.IsDelta {
		return IgnoreTokenDelta, true
	}
	switch strings.ToLower(strings.TrimSpace(raw.Type)) {
	case "assistant":
		return IgnoreTokenDelta, true
	case "tool_call":
		if !raw.IsError {
			return IgnoreStatusNoise, true
		}
	case "tool_result", "hook_post_tool_use":
		if !raw.IsError && !raw.VerifiedCheckpoint && !raw.Progress.HasVerifiedProgress() && raw.CheckpointPayload == "" {
			return IgnoreStatusNoise, true
		}
	}
	return IgnoreNone, false
}

func isIgnoredOpenCodeRaw(raw OpenCodeRawEvent) (IgnoreReason, bool) {
	if reason, ok := checkCommonIgnoredKind(raw.Type); ok {
		return reason, true
	}
	if raw.IsDelta {
		return IgnoreTokenDelta, true
	}
	switch strings.ToLower(strings.TrimSpace(raw.Type)) {
	case "assistant":
		return IgnoreTokenDelta, true
	case "step_finish":
		return IgnoreTelemetry, true
	case "tool_call":
		if !raw.IsError {
			return IgnoreStatusNoise, true
		}
	case "tool_result", "hook_post_tool_use":
		if !raw.IsError && !raw.VerifiedCheckpoint && !raw.Progress.HasVerifiedProgress() && raw.CheckpointPayload == "" {
			return IgnoreStatusNoise, true
		}
	}
	return IgnoreNone, false
}

// ============================================================================
// 1. Antigravity Adapter (internal/harness/antigravity + cmd/nectere-hook)
// ============================================================================

// AntigravityRawEvent mirrors Antigravity's real driver/lsclient and hook
// boundaries (SendUserCascadeMessage, WaitForConversationFullyIdle, trajectory
// status, and interactive hook events).
type AntigravityRawEvent struct {
	RawMetadata
	Kind                 string // session_start, send_cascade_message, trajectory_checkpoint, trajectory_idle, trajectory_error, trajectory_cancelled, hook_pre_invocation, hook_post_tool_use, hook_stop, token_delta, heartbeat, telemetry, receipt, decision_echo
	PreInvocationSkipped bool
	VerifiedCheckpoint   bool
}

// AntigravityAdapter normalizes Antigravity runtime events.
type AntigravityAdapter struct {
	streamNormalizer
}

// NewAntigravityAdapter constructs an Antigravity turn adapter.
func NewAntigravityAdapter(id StreamIdentity, clk contract.Clock) *AntigravityAdapter {
	return &AntigravityAdapter{
		streamNormalizer: newStreamNormalizer(id, contract.RuntimeAntigravity, contract.SourceDriver, clk),
	}
}

// Normalize maps one AntigravityRawEvent into a TurnEvent or ignores
// non-recursive noise.
func (a *AntigravityAdapter) Normalize(raw AntigravityRawEvent) (NormalizeResult, error) {
	return a.normalizeWith(raw, adaptCall{})
}

func (a *AntigravityAdapter) normalizeWith(raw AntigravityRawEvent, call adaptCall) (NormalizeResult, error) {
	if reason, ok := checkCommonIgnoredKind(raw.Kind); ok {
		return ignoredResult(reason), nil
	}
	kind := strings.ToLower(strings.TrimSpace(raw.Kind))
	switch kind {
	case "session_start":
		return a.emitWith(call, emitOptions{phase: contract.PhaseStartup, meta: raw.RawMetadata})
	case "hook_session_start":
		return a.emitHook(call, contract.PhaseStartup, raw.RawMetadata)
	case "send_cascade_message":
		return a.emitWith(call, emitOptions{phase: contract.PhasePreTurn, meta: raw.RawMetadata})
	case "hook_pre_invocation":
		return a.emitHook(call, contract.PhasePreTurn, raw.RawMetadata)
	case "trajectory_checkpoint":
		return a.emitWith(call, emitOptions{phase: contract.PhaseCheckpoint, meta: raw.RawMetadata})
	case "hook_post_tool_use":
		return a.emitToolOutcome(call, raw.RawMetadata, false, raw.VerifiedCheckpoint, true)
	case "trajectory_idle":
		return a.emitWith(call, emitOptions{phase: contract.PhasePostTurn, meta: raw.RawMetadata})
	case "hook_stop":
		return a.emitHook(call, contract.PhasePostTurn, raw.RawMetadata)
	case "trajectory_error":
		return a.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
	case "trajectory_cancelled", "canceled":
		return a.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata})
	default:
		return NormalizeResult{}, fmt.Errorf("%w: antigravity kind %q", ErrUnsupportedRawEvent, raw.Kind)
	}
}

func (a *AntigravityAdapter) Adapt(raw any) (NormalizeResult, error) {
	return adaptTyped(raw, "antigravity", "AntigravityRawEvent", adaptCall{}, a.normalizeWith)
}

func (a *AntigravityAdapter) AdaptWithSequence(id StreamIdentity, raw any, resolveSeq SequenceResolver) (NormalizeResult, error) {
	return adaptTyped(raw, "antigravity", "AntigravityRawEvent", adaptCall{id: &id, resolveSeq: resolveSeq}, a.normalizeWith)
}

func (a *AntigravityAdapter) AdaptAndObserve(ctx context.Context, obs contract.TurnObserver, raw any) (NormalizeResult, error) {
	return adaptAndObserve(ctx, a, obs, raw)
}

// ============================================================================
// 2. Claude Adapter (internal/harness/claude + cmd/nectere-hook)
// ============================================================================

// ClaudeRawEvent mirrors internal/harness/claude/transport.go pumpTurnStream
// events (system, thinking, assistant, tool_call, tool_result, result, error,
// rate_limit, eof, canceled) and Claude CLI hooks.
type ClaudeRawEvent struct {
	RawMetadata
	Type                 string // system, turn_start, thinking, assistant, tool_call, tool_result, checkpoint, result, error, rate_limit, eof, canceled, hook_user_prompt_submit, hook_post_tool_use_failure, hook_stop
	Subtype              string // e.g., init, failed_mcp_server
	FailedMCPServer      string // optional non-empty server name from claude/transport.go system init errors (never copied raw into TurnEvent)
	IsDelta              bool
	IsError              bool
	UnexpectedEOF        bool
	VerifiedCheckpoint   bool
	DisableAllHooks      bool
	WorkerBearer         bool
	PreInvocationSkipped bool
}

// ClaudeAdapter normalizes Claude Code driver stream and hook events.
type ClaudeAdapter struct {
	streamNormalizer
}

// NewClaudeAdapter constructs a Claude turn adapter.
func NewClaudeAdapter(id StreamIdentity, clk contract.Clock) *ClaudeAdapter {
	return &ClaudeAdapter{
		streamNormalizer: newStreamNormalizer(id, contract.RuntimeClaude, contract.SourceDriver, clk),
	}
}

// Normalize maps one ClaudeRawEvent into a TurnEvent or ignores non-recursive
// token deltas and chatter.
func (c *ClaudeAdapter) Normalize(raw ClaudeRawEvent) (NormalizeResult, error) {
	return c.normalizeWith(raw, adaptCall{})
}

func (c *ClaudeAdapter) normalizeWith(raw ClaudeRawEvent, call adaptCall) (NormalizeResult, error) {
	if reason, ok := checkCommonIgnoredKind(raw.Type); ok {
		return ignoredResult(reason), nil
	}
	if raw.IsDelta {
		return ignoredResult(IgnoreTokenDelta), nil
	}
	typ := strings.ToLower(strings.TrimSpace(raw.Type))
	sub := strings.ToLower(strings.TrimSpace(raw.Subtype))
	hookGap := raw.PreInvocationSkipped || ((raw.DisableAllHooks || raw.WorkerBearer) && c.effectiveMode(call.id) != ModeDriver)

	switch typ {
	case "assistant":
		// Streamed assistant message chunks never mint logical turns.
		return ignoredResult(IgnoreTokenDelta), nil
	case "tool_call":
		return ignoredResult(IgnoreStatusNoise), nil
	case "hook_session_start":
		return c.emitHook(call, contract.PhaseStartup, raw.RawMetadata)
	case "system":
		if sub == "failed_mcp_server" || raw.FailedMCPServer != "" || raw.IsError {
			var signals []string
			if sub == "failed_mcp_server" || raw.FailedMCPServer != "" || sub == "init" {
				signals = []string{"owner_unavailable"}
			}
			return c.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata, extraSignals: signals, missingHook: hookGap})
		}
		if sub == "" || sub == "init" {
			return c.emitWith(call, emitOptions{phase: contract.PhaseStartup, meta: raw.RawMetadata, missingHook: hookGap})
		}
		return ignoredResult(IgnoreStatusNoise), nil
	case "turn_start", "hook_user_prompt_submit":
		return c.emitWith(call, emitOptions{phase: contract.PhasePreTurn, meta: raw.RawMetadata, missingHook: hookGap || typ == "hook_user_prompt_submit"})
	case "checkpoint":
		return c.emitWith(call, emitOptions{phase: contract.PhaseCheckpoint, meta: raw.RawMetadata, missingHook: hookGap})
	case "tool_result", "hook_post_tool_use":
		return c.emitToolOutcome(call, raw.RawMetadata, raw.IsError, raw.VerifiedCheckpoint, hookGap || typ == "hook_post_tool_use")
	case "result":
		return c.emitResult(call, raw.RawMetadata, raw.IsError, hookGap)
	case "hook_stop":
		return c.emitHook(call, contract.PhasePostTurn, raw.RawMetadata)
	case "rate_limit":
		return c.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata, extraSignals: []string{"rate_limit"}, missingHook: hookGap})
	case "error", "hook_post_tool_use_failure":
		return c.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata, missingHook: hookGap || typ == "hook_post_tool_use_failure"})
	case "eof":
		return c.emitEOF(call, raw.RawMetadata, raw.UnexpectedEOF, hookGap)
	case "canceled", "cancelled":
		return c.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata, missingHook: hookGap})
	default:
		return NormalizeResult{}, fmt.Errorf("%w: claude event type %q", ErrUnsupportedRawEvent, raw.Type)
	}
}

func (c *ClaudeAdapter) Adapt(raw any) (NormalizeResult, error) {
	return adaptTyped(raw, "claude", "ClaudeRawEvent", adaptCall{}, c.normalizeWith)
}

func (c *ClaudeAdapter) AdaptWithSequence(id StreamIdentity, raw any, resolveSeq SequenceResolver) (NormalizeResult, error) {
	return adaptTyped(raw, "claude", "ClaudeRawEvent", adaptCall{id: &id, resolveSeq: resolveSeq}, c.normalizeWith)
}

func (c *ClaudeAdapter) AdaptAndObserve(ctx context.Context, obs contract.TurnObserver, raw any) (NormalizeResult, error) {
	return adaptAndObserve(ctx, c, obs, raw)
}

// ============================================================================
// 3. Codex Adapter (internal/harness/codex/threads_events.go + nectere-hook)
// ============================================================================

// CodexRawEvent mirrors internal/harness/codex/threads_events.go JSON-RPC
// notifications and server requests (turn/started, turn/completed,
// item/completed, delta notifications, thread/tokenUsage/updated, error,
// requestApproval, requestUserInput) plus Codex CLI hooks.
type CodexRawEvent struct {
	RawMetadata
	Method               string
	TurnStatus           string // completed, failed, interrupted, cancelled, systemError
	IsError              bool
	UnexpectedEOF        bool
	VerifiedCheckpoint   bool
	PreInvocationSkipped bool
}

// CodexAdapter normalizes Codex app-server JSON-RPC and hook events.
type CodexAdapter struct {
	streamNormalizer
}

// NewCodexAdapter constructs a Codex turn adapter.
func NewCodexAdapter(id StreamIdentity, clk contract.Clock) *CodexAdapter {
	return &CodexAdapter{
		streamNormalizer: newStreamNormalizer(id, contract.RuntimeCodex, contract.SourceDriver, clk),
	}
}

// Normalize maps one CodexRawEvent into a TurnEvent or suppresses token
// deltas, usage telemetry, and non-turn status notifications.
func (x *CodexAdapter) Normalize(raw CodexRawEvent) (NormalizeResult, error) {
	return x.normalizeWith(raw, adaptCall{})
}

func (x *CodexAdapter) normalizeWith(raw CodexRawEvent, call adaptCall) (NormalizeResult, error) {
	if reason, ok := checkCommonIgnoredKind(raw.Method); ok {
		return ignoredResult(reason), nil
	}
	method := strings.TrimSpace(raw.Method)
	switch method {
	case "item/agentMessage/delta", "item/plan/delta", "item/commandExecution/outputDelta":
		return ignoredResult(IgnoreTokenDelta), nil
	case "thread/tokenUsage/updated":
		return ignoredResult(IgnoreTelemetry), nil
	case "item/started":
		return ignoredResult(IgnoreStatusNoise), nil
	case "thread/status/changed":
		if raw.IsError || isCodexErrorStatus(raw.TurnStatus) {
			return x.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
		}
		return ignoredResult(IgnoreStatusNoise), nil
	case "session/started", "thread/started":
		return x.emitWith(call, emitOptions{phase: contract.PhaseStartup, meta: raw.RawMetadata})
	case "hook_session_start":
		return x.emitHook(call, contract.PhaseStartup, raw.RawMetadata)
	case "turn/started", "hook_pre_invocation", "hook_user_prompt_submit":
		return x.emitWith(call, emitOptions{
			phase:       contract.PhasePreTurn,
			meta:        raw.RawMetadata,
			missingHook: raw.PreInvocationSkipped || method == "hook_pre_invocation" || method == "hook_user_prompt_submit",
		})
	case "item/completed", "hook_post_tool_use":
		return x.emitToolOutcome(call, raw.RawMetadata, raw.IsError, raw.VerifiedCheckpoint, method == "hook_post_tool_use")
	case "turn/completed":
		switch strings.ToLower(strings.TrimSpace(raw.TurnStatus)) {
		case "", "completed", "ok", "succeeded":
			return x.emitWith(call, emitOptions{phase: contract.PhasePostTurn, meta: raw.RawMetadata})
		case "failed", "error":
			return x.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
		case "interrupted", "cancelled", "canceled":
			return x.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata})
		default:
			return NormalizeResult{}, fmt.Errorf("%w: codex turn/completed status %q", ErrUnsupportedRawEvent, raw.TurnStatus)
		}
	case "hook_stop":
		return x.emitHook(call, contract.PhasePostTurn, raw.RawMetadata)
	case "error":
		return x.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
	case "eof":
		return x.emitEOF(call, raw.RawMetadata, raw.UnexpectedEOF, false)
	case "canceled", "cancelled":
		return x.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata})
	case "requestApproval":
		return x.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata, extraSignals: []string{"approval_required"}})
	case "requestUserInput":
		return x.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata, extraSignals: []string{"user_input_required"}})
	default:
		return NormalizeResult{}, fmt.Errorf("%w: codex method %q", ErrUnsupportedRawEvent, raw.Method)
	}
}

func (x *CodexAdapter) Adapt(raw any) (NormalizeResult, error) {
	return adaptTyped(raw, "codex", "CodexRawEvent", adaptCall{}, x.normalizeWith)
}

func (x *CodexAdapter) AdaptWithSequence(id StreamIdentity, raw any, resolveSeq SequenceResolver) (NormalizeResult, error) {
	return adaptTyped(raw, "codex", "CodexRawEvent", adaptCall{id: &id, resolveSeq: resolveSeq}, x.normalizeWith)
}

func (x *CodexAdapter) AdaptAndObserve(ctx context.Context, obs contract.TurnObserver, raw any) (NormalizeResult, error) {
	return adaptAndObserve(ctx, x, obs, raw)
}

// ============================================================================
// 4. Cursor Adapter (internal/harness/cursor + cmd/nectere-hook)
// ============================================================================

// CursorRawEvent mirrors internal/harness/cursor/transport.go pumpTurnStream
// events and Cursor interactive hooks (beforeSubmitPrompt, postToolUseFailure,
// stop).
type CursorRawEvent struct {
	RawMetadata
	Type                 string // system, turn_start, thinking, assistant, tool_call, tool_result, checkpoint, result, error, eof, canceled, hook_before_submit_prompt, hook_post_tool_use_failure, hook_stop
	IsDelta              bool
	IsError              bool
	UnexpectedEOF        bool
	VerifiedCheckpoint   bool
	PreInvocationSkipped bool
}

// CursorAdapter normalizes Cursor driver stream and hook events.
type CursorAdapter struct {
	streamNormalizer
}

// NewCursorAdapter constructs a Cursor turn adapter.
func NewCursorAdapter(id StreamIdentity, clk contract.Clock) *CursorAdapter {
	return &CursorAdapter{
		streamNormalizer: newStreamNormalizer(id, contract.RuntimeCursor, contract.SourceDriver, clk),
	}
}

// Normalize maps one CursorRawEvent into a TurnEvent or ignores token deltas
// and non-recursive telemetry.
func (u *CursorAdapter) Normalize(raw CursorRawEvent) (NormalizeResult, error) {
	return u.normalizeWith(raw, adaptCall{})
}

func (u *CursorAdapter) normalizeWith(raw CursorRawEvent, call adaptCall) (NormalizeResult, error) {
	if reason, ok := checkCommonIgnoredKind(raw.Type); ok {
		return ignoredResult(reason), nil
	}
	if raw.IsDelta {
		return ignoredResult(IgnoreTokenDelta), nil
	}
	typ := strings.ToLower(strings.TrimSpace(raw.Type))
	switch typ {
	case "assistant":
		return ignoredResult(IgnoreTokenDelta), nil
	case "tool_call":
		if raw.IsError {
			return u.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
		}
		return ignoredResult(IgnoreStatusNoise), nil
	case "hook_session_start":
		return u.emitHook(call, contract.PhaseStartup, raw.RawMetadata)
	case "system":
		if raw.IsError {
			return u.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
		}
		return u.emitWith(call, emitOptions{phase: contract.PhaseStartup, meta: raw.RawMetadata})
	case "turn_start", "hook_before_submit_prompt":
		return u.emitWith(call, emitOptions{phase: contract.PhasePreTurn, meta: raw.RawMetadata, missingHook: raw.PreInvocationSkipped || typ == "hook_before_submit_prompt"})
	case "checkpoint":
		return u.emitWith(call, emitOptions{phase: contract.PhaseCheckpoint, meta: raw.RawMetadata})
	case "tool_result", "hook_post_tool_use":
		return u.emitToolOutcome(call, raw.RawMetadata, raw.IsError, raw.VerifiedCheckpoint, typ == "hook_post_tool_use")
	case "result":
		return u.emitResult(call, raw.RawMetadata, raw.IsError, false)
	case "hook_stop":
		return u.emitHook(call, contract.PhasePostTurn, raw.RawMetadata)
	case "error", "hook_post_tool_use_failure":
		return u.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata, missingHook: typ == "hook_post_tool_use_failure"})
	case "eof":
		return u.emitEOF(call, raw.RawMetadata, raw.UnexpectedEOF, false)
	case "request_permission", "session/request_permission":
		return u.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata, extraSignals: []string{"approval_required"}})
	case "canceled", "cancelled":
		return u.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata})
	default:
		return NormalizeResult{}, fmt.Errorf("%w: cursor event type %q", ErrUnsupportedRawEvent, raw.Type)
	}
}

func (u *CursorAdapter) Adapt(raw any) (NormalizeResult, error) {
	return adaptTyped(raw, "cursor", "CursorRawEvent", adaptCall{}, u.normalizeWith)
}

func (u *CursorAdapter) AdaptWithSequence(id StreamIdentity, raw any, resolveSeq SequenceResolver) (NormalizeResult, error) {
	return adaptTyped(raw, "cursor", "CursorRawEvent", adaptCall{id: &id, resolveSeq: resolveSeq}, u.normalizeWith)
}

func (u *CursorAdapter) AdaptAndObserve(ctx context.Context, obs contract.TurnObserver, raw any) (NormalizeResult, error) {
	return adaptAndObserve(ctx, u, obs, raw)
}

// ============================================================================
// 5. OpenCode Adapter (internal/harness/opencode + cmd/nectere-hook)
// ============================================================================

// OpenCodeRawEvent mirrors internal/harness/opencode/transport.go
// pumpTurnStream events and OpenCode hooks (including NECTERE_WORKER_BEARER=1
// bypass awareness).
type OpenCodeRawEvent struct {
	RawMetadata
	Type                 string // system, turn_start, thinking, assistant, tool_call, tool_result, checkpoint, result, error, eof, canceled, hook_pre_invocation, hook_post_tool_use, hook_stop
	IsDelta              bool
	IsError              bool
	UnexpectedEOF        bool
	VerifiedCheckpoint   bool
	WorkerBearer         bool
	PreInvocationSkipped bool
}

// OpenCodeAdapter normalizes OpenCode driver stream and hook events.
type OpenCodeAdapter struct {
	streamNormalizer
}

// NewOpenCodeAdapter constructs an OpenCode turn adapter.
func NewOpenCodeAdapter(id StreamIdentity, clk contract.Clock) *OpenCodeAdapter {
	return &OpenCodeAdapter{
		streamNormalizer: newStreamNormalizer(id, contract.RuntimeOpenCode, contract.SourceDriver, clk),
	}
}

// Normalize maps one OpenCodeRawEvent into a TurnEvent or ignores token deltas
// and telemetry.
func (o *OpenCodeAdapter) Normalize(raw OpenCodeRawEvent) (NormalizeResult, error) {
	return o.normalizeWith(raw, adaptCall{})
}

func (o *OpenCodeAdapter) normalizeWith(raw OpenCodeRawEvent, call adaptCall) (NormalizeResult, error) {
	if reason, ok := checkCommonIgnoredKind(raw.Type); ok {
		return ignoredResult(reason), nil
	}
	if raw.IsDelta {
		return ignoredResult(IgnoreTokenDelta), nil
	}
	typ := strings.ToLower(strings.TrimSpace(raw.Type))
	mode := o.effectiveMode(call.id)
	role := o.effectiveRole(call.id)
	hookGap := raw.PreInvocationSkipped || (raw.WorkerBearer && mode != ModeDriver)
	openCodeInteractiveCoord := mode == ModeHookInteractive && role == contract.RoleCoordinator && !hookGap

	switch typ {
	case "assistant":
		return ignoredResult(IgnoreTokenDelta), nil
	case "step_finish":
		return ignoredResult(IgnoreTelemetry), nil
	case "tool_call":
		if raw.IsError {
			return o.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata, missingHook: hookGap})
		}
		return ignoredResult(IgnoreStatusNoise), nil
	case "hook_session_start":
		if openCodeInteractiveCoord {
			return o.emitWith(call, emitOptions{phase: contract.PhaseStartup, meta: raw.RawMetadata})
		}
		return o.emitHook(call, contract.PhaseStartup, raw.RawMetadata)
	case "system":
		if raw.IsError {
			return o.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata, missingHook: hookGap})
		}
		return o.emitWith(call, emitOptions{phase: contract.PhaseStartup, meta: raw.RawMetadata, missingHook: hookGap})
	case "turn_start":
		return o.emitWith(call, emitOptions{phase: contract.PhasePreTurn, meta: raw.RawMetadata, missingHook: hookGap})
	case "hook_pre_invocation":
		return o.emitWith(call, emitOptions{phase: contract.PhasePreTurn, meta: raw.RawMetadata, missingHook: !openCodeInteractiveCoord})
	case "checkpoint":
		return o.emitWith(call, emitOptions{phase: contract.PhaseCheckpoint, meta: raw.RawMetadata, missingHook: hookGap})
	case "tool_result", "hook_post_tool_use":
		return o.emitToolOutcome(call, raw.RawMetadata, raw.IsError, raw.VerifiedCheckpoint, hookGap || (typ == "hook_post_tool_use" && !openCodeInteractiveCoord))
	case "result":
		return o.emitResult(call, raw.RawMetadata, raw.IsError, hookGap)
	case "hook_stop":
		if openCodeInteractiveCoord {
			return o.emitWith(call, emitOptions{phase: contract.PhasePostTurn, meta: raw.RawMetadata})
		}
		return o.emitHook(call, contract.PhasePostTurn, raw.RawMetadata)
	case "error":
		return o.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata, missingHook: hookGap})
	case "hook_post_tool_use_failure", "hook_session_error":
		if openCodeInteractiveCoord {
			return o.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
		}
		return o.emitHook(call, contract.PhaseFailed, raw.RawMetadata)
	case "eof":
		return o.emitEOF(call, raw.RawMetadata, raw.UnexpectedEOF, hookGap)
	case "request_permission", "session/request_permission":
		return o.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata, extraSignals: []string{"approval_required"}, missingHook: hookGap})
	case "canceled", "cancelled":
		return o.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata, missingHook: hookGap})
	case "hook_message_aborted", "hook_aborted", "hook_canceled":
		if openCodeInteractiveCoord {
			return o.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata})
		}
		return o.emitHook(call, contract.PhaseInterrupted, raw.RawMetadata)
	default:
		return NormalizeResult{}, fmt.Errorf("%w: opencode event type %q", ErrUnsupportedRawEvent, raw.Type)
	}
}

func (o *OpenCodeAdapter) Adapt(raw any) (NormalizeResult, error) {
	return adaptTyped(raw, "opencode", "OpenCodeRawEvent", adaptCall{}, o.normalizeWith)
}

func (o *OpenCodeAdapter) AdaptWithSequence(id StreamIdentity, raw any, resolveSeq SequenceResolver) (NormalizeResult, error) {
	return adaptTyped(raw, "opencode", "OpenCodeRawEvent", adaptCall{id: &id, resolveSeq: resolveSeq}, o.normalizeWith)
}

func (o *OpenCodeAdapter) AdaptAndObserve(ctx context.Context, obs contract.TurnObserver, raw any) (NormalizeResult, error) {
	return adaptAndObserve(ctx, o, obs, raw)
}

// ============================================================================
// 5b. Vertex AI MaaS Adapter (internal/harness/vertexmaas)
// ============================================================================

// VertexMaaSRawEvent mirrors internal/harness/vertexmaas Go-native turn loop
// events (session_start, turn_start, checkpoint, tool_result, result, error,
// rate_limit, canceled).
type VertexMaaSRawEvent struct {
	RawMetadata
	Type               string
	IsDelta            bool
	IsError            bool
	UnexpectedEOF      bool
	VerifiedCheckpoint bool
}

// VertexMaaSAdapter normalizes Vertex AI MaaS driver turn lifecycle events.
type VertexMaaSAdapter struct {
	streamNormalizer
}

// NewVertexMaaSAdapter constructs a Vertex AI MaaS turn adapter.
func NewVertexMaaSAdapter(id StreamIdentity, clk contract.Clock) *VertexMaaSAdapter {
	return &VertexMaaSAdapter{
		streamNormalizer: newStreamNormalizer(id, contract.RuntimeVertexMaaS, contract.SourceDriver, clk),
	}
}

// Normalize maps one VertexMaaSRawEvent into a TurnEvent or ignores token
// deltas and non-boundary chatter.
func (v *VertexMaaSAdapter) Normalize(raw VertexMaaSRawEvent) (NormalizeResult, error) {
	return v.normalizeWith(raw, adaptCall{})
}

func (v *VertexMaaSAdapter) normalizeWith(raw VertexMaaSRawEvent, call adaptCall) (NormalizeResult, error) {
	if reason, ok := checkCommonIgnoredKind(raw.Type); ok {
		return ignoredResult(reason), nil
	}
	if raw.IsDelta {
		return ignoredResult(IgnoreTokenDelta), nil
	}
	typ := strings.ToLower(strings.TrimSpace(raw.Type))
	switch typ {
	case "assistant":
		return ignoredResult(IgnoreTokenDelta), nil
	case "tool_call":
		if raw.IsError {
			return v.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
		}
		return ignoredResult(IgnoreStatusNoise), nil
	case "session_start", "system":
		if raw.IsError {
			return v.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
		}
		return v.emitWith(call, emitOptions{phase: contract.PhaseStartup, meta: raw.RawMetadata})
	case "turn_start", "send_cascade_message":
		return v.emitWith(call, emitOptions{phase: contract.PhasePreTurn, meta: raw.RawMetadata})
	case "checkpoint":
		return v.emitWith(call, emitOptions{phase: contract.PhaseCheckpoint, meta: raw.RawMetadata})
	case "tool_result":
		return v.emitToolOutcome(call, raw.RawMetadata, raw.IsError, raw.VerifiedCheckpoint, false)
	case "result":
		return v.emitResult(call, raw.RawMetadata, raw.IsError, false)
	case "rate_limit":
		return v.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata, extraSignals: []string{"rate_limit"}})
	case "error":
		return v.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
	case "eof":
		return v.emitEOF(call, raw.RawMetadata, raw.UnexpectedEOF, false)
	case "canceled", "cancelled":
		return v.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata})
	default:
		return NormalizeResult{}, fmt.Errorf("%w: vertexmaas event type %q", ErrUnsupportedRawEvent, raw.Type)
	}
}

func (v *VertexMaaSAdapter) Adapt(raw any) (NormalizeResult, error) {
	return adaptTyped(raw, "vertexmaas", "VertexMaaSRawEvent", adaptCall{}, v.normalizeWith)
}

func (v *VertexMaaSAdapter) AdaptWithSequence(id StreamIdentity, raw any, resolveSeq SequenceResolver) (NormalizeResult, error) {
	return adaptTyped(raw, "vertexmaas", "VertexMaaSRawEvent", adaptCall{id: &id, resolveSeq: resolveSeq}, v.normalizeWith)
}

func (v *VertexMaaSAdapter) AdaptAndObserve(ctx context.Context, obs contract.TurnObserver, raw any) (NormalizeResult, error) {
	return adaptAndObserve(ctx, v, obs, raw)
}

// ============================================================================
// 6. Exec Adapter (internal/execruntime + internal/execagents + exthelper)
// ============================================================================

// ExecRawEvent mirrors Catena's non-model NDJSON executable worker protocol
// (init, ping, wake, checkpoint, turn_result, error, outcome_unknown /
// ErrOutcomeUnknown, canceled, process_exit).
type ExecRawEvent struct {
	RawMetadata
	Type          string // init, ping, wake, checkpoint, turn_result, error, outcome_unknown, canceled, process_exit, heartbeat, telemetry, receipt, decision_echo
	OK            bool
	ExitCode      int
	ZeroLLMTokens bool
}

// ExecAdapter normalizes non-model executable worker lifecycle events with
// zero LLM tokens and explicit ErrOutcomeUnknown handling.
type ExecAdapter struct {
	streamNormalizer
}

// NewExecAdapter constructs an executable worker turn adapter.
func NewExecAdapter(id StreamIdentity, clk contract.Clock) *ExecAdapter {
	return &ExecAdapter{
		streamNormalizer: newStreamNormalizer(id, contract.RuntimeExec, contract.SourceExec, clk),
	}
}

// Normalize maps one ExecRawEvent into a TurnEvent or ignores ping/heartbeat/
// telemetry/receipt/echo frames without minting a turn.
func (e *ExecAdapter) Normalize(raw ExecRawEvent) (NormalizeResult, error) {
	return e.normalizeWith(raw, adaptCall{})
}

func (e *ExecAdapter) normalizeWith(raw ExecRawEvent, call adaptCall) (NormalizeResult, error) {
	if reason, ok := checkCommonIgnoredKind(raw.Type); ok {
		return ignoredResult(reason), nil
	}
	typ := strings.ToLower(strings.TrimSpace(raw.Type))
	switch typ {
	case "init":
		return e.emitWith(call, emitOptions{phase: contract.PhaseStartup, meta: raw.RawMetadata})
	case "wake":
		return e.emitWith(call, emitOptions{phase: contract.PhasePreTurn, meta: raw.RawMetadata})
	case "checkpoint":
		return e.emitWith(call, emitOptions{phase: contract.PhaseCheckpoint, meta: raw.RawMetadata})
	case "turn_result":
		phase := contract.PhasePostTurn
		if !raw.OK {
			phase = contract.PhaseFailed
		}
		return e.emitWith(call, emitOptions{phase: phase, meta: raw.RawMetadata})
	case "error":
		return e.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
	case "outcome_unknown":
		// Maps execruntime.ErrOutcomeUnknown fail-closed: cannot claim handoff
		// or capacity reuse while process outcome is unknown.
		return e.emitWith(call, emitOptions{
			phase:         contract.PhaseInterrupted,
			meta:          raw.RawMetadata,
			unknownResult: true,
		})
	case "canceled", "cancelled":
		return e.emitWith(call, emitOptions{phase: contract.PhaseInterrupted, meta: raw.RawMetadata})
	case "process_exit":
		if raw.ExitCode == 0 {
			return e.emitWith(call, emitOptions{phase: contract.PhasePostTurn, meta: raw.RawMetadata})
		}
		return e.emitWith(call, emitOptions{phase: contract.PhaseFailed, meta: raw.RawMetadata})
	default:
		return NormalizeResult{}, fmt.Errorf("%w: exec event type %q", ErrUnsupportedRawEvent, raw.Type)
	}
}

func (e *ExecAdapter) Adapt(raw any) (NormalizeResult, error) {
	return adaptTyped(raw, "exec", "ExecRawEvent", adaptCall{}, e.normalizeWith)
}

func (e *ExecAdapter) AdaptWithSequence(id StreamIdentity, raw any, resolveSeq SequenceResolver) (NormalizeResult, error) {
	return adaptTyped(raw, "exec", "ExecRawEvent", adaptCall{id: &id, resolveSeq: resolveSeq}, e.normalizeWith)
}

func (e *ExecAdapter) AdaptAndObserve(ctx context.Context, obs contract.TurnObserver, raw any) (NormalizeResult, error) {
	return adaptAndObserve(ctx, e, obs, raw)
}

// NewRuntimeAdapter constructs the matching RuntimeAdapter for any of the five
// model runtimes or exec.
func NewRuntimeAdapter(id StreamIdentity, clk contract.Clock) (RuntimeAdapter, error) {
	switch id.Runtime {
	case contract.RuntimeAntigravity:
		return NewAntigravityAdapter(id, clk), nil
	case contract.RuntimeClaude:
		return NewClaudeAdapter(id, clk), nil
	case contract.RuntimeCodex:
		return NewCodexAdapter(id, clk), nil
	case contract.RuntimeCursor:
		return NewCursorAdapter(id, clk), nil
	case contract.RuntimeOpenCode:
		return NewOpenCodeAdapter(id, clk), nil
	case contract.RuntimeVertexMaaS:
		return NewVertexMaaSAdapter(id, clk), nil
	case contract.RuntimeExec:
		return NewExecAdapter(id, clk), nil
	default:
		return nil, fmt.Errorf("%w: unsupported runtime %q", ErrUnsupportedRawEvent, id.Runtime)
	}
}
