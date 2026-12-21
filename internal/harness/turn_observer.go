package harness

import (
	"strings"
	"sync"
	"time"
)

// Canonical DriverTurnEvent.Kind constants shared by all five host drivers
// (antigravity, claude, codex, cursor, opencode) and swarm Manager ingestion.
const (
	TurnEventSystem            = "system"
	TurnEventSessionStart      = "session_start"
	TurnEventThreadStarted     = "thread/started"
	TurnEventTurnStart         = "turn_start"
	TurnEventTurnStarted       = "turn/started"
	TurnEventSendMessage       = "send_cascade_message"
	TurnEventToolCall          = "tool_call"
	TurnEventToolResult        = "tool_result"
	TurnEventItemCompleted     = "item/completed"
	TurnEventCheckpoint        = "checkpoint"
	TurnEventResult            = "result"
	TurnEventTurnCompleted     = "turn/completed"
	TurnEventTrajectoryIdle    = "trajectory_idle"
	TurnEventError             = "error"
	TurnEventTrajectoryError   = "trajectory_error"
	TurnEventRateLimit         = "rate_limit"
	TurnEventEOF               = "eof"
	TurnEventCanceled          = "canceled"
	TurnEventTrajectoryCancel  = "trajectory_cancelled"
	TurnEventRequestApproval   = "requestApproval"
	TurnEventRequestUserInput  = "requestUserInput"
	TurnEventRequestPermission = "session/request_permission"
	TurnEventThreadStatus      = "thread/status/changed"
	TurnEventStepFinish        = "step_finish"
)

// TurnEventSink receives host-driver turn boundary callbacks off-lock.
// Implementations must remain non-blocking so driver stream pumps never stall.
type TurnEventSink func(DriverTurnEvent)

// DriverTurnEvent is the zero-dependency driver-to-Manager turn boundary
// payload emitted off-lock by host drivers (Antigravity, Claude, Codex,
// Cursor, OpenCode). It intentionally omits raw prompts, transcripts, and tool
// outputs so untrusted conversation text never crosses the driver seam.
type DriverTurnEvent struct {
	// Host identifies the emitting driver (HostAntigravity, HostClaude,
	// HostCodex, HostCursor, HostOpenCode).
	Host string `json:"host"`

	// ConversationID is the host driver's session, thread, or cascade ID.
	ConversationID string `json:"conversation_id"`

	// SwarmID and MemberName optionally carry fallback identity parsed from
	// StartCascadeParams.Tags ("nexum-swarm:<id>", "member:<name>") so events
	// emitted during the pre-enrollment window still resolve cleanly.
	SwarmID    string `json:"swarm_id,omitempty"`
	MemberName string `json:"member_name,omitempty"`

	// TurnID uniquely identifies the logical turn within ConversationID
	// (e.g., Codex turn.id, Claude/Cursor/OpenCode per-SendMessage turnGen,
	// Antigravity dispatch sequence). Drivers should populate TurnID on every
	// turn event so retries and restart replays deduplicate deterministically.
	TurnID string `json:"turn_id,omitempty"`

	// CallOrItemID optionally disambiguates multiple events within one turn
	// (e.g., tool_use_id, item_id, request_id) in deterministic event IDs.
	CallOrItemID string `json:"call_or_item_id,omitempty"`

	// Kind is the raw driver event kind or JSON-RPC method (see TurnEvent* constants).
	Kind string `json:"kind"`

	// Subtype carries driver-specific subtypes (e.g., Claude "init", "failed_mcp_server").
	Subtype string `json:"subtype,omitempty"`

	// TurnStatus carries terminal turn status (e.g., Codex "completed", "failed",
	// "interrupted", "cancelled", or thread/status/changed "systemError").
	TurnStatus string `json:"turn_status,omitempty"`

	// FailedMCPServer carries a non-empty indicator when Claude system init
	// reports a failed MCP server (classified/scrubbed downstream; never copied
	// raw into TurnEvent).
	FailedMCPServer string `json:"failed_mcp_server,omitempty"`

	// Classified boolean flags from driver transport parsing.
	IsDelta            bool `json:"is_delta,omitempty"`
	IsError            bool `json:"is_error,omitempty"`
	UnexpectedEOF      bool `json:"unexpected_eof,omitempty"`
	VerifiedCheckpoint bool `json:"verified_checkpoint,omitempty"`
	DisableAllHooks    bool `json:"disable_all_hooks,omitempty"`
	WorkerBearer       bool `json:"worker_bearer,omitempty"`

	// Signal carries an optional pre-classified signal token (e.g.,
	// "quota_exhausted", "permission_denied", "approval_required",
	// "user_input_required", "preempted").
	Signal string `json:"signal,omitempty"`

	// ErrorClass carries a classified error summary that downstream Cogito
	// adapters scrub into a signal class plus opaque digest (never copied raw).
	ErrorClass string `json:"error_class,omitempty"`

	// ObservedAtUTC records when the driver observed the boundary.
	ObservedAtUTC time.Time `json:"observed_at_utc,omitempty"`
}

// ParseSwarmMemberTags extracts swarmID and memberName from StartCascadeParams
// tags ("nexum-swarm:<id>", fallback "swarm:<id>", and "member:<name>").
// "nexum-swarm:" always takes precedence over "swarm:".
func ParseSwarmMemberTags(tags []string) (swarmID, memberName string) {
	hasNexumSwarm := false
	for _, raw := range tags {
		t := strings.TrimSpace(raw)
		if id, ok := strings.CutPrefix(t, "nexum-swarm:"); ok {
			if id = strings.TrimSpace(id); id != "" {
				swarmID = id
				hasNexumSwarm = true
			}
		} else if id, ok := strings.CutPrefix(t, "swarm:"); ok && !hasNexumSwarm {
			if id = strings.TrimSpace(id); id != "" {
				swarmID = id
			}
		} else if mem, ok := strings.CutPrefix(t, "member:"); ok {
			if mem = strings.TrimSpace(mem); mem != "" {
				memberName = mem
			}
		}
	}
	return swarmID, memberName
}

// ShouldSuppressDriverTurnEvent reports whether ev is guaranteed non-boundary
// stream chatter (token deltas, usage telemetry, step_finish, heartbeats,
// pings, receipts, decision echoes, or non-error/non-checkpoint tool_call/
// thread-status noise) that must never trigger turn evaluation.
func ShouldSuppressDriverTurnEvent(ev DriverTurnEvent) bool {
	if ev.IsDelta {
		return true
	}
	kind := strings.ToLower(strings.TrimSpace(ev.Kind))
	switch kind {
	case "",
		"assistant",
		"thinking",
		"token_delta", "delta", "text_delta",
		"item/agentmessage/delta", "item/plan/delta", "item/commandexecution/outputdelta",
		"thread/tokenusage/updated",
		"step_finish",
		"heartbeat", "ping", "pong",
		"telemetry", "token_usage", "usage",
		"receipt", "terminal_receipt",
		"decision_echo", "cogito_echo",
		"item/started":
		return true
	case "tool_call":
		return !ev.IsError && !ev.VerifiedCheckpoint
	case "thread/status/changed":
		if ev.IsError {
			return false
		}
		switch strings.ToLower(strings.TrimSpace(ev.TurnStatus)) {
		case "error", "failed", "systemerror", "system_error":
			return false
		default:
			return true
		}
	default:
		return false
	}
}

// EmitTurnEvent forwards ev to sink when non-nil and not suppressed stream
// chatter, stamping ObservedAtUTC if unset. Drivers MUST call EmitTurnEvent
// off-lock (after releasing driver/session mutexes).
func EmitTurnEvent(sink TurnEventSink, ev DriverTurnEvent) {
	if sink == nil || ShouldSuppressDriverTurnEvent(ev) {
		return
	}
	ev.Host = strings.TrimSpace(ev.Host)
	ev.ConversationID = strings.TrimSpace(ev.ConversationID)
	ev.SwarmID = strings.TrimSpace(ev.SwarmID)
	ev.MemberName = strings.TrimSpace(ev.MemberName)
	ev.TurnID = strings.TrimSpace(ev.TurnID)
	ev.CallOrItemID = strings.TrimSpace(ev.CallOrItemID)
	ev.Kind = strings.TrimSpace(ev.Kind)
	ev.Subtype = strings.TrimSpace(ev.Subtype)
	ev.TurnStatus = strings.TrimSpace(ev.TurnStatus)
	if ev.ObservedAtUTC.IsZero() {
		ev.ObservedAtUTC = time.Now().UTC()
	}
	sink(ev)
}

// TurnStreamTracker tracks per-turnGen terminal boundary state for streaming
// drivers (Claude, Cursor, OpenCode) so trailing io.EOF after result/error/
// rate_limit/failed_mcp_server never double-emits post_turn, while an EOF
// before any terminal frame emits either canceled or eof{UnexpectedEOF}.
type TurnStreamTracker struct {
	mu          sync.Mutex
	turnID      string
	sawTerminal bool
}

// NewTurnStreamTracker creates a tracker bound to one logical turn generation.
func NewTurnStreamTracker(turnID string) *TurnStreamTracker {
	return &TurnStreamTracker{turnID: strings.TrimSpace(turnID)}
}

// TurnID returns the logical turn ID bound to this tracker.
func (t *TurnStreamTracker) TurnID() string {
	if t == nil {
		return ""
	}
	return t.turnID
}

// MarkTerminal records that a terminal event (result, error, rate_limit,
// failed_mcp_server, or canceled) has been observed for this turn. Returns true
// on the first transition to terminal and false if already terminal.
func (t *TurnStreamTracker) MarkTerminal() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sawTerminal {
		return false
	}
	t.sawTerminal = true
	return true
}

// SawTerminal reports whether a terminal event has already been observed.
func (t *TurnStreamTracker) SawTerminal() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.sawTerminal
}

// EOFEvent returns the terminal DriverTurnEvent to emit when a turn stream
// closes with io.EOF or stream error. When a terminal event was already
// observed, it returns (_, false) so trailing EOF never double-emits post_turn.
func (t *TurnStreamTracker) EOFEvent(base DriverTurnEvent, unexpected, canceled bool) (DriverTurnEvent, bool) {
	if t == nil || !t.MarkTerminal() {
		return DriverTurnEvent{}, false
	}
	if base.TurnID == "" {
		base.TurnID = t.turnID
	}
	if canceled {
		base.Kind = TurnEventCanceled
		base.UnexpectedEOF = false
		return base, true
	}
	base.Kind = TurnEventEOF
	base.UnexpectedEOF = unexpected
	return base, true
}
