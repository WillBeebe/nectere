// Package comlinkbridge provides a persistent, zero-external-dependency Go MCP
// stdio client for the Comlink handset (comlink.fyi/events v1), plus opt-in
// bidirectional mobile HITL escalation and host-multiplexed federated
// transport="comlink" worker, verifier, and child-swarm execution over
// concurrent E2EE circuits.
package comlinkbridge

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/telemetry"
)

const (
	disconnectReasonReject        = "reject"
	disconnectReasonHangup        = "hangup"
	disconnectReasonClosed        = "closed"
	disconnectReasonDisconnected  = "disconnected"
	disconnectReasonEOF           = "eof"
	disconnectReasonReadError     = "read_error"
	disconnectReasonMalformedJSON = "malformed_json"
	disconnectReasonProtocolError = "protocol_error"
	disconnectReasonAuthError     = "auth_error"
	disconnectReasonHelloTimeout  = "hello_timeout"
	disconnectReasonOther         = "other"

	redialReasonRestored = "restored"

	sentinelErrFrameTooLarge           = "frame_too_large"
	sentinelErrTransferTooLarge        = "transfer_too_large"
	sentinelErrTransferChecksum        = "transfer_checksum_mismatch"
	sentinelErrInvalidChunk            = "invalid_chunk"
	sentinelErrV1MultiplexUnsupported  = "v1_multiplex_unsupported"
	sentinelErrRemoteParentUnsupported = "remote_parent_unsupported"
	sentinelErrPeerNotAllowed          = "peer_not_allowed"
	sentinelErrPeerKeyPinMismatch      = "peer_key_pin_mismatch"
	sentinelErrUnauthorizedStream      = "unauthorized_stream"
	sentinelErrOutboundQueueFull       = "outbound_queue_full"
)

func normalizeDisconnectReason(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case disconnectReasonReject:
		return disconnectReasonReject
	case disconnectReasonHangup:
		return disconnectReasonHangup
	case disconnectReasonClosed:
		return disconnectReasonClosed
	case disconnectReasonDisconnected:
		return disconnectReasonDisconnected
	case disconnectReasonEOF:
		return disconnectReasonEOF
	case disconnectReasonReadError:
		return disconnectReasonReadError
	case disconnectReasonMalformedJSON:
		return disconnectReasonMalformedJSON
	case disconnectReasonProtocolError:
		return disconnectReasonProtocolError
	case disconnectReasonAuthError:
		return disconnectReasonAuthError
	case disconnectReasonHelloTimeout:
		return disconnectReasonHelloTimeout
	default:
		return disconnectReasonOther
	}
}

func normalizeRedialReason(raw string) string {
	if strings.ToLower(strings.TrimSpace(raw)) == redialReasonRestored {
		return redialReasonRestored
	}
	return normalizeDisconnectReason(raw)
}

func normalizeNectereOp(raw string) string {
	switch raw {
	case OpHostHello,
		OpHostHeartbeat,
		OpHostCapacity,
		OpComputeReq,
		OpComputeResp,
		OpRepoSyncProbe,
		OpRepoSyncHeads,
		OpLaneBind,
		OpTaskDispatch,
		OpTaskDispatchBatch,
		OpReviewRequest,
		OpTaskCancel,
		OpTaskProgress,
		OpMidTaskTaper,
		OpMidTaskTaperAck,
		OpWorkReport,
		OpWitnessReview,
		OpAccordVoteRequest,
		OpAccordVoteSubmit,
		OpBoardDelta,
		OpBlackboardPromote,
		OpChildSwarmDispatch,
		OpChildSwarmPrune,
		OpChildRollupReturn,
		OpArtifactChunk,
		OpArtifactAck,
		OpBackpressure,
		OpWorkspaceAnnounce,
		OpWorkspaceLeaseDelta,
		OpWorkspaceMessage,
		OpWorkspaceBlackboard,
		OpWorkspaceDigest,
		OpWorkspaceDigestReq,
		OpSwarmList,
		OpSwarmListResp,
		OpSwarmInit,
		OpSwarmInitResp,
		OpSwarmJoin,
		OpSwarmJoinResp,
		OpSwarmRPC,
		OpSwarmRPCResp,
		OpMemberWake,
		OpOperatorRead,
		OpOperatorReadResp,
		OpDecisionEval,
		OpDecisionEvalResp,
		OpFabricaReserve,
		OpFabricaExtend,
		OpFabricaRelease,
		OpFabricaCapacity,
		OpFabricaResp:
		return raw
	default:
		return "other"
	}
}

func extractNectereOp(text string) (string, bool) {
	if !strings.Contains(text, `"nectere_op"`) {
		return "", false
	}
	const prefix = `{"nectere_op":"`
	if strings.HasPrefix(text, prefix) && strings.HasSuffix(text, "}") {
		rest := text[len(prefix):]
		if end := strings.IndexByte(rest, '"'); end > 0 && strings.IndexByte(rest[:end], '\\') < 0 {
			return normalizeNectereOp(rest[:end]), true
		}
	}
	var hdr struct {
		NectereOp string `json:"nectere_op"`
	}
	if json.Unmarshal([]byte(text), &hdr) != nil || hdr.NectereOp == "" {
		return "", false
	}
	return normalizeNectereOp(hdr.NectereOp), true
}

const (
	EventCapability             = "comlink.fyi/events"
	EventNotification           = "notifications/comlink.fyi/event"
	EventVersion                = 1
	OutcomesCapability          = "comlink.fyi/outcomes"
	OutcomesVersion             = 1
	DefaultEndpoint             = "https://api.comlink.fyi/mcp"
	MaxAllowedCalls             = 128
	DefaultMaxCalls             = MaxAllowedCalls
	DefaultEventRingCap         = 4096
	MaxEventQueueCap            = DefaultEventRingCap
	MaxEventTextBytes           = 65536
	DefaultBackpressureDebounce = 2 * time.Second

	// Delivery outcomes matching origin-comlink internal/delivery (comlink.fyi/outcomes v1).
	OutcomeNotSubmitted    = "not_submitted"
	OutcomeRefused         = "refused"
	OutcomeSwitchAccepted  = "switch_accepted"
	OutcomeUnknown         = "unknown"
	OutcomeCallClosed      = "call_closed"
	maxDeliveryReasonRunes = 160

	EnvWorkspacePeers          = "NECTERE_COMLINK_WORKSPACE_PEERS"
	EnvHostLabel               = "NECTERE_HOST_LABEL"
	EnvComlinkEventRingCap     = "NECTERE_COMLINK_EVENT_RING_CAP"
	EnvOwnerPubKey             = "NECTERE_COMLINK_OWNER_PUBKEY"
	EnvAllowedRootPubs         = "NECTERE_COMLINK_ALLOWED_ROOT_PUBS"
	EnvAutoCheckpointWorkspace = "NECTERE_COMLINK_AUTO_CHECKPOINT_WORKSPACE"
)

// EventRingCapFromEnv returns the inbound Comlink event ring capacity
// (NECTERE_COMLINK_EVENT_RING_CAP, default 4096, clamped to [256, 65536]).
func EventRingCapFromEnv() int {
	raw := strings.TrimSpace(os.Getenv(EnvComlinkEventRingCap))
	if raw == "" {
		return DefaultEventRingCap
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return DefaultEventRingCap
	}
	if n < 256 {
		return 256
	}
	if n > 65536 {
		return 65536
	}
	return n
}

var (
	callHex64Pattern  = regexp.MustCompile(`^[0-9a-f]{64}$`)
	numberBase36Regex = regexp.MustCompile(`^[0-9a-z]{128}$`)

	// ErrFrameTooLarge is returned by SayFrame when a marshaled protocol frame
	// exceeds MaxEventTextBytes (65536 B). SayFrame fails closed with zero truncation.
	ErrFrameTooLarge = errors.New("comlinkbridge: frame exceeds MaxEventTextBytes")
)

// Event mirrors comlink.fyi/events v1 notifications emitted by the local handset.
type Event struct {
	Version int    `json:"version"`
	Seq     uint64 `json:"seq"`
	Type    string `json:"type"`
	Call    string `json:"call,omitempty"`
	From    string `json:"from,omitempty"`
	Text    string `json:"text,omitempty"`

	// parsedOp caches the single JSON decode of Text performed in readLoop
	// so EventRing telemetry classification and FederationBridge.handleSay
	// avoid redundant json.Unmarshal passes over every inbound say frame.
	parsedOp *remoteOpMessage `json:"-"`
}

// Config configures the optional persistent Comlink handset bridge.
type Config struct {
	AgreementUnixHeight     bool
	HandsetBinary           string
	LocalConfig             string
	StateDir                string
	DataDir                 string
	Endpoint                string
	OwnerContact            string
	OwnerPubKey             string
	MaxCalls                int
	AllowedParents          string
	AllowedWorkers          string
	AllowedRootPubs         string
	WorkspacePeers          string
	HostLabel               string
	GitRemote               string
	MaxTransferMB           int
	AutoCheckpointWorkspace bool
}

// DefaultHostLabel returns NECTERE_HOST_LABEL when set, falling back to the
// short OS hostname.
func DefaultHostLabel() string {
	if host := strings.TrimSpace(os.Getenv(EnvHostLabel)); host != "" {
		return host
	}
	if h, err := os.Hostname(); err == nil {
		return strings.TrimSpace(strings.Split(h, ".")[0])
	}
	return ""
}

func defaultHostLabel() string {
	return DefaultHostLabel()
}

// ConfigFromEnv reads optional Comlink bridge settings from environment variables.
// Returns (cfg, false) when NECTERE_COMLINK_HANDSET or NECTERE_COMLINK_STATE is unset.
func ConfigFromEnv() (Config, bool) {
	bin := strings.TrimSpace(os.Getenv("NECTERE_COMLINK_HANDSET"))
	state := strings.TrimSpace(os.Getenv("NECTERE_COMLINK_STATE"))
	if bin == "" || state == "" {
		return Config{}, false
	}
	endpoint := strings.TrimSpace(os.Getenv("NECTERE_COMLINK_ENDPOINT"))
	if endpoint == "" {
		endpoint = DefaultEndpoint
	}
	maxCalls := DefaultMaxCalls
	if raw := strings.TrimSpace(os.Getenv("NECTERE_COMLINK_MAX_CALLS")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 1 && n <= MaxAllowedCalls {
			maxCalls = n
		}
	}
	maxTransferMB := DefaultMaxTransferMB
	if raw := strings.TrimSpace(os.Getenv(EnvMaxTransferMB)); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 1 {
			maxTransferMB = n
		}
	}
	dataDir := strings.TrimSpace(os.Getenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR"))
	if dataDir == "" {
		dataDir = state
	}
	return Config{
		HandsetBinary:           bin,
		AgreementUnixHeight:     strings.TrimSpace(os.Getenv("NECTERE_COMPUTE_CONFIG")) != "",
		LocalConfig:             strings.TrimSpace(os.Getenv("NECTERE_COMLINK_LOCAL_CONFIG")),
		StateDir:                state,
		DataDir:                 dataDir,
		Endpoint:                endpoint,
		OwnerContact:            strings.TrimSpace(os.Getenv("NECTERE_COMLINK_OWNER")),
		OwnerPubKey:             strings.TrimSpace(os.Getenv(EnvOwnerPubKey)),
		MaxCalls:                maxCalls,
		AllowedParents:          strings.TrimSpace(os.Getenv(EnvAllowedParents)),
		AllowedWorkers:          strings.TrimSpace(os.Getenv(EnvAllowedWorkers)),
		AllowedRootPubs:         strings.TrimSpace(os.Getenv(EnvAllowedRootPubs)),
		WorkspacePeers:          strings.TrimSpace(os.Getenv(EnvWorkspacePeers)),
		HostLabel:               DefaultHostLabel(),
		GitRemote:               strings.TrimSpace(os.Getenv(EnvComlinkGitRemote)),
		MaxTransferMB:           maxTransferMB,
		AutoCheckpointWorkspace: parseEnvTruthy(os.Getenv(EnvAutoCheckpointWorkspace)),
	}, true
}

// BackpressureSignal summarizes a queue-pressure event emitted off the readLoop goroutine.
type BackpressureSignal struct {
	CallID           string
	QueueDepth       int
	RingCap          int
	DroppedTelemetry uint64
}

// ClientOptions supplies lifecycle callbacks for a Comlink handset MCP session.
type ClientOptions struct {
	// Events is optional. When non-nil, an async pump forwards prioritized events
	// from the internal 2-tier mutex ring into Events without ever blocking readLoop().
	// When nil, callers read directly from Client.NextEvent(ctx).
	Events               chan Event
	RingCap              int
	OnTerminal           func(Event)
	OnBackpressure       func(BackpressureSignal)
	BackpressureDebounce time.Duration
	DisableBPFrame       bool // optional opt-out for pure escalation-only callers
}

// EventRing is a mutex-guarded 2-tier event ring separating non-droppable
// control/commitment events from droppable telemetry events.
type EventRing struct {
	mu               sync.Mutex
	notify           chan struct{}
	closed           bool
	cap              int
	highWater        int
	control          []Event
	controlHead      int
	telemetry        []Event
	telemetryHead    int
	droppedTelemetry atomic.Uint64
}

// NewEventRing constructs a 2-tier ring with capacity capSize (default DefaultEventRingCap = 4096).
func NewEventRing(capSize int) *EventRing {
	if capSize <= 0 {
		capSize = EventRingCapFromEnv()
	}
	hw := capSize * 3 / 4
	if hw < 1 {
		hw = 1
	}
	return &EventRing{
		notify:    make(chan struct{}, 1),
		cap:       capSize,
		highWater: hw,
		control:   make([]Event, 0, min(capSize, 256)),
		telemetry: make([]Event, 0, min(capSize, 256)),
	}
}

func isTelemetryOp(op string) bool {
	switch op {
	case OpHostHeartbeat, OpHostCapacity, OpBoardDelta, OpWorkspaceAnnounce, OpWorkspaceLeaseDelta, OpWorkspaceDigest:
		return true
	default:
		return false
	}
}

// isTelemetryEvent classifies inbound Comlink events into droppable telemetry
// (host_heartbeat, host_capacity, board_delta, workspace_announce, workspace_lease_delta)
// vs non-droppable control/commitment (including workspace_message and workspace_blackboard).
func isTelemetryEvent(ev Event) bool {
	if ev.Type != "say" || ev.Text == "" {
		return false
	}
	if ev.parsedOp != nil {
		return isTelemetryOp(ev.parsedOp.NectereOp)
	}
	// Fast substring prefilter avoids JSON decoding on ~55 KiB artifact_chunk frames
	// for synthetic Event structs pushed directly to EventRing in tests.
	if !strings.Contains(ev.Text, OpHostHeartbeat) &&
		!strings.Contains(ev.Text, OpHostCapacity) &&
		!strings.Contains(ev.Text, OpBoardDelta) &&
		!strings.Contains(ev.Text, OpWorkspaceAnnounce) &&
		!strings.Contains(ev.Text, OpWorkspaceLeaseDelta) &&
		!strings.Contains(ev.Text, OpWorkspaceDigest) {
		return false
	}
	var hdr struct {
		NectereOp string `json:"nectere_op"`
	}
	if json.Unmarshal([]byte(ev.Text), &hdr) != nil {
		return false
	}
	return isTelemetryOp(hdr.NectereOp)
}

// Push enqueues ev into either the non-droppable control tier or the droppable
// telemetry tier. Never blocks and never drops control/commitment frames.
func (r *EventRing) Push(ev Event) (dropped bool, underPressure bool, depth int) {
	isTel := isTelemetryEvent(ev)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return false, false, 0
	}
	ctrlLen := len(r.control) - r.controlHead
	telLen := len(r.telemetry) - r.telemetryHead
	total := ctrlLen + telLen

	if isTel {
		if total >= r.cap {
			// Drop oldest telemetry when available to keep latest state fresh, or drop incoming.
			if telLen > 0 {
				r.telemetry[r.telemetryHead] = Event{}
				r.telemetryHead++
				r.telemetry = append(r.telemetry, ev)
				r.compactTelemetryLocked()
			}
			r.droppedTelemetry.Add(1)
			dropped = true
			underPressure = true
		} else {
			r.telemetry = append(r.telemetry, ev)
			telLen++
			total++
			if total >= r.highWater {
				underPressure = true
			}
		}
	} else {
		// Control/commitment tier: NEVER drop. Evict oldest telemetry if at capacity.
		if total >= r.cap && telLen > 0 {
			r.telemetry[r.telemetryHead] = Event{}
			r.telemetryHead++
			telLen--
			total--
			r.compactTelemetryLocked()
			r.droppedTelemetry.Add(1)
			dropped = true
			underPressure = true
		}
		r.control = append(r.control, ev)
		ctrlLen++
		total++
		if total >= r.highWater {
			underPressure = true
		}
	}
	depth = ctrlLen + telLen
	r.mu.Unlock()

	if dropped {
		telemetry.Default().Comlink.ObserveRingDrop("telemetry", 1)
	}
	if underPressure {
		telemetry.Default().Comlink.ObserveBackpressure()
	}

	select {
	case r.notify <- struct{}{}:
	default:
	}
	return dropped, underPressure, depth
}

// Pop blocks until an event is available (strictly prioritizing control/commitment
// events ahead of telemetry), the ring is closed and drained, or ctx is canceled.
func (r *EventRing) Pop(ctx context.Context) (Event, bool) {
	for {
		r.mu.Lock()
		if r.controlHead < len(r.control) {
			ev := r.control[r.controlHead]
			r.control[r.controlHead] = Event{}
			r.controlHead++
			r.compactControlLocked()
			r.mu.Unlock()
			return ev, true
		}
		if r.telemetryHead < len(r.telemetry) {
			ev := r.telemetry[r.telemetryHead]
			r.telemetry[r.telemetryHead] = Event{}
			r.telemetryHead++
			r.compactTelemetryLocked()
			r.mu.Unlock()
			return ev, true
		}
		if r.closed {
			r.mu.Unlock()
			return Event{}, false
		}
		r.mu.Unlock()

		select {
		case <-r.notify:
		case <-ctx.Done():
			return Event{}, false
		}
	}
}

// TryPop attempts a non-blocking pop prioritizing control over telemetry.
func (r *EventRing) TryPop() (Event, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.controlHead < len(r.control) {
		ev := r.control[r.controlHead]
		r.control[r.controlHead] = Event{}
		r.controlHead++
		r.compactControlLocked()
		return ev, true
	}
	if r.telemetryHead < len(r.telemetry) {
		ev := r.telemetry[r.telemetryHead]
		r.telemetry[r.telemetryHead] = Event{}
		r.telemetryHead++
		r.compactTelemetryLocked()
		return ev, true
	}
	return Event{}, false
}

// Close marks the ring closed and wakes any blocked Pop callers.
func (r *EventRing) Close() {
	r.mu.Lock()
	if !r.closed {
		r.closed = true
	}
	r.mu.Unlock()
	select {
	case r.notify <- struct{}{}:
	default:
	}
}

// Stats returns current (controlLen, telemetryLen, droppedTelemetry).
func (r *EventRing) Stats() (controlLen, telemetryLen int, dropped uint64) {
	r.mu.Lock()
	controlLen = len(r.control) - r.controlHead
	telemetryLen = len(r.telemetry) - r.telemetryHead
	r.mu.Unlock()
	return controlLen, telemetryLen, r.droppedTelemetry.Load()
}

// Cap returns the configured soft capacity of the 2-tier ring.
func (r *EventRing) Cap() int {
	return r.cap
}

func (r *EventRing) compactControlLocked() {
	live := len(r.control) - r.controlHead
	if live == 0 {
		if cap(r.control) > r.cap*2 {
			r.control = make([]Event, 0, min(r.cap, 256))
		} else {
			r.control = r.control[:0]
		}
		r.controlHead = 0
		return
	}
	if r.controlHead >= 64 && r.controlHead*2 >= len(r.control) {
		if cap(r.control) > max(live*4, 512) {
			next := make([]Event, live, max(live*2, 256))
			copy(next, r.control[r.controlHead:])
			r.control = next
		} else {
			copy(r.control, r.control[r.controlHead:])
			clear(r.control[live:])
			r.control = r.control[:live]
		}
		r.controlHead = 0
	}
}

func (r *EventRing) compactTelemetryLocked() {
	live := len(r.telemetry) - r.telemetryHead
	if live == 0 {
		if cap(r.telemetry) > r.cap*2 {
			r.telemetry = make([]Event, 0, min(r.cap, 256))
		} else {
			r.telemetry = r.telemetry[:0]
		}
		r.telemetryHead = 0
		return
	}
	if r.telemetryHead >= 64 && r.telemetryHead*2 >= len(r.telemetry) {
		if cap(r.telemetry) > max(live*4, 512) {
			next := make([]Event, live, max(live*2, 256))
			copy(next, r.telemetry[r.telemetryHead:])
			r.telemetry = next
		} else {
			copy(r.telemetry, r.telemetry[r.telemetryHead:])
			clear(r.telemetry[live:])
			r.telemetry = r.telemetry[:live]
		}
		r.telemetryHead = 0
	}
}

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id,omitempty"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int64          `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// ToolCallResult captures the decoded MCP tools/call response.
type ToolCallResult struct {
	IsError           bool            `json:"isError,omitempty"`
	StructuredContent json.RawMessage `json:"structuredContent,omitempty"`
	Content           []struct {
		Type string `json:"type"`
		Text string `json:"text,omitempty"`
	} `json:"content,omitempty"`
}

const (
	whoisCacheFreshTTL        = 60 * time.Second
	whoisCacheStaleTTL        = 5 * time.Minute
	whoisOfflineCacheFreshTTL = 2 * time.Second
	whoisOfflineCacheStaleTTL = 10 * time.Second
	whoisCacheMaxEntries      = 1024
)

type whoisCacheEntry struct {
	result    WhoisResult
	fetchedAt time.Time
}

type whoisInFlight struct {
	done chan struct{}
	res  WhoisResult
	err  error
}

type writeReq struct {
	ctx  context.Context
	raw  []byte
	done chan error
}

// Client is a concurrency-safe MCP stdio JSON-RPC 2.0 client speaking
// comlink.fyi/events v1 to a local Comlink handset.
type Client struct {
	ctx            context.Context
	cancel         context.CancelFunc
	writer         io.WriteCloser
	reader         io.ReadCloser
	cmd            *exec.Cmd
	ring           *EventRing
	eventsChan     chan Event // optional compatibility sink pumped off readLoop
	onTerminal     func(Event)
	onBackpressure func(BackpressureSignal)
	bpDebounce     time.Duration
	disableBPFrame bool
	bpCh           chan BackpressureSignal

	writeMu   sync.Mutex
	writeCh   chan writeReq
	pendingMu sync.Mutex
	pending   map[int64]chan rpcEnvelope
	nextID    atomic.Int64

	whoisMu       sync.Mutex
	whoisCache    map[string]whoisCacheEntry
	whoisInFlight map[string]*whoisInFlight
	whoisNow      func() time.Time // optional test clock override

	closed             atomic.Bool
	closeOnce          sync.Once
	done               chan struct{}
	selfNumber         atomic.Value // string populated by Register()
	outcomesNegotiated atomic.Bool  // true when handset negotiated comlink.fyi/outcomes v1
}

// DeliveryEnvelope mirrors origin-comlink internal/delivery.Envelope (comlink.fyi/outcomes v1).
// switch_accepted means only that the authenticated exchange accepted the packet on this live session.
type DeliveryEnvelope struct {
	Outcome string `json:"outcome"`
	Call    string `json:"call,omitempty"`
	Seq     uint64 `json:"seq,omitempty"`
	Reason  string `json:"reason,omitempty"`
}

// DeliveryError wraps a failed Comlink packet submission with its classified DeliveryEnvelope.
type DeliveryError struct {
	Envelope DeliveryEnvelope
	Err      error
}

func (e *DeliveryError) Error() string {
	if e == nil {
		return OutcomeUnknown
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	if e.Envelope.Reason != "" {
		return fmt.Sprintf("comlink delivery %s: %s", e.Envelope.Outcome, e.Envelope.Reason)
	}
	if e.Envelope.Outcome != "" {
		return "comlink delivery " + e.Envelope.Outcome
	}
	return OutcomeUnknown
}

func (e *DeliveryError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// DeliveryEnvelopeFromError extracts a classified DeliveryEnvelope from err when present.
func DeliveryEnvelopeFromError(err error) (DeliveryEnvelope, bool) {
	if err == nil {
		return DeliveryEnvelope{Outcome: OutcomeSwitchAccepted}, true
	}
	var de *DeliveryError
	if errors.As(err, &de) && de != nil {
		return de.Envelope, true
	}
	return DeliveryEnvelope{Outcome: OutcomeUnknown, Reason: boundDeliveryReason(err.Error())}, false
}

func validDeliveryOutcome(outcome string) bool {
	switch outcome {
	case OutcomeNotSubmitted, OutcomeRefused, OutcomeSwitchAccepted, OutcomeUnknown, OutcomeCallClosed:
		return true
	default:
		return false
	}
}

func boundDeliveryReason(s string) string {
	var b strings.Builder
	n := 0
	for _, r := range s {
		if r < 32 || r == 127 {
			continue
		}
		if n >= maxDeliveryReasonRunes {
			break
		}
		b.WriteRune(r)
		n++
	}
	out := b.String()
	if !utf8.ValidString(out) {
		return ""
	}
	return out
}

// ParseDeliveryEnvelope parses and validates a comlink.fyi/outcomes v1 DeliveryEnvelope.
func ParseDeliveryEnvelope(raw json.RawMessage) (DeliveryEnvelope, bool) {
	if len(raw) == 0 {
		return DeliveryEnvelope{}, false
	}
	var env DeliveryEnvelope
	if json.Unmarshal(raw, &env) != nil || !validDeliveryOutcome(env.Outcome) {
		return DeliveryEnvelope{}, false
	}
	env.Reason = boundDeliveryReason(env.Reason)
	return env, true
}

// ConnectSubprocess spawns the configured Comlink handset binary in MCP stdio mode,
// negotiates comlink.fyi/events v1, and starts the live event reader loop.
func ConnectSubprocess(parent context.Context, cfg Config, opts ClientOptions) (*Client, error) {
	if !filepath.IsAbs(cfg.HandsetBinary) || !filepath.IsAbs(cfg.StateDir) {
		return nil, errors.New("comlinkbridge: absolute handset binary and state directory required")
	}
	maxCalls := cfg.MaxCalls
	if maxCalls <= 0 {
		maxCalls = DefaultMaxCalls
	}
	if maxCalls > MaxAllowedCalls {
		maxCalls = MaxAllowedCalls
	}
	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = DefaultEndpoint
	}
	ctx, cancel := context.WithCancel(parent)
	args := []string{
		"mcp", "--enroll",
		"--file", filepath.Join(cfg.StateDir, "handset.json"),
		"--roots", filepath.Join(cfg.StateDir, "roots.json"),
		"--endpoint", endpoint,
	}
	if cfg.AgreementUnixHeight {
		args = append(args, "--agreement-unix-height")
	}
	if maxCalls > 1 {
		args = append(args, "--max-calls", strconv.Itoa(maxCalls))
	}
	if cfg.LocalConfig != "" {
		if !filepath.IsAbs(cfg.LocalConfig) {
			cancel()
			return nil, errors.New("comlinkbridge: absolute local pairing config required")
		}
		args = append(args, "--local-config", cfg.LocalConfig)
	}
	cmd := exec.CommandContext(ctx, cfg.HandsetBinary, args...)
	cmd.Env = activeconv.SanitizedSubprocessEnv(os.Environ(), nil)
	cmd.Stderr = io.Discard
	stdin, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		cancel()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		cancel()
		return nil, fmt.Errorf("start comlink handset: %w", err)
	}
	c, err := connectPipes(ctx, cancel, stdout, stdin, cmd, opts)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, err
	}
	return c, nil
}

// ConnectPipes attaches a Client to an arbitrary stdio reader/writer pair (used by tests).
func ConnectPipes(parent context.Context, r io.ReadCloser, w io.WriteCloser, opts ClientOptions) (*Client, error) {
	ctx, cancel := context.WithCancel(parent)
	return connectPipes(ctx, cancel, r, w, nil, opts)
}

func connectPipes(ctx context.Context, cancel context.CancelFunc, r io.ReadCloser, w io.WriteCloser, cmd *exec.Cmd, opts ClientOptions) (*Client, error) {
	if opts.Events != nil && cap(opts.Events) < 1 {
		cancel()
		return nil, fmt.Errorf("comlinkbridge: Events channel must be buffered when supplied")
	}
	ringCap := opts.RingCap
	if ringCap <= 0 {
		ringCap = EventRingCapFromEnv()
	}
	bpDebounce := opts.BackpressureDebounce
	if bpDebounce <= 0 {
		bpDebounce = DefaultBackpressureDebounce
	}
	c := &Client{
		ctx:            ctx,
		cancel:         cancel,
		reader:         r,
		writer:         w,
		cmd:            cmd,
		ring:           NewEventRing(ringCap),
		eventsChan:     opts.Events,
		onTerminal:     opts.OnTerminal,
		onBackpressure: opts.OnBackpressure,
		bpDebounce:     bpDebounce,
		disableBPFrame: opts.DisableBPFrame,
		bpCh:           make(chan BackpressureSignal, 64),
		writeCh:        make(chan writeReq),
		pending:        make(map[int64]chan rpcEnvelope),
		done:           make(chan struct{}),
	}
	go c.writeLoop()
	go c.readLoop()
	go c.backpressureLoop()
	if c.eventsChan != nil {
		go c.pumpEventsChan(c.eventsChan)
	}

	initCtx, initCancel := context.WithTimeout(ctx, 15*time.Second)
	defer initCancel()
	rawInit, err := c.callRPC(initCtx, "initialize", map[string]any{
		"protocolVersion": "2025-06-18",
		"clientInfo":      map[string]string{"name": "nectere", "version": "2.4.0"},
		"capabilities": map[string]any{
			"experimental": map[string]any{
				EventCapability:    map[string]int{"version": EventVersion},
				OutcomesCapability: map[string]int{"version": OutcomesVersion},
			},
		},
	})
	if err != nil {
		c.Close()
		return nil, fmt.Errorf("mcp initialize failed: %w", err)
	}
	var initResp struct {
		Capabilities struct {
			Experimental map[string]json.RawMessage `json:"experimental"`
		} `json:"capabilities"`
	}
	if err := json.Unmarshal(rawInit, &initResp); err != nil {
		c.Close()
		return nil, fmt.Errorf("invalid initialize result: %w", err)
	}
	var capInfo struct {
		Version int `json:"version"`
	}
	if capRaw, ok := initResp.Capabilities.Experimental[EventCapability]; !ok || json.Unmarshal(capRaw, &capInfo) != nil || capInfo.Version != EventVersion {
		c.Close()
		return nil, errors.New("comlinkbridge: handset did not negotiate comlink.fyi/events v1")
	}
	if outRaw, ok := initResp.Capabilities.Experimental[OutcomesCapability]; ok {
		var outInfo struct {
			Version int `json:"version"`
		}
		if json.Unmarshal(outRaw, &outInfo) == nil && outInfo.Version == OutcomesVersion {
			c.outcomesNegotiated.Store(true)
		}
	}
	if err := c.sendNotification("notifications/initialized", map[string]any{}); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// SupportsOutcomes reports whether the connected handset negotiated comlink.fyi/outcomes v1.
func (c *Client) SupportsOutcomes() bool {
	if c == nil {
		return false
	}
	return c.outcomesNegotiated.Load()
}

// Ring returns the Client's internal 2-tier mutex-guarded event ring.
func (c *Client) Ring() *EventRing { return c.ring }

// NextEvent pops the next prioritized event from the 2-tier event ring.
func (c *Client) NextEvent(ctx context.Context) (Event, bool) {
	if c == nil || c.ring == nil {
		return Event{}, false
	}
	return c.ring.Pop(ctx)
}

func (c *Client) pumpEventsChan(dst chan Event) {
	for {
		ev, ok := c.ring.Pop(c.ctx)
		if !ok {
			return
		}
		select {
		case dst <- ev:
		case <-c.ctx.Done():
			return
		}
	}
}

// backpressureLoop runs completely outside readLoop() so outbound SayFrame calls
// can safely await JSON-RPC replies read by readLoop() with zero self-deadlock.
func (c *Client) backpressureLoop() {
	lastSent := make(map[string]time.Time)
	var lastLog time.Time
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.done:
			return
		case sig := <-c.bpCh:
			now := time.Now()
			ctrlLen, telLen, droppedNow := c.ring.Stats()
			liveDepth := ctrlLen + telLen
			if liveDepth > sig.QueueDepth {
				sig.QueueDepth = liveDepth
			}
			if droppedNow > sig.DroppedTelemetry {
				sig.DroppedTelemetry = droppedNow
			}
			if lastLog.IsZero() || now.Sub(lastLog) >= c.bpDebounce {
				lastLog = now
				log.Printf("[comlinkbridge] queue_pressure call=%s depth=%d cap=%d dropped_telemetry=%d",
					sig.CallID, sig.QueueDepth, sig.RingCap, sig.DroppedTelemetry)
			}
			if c.onBackpressure != nil {
				c.onBackpressure(sig)
			}
			if c.disableBPFrame || sig.CallID == "" || !callHex64Pattern.MatchString(sig.CallID) {
				continue
			}
			if prev, ok := lastSent[sig.CallID]; ok && now.Sub(prev) < c.bpDebounce {
				continue
			}
			lastSent[sig.CallID] = now
			// Prune map periodically if many calls churned.
			if len(lastSent) > 256 {
				for k, ts := range lastSent {
					if now.Sub(ts) >= c.bpDebounce*2 {
						delete(lastSent, k)
					}
				}
			}
			frame, err := json.Marshal(remoteOpMessage{
				NectereOp:    OpBackpressure,
				ProtoVersion: ComlinkProtoV2,
				QueueDepth:   sig.QueueDepth,
				Dropped:      sig.DroppedTelemetry,
			})
			if err != nil {
				continue
			}
			bpCtx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
			_ = c.SayFrame(bpCtx, sig.CallID, string(frame))
			cancel()
		}
	}
}

// Close shuts down the MCP session, unblocks pending calls, and terminates any subprocess.
func (c *Client) Close() {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.cancel()
		if c.ring != nil {
			c.ring.Close()
		}
		if c.writer != nil {
			_ = c.writer.Close()
		}
		if c.reader != nil {
			_ = c.reader.Close()
		}
		c.pendingMu.Lock()
		for id, ch := range c.pending {
			close(ch)
			delete(c.pending, id)
		}
		c.pendingMu.Unlock()
		if c.cmd != nil && c.cmd.Process != nil {
			_ = c.cmd.Process.Kill()
			_ = c.cmd.Wait()
		}
	})
}

// Done is closed when the reader loop exits.
func (c *Client) Done() <-chan struct{} { return c.done }

func (c *Client) failSession(reason string) {
	telemetry.Default().Comlink.ObserveDisconnect(normalizeDisconnectReason(reason))
	if c.onTerminal != nil {
		c.onTerminal(Event{Type: "disconnected"})
	}
	c.Close()
}

func (c *Client) readLoop() {
	defer func() {
		if c.ring != nil {
			c.ring.Close()
		}
		close(c.done)
	}()
	scanner := bufio.NewScanner(c.reader)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	var lastSeq uint64
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var env rpcEnvelope
		if err := json.Unmarshal([]byte(line), &env); err != nil {
			c.failSession(disconnectReasonMalformedJSON)
			return
		}
		if env.ID != nil && env.Method == "" {
			c.pendingMu.Lock()
			ch := c.pending[*env.ID]
			delete(c.pending, *env.ID)
			c.pendingMu.Unlock()
			if ch != nil {
				ch <- env
			}
			continue
		}
		if env.Method != EventNotification {
			continue
		}
		var ev Event
		if env.ID != nil || len(env.Params) > 262144 || json.Unmarshal(env.Params, &ev) != nil || ev.Version != EventVersion || ev.Seq != lastSeq+1 {
			c.failSession(disconnectReasonProtocolError)
			return
		}
		terminal := false
		switch ev.Type {
		case "reject", "hangup", "closed", "disconnected":
			terminal = true
		case "ring", "answer", "say", "agreement":
		default:
			c.failSession(disconnectReasonProtocolError)
			return
		}
		if (ev.Type != "disconnected" && !callHex64Pattern.MatchString(ev.Call)) ||
			((ev.Type == "ring" || ev.Type == "say") && !numberBase36Regex.MatchString(ev.From)) ||
			(ev.From != "" && !numberBase36Regex.MatchString(ev.From)) ||
			len(ev.Text) > MaxEventTextBytes ||
			(ev.Type != "say" && ev.Text != "") {
			c.failSession(disconnectReasonProtocolError)
			return
		}
		lastSeq = ev.Seq
		if ev.Type == "disconnected" {
			c.failSession(disconnectReasonDisconnected)
			return
		}
		if terminal {
			telemetry.Default().Comlink.ObserveDisconnect(normalizeDisconnectReason(ev.Type))
			if c.onTerminal != nil {
				c.onTerminal(ev)
			}
		}
		if ev.Type == "say" && ev.Text != "" && strings.Contains(ev.Text, `"nectere_op"`) {
			var op remoteOpMessage
			if json.Unmarshal([]byte(ev.Text), &op) == nil && op.NectereOp != "" {
				ev.parsedOp = &op
				telemetry.Default().Comlink.ObserveFrame(normalizeNectereOp(op.NectereOp), int64(len(ev.Text)))
			} else if opName, ok := extractNectereOp(ev.Text); ok {
				telemetry.Default().Comlink.ObserveFrame(opName, int64(len(ev.Text)))
			}
		}
		// Non-blocking enqueue into 2-tier mutex ring; NEVER call Say/SayFrame here.
		dropped, underPressure, depth := c.ring.Push(ev)
		if dropped || underPressure {
			select {
			case c.bpCh <- BackpressureSignal{
				CallID:           ev.Call,
				QueueDepth:       depth,
				RingCap:          c.ring.Cap(),
				DroppedTelemetry: c.ring.droppedTelemetry.Load(),
			}:
			default:
			}
		}
	}
	if !c.closed.Load() {
		if scanner.Err() != nil {
			c.failSession(disconnectReasonReadError)
		} else {
			c.failSession(disconnectReasonEOF)
		}
	}
}

func (c *Client) writeLoop() {
	for {
		select {
		case <-c.ctx.Done():
			return
		case req := <-c.writeCh:
			if c.closed.Load() {
				req.done <- errors.New("comlinkbridge: session closed")
				continue
			}
			if err := req.ctx.Err(); err != nil {
				req.done <- err
				continue
			}
			_, err := c.writer.Write(req.raw)
			req.done <- err
		}
	}
}

func (c *Client) sendJSON(v any) error {
	return c.sendJSONContext(context.Background(), v)
}

func (c *Client) sendJSONContext(ctx context.Context, v any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed.Load() {
		return errors.New("comlinkbridge: session closed")
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if c.writeCh == nil {
		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		if c.closed.Load() {
			return errors.New("comlinkbridge: session closed")
		}
		_, err = c.writer.Write(raw)
		return err
	}
	req := writeReq{
		ctx:  ctx,
		raw:  raw,
		done: make(chan error, 1),
	}
	select {
	case c.writeCh <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return errors.New("comlinkbridge: session disconnected")
	case <-c.ctx.Done():
		return errors.New("comlinkbridge: session closed")
	}
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return errors.New("comlinkbridge: session disconnected")
	case <-c.ctx.Done():
		return errors.New("comlinkbridge: session closed")
	}
}

func (c *Client) sendNotification(method string, params any) error {
	return c.sendJSON(rpcRequest{JSONRPC: "2.0", Method: method, Params: params})
}

func (c *Client) callRPC(ctx context.Context, method string, params any) (json.RawMessage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id := c.nextID.Add(1)
	ch := make(chan rpcEnvelope, 1)
	c.pendingMu.Lock()
	if c.closed.Load() {
		c.pendingMu.Unlock()
		return nil, errors.New("comlinkbridge: session closed")
	}
	c.pending[id] = ch
	c.pendingMu.Unlock()

	if err := c.sendJSONContext(ctx, rpcRequest{JSONRPC: "2.0", ID: id, Method: method, Params: params}); err != nil {
		c.pendingMu.Lock()
		delete(c.pending, id)
		c.pendingMu.Unlock()
		return nil, err
	}

	select {
	case env, ok := <-ch:
		if !ok {
			return nil, errors.New("comlinkbridge: session closed while waiting for response")
		}
		if env.Error != nil {
			return nil, fmt.Errorf("mcp error %d: %s", env.Error.Code, env.Error.Message)
		}
		return env.Result, nil
	case <-ctx.Done():
		c.pendingMu.Lock()
		delete(c.pending, id)
		c.pendingMu.Unlock()
		return nil, ctx.Err()
	case <-c.done:
		return nil, errors.New("comlinkbridge: session disconnected")
	}
}

// CallTool invokes an MCP tool on the local Comlink handset and decodes its structured JSON.
func (c *Client) CallTool(ctx context.Context, name string, args map[string]any) (json.RawMessage, error) {
	if args == nil {
		args = map[string]any{}
	}
	raw, err := c.callRPC(ctx, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if err != nil {
		return nil, err
	}
	var res ToolCallResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, fmt.Errorf("decode tools/call %q: %w", name, err)
	}
	if res.IsError {
		for _, item := range res.Content {
			if item.Text != "" {
				rawErr := res.StructuredContent
				if len(rawErr) == 0 && json.Valid([]byte(item.Text)) {
					rawErr = json.RawMessage(item.Text)
				}
				return rawErr, errors.New(item.Text)
			}
		}
		if len(res.StructuredContent) > 0 {
			return res.StructuredContent, fmt.Errorf("comlink tool %q failed: %s", name, string(res.StructuredContent))
		}
		return nil, fmt.Errorf("comlink tool %q refused", name)
	}
	if len(res.StructuredContent) > 0 {
		return res.StructuredContent, nil
	}
	for _, item := range res.Content {
		if item.Text != "" {
			return json.RawMessage(item.Text), nil
		}
	}
	return json.RawMessage("{}"), nil
}

// Register enrolls/reuses the local handset profile with opt-in multi-call capacity (1..128).
func (c *Client) Register(ctx context.Context, maxCalls int) (string, int, error) {
	return c.RegisterWithProfile(ctx, maxCalls, nil)
}

// RegisterWithProfile enrolls/reuses the local handset profile with opt-in multi-call
// capacity (1..128) and an optional public introduction.Profile (name <=64, bio <=280 runes).
func (c *Client) RegisterWithProfile(ctx context.Context, maxCalls int, profile *IntroductionProfile) (string, int, error) {
	if maxCalls > MaxAllowedCalls {
		maxCalls = MaxAllowedCalls
	}
	args := map[string]any{}
	if maxCalls > 1 {
		args["max_calls"] = maxCalls
	}
	if profile != nil {
		if !profile.Valid() {
			return "", 0, errors.New("comlinkbridge: invalid introduction profile")
		}
		args["name"] = profile.Name
		args["bio"] = profile.Bio
	}
	raw, err := c.CallTool(ctx, "register", args)
	if err != nil {
		return "", 0, err
	}
	var out struct {
		Number   string `json:"number"`
		MaxCalls int    `json:"max_calls"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || !numberBase36Regex.MatchString(out.Number) {
		return "", 0, errors.New("comlinkbridge: invalid number from register")
	}
	if out.MaxCalls <= 0 {
		if maxCalls >= 1 && maxCalls <= MaxAllowedCalls {
			out.MaxCalls = maxCalls
		} else {
			out.MaxCalls = 1
		}
	}
	c.selfNumber.Store(out.Number)
	return out.Number, out.MaxCalls, nil
}

// SelfNumber returns the registered 128-char Comlink number of this handset, if registered.
func (c *Client) SelfNumber() string {
	if c == nil {
		return ""
	}
	if v, ok := c.selfNumber.Load().(string); ok {
		return v
	}
	return ""
}

// Contact represents one saved handset address-book contact.
type Contact struct {
	Name                  string `json:"name"`
	Number                string `json:"number"`
	CommunicationApproved bool   `json:"communication_approved"`
}

func (c *Client) ContactsList(ctx context.Context) ([]Contact, error) {
	raw, err := c.CallTool(ctx, "contacts_list", nil)
	if err != nil {
		return nil, err
	}
	var wrap struct {
		Contacts []Contact `json:"contacts"`
	}
	if json.Unmarshal(raw, &wrap) == nil && len(wrap.Contacts) > 0 {
		return wrap.Contacts, nil
	}
	var direct []Contact
	if err := json.Unmarshal(raw, &direct); err != nil {
		return nil, err
	}
	return direct, nil
}

// Whois performs a live presence check via the handset whois RPC without serving
// stale cache hits (critical for dial/redial transitions right after hangup), while
// refreshing the WhoisProfile SWR cache on verified success.
func (c *Client) Whois(ctx context.Context, number string) (bool, error) {
	if c == nil {
		return false, errors.New("comlinkbridge: nil client")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	res, err := c.fetchWhoisProfile(ctx, number)
	if err != nil {
		return false, err
	}
	if key := strings.TrimSpace(number); key != "" {
		c.storeWhoisCacheEntry(key, res)
	}
	return res.Online, nil
}

// UpdateProfile updates this handset's signed public introduction.Profile via update_profile.
func (c *Client) UpdateProfile(ctx context.Context, profile IntroductionProfile) (IntroductionProfile, error) {
	if !profile.Valid() {
		return IntroductionProfile{}, errors.New("comlinkbridge: invalid introduction profile")
	}
	raw, err := c.CallTool(ctx, "update_profile", map[string]any{
		"name": profile.Name,
		"bio":  profile.Bio,
	})
	if err != nil {
		return IntroductionProfile{}, err
	}
	var out struct {
		Updated      bool                 `json:"updated"`
		Introduction *IntroductionProfile `json:"introduction,omitempty"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return IntroductionProfile{}, fmt.Errorf("comlinkbridge: decode update_profile: %w", err)
	}
	if out.Introduction != nil {
		if !out.Introduction.Valid() {
			return IntroductionProfile{}, errors.New("comlinkbridge: handset returned invalid introduction profile")
		}
		c.invalidateWhoisCache(c.SelfNumber())
		return *out.Introduction, nil
	}
	c.invalidateWhoisCache(c.SelfNumber())
	return profile, nil
}

func cloneWhoisResult(r WhoisResult) WhoisResult {
	out := r
	if r.Credential != nil {
		cp := *r.Credential
		if len(cp.Owner.Signing) > 0 {
			cp.Owner.Signing = append([]byte(nil), cp.Owner.Signing...)
		}
		if len(cp.Mother) > 0 {
			cp.Mother = append([]byte(nil), cp.Mother...)
		}
		if len(cp.Signature) > 0 {
			cp.Signature = append([]byte(nil), cp.Signature...)
		}
		out.Credential = &cp
	}
	if r.Introduction != nil {
		cp := *r.Introduction
		out.Introduction = &cp
	}
	if r.SignedIntroduction != nil {
		cp := *r.SignedIntroduction
		if len(cp.Signature) > 0 {
			cp.Signature = append([]byte(nil), cp.Signature...)
		}
		out.SignedIntroduction = &cp
	}
	return out
}

func (c *Client) whoisClock() time.Time {
	if c != nil && c.whoisNow != nil {
		return c.whoisNow()
	}
	return time.Now()
}

func (c *Client) invalidateWhoisCache(number string) {
	number = strings.TrimSpace(number)
	if c == nil || number == "" {
		return
	}
	c.whoisMu.Lock()
	delete(c.whoisCache, number)
	c.whoisMu.Unlock()
}

// WhoisProfile queries live peer presence, public credential, and signed introduction.Profile.
// Verified successful responses are served via a bounded per-Client SWR cache (60s fresh / 5m stale
// for online peers; 2s fresh / 10s stale for offline peers) with singleflight deduplication.
// Errors and signature verification failures are never cached (fail-closed).
func (c *Client) WhoisProfile(ctx context.Context, number string) (WhoisResult, error) {
	if c == nil {
		return WhoisResult{}, errors.New("comlinkbridge: nil client")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := strings.TrimSpace(number)
	if key == "" {
		return c.fetchWhoisProfile(ctx, number)
	}
	now := c.whoisClock()

	c.whoisMu.Lock()
	if entry, ok := c.whoisCache[key]; ok {
		freshTTL := whoisCacheFreshTTL
		staleTTL := whoisCacheStaleTTL
		if !entry.result.Online {
			freshTTL = whoisOfflineCacheFreshTTL
			staleTTL = whoisOfflineCacheStaleTTL
		}
		age := now.Sub(entry.fetchedAt)
		if age >= 0 && age < freshTTL {
			res := cloneWhoisResult(entry.result)
			c.whoisMu.Unlock()
			return res, nil
		}
		if age >= 0 && age < staleTTL {
			res := cloneWhoisResult(entry.result)
			if !c.closed.Load() && c.ctx != nil && c.whoisInFlight[key] == nil {
				fl := &whoisInFlight{done: make(chan struct{})}
				if c.whoisInFlight == nil {
					c.whoisInFlight = make(map[string]*whoisInFlight)
				}
				c.whoisInFlight[key] = fl
				go func() {
					bgCtx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
					defer cancel()
					c.completeWhoisFlight(bgCtx, key, number, fl)
				}()
			}
			c.whoisMu.Unlock()
			return res, nil
		}
	}

	if fl, ok := c.whoisInFlight[key]; ok {
		c.whoisMu.Unlock()
		select {
		case <-fl.done:
			if fl.err != nil {
				return WhoisResult{}, fl.err
			}
			return cloneWhoisResult(fl.res), nil
		case <-ctx.Done():
			return WhoisResult{}, ctx.Err()
		}
	}

	fl := &whoisInFlight{done: make(chan struct{})}
	if c.whoisInFlight == nil {
		c.whoisInFlight = make(map[string]*whoisInFlight)
	}
	c.whoisInFlight[key] = fl
	c.whoisMu.Unlock()

	// Run the RPC on a goroutine detached from a single caller's cancellation when
	// Client has a lifecycle context so a second coalesced caller isn't needlessly
	// aborted if the first caller cancels early; fall back to ctx directly otherwise.
	fetchCtx := ctx
	var fetchCancel context.CancelFunc
	if c.ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			fetchCtx, fetchCancel = context.WithDeadline(c.ctx, deadline)
		} else {
			fetchCtx, fetchCancel = context.WithTimeout(c.ctx, 15*time.Second)
		}
		go func() {
			defer fetchCancel()
			c.completeWhoisFlight(fetchCtx, key, number, fl)
		}()
		select {
		case <-fl.done:
			if fl.err != nil {
				return WhoisResult{}, fl.err
			}
			return cloneWhoisResult(fl.res), nil
		case <-ctx.Done():
			return WhoisResult{}, ctx.Err()
		}
	}
	c.completeWhoisFlight(fetchCtx, key, number, fl)
	if fl.err != nil {
		return WhoisResult{}, fl.err
	}
	return cloneWhoisResult(fl.res), nil
}

func (c *Client) storeWhoisCacheEntry(key string, res WhoisResult) {
	c.whoisMu.Lock()
	if c.whoisCache == nil {
		c.whoisCache = make(map[string]whoisCacheEntry)
	}
	if len(c.whoisCache) >= whoisCacheMaxEntries {
		if _, exists := c.whoisCache[key]; !exists {
			c.evictOldestWhoisLocked()
		}
	}
	c.whoisCache[key] = whoisCacheEntry{
		result:    cloneWhoisResult(res),
		fetchedAt: c.whoisClock(),
	}
	c.whoisMu.Unlock()
}

func (c *Client) completeWhoisFlight(ctx context.Context, key, number string, fl *whoisInFlight) {
	res, err := c.fetchWhoisProfile(ctx, number)
	fl.res = res
	fl.err = err
	c.whoisMu.Lock()
	if err == nil {
		if c.whoisCache == nil {
			c.whoisCache = make(map[string]whoisCacheEntry)
		}
		if len(c.whoisCache) >= whoisCacheMaxEntries {
			if _, exists := c.whoisCache[key]; !exists {
				c.evictOldestWhoisLocked()
			}
		}
		c.whoisCache[key] = whoisCacheEntry{
			result:    cloneWhoisResult(res),
			fetchedAt: c.whoisClock(),
		}
	}
	if c.whoisInFlight[key] == fl {
		delete(c.whoisInFlight, key)
	}
	c.whoisMu.Unlock()
	close(fl.done)
}

func (c *Client) evictOldestWhoisLocked() {
	var oldestKey string
	var oldestTime time.Time
	first := true
	for k, v := range c.whoisCache {
		if first || v.fetchedAt.Before(oldestTime) {
			oldestKey = k
			oldestTime = v.fetchedAt
			first = false
		}
	}
	if !first {
		delete(c.whoisCache, oldestKey)
	}
}

func (c *Client) fetchWhoisProfile(ctx context.Context, number string) (WhoisResult, error) {
	raw, err := c.CallTool(ctx, "whois", map[string]any{"number": number})
	if err != nil {
		return WhoisResult{}, err
	}
	return ParseWhoisResult(number, raw)
}

func (c *Client) parsePacketOutcome(raw json.RawMessage, callErr error, expectCall string) (DeliveryEnvelope, error) {
	parsed, ok := ParseDeliveryEnvelope(raw)
	if callErr != nil {
		if ok {
			if parsed.Call == "" {
				parsed.Call = expectCall
			}
			if parsed.Reason == "" {
				parsed.Reason = boundDeliveryReason(callErr.Error())
			}
			if parsed.Outcome == OutcomeSwitchAccepted {
				parsed.Outcome = OutcomeUnknown
			}
			return parsed, &DeliveryError{Envelope: parsed, Err: callErr}
		}
		outcome := OutcomeRefused
		if errors.Is(callErr, context.Canceled) || errors.Is(callErr, context.DeadlineExceeded) || strings.Contains(strings.ToLower(callErr.Error()), "session closed") || strings.Contains(strings.ToLower(callErr.Error()), "disconnected") {
			outcome = OutcomeUnknown
		}
		env := DeliveryEnvelope{Outcome: outcome, Call: expectCall, Reason: boundDeliveryReason(callErr.Error())}
		return env, &DeliveryError{Envelope: env, Err: callErr}
	}
	if ok {
		if parsed.Call == "" {
			parsed.Call = expectCall
		}
		if parsed.Outcome != OutcomeSwitchAccepted {
			err := fmt.Errorf("comlinkbridge: delivery %s (%s)", parsed.Outcome, parsed.Reason)
			return parsed, &DeliveryError{Envelope: parsed, Err: err}
		}
		return parsed, nil
	}
	if c.SupportsOutcomes() {
		err := errors.New("comlinkbridge: packet tool response missing comlink.fyi/outcomes v1 envelope")
		env := DeliveryEnvelope{Outcome: OutcomeUnknown, Call: expectCall, Reason: boundDeliveryReason(err.Error())}
		return env, &DeliveryError{Envelope: env, Err: err}
	}
	// Legacy non-outcomes handset compatibility: extract optional call ID from legacy response.
	callID := expectCall
	if callID == "" && len(raw) > 0 {
		var legacy struct {
			Call string `json:"call"`
		}
		if json.Unmarshal(raw, &legacy) == nil && legacy.Call != "" {
			callID = legacy.Call
		}
	}
	return DeliveryEnvelope{Outcome: OutcomeSwitchAccepted, Call: callID}, nil
}

// DialWithOutcome dials peer to and returns the classified comlink.fyi/outcomes v1 DeliveryEnvelope.
func (c *Client) DialWithOutcome(ctx context.Context, to string) (DeliveryEnvelope, error) {
	raw, err := c.CallTool(ctx, "dial", map[string]any{"to": to})
	env, parseErr := c.parsePacketOutcome(raw, err, "")
	if parseErr != nil {
		return env, parseErr
	}
	if !callHex64Pattern.MatchString(env.Call) {
		invalidErr := errors.New("comlinkbridge: invalid call id from dial")
		env.Outcome = OutcomeUnknown
		env.Reason = boundDeliveryReason(invalidErr.Error())
		return env, &DeliveryError{Envelope: env, Err: invalidErr}
	}
	return env, nil
}

func (c *Client) Dial(ctx context.Context, to string) (string, error) {
	env, err := c.DialWithOutcome(ctx, to)
	if err != nil {
		return "", err
	}
	return env.Call, nil
}

// AnswerWithOutcome answers call and returns the classified comlink.fyi/outcomes v1 DeliveryEnvelope.
func (c *Client) AnswerWithOutcome(ctx context.Context, call string) (DeliveryEnvelope, error) {
	raw, err := c.CallTool(ctx, "answer", map[string]any{"call": call})
	return c.parsePacketOutcome(raw, err, call)
}

func (c *Client) Answer(ctx context.Context, call string) error {
	_, err := c.AnswerWithOutcome(ctx, call)
	return err
}

// RejectWithOutcome rejects call and returns the classified comlink.fyi/outcomes v1 DeliveryEnvelope.
func (c *Client) RejectWithOutcome(ctx context.Context, call string) (DeliveryEnvelope, error) {
	raw, err := c.CallTool(ctx, "reject", map[string]any{"call": call})
	return c.parsePacketOutcome(raw, err, call)
}

func (c *Client) Reject(ctx context.Context, call string) error {
	_, err := c.RejectWithOutcome(ctx, call)
	return err
}

// HangupWithOutcome hangs up call and returns the classified comlink.fyi/outcomes v1 DeliveryEnvelope.
func (c *Client) HangupWithOutcome(ctx context.Context, call string) (DeliveryEnvelope, error) {
	raw, err := c.CallTool(ctx, "hangup", map[string]any{"call": call})
	return c.parsePacketOutcome(raw, err, call)
}

func (c *Client) Hangup(ctx context.Context, call string) error {
	_, err := c.HangupWithOutcome(ctx, call)
	return err
}

// SayWithOutcome sends human-readable text and returns the classified comlink.fyi/outcomes v1 DeliveryEnvelope.
func (c *Client) SayWithOutcome(ctx context.Context, call, text string) (DeliveryEnvelope, error) {
	if len(text) > 60000 {
		text = text[:60000] + "\n...[truncated]"
	}
	raw, err := c.CallTool(ctx, "say", map[string]any{"call": call, "text": text})
	return c.parsePacketOutcome(raw, err, call)
}

// Say sends human-readable text (used by EscalationBridge), truncating cleanly
// above 60,000 B for mobile readability. Protocol JSON frames MUST use SayFrame.
func (c *Client) Say(ctx context.Context, call, text string) error {
	_, err := c.SayWithOutcome(ctx, call, text)
	return err
}

// SayFrameWithOutcome sends a protocol JSON frame without truncation and returns its DeliveryEnvelope.
func (c *Client) SayFrameWithOutcome(ctx context.Context, call, text string) (DeliveryEnvelope, error) {
	if len(text) > MaxEventTextBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		err := fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, len(text), MaxEventTextBytes)
		env := DeliveryEnvelope{Outcome: OutcomeNotSubmitted, Call: call, Reason: boundDeliveryReason(err.Error())}
		return env, &DeliveryError{Envelope: env, Err: err}
	}
	raw, err := c.CallTool(ctx, "say", map[string]any{"call": call, "text": text})
	env, parseErr := c.parsePacketOutcome(raw, err, call)
	if parseErr == nil {
		op, ok := extractNectereOp(text)
		if !ok {
			op = "other"
		}
		telemetry.Default().Comlink.ObserveFrame(op, int64(len(text)))
	}
	return env, parseErr
}

// SayFrame sends a protocol JSON frame over call without silent truncation.
// Fails closed with ErrFrameTooLarge whenever len(text) > MaxEventTextBytes (65536).
func (c *Client) SayFrame(ctx context.Context, call, text string) error {
	_, err := c.SayFrameWithOutcome(ctx, call, text)
	return err
}

func (c *Client) AgreementOpen(ctx context.Context, args map[string]any) (json.RawMessage, error) {
	return c.CallTool(ctx, "agreement_open", args)
}

func (c *Client) AgreementApply(ctx context.Context, args map[string]any) (json.RawMessage, error) {
	return c.CallTool(ctx, "agreement_apply", args)
}

func (c *Client) AgreementView(ctx context.Context, protocolID string) (json.RawMessage, error) {
	return c.CallTool(ctx, "agreement_view", map[string]any{"protocol_id": protocolID})
}

func (c *Client) AgreementReconcile(ctx context.Context, call, request string) (json.RawMessage, error) {
	args := map[string]any{}
	if call != "" {
		args["call"] = call
	}
	if request != "" {
		args["request"] = request
	}
	return c.CallTool(ctx, "agreement_reconcile", args)
}

func (c *Client) AgreementBroadcast(ctx context.Context, calls []string, accordID string, maxConcurrency int) (json.RawMessage, error) {
	args := map[string]any{"calls": calls}
	if accordID != "" {
		args["accord_id"] = accordID
	}
	if maxConcurrency > 0 {
		args["max_concurrency"] = maxConcurrency
	}
	return c.CallTool(ctx, "agreement_broadcast", args)
}

func (c *Client) AccordOpen(ctx context.Context, call string, spec any) (json.RawMessage, error) {
	return c.CallTool(ctx, "accord_open", map[string]any{"call": call, "spec": spec})
}

func (c *Client) AccordApply(ctx context.Context, args map[string]any) (json.RawMessage, error) {
	return c.CallTool(ctx, "accord_apply", args)
}

func (c *Client) AccordView(ctx context.Context, accordID string) (json.RawMessage, error) {
	return c.CallTool(ctx, "accord_view", map[string]any{"accord_id": accordID})
}

func (c *Client) HandoffSend(ctx context.Context, call string, handoff any, expectedTaskID, expectedResultHash string) (json.RawMessage, error) {
	return c.CallTool(ctx, "handoff_send", map[string]any{
		"call":                 call,
		"handoff":              handoff,
		"expected_task_id":     expectedTaskID,
		"expected_result_hash": expectedResultHash,
	})
}

// ResolvePeerNumber resolves an exact 128-char Comlink number directly or looks up
// a saved contact name (requiring communication_approved == true) via contacts_list.
func (c *Client) ResolvePeerNumber(ctx context.Context, peer string) (string, error) {
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return "", errors.New("comlinkbridge: empty peer")
	}
	if numberBase36Regex.MatchString(peer) {
		return peer, nil
	}
	contacts, err := c.ContactsList(ctx)
	if err != nil {
		return "", fmt.Errorf("resolve contact %q: %w", peer, err)
	}
	for _, ct := range contacts {
		if strings.EqualFold(strings.TrimSpace(ct.Name), peer) {
			if !ct.CommunicationApproved {
				return "", fmt.Errorf("contact %q is not communication_approved", peer)
			}
			if !numberBase36Regex.MatchString(ct.Number) {
				return "", fmt.Errorf("contact %q has invalid Comlink number", peer)
			}
			return ct.Number, nil
		}
	}
	return "", fmt.Errorf("contact %q not found in handset address book", peer)
}
