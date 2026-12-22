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

	"github.com/WillBeebe/comlink/delivery"
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/comlinkconfig"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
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
	norm := strings.ToLower(strings.TrimSpace(raw))
	if !bridgeAPrintableASCII(norm) {
		return disconnectReasonOther
	}
	out, err := DecideBridgeAClientDisconnect(DecideBridgeAClientDisconnectInput{Raw: norm})
	if err != nil {
		return disconnectReasonOther
	}
	return out.Result
}

func normalizeRedialReason(raw string) string {
	norm := strings.ToLower(strings.TrimSpace(raw))
	if !bridgeAPrintableASCII(norm) {
		return disconnectReasonOther
	}
	out, err := DecideBridgeAClientRedial(DecideBridgeAClientRedialInput{Raw: norm})
	if err != nil {
		return disconnectReasonOther
	}
	return out.Result
}

func normalizeNectereOp(raw string) string {
	if !bridgeAPrintableASCII(raw) {
		return "other"
	}
	out, err := DecideBridgeAClientNectereOp(DecideBridgeAClientNectereOpInput{Raw: raw})
	if err != nil {
		return "other"
	}
	return out.Result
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
	OutcomesCapability          = delivery.Capability
	OutcomesVersion             = delivery.Version
	DefaultEndpoint             = "https://api.comlink.fyi/mcp"
	MaxAllowedCalls             = 128
	DefaultMaxCalls             = MaxAllowedCalls
	DefaultEventRingCap         = 4096
	MaxEventQueueCap            = DefaultEventRingCap
	MaxEventTextBytes           = 65536
	DefaultBackpressureDebounce = 2 * time.Second

	// Delivery outcomes aliased from github.com/WillBeebe/comlink/delivery (comlink.fyi/outcomes v1).
	OutcomeNotSubmitted   = delivery.NotSubmitted
	OutcomeRefused        = delivery.Refused
	OutcomeSwitchAccepted = delivery.SwitchAccepted
	OutcomeUnknown        = delivery.Unknown
	OutcomeCallClosed     = delivery.CallClosed

	EnvComlinkMode             = comlinkconfig.EnvComlinkMode
	EnvComlinkInProcess        = comlinkconfig.EnvComlinkInProcess
	EnvWorkspacePeers          = comlinkconfig.EnvWorkspacePeers
	EnvHostLabel               = "NECTERE_HOST_LABEL"
	EnvComlinkEventRingCap     = "NECTERE_COMLINK_EVENT_RING_CAP"
	EnvOwnerPubKey             = "NECTERE_COMLINK_OWNER_PUBKEY"
	EnvAllowedRootPubs         = "NECTERE_COMLINK_ALLOWED_ROOT_PUBS"
	EnvAutoCheckpointWorkspace = "NECTERE_COMLINK_AUTO_CHECKPOINT_WORKSPACE"
	EnvComlinkCA               = "NECTERE_COMLINK_CA"
	EnvComlinkClientCert       = "NECTERE_COMLINK_CLIENT_CERT"
	EnvComlinkClientKey        = "NECTERE_COMLINK_CLIENT_KEY"
	EnvComlinkAuthHeaderCmd    = "NECTERE_COMLINK_AUTH_HEADER_CMD"
	EnvComlinkAuthHeaderFile   = "NECTERE_COMLINK_AUTH_HEADER_FILE"
	EnvComlinkAudience         = "NECTERE_COMLINK_AUDIENCE"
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
	numberBase36Regex = regexp.MustCompile(comlinkconfig.PeerNumberPattern)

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
	InProcess               bool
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
	CACert                  string
	ClientCert              string
	ClientKey               string
	AuthHeaderCmd           string
	AuthHeaderFile          string
	Audience                string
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

// ConfigFromEnv reads optional Comlink bridge settings from environment variables.
// Returns (cfg, false) when NECTERE_COMLINK_STATE is unset, or when subprocess
// mode (the default) is active and NECTERE_COMLINK_HANDSET is unset.
func ConfigFromEnv() (Config, bool) {
	conn, configured := comlinkconfig.ConnectionFromEnv()
	if !configured {
		return Config{}, false
	}
	state := conn.StateDir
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
		InProcess:               conn.InProcess,
		HandsetBinary:           conn.HandsetBinary,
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
		CACert:                  strings.TrimSpace(os.Getenv(EnvComlinkCA)),
		ClientCert:              strings.TrimSpace(os.Getenv(EnvComlinkClientCert)),
		ClientKey:               strings.TrimSpace(os.Getenv(EnvComlinkClientKey)),
		AuthHeaderCmd:           strings.TrimSpace(os.Getenv(EnvComlinkAuthHeaderCmd)),
		AuthHeaderFile:          strings.TrimSpace(os.Getenv(EnvComlinkAuthHeaderFile)),
		Audience:                strings.TrimSpace(os.Getenv(EnvComlinkAudience)),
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
	stateDir       string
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

// DeliveryEnvelope aliases github.com/WillBeebe/comlink/delivery.Envelope (comlink.fyi/outcomes v1).
// switch_accepted means only that the authenticated exchange accepted the packet on this live session.
type DeliveryEnvelope = delivery.Envelope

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
	var dErr *delivery.Error
	if errors.As(err, &dErr) && dErr != nil {
		return dErr.Envelope, true
	}
	return DeliveryEnvelope{Outcome: OutcomeUnknown, Reason: delivery.BoundReason(err)}, false
}

func boundDeliveryReason(s string) string {
	if s == "" {
		return ""
	}
	return delivery.BoundReason(errors.New(s))
}

// ParseDeliveryEnvelope parses and validates a comlink.fyi/outcomes v1 DeliveryEnvelope.
func ParseDeliveryEnvelope(raw json.RawMessage) (DeliveryEnvelope, bool) {
	return delivery.Parse(raw)
}

// mcpArgs validates subprocess-relevant Config fields and constructs the CLI
// argument slice passed to `<handset> mcp ...`.
func mcpArgs(cfg Config) ([]string, error) {
	caCert := strings.TrimSpace(cfg.CACert)
	clientCert := strings.TrimSpace(cfg.ClientCert)
	clientKey := strings.TrimSpace(cfg.ClientKey)
	authHeaderCmd := strings.TrimSpace(cfg.AuthHeaderCmd)
	authHeaderFile := strings.TrimSpace(cfg.AuthHeaderFile)
	audience := strings.TrimSpace(cfg.Audience)

	if clientCert != "" && clientKey == "" {
		return nil, errors.New("comlinkbridge: ClientCert requires ClientKey to be set")
	}
	if clientKey != "" && clientCert == "" {
		return nil, errors.New("comlinkbridge: ClientKey requires ClientCert to be set")
	}
	if cfg.LocalConfig != "" && !filepath.IsAbs(cfg.LocalConfig) {
		return nil, errors.New("comlinkbridge: absolute local pairing config required")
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
		args = append(args, "--local-config", cfg.LocalConfig)
	}
	if caCert != "" {
		args = append(args, "--ca", caCert)
	}
	if clientCert != "" && clientKey != "" {
		args = append(args, "--client-cert", clientCert, "--client-key", clientKey)
	}
	if authHeaderCmd != "" {
		args = append(args, "--auth-header-cmd", authHeaderCmd)
	}
	if authHeaderFile != "" {
		args = append(args, "--auth-header-file", authHeaderFile)
	}
	if audience != "" {
		args = append(args, "--audience", audience)
	}
	return args, nil
}

// Connect creates a Comlink Carrier using the in-process handset library when
// cfg.InProcess is true (unavailable under -tags google3) or the default MCP
// stdio subprocess otherwise.
func Connect(parent context.Context, cfg Config, opts ClientOptions) (Carrier, error) {
	if cfg.InProcess {
		return ConnectInProcess(parent, cfg, opts)
	}
	return ConnectSubprocess(parent, cfg, opts)
}

// ConnectSubprocess spawns the configured Comlink handset binary in MCP stdio mode,
// negotiates comlink.fyi/events v1, and starts the live event reader loop.
func ConnectSubprocess(parent context.Context, cfg Config, opts ClientOptions) (*Client, error) {
	if !filepath.IsAbs(cfg.HandsetBinary) || !filepath.IsAbs(cfg.StateDir) {
		return nil, errors.New("comlinkbridge: absolute handset binary and state directory required")
	}
	args, err := mcpArgs(cfg)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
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
	c.stateDir = cfg.StateDir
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

// SupportsBinaryDataChannel returns false on MCP-subprocess clients, which do not
// expose binary data-channel v2 framing over stdio JSON-RPC.
func (c *Client) SupportsBinaryDataChannel() bool { return false }

// EnableBinaryDataChannel is a no-op on MCP-subprocess clients.
func (c *Client) EnableBinaryDataChannel(string, bool) {}

// BinaryDataChannelEnabled always returns false on MCP-subprocess clients.
func (c *Client) BinaryDataChannelEnabled(string) bool { return false }

// SendData is unsupported on MCP-subprocess clients; legacy OpArtifactChunk framing is used instead.
func (c *Client) SendData(context.Context, string, []byte) error {
	return errors.New("comlinkbridge: SendData requires an in-process handset carrier")
}

// HandleData is a no-op on MCP-subprocess clients.
func (c *Client) HandleData(string, DataChannelHandler) {}

// DroppedDataCount always returns 0 on MCP-subprocess clients.
func (c *Client) DroppedDataCount() uint64 { return 0 }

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
	runEventChanPump(c.ctx, c.ring, dst)
}

func runEventChanPump(ctx context.Context, ring *EventRing, dst chan Event) {
	for {
		ev, ok := ring.Pop(ctx)
		if !ok {
			return
		}
		select {
		case dst <- ev:
		case <-ctx.Done():
			return
		}
	}
}

// backpressureLoop runs completely outside readLoop() so outbound SayFrame calls
// can safely await JSON-RPC replies read by readLoop() with zero self-deadlock.
func (c *Client) backpressureLoop() {
	runBackpressureLoop(c.ctx, c.done, c.ring, c.bpCh, c.bpDebounce, c.disableBPFrame, c.onBackpressure, c.SayFrame)
}

func runBackpressureLoop(
	ctx context.Context,
	done <-chan struct{},
	ring *EventRing,
	bpCh <-chan BackpressureSignal,
	bpDebounce time.Duration,
	disableBPFrame bool,
	onBackpressure func(BackpressureSignal),
	sayFrame func(context.Context, string, string) error,
) {
	lastSent := make(map[string]time.Time)
	var lastLog time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case sig := <-bpCh:
			now := time.Now()
			ctrlLen, telLen, droppedNow := ring.Stats()
			liveDepth := ctrlLen + telLen
			if liveDepth > sig.QueueDepth {
				sig.QueueDepth = liveDepth
			}
			if droppedNow > sig.DroppedTelemetry {
				sig.DroppedTelemetry = droppedNow
			}
			if lastLog.IsZero() || now.Sub(lastLog) >= bpDebounce {
				lastLog = now
				log.Printf("[comlinkbridge] queue_pressure call=%s depth=%d cap=%d dropped_telemetry=%d",
					sig.CallID, sig.QueueDepth, sig.RingCap, sig.DroppedTelemetry)
			}
			if onBackpressure != nil {
				onBackpressure(sig)
			}
			if disableBPFrame || sig.CallID == "" || !callHex64Pattern.MatchString(sig.CallID) {
				continue
			}
			if prev, ok := lastSent[sig.CallID]; ok && now.Sub(prev) < bpDebounce {
				continue
			}
			lastSent[sig.CallID] = now
			// Prune map periodically if many calls churned.
			if len(lastSent) > 256 {
				for k, ts := range lastSent {
					if now.Sub(ts) >= bpDebounce*2 {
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
			bpCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = sayFrame(bpCtx, sig.CallID, string(frame))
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

// Closed reports whether Close has been initiated on this Client.
func (c *Client) Closed() bool { return c == nil || c.closed.Load() }

// HandsetPublic returns the local handset's verified nex.Public owner identity.
// It prefers WhoisProfile for the registered SelfNumber and falls back cleanly
// to the local handset profile's public credential.owner in local-only mode.
func (c *Client) HandsetPublic(ctx context.Context) (nex.Public, error) {
	if c == nil {
		return nex.Public{}, errors.New("comlinkbridge: nil client")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if selfNum := c.SelfNumber(); selfNum != "" {
		if who, err := c.WhoisProfile(ctx, selfNum); err == nil && who.Credential != nil && who.Credential.Owner.Validate() == nil {
			return who.Credential.Owner, nil
		}
	}
	if c.stateDir == "" {
		return nex.Public{}, errors.New("comlinkbridge: handset state dir unavailable for local identity")
	}
	raw, err := os.ReadFile(filepath.Join(c.stateDir, "handset.json"))
	if err != nil {
		return nex.Public{}, fmt.Errorf("comlinkbridge: read handset profile: %w", err)
	}
	var prof struct {
		Credential *struct {
			Owner nex.Public `json:"owner"`
		} `json:"credential"`
	}
	if err := json.Unmarshal(raw, &prof); err != nil {
		return nex.Public{}, fmt.Errorf("comlinkbridge: decode handset profile: %w", err)
	}
	if prof.Credential == nil {
		return nex.Public{}, errors.New("comlinkbridge: handset profile missing credential")
	}
	if err := prof.Credential.Owner.Validate(); err != nil {
		return nex.Public{}, fmt.Errorf("comlinkbridge: invalid handset owner key: %w", err)
	}
	return prof.Credential.Owner, nil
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
		classifyInboundSayEvent(&ev)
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
