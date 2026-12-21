// Package antigravity implements the Antigravity host Driver for
// internal/harness by wrapping *lsclient.Client safely (including nil offline
// mode), forwarding all optional lsclient interfaces, and self-registering
// under harness.HostAntigravity at package init time.
package antigravity

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const (
	maxTranscriptBytes = 128 << 20 // 128 MiB ceiling matching swarm transcript archival
)

var (
	// ErrOffline is returned when an RPC method is invoked on an offline
	// Antigravity driver (nil *lsclient.Client or nil *Driver).
	ErrOffline = fmt.Errorf("antigravity: %w", harness.ErrOffline)
	// ErrClosed is returned when a method is invoked after Driver.Close.
	ErrClosed = fmt.Errorf("antigravity: %w", harness.ErrClosed)
)

// Compile-time assertions guaranteeing full Driver, TranscriptProvider,
// lsclient.API, and optional lsclient interface compatibility.
var (
	_ harness.Driver                     = (*Driver)(nil)
	_ harness.TranscriptProvider         = (*Driver)(nil)
	_ harness.QuotaReporter              = (*Driver)(nil)
	_ lsclient.API                       = (*Driver)(nil)
	_ lsclient.TokenUsageProvider        = (*Driver)(nil)
	_ lsclient.SessionStateProvider      = (*Driver)(nil)
	_ lsclient.FreshTrajectoriesProvider = (*Driver)(nil)
	_ lsclient.ModelsCacheInvalidator    = (*Driver)(nil)
	_ lsclient.RateLimitHookSetter       = (*Driver)(nil)
	_ lsclient.ModelStatusProvider       = (*Driver)(nil)
)

func init() {
	harness.Register(harness.HostAntigravity, Open)
}

// Option customizes an Antigravity Driver constructed via New.
type Option func(*Driver)

// WithBrainDir overrides the Antigravity brain directory used by GetTranscript.
func WithBrainDir(dir string) Option {
	return func(d *Driver) {
		if trimmed := strings.TrimSpace(dir); trimmed != "" {
			d.brainDir = filepath.Clean(trimmed)
		}
	}
}

// WithDataDir sets the Nectere data directory used for brain directory fallback
// resolution when BrainDir is not explicitly set.
func WithDataDir(dir string) Option {
	return func(d *Driver) {
		if trimmed := strings.TrimSpace(dir); trimmed != "" {
			d.dataDir = filepath.Clean(trimmed)
		}
	}
}

// WithPluginDataDir sets the plugin data directory used for brain directory
// fallback resolution when BrainDir is not explicitly set.
func WithPluginDataDir(dir string) Option {
	return func(d *Driver) {
		if trimmed := strings.TrimSpace(dir); trimmed != "" {
			d.pluginDataDir = filepath.Clean(trimmed)
		}
	}
}

// WithEndpoint records a sanitized endpoint string for DriverMeta.
func WithEndpoint(endpoint string) Option {
	return func(d *Driver) {
		d.endpoint = sanitizeEndpoint(endpoint)
	}
}

// WithTurnObserver attaches a non-blocking harness.TurnEventSink invoked
// off-lock at Antigravity driver turn lifecycle boundaries.
func WithTurnObserver(fn harness.TurnEventSink) Option {
	return func(d *Driver) {
		d.turnObserver = fn
	}
}

type agSessionState struct {
	swarmID       string
	memberName    string
	turnSeq       uint64
	activeTurnID  string
	active        bool
	terminalTurns map[string]bool
	// emitMu serializes TurnObserver callbacks per conversation without holding
	// d.sessionsMu (strict lock order: emitMu -> d.sessionsMu, never reverse).
	emitMu sync.Mutex
}

func (st *agSessionState) markTurnTerminalLocked(turnID string) bool {
	if st == nil {
		return false
	}
	if st.terminalTurns == nil {
		st.terminalTurns = make(map[string]bool)
	}
	tid := strings.TrimSpace(turnID)
	if tid == "" {
		return false
	}
	if st.terminalTurns[tid] {
		return false
	}
	st.terminalTurns[tid] = true
	return true
}

// Driver wraps *lsclient.Client to satisfy harness.Driver,
// harness.TranscriptProvider, lsclient.API, and all optional lsclient
// capability interfaces, while operating safely when client is nil (offline mode).
type Driver struct {
	client        *lsclient.Client
	brainDir      string
	dataDir       string
	pluginDataDir string
	endpoint      string
	turnObserver  harness.TurnEventSink
	closed        atomic.Bool

	sessionsMu sync.Mutex
	sessions   map[string]*agSessionState
}

// New constructs an Antigravity Driver wrapping client. Passing a nil *lsclient.Client
// creates a safe degraded offline driver whose RPC methods return ErrOffline.
func New(client *lsclient.Client, opts ...Option) *Driver {
	d := &Driver{
		client:   client,
		sessions: make(map[string]*agSessionState),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	return d
}

// Open constructs an Antigravity Driver from cfg, resolving *lsclient.Client from
// cfg.LSClient, cfg.Options, cfg.Endpoint+cfg.AuthToken, or
// ANTIGRAVITY_LS_ADDRESS+ANTIGRAVITY_CSRF_TOKEN. When credentials are absent and
// cfg.RequireOnline is false, Open returns a nil-wrapped degraded offline driver.
func Open(ctx context.Context, cfg harness.Config) (harness.Driver, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	var opts []Option
	if cfg.BrainDir != "" {
		opts = append(opts, WithBrainDir(cfg.BrainDir))
	}
	if cfg.DataDir != "" {
		opts = append(opts, WithDataDir(cfg.DataDir))
	}
	if cfg.PluginDataDir != "" {
		opts = append(opts, WithPluginDataDir(cfg.PluginDataDir))
	}
	if cfg.TurnObserver != nil {
		opts = append(opts, WithTurnObserver(cfg.TurnObserver))
	}

	client := cfg.LSClient
	if client == nil && cfg.Options != nil {
		for _, k := range []string{"ls_client", "client"} {
			if c, ok := cfg.Options[k].(*lsclient.Client); ok && c != nil {
				client = c
				break
			}
		}
	}

	addr := firstNonEmpty(cfg.Endpoint, envVal(cfg, "ANTIGRAVITY_LS_ADDRESS"))
	csrf := firstNonEmpty(cfg.AuthToken, envVal(cfg, "ANTIGRAVITY_CSRF_TOKEN"))

	if client != nil {
		if addr != "" {
			opts = append(opts, WithEndpoint(normalizeLSBaseURL(addr)))
		}
		return New(client, opts...), nil
	}

	if addr != "" && csrf != "" {
		baseURL := normalizeLSBaseURL(addr)
		opts = append(opts, WithEndpoint(baseURL))
		return New(lsclient.New(baseURL, csrf), opts...), nil
	}

	if (addr != "" || csrf != "") || cfg.RequireOnline {
		return nil, errors.New("antigravity: ANTIGRAVITY_LS_ADDRESS and ANTIGRAVITY_CSRF_TOKEN (or Config.LSClient) must both be set")
	}

	return New(nil, opts...), nil
}

// Client returns the underlying *lsclient.Client, or nil in offline mode.
func (d *Driver) Client() *lsclient.Client {
	if d == nil {
		return nil
	}
	return d.client
}

// DriverMeta returns runtime metadata and supported capabilities for the Antigravity driver.
func (d *Driver) DriverMeta() harness.Meta {
	meta := harness.Meta{
		Name:        harness.HostAntigravity,
		DisplayName: "Antigravity",
		Connected:   false,
		Capabilities: harness.Capabilities{
			SupportsAuxPane:           true,
			SupportsProactiveQuota:    true,
			SupportsStreamableHTTPMCP: false,
			SupportsThreadFork:        true,
			SupportsTranscriptRead:    true,
			CrossFamilyNative:         true,
			ModelProfile:              harness.HostAntigravity,
		},
	}
	if d == nil {
		return meta
	}
	meta.Endpoint = d.endpoint
	if !d.closed.Load() && d.client != nil {
		meta.Connected = true
	}
	return meta
}

// Close marks the driver closed idempotently and emits canceled boundaries for
// any tracked active Antigravity turns while serializing against per-session
// emission so no lifecycle events are emitted after Close returns.
func (d *Driver) Close() error {
	if d == nil {
		return nil
	}
	if d.closed.CompareAndSwap(false, true) {
		type sessionTarget struct {
			convID string
			st     *agSessionState
		}
		d.sessionsMu.Lock()
		targets := make([]sessionTarget, 0, len(d.sessions))
		for convID, st := range d.sessions {
			targets = append(targets, sessionTarget{convID: convID, st: st})
		}
		d.sessionsMu.Unlock()
		for _, item := range targets {
			item.st.emitMu.Lock()
			d.sessionsMu.Lock()
			var ev *harness.DriverTurnEvent
			if item.st.active && item.st.markTurnTerminalLocked(item.st.activeTurnID) {
				item.st.active = false
				e := d.newAntigravityTurnEvent(item.convID, item.st.swarmID, item.st.memberName, item.st.activeTurnID, harness.TurnEventTrajectoryCancel)
				ev = &e
			}
			d.sessionsMu.Unlock()
			if ev != nil {
				d.emitTurnEvent(*ev)
			}
			item.st.emitMu.Unlock()
		}
	}
	return nil
}

func (d *Driver) getOrCreateSessionLocked(convID string) *agSessionState {
	if d.sessions == nil {
		d.sessions = make(map[string]*agSessionState)
	}
	st, ok := d.sessions[convID]
	if !ok {
		st = &agSessionState{
			terminalTurns: make(map[string]bool),
		}
		d.sessions[convID] = st
	}
	return st
}

func (d *Driver) emitTurnEvent(ev harness.DriverTurnEvent) {
	if d == nil || d.turnObserver == nil {
		return
	}
	if ev.Host == "" {
		ev.Host = harness.HostAntigravity
	}
	harness.EmitTurnEvent(d.turnObserver, ev)
}

func (d *Driver) newAntigravityTurnEvent(convID, swarmID, memberName, turnID, kind string) harness.DriverTurnEvent {
	return harness.DriverTurnEvent{
		Host:           harness.HostAntigravity,
		ConversationID: convID,
		SwarmID:        swarmID,
		MemberName:     memberName,
		TurnID:         turnID,
		Kind:           kind,
	}
}

// classifyAntigravityError maps LS RPC errors into bounded privacy-safe error
// classes without copying raw URLs, CSRF tokens, prompts, or server bodies.
func classifyAntigravityError(err error, defaultClass string) (errClass, signal string) {
	if err == nil {
		return defaultClass, ""
	}
	if lsclient.IsRateLimitErr(err) {
		return "rate_limit", "quota_exhausted"
	}
	low := strings.ToLower(strings.TrimSpace(err.Error()))
	switch {
	case strings.Contains(low, "429") || strings.Contains(low, "rate limit") || strings.Contains(low, "too many requests") || strings.Contains(low, "quota") || strings.Contains(low, "resource_exhausted"):
		return "rate_limit", "quota_exhausted"
	case strings.Contains(low, "out of memory") || strings.Contains(low, "oom"):
		return "oom", "oom"
	case strings.Contains(low, "permission denied") || strings.Contains(low, "unauthorized") || strings.Contains(low, "forbidden"):
		return "permission_denied", "permission_denied"
	case strings.Contains(low, "workspace conflict") || strings.Contains(low, "lease conflict"):
		return "workspace_conflict", "workspace_conflict"
	case strings.Contains(low, "context canceled") || strings.Contains(low, "cancelled") || strings.Contains(low, "canceled"):
		return "context_canceled", ""
	case strings.Contains(low, "deadline exceeded") || strings.Contains(low, "timed out") || strings.Contains(low, "timeout"):
		return "timeout", ""
	default:
		if defaultClass == "" {
			defaultClass = "antigravity_error"
		}
		return defaultClass, ""
	}
}

func (d *Driver) liveClient() (*lsclient.Client, error) {
	if d == nil {
		return nil, ErrOffline
	}
	if d.closed.Load() {
		return nil, ErrClosed
	}
	if d.client == nil {
		return nil, ErrOffline
	}
	return d.client, nil
}

func normalizeCtx(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// --- lsclient.API implementation ---

func (d *Driver) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	c, err := d.liveClient()
	if err != nil {
		return nil, err
	}
	return c.GetModels(normalizeCtx(ctx))
}

func (d *Driver) ResolveModel(ctx context.Context, query string) (lsclient.ResolvedModel, error) {
	c, err := d.liveClient()
	if err != nil {
		return lsclient.ResolvedModel{}, err
	}
	return c.ResolveModel(normalizeCtx(ctx), query)
}

func (d *Driver) StartCascade(ctx context.Context, params lsclient.StartCascadeParams) (string, error) {
	c, err := d.liveClient()
	if err != nil {
		return "", err
	}
	cid, err := c.StartCascade(normalizeCtx(ctx), params)
	if err != nil {
		return "", err
	}
	cid = strings.TrimSpace(cid)
	if cid != "" {
		swarmID, memberName := harness.ParseSwarmMemberTags(params.Tags)
		d.sessionsMu.Lock()
		if d.closed.Load() {
			d.sessionsMu.Unlock()
			return "", ErrClosed
		}
		st := d.getOrCreateSessionLocked(cid)
		d.sessionsMu.Unlock()

		st.emitMu.Lock()
		d.sessionsMu.Lock()
		if d.closed.Load() {
			d.sessionsMu.Unlock()
			st.emitMu.Unlock()
			return "", ErrClosed
		}
		st.swarmID = firstNonEmpty(swarmID, st.swarmID)
		st.memberName = firstNonEmpty(memberName, st.memberName)
		evSwarmID, evMemberName := st.swarmID, st.memberName
		d.sessionsMu.Unlock()

		d.emitTurnEvent(d.newAntigravityTurnEvent(cid, evSwarmID, evMemberName, "", harness.TurnEventSessionStart))
		st.emitMu.Unlock()
	}
	return cid, nil
}

func (d *Driver) SupportsContextCompact(cascadeID string) bool {
	c, err := d.liveClient()
	return err == nil && c.SupportsContextCompact(cascadeID)
}

func (d *Driver) SendUserCascadeMessage(ctx context.Context, params lsclient.SendMessageParams) error {
	c, err := d.liveClient()
	if err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	convID := strings.TrimSpace(params.CascadeID)
	var (
		st     *agSessionState
		turnID string
	)
	if convID != "" {
		d.sessionsMu.Lock()
		if d.closed.Load() {
			d.sessionsMu.Unlock()
			return ErrClosed
		}
		st = d.getOrCreateSessionLocked(convID)
		d.sessionsMu.Unlock()

		st.emitMu.Lock()
		d.sessionsMu.Lock()
		if d.closed.Load() {
			d.sessionsMu.Unlock()
			st.emitMu.Unlock()
			return ErrClosed
		}
		// Close out any previously active turn cleanly before starting an
		// overlapping turn on the same cascadeID so prior turns are never
		// stranded without a terminal boundary.
		var supersedeEv *harness.DriverTurnEvent
		if st.active && st.markTurnTerminalLocked(st.activeTurnID) {
			e := d.newAntigravityTurnEvent(convID, st.swarmID, st.memberName, st.activeTurnID, harness.TurnEventTrajectoryCancel)
			supersedeEv = &e
		}
		st.turnSeq++
		turnID = fmt.Sprintf("turn-%d", st.turnSeq)
		st.activeTurnID = turnID
		st.active = true
		swarmID, memberName := st.swarmID, st.memberName
		d.sessionsMu.Unlock()

		// Emit pre_turn strictly BEFORE the LS RPC so concurrent Close,
		// CancelCascadeInvocation, or WaitForConversationFullyIdle always see
		// st.active == true and serialize strictly after pre_turn via st.emitMu.
		if supersedeEv != nil {
			d.emitTurnEvent(*supersedeEv)
		}
		d.emitTurnEvent(d.newAntigravityTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventSendMessage))
		st.emitMu.Unlock()
	}

	err = c.SendUserCascadeMessage(ctx, params)
	if err != nil {
		if st != nil {
			st.emitMu.Lock()
			d.sessionsMu.Lock()
			emitErr := !d.closed.Load() && st.markTurnTerminalLocked(turnID)
			if st.activeTurnID == turnID {
				st.active = false
			}
			swarmID, memberName := st.swarmID, st.memberName
			d.sessionsMu.Unlock()
			if emitErr {
				if errors.Is(err, context.Canceled) {
					d.emitTurnEvent(d.newAntigravityTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventTrajectoryCancel))
				} else {
					errClass, sig := classifyAntigravityError(err, "send_message_error")
					ev := d.newAntigravityTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventTrajectoryError)
					ev.IsError = true
					ev.ErrorClass = errClass
					ev.Signal = sig
					d.emitTurnEvent(ev)
				}
			}
			st.emitMu.Unlock()
		}
		return err
	}
	return nil
}

func (d *Driver) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, returnOnError bool) (bool, error) {
	c, err := d.liveClient()
	if err != nil {
		return false, err
	}
	convID := strings.TrimSpace(cascadeID)
	timedOut, err := c.WaitForConversationFullyIdle(normalizeCtx(ctx), cascadeID, returnOnError)
	if convID == "" {
		return timedOut, err
	}

	d.sessionsMu.Lock()
	st := d.sessions[convID]
	d.sessionsMu.Unlock()
	if st == nil {
		return timedOut, err
	}

	if err == nil {
		if timedOut {
			// Poll timed out while trajectory is still running; do not emit post_turn.
			return true, nil
		}
		st.emitMu.Lock()
		d.sessionsMu.Lock()
		emitIdle := !d.closed.Load() && st.active && st.markTurnTerminalLocked(st.activeTurnID)
		turnID := st.activeTurnID
		swarmID, memberName := st.swarmID, st.memberName
		if emitIdle {
			st.active = false
		}
		d.sessionsMu.Unlock()
		if emitIdle {
			d.emitTurnEvent(d.newAntigravityTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventTrajectoryIdle))
		}
		st.emitMu.Unlock()
		return false, nil
	}

	// Caller wait deadline expiration does not mean the remote turn failed.
	if errors.Is(err, context.DeadlineExceeded) {
		return timedOut, err
	}

	st.emitMu.Lock()
	d.sessionsMu.Lock()
	emitTerm := !d.closed.Load() && st.active && st.markTurnTerminalLocked(st.activeTurnID)
	turnID := st.activeTurnID
	swarmID, memberName := st.swarmID, st.memberName
	if emitTerm {
		st.active = false
	}
	d.sessionsMu.Unlock()
	if emitTerm {
		if errors.Is(err, context.Canceled) {
			d.emitTurnEvent(d.newAntigravityTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventTrajectoryCancel))
		} else {
			errClass, sig := classifyAntigravityError(err, "wait_idle_error")
			ev := d.newAntigravityTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventTrajectoryError)
			ev.IsError = true
			ev.ErrorClass = errClass
			ev.Signal = sig
			d.emitTurnEvent(ev)
		}
	}
	st.emitMu.Unlock()
	return timedOut, err
}

func (d *Driver) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	c, err := d.liveClient()
	if err != nil {
		return nil, err
	}
	return c.GetAllCascadeTrajectories(normalizeCtx(ctx))
}

func (d *Driver) GetCascadeTrajectory(ctx context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error) {
	c, err := d.liveClient()
	if err != nil {
		return nil, err
	}
	return c.GetCascadeTrajectory(normalizeCtx(ctx), cascadeID)
}

func (d *Driver) HandleAskQuestion(ctx context.Context, cascadeID, trajectoryID string, stepIndex uint32, responses []lsclient.AskQuestionEntry) error {
	c, err := d.liveClient()
	if err != nil {
		return err
	}
	return c.HandleAskQuestion(normalizeCtx(ctx), cascadeID, trajectoryID, stepIndex, responses)
}

func (d *Driver) HandlePermission(ctx context.Context, cascadeID, trajectoryID string, stepIndex uint32, allow bool, scope, denyInstruction string) error {
	c, err := d.liveClient()
	if err != nil {
		return err
	}
	return c.HandlePermission(normalizeCtx(ctx), cascadeID, trajectoryID, stepIndex, allow, scope, denyInstruction)
}

func (d *Driver) CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) error {
	c, err := d.liveClient()
	if err != nil {
		return err
	}
	if err := c.CancelCascadeInvocation(normalizeCtx(ctx), cascadeID, killBackgroundTasks); err != nil {
		return err
	}
	convID := strings.TrimSpace(cascadeID)
	if convID != "" {
		d.sessionsMu.Lock()
		st := d.sessions[convID]
		d.sessionsMu.Unlock()
		if st != nil {
			st.emitMu.Lock()
			d.sessionsMu.Lock()
			emitCancel := !d.closed.Load() && st.active && st.markTurnTerminalLocked(st.activeTurnID)
			turnID := st.activeTurnID
			swarmID, memberName := st.swarmID, st.memberName
			if emitCancel {
				st.active = false
			}
			d.sessionsMu.Unlock()
			if emitCancel {
				d.emitTurnEvent(d.newAntigravityTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventTrajectoryCancel))
			}
			st.emitMu.Unlock()
		}
	}
	return nil
}

// --- Optional lsclient interfaces & helper methods ---

func (d *Driver) GetCascadeTokenUsage(ctx context.Context, cascadeID string) (*lsclient.TokenUsage, error) {
	c, err := d.liveClient()
	if err != nil {
		return nil, err
	}
	return c.GetCascadeTokenUsage(normalizeCtx(ctx), cascadeID)
}

func (d *Driver) GetCascadeSessionState(ctx context.Context, cascadeID string) (*lsclient.SessionState, error) {
	c, err := d.liveClient()
	if err != nil {
		return nil, err
	}
	return c.GetCascadeSessionState(normalizeCtx(ctx), cascadeID)
}

func (d *Driver) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	c, err := d.liveClient()
	if err != nil {
		return nil, err
	}
	return c.GetAllCascadeTrajectoriesFresh(normalizeCtx(ctx))
}

func (d *Driver) InvalidateModelsCache() {
	if c, err := d.liveClient(); err == nil {
		c.InvalidateModelsCache()
	}
}

func (d *Driver) InvalidateTrajectoriesCache() {
	if c, err := d.liveClient(); err == nil {
		c.InvalidateTrajectoriesCache()
	}
}

func (d *Driver) SetOnRateLimit(fn func(path string, status int)) {
	if c, err := d.liveClient(); err == nil {
		c.SetOnRateLimit(fn)
	}
}

func (d *Driver) CachedModelStatus() (count int, connected bool) {
	c, err := d.liveClient()
	if err != nil {
		return 0, false
	}
	return c.CachedModelStatus()
}

func (d *Driver) GetSlashCommand(ctx context.Context, cascadeID, name string) (*lsclient.SlashCommandInfo, error) {
	c, err := d.liveClient()
	if err != nil {
		return nil, err
	}
	return c.GetSlashCommand(normalizeCtx(ctx), cascadeID, name)
}

// --- harness.TranscriptProvider implementation ---

// GetTranscript reads <brainDir>/<conversationID>/.system_generated/logs/transcript.jsonl
// when present, falling back to live GetCascadeTrajectory if the file does not
// exist and a live LS client is connected.
func (d *Driver) GetTranscript(ctx context.Context, conversationID string) (*harness.Transcript, error) {
	if d == nil {
		return nil, ErrOffline
	}
	if d.closed.Load() {
		return nil, ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	convID := strings.TrimSpace(conversationID)
	if convID == "" {
		return nil, errors.New("antigravity: conversation_id is required")
	}
	if convID == "." || convID == ".." || strings.ContainsAny(convID, "/\\\x00") {
		return nil, fmt.Errorf("antigravity: invalid conversation_id %q", conversationID)
	}

	brainDir := d.effectiveBrainDir()
	var fileErr error
	if brainDir != "" {
		src := filepath.Join(brainDir, convID, ".system_generated", "logs", "transcript.jsonl")
		info, err := os.Lstat(src)
		if err == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return nil, fmt.Errorf("antigravity: refusing symlink transcript %q", src)
			}
			if !info.Mode().IsRegular() {
				return nil, fmt.Errorf("antigravity: transcript %q is not a regular file", src)
			}
			f, openErr := os.Open(src)
			if openErr != nil {
				return nil, fmt.Errorf("antigravity: open transcript for %q: %w", convID, openErr)
			}
			defer func() { _ = f.Close() }()

			raw, readErr := io.ReadAll(io.LimitReader(f, maxTranscriptBytes+1))
			if readErr != nil {
				return nil, fmt.Errorf("antigravity: read transcript for %q: %w", convID, readErr)
			}
			if len(raw) > maxTranscriptBytes {
				raw = raw[:maxTranscriptBytes]
				if nl := bytes.LastIndexByte(raw, '\n'); nl >= 0 {
					raw = raw[:nl+1]
				}
			}
			items := harness.ParseTranscriptJSONL(raw)
			if items == nil {
				items = []harness.TranscriptItem{}
			}
			return &harness.Transcript{
				ConversationID: convID,
				Driver:         harness.HostAntigravity,
				Status:         "recorded",
				UpdatedAt:      info.ModTime().UTC().Format(time.RFC3339),
				Items:          items,
			}, nil
		}
		fileErr = fmt.Errorf("antigravity: read transcript for %q: %w", convID, err)
	} else {
		fileErr = fmt.Errorf("antigravity: brain directory unavailable for conversation %q", convID)
	}

	if d.client != nil && (brainDir == "" || errors.Is(fileErr, os.ErrNotExist)) {
		snap, rpcErr := d.client.GetCascadeTrajectory(normalizeCtx(ctx), convID)
		if rpcErr == nil && snap != nil {
			return transcriptFromSnapshot(convID, snap), nil
		}
	}
	return nil, fileErr
}

func transcriptFromSnapshot(convID string, snap *lsclient.TrajectorySnapshot) *harness.Transcript {
	items := make([]harness.TranscriptItem, 0, len(snap.WaitingSteps)+2)
	for _, ws := range snap.WaitingSteps {
		items = append(items, harness.TranscriptItem{
			ID:     "step-" + strconv.FormatUint(uint64(ws.StepIndex), 10),
			Role:   "assistant",
			Kind:   firstNonEmpty(ws.Kind, ws.StepType, "waiting"),
			Status: "waiting",
		})
	}
	if snap.LastReply != "" {
		items = append(items, harness.TranscriptItem{
			ID:   "last-reply",
			Role: "assistant",
			Kind: "planner_response",
			Text: snap.LastReply,
		})
	}
	if snap.LastError != "" {
		items = append(items, harness.TranscriptItem{
			ID:     "last-error",
			Role:   "system",
			Kind:   "error_message",
			Text:   snap.LastError,
			Status: "error",
		})
	}
	return &harness.Transcript{
		ConversationID: convID,
		Driver:         harness.HostAntigravity,
		Status:         snap.Status,
		Items:          items,
	}
}

// ReportQuota implements harness.QuotaReporter by translating Antigravity's
// proactive model catalog quota into a host-neutral QuotaSnapshot.
func (d *Driver) ReportQuota(ctx context.Context) (*harness.QuotaSnapshot, error) {
	models, err := d.GetModels(ctx)
	if err != nil {
		return nil, err
	}
	return harness.QuotaSnapshotFromModels(harness.HostAntigravity, models), nil
}

func (d *Driver) effectiveBrainDir() string {
	if d.brainDir != "" {
		return d.brainDir
	}
	home, _ := os.UserHomeDir()
	return activeconv.ResolveBrainDir(d.pluginDataDir, d.dataDir, home)
}

func envVal(cfg harness.Config, key string) string {
	v, _ := cfg.LookupEnv(key)
	return strings.TrimSpace(v)
}

func firstNonEmpty(vals ...string) string {
	for _, s := range vals {
		if t := strings.TrimSpace(s); t != "" {
			return t
		}
	}
	return ""
}

func normalizeLSBaseURL(addr string) string {
	a := strings.TrimSpace(addr)
	if a == "" {
		return ""
	}
	low := strings.ToLower(a)
	if !strings.HasPrefix(low, "http://") && !strings.HasPrefix(low, "https://") {
		a = "http://" + a
	}
	if u, err := url.Parse(a); err == nil && u.Scheme != "" && u.Host != "" {
		u.User = nil
		u.RawQuery = ""
		u.Fragment = ""
		return strings.TrimRight(u.String(), "/")
	}
	return strings.TrimRight(a, "/")
}

func sanitizeEndpoint(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(normalizeLSBaseURL(trimmed))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host
}
