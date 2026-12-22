package codex

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

// Compile-time assertions guaranteeing full Driver, TranscriptProvider,
// lsclient.API, and optional lsclient interface compatibility.
var (
	_ harness.Driver                     = (*Driver)(nil)
	_ harness.TranscriptProvider         = (*Driver)(nil)
	_ lsclient.API                       = (*Driver)(nil)
	_ lsclient.TokenUsageProvider        = (*Driver)(nil)
	_ lsclient.FreshTrajectoriesProvider = (*Driver)(nil)
	_ lsclient.ModelsCacheInvalidator    = (*Driver)(nil)
	_ lsclient.RateLimitHookSetter       = (*Driver)(nil)
	_ lsclient.ModelStatusProvider       = (*Driver)(nil)
)

func init() {
	harness.Register(harness.HostCodex, Open)
}

// Option customizes a Codex Driver constructed via New.
type Option func(*Driver)

// WithConfig attaches a harness.Config to the Codex Driver (useful in tests or
// custom constructors supplying AgentPromptResolver, AgentsDir, DataDir, etc.).
func WithConfig(cfg harness.Config) Option {
	return func(d *Driver) {
		d.cfg = cfg
	}
}

// WithEndpoint records a sanitized endpoint descriptor for DriverMeta.
func WithEndpoint(endpoint string) Option {
	return func(d *Driver) {
		d.endpoint = strings.TrimSpace(endpoint)
	}
}

// WithTurnObserver attaches a non-blocking harness.TurnEventSink invoked
// off-lock at Codex driver turn lifecycle boundaries.
func WithTurnObserver(fn harness.TurnEventSink) Option {
	return func(d *Driver) {
		d.cfg.TurnObserver = fn
	}
}

// Driver implements harness.Driver and all optional lsclient capability
// interfaces over OpenAI Codex app-server JSON-RPC 2.0.
type Driver struct {
	cfg      harness.Config
	endpoint string
	rpc      *rpcClient
	closed   atomic.Bool

	modelsMu       sync.Mutex
	cachedModels   []lsclient.ModelInfo
	modelsFetched  time.Time
	modelsSeeded   bool
	modelsStale    bool
	modelsTTL      time.Duration
	modelsEpoch    uint64
	modelsFlight   lsclient.FlightGroup[[]lsclient.ModelInfo]
	catalogProcess *SubprocessConfig

	threadsMu      sync.Mutex
	threads        map[string]*threadState
	stateCh        chan struct{}
	inFlightStarts atomic.Int32
	// shutdownMu serializes Driver.Close and handleTransportEOF drains.
	// Lock order is strictly shutdownMu -> st.emitMu -> threadsMu.
	shutdownMu sync.Mutex

	hookMu      sync.RWMutex
	onRateLimit func(path string, status int)
}

// New constructs a Codex Driver wrapping transport. Passing a nil Transport
// constructs a safe degraded offline driver whose RPC methods return ErrOffline.
// Note: New does NOT run the JSON-RPC initialize handshake automatically; use
// Open (or call Initialize(ctx) on the returned driver) for live transports.
func New(transport Transport, opts ...Option) *Driver {
	d := &Driver{
		modelsTTL: defaultModelsCacheTTL,
		threads:   make(map[string]*threadState),
		stateCh:   make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	if transport != nil {
		d.rpc = newRPCClient(transport, d.handleNotification, d.handleServerRequest, d.handleTransportEOF)
		d.endpoint = firstNonEmpty(d.endpoint, "stdio://codex-app-server")
	}
	return d
}

// Open constructs a Codex Driver from cfg, resolving an injected Transport from
// cfg.Options["transport"|"transport_factory"] or spawning `codex app-server`
// via StartSubprocessTransport, and completes the initialize->initialized handshake.
func Open(ctx context.Context, cfg harness.Config) (harness.Driver, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var tr Transport
	if cfg.Options != nil {
		if injected, ok := cfg.Options["transport"].(Transport); ok && injected != nil {
			tr = injected
		} else if fn, ok := cfg.Options["transport_factory"].(func(context.Context, harness.Config) (Transport, error)); ok && fn != nil {
			var err error
			tr, err = fn(ctx, cfg)
			if err != nil {
				return nil, err
			}
		}
	}

	endpoint := strings.TrimSpace(cfg.Endpoint)
	var process *SubprocessConfig
	if tr == nil {
		subCfg := buildSubprocessConfig(cfg)
		process = &subCfg
		var err error
		tr, err = StartSubprocessTransport(ctx, *process)
		if err != nil {
			return nil, err
		}
		endpoint = firstNonEmpty(endpoint, "stdio://"+filepath.Base(process.Binary))
	}

	drv := New(tr, WithConfig(cfg), WithEndpoint(endpoint))
	drv.catalogProcess = process
	if err := drv.Initialize(ctx); err != nil {
		_ = drv.Close()
		return nil, err
	}
	return drv, nil
}

// Initialize runs the JSON-RPC 2.0 `initialize` -> `initialized` handshake.
func (d *Driver) Initialize(ctx context.Context) error {
	rpc, err := d.liveRPC()
	if err != nil {
		return err
	}
	return rpc.Initialize(normalizeCtx(ctx))
}

// DriverMeta returns runtime metadata and supported capabilities for the Codex driver.
func (d *Driver) DriverMeta() harness.Meta {
	meta := harness.Meta{
		Name:        harness.HostCodex,
		DisplayName: "OpenAI Codex (app-server)",
		Connected:   false,
		Capabilities: harness.Capabilities{
			SupportsAuxPane:           false,
			SupportsProactiveQuota:    false,
			SupportsStreamableHTTPMCP: true,
			SupportsThreadFork:        true,
			SupportsTranscriptRead:    true,
			CrossFamilyNative:         false,
			ModelProfile:              harness.HostCodex,
		},
	}
	if d == nil {
		return meta
	}
	meta.Endpoint = d.endpoint
	if !d.closed.Load() && d.rpc != nil {
		meta.Connected = true
	}
	return meta
}

// Close closes the underlying transport idempotently and unblocks any waiters.
func (d *Driver) Close() error {
	if d == nil {
		return nil
	}
	var err error
	if d.closed.CompareAndSwap(false, true) {
		if d.rpc != nil {
			err = d.rpc.Close()
			<-d.rpc.doneCh
		}
		d.drainRunningThreadsOnShutdown(true)
	}
	return err
}

// SetOnRateLimit registers a callback invoked on Codex 429 rate-limit responses.
func (d *Driver) SetOnRateLimit(fn func(path string, status int)) {
	if d == nil {
		return
	}
	d.hookMu.Lock()
	d.onRateLimit = fn
	d.hookMu.Unlock()
	if d.rpc != nil {
		d.rpc.SetOnRateLimit(fn)
	}
}

func (d *Driver) handleRPCError(method string, err error) bool {
	if !lsclient.IsRateLimitErr(err) {
		return false
	}
	d.hookMu.RLock()
	fn := d.onRateLimit
	d.hookMu.RUnlock()
	if fn != nil {
		fn(method, 429)
	}
	d.InvalidateModelsCache()
	return true
}

func (d *Driver) handleTransportEOF(_ error) {
	d.drainRunningThreadsOnShutdown(false)
}

func (d *Driver) drainRunningThreadsOnShutdown(isClose bool) {
	if d == nil {
		return
	}
	d.shutdownMu.Lock()
	defer d.shutdownMu.Unlock()

	if !isClose && d.closed.Load() {
		return
	}

	d.threadsMu.Lock()
	targets := make([]*threadState, 0, len(d.threads))
	for _, st := range d.threads {
		targets = append(targets, st)
	}
	if len(targets) == 0 {
		d.notifyStateChangedLocked()
	}
	d.threadsMu.Unlock()

	for _, st := range targets {
		st.emitMu.Lock()
		var emitEv *harness.DriverTurnEvent
		d.threadsMu.Lock()
		if isClose || !d.closed.Load() {
			attempt := st.activeAttempt
			hadActive := st.running || len(st.pendingReqs) > 0 || (attempt != nil && !attempt.tracker.SawTerminal())
			effTurnID := st.activeTurnID
			if effTurnID == "" && attempt != nil {
				effTurnID = firstNonEmpty(attempt.turnID, attempt.startTurnID)
			}
			shouldEmit := false
			if hadActive {
				if attempt != nil {
					if isClose || d.closed.Load() {
						attempt.canceled = true
					} else {
						attempt.eof = true
					}
					if attempt.tracker.MarkTerminal() {
						shouldEmit = st.markTurnTerminalLocked(effTurnID, true)
					}
				} else {
					shouldEmit = st.markTurnTerminalLocked(effTurnID, true)
				}
			}
			if effTurnID != "" && (hadActive || shouldEmit) {
				st.completedTurns[effTurnID] = true
				st.terminalTurns[effTurnID] = true
			}
			if shouldEmit {
				if isClose || d.closed.Load() {
					ev := d.newCodexTurnEvent(st.id, st.swarmID, st.memberName, effTurnID, harness.TurnEventCanceled)
					emitEv = &ev
				} else {
					ev := d.newCodexTurnEvent(st.id, st.swarmID, st.memberName, effTurnID, harness.TurnEventEOF)
					ev.UnexpectedEOF = true
					ev.ErrorClass = "transport_eof"
					emitEv = &ev
				}
			}
		}
		d.threadsMu.Unlock()

		if emitEv != nil {
			d.emitTurnEvent(*emitEv)
		}

		d.threadsMu.Lock()
		if isClose || !d.closed.Load() {
			st.running = false
			st.activeTurnID = ""
			st.activeAttempt = nil
			st.status = "CASCADE_RUN_STATUS_IDLE"
			if len(st.pendingReqs) > 0 {
				st.pendingReqs = make(map[uint32]*pendingServerReq)
			}
			if isClose || d.closed.Load() {
				st.turnCanceled = true
			}
			d.notifyStateChangedLocked()
		}
		d.threadsMu.Unlock()
		st.emitMu.Unlock()
	}
}

func (d *Driver) liveRPC() (*rpcClient, error) {
	if d == nil {
		return nil, ErrOffline
	}
	if d.closed.Load() {
		return nil, ErrClosed
	}
	if d.rpc == nil {
		return nil, ErrOffline
	}
	return d.rpc, nil
}

// resolveAgentInstructions resolves developerInstructions for agentName from
// Config.AgentPromptResolver, Config.AgentsDir (<agent>.toml), or
// Config.PluginRoot (codex/agents/<agent>.toml or agents/<agent>/config.yaml).
func (d *Driver) resolveAgentInstructions(agentName string) string {
	name := strings.TrimSpace(agentName)
	if name == "" || name == "default" {
		return ""
	}
	if d.cfg.AgentPromptResolver != nil {
		if s := strings.TrimSpace(d.cfg.AgentPromptResolver(name)); s != "" {
			return s
		}
	}
	if name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") {
		return ""
	}
	var tomlCandidates []string
	if ad := strings.TrimSpace(d.cfg.AgentsDir); ad != "" {
		tomlCandidates = append(tomlCandidates, filepath.Join(ad, name+".toml"))
	}
	if pr := strings.TrimSpace(d.cfg.PluginRoot); pr != "" {
		tomlCandidates = append(tomlCandidates,
			filepath.Join(pr, "codex", "agents", name+".toml"),
			filepath.Join(pr, "agents", name+".toml"),
		)
	}
	for _, p := range tomlCandidates {
		if inst := readTOMLDeveloperInstructions(p); inst != "" {
			return inst
		}
	}
	if pr := strings.TrimSpace(d.cfg.PluginRoot); pr != "" {
		if inst := readYAMLSystemPrompt(filepath.Join(pr, "agents", name, "config.yaml")); inst != "" {
			return inst
		}
	}
	return ""
}

func readTOMLDeveloperInstructions(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	text := strings.ReplaceAll(string(raw), "\r\n", "\n")
	lines := strings.Split(text, "\n")
	offset := 0
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "#") {
			if rest, ok := strings.CutPrefix(trimmed, "developer_instructions"); ok {
				if eqRest := strings.TrimLeft(rest, " \t"); strings.HasPrefix(eqRest, "=") {
					lineStart := offset + strings.Index(line, "developer_instructions")
					afterEq := strings.TrimLeft(text[lineStart+len("developer_instructions"):], " \t")
					afterEq = strings.TrimLeft(afterEq[1:], " \t")
					switch {
					case strings.HasPrefix(afterEq, `"""`):
						body := strings.TrimPrefix(afterEq[3:], "\n")
						if end := strings.Index(body, `"""`); end >= 0 {
							return strings.TrimSpace(body[:end])
						}
					case strings.HasPrefix(afterEq, `'''`):
						body := strings.TrimPrefix(afterEq[3:], "\n")
						if end := strings.Index(body, `'''`); end >= 0 {
							return strings.TrimSpace(body[:end])
						}
					case strings.HasPrefix(afterEq, `"`):
						if end := strings.IndexByte(afterEq[1:], '"'); end >= 0 {
							return strings.TrimSpace(afterEq[1 : 1+end])
						}
					}
					break
				}
			}
		}
		offset += len(line) + 1
	}
	return ""
}

func readYAMLSystemPrompt(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	lines := strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n")
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "systemPrompt:") {
			continue
		}
		after := strings.TrimSpace(strings.TrimPrefix(trimmed, "systemPrompt:"))
		if after != "" && after != "|" && after != "|-" && after != ">" {
			return strings.Trim(after, `"'`)
		}
		var out []string
		indent := -1
		for j := i + 1; j < len(lines); j++ {
			l := lines[j]
			if strings.TrimSpace(l) == "" {
				if indent >= 0 {
					out = append(out, "")
				}
				continue
			}
			curIndent := len(l) - len(strings.TrimLeft(l, " "))
			if indent < 0 {
				if curIndent == 0 {
					break
				}
				indent = curIndent
			} else if curIndent < indent {
				break
			}
			out = append(out, l[indent:])
		}
		return strings.TrimSpace(strings.Join(out, "\n"))
	}
	return ""
}

type codexAPIModeEnvSpec struct {
	envKey     string
	optionKeys []string
	allowBool  bool
}

var codexAPIModeEnvSpecs = []codexAPIModeEnvSpec{
	{envKey: "OPENAI_BASE_URL", optionKeys: []string{"OPENAI_BASE_URL", "openai_base_url"}},
	{envKey: "OPENAI_API_KEY", optionKeys: []string{"OPENAI_API_KEY", "openai_api_key"}},
	{
		envKey:     "NECTERE_OPENAI_ZDR_ATTESTED",
		optionKeys: []string{"NECTERE_OPENAI_ZDR_ATTESTED", "nectere_openai_zdr_attested", "openai_zdr_attested"},
		allowBool:  true,
	},
}

// buildSubprocessConfig builds the SubprocessConfig for spawning `codex app-server`,
// forwarding Codex API-mode env vars while stripping host/sidecar secrets.
func buildSubprocessConfig(cfg harness.Config) SubprocessConfig {
	bin := firstNonEmpty(cfg.CodexBin, envVal(cfg, "NECTERE_CODEX_BIN"), "codex")
	extraEnv := make(map[string]string, len(cfg.ExtraEnv)+len(codexAPIModeEnvSpecs)+1)
	for k, v := range cfg.ExtraEnv {
		if isBlockedSubprocessEnvKey(k) {
			continue
		}
		extraEnv[k] = v
	}
	if cfg.MCPURL != "" && extraEnv["NECTERE_MCP_URL"] == "" {
		extraEnv["NECTERE_MCP_URL"] = cfg.MCPURL
	}
	for _, spec := range codexAPIModeEnvSpecs {
		if val, found := takeEnvKeyFold(extraEnv, spec.envKey); found {
			extraEnv[spec.envKey] = val
			continue
		}
		if val := resolveOptionEnvVal(cfg.Options, spec.optionKeys, spec.allowBool); val != "" {
			extraEnv[spec.envKey] = val
			continue
		}
		if val := envVal(cfg, spec.envKey); val != "" {
			extraEnv[spec.envKey] = val
		}
	}
	return SubprocessConfig{
		Binary:   bin,
		Args:     slices.Clone(cfg.CodexArgs),
		WorkDir:  cfg.WorkspaceDir,
		ExtraEnv: extraEnv,
	}
}

func isBlockedSubprocessEnvKey(key string) bool {
	k := strings.TrimSpace(key)
	if k == "" || strings.ContainsAny(k, "=\x00") {
		return true
	}
	return len(activeconv.SanitizedSubprocessEnv([]string{k + "=1"}, nil)) == 0
}

func takeEnvKeyFold(env map[string]string, canonical string) (string, bool) {
	if v, ok := env[canonical]; ok {
		return v, true
	}
	var found bool
	var val string
	for k, v := range env {
		if strings.EqualFold(strings.TrimSpace(k), canonical) {
			delete(env, k)
			if !found || strings.TrimSpace(v) != "" {
				val = v
				found = true
			}
		}
	}
	return val, found
}

func resolveOptionEnvVal(opts map[string]any, keys []string, allowBool bool) string {
	if len(opts) == 0 {
		return ""
	}
	for _, k := range keys {
		raw, ok := opts[k]
		if !ok || raw == nil {
			continue
		}
		switch v := raw.(type) {
		case string:
			if t := strings.TrimSpace(v); t != "" {
				return t
			}
		case bool:
			if allowBool {
				if v {
					return "1"
				}
				return "0"
			}
		}
	}
	return ""
}

func normalizeCtx(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func envVal(cfg harness.Config, key string) string {
	v, _ := cfg.LookupEnv(key)
	return strings.TrimSpace(v)
}

func (d *Driver) emitTurnEvent(ev harness.DriverTurnEvent) {
	if d == nil || d.cfg.TurnObserver == nil {
		return
	}
	if ev.Host == "" {
		ev.Host = harness.HostCodex
	}
	harness.EmitTurnEvent(d.cfg.TurnObserver, ev)
}

func (d *Driver) newCodexTurnEvent(convID, swarmID, memberName, turnID, kind string) harness.DriverTurnEvent {
	return harness.DriverTurnEvent{
		Host:           harness.HostCodex,
		ConversationID: convID,
		SwarmID:        swarmID,
		MemberName:     memberName,
		TurnID:         turnID,
		Kind:           kind,
	}
}

// classifyCodexError maps raw JSON-RPC/item error text into a bounded,
// privacy-safe error class and optional signal token without copying raw
// prompts, file paths, command output, or tokens into DriverTurnEvent.
func classifyCodexError(rawMsg string, isRateLimit bool, defaultClass string) (errClass, signal string) {
	low := strings.ToLower(strings.TrimSpace(rawMsg))
	if isRateLimit ||
		strings.Contains(low, "429") ||
		strings.Contains(low, "rate limit") ||
		strings.Contains(low, "rate_limit") ||
		strings.Contains(low, "too many requests") ||
		strings.Contains(low, "quota") ||
		strings.Contains(low, "overloaded") ||
		strings.Contains(low, "resource_exhausted") {
		return "rate_limit", "quota_exhausted"
	}
	switch {
	case strings.Contains(low, "out of memory") || strings.Contains(low, "oom") || strings.Contains(low, "signal 9") || strings.Contains(low, "sigkill"):
		return "oom", "oom"
	case strings.Contains(low, "permission denied") || strings.Contains(low, "approval") || strings.Contains(low, "declined") || strings.Contains(low, "denied"):
		return "permission_denied", "permission_denied"
	case strings.Contains(low, "workspace conflict") || strings.Contains(low, "lease conflict"):
		return "workspace_conflict", "workspace_conflict"
	case strings.Contains(low, "outcome unknown") || strings.Contains(low, "unknown outcome"):
		return "unknown_result", "unknown_result"
	case strings.Contains(low, "context canceled") || strings.Contains(low, "cancelled") || strings.Contains(low, "canceled") || strings.Contains(low, "interrupted"):
		return "context_canceled", ""
	case strings.Contains(low, "deadline exceeded") || strings.Contains(low, "timed out") || strings.Contains(low, "timeout"):
		return "timeout", ""
	default:
		if defaultClass == "" {
			defaultClass = "codex_error"
		}
		return defaultClass, ""
	}
}

func firstNonEmpty(vals ...string) string {
	for _, s := range vals {
		if t := strings.TrimSpace(s); t != "" {
			return t
		}
	}
	return ""
}
