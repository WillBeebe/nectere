// Package cursor implements the Cursor CLI / ACP host Driver for
// internal/harness, self-registering "cursor" at package init time.
package cursor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"gopkg.in/yaml.v3"
)

const (
	defaultShutdownGrace = 2 * time.Second
	maxTranscriptBytes   = 128 << 20 // 128 MiB ceiling matching swarm transcript archival
)

var (
	// ErrOffline indicates a Cursor driver has no active transport/connection.
	ErrOffline = fmt.Errorf("cursor: %w", harness.ErrOffline)
	// ErrClosed indicates an operation was attempted after Driver.Close.
	ErrClosed = fmt.Errorf("cursor: %w", harness.ErrClosed)
)

// Compile-time assertions guaranteeing full Driver, TranscriptProvider,
// TailTranscriptProvider, lsclient.API, and optional lsclient interface compatibility.
var (
	_ harness.Driver                     = (*Driver)(nil)
	_ harness.TranscriptProvider         = (*Driver)(nil)
	_ harness.TailTranscriptProvider     = (*Driver)(nil)
	_ lsclient.API                       = (*Driver)(nil)
	_ lsclient.TokenUsageProvider        = (*Driver)(nil)
	_ lsclient.FreshTrajectoriesProvider = (*Driver)(nil)
	_ lsclient.ModelsCacheInvalidator    = (*Driver)(nil)
	_ lsclient.RateLimitHookSetter       = (*Driver)(nil)
	_ lsclient.ModelStatusProvider       = (*Driver)(nil)
)

func init() {
	harness.Register(harness.HostCursor, Open)
}

// Option customizes a Cursor Driver constructed via New.
type Option func(*Driver)

// WithConfig attaches a harness.Config to the Cursor Driver.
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
// off-lock at Cursor driver turn lifecycle boundaries.
func WithTurnObserver(fn harness.TurnEventSink) Option {
	return func(d *Driver) {
		d.cfg.TurnObserver = fn
	}
}

// Driver implements harness.Driver, harness.TranscriptProvider,
// harness.TailTranscriptProvider, lsclient.API, and all optional lsclient
// capability interfaces over Cursor headless CLI (`agent -p`) or opt-in ACP.
type Driver struct {
	cfg      harness.Config
	endpoint string
	tr       Transport
	closed   atomic.Bool
	closedCh chan struct{}
	wg       sync.WaitGroup

	modelsMu      sync.Mutex
	cachedModels  []lsclient.ModelInfo
	modelsFetched time.Time
	modelsSeeded  bool
	modelsStale   bool
	modelsTTL     time.Duration
	modelsEpoch   uint64
	modelsFlight  lsclient.FlightGroup[[]lsclient.ModelInfo]

	mu       sync.Mutex
	sessions map[string]*sessionState
	stateCh  chan struct{}

	hookMu      sync.RWMutex
	onRateLimit func(path string, status int)
}

// New constructs a Cursor Driver wrapping transport. Passing a nil Transport
// constructs a safe degraded offline driver whose operational methods return ErrOffline.
func New(transport Transport, opts ...Option) *Driver {
	d := &Driver{
		tr:        transport,
		modelsTTL: defaultModelsCacheTTL,
		sessions:  make(map[string]*sessionState),
		stateCh:   make(chan struct{}),
		closedCh:  make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	if transport != nil {
		if d.endpoint == "" {
			if _, isACP := transport.(*ACPTransport); isACP {
				d.endpoint = "stdio://cursor-acp"
			} else {
				d.endpoint = "cli://cursor-agent"
			}
		}
		if acpTr, ok := transport.(*ACPTransport); ok {
			acpTr.setHooks(d.handleACPServerRequest, d.handleTransportEOF)
		}
	}
	return d
}

// Open constructs a Cursor Driver from cfg, resolving an injected Transport from
// cfg.Options["transport"|"transport_factory"] or creating a CLITransport (default)
// or opt-in ACPTransport (`NECTERE_CURSOR_TRANSPORT=acp`).
func Open(ctx context.Context, cfg harness.Config) (harness.Driver, error) {
	ctx = normalizeCtx(ctx)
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
	if tr == nil {
		bin, err := resolveCursorBinary(cfg)
		if err != nil {
			return nil, err
		}
		extraEnv := cfg.CloneEnvMap()
		if extraEnv == nil {
			extraEnv = make(map[string]string)
		}
		if cfg.MCPURL != "" && extraEnv["NECTERE_MCP_URL"] == "" {
			extraEnv["NECTERE_MCP_URL"] = cfg.MCPURL
		}

		mode := strings.ToLower(firstNonEmpty(optionStr(cfg.Options, "cursor_transport"), envVal(cfg, "NECTERE_CURSOR_TRANSPORT"), "cli"))
		switch mode {
		case "cli":
			tr = NewCLITransport(CLIConfig{
				Binary:   bin,
				Args:     slices.Clone(cfg.CursorArgs),
				WorkDir:  cfg.WorkspaceDir,
				ExtraEnv: extraEnv,
			})
			endpoint = firstNonEmpty(endpoint, "cli://"+filepath.Base(bin))
		case "acp":
			acpTr, err := StartACPTransport(ctx, ACPConfig{
				Binary:   bin,
				Args:     slices.Clone(cfg.CursorArgs),
				WorkDir:  cfg.WorkspaceDir,
				ExtraEnv: extraEnv,
			})
			if err != nil {
				return nil, err
			}
			tr = acpTr
			endpoint = firstNonEmpty(endpoint, "stdio://"+filepath.Base(bin)+"-acp")
		default:
			return nil, fmt.Errorf("cursor: unsupported transport %q (want cli|acp)", mode)
		}
	}

	drv := New(tr, WithConfig(cfg), WithEndpoint(endpoint))
	if err := tr.Initialize(ctx); err != nil {
		_ = drv.Close()
		return nil, err
	}
	return drv, nil
}

// DriverMeta returns runtime metadata and supported capabilities for the Cursor driver.
func (d *Driver) DriverMeta() harness.Meta {
	meta := harness.Meta{
		Name:        harness.HostCursor,
		DisplayName: "Cursor Agent",
		Connected:   false,
		Capabilities: harness.Capabilities{
			SupportsAuxPane:           false,
			SupportsProactiveQuota:    false,
			SupportsStreamableHTTPMCP: true,
			SupportsThreadFork:        true,
			SupportsTranscriptRead:    true,
			CrossFamilyNative:         true,
			ModelProfile:              harness.HostCursor,
		},
	}
	if d == nil {
		return meta
	}
	meta.Endpoint = d.endpoint
	if !d.closed.Load() && d.tr != nil {
		meta.Connected = true
	}
	return meta
}

// Close stops active turns, closes the underlying transport idempotently,
// removes per-worker staged config directories, and wakes any idle waiters.
func (d *Driver) Close() error {
	if d == nil {
		return nil
	}
	var retErr error
	if d.closed.CompareAndSwap(false, true) {
		close(d.closedCh)

		d.mu.Lock()
		cancels := make([]context.CancelFunc, 0, len(d.sessions))
		streams := make([]TurnStream, 0, len(d.sessions))
		workerDirs := make([]string, 0, len(d.sessions))
		for _, st := range d.sessions {
			st.running = false
			st.turnCanceled = true
			st.status = "CASCADE_RUN_STATUS_IDLE"
			st.pendingPerms = make(map[uint32]*pendingPermission)
			if st.activeCancel != nil {
				cancels = append(cancels, st.activeCancel)
				st.activeCancel = nil
			}
			if st.activeStream != nil {
				streams = append(streams, st.activeStream)
				st.activeStream = nil
			}
			st.activeTracker = nil
			if st.workerConfigDir != "" {
				workerDirs = append(workerDirs, st.workerConfigDir)
				st.workerConfigDir = ""
			}
		}
		d.notifyStateChangedLocked()
		d.mu.Unlock()

		for _, c := range cancels {
			c()
		}
		for _, s := range streams {
			_ = s.Close()
		}
		if d.tr != nil {
			retErr = d.tr.Close()
		}
		d.wg.Wait()
		for _, dir := range workerDirs {
			cleanupWorkerConfigDir(dir)
		}
	}
	return retErr
}

// SetOnRateLimit registers a callback invoked on Cursor 429 rate-limit responses.
func (d *Driver) SetOnRateLimit(fn func(path string, status int)) {
	if d == nil {
		return
	}
	d.hookMu.Lock()
	d.onRateLimit = fn
	d.hookMu.Unlock()
}

func (d *Driver) handleRateLimit(method string, err error) bool {
	if err == nil {
		return false
	}
	if !lsclient.IsRateLimitErr(err) && !isRateLimitText(err.Error()) {
		return false
	}
	d.hookMu.RLock()
	fn := d.onRateLimit
	d.hookMu.RUnlock()
	if fn != nil {
		fn(method, http.StatusTooManyRequests)
	}
	d.InvalidateModelsCache()
	return true
}

func (d *Driver) handleTransportEOF(_ error) {
	var toEmit []harness.DriverTurnEvent
	d.mu.Lock()
	if d.closed.Load() {
		d.mu.Unlock()
		return
	}
	for _, st := range d.sessions {
		// If a turn is in-flight (StartTurn or live pumpTurnStream), the turn
		// owner unblocks on EOF/ErrClosed and emits the terminal boundary in
		// strict serial order before clearing running/turnBusy.
		if st.activeStream != nil || st.turnBusy {
			continue
		}
		if st.running || len(st.pendingPerms) > 0 {
			st.running = false
			if st.status == "CASCADE_RUN_STATUS_RUNNING" {
				st.status = "CASCADE_RUN_STATUS_IDLE"
			}
			st.pendingPerms = make(map[uint32]*pendingPermission)
			if st.activeTracker != nil {
				base := d.newCursorTurnEvent(st.id, st.swarmID, st.memberName, st.activeTurnID, "")
				if d.closed.Load() {
					if ev, ok := st.activeTracker.EOFEvent(base, false, true); ok {
						toEmit = append(toEmit, ev)
					}
				} else if ev, ok := st.activeTracker.EOFEvent(base, true, false); ok {
					ev.ErrorClass = "transport_eof"
					toEmit = append(toEmit, ev)
				}
				st.activeTracker = nil
			}
		}
	}
	d.notifyStateChangedLocked()
	d.mu.Unlock()
	for _, ev := range toEmit {
		d.emitTurnEvent(ev)
	}
}

func (d *Driver) liveTransport() (Transport, error) {
	if d == nil {
		return nil, ErrOffline
	}
	if d.closed.Load() {
		return nil, ErrClosed
	}
	if d.tr == nil {
		return nil, ErrOffline
	}
	return d.tr, nil
}

func resolveCursorBinary(cfg harness.Config) (string, error) {
	explicit := firstNonEmpty(cfg.CursorBin, envVal(cfg, "NECTERE_CURSOR_BIN"))
	if explicit != "" {
		resolved, err := exec.LookPath(explicit)
		if err != nil {
			return "", fmt.Errorf("cursor: binary %q not executable: %w", explicit, err)
		}
		return resolved, nil
	}
	for _, name := range []string{"agent", "cursor-agent"} {
		if resolved, err := exec.LookPath(name); err == nil {
			return resolved, nil
		}
	}
	var candidates []string
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates = append(candidates,
			filepath.Join(home, ".local", "bin", "agent"),
			filepath.Join(home, ".local", "bin", "cursor-agent"),
			filepath.Join(home, ".cursor", "bin", "agent"),
		)
	}
	candidates = append(candidates,
		"/usr/local/bin/agent",
		"/usr/local/bin/cursor-agent",
		"/opt/homebrew/bin/agent",
		"/opt/homebrew/bin/cursor-agent",
	)
	for _, cand := range candidates {
		if isExecutableFile(cand) {
			return cand, nil
		}
	}
	return "", errors.New("cursor: unable to locate agent or cursor-agent executable")
}

func isExecutableFile(p string) bool {
	info, err := os.Stat(p)
	if err != nil || info.IsDir() {
		return false
	}
	return info.Mode()&0o111 != 0
}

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

	var mdCandidates []string
	if ad := strings.TrimSpace(d.cfg.AgentsDir); ad != "" {
		mdCandidates = append(mdCandidates,
			filepath.Join(ad, name+".md"),
			filepath.Join(ad, name, "agent.md"),
		)
	}
	if pr := strings.TrimSpace(d.cfg.PluginRoot); pr != "" {
		mdCandidates = append(mdCandidates,
			filepath.Join(pr, "cursor", "agents", name+".md"),
			filepath.Join(pr, "agents", name+".md"),
			filepath.Join(pr, "agents", name, "agent.md"),
			filepath.Join(pr, "agents_portable", name, "agent.md"),
		)
	}
	for _, p := range mdCandidates {
		if body := readMarkdownBody(p); body != "" {
			return body
		}
	}

	if pr := strings.TrimSpace(d.cfg.PluginRoot); pr != "" {
		if inst := readYAMLAgentPrompt(filepath.Join(pr, "agents", name, "config.yaml")); inst != "" {
			return inst
		}
	}
	if ad := strings.TrimSpace(d.cfg.AgentsDir); ad != "" {
		if inst := readYAMLAgentPrompt(filepath.Join(ad, name, "config.yaml")); inst != "" {
			return inst
		}
	}
	return ""
}

func (d *Driver) isAgentReadOnly(agentName string, tags []string) bool {
	if isStrictPolicy(d.cfg.ApprovalPolicy) {
		return true
	}
	for _, tag := range tags {
		low := strings.ToLower(strings.TrimSpace(tag))
		if low == "read_only" || low == "readonly" || low == "role:verifier" {
			return true
		}
	}

	name := strings.TrimSpace(agentName)
	if name == "" || name == "default" || name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") {
		return false
	}

	var mdCandidates []string
	if ad := strings.TrimSpace(d.cfg.AgentsDir); ad != "" {
		mdCandidates = append(mdCandidates,
			filepath.Join(ad, name+".md"),
			filepath.Join(ad, name, "agent.md"),
		)
	}
	if pr := strings.TrimSpace(d.cfg.PluginRoot); pr != "" {
		mdCandidates = append(mdCandidates,
			filepath.Join(pr, "cursor", "agents", name+".md"),
			filepath.Join(pr, "agents", name+".md"),
			filepath.Join(pr, "agents", name, "agent.md"),
			filepath.Join(pr, "agents_portable", name, "agent.md"),
		)
	}
	for _, p := range mdCandidates {
		if ro, ok := readMarkdownReadOnlyFlag(p); ok {
			return ro
		}
	}

	var dirCandidates []string
	if ad := strings.TrimSpace(d.cfg.AgentsDir); ad != "" {
		dirCandidates = append(dirCandidates, filepath.Join(ad, name))
	}
	if pr := strings.TrimSpace(d.cfg.PluginRoot); pr != "" {
		dirCandidates = append(dirCandidates, filepath.Join(pr, "agents", name))
	}
	for _, dir := range dirCandidates {
		if ro, ok := readAgentDirReadOnly(dir); ok {
			return ro
		}
	}

	low := strings.ToLower(name)
	for _, kw := range []string{"verifier", "witness", "auditor", "mediator", "councilor", "guardian", "scout", "readonly", "read-only"} {
		if strings.Contains(low, kw) {
			return true
		}
	}
	return false
}

func isStrictPolicy(policy string) bool {
	res, err := CursorStrictPolicy(CursorStrictPolicyInput{Policy: faritext.Keyword(policy)})
	return err == nil && res.Strict
}

func splitMarkdownFrontmatter(raw []byte) (fm string, body string, hasFM bool) {
	norm := strings.ReplaceAll(strings.TrimPrefix(string(raw), "\xef\xbb\xbf"), "\r\n", "\n")
	if !strings.HasPrefix(norm, "---\n") {
		return "", strings.TrimSpace(norm), false
	}
	rest := norm[len("---\n"):]
	endIdx := strings.Index(rest, "\n---\n")
	if endIdx < 0 {
		if !strings.HasSuffix(rest, "\n---") {
			return "", strings.TrimSpace(norm), false
		}
		endIdx = len(rest) - len("\n---")
		return rest[:endIdx], "", true
	}
	return rest[:endIdx], strings.TrimSpace(rest[endIdx+len("\n---\n"):]), true
}

func readMarkdownBody(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	_, body, _ := splitMarkdownFrontmatter(raw)
	return body
}

func readMarkdownReadOnlyFlag(path string) (bool, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return false, false
	}
	fm, _, hasFM := splitMarkdownFrontmatter(raw)
	if !hasFM {
		return false, false
	}
	var meta struct {
		ReadOnly *bool    `yaml:"readonly"`
		ReadSym  *bool    `yaml:"read_only"`
		Tools    []string `yaml:"tools"`
	}
	if yaml.Unmarshal([]byte(fm), &meta) != nil {
		return false, false
	}
	if meta.ReadOnly != nil {
		return *meta.ReadOnly, true
	}
	if meta.ReadSym != nil {
		return *meta.ReadSym, true
	}
	if len(meta.Tools) > 0 {
		return !hasMutatingTool(meta.Tools), true
	}
	return false, false
}

func readAgentDirReadOnly(dir string) (bool, bool) {
	if rawJSON, err := os.ReadFile(filepath.Join(dir, "agent.json")); err == nil {
		var aj struct {
			DefaultPermissionPolicy string   `json:"default_permission_policy"`
			CapabilityTags          []string `json:"capability_tags"`
		}
		if json.Unmarshal(rawJSON, &aj) == nil {
			if strings.EqualFold(strings.TrimSpace(aj.DefaultPermissionPolicy), "strict") {
				return true, true
			}
			for _, tag := range aj.CapabilityTags {
				if strings.EqualFold(strings.TrimSpace(tag), "read_only") {
					return true, true
				}
			}
		}
	}
	if rawYAML, err := os.ReadFile(filepath.Join(dir, "config.yaml")); err == nil {
		var cy struct {
			AgentConfig struct {
				MixinConfig struct {
					Tools []struct {
						Name string `yaml:"name"`
					} `yaml:"tools"`
				} `yaml:"mixin_config"`
			} `yaml:"agent_config"`
		}
		if yaml.Unmarshal(rawYAML, &cy) == nil && len(cy.AgentConfig.MixinConfig.Tools) > 0 {
			tools := make([]string, 0, len(cy.AgentConfig.MixinConfig.Tools))
			for _, t := range cy.AgentConfig.MixinConfig.Tools {
				if tn := strings.TrimSpace(t.Name); tn != "" {
					tools = append(tools, tn)
				}
			}
			if len(tools) > 0 {
				return !hasMutatingTool(tools), true
			}
		}
	}
	return false, false
}

func hasMutatingTool(tools []string) bool {
	return slices.ContainsFunc(tools, func(t string) bool {
		switch strings.ToLower(strings.TrimSpace(t)) {
		case "write_file", "edit_file", "run_command", "write_to_file", "replace_file_content", "multi_replace_file_content":
			return true
		default:
			return false
		}
	})
}

func readYAMLAgentPrompt(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	var cfg struct {
		SystemPrompt string `yaml:"systemPrompt"`
		AgentConfig  struct {
			MixinConfig struct {
				PromptSections []struct {
					Custom *struct {
						Title   string `yaml:"title"`
						Content string `yaml:"content"`
					} `yaml:"custom"`
				} `yaml:"prompt_sections"`
			} `yaml:"mixin_config"`
		} `yaml:"agent_config"`
	}
	if yaml.Unmarshal(raw, &cfg) != nil {
		return ""
	}
	if sp := strings.TrimSpace(cfg.SystemPrompt); sp != "" {
		return sp
	}
	var parts []string
	for _, ps := range cfg.AgentConfig.MixinConfig.PromptSections {
		if ps.Custom == nil || strings.TrimSpace(ps.Custom.Content) == "" {
			continue
		}
		body := strings.TrimSpace(ps.Custom.Content)
		if t := strings.TrimSpace(ps.Custom.Title); t != "" {
			parts = append(parts, "## "+t+"\n\n"+body)
		} else {
			parts = append(parts, body)
		}
	}
	return strings.TrimSpace(strings.Join(parts, "\n\n"))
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

func optionStr(opts map[string]any, key string) string {
	if opts == nil {
		return ""
	}
	s, _ := opts[key].(string)
	return strings.TrimSpace(s)
}

func (d *Driver) emitTurnEvent(ev harness.DriverTurnEvent) {
	if d == nil || d.cfg.TurnObserver == nil {
		return
	}
	if ev.Host == "" {
		ev.Host = harness.HostCursor
	}
	harness.EmitTurnEvent(d.cfg.TurnObserver, ev)
}

func (d *Driver) newCursorTurnEvent(convID, swarmID, memberName, turnID, kind string) harness.DriverTurnEvent {
	return harness.DriverTurnEvent{
		Host:           harness.HostCursor,
		ConversationID: convID,
		SwarmID:        swarmID,
		MemberName:     memberName,
		TurnID:         turnID,
		Kind:           kind,
	}
}

// classifyCursorError maps raw CLI/ACP error messages into bounded privacy-safe
// error classes and signal tokens without copying prompts, paths, or tokens.
func classifyCursorError(rawMsg string, isRateLimit bool, defaultClass string) (errClass, signal string) {
	if isRateLimit || isRateLimitText(rawMsg) {
		return "rate_limit", "quota_exhausted"
	}
	low := strings.ToLower(strings.TrimSpace(rawMsg))
	switch {
	case strings.Contains(low, "out of memory") || strings.Contains(low, "oom") || strings.Contains(low, "signal 9") || strings.Contains(low, "sigkill"):
		return "oom", "oom"
	case strings.Contains(low, "permission denied") || strings.Contains(low, "approval") || strings.Contains(low, "declined") || strings.Contains(low, "denied"):
		return "permission_denied", "permission_denied"
	case strings.Contains(low, "workspace conflict") || strings.Contains(low, "lease conflict"):
		return "workspace_conflict", "workspace_conflict"
	case strings.Contains(low, "outcome unknown") || strings.Contains(low, "unknown outcome"):
		return "unknown_result", "unknown_result"
	case strings.Contains(low, "context canceled") || strings.Contains(low, "cancelled") || strings.Contains(low, "canceled"):
		return "context_canceled", ""
	case strings.Contains(low, "deadline exceeded") || strings.Contains(low, "timed out") || strings.Contains(low, "timeout"):
		return "timeout", ""
	default:
		if defaultClass == "" {
			defaultClass = "cursor_error"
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

func cloneTailTranscriptItems(items []harness.TranscriptItem, limit int) []harness.TranscriptItem {
	if len(items) == 0 {
		return nil
	}
	if limit > 0 && len(items) > limit {
		return slices.Clone(items[len(items)-limit:])
	}
	return slices.Clone(items)
}

// GetTranscript implements harness.TranscriptProvider using in-memory tracked
// items and `~/.cursor/projects/*/agent-transcripts/**/<id>.jsonl` fallback.
func (d *Driver) GetTranscript(ctx context.Context, conversationID string) (*harness.Transcript, error) {
	return d.getTranscript(ctx, conversationID, 0)
}

// GetTranscriptTail implements harness.TailTranscriptProvider using bounded
// reverse tail-scanning on JSONL transcript files or bounded in-memory slice cloning.
func (d *Driver) GetTranscriptTail(ctx context.Context, conversationID string, limit int) (*harness.Transcript, error) {
	return d.getTranscript(ctx, conversationID, limit)
}

func (d *Driver) getTranscript(ctx context.Context, conversationID string, limit int) (*harness.Transcript, error) {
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
		return nil, errors.New("cursor: conversation_id is required")
	}
	if convID == "." || convID == ".." || strings.ContainsAny(convID, "/\\\x00") {
		return nil, fmt.Errorf("cursor: invalid conversation_id %q", conversationID)
	}

	d.mu.Lock()
	st := d.sessions[convID]
	var memItems []harness.TranscriptItem
	var transcriptPath, title, status, updatedAt string
	if st != nil {
		memItems = cloneTailTranscriptItems(st.items, limit)
		transcriptPath = st.transcriptPath
		title = st.title
		status = st.status
		updatedAt = st.updatedAt
	}
	d.mu.Unlock()

	if len(memItems) > 0 {
		return &harness.Transcript{
			ConversationID: convID,
			Driver:         harness.HostCursor,
			Title:          title,
			Status:         firstNonEmpty(status, "recorded"),
			UpdatedAt:      updatedAt,
			Items:          memItems,
		}, nil
	}

	if transcriptPath == "" {
		transcriptPath = d.findTranscriptFile(convID)
	}
	if transcriptPath != "" {
		items, modAt, err := readCursorTranscriptFile(transcriptPath, limit)
		if err != nil {
			return nil, err
		}
		if items == nil {
			items = []harness.TranscriptItem{}
		}
		return &harness.Transcript{
			ConversationID: convID,
			Driver:         harness.HostCursor,
			Title:          title,
			Status:         firstNonEmpty(status, "recorded"),
			UpdatedAt:      firstNonEmpty(updatedAt, modAt),
			Items:          items,
		}, nil
	}

	if st != nil {
		return &harness.Transcript{
			ConversationID: convID,
			Driver:         harness.HostCursor,
			Title:          title,
			Status:         firstNonEmpty(status, "idle"),
			UpdatedAt:      updatedAt,
			Items:          []harness.TranscriptItem{},
		}, nil
	}

	return nil, fmt.Errorf("cursor: transcript for %q: %w", convID, os.ErrNotExist)
}

func (d *Driver) findTranscriptFile(convID string) string {
	var baseRoots []string
	if cd := envVal(d.cfg, "CURSOR_CONFIG_DIR"); cd != "" {
		baseRoots = append(baseRoots, filepath.Join(filepath.Clean(cd), "projects"))
	}
	if dd := strings.TrimSpace(d.cfg.DataDir); dd != "" {
		baseRoots = append(baseRoots, filepath.Join(filepath.Clean(dd), "projects"))
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		baseRoots = append(baseRoots, filepath.Join(filepath.Clean(home), ".cursor", "projects"))
	}

	targetName := convID + ".jsonl"
	for _, root := range baseRoots {
		info, err := os.Stat(root)
		if err != nil || !info.IsDir() {
			continue
		}
		var found string
		_ = filepath.WalkDir(root, func(p string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil || entry.IsDir() {
				return nil
			}
			// Only inspect files under an agent-transcripts directory.
			if !strings.Contains(filepath.ToSlash(p), "/agent-transcripts/") {
				return nil
			}
			name := entry.Name()
			if name == targetName || (strings.HasSuffix(name, ".jsonl") && strings.Contains(name, convID)) {
				found = p
				return filepath.SkipAll
			}
			return nil
		})
		if found != "" {
			return found
		}
	}
	return ""
}

func readCursorTranscriptFile(path string, limit int) ([]harness.TranscriptItem, string, error) {
	clean := filepath.Clean(strings.TrimSpace(path))
	info, err := os.Lstat(clean)
	if err != nil {
		return nil, "", fmt.Errorf("cursor: stat transcript %q: %w", clean, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, "", fmt.Errorf("cursor: refusing symlink transcript %q", clean)
	}
	if !info.Mode().IsRegular() {
		return nil, "", fmt.Errorf("cursor: transcript %q is not a regular file", clean)
	}
	f, err := os.Open(clean)
	if err != nil {
		return nil, "", fmt.Errorf("cursor: open transcript %q: %w", clean, err)
	}
	defer func() { _ = f.Close() }()

	var items []harness.TranscriptItem
	if limit > 0 {
		items, err = harness.ReadTranscriptTailFile(f, info.Size(), maxTranscriptBytes, limit)
		if err != nil {
			return nil, "", fmt.Errorf("cursor: read transcript %q: %w", clean, err)
		}
	} else {
		raw, readErr := io.ReadAll(io.LimitReader(f, maxTranscriptBytes))
		if readErr != nil {
			return nil, "", fmt.Errorf("cursor: read transcript %q: %w", clean, readErr)
		}
		items = harness.ParseTranscriptJSONL(raw)
	}
	return items, info.ModTime().UTC().Format(time.RFC3339), nil
}

func firstWorkspaceDir(uris []string, fallback string) string {
	for _, u := range uris {
		s := strings.TrimSpace(u)
		if s == "" {
			continue
		}
		s = strings.TrimPrefix(s, "file://")
		if s != "" {
			return s
		}
	}
	return strings.TrimSpace(fallback)
}
