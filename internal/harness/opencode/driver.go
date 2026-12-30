// Package opencode implements the OpenCode headless CLI (`opencode run`) and
// opt-in ACP (`opencode acp`) host Driver for internal/harness, self-registering
// "opencode" at package init time.
package opencode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	// hostOpenCode matches harness.HostOpenCode without modifying read-only internal/harness/driver.go.
	hostOpenCode = "opencode"

	defaultShutdownGrace = 2 * time.Second
	maxTranscriptBytes   = 128 << 20 // 128 MiB ceiling matching swarm transcript archival
)

var (
	// ErrOffline indicates an OpenCode driver has no active transport/connection.
	ErrOffline = fmt.Errorf("opencode: %w", harness.ErrOffline)
	// ErrClosed indicates an operation was attempted after Driver.Close.
	ErrClosed = fmt.Errorf("opencode: %w", harness.ErrClosed)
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
	harness.Register(hostOpenCode, Open)
}

// Option customizes an OpenCode Driver constructed via New.
type Option func(*Driver)

// WithConfig attaches a harness.Config to the OpenCode Driver.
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
// off-lock at OpenCode driver turn lifecycle boundaries.
func WithTurnObserver(fn harness.TurnEventSink) Option {
	return func(d *Driver) {
		d.cfg.TurnObserver = fn
	}
}

// Driver implements harness.Driver, harness.TranscriptProvider,
// harness.TailTranscriptProvider, lsclient.API, and all optional lsclient
// capability interfaces over OpenCode headless CLI (`opencode run --format json`)
// or opt-in ACP (`opencode acp`).
type Driver struct {
	cfg      harness.Config
	endpoint string
	tr       Transport
	closed   atomic.Bool
	closedCh chan struct{}
	wg       sync.WaitGroup

	modelsMu         sync.Mutex
	cachedModels     []lsclient.ModelInfo
	modelsFetched    time.Time
	modelsSeeded     bool
	modelsStale      bool
	modelsFromStatic bool
	modelsTTL        time.Duration
	modelsEpoch      uint64
	modelsFlight     lsclient.FlightGroup[modelsFetchResult]

	mu             sync.Mutex
	sessions       map[string]*sessionState
	sessionAliases map[string]string
	workerDirs     map[string]struct{}
	stateCh        chan struct{}

	hookMu      sync.RWMutex
	onRateLimit func(path string, status int)
}

// New constructs an OpenCode Driver wrapping transport. Passing a nil Transport
// constructs a safe degraded offline driver whose operational methods return ErrOffline.
func New(transport Transport, opts ...Option) *Driver {
	d := &Driver{
		tr:             transport,
		modelsTTL:      defaultModelsCacheTTL,
		sessions:       make(map[string]*sessionState),
		sessionAliases: make(map[string]string),
		workerDirs:     make(map[string]struct{}),
		stateCh:        make(chan struct{}),
		closedCh:       make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	if transport != nil {
		if d.endpoint == "" {
			if _, isACP := transport.(*ACPTransport); isACP {
				d.endpoint = "stdio://opencode-acp"
			} else {
				d.endpoint = "cli://opencode"
			}
		}
		if acpTr, ok := transport.(*ACPTransport); ok {
			acpTr.setHooks(d.handleACPServerRequest, d.handleTransportEOF)
		}
	}
	return d
}

// Open constructs an OpenCode Driver from cfg, resolving an injected Transport from
// cfg.Options["transport"|"transport_factory"] or creating a CLITransport (default)
// or opt-in ACPTransport (`NECTERE_OPENCODE_TRANSPORT=acp` or Options["opencode_transport"]="acp").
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
		bin, err := resolveOpenCodeBinary(cfg)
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
		extraArgs := optionStrSlice(cfg.Options, "opencode_args")
		attachURL := firstNonEmpty(
			optionStr(cfg.Options, "opencode_attach"),
			optionStr(cfg.Options, "attach_url"),
			envVal(cfg, "NECTERE_OPENCODE_ATTACH"),
			envVal(cfg, "OPENCODE_ATTACH"),
		)

		mode := strings.ToLower(firstNonEmpty(
			optionStr(cfg.Options, "opencode_transport"),
			envVal(cfg, "NECTERE_OPENCODE_TRANSPORT"),
			"cli",
		))
		switch mode {
		case "cli":
			tr = NewCLITransport(CLIConfig{
				Binary:    bin,
				Args:      extraArgs,
				WorkDir:   cfg.WorkspaceDir,
				AttachURL: attachURL,
				ExtraEnv:  extraEnv,
			})
			endpoint = firstNonEmpty(endpoint, "cli://"+filepath.Base(bin))
		case "acp":
			acpTr, err := StartACPTransport(ctx, ACPConfig{
				Binary:   bin,
				Args:     extraArgs,
				WorkDir:  cfg.WorkspaceDir,
				ExtraEnv: extraEnv,
			})
			if err != nil {
				return nil, err
			}
			tr = acpTr
			endpoint = firstNonEmpty(endpoint, "stdio://"+filepath.Base(bin)+"-acp")
		default:
			return nil, fmt.Errorf("opencode: unsupported transport %q (want cli|acp)", mode)
		}
	}

	drv := New(tr, WithConfig(cfg), WithEndpoint(endpoint))
	if err := tr.Initialize(ctx); err != nil {
		_ = drv.Close()
		return nil, err
	}
	return drv, nil
}

// DriverMeta returns runtime metadata and supported capabilities for the OpenCode driver.
func (d *Driver) DriverMeta() harness.Meta {
	meta := harness.Meta{
		Name:        hostOpenCode,
		DisplayName: "OpenCode",
		Connected:   false,
		Capabilities: harness.Capabilities{
			SupportsAuxPane:           false,
			SupportsProactiveQuota:    false,
			SupportsStreamableHTTPMCP: true,
			SupportsThreadFork:        true,
			SupportsTranscriptRead:    true,
			CrossFamilyNative:         true,
			ModelProfile:              hostOpenCode,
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
		workerDirs := make([]string, 0, len(d.workerDirs)+len(d.sessions))
		seenDirs := make(map[string]struct{}, len(d.workerDirs)+len(d.sessions))
		for dir := range d.workerDirs {
			if dir != "" {
				seenDirs[dir] = struct{}{}
				workerDirs = append(workerDirs, dir)
			}
		}
		d.workerDirs = make(map[string]struct{})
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
				if _, ok := seenDirs[st.workerConfigDir]; !ok {
					seenDirs[st.workerConfigDir] = struct{}{}
					workerDirs = append(workerDirs, st.workerConfigDir)
				}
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

// SetOnRateLimit registers a callback invoked on OpenCode 429 rate-limit responses.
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
				base := d.newOpenCodeTurnEvent(st.id, st.swarmID, st.memberName, st.activeTurnID, "", st.workerBearer)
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

func resolveOpenCodeBinary(cfg harness.Config) (string, error) {
	explicit := firstNonEmpty(optionStr(cfg.Options, "opencode_bin"), envVal(cfg, "NECTERE_OPENCODE_BIN"))
	if explicit != "" {
		resolved, err := exec.LookPath(explicit)
		if err != nil {
			return "", fmt.Errorf("opencode: binary %q not executable: %w", explicit, err)
		}
		return resolved, nil
	}
	if resolved, err := exec.LookPath("opencode"); err == nil {
		return resolved, nil
	}
	var candidates []string
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates = append(candidates,
			filepath.Join(home, ".opencode", "bin", "opencode"),
			filepath.Join(home, ".local", "bin", "opencode"),
		)
	}
	candidates = append(candidates,
		"/usr/local/bin/opencode",
		"/opt/homebrew/bin/opencode",
	)
	for _, cand := range candidates {
		if isExecutableFile(cand) {
			return cand, nil
		}
	}
	return "", errors.New("opencode: unable to locate opencode executable")
}

func isExecutableFile(p string) bool {
	info, err := os.Stat(p)
	if err != nil || info.IsDir() {
		return false
	}
	return info.Mode()&0o111 != 0
}

// resolveAgentInstructions resolves role instructions via
// AgentPromptResolver -> AgentsDir -> opencode/agents -> agents -> agents_portable.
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

	if ad := strings.TrimSpace(d.cfg.AgentsDir); ad != "" {
		for _, p := range []string{
			filepath.Join(ad, name+".md"),
			filepath.Join(ad, name, "agent.md"),
		} {
			if body := readMarkdownBody(p); body != "" {
				return body
			}
		}
		if inst := readYAMLAgentPrompt(filepath.Join(ad, name, "config.yaml")); inst != "" {
			return inst
		}
	}

	if pr := strings.TrimSpace(d.cfg.PluginRoot); pr != "" {
		for _, p := range []string{
			filepath.Join(pr, "opencode", "agents", name+".md"),
			filepath.Join(pr, "opencode", "agents", name, "agent.md"),
		} {
			if body := readMarkdownBody(p); body != "" {
				return body
			}
		}
		if inst := readYAMLAgentPrompt(filepath.Join(pr, "agents", name, "config.yaml")); inst != "" {
			return inst
		}
		if body := readMarkdownBody(filepath.Join(pr, "agents", name+".md")); body != "" {
			return body
		}
		if body := readMarkdownBody(filepath.Join(pr, "agents_portable", name, "agent.md")); body != "" {
			return body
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
			filepath.Join(pr, "opencode", "agents", name+".md"),
			filepath.Join(pr, "opencode", "agents", name, "agent.md"),
			filepath.Join(pr, "agents", name+".md"),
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
		dirCandidates = append(dirCandidates,
			filepath.Join(pr, "opencode", "agents", name),
			filepath.Join(pr, "agents", name),
		)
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
	res, err := OpenCodeStrictPolicy(OpenCodeStrictPolicyInput{Policy: faritext.Keyword(policy)})
	return err == nil && res.Strict
}

func isAskPolicy(policy string) bool {
	res, err := OpenCodeAskPolicy(OpenCodeAskPolicyInput{Policy: faritext.Keyword(policy)})
	return err == nil && res.Ask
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
		ReadOnly    *bool `yaml:"readonly"`
		ReadSym     *bool `yaml:"read_only"`
		Permissions []struct {
			Action   string `yaml:"action"`
			Resource string `yaml:"resource"`
			Effect   string `yaml:"effect"`
		} `yaml:"permissions"`
		Permission any    `yaml:"permission"`
		Tools      any    `yaml:"tools"`
		Policy     string `yaml:"default_permission_policy"`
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
	if isStrictPolicy(meta.Policy) {
		return true, true
	}
	if len(meta.Permissions) > 0 {
		var editDenied, editAllowed, shellDenied, shellAllowed bool
		for _, rule := range meta.Permissions {
			action := strings.ToLower(strings.TrimSpace(rule.Action))
			resource := strings.TrimSpace(rule.Resource)
			effect := strings.ToLower(strings.TrimSpace(rule.Effect))
			isWildcard := resource == "" || resource == "*"
			switch action {
			case "edit", "write", "patch", "apply_patch":
				if effect == "deny" && isWildcard {
					editDenied = true
					editAllowed = false
				} else if effect == "allow" || effect == "ask" {
					editAllowed = true
					editDenied = false
				}
			case "shell", "bash":
				if effect == "deny" && isWildcard {
					shellDenied = true
					shellAllowed = false
				} else if effect == "allow" || effect == "ask" {
					shellAllowed = true
					shellDenied = false
				}
			case "*":
				if effect == "deny" && isWildcard {
					editDenied, editAllowed = true, false
					shellDenied, shellAllowed = true, false
				} else if effect == "allow" || effect == "ask" {
					editAllowed, editDenied = true, false
					shellAllowed, shellDenied = true, false
				}
			}
		}
		if editAllowed || shellAllowed {
			return false, true
		}
		if editDenied && shellDenied {
			return true, true
		}
	}
	if permMap, ok := meta.Permission.(map[string]any); ok && len(permMap) > 0 {
		editPerm, _ := permMap["edit"].(string)
		writePerm, _ := permMap["write"].(string)
		bashPerm, _ := permMap["bash"].(string)
		if strings.EqualFold(strings.TrimSpace(editPerm), "deny") &&
			strings.EqualFold(strings.TrimSpace(writePerm), "deny") &&
			strings.EqualFold(strings.TrimSpace(bashPerm), "deny") {
			return true, true
		}
		if strings.EqualFold(strings.TrimSpace(editPerm), "allow") ||
			strings.EqualFold(strings.TrimSpace(writePerm), "allow") ||
			strings.EqualFold(strings.TrimSpace(bashPerm), "allow") {
			return false, true
		}
	} else if permStr, ok := meta.Permission.(string); ok && strings.TrimSpace(permStr) != "" {
		if isStrictPolicy(permStr) || strings.EqualFold(strings.TrimSpace(permStr), "deny") {
			return true, true
		}
	}

	switch tools := meta.Tools.(type) {
	case []any:
		if len(tools) > 0 {
			names := make([]string, 0, len(tools))
			for _, t := range tools {
				if s, ok := t.(string); ok && strings.TrimSpace(s) != "" {
					names = append(names, s)
				}
			}
			if len(names) > 0 {
				return !hasMutatingTool(names), true
			}
		}
	case map[string]any:
		if len(tools) > 0 {
			for _, key := range []string{"write", "edit", "bash", "shell", "write_file", "edit_file", "run_command"} {
				if enabled, ok := tools[key].(bool); ok && enabled {
					return false, true
				}
			}
			return true, true
		}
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
			if isStrictPolicy(aj.DefaultPermissionPolicy) {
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
		case "write", "edit", "bash", "shell", "patch", "apply_patch", "write_file", "edit_file", "run_command", "write_to_file", "replace_file_content", "multi_replace_file_content":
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

func optionStrSlice(opts map[string]any, key string) []string {
	if opts == nil {
		return nil
	}
	switch v := opts[key].(type) {
	case []string:
		return slices.Clone(v)
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

func (d *Driver) emitTurnEvent(ev harness.DriverTurnEvent) {
	if d == nil || d.cfg.TurnObserver == nil {
		return
	}
	if ev.Host == "" {
		ev.Host = hostOpenCode
	}
	harness.EmitTurnEvent(d.cfg.TurnObserver, ev)
}

func (d *Driver) newOpenCodeTurnEvent(convID, swarmID, memberName, turnID, kind string, workerBearer bool) harness.DriverTurnEvent {
	return harness.DriverTurnEvent{
		Host:           hostOpenCode,
		ConversationID: convID,
		SwarmID:        swarmID,
		MemberName:     memberName,
		TurnID:         turnID,
		Kind:           kind,
		WorkerBearer:   workerBearer,
	}
}

// classifyOpenCodeError maps raw CLI/ACP error messages into bounded privacy-safe
// error classes and signal tokens without copying prompts, paths, or tokens.
func classifyOpenCodeError(rawMsg string, isRateLimit bool, defaultClass string) (errClass, signal string) {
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
	case strings.Contains(low, "context canceled") || strings.Contains(low, "cancelled") || strings.Contains(low, "canceled") || strings.Contains(low, "aborted"):
		return "context_canceled", ""
	case strings.Contains(low, "deadline exceeded") || strings.Contains(low, "timed out") || strings.Contains(low, "timeout"):
		return "timeout", ""
	default:
		if defaultClass == "" {
			defaultClass = "opencode_error"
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
// items with bounded `opencode export <sessionID>` fallback.
func (d *Driver) GetTranscript(ctx context.Context, conversationID string) (*harness.Transcript, error) {
	return d.getTranscript(ctx, conversationID, 0)
}

// GetTranscriptTail implements harness.TailTranscriptProvider returning up to
// the newest limit items from memory or bounded `opencode export <sessionID>`.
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
		return nil, errors.New("opencode: conversation_id is required")
	}
	if convID == "." || convID == ".." || strings.ContainsAny(convID, "/\\\x00") || strings.HasPrefix(convID, "-") {
		return nil, fmt.Errorf("opencode: invalid conversation_id %q", conversationID)
	}

	d.mu.Lock()
	st := d.resolveSessionLocked(convID)
	var memItems []harness.TranscriptItem
	var remoteID, title, status, updatedAt string
	if st != nil {
		memItems = cloneTailTranscriptItems(st.items, limit)
		remoteID = st.remoteSessionID
		title = st.title
		status = st.status
		updatedAt = st.updatedAt
	}
	d.mu.Unlock()

	if len(memItems) > 0 {
		return &harness.Transcript{
			ConversationID: convID,
			Driver:         hostOpenCode,
			Title:          title,
			Status:         firstNonEmpty(status, "recorded"),
			UpdatedAt:      updatedAt,
			Items:          memItems,
		}, nil
	}

	if d.tr != nil {
		exportID := firstNonEmpty(remoteID, convID)
		if !isDeferredCLISessionID(exportID) {
			exported, expErr := d.tr.ExportSession(normalizeCtx(ctx), exportID)
			if expErr == nil && len(exported) > 0 {
				items := cloneTailTranscriptItems(exported, limit)
				return &harness.Transcript{
					ConversationID: convID,
					Driver:         hostOpenCode,
					Title:          title,
					Status:         firstNonEmpty(status, "recorded"),
					UpdatedAt:      updatedAt,
					Items:          items,
				}, nil
			}
			if expErr != nil && st == nil {
				return nil, fmt.Errorf("opencode: transcript for %q: %w", convID, expErr)
			}
		}
	}

	if st != nil {
		return &harness.Transcript{
			ConversationID: convID,
			Driver:         hostOpenCode,
			Title:          title,
			Status:         firstNonEmpty(status, "idle"),
			UpdatedAt:      updatedAt,
			Items:          []harness.TranscriptItem{},
		}, nil
	}

	return nil, fmt.Errorf("opencode: transcript for %q: %w", convID, os.ErrNotExist)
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

func buildACPPermissionOutcome(spec map[string]any, allow bool, scope string) map[string]any {
	wantAlways := strings.Contains(strings.ToLower(scope), "always") || strings.Contains(strings.ToLower(scope), "session")
	if optsRaw, ok := spec["options"].([]any); ok && len(optsRaw) > 0 {
		var allowOnceID, allowAlwaysID, rejectOnceID, rejectAlwaysID string
		for _, el := range optsRaw {
			om := jMap(el)
			if om == nil {
				continue
			}
			optID := firstNonEmpty(strVal(om["optionId"]), strVal(om["id"]))
			kind := strings.ToLower(strVal(om["kind"]))
			switch kind {
			case "allow_once":
				if allowOnceID == "" {
					allowOnceID = optID
				}
			case "allow_always":
				if allowAlwaysID == "" {
					allowAlwaysID = optID
				}
			case "reject_once":
				if rejectOnceID == "" {
					rejectOnceID = optID
				}
			case "reject_always":
				if rejectAlwaysID == "" {
					rejectAlwaysID = optID
				}
			}
		}
		if allow {
			picked := allowOnceID
			if wantAlways && allowAlwaysID != "" {
				picked = allowAlwaysID
			} else if picked == "" {
				picked = allowAlwaysID
			}
			if picked != "" {
				return map[string]any{"outcome": "selected", "optionId": picked}
			}
		} else {
			picked := rejectOnceID
			if wantAlways && rejectAlwaysID != "" {
				picked = rejectAlwaysID
			} else if picked == "" {
				picked = rejectAlwaysID
			}
			if picked != "" {
				return map[string]any{"outcome": "selected", "optionId": picked}
			}
		}
	}
	if allow {
		return map[string]any{"outcome": "selected", "optionId": "allow_once"}
	}
	return map[string]any{"outcome": "cancelled"}
}
