package vertexmaas

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"gopkg.in/yaml.v3"
)

const (
	defaultModelsCacheTTL = 60 * time.Second
	defaultMaxToolRounds  = 32
	maxHTTPResponseBytes  = 32 << 20
	mcpProtocolVersion    = "2025-03-26"
	mcpSessionHeader      = "Mcp-Session-Id"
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
	harness.Register(harness.HostVertexMaaS, Open)
}

// Option customizes a Vertex MaaS Driver constructed via New.
type Option func(*Driver)

// WithConfig attaches a harness.Config to the Driver.
func WithConfig(cfg harness.Config) Option {
	return func(d *Driver) {
		d.cfg = cfg
	}
}

// WithEndpoint sets the sanitized Vertex MaaS OpenAI-compatible base endpoint.
func WithEndpoint(endpoint string) Option {
	return func(d *Driver) {
		d.endpoint = strings.TrimRight(strings.TrimSpace(endpoint), "/")
	}
}

// WithQuotaProject sets the X-Goog-User-Project header sent on GCP Vertex requests.
func WithQuotaProject(project string) Option {
	return func(d *Driver) {
		d.quotaProject = strings.TrimSpace(project)
	}
}

// WithHTTPClient overrides the HTTP client used for Vertex MaaS chat/model requests.
func WithHTTPClient(client *http.Client) Option {
	return func(d *Driver) {
		d.httpClient = client
	}
}

// WithMCPHTTPClient overrides the HTTP client used for Streamable HTTP /mcp calls.
func WithMCPHTTPClient(client *http.Client) Option {
	return func(d *Driver) {
		d.mcpClient = client
	}
}

// Driver implements harness.Driver, harness.TranscriptProvider,
// harness.TailTranscriptProvider, lsclient.API, and all optional lsclient
// capability interfaces against an OpenAI-compatible GCP Vertex AI MaaS
// endpoint with GCP ADC/gcloud auth, fail-closed ZDR enforcement, and a
// Streamable HTTP /mcp execauth tool loop.
type Driver struct {
	cfg          harness.Config
	endpoint     string
	quotaProject string
	tokenSource  TokenSource
	httpClient   *http.Client
	mcpClient    *http.Client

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
	seq      atomic.Uint64

	hookMu      sync.RWMutex
	onRateLimit func(path string, status int)
}

type sessionState struct {
	id               string
	title            string
	agentName        string
	model            string
	workDir          string
	readOnly         bool
	instructions     string
	instructionsSent bool
	swarmID          string
	memberName       string

	parentID     string
	rootID       string
	status       string
	running      bool
	killed       bool
	activeTurnID string
	lastReply    string
	lastError    string
	updatedAt    string

	stepCount uint32
	items     []harness.TranscriptItem
	itemIndex map[string]int
	messages  []chatMessage

	usage        lsclient.TokenUsage
	activeCancel context.CancelFunc
	turnGen      uint64
	turnDone     chan struct{}
}

// New constructs a Vertex MaaS Driver using tokenSource. Passing nil constructs
// a safe degraded offline driver whose operational methods return ErrOffline.
func New(tokenSource TokenSource, opts ...Option) *Driver {
	d := &Driver{
		tokenSource: tokenSource,
		modelsTTL:   defaultModelsCacheTTL,
		sessions:    make(map[string]*sessionState),
		stateCh:     make(chan struct{}),
		closedCh:    make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	if tokenSource != nil {
		if d.httpClient == nil {
			d.httpClient = httpClientForURL(nil, d.endpoint, 90*time.Second)
		}
		if d.mcpClient == nil {
			d.mcpClient = httpClientForURL(nil, d.cfg.MCPURL, 30*time.Second)
		}
	}
	return d
}

// Open resolves GCP authentication, Vertex MaaS endpoint configuration, and ZDR
// defaults from cfg and returns a connected Vertex MaaS Driver.
func Open(ctx context.Context, cfg harness.Config) (harness.Driver, error) {
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var baseHTTP *http.Client
	if cfg.Options != nil {
		if hc, ok := cfg.Options["http_client"].(*http.Client); ok && hc != nil {
			baseHTTP = hc
		}
	}

	if defModel := firstNonEmpty(optionStr(cfg.Options, "default_model"), envVal(cfg, EnvVertexMaaSModel)); defModel != "" {
		if err := ValidateModelForConfig(defModel, cfg); err != nil {
			return nil, err
		}
	}

	ts, adcQuotaProj, err := ResolveTokenSource(ctx, cfg, baseHTTP)
	if err != nil {
		return nil, err
	}

	endpoint, quotaProj, err := ResolveEndpoint(ctx, cfg, adcQuotaProj)
	if err != nil {
		return nil, err
	}

	if !boolOption(cfg.Options, "skip_auth_probe") && !boolOption(cfg.Options, "lazy_auth") {
		if _, tokErr := ts.Token(ctx); tokErr != nil {
			return nil, tokErr
		}
	}

	httpClient := httpClientForURL(baseHTTP, endpoint, 90*time.Second)
	var mcpHTTP *http.Client
	if cfg.Options != nil {
		if mc, ok := cfg.Options["mcp_http_client"].(*http.Client); ok && mc != nil {
			mcpHTTP = mc
		}
	}
	if mcpHTTP == nil {
		mcpHTTP = httpClientForURL(nil, cfg.MCPURL, 30*time.Second)
	}

	return New(
		ts,
		WithConfig(cfg),
		WithEndpoint(endpoint),
		WithQuotaProject(quotaProj),
		WithHTTPClient(httpClient),
		WithMCPHTTPClient(mcpHTTP),
	), nil
}

// DriverMeta returns runtime metadata and supported capabilities for Vertex MaaS.
func (d *Driver) DriverMeta() harness.Meta {
	meta := harness.Meta{
		Name:        harness.HostVertexMaaS,
		DisplayName: "Vertex AI MaaS",
		Connected:   false,
		Capabilities: harness.Capabilities{
			SupportsAuxPane:           false,
			SupportsProactiveQuota:    false,
			SupportsStreamableHTTPMCP: true,
			SupportsThreadFork:        true,
			SupportsTranscriptRead:    true,
			CrossFamilyNative:         true,
			ModelProfile:              harness.HostVertexMaaS,
		},
	}
	if d == nil {
		return meta
	}
	meta.Endpoint = sanitizeEndpointURL(d.endpoint)
	if !d.closed.Load() && d.tokenSource != nil && d.endpoint != "" {
		meta.Connected = true
	}
	return meta
}

// Close cancels any active turns, marks the driver closed idempotently, and
// waits for background turn goroutines to exit cleanly.
func (d *Driver) Close() error {
	if d == nil {
		return nil
	}
	if d.closed.CompareAndSwap(false, true) {
		close(d.closedCh)
		d.mu.Lock()
		cancels := make([]context.CancelFunc, 0, len(d.sessions))
		for _, st := range d.sessions {
			st.running = false
			st.status = "CASCADE_RUN_STATUS_IDLE"
			if st.activeCancel != nil {
				cancels = append(cancels, st.activeCancel)
				st.activeCancel = nil
			}
		}
		d.notifyStateChangedLocked()
		d.mu.Unlock()

		for _, c := range cancels {
			c()
		}
		d.wg.Wait()
	}
	return nil
}

// SetOnRateLimit registers a callback invoked on HTTP 429 rate-limit responses.
func (d *Driver) SetOnRateLimit(fn func(path string, status int)) {
	if d == nil {
		return
	}
	d.hookMu.Lock()
	d.onRateLimit = fn
	d.hookMu.Unlock()
}

func (d *Driver) notifyRateLimit(path string) {
	d.hookMu.RLock()
	fn := d.onRateLimit
	d.hookMu.RUnlock()
	if fn != nil {
		fn(path, http.StatusTooManyRequests)
	}
	d.InvalidateModelsCache()
}

func (d *Driver) liveReady() error {
	if d == nil {
		return ErrOffline
	}
	if d.closed.Load() {
		return ErrClosed
	}
	if d.tokenSource == nil || strings.TrimSpace(d.endpoint) == "" {
		return ErrOffline
	}
	return nil
}

// InvalidateModelsCache marks the cached Vertex MaaS model list stale.
func (d *Driver) InvalidateModelsCache() {
	if d == nil {
		return
	}
	d.modelsMu.Lock()
	d.modelsStale = true
	d.modelsFetched = time.Time{}
	d.modelsEpoch++
	d.modelsMu.Unlock()
}

// CachedModelStatus reports the cached model count and whether the driver is connected.
func (d *Driver) CachedModelStatus() (count int, connected bool) {
	if d == nil || d.closed.Load() || d.tokenSource == nil || d.endpoint == "" {
		return 0, false
	}
	d.modelsMu.Lock()
	defer d.modelsMu.Unlock()
	if !d.modelsSeeded && len(d.cachedModels) == 0 {
		return 0, false
	}
	return len(d.cachedModels), true
}

func defaultVertexMaaSCatalog(zdrAttested bool) []lsclient.ModelInfo {
	return []lsclient.ModelInfo{
		{
			ModelEnum:  "xai/grok-4",
			Label:      "Grok 4 (xAI Vertex MaaS)",
			AliasHints: []string{"grok-4", "grok", "standard", "complex"},
		},
		{
			ModelEnum:  "xai/grok-3-fast",
			Label:      "Grok 3 Fast (xAI Vertex MaaS)",
			AliasHints: []string{"grok-3-fast", "grok-fast", "trivial"},
		},
		{
			ModelEnum:  "openai/gpt-oss-120b-maas",
			Label:      "GPT-OSS 120B (Vertex MaaS)",
			AliasHints: []string{"gpt-oss-120b", "gpt-oss", "complex"},
		},
		{
			ModelEnum:  "openai/gpt-oss-20b-maas",
			Label:      "GPT-OSS 20B (Vertex MaaS)",
			AliasHints: []string{"gpt-oss-20b", "trivial"},
		},
		{
			ModelEnum:  "google/gemini-2.5-pro",
			Label:      "Gemini 2.5 Pro (Vertex AI)",
			AliasHints: []string{"gemini-pro", "pro"},
		},
		{
			ModelEnum:  "google/gemini-2.5-flash",
			Label:      "Gemini 2.5 Flash (Vertex AI)",
			IsDefault:  true,
			AliasHints: []string{"gemini-flash", "flash", "default"},
		},
		{
			ModelEnum:  "anthropic/claude-sonnet-4-6",
			Label:      "Claude Sonnet 4.6 (Vertex AI)",
			AliasHints: []string{"claude-sonnet", "sonnet"},
		},
		{
			ModelEnum:  "openai/gpt-6.3-astra",
			Label:      "GPT-6.3 Astra (OpenAI Vertex MaaS)",
			Disabled:   !zdrAttested,
			AliasHints: []string{"gpt-6.3-astra"},
		},
		{
			ModelEnum:  "openai/gpt-5.4",
			Label:      "GPT-5.4 (OpenAI Vertex MaaS)",
			Disabled:   !zdrAttested,
			AliasHints: []string{"gpt-5.4"},
		},
	}
}

// GetModels returns the Vertex MaaS model catalog, marking unattested
// commercial OpenAI entries Disabled=true fail-closed.
func (d *Driver) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	if err := d.liveReady(); err != nil {
		return nil, err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	d.modelsMu.Lock()
	epoch := d.modelsEpoch
	if d.modelsSeeded && !d.modelsStale && !d.modelsFetched.IsZero() && time.Since(d.modelsFetched) < d.modelsTTL {
		out := slices.Clone(d.cachedModels)
		d.modelsMu.Unlock()
		return out, nil
	}
	d.modelsMu.Unlock()

	res, err := d.modelsFlight.Do(ctx, fmt.Sprint(epoch), func(fctx context.Context) ([]lsclient.ModelInfo, error) {
		return d.fetchModels(fctx, epoch)
	})
	if err != nil {
		return nil, err
	}
	return slices.Clone(res), nil
}

func (d *Driver) fetchModels(ctx context.Context, epoch uint64) ([]lsclient.ModelInfo, error) {
	zdrAttested := IsConfigZDRAttested(d.cfg)
	var models []lsclient.ModelInfo

	if d.cfg.Options != nil {
		if injected, ok := d.cfg.Options["models"].([]lsclient.ModelInfo); ok && len(injected) > 0 {
			models = slices.Clone(injected)
		}
	}

	if len(models) == 0 && (boolOption(d.cfg.Options, "fetch_models") || envVal(d.cfg, "NECTERE_VERTEX_MAAS_FETCH_MODELS") == "1") {
		fetched, err := d.queryRemoteModels(ctx)
		if err != nil {
			return nil, err
		}
		models = fetched
	}

	if len(models) == 0 {
		models = defaultVertexMaaSCatalog(zdrAttested)
	}

	if extra := firstNonEmpty(envVal(d.cfg, "NECTERE_VERTEX_MAAS_MODELS"), envVal(d.cfg, "VERTEX_MAAS_MODELS")); extra != "" {
		seen := make(map[string]bool, len(models))
		for _, m := range models {
			seen[strings.ToLower(strings.TrimSpace(m.ModelEnum))] = true
		}
		for _, raw := range strings.Split(extra, ",") {
			id := strings.TrimSpace(raw)
			if id == "" || seen[strings.ToLower(id)] {
				continue
			}
			seen[strings.ToLower(id)] = true
			models = append(models, lsclient.ModelInfo{
				ModelEnum: id,
				Label:     id,
			})
		}
	}

	for i := range models {
		if ValidateModelForConfig(models[i].ModelEnum, d.cfg) != nil {
			models[i].Disabled = true
		}
	}

	d.modelsMu.Lock()
	if d.modelsEpoch == epoch && !d.closed.Load() {
		d.cachedModels = slices.Clone(models)
		d.modelsFetched = time.Now()
		d.modelsSeeded = true
		d.modelsStale = false
	}
	d.modelsMu.Unlock()
	return models, nil
}

func (d *Driver) queryRemoteModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	u := modelsEndpointURL(d.endpoint)
	body, status, err := d.doVertexGET(ctx, u)
	if err != nil {
		return nil, err
	}
	if status == http.StatusTooManyRequests {
		d.notifyRateLimit("models")
		return nil, fmt.Errorf("vertexmaas: models HTTP 429: %s", strings.TrimSpace(string(body)))
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("vertexmaas: models HTTP %d: %s", status, strings.TrimSpace(string(body)))
	}
	var resp struct {
		Data []struct {
			ID          string `json:"id"`
			DisplayName string `json:"display_name"`
			Name        string `json:"name"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("vertexmaas: decode models response: %w", err)
	}
	out := make([]lsclient.ModelInfo, 0, len(resp.Data))
	for _, entry := range resp.Data {
		id := firstNonEmpty(entry.ID, entry.Name)
		if id == "" {
			continue
		}
		out = append(out, lsclient.ModelInfo{
			ModelEnum: id,
			Label:     firstNonEmpty(entry.DisplayName, entry.Name, id),
		})
	}
	return out, nil
}

// ResolveModel resolves query against the Vertex MaaS catalog while enforcing
// fail-closed ZDR validation on both catalog matches and pass-through slugs.
func (d *Driver) ResolveModel(ctx context.Context, query string) (lsclient.ResolvedModel, error) {
	if err := d.liveReady(); err != nil {
		return lsclient.ResolvedModel{}, err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return lsclient.ResolvedModel{}, err
	}

	q := strings.TrimSpace(query)
	if q == "" {
		return lsclient.ResolvedModel{}, nil
	}

	models, err := d.GetModels(ctx)
	if err != nil {
		return lsclient.ResolvedModel{}, err
	}

	low := strings.ToLower(q)
	if low == "auto" || strings.HasPrefix(low, "auto:") {
		return d.resolveAutoModel(low, models)
	}

	// Exact ID or Label match first (still enforcing ZDR fail-closed).
	for _, m := range models {
		if strings.EqualFold(m.ModelEnum, q) || strings.EqualFold(m.Label, q) {
			if err := ValidateModelForConfig(m.ModelEnum, d.cfg); err != nil {
				return lsclient.ResolvedModel{}, err
			}
			return lsclient.ResolvedModel{
				Enum:  m.ModelEnum,
				Label: firstNonEmpty(m.Label, m.ModelEnum),
			}, nil
		}
	}

	// Well-known aliases.
	aliasMap := map[string][]string{
		"grok":         {"xai/grok-4", "xai/grok-3-fast"},
		"grok-fast":    {"xai/grok-3-fast"},
		"gpt-oss":      {"openai/gpt-oss-120b-maas", "openai/gpt-oss-20b-maas"},
		"gpt-oss-120b": {"openai/gpt-oss-120b-maas"},
		"gpt-oss-20b":  {"openai/gpt-oss-20b-maas"},
		"flash":        {"google/gemini-2.5-flash"},
		"pro":          {"google/gemini-2.5-pro"},
		"sonnet":       {"anthropic/claude-sonnet-4-6"},
		"default":      {"google/gemini-2.5-flash", "xai/grok-4"},
	}
	if cands, ok := aliasMap[low]; ok {
		for _, cand := range cands {
			for _, m := range models {
				if !m.Disabled && strings.EqualFold(m.ModelEnum, cand) && ValidateModelForConfig(m.ModelEnum, d.cfg) == nil {
					return lsclient.ResolvedModel{
						Enum:  m.ModelEnum,
						Label: firstNonEmpty(m.Label, m.ModelEnum),
					}, nil
				}
			}
		}
	}

	for _, m := range models {
		for _, hint := range m.AliasHints {
			if strings.EqualFold(hint, q) {
				if err := ValidateModelForConfig(m.ModelEnum, d.cfg); err != nil {
					return lsclient.ResolvedModel{}, err
				}
				return lsclient.ResolvedModel{
					Enum:  m.ModelEnum,
					Label: firstNonEmpty(m.Label, m.ModelEnum),
				}, nil
			}
		}
	}

	// Pass-through: must pass fail-closed ZDR policy validation!
	if err := ValidateModelForConfig(q, d.cfg); err != nil {
		return lsclient.ResolvedModel{}, err
	}
	return lsclient.ResolvedModel{
		Enum:    q,
		Label:   q,
		Warning: "model not in static Vertex MaaS catalog; passed ZDR policy",
	}, nil
}

func (d *Driver) resolveAutoModel(low string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, error) {
	var prefs []string
	switch low {
	case "auto:trivial":
		prefs = []string{"xai/grok-3-fast", "openai/gpt-oss-20b-maas", "google/gemini-2.5-flash"}
	case "auto", "auto:standard":
		prefs = []string{"google/gemini-2.5-flash", "xai/grok-4", "openai/gpt-oss-20b-maas"}
	case "auto:complex":
		prefs = []string{"xai/grok-4", "openai/gpt-oss-120b-maas", "google/gemini-2.5-pro", "anthropic/claude-sonnet-4-6"}
	case "auto:critical":
		if IsConfigZDRAttested(d.cfg) {
			prefs = []string{"openai/gpt-6.3-astra", "google/gemini-2.5-pro", "xai/grok-4"}
		} else {
			prefs = []string{"google/gemini-2.5-pro", "xai/grok-4", "openai/gpt-oss-120b-maas"}
		}
	default:
		return lsclient.ResolvedModel{}, fmt.Errorf("vertexmaas: unknown auto tier %q", low)
	}
	for _, p := range prefs {
		for _, m := range models {
			if !m.Disabled && strings.EqualFold(m.ModelEnum, p) && ValidateModelForConfig(m.ModelEnum, d.cfg) == nil {
				return lsclient.ResolvedModel{
					Enum:  m.ModelEnum,
					Label: firstNonEmpty(m.Label, m.ModelEnum),
				}, nil
			}
		}
	}
	for _, m := range models {
		if !m.Disabled && ValidateModelForConfig(m.ModelEnum, d.cfg) == nil {
			return lsclient.ResolvedModel{
				Enum:  m.ModelEnum,
				Label: firstNonEmpty(m.Label, m.ModelEnum),
			}, nil
		}
	}
	return lsclient.ResolvedModel{}, fmt.Errorf("%w: no ZDR-compliant enabled model for %q", ErrZDRPolicyDenied, low)
}

func (d *Driver) effectiveDefaultModel() string {
	return firstNonEmpty(
		optionStr(d.cfg.Options, "default_model"),
		envVal(d.cfg, EnvVertexMaaSModel),
		"xai/grok-4",
	)
}

// StartCascade creates a new Vertex MaaS conversation session (optionally
// forking message history from params.ForkFromID) after fail-closed ZDR check.
func (d *Driver) StartCascade(ctx context.Context, params lsclient.StartCascadeParams) (string, error) {
	if err := d.liveReady(); err != nil {
		return "", err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return "", err
	}

	explicitModel := strings.TrimSpace(params.RequestedModel)
	reqModel := explicitModel
	if reqModel == "" {
		reqModel = d.effectiveDefaultModel()
	}
	if explicitModel != "" {
		if err := ValidateModelForConfig(reqModel, d.cfg); err != nil {
			return "", err
		}
	}

	workDir := firstWorkspaceDir(params.WorkspaceURIs, d.cfg.WorkspaceDir)
	instructions := d.resolveAgentInstructions(params.AgentName)
	readOnly := d.isAgentReadOnly(params.AgentName, params.Tags)
	swarmID, memberName := parseSwarmMemberTags(params.Tags)

	var randBuf [6]byte
	_, _ = rand.Read(randBuf[:])
	cid := fmt.Sprintf("vmaas-%d-%s", d.seq.Add(1), hex.EncodeToString(randBuf[:]))

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed.Load() {
		return "", ErrClosed
	}

	var forkedMessages []chatMessage
	var parentID, rootID string
	if forkID := strings.TrimSpace(params.ForkFromID); forkID != "" {
		if parent, ok := d.sessions[forkID]; ok {
			parentID = forkID
			rootID = firstNonEmpty(parent.rootID, forkID)
			if explicitModel == "" && parent.model != "" {
				reqModel = parent.model
			}
			if instructions == "" && parent.instructions != "" {
				instructions = parent.instructions
			}
			limit := len(parent.messages)
			if params.ForkStepIndex > 0 && int(params.ForkStepIndex) < limit {
				limit = int(params.ForkStepIndex)
			}
			if limit > 0 {
				forkedMessages = slices.Clone(parent.messages[:limit])
			}
		}
	}
	if err := ValidateModelForConfig(reqModel, d.cfg); err != nil {
		return "", err
	}

	st := d.getOrCreateSessionLocked(cid)
	st.title = strings.TrimSpace(params.Title)
	st.agentName = strings.TrimSpace(params.AgentName)
	st.model = reqModel
	st.workDir = workDir
	st.readOnly = readOnly
	st.instructions = instructions
	st.swarmID = swarmID
	st.memberName = memberName
	st.parentID = parentID
	st.rootID = rootID
	if len(forkedMessages) > 0 {
		st.messages = forkedMessages
		st.instructionsSent = st.messages[0].Role == "system"
	}
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)

	d.notifyStateChangedLocked()
	return cid, nil
}

// SendUserCascadeMessage validates the target model against ZDR policy fail-closed,
// records the user turn, and starts the asynchronous OpenAI-compat + /mcp execauth
// tool-execution loop.
func (d *Driver) SendUserCascadeMessage(ctx context.Context, params lsclient.SendMessageParams) error {
	if err := d.liveReady(); err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	convID := strings.TrimSpace(params.CascadeID)
	if convID == "" {
		return errors.New("vertexmaas: cascadeId is required")
	}

	promptText := params.Prompt
	if trimmed := strings.TrimSpace(promptText); params.Swarm && !strings.HasPrefix(trimmed, "/swarm") {
		promptText = "/swarm " + trimmed
	}

	// Cancel and wait for any in-flight turn on the same conversation so message
	// history mutations remain strictly serialized and race-free.
	d.mu.Lock()
	st := d.getOrCreateSessionLocked(convID)
	prevCancel := st.activeCancel
	prevDone := st.turnDone
	model := firstNonEmpty(strings.TrimSpace(params.PlanModel), st.model, d.effectiveDefaultModel())
	d.mu.Unlock()

	if err := ValidateModelForConfig(model, d.cfg); err != nil {
		return err
	}

	if prevCancel != nil {
		prevCancel()
	}
	if prevDone != nil {
		select {
		case <-prevDone:
		case <-d.closedCh:
			return ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	execToken := d.resolveExecToken(convID)
	nowStr := time.Now().UTC().Format(time.RFC3339)

	d.mu.Lock()
	if d.closed.Load() {
		d.mu.Unlock()
		return ErrClosed
	}
	st = d.getOrCreateSessionLocked(convID)
	st.turnGen++
	turnGen := st.turnGen
	turnID := fmt.Sprintf("turn-%d", turnGen)
	turnCtx, turnCancel := context.WithCancel(context.Background())
	turnDone := make(chan struct{})

	st.running = true
	st.killed = false
	st.status = "CASCADE_RUN_STATUS_RUNNING"
	st.lastError = ""
	st.activeTurnID = turnID
	st.activeCancel = turnCancel
	st.turnDone = turnDone
	st.model = model
	st.updatedAt = nowStr

	if !st.instructionsSent && strings.TrimSpace(st.instructions) != "" {
		st.messages = append(st.messages, chatMessage{
			Role:    "system",
			Content: strings.TrimSpace(st.instructions),
		})
		st.instructionsSent = true
	}

	userID := firstNonEmpty(params.ClientMessageID, fmt.Sprintf("user-%d", len(st.items)+1))
	st.upsertItem(harness.TranscriptItem{
		ID:        userID,
		Role:      "user",
		Kind:      "userMessage",
		Text:      promptText,
		Status:    "completed",
		Timestamp: nowStr,
	})
	st.messages = append(st.messages, chatMessage{
		Role:    "user",
		Content: promptText,
	})

	snapshotMsgs := slices.Clone(st.messages)
	swarmID := st.swarmID
	memberName := st.memberName
	d.notifyStateChangedLocked()
	d.wg.Add(1)
	d.mu.Unlock()

	go d.runTurnLoop(turnCtx, turnCancel, turnDone, convID, turnGen, turnID, model, snapshotMsgs, execToken, swarmID, memberName)
	return nil
}

func (d *Driver) runTurnLoop(
	turnCtx context.Context,
	turnCancel context.CancelFunc,
	turnDone chan struct{},
	convID string,
	turnGen uint64,
	turnID string,
	model string,
	messages []chatMessage,
	execToken string,
	swarmID string,
	memberName string,
) {
	defer d.wg.Done()
	defer close(turnDone)
	defer turnCancel()

	finishErr := func(err error) {
		if err != nil && !errors.Is(err, context.Canceled) {
			d.mu.Lock()
			if st := d.sessions[convID]; st != nil && st.turnGen == turnGen {
				if st.lastError == "" {
					st.lastError = err.Error()
				}
				st.running = false
				st.status = "CASCADE_RUN_STATUS_IDLE"
				st.activeCancel = nil
				st.updatedAt = time.Now().UTC().Format(time.RFC3339)
				d.notifyStateChangedLocked()
			}
			d.mu.Unlock()
			return
		}
		d.mu.Lock()
		if st := d.sessions[convID]; st != nil && st.turnGen == turnGen {
			st.running = false
			st.status = "CASCADE_RUN_STATUS_IDLE"
			st.activeCancel = nil
			st.updatedAt = time.Now().UTC().Format(time.RFC3339)
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
	}

	var mcpSess *mcpHTTPSession
	var tools []chatTool
	if mcpURL := strings.TrimSpace(d.cfg.MCPURL); mcpURL != "" {
		sess, listedTools, err := d.openMCPSession(turnCtx, mcpURL, execToken, swarmID, memberName)
		if err != nil {
			if !boolOption(d.cfg.Options, "allow_mcp_fallback") {
				finishErr(fmt.Errorf("vertexmaas: connect MCP %q: %w", mcpURL, err))
				return
			}
		} else {
			mcpSess = sess
			tools = listedTools
			defer mcpSess.close()
		}
	}

	maxRounds := d.maxToolRounds()
	for round := 0; round < maxRounds; round++ {
		if err := turnCtx.Err(); err != nil {
			finishErr(err)
			return
		}
		if err := ValidateModelForConfig(model, d.cfg); err != nil {
			finishErr(err)
			return
		}

		resp, err := d.callChatCompletions(turnCtx, model, messages, tools)
		if err != nil {
			finishErr(err)
			return
		}
		if resp.Usage != nil {
			u := lsclient.TokenUsage{
				InputTokens:  resp.Usage.PromptTokens,
				OutputTokens: resp.Usage.CompletionTokens,
				ModelCalls:   1,
			}
			if resp.Usage.PromptTokensDetails != nil {
				u.CacheReadTokens = resp.Usage.PromptTokensDetails.CachedTokens
			}
			if resp.Usage.CompletionTokensDetails != nil {
				u.ThinkingTokens = resp.Usage.CompletionTokensDetails.ReasoningTokens
			}
			d.mu.Lock()
			if st := d.sessions[convID]; st != nil && st.turnGen == turnGen {
				st.usage.Add(u)
			}
			d.mu.Unlock()
		}

		if len(resp.Choices) == 0 {
			finishErr(errors.New("vertexmaas: chat completion returned no choices"))
			return
		}

		asstMsg := resp.Choices[0].Message
		if asstMsg.Role == "" {
			asstMsg.Role = "assistant"
		}
		asstText := extractMessageText(asstMsg.Content)
		messages = append(messages, asstMsg)

		nowStr := time.Now().UTC().Format(time.RFC3339)
		d.mu.Lock()
		st := d.sessions[convID]
		if st == nil || st.turnGen != turnGen || st.killed {
			d.mu.Unlock()
			finishErr(context.Canceled)
			return
		}
		st.messages = append(st.messages, asstMsg)
		if asstMsg.ReasoningContent != "" {
			st.upsertItem(harness.TranscriptItem{
				ID:        fmt.Sprintf("think-%d-%d", turnGen, round),
				Role:      "assistant",
				Kind:      "thinking",
				Text:      asstMsg.ReasoningContent,
				Status:    "completed",
				Timestamp: nowStr,
			})
		}
		if asstText != "" {
			st.upsertItem(harness.TranscriptItem{
				ID:        fmt.Sprintf("asst-%d-%d", turnGen, round),
				Role:      "assistant",
				Kind:      "assistant",
				Text:      asstText,
				Status:    "completed",
				Timestamp: nowStr,
			})
			st.lastReply = asstText
		}
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.mu.Unlock()

		if len(asstMsg.ToolCalls) == 0 {
			finishErr(nil)
			return
		}
		if mcpSess == nil {
			finishErr(errors.New("vertexmaas: model requested tool_calls but MCP session is unavailable"))
			return
		}

		for idx, tc := range asstMsg.ToolCalls {
			toolOut, isErr := d.invokeMCPTool(turnCtx, mcpSess, tc)
			toolStatus := "completed"
			if isErr {
				toolStatus = "error"
			}
			callID := firstNonEmpty(tc.ID, fmt.Sprintf("call-%d-%d-%d", turnGen, round, idx))
			toolMsg := chatMessage{
				Role:       "tool",
				ToolCallID: callID,
				Name:       tc.Function.Name,
				Content:    toolOut,
			}
			messages = append(messages, toolMsg)

			toolNow := time.Now().UTC().Format(time.RFC3339)
			d.mu.Lock()
			st := d.sessions[convID]
			if st == nil || st.turnGen != turnGen || st.killed {
				d.mu.Unlock()
				finishErr(context.Canceled)
				return
			}
			st.messages = append(st.messages, toolMsg)
			st.upsertItem(harness.TranscriptItem{
				ID:        callID,
				Role:      "tool",
				Kind:      "tool_call",
				ToolName:  tc.Function.Name,
				Text:      toolOut,
				Status:    toolStatus,
				Timestamp: toolNow,
			})
			st.updatedAt = toolNow
			d.notifyStateChangedLocked()
			d.mu.Unlock()
		}
	}

	finishErr(fmt.Errorf("vertexmaas: exceeded max tool loop rounds (%d) in turn %s", maxRounds, turnID))
}

func (d *Driver) maxToolRounds() int {
	if d.cfg.Options != nil {
		switch v := d.cfg.Options["max_tool_rounds"].(type) {
		case int:
			if v > 0 {
				return v
			}
		case int64:
			if v > 0 {
				return int(v)
			}
		}
	}
	if raw := envVal(d.cfg, "NECTERE_VERTEX_MAAS_MAX_TOOL_ROUNDS"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return defaultMaxToolRounds
}

// WaitForConversationFullyIdle blocks event-driven until cascadeID becomes idle
// (or errors when returnOnError=true).
func (d *Driver) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, returnOnError bool) (bool, error) {
	if err := d.liveReady(); err != nil {
		return false, err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return false, errors.New("vertexmaas: cascadeId is required")
	}

	for {
		d.mu.Lock()
		if d.closed.Load() {
			d.mu.Unlock()
			return false, ErrClosed
		}
		st := d.sessions[convID]
		ch := d.stateCh
		idle := st == nil || !st.running || (returnOnError && st.lastError != "")
		d.mu.Unlock()

		if idle {
			return false, nil
		}

		select {
		case <-ch:
		case <-d.closedCh:
			return false, ErrClosed
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

// GetAllCascadeTrajectories returns tracked Vertex MaaS session summaries.
func (d *Driver) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	if err := d.liveReady(); err != nil {
		return nil, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(d.sessions))
	for cid, st := range d.sessions {
		out[cid] = st.toSummary()
	}
	return out, nil
}

// GetAllCascadeTrajectoriesFresh implements lsclient.FreshTrajectoriesProvider.
func (d *Driver) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return d.GetAllCascadeTrajectories(ctx)
}

// GetCascadeTrajectory returns the normalized trajectory snapshot for cascadeID.
func (d *Driver) GetCascadeTrajectory(ctx context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error) {
	if err := d.liveReady(); err != nil {
		return nil, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return nil, errors.New("vertexmaas: cascadeId is required")
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.sessions[convID]
	if !ok {
		return nil, fmt.Errorf("vertexmaas: session %q not found", convID)
	}
	return &lsclient.TrajectorySnapshot{
		CascadeID:    st.id,
		TrajectoryID: st.activeTurnID,
		Status:       st.status,
		LastReply:    st.lastReply,
		LastError:    st.lastError,
		StepCount:    int32(max(st.stepCount, uint32(len(st.items)))),
	}, nil
}

// HandleAskQuestion returns an error when no interactive question step is pending.
func (d *Driver) HandleAskQuestion(_ context.Context, cascadeID, _ string, stepIndex uint32, _ []lsclient.AskQuestionEntry) error {
	if err := d.liveReady(); err != nil {
		return err
	}
	return fmt.Errorf("vertexmaas: pending user-input request step %d not found for %q", stepIndex, strings.TrimSpace(cascadeID))
}

// HandlePermission returns an error when no interactive permission step is pending.
func (d *Driver) HandlePermission(_ context.Context, cascadeID, _ string, stepIndex uint32, _ bool, _, _ string) error {
	if err := d.liveReady(); err != nil {
		return err
	}
	return fmt.Errorf("vertexmaas: pending permission request step %d not found for %q", stepIndex, strings.TrimSpace(cascadeID))
}

// CancelCascadeInvocation cancels any running turn for cascadeID.
func (d *Driver) CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) error {
	if err := d.liveReady(); err != nil {
		return err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return errors.New("vertexmaas: cascadeId is required")
	}

	d.mu.Lock()
	st := d.getOrCreateSessionLocked(convID)
	cancel := st.activeCancel
	st.running = false
	st.killed = killBackgroundTasks
	st.status = "CASCADE_RUN_STATUS_IDLE"
	st.activeCancel = nil
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)
	d.notifyStateChangedLocked()
	d.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	return nil
}

// GetCascadeTokenUsage returns aggregated token counters for cascadeID.
func (d *Driver) GetCascadeTokenUsage(_ context.Context, cascadeID string) (*lsclient.TokenUsage, error) {
	if err := d.liveReady(); err != nil {
		return nil, err
	}
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return &lsclient.TokenUsage{}, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if st, ok := d.sessions[convID]; ok {
		cp := st.usage
		return &cp, nil
	}
	return &lsclient.TokenUsage{}, nil
}

// GetTranscript implements harness.TranscriptProvider.
func (d *Driver) GetTranscript(ctx context.Context, conversationID string) (*harness.Transcript, error) {
	return d.getTranscript(ctx, conversationID, 0)
}

// GetTranscriptTail implements harness.TailTranscriptProvider.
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
		return nil, errors.New("vertexmaas: conversation_id is required")
	}
	if convID == "." || convID == ".." || strings.ContainsAny(convID, "/\\\x00") {
		return nil, fmt.Errorf("vertexmaas: invalid conversation_id %q", conversationID)
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.sessions[convID]
	if !ok {
		return nil, fmt.Errorf("vertexmaas: transcript for %q: %w", convID, os.ErrNotExist)
	}
	items := slices.Clone(st.items)
	if limit > 0 && len(items) > limit {
		items = slices.Clone(items[len(items)-limit:])
	}
	if items == nil {
		items = []harness.TranscriptItem{}
	}
	return &harness.Transcript{
		ConversationID: convID,
		Driver:         harness.HostVertexMaaS,
		Title:          st.title,
		Status:         firstNonEmpty(st.status, "recorded"),
		UpdatedAt:      st.updatedAt,
		Items:          items,
	}, nil
}

// --- OpenAI-Compatible Vertex MaaS HTTP Transport ---

type chatToolFunction struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters,omitempty"`
}

type chatTool struct {
	Type     string           `json:"type"`
	Function chatToolFunction `json:"function"`
}

type chatToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type chatMessage struct {
	Role             string         `json:"role"`
	Content          any            `json:"content,omitempty"`
	ReasoningContent string         `json:"reasoning_content,omitempty"`
	Name             string         `json:"name,omitempty"`
	ToolCalls        []chatToolCall `json:"tool_calls,omitempty"`
	ToolCallID       string         `json:"tool_call_id,omitempty"`
}

type chatCompletionReq struct {
	Model      string        `json:"model"`
	Messages   []chatMessage `json:"messages"`
	Tools      []chatTool    `json:"tools,omitempty"`
	ToolChoice any           `json:"tool_choice,omitempty"`
}

type chatCompletionResp struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Index        int         `json:"index"`
		FinishReason string      `json:"finish_reason"`
		Message      chatMessage `json:"message"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens        int64 `json:"prompt_tokens"`
		CompletionTokens    int64 `json:"completion_tokens"`
		PromptTokensDetails *struct {
			CachedTokens int64 `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
		CompletionTokensDetails *struct {
			ReasoningTokens int64 `json:"reasoning_tokens"`
		} `json:"completion_tokens_details"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    any    `json:"code"`
	} `json:"error"`
}

func chatCompletionsURL(base string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(base), "/")
	if strings.HasSuffix(trimmed, "/chat/completions") {
		return trimmed
	}
	return trimmed + "/chat/completions"
}

func modelsEndpointURL(base string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(base), "/")
	if strings.HasSuffix(trimmed, "/chat/completions") {
		return strings.TrimSuffix(trimmed, "/chat/completions") + "/models"
	}
	if strings.HasSuffix(trimmed, "/models") {
		return trimmed
	}
	return trimmed + "/models"
}

func (d *Driver) callChatCompletions(ctx context.Context, model string, messages []chatMessage, tools []chatTool) (*chatCompletionResp, error) {
	reqBody := chatCompletionReq{
		Model:    model,
		Messages: messages,
	}
	if len(tools) > 0 {
		reqBody.Tools = tools
		reqBody.ToolChoice = "auto"
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("vertexmaas: marshal chat completion request: %w", err)
	}

	targetURL := chatCompletionsURL(d.endpoint)
	body, status, err := d.doVertexRequest(ctx, http.MethodPost, targetURL, payload)
	if err != nil {
		return nil, err
	}
	if status == http.StatusTooManyRequests {
		d.notifyRateLimit("chat/completions")
		return nil, fmt.Errorf("vertexmaas: chat/completions HTTP 429: %s", strings.TrimSpace(string(body)))
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("vertexmaas: chat/completions HTTP %d: %s", status, strings.TrimSpace(string(body)))
	}
	var resp chatCompletionResp
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("vertexmaas: decode chat completion response: %w", err)
	}
	if resp.Error != nil && strings.TrimSpace(resp.Error.Message) != "" {
		return nil, fmt.Errorf("vertexmaas: api error (%s): %s", resp.Error.Type, resp.Error.Message)
	}
	return &resp, nil
}

func (d *Driver) doVertexGET(ctx context.Context, targetURL string) ([]byte, int, error) {
	return d.doVertexRequest(ctx, http.MethodGet, targetURL, nil)
}

func (d *Driver) doVertexRequest(ctx context.Context, method, targetURL string, payload []byte) ([]byte, int, error) {
	for attempt := 0; attempt < 2; attempt++ {
		tok, err := d.tokenSource.Token(ctx)
		if err != nil {
			return nil, 0, err
		}
		var bodyReader io.Reader
		if len(payload) > 0 {
			bodyReader = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(ctx, method, targetURL, bodyReader)
		if err != nil {
			return nil, 0, err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		if len(payload) > 0 {
			req.Header.Set("Content-Type", "application/json")
		}
		if d.quotaProject != "" {
			req.Header.Set("X-Goog-User-Project", d.quotaProject)
		}

		resp, err := d.httpClient.Do(req)
		if err != nil {
			return nil, 0, fmt.Errorf("vertexmaas: HTTP %s %s: %w", method, sanitizeEndpointURL(targetURL), err)
		}
		respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxHTTPResponseBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, resp.StatusCode, readErr
		}

		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			if inv, ok := d.tokenSource.(InvalidatableTokenSource); ok {
				inv.Invalidate()
				continue
			}
		}
		return respBody, resp.StatusCode, nil
	}
	return nil, http.StatusUnauthorized, errors.New("vertexmaas: unauthorized after token refresh")
}

func extractMessageText(content any) string {
	switch v := content.(type) {
	case nil:
		return ""
	case string:
		return v
	case []any:
		var parts []string
		for _, el := range v {
			m, ok := el.(map[string]any)
			if !ok {
				continue
			}
			if t, ok := m["text"].(string); ok && t != "" {
				parts = append(parts, t)
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

// --- Streamable HTTP /mcp ExecAuth Client ---

type mcpHTTPSession struct {
	driver     *Driver
	url        string
	sessionID  string
	execToken  string
	authToken  string
	hmacKey    string
	swarmID    string
	memberName string
	nextID     atomic.Int64
}

func (d *Driver) resolveExecToken(convID string) string {
	if d.cfg.ExecTokenResolver != nil {
		if tok := strings.TrimSpace(d.cfg.ExecTokenResolver(convID)); tok != "" {
			return tok
		}
	}
	if d.cfg.Options != nil {
		if m, ok := d.cfg.Options["exec_tokens"].(map[string]string); ok {
			if tok := strings.TrimSpace(m[convID]); tok != "" {
				return tok
			}
		}
		if tok := optionStr(d.cfg.Options, "exec_token"); tok != "" {
			return tok
		}
	}
	return envVal(d.cfg, "NECTERE_EXEC_TOKEN")
}

func (d *Driver) openMCPSession(ctx context.Context, mcpURL, execToken, swarmID, memberName string) (*mcpHTTPSession, []chatTool, error) {
	sess := &mcpHTTPSession{
		driver:     d,
		url:        mcpURL,
		execToken:  strings.TrimSpace(execToken),
		authToken:  strings.TrimSpace(d.cfg.AuthToken),
		hmacKey:    optionStr(d.cfg.Options, "hmac_key"),
		swarmID:    swarmID,
		memberName: memberName,
	}

	initRes, err := sess.rpcCall(ctx, "initialize", map[string]any{
		"protocolVersion": mcpProtocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo": map[string]any{
			"name":    "nectere-vertexmaas",
			"version": "1.0.0",
		},
	})
	if err != nil {
		return nil, nil, err
	}
	_ = initRes
	_ = sess.rpcNotify(ctx, "notifications/initialized")

	listRaw, err := sess.rpcCall(ctx, "tools/list", map[string]any{})
	if err != nil {
		sess.close()
		return nil, nil, err
	}
	var listRes struct {
		Tools []struct {
			Name        string         `json:"name"`
			Description string         `json:"description"`
			InputSchema map[string]any `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(listRaw, &listRes); err != nil {
		sess.close()
		return nil, nil, fmt.Errorf("decode MCP tools/list: %w", err)
	}

	tools := make([]chatTool, 0, len(listRes.Tools))
	for _, t := range listRes.Tools {
		if strings.TrimSpace(t.Name) == "" {
			continue
		}
		schema := t.InputSchema
		if len(schema) == 0 {
			schema = map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			}
		}
		tools = append(tools, chatTool{
			Type: "function",
			Function: chatToolFunction{
				Name:        t.Name,
				Description: t.Description,
				Parameters:  schema,
			},
		})
	}
	return sess, tools, nil
}

func (s *mcpHTTPSession) applyAuthHeaders(req *http.Request) {
	if s.execToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.execToken)
		req.Header.Set("X-Nectere-Exec-Token", s.execToken)
		return
	}
	if s.authToken != "" {
		req.Header.Set("X-Sidecar-Token", s.authToken)
		if s.swarmID != "" && s.memberName != "" {
			signKey := firstNonEmpty(s.hmacKey, s.authToken)
			req.Header.Set("X-Nectere-Swarm-ID", s.swarmID)
			req.Header.Set("X-Nectere-Member", s.memberName)
			req.Header.Set("X-Nectere-Member-Sig", activeconv.SignCaller(signKey, s.swarmID+":"+s.memberName, 0, "mcp_member_header"))
		}
	}
}

func (s *mcpHTTPSession) rpcNotify(ctx context.Context, method string) error {
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if s.sessionID != "" {
		req.Header.Set(mcpSessionHeader, s.sessionID)
	}
	s.applyAuthHeaders(req)
	resp, err := s.driver.mcpClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

func (s *mcpHTTPSession) rpcCall(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := s.nextID.Add(1)
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if s.sessionID != "" {
		req.Header.Set(mcpSessionHeader, s.sessionID)
	}
	s.applyAuthHeaders(req)

	resp, err := s.driver.mcpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if sid := strings.TrimSpace(resp.Header.Get(mcpSessionHeader)); sid != "" && s.sessionID == "" {
		s.sessionID = sid
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxHTTPResponseBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("MCP %s HTTP %d: %s", method, resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	jsonPayload := extractMCPRPCJSON(resp.Header.Get("Content-Type"), raw)
	var rpcResp struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(jsonPayload, &rpcResp); err != nil {
		return nil, fmt.Errorf("decode MCP %s response: %w", method, err)
	}
	if rpcResp.Error != nil {
		return nil, fmt.Errorf("MCP %s RPC error %d: %s", method, rpcResp.Error.Code, rpcResp.Error.Message)
	}
	return rpcResp.Result, nil
}

func (s *mcpHTTPSession) close() {
	if s == nil || s.sessionID == "" || s.driver == nil || s.driver.mcpClient == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, s.url, nil)
	if err != nil {
		return
	}
	req.Header.Set(mcpSessionHeader, s.sessionID)
	s.applyAuthHeaders(req)
	resp, err := s.driver.mcpClient.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
}

func extractMCPRPCJSON(contentType string, raw []byte) []byte {
	if !strings.Contains(strings.ToLower(contentType), "text/event-stream") {
		return bytes.TrimSpace(raw)
	}
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 4096), maxHTTPResponseBytes)
	var dataLines []string
	for sc.Scan() {
		line := sc.Text()
		if after, ok := strings.CutPrefix(line, "data:"); ok {
			dataLines = append(dataLines, strings.TrimSpace(after))
		}
	}
	if len(dataLines) > 0 {
		return []byte(strings.Join(dataLines, "\n"))
	}
	return bytes.TrimSpace(raw)
}

func (d *Driver) invokeMCPTool(ctx context.Context, sess *mcpHTTPSession, tc chatToolCall) (string, bool) {
	args := map[string]any{}
	if trimmed := strings.TrimSpace(tc.Function.Arguments); trimmed != "" {
		if err := json.Unmarshal([]byte(trimmed), &args); err != nil {
			return fmt.Sprintf(`{"isError":true,"error":"invalid tool arguments JSON: %s"}`, err.Error()), true
		}
	}
	resRaw, err := sess.rpcCall(ctx, "tools/call", map[string]any{
		"name":      tc.Function.Name,
		"arguments": args,
	})
	if err != nil {
		errPayload, _ := json.Marshal(map[string]any{
			"isError": true,
			"error":   err.Error(),
		})
		return string(errPayload), true
	}
	var callRes struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if json.Unmarshal(resRaw, &callRes) == nil && len(callRes.Content) > 0 {
		var texts []string
		for _, blk := range callRes.Content {
			if blk.Text != "" {
				texts = append(texts, blk.Text)
			}
		}
		if len(texts) > 0 {
			return strings.Join(texts, "\n"), callRes.IsError
		}
	}
	return strings.TrimSpace(string(resRaw)), callRes.IsError
}

// --- Session Helpers & Agent Prompt/Permission Resolution ---

func (d *Driver) getOrCreateSessionLocked(sessionID string) *sessionState {
	if d.sessions == nil {
		d.sessions = make(map[string]*sessionState)
	}
	st, ok := d.sessions[sessionID]
	if !ok {
		st = &sessionState{
			id:        sessionID,
			status:    "CASCADE_RUN_STATUS_IDLE",
			itemIndex: make(map[string]int),
		}
		d.sessions[sessionID] = st
	}
	return st
}

func (d *Driver) notifyStateChangedLocked() {
	if d.stateCh != nil {
		close(d.stateCh)
	}
	d.stateCh = make(chan struct{})
}

func (st *sessionState) upsertItem(item harness.TranscriptItem) {
	if item.ID == "" {
		item.ID = "item-" + strconv.Itoa(len(st.items)+1)
	}
	if idx, ok := st.itemIndex[item.ID]; ok && idx >= 0 && idx < len(st.items) {
		prev := st.items[idx]
		if item.Role == "" {
			item.Role = prev.Role
		}
		if item.Kind == "" {
			item.Kind = prev.Kind
		}
		if item.Text == "" {
			item.Text = prev.Text
		}
		if item.ToolName == "" {
			item.ToolName = prev.ToolName
		}
		if item.Status == "" {
			item.Status = prev.Status
		}
		if item.Timestamp == "" {
			item.Timestamp = prev.Timestamp
		}
		st.items[idx] = item
		return
	}
	st.itemIndex[item.ID] = len(st.items)
	st.items = append(st.items, item)
	st.stepCount = max(st.stepCount, uint32(len(st.items)))
}

func (st *sessionState) toSummary() lsclient.TrajectorySummary {
	return lsclient.TrajectorySummary{
		CascadeID:            st.id,
		TrajectoryID:         st.activeTurnID,
		Status:               st.status,
		ParentConversationID: st.parentID,
		RootConversationID:   firstNonEmpty(st.rootID, st.parentID),
		StepCount:            max(st.stepCount, uint32(len(st.items))),
		NotFullyIdle:         st.running,
		Killed:               st.killed,
	}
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
	return ""
}

func (d *Driver) isAgentReadOnly(agentName string, tags []string) bool {
	switch strings.ToLower(strings.TrimSpace(d.cfg.ApprovalPolicy)) {
	case "strict", "plan", "read-only", "readonly":
		return true
	}
	for _, tag := range tags {
		low := strings.ToLower(strings.TrimSpace(tag))
		if low == "read_only" || low == "readonly" || low == "role:verifier" {
			return true
		}
	}
	low := strings.ToLower(strings.TrimSpace(agentName))
	for _, kw := range []string{"verifier", "witness", "auditor", "mediator", "councilor", "guardian", "scout", "readonly", "read-only"} {
		if strings.Contains(low, kw) {
			return true
		}
	}
	return false
}

func readMarkdownBody(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	norm := strings.ReplaceAll(strings.TrimPrefix(string(raw), "\xef\xbb\xbf"), "\r\n", "\n")
	if !strings.HasPrefix(norm, "---\n") {
		return strings.TrimSpace(norm)
	}
	rest := norm[len("---\n"):]
	if endIdx := strings.Index(rest, "\n---\n"); endIdx >= 0 {
		return strings.TrimSpace(rest[endIdx+len("\n---\n"):])
	}
	return ""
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

func parseSwarmMemberTags(tags []string) (swarmID, memberName string) {
	for _, raw := range tags {
		t := strings.TrimSpace(raw)
		if id, ok := strings.CutPrefix(t, "nexum-swarm:"); ok {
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

func normalizeCtx(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}
