package vertexmaas

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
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
	_ harness.ContextCapabilitiesProvider = (*Driver)(nil)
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

	ceConfig  ContextElasticConfig
	ceRollout *contextelastic.RolloutController
}

type sessionState struct {
	fariScope        string
	remoteOnly       bool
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
	turnTracker  *harness.TurnStreamTracker
	ce           *sessionContextState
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
	_ = d.initContextElastic(false)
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
	if _, err := resolveContextElasticConfig(ContextElasticConfig{}, cfg); err != nil {
		return nil, err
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
		type cancelTarget struct {
			convID     string
			swarmID    string
			memberName string
			turnID     string
			tracker    *harness.TurnStreamTracker
			cancel     context.CancelFunc
		}
		d.mu.Lock()
		targets := make([]cancelTarget, 0, len(d.sessions))
		for _, st := range d.sessions {
			wasRunning := st.running
			st.running = false
			st.status = "CASCADE_RUN_STATUS_IDLE"
			cancel := st.activeCancel
			st.activeCancel = nil
			if wasRunning || cancel != nil {
				targets = append(targets, cancelTarget{
					convID:     st.id,
					swarmID:    st.swarmID,
					memberName: st.memberName,
					turnID:     st.activeTurnID,
					tracker:    st.turnTracker,
					cancel:     cancel,
				})
			}
		}
		d.notifyStateChangedLocked()
		d.mu.Unlock()

		for _, tgt := range targets {
			if tgt.cancel != nil {
				tgt.cancel()
			}
			if tgt.tracker != nil && tgt.tracker.MarkTerminal() {
				d.emitTurnEvent(harness.DriverTurnEvent{
					Host:           harness.HostVertexMaaS,
					ConversationID: tgt.convID,
					SwarmID:        tgt.swarmID,
					MemberName:     tgt.memberName,
					TurnID:         tgt.turnID,
					Kind:           harness.TurnEventCanceled,
				})
			}
		}
		d.wg.Wait()
	}
	return nil
}

func (d *Driver) emitTurnEvent(ev harness.DriverTurnEvent) {
	if d == nil || d.cfg.TurnObserver == nil {
		return
	}
	if ev.Host == "" {
		ev.Host = harness.HostVertexMaaS
	}
	harness.EmitTurnEvent(d.cfg.TurnObserver, ev)
}

func classifyVertexError(err error, defaultClass string) (kind, errClass, signal string) {
	if err == nil {
		return harness.TurnEventError, defaultClass, ""
	}
	low := strings.ToLower(strings.TrimSpace(err.Error()))
	switch {
	case strings.Contains(low, "429") || strings.Contains(low, "rate limit") || strings.Contains(low, "too many requests") || strings.Contains(low, "quota") || strings.Contains(low, "resource_exhausted"):
		return harness.TurnEventRateLimit, "rate_limit", "quota_exhausted"
	case strings.Contains(low, "out of memory") || strings.Contains(low, "oom"):
		return harness.TurnEventError, "oom", "oom"
	case strings.Contains(low, "permission denied") || strings.Contains(low, "unauthorized") || strings.Contains(low, "forbidden") || strings.Contains(low, "401") || strings.Contains(low, "403"):
		return harness.TurnEventError, "permission_denied", "permission_denied"
	case strings.Contains(low, "zdr"):
		return harness.TurnEventError, "zdr_denied", "permission_denied"
	case strings.Contains(low, "deadline exceeded") || strings.Contains(low, "timed out") || strings.Contains(low, "timeout"):
		return harness.TurnEventError, "timeout", ""
	case strings.Contains(low, "mcp"):
		return harness.TurnEventError, "mcp_error", ""
	default:
		if defaultClass == "" {
			defaultClass = "vertexmaas_error"
		}
		return harness.TurnEventError, defaultClass, ""
	}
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
