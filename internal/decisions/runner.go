package decisions

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

// Config configures ShadowRunner, Transport, and SQLite Store behavior.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type Config struct {
	Transport                Transport
	FallbackDecider          FallbackDecider
	Store                    *Store
	ActiveHooks              []string
	Mode                     string
	Model                    string
	FallbackModel            string
	ABModel                  string
	QuotaBucket              string
	TransportKind            string
	LocalProxyURL            string
	StubbyBin                string
	StubbyTarget             string
	HTTPBaseURL              string
	HTTPAPIKey               string
	HTTPBearerToken          string
	DBPath                   string
	ABSampleRate             float64
	MaxQPS                   float64
	DAGReflexMinConf         float64
	DissentRejectMinConf     float64
	CostRouterMinAccuracyPct float64
	CallTimeout              time.Duration
	CostRouterTimeout        time.Duration
	CostRouterGateWindow     time.Duration
	CircuitBreakerCooldown   time.Duration
	MaxConcurrency           int
	QueueCap                 int
	CircuitBreakerFailures   int
	CostRouterGateMinSamples int
	ActiveHooksSet           bool
	CostRouterGateDisabled   bool
}

// DefaultConfig returns defaults for ShadowRunner seeded from the active ModelProfile.
// Public installs default to ModeOff with empty proxy, Stubby target, and quota bucket so
// nothing is probed unless explicitly configured via profile or environment variables.
func DefaultConfig(dataDir string) Config {
	prof := modelprofile.Active()
	return Config{
		Mode:                     normalizeMode(prof.DecisionsDefaultMode),
		Model:                    DefaultModel,
		FallbackModel:            FallbackModel,
		ABModel:                  DefaultABModel,
		ABSampleRate:             DefaultABSampleRate,
		QuotaBucket:              prof.DecisionsQuotaBucket,
		TransportKind:            TransportAuto,
		LocalProxyURL:            prof.DecisionsLocalProxyURL,
		StubbyBin:                "stubby",
		StubbyTarget:             prof.DecisionsStubbyTarget,
		HTTPBaseURL:              DefaultHTTPBaseURL,
		DBPath:                   ResolveShadowDBPath(dataDir),
		// Q7: dag_reflex, branch_prune, wake_router, and external cost_router are
		// retired from default active hooks (task_start_router handles start routing
		// natively). Explicit NECTERE_JEV_ACTIVE_HOOKS can still opt hooks in.
		ActiveHooks:              nil,
		ActiveHooksSet:           true,
		MaxQPS:                   DefaultMaxQPS,
		DAGReflexMinConf:         DefaultDAGReflexMinConf,
		DissentRejectMinConf:     DefaultDissentRejectMinConf,
		CostRouterMinAccuracyPct: DefaultCostRouterMinAccuracyPct,
		MaxConcurrency:           DefaultMaxConcurrency,
		QueueCap:                 DefaultQueueCap,
		CallTimeout:              DefaultCallTimeout,
		CostRouterTimeout:        DefaultCostRouterTimeout,
		CostRouterGateWindow:     DefaultCostRouterGateWindow,
		CostRouterGateMinSamples: DefaultCostRouterMinSamples,
		CircuitBreakerFailures:   DefaultCircuitBreakerFailures,
		CircuitBreakerCooldown:   DefaultCircuitBreakerCooldown,
	}
}

func firstNonEmptyEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func normalizeMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ModeShadow, "on", "true", "1", "yes":
		return ModeShadow
	case "", ModeOff, "disabled", "false", "0", "no", "none":
		return ModeOff
	default:
		return ModeOff
	}
}

// ConfigFromEnv populates Config from NECTERE_JEV_* / NECTERE_DECISIONS_* environment variables.
func ConfigFromEnv(dataDir string) Config {
	cfg := DefaultConfig(dataDir)
	parseF64 := func(keys ...string) (float64, bool) {
		v := firstNonEmptyEnv(keys...)
		if v == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(v, 64)
		return f, err == nil
	}
	parseI64 := func(keys ...string) (int64, bool) {
		v := firstNonEmptyEnv(keys...)
		if v == "" {
			return 0, false
		}
		n, err := strconv.Atoi(v)
		return int64(n), err == nil
	}
	if rawMode := firstNonEmptyEnv("NECTERE_JEV_MODE", "NECTERE_DECISIONS_MODE"); rawMode != "" {
		cfg.Mode = normalizeMode(rawMode)
	}
	for _, kv := range []struct {
		dst  *string
		keys []string
	}{
		{&cfg.Model, []string{"NECTERE_JEV_MODEL", "NECTERE_DECISIONS_MODEL"}},
		{&cfg.FallbackModel, []string{"NECTERE_JEV_FALLBACK_MODEL", "NECTERE_DECISIONS_FALLBACK_MODEL"}},
		{&cfg.ABModel, []string{"NECTERE_JEV_AB_MODEL", "NECTERE_DECISIONS_AB_MODEL"}},
		{&cfg.QuotaBucket, []string{"NECTERE_JEV_QUOTA_BUCKET", "NECTERE_DECISIONS_QUOTA_BUCKET"}},
		{&cfg.StubbyBin, []string{"NECTERE_JEV_STUBBY_BIN", "NECTERE_DECISIONS_STUBBY_BIN"}},
		{&cfg.StubbyTarget, []string{"NECTERE_JEV_STUBBY_TARGET", "NECTERE_DECISIONS_TARGET"}},
		{&cfg.HTTPAPIKey, []string{"NECTERE_JEV_API_KEY", "NECTERE_DECISIONS_API_KEY", "GEMINI_API_KEY"}},
		{&cfg.HTTPBearerToken, []string{"NECTERE_JEV_BEARER_TOKEN", "NECTERE_DECISIONS_BEARER_TOKEN"}},
	} {
		if v := firstNonEmptyEnv(kv.keys...); v != "" {
			*kv.dst = v
		}
	}
	if v := firstNonEmptyEnv("NECTERE_JEV_LOCAL_PROXY_URL", "NECTERE_DECISIONS_LOCAL_PROXY_URL"); v != "" {
		if dis, _ := TryF5IsDisabledEnvToken(decFariNorm(v, 32)); dis {
			cfg.LocalProxyURL = ""
		} else {
			cfg.LocalProxyURL = v
		}
	}
	rawTransport := firstNonEmptyEnv("NECTERE_JEV_TRANSPORT", "NECTERE_DECISIONS_TRANSPORT")
	if v := firstNonEmptyEnv("NECTERE_JEV_HTTP_URL", "NECTERE_DECISIONS_HTTP_URL"); v != "" {
		cfg.HTTPBaseURL = v
	}
	if rawTransport != "" || cfg.HTTPBaseURL != "" {
		if tk, err := TryF5ResolveTransportKind(decFariNorm(rawTransport, 32), cfg.HTTPBaseURL != ""); err == nil {
			cfg.TransportKind = tk
		}
	}
	if v := firstNonEmptyEnv(EnvActiveHooks, "NECTERE_DECISIONS_ACTIVE_HOOKS"); v != "" {
		cfg.ActiveHooksSet = true
		low := strings.ToLower(v)
		if dis, _ := TryF5IsDisabledEnvToken(decFariNorm(low, 32)); dis || low == ModeShadow {
			cfg.ActiveHooks = nil
		} else {
			var hooks []string
			for _, part := range strings.Split(low, ",") {
				if h := strings.TrimSpace(part); h != "" {
					hooks = append(hooks, h)
				}
			}
			cfg.ActiveHooks = hooks
		}
	}
	if v := firstNonEmptyEnv("NECTERE_JEV_DB_PATH", "NECTERE_DECISIONS_DB_PATH"); v != "" {
		cfg.DBPath = ResolveShadowDBPath(v)
	}
	abR, hasAB := parseF64("NECTERE_JEV_AB_RATE", "NECTERE_DECISIONS_AB_RATE")
	qps, hasQPS := parseF64("NECTERE_JEV_MAX_QPS", "NECTERE_DECISIONS_MAX_QPS")
	conc, hasConc := parseI64("NECTERE_JEV_MAX_CONCURRENCY", "NECTERE_DECISIONS_MAX_CONCURRENCY")
	qcap, hasQCap := parseI64("NECTERE_JEV_QUEUE_CAP", "NECTERE_DECISIONS_QUEUE_CAP")
	tms, hasTms := parseI64("NECTERE_JEV_TIMEOUT_MS", "NECTERE_DECISIONS_TIMEOUT_MS")
	crtms, hasCRTms := parseI64("NECTERE_JEV_COST_ROUTER_TIMEOUT_MS", "NECTERE_DECISIONS_COST_ROUTER_TIMEOUT_MS")
	dagC, hasDagC := parseF64(EnvDAGReflexMinConf, "NECTERE_DECISIONS_DAG_REFLEX_MIN_CONF")
	disC, hasDisC := parseF64(EnvDissentRejectMinConf, "NECTERE_DECISIONS_DISSENT_REJECT_MIN_CONF")
	crAcc, hasCRAcc := parseF64(EnvCostRouterMinAccuracyPct)
	crWin, hasCRWin := parseF64(EnvCostRouterGateWindowHours)
	crMin, hasCRMin := parseI64(EnvCostRouterGateMinSamples)
	cbF, hasCBF := parseI64("NECTERE_JEV_CB_FAILURES", "NECTERE_DECISIONS_CB_FAILURES")
	cbC, hasCBC := parseI64("NECTERE_JEV_CB_COOLDOWN_MS", "NECTERE_DECISIONS_CB_COOLDOWN_MS")
	if sc, err := TryF5ResolveRunnerEnvScalars(F5RunnerEnvScalarsIn{
		DefAbRate: cfg.ABSampleRate, HasAbRate: hasAB, AbRate: abR, DefMaxQps: cfg.MaxQPS, HasMaxQps: hasQPS, MaxQps: qps,
		DefMaxConc: int64(cfg.MaxConcurrency), HasMaxConc: hasConc, MaxConc: conc, DefQueueCap: int64(cfg.QueueCap), HasQueueCap: hasQCap, QueueCap: qcap,
		DefTimeoutMs: cfg.CallTimeout.Milliseconds(), HasTimeoutMs: hasTms, TimeoutMs: tms,
		DefCrTimeoutMs: cfg.CostRouterTimeout.Milliseconds(), HasCrTimeoutMs: hasCRTms, CrTimeoutMs: crtms,
		DefDagMinConf: cfg.DAGReflexMinConf, HasDagMinConf: hasDagC, DagMinConf: dagC,
		DefDissentMinConf: cfg.DissentRejectMinConf, HasDissentMinConf: hasDisC, DissentMinConf: disC,
		DefCrMinAcc: cfg.CostRouterMinAccuracyPct, HasCrMinAcc: hasCRAcc, CrMinAcc: crAcc,
		DefCrWindowHr: cfg.CostRouterGateWindow.Hours(), HasCrWindowHr: hasCRWin, CrWindowHr: crWin,
		DefCrMinSamples: int64(cfg.CostRouterGateMinSamples), HasCrMinSamples: hasCRMin, CrMinSamples: crMin,
		DefCbFailures: int64(cfg.CircuitBreakerFailures), HasCbFailures: hasCBF, CbFailures: cbF,
		DefCbCooldownMs: cfg.CircuitBreakerCooldown.Milliseconds(), HasCbCooldownMs: hasCBC, CbCooldownMs: cbC,
	}); err == nil {
		cfg.ABSampleRate, cfg.MaxQPS = sc.AbRate, sc.MaxQps
		cfg.MaxConcurrency, cfg.QueueCap = int(sc.MaxConc), int(sc.QueueCap)
		cfg.CallTimeout, cfg.CostRouterTimeout = time.Duration(sc.TimeoutMs)*time.Millisecond, time.Duration(sc.CrTimeoutMs)*time.Millisecond
		cfg.DAGReflexMinConf, cfg.DissentRejectMinConf = sc.DagMinConf, sc.DissentMinConf
		cfg.CostRouterMinAccuracyPct, cfg.CostRouterGateDisabled = sc.CrMinAcc, sc.CrGateDisabled
		cfg.CostRouterGateWindow = time.Duration(sc.CrWindowHr * float64(time.Hour))
		cfg.CostRouterGateMinSamples, cfg.CircuitBreakerFailures = int(sc.CrMinSamples), int(sc.CbFailures)
		cfg.CircuitBreakerCooldown = time.Duration(sc.CbCooldownMs) * time.Millisecond
	}
	return cfg
}

// ErrShadowRunnerClosed is returned when operations target a closed ShadowRunner.
var ErrShadowRunnerClosed = errors.New("decisions: shadow runner closed")

// RunnerStats snapshots live ShadowRunner queue and execution counters.
type RunnerStats struct {
	Enqueued         uint64 `json:"enqueued"`
	Dropped          uint64 `json:"dropped"`
	Completed        uint64 `json:"completed"`
	Errors           uint64 `json:"errors"`
	Fallbacks        uint64 `json:"fallbacks"`
	ABSampled        uint64 `json:"ab_sampled"`
	OutcomesRecorded uint64 `json:"outcomes_recorded"`
	OutcomesDropped  uint64 `json:"outcomes_dropped"`
	QueueDepth       int    `json:"queue_depth"`
	QueueCap         int    `json:"queue_cap"`
	InFlight         int64  `json:"in_flight"`
}

// ShadowRunner executes bounded, rate-limited, fail-open asynchronous shadow
// decision evaluations and persists observations & outcomes to SQLite WAL.
// Pointer-containing fields are grouped first to minimize GC ptrdata.
type ShadowRunner struct {
	transport                 Transport
	fallbackDecider           FallbackDecider
	store                     *Store
	activeHooks               map[string]bool
	queue                     chan queuedShadowRequest
	outcomeQueue              chan Outcome
	stopCh                    chan struct{}
	doneNotify                chan struct{}
	baseCtx                   context.Context
	baseCancel                context.CancelFunc
	limiter                   *qpsLimiter
	baseCfg                   *Config
	ownStore                  bool
	ownTransport              bool
	model                     string
	fallbackModel             string
	abModel                   string
	quotaBucket               string
	wg                        sync.WaitGroup
	fallbackMu                sync.RWMutex
	costRouterGateMu          sync.Mutex
	closeOnce                 sync.Once
	abSampleRate              float64
	dagReflexMinConf          float64
	dissentRejectMinConf      float64
	costRouterMinAccPct       float64
	costRouterGateAccPct      float64
	callTimeout               time.Duration
	costRouterTimeout         time.Duration
	costRouterGateWindow      time.Duration
	costRouterGateCheckedAtNs int64
	costRouterGateMinSamples  int
	costRouterGateMatched     int
	costRouterGateDisabled    bool
	costRouterGateOpen        bool
	maxConcurrency            int
	queueCap                  int
	closed                    atomic.Bool
	inFlight                  atomic.Int64
	pendingWork               atomic.Int64
	abSeq                     atomic.Uint64
	idSeq                     atomic.Uint64
	enqueued                  atomic.Uint64
	dropped                   atomic.Uint64
	completed                 atomic.Uint64
	errors                    atomic.Uint64
	fallbacks                 atomic.Uint64
	abSampled                 atomic.Uint64
	outcomesOK                atomic.Uint64
	outcomesDrop              atomic.Uint64
}

type qpsLimiter struct {
	next     time.Time
	mu       sync.Mutex
	interval time.Duration
}

func newQPSLimiter(maxQPS float64) *qpsLimiter {
	if maxQPS <= 0 {
		return nil
	}
	interval := time.Duration(float64(time.Second) / maxQPS)
	if interval <= 0 {
		return nil
	}
	return &qpsLimiter{interval: interval}
}

func (l *qpsLimiter) wait(ctx context.Context) error {
	if l == nil || l.interval <= 0 {
		return nil
	}
	wait := l.reserve(time.Now())
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (l *qpsLimiter) reserve(now time.Time) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.next.IsZero() || !now.Before(l.next) {
		l.next = now.Add(l.interval)
		return 0
	}
	wait := l.next.Sub(now)
	l.next = l.next.Add(l.interval)
	return wait
}

// NewShadowRunnerFromEnv creates and starts a fail-open ShadowRunner using env vars.
// Returns nil when mode=off.
func NewShadowRunnerFromEnv(dataDir string) *ShadowRunner {
	cfg := ConfigFromEnv(dataDir)
	if normalizeMode(cfg.Mode) == ModeOff {
		return nil
	}
	r, err := NewShadowRunner(cfg)
	if err != nil {
		// Fail-open degradation: retry without persistent store if DB/driver unavailable.
		cfg.Store = nil
		cfg.DBPath = ""
		r, err = NewShadowRunner(cfg)
		if err != nil {
			return nil
		}
	}
	return r
}

// NewShadowRunner constructs and starts a bounded ShadowRunner with cfg.
// Returns (nil, nil) unless cfg.Mode enables shadow mode.
func NewShadowRunner(cfg Config) (*ShadowRunner, error) {
	if normalizeMode(cfg.Mode) == ModeOff {
		return nil, nil
	}
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		model = DefaultModel
	}
	fallbackModel := strings.TrimSpace(cfg.FallbackModel)
	if fallbackModel == "" {
		fallbackModel = FallbackModel
	}
	abModel := strings.TrimSpace(cfg.ABModel)
	if abModel == "" {
		abModel = DefaultABModel
	}
	abRate := cfg.ABSampleRate
	if math.IsNaN(abRate) || math.IsInf(abRate, 0) {
		abRate = DefaultABSampleRate
	}
	abRate = max(0.0, min(1.0, abRate))

	quotaBucket := strings.TrimSpace(cfg.QuotaBucket)
	maxQPS := cfg.MaxQPS
	if maxQPS == 0 {
		maxQPS = DefaultMaxQPS
	}
	maxConc := cfg.MaxConcurrency
	if maxConc <= 0 {
		maxConc = DefaultMaxConcurrency
	}
	queueCap := cfg.QueueCap
	if queueCap <= 0 {
		queueCap = DefaultQueueCap
	}
	callTimeout := cfg.CallTimeout
	if callTimeout <= 0 {
		callTimeout = DefaultCallTimeout
	}
	costRouterTimeout := cfg.CostRouterTimeout
	if costRouterTimeout <= 0 {
		costRouterTimeout = DefaultCostRouterTimeout
	}
	if costRouterTimeout > callTimeout {
		costRouterTimeout = callTimeout
	}
	dagReflexMinConf := cfg.DAGReflexMinConf
	if math.IsNaN(dagReflexMinConf) || math.IsInf(dagReflexMinConf, 0) || dagReflexMinConf <= 0 || dagReflexMinConf > 1 {
		dagReflexMinConf = DefaultDAGReflexMinConf
	}
	dissentRejectMinConf := cfg.DissentRejectMinConf
	if math.IsNaN(dissentRejectMinConf) || math.IsInf(dissentRejectMinConf, 0) || dissentRejectMinConf <= 0 || dissentRejectMinConf > 1 {
		dissentRejectMinConf = DefaultDissentRejectMinConf
	}
	costRouterMinAccPct := cfg.CostRouterMinAccuracyPct
	costRouterGateDisabled := cfg.CostRouterGateDisabled || costRouterMinAccPct < 0
	if !costRouterGateDisabled && (math.IsNaN(costRouterMinAccPct) || math.IsInf(costRouterMinAccPct, 0) || costRouterMinAccPct == 0) {
		costRouterMinAccPct = DefaultCostRouterMinAccuracyPct
	}
	if costRouterMinAccPct > 100 {
		costRouterMinAccPct = 100
	}
	costRouterGateWindow := cfg.CostRouterGateWindow
	if costRouterGateWindow <= 0 {
		costRouterGateWindow = DefaultCostRouterGateWindow
	}
	costRouterGateMinSamples := cfg.CostRouterGateMinSamples
	if costRouterGateMinSamples <= 0 {
		costRouterGateMinSamples = DefaultCostRouterMinSamples
	}
	activeHooks := make(map[string]bool)
	if cfg.ActiveHooksSet || len(cfg.ActiveHooks) > 0 {
		for _, h := range cfg.ActiveHooks {
			if norm := strings.ToLower(strings.TrimSpace(h)); norm != "" {
				activeHooks[norm] = true
			}
		}
	}

	store := cfg.Store
	ownStore := false
	if store == nil && strings.TrimSpace(cfg.DBPath) != "" {
		var err error
		store, err = OpenStore(cfg.DBPath)
		if err != nil {
			return nil, err
		}
		ownStore = true
	}

	transport := cfg.Transport
	ownTransport := false
	if transport == nil {
		switch strings.ToLower(strings.TrimSpace(cfg.TransportKind)) {
		case TransportHTTP:
			transport = NewHTTPTransport(HTTPConfig{
				BaseURL:     cfg.HTTPBaseURL,
				APIKey:      cfg.HTTPAPIKey,
				BearerToken: cfg.HTTPBearerToken,
				QuotaBucket: quotaBucket,
				Timeout:     callTimeout,
			})
		case TransportStubby:
			transport = NewStubbyTransport(StubbyConfig{
				StubbyBin:   cfg.StubbyBin,
				Target:      cfg.StubbyTarget,
				Method:      DefaultStubbyMethod,
				QuotaBucket: quotaBucket,
				Deadline:    callTimeout,
			})
		default:
			proxyURL := strings.TrimSpace(cfg.LocalProxyURL)
			transport = NewAutoTransport(AutoTransportConfig{
				LocalProxyURL: proxyURL,
				QuotaBucket:   quotaBucket,
				StubbyBin:     cfg.StubbyBin,
				StubbyTarget:  cfg.StubbyTarget,
				Timeout:       callTimeout,
			})
		}
		if cfg.CircuitBreakerFailures >= 0 {
			cbFailures := cfg.CircuitBreakerFailures
			if cbFailures == 0 {
				cbFailures = DefaultCircuitBreakerFailures
			}
			transport = NewCircuitBreakerTransport(transport, cbFailures, cfg.CircuitBreakerCooldown)
		}
		ownTransport = true
	}

	baseCfg := cfg
	baseCfg.Mode = ModeShadow
	baseCfg.ActiveHooks = slices.Clone(cfg.ActiveHooks)
	baseCfg.Store = nil
	baseCfg.DBPath = ""
	baseCfg.FallbackDecider = nil
	if ownTransport {
		baseCfg.Transport = nil
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	r := &ShadowRunner{
		transport:                transport,
		fallbackDecider:          cfg.FallbackDecider,
		store:                    store,
		activeHooks:              activeHooks,
		queue:                    make(chan queuedShadowRequest, queueCap),
		outcomeQueue:             make(chan Outcome, queueCap),
		stopCh:                   make(chan struct{}),
		doneNotify:               make(chan struct{}, 1),
		baseCtx:                  baseCtx,
		baseCancel:               baseCancel,
		limiter:                  newQPSLimiter(maxQPS),
		baseCfg:                  &baseCfg,
		ownStore:                 ownStore,
		ownTransport:             ownTransport,
		model:                    model,
		fallbackModel:            fallbackModel,
		abModel:                  abModel,
		quotaBucket:              quotaBucket,
		abSampleRate:             abRate,
		dagReflexMinConf:         dagReflexMinConf,
		dissentRejectMinConf:     dissentRejectMinConf,
		costRouterMinAccPct:      costRouterMinAccPct,
		callTimeout:              callTimeout,
		costRouterTimeout:        costRouterTimeout,
		costRouterGateWindow:     costRouterGateWindow,
		costRouterGateMinSamples: costRouterGateMinSamples,
		costRouterGateDisabled:   costRouterGateDisabled,
		costRouterGateOpen:       true,
		maxConcurrency:           maxConc,
		queueCap:                 queueCap,
	}

	r.wg.Add(maxConc + 1)
	for i := 0; i < maxConc; i++ {
		go r.workerLoop()
	}
	go r.outcomeLoop()
	return r, nil
}

type queuedShadowRequest struct {
	request      ShadowRequest
	onEvaluation func()
}

// Submit enqueues a shadow evaluation without blocking.
// When the bounded queue (cap 128) is full, it drops the newest item and returns false.
func (r *ShadowRunner) Submit(req ShadowRequest) bool {
	return r.SubmitObserved(req, nil)
}

// SubmitObserved enqueues a request and calls onEvaluation on the worker
// after rate admission, once per logical evaluation. Dropped or expired
// requests never call it. The observer must be concurrency-safe and brief.
func (r *ShadowRunner) SubmitObserved(req ShadowRequest, onEvaluation func()) bool {
	if r == nil || r.closed.Load() {
		return false
	}
	if strings.TrimSpace(req.Meta.DecisionID) == "" {
		req.Meta.DecisionID = r.nextDecisionID(req.Spec.Hook)
	}
	r.pendingWork.Add(1)
	select {
	case <-r.stopCh:
		r.pendingWork.Add(-1)
		r.dropped.Add(1)
		return false
	default:
	}
	select {
	case <-r.stopCh:
		r.pendingWork.Add(-1)
		r.dropped.Add(1)
		return false
	case r.queue <- queuedShadowRequest{request: req, onEvaluation: onEvaluation}:
		r.enqueued.Add(1)
		return true
	default:
		r.pendingWork.Add(-1)
		r.dropped.Add(1)
		return false
	}
}

// SubmitPrompt enqueues a PromptSpec with ShadowMeta without blocking.
func (r *ShadowRunner) SubmitPrompt(spec PromptSpec, meta ShadowMeta) bool {
	return r.Submit(ShadowRequest{Spec: spec, Meta: meta})
}

// RecordOutcomeAsync enqueues an outcome record without blocking (drop-newest when full).
func (r *ShadowRunner) RecordOutcomeAsync(out Outcome) bool {
	if r == nil || r.closed.Load() || strings.TrimSpace(out.DecisionID) == "" {
		return false
	}
	if out.CreatedAt.IsZero() {
		out.CreatedAt = time.Now().UTC()
	}
	r.pendingWork.Add(1)
	select {
	case <-r.stopCh:
		r.pendingWork.Add(-1)
		r.outcomesDrop.Add(1)
		return false
	case r.outcomeQueue <- out:
		return true
	default:
		r.pendingWork.Add(-1)
		r.outcomesDrop.Add(1)
		return false
	}
}

// RecordOutcome records an outcome synchronously in the underlying Store (fail-safe).
func (r *ShadowRunner) RecordOutcome(ctx context.Context, out Outcome) error {
	if r == nil || r.store == nil {
		return nil
	}
	return r.store.RecordOutcome(ctx, out)
}

// Scorecard computes the Scorecard from the underlying Store.
func (r *ShadowRunner) Scorecard(ctx context.Context, filter ScorecardFilter) (Scorecard, error) {
	if r == nil || r.store == nil {
		return Scorecard{
			Hook:            filter.Hook,
			Verdict:         VerdictInsufficientData,
			VerdictReason:   "shadow runner/store disabled",
			HiConfThreshold: resolveHiConf(filter.HiConfThreshold),
		}, nil
	}
	return ComputeScorecard(ctx, r.store, filter)
}

// Store returns the runner's SQLite WAL store (may be nil when DB is disabled).
func (r *ShadowRunner) Store() *Store {
	if r == nil {
		return nil
	}
	return r.store
}

// SetFallbackDecider attaches (or clears when fd == nil) an optional fallback
// classifier invoked by EvaluateWithFallback when the Decisions API is unavailable,
// open-circuited, blocked, or fails.
func (r *ShadowRunner) SetFallbackDecider(fd FallbackDecider) {
	if r == nil {
		return
	}
	r.fallbackMu.Lock()
	r.fallbackDecider = fd
	r.fallbackMu.Unlock()
}

func (r *ShadowRunner) getFallbackDecider() FallbackDecider {
	if r == nil {
		return nil
	}
	r.fallbackMu.RLock()
	fd := r.fallbackDecider
	r.fallbackMu.RUnlock()
	return fd
}

// HasFallbackDecider reports whether a fallback decider is attached.
func (r *ShadowRunner) HasFallbackDecider() bool {
	return r.getFallbackDecider() != nil
}

// IsHookActive reports whether hook is enabled for active actuation (all others stay shadow-only).
func (r *ShadowRunner) IsHookActive(hook string) bool {
	if r == nil {
		return false
	}
	return r.activeHooks[strings.ToLower(strings.TrimSpace(hook))]
}

// IsFastTransport reports whether the active transport is low-latency enough for synchronous routing.
func (r *ShadowRunner) IsFastTransport() bool {
	if r == nil {
		return false
	}
	return transportIsFast(r.transport)
}

const (
	costRouterGateCacheTTL     = 60 * time.Second
	costRouterGateQueryTimeout = 500 * time.Millisecond
)

func isReplayJoinedEvaluation(ev JoinedEvaluation) bool {
	runID := strings.ToLower(strings.TrimSpace(ev.Observation.RunID))
	if runID == "replay" || strings.HasPrefix(runID, "replay:") {
		return true
	}
	decID := strings.ToLower(strings.TrimSpace(ev.Observation.DecisionID))
	if strings.HasPrefix(decID, "replay-") || strings.HasPrefix(decID, "jev-replay-") {
		return true
	}
	if ev.Outcome != nil && strings.Contains(strings.ToLower(ev.Outcome.Notes), "source=replay") {
		return true
	}
	return false
}

// CostRouterAccuracyGate reports whether live cost_router actuation is permitted
// by the trailing rolling-window accuracy guardrail (default >= 75% over 48h
// with >= 20 labeled live outcomes). Returns (true, 0, matched) when disabled,
// when no store is attached, when the query fails, or when matched < minSamples
// so callers fail open on cold starts and only hold cost_router in shadow on
// measured drift. Results are cached for 60s.
func (r *ShadowRunner) CostRouterAccuracyGate(ctx context.Context) (open bool, accuracyPct float64, matched int) {
	if r == nil || r.costRouterGateDisabled || r.costRouterMinAccPct <= 0 || r.store == nil || r.closed.Load() {
		return true, 0, 0
	}
	now := time.Now().UTC()
	nowNs := now.UnixNano()
	r.costRouterGateMu.Lock()
	if r.costRouterGateCheckedAtNs > 0 && nowNs-r.costRouterGateCheckedAtNs < int64(costRouterGateCacheTTL) {
		open, accuracyPct, matched = r.costRouterGateOpen, r.costRouterGateAccPct, r.costRouterGateMatched
		r.costRouterGateMu.Unlock()
		return open, accuracyPct, matched
	}
	r.costRouterGateMu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	qCtx, cancel := context.WithTimeout(ctx, costRouterGateQueryTimeout)
	defer cancel()

	since := now.Add(-r.costRouterGateWindow)
	evals, err := r.store.ListJoinedEvaluations(qCtx, ScorecardFilter{
		Hook:  HookCostRouter,
		Since: since,
	})
	if err != nil {
		return true, 0, 0
	}
	live := make([]JoinedEvaluation, 0, len(evals))
	for _, ev := range evals {
		if !isReplayJoinedEvaluation(ev) {
			live = append(live, ev)
		}
	}
	sc := ComputeScorecardFromEvaluations(live, ScorecardFilter{
		Hook:  HookCostRouter,
		Since: since,
	}, DefaultScorecardThresholds())
	matched = sc.MatchedOutcomeCount
	accuracyPct = sc.OutcomeAccuracyPct
	open = matched < r.costRouterGateMinSamples || accuracyPct >= r.costRouterMinAccPct

	r.costRouterGateMu.Lock()
	r.costRouterGateCheckedAtNs = nowNs
	r.costRouterGateOpen = open
	r.costRouterGateAccPct = accuracyPct
	r.costRouterGateMatched = matched
	r.costRouterGateMu.Unlock()
	return open, accuracyPct, matched
}

// InvalidateCostRouterAccuracyGateCache clears the cached accuracy-gate check
// (intended for deterministic tests after recording new outcomes).
func (r *ShadowRunner) InvalidateCostRouterAccuracyGateCache() {
	if r == nil {
		return
	}
	r.costRouterGateMu.Lock()
	r.costRouterGateCheckedAtNs = 0
	r.costRouterGateMu.Unlock()
}

// CostRouterTimeout returns the bounded synchronous timeout for active cost_router evaluation.
func (r *ShadowRunner) CostRouterTimeout() time.Duration {
	if r == nil || r.costRouterTimeout <= 0 {
		return DefaultCostRouterTimeout
	}
	return r.costRouterTimeout
}

// DAGReflexMinConf returns the minimum confidence required to emit a live dag_reflex advisory.
func (r *ShadowRunner) DAGReflexMinConf() float64 {
	if r == nil || r.dagReflexMinConf <= 0 {
		return DefaultDAGReflexMinConf
	}
	return r.dagReflexMinConf
}

// DissentRejectMinConf returns the minimum confidence required to emit an opt-in live
// dissent_triage reject_or_abort escalation advisory.
func (r *ShadowRunner) DissentRejectMinConf() float64 {
	if r == nil || r.dissentRejectMinConf <= 0 {
		return DefaultDissentRejectMinConf
	}
	return r.dissentRejectMinConf
}

// TransportName returns the active transport identifier.
func (r *ShadowRunner) TransportName() string {
	if r == nil || r.transport == nil {
		return ""
	}
	return r.transport.Name()
}

// CircuitOpen reports whether the runner's transport circuit breaker is currently open.
func (r *ShadowRunner) CircuitOpen() bool {
	if r == nil {
		return false
	}
	cb, ok := r.transport.(*CircuitBreakerTransport)
	return ok && cb.CircuitOpen()
}

// NewIsolatedRunner constructs and starts a fresh ShadowRunner inheriting this
// runner's configuration, store, and underlying evaluator/transport while
// isolating its queues, workers, QPS limiter, execution stats, and
// circuit-breaker state.
//
// The caller owns the returned runner and must Close it when done; closing the
// isolated runner never closes the parent runner's Store or borrowed custom
// Transport.
func (r *ShadowRunner) NewIsolatedRunner() (*ShadowRunner, error) {
	if r == nil {
		return nil, errors.New("decisions: nil shadow runner")
	}
	if r.closed.Load() {
		return nil, ErrShadowRunnerClosed
	}

	var cfg Config
	if r.baseCfg != nil {
		cfg = *r.baseCfg
		cfg.ActiveHooks = slices.Clone(r.baseCfg.ActiveHooks)
	} else {
		cfg = Config{
			Transport:            r.transport,
			Mode:                 ModeShadow,
			Model:                r.model,
			FallbackModel:        r.fallbackModel,
			ABModel:              r.abModel,
			QuotaBucket:          r.quotaBucket,
			ABSampleRate:         r.abSampleRate,
			DAGReflexMinConf:     r.dagReflexMinConf,
			DissentRejectMinConf: r.dissentRejectMinConf,
			CallTimeout:          r.callTimeout,
			CostRouterTimeout:    r.costRouterTimeout,
			MaxConcurrency:       r.maxConcurrency,
			QueueCap:             r.queueCap,
		}
		if r.limiter == nil {
			cfg.MaxQPS = -1
		}
	}
	cfg.Mode = ModeShadow
	cfg.Store = r.store
	cfg.DBPath = ""
	cfg.FallbackDecider = r.getFallbackDecider()

	ownClonedTransport := false
	if cfg.Transport != nil {
		cfg.Transport, ownClonedTransport = isolateTransport(cfg.Transport)
	}

	iso, err := NewShadowRunner(cfg)
	if err != nil {
		if ownClonedTransport {
			if c, ok := cfg.Transport.(io.Closer); ok {
				_ = c.Close()
			}
		}
		return nil, err
	}
	if ownClonedTransport {
		iso.ownTransport = true
	}
	return iso, nil
}

// EvaluateWithFallback runs EvaluateSync and, on error or safety block, fails over
// to the attached FallbackDecider if present. It returns the decision source:
// "decisions", "fallback:<name>", or "fail_open".
func (r *ShadowRunner) EvaluateWithFallback(ctx context.Context, spec PromptSpec, meta ShadowMeta) (SyncDecisionResult, string, error) {
	if r == nil {
		return SyncDecisionResult{}, "fail_open", ErrDecisionsUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(meta.DecisionID) == "" {
		meta.DecisionID = r.nextDecisionID(spec.Hook)
	}
	res, err := r.EvaluateSync(ctx, spec, meta)
	if err == nil && !res.Blocked {
		return res, "decisions", nil
	}
	fd := r.getFallbackDecider()
	if fd == nil || ctx.Err() != nil {
		return res, "fail_open", err
	}
	cause := err
	if cause == nil && res.Blocked {
		cause = fmt.Errorf("decisions: prompt blocked (%s)", res.Observation.BlockReason)
	}
	fbStart := time.Now()
	fbResp, fbErr := fd.DecideFallback(ctx, spec, cause)
	if fbErr != nil {
		return res, "fail_open", fmt.Errorf("%w; fallback (%s): %v", cause, fd.Name(), fbErr)
	}
	latencyMs := time.Since(fbStart).Milliseconds()
	source := "fallback:" + fd.Name()
	item := ShadowRequest{Spec: spec, Meta: meta}
	obs := buildObservation(item, fbResp, latencyMs, source, "", true, nil, time.Now().UTC())
	r.enqueueSyncPersist(obs, meta)
	return SyncDecisionResult{
		Observation:  obs,
		Response:     fbResp,
		DecisionID:   obs.DecisionID,
		UsedModel:    source,
		LatencyMs:    latencyMs,
		FallbackUsed: true,
		Blocked:      obs.Blocked,
	}, source, nil
}

// Stats returns a snapshot of live runner metrics.
func (r *ShadowRunner) Stats() RunnerStats {
	if r == nil {
		return RunnerStats{}
	}
	return RunnerStats{
		Enqueued:         r.enqueued.Load(),
		Dropped:          r.dropped.Load(),
		Completed:        r.completed.Load(),
		Errors:           r.errors.Load(),
		Fallbacks:        r.fallbacks.Load(),
		ABSampled:        r.abSampled.Load(),
		OutcomesRecorded: r.outcomesOK.Load(),
		OutcomesDropped:  r.outcomesDrop.Load(),
		QueueDepth:       len(r.queue),
		QueueCap:         r.queueCap,
		InFlight:         r.inFlight.Load(),
	}
}

// Flush waits until all currently queued shadow evaluations and async outcomes finish
// or ctx expires.
func (r *ShadowRunner) Flush(ctx context.Context) error {
	if r == nil {
		return nil
	}
	for {
		if r.pendingWork.Load() <= 0 {
			return nil
		}
		if r.closed.Load() {
			return ErrShadowRunnerClosed
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-r.stopCh:
			timer.Stop()
			return ErrShadowRunnerClosed
		case <-r.doneNotify:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// Close stops all workers cleanly, waits for in-flight workers to exit, and closes resources.
func (r *ShadowRunner) Close() error {
	if r == nil {
		return nil
	}
	var closeErr error
	r.closeOnce.Do(func() {
		r.closed.Store(true)
		close(r.stopCh)
		r.baseCancel()
		r.wg.Wait()

		var errs []error
		if r.ownTransport {
			if c, ok := r.transport.(io.Closer); ok {
				if err := c.Close(); err != nil {
					errs = append(errs, err)
				}
			}
		}
		if r.ownStore && r.store != nil {
			if err := r.store.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		closeErr = errors.Join(errs...)
	})
	return closeErr
}

func (r *ShadowRunner) signalIdleCheck() {
	select {
	case r.doneNotify <- struct{}{}:
	default:
	}
}

func (r *ShadowRunner) workerLoop() {
	defer r.wg.Done()
	for {
		select {
		case <-r.stopCh:
			return
		case req := <-r.queue:
			r.processItem(req.request, req.onEvaluation)
		}
	}
}

func (r *ShadowRunner) outcomeLoop() {
	defer r.wg.Done()
	for {
		select {
		case <-r.stopCh:
			return
		case out := <-r.outcomeQueue:
			r.inFlight.Add(1)
			if r.store != nil {
				ctx, cancel := context.WithTimeout(r.baseCtx, 3*time.Second)
				if err := r.store.RecordOutcome(ctx, out); err == nil {
					r.outcomesOK.Add(1)
				}
				cancel()
			}
			r.inFlight.Add(-1)
			r.pendingWork.Add(-1)
			r.signalIdleCheck()
		}
	}
}

func (r *ShadowRunner) processItem(item ShadowRequest, onEvaluation func()) {
	r.inFlight.Add(1)
	defer func() {
		r.inFlight.Add(-1)
		r.pendingWork.Add(-1)
		r.signalIdleCheck()
	}()

	chosenModel, abGroup := r.selectModelForItem(item)
	req := item.Spec.Request
	req.Model = chosenModel

	callCtx, cancel := context.WithTimeout(r.baseCtx, r.callTimeout)
	defer cancel()

	if err := r.limiter.wait(callCtx); err != nil {
		// Interrupted by Close() shutdown; exit without polluting error stats.
		return
	}

	if onEvaluation != nil {
		onEvaluation()
	}
	start := time.Now()
	resp, err := r.transport.CreateDecision(callCtx, req)
	usedModel := chosenModel
	fallbackUsed := false

	if err != nil && r.baseCtx.Err() == nil && r.fallbackModel != "" && !strings.EqualFold(chosenModel, r.fallbackModel) {
		if limErr := r.limiter.wait(callCtx); limErr == nil {
			fbReq := req
			fbReq.Model = r.fallbackModel
			fbResp, fbErr := r.transport.CreateDecision(callCtx, fbReq)
			if fbErr == nil {
				resp = fbResp
				err = nil
				usedModel = r.fallbackModel
				fallbackUsed = true
				r.fallbacks.Add(1)
			} else {
				err = fmt.Errorf("primary (%s): %v; fallback (%s): %w", chosenModel, err, r.fallbackModel, fbErr)
			}
		}
	}

	latencyMs := time.Since(start).Milliseconds()
	if err != nil {
		r.errors.Add(1)
	} else {
		r.completed.Add(1)
	}

	obs := buildObservation(item, resp, latencyMs, usedModel, abGroup, fallbackUsed, err, time.Now().UTC())
	if r.store != nil && r.baseCtx.Err() == nil {
		dbCtx, dbCancel := context.WithTimeout(r.baseCtx, 3*time.Second)
		_ = r.store.RecordObservation(dbCtx, obs)
		if strings.TrimSpace(item.Meta.BaselineLabel) != "" || item.Meta.BaselineBool != nil {
			_ = r.store.RecordOutcome(dbCtx, Outcome{
				DecisionID:    obs.DecisionID,
				Hook:          obs.Hook,
				BaselineLabel: item.Meta.BaselineLabel,
				BaselineBool:  item.Meta.BaselineBool,
				CreatedAt:     obs.CreatedAt,
			})
		}
		dbCancel()
	}
}

func (r *ShadowRunner) selectModelForItem(item ShadowRequest) (string, string) {
	explicit := strings.TrimSpace(item.Spec.Request.Model)
	if explicit != "" && !strings.EqualFold(explicit, r.model) && !strings.EqualFold(explicit, DefaultModel) {
		grp := ""
		if strings.Contains(strings.ToLower(explicit), "v4xs") {
			grp = "v4xs"
		} else if strings.Contains(strings.ToLower(explicit), "v5xs") {
			grp = "v5xs"
		}
		return explicit, grp
	}
	if r.abSampleRate > 0 && r.abModel != "" && !strings.EqualFold(r.abModel, r.model) {
		seq := r.abSeq.Add(1)
		// Golden-ratio low-discrepancy sampling hits exact abSampleRate across any window.
		u := math.Mod(float64(seq)*0.6180339887498949, 1.0)
		if u < r.abSampleRate {
			r.abSampled.Add(1)
			return r.abModel, "v4xs"
		}
	}
	return r.model, "v5xs"
}

func (r *ShadowRunner) nextDecisionID(hook string) string {
	seq := r.idSeq.Add(1)
	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	h := SanitizeQuestionID(hook)
	if h == "q" {
		h = "dec"
	}
	return fmt.Sprintf("jev-%s-%d-%s-%d", h, time.Now().UTC().UnixNano(), hex.EncodeToString(rnd[:]), seq)
}

// buildObservation converts a Beyond CreateDecisionResponse into a persisted Observation.
// IMPORTANT: PredictedBool is populated ONLY for Noul answers; multi-class Choice and
// ordinal Score answers MUST leave PredictedBool nil to prevent conflating distinct actions.
func buildObservation(
	item ShadowRequest,
	resp CreateDecisionResponse,
	latencyMs int64,
	usedModel string,
	abGroup string,
	fallbackUsed bool,
	callErr error,
	now time.Time,
) Observation {
	primaryQID := strings.TrimSpace(item.Spec.PrimaryQuestionID)
	var qType QuestionType
	if q, ok := item.Spec.Request.Questions[primaryQID]; ok {
		qType = q.Type()
	}

	obs := Observation{
		CreatedAt:     now,
		DecisionID:    item.Meta.DecisionID,
		Hook:          item.Spec.Hook,
		QuestionID:    primaryQID,
		QuestionType:  string(qType),
		Model:         usedModel,
		ABGroup:       abGroup,
		FallbackUsed:  fallbackUsed,
		SwarmID:       item.Meta.SwarmID,
		TaskName:      item.Meta.TaskName,
		RunID:         item.Meta.RunID,
		NodeID:        item.Meta.NodeID,
		LatencyMs:     latencyMs,
		InputDigest:   item.Spec.InputDigest,
		Applicability: 1.0,
	}

	if callErr != nil {
		obs.ErrorText = callErr.Error()
		return obs
	}
	if resp.Usage != nil {
		obs.InputTokens = resp.Usage.TotalInputTokens
	}
	if resp.PromptFeedback != nil && resp.PromptFeedback.IsBlocked() {
		obs.Blocked = true
		obs.BlockReason = resp.PromptFeedback.BlockReason
		return obs
	}

	ans, ok := resp.Answers[primaryQID]
	if !ok && len(resp.Answers) > 0 {
		keys := slices.Sorted(maps.Keys(resp.Answers))
		primaryQID = keys[0]
		obs.QuestionID = primaryQID
		ans = resp.Answers[primaryQID]
		ok = true
	}
	if !ok {
		return obs
	}

	in := F5ObsAnswerIn{AnsConfidence: ans.Confidence, AnsApplicability: ans.Applicability, AnsAbstentionLl: ans.AbstentionLogLikelihood}
	switch {
	case ans.Noul != nil:
		in.Kind, in.NoulVal, in.NoulProb, in.NoulTrueProb = "noul", ans.Noul.Value, ans.Noul.Noul, ans.Noul.TrueProbability
	case ans.Choice != nil:
		p, ex := ans.Choice.Probabilities[ans.Choice.Choice]
		in.Kind, in.ChoiceProbExists, in.ChoiceProb = "choice", ex, p
	case ans.Score != nil:
		p, ex := ans.Score.Probabilities[ans.Score.MostLikelyLevel]
		in.Kind, in.ScoreProbExists, in.ScoreProb = "score", ex, p
	}
	if ex, err := TryF5ExtractObservationAnswer(in); err == nil {
		obs.Confidence, obs.Applicability, obs.PredictedProb = ex.Confidence, ex.Applicability, ex.PredProb
		if ex.QuestionType != "" {
			obs.QuestionType = ex.QuestionType
		}
		if ex.HasPredBool {
			val := ex.PredBool
			obs.PredictedBool, obs.PredictedLabel = &val, strconv.FormatBool(val)
		} else if ex.UseChoiceLabel && ans.Choice != nil {
			obs.PredictedLabel, obs.PredictedBool, obs.Probabilities = ans.Choice.Choice, nil, cloneProbMap(ans.Choice.Probabilities)
		} else if ex.UseScoreLabel && ans.Score != nil {
			sc := ans.Score.Score
			obs.PredictedScore, obs.PredictedBool, obs.PredictedLabel = &sc, nil, strconv.Itoa(ans.Score.MostLikelyLevel)
		}
	}
	return obs
}
