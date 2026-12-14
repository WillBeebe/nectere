// Package lsclient provides a zero-dependency Connect HTTP client for the
// local Antigravity Language Server (ANTIGRAVITY_LS_ADDRESS + ANTIGRAVITY_CSRF_TOKEN).
package lsclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient/model"
)

const (
	lsServicePrefix      = "/exa.language_server_pb.LanguageServerService/"
	productServicePrefix = "/jetski.product.v1.ConversationService/"
	maxRPCResponseBytes  = 32 << 20
)

// ErrResponseTooLarge is returned when an LS RPC response exceeds maxRPCResponseBytes (32 MiB).
var ErrResponseTooLarge = errors.New("rpc response exceeds 32 MiB limit")

// ModelInfo describes one model entry returned by GetCascadeModelConfigData.
type ModelInfo struct {
	Label                     string   `json:"label"`
	ModelEnum                 string   `json:"model_enum"`
	Disabled                  bool     `json:"disabled"`
	QuotaPct                  float64  `json:"quota_pct,omitempty"`
	QuotaKnown                bool     `json:"quota_known"`
	ResetTime                 string   `json:"reset_time,omitempty"`
	IsDefault                 bool     `json:"is_default,omitempty"`
	AliasHints                []string `json:"alias_hints,omitempty"`
	SupportedReasoningEfforts []string `json:"supported_reasoning_efforts,omitempty"`
	DefaultReasoningEffort    string   `json:"default_reasoning_effort,omitempty"`
	BucketID                  string   `json:"bucket_id,omitempty"`
	QuotaUnit                 string   `json:"quota_unit,omitempty"`
	QuotaWindow               string   `json:"quota_window,omitempty"`
	QuotaCapacity             int64    `json:"quota_capacity,omitempty"`
	QuotaGroupDesc            string   `json:"quota_group_desc,omitempty"`
}

// ResolvedModel is the result of resolving a user-supplied model string.
type ResolvedModel struct {
	Enum    string `json:"enum"`
	Label   string `json:"label"`
	Warning string `json:"warning,omitempty"`
}

// SlashCommandInfo describes a slash command entry for /swarm invocation.
type SlashCommandInfo struct {
	Name            string         `json:"name,omitempty"`
	ModelFacingText string         `json:"modelFacingText,omitempty"`
	Type            string         `json:"type,omitempty"`
	Icon            string         `json:"icon,omitempty"`
	DefinitionPath  string         `json:"definitionPath,omitempty"`
	DisplayName     string         `json:"displayName,omitempty"`
	Logo            string         `json:"logo,omitempty"`
	Plugin          map[string]any `json:"plugin,omitempty"`
}

// StartCascadeParams configures creation of a first-class top-level conversation.
type StartCascadeParams struct {
	AgentName      string
	RequestedModel string
	WorkspaceURIs  []string
	Tags           []string
	ForkFromID     string
	ForkStepIndex  int32
	Title          string
}

// SendMessageParams sends a user turn into an existing conversation with explicit model control.
type SendMessageParams struct {
	CascadeID       string
	Prompt          string
	PlanModel       string
	Swarm           bool
	ClientMessageID string
}

// AskQuestionOption mirrors cortex_pb.AskQuestionOption.
type AskQuestionOption = model.AskQuestionOption

// AskQuestionEntry mirrors cortex_pb.AskQuestionEntry.
type AskQuestionEntry = model.AskQuestionEntry

// WaitingStep represents a step currently blocked in CORTEX_STEP_STATUS_WAITING.
type WaitingStep struct {
	ConversationID string
	TrajectoryID   string
	StepIndex      uint32
	StepType       string
	Kind           string // "ask_question" | "permission" | "other"
	Questions      []AskQuestionEntry
	PermissionSpec map[string]any
	RawStep        map[string]any
}

// TrajectorySummary is a normalized entry from GetAllCascadeTrajectories.
type TrajectorySummary struct {
	CascadeID            string
	TrajectoryID         string
	Status               string
	StepCount            uint32
	NotFullyIdle         bool
	ParentConversationID string
	RootConversationID   string
	Killed               bool
	WaitingSteps         []WaitingStep
}

// TrajectorySnapshot holds extracted output & step metadata for a conversation.
type TrajectorySnapshot struct {
	CascadeID    string
	TrajectoryID string
	Status       string
	StepCount    int32
	LastReply    string
	LastError    string
	WaitingSteps []WaitingStep
}

// TokenUsage holds aggregated per-call token counters reported by the Language Server's
// GetCascadeTrajectoryGeneratorMetadata RPC.
type TokenUsage struct {
	InputTokens      int64 `json:"input_tokens"`
	CacheReadTokens  int64 `json:"cache_read_tokens"`
	CacheWriteTokens int64 `json:"cache_write_tokens,omitempty"`
	OutputTokens     int64 `json:"output_tokens"`
	ThinkingTokens   int64 `json:"thinking_tokens,omitempty"`
	ModelCalls       int   `json:"model_calls"`
}

// Add accumulates other's counters into u.
func (u *TokenUsage) Add(other TokenUsage) {
	u.InputTokens += other.InputTokens
	u.CacheReadTokens += other.CacheReadTokens
	u.CacheWriteTokens += other.CacheWriteTokens
	u.OutputTokens += other.OutputTokens
	u.ThinkingTokens += other.ThinkingTokens
	u.ModelCalls += other.ModelCalls
}

// SessionStepSummary is a compact projection of a single trajectory step.
// Pointer-containing fields are grouped before scalar fields to eliminate padding and cut GC ptrdata.
type SessionStepSummary struct {
	Type     string `json:"type,omitempty"`
	Status   string `json:"status,omitempty"`
	Category string `json:"category,omitempty"`
	ToolName string `json:"tool_name,omitempty"`
	Target   string `json:"target,omitempty"`
	Error    string `json:"error,omitempty"`

	// Pointer-free scalar tail.
	StepIndex int  `json:"step_index"`
	Mutating  bool `json:"mutating,omitempty"`
}

// SessionState captures live trajectory progress, tool activity, recent errors,
// and cumulative token usage for an Antigravity conversation.
// Pointer-containing fields are grouped before scalar fields to eliminate padding and cut GC ptrdata.
type SessionState struct {
	CascadeID        string               `json:"cascade_id"`
	TrajectoryID     string               `json:"trajectory_id,omitempty"`
	Status           string               `json:"status,omitempty"`
	LastReplyExcerpt string               `json:"last_reply_excerpt,omitempty"`
	LastError        string               `json:"last_error,omitempty"`
	RecentSteps      []SessionStepSummary `json:"recent_steps,omitempty"`
	Usage            *TokenUsage          `json:"usage,omitempty"`

	// Pointer-free scalar tail.
	StepCount          int  `json:"step_count"`
	UserTurns          int  `json:"user_turns"`
	PlannerResponses   int  `json:"planner_responses"`
	ReadSteps          int  `json:"read_steps"`
	EditSteps          int  `json:"edit_steps"`
	CommandSteps       int  `json:"command_steps"`
	MCPSteps           int  `json:"mcp_steps"`
	ErrorSteps         int  `json:"error_steps"`
	RecentErrors       int  `json:"recent_errors"`
	WaitingStepCount   int  `json:"waiting_step_count"`
	ActiveMutatingTool bool `json:"active_mutating_tool,omitempty"`
	ReportingWork      bool `json:"reporting_work,omitempty"`
	ContractToolCalled bool `json:"contract_tool_called,omitempty"`
}

// TokenUsageProvider is an optional capability implemented by Client (and test doubles)
// to fetch lightweight generator metadata token usage without loading full prompt text.
type TokenUsageProvider interface {
	GetCascadeTokenUsage(ctx context.Context, cascadeID string) (*TokenUsage, error)
}

// SessionStateProvider is an optional capability implemented by Client (and test doubles)
// to inspect structured step counts, active mutating tools, and usage for a conversation.
type SessionStateProvider interface {
	GetCascadeSessionState(ctx context.Context, cascadeID string) (*SessionState, error)
}

// FreshTrajectoriesProvider is an optional capability implemented by Client to
// bypass the adaptive trajectory TTL cache (e.g., on wake retry) while still
// coalescing concurrent fresh calls via singleflight.
type FreshTrajectoriesProvider interface {
	GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]TrajectorySummary, error)
}

// ModelsCacheInvalidator is an optional capability implemented by Client (and test doubles)
// to clear the cached model catalog so subsequent GetModels calls refresh live quota state.
type ModelsCacheInvalidator interface {
	InvalidateModelsCache()
}

// RateLimitHookSetter is an optional capability implemented by Client (and test doubles)
// to observe HTTP 429 Too Many Requests responses from RPC calls.
type RateLimitHookSetter interface {
	SetOnRateLimit(fn func(path string, status int))
}

// ModelStatusProvider reports whether the cached model catalog has been loaded
// and how many models are currently known.
type ModelStatusProvider interface {
	CachedModelStatus() (count int, connected bool)
}

// API is the interface consumed by coordinator and engine (mockable for tests).
type API interface {
	GetModels(ctx context.Context) ([]ModelInfo, error)
	ResolveModel(ctx context.Context, query string) (ResolvedModel, error)
	StartCascade(ctx context.Context, params StartCascadeParams) (string, error)
	SendUserCascadeMessage(ctx context.Context, params SendMessageParams) error
	WaitForConversationFullyIdle(ctx context.Context, cascadeID string, returnOnError bool) (bool, error)
	GetAllCascadeTrajectories(ctx context.Context) (map[string]TrajectorySummary, error)
	GetCascadeTrajectory(ctx context.Context, cascadeID string) (*TrajectorySnapshot, error)
	HandleAskQuestion(ctx context.Context, cascadeID, trajectoryID string, stepIndex uint32, responses []AskQuestionEntry) error
	HandlePermission(ctx context.Context, cascadeID, trajectoryID string, stepIndex uint32, allow bool, scope, denyInstruction string) error
	CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) error
}

// flightCall tracks one in-flight singleflight execution.
type flightCall[T any] struct {
	done chan struct{}
	val  T
	err  error
}

// flightGroup deduplicates concurrent identical read RPCs with zero external dependencies.
type FlightGroup[T any] struct {
	mu    sync.Mutex
	calls map[string]*flightCall[T]
}

func (g *FlightGroup[T]) Do(ctx context.Context, key string, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	for {
		g.mu.Lock()
		if g.calls == nil {
			g.calls = make(map[string]*flightCall[T])
		}
		if existing, ok := g.calls[key]; ok {
			g.mu.Unlock()
			select {
			case <-existing.done:
				// If the leader failed due to its own context cancellation/deadline while our context
				// is still alive, retry cleanly instead of inheriting the leader's deadline error.
				if existing.err != nil && (errors.Is(existing.err, context.Canceled) || errors.Is(existing.err, context.DeadlineExceeded)) && ctx.Err() == nil {
					continue
				}
				return existing.val, existing.err
			case <-ctx.Done():
				return zero, ctx.Err()
			}
		}
		call := &flightCall[T]{done: make(chan struct{})}
		g.calls[key] = call
		g.mu.Unlock()

		val, err := func() (res T, ferr error) {
			defer func() {
				if r := recover(); r != nil {
					ferr = fmt.Errorf("singleflight panic: %v", r)
				}
				call.val = res
				call.err = ferr
				g.mu.Lock()
				delete(g.calls, key)
				close(call.done)
				g.mu.Unlock()
			}()
			return fn(ctx)
		}()

		return val, err
	}
}

// Client implements API over Connect HTTP JSON against the local Antigravity Language Server.
type Client struct {
	baseURL    string
	csrfToken  string
	httpClient *http.Client
	waitClient *http.Client

	mu            sync.Mutex
	cachedModels  []ModelInfo
	modelsFetched time.Time
	negCache      map[string]time.Time
	onRateLimit   func(path string, status int)
	slashCache    map[string]*SlashCommandInfo

	trajMu        sync.Mutex
	cachedTrajs   map[string]TrajectorySummary
	trajsFetched  time.Time
	trajTTL       time.Duration
	trajEpoch     uint64
	nextFetchSeq  uint64
	trajsFetchSeq uint64

	retryDelays       []time.Duration
	writeRetryDelays  []time.Duration
	enrichmentTimeout time.Duration

	trajFlight   FlightGroup[map[string]TrajectorySummary]
	modelsFlight FlightGroup[[]ModelInfo]
	slashFlight  FlightGroup[*SlashCommandInfo]
}

// CachedModelStatus reports the cached model count and whether a catalog has been fetched.
func (c *Client) CachedModelStatus() (int, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.modelsFetched.IsZero() && len(c.cachedModels) == 0 {
		return 0, false
	}
	return len(c.cachedModels), true
}

// NewFromEnv builds a Client from ANTIGRAVITY_LS_ADDRESS and ANTIGRAVITY_CSRF_TOKEN.
func NewFromEnv() (*Client, error) {
	addr := strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS"))
	csrf := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN"))
	if addr == "" || csrf == "" {
		return nil, errors.New("ANTIGRAVITY_LS_ADDRESS and ANTIGRAVITY_CSRF_TOKEN must be set")
	}
	return New("http://"+strings.TrimPrefix(addr, "http://"), csrf), nil
}

// New constructs a Client targeting baseURL (e.g. "http://localhost:5387").
func New(baseURL, csrfToken string) *Client {
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	maxIdlePerHost := 256
	if raw := strings.TrimSpace(os.Getenv("NECTERE_MAX_LOCAL_ACTIVE")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 128 {
			if n > 1000 {
				n = 1000
			}
			if scaled := n * 2; scaled > maxIdlePerHost {
				maxIdlePerHost = scaled
			}
		}
	}
	maxIdleConns := 512
	if maxIdlePerHost*2 > maxIdleConns {
		maxIdleConns = maxIdlePerHost * 2
	}
	if activeconv.IsLoopbackURL(baseURL) {
		tr.Proxy = nil
	}
	tr.MaxIdleConns = maxIdleConns
	tr.MaxIdleConnsPerHost = maxIdlePerHost
	tr.IdleConnTimeout = 90 * time.Second
	return &Client{
		baseURL:   strings.TrimRight(baseURL, "/"),
		csrfToken: csrfToken,
		httpClient: &http.Client{
			Transport: tr,
			Timeout:   45 * time.Second,
		},
		// WaitForConversationFullyIdle can block for minutes while a /swarm runs;
		// cancellation is driven by context.Context rather than a short client timeout.
		waitClient: &http.Client{
			Transport: tr,
			Timeout:   0,
		},
		negCache:         make(map[string]time.Time),
		slashCache:       make(map[string]*SlashCommandInfo),
		trajTTL:          400 * time.Millisecond,
		retryDelays:      []time.Duration{150 * time.Millisecond, 400 * time.Millisecond},
		writeRetryDelays: []time.Duration{500 * time.Millisecond, 1500 * time.Millisecond},
	}
}

// InvalidateModelsCache clears the cached GetModels snapshot so the next call
// fetches fresh catalog and quota metadata from the Language Server.
func (c *Client) InvalidateModelsCache() {
	c.mu.Lock()
	c.cachedModels = nil
	c.modelsFetched = time.Time{}
	c.mu.Unlock()
}

// SetOnRateLimit registers an optional callback invoked whenever an RPC receives
// HTTP 429 Too Many Requests.
func (c *Client) SetOnRateLimit(fn func(path string, status int)) {
	c.mu.Lock()
	c.onRateLimit = fn
	c.mu.Unlock()
}

// InvalidateTrajectoriesCache clears the cached GetAllCascadeTrajectories snapshot.
func (c *Client) InvalidateTrajectoriesCache() {
	c.trajMu.Lock()
	c.cachedTrajs = nil
	c.trajsFetched = time.Time{}
	c.trajEpoch++
	c.trajMu.Unlock()
}

// patchTrajectoryLocked acquires c.trajMu and updates a single cached TrajectorySummary
// via copy-on-write so sibling conversations stay cached, the target conversation is not
// evicted, and map references returned to concurrent singleflight callers remain immutable.
func (c *Client) patchTrajectoryLocked(convID string, fn func(*TrajectorySummary)) {
	if convID == "" || fn == nil {
		return
	}
	c.trajMu.Lock()
	if c.cachedTrajs != nil {
		if sum, ok := c.cachedTrajs[convID]; ok {
			fn(&sum)
			next := make(map[string]TrajectorySummary, len(c.cachedTrajs))
			for k, v := range c.cachedTrajs {
				next[k] = v
			}
			next[convID] = sum
			c.cachedTrajs = next
			c.trajEpoch++
		}
	}
	c.trajMu.Unlock()
}

func adaptiveTrajTTL(convCount int) time.Duration {
	if convCount <= 40 {
		return 400 * time.Millisecond
	}
	if convCount >= 150 {
		return 1500 * time.Millisecond
	}
	return 400*time.Millisecond + time.Duration(convCount-40)*10*time.Millisecond
}

func (c *Client) effectiveTrajTTLLocked() time.Duration {
	if c.trajTTL > 0 && c.trajTTL != 400*time.Millisecond {
		return c.trajTTL
	}
	return adaptiveTrajTTL(len(c.cachedTrajs))
}

const maxRetryAfter = 10 * time.Second

type rpcStatusError struct {
	path       string
	status     int
	body       string
	retryAfter time.Duration
}

func (e *rpcStatusError) Error() string {
	return fmt.Sprintf("rpc %s status %d: %s", e.path, e.status, e.body)
}

// IsRateLimitErr reports whether err wraps an HTTP 429 Too Many Requests RPC status error.
func IsRateLimitErr(err error) bool {
	var se *rpcStatusError
	return errors.As(err, &se) && se.status == http.StatusTooManyRequests
}

func parseRetryAfter(val string) time.Duration {
	v := strings.TrimSpace(val)
	if v == "" {
		return 0
	}
	var d time.Duration
	if secs, err := strconv.ParseFloat(v, 64); err == nil {
		if math.IsNaN(secs) || math.IsInf(secs, 0) || secs <= 0 {
			return 0
		}
		if secs >= maxRetryAfter.Seconds() {
			return maxRetryAfter
		}
		d = time.Duration(secs * float64(time.Second))
	} else if t, err := http.ParseTime(v); err == nil {
		d = time.Until(t)
		if d <= 0 {
			return 0
		}
	} else {
		return 0
	}
	if d > maxRetryAfter {
		return maxRetryAfter
	}
	return d
}

func isRetryableRPCErr(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrResponseTooLarge) {
		return false
	}
	var se *rpcStatusError
	if errors.As(err, &se) {
		return se.status == http.StatusTooManyRequests || se.status >= 500
	}
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &syntaxErr) || errors.As(err, &typeErr) {
		return false
	}
	return true
}

func jitteredDelay(base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	// Apply +/-25% jitter around base delay.
	quarter := int64(base) / 4
	if quarter <= 0 {
		return base
	}
	delta := rand.Int64N(quarter*2+1) - quarter
	return time.Duration(int64(base) + delta)
}

func (c *Client) postJSONRetryIf(
	ctx context.Context,
	hc *http.Client,
	path string,
	reqBody any,
	respOut any,
	delays []time.Duration,
	shouldRetry func(context.Context, error) bool,
) error {
	var lastErr error
	for attempt := 0; attempt <= len(delays); attempt++ {
		if attempt > 0 {
			d := jitteredDelay(delays[attempt-1])
			var se *rpcStatusError
			if errors.As(lastErr, &se) && se.retryAfter > d {
				d = se.retryAfter
			}
			if d > 0 {
				timer := time.NewTimer(d)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				}
			}
		}
		err := c.postJSON(ctx, hc, path, reqBody, respOut)
		if err == nil {
			return nil
		}
		lastErr = err
		if IsRateLimitErr(err) {
			c.InvalidateModelsCache()
			c.mu.Lock()
			hook := c.onRateLimit
			c.mu.Unlock()
			if hook != nil {
				hook(path, http.StatusTooManyRequests)
			}
		}
		if attempt == len(delays) || shouldRetry == nil || !shouldRetry(ctx, err) {
			return err
		}
	}
	return lastErr
}

// postJSONRetry performs bounded jittered retries (default 2 retries: 150ms, 400ms)
// for idempotent read RPCs on transient transport or 429/5xx failures.
func (c *Client) postJSONRetry(ctx context.Context, hc *http.Client, path string, reqBody any, respOut any) error {
	delays := c.retryDelays
	if len(delays) == 0 {
		delays = []time.Duration{150 * time.Millisecond, 400 * time.Millisecond}
	}
	return c.postJSONRetryIf(ctx, hc, path, reqBody, respOut, delays, isRetryableRPCErr)
}

func (c *Client) writeDelays() []time.Duration {
	if len(c.writeRetryDelays) > 0 {
		return c.writeRetryDelays
	}
	return []time.Duration{500 * time.Millisecond, 1500 * time.Millisecond}
}

func (c *Client) postJSON(ctx context.Context, hc *http.Client, path string, reqBody any, respOut any) error {
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return fmt.Errorf("marshal %s: %w", path, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build request %s: %w", path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	if c.csrfToken != "" {
		req.Header.Set("x-codeium-csrf-token", c.csrfToken)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("rpc %s: %w", path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxRPCResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read %s response: %w", path, err)
	}
	if len(body) > maxRPCResponseBytes {
		return fmt.Errorf("read %s response: %w", path, ErrResponseTooLarge)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &rpcStatusError{
			path:       path,
			status:     resp.StatusCode,
			body:       strings.TrimSpace(string(body)),
			retryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		}
	}
	if respOut != nil && len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, respOut); err != nil {
			return fmt.Errorf("decode %s response: %w", path, err)
		}
	}
	return nil
}

// publicLabelAliases maps friendly public short names and slugs to canonical
// public display labels resolved dynamically against the live Antigravity catalog.
var publicLabelAliases = map[string]string{
	"pro-max":              "Gemini Pro Max",
	"gemini-pro-max":       "Gemini Pro Max",
	"pro-next":             "Gemini Pro Max",
	"gemini-pro-next":      "Gemini Pro Max",
	"pro":                  "Gemini Pro",
	"gemini-pro":           "Gemini Pro",
	"pro-high":             "Gemini Pro",
	"gemini-pro-high":      "Gemini Pro",
	"flash-next":           "Gemini Flash",
	"gemini-flash-next":    "Gemini Flash",
	"flash":                "Gemini Flash",
	"gemini-flash":         "Gemini Flash",
	"flash-lite":           "Gemini Flash Lite",
	"gemini-flash-lite":    "Gemini Flash Lite",
	"lite":                 "Gemini Flash Lite",
	"opus-max":             "Claude Opus (Max)",
	"claude-opus-max":      "Claude Opus (Max)",
	"opus-high":            "Claude Opus (High)",
	"claude-opus-high":     "Claude Opus (High)",
	"opus-medium":          "Claude Opus (Medium)",
	"claude-opus-medium":   "Claude Opus (Medium)",
	"opus-low":             "Claude Opus (Low)",
	"claude-opus-low":      "Claude Opus (Low)",
	"sonnet-max":           "Claude Sonnet (Max)",
	"claude-sonnet-max":    "Claude Sonnet (Max)",
	"sonnet-high":          "Claude Sonnet (High)",
	"claude-sonnet-high":   "Claude Sonnet (High)",
	"sonnet-medium":        "Claude Sonnet (Medium)",
	"claude-sonnet-medium": "Claude Sonnet (Medium)",
	"sonnet-low":           "Claude Sonnet (Low)",
	"claude-sonnet-low":    "Claude Sonnet (Low)",
	"sonnet":               "Claude Sonnet",
	"claude-sonnet":        "Claude Sonnet",
}

// variantQualifierTokens distinguish sibling model tiers so a base alias
// (e.g., "flash" -> "Gemini Flash" or "pro" -> "Gemini Pro") does not
// falsely token-match a distinct tier variant (e.g., "Gemini Flash Lite" or
// "Gemini Pro Max").
var variantQualifierTokens = []string{"lite", "next", "max", "orchestrator"}

func aliasTargetMatchesLabel(label, targetLabel string) bool {
	if strings.EqualFold(label, targetLabel) {
		return true
	}
	if !allTokensMatch(label, targetLabel) {
		return false
	}
	lTokens := normalizeModelTokens(label)
	tTokens := normalizeModelTokens(targetLabel)
	for _, q := range variantQualifierTokens {
		if slices.Contains(lTokens, q) && !slices.Contains(tTokens, q) {
			return false
		}
	}
	return true
}

var modelTokenReplacer = strings.NewReplacer(
	"(", " ",
	")", " ",
	"-", " ",
	"_", " ",
	"/", " ",
)

func normalizeModelTokens(s string) []string {
	return strings.Fields(modelTokenReplacer.Replace(strings.ToLower(s)))
}

// allTokensMatch reports whether every normalized token in query appears as a
// whole normalized token in label.
func allTokensMatch(label, query string) bool {
	qTokens := normalizeModelTokens(query)
	if len(qTokens) == 0 {
		return false
	}
	lTokens := normalizeModelTokens(label)
	for _, qt := range qTokens {
		if !slices.Contains(lTokens, qt) {
			return false
		}
	}
	return true
}

// allTokensPrefixMatch reports whether every normalized token in query is a
// prefix of at least one normalized token in label.
func allTokensPrefixMatch(label, query string) bool {
	qTokens := normalizeModelTokens(query)
	if len(qTokens) == 0 {
		return false
	}
	lTokens := normalizeModelTokens(label)
	for _, qt := range qTokens {
		matched := false
		for _, lt := range lTokens {
			if strings.HasPrefix(lt, qt) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// allTokensSubstringMatch reports whether every normalized token in query
// occurs as a substring of the normalized label.
func allTokensSubstringMatch(label, query string) bool {
	qTokens := normalizeModelTokens(query)
	if len(qTokens) == 0 {
		return false
	}
	normLabel := modelTokenReplacer.Replace(strings.ToLower(label))
	for _, qt := range qTokens {
		if !strings.Contains(normLabel, qt) {
			return false
		}
	}
	return true
}

// GetModels queries GetCascadeModelConfigData with a 60s TTL cache and singleflight deduplication.
func (c *Client) GetModels(ctx context.Context) ([]ModelInfo, error) {
	c.mu.Lock()
	if len(c.cachedModels) > 0 && time.Since(c.modelsFetched) < 60*time.Second {
		out := append([]ModelInfo(nil), c.cachedModels...)
		c.mu.Unlock()
		return out, nil
	}
	c.mu.Unlock()

	res, err := c.modelsFlight.Do(ctx, "models", func(fctx context.Context) ([]ModelInfo, error) {
		c.mu.Lock()
		if len(c.cachedModels) > 0 && time.Since(c.modelsFetched) < 60*time.Second {
			out := append([]ModelInfo(nil), c.cachedModels...)
			c.mu.Unlock()
			return out, nil
		}
		c.mu.Unlock()

		var resp struct {
			ClientModelConfigs []struct {
				Label        string `json:"label"`
				Disabled     bool   `json:"disabled"`
				ModelOrAlias struct {
					Model string `json:"model"`
				} `json:"modelOrAlias"`
				QuotaInfo *struct {
					RemainingFraction *float64 `json:"remainingFraction"`
					ResetTime         string   `json:"resetTime"`
				} `json:"quotaInfo"`
			} `json:"clientModelConfigs"`
			DefaultOverrideModelConfig struct {
				ModelOrAlias struct {
					Model string `json:"model"`
				} `json:"modelOrAlias"`
			} `json:"defaultOverrideModelConfig"`
		}
		if err := c.postJSONRetry(fctx, c.httpClient, lsServicePrefix+"GetCascadeModelConfigData", map[string]any{}, &resp); err != nil {
			return nil, err
		}
		defaultEnum := resp.DefaultOverrideModelConfig.ModelOrAlias.Model
		out := make([]ModelInfo, 0, len(resp.ClientModelConfigs))
		rawFracs := make([]*float64, 0, len(resp.ClientModelConfigs))
		for _, m := range resp.ClientModelConfigs {
			enumName := m.ModelOrAlias.Model
			if enumName == "" {
				continue
			}
			var hints []string
			for alias, targetLabel := range publicLabelAliases {
				if strings.EqualFold(m.Label, targetLabel) || (!m.Disabled && aliasTargetMatchesLabel(m.Label, targetLabel)) {
					hints = append(hints, alias)
				}
			}
			slices.Sort(hints)
			var quotaPct float64
			var quotaKnown bool
			var resetTime string
			var rawFrac *float64
			if m.QuotaInfo != nil {
				resetTime = m.QuotaInfo.ResetTime
				if m.QuotaInfo.RemainingFraction != nil {
					frac := *m.QuotaInfo.RemainingFraction
					rawFrac = &frac
					quotaKnown = true
					quotaPct = frac * 100
					if quotaPct < 0 {
						quotaPct = 0
					} else if quotaPct > 100 {
						quotaPct = 100
					}
				}
			}
			out = append(out, ModelInfo{
				Label:      m.Label,
				ModelEnum:  enumName,
				Disabled:   m.Disabled,
				QuotaPct:   quotaPct,
				QuotaKnown: quotaKnown,
				ResetTime:  resetTime,
				IsDefault:  enumName == defaultEnum,
				AliasHints: hints,
			})
			rawFracs = append(rawFracs, rawFrac)
		}

		c.enrichModelsQuotaMetadata(fctx, out, rawFracs)

		c.mu.Lock()
		c.cachedModels = append([]ModelInfo(nil), out...)
		c.modelsFetched = time.Now()
		c.mu.Unlock()
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	return append([]ModelInfo(nil), res...), nil
}

const (
	enrichmentTimeout     = 2 * time.Second
	enrichmentNegCacheTTL = 10 * time.Minute
)

type quotaBucketInfo struct {
	bucketID          string
	window            string
	groupDesc         string
	capacity          int64
	remainingFraction *float64
	resetTS           time.Time
	hasResetTS        bool
	groupLabels       []string
	groupUniqueBucket bool
}

func (c *Client) isNegCached(endpoint string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.negCache == nil {
		return false
	}
	until, ok := c.negCache[endpoint]
	if !ok {
		return false
	}
	if time.Now().After(until) {
		delete(c.negCache, endpoint)
		return false
	}
	return true
}

func (c *Client) setNegCached(endpoint string, ttl time.Duration) {
	c.mu.Lock()
	if c.negCache == nil {
		c.negCache = make(map[string]time.Time)
	}
	c.negCache[endpoint] = time.Now().Add(ttl)
	c.mu.Unlock()
}

func isUnsupportedEndpointErr(err error) bool {
	var se *rpcStatusError
	if !errors.As(err, &se) {
		return false
	}
	if se.status == http.StatusNotFound || se.status == http.StatusNotImplemented {
		return true
	}
	low := strings.ToLower(se.body)
	return strings.Contains(low, `"unimplemented"`) || strings.Contains(low, `"not_found"`)
}

func (c *Client) enrichModelsQuotaMetadata(ctx context.Context, models []ModelInfo, rawFracs []*float64) {
	if len(models) == 0 {
		return
	}
	timeout := c.enrichmentTimeout
	if timeout <= 0 {
		timeout = enrichmentTimeout
	}
	ectx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	summaryPath := lsServicePrefix + "RetrieveUserQuotaSummary"
	availPath := lsServicePrefix + "GetAvailableModels"

	var (
		wg           sync.WaitGroup
		buckets      []quotaBucketInfo
		enumToBucket map[string]string
	)

	if !c.isNegCached(summaryPath) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b, err := c.fetchQuotaSummary(ectx, summaryPath)
			if err != nil {
				if isUnsupportedEndpointErr(err) {
					c.setNegCached(summaryPath, enrichmentNegCacheTTL)
				}
				return
			}
			buckets = b
		}()
	}

	if !c.isNegCached(availPath) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, err := c.fetchAvailableModelBuckets(ectx, availPath)
			if err != nil {
				if isUnsupportedEndpointErr(err) {
					c.setNegCached(availPath, enrichmentNegCacheTTL)
				}
				return
			}
			enumToBucket = m
		}()
	}

	wg.Wait()
	if len(buckets) == 0 && len(enumToBucket) == 0 {
		return
	}

	byBucketID := make(map[string]quotaBucketInfo, len(buckets))
	for _, b := range buckets {
		if _, exists := byBucketID[b.bucketID]; !exists {
			byBucketID[b.bucketID] = b
		}
	}

	for i := range models {
		if bid := enumToBucket[models[i].ModelEnum]; bid != "" {
			models[i].BucketID = bid
			if b, ok := byBucketID[bid]; ok {
				applyBucketMetadata(&models[i], b)
			}
		} else if len(buckets) > 0 {
			matched := matchBucketByResetAndFrac(models[i].ResetTime, rawFracs[i], buckets)
			if matched == nil && models[i].Label != "" {
				matched = matchBucketByGroupLabel(models[i].Label, buckets)
			}
			if matched != nil {
				applyBucketMetadata(&models[i], *matched)
			}
		}

		if models[i].BucketID != "" {
			if strings.Contains(strings.ToLower(models[i].BucketID), "wtu") {
				models[i].QuotaUnit = "WTU"
			} else {
				models[i].QuotaUnit = "calls"
			}
		}
	}
}

func applyBucketMetadata(m *ModelInfo, b quotaBucketInfo) {
	m.BucketID = b.bucketID
	if b.window != "" {
		m.QuotaWindow = b.window
	}
	if b.capacity > 0 {
		m.QuotaCapacity = b.capacity
	}
	if b.groupDesc != "" {
		m.QuotaGroupDesc = b.groupDesc
	}
}

func matchBucketByResetAndFrac(resetTime string, frac *float64, buckets []quotaBucketInfo) *quotaBucketInfo {
	if frac == nil || *frac >= 1.0 {
		return nil
	}
	mReset, ok := parseRFC3339Time(resetTime)
	if !ok {
		return nil
	}
	var picked *quotaBucketInfo
	for idx := range buckets {
		b := &buckets[idx]
		if !b.hasResetTS || b.remainingFraction == nil || *b.remainingFraction >= 1.0 {
			continue
		}
		diff := b.resetTS.Sub(mReset)
		if diff < 0 {
			diff = -diff
		}
		if diff > time.Second {
			continue
		}
		if math.Abs(*b.remainingFraction-*frac) > 1e-4 {
			continue
		}
		if picked == nil {
			picked = b
		} else if picked.bucketID != b.bucketID {
			return nil
		}
	}
	return picked
}

func matchBucketByGroupLabel(label string, buckets []quotaBucketInfo) *quotaBucketInfo {
	var picked *quotaBucketInfo
	for idx := range buckets {
		b := &buckets[idx]
		if !b.groupUniqueBucket || !containsFold(b.groupLabels, label) {
			continue
		}
		if picked == nil {
			picked = b
		} else if picked.bucketID != b.bucketID {
			return nil
		}
	}
	return picked
}

func containsFold(items []string, target string) bool {
	for _, it := range items {
		if strings.EqualFold(it, target) {
			return true
		}
	}
	return false
}

type quotaSummaryGroup struct {
	DisplayName string `json:"displayName"`
	Description string `json:"description"`
	Buckets     []struct {
		BucketID          string          `json:"bucketId"`
		DisplayName       string          `json:"displayName"`
		Description       string          `json:"description"`
		Disabled          bool            `json:"disabled"`
		RemainingFraction *float64        `json:"remainingFraction"`
		ResetTime         string          `json:"resetTime"`
		Window            string          `json:"window"`
		Capacity          json.RawMessage `json:"capacity"`
		QuotaCapacity     json.RawMessage `json:"quotaCapacity"`
		TotalAmount       json.RawMessage `json:"totalAmount"`
	} `json:"buckets"`
}

type quotaSummaryPayload struct {
	Groups []quotaSummaryGroup `json:"groups"`
}

func (c *Client) fetchQuotaSummary(ctx context.Context, path string) ([]quotaBucketInfo, error) {
	var raw struct {
		Groups       json.RawMessage      `json:"groups"`
		Response     *quotaSummaryPayload `json:"response"`
		QuotaSummary *quotaSummaryPayload `json:"quotaSummary"`
	}
	if err := c.postJSON(ctx, c.httpClient, path, map[string]any{}, &raw); err != nil {
		return nil, err
	}
	var groups []quotaSummaryGroup
	if len(bytes.TrimSpace(raw.Groups)) > 0 {
		_ = json.Unmarshal(raw.Groups, &groups)
	} else if raw.Response != nil && len(raw.Response.Groups) > 0 {
		groups = raw.Response.Groups
	} else if raw.QuotaSummary != nil && len(raw.QuotaSummary.Groups) > 0 {
		groups = raw.QuotaSummary.Groups
	}
	if len(groups) == 0 {
		return nil, nil
	}

	var out []quotaBucketInfo
	for _, g := range groups {
		groupDesc := strings.TrimSpace(g.Description)
		labels := parseQuotaGroupLabels(groupDesc)
		uniqueIDs := make(map[string]struct{}, len(g.Buckets))
		for _, b := range g.Buckets {
			if b.Disabled {
				continue
			}
			bid := strings.TrimSpace(b.BucketID)
			if bid != "" {
				uniqueIDs[bid] = struct{}{}
			}
		}
		groupUnique := len(uniqueIDs) == 1
		for _, b := range g.Buckets {
			if b.Disabled {
				continue
			}
			bid := strings.TrimSpace(b.BucketID)
			if bid == "" {
				continue
			}
			var frac *float64
			if b.RemainingFraction != nil {
				v := *b.RemainingFraction
				frac = &v
			}
			resetTS, hasReset := parseRFC3339Time(b.ResetTime)
			desc := groupDesc
			if desc == "" {
				desc = strings.TrimSpace(b.Description)
			}
			out = append(out, quotaBucketInfo{
				bucketID:          bid,
				window:            strings.TrimSpace(b.Window),
				groupDesc:         desc,
				capacity:          parseOptionalInt64(b.Capacity, b.QuotaCapacity, b.TotalAmount),
				remainingFraction: frac,
				resetTS:           resetTS,
				hasResetTS:        hasReset,
				groupLabels:       labels,
				groupUniqueBucket: groupUnique,
			})
		}
	}
	return out, nil
}

type availModelEntry struct {
	Model              string `json:"model"`
	ModelEnum          string `json:"modelEnum"`
	QuotaBucketName    string `json:"quotaBucketName"`
	QuotaBucketNameAlt string `json:"quota_bucket_name"`
	ModelOrAlias       struct {
		Model string `json:"model"`
	} `json:"modelOrAlias"`
	ModelOrAliasAlt struct {
		Model string `json:"model"`
	} `json:"model_or_alias"`
	BeyondModelInfo struct {
		QuotaBucketName string `json:"quotaBucketName"`
		QuotaBucket     string `json:"quotaBucket"`
		Model           string `json:"model"`
	} `json:"beyondModelInfo"`
	BeyondModelInfoAlt struct {
		QuotaBucketName string `json:"quota_bucket_name"`
		QuotaBucket     string `json:"quota_bucket"`
		Model           string `json:"model"`
	} `json:"beyond_model_info"`
	QuotaInfo struct {
		QuotaBucketName string `json:"quotaBucketName"`
	} `json:"quotaInfo"`
}

func (e availModelEntry) bucketName() string {
	for _, s := range []string{
		e.BeyondModelInfo.QuotaBucketName,
		e.BeyondModelInfoAlt.QuotaBucketName,
		e.BeyondModelInfo.QuotaBucket,
		e.BeyondModelInfoAlt.QuotaBucket,
		e.QuotaBucketName,
		e.QuotaBucketNameAlt,
		e.QuotaInfo.QuotaBucketName,
	} {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func (e availModelEntry) modelID() string {
	for _, s := range []string{
		e.ModelOrAlias.Model,
		e.ModelOrAliasAlt.Model,
		e.ModelEnum,
		e.Model,
		e.BeyondModelInfo.Model,
		e.BeyondModelInfoAlt.Model,
	} {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func (c *Client) fetchAvailableModelBuckets(ctx context.Context, path string) (map[string]string, error) {
	var raw struct {
		Models   json.RawMessage `json:"models"`
		Response *struct {
			Models json.RawMessage `json:"models"`
		} `json:"response"`
	}
	if err := c.postJSON(ctx, c.httpClient, path, map[string]any{}, &raw); err != nil {
		return nil, err
	}
	modelsRaw := bytes.TrimSpace(raw.Models)
	if len(modelsRaw) == 0 && raw.Response != nil {
		modelsRaw = bytes.TrimSpace(raw.Response.Models)
	}
	if len(modelsRaw) == 0 || bytes.Equal(modelsRaw, []byte("null")) {
		return nil, nil
	}

	out := make(map[string]string)
	switch modelsRaw[0] {
	case '{':
		var entries map[string]availModelEntry
		if err := json.Unmarshal(modelsRaw, &entries); err != nil {
			return nil, nil
		}
		for key, entry := range entries {
			bucket := entry.bucketName()
			if bucket == "" {
				continue
			}
			if id := entry.modelID(); id != "" {
				out[id] = bucket
			}
			if k := strings.TrimSpace(key); k != "" {
				if _, exists := out[k]; !exists {
					out[k] = bucket
				}
			}
		}
	case '[':
		var entries []availModelEntry
		if err := json.Unmarshal(modelsRaw, &entries); err != nil {
			return nil, nil
		}
		for _, entry := range entries {
			bucket := entry.bucketName()
			if bucket == "" {
				continue
			}
			if id := entry.modelID(); id != "" {
				out[id] = bucket
			}
		}
	}
	return out, nil
}

func parseQuotaGroupLabels(desc string) []string {
	s := strings.TrimSpace(desc)
	if s == "" {
		return nil
	}
	const marker = "models within this group:"
	if idx := strings.Index(strings.ToLower(s), marker); idx >= 0 {
		s = s[idx+len(marker):]
	}
	var labels []string
	depth := 0
	start := 0
	flush := func(end int) {
		item := strings.TrimSpace(s[start:end])
		item = strings.TrimSpace(strings.TrimRight(item, "."))
		if item != "" {
			labels = append(labels, item)
		}
	}
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',', ';', '\n':
			if depth == 0 {
				flush(i)
				start = i + 1
			}
		}
	}
	flush(len(s))
	return labels
}

func parseRFC3339Time(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

func parseOptionalInt64(raws ...json.RawMessage) int64 {
	for _, r := range raws {
		b := bytes.TrimSpace(r)
		if len(b) == 0 || bytes.Equal(b, []byte("null")) {
			continue
		}
		var i int64
		if err := json.Unmarshal(b, &i); err == nil && i > 0 {
			return i
		}
		var s string
		if err := json.Unmarshal(b, &s); err == nil {
			if parsed, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil && parsed > 0 {
				return parsed
			}
		}
		var f float64
		if err := json.Unmarshal(b, &f); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && f > 0 {
			return int64(f)
		}
	}
	return 0
}

// ResolveModel resolves a display label, slug, short alias, or enum name
// against the live Antigravity Language Server model catalog.
func (c *Client) ResolveModel(ctx context.Context, query string) (ResolvedModel, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return ResolvedModel{}, nil
	}
	models, err := c.GetModels(ctx)
	if err != nil {
		// When the Language Server is unreachable, allow explicit MODEL_* passthrough only.
		if strings.HasPrefix(q, "MODEL_") {
			return ResolvedModel{Enum: q, Label: q}, nil
		}
		return ResolvedModel{}, fmt.Errorf("resolve model %q via live Antigravity model catalog (start Antigravity or pass an explicit MODEL_* enum): %w", q, err)
	}

	low := strings.ToLower(q)
	// 1. Exact enum or exact label match in live catalog.
	for _, m := range models {
		if m.ModelEnum == q || strings.EqualFold(m.Label, q) {
			var warn string
			if m.Disabled {
				warn = fmt.Sprintf("model %q (%s) is currently disabled in catalog", m.Label, m.ModelEnum)
			}
			return ResolvedModel{Enum: m.ModelEnum, Label: m.Label, Warning: warn}, nil
		}
	}
	// 2. Public alias lookup resolved strictly against the live catalog.
	if targetLabel, ok := publicLabelAliases[low]; ok {
		for _, m := range models {
			if strings.EqualFold(m.Label, targetLabel) {
				var warn string
				if m.Disabled {
					warn = fmt.Sprintf("model %q (%s) is currently disabled in catalog", m.Label, m.ModelEnum)
				}
				return ResolvedModel{Enum: m.ModelEnum, Label: m.Label, Warning: warn}, nil
			}
		}
		for _, m := range models {
			if m.Disabled {
				continue
			}
			if aliasTargetMatchesLabel(m.Label, targetLabel) {
				return ResolvedModel{Enum: m.ModelEnum, Label: m.Label}, nil
			}
		}
		for _, m := range models {
			if m.Disabled {
				continue
			}
			if aliasTargetMatchesLabel(m.Label, low) {
				return ResolvedModel{Enum: m.ModelEnum, Label: m.Label}, nil
			}
		}
		return ResolvedModel{}, fmt.Errorf("model %q (%s) not found in live Antigravity model catalog", query, targetLabel)
	}
	// 3. Normalized fuzzy token match across enabled catalog entries.
	for _, matchFn := range []func(label, query string) bool{
		allTokensMatch,
		allTokensPrefixMatch,
		allTokensSubstringMatch,
	} {
		for _, m := range models {
			if m.Disabled {
				continue
			}
			if matchFn(m.Label, low) {
				return ResolvedModel{Enum: m.ModelEnum, Label: m.Label}, nil
			}
		}
	}
	// 4. Explicit MODEL_* enum passthrough with warning when absent from dropdown catalog.
	if strings.HasPrefix(q, "MODEL_") {
		return ResolvedModel{Enum: q, Label: q, Warning: "model enum not present in live dropdown catalog"}, nil
	}
	return ResolvedModel{}, fmt.Errorf("unknown model %q (not found in live Antigravity model catalog)", query)
}

// GetSlashCommand fetches and caches a SlashCommandInfo (e.g. "swarm") via GetSlashCommands
// with singleflight deduplication.
func (c *Client) GetSlashCommand(ctx context.Context, cascadeID, name string) (*SlashCommandInfo, error) {
	key := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(name), "/"))
	c.mu.Lock()
	if hit, ok := c.slashCache[key]; ok {
		cp := *hit
		c.mu.Unlock()
		return &cp, nil
	}
	c.mu.Unlock()

	res, err := c.slashFlight.Do(ctx, key, func(fctx context.Context) (*SlashCommandInfo, error) {
		c.mu.Lock()
		if hit, ok := c.slashCache[key]; ok {
			cp := *hit
			c.mu.Unlock()
			return &cp, nil
		}
		c.mu.Unlock()

		reqBody := map[string]any{}
		if cascadeID != "" {
			reqBody["cascadeId"] = cascadeID
		}
		var resp struct {
			Commands []struct {
				Name            string            `json:"name"`
				ModelFacingText string            `json:"modelFacingText"`
				Type            string            `json:"type"`
				Icon            string            `json:"icon"`
				DefinitionPath  string            `json:"definitionPath"`
				DisplayName     string            `json:"displayName"`
				Logo            string            `json:"logo"`
				Plugin          map[string]any    `json:"plugin"`
				Info            *SlashCommandInfo `json:"info"`
			} `json:"commands"`
		}
		if err := c.postJSONRetry(fctx, c.httpClient, lsServicePrefix+"GetSlashCommands", reqBody, &resp); err != nil {
			return nil, err
		}
		for _, cmd := range resp.Commands {
			info := cmd.Info
			if info == nil {
				info = &SlashCommandInfo{
					Name:            cmd.Name,
					ModelFacingText: cmd.ModelFacingText,
					Type:            cmd.Type,
					Icon:            cmd.Icon,
					DefinitionPath:  cmd.DefinitionPath,
					DisplayName:     cmd.DisplayName,
					Logo:            cmd.Logo,
					Plugin:          cmd.Plugin,
				}
			}
			if strings.EqualFold(info.Name, key) {
				c.mu.Lock()
				c.slashCache[key] = info
				c.mu.Unlock()
				cp := *info
				return &cp, nil
			}
		}
		return nil, fmt.Errorf("slash command %q not found", name)
	})
	if err != nil {
		return nil, err
	}
	cp := *res
	return &cp, nil
}

// StartCascade creates a real first-class top-level Antigravity conversation.
func (c *Client) StartCascade(ctx context.Context, params StartCascadeParams) (string, error) {
	reqBody := map[string]any{
		"source":          "CORTEX_TRAJECTORY_SOURCE_JETBOX",
		"trajectoryType":  "CORTEX_TRAJECTORY_TYPE_CASCADE",
		"interactionMode": "INTERACTION_MODE_INTERACTIVE",
	}
	if params.AgentName != "" && params.AgentName != "default" {
		reqBody["agentScriptItem"] = map[string]any{
			"name": params.AgentName,
		}
	}
	if params.RequestedModel != "" {
		reqBody["requestedModel"] = params.RequestedModel
	}
	if len(params.WorkspaceURIs) > 0 {
		reqBody["workspaceUris"] = params.WorkspaceURIs
	}
	if len(params.Tags) > 0 {
		reqBody["tags"] = params.Tags
	}
	if params.ForkFromID != "" {
		reqBody["baseTrajectoryIdentifier"] = map[string]any{
			"forkFrom": map[string]any{
				"cascadeId": params.ForkFromID,
				"stepIndex": params.ForkStepIndex,
			},
		}
	}
	var resp struct {
		CascadeID string `json:"cascadeId"`
	}
	// StartCascade has no idempotency key; retry strictly on HTTP 429 (not 503/transport errors)
	// to avoid creating orphaned duplicate cascades.
	if err := c.postJSONRetryIf(ctx, c.httpClient, lsServicePrefix+"StartCascade", reqBody, &resp, c.writeDelays(), func(rctx context.Context, err error) bool {
		if rctx.Err() != nil {
			return false
		}
		var se *rpcStatusError
		return errors.As(err, &se) && se.status == http.StatusTooManyRequests
	}); err != nil {
		return "", err
	}
	if resp.CascadeID == "" {
		return "", errors.New("StartCascade returned empty cascadeId")
	}
	if params.Title != "" {
		cid := resp.CascadeID
		title := params.Title
		go func() {
			tctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = c.setConversationTitle(tctx, cid, title)
		}()
	}
	return resp.CascadeID, nil
}

func (c *Client) setConversationTitle(ctx context.Context, cascadeID, title string) error {
	reqBody := map[string]any{
		"conversationId": cascadeID,
		"annotations": map[string]any{
			"title": title,
		},
	}
	return c.postJSON(ctx, c.httpClient, productServicePrefix+"UpdateConversation", reqBody, nil)
}

// SendUserCascadeMessage submits a turn prompt to cascadeID, optionally switching planModel
// and attaching the native /swarm SlashCommandScopeItem.
func (c *Client) SendUserCascadeMessage(ctx context.Context, params SendMessageParams) error {
	var items []map[string]any
	promptText := params.Prompt
	wantsSwarm := params.Swarm || strings.HasPrefix(strings.TrimSpace(promptText), "/swarm")
	if wantsSwarm {
		trimmed := strings.TrimSpace(promptText)
		if strings.HasPrefix(trimmed, "/swarm") {
			promptText = strings.TrimSpace(strings.TrimPrefix(trimmed, "/swarm"))
		}
		if info, err := c.GetSlashCommand(ctx, params.CascadeID, "swarm"); err == nil && info != nil {
			items = append(items, map[string]any{
				"item": map[string]any{
					"slashCommand": map[string]any{
						"info": info,
					},
				},
			})
			items = append(items, map[string]any{"text": " " + promptText})
		} else {
			// Fallback if GetSlashCommands did not return swarm info: keep explicit /swarm directive.
			items = append(items, map[string]any{"text": "/swarm " + promptText})
		}
	} else {
		items = append(items, map[string]any{"text": promptText})
	}

	reqBody := map[string]any{
		"cascadeId": params.CascadeID,
		"items":     items,
		"blocking":  false,
	}
	if params.ClientMessageID != "" {
		reqBody["clientMessageId"] = params.ClientMessageID
	}
	if params.PlanModel != "" {
		reqBody["cascadeConfig"] = map[string]any{
			"plannerConfig": map[string]any{
				"planModel": params.PlanModel,
			},
		}
	}
	var err error
	if params.ClientMessageID != "" {
		// Retry on 429/503 ONLY when ClientMessageID makes delivery idempotent.
		err = c.postJSONRetryIf(ctx, c.httpClient, lsServicePrefix+"SendUserCascadeMessage", reqBody, nil, c.writeDelays(), func(rctx context.Context, rerr error) bool {
			if rctx.Err() != nil {
				return false
			}
			var se *rpcStatusError
			return errors.As(rerr, &se) && (se.status == http.StatusTooManyRequests || se.status == http.StatusServiceUnavailable)
		})
	} else {
		err = c.postJSONRetryIf(ctx, c.httpClient, lsServicePrefix+"SendUserCascadeMessage", reqBody, nil, nil, nil)
	}
	if err != nil {
		return err
	}
	c.patchTrajectoryLocked(params.CascadeID, func(s *TrajectorySummary) {
		s.Status = "CASCADE_RUN_STATUS_RUNNING"
	})
	return nil
}

// WaitForConversationFullyIdle blocks until cascadeID AND all local descendant subagents/swarm
// workers, non-daemon background tasks, and pending board messages settle cleanly.
func (c *Client) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, returnOnError bool) (bool, error) {
	reqBody := map[string]any{
		"conversationId":           cascadeID,
		"inactivityTimeoutSeconds": 0,
		"returnOnExecutorError":    returnOnError,
	}
	var resp struct {
		TimedOut bool `json:"timedOut"`
	}
	if err := c.postJSON(ctx, c.waitClient, lsServicePrefix+"WaitForConversationFullyIdle", reqBody, &resp); err != nil {
		return false, err
	}
	return resp.TimedOut, nil
}

func cloneTrajectoryMap(src map[string]TrajectorySummary) map[string]TrajectorySummary {
	if src == nil {
		return nil
	}
	out := make(map[string]TrajectorySummary, len(src))
	for k, v := range src {
		if len(v.WaitingSteps) > 0 {
			ws := make([]WaitingStep, len(v.WaitingSteps))
			copy(ws, v.WaitingSteps)
			v.WaitingSteps = ws
		}
		out[k] = v
	}
	return out
}

// GetAllCascadeTrajectories retrieves summaries (including waiting_steps and parent relationships)
// across all active conversations and subtrajectories (swarm workers), backed by a shared
// adaptive TTL (400ms..1500ms) + singleflight cache so watchdog, wakeRouter, supervisor,
// and usage polling coalesce redundant LS RPCs.
func (c *Client) GetAllCascadeTrajectories(ctx context.Context) (map[string]TrajectorySummary, error) {
	c.trajMu.Lock()
	ttl := c.effectiveTrajTTLLocked()
	if c.cachedTrajs != nil && time.Since(c.trajsFetched) < ttl {
		cp := cloneTrajectoryMap(c.cachedTrajs)
		c.trajMu.Unlock()
		return cp, nil
	}
	c.trajMu.Unlock()

	res, err := c.trajFlight.Do(ctx, "all", func(fctx context.Context) (map[string]TrajectorySummary, error) {
		c.trajMu.Lock()
		ttl := c.effectiveTrajTTLLocked()
		if c.cachedTrajs != nil && time.Since(c.trajsFetched) < ttl {
			cp := cloneTrajectoryMap(c.cachedTrajs)
			c.trajMu.Unlock()
			return cp, nil
		}
		c.trajMu.Unlock()
		return c.fetchAllCascadeTrajectories(fctx)
	})
	if err != nil {
		return nil, err
	}
	return cloneTrajectoryMap(res), nil
}

// GetAllCascadeTrajectoriesFresh bypasses the cached TTL to fetch fresh summaries
// while still coalescing concurrent fresh requests via singleflight.
func (c *Client) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]TrajectorySummary, error) {
	res, err := c.trajFlight.Do(ctx, "fresh", func(fctx context.Context) (map[string]TrajectorySummary, error) {
		return c.fetchAllCascadeTrajectories(fctx)
	})
	if err != nil {
		return nil, err
	}
	return cloneTrajectoryMap(res), nil
}

func (c *Client) fetchAllCascadeTrajectories(ctx context.Context) (map[string]TrajectorySummary, error) {
	c.trajMu.Lock()
	c.nextFetchSeq++
	mySeq := c.nextFetchSeq
	startEpoch := c.trajEpoch
	c.trajMu.Unlock()

	reqBody := map[string]any{
		"excludeSubtrajectories": false,
	}
	var resp struct {
		TrajectorySummaries map[string]struct {
			TrajectoryID string `json:"trajectoryId"`
			Status       string `json:"status"`
			StepCount    uint32 `json:"stepCount"`
			NotFullyIdle bool   `json:"notFullyIdle"`
			Killed       bool   `json:"killed"`
			Metadata     struct {
				ParentConversationID string `json:"parentConversationId"`
				RootConversationID   string `json:"rootConversationId"`
			} `json:"trajectoryMetadata"`
			WaitingSteps []struct {
				StepIndex uint32         `json:"stepIndex"`
				Step      map[string]any `json:"step"`
			} `json:"waitingSteps"`
		} `json:"trajectorySummaries"`
	}
	if err := c.postJSONRetry(ctx, c.httpClient, lsServicePrefix+"GetAllCascadeTrajectories", reqBody, &resp); err != nil {
		return nil, err
	}
	out := make(map[string]TrajectorySummary, len(resp.TrajectorySummaries))
	for cid, raw := range resp.TrajectorySummaries {
		ws := make([]WaitingStep, 0, len(raw.WaitingSteps))
		for _, w := range raw.WaitingSteps {
			ws = append(ws, parseWaitingStep(cid, raw.TrajectoryID, w.StepIndex, w.Step))
		}
		out[cid] = TrajectorySummary{
			CascadeID:            cid,
			TrajectoryID:         raw.TrajectoryID,
			Status:               raw.Status,
			StepCount:            raw.StepCount,
			NotFullyIdle:         raw.NotFullyIdle,
			ParentConversationID: raw.Metadata.ParentConversationID,
			RootConversationID:   raw.Metadata.RootConversationID,
			Killed:               raw.Killed,
			WaitingSteps:         ws,
		}
	}

	c.trajMu.Lock()
	if c.trajEpoch == startEpoch && mySeq > c.trajsFetchSeq {
		c.cachedTrajs = cloneTrajectoryMap(out)
		c.trajsFetched = time.Now()
		c.trajsFetchSeq = mySeq
	}
	c.trajMu.Unlock()
	return out, nil
}

type cascadeTrajectoryResp struct {
	Status        string `json:"status"`
	NumTotalSteps uint32 `json:"numTotalSteps"`
	Trajectory    struct {
		TrajectoryID string           `json:"trajectoryId"`
		Steps        []map[string]any `json:"steps"`
	} `json:"trajectory"`
}

func (c *Client) fetchCascadeTrajectory(ctx context.Context, cascadeID string) (*cascadeTrajectoryResp, error) {
	reqBody := map[string]any{
		"cascadeId": cascadeID,
	}
	var resp cascadeTrajectoryResp
	if err := c.postJSONRetry(ctx, c.httpClient, lsServicePrefix+"GetCascadeTrajectory", reqBody, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// GetCascadeTrajectory fetches the full trajectory for cascadeID and extracts the
// final non-empty assistant response, step count, and any waiting steps.
func (c *Client) GetCascadeTrajectory(ctx context.Context, cascadeID string) (*TrajectorySnapshot, error) {
	resp, err := c.fetchCascadeTrajectory(ctx, cascadeID)
	if err != nil {
		return nil, err
	}
	snap := &TrajectorySnapshot{
		CascadeID:    cascadeID,
		TrajectoryID: resp.Trajectory.TrajectoryID,
		Status:       resp.Status,
		StepCount:    int32(len(resp.Trajectory.Steps)),
	}
	if int32(resp.NumTotalSteps) > snap.StepCount {
		snap.StepCount = int32(resp.NumTotalSteps)
	}
	for idx, step := range resp.Trajectory.Steps {
		if strVal(step["status"]) == "CORTEX_STEP_STATUS_WAITING" {
			snap.WaitingSteps = append(snap.WaitingSteps, parseWaitingStep(cascadeID, snap.TrajectoryID, uint32(idx), step))
		}
	}
	for i := len(resp.Trajectory.Steps) - 1; i >= 0; i-- {
		step := resp.Trajectory.Steps[i]
		tp := strVal(step["type"])
		if tp == "CORTEX_STEP_TYPE_ERROR_MESSAGE" && snap.LastError == "" && snap.LastReply == "" {
			if em, ok := step["errorMessage"].(map[string]any); ok {
				if inner, ok := em["error"].(map[string]any); ok {
					snap.LastError = strings.TrimSpace(strVal(inner["userErrorMessage"]))
				}
			}
			continue
		}
		if tp != "CORTEX_STEP_TYPE_PLANNER_RESPONSE" {
			continue
		}
		pr, _ := step["plannerResponse"].(map[string]any)
		if pr == nil {
			continue
		}
		if mod := strings.TrimSpace(strVal(pr["modifiedResponse"])); mod != "" {
			snap.LastReply = mod
			break
		}
		if text := strings.TrimSpace(strVal(pr["response"])); text != "" {
			snap.LastReply = text
			break
		}
	}
	return snap, nil
}

const (
	maxSessionRecentSteps  = 8
	maxSessionReplyExcerpt = 240
	maxSessionErrorExcerpt = 512
	maxSessionStepDetail   = 160
)

// GetCascadeSessionState extracts structured step counts, active mutating tool
// state, recent errors, compact step tail, and token usage for cascadeID.
func (c *Client) GetCascadeSessionState(ctx context.Context, cascadeID string) (*SessionState, error) {
	if c == nil {
		return nil, errors.New("lsclient: nil client")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cid := strings.TrimSpace(cascadeID)
	if cid == "" {
		return nil, errors.New("lsclient: cascadeId is required")
	}

	var (
		trajResp *cascadeTrajectoryResp
		trajErr  error
		usage    *TokenUsage
		usageErr error
		wg       sync.WaitGroup
	)
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()

	wg.Add(2)
	go func() {
		defer wg.Done()
		trajResp, trajErr = c.fetchCascadeTrajectory(rctx, cid)
		if trajErr != nil {
			cancel()
		}
	}()
	go func() {
		defer wg.Done()
		usage, usageErr = c.GetCascadeTokenUsage(rctx, cid)
	}()
	wg.Wait()

	if trajErr != nil {
		return nil, trajErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if usageErr != nil && (errors.Is(usageErr, context.Canceled) || errors.Is(usageErr, context.DeadlineExceeded)) {
		return nil, usageErr
	}

	state := buildSessionState(cid, trajResp)
	if usageErr == nil && usage != nil {
		state.Usage = usage
	}
	return state, nil
}

func buildSessionState(cascadeID string, resp *cascadeTrajectoryResp) *SessionState {
	state := &SessionState{CascadeID: cascadeID}
	if resp == nil {
		return state
	}
	steps := resp.Trajectory.Steps
	state.TrajectoryID = resp.Trajectory.TrajectoryID
	state.Status = resp.Status
	state.StepCount = max(len(steps), int(resp.NumTotalSteps))

	n := len(steps)
	if n == 0 {
		return state
	}
	recentErrStart := max(0, n-4)
	recentStepStart := max(0, n-maxSessionRecentSteps)
	recent := make([]SessionStepSummary, 0, n-recentStepStart)

	for idx, step := range steps {
		cs := classifySessionStep(idx, step)
		switch cs.summary.Category {
		case "user":
			state.UserTurns++
		case "planner":
			state.PlannerResponses++
		case "read":
			state.ReadSteps++
		case "edit":
			state.EditSteps++
		case "command":
			state.CommandSteps++
		case "mcp":
			state.MCPSteps++
		}
		if cs.isWaiting {
			state.WaitingStepCount++
		}
		if cs.isErr {
			state.ErrorSteps++
			if idx >= recentErrStart {
				state.RecentErrors++
			}
			if cs.errMsg != "" {
				state.LastError = truncateSessionText(cs.errMsg, maxSessionErrorExcerpt)
			}
		}
		if cs.reply != "" {
			state.LastReplyExcerpt = truncateSessionText(cs.reply, maxSessionReplyExcerpt)
		}
		if cs.reporting {
			state.ReportingWork = true
		}
		if cs.contractPut {
			state.ContractToolCalled = true
		}
		if idx >= recentStepStart {
			recent = append(recent, cs.summary)
		}
		// Any active mutating step (not only the tail step) keeps the gate
		// engaged across parallel tool calls, while a subsequent completed
		// planner turn clears stale active tool state from earlier turns.
		if cs.isActive && cs.summary.Mutating &&
			(cs.summary.Category == "edit" || cs.summary.Category == "command" || cs.summary.Category == "mcp") {
			state.ActiveMutatingTool = true
		} else if cs.summary.Category == "planner" && cs.isDone {
			state.ActiveMutatingTool = false
		}
	}
	if len(recent) > 0 {
		state.RecentSteps = recent
	}
	return state
}

type classifiedSessionStep struct {
	summary     SessionStepSummary
	reply       string
	errMsg      string
	isWaiting   bool
	isErr       bool
	isActive    bool
	isDone      bool
	reporting   bool
	contractPut bool
}

func classifySessionStep(idx int, step map[string]any) classifiedSessionStep {
	rawType := strings.TrimSpace(strVal(step["type"]))
	rawStatus := strings.TrimSpace(strVal(step["status"]))
	shortType := strings.TrimPrefix(strings.ToUpper(rawType), "CORTEX_STEP_TYPE_")

	cs := classifiedSessionStep{
		summary: SessionStepSummary{
			Type:      rawType,
			Status:    rawStatus,
			StepIndex: idx,
		},
		isWaiting: isWaitingStepStatus(rawStatus),
		isActive:  isActiveStepStatus(rawStatus),
		isDone:    isDoneStepStatus(rawStatus),
	}
	isErrStatus := isErrorStepStatus(rawStatus)

	var rawTarget string
	switch {
	case shortType == "USER_INPUT" || shortType == "USER_MESSAGE" || shortType == "USER":
		cs.summary.Category = "user"

	case shortType == "PLANNER_RESPONSE" || shortType == "AGENT_MESSAGE":
		cs.summary.Category = "planner"
		if pr := jMap(step["plannerResponse"]); pr != nil {
			cs.reply = firstNonEmpty(strVal(pr["modifiedResponse"]), strVal(pr["response"]), strVal(pr["text"]))
			for _, rawTC := range sliceVal(pr["toolCalls"]) {
				if tc := jMap(rawTC); tc != nil {
					name, args := extractToolNameAndArgs(tc)
					if name != "" {
						if matchesToolName(name, "nex_work_report") {
							cs.reporting = true
						}
						if matchesToolName(name, "nex_blackboard_put") {
							cs.contractPut = true
						}
						_ = args
					}
				}
			}
		} else {
			cs.reply = firstNonEmpty(strVal(step["modifiedResponse"]), strVal(step["response"]), strVal(step["text"]))
		}

	case isMCPStepType(shortType, step):
		cs.summary.Category = "mcp"
		toolName, mcpArgs, mcpTarget := extractMCPStepInfo(step)
		cs.summary.ToolName = truncateSessionText(toolName, maxSessionStepDetail)
		rawTarget = mcpTarget
		cs.reporting = matchesToolName(toolName, "nex_work_report")
		cs.contractPut = matchesToolName(toolName, "nex_blackboard_put")
		cs.summary.Mutating = !isReadOnlyMCPStepType(shortType) && isMutatingMCPTool(toolName, mcpArgs)

	case isEditStepType(shortType, step):
		cs.summary.Category = "edit"
		cs.summary.Mutating = true
		cs.summary.ToolName = truncateSessionText(firstNonEmpty(extractDirectToolName(step), strings.ToLower(shortType), "edit"), maxSessionStepDetail)
		rawTarget = extractEditStepTarget(step)

	case isCommandStepType(shortType, step):
		cs.summary.Category = "command"
		cs.summary.Mutating = true
		cs.summary.ToolName = truncateSessionText(firstNonEmpty(extractDirectToolName(step), strings.ToLower(shortType), "run_command"), maxSessionStepDetail)
		rawTarget = extractCommandStepTarget(step)

	case isReadStepType(shortType, step):
		cs.summary.Category = "read"
		cs.summary.ToolName = truncateSessionText(firstNonEmpty(extractDirectToolName(step), strings.ToLower(shortType), "read"), maxSessionStepDetail)
		rawTarget = extractReadStepTarget(step)

	case shortType == "ERROR_MESSAGE" || shortType == "ERROR" || step["errorMessage"] != nil:
		cs.summary.Category = "error"
		cs.isErr = true

	case shortType == "ASK_USER" || shortType == "ASK_QUESTION":
		cs.summary.Category = "waiting"

	default:
		cs.summary.Category = "other"
		cs.summary.ToolName = truncateSessionText(firstNonEmpty(extractDirectToolName(step), strings.ToLower(shortType)), maxSessionStepDetail)
	}

	if rawTarget != "" {
		cs.summary.Target = truncateSessionText(collapseWhitespaceLines(rawTarget), maxSessionStepDetail)
	}
	if isErrStatus {
		cs.isErr = true
	}
	if cs.isErr {
		cs.errMsg = extractStepErrorMessage(step)
		if cs.errMsg != "" {
			cs.summary.Error = truncateSessionText(collapseWhitespaceLines(cs.errMsg), maxSessionStepDetail)
		}
	}
	return cs
}

func isActiveStepStatus(status string) bool {
	s := strings.ToUpper(strings.TrimSpace(status))
	return s == "CORTEX_STEP_STATUS_RUNNING" ||
		s == "CORTEX_STEP_STATUS_PENDING" ||
		s == "RUNNING" ||
		s == "PENDING" ||
		s == "IN_PROGRESS" ||
		s == "EXECUTING" ||
		s == "QUEUED" ||
		strings.HasSuffix(s, "_RUNNING") ||
		strings.HasSuffix(s, "_PENDING") ||
		strings.HasSuffix(s, "_IN_PROGRESS")
}

func isWaitingStepStatus(status string) bool {
	s := strings.ToUpper(strings.TrimSpace(status))
	return s == "CORTEX_STEP_STATUS_WAITING" || s == "WAITING" || strings.HasSuffix(s, "_WAITING")
}

func isErrorStepStatus(status string) bool {
	s := strings.ToUpper(strings.TrimSpace(status))
	return s == "CORTEX_STEP_STATUS_ERROR" ||
		s == "CORTEX_STEP_STATUS_FAILED" ||
		s == "ERROR" ||
		s == "FAILED" ||
		strings.HasSuffix(s, "_ERROR") ||
		strings.HasSuffix(s, "_FAILED")
}

func isDoneStepStatus(status string) bool {
	s := strings.ToUpper(strings.TrimSpace(status))
	return s == "CORTEX_STEP_STATUS_DONE" ||
		s == "CORTEX_STEP_STATUS_COMPLETED" ||
		s == "DONE" ||
		s == "COMPLETED" ||
		strings.HasSuffix(s, "_DONE") ||
		strings.HasSuffix(s, "_COMPLETED")
}

func isMCPStepType(shortType string, step map[string]any) bool {
	if shortType != "" {
		if shortType == "MCP_TOOL" || shortType == "CALL_MCP_TOOL" || shortType == "MCP" ||
			shortType == "MCP_TOOL_CALL" || shortType == "MCP_RESOURCE" ||
			shortType == "READ_MCP_RESOURCE" || shortType == "LIST_MCP_RESOURCES" ||
			strings.Contains(shortType, "MCP") {
			return true
		}
		return false
	}
	return jMap(step["mcpTool"]) != nil || jMap(step["callMcpTool"]) != nil || jMap(step["mcp"]) != nil || jMap(step["mcpToolCall"]) != nil
}

func isReadOnlyMCPStepType(shortType string) bool {
	return shortType == "READ_MCP_RESOURCE" || shortType == "LIST_MCP_RESOURCES"
}

func isEditStepType(shortType string, step map[string]any) bool {
	if shortType != "" {
		switch shortType {
		case "WRITE_TO_FILE", "WRITE_FILE", "EDIT_FILE", "REPLACE_FILE_CONTENT",
			"MULTI_REPLACE_FILE_CONTENT", "CODE_ACTION", "APPLY_PATCH", "SAVE_FILE",
			"CREATE_FILE", "DELETE_FILE", "REMOVE_FILE", "RENAME_FILE", "MOVE_FILE", "EDIT_NOTEBOOK":
			return true
		}
		for _, pfx := range []string{"WRITE_", "EDIT_", "REPLACE_", "MULTI_REPLACE_", "DELETE_", "APPLY_PATCH"} {
			if strings.HasPrefix(shortType, pfx) {
				return true
			}
		}
		return false
	}
	return jMap(step["writeToFile"]) != nil || jMap(step["replaceFileContent"]) != nil ||
		jMap(step["multiReplaceFileContent"]) != nil || jMap(step["editFile"]) != nil ||
		jMap(step["writeFile"]) != nil || jMap(step["codeAction"]) != nil || jMap(step["deleteFile"]) != nil
}

func isCommandStepType(shortType string, step map[string]any) bool {
	if shortType != "" {
		switch shortType {
		case "RUN_COMMAND", "SEND_COMMAND_INPUT", "EXEC_COMMAND", "COMMAND", "BASH", "SHELL":
			return true
		}
		return false
	}
	return jMap(step["runCommand"]) != nil || jMap(step["sendCommandInput"]) != nil
}

func isReadStepType(shortType string, step map[string]any) bool {
	if shortType != "" {
		switch shortType {
		case "VIEW_FILE", "VIEW_FILE_OUTLINE", "VIEW_CODE_ITEM", "VIEW_CONTENT_CHUNK",
			"READ_FILE", "READ_URL_CONTENT", "READ_BROWSER_PAGE", "READ_TERMINAL",
			"READ_RESOURCE", "READ_KNOWLEDGE", "LIST_DIR", "LIST_DIRECTORY", "LIST_RESOURCES",
			"FIND_BY_NAME", "FIND_FILES", "FIND", "GREP_SEARCH", "GREP",
			"CODE_SEARCH", "CODEBASE_SEARCH", "SEARCH_WEB",
			"TRAJECTORY_SEARCH", "MEMORY_SEARCH", "COMMAND_STATUS":
			return true
		}
		for _, pfx := range []string{"VIEW_", "READ_", "LIST_", "FIND_", "GREP_", "SEARCH_"} {
			if strings.HasPrefix(shortType, pfx) {
				return true
			}
		}
		return false
	}
	return jMap(step["viewFile"]) != nil || jMap(step["viewFileOutline"]) != nil ||
		jMap(step["viewCodeItem"]) != nil || jMap(step["readFile"]) != nil ||
		jMap(step["listDir"]) != nil || jMap(step["findByName"]) != nil ||
		jMap(step["grepSearch"]) != nil || jMap(step["searchWeb"]) != nil ||
		jMap(step["commandStatus"]) != nil
}

func extractDirectToolName(step map[string]any) string {
	for _, k := range []string{"toolName", "tool_name", "name"} {
		if s := strings.TrimSpace(strVal(step[k])); s != "" {
			return s
		}
	}
	if tc := jMap(step["toolCall"]); tc != nil {
		if s := firstNonEmpty(strVal(tc["toolName"]), strVal(tc["tool_name"]), strVal(tc["name"]), strVal(tc["tool"])); s != "" {
			return s
		}
	}
	if meta := jMap(step["metadata"]); meta != nil {
		if tc := jMap(meta["toolCall"]); tc != nil {
			if s := firstNonEmpty(strVal(tc["toolName"]), strVal(tc["tool_name"]), strVal(tc["name"]), strVal(tc["tool"])); s != "" {
				return s
			}
		}
	}
	return ""
}

func decodeStepArgsMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	for _, k := range []string{"arguments", "Arguments", "args", "input", "parameters"} {
		if sub := jMap(m[k]); sub != nil {
			return sub
		}
		if raw := strings.TrimSpace(strVal(m[k])); raw != "" && strings.HasPrefix(raw, "{") {
			var parsed map[string]any
			if json.Unmarshal([]byte(raw), &parsed) == nil && parsed != nil {
				return parsed
			}
		}
	}
	for _, k := range []string{"argumentsJson", "arguments_json", "argsJson", "args_json"} {
		if raw := strings.TrimSpace(strVal(m[k])); raw != "" && strings.HasPrefix(raw, "{") {
			var parsed map[string]any
			if json.Unmarshal([]byte(raw), &parsed) == nil && parsed != nil {
				return parsed
			}
		}
	}
	return nil
}

func unwrapCallMCPTool(name string, args map[string]any) (string, map[string]any) {
	if (name == "" || strings.EqualFold(name, "call_mcp_tool")) && args != nil {
		if inner := firstNonEmpty(strVal(args["ToolName"]), strVal(args["toolName"]), strVal(args["tool_name"]), strVal(args["name"])); inner != "" {
			name = inner
			if nested := decodeStepArgsMap(args); nested != nil {
				args = nested
			}
		}
	}
	return name, args
}

func extractToolNameAndArgs(m map[string]any) (string, map[string]any) {
	if m == nil {
		return "", nil
	}
	name := firstNonEmpty(
		strVal(m["toolName"]), strVal(m["tool_name"]),
		strVal(m["name"]), strVal(m["tool"]),
		strVal(m["mcpToolName"]), strVal(m["mcp_tool_name"]),
	)
	if name == "" {
		if fn := jMap(m["function"]); fn != nil {
			name = firstNonEmpty(strVal(fn["name"]), strVal(fn["toolName"]))
			if args := decodeStepArgsMap(fn); args != nil {
				return unwrapCallMCPTool(name, args)
			}
		}
	}
	return unwrapCallMCPTool(name, decodeStepArgsMap(m))
}

func extractMCPStepInfo(step map[string]any) (toolName string, args map[string]any, target string) {
	candidates := []map[string]any{
		jMap(step["mcpTool"]),
		jMap(step["callMcpTool"]),
		jMap(step["mcpToolCall"]),
		jMap(step["mcp"]),
		jMap(step["toolCall"]),
		jMap(jMap(step["metadata"])["toolCall"]),
		jMap(jMap(step["requestedInteraction"])["mcp"]),
		step,
	}
	for _, c := range candidates {
		if c == nil {
			continue
		}
		n, a := extractToolNameAndArgs(c)
		if toolName == "" && n != "" {
			toolName = n
		}
		if args == nil && a != nil {
			args = a
		}
		if target == "" {
			target = firstNonEmpty(strVal(c["serverName"]), strVal(c["server_name"]), strVal(c["server"]))
		}
	}
	toolName, args = unwrapCallMCPTool(toolName, args)
	if target == "" && args != nil {
		target = firstNonEmpty(strVal(args["task_name"]), strVal(args["action"]), strVal(args["domain"]), strVal(args["ServerName"]), strVal(args["serverName"]))
	}
	return toolName, args, target
}

func extractEditStepTarget(step map[string]any) string {
	for _, k := range []string{"writeToFile", "replaceFileContent", "multiReplaceFileContent", "editFile", "writeFile", "codeAction", "deleteFile"} {
		if sub := jMap(step[k]); sub != nil {
			if t := firstNonEmpty(
				strVal(sub["targetFile"]), strVal(sub["target_file"]),
				strVal(sub["filePath"]), strVal(sub["file_path"]),
				strVal(sub["absolutePath"]), strVal(sub["absolute_path"]),
				strVal(sub["path"]),
			); t != "" {
				return t
			}
		}
	}
	return firstNonEmpty(strVal(step["targetFile"]), strVal(step["filePath"]), strVal(step["path"]))
}

func extractCommandStepTarget(step map[string]any) string {
	if rc := jMap(step["runCommand"]); rc != nil {
		if t := firstNonEmpty(strVal(rc["commandLine"]), strVal(rc["command_line"]), strVal(rc["command"]), strVal(rc["cmd"])); t != "" {
			return t
		}
	}
	if sci := jMap(step["sendCommandInput"]); sci != nil {
		if t := firstNonEmpty(strVal(sci["commandId"]), strVal(sci["command_id"]), strVal(sci["input"])); t != "" {
			return t
		}
	}
	return firstNonEmpty(strVal(step["commandLine"]), strVal(step["command"]))
}

func extractReadStepTarget(step map[string]any) string {
	for _, k := range []string{"viewFile", "viewFileOutline", "viewCodeItem", "readFile", "listDir", "listDirectory", "findByName", "grepSearch", "searchWeb", "readUrlContent", "commandStatus"} {
		if sub := jMap(step[k]); sub != nil {
			if t := firstNonEmpty(
				strVal(sub["absolutePath"]), strVal(sub["absolute_path"]),
				strVal(sub["filePath"]), strVal(sub["file_path"]),
				strVal(sub["targetFile"]), strVal(sub["path"]),
				strVal(sub["directoryPath"]), strVal(sub["directory_path"]),
				strVal(sub["searchDirectory"]), strVal(sub["query"]),
				strVal(sub["pattern"]), strVal(sub["url"]),
				strVal(sub["commandId"]), strVal(sub["command_id"]),
			); t != "" {
				return t
			}
		}
	}
	return firstNonEmpty(strVal(step["absolutePath"]), strVal(step["path"]), strVal(step["query"]))
}

func extractStepErrorMessage(step map[string]any) string {
	extractErrObj := func(v any) string {
		if s := strings.TrimSpace(strVal(v)); s != "" {
			return s
		}
		if m := jMap(v); m != nil {
			if t := firstNonEmpty(
				strVal(m["userErrorMessage"]), strVal(m["user_error_message"]),
				strVal(m["message"]), strVal(m["shortError"]), strVal(m["short_error"]),
				strVal(m["details"]), strVal(m["error"]),
			); t != "" {
				return t
			}
			if inner := jMap(m["error"]); inner != nil {
				if t := firstNonEmpty(
					strVal(inner["userErrorMessage"]), strVal(inner["user_error_message"]),
					strVal(inner["message"]), strVal(inner["shortError"]), strVal(inner["details"]),
				); t != "" {
					return t
				}
			}
		}
		return ""
	}
	if t := extractErrObj(step["errorMessage"]); t != "" {
		return t
	}
	if t := extractErrObj(step["error"]); t != "" {
		return t
	}
	for _, k := range []string{"runCommand", "sendCommandInput", "mcpTool", "callMcpTool", "mcpToolCall", "mcp", "writeToFile", "replaceFileContent", "multiReplaceFileContent", "editFile", "viewFile"} {
		if sub := jMap(step[k]); sub != nil {
			if t := firstNonEmpty(extractErrObj(sub["error"]), extractErrObj(sub["errorMessage"]), strVal(sub["stderr"])); t != "" {
				return t
			}
		}
	}
	return ""
}

func matchesToolName(toolName, target string) bool {
	low := strings.ToLower(strings.TrimSpace(toolName))
	if low == "" || target == "" {
		return false
	}
	if low == target {
		return true
	}
	for _, sep := range []string{"/", ":", ".", "_"} {
		if strings.HasSuffix(low, sep+target) {
			return true
		}
	}
	return false
}

var (
	readOnlyMCPExactTools = []string{
		"nex_swarm_status",
		"nex_board_read",
		"nex_artifact_read",
		"nex_blackboard_query",
		"nex_proof_export",
		"nex_federation_peers",
		"nex_wait",
		"read_resource",
		"list_resources",
		"list_resource_templates",
		"read_file",
		"view_file",
		"view_file_outline",
		"view_code_item",
		"list_dir",
		"find_by_name",
		"grep_search",
		"search_web",
	}
	readOnlyMCPPrefixes = []string{
		"read_", "get_", "list_", "search_", "view_", "inspect_", "describe_", "find_", "grep_", "query_", "status_",
	}
	mutatingMCPTokens = []string{
		"write", "edit", "delete", "remove", "create", "update", "patch", "put", "post", "run", "exec", "kill", "prune", "merge", "commit", "push", "apply",
	}
)

func isMutatingMCPTool(toolName string, args map[string]any) bool {
	low := strings.ToLower(strings.TrimSpace(toolName))
	if low == "" {
		return true
	}
	for _, ro := range readOnlyMCPExactTools {
		if matchesToolName(low, ro) {
			return false
		}
	}
	if matchesToolName(low, "nex_workspace") && args != nil {
		act := strings.ToLower(firstNonEmpty(strVal(args["action"]), strVal(args["Action"])))
		if act == "status" || act == "read" {
			return false
		}
		return true
	}
	base := low
	for _, sep := range []string{"/", ":", "."} {
		if i := strings.LastIndex(base, sep); i >= 0 && i+1 < len(base) {
			base = base[i+1:]
		}
	}
	tokens := strings.FieldsFunc(base, func(r rune) bool { return r == '_' || r == '-' })
	for _, tok := range tokens {
		if slices.Contains(mutatingMCPTokens, tok) {
			return true
		}
	}
	for _, pfx := range readOnlyMCPPrefixes {
		if strings.HasPrefix(base, pfx) {
			return false
		}
	}
	switch base {
	case "read", "status", "query", "search", "list", "view", "inspect", "describe", "ping", "health":
		return false
	}
	return true
}

func collapseWhitespaceLines(s string) string {
	if !strings.ContainsAny(s, "\r\n\t") {
		return strings.TrimSpace(s)
	}
	return strings.Join(strings.Fields(s), " ")
}

func truncateSessionText(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	const ellipsis = "..."
	limit, suffix := maxBytes, ""
	if maxBytes > len(ellipsis) {
		limit, suffix = maxBytes-len(ellipsis), ellipsis
	}
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	if suffix == "" {
		return s[:limit]
	}
	return strings.TrimSpace(s[:limit]) + suffix
}

func filterWaitingStepsExcluding(steps []WaitingStep, stepIndex uint32) []WaitingStep {
	if len(steps) == 0 {
		return nil
	}
	out := make([]WaitingStep, 0, len(steps))
	for _, ws := range steps {
		if ws.StepIndex != stepIndex {
			out = append(out, ws)
		}
	}
	return out
}

// HandleAskQuestion submits an autonomous Coordinator response to a WAITING ask_question step.
func (c *Client) HandleAskQuestion(ctx context.Context, cascadeID, trajectoryID string, stepIndex uint32, responses []AskQuestionEntry) error {
	reqBody := map[string]any{
		"cascadeId": cascadeID,
		"interaction": map[string]any{
			"trajectoryId": trajectoryID,
			"stepIndex":    stepIndex,
			"askQuestion": map[string]any{
				"responses": responses,
				"cancelled": false,
			},
		},
	}
	err := c.postJSON(ctx, c.httpClient, lsServicePrefix+"HandleCascadeUserInteraction", reqBody, nil)
	if err == nil {
		c.patchTrajectoryLocked(cascadeID, func(s *TrajectorySummary) {
			s.WaitingSteps = filterWaitingStepsExcluding(s.WaitingSteps, stepIndex)
		})
	}
	return err
}

// HandlePermission submits an autonomous policy decision to a WAITING permission step.
func (c *Client) HandlePermission(ctx context.Context, cascadeID, trajectoryID string, stepIndex uint32, allow bool, scope, denyInstruction string) error {
	if scope == "" {
		scope = "PERMISSION_SCOPE_CONVERSATION"
	}
	perm := map[string]any{
		"allow": allow,
		"scope": scope,
	}
	if !allow && denyInstruction != "" {
		perm["userDenyInstruction"] = denyInstruction
	}
	reqBody := map[string]any{
		"cascadeId": cascadeID,
		"interaction": map[string]any{
			"trajectoryId": trajectoryID,
			"stepIndex":    stepIndex,
			"permission":   perm,
		},
	}
	err := c.postJSON(ctx, c.httpClient, lsServicePrefix+"HandleCascadeUserInteraction", reqBody, nil)
	if err == nil {
		c.patchTrajectoryLocked(cascadeID, func(s *TrajectorySummary) {
			s.WaitingSteps = filterWaitingStepsExcluding(s.WaitingSteps, stepIndex)
		})
	}
	return err
}

// CancelCascadeInvocation cancels a running conversation and optionally its background tasks.
func (c *Client) CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) error {
	reqBody := map[string]any{
		"cascadeId":           cascadeID,
		"killBackgroundTasks": killBackgroundTasks,
	}
	err := c.postJSON(ctx, c.httpClient, lsServicePrefix+"CancelCascadeInvocation", reqBody, nil)
	if err == nil {
		c.patchTrajectoryLocked(cascadeID, func(s *TrajectorySummary) {
			s.WaitingSteps = nil
			s.NotFullyIdle = true
			s.Killed = killBackgroundTasks
		})
	}
	return err
}

// GetCascadeTokenUsage queries GetCascadeTrajectoryGeneratorMetadata (with include_messages=false)
// and sums exact input, cache-read, cache-write, output, and thinking token usage across all pages.
func (c *Client) GetCascadeTokenUsage(ctx context.Context, cascadeID string) (*TokenUsage, error) {
	if strings.TrimSpace(cascadeID) == "" {
		return &TokenUsage{}, nil
	}
	const maxPages = 50
	total := &TokenUsage{}
	offset := 0
	for page := 0; page < maxPages; page++ {
		reqBody := map[string]any{
			"cascade_id":                cascadeID,
			"generator_metadata_offset": offset,
			"include_messages":          false,
		}
		var resp struct {
			GeneratorMetadata []struct {
				ChatModel struct {
					Usage map[string]any `json:"usage"`
				} `json:"chatModel"`
			} `json:"generatorMetadata"`
		}
		if err := c.postJSONRetry(ctx, c.httpClient, lsServicePrefix+"GetCascadeTrajectoryGeneratorMetadata", reqBody, &resp); err != nil {
			return nil, err
		}
		if len(resp.GeneratorMetadata) == 0 {
			break
		}
		for _, entry := range resp.GeneratorMetadata {
			u := entry.ChatModel.Usage
			if len(u) == 0 {
				continue
			}
			total.InputTokens += parseUsageInt(u, "inputTokens", "input_tokens")
			total.OutputTokens += parseUsageInt(u, "outputTokens", "output_tokens")
			total.CacheReadTokens += parseUsageInt(u, "cacheReadTokens", "cache_read_tokens")
			total.CacheWriteTokens += parseUsageInt(u, "cacheWriteTokens", "cache_write_tokens")
			total.ThinkingTokens += parseUsageInt(u, "thinkingOutputTokens", "thinking_output_tokens")
			total.ModelCalls++
		}
		offset += len(resp.GeneratorMetadata)
	}
	return total, nil
}

func parseUsageInt(m map[string]any, keys ...string) int64 {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case float64:
			if n > 0 {
				return int64(n)
			}
		case int64:
			if n > 0 {
				return n
			}
		case json.Number:
			if parsed, err := n.Int64(); err == nil && parsed > 0 {
				return parsed
			}
		case string:
			if parsed, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64); err == nil && parsed > 0 {
				return parsed
			}
		}
	}
	return 0
}

func parseWaitingStep(convID, trajID string, stepIndex uint32, step map[string]any) WaitingStep {
	ws := WaitingStep{
		ConversationID: convID,
		TrajectoryID:   trajID,
		StepIndex:      stepIndex,
		StepType:       strVal(step["type"]),
		Kind:           "other",
		RawStep:        step,
	}
	ri, _ := step["requestedInteraction"].(map[string]any)
	if ri != nil {
		if aq, ok := ri["askQuestion"].(map[string]any); ok {
			ws.Kind = "ask_question"
			ws.Questions = decodeAskQuestions(aq["questions"])
			return ws
		}
		if perm, ok := ri["permission"].(map[string]any); ok {
			ws.Kind = "permission"
			ws.PermissionSpec = perm
			return ws
		}
		// Legacy pre-unified permission specs (runCommand, mcp, filePermission, etc.)
		for _, legacyKey := range []string{"runCommand", "mcp", "filePermission", "openBrowserUrl", "sendCommandInput"} {
			if spec, ok := ri[legacyKey].(map[string]any); ok {
				ws.Kind = "permission"
				ws.PermissionSpec = map[string]any{"legacyType": legacyKey, "spec": spec}
				return ws
			}
		}
	}
	if aqStep, ok := step["askQuestion"].(map[string]any); ok {
		ws.Kind = "ask_question"
		ws.Questions = decodeAskQuestions(aqStep["questions"])
		return ws
	}
	return ws
}

func decodeAskQuestions(raw any) []AskQuestionEntry {
	if raw == nil {
		return nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return nil
	}
	var rawItems []struct {
		Question          string   `json:"question"`
		IsMultiSelect     bool     `json:"isMultiSelect"`
		IsMultiSelectAlt  bool     `json:"is_multi_select"`
		SelectedOptionIDs []string `json:"selectedOptionIds"`
		WriteInResponse   string   `json:"writeInResponse"`
		Skipped           bool     `json:"skipped"`
		Options           []struct {
			ID    string `json:"id"`
			Text  string `json:"text"`
			Label string `json:"label"`
		} `json:"options"`
	}
	if err := json.Unmarshal(b, &rawItems); err != nil {
		return nil
	}
	out := make([]AskQuestionEntry, 0, len(rawItems))
	for _, item := range rawItems {
		entry := AskQuestionEntry{
			Question:          item.Question,
			IsMultiSelect:     item.IsMultiSelect || item.IsMultiSelectAlt,
			SelectedOptionIDs: item.SelectedOptionIDs,
			WriteInResponse:   item.WriteInResponse,
			Skipped:           item.Skipped,
		}
		if len(item.Options) > 0 {
			entry.Options = make([]AskQuestionOption, 0, len(item.Options))
			for idx, opt := range item.Options {
				txt := strings.TrimSpace(opt.Text)
				if txt == "" {
					txt = strings.TrimSpace(opt.Label)
				}
				id := strings.TrimSpace(opt.ID)
				if id == "" {
					if txt != "" {
						id = txt
					} else {
						id = fmt.Sprintf("opt_%d", idx)
					}
				}
				if txt == "" {
					txt = id
				}
				entry.Options = append(entry.Options, AskQuestionOption{ID: id, Text: txt})
			}
		}
		out = append(out, entry)
	}
	return out
}

func strVal(v any) string {
	s, _ := v.(string)
	return s
}

func jMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func sliceVal(v any) []any {
	s, _ := v.([]any)
	return s
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}
