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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient/model"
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
// Setting Compact prepends the native /compact SlashCommandScopeItem so the host compacts
// prior history before ending the turn (empty Prompt) or continuing with Prompt.
// CheckpointModel offloads checkpoint/compaction summarization onto a designated model and
// defaults checkpointConfig.useLastPlannerModel to false unless CheckpointUseLastPlanner is set.
type SendMessageParams struct {
	CascadeID                string
	Prompt                   string
	PlanModel                string
	CheckpointModel          string
	CheckpointUseLastPlanner *bool
	ClientMessageID          string
	Swarm                    bool
	Compact                  bool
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
	CascadeID          string
	TrajectoryID       string
	Status             string
	StepCount          int32
	LastReply          string
	LastError              string
	LastErrorRaw           string
	LastErrorStepIndex     int32
	LastErrorAt            time.Time
	LastToolError          string
	LastToolErrorStepIndex int32
	QuotaExhausted         bool
	QuotaResetAt           time.Time
	WaitingSteps       []WaitingStep
}

// TokenUsage holds aggregated per-call token counters plus latest-call context
// counters reported by the Language Server's GetCascadeTrajectoryGeneratorMetadata RPC.
// Cumulative counters are monotonically non-decreasing; LastCall* counters reflect the
// newest model invocation and drop immediately after compaction.
type TokenUsage struct {
	InputTokens              int64 `json:"input_tokens"`
	CacheReadTokens          int64 `json:"cache_read_tokens"`
	CacheWriteTokens         int64 `json:"cache_write_tokens,omitempty"`
	OutputTokens             int64 `json:"output_tokens"`
	ThinkingTokens           int64 `json:"thinking_tokens,omitempty"`
	LastCallInputTokens      int64 `json:"last_call_input_tokens,omitempty"`
	LastCallCacheReadTokens  int64 `json:"last_call_cache_read_tokens,omitempty"`
	LastCallCacheWriteTokens int64 `json:"last_call_cache_write_tokens,omitempty"`
	LastCallOutputTokens     int64 `json:"last_call_output_tokens,omitempty"`
	LastCallContextTokens    int64 `json:"last_call_context_tokens,omitempty"`
	ModelCalls               int   `json:"model_calls"`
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
	StepCount             int  `json:"step_count"`
	UserTurns             int  `json:"user_turns"`
	PlannerResponses      int  `json:"planner_responses"`
	ReadSteps             int  `json:"read_steps"`
	EditSteps             int  `json:"edit_steps"`
	CommandSteps          int  `json:"command_steps"`
	MCPSteps              int  `json:"mcp_steps"`
	ErrorSteps            int  `json:"error_steps"`
	RecentErrors          int  `json:"recent_errors"`
	WaitingStepCount      int  `json:"waiting_step_count"`
	CheckpointCount       int  `json:"checkpoint_count,omitempty"`
	LastCheckpointStep    int  `json:"last_checkpoint_step,omitempty"`
	StepsSinceCheckpoint  int  `json:"steps_since_checkpoint,omitempty"`
	ActiveMutatingTool    bool `json:"active_mutating_tool,omitempty"`
	ActivePlannerResponse bool `json:"active_planner_response,omitempty"`
	ReportingWork         bool `json:"reporting_work,omitempty"`
	ContractToolCalled    bool `json:"contract_tool_called,omitempty"`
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

// SupportsContextCompact checks whether this conversation's delivery path
// handles Compact and CheckpointModel. A plain API may silently ignore both.
func SupportsContextCompact(ls API, cascadeID string) bool {
	p, ok := ls.(interface{ SupportsContextCompact(string) bool })
	return ok && strings.TrimSpace(cascadeID) != "" && p.SupportsContextCompact(cascadeID)
}

// SupportsContextCompact reports native Antigravity slash-command support.
func (c *Client) SupportsContextCompact(string) bool { return c != nil }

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

// IsWakePreconditionBlockedErr reports whether err wraps an HTTP 400
// failed_precondition RPC error indicating a conversation cannot currently accept
// user cascade messages (for example during an ongoing battle in the conversation).
func IsWakePreconditionBlockedErr(err error) bool {
	var se *rpcStatusError
	if !errors.As(err, &se) || se.status != http.StatusBadRequest {
		return false
	}
	body := strings.ToLower(se.body)
	return strings.Contains(body, "failed_precondition") &&
		(strings.Contains(body, "ongoing battle") || strings.Contains(body, "cannot send message"))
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
