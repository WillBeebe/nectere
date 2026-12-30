package swarm

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

const (
	// DefaultPool429Backoff is the initial swarm-wide cooldown duration applied when
	// an HTTP 429 error omits an explicit reset duration.
	DefaultPool429Backoff = 60 * time.Second
	// MaxDefaultPool429Backoff caps exponential backoff when consecutive 429s arrive
	// without an explicit reset window.
	MaxDefaultPool429Backoff = 15 * time.Minute
	// MaxPool429Cooldown bounds parsed reset delays against runaway values.
	MaxPool429Cooldown = 24 * time.Hour

	// DefaultStallWatchdogThreshold is the zero-output working stall timeout when
	// session context is below LargeContextTokenThreshold.
	DefaultStallWatchdogThreshold = 120 * time.Second
	// LargeContextStallWatchdogThreshold extends the zero-output stall timeout to
	// 240s once session context reaches 250k+ tokens.
	LargeContextStallWatchdogThreshold = 240 * time.Second
	// LargeContextTokenThreshold selects LargeContextStallWatchdogThreshold.
	LargeContextTokenThreshold int64 = 250000

	// BoardActionQuotaPreflightSwitched is the board action emitted under BoardKindSystem
	// when pre-turn, coordinator-wake, or stall-watchdog failover switches pools.
	BoardActionQuotaPreflightSwitched = "quota_preflight_switched"
	// BoardActionStallWatchdogEscalated is emitted under BoardKindSystem when a stalled
	// member cannot switch off its current pool (strict_model_pin or all pools exhausted).
	BoardActionStallWatchdogEscalated = "stall_watchdog_escalated"

	QuotaGuardActionKeep       = "keep"
	QuotaGuardActionSwitchPool = "switch_pool"
	QuotaGuardActionStrictPin  = "strict_pin"
	QuotaGuardActionEscalate   = "escalate"
	WatchdogActionOK           = "ok"
)

var (
	resetAfterDurationRe = regexp.MustCompile(`(?i)\bresets?\s*after\s*[:=]?\s*([0-9]+(?:\.[0-9]+)?\s*(?:hours?|hrs?|hr|h|minutes?|mins?|min|m|seconds?|secs?|sec|s|ms)(?:\s*[0-9]+(?:\.[0-9]+)?\s*(?:minutes?|mins?|min|m|seconds?|secs?|sec|s|ms)){0,2}|[0-9]+(?:\.[0-9]+)?)`)
	http429TokenRe       = regexp.MustCompile(`(?i)(?:^|[\s(:=\[])(?:(?:http|status|code)\s*[:=]?\s*)?429(?:\b|[:)\]])`)

	quotaTurnGuardPreflightFn = QuotaTurnGuardPreflight
	quotaTurnGuardWatchdogFn  = QuotaTurnGuardWatchdog
)

// Pool429ParseResult describes a parsed HTTP 429 / quota exhaustion signal.
// Pointer-containing fields precede scalar fields for GC efficiency.
type Pool429ParseResult struct {
	MatchedPhrase      string        `json:"matched_phrase,omitempty"`
	ResetAt            time.Time     `json:"reset_at,omitzero"`
	Backoff            time.Duration `json:"backoff,omitempty"`
	Is429              bool          `json:"is_429"`
	UsedDefaultBackoff bool          `json:"used_default_backoff,omitempty"`
}

// MemberStepClockState separates real model-step timestamps from system wakes/nudges.
// Pointer-containing fields precede scalar fields for GC efficiency.
type MemberStepClockState struct {
	LastModelStepAt     time.Time `json:"last_model_step_at,omitzero"`
	LastSystemMessageAt time.Time `json:"last_system_message_at,omitzero"`
	ContextTokens       int64     `json:"context_tokens,omitempty"`
	StepCount           uint32    `json:"step_count,omitempty"`
}

// QuotaTurnGuardRequest configures pre-turn or coordinator-wake pool failover evaluation.
// Pointer-containing fields precede scalar fields for GC efficiency.
type QuotaTurnGuardRequest struct {
	SwarmID                string
	MemberName             string
	TaskName               string
	Trigger                string
	CallerConvID           string
	Models                 []lsclient.ModelInfo
	StrictModelPinOverride *bool
	AllowSpilloverOverride *bool
	Now                    time.Time
	ForceCurrentPoolSwitch bool
	ModelsExplicit         bool
}

// QuotaTurnGuardOption customizes QuotaTurnGuardRequest helpers.
type QuotaTurnGuardOption func(*QuotaTurnGuardRequest)

// WithGuardNow sets an explicit evaluation timestamp (primarily for deterministic tests).
func WithGuardNow(now time.Time) QuotaTurnGuardOption {
	return func(r *QuotaTurnGuardRequest) { r.Now = now }
}

// WithGuardModels provides an explicit model catalog snapshot instead of querying BucketQuotaController.
func WithGuardModels(models []lsclient.ModelInfo) QuotaTurnGuardOption {
	return func(r *QuotaTurnGuardRequest) {
		r.Models = models
		r.ModelsExplicit = models != nil
	}
}

// WithGuardModelsExplicit marks an explicit catalog snapshot (including empty/filtered-empty) so no unfiltered reload occurs.
func WithGuardModelsExplicit(models []lsclient.ModelInfo) QuotaTurnGuardOption {
	return func(r *QuotaTurnGuardRequest) {
		r.Models = models
		r.ModelsExplicit = true
	}
}

// WithGuardTask attaches a task name context for guide/verifier independence checks and board logs.
func WithGuardTask(taskName string) QuotaTurnGuardOption {
	return func(r *QuotaTurnGuardRequest) { r.TaskName = taskName }
}

// WithGuardTrigger labels the trigger source (e.g. "pre_turn", "coordinator_wake", "stall_watchdog").
func WithGuardTrigger(trigger string) QuotaTurnGuardOption {
	return func(r *QuotaTurnGuardRequest) { r.Trigger = trigger }
}

// WithGuardStrictPin overrides strict_model_pin evaluation for a preflight check.
func WithGuardStrictPin(strict bool) QuotaTurnGuardOption {
	return func(r *QuotaTurnGuardRequest) { v := strict; r.StrictModelPinOverride = &v }
}

// WithGuardAllowSpillover overrides allow_spillover evaluation for a preflight check.
func WithGuardAllowSpillover(allow bool) QuotaTurnGuardOption {
	return func(r *QuotaTurnGuardRequest) { v := allow; r.AllowSpilloverOverride = &v }
}

// WithGuardForceSwitch treats the member's current pool as unhealthy even if quota telemetry still shows >0%.
func WithGuardForceSwitch() QuotaTurnGuardOption {
	return func(r *QuotaTurnGuardRequest) { r.ForceCurrentPoolSwitch = true }
}

// QuotaTurnGuardResult summarizes the Phase 5 pre-turn or wake failover outcome.
// Pointer-containing fields precede scalar fields for GC efficiency.
type QuotaTurnGuardResult struct {
	Action             string    `json:"action"`
	TierChoice         string    `json:"tier_choice,omitempty"`
	Reason             string    `json:"reason,omitempty"`
	SwarmID            string    `json:"swarm_id,omitempty"`
	MemberName         string    `json:"member_name,omitempty"`
	TaskName           string    `json:"task_name,omitempty"`
	Trigger            string    `json:"trigger,omitempty"`
	FromModel          string    `json:"from_model,omitempty"`
	FromEnum           string    `json:"from_enum,omitempty"`
	FromPool           string    `json:"from_pool,omitempty"`
	FromTier           string    `json:"from_tier,omitempty"`
	ToModel            string    `json:"to_model,omitempty"`
	ToEnum             string    `json:"to_enum,omitempty"`
	ToPool             string    `json:"to_pool,omitempty"`
	ToTier             string    `json:"to_tier,omitempty"`
	CooldownUntil      time.Time `json:"cooldown_until,omitzero"`
	RemainingPct       float64   `json:"remaining_pct,omitempty"`
	Switched           bool      `json:"switched"`
	Exhausted          bool      `json:"exhausted"`
	BlockedByStrictPin bool      `json:"blocked_by_strict_pin,omitempty"`
	ShouldEscalate     bool      `json:"should_escalate,omitempty"`
	HistoryPreserved   bool      `json:"history_preserved,omitempty"`
	BoardEmitted       bool      `json:"board_emitted,omitempty"`
}

// StallWatchdogRequest configures zero-output working stall detection for a member or coordinator.
// Pointer-containing fields precede scalar fields for GC efficiency.
type StallWatchdogRequest struct {
	SwarmID             string
	MemberName          string
	TaskName            string
	Models              []lsclient.ModelInfo
	HasRunningChildTask *bool
	Now                 time.Time
	ContextTokens       int64
	SkipAutoSwitch      bool
	ModelsExplicit      bool
}

// StallWatchdogOption customizes StallWatchdogRequest helpers.
type StallWatchdogOption func(*StallWatchdogRequest)

// WithWatchdogNow sets an explicit watchdog evaluation timestamp.
func WithWatchdogNow(now time.Time) StallWatchdogOption {
	return func(r *StallWatchdogRequest) { r.Now = now }
}

// WithWatchdogModels supplies an explicit catalog snapshot for fallback selection.
func WithWatchdogModels(models []lsclient.ModelInfo) StallWatchdogOption {
	return func(r *StallWatchdogRequest) {
		r.Models = models
		r.ModelsExplicit = models != nil
	}
}

// WithWatchdogModelsExplicit supplies an explicit catalog snapshot (including empty/filtered-empty) so no unfiltered reload occurs.
func WithWatchdogModelsExplicit(models []lsclient.ModelInfo) StallWatchdogOption {
	return func(r *StallWatchdogRequest) {
		r.Models = models
		r.ModelsExplicit = true
	}
}

// WithWatchdogContextTokens overrides observed session context tokens.
func WithWatchdogContextTokens(tokens int64) StallWatchdogOption {
	return func(r *StallWatchdogRequest) { r.ContextTokens = tokens }
}

// WithWatchdogRunningChildTask overrides automatic child-task activity detection.
func WithWatchdogRunningChildTask(running bool) StallWatchdogOption {
	return func(r *StallWatchdogRequest) { v := running; r.HasRunningChildTask = &v }
}

// WithWatchdogDryRun evaluates stall detection without switching models or emitting board events.
func WithWatchdogDryRun() StallWatchdogOption {
	return func(r *StallWatchdogRequest) { r.SkipAutoSwitch = true }
}

// StallWatchdogResult reports a zero-output working stall check and any failover taken.
// Pointer-containing fields precede scalar fields for GC efficiency.
type StallWatchdogResult struct {
	Action              string        `json:"action"`
	SwarmID             string        `json:"swarm_id,omitempty"`
	MemberName          string        `json:"member_name,omitempty"`
	Role                string        `json:"role,omitempty"`
	TaskName            string        `json:"task_name,omitempty"`
	Reason              string        `json:"reason,omitempty"`
	PoolID              string        `json:"pool_id,omitempty"`
	SwitchedToModel     string        `json:"switched_to_model,omitempty"`
	SwitchedToPool      string        `json:"switched_to_pool,omitempty"`
	LastModelStepAt     time.Time     `json:"last_model_step_at,omitzero"`
	LastSystemMessageAt time.Time     `json:"last_system_message_at,omitzero"`
	CheckedAt           time.Time     `json:"checked_at,omitzero"`
	Threshold           time.Duration `json:"threshold,omitempty"`
	Elapsed             time.Duration `json:"elapsed,omitempty"`
	ContextTokens       int64         `json:"context_tokens,omitempty"`
	IsCoordinator       bool          `json:"is_coordinator,omitempty"`
	IsWorking           bool          `json:"is_working"`
	HasRunningChildTask bool          `json:"has_running_child_task,omitempty"`
	Stalled             bool          `json:"stalled"`
	Switched            bool          `json:"switched"`
	ShouldEscalate      bool          `json:"should_escalate,omitempty"`
	BlockedByStrictPin  bool          `json:"blocked_by_strict_pin,omitempty"`
}

// Per-Manager fallback state (member step clocks + cooldown fallback when BucketQuotaController is nil).
// Keyed safely via weak.Pointer[Manager] + runtime.AddCleanup so Manager structs remain untouched and leak-free.
type managerGuardState struct {
	clocks        map[string]*MemberStepClockState
	poolCooldowns map[string]*poolCooldownEntry
	mu            sync.Mutex
}

var (
	guardRegistryMu sync.Mutex
	guardStates     = make(map[weak.Pointer[Manager]]*managerGuardState)
)

func guardStateForManager(m *Manager) *managerGuardState {
	if m == nil {
		return nil
	}
	wp := weak.Make(m)
	guardRegistryMu.Lock()
	defer guardRegistryMu.Unlock()
	if st, ok := guardStates[wp]; ok && st != nil {
		return st
	}
	st := &managerGuardState{
		clocks:        make(map[string]*MemberStepClockState),
		poolCooldowns: make(map[string]*poolCooldownEntry),
	}
	guardStates[wp] = st
	runtime.AddCleanup(m, func(key weak.Pointer[Manager]) {
		guardRegistryMu.Lock()
		delete(guardStates, key)
		guardRegistryMu.Unlock()
	}, wp)
	return st
}

func memberClockKey(swarmID, memberName string) string {
	return strings.TrimSpace(swarmID) + "|" + normalizeMemberName(memberName)
}

// ParseResetAfterDuration parses phrases such as `reset after 45s`, `reset after 2m30s`,
// `resets after 1h 4m`, or `reset after 90 seconds` into a positive bounded duration.
func ParseResetAfterDuration(text string) (time.Duration, bool) {
	if strings.TrimSpace(text) == "" {
		return 0, false
	}
	m := resetAfterDurationRe.FindStringSubmatch(text)
	if len(m) != 2 {
		return 0, false
	}
	raw := strings.ToLower(strings.TrimSpace(m[1]))
	if raw == "" {
		return 0, false
	}
	replacer := strings.NewReplacer(
		"hours", "h", "hour", "h", "hrs", "h", "hr", "h",
		"minutes", "m", "minute", "m", "mins", "m", "min", "m",
		"seconds", "s", "second", "s", "secs", "s", "sec", "s",
	)
	norm := strings.Join(strings.Fields(replacer.Replace(raw)), "")
	if norm == "" {
		return 0, false
	}
	var d time.Duration
	if secs, err := strconv.ParseFloat(norm, 64); err == nil {
		if math.IsNaN(secs) || math.IsInf(secs, 0) || secs <= 0 {
			return 0, false
		}
		d = time.Duration(secs * float64(time.Second))
	} else {
		parsed, err := time.ParseDuration(norm)
		if err != nil || parsed <= 0 {
			return 0, false
		}
		d = parsed
	}
	if d > MaxPool429Cooldown {
		d = MaxPool429Cooldown
	}
	return d, true
}

// IsQuota429ErrorText reports whether raw/userMsg represents an HTTP 429 or quota exhaustion error.
func IsQuota429ErrorText(raw, userMsg string) bool {
	combined := strings.TrimSpace(userMsg + "\n" + raw)
	if combined == "" {
		return false
	}
	low := strings.ToLower(combined)
	if strings.Contains(low, "quota_exhausted") ||
		strings.Contains(low, "resource_exhausted") ||
		strings.Contains(low, "resourceexhausted") ||
		strings.Contains(low, "individual quota reached") ||
		strings.Contains(low, "quota exceeded") ||
		strings.Contains(low, "quota exhausted") ||
		strings.Contains(low, "rate limit exceeded") ||
		strings.Contains(low, "rate limit reached") ||
		strings.Contains(low, "rate_limit_exceeded") ||
		strings.Contains(low, "too many requests") ||
		http429TokenRe.MatchString(combined) {
		return true
	}
	if _, ok := ParseResetAfterDuration(combined); ok && (strings.Contains(low, "rate") || strings.Contains(low, "quota") || strings.Contains(low, "limit") || strings.Contains(low, "429")) {
		return true
	}
	return false
}

func boundedDefault429Backoff(priorStrikes int) time.Duration {
	shift := min(max(priorStrikes, 0), 4)
	d := DefaultPool429Backoff << shift
	if d > MaxDefaultPool429Backoff {
		d = MaxDefaultPool429Backoff
	}
	return d
}

// ParsePool429Cooldown detects HTTP 429 / quota exhaustion errors, parsing `reset after <duration>`
// first, then reusing lsclient.ParseQuotaExhaustedReset (reset timestamps, delays, `resets in`),
// and falling back to a bounded default backoff when no reset hint is present.
func ParsePool429Cooldown(raw, userMsg string, errorAt, now time.Time, priorStrikes int) Pool429ParseResult {
	anchor := errorAt.UTC()
	if anchor.IsZero() {
		anchor = now.UTC()
	}
	if anchor.IsZero() {
		anchor = time.Now().UTC()
	}
	combined := strings.TrimSpace(userMsg)
	if r := strings.TrimSpace(raw); r != "" {
		if combined == "" {
			combined = r
		} else if !strings.Contains(combined, r) {
			combined = combined + "\n" + r
		}
	}
	lsQuota, lsResetAt := lsclient.ParseQuotaExhaustedReset(raw, userMsg, errorAt, now)
	resetAfterDur, hasResetAfter := ParseResetAfterDuration(combined)
	if !lsQuota && !IsQuota429ErrorText(raw, userMsg) {
		return Pool429ParseResult{}
	}
	if hasResetAfter && resetAfterDur > 0 {
		return Pool429ParseResult{
			Is429:         true,
			ResetAt:       anchor.Add(resetAfterDur).UTC(),
			Backoff:       resetAfterDur,
			MatchedPhrase: "reset_after",
		}
	}
	if !lsResetAt.IsZero() && lsResetAt.After(anchor) {
		backoff := lsResetAt.Sub(anchor)
		if backoff > MaxPool429Cooldown {
			backoff = MaxPool429Cooldown
		}
		return Pool429ParseResult{
			Is429:         true,
			ResetAt:       anchor.Add(backoff).UTC(),
			Backoff:       backoff,
			MatchedPhrase: "quota_reset_hint",
		}
	}
	backoff := boundedDefault429Backoff(priorStrikes)
	return Pool429ParseResult{
		Is429:              true,
		ResetAt:            anchor.Add(backoff).UTC(),
		Backoff:            backoff,
		UsedDefaultBackoff: true,
		MatchedPhrase:      "default_backoff",
	}
}

func parsePool429ForcedBackoff(raw, userMsg string, errorAt, now time.Time, priorStrikes int) Pool429ParseResult {
	if res := ParsePool429Cooldown(raw, userMsg, errorAt, now, priorStrikes); res.Is429 {
		return res
	}
	anchor := errorAt.UTC()
	if anchor.IsZero() {
		anchor = now.UTC()
	}
	if anchor.IsZero() {
		anchor = time.Now().UTC()
	}
	combined := strings.TrimSpace(userMsg + "\n" + raw)
	if d, ok := ParseResetAfterDuration(combined); ok && d > 0 {
		return Pool429ParseResult{
			Is429:         true,
			ResetAt:       anchor.Add(d).UTC(),
			Backoff:       d,
			MatchedPhrase: "reset_after",
		}
	}
	backoff := boundedDefault429Backoff(priorStrikes)
	return Pool429ParseResult{
		Is429:              true,
		ResetAt:            anchor.Add(backoff).UTC(),
		Backoff:            backoff,
		UsedDefaultBackoff: true,
		MatchedPhrase:      "default_backoff",
	}
}

// ResolvePoolCooldownKeys resolves a model identifier, bucket ID, or pool name
// into its normalized raw key and catalog bucket ID (excluding unmapped synthetic prefixes).
func (c *BucketQuotaController) ResolvePoolCooldownKeys(poolOrModel string) (rawKey, bucketID string) {
	rawKey = normalizeCooldownPoolKey(poolOrModel)
	if rawKey == "" || c == nil {
		return rawKey, ""
	}
	bid := strings.TrimSpace(c.BucketForModel(poolOrModel, poolOrModel))
	lowBid := strings.ToLower(bid)
	if bid != "" && !strings.HasPrefix(lowBid, "unmapped:") {
		bucketID = lowBid
	}
	return rawKey, bucketID
}

// SetPoolCooldown marks poolOrModel cooled down across the swarm until until.
func (c *BucketQuotaController) SetPoolCooldown(poolOrModel string, until time.Time, reason string) PoolCooldownStatus {
	if c == nil || until.IsZero() {
		return PoolCooldownStatus{}
	}
	now := c.now().UTC()
	rawKey, bucketID := c.ResolvePoolCooldownKeys(poolOrModel)
	if rawKey == "" && bucketID == "" {
		return PoolCooldownStatus{}
	}
	backoff := max(time.Duration(0), until.UTC().Sub(now))
	return c.ensureTelemetry().setPoolCooldown(rawKey, bucketID, until, backoff, nonEmpty(reason, "manual_cooldown"), false, 1, now)
}

// ClearPoolCooldown clears any active swarm-wide cooldown for poolOrModel.
func (c *BucketQuotaController) ClearPoolCooldown(poolOrModel string) {
	if c == nil {
		return
	}
	rawKey, bucketID := c.ResolvePoolCooldownKeys(poolOrModel)
	c.peekTelemetry().clearPoolCooldown(rawKey, bucketID)
}

// RecordPool429 parses `reset after <duration>` (plus quota reset hints or bounded default
// backoff when absent), marks the entire pool cooled down across the swarm, and records the 429.
func (c *BucketQuotaController) RecordPool429(poolOrModel, rawErr, userMsg string, errorAt, now time.Time) PoolCooldownStatus {
	if c == nil {
		return PoolCooldownStatus{}
	}
	now = cmp.Or(now, c.now()).UTC()
	rawKey, bucketID := c.ResolvePoolCooldownKeys(poolOrModel)
	canon := cmp.Or(bucketID, rawKey)
	if canon == "" {
		return PoolCooldownStatus{}
	}
	tracker := c.ensureTelemetry()
	priorStrikes := tracker.priorCooldownStrikes(now, rawKey, bucketID)
	parsed := parsePool429ForcedBackoff(rawErr, userMsg, errorAt, now, priorStrikes)
	if bucketID != "" {
		c.RecordBucket429(bucketID)
	} else if _, ok := c.Status(canon); ok {
		c.RecordBucket429(canon)
	}
	return tracker.setPoolCooldown(rawKey, bucketID, parsed.ResetAt, parsed.Backoff, parsed.MatchedPhrase, parsed.UsedDefaultBackoff, priorStrikes+1, now)
}

// RecordPool429IfRateLimited records a swarm-wide pool cooldown only when the error represents
// a 429 or quota exhaustion signal.
func (c *BucketQuotaController) RecordPool429IfRateLimited(poolOrModel, rawErr, userMsg string, errorAt, now time.Time) (PoolCooldownStatus, bool) {
	if c == nil {
		return PoolCooldownStatus{}, false
	}
	now = cmp.Or(now, c.now()).UTC()
	rawKey, bucketID := c.ResolvePoolCooldownKeys(poolOrModel)
	tracker := c.ensureTelemetry()
	priorStrikes := tracker.priorCooldownStrikes(now, rawKey, bucketID)
	parsed := ParsePool429Cooldown(rawErr, userMsg, errorAt, now, priorStrikes)
	if !parsed.Is429 {
		return PoolCooldownStatus{}, false
	}
	canon := cmp.Or(bucketID, rawKey)
	if canon == "" {
		return PoolCooldownStatus{}, false
	}
	if bucketID != "" {
		c.RecordBucket429(bucketID)
	} else if _, ok := c.Status(canon); ok {
		c.RecordBucket429(canon)
	}
	return tracker.setPoolCooldown(rawKey, bucketID, parsed.ResetAt, parsed.Backoff, parsed.MatchedPhrase, parsed.UsedDefaultBackoff, priorStrikes+1, now), true
}

// PoolCooldown returns the active swarm-wide cooldown state for poolOrModel at now.
// Expired entries are cleared and reported as inactive.
func (c *BucketQuotaController) PoolCooldown(poolOrModel string, now time.Time) (PoolCooldownStatus, bool) {
	if c == nil {
		return PoolCooldownStatus{}, false
	}
	now = cmp.Or(now, c.now()).UTC()
	rawKey, bucketID := c.ResolvePoolCooldownKeys(poolOrModel)
	if st, active := c.peekTelemetry().poolCooldownStatus(now, rawKey, bucketID); active {
		return st, true
	}
	if checkBid := cmp.Or(bucketID, rawKey); checkBid != "" {
		if st, ok := c.Status(checkBid); ok && (st.Frozen || (st.QuotaKnown && st.QuotaPct <= 0)) {
			if !st.ResetAt.IsZero() && now.Before(st.ResetAt.UTC()) {
				return PoolCooldownStatus{
					PoolID:        cmp.Or(rawKey, checkBid),
					BucketID:      checkBid,
					Reason:        "bucket_exhausted",
					CooldownUntil: st.ResetAt.UTC(),
					Active:        true,
				}, true
			}
		}
	}
	return PoolCooldownStatus{}, false
}

// IsPoolCooledDown reports whether poolOrModel is unavailable due to an active cooldown at now.
func (c *BucketQuotaController) IsPoolCooledDown(poolOrModel string, now time.Time) bool {
	_, active := c.PoolCooldown(poolOrModel, now)
	return active
}

// AllPoolCooldowns returns all currently active pool cooldowns keyed by canonical pool ID.
func (c *BucketQuotaController) AllPoolCooldowns(now time.Time) map[string]PoolCooldownStatus {
	if c == nil {
		return map[string]PoolCooldownStatus{}
	}
	now = cmp.Or(now, c.now()).UTC()
	return c.peekTelemetry().allPoolCooldowns(now)
}

func (m *Manager) guardNow(override time.Time) time.Time {
	if !override.IsZero() {
		return override.UTC()
	}
	if m != nil {
		return m.nowForLineage().UTC()
	}
	return time.Now().UTC()
}

func (m *Manager) resolvePoolIdentifiersLocked(ls *liveSwarm, memberName, modelOrPool string) (poolKey, bucketID, servingPool string) {
	q := strings.TrimSpace(modelOrPool)
	if q == "" && ls != nil && ls.aggregate.Hydrated() && strings.TrimSpace(memberName) != "" {
		if mem := ls.aggregate.Member(normalizeMemberName(memberName)); mem != nil {
			q = nonEmpty(strings.TrimSpace(mem.BucketID), nonEmpty(strings.TrimSpace(mem.ModelEnum), nonEmpty(strings.TrimSpace(mem.ModelLabel), strings.TrimSpace(mem.ModelRequested))))
			if m != nil && m.bucketCtrl != nil {
				bucketID = strings.TrimSpace(m.memberBucketID(mem))
			} else {
				bucketID = strings.TrimSpace(mem.BucketID)
			}
		}
	}
	if bucketID == "" && q != "" && m != nil && m.bucketCtrl != nil {
		_, bucketID = m.bucketCtrl.ResolvePoolCooldownKeys(q)
	}
	if bucketID != "" && strings.HasPrefix(strings.ToLower(bucketID), "unmapped:") {
		bucketID = ""
	}
	if m != nil && q != "" {
		cong := m.CongestionSnapshot()
		if p, ok := cong.Lookup(q, q); ok && strings.TrimSpace(p.ServingPool) != "" {
			servingPool = strings.ToLower(strings.TrimSpace(p.ServingPool))
		}
	}
	poolKey = cmp.Or(strings.ToLower(bucketID), servingPool, strings.ToLower(q))
	return poolKey, strings.ToLower(bucketID), servingPool
}

// RecordPool429Failure records an HTTP 429 cooldown across the entire swarm so sibling workers
// and coordinator immediately stop piling onto the exhausted pool until expiry.
func (m *Manager) RecordPool429Failure(swarmID, memberName, modelOrPool, rawErr, userMsg string, errorAt time.Time) PoolCooldownStatus {
	if m == nil {
		return PoolCooldownStatus{}
	}
	now := m.guardNow(time.Time{})
	var poolKey, bucketID, servingPool string
	var memBucket, memEnum, memLabel, memReq string
	if strings.TrimSpace(swarmID) != "" && strings.TrimSpace(memberName) != "" {
		if ls, err := m.getLive(swarmID); err == nil {
			if err := m.lockHydrated(ls); err == nil {
				if mem := ls.aggregate.Member(normalizeMemberName(memberName)); mem != nil {
					memBucket, memEnum, memLabel, memReq = mem.BucketID, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
				}
				poolKey, bucketID, servingPool = m.resolvePoolIdentifiersLocked(ls, memberName, modelOrPool)
				ls.mu.Unlock()
			}
		}
	}
	if poolKey == "" {
		poolKey, bucketID, servingPool = m.resolvePoolIdentifiersLocked(nil, memberName, cmp.Or(modelOrPool, memBucket, memEnum, memLabel, memReq))
	}
	if poolKey == "" {
		return PoolCooldownStatus{}
	}
	if m.bucketCtrl != nil {
		st := m.bucketCtrl.RecordPool429(poolKey, rawErr, userMsg, errorAt, now)
		if servingPool != "" && servingPool != poolKey && servingPool != bucketID {
			if _, spBucket := m.bucketCtrl.ResolvePoolCooldownKeys(servingPool); spBucket == "" {
				m.bucketCtrl.ensureTelemetry().setPoolCooldown(servingPool, bucketID, st.CooldownUntil, st.Backoff, st.Reason, st.UsedDefaultBackoff, st.Strikes, now)
			}
		}
		return st
	}
	// Fallback when BucketQuotaController is nil (unit tests with minimal Manager).
	gst := guardStateForManager(m)
	gst.mu.Lock()
	defer gst.mu.Unlock()
	prev := gst.poolCooldowns[poolKey]
	priorStrikes := 0
	if prev != nil && now.Before(prev.cooldownUntil.UTC()) {
		priorStrikes = prev.strikes
	}
	parsed := parsePool429ForcedBackoff(rawErr, userMsg, errorAt, now, priorStrikes)
	entry := &poolCooldownEntry{
		poolID: poolKey, bucketID: bucketID, reason: parsed.MatchedPhrase,
		recordedAt: now, cooldownUntil: parsed.ResetAt, backoff: parsed.Backoff,
		strikes: priorStrikes + 1, usedDefaultBackoff: parsed.UsedDefaultBackoff,
	}
	gst.poolCooldowns[poolKey] = entry
	if bucketID != "" {
		gst.poolCooldowns[bucketID] = entry
	}
	if servingPool != "" {
		gst.poolCooldowns[servingPool] = entry
	}
	return cooldownStatusFromEntry(entry, now)
}

// GetPoolCooldown returns active shared cooldown metadata for poolOrModel across this Manager.
func (m *Manager) GetPoolCooldown(poolOrModel string, now time.Time) (PoolCooldownStatus, bool) {
	if m == nil || strings.TrimSpace(poolOrModel) == "" {
		return PoolCooldownStatus{}, false
	}
	now = m.guardNow(now)
	if m.bucketCtrl != nil {
		if st, ok := m.bucketCtrl.PoolCooldown(poolOrModel, now); ok {
			return st, true
		}
	}
	cong := m.CongestionSnapshot()
	if p, ok := cong.Lookup(poolOrModel, poolOrModel); ok && strings.TrimSpace(p.ServingPool) != "" {
		sp := strings.ToLower(strings.TrimSpace(p.ServingPool))
		if m.bucketCtrl != nil {
			if st, ok := m.bucketCtrl.PoolCooldown(sp, now); ok {
				return st, true
			}
		}
		gst := guardStateForManager(m)
		gst.mu.Lock()
		if entry := gst.poolCooldowns[sp]; entry != nil && now.Before(entry.cooldownUntil.UTC()) {
			st := cooldownStatusFromEntry(entry, now)
			gst.mu.Unlock()
			return st, true
		}
		gst.mu.Unlock()
	}
	gst := guardStateForManager(m)
	k := normalizeCooldownPoolKey(poolOrModel)
	gst.mu.Lock()
	defer gst.mu.Unlock()
	if entry := gst.poolCooldowns[k]; entry != nil {
		if now.Before(entry.cooldownUntil.UTC()) {
			return cooldownStatusFromEntry(entry, now), true
		}
		delete(gst.poolCooldowns, k)
	}
	return PoolCooldownStatus{}, false
}

// IsPoolCooledDown reports whether poolOrModel has an active swarm-wide cooldown at now.
func (m *Manager) IsPoolCooledDown(poolOrModel string, now time.Time) bool {
	_, active := m.GetPoolCooldown(poolOrModel, now)
	return active
}

// SetPoolCooldown explicitly sets a shared swarm-wide pool cooldown until until.
func (m *Manager) SetPoolCooldown(poolOrModel string, until time.Time, reason string) PoolCooldownStatus {
	if m == nil || strings.TrimSpace(poolOrModel) == "" || until.IsZero() {
		return PoolCooldownStatus{}
	}
	if m.bucketCtrl != nil {
		return m.bucketCtrl.SetPoolCooldown(poolOrModel, until, reason)
	}
	now := m.guardNow(time.Time{})
	k := normalizeCooldownPoolKey(poolOrModel)
	gst := guardStateForManager(m)
	gst.mu.Lock()
	entry := &poolCooldownEntry{
		poolID: k, reason: nonEmpty(reason, "manual_cooldown"),
		recordedAt: now, cooldownUntil: until.UTC(), backoff: max(time.Duration(0), until.UTC().Sub(now)), strikes: 1,
	}
	gst.poolCooldowns[k] = entry
	gst.mu.Unlock()
	return cooldownStatusFromEntry(entry, now)
}

// ClearPoolCooldown clears any swarm-wide cooldown for poolOrModel.
func (m *Manager) ClearPoolCooldown(poolOrModel string) {
	if m == nil || strings.TrimSpace(poolOrModel) == "" {
		return
	}
	if m.bucketCtrl != nil {
		m.bucketCtrl.ClearPoolCooldown(poolOrModel)
	}
	gst := guardStateForManager(m)
	k := normalizeCooldownPoolKey(poolOrModel)
	gst.mu.Lock()
	delete(gst.poolCooldowns, k)
	gst.mu.Unlock()
}

// RecordMemberTurnStart initializes the member's model step clock when entering an active turn
// without letting subsequent SYSTEM_MESSAGE wakes erase real step timestamps.
func (m *Manager) RecordMemberTurnStart(swarmID, memberName string, at time.Time, contextTokens int64) {
	if m == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(memberName) == "" {
		return
	}
	at = m.guardNow(at)
	key := memberClockKey(swarmID, memberName)
	gst := guardStateForManager(m)
	gst.mu.Lock()
	st := gst.clocks[key]
	if st == nil {
		st = &MemberStepClockState{LastModelStepAt: at, ContextTokens: max(0, contextTokens)}
		gst.clocks[key] = st
	} else {
		if st.LastModelStepAt.IsZero() {
			st.LastModelStepAt = at
		}
		if contextTokens > st.ContextTokens {
			st.ContextTokens = contextTokens
		}
	}
	gst.mu.Unlock()
}

// RecordMemberModelStep advances last_model_step_at for (swarmID, memberName) and updates observed context tokens.
func (m *Manager) RecordMemberModelStep(swarmID, memberName string, at time.Time, contextTokens int64) {
	if m == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(memberName) == "" {
		return
	}
	at = m.guardNow(at)
	key := memberClockKey(swarmID, memberName)
	gst := guardStateForManager(m)
	gst.mu.Lock()
	st := gst.clocks[key]
	if st == nil {
		st = &MemberStepClockState{}
		gst.clocks[key] = st
	}
	if at.After(st.LastModelStepAt) {
		st.LastModelStepAt = at
	}
	st.StepCount++
	if contextTokens > st.ContextTokens {
		st.ContextTokens = contextTokens
	}
	gst.mu.Unlock()
}

// RecordMemberSystemMessage records a SYSTEM_MESSAGE wake/nudge timestamp for (swarmID, memberName).
// It MUST NOT reset or advance last_model_step_at so zero-output stalls cannot be masked by wakes.
func (m *Manager) RecordMemberSystemMessage(swarmID, memberName string, at time.Time) {
	if m == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(memberName) == "" {
		return
	}
	at = m.guardNow(at)
	key := memberClockKey(swarmID, memberName)
	gst := guardStateForManager(m)
	gst.mu.Lock()
	st := gst.clocks[key]
	if st == nil {
		st = &MemberStepClockState{}
		gst.clocks[key] = st
	}
	if at.After(st.LastSystemMessageAt) {
		st.LastSystemMessageAt = at
	}
	gst.mu.Unlock()
}

// MemberStepClocks returns a copy of the tracked model-step vs system-message clocks.
func (m *Manager) MemberStepClocks(swarmID, memberName string) MemberStepClockState {
	if m == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(memberName) == "" {
		return MemberStepClockState{}
	}
	key := memberClockKey(swarmID, memberName)
	gst := guardStateForManager(m)
	gst.mu.Lock()
	defer gst.mu.Unlock()
	if st := gst.clocks[key]; st != nil {
		return *st
	}
	return MemberStepClockState{}
}

func (m *Manager) resetMemberStepClockOnSwitch(swarmID, memberName string, at time.Time) {
	if m == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(memberName) == "" {
		return
	}
	at = m.guardNow(at)
	key := memberClockKey(swarmID, memberName)
	gst := guardStateForManager(m)
	gst.mu.Lock()
	st := gst.clocks[key]
	if st == nil {
		st = &MemberStepClockState{}
		gst.clocks[key] = st
	}
	if at.After(st.LastModelStepAt) {
		st.LastModelStepAt = at
	}
	gst.mu.Unlock()
}

func clampPctToFariUint64(quotaKnown bool, remPct float64) uint64 {
	if !quotaKnown {
		return 100
	}
	if math.IsNaN(remPct) || remPct <= 0 {
		return 0
	}
	if remPct < 1 {
		return 1
	}
	if remPct > 100 {
		return 100
	}
	return uint64(math.Round(remPct))
}

func (m *Manager) currentPoolHealthLocked(ls *liveSwarm, mem *MemberRecord, models []lsclient.ModelInfo, now time.Time) (poolID string, quotaKnown bool, remPct float64, cooldownUntil time.Time) {
	curBid := nonEmpty(strings.TrimSpace(mem.BucketID), func() string {
		if m.bucketCtrl != nil {
			return strings.TrimSpace(m.memberBucketID(mem))
		}
		return ""
	}())
	curEnum := strings.TrimSpace(mem.ModelEnum)
	curLabel := strings.TrimSpace(mem.ModelLabel)
	curReq := strings.TrimSpace(mem.ModelRequested)

	for _, id := range []string{curBid, curEnum, curLabel, curReq} {
		if id == "" {
			continue
		}
		if st, ok := m.GetPoolCooldown(id, now); ok && st.Active {
			if st.CooldownUntil.After(cooldownUntil) {
				cooldownUntil = st.CooldownUntil
			}
			if poolID == "" {
				poolID = cmp.Or(curBid, st.PoolID, id)
			}
		}
	}
	if poolID == "" {
		poolID = cmp.Or(curBid, curEnum, curLabel, curReq)
	}

	if m.bucketCtrl != nil && curBid != "" {
		if st, ok := m.bucketCtrl.Status(curBid); ok {
			if st.QuotaKnown {
				quotaKnown, remPct = true, st.QuotaPct
			}
			if (st.Frozen || (st.QuotaKnown && st.QuotaPct <= 0)) && !st.ResetAt.IsZero() && now.Before(st.ResetAt.UTC()) {
				if st.ResetAt.After(cooldownUntil) {
					cooldownUntil = st.ResetAt.UTC()
				}
			}
			if st.Frozen && (!quotaKnown || remPct > 0) {
				quotaKnown, remPct = true, 0
			}
		}
	}
	if !quotaKnown {
		for _, mod := range models {
			if !((curEnum != "" && strings.EqualFold(mod.ModelEnum, curEnum)) ||
				(curLabel != "" && strings.EqualFold(mod.Label, curLabel)) ||
				(curBid != "" && strings.EqualFold(mod.BucketID, curBid))) {
				continue
			}
			if mod.QuotaKnown {
				quotaKnown, remPct = true, mod.QuotaPct
			}
			if mod.Disabled {
				quotaKnown, remPct = true, 0
			}
			break
		}
	}
	return poolID, quotaKnown, remPct, cooldownUntil
}

type poolFallbackCandidate struct {
	model     lsclient.ModelInfo
	poolID    string
	bucketID  string
	family    string
	tier      string
	rank      int
	tierDist  int
	remPct    float64
	quotaKnow bool
}

func memberCandidateBucket(bc *BucketQuotaController, mod lsclient.ModelInfo) string {
	if b := strings.TrimSpace(mod.BucketID); b != "" {
		return b
	}
	if bc != nil {
		b := strings.TrimSpace(bc.BucketForModel(mod.ModelEnum, mod.Label))
		if !strings.HasPrefix(strings.ToLower(b), "unmapped:") {
			return b
		}
	}
	return strings.TrimSpace(mod.ModelEnum)
}

func samePoolIdentifier(bc *BucketQuotaController, candBucket, candEnum, curBucket, curPool, curEnum string) bool {
	nb := normalizeCooldownPoolKey(candBucket)
	cb := normalizeCooldownPoolKey(curBucket)
	cp := normalizeCooldownPoolKey(curPool)
	if nb != "" && (nb == cb || nb == cp) {
		return true
	}
	if ce, ceCur := normalizeCooldownPoolKey(candEnum), normalizeCooldownPoolKey(curEnum); ce != "" && ce == ceCur {
		return true
	}
	if bc != nil && curEnum != "" && candEnum != "" {
		_, b1 := bc.ResolvePoolCooldownKeys(curEnum)
		_, b2 := bc.ResolvePoolCooldownKeys(candEnum)
		if b1 != "" && b1 == b2 {
			return true
		}
	}
	return false
}

func tierDistanceInOrder(curTier, candTier string, candRank int) int {
	if strings.EqualFold(curTier, candTier) {
		return 0
	}
	order := placement.TierRankOrder(curTier)
	for idx, r := range order {
		if r == candRank {
			return idx + 1
		}
	}
	curRank := placement.ClampCostTierRank(InferModelCostRank("", "", curTier))
	return absInt(candRank-curRank) + len(order) + 1
}

func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}

func normalizedKnownProviderFamily(fam, label, enum, requested string) string {
	if norm := NormalizeProviderFamily(fam); norm != "" && norm != "other" {
		return norm
	}
	if norm := inferModelIDProviderFamily(label, enum, requested); norm != "" && norm != "other" {
		return norm
	}
	return ""
}

// verifierAllowsCandidateFamily enforces a fail-closed same-provider-family invariant
// for verifiers so quota preflight, 429 failover, and stall watchdog switches never
// move a verifier across provider families (workers and coordinators are unaffected).
func verifierAllowsCandidateFamily(mem *MemberRecord, candLabel, candEnum, candFamily string) bool {
	if mem == nil || mem.Role != RoleVerifier {
		return true
	}
	inferredCand := inferModelIDProviderFamily(candLabel, candEnum, "")
	explicitCand := NormalizeProviderFamily(candFamily)
	if explicitCand == "other" {
		explicitCand = ""
	}
	candNorm := cmp.Or(explicitCand, inferredCand)
	if candNorm == "" || (explicitCand != "" && inferredCand != "" && explicitCand != inferredCand) {
		return false
	}
	memProv := NormalizeProviderFamily(mem.ProviderFamily)
	if memProv == "other" {
		memProv = ""
	}
	memModel := normalizedKnownProviderFamily(mem.ModelFamily, mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
	if memProv != "" {
		if candNorm != memProv {
			return false
		}
		if memModel != "" && candNorm != memModel {
			return false
		}
		return true
	}
	return memModel != "" && candNorm == memModel
}

func (m *Manager) selectFallbackCandidatesLocked(
	ls *liveSwarm,
	mem *MemberRecord,
	taskName, curPool, curTier string,
	models []lsclient.ModelInfo,
	now time.Time,
) (sameTier, nextTier *poolFallbackCandidate) {
	if models == nil && len(models) == 0 && m.bucketCtrl != nil {
		models = m.recoveryModelsSnapshot()
	}
	if len(models) == 0 {
		return nil, nil
	}
	curBid := strings.TrimSpace(mem.BucketID)
	if curBid == "" && m.bucketCtrl != nil {
		curBid = m.memberBucketID(mem)
	}
	maxRankCap := ls.maxCostTierRankLocked()
	var avoidCheckpoints []string
	if mem.Role == RoleVerifier {
		avoidCheckpoints = ls.activeWorkerCheckpointsLocked(taskName)
	}
	strictCF := mem.Role == RoleVerifier && ls.aggregate.RequireStrictCrossFamily()
	curRank := placement.ClampCostTierRank(InferModelCostRank(mem.ModelLabel, mem.ModelEnum, cmp.Or(mem.ModelRequested, curTier)))

	var sameList, nextList []poolFallbackCandidate
	for _, mod := range models {
		if mod.Disabled || strings.TrimSpace(mod.ModelEnum) == "" {
			continue
		}
		if mod.QuotaKnown && mod.QuotaPct <= 0 {
			continue
		}
		candBid := memberCandidateBucket(m.bucketCtrl, mod)
		candPoolKey := strings.ToLower(cmp.Or(candBid, strings.TrimSpace(mod.ModelEnum)))
		if samePoolIdentifier(m.bucketCtrl, candBid, mod.ModelEnum, curBid, curPool, mem.ModelEnum) {
			continue
		}
		if m.IsPoolCooledDown(candPoolKey, now) || m.IsPoolCooledDown(candBid, now) || m.IsPoolCooledDown(mod.ModelEnum, now) {
			continue
		}
		remKnown, remPct := mod.QuotaKnown, mod.QuotaPct
		if m.bucketCtrl != nil && candBid != "" {
			if m.bucketCtrl.IsBucketFrozen(candBid) {
				continue
			}
			if !UsesVerifierReserve(mem.QuotaClass, mem.Role) && m.bucketCtrl.IsVerifierReserveActive(candBid) {
				continue
			}
			if st, ok := m.bucketCtrl.Status(candBid); ok {
				if st.QuotaKnown {
					remKnown, remPct = true, st.QuotaPct
					if st.QuotaPct <= 0 {
						continue
					}
				}
			}
		}
		if !remKnown {
			remPct = 100
		}
		candRank := placement.ClampCostTierRank(InferModelCostRank(mod.Label, mod.ModelEnum, ""))
		if err := checkModelRankCap(candRank, maxRankCap); err != nil {
			continue
		}
		candAlias := ""
		if prof := currentCompiledProfile(); prof != nil {
			candAlias = strings.TrimSpace(prof.canonicalAliasForEnum(mod.ModelEnum))
		}
		if candAlias == "" {
			for _, h := range mod.AliasHints {
				if th := strings.TrimSpace(h); th != "" {
					candAlias = th
					break
				}
			}
		}
		if _, err := ls.checkMemberExecutionEligibilityLocked(mem, taskName, mem.Role == RoleVerifier, mod.ModelEnum, mod.Label, nonEmpty(candAlias, mod.ModelEnum)); err != nil {
			continue
		}
		candFam := inferModelFamily(mod.Label, mod.ModelEnum, "")
		if candFam == "" || candFam == "other" {
			if provFam := inferModelIDProviderFamily(mod.Label, mod.ModelEnum, ""); provFam != "" {
				candFam = provFam
			}
		}
		if !verifierAllowsCandidateFamily(mem, mod.Label, mod.ModelEnum, candFam) {
			continue
		}
		if strictCF && candFam != "" {
			cp := InferModelCheckpoint(mod.Label, mod.ModelEnum, "")
			if slices.Contains(avoidCheckpoints, cp) {
				continue
			}
		}
		candTier := CostTierFromRank(candRank)
		cand := poolFallbackCandidate{
			model:     mod,
			poolID:    candPoolKey,
			bucketID:  candBid,
			family:    candFam,
			tier:      candTier,
			rank:      candRank,
			tierDist:  tierDistanceInOrder(curTier, candTier, candRank),
			remPct:    remPct,
			quotaKnow: remKnown,
		}
		if candTier == curTier || candRank == curRank {
			sameList = append(sameList, cand)
		} else {
			nextList = append(nextList, cand)
		}
	}

	sortCandidates := func(list []poolFallbackCandidate) {
		sort.SliceStable(list, func(i, j int) bool {
			if list[i].tierDist != list[j].tierDist {
				return list[i].tierDist < list[j].tierDist
			}
			if math.Abs(list[i].remPct-list[j].remPct) > 1e-6 {
				return list[i].remPct > list[j].remPct
			}
			return list[i].model.ModelEnum < list[j].model.ModelEnum
		})
	}
	if len(sameList) > 0 {
		sortCandidates(sameList)
		best := sameList[0]
		sameTier = &best
	}
	if len(nextList) > 0 {
		sortCandidates(nextList)
		best := nextList[0]
		nextTier = &best
	}
	return sameTier, nextTier
}

func (m *Manager) applyPoolSwitchPreservingHistoryLocked(
	ls *liveSwarm,
	mem *MemberRecord,
	taskName, trigger, tierChoice string,
	fromPool string,
	remPct float64,
	cooldownUntil time.Time,
	chosen poolFallbackCandidate,
	now time.Time,
) (QuotaTurnGuardResult, bool) {
	prevEnum, prevLabel, prevReq := mem.ModelEnum, nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelEnum, mem.ModelRequested)), mem.ModelRequested
	fromTier := nonEmpty(NormalizeCostTier(mem.CostTier), CostTierFromRank(InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)))
	newLabel := nonEmpty(chosen.model.Label, chosen.model.ModelEnum)
	newFam := nonEmpty(chosen.family, inferModelFamily(newLabel, chosen.model.ModelEnum, chosen.model.ModelEnum))
	if newFam == "" || newFam == "other" {
		if provFam := inferModelIDProviderFamily(newLabel, chosen.model.ModelEnum, chosen.model.ModelEnum); provFam != "" {
			newFam = provFam
		}
	}
	if mem.Role == RoleVerifier {
		if !verifierAllowsCandidateFamily(mem, newLabel, chosen.model.ModelEnum, newFam) {
			return QuotaTurnGuardResult{}, false
		}
		prevRawFam := strings.ToLower(strings.TrimSpace(resolveMemberModelFamily(mem)))
		nextRawFam := strings.ToLower(strings.TrimSpace(newFam))
		if prevRawFam != "" && prevRawFam != "auto" && prevRawFam != "other" && prevRawFam != nextRawFam {
			return QuotaTurnGuardResult{}, false
		}
	}
	candAlias := ""
	if prof := currentCompiledProfile(); prof != nil {
		candAlias = strings.TrimSpace(prof.canonicalAliasForEnum(chosen.model.ModelEnum))
	}
	if candAlias == "" {
		for _, h := range chosen.model.AliasHints {
			if th := strings.TrimSpace(h); th != "" {
				candAlias = th
				break
			}
		}
	}
	if _, err := ls.checkMemberExecutionEligibilityLocked(mem, taskName, mem.Role == RoleVerifier, chosen.model.ModelEnum, newLabel, nonEmpty(candAlias, chosen.model.ModelEnum)); err != nil {
		return QuotaTurnGuardResult{}, false
	}
	newBid := chosen.bucketID
	if newBid == "" && m.bucketCtrl != nil {
		newBid = m.bucketCtrl.BucketForModel(chosen.model.ModelEnum, newLabel)
	}
	ch := lifecycle.AutomaticModelChange{
		Expected:      lifecycle.ObserveMemberModel(mem),
		Kind:          lifecycle.ModelCascade,
		Requested:     nonEmpty(candAlias, chosen.model.ModelEnum),
		Enum:          chosen.model.ModelEnum,
		Label:         newLabel,
		Family:        newFam,
		CostTier:      chosen.tier,
		BucketID:      newBid,
		UpdateBucket:  true,
		PreviousModel: nonEmpty(prevReq, prevLabel),
		Now:           now,
	}
	if err := prepareAutomaticModelChangeGuardLocked(ls, mem, ls.aggregate.Task(taskName), &ch); err != nil {
		return QuotaTurnGuardResult{}, false
	}
	next, err := ls.aggregate.AdaptMemberModel(ch)
	if err != nil {
		return QuotaTurnGuardResult{}, false
	}
	*mem = *next
	m.OnExperimentModelSwitchLocked(ls, ls.aggregate.Task(taskName), mem, prevEnum, prevLabel, prevReq, now)
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMember(mem.Name)
	m.syncPoolVerifierLocked(ls, mem)
	m.resetMemberStepClockOnSwitch(ls.swarmID, mem.Name, now)

	toPool := cmp.Or(strings.ToLower(strings.TrimSpace(newBid)), chosen.poolID)
	meta := map[string]string{
		"member":           mem.Name,
		"role":             mem.Role,
		"trigger":          nonEmpty(trigger, "pre_turn"),
		"reason":           tierChoice,
		"from_model":       prevLabel,
		"from_enum":        prevEnum,
		"from_pool":        fromPool,
		"to_model":         mem.ModelLabel,
		"to_enum":          mem.ModelEnum,
		"to_pool":          toPool,
		"to_tier":          chosen.tier,
		"preserve_history": "true",
		"remaining_pct":    strconv.FormatFloat(remPct, 'f', 1, 64),
	}
	if !cooldownUntil.IsZero() {
		meta["cooldown_until_unix"] = strconv.FormatInt(cooldownUntil.UTC().Unix(), 10)
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   BoardActionQuotaPreflightSwitched,
		Author:   RoleCoordinator,
		TaskName: taskName,
		Mentions: []string{mem.Name},
		Text: fmt.Sprintf("Quota preflight switched @%s off pool %q (%s) -> %s (%s, pool=%q, reason=%s, history preserved)",
			mem.Name, fromPool, prevLabel, mem.ModelLabel, mem.ModelEnum, toPool, tierChoice),
		Meta: meta,
	})
	m.scheduleDirtyFlushLocked(ls)

	return QuotaTurnGuardResult{
		Action:           QuotaGuardActionSwitchPool,
		TierChoice:       tierChoice,
		Reason:           tierChoice,
		SwarmID:          ls.swarmID,
		MemberName:       mem.Name,
		TaskName:         taskName,
		Trigger:          nonEmpty(trigger, "pre_turn"),
		FromModel:        prevLabel,
		FromEnum:         prevEnum,
		FromPool:         fromPool,
		FromTier:         fromTier,
		ToModel:          mem.ModelLabel,
		ToEnum:           mem.ModelEnum,
		ToPool:           toPool,
		ToTier:           chosen.tier,
		CooldownUntil:    cooldownUntil,
		RemainingPct:     remPct,
		Switched:         true,
		Exhausted:        true,
		HistoryPreserved: true,
		BoardEmitted:     true,
	}, true
}

// GuardPreTurnDispatch evaluates the member's pool quota & swarm-wide cooldown via
// quota_turn_guard.fari before dispatching a turn, switching off exhausted/cooled-down pools
// when !strict_model_pin (same-tier healthy first, then next-tier spillover via allow_spillover),
// preserving conversation history and emitting system/quota_preflight_switched.
func (m *Manager) GuardPreTurnDispatch(ctx context.Context, req QuotaTurnGuardRequest) QuotaTurnGuardResult {
	_ = ctx
	res := QuotaTurnGuardResult{
		Action:     QuotaGuardActionKeep,
		SwarmID:    strings.TrimSpace(req.SwarmID),
		MemberName: normalizeMemberName(req.MemberName),
		TaskName:   strings.TrimSpace(req.TaskName),
		Trigger:    nonEmpty(strings.TrimSpace(req.Trigger), "pre_turn"),
	}
	if m == nil || res.SwarmID == "" || res.MemberName == "" {
		return res
	}
	ls, err := m.getLive(res.SwarmID)
	if err != nil {
		return res
	}
	now := m.guardNow(req.Now)
	models := req.Models
	modelsExplicit := req.ModelsExplicit || req.Models != nil
	if !modelsExplicit && len(models) == 0 && m.bucketCtrl != nil {
		models = m.recoveryModelsSnapshot()
	} else if modelsExplicit && models == nil {
		models = []lsclient.ModelInfo{}
	}

	m.refreshChildEligibilitySnapshot(ls)
	if err := m.lockHydrated(ls); err != nil {
		return res
	}
	defer ls.mu.Unlock()

	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
		return res
	}
	mem := ls.aggregate.Member(res.MemberName)
	if mem == nil || mem.State == MemberStateKilled {
		return res
	}

	curPool, quotaKnown, remPct, cooldownUntil := m.currentPoolHealthLocked(ls, mem, models, now)
	if req.ForceCurrentPoolSwitch {
		quotaKnown, remPct = true, 0
	}
	strictPin := mem.ExplicitModelPin && !mem.AllowSpillover
	if req.StrictModelPinOverride != nil {
		strictPin = *req.StrictModelPinOverride
	}
	allowSpillover := mem.AllowSpillover
	if req.AllowSpilloverOverride != nil {
		allowSpillover = *req.AllowSpilloverOverride
	}

	curTier := nonEmpty(NormalizeCostTier(mem.CostTier), CostTierFromRank(InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)))
	sameCand, nextCand := m.selectFallbackCandidatesLocked(ls, mem, res.TaskName, curPool, curTier, models, now)

	var cdUnix uint64
	if !cooldownUntil.IsZero() && cooldownUntil.Unix() > 0 {
		cdUnix = uint64(cooldownUntil.Unix())
	}
	res.FromModel = nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelEnum, mem.ModelRequested))
	res.FromEnum = mem.ModelEnum
	res.FromPool = curPool
	res.FromTier = curTier
	res.CooldownUntil = cooldownUntil
	res.RemainingPct = remPct

	fariOut, fariErr := quotaTurnGuardPreflightFn(QuotaTurnGuardPreflightInput{
		QuotaKnown:         quotaKnown,
		RemainingPct:       clampPctToFariUint64(quotaKnown, remPct),
		CooldownUntilUnix:  cdUnix,
		NowUnix:            uint64(max(int64(0), now.Unix())),
		StrictModelPin:     strictPin,
		AllowSpillover:     allowSpillover,
		HasSameTierHealthy: sameCand != nil,
		HasNextTierHealthy: nextCand != nil,
	})
	if fariErr != nil {
		res.Action = QuotaGuardActionEscalate
		res.Reason = "preflight policy error: " + fariErr.Error()
		res.Exhausted = true
		res.ShouldEscalate = true
		return res
	}

	switch {
	case fariOut.Ruling == "deny":
		res.Action = QuotaGuardActionStrictPin
		res.Reason = fariOut.Reason
		res.Exhausted = true
		res.BlockedByStrictPin = true
		return res
	case fariOut.Ruling == "escalate":
		res.Action = QuotaGuardActionEscalate
		res.Reason = fariOut.Reason
		res.Exhausted = true
		res.ShouldEscalate = true
		return res
	case fariOut.Ruling == "grant" && fariOut.Value == QuotaGuardActionSwitchPool:
		var chosen *poolFallbackCandidate
		if fariOut.Reason == "same_tier" {
			chosen = sameCand
		} else {
			chosen = nextCand
		}
		if chosen == nil {
			res.Action = QuotaGuardActionEscalate
			res.Reason = "no eligible fallback candidate"
			res.Exhausted = true
			res.ShouldEscalate = true
			return res
		}
		switchedRes, ok := m.applyPoolSwitchPreservingHistoryLocked(ls, mem, res.TaskName, res.Trigger, fariOut.Reason, curPool, remPct, cooldownUntil, *chosen, now)
		if !ok {
			res.Action = QuotaGuardActionEscalate
			res.Reason = "model switch rejected"
			res.Exhausted = true
			res.ShouldEscalate = true
			return res
		}
		return switchedRes
	default:
		if _, curErr := ls.checkMemberExecutionEligibilityLocked(mem, res.TaskName, mem.Role == RoleVerifier); curErr != nil {
			if strictPin {
				res.Action = QuotaGuardActionStrictPin
				res.BlockedByStrictPin = true
			} else {
				res.Action = QuotaGuardActionEscalate
				res.ShouldEscalate = true
			}
			res.Exhausted = true
			res.Reason = curErr.Error()
			return res
		}
		res.Action = QuotaGuardActionKeep
		res.Reason = fariOut.Reason
		return res
	}
}

// GuardMemberTurn evaluates pre-turn pool health and switches if cooled down or exhausted.
func (m *Manager) GuardMemberTurn(ctx context.Context, swarmID, memberName, taskName string, opts ...QuotaTurnGuardOption) QuotaTurnGuardResult {
	req := QuotaTurnGuardRequest{
		SwarmID:    swarmID,
		MemberName: memberName,
		TaskName:   taskName,
		Trigger:    "pre_turn",
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&req)
		}
	}
	return m.GuardPreTurnDispatch(ctx, req)
}

// GuardCoordinatorWake evaluates @coordinator's pool before waking the coordinator turn.
func (m *Manager) GuardCoordinatorWake(ctx context.Context, swarmID, taskName string, opts ...QuotaTurnGuardOption) QuotaTurnGuardResult {
	req := QuotaTurnGuardRequest{
		SwarmID:    swarmID,
		MemberName: RoleCoordinator,
		TaskName:   taskName,
		Trigger:    "coordinator_wake",
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&req)
		}
	}
	return m.GuardPreTurnDispatch(ctx, req)
}

// HandleMemberQuota429AndFailover records a 429 pool cooldown across the swarm and
// immediately attempts preflight failover off the cooled-down pool preserving history.
func (m *Manager) HandleMemberQuota429AndFailover(
	ctx context.Context,
	swarmID, memberName, taskName, rawErr, userMsg string,
	errorAt time.Time,
	opts ...QuotaTurnGuardOption,
) (PoolCooldownStatus, QuotaTurnGuardResult) {
	cd := m.RecordPool429Failure(swarmID, memberName, "", rawErr, userMsg, errorAt)
	req := QuotaTurnGuardRequest{
		SwarmID:    swarmID,
		MemberName: memberName,
		TaskName:   taskName,
		Trigger:    "quota_429_failover",
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&req)
		}
	}
	return cd, m.GuardPreTurnDispatch(ctx, req)
}

func (m *Manager) memberHasRunningChildTaskLocked(ls *liveSwarm, mem *MemberRecord) bool {
	if ls == nil || !ls.aggregate.Hydrated() || mem == nil {
		return false
	}
	activeTaskByAssignee := make(map[string]string)
	anyActiveTask := false
	for _, t := range ls.aggregate.Tasks() {
		if t != nil && t.Status == TaskStatusActive {
			anyActiveTask = true
			if a := normalizeMemberName(t.Assignee); a != "" {
				activeTaskByAssignee[t.Name] = a
			}
		}
	}
	if mem.Role == RoleCoordinator && anyActiveTask {
		return true
	}
	if m == nil {
		return false
	}
	swarmID := ls.aggregate.SwarmID()
	for _, childLS := range m.activeSwarmsSnapshot(ls, true) {
		childLS.mu.RLock()
		isChild := false
		parentTask := ""
		if childLS.aggregate.Hydrated() && childLS.aggregate.Status() == SwarmStatusActive {
			if lin := childLS.aggregate.Lineage(); lin != nil && lin.ParentSwarmID == swarmID {
				isChild = true
				parentTask = lin.ParentTaskName
			}
		}
		childLS.mu.RUnlock()
		if !isChild {
			continue
		}
		if mem.Role == RoleCoordinator {
			return true
		}
		if parentTask != "" && activeTaskByAssignee[parentTask] == normalizeMemberName(mem.Name) {
			return true
		}
	}
	return false
}

// EvaluateStallWatchdog checks zero-output stall for a worker, verifier, or @coordinator.
// It uses last_model_step_at (isolated from last_system_message_at), applies a 120s threshold
// (240s when context_tokens >= 250000) when working with no running child task, and switches off
// the unhealthy/stalled pool unless strict_model_pin or all eligible fallback pools are exhausted.
func (m *Manager) EvaluateStallWatchdog(ctx context.Context, req StallWatchdogRequest) StallWatchdogResult {
	_ = ctx
	res := StallWatchdogResult{
		Action:     WatchdogActionOK,
		SwarmID:    strings.TrimSpace(req.SwarmID),
		MemberName: normalizeMemberName(req.MemberName),
		TaskName:   strings.TrimSpace(req.TaskName),
	}
	if m == nil || res.SwarmID == "" || res.MemberName == "" {
		return res
	}
	now := m.guardNow(req.Now)
	res.CheckedAt = now
	models := req.Models
	modelsExplicit := req.ModelsExplicit || req.Models != nil
	if !modelsExplicit && len(models) == 0 && m.bucketCtrl != nil {
		models = m.recoveryModelsSnapshot()
	} else if modelsExplicit && models == nil {
		models = []lsclient.ModelInfo{}
	}

	ls, err := m.getLive(res.SwarmID)
	if err != nil {
		return res
	}
	m.refreshChildEligibilitySnapshot(ls)
	if err := m.lockHydrated(ls); err != nil {
		return res
	}
	defer ls.mu.Unlock()

	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
		return res
	}
	mem := ls.aggregate.Member(res.MemberName)
	if mem == nil || mem.State == MemberStateKilled {
		return res
	}
	res.Role = mem.Role
	res.IsCoordinator = mem.Role == RoleCoordinator
	res.IsWorking = mem.State == MemberStateWorking

	clocks := m.MemberStepClocks(res.SwarmID, mem.Name)
	lastModelStep := clocks.LastModelStepAt
	if lastModelStep.IsZero() {
		if !mem.LastModelSwitchAt.IsZero() {
			lastModelStep = mem.LastModelSwitchAt.UTC()
		} else if !mem.CreatedAt.IsZero() {
			lastModelStep = mem.CreatedAt.UTC()
		}
	}
	res.LastModelStepAt = lastModelStep
	res.LastSystemMessageAt = clocks.LastSystemMessageAt

	ctxTokens := max(req.ContextTokens, clocks.ContextTokens)
	if m.usageTracker != nil && mem.ConversationID != "" {
		hw := m.usageTracker.HighWater(mem.ConversationID)
		ctxTokens = max(ctxTokens, sessionContextTokens(&hw))
	}
	res.ContextTokens = ctxTokens

	hasRunningChild := false
	if req.HasRunningChildTask != nil {
		hasRunningChild = *req.HasRunningChildTask
	} else {
		hasRunningChild = m.memberHasRunningChildTaskLocked(ls, mem)
	}
	res.HasRunningChildTask = hasRunningChild

	var elapsedSec uint64
	if !lastModelStep.IsZero() && now.After(lastModelStep) {
		elapsed := now.Sub(lastModelStep)
		res.Elapsed = elapsed
		elapsedSec = uint64(elapsed / time.Second)
	}
	res.Threshold = DefaultStallWatchdogThreshold
	if thrOut, thrErr := QuotaTurnGuardStallThreshold(QuotaTurnGuardStallThresholdInput{ContextTokens: uint64(max(0, ctxTokens))}); thrErr == nil {
		if sec, pErr := strconv.ParseInt(thrOut.Value, 10, 64); pErr == nil && sec > 0 {
			res.Threshold = time.Duration(sec) * time.Second
		}
	}

	curPool, quotaKnown, remPct, cooldownUntil := m.currentPoolHealthLocked(ls, mem, models, now)
	res.PoolID = curPool
	strictPin := mem.ExplicitModelPin && !mem.AllowSpillover
	curTier := nonEmpty(NormalizeCostTier(mem.CostTier), CostTierFromRank(InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)))
	sameCand, nextCand := m.selectFallbackCandidatesLocked(ls, mem, res.TaskName, curPool, curTier, models, now)

	var cdUnix uint64
	if !cooldownUntil.IsZero() && cooldownUntil.Unix() > 0 {
		cdUnix = uint64(cooldownUntil.Unix())
	}
	wdOut, wdErr := quotaTurnGuardWatchdogFn(QuotaTurnGuardWatchdogInput{
		IsWorking:                res.IsWorking,
		HasRunningChildTask:      hasRunningChild,
		ContextTokens:            uint64(max(0, ctxTokens)),
		ElapsedSinceModelStepSec: elapsedSec,
		QuotaKnown:               quotaKnown,
		RemainingPct:             clampPctToFariUint64(quotaKnown, remPct),
		CooldownUntilUnix:        cdUnix,
		NowUnix:                  uint64(max(int64(0), now.Unix())),
		StrictModelPin:           strictPin,
		AllowSpillover:           mem.AllowSpillover,
		HasSameTierHealthy:       sameCand != nil,
		HasNextTierHealthy:       nextCand != nil,
	})
	if wdErr != nil {
		res.Action = QuotaGuardActionEscalate
		res.Reason = "watchdog policy error: " + wdErr.Error()
		res.Stalled = true
		res.ShouldEscalate = true
		return res
	}
	res.Reason = wdOut.Reason
	if wdOut.Ruling == "grant" && wdOut.Value == WatchdogActionOK {
		if _, curErr := ls.checkMemberExecutionEligibilityLocked(mem, res.TaskName, mem.Role == RoleVerifier); curErr != nil {
			res.Action = QuotaGuardActionEscalate
			res.Reason = curErr.Error()
			res.ShouldEscalate = true
			res.BlockedByStrictPin = strictPin
			return res
		}
		return res
	}
	res.Stalled = true

	if wdOut.Ruling == "grant" && wdOut.Value == QuotaGuardActionSwitchPool {
		var chosen *poolFallbackCandidate
		if wdOut.Reason == "same_tier" {
			chosen = sameCand
		} else {
			chosen = nextCand
		}
		if chosen != nil {
			res.Action = QuotaGuardActionSwitchPool
			res.SwitchedToModel = chosen.model.ModelEnum
			res.SwitchedToPool = cmp.Or(strings.ToLower(chosen.bucketID), chosen.poolID)
			if !req.SkipAutoSwitch {
				if swRes, ok := m.applyPoolSwitchPreservingHistoryLocked(ls, mem, res.TaskName, "stall_watchdog", wdOut.Reason, curPool, remPct, cooldownUntil, *chosen, now); ok {
					res.Switched = true
					res.SwitchedToModel = swRes.ToEnum
					res.SwitchedToPool = swRes.ToPool
					return res
				}
			} else {
				return res
			}
		}
	}

	res.Action = QuotaGuardActionEscalate
	res.ShouldEscalate = true
	res.BlockedByStrictPin = wdOut.Value == "strict_pin"
	if !req.SkipAutoSwitch {
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   BoardActionStallWatchdogEscalated,
			Author:   RoleCoordinator,
			TaskName: res.TaskName,
			Mentions: []string{mem.Name},
			Text: fmt.Sprintf("Stall watchdog escalated @%s (role=%s, elapsed=%s, threshold=%s, reason=%s)",
				mem.Name, mem.Role, res.Elapsed.Truncate(time.Second), res.Threshold, res.Reason),
			Meta: map[string]string{
				"member":                  mem.Name,
				"role":                    mem.Role,
				"pool_id":                 curPool,
				"elapsed_sec":             strconv.FormatInt(int64(res.Elapsed/time.Second), 10),
				"threshold_sec":           strconv.FormatInt(int64(res.Threshold/time.Second), 10),
				"context_tokens":          strconv.FormatInt(ctxTokens, 10),
				"blocked_by_strict_pin":   strconv.FormatBool(res.BlockedByStrictPin),
				"last_model_step_at_unix": strconv.FormatInt(lastModelStep.Unix(), 10),
			},
		})
		m.scheduleDirtyFlushLocked(ls)
	}
	return res
}
