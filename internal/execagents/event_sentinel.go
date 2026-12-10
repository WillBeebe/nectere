package execagents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

const (
	defaultSentinelRestartThreshold    = 3
	defaultSentinelSlowHTTPCountThresh = 5
	defaultSentinelSlowHTTPMsThresh    = 2000
	defaultSentinelSSEMaxSubscribers   = 56 // warn near 64 SSE cap
	defaultSentinelBudgetWarnPct       = 80.0
	defaultSentinelBudgetCritPct       = 95.0
	defaultSentinelCooldownSeconds     = 60
)

// SentinelHealthSnapshot mirrors GET /api/health without importing internal/server.
type SentinelHealthSnapshot struct {
	Status               string `json:"status"`
	UptimeSeconds        int    `json:"uptime_seconds"`
	LSConnected          *bool  `json:"ls_connected,omitempty"`
	ModelCount           int    `json:"model_count"`
	ActiveRuns           int    `json:"active_runs"`
	ActiveSwarms         int    `json:"active_swarms"`
	ActiveSSESubscribers int    `json:"active_sse_subscribers"`
	StoreStats           *struct {
		SQLitePageCacheBytes int64 `json:"sqlite_page_cache_bytes,omitempty"`
		SQLiteCacheCapBytes  int64 `json:"sqlite_cache_cap_bytes,omitempty"`
		CombinedCacheBytes   int64 `json:"combined_cache_bytes,omitempty"`
	} `json:"store_stats,omitempty"`
}

// SentinelTelemetrySnapshot mirrors GET /api/swarms/{id}/telemetry without importing internal/server.
type SentinelTelemetrySnapshot struct {
	Status                  string         `json:"status,omitempty"`
	WallClockMs             int64          `json:"wall_clock_ms,omitempty"`
	TaskCount               int            `json:"task_count,omitempty"`
	TotalDissents           int            `json:"total_dissents,omitempty"`
	MissingObligationsCount int            `json:"missing_obligations_count,omitempty"`
	PendingReclaimCount     int            `json:"pending_reclaim_count,omitempty"`
	TamperedRationales      int            `json:"tampered_rationales,omitempty"`
	AttentionKindCounts     map[string]int `json:"attention_kind_counts,omitempty"`
	BudgetPct               *float64       `json:"budget_pct,omitempty"`
	Warned80                *bool          `json:"warned_80,omitempty"`
}

// SentinelWaitForSnapshot mirrors GET /api/swarms/{id}/waitfor without importing internal/swarm.
type SentinelWaitForSnapshot struct {
	SwarmID    string `json:"swarm_id,omitempty"`
	Healthy    *bool  `json:"healthy,omitempty"`
	CycleCount int    `json:"cycle_count,omitempty"`
	StallCount int    `json:"stall_count,omitempty"`
	Cycles     []struct {
		Nodes []string `json:"nodes"`
	} `json:"cycles,omitempty"`
	Stalls []struct {
		Kind   string `json:"kind"`
		Node   string `json:"node"`
		Detail string `json:"detail"`
	} `json:"stalls,omitempty"`
}

// SentinelProcessSignals captures restarts, slow HTTP telemetry, and runtime/protocol
// revision signals observed across the Comlink/sidecar mesh.
type SentinelProcessSignals struct {
	RestartCount     int    `json:"restart_count,omitempty"`
	SlowHTTPCount    int    `json:"slow_http_count,omitempty"`
	SlowHTTPMaxMs    int64  `json:"slow_http_max_ms,omitempty"`
	SlowHTTPP95Ms    int64  `json:"slow_http_p95_ms,omitempty"`
	ExpectedRevision string `json:"expected_revision,omitempty"`
	ObservedRevision string `json:"observed_revision,omitempty"`
	Source           string `json:"source,omitempty"`
}

// SentinelThresholds configures deterministic alert thresholds.
type SentinelThresholds struct {
	MaxRestarts          int     `json:"max_restarts,omitempty"`
	MaxSlowHTTPCount     int     `json:"max_slow_http_count,omitempty"`
	SlowHTTPMsThreshold  int64   `json:"slow_http_ms_threshold,omitempty"`
	MaxSSESubscribers    int     `json:"max_sse_subscribers,omitempty"`
	BudgetWarnPct        float64 `json:"budget_warn_pct,omitempty"`
	BudgetCritPct        float64 `json:"budget_crit_pct,omitempty"`
	EmitCooldownSeconds  int     `json:"emit_cooldown_seconds,omitempty"`
}

// EventSentinelInput is the turn payload for comlink-event-sentinel.
type EventSentinelInput struct {
	SwarmID          string                     `json:"swarm_id,omitempty"`
	ScopeKey         string                     `json:"scope_key,omitempty"`
	NowUTC           string                     `json:"now_utc,omitempty"` // optional RFC3339 override for deterministic replay
	Health           *SentinelHealthSnapshot    `json:"health,omitempty"`
	Telemetry        *SentinelTelemetrySnapshot `json:"telemetry,omitempty"`
	WaitFor          *SentinelWaitForSnapshot   `json:"waitfor,omitempty"`
	Signals          *SentinelProcessSignals    `json:"signals,omitempty"`
	Thresholds       SentinelThresholds         `json:"thresholds,omitempty"`
	FetchFromSidecar bool                       `json:"fetch_from_sidecar,omitempty"`
	EmitHazards      bool                       `json:"emit_hazards,omitempty"`
}

// SentinelHazard is one deterministic anomaly detected by comlink-event-sentinel.
type SentinelHazard struct {
	Category    string `json:"category"` // health | telemetry | waitfor | restarts | slow_http | revisions
	Severity    string `json:"severity"` // warn | critical
	Code        string `json:"code"`
	Summary     string `json:"summary"`
	Fingerprint string `json:"fingerprint"`
	Emitted     bool   `json:"emitted,omitempty"`
	Suppressed  bool   `json:"suppressed,omitempty"`
}

// EventSentinelReport is the deterministic zero-token sentinel evaluation output.
type EventSentinelReport struct {
	ScopeKey         string           `json:"scope_key"`
	ObservedAtUTC    string           `json:"observed_at_utc"`
	Healthy          bool             `json:"healthy"`
	HazardCount      int              `json:"hazard_count"`
	CriticalCount    int              `json:"critical_count"`
	WarnCount        int              `json:"warn_count"`
	HazardsEmitted   int              `json:"hazards_emitted"`
	HazardsSuppressed int             `json:"hazards_suppressed"`
	Hazards          []SentinelHazard `json:"hazards,omitempty"`
	SidecarSources   []string         `json:"sidecar_sources,omitempty"`
}

type sentinelScopeState struct {
	lastRevision     string
	lastRestartCount int
	lastEmittedUnix  map[string]int64
}

// EventSentinelEngine implements Wave-2 Style #3 Agent "comlink-event-sentinel":
// a standing zero-token observer watching health, telemetry, waitfor, restarts,
// slow_http, and revisions and emitting structured hazard entries via CallMCP.
type EventSentinelEngine struct {
	mu     sync.Mutex
	states map[string]*sentinelScopeState
	now    func() time.Time
}

// NewEventSentinelEngine creates a deterministic standing zero-token event sentinel.
func NewEventSentinelEngine() *EventSentinelEngine {
	return &EventSentinelEngine{
		states: make(map[string]*sentinelScopeState),
		now:    func() time.Time { return time.Now().UTC() },
	}
}

func (e *EventSentinelEngine) Name() string { return "comlink-event-sentinel" }

func (e *EventSentinelEngine) Capabilities() []string {
	return []string{
		"health_watch",
		"telemetry_watch",
		"waitfor_watch",
		"restart_storm_detect",
		"slow_http_detect",
		"revision_drift_detect",
		"hazard_emit",
	}
}

func (e *EventSentinelEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	var in EventSentinelInput
	if err := decodePayloadOrPrompt(req, &in); err != nil {
		return TurnResponse{Action: "error", Summary: "invalid event-sentinel payload"}, fmt.Errorf("event-sentinel: parse payload: %w", err)
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID)
	scopeKey := firstNonEmpty(in.ScopeKey, swarmID, "default")

	now := e.now().UTC()
	if ts := strings.TrimSpace(in.NowUTC); ts != "" {
		parsed, err := time.Parse(time.RFC3339, ts)
		if err != nil {
			return TurnResponse{Action: "error", Summary: "invalid now_utc"}, fmt.Errorf("event-sentinel: invalid now_utc: %w", err)
		}
		now = parsed.UTC()
	}

	var fetchedSources []string
	if in.FetchFromSidecar {
		if client == nil {
			return TurnResponse{Action: "fail_closed", Summary: "sidecar client unavailable for fetch_from_sidecar"}, errors.New("event-sentinel: sidecar client unavailable (fail closed)")
		}
		fetchedSources = e.fetchFromSidecar(ctx, client, swarmID, &in)
	}

	if in.Health == nil && in.Telemetry == nil && in.WaitFor == nil && in.Signals == nil {
		return TurnResponse{Action: "fail_closed", Summary: "no sentinel observation inputs supplied"}, errors.New("event-sentinel: no observation inputs supplied (fail closed)")
	}

	rep := e.evaluate(scopeKey, in, now)
	rep.SidecarSources = fetchedSources

	mcpCalls := 0
	if in.EmitHazards && !rep.Healthy && client != nil && swarmID != "" {
		th := normalizeSentinelThresholds(in.Thresholds)
		cooldownSec := int64(th.EmitCooldownSeconds)
		nowUnix := now.Unix()

		for i := range rep.Hazards {
			h := &rep.Hazards[i]
			if !e.shouldEmitHazard(scopeKey, h.Fingerprint, nowUnix, cooldownSec) {
				h.Suppressed = true
				rep.HazardsSuppressed++
				continue
			}
			_, err := client.CallMCP(ctx, "nex_blackboard_put", map[string]any{
				"swarm_id":       swarmID,
				"kind":           "hazard",
				"domain":         "event_sentinel",
				"title":          fmt.Sprintf("[%s/%s] %s", strings.ToUpper(h.Severity), h.Category, h.Code),
				"body":           fmt.Sprintf("%s (scope=%s observed_at=%s fingerprint=%s)", h.Summary, scopeKey, rep.ObservedAtUTC, shortHex(h.Fingerprint)),
				"notify_channel": "hazards",
			})
			mcpCalls++
			if err == nil {
				h.Emitted = true
				rep.HazardsEmitted++
				e.recordHazardEmitted(scopeKey, h.Fingerprint, nowUnix)
			}
		}
	}

	action := "healthy"
	if !rep.Healthy {
		if rep.CriticalCount > 0 {
			action = "critical_hazards_detected"
		} else {
			action = "hazards_detected"
		}
	}
	summary := fmt.Sprintf("comlink-event-sentinel %s on %s: hazards=%d (critical=%d, warn=%d, emitted=%d, suppressed=%d)",
		action, scopeKey, rep.HazardCount, rep.CriticalCount, rep.WarnCount, rep.HazardsEmitted, rep.HazardsSuppressed)
	return TurnResponse{
		Action:   action,
		Summary:  summary,
		Data:     rep,
		MCPCalls: mcpCalls,
	}, nil
}

func (e *EventSentinelEngine) evaluate(scopeKey string, in EventSentinelInput, now time.Time) EventSentinelReport {
	th := normalizeSentinelThresholds(in.Thresholds)
	var hazards []SentinelHazard
	addHazard := func(category, severity, code, summary string) {
		fp := sentinelFingerprint(scopeKey, category, code)
		hazards = append(hazards, SentinelHazard{
			Category:    category,
			Severity:    severity,
			Code:        code,
			Summary:     summary,
			Fingerprint: fp,
		})
	}

	// 1. Health watch (GET /api/health).
	if h := in.Health; h != nil {
		if st := strings.ToLower(strings.TrimSpace(h.Status)); st != "" && st != "ok" {
			addHazard("health", "critical", "sidecar_unhealthy", fmt.Sprintf("sidecar health status=%q (uptime=%ds)", h.Status, h.UptimeSeconds))
		}
		if h.LSConnected != nil && !*h.LSConnected {
			addHazard("health", "critical", "ls_disconnected", "language server disconnected (ls_connected=false)")
		}
		if h.ActiveSSESubscribers >= th.MaxSSESubscribers {
			addHazard("health", "warn", "sse_saturation", fmt.Sprintf("active SSE subscribers=%d >= threshold=%d", h.ActiveSSESubscribers, th.MaxSSESubscribers))
		}
		if h.StoreStats != nil && h.StoreStats.SQLiteCacheCapBytes > 0 && h.StoreStats.CombinedCacheBytes > h.StoreStats.SQLiteCacheCapBytes {
			addHazard("health", "warn", "cache_cap_exceeded", fmt.Sprintf("combined_cache_bytes=%d exceeds cap=%d", h.StoreStats.CombinedCacheBytes, h.StoreStats.SQLiteCacheCapBytes))
		}
	}

	// 2. Telemetry watch (GET /api/swarms/{id}/telemetry).
	if tm := in.Telemetry; tm != nil {
		if tm.TamperedRationales > 0 {
			addHazard("telemetry", "critical", "tampered_rationales", fmt.Sprintf("detected %d tampered sealed accord rationale(s)", tm.TamperedRationales))
		}
		if tm.MissingObligationsCount > 0 {
			addHazard("telemetry", "warn", "missing_obligations", fmt.Sprintf("swarm has %d missing evidence obligation(s)", tm.MissingObligationsCount))
		}
		if tm.PendingReclaimCount > 0 {
			addHazard("telemetry", "warn", "pending_reclaims", fmt.Sprintf("swarm has %d pending task reclaim(s)", tm.PendingReclaimCount))
		}
		if tm.BudgetPct != nil {
			pct := *tm.BudgetPct
			if pct >= th.BudgetCritPct {
				addHazard("telemetry", "critical", "budget_critical", fmt.Sprintf("swarm budget utilization %.1f%% >= %.1f%%", pct, th.BudgetCritPct))
			} else if pct >= th.BudgetWarnPct {
				addHazard("telemetry", "warn", "budget_warn", fmt.Sprintf("swarm budget utilization %.1f%% >= %.1f%%", pct, th.BudgetWarnPct))
			}
		}
		if len(tm.AttentionKindCounts) > 0 {
			totalAtt := 0
			for _, c := range tm.AttentionKindCounts {
				totalAtt += c
			}
			if totalAtt > 0 {
				addHazard("telemetry", "warn", "pending_attention_events", fmt.Sprintf("swarm has %d pending attention event(s)", totalAtt))
			}
		}
	}

	// 3. WaitFor watch (GET /api/swarms/{id}/waitfor).
	if wf := in.WaitFor; wf != nil {
		cycleCount := wf.CycleCount
		if len(wf.Cycles) > cycleCount {
			cycleCount = len(wf.Cycles)
		}
		stallCount := wf.StallCount
		if len(wf.Stalls) > stallCount {
			stallCount = len(wf.Stalls)
		}
		if cycleCount > 0 {
			addHazard("waitfor", "critical", "waitfor_deadlock_cycle", fmt.Sprintf("waitfor graph reports %d deadlock cycle(s)", cycleCount))
		}
		if stallCount > 0 {
			addHazard("waitfor", "warn", "waitfor_stalls", fmt.Sprintf("waitfor graph reports %d stalled/orphaned node(s)", stallCount))
		}
		if wf.Healthy != nil && !*wf.Healthy && cycleCount == 0 && stallCount == 0 {
			addHazard("waitfor", "warn", "waitfor_unhealthy", "waitfor graph reports healthy=false")
		}
	}

	// 4. Process / Comlink signals: restarts, slow_http, and revisions.
	if sig := in.Signals; sig != nil {
		e.mu.Lock()
		st := e.states[scopeKey]
		if st == nil {
			st = &sentinelScopeState{lastEmittedUnix: make(map[string]int64)}
			e.states[scopeKey] = st
		}
		prevRev := st.lastRevision
		prevRestarts := st.lastRestartCount
		if sig.RestartCount > st.lastRestartCount {
			st.lastRestartCount = sig.RestartCount
		}
		obsRev := strings.TrimSpace(sig.ObservedRevision)
		if obsRev != "" {
			st.lastRevision = obsRev
		}
		e.mu.Unlock()

		if sig.RestartCount >= th.MaxRestarts {
			addHazard("restarts", "critical", "restart_storm", fmt.Sprintf("process/peer restart_count=%d >= threshold=%d (prev=%d)", sig.RestartCount, th.MaxRestarts, prevRestarts))
		} else if prevRestarts > 0 && sig.RestartCount > prevRestarts {
			addHazard("restarts", "warn", "restart_increment", fmt.Sprintf("process/peer restarted (%d -> %d)", prevRestarts, sig.RestartCount))
		}

		if sig.SlowHTTPCount >= th.MaxSlowHTTPCount {
			addHazard("slow_http", "warn", "slow_http_spike", fmt.Sprintf("slow_http_count=%d >= threshold=%d (p95=%dms max=%dms)", sig.SlowHTTPCount, th.MaxSlowHTTPCount, sig.SlowHTTPP95Ms, sig.SlowHTTPMaxMs))
		}
		if sig.SlowHTTPP95Ms >= th.SlowHTTPMsThreshold {
			addHazard("slow_http", "critical", "slow_http_p95", fmt.Sprintf("slow_http_p95_ms=%d >= threshold=%dms", sig.SlowHTTPP95Ms, th.SlowHTTPMsThreshold))
		} else if sig.SlowHTTPMaxMs >= th.SlowHTTPMsThreshold*2 {
			addHazard("slow_http", "warn", "slow_http_tail", fmt.Sprintf("slow_http_max_ms=%d >= 2x threshold (%dms)", sig.SlowHTTPMaxMs, th.SlowHTTPMsThreshold*2))
		}

		expRev := strings.TrimSpace(sig.ExpectedRevision)
		if expRev != "" && obsRev != "" && expRev != obsRev {
			addHazard("revisions", "critical", "revision_mismatch", fmt.Sprintf("observed revision %q != expected %q", obsRev, expRev))
		} else if prevRev != "" && obsRev != "" && prevRev != obsRev {
			addHazard("revisions", "warn", "revision_drift", fmt.Sprintf("observed revision changed %q -> %q", prevRev, obsRev))
		}
	}

	sort.Slice(hazards, func(i, j int) bool {
		if hazards[i].Severity != hazards[j].Severity {
			// critical before warn
			return hazards[i].Severity < hazards[j].Severity
		}
		if hazards[i].Category != hazards[j].Category {
			return hazards[i].Category < hazards[j].Category
		}
		return hazards[i].Code < hazards[j].Code
	})

	critCount := 0
	warnCount := 0
	for _, h := range hazards {
		if h.Severity == "critical" {
			critCount++
		} else {
			warnCount++
		}
	}

	return EventSentinelReport{
		ScopeKey:      scopeKey,
		ObservedAtUTC: now.Format(time.RFC3339),
		Healthy:       len(hazards) == 0,
		HazardCount:   len(hazards),
		CriticalCount: critCount,
		WarnCount:     warnCount,
		Hazards:       hazards,
	}
}

func (e *EventSentinelEngine) shouldEmitHazard(scopeKey, fingerprint string, nowUnix, cooldownSec int64) bool {
	if cooldownSec <= 0 {
		return true
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	st := e.states[scopeKey]
	if st == nil || st.lastEmittedUnix == nil {
		return true
	}
	last, ok := st.lastEmittedUnix[fingerprint]
	if !ok {
		return true
	}
	return nowUnix-last >= cooldownSec
}

func (e *EventSentinelEngine) recordHazardEmitted(scopeKey, fingerprint string, nowUnix int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	st := e.states[scopeKey]
	if st == nil {
		st = &sentinelScopeState{lastEmittedUnix: make(map[string]int64)}
		e.states[scopeKey] = st
	}
	if st.lastEmittedUnix == nil {
		st.lastEmittedUnix = make(map[string]int64)
	}
	st.lastEmittedUnix[fingerprint] = nowUnix
}

// fetchFromSidecar queries ONLY ExecAuth-permitted read-only loopback routes:
// GET /api/health, GET /api/swarms/{id}/telemetry, GET /api/swarms/{id}/waitfor.
func (e *EventSentinelEngine) fetchFromSidecar(ctx context.Context, client SidecarClient, swarmID string, in *EventSentinelInput) []string {
	var sources []string
	if in.Health == nil {
		var h SentinelHealthSnapshot
		if err := client.GetJSON(ctx, "/api/health", &h); err == nil {
			in.Health = &h
			sources = append(sources, "/api/health")
		}
	}
	if swarmID != "" {
		esc := url.PathEscape(swarmID)
		if in.Telemetry == nil {
			var tm SentinelTelemetrySnapshot
			if err := client.GetJSON(ctx, "/api/swarms/"+esc+"/telemetry", &tm); err == nil {
				in.Telemetry = &tm
				sources = append(sources, "/api/swarms/"+esc+"/telemetry")
			}
		}
		if in.WaitFor == nil {
			var wf SentinelWaitForSnapshot
			if err := client.GetJSON(ctx, "/api/swarms/"+esc+"/waitfor", &wf); err == nil {
				in.WaitFor = &wf
				sources = append(sources, "/api/swarms/"+esc+"/waitfor")
			}
		}
	}
	return sources
}

func normalizeSentinelThresholds(t SentinelThresholds) SentinelThresholds {
	if t.MaxRestarts <= 0 {
		t.MaxRestarts = defaultSentinelRestartThreshold
	}
	if t.MaxSlowHTTPCount <= 0 {
		t.MaxSlowHTTPCount = defaultSentinelSlowHTTPCountThresh
	}
	if t.SlowHTTPMsThreshold <= 0 {
		t.SlowHTTPMsThreshold = defaultSentinelSlowHTTPMsThresh
	}
	if t.MaxSSESubscribers <= 0 {
		t.MaxSSESubscribers = defaultSentinelSSEMaxSubscribers
	}
	if t.BudgetWarnPct <= 0 {
		t.BudgetWarnPct = defaultSentinelBudgetWarnPct
	}
	if t.BudgetCritPct <= 0 {
		t.BudgetCritPct = defaultSentinelBudgetCritPct
	}
	if t.BudgetCritPct <= t.BudgetWarnPct {
		t.BudgetCritPct = t.BudgetWarnPct + 10.0
	}
	if t.EmitCooldownSeconds <= 0 {
		t.EmitCooldownSeconds = defaultSentinelCooldownSeconds
	}
	return t
}

func sentinelFingerprint(scopeKey, category, code string) string {
	sum := sha256.Sum256([]byte("nectere/event-sentinel/v1:" + scopeKey + ":" + category + ":" + code))
	return hex.EncodeToString(sum[:])
}
