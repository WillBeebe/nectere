package execagents

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	defaultSentinelRestartThreshold    = 3
	defaultSentinelSlowHTTPCountThresh = 5
	defaultSentinelSlowHTTPMsThresh    = 2000
	defaultSentinelSSEMaxSubscribers   = 56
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

// SentinelProcessSignals captures restarts, slow HTTP telemetry, and revision drift.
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
	MaxRestarts         int     `json:"max_restarts,omitempty"`
	MaxSlowHTTPCount    int     `json:"max_slow_http_count,omitempty"`
	SlowHTTPMsThreshold int64   `json:"slow_http_ms_threshold,omitempty"`
	MaxSSESubscribers   int     `json:"max_sse_subscribers,omitempty"`
	BudgetWarnPct       float64 `json:"budget_warn_pct,omitempty"`
	BudgetCritPct       float64 `json:"budget_crit_pct,omitempty"`
	EmitCooldownSeconds int     `json:"emit_cooldown_seconds,omitempty"`
}

// EventSentinelInput is the turn payload for comlink-event-sentinel.
type EventSentinelInput struct {
	SwarmID          string                     `json:"swarm_id,omitempty"`
	ScopeKey         string                     `json:"scope_key,omitempty"`
	NowUTC           string                     `json:"now_utc,omitempty"`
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
	Category    string `json:"category"`
	Severity    string `json:"severity"`
	Code        string `json:"code"`
	Summary     string `json:"summary"`
	Fingerprint string `json:"fingerprint"`
	Emitted     bool   `json:"emitted,omitempty"`
	Suppressed  bool   `json:"suppressed,omitempty"`
}

// EventSentinelReport is the deterministic zero-token sentinel evaluation output.
type EventSentinelReport struct {
	ScopeKey          string           `json:"scope_key"`
	ObservedAtUTC     string           `json:"observed_at_utc"`
	Healthy           bool             `json:"healthy"`
	HazardCount       int              `json:"hazard_count"`
	CriticalCount     int              `json:"critical_count"`
	WarnCount         int              `json:"warn_count"`
	HazardsEmitted    int              `json:"hazards_emitted"`
	HazardsSuppressed int              `json:"hazards_suppressed"`
	Hazards           []SentinelHazard `json:"hazards,omitempty"`
	SidecarSources    []string         `json:"sidecar_sources,omitempty"`
}

type sentinelScopeState struct {
	lastRevision     string
	lastRestartCount int
	lastEmittedUnix  map[string]int64
}

// EventSentinelEngine implements Wave-2 Style #3 Agent "comlink-event-sentinel".
type EventSentinelEngine struct {
	mu     sync.Mutex
	states map[string]*sentinelScopeState
	now    func() time.Time
}

// NewEventSentinelEngine creates a deterministic standing zero-token event sentinel.
func NewEventSentinelEngine() *EventSentinelEngine {
	return &EventSentinelEngine{states: make(map[string]*sentinelScopeState), now: func() time.Time { return time.Now().UTC() }}
}

func (e *EventSentinelEngine) Name() string { return "comlink-event-sentinel" }
func (e *EventSentinelEngine) Capabilities() []string {
	return []string{"health_watch", "telemetry_watch", "waitfor_watch", "restart_storm_detect", "slow_http_detect", "revision_drift_detect", "hazard_emit"}
}

func (e *EventSentinelEngine) ensureScopeStateLocked(scopeKey string) *sentinelScopeState {
	st := e.states[scopeKey]
	if st == nil {
		st = &sentinelScopeState{lastEmittedUnix: make(map[string]int64)}
		e.states[scopeKey] = st
	}
	return st
}

func (e *EventSentinelEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	in, now, errResp, err := parseTurnAndNow(req, "event-sentinel", e.now, func(p *EventSentinelInput) string { return p.NowUTC })
	if err != nil {
		return errResp, err
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID)
	scopeKey := firstNonEmpty(in.ScopeKey, swarmID, "default")
	var fetchedSources []string
	if in.FetchFromSidecar {
		if client == nil {
			return failClosed("event-sentinel", "sidecar client unavailable")
		}
		fetchIfNil(ctx, client, "/api/health", &in.Health, &fetchedSources)
		if swarmID != "" {
			esc := url.PathEscape(swarmID)
			fetchIfNil(ctx, client, "/api/swarms/"+esc+"/telemetry", &in.Telemetry, &fetchedSources)
			fetchIfNil(ctx, client, "/api/swarms/"+esc+"/waitfor", &in.WaitFor, &fetchedSources)
		}
	}
	if in.Health == nil && in.Telemetry == nil && in.WaitFor == nil && in.Signals == nil {
		return failClosed("event-sentinel", "no observation inputs supplied")
	}

	rep := e.evaluate(scopeKey, in, now)
	rep.SidecarSources = fetchedSources
	mcpCalls := 0
	if in.EmitHazards && !rep.Healthy && client != nil && swarmID != "" {
		cooldownSec, nowUnix := int64(normalizeSentinelThresholds(in.Thresholds).EmitCooldownSeconds), now.Unix()
		for i := range rep.Hazards {
			h := &rep.Hazards[i]
			e.mu.Lock()
			last, ok := e.ensureScopeStateLocked(scopeKey).lastEmittedUnix[h.Fingerprint]
			e.mu.Unlock()
			if cooldownSec > 0 && ok && nowUnix-last < cooldownSec {
				h.Suppressed = true
				rep.HazardsSuppressed++
				continue
			}
			mcpCalls++
			if _, err := postBlackboardAdvisory(ctx, client, swarmID, "hazard", "event_sentinel",
				fmt.Sprintf("[%s/%s] %s", strings.ToUpper(h.Severity), h.Category, h.Code),
				fmt.Sprintf("%s (scope=%s observed_at=%s fingerprint=%s)", h.Summary, scopeKey, rep.ObservedAtUTC, shortHex(h.Fingerprint)), "hazards"); err == nil {
				h.Emitted = true
				rep.HazardsEmitted++
				e.mu.Lock()
				e.ensureScopeStateLocked(scopeKey).lastEmittedUnix[h.Fingerprint] = nowUnix
				e.mu.Unlock()
			}
		}
	}

	action := "healthy"
	if !rep.Healthy {
		if action = "hazards_detected"; rep.CriticalCount > 0 {
			action = "critical_hazards_detected"
		}
	}
	return TurnResponse{
		Action: action, Data: rep, MCPCalls: mcpCalls,
		Summary: fmt.Sprintf("comlink-event-sentinel %s on %s: hazards=%d (critical=%d, warn=%d, emitted=%d, suppressed=%d)",
			action, scopeKey, rep.HazardCount, rep.CriticalCount, rep.WarnCount, rep.HazardsEmitted, rep.HazardsSuppressed),
	}, nil
}

func (e *EventSentinelEngine) evaluate(scopeKey string, in EventSentinelInput, now time.Time) EventSentinelReport {
	th := normalizeSentinelThresholds(in.Thresholds)
	var hazards []SentinelHazard
	add := func(cond bool, category, severity, code, summary string) {
		if !cond {
			return
		}
		sum := sha256.Sum256([]byte("nectere/event-sentinel/v1:" + scopeKey + ":" + category + ":" + code))
		hazards = append(hazards, SentinelHazard{category, severity, code, summary, hex.EncodeToString(sum[:]), false, false})
	}
	if h := in.Health; h != nil {
		st := strings.ToLower(strings.TrimSpace(h.Status))
		add(st != "" && st != "ok", "health", "critical", "sidecar_unhealthy", fmt.Sprintf("sidecar health status=%q (uptime=%ds)", h.Status, h.UptimeSeconds))
		add(h.LSConnected != nil && !*h.LSConnected, "health", "critical", "ls_disconnected", "language server disconnected (ls_connected=false)")
		add(h.ActiveSSESubscribers >= th.MaxSSESubscribers, "health", "warn", "sse_saturation", fmt.Sprintf("active SSE subscribers=%d >= threshold=%d", h.ActiveSSESubscribers, th.MaxSSESubscribers))
		if h.StoreStats != nil && h.StoreStats.SQLiteCacheCapBytes > 0 {
			add(h.StoreStats.CombinedCacheBytes > h.StoreStats.SQLiteCacheCapBytes, "health", "warn", "cache_cap_exceeded", fmt.Sprintf("combined_cache_bytes=%d exceeds cap=%d", h.StoreStats.CombinedCacheBytes, h.StoreStats.SQLiteCacheCapBytes))
		}
	}
	if tm := in.Telemetry; tm != nil {
		add(tm.TamperedRationales > 0, "telemetry", "critical", "tampered_rationales", fmt.Sprintf("detected %d tampered sealed accord rationale(s)", tm.TamperedRationales))
		add(tm.MissingObligationsCount > 0, "telemetry", "warn", "missing_obligations", fmt.Sprintf("swarm has %d missing evidence obligation(s)", tm.MissingObligationsCount))
		add(tm.PendingReclaimCount > 0, "telemetry", "warn", "pending_reclaims", fmt.Sprintf("swarm has %d pending task reclaim(s)", tm.PendingReclaimCount))
		if tm.BudgetPct != nil {
			pct := *tm.BudgetPct
			add(pct >= th.BudgetCritPct, "telemetry", "critical", "budget_critical", fmt.Sprintf("swarm budget utilization %.1f%% >= %.1f%%", pct, th.BudgetCritPct))
			add(pct >= th.BudgetWarnPct && pct < th.BudgetCritPct, "telemetry", "warn", "budget_warn", fmt.Sprintf("swarm budget utilization %.1f%% >= %.1f%%", pct, th.BudgetWarnPct))
		}
		totalAtt := 0
		for _, c := range tm.AttentionKindCounts {
			totalAtt += c
		}
		add(totalAtt > 0, "telemetry", "warn", "pending_attention_events", fmt.Sprintf("swarm has %d pending attention event(s)", totalAtt))
	}
	if wf := in.WaitFor; wf != nil {
		cycles, stalls := max(wf.CycleCount, len(wf.Cycles)), max(wf.StallCount, len(wf.Stalls))
		add(cycles > 0, "waitfor", "critical", "waitfor_deadlock_cycle", fmt.Sprintf("waitfor graph reports %d deadlock cycle(s)", cycles))
		add(stalls > 0, "waitfor", "warn", "waitfor_stalls", fmt.Sprintf("waitfor graph reports %d stalled/orphaned node(s)", stalls))
		add(wf.Healthy != nil && !*wf.Healthy && cycles == 0 && stalls == 0, "waitfor", "warn", "waitfor_unhealthy", "waitfor graph reports healthy=false")
	}
	if sig := in.Signals; sig != nil {
		e.mu.Lock()
		st := e.ensureScopeStateLocked(scopeKey)
		prevRev, prevRestarts := st.lastRevision, st.lastRestartCount
		st.lastRestartCount = max(st.lastRestartCount, sig.RestartCount)
		obsRev := strings.TrimSpace(sig.ObservedRevision)
		if obsRev != "" {
			st.lastRevision = obsRev
		}
		e.mu.Unlock()
		add(sig.RestartCount >= th.MaxRestarts, "restarts", "critical", "restart_storm", fmt.Sprintf("process/peer restart_count=%d >= threshold=%d (prev=%d)", sig.RestartCount, th.MaxRestarts, prevRestarts))
		add(sig.RestartCount < th.MaxRestarts && prevRestarts > 0 && sig.RestartCount > prevRestarts, "restarts", "warn", "restart_increment", fmt.Sprintf("process/peer restarted (%d -> %d)", prevRestarts, sig.RestartCount))
		add(sig.SlowHTTPCount >= th.MaxSlowHTTPCount, "slow_http", "warn", "slow_http_spike", fmt.Sprintf("slow_http_count=%d >= threshold=%d (p95=%dms max=%dms)", sig.SlowHTTPCount, th.MaxSlowHTTPCount, sig.SlowHTTPP95Ms, sig.SlowHTTPMaxMs))
		add(sig.SlowHTTPP95Ms >= th.SlowHTTPMsThreshold, "slow_http", "critical", "slow_http_p95", fmt.Sprintf("slow_http_p95_ms=%d >= threshold=%dms", sig.SlowHTTPP95Ms, th.SlowHTTPMsThreshold))
		add(sig.SlowHTTPP95Ms < th.SlowHTTPMsThreshold && sig.SlowHTTPMaxMs >= th.SlowHTTPMsThreshold*2, "slow_http", "warn", "slow_http_tail", fmt.Sprintf("slow_http_max_ms=%d >= 2x threshold (%dms)", sig.SlowHTTPMaxMs, th.SlowHTTPMsThreshold*2))
		expRev := strings.TrimSpace(sig.ExpectedRevision)
		add(expRev != "" && obsRev != "" && expRev != obsRev, "revisions", "critical", "revision_mismatch", fmt.Sprintf("observed revision %q != expected %q", obsRev, expRev))
		add((expRev == "" || expRev == obsRev) && prevRev != "" && obsRev != "" && prevRev != obsRev, "revisions", "warn", "revision_drift", fmt.Sprintf("observed revision changed %q -> %q", prevRev, obsRev))
	}

	slices.SortFunc(hazards, func(a, b SentinelHazard) int {
		return cmp.Or(cmp.Compare(a.Severity, b.Severity), cmp.Compare(a.Category, b.Category), cmp.Compare(a.Code, b.Code))
	})
	critCount := 0
	for _, h := range hazards {
		if h.Severity == "critical" {
			critCount++
		}
	}
	return EventSentinelReport{ScopeKey: scopeKey, ObservedAtUTC: now.Format(time.RFC3339), Healthy: len(hazards) == 0, HazardCount: len(hazards), CriticalCount: critCount, WarnCount: len(hazards) - critCount, Hazards: hazards}
}

func fetchIfNil[T any](ctx context.Context, client SidecarClient, path string, dst **T, sources *[]string) {
	if *dst != nil {
		return
	}
	var v T
	if client.GetJSON(ctx, path, &v) == nil {
		*dst, *sources = &v, append(*sources, path)
	}
}

func normalizeSentinelThresholds(t SentinelThresholds) SentinelThresholds {
	t.MaxRestarts = posOr(t.MaxRestarts, defaultSentinelRestartThreshold)
	t.MaxSlowHTTPCount = posOr(t.MaxSlowHTTPCount, defaultSentinelSlowHTTPCountThresh)
	t.SlowHTTPMsThreshold = posOr(t.SlowHTTPMsThreshold, defaultSentinelSlowHTTPMsThresh)
	t.MaxSSESubscribers = posOr(t.MaxSSESubscribers, defaultSentinelSSEMaxSubscribers)
	t.BudgetWarnPct = posOr(t.BudgetWarnPct, defaultSentinelBudgetWarnPct)
	t.BudgetCritPct = posOr(t.BudgetCritPct, defaultSentinelBudgetCritPct)
	if t.BudgetCritPct <= t.BudgetWarnPct {
		t.BudgetCritPct = t.BudgetWarnPct + 10.0
	}
	t.EmitCooldownSeconds = posOr(t.EmitCooldownSeconds, defaultSentinelCooldownSeconds)
	return t
}
