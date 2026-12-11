package execagents

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

const (
	defaultPacerMinConcurrency   = 1
	defaultPacerMaxConcurrency   = 64
	defaultPacerInitialLimit     = 4
	defaultPacerAdditiveStep     = 1
	defaultPacerDecreaseFactor   = 0.5
	defaultPacerSoftQuotaFloor   = 15.0
	defaultPacerHardQuotaFloor   = 5.0
	defaultPacerVerifierReserve  = 40.0
	defaultPacerSlowLatencyMs    = 5000
	defaultPacerErrorRateTrigger = 0.15
	defaultPacerCooldownSeconds  = 30
)

// QuotaBucketSample represents one quota bucket's remaining capacity and congestion state.
type QuotaBucketSample struct {
	BucketID     string  `json:"bucket_id"`
	Family       string  `json:"family,omitempty"`
	Unit         string  `json:"unit,omitempty"`
	RemainingPct float64 `json:"remaining_pct"`
	Congested    bool    `json:"congested,omitempty"`
	QueueDepth   int     `json:"queue_depth,omitempty"`
	VerifierOnly bool    `json:"verifier_only,omitempty"`
}

// PacerPolicy configures AIMD bounds and quota protection thresholds.
type PacerPolicy struct {
	MinConcurrency       int     `json:"min_concurrency,omitempty"`
	MaxConcurrency       int     `json:"max_concurrency,omitempty"`
	InitialConcurrency   int     `json:"initial_concurrency,omitempty"`
	AdditiveStep         int     `json:"additive_step,omitempty"`
	DecreaseFactor       float64 `json:"decrease_factor,omitempty"`
	SoftQuotaFloorPct    float64 `json:"soft_quota_floor_pct,omitempty"`
	HardQuotaFloorPct    float64 `json:"hard_quota_floor_pct,omitempty"`
	VerifierReservePct   float64 `json:"verifier_reserve_pct,omitempty"`
	SlowLatencyThreshold int64   `json:"slow_latency_threshold_ms,omitempty"`
	ErrorRateTrigger     float64 `json:"error_rate_trigger,omitempty"`
	CooldownSeconds      int     `json:"cooldown_seconds,omitempty"`
	CleanWindowsToExpand int     `json:"clean_windows_to_expand,omitempty"`
}

// PacerInput captures one telemetry/queue observation for deterministic AIMD pacing.
type PacerInput struct {
	SwarmID           string              `json:"swarm_id,omitempty"`
	ScopeKey          string              `json:"scope_key,omitempty"`
	NowUTC            string              `json:"now_utc,omitempty"`
	ReadyTasks        int                 `json:"ready_tasks"`
	ActiveWorkers     int                 `json:"active_workers"`
	WaitingWorkers    int                 `json:"waiting_workers"`
	QueuedSpawns      int                 `json:"queued_spawns"`
	RateLimit429Count int                 `json:"rate_limit_429_count"`
	TimeoutCount      int                 `json:"timeout_count"`
	ErrorRate         float64             `json:"error_rate"`
	P95LatencyMs      int64               `json:"p95_latency_ms"`
	QuotaBuckets      []QuotaBucketSample `json:"quota_buckets,omitempty"`
	Policy            PacerPolicy         `json:"policy,omitempty"`
	FetchFromSidecar  bool                `json:"fetch_from_sidecar,omitempty"`
	EmitAdvisory      bool                `json:"emit_advisory,omitempty"`
}

// PacerDecision is the deterministic AIMD pacing output.
type PacerDecision struct {
	ScopeKey                 string   `json:"scope_key"`
	Action                   string   `json:"action"`
	PreviousConcurrency      int      `json:"previous_concurrency"`
	RecommendedConcurrency   int      `json:"recommended_concurrency"`
	RecommendedDispatchBatch int      `json:"recommended_dispatch_batch"`
	BackoffMs                int64    `json:"backoff_ms"`
	PauseNonCritical         bool     `json:"pause_non_critical"`
	ProtectVerifierReserve   bool     `json:"protect_verifier_reserve"`
	ThrottledBuckets         []string `json:"throttled_buckets,omitempty"`
	CleanWindowStreak        int      `json:"clean_window_streak"`
	Reasons                  []string `json:"reasons"`
	AdvisoryPosted           bool     `json:"advisory_posted,omitempty"`
}

type pacerScopeState struct {
	limit, cleanStreak, consecutiveDrops int
	initialized                          bool
	cooldownUntilUnix                    int64
}

// PacerEngine implements Core-20 Agent "throughput-pacer-daemon".
type PacerEngine struct {
	mu     sync.Mutex
	states map[string]*pacerScopeState
	now    func() time.Time
}

// NewPacerEngine creates a stateful deterministic AIMD pacer engine.
func NewPacerEngine() *PacerEngine {
	return &PacerEngine{states: make(map[string]*pacerScopeState), now: func() time.Time { return time.Now().UTC() }}
}

func (e *PacerEngine) Name() string { return "throughput-pacer-daemon" }
func (e *PacerEngine) Capabilities() []string {
	return []string{"aimd_concurrency", "quota_floor_guard", "verifier_reserve_guard", "backoff_schedule"}
}

func (e *PacerEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	in, now, errResp, err := parseTurnAndNow(req, "pacer", e.now, func(p *PacerInput) string { return p.NowUTC })
	if err != nil {
		return errResp, err
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID)
	scopeKey := firstNonEmpty(in.ScopeKey, swarmID, "default")
	if in.FetchFromSidecar && client != nil && swarmID != "" {
		e.enrichFromSidecar(ctx, client, swarmID, &in)
	}
	dec, mcpCalls := e.evaluate(scopeKey, in, now), 0
	if in.EmitAdvisory && swarmID != "" && (dec.Action == "decrease" || dec.Action == "pause") {
		kind := "finding"
		if dec.PauseNonCritical || dec.Action == "pause" {
			kind = "hazard"
		}
		dec.AdvisoryPosted = tryPostAdvisory(ctx, client, swarmID, kind, "pacer",
			fmt.Sprintf("AIMD pacer %s -> concurrency %d", dec.Action, dec.RecommendedConcurrency), strings.Join(dec.Reasons, "; "), "pacer", &mcpCalls)
	}
	return TurnResponse{
		Action: dec.Action, Data: dec, MCPCalls: mcpCalls,
		Summary: fmt.Sprintf("pacer %s: concurrency %d -> %d (dispatch_batch=%d, backoff=%dms)", dec.Action, dec.PreviousConcurrency, dec.RecommendedConcurrency, dec.RecommendedDispatchBatch, dec.BackoffMs),
	}, nil
}

func (e *PacerEngine) evaluate(scopeKey string, in PacerInput, now time.Time) PacerDecision {
	pol := normalizePacerPolicy(in.Policy)
	e.mu.Lock()
	defer e.mu.Unlock()
	st := e.states[scopeKey]
	if st == nil {
		st = &pacerScopeState{limit: min(max(pol.InitialConcurrency, pol.MinConcurrency), pol.MaxConcurrency), initialized: true}
		e.states[scopeKey] = st
	}
	prev := st.limit
	var reasons, throttledBuckets []string
	var hardBrake, softDecrease, protectReserve bool

	addSignal := func(cond bool, msg string) {
		if cond {
			softDecrease, reasons = true, append(reasons, msg)
		}
	}
	addSignal(in.RateLimit429Count > 0, fmt.Sprintf("429_rate_limits=%d", in.RateLimit429Count))
	addSignal(in.TimeoutCount > 0, fmt.Sprintf("timeouts=%d", in.TimeoutCount))
	addSignal(in.ErrorRate >= pol.ErrorRateTrigger, fmt.Sprintf("error_rate=%.2f>=%.2f", in.ErrorRate, pol.ErrorRateTrigger))
	addSignal(in.P95LatencyMs > pol.SlowLatencyThreshold, fmt.Sprintf("p95_latency_ms=%d>%d", in.P95LatencyMs, pol.SlowLatencyThreshold))

	buckets := slices.Clone(in.QuotaBuckets)
	slices.SortFunc(buckets, func(a, b QuotaBucketSample) int { return cmp.Compare(a.BucketID, b.BucketID) })
	for _, b := range buckets {
		id := firstNonEmpty(b.BucketID, b.Family, "bucket")
		if b.RemainingPct <= pol.HardQuotaFloorPct {
			hardBrake, throttledBuckets, reasons = true, append(throttledBuckets, id), append(reasons, fmt.Sprintf("bucket %s remaining=%.1f%%<=hard_floor=%.1f%%", id, b.RemainingPct, pol.HardQuotaFloorPct))
			continue
		}
		if b.RemainingPct <= pol.SoftQuotaFloorPct || b.Congested {
			softDecrease, throttledBuckets, reasons = true, append(throttledBuckets, id), append(reasons, fmt.Sprintf("bucket %s soft_throttle remaining=%.1f%% congested=%v", id, b.RemainingPct, b.Congested))
		}
		if b.RemainingPct <= pol.VerifierReservePct && !b.VerifierOnly {
			protectReserve, reasons = true, append(reasons, fmt.Sprintf("bucket %s within verifier_reserve=%.1f%%", id, pol.VerifierReservePct))
		}
	}

	action, backoffMs := "hold", int64(0)
	switch {
	case hardBrake:
		action, st.limit = "pause", pol.MinConcurrency
	case softDecrease:
		action = "decrease"
		next := int(math.Floor(float64(st.limit) * pol.DecreaseFactor))
		if next >= st.limit && st.limit > pol.MinConcurrency {
			next = st.limit - 1
		}
		st.limit = max(next, pol.MinConcurrency)
	default:
		st.cleanStreak++
		backlog := in.ReadyTasks + in.QueuedSpawns
		hasPressure := backlog > 0 && (in.ActiveWorkers+backlog > st.limit || in.QueuedSpawns > 0 || in.ReadyTasks > in.ActiveWorkers)
		switch {
		case st.cooldownUntilUnix > 0 && now.Unix() < st.cooldownUntilUnix:
			reasons = append(reasons, fmt.Sprintf("cooldown_active_remaining_s=%d", st.cooldownUntilUnix-now.Unix()))
		case protectReserve:
			reasons = append(reasons, "holding expansion to protect verifier quota reserve")
		case st.cleanStreak < pol.CleanWindowsToExpand:
			reasons = append(reasons, fmt.Sprintf("clean_streak=%d<%d", st.cleanStreak, pol.CleanWindowsToExpand))
		case !hasPressure:
			st.consecutiveDrops, reasons = 0, append(reasons, "no backlog pressure")
		case st.limit >= pol.MaxConcurrency:
			st.consecutiveDrops, reasons = 0, append(reasons, fmt.Sprintf("at_max_concurrency=%d", pol.MaxConcurrency))
		default:
			action, st.consecutiveDrops = "increase", 0
			st.limit = min(st.limit+pol.AdditiveStep, pol.MaxConcurrency)
			reasons = append(reasons, fmt.Sprintf("clean_window additive_increase +%d (backlog=%d)", pol.AdditiveStep, backlog))
		}
	}
	if hardBrake || softDecrease {
		st.cleanStreak = 0
		st.consecutiveDrops++
		st.cooldownUntilUnix = now.Add(time.Duration(pol.CooldownSeconds) * time.Second).Unix()
		backoffMs = int64(1000) << min(st.consecutiveDrops-1, 5)
		if maxMs := int64(pol.CooldownSeconds) * 1000; maxMs > 0 {
			backoffMs = min(backoffMs, maxMs)
		}
	}

	dispatchBatch := 0
	if !hardBrake {
		if backlog := in.ReadyTasks + in.QueuedSpawns; backlog > 0 {
			dispatchBatch = min(max(st.limit-in.ActiveWorkers, 0), backlog)
		}
	}
	return PacerDecision{
		ScopeKey: scopeKey, Action: action, PreviousConcurrency: prev, RecommendedConcurrency: st.limit,
		RecommendedDispatchBatch: dispatchBatch, BackoffMs: backoffMs, PauseNonCritical: hardBrake,
		ProtectVerifierReserve: protectReserve || hardBrake, ThrottledBuckets: throttledBuckets,
		CleanWindowStreak: st.cleanStreak, Reasons: reasons,
	}
}

func (e *PacerEngine) enrichFromSidecar(ctx context.Context, client SidecarClient, swarmID string, in *PacerInput) {
	resp, err := fetchSwarmState(ctx, client, swarmID)
	if err != nil {
		return
	}
	if in.ReadyTasks == 0 {
		in.ReadyTasks = len(resp.ReadyTasks)
		if in.ReadyTasks == 0 {
			for _, t := range resp.Swarm.Tasks {
				if strings.EqualFold(t.Status, "unclaimed") {
					in.ReadyTasks++
				}
			}
		}
	}
	if in.ActiveWorkers == 0 && in.WaitingWorkers == 0 {
		for _, m := range resp.Swarm.Members {
			if m.State == "working" {
				in.ActiveWorkers++
			} else if m.State == "waiting" {
				in.WaitingWorkers++
			}
		}
	}
}

func normalizePacerPolicy(p PacerPolicy) PacerPolicy {
	p.MinConcurrency = posOr(p.MinConcurrency, defaultPacerMinConcurrency)
	p.MaxConcurrency = max(posOr(p.MaxConcurrency, defaultPacerMaxConcurrency), p.MinConcurrency)
	p.InitialConcurrency = posOr(p.InitialConcurrency, defaultPacerInitialLimit)
	p.AdditiveStep = posOr(p.AdditiveStep, defaultPacerAdditiveStep)
	if p.DecreaseFactor <= 0 || p.DecreaseFactor >= 1 {
		p.DecreaseFactor = defaultPacerDecreaseFactor
	}
	p.SoftQuotaFloorPct = posOr(p.SoftQuotaFloorPct, defaultPacerSoftQuotaFloor)
	p.HardQuotaFloorPct = posOr(p.HardQuotaFloorPct, defaultPacerHardQuotaFloor)
	if p.HardQuotaFloorPct >= p.SoftQuotaFloorPct {
		p.HardQuotaFloorPct = p.SoftQuotaFloorPct / 2
	}
	p.VerifierReservePct = posOr(p.VerifierReservePct, defaultPacerVerifierReserve)
	p.SlowLatencyThreshold = posOr(p.SlowLatencyThreshold, defaultPacerSlowLatencyMs)
	if p.ErrorRateTrigger <= 0 || p.ErrorRateTrigger > 1 {
		p.ErrorRateTrigger = defaultPacerErrorRateTrigger
	}
	p.CooldownSeconds = posOr(p.CooldownSeconds, defaultPacerCooldownSeconds)
	p.CleanWindowsToExpand = posOr(p.CleanWindowsToExpand, 1)
	return p
}
