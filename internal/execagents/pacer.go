package execagents

import (
	"context"
	"fmt"
	"math"
	"net/url"
	"sort"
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
	defaultPacerSoftQuotaFloor   = 15.0 // matches swarm.DefaultSoftQuotaFloorPct
	defaultPacerHardQuotaFloor   = 5.0
	defaultPacerVerifierReserve  = 40.0 // protects verifier quota reserve
	defaultPacerSlowLatencyMs    = 5000
	defaultPacerErrorRateTrigger = 0.15
	defaultPacerCooldownSeconds  = 30
)

// QuotaBucketSample represents one quota bucket's remaining capacity and congestion state.
type QuotaBucketSample struct {
	BucketID     string  `json:"bucket_id"`
	Family       string  `json:"family,omitempty"`
	Unit         string  `json:"unit,omitempty"` // WTU | standard
	RemainingPct float64 `json:"remaining_pct"`
	Congested    bool    `json:"congested,omitempty"`
	QueueDepth   int     `json:"queue_depth,omitempty"`
	VerifierOnly bool    `json:"verifier_only,omitempty"`
}

// PacerPolicy configures AIMD bounds and quota protection thresholds.
type PacerPolicy struct {
	MinConcurrency        int     `json:"min_concurrency,omitempty"`
	MaxConcurrency        int     `json:"max_concurrency,omitempty"`
	InitialConcurrency    int     `json:"initial_concurrency,omitempty"`
	AdditiveStep          int     `json:"additive_step,omitempty"`
	DecreaseFactor        float64 `json:"decrease_factor,omitempty"`
	SoftQuotaFloorPct     float64 `json:"soft_quota_floor_pct,omitempty"`
	HardQuotaFloorPct     float64 `json:"hard_quota_floor_pct,omitempty"`
	VerifierReservePct    float64 `json:"verifier_reserve_pct,omitempty"`
	SlowLatencyThreshold  int64   `json:"slow_latency_threshold_ms,omitempty"`
	ErrorRateTrigger      float64 `json:"error_rate_trigger,omitempty"`
	CooldownSeconds       int     `json:"cooldown_seconds,omitempty"`
	CleanWindowsToExpand  int     `json:"clean_windows_to_expand,omitempty"`
}

// PacerInput captures one telemetry/queue observation for deterministic AIMD pacing.
type PacerInput struct {
	SwarmID           string              `json:"swarm_id,omitempty"`
	ScopeKey          string              `json:"scope_key,omitempty"`
	NowUTC            string              `json:"now_utc,omitempty"` // optional RFC3339 override for deterministic replay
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
	Action                   string   `json:"action"` // increase | decrease | hold | pause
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
	limit             int
	initialized       bool
	cleanStreak       int
	consecutiveDrops  int
	cooldownUntilUnix int64
}

// PacerEngine implements Core-20 Agent "throughput-pacer-daemon":
// a zero-LLM-token deterministic AIMD concurrency & quota pacer.
type PacerEngine struct {
	mu     sync.Mutex
	states map[string]*pacerScopeState
	now    func() time.Time
}

// NewPacerEngine creates a stateful deterministic AIMD pacer engine.
func NewPacerEngine() *PacerEngine {
	return &PacerEngine{
		states: make(map[string]*pacerScopeState),
		now:    func() time.Time { return time.Now().UTC() },
	}
}

func (e *PacerEngine) Name() string { return "throughput-pacer-daemon" }

func (e *PacerEngine) Capabilities() []string {
	return []string{"aimd_concurrency", "quota_floor_guard", "verifier_reserve_guard", "backoff_schedule"}
}

func (e *PacerEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	var in PacerInput
	if err := decodePayloadOrPrompt(req, &in); err != nil {
		return TurnResponse{Action: "error", Summary: "invalid pacer payload"}, fmt.Errorf("pacer: parse payload: %w", err)
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID)
	scopeKey := firstNonEmpty(in.ScopeKey, swarmID, "default")

	if in.FetchFromSidecar && client != nil && swarmID != "" {
		e.enrichFromSidecar(ctx, client, swarmID, &in)
	}

	now := e.now().UTC()
	if ts := strings.TrimSpace(in.NowUTC); ts != "" {
		parsed, err := time.Parse(time.RFC3339, ts)
		if err != nil {
			return TurnResponse{Action: "error", Summary: "invalid now_utc"}, fmt.Errorf("pacer: invalid now_utc: %w", err)
		}
		now = parsed.UTC()
	}

	dec := e.evaluate(scopeKey, in, now)
	mcpCalls := 0
	if in.EmitAdvisory && client != nil && swarmID != "" && (dec.Action == "decrease" || dec.Action == "pause") {
		kind := "finding"
		if dec.PauseNonCritical || dec.Action == "pause" {
			kind = "hazard"
		}
		_, err := client.CallMCP(ctx, "nex_blackboard_put", map[string]any{
			"swarm_id":       swarmID,
			"kind":           kind,
			"domain":         "pacer",
			"title":          fmt.Sprintf("AIMD pacer %s -> concurrency %d", dec.Action, dec.RecommendedConcurrency),
			"body":           strings.Join(dec.Reasons, "; "),
			"notify_channel": "pacer",
		})
		if err == nil {
			mcpCalls++
			dec.AdvisoryPosted = true
		}
	}

	summary := fmt.Sprintf("pacer %s: concurrency %d -> %d (dispatch_batch=%d, backoff=%dms)",
		dec.Action, dec.PreviousConcurrency, dec.RecommendedConcurrency, dec.RecommendedDispatchBatch, dec.BackoffMs)
	return TurnResponse{
		Action:   dec.Action,
		Summary:  summary,
		Data:     dec,
		MCPCalls: mcpCalls,
	}, nil
}

func (e *PacerEngine) evaluate(scopeKey string, in PacerInput, now time.Time) PacerDecision {
	pol := normalizePacerPolicy(in.Policy)

	e.mu.Lock()
	defer e.mu.Unlock()

	st := e.states[scopeKey]
	if st == nil {
		st = &pacerScopeState{}
		e.states[scopeKey] = st
	}
	if !st.initialized {
		initLimit := pol.InitialConcurrency
		if initLimit < pol.MinConcurrency {
			initLimit = pol.MinConcurrency
		}
		if initLimit > pol.MaxConcurrency {
			initLimit = pol.MaxConcurrency
		}
		st.limit = initLimit
		st.initialized = true
	}

	prev := st.limit
	var reasons []string
	var throttledBuckets []string
	hardBrake := false
	softDecrease := false
	protectReserve := false

	// Inspect congestion signals.
	if in.RateLimit429Count > 0 {
		softDecrease = true
		reasons = append(reasons, fmt.Sprintf("429_rate_limits=%d", in.RateLimit429Count))
	}
	if in.TimeoutCount > 0 {
		softDecrease = true
		reasons = append(reasons, fmt.Sprintf("timeouts=%d", in.TimeoutCount))
	}
	if in.ErrorRate >= pol.ErrorRateTrigger {
		softDecrease = true
		reasons = append(reasons, fmt.Sprintf("error_rate=%.2f>=%.2f", in.ErrorRate, pol.ErrorRateTrigger))
	}
	if in.P95LatencyMs > pol.SlowLatencyThreshold {
		softDecrease = true
		reasons = append(reasons, fmt.Sprintf("p95_latency_ms=%d>%d", in.P95LatencyMs, pol.SlowLatencyThreshold))
	}

	// Inspect quota buckets deterministically (sorted by bucket ID).
	buckets := make([]QuotaBucketSample, len(in.QuotaBuckets))
	copy(buckets, in.QuotaBuckets)
	sort.Slice(buckets, func(i, j int) bool { return buckets[i].BucketID < buckets[j].BucketID })

	for _, b := range buckets {
		id := firstNonEmpty(b.BucketID, b.Family, "bucket")
		if b.RemainingPct <= pol.HardQuotaFloorPct {
			hardBrake = true
			throttledBuckets = append(throttledBuckets, id)
			reasons = append(reasons, fmt.Sprintf("bucket %s remaining=%.1f%%<=hard_floor=%.1f%%", id, b.RemainingPct, pol.HardQuotaFloorPct))
			continue
		}
		if b.RemainingPct <= pol.SoftQuotaFloorPct || b.Congested {
			softDecrease = true
			throttledBuckets = append(throttledBuckets, id)
			reasons = append(reasons, fmt.Sprintf("bucket %s soft_throttle remaining=%.1f%% congested=%v", id, b.RemainingPct, b.Congested))
		}
		if b.RemainingPct <= pol.VerifierReservePct && !b.VerifierOnly {
			protectReserve = true
			reasons = append(reasons, fmt.Sprintf("bucket %s within verifier_reserve=%.1f%%", id, pol.VerifierReservePct))
		}
	}

	var action string
	var backoffMs int64

	switch {
	case hardBrake:
		action = "pause"
		st.limit = pol.MinConcurrency
		st.cleanStreak = 0
		st.consecutiveDrops++
		st.cooldownUntilUnix = now.Add(time.Duration(pol.CooldownSeconds) * time.Second).Unix()
		backoffMs = computeBackoffMs(st.consecutiveDrops, pol.CooldownSeconds)

	case softDecrease:
		action = "decrease"
		next := int(math.Floor(float64(st.limit) * pol.DecreaseFactor))
		if next >= st.limit && st.limit > pol.MinConcurrency {
			next = st.limit - 1
		}
		if next < pol.MinConcurrency {
			next = pol.MinConcurrency
		}
		st.limit = next
		st.cleanStreak = 0
		st.consecutiveDrops++
		st.cooldownUntilUnix = now.Add(time.Duration(pol.CooldownSeconds) * time.Second).Unix()
		backoffMs = computeBackoffMs(st.consecutiveDrops, pol.CooldownSeconds)

	default:
		st.cleanStreak++
		inCooldown := st.cooldownUntilUnix > 0 && now.Unix() < st.cooldownUntilUnix
		backlog := in.ReadyTasks + in.QueuedSpawns
		hasPressure := backlog > 0 && (in.ActiveWorkers+backlog > st.limit || in.QueuedSpawns > 0 || in.ReadyTasks > in.ActiveWorkers)
		switch {
		case inCooldown:
			action = "hold"
			reasons = append(reasons, fmt.Sprintf("cooldown_active_remaining_s=%d", st.cooldownUntilUnix-now.Unix()))
		case protectReserve:
			action = "hold"
			reasons = append(reasons, "holding expansion to protect verifier quota reserve")
		case st.cleanStreak < pol.CleanWindowsToExpand:
			action = "hold"
			reasons = append(reasons, fmt.Sprintf("clean_streak=%d<%d", st.cleanStreak, pol.CleanWindowsToExpand))
		case !hasPressure:
			action = "hold"
			st.consecutiveDrops = 0
			reasons = append(reasons, "no backlog pressure")
		case st.limit >= pol.MaxConcurrency:
			action = "hold"
			st.consecutiveDrops = 0
			reasons = append(reasons, fmt.Sprintf("at_max_concurrency=%d", pol.MaxConcurrency))
		default:
			action = "increase"
			st.consecutiveDrops = 0
			next := st.limit + pol.AdditiveStep
			if next > pol.MaxConcurrency {
				next = pol.MaxConcurrency
			}
			st.limit = next
			reasons = append(reasons, fmt.Sprintf("clean_window additive_increase +%d (backlog=%d)", pol.AdditiveStep, backlog))
		}
	}

	// Compute safe dispatch batch size for this tick.
	dispatchBatch := 0
	if !hardBrake {
		headroom := st.limit - in.ActiveWorkers
		if headroom < 0 {
			headroom = 0
		}
		backlog := in.ReadyTasks + in.QueuedSpawns
		if backlog > 0 {
			dispatchBatch = headroom
			if dispatchBatch > backlog {
				dispatchBatch = backlog
			}
		}
	}

	return PacerDecision{
		ScopeKey:                 scopeKey,
		Action:                   action,
		PreviousConcurrency:      prev,
		RecommendedConcurrency:   st.limit,
		RecommendedDispatchBatch: dispatchBatch,
		BackoffMs:                backoffMs,
		PauseNonCritical:         hardBrake,
		ProtectVerifierReserve:   protectReserve || hardBrake,
		ThrottledBuckets:         throttledBuckets,
		CleanWindowStreak:        st.cleanStreak,
		Reasons:                  reasons,
	}
}

func (e *PacerEngine) enrichFromSidecar(ctx context.Context, client SidecarClient, swarmID string, in *PacerInput) {
	// Matches GET /api/swarms/{id} response shape from internal/server/server.go:
	// {"swarm": <SwarmSnapshot>, "ready_tasks": [...]}.
	var resp struct {
		Swarm struct {
			Tasks map[string]struct {
				Status string `json:"status"`
			} `json:"tasks"`
			Members map[string]struct {
				State string `json:"state"`
			} `json:"members"`
		} `json:"swarm"`
		ReadyTasks []string `json:"ready_tasks"`
	}
	if err := client.GetJSON(ctx, "/api/swarms/"+url.PathEscape(swarmID), &resp); err == nil {
		if in.ReadyTasks == 0 {
			if len(resp.ReadyTasks) > 0 {
				in.ReadyTasks = len(resp.ReadyTasks)
			} else {
				for _, t := range resp.Swarm.Tasks {
					if strings.EqualFold(t.Status, "unclaimed") {
						in.ReadyTasks++
					}
				}
			}
		}
		if in.ActiveWorkers == 0 && in.WaitingWorkers == 0 {
			for _, m := range resp.Swarm.Members {
				switch m.State {
				case "working":
					in.ActiveWorkers++
				case "waiting":
					in.WaitingWorkers++
				}
			}
		}
	}
}

func normalizePacerPolicy(p PacerPolicy) PacerPolicy {
	if p.MinConcurrency <= 0 {
		p.MinConcurrency = defaultPacerMinConcurrency
	}
	if p.MaxConcurrency <= 0 {
		p.MaxConcurrency = defaultPacerMaxConcurrency
	}
	if p.MaxConcurrency < p.MinConcurrency {
		p.MaxConcurrency = p.MinConcurrency
	}
	if p.InitialConcurrency <= 0 {
		p.InitialConcurrency = defaultPacerInitialLimit
	}
	if p.AdditiveStep <= 0 {
		p.AdditiveStep = defaultPacerAdditiveStep
	}
	if p.DecreaseFactor <= 0 || p.DecreaseFactor >= 1 {
		p.DecreaseFactor = defaultPacerDecreaseFactor
	}
	if p.SoftQuotaFloorPct <= 0 {
		p.SoftQuotaFloorPct = defaultPacerSoftQuotaFloor
	}
	if p.HardQuotaFloorPct <= 0 {
		p.HardQuotaFloorPct = defaultPacerHardQuotaFloor
	}
	if p.HardQuotaFloorPct >= p.SoftQuotaFloorPct {
		p.HardQuotaFloorPct = p.SoftQuotaFloorPct / 2
	}
	if p.VerifierReservePct <= 0 {
		p.VerifierReservePct = defaultPacerVerifierReserve
	}
	if p.SlowLatencyThreshold <= 0 {
		p.SlowLatencyThreshold = defaultPacerSlowLatencyMs
	}
	if p.ErrorRateTrigger <= 0 || p.ErrorRateTrigger > 1 {
		p.ErrorRateTrigger = defaultPacerErrorRateTrigger
	}
	if p.CooldownSeconds <= 0 {
		p.CooldownSeconds = defaultPacerCooldownSeconds
	}
	if p.CleanWindowsToExpand <= 0 {
		p.CleanWindowsToExpand = 1
	}
	return p
}

func computeBackoffMs(consecutiveDrops, cooldownSec int) int64 {
	if consecutiveDrops <= 0 {
		return 0
	}
	shift := consecutiveDrops - 1
	if shift > 5 {
		shift = 5
	}
	ms := int64(1000) << shift
	maxMs := int64(cooldownSec) * 1000
	if maxMs > 0 && ms > maxMs {
		ms = maxMs
	}
	return ms
}
