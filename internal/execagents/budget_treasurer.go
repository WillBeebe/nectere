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
	defaultBudgetWarnPct     = 80.0
	defaultBudgetCriticalPct = 95.0
	defaultBudgetHardPct     = 100.0
)

// TreeBudgetSnapshot mirrors swarm.TreeBudget for zero-import deterministic accounting.
type TreeBudgetSnapshot struct {
	MaxTokens         uint64 `json:"max_tokens,omitempty"`
	UsedTokens        uint64 `json:"used_tokens,omitempty"`
	MaxWeightedUnits  uint64 `json:"max_weighted_units,omitempty"`
	UsedWeightedUnits uint64 `json:"used_weighted_units,omitempty"`
	BaselineTokens    uint64 `json:"baseline_tokens,omitempty"`
	OptionalCapTokens uint64 `json:"optional_cap_tokens,omitempty"`
	OptionalCapUnits  uint64 `json:"optional_cap_units,omitempty"`
	Warned80          bool   `json:"warned_80,omitempty"`
	IdleTTLSeconds    int    `json:"idle_ttl_seconds,omitempty"`
	DeadlineAtUTC     string `json:"deadline_at_utc,omitempty"`
	LastActivityAtUTC string `json:"last_activity_at_utc,omitempty"`
}

// ChildBudgetSnapshot captures one child swarm's budget slice and status.
type ChildBudgetSnapshot struct {
	ChildSwarmID      string             `json:"child_swarm_id"`
	Status            string             `json:"status,omitempty"`
	Budget            TreeBudgetSnapshot `json:"budget"`
	UsedTokens        uint64             `json:"used_tokens,omitempty"`
	UsedWeightedUnits uint64             `json:"used_weighted_units,omitempty"`
}

// MemberUsageSample captures per-member token and model/cost-tier consumption for WTU breakdown.
type MemberUsageSample struct {
	MemberName string `json:"member_name"`
	Role       string `json:"role,omitempty"`
	Model      string `json:"model,omitempty"`
	CostTier   string `json:"cost_tier,omitempty"`
	Tokens     uint64 `json:"tokens"`
}

// BudgetTreasurerInput is the deterministic turn payload for tree-budget-treasurer.
type BudgetTreasurerInput struct {
	SwarmID              string                `json:"swarm_id,omitempty"`
	NowUTC               string                `json:"now_utc,omitempty"`
	Budget               TreeBudgetSnapshot    `json:"budget"`
	Children             []ChildBudgetSnapshot `json:"children,omitempty"`
	MemberUsages         []MemberUsageSample   `json:"member_usages,omitempty"`
	WarnThresholdPct     float64               `json:"warn_threshold_pct,omitempty"`
	CriticalThresholdPct float64               `json:"critical_threshold_pct,omitempty"`
	HardLimitPct         float64               `json:"hard_limit_pct,omitempty"`
	FetchFromSidecar     bool                  `json:"fetch_from_sidecar,omitempty"`
	EmitAdvisory         bool                  `json:"emit_advisory,omitempty"`
}

// BudgetAction recommends a concrete deterministic budget-enforcement step.
type BudgetAction struct {
	Kind     string `json:"kind"` // warn_coordinator | downgrade_cost_tier | throttle_spawns | prune_child | halt_non_critical | reap_idle
	Target   string `json:"target,omitempty"`
	Severity string `json:"severity"` // info | warn | critical
	Reason   string `json:"reason"`
}

// ChildBudgetReport summarizes one child swarm's cap health.
type ChildBudgetReport struct {
	ChildSwarmID    string  `json:"child_swarm_id"`
	DeltaTokens     uint64  `json:"delta_tokens"`
	CapPct          float64 `json:"cap_pct"`
	Exceeded        bool    `json:"exceeded"`
	IdleExpired     bool    `json:"idle_expired,omitempty"`
	DeadlineExpired bool    `json:"deadline_expired,omitempty"`
}

// BudgetTreasurerReport is the structured output of one tree-budget-treasurer turn.
type BudgetTreasurerReport struct {
	SwarmID                 string              `json:"swarm_id"`
	Status                  string              `json:"status"` // ok | warn_80 | critical_95 | exceeded | deadline_exceeded | idle_expired
	TokenUtilizationPct     float64             `json:"token_utilization_pct"`
	WTUUtilizationPct       float64             `json:"wtu_utilization_pct"`
	EffectiveUtilizationPct float64             `json:"effective_utilization_pct"`
	EffectiveUsedTokens     uint64              `json:"effective_used_tokens"`
	EffectiveUsedWTU        uint64              `json:"effective_used_wtu"`
	TokensPerMinute         float64             `json:"tokens_per_minute,omitempty"`
	WTUPerMinute            float64             `json:"wtu_per_minute,omitempty"`
	EstimatedTTESeconds     int64               `json:"estimated_tte_seconds,omitempty"`
	NewlyCrossedWarn        bool                `json:"newly_crossed_warn,omitempty"`
	DeadlineExceeded        bool                `json:"deadline_exceeded,omitempty"`
	IdleExpired             bool                `json:"idle_expired,omitempty"`
	ChildReports            []ChildBudgetReport `json:"child_reports,omitempty"`
	RecommendedActions      []BudgetAction      `json:"recommended_actions,omitempty"`
	AdvisoryPosted          bool                `json:"advisory_posted,omitempty"`
}

type budgetObservation struct {
	at         time.Time
	usedTokens uint64
	usedWTU    uint64
	warned80   bool
}

// BudgetTreasurerEngine implements Core-20 Agent "tree-budget-treasurer":
// deterministic TreeBudget & WTU utilization, burn-rate, child-cap, and TTL monitor.
type BudgetTreasurerEngine struct {
	mu      sync.Mutex
	history map[string]budgetObservation
	now     func() time.Time
}

// NewBudgetTreasurerEngine creates a deterministic tree-budget-treasurer engine.
func NewBudgetTreasurerEngine() *BudgetTreasurerEngine {
	return &BudgetTreasurerEngine{
		history: make(map[string]budgetObservation),
		now:     func() time.Time { return time.Now().UTC() },
	}
}

func (e *BudgetTreasurerEngine) Name() string { return "tree-budget-treasurer" }

func (e *BudgetTreasurerEngine) Capabilities() []string {
	return []string{"tree_budget_monitor", "wtu_accounting", "burn_rate_tte", "child_cap_enforcement", "ttl_check"}
}

// CostTierWeight matches swarm.CostTierWeight (internal/swarm/cost.go:175-188):
// trivial/tier1=1, standard/tier2=2, complex/tier3=4, critical/tier4=8, default=1.
func CostTierWeight(tier string) uint64 {
	switch strings.ToLower(strings.TrimSpace(tier)) {
	case "trivial", "cheap", "low", "lite", "mechanical", "t0", "tier1",
		"explore", "exploratory", "scout", "summary", "summarize", "extract",
		"triage", "fast", "simple", "boilerplate", "lint":
		return 1
	case "standard", "medium", "normal", "med", "t1", "tier2":
		return 2
	case "complex", "high", "hard", "t2", "tier3":
		return 4
	case "critical", "big", "pro", "max", "top", "frontier", "t3", "tier4":
		return 8
	default:
		return 1
	}
}

// ModelWTUWeight matches swarm.ModelWTUWeight (internal/swarm/cost.go:464-475):
// opus-5.5 = 1.0, sonnet-5.2 = 2.0, sonnet-5.1 = 2.5, default = 1.0.
func ModelWTUWeight(model string) float64 {
	lo := strings.ToLower(strings.TrimSpace(model))
	switch {
	case strings.Contains(lo, "opus"):
		return 1.0
	case strings.Contains(lo, "sonnet-5.1") ||
		strings.Contains(lo, "sonnet 5.1"):
		return 2.5
	case strings.Contains(lo, "sonnet"):
		return 2.0
	default:
		return 1.0
	}
}

func (e *BudgetTreasurerEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	var in BudgetTreasurerInput
	if err := decodePayloadOrPrompt(req, &in); err != nil {
		return TurnResponse{Action: "error", Summary: "invalid budget-treasurer payload"}, fmt.Errorf("budget-treasurer: parse payload: %w", err)
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID, "default")

	if in.FetchFromSidecar && client != nil && swarmID != "default" {
		e.enrichFromSidecar(ctx, client, swarmID, &in)
	}

	now := e.now().UTC()
	if ts := strings.TrimSpace(in.NowUTC); ts != "" {
		parsed, err := time.Parse(time.RFC3339, ts)
		if err != nil {
			return TurnResponse{Action: "error", Summary: "invalid now_utc"}, fmt.Errorf("budget-treasurer: invalid now_utc: %w", err)
		}
		now = parsed.UTC()
	}

	rep := e.evaluate(swarmID, in, now)
	mcpCalls := 0

	if in.EmitAdvisory && client != nil && swarmID != "default" && len(rep.RecommendedActions) > 0 &&
		(rep.Status != "ok" && (rep.Status != "warn_80" || rep.NewlyCrossedWarn)) {
		kind := "finding"
		if rep.Status == "exceeded" || rep.Status == "deadline_exceeded" || rep.Status == "critical_95" {
			kind = "hazard"
		}
		var reasons []string
		for _, a := range rep.RecommendedActions {
			reasons = append(reasons, fmt.Sprintf("[%s] %s: %s", a.Severity, a.Kind, a.Reason))
		}
		_, err := client.CallMCP(ctx, "nex_blackboard_put", map[string]any{
			"swarm_id":       swarmID,
			"kind":           kind,
			"domain":         "budget",
			"title":          fmt.Sprintf("TreeBudget %s (%.1f%%)", rep.Status, rep.EffectiveUtilizationPct),
			"body":           strings.Join(reasons, "\n"),
			"notify_channel": "budget",
		})
		if err == nil {
			mcpCalls++
			rep.AdvisoryPosted = true
		}
	}

	summary := fmt.Sprintf("budget-treasurer %s on %s: util=%.1f%% (tokens=%d/%d, wtu=%d/%d, actions=%d)",
		rep.Status, swarmID, rep.EffectiveUtilizationPct,
		rep.EffectiveUsedTokens, in.Budget.MaxTokens,
		rep.EffectiveUsedWTU, in.Budget.MaxWeightedUnits,
		len(rep.RecommendedActions))
	return TurnResponse{
		Action:   rep.Status,
		Summary:  summary,
		Data:     rep,
		MCPCalls: mcpCalls,
	}, nil
}

func (e *BudgetTreasurerEngine) evaluate(swarmID string, in BudgetTreasurerInput, now time.Time) BudgetTreasurerReport {
	warnPct := in.WarnThresholdPct
	if warnPct <= 0 {
		warnPct = defaultBudgetWarnPct
	}
	critPct := in.CriticalThresholdPct
	if critPct <= 0 {
		critPct = defaultBudgetCriticalPct
	}
	hardPct := in.HardLimitPct
	if hardPct <= 0 {
		hardPct = defaultBudgetHardPct
	}

	usedTokens := in.Budget.UsedTokens
	usedWTU := in.Budget.UsedWeightedUnits

	// Derive/verify monotonic floors from MemberUsages when supplied.
	if len(in.MemberUsages) > 0 {
		var sumTok uint64
		var sumWTU float64
		for _, m := range in.MemberUsages {
			sumTok += m.Tokens
			wt := ModelWTUWeight(m.Model)
			tierMult := float64(CostTierWeight(m.CostTier))
			sumWTU += float64(m.Tokens) * wt * tierMult
		}
		if sumTok > usedTokens {
			usedTokens = sumTok
		}
		if derivedWTU := uint64(math.Round(sumWTU)); derivedWTU > usedWTU {
			usedWTU = derivedWTU
		}
	}

	tokPct := pctOf(usedTokens, in.Budget.MaxTokens)
	wtuPct := pctOf(usedWTU, in.Budget.MaxWeightedUnits)
	effPct := math.Max(tokPct, wtuPct)

	rep := BudgetTreasurerReport{
		SwarmID:                 swarmID,
		Status:                  "ok",
		TokenUtilizationPct:     round1(tokPct),
		WTUUtilizationPct:       round1(wtuPct),
		EffectiveUtilizationPct: round1(effPct),
		EffectiveUsedTokens:     usedTokens,
		EffectiveUsedWTU:        usedWTU,
	}

	// Compute burn rate & TTE against previous observation.
	e.mu.Lock()
	prev, hasPrev := e.history[swarmID]
	alreadyWarned := in.Budget.Warned80 || (hasPrev && prev.warned80)
	if hasPrev && now.After(prev.at) {
		elapsedMin := now.Sub(prev.at).Minutes()
		if elapsedMin > 0 {
			if usedTokens > prev.usedTokens {
				rep.TokensPerMinute = round1(float64(usedTokens-prev.usedTokens) / elapsedMin)
			}
			if usedWTU > prev.usedWTU {
				rep.WTUPerMinute = round1(float64(usedWTU-prev.usedWTU) / elapsedMin)
			}
		}
	}
	// Estimate shortest time-to-exhaustion across token and WTU ceilings.
	var bestTTE int64 = -1
	if in.Budget.MaxTokens > usedTokens && rep.TokensPerMinute > 0 {
		rem := float64(in.Budget.MaxTokens - usedTokens)
		tte := int64(math.Round((rem / rep.TokensPerMinute) * 60.0))
		bestTTE = tte
	}
	if in.Budget.MaxWeightedUnits > usedWTU && rep.WTUPerMinute > 0 {
		rem := float64(in.Budget.MaxWeightedUnits - usedWTU)
		tte := int64(math.Round((rem / rep.WTUPerMinute) * 60.0))
		if bestTTE < 0 || tte < bestTTE {
			bestTTE = tte
		}
	}
	if bestTTE >= 0 {
		rep.EstimatedTTESeconds = bestTTE
	}

	// Check wall-clock deadline and idle TTL.
	if dl := strings.TrimSpace(in.Budget.DeadlineAtUTC); dl != "" {
		if deadline, err := time.Parse(time.RFC3339, dl); err == nil && !now.Before(deadline) {
			rep.DeadlineExceeded = true
		}
	}
	if in.Budget.IdleTTLSeconds > 0 && strings.TrimSpace(in.Budget.LastActivityAtUTC) != "" {
		if lastAct, err := time.Parse(time.RFC3339, strings.TrimSpace(in.Budget.LastActivityAtUTC)); err == nil {
			if now.Sub(lastAct) >= time.Duration(in.Budget.IdleTTLSeconds)*time.Second {
				rep.IdleExpired = true
			}
		}
	}

	// Determine status & deterministic enforcement recommendations.
	switch {
	case rep.DeadlineExceeded:
		rep.Status = "deadline_exceeded"
		rep.RecommendedActions = append(rep.RecommendedActions, BudgetAction{
			Kind:     "halt_non_critical",
			Target:   swarmID,
			Severity: "critical",
			Reason:   fmt.Sprintf("hard deadline_at_utc %s exceeded", in.Budget.DeadlineAtUTC),
		})
	case effPct >= hardPct && (in.Budget.MaxTokens > 0 || in.Budget.MaxWeightedUnits > 0):
		rep.Status = "exceeded"
		rep.RecommendedActions = append(rep.RecommendedActions,
			BudgetAction{
				Kind:     "halt_non_critical",
				Target:   swarmID,
				Severity: "critical",
				Reason:   fmt.Sprintf("TreeBudget exceeded (%.1f%% >= %.1f%%)", effPct, hardPct),
			},
			BudgetAction{
				Kind:     "warn_coordinator",
				Target:   swarmID,
				Severity: "critical",
				Reason:   "budget ceiling reached; stop spawning new workers and settle in-flight tasks",
			},
		)
	case rep.IdleExpired:
		rep.Status = "idle_expired"
		rep.RecommendedActions = append(rep.RecommendedActions, BudgetAction{
			Kind:     "reap_idle",
			Target:   swarmID,
			Severity: "warn",
			Reason:   fmt.Sprintf("idle duration exceeded idle_ttl_seconds=%d", in.Budget.IdleTTLSeconds),
		})
	case effPct >= critPct && (in.Budget.MaxTokens > 0 || in.Budget.MaxWeightedUnits > 0):
		rep.Status = "critical_95"
		rep.RecommendedActions = append(rep.RecommendedActions,
			BudgetAction{
				Kind:     "throttle_spawns",
				Target:   swarmID,
				Severity: "critical",
				Reason:   fmt.Sprintf("TreeBudget critical (%.1f%% >= %.1f%%)", effPct, critPct),
			},
			BudgetAction{
				Kind:     "downgrade_cost_tier",
				Target:   swarmID,
				Severity: "warn",
				Reason:   "route remaining worker tasks to lowest-WTU cost tier",
			},
		)
	case effPct >= warnPct && (in.Budget.MaxTokens > 0 || in.Budget.MaxWeightedUnits > 0):
		rep.Status = "warn_80"
		if !alreadyWarned {
			rep.NewlyCrossedWarn = true
		}
		rep.RecommendedActions = append(rep.RecommendedActions,
			BudgetAction{
				Kind:     "warn_coordinator",
				Target:   swarmID,
				Severity: "warn",
				Reason:   fmt.Sprintf("TreeBudget crossed %.0f%% warning threshold (%.1f%%)", warnPct, effPct),
			},
			BudgetAction{
				Kind:     "downgrade_cost_tier",
				Target:   swarmID,
				Severity: "info",
				Reason:   "prefer standard/trivial WTU tiers for non-critical work",
			},
		)
	}

	// Update monotonic observation state.
	e.history[swarmID] = budgetObservation{
		at:         now,
		usedTokens: usedTokens,
		usedWTU:    usedWTU,
		warned80:   alreadyWarned || rep.NewlyCrossedWarn || effPct >= warnPct,
	}
	e.mu.Unlock()

	// Evaluate per-child optional caps & TTLs deterministically.
	children := make([]ChildBudgetSnapshot, len(in.Children))
	copy(children, in.Children)
	sort.Slice(children, func(i, j int) bool { return children[i].ChildSwarmID < children[j].ChildSwarmID })

	for _, ch := range children {
		if strings.TrimSpace(ch.ChildSwarmID) == "" {
			continue
		}
		if st := strings.ToLower(strings.TrimSpace(ch.Status)); st != "" && st != "active" {
			continue
		}
		chUsed := ch.UsedTokens
		if ch.Budget.UsedTokens > chUsed {
			chUsed = ch.Budget.UsedTokens
		}
		var delta uint64
		if chUsed > ch.Budget.BaselineTokens {
			delta = chUsed - ch.Budget.BaselineTokens
		}
		capPct := pctOf(delta, ch.Budget.OptionalCapTokens)
		if ch.Budget.OptionalCapUnits > 0 {
			u := ch.UsedWeightedUnits
			if ch.Budget.UsedWeightedUnits > u {
				u = ch.Budget.UsedWeightedUnits
			}
			if uPct := pctOf(u, ch.Budget.OptionalCapUnits); uPct > capPct {
				capPct = uPct
			}
		}
		cr := ChildBudgetReport{
			ChildSwarmID: ch.ChildSwarmID,
			DeltaTokens:  delta,
			CapPct:       round1(capPct),
			Exceeded:     (ch.Budget.OptionalCapTokens > 0 && delta >= ch.Budget.OptionalCapTokens) || (ch.Budget.OptionalCapUnits > 0 && maxU64(ch.UsedWeightedUnits, ch.Budget.UsedWeightedUnits) >= ch.Budget.OptionalCapUnits),
		}
		if dl := strings.TrimSpace(ch.Budget.DeadlineAtUTC); dl != "" {
			if deadline, err := time.Parse(time.RFC3339, dl); err == nil && !now.Before(deadline) {
				cr.DeadlineExpired = true
			}
		}
		if ch.Budget.IdleTTLSeconds > 0 && strings.TrimSpace(ch.Budget.LastActivityAtUTC) != "" {
			if lastAct, err := time.Parse(time.RFC3339, strings.TrimSpace(ch.Budget.LastActivityAtUTC)); err == nil {
				if now.Sub(lastAct) >= time.Duration(ch.Budget.IdleTTLSeconds)*time.Second {
					cr.IdleExpired = true
				}
			}
		}
		if cr.Exceeded || cr.DeadlineExpired || cr.IdleExpired {
			reason := fmt.Sprintf("child %s cap_pct=%.1f%% exceeded=%v deadline=%v idle=%v",
				ch.ChildSwarmID, cr.CapPct, cr.Exceeded, cr.DeadlineExpired, cr.IdleExpired)
			rep.RecommendedActions = append(rep.RecommendedActions, BudgetAction{
				Kind:     "prune_child",
				Target:   ch.ChildSwarmID,
				Severity: "critical",
				Reason:   reason,
			})
		}
		rep.ChildReports = append(rep.ChildReports, cr)
	}

	return rep
}

func (e *BudgetTreasurerEngine) enrichFromSidecar(ctx context.Context, client SidecarClient, swarmID string, in *BudgetTreasurerInput) {
	// Matches GET /api/swarms/{id} -> {"swarm": <SwarmSnapshot>, "ready_tasks": [...]}
	// and GET /api/swarms/{id}/usage -> swarm.UsageReport{"total": lsclient.TokenUsage{...}}.
	var swarmResp struct {
		Swarm struct {
			Budget *TreeBudgetSnapshot `json:"budget"`
		} `json:"swarm"`
	}
	escapedID := url.PathEscape(swarmID)
	if err := client.GetJSON(ctx, "/api/swarms/"+escapedID, &swarmResp); err == nil && swarmResp.Swarm.Budget != nil {
		if in.Budget.MaxTokens == 0 && in.Budget.MaxWeightedUnits == 0 {
			in.Budget = *swarmResp.Swarm.Budget
		} else {
			b := swarmResp.Swarm.Budget
			if b.UsedTokens > in.Budget.UsedTokens {
				in.Budget.UsedTokens = b.UsedTokens
			}
			if b.UsedWeightedUnits > in.Budget.UsedWeightedUnits {
				in.Budget.UsedWeightedUnits = b.UsedWeightedUnits
			}
		}
	}
	var usage struct {
		Total struct {
			InputTokens      int64 `json:"input_tokens"`
			CacheReadTokens  int64 `json:"cache_read_tokens"`
			CacheWriteTokens int64 `json:"cache_write_tokens"`
			OutputTokens     int64 `json:"output_tokens"`
			ThinkingTokens   int64 `json:"thinking_tokens"`
		} `json:"total"`
	}
	if err := client.GetJSON(ctx, "/api/swarms/"+escapedID+"/usage", &usage); err == nil {
		// Match swarm.UsageTracker.TotalTokensForConvs (internal/swarm/usage_tracker.go:229-256):
		// TreeBudget UsedTokens accounts for InputTokens + OutputTokens (excluding cache reads).
		var totalTokens uint64
		if usage.Total.InputTokens > 0 {
			totalTokens += uint64(usage.Total.InputTokens)
		}
		if usage.Total.OutputTokens > 0 {
			totalTokens += uint64(usage.Total.OutputTokens)
		}
		if totalTokens > in.Budget.UsedTokens {
			in.Budget.UsedTokens = totalTokens
		}
	}
}

func pctOf(used, max uint64) float64 {
	if max == 0 {
		return 0
	}
	return (float64(used) / float64(max)) * 100.0
}

func round1(v float64) float64 {
	return math.Round(v*10) / 10
}

func maxU64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
