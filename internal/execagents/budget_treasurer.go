package execagents

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/compute/creditview"
	"github.com/WillBeebe/nexum/v3/chargeledger"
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

// MemberUsageSample captures per-member token and model/cost-tier consumption.
type MemberUsageSample struct {
	MemberName string `json:"member_name"`
	Role       string `json:"role,omitempty"`
	Model      string `json:"model,omitempty"`
	CostTier   string `json:"cost_tier,omitempty"`
	Tokens     uint64 `json:"tokens"`
}

// ComputeCreditSnapshot captures the local compute credit envelope (from
// nexum/v3/chargeledger ScopeSnapshot) alongside per-peer reciprocity balances
// (from compute.ReciprocityLedger) for deterministic budget evaluation.
type ComputeCreditSnapshot struct {
	ScopeName           string                          `json:"scope_name,omitempty"`
	TotalCredits        uint64                          `json:"total_credits,omitempty"`
	Available           uint64                          `json:"available"`
	Reserved            uint64                          `json:"reserved,omitempty"`
	Spent               uint64                          `json:"spent,omitempty"`
	MinRequired         uint64                          `json:"min_required,omitempty"`
	ChargeLedger        *chargeledger.ScopeSnapshot     `json:"charge_ledger,omitempty"`
	ReciprocityBalances []creditview.ReciprocityBalance `json:"reciprocity_balances,omitempty"`
}

// ComputeCreditProvider optionally fetches a live ComputeCreditSnapshot from
// local chargeledger and ReciprocityLedger state when not supplied inline.
type ComputeCreditProvider func(ctx context.Context, swarmID string) (*ComputeCreditSnapshot, error)

// ComputeCreditSnapshotFromChargeLedger builds a ComputeCreditSnapshot from a
// verified chargeledger.ScopeSnapshot for scope (defaulting to snap.RootScope).
func ComputeCreditSnapshotFromChargeLedger(snap chargeledger.ScopeSnapshot, scope string) ComputeCreditSnapshot {
	target := strings.TrimSpace(scope)
	if target == "" {
		target = snap.RootScope
	}
	out := ComputeCreditSnapshot{
		ScopeName:    target,
		TotalCredits: snap.RootMax,
	}
	if acct, ok := snap.Scopes[target]; ok {
		out.Available = acct.Available
		out.Reserved = acct.Reserved
		out.Spent = acct.Spent
		if acctTotal, err := acct.Total(); err == nil && acctTotal > 0 {
			if target != snap.RootScope || out.TotalCredits == 0 {
				out.TotalCredits = acctTotal
			}
		}
	}
	return out
}

// PeerCreditsFromReciprocity projects bilateral ReciprocityBalance entries into
// a deterministic map of peer party ID -> locally available compute credits.
func PeerCreditsFromReciprocity(balances []creditview.ReciprocityBalance) map[string]int64 {
	if len(balances) == 0 {
		return nil
	}
	out := make(map[string]int64, len(balances))
	for _, b := range balances {
		peer := strings.TrimSpace(b.PeerParty)
		if peer == "" {
			continue
		}
		avail := clampUint64ToInt64(b.LocalAvailable)
		if prev, exists := out[peer]; !exists || avail < prev {
			out[peer] = avail
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// BudgetTreasurerInput is the deterministic turn payload for tree-budget-treasurer.
type BudgetTreasurerInput struct {
	SwarmID                 string                 `json:"swarm_id,omitempty"`
	NowUTC                  string                 `json:"now_utc,omitempty"`
	Budget                  TreeBudgetSnapshot     `json:"budget"`
	Children                []ChildBudgetSnapshot  `json:"children,omitempty"`
	MemberUsages            []MemberUsageSample    `json:"member_usages,omitempty"`
	WarnThresholdPct        float64                `json:"warn_threshold_pct,omitempty"`
	CriticalThresholdPct    float64                `json:"critical_threshold_pct,omitempty"`
	HardLimitPct            float64                `json:"hard_limit_pct,omitempty"`
	ComputeCreditsRemaining *int64                 `json:"compute_credits_remaining,omitempty"`
	ComputeCreditsTotal     uint64                 `json:"compute_credits_total,omitempty"`
	MinComputeCredit        uint64                 `json:"min_compute_credit,omitempty"`
	PeerCredits             map[string]int64       `json:"peer_credits,omitempty"`
	ComputeSnapshot         *ComputeCreditSnapshot `json:"compute_snapshot,omitempty"`
	FetchFromSidecar        bool                   `json:"fetch_from_sidecar,omitempty"`
	EmitAdvisory            bool                   `json:"emit_advisory,omitempty"`
}

// BudgetAction recommends a concrete deterministic budget-enforcement step.
type BudgetAction struct {
	Kind     string `json:"kind"`
	Target   string `json:"target,omitempty"`
	Severity string `json:"severity"`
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
	Status                  string              `json:"status"`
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
	ComputeCreditsRemaining *int64              `json:"compute_credits_remaining,omitempty"`
	ComputeUtilizationPct   float64             `json:"compute_utilization_pct,omitempty"`
	ComputeCreditsDepleted  bool                `json:"compute_credits_depleted,omitempty"`
	PeerCredits             map[string]int64    `json:"peer_credits,omitempty"`
	DepletedPeers           []string            `json:"depleted_peers,omitempty"`
	ChildReports            []ChildBudgetReport `json:"child_reports,omitempty"`
	RecommendedActions      []BudgetAction      `json:"recommended_actions,omitempty"`
	AdvisoryPosted          bool                `json:"advisory_posted,omitempty"`
}

type budgetObservation struct {
	at                  time.Time
	usedTokens, usedWTU uint64
	warned80            bool
}

// BudgetTreasurerEngine implements Core-20 Agent "tree-budget-treasurer".
type BudgetTreasurerEngine struct {
	mu             sync.Mutex
	history        map[string]budgetObservation
	now            func() time.Time
	creditProvider ComputeCreditProvider
}

// NewBudgetTreasurerEngine creates a deterministic tree-budget-treasurer engine.
func NewBudgetTreasurerEngine() *BudgetTreasurerEngine {
	return &BudgetTreasurerEngine{history: make(map[string]budgetObservation), now: func() time.Time { return time.Now().UTC() }}
}

// SetComputeCreditProvider installs (or clears when fn == nil) an optional live
// compute credit snapshot provider backed by chargeledger + ReciprocityLedger.
func (e *BudgetTreasurerEngine) SetComputeCreditProvider(fn ComputeCreditProvider) {
	if e == nil {
		return
	}
	e.mu.Lock()
	e.creditProvider = fn
	e.mu.Unlock()
}

func (e *BudgetTreasurerEngine) Name() string { return "tree-budget-treasurer" }
func (e *BudgetTreasurerEngine) Capabilities() []string {
	return []string{"tree_budget_monitor", "wtu_accounting", "burn_rate_tte", "child_cap_enforcement", "ttl_check", "compute_credit_accounting"}
}

// CostTierWeight matches swarm.CostTierWeight: trivial=1, standard=2, complex=4, critical=8.
func CostTierWeight(tier string) uint64 {
	switch strings.ToLower(strings.TrimSpace(tier)) {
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

var (
	modelWTUWeightMu       sync.RWMutex
	modelWTUWeightResolver func(model string) float64
)

// SetModelWTUWeightResolver installs an optional model WTU multiplier resolver
// (for example backed by an active ModelProfile) and returns a restore callback.
func SetModelWTUWeightResolver(fn func(model string) float64) func() {
	modelWTUWeightMu.Lock()
	prev := modelWTUWeightResolver
	modelWTUWeightResolver = fn
	modelWTUWeightMu.Unlock()
	return func() {
		modelWTUWeightMu.Lock()
		modelWTUWeightResolver = prev
		modelWTUWeightMu.Unlock()
	}
}

// ModelWTUWeight returns the per-token WTU burn multiplier for model (default 1.0,
// or delegated to an installed resolver when positive).
func ModelWTUWeight(model string) float64 {
	modelWTUWeightMu.RLock()
	fn := modelWTUWeightResolver
	modelWTUWeightMu.RUnlock()
	if fn != nil {
		if w := fn(model); w > 0 {
			return w
		}
	}
	return 1.0
}

func (e *BudgetTreasurerEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	in, now, errResp, err := parseTurnAndNow(req, "budget-treasurer", e.now, func(p *BudgetTreasurerInput) string { return p.NowUTC })
	if err != nil {
		return errResp, err
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID, "default")
	if in.FetchFromSidecar && client != nil && swarmID != "default" {
		e.enrichFromSidecar(ctx, client, swarmID, &in)
	}
	e.mu.Lock()
	creditProvider := e.creditProvider
	e.mu.Unlock()
	if creditProvider != nil && in.ComputeSnapshot == nil {
		if snap, pErr := creditProvider(ctx, swarmID); pErr == nil && snap != nil {
			in.ComputeSnapshot = snap
		}
	}
	rep := e.evaluate(swarmID, in, now)
	mcpCalls := 0
	if in.EmitAdvisory && swarmID != "default" && len(rep.RecommendedActions) > 0 && rep.Status != "ok" && (rep.Status != "warn_80" || rep.NewlyCrossedWarn || rep.ComputeCreditsDepleted) {
		kind := "finding"
		if rep.Status == "exceeded" || rep.Status == "deadline_exceeded" || rep.Status == "critical_95" || rep.ComputeCreditsDepleted {
			kind = "hazard"
		}
		reasons := mapSlice(rep.RecommendedActions, func(a BudgetAction) string { return fmt.Sprintf("[%s] %s: %s", a.Severity, a.Kind, a.Reason) })
		rep.AdvisoryPosted = tryPostAdvisory(ctx, client, swarmID, kind, "budget",
			fmt.Sprintf("TreeBudget %s (%.1f%%)", rep.Status, rep.EffectiveUtilizationPct), strings.Join(reasons, "\n"), "budget", &mcpCalls)
	}
	summary := fmt.Sprintf("budget-treasurer %s on %s: util=%.1f%% (tokens=%d/%d, wtu=%d/%d, actions=%d)",
		rep.Status, swarmID, rep.EffectiveUtilizationPct, rep.EffectiveUsedTokens, in.Budget.MaxTokens, rep.EffectiveUsedWTU, in.Budget.MaxWeightedUnits, len(rep.RecommendedActions))
	if rep.ComputeCreditsRemaining != nil {
		summary = fmt.Sprintf("budget-treasurer %s on %s: util=%.1f%% (tokens=%d/%d, wtu=%d/%d, compute_credits=%d, actions=%d)",
			rep.Status, swarmID, rep.EffectiveUtilizationPct, rep.EffectiveUsedTokens, in.Budget.MaxTokens, rep.EffectiveUsedWTU, in.Budget.MaxWeightedUnits, *rep.ComputeCreditsRemaining, len(rep.RecommendedActions))
	}
	return TurnResponse{
		Action: rep.Status, Data: rep, MCPCalls: mcpCalls,
		Summary: summary,
	}, nil
}

func (e *BudgetTreasurerEngine) evaluate(swarmID string, in BudgetTreasurerInput, now time.Time) BudgetTreasurerReport {
	warnPct, critPct, hardPct := posOr(in.WarnThresholdPct, defaultBudgetWarnPct), posOr(in.CriticalThresholdPct, defaultBudgetCriticalPct), posOr(in.HardLimitPct, defaultBudgetHardPct)
	usedTokens, usedWTU := in.Budget.UsedTokens, in.Budget.UsedWeightedUnits
	if len(in.MemberUsages) > 0 {
		var sumTok uint64
		var sumWTU float64
		for _, m := range in.MemberUsages {
			sumTok += m.Tokens
			sumWTU += float64(m.Tokens) * ModelWTUWeight(m.Model) * float64(CostTierWeight(m.CostTier))
		}
		usedTokens, usedWTU = max(usedTokens, sumTok), max(usedWTU, uint64(math.Round(sumWTU)))
	}
	tokPct, wtuPct := pctOf(usedTokens, in.Budget.MaxTokens), pctOf(usedWTU, in.Budget.MaxWeightedUnits)
	effPct := max(tokPct, wtuPct)
	rep := BudgetTreasurerReport{
		SwarmID: swarmID, Status: "ok", TokenUtilizationPct: round1(tokPct), WTUUtilizationPct: round1(wtuPct),
		EffectiveUtilizationPct: round1(effPct), EffectiveUsedTokens: usedTokens, EffectiveUsedWTU: usedWTU,
	}

	e.mu.Lock()
	prev, hasPrev := e.history[swarmID]
	alreadyWarned := in.Budget.Warned80 || (hasPrev && prev.warned80)
	if hasPrev && now.After(prev.at) {
		if mins := now.Sub(prev.at).Minutes(); mins > 0 {
			if usedTokens > prev.usedTokens {
				rep.TokensPerMinute = round1(float64(usedTokens-prev.usedTokens) / mins)
			}
			if usedWTU > prev.usedWTU {
				rep.WTUPerMinute = round1(float64(usedWTU-prev.usedWTU) / mins)
			}
		}
	}
	rep.EstimatedTTESeconds = computeMinTTESecs(in.Budget.MaxTokens, usedTokens, rep.TokensPerMinute, in.Budget.MaxWeightedUnits, usedWTU, rep.WTUPerMinute)
	rep.DeadlineExceeded, rep.IdleExpired = checkBudgetExpiry(in.Budget, now)

	hasCap := in.Budget.MaxTokens > 0 || in.Budget.MaxWeightedUnits > 0
	switch {
	case rep.DeadlineExceeded:
		rep.Status, rep.RecommendedActions = "deadline_exceeded", []BudgetAction{{"halt_non_critical", swarmID, "critical", "hard deadline_at_utc " + in.Budget.DeadlineAtUTC + " exceeded"}}
	case hasCap && effPct >= hardPct:
		rep.Status = "exceeded"
		rep.RecommendedActions = []BudgetAction{{"halt_non_critical", swarmID, "critical", fmt.Sprintf("TreeBudget exceeded (%.1f%% >= %.1f%%)", effPct, hardPct)}, {"warn_coordinator", swarmID, "critical", "budget ceiling reached; stop spawning new workers and settle in-flight tasks"}}
	case rep.IdleExpired:
		rep.Status, rep.RecommendedActions = "idle_expired", []BudgetAction{{"reap_idle", swarmID, "warn", fmt.Sprintf("idle duration exceeded idle_ttl_seconds=%d", in.Budget.IdleTTLSeconds)}}
	case hasCap && effPct >= critPct:
		rep.Status = "critical_95"
		rep.RecommendedActions = []BudgetAction{{"throttle_spawns", swarmID, "critical", fmt.Sprintf("TreeBudget critical (%.1f%% >= %.1f%%)", effPct, critPct)}, {"downgrade_cost_tier", swarmID, "warn", "route remaining worker tasks to lowest-WTU cost tier"}}
	case hasCap && effPct >= warnPct:
		rep.Status, rep.NewlyCrossedWarn = "warn_80", !alreadyWarned
		rep.RecommendedActions = []BudgetAction{{"warn_coordinator", swarmID, "warn", fmt.Sprintf("TreeBudget crossed %.0f%% warning threshold (%.1f%%)", warnPct, effPct)}, {"downgrade_cost_tier", swarmID, "info", "prefer standard/trivial WTU tiers for non-critical work"}}
	}
	e.history[swarmID] = budgetObservation{now, usedTokens, usedWTU, alreadyWarned || rep.NewlyCrossedWarn || effPct >= warnPct}
	e.mu.Unlock()

	children := slices.Clone(in.Children)
	slices.SortFunc(children, func(a, b ChildBudgetSnapshot) int { return cmp.Compare(a.ChildSwarmID, b.ChildSwarmID) })
	for _, ch := range children {
		st := strings.ToLower(strings.TrimSpace(ch.Status))
		if strings.TrimSpace(ch.ChildSwarmID) == "" || (st != "" && st != "active") {
			continue
		}
		chUsed, chWTU := max(ch.UsedTokens, ch.Budget.UsedTokens), max(ch.UsedWeightedUnits, ch.Budget.UsedWeightedUnits)
		var delta uint64
		if chUsed > ch.Budget.BaselineTokens {
			delta = chUsed - ch.Budget.BaselineTokens
		}
		dlExp, idleExp := checkBudgetExpiry(ch.Budget, now)
		cr := ChildBudgetReport{
			ChildSwarmID: ch.ChildSwarmID, DeltaTokens: delta,
			CapPct:          round1(max(pctOf(delta, ch.Budget.OptionalCapTokens), pctOf(chWTU, ch.Budget.OptionalCapUnits))),
			Exceeded:        (ch.Budget.OptionalCapTokens > 0 && delta >= ch.Budget.OptionalCapTokens) || (ch.Budget.OptionalCapUnits > 0 && chWTU >= ch.Budget.OptionalCapUnits),
			DeadlineExpired: dlExp, IdleExpired: idleExp,
		}
		if cr.Exceeded || cr.DeadlineExpired || cr.IdleExpired {
			rep.RecommendedActions = append(rep.RecommendedActions, BudgetAction{
				"prune_child", ch.ChildSwarmID, "critical",
				fmt.Sprintf("child %s cap_pct=%.1f%% exceeded=%v deadline=%v idle=%v", ch.ChildSwarmID, cr.CapPct, cr.Exceeded, cr.DeadlineExpired, cr.IdleExpired),
			})
		}
		rep.ChildReports = append(rep.ChildReports, cr)
	}

	evaluateComputeCredits(swarmID, in, warnPct, critPct, &rep)
	return rep
}

func evaluateComputeCredits(swarmID string, in BudgetTreasurerInput, warnPct, critPct float64, rep *BudgetTreasurerReport) {
	if in.ComputeCreditsRemaining == nil && len(in.PeerCredits) == 0 && in.ComputeSnapshot == nil {
		return
	}

	var (
		hasRemaining bool
		remaining    int64
		totalCredits = in.ComputeCreditsTotal
		minRequired  = in.MinComputeCredit
	)
	if in.ComputeCreditsRemaining != nil {
		hasRemaining = true
		remaining = *in.ComputeCreditsRemaining
	}

	peerCredits := make(map[string]int64, len(in.PeerCredits))
	for peer, credits := range in.PeerCredits {
		if trimmed := strings.TrimSpace(peer); trimmed != "" {
			peerCredits[trimmed] = credits
		}
	}

	if snap := in.ComputeSnapshot; snap != nil {
		if snap.MinRequired > minRequired {
			minRequired = snap.MinRequired
		}
		effSnap := *snap
		hasLocalSnap := snap.TotalCredits > 0 || snap.Available > 0 || snap.Reserved > 0 || snap.Spent > 0
		if snap.ChargeLedger != nil {
			fromLedger := ComputeCreditSnapshotFromChargeLedger(*snap.ChargeLedger, snap.ScopeName)
			if !hasLocalSnap || fromLedger.Available < effSnap.Available {
				effSnap.Available = fromLedger.Available
			}
			if fromLedger.TotalCredits > effSnap.TotalCredits {
				effSnap.TotalCredits = fromLedger.TotalCredits
			}
			if fromLedger.Reserved > effSnap.Reserved {
				effSnap.Reserved = fromLedger.Reserved
			}
			if fromLedger.Spent > effSnap.Spent {
				effSnap.Spent = fromLedger.Spent
			}
			hasLocalSnap = true
		}
		if hasLocalSnap {
			avail := clampUint64ToInt64(effSnap.Available)
			if !hasRemaining || avail < remaining {
				remaining = avail
				hasRemaining = true
			}
			totalCredits = max(totalCredits, effSnap.TotalCredits)
			if sum := saturatingAddUint64(saturatingAddUint64(effSnap.Available, effSnap.Reserved), effSnap.Spent); sum > totalCredits {
				totalCredits = sum
			}
		}
		for peer, avail := range PeerCreditsFromReciprocity(snap.ReciprocityBalances) {
			if prev, exists := peerCredits[peer]; !exists || avail < prev {
				peerCredits[peer] = avail
			}
		}
	}

	if hasRemaining {
		remCopy := remaining
		rep.ComputeCreditsRemaining = &remCopy
		if totalCredits > 0 {
			var util float64
			if remaining <= 0 {
				util = 100.0
			} else {
				remU := uint64(remaining)
				if remU < totalCredits {
					util = pctOf(totalCredits-remU, totalCredits)
				}
			}
			rep.ComputeUtilizationPct = round1(util)
		}
		depleted := remaining <= 0 || (minRequired > 0 && uint64(remaining) < minRequired)
		switch {
		case depleted:
			rep.ComputeCreditsDepleted = true
			rep.RecommendedActions = append(rep.RecommendedActions, BudgetAction{
				Kind:     "insufficient_compute_credit",
				Target:   swarmID,
				Severity: "critical",
				Reason:   fmt.Sprintf("local compute credits remaining %d below required %d", remaining, max(minRequired, 1)),
			})
			if rep.Status != "deadline_exceeded" {
				rep.Status = "exceeded"
			}
		case totalCredits > 0 && rep.ComputeUtilizationPct >= critPct:
			rep.RecommendedActions = append(rep.RecommendedActions, BudgetAction{
				Kind:     "throttle_remote_compute",
				Target:   swarmID,
				Severity: "critical",
				Reason:   fmt.Sprintf("compute credit utilization critical (%.1f%% >= %.1f%%, remaining=%d/%d)", rep.ComputeUtilizationPct, critPct, remaining, totalCredits),
			})
			if rep.Status == "ok" || rep.Status == "warn_80" {
				rep.Status = "critical_95"
			}
		case totalCredits > 0 && rep.ComputeUtilizationPct >= warnPct:
			rep.RecommendedActions = append(rep.RecommendedActions, BudgetAction{
				Kind:     "warn_compute_credit",
				Target:   swarmID,
				Severity: "warn",
				Reason:   fmt.Sprintf("compute credit utilization crossed %.0f%% warning threshold (%.1f%%, remaining=%d/%d)", warnPct, rep.ComputeUtilizationPct, remaining, totalCredits),
			})
			if rep.Status == "ok" {
				rep.Status = "warn_80"
			}
		}
	}

	if len(peerCredits) > 0 {
		rep.PeerCredits = maps.Clone(peerCredits)
		peers := make([]string, 0, len(peerCredits))
		for p := range peerCredits {
			peers = append(peers, p)
		}
		slices.Sort(peers)
		for _, peer := range peers {
			avail := peerCredits[peer]
			if avail <= 0 || (minRequired > 0 && uint64(avail) < minRequired) {
				rep.DepletedPeers = append(rep.DepletedPeers, peer)
				rep.RecommendedActions = append(rep.RecommendedActions, BudgetAction{
					Kind:     "insufficient_compute_credit",
					Target:   peer,
					Severity: "warn",
					Reason:   fmt.Sprintf("peer %s compute credit %d below required %d", peer, avail, max(minRequired, 1)),
				})
			}
		}
	}
}

func clampUint64ToInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

func saturatingAddUint64(a, b uint64) uint64 {
	if math.MaxUint64-a < b {
		return math.MaxUint64
	}
	return a + b
}

func (e *BudgetTreasurerEngine) enrichFromSidecar(ctx context.Context, client SidecarClient, swarmID string, in *BudgetTreasurerInput) {
	if resp, err := fetchSwarmState(ctx, client, swarmID); err == nil && resp.Swarm.Budget != nil {
		b := resp.Swarm.Budget
		if in.Budget.MaxTokens == 0 && in.Budget.MaxWeightedUnits == 0 {
			in.Budget = *b
		} else {
			in.Budget.UsedTokens, in.Budget.UsedWeightedUnits = max(in.Budget.UsedTokens, b.UsedTokens), max(in.Budget.UsedWeightedUnits, b.UsedWeightedUnits)
		}
	}
	var usage struct {
		Total struct {
			InputTokens  int64 `json:"input_tokens"`
			OutputTokens int64 `json:"output_tokens"`
		} `json:"total"`
	}
	if client.GetJSON(ctx, "/api/swarms/"+url.PathEscape(swarmID)+"/usage", &usage) == nil {
		in.Budget.UsedTokens = max(in.Budget.UsedTokens, uint64(max(usage.Total.InputTokens, 0))+uint64(max(usage.Total.OutputTokens, 0)))
	}
}

func checkBudgetExpiry(b TreeBudgetSnapshot, now time.Time) (deadlineExceeded, idleExpired bool) {
	if dl, ok := parseRFC3339UTC(b.DeadlineAtUTC); ok && !now.Before(dl) {
		deadlineExceeded = true
	}
	if lastAct, ok := parseRFC3339UTC(b.LastActivityAtUTC); b.IdleTTLSeconds > 0 && ok && now.Sub(lastAct) >= time.Duration(b.IdleTTLSeconds)*time.Second {
		idleExpired = true
	}
	return
}

func computeMinTTESecs(maxTok, usedTok uint64, tpm float64, maxWTU, usedWTU uint64, wpm float64) int64 {
	best := int64(-1)
	for _, s := range []struct {
		c, u uint64
		r    float64
	}{{maxTok, usedTok, tpm}, {maxWTU, usedWTU, wpm}} {
		if s.c > s.u && s.r > 0 {
			tte := int64(math.Round((float64(s.c-s.u) / s.r) * 60.0))
			if best < 0 || tte < best {
				best = tte
			}
		}
	}
	return max(best, 0)
}

func pctOf(used, maxVal uint64) float64 {
	if maxVal == 0 {
		return 0
	}
	return (float64(used) / float64(maxVal)) * 100.0
}

func round1(v float64) float64 { return math.Round(v*10) / 10 }
