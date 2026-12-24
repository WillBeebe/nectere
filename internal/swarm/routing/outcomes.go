package routing

import (
	"fmt"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/routing/internal/routew5"
)

// DecisionOutcome is the pure correlated outcome label for a start-router or
// mid-task taper decision. Pointer-containing fields precede the scalar tail.
type DecisionOutcome struct {
	DecisionID    string
	BaselineLabel string
	ActualLabel   string
	Notes         string

	Success bool
}

// StartOutcomeInput supplies detached task-finalization facts for correlating a
// task_start_router decision. Pointer-containing fields precede the scalar tail.
type StartOutcomeInput struct {
	DecisionID      string
	StartProfile    string
	BaselineProfile string
	Outcome         string

	Generation        uint64
	EscalationCount   int
	MidSwitchCount    int
	StartSwitched     bool
	Accepted          bool
	Gen1Accepted      bool
	IsNonWorkTerminal bool
}

// MidTaperOutcomeInput supplies detached task-finalization facts for correlating
// a mid-task model_taper decision. Pointer-containing fields precede the scalar tail.
type MidTaperOutcomeInput struct {
	DecisionID     string
	Action         string
	BaselineAction string
	FromModel      string
	ToModel        string
	Outcome        string

	Generation              uint64
	EscalationCount         int
	Actuated                bool
	SubsequentActuatedTaper bool
	Accepted                bool
	Gen1Accepted            bool
	IsNonWorkTerminal       bool
}

// TokenUsage is a pure value snapshot of cumulative token and call counters.
type TokenUsage struct {
	InputTokens      int64
	CacheReadTokens  int64
	CacheWriteTokens int64
	OutputTokens     int64
	ThinkingTokens   int64
	ModelCalls       int
}

// UsageDelta captures the monotonic delta and cost estimate for one accounting step.
type UsageDelta struct {
	Delta                TokenUsage
	NextLastAccounted    TokenUsage
	CostUSD              float64
	BillableOutputTokens int64
	PricingRank          int
	HeavyCalls           int
	LightCalls           int
	AggregateOnlyRemote  bool
	HasDelta             bool
}

func toW5Usage(u TokenUsage) routew5.W5TokenUsage {
	return routew5.W5TokenUsage{
		InputTokens:      u.InputTokens,
		CacheReadTokens:  u.CacheReadTokens,
		CacheWriteTokens: u.CacheWriteTokens,
		OutputTokens:     u.OutputTokens,
		ThinkingTokens:   u.ThinkingTokens,
		ModelCalls:       int64(u.ModelCalls),
	}
}

func fromW5Usage(u routew5.W5TokenUsage) TokenUsage {
	return TokenUsage{
		InputTokens:      u.InputTokens,
		CacheReadTokens:  u.CacheReadTokens,
		CacheWriteTokens: u.CacheWriteTokens,
		OutputTokens:     u.OutputTokens,
		ThinkingTokens:   u.ThinkingTokens,
		ModelCalls:       int(u.ModelCalls),
	}
}

func fromW5Delta(d routew5.W5UsageDelta) UsageDelta {
	return UsageDelta{
		Delta:                fromW5Usage(d.Delta),
		NextLastAccounted:    fromW5Usage(d.NextLastAccounted),
		CostUSD:              d.CostUsd,
		BillableOutputTokens: d.BillableOutputTokens,
		PricingRank:          int(d.PricingRank),
		HeavyCalls:           int(d.HeavyCalls),
		LightCalls:           int(d.LightCalls),
		AggregateOnlyRemote:  d.AggregateOnlyRemote,
		HasDelta:             d.HasDelta,
	}
}

// CorrelateStartOutcome calculates the actual label and success bit via routew5.
func CorrelateStartOutcome(in StartOutcomeInput) DecisionOutcome {
	notes := fmt.Sprintf("outcome=%s gen=%d switches=%d start_switched=%t", in.Outcome, in.Generation, in.MidSwitchCount, in.StartSwitched)
	res, err := routew5.TryW5CorrelateStartOutcome(routew5.W5StartOutcomeInput{
		StartProfile:      clampStr(in.StartProfile, 64),
		BaselineProfile:   clampStr(in.BaselineProfile, 64),
		EscalationCount:   int64(in.EscalationCount),
		MidSwitchCount:    int64(in.MidSwitchCount),
		StartSwitched:     in.StartSwitched,
		Accepted:          in.Accepted,
		Gen1Accepted:      in.Gen1Accepted,
		IsNonWorkTerminal: in.IsNonWorkTerminal,
	})
	if err != nil {
		return DecisionOutcome{DecisionID: in.DecisionID, Notes: notes}
	}
	return DecisionOutcome{
		DecisionID:    in.DecisionID,
		BaselineLabel: res.BaselineLabel,
		ActualLabel:   res.ActualLabel,
		Success:       res.Success,
		Notes:         notes,
	}
}

// CorrelateMidTaperOutcome calculates the actual label and success bit via routew5.
func CorrelateMidTaperOutcome(in MidTaperOutcomeInput) DecisionOutcome {
	notes := fmt.Sprintf("outcome=%s gen=%d %s->%s actuated=%t", in.Outcome, in.Generation, in.FromModel, in.ToModel, in.Actuated)
	if in.SubsequentActuatedTaper {
		notes += " subsequent_taper=true"
	}
	res, err := routew5.TryW5CorrelateMidTaperOutcome(routew5.W5MidTaperOutcomeInput{
		Action:                  clampStr(in.Action, 64),
		BaselineAction:          clampStr(in.BaselineAction, 64),
		EscalationCount:         int64(in.EscalationCount),
		Actuated:                in.Actuated,
		SubsequentActuatedTaper: in.SubsequentActuatedTaper,
		Accepted:                in.Accepted,
		Gen1Accepted:            in.Gen1Accepted,
		IsNonWorkTerminal:       in.IsNonWorkTerminal,
	})
	if err != nil {
		return DecisionOutcome{DecisionID: in.DecisionID, Notes: notes}
	}
	return DecisionOutcome{
		DecisionID:    in.DecisionID,
		BaselineLabel: res.BaselineLabel,
		ActualLabel:   res.ActualLabel,
		Success:       res.Success,
		Notes:         notes,
	}
}

// OutcomeToTrialStatus maps a task resolution outcome to its canonical trial status via routew5.
func OutcomeToTrialStatus(outcome string) string {
	if mapped, err := routew5.TryW5OutcomeToTrialStatus(lowerClamp(outcome, 64)); err == nil && mapped != "" {
		return mapped
	}
	return outcome
}

// IsNonWorkTerminalOutcome reports whether an outcome terminated a task without
// work-quality evaluation (e.g., skip, supersede, cancel) via routew5.
func IsNonWorkTerminalOutcome(outcome string) bool {
	if len(outcome) > 64 || !utf8.ValidString(outcome) {
		return true
	}
	res, err := routew5.TryW5IsNonWorkTerminalOutcome(outcome)
	if err != nil {
		return true
	}
	return res
}

// ClampMonotonicTokenUsage returns the element-wise maximum of cur and prev via routew5.
func ClampMonotonicTokenUsage(cur, prev TokenUsage) TokenUsage {
	if res, err := routew5.TryW5ClampMonotonicTokenUsage(toW5Usage(cur), toW5Usage(prev)); err == nil {
		return fromW5Usage(res)
	}
	return prev
}

// EstimateSegmentCostUSD uses approximate per-rank prices via routew5.
func EstimateSegmentCostUSD(rank int, dIn, dCache, dCacheWrite, dOut, dThink int64, dCalls int) float64 {
	if cost, err := routew5.TryW5EstimateSegmentCostForRank(int64(rank), dIn, dCache, dCacheWrite, dOut, dThink, int64(dCalls), false); err == nil {
		return cost
	}
	return 0
}

// ComputeUsageDelta computes the monotonic token delta, heavy/light call split, and cost via routew5.
func ComputeUsageDelta(prev, cur TokenUsage, rank int, isRemote bool) UsageDelta {
	if res, err := routew5.TryW5ComputeUsageDeltaForRank(toW5Usage(prev), toW5Usage(cur), int64(rank), isRemote, false); err == nil {
		return fromW5Delta(res)
	}
	return UsageDelta{NextLastAccounted: prev}
}

// ComputeModelUsageDelta computes checkpoint-aware delta and cost via routew5.
func ComputeModelUsageDelta(prev, cur TokenUsage, pricing CheckpointPricingInput, isRemote, thinkIncludedInOutput bool) UsageDelta {
	rank := CheckpointPricingRank(pricing)
	if res, err := routew5.TryW5ComputeUsageDeltaForRank(toW5Usage(prev), toW5Usage(cur), int64(rank), isRemote, thinkIncludedInOutput); err == nil {
		return fromW5Delta(res)
	}
	return UsageDelta{NextLastAccounted: prev}
}
