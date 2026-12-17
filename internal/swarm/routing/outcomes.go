package routing

import (
	"fmt"
	"strings"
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
	Delta               TokenUsage
	NextLastAccounted   TokenUsage
	CostUSD             float64
	HeavyCalls          int
	LightCalls          int
	AggregateOnlyRemote bool
	HasDelta            bool
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// CorrelateStartOutcome calculates the actual label and success bit for a
// task_start_router decision. Unapplied predictions (shadow, control, or blocked
// start switch) never self-credit StartProfile on clean gen-1 acceptance.
func CorrelateStartOutcome(in StartOutcomeInput) DecisionOutcome {
	baseProfile := firstNonEmpty(in.BaselineProfile, ProfileReasoningHigh)
	actualProfile := baseProfile
	if in.StartSwitched {
		actualProfile = firstNonEmpty(in.StartProfile, baseProfile)
	}
	startSuccess := in.Accepted
	switch {
	case in.IsNonWorkTerminal:
		actualProfile = ""
		startSuccess = false
	case !in.Gen1Accepted || in.EscalationCount > 0:
		actualProfile = ProfileFrontierHeavy
		startSuccess = false
	case in.Accepted && in.MidSwitchCount > 0 && in.EscalationCount == 0:
		actualProfile = ProfileFastStandard
	}
	return DecisionOutcome{
		DecisionID:    in.DecisionID,
		BaselineLabel: baseProfile,
		ActualLabel:   actualProfile,
		Success:       startSuccess,
		Notes:         fmt.Sprintf("outcome=%s gen=%d switches=%d start_switched=%t", in.Outcome, in.Generation, in.MidSwitchCount, in.StartSwitched),
	}
}

// CorrelateMidTaperOutcome calculates the actual label and success bit for a
// mid-task model_taper decision. Unapplied predictions (shadow, control, or
// blocked/low-confidence decisions with Actuated=false) never self-credit on
// clean gen-1 acceptance (matching CorrelateStartOutcome), and keep decisions
// made before a later actuated step-down in the same generation leave
// ActualLabel empty when the task later fails or escalates because the
// pre-taper counterfactual is unobserved.
func CorrelateMidTaperOutcome(in MidTaperOutcomeInput) DecisionOutcome {
	baseAct := firstNonEmpty(in.BaselineAction, ActionKeep)
	actualAct := baseAct
	okAct := in.Accepted
	failedOrEscalated := !in.Accepted || !in.Gen1Accepted || in.EscalationCount > 0

	switch {
	case in.IsNonWorkTerminal:
		actualAct = ""
		okAct = false
	case in.Action == ActionKeep:
		if !failedOrEscalated {
			actualAct = ActionKeep
			okAct = true
		} else if in.SubsequentActuatedTaper {
			actualAct = ""
			okAct = false
		} else {
			actualAct = ActionEscalate
			okAct = false
		}
	case in.Action == ActionTaperThinking || in.Action == ActionTaperModel:
		if failedOrEscalated {
			actualAct = ActionEscalate
			okAct = false
		} else if in.Actuated {
			actualAct = in.Action
			okAct = true
		} else {
			actualAct = baseAct
			okAct = true
		}
	case in.Action == ActionEscalate:
		if in.Actuated {
			actualAct = ActionEscalate
			okAct = in.Accepted
		} else if failedOrEscalated {
			actualAct = ActionEscalate
			okAct = false
		} else {
			actualAct = baseAct
			okAct = true
		}
	}

	notes := fmt.Sprintf("outcome=%s gen=%d %s->%s actuated=%t", in.Outcome, in.Generation, in.FromModel, in.ToModel, in.Actuated)
	if in.SubsequentActuatedTaper {
		notes += " subsequent_taper=true"
	}
	return DecisionOutcome{
		DecisionID:    in.DecisionID,
		BaselineLabel: baseAct,
		ActualLabel:   actualAct,
		Success:       okAct,
		Notes:         notes,
	}
}

// OutcomeToTrialStatus maps a task resolution outcome to its canonical trial status.
func OutcomeToTrialStatus(outcome string) string {
	switch strings.ToLower(strings.TrimSpace(outcome)) {
	case "accept":
		return StatusAccepted
	case "reject":
		return StatusRejected
	case "incomplete":
		return StatusIncomplete
	case "skip":
		return StatusSkipped
	case "supersede":
		return StatusSuperseded
	case "cancel":
		return StatusCancelled
	default:
		return outcome
	}
}

// IsNonWorkTerminalOutcome reports whether an outcome terminated a task without
// work-quality evaluation (e.g., skip, supersede, cancel).
func IsNonWorkTerminalOutcome(outcome string) bool {
	if len(outcome) > maxFariTextBytes {
		return true
	}
	res, err := DecideNonWorkTerminal(DecideNonWorkTerminalInput{Outcome: outcome})
	if err != nil {
		// Non-printable ASCII / invalid UTF-8 cannot equal "accept", "reject", or "incomplete".
		return true
	}
	return res == "yes"
}

// ClampMonotonicTokenUsage returns the element-wise maximum of cur and prev.
func ClampMonotonicTokenUsage(cur, prev TokenUsage) TokenUsage {
	return TokenUsage{
		InputTokens:      max(cur.InputTokens, prev.InputTokens),
		CacheReadTokens:  max(cur.CacheReadTokens, prev.CacheReadTokens),
		CacheWriteTokens: max(cur.CacheWriteTokens, prev.CacheWriteTokens),
		OutputTokens:     max(cur.OutputTokens, prev.OutputTokens),
		ThinkingTokens:   max(cur.ThinkingTokens, prev.ThinkingTokens),
		ModelCalls:       max(cur.ModelCalls, prev.ModelCalls),
	}
}

// EstimateSegmentCostUSD uses approximate per-rank prices. Cache writes cost
// 1.25 times the input rate.
func EstimateSegmentCostUSD(rank int, dIn, dCache, dCacheWrite, dOut, dThink int64, dCalls int) float64 {
	var inPerM, cachePerM, outPerM, perCallFloor float64
	switch rank {
	case 4:
		inPerM, cachePerM, outPerM, perCallFloor = 10.0, 1.0, 30.0, 0.002
	case 3:
		inPerM, cachePerM, outPerM, perCallFloor = 3.0, 0.30, 12.0, 0.001
	case 1:
		inPerM, cachePerM, outPerM, perCallFloor = 0.10, 0.01, 0.40, 0.0001
	default: // rank 2
		inPerM, cachePerM, outPerM, perCallFloor = 0.50, 0.05, 2.50, 0.0003
	}
	tokCost := (float64(dIn)*inPerM + float64(dCache)*cachePerM + float64(dCacheWrite)*1.25*inPerM + float64(dOut+dThink)*outPerM) / 1_000_000.0
	if tokCost <= 0 && dCalls > 0 {
		return float64(dCalls) * perCallFloor
	}
	return tokCost
}

// ComputeUsageDelta computes the monotonic token delta, heavy/light call split,
// and cost estimate between prev and cur usage snapshots. Remote aggregate-only
// token reports (input tokens only, zero split fields) contribute 0 USD so cost
// comparisons are never inflated by unsplit peer totals.
func ComputeUsageDelta(prev, cur TokenUsage, rank int, isRemote bool) UsageDelta {
	dIn := max(int64(0), cur.InputTokens-prev.InputTokens)
	dCache := max(int64(0), cur.CacheReadTokens-prev.CacheReadTokens)
	dCacheWrite := max(int64(0), cur.CacheWriteTokens-prev.CacheWriteTokens)
	dOut := max(int64(0), cur.OutputTokens-prev.OutputTokens)
	dThink := max(int64(0), cur.ThinkingTokens-prev.ThinkingTokens)
	dCalls := max(0, cur.ModelCalls-prev.ModelCalls)

	if dIn == 0 && dCache == 0 && dCacheWrite == 0 && dOut == 0 && dThink == 0 && dCalls == 0 {
		return UsageDelta{NextLastAccounted: prev}
	}

	out := UsageDelta{
		Delta: TokenUsage{
			InputTokens:      dIn,
			CacheReadTokens:  dCache,
			CacheWriteTokens: dCacheWrite,
			OutputTokens:     dOut,
			ThinkingTokens:   dThink,
			ModelCalls:       dCalls,
		},
		NextLastAccounted: ClampMonotonicTokenUsage(cur, prev),
		HasDelta:          true,
	}
	if rank >= 3 {
		out.HeavyCalls = dCalls
	} else {
		out.LightCalls = dCalls
	}
	out.AggregateOnlyRemote = isRemote && dIn > 0 && dCache == 0 && dCacheWrite == 0 && dOut == 0 && dThink == 0
	if !out.AggregateOnlyRemote {
		out.CostUSD = EstimateSegmentCostUSD(rank, dIn, dCache, dCacheWrite, dOut, dThink, dCalls)
	}
	return out
}
