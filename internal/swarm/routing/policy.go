// Package routing implements pure dynamic model-routing and tapering policy
// calculations without owning live swarm state, locks, RPC clients, or storage.
package routing

import "strings"

const (
	// Taper modes.
	ModeOff    = "off"
	ModeShadow = "shadow"
	ModeAB     = "ab"
	ModeActive = "active"

	// Experiment arm assignments.
	ArmControl   = "control"
	ArmTreatment = "treatment"

	// Strictly isolated experiment categories.
	CategoryThinkingEffort = "thinking_effort"
	CategoryModelTier      = "model_tier"

	// Start-router profile labels.
	ProfileFrontierHeavy  = "frontier_heavy"
	ProfileReasoningHigh  = "reasoning_high"
	ProfileFastStandard   = "fast_standard"
	ProfileLiteMechanical = "lite_mechanical"

	// Taper actions.
	ActionStart         = "taper_start"
	ActionKeep          = "keep"
	ActionTaperThinking = "taper_thinking"
	ActionTaperModel    = "taper_model"
	ActionEscalate      = "escalate"

	// Strategy names for experiment telemetry.
	StrategyThinkingOnly = "thinking_only"
	StrategyModelTier    = "model_tier"
	StrategyAuto         = "auto"

	// Canonical task statuses referenced by routing and outcome calculations.
	StatusUnclaimed    = "unclaimed"
	StatusWaitingPaths = "waiting_paths"
	StatusAccepted     = "accepted"
	StatusRejected     = "rejected"
	StatusIncomplete   = "incomplete"
	StatusSkipped      = "skipped"
	StatusSuperseded   = "superseded"
	StatusCancelled    = "cancelled"

	// Autonomous kernel DDP bounds and advisory graph-split thresholds.
	DefaultDDPMinPrior                = -2
	DefaultDDPMaxPrior                = 2
	DefaultGraphSplitMinOwnedPaths    = 4
	DefaultGraphSplitMinRecentErrors  = 2
	DefaultGraphSplitMinStillHardRuns = 2
)

// Direction describes the rung-movement direction of a mid-task taper decision.
type Direction int

const (
	DirectionKeep Direction = iota
	DirectionStepDown
	DirectionStepUp
)

// TierCandidate is a ranked start-router candidate on the Next-family tier ladder.
type TierCandidate struct {
	Enum      string
	TierIndex int
	IsLite    bool
}

// MidTaskActionInput carries the decision answer and category/confidence gates
// needed to evaluate a mid-task taper action purely.
type MidTaskActionInput struct {
	Category         string
	RawAction        string
	Confidence       float64
	MinConfThinking  float64
	MinConfModel     float64
	MinConfEscalate  float64
	HasAction        bool
	CanTaperThinking bool
	CanTaperModel    bool
	CanEscalate      bool
}

// MidTaskActionResult distinguishes the recorded decision action (for outcome
// correlation) from the effective gated action and rung direction.
type MidTaskActionResult struct {
	RecordedAction  string
	EffectiveAction string
	Direction       Direction
	ShouldSwitch    bool
}

// Bound work for exact comparisons. Longer labels can only match a wildcard.
const maxFariTextBytes = 2048

// IsEnabledMode reports whether dynamic tapering observation or actuation is enabled.
func IsEnabledMode(mode string) bool {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if len(mode) > maxFariTextBytes {
		return false
	}
	res, err := DecideRoutingEnabled(DecideRoutingEnabledInput{RoutingMode: mode})
	return err == nil && res.Enabled
}

// IsActuatingMode reports whether mode permits model switches (subject to arm gating).
func IsActuatingMode(mode string) bool {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if len(mode) > maxFariTextBytes {
		return false
	}
	res, err := DecideRoutingActuating(DecideRoutingActuatingInput{RoutingMode: mode})
	return err == nil && res.Actuating
}

// ShouldActuate reports whether a decision in the given mode and experiment arm
// may actuate a model switch.
func ShouldActuate(mode, arm string) bool {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if len(mode) > maxFariTextBytes || len(arm) > maxFariTextBytes {
		return false
	}
	res, err := DecideRoutingActuate(DecideRoutingActuateInput{RoutingMode: mode, Arm: arm})
	return err == nil && res.Allowed
}

// StrategyForCategory maps an isolated experiment category to its telemetry strategy label.
func StrategyForCategory(cat string) string {
	if len(cat) > maxFariTextBytes {
		return StrategyAuto
	}
	res, err := DecideRoutingStrategy(DecideRoutingStrategyInput{Category: cat})
	if err != nil {
		return StrategyAuto
	}
	switch res.Strategy {
	case StrategyThinkingOnly, StrategyModelTier:
		return res.Strategy
	default:
		return StrategyAuto
	}
}

// IsStartEvalClaimableStatus reports whether a task status is eligible for
// task_start_router pre-evaluation.
func IsStartEvalClaimableStatus(status string) bool {
	status = strings.ToLower(strings.TrimSpace(status))
	if len(status) > maxFariTextBytes {
		return false
	}
	res, err := DecideRoutingClaimable(DecideRoutingClaimableInput{Status: status})
	return err == nil && res.Claimable
}

// BaselineStartProfile maps a model's category, ladder position, and fallback
// cost rank to its baseline task_start_router profile label via Fari 5.
func BaselineStartProfile(cat string, isLite bool, ladderIdx, ladderLen, costRank int) string {
	return AppBaselineStartProfile(clampStr(cat, 64), isLite, int64(ladderIdx), int64(ladderLen), int64(costRank))
}

// ThinkingStartCandidateIndices returns the ordered candidate rung indices via Fari 5.
func ThinkingStartCandidateIndices(ladderLen, curIdx int, profile string, noTaperDown bool) []int {
	raw := AppThinkingStartCandidateIndices(int64(ladderLen), int64(curIdx), clampStr(profile, 32), noTaperDown)
	if len(raw) == 0 {
		return nil
	}
	out := make([]int, len(raw))
	for i, v := range raw {
		out[i] = int(v)
	}
	return out
}

// ModelTierStartCandidates returns the ordered candidate rungs on the isolated
// model_tier ladder via Fari 5.
func ModelTierStartCandidates(
	nextEnums, liteEnums []string,
	curEnum string,
	curIsLite, allowLite bool,
	profile string,
	noTaperDown bool,
) []TierCandidate {
	nextLow := make([]string, 0, min(len(nextEnums), 16))
	for _, e := range nextEnums {
		if len(nextLow) >= 16 {
			break
		}
		nextLow = append(nextLow, lowerClamp(e, 128))
	}
	raw := AppModelTierStartCandidates(nextLow, int64(min(len(liteEnums), 16)), lowerClamp(curEnum, 128), curIsLite, allowLite, clampStr(profile, 32), noTaperDown)
	out := make([]TierCandidate, 0, len(raw))
	for _, r := range raw {
		var en string
		if r.IsLite {
			en = liteEnums[r.OrigIndex]
		} else {
			en = nextEnums[r.OrigIndex]
		}
		out = append(out, TierCandidate{Enum: en, TierIndex: int(r.TierIndex), IsLite: r.IsLite})
	}
	return out
}

// PassesRankFloor reports whether moving from curRank to targetRank respects floorRank via Fari 5.
func PassesRankFloor(curRank, targetRank, floorRank int) bool {
	return AppPassesRankFloor(int64(curRank), int64(targetRank), int64(floorRank))
}

// IsReworkStart reports whether a task start represents rework via Fari 5.
func IsReworkStart(generation uint64, status string, annealBlockedGen uint64) bool {
	return AppIsReworkStart(generation, clampStr(status, 64), annealBlockedGen)
}

// AllowsStartTransition reports whether a prepared start-router rank transition
// satisfies rework and minimum-rank floor guards via Fari 5.
func AllowsStartTransition(curRank, targetRank, floorRank int, isRework bool) bool {
	return AppAllowsStartTransition(int64(curRank), int64(targetRank), int64(floorRank), isRework)
}

// AllowsThinkingTransition reports whether moving from curIdx to targetIdx satisfies
// the rework/no-taper-down guard via Fari 5.
func AllowsThinkingTransition(curIdx, targetIdx int, noTaperDown bool) bool {
	return AppAllowsThinkingTransition(int64(curIdx), int64(targetIdx), noTaperDown)
}

// IsMidTaskTaperDownBlocked reports whether mid-task downward tapering is
// forbidden by generation, escalation block, or hard model pin.
func IsMidTaskTaperDownBlocked(generation, annealBlockedGen uint64, explicitModelPin, allowSpillover bool) bool {
	res, err := DecideTaperBlocked(DecideTaperBlockedInput{
		Generation:       generation,
		AnnealBlockedGen: annealBlockedGen,
		ExplicitPin:      explicitModelPin,
		AllowSpill:       allowSpillover,
	})
	return err == nil && res.Blocked
}

// CanCommitMidTaskAction re-checks whether a mid-task action may commit under
// current generation and pin constraints.
func CanCommitMidTaskAction(action string, generation, annealBlockedGen uint64, explicitModelPin, allowSpillover bool) bool {
	act := action
	if len(act) > maxFariTextBytes {
		// Over-long action cannot equal ActionEscalate ("escalate").
		act = ""
	}
	in := DecideTaperCommitInput{
		Action:           act,
		Generation:       generation,
		AnnealBlockedGen: annealBlockedGen,
		ExplicitPin:      explicitModelPin,
		AllowSpill:       allowSpillover,
	}
	res, err := DecideTaperCommit(in)
	if err != nil {
		// Non-printable ASCII / invalid UTF-8 cannot equal ActionEscalate.
		in.Action = ""
		res, err = DecideTaperCommit(in)
	}
	return err == nil && res.Allowed
}

// EvaluateMidTaskAction applies category, rung-availability, and confidence
// thresholds to a raw mid-task decision action via Fari 5.
func EvaluateMidTaskAction(in MidTaskActionInput) MidTaskActionResult {
	res := AppEvaluateMidTaskAction(F5MidTaskActionInput{
		Category:         clampStr(in.Category, 64),
		RawAction:        clampStr(in.RawAction, 64),
		Confidence:       finiteOrZero(in.Confidence),
		MinConfThinking:  finiteOrZero(in.MinConfThinking),
		MinConfModel:     finiteOrZero(in.MinConfModel),
		MinConfEscalate:  finiteOrZero(in.MinConfEscalate),
		HasAction:        in.HasAction,
		CanTaperThinking: in.CanTaperThinking,
		CanTaperModel:    in.CanTaperModel,
		CanEscalate:      in.CanEscalate,
	})
	return MidTaskActionResult{
		RecordedAction:  res.RecordedAction,
		EffectiveAction: res.EffectiveAction,
		Direction:       Direction(res.Direction),
		ShouldSwitch:    res.ShouldSwitch,
	}
}

// ShouldCheckMidTask enforces minimum step/call warmup and inter-check cadence via Fari 5.
func ShouldCheckMidTask(
	stepCount, prevStep uint32,
	modelCalls, prevCalls int,
	minSteps, minCalls, intervalSteps, intervalCalls int,
	fromWatchdog bool,
) bool {
	return AppShouldCheckMidTask(
		stepCount, prevStep, int64(modelCalls), int64(prevCalls),
		int64(minSteps), int64(minCalls), int64(intervalSteps), int64(intervalCalls), fromWatchdog,
	)
}

// ClassifySessionInterruptSafety classifies whether a live session state is
// actively reporting work or in a step that must not be interrupted.
func ClassifySessionInterruptSafety(reportingWork, activeMutatingTool bool, waitingStepCount int, status string) (reporting, unsafeStep bool) {
	return ClassifySessionInterruptSafetyWithPlanner(reportingWork, activeMutatingTool, false, waitingStepCount, status)
}

// ClassifySessionInterruptSafetyWithPlanner classifies interrupt safety via Fari 5.
func ClassifySessionInterruptSafetyWithPlanner(reporting, activeMutating, activePlanner bool, waitingSteps int, status string) (reportingOut, unsafeStep bool) {
	t := AppClassifySessionInterruptSafety(reporting, activeMutating, activePlanner, int64(waitingSteps), clampStr(strings.ToUpper(strings.TrimSpace(status)), 128))
	return t.F0, t.F1
}

// ClampDDPPrior applies delta to current, clamping within [DefaultDDPMinPrior, DefaultDDPMaxPrior] via Fari 5.
func ClampDDPPrior(current, delta int) (next int, changed bool) {
	t := AppClampDdpPrior(int64(current), int64(delta))
	return int(t.F0), t.F1
}

// ShouldEmitGraphSplitHint reports whether sustained still_hard churn on an
// oversized, erroring task warrants an advisory graph_split_hint.
func ShouldEmitGraphSplitHint(churnCount, priorSwitches, ownedPathCount, recentErrors int) bool {
	in := DefaultDecideGraphSplitHintInput()
	in.ChurnCount = uint64(max(0, churnCount))
	in.PriorSwitches = uint64(max(0, priorSwitches))
	in.OwnedPathCount = uint64(max(0, ownedPathCount))
	in.RecentErrors = uint64(max(0, recentErrors))
	emit, err := DecideGraphSplitHint(in)
	return err == nil && emit == "yes"
}
