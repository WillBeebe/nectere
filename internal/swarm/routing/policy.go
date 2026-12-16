// Package routing implements pure dynamic model-routing and tapering policy
// calculations without owning live swarm state, locks, RPC clients, or storage.
package routing

import (
	"slices"
	"strings"
)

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
// cost rank to its baseline task_start_router profile label.
func BaselineStartProfile(cat string, isLite bool, ladderIdx, ladderLen, costRank int) string {
	if cat == CategoryModelTier {
		if isLite {
			return ProfileLiteMechanical
		}
		if ladderLen > 0 && ladderIdx == ladderLen-1 {
			return ProfileFastStandard
		}
		return ProfileFrontierHeavy
	}
	if cat == CategoryThinkingEffort {
		switch {
		case ladderIdx == 0 && ladderLen > 0:
			return ProfileFrontierHeavy
		case ladderIdx >= 0 && ladderIdx == ladderLen-1:
			return ProfileLiteMechanical
		case ladderIdx == 1 && ladderLen == 4:
			return ProfileReasoningHigh
		case ladderIdx == 1 && ladderLen > 4:
			return ProfileFrontierHeavy
		case ladderIdx == 2 && ladderLen > 4:
			return ProfileReasoningHigh
		case ladderIdx >= 0 && ladderIdx < ladderLen:
			return ProfileFastStandard
		}
	}
	switch costRank {
	case 4:
		return ProfileFrontierHeavy
	case 3:
		return ProfileReasoningHigh
	case 1:
		return ProfileLiteMechanical
	default:
		return ProfileFastStandard
	}
}

// ThinkingStartCandidateIndices returns the ordered candidate rung indices to
// consider on a thinking_effort ladder for a requested start profile, walking
// from the target rung toward safety and stopping strictly before curIdx.
// Higher indices represent lower thinking effort and are blocked when noTaperDown is true.
func ThinkingStartCandidateIndices(ladderLen, curIdx int, profile string, noTaperDown bool) []int {
	if ladderLen <= 0 || curIdx < 0 || curIdx >= ladderLen {
		return nil
	}
	targetIdx := curIdx
	switch profile {
	case ProfileFrontierHeavy:
		targetIdx = 0
	case ProfileReasoningHigh:
		if ladderLen >= 5 {
			targetIdx = 2
		} else {
			targetIdx = 1
		}
	case ProfileFastStandard:
		if ladderLen >= 5 {
			targetIdx = 3
		} else {
			targetIdx = min(2, ladderLen-1)
		}
	case ProfileLiteMechanical:
		targetIdx = ladderLen - 1
	default:
		return nil
	}
	if noTaperDown && targetIdx > curIdx {
		targetIdx = curIdx
	}
	if targetIdx == curIdx {
		return nil
	}
	var order []int
	if targetIdx > curIdx {
		for i := targetIdx; i < ladderLen; i++ {
			order = append(order, i)
		}
		for i := targetIdx - 1; i > curIdx; i-- {
			if noTaperDown && i > curIdx {
				continue
			}
			order = append(order, i)
		}
	} else {
		for i := targetIdx; i < curIdx; i++ {
			if noTaperDown && i > curIdx {
				continue
			}
			order = append(order, i)
		}
	}
	return order
}

// ModelTierStartCandidates returns the ordered candidate rungs on the isolated
// model_tier ladder (0=top, len(nextEnums)-1=standard, len(nextEnums)=lite tail)
// for a requested start profile, filtering out downward moves when noTaperDown is
// true and stopping strictly before curEnum.
func ModelTierStartCandidates(
	nextEnums, liteEnums []string,
	curEnum string,
	curIsLite, allowLite bool,
	profile string,
	noTaperDown bool,
) []TierCandidate {
	if len(nextEnums) == 0 {
		return nil
	}
	curIdx := slices.IndexFunc(nextEnums, func(e string) bool { return strings.EqualFold(e, curEnum) })
	if curIdx < 0 {
		if curIsLite && allowLite {
			curIdx = len(nextEnums)
		} else {
			return nil
		}
	}

	var raw []TierCandidate
	addStd := func(ix int) {
		if ix >= 0 && ix < len(nextEnums) {
			raw = append(raw, TierCandidate{Enum: nextEnums[ix], TierIndex: ix, IsLite: false})
		}
	}
	addLite := func() {
		if !allowLite {
			return
		}
		for _, le := range liteEnums {
			raw = append(raw, TierCandidate{Enum: le, TierIndex: len(nextEnums), IsLite: true})
		}
	}
	lowStdIdx := len(nextEnums) - 1
	switch profile {
	case ProfileFrontierHeavy, ProfileReasoningHigh:
		for i := 0; i < len(nextEnums); i++ {
			addStd(i)
		}
	case ProfileFastStandard:
		for i := lowStdIdx; i >= 0; i-- {
			addStd(i)
		}
	case ProfileLiteMechanical:
		addLite()
		addStd(lowStdIdx)
	default:
		return nil
	}

	out := make([]TierCandidate, 0, len(raw))
	for _, cnd := range raw {
		if noTaperDown && cnd.TierIndex > curIdx {
			continue
		}
		if strings.EqualFold(cnd.Enum, curEnum) {
			break
		}
		out = append(out, cnd)
	}
	return out
}

// PassesRankFloor reports whether moving from curRank to targetRank respects
// floorRank. A floor only blocks stepping down below floorRank; holding rank or
// stepping up is always allowed.
func PassesRankFloor(curRank, targetRank, floorRank int) bool {
	return floorRank <= 0 || targetRank >= floorRank || targetRank >= curRank
}

// IsReworkStart reports whether a task start represents rework or is blocked
// from downward annealing for the next generation.
func IsReworkStart(generation uint64, status string, annealBlockedGen uint64) bool {
	return generation >= 2 ||
		(status == StatusRejected && generation >= 1) ||
		(annealBlockedGen > 0 && generation+1 <= annealBlockedGen)
}

// AllowsStartTransition reports whether a prepared start-router rank transition
// satisfies rework and minimum-rank floor guards.
func AllowsStartTransition(curRank, targetRank, floorRank int, isRework bool) bool {
	if isRework && targetRank < curRank {
		return false
	}
	return PassesRankFloor(curRank, targetRank, floorRank)
}

// AllowsThinkingTransition reports whether moving from curIdx to targetIdx on a
// thinking_effort ladder satisfies the rework/no-taper-down guard.
func AllowsThinkingTransition(curIdx, targetIdx int, noTaperDown bool) bool {
	if noTaperDown && curIdx >= 0 && targetIdx > curIdx {
		return false
	}
	return true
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
// thresholds to a raw mid-task decision action.
func EvaluateMidTaskAction(in MidTaskActionInput) MidTaskActionResult {
	if !in.HasAction || in.RawAction == "" || in.RawAction == ActionKeep {
		return MidTaskActionResult{
			RecordedAction:  ActionKeep,
			EffectiveAction: ActionKeep,
			Direction:       DirectionKeep,
		}
	}
	switch in.RawAction {
	case ActionTaperThinking:
		if in.Category != CategoryThinkingEffort || !in.CanTaperThinking || in.Confidence < in.MinConfThinking {
			return MidTaskActionResult{
				RecordedAction:  ActionTaperThinking,
				EffectiveAction: ActionKeep,
				Direction:       DirectionKeep,
			}
		}
		return MidTaskActionResult{
			RecordedAction:  ActionTaperThinking,
			EffectiveAction: ActionTaperThinking,
			Direction:       DirectionStepDown,
			ShouldSwitch:    true,
		}
	case ActionTaperModel:
		if in.Category != CategoryModelTier || !in.CanTaperModel || in.Confidence < in.MinConfModel {
			return MidTaskActionResult{
				RecordedAction:  ActionTaperModel,
				EffectiveAction: ActionKeep,
				Direction:       DirectionKeep,
			}
		}
		return MidTaskActionResult{
			RecordedAction:  ActionTaperModel,
			EffectiveAction: ActionTaperModel,
			Direction:       DirectionStepDown,
			ShouldSwitch:    true,
		}
	case ActionEscalate:
		if !in.CanEscalate || in.Confidence < in.MinConfEscalate {
			return MidTaskActionResult{
				RecordedAction:  ActionEscalate,
				EffectiveAction: ActionKeep,
				Direction:       DirectionKeep,
			}
		}
		return MidTaskActionResult{
			RecordedAction:  ActionEscalate,
			EffectiveAction: ActionEscalate,
			Direction:       DirectionStepUp,
			ShouldSwitch:    true,
		}
	default:
		return MidTaskActionResult{
			RecordedAction:  ActionKeep,
			EffectiveAction: ActionKeep,
			Direction:       DirectionKeep,
		}
	}
}

// ShouldCheckMidTask enforces minimum step/call warmup and inter-check cadence.
func ShouldCheckMidTask(
	stepCount, prevStep uint32,
	modelCalls, prevCalls int,
	minSteps, minCalls, intervalSteps, intervalCalls int,
	fromWatchdog bool,
) bool {
	if int(stepCount) < minSteps || modelCalls < minCalls {
		return false
	}
	if !fromWatchdog && prevStep > 0 && int(stepCount-prevStep) < intervalSteps &&
		(prevCalls == 0 || modelCalls-prevCalls < intervalCalls) {
		return false
	}
	return true
}

// ClassifySessionInterruptSafety classifies whether a live session state is
// actively reporting work or in a step that must not be interrupted.
func ClassifySessionInterruptSafety(reportingWork, activeMutatingTool bool, waitingStepCount int, status string) (reporting, unsafeStep bool) {
	return ClassifySessionInterruptSafetyWithPlanner(reportingWork, activeMutatingTool, false, waitingStepCount, status)
}

// ClassifySessionInterruptSafetyWithPlanner classifies whether a live session
// state is actively reporting work or in a step that must not be interrupted,
// additionally treating an active planner response as unsafe so mid-task
// switches defer to a planner boundary instead of cancelling in-flight output.
func ClassifySessionInterruptSafetyWithPlanner(reporting, activeMutating, activePlanner bool, waitingSteps int, status string) (reportingOut, unsafeStep bool) {
	if reporting {
		return true, true
	}
	upper := strings.ToUpper(strings.TrimSpace(status))
	unsafeStep = waitingSteps > 0 || activeMutating || activePlanner || strings.Contains(upper, "WAITING")
	return false, unsafeStep
}

// ClampDDPPrior applies delta to current, clamping within [DefaultDDPMinPrior, DefaultDDPMaxPrior].
func ClampDDPPrior(current, delta int) (next int, changed bool) {
	next = current + delta
	if next < DefaultDDPMinPrior {
		next = DefaultDDPMinPrior
	}
	if next > DefaultDDPMaxPrior {
		next = DefaultDDPMaxPrior
	}
	return next, next != current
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
