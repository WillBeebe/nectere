// Package routing implements pure dynamic model-routing and tapering policy
// calculations without owning live swarm state, locks, RPC clients, or storage.
package routing

import (
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/routing/internal/routew5"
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

func isPrintableASCII64(s string) bool {
	if len(s) > 64 {
		return false
	}
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

// IsEnabledMode reports whether dynamic tapering observation or actuation is enabled via routew5.
func IsEnabledMode(mode string) bool {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if !isPrintableASCII64(mode) {
		return false
	}
	res, err := routew5.TryW5IsEnabledMode(mode)
	return err == nil && res
}

// IsActuatingMode reports whether mode permits model switches (subject to arm gating) via routew5.
func IsActuatingMode(mode string) bool {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if !isPrintableASCII64(mode) {
		return false
	}
	res, err := routew5.TryW5IsActuatingMode(mode)
	return err == nil && res
}

// ShouldActuate reports whether a decision in the given mode and experiment arm
// may actuate a model switch via routew5.
func ShouldActuate(mode, arm string) bool {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if !isPrintableASCII64(mode) || !isPrintableASCII64(arm) {
		return false
	}
	res, err := routew5.TryW5ShouldActuate(mode, arm)
	return err == nil && res
}

// StrategyForCategory maps an isolated experiment category to its telemetry strategy label via routew5.
func StrategyForCategory(cat string) string {
	if len(cat) > 64 || !utf8.ValidString(cat) {
		return StrategyAuto
	}
	res, err := routew5.TryW5StrategyForCategory(cat)
	if err != nil {
		return StrategyAuto
	}
	return res
}

// IsStartEvalClaimableStatus reports whether a task status is eligible for
// task_start_router pre-evaluation via routew5.
func IsStartEvalClaimableStatus(status string) bool {
	status = strings.ToLower(strings.TrimSpace(status))
	if !isPrintableASCII64(status) {
		return false
	}
	res, err := routew5.TryW5IsStartEvalClaimableStatus(status)
	return err == nil && res
}

// BaselineStartProfile maps a model's category, ladder position, and fallback
// cost rank to its baseline task_start_router profile label via routew5.
func BaselineStartProfile(cat string, isLite bool, ladderIdx, ladderLen, costRank int) string {
	if res, err := routew5.TryW5BaselineStartProfile(clampStr(cat, 64), isLite, int64(ladderIdx), int64(ladderLen), int64(costRank)); err == nil {
		return res
	}
	return ProfileFastStandard
}

// ThinkingStartCandidateIndices returns the ordered candidate rung indices via routew5.
func ThinkingStartCandidateIndices(ladderLen, curIdx int, profile string, noTaperDown bool) []int {
	if ladderLen <= 64 {
		if raw, err := routew5.TryW5ThinkingStartCandidateIndices(int64(ladderLen), int64(curIdx), clampStr(profile, 32), noTaperDown); err == nil {
			if len(raw) == 0 {
				return nil
			}
			out := make([]int, len(raw))
			for i, v := range raw {
				out[i] = int(v)
			}
			return out
		}
	}
	if raw, err := TryAppThinkingStartCandidateIndices(int64(ladderLen), int64(curIdx), clampStr(profile, 32), noTaperDown); err == nil {
		if len(raw) == 0 {
			return nil
		}
		out := make([]int, len(raw))
		for i, v := range raw {
			out[i] = int(v)
		}
		return out
	}
	return nil
}

// ModelTierStartCandidates returns the ordered candidate rungs on the isolated
// model_tier ladder via routew5.
func ModelTierStartCandidates(
	nextEnums, liteEnums []string,
	curEnum string,
	curIsLite, allowLite bool,
	profile string,
	noTaperDown bool,
) []TierCandidate {
	nextLow := make([]string, 0, min(len(nextEnums), 32))
	for _, e := range nextEnums {
		if len(nextLow) >= 32 {
			break
		}
		nextLow = append(nextLow, lowerClamp(e, 128))
	}
	raw, err := routew5.TryW5ModelTierStartCandidates(nextLow, int64(min(len(liteEnums), 32)), lowerClamp(curEnum, 128), curIsLite, allowLite, clampStr(profile, 32), noTaperDown)
	if err != nil {
		return nil
	}
	out := make([]TierCandidate, 0, len(raw))
	for _, r := range raw {
		idx := int(r.OrigIndex)
		if idx < 0 {
			continue
		}
		var en string
		if r.IsLite {
			if idx >= len(liteEnums) {
				continue
			}
			en = liteEnums[idx]
		} else {
			if idx >= len(nextEnums) {
				continue
			}
			en = nextEnums[idx]
		}
		out = append(out, TierCandidate{Enum: en, TierIndex: int(r.TierIndex), IsLite: r.IsLite})
	}
	return out
}

// PassesRankFloor reports whether moving from curRank to targetRank respects floorRank via routew5.
func PassesRankFloor(curRank, targetRank, floorRank int) bool {
	if res, err := routew5.TryW5PassesRankFloor(int64(curRank), int64(targetRank), int64(floorRank)); err == nil {
		return res
	}
	return floorRank <= 0 || targetRank >= floorRank || targetRank >= curRank
}

// IsReworkStart reports whether a task start represents rework via routew5.
func IsReworkStart(generation uint64, status string, annealBlockedGen uint64) bool {
	if res, err := routew5.TryW5IsReworkStart(generation, clampStr(status, 64), annealBlockedGen); err == nil {
		return res
	}
	return generation >= 2
}

// AllowsStartTransition reports whether a prepared start-router rank transition
// satisfies rework and minimum-rank floor guards via routew5.
func AllowsStartTransition(curRank, targetRank, floorRank int, isRework bool) bool {
	if res, err := routew5.TryW5AllowsStartTransition(int64(curRank), int64(targetRank), int64(floorRank), isRework); err == nil {
		return res
	}
	if isRework && targetRank < curRank {
		return false
	}
	return PassesRankFloor(curRank, targetRank, floorRank)
}

// AllowsThinkingTransition reports whether moving from curIdx to targetIdx satisfies
// the rework/no-taper-down guard via routew5.
func AllowsThinkingTransition(curIdx, targetIdx int, noTaperDown bool) bool {
	if res, err := routew5.TryW5AllowsThinkingTransition(int64(curIdx), int64(targetIdx), noTaperDown); err == nil {
		return res
	}
	return !(noTaperDown && curIdx >= 0 && targetIdx > curIdx)
}

// IsMidTaskTaperDownBlocked reports whether mid-task downward tapering is
// forbidden by generation, escalation block, or hard model pin via routew5.
func IsMidTaskTaperDownBlocked(generation, annealBlockedGen uint64, explicitModelPin, allowSpillover bool) bool {
	res, err := routew5.TryW5IsMidTaskTaperDownBlocked(generation, annealBlockedGen, explicitModelPin, allowSpillover)
	return err == nil && res
}

// CanCommitMidTaskAction re-checks whether a mid-task action may commit under
// current generation and pin constraints via routew5.
func CanCommitMidTaskAction(action string, generation, annealBlockedGen uint64, explicitModelPin, allowSpillover bool) bool {
	act := action
	if !isPrintableASCII64(act) {
		// Non-printable/invalid-UTF-8/oversized action cannot equal ActionEscalate ("escalate").
		act = "!"
	}
	res, err := routew5.TryW5CanCommitMidTaskAction(act, generation, annealBlockedGen, explicitModelPin, allowSpillover)
	return err == nil && res
}

// EvaluateMidTaskAction applies category, rung-availability, and confidence
// thresholds to a raw mid-task decision action via routew5.
func EvaluateMidTaskAction(in MidTaskActionInput) MidTaskActionResult {
	res, err := routew5.TryW5EvaluateMidTaskAction(routew5.W5MidTaskActionInput{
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
	if err != nil {
		return MidTaskActionResult{
			RecordedAction:  ActionKeep,
			EffectiveAction: ActionKeep,
			Direction:       DirectionKeep,
			ShouldSwitch:    false,
		}
	}
	return MidTaskActionResult{
		RecordedAction:  res.RecordedAction,
		EffectiveAction: res.EffectiveAction,
		Direction:       Direction(res.Direction),
		ShouldSwitch:    res.ShouldSwitch,
	}
}

// ShouldCheckMidTask enforces minimum step/call warmup and inter-check cadence via routew5.
func ShouldCheckMidTask(
	stepCount, prevStep uint32,
	modelCalls, prevCalls int,
	minSteps, minCalls, intervalSteps, intervalCalls int,
	fromWatchdog bool,
) bool {
	res, err := routew5.TryW5ShouldCheckMidTask(
		stepCount, prevStep, int64(modelCalls), int64(prevCalls),
		int64(minSteps), int64(minCalls), int64(intervalSteps), int64(intervalCalls), fromWatchdog,
	)
	return err == nil && res
}

// ClassifySessionInterruptSafety classifies whether a live session state is
// actively reporting work or in a step that must not be interrupted.
func ClassifySessionInterruptSafety(reportingWork, activeMutatingTool bool, waitingStepCount int, status string) (reporting, unsafeStep bool) {
	return ClassifySessionInterruptSafetyWithPlanner(reportingWork, activeMutatingTool, false, waitingStepCount, status)
}

// ClassifySessionInterruptSafetyWithPlanner classifies interrupt safety via routew5.
func ClassifySessionInterruptSafetyWithPlanner(reporting, activeMutating, activePlanner bool, waitingSteps int, status string) (reportingOut, unsafeStep bool) {
	upper := clampStr(strings.ToUpper(strings.TrimSpace(status)), 128)
	if res, err := routew5.TryW5ClassifySessionInterruptSafety(reporting, activeMutating, activePlanner, int64(waitingSteps), upper); err == nil {
		return res.Reporting, res.UnsafeStep
	}
	return reporting, reporting || waitingSteps > 0 || activeMutating || activePlanner || strings.Contains(upper, "WAITING")
}

// ClampDDPPrior applies delta to current, clamping within [DefaultDDPMinPrior, DefaultDDPMaxPrior] via routew5.
func ClampDDPPrior(current, delta int) (next int, changed bool) {
	if res, err := routew5.TryW5ClampDdpPrior(int64(current), int64(delta)); err == nil {
		return int(res.First), res.Changed
	}
	clamped := max(DefaultDDPMinPrior, min(DefaultDDPMaxPrior, current+delta))
	return clamped, clamped != current
}

// ShouldEmitGraphSplitHint reports whether sustained still_hard churn on an
// oversized, erroring task warrants an advisory graph_split_hint via routew5.
func ShouldEmitGraphSplitHint(churnCount, priorSwitches, ownedPathCount, recentErrors int) bool {
	res, err := routew5.TryW5ShouldEmitGraphSplitHint(int64(churnCount), int64(priorSwitches), int64(ownedPathCount), int64(recentErrors))
	return err == nil && res
}
