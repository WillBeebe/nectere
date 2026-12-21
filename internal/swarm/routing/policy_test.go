package routing_test

import (
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

func TestModeAndArmGates(t *testing.T) {
	enabledCases := []struct {
		mode      string
		enabled   bool
		actuating bool
	}{
		{mode: "", enabled: false, actuating: false},
		{mode: "off", enabled: false, actuating: false},
		{mode: "  OFF  ", enabled: false, actuating: false},
		{mode: "unknown", enabled: false, actuating: false},
		{mode: "shadow", enabled: true, actuating: false},
		{mode: " Shadow ", enabled: true, actuating: false},
		{mode: "ab", enabled: true, actuating: true},
		{mode: "AB", enabled: true, actuating: true},
		{mode: "active", enabled: true, actuating: true},
		{mode: "ACTIVE", enabled: true, actuating: true},
	}
	for _, tc := range enabledCases {
		if got := routing.IsEnabledMode(tc.mode); got != tc.enabled {
			t.Errorf("IsEnabledMode(%q) = %t, want %t", tc.mode, got, tc.enabled)
		}
		if got := routing.IsActuatingMode(tc.mode); got != tc.actuating {
			t.Errorf("IsActuatingMode(%q) = %t, want %t", tc.mode, got, tc.actuating)
		}
		if got := routing.ShouldActuate(tc.mode, routing.ArmTreatment); got != tc.actuating {
			t.Errorf("ShouldActuate(%q, treatment) = %t, want %t", tc.mode, got, tc.actuating)
		}
		if got := routing.ShouldActuate(tc.mode, routing.ArmControl); got {
			t.Errorf("ShouldActuate(%q, control) = true, want false", tc.mode)
		}
	}
}

func TestStrategyAndClaimableStatus(t *testing.T) {
	if got := routing.StrategyForCategory(routing.CategoryThinkingEffort); got != routing.StrategyThinkingOnly {
		t.Fatalf("thinking strategy = %q, want %q", got, routing.StrategyThinkingOnly)
	}
	if got := routing.StrategyForCategory(routing.CategoryModelTier); got != routing.StrategyModelTier {
		t.Fatalf("model_tier strategy = %q, want %q", got, routing.StrategyModelTier)
	}
	if got := routing.StrategyForCategory("other"); got != routing.StrategyAuto {
		t.Fatalf("unknown strategy = %q, want %q", got, routing.StrategyAuto)
	}

	claimable := map[string]bool{
		routing.StatusUnclaimed:    true,
		" UNCLAIMED ":              true,
		routing.StatusWaitingPaths: true,
		"Waiting_Paths":            true,
		"active":                   false,
		"reported":                 false,
		"waiting_deps":             false,
		"waiting_gate":             false,
		"waiting_hold":             false,
		routing.StatusAccepted:     false,
		routing.StatusRejected:     false,
		routing.StatusIncomplete:   false,
		routing.StatusCancelled:    false,
		routing.StatusSuperseded:   false,
		"":                         false,
	}
	for status, want := range claimable {
		if got := routing.IsStartEvalClaimableStatus(status); got != want {
			t.Errorf("IsStartEvalClaimableStatus(%q) = %t, want %t", status, got, want)
		}
	}
}

func TestBaselineStartProfile(t *testing.T) {
	cases := []struct {
		name      string
		cat       string
		isLite    bool
		ladderIdx int
		ladderLen int
		costRank  int
		want      string
	}{
		{name: "model_tier lite", cat: routing.CategoryModelTier, isLite: true, ladderIdx: -1, ladderLen: 2, costRank: 1, want: routing.ProfileLiteMechanical},
		{name: "model_tier standard last", cat: routing.CategoryModelTier, ladderIdx: 1, ladderLen: 2, costRank: 2, want: routing.ProfileFastStandard},
		{name: "model_tier top", cat: routing.CategoryModelTier, ladderIdx: 0, ladderLen: 2, costRank: 4, want: routing.ProfileFrontierHeavy},
		{name: "model_tier unindexed defaults frontier", cat: routing.CategoryModelTier, ladderIdx: -1, ladderLen: 2, costRank: 2, want: routing.ProfileFrontierHeavy},
		{name: "thinking 4-rung idx0", cat: routing.CategoryThinkingEffort, ladderIdx: 0, ladderLen: 4, costRank: 4, want: routing.ProfileFrontierHeavy},
		{name: "thinking 4-rung idx1", cat: routing.CategoryThinkingEffort, ladderIdx: 1, ladderLen: 4, costRank: 3, want: routing.ProfileReasoningHigh},
		{name: "thinking 4-rung idx2", cat: routing.CategoryThinkingEffort, ladderIdx: 2, ladderLen: 4, costRank: 2, want: routing.ProfileFastStandard},
		{name: "thinking 4-rung idx3", cat: routing.CategoryThinkingEffort, ladderIdx: 3, ladderLen: 4, costRank: 1, want: routing.ProfileLiteMechanical},
		{name: "thinking 5-rung idx0", cat: routing.CategoryThinkingEffort, ladderIdx: 0, ladderLen: 5, costRank: 4, want: routing.ProfileFrontierHeavy},
		{name: "thinking 5-rung idx1", cat: routing.CategoryThinkingEffort, ladderIdx: 1, ladderLen: 5, costRank: 4, want: routing.ProfileFrontierHeavy},
		{name: "thinking 5-rung idx2", cat: routing.CategoryThinkingEffort, ladderIdx: 2, ladderLen: 5, costRank: 3, want: routing.ProfileReasoningHigh},
		{name: "thinking 5-rung idx3", cat: routing.CategoryThinkingEffort, ladderIdx: 3, ladderLen: 5, costRank: 2, want: routing.ProfileFastStandard},
		{name: "thinking 5-rung idx4", cat: routing.CategoryThinkingEffort, ladderIdx: 4, ladderLen: 5, costRank: 1, want: routing.ProfileLiteMechanical},
		{name: "thinking 2-rung idx1", cat: routing.CategoryThinkingEffort, ladderIdx: 1, ladderLen: 2, costRank: 2, want: routing.ProfileLiteMechanical},
		{name: "thinking 1-rung idx0", cat: routing.CategoryThinkingEffort, ladderIdx: 0, ladderLen: 1, costRank: 2, want: routing.ProfileFrontierHeavy},
		{name: "thinking unindexed falls back to rank 4", cat: routing.CategoryThinkingEffort, ladderIdx: -1, ladderLen: 0, costRank: 4, want: routing.ProfileFrontierHeavy},
		{name: "fallback rank 3", cat: "", costRank: 3, want: routing.ProfileReasoningHigh},
		{name: "fallback rank 2", cat: "", costRank: 2, want: routing.ProfileFastStandard},
		{name: "fallback rank 1", cat: "", costRank: 1, want: routing.ProfileLiteMechanical},
		{name: "fallback rank 0", cat: "", costRank: 0, want: routing.ProfileFastStandard},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := routing.BaselineStartProfile(tc.cat, tc.isLite, tc.ladderIdx, tc.ladderLen, tc.costRank)
			if got != tc.want {
				t.Fatalf("BaselineStartProfile() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestThinkingStartCandidateIndices(t *testing.T) {
	cases := []struct {
		name        string
		ladderLen   int
		curIdx      int
		profile     string
		noTaperDown bool
		want        []int
	}{
		{name: "4-rung top to fast_standard", ladderLen: 4, curIdx: 0, profile: routing.ProfileFastStandard, want: []int{2, 3, 1}},
		{name: "4-rung idx1 to lite_mechanical stops before curIdx", ladderLen: 4, curIdx: 1, profile: routing.ProfileLiteMechanical, want: []int{3, 2}},
		{name: "4-rung idx3 to reasoning_high steps up", ladderLen: 4, curIdx: 3, profile: routing.ProfileReasoningHigh, want: []int{1, 2}},
		{name: "4-rung noTaperDown blocks step-down", ladderLen: 4, curIdx: 1, profile: routing.ProfileFastStandard, noTaperDown: true, want: nil},
		{name: "4-rung noTaperDown allows step-up", ladderLen: 4, curIdx: 2, profile: routing.ProfileFrontierHeavy, noTaperDown: true, want: []int{0, 1}},
		{name: "5-rung top to reasoning_high", ladderLen: 5, curIdx: 0, profile: routing.ProfileReasoningHigh, want: []int{2, 3, 4, 1}},
		{name: "5-rung top to fast_standard", ladderLen: 5, curIdx: 0, profile: routing.ProfileFastStandard, want: []int{3, 4, 2, 1}},
		{name: "same rung returns nil", ladderLen: 4, curIdx: 2, profile: routing.ProfileFastStandard, want: nil},
		{name: "unknown profile returns nil", ladderLen: 4, curIdx: 0, profile: "mystery", want: nil},
		{name: "out of range curIdx returns nil", ladderLen: 4, curIdx: -1, profile: routing.ProfileFastStandard, want: nil},
		{name: "1-rung reasoning_high returns nil", ladderLen: 1, curIdx: 0, profile: routing.ProfileReasoningHigh, want: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := routing.ThinkingStartCandidateIndices(tc.ladderLen, tc.curIdx, tc.profile, tc.noTaperDown)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("ThinkingStartCandidateIndices() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestModelTierStartCandidates(t *testing.T) {
	nextEnums := []string{"PRO_NEXT", "FLASH_NEXT"}
	liteEnums := []string{"FLASH_LITE_2", "FLASH_LITE_1"}

	cases := []struct {
		name        string
		nextEnums   []string
		liteEnums   []string
		curEnum     string
		curIsLite   bool
		allowLite   bool
		profile     string
		noTaperDown bool
		want        []routing.TierCandidate
	}{
		{
			name:      "pro-next to fast_standard",
			nextEnums: nextEnums, liteEnums: liteEnums,
			curEnum: "pro_next", profile: routing.ProfileFastStandard,
			want: []routing.TierCandidate{{Enum: "FLASH_NEXT", TierIndex: 1, IsLite: false}},
		},
		{
			name:      "pro-next to lite_mechanical with lite enabled includes lite then standard fallback",
			nextEnums: nextEnums, liteEnums: liteEnums,
			curEnum: "PRO_NEXT", allowLite: true, profile: routing.ProfileLiteMechanical,
			want: []routing.TierCandidate{
				{Enum: "FLASH_LITE_2", TierIndex: 2, IsLite: true},
				{Enum: "FLASH_LITE_1", TierIndex: 2, IsLite: true},
				{Enum: "FLASH_NEXT", TierIndex: 1, IsLite: false},
			},
		},
		{
			name:      "flash-next to lite_mechanical stops at flash-next",
			nextEnums: nextEnums, liteEnums: liteEnums,
			curEnum: "FLASH_NEXT", allowLite: true, profile: routing.ProfileLiteMechanical,
			want: []routing.TierCandidate{
				{Enum: "FLASH_LITE_2", TierIndex: 2, IsLite: true},
				{Enum: "FLASH_LITE_1", TierIndex: 2, IsLite: true},
			},
		},
		{
			name:      "flash-next to lite_mechanical without lite permission stays",
			nextEnums: nextEnums, liteEnums: liteEnums,
			curEnum: "FLASH_NEXT", allowLite: false, profile: routing.ProfileLiteMechanical,
			want: []routing.TierCandidate{},
		},
		{
			name:      "lite to frontier_heavy steps up",
			nextEnums: nextEnums, liteEnums: liteEnums,
			curEnum: "FLASH_LITE_2", curIsLite: true, allowLite: true, profile: routing.ProfileFrontierHeavy,
			want: []routing.TierCandidate{
				{Enum: "PRO_NEXT", TierIndex: 0, IsLite: false},
				{Enum: "FLASH_NEXT", TierIndex: 1, IsLite: false},
			},
		},
		{
			name:      "lite without allowLite ineligible",
			nextEnums: nextEnums, liteEnums: liteEnums,
			curEnum: "FLASH_LITE_2", curIsLite: true, allowLite: false, profile: routing.ProfileFrontierHeavy,
			want: nil,
		},
		{
			name:      "noTaperDown blocks pro-next step-down",
			nextEnums: nextEnums, liteEnums: liteEnums,
			curEnum: "PRO_NEXT", allowLite: true, profile: routing.ProfileLiteMechanical, noTaperDown: true,
			want: []routing.TierCandidate{},
		},
		{
			name:      "noTaperDown allows flash-next step-up",
			nextEnums: nextEnums, liteEnums: liteEnums,
			curEnum: "FLASH_NEXT", profile: routing.ProfileReasoningHigh, noTaperDown: true,
			want: []routing.TierCandidate{{Enum: "PRO_NEXT", TierIndex: 0, IsLite: false}},
		},
		{
			name:      "empty ladder returns nil",
			nextEnums: nil, liteEnums: liteEnums,
			curEnum: "PRO_NEXT", profile: routing.ProfileFastStandard,
			want: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := routing.ModelTierStartCandidates(tc.nextEnums, tc.liteEnums, tc.curEnum, tc.curIsLite, tc.allowLite, tc.profile, tc.noTaperDown)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("ModelTierStartCandidates() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestRankFloorAndReworkGuards(t *testing.T) {
	// Minimum rank floor: blocks stepping down below floor, allows holding or stepping up.
	if !routing.PassesRankFloor(4, 2, 0) {
		t.Error("floor 0 must allow any rank")
	}
	if routing.PassesRankFloor(4, 1, 2) {
		t.Error("stepping down from 4 to 1 below floor 2 must be rejected")
	}
	if !routing.PassesRankFloor(4, 2, 2) {
		t.Error("stepping down from 4 to 2 at floor 2 must be allowed")
	}
	if !routing.PassesRankFloor(1, 2, 3) {
		t.Error("stepping up from 1 to 2 even below floor 3 must be allowed")
	}
	if !routing.PassesRankFloor(2, 2, 3) {
		t.Error("holding rank 2 when below floor 3 must be allowed")
	}

	// Rework start detection and transition gating.
	if routing.IsReworkStart(0, routing.StatusUnclaimed, 0) {
		t.Error("gen 0 unclaimed is not rework")
	}
	if routing.IsReworkStart(1, routing.StatusUnclaimed, 0) {
		t.Error("gen 1 unclaimed is not rework")
	}
	if !routing.IsReworkStart(2, routing.StatusUnclaimed, 0) {
		t.Error("gen 2 is rework")
	}
	if !routing.IsReworkStart(1, routing.StatusRejected, 0) {
		t.Error("gen 1 rejected is rework")
	}
	if !routing.IsReworkStart(1, routing.StatusUnclaimed, 2) {
		t.Error("annealBlockedGen >= gen+1 is rework-protected")
	}

	if routing.AllowsStartTransition(4, 2, 1, true) {
		t.Error("rework must block stepping down rank")
	}
	if !routing.AllowsStartTransition(2, 4, 1, true) {
		t.Error("rework must allow stepping up rank")
	}
	if routing.AllowsThinkingTransition(1, 2, true) {
		t.Error("noTaperDown must block higher thinking index")
	}
	if !routing.AllowsThinkingTransition(2, 1, true) {
		t.Error("noTaperDown must allow lower thinking index (higher effort)")
	}

	// Mid-task commit guards.
	if !routing.CanCommitMidTaskAction(routing.ActionTaperModel, 1, 0, false, false) {
		t.Error("gen 1 unpinned should allow mid-task taper")
	}
	if routing.CanCommitMidTaskAction(routing.ActionTaperModel, 2, 0, false, false) {
		t.Error("gen 2 must block mid-task taper down")
	}
	if !routing.CanCommitMidTaskAction(routing.ActionEscalate, 2, 2, false, false) {
		t.Error("gen 2 must still allow mid-task escalate")
	}
	if routing.CanCommitMidTaskAction(routing.ActionEscalate, 1, 0, true, false) {
		t.Error("hard pin without spillover must block mid-task escalate")
	}
	if !routing.CanCommitMidTaskAction(routing.ActionEscalate, 1, 0, true, true) {
		t.Error("pin with spillover should allow mid-task escalate")
	}
}

func TestEvaluateMidTaskAction(t *testing.T) {
	cases := []struct {
		name string
		in   routing.MidTaskActionInput
		want routing.MidTaskActionResult
	}{
		{
			name: "missing action records keep",
			in:   routing.MidTaskActionInput{Category: routing.CategoryModelTier, HasAction: false},
			want: routing.MidTaskActionResult{RecordedAction: routing.ActionKeep, EffectiveAction: routing.ActionKeep, Direction: routing.DirectionKeep},
		},
		{
			name: "unknown action records keep",
			in:   routing.MidTaskActionInput{Category: routing.CategoryModelTier, RawAction: "bogus", HasAction: true},
			want: routing.MidTaskActionResult{RecordedAction: routing.ActionKeep, EffectiveAction: routing.ActionKeep, Direction: routing.DirectionKeep},
		},
		{
			name: "low confidence taper_thinking keeps RecordedAction but does not switch",
			in: routing.MidTaskActionInput{
				Category: routing.CategoryThinkingEffort, RawAction: routing.ActionTaperThinking,
				HasAction: true, CanTaperThinking: true, Confidence: 0.60, MinConfThinking: 0.68,
			},
			want: routing.MidTaskActionResult{RecordedAction: routing.ActionTaperThinking, EffectiveAction: routing.ActionKeep, Direction: routing.DirectionKeep},
		},
		{
			name: "category mismatch taper_thinking blocked",
			in: routing.MidTaskActionInput{
				Category: routing.CategoryModelTier, RawAction: routing.ActionTaperThinking,
				HasAction: true, CanTaperThinking: true, Confidence: 0.95, MinConfThinking: 0.68,
			},
			want: routing.MidTaskActionResult{RecordedAction: routing.ActionTaperThinking, EffectiveAction: routing.ActionKeep, Direction: routing.DirectionKeep},
		},
		{
			name: "valid taper_thinking switches down",
			in: routing.MidTaskActionInput{
				Category: routing.CategoryThinkingEffort, RawAction: routing.ActionTaperThinking,
				HasAction: true, CanTaperThinking: true, Confidence: 0.80, MinConfThinking: 0.68,
			},
			want: routing.MidTaskActionResult{RecordedAction: routing.ActionTaperThinking, EffectiveAction: routing.ActionTaperThinking, Direction: routing.DirectionStepDown, ShouldSwitch: true},
		},
		{
			name: "valid taper_model switches down",
			in: routing.MidTaskActionInput{
				Category: routing.CategoryModelTier, RawAction: routing.ActionTaperModel,
				HasAction: true, CanTaperModel: true, Confidence: 0.80, MinConfModel: 0.75,
			},
			want: routing.MidTaskActionResult{RecordedAction: routing.ActionTaperModel, EffectiveAction: routing.ActionTaperModel, Direction: routing.DirectionStepDown, ShouldSwitch: true},
		},
		{
			name: "valid escalate switches up",
			in: routing.MidTaskActionInput{
				Category: routing.CategoryModelTier, RawAction: routing.ActionEscalate,
				HasAction: true, CanEscalate: true, Confidence: 0.85, MinConfEscalate: 0.75,
			},
			want: routing.MidTaskActionResult{RecordedAction: routing.ActionEscalate, EffectiveAction: routing.ActionEscalate, Direction: routing.DirectionStepUp, ShouldSwitch: true},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := routing.EvaluateMidTaskAction(tc.in)
			if got != tc.want {
				t.Fatalf("EvaluateMidTaskAction() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestCadenceInterruptSafetyDDPAndSplitHint(t *testing.T) {
	if routing.ShouldCheckMidTask(5, 0, 2, 0, 6, 2, 6, 2, false) {
		t.Error("below minSteps must return false")
	}
	if routing.ShouldCheckMidTask(6, 0, 1, 0, 6, 2, 6, 2, false) {
		t.Error("below minCalls must return false")
	}
	if routing.ShouldCheckMidTask(10, 6, 3, 2, 6, 2, 6, 2, false) {
		t.Error("below both intervalSteps and intervalCalls must return false when not from watchdog")
	}
	if !routing.ShouldCheckMidTask(10, 6, 4, 2, 6, 2, 6, 2, false) {
		t.Error("reaching intervalCalls must allow check")
	}
	if !routing.ShouldCheckMidTask(10, 6, 3, 2, 6, 2, 6, 2, true) {
		t.Error("watchdog trigger bypasses local inter-check throttle once warmup met")
	}

	if rep, unsafe := routing.ClassifySessionInterruptSafety(true, false, 0, "RUNNING"); !rep || !unsafe {
		t.Errorf("reportingWork must return (true, true), got (%t, %t)", rep, unsafe)
	}
	if rep, unsafe := routing.ClassifySessionInterruptSafety(false, true, 0, "RUNNING"); rep || !unsafe {
		t.Errorf("activeMutatingTool must return (false, true), got (%t, %t)", rep, unsafe)
	}
	if rep, unsafe := routing.ClassifySessionInterruptSafety(false, false, 1, "RUNNING"); rep || !unsafe {
		t.Errorf("waitingStepCount>0 must return (false, true), got (%t, %t)", rep, unsafe)
	}
	if rep, unsafe := routing.ClassifySessionInterruptSafety(false, false, 0, "cascade_waiting_for_user"); rep || !unsafe {
		t.Errorf("WAITING status must return (false, true), got (%t, %t)", rep, unsafe)
	}
	if rep, unsafe := routing.ClassifySessionInterruptSafety(false, false, 0, "CASCADE_RUN_STATUS_RUNNING"); rep || unsafe {
		t.Errorf("safe running step must return (false, false), got (%t, %t)", rep, unsafe)
	}
	if rep, unsafe := routing.ClassifySessionInterruptSafetyWithPlanner(false, false, true, 0, "CASCADE_RUN_STATUS_RUNNING"); rep || !unsafe {
		t.Errorf("activePlanner must return (false, true), got (%t, %t)", rep, unsafe)
	}
	if rep, unsafe := routing.ClassifySessionInterruptSafetyWithPlanner(true, false, true, 0, "RUNNING"); !rep || !unsafe {
		t.Errorf("reportingWork with activePlanner must return (true, true), got (%t, %t)", rep, unsafe)
	}
	if rep, unsafe := routing.ClassifySessionInterruptSafetyWithPlanner(false, false, false, 0, "CASCADE_RUN_STATUS_RUNNING"); rep || unsafe {
		t.Errorf("inactive planner and safe running step must return (false, false), got (%t, %t)", rep, unsafe)
	}

	if next, changed := routing.ClampDDPPrior(2, +1); next != 2 || changed {
		t.Errorf("ClampDDPPrior(2,+1) = (%d,%t), want (2,false)", next, changed)
	}
	if next, changed := routing.ClampDDPPrior(-2, -1); next != -2 || changed {
		t.Errorf("ClampDDPPrior(-2,-1) = (%d,%t), want (-2,false)", next, changed)
	}
	if next, changed := routing.ClampDDPPrior(0, +1); next != 1 || !changed {
		t.Errorf("ClampDDPPrior(0,+1) = (%d,%t), want (1,true)", next, changed)
	}

	if routing.ShouldEmitGraphSplitHint(1, 0, 4, 2) {
		t.Error("single churn without prior switch must not emit split hint")
	}
	if !routing.ShouldEmitGraphSplitHint(1, 1, 4, 2) {
		t.Error("single churn with prior switch + 4 paths + 2 errors should emit split hint")
	}
	if !routing.ShouldEmitGraphSplitHint(2, 0, 4, 2) {
		t.Error("two churn checks + 4 paths + 2 errors should emit split hint")
	}
	if routing.ShouldEmitGraphSplitHint(2, 1, 3, 2) {
		t.Error("fewer than 4 owned paths must not emit split hint")
	}
}
