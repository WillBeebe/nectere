package decisions

import (
	"fmt"
	"strconv"
	"strings"
)

// TaskStartRouterInput summarizes a swarm task at dispatch time for initial
// model and thinking-level profile routing (HookTaskStartRouter).
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type TaskStartRouterInput struct {
	SwarmID              string
	TaskName             string
	Purpose              string
	AcceptanceCriteria   string
	Role                 string
	DefaultModel         string
	ExperimentCategory   string // CategoryThinkingEffort | CategoryModelTier
	CheckpointGroup      string // pro | opus | next-tier (or active profile checkpoint)
	CostTier             string // trivial | standard | complex | critical
	UpstreamContext      string
	OwnedPaths           []string
	ReadPaths            []string
	DependsOn            []string
	BudgetRemainingPct   float64
	Generation           uint64
	GraphDifficultyPrior int // Autonomous kernel DDP prior in [-2, +2]
	DownstreamCount      int
	MaxInputBytes        int
	ReadOnly             bool
}

// BuildTaskStartRouterPrompt builds the contrastive task_start_router decision request.
// Primary question: start_profile (Choice).
// Secondary questions: expect_mid_task_taper (Noul), initial_difficulty (Score 0..4).
func BuildTaskStartRouterPrompt(in TaskStartRouterInput) PromptSpec {
	var genStr string
	if in.Generation > 0 {
		genStr = strconv.FormatUint(in.Generation, 10)
	}
	var downstreamStr string
	if in.DownstreamCount > 0 {
		downstreamStr = strconv.Itoa(in.DownstreamCount)
	}
	var budgetStr string
	if in.BudgetRemainingPct > 0 {
		budgetStr = fmt.Sprintf("%.1f%%", in.BudgetRemainingPct)
	}

	compact, digest := buildCompactInput(HookTaskStartRouter, in.MaxInputBytes, []promptField{
		{Key: "swarm_id", Value: in.SwarmID, Limit: 96},
		{Key: "task_name", Value: in.TaskName, Limit: 120},
		{Key: "role", Value: in.Role, Limit: 64},
		{Key: "default_model", Value: in.DefaultModel, Limit: 96},
		{Key: "experiment_category", Value: in.ExperimentCategory, Limit: 48},
		{Key: "checkpoint_group", Value: in.CheckpointGroup, Limit: 48},
		{Key: "cost_tier", Value: in.CostTier, Limit: 32},
		{Key: "ddp_prior", Value: fmt.Sprintf("%+d", in.GraphDifficultyPrior), Limit: 16},
		{Key: "generation", Value: genStr, Limit: 24},
		{Key: "downstream_dependents", Value: downstreamStr, Limit: 24},
		{Key: "budget_remaining", Value: budgetStr, Limit: 24},
		{Key: "read_only", Value: strconv.FormatBool(in.ReadOnly), Limit: 16},
		{Key: "owned_paths", Value: strings.Join(in.OwnedPaths, ", "), Limit: 400},
		{Key: "read_paths", Value: strings.Join(in.ReadPaths, ", "), Limit: 300},
		{Key: "depends_on", Value: strings.Join(in.DependsOn, ", "), Limit: 256},
		{Key: "purpose", Value: in.Purpose, Limit: 1100},
		{Key: "acceptance_criteria", Value: in.AcceptanceCriteria, Limit: 900},
		{Key: "upstream_context", Value: in.UpstreamContext, Limit: 700},
	})

	questions := map[string]Question{
		"start_profile": choiceQ(
			"Which initial intelligence/thinking profile should this task start with?",
			map[string]string{
				"frontier_heavy":  "Deep architectural design, cross-package concurrency/race invariants, cryptographic/consensus protocol work, ambiguous root-cause debugging, or high positive DDP difficulty prior (+2); warrants maximum thinking/model headroom at start; NOT routine single-file edits or read-only lookups.",
				"reasoning_high":  "Multi-file module implementation, non-trivial state or API contract design, or rework generation after witness dissent requiring deliberate reasoning before coding; NOT open-ended frontier invention and NOT mechanical boilerplate.",
				"fast_standard":   "Well-specified single-package implementation, targeted unit tests, straightforward wiring/plumbing, or negative DDP prior where contracts are already settled; fits standard/medium tier without heavy upfront thinking; NOT subtle race/security design or trivial read-only lookup.",
				"lite_mechanical": "Atomic read-only search, status/lint verification, trivial config/typo tweak, or strictly mechanical 1-2 file edit with zero design ambiguity; fits low thinking or lite tier; NOT multi-file logic, complex debugging, or critical invariant mutation.",
			},
			[]string{"frontier_heavy", "reasoning_high", "fast_standard", "lite_mechanical"},
			false,
		),
		"expect_mid_task_taper": noulQ(
			"Is this task likely to benefit from mid-task tapering (starting stronger for planning/diagnosis, then stepping down once remaining work is mechanical)?",
			"True if the task combines an upfront architecture, root-cause diagnosis, or cross-file planning phase followed by straightforward edits, tests, or reporting.",
			"False if the task is uniformly trivial/mechanical from start to finish (no heavy start needed) OR uniformly high-stakes/hard throughout where mid-flight tapering risks missed invariants.",
		),
		"initial_difficulty": scoreQ(
			"Rate initial task difficulty at dispatch from 0 (trivial) to 4 (frontier).",
			"Trivial: read-only lookup, formatting, or deterministic 1-file mechanical edit.",
			"Routine: bounded single-file implementation or straightforward test addition with explicit contract.",
			"Moderate: multi-file module work or integration with clear API contract and standard tests.",
			"Hard: cross-module state/concurrency logic, non-trivial debugging, or rework after blocking dissent.",
			"Frontier: novel architecture, cryptographic/consensus invariants, or high-blast-radius design under ambiguity.",
		),
	}

	return makePromptSpec(
		HookTaskStartRouter,
		"start_profile",
		compact,
		digest,
		questions,
		[]string{"start_profile", "expect_mid_task_taper", "initial_difficulty"},
	)
}

// ModelTaperInput summarizes mid-task execution progress and live Antigravity LS
// session state for safe-step model/thinking-level tapering (HookModelTaper).
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type ModelTaperInput struct {
	SwarmID              string
	TaskName             string
	Purpose              string
	AcceptanceCriteria   string
	CurrentModel         string
	CurrentModelLabel    string
	ExperimentCategory   string // CategoryThinkingEffort | CategoryModelTier
	CheckpointGroup      string // pro | opus | next-tier (or active profile checkpoint)
	Strategy             string // auto | thinking_only | model_tier | start_only
	PhaseSummary         string
	RecentErrors         string
	OwnedPaths           []string
	RecentTools          []string
	BudgetRemainingPct   float64
	Generation           uint64
	ElapsedSeconds       int64
	ThinkingTokens       int64
	TotalTokens          int64
	GraphDifficultyPrior int
	ModelCalls           int
	EditCount            int
	TestRunCount         int
	ErrorCount           int
	PriorSwitches        int
	MaxInputBytes        int
	StepCount            uint32
	CanTaperThinking     bool
	CanTaperModel        bool
	CanEscalate          bool
	ReadOnly             bool
}

// BuildModelTaperPrompt builds the contrastive model_taper decision request.
// Primary question: taper_action (Choice).
// Secondary questions: still_hard (Noul), remaining_difficulty (Score 0..4).
func BuildModelTaperPrompt(in ModelTaperInput) PromptSpec {
	var genStr string
	if in.Generation > 0 {
		genStr = strconv.FormatUint(in.Generation, 10)
	}
	var budgetStr string
	if in.BudgetRemainingPct > 0 {
		budgetStr = fmt.Sprintf("%.1f%%", in.BudgetRemainingPct)
	}
	transitions := fmt.Sprintf(
		"taper_thinking=%t, taper_model=%t, escalate=%t",
		in.CanTaperThinking,
		in.CanTaperModel,
		in.CanEscalate,
	)

	compact, digest := buildCompactInput(HookModelTaper, in.MaxInputBytes, []promptField{
		{Key: "swarm_id", Value: in.SwarmID, Limit: 96},
		{Key: "task_name", Value: in.TaskName, Limit: 120},
		{Key: "current_model", Value: in.CurrentModel, Limit: 96},
		{Key: "current_model_label", Value: in.CurrentModelLabel, Limit: 96},
		{Key: "experiment_category", Value: in.ExperimentCategory, Limit: 48},
		{Key: "checkpoint_group", Value: in.CheckpointGroup, Limit: 48},
		{Key: "strategy", Value: in.Strategy, Limit: 32},
		{Key: "allowed_transitions", Value: transitions, Limit: 96},
		{Key: "ddp_prior", Value: fmt.Sprintf("%+d", in.GraphDifficultyPrior), Limit: 16},
		{Key: "generation", Value: genStr, Limit: 24},
		{Key: "read_only", Value: strconv.FormatBool(in.ReadOnly), Limit: 16},
		{Key: "step_count", Value: strconv.FormatUint(uint64(in.StepCount), 10), Limit: 24},
		{Key: "model_calls", Value: strconv.Itoa(in.ModelCalls), Limit: 24},
		{Key: "edits_tests_errors", Value: fmt.Sprintf("edits=%d tests=%d errors=%d", in.EditCount, in.TestRunCount, in.ErrorCount), Limit: 64},
		{Key: "prior_switches", Value: strconv.Itoa(in.PriorSwitches), Limit: 24},
		{Key: "elapsed_seconds", Value: strconv.FormatInt(in.ElapsedSeconds, 10), Limit: 24},
		{Key: "tokens", Value: fmt.Sprintf("thinking=%d total=%d", in.ThinkingTokens, in.TotalTokens), Limit: 64},
		{Key: "budget_remaining", Value: budgetStr, Limit: 24},
		{Key: "owned_paths", Value: strings.Join(in.OwnedPaths, ", "), Limit: 320},
		{Key: "recent_tools", Value: strings.Join(in.RecentTools, ", "), Limit: 256},
		{Key: "purpose", Value: in.Purpose, Limit: 700},
		{Key: "acceptance_criteria", Value: in.AcceptanceCriteria, Limit: 600},
		{Key: "phase_summary", Value: in.PhaseSummary, Limit: 1000},
		{Key: "recent_errors", Value: in.RecentErrors, Limit: 700},
	})

	questions := map[string]Question{
		"taper_action": choiceQ(
			"At this safe step boundary, which mid-task model or thinking-level action should apply?",
			map[string]string{
				"keep":           "Worker is actively solving core design, concurrency, or root-cause reasoning at the right capability tier, OR nearly done reporting where switching adds interrupt overhead without net savings; NOT already in mechanical tail work and NOT stuck/failing.",
				"taper_thinking": "Architecture/diagnosis is settled (edits and tests progressing cleanly with low errors) in a thinking_effort experiment where stepping down thinking budget within the SAME model checkpoint cuts thinking tokens without losing fidelity; NOT when errors are rising and NEVER for model_tier-only experiments.",
				"taper_model":    "Core reasoning is settled and remaining steps are mechanical edits, boilerplate, or test/report wrap-up in a model_tier experiment where stepping down model tier (e.g. pro-next to flash-next) preserves quality while cutting cost and latency; NOT when hard bugs remain and NEVER for thinking_effort-only experiments.",
				"escalate":       "Worker is looping on repeated tool/test failures, encountering unexpected cross-file race or invariant complexity, or stalled at an under-powered rung where upgrading thinking level or model tier is required to unblock; NOT normal steady progress.",
			},
			[]string{"keep", "taper_thinking", "taper_model", "escalate"},
			false,
		),
		"still_hard": noulQ(
			"Does the remaining work on this task still require high-reasoning or deep-thinking effort?",
			"True if core root cause is unresolved, tricky concurrency/protocol/state design remains, or test failures expose non-trivial bugs.",
			"False if architecture and edits are settled and only routine implementation, test verification, or work report formatting remains.",
		),
		"remaining_difficulty": scoreQ(
			"Rate the difficulty of remaining work from 0 (wrap-up only) to 4 (critical/stalled).",
			"Wrap-up: core work finished; only final test confirmation or work report submission remains.",
			"Mechanical: concrete design settled; remaining edits and tests are straightforward.",
			"Moderate: bounded implementation or minor test fixes still in progress.",
			"Hard: unresolved bugs, tricky cross-file integration, or subtle race/edge-case reasoning active.",
			"Critical or stalled: stuck on deep architectural/invariant flaw or repeated failures needing escalation.",
		),
	}

	return makePromptSpec(
		HookModelTaper,
		"taper_action",
		compact,
		digest,
		questions,
		[]string{"taper_action", "still_hard", "remaining_difficulty"},
	)
}
