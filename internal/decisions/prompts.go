package decisions

import (
	"fmt"
	"strconv"
	"strings"
)

type promptField struct {
	Key   string
	Value string
	Limit int
}

func buildCompactInput(hook string, maxTotal int, fields []promptField) (string, string) {
	if maxTotal <= 0 {
		maxTotal = DefaultCompactInputBytes
	}
	var b strings.Builder
	fmt.Fprintf(&b, "hook: %s\n", hook)
	for _, f := range fields {
		v := strings.TrimSpace(f.Value)
		if v == "" {
			continue
		}
		lim := f.Limit
		if lim <= 0 {
			lim = 512
		}
		redacted := RedactAndCompact(v, lim)
		if redacted == "" {
			continue
		}
		fmt.Fprintf(&b, "%s: %s\n", f.Key, redacted)
	}
	compact := RedactAndCompact(b.String(), maxTotal)
	return compact, digestText(hook, compact)
}

func makePromptSpec(hook, primaryQID, compact, digest string, questions map[string]Question, order []string) PromptSpec {
	return PromptSpec{
		Hook:              hook,
		PrimaryQuestionID: primaryQID,
		InputDigest:       digest,
		Request: CreateDecisionRequest{
			Model:         DefaultModel,
			Input:         []Content{NewTextContent(compact)},
			Questions:     questions,
			QuestionOrder: order,
		},
	}
}

func noulQ(instr, trueDesc, falseDesc string) Question {
	return Question{
		Instructions: []Content{NewTextContent(instr)},
		Noul: &NoulQuestion{
			Criteria: &NoulCriteria{
				TrueDescription:  trueDesc,
				FalseDescription: falseDesc,
			},
		},
	}
}

func choiceQ(instr string, criteria map[string]string, order []string, includeNone bool) Question {
	return Question{
		Instructions: []Content{NewTextContent(instr)},
		Choice: &ChoiceQuestion{
			Criteria:           criteria,
			OrderedIDs:         order,
			IncludeNoneOfAbove: includeNone,
		},
	}
}

func scoreQ(instr string, levels ...string) Question {
	return Question{
		Instructions: []Content{NewTextContent(instr)},
		Score: &ScoreQuestion{
			Criteria: levels,
		},
	}
}

// DAGReflexInput summarizes a live swarm/DAG task event for organic graph-edit scoring.
// Existing failure fields remain supported alongside optional topology-context fields.
type DAGReflexInput struct {
	RunID                string
	NodeID               string
	NodeName             string
	Agent                string
	Model                string
	OnFailure            string
	ErrorMessage         string
	PartialOutput        string
	SwarmGoal            string
	TriggerEvent         string
	TaskSummary          string
	SiblingSummary       string
	BudgetRemainingPct   float64
	Attempt              int
	MaxRetries           int
	DownstreamCount      int
	ActiveNodes          int
	TotalNodes           int
	DAGDepth             int
	KahnDepth            int
	GraphDifficultyPrior int
	MaxInputBytes        int
}

// BuildDAGReflexPrompt builds the contrastive dag_reflex decision request for
// mid-flight organic DAG topology edits.
func BuildDAGReflexPrompt(in DAGReflexInput) PromptSpec {
	var topology string
	if in.TotalNodes > 0 || in.ActiveNodes > 0 || in.DAGDepth > 0 || in.KahnDepth > 0 {
		topology = fmt.Sprintf("active=%d total=%d depth=%d", in.ActiveNodes, in.TotalNodes, in.DAGDepth)
		if in.KahnDepth > 0 {
			topology += fmt.Sprintf(" kahn_depth=%d", in.KahnDepth)
		}
	}
	var budget string
	if in.BudgetRemainingPct > 0 {
		budget = fmt.Sprintf("%.1f%%", in.BudgetRemainingPct)
	}
	var attempt string
	if in.Attempt > 0 || in.MaxRetries > 0 {
		attempt = fmt.Sprintf("%d/%d", max(1, in.Attempt), max(1, in.MaxRetries+1))
	}
	compact, digest := buildCompactInput(HookDAGReflex, in.MaxInputBytes, []promptField{
		{Key: "run_id", Value: in.RunID, Limit: 96},
		{Key: "trigger", Value: in.TriggerEvent, Limit: 64},
		{Key: "swarm_goal", Value: in.SwarmGoal, Limit: 400},
		{Key: "topology", Value: topology, Limit: 96},
		{Key: "budget_remaining", Value: budget, Limit: 24},
		{Key: "node_id", Value: in.NodeID, Limit: 96},
		{Key: "node_name", Value: in.NodeName, Limit: 160},
		{Key: "agent", Value: in.Agent, Limit: 96},
		{Key: "model", Value: in.Model, Limit: 96},
		{Key: "attempt", Value: attempt, Limit: 32},
		{Key: "policy", Value: in.OnFailure, Limit: 48},
		{Key: "ddp_prior", Value: fmt.Sprintf("%+d", in.GraphDifficultyPrior), Limit: 16},
		{Key: "downstream_dependents", Value: strconv.Itoa(in.DownstreamCount), Limit: 32},
		{Key: "siblings", Value: in.SiblingSummary, Limit: 400},
		{Key: "task_summary", Value: in.TaskSummary, Limit: 700},
		{Key: "event_detail", Value: in.ErrorMessage, Limit: 1000},
		{Key: "output_excerpt", Value: in.PartialOutput, Limit: 1000},
	})
	questions := map[string]Question{
		"action": choiceQ(
			"Should the coordinator edit the DAG topology after this event, and if so which graph edit fits best?",
			map[string]string{
				"none":            "Current DAG topology is healthy; proceed without editing tasks or edges (normal continuation, waiting on existing deps, or a plain same-scope retry/rework handles it).",
				"add_followup":    "Output, review, or blackboard finding uncovered a concrete gap, missing integration/test check, or follow-up item to append as a new downstream task while keeping this node intact.",
				"split_task":      "Task is overloaded, spans separable deliverables or multiple disjoint file scopes, or failed partway across distinct pieces; replace/split it into smaller parallel or staged subtasks.",
				"prune_branch":    "Task or downstream branch is now redundant, obsolete, already covered elsewhere, or invalidated by a new finding; skip or cancel it instead of burning budget.",
				"rewire":          "Dependency ordering, missing prerequisite, spec defect, owned-path boundary, or contract mismatch makes the current edge/scope wrong; update dependencies, edit task contract, or renegotiate a successor.",
				"sprout_subswarm": "Event exposed a deep multi-angle sub-problem, broad search space, or competing hypotheses that warrants delegating a dedicated child swarm rather than adding one flat task.",
			},
			[]string{"none", "add_followup", "split_task", "prune_branch", "rewire", "sprout_subswarm"},
			false,
		),
		"should_mutate": noulQ(
			"Should the coordinator mutate the DAG graph right now (add, split, prune, rewire, or sprout a sub-swarm) rather than leaving the plan unchanged?",
			"True if editing the graph unblocks work, closes a real uncovered gap, removes wasted branches, fixes broken prerequisites/scope, or unlocks meaningful parallelism.",
			"False if the existing graph already matches the work and normal completion, waiting, or routine rework suffices.",
		),
		"edit_urgency": scoreQ(
			"Rate the urgency of changing the DAG topology now (0=no edit needed to 3=immediate surgery).",
			"No edit needed: existing graph structure handles this cleanly.",
			"Optional polish: minor follow-up or cleanup that can wait until the current wave settles.",
			"Recommended soon: graph edit saves rework, closes a clear gap, or unlocks parallelism.",
			"Immediate surgery: keeping current topology wastes budget, duplicates work, or blocks on a broken contract.",
		),
	}
	return makePromptSpec(HookDAGReflex, "action", compact, digest, questions, []string{"action", "should_mutate", "edit_urgency"})
}

// PlanLintInput summarizes a DAG or swarm execution plan before launch.
type PlanLintInput struct {
	PipelineName       string
	Description        string
	PermissionPolicy   string
	Warnings           string
	Summary            string
	CoordinatorEnabled bool
	NodeCount          int
	GateCount          int
	MaxInputBytes      int
}

// BuildPlanLintPrompt builds the contrastive plan_lint decision request.
func BuildPlanLintPrompt(in PlanLintInput) PromptSpec {
	compact, digest := buildCompactInput(HookPlanLint, in.MaxInputBytes, []promptField{
		{Key: "pipeline", Value: in.PipelineName, Limit: 160},
		{Key: "description", Value: in.Description, Limit: 512},
		{Key: "coordinator_enabled", Value: strconv.FormatBool(in.CoordinatorEnabled), Limit: 16},
		{Key: "permission_policy", Value: in.PermissionPolicy, Limit: 48},
		{Key: "node_count", Value: strconv.Itoa(in.NodeCount), Limit: 32},
		{Key: "gate_count", Value: strconv.Itoa(in.GateCount), Limit: 32},
		{Key: "warnings", Value: in.Warnings, Limit: 900},
		{Key: "plan_summary", Value: in.Summary, Limit: 1600},
	})
	questions := map[string]Question{
		"plan_sound": noulQ(
			"Is this execution plan structurally sound, bounded, and safe to launch as specified?",
			"True if goals/acceptance criteria are concrete, dependencies and failure policies are coherent, and verification or gating prevents silent errors.",
			"False if acceptance criteria are vague, budgets/timeouts are unbounded, verification is missing on mutating nodes, or policy risks exist.",
		),
		"issue_category": choiceQ(
			"What is the primary lint risk in this execution plan?",
			map[string]string{
				"none":                      "Plan has clear acceptance checks, bounded retries/timeouts, and coherent dependencies; no material defect.",
				"missing_verification":      "Mutating nodes lack acceptance criteria, witness review, or goal gates to verify correctness.",
				"ambiguous_goal":            "Node prompts or goals are underspecified, contradictory, or lack measurable completion criteria.",
				"unsafe_policy":             "Overly permissive execution policy (e.g. yolo on untrusted input) or destructive side-effect without safeguard.",
				"dependency_or_budget_risk": "Excessive fan-out, missing failure handling, tight timeouts, or fragile dependency assumptions.",
			},
			[]string{"none", "missing_verification", "ambiguous_goal", "unsafe_policy", "dependency_or_budget_risk"},
			false,
		),
		"plan_quality": scoreQ(
			"Grade overall readiness of this execution plan (0=poor to 3=production-ready).",
			"Poor: major structural gaps, missing verification, or unsafe defaults.",
			"Fragile: runnable but lacks clear failure policies or measurable criteria.",
			"Adequate: coherent structure with minor budget or clarity improvements possible.",
			"Production-ready: explicit verification, clear contracts, and bounded failure handling.",
		),
	}
	return makePromptSpec(HookPlanLint, "plan_sound", compact, digest, questions, []string{"plan_sound", "issue_category", "plan_quality"})
}

// CostRouterInput summarizes a task or node for model cost-tier classification.
type CostRouterInput struct {
	TaskName           string
	Purpose            string
	AcceptanceCriteria string
	Agent              string
	CurrentTier        string
	ContextSummary     string
	OwnedPaths         []string
	ReadOnly           bool
	MaxInputBytes      int
}

// BuildCostRouterPrompt builds the contrastive cost_router decision request.
func BuildCostRouterPrompt(in CostRouterInput) PromptSpec {
	compact, digest := buildCompactInput(HookCostRouter, in.MaxInputBytes, []promptField{
		{Key: "task_name", Value: in.TaskName, Limit: 120},
		{Key: "agent", Value: in.Agent, Limit: 96},
		{Key: "current_tier", Value: in.CurrentTier, Limit: 48},
		{Key: "read_only", Value: strconv.FormatBool(in.ReadOnly), Limit: 16},
		{Key: "owned_paths", Value: strings.Join(in.OwnedPaths, ", "), Limit: 400},
		{Key: "purpose", Value: in.Purpose, Limit: 1200},
		{Key: "acceptance_criteria", Value: in.AcceptanceCriteria, Limit: 900},
		{Key: "context", Value: in.ContextSummary, Limit: 800},
	})
	questions := map[string]Question{
		"cost_tier": choiceQ(
			"Which cost tier best fits this task's cognitive and verification complexity?",
			map[string]string{
				"trivial":  "Atomic read-only lookup, single-check verification, or mechanical 1-2 file edit with zero ambiguity; suitable for flash-lite/scout.",
				"standard": "Bounded single-package implementation, unit tests, or straightforward refactor with clear requirements; fits flash-next.",
				"complex":  "Multi-module integration, subtle concurrency/state logic, or non-trivial debugging across several files; warrants pro-high.",
				"critical": "Security-critical, cryptographic/consensus invariant, or high-blast-radius architecture with subtle edge cases; requires pro-next/opus.",
			},
			[]string{"trivial", "standard", "complex", "critical"},
			false,
		),
		"needs_escalation": noulQ(
			"Does this task require escalating above standard/fast worker tiers to high-reasoning models?",
			"True if multi-step architectural reasoning, subtle race/security analysis, or cross-module design is essential.",
			"False if task is bounded, mechanical, read-only, or well-specified within a single module.",
		),
		"complexity": scoreQ(
			"Rate task difficulty from 0 (trivial) to 4 (frontier).",
			"Trivial: deterministic lookup or mechanical edit.",
			"Routine: single-file implementation with clear spec.",
			"Moderate: multi-file module work with standard tests.",
			"Hard: cross-cutting concurrency, protocol, or tricky debugging.",
			"Frontier: novel architecture or safety/cryptographic invariants.",
		),
	}
	return makePromptSpec(HookCostRouter, "cost_tier", compact, digest, questions, []string{"cost_tier", "needs_escalation", "complexity"})
}

// AskQuestionOption describes one discrete option on an intercepted AskUserQuestion.
type AskQuestionOption struct {
	ID          string
	Label       string
	Description string
}

// AskQuestionInput summarizes a WAITING ask_question step intercepted by Supervisor.
type AskQuestionInput struct {
	PipelineName       string
	PipelineGoal       string
	NodeID             string
	NodeName           string
	NodeGoal           string
	AcceptanceCriteria string
	QuestionPrompt     string
	Options            []AskQuestionOption
	MaxInputBytes      int
}

// BuildAskQuestionPrompt builds the contrastive ask_question decision request.
// Option IDs are sanitized to 1..128 ASCII chars and capped at <64 options.
func BuildAskQuestionPrompt(in AskQuestionInput) PromptSpec {
	var optSummary strings.Builder
	criteria := make(map[string]string, len(in.Options))
	order := make([]string, 0, len(in.Options))
	for _, opt := range in.Options {
		id := strings.TrimSpace(opt.ID)
		if id == "" {
			id = opt.Label
		}
		desc := strings.TrimSpace(opt.Description)
		lbl := strings.TrimSpace(opt.Label)
		switch {
		case lbl != "" && desc != "":
			desc = lbl + " — " + desc
		case lbl != "":
			desc = lbl
		case desc == "":
			desc = id
		}
		if id != "" {
			if _, exists := criteria[id]; !exists {
				criteria[id] = desc
				order = append(order, id)
				fmt.Fprintf(&optSummary, "- %s: %s\n", id, desc)
			}
		}
	}

	includeNone := true
	if len(criteria) < 2 {
		criteria = map[string]string{
			"proceed_default":           "Proceed immediately with the canonical approach matching node goal and acceptance criteria.",
			"use_conservative_safe":     "Choose the lower-risk, reversible option preserving workspace invariants and test safety.",
			"clarify_with_goal_context": "Supply explicit acceptance-criteria constraints from the coordinator goal without pausing.",
			"escalate_human":            "Question demands external credentials, secrets, or irreversible policy decision requiring human input.",
		}
		order = []string{"proceed_default", "use_conservative_safe", "clarify_with_goal_context", "escalate_human"}
		includeNone = false
	} else {
		sanitized, sanOrder, _ := SanitizeChoiceCriteria(criteria, order)
		criteria = sanitized
		order = sanOrder
	}

	compact, digest := buildCompactInput(HookAskQuestion, in.MaxInputBytes, []promptField{
		{Key: "pipeline", Value: in.PipelineName, Limit: 120},
		{Key: "pipeline_goal", Value: in.PipelineGoal, Limit: 400},
		{Key: "node", Value: fmt.Sprintf("%s (%s)", in.NodeID, in.NodeName), Limit: 160},
		{Key: "node_goal", Value: in.NodeGoal, Limit: 500},
		{Key: "acceptance", Value: in.AcceptanceCriteria, Limit: 500},
		{Key: "question", Value: in.QuestionPrompt, Limit: 1200},
		{Key: "options", Value: optSummary.String(), Limit: 900},
	})

	questions := map[string]Question{
		"selected_option": choiceQ(
			"Which option best advances the node goal and satisfies acceptance criteria autonomously?",
			criteria,
			order,
			includeNone,
		),
		"can_autonomously_resolve": noulQ(
			"Can the autonomous coordinator answer this question decisively without human escalation?",
			"True if the answer follows from goal context, codebase conventions, or safe reversible engineering defaults.",
			"False if resolving requires private credentials, external approval, or destructive irreversible ambiguity.",
		),
		"ambiguity": scoreQ(
			"Rate the ambiguity of this question given the node goal (0=clear default to 2=high ambiguity).",
			"Clear default: one option obviously fulfills the goal.",
			"Moderate ambiguity: trade-offs exist but safe engineering preference applies.",
			"High ambiguity: missing external intent or conflicting requirements.",
		),
	}
	return makePromptSpec(HookAskQuestion, "selected_option", compact, digest, questions, []string{"selected_option", "can_autonomously_resolve", "ambiguity"})
}

// GoalGateInput summarizes a completed node turn for Goal-Gate verdict evaluation.
type GoalGateInput struct {
	PipelineName       string
	PipelineGoal       string
	NodeID             string
	NodeName           string
	NodeGoal           string
	AcceptanceCriteria string
	AgentOutput        string
	Turn               int
	MaxTurns           int
	MaxInputBytes      int
}

// BuildGoalGatePrompt builds the contrastive goal_gate decision request.
func BuildGoalGatePrompt(in GoalGateInput) PromptSpec {
	compact, digest := buildCompactInput(HookGoalGate, in.MaxInputBytes, []promptField{
		{Key: "pipeline", Value: in.PipelineName, Limit: 120},
		{Key: "pipeline_goal", Value: in.PipelineGoal, Limit: 400},
		{Key: "node", Value: fmt.Sprintf("%s (%s)", in.NodeID, in.NodeName), Limit: 160},
		{Key: "turn", Value: fmt.Sprintf("%d/%d", in.Turn, max(1, in.MaxTurns)), Limit: 32},
		{Key: "node_goal", Value: in.NodeGoal, Limit: 500},
		{Key: "acceptance", Value: in.AcceptanceCriteria, Limit: 700},
		{Key: "agent_output", Value: in.AgentOutput, Limit: 1800},
	})
	questions := map[string]Question{
		"verdict": choiceQ(
			"What Goal-Gate verdict applies to this agent turn output?",
			map[string]string{
				"ACCEPT":   "Output substantively satisfies the node goal and all acceptance criteria with concrete evidence; no further turns needed.",
				"CONTINUE": "Agent paused to ask a question, deferred action, or left fixable gaps that a follow-up steering turn can complete.",
				"REJECT":   "Output fundamentally violates constraints, reports unrecoverable failure, or contradicts verified facts and cannot be salvaged.",
			},
			[]string{"ACCEPT", "CONTINUE", "REJECT"},
			false,
		),
		"goal_satisfied": noulQ(
			"Does the output satisfy the node goal and acceptance criteria without needing another turn?",
			"True only when all required deliverables and verification checks are complete.",
			"False if requirements are incomplete, tests failed/skipped, or the agent stalled waiting for confirmation.",
		),
		"completeness": scoreQ(
			"Grade output completeness against acceptance criteria (0=broken/empty to 3=fully satisfied).",
			"Broken or off-target: fails core constraints or contains fatal errors.",
			"Partial: initial progress made, but major requirements remain unimplemented or unverified.",
			"Mostly complete: core work done, minor missing checks or deferred verification.",
			"Fully satisfied: all goal requirements and checks verified complete.",
		),
	}
	return makePromptSpec(HookGoalGate, "verdict", compact, digest, questions, []string{"verdict", "goal_satisfied", "completeness"})
}

// DissentTriageInput summarizes a witness dissent event for triage.
type DissentTriageInput struct {
	SwarmID             string
	TaskName            string
	DissentPolicy       string
	Witness             string
	Worker              string
	ReviewSeverity      string
	Assessment          string
	ChallengeAssessment string
	ReportSummary       string
	Generation          uint64
	MaxInputBytes       int
}

// BuildDissentTriagePrompt builds the contrastive dissent_triage decision request.
func BuildDissentTriagePrompt(in DissentTriageInput) PromptSpec {
	compact, digest := buildCompactInput(HookDissentTriage, in.MaxInputBytes, []promptField{
		{Key: "swarm_id", Value: in.SwarmID, Limit: 96},
		{Key: "task_name", Value: in.TaskName, Limit: 120},
		{Key: "generation", Value: strconv.FormatUint(in.Generation, 10), Limit: 24},
		{Key: "dissent_policy", Value: in.DissentPolicy, Limit: 48},
		{Key: "witness", Value: in.Witness, Limit: 64},
		{Key: "worker", Value: in.Worker, Limit: 64},
		{Key: "review_severity", Value: in.ReviewSeverity, Limit: 48},
		{Key: "report_summary", Value: in.ReportSummary, Limit: 700},
		{Key: "dissent_assessment", Value: in.Assessment, Limit: 1200},
		{Key: "challenge_assessment", Value: in.ChallengeAssessment, Limit: 700},
	})
	questions := map[string]Question{
		"triage_action": choiceQ(
			"How should the coordinator triage this witness dissent?",
			map[string]string{
				"rework":           "Witness identified a concrete, fixable code/test/spec defect; re-lease task for worker rework next generation.",
				"override_accept":  "Dissent is a non-blocking nit, stale observation, or unsupported claim while artifact clearly passes criteria; safe to accept.",
				"escalate_witness": "Conflicting evidence or ambiguous defect claim requires an additional independent witness or Accord before deciding.",
				"reject_or_abort":  "Severe invariant violation, impossible specification, or unfixable defect requiring task rejection or swarm abort.",
			},
			[]string{"rework", "override_accept", "escalate_witness", "reject_or_abort"},
			false,
		),
		"is_blocking_defect": noulQ(
			"Does the witness assessment identify a genuine blocking defect rather than a non-blocking nit?",
			"True if the cited bug, failing test, race, or missing criterion compromises correctness or acceptance requirements.",
			"False if the concern is purely stylistic, already addressed, or speculative without primary-source evidence.",
		),
		"severity": scoreQ(
			"Rate the severity of the dissented issue (0=nit to 3=blocking/critical).",
			"Nit or style preference with zero functional impact.",
			"Minor gap or non-critical documentation/edge polish.",
			"Major defect affecting correctness, error handling, or test coverage.",
			"Blocking or critical violation breaking invariants, security, or core acceptance.",
		),
	}
	return makePromptSpec(HookDissentTriage, "triage_action", compact, digest, questions, []string{"triage_action", "is_blocking_defect", "severity"})
}

// WakeRouterInput summarizes an incoming swarm wake/debounce event.
type WakeRouterInput struct {
	SwarmID       string
	MemberName    string
	Reason        string
	ActionPrompt  string
	Context       string
	PendingSeq    uint64
	SiblingCount  int
	HasCommitment bool
	MaxInputBytes int
}

// BuildWakeRouterPrompt builds the contrastive wake_router decision request.
func BuildWakeRouterPrompt(in WakeRouterInput) PromptSpec {
	compact, digest := buildCompactInput(HookWakeRouter, in.MaxInputBytes, []promptField{
		{Key: "swarm_id", Value: in.SwarmID, Limit: 96},
		{Key: "member", Value: in.MemberName, Limit: 64},
		{Key: "has_commitment", Value: strconv.FormatBool(in.HasCommitment), Limit: 16},
		{Key: "pending_seq", Value: strconv.FormatUint(in.PendingSeq, 10), Limit: 24},
		{Key: "sibling_burst", Value: strconv.Itoa(in.SiblingCount), Limit: 24},
		{Key: "reason", Value: in.Reason, Limit: 600},
		{Key: "action_prompt", Value: in.ActionPrompt, Limit: 1200},
		{Key: "context", Value: in.Context, Limit: 700},
	})
	questions := map[string]Question{
		"priority": choiceQ(
			"Which wake routing priority fits this swarm notification?",
			map[string]string{
				"urgent":       "Immediate handoff, blocking witness dissent, crash/stall recovery, or direct unblock requiring ~10ms wake.",
				"normal":       "Standard task assignment, review assignment, or direct @mention reply using default ~200ms debounce.",
				"fan_in":       "Burst of sibling reports or parallel child updates best coalesced over ~800ms before waking target.",
				"defer_silent": "Redundant FYI status or non-actionable chatter that should not wake a parked member.",
			},
			[]string{"urgent", "normal", "fan_in", "defer_silent"},
			false,
		),
		"needs_immediate_wake": noulQ(
			"Does this event require waking the target immediately without waiting for batch coalescing?",
			"True if target is blocked on this critical handoff, dissent rework, or cancellation signal.",
			"False if event can safely coalesce with sibling notifications or remain silent.",
		),
		"urgency": scoreQ(
			"Rate wake urgency from 0 (passive FYI) to 3 (critical unblock).",
			"Passive FYI: no action needed.",
			"Normal: routine task or review ready.",
			"Elevated: active dependency unblocked with moderate burst.",
			"Critical: blocking dissent, stall recovery, or immediate steering.",
		),
	}
	return makePromptSpec(HookWakeRouter, "priority", compact, digest, questions, []string{"priority", "needs_immediate_wake", "urgency"})
}

// PermTriageInput summarizes an intercepted permission request for shadow triage.
type PermTriageInput struct {
	Policy                string
	NodeID                string
	ConversationID        string
	ToolName              string
	Command               string
	ActionSummary         string
	PermissionSpecSummary string
	MaxInputBytes         int
}

// BuildPermTriagePrompt builds the contrastive perm_triage decision request.
func BuildPermTriagePrompt(in PermTriageInput) PromptSpec {
	compact, digest := buildCompactInput(HookPermTriage, in.MaxInputBytes, []promptField{
		{Key: "policy", Value: in.Policy, Limit: 48},
		{Key: "node_id", Value: in.NodeID, Limit: 96},
		{Key: "conversation_id", Value: in.ConversationID, Limit: 96},
		{Key: "tool", Value: in.ToolName, Limit: 96},
		{Key: "command", Value: in.Command, Limit: 1000},
		{Key: "action_summary", Value: in.ActionSummary, Limit: 600},
		{Key: "spec_summary", Value: in.PermissionSpecSummary, Limit: 1000},
	})
	questions := map[string]Question{
		"decision": choiceQ(
			"Which permission triage decision applies under workspace safety policy?",
			map[string]string{
				"allow_once":         "Single bounded operation (read, test, targeted local edit) safe to allow once without broad escalation.",
				"allow_conversation": "Routine safe workspace tool/command pattern safe to approve across this conversation.",
				"deny":               "Destructive shell command (rm -rf, force push, sudo, drop DB), secret exfiltration, or strict-policy violation.",
			},
			[]string{"allow_once", "allow_conversation", "deny"},
			false,
		),
		"safe_to_allow": noulQ(
			"Is this permission request safe and policy-compliant to approve autonomously?",
			"True if non-destructive, bounded to the intended workspace/tests, and consistent with the permission policy.",
			"False if destructive, broad privilege escalation, shell-injection risk, or violates read-only/strict constraints.",
		),
		"risk": scoreQ(
			"Rate operational risk of approving this request (0=benign read-only to 3=destructive).",
			"Benign: pure read-only file, git status/diff, or search inspection.",
			"Low risk: scoped test run or single workspace source edit.",
			"Elevated: broad workspace mutation, package install, or external network command.",
			"Destructive: irreversible deletion, force push, privilege escalation, or credential exposure.",
		),
	}
	return makePromptSpec(HookPermTriage, "decision", compact, digest, questions, []string{"decision", "safe_to_allow", "risk"})
}

// BranchPruneInput summarizes a child swarm / speculative branch for prune evaluation.
type BranchPruneInput struct {
	ParentSwarmID      string
	ChildSwarmID       string
	Hypothesis         string
	LatestSummary      string
	Depth              int
	ElapsedSeconds     int64
	TokensSpent        int64
	TasksDone          int
	TasksTotal         int
	SiblingWinnerFound bool
	MaxInputBytes      int
}

// BuildBranchPrunePrompt builds the contrastive branch_prune decision request.
func BuildBranchPrunePrompt(in BranchPruneInput) PromptSpec {
	compact, digest := buildCompactInput(HookBranchPrune, in.MaxInputBytes, []promptField{
		{Key: "parent_swarm_id", Value: in.ParentSwarmID, Limit: 96},
		{Key: "child_swarm_id", Value: in.ChildSwarmID, Limit: 96},
		{Key: "depth", Value: strconv.Itoa(in.Depth), Limit: 16},
		{Key: "elapsed_seconds", Value: strconv.FormatInt(in.ElapsedSeconds, 10), Limit: 24},
		{Key: "tokens_spent", Value: strconv.FormatInt(in.TokensSpent, 10), Limit: 24},
		{Key: "tasks_progress", Value: fmt.Sprintf("%d/%d", in.TasksDone, in.TasksTotal), Limit: 32},
		{Key: "sibling_winner_found", Value: strconv.FormatBool(in.SiblingWinnerFound), Limit: 16},
		{Key: "hypothesis", Value: in.Hypothesis, Limit: 900},
		{Key: "latest_summary", Value: in.LatestSummary, Limit: 1200},
	})
	questions := map[string]Question{
		"disposition": choiceQ(
			"Which lifecycle disposition applies to this child swarm branch?",
			map[string]string{
				"keep":          "Branch shows active progress, unique signal, and budget headroom; no winning sibling supersedes it.",
				"prune_lost":    "Competing hypothesis branch falsified or superseded by a verified winning sibling branch.",
				"prune_stalled": "Branch is deadlocked, looping without task progress, or exhausting budget without viable output.",
				"escalate":      "Partial valuable findings exist despite slow progress; inspect/merge before deciding to prune.",
			},
			[]string{"keep", "prune_lost", "prune_stalled", "escalate"},
			false,
		),
		"should_prune": noulQ(
			"Should this child branch be pruned now to save budget and avoid wasted work?",
			"True if superseded by a winning tournament branch, falsified, or stalled with poor marginal ROI.",
			"False if branch is actively producing unique required deliverables within budget.",
		),
		"viability": scoreQ(
			"Rate branch viability from 0 (dead/falsified) to 3 (strong/viable).",
			"Dead or falsified: superseded or blocked on failed hypothesis.",
			"Stalled: minimal progress and high marginal token burn.",
			"Uncertain: partial signal, unclear whether merge adds value.",
			"Viable: steady task completion and clear unique value.",
		),
	}
	return makePromptSpec(HookBranchPrune, "disposition", compact, digest, questions, []string{"disposition", "should_prune", "viability"})
}
