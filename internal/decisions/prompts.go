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
	AvailableCompute     int
	TargetParallelism    int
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
	var computeBudget string
	if in.TargetParallelism > 0 {
		computeBudget = fmt.Sprintf("available=%d target_parallelism=%d (50%% available)", in.AvailableCompute, in.TargetParallelism)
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
		{Key: "compute_budget", Value: computeBudget, Limit: 96},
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
			"Should the coordinator edit the DAG topology after this event, and if so which graph edit fits best? Be greedy with compute: heavily favor parallel decomposition (split_task or sprout_subswarm) whenever active parallelism is below target_parallelism (half of available compute).",
			map[string]string{
				"none":            "Current DAG topology is healthy and already well-parallelized; proceed without editing tasks or edges (normal continuation, waiting on existing deps, or a plain same-scope retry/rework handles it).",
				"add_followup":    "Output, review, or blackboard finding uncovered a concrete gap, missing integration/test check, or follow-up item to append as a new parallel or downstream task while keeping this node intact.",
				"split_task":      "Task is overloaded, spans separable deliverables or multiple disjoint file scopes, runs serially while compute is under-utilized below target_parallelism, or failed partway across distinct pieces; replace/split it into smaller independent parallel subtasks.",
				"prune_branch":    "Task or downstream branch is now redundant, obsolete, already covered elsewhere, or invalidated by a new finding; skip or cancel it instead of burning budget.",
				"rewire":          "Dependency ordering, missing prerequisite, spec defect, owned-path boundary, or contract mismatch makes the current edge/scope wrong; update dependencies (removing unnecessary serial edges to unlock parallelism), edit task contract, or renegotiate a successor.",
				"sprout_subswarm": "Event exposed a deep multi-angle sub-problem, broad search space, or competing hypotheses that warrants delegating a dedicated parallel child swarm rather than adding one flat task.",
			},
			[]string{"none", "add_followup", "split_task", "prune_branch", "rewire", "sprout_subswarm"},
			false,
		),
		"should_mutate": noulQ(
			"Should the coordinator mutate the DAG graph right now (add, split, prune, rewire, or sprout a sub-swarm) rather than leaving the plan unchanged?",
			"True if editing the graph unblocks work, closes a real uncovered gap, removes wasted branches, fixes broken prerequisites/scope, or decomposes coarse/serial work to unlock parallelism toward target_parallelism (half of available compute).",
			"False if the existing graph already matches the work, utilizes parallel tracks well, and normal completion, waiting, or routine rework suffices.",
		),
		"edit_urgency": scoreQ(
			"Rate the urgency of changing the DAG topology now (0=no edit needed to 3=immediate surgery).",
			"No edit needed: existing graph structure handles this cleanly.",
			"Optional polish: minor follow-up or cleanup that can wait until the current wave settles.",
			"Recommended soon: graph edit saves rework, closes a clear gap, or unlocks parallel tracks toward target_parallelism.",
			"Immediate surgery: keeping current topology wastes budget, serializes parallelizable work well below target_parallelism, duplicates work, or blocks on a broken contract.",
		),
	}
	return makePromptSpec(HookDAGReflex, "action", compact, digest, questions, []string{"action", "should_mutate", "edit_urgency"})
}

// PlanLintInput summarizes a DAG or swarm execution plan before launch.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type PlanLintInput struct {
	PipelineName       string
	Description        string
	PermissionPolicy   string
	Warnings           string
	Summary            string
	WidthTopology      string
	SplitAdvisories    string
	NodeCount          int
	GateCount          int
	AvailableCompute   int
	TargetParallelism  int
	MaxInputBytes      int
	CoordinatorEnabled bool
}

// BuildPlanLintPrompt builds the contrastive plan_lint decision request.
// Omitted optional metadata (e.g. timeouts, retry/budget caps, failure policies,
// optional Accord gates with gate_count=0, per-task acceptance text, or default
// permission/witness config) relies on runtime defaults and is explicitly NOT a defect.
func BuildPlanLintPrompt(in PlanLintInput) PromptSpec {
	permPolicy := strings.TrimSpace(in.PermissionPolicy)
	if permPolicy == "" {
		permPolicy = "default"
	}
	warnings := strings.TrimSpace(in.Warnings)
	if warnings == "" {
		warnings = "none"
	}
	gateCount := strconv.Itoa(in.GateCount)
	if in.GateCount <= 0 {
		gateCount = "0 (optional)"
	}
	var computeBudget string
	if in.TargetParallelism > 0 {
		computeBudget = fmt.Sprintf("available=%d target_parallelism=%d (50%% available)", in.AvailableCompute, in.TargetParallelism)
	}
	compact, digest := buildCompactInput(HookPlanLint, in.MaxInputBytes, []promptField{
		{Key: "pipeline", Value: in.PipelineName, Limit: 160},
		{Key: "description", Value: in.Description, Limit: 512},
		{Key: "coordinator_enabled", Value: strconv.FormatBool(in.CoordinatorEnabled), Limit: 16},
		{Key: "permission_policy", Value: permPolicy, Limit: 48},
		{Key: "node_count", Value: strconv.Itoa(in.NodeCount), Limit: 32},
		{Key: "gate_count", Value: gateCount, Limit: 32},
		{Key: "compute_budget", Value: computeBudget, Limit: 96},
		{Key: "warnings", Value: warnings, Limit: 900},
		{Key: "dag_width", Value: in.WidthTopology, Limit: 320},
		{Key: "split_advisories", Value: in.SplitAdvisories, Limit: 480},
		{Key: "plan_summary", Value: in.Summary, Limit: 1600},
	})
	questions := map[string]Question{
		"plan_sound": noulQ(
			"Given this compact pre-flight plan summary, is the execution plan sound to launch with no explicitly evidenced structural, verification, or safety defects? Omitted optional fields (timeouts, retry/budget caps, failure policies, Accord gates/gate_count=0, per-task acceptance text, or default policy/witness config) are handled by runtime defaults and MUST NOT be treated as defects.",
			"True when the plan states a coherent goal and structure with no concrete structural blocker, missing acceptance criteria, or unguarded safety hazard evidenced in the provided fields or warnings (default to true when warnings are none and no issue is shown, even when optional fields like timeouts, retry/budget caps, failure policies, Accord gates/gate_count=0, or per-task details are omitted or summarized concisely).",
			"False ONLY when the provided fields or warnings explicitly evidence a concrete defect — such as an empty/missing/contradictory goal, dependency cycle, warnings reporting missing acceptance criteria or mutating tasks explicitly lacking required witnesses, overlapping owned_paths, narrow-waist cut-vertex funnel or non-terminal layer width below min_width, an unsafe/destructive policy on untrusted work, or broken topology; NOT false merely because optional fields are omitted, gate_count is 0, or runtime defaults apply.",
		),
		"issue_category": choiceQ(
			"Identify the primary explicitly evidenced lint defect in this compact plan summary, or select 'none' when no concrete defect is shown (do NOT treat omitted optional fields or gate_count=0 as defects).",
			map[string]string{
				"none":                      "No concrete structural, verification, or safety defect is evidenced in the provided goal, summary, or warnings; omitted optional fields (timeouts, retries/budgets, failure policies, Accord gates/gate_count=0, per-task acceptance text) use runtime defaults and are NOT defects.",
				"missing_verification":      "Input or warnings explicitly report mutating tasks missing required witnesses/verification or missing acceptance criteria; NOT merely because gate_count=0 or per-task verification details are omitted from the compact summary.",
				"ambiguous_goal":            "Goal or task description is explicitly empty, missing, contradictory, or unactionably vague; NOT merely because the description is concise.",
				"unsafe_policy":             "Input or warnings explicitly evidence an unsafe execution policy (e.g. yolo on untrusted/destructive work) or unguarded destructive side-effect; NOT when permission_policy is bounded or default.",
				"dependency_or_budget_risk": "Input or warnings explicitly report a dependency cycle, owned_paths overlap, broken edge/fan-out structure, narrow-waist cut-vertex bottleneck or non-terminal layer width < min_width, or explicit budget/timeout violation; NOT merely because timeout/retry/budget fields are omitted.",
			},
			[]string{"none", "missing_verification", "ambiguous_goal", "unsafe_policy", "dependency_or_budget_risk"},
			false,
		),
		"plan_quality": scoreQ(
			"Grade launch readiness of this compact plan summary from 0 (defective) to 3 (sound to launch), scoring ONLY evidenced defects and NOT penalizing omitted optional fields or gate_count=0.",
			"Defective: explicit structural blocker evidenced (dependency cycle, missing/contradictory goal, overlapping owned_paths, or unsafe policy).",
			"Needs fixes: explicit warnings report missing acceptance criteria, unverified mutating tasks without witnesses, or concrete topology/policy risks.",
			"Acceptable: coherent goal and structure with only minor or advisory warnings.",
			"Sound to launch: clear goal and coherent structure with no evidenced defects or warnings (omitted optional fields rely on runtime defaults).",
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
	CapabilityTags     []string
	BudgetRemainingPct float64
	QuotaRemainingPct  float64
	DependsOnCount     int
	QuotaRecent429s    int
	MaxInputBytes      int
	ReadOnly           bool
	HasDirGlob         bool
	BudgetConfigured   bool
	QuotaConfigured    bool
	QuotaCongested     bool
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
