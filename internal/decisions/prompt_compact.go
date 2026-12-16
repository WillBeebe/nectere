package decisions

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	// Canonical choice labels for HookContextCompact's primary compact_action question.
	CompactActionKeep          = "keep"
	CompactActionCompactNow    = "compact_now"
	CompactActionDeferBoundary = "defer_to_boundary"
	CompactActionRotateSession = "rotate_session"

	// Metering classes isolating compaction experiment cohorts.
	MeteringClassWTU     = "wtu"
	MeteringClassCall    = "call"
	MeteringClassUnknown = "unknown"
)

// ContextCompactInput summarizes live session context size, caching posture,
// metering class, and execution progress for HookContextCompact evaluation.
// Pointer-containing fields precede scalar fields to minimize GC scan overhead.
type ContextCompactInput struct {
	SwarmID             string
	TaskName            string
	MemberName          string
	Role                string // worker | verifier | coordinator
	CurrentModel        string
	CurrentModelLabel   string
	MeteringClass       string // wtu | call | unknown
	TriggerPoint        string // mid_task | task_boundary | idle_boundary | model_switch
	PhaseSummary        string
	RecentErrors        string
	Purpose             string
	AcceptanceCriteria  string
	OwnedPaths          []string
	RecentTools         []string
	BudgetRemainingPct  float64
	CacheHitRatioPct    float64
	Generation          uint64
	LastCallCtxTokens   int64
	CumulativeInTokens  int64
	CumulativeCacheRead int64
	CumulativeOutTokens int64
	IdleSeconds         int64
	ElapsedSeconds      int64
	ModelRank           int
	ModelCalls          int
	StepCount           int
	CheckpointCount     int
	StepsSinceCheckpt   int
	ReadSteps           int
	EditSteps           int
	CommandSteps        int
	ErrorSteps          int
	RecentErrorsCount   int
	PriorCompactions    int
	MaxInputBytes       int
	CacheCold           bool
	RecentlySwitched    bool
	ReadOnly            bool
}

// BuildContextCompactPrompt builds the contrastive context_compact decision request.
// Primary question: compact_action (Choice).
// Secondary questions: context_bloated (Noul), compaction_urgency (Score 0..4).
func BuildContextCompactPrompt(in ContextCompactInput) PromptSpec {
	var genStr, budgetStr string
	if in.Generation > 0 {
		genStr = strconv.FormatUint(in.Generation, 10)
	}
	if in.BudgetRemainingPct > 0 {
		budgetStr = fmt.Sprintf("%.1f%%", in.BudgetRemainingPct)
	}
	metering := strings.ToLower(strings.TrimSpace(in.MeteringClass))
	if metering == "" {
		metering = MeteringClassUnknown
	}
	cachePosture := fmt.Sprintf("hit=%.1f%% cold=%t idle_s=%d switched=%t",
		in.CacheHitRatioPct, in.CacheCold, in.IdleSeconds, in.RecentlySwitched)
	stepProfile := fmt.Sprintf("steps=%d reads=%d edits=%d cmds=%d errs=%d recent_errs=%d checkpoints=%d since_ckpt=%d",
		in.StepCount, in.ReadSteps, in.EditSteps, in.CommandSteps, in.ErrorSteps, in.RecentErrorsCount, in.CheckpointCount, in.StepsSinceCheckpt)
	tokProfile := fmt.Sprintf("last_ctx=%d cum_in=%d cum_cache_read=%d cum_out=%d calls=%d",
		in.LastCallCtxTokens, in.CumulativeInTokens, in.CumulativeCacheRead, in.CumulativeOutTokens, in.ModelCalls)

	compact, digest := buildCompactInput(HookContextCompact, in.MaxInputBytes, []promptField{
		{Key: "swarm_id", Value: in.SwarmID, Limit: 96},
		{Key: "task_name", Value: in.TaskName, Limit: 120},
		{Key: "member", Value: in.MemberName, Limit: 64},
		{Key: "role", Value: in.Role, Limit: 32},
		{Key: "trigger", Value: in.TriggerPoint, Limit: 32},
		{Key: "model", Value: in.CurrentModel, Limit: 96},
		{Key: "model_label", Value: in.CurrentModelLabel, Limit: 96},
		{Key: "model_rank", Value: strconv.Itoa(in.ModelRank), Limit: 16},
		{Key: "metering_class", Value: metering, Limit: 16},
		{Key: "generation", Value: genStr, Limit: 24},
		{Key: "read_only", Value: strconv.FormatBool(in.ReadOnly), Limit: 16},
		{Key: "prior_compactions", Value: strconv.Itoa(in.PriorCompactions), Limit: 16},
		{Key: "elapsed_seconds", Value: strconv.FormatInt(in.ElapsedSeconds, 10), Limit: 24},
		{Key: "budget_remaining", Value: budgetStr, Limit: 24},
		{Key: "tokens", Value: tokProfile, Limit: 160},
		{Key: "cache_posture", Value: cachePosture, Limit: 128},
		{Key: "step_profile", Value: stepProfile, Limit: 160},
		{Key: "owned_paths", Value: strings.Join(in.OwnedPaths, ", "), Limit: 320},
		{Key: "recent_tools", Value: strings.Join(in.RecentTools, ", "), Limit: 256},
		{Key: "purpose", Value: in.Purpose, Limit: 650},
		{Key: "acceptance_criteria", Value: in.AcceptanceCriteria, Limit: 550},
		{Key: "phase_summary", Value: in.PhaseSummary, Limit: 900},
		{Key: "recent_errors", Value: in.RecentErrors, Limit: 600},
	})

	questions := map[string]Question{
		"compact_action": choiceQ(
			"Given prompt size, cache posture, metering class (wtu vs call), and remaining work, which context management action maximizes net efficiency without losing needed working state?",
			map[string]string{
				CompactActionKeep:          "Keep full context uncompacted because prompt size is modest, prompt cache is warm and task is nearly done (few turns left to amortize summarization + cache rewrite), model is call-metered without context bloat, or active multi-file details from recent reads are still directly needed; NOT when a large WTU context has many turns ahead or stale history dominates.",
				CompactActionCompactNow:    "Compact immediately via /compact and continue because context is large and dominated by stale exploration, resolved errors, or prior phases, with enough remaining work (or an already-cold cache / just-switched model) to repay the summarization and cache-rewrite cost; NOT when the task is about to report, recently compacted, or on a tiny prompt.",
				CompactActionDeferBoundary: "Context is growing heavy, so schedule compaction at the next natural boundary (after finishing the current edit/test cycle, entering idle/park, or before the next task) rather than interrupting mid-flight and busting a hot cache now; NOT when context is already small/fresh and NOT when immediate cold-cache compaction pays off right now.",
				CompactActionRotateSession: "Rotate to a brand-new conversation session at zero summarization cost instead of compacting because a completed task/review boundary was reached with little reusable working state, or repeated compaction/error loops left the thread degraded; NOT mid-task when active in-flight edits or reasoning state would be lost.",
			},
			[]string{CompactActionKeep, CompactActionCompactNow, CompactActionDeferBoundary, CompactActionRotateSession},
			false,
		),
		"context_bloated": noulQ(
			"Is a large share of the current conversation context stale relative to the active working set (e.g., finished exploration reads, superseded errors, or prior completed tasks)?",
			"True if accumulated reads, errors, or completed steps outweigh the active files/decisions needed for the remaining turns.",
			"False if the session is short, freshly checkpointed, or actively referencing most of the accumulated context.",
		),
		"compaction_urgency": scoreQ(
			"Rate urgency to shrink context from 0 (none) to 4 (critical).",
			"None: fresh or small context; shrinking would waste a call and bust cache.",
			"Low: moderate growth, still well within budget and warm cache.",
			"Moderate: notable stale history; worthwhile at the next boundary or cold-cache turn.",
			"High: heavy bloated context with substantial remaining work on a token-metered model.",
			"Critical: extreme context bloat or post-compaction-overdue long session burning heavy token overhead every turn.",
		),
	}

	return makePromptSpec(
		HookContextCompact,
		"compact_action",
		compact,
		digest,
		questions,
		[]string{"compact_action", "context_bloated", "compaction_urgency"},
	)
}
