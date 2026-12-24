package decisions

import (
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/decisions/internal/promptsf5"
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
	tpl, err := promptsf5.TryBuildContextCompactTemplate(promptsf5.ContextCompactMeta{
		MeteringClass:       RedactAndCompact(strings.TrimSpace(in.MeteringClass), 128),
		BudgetRemainingPct:  in.BudgetRemainingPct,
		CacheHitRatioPct:    in.CacheHitRatioPct,
		Generation:          in.Generation,
		LastCallCtxTokens:   in.LastCallCtxTokens,
		CumulativeInTokens:  in.CumulativeInTokens,
		CumulativeCacheRead: in.CumulativeCacheRead,
		CumulativeOutTokens: in.CumulativeOutTokens,
		IdleSeconds:         in.IdleSeconds,
		ElapsedSeconds:      in.ElapsedSeconds,
		ModelRank:           int64(in.ModelRank),
		ModelCalls:          int64(in.ModelCalls),
		StepCount:           int64(in.StepCount),
		CheckpointCount:     int64(in.CheckpointCount),
		StepsSinceCheckpt:   int64(in.StepsSinceCheckpt),
		ReadSteps:           int64(in.ReadSteps),
		EditSteps:           int64(in.EditSteps),
		CommandSteps:        int64(in.CommandSteps),
		ErrorSteps:          int64(in.ErrorSteps),
		RecentErrorsCount:   int64(in.RecentErrorsCount),
		PriorCompactions:    int64(in.PriorCompactions),
		MaxInputBytes:       int64(in.MaxInputBytes),
		CacheCold:           in.CacheCold,
		RecentlySwitched:    in.RecentlySwitched,
		ReadOnly:            in.ReadOnly,
	})
	return mustPromptTemplate(tpl, err, []string{
		in.SwarmID, in.TaskName, in.MemberName, in.Role, in.TriggerPoint,
		in.CurrentModel, in.CurrentModelLabel, strings.Join(in.OwnedPaths, ", "),
		strings.Join(in.RecentTools, ", "), in.Purpose, in.AcceptanceCriteria,
		in.PhaseSummary, in.RecentErrors,
	})
}
