package decisions

import (
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/decisions/internal/promptsf5"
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
	QuotaRemainingPct    float64
	Generation           uint64
	GraphDifficultyPrior int // Autonomous kernel DDP prior in [-2, +2]
	DownstreamCount      int
	DAGDepth             int
	SwarmDepth           int
	QuotaRecent429s      int
	MaxInputBytes        int
	ReadOnly             bool
	BudgetConfigured     bool
	QuotaConfigured      bool
	QuotaCongested       bool
	OnCriticalPath       bool
}

// BuildTaskStartRouterPrompt builds the contrastive task_start_router decision request.
// Primary question: start_profile (Choice).
// Secondary questions: expect_mid_task_taper (Noul), initial_difficulty (Score 0..4).
func BuildTaskStartRouterPrompt(in TaskStartRouterInput) PromptSpec {
	tpl, err := promptsf5.TryBuildTaskStartRouterTemplate(promptsf5.TaskStartRouterMeta{
		BudgetRemainingPct:   in.BudgetRemainingPct,
		Generation:           in.Generation,
		GraphDifficultyPrior: int64(in.GraphDifficultyPrior),
		DownstreamCount:      int64(in.DownstreamCount),
		MaxInputBytes:        int64(in.MaxInputBytes),
		ReadOnly:             in.ReadOnly,
		BudgetConfigured:     in.BudgetConfigured,
	})
	return mustPromptTemplate(tpl, err, []string{
		in.SwarmID, in.TaskName, in.Role, in.DefaultModel, in.ExperimentCategory,
		in.CheckpointGroup, in.CostTier, strings.Join(in.OwnedPaths, ", "),
		strings.Join(in.ReadPaths, ", "), strings.Join(in.DependsOn, ", "),
		in.Purpose, in.AcceptanceCriteria, in.UpstreamContext,
	})
}

// ModelTaperInput summarizes mid-task execution progress and live Antigravity LS
// session state for safe-step model/thinking-level tapering (HookModelTaper).
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type ModelTaperInput struct {
	SwarmID                 string
	TaskName                string
	Purpose                 string
	AcceptanceCriteria      string
	CurrentModel            string
	CurrentModelLabel       string
	ExperimentCategory      string // CategoryThinkingEffort | CategoryModelTier
	CheckpointGroup         string // pro | opus | next-tier (or active profile checkpoint)
	Strategy                string // auto | thinking_only | model_tier | start_only
	TaskCostTier            string // trivial | standard | complex | critical
	PhaseSummary            string
	RecentErrors            string
	CacheBustWarning        string
	OwnedPaths              []string
	RecentTools             []string
	BudgetRemainingPct      float64
	QuotaRemainingPct       float64
	CacheBustUSD            float64
	ExpectedSavingsUSD      float64
	Generation              uint64
	ElapsedSeconds          int64
	ThinkingTokens          int64
	TotalTokens             int64
	ContextTokens           int64
	GraphDifficultyPrior    int
	FromPricingRank         int
	ToPricingRank           int
	EstimatedRemainingCalls int
	ModelCalls              int
	EditCount               int
	TestRunCount            int
	ErrorCount              int
	RecentErrorCount        int
	PriorSwitches           int
	QuotaRecent429s         int
	MaxInputBytes           int
	StepCount               uint32
	CanTaperThinking        bool
	CanTaperModel           bool
	CanEscalate             bool
	ReadOnly                bool
	CacheCold               bool
	CachePreserved          bool
	BudgetConfigured        bool
	QuotaConfigured         bool
	QuotaCongested          bool
	StartExpectedTaper      bool
	GraphReworkObserved     bool
	CanCrossTierEscalate    bool
}

// BuildModelTaperPrompt builds the contrastive model_taper decision request.
// Primary question: taper_action (Choice).
// Secondary questions: still_hard (Noul), remaining_difficulty (Score 0..4).
func BuildModelTaperPrompt(in ModelTaperInput) PromptSpec {
	recentErrTrimmed := strings.TrimSpace(in.RecentErrors)
	tpl, err := promptsf5.TryBuildModelTaperTemplate(promptsf5.ModelTaperMeta{
		BudgetRemainingPct:   in.BudgetRemainingPct,
		Generation:           in.Generation,
		ElapsedSeconds:       in.ElapsedSeconds,
		ThinkingTokens:       in.ThinkingTokens,
		TotalTokens:          in.TotalTokens,
		ContextTokens:        in.ContextTokens,
		GraphDifficultyPrior: int64(in.GraphDifficultyPrior),
		ModelCalls:           int64(in.ModelCalls),
		EditCount:            int64(in.EditCount),
		TestRunCount:         int64(in.TestRunCount),
		ErrorCount:           int64(in.ErrorCount),
		RecentErrorCount:     int64(in.RecentErrorCount),
		PriorSwitches:        int64(in.PriorSwitches),
		MaxInputBytes:        int64(in.MaxInputBytes),
		StepCount:            uint64(in.StepCount),
		CanTaperThinking:     in.CanTaperThinking,
		CanTaperModel:        in.CanTaperModel,
		CanEscalate:          in.CanEscalate,
		ReadOnly:             in.ReadOnly,
		CacheCold:            in.CacheCold,
		BudgetConfigured:     in.BudgetConfigured,
		CanCrossTierEscalate: in.CanCrossTierEscalate,
		HasRecentErrors:      recentErrTrimmed != "",
	})
	return mustPromptTemplate(tpl, err, []string{
		in.SwarmID, in.TaskName, in.CurrentModel, in.CurrentModelLabel,
		in.ExperimentCategory, in.CheckpointGroup, in.Strategy, in.CacheBustWarning,
		strings.Join(in.OwnedPaths, ", "), strings.Join(in.RecentTools, ", "),
		in.Purpose, in.AcceptanceCriteria, in.PhaseSummary, recentErrTrimmed,
	})
}
