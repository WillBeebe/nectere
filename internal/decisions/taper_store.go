package decisions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

const taperTrialsSchema = `
CREATE TABLE IF NOT EXISTS jev_taper_trials (
	trial_id TEXT PRIMARY KEY,
	experiment_id TEXT NOT NULL,
	category TEXT NOT NULL,
	checkpoint_group TEXT NOT NULL,
	arm TEXT NOT NULL,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	mode TEXT NOT NULL DEFAULT '',
	strategy TEXT NOT NULL DEFAULT '',
	start_profile TEXT NOT NULL DEFAULT '',
	initial_model TEXT NOT NULL DEFAULT '',
	final_model TEXT NOT NULL DEFAULT '',
	start_decision_id TEXT NOT NULL DEFAULT '',
	outcome_status TEXT NOT NULL DEFAULT '',
	notes TEXT NOT NULL DEFAULT '',
	switches_json TEXT NOT NULL DEFAULT '',
	cost_estimate_usd REAL NOT NULL DEFAULT 0,
	interrupt_overhead_ms INTEGER NOT NULL DEFAULT 0,
	duration_ms INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	thinking_tokens INTEGER NOT NULL DEFAULT 0,
	total_model_calls INTEGER NOT NULL DEFAULT 0,
	heavy_model_calls INTEGER NOT NULL DEFAULT 0,
	light_model_calls INTEGER NOT NULL DEFAULT 0,
	switch_count INTEGER NOT NULL DEFAULT 0,
	shadow_switch_count INTEGER NOT NULL DEFAULT 0,
	escalation_count INTEGER NOT NULL DEFAULT 0,
	generation INTEGER NOT NULL DEFAULT 0,
	dissent_count INTEGER NOT NULL DEFAULT 0,
	rework_count INTEGER NOT NULL DEFAULT 0,
	graph_difficulty_prior INTEGER NOT NULL DEFAULT 0,
	initial_difficulty REAL NOT NULL DEFAULT 0,
	accepted INTEGER NOT NULL DEFAULT 0,
	gen1_accepted INTEGER NOT NULL DEFAULT 0,
	cost_valid INTEGER,
	started_at_ns INTEGER NOT NULL DEFAULT 0,
	completed_at_ns INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_taper_cohort ON jev_taper_trials(experiment_id, category, checkpoint_group, arm);
CREATE INDEX IF NOT EXISTS idx_jev_taper_cat_ts ON jev_taper_trials(category, checkpoint_group, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_taper_swarm_task ON jev_taper_trials(swarm_id, task_name);
`

var taperSchemaReady sync.Map // map[string]struct{} keyed by fmt.Sprintf("%p|%s", writeDB, dbPath)

// taperTrimmedMeanMinN is the minimum number of cost-valid trials per arm
// required to compute a 10% symmetric trimmed mean; smaller arms fall back to
// the median so a single extreme outlier cannot skew the estimator.
const taperTrimmedMeanMinN = 10

// TaperSwitchEvent direction and switch-kind classifications.
const (
	TaperDirectionUp      = "up"
	TaperDirectionDown    = "down"
	TaperDirectionUnknown = "unknown"

	TaperSwitchKindColdStartUpgrade   = "cold_start_upgrade"
	TaperSwitchKindColdStartDowngrade = "cold_start_downgrade"
	TaperSwitchKindMidtaskTaper       = "midtask_taper"
	TaperSwitchKindMidtaskEscalate    = "midtask_escalate"
	TaperSwitchKindNoop               = "noop"
	TaperSwitchKindUnknown            = "unknown"
)

// TaperSwitchEvent records a single mid-task model or thinking-level transition
// (or shadow recommendation) during a dynamic tapering trial.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type TaperSwitchEvent struct {
	CachePreserved      *bool     `json:"cache_preserved,omitempty"`
	At                  time.Time `json:"at"`
	Action              string    `json:"action"`
	FromModel           string    `json:"from_model"`
	ToModel             string    `json:"to_model"`
	Reason              string    `json:"reason,omitempty"`
	DecisionID          string    `json:"decision_id,omitempty"`
	Direction           string    `json:"direction,omitempty"`
	SwitchKind          string    `json:"switch_kind,omitempty"`
	Confidence          float64   `json:"confidence"`
	EstimatedBustUSD    float64   `json:"estimated_bust_usd,omitempty"`
	EstimatedSavingsUSD float64   `json:"estimated_savings_usd,omitempty"`
	InterruptOverheadMs int64     `json:"interrupt_overhead_ms"`
	ContextTokens       int64     `json:"context_tokens,omitempty"`
	CacheBustTokens     int64     `json:"cache_bust_tokens,omitempty"`
	ModelCalls          int       `json:"model_calls"`
	CanceledCalls       int       `json:"canceled_calls,omitempty"`
	FromRank            int       `json:"from_rank,omitempty"`
	ToRank              int       `json:"to_rank,omitempty"`
	StepCount           uint32    `json:"step_count"`
	CacheColdBefore     bool      `json:"cache_cold_before,omitempty"`
	DeferredForPlanner  bool      `json:"deferred_for_planner,omitempty"`
	IsSingleJump        bool      `json:"is_single_jump,omitempty"`
}

// TaperTrial records a single task-level experiment trial persisted in jev_taper_trials.
// Category and CheckpointGroup are strictly validated so thinking_effort and model_tier
// cohorts are never mixed.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type TaperTrial struct {
	CostValid            *bool              `json:"cost_valid,omitempty"`
	Switches             []TaperSwitchEvent `json:"switches,omitempty"`
	StartedAt            time.Time          `json:"started_at,omitempty"`
	CompletedAt          time.Time          `json:"completed_at,omitempty"`
	CreatedAt            time.Time          `json:"created_at"`
	TrialID              string             `json:"trial_id"`
	ExperimentID         string             `json:"experiment_id"`
	Category             string             `json:"category"`
	CheckpointGroup      string             `json:"checkpoint_group"`
	Arm                  string             `json:"arm"`
	SwarmID              string             `json:"swarm_id,omitempty"`
	TaskName             string             `json:"task_name,omitempty"`
	Mode                 string             `json:"mode,omitempty"`
	Strategy             string             `json:"strategy,omitempty"`
	StartProfile         string             `json:"start_profile,omitempty"`
	InitialModel         string             `json:"initial_model,omitempty"`
	FinalModel           string             `json:"final_model,omitempty"`
	StartDecisionID      string             `json:"start_decision_id,omitempty"`
	OutcomeStatus        string             `json:"outcome_status,omitempty"`
	Notes                string             `json:"notes,omitempty"`
	CostEstimateUSD      float64            `json:"cost_estimate_usd"`
	InitialDifficulty    float64            `json:"initial_difficulty,omitempty"`
	InterruptOverheadMs  int64              `json:"interrupt_overhead_ms"`
	DurationMs           int64              `json:"duration_ms"`
	TotalTokens          int64              `json:"total_tokens"`
	InputTokens          int64              `json:"input_tokens"`
	OutputTokens         int64              `json:"output_tokens"`
	ThinkingTokens       int64              `json:"thinking_tokens"`
	TotalModelCalls      int                `json:"total_model_calls"`
	HeavyModelCalls      int                `json:"heavy_model_calls"`
	LightModelCalls      int                `json:"light_model_calls"`
	SwitchCount          int                `json:"switch_count"`
	ShadowSwitchCount    int                `json:"shadow_switch_count"`
	EscalationCount      int                `json:"escalation_count"`
	Generation           int                `json:"generation"`
	DissentCount         int                `json:"dissent_count"`
	ReworkCount          int                `json:"rework_count"`
	GraphDifficultyPrior int                `json:"graph_difficulty_prior"`
	Accepted             bool               `json:"accepted"`
	Gen1Accepted         bool               `json:"gen1_accepted"`
}

// TaperExperimentFilter scopes Store.ListTaperTrials and ComputeTaperExperimentReport queries.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type TaperExperimentFilter struct {
	Since           time.Time `json:"since,omitempty"`
	ExperimentID    string    `json:"experiment_id,omitempty"`
	Category        string    `json:"category,omitempty"`
	CheckpointGroup string    `json:"checkpoint_group,omitempty"`
	Arm             string    `json:"arm,omitempty"`
	SwarmID         string    `json:"swarm_id,omitempty"`
	Mode            string    `json:"mode,omitempty"`
	Limit           int       `json:"limit,omitempty"`
}

// TaperReportThresholds configures KEEP / TUNE / TOSS / INSUFFICIENT_DATA gates
// for dynamic model & thinking-level tapering cohorts.
type TaperReportThresholds struct {
	MinTrialsPerArm               int
	MaxGen1DropForKeepPct         float64
	MaxGen1DropForTossPct         float64
	MinCostSavedForKeepPct        float64
	MinHeavyCallCutForKeepPct     float64
	MinThinkingTokenCutForKeepPct float64
	MaxCostIncreaseForTossPct     float64
}

// DefaultTaperReportThresholds returns standard experiment promotion thresholds.
func DefaultTaperReportThresholds() TaperReportThresholds {
	return TaperReportThresholds{
		MinTrialsPerArm:               5,
		MaxGen1DropForKeepPct:         2.0,
		MaxGen1DropForTossPct:         10.0,
		MinCostSavedForKeepPct:        10.0,
		MinHeavyCallCutForKeepPct:     15.0,
		MinThinkingTokenCutForKeepPct: 15.0,
		MaxCostIncreaseForTossPct:     5.0,
	}
}

// TaperArmStats summarizes quality, cost, call mix, thinking token usage, and
// comparative deltas against the same cohort's Control arm.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type TaperArmStats struct {
	Arm               string  `json:"arm"`
	Verdict           string  `json:"verdict"`
	VerdictReason     string  `json:"verdict_reason,omitempty"`
	N                 int     `json:"n"`
	CostValidCount    int     `json:"cost_valid_count"`
	AcceptedCount     int     `json:"accepted_count"`
	Gen1AcceptedCount int     `json:"gen1_accepted_count"`
	AcceptRatePct     float64 `json:"accept_rate_pct"`
	Gen1AcceptRatePct float64 `json:"gen1_accept_rate_pct"`
	TotalCostUSD      float64 `json:"total_cost_usd"`
	MeanCostUSD       float64 `json:"mean_cost_usd"`
	MedianCostUSD     float64 `json:"median_cost_usd"`
	// TrimmedMeanCostUSD is the 10% symmetric trimmed mean of cost-valid trials
	// when CostValidCount >= 10, and equals MedianCostUSD for smaller samples
	// so a single extreme outlier cannot distort small arms.
	TrimmedMeanCostUSD      float64 `json:"trimmed_mean_cost_usd"`
	MeanHeavyCalls          float64 `json:"mean_heavy_calls"`
	MeanTotalCalls          float64 `json:"mean_total_calls"`
	HeavyCallSharePct       float64 `json:"heavy_call_share_pct"`
	MeanThinkingTokens      float64 `json:"mean_thinking_tokens"`
	MeanTotalTokens         float64 `json:"mean_total_tokens"`
	MedianInputTokens       float64 `json:"median_input_tokens"`
	MeanDurationMs          float64 `json:"mean_duration_ms"`
	MedianDurationMs        float64 `json:"median_duration_ms"`
	P50DurationMs           float64 `json:"p50_duration_ms"`
	P95DurationMs           float64 `json:"p95_duration_ms"`
	MeanSwitches            float64 `json:"mean_switches"`
	MeanInterruptOverheadMs float64 `json:"mean_interrupt_overhead_ms"`
	MeanDissents            float64 `json:"mean_dissents"`
	MeanReworks             float64 `json:"mean_reworks"`
	EscalationRatePct       float64 `json:"escalation_rate_pct"`
	CostSavedPct            float64 `json:"cost_saved_pct"`
	MedianCostSavedPct      float64 `json:"median_cost_saved_pct"`
	// TrimmedCostSavedPct compares TrimmedMeanCostUSD when both control and
	// treatment have CostValidCount >= 10; otherwise it mirrors MedianCostSavedPct
	// so verdicts never mix distinct estimators across arms.
	TrimmedCostSavedPct   float64 `json:"trimmed_cost_saved_pct"`
	HeavyCallReductionPct float64 `json:"heavy_call_reduction_pct"`
	ThinkingTokenSavedPct float64 `json:"thinking_token_saved_pct"`
	Gen1AcceptDeltaPct    float64 `json:"gen1_accept_delta_pct"`
	DurationDeltaPct      float64 `json:"duration_delta_pct"`
	CacheHitPct           float64 `json:"cache_hit_pct"`
	TotalCacheBustTokens  int64   `json:"total_cache_bust_tokens"`
	CachePreservedCount   int     `json:"cache_preserved_count"`
	CacheObservedCount    int     `json:"cache_observed_count"`
	DeferredSwitchCount   int     `json:"deferred_switch_count"`
	CanceledCallCount     int     `json:"canceled_call_count"`
}

// TaperCohortReport compares Control vs Treatments strictly inside one
// (ExperimentID, Category, CheckpointGroup, Mode) cohort.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type TaperCohortReport struct {
	Treatments      []TaperArmStats `json:"treatments"`
	Control         TaperArmStats   `json:"control"`
	ExperimentID    string          `json:"experiment_id"`
	Category        string          `json:"category"`
	CheckpointGroup string          `json:"checkpoint_group"`
	Mode            string          `json:"mode,omitempty"`
	Verdict         string          `json:"verdict"`
	VerdictReason   string          `json:"verdict_reason,omitempty"`
	TotalTrials     int             `json:"total_trials"`
}

// TaperExperimentReport aggregates strictly category-isolated experiment cohorts.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type TaperExperimentReport struct {
	Cohorts               []TaperCohortReport `json:"cohorts"`
	CategoryCounts        map[string]int      `json:"category_counts,omitempty"`
	GeneratedAt           time.Time           `json:"generated_at"`
	TotalTrials           int                 `json:"total_trials"`
	CrossCategoryRejected int                 `json:"cross_category_rejected,omitempty"`
	CategoryIsolated      bool                `json:"category_isolated"`
}

// ensureTaperSchema idempotently creates the jev_taper_trials table and indexes on writeDB.
func (s *Store) ensureTaperSchema(ctx context.Context) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errors.New("decisions: nil store")
	}
	key := fmt.Sprintf("%p|%s", s.writeDB, s.dbPath)
	if _, ok := taperSchemaReady.Load(key); ok {
		return nil
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, taperTrialsSchema)
		return execErr
	}); err != nil {
		return fmt.Errorf("decisions: init jev_taper_trials schema: %w", err)
	}
	if err := s.ensureTaperCostValidColumn(ctx); err != nil {
		return err
	}
	taperSchemaReady.Store(key, struct{}{})
	return nil
}

func (s *Store) ensureTaperCostValidColumn(ctx context.Context) error {
	var hasCol bool
	if err := retrySQLiteBusy(ctx, func() error {
		hasCol = false
		rows, qErr := s.writeDB.QueryContext(ctx, `PRAGMA table_info(jev_taper_trials)`)
		if qErr != nil {
			return qErr
		}
		defer rows.Close()
		for rows.Next() {
			var (
				cid     int
				name    string
				colType string
				notNull int
				dflt    any
				pk      int
			)
			if sErr := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); sErr != nil {
				return sErr
			}
			if strings.EqualFold(strings.TrimSpace(name), "cost_valid") {
				hasCol = true
			}
		}
		return rows.Err()
	}); err != nil {
		return fmt.Errorf("decisions: inspect jev_taper_trials columns: %w", err)
	}
	if hasCol {
		return nil
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, `ALTER TABLE jev_taper_trials ADD COLUMN cost_valid INTEGER`)
		if execErr != nil && strings.Contains(strings.ToLower(execErr.Error()), "duplicate column name") {
			return nil
		}
		return execErr
	}); err != nil {
		return fmt.Errorf("decisions: migrate jev_taper_trials add cost_valid: %w", err)
	}
	return nil
}

// ValidateTaperTrialIsolation enforces strict category & checkpoint-group isolation:
//   - thinking_effort ONLY permits intra-checkpoint thinking ladders (never next-tier/pro-next/flash-next)
//     and never mixes distinct thinking checkpoints in the same trial.
//   - model_tier ONLY permits Next-family tier ladders (never intra-checkpoint thinking ladders).
func ValidateTaperTrialIsolation(trial TaperTrial) error {
	cat := strings.ToLower(strings.TrimSpace(trial.Category))
	grp := strings.ToLower(strings.TrimSpace(trial.CheckpointGroup))
	if cat != CategoryThinkingEffort && cat != CategoryModelTier {
		return fmt.Errorf("decisions: invalid taper category %q (want %q or %q)", trial.Category, CategoryThinkingEffort, CategoryModelTier)
	}
	if grp == "" {
		return errors.New("decisions: taper checkpoint_group is required")
	}

	switch cat {
	case CategoryThinkingEffort:
		if isModelTierGroup(grp) {
			return fmt.Errorf("decisions: category isolation violation: %q trial cannot use model_tier checkpoint_group %q", cat, trial.CheckpointGroup)
		}
		models := collectTrialModels(trial)
		wantCheckpoint := normalizeThinkingCheckpoint(grp)
		var seenCheckpoint string
		for _, m := range models {
			if isNextTierModelToken(m) {
				return fmt.Errorf("decisions: category isolation violation: %q trial cannot enroll Next-tier model %q", cat, m)
			}
			if detected := detectThinkingCheckpointFromModel(m); detected != "" {
				if wantCheckpoint != "" && detected != wantCheckpoint {
					return fmt.Errorf("decisions: checkpoint isolation violation: %q cohort %q cannot mix model %q (%s)", cat, trial.CheckpointGroup, m, detected)
				}
				if seenCheckpoint != "" && detected != seenCheckpoint {
					return fmt.Errorf("decisions: checkpoint isolation violation: %q trial mixes checkpoints %q and %q", cat, seenCheckpoint, detected)
				}
				seenCheckpoint = detected
			}
		}
	case CategoryModelTier:
		if normalizeThinkingCheckpoint(grp) != "" {
			return fmt.Errorf("decisions: category isolation violation: %q trial cannot use thinking_effort checkpoint_group %q", cat, trial.CheckpointGroup)
		}
		for _, m := range collectTrialModels(trial) {
			if detected := detectThinkingCheckpointFromModel(m); detected != "" {
				return fmt.Errorf("decisions: category isolation violation: %q trial cannot mix thinking-effort model %q (%s)", cat, m, detected)
			}
		}
	}
	return nil
}

func collectTrialModels(t TaperTrial) []string {
	models := make([]string, 0, 2+len(t.Switches)*2)
	if s := strings.TrimSpace(t.InitialModel); s != "" {
		models = append(models, s)
	}
	// Auto-escalation on blocking dissent can legitimately move a worker onto
	// an off-ladder global rung (e.g. thinking_effort -> higher tier); only
	// enforce isolation on final_model when no escalation occurred.
	if t.EscalationCount == 0 {
		if s := strings.TrimSpace(t.FinalModel); s != "" {
			models = append(models, s)
		}
	}
	for _, sw := range t.Switches {
		if s := strings.TrimSpace(sw.FromModel); s != "" {
			models = append(models, s)
		}
		if s := strings.TrimSpace(sw.ToModel); s != "" {
			models = append(models, s)
		}
	}
	return models
}

func isModelTierGroup(normGroup string) bool {
	san := sanitizeASCIISubstring(normGroup)
	if len(san) <= 2048 {
		in := DefaultDecideModelTierGroupInput()
		in.AllowExact = []uint16{1}
		in.Group = san
		res, err := DecideModelTierGroup(in)
		return err == nil && res == "yes"
	}
	const step = 2048 - 16
	for off := 0; off < len(san); off += step {
		end := min(off+2048, len(san))
		in := DefaultDecideModelTierGroupInput()
		in.AllowExact = []uint16{0}
		in.Group = san[off:end]
		if res, err := DecideModelTierGroup(in); err == nil && res == "yes" {
			return true
		}
		if end == len(san) {
			break
		}
	}
	return false
}

func sanitizeASCIISubstring(s string) string {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] < 0x20 || b[j] > 0x7e {
					b[j] = '|'
				}
			}
			return string(b)
		}
	}
	return s
}

func activeProfileCheckpointSets() (thinkingCPs map[string]bool, thinkingByToken map[string]string, nextTokens map[string]bool) {
	prof := modelprofile.Active()
	if len(prof.Models) == 0 {
		return nil, nil, nil
	}
	nextOrLiteBuckets := make(map[string]bool, len(prof.Buckets))
	for _, b := range prof.Buckets {
		if b.HasRole("next") || b.HasRole("lite") {
			nextOrLiteBuckets[strings.ToLower(strings.TrimSpace(b.BucketID))] = true
		}
	}
	cpCounts := make(map[string]int)
	modelCP := make([]string, len(prof.Models))
	modelIsNext := make([]bool, len(prof.Models))
	for i, ms := range prof.Models {
		bid := strings.ToLower(strings.TrimSpace(ms.BucketID))
		if nextOrLiteBuckets[bid] {
			modelIsNext[i] = true
			continue
		}
		if cp := strings.ToLower(strings.TrimSpace(ms.Checkpoint)); cp != "" {
			modelCP[i] = cp
			cpCounts[cp]++
		}
	}
	thinkingCPs = make(map[string]bool)
	for cp, n := range cpCounts {
		if n >= 2 {
			thinkingCPs[cp] = true
		}
	}
	thinkingByToken = make(map[string]string)
	nextTokens = make(map[string]bool)
	addKeys := func(ms modelprofile.ModelSpec, fn func(string)) {
		if c := strings.ToLower(strings.TrimSpace(ms.Code)); c != "" {
			fn(c)
			if short, ok := strings.CutPrefix(c, "model_placeholder_"); ok && short != "" {
				fn(short)
			}
		}
		if a := strings.ToLower(strings.TrimSpace(ms.Alias)); a != "" {
			fn(a)
		}
		for _, a := range ms.Aliases {
			if al := strings.ToLower(strings.TrimSpace(a)); al != "" {
				fn(al)
			}
		}
		if l := strings.ToLower(strings.TrimSpace(ms.Label)); l != "" {
			fn(l)
		}
	}
	for i, ms := range prof.Models {
		if modelIsNext[i] {
			addKeys(ms, func(k string) { nextTokens[k] = true })
			continue
		}
		if cp := modelCP[i]; thinkingCPs[cp] {
			addKeys(ms, func(k string) { thinkingByToken[k] = cp })
		}
	}
	return thinkingCPs, thinkingByToken, nextTokens
}

func normalizeThinkingCheckpoint(norm string) string {
	if isModelTierGroup(norm) {
		return ""
	}
	switch {
	case norm == "alpha" || strings.HasPrefix(norm, "alpha-") || strings.HasPrefix(norm, "alpha_"):
		return "alpha"
	case norm == "beta" || strings.HasPrefix(norm, "beta-") || strings.HasPrefix(norm, "beta_"):
		return "beta"
	case norm == "peer2" || strings.HasPrefix(norm, "peer2-") || strings.HasPrefix(norm, "peer2_"):
		return "peer2"
	case norm == "pro" || strings.HasPrefix(norm, "pro-") || strings.HasPrefix(norm, "pro_"):
		return "pro"
	case norm == "opus-5.5" || norm == "opus" || strings.HasPrefix(norm, "opus-") || strings.HasPrefix(norm, "opus_"):
		return "opus"
	}
	if thinkingCPs, _, _ := activeProfileCheckpointSets(); thinkingCPs[norm] {
		return norm
	}
	return ""
}

func detectThinkingCheckpointFromModel(raw string) string {
	m := strings.ToLower(strings.TrimSpace(raw))
	if m == "" || isNextTierModelToken(m) {
		return ""
	}
	if _, thinkingByToken, _ := activeProfileCheckpointSets(); len(thinkingByToken) > 0 {
		if cp, ok := thinkingByToken[m]; ok {
			return normalizeThinkingCheckpoint(cp)
		}
	}
	if strings.Contains(m, "alpha") {
		return "alpha"
	}
	if strings.Contains(m, "beta") {
		return "beta"
	}
	if strings.Contains(m, "peer2") {
		return "peer2"
	}
	if strings.Contains(m, "opus") {
		return "opus"
	}
	if m == "pro" || strings.HasPrefix(m, "pro-") || strings.HasPrefix(m, "pro_") ||
		strings.Contains(m, "gemini-pro") || strings.Contains(m, "gemini pro") {
		return "pro"
	}
	return ""
}

func isNextTierModelToken(raw string) bool {
	m := strings.ToLower(strings.TrimSpace(raw))
	if m == "" {
		return false
	}
	if strings.Contains(m, "pro-next") || strings.Contains(m, "pro_next") || strings.Contains(m, "pro next") ||
		strings.Contains(m, "flash-next") || strings.Contains(m, "flash_next") || strings.Contains(m, "flash next") ||
		strings.Contains(m, "flash-lite") || strings.Contains(m, "flash_lite") || strings.Contains(m, "flash lite") ||
		strings.Contains(m, "model_synth_lite") || strings.Contains(m, "next-tier") || strings.Contains(m, "next_tier") {
		return true
	}
	_, _, nextTokens := activeProfileCheckpointSets()
	return nextTokens[m]
}

// RecordTaperTrial validates category isolation and upserts a TaperTrial row
// into jev_taper_trials (creating the table idempotently on first use).
func (s *Store) RecordTaperTrial(ctx context.Context, trial TaperTrial) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errors.New("decisions: nil store")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	trial.ExperimentID = strings.TrimSpace(trial.ExperimentID)
	if trial.ExperimentID == "" {
		trial.ExperimentID = "default"
	}
	trial.Category = strings.ToLower(strings.TrimSpace(trial.Category))
	trial.CheckpointGroup = strings.ToLower(strings.TrimSpace(trial.CheckpointGroup))
	trial.Arm = strings.TrimSpace(trial.Arm)
	if trial.Arm == "" {
		return errors.New("decisions: taper trial arm is required")
	}
	if err := ValidateTaperTrialIsolation(trial); err != nil {
		return err
	}

	trial.TrialID = strings.TrimSpace(trial.TrialID)
	if trial.TrialID == "" {
		if strings.TrimSpace(trial.SwarmID) != "" && strings.TrimSpace(trial.TaskName) != "" {
			trial.TrialID = fmt.Sprintf("%s:%s:%s:%s", trial.ExperimentID, trial.Category, trial.SwarmID, trial.TaskName)
		} else {
			return errors.New("decisions: taper trial_id (or swarm_id and task_name) is required")
		}
	}
	if trial.CreatedAt.IsZero() {
		trial.CreatedAt = time.Now().UTC()
	}
	if trial.SwitchCount == 0 && len(trial.Switches) > 0 {
		trial.SwitchCount = len(trial.Switches)
	}
	if trial.Gen1Accepted && !trial.Accepted {
		trial.Accepted = true
	}
	if math.IsNaN(trial.CostEstimateUSD) || math.IsInf(trial.CostEstimateUSD, 0) {
		trial.CostEstimateUSD = 0
	}
	if math.IsNaN(trial.InitialDifficulty) || math.IsInf(trial.InitialDifficulty, 0) {
		trial.InitialDifficulty = 0
	}

	if err := s.ensureTaperSchema(ctx); err != nil {
		return err
	}

	var switchesJSON string
	if len(trial.Switches) > 0 {
		raw, err := json.Marshal(trial.Switches)
		if err != nil {
			return fmt.Errorf("decisions: marshal taper switches: %w", err)
		}
		switchesJSON = string(raw)
	}

	var startedNs, completedNs int64
	if !trial.StartedAt.IsZero() {
		startedNs = trial.StartedAt.UnixNano()
	}
	if !trial.CompletedAt.IsZero() {
		completedNs = trial.CompletedAt.UnixNano()
	}

	const q = `INSERT INTO jev_taper_trials (
		trial_id, experiment_id, category, checkpoint_group, arm,
		swarm_id, task_name, mode, strategy, start_profile,
		initial_model, final_model, start_decision_id, outcome_status, notes, switches_json,
		cost_estimate_usd, interrupt_overhead_ms, duration_ms,
		total_tokens, input_tokens, output_tokens, thinking_tokens,
		total_model_calls, heavy_model_calls, light_model_calls,
		switch_count, shadow_switch_count, escalation_count,
		generation, dissent_count, rework_count, graph_difficulty_prior, initial_difficulty,
		accepted, gen1_accepted, cost_valid, started_at_ns, completed_at_ns, created_at_ns
	) VALUES (
		?, ?, ?, ?, ?,
		?, ?, ?, ?, ?,
		?, ?, ?, ?, ?, ?,
		?, ?, ?,
		?, ?, ?, ?,
		?, ?, ?,
		?, ?, ?,
		?, ?, ?, ?, ?,
		?, ?, ?, ?, ?, ?
	)
	ON CONFLICT(trial_id) DO UPDATE SET
		experiment_id=excluded.experiment_id,
		category=excluded.category,
		checkpoint_group=excluded.checkpoint_group,
		arm=excluded.arm,
		swarm_id=excluded.swarm_id,
		task_name=excluded.task_name,
		mode=excluded.mode,
		strategy=excluded.strategy,
		start_profile=excluded.start_profile,
		initial_model=excluded.initial_model,
		final_model=excluded.final_model,
		start_decision_id=excluded.start_decision_id,
		outcome_status=excluded.outcome_status,
		notes=excluded.notes,
		switches_json=excluded.switches_json,
		cost_estimate_usd=excluded.cost_estimate_usd,
		interrupt_overhead_ms=excluded.interrupt_overhead_ms,
		duration_ms=excluded.duration_ms,
		total_tokens=excluded.total_tokens,
		input_tokens=excluded.input_tokens,
		output_tokens=excluded.output_tokens,
		thinking_tokens=excluded.thinking_tokens,
		total_model_calls=excluded.total_model_calls,
		heavy_model_calls=excluded.heavy_model_calls,
		light_model_calls=excluded.light_model_calls,
		switch_count=excluded.switch_count,
		shadow_switch_count=excluded.shadow_switch_count,
		escalation_count=excluded.escalation_count,
		generation=excluded.generation,
		dissent_count=excluded.dissent_count,
		rework_count=excluded.rework_count,
		graph_difficulty_prior=excluded.graph_difficulty_prior,
		initial_difficulty=excluded.initial_difficulty,
		accepted=excluded.accepted,
		gen1_accepted=excluded.gen1_accepted,
		cost_valid=excluded.cost_valid,
		started_at_ns=excluded.started_at_ns,
		completed_at_ns=excluded.completed_at_ns,
		created_at_ns=excluded.created_at_ns;`

	err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			trial.TrialID, trial.ExperimentID, trial.Category, trial.CheckpointGroup, trial.Arm,
			trial.SwarmID, trial.TaskName, trial.Mode, trial.Strategy, trial.StartProfile,
			trial.InitialModel, trial.FinalModel, trial.StartDecisionID, trial.OutcomeStatus, trial.Notes, switchesJSON,
			trial.CostEstimateUSD, trial.InterruptOverheadMs, trial.DurationMs,
			trial.TotalTokens, trial.InputTokens, trial.OutputTokens, trial.ThinkingTokens,
			trial.TotalModelCalls, trial.HeavyModelCalls, trial.LightModelCalls,
			trial.SwitchCount, trial.ShadowSwitchCount, trial.EscalationCount,
			trial.Generation, trial.DissentCount, trial.ReworkCount, trial.GraphDifficultyPrior, trial.InitialDifficulty,
			boolToInt(trial.Accepted), boolToInt(trial.Gen1Accepted), nullableBoolArg(trial.CostValid), startedNs, completedNs, trial.CreatedAt.UnixNano(),
		)
		return execErr
	})
	if err == nil {
		s.maybeMaintain(ctx)
	}
	return err
}

// ListTaperTrials queries persisted TaperTrial records matching filter.
func (s *Store) ListTaperTrials(ctx context.Context, filter TaperExperimentFilter) ([]TaperTrial, error) {
	if s == nil || s.closed.Load() || s.readDB == nil {
		return nil, errors.New("decisions: nil store")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureTaperSchema(ctx); err != nil {
		return nil, err
	}

	var where []string
	var args []any
	if v := strings.TrimSpace(filter.ExperimentID); v != "" {
		where = append(where, "experiment_id = ?")
		args = append(args, v)
	}
	if v := strings.ToLower(strings.TrimSpace(filter.Category)); v != "" {
		where = append(where, "category = ?")
		args = append(args, v)
	}
	if v := strings.ToLower(strings.TrimSpace(filter.CheckpointGroup)); v != "" {
		where = append(where, "checkpoint_group = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.Arm); v != "" {
		where = append(where, "arm = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.SwarmID); v != "" {
		where = append(where, "swarm_id = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.Mode); v != "" {
		where = append(where, "mode = ?")
		args = append(args, v)
	}
	if !filter.Since.IsZero() {
		where = append(where, "created_at_ns >= ?")
		args = append(args, filter.Since.UnixNano())
	}

	var qb strings.Builder
	qb.WriteString(`SELECT
		trial_id, experiment_id, category, checkpoint_group, arm,
		swarm_id, task_name, mode, strategy, start_profile,
		initial_model, final_model, start_decision_id, outcome_status, notes, switches_json,
		cost_estimate_usd, interrupt_overhead_ms, duration_ms,
		total_tokens, input_tokens, output_tokens, thinking_tokens,
		total_model_calls, heavy_model_calls, light_model_calls,
		switch_count, shadow_switch_count, escalation_count,
		generation, dissent_count, rework_count, graph_difficulty_prior, initial_difficulty,
		accepted, gen1_accepted, cost_valid, started_at_ns, completed_at_ns, created_at_ns
	FROM jev_taper_trials`)
	if len(where) > 0 {
		qb.WriteString(" WHERE ")
		qb.WriteString(strings.Join(where, " AND "))
	}
	qb.WriteString(" ORDER BY created_at_ns ASC, trial_id ASC")
	if filter.Limit > 0 {
		qb.WriteString(" LIMIT ?")
		args = append(args, filter.Limit)
	}

	rows, err := s.readDB.QueryContext(ctx, qb.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("decisions: query jev_taper_trials: %w", err)
	}
	defer rows.Close()

	var out []TaperTrial
	for rows.Next() {
		var (
			t                      TaperTrial
			switchesJSON           string
			acceptedInt, gen1Int   int
			costValidNS            sql.NullInt64
			startedNs, completedNs int64
			createdNs              int64
		)
		if err := rows.Scan(
			&t.TrialID, &t.ExperimentID, &t.Category, &t.CheckpointGroup, &t.Arm,
			&t.SwarmID, &t.TaskName, &t.Mode, &t.Strategy, &t.StartProfile,
			&t.InitialModel, &t.FinalModel, &t.StartDecisionID, &t.OutcomeStatus, &t.Notes, &switchesJSON,
			&t.CostEstimateUSD, &t.InterruptOverheadMs, &t.DurationMs,
			&t.TotalTokens, &t.InputTokens, &t.OutputTokens, &t.ThinkingTokens,
			&t.TotalModelCalls, &t.HeavyModelCalls, &t.LightModelCalls,
			&t.SwitchCount, &t.ShadowSwitchCount, &t.EscalationCount,
			&t.Generation, &t.DissentCount, &t.ReworkCount, &t.GraphDifficultyPrior, &t.InitialDifficulty,
			&acceptedInt, &gen1Int, &costValidNS, &startedNs, &completedNs, &createdNs,
		); err != nil {
			return nil, fmt.Errorf("decisions: scan taper trial: %w", err)
		}
		t.Accepted = acceptedInt != 0
		t.Gen1Accepted = gen1Int != 0
		t.CostValid = nullInt64ToBoolPtr(costValidNS)
		if switchesJSON != "" {
			_ = json.Unmarshal([]byte(switchesJSON), &t.Switches)
		}
		if startedNs > 0 {
			t.StartedAt = time.Unix(0, startedNs).UTC()
		}
		if completedNs > 0 {
			t.CompletedAt = time.Unix(0, completedNs).UTC()
		}
		if createdNs > 0 {
			t.CreatedAt = time.Unix(0, createdNs).UTC()
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate taper trials: %w", err)
	}
	return out, nil
}

// ComputeTaperExperimentReport loads trials from store and produces a strictly
// category- and checkpoint-isolated experiment report grouped by
// (ExperimentID, Category, CheckpointGroup).
func ComputeTaperExperimentReport(ctx context.Context, store *Store, filter TaperExperimentFilter) (TaperExperimentReport, error) {
	return ComputeTaperExperimentReportWithThresholds(ctx, store, filter, DefaultTaperReportThresholds())
}

// ComputeTaperExperimentReportWithThresholds loads trials from store and computes
// cohort verdicts against custom promotion thresholds.
func ComputeTaperExperimentReportWithThresholds(
	ctx context.Context,
	store *Store,
	filter TaperExperimentFilter,
	thresholds TaperReportThresholds,
) (TaperExperimentReport, error) {
	if store == nil {
		return TaperExperimentReport{
			Cohorts:          []TaperCohortReport{},
			CategoryCounts:   map[string]int{},
			GeneratedAt:      time.Now().UTC(),
			CategoryIsolated: true,
		}, nil
	}
	trials, err := store.ListTaperTrials(ctx, filter)
	if err != nil {
		return TaperExperimentReport{}, err
	}
	return ComputeTaperExperimentReportFromTrials(trials, filter, thresholds), nil
}

type taperCohortKey struct {
	ExperimentID    string
	Category        string
	CheckpointGroup string
	Mode            string
}

// ComputeTaperExperimentReportFromTrials aggregates trials purely in memory,
// strictly isolating cohorts by (ExperimentID, Category, CheckpointGroup, Mode)
// and rejecting any cross-category contaminated trials so thinking_effort and
// model_tier arms are NEVER mixed or compared.
func ComputeTaperExperimentReportFromTrials(
	trials []TaperTrial,
	filter TaperExperimentFilter,
	thresholds TaperReportThresholds,
) TaperExperimentReport {
	thresholds = normalizeTaperThresholds(thresholds)

	expF := strings.TrimSpace(filter.ExperimentID)
	catF := strings.ToLower(strings.TrimSpace(filter.Category))
	grpF := strings.ToLower(strings.TrimSpace(filter.CheckpointGroup))
	armF := strings.TrimSpace(filter.Arm)
	swmF := strings.TrimSpace(filter.SwarmID)
	modeF := strings.ToLower(strings.TrimSpace(filter.Mode))

	byCohort := make(map[taperCohortKey][]TaperTrial)
	categoryCounts := make(map[string]int)
	var rejected int
	var totalValid int

	for _, t := range trials {
		t.ExperimentID = strings.TrimSpace(t.ExperimentID)
		if t.ExperimentID == "" {
			t.ExperimentID = "default"
		}
		t.Category = strings.ToLower(strings.TrimSpace(t.Category))
		t.CheckpointGroup = strings.ToLower(strings.TrimSpace(t.CheckpointGroup))
		t.Arm = strings.TrimSpace(t.Arm)
		t.Mode = strings.ToLower(strings.TrimSpace(t.Mode))

		if expF != "" && t.ExperimentID != expF {
			continue
		}
		if catF != "" && t.Category != catF {
			continue
		}
		if grpF != "" && t.CheckpointGroup != grpF {
			continue
		}
		if armF != "" && t.Arm != armF {
			continue
		}
		if swmF != "" && t.SwarmID != swmF {
			continue
		}
		if modeF != "" && t.Mode != modeF {
			continue
		}
		if !filter.Since.IsZero() && t.CreatedAt.Before(filter.Since) {
			continue
		}

		if err := ValidateTaperTrialIsolation(t); err != nil {
			rejected++
			continue
		}
		if t.Arm == "" {
			rejected++
			continue
		}

		key := taperCohortKey{
			ExperimentID:    t.ExperimentID,
			Category:        t.Category,
			CheckpointGroup: t.CheckpointGroup,
			Mode:            t.Mode,
		}
		byCohort[key] = append(byCohort[key], t)
		categoryCounts[t.Category]++
		totalValid++
	}

	keys := make([]taperCohortKey, 0, len(byCohort))
	for k := range byCohort {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b taperCohortKey) int {
		if c := strings.Compare(a.ExperimentID, b.ExperimentID); c != 0 {
			return c
		}
		if c := strings.Compare(a.Category, b.Category); c != 0 {
			return c
		}
		if c := strings.Compare(a.CheckpointGroup, b.CheckpointGroup); c != 0 {
			return c
		}
		return strings.Compare(a.Mode, b.Mode)
	})

	cohorts := make([]TaperCohortReport, 0, len(keys))
	for _, key := range keys {
		cohorts = append(cohorts, buildTaperCohortReport(key, byCohort[key], thresholds))
	}

	return TaperExperimentReport{
		Cohorts:               cohorts,
		CategoryCounts:        categoryCounts,
		GeneratedAt:           time.Now().UTC(),
		TotalTrials:           totalValid,
		CrossCategoryRejected: rejected,
		CategoryIsolated:      true,
	}
}

func toF5TaperThresholds(t TaperReportThresholds) F5TaperThresholds {
	return F5TaperThresholds{
		MinTrialsPerArm: int64(t.MinTrialsPerArm), MaxGen1DropForKeepPct: t.MaxGen1DropForKeepPct,
		MaxGen1DropForTossPct: t.MaxGen1DropForTossPct, MinCostSavedForKeepPct: t.MinCostSavedForKeepPct,
		MinHeavyCallCutForKeepPct: t.MinHeavyCallCutForKeepPct, MinThinkingTokenCutForKeepPct: t.MinThinkingTokenCutForKeepPct,
		MaxCostIncreaseForTossPct: t.MaxCostIncreaseForTossPct,
	}
}

func normalizeTaperThresholds(t TaperReportThresholds) TaperReportThresholds {
	o, err := TryF5NormalizeTaperThresholds(toF5TaperThresholds(t))
	if err != nil {
		return DefaultTaperReportThresholds()
	}
	return TaperReportThresholds{
		MinTrialsPerArm: int(o.MinTrialsPerArm), MaxGen1DropForKeepPct: o.MaxGen1DropForKeepPct,
		MaxGen1DropForTossPct: o.MaxGen1DropForTossPct, MinCostSavedForKeepPct: o.MinCostSavedForKeepPct,
		MinHeavyCallCutForKeepPct: o.MinHeavyCallCutForKeepPct, MinThinkingTokenCutForKeepPct: o.MinThinkingTokenCutForKeepPct,
		MaxCostIncreaseForTossPct: o.MaxCostIncreaseForTossPct,
	}
}

func buildTaperCohortReport(key taperCohortKey, trials []TaperTrial, th TaperReportThresholds) TaperCohortReport {
	var controlTrials []TaperTrial
	treatByArm := make(map[string][]TaperTrial)

	for _, t := range trials {
		if strings.EqualFold(t.Arm, "control") {
			controlTrials = append(controlTrials, t)
		} else {
			treatByArm[t.Arm] = append(treatByArm[t.Arm], t)
		}
	}

	ctrlStats := summarizeTaperArm("control", controlTrials)
	if ctrlStats.N == 0 {
		ctrlStats.Verdict = VerdictInsufficientData
		ctrlStats.VerdictReason = "no control trials in cohort"
	} else {
		ctrlStats.Verdict = "BASELINE"
		ctrlStats.VerdictReason = fmt.Sprintf("baseline control arm (n=%d)", ctrlStats.N)
	}

	treatNames := make([]string, 0, len(treatByArm))
	for arm := range treatByArm {
		treatNames = append(treatNames, arm)
	}
	slices.Sort(treatNames)

	treatments := make([]TaperArmStats, 0, len(treatNames))
	for _, arm := range treatNames {
		st := summarizeTaperArm(arm, treatByArm[arm])
		applyTaperControlDeltas(&st, ctrlStats)
		st.Verdict, st.VerdictReason = evaluateTaperArmVerdict(key.Category, ctrlStats, st, th)
		treatments = append(treatments, st)
	}

	cohortVerdict, cohortReason := summarizeCohortVerdict(ctrlStats, treatments)
	return TaperCohortReport{
		Treatments:      treatments,
		Control:         ctrlStats,
		ExperimentID:    key.ExperimentID,
		Category:        key.Category,
		CheckpointGroup: key.CheckpointGroup,
		Mode:            key.Mode,
		Verdict:         cohortVerdict,
		VerdictReason:   cohortReason,
		TotalTrials:     len(trials),
	}
}

func hasExactTrialNoteToken(notes string, targets ...string) bool {
	if strings.TrimSpace(notes) == "" {
		return false
	}
	for _, tok := range strings.Split(notes, ";") {
		tok = strings.TrimSpace(tok)
		for _, want := range targets {
			if tok == want {
				return true
			}
		}
	}
	return false
}

func hasInvalidCostTrialNote(notes string) bool {
	return hasExactTrialNoteToken(notes, "remote_aggregate_only", "remote_total_tokens_only", "remote_tokens_unavailable")
}

// ComputeTaperTrialCostValid reports whether a freshly finalized trial carries
// a usable, finite, positive cost estimate without aggregate/missing-token notes.
func ComputeTaperTrialCostValid(t TaperTrial) bool {
	ok, err := TryF5ComputeTaperTrialCostValid(t.CostEstimateUSD, hasInvalidCostTrialNote(t.Notes))
	return err == nil && ok
}

// ComputeTaperTrialCostValidPtr returns a heap pointer to ComputeTaperTrialCostValid(t).
func ComputeTaperTrialCostValidPtr(t TaperTrial) *bool {
	v := ComputeTaperTrialCostValid(t)
	return &v
}

func isTaperTrialCostValid(t TaperTrial) bool {
	ok, err := TryF5IsTaperTrialCostValid(decFariOptBool(t.CostValid), t.CostEstimateUSD, hasInvalidCostTrialNote(t.Notes))
	return err == nil && ok
}

func toF5TaperArmStats(s TaperArmStats) F5TaperArmStatsOut {
	return F5TaperArmStatsOut{
		N: int64(s.N), CostValidCount: int64(s.CostValidCount), AcceptedCount: int64(s.AcceptedCount),
		Gen1AcceptedCount: int64(s.Gen1AcceptedCount), AcceptRatePct: s.AcceptRatePct, Gen1AcceptRatePct: s.Gen1AcceptRatePct,
		TotalCostUsd: s.TotalCostUSD, MeanCostUsd: s.MeanCostUSD, MedianCostUsd: s.MedianCostUSD,
		TrimmedMeanCostUsd: s.TrimmedMeanCostUSD, MeanHeavyCalls: s.MeanHeavyCalls, MeanTotalCalls: s.MeanTotalCalls,
		HeavyCallSharePct: s.HeavyCallSharePct, MeanThinkingTokens: s.MeanThinkingTokens, MeanTotalTokens: s.MeanTotalTokens,
		MedianInputTokens: s.MedianInputTokens, MeanDurationMs: s.MeanDurationMs, P50DurationMs: s.P50DurationMs,
		P95DurationMs: s.P95DurationMs, MeanSwitches: s.MeanSwitches, MeanInterruptOverheadMs: s.MeanInterruptOverheadMs,
		MeanDissents: s.MeanDissents, MeanReworks: s.MeanReworks, EscalationRatePct: s.EscalationRatePct,
		CacheHitPct: s.CacheHitPct, TotalCacheBustTokens: s.TotalCacheBustTokens, CachePreservedCount: int64(s.CachePreservedCount),
		CacheObservedCount: int64(s.CacheObservedCount), DeferredSwitchCount: int64(s.DeferredSwitchCount), CanceledCallCount: int64(s.CanceledCallCount),
	}
}

func summarizeTaperArm(arm string, trials []TaperTrial) TaperArmStats {
	st := TaperArmStats{Arm: arm, N: len(trials)}
	if len(trials) == 0 {
		return st
	}
	toF5 := func(t TaperTrial) F5TaperTrialIn {
		sw := t.SwitchCount
		if sw == 0 && len(t.Switches) > 0 {
			sw = len(t.Switches)
		}
		var obs, pres, defSw, canc int64
		var bust int64
		for _, ev := range t.Switches {
			if ev.CachePreserved != nil {
				obs++
				if *ev.CachePreserved {
					pres++
				}
			}
			if ev.CacheBustTokens > 0 {
				bust += ev.CacheBustTokens
			}
			if ev.DeferredForPlanner {
				defSw++
			}
			if ev.CanceledCalls > 0 {
				canc += int64(ev.CanceledCalls)
			}
		}
		return F5TaperTrialIn{
			Accepted: t.Accepted, Gen1Accepted: t.Gen1Accepted, OutcomeAccepted: strings.EqualFold(strings.TrimSpace(t.OutcomeStatus), "accepted"),
			Generation: int64(t.Generation), DissentCount: int64(t.DissentCount), ReworkCount: int64(t.ReworkCount), EscalationCount: int64(t.EscalationCount),
			CostValidFlag: decFariOptBool(t.CostValid), CostEstimateUsd: t.CostEstimateUSD, InvalidCostNote: hasInvalidCostTrialNote(t.Notes),
			HeavyModelCalls: int64(t.HeavyModelCalls), TotalModelCalls: int64(t.TotalModelCalls),
			ThinkingTokens: t.ThinkingTokens, TotalTokens: t.TotalTokens, InputTokens: t.InputTokens, DurationMs: t.DurationMs,
			EffectiveSwitches: int64(sw), InterruptOverheadMs: t.InterruptOverheadMs,
			CacheObservedCount: obs, CachePreservedCount: pres, CacheBustTokens: bust, DeferredSwitchCount: defSw, CanceledCallCount: canc,
		}
	}
	var o F5TaperArmStatsOut
	if len(trials) <= 4096 {
		in := make([]F5TaperTrialIn, len(trials))
		for i, t := range trials {
			in[i] = toF5(t)
		}
		o, _ = TryF5SummarizeTaperArm(in)
	} else {
		validCosts := make([]float64, 0, len(trials))
		inputs := make([]float64, 0, len(trials))
		durations := make([]float64, 0, len(trials))
		chunks := make([]F5TaperArmStatsOut, 0, (len(trials)+4095)/4096)
		for off := 0; off < len(trials); off += 4096 {
			end := min(len(trials), off+4096)
			in := make([]F5TaperTrialIn, end-off)
			for i, t := range trials[off:end] {
				in[i] = toF5(t)
				if isTaperTrialCostValid(t) {
					validCosts = append(validCosts, t.CostEstimateUSD)
				}
				inputs = append(inputs, float64(t.InputTokens))
				durations = append(durations, float64(t.DurationMs))
			}
			c, _ := TryF5SummarizeTaperArm(in)
			chunks = append(chunks, c)
		}
		for len(chunks) > 256 {
			next := make([]F5TaperArmStatsOut, 0, (len(chunks)+255)/256)
			for off := 0; off < len(chunks); off += 256 {
				mc, _ := TryF5MergeTaperChunks(chunks[off:min(len(chunks), off+256)])
				next = append(next, mc)
			}
			chunks = next
		}
		o, _ = TryF5MergeTaperChunks(chunks)
		if len(validCosts) > 0 {
			o.MedianCostUsd, o.TrimmedMeanCostUsd = percentileFloat64(validCosts, 0.50), trimmedMean10Float64(validCosts)
		}
		o.MedianInputTokens = percentileFloat64(inputs, 0.50)
		o.P50DurationMs, o.P95DurationMs = percentileFloat64(durations, 0.50), percentileFloat64(durations, 0.95)
	}
	return TaperArmStats{
		Arm: arm, N: int(o.N), CostValidCount: int(o.CostValidCount), AcceptedCount: int(o.AcceptedCount),
		Gen1AcceptedCount: int(o.Gen1AcceptedCount), AcceptRatePct: o.AcceptRatePct, Gen1AcceptRatePct: o.Gen1AcceptRatePct,
		TotalCostUSD: o.TotalCostUsd, MeanCostUSD: o.MeanCostUsd, MedianCostUSD: o.MedianCostUsd, TrimmedMeanCostUSD: o.TrimmedMeanCostUsd,
		MeanHeavyCalls: o.MeanHeavyCalls, MeanTotalCalls: o.MeanTotalCalls, HeavyCallSharePct: o.HeavyCallSharePct,
		MeanThinkingTokens: o.MeanThinkingTokens, MeanTotalTokens: o.MeanTotalTokens, MedianInputTokens: o.MedianInputTokens,
		MeanDurationMs: o.MeanDurationMs, P50DurationMs: o.P50DurationMs, MedianDurationMs: o.P50DurationMs, P95DurationMs: o.P95DurationMs,
		MeanSwitches: o.MeanSwitches, MeanInterruptOverheadMs: o.MeanInterruptOverheadMs, MeanDissents: o.MeanDissents,
		MeanReworks: o.MeanReworks, EscalationRatePct: o.EscalationRatePct, CacheHitPct: o.CacheHitPct,
		TotalCacheBustTokens: o.TotalCacheBustTokens, CachePreservedCount: int(o.CachePreservedCount),
		CacheObservedCount: int(o.CacheObservedCount), DeferredSwitchCount: int(o.DeferredSwitchCount), CanceledCallCount: int(o.CanceledCallCount),
	}
}

// trimmedMean10Float64 returns the 10% symmetric trimmed mean (dropping
// floor(n/10) lowest and highest values) when len(vals) >= taperTrimmedMeanMinN,
// and returns the median for smaller slices so a single outlier cannot skew it.
func trimmedMean10Float64(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	if len(vals) <= 8192 {
		if v, err := TryF5TrimmedMean10F64(vals); err == nil {
			return v
		}
	}
	if len(vals) < taperTrimmedMeanMinN {
		return percentileFloat64(vals, 0.50)
	}
	cp := slices.Clone(vals)
	slices.Sort(cp)
	k := len(cp) / 10
	mid := cp[k : len(cp)-k]
	var sum float64
	for _, v := range mid {
		sum += v
	}
	return sum / float64(len(mid))
}

func applyTaperControlDeltas(treat *TaperArmStats, ctrl TaperArmStats) {
	d, err := TryF5ApplyTaperControlDeltas(toF5TaperArmStats(ctrl), toF5TaperArmStats(*treat))
	if err != nil {
		return
	}
	treat.CostSavedPct = d.CostSavedPct
	treat.MedianCostSavedPct = d.MedianCostSavedPct
	treat.TrimmedCostSavedPct = d.TrimmedCostSavedPct
	treat.HeavyCallReductionPct = d.HeavyCallReductionPct
	treat.ThinkingTokenSavedPct = d.ThinkingTokenSavedPct
	treat.Gen1AcceptDeltaPct = d.Gen1AcceptDeltaPct
	treat.DurationDeltaPct = d.DurationDeltaPct
}

func evaluateTaperArmVerdict(category string, ctrl, treat TaperArmStats, th TaperReportThresholds) (string, string) {
	v, err := TryF5EvaluateTaperArmVerdict(
		decFariUtf8(category, 32), int64(ctrl.N), int64(ctrl.CostValidCount), ctrl.AcceptRatePct,
		int64(treat.N), int64(treat.CostValidCount), treat.AcceptRatePct,
		F5TaperDeltasOut{
			CostSavedPct: treat.CostSavedPct, MedianCostSavedPct: treat.MedianCostSavedPct,
			TrimmedCostSavedPct: treat.TrimmedCostSavedPct, HeavyCallReductionPct: treat.HeavyCallReductionPct,
			ThinkingTokenSavedPct: treat.ThinkingTokenSavedPct, Gen1AcceptDeltaPct: treat.Gen1AcceptDeltaPct, DurationDeltaPct: treat.DurationDeltaPct,
		},
		toF5TaperThresholds(th),
	)
	if err != nil {
		return VerdictInsufficientData, "fari_eval_error"
	}
	switch v.Code {
	case "insufficient":
		return v.Verdict, fmt.Sprintf("insufficient trials (control=%d, %s=%d, min=%d)", ctrl.N, treat.Arm, treat.N, th.MinTrialsPerArm)
	case "quality_regression":
		return v.Verdict, fmt.Sprintf("quality regression (gen1_delta=%.1fpp, accept_delta=%.1fpp)", treat.Gen1AcceptDeltaPct, v.AcceptDelta)
	case "cost_regression":
		return v.Verdict, fmt.Sprintf("cost regression without efficiency gain (%s=%.1f%%, mean_cost_saved=%.1f%%)", v.CostMetricLabel, v.RobustCostSavedPct, treat.CostSavedPct)
	case "promoted":
		return v.Verdict, fmt.Sprintf("promoted (%s=%.1f%%, mean_cost_saved=%.1f%%, heavy_cut=%.1f%%, think_saved=%.1f%%, gen1_delta=%+.1fpp)",
			v.CostMetricLabel, v.RobustCostSavedPct, treat.CostSavedPct, treat.HeavyCallReductionPct, treat.ThinkingTokenSavedPct, treat.Gen1AcceptDeltaPct)
	default:
		var reasons []string
		if !v.QualityOk {
			reasons = append(reasons, fmt.Sprintf("gen1_delta=%.1fpp / accept_delta=%.1fpp", treat.Gen1AcceptDeltaPct, v.AcceptDelta))
		}
		if !v.SavingsOk {
			reasons = append(reasons, fmt.Sprintf("savings below keep bar (%s=%.1f%%, mean=%.1f%%, heavy=%.1f%%, think=%.1f%%)", v.CostMetricLabel, v.RobustCostSavedPct, treat.CostSavedPct, treat.HeavyCallReductionPct, treat.ThinkingTokenSavedPct))
		}
		return v.Verdict, strings.Join(reasons, "; ")
	}
}

func summarizeCohortVerdict(ctrl TaperArmStats, treatments []TaperArmStats) (string, string) {
	if len(treatments) <= 256 {
		vs := make([]string, len(treatments))
		for i, tr := range treatments {
			vs[i] = decFariUtf8(tr.Verdict, 32)
		}
		if res, err := TryF5SummarizeTaperCohortVerdict(int64(ctrl.N), vs); err == nil {
			switch res.F1 {
			case -1:
				return VerdictInsufficientData, "no treatment arms recorded"
			case -2:
				return VerdictInsufficientData, "no control arm recorded"
			default:
				tr := treatments[res.F1]
				if res.F0 == VerdictInsufficientData {
					return VerdictInsufficientData, tr.VerdictReason
				}
				return res.F0, fmt.Sprintf("arm %q: %s", tr.Arm, tr.VerdictReason)
			}
		}
	}
	if len(treatments) == 0 {
		return VerdictInsufficientData, "no treatment arms recorded"
	}
	if ctrl.N == 0 {
		return VerdictInsufficientData, "no control arm recorded"
	}
	for _, want := range []string{VerdictKeep, VerdictTune, VerdictToss} {
		for _, tr := range treatments {
			if tr.Verdict == want {
				return want, fmt.Sprintf("arm %q: %s", tr.Arm, tr.VerdictReason)
			}
		}
	}
	return VerdictInsufficientData, treatments[0].VerdictReason
}

// RecordTaperTrial records a TaperTrial in the runner's underlying Store (fail-safe when nil).
func (r *ShadowRunner) RecordTaperTrial(ctx context.Context, trial TaperTrial) error {
	if r == nil || r.store == nil {
		return nil
	}
	return r.store.RecordTaperTrial(ctx, trial)
}

// TaperExperimentReport computes the strictly category-isolated experiment report
// from the runner's underlying Store.
func (r *ShadowRunner) TaperExperimentReport(ctx context.Context, filter TaperExperimentFilter) (TaperExperimentReport, error) {
	if r == nil || r.store == nil {
		return TaperExperimentReport{
			Cohorts:          []TaperCohortReport{},
			CategoryCounts:   map[string]int{},
			GeneratedAt:      time.Now().UTC(),
			CategoryIsolated: true,
		}, nil
	}
	return ComputeTaperExperimentReport(ctx, r.store, filter)
}
