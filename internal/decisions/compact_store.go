package decisions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

const compactTrialsSchema = `
CREATE TABLE IF NOT EXISTS jev_compact_trials (
	trial_id TEXT PRIMARY KEY,
	experiment_id TEXT NOT NULL,
	metering_class TEXT NOT NULL,
	role TEXT NOT NULL DEFAULT '',
	arm TEXT NOT NULL,
	mode TEXT NOT NULL DEFAULT '',
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	member_name TEXT NOT NULL DEFAULT '',
	conv_id TEXT NOT NULL DEFAULT '',
	model_id TEXT NOT NULL DEFAULT '',
	outcome_status TEXT NOT NULL DEFAULT '',
	events_json TEXT NOT NULL DEFAULT '',
	notes TEXT NOT NULL DEFAULT '',
	model_rank INTEGER NOT NULL DEFAULT 0,
	generation INTEGER NOT NULL DEFAULT 0,
	eval_count INTEGER NOT NULL DEFAULT 0,
	shadow_compact_count INTEGER NOT NULL DEFAULT 0,
	shadow_rotate_count INTEGER NOT NULL DEFAULT 0,
	applied_compact_count INTEGER NOT NULL DEFAULT 0,
	baseline_compact_count INTEGER NOT NULL DEFAULT 0,
	peak_ctx_tokens INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	cache_read_tokens INTEGER NOT NULL DEFAULT 0,
	cache_write_tokens INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	thinking_tokens INTEGER NOT NULL DEFAULT 0,
	total_model_calls INTEGER NOT NULL DEFAULT 0,
	read_steps INTEGER NOT NULL DEFAULT 0,
	error_steps INTEGER NOT NULL DEFAULT 0,
	checkpoint_count INTEGER NOT NULL DEFAULT 0,
	dissent_count INTEGER NOT NULL DEFAULT 0,
	rework_count INTEGER NOT NULL DEFAULT 0,
	cost_estimate_usd REAL NOT NULL DEFAULT 0,
	counterfactual_saved_usd REAL NOT NULL DEFAULT 0,
	counterfactual_saved_tokens INTEGER NOT NULL DEFAULT 0,
	interrupt_overhead_ms INTEGER NOT NULL DEFAULT 0,
	accepted INTEGER NOT NULL DEFAULT 0,
	gen1_accepted INTEGER NOT NULL DEFAULT 0,
	started_at_ns INTEGER NOT NULL DEFAULT 0,
	completed_at_ns INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_compact_cohort ON jev_compact_trials(experiment_id, metering_class, mode, arm);
CREATE INDEX IF NOT EXISTS idx_jev_compact_swarm_task ON jev_compact_trials(swarm_id, task_name);
`

var compactSchemaReady sync.Map

// CompactEvalEvent captures one context_compact decision evaluation or applied compaction.
// Pointer-containing fields precede scalar fields.
type CompactEvalEvent struct {
	At                   time.Time `json:"at"`
	TriggerPoint         string    `json:"trigger_point"`
	Action               string    `json:"action"`
	BaselineAction       string    `json:"baseline_action"`
	DecisionID           string    `json:"decision_id,omitempty"`
	Reason               string    `json:"reason,omitempty"`
	Confidence           float64   `json:"confidence"`
	Urgency              float64   `json:"urgency,omitempty"`
	CtxBeforeTokens      int64     `json:"ctx_before_tokens"`
	CtxAfterTokens       int64     `json:"ctx_after_tokens,omitempty"`
	CallsAtEval          int       `json:"calls_at_eval"`
	StepCount            int       `json:"step_count"`
	IdleSeconds          int64     `json:"idle_seconds,omitempty"`
	OverheadMs           int64     `json:"overhead_ms,omitempty"`
	CacheCold            bool      `json:"cache_cold,omitempty"`
	Applied              bool      `json:"applied,omitempty"`
	ContextBloated       bool      `json:"context_bloated,omitempty"`
	HistorySamples       int       `json:"history_samples,omitempty"`
	RemainingCallsP90    int       `json:"remaining_calls_p90,omitempty"`
	PredictedTokensSaved int64     `json:"predicted_tokens_saved,omitempty"`
	PredictedUSDSaved    float64   `json:"predicted_usd_saved,omitempty"`
	WouldKeep            bool      `json:"would_keep,omitempty"`
	LocalKeep            bool      `json:"local_keep,omitempty"`
}

// CompactTrial persists one task-level (or session-level) compaction trial row.
type CompactTrial struct {
	Events                    []CompactEvalEvent `json:"events,omitempty"`
	StartedAt                 time.Time          `json:"started_at,omitempty"`
	CompletedAt               time.Time          `json:"completed_at,omitempty"`
	CreatedAt                 time.Time          `json:"created_at"`
	TrialID                   string             `json:"trial_id"`
	ExperimentID              string             `json:"experiment_id"`
	MeteringClass             string             `json:"metering_class"`
	Role                      string             `json:"role,omitempty"`
	Arm                       string             `json:"arm"`
	Mode                      string             `json:"mode,omitempty"`
	SwarmID                   string             `json:"swarm_id,omitempty"`
	TaskName                  string             `json:"task_name,omitempty"`
	MemberName                string             `json:"member_name,omitempty"`
	ConvID                    string             `json:"conv_id,omitempty"`
	ModelID                   string             `json:"model_id,omitempty"`
	OutcomeStatus             string             `json:"outcome_status,omitempty"`
	Notes                     string             `json:"notes,omitempty"`
	CostEstimateUSD           float64            `json:"cost_estimate_usd"`
	CounterfactualSavedUSD    float64            `json:"counterfactual_saved_usd"`
	CounterfactualSavedTokens int64              `json:"counterfactual_saved_tokens"`
	PeakCtxTokens             int64              `json:"peak_ctx_tokens"`
	TotalTokens               int64              `json:"total_tokens"`
	InputTokens               int64              `json:"input_tokens"`
	CacheReadTokens           int64              `json:"cache_read_tokens"`
	CacheWriteTokens          int64              `json:"cache_write_tokens"`
	OutputTokens              int64              `json:"output_tokens"`
	ThinkingTokens            int64              `json:"thinking_tokens"`
	InterruptOverheadMs       int64              `json:"interrupt_overhead_ms"`
	ModelRank                 int                `json:"model_rank"`
	Generation                int                `json:"generation"`
	EvalCount                 int                `json:"eval_count"`
	ShadowCompactCount        int                `json:"shadow_compact_count"`
	ShadowRotateCount         int                `json:"shadow_rotate_count"`
	AppliedCompactCount       int                `json:"applied_compact_count"`
	BaselineCompactCount      int                `json:"baseline_compact_count"`
	TotalModelCalls           int                `json:"total_model_calls"`
	ReadSteps                 int                `json:"read_steps"`
	ErrorSteps                int                `json:"error_steps"`
	CheckpointCount           int                `json:"checkpoint_count"`
	DissentCount              int                `json:"dissent_count"`
	ReworkCount               int                `json:"rework_count"`
	Accepted                  bool               `json:"accepted"`
	Gen1Accepted              bool               `json:"gen1_accepted"`
}

// CompactExperimentFilter scopes ListCompactTrials and ComputeCompactExperimentReport.
type CompactExperimentFilter struct {
	Since         time.Time `json:"since,omitempty"`
	ExperimentID  string    `json:"experiment_id,omitempty"`
	MeteringClass string    `json:"metering_class,omitempty"`
	Role          string    `json:"role,omitempty"`
	Arm           string    `json:"arm,omitempty"`
	SwarmID       string    `json:"swarm_id,omitempty"`
	Mode          string    `json:"mode,omitempty"`
	Limit         int       `json:"limit,omitempty"`
}

// CompactArmStats summarizes compaction trial quality, token/cache posture, and savings.
type CompactArmStats struct {
	Arm                            string  `json:"arm"`
	Verdict                        string  `json:"verdict"`
	VerdictReason                  string  `json:"verdict_reason,omitempty"`
	N                              int     `json:"n"`
	AcceptedCount                  int     `json:"accepted_count"`
	Gen1AcceptedCount              int     `json:"gen1_accepted_count"`
	AcceptRatePct                  float64 `json:"accept_rate_pct"`
	Gen1AcceptRatePct              float64 `json:"gen1_accept_rate_pct"`
	TotalEvals                     int     `json:"total_evals"`
	CostValidCount                 int     `json:"cost_valid_count"`
	TotalSwitchCompacts            int     `json:"total_switch_compacts"`
	TotalPredictedKeeps            int     `json:"total_predicted_keeps"`
	TotalSkippedDecisionCalls      int     `json:"total_skipped_decision_calls"`
	TotalShadowCompacts            int     `json:"total_shadow_compacts"`
	TotalShadowRotates             int     `json:"total_shadow_rotates"`
	TotalAppliedCompacts           int     `json:"total_applied_compacts"`
	TotalBaselineCompacts          int     `json:"total_baseline_compacts"`
	MeanPeakCtxTokens              float64 `json:"mean_peak_ctx_tokens"`
	MeanCacheReadTokens            float64 `json:"mean_cache_read_tokens"`
	MeanReadSteps                  float64 `json:"mean_read_steps"`
	MeanCostUSD                    float64 `json:"mean_cost_usd"`
	TotalCostUSD                   float64 `json:"total_cost_usd"`
	TotalCounterfactualSavedUSD    float64 `json:"total_counterfactual_saved_usd"`
	TotalCounterfactualSavedTokens int64   `json:"total_counterfactual_saved_tokens"`
	MeanOverheadMs                 float64 `json:"mean_overhead_ms"`
	CostSavedPct                   float64 `json:"cost_saved_pct,omitempty"`
	CacheReadSavedPct              float64 `json:"cache_read_saved_pct,omitempty"`
	Gen1AcceptDeltaPct             float64 `json:"gen1_accept_delta_pct,omitempty"`
}

// CompactCohortReport compares arms strictly within one (ExperimentID, MeteringClass, Mode) cohort.
type CompactCohortReport struct {
	Treatments    []CompactArmStats `json:"treatments"`
	Control       CompactArmStats   `json:"control"`
	ExperimentID  string            `json:"experiment_id"`
	MeteringClass string            `json:"metering_class"`
	Mode          string            `json:"mode,omitempty"`
	Verdict       string            `json:"verdict"`
	VerdictReason string            `json:"verdict_reason,omitempty"`
	TotalTrials   int               `json:"total_trials"`
}

// CompactExperimentReport aggregates metering-isolated compaction experiment cohorts.
type CompactExperimentReport struct {
	Cohorts          []CompactCohortReport `json:"cohorts"`
	MeteringCounts   map[string]int        `json:"metering_counts,omitempty"`
	GeneratedAt      time.Time             `json:"generated_at"`
	TotalTrials      int                   `json:"total_trials"`
	MeteringIsolated bool                  `json:"metering_isolated"`
}

// NormalizeMeteringClass canonicalizes wtu | call | unknown.
func NormalizeMeteringClass(raw string) string {
	v, err := TryF5NormalizeMeteringClass(decFariNorm(raw, 32))
	if err != nil {
		return MeteringClassUnknown
	}
	return v
}

func (s *Store) ensureCompactSchema(ctx context.Context) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errors.New("decisions: nil store")
	}
	key := fmt.Sprintf("%p|%s", s.writeDB, s.dbPath)
	if _, ok := compactSchemaReady.Load(key); ok {
		return nil
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, compactTrialsSchema)
		return execErr
	}); err != nil {
		return fmt.Errorf("decisions: init jev_compact_trials schema: %w", err)
	}
	compactSchemaReady.Store(key, struct{}{})
	return nil
}

// RecordCompactTrial upserts a CompactTrial into jev_compact_trials.
func (s *Store) RecordCompactTrial(ctx context.Context, tr CompactTrial) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errors.New("decisions: nil store")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureCompactSchema(ctx); err != nil {
		return err
	}
	if strings.TrimSpace(tr.TrialID) == "" {
		return errors.New("decisions: compact trial_id is required")
	}
	if strings.TrimSpace(tr.ExperimentID) == "" {
		tr.ExperimentID = "context-compact-v1"
	}
	tr.MeteringClass = NormalizeMeteringClass(tr.MeteringClass)
	if strings.TrimSpace(tr.Arm) == "" {
		tr.Arm = "shadow"
	}
	if tr.CreatedAt.IsZero() {
		tr.CreatedAt = time.Now().UTC()
	}
	var eventsJSON string
	if len(tr.Events) > 0 {
		if b, err := json.Marshal(tr.Events); err == nil {
			eventsJSON = string(b)
		}
	}
	const q = `INSERT OR REPLACE INTO jev_compact_trials (
		trial_id, experiment_id, metering_class, role, arm, mode, swarm_id, task_name, member_name,
		conv_id, model_id, outcome_status, events_json, notes, model_rank, generation, eval_count,
		shadow_compact_count, shadow_rotate_count, applied_compact_count, baseline_compact_count,
		peak_ctx_tokens, total_tokens, input_tokens, cache_read_tokens, cache_write_tokens,
		output_tokens, thinking_tokens, total_model_calls, read_steps, error_steps, checkpoint_count,
		dissent_count, rework_count, cost_estimate_usd, counterfactual_saved_usd,
		counterfactual_saved_tokens, interrupt_overhead_ms, accepted, gen1_accepted,
		started_at_ns, completed_at_ns, created_at_ns
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
	return retrySQLiteBusy(ctx, func() error {
		_, err := s.writeDB.ExecContext(ctx, q,
			tr.TrialID, tr.ExperimentID, tr.MeteringClass, tr.Role, tr.Arm, tr.Mode, tr.SwarmID,
			tr.TaskName, tr.MemberName, tr.ConvID, tr.ModelID, tr.OutcomeStatus, eventsJSON, tr.Notes,
			tr.ModelRank, tr.Generation, tr.EvalCount, tr.ShadowCompactCount, tr.ShadowRotateCount,
			tr.AppliedCompactCount, tr.BaselineCompactCount, tr.PeakCtxTokens, tr.TotalTokens,
			tr.InputTokens, tr.CacheReadTokens, tr.CacheWriteTokens, tr.OutputTokens, tr.ThinkingTokens,
			tr.TotalModelCalls, tr.ReadSteps, tr.ErrorSteps, tr.CheckpointCount, tr.DissentCount,
			tr.ReworkCount, tr.CostEstimateUSD, tr.CounterfactualSavedUSD, tr.CounterfactualSavedTokens,
			tr.InterruptOverheadMs, boolToInt(tr.Accepted), boolToInt(tr.Gen1Accepted),
			tr.StartedAt.UnixNano(), tr.CompletedAt.UnixNano(), tr.CreatedAt.UnixNano(),
		)
		if err == nil {
			s.writeCount.Add(1)
		}
		return err
	})
}

// ListCompactTrials queries persisted CompactTrial rows matching filter.
func (s *Store) ListCompactTrials(ctx context.Context, filter CompactExperimentFilter) ([]CompactTrial, error) {
	if s == nil || s.closed.Load() || s.readDB == nil {
		return nil, errors.New("decisions: nil store")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureCompactSchema(ctx); err != nil {
		return nil, err
	}
	var where []string
	var args []any
	addEq := func(col, val string) {
		if v := strings.TrimSpace(val); v != "" {
			where = append(where, col+" = ?")
			args = append(args, v)
		}
	}
	addEq("experiment_id", filter.ExperimentID)
	addEq("metering_class", strings.ToLower(strings.TrimSpace(filter.MeteringClass)))
	addEq("role", filter.Role)
	addEq("arm", filter.Arm)
	addEq("swarm_id", filter.SwarmID)
	addEq("mode", filter.Mode)
	if !filter.Since.IsZero() {
		where = append(where, "created_at_ns >= ?")
		args = append(args, filter.Since.UTC().UnixNano())
	}
	q := `SELECT trial_id, experiment_id, metering_class, role, arm, mode, swarm_id, task_name, member_name,
		conv_id, model_id, outcome_status, events_json, notes, model_rank, generation, eval_count,
		shadow_compact_count, shadow_rotate_count, applied_compact_count, baseline_compact_count,
		peak_ctx_tokens, total_tokens, input_tokens, cache_read_tokens, cache_write_tokens,
		output_tokens, thinking_tokens, total_model_calls, read_steps, error_steps, checkpoint_count,
		dissent_count, rework_count, cost_estimate_usd, counterfactual_saved_usd,
		counterfactual_saved_tokens, interrupt_overhead_ms, accepted, gen1_accepted,
		started_at_ns, completed_at_ns, created_at_ns FROM jev_compact_trials`
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	q += " ORDER BY created_at_ns DESC, trial_id ASC"
	if filter.Limit > 0 {
		q += fmt.Sprintf(" LIMIT %d", filter.Limit)
	}
	rows, err := s.readDB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CompactTrial
	for rows.Next() {
		var tr CompactTrial
		var eventsJSON string
		var acc, gen1 int
		var startNs, compNs, createdNs int64
		if err := rows.Scan(
			&tr.TrialID, &tr.ExperimentID, &tr.MeteringClass, &tr.Role, &tr.Arm, &tr.Mode, &tr.SwarmID,
			&tr.TaskName, &tr.MemberName, &tr.ConvID, &tr.ModelID, &tr.OutcomeStatus, &eventsJSON, &tr.Notes,
			&tr.ModelRank, &tr.Generation, &tr.EvalCount, &tr.ShadowCompactCount, &tr.ShadowRotateCount,
			&tr.AppliedCompactCount, &tr.BaselineCompactCount, &tr.PeakCtxTokens, &tr.TotalTokens,
			&tr.InputTokens, &tr.CacheReadTokens, &tr.CacheWriteTokens, &tr.OutputTokens, &tr.ThinkingTokens,
			&tr.TotalModelCalls, &tr.ReadSteps, &tr.ErrorSteps, &tr.CheckpointCount, &tr.DissentCount,
			&tr.ReworkCount, &tr.CostEstimateUSD, &tr.CounterfactualSavedUSD, &tr.CounterfactualSavedTokens,
			&tr.InterruptOverheadMs, &acc, &gen1, &startNs, &compNs, &createdNs,
		); err != nil {
			return nil, err
		}
		tr.Accepted = acc != 0
		tr.Gen1Accepted = gen1 != 0
		if startNs > 0 {
			tr.StartedAt = time.Unix(0, startNs).UTC()
		}
		if compNs > 0 {
			tr.CompletedAt = time.Unix(0, compNs).UTC()
		}
		if createdNs > 0 {
			tr.CreatedAt = time.Unix(0, createdNs).UTC()
		}
		if eventsJSON != "" {
			_ = json.Unmarshal([]byte(eventsJSON), &tr.Events)
		}
		out = append(out, tr)
	}
	return out, rows.Err()
}

func emptyCompactExperimentReport() CompactExperimentReport {
	return CompactExperimentReport{
		Cohorts:          []CompactCohortReport{},
		MeteringCounts:   map[string]int{},
		GeneratedAt:      time.Now().UTC(),
		MeteringIsolated: true,
	}
}

func summarizeCompactArm(arm string, trials []CompactTrial) CompactArmStats {
	st := CompactArmStats{Arm: arm, Verdict: VerdictInsufficientData, N: len(trials)}
	if len(trials) == 0 {
		st.VerdictReason = "no trials"
		return st
	}
	toF5 := func(tr CompactTrial) F5CompactTrialIn {
		var sw, pk, sk int64
		for _, ev := range tr.Events {
			if ev.TriggerPoint == "model_switch" && ev.Applied {
				sw++
			}
			if ev.WouldKeep {
				pk++
			}
			if ev.LocalKeep {
				sk++
			}
		}
		return F5CompactTrialIn{
			Accepted: tr.Accepted, Gen1Accepted: tr.Gen1Accepted, EvalCount: int64(tr.EvalCount),
			SwitchCompacts: sw, PredictedKeeps: pk, SkippedDecisionCalls: sk,
			ShadowCompactCount: int64(tr.ShadowCompactCount), ShadowRotateCount: int64(tr.ShadowRotateCount),
			AppliedCompactCount: int64(tr.AppliedCompactCount), BaselineCompactCount: int64(tr.BaselineCompactCount),
			PeakCtxTokens: tr.PeakCtxTokens, CostEstimateUsd: tr.CostEstimateUSD, CacheReadTokens: tr.CacheReadTokens,
			ReadSteps: int64(tr.ReadSteps), CounterfactualSavedUsd: tr.CounterfactualSavedUSD,
			CounterfactualSavedTokens: tr.CounterfactualSavedTokens, InterruptOverheadMs: tr.InterruptOverheadMs,
		}
	}
	var o F5CompactArmStatsOut
	if len(trials) <= 4096 {
		in := make([]F5CompactTrialIn, len(trials))
		for i, tr := range trials {
			in[i] = toF5(tr)
		}
		o, _ = TryF5SummarizeCompactArm(in)
	} else {
		chunks := make([]F5CompactArmStatsOut, 0, (len(trials)+4095)/4096)
		for off := 0; off < len(trials); off += 4096 {
			end := min(len(trials), off+4096)
			in := make([]F5CompactTrialIn, end-off)
			for i, tr := range trials[off:end] {
				in[i] = toF5(tr)
			}
			c, _ := TryF5SummarizeCompactArm(in)
			chunks = append(chunks, c)
		}
		for len(chunks) > 256 {
			next := make([]F5CompactArmStatsOut, 0, (len(chunks)+255)/256)
			for off := 0; off < len(chunks); off += 256 {
				mc, _ := TryF5MergeCompactChunks(chunks[off:min(len(chunks), off+256)])
				next = append(next, mc)
			}
			chunks = next
		}
		o, _ = TryF5MergeCompactChunks(chunks)
	}
	return CompactArmStats{
		Arm: arm, Verdict: VerdictInsufficientData, N: int(o.N), AcceptedCount: int(o.AcceptedCount),
		Gen1AcceptedCount: int(o.Gen1AcceptedCount), AcceptRatePct: o.AcceptRatePct, Gen1AcceptRatePct: o.Gen1AcceptRatePct,
		TotalEvals: int(o.TotalEvals), CostValidCount: int(o.CostValidCount), TotalSwitchCompacts: int(o.TotalSwitchCompacts),
		TotalPredictedKeeps: int(o.TotalPredictedKeeps), TotalSkippedDecisionCalls: int(o.TotalSkippedDecisionCalls),
		TotalShadowCompacts: int(o.TotalShadowCompacts), TotalShadowRotates: int(o.TotalShadowRotates),
		TotalAppliedCompacts: int(o.TotalAppliedCompacts), TotalBaselineCompacts: int(o.TotalBaselineCompacts),
		MeanPeakCtxTokens: o.MeanPeakCtxTokens, MeanCacheReadTokens: o.MeanCacheReadTokens, MeanReadSteps: o.MeanReadSteps,
		MeanCostUSD: o.MeanCostUsd, TotalCostUSD: o.TotalCostUsd, TotalCounterfactualSavedUSD: o.TotalCounterfactualSavedUsd,
		TotalCounterfactualSavedTokens: o.TotalCounterfactualSavedTokens, MeanOverheadMs: o.MeanOverheadMs,
	}
}

// ComputeCompactExperimentReport builds a metering-isolated compaction report.
func ComputeCompactExperimentReport(ctx context.Context, store *Store, filter CompactExperimentFilter) (CompactExperimentReport, error) {
	rep := emptyCompactExperimentReport()
	if store == nil {
		return rep, nil
	}
	trials, err := store.ListCompactTrials(ctx, filter)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return rep, nil
		}
		return rep, err
	}
	type cohortKey struct{ exp, metering, mode string }
	grouped := make(map[cohortKey]map[string][]CompactTrial)
	for _, tr := range trials {
		rep.TotalTrials++
		mc := NormalizeMeteringClass(tr.MeteringClass)
		rep.MeteringCounts[mc]++
		ck := cohortKey{exp: tr.ExperimentID, metering: mc, mode: tr.Mode}
		if grouped[ck] == nil {
			grouped[ck] = make(map[string][]CompactTrial)
		}
		grouped[ck][tr.Arm] = append(grouped[ck][tr.Arm], tr)
	}
	keys := make([]cohortKey, 0, len(grouped))
	for k := range grouped {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b cohortKey) int {
		if c := strings.Compare(a.exp, b.exp); c != 0 {
			return c
		}
		if c := strings.Compare(a.metering, b.metering); c != 0 {
			return c
		}
		return strings.Compare(a.mode, b.mode)
	})
	const minTrialsPerArm = 5
	for _, ck := range keys {
		arms := grouped[ck]
		ctrl := summarizeCompactArm("control", arms["control"])
		if ctrl.N > 0 {
			ctrl.Verdict = VerdictKeep
			ctrl.VerdictReason = "control baseline"
		}
		armNames := make([]string, 0, len(arms))
		total := len(arms["control"])
		for a, list := range arms {
			if a == "control" {
				continue
			}
			armNames = append(armNames, a)
			total += len(list)
		}
		slices.Sort(armNames)
		treatments := make([]CompactArmStats, 0, len(armNames))
		for _, a := range armNames {
			ts := summarizeCompactArm(a, arms[a])
			ev, _ := TryF5EvaluateCompactTreatment(
				decFariUtf8(ck.mode, 32), int64(ctrl.CostValidCount), ctrl.Gen1AcceptRatePct, ctrl.MeanCostUSD, ctrl.MeanCacheReadTokens,
				int64(ts.CostValidCount), ts.Gen1AcceptRatePct, ts.MeanCostUSD, ts.MeanCacheReadTokens,
			)
			ts.Verdict, ts.CostSavedPct, ts.CacheReadSavedPct, ts.Gen1AcceptDeltaPct = ev.Verdict, ev.CostSavedPct, ev.CacheReadSavedPct, ev.Gen1AcceptDeltaPct
			switch ev.Code {
			case "observational":
				ts.VerdictReason = "observational mode"
			case "insufficient_priced":
				ts.VerdictReason = fmt.Sprintf("need >=%d priced trials per arm (ctrl=%d, %s=%d)", minTrialsPerArm, ctrl.CostValidCount, a, ts.CostValidCount)
			case "toss":
				ts.VerdictReason = fmt.Sprintf("cost_saved=%.1f%% gen1_delta=%.1f%%", ts.CostSavedPct, ts.Gen1AcceptDeltaPct)
			default:
				ts.VerdictReason = fmt.Sprintf("cost_saved=%.1f%% cache_saved=%.1f%% gen1_delta=%.1f%%", ts.CostSavedPct, ts.CacheReadSavedPct, ts.Gen1AcceptDeltaPct)
			}
			treatments = append(treatments, ts)
		}
		verdict, reason := VerdictInsufficientData, "no treatment arms"
		if len(treatments) > 0 && len(treatments) <= 256 {
			vs := make([]string, len(treatments))
			for i, ts := range treatments {
				vs[i] = decFariUtf8(ts.Verdict, 32)
			}
			if res, err := TryF5SummarizeCompactCohortVerdict(vs); err == nil && res.F1 >= 0 {
				ts := treatments[res.F1]
				verdict = res.F0
				if res.F0 == VerdictKeep || res.F0 == VerdictToss {
					reason = fmt.Sprintf("arm %q: %s", ts.Arm, ts.VerdictReason)
				} else {
					reason = ts.VerdictReason
				}
			}
		} else if len(treatments) > 256 {
			verdict, reason = treatments[0].Verdict, treatments[0].VerdictReason
			hasToss := false
			for _, ts := range treatments {
				if ts.Verdict == VerdictKeep {
					verdict, reason = VerdictKeep, fmt.Sprintf("arm %q: %s", ts.Arm, ts.VerdictReason)
					break
				}
				if ts.Verdict == VerdictToss && !hasToss {
					verdict, reason = VerdictToss, fmt.Sprintf("arm %q: %s", ts.Arm, ts.VerdictReason)
					hasToss = true
				}
			}
		}
		rep.Cohorts = append(rep.Cohorts, CompactCohortReport{
			Treatments:    treatments,
			Control:       ctrl,
			ExperimentID:  ck.exp,
			MeteringClass: ck.metering,
			Mode:          ck.mode,
			Verdict:       verdict,
			VerdictReason: reason,
			TotalTrials:   total,
		})
	}
	return rep, nil
}

// RecordCompactTrial persists a CompactTrial on the runner's Store (no-op when nil).
func (r *ShadowRunner) RecordCompactTrial(ctx context.Context, trial CompactTrial) error {
	if r == nil || r.store == nil {
		return nil
	}
	return r.store.RecordCompactTrial(ctx, trial)
}

// CompactExperimentReport computes the metering-isolated compaction report from the runner's Store.
func (r *ShadowRunner) CompactExperimentReport(ctx context.Context, filter CompactExperimentFilter) (CompactExperimentReport, error) {
	if r == nil || r.store == nil {
		return emptyCompactExperimentReport(), nil
	}
	return ComputeCompactExperimentReport(ctx, r.store, filter)
}
