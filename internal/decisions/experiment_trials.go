package decisions

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
)

const experimentTrialsSchema = `
CREATE TABLE IF NOT EXISTS jev_experiment_trials (
	trial_id TEXT PRIMARY KEY,
	experiment_id TEXT NOT NULL,
	arm TEXT NOT NULL,
	mode TEXT NOT NULL DEFAULT '',
	swarm_id TEXT NOT NULL,
	task_name TEXT NOT NULL,
	member_name TEXT NOT NULL DEFAULT '',
	role TEXT NOT NULL DEFAULT '',
	cost_tier TEXT NOT NULL DEFAULT '',
	model_id TEXT NOT NULL DEFAULT '',
	runtime_epoch INTEGER NOT NULL DEFAULT 1,
	arm_vector_json TEXT NOT NULL DEFAULT '{}',
	accepted INTEGER NOT NULL DEFAULT 0,
	gen1_accepted INTEGER NOT NULL DEFAULT 0,
	cost_usd REAL NOT NULL DEFAULT 0,
	cost_valid INTEGER NOT NULL DEFAULT 0,
	duration_ms INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	cache_read_tokens INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	peak_ctx_tokens INTEGER NOT NULL DEFAULT 0,
	dissent_count INTEGER NOT NULL DEFAULT 0,
	rework_count INTEGER NOT NULL DEFAULT 0,
	escalation_count INTEGER NOT NULL DEFAULT 0,
	error_count INTEGER NOT NULL DEFAULT 0,
	started_at_ns INTEGER NOT NULL DEFAULT 0,
	completed_at_ns INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL,
	notes TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_jev_exp_trials_cohort ON jev_experiment_trials(experiment_id, arm, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_exp_trials_swarm_task ON jev_experiment_trials(swarm_id, task_name);
`

const experimentTrialSelectCols = `trial_id, experiment_id, arm, mode, swarm_id, task_name, member_name, role, cost_tier, model_id, runtime_epoch, arm_vector_json, accepted, gen1_accepted, cost_usd, cost_valid, duration_ms, total_tokens, input_tokens, cache_read_tokens, output_tokens, peak_ctx_tokens, dissent_count, rework_count, escalation_count, error_count, started_at_ns, completed_at_ns, created_at_ns, notes`

var experimentTrialsSchemaReady sync.Map // map[string]struct{} keyed by fmt.Sprintf("%p|%s", writeDB, dbPath)

// ExperimentTrial records a single task-level outcome in the unified
// jev_experiment_trials ledger.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentTrial struct {
	ArmVector       map[string]string `json:"arm_vector,omitempty"`
	TrialID         string            `json:"trial_id"`
	ExperimentID    string            `json:"experiment_id"`
	Arm             string            `json:"arm"`
	Mode            string            `json:"mode,omitempty"`
	SwarmID         string            `json:"swarm_id"`
	TaskName        string            `json:"task_name"`
	MemberName      string            `json:"member_name,omitempty"`
	Role            string            `json:"role,omitempty"`
	CostTier        string            `json:"cost_tier,omitempty"`
	ModelID         string            `json:"model_id,omitempty"`
	Notes           string            `json:"notes,omitempty"`
	CostUSD         float64           `json:"cost_usd"`
	RuntimeEpoch    int64             `json:"runtime_epoch"`
	DurationMs      int64             `json:"duration_ms"`
	TotalTokens     int64             `json:"total_tokens"`
	InputTokens     int64             `json:"input_tokens"`
	CacheReadTokens int64             `json:"cache_read_tokens"`
	OutputTokens    int64             `json:"output_tokens"`
	PeakCtxTokens   int64             `json:"peak_ctx_tokens"`
	StartedAtNs     int64             `json:"started_at_ns,omitempty"`
	CompletedAtNs   int64             `json:"completed_at_ns,omitempty"`
	CreatedAtNs     int64             `json:"created_at_ns"`
	DissentCount    int               `json:"dissent_count"`
	ReworkCount     int               `json:"rework_count"`
	EscalationCount int               `json:"escalation_count"`
	ErrorCount      int               `json:"error_count"`
	Accepted        bool              `json:"accepted"`
	Gen1Accepted    bool              `json:"gen1_accepted"`
	CostValid       bool              `json:"cost_valid"`
}

// ExperimentTrialFilter scopes Store.ListExperimentTrials queries.
type ExperimentTrialFilter struct {
	ExperimentID string `json:"experiment_id,omitempty"`
	Arm          string `json:"arm,omitempty"`
	SinceNs      int64  `json:"since_ns,omitempty"`
	RuntimeEpoch int64  `json:"runtime_epoch,omitempty"`
	Limit        int    `json:"limit,omitempty"`
}

// ExperimentArmStats summarizes quality, error, cost, latency, context, and
// runtime-epoch counts for a single experiment arm (control or treatment).
// AcceptRate, Gen1AcceptRate, and ErrorRate are fractions in [0, 1].
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentArmStats struct {
	EpochCounts        map[int64]int `json:"epoch_counts"`
	AcceptRate         float64       `json:"accept_rate"`
	Gen1AcceptRate     float64       `json:"gen1_accept_rate"`
	ErrorRate          float64       `json:"error_rate"`
	MeanCostUSD        float64       `json:"mean_cost_usd"`
	MedianCostUSD      float64       `json:"median_cost_usd"`
	TrimmedMeanCostUSD float64       `json:"trimmed_mean_cost_usd"`
	CostStdDevUSD      float64       `json:"cost_stddev_usd"`
	MeanDurationMs     float64       `json:"mean_duration_ms"`
	DurationStdDevMs   float64       `json:"duration_stddev_ms"`
	P95DurationMs      float64       `json:"p95_duration_ms"`
	AvgPeakCtxTokens   float64       `json:"avg_peak_ctx_tokens"`
	N                  int           `json:"n"`
	Accepted           int           `json:"accepted"`
	Gen1Accepted       int           `json:"gen1_accepted"`
	ErrorTasks         int           `json:"error_tasks"`
	CostValidN         int           `json:"cost_valid_n"`
	TotalDissent       int           `json:"total_dissent"`
	TotalRework        int           `json:"total_rework"`
	TotalEscalations   int           `json:"total_escalations"`
}

// ExperimentStats aggregates control and treatment metrics for one experiment.
// Pointer-containing fields (including Control/Treatment, which hold maps)
// precede scalar fields for GC efficiency.
type ExperimentStats struct {
	ExperimentID string             `json:"experiment_id"`
	EpochCounts  map[int64]int      `json:"epoch_counts"`
	Control      ExperimentArmStats `json:"control"`
	Treatment    ExperimentArmStats `json:"treatment"`
	SinceNs      int64              `json:"since_ns,omitempty"`
	TotalTrials  int                `json:"total_trials"`
	MultiEpoch   bool               `json:"multi_epoch"`
}

func (s *Store) ensureExperimentTrialsSchema(ctx context.Context) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := fmt.Sprintf("%p|%s", s.writeDB, s.dbPath)
	if _, ok := experimentTrialsSchemaReady.Load(key); ok {
		return nil
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, experimentTrialsSchema)
		return execErr
	}); err != nil {
		return fmt.Errorf("decisions: init jev_experiment_trials schema: %w", err)
	}
	experimentTrialsSchemaReady.Store(key, struct{}{})
	return nil
}

func (s *Store) prepareExperimentTrialsOp(ctx context.Context, needRead bool) (context.Context, error) {
	if s == nil || s.closed.Load() || s.writeDB == nil || (needRead && s.readDB == nil) {
		return ctx, errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return ctx, s.ensureExperimentTrialsSchema(ctx)
}

// RecordExperimentTrial idempotently inserts tr into jev_experiment_trials
// using INSERT OR IGNORE. When TrialID is empty, it defaults to
// experiment_id + ":" + swarm_id + ":" + task_name.
func (s *Store) RecordExperimentTrial(ctx context.Context, tr ExperimentTrial) error {
	ctx, err := s.prepareExperimentTrialsOp(ctx, false)
	if err != nil {
		return err
	}
	tr.ExperimentID = strings.TrimSpace(tr.ExperimentID)
	tr.Arm = strings.ToLower(strings.TrimSpace(tr.Arm))
	tr.Mode = strings.ToLower(strings.TrimSpace(tr.Mode))
	tr.SwarmID = strings.TrimSpace(tr.SwarmID)
	tr.TaskName = strings.TrimSpace(tr.TaskName)
	tr.MemberName = strings.TrimSpace(tr.MemberName)
	tr.Role = strings.TrimSpace(tr.Role)
	tr.CostTier = strings.TrimSpace(tr.CostTier)
	tr.ModelID = strings.TrimSpace(tr.ModelID)
	tr.Notes = strings.TrimSpace(tr.Notes)
	if tr.ExperimentID == "" || tr.Arm == "" || tr.SwarmID == "" || tr.TaskName == "" {
		return fmt.Errorf("%w: trial requires experiment_id, arm, swarm_id, and task_name", ErrInvalidExperiment)
	}
	if tr.TrialID = strings.TrimSpace(tr.TrialID); tr.TrialID == "" {
		tr.TrialID = tr.ExperimentID + ":" + tr.SwarmID + ":" + tr.TaskName
	}
	if tr.RuntimeEpoch <= 0 {
		tr.RuntimeEpoch = 1
	}
	if tr.CreatedAtNs <= 0 {
		tr.CreatedAtNs = time.Now().UTC().UnixNano()
	}
	if math.IsNaN(tr.CostUSD) || math.IsInf(tr.CostUSD, 0) || tr.CostUSD < 0 {
		tr.CostUSD = 0
		tr.CostValid = false
	}
	armVecJSON := "{}"
	if len(tr.ArmVector) > 0 {
		b, mErr := json.Marshal(tr.ArmVector)
		if mErr != nil {
			return fmt.Errorf("decisions: marshal arm_vector: %w", mErr)
		}
		armVecJSON = string(b)
	}

	const q = `INSERT OR IGNORE INTO jev_experiment_trials (
		` + experimentTrialSelectCols + `
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
	var inserted bool
	if err := retrySQLiteBusy(ctx, func() error {
		res, execErr := s.writeDB.ExecContext(ctx, q,
			tr.TrialID, tr.ExperimentID, tr.Arm, tr.Mode, tr.SwarmID, tr.TaskName,
			tr.MemberName, tr.Role, tr.CostTier, tr.ModelID, tr.RuntimeEpoch, armVecJSON,
			boolToInt(tr.Accepted), boolToInt(tr.Gen1Accepted), tr.CostUSD, boolToInt(tr.CostValid),
			tr.DurationMs, tr.TotalTokens, tr.InputTokens, tr.CacheReadTokens, tr.OutputTokens,
			tr.PeakCtxTokens, tr.DissentCount, tr.ReworkCount, tr.EscalationCount, tr.ErrorCount,
			tr.StartedAtNs, tr.CompletedAtNs, tr.CreatedAtNs, tr.Notes,
		)
		if execErr != nil {
			return execErr
		}
		if n, _ := res.RowsAffected(); n > 0 {
			inserted = true
		}
		return nil
	}); err != nil {
		return fmt.Errorf("decisions: record experiment trial: %w", err)
	}
	if inserted {
		s.maybeMaintain(ctx)
	}
	return nil
}

func scanExperimentTrial(sc experimentRowScanner) (ExperimentTrial, error) {
	var (
		tr                     ExperimentTrial
		armVecJSON             string
		acc, gen1, costValidIn int
	)
	if err := sc.Scan(
		&tr.TrialID, &tr.ExperimentID, &tr.Arm, &tr.Mode, &tr.SwarmID, &tr.TaskName,
		&tr.MemberName, &tr.Role, &tr.CostTier, &tr.ModelID, &tr.RuntimeEpoch, &armVecJSON,
		&acc, &gen1, &tr.CostUSD, &costValidIn,
		&tr.DurationMs, &tr.TotalTokens, &tr.InputTokens, &tr.CacheReadTokens, &tr.OutputTokens,
		&tr.PeakCtxTokens, &tr.DissentCount, &tr.ReworkCount, &tr.EscalationCount, &tr.ErrorCount,
		&tr.StartedAtNs, &tr.CompletedAtNs, &tr.CreatedAtNs, &tr.Notes,
	); err != nil {
		return ExperimentTrial{}, err
	}
	tr.Accepted = acc != 0
	tr.Gen1Accepted = gen1 != 0
	tr.CostValid = costValidIn != 0
	if trimmed := strings.TrimSpace(armVecJSON); trimmed != "" && trimmed != "{}" {
		_ = json.Unmarshal([]byte(trimmed), &tr.ArmVector)
	}
	return tr, nil
}

// ListExperimentTrials returns persisted trials matching filter, ordered newest first.
func (s *Store) ListExperimentTrials(ctx context.Context, filter ExperimentTrialFilter) ([]ExperimentTrial, error) {
	ctx, err := s.prepareExperimentTrialsOp(ctx, true)
	if err != nil {
		return nil, err
	}
	var (
		where []string
		args  []any
	)
	if id := strings.TrimSpace(filter.ExperimentID); id != "" {
		where, args = append(where, "experiment_id = ?"), append(args, id)
	}
	if arm := strings.ToLower(strings.TrimSpace(filter.Arm)); arm != "" {
		where, args = append(where, "arm = ?"), append(args, arm)
	}
	if filter.SinceNs > 0 {
		where, args = append(where, "created_at_ns >= ?"), append(args, filter.SinceNs)
	}
	if filter.RuntimeEpoch > 0 {
		where, args = append(where, "runtime_epoch = ?"), append(args, filter.RuntimeEpoch)
	}
	q := `SELECT ` + experimentTrialSelectCols + ` FROM jev_experiment_trials`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, " AND ")
	}
	q += ` ORDER BY created_at_ns DESC, trial_id ASC`
	if filter.Limit > 0 {
		q += ` LIMIT ?`
		args = append(args, filter.Limit)
	}
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return nil, fmt.Errorf("decisions: list experiment trials: %w", err)
	}
	defer rows.Close()

	out := []ExperimentTrial{}
	for rows.Next() {
		tr, err := scanExperimentTrial(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, tr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate experiment trials: %w", err)
	}
	return out, nil
}

type armStatsAccum struct {
	stats     ExperimentArmStats
	costs     []float64
	durations []float64
	sumPeak   float64
}

func newArmStatsAccum() armStatsAccum {
	return armStatsAccum{
		stats: ExperimentArmStats{EpochCounts: map[int64]int{}},
	}
}

func (a *armStatsAccum) add(accepted, gen1 bool, costUSD float64, costValid bool, durationMs, peakCtx, epoch int64, dissent, rework, escalation, errCount int) {
	a.stats.N++
	if accepted {
		a.stats.Accepted++
	}
	if gen1 {
		a.stats.Gen1Accepted++
	}
	if errCount > 0 {
		a.stats.ErrorTasks++
	}
	if costValid && !math.IsNaN(costUSD) && !math.IsInf(costUSD, 0) && costUSD >= 0 {
		a.stats.CostValidN++
		a.costs = append(a.costs, costUSD)
	}
	a.durations = append(a.durations, float64(durationMs))
	a.sumPeak += float64(peakCtx)
	a.stats.TotalDissent += dissent
	a.stats.TotalRework += rework
	a.stats.TotalEscalations += escalation
	a.stats.EpochCounts[epoch]++
}

func meanAndSampleStdDev(vals []float64) (mean, stddev float64) {
	n := len(vals)
	if n == 0 {
		return 0, 0
	}
	var sum float64
	for _, v := range vals {
		sum += v
	}
	mean = sum / float64(n)
	if n < 2 {
		return mean, 0
	}
	var sq float64
	for _, v := range vals {
		d := v - mean
		sq += d * d
	}
	return mean, math.Sqrt(sq / float64(n-1))
}

func (a *armStatsAccum) finish() ExperimentArmStats {
	st := a.stats
	if st.N == 0 {
		return st
	}
	nf := float64(st.N)
	st.AcceptRate = float64(st.Accepted) / nf
	st.Gen1AcceptRate = float64(st.Gen1Accepted) / nf
	st.ErrorRate = float64(st.ErrorTasks) / nf
	st.AvgPeakCtxTokens = a.sumPeak / nf
	st.MeanDurationMs, st.DurationStdDevMs = meanAndSampleStdDev(a.durations)
	st.P95DurationMs = percentileFloat64(a.durations, 0.95)
	if len(a.costs) > 0 {
		st.MeanCostUSD, st.CostStdDevUSD = meanAndSampleStdDev(a.costs)
		st.MedianCostUSD = percentileFloat64(a.costs, 0.50)
		if len(a.costs) >= taperTrimmedMeanMinN {
			st.TrimmedMeanCostUSD = trimmedMean10Float64(a.costs)
		} else {
			st.TrimmedMeanCostUSD = st.MeanCostUSD
		}
	}
	return st
}

// AggregateExperimentStats computes per-arm statistics for experimentID over
// trials with created_at_ns >= sinceNs (all trials when sinceNs <= 0).
// TrimmedMeanCostUSD uses a 10% symmetric trim when CostValidN >= 10, else mean.
func (s *Store) AggregateExperimentStats(ctx context.Context, experimentID string, sinceNs int64) (ExperimentStats, error) {
	id := strings.TrimSpace(experimentID)
	empty := ExperimentStats{
		ExperimentID: id,
		EpochCounts:  map[int64]int{},
		Control:      ExperimentArmStats{EpochCounts: map[int64]int{}},
		Treatment:    ExperimentArmStats{EpochCounts: map[int64]int{}},
		SinceNs:      sinceNs,
	}
	ctx, err := s.prepareExperimentTrialsOp(ctx, true)
	if err != nil || id == "" {
		return empty, err
	}
	q := `SELECT arm, runtime_epoch, accepted, gen1_accepted, cost_usd, cost_valid,
		duration_ms, peak_ctx_tokens, dissent_count, rework_count, escalation_count, error_count
		FROM jev_experiment_trials WHERE experiment_id = ?`
	args := []any{id}
	if sinceNs > 0 {
		q += ` AND created_at_ns >= ?`
		args = append(args, sinceNs)
	}
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return empty, fmt.Errorf("decisions: aggregate experiment stats %q: %w", id, err)
	}
	defer rows.Close()

	ctrl := newArmStatsAccum()
	treat := newArmStatsAccum()
	for rows.Next() {
		var (
			arm                                   string
			epoch, durationMs, peakCtx            int64
			acc, gen1, costValidIn                int
			dissent, rework, escalation, errCount int
			costUSD                               float64
		)
		if err := rows.Scan(
			&arm, &epoch, &acc, &gen1, &costUSD, &costValidIn,
			&durationMs, &peakCtx, &dissent, &rework, &escalation, &errCount,
		); err != nil {
			return empty, err
		}
		switch strings.ToLower(strings.TrimSpace(arm)) {
		case ArmControl:
			ctrl.add(acc != 0, gen1 != 0, costUSD, costValidIn != 0, durationMs, peakCtx, epoch, dissent, rework, escalation, errCount)
			empty.EpochCounts[epoch]++
		case ArmTreatment:
			treat.add(acc != 0, gen1 != 0, costUSD, costValidIn != 0, durationMs, peakCtx, epoch, dissent, rework, escalation, errCount)
			empty.EpochCounts[epoch]++
		}
	}
	if err := rows.Err(); err != nil {
		return empty, fmt.Errorf("decisions: iterate experiment stats %q: %w", id, err)
	}
	empty.Control = ctrl.finish()
	empty.Treatment = treat.finish()
	empty.TotalTrials = empty.Control.N + empty.Treatment.N
	empty.MultiEpoch = len(empty.EpochCounts) > 1
	return empty, nil
}

// RecordExperimentTrial delegates to Store.RecordExperimentTrial.
func (r *ExperimentRegistry) RecordExperimentTrial(ctx context.Context, tr ExperimentTrial) error {
	st, err := r.requireStore()
	if err != nil {
		return err
	}
	return st.RecordExperimentTrial(ctx, tr)
}

// ListExperimentTrials delegates to Store.ListExperimentTrials.
func (r *ExperimentRegistry) ListExperimentTrials(ctx context.Context, filter ExperimentTrialFilter) ([]ExperimentTrial, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListExperimentTrials(ctx, filter)
}

// AggregateExperimentStats delegates to Store.AggregateExperimentStats.
func (r *ExperimentRegistry) AggregateExperimentStats(ctx context.Context, experimentID string, sinceNs int64) (ExperimentStats, error) {
	st, err := r.requireStore()
	if err != nil {
		return ExperimentStats{}, err
	}
	return st.AggregateExperimentStats(ctx, experimentID, sinceNs)
}
