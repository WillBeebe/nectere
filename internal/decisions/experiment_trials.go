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
	notes TEXT NOT NULL DEFAULT '',
	bucket_id TEXT NOT NULL DEFAULT '',
	wtu_consumed_est REAL NOT NULL DEFAULT 0,
	quota_pct_at_claim REAL NOT NULL DEFAULT -1,
	bucket_429_count INTEGER NOT NULL DEFAULT 0,
	fari_schedule_sha256 TEXT NOT NULL DEFAULT '',
	flash_precheck_caught INTEGER NOT NULL DEFAULT 0,
	wtu_avoided_est REAL NOT NULL DEFAULT 0,
	worker_wtu REAL NOT NULL DEFAULT 0,
	verifier_wtu REAL NOT NULL DEFAULT 0,
	wtu_valid INTEGER NOT NULL DEFAULT 0,
	wtu_version INTEGER NOT NULL DEFAULT 0,
	stage_at_ns INTEGER NOT NULL DEFAULT -1,
	treatment_pct INTEGER NOT NULL DEFAULT -1,
	unit_key TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_jev_exp_trials_cohort ON jev_experiment_trials(experiment_id, arm, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_exp_trials_swarm_task ON jev_experiment_trials(swarm_id, task_name);
`

const experimentTrialSelectCols = `trial_id, experiment_id, arm, mode, swarm_id, task_name, member_name, role, cost_tier, model_id, runtime_epoch, arm_vector_json, accepted, gen1_accepted, cost_usd, cost_valid, duration_ms, total_tokens, input_tokens, cache_read_tokens, output_tokens, peak_ctx_tokens, dissent_count, rework_count, escalation_count, error_count, started_at_ns, completed_at_ns, created_at_ns, notes, bucket_id, wtu_consumed_est, quota_pct_at_claim, bucket_429_count, fari_schedule_sha256, flash_precheck_caught, wtu_avoided_est, worker_wtu, verifier_wtu, wtu_valid, wtu_version, stage_at_ns, treatment_pct, unit_key`

var experimentTrialMigratedCols = []struct {
	name string
	def  string
}{
	{name: "bucket_id", def: "TEXT NOT NULL DEFAULT ''"},
	{name: "wtu_consumed_est", def: "REAL NOT NULL DEFAULT 0"},
	{name: "quota_pct_at_claim", def: "REAL NOT NULL DEFAULT -1"},
	{name: "bucket_429_count", def: "INTEGER NOT NULL DEFAULT 0"},
	{name: "fari_schedule_sha256", def: "TEXT NOT NULL DEFAULT ''"},
	{name: "flash_precheck_caught", def: "INTEGER NOT NULL DEFAULT 0"},
	{name: "wtu_avoided_est", def: "REAL NOT NULL DEFAULT 0"},
	{name: "worker_wtu", def: "REAL NOT NULL DEFAULT 0"},
	{name: "verifier_wtu", def: "REAL NOT NULL DEFAULT 0"},
	{name: "wtu_valid", def: "INTEGER NOT NULL DEFAULT 0"},
	{name: "wtu_version", def: "INTEGER NOT NULL DEFAULT 0"},
	{name: "stage_at_ns", def: "INTEGER NOT NULL DEFAULT -1"},
	{name: "treatment_pct", def: "INTEGER NOT NULL DEFAULT -1"},
	{name: "unit_key", def: "TEXT NOT NULL DEFAULT ''"},
}

var experimentTrialsSchemaReady sync.Map // map[string]struct{} keyed by fmt.Sprintf("%p|%s", writeDB, dbPath)

// ExperimentWTUVersion identifies per-token (input + output) weighted usage.
// Version 0 predates role attribution and used a different scale.
const ExperimentWTUVersion = 1

// ExperimentTrial records a single task-level outcome in the unified
// jev_experiment_trials ledger.
// QuotaPctAtClaim records remaining bucket quota percentage at claim time;
// negative values (e.g. -1, also the SQLite DEFAULT for migrated rows) indicate
// unknown quota percentage.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentTrial struct {
	ArmVector           map[string]string `json:"arm_vector,omitempty"`
	TrialID             string            `json:"trial_id"`
	UnitKey             string            `json:"unit_key,omitempty"`
	ExperimentID        string            `json:"experiment_id"`
	Arm                 string            `json:"arm"`
	Mode                string            `json:"mode,omitempty"`
	SwarmID             string            `json:"swarm_id"`
	TaskName            string            `json:"task_name"`
	MemberName          string            `json:"member_name,omitempty"`
	Role                string            `json:"role,omitempty"`
	CostTier            string            `json:"cost_tier,omitempty"`
	ModelID             string            `json:"model_id,omitempty"`
	Notes               string            `json:"notes,omitempty"`
	BucketID            string            `json:"bucket_id,omitempty"`
	FariScheduleSHA256  string            `json:"fari_schedule_sha256,omitempty"`
	CostUSD             float64           `json:"cost_usd"`
	WTUVersion          int               `json:"wtu_version"`
	WorkerWTU           float64           `json:"worker_wtu"`
	VerifierWTU         float64           `json:"verifier_wtu"`
	StageAtNs           int64             `json:"stage_at_ns"`
	TreatmentPct        int               `json:"treatment_pct"`
	WTUConsumedEst      float64           `json:"wtu_consumed_est,omitempty"`
	QuotaPctAtClaim     float64           `json:"quota_pct_at_claim"`
	WTUAvoidedEst       float64           `json:"wtu_avoided_est,omitempty"`
	RuntimeEpoch        int64             `json:"runtime_epoch"`
	DurationMs          int64             `json:"duration_ms"`
	TotalTokens         int64             `json:"total_tokens"`
	InputTokens         int64             `json:"input_tokens"`
	CacheReadTokens     int64             `json:"cache_read_tokens"`
	OutputTokens        int64             `json:"output_tokens"`
	PeakCtxTokens       int64             `json:"peak_ctx_tokens"`
	StartedAtNs         int64             `json:"started_at_ns,omitempty"`
	CompletedAtNs       int64             `json:"completed_at_ns,omitempty"`
	CreatedAtNs         int64             `json:"created_at_ns"`
	DissentCount        int               `json:"dissent_count"`
	ReworkCount         int               `json:"rework_count"`
	EscalationCount     int               `json:"escalation_count"`
	ErrorCount          int               `json:"error_count"`
	Bucket429Count      int               `json:"bucket_429_count,omitempty"`
	Accepted            bool              `json:"accepted"`
	Gen1Accepted        bool              `json:"gen1_accepted"`
	CostValid           bool              `json:"cost_valid"`
	WTUValid            bool              `json:"wtu_valid"`
	FlashPrecheckCaught bool              `json:"flash_precheck_caught,omitempty"`
}

// ExperimentTrialFilter scopes Store.ListExperimentTrials queries.
type ExperimentTrialFilter struct {
	SwarmID      string `json:"swarm_id,omitempty"`
	ExperimentID string `json:"experiment_id,omitempty"`
	Arm          string `json:"arm,omitempty"`
	BucketID     string `json:"bucket_id,omitempty"`
	SinceNs      int64  `json:"since_ns,omitempty"`
	RuntimeEpoch int64  `json:"runtime_epoch,omitempty"`
	Limit        int    `json:"limit,omitempty"`
}

// ExperimentArmStats summarizes quality, error, cost, WTU, latency, context,
// and runtime-epoch counts for a single experiment arm (control or treatment).
// AcceptRate, Gen1AcceptRate, and ErrorRate are fractions in [0, 1].
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentArmStats struct {
	EpochCounts         map[int64]int  `json:"epoch_counts"`
	BucketCounts        map[string]int `json:"bucket_counts,omitempty"`
	AcceptRate          float64        `json:"accept_rate"`
	Gen1AcceptRate      float64        `json:"gen1_accept_rate"`
	ErrorRate           float64        `json:"error_rate"`
	MeanCostUSD         float64        `json:"mean_cost_usd"`
	MedianCostUSD       float64        `json:"median_cost_usd"`
	TrimmedMeanCostUSD  float64        `json:"trimmed_mean_cost_usd"`
	CostStdDevUSD       float64        `json:"cost_stddev_usd"`
	MeanDurationMs      float64        `json:"mean_duration_ms"`
	DurationStdDevMs    float64        `json:"duration_stddev_ms"`
	P95DurationMs       float64        `json:"p95_duration_ms"`
	AvgPeakCtxTokens    float64        `json:"avg_peak_ctx_tokens"`
	MeanWTUConsumed     float64        `json:"mean_wtu_consumed,omitempty"`
	TotalWTUConsumed    float64        `json:"total_wtu_consumed,omitempty"`
	WTUStdDev           float64        `json:"wtu_stddev,omitempty"`
	TotalWTUAvoidedEst  float64        `json:"total_wtu_avoided_est,omitempty"`
	N                   int            `json:"n"`
	Accepted            int            `json:"accepted"`
	Gen1Accepted        int            `json:"gen1_accepted"`
	ErrorTasks          int            `json:"error_tasks"`
	CostValidN          int            `json:"cost_valid_n"`
	WTUValidN           int            `json:"wtu_valid_n,omitempty"`
	TotalDissent        int            `json:"total_dissent"`
	TotalRework         int            `json:"total_rework"`
	TotalEscalations    int            `json:"total_escalations"`
	TotalBucket429s     int            `json:"total_bucket_429s,omitempty"`
	FlashPrecheckCaught int            `json:"flash_precheck_caught,omitempty"`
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
	if err := s.ensureExperimentTrialsColumns(ctx); err != nil {
		return err
	}
	experimentTrialsSchemaReady.Store(key, struct{}{})
	return nil
}

func (s *Store) ensureExperimentTrialsColumns(ctx context.Context) error {
	return s.ensureExperimentColumns(ctx, "jev_experiment_trials", experimentTrialMigratedCols)
}

// Only internal schema constants may supply table and column identifiers.
func (s *Store) ensureExperimentColumns(ctx context.Context, table string, columns []struct{ name, def string }) error {
	existing := make(map[string]bool)
	if err := retrySQLiteBusy(ctx, func() error {
		clear(existing)
		rows, qErr := s.writeDB.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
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
			existing[strings.ToLower(strings.TrimSpace(name))] = true
		}
		return rows.Err()
	}); err != nil {
		return fmt.Errorf("decisions: inspect %s columns: %w", table, err)
	}
	for _, col := range columns {
		if existing[col.name] {
			continue
		}
		stmt := fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", table, col.name, col.def)
		if err := retrySQLiteBusy(ctx, func() error {
			_, execErr := s.writeDB.ExecContext(ctx, stmt)
			if execErr != nil && strings.Contains(strings.ToLower(execErr.Error()), "duplicate column name") {
				return nil
			}
			return execErr
		}); err != nil {
			return fmt.Errorf("decisions: migrate %s add %s: %w", table, col.name, err)
		}
	}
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
	tr.UnitKey = strings.TrimSpace(tr.UnitKey)
	tr.Arm = strings.ToLower(strings.TrimSpace(tr.Arm))
	tr.Mode = strings.ToLower(strings.TrimSpace(tr.Mode))
	tr.SwarmID = strings.TrimSpace(tr.SwarmID)
	tr.TaskName = strings.TrimSpace(tr.TaskName)
	tr.MemberName = strings.TrimSpace(tr.MemberName)
	tr.Role = strings.TrimSpace(tr.Role)
	tr.CostTier = strings.TrimSpace(tr.CostTier)
	tr.ModelID = strings.TrimSpace(tr.ModelID)
	tr.Notes = strings.TrimSpace(tr.Notes)
	tr.BucketID = strings.TrimSpace(tr.BucketID)
	tr.FariScheduleSHA256 = strings.TrimSpace(tr.FariScheduleSHA256)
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
	// A caller may supply a complete standalone estimate without a role split.
	// Never infer that an unmeasured zero is real merely from a bucket ID.
	tr.WTUVersion = ExperimentWTUVersion
	if tr.WorkerWTU != 0 || tr.VerifierWTU != 0 {
		tr.WTUConsumedEst = tr.WorkerWTU + tr.VerifierWTU
	} else if tr.WTUConsumedEst > 0 {
		tr.WTUValid = true
	}
	for _, n := range []float64{tr.WorkerWTU, tr.VerifierWTU, tr.WTUConsumedEst} {
		if math.IsNaN(n) || math.IsInf(n, 0) || n < 0 {
			tr.WorkerWTU, tr.VerifierWTU, tr.WTUConsumedEst, tr.WTUValid = 0, 0, 0, false
			break
		}
	}
	if math.IsNaN(tr.QuotaPctAtClaim) || math.IsInf(tr.QuotaPctAtClaim, 0) {
		tr.QuotaPctAtClaim = -1
	}
	if math.IsNaN(tr.WTUAvoidedEst) || math.IsInf(tr.WTUAvoidedEst, 0) || tr.WTUAvoidedEst < 0 {
		tr.WTUAvoidedEst = 0
	}
	if tr.Bucket429Count < 0 {
		tr.Bucket429Count = 0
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
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
	var inserted bool
	if err := retrySQLiteBusy(ctx, func() error {
		res, execErr := s.writeDB.ExecContext(ctx, q,
			tr.TrialID, tr.ExperimentID, tr.Arm, tr.Mode, tr.SwarmID, tr.TaskName,
			tr.MemberName, tr.Role, tr.CostTier, tr.ModelID, tr.RuntimeEpoch, armVecJSON,
			boolToInt(tr.Accepted), boolToInt(tr.Gen1Accepted), tr.CostUSD, boolToInt(tr.CostValid),
			tr.DurationMs, tr.TotalTokens, tr.InputTokens, tr.CacheReadTokens, tr.OutputTokens,
			tr.PeakCtxTokens, tr.DissentCount, tr.ReworkCount, tr.EscalationCount, tr.ErrorCount,
			tr.StartedAtNs, tr.CompletedAtNs, tr.CreatedAtNs, tr.Notes,
			tr.BucketID, tr.WTUConsumedEst, tr.QuotaPctAtClaim, tr.Bucket429Count,
			tr.FariScheduleSHA256, boolToInt(tr.FlashPrecheckCaught), tr.WTUAvoidedEst,
			tr.WorkerWTU, tr.VerifierWTU, boolToInt(tr.WTUValid), tr.WTUVersion, tr.StageAtNs, tr.TreatmentPct, tr.UnitKey,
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
		tr                                    ExperimentTrial
		armVecJSON                            string
		acc, gen1, costValidIn, flashCaughtIn int
	)
	if err := sc.Scan(
		&tr.TrialID, &tr.ExperimentID, &tr.Arm, &tr.Mode, &tr.SwarmID, &tr.TaskName,
		&tr.MemberName, &tr.Role, &tr.CostTier, &tr.ModelID, &tr.RuntimeEpoch, &armVecJSON,
		&acc, &gen1, &tr.CostUSD, &costValidIn,
		&tr.DurationMs, &tr.TotalTokens, &tr.InputTokens, &tr.CacheReadTokens, &tr.OutputTokens,
		&tr.PeakCtxTokens, &tr.DissentCount, &tr.ReworkCount, &tr.EscalationCount, &tr.ErrorCount,
		&tr.StartedAtNs, &tr.CompletedAtNs, &tr.CreatedAtNs, &tr.Notes,
		&tr.BucketID, &tr.WTUConsumedEst, &tr.QuotaPctAtClaim, &tr.Bucket429Count,
		&tr.FariScheduleSHA256, &flashCaughtIn, &tr.WTUAvoidedEst,
		&tr.WorkerWTU, &tr.VerifierWTU, &tr.WTUValid, &tr.WTUVersion, &tr.StageAtNs, &tr.TreatmentPct, &tr.UnitKey,
	); err != nil {
		return ExperimentTrial{}, err
	}
	tr.Accepted = acc != 0
	tr.Gen1Accepted = gen1 != 0
	tr.CostValid = costValidIn != 0
	tr.FlashPrecheckCaught = flashCaughtIn != 0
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
	if sid := strings.TrimSpace(filter.SwarmID); sid != "" {
		where, args = append(where, "swarm_id = ?"), append(args, sid)
	}
	if id := strings.TrimSpace(filter.ExperimentID); id != "" {
		where, args = append(where, "experiment_id = ?"), append(args, id)
	}
	if arm := strings.ToLower(strings.TrimSpace(filter.Arm)); arm != "" {
		where, args = append(where, "arm = ?"), append(args, arm)
	}
	if b := strings.TrimSpace(filter.BucketID); b != "" {
		where, args = append(where, "bucket_id = ?"), append(args, b)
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
	stats  ExperimentArmStats
	trials []F5ExpTrialIn
}

func newArmStatsAccum() armStatsAccum {
	return armStatsAccum{
		stats: ExperimentArmStats{EpochCounts: map[int64]int{}, BucketCounts: map[string]int{}},
	}
}

func (a *armStatsAccum) add(
	accepted, gen1 bool, costUSD float64, costValid bool, durationMs, peakCtx, epoch int64,
	dissent, rework, escalation, errCount int, bucketID string, wtuConsumed float64,
	wtuValid bool, bucket429 int, flashCaught bool, wtuAvoided float64,
) {
	if bid := strings.TrimSpace(bucketID); bid != "" {
		a.stats.BucketCounts[bid]++
	}
	a.stats.EpochCounts[epoch]++
	a.trials = append(a.trials, F5ExpTrialIn{
		Accepted: accepted, Gen1: gen1, CostUsd: costUSD, CostValid: costValid,
		DurationMs: durationMs, PeakCtx: peakCtx, Dissent: int64(dissent), Rework: int64(rework),
		Escalation: int64(escalation), ErrCount: int64(errCount), WtuConsumed: wtuConsumed,
		WtuValid: wtuValid, Bucket429: int64(bucket429), FlashCaught: flashCaught, WtuAvoided: wtuAvoided,
	})
}

func meanAndSampleStdDev(vals []float64) (mean, stddev float64) {
	if len(vals) == 0 {
		return 0, 0
	}
	if len(vals) <= 8192 {
		if r, err := TryF5MeanAndSampleStddev(vals); err == nil {
			return r.F0, r.F1
		}
	}
	var sum, sq float64
	for _, v := range vals {
		sum += v
	}
	mean = sum / float64(len(vals))
	if len(vals) < 2 {
		return mean, 0
	}
	for _, v := range vals {
		d := v - mean
		sq += d * d
	}
	return mean, math.Sqrt(sq / float64(len(vals)-1))
}

func (a *armStatsAccum) finish() ExperimentArmStats {
	st := a.stats
	if len(a.trials) == 0 {
		return st
	}
	var o F5ExpArmAggOut
	if len(a.trials) <= 4096 {
		o, _ = TryF5SummarizeExperimentArm(a.trials)
	} else {
		var costs, durations, wtus []float64
		chunks := make([]F5ExpArmAggOut, 0, (len(a.trials)+4095)/4096)
		for off := 0; off < len(a.trials); off += 4096 {
			ch := a.trials[off:min(len(a.trials), off+4096)]
			c, _ := TryF5SummarizeExperimentArm(ch)
			chunks = append(chunks, c)
			for _, t := range ch {
				if t.CostValid && !math.IsNaN(t.CostUsd) && !math.IsInf(t.CostUsd, 0) && t.CostUsd >= 0 {
					costs = append(costs, t.CostUsd)
				}
				durations = append(durations, float64(t.DurationMs))
				if t.WtuValid && t.WtuConsumed >= 0 && !math.IsInf(t.WtuConsumed, 0) {
					wtus = append(wtus, t.WtuConsumed)
				}
			}
		}
		for len(chunks) > 256 {
			next := make([]F5ExpArmAggOut, 0, (len(chunks)+255)/256)
			for off := 0; off < len(chunks); off += 256 {
				mc, _ := TryF5MergeExperimentArmChunks(chunks[off:min(len(chunks), off+256)])
				next = append(next, mc)
			}
			chunks = next
		}
		o, _ = TryF5MergeExperimentArmChunks(chunks)
		o.MeanDurationMs, o.DurationStdDevMs = meanAndSampleStdDev(durations)
		o.P95DurationMs = percentileFloat64(durations, 0.95)
		if len(costs) > 0 {
			o.MeanCostUsd, o.CostStdDevUsd = meanAndSampleStdDev(costs)
			o.MedianCostUsd, o.TrimmedMeanCostUsd = percentileFloat64(costs, 0.50), o.MeanCostUsd
			if len(costs) >= taperTrimmedMeanMinN {
				o.TrimmedMeanCostUsd = trimmedMean10Float64(costs)
			}
		}
		if len(wtus) > 0 {
			o.MeanWtuConsumed, o.WtuStdDev = meanAndSampleStdDev(wtus)
		}
	}
	st.N, st.Accepted, st.Gen1Accepted, st.ErrorTasks = int(o.N), int(o.Accepted), int(o.Gen1Accepted), int(o.ErrorTasks)
	st.CostValidN, st.TotalBucket429s, st.FlashPrecheckCaught = int(o.CostValidN), int(o.TotalBucket429s), int(o.FlashPrecheckCaught)
	st.TotalWTUAvoidedEst, st.WTUValidN, st.TotalWTUConsumed = o.TotalWtuAvoidedEst, int(o.WtuValidN), o.TotalWtuConsumed
	st.TotalDissent, st.TotalRework, st.TotalEscalations = int(o.TotalDissent), int(o.TotalRework), int(o.TotalEscalations)
	st.AcceptRate, st.Gen1AcceptRate, st.ErrorRate, st.AvgPeakCtxTokens = o.AcceptRate, o.Gen1AcceptRate, o.ErrorRate, o.AvgPeakCtxTokens
	st.MeanDurationMs, st.DurationStdDevMs, st.P95DurationMs = o.MeanDurationMs, o.DurationStdDevMs, o.P95DurationMs
	st.MeanCostUSD, st.CostStdDevUSD, st.MedianCostUSD, st.TrimmedMeanCostUSD = o.MeanCostUsd, o.CostStdDevUsd, o.MedianCostUsd, o.TrimmedMeanCostUsd
	st.MeanWTUConsumed, st.WTUStdDev = o.MeanWtuConsumed, o.WtuStdDev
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
		Control:      ExperimentArmStats{EpochCounts: map[int64]int{}, BucketCounts: map[string]int{}},
		Treatment:    ExperimentArmStats{EpochCounts: map[int64]int{}, BucketCounts: map[string]int{}},
		SinceNs:      sinceNs,
	}
	ctx, err := s.prepareExperimentTrialsOp(ctx, true)
	if err != nil || id == "" {
		return empty, err
	}
	q := `SELECT arm, runtime_epoch, accepted, gen1_accepted, cost_usd, cost_valid,
		duration_ms, peak_ctx_tokens, dissent_count, rework_count, escalation_count, error_count,
		bucket_id, wtu_consumed_est, bucket_429_count, flash_precheck_caught, wtu_avoided_est, wtu_valid, wtu_version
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
			wtuValid                                         bool
			wtuVersion                                       int
			arm, bucketID                                    string
			epoch, durationMs, peakCtx                       int64
			acc, gen1, costValidIn, bucket429, flashCaughtIn int
			dissent, rework, escalation, errCount            int
			costUSD, wtuConsumed, wtuAvoided                 float64
		)
		if err := rows.Scan(
			&arm, &epoch, &acc, &gen1, &costUSD, &costValidIn,
			&durationMs, &peakCtx, &dissent, &rework, &escalation, &errCount,
			&bucketID, &wtuConsumed, &bucket429, &flashCaughtIn, &wtuAvoided, &wtuValid, &wtuVersion,
		); err != nil {
			return empty, err
		}
		switch strings.ToLower(strings.TrimSpace(arm)) {
		case ArmControl:
			ctrl.add(
				acc != 0, gen1 != 0, costUSD, costValidIn != 0, durationMs, peakCtx, epoch,
				dissent, rework, escalation, errCount,
				bucketID, wtuConsumed, wtuValid && wtuVersion == ExperimentWTUVersion, bucket429, flashCaughtIn != 0, wtuAvoided,
			)
			empty.EpochCounts[epoch]++
		case ArmTreatment:
			treat.add(
				acc != 0, gen1 != 0, costUSD, costValidIn != 0, durationMs, peakCtx, epoch,
				dissent, rework, escalation, errCount,
				bucketID, wtuConsumed, wtuValid && wtuVersion == ExperimentWTUVersion, bucket429, flashCaughtIn != 0, wtuAvoided,
			)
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
