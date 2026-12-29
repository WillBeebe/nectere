package decisions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

const experimentEvalSchema = `
CREATE TABLE IF NOT EXISTS jev_experiment_transitions (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	experiment_id TEXT NOT NULL,
	action TEXT NOT NULL,
	from_state TEXT NOT NULL,
	to_state TEXT NOT NULL,
	from_pct INTEGER NOT NULL,
	to_pct INTEGER NOT NULL,
	runtime_epoch INTEGER NOT NULL,
	actor TEXT NOT NULL DEFAULT 'experimenter',
	reason TEXT NOT NULL DEFAULT '',
	evaluation_json TEXT NOT NULL DEFAULT '{}',
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_exp_trans_exp_ts ON jev_experiment_transitions(experiment_id, created_at_ns);
`

const (
	defaultExperimentTransitionActor = "experimenter"
	defaultSRMAlpha                  = 0.001
	hardGuardrailAcceptPAlpha        = 0.05
	evalFloatEps                     = 1e-12
)

var (
	experimentEvalSchemaReady sync.Map // map[string]struct{} keyed by fmt.Sprintf("%p|%s", writeDB, dbPath)

	// ErrExperimentStateConflict indicates ApplyEvaluationAction rejected a stale
	// or invalid evaluation because the experiment is no longer in an active state
	// or its state, treatment_pct, or updated_at_ns changed concurrently.
	ErrExperimentStateConflict = errors.New("decisions: experiment state conflict")
)

// ExperimentAction identifies the decision produced by EvaluateExperiment.
type ExperimentAction = string

// Valid ExperimentAction values.
const (
	ExperimentActionHold                    ExperimentAction = "hold"
	ExperimentActionRampUp                  ExperimentAction = "ramp_up"
	ExperimentActionRampDown                ExperimentAction = "ramp_down"
	ExperimentActionStartBake               ExperimentAction = "start_bake"
	ExperimentActionAwaitGraduationApproval ExperimentAction = "await_graduation_approval"
	ExperimentActionGraduate                ExperimentAction = "graduate"
	ExperimentActionRollBack                ExperimentAction = "roll_back"
	ExperimentActionKill                    ExperimentAction = "kill"
)

// SRMResult captures the exact 1-df Pearson chi-square Sample Ratio Mismatch test.
type SRMResult struct {
	Source            string  `json:"source,omitempty"`
	StageAtNs         int64   `json:"stage_at_ns,omitempty"`
	Chi2              float64 `json:"chi2"`
	PValue            float64 `json:"p_value"`
	Alpha             float64 `json:"alpha"`
	ExpectedControl   float64 `json:"expected_control"`
	ExpectedTreatment float64 `json:"expected_treatment"`
	ControlN          int     `json:"control_n"`
	TreatmentN        int     `json:"treatment_n"`
	TreatmentPct      int     `json:"treatment_pct"`
	Checked           bool    `json:"checked"`
	Detected          bool    `json:"detected"`
}

// ExperimentArmCompletion separates the current stage from earlier units
// that first finished during this stage. Rate is a fraction when observable.
type ExperimentArmCompletion struct {
	Rate      *float64 `json:"rate,omitempty"`
	Assigned  int      `json:"assigned"`
	Completed int      `json:"completed"`
	Late      int      `json:"late"`
}

// ExperimentCompletion is descriptive only. RateDelta is treatment minus
// control and is absent when either denominator or outcome linkage is missing.
type ExperimentCompletion struct {
	Control        ExperimentArmCompletion `json:"control"`
	Treatment      ExperimentArmCompletion `json:"treatment"`
	RateDelta      *float64                `json:"rate_delta,omitempty"`
	UnlinkedTrials int                     `json:"unlinked_trials"`
}

// ExperimentPValues holds always-valid mSPRT p-values in [0, 1] across tracked metrics.
type ExperimentPValues struct {
	AcceptRate     float64 `json:"accept_rate"`
	Gen1AcceptRate float64 `json:"gen1_accept_rate"`
	CostUSD        float64 `json:"cost_usd"`
	DurationMs     float64 `json:"duration_ms"`
	WTUConsumedEst float64 `json:"wtu_consumed_est"`
}

// ExperimentEvaluation describes the recommended lifecycle action and supporting
// statistical evidence for an experiment at a point in time.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentEvaluation struct {
	ControllerAdvice      string                `json:"controller_advice,omitempty"`
	ControllerReceipt     string                `json:"controller_receipt,omitempty"`
	ExperimentID          string                `json:"experiment_id"`
	FlagKey               string                `json:"flag_key"`
	PrimaryMetric         string                `json:"primary_metric"`
	Action                ExperimentAction      `json:"action"`
	Reason                string                `json:"reason"`
	FromState             ExperimentState       `json:"from_state"`
	ToState               ExperimentState       `json:"to_state"`
	ManagedBy             string                `json:"managed_by,omitempty"`
	Creator               string                `json:"creator,omitempty"`
	PolicyRev             string                `json:"policy_rev,omitempty"`
	OutcomeClassification string                `json:"outcome_classification,omitempty"`
	ExpiryReason          string                `json:"expiry_reason,omitempty"`
	GuardrailBreaches     []string              `json:"guardrail_breaches,omitempty"`
	BakeStats             *ExperimentStats      `json:"bake_stats,omitempty"`
	Completion            *ExperimentCompletion `json:"completion,omitempty"`
	Stats                 ExperimentStats       `json:"stats"`
	SRM                   SRMResult             `json:"srm"`
	EvaluatedAtNs         int64                 `json:"evaluated_at_ns"`
	ObservedUpdatedAtNs   int64                 `json:"observed_updated_at_ns,omitempty"`
	ExperimentEpoch       int64                 `json:"experiment_epoch"`
	CurrentEpoch          int64                 `json:"current_epoch"`
	PValues               ExperimentPValues     `json:"p_values"`
	AcceptDeltaPP         float64               `json:"accept_delta_pp"`
	Gen1AcceptDeltaPP     float64               `json:"gen1_accept_delta_pp"`
	ErrorDeltaPP          float64               `json:"error_delta_pp"`
	CostSavedPct          float64               `json:"cost_saved_pct"`
	WTUSavedPct           float64               `json:"wtu_saved_pct,omitempty"`
	DurationSavedPct      float64               `json:"duration_saved_pct"`
	P95DurationDeltaPct   float64               `json:"p95_duration_delta_pct"`
	BakeElapsedHours      float64               `json:"bake_elapsed_hours,omitempty"`
	FromPct               int                   `json:"from_pct"`
	ToPct                 int                   `json:"to_pct"`
	OpenGaps              int                   `json:"open_gaps,omitempty"`
	EpochDriftWarning     bool                  `json:"epoch_drift_warning"`
}

// ExperimentTransition records an applied state/percentage transition row in
// jev_experiment_transitions.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentTransition struct {
	ExperimentID   string           `json:"experiment_id"`
	Action         ExperimentAction `json:"action"`
	FromState      ExperimentState  `json:"from_state"`
	ToState        ExperimentState  `json:"to_state"`
	Actor          string           `json:"actor"`
	Reason         string           `json:"reason,omitempty"`
	EvaluationJSON string           `json:"evaluation_json,omitempty"`
	ID             int64            `json:"id"`
	RuntimeEpoch   int64            `json:"runtime_epoch"`
	CreatedAtNs    int64            `json:"created_at_ns"`
	FromPct        int              `json:"from_pct"`
	ToPct          int              `json:"to_pct"`
}

func clampUnitProb(p float64) float64 {
	v, err := TryF5ClampUnitProb(p)
	if err != nil {
		return 1.0
	}
	return v
}

// CheckSRM runs an exact 1-df Pearson chi-square test comparing observed
// (controlN, treatmentN) against treatmentPct using math.Erfc(math.Sqrt(chi2/2)).
// When treatmentPct is outside (0, 100), either count is negative, or total is 0,
// it returns Checked=false, Detected=false, PValue=1.0.
func CheckSRM(controlN, treatmentN, treatmentPct int, alpha float64) SRMResult {
	o, err := TryF5CheckSrm(int64(controlN), int64(treatmentN), int64(treatmentPct), alpha)
	if err != nil {
		return SRMResult{PValue: 1.0, Alpha: normalizeUnitOpenFloat(alpha, defaultSRMAlpha), ControlN: controlN, TreatmentN: treatmentN, TreatmentPct: treatmentPct}
	}
	return SRMResult{
		Chi2: o.Chi2, PValue: o.PValue, Alpha: o.Alpha, ExpectedControl: o.ExpectedControl, ExpectedTreatment: o.ExpectedTreatment,
		ControlN: int(o.ControlN), TreatmentN: int(o.TreatmentN), TreatmentPct: int(o.TreatmentPct), Checked: o.Checked, Detected: o.Detected,
	}
}

// stageEvidence counts first assignments, including units that haven't finished.
// Sticky assignments remain in their original stage across ramps and rework.
// Older databases have assignment timestamps but no stage stamp. Only when
// there are no assignment records at all do we approximate from trial starts.
func (s *Store) stageEvidence(ctx context.Context, exp ExperimentSpec, stats ExperimentStats, alpha float64, nowNs int64) (SRMResult, *ExperimentCompletion, error) {
	var total int
	var done ExperimentCompletion
	stage := exp.LastTransitionAtNs
	// Aggregate before the join so repeated outcomes cannot multiply an
	// assignment or move its first completion across the stage boundary.
	err := s.readDB.QueryRowContext(ctx, `
		WITH outcomes AS (
			SELECT unit_key, arm, MIN(completed_at_ns) AS first_done
			FROM jev_experiment_trials
			WHERE experiment_id = :id AND unit_key <> '' AND completed_at_ns BETWEEN 1 AND :now
			GROUP BY unit_key, arm
		), cohort AS (
			SELECT unit_key, arm,
			       CASE WHEN stage_at_ns < 0 THEN assigned_at_ns >= :stage
			            ELSE stage_at_ns = :stage AND treatment_pct = :pct END AS current_stage,
			       CASE WHEN stage_at_ns < 0 THEN assigned_at_ns ELSE stage_at_ns END < :stage AS earlier
			FROM jev_experiment_assignments WHERE experiment_id = :id
		)
		SELECT COUNT(*),
		       COUNT(*) FILTER (WHERE current_stage AND arm='control'),
		       COUNT(*) FILTER (WHERE current_stage AND arm='treatment'),
		       COUNT(*) FILTER (WHERE current_stage AND arm='control' AND first_done >= :stage),
		       COUNT(*) FILTER (WHERE current_stage AND arm='treatment' AND first_done >= :stage),
		       COUNT(*) FILTER (WHERE earlier AND arm='control' AND first_done >= :stage),
		       COUNT(*) FILTER (WHERE earlier AND arm='treatment' AND first_done >= :stage),
		       (SELECT COUNT(*) FROM jev_experiment_trials WHERE experiment_id = :id
		           AND (completed_at_ns <= 0 OR (unit_key = '' AND completed_at_ns BETWEEN :stage AND :now)))
		FROM cohort LEFT JOIN outcomes USING (unit_key, arm)`,
		sql.Named("id", exp.ID), sql.Named("now", nowNs),
		sql.Named("stage", stage), sql.Named("pct", exp.TreatmentPct)).Scan(
		&total, &done.Control.Assigned, &done.Treatment.Assigned, &done.Control.Completed,
		&done.Treatment.Completed, &done.Control.Late, &done.Treatment.Late, &done.UnlinkedTrials)
	if err != nil {
		return SRMResult{}, nil, fmt.Errorf("decisions: count stage assignments: %w", err)
	}
	if total == 0 {
		control, treatment := stats.Control.N, stats.Treatment.N
		if stage > 0 {
			err = s.readDB.QueryRowContext(ctx, `
				SELECT COUNT(*) FILTER (WHERE arm='control'), COUNT(*) FILTER (WHERE arm='treatment')
				FROM jev_experiment_trials WHERE experiment_id = ?
				AND CASE WHEN started_at_ns > 0 THEN started_at_ns ELSE created_at_ns END >= ?`,
				exp.ID, stage).Scan(&control, &treatment)
			if err != nil {
				return SRMResult{}, nil, fmt.Errorf("decisions: count stage outcomes: %w", err)
			}
		}
		res := CheckSRM(control, treatment, exp.TreatmentPct, alpha)
		res.Source, res.StageAtNs = "trials", stage
		return res, nil, nil
	}
	if done.UnlinkedTrials == 0 {
		for _, arm := range []*ExperimentArmCompletion{&done.Control, &done.Treatment} {
			if arm.Assigned > 0 {
				rate := float64(arm.Completed) / float64(arm.Assigned)
				arm.Rate = &rate
			}
		}
		if done.Control.Rate != nil && done.Treatment.Rate != nil {
			delta := *done.Treatment.Rate - *done.Control.Rate
			done.RateDelta = &delta
		}
	}
	res := CheckSRM(done.Control.Assigned, done.Treatment.Assigned, exp.TreatmentPct, alpha)
	res.Source, res.StageAtNs = "assignments", stage
	return res, &done, nil
}

// MSPRTContinuous computes the Johari et al. (2017) two-sample normal mixture
// sequential probability ratio test (mSPRT) always-valid p-value min(1, 1/Lambda)
// for H0: mu2 - mu1 = 0 under mixing prior delta ~ N(0, tau2), where tau2 is in
// squared metric units. Evaluated in log-space and clamped to [0, 1]; returns
// 1.0 safely when n1 < 2, n2 < 2, tau2 <= 0, variance <= 0, or inputs are non-finite.
func MSPRTContinuous(n1 int, mean1, var1 float64, n2 int, mean2, var2 float64, tau2 float64) float64 {
	v, err := TryF5MsprtContinuous(int64(n1), mean1, var1, int64(n2), mean2, var2, tau2)
	if err != nil {
		return 1.0
	}
	return v
}

// MSPRTProportion computes the two-sample Bernoulli normal-approximation mSPRT
// always-valid p-value using variance p1*(1-p1)/n1 + p2*(1-p2)/n2, clamped to
// [0, 1]. Returns 1.0 when n1 < 2, n2 < 2, counts are out of range, tau2 <= 0,
// or pooled variance <= 0.
func MSPRTProportion(n1, k1, n2, k2 int, tau2 float64) float64 {
	v, err := TryF5MsprtProportion(int64(n1), int64(k1), int64(n2), int64(k2), tau2)
	if err != nil {
		return 1.0
	}
	return v
}

func (s *Store) ensureExperimentEvalSchema(ctx context.Context) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := fmt.Sprintf("%p|%s", s.writeDB, s.dbPath)
	if _, ok := experimentEvalSchemaReady.Load(key); ok {
		return nil
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, experimentEvalSchema)
		return execErr
	}); err != nil {
		return fmt.Errorf("decisions: init jev_experiment_transitions schema: %w", err)
	}
	experimentEvalSchemaReady.Store(key, struct{}{})
	return nil
}

func (s *Store) ensureAllExperimentSchemas(ctx context.Context) (context.Context, error) {
	if s == nil || s.closed.Load() || s.writeDB == nil || s.readDB == nil {
		return ctx, errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureExperimentSchema(ctx); err != nil {
		return ctx, err
	}
	if err := s.ensureExperimentTrialsSchema(ctx); err != nil {
		return ctx, err
	}
	if err := s.ensureExperimentFeedSchema(ctx); err != nil {
		return ctx, err
	}
	return ctx, s.ensureExperimentEvalSchema(ctx)
}

func insertExperimentTransitionTx(ctx context.Context, tx *sql.Tx, tr ExperimentTransition) (ExperimentTransition, error) {
	tr.ExperimentID = strings.TrimSpace(tr.ExperimentID)
	tr.Action = strings.ToLower(strings.TrimSpace(tr.Action))
	tr.FromState = strings.ToLower(strings.TrimSpace(tr.FromState))
	tr.ToState = strings.ToLower(strings.TrimSpace(tr.ToState))
	tr.Actor = strings.TrimSpace(tr.Actor)
	tr.Reason = strings.TrimSpace(tr.Reason)
	if tr.ExperimentID == "" || tr.Action == "" || tr.FromState == "" || tr.ToState == "" {
		return ExperimentTransition{}, fmt.Errorf("%w: transition requires experiment_id, action, from_state, and to_state", ErrInvalidExperiment)
	}
	if tr.Actor == "" {
		tr.Actor = defaultExperimentTransitionActor
	}
	if strings.TrimSpace(tr.EvaluationJSON) == "" {
		tr.EvaluationJSON = "{}"
	}
	if tr.CreatedAtNs <= 0 {
		tr.CreatedAtNs = time.Now().UTC().UnixNano()
	}
	if tr.RuntimeEpoch <= 0 {
		tr.RuntimeEpoch = 1
	}
	res, err := tx.ExecContext(ctx, `
		INSERT INTO jev_experiment_transitions (
			experiment_id, action, from_state, to_state, from_pct, to_pct,
			runtime_epoch, actor, reason, evaluation_json, created_at_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, tr.ExperimentID, tr.Action, tr.FromState, tr.ToState, tr.FromPct, tr.ToPct,
		tr.RuntimeEpoch, tr.Actor, tr.Reason, tr.EvaluationJSON, tr.CreatedAtNs)
	if err != nil {
		return ExperimentTransition{}, err
	}
	tr.ID, err = res.LastInsertId()
	return tr, err
}

// RecordExperimentTransition appends a transition audit record to
// jev_experiment_transitions and returns it with its assigned ID.
func (s *Store) RecordExperimentTransition(ctx context.Context, tr ExperimentTransition) (*ExperimentTransition, error) {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return nil, errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureExperimentEvalSchema(ctx); err != nil {
		return nil, err
	}
	needEpoch := tr.RuntimeEpoch <= 0
	if needEpoch {
		_ = s.ensureExperimentSchema(ctx)
	}
	var saved ExperimentTransition
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		cur := tr
		if needEpoch {
			if ep, epErr := currentRuntimeEpochNumTx(ctx, tx); epErr == nil && ep > 0 {
				cur.RuntimeEpoch = ep
			}
		}
		var err error
		saved, err = insertExperimentTransitionTx(ctx, tx, cur)
		return err
	}); err != nil {
		return nil, fmt.Errorf("decisions: record experiment transition: %w", err)
	}
	s.maybeMaintain(ctx)
	return &saved, nil
}

// ListExperimentTransitions returns audit transitions for experimentID (or all
// experiments when empty), ordered newest first.
func (s *Store) ListExperimentTransitions(ctx context.Context, experimentID string, limit int) ([]ExperimentTransition, error) {
	if s == nil || s.closed.Load() || s.readDB == nil || s.writeDB == nil {
		return nil, errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureExperimentEvalSchema(ctx); err != nil {
		return nil, err
	}
	q := `SELECT id, experiment_id, action, from_state, to_state, from_pct, to_pct,
		runtime_epoch, actor, reason, evaluation_json, created_at_ns
		FROM jev_experiment_transitions`
	var args []any
	if id := strings.TrimSpace(experimentID); id != "" {
		q += ` WHERE experiment_id = ?`
		args = append(args, id)
	}
	q += ` ORDER BY created_at_ns DESC, id DESC`
	if limit > 0 {
		q += ` LIMIT ?`
		args = append(args, limit)
	}
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return nil, fmt.Errorf("decisions: list experiment transitions: %w", err)
	}
	defer rows.Close()

	out := []ExperimentTransition{}
	for rows.Next() {
		var tr ExperimentTransition
		if err := rows.Scan(
			&tr.ID, &tr.ExperimentID, &tr.Action, &tr.FromState, &tr.ToState,
			&tr.FromPct, &tr.ToPct, &tr.RuntimeEpoch, &tr.Actor, &tr.Reason,
			&tr.EvaluationJSON, &tr.CreatedAtNs,
		); err != nil {
			return nil, err
		}
		out = append(out, tr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate experiment transitions: %w", err)
	}
	return out, nil
}

func toF5ExpArmStats(a ExperimentArmStats) F5ExpArmStatsIn {
	return F5ExpArmStatsIn{
		N: int64(a.N), Accepted: int64(a.Accepted), Gen1Accepted: int64(a.Gen1Accepted),
		CostValidN: int64(a.CostValidN), WtuValidN: int64(a.WTUValidN), AcceptRate: a.AcceptRate,
		Gen1AcceptRate: a.Gen1AcceptRate, ErrorRate: a.ErrorRate, MeanCostUsd: a.MeanCostUSD,
		CostStdDevUsd: a.CostStdDevUSD, TrimmedMeanCostUsd: a.TrimmedMeanCostUSD, MeanDurationMs: a.MeanDurationMs,
		DurationStdDevMs: a.DurationStdDevMs, P95DurationMs: a.P95DurationMs, MeanWtuConsumed: a.MeanWTUConsumed, WtuStdDev: a.WTUStdDev,
	}
}

func formatHardBreaches(hg F5HardGuardrailOut) []string {
	var breaches []string
	if hg.AcceptDropBreach {
		breaches = append(breaches, fmt.Sprintf("hard_accept_drop: -%.1fpp (p=%.4f)", hg.AcceptDrop*100, hg.AcceptP))
	}
	if hg.ErrorSpikeBreach {
		breaches = append(breaches, fmt.Sprintf("hard_error_spike: +%.1fpp", hg.ErrorSpike*100))
	}
	return breaches
}

func formatPrimaryWin(w F5PrimaryWinOut) string {
	switch w.MetricCode {
	case "cost_saved":
		return fmt.Sprintf("primary_win: cost_saved=%.2f%% (p=%.4f)", w.Value, w.PValue)
	case "accept_lift":
		return fmt.Sprintf("primary_win: accept_lift=+%.2fpp (p=%.4f)", w.Value*100, w.PValue)
	case "gen1_accept_lift":
		return fmt.Sprintf("primary_win: gen1_accept_lift=+%.2fpp (p=%.4f)", w.Value*100, w.PValue)
	case "duration_saved":
		return fmt.Sprintf("primary_win: duration_saved=%.2f%% (p=%.4f)", w.Value, w.PValue)
	case "wtu_saved":
		return fmt.Sprintf("primary_win: wtu_saved=%.2f%% (p=%.4f)", w.Value, w.PValue)
	default:
		return ""
	}
}

func metricPriorScale(ctrlMean, ctrlStd, treatStd float64) float64 {
	v, err := TryF5MetricPriorScale(ctrlMean, ctrlStd, treatStd)
	if err != nil {
		return 1.0
	}
	return v
}

func checkHardGuardrails(ctrl, treat ExperimentArmStats, cfg ExperimentConfig) []string {
	hg, err := TryF5CheckHardGuardrails(toF5ExpArmStats(ctrl), toF5ExpArmStats(treat), toF5ExperimentConfig(cfg))
	if err != nil {
		return nil
	}
	return formatHardBreaches(hg)
}

func prevRampRung(steps []int, curPct int) int {
	rs := toF5ExperimentConfig(ExperimentConfig{RampSteps: steps}).RampSteps
	v, err := TryF5PrevRampRung(rs, int64(curPct))
	if err != nil {
		return 0
	}
	return int(v)
}

func nextRampRung(steps []int, curPct int) int {
	rs := toF5ExperimentConfig(ExperimentConfig{RampSteps: steps}).RampSteps
	v, err := TryF5NextRampRung(rs, int64(curPct))
	if err != nil {
		return 100
	}
	return int(v)
}

func isWTUPrimaryMetric(metric string) bool {
	ok, err := TryF5IsWtuPrimaryMetric(decFariNorm(metric, 128))
	return err == nil && ok
}

func wtuValidRatio(arm ExperimentArmStats) float64 {
	v, err := TryF5WtuValidRatio(int64(arm.N), int64(arm.WTUValidN))
	if err != nil {
		return 0
	}
	return v
}

func wtuValidGateReason(prefix string, armName string, arm ExperimentArmStats, minRatio float64) (string, bool) {
	ratio := wtuValidRatio(arm)
	if ratio+evalFloatEps >= minRatio {
		return "", true
	}
	return fmt.Sprintf("%swtu_valid_gate_blocked: %s wtu_valid=%.1f%% < %.1f%% (%d/%d)",
		prefix, armName, ratio*100, minRatio*100, arm.WTUValidN, arm.N), false
}

func checkPrimaryMetricWin(eval ExperimentEvaluation, cfg ExperimentConfig) (bool, string) {
	w, err := TryF5CheckPrimaryMetricWin(
		decFariNorm(eval.PrimaryMetric, 128), toF5ExpArmStats(eval.Stats.Control), toF5ExpArmStats(eval.Stats.Treatment),
		toF5ExperimentConfig(cfg), eval.PValues.AcceptRate, eval.PValues.Gen1AcceptRate, eval.PValues.CostUSD,
		eval.PValues.DurationMs, eval.PValues.WTUConsumedEst, eval.AcceptDeltaPP, eval.Gen1AcceptDeltaPP,
		eval.CostSavedPct, eval.DurationSavedPct, eval.WTUSavedPct,
	)
	if err != nil || !w.Won {
		return false, ""
	}
	return true, formatPrimaryWin(w)
}

// EvaluateExperiment computes the pure decision recommendation for experimentID
// at time now without mutating jev_experiments.
//
// For continuous metrics (cost_usd, duration_ms), cfg.MSPRTTau is interpreted
// as a relative effect-size standard deviation scaled by the control mean (or
// max arm stddev when control mean <= 0) so the prior stays dimensionless.
func (s *Store) EvaluateExperiment(ctx context.Context, experimentID string, now time.Time) (ExperimentEvaluation, error) {
	ctx, err := s.ensureAllExperimentSchemas(ctx)
	if err != nil {
		return ExperimentEvaluation{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	exp, err := s.GetExperiment(ctx, experimentID)
	if err != nil {
		return ExperimentEvaluation{}, err
	}
	curEpoch, err := s.CurrentRuntimeEpoch(ctx)
	if err != nil {
		return ExperimentEvaluation{}, err
	}
	stats, err := s.AggregateExperimentStats(ctx, exp.ID, 0)
	if err != nil {
		return ExperimentEvaluation{}, err
	}
	cfg := exp.Config.Normalize()
	nowNs := now.UTC().UnixNano()
	eval := ExperimentEvaluation{
		ExperimentID:        exp.ID,
		FlagKey:             exp.FlagKey,
		PrimaryMetric:       exp.PrimaryMetric,
		Action:              ExperimentActionHold,
		FromState:           exp.State,
		ToState:             exp.State,
		Stats:               stats,
		EvaluatedAtNs:       nowNs,
		ObservedUpdatedAtNs: exp.UpdatedAtNs,
		ExperimentEpoch:     exp.RuntimeEpoch,
		CurrentEpoch:        curEpoch.Epoch,
		PValues:             ExperimentPValues{AcceptRate: 1, Gen1AcceptRate: 1, CostUSD: 1, DurationMs: 1, WTUConsumedEst: 1},
		SRM:                 SRMResult{Alpha: cfg.SRMAlpha, PValue: 1, ControlN: stats.Control.N, TreatmentN: stats.Treatment.N, TreatmentPct: exp.TreatmentPct},
		FromPct:             exp.TreatmentPct,
		ToPct:               exp.TreatmentPct,
		EpochDriftWarning:   curEpoch.Epoch > exp.RuntimeEpoch || stats.MultiEpoch,
	}

	// 1. Non-active states always hold.
	if !IsActiveExperimentState(exp.State) {
		eval.Reason = "non_active_state"
		return eval, nil
	}

	// 2. Compute SRM (skipped during baking/approval at 100%), mSPRT p-values, and deltas.
	inBakeOrApproval := exp.State == ExperimentStateBaking || exp.State == ExperimentStateAwaitingGraduationApproval
	srm, completion, err := s.stageEvidence(ctx, *exp, stats, cfg.SRMAlpha, nowNs)
	if err != nil {
		return ExperimentEvaluation{}, err
	}
	eval.Completion = completion
	if !(inBakeOrApproval && exp.TreatmentPct >= 100) {
		eval.SRM = srm
	}
	var bakeStats ExperimentStats
	var hasBakeStats bool
	if inBakeOrApproval {
		var bErr error
		bakeStats, bErr = s.AggregateExperimentStats(ctx, exp.ID, exp.BakeStartedAtNs)
		if bErr != nil {
			return ExperimentEvaluation{}, bErr
		}
		hasBakeStats = true
	}
	lc, lcErr := TryF5EvaluateExperimentLifecycle(F5LifecycleEvalIn{
		State: decFariNorm(exp.State, 64), PrimaryMetricLower: decFariNorm(exp.PrimaryMetric, 128),
		TreatmentPct: int64(exp.TreatmentPct), BakeStartedAtNs: exp.BakeStartedAtNs,
		LastTransitionAtNs: exp.LastTransitionAtNs, NowNs: nowNs, SrmDetected: eval.SRM.Detected,
		SrmControlN: int64(eval.SRM.ControlN), SrmTreatmentN: int64(eval.SRM.TreatmentN),
		HasBakeStats: hasBakeStats, Ctrl: toF5ExpArmStats(stats.Control), Treat: toF5ExpArmStats(stats.Treatment),
		BakeTreat: toF5ExpArmStats(bakeStats.Treatment), Cfg: toF5ExperimentConfig(cfg),
	})
	if lcErr != nil {
		return ExperimentEvaluation{}, fmt.Errorf("decisions: evaluate lifecycle: %w", lcErr)
	}
	eval.PValues = ExperimentPValues{
		AcceptRate: lc.PAcceptRate, Gen1AcceptRate: lc.PGen1AcceptRate, CostUSD: lc.PCostUsd,
		DurationMs: lc.PDurationMs, WTUConsumedEst: lc.PWtuConsumedEst,
	}
	eval.AcceptDeltaPP, eval.Gen1AcceptDeltaPP, eval.ErrorDeltaPP = lc.AcceptDeltaPp, lc.Gen1AcceptDeltaPp, lc.ErrorDeltaPp
	eval.CostSavedPct, eval.WTUSavedPct, eval.DurationSavedPct, eval.P95DurationDeltaPct = lc.CostSavedPct, lc.WtuSavedPct, lc.DurationSavedPct, lc.P95DurationDeltaPct
	eval.BakeElapsedHours = lc.BakeElapsedHours
	if hasBakeStats && lc.StageCode != "hard_guardrail" {
		eval.BakeStats = &bakeStats
	}
	switch lc.StageCode {
	case "hard_guardrail":
		breaches := formatHardBreaches(lc.HardGuard)
		eval.Action, eval.ToState, eval.ToPct, eval.GuardrailBreaches, eval.Reason = lc.Action, lc.ToState, int(lc.ToPct), breaches, strings.Join(breaches, "; ")
	case "bake_hard_guardrail":
		breaches := formatHardBreaches(lc.HardGuard)
		eval.Action, eval.ToState, eval.ToPct, eval.GuardrailBreaches, eval.Reason = lc.Action, lc.ToState, int(lc.ToPct), breaches, "bake_"+strings.Join(breaches, "; ")
	case "baking_in_progress":
		eval.Reason = fmt.Sprintf("baking_in_progress: elapsed=%.2fh/%.2fh trials=%d/%d", eval.BakeElapsedHours, cfg.BakeHours, bakeStats.Treatment.N, cfg.BakeMinTrials)
	case "bake_wtu_blocked":
		arm := bakeStats.Treatment
		if lc.WtuGateArm == "control" {
			arm = stats.Control
		}
		eval.Reason = fmt.Sprintf("bake_wtu_valid_gate_blocked: %s wtu_valid=%.1f%% < %.1f%% (%d/%d)", lc.WtuGateArm, lc.WtuGateRatio*100, cfg.MinWTUValidRatio*100, arm.WTUValidN, arm.N)
	case "wtu_blocked":
		arm := stats.Treatment
		if lc.WtuGateArm == "control" {
			arm = stats.Control
		}
		eval.Reason = fmt.Sprintf("wtu_valid_gate_blocked: %s wtu_valid=%.1f%% < %.1f%% (%d/%d)", lc.WtuGateArm, lc.WtuGateRatio*100, cfg.MinWTUValidRatio*100, arm.WTUValidN, arm.N)
	case "soft_guardrail":
		var soft []string
		if lc.SoftGen1Breach {
			soft = append(soft, fmt.Sprintf("soft_gen1_accept_drop: -%.1fpp", lc.SoftGen1Drop*100))
		}
		if lc.SoftCostBreach {
			soft = append(soft, fmt.Sprintf("soft_cost_increase: +%.1f%%", lc.SoftCostIncPct))
		}
		if lc.SoftP95Breach {
			soft = append(soft, fmt.Sprintf("soft_p95_duration_increase: +%.1f%%", eval.P95DurationDeltaPct))
		}
		eval.Action, eval.ToState, eval.ToPct, eval.GuardrailBreaches, eval.Reason = lc.Action, lc.ToState, int(lc.ToPct), soft, strings.Join(soft, "; ")
	case "primary_win":
		winReason := formatPrimaryWin(lc.Win)
		tatrixPol, tatrixPolErr := s.GetExperimentPolicy(ctx, exp.ID)
		isTatrixManaged := tatrixPolErr == nil && tatrixPol != nil && tatrixPol.ManagedBy == ExperimentManagedByTatrix
		if !isTatrixManaged && CogitamusEnabled() {
			hold, receipt, err := cogitamusHoldPromotion(eval, cfg)
			if err != nil && !CogitamusShadowOnly() {
				return ExperimentEvaluation{}, err
			}
			eval.ControllerReceipt = receipt
			if CogitamusShadowOnly() {
				switch {
				case err != nil:
					eval.ControllerAdvice = "unavailable"
				case hold:
					eval.ControllerAdvice = "hold"
				default:
					eval.ControllerAdvice = "advance"
				}
			} else if hold {
				eval.Reason = cogitamusModel + " hold: first-pass acceptance and p95 duration regressed; " + winReason
				break
			} else {
				winReason = cogitamusModel + " advance: " + winReason
			}
		}
		eval.Action, eval.ToState, eval.ToPct, eval.Reason = lc.Action, lc.ToState, int(lc.ToPct), winReason
	default:
		eval.Action, eval.ToState, eval.ToPct, eval.Reason = lc.Action, lc.ToState, int(lc.ToPct), lc.StageCode
	}
	s.applyFeedPolicyAndExpiryEval(ctx, exp, stats, &eval, nowNs)
	return eval, nil
}

// EvaluateAllExperiments evaluates all active experiments (running, baking,
// awaiting_graduation_approval) ordered by experiment_id ascending.
func (s *Store) EvaluateAllExperiments(ctx context.Context, now time.Time) ([]ExperimentEvaluation, error) {
	ctx, err := s.ensureAllExperimentSchemas(ctx)
	if err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	exps, err := s.ListExperiments(ctx, ExperimentFilter{})
	if err != nil {
		return nil, err
	}
	out := []ExperimentEvaluation{}
	for _, exp := range exps {
		if !IsActiveExperimentState(exp.State) {
			continue
		}
		ev, err := s.EvaluateExperiment(ctx, exp.ID, now)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, nil
}

// ApplyEvaluationAction atomically updates jev_experiments and appends a
// jev_experiment_transitions audit row inside a single write transaction.
// Returns (nil, exp, nil) without writing a duplicate transition when action is
// hold or when eval.FromState == eval.ToState && eval.FromPct == eval.ToPct.
//
// For mutating actions, optimistic concurrency checks enforce inside the write
// transaction (and in the UPDATE WHERE predicate) that the experiment is still
// active (running, baking, or awaiting_graduation_approval) and matches
// eval.FromState, eval.FromPct, and (when non-zero) eval.ObservedUpdatedAtNs,
// returning ErrExperimentStateConflict without mutating or appending a
// transition if a concurrent kill, pause, rollback, graduation, or edit ran.
func (s *Store) ApplyEvaluationAction(ctx context.Context, eval ExperimentEvaluation, actor string, now time.Time) (*ExperimentTransition, *ExperimentSpec, error) {
	ctx, err := s.ensureAllExperimentSchemas(ctx)
	if err != nil {
		return nil, nil, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	id := strings.TrimSpace(eval.ExperimentID)
	if id == "" {
		return nil, nil, ErrExperimentNotFound
	}
	act := strings.ToLower(strings.TrimSpace(eval.Action))
	if act == "" {
		act = ExperimentActionHold
	}
	who := strings.TrimSpace(actor)
	if who == "" {
		who = defaultExperimentTransitionActor
	}
	evalBytes, err := json.Marshal(eval)
	if err != nil {
		return nil, nil, fmt.Errorf("decisions: marshal evaluation_json: %w", err)
	}
	evalJSON := string(evalBytes)
	nowNs := now.UTC().UnixNano()

	var (
		savedExp ExperimentSpec
		savedTr  *ExperimentTransition
	)
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		savedExp = ExperimentSpec{}
		savedTr = nil
		cur, err := getExperimentTx(ctx, tx, id)
		if err != nil {
			return err
		}
		if cur == nil {
			return fmt.Errorf("%w: %s", ErrExperimentNotFound, id)
		}
		fromState := strings.ToLower(strings.TrimSpace(eval.FromState))
		toState := strings.ToLower(strings.TrimSpace(eval.ToState))
		if act == ExperimentActionHold || (fromState == toState && eval.FromPct == eval.ToPct) {
			savedExp = *cur
			return nil
		}
		trimmedActor := strings.TrimSpace(actor)
		if pol, pErr := getExperimentPolicyTx(ctx, tx, id); pErr != nil {
			return pErr
		} else if pol != nil && pol.ManagedBy == ExperimentManagedByTatrix &&
			(trimmedActor == "experiment-feed" || strings.HasPrefix(trimmedActor, "scheduled_wake:")) {
			savedExp = *cur
			return nil
		}
		if fromState == "" || !IsValidExperimentState(fromState) {
			return fmt.Errorf("%w: invalid or missing from_state %q", ErrInvalidExperiment, eval.FromState)
		}
		if !IsValidExperimentState(toState) {
			return fmt.Errorf("%w: invalid target state %q", ErrInvalidExperiment, eval.ToState)
		}
		if eval.ToPct < 0 || eval.ToPct > 100 {
			return fmt.Errorf("%w: target treatment_pct must be in [0, 100] (got %d)", ErrInvalidExperiment, eval.ToPct)
		}
		if !IsActiveExperimentState(cur.State) {
			return fmt.Errorf("%w: experiment %q is %s (cannot apply %s)", ErrExperimentStateConflict, id, cur.State, act)
		}
		if cur.State != fromState || cur.TreatmentPct != eval.FromPct {
			return fmt.Errorf("%w: experiment %q changed from %s@%d%% to %s@%d%% before applying %s",
				ErrExperimentStateConflict, id, fromState, eval.FromPct, cur.State, cur.TreatmentPct, act)
		}
		if eval.ObservedUpdatedAtNs > 0 && cur.UpdatedAtNs != eval.ObservedUpdatedAtNs {
			return fmt.Errorf("%w: experiment %q updated_at_ns changed (%d -> %d) before applying %s",
				ErrExperimentStateConflict, id, eval.ObservedUpdatedAtNs, cur.UpdatedAtNs, act)
		}
		next := *cur
		next.State = toState
		next.TreatmentPct = eval.ToPct
		if next.State == ExperimentStateBaking && cur.State != ExperimentStateBaking {
			next.BakeStartedAtNs = nowNs
		}
		next.LastTransitionAtNs = nowNs
		nextUpdatedAtNs := nowNs
		if nextUpdatedAtNs <= cur.UpdatedAtNs {
			nextUpdatedAtNs = cur.UpdatedAtNs + 1
		}
		next.UpdatedAtNs = nextUpdatedAtNs
		if err := validateLayerConstraintsTx(ctx, tx, next); err != nil {
			return err
		}
		execRes, err := tx.ExecContext(ctx, `
			UPDATE jev_experiments
			SET state = ?, treatment_pct = ?, bake_started_at_ns = ?, last_transition_at_ns = ?, updated_at_ns = ?
			WHERE experiment_id = ? AND state = ? AND treatment_pct = ? AND updated_at_ns = ?
		`, next.State, next.TreatmentPct, next.BakeStartedAtNs, next.LastTransitionAtNs, next.UpdatedAtNs,
			next.ID, cur.State, cur.TreatmentPct, cur.UpdatedAtNs)
		if err != nil {
			return err
		}
		if n, _ := execRes.RowsAffected(); n != 1 {
			return fmt.Errorf("%w: experiment %q modified concurrently before applying %s", ErrExperimentStateConflict, id, act)
		}
		epoch, err := currentRuntimeEpochNumTx(ctx, tx)
		if err != nil {
			return err
		}
		tr, err := insertExperimentTransitionTx(ctx, tx, ExperimentTransition{
			ExperimentID:   next.ID,
			Action:         act,
			FromState:      cur.State,
			ToState:        next.State,
			FromPct:        cur.TreatmentPct,
			ToPct:          next.TreatmentPct,
			RuntimeEpoch:   epoch,
			Actor:          who,
			Reason:         eval.Reason,
			EvaluationJSON: evalJSON,
			CreatedAtNs:    nowNs,
		})
		if err != nil {
			return err
		}
		if err := syncExperimentPolicyTransitionTx(ctx, tx, next, eval, who, epoch, nowNs); err != nil {
			return err
		}
		savedExp = next
		savedTr = &tr
		return nil
	}); err != nil {
		return nil, nil, err
	}
	if savedTr != nil {
		s.maybeMaintain(ctx)
	}
	return savedTr, &savedExp, nil
}

// RecordExperimentTransition delegates to Store.RecordExperimentTransition.
func (r *ExperimentRegistry) RecordExperimentTransition(ctx context.Context, tr ExperimentTransition) (*ExperimentTransition, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.RecordExperimentTransition(ctx, tr)
}

// ListExperimentTransitions delegates to Store.ListExperimentTransitions.
func (r *ExperimentRegistry) ListExperimentTransitions(ctx context.Context, experimentID string, limit int) ([]ExperimentTransition, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListExperimentTransitions(ctx, experimentID, limit)
}

// EvaluateExperiment delegates to Store.EvaluateExperiment.
func (r *ExperimentRegistry) EvaluateExperiment(ctx context.Context, experimentID string, now time.Time) (ExperimentEvaluation, error) {
	st, err := r.requireStore()
	if err != nil {
		return ExperimentEvaluation{}, err
	}
	return st.EvaluateExperiment(ctx, experimentID, now)
}

// EvaluateAllExperiments delegates to Store.EvaluateAllExperiments.
func (r *ExperimentRegistry) EvaluateAllExperiments(ctx context.Context, now time.Time) ([]ExperimentEvaluation, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.EvaluateAllExperiments(ctx, now)
}

// ApplyEvaluationAction delegates to Store.ApplyEvaluationAction.
func (r *ExperimentRegistry) ApplyEvaluationAction(ctx context.Context, eval ExperimentEvaluation, actor string, now time.Time) (*ExperimentTransition, *ExperimentSpec, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, nil, err
	}
	return st.ApplyEvaluationAction(ctx, eval, actor, now)
}

func isExperimentPromotionAction(act string) bool {
	switch act {
	case ExperimentActionRampUp, ExperimentActionStartBake, ExperimentActionAwaitGraduationApproval, ExperimentActionGraduate:
		return true
	default:
		return false
	}
}

func boundedNoWinExpiryReason(exp *ExperimentSpec, pol *ExperimentManagementPolicy, stats ExperimentStats, nowNs int64) string {
	if exp == nil || pol == nil {
		return ""
	}
	if pol.MaxTrials > 0 && stats.TotalTrials >= pol.MaxTrials {
		return "max_trials_exceeded"
	}
	if pol.MaxCostUSD > 0 {
		totalCost := float64(stats.Control.CostValidN)*stats.Control.MeanCostUSD +
			float64(stats.Treatment.CostValidN)*stats.Treatment.MeanCostUSD
		if totalCost >= pol.MaxCostUSD-1e-9 {
			return "max_cost_exceeded"
		}
	}
	if pol.MaxDurationSec > 0 && exp.CreatedAtNs > 0 && nowNs > exp.CreatedAtNs {
		elapsedNs := nowNs - exp.CreatedAtNs
		if elapsedNs/int64(time.Second) >= pol.MaxDurationSec {
			return "max_duration_exceeded"
		}
	}
	return ""
}

func (s *Store) applyFeedPolicyAndExpiryEval(ctx context.Context, exp *ExperimentSpec, stats ExperimentStats, eval *ExperimentEvaluation, nowNs int64) {
	if exp == nil || eval == nil {
		return
	}
	pol, pErr := s.GetExperimentPolicy(ctx, exp.ID)
	if pErr == nil && pol != nil {
		eval.ManagedBy = pol.ManagedBy
		eval.Creator = pol.Creator
		eval.PolicyRev = pol.PolicyRev
	}
	hasGap, gapCount, gErr := s.HasOpenTelemetryGaps(ctx, exp.ID)
	if gErr != nil {
		hasGap = true
	} else {
		eval.OpenGaps = gapCount
	}
	if hasGap && isExperimentPromotionAction(eval.Action) {
		eval.Action = ExperimentActionHold
		eval.ToState = exp.State
		eval.ToPct = exp.TreatmentPct
		eval.Reason = "incomplete_telemetry_gap"
		return
	}
	if len(eval.GuardrailBreaches) > 0 || eval.Action == ExperimentActionKill {
		eval.OutcomeClassification = ExperimentOutcomeHarm
		return
	}
	if eval.Action == ExperimentActionGraduate {
		eval.OutcomeClassification = ExperimentOutcomeWin
		return
	}
	if hasGap {
		return
	}
	if exp.State == ExperimentStateRunning && !isExperimentPromotionAction(eval.Action) &&
		eval.Action != ExperimentActionRollBack && eval.Action != ExperimentActionRampDown {
		if expiry := boundedNoWinExpiryReason(exp, pol, stats, nowNs); expiry != "" {
			eval.Action = ExperimentActionRollBack
			eval.ToState = ExperimentStateRolledBack
			eval.ToPct = 0
			eval.OutcomeClassification = ExperimentOutcomeInconclusive
			eval.ExpiryReason = expiry
			eval.Reason = "no_win_inconclusive:" + expiry
		}
	}
}

func syncExperimentPolicyTransitionTx(ctx context.Context, tx *sql.Tx, next ExperimentSpec, eval ExperimentEvaluation, actor string, epoch, nowNs int64) error {
	cur, err := getExperimentPolicyTx(ctx, tx, next.ID)
	if err != nil {
		return err
	}
	if cur == nil && eval.ManagedBy == "" && eval.OutcomeClassification != ExperimentOutcomeInconclusive {
		return nil
	}
	if cur == nil {
		cur = &ExperimentManagementPolicy{
			ExperimentID: next.ID,
			ManagedBy:    eval.ManagedBy,
			Creator:      eval.Creator,
			PolicyRev:    eval.PolicyRev,
		}
	}
	if cur.RolloutStages == nil {
		cur.RolloutStages = make(map[string]ExperimentRolloutReceipt)
	}
	if eval.OutcomeClassification != "" {
		cur.OutcomeClassification = eval.OutcomeClassification
	}
	if eval.ExpiryReason != "" {
		cur.ExpiryReason = eval.ExpiryReason
	}
	switch {
	case eval.OutcomeClassification == ExperimentOutcomeInconclusive:
		cur.RolloutStage = ExperimentStageInconclusive
		cur.RolloutStages[ExperimentStageInconclusive] = ExperimentRolloutReceipt{
			Stage:         ExperimentStageInconclusive,
			Status:        "returned_to_control",
			Actor:         actor,
			Reference:     eval.ExpiryReason,
			Notes:         eval.Reason,
			ConfirmedAtNs: nowNs,
			TreatmentPct:  0,
			RuntimeEpoch:  epoch,
		}
	case next.State == ExperimentStateGraduated:
		cur.OutcomeClassification = ExperimentOutcomeWin
		cur.RolloutStage = ExperimentStageBakeGraduation
		cur.RolloutStages[ExperimentStageBakeGraduation] = ExperimentRolloutReceipt{
			Stage:         ExperimentStageBakeGraduation,
			Status:        "confirmed",
			Actor:         actor,
			Reference:     eval.PolicyRev,
			Notes:         eval.Reason,
			ConfirmedAtNs: nowNs,
			TreatmentPct:  100,
			RuntimeEpoch:  epoch,
		}
	case next.State == ExperimentStateBaking:
		cur.RolloutStage = ExperimentStageBakeGraduation
		cur.RolloutStages[ExperimentStageTrafficRamp] = ExperimentRolloutReceipt{
			Stage:         ExperimentStageTrafficRamp,
			Status:        "ramped_100_baking",
			Actor:         actor,
			Reference:     fmt.Sprintf("%d->%d%%", eval.FromPct, eval.ToPct),
			ConfirmedAtNs: nowNs,
			TreatmentPct:  next.TreatmentPct,
			RuntimeEpoch:  epoch,
		}
	case eval.Action == ExperimentActionRampUp || eval.Action == ExperimentActionRampDown:
		cur.RolloutStage = ExperimentStageTrafficRamp
		cur.RolloutStages[ExperimentStageTrafficRamp] = ExperimentRolloutReceipt{
			Stage:         ExperimentStageTrafficRamp,
			Status:        "confirmed",
			Actor:         actor,
			Reference:     fmt.Sprintf("%d->%d%%", eval.FromPct, eval.ToPct),
			ConfirmedAtNs: nowNs,
			TreatmentPct:  next.TreatmentPct,
			RuntimeEpoch:  epoch,
		}
	case next.State == ExperimentStateKilled:
		cur.OutcomeClassification = ExperimentOutcomeHarm
		cur.RolloutStage = string(ExperimentStateKilled)
	}
	cur.UpdatedAtNs = nowNs
	_, err = upsertExperimentPolicyTx(ctx, tx, *cur)
	return err
}

// EvaluateScopedExperiments performs event-driven evaluation ONLY for experimentIDs
// affected by a committed outcome (zero polling or full-registry cron scan),
// respecting source_kind isolation and existing transactional concurrency checks.
func (s *Store) EvaluateScopedExperiments(ctx context.Context, experimentIDs []string, sourceKind, actor string, now time.Time) ([]ExperimentTransition, error) {
	ctx, err := s.ensureAllExperimentSchemas(ctx)
	if err != nil {
		return nil, err
	}
	if len(experimentIDs) == 0 {
		return nil, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	normSource := ""
	if strings.TrimSpace(sourceKind) != "" {
		if n, ok := NormalizeCompletionSourceKind(sourceKind); ok {
			normSource = n
		}
	}
	seen := make(map[string]struct{}, len(experimentIDs))
	out := make([]ExperimentTransition, 0, len(experimentIDs))
	for _, rawID := range experimentIDs {
		id := strings.TrimSpace(rawID)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}

		if normSource == CompletionSourceTatrixSelf {
			continue
		}
		if pol, pErr := s.GetExperimentPolicy(ctx, id); pErr == nil && pol != nil && pol.AllowedSourceKind != "" && normSource != "" && pol.AllowedSourceKind != normSource {
			continue
		}
		exp, gErr := s.GetExperiment(ctx, id)
		if gErr != nil {
			if errors.Is(gErr, ErrExperimentNotFound) {
				continue
			}
			return out, gErr
		}
		if !IsActiveExperimentState(exp.State) {
			continue
		}
		eval, eErr := s.EvaluateExperiment(ctx, id, now)
		if eErr != nil {
			return out, eErr
		}
		if eval.Action == ExperimentActionHold {
			continue
		}
		tr, _, aErr := s.ApplyEvaluationAction(ctx, eval, actor, now)
		if aErr != nil {
			if errors.Is(aErr, ErrExperimentStateConflict) {
				continue
			}
			return out, aErr
		}
		if tr != nil {
			out = append(out, *tr)
		}
	}
	return out, nil
}

// EvaluateScopedExperiments delegates to Store.EvaluateScopedExperiments.
func (r *ExperimentRegistry) EvaluateScopedExperiments(ctx context.Context, experimentIDs []string, sourceKind, actor string, now time.Time) ([]ExperimentTransition, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.EvaluateScopedExperiments(ctx, experimentIDs, sourceKind, actor, now)
}

func hasHardGuardrailBreach(breaches []string) bool {
	for _, b := range breaches {
		tb := strings.ToLower(strings.TrimSpace(b))
		if tb != "" && !strings.HasPrefix(tb, "soft_") {
			return true
		}
	}
	return false
}

// ApplyHardGuardrailsOnly evaluates experimentIDs for instant hard-guardrail emergency
// rollbacks/kills only. It never applies promotions, ramp-downs, bakes, graduations,
// soft-only breaches, or bounded expiry rollbacks, and excludes tatrix_self completions.
func (s *Store) ApplyHardGuardrailsOnly(ctx context.Context, experimentIDs []string, sourceKind, actor string, now time.Time) ([]ExperimentTransition, error) {
	ctx, err := s.ensureAllExperimentSchemas(ctx)
	if err != nil {
		return nil, err
	}
	if len(experimentIDs) == 0 {
		return nil, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	normSource := ""
	if trimmedSource := strings.TrimSpace(sourceKind); trimmedSource != "" {
		if n, ok := NormalizeCompletionSourceKind(trimmedSource); ok {
			normSource = n
		} else {
			normSource = trimmedSource
		}
	}
	if normSource == CompletionSourceTatrixSelf {
		return nil, nil
	}
	if strings.TrimSpace(actor) == "" {
		actor = "hard-guardrail-guard"
	}

	seen := make(map[string]struct{}, len(experimentIDs))
	cleanIDs := make([]string, 0, len(experimentIDs))
	for _, raw := range experimentIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		cleanIDs = append(cleanIDs, id)
	}
	if len(cleanIDs) == 0 {
		return nil, nil
	}

	var out []ExperimentTransition
	for _, id := range cleanIDs {
		if pol, pErr := s.GetExperimentPolicy(ctx, id); pErr == nil && pol != nil {
			allowed := pol.AllowedSourceKind
			if allowed == "" && pol.ManagedBy == ExperimentManagedByTatrix {
				allowed = CompletionSourceProduct
			}
			if allowed != "" && normSource != "" && allowed != normSource {
				continue
			}
		}
		exp, gErr := s.GetExperiment(ctx, id)
		if gErr != nil {
			if errors.Is(gErr, ErrExperimentNotFound) {
				continue
			}
			return out, gErr
		}
		if exp == nil || !IsActiveExperimentState(exp.State) {
			continue
		}
		eval, eErr := s.EvaluateExperiment(ctx, id, now)
		if eErr != nil {
			return out, eErr
		}
		if (eval.Action != ExperimentActionKill && eval.Action != ExperimentActionRollBack) ||
			!hasHardGuardrailBreach(eval.GuardrailBreaches) {
			continue
		}
		tr, _, aErr := s.ApplyEvaluationAction(ctx, eval, actor, now)
		if aErr != nil {
			if errors.Is(aErr, ErrExperimentStateConflict) {
				continue
			}
			return out, aErr
		}
		if tr != nil {
			out = append(out, *tr)
		}
	}
	return out, nil
}

// ApplyHardGuardrailsOnly delegates hard-guardrail-only evaluation to the underlying store.
func (r *ExperimentRegistry) ApplyHardGuardrailsOnly(ctx context.Context, experimentIDs []string, sourceKind, actor string, now time.Time) ([]ExperimentTransition, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ApplyHardGuardrailsOnly(ctx, experimentIDs, sourceKind, actor, now)
}
