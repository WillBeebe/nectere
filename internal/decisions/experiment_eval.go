package decisions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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
	ControllerAdvice    string                `json:"controller_advice,omitempty"`
	ControllerReceipt   string                `json:"controller_receipt,omitempty"`
	ExperimentID        string                `json:"experiment_id"`
	FlagKey             string                `json:"flag_key"`
	PrimaryMetric       string                `json:"primary_metric"`
	Action              ExperimentAction      `json:"action"`
	Reason              string                `json:"reason"`
	FromState           ExperimentState       `json:"from_state"`
	ToState             ExperimentState       `json:"to_state"`
	GuardrailBreaches   []string              `json:"guardrail_breaches,omitempty"`
	BakeStats           *ExperimentStats      `json:"bake_stats,omitempty"`
	Completion          *ExperimentCompletion `json:"completion,omitempty"`
	Stats               ExperimentStats       `json:"stats"`
	SRM                 SRMResult             `json:"srm"`
	EvaluatedAtNs       int64                 `json:"evaluated_at_ns"`
	ObservedUpdatedAtNs int64                 `json:"observed_updated_at_ns,omitempty"`
	ExperimentEpoch     int64                 `json:"experiment_epoch"`
	CurrentEpoch        int64                 `json:"current_epoch"`
	PValues             ExperimentPValues     `json:"p_values"`
	AcceptDeltaPP       float64               `json:"accept_delta_pp"`
	Gen1AcceptDeltaPP   float64               `json:"gen1_accept_delta_pp"`
	ErrorDeltaPP        float64               `json:"error_delta_pp"`
	CostSavedPct        float64               `json:"cost_saved_pct"`
	WTUSavedPct         float64               `json:"wtu_saved_pct,omitempty"`
	DurationSavedPct    float64               `json:"duration_saved_pct"`
	P95DurationDeltaPct float64               `json:"p95_duration_delta_pct"`
	BakeElapsedHours    float64               `json:"bake_elapsed_hours,omitempty"`
	FromPct             int                   `json:"from_pct"`
	ToPct               int                   `json:"to_pct"`
	EpochDriftWarning   bool                  `json:"epoch_drift_warning"`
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
	if math.IsNaN(p) || p >= 1.0 {
		return 1.0
	}
	if p <= 0.0 {
		return 0.0
	}
	return p
}

// CheckSRM runs an exact 1-df Pearson chi-square test comparing observed
// (controlN, treatmentN) against treatmentPct using math.Erfc(math.Sqrt(chi2/2)).
// When treatmentPct is outside (0, 100), either count is negative, or total is 0,
// it returns Checked=false, Detected=false, PValue=1.0.
func CheckSRM(controlN, treatmentN, treatmentPct int, alpha float64) SRMResult {
	alpha = normalizeUnitOpenFloat(alpha, defaultSRMAlpha)
	res := SRMResult{
		PValue:       1.0,
		Alpha:        alpha,
		ControlN:     controlN,
		TreatmentN:   treatmentN,
		TreatmentPct: treatmentPct,
	}
	total := controlN + treatmentN
	if controlN < 0 || treatmentN < 0 || total == 0 || treatmentPct <= 0 || treatmentPct >= 100 {
		return res
	}
	// Scale the integer percentage first so balanced allocations such as
	// 900/100 at 10% keep an exact zero residual even with fused operations.
	expTreat := float64(total) * float64(treatmentPct) / 100
	expCtrl := float64(total) * float64(100-treatmentPct) / 100
	diffC := float64(controlN) - expCtrl
	diffT := float64(treatmentN) - expTreat
	chi2 := (diffC*diffC)/expCtrl + (diffT*diffT)/expTreat
	pVal := clampUnitProb(math.Erfc(math.Sqrt(chi2 / 2.0)))
	res.Chi2 = chi2
	res.PValue = pVal
	res.ExpectedControl = expCtrl
	res.ExpectedTreatment = expTreat
	res.Checked = true
	res.Detected = pVal < alpha
	return res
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
	if n1 < 2 || n2 < 2 {
		return 1.0
	}
	if math.IsNaN(mean1) || math.IsInf(mean1, 0) ||
		math.IsNaN(mean2) || math.IsInf(mean2, 0) ||
		math.IsNaN(var1) || math.IsInf(var1, 0) ||
		math.IsNaN(var2) || math.IsInf(var2, 0) ||
		math.IsNaN(tau2) || math.IsInf(tau2, 0) ||
		var1 < 0 || var2 < 0 || tau2 <= 0 {
		return 1.0
	}
	v := var1/float64(n1) + var2/float64(n2)
	if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 1.0
	}
	vPlusTau := v + tau2
	if math.IsInf(vPlusTau, 0) || vPlusTau <= 0 {
		return 1.0
	}
	diff := mean2 - mean1
	logLambda := 0.5*math.Log(v/vPlusTau) + (tau2*diff*diff)/(2.0*v*vPlusTau)
	if math.IsNaN(logLambda) || logLambda <= 0 {
		return 1.0
	}
	if logLambda > 745 {
		return 0.0
	}
	return clampUnitProb(math.Exp(-logLambda))
}

// MSPRTProportion computes the two-sample Bernoulli normal-approximation mSPRT
// always-valid p-value using variance p1*(1-p1)/n1 + p2*(1-p2)/n2, clamped to
// [0, 1]. Returns 1.0 when n1 < 2, n2 < 2, counts are out of range, tau2 <= 0,
// or pooled variance <= 0.
func MSPRTProportion(n1, k1, n2, k2 int, tau2 float64) float64 {
	if n1 < 2 || n2 < 2 || k1 < 0 || k1 > n1 || k2 < 0 || k2 > n2 {
		return 1.0
	}
	p1 := float64(k1) / float64(n1)
	p2 := float64(k2) / float64(n2)
	return MSPRTContinuous(n1, p1, p1*(1.0-p1), n2, p2, p2*(1.0-p2), tau2)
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

// metricPriorScale converts dimensionless cfg.MSPRTTau (fraction of baseline
// mean, e.g. 0.1 = 10% effect SD) into a metric's natural units so continuous
// mSPRT works uniformly across cost_usd and duration_ms scales.
func metricPriorScale(ctrlMean, ctrlStd, treatStd float64) float64 {
	if ctrlMean > 0 && !math.IsNaN(ctrlMean) && !math.IsInf(ctrlMean, 0) {
		return ctrlMean
	}
	if s := math.Max(ctrlStd, treatStd); s > 0 && !math.IsNaN(s) && !math.IsInf(s, 0) {
		return s
	}
	return 1.0
}

func checkHardGuardrails(ctrl, treat ExperimentArmStats, cfg ExperimentConfig) []string {
	hardMinN := max(10, cfg.MinTrialsPerArm/2)
	if ctrl.N < hardMinN || treat.N < hardMinN {
		return nil
	}
	var breaches []string
	acceptDrop := ctrl.AcceptRate - treat.AcceptRate
	pAccept := MSPRTProportion(ctrl.N, ctrl.Accepted, treat.N, treat.Accepted, cfg.MSPRTTau*cfg.MSPRTTau)
	totalCollapse := ctrl.Accepted == ctrl.N && treat.Accepted == 0
	if acceptDrop+evalFloatEps >= cfg.HardAcceptDropPP && (pAccept < hardGuardrailAcceptPAlpha || totalCollapse) {
		breaches = append(breaches, fmt.Sprintf("hard_accept_drop: -%.1fpp (p=%.4f)", acceptDrop*100, pAccept))
	}
	errorSpike := treat.ErrorRate - ctrl.ErrorRate
	if errorSpike+evalFloatEps >= cfg.HardErrorSpikePP {
		breaches = append(breaches, fmt.Sprintf("hard_error_spike: +%.1fpp", errorSpike*100))
	}
	return breaches
}

func prevRampRung(steps []int, curPct int) int {
	prev := 0
	for _, r := range steps {
		if r < curPct && r > prev {
			prev = r
		}
	}
	return prev
}

func nextRampRung(steps []int, curPct int) int {
	for _, r := range steps {
		if r > curPct {
			return r
		}
	}
	return 100
}

func isWTUPrimaryMetric(metric string) bool {
	switch strings.ToLower(strings.TrimSpace(metric)) {
	case "wtu_consumed_est", "mean_wtu_consumed":
		return true
	default:
		return false
	}
}

func wtuValidRatio(arm ExperimentArmStats) float64 {
	if arm.N <= 0 {
		return 0
	}
	return float64(arm.WTUValidN) / float64(arm.N)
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
	ctrl := eval.Stats.Control
	treat := eval.Stats.Treatment
	switch strings.ToLower(strings.TrimSpace(eval.PrimaryMetric)) {
	case "", DefaultExperimentPrimaryMetric, "cost_usd":
		if ctrl.CostValidN >= cfg.MinTrialsPerArm && treat.CostValidN >= cfg.MinTrialsPerArm &&
			eval.PValues.CostUSD < cfg.MSPRTAlpha && eval.CostSavedPct+evalFloatEps >= cfg.MinWinCostSavedPct {
			return true, fmt.Sprintf("primary_win: cost_saved=%.2f%% (p=%.4f)", eval.CostSavedPct, eval.PValues.CostUSD)
		}
	case "accept_rate":
		if eval.PValues.AcceptRate < cfg.MSPRTAlpha && eval.AcceptDeltaPP+evalFloatEps >= cfg.MinWinAcceptLiftPP {
			return true, fmt.Sprintf("primary_win: accept_lift=+%.2fpp (p=%.4f)", eval.AcceptDeltaPP*100, eval.PValues.AcceptRate)
		}
	case "gen1_accept_rate":
		if eval.PValues.Gen1AcceptRate < cfg.MSPRTAlpha && eval.Gen1AcceptDeltaPP+evalFloatEps >= cfg.MinWinAcceptLiftPP {
			return true, fmt.Sprintf("primary_win: gen1_accept_lift=+%.2fpp (p=%.4f)", eval.Gen1AcceptDeltaPP*100, eval.PValues.Gen1AcceptRate)
		}
	case "duration_ms", "mean_duration_ms":
		if eval.PValues.DurationMs < cfg.MSPRTAlpha && eval.DurationSavedPct > 0 {
			return true, fmt.Sprintf("primary_win: duration_saved=%.2f%% (p=%.4f)", eval.DurationSavedPct, eval.PValues.DurationMs)
		}
	case "wtu_consumed_est", "mean_wtu_consumed":
		if ctrl.WTUValidN >= cfg.MinTrialsPerArm && treat.WTUValidN >= cfg.MinTrialsPerArm &&
			wtuValidRatio(ctrl)+evalFloatEps >= cfg.MinWTUValidRatio &&
			wtuValidRatio(treat)+evalFloatEps >= cfg.MinWTUValidRatio &&
			eval.PValues.WTUConsumedEst < cfg.MSPRTAlpha && eval.WTUSavedPct+evalFloatEps >= cfg.MinWinCostSavedPct {
			return true, fmt.Sprintf("primary_win: wtu_saved=%.2f%% (p=%.4f)", eval.WTUSavedPct, eval.PValues.WTUConsumedEst)
		}
	}
	return false, ""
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
	tau2Prop := cfg.MSPRTTau * cfg.MSPRTTau
	eval.PValues.AcceptRate = MSPRTProportion(stats.Control.N, stats.Control.Accepted, stats.Treatment.N, stats.Treatment.Accepted, tau2Prop)
	eval.PValues.Gen1AcceptRate = MSPRTProportion(stats.Control.N, stats.Control.Gen1Accepted, stats.Treatment.N, stats.Treatment.Gen1Accepted, tau2Prop)
	costTau := cfg.MSPRTTau * metricPriorScale(stats.Control.MeanCostUSD, stats.Control.CostStdDevUSD, stats.Treatment.CostStdDevUSD)
	eval.PValues.CostUSD = MSPRTContinuous(
		stats.Control.CostValidN, stats.Control.MeanCostUSD, stats.Control.CostStdDevUSD*stats.Control.CostStdDevUSD,
		stats.Treatment.CostValidN, stats.Treatment.MeanCostUSD, stats.Treatment.CostStdDevUSD*stats.Treatment.CostStdDevUSD,
		costTau*costTau,
	)
	durTau := cfg.MSPRTTau * metricPriorScale(stats.Control.MeanDurationMs, stats.Control.DurationStdDevMs, stats.Treatment.DurationStdDevMs)
	eval.PValues.DurationMs = MSPRTContinuous(
		stats.Control.N, stats.Control.MeanDurationMs, stats.Control.DurationStdDevMs*stats.Control.DurationStdDevMs,
		stats.Treatment.N, stats.Treatment.MeanDurationMs, stats.Treatment.DurationStdDevMs*stats.Treatment.DurationStdDevMs,
		durTau*durTau,
	)
	wtuTau := cfg.MSPRTTau * metricPriorScale(stats.Control.MeanWTUConsumed, stats.Control.WTUStdDev, stats.Treatment.WTUStdDev)
	eval.PValues.WTUConsumedEst = MSPRTContinuous(
		stats.Control.WTUValidN, stats.Control.MeanWTUConsumed, stats.Control.WTUStdDev*stats.Control.WTUStdDev,
		stats.Treatment.WTUValidN, stats.Treatment.MeanWTUConsumed, stats.Treatment.WTUStdDev*stats.Treatment.WTUStdDev,
		wtuTau*wtuTau,
	)
	if stats.Control.N > 0 && stats.Treatment.N > 0 {
		eval.AcceptDeltaPP = stats.Treatment.AcceptRate - stats.Control.AcceptRate
		eval.Gen1AcceptDeltaPP = stats.Treatment.Gen1AcceptRate - stats.Control.Gen1AcceptRate
		eval.ErrorDeltaPP = stats.Treatment.ErrorRate - stats.Control.ErrorRate
		if stats.Control.MeanDurationMs > 0 {
			eval.DurationSavedPct = 100.0 * (stats.Control.MeanDurationMs - stats.Treatment.MeanDurationMs) / stats.Control.MeanDurationMs
		}
		if stats.Control.P95DurationMs > 0 {
			eval.P95DurationDeltaPct = 100.0 * (stats.Treatment.P95DurationMs - stats.Control.P95DurationMs) / stats.Control.P95DurationMs
		}
	}
	if stats.Control.CostValidN > 0 && stats.Treatment.CostValidN > 0 && stats.Control.TrimmedMeanCostUSD > 0 {
		eval.CostSavedPct = 100.0 * (stats.Control.TrimmedMeanCostUSD - stats.Treatment.TrimmedMeanCostUSD) / stats.Control.TrimmedMeanCostUSD
	}
	if stats.Control.WTUValidN > 0 && stats.Treatment.WTUValidN > 0 && stats.Control.MeanWTUConsumed > 0 {
		eval.WTUSavedPct = 100.0 * (stats.Control.MeanWTUConsumed - stats.Treatment.MeanWTUConsumed) / stats.Control.MeanWTUConsumed
	}

	// 3. Hard guardrails (checked BEFORE cooldown).
	if breaches := checkHardGuardrails(stats.Control, stats.Treatment, cfg); len(breaches) > 0 {
		eval.Action = ExperimentActionKill
		eval.ToState = ExperimentStateKilled
		eval.ToPct = 0
		eval.GuardrailBreaches = breaches
		eval.Reason = strings.Join(breaches, "; ")
		return eval, nil
	}

	// 4. Baking / awaiting_graduation_approval.
	if inBakeOrApproval {
		bakeStats, err := s.AggregateExperimentStats(ctx, exp.ID, exp.BakeStartedAtNs)
		if err != nil {
			return ExperimentEvaluation{}, err
		}
		eval.BakeStats = &bakeStats
		if breaches := checkHardGuardrails(stats.Control, bakeStats.Treatment, cfg); len(breaches) > 0 {
			eval.Action = ExperimentActionKill
			eval.ToState = ExperimentStateKilled
			eval.ToPct = 0
			eval.GuardrailBreaches = breaches
			eval.Reason = "bake_" + strings.Join(breaches, "; ")
			return eval, nil
		}
		if exp.BakeStartedAtNs > 0 && nowNs > exp.BakeStartedAtNs {
			eval.BakeElapsedHours = float64(nowNs-exp.BakeStartedAtNs) / float64(time.Hour)
		}
		if eval.BakeElapsedHours+evalFloatEps < cfg.BakeHours || bakeStats.Treatment.N < cfg.BakeMinTrials {
			eval.Reason = fmt.Sprintf("baking_in_progress: elapsed=%.2fh/%.2fh trials=%d/%d",
				eval.BakeElapsedHours, cfg.BakeHours, bakeStats.Treatment.N, cfg.BakeMinTrials)
			return eval, nil
		}
		if isWTUPrimaryMetric(exp.PrimaryMetric) {
			if reason, ok := wtuValidGateReason("bake_", "treatment", bakeStats.Treatment, cfg.MinWTUValidRatio); !ok {
				eval.Reason = reason
				return eval, nil
			}
			if stats.Control.N > 0 {
				if reason, ok := wtuValidGateReason("bake_", "control", stats.Control, cfg.MinWTUValidRatio); !ok {
					eval.Reason = reason
					return eval, nil
				}
			}
		}
		eval.ToPct = 100
		if cfg.RequireApproval() {
			eval.Action = ExperimentActionAwaitGraduationApproval
			eval.ToState = ExperimentStateAwaitingGraduationApproval
			eval.Reason = "bake_complete_awaiting_approval"
		} else {
			eval.Action = ExperimentActionGraduate
			eval.ToState = ExperimentStateGraduated
			eval.Reason = "bake_complete_auto_graduate"
		}
		return eval, nil
	}

	// 5. Cooldown hysteresis (does not block kill).
	if exp.LastTransitionAtNs > 0 && nowNs-exp.LastTransitionAtNs < cfg.CooldownSec*int64(time.Second) {
		eval.Reason = "cooldown_active"
		return eval, nil
	}

	// 6. Soft guardrails (step down one rung or roll_back at/below lowest rung).
	if stats.Control.N >= cfg.MinTrialsPerArm && stats.Treatment.N >= cfg.MinTrialsPerArm {
		var soft []string
		if gen1Drop := stats.Control.Gen1AcceptRate - stats.Treatment.Gen1AcceptRate; gen1Drop+evalFloatEps >= cfg.SoftGen1DropPP {
			soft = append(soft, fmt.Sprintf("soft_gen1_accept_drop: -%.1fpp", gen1Drop*100))
		}
		if stats.Control.CostValidN >= cfg.MinTrialsPerArm && stats.Treatment.CostValidN >= cfg.MinTrialsPerArm && stats.Control.TrimmedMeanCostUSD > 0 {
			costIncPct := 100.0 * (stats.Treatment.TrimmedMeanCostUSD - stats.Control.TrimmedMeanCostUSD) / stats.Control.TrimmedMeanCostUSD
			if costIncPct+evalFloatEps >= cfg.SoftCostIncreasePct {
				soft = append(soft, fmt.Sprintf("soft_cost_increase: +%.1f%%", costIncPct))
			}
		}
		if stats.Control.P95DurationMs > 0 && eval.P95DurationDeltaPct+evalFloatEps >= cfg.SoftP95DurationIncreasePct {
			soft = append(soft, fmt.Sprintf("soft_p95_duration_increase: +%.1f%%", eval.P95DurationDeltaPct))
		}
		if len(soft) > 0 {
			eval.GuardrailBreaches = soft
			eval.Reason = strings.Join(soft, "; ")
			if prev := prevRampRung(cfg.RampSteps, exp.TreatmentPct); prev == 0 {
				eval.Action = ExperimentActionRollBack
				eval.ToState = ExperimentStateRolledBack
				eval.ToPct = 0
			} else {
				eval.Action = ExperimentActionRampDown
				eval.ToState = ExperimentStateRunning
				eval.ToPct = prev
			}
			return eval, nil
		}
	}

	// 7. SRM block.
	if eval.SRM.Detected {
		eval.Reason = "srm_detected"
		return eval, nil
	}

	// 8. Require fresh enrollment before advancing again on earlier outcomes.
	if stats.Control.N < cfg.MinTrialsPerArm || stats.Treatment.N < cfg.MinTrialsPerArm ||
		(exp.TreatmentPct > 0 && exp.TreatmentPct < 100 &&
			(eval.SRM.ControlN < cfg.MinTrialsPerArm || eval.SRM.TreatmentN < cfg.MinTrialsPerArm)) {
		eval.Reason = "insufficient_samples"
		return eval, nil
	}

	// 9. Promotion (ramp_up / start_bake).
	if isWTUPrimaryMetric(exp.PrimaryMetric) {
		if reason, ok := wtuValidGateReason("", "control", stats.Control, cfg.MinWTUValidRatio); !ok {
			eval.Reason = reason
			return eval, nil
		}
		if reason, ok := wtuValidGateReason("", "treatment", stats.Treatment, cfg.MinWTUValidRatio); !ok {
			eval.Reason = reason
			return eval, nil
		}
	}
	if won, winReason := checkPrimaryMetricWin(eval, cfg); won {
		if CogitamusEnabled() {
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
				return eval, nil
			} else {
				winReason = cogitamusModel + " advance: " + winReason
			}
		}
		next := nextRampRung(cfg.RampSteps, exp.TreatmentPct)
		eval.Reason = winReason
		if next >= 100 {
			eval.Action = ExperimentActionStartBake
			eval.ToState = ExperimentStateBaking
			eval.ToPct = 100
		} else {
			eval.Action = ExperimentActionRampUp
			eval.ToState = ExperimentStateRunning
			eval.ToPct = next
		}
		return eval, nil
	}

	// 10. Inconclusive.
	eval.Reason = "inconclusive"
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
