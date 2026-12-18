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

const experimentRegistrySchema = `
CREATE TABLE IF NOT EXISTS jev_experiments (
	experiment_id TEXT PRIMARY KEY,
	flag_key TEXT NOT NULL,
	layer TEXT NOT NULL DEFAULT 'default',
	layer_mode TEXT NOT NULL DEFAULT 'orthogonal',
	salt TEXT NOT NULL DEFAULT '',
	bucket_start INTEGER NOT NULL DEFAULT 0,
	bucket_end INTEGER NOT NULL DEFAULT 100,
	treatment_pct INTEGER NOT NULL DEFAULT 0,
	state TEXT NOT NULL DEFAULT 'draft',
	description TEXT NOT NULL DEFAULT '',
	owner TEXT NOT NULL DEFAULT '',
	primary_metric TEXT NOT NULL DEFAULT 'trimmed_mean_cost_usd',
	config_json TEXT NOT NULL DEFAULT '{}',
	runtime_epoch INTEGER NOT NULL DEFAULT 1,
	bake_started_at_ns INTEGER NOT NULL DEFAULT 0,
	last_transition_at_ns INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL,
	updated_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_experiments_flag_state ON jev_experiments(flag_key, state);
CREATE INDEX IF NOT EXISTS idx_jev_experiments_layer_state ON jev_experiments(layer, state);

CREATE TABLE IF NOT EXISTS jev_experiment_assignments (
	experiment_id TEXT NOT NULL,
	unit_key TEXT NOT NULL,
	flag_key TEXT NOT NULL,
	layer TEXT NOT NULL,
	arm TEXT NOT NULL,
	bucket INTEGER NOT NULL,
	runtime_epoch INTEGER NOT NULL,
	assigned_at_ns INTEGER NOT NULL,
	stage_at_ns INTEGER NOT NULL DEFAULT -1,
	treatment_pct INTEGER NOT NULL DEFAULT -1,
	PRIMARY KEY (experiment_id, unit_key)
);
CREATE INDEX IF NOT EXISTS idx_jev_exp_assign_unit ON jev_experiment_assignments(unit_key);
CREATE INDEX IF NOT EXISTS idx_jev_exp_assign_flag_unit ON jev_experiment_assignments(flag_key, unit_key);

CREATE TABLE IF NOT EXISTS jev_runtime_epochs (
	epoch INTEGER PRIMARY KEY AUTOINCREMENT,
	runtime_version TEXT NOT NULL DEFAULT '',
	git_sha TEXT NOT NULL DEFAULT '',
	reason TEXT NOT NULL DEFAULT '',
	graduated_experiment_id TEXT NOT NULL DEFAULT '',
	actor TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL
);
`

const experimentAssignmentCols = `experiment_id, unit_key, flag_key, layer, arm, bucket, runtime_epoch, assigned_at_ns, stage_at_ns, treatment_pct`

const experimentSelectCols = `experiment_id, flag_key, layer, layer_mode, salt, bucket_start, bucket_end, treatment_pct, state, description, owner, primary_metric, config_json, runtime_epoch, bake_started_at_ns, last_transition_at_ns, created_at_ns, updated_at_ns`

var experimentSchemaReady sync.Map // map[string]struct{} keyed by fmt.Sprintf("%p|%s", writeDB, dbPath)

func (s *Store) ensureExperimentSchema(ctx context.Context) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := fmt.Sprintf("%p|%s", s.writeDB, s.dbPath)
	if _, ok := experimentSchemaReady.Load(key); ok {
		return nil
	}
	if err := retrySQLiteBusy(ctx, func() error {
		if _, execErr := s.writeDB.ExecContext(ctx, experimentRegistrySchema); execErr != nil {
			return execErr
		}
		_, seedErr := s.writeDB.ExecContext(ctx, `
			INSERT OR IGNORE INTO jev_runtime_epochs (
				epoch, runtime_version, git_sha, reason, graduated_experiment_id, actor, created_at_ns
			)
			SELECT 1, '', '', 'initial', '', 'system', ?
			WHERE NOT EXISTS (SELECT 1 FROM jev_runtime_epochs)
		`, time.Now().UTC().UnixNano())
		return seedErr
	}); err != nil {
		return fmt.Errorf("decisions: init experiment registry schema: %w", err)
	}
	if err := s.ensureExperimentColumns(ctx, "jev_experiment_assignments", []struct{ name, def string }{
		{"stage_at_ns", "INTEGER NOT NULL DEFAULT -1"},
		{"treatment_pct", "INTEGER NOT NULL DEFAULT -1"},
	}); err != nil {
		return err
	}
	experimentSchemaReady.Store(key, struct{}{})
	return nil
}

func (s *Store) prepareExperimentOp(ctx context.Context, needRead bool) (context.Context, error) {
	if s == nil || s.closed.Load() || s.writeDB == nil || (needRead && s.readDB == nil) {
		return ctx, errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return ctx, s.ensureExperimentSchema(ctx)
}

func (s *Store) withExperimentWriteTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	return retrySQLiteBusy(ctx, func() error {
		tx, err := s.writeDB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if err := fn(tx); err != nil {
			_ = tx.Rollback()
			return err
		}
		return tx.Commit()
	})
}

type experimentRowScanner interface {
	Scan(dest ...any) error
}

func scanExperimentSpec(sc experimentRowScanner) (ExperimentSpec, error) {
	var (
		spec    ExperimentSpec
		cfgJSON string
	)
	if err := sc.Scan(
		&spec.ID, &spec.FlagKey, &spec.Layer, &spec.LayerMode, &spec.Salt,
		&spec.BucketStart, &spec.BucketEnd, &spec.TreatmentPct,
		&spec.State, &spec.Description, &spec.Owner, &spec.PrimaryMetric,
		&cfgJSON, &spec.RuntimeEpoch,
		&spec.BakeStartedAtNs, &spec.LastTransitionAtNs, &spec.CreatedAtNs, &spec.UpdatedAtNs,
	); err != nil {
		return ExperimentSpec{}, err
	}
	if strings.TrimSpace(cfgJSON) != "" {
		if err := json.Unmarshal([]byte(cfgJSON), &spec.Config); err != nil {
			return ExperimentSpec{}, fmt.Errorf("decisions: decode config_json for experiment %q: %w", spec.ID, err)
		}
	}
	spec.Config = spec.Config.Normalize()
	return spec, nil
}

func scanExperimentAssignment(sc experimentRowScanner) (ExperimentAssignment, error) {
	var a ExperimentAssignment
	err := sc.Scan(&a.ExperimentID, &a.UnitKey, &a.FlagKey, &a.Layer, &a.Arm, &a.Bucket, &a.RuntimeEpoch, &a.AssignedAtNs, &a.StageAtNs, &a.TreatmentPct)
	return a, err
}

func scanRuntimeEpoch(sc experimentRowScanner) (RuntimeEpoch, error) {
	var ep RuntimeEpoch
	err := sc.Scan(&ep.Epoch, &ep.RuntimeVersion, &ep.GitSHA, &ep.Reason, &ep.GraduatedExperimentID, &ep.Actor, &ep.CreatedAtNs)
	return ep, err
}

func getExperimentTx(ctx context.Context, tx *sql.Tx, id string) (*ExperimentSpec, error) {
	spec, err := scanExperimentSpec(tx.QueryRowContext(ctx,
		`SELECT `+experimentSelectCols+` FROM jev_experiments WHERE experiment_id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &spec, nil
}

func currentRuntimeEpochNumTx(ctx context.Context, tx *sql.Tx) (int64, error) {
	var epoch int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(epoch), 1) FROM jev_runtime_epochs`).Scan(&epoch); err != nil {
		return 1, err
	}
	if epoch <= 0 {
		return 1, nil
	}
	return epoch, nil
}

func validateLayerConstraintsTx(ctx context.Context, tx *sql.Tx, spec ExperimentSpec) error {
	if spec.Layer != "" {
		var otherID, otherMode string
		err := tx.QueryRowContext(ctx, `
			SELECT experiment_id, layer_mode FROM jev_experiments
			WHERE layer = ? AND experiment_id != ? AND layer_mode != ? LIMIT 1
		`, spec.Layer, spec.ID, spec.LayerMode).Scan(&otherID, &otherMode)
		if err == nil {
			return fmt.Errorf("%w: layer %q has %s experiment %q, cannot place %s experiment %q",
				ErrExperimentLayerModeConflict, spec.Layer, otherMode, otherID, spec.LayerMode, spec.ID)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	if spec.LayerMode == LayerModeExclusive && IsOccupyingExperimentState(spec.State) && spec.BucketStart < spec.BucketEnd {
		var (
			otherID            string
			otherStart, otherE int
		)
		err := tx.QueryRowContext(ctx, `
			SELECT experiment_id, bucket_start, bucket_end FROM jev_experiments
			WHERE layer = ? AND layer_mode = 'exclusive' AND experiment_id != ?
			  AND state IN ('running', 'paused', 'baking', 'awaiting_graduation_approval')
			  AND bucket_start < bucket_end AND bucket_start < ? AND bucket_end > ? LIMIT 1
		`, spec.Layer, spec.ID, spec.BucketEnd, spec.BucketStart).Scan(&otherID, &otherStart, &otherE)
		if err == nil {
			return fmt.Errorf("%w: %q [%d,%d) overlaps %q [%d,%d) in exclusive layer %q",
				ErrExperimentBucketOverlap, spec.ID, spec.BucketStart, spec.BucketEnd, otherID, otherStart, otherE, spec.Layer)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	return nil
}

// UpsertExperiment inserts or updates an experiment atomically after verifying
// field validity, layer-mode consistency, and exclusive-layer bucket
// non-overlap among occupying experiments.
func (s *Store) UpsertExperiment(ctx context.Context, spec ExperimentSpec) (*ExperimentSpec, error) {
	ctx, err := s.prepareExperimentOp(ctx, false)
	if err != nil {
		return nil, err
	}
	norm, err := normalizeAndValidateExperimentSpec(spec)
	if err != nil {
		return nil, err
	}
	cfgBytes, err := json.Marshal(norm.Config)
	if err != nil {
		return nil, fmt.Errorf("decisions: marshal experiment config: %w", err)
	}
	cfgJSON := string(cfgBytes)

	var saved ExperimentSpec
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		if err := validateLayerConstraintsTx(ctx, tx, norm); err != nil {
			return err
		}
		existing, err := getExperimentTx(ctx, tx, norm.ID)
		if err != nil {
			return err
		}
		nowNs := time.Now().UTC().UnixNano()
		cur := norm
		if existing == nil {
			if cur.CreatedAtNs <= 0 {
				cur.CreatedAtNs = nowNs
			}
			if cur.UpdatedAtNs <= 0 {
				cur.UpdatedAtNs = nowNs
			}
			if cur.RuntimeEpoch <= 0 {
				if cur.RuntimeEpoch, err = currentRuntimeEpochNumTx(ctx, tx); err != nil {
					return err
				}
			}
			if cur.BakeStartedAtNs <= 0 && cur.State == ExperimentStateBaking {
				cur.BakeStartedAtNs = nowNs
			}
		} else {
			cur.CreatedAtNs = existing.CreatedAtNs
			cur.UpdatedAtNs = nowNs
			if cur.RuntimeEpoch <= 0 {
				cur.RuntimeEpoch = existing.RuntimeEpoch
			}
			if cur.BakeStartedAtNs <= 0 {
				if cur.State == ExperimentStateBaking && existing.State != ExperimentStateBaking {
					cur.BakeStartedAtNs = nowNs
				} else {
					cur.BakeStartedAtNs = existing.BakeStartedAtNs
				}
			}
			if cur.LastTransitionAtNs <= 0 {
				cur.LastTransitionAtNs = existing.LastTransitionAtNs
				if cur.State != existing.State || cur.TreatmentPct != existing.TreatmentPct {
					cur.LastTransitionAtNs = nowNs
				}
			}
		}
		const q = `INSERT INTO jev_experiments (
			` + experimentSelectCols + `
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(experiment_id) DO UPDATE SET
			flag_key=excluded.flag_key, layer=excluded.layer, layer_mode=excluded.layer_mode,
			salt=excluded.salt, bucket_start=excluded.bucket_start, bucket_end=excluded.bucket_end,
			treatment_pct=excluded.treatment_pct, state=excluded.state, description=excluded.description,
			owner=excluded.owner, primary_metric=excluded.primary_metric, config_json=excluded.config_json,
			runtime_epoch=excluded.runtime_epoch, bake_started_at_ns=excluded.bake_started_at_ns,
			last_transition_at_ns=excluded.last_transition_at_ns, updated_at_ns=excluded.updated_at_ns`
		if _, err := tx.ExecContext(ctx, q,
			cur.ID, cur.FlagKey, cur.Layer, cur.LayerMode, cur.Salt,
			cur.BucketStart, cur.BucketEnd, cur.TreatmentPct,
			cur.State, cur.Description, cur.Owner, cur.PrimaryMetric,
			cfgJSON, cur.RuntimeEpoch,
			cur.BakeStartedAtNs, cur.LastTransitionAtNs, cur.CreatedAtNs, cur.UpdatedAtNs,
		); err != nil {
			return err
		}
		saved = cur
		return nil
	}); err != nil {
		return nil, err
	}
	s.maybeMaintain(ctx)
	return &saved, nil
}

// GetExperiment returns the registered experiment matching experimentID, or
// ErrExperimentNotFound if it does not exist.
func (s *Store) GetExperiment(ctx context.Context, experimentID string) (*ExperimentSpec, error) {
	ctx, err := s.prepareExperimentOp(ctx, true)
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(experimentID)
	if id == "" {
		return nil, ErrExperimentNotFound
	}
	spec, err := scanExperimentSpec(s.readDB.QueryRowContext(ctx,
		`SELECT `+experimentSelectCols+` FROM jev_experiments WHERE experiment_id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s", ErrExperimentNotFound, id)
	}
	if err != nil {
		return nil, fmt.Errorf("decisions: get experiment %q: %w", id, err)
	}
	return &spec, nil
}

// ListExperiments returns all registered experiments matching filter, ordered
// by experiment_id ascending.
func (s *Store) ListExperiments(ctx context.Context, filter ExperimentFilter) ([]ExperimentSpec, error) {
	ctx, err := s.prepareExperimentOp(ctx, true)
	if err != nil {
		return nil, err
	}
	var (
		where []string
		args  []any
	)
	if st := strings.ToLower(strings.TrimSpace(filter.State)); st != "" {
		where, args = append(where, "state = ?"), append(args, st)
	}
	if l := strings.TrimSpace(filter.Layer); l != "" {
		where, args = append(where, "layer = ?"), append(args, l)
	}
	if fk := strings.TrimSpace(filter.FlagKey); fk != "" {
		where, args = append(where, "flag_key = ?"), append(args, fk)
	}
	q := `SELECT ` + experimentSelectCols + ` FROM jev_experiments`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, " AND ")
	}
	q += ` ORDER BY experiment_id ASC`
	rows, err := s.readDB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("decisions: list experiments: %w", err)
	}
	defer rows.Close()
	out := []ExperimentSpec{}
	for rows.Next() {
		spec, err := scanExperimentSpec(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, spec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate experiments: %w", err)
	}
	return out, nil
}

// SetExperimentPercentage atomically updates treatment_pct and optional
// [bucketStart, bucketEnd) bounds for experimentID, rejecting exclusive-layer
// overlaps against other occupying experiments with ErrExperimentBucketOverlap.
func (s *Store) SetExperimentPercentage(ctx context.Context, experimentID string, treatmentPct int, bucketStart, bucketEnd *int) (*ExperimentSpec, error) {
	ctx, err := s.prepareExperimentOp(ctx, false)
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(experimentID)
	if id == "" {
		return nil, ErrExperimentNotFound
	}
	if treatmentPct < 0 || treatmentPct > 100 {
		return nil, fmt.Errorf("%w: treatment_pct must be in [0, 100] (got %d)", ErrInvalidExperiment, treatmentPct)
	}
	var updated ExperimentSpec
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		cur, err := getExperimentTx(ctx, tx, id)
		if err != nil {
			return err
		}
		if cur == nil {
			return fmt.Errorf("%w: %s", ErrExperimentNotFound, id)
		}
		next := *cur
		next.TreatmentPct = treatmentPct
		if bucketStart != nil {
			next.BucketStart = *bucketStart
		}
		if bucketEnd != nil {
			next.BucketEnd = *bucketEnd
		}
		if next.BucketStart < 0 || next.BucketEnd > 100 || next.BucketStart > next.BucketEnd {
			return fmt.Errorf("%w: bucket range [%d, %d) must satisfy 0 <= bucket_start <= bucket_end <= 100",
				ErrInvalidExperiment, next.BucketStart, next.BucketEnd)
		}
		if err := validateLayerConstraintsTx(ctx, tx, next); err != nil {
			return err
		}
		nowNs := time.Now().UTC().UnixNano()
		if next.TreatmentPct != cur.TreatmentPct || next.BucketStart != cur.BucketStart || next.BucketEnd != cur.BucketEnd {
			next.LastTransitionAtNs = nowNs
		}
		next.UpdatedAtNs = nowNs
		if _, err := tx.ExecContext(ctx, `
			UPDATE jev_experiments
			SET treatment_pct = ?, bucket_start = ?, bucket_end = ?, last_transition_at_ns = ?, updated_at_ns = ?
			WHERE experiment_id = ?
		`, next.TreatmentPct, next.BucketStart, next.BucketEnd, next.LastTransitionAtNs, next.UpdatedAtNs, next.ID); err != nil {
			return err
		}
		updated = next
		return nil
	}); err != nil {
		return nil, err
	}
	s.maybeMaintain(ctx)
	return &updated, nil
}

// SetExperimentState atomically transitions experimentID to state after
// checking layer-mode consistency and exclusive-layer overlap constraints.
// Transitioning into baking initializes bake_started_at_ns.
func (s *Store) SetExperimentState(ctx context.Context, experimentID string, state ExperimentState) (*ExperimentSpec, error) {
	ctx, err := s.prepareExperimentOp(ctx, false)
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(experimentID)
	if id == "" {
		return nil, ErrExperimentNotFound
	}
	normState := strings.ToLower(strings.TrimSpace(state))
	if !IsValidExperimentState(normState) {
		return nil, fmt.Errorf("%w: invalid state %q", ErrInvalidExperiment, state)
	}
	var updated ExperimentSpec
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		cur, err := getExperimentTx(ctx, tx, id)
		if err != nil {
			return err
		}
		if cur == nil {
			return fmt.Errorf("%w: %s", ErrExperimentNotFound, id)
		}
		next := *cur
		next.State = normState
		if err := validateLayerConstraintsTx(ctx, tx, next); err != nil {
			return err
		}
		nowNs := time.Now().UTC().UnixNano()
		if normState == ExperimentStateBaking && cur.State != ExperimentStateBaking {
			next.BakeStartedAtNs = nowNs
		}
		if normState != cur.State {
			next.LastTransitionAtNs = nowNs
		}
		next.UpdatedAtNs = nowNs
		if _, err := tx.ExecContext(ctx, `
			UPDATE jev_experiments
			SET state = ?, bake_started_at_ns = ?, last_transition_at_ns = ?, updated_at_ns = ?
			WHERE experiment_id = ?
		`, next.State, next.BakeStartedAtNs, next.LastTransitionAtNs, next.UpdatedAtNs, next.ID); err != nil {
			return err
		}
		updated = next
		return nil
	}); err != nil {
		return nil, err
	}
	s.maybeMaintain(ctx)
	return &updated, nil
}

// ListAssignmentsForUnit returns all persisted sticky assignments for unitKey
// ordered by experiment_id ascending.
func (s *Store) ListAssignmentsForUnit(ctx context.Context, unitKey string) ([]ExperimentAssignment, error) {
	ctx, err := s.prepareExperimentOp(ctx, true)
	if err != nil {
		return nil, err
	}
	uk := strings.TrimSpace(unitKey)
	if uk == "" {
		return []ExperimentAssignment{}, nil
	}
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT `+experimentAssignmentCols+`
		FROM jev_experiment_assignments WHERE unit_key = ? ORDER BY experiment_id ASC
	`, uk)
	if err != nil {
		return nil, fmt.Errorf("decisions: list assignments for unit %q: %w", uk, err)
	}
	defer rows.Close()
	out := []ExperimentAssignment{}
	for rows.Next() {
		a, err := scanExperimentAssignment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate assignments for unit %q: %w", uk, err)
	}
	return out, nil
}

func (s *Store) getStickyAssignmentsByFlag(ctx context.Context, flagKey, unitKey string) (map[string]ExperimentAssignment, error) {
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT `+experimentAssignmentCols+`
		FROM jev_experiment_assignments WHERE flag_key = ? AND unit_key = ? ORDER BY experiment_id ASC
	`, flagKey, unitKey)
	if err != nil {
		return nil, fmt.Errorf("decisions: query sticky assignments for (%q, %q): %w", flagKey, unitKey, err)
	}
	defer rows.Close()
	out := make(map[string]ExperimentAssignment)
	for rows.Next() {
		a, err := scanExperimentAssignment(rows)
		if err != nil {
			return nil, err
		}
		out[a.ExperimentID] = a
	}
	return out, rows.Err()
}

func evalResultForSpec(exp ExperimentSpec, arm string, epoch int64, bucket int, enabled, sticky, inSlice bool) ExperimentEvalResult {
	return ExperimentEvalResult{
		ExperimentID: exp.ID,
		FlagKey:      exp.FlagKey,
		Layer:        exp.Layer,
		Arm:          arm,
		State:        exp.State,
		RuntimeEpoch: epoch,
		StageAtNs:    exp.LastTransitionAtNs,
		TreatmentPct: exp.TreatmentPct,
		Bucket:       bucket,
		Enabled:      enabled,
		Sticky:       sticky,
		InSlice:      inSlice,
	}
}

func evalResultForAssignment(exp ExperimentSpec, a ExperimentAssignment, sticky bool) ExperimentEvalResult {
	res := evalResultForSpec(exp, a.Arm, a.RuntimeEpoch, a.Bucket, a.Arm == ArmTreatment, sticky, true)
	res.StageAtNs, res.TreatmentPct = a.StageAtNs, a.TreatmentPct
	return res
}

func evalResultTerminalOverride(exp ExperimentSpec) (ExperimentEvalResult, bool) {
	switch exp.State {
	case ExperimentStateKilled, ExperimentStateRolledBack:
		return evalResultForSpec(exp, ArmControl, exp.RuntimeEpoch, 0, false, false, false), true
	case ExperimentStateGraduated:
		return evalResultForSpec(exp, ArmTreatment, exp.RuntimeEpoch, 0, true, false, true), true
	default:
		return ExperimentEvalResult{}, false
	}
}

func (s *Store) persistStickyAssignment(ctx context.Context, exp ExperimentSpec, unitKey string) (ExperimentEvalResult, error) {
	var (
		res      ExperimentEvalResult
		inserted bool
	)
	err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		latest, err := getExperimentTx(ctx, tx, exp.ID)
		if err != nil {
			return err
		}
		if latest == nil {
			res = ExperimentEvalResult{FlagKey: exp.FlagKey, Arm: ArmControl}
			return nil
		}
		if term, ok := evalResultTerminalOverride(*latest); ok {
			res = term
			return nil
		}
		if !IsOccupyingExperimentState(latest.State) {
			res = evalResultForSpec(*latest, ArmControl, latest.RuntimeEpoch, 0, false, false, false)
			return nil
		}
		existing, err := scanExperimentAssignment(tx.QueryRowContext(ctx, `
			SELECT `+experimentAssignmentCols+`
			FROM jev_experiment_assignments WHERE experiment_id = ? AND unit_key = ?
		`, latest.ID, unitKey))
		if err == nil {
			res = evalResultForAssignment(*latest, existing, true)
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if !IsActiveExperimentState(latest.State) {
			res = evalResultForSpec(*latest, ArmControl, latest.RuntimeEpoch, 0, false, false, false)
			return nil
		}
		arm, bucket, inSlice, assigned := AssignExperimentForSpec(*latest, unitKey)
		epoch, err := currentRuntimeEpochNumTx(ctx, tx)
		if err != nil {
			return err
		}
		if !assigned || !inSlice {
			res = evalResultForSpec(*latest, ArmControl, epoch, bucket, false, false, false)
			return nil
		}
		execRes, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO jev_experiment_assignments (
				`+experimentAssignmentCols+`
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, latest.ID, unitKey, latest.FlagKey, latest.Layer, arm, bucket, epoch, time.Now().UTC().UnixNano(), latest.LastTransitionAtNs, latest.TreatmentPct)
		if err != nil {
			return err
		}
		rowsAffected, _ := execRes.RowsAffected()
		inserted = rowsAffected > 0
		winner, err := scanExperimentAssignment(tx.QueryRowContext(ctx, `
			SELECT `+experimentAssignmentCols+`
			FROM jev_experiment_assignments WHERE experiment_id = ? AND unit_key = ?
		`, latest.ID, unitKey))
		if err != nil {
			return err
		}
		res = evalResultForAssignment(*latest, winner, !inserted)
		return nil
	})
	if err != nil {
		return ExperimentEvalResult{FlagKey: exp.FlagKey, Arm: ArmControl}, err
	}
	if inserted {
		s.maybeMaintain(ctx)
	}
	return res, nil
}

func (s *Store) evalExperimentSpec(ctx context.Context, exp ExperimentSpec, unitKey string, existing *ExperimentAssignment) (ExperimentEvalResult, error) {
	if term, ok := evalResultTerminalOverride(exp); ok {
		return term, nil
	}
	if !IsOccupyingExperimentState(exp.State) {
		return evalResultForSpec(exp, ArmControl, exp.RuntimeEpoch, 0, false, false, false), nil
	}
	if existing != nil {
		return evalResultForAssignment(exp, *existing, true), nil
	}
	if !IsActiveExperimentState(exp.State) {
		return evalResultForSpec(exp, ArmControl, exp.RuntimeEpoch, 0, false, false, false), nil
	}
	_, bucket, inSlice, assigned := AssignExperimentForSpec(exp, unitKey)
	if !assigned || !inSlice {
		return evalResultForSpec(exp, ArmControl, exp.RuntimeEpoch, bucket, false, false, false), nil
	}
	return s.persistStickyAssignment(ctx, exp, unitKey)
}

func sortExperimentsForEval(exps []ExperimentSpec) {
	slices.SortFunc(exps, func(a, b ExperimentSpec) int {
		if a.UpdatedAtNs > b.UpdatedAtNs {
			return -1
		}
		if a.UpdatedAtNs < b.UpdatedAtNs {
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
}

// EvalExperiment evaluates flagKey for unitKey with sticky assignment semantics.
//
// If unitKey already holds a persisted assignment to a matching occupying
// experiment (running, paused, baking, awaiting_graduation_approval), that
// sticky arm is returned unless the experiment is killed or rolled_back (which
// fail closed immediately to control/Enabled=false) or graduated (which
// returns treatment/Enabled=true). Otherwise, active experiments whose layer
// slice contains unitKey compute an arm and persist it via INSERT OR IGNORE
// (re-reading on conflict so concurrent races return the single winning row).
// Draft, paused (without prior assignment), or missing experiments return
// control/Enabled=false without persisting a row.
func (s *Store) EvalExperiment(ctx context.Context, flagKey, unitKey string) (ExperimentEvalResult, error) {
	fk := strings.TrimSpace(flagKey)
	uk := strings.TrimSpace(unitKey)
	failClosed := ExperimentEvalResult{FlagKey: fk, Arm: ArmControl}
	ctx, err := s.prepareExperimentOp(ctx, true)
	if err != nil || fk == "" || uk == "" {
		return failClosed, err
	}
	candidates, err := s.ListExperiments(ctx, ExperimentFilter{FlagKey: fk})
	if err != nil || len(candidates) == 0 {
		return failClosed, err
	}
	sortExperimentsForEval(candidates)
	stickyByExp, err := s.getStickyAssignmentsByFlag(ctx, fk, uk)
	if err != nil {
		return failClosed, err
	}
	for _, exp := range candidates {
		if !IsOccupyingExperimentState(exp.State) {
			continue
		}
		if a, ok := stickyByExp[exp.ID]; ok {
			return evalResultForAssignment(exp, a, true), nil
		}
	}
	var firstOutOfSlice *ExperimentEvalResult
	for _, exp := range candidates {
		if !IsActiveExperimentState(exp.State) {
			continue
		}
		res, err := s.evalExperimentSpec(ctx, exp, uk, nil)
		if err != nil {
			return failClosed, err
		}
		if res.InSlice {
			return res, nil
		}
		if firstOutOfSlice == nil {
			cp := res
			firstOutOfSlice = &cp
		}
	}
	for _, exp := range candidates {
		if exp.State == ExperimentStateGraduated {
			return s.evalExperimentSpec(ctx, exp, uk, nil)
		}
	}
	if firstOutOfSlice != nil {
		return *firstOutOfSlice, nil
	}
	return s.evalExperimentSpec(ctx, candidates[0], uk, nil)
}

// EvalAllExperiments evaluates every registered experiment for unitKey,
// returning results ordered by experiment_id ascending.
func (s *Store) EvalAllExperiments(ctx context.Context, unitKey string) ([]ExperimentEvalResult, error) {
	ctx, err := s.prepareExperimentOp(ctx, true)
	if err != nil {
		return nil, err
	}
	uk := strings.TrimSpace(unitKey)
	if uk == "" {
		return []ExperimentEvalResult{}, nil
	}
	exps, err := s.ListExperiments(ctx, ExperimentFilter{})
	if err != nil {
		return nil, err
	}
	assignments, err := s.ListAssignmentsForUnit(ctx, uk)
	if err != nil {
		return nil, err
	}
	byExp := make(map[string]ExperimentAssignment, len(assignments))
	for _, a := range assignments {
		byExp[a.ExperimentID] = a
	}
	out := make([]ExperimentEvalResult, 0, len(exps))
	for _, exp := range exps {
		var existing *ExperimentAssignment
		if a, ok := byExp[exp.ID]; ok {
			cp := a
			existing = &cp
		}
		res, err := s.evalExperimentSpec(ctx, exp, uk, existing)
		if err != nil {
			return nil, err
		}
		out = append(out, res)
	}
	return out, nil
}

// ActiveArmVector returns a map of experiment_id -> arm for all persisted
// sticky assignments held by unitKey.
func (s *Store) ActiveArmVector(ctx context.Context, unitKey string) (map[string]string, error) {
	if s == nil || s.closed.Load() || s.readDB == nil {
		return map[string]string{}, errNilStore
	}
	assignments, err := s.ListAssignmentsForUnit(ctx, unitKey)
	if err != nil {
		return map[string]string{}, err
	}
	vec := make(map[string]string, len(assignments))
	for _, a := range assignments {
		vec[a.ExperimentID] = a.Arm
	}
	return vec, nil
}

// CurrentRuntimeEpoch returns the latest row from jev_runtime_epochs (seeded
// lazily at epoch 1 with reason "initial").
func (s *Store) CurrentRuntimeEpoch(ctx context.Context) (RuntimeEpoch, error) {
	ctx, err := s.prepareExperimentOp(ctx, true)
	if err != nil {
		return RuntimeEpoch{}, err
	}
	ep, err := scanRuntimeEpoch(s.readDB.QueryRowContext(ctx, `
		SELECT epoch, runtime_version, git_sha, reason, graduated_experiment_id, actor, created_at_ns
		FROM jev_runtime_epochs ORDER BY epoch DESC LIMIT 1
	`))
	if err != nil {
		return RuntimeEpoch{}, fmt.Errorf("decisions: current runtime epoch: %w", err)
	}
	return ep, nil
}

// ListRuntimeEpochs returns all rows from jev_runtime_epochs ordered newest first.
func (s *Store) ListRuntimeEpochs(ctx context.Context) ([]RuntimeEpoch, error) {
	ctx, err := s.prepareExperimentOp(ctx, true)
	if err != nil {
		return nil, err
	}
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT epoch, runtime_version, git_sha, reason, graduated_experiment_id, actor, created_at_ns
		FROM jev_runtime_epochs ORDER BY epoch DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("decisions: list runtime epochs: %w", err)
	}
	defer rows.Close()
	out := []RuntimeEpoch{}
	for rows.Next() {
		ep, err := scanRuntimeEpoch(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ep)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate runtime epochs: %w", err)
	}
	return out, nil
}

// BumpRuntimeEpoch inserts a new monotonically increasing runtime epoch row and
// returns it with its assigned Epoch number and timestamp.
func (s *Store) BumpRuntimeEpoch(ctx context.Context, req RuntimeEpoch) (RuntimeEpoch, error) {
	ctx, err := s.prepareExperimentOp(ctx, false)
	if err != nil {
		return RuntimeEpoch{}, err
	}
	ep := RuntimeEpoch{
		RuntimeVersion:        strings.TrimSpace(req.RuntimeVersion),
		GitSHA:                strings.TrimSpace(req.GitSHA),
		Reason:                strings.TrimSpace(req.Reason),
		GraduatedExperimentID: strings.TrimSpace(req.GraduatedExperimentID),
		Actor:                 strings.TrimSpace(req.Actor),
		CreatedAtNs:           time.Now().UTC().UnixNano(),
	}
	if ep.Actor == "" {
		ep.Actor = "system"
	}
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			INSERT INTO jev_runtime_epochs (
				runtime_version, git_sha, reason, graduated_experiment_id, actor, created_at_ns
			) VALUES (?, ?, ?, ?, ?, ?)
		`, ep.RuntimeVersion, ep.GitSHA, ep.Reason, ep.GraduatedExperimentID, ep.Actor, ep.CreatedAtNs)
		if err != nil {
			return err
		}
		ep.Epoch, err = res.LastInsertId()
		return err
	}); err != nil {
		return RuntimeEpoch{}, fmt.Errorf("decisions: bump runtime epoch: %w", err)
	}
	s.maybeMaintain(ctx)
	return ep, nil
}

// ExperimentRegistry is a thin facade over *Store exposing the layered
// experiment registry, sticky evaluation, and runtime epoch operations.
type ExperimentRegistry struct {
	store *Store
}

// NewExperimentRegistry wraps s, returning nil when s is nil.
func NewExperimentRegistry(s *Store) *ExperimentRegistry {
	if s == nil {
		return nil
	}
	return &ExperimentRegistry{store: s}
}

// Store returns the underlying *Store, or nil when r is nil.
func (r *ExperimentRegistry) Store() *Store {
	if r == nil {
		return nil
	}
	return r.store
}

func (r *ExperimentRegistry) requireStore() (*Store, error) {
	if r == nil || r.store == nil {
		return nil, errNilExperimentRegistry
	}
	return r.store, nil
}

func (r *ExperimentRegistry) UpsertExperiment(ctx context.Context, spec ExperimentSpec) (*ExperimentSpec, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.UpsertExperiment(ctx, spec)
}

func (r *ExperimentRegistry) GetExperiment(ctx context.Context, experimentID string) (*ExperimentSpec, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.GetExperiment(ctx, experimentID)
}

func (r *ExperimentRegistry) ListExperiments(ctx context.Context, filter ExperimentFilter) ([]ExperimentSpec, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListExperiments(ctx, filter)
}

func (r *ExperimentRegistry) SetExperimentPercentage(ctx context.Context, experimentID string, treatmentPct int, bucketStart, bucketEnd *int) (*ExperimentSpec, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.SetExperimentPercentage(ctx, experimentID, treatmentPct, bucketStart, bucketEnd)
}

func (r *ExperimentRegistry) SetExperimentState(ctx context.Context, experimentID string, state ExperimentState) (*ExperimentSpec, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.SetExperimentState(ctx, experimentID, state)
}

func (r *ExperimentRegistry) EvalExperiment(ctx context.Context, flagKey, unitKey string) (ExperimentEvalResult, error) {
	st, err := r.requireStore()
	if err != nil {
		return ExperimentEvalResult{FlagKey: strings.TrimSpace(flagKey), Arm: ArmControl}, err
	}
	return st.EvalExperiment(ctx, flagKey, unitKey)
}

func (r *ExperimentRegistry) EvalAllExperiments(ctx context.Context, unitKey string) ([]ExperimentEvalResult, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.EvalAllExperiments(ctx, unitKey)
}

func (r *ExperimentRegistry) ActiveArmVector(ctx context.Context, unitKey string) (map[string]string, error) {
	st, err := r.requireStore()
	if err != nil {
		return map[string]string{}, err
	}
	return st.ActiveArmVector(ctx, unitKey)
}

func (r *ExperimentRegistry) ListAssignmentsForUnit(ctx context.Context, unitKey string) ([]ExperimentAssignment, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListAssignmentsForUnit(ctx, unitKey)
}

func (r *ExperimentRegistry) CurrentRuntimeEpoch(ctx context.Context) (RuntimeEpoch, error) {
	st, err := r.requireStore()
	if err != nil {
		return RuntimeEpoch{}, err
	}
	return st.CurrentRuntimeEpoch(ctx)
}

func (r *ExperimentRegistry) ListRuntimeEpochs(ctx context.Context) ([]RuntimeEpoch, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListRuntimeEpochs(ctx)
}

func (r *ExperimentRegistry) BumpRuntimeEpoch(ctx context.Context, req RuntimeEpoch) (RuntimeEpoch, error) {
	st, err := r.requireStore()
	if err != nil {
		return RuntimeEpoch{}, err
	}
	return st.BumpRuntimeEpoch(ctx, req)
}
