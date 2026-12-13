package decisions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	storeSQLiteTimeout       = 10 * time.Second
	storeSQLiteCachePages    = -512
	storeMaintainInterval    = 64
	storeSQLiteBusyMaxTries  = 8
	storeSQLiteBusyBaseDelay = 10 * time.Millisecond

	shadowStoreSchema = `
CREATE TABLE IF NOT EXISTS jev_observations (
	decision_id TEXT PRIMARY KEY,
	hook TEXT NOT NULL,
	question_id TEXT NOT NULL DEFAULT '',
	question_type TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	ab_group TEXT NOT NULL DEFAULT '',
	fallback_used INTEGER NOT NULL DEFAULT 0,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	run_id TEXT NOT NULL DEFAULT '',
	node_id TEXT NOT NULL DEFAULT '',
	predicted_label TEXT NOT NULL DEFAULT '',
	predicted_bool INTEGER,
	predicted_prob REAL NOT NULL DEFAULT 0,
	confidence REAL NOT NULL DEFAULT 0,
	applicability REAL NOT NULL DEFAULT 1,
	predicted_score REAL,
	probabilities_json TEXT NOT NULL DEFAULT '',
	latency_ms INTEGER NOT NULL DEFAULT 0,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	blocked INTEGER NOT NULL DEFAULT 0,
	block_reason TEXT NOT NULL DEFAULT '',
	error_text TEXT NOT NULL DEFAULT '',
	input_digest TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_obs_hook_ts ON jev_observations(hook, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_obs_model_ts ON jev_observations(model, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_obs_swarm_task ON jev_observations(swarm_id, task_name);

CREATE TABLE IF NOT EXISTS jev_outcomes (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	decision_id TEXT NOT NULL UNIQUE,
	hook TEXT NOT NULL DEFAULT '',
	baseline_label TEXT NOT NULL DEFAULT '',
	baseline_bool INTEGER,
	actual_label TEXT NOT NULL DEFAULT '',
	actual_bool INTEGER,
	outcome_success INTEGER,
	notes TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_out_hook_ts ON jev_outcomes(hook, created_at_ns);
`
)

var errNoSQLiteDriver = errors.New("decisions: no SQLite database/sql driver registered")

// Store persists Jev shadow observations and outcomes in SQLite WAL (jev_shadow.db).
// Production files only import database/sql; driver registration happens in tests or cmd/dag-runner.
type Store struct {
	writeDB    *sql.DB
	readDB     *sql.DB
	closeErr   error
	dbPath     string
	driver     string
	closeOnce  sync.Once
	writeCount atomic.Uint64
	closed     atomic.Bool
}

func detectSQLiteDriver() string {
	registered := sql.Drivers()
	for _, cand := range []string{"sqlite", "sqlite3", "sqlite_wal"} {
		if slices.Contains(registered, cand) {
			return cand
		}
	}
	return ""
}

func sqliteFileURI(dbPath, rawQuery string) (string, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return "", fmt.Errorf("decisions: abs sqlite path %q: %w", dbPath, err)
	}
	slash := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	return (&url.URL{Scheme: "file", Path: slash, RawQuery: rawQuery}).String(), nil
}

// ResolveShadowDBPath resolves a directory or explicit DB path to a jev_shadow.db file path.
func ResolveShadowDBPath(pathOrDir string) string {
	p := strings.TrimSpace(pathOrDir)
	if p == "" {
		return ""
	}
	if strings.HasSuffix(strings.ToLower(p), ".db") || strings.HasSuffix(strings.ToLower(p), ".sqlite") {
		return p
	}
	return filepath.Join(p, ShadowDBFileName)
}

// OpenStore opens (or initializes) a SQLite WAL Store at pathOrDir.
// If pathOrDir does not end with .db/.sqlite, ShadowDBFileName ("jev_shadow.db") is appended.
func OpenStore(pathOrDir string) (*Store, error) {
	dbPath := ResolveShadowDBPath(pathOrDir)
	if dbPath == "" {
		return nil, errors.New("decisions: empty sqlite db path")
	}
	driver := detectSQLiteDriver()
	if driver == "" {
		return nil, errNoSQLiteDriver
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("decisions: mkdir db dir: %w", err)
	}

	writeDSN := dbPath
	readDSN := dbPath
	if driver == "sqlite" {
		var err error
		writeQuery := fmt.Sprintf("_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)&_pragma=foreign_keys(OFF)", storeSQLiteCachePages)
		if writeDSN, err = sqliteFileURI(dbPath, writeQuery); err != nil {
			return nil, err
		}
		readQuery := fmt.Sprintf("mode=ro&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)&_pragma=query_only(ON)", storeSQLiteCachePages)
		if readDSN, err = sqliteFileURI(dbPath, readQuery); err != nil {
			return nil, err
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), storeSQLiteTimeout)
	defer cancel()

	writeDB, err := openSQLiteConn(ctx, "writeDB", driver, writeDSN, 1)
	if err != nil {
		return nil, err
	}
	if driver != "sqlite" {
		for _, p := range []string{
			"PRAGMA journal_mode=WAL",
			"PRAGMA synchronous=NORMAL",
			"PRAGMA busy_timeout=5000",
			"PRAGMA temp_store=MEMORY",
			fmt.Sprintf("PRAGMA cache_size=%d", storeSQLiteCachePages),
			"PRAGMA foreign_keys=OFF",
		} {
			if _, err := writeDB.ExecContext(ctx, p); err != nil {
				_ = writeDB.Close()
				return nil, fmt.Errorf("decisions: %s: %w", p, err)
			}
		}
	}

	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := writeDB.ExecContext(ctx, shadowStoreSchema)
		return execErr
	}); err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("decisions: init schema: %w", err)
	}
	_ = os.Chmod(dbPath, 0o600)

	readDB := writeDB
	if driver == "sqlite" {
		if rdb, rErr := openSQLiteConn(ctx, "readDB", driver, readDSN, 2); rErr == nil {
			readDB = rdb
		}
	}

	return &Store{
		writeDB: writeDB,
		readDB:  readDB,
		dbPath:  dbPath,
		driver:  driver,
	}, nil
}

func openSQLiteConn(ctx context.Context, role, driver, dsn string, maxConns int) (*sql.DB, error) {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("decisions: open %s: %w", role, err)
	}
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("decisions: ping %s: %w", role, err)
	}
	return db, nil
}

// DBPath returns the resolved SQLite database file path.
func (s *Store) DBPath() string {
	if s == nil {
		return ""
	}
	return s.dbPath
}

// JournalMode returns the active SQLite journal_mode (expected "wal").
func (s *Store) JournalMode(ctx context.Context) (string, error) {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return "", errors.New("decisions: store closed")
	}
	var mode string
	err := s.writeDB.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode)
	return strings.ToLower(strings.TrimSpace(mode)), err
}

// Close checkpoints the WAL and closes database pools cleanly.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		var errs []error
		if s.readDB != nil && s.readDB != s.writeDB {
			if err := s.readDB.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if s.writeDB != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, _ = s.writeDB.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)")
			cancel()
			if err := s.writeDB.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		s.closeErr = errors.Join(errs...)
	})
	return s.closeErr
}

func (s *Store) maybeMaintain(ctx context.Context) {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return
	}
	n := s.writeCount.Add(1)
	if n%storeMaintainInterval == 0 {
		_, _ = s.writeDB.ExecContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)")
		_, _ = s.writeDB.ExecContext(ctx, "PRAGMA shrink_memory")
	}
}

// RecordObservation inserts or replaces an observation row in jev_observations.
func (s *Store) RecordObservation(ctx context.Context, obs Observation) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errors.New("decisions: nil store")
	}
	if strings.TrimSpace(obs.DecisionID) == "" {
		return errors.New("decisions: observation decision_id is required")
	}
	createdAt := obs.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	var probsJSON string
	if len(obs.Probabilities) > 0 {
		if raw, err := json.Marshal(obs.Probabilities); err == nil {
			probsJSON = string(raw)
		}
	}

	const q = `INSERT INTO jev_observations (
		decision_id, hook, question_id, question_type, model, ab_group, fallback_used,
		swarm_id, task_name, run_id, node_id,
		predicted_label, predicted_bool, predicted_prob, confidence, applicability, predicted_score,
		probabilities_json, latency_ms, input_tokens, blocked, block_reason, error_text, input_digest, created_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(decision_id) DO UPDATE SET
		hook=excluded.hook,
		question_id=excluded.question_id,
		question_type=excluded.question_type,
		model=excluded.model,
		ab_group=excluded.ab_group,
		fallback_used=excluded.fallback_used,
		swarm_id=excluded.swarm_id,
		task_name=excluded.task_name,
		run_id=excluded.run_id,
		node_id=excluded.node_id,
		predicted_label=excluded.predicted_label,
		predicted_bool=excluded.predicted_bool,
		predicted_prob=excluded.predicted_prob,
		confidence=excluded.confidence,
		applicability=excluded.applicability,
		predicted_score=excluded.predicted_score,
		probabilities_json=excluded.probabilities_json,
		latency_ms=excluded.latency_ms,
		input_tokens=excluded.input_tokens,
		blocked=excluded.blocked,
		block_reason=excluded.block_reason,
		error_text=excluded.error_text,
		input_digest=excluded.input_digest,
		created_at_ns=excluded.created_at_ns;`

	err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			obs.DecisionID, obs.Hook, obs.QuestionID, obs.QuestionType, obs.Model, obs.ABGroup, boolToInt(obs.FallbackUsed),
			obs.SwarmID, obs.TaskName, obs.RunID, obs.NodeID,
			obs.PredictedLabel, nullableBoolArg(obs.PredictedBool), obs.PredictedProb, obs.Confidence, obs.Applicability, nullableFloatArg(obs.PredictedScore),
			probsJSON, obs.LatencyMs, obs.InputTokens, boolToInt(obs.Blocked), obs.BlockReason, obs.ErrorText, obs.InputDigest, createdAt.UnixNano(),
		)
		return execErr
	})
	if err == nil {
		s.maybeMaintain(ctx)
	}
	return err
}

// RecordOutcome upserts baseline and/or ground-truth outcome metadata in jev_outcomes,
// preserving previously recorded non-empty baseline fields when updating actual outcome later.
func (s *Store) RecordOutcome(ctx context.Context, out Outcome) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errors.New("decisions: nil store")
	}
	if strings.TrimSpace(out.DecisionID) == "" {
		return errors.New("decisions: outcome decision_id is required")
	}
	createdAt := out.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}

	const q = `INSERT INTO jev_outcomes (
		decision_id, hook, baseline_label, baseline_bool, actual_label, actual_bool, outcome_success, notes, created_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(decision_id) DO UPDATE SET
		hook=COALESCE(NULLIF(excluded.hook, ''), jev_outcomes.hook),
		baseline_label=COALESCE(NULLIF(excluded.baseline_label, ''), jev_outcomes.baseline_label),
		baseline_bool=COALESCE(excluded.baseline_bool, jev_outcomes.baseline_bool),
		actual_label=COALESCE(NULLIF(excluded.actual_label, ''), jev_outcomes.actual_label),
		actual_bool=COALESCE(excluded.actual_bool, jev_outcomes.actual_bool),
		outcome_success=COALESCE(excluded.outcome_success, jev_outcomes.outcome_success),
		notes=COALESCE(NULLIF(excluded.notes, ''), jev_outcomes.notes),
		created_at_ns=MAX(excluded.created_at_ns, jev_outcomes.created_at_ns);`

	err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			out.DecisionID, out.Hook, out.BaselineLabel, nullableBoolArg(out.BaselineBool),
			out.ActualLabel, nullableBoolArg(out.ActualBool), nullableBoolArg(out.OutcomeSuccess),
			out.Notes, createdAt.UnixNano(),
		)
		return execErr
	})
	if err == nil {
		s.maybeMaintain(ctx)
	}
	return err
}

// ListJoinedEvaluations reads observations left-joined with jev_outcomes matching filter.
func (s *Store) ListJoinedEvaluations(ctx context.Context, filter ScorecardFilter) ([]JoinedEvaluation, error) {
	if s == nil || s.closed.Load() || s.readDB == nil {
		return nil, errors.New("decisions: nil store")
	}
	var where []string
	var args []any
	if h := strings.TrimSpace(filter.Hook); h != "" {
		where = append(where, "o.hook = ?")
		args = append(args, h)
	}
	if m := strings.TrimSpace(filter.Model); m != "" {
		where = append(where, "o.model = ?")
		args = append(args, m)
	}
	if !filter.Since.IsZero() {
		where = append(where, "o.created_at_ns >= ?")
		args = append(args, filter.Since.UnixNano())
	}

	var qb strings.Builder
	qb.WriteString(`SELECT
		o.decision_id, o.hook, o.question_id, o.question_type, o.model, o.ab_group, o.fallback_used,
		o.swarm_id, o.task_name, o.run_id, o.node_id,
		o.predicted_label, o.predicted_bool, o.predicted_prob, o.confidence, o.applicability, o.predicted_score,
		o.probabilities_json, o.latency_ms, o.input_tokens, o.blocked, o.block_reason, o.error_text, o.input_digest, o.created_at_ns,
		u.decision_id, u.hook, u.baseline_label, u.baseline_bool, u.actual_label, u.actual_bool, u.outcome_success, u.notes, u.created_at_ns
	FROM jev_observations o
	LEFT JOIN jev_outcomes u ON u.decision_id = o.decision_id`)
	if len(where) > 0 {
		qb.WriteString(" WHERE ")
		qb.WriteString(strings.Join(where, " AND "))
	}
	qb.WriteString(" ORDER BY o.created_at_ns ASC, o.decision_id ASC")

	rows, err := s.readDB.QueryContext(ctx, qb.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("decisions: query observations: %w", err)
	}
	defer rows.Close()

	var out []JoinedEvaluation
	for rows.Next() {
		var (
			obs                                    Observation
			fallbackInt, blockedInt                int
			predBoolNS                             sql.NullInt64
			predScoreNF                            sql.NullFloat64
			probsJSON                              string
			obsCreatedNs                           int64
			outID, outHook, baseLbl, actLbl, notes sql.NullString
			baseBoolNS, actBoolNS, outSuccNS       sql.NullInt64
			outCreatedNs                           sql.NullInt64
		)
		if err := rows.Scan(
			&obs.DecisionID, &obs.Hook, &obs.QuestionID, &obs.QuestionType, &obs.Model, &obs.ABGroup, &fallbackInt,
			&obs.SwarmID, &obs.TaskName, &obs.RunID, &obs.NodeID,
			&obs.PredictedLabel, &predBoolNS, &obs.PredictedProb, &obs.Confidence, &obs.Applicability, &predScoreNF,
			&probsJSON, &obs.LatencyMs, &obs.InputTokens, &blockedInt, &obs.BlockReason, &obs.ErrorText, &obs.InputDigest, &obsCreatedNs,
			&outID, &outHook, &baseLbl, &baseBoolNS, &actLbl, &actBoolNS, &outSuccNS, &notes, &outCreatedNs,
		); err != nil {
			return nil, fmt.Errorf("decisions: scan joined evaluation: %w", err)
		}
		obs.FallbackUsed = fallbackInt != 0
		obs.Blocked = blockedInt != 0
		obs.PredictedBool = nullInt64ToBoolPtr(predBoolNS)
		if predScoreNF.Valid {
			v := predScoreNF.Float64
			obs.PredictedScore = &v
		}
		if probsJSON != "" {
			_ = json.Unmarshal([]byte(probsJSON), &obs.Probabilities)
		}
		obs.CreatedAt = time.Unix(0, obsCreatedNs).UTC()

		var outPtr *Outcome
		if outID.Valid && outID.String != "" {
			o := Outcome{
				DecisionID:     outID.String,
				Hook:           outHook.String,
				BaselineLabel:  baseLbl.String,
				BaselineBool:   nullInt64ToBoolPtr(baseBoolNS),
				ActualLabel:    actLbl.String,
				ActualBool:     nullInt64ToBoolPtr(actBoolNS),
				OutcomeSuccess: nullInt64ToBoolPtr(outSuccNS),
				Notes:          notes.String,
			}
			if outCreatedNs.Valid && outCreatedNs.Int64 > 0 {
				o.CreatedAt = time.Unix(0, outCreatedNs.Int64).UTC()
			}
			outPtr = &o
		}
		out = append(out, JoinedEvaluation{
			Observation: obs,
			Outcome:     outPtr,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate joined evaluations: %w", err)
	}
	return out, nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func nullableBoolArg(b *bool) any {
	if b == nil {
		return nil
	}
	if *b {
		return 1
	}
	return 0
}

func nullableFloatArg(f *float64) any {
	if f == nil {
		return nil
	}
	return *f
}

func nullInt64ToBoolPtr(n sql.NullInt64) *bool {
	if !n.Valid {
		return nil
	}
	v := n.Int64 != 0
	return &v
}

func isSQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") || strings.Contains(msg, "database is locked") || strings.Contains(msg, "database table is locked")
}

func retrySQLiteBusy(ctx context.Context, fn func() error) error {
	var err error
	for attempt := 0; attempt < storeSQLiteBusyMaxTries; attempt++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		err = fn()
		if err == nil || !isSQLiteBusyErr(err) {
			return err
		}
		delay := storeSQLiteBusyBaseDelay << attempt
		if delay > 200*time.Millisecond {
			delay = 200 * time.Millisecond
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}
