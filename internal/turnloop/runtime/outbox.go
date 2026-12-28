package runtime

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
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const outboxSchemaSQL = `
CREATE TABLE IF NOT EXISTS turn_observations (
	seq_order           INTEGER PRIMARY KEY AUTOINCREMENT,
	source              TEXT NOT NULL,
	event_id            TEXT NOT NULL,
	swarm_id            TEXT NOT NULL,
	runtime             TEXT NOT NULL,
	session_incarnation TEXT NOT NULL,
	member_name         TEXT NOT NULL DEFAULT '',
	monotonic_seq       INTEGER NOT NULL,
	phase               TEXT NOT NULL,
	record_json         TEXT NOT NULL,
	recorded_at_ns      INTEGER NOT NULL,
	UNIQUE (source, event_id)
);

CREATE INDEX IF NOT EXISTS idx_turn_obs_swarm
	ON turn_observations(swarm_id, seq_order);

CREATE INDEX IF NOT EXISTS idx_turn_obs_stream
	ON turn_observations(runtime, session_incarnation, swarm_id, member_name, monotonic_seq);

CREATE TABLE IF NOT EXISTS decisions (
	seq_order        INTEGER PRIMARY KEY AUTOINCREMENT,
	decision_id      TEXT NOT NULL UNIQUE,
	swarm_id         TEXT NOT NULL,
	trigger_source   TEXT NOT NULL,
	trigger_event_id TEXT NOT NULL,
	snapshot_id      TEXT NOT NULL,
	snapshot_digest  TEXT NOT NULL,
	policy_version   TEXT NOT NULL,
	status           TEXT NOT NULL,
	rebase_count     INTEGER NOT NULL DEFAULT 0,
	snapshot_json    TEXT NOT NULL,
	batch_json       TEXT NOT NULL,
	created_at_ns    INTEGER NOT NULL,
	updated_at_ns    INTEGER NOT NULL,
	UNIQUE (swarm_id, trigger_source, trigger_event_id)
);

CREATE INDEX IF NOT EXISTS idx_decisions_swarm_status
	ON decisions(swarm_id, status, seq_order);

CREATE TABLE IF NOT EXISTS action_outbox (
	decision_id             TEXT NOT NULL,
	action_id               TEXT NOT NULL,
	swarm_id                TEXT NOT NULL,
	seq_order               INTEGER NOT NULL,
	action_json             TEXT NOT NULL,
	status                  TEXT NOT NULL,
	attempts                INTEGER NOT NULL DEFAULT 0,
	reason                  TEXT NOT NULL DEFAULT '',
	receipt_ref             TEXT NOT NULL DEFAULT '',
	pending_launch_count    INTEGER NOT NULL DEFAULT 0,
	resulting_plan_head     TEXT NOT NULL DEFAULT '',
	resulting_demand_rev    INTEGER NOT NULL DEFAULT 0,
	resulting_workforce_rev INTEGER NOT NULL DEFAULT 0,
	result_json             TEXT NOT NULL DEFAULT '',
	created_at_ns           INTEGER NOT NULL,
	updated_at_ns           INTEGER NOT NULL,
	PRIMARY KEY (decision_id, action_id),
	FOREIGN KEY (decision_id) REFERENCES decisions(decision_id)
);

CREATE INDEX IF NOT EXISTS idx_outbox_swarm_status
	ON action_outbox(swarm_id, status, seq_order);

CREATE INDEX IF NOT EXISTS idx_outbox_status
	ON action_outbox(status, decision_id);

CREATE TABLE IF NOT EXISTS swarm_cursors (
	swarm_id         TEXT PRIMARY KEY,
	last_decision_id TEXT NOT NULL DEFAULT '',
	updated_at_ns    INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS pool_watch_cursors (
	pool_id          TEXT PRIMARY KEY,
	last_seq         INTEGER NOT NULL DEFAULT 0,
	next_turn_seq    INTEGER NOT NULL DEFAULT 0,
	updated_at_ns    INTEGER NOT NULL
);
`

// OutboxStore is the durable SQLite WAL backing store for Package I runtime
// turn observations, atomic decision+outbox commits, idempotent action state
// transitions, and pool watch cursors.
type OutboxStore struct {
	mu               sync.Mutex
	db               *sql.DB
	dbPath           string
	lockBasePath     string
	osLeaseSupported bool
	closed           bool
}

// sqliteCodedError narrows driver-specific SQLite error classification without
// importing modernc.org/sqlite into production library packages.
type sqliteCodedError interface {
	Code() int
}

const (
	sqliteCodeBusy       = 5  // SQLITE_BUSY
	sqliteCodeLocked     = 6  // SQLITE_LOCKED
	sqliteCodeReadOnly   = 8  // SQLITE_READONLY
	sqliteCodeCorrupt    = 11 // SQLITE_CORRUPT
	sqliteCodeFull       = 13 // SQLITE_FULL
	sqliteCodeConstraint = 19 // SQLITE_CONSTRAINT
	sqliteCodeNotADB     = 26 // SQLITE_NOTADB

	outboxPerConnQuery = "_txlock=immediate&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)"
)

func detectSQLiteDriver() string {
	registered := sql.Drivers()
	for _, cand := range []string{"sqlite", "sqlite3", "sqlite_wal"} {
		if slices.Contains(registered, cand) {
			return cand
		}
	}
	return ""
}

func sqlitePrimaryCode(err error) (int, bool) {
	var coded sqliteCodedError
	if errors.As(err, &coded) {
		return coded.Code() & 0xff, true
	}
	return 0, false
}

func classifySQLiteCode(code int) string {
	switch code {
	case sqliteCodeBusy:
		return "sqlite_busy"
	case sqliteCodeLocked:
		return "sqlite_locked"
	case sqliteCodeReadOnly:
		return "sqlite_readonly"
	case sqliteCodeCorrupt, sqliteCodeNotADB:
		return "sqlite_corrupt"
	case sqliteCodeFull:
		return "sqlite_full"
	case sqliteCodeConstraint:
		return "sqlite_constraint"
	default:
		return ""
	}
}

func wrapStorageErr(op string, err error) error {
	if err == nil {
		return nil
	}
	if code, ok := sqlitePrimaryCode(err); ok {
		if label := classifySQLiteCode(code); label != "" {
			return fmt.Errorf("%w (%s, code=%d): %s: %w", ErrStorageFailure, label, code, op, err)
		}
		return fmt.Errorf("%w (code=%d): %s: %w", ErrStorageFailure, code, op, err)
	}
	return fmt.Errorf("%w: %s: %w", ErrStorageFailure, op, err)
}

func verifyOutboxConnectionPragmas(ctx context.Context, db *sql.DB) error {
	var journalMode string
	if err := db.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&journalMode); err != nil {
		return wrapStorageErr("verify journal_mode", err)
	}
	if !strings.EqualFold(strings.TrimSpace(journalMode), "wal") {
		return fmt.Errorf("%w: expected WAL journal_mode, got %q", ErrStorageFailure, journalMode)
	}
	var syncMode int
	if err := db.QueryRowContext(ctx, `PRAGMA synchronous`).Scan(&syncMode); err != nil {
		return wrapStorageErr("verify synchronous", err)
	}
	if syncMode != 2 { // 2 == FULL
		return fmt.Errorf("%w: expected synchronous=FULL (2), got %d", ErrStorageFailure, syncMode)
	}
	var fkEnabled int
	if err := db.QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&fkEnabled); err != nil {
		return wrapStorageErr("verify foreign_keys", err)
	}
	if fkEnabled != 1 {
		return fmt.Errorf("%w: expected foreign_keys=ON (1), got %d", ErrStorageFailure, fkEnabled)
	}
	var busyTimeout int
	if err := db.QueryRowContext(ctx, `PRAGMA busy_timeout`).Scan(&busyTimeout); err != nil {
		return wrapStorageErr("verify busy_timeout", err)
	}
	if busyTimeout < 5000 {
		return fmt.Errorf("%w: expected busy_timeout>=5000, got %d", ErrStorageFailure, busyTimeout)
	}
	return nil
}

// OpenOutboxStore opens or initializes a durable SQLite WAL OutboxStore at dbPath
// using the registered database/sql SQLite driver (registered in cmd/dag-runner
// and *_test.go so CLI binaries stay free of modernc.org/sqlite).
func OpenOutboxStore(ctx context.Context, dbPath string) (*OutboxStore, error) {
	return openOutboxStoreInternal(ctx, dbPath, nil)
}

func openOutboxStoreInternal(ctx context.Context, dbPath string, beforeMigrationCommit func(*sql.Tx) error) (*OutboxStore, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanPath := strings.TrimSpace(dbPath)
	if cleanPath == "" || !utf8.ValidString(cleanPath) || strings.IndexByte(cleanPath, 0) >= 0 ||
		cleanPath == ":memory:" || strings.HasPrefix(cleanPath, "file::memory:") {
		return nil, fmt.Errorf("%w: db_path must be a durable filesystem path", ErrInvalidConfig)
	}
	dir := filepath.Dir(cleanPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, wrapStorageErr("create db dir", err)
	}
	absPath, err := filepath.Abs(cleanPath)
	if err != nil {
		return nil, wrapStorageErr("abs db path", err)
	}

	driverName := detectSQLiteDriver()
	if driverName == "" {
		return nil, fmt.Errorf("%w: no registered SQLite database/sql driver (available: %v)", ErrStorageFailure, sql.Drivers())
	}

	preOpenPath, err := resolvePreOpenDBPath(absPath)
	if err != nil {
		return nil, err
	}

	slashPath := filepath.ToSlash(preOpenPath)
	if !strings.HasPrefix(slashPath, "/") {
		slashPath = "/" + slashPath
	}
	openDSN := (&url.URL{
		Scheme:   "file",
		Path:     slashPath,
		RawQuery: outboxPerConnQuery,
	}).String()
	if driverName != "sqlite" {
		openDSN = preOpenPath
	}

	db, err := sql.Open(driverName, openDSN)
	if err != nil {
		return nil, wrapStorageErr("open sqlite", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, wrapStorageErr("ping sqlite", err)
	}
	canonicalPath, err := canonicalizeDBIdentity(preOpenPath)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if driverName != "sqlite" {
		for _, pragma := range []string{
			"PRAGMA journal_mode=WAL",
			"PRAGMA synchronous=FULL",
			"PRAGMA foreign_keys=ON",
			"PRAGMA busy_timeout=5000",
		} {
			if _, err := db.ExecContext(ctx, pragma); err != nil {
				_ = db.Close()
				return nil, wrapStorageErr("apply "+pragma, err)
			}
		}
	}
	if err := verifyOutboxConnectionPragmas(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	if _, err := db.ExecContext(ctx, outboxSchemaSQL); err != nil {
		_ = db.Close()
		return nil, wrapStorageErr("init schema", err)
	}
	if err := applyOwnershipMigration(ctx, db, time.Now().UTC(), beforeMigrationCommit); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &OutboxStore{
		db:               db,
		dbPath:           absPath,
		lockBasePath:     canonicalPath,
		osLeaseSupported: nativeOSLeaseSupported,
	}, nil
}

// Close closes the underlying SQLite handle cleanly.
func (s *OutboxStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.db.Close()
}

// Path returns the resolved filesystem path of the SQLite WAL database.
func (s *OutboxStore) Path() string {
	return s.dbPath
}

// CommitTurnObservation persists one cogito.CommittedObservation idempotently
// keyed by (source, event_id). Plugs directly into cogito.ObserverConfig.CommitStore.
func (s *OutboxStore) CommitTurnObservation(ctx context.Context, rec cogito.CommittedObservation) error {
	if ctx == nil {
		ctx = context.Background()
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("%w: marshal committed observation: %v", ErrStorageFailure, err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrServiceClosed
	}

	_, err = s.db.ExecContext(ctx, `
INSERT INTO turn_observations (
	source, event_id, swarm_id, runtime, session_incarnation,
	member_name, monotonic_seq, phase, record_json, recorded_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(source, event_id) DO NOTHING
`,
		string(rec.Event.Source),
		rec.Event.EventID,
		rec.Event.SwarmID,
		string(rec.Event.Runtime),
		rec.Event.SessionIncarnation,
		rec.Event.MemberName,
		int64(rec.Event.MonotonicSeq),
		string(rec.Event.Phase),
		string(raw),
		rec.RecordedAtUTC.UTC().UnixNano(),
	)
	if err != nil {
		return wrapStorageErr("insert turn observation", err)
	}
	return nil
}

// LoadAllTurnObservations loads every durably committed turn observation in
// commit order so cogito.Observer.Recover restores exact dedupe and sequence
// state on restart.
func (s *OutboxStore) LoadAllTurnObservations(ctx context.Context) ([]cogito.CommittedObservation, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrServiceClosed
	}

	rows, err := s.db.QueryContext(ctx, `SELECT record_json FROM turn_observations ORDER BY seq_order ASC`)
	if err != nil {
		return nil, wrapStorageErr("query turn observations", err)
	}
	defer rows.Close()

	var out []cogito.CommittedObservation
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("%w: scan turn observation: %v", ErrStorageFailure, err)
		}
		var rec cogito.CommittedObservation
		if err := json.Unmarshal([]byte(raw), &rec); err != nil {
			return nil, fmt.Errorf("%w: unmarshal turn observation: %v", ErrStorageFailure, err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: iterate turn observations: %v", ErrStorageFailure, err)
	}
	return out, nil
}

// LookupTurnObservation checks whether (source, eventID) already persisted in
// turn_observations.
func (s *OutboxStore) LookupTurnObservation(ctx context.Context, source contract.EventSource, eventID string) (cogito.CommittedObservation, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return cogito.CommittedObservation{}, false, ErrServiceClosed
	}

	var raw string
	err := s.db.QueryRowContext(ctx, `SELECT record_json FROM turn_observations WHERE source = ? AND event_id = ?`, string(source), eventID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return cogito.CommittedObservation{}, false, nil
	}
	if err != nil {
		return cogito.CommittedObservation{}, false, wrapStorageErr("lookup turn observation", err)
	}
	var rec cogito.CommittedObservation
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return cogito.CommittedObservation{}, false, fmt.Errorf("%w: unmarshal turn observation: %v", ErrStorageFailure, err)
	}
	return rec, true, nil
}

// NextStreamMonotonicSeq returns the next contiguous MonotonicSeq (>= 1) for a
// specific contract.TurnStreamKey based on durably committed turn_observations,
// guaranteeing distinct swarms and owner-epoch incarnations never share one
// counter or fabricate false sequence gaps.
func (s *OutboxStore) NextStreamMonotonicSeq(ctx context.Context, stream contract.TurnStreamKey) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrServiceClosed
	}

	var maxSeq int64
	if err := s.db.QueryRowContext(ctx, `
SELECT COALESCE(MAX(monotonic_seq), 0)
FROM turn_observations
WHERE runtime = ? AND session_incarnation = ? AND swarm_id = ? AND member_name = ?`,
		string(stream.Runtime),
		stream.SessionIncarnation,
		stream.SwarmID,
		stream.MemberName,
	).Scan(&maxSeq); err != nil {
		return 0, wrapStorageErr("query next stream monotonic_seq", err)
	}
	if maxSeq < 0 {
		maxSeq = 0
	}
	return uint64(maxSeq) + 1, nil
}

// CommitDecisionAndOutbox is the primary atomic visibility boundary of Package I.
// Within one SQLite WAL transaction it either:
//   - returns an already-committed decision for (swarmID, triggerSource, triggerEventID)
//     with created=false (idempotent recovery/dedupe), OR
//   - atomically inserts the decision row, all sorted action_outbox rows (status
//     "pending"), and the swarm cursor update, returning created=true.
//
// Zero partial state is ever visible on error or pre-commit interruption.
func (s *OutboxStore) CommitDecisionAndOutbox(
	ctx context.Context,
	triggerSource contract.EventSource,
	triggerEventID string,
	snap contract.DecisionSnapshot,
	batch contract.DecisionBatch,
	orderedActions []contract.Action,
	rebaseCount int,
	rebasedFromID string,
	nowUTC time.Time,
) (CommittedDecision, bool, error) {
	return s.CommitDecisionAndOutboxWithAssignment(
		ctx,
		triggerSource,
		triggerEventID,
		snap,
		batch,
		orderedActions,
		rebaseCount,
		rebasedFromID,
		nil,
		nowUTC,
	)
}

// CommitDecisionAndOutboxWithAssignment atomically verifies or records the
// execution assignment, re-checks duplicates, inserts the decision, outbox
// rows, linked action_operation_mappings, and updates swarm_cursors in one
// SQLite WAL transaction.
func (s *OutboxStore) CommitDecisionAndOutboxWithAssignment(
	ctx context.Context,
	triggerSource contract.EventSource,
	triggerEventID string,
	snap contract.DecisionSnapshot,
	batch contract.DecisionBatch,
	orderedActions []contract.Action,
	rebaseCount int,
	rebasedFromID string,
	assignment *ExecutionAssignment,
	nowUTC time.Time,
) (CommittedDecision, bool, error) {
	return s.commitDecisionAndOutboxWithBindings(
		ctx,
		triggerSource,
		triggerEventID,
		snap,
		batch,
		orderedActions,
		rebaseCount,
		rebasedFromID,
		assignment,
		nil,
		nowUTC,
	)
}

func (s *OutboxStore) commitDecisionAndOutboxWithBindings(
	ctx context.Context,
	triggerSource contract.EventSource,
	triggerEventID string,
	snap contract.DecisionSnapshot,
	batch contract.DecisionBatch,
	orderedActions []contract.Action,
	rebaseCount int,
	rebasedFromID string,
	assignment *ExecutionAssignment,
	localReviewBindings []LocalReviewBinding,
	nowUTC time.Time,
) (CommittedDecision, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if assignment != nil {
		if err := assignment.Validate(); err != nil {
			return CommittedDecision{}, false, err
		}
		if assignment.SwarmID != snap.SwarmID || assignment.TriggerSource != triggerSource || assignment.TriggerEventID != triggerEventID {
			return CommittedDecision{}, false, fmt.Errorf("%w: assignment tuple does not match commit trigger", ErrAssignmentConflict)
		}
	}
	snapJSON, err := json.Marshal(snap)
	if err != nil {
		return CommittedDecision{}, false, fmt.Errorf("%w: marshal snapshot: %v", ErrStorageFailure, err)
	}
	batchCopy := batch
	batchCopy.Actions = orderedActions
	batchJSON, err := json.Marshal(batchCopy)
	if err != nil {
		return CommittedDecision{}, false, fmt.Errorf("%w: marshal decision batch: %v", ErrStorageFailure, err)
	}

	actionJSONs := make([]string, len(orderedActions))
	for i, a := range orderedActions {
		raw, mErr := json.Marshal(a)
		if mErr != nil {
			return CommittedDecision{}, false, fmt.Errorf("%w: marshal action[%d]: %v", ErrStorageFailure, i, mErr)
		}
		actionJSONs[i] = string(raw)
	}

	isCandidate := assignment != nil && assignment.OwnerPath == OwnerPathCandidate
	initialStatus := DecisionCommitted
	if isCandidate {
		initialStatus = DecisionCandidateCommitted
	}
	if len(orderedActions) == 0 {
		initialStatus = DecisionSettled
	}
	initialOutboxStatus := OutboxPending
	if isCandidate {
		initialOutboxStatus = OutboxCandidatePending
	}
	ts := nowUTC.UTC().UnixNano()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return CommittedDecision{}, false, ErrServiceClosed
	}
	if isCandidate && !s.osLeaseSupported {
		return CommittedDecision{}, false, fmt.Errorf("%w: candidate ownership commit requires native OS advisory dispatch lease support", ErrStorageFailure)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return CommittedDecision{}, false, wrapStorageErr("begin commit tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	// Idempotent check inside the serialized transaction: if this trigger already
	// committed a decision for this swarm, return it untouched.
	existing, found, err := lookupDecisionByTriggerTx(ctx, tx, snap.SwarmID, triggerSource, triggerEventID)
	if err != nil {
		return CommittedDecision{}, false, err
	}
	if found {
		if err := validateDuplicateCommitTx(ctx, tx, existing, orderedActions, assignment, s.osLeaseSupported); err != nil {
			return CommittedDecision{}, false, err
		}
		if err := tx.Commit(); err != nil {
			return CommittedDecision{}, false, wrapStorageErr("commit lookup tx", err)
		}
		tx = nil
		return existing, false, nil
	}

	// Verify or insert execution assignment in the same transaction.
	var effectiveAssign *ExecutionAssignment
	if assignment != nil {
		reqAssign := *assignment
		if reqAssign.CreatedAtUTC.IsZero() {
			reqAssign.CreatedAtUTC = nowUTC.UTC()
		}
		resolved, _, aErr := ensureExecutionAssignmentTx(ctx, tx, reqAssign)
		if aErr != nil {
			return CommittedDecision{}, false, aErr
		}
		effectiveAssign = &resolved
	} else {
		existingAssign, hasAssign, aErr := lookupExecutionAssignmentTx(ctx, tx, snap.SwarmID, triggerSource, triggerEventID)
		if aErr != nil {
			return CommittedDecision{}, false, aErr
		}
		if hasAssign {
			if existingAssign.OwnerPath == OwnerPathCandidate {
				return CommittedDecision{}, false, fmt.Errorf("%w: candidate-assigned trigger cannot commit without candidate assignment", ErrOwnershipConflict)
			}
			effectiveAssign = &existingAssign
		}
	}

	var expectedRebaseParentStatus DecisionStatus
	if rebasedFromID != "" {
		var pErr error
		expectedRebaseParentStatus, pErr = validateRebaseParentTx(ctx, tx, snap.SwarmID, triggerSource, triggerEventID, rebasedFromID, effectiveAssign)
		if pErr != nil {
			return CommittedDecision{}, false, pErr
		}
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO decisions (
	decision_id, swarm_id, trigger_source, trigger_event_id,
	snapshot_id, snapshot_digest, policy_version, status, rebase_count,
	snapshot_json, batch_json, created_at_ns, updated_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`,
		batchCopy.DecisionID,
		snap.SwarmID,
		string(triggerSource),
		triggerEventID,
		snap.SnapshotID,
		batchCopy.SnapshotDigest,
		batchCopy.PolicyVersion,
		string(initialStatus),
		rebaseCount,
		string(snapJSON),
		string(batchJSON),
		ts,
		ts,
	); err != nil {
		return CommittedDecision{}, false, wrapStorageErr("insert decision", err)
	}

	for i, a := range orderedActions {
		if _, err := tx.ExecContext(ctx, `
INSERT INTO action_outbox (
	decision_id, action_id, swarm_id, seq_order, action_json,
	status, attempts, created_at_ns, updated_at_ns
) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)
`,
			batchCopy.DecisionID,
			a.ActionID,
			snap.SwarmID,
			i,
			actionJSONs[i],
			string(initialOutboxStatus),
			ts,
			ts,
		); err != nil {
			return CommittedDecision{}, false, wrapStorageErr("insert outbox action "+a.ActionID, err)
		}

		if effectiveAssign != nil {
			bindingDigest, dErr := ComputeActionBindingDigest(snap.SwarmID, batchCopy.DecisionID, a)
			if dErr != nil {
				return CommittedDecision{}, false, dErr
			}
			mapping := ActionOperationMapping{
				DecisionID:     batchCopy.DecisionID,
				ActionID:       a.ActionID,
				SwarmID:        snap.SwarmID,
				MaterOpID:      DeriveMaterOperationID(snap.SwarmID, batchCopy.DecisionID, a.ActionID),
				Slot:           DeriveActionSlot(a),
				BindingDigest:  bindingDigest,
				TaskGeneration: DeriveActionTaskGeneration(snap, a),
				ConflictKey:    DeriveActionConflictKey(snap.SwarmID, a),
				State:          MappingAdmitted,
				OwnerPath:      effectiveAssign.OwnerPath,
				OwnerEpoch:     effectiveAssign.OwnerEpoch,
				CreatedAtUTC:   nowUTC.UTC(),
				UpdatedAtUTC:   nowUTC.UTC(),
			}
			if err := insertActionOperationMappingTx(ctx, tx, mapping); err != nil {
				return CommittedDecision{}, false, err
			}
		}
	}

	if rebasedFromID != "" {
		tag, err := tx.ExecContext(ctx, `
UPDATE decisions SET status = ?, updated_at_ns = ? WHERE decision_id = ? AND swarm_id = ? AND status = ?`,
			string(DecisionStaleRebased), ts, rebasedFromID, snap.SwarmID, string(expectedRebaseParentStatus))
		if err != nil {
			return CommittedDecision{}, false, wrapStorageErr("mark parent decision rebased", err)
		}
		if n, _ := tag.RowsAffected(); n != 1 {
			return CommittedDecision{}, false, fmt.Errorf("%w: rebase parent decision %s update affected %d rows", ErrAssignmentConflict, rebasedFromID, n)
		}
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO swarm_cursors (swarm_id, last_decision_id, updated_at_ns)
VALUES (?, ?, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	last_decision_id = excluded.last_decision_id,
	updated_at_ns = excluded.updated_at_ns
`, snap.SwarmID, batchCopy.DecisionID, ts); err != nil {
		return CommittedDecision{}, false, wrapStorageErr("upsert swarm cursor", err)
	}

	for _, b := range localReviewBindings {
		if err := insertLocalReviewBindingTx(ctx, tx, b); err != nil {
			return CommittedDecision{}, false, err
		}
		if b.State == localReviewBindingBlocked {
			if err := markLocalReviewDutyBlockedTx(ctx, tx, b.DecisionID, b.ActionID, b.BlockedReason, ts); err != nil {
				return CommittedDecision{}, false, err
			}
		}
	}

	// ---- DURABLE VISIBILITY POINT ----
	if err := tx.Commit(); err != nil {
		return CommittedDecision{}, false, wrapStorageErr("commit decision+outbox tx", err)
	}
	tx = nil

	rec := CommittedDecision{
		DecisionID:     batchCopy.DecisionID,
		SwarmID:        snap.SwarmID,
		TriggerSource:  triggerSource,
		TriggerEventID: triggerEventID,
		SnapshotID:     snap.SnapshotID,
		SnapshotDigest: batchCopy.SnapshotDigest,
		PolicyVersion:  batchCopy.PolicyVersion,
		Status:         initialStatus,
		RebaseCount:    rebaseCount,
		Snapshot:       snap,
		Batch:          batchCopy,
		CreatedAtUTC:   time.Unix(0, ts).UTC(),
		UpdatedAtUTC:   time.Unix(0, ts).UTC(),
	}
	return rec, true, nil
}

// LookupDecisionByTrigger returns an existing committed decision for
// (swarmID, triggerSource, triggerEventID) if present.
func (s *OutboxStore) LookupDecisionByTrigger(ctx context.Context, swarmID string, source contract.EventSource, triggerEventID string) (CommittedDecision, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return CommittedDecision{}, false, ErrServiceClosed
	}
	return lookupDecisionByTriggerQuery(ctx, s.db, swarmID, source, triggerEventID)
}

// LoadDecision returns a committed decision by decisionID.
func (s *OutboxStore) LoadDecision(ctx context.Context, decisionID string) (CommittedDecision, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return CommittedDecision{}, false, ErrServiceClosed
	}

	row := s.db.QueryRowContext(ctx, `
SELECT decision_id, swarm_id, trigger_source, trigger_event_id,
	snapshot_id, snapshot_digest, policy_version, status, rebase_count,
	snapshot_json, batch_json, created_at_ns, updated_at_ns
FROM decisions WHERE decision_id = ?`, decisionID)
	rec, err := scanCommittedDecision(row)
	if errors.Is(err, sql.ErrNoRows) {
		return CommittedDecision{}, false, nil
	}
	if err != nil {
		return CommittedDecision{}, false, wrapStorageErr("load decision "+decisionID, err)
	}
	return rec, true, nil
}

// LoadAllDecisions returns all persisted decisions in commit order.
func (s *OutboxStore) LoadAllDecisions(ctx context.Context) ([]CommittedDecision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrServiceClosed
	}

	rows, err := s.db.QueryContext(ctx, `
SELECT decision_id, swarm_id, trigger_source, trigger_event_id,
	snapshot_id, snapshot_digest, policy_version, status, rebase_count,
	snapshot_json, batch_json, created_at_ns, updated_at_ns
FROM decisions ORDER BY seq_order ASC`)
	if err != nil {
		return nil, wrapStorageErr("query decisions", err)
	}
	defer rows.Close()

	var out []CommittedDecision
	for rows.Next() {
		rec, err := scanCommittedDecision(rows)
		if err != nil {
			return nil, fmt.Errorf("%w: scan decision: %v", ErrStorageFailure, err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: iterate decisions: %v", ErrStorageFailure, err)
	}
	return out, nil
}

// LoadIncompleteDecisions returns decisions for swarmID (or all swarms when
// swarmID == "") that still have pending or dispatched outbox actions.
func (s *OutboxStore) LoadIncompleteDecisions(ctx context.Context, swarmID string) ([]CommittedDecision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrServiceClosed
	}

	var (
		rows *sql.Rows
		err  error
	)
	if swarmID == "" {
		rows, err = s.db.QueryContext(ctx, `
SELECT DISTINCT d.seq_order, d.decision_id, d.swarm_id, d.trigger_source, d.trigger_event_id,
	d.snapshot_id, d.snapshot_digest, d.policy_version, d.status, d.rebase_count,
	d.snapshot_json, d.batch_json, d.created_at_ns, d.updated_at_ns
FROM decisions d
LEFT JOIN action_outbox a ON a.decision_id = d.decision_id
WHERE a.status IN ('pending', 'dispatched') OR d.status = 'stale_pending_rebase'
ORDER BY d.seq_order ASC`)
	} else {
		rows, err = s.db.QueryContext(ctx, `
SELECT DISTINCT d.seq_order, d.decision_id, d.swarm_id, d.trigger_source, d.trigger_event_id,
	d.snapshot_id, d.snapshot_digest, d.policy_version, d.status, d.rebase_count,
	d.snapshot_json, d.batch_json, d.created_at_ns, d.updated_at_ns
FROM decisions d
LEFT JOIN action_outbox a ON a.decision_id = d.decision_id
WHERE d.swarm_id = ? AND (a.status IN ('pending', 'dispatched') OR d.status = 'stale_pending_rebase')
ORDER BY d.seq_order ASC`, swarmID)
	}
	if err != nil {
		return nil, wrapStorageErr("query incomplete decisions", err)
	}
	defer rows.Close()

	var out []CommittedDecision
	for rows.Next() {
		var seqOrder int64
		var (
			rec       CommittedDecision
			src       string
			status    string
			snapJSON  string
			batchJSON string
			createdNs int64
			updatedNs int64
		)
		if err := rows.Scan(
			&seqOrder, &rec.DecisionID, &rec.SwarmID, &src, &rec.TriggerEventID,
			&rec.SnapshotID, &rec.SnapshotDigest, &rec.PolicyVersion, &status, &rec.RebaseCount,
			&snapJSON, &batchJSON, &createdNs, &updatedNs,
		); err != nil {
			return nil, fmt.Errorf("%w: scan incomplete decision: %v", ErrStorageFailure, err)
		}
		rec.TriggerSource = contract.EventSource(src)
		rec.Status = DecisionStatus(status)
		rec.CreatedAtUTC = time.Unix(0, createdNs).UTC()
		rec.UpdatedAtUTC = time.Unix(0, updatedNs).UTC()
		if err := json.Unmarshal([]byte(snapJSON), &rec.Snapshot); err != nil {
			return nil, fmt.Errorf("%w: unmarshal snapshot: %v", ErrStorageFailure, err)
		}
		if err := json.Unmarshal([]byte(batchJSON), &rec.Batch); err != nil {
			return nil, fmt.Errorf("%w: unmarshal batch: %v", ErrStorageFailure, err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: iterate incomplete decisions: %v", ErrStorageFailure, err)
	}
	return out, nil
}

// LoadOutboxActions returns all outbox actions for decisionID in execution order.
func (s *OutboxStore) LoadOutboxActions(ctx context.Context, decisionID string) ([]OutboxActionRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrServiceClosed
	}

	rows, err := s.db.QueryContext(ctx, `
SELECT decision_id, action_id, swarm_id, seq_order, action_json,
	status, attempts, reason, receipt_ref, pending_launch_count,
	resulting_plan_head, resulting_demand_rev, resulting_workforce_rev,
	result_json, created_at_ns, updated_at_ns
FROM action_outbox
WHERE decision_id = ?
ORDER BY seq_order ASC`, decisionID)
	if err != nil {
		return nil, wrapStorageErr("query outbox actions", err)
	}
	defer rows.Close()

	var out []OutboxActionRecord
	for rows.Next() {
		rec, err := scanOutboxAction(rows)
		if err != nil {
			return nil, fmt.Errorf("%w: scan outbox action: %v", ErrStorageFailure, err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: iterate outbox actions: %v", ErrStorageFailure, err)
	}
	return out, nil
}

// LoadAllOutboxActions returns all persisted outbox actions grouped by
// decision_id in execution order using a single scan (avoiding N+1 queries
// during service startup rehydration).
func (s *OutboxStore) LoadAllOutboxActions(ctx context.Context) (map[string][]OutboxActionRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrServiceClosed
	}

	rows, err := s.db.QueryContext(ctx, `
SELECT decision_id, action_id, swarm_id, seq_order, action_json,
	status, attempts, reason, receipt_ref, pending_launch_count,
	resulting_plan_head, resulting_demand_rev, resulting_workforce_rev,
	result_json, created_at_ns, updated_at_ns
FROM action_outbox
ORDER BY decision_id ASC, seq_order ASC`)
	if err != nil {
		return nil, wrapStorageErr("query all outbox actions", err)
	}
	defer rows.Close()

	out := make(map[string][]OutboxActionRecord)
	for rows.Next() {
		rec, err := scanOutboxAction(rows)
		if err != nil {
			return nil, fmt.Errorf("%w: scan outbox action: %v", ErrStorageFailure, err)
		}
		out[rec.DecisionID] = append(out[rec.DecisionID], rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: iterate all outbox actions: %v", ErrStorageFailure, err)
	}
	return out, nil
}

// MarkActionDispatched durably transitions a pending outbox row to "dispatched"
// and increments its attempt count BEFORE invoking Actuator.ExecuteAction.
func (s *OutboxStore) MarkActionDispatched(ctx context.Context, decisionID, actionID string, nowUTC time.Time) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ts := nowUTC.UTC().UnixNano()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrServiceClosed
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, wrapStorageErr("begin mark dispatched tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	var curStatus string
	var attempts int
	if err := tx.QueryRowContext(ctx, `
SELECT status, attempts FROM action_outbox WHERE decision_id = ? AND action_id = ?`,
		decisionID, actionID).Scan(&curStatus, &attempts); err != nil {
		return 0, wrapStorageErr("read outbox action "+decisionID+"/"+actionID, err)
	}
	if OutboxActionStatus(curStatus).IsTerminal() {
		return attempts, fmt.Errorf("%w: action %s/%s already terminal (%s)", contract.ErrIllegalTransition, decisionID, actionID, curStatus)
	}
	nextAttempts := attempts + 1
	if _, err := tx.ExecContext(ctx, `
UPDATE action_outbox
SET status = ?, attempts = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?`,
		string(OutboxDispatched), nextAttempts, ts, decisionID, actionID); err != nil {
		return 0, wrapStorageErr("mark action dispatched", err)
	}
	if err := tx.Commit(); err != nil {
		return 0, wrapStorageErr("commit mark dispatched", err)
	}
	tx = nil
	return nextAttempts, nil
}

// RecordActionOutcome durably records a terminal or pending ActionResult for
// one outbox entry. Settled terminal outcomes (Applied, Rejected, Stale) only
// allow exact idempotent replay; OutboxUnknown may also resolve strictly
// forward to Applied, Rejected, or Stale. Actions bound to an opt-in N04 local
// review cannot bypass Service-level receiver verification through this
// lower-layer helper.
func (s *OutboxStore) RecordActionOutcome(ctx context.Context, res contract.ActionResult, nowUTC time.Time) error {
	return s.recordActionOutcome(ctx, res, nowUTC, false)
}

func (s *OutboxStore) recordActionOutcome(ctx context.Context, res contract.ActionResult, nowUTC time.Time, allowLocalReview bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := res.Validate(); err != nil {
		return err
	}
	outStatus := mapApplyStatusToOutbox(res.Status)
	resJSON, err := json.Marshal(res)
	if err != nil {
		return fmt.Errorf("%w: marshal action result: %v", ErrStorageFailure, err)
	}
	ts := nowUTC.UTC().UnixNano()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrServiceClosed
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return wrapStorageErr("begin update outbox outcome tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	if !allowLocalReview {
		hasBind, bErr := hasLocalReviewBindingTx(ctx, tx, res.DecisionID, res.ActionID)
		if bErr != nil {
			return bErr
		}
		if hasBind {
			return fmt.Errorf("%w: direct RecordActionOutcome cannot bypass verified local review settlement for %s/%s", ErrReceiptConflict, res.DecisionID, res.ActionID)
		}
	}

	var (
		curStatus    string
		curReason    string
		curReceipt   string
		curPending   int
		curPlanHead  string
		curDemandRev int64
		curWfRev     int64
	)
	if err := tx.QueryRowContext(ctx, `
SELECT status, reason, receipt_ref, pending_launch_count,
	resulting_plan_head, resulting_demand_rev, resulting_workforce_rev
FROM action_outbox
WHERE decision_id = ? AND action_id = ?`,
		res.DecisionID, res.ActionID).Scan(
		&curStatus, &curReason, &curReceipt, &curPending,
		&curPlanHead, &curDemandRev, &curWfRev,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: outbox action %s/%s not found", ErrStorageFailure, res.DecisionID, res.ActionID)
		}
		return wrapStorageErr("read outbox action status", err)
	}
	if OutboxActionStatus(curStatus).IsTerminal() {
		// Preserve existing idempotent replay when the terminal outcome matches
		// exactly without mutating the DB; allow strictly forward resolution
		// from OutboxUnknown to a settled terminal outcome (Applied, Rejected,
		// or Stale), and fail closed on any other conflicting write.
		if curStatus == string(outStatus) &&
			curReason == string(res.Reason) &&
			curReceipt == res.ReceiptRef &&
			curPending == res.PendingLaunchCount &&
			curPlanHead == res.ResultingPlanHead &&
			curDemandRev == int64(res.ResultingDemandRev) &&
			curWfRev == int64(res.ResultingWorkforceRev) {
			return nil
		}
		isUnknownForwardResolution := curStatus == string(OutboxUnknown) &&
			(outStatus == OutboxApplied || outStatus == OutboxRejected || outStatus == OutboxStale)
		if !isUnknownForwardResolution {
			return fmt.Errorf("%w: action %s/%s already terminal (%s)", ErrStaleOutcomeWrite, res.DecisionID, res.ActionID, curStatus)
		}
	}
	mapState := mapApplyStatusToMappingState(res.Status)
	if res.Status == contract.ApplyPending && (curStatus == string(OutboxCandidatePending) || curStatus == string(OutboxCandidateSending)) {
		outStatus = OutboxCandidateSending
	}
	if ovOut, ovMap, sErr := syncLocalReviewOutcomeTx(ctx, tx, res, curStatus, ts); sErr != nil {
		return sErr
	} else {
		if ovOut != nil {
			outStatus = *ovOut
		}
		if ovMap != nil {
			mapState = *ovMap
		}
	}

	tag, err := tx.ExecContext(ctx, `
UPDATE action_outbox
SET status = ?, reason = ?, receipt_ref = ?, pending_launch_count = ?,
	resulting_plan_head = ?, resulting_demand_rev = ?, resulting_workforce_rev = ?,
	result_json = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?`,
		string(outStatus),
		string(res.Reason),
		res.ReceiptRef,
		res.PendingLaunchCount,
		res.ResultingPlanHead,
		int64(res.ResultingDemandRev),
		int64(res.ResultingWorkforceRev),
		string(resJSON),
		ts,
		res.DecisionID,
		res.ActionID,
	)
	if err != nil {
		return wrapStorageErr("update outbox outcome", err)
	}
	rows, _ := tag.RowsAffected()
	if rows == 0 {
		return fmt.Errorf("%w: outbox action %s/%s not found", ErrStorageFailure, res.DecisionID, res.ActionID)
	}

	// Synchronize linked accounting state in action_operation_mappings when present.
	if _, err := tx.ExecContext(ctx, `
UPDATE action_operation_mappings
SET state = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?`,
		string(mapState), ts, res.DecisionID, res.ActionID); err != nil {
		return wrapStorageErr("update action operation mapping state", err)
	}

	if err := tx.Commit(); err != nil {
		return wrapStorageErr("commit outbox outcome tx", err)
	}
	tx = nil
	return nil
}

// UpdateDecisionStatus updates the aggregate status of one decision row.
// Decisions containing bound opt-in N04 local reviews cannot be mutated
// directly outside Service settlement paths.
func (s *OutboxStore) UpdateDecisionStatus(ctx context.Context, decisionID string, status DecisionStatus, nowUTC time.Time) error {
	return s.updateDecisionStatus(ctx, decisionID, status, nowUTC, false)
}

func (s *OutboxStore) updateDecisionStatus(ctx context.Context, decisionID string, status DecisionStatus, nowUTC time.Time, allowLocalReview bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrServiceClosed
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return wrapStorageErr("begin update decision status tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()
	hasBind, bErr := hasDecisionLocalReviewBindingTx(ctx, tx, decisionID)
	if bErr != nil {
		return bErr
	}
	if hasBind {
		if !allowLocalReview {
			return fmt.Errorf("%w: direct UpdateDecisionStatus cannot mutate bound local review decision %s", ErrReceiptConflict, decisionID)
		}
		var curStatus string
		if qErr := tx.QueryRowContext(ctx, `SELECT status FROM decisions WHERE decision_id = ?`, decisionID).Scan(&curStatus); qErr != nil && !errors.Is(qErr, sql.ErrNoRows) {
			return wrapStorageErr("read decision status for update", qErr)
		}
		if curStatus == string(DecisionSettled) || curStatus == string(DecisionPartialFailure) || curStatus == string(DecisionStaleExhausted) {
			if curStatus == string(status) {
				return nil
			}
			return fmt.Errorf("%w: bound local review decision %s already terminal (%s)", ErrStaleOutcomeWrite, decisionID, curStatus)
		}
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE decisions SET status = ?, updated_at_ns = ? WHERE decision_id = ?`,
		string(status), nowUTC.UTC().UnixNano(), decisionID); err != nil {
		return wrapStorageErr("update decision status", err)
	}
	if err := tx.Commit(); err != nil {
		return wrapStorageErr("commit update decision status tx", err)
	}
	tx = nil
	return nil
}

// LoadPoolCursor returns the persisted PoolOwner.Watch sequence cursor and
// synthetic monotonic turn sequence counter for poolID.
func (s *OutboxStore) LoadPoolCursor(ctx context.Context, poolID string) (lastSeq uint64, nextTurnSeq uint64, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, 0, ErrServiceClosed
	}
	var seq, turnSeq int64
	qErr := s.db.QueryRowContext(ctx, `SELECT last_seq, next_turn_seq FROM pool_watch_cursors WHERE pool_id = ?`, poolID).Scan(&seq, &turnSeq)
	if errors.Is(qErr, sql.ErrNoRows) {
		return 0, 0, nil
	}
	if qErr != nil {
		return 0, 0, wrapStorageErr("load pool cursor", qErr)
	}
	return uint64(seq), uint64(turnSeq), nil
}

// SavePoolCursor persists the PoolOwner.Watch sequence cursor and monotonic
// turn sequence counter for poolID.
func (s *OutboxStore) SavePoolCursor(ctx context.Context, poolID string, lastSeq, nextTurnSeq uint64, nowUTC time.Time) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrServiceClosed
	}
	_, err := s.db.ExecContext(ctx, `
INSERT INTO pool_watch_cursors (pool_id, last_seq, next_turn_seq, updated_at_ns)
VALUES (?, ?, ?, ?)
ON CONFLICT(pool_id) DO UPDATE SET
	last_seq = excluded.last_seq,
	next_turn_seq = excluded.next_turn_seq,
	updated_at_ns = excluded.updated_at_ns`,
		poolID, int64(lastSeq), int64(nextTurnSeq), nowUTC.UTC().UnixNano())
	if err != nil {
		return wrapStorageErr("save pool cursor", err)
	}
	return nil
}

func mapApplyStatusToOutbox(st contract.ActionApplyStatus) OutboxActionStatus {
	switch st {
	case contract.ApplyApplied:
		return OutboxApplied
	case contract.ApplyRejected:
		return OutboxRejected
	case contract.ApplyStale:
		return OutboxStale
	case contract.ApplyUnknown:
		return OutboxUnknown
	case contract.ApplyPending:
		// Accepted async launch stays "dispatched" so recovery reconciles via
		// LookupActionResult rather than blindly re-executing a spawn.
		return OutboxDispatched
	default:
		return OutboxPending
	}
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanCommittedDecision(row rowScanner) (CommittedDecision, error) {
	var (
		rec       CommittedDecision
		src       string
		status    string
		snapJSON  string
		batchJSON string
		createdNs int64
		updatedNs int64
	)
	if err := row.Scan(
		&rec.DecisionID, &rec.SwarmID, &src, &rec.TriggerEventID,
		&rec.SnapshotID, &rec.SnapshotDigest, &rec.PolicyVersion, &status, &rec.RebaseCount,
		&snapJSON, &batchJSON, &createdNs, &updatedNs,
	); err != nil {
		return CommittedDecision{}, err
	}
	rec.TriggerSource = contract.EventSource(src)
	rec.Status = DecisionStatus(status)
	rec.CreatedAtUTC = time.Unix(0, createdNs).UTC()
	rec.UpdatedAtUTC = time.Unix(0, updatedNs).UTC()
	if err := json.Unmarshal([]byte(snapJSON), &rec.Snapshot); err != nil {
		return CommittedDecision{}, fmt.Errorf("unmarshal snapshot: %w", err)
	}
	if err := json.Unmarshal([]byte(batchJSON), &rec.Batch); err != nil {
		return CommittedDecision{}, fmt.Errorf("unmarshal batch: %w", err)
	}
	return rec, nil
}

func scanOutboxAction(row rowScanner) (OutboxActionRecord, error) {
	var (
		rec        OutboxActionRecord
		actionJSON string
		status     string
		reason     string
		demRev     int64
		wfRev      int64
		resultJSON string
		createdNs  int64
		updatedNs  int64
	)
	if err := row.Scan(
		&rec.DecisionID, &rec.ActionID, &rec.SwarmID, &rec.SeqOrder, &actionJSON,
		&status, &rec.Attempts, &reason, &rec.ReceiptRef, &rec.PendingLaunchCount,
		&rec.ResultingPlanHead, &demRev, &wfRev,
		&resultJSON, &createdNs, &updatedNs,
	); err != nil {
		return OutboxActionRecord{}, err
	}
	rec.Status = OutboxActionStatus(status)
	rec.Reason = contract.ReasonCode(reason)
	rec.ResultingDemandRev = uint64(demRev)
	rec.ResultingWorkforceRev = uint64(wfRev)
	rec.CreatedAtUTC = time.Unix(0, createdNs).UTC()
	rec.UpdatedAtUTC = time.Unix(0, updatedNs).UTC()
	if err := json.Unmarshal([]byte(actionJSON), &rec.Action); err != nil {
		return OutboxActionRecord{}, fmt.Errorf("unmarshal action: %w", err)
	}
	if strings.TrimSpace(resultJSON) != "" {
		var res contract.ActionResult
		if err := json.Unmarshal([]byte(resultJSON), &res); err != nil {
			return OutboxActionRecord{}, fmt.Errorf("unmarshal action result: %w", err)
		}
		rec.Result = &res
	}
	return rec, nil
}

func lookupDecisionByTriggerTx(ctx context.Context, tx *sql.Tx, swarmID string, source contract.EventSource, triggerEventID string) (CommittedDecision, bool, error) {
	row := tx.QueryRowContext(ctx, `
SELECT decision_id, swarm_id, trigger_source, trigger_event_id,
	snapshot_id, snapshot_digest, policy_version, status, rebase_count,
	snapshot_json, batch_json, created_at_ns, updated_at_ns
FROM decisions WHERE swarm_id = ? AND trigger_source = ? AND trigger_event_id = ?`,
		swarmID, string(source), triggerEventID)
	rec, err := scanCommittedDecision(row)
	if errors.Is(err, sql.ErrNoRows) {
		return CommittedDecision{}, false, nil
	}
	if err != nil {
		return CommittedDecision{}, false, wrapStorageErr("lookup decision by trigger", err)
	}
	return rec, true, nil
}

func lookupDecisionByTriggerQuery(ctx context.Context, db *sql.DB, swarmID string, source contract.EventSource, triggerEventID string) (CommittedDecision, bool, error) {
	row := db.QueryRowContext(ctx, `
SELECT decision_id, swarm_id, trigger_source, trigger_event_id,
	snapshot_id, snapshot_digest, policy_version, status, rebase_count,
	snapshot_json, batch_json, created_at_ns, updated_at_ns
FROM decisions WHERE swarm_id = ? AND trigger_source = ? AND trigger_event_id = ?`,
		swarmID, string(source), triggerEventID)
	rec, err := scanCommittedDecision(row)
	if errors.Is(err, sql.ErrNoRows) {
		return CommittedDecision{}, false, nil
	}
	if err != nil {
		return CommittedDecision{}, false, wrapStorageErr("lookup decision by trigger", err)
	}
	return rec, true, nil
}
