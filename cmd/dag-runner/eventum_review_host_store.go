package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/eventum/contract"
	_ "modernc.org/sqlite"
)

// eventumReviewIngressState tracks replayable Nectere ReviewPort discovery,
// exact in-flight fact persistence (for ambiguous-delivery resubmission),
// and wake issuance flags per swarm.
type eventumReviewIngressState struct {
	SwarmID           string
	ScopeKey          string
	DiscoveredSeq     uint64
	SubmittedSeq      uint64
	WakeNeeded        bool
	PendingEventID    string
	PendingSourceSeq  uint64
	PendingFactJSON   string
	PendingFactDigest string
	UpdatedAt         string
}

// eventumReviewConsumerState tracks bounded wake pagination, consumer commit
// receipts saved before AcknowledgeScoped, and scheduler ownership/handoff fencing.
type eventumReviewConsumerState struct {
	SwarmID                string
	ScopeKey               string
	PageScanCursor         uint64
	PageCursorGeneration   uint64
	PageCursorThroughSeq   uint64
	PageConsumerSourceSeq  uint64
	PendingAckThroughSeq   uint64
	PendingAckGeneration   uint64
	PendingAckReceiptRef   string
	PendingAckWriterID     string
	PendingAckSourceSeq    uint64
	PendingAckReportJSON   string
	LastAckedThroughSeq    uint64
	LastAckedGeneration    uint64
	LastAckedReceiptRef    string
	LastAckedSourceSeq     uint64
	LastConsumerReportJSON string
	UpdatedAt              string
}

type eventumReviewSchedulerState struct {
	SwarmID             string
	ActiveScheduler     string // "legacy" or "eventum"
	SchedulerEpoch      uint64
	OwnerID             string
	FencedOwnerID       string
	FencedEpoch         uint64
	AdmissionFrozen     bool
	HandoffCursor       string
	HandoffSeq          uint64
	WakeGenerationFloor uint64
	UpdatedAt           string
}

// eventumReviewHostStore persists host-owned ingress, page-checkpoint,
// pending-ack receipt, and single-scheduler fencing state in SQLite WAL
// completely separate from Eventum's WakePort SQLite DB and reviewwatch.SQLiteStore.
type eventumReviewHostStore struct {
	db    *sql.DB
	clock contract.Clock
	mu    sync.Mutex
}

func validateEventumReviewDBPathSyntax(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("empty database path")
	}
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "file:") || strings.Contains(lower, ":memory:") || strings.ContainsAny(trimmed, "?\x00\r\n") {
		return "", fmt.Errorf("unsupported SQLite URI, query parameter, or in-memory database path %q", raw)
	}
	if strings.HasSuffix(trimmed, string(os.PathSeparator)) {
		return "", fmt.Errorf("refusing directory database path %q", raw)
	}
	return filepath.Clean(trimmed), nil
}

func rejectSymlinksInPath(path string) error {
	clean, err := validateEventumReviewDBPathSyntax(path)
	if err != nil {
		return err
	}
	for _, candidate := range []string{clean, clean + "-wal", clean + "-shm"} {
		if info, lerr := os.Lstat(candidate); lerr == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("refusing symlink database path %q", candidate)
			}
			if info.IsDir() {
				return fmt.Errorf("refusing directory database path %q", candidate)
			}
		} else if !errors.Is(lerr, os.ErrNotExist) {
			return lerr
		}
	}
	dir := filepath.Dir(clean)
	if info, lerr := os.Lstat(dir); lerr == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink database directory %q", dir)
		}
	} else if !errors.Is(lerr, os.ErrNotExist) {
		return lerr
	}
	return nil
}

func openEventumReviewHostStore(path string, clk contract.Clock) (*eventumReviewHostStore, error) {
	if err := rejectSymlinksInPath(path); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir host db dir: %w", err)
	}
	if err := rejectSymlinksInPath(path); err != nil {
		return nil, err
	}
	if clk == nil {
		clk = contract.SystemClock{}
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open host db %q: %w", path, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	pragmas := []string{
		`PRAGMA journal_mode=WAL;`,
		`PRAGMA synchronous=FULL;`,
		`PRAGMA busy_timeout=5000;`,
		`PRAGMA foreign_keys=ON;`,
	}
	for _, stmt := range pragmas {
		if _, err := db.Exec(stmt); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("host db pragma %q: %w", stmt, err)
		}
	}
	schema := `
CREATE TABLE IF NOT EXISTS review_ingress_scopes (
	swarm_id            TEXT PRIMARY KEY,
	scope_key           TEXT NOT NULL DEFAULT '',
	discovered_seq      INTEGER NOT NULL DEFAULT 0,
	submitted_seq       INTEGER NOT NULL DEFAULT 0,
	wake_needed         INTEGER NOT NULL DEFAULT 0,
	pending_event_id    TEXT NOT NULL DEFAULT '',
	pending_source_seq  INTEGER NOT NULL DEFAULT 0,
	pending_fact_json   TEXT NOT NULL DEFAULT '',
	pending_fact_digest TEXT NOT NULL DEFAULT '',
	updated_at          TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS review_ingress_facts (
	swarm_id        TEXT NOT NULL,
	event_id        TEXT NOT NULL,
	source_seq      INTEGER NOT NULL,
	payload_digest  TEXT NOT NULL,
	fact_digest     TEXT NOT NULL,
	fact_json       TEXT NOT NULL,
	submitted       INTEGER NOT NULL DEFAULT 0,
	resubmitted     INTEGER NOT NULL DEFAULT 0,
	created_at      TEXT NOT NULL,
	updated_at      TEXT NOT NULL,
	PRIMARY KEY (swarm_id, event_id)
);
CREATE TABLE IF NOT EXISTS review_consumer_progress (
	swarm_id                  TEXT PRIMARY KEY,
	scope_key                 TEXT NOT NULL DEFAULT '',
	page_scan_cursor          INTEGER NOT NULL DEFAULT 0,
	page_cursor_generation    INTEGER NOT NULL DEFAULT 0,
	page_cursor_through_seq   INTEGER NOT NULL DEFAULT 0,
	page_consumer_source_seq  INTEGER NOT NULL DEFAULT 0,
	pending_ack_through_seq   INTEGER NOT NULL DEFAULT 0,
	pending_ack_generation    INTEGER NOT NULL DEFAULT 0,
	pending_ack_receipt_ref   TEXT NOT NULL DEFAULT '',
	pending_ack_writer_id     TEXT NOT NULL DEFAULT '',
	pending_ack_source_seq    INTEGER NOT NULL DEFAULT 0,
	pending_ack_report_json   TEXT NOT NULL DEFAULT '',
	last_acked_through_seq    INTEGER NOT NULL DEFAULT 0,
	last_acked_generation     INTEGER NOT NULL DEFAULT 0,
	last_acked_receipt_ref    TEXT NOT NULL DEFAULT '',
	last_acked_source_seq     INTEGER NOT NULL DEFAULT 0,
	last_consumer_report_json TEXT NOT NULL DEFAULT '',
	updated_at                TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS review_scheduler_registry (
	swarm_id              TEXT PRIMARY KEY,
	active_scheduler      TEXT NOT NULL,
	scheduler_epoch       INTEGER NOT NULL DEFAULT 1,
	owner_id              TEXT NOT NULL,
	fenced_owner_id       TEXT NOT NULL DEFAULT '',
	fenced_epoch          INTEGER NOT NULL DEFAULT 0,
	admission_frozen      INTEGER NOT NULL DEFAULT 0,
	handoff_cursor        TEXT NOT NULL DEFAULT '',
	handoff_seq           INTEGER NOT NULL DEFAULT 0,
	wake_generation_floor INTEGER NOT NULL DEFAULT 0,
	updated_at            TEXT NOT NULL
);`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init host db schema: %w", err)
	}
	return &eventumReviewHostStore{db: db, clock: clk}, nil
}

func (s *eventumReviewHostStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.db.Close()
	s.db = nil
	return err
}

func (s *eventumReviewHostStore) nowRFC3339() string {
	return s.clock.Now().UTC().Format(time.RFC3339Nano)
}

func (s *eventumReviewHostStore) GetIngress(ctx context.Context, swarmID string) (eventumReviewIngressState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var st eventumReviewIngressState
	var wakeInt int
	err := s.db.QueryRowContext(ctx, `
SELECT swarm_id, scope_key, discovered_seq, submitted_seq, wake_needed,
       pending_event_id, pending_source_seq, pending_fact_json, pending_fact_digest, updated_at
FROM review_ingress_scopes WHERE swarm_id = ?`, swarmID).Scan(
		&st.SwarmID, &st.ScopeKey, &st.DiscoveredSeq, &st.SubmittedSeq, &wakeInt,
		&st.PendingEventID, &st.PendingSourceSeq, &st.PendingFactJSON, &st.PendingFactDigest, &st.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return eventumReviewIngressState{}, false, nil
	}
	if err != nil {
		return eventumReviewIngressState{}, false, err
	}
	st.WakeNeeded = wakeInt != 0
	return st, true, nil
}

func (s *eventumReviewHostStore) SeedIngressBaseline(ctx context.Context, swarmID, scopeKey string, floorSeq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowRFC3339()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO review_ingress_scopes(
	swarm_id, scope_key, discovered_seq, submitted_seq, wake_needed, updated_at
) VALUES(?, ?, ?, ?, 0, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = CASE WHEN review_ingress_scopes.scope_key = '' THEN excluded.scope_key ELSE review_ingress_scopes.scope_key END,
	discovered_seq = MAX(review_ingress_scopes.discovered_seq, excluded.discovered_seq),
	submitted_seq = MAX(review_ingress_scopes.submitted_seq, excluded.submitted_seq),
	updated_at = excluded.updated_at`,
		swarmID, scopeKey, int64(floorSeq), int64(floorSeq), now)
	return err
}

func (s *eventumReviewHostStore) RecordIngressIntent(
	ctx context.Context,
	swarmID, scopeKey, eventID string,
	sourceSeq uint64,
	payloadDigest, factDigest, factJSON string,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowRFC3339()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, `
INSERT INTO review_ingress_scopes(
	swarm_id, scope_key, discovered_seq, submitted_seq, wake_needed,
	pending_event_id, pending_source_seq, pending_fact_json, pending_fact_digest, updated_at
) VALUES(?, ?, ?, 0, 1, ?, ?, ?, ?, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = excluded.scope_key,
	discovered_seq = MAX(review_ingress_scopes.discovered_seq, excluded.discovered_seq),
	wake_needed = 1,
	pending_event_id = excluded.pending_event_id,
	pending_source_seq = excluded.pending_source_seq,
	pending_fact_json = excluded.pending_fact_json,
	pending_fact_digest = excluded.pending_fact_digest,
	updated_at = excluded.updated_at`,
		swarmID, scopeKey, int64(sourceSeq), eventID, int64(sourceSeq), factJSON, factDigest, now)
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(ctx, `
INSERT INTO review_ingress_facts(
	swarm_id, event_id, source_seq, payload_digest, fact_digest, fact_json, submitted, resubmitted, created_at, updated_at
) VALUES(?, ?, ?, ?, ?, ?, 0, 0, ?, ?)
ON CONFLICT(swarm_id, event_id) DO UPDATE SET
	updated_at = excluded.updated_at`,
		swarmID, eventID, int64(sourceSeq), payloadDigest, factDigest, factJSON, now, now)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *eventumReviewHostStore) MarkIngressSubmitted(ctx context.Context, swarmID, eventID string, sourceSeq uint64, resubmitted bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowRFC3339()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, `
UPDATE review_ingress_scopes SET
	discovered_seq = MAX(discovered_seq, ?),
	submitted_seq = MAX(submitted_seq, ?),
	wake_needed = 1,
	pending_event_id = '',
	pending_source_seq = 0,
	pending_fact_json = '',
	pending_fact_digest = '',
	updated_at = ?
WHERE swarm_id = ? AND (pending_event_id = ? OR pending_event_id = '')`,
		int64(sourceSeq), int64(sourceSeq), now, swarmID, eventID)
	if err != nil {
		return err
	}

	resubInc := 0
	if resubmitted {
		resubInc = 1
	}
	_, err = tx.ExecContext(ctx, `
UPDATE review_ingress_facts SET
	submitted = 1,
	resubmitted = resubmitted + ?,
	updated_at = ?
WHERE swarm_id = ? AND event_id = ?`,
		resubInc, now, swarmID, eventID)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *eventumReviewHostStore) ClearWakeNeeded(ctx context.Context, swarmID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
UPDATE review_ingress_scopes SET wake_needed = 0, updated_at = ? WHERE swarm_id = ?`,
		s.nowRFC3339(), swarmID)
	return err
}

func (s *eventumReviewHostStore) CountPendingResubmits(ctx context.Context, swarmID string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var total int
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(resubmitted), 0) FROM review_ingress_facts WHERE swarm_id = ?`, swarmID).Scan(&total)
	return total, err
}

func (s *eventumReviewHostStore) GetConsumerProgress(ctx context.Context, swarmID string) (eventumReviewConsumerState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var st eventumReviewConsumerState
	err := s.db.QueryRowContext(ctx, `
SELECT swarm_id, scope_key,
       page_scan_cursor, page_cursor_generation, page_cursor_through_seq, page_consumer_source_seq,
       pending_ack_through_seq, pending_ack_generation, pending_ack_receipt_ref, pending_ack_writer_id, pending_ack_source_seq, pending_ack_report_json,
       last_acked_through_seq, last_acked_generation, last_acked_receipt_ref, last_acked_source_seq, last_consumer_report_json, updated_at
FROM review_consumer_progress WHERE swarm_id = ?`, swarmID).Scan(
		&st.SwarmID, &st.ScopeKey,
		&st.PageScanCursor, &st.PageCursorGeneration, &st.PageCursorThroughSeq, &st.PageConsumerSourceSeq,
		&st.PendingAckThroughSeq, &st.PendingAckGeneration, &st.PendingAckReceiptRef, &st.PendingAckWriterID, &st.PendingAckSourceSeq, &st.PendingAckReportJSON,
		&st.LastAckedThroughSeq, &st.LastAckedGeneration, &st.LastAckedReceiptRef, &st.LastAckedSourceSeq, &st.LastConsumerReportJSON, &st.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return eventumReviewConsumerState{}, false, nil
	}
	if err != nil {
		return eventumReviewConsumerState{}, false, err
	}
	return st, true, nil
}

func (s *eventumReviewHostStore) SavePageCheckpoint(
	ctx context.Context,
	swarmID, scopeKey string,
	generation, throughSeq, scanCursor, sourceSeq uint64,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowRFC3339()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO review_consumer_progress(
	swarm_id, scope_key, page_scan_cursor, page_cursor_generation, page_cursor_through_seq, page_consumer_source_seq, updated_at
) VALUES(?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = excluded.scope_key,
	page_scan_cursor = excluded.page_scan_cursor,
	page_cursor_generation = excluded.page_cursor_generation,
	page_cursor_through_seq = excluded.page_cursor_through_seq,
	page_consumer_source_seq = MAX(review_consumer_progress.page_consumer_source_seq, excluded.page_consumer_source_seq),
	updated_at = excluded.updated_at`,
		swarmID, scopeKey, int64(scanCursor), int64(generation), int64(throughSeq), int64(sourceSeq), now)
	return err
}

func (s *eventumReviewHostStore) SavePendingScopedAck(
	ctx context.Context,
	swarmID, scopeKey string,
	generation, throughSeq, sourceSeq uint64,
	receiptRef, writerID, reportJSON string,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowRFC3339()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO review_consumer_progress(
	swarm_id, scope_key,
	page_scan_cursor, page_cursor_generation, page_cursor_through_seq, page_consumer_source_seq,
	pending_ack_through_seq, pending_ack_generation, pending_ack_receipt_ref, pending_ack_writer_id, pending_ack_source_seq, pending_ack_report_json,
	updated_at
) VALUES(?, ?, 0, 0, 0, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = excluded.scope_key,
	page_scan_cursor = 0,
	page_cursor_generation = 0,
	page_cursor_through_seq = 0,
	page_consumer_source_seq = MAX(review_consumer_progress.page_consumer_source_seq, excluded.page_consumer_source_seq),
	pending_ack_through_seq = excluded.pending_ack_through_seq,
	pending_ack_generation = excluded.pending_ack_generation,
	pending_ack_receipt_ref = excluded.pending_ack_receipt_ref,
	pending_ack_writer_id = excluded.pending_ack_writer_id,
	pending_ack_source_seq = excluded.pending_ack_source_seq,
	pending_ack_report_json = excluded.pending_ack_report_json,
	updated_at = excluded.updated_at`,
		swarmID, scopeKey, int64(sourceSeq),
		int64(throughSeq), int64(generation), receiptRef, writerID, int64(sourceSeq), reportJSON, now)
	return err
}

func (s *eventumReviewHostStore) ClearPendingScopedAck(
	ctx context.Context,
	swarmID string,
	generation, throughSeq, sourceSeq uint64,
	receiptRef, reportJSON string,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowRFC3339()
	_, err := s.db.ExecContext(ctx, `
UPDATE review_consumer_progress SET
	pending_ack_through_seq = 0,
	pending_ack_generation = 0,
	pending_ack_receipt_ref = '',
	pending_ack_writer_id = '',
	pending_ack_source_seq = 0,
	pending_ack_report_json = '',
	last_acked_through_seq = MAX(last_acked_through_seq, ?),
	last_acked_generation = MAX(last_acked_generation, ?),
	last_acked_receipt_ref = ?,
	last_acked_source_seq = MAX(last_acked_source_seq, ?),
	last_consumer_report_json = CASE WHEN ? <> '' THEN ? ELSE last_consumer_report_json END,
	updated_at = ?
WHERE swarm_id = ?`,
		int64(throughSeq), int64(generation), receiptRef, int64(sourceSeq), reportJSON, reportJSON, now, swarmID)
	return err
}

func (s *eventumReviewHostStore) ListAllPendingAckSwarms(ctx context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `
SELECT swarm_id FROM review_consumer_progress WHERE pending_ack_through_seq > 0 AND pending_ack_receipt_ref <> ''`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var sid string
		if err := rows.Scan(&sid); err != nil {
			return nil, err
		}
		out = append(out, sid)
	}
	return out, rows.Err()
}

func (s *eventumReviewHostStore) ListKnownSwarms(ctx context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `
SELECT swarm_id FROM review_ingress_scopes
UNION
SELECT swarm_id FROM review_consumer_progress
UNION
SELECT swarm_id FROM review_scheduler_registry`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var sid string
		if err := rows.Scan(&sid); err != nil {
			return nil, err
		}
		out = append(out, sid)
	}
	return out, rows.Err()
}

const selectSchedulerRegistrySQL = `
SELECT swarm_id, active_scheduler, scheduler_epoch, owner_id, fenced_owner_id, fenced_epoch,
       admission_frozen, handoff_cursor, handoff_seq, wake_generation_floor, updated_at
FROM review_scheduler_registry WHERE swarm_id = ?`

func scanSchedulerStateRow(row *sql.Row) (eventumReviewSchedulerState, error) {
	var st eventumReviewSchedulerState
	var frozenInt int
	err := row.Scan(
		&st.SwarmID, &st.ActiveScheduler, &st.SchedulerEpoch, &st.OwnerID,
		&st.FencedOwnerID, &st.FencedEpoch, &frozenInt, &st.HandoffCursor,
		&st.HandoffSeq, &st.WakeGenerationFloor, &st.UpdatedAt,
	)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	st.AdmissionFrozen = frozenInt != 0
	return st, nil
}

func (s *eventumReviewHostStore) GetSchedulerState(ctx context.Context, swarmID string) (eventumReviewSchedulerState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := scanSchedulerStateRow(s.db.QueryRowContext(ctx, selectSchedulerRegistrySQL, swarmID))
	if errors.Is(err, sql.ErrNoRows) {
		return eventumReviewSchedulerState{}, false, nil
	}
	if err != nil {
		return eventumReviewSchedulerState{}, false, err
	}
	return st, true, nil
}

func (s *eventumReviewHostStore) EnsureSchedulerState(ctx context.Context, swarmID, defaultScheduler, ownerID string) (eventumReviewSchedulerState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowRFC3339()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO review_scheduler_registry(
	swarm_id, active_scheduler, scheduler_epoch, owner_id, admission_frozen, updated_at
) VALUES(?, ?, 1, ?, 0, ?)
ON CONFLICT(swarm_id) DO NOTHING`, swarmID, defaultScheduler, ownerID, now)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	return scanSchedulerStateRow(s.db.QueryRowContext(ctx, selectSchedulerRegistrySQL, swarmID))
}

func (s *eventumReviewHostStore) FreezeSchedulerAdmission(ctx context.Context, swarmID, expectedScheduler string) (eventumReviewSchedulerState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowRFC3339()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
UPDATE review_scheduler_registry SET admission_frozen = 1, updated_at = ?
WHERE swarm_id = ? AND active_scheduler = ?`, now, swarmID, expectedScheduler)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if rows, _ := res.RowsAffected(); rows == 0 {
		return eventumReviewSchedulerState{}, fmt.Errorf("%w: cannot freeze %q for %s", errReviewSchedulerFenced, expectedScheduler, swarmID)
	}
	st, err := scanSchedulerStateRow(tx.QueryRowContext(ctx, selectSchedulerRegistrySQL, swarmID))
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if err := tx.Commit(); err != nil {
		return eventumReviewSchedulerState{}, err
	}
	return st, nil
}

func (s *eventumReviewHostStore) CommitSchedulerHandoff(
	ctx context.Context,
	swarmID, targetScheduler, newOwnerID, prevOwnerID string,
	prevEpoch uint64,
	handoffCursor string,
	handoffSeq, wakeGenFloor uint64,
) (eventumReviewSchedulerState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowRFC3339()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, `
INSERT INTO review_scheduler_registry(
	swarm_id, active_scheduler, scheduler_epoch, owner_id, fenced_owner_id, fenced_epoch,
	admission_frozen, handoff_cursor, handoff_seq, wake_generation_floor, updated_at
) VALUES(?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	active_scheduler = excluded.active_scheduler,
	scheduler_epoch = review_scheduler_registry.scheduler_epoch + 1,
	owner_id = excluded.owner_id,
	fenced_owner_id = excluded.fenced_owner_id,
	fenced_epoch = excluded.fenced_epoch,
	admission_frozen = 0,
	handoff_cursor = excluded.handoff_cursor,
	handoff_seq = excluded.handoff_seq,
	wake_generation_floor = excluded.wake_generation_floor,
	updated_at = excluded.updated_at`,
		swarmID, targetScheduler, int64(prevEpoch+1), newOwnerID, prevOwnerID, int64(prevEpoch),
		handoffCursor, int64(handoffSeq), int64(wakeGenFloor), now)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}

	st, err := scanSchedulerStateRow(tx.QueryRowContext(ctx, selectSchedulerRegistrySQL, swarmID))
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if err := tx.Commit(); err != nil {
		return eventumReviewSchedulerState{}, err
	}
	return st, nil
}
