package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/WillBeebe/eventum/contract"
	_ "modernc.org/sqlite"
)

type provenanceSchedulerState = eventumReviewSchedulerState

// eventumProvenanceIngressState extends eventumReviewIngressState with the
// canonical observed/pending provenance state digests, durable initial-reconcile
// tracking (when handoff cannot certify a clean baseline), and durable earliest
// future expiry tracking (so expiry-only drift schedules work even when the
// graph file digest is unchanged).
type eventumProvenanceIngressState struct {
	eventumReviewIngressState
	LastObservedHeadDigest  string
	PendingHeadDigest       string
	PendingConsumedExpiryAt string
	InitialReconcileNeeded  bool
	NextExpiryAt            string
	NextExpiryKnown         bool
}

type provenanceHandoffBaseline struct {
	ScopeKey               string
	StateDigest            string
	HasState               bool
	CertifiedClean         bool
	InitialReconcileNeeded bool
	NextExpiryAt           string
}

// eventumProvenanceHostStore persists provenance-specific ingress digests,
// exact in-flight fact intents, bounded wake pagination checkpoints, pre-ack
// receipts, and single-scheduler fencing state in SQLite WAL, completely
// separate from review_host.db, Eventum WakePort DBs, and provenance_recheck.db.
type eventumProvenanceHostStore struct {
	db    *sql.DB
	clock contract.Clock
	mu    sync.Mutex
}

func openEventumProvenanceHostStore(path string, clk contract.Clock) (*eventumProvenanceHostStore, error) {
	if err := rejectSymlinksInPath(path); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir provenance host db dir: %w", err)
	}
	if err := rejectSymlinksInPath(path); err != nil {
		return nil, err
	}
	if clk == nil {
		clk = contract.SystemClock{}
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open provenance host db %q: %w", path, err)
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
			return nil, fmt.Errorf("provenance host db pragma %q: %w", stmt, err)
		}
	}
	schema := `
CREATE TABLE IF NOT EXISTS provenance_ingress_scopes (
	swarm_id                  TEXT PRIMARY KEY,
	scope_key                 TEXT NOT NULL DEFAULT '',
	discovered_seq            INTEGER NOT NULL DEFAULT 0,
	submitted_seq             INTEGER NOT NULL DEFAULT 0,
	wake_needed               INTEGER NOT NULL DEFAULT 0,
	pending_event_id          TEXT NOT NULL DEFAULT '',
	pending_source_seq        INTEGER NOT NULL DEFAULT 0,
	pending_fact_json         TEXT NOT NULL DEFAULT '',
	pending_fact_digest       TEXT NOT NULL DEFAULT '',
	last_observed_head_digest  TEXT NOT NULL DEFAULT '',
	pending_head_digest        TEXT NOT NULL DEFAULT '',
	pending_consumed_expiry_at TEXT NOT NULL DEFAULT '',
	initial_reconcile_needed   INTEGER NOT NULL DEFAULT 0,
	next_expiry_at             TEXT NOT NULL DEFAULT '',
	next_expiry_known          INTEGER NOT NULL DEFAULT 0,
	updated_at                 TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS provenance_ingress_facts (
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
CREATE TABLE IF NOT EXISTS provenance_consumer_progress (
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
CREATE TABLE IF NOT EXISTS provenance_scheduler_registry (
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
		return nil, fmt.Errorf("init provenance host db schema: %w", err)
	}
	if err := ensureProvenanceIngressColumns(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate provenance host db schema: %w", err)
	}
	return &eventumProvenanceHostStore{db: db, clock: clk}, nil
}

func ensureProvenanceIngressColumns(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(provenance_ingress_scopes);`)
	if err != nil {
		return err
	}
	existing := make(map[string]bool)
	for rows.Next() {
		var (
			cid        int
			name, ctyp string
			notnull    int
			dflt       sql.NullString
			pk         int
		)
		if err := rows.Scan(&cid, &name, &ctyp, &notnull, &dflt, &pk); err != nil {
			_ = rows.Close()
			return err
		}
		existing[name] = true
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()
	migrations := []struct {
		col string
		ddl string
	}{
		{"pending_consumed_expiry_at", `ALTER TABLE provenance_ingress_scopes ADD COLUMN pending_consumed_expiry_at TEXT NOT NULL DEFAULT '';`},
		{"initial_reconcile_needed", `ALTER TABLE provenance_ingress_scopes ADD COLUMN initial_reconcile_needed INTEGER NOT NULL DEFAULT 0;`},
		{"next_expiry_at", `ALTER TABLE provenance_ingress_scopes ADD COLUMN next_expiry_at TEXT NOT NULL DEFAULT '';`},
		{"next_expiry_known", `ALTER TABLE provenance_ingress_scopes ADD COLUMN next_expiry_known INTEGER NOT NULL DEFAULT 0;`},
	}
	for _, m := range migrations {
		if existing[m.col] {
			continue
		}
		if _, err := db.Exec(m.ddl); err != nil {
			return err
		}
	}
	return nil
}

func (s *eventumProvenanceHostStore) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	if s == nil {
		return fmt.Errorf("provenance host store is closed")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return fmt.Errorf("provenance host store is closed")
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE;`); err != nil {
		return err
	}
	if err := fn(conn); err != nil {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), `ROLLBACK;`)
		return err
	}
	if _, err := conn.ExecContext(ctx, `COMMIT;`); err != nil {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), `ROLLBACK;`)
		return err
	}
	return nil
}

func assertProvenanceSchedulerOwnerTx(ctx context.Context, conn *sql.Conn, swarmID, ownerID string, epoch uint64) error {
	if epoch == 0 {
		return nil
	}
	var (
		active   string
		curOwner string
		curEpoch uint64
		frozen   int
	)
	err := conn.QueryRowContext(ctx, `
SELECT active_scheduler, owner_id, scheduler_epoch, admission_frozen
FROM provenance_scheduler_registry WHERE swarm_id = ?`, swarmID).Scan(&active, &curOwner, &curEpoch, &frozen)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: scope %s missing scheduler registry row", errProvenanceSchedulerFenced, swarmID)
	}
	if err != nil {
		return err
	}
	if frozen != 0 || active != "eventum" || curOwner != ownerID || curEpoch != epoch {
		return fmt.Errorf("%w: scope %s active=%s frozen=%t owner=%s epoch=%d (want eventum owner=%s epoch=%d)",
			errProvenanceSchedulerFenced, swarmID, active, frozen != 0, curOwner, curEpoch, ownerID, epoch)
	}
	return nil
}

func (s *eventumProvenanceHostStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

func (s *eventumProvenanceHostStore) nowRFC3339() string {
	if s == nil {
		return ""
	}
	return s.clock.Now().UTC().Format(time.RFC3339Nano)
}

func (s *eventumProvenanceHostStore) GetIngress(ctx context.Context, swarmID string) (eventumProvenanceIngressState, bool, error) {
	if s == nil {
		return eventumProvenanceIngressState{}, false, fmt.Errorf("provenance host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return eventumProvenanceIngressState{}, false, fmt.Errorf("provenance host store is closed")
	}
	var st eventumProvenanceIngressState
	var wakeInt, initInt, expKnownInt int
	err := s.db.QueryRowContext(ctx, `
SELECT swarm_id, scope_key, discovered_seq, submitted_seq, wake_needed,
       pending_event_id, pending_source_seq, pending_fact_json, pending_fact_digest,
       last_observed_head_digest, pending_head_digest, pending_consumed_expiry_at,
       initial_reconcile_needed, next_expiry_at, next_expiry_known, updated_at
FROM provenance_ingress_scopes WHERE swarm_id = ?`, swarmID).Scan(
		&st.SwarmID, &st.ScopeKey, &st.DiscoveredSeq, &st.SubmittedSeq, &wakeInt,
		&st.PendingEventID, &st.PendingSourceSeq, &st.PendingFactJSON, &st.PendingFactDigest,
		&st.LastObservedHeadDigest, &st.PendingHeadDigest, &st.PendingConsumedExpiryAt,
		&initInt, &st.NextExpiryAt, &expKnownInt, &st.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return eventumProvenanceIngressState{}, false, nil
	}
	if err != nil {
		return eventumProvenanceIngressState{}, false, err
	}
	st.WakeNeeded = wakeInt != 0
	st.InitialReconcileNeeded = initInt != 0
	st.NextExpiryKnown = expKnownInt != 0
	return st, true, nil
}

func (s *eventumProvenanceHostStore) SetIngressNextExpiry(
	ctx context.Context,
	swarmID, expectedHeadDigest, nextExpiryAt string,
	ownerID string,
	epoch uint64,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertProvenanceSchedulerOwnerTx(ctx, conn, swarmID, ownerID, epoch); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `
UPDATE provenance_ingress_scopes SET
	next_expiry_at = ?,
	next_expiry_known = 1,
	updated_at = ?
WHERE swarm_id = ? AND pending_event_id = '' AND last_observed_head_digest = ? AND next_expiry_known = 0`,
			nextExpiryAt, now, swarmID, expectedHeadDigest)
		return err
	})
}

func (s *eventumProvenanceHostStore) RecordIngressIntent(
	ctx context.Context,
	swarmID, scopeKey, eventID string,
	sourceSeq uint64,
	headDigest, payloadDigest, factDigest, factJSON, consumedExpiryAt string,
	ownerID string,
	epoch uint64,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertProvenanceSchedulerOwnerTx(ctx, conn, swarmID, ownerID, epoch); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `
INSERT INTO provenance_ingress_scopes(
	swarm_id, scope_key, discovered_seq, submitted_seq, wake_needed,
	pending_event_id, pending_source_seq, pending_fact_json, pending_fact_digest,
	pending_head_digest, pending_consumed_expiry_at, updated_at
) VALUES(?, ?, ?, 0, 1, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = excluded.scope_key,
	discovered_seq = MAX(provenance_ingress_scopes.discovered_seq, excluded.discovered_seq),
	wake_needed = 1,
	pending_event_id = excluded.pending_event_id,
	pending_source_seq = excluded.pending_source_seq,
	pending_fact_json = excluded.pending_fact_json,
	pending_fact_digest = excluded.pending_fact_digest,
	pending_head_digest = excluded.pending_head_digest,
	pending_consumed_expiry_at = excluded.pending_consumed_expiry_at,
	updated_at = excluded.updated_at`,
			swarmID, scopeKey, int64(sourceSeq), eventID, int64(sourceSeq), factJSON, factDigest, headDigest, consumedExpiryAt, now); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `
INSERT INTO provenance_ingress_facts(
	swarm_id, event_id, source_seq, payload_digest, fact_digest, fact_json, submitted, resubmitted, created_at, updated_at
) VALUES(?, ?, ?, ?, ?, ?, 0, 0, ?, ?)
ON CONFLICT(swarm_id, event_id) DO UPDATE SET
	updated_at = excluded.updated_at`,
			swarmID, eventID, int64(sourceSeq), payloadDigest, factDigest, factJSON, now, now)
		return err
	})
}

func (s *eventumProvenanceHostStore) MarkIngressSubmitted(
	ctx context.Context,
	swarmID, eventID string,
	sourceSeq uint64,
	headDigest, consumedExpiryAt string,
	resubmitted bool,
	ownerID string,
	epoch uint64,
) error {
	now := s.nowRFC3339()
	resubInc := 0
	if resubmitted {
		resubInc = 1
	}
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertProvenanceSchedulerOwnerTx(ctx, conn, swarmID, ownerID, epoch); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `
UPDATE provenance_ingress_scopes SET
	discovered_seq = MAX(discovered_seq, ?),
	submitted_seq = MAX(submitted_seq, ?),
	wake_needed = 1,
	initial_reconcile_needed = 0,
	last_observed_head_digest = CASE
		WHEN ? <> '' THEN ?
		WHEN pending_head_digest <> '' THEN pending_head_digest
		ELSE last_observed_head_digest
	END,
	next_expiry_at = CASE
		WHEN ? <> '' AND next_expiry_at = ? THEN ''
		ELSE next_expiry_at
	END,
	next_expiry_known = 0,
	pending_event_id = '',
	pending_source_seq = 0,
	pending_fact_json = '',
	pending_fact_digest = '',
	pending_head_digest = '',
	pending_consumed_expiry_at = '',
	updated_at = ?
WHERE swarm_id = ? AND (pending_event_id = ? OR pending_event_id = '')`,
			int64(sourceSeq), int64(sourceSeq), headDigest, headDigest, consumedExpiryAt, consumedExpiryAt, now, swarmID, eventID); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `
UPDATE provenance_ingress_facts SET
	submitted = 1,
	resubmitted = resubmitted + ?,
	updated_at = ?
WHERE swarm_id = ? AND event_id = ?`,
			resubInc, now, swarmID, eventID)
		return err
	})
}

func (s *eventumProvenanceHostStore) ClearWakeNeeded(ctx context.Context, swarmID, ownerID string, epoch uint64) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertProvenanceSchedulerOwnerTx(ctx, conn, swarmID, ownerID, epoch); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `
UPDATE provenance_ingress_scopes SET wake_needed = 0, updated_at = ? WHERE swarm_id = ?`,
			now, swarmID)
		return err
	})
}

func (s *eventumProvenanceHostStore) GetConsumerProgress(ctx context.Context, swarmID string) (eventumReviewConsumerState, bool, error) {
	if s == nil {
		return eventumReviewConsumerState{}, false, fmt.Errorf("provenance host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return eventumReviewConsumerState{}, false, fmt.Errorf("provenance host store is closed")
	}
	var st eventumReviewConsumerState
	err := s.db.QueryRowContext(ctx, `
SELECT swarm_id, scope_key,
       page_scan_cursor, page_cursor_generation, page_cursor_through_seq, page_consumer_source_seq,
       pending_ack_through_seq, pending_ack_generation, pending_ack_receipt_ref, pending_ack_writer_id, pending_ack_source_seq, pending_ack_report_json,
       last_acked_through_seq, last_acked_generation, last_acked_receipt_ref, last_acked_source_seq, last_consumer_report_json, updated_at
FROM provenance_consumer_progress WHERE swarm_id = ?`, swarmID).Scan(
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

func (s *eventumProvenanceHostStore) SavePageCheckpoint(
	ctx context.Context,
	swarmID, scopeKey string,
	generation, throughSeq, scanCursor, sourceSeq uint64,
	ownerID string,
	epoch uint64,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertProvenanceSchedulerOwnerTx(ctx, conn, swarmID, ownerID, epoch); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `
INSERT INTO provenance_consumer_progress(
	swarm_id, scope_key, page_scan_cursor, page_cursor_generation, page_cursor_through_seq, page_consumer_source_seq, updated_at
) VALUES(?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = excluded.scope_key,
	page_scan_cursor = excluded.page_scan_cursor,
	page_cursor_generation = excluded.page_cursor_generation,
	page_cursor_through_seq = excluded.page_cursor_through_seq,
	page_consumer_source_seq = MAX(provenance_consumer_progress.page_consumer_source_seq, excluded.page_consumer_source_seq),
	updated_at = excluded.updated_at`,
			swarmID, scopeKey, int64(scanCursor), int64(generation), int64(throughSeq), int64(sourceSeq), now)
		return err
	})
}

// SavePendingScopedAck commits the consumer report and stable ack receipt before
// calling WakePort.AcknowledgeScoped, atomically verifying per-scope scheduler
// ownership/epoch and updating last_observed_head_digest (when postHeadDigest is
// non-empty, strictly derived from proven processed state) and next_expiry_at
// (when updateNextExpiry is true).
func (s *eventumProvenanceHostStore) SavePendingScopedAck(
	ctx context.Context,
	swarmID, scopeKey string,
	generation, throughSeq, sourceSeq uint64,
	receiptRef, writerID, reportJSON, postHeadDigest, nextExpiryAt string,
	updateNextExpiry bool,
	ownerID string,
	epoch uint64,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertProvenanceSchedulerOwnerTx(ctx, conn, swarmID, ownerID, epoch); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `
INSERT INTO provenance_consumer_progress(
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
	page_consumer_source_seq = MAX(provenance_consumer_progress.page_consumer_source_seq, excluded.page_consumer_source_seq),
	pending_ack_through_seq = excluded.pending_ack_through_seq,
	pending_ack_generation = excluded.pending_ack_generation,
	pending_ack_receipt_ref = excluded.pending_ack_receipt_ref,
	pending_ack_writer_id = excluded.pending_ack_writer_id,
	pending_ack_source_seq = excluded.pending_ack_source_seq,
	pending_ack_report_json = excluded.pending_ack_report_json,
	updated_at = excluded.updated_at`,
			swarmID, scopeKey, int64(sourceSeq),
			int64(throughSeq), int64(generation), receiptRef, writerID, int64(sourceSeq), reportJSON, now); err != nil {
			return err
		}
		if postHeadDigest != "" || updateNextExpiry {
			updExp := 0
			if updateNextExpiry {
				updExp = 1
			}
			_, err := conn.ExecContext(ctx, `
INSERT INTO provenance_ingress_scopes(
	swarm_id, scope_key, discovered_seq, submitted_seq, wake_needed,
	last_observed_head_digest, next_expiry_at, next_expiry_known, updated_at
) VALUES(?, ?, 0, 0, 0, ?, ?, ?, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = CASE WHEN provenance_ingress_scopes.scope_key = '' THEN excluded.scope_key ELSE provenance_ingress_scopes.scope_key END,
	last_observed_head_digest = CASE
		WHEN provenance_ingress_scopes.pending_event_id = '' AND excluded.last_observed_head_digest <> '' THEN excluded.last_observed_head_digest
		ELSE provenance_ingress_scopes.last_observed_head_digest
	END,
	next_expiry_at = CASE
		WHEN provenance_ingress_scopes.pending_event_id = '' AND excluded.next_expiry_known = 1 THEN excluded.next_expiry_at
		ELSE provenance_ingress_scopes.next_expiry_at
	END,
	next_expiry_known = CASE
		WHEN provenance_ingress_scopes.pending_event_id = '' AND excluded.next_expiry_known = 1 THEN 1
		ELSE provenance_ingress_scopes.next_expiry_known
	END,
	updated_at = excluded.updated_at`,
				swarmID, scopeKey, postHeadDigest, nextExpiryAt, updExp, now)
			return err
		}
		return nil
	})
}

func (s *eventumProvenanceHostStore) ClearPendingScopedAck(
	ctx context.Context,
	swarmID string,
	generation, throughSeq, sourceSeq uint64,
	receiptRef, writerID, reportJSON string,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
UPDATE provenance_consumer_progress SET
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
WHERE swarm_id = ? AND pending_ack_receipt_ref = ? AND pending_ack_writer_id = ?`,
			int64(throughSeq), int64(generation), receiptRef, int64(sourceSeq), reportJSON, reportJSON, now, swarmID, receiptRef, writerID)
		return err
	})
}

// DiscardStalePendingScopedAck clears a superseded retired writer's staged
// pending ack without advancing last_acked_* watermarks so the newly active
// epoch owner can cleanly reconcile and acknowledge under its own writer ID.
func (s *eventumProvenanceHostStore) DiscardStalePendingScopedAck(
	ctx context.Context,
	swarmID, staleWriterID, activeOwnerID string,
	activeEpoch uint64,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertProvenanceSchedulerOwnerTx(ctx, conn, swarmID, activeOwnerID, activeEpoch); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `
UPDATE provenance_consumer_progress SET
	pending_ack_through_seq = 0,
	pending_ack_generation = 0,
	pending_ack_receipt_ref = '',
	pending_ack_writer_id = '',
	pending_ack_source_seq = 0,
	pending_ack_report_json = '',
	updated_at = ?
WHERE swarm_id = ? AND pending_ack_writer_id = ?`, now, swarmID, staleWriterID)
		return err
	})
}

func (s *eventumProvenanceHostStore) ListAllPendingAckSwarms(ctx context.Context) ([]string, error) {
	if s == nil {
		return nil, fmt.Errorf("provenance host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, fmt.Errorf("provenance host store is closed")
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT swarm_id FROM provenance_consumer_progress
WHERE pending_ack_through_seq > 0 AND pending_ack_receipt_ref <> ''
ORDER BY swarm_id ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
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

func (s *eventumProvenanceHostStore) ListKnownSwarms(ctx context.Context) ([]string, error) {
	if s == nil {
		return nil, fmt.Errorf("provenance host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, fmt.Errorf("provenance host store is closed")
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT swarm_id FROM provenance_ingress_scopes
UNION
SELECT swarm_id FROM provenance_consumer_progress
UNION
SELECT swarm_id FROM provenance_scheduler_registry
ORDER BY swarm_id ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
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

const selectProvenanceSchedulerRegistrySQL = `
SELECT swarm_id, active_scheduler, scheduler_epoch, owner_id, fenced_owner_id, fenced_epoch,
       admission_frozen, handoff_cursor, handoff_seq, wake_generation_floor, updated_at
FROM provenance_scheduler_registry WHERE swarm_id = ?`

func (s *eventumProvenanceHostStore) GetSchedulerState(ctx context.Context, swarmID string) (provenanceSchedulerState, bool, error) {
	if s == nil {
		return provenanceSchedulerState{}, false, fmt.Errorf("provenance host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return provenanceSchedulerState{}, false, fmt.Errorf("provenance host store is closed")
	}
	st, err := scanSchedulerStateRow(s.db.QueryRowContext(ctx, selectProvenanceSchedulerRegistrySQL, swarmID))
	if errors.Is(err, sql.ErrNoRows) {
		return provenanceSchedulerState{}, false, nil
	}
	if err != nil {
		return provenanceSchedulerState{}, false, err
	}
	return st, true, nil
}

func (s *eventumProvenanceHostStore) EnsureSchedulerState(ctx context.Context, swarmID, defaultScheduler, ownerID string) (provenanceSchedulerState, error) {
	if s == nil {
		return provenanceSchedulerState{}, fmt.Errorf("provenance host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return provenanceSchedulerState{}, fmt.Errorf("provenance host store is closed")
	}
	now := s.nowRFC3339()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO provenance_scheduler_registry(
	swarm_id, active_scheduler, scheduler_epoch, owner_id, admission_frozen, updated_at
) VALUES(?, ?, 1, ?, 0, ?)
ON CONFLICT(swarm_id) DO NOTHING`, swarmID, defaultScheduler, ownerID, now)
	if err != nil {
		return provenanceSchedulerState{}, err
	}
	return scanSchedulerStateRow(s.db.QueryRowContext(ctx, selectProvenanceSchedulerRegistrySQL, swarmID))
}

type provenancePendingWorkEntry struct {
	SwarmID                string
	OwnerID                string
	SchedulerEpoch         uint64
	InitialReconcileNeeded bool
	HasPendingEvent        bool
	WakeNeeded             bool
	NextExpiryAt           string
}

func (s *eventumProvenanceHostStore) ListEventumIngressSchedule(ctx context.Context) ([]provenancePendingWorkEntry, error) {
	if s == nil {
		return nil, fmt.Errorf("provenance host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, fmt.Errorf("provenance host store is closed")
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT r.swarm_id, r.owner_id, r.scheduler_epoch,
       COALESCE(i.initial_reconcile_needed, 0),
       COALESCE(i.pending_event_id, ''),
       COALESCE(i.wake_needed, 0),
       COALESCE(i.next_expiry_at, '')
FROM provenance_scheduler_registry r
LEFT JOIN provenance_ingress_scopes i ON i.swarm_id = r.swarm_id
WHERE r.active_scheduler = 'eventum' AND r.admission_frozen = 0
ORDER BY r.swarm_id ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []provenancePendingWorkEntry
	for rows.Next() {
		var (
			e         provenancePendingWorkEntry
			initInt   int
			wakeInt   int
			pendingID string
		)
		if err := rows.Scan(&e.SwarmID, &e.OwnerID, &e.SchedulerEpoch, &initInt, &pendingID, &wakeInt, &e.NextExpiryAt); err != nil {
			return nil, err
		}
		e.InitialReconcileNeeded = initInt != 0
		e.HasPendingEvent = pendingID != ""
		e.WakeNeeded = wakeInt != 0
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *eventumProvenanceHostStore) FreezeSchedulerAdmission(ctx context.Context, swarmID, expectedScheduler string, expectedEpoch uint64) (provenanceSchedulerState, error) {
	now := s.nowRFC3339()
	var st provenanceSchedulerState
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx, `
UPDATE provenance_scheduler_registry SET admission_frozen = 1, updated_at = ?
WHERE swarm_id = ? AND active_scheduler = ? AND scheduler_epoch = ? AND admission_frozen = 0`,
			now, swarmID, expectedScheduler, int64(expectedEpoch))
		if err != nil {
			return err
		}
		if rows, _ := res.RowsAffected(); rows == 0 {
			return fmt.Errorf("%w: cannot freeze %q at epoch %d for %s", errProvenanceSchedulerFenced, expectedScheduler, expectedEpoch, swarmID)
		}
		st, err = scanSchedulerStateRow(conn.QueryRowContext(ctx, selectProvenanceSchedulerRegistrySQL, swarmID))
		return err
	})
	return st, err
}

func (s *eventumProvenanceHostStore) CommitSchedulerHandoff(
	ctx context.Context,
	swarmID, targetScheduler, newOwnerID, prevOwnerID string,
	prevEpoch uint64,
	handoffCursor string,
	handoffSeq, wakeGenFloor uint64,
	baseline *provenanceHandoffBaseline,
) (provenanceSchedulerState, error) {
	now := s.nowRFC3339()
	var st provenanceSchedulerState
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx, `
UPDATE provenance_scheduler_registry SET
	active_scheduler = ?,
	scheduler_epoch = ?,
	owner_id = ?,
	fenced_owner_id = ?,
	fenced_epoch = ?,
	admission_frozen = 0,
	handoff_cursor = ?,
	handoff_seq = ?,
	wake_generation_floor = ?,
	updated_at = ?
WHERE swarm_id = ? AND scheduler_epoch = ? AND admission_frozen = 1`,
			targetScheduler, int64(prevEpoch+1), newOwnerID, prevOwnerID, int64(prevEpoch),
			handoffCursor, int64(handoffSeq), int64(wakeGenFloor), now,
			swarmID, int64(prevEpoch))
		if err != nil {
			return err
		}
		if rows, _ := res.RowsAffected(); rows == 0 {
			return fmt.Errorf("%w: scheduler handoff CAS failed for %s at epoch %d", errProvenanceSchedulerFenced, swarmID, prevEpoch)
		}
		if targetScheduler == "eventum" && baseline != nil {
			switch {
			case baseline.CertifiedClean && baseline.HasState:
				if _, err := conn.ExecContext(ctx, `
INSERT INTO provenance_ingress_scopes(
	swarm_id, scope_key, discovered_seq, submitted_seq, wake_needed,
	last_observed_head_digest, initial_reconcile_needed, next_expiry_at, next_expiry_known, updated_at
) VALUES(?, ?, 0, 0, 0, ?, 0, ?, 1, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = CASE WHEN provenance_ingress_scopes.scope_key = '' THEN excluded.scope_key ELSE provenance_ingress_scopes.scope_key END,
	last_observed_head_digest = CASE WHEN provenance_ingress_scopes.pending_event_id = '' THEN excluded.last_observed_head_digest ELSE provenance_ingress_scopes.last_observed_head_digest END,
	initial_reconcile_needed = CASE WHEN provenance_ingress_scopes.pending_event_id = '' THEN 0 ELSE provenance_ingress_scopes.initial_reconcile_needed END,
	next_expiry_at = CASE WHEN provenance_ingress_scopes.pending_event_id = '' THEN excluded.next_expiry_at ELSE provenance_ingress_scopes.next_expiry_at END,
	next_expiry_known = CASE WHEN provenance_ingress_scopes.pending_event_id = '' THEN 1 ELSE provenance_ingress_scopes.next_expiry_known END,
	updated_at = excluded.updated_at`,
					swarmID, baseline.ScopeKey, baseline.StateDigest, baseline.NextExpiryAt, now); err != nil {
					return err
				}
			case baseline.InitialReconcileNeeded:
				// Uncertified / dirty baseline: never seed last_observed_head_digest;
				// durably require an initial reconcile fact before skipping unchanged digests.
				if _, err := conn.ExecContext(ctx, `
INSERT INTO provenance_ingress_scopes(
	swarm_id, scope_key, discovered_seq, submitted_seq, wake_needed,
	initial_reconcile_needed, next_expiry_at, next_expiry_known, updated_at
) VALUES(?, ?, 0, 0, 0, 1, '', 0, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = CASE WHEN provenance_ingress_scopes.scope_key = '' THEN excluded.scope_key ELSE provenance_ingress_scopes.scope_key END,
	initial_reconcile_needed = 1,
	next_expiry_at = '',
	next_expiry_known = 0,
	updated_at = excluded.updated_at`,
					swarmID, baseline.ScopeKey, now); err != nil {
					return err
				}
			}
		}
		st, err = scanSchedulerStateRow(conn.QueryRowContext(ctx, selectProvenanceSchedulerRegistrySQL, swarmID))
		return err
	})
	return st, err
}
