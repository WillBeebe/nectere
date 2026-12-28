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

type reviewHandoffBaseline struct {
	ScopeKey string
	FloorSeq uint64
}

type eventumReviewBlockedGap struct {
	SwarmID              string `json:"swarm_id"`
	ScopeKey             string `json:"scope_key"`
	ExpectedAfterSeq     uint64 `json:"expected_after_seq"`
	PageMaxSeq           uint64 `json:"page_max_seq"`
	MinRetainedSeq       uint64 `json:"min_retained_seq"`
	ObservedHighWaterSeq uint64 `json:"observed_high_water_seq"`
	Reason               string `json:"reason"`
	Source               string `json:"source"`
	SchedulerEpoch       uint64 `json:"scheduler_epoch"`
	DetectedAt           string `json:"detected_at"`
	UpdatedAt            string `json:"updated_at"`
}

// eventumReviewHostStore persists host-owned ingress, page-checkpoint,
// pending-ack receipt, and single-scheduler fencing state in SQLite WAL
// completely separate from Eventum's WakePort SQLite DB and reviewwatch.SQLiteStore.
type eventumReviewHostStore struct {
	db                      *sql.DB
	canonPath               string
	clock                   contract.Clock
	mu                      sync.Mutex
	beforeCommitHandoffHook func(swarmID string) error // optional unexported test hook before CommitSchedulerHandoff COMMIT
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
	if _, lerr := os.Lstat(path); lerr == nil {
		if err := ensureSingleHardlink(path); err != nil {
			return nil, fmt.Errorf("review host db %q: %w", path, err)
		}
	} else if !errors.Is(lerr, os.ErrNotExist) {
		return nil, fmt.Errorf("lstat review host db %q: %w", path, lerr)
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
);
CREATE TABLE IF NOT EXISTS review_blocked_gaps (
	swarm_id                TEXT NOT NULL,
	scope_key               TEXT NOT NULL DEFAULT '',
	expected_after_seq      INTEGER NOT NULL DEFAULT 0,
	page_max_seq            INTEGER NOT NULL DEFAULT 0,
	min_retained_seq        INTEGER NOT NULL DEFAULT 0,
	observed_high_water_seq INTEGER NOT NULL DEFAULT 0,
	reason                  TEXT NOT NULL DEFAULT '',
	source                  TEXT NOT NULL DEFAULT '',
	scheduler_epoch         INTEGER NOT NULL DEFAULT 0,
	detected_at             TEXT NOT NULL,
	updated_at              TEXT NOT NULL,
	PRIMARY KEY (swarm_id, scope_key)
);
CREATE TABLE IF NOT EXISTS review_gap_resyncs (
	swarm_id        TEXT PRIMARY KEY,
	scope_key       TEXT NOT NULL DEFAULT '',
	resync_seq      INTEGER NOT NULL DEFAULT 0,
	resync_cursor   TEXT NOT NULL DEFAULT '',
	scheduler_epoch INTEGER NOT NULL DEFAULT 0,
	resynced_at     TEXT NOT NULL
);`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init host db schema: %w", err)
	}
	res, err := resolveCanonicalDBPath("review wake host DB", path)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := ensureSingleHardlink(res.canon); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("review host db %q: %w", res.canon, err)
	}
	return &eventumReviewHostStore{db: db, canonPath: res.canon, clock: clk}, nil
}

func (s *eventumReviewHostStore) Path() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.canonPath
}

// AcquireScopeLock acquires the cross-instance OS lock keyed by (canonPath, swarmID).
// It reads canonPath under s.mu and releases s.mu before acquiring the OS lock
// to preserve strict lock order: scopeSchedulerLock < hostStore.mu.
func (s *eventumReviewHostStore) AcquireScopeLock(ctx context.Context, swarmID string) (reviewScopeLock, error) {
	if s == nil {
		return nil, fmt.Errorf("review host store unavailable")
	}
	s.mu.Lock()
	closed := s.db == nil
	canon := s.canonPath
	s.mu.Unlock()
	if closed {
		return nil, fmt.Errorf("review host store is closed")
	}
	return acquireReviewScopeLock(ctx, canon, swarmID)
}

func (s *eventumReviewHostStore) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	if s == nil {
		return fmt.Errorf("review host store is closed")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return fmt.Errorf("review host store is closed")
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

func assertReviewSchedulerOwnerTx(ctx context.Context, conn *sql.Conn, swarmID, ownerID string, epoch uint64) error {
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
FROM review_scheduler_registry WHERE swarm_id = ?`, swarmID).Scan(&active, &curOwner, &curEpoch, &frozen)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: scope %s missing scheduler registry row", errReviewSchedulerFenced, swarmID)
	}
	if err != nil {
		return err
	}
	if frozen != 0 || active != "eventum" || curOwner != ownerID || curEpoch != epoch {
		return fmt.Errorf("%w: scope %s active=%s frozen=%t owner=%s epoch=%d (want eventum owner=%s epoch=%d)",
			errReviewSchedulerFenced, swarmID, active, frozen != 0, curOwner, curEpoch, ownerID, epoch)
	}
	return nil
}

func (s *eventumReviewHostStore) Close() error {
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

func (s *eventumReviewHostStore) nowRFC3339() string {
	if s == nil {
		return ""
	}
	return s.clock.Now().UTC().Format(time.RFC3339Nano)
}

func (s *eventumReviewHostStore) GetIngress(ctx context.Context, swarmID string) (eventumReviewIngressState, bool, error) {
	if s == nil {
		return eventumReviewIngressState{}, false, fmt.Errorf("review host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return eventumReviewIngressState{}, false, fmt.Errorf("review host store is closed")
	}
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

func (s *eventumReviewHostStore) RecordIngressIntent(
	ctx context.Context,
	swarmID, scopeKey, eventID string,
	sourceSeq uint64,
	payloadDigest, factDigest, factJSON string,
	ownerID string,
	epoch uint64,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertReviewSchedulerOwnerTx(ctx, conn, swarmID, ownerID, epoch); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `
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
			swarmID, scopeKey, int64(sourceSeq), eventID, int64(sourceSeq), factJSON, factDigest, now); err != nil {
			return err
		}

		_, err := conn.ExecContext(ctx, `
INSERT INTO review_ingress_facts(
	swarm_id, event_id, source_seq, payload_digest, fact_digest, fact_json, submitted, resubmitted, created_at, updated_at
) VALUES(?, ?, ?, ?, ?, ?, 0, 0, ?, ?)
ON CONFLICT(swarm_id, event_id) DO UPDATE SET
	updated_at = excluded.updated_at`,
			swarmID, eventID, int64(sourceSeq), payloadDigest, factDigest, factJSON, now, now)
		return err
	})
}

func (s *eventumReviewHostStore) MarkIngressSubmitted(
	ctx context.Context,
	swarmID, eventID string,
	sourceSeq uint64,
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
		if err := assertReviewSchedulerOwnerTx(ctx, conn, swarmID, ownerID, epoch); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `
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
			int64(sourceSeq), int64(sourceSeq), now, swarmID, eventID); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `
UPDATE review_ingress_facts SET
	submitted = 1,
	resubmitted = resubmitted + ?,
	updated_at = ?
WHERE swarm_id = ? AND event_id = ?`,
			resubInc, now, swarmID, eventID)
		return err
	})
}

func (s *eventumReviewHostStore) ClearWakeNeeded(ctx context.Context, swarmID, ownerID string, epoch uint64) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertReviewSchedulerOwnerTx(ctx, conn, swarmID, ownerID, epoch); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `
UPDATE review_ingress_scopes SET wake_needed = 0, updated_at = ? WHERE swarm_id = ?`,
			now, swarmID)
		return err
	})
}

func (s *eventumReviewHostStore) CountPendingResubmits(ctx context.Context, swarmID string) (int, error) {
	if s == nil {
		return 0, fmt.Errorf("review host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return 0, fmt.Errorf("review host store is closed")
	}
	var total int
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(resubmitted), 0) FROM review_ingress_facts WHERE swarm_id = ?`, swarmID).Scan(&total)
	return total, err
}

func (s *eventumReviewHostStore) GetConsumerProgress(ctx context.Context, swarmID string) (eventumReviewConsumerState, bool, error) {
	if s == nil {
		return eventumReviewConsumerState{}, false, fmt.Errorf("review host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return eventumReviewConsumerState{}, false, fmt.Errorf("review host store is closed")
	}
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
	ownerID string,
	epoch uint64,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertReviewSchedulerOwnerTx(ctx, conn, swarmID, ownerID, epoch); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `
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
	})
}

func (s *eventumReviewHostStore) SavePendingScopedAck(
	ctx context.Context,
	swarmID, scopeKey string,
	generation, throughSeq, sourceSeq uint64,
	receiptRef, writerID, reportJSON string,
	ownerID string,
	epoch uint64,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertReviewSchedulerOwnerTx(ctx, conn, swarmID, ownerID, epoch); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `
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
	})
}

func (s *eventumReviewHostStore) ClearPendingScopedAck(
	ctx context.Context,
	swarmID string,
	generation, throughSeq, sourceSeq uint64,
	receiptRef, writerID, reportJSON string,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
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
WHERE swarm_id = ? AND pending_ack_receipt_ref = ? AND pending_ack_writer_id = ?`,
			int64(throughSeq), int64(generation), receiptRef, int64(sourceSeq), reportJSON, reportJSON, now, swarmID, receiptRef, writerID)
		return err
	})
}

// DiscardStalePendingScopedAck clears a superseded retired writer's staged
// pending ack without advancing last_acked_* watermarks so the active epoch
// owner can reconcile and acknowledge under its own epoch-bound writer ID.
func (s *eventumReviewHostStore) DiscardStalePendingScopedAck(
	ctx context.Context,
	swarmID, staleWriterID, activeOwnerID string,
	activeEpoch uint64,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertReviewSchedulerOwnerTx(ctx, conn, swarmID, activeOwnerID, activeEpoch); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx, `
UPDATE review_consumer_progress SET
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

func (s *eventumReviewHostStore) ListAllPendingAckSwarms(ctx context.Context) ([]string, error) {
	if s == nil {
		return nil, fmt.Errorf("review host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, fmt.Errorf("review host store is closed")
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT swarm_id FROM review_consumer_progress
WHERE pending_ack_through_seq > 0 AND pending_ack_receipt_ref <> ''
ORDER BY swarm_id ASC`)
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
	if s == nil {
		return nil, fmt.Errorf("review host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, fmt.Errorf("review host store is closed")
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT swarm_id FROM review_ingress_scopes
UNION
SELECT swarm_id FROM review_consumer_progress
UNION
SELECT swarm_id FROM review_scheduler_registry
UNION
SELECT swarm_id FROM review_blocked_gaps
ORDER BY swarm_id ASC`)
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
	if s == nil {
		return eventumReviewSchedulerState{}, false, fmt.Errorf("review host store is closed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return eventumReviewSchedulerState{}, false, fmt.Errorf("review host store is closed")
	}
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
	now := s.nowRFC3339()
	var st eventumReviewSchedulerState
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx, `
INSERT INTO review_scheduler_registry(
	swarm_id, active_scheduler, scheduler_epoch, owner_id, admission_frozen, updated_at
) VALUES(?, ?, 1, ?, 0, ?)
ON CONFLICT(swarm_id) DO NOTHING`, swarmID, defaultScheduler, ownerID, now); err != nil {
			return err
		}
		var err error
		st, err = scanSchedulerStateRow(conn.QueryRowContext(ctx, selectSchedulerRegistrySQL, swarmID))
		return err
	})
	return st, err
}

func (s *eventumReviewHostStore) FreezeSchedulerAdmission(ctx context.Context, swarmID, expectedScheduler string, expectedEpoch uint64) (eventumReviewSchedulerState, error) {
	now := s.nowRFC3339()
	var st eventumReviewSchedulerState
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx, `
UPDATE review_scheduler_registry SET admission_frozen = 1, updated_at = ?
WHERE swarm_id = ? AND active_scheduler = ? AND scheduler_epoch = ? AND admission_frozen = 0`,
			now, swarmID, expectedScheduler, int64(expectedEpoch))
		if err != nil {
			return err
		}
		if rows, _ := res.RowsAffected(); rows == 0 {
			return fmt.Errorf("%w: cannot freeze %q at epoch %d for %s", errReviewSchedulerFenced, expectedScheduler, expectedEpoch, swarmID)
		}
		st, err = scanSchedulerStateRow(conn.QueryRowContext(ctx, selectSchedulerRegistrySQL, swarmID))
		return err
	})
	return st, err
}

// CommitSchedulerHandoff atomically advances the frozen scheduler registry row
// via epoch CAS and (when handing off to "eventum" with baseline != nil) seeds
// the review_ingress_scopes sequence floor inside the same BEGIN IMMEDIATE
// transaction so a failed or aborted handoff cannot leave stray ingress state.
func (s *eventumReviewHostStore) CommitSchedulerHandoff(
	ctx context.Context,
	swarmID, targetScheduler, newOwnerID, prevOwnerID string,
	prevEpoch uint64,
	handoffCursor string,
	handoffSeq, wakeGenFloor uint64,
	baseline *reviewHandoffBaseline,
) (eventumReviewSchedulerState, error) {
	now := s.nowRFC3339()
	var st eventumReviewSchedulerState
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		res, err := conn.ExecContext(ctx, `
UPDATE review_scheduler_registry SET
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
			return fmt.Errorf("%w: scheduler handoff CAS failed for %s at epoch %d", errReviewSchedulerFenced, swarmID, prevEpoch)
		}
		if targetScheduler == "eventum" && baseline != nil {
			if _, err := conn.ExecContext(ctx, `
INSERT INTO review_ingress_scopes(
	swarm_id, scope_key, discovered_seq, submitted_seq, wake_needed, updated_at
) VALUES(?, ?, ?, ?, 0, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = CASE WHEN review_ingress_scopes.scope_key = '' THEN excluded.scope_key ELSE review_ingress_scopes.scope_key END,
	discovered_seq = MAX(review_ingress_scopes.discovered_seq, excluded.discovered_seq),
	submitted_seq = MAX(review_ingress_scopes.submitted_seq, excluded.submitted_seq),
	wake_needed = CASE
		WHEN review_ingress_scopes.discovered_seq <= excluded.submitted_seq AND review_ingress_scopes.pending_source_seq <= excluded.submitted_seq THEN 0
		ELSE review_ingress_scopes.wake_needed
	END,
	pending_event_id = CASE WHEN review_ingress_scopes.pending_source_seq <= excluded.submitted_seq THEN '' ELSE review_ingress_scopes.pending_event_id END,
	pending_fact_json = CASE WHEN review_ingress_scopes.pending_source_seq <= excluded.submitted_seq THEN '' ELSE review_ingress_scopes.pending_fact_json END,
	pending_fact_digest = CASE WHEN review_ingress_scopes.pending_source_seq <= excluded.submitted_seq THEN '' ELSE review_ingress_scopes.pending_fact_digest END,
	pending_source_seq = CASE WHEN review_ingress_scopes.pending_source_seq <= excluded.submitted_seq THEN 0 ELSE review_ingress_scopes.pending_source_seq END,
	updated_at = excluded.updated_at`,
				swarmID, baseline.ScopeKey, int64(baseline.FloorSeq), int64(baseline.FloorSeq), now); err != nil {
				return err
			}
		}
		st, err = scanSchedulerStateRow(conn.QueryRowContext(ctx, selectSchedulerRegistrySQL, swarmID))
		if err != nil {
			return err
		}
		if s.beforeCommitHandoffHook != nil {
			if hErr := s.beforeCommitHandoffHook(swarmID); hErr != nil {
				return hErr
			}
		}
		return nil
	})
	return st, err
}

func (s *eventumReviewHostStore) RecordBlockedGap(
	ctx context.Context,
	gap eventumReviewBlockedGap,
	ownerID string,
	epoch uint64,
) (eventumReviewBlockedGap, error) {
	now := s.nowRFC3339()
	var saved eventumReviewBlockedGap
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertReviewSchedulerOwnerTx(ctx, conn, gap.SwarmID, ownerID, epoch); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `
INSERT INTO review_blocked_gaps(
	swarm_id, scope_key, expected_after_seq, page_max_seq, min_retained_seq,
	observed_high_water_seq, reason, source, scheduler_epoch, detected_at, updated_at
) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(swarm_id, scope_key) DO UPDATE SET
	min_retained_seq = MAX(review_blocked_gaps.min_retained_seq, excluded.min_retained_seq),
	observed_high_water_seq = MAX(review_blocked_gaps.observed_high_water_seq, excluded.observed_high_water_seq),
	reason = excluded.reason,
	source = excluded.source,
	scheduler_epoch = excluded.scheduler_epoch,
	updated_at = excluded.updated_at`,
			gap.SwarmID, gap.ScopeKey, int64(gap.ExpectedAfterSeq), int64(gap.PageMaxSeq), int64(gap.MinRetainedSeq),
			int64(gap.ObservedHighWaterSeq), gap.Reason, gap.Source, int64(gap.SchedulerEpoch), now, now); err != nil {
			return err
		}
		return conn.QueryRowContext(ctx, `
SELECT swarm_id, scope_key, expected_after_seq, page_max_seq, min_retained_seq,
       observed_high_water_seq, reason, source, scheduler_epoch, detected_at, updated_at
FROM review_blocked_gaps WHERE swarm_id = ? AND scope_key = ?`, gap.SwarmID, gap.ScopeKey).Scan(
			&saved.SwarmID, &saved.ScopeKey, &saved.ExpectedAfterSeq, &saved.PageMaxSeq, &saved.MinRetainedSeq,
			&saved.ObservedHighWaterSeq, &saved.Reason, &saved.Source, &saved.SchedulerEpoch, &saved.DetectedAt, &saved.UpdatedAt,
		)
	})
	return saved, err
}

func (s *eventumReviewHostStore) GetBlockedGap(ctx context.Context, swarmID, scopeKey string) (eventumReviewBlockedGap, bool, error) {
	if s == nil {
		return eventumReviewBlockedGap{}, false, fmt.Errorf("review host store is closed")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return eventumReviewBlockedGap{}, false, fmt.Errorf("review host store is closed")
	}
	var (
		gap eventumReviewBlockedGap
		row *sql.Row
	)
	if scopeKey != "" {
		row = s.db.QueryRowContext(ctx, `
SELECT swarm_id, scope_key, expected_after_seq, page_max_seq, min_retained_seq,
       observed_high_water_seq, reason, source, scheduler_epoch, detected_at, updated_at
FROM review_blocked_gaps WHERE swarm_id = ? AND scope_key = ?`, swarmID, scopeKey)
	} else {
		row = s.db.QueryRowContext(ctx, `
SELECT swarm_id, scope_key, expected_after_seq, page_max_seq, min_retained_seq,
       observed_high_water_seq, reason, source, scheduler_epoch, detected_at, updated_at
FROM review_blocked_gaps WHERE swarm_id = ? ORDER BY scope_key ASC LIMIT 1`, swarmID)
	}
	err := row.Scan(
		&gap.SwarmID, &gap.ScopeKey, &gap.ExpectedAfterSeq, &gap.PageMaxSeq, &gap.MinRetainedSeq,
		&gap.ObservedHighWaterSeq, &gap.Reason, &gap.Source, &gap.SchedulerEpoch, &gap.DetectedAt, &gap.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return eventumReviewBlockedGap{}, false, nil
	}
	if err != nil {
		return eventumReviewBlockedGap{}, false, err
	}
	return gap, true, nil
}

func (s *eventumReviewHostStore) ClearBlockedGap(
	ctx context.Context,
	swarmID, scopeKey, ownerID string,
	activeEpoch, expectedGapEpoch uint64,
) error {
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertReviewSchedulerOwnerTx(ctx, conn, swarmID, ownerID, activeEpoch); err != nil {
			return err
		}
		res, err := conn.ExecContext(ctx, `
DELETE FROM review_blocked_gaps
WHERE swarm_id = ? AND scope_key = ? AND scheduler_epoch = ?`,
			swarmID, scopeKey, int64(expectedGapEpoch))
		if err != nil {
			return err
		}
		if rows, _ := res.RowsAffected(); rows == 0 {
			return fmt.Errorf("%w: blocked gap CAS failed for %s at recorded epoch %d", errReviewSchedulerFenced, swarmID, expectedGapEpoch)
		}
		return nil
	})
}

func (s *eventumReviewHostStore) CompleteGapResync(
	ctx context.Context,
	swarmID, scopeKey string,
	floorSeq uint64,
	resyncCursor, ownerID string,
	activeEpoch, expectedGapEpoch uint64,
) error {
	now := s.nowRFC3339()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if err := assertReviewSchedulerOwnerTx(ctx, conn, swarmID, ownerID, activeEpoch); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `
INSERT INTO review_ingress_scopes(
	swarm_id, scope_key, discovered_seq, submitted_seq, wake_needed, updated_at
) VALUES(?, ?, ?, ?, 0, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = CASE WHEN review_ingress_scopes.scope_key = '' THEN excluded.scope_key ELSE review_ingress_scopes.scope_key END,
	discovered_seq = MAX(review_ingress_scopes.discovered_seq, excluded.discovered_seq),
	submitted_seq = MAX(review_ingress_scopes.submitted_seq, excluded.submitted_seq),
	wake_needed = CASE
		WHEN review_ingress_scopes.discovered_seq <= excluded.submitted_seq AND review_ingress_scopes.pending_source_seq <= excluded.submitted_seq THEN 0
		ELSE review_ingress_scopes.wake_needed
	END,
	pending_event_id = CASE WHEN review_ingress_scopes.pending_source_seq <= excluded.submitted_seq THEN '' ELSE review_ingress_scopes.pending_event_id END,
	pending_fact_json = CASE WHEN review_ingress_scopes.pending_source_seq <= excluded.submitted_seq THEN '' ELSE review_ingress_scopes.pending_fact_json END,
	pending_fact_digest = CASE WHEN review_ingress_scopes.pending_source_seq <= excluded.submitted_seq THEN '' ELSE review_ingress_scopes.pending_fact_digest END,
	pending_source_seq = CASE WHEN review_ingress_scopes.pending_source_seq <= excluded.submitted_seq THEN 0 ELSE review_ingress_scopes.pending_source_seq END,
	updated_at = excluded.updated_at`,
			swarmID, scopeKey, int64(floorSeq), int64(floorSeq), now); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `
UPDATE review_consumer_progress SET
	page_scan_cursor = 0,
	page_cursor_generation = 0,
	page_cursor_through_seq = 0,
	page_consumer_source_seq = MAX(page_consumer_source_seq, ?),
	last_acked_source_seq = MAX(last_acked_source_seq, ?),
	updated_at = ?
WHERE swarm_id = ?`, int64(floorSeq), int64(floorSeq), now, swarmID); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `
INSERT INTO review_gap_resyncs(
	swarm_id, scope_key, resync_seq, resync_cursor, scheduler_epoch, resynced_at
) VALUES(?, ?, ?, ?, ?, ?)
ON CONFLICT(swarm_id) DO UPDATE SET
	scope_key = excluded.scope_key,
	resync_seq = MAX(review_gap_resyncs.resync_seq, excluded.resync_seq),
	resync_cursor = CASE WHEN excluded.resync_seq >= review_gap_resyncs.resync_seq THEN excluded.resync_cursor ELSE review_gap_resyncs.resync_cursor END,
	scheduler_epoch = excluded.scheduler_epoch,
	resynced_at = excluded.resynced_at`,
			swarmID, scopeKey, int64(floorSeq), resyncCursor, int64(activeEpoch), now); err != nil {
			return err
		}
		res, err := conn.ExecContext(ctx, `
DELETE FROM review_blocked_gaps
WHERE swarm_id = ? AND scope_key = ? AND scheduler_epoch = ?`,
			swarmID, scopeKey, int64(expectedGapEpoch))
		if err != nil {
			return err
		}
		if rows, _ := res.RowsAffected(); rows == 0 {
			return fmt.Errorf("%w: blocked gap CAS failed for %s at recorded epoch %d", errReviewSchedulerFenced, swarmID, expectedGapEpoch)
		}
		return nil
	})
}

func (s *eventumReviewHostStore) GetLastGapResyncSeq(ctx context.Context, swarmID string) (uint64, error) {
	if s == nil {
		return 0, fmt.Errorf("review host store is closed")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return 0, fmt.Errorf("review host store is closed")
	}
	var seq uint64
	err := s.db.QueryRowContext(ctx, `SELECT resync_seq FROM review_gap_resyncs WHERE swarm_id = ?`, swarmID).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}

func (s *eventumReviewHostStore) ListIngestedSourceSeqs(ctx context.Context, swarmID string, afterSeq, throughSeq uint64) ([]uint64, error) {
	if s == nil {
		return nil, fmt.Errorf("review host store is closed")
	}
	if throughSeq <= afterSeq {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil, fmt.Errorf("review host store is closed")
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT DISTINCT source_seq FROM review_ingress_facts
WHERE swarm_id = ? AND source_seq > ? AND source_seq <= ?
ORDER BY source_seq ASC`, swarmID, int64(afterSeq), int64(throughSeq))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []uint64
	for rows.Next() {
		var seq uint64
		if err := rows.Scan(&seq); err != nil {
			return nil, err
		}
		out = append(out, seq)
	}
	return out, rows.Err()
}
