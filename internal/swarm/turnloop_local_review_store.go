package swarm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

const localReviewReceiverSchemaSQL = `
CREATE TABLE IF NOT EXISTS receiver_wake_proofs (
	mater_op_id           TEXT PRIMARY KEY,
	decision_id           TEXT NOT NULL,
	action_id             TEXT NOT NULL,
	swarm_id              TEXT NOT NULL,
	task_name             TEXT NOT NULL,
	task_generation       INTEGER NOT NULL,
	witness_name          TEXT NOT NULL,
	witness_conv_id       TEXT NOT NULL,
	witness_enrollment_ns INTEGER NOT NULL,
	client_message_id     TEXT NOT NULL UNIQUE,
	status                TEXT NOT NULL CHECK (status IN ('applied', 'rejected', 'pending')),
	receipt_ref           TEXT NOT NULL,
	receipt_digest        TEXT NOT NULL,
	attempt_count         INTEGER NOT NULL DEFAULT 1,
	recorded_at_ns        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_receiver_wake_swarm_task
	ON receiver_wake_proofs(swarm_id, task_name, task_generation);
`

const senderAbsenceFenceSchemaSQL = `
CREATE TABLE IF NOT EXISTS sender_absence_fences (
	mater_op_id           TEXT PRIMARY KEY,
	decision_id           TEXT NOT NULL,
	action_id             TEXT NOT NULL,
	swarm_id              TEXT NOT NULL,
	task_name             TEXT NOT NULL,
	task_generation       INTEGER NOT NULL,
	witness_name          TEXT NOT NULL,
	witness_conv_id       TEXT NOT NULL,
	witness_enrollment_ns INTEGER NOT NULL,
	client_message_id     TEXT NOT NULL,
	status                TEXT NOT NULL CHECK (status IN ('absent_proven', 'consumed_sending')),
	attempt_count         INTEGER NOT NULL,
	receipt_ref           TEXT NOT NULL,
	updated_at_ns         INTEGER NOT NULL
);
`

// LocalReviewReceiverProof is an immutable durable confirmation written by the
// receiver side (never synthesized by the sending adapter from a transport RPC
// return).
type LocalReviewReceiverProof struct {
	MaterOpID           string
	DecisionID          string
	ActionID            string
	SwarmID             string
	TaskName            string
	TaskGeneration      uint64
	WitnessName         string
	WitnessConvID       string
	WitnessEnrollmentNs int64
	ClientMessageID     string
	Status              string
	ReceiptRef          string
	ReceiptDigest       string
	AttemptCount        int
	RecordedAt          time.Time
}

func expectedLocalReviewClientMessageID(materOpID string) string {
	return turnloopruntime.ExpectedLocalReviewClientMessageID(materOpID)
}

func computeReceiverProofDigest(p LocalReviewReceiverProof) string {
	return turnloopruntime.ComputeLocalReviewReceiptDigest(turnloopruntime.LocalReviewReceipt{
		MaterOpID:           p.MaterOpID,
		DecisionID:          p.DecisionID,
		ActionID:            p.ActionID,
		SwarmID:             p.SwarmID,
		TaskName:            p.TaskName,
		TaskGeneration:      p.TaskGeneration,
		WitnessName:         p.WitnessName,
		WitnessConvID:       p.WitnessConvID,
		WitnessEnrollmentNs: p.WitnessEnrollmentNs,
		ClientMessageID:     p.ClientMessageID,
		Status:              contract.ActionApplyStatus(p.Status),
		ReceiptRef:          p.ReceiptRef,
	})
}

func hasCompleteBindingIdentity(b turnloopruntime.LocalReviewBinding) bool {
	return b.MaterOpID != "" && strings.TrimSpace(b.MaterOpID) == b.MaterOpID &&
		b.DecisionID != "" && strings.TrimSpace(b.DecisionID) == b.DecisionID &&
		b.ActionID != "" && strings.TrimSpace(b.ActionID) == b.ActionID &&
		b.SwarmID != "" && strings.TrimSpace(b.SwarmID) == b.SwarmID &&
		b.TaskName != "" && strings.TrimSpace(b.TaskName) == b.TaskName &&
		b.TaskGeneration > 0 &&
		b.WitnessName != "" && strings.TrimSpace(b.WitnessName) == b.WitnessName &&
		b.WitnessConvID != "" && strings.TrimSpace(b.WitnessConvID) == b.WitnessConvID &&
		b.WitnessEnrollmentNs > 0 &&
		b.MaterOpID == turnloopruntime.DeriveMaterOperationID(b.SwarmID, b.DecisionID, b.ActionID)
}

func validateProofAgainstBinding(p LocalReviewReceiverProof, b turnloopruntime.LocalReviewBinding) error {
	if !hasCompleteBindingIdentity(b) {
		return fmt.Errorf("%w: incomplete local review binding identity for %s", turnloopruntime.ErrMalformedCandidateState, b.MaterOpID)
	}
	wantClientID := expectedLocalReviewClientMessageID(b.MaterOpID)
	if p.MaterOpID != b.MaterOpID ||
		p.DecisionID != b.DecisionID ||
		p.ActionID != b.ActionID ||
		p.SwarmID != b.SwarmID ||
		p.TaskName != b.TaskName ||
		p.TaskGeneration != b.TaskGeneration ||
		p.WitnessName != b.WitnessName ||
		p.WitnessConvID != b.WitnessConvID ||
		p.WitnessEnrollmentNs != b.WitnessEnrollmentNs ||
		p.ClientMessageID != wantClientID ||
		strings.TrimSpace(p.ReceiptRef) == "" ||
		p.ReceiptRef != strings.TrimSpace(p.ReceiptRef) ||
		p.ReceiptDigest == "" ||
		p.ReceiptDigest != computeReceiverProofDigest(p) {
		return fmt.Errorf("%w: receiver proof identity mismatch for %s", turnloopruntime.ErrReceiptConflict, b.MaterOpID)
	}
	return nil
}

func validateFenceAgainstBinding(f absenceFenceRecord, b turnloopruntime.LocalReviewBinding) bool {
	if !hasCompleteBindingIdentity(b) {
		return false
	}
	return f.MaterOpID == b.MaterOpID &&
		f.DecisionID == b.DecisionID &&
		f.ActionID == b.ActionID &&
		f.SwarmID == b.SwarmID &&
		f.TaskName == b.TaskName &&
		f.TaskGeneration == b.TaskGeneration &&
		f.WitnessName == b.WitnessName &&
		f.WitnessConvID == b.WitnessConvID &&
		f.WitnessEnrollmentNs == b.WitnessEnrollmentNs &&
		f.ClientMessageID == expectedLocalReviewClientMessageID(b.MaterOpID)
}

// LocalReviewReceiverStore is a separate durable SQLite WAL store owned by the
// receiver side. Only the receiver calls RecordConfirmation; the sending
// adapter opens the DB read-only (PRAGMA query_only = ON) via
// localReviewReceiverReader.
type LocalReviewReceiverStore struct {
	mu     sync.Mutex
	db     *sql.DB
	closed bool
}

// OpenLocalReviewReceiverStore opens the receiver-owned SQLite WAL proof store.
func OpenLocalReviewReceiverStore(ctx context.Context, dbPath string) (*LocalReviewReceiverStore, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanPath := strings.TrimSpace(dbPath)
	if cleanPath == "" || cleanPath == ":memory:" || strings.HasPrefix(cleanPath, "file::memory:") {
		return nil, fmt.Errorf("%w: durable local review receiver DB path is required", ErrTurnLoopInvalidConfig)
	}
	if err := os.MkdirAll(filepath.Dir(cleanPath), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir local review receiver dir: %w", err)
	}
	dsn := "file:" + (&url.URL{Path: cleanPath}).EscapedPath() +
		"?_txlock=immediate&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(5000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open local review receiver DB: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if _, err := db.ExecContext(ctx, localReviewReceiverSchemaSQL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init local review receiver schema: %w", err)
	}
	return &LocalReviewReceiverStore{db: db}, nil
}

// Close closes the receiver-owned proof store.
func (s *LocalReviewReceiverStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.db.Close()
}

// RecordConfirmation durably records a receiver-owned execution confirmation
// ("applied", "rejected", or "pending"). Identical full-identity replays are
// idempotent no-ops; any conflicting identity, status, ref, or digest returns
// ErrReceiptConflict.
func (s *LocalReviewReceiverStore) RecordConfirmation(ctx context.Context, p LocalReviewReceiverProof) error {
	if s == nil {
		return errors.New("receiver proof store nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(p.MaterOpID) == "" || strings.TrimSpace(p.DecisionID) == "" ||
		strings.TrimSpace(p.ActionID) == "" || strings.TrimSpace(p.SwarmID) == "" ||
		strings.TrimSpace(p.TaskName) == "" || p.TaskGeneration == 0 ||
		strings.TrimSpace(p.WitnessName) == "" || strings.TrimSpace(p.WitnessConvID) == "" ||
		p.WitnessEnrollmentNs <= 0 || strings.TrimSpace(p.ClientMessageID) == "" ||
		strings.TrimSpace(p.ReceiptRef) == "" || p.ReceiptRef != strings.TrimSpace(p.ReceiptRef) {
		return fmt.Errorf("%w: receiver confirmation missing required immutable identity field", turnloopruntime.ErrMalformedCandidateState)
	}
	if p.Status != "applied" && p.Status != "rejected" && p.Status != "pending" {
		return fmt.Errorf("%w: invalid receiver confirmation status %q", turnloopruntime.ErrReceiptConflict, p.Status)
	}
	if p.RecordedAt.IsZero() {
		p.RecordedAt = time.Now().UTC()
	}
	if p.AttemptCount <= 0 {
		p.AttemptCount = 1
	}
	wantDig := computeReceiverProofDigest(p)
	if strings.TrimSpace(p.ReceiptDigest) == "" {
		p.ReceiptDigest = wantDig
	} else if p.ReceiptDigest != wantDig {
		return fmt.Errorf("%w: receiver confirmation digest mismatch for %s", turnloopruntime.ErrReceiptConflict, p.MaterOpID)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return turnloopruntime.ErrServiceClosed
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()
	cur, found, err := scanReceiverProof(ctx, tx, p.MaterOpID)
	if err != nil {
		return err
	}
	if found {
		if cur.DecisionID == p.DecisionID && cur.ActionID == p.ActionID &&
			cur.SwarmID == p.SwarmID && cur.TaskName == p.TaskName &&
			cur.TaskGeneration == p.TaskGeneration && cur.WitnessName == p.WitnessName &&
			cur.WitnessConvID == p.WitnessConvID && cur.WitnessEnrollmentNs == p.WitnessEnrollmentNs &&
			cur.ClientMessageID == p.ClientMessageID && cur.Status == p.Status &&
			cur.ReceiptRef == p.ReceiptRef && cur.ReceiptDigest == p.ReceiptDigest {
			return nil
		}
		return fmt.Errorf("%w: receiver proof conflict for %s", turnloopruntime.ErrReceiptConflict, p.MaterOpID)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO receiver_wake_proofs (
	mater_op_id, decision_id, action_id, swarm_id, task_name, task_generation,
	witness_name, witness_conv_id, witness_enrollment_ns, client_message_id,
	status, receipt_ref, receipt_digest, attempt_count, recorded_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		p.MaterOpID, p.DecisionID, p.ActionID, p.SwarmID, p.TaskName, int64(p.TaskGeneration),
		p.WitnessName, p.WitnessConvID, p.WitnessEnrollmentNs, p.ClientMessageID,
		p.Status, p.ReceiptRef, p.ReceiptDigest, p.AttemptCount, p.RecordedAt.UTC().UnixNano()); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	tx = nil
	return nil
}

// LookupByMaterOp reads a durable receiver confirmation by mater_op_id.
func (s *LocalReviewReceiverStore) LookupByMaterOp(ctx context.Context, materOpID string) (LocalReviewReceiverProof, bool, error) {
	if s == nil {
		return LocalReviewReceiverProof{}, false, errors.New("receiver proof store nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return LocalReviewReceiverProof{}, false, turnloopruntime.ErrServiceClosed
	}
	return scanReceiverProof(ctx, s.db, materOpID)
}

func scanReceiverProof(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, materOpID string) (LocalReviewReceiverProof, bool, error) {
	var (
		out   LocalReviewReceiverProof
		gen   int64
		recNs int64
	)
	err := q.QueryRowContext(ctx, `
SELECT mater_op_id, decision_id, action_id, swarm_id, task_name, task_generation,
	witness_name, witness_conv_id, witness_enrollment_ns, client_message_id,
	status, receipt_ref, receipt_digest, attempt_count, recorded_at_ns
FROM receiver_wake_proofs WHERE mater_op_id = ?`, materOpID).Scan(
		&out.MaterOpID, &out.DecisionID, &out.ActionID, &out.SwarmID, &out.TaskName, &gen,
		&out.WitnessName, &out.WitnessConvID, &out.WitnessEnrollmentNs, &out.ClientMessageID,
		&out.Status, &out.ReceiptRef, &out.ReceiptDigest, &out.AttemptCount, &recNs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return LocalReviewReceiverProof{}, false, nil
	}
	if err != nil {
		return LocalReviewReceiverProof{}, false, err
	}
	out.TaskGeneration = uint64(max(0, gen))
	out.RecordedAt = time.Unix(0, recNs).UTC()
	return out, true, nil
}

// localReviewReceiverReader opens the receiver-owned SQLite DB with
// PRAGMA query_only = ON so the sending adapter cannot write to or create it.
type localReviewReceiverReader struct {
	mu     sync.Mutex
	dbPath string
	db     *sql.DB
	closed bool
}

func newLocalReviewReceiverReader(dbPath string) (*localReviewReceiverReader, error) {
	cleanPath := strings.TrimSpace(dbPath)
	if cleanPath == "" || cleanPath == ":memory:" || strings.HasPrefix(cleanPath, "file::memory:") {
		return nil, fmt.Errorf("%w: durable local review receiver DB path is required", ErrTurnLoopInvalidConfig)
	}
	return &localReviewReceiverReader{dbPath: cleanPath}, nil
}

func (r *localReviewReceiverReader) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	if r.db == nil {
		return nil
	}
	err := r.db.Close()
	r.db = nil
	return err
}

func (r *localReviewReceiverReader) LookupByMaterOp(ctx context.Context, materOpID string) (LocalReviewReceiverProof, bool, error) {
	if r == nil {
		return LocalReviewReceiverProof{}, false, errors.New("receiver reader nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return LocalReviewReceiverProof{}, false, turnloopruntime.ErrServiceClosed
	}
	if r.db == nil {
		if _, err := os.Stat(r.dbPath); errors.Is(err, os.ErrNotExist) {
			return LocalReviewReceiverProof{}, false, nil
		} else if err != nil {
			return LocalReviewReceiverProof{}, false, err
		}
		dsn := "file:" + (&url.URL{Path: r.dbPath}).EscapedPath() +
			"?_pragma=query_only(ON)&_pragma=busy_timeout(5000)"
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			return LocalReviewReceiverProof{}, false, err
		}
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		var qo int
		if err := db.QueryRowContext(ctx, `PRAGMA query_only`).Scan(&qo); err != nil || qo != 1 {
			_ = db.Close()
			return LocalReviewReceiverProof{}, false, fmt.Errorf("enforce read-only receiver DB query_only=ON: qo=%d err=%w", qo, err)
		}
		r.db = db
	}
	return scanReceiverProof(ctx, r.db, materOpID)
}

type absenceFenceRecord struct {
	MaterOpID           string
	DecisionID          string
	ActionID            string
	SwarmID             string
	TaskName            string
	TaskGeneration      uint64
	WitnessName         string
	WitnessConvID       string
	WitnessEnrollmentNs int64
	ClientMessageID     string
	Status              string
	AttemptCount        int
	ReceiptRef          string
}

// localReviewAbsenceFenceStore tracks sender-side pre-send absence proofs and
// consumes them to 'consumed_sending' BEFORE any transport send attempt so a
// stale absent_proven fence from an earlier attempt can never authorize replay
// after an uncertain delivery.
type localReviewAbsenceFenceStore struct {
	mu     sync.Mutex
	db     *sql.DB
	closed bool
}

func openLocalReviewAbsenceFenceStore(ctx context.Context, dbPath string) (*localReviewAbsenceFenceStore, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanPath := strings.TrimSpace(dbPath)
	if err := os.MkdirAll(filepath.Dir(cleanPath), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir local review fence dir: %w", err)
	}
	dsn := "file:" + (&url.URL{Path: cleanPath}).EscapedPath() +
		"?_txlock=immediate&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(5000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if _, err := db.ExecContext(ctx, senderAbsenceFenceSchemaSQL); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &localReviewAbsenceFenceStore{db: db}, nil
}

func (f *localReviewAbsenceFenceStore) Close() error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	f.closed = true
	return f.db.Close()
}

// RecordAbsent records a sender-side pre-send absence fence strictly for an
// unconsumed attempt. It never overwrites or downgrades a 'consumed_sending'
// attempt or a newer attempt, so once a send begins, sender assertions alone
// cannot convert an uncertain delivery into proven absence.
func (f *localReviewAbsenceFenceStore) RecordAbsent(ctx context.Context, b turnloopruntime.LocalReviewBinding, clientMsgID, ref string, attempt int, nowUTC time.Time) error {
	if f == nil || attempt <= 0 {
		return errors.New("invalid absence fence store or attempt")
	}
	if !hasCompleteBindingIdentity(b) {
		return fmt.Errorf("%w: incomplete binding identity for absence fence %s", turnloopruntime.ErrMalformedCandidateState, b.MaterOpID)
	}
	if clientMsgID != expectedLocalReviewClientMessageID(b.MaterOpID) {
		return fmt.Errorf("%w: absence fence client_message_id mismatch for %s", turnloopruntime.ErrReceiptConflict, b.MaterOpID)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return turnloopruntime.ErrServiceClosed
	}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()
	cur, found, err := scanAbsenceFence(ctx, tx, b.MaterOpID)
	if err != nil {
		return err
	}
	if found && !validateFenceAgainstBinding(cur, b) {
		return fmt.Errorf("%w: absence fence identity mismatch for %s", turnloopruntime.ErrReceiptConflict, b.MaterOpID)
	}
	if found && cur.AttemptCount > attempt {
		return fmt.Errorf("%w: stale absence attempt %d behind fence attempt %d", turnloopruntime.ErrClaimLost, attempt, cur.AttemptCount)
	}
	if found && cur.AttemptCount == attempt && cur.Status == "consumed_sending" {
		return fmt.Errorf("%w: attempt %d already consumed for sending; cannot mark absent without receiver proof", turnloopruntime.ErrClaimLost, attempt)
	}
	tag, err := tx.ExecContext(ctx, `
INSERT INTO sender_absence_fences (
	mater_op_id, decision_id, action_id, swarm_id, task_name, task_generation,
	witness_name, witness_conv_id, witness_enrollment_ns, client_message_id,
	status, attempt_count, receipt_ref, updated_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'absent_proven', ?, ?, ?)
ON CONFLICT(mater_op_id) DO UPDATE SET
	status = 'absent_proven',
	attempt_count = excluded.attempt_count,
	receipt_ref = excluded.receipt_ref,
	updated_at_ns = excluded.updated_at_ns
WHERE excluded.attempt_count > sender_absence_fences.attempt_count
   OR (excluded.attempt_count = sender_absence_fences.attempt_count AND sender_absence_fences.status = 'absent_proven')`,
		b.MaterOpID, b.DecisionID, b.ActionID, b.SwarmID, b.TaskName, int64(b.TaskGeneration),
		b.WitnessName, b.WitnessConvID, b.WitnessEnrollmentNs, clientMsgID,
		attempt, ref, nowUTC.UTC().UnixNano())
	if err != nil {
		return err
	}
	if n, _ := tag.RowsAffected(); n != 1 {
		return fmt.Errorf("%w: absence fence update rejected for %s attempt %d", turnloopruntime.ErrClaimLost, b.MaterOpID, attempt)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	tx = nil
	return nil
}

func (f *localReviewAbsenceFenceStore) ConsumeBeforeSend(ctx context.Context, b turnloopruntime.LocalReviewBinding, clientMsgID string, attempt int, nowUTC time.Time) error {
	if f == nil || attempt <= 0 {
		return errors.New("invalid absence fence store or attempt")
	}
	if !hasCompleteBindingIdentity(b) {
		return fmt.Errorf("%w: incomplete binding identity for send fence %s", turnloopruntime.ErrMalformedCandidateState, b.MaterOpID)
	}
	if clientMsgID != expectedLocalReviewClientMessageID(b.MaterOpID) {
		return fmt.Errorf("%w: send fence client_message_id mismatch for %s", turnloopruntime.ErrReceiptConflict, b.MaterOpID)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return turnloopruntime.ErrServiceClosed
	}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()
	cur, found, err := scanAbsenceFence(ctx, tx, b.MaterOpID)
	if err != nil {
		return err
	}
	if found && !validateFenceAgainstBinding(cur, b) {
		return fmt.Errorf("%w: absence fence identity mismatch for %s", turnloopruntime.ErrReceiptConflict, b.MaterOpID)
	}
	if found && cur.AttemptCount > attempt {
		return fmt.Errorf("%w: stale send attempt %d behind fence attempt %d", turnloopruntime.ErrClaimLost, attempt, cur.AttemptCount)
	}
	if found && cur.AttemptCount == attempt && cur.Status == "consumed_sending" {
		return fmt.Errorf("%w: send attempt %d already consumed for %s", turnloopruntime.ErrClaimLost, attempt, b.MaterOpID)
	}
	tag, err := tx.ExecContext(ctx, `
INSERT INTO sender_absence_fences (
	mater_op_id, decision_id, action_id, swarm_id, task_name, task_generation,
	witness_name, witness_conv_id, witness_enrollment_ns, client_message_id,
	status, attempt_count, receipt_ref, updated_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'consumed_sending', ?, 'consumed:sending', ?)
ON CONFLICT(mater_op_id) DO UPDATE SET
	status = 'consumed_sending',
	attempt_count = excluded.attempt_count,
	receipt_ref = 'consumed:sending',
	updated_at_ns = excluded.updated_at_ns
WHERE excluded.attempt_count > sender_absence_fences.attempt_count
   OR (excluded.attempt_count = sender_absence_fences.attempt_count AND sender_absence_fences.status = 'absent_proven')`,
		b.MaterOpID, b.DecisionID, b.ActionID, b.SwarmID, b.TaskName, int64(b.TaskGeneration),
		b.WitnessName, b.WitnessConvID, b.WitnessEnrollmentNs, clientMsgID,
		attempt, nowUTC.UTC().UnixNano())
	if err != nil {
		return err
	}
	if n, _ := tag.RowsAffected(); n != 1 {
		return fmt.Errorf("%w: send fence consume rejected for %s attempt %d", turnloopruntime.ErrClaimLost, b.MaterOpID, attempt)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	tx = nil
	return nil
}

func (f *localReviewAbsenceFenceStore) Lookup(ctx context.Context, materOpID string) (absenceFenceRecord, bool, error) {
	if f == nil {
		return absenceFenceRecord{}, false, errors.New("absence fence store nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return absenceFenceRecord{}, false, turnloopruntime.ErrServiceClosed
	}
	return scanAbsenceFence(ctx, f.db, materOpID)
}

func scanAbsenceFence(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, materOpID string) (absenceFenceRecord, bool, error) {
	var (
		out absenceFenceRecord
		gen int64
	)
	err := q.QueryRowContext(ctx, `
SELECT mater_op_id, decision_id, action_id, swarm_id, task_name, task_generation,
	witness_name, witness_conv_id, witness_enrollment_ns, client_message_id,
	status, attempt_count, receipt_ref
FROM sender_absence_fences WHERE mater_op_id = ?`, materOpID).Scan(
		&out.MaterOpID, &out.DecisionID, &out.ActionID, &out.SwarmID, &out.TaskName, &gen,
		&out.WitnessName, &out.WitnessConvID, &out.WitnessEnrollmentNs, &out.ClientMessageID,
		&out.Status, &out.AttemptCount, &out.ReceiptRef,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return absenceFenceRecord{}, false, nil
	}
	if err != nil {
		return absenceFenceRecord{}, false, err
	}
	out.TaskGeneration = uint64(max(0, gen))
	return out, true, nil
}
