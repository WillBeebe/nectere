package context

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	sqlite "modernc.org/sqlite"
)

const contextOutboxSchemaSQL = `
CREATE TABLE IF NOT EXISTS context_decisions_v2 (
	seq_order       INTEGER PRIMARY KEY AUTOINCREMENT,
	decision_id     TEXT NOT NULL UNIQUE,
	scope_id        TEXT NOT NULL,
	snapshot_digest TEXT NOT NULL,
	policy_version  TEXT NOT NULL,
	schema_version  TEXT NOT NULL,
	batch_json      TEXT NOT NULL,
	created_at_ns   INTEGER NOT NULL,
	updated_at_ns   INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_context_decisions_scope
	ON context_decisions_v2(scope_id, seq_order);

CREATE TABLE IF NOT EXISTS context_effect_outbox (
	decision_id        TEXT NOT NULL,
	action_id          TEXT NOT NULL,
	seq_order          INTEGER NOT NULL,
	scope_id           TEXT NOT NULL,
	action_kind        TEXT NOT NULL,
	subject_key        TEXT NOT NULL,
	state              TEXT NOT NULL,
	attempts           INTEGER NOT NULL DEFAULT 0,
	preconditions_json TEXT NOT NULL,
	receipt_json       TEXT NOT NULL DEFAULT '',
	reason             TEXT NOT NULL DEFAULT '',
	error_note         TEXT NOT NULL DEFAULT '',
	created_at_ns      INTEGER NOT NULL,
	updated_at_ns      INTEGER NOT NULL,
	PRIMARY KEY (decision_id, action_id),
	FOREIGN KEY (decision_id) REFERENCES context_decisions_v2(decision_id)
);

CREATE INDEX IF NOT EXISTS idx_context_outbox_scope_state
	ON context_effect_outbox(scope_id, state, seq_order);

CREATE TABLE IF NOT EXISTS context_scope_quarantine (
	scope_id       TEXT PRIMARY KEY,
	reason         TEXT NOT NULL,
	decision_id    TEXT NOT NULL,
	action_id      TEXT NOT NULL,
	quarantined_ns INTEGER NOT NULL
);
`

var (
	// ErrScopeQuarantined indicates an ambiguous effect left a scope frozen
	// pending operator/authoritative recovery.
	ErrScopeQuarantined = errors.New("turnloop/context: scope quarantined after ambiguous effect")

	// ErrOutboxConflict indicates decision_id reuse with a mismatched digest.
	ErrOutboxConflict = errors.New("turnloop/context: decision_id reused with conflicting digest")
)

// OutboxActionSpec describes one ordered v2 context action persisted atomically
// alongside its parent DecisionBatchV2 before external dispatch.
type OutboxActionSpec struct {
	Action        ActionV2              `json:"action"`
	SubjectKey    string                `json:"subject_key"`
	Preconditions ActionPreconditionsV2 `json:"preconditions"`
	InitialState  contextelastic.EffectState `json:"initial_state,omitempty"`
}

// OutboxEntry represents one durable row in context_effect_outbox.
type OutboxEntry struct {
	DecisionID    string                         `json:"decision_id"`
	ActionID      string                         `json:"action_id"`
	SeqOrder      int                            `json:"seq_order"`
	ScopeID       string                         `json:"scope_id"`
	ActionKind    ActionKindV2                   `json:"action_kind"`
	SubjectKey    string                         `json:"subject_key"`
	State         contextelastic.EffectState     `json:"state"`
	Attempts      int                            `json:"attempts"`
	Preconditions ActionPreconditionsV2          `json:"preconditions"`
	Receipt       *contextelastic.EffectReceipt  `json:"receipt,omitempty"`
	Reason        string                         `json:"reason,omitempty"`
	ErrorNote     string                         `json:"error_note,omitempty"`
	CreatedAt     time.Time                      `json:"created_at"`
	UpdatedAt     time.Time                      `json:"updated_at"`
}

// EffectProbeResult reports what the host confirmed for a previously dispatched
// effect during crash/ambiguity reconciliation.
type EffectProbeResult struct {
	Found     bool
	Confirmed bool
	Ambiguous bool
	Receipt   *contextelastic.EffectReceipt
	Reason    string
}

// EffectProbe inspects host state by (decision_id, action_id) before retrying.
type EffectProbe interface {
	ProbeEffect(ctx context.Context, entry OutboxEntry) (EffectProbeResult, error)
}

// EffectProbeFunc adapts a function to EffectProbe.
type EffectProbeFunc func(ctx context.Context, entry OutboxEntry) (EffectProbeResult, error)

func (f EffectProbeFunc) ProbeEffect(ctx context.Context, entry OutboxEntry) (EffectProbeResult, error) {
	return f(ctx, entry)
}

// ReconcileReport summarizes durable outbox reconciliation outcomes.
type ReconcileReport struct {
	Confirmed       []OutboxEntry `json:"confirmed,omitempty"`
	Stale           []OutboxEntry `json:"stale,omitempty"`
	Quarantined     []OutboxEntry `json:"quarantined,omitempty"`
	ReadyToDispatch []OutboxEntry `json:"ready_to_dispatch,omitempty"`
}

// EffectOutboxStore provides durable SQLite WAL storage and idempotent
// crash/ambiguity reconciliation for v2 context decisions and effects.
type EffectOutboxStore struct {
	mu     sync.Mutex
	db     *sql.DB
	dbPath string
	closed bool
}

// OpenEffectOutboxStore opens or initializes a durable SQLite WAL store at dbPath.
func OpenEffectOutboxStore(ctx context.Context, dbPath string) (*EffectOutboxStore, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	clean := strings.TrimSpace(dbPath)
	if clean == "" || !utf8.ValidString(clean) || strings.IndexByte(clean, 0) >= 0 ||
		clean == ":memory:" || strings.HasPrefix(clean, "file::memory:") {
		return nil, fmt.Errorf("%w: db_path must be a durable filesystem path", contextelastic.ErrInvalidRecord)
	}
	if err := os.MkdirAll(filepath.Dir(clean), 0o755); err != nil {
		return nil, err
	}
	absPath, err := filepath.Abs(clean)
	if err != nil {
		return nil, err
	}
	dsn := (&url.URL{
		Scheme:   "file",
		Path:     absPath,
		RawQuery: "_txlock=immediate&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)",
	}).String()
	conn, err := sqlite.NewConnector(dsn)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(conn)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	if _, err := db.ExecContext(ctx, contextOutboxSchemaSQL); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &EffectOutboxStore{db: db, dbPath: absPath}, nil
}

// Close closes the underlying SQLite handle cleanly.
func (s *EffectOutboxStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.db.Close()
}

// CommitDecisionAndOutbox atomically persists batch and its ordered outbox
// rows in one SQLite WAL transaction BEFORE external dispatch. Duplicate commits
// with the same SnapshotDigest are idempotent (inserted=false).
func (s *EffectOutboxStore) CommitDecisionAndOutbox(
	ctx context.Context,
	scopeID string,
	batch DecisionBatchV2,
	specs []OutboxActionSpec,
	now time.Time,
) (inserted bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := contextelastic.ValidateOpaqueToken("outbox.scope_id", scopeID, true); err != nil {
		return false, err
	}
	if err := batch.Validate(); err != nil {
		return false, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	batchRaw, err := json.Marshal(batch)
	if err != nil {
		return false, err
	}
	for i, sp := range specs {
		if err := sp.Action.Validate(); err != nil {
			return false, fmt.Errorf("spec[%d]: %w", i, err)
		}
		if err := contextelastic.ValidateOpaqueToken(fmt.Sprintf("spec[%d].subject_key", i), sp.SubjectKey, true); err != nil {
			return false, err
		}
		st := sp.InitialState
		if st == "" {
			st = contextelastic.EffectProposed
		}
		if !st.Valid() {
			return false, fmt.Errorf("%w: invalid initial_state %q", contextelastic.ErrInvalidRecord, st)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, errors.New("turnloop/context: outbox store is closed")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	var quarReason string
	qErr := tx.QueryRowContext(ctx, `SELECT reason FROM context_scope_quarantine WHERE scope_id = ?`, scopeID).Scan(&quarReason)
	if qErr == nil {
		return false, fmt.Errorf("%w: %s", ErrScopeQuarantined, quarReason)
	}
	if qErr != nil && !errors.Is(qErr, sql.ErrNoRows) {
		return false, qErr
	}

	var existingDigest, existingScopeID string
	dErr := tx.QueryRowContext(ctx, `SELECT snapshot_digest, scope_id FROM context_decisions_v2 WHERE decision_id = ?`, batch.DecisionID).Scan(&existingDigest, &existingScopeID)
	if dErr == nil {
		if existingScopeID != scopeID {
			return false, fmt.Errorf("%w: %s scope mismatch (%q != %q)", ErrOutboxConflict, batch.DecisionID, existingScopeID, scopeID)
		}
		if existingDigest != batch.SnapshotDigest {
			return false, fmt.Errorf("%w: %s (%q != %q)", ErrOutboxConflict, batch.DecisionID, existingDigest, batch.SnapshotDigest)
		}
		_ = tx.Rollback()
		return false, nil
	}
	if !errors.Is(dErr, sql.ErrNoRows) {
		return false, dErr
	}

	nowNs := now.UTC().UnixNano()
	if _, err = tx.ExecContext(ctx, `
		INSERT INTO context_decisions_v2(decision_id, scope_id, snapshot_digest, policy_version, schema_version, batch_json, created_at_ns, updated_at_ns)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		batch.DecisionID, scopeID, batch.SnapshotDigest, batch.PolicyVersion, batch.SchemaVersion, string(batchRaw), nowNs, nowNs,
	); err != nil {
		return false, err
	}

	for i, sp := range specs {
		st := sp.InitialState
		if st == "" {
			st = contextelastic.EffectProposed
		}
		preRaw, mErr := json.Marshal(sp.Preconditions)
		if mErr != nil {
			return false, mErr
		}
		if _, err = tx.ExecContext(ctx, `
			INSERT INTO context_effect_outbox(decision_id, action_id, seq_order, scope_id, action_kind, subject_key, state, attempts, preconditions_json, reason, created_at_ns, updated_at_ns)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			batch.DecisionID, sp.Action.ActionID, i, scopeID, string(sp.Action.Kind), sp.SubjectKey, string(st), 0, string(preRaw), string(sp.Action.Reason), nowNs, nowNs,
		); err != nil {
			return false, err
		}
	}

	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// TransitionEffect advances an outbox row's EffectState atomically via Fari's
// monotonic CheckEffectTransition. Transitioning to EffectUnknown freezes the scope.
func (s *EffectOutboxStore) TransitionEffect(
	ctx context.Context,
	decisionID, actionID string,
	toState contextelastic.EffectState,
	receipt *contextelastic.EffectReceipt,
	reason string,
	now time.Time,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if receipt != nil {
		if err := receipt.Validate(); err != nil {
			return err
		}
	}
	if reason != "" {
		if err := contextelastic.ValidatePublicText("outbox.reason", reason); err != nil {
			return err
		}
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("turnloop/context: outbox store is closed")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if err = transitionEffectTx(ctx, tx, decisionID, actionID, toState, receipt, reason, now.UTC().UnixNano()); err != nil {
		return err
	}
	return tx.Commit()
}

func transitionEffectTx(
	ctx context.Context,
	tx *sql.Tx,
	decisionID, actionID string,
	toState contextelastic.EffectState,
	receipt *contextelastic.EffectReceipt,
	reason string,
	nowNs int64,
) error {
	var curStr, scopeID string
	var attempts int
	if err := tx.QueryRowContext(ctx, `
		SELECT state, scope_id, attempts FROM context_effect_outbox WHERE decision_id = ? AND action_id = ?`,
		decisionID, actionID,
	).Scan(&curStr, &scopeID, &attempts); err != nil {
		return err
	}
	curState := contextelastic.EffectState(curStr)
	if err := contextelastic.CheckEffectTransition(curState, toState); err != nil {
		return err
	}
	switch toState {
	case contextelastic.EffectEligible, contextelastic.EffectDispatched, contextelastic.EffectAcknowledged, contextelastic.EffectConfirmed:
		var quarReason string
		qErr := tx.QueryRowContext(ctx, `SELECT reason FROM context_scope_quarantine WHERE scope_id = ?`, scopeID).Scan(&quarReason)
		if qErr == nil {
			return fmt.Errorf("%w: %s", ErrScopeQuarantined, quarReason)
		}
		if qErr != nil && !errors.Is(qErr, sql.ErrNoRows) {
			return qErr
		}
	}
	if toState == contextelastic.EffectDispatched {
		attempts++
	}
	var receiptRaw string
	if receipt != nil {
		b, err := json.Marshal(receipt)
		if err != nil {
			return err
		}
		receiptRaw = string(b)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE context_effect_outbox
		SET state = ?, attempts = ?, receipt_json = CASE WHEN ? != '' THEN ? ELSE receipt_json END,
		    reason = CASE WHEN ? != '' THEN ? ELSE reason END, updated_at_ns = ?
		WHERE decision_id = ? AND action_id = ?`,
		string(toState), attempts, receiptRaw, receiptRaw, reason, reason, nowNs, decisionID, actionID,
	); err != nil {
		return err
	}
	if toState == contextelastic.EffectUnknown {
		qReason := reason
		if qReason == "" {
			qReason = string(contextelastic.ReasonAmbiguousOutcome)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO context_scope_quarantine(scope_id, reason, decision_id, action_id, quarantined_ns)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(scope_id) DO NOTHING`,
			scopeID, qReason, decisionID, actionID, nowNs,
		); err != nil {
			return err
		}
	}
	return nil
}

// IsScopeQuarantined reports whether scopeID has been frozen due to an unprovable/unknown effect.
func (s *EffectOutboxStore) IsScopeQuarantined(ctx context.Context, scopeID string) (bool, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, "", errors.New("turnloop/context: outbox store is closed")
	}
	var reason string
	err := s.db.QueryRowContext(ctx, `SELECT reason FROM context_scope_quarantine WHERE scope_id = ?`, scopeID).Scan(&reason)
	if errors.Is(err, sql.ErrNoRows) {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	return true, reason, nil
}

// Reconcile recovers pending/dispatched outbox entries after crash or ambiguous
// send: dispatched/acknowledged entries reconcile via probe (confirming or marking
// EffectUnknown + quarantining scope without blind retries), and proposed/eligible
// entries revalidate live preconditions (marking stale on revision drift).
func (s *EffectOutboxStore) Reconcile(ctx context.Context, scopeID string, live contextelastic.LiveContextState, probe EffectProbe) (ReconcileReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	now := live.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowNs := now.UTC().UnixNano()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ReconcileReport{}, errors.New("turnloop/context: outbox store is closed")
	}

	entries, err := s.listNonTerminalLocked(ctx, scopeID)
	if err != nil {
		return ReconcileReport{}, err
	}

	var report ReconcileReport
	for _, entry := range entries {
		switch entry.State {
		case contextelastic.EffectDispatched, contextelastic.EffectAcknowledged:
			var res EffectProbeResult
			if probe != nil {
				res, err = probe.ProbeEffect(ctx, entry)
				if err != nil {
					res = EffectProbeResult{Ambiguous: true, Reason: "probe_error"}
				}
			} else {
				res = EffectProbeResult{Ambiguous: true, Reason: "no_probe_available"}
			}

			tx, txErr := s.db.BeginTx(ctx, nil)
			if txErr != nil {
				return report, txErr
			}
			if res.Found && res.Confirmed && !res.Ambiguous {
				if err := transitionEffectTx(ctx, tx, entry.DecisionID, entry.ActionID, contextelastic.EffectConfirmed, res.Receipt, res.Reason, nowNs); err != nil {
					_ = tx.Rollback()
					return report, err
				}
				if err := tx.Commit(); err != nil {
					return report, err
				}
				entry.State = contextelastic.EffectConfirmed
				entry.Receipt = res.Receipt
				report.Confirmed = append(report.Confirmed, entry)
			} else {
				why := res.Reason
				if why == "" {
					why = string(contextelastic.ReasonAmbiguousOutcome)
				}
				if err := transitionEffectTx(ctx, tx, entry.DecisionID, entry.ActionID, contextelastic.EffectUnknown, res.Receipt, why, nowNs); err != nil {
					_ = tx.Rollback()
					return report, err
				}
				if err := tx.Commit(); err != nil {
					return report, err
				}
				entry.State = contextelastic.EffectUnknown
				entry.Reason = why
				report.Quarantined = append(report.Quarantined, entry)
			}

		case contextelastic.EffectProposed, contextelastic.EffectEligible:
			var quarReason string
			qErr := s.db.QueryRowContext(ctx, `SELECT reason FROM context_scope_quarantine WHERE scope_id = ?`, entry.ScopeID).Scan(&quarReason)
			if qErr == nil {
				continue
			}
			staleReason := checkOutboxPreconditions(entry.Preconditions, live)
			if staleReason != "" {
				tx, txErr := s.db.BeginTx(ctx, nil)
				if txErr != nil {
					return report, txErr
				}
				if err := transitionEffectTx(ctx, tx, entry.DecisionID, entry.ActionID, contextelastic.EffectStale, nil, staleReason, nowNs); err != nil {
					_ = tx.Rollback()
					return report, err
				}
				if err := tx.Commit(); err != nil {
					return report, err
				}
				entry.State = contextelastic.EffectStale
				entry.Reason = staleReason
				report.Stale = append(report.Stale, entry)
				continue
			}
			if entry.State == contextelastic.EffectProposed {
				tx, txErr := s.db.BeginTx(ctx, nil)
				if txErr != nil {
					return report, txErr
				}
				if err := transitionEffectTx(ctx, tx, entry.DecisionID, entry.ActionID, contextelastic.EffectEligible, nil, "preconditions_verified", nowNs); err != nil {
					_ = tx.Rollback()
					return report, err
				}
				if err := tx.Commit(); err != nil {
					return report, err
				}
				entry.State = contextelastic.EffectEligible
			}
			report.ReadyToDispatch = append(report.ReadyToDispatch, entry)
		}
	}
	return report, nil
}

// EntriesForDecision returns all ordered outbox rows for decisionID.
func (s *EffectOutboxStore) EntriesForDecision(ctx context.Context, decisionID string) ([]OutboxEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errors.New("turnloop/context: outbox store is closed")
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT decision_id, action_id, seq_order, scope_id, action_kind, subject_key, state, attempts,
		       preconditions_json, receipt_json, reason, error_note, created_at_ns, updated_at_ns
		FROM context_effect_outbox
		WHERE decision_id = ?
		ORDER BY seq_order ASC`, decisionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (s *EffectOutboxStore) listNonTerminalLocked(ctx context.Context, scopeID string) ([]OutboxEntry, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT decision_id, action_id, seq_order, scope_id, action_kind, subject_key, state, attempts,
		       preconditions_json, receipt_json, reason, error_note, created_at_ns, updated_at_ns
		FROM context_effect_outbox
		WHERE scope_id = ? AND state IN ('proposed', 'eligible', 'dispatched', 'acknowledged')
		ORDER BY CASE state WHEN 'dispatched' THEN 0 WHEN 'acknowledged' THEN 1 WHEN 'eligible' THEN 2 ELSE 3 END,
		         seq_order ASC, created_at_ns ASC`, scopeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func scanOutboxRows(rows *sql.Rows) ([]OutboxEntry, error) {
	var out []OutboxEntry
	for rows.Next() {
		var e OutboxEntry
		var stateStr, kindStr, preRaw, recRaw string
		var createdNs, updatedNs int64
		if err := rows.Scan(
			&e.DecisionID, &e.ActionID, &e.SeqOrder, &e.ScopeID, &kindStr, &e.SubjectKey,
			&stateStr, &e.Attempts, &preRaw, &recRaw, &e.Reason, &e.ErrorNote, &createdNs, &updatedNs,
		); err != nil {
			return nil, err
		}
		e.ActionKind = ActionKindV2(kindStr)
		e.State = contextelastic.EffectState(stateStr)
		e.CreatedAt = time.Unix(0, createdNs).UTC()
		e.UpdatedAt = time.Unix(0, updatedNs).UTC()
		if preRaw != "" {
			if err := json.Unmarshal([]byte(preRaw), &e.Preconditions); err != nil {
				return nil, err
			}
		}
		if recRaw != "" {
			var rec contextelastic.EffectReceipt
			if err := json.Unmarshal([]byte(recRaw), &rec); err != nil {
				return nil, err
			}
			e.Receipt = &rec
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func checkOutboxPreconditions(pre ActionPreconditionsV2, live contextelastic.LiveContextState) string {
	if pre.ExpectedPlanHead != "" && pre.ExpectedPlanHead != live.PlanHead {
		return string(contract.ReasonStalePlanHead)
	}
	if pre.ExpectedTaskGen > 0 && pre.ExpectedTaskGen != live.TaskGeneration {
		return string(contract.ReasonStaleLeaseGeneration)
	}
	if pre.ExpectedWorkingSetRev > 0 && pre.ExpectedWorkingSetRev != live.WorkingSetRevision {
		return "stale_working_set_rev"
	}
	if pre.ExpectedBudgetRev > 0 && pre.ExpectedBudgetRev != live.BudgetRevision {
		return "stale_budget_rev"
	}
	if pre.RequiresNonStreaming && live.Streaming {
		return string(contextelastic.ReasonStreamingActive)
	}
	if pre.RequiresCompleteToolGroups && live.IncompleteGroup {
		return string(contextelastic.ReasonUnsafeBoundary)
	}
	if pre.RequiresIdleBoundary && !live.AtIdleBoundary {
		return string(contextelastic.ReasonUnsafeBoundary)
	}
	if pre.RequiresLeaseStopped && !live.CleanLease {
		return string(contextelastic.ReasonUnsafeBoundary)
	}
	// Note: ExpectedDemandRev, ExpectedWorkforceRev, and ExpectedPoolRev live on
	// contract.LiveRevisionState and are enforced at the v1/swarm actuator boundary
	// via contract.CheckActionPreconditions rather than LiveContextState.
	return ""
}
