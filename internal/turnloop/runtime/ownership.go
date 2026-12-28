package runtime

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// N03 durable ownership sentinel errors.
var (
	ErrAssignmentConflict      = errors.New("turnloop/runtime: execution assignment conflict")
	ErrOwnershipConflict       = errors.New("turnloop/runtime: execution ownership conflict")
	ErrMappingConflict         = errors.New("turnloop/runtime: action operation mapping conflict")
	ErrClaimLost               = errors.New("turnloop/runtime: conditional action claim lost")
	ErrMalformedCandidateState = errors.New("turnloop/runtime: malformed or incomplete candidate ownership state")
)

// ExecutionOwnerPath identifies the immutable execution path bound to a trigger
// tuple (swarm_id, trigger_source, trigger_event_id).
type ExecutionOwnerPath string

const (
	OwnerPathLegacy    ExecutionOwnerPath = "legacy"
	OwnerPathCandidate ExecutionOwnerPath = "candidate"
)

// Valid reports whether p is a recognized execution owner path.
func (p ExecutionOwnerPath) Valid() bool {
	return p == OwnerPathLegacy || p == OwnerPathCandidate
}

// ActionMappingState tracks linked accounting state for one admitted
// (decision_id, action_id) -> mater_op_id mapping. action_outbox remains the
// sole authoritative dispatch queue.
type ActionMappingState string

const (
	MappingAdmitted ActionMappingState = "admitted"
	MappingSending  ActionMappingState = "sending"
	MappingApplied  ActionMappingState = "applied"
	MappingRejected ActionMappingState = "rejected"
	MappingStale    ActionMappingState = "stale"
	MappingUnknown  ActionMappingState = "unknown"
	MappingHeld     ActionMappingState = "held"
)

// Candidate-owned open statuses are deliberately disjoint from legacy open
// statuses ('pending', 'dispatched', 'stale_pending_rebase') so an older binary
// that ignores execution_assignments never sees open candidate work.
const (
	DecisionCandidateCommitted          DecisionStatus     = "candidate_committed"
	DecisionCandidateStalePendingRebase DecisionStatus     = "candidate_stale_pending_rebase"
	OutboxCandidatePending              OutboxActionStatus = "candidate_pending"
	OutboxCandidateSending              OutboxActionStatus = "candidate_sending"
)

const (
	ownershipMigrationVersion = 1
	ownershipMigrationName    = "n03_durable_ownership"
)

const ownershipMigrationSQL = `
CREATE TABLE IF NOT EXISTS turnloop_schema_migrations (
	version       INTEGER PRIMARY KEY,
	name          TEXT NOT NULL,
	applied_at_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS execution_assignments (
	swarm_id                TEXT NOT NULL,
	trigger_source          TEXT NOT NULL,
	trigger_event_id        TEXT NOT NULL,
	request_digest          TEXT NOT NULL,
	graph_pin               TEXT NOT NULL,
	profile_pin             TEXT NOT NULL,
	owner_path              TEXT NOT NULL CHECK (owner_path IN ('legacy', 'candidate')),
	owner_epoch             INTEGER NOT NULL CHECK (owner_epoch >= 1),
	logical_parent_event_id TEXT NOT NULL DEFAULT '',
	created_at_ns           INTEGER NOT NULL,
	PRIMARY KEY (swarm_id, trigger_source, trigger_event_id)
);

CREATE TRIGGER IF NOT EXISTS trg_execution_assignments_immutable
BEFORE UPDATE ON execution_assignments
BEGIN
	SELECT RAISE(ABORT, 'execution_assignments rows are immutable');
END;

CREATE INDEX IF NOT EXISTS idx_exec_assign_parent
	ON execution_assignments(swarm_id, trigger_source, logical_parent_event_id);

CREATE TABLE IF NOT EXISTS action_operation_mappings (
	decision_id     TEXT NOT NULL,
	action_id       TEXT NOT NULL,
	swarm_id        TEXT NOT NULL,
	mater_op_id     TEXT NOT NULL UNIQUE,
	slot            TEXT NOT NULL,
	binding_digest  TEXT NOT NULL,
	task_generation INTEGER NOT NULL DEFAULT 0,
	conflict_key    TEXT NOT NULL,
	state           TEXT NOT NULL,
	reservation_id  TEXT NOT NULL DEFAULT '',
	owner_path      TEXT NOT NULL CHECK (owner_path IN ('legacy', 'candidate')),
	owner_epoch     INTEGER NOT NULL CHECK (owner_epoch >= 1),
	claimant_id     TEXT NOT NULL DEFAULT '',
	attempt_count   INTEGER NOT NULL DEFAULT 0,
	created_at_ns   INTEGER NOT NULL,
	updated_at_ns   INTEGER NOT NULL,
	PRIMARY KEY (decision_id, action_id),
	FOREIGN KEY (decision_id, action_id) REFERENCES action_outbox(decision_id, action_id)
);

CREATE INDEX IF NOT EXISTS idx_action_op_map_swarm_conflict
	ON action_operation_mappings(swarm_id, conflict_key, state);
`

// OwnershipConfig configures durable execution ownership and rollback drain
// behavior on Service. When nil (default), Service runs in legacy mode with no
// enabled candidate writer.
type OwnershipConfig struct {
	// OwnerPath selects the execution owner path for newly admitted triggers.
	// Defaults to OwnerPathLegacy. OwnerPathCandidate requires explicit
	// AllowedCandidateScopes and fails closed on any pre-existing legacy scope.
	OwnerPath ExecutionOwnerPath

	// OwnerEpoch is the monotonic ownership fence (>= 1, defaults to 1).
	OwnerEpoch uint64

	// ClaimantID identifies this process/worker instance in conditional claims.
	ClaimantID string

	// GraphPin pins the graph/policy digest bound to new assignments.
	GraphPin string

	// ProfilePin pins the profile/vocabulary digest bound to new assignments.
	ProfilePin string

	// CandidateDrainOnly enables the rollback drain mode: new triggers are
	// admitted strictly on OwnerPathLegacy while DrainCandidateOutbox can
	// reconcile and drain pre-existing candidate-owned rows under their original
	// assignment without starting a second writer.
	CandidateDrainOnly bool

	// AllowedCandidateScopes explicitly enumerates swarm IDs permitted to admit
	// candidate-owned triggers in isolated local drills/tests. Empty list
	// refuses all candidate admissions (no mode silently claims an existing scope).
	AllowedCandidateScopes []string

	// LocalReview configures opt-in N04 single-independent-local-review
	// execution. Nil or Enabled=false preserves legacy execution unchanged.
	LocalReview *LocalReviewConfig
}

// ExecutionAssignment is the immutable durable ownership record keyed by
// (swarm_id, trigger_source, trigger_event_id).
type ExecutionAssignment struct {
	SwarmID              string               `json:"swarm_id"`
	TriggerSource        contract.EventSource `json:"trigger_source"`
	TriggerEventID       string               `json:"trigger_event_id"`
	RequestDigest        string               `json:"request_digest"`
	GraphPin             string               `json:"graph_pin"`
	ProfilePin           string               `json:"profile_pin"`
	OwnerPath            ExecutionOwnerPath   `json:"owner_path"`
	OwnerEpoch           uint64               `json:"owner_epoch"`
	LogicalParentEventID string               `json:"logical_parent_event_id,omitempty"`
	CreatedAtUTC         time.Time            `json:"created_at_utc"`
}

// Validate checks that all required immutable assignment fields are present.
func (a ExecutionAssignment) Validate() error {
	if strings.TrimSpace(a.SwarmID) == "" {
		return fmt.Errorf("%w: swarm_id is required", ErrMalformedCandidateState)
	}
	if strings.TrimSpace(string(a.TriggerSource)) == "" {
		return fmt.Errorf("%w: trigger_source is required", ErrMalformedCandidateState)
	}
	if strings.TrimSpace(a.TriggerEventID) == "" {
		return fmt.Errorf("%w: trigger_event_id is required", ErrMalformedCandidateState)
	}
	if strings.TrimSpace(a.RequestDigest) == "" {
		return fmt.Errorf("%w: request_digest is required", ErrMalformedCandidateState)
	}
	if strings.TrimSpace(a.GraphPin) == "" {
		return fmt.Errorf("%w: graph_pin is required", ErrMalformedCandidateState)
	}
	if strings.TrimSpace(a.ProfilePin) == "" {
		return fmt.Errorf("%w: profile_pin is required", ErrMalformedCandidateState)
	}
	if !a.OwnerPath.Valid() {
		return fmt.Errorf("%w: invalid owner_path %q", ErrMalformedCandidateState, a.OwnerPath)
	}
	if a.OwnerEpoch == 0 {
		return fmt.Errorf("%w: owner_epoch must be >= 1", ErrMalformedCandidateState)
	}
	return nil
}

// ActionOperationMapping records linked identity and accounting for one
// admitted (decision_id, action_id). It is never a second dispatch queue.
type ActionOperationMapping struct {
	DecisionID     string             `json:"decision_id"`
	ActionID       string             `json:"action_id"`
	SwarmID        string             `json:"swarm_id"`
	MaterOpID      string             `json:"mater_op_id"`
	Slot           string             `json:"slot"`
	BindingDigest  string             `json:"binding_digest"`
	TaskGeneration uint64             `json:"task_generation"`
	ConflictKey    string             `json:"conflict_key"`
	State          ActionMappingState `json:"state"`
	ReservationID  string             `json:"reservation_id,omitempty"`
	OwnerPath      ExecutionOwnerPath `json:"owner_path"`
	OwnerEpoch     uint64             `json:"owner_epoch"`
	ClaimantID     string             `json:"claimant_id,omitempty"`
	AttemptCount   int                `json:"attempt_count"`
	CreatedAtUTC   time.Time          `json:"created_at_utc"`
	UpdatedAtUTC   time.Time          `json:"updated_at_utc"`
}

// Validate checks that all required linked mapping fields are present.
func (m ActionOperationMapping) Validate() error {
	if strings.TrimSpace(m.DecisionID) == "" || strings.TrimSpace(m.ActionID) == "" || strings.TrimSpace(m.SwarmID) == "" {
		return fmt.Errorf("%w: decision_id, action_id, and swarm_id are required", ErrMalformedCandidateState)
	}
	if strings.TrimSpace(m.MaterOpID) == "" || strings.TrimSpace(m.Slot) == "" ||
		strings.TrimSpace(m.BindingDigest) == "" || strings.TrimSpace(m.ConflictKey) == "" {
		return fmt.Errorf("%w: mater_op_id, slot, binding_digest, and conflict_key are required", ErrMalformedCandidateState)
	}
	if !m.OwnerPath.Valid() || m.OwnerEpoch == 0 {
		return fmt.Errorf("%w: valid owner_path and owner_epoch >= 1 are required", ErrMalformedCandidateState)
	}
	return nil
}

// ActionClaimRequest carries the conditional claim fence for an ordinary
// first-time claim from pending/candidate_pending -> dispatched/candidate_sending.
type ActionClaimRequest struct {
	DecisionID            string
	ActionID              string
	OwnerPath             ExecutionOwnerPath
	OwnerEpoch            uint64
	ClaimantID            string
	ReservationID         string
	ExpectedBindingDigest string
	Lease                 *ActionDispatchLease
	NowUTC                time.Time
}

// ActionReclaimRequest carries the separately fenced reconciliation reclaim
// inputs required to take over an already-dispatched/sending action ONLY when
// the caller holds the exclusive ActionDispatchLease (proving no live sender
// exists across connections or processes) AND holds an unforgeable
// ReceiverAbsenceProof from an authoritative receiver-side lookup.
type ActionReclaimRequest struct {
	DecisionID            string
	ActionID              string
	OwnerPath             ExecutionOwnerPath
	OwnerEpoch            uint64
	ClaimantID            string
	ReservationID         string
	ExpectedBindingDigest string
	PriorReservationID    string
	PriorAttempts         int
	Lease                 *ActionDispatchLease
	AbsenceProof          ReceiverAbsenceProof
	NowUTC                time.Time
}

// ActionClaimReceipt is returned to the single winning claimant that persisted
// the sending mark and reservation.
type ActionClaimReceipt struct {
	DecisionID    string
	ActionID      string
	MaterOpID     string
	ReservationID string
	ClaimantID    string
	OwnerPath     ExecutionOwnerPath
	OwnerEpoch    uint64
	Attempts      int
}

func computeCanonicalDigest(label string, v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("%w: marshal %s for digest: %v", ErrMalformedCandidateState, label, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// ComputeTriggerRequestDigest computes a deterministic SHA-256 hex digest over
// the full logical TurnEvent payload, zeroing ONLY the three genuinely volatile
// process/restart metadata fields (SessionIncarnation, ObservedAt, BootElapsed)
// so legitimate cross-restart replays match their durable assignment while any
// altered semantic field (CorrectionOfEventID, Progress, EvidenceRefs,
// MissingHook, CoverageGapReason, Cogito, LogicalTurnID, Phase, etc.) fails
// closed. Serialization errors fail closed instead of hashing empty bytes.
func ComputeTriggerRequestDigest(ev contract.TurnEvent) (string, error) {
	canonical := ev
	canonical.SessionIncarnation = ""
	canonical.ObservedAt = time.Time{}
	canonical.BootElapsed = 0
	return computeCanonicalDigest("trigger request", canonical)
}

// ComputeActionBindingDigest computes a deterministic SHA-256 hex digest over
// the full immutable Action payload bound to (swarmID, decisionID), including
// ActionID, Kind, Dimension, Subject, AuthorityMode, Preconditions,
// DependsOnActions, Reason, EvidenceRefs, and Params. Serialization errors fail
// closed instead of hashing empty bytes.
func ComputeActionBindingDigest(swarmID, decisionID string, action contract.Action) (string, error) {
	payload := struct {
		SwarmID    string          `json:"swarm_id"`
		DecisionID string          `json:"decision_id"`
		Action     contract.Action `json:"action"`
	}{
		SwarmID:    swarmID,
		DecisionID: decisionID,
		Action:     action,
	}
	return computeCanonicalDigest("action binding", payload)
}

// DeriveMaterOperationID derives the deterministic unique Mater operation ID
// for (swarmID, decisionID, actionID).
func DeriveMaterOperationID(swarmID, decisionID, actionID string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(swarmID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(decisionID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(actionID))
	return "materop:" + hex.EncodeToString(h.Sum(nil))[:32]
}

// DeriveActionSlot returns a deterministic bounded slot identifier for action.
func DeriveActionSlot(action contract.Action) string {
	target := action.Subject.TaskName
	if target == "" {
		target = action.Subject.MemberName
	}
	if target == "" {
		target = action.Subject.GroupID
	}
	if target == "" {
		target = "swarm"
	}
	return fmt.Sprintf("%s:%s", action.Kind, target)
}

// DeriveActionConflictKey returns the deterministic conflict fence key for
// action within swarmID.
func DeriveActionConflictKey(swarmID string, action contract.Action) string {
	return fmt.Sprintf("%s:%s", swarmID, DeriveActionSlot(action))
}

// DeriveActionTaskGeneration extracts the bound task generation for action.
func DeriveActionTaskGeneration(snap contract.DecisionSnapshot, action contract.Action) uint64 {
	if action.Subject.TaskName != "" {
		if gen, ok := snap.TaskGenerations[action.Subject.TaskName]; ok && gen > 0 {
			return gen
		}
	}
	if len(action.Params.ReviewTaskNames) > 0 {
		t := action.Params.ReviewTaskNames[0]
		if gen, ok := snap.TaskGenerations[t]; ok && gen > 0 {
			return gen
		}
	}
	return 0
}

// applyOwnershipMigration applies the single additive WAL schema migration
// atomically inside one transaction. An optional beforeCommit hook supports
// deterministic interrupted-migration tests.
func applyOwnershipMigration(ctx context.Context, db *sql.DB, nowUTC time.Time, beforeCommit func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return wrapStorageErr("begin ownership migration tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	if _, err := tx.ExecContext(ctx, ownershipMigrationSQL); err != nil {
		return wrapStorageErr("exec ownership migration DDL", err)
	}
	if _, err := tx.ExecContext(ctx, localReviewSchemaSQL); err != nil {
		return wrapStorageErr("exec local review migration DDL", err)
	}
	var existing int
	err = tx.QueryRowContext(ctx, `SELECT version FROM turnloop_schema_migrations WHERE version = ?`, ownershipMigrationVersion).Scan(&existing)
	if errors.Is(err, sql.ErrNoRows) {
		if _, err := tx.ExecContext(ctx, `
INSERT INTO turnloop_schema_migrations (version, name, applied_at_ns)
VALUES (?, ?, ?)`, ownershipMigrationVersion, ownershipMigrationName, nowUTC.UTC().UnixNano()); err != nil {
			return wrapStorageErr("record ownership migration", err)
		}
	} else if err != nil {
		return wrapStorageErr("check ownership migration version", err)
	}

	if beforeCommit != nil {
		if err := beforeCommit(tx); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return wrapStorageErr("commit ownership migration tx", err)
	}
	tx = nil
	return nil
}

// OpenOutboxStoreWithMigrationHook opens OutboxStore and invokes beforeCommit
// inside the ownership migration transaction before commit (for interrupted
// migration tests).
func OpenOutboxStoreWithMigrationHook(ctx context.Context, dbPath string, beforeCommit func(*sql.Tx) error) (*OutboxStore, error) {
	return openOutboxStoreInternal(ctx, dbPath, beforeCommit)
}

// OwnershipSchemaVersion returns the highest applied ownership migration version.
func (s *OutboxStore) OwnershipSchemaVersion(ctx context.Context) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrServiceClosed
	}
	var v int
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM turnloop_schema_migrations`).Scan(&v); err != nil {
		return 0, wrapStorageErr("query ownership schema version", err)
	}
	return v, nil
}

// EnsureExecutionAssignment enforces one immutable execution assignment for
// (swarm_id, trigger_source, trigger_event_id) before acknowledging new work.
// A retry must match the original request_digest and owner_path; mismatches
// fail closed with ErrAssignmentConflict / ErrOwnershipConflict.
func (s *OutboxStore) EnsureExecutionAssignment(ctx context.Context, req ExecutionAssignment) (ExecutionAssignment, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := req.Validate(); err != nil {
		return ExecutionAssignment{}, false, err
	}
	if req.CreatedAtUTC.IsZero() {
		req.CreatedAtUTC = time.Now().UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ExecutionAssignment{}, false, ErrServiceClosed
	}
	if req.OwnerPath == OwnerPathCandidate && !s.osLeaseSupported {
		return ExecutionAssignment{}, false, fmt.Errorf("%w: candidate execution assignment requires native OS advisory dispatch lease support", ErrStorageFailure)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ExecutionAssignment{}, false, wrapStorageErr("begin ensure assignment tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	assigned, created, err := ensureExecutionAssignmentTx(ctx, tx, req)
	if err != nil {
		return ExecutionAssignment{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return ExecutionAssignment{}, false, wrapStorageErr("commit ensure assignment tx", err)
	}
	tx = nil
	return assigned, created, nil
}

func ensureExecutionAssignmentTx(ctx context.Context, tx *sql.Tx, req ExecutionAssignment) (ExecutionAssignment, bool, error) {
	existing, found, err := lookupExecutionAssignmentTx(ctx, tx, req.SwarmID, req.TriggerSource, req.TriggerEventID)
	if err != nil {
		return ExecutionAssignment{}, false, err
	}
	if found {
		if existing.RequestDigest != req.RequestDigest {
			return existing, false, fmt.Errorf("%w: trigger (%s, %s, %s) request_digest mismatch (have %s, got %s)",
				ErrAssignmentConflict, req.SwarmID, req.TriggerSource, req.TriggerEventID, existing.RequestDigest, req.RequestDigest)
		}
		if existing.OwnerPath != req.OwnerPath {
			return existing, false, fmt.Errorf("%w: trigger (%s, %s, %s) already owned by %s (requested %s)",
				ErrOwnershipConflict, req.SwarmID, req.TriggerSource, req.TriggerEventID, existing.OwnerPath, req.OwnerPath)
		}
		if existing.GraphPin != req.GraphPin || existing.ProfilePin != req.ProfilePin {
			return existing, false, fmt.Errorf("%w: trigger (%s, %s, %s) pin mismatch",
				ErrAssignmentConflict, req.SwarmID, req.TriggerSource, req.TriggerEventID)
		}
		if existing.OwnerEpoch != req.OwnerEpoch {
			return existing, false, fmt.Errorf("%w: trigger (%s, %s, %s) owner_epoch mismatch (have %d, got %d)",
				ErrAssignmentConflict, req.SwarmID, req.TriggerSource, req.TriggerEventID, existing.OwnerEpoch, req.OwnerEpoch)
		}
		if existing.LogicalParentEventID != req.LogicalParentEventID {
			return existing, false, fmt.Errorf("%w: trigger (%s, %s, %s) logical_parent mismatch (have %q, got %q)",
				ErrAssignmentConflict, req.SwarmID, req.TriggerSource, req.TriggerEventID, existing.LogicalParentEventID, req.LogicalParentEventID)
		}
		return existing, false, nil
	}

	// Existing triggers in decisions without an assignment row remain historical legacy.
	var legacyDecisionID string
	decErr := tx.QueryRowContext(ctx, `
SELECT decision_id FROM decisions
WHERE swarm_id = ? AND trigger_source = ? AND trigger_event_id = ?`,
		req.SwarmID, string(req.TriggerSource), req.TriggerEventID).Scan(&legacyDecisionID)
	if decErr == nil {
		if req.OwnerPath == OwnerPathCandidate {
			return ExecutionAssignment{}, false, fmt.Errorf("%w: historical legacy trigger (%s, %s, %s) cannot be claimed by candidate",
				ErrOwnershipConflict, req.SwarmID, req.TriggerSource, req.TriggerEventID)
		}
		// Historical legacy trigger without assignment stays legacy without rewriting history.
		return ExecutionAssignment{
			SwarmID:        req.SwarmID,
			TriggerSource:  req.TriggerSource,
			TriggerEventID: req.TriggerEventID,
			RequestDigest:  req.RequestDigest,
			GraphPin:       req.GraphPin,
			ProfilePin:     req.ProfilePin,
			OwnerPath:      OwnerPathLegacy,
			OwnerEpoch:     1,
			CreatedAtUTC:   req.CreatedAtUTC,
		}, false, nil
	} else if !errors.Is(decErr, sql.ErrNoRows) {
		return ExecutionAssignment{}, false, wrapStorageErr("check historical legacy decision", decErr)
	}

	// Never silently claim a real existing legacy scope for candidate execution.
	if req.OwnerPath == OwnerPathCandidate && req.LogicalParentEventID == "" {
		var cutoverSeq sql.NullInt64
		if err := tx.QueryRowContext(ctx, `SELECT cutover_decision_seq FROM turnloop_local_review_cutover WHERE id = 1`).Scan(&cutoverSeq); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return ExecutionAssignment{}, false, wrapStorageErr("query local review cutover in assignment", err)
		}
		if !cutoverSeq.Valid {
			var legacyCount int
			if err := tx.QueryRowContext(ctx, `
SELECT COUNT(1) FROM decisions d
LEFT JOIN execution_assignments ea
	ON ea.swarm_id = d.swarm_id AND ea.trigger_source = d.trigger_source AND ea.trigger_event_id = d.trigger_event_id
WHERE d.swarm_id = ? AND (ea.owner_path IS NULL OR ea.owner_path = 'legacy')`,
				req.SwarmID).Scan(&legacyCount); err != nil {
				return ExecutionAssignment{}, false, wrapStorageErr("check existing legacy scope", err)
			}
			if legacyCount > 0 {
				return ExecutionAssignment{}, false, fmt.Errorf("%w: swarm %s already has %d legacy decisions; candidate cannot silently claim existing scope",
					ErrOwnershipConflict, req.SwarmID, legacyCount)
			}
		} else {
			var blockedCount int
			if err := tx.QueryRowContext(ctx, `
SELECT COUNT(1) FROM decisions d
LEFT JOIN execution_assignments ea
	ON ea.swarm_id = d.swarm_id AND ea.trigger_source = d.trigger_source AND ea.trigger_event_id = d.trigger_event_id
WHERE d.swarm_id = ?
  AND (ea.owner_path IS NULL OR ea.owner_path = 'legacy')
  AND (
    d.seq_order <= ?
    OR d.status IN ('committed', 'stale_pending_rebase')
    OR EXISTS (
      SELECT 1 FROM action_outbox a
      WHERE a.decision_id = d.decision_id AND a.action_json LIKE '%"kind":"start_verification"%'
    )
  )`,
				req.SwarmID, cutoverSeq.Int64).Scan(&blockedCount); err != nil {
				return ExecutionAssignment{}, false, wrapStorageErr("check pre-cutover or conflicting legacy scope", err)
			}
			if blockedCount > 0 {
				return ExecutionAssignment{}, false, fmt.Errorf("%w: swarm %s has %d pre-cutover/open/verification legacy decisions; candidate cannot claim existing legacy scope",
					ErrOwnershipConflict, req.SwarmID, blockedCount)
			}
		}
	}

	ts := req.CreatedAtUTC.UTC().UnixNano()
	if _, err := tx.ExecContext(ctx, `
INSERT INTO execution_assignments (
	swarm_id, trigger_source, trigger_event_id, request_digest,
	graph_pin, profile_pin, owner_path, owner_epoch,
	logical_parent_event_id, created_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		req.SwarmID,
		string(req.TriggerSource),
		req.TriggerEventID,
		req.RequestDigest,
		req.GraphPin,
		req.ProfilePin,
		string(req.OwnerPath),
		int64(req.OwnerEpoch),
		req.LogicalParentEventID,
		ts,
	); err != nil {
		return ExecutionAssignment{}, false, wrapStorageErr("insert execution assignment", err)
	}
	req.CreatedAtUTC = time.Unix(0, ts).UTC()
	return req, true, nil
}

// LookupExecutionAssignment looks up the durable assignment for the exact
// trigger tuple (swarm_id, trigger_source, trigger_event_id).
func (s *OutboxStore) LookupExecutionAssignment(ctx context.Context, swarmID string, source contract.EventSource, triggerEventID string) (ExecutionAssignment, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ExecutionAssignment{}, false, ErrServiceClosed
	}
	row := s.db.QueryRowContext(ctx, `
SELECT swarm_id, trigger_source, trigger_event_id, request_digest,
	graph_pin, profile_pin, owner_path, owner_epoch,
	logical_parent_event_id, created_at_ns
FROM execution_assignments
WHERE swarm_id = ? AND trigger_source = ? AND trigger_event_id = ?`,
		swarmID, string(source), triggerEventID)
	rec, err := scanExecutionAssignment(row)
	if errors.Is(err, sql.ErrNoRows) {
		return ExecutionAssignment{}, false, nil
	}
	if err != nil {
		return ExecutionAssignment{}, false, wrapStorageErr("lookup execution assignment", err)
	}
	return rec, true, nil
}

func lookupExecutionAssignmentTx(ctx context.Context, tx *sql.Tx, swarmID string, source contract.EventSource, triggerEventID string) (ExecutionAssignment, bool, error) {
	row := tx.QueryRowContext(ctx, `
SELECT swarm_id, trigger_source, trigger_event_id, request_digest,
	graph_pin, profile_pin, owner_path, owner_epoch,
	logical_parent_event_id, created_at_ns
FROM execution_assignments
WHERE swarm_id = ? AND trigger_source = ? AND trigger_event_id = ?`,
		swarmID, string(source), triggerEventID)
	rec, err := scanExecutionAssignment(row)
	if errors.Is(err, sql.ErrNoRows) {
		return ExecutionAssignment{}, false, nil
	}
	if err != nil {
		return ExecutionAssignment{}, false, wrapStorageErr("lookup execution assignment tx", err)
	}
	return rec, true, nil
}

func scanExecutionAssignment(row rowScanner) (ExecutionAssignment, error) {
	var (
		rec       ExecutionAssignment
		src       string
		owner     string
		epoch     int64
		createdNs int64
	)
	if err := row.Scan(
		&rec.SwarmID, &src, &rec.TriggerEventID, &rec.RequestDigest,
		&rec.GraphPin, &rec.ProfilePin, &owner, &epoch,
		&rec.LogicalParentEventID, &createdNs,
	); err != nil {
		return ExecutionAssignment{}, err
	}
	rec.TriggerSource = contract.EventSource(src)
	rec.OwnerPath = ExecutionOwnerPath(owner)
	if epoch > 0 {
		rec.OwnerEpoch = uint64(epoch)
	}
	rec.CreatedAtUTC = time.Unix(0, createdNs).UTC()
	return rec, nil
}

// LoadActionOperationMapping loads the linked identity and accounting mapping
// for (decisionID, actionID).
func (s *OutboxStore) LoadActionOperationMapping(ctx context.Context, decisionID, actionID string) (ActionOperationMapping, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ActionOperationMapping{}, false, ErrServiceClosed
	}
	return loadActionOperationMappingQuery(ctx, s.db, decisionID, actionID)
}

func loadActionOperationMappingQuery(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, decisionID, actionID string) (ActionOperationMapping, bool, error) {
	row := q.QueryRowContext(ctx, `
SELECT decision_id, action_id, swarm_id, mater_op_id, slot,
	binding_digest, task_generation, conflict_key, state,
	reservation_id, owner_path, owner_epoch, claimant_id,
	attempt_count, created_at_ns, updated_at_ns
FROM action_operation_mappings
WHERE decision_id = ? AND action_id = ?`, decisionID, actionID)
	var (
		m         ActionOperationMapping
		taskGen   int64
		state     string
		owner     string
		epoch     int64
		createdNs int64
		updatedNs int64
	)
	if err := row.Scan(
		&m.DecisionID, &m.ActionID, &m.SwarmID, &m.MaterOpID, &m.Slot,
		&m.BindingDigest, &taskGen, &m.ConflictKey, &state,
		&m.ReservationID, &owner, &epoch, &m.ClaimantID,
		&m.AttemptCount, &createdNs, &updatedNs,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ActionOperationMapping{}, false, nil
		}
		return ActionOperationMapping{}, false, wrapStorageErr("load action operation mapping", err)
	}
	if taskGen > 0 {
		m.TaskGeneration = uint64(taskGen)
	}
	m.State = ActionMappingState(state)
	m.OwnerPath = ExecutionOwnerPath(owner)
	if epoch > 0 {
		m.OwnerEpoch = uint64(epoch)
	}
	m.CreatedAtUTC = time.Unix(0, createdNs).UTC()
	m.UpdatedAtUTC = time.Unix(0, updatedNs).UTC()
	return m, true, nil
}

// RegisterActionOperationMapping inserts a single immutable mapping for
// (decision_id, action_id), refusing any second mapping or mismatched body.
func (s *OutboxStore) RegisterActionOperationMapping(ctx context.Context, m ActionOperationMapping) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := m.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrServiceClosed
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return wrapStorageErr("begin register mapping tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()
	if err := insertActionOperationMappingTx(ctx, tx, m); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return wrapStorageErr("commit register mapping tx", err)
	}
	tx = nil
	return nil
}

func insertActionOperationMappingTx(ctx context.Context, tx *sql.Tx, m ActionOperationMapping) error {
	if err := m.Validate(); err != nil {
		return err
	}
	existing, found, err := loadActionOperationMappingQuery(ctx, tx, m.DecisionID, m.ActionID)
	if err != nil {
		return err
	}
	if found {
		if existing.MaterOpID != m.MaterOpID || existing.BindingDigest != m.BindingDigest ||
			existing.Slot != m.Slot || existing.ConflictKey != m.ConflictKey ||
			existing.OwnerPath != m.OwnerPath || existing.OwnerEpoch != m.OwnerEpoch {
			return fmt.Errorf("%w: (%s, %s) already mapped to %s (digest %s)",
				ErrMappingConflict, m.DecisionID, m.ActionID, existing.MaterOpID, existing.BindingDigest)
		}
		return fmt.Errorf("%w: duplicate mapping registration for (%s, %s)", ErrMappingConflict, m.DecisionID, m.ActionID)
	}
	if m.State == "" {
		m.State = MappingAdmitted
	}
	createdNs := m.CreatedAtUTC.UTC().UnixNano()
	updatedNs := m.UpdatedAtUTC.UTC().UnixNano()
	if m.CreatedAtUTC.IsZero() {
		createdNs = time.Now().UTC().UnixNano()
	}
	if m.UpdatedAtUTC.IsZero() {
		updatedNs = createdNs
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO action_operation_mappings (
	decision_id, action_id, swarm_id, mater_op_id, slot,
	binding_digest, task_generation, conflict_key, state,
	reservation_id, owner_path, owner_epoch, claimant_id,
	attempt_count, created_at_ns, updated_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.DecisionID, m.ActionID, m.SwarmID, m.MaterOpID, m.Slot,
		m.BindingDigest, int64(m.TaskGeneration), m.ConflictKey, string(m.State),
		m.ReservationID, string(m.OwnerPath), int64(m.OwnerEpoch), m.ClaimantID,
		m.AttemptCount, createdNs, updatedNs,
	); err != nil {
		if code, ok := sqlitePrimaryCode(err); ok && code == sqliteCodeConstraint {
			return fmt.Errorf("%w: insert mapping (%s, %s): %v", ErrMappingConflict, m.DecisionID, m.ActionID, err)
		}
		return wrapStorageErr("insert action operation mapping", err)
	}
	return nil
}

// ClaimActionForDispatch performs an atomic conditional claim on state,
// ownership, epoch fence, binding digest, and conflict key. Exactly one winner
// persists the sending mark and reservation across concurrent SQLite connections.
func (s *OutboxStore) ClaimActionForDispatch(ctx context.Context, req ActionClaimRequest) (ActionClaimReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !req.OwnerPath.Valid() || req.OwnerEpoch == 0 {
		return ActionClaimReceipt{}, fmt.Errorf("%w: owner_path and owner_epoch >= 1 are required", ErrMalformedCandidateState)
	}
	if strings.TrimSpace(req.ClaimantID) == "" {
		req.ClaimantID = "local-worker"
	}
	if strings.TrimSpace(req.ReservationID) == "" {
		req.ReservationID = fmt.Sprintf("res:%s:%s:%s:%d", req.DecisionID, req.ActionID, req.ClaimantID, req.NowUTC.UTC().UnixNano())
	}
	ts := req.NowUTC.UTC().UnixNano()
	if req.NowUTC.IsZero() {
		ts = time.Now().UTC().UnixNano()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ActionClaimReceipt{}, ErrServiceClosed
	}

	// Enforce cross-connection / cross-process sender exclusion before touching
	// SQLite: if caller passed a lease, verify it matches; otherwise acquire a
	// transient non-blocking lease so a live sender holding a lease blocks this
	// claim immediately.
	if req.OwnerPath == OwnerPathCandidate && !s.osLeaseSupported {
		return ActionClaimReceipt{}, fmt.Errorf("%w: candidate action claim requires native OS advisory dispatch lease support", ErrStorageFailure)
	}
	if req.Lease != nil {
		if !req.Lease.Matches(s.lockBasePath, req.DecisionID, req.ActionID) {
			return ActionClaimReceipt{}, fmt.Errorf("%w: dispatch lease does not match %s/%s", ErrClaimLost, req.DecisionID, req.ActionID)
		}
	} else {
		var (
			transientLease *ActionDispatchLease
			lErr           error
		)
		if s.osLeaseSupported {
			transientLease, lErr = acquireActionDispatchLeaseAtPath(s.lockBasePath, req.DecisionID, req.ActionID)
		} else {
			transientLease, lErr = acquireInProcessActionLease(s.lockBasePath, req.DecisionID, req.ActionID)
		}
		if lErr != nil {
			return ActionClaimReceipt{}, lErr
		}
		defer func() { _ = transientLease.Release() }()
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ActionClaimReceipt{}, wrapStorageErr("begin claim action tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	var (
		swarmID    string
		actionJSON string
		curStatus  string
		attempts   int
	)
	if err := tx.QueryRowContext(ctx, `
SELECT swarm_id, action_json, status, attempts
FROM action_outbox
WHERE decision_id = ? AND action_id = ?`, req.DecisionID, req.ActionID).Scan(&swarmID, &actionJSON, &curStatus, &attempts); err != nil {
		return ActionClaimReceipt{}, wrapStorageErr("read outbox action for claim", err)
	}
	if OutboxActionStatus(curStatus).IsTerminal() {
		return ActionClaimReceipt{}, fmt.Errorf("%w: action %s/%s already terminal (%s)", contract.ErrIllegalTransition, req.DecisionID, req.ActionID, curStatus)
	}

	var action contract.Action
	if err := json.Unmarshal([]byte(actionJSON), &action); err != nil {
		return ActionClaimReceipt{}, fmt.Errorf("%w: unmarshal action for claim: %v", ErrStorageFailure, err)
	}
	recomputedDigest, err := ComputeActionBindingDigest(swarmID, req.DecisionID, action)
	if err != nil {
		return ActionClaimReceipt{}, err
	}
	if req.ExpectedBindingDigest != "" && req.ExpectedBindingDigest != recomputedDigest {
		return ActionClaimReceipt{}, fmt.Errorf("%w: binding digest mismatch for %s/%s", ErrClaimLost, req.DecisionID, req.ActionID)
	}

	var trigSrc, trigEventID string
	if err := tx.QueryRowContext(ctx, `
SELECT trigger_source, trigger_event_id FROM decisions WHERE decision_id = ?`, req.DecisionID).Scan(&trigSrc, &trigEventID); err != nil {
		return ActionClaimReceipt{}, wrapStorageErr("read decision trigger for claim", err)
	}
	assignment, hasAssign, err := lookupExecutionAssignmentTx(ctx, tx, swarmID, contract.EventSource(trigSrc), trigEventID)
	if err != nil {
		return ActionClaimReceipt{}, err
	}
	mapping, hasMapping, err := loadActionOperationMappingQuery(ctx, tx, req.DecisionID, req.ActionID)
	if err != nil {
		return ActionClaimReceipt{}, err
	}

	isCandidateRow := curStatus == string(OutboxCandidatePending) || curStatus == string(OutboxCandidateSending) ||
		(hasAssign && assignment.OwnerPath == OwnerPathCandidate) ||
		(hasMapping && mapping.OwnerPath == OwnerPathCandidate)

	if isCandidateRow {
		if !s.osLeaseSupported {
			return ActionClaimReceipt{}, fmt.Errorf("%w: candidate ownership requires native OS advisory dispatch lease support", ErrStorageFailure)
		}
		if !hasAssign || !hasMapping {
			return ActionClaimReceipt{}, fmt.Errorf("%w: candidate action %s/%s missing assignment=%v or mapping=%v",
				ErrMalformedCandidateState, req.DecisionID, req.ActionID, hasAssign, hasMapping)
		}
		if err := assignment.Validate(); err != nil {
			return ActionClaimReceipt{}, err
		}
		if err := mapping.Validate(); err != nil {
			return ActionClaimReceipt{}, err
		}
		if assignment.OwnerPath != OwnerPathCandidate || mapping.OwnerPath != OwnerPathCandidate {
			return ActionClaimReceipt{}, fmt.Errorf("%w: candidate row ownership mismatch", ErrMalformedCandidateState)
		}
	}

	if hasAssign {
		if assignment.OwnerPath != req.OwnerPath {
			return ActionClaimReceipt{}, fmt.Errorf("%w: action %s/%s owned by %s (claimant %s)",
				ErrOwnershipConflict, req.DecisionID, req.ActionID, assignment.OwnerPath, req.OwnerPath)
		}
		if assignment.OwnerEpoch != req.OwnerEpoch {
			return ActionClaimReceipt{}, fmt.Errorf("%w: action %s/%s epoch fence mismatch (have %d, got %d)",
				ErrClaimLost, req.DecisionID, req.ActionID, assignment.OwnerEpoch, req.OwnerEpoch)
		}
	} else if req.OwnerPath == OwnerPathCandidate {
		return ActionClaimReceipt{}, fmt.Errorf("%w: historical legacy action %s/%s cannot be claimed by candidate",
			ErrOwnershipConflict, req.DecisionID, req.ActionID)
	}

	expectedStatus := string(OutboxPending)
	targetStatus := string(OutboxDispatched)
	if isCandidateRow {
		expectedStatus = string(OutboxCandidatePending)
		targetStatus = string(OutboxCandidateSending)
	}
	// Ordinary claims ONLY transition from pending/candidate_pending. Already
	// dispatched/sending rows MUST NOT be claimed via ClaimActionForDispatch;
	// recovery after proven receiver absence requires ReclaimActionAfterProvenAbsence.
	if curStatus != expectedStatus {
		return ActionClaimReceipt{}, fmt.Errorf("%w: action %s/%s in state %s (ordinary claim requires %s)",
			ErrClaimLost, req.DecisionID, req.ActionID, curStatus, expectedStatus)
	}

	var materOpID string
	if hasMapping {
		if mapping.OwnerPath != req.OwnerPath || mapping.OwnerEpoch != req.OwnerEpoch {
			return ActionClaimReceipt{}, fmt.Errorf("%w: mapping ownership/epoch mismatch for %s/%s", ErrClaimLost, req.DecisionID, req.ActionID)
		}
		if mapping.BindingDigest != recomputedDigest {
			return ActionClaimReceipt{}, fmt.Errorf("%w: mapping binding digest mismatch for %s/%s", ErrMalformedCandidateState, req.DecisionID, req.ActionID)
		}
		if mapping.State != MappingAdmitted {
			return ActionClaimReceipt{}, fmt.Errorf("%w: mapping %s/%s in state %s (ordinary claim requires %s)",
				ErrClaimLost, req.DecisionID, req.ActionID, mapping.State, MappingAdmitted)
		}
		// Enforce single active sender per (swarm_id, conflict_key); self is NOT
		// excluded because an ordinary claim requires no active sending reservation.
		var activeConflict int
		if err := tx.QueryRowContext(ctx, `
SELECT COUNT(1) FROM action_operation_mappings
WHERE swarm_id = ? AND conflict_key = ? AND state = ?`,
			swarmID, mapping.ConflictKey, string(MappingSending)).Scan(&activeConflict); err != nil {
			return ActionClaimReceipt{}, wrapStorageErr("check conflict key", err)
		}
		if activeConflict > 0 {
			return ActionClaimReceipt{}, fmt.Errorf("%w: conflict key %s already has an active sending reservation", ErrClaimLost, mapping.ConflictKey)
		}
		tag, err := tx.ExecContext(ctx, `
UPDATE action_operation_mappings
SET state = ?, reservation_id = ?, claimant_id = ?, attempt_count = attempt_count + 1, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?
  AND owner_path = ? AND owner_epoch = ? AND binding_digest = ? AND state = ?`,
			string(MappingSending), req.ReservationID, req.ClaimantID, ts,
			req.DecisionID, req.ActionID,
			string(req.OwnerPath), int64(req.OwnerEpoch), recomputedDigest, string(MappingAdmitted))
		if err != nil {
			return ActionClaimReceipt{}, wrapStorageErr("conditional claim mapping update", err)
		}
		n, _ := tag.RowsAffected()
		if n != 1 {
			return ActionClaimReceipt{}, fmt.Errorf("%w: conditional mapping claim affected %d rows", ErrClaimLost, n)
		}
		materOpID = mapping.MaterOpID
	}

	nextAttempts := attempts + 1
	tag, err := tx.ExecContext(ctx, `
UPDATE action_outbox
SET status = ?, attempts = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ? AND status = ? AND attempts = ?`,
		targetStatus, nextAttempts, ts, req.DecisionID, req.ActionID, expectedStatus, attempts)
	if err != nil {
		return ActionClaimReceipt{}, wrapStorageErr("conditional claim outbox update", err)
	}
	n, _ := tag.RowsAffected()
	if n != 1 {
		return ActionClaimReceipt{}, fmt.Errorf("%w: conditional outbox claim affected %d rows", ErrClaimLost, n)
	}
	if err := claimLocalReviewBindingTx(ctx, tx, req.DecisionID, req.ActionID, nextAttempts, ts); err != nil {
		return ActionClaimReceipt{}, err
	}

	if err := tx.Commit(); err != nil {
		return ActionClaimReceipt{}, wrapStorageErr("commit claim action tx", err)
	}
	tx = nil

	return ActionClaimReceipt{
		DecisionID:    req.DecisionID,
		ActionID:      req.ActionID,
		MaterOpID:     materOpID,
		ReservationID: req.ReservationID,
		ClaimantID:    req.ClaimantID,
		OwnerPath:     req.OwnerPath,
		OwnerEpoch:    req.OwnerEpoch,
		Attempts:      nextAttempts,
	}, nil
}

// ReclaimActionAfterProvenAbsence performs a separately fenced reconciliation
// reclaim on an already-dispatched/sending action. It MUST ONLY be called after
// an authoritative receiver-side lookup proved the prior attempt never ran, and
// it fences on prior_attempts, prior_reservation_id (for mapped rows),
// owner_path, owner_epoch, and binding_digest so a second ordinary or stale
// claimant cannot overwrite a live reservation.
func (s *OutboxStore) ReclaimActionAfterProvenAbsence(ctx context.Context, req ActionReclaimRequest) (ActionClaimReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !req.OwnerPath.Valid() || req.OwnerEpoch == 0 {
		return ActionClaimReceipt{}, fmt.Errorf("%w: owner_path and owner_epoch >= 1 are required", ErrMalformedCandidateState)
	}
	if !req.AbsenceProof.verified {
		return ActionClaimReceipt{}, fmt.Errorf("%w: reclaim requires verified scope- and lease-bound ReceiverAbsenceProof for %s/%s", ErrClaimLost, req.DecisionID, req.ActionID)
	}
	if req.PriorAttempts <= 0 {
		return ActionClaimReceipt{}, fmt.Errorf("%w: reclaim requires prior_attempts >= 1", ErrClaimLost)
	}
	if strings.TrimSpace(req.ClaimantID) == "" {
		req.ClaimantID = "local-reconciler"
	}
	ts := req.NowUTC.UTC().UnixNano()
	if req.NowUTC.IsZero() {
		ts = time.Now().UTC().UnixNano()
	}
	if strings.TrimSpace(req.ReservationID) == "" {
		req.ReservationID = fmt.Sprintf("reclaim:%s:%s:%s:%d:%d", req.DecisionID, req.ActionID, req.ClaimantID, req.PriorAttempts+1, ts)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ActionClaimReceipt{}, ErrServiceClosed
	}
	if req.OwnerPath == OwnerPathCandidate && !s.osLeaseSupported {
		return ActionClaimReceipt{}, fmt.Errorf("%w: candidate action reclaim requires native OS advisory dispatch lease support", ErrStorageFailure)
	}
	if !req.Lease.Matches(s.lockBasePath, req.DecisionID, req.ActionID) {
		return ActionClaimReceipt{}, fmt.Errorf("%w: reclaim requires active exclusive ActionDispatchLease for %s/%s", ErrClaimLost, req.DecisionID, req.ActionID)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ActionClaimReceipt{}, wrapStorageErr("begin reclaim action tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	var (
		swarmID    string
		actionJSON string
		curStatus  string
		attempts   int
	)
	if err := tx.QueryRowContext(ctx, `
SELECT swarm_id, action_json, status, attempts
FROM action_outbox
WHERE decision_id = ? AND action_id = ?`, req.DecisionID, req.ActionID).Scan(&swarmID, &actionJSON, &curStatus, &attempts); err != nil {
		return ActionClaimReceipt{}, wrapStorageErr("read outbox action for reclaim", err)
	}
	if !req.AbsenceProof.Matches(req.Lease, swarmID, req.DecisionID, req.ActionID, req.PriorAttempts, req.PriorReservationID) {
		return ActionClaimReceipt{}, fmt.Errorf("%w: absence proof does not match persisted swarm_id=%q / lease / attempt / reservation for %s/%s", ErrClaimLost, swarmID, req.DecisionID, req.ActionID)
	}
	if OutboxActionStatus(curStatus).IsTerminal() {
		return ActionClaimReceipt{}, fmt.Errorf("%w: action %s/%s already terminal (%s)", contract.ErrIllegalTransition, req.DecisionID, req.ActionID, curStatus)
	}

	var action contract.Action
	if err := json.Unmarshal([]byte(actionJSON), &action); err != nil {
		return ActionClaimReceipt{}, fmt.Errorf("%w: unmarshal action for reclaim: %v", ErrStorageFailure, err)
	}
	recomputedDigest, err := ComputeActionBindingDigest(swarmID, req.DecisionID, action)
	if err != nil {
		return ActionClaimReceipt{}, err
	}
	if req.ExpectedBindingDigest != "" && req.ExpectedBindingDigest != recomputedDigest {
		return ActionClaimReceipt{}, fmt.Errorf("%w: binding digest mismatch for reclaim %s/%s", ErrClaimLost, req.DecisionID, req.ActionID)
	}

	var trigSrc, trigEventID string
	if err := tx.QueryRowContext(ctx, `
SELECT trigger_source, trigger_event_id FROM decisions WHERE decision_id = ?`, req.DecisionID).Scan(&trigSrc, &trigEventID); err != nil {
		return ActionClaimReceipt{}, wrapStorageErr("read decision trigger for reclaim", err)
	}
	assignment, hasAssign, err := lookupExecutionAssignmentTx(ctx, tx, swarmID, contract.EventSource(trigSrc), trigEventID)
	if err != nil {
		return ActionClaimReceipt{}, err
	}
	mapping, hasMapping, err := loadActionOperationMappingQuery(ctx, tx, req.DecisionID, req.ActionID)
	if err != nil {
		return ActionClaimReceipt{}, err
	}

	isCandidateRow := curStatus == string(OutboxCandidatePending) || curStatus == string(OutboxCandidateSending) ||
		(hasAssign && assignment.OwnerPath == OwnerPathCandidate) ||
		(hasMapping && mapping.OwnerPath == OwnerPathCandidate)

	if isCandidateRow {
		if !s.osLeaseSupported {
			return ActionClaimReceipt{}, fmt.Errorf("%w: candidate ownership requires native OS advisory dispatch lease support", ErrStorageFailure)
		}
		if !hasAssign || !hasMapping {
			return ActionClaimReceipt{}, fmt.Errorf("%w: candidate action %s/%s missing assignment=%v or mapping=%v",
				ErrMalformedCandidateState, req.DecisionID, req.ActionID, hasAssign, hasMapping)
		}
		if err := assignment.Validate(); err != nil {
			return ActionClaimReceipt{}, err
		}
		if err := mapping.Validate(); err != nil {
			return ActionClaimReceipt{}, err
		}
		if assignment.OwnerPath != OwnerPathCandidate || mapping.OwnerPath != OwnerPathCandidate {
			return ActionClaimReceipt{}, fmt.Errorf("%w: candidate row ownership mismatch", ErrMalformedCandidateState)
		}
	}

	if hasAssign {
		if assignment.OwnerPath != req.OwnerPath {
			return ActionClaimReceipt{}, fmt.Errorf("%w: action %s/%s owned by %s (reclaimer %s)",
				ErrOwnershipConflict, req.DecisionID, req.ActionID, assignment.OwnerPath, req.OwnerPath)
		}
		if assignment.OwnerEpoch != req.OwnerEpoch {
			return ActionClaimReceipt{}, fmt.Errorf("%w: action %s/%s epoch fence mismatch (have %d, got %d)",
				ErrClaimLost, req.DecisionID, req.ActionID, assignment.OwnerEpoch, req.OwnerEpoch)
		}
	} else if req.OwnerPath == OwnerPathCandidate {
		return ActionClaimReceipt{}, fmt.Errorf("%w: historical legacy action %s/%s cannot be reclaimed by candidate",
			ErrOwnershipConflict, req.DecisionID, req.ActionID)
	}

	sendingStatus := string(OutboxDispatched)
	if isCandidateRow {
		sendingStatus = string(OutboxCandidateSending)
	}
	if curStatus != sendingStatus {
		return ActionClaimReceipt{}, fmt.Errorf("%w: reclaim requires sending status %s, got %s", ErrClaimLost, sendingStatus, curStatus)
	}
	if attempts != req.PriorAttempts {
		return ActionClaimReceipt{}, fmt.Errorf("%w: reclaim prior_attempts mismatch (have %d, got %d)", ErrClaimLost, attempts, req.PriorAttempts)
	}

	var materOpID string
	if hasMapping {
		if mapping.OwnerPath != req.OwnerPath || mapping.OwnerEpoch != req.OwnerEpoch {
			return ActionClaimReceipt{}, fmt.Errorf("%w: mapping ownership/epoch mismatch for reclaim %s/%s", ErrClaimLost, req.DecisionID, req.ActionID)
		}
		if mapping.BindingDigest != recomputedDigest {
			return ActionClaimReceipt{}, fmt.Errorf("%w: mapping binding digest mismatch for reclaim %s/%s", ErrMalformedCandidateState, req.DecisionID, req.ActionID)
		}
		if mapping.State != MappingSending && mapping.State != MappingHeld {
			return ActionClaimReceipt{}, fmt.Errorf("%w: reclaim requires mapping state sending/held, got %s", ErrClaimLost, mapping.State)
		}
		if strings.TrimSpace(req.PriorReservationID) == "" || mapping.ReservationID != req.PriorReservationID {
			return ActionClaimReceipt{}, fmt.Errorf("%w: reclaim prior_reservation_id mismatch (have %q, got %q)", ErrClaimLost, mapping.ReservationID, req.PriorReservationID)
		}
		if req.ReservationID == req.PriorReservationID {
			return ActionClaimReceipt{}, fmt.Errorf("%w: reclaim must mint a new reservation_id distinct from %q", ErrClaimLost, req.PriorReservationID)
		}
		var otherConflict int
		if err := tx.QueryRowContext(ctx, `
SELECT COUNT(1) FROM action_operation_mappings
WHERE swarm_id = ? AND conflict_key = ? AND state IN (?, ?)
  AND NOT (decision_id = ? AND action_id = ?)`,
			swarmID, mapping.ConflictKey, string(MappingSending), string(MappingHeld), req.DecisionID, req.ActionID).Scan(&otherConflict); err != nil {
			return ActionClaimReceipt{}, wrapStorageErr("check other conflict key on reclaim", err)
		}
		if otherConflict > 0 {
			return ActionClaimReceipt{}, fmt.Errorf("%w: conflict key %s has another active sending reservation", ErrClaimLost, mapping.ConflictKey)
		}
		tag, err := tx.ExecContext(ctx, `
UPDATE action_operation_mappings
SET state = ?, reservation_id = ?, claimant_id = ?, attempt_count = attempt_count + 1, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?
  AND owner_path = ? AND owner_epoch = ? AND binding_digest = ?
  AND state IN (?, ?) AND reservation_id = ?`,
			string(MappingSending), req.ReservationID, req.ClaimantID, ts,
			req.DecisionID, req.ActionID,
			string(req.OwnerPath), int64(req.OwnerEpoch), recomputedDigest,
			string(MappingSending), string(MappingHeld), req.PriorReservationID)
		if err != nil {
			return ActionClaimReceipt{}, wrapStorageErr("conditional reclaim mapping update", err)
		}
		n, _ := tag.RowsAffected()
		if n != 1 {
			return ActionClaimReceipt{}, fmt.Errorf("%w: conditional mapping reclaim affected %d rows", ErrClaimLost, n)
		}
		materOpID = mapping.MaterOpID
	}

	nextAttempts := attempts + 1
	tag, err := tx.ExecContext(ctx, `
UPDATE action_outbox
SET status = ?, attempts = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ? AND status = ? AND attempts = ?`,
		sendingStatus, nextAttempts, ts, req.DecisionID, req.ActionID, sendingStatus, req.PriorAttempts)
	if err != nil {
		return ActionClaimReceipt{}, wrapStorageErr("conditional reclaim outbox update", err)
	}
	n, _ := tag.RowsAffected()
	if n != 1 {
		return ActionClaimReceipt{}, fmt.Errorf("%w: conditional outbox reclaim affected %d rows", ErrClaimLost, n)
	}
	if err := claimLocalReviewBindingTx(ctx, tx, req.DecisionID, req.ActionID, nextAttempts, ts); err != nil {
		return ActionClaimReceipt{}, err
	}

	if err := tx.Commit(); err != nil {
		return ActionClaimReceipt{}, wrapStorageErr("commit reclaim action tx", err)
	}
	tx = nil

	return ActionClaimReceipt{
		DecisionID:    req.DecisionID,
		ActionID:      req.ActionID,
		MaterOpID:     materOpID,
		ReservationID: req.ReservationID,
		ClaimantID:    req.ClaimantID,
		OwnerPath:     req.OwnerPath,
		OwnerEpoch:    req.OwnerEpoch,
		Attempts:      nextAttempts,
	}, nil
}

// LoadIncompleteDecisionsForOwner returns incomplete decisions owned by owner
// (legacy includes genuinely historical decisions without an assignment row).
func (s *OutboxStore) LoadIncompleteDecisionsForOwner(ctx context.Context, swarmID string, owner ExecutionOwnerPath) ([]CommittedDecision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !owner.Valid() {
		return nil, fmt.Errorf("%w: invalid owner_path %q", ErrInvalidConfig, owner)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrServiceClosed
	}

	var (
		query string
		args  []any
	)
	if owner == OwnerPathCandidate {
		query = `
SELECT DISTINCT d.seq_order, d.decision_id, d.swarm_id, d.trigger_source, d.trigger_event_id,
	d.snapshot_id, d.snapshot_digest, d.policy_version, d.status, d.rebase_count,
	d.snapshot_json, d.batch_json, d.created_at_ns, d.updated_at_ns
FROM decisions d
LEFT JOIN action_outbox a ON a.decision_id = d.decision_id
LEFT JOIN execution_assignments ea
	ON ea.swarm_id = d.swarm_id AND ea.trigger_source = d.trigger_source AND ea.trigger_event_id = d.trigger_event_id
WHERE (ea.owner_path = 'candidate' OR a.status IN ('candidate_pending', 'candidate_sending') OR d.status IN ('candidate_committed', 'candidate_stale_pending_rebase'))
  AND (a.status IN ('candidate_pending', 'candidate_sending', 'pending', 'dispatched') OR d.status IN ('candidate_stale_pending_rebase', 'stale_pending_rebase'))`
		if swarmID != "" {
			query += ` AND d.swarm_id = ?`
			args = append(args, swarmID)
		}
		query += ` ORDER BY d.seq_order ASC`
	} else {
		query = `
SELECT DISTINCT d.seq_order, d.decision_id, d.swarm_id, d.trigger_source, d.trigger_event_id,
	d.snapshot_id, d.snapshot_digest, d.policy_version, d.status, d.rebase_count,
	d.snapshot_json, d.batch_json, d.created_at_ns, d.updated_at_ns
FROM decisions d
LEFT JOIN action_outbox a ON a.decision_id = d.decision_id
LEFT JOIN execution_assignments ea
	ON ea.swarm_id = d.swarm_id AND ea.trigger_source = d.trigger_source AND ea.trigger_event_id = d.trigger_event_id
WHERE (ea.owner_path IS NULL OR ea.owner_path = 'legacy')
  AND (a.status IN ('pending', 'dispatched') OR d.status = 'stale_pending_rebase')`
		if swarmID != "" {
			query += ` AND d.swarm_id = ?`
			args = append(args, swarmID)
		}
		query += ` ORDER BY d.seq_order ASC`
	}

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, wrapStorageErr("query incomplete decisions for owner", err)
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

func mapApplyStatusToMappingState(st contract.ActionApplyStatus) ActionMappingState {
	switch st {
	case contract.ApplyApplied:
		return MappingApplied
	case contract.ApplyRejected:
		return MappingRejected
	case contract.ApplyStale:
		return MappingStale
	case contract.ApplyUnknown:
		return MappingUnknown
	case contract.ApplyPending:
		return MappingSending
	default:
		return MappingHeld
	}
}

func resolveOwnershipConfig(cfg *OwnershipConfig, policyVersion string) (OwnershipConfig, error) {
	out := OwnershipConfig{
		OwnerPath:  OwnerPathLegacy,
		OwnerEpoch: 1,
		ClaimantID: "local-turnloop-runtime",
		GraphPin:   strings.TrimSpace(policyVersion),
		ProfilePin: fmt.Sprintf("schema:%s:vocab:%s", contract.SchemaVersion, contract.VocabularyVersion),
	}
	if out.GraphPin == "" {
		out.GraphPin = "legacy-default"
	}
	if cfg == nil {
		return out, nil
	}
	if cfg.OwnerPath != "" {
		if !cfg.OwnerPath.Valid() {
			return OwnershipConfig{}, fmt.Errorf("%w: invalid ownership owner_path %q", ErrInvalidConfig, cfg.OwnerPath)
		}
		out.OwnerPath = cfg.OwnerPath
	}
	if cfg.OwnerEpoch > 0 {
		out.OwnerEpoch = cfg.OwnerEpoch
	}
	if strings.TrimSpace(cfg.ClaimantID) != "" {
		out.ClaimantID = strings.TrimSpace(cfg.ClaimantID)
	}
	if strings.TrimSpace(cfg.GraphPin) != "" {
		out.GraphPin = strings.TrimSpace(cfg.GraphPin)
	}
	if strings.TrimSpace(cfg.ProfilePin) != "" {
		out.ProfilePin = strings.TrimSpace(cfg.ProfilePin)
	}
	out.CandidateDrainOnly = cfg.CandidateDrainOnly
	out.AllowedCandidateScopes = slices.Clone(cfg.AllowedCandidateScopes)
	out.LocalReview = cloneLocalReviewConfig(cfg.LocalReview)
	// In rollback drain mode, new admissions always stay on legacy.
	if out.CandidateDrainOnly {
		out.OwnerPath = OwnerPathLegacy
	}
	return out, nil
}
