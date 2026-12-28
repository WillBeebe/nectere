package runtime

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Additional N03 sender-exclusion and outcome-fencing sentinel errors.
var (
	ErrSenderActive      = errors.New("turnloop/runtime: live sender holds active dispatch lease")
	ErrStaleOutcomeWrite = errors.New("turnloop/runtime: stale action outcome write rejected")
)

// ActionDispatchLease represents an enforceable, non-blocking OS-level
// exclusive advisory lock (flock on Unix; fail-closed on non-Unix) held on
// (canonicalDBPath, decisionID, actionID) for the entire reconcile -> claim ->
// send -> outcome persistence window without holding any SQLite lock across
// network/actuator I/O.
//
// Lock-file lifetime limits: lock files live in <canonicalDBPath>.n03locks/
// (one 0-byte file per distinct (decision_id, action_id) pair) and are
// intentionally NOT unlinked on release to prevent Unix flock inode split-brain
// between concurrent openers; they are removed when the backing DB directory
// (or test TempDir) is retired or archived.
var (
	inProcessLeaseMu     sync.Mutex
	inProcessActionLocks = make(map[string]struct{})
)

type ActionDispatchLease struct {
	mu           sync.Mutex
	lockBasePath string
	decisionID   string
	actionID     string
	file         *os.File
	inProcessKey string
	released     bool
}

// Release releases the exclusive dispatch lease. Safe to call concurrently and
// idempotently.
func (l *ActionDispatchLease) Release() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	if l.released {
		l.mu.Unlock()
		return nil
	}
	l.released = true
	f := l.file
	l.file = nil
	inProcKey := l.inProcessKey
	l.inProcessKey = ""
	l.mu.Unlock()
	if inProcKey != "" {
		inProcessLeaseMu.Lock()
		delete(inProcessActionLocks, inProcKey)
		inProcessLeaseMu.Unlock()
	}
	if f == nil {
		return nil
	}
	flockUnlock(f)
	return f.Close()
}

// Active reports whether l is still actively held (concurrency-safe with Release).
func (l *ActionDispatchLease) Active() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.released && (l.file != nil || l.inProcessKey != "")
}

// Matches verifies that l is actively held for the exact (lockBasePath, decisionID, actionID).
func (l *ActionDispatchLease) Matches(lockBasePath, decisionID, actionID string) bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.released && (l.file != nil || l.inProcessKey != "") &&
		l.lockBasePath == lockBasePath &&
		l.decisionID == decisionID &&
		l.actionID == actionID
}

// ReceiverAbsenceProof is an unforgeable, scope-, lease-, and attempt-bound
// proof token minted ONLY by ProveReceiverAbsence after invoking
// Actuator.LookupActionResult under an actively held ActionDispatchLease and
// observing found == false && err == nil. It cannot be minted without an actual
// lookup or replayed on another swarm scope, lease, attempt, or prior reservation.
type ReceiverAbsenceProof struct {
	lease              *ActionDispatchLease
	swarmID            string
	decisionID         string
	actionID           string
	priorAttempts      int
	priorReservationID string
	evidenceRef        string
	verified           bool
}

// ProveReceiverAbsence invokes actuator.LookupActionResult under the caller's
// actively held ActionDispatchLease and mints a ReceiverAbsenceProof ONLY if
// the lookup authoritatively confirms found == false && err == nil.
func ProveReceiverAbsence(
	ctx context.Context,
	actuator Actuator,
	swarmID string,
	decisionID string,
	actionID string,
	priorAttempts int,
	priorReservationID string,
	lease *ActionDispatchLease,
) (ReceiverAbsenceProof, contract.ActionResult, bool, error) {
	if actuator == nil {
		return ReceiverAbsenceProof{}, contract.ActionResult{}, false, fmt.Errorf("%w: actuator is required to prove receiver absence", ErrClaimLost)
	}
	if strings.TrimSpace(swarmID) == "" {
		return ReceiverAbsenceProof{}, contract.ActionResult{}, false, fmt.Errorf("%w: swarm_id is required to prove receiver absence", ErrClaimLost)
	}
	if lease == nil || !lease.Active() || lease.decisionID != decisionID || lease.actionID != actionID {
		return ReceiverAbsenceProof{}, contract.ActionResult{}, false, fmt.Errorf("%w: active matching ActionDispatchLease required for receiver lookup", ErrClaimLost)
	}
	if priorAttempts <= 0 {
		return ReceiverAbsenceProof{}, contract.ActionResult{}, false, fmt.Errorf("%w: prior_attempts >= 1 required for absence proof", ErrClaimLost)
	}
	lookedUp, found, err := actuator.LookupActionResult(ctx, swarmID, decisionID, actionID)
	if err != nil || found {
		return ReceiverAbsenceProof{}, lookedUp, found, err
	}
	if !lease.Active() {
		return ReceiverAbsenceProof{}, contract.ActionResult{}, false, fmt.Errorf("%w: dispatch lease released during receiver lookup", ErrClaimLost)
	}
	return ReceiverAbsenceProof{
		lease:              lease,
		swarmID:            swarmID,
		decisionID:         decisionID,
		actionID:           actionID,
		priorAttempts:      priorAttempts,
		priorReservationID: priorReservationID,
		evidenceRef:        "receiver_lookup:proven_absent",
		verified:           true,
	}, contract.ActionResult{}, false, nil
}

// Matches verifies that p was minted under the exact same active lease,
// persisted swarm_id, decision/action identity, prior attempt count, and prior
// reservation ID.
func (p ReceiverAbsenceProof) Matches(lease *ActionDispatchLease, swarmID, decisionID, actionID string, priorAttempts int, priorReservationID string) bool {
	return p.verified &&
		p.lease != nil && p.lease == lease && lease.Active() &&
		p.swarmID == swarmID &&
		p.decisionID == decisionID &&
		p.actionID == actionID &&
		p.priorAttempts == priorAttempts &&
		p.priorReservationID == priorReservationID &&
		p.evidenceRef != ""
}

func actionLeaseLockPath(lockBasePath, decisionID, actionID string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(decisionID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(actionID))
	name := hex.EncodeToString(h.Sum(nil))[:32] + ".lock"
	return filepath.Join(lockBasePath+".n03locks", name)
}

// AcquireActionDispatchLease acquires the non-blocking exclusive per-action
// dispatch lease across connections and processes using the canonical DB
// identity. Returns ErrSenderActive (wrapped with ErrClaimLost) immediately if
// another live sender holds it.
func (s *OutboxStore) AcquireActionDispatchLease(ctx context.Context, decisionID, actionID string) (*ActionDispatchLease, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(decisionID) == "" || strings.TrimSpace(actionID) == "" {
		return nil, fmt.Errorf("%w: decision_id and action_id are required", ErrInvalidConfig)
	}
	s.mu.Lock()
	closed := s.closed
	lockBasePath := s.lockBasePath
	osSupported := s.osLeaseSupported
	s.mu.Unlock()
	if closed {
		return nil, ErrServiceClosed
	}
	if !osSupported {
		return acquireInProcessActionLease(lockBasePath, decisionID, actionID)
	}
	return acquireActionDispatchLeaseAtPath(lockBasePath, decisionID, actionID)
}

func acquireInProcessActionLease(lockBasePath, decisionID, actionID string) (*ActionDispatchLease, error) {
	key := lockBasePath + "\x00" + decisionID + "\x00" + actionID
	inProcessLeaseMu.Lock()
	if _, exists := inProcessActionLocks[key]; exists {
		inProcessLeaseMu.Unlock()
		return nil, fmt.Errorf("%w: %w: action %s/%s", ErrClaimLost, ErrSenderActive, decisionID, actionID)
	}
	inProcessActionLocks[key] = struct{}{}
	inProcessLeaseMu.Unlock()
	return &ActionDispatchLease{
		lockBasePath: lockBasePath,
		decisionID:   decisionID,
		actionID:     actionID,
		inProcessKey: key,
	}, nil
}

func acquireActionDispatchLeaseAtPath(lockBasePath, decisionID, actionID string) (*ActionDispatchLease, error) {
	lockPath := actionLeaseLockPath(lockBasePath, decisionID, actionID)
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		return nil, wrapStorageErr("create action lease lock dir", err)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, wrapStorageErr("open action lease lock file", err)
	}
	if err := flockExclusiveNonBlocking(f); err != nil {
		_ = f.Close()
		if errors.Is(err, ErrSenderActive) {
			return nil, fmt.Errorf("%w: %w: action %s/%s", ErrClaimLost, ErrSenderActive, decisionID, actionID)
		}
		return nil, wrapStorageErr("flock action lease", err)
	}
	return &ActionDispatchLease{
		lockBasePath: lockBasePath,
		decisionID:   decisionID,
		actionID:     actionID,
		file:         f,
	}, nil
}

// LoadOutboxAction loads one persisted action_outbox row by (decisionID, actionID).
func (s *OutboxStore) LoadOutboxAction(ctx context.Context, decisionID, actionID string) (OutboxActionRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return OutboxActionRecord{}, false, ErrServiceClosed
	}
	row := s.db.QueryRowContext(ctx, `
SELECT decision_id, action_id, swarm_id, seq_order, action_json,
	status, attempts, reason, receipt_ref, pending_launch_count,
	resulting_plan_head, resulting_demand_rev, resulting_workforce_rev,
	result_json, created_at_ns, updated_at_ns
FROM action_outbox
WHERE decision_id = ? AND action_id = ?`, decisionID, actionID)
	rec, err := scanOutboxAction(row)
	if errors.Is(err, sql.ErrNoRows) {
		return OutboxActionRecord{}, false, nil
	}
	if err != nil {
		return OutboxActionRecord{}, false, wrapStorageErr("load outbox action "+decisionID+"/"+actionID, err)
	}
	return rec, true, nil
}

// RecordActionOutcomeFenced durably records an ActionResult strictly fenced by
// expectedAttempts and (for mapped rows) expectedReservationID, rejecting stale
// or post-terminal overwrites with ErrStaleOutcomeWrite. Actions bound to an
// opt-in N04 local review cannot bypass Service settlement paths directly.
func (s *OutboxStore) RecordActionOutcomeFenced(
	ctx context.Context,
	res contract.ActionResult,
	expectedAttempts int,
	expectedReservationID string,
	nowUTC time.Time,
) error {
	return s.recordActionOutcomeFenced(ctx, res, expectedAttempts, expectedReservationID, nowUTC, false)
}

func (s *OutboxStore) recordActionOutcomeFenced(
	ctx context.Context,
	res contract.ActionResult,
	expectedAttempts int,
	expectedReservationID string,
	nowUTC time.Time,
	allowLocalReview bool,
) error {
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
		return wrapStorageErr("begin fenced outcome tx", err)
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
			return fmt.Errorf("%w: direct RecordActionOutcomeFenced cannot bypass verified local review settlement for %s/%s", ErrReceiptConflict, res.DecisionID, res.ActionID)
		}
	}

	var curStatus string
	var curAttempts int
	if err := tx.QueryRowContext(ctx, `
SELECT status, attempts FROM action_outbox WHERE decision_id = ? AND action_id = ?`,
		res.DecisionID, res.ActionID).Scan(&curStatus, &curAttempts); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: outbox action %s/%s not found", ErrStorageFailure, res.DecisionID, res.ActionID)
		}
		return wrapStorageErr("read outbox action for fenced outcome", err)
	}
	if OutboxActionStatus(curStatus).IsTerminal() {
		return fmt.Errorf("%w: action %s/%s already terminal (%s)", ErrStaleOutcomeWrite, res.DecisionID, res.ActionID, curStatus)
	}
	if expectedAttempts > 0 && curAttempts != expectedAttempts {
		return fmt.Errorf("%w: action %s/%s attempts fence mismatch (have %d, expected %d)",
			ErrStaleOutcomeWrite, res.DecisionID, res.ActionID, curAttempts, expectedAttempts)
	}

	mapping, hasMapping, err := loadActionOperationMappingQuery(ctx, tx, res.DecisionID, res.ActionID)
	if err != nil {
		return err
	}
	if hasMapping && expectedReservationID != "" && mapping.ReservationID != expectedReservationID {
		return fmt.Errorf("%w: action %s/%s reservation fence mismatch (have %q, expected %q)",
			ErrStaleOutcomeWrite, res.DecisionID, res.ActionID, mapping.ReservationID, expectedReservationID)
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
WHERE decision_id = ? AND action_id = ? AND attempts = ?
  AND status NOT IN ('applied', 'rejected', 'stale', 'unknown')`,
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
		curAttempts,
	)
	if err != nil {
		return wrapStorageErr("fenced update outbox outcome", err)
	}
	n, _ := tag.RowsAffected()
	if n != 1 {
		return fmt.Errorf("%w: fenced outbox outcome affected %d rows for %s/%s", ErrStaleOutcomeWrite, n, res.DecisionID, res.ActionID)
	}

	if hasMapping {
		var mTag sql.Result
		if expectedReservationID != "" {
			mTag, err = tx.ExecContext(ctx, `
UPDATE action_operation_mappings
SET state = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ? AND reservation_id = ?`,
				string(mapState), ts, res.DecisionID, res.ActionID, expectedReservationID)
		} else {
			mTag, err = tx.ExecContext(ctx, `
UPDATE action_operation_mappings
SET state = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?`,
				string(mapState), ts, res.DecisionID, res.ActionID)
		}
		if err != nil {
			return wrapStorageErr("fenced update action operation mapping state", err)
		}
		mn, _ := mTag.RowsAffected()
		if mn != 1 {
			return fmt.Errorf("%w: fenced mapping outcome affected %d rows for %s/%s", ErrStaleOutcomeWrite, mn, res.DecisionID, res.ActionID)
		}
	}

	if err := tx.Commit(); err != nil {
		return wrapStorageErr("commit fenced outbox outcome tx", err)
	}
	tx = nil
	return nil
}

// validateDuplicateCommitTx validates durable execution assignment, pins,
// owner epoch, and persisted action_operation_mappings / action binding digests
// inside the commit transaction before returning an already-committed decision
// as an idempotent duplicate (for both non-nil and nil/legacy callers), while
// preserving genuine historical legacy replays that predate assignments.
func validateDuplicateCommitTx(
	ctx context.Context,
	tx *sql.Tx,
	existing CommittedDecision,
	orderedActions []contract.Action,
	assignment *ExecutionAssignment,
	osLeaseSupported bool,
) error {
	existingAssign, hasAssign, err := lookupExecutionAssignmentTx(ctx, tx, existing.SwarmID, existing.TriggerSource, existing.TriggerEventID)
	if err != nil {
		return err
	}

	rows, err := tx.QueryContext(ctx, `
SELECT decision_id, action_id, swarm_id, seq_order, action_json,
	status, attempts, reason, receipt_ref, pending_launch_count,
	resulting_plan_head, resulting_demand_rev, resulting_workforce_rev,
	result_json, created_at_ns, updated_at_ns
FROM action_outbox
WHERE decision_id = ?
ORDER BY seq_order ASC`, existing.DecisionID)
	if err != nil {
		return wrapStorageErr("query existing outbox actions for duplicate check", err)
	}
	var existingOutbox []OutboxActionRecord
	for rows.Next() {
		rec, sErr := scanOutboxAction(rows)
		if sErr != nil {
			_ = rows.Close()
			return fmt.Errorf("%w: scan existing outbox action: %v", ErrStorageFailure, sErr)
		}
		existingOutbox = append(existingOutbox, rec)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("%w: iterate existing outbox actions: %v", ErrStorageFailure, err)
	}
	_ = rows.Close()

	existingIsCandidate := existing.Status == DecisionCandidateCommitted ||
		existing.Status == DecisionCandidateStalePendingRebase ||
		(hasAssign && existingAssign.OwnerPath == OwnerPathCandidate)
	if !existingIsCandidate {
		for _, r := range existingOutbox {
			if r.Status == OutboxCandidatePending || r.Status == OutboxCandidateSending {
				existingIsCandidate = true
				break
			}
		}
	}

	if existingIsCandidate {
		if !hasAssign {
			return fmt.Errorf("%w: candidate decision %s missing execution assignment", ErrMalformedCandidateState, existing.DecisionID)
		}
		if err := existingAssign.Validate(); err != nil {
			return err
		}
		if existingAssign.OwnerPath != OwnerPathCandidate {
			return fmt.Errorf("%w: candidate decision %s has non-candidate assignment %s", ErrMalformedCandidateState, existing.DecisionID, existingAssign.OwnerPath)
		}
		if assignment == nil {
			return fmt.Errorf("%w: candidate-assigned trigger (%s, %s, %s) cannot return duplicate to legacy/nil caller",
				ErrOwnershipConflict, existing.SwarmID, existing.TriggerSource, existing.TriggerEventID)
		}
		if !osLeaseSupported {
			return fmt.Errorf("%w: candidate duplicate check requires native OS advisory dispatch lease support", ErrStorageFailure)
		}
	}

	if assignment != nil {
		if hasAssign {
			if err := existingAssign.Validate(); err != nil {
				return err
			}
			if existingAssign.RequestDigest != assignment.RequestDigest {
				return fmt.Errorf("%w: committed trigger request_digest mismatch", ErrAssignmentConflict)
			}
			if existingAssign.OwnerPath != assignment.OwnerPath {
				return fmt.Errorf("%w: committed trigger owned by %s (requested %s)", ErrOwnershipConflict, existingAssign.OwnerPath, assignment.OwnerPath)
			}
			if existingAssign.GraphPin != assignment.GraphPin || existingAssign.ProfilePin != assignment.ProfilePin {
				return fmt.Errorf("%w: committed trigger pin mismatch", ErrAssignmentConflict)
			}
			if existingAssign.OwnerEpoch != assignment.OwnerEpoch {
				return fmt.Errorf("%w: committed trigger owner_epoch mismatch (have %d, got %d)",
					ErrAssignmentConflict, existingAssign.OwnerEpoch, assignment.OwnerEpoch)
			}
			if existingAssign.LogicalParentEventID != assignment.LogicalParentEventID {
				return fmt.Errorf("%w: committed trigger logical_parent mismatch", ErrAssignmentConflict)
			}
		} else if assignment.OwnerPath == OwnerPathCandidate {
			return fmt.Errorf("%w: committed historical legacy trigger cannot be claimed by candidate", ErrOwnershipConflict)
		}
	}

	// Genuinely historical legacy decisions (no execution assignment and no
	// candidate markers) preserve idempotent legacy replay without requiring
	// action_operation_mappings.
	if !existingIsCandidate && !hasAssign {
		return nil
	}

	// Validate durable mappings on ALL persisted actions for assigned/candidate
	// decisions AND require exact one-to-one action identity, uniqueness, order,
	// and binding digest equality (rejecting [A,A] for [A,B], [C] for [A],
	// missing mappings, or altered action payloads such as DependsOnActions).
	existingByID := make(map[string]ActionOperationMapping, len(existingOutbox))
	for _, r := range existingOutbox {
		m, hasM, mErr := loadActionOperationMappingQuery(ctx, tx, existing.DecisionID, r.ActionID)
		if mErr != nil {
			return mErr
		}
		if !hasM {
			return fmt.Errorf("%w: assigned decision %s action %s missing action_operation_mapping",
				ErrMalformedCandidateState, existing.DecisionID, r.ActionID)
		}
		if err := m.Validate(); err != nil {
			return err
		}
		if hasAssign && (m.OwnerPath != existingAssign.OwnerPath || m.OwnerEpoch != existingAssign.OwnerEpoch) {
			return fmt.Errorf("%w: mapping %s/%s ownership/epoch mismatch with assignment", ErrMalformedCandidateState, existing.DecisionID, r.ActionID)
		}
		storedDigest, dErr := ComputeActionBindingDigest(existing.SwarmID, existing.DecisionID, r.Action)
		if dErr != nil {
			return dErr
		}
		if m.BindingDigest != storedDigest {
			return fmt.Errorf("%w: persisted mapping %s/%s binding digest mismatch", ErrMalformedCandidateState, existing.DecisionID, r.ActionID)
		}
		existingByID[r.ActionID] = m
	}

	if len(orderedActions) != len(existingOutbox) {
		return fmt.Errorf("%w: duplicate commit action count mismatch for %s (have %d, got %d)",
			ErrMappingConflict, existing.DecisionID, len(existingOutbox), len(orderedActions))
	}
	seenIncoming := make(map[string]struct{}, len(orderedActions))
	for i, a := range orderedActions {
		if _, dup := seenIncoming[a.ActionID]; dup {
			return fmt.Errorf("%w: duplicate incoming action_id %q in replay for %s",
				ErrMappingConflict, a.ActionID, existing.DecisionID)
		}
		seenIncoming[a.ActionID] = struct{}{}
		if existingOutbox[i].ActionID != a.ActionID {
			return fmt.Errorf("%w: duplicate commit action[%d] mismatch for %s (have %q, got %q)",
				ErrMappingConflict, i, existing.DecisionID, existingOutbox[i].ActionID, a.ActionID)
		}
		m, ok := existingByID[a.ActionID]
		if !ok {
			return fmt.Errorf("%w: duplicate commit action %s not found in persisted mappings for %s",
				ErrMappingConflict, a.ActionID, existing.DecisionID)
		}
		incomingDigest, dErr := ComputeActionBindingDigest(existing.SwarmID, existing.DecisionID, a)
		if dErr != nil {
			return dErr
		}
		if incomingDigest != m.BindingDigest {
			return fmt.Errorf("%w: duplicate commit action %s/%s binding digest mismatch (body altered)",
				ErrMappingConflict, existing.DecisionID, a.ActionID)
		}
	}
	if len(seenIncoming) != len(existingByID) {
		return fmt.Errorf("%w: duplicate commit action set mismatch for %s", ErrMappingConflict, existing.DecisionID)
	}
	return nil
}

// validateRebaseParentTx verifies inside the commit transaction (before any
// new decision/outbox/cursor rows become visible) that rebasedFromID exists in
// the same swarm, is in an eligible pending-rebase state, obeys exact trigger
// event lineage (preventing a child of parent A from retiring same-pin parent B),
// and requires an assigned child with matching owner/epoch/pins/digest whenever
// the parent has a durable execution assignment.
func validateRebaseParentTx(
	ctx context.Context,
	tx *sql.Tx,
	swarmID string,
	triggerSource contract.EventSource,
	triggerEventID string,
	rebasedFromID string,
	effectiveAssign *ExecutionAssignment,
) (DecisionStatus, error) {
	var (
		parentSwarmID     string
		parentTrigSrc     string
		parentTrigEventID string
		parentStatus      string
	)
	if err := tx.QueryRowContext(ctx, `
SELECT swarm_id, trigger_source, trigger_event_id, status
FROM decisions
WHERE decision_id = ?`, rebasedFromID).Scan(&parentSwarmID, &parentTrigSrc, &parentTrigEventID, &parentStatus); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", fmt.Errorf("%w: rebase parent decision %s not found", ErrAssignmentConflict, rebasedFromID)
		}
		return "", wrapStorageErr("lookup rebase parent decision", err)
	}
	if parentSwarmID != swarmID {
		return "", fmt.Errorf("%w: rebase parent decision %s belongs to swarm %s (not %s)",
			ErrOwnershipConflict, rebasedFromID, parentSwarmID, swarmID)
	}
	parentAssign, parentHasAssign, err := lookupExecutionAssignmentTx(ctx, tx, parentSwarmID, contract.EventSource(parentTrigSrc), parentTrigEventID)
	if err != nil {
		return "", err
	}
	parentIsCandidate := parentStatus == string(DecisionCandidateCommitted) ||
		parentStatus == string(DecisionCandidateStalePendingRebase) ||
		(parentHasAssign && parentAssign.OwnerPath == OwnerPathCandidate)
	if parentIsCandidate && !parentHasAssign {
		return "", fmt.Errorf("%w: candidate rebase parent decision %s missing execution assignment", ErrMalformedCandidateState, rebasedFromID)
	}

	// Enforce ownership boundary first: an assigned parent (legacy OR candidate)
	// ALWAYS requires an assigned child with matching owner_path, and a candidate
	// child cannot rebase a historical legacy parent.
	if parentHasAssign {
		if effectiveAssign == nil {
			return "", fmt.Errorf("%w: unassigned/nil commit cannot retire assigned rebase parent %s (%s)",
				ErrOwnershipConflict, rebasedFromID, parentAssign.OwnerPath)
		}
		if err := parentAssign.Validate(); err != nil {
			return "", err
		}
		if parentAssign.OwnerPath != effectiveAssign.OwnerPath {
			return "", fmt.Errorf("%w: rebase parent %s owned by %s (child %s)",
				ErrOwnershipConflict, rebasedFromID, parentAssign.OwnerPath, effectiveAssign.OwnerPath)
		}
	} else if effectiveAssign != nil && effectiveAssign.OwnerPath == OwnerPathCandidate {
		return "", fmt.Errorf("%w: candidate commit cannot rebase historical legacy parent %s", ErrOwnershipConflict, rebasedFromID)
	}

	// Verify eligible parent state before allowing retirement.
	expectedParentStatus := DecisionStalePendingRebase
	if parentIsCandidate {
		expectedParentStatus = DecisionCandidateStalePendingRebase
	}
	if parentStatus != string(expectedParentStatus) {
		return "", fmt.Errorf("%w: rebase parent %s in ineligible state %q (expected %q)",
			ErrAssignmentConflict, rebasedFromID, parentStatus, expectedParentStatus)
	}

	// Verify actual parent event lineage so a child bound to parent A can never
	// retire an unrelated same-pin parent B.
	if parentTrigSrc != string(triggerSource) {
		return "", fmt.Errorf("%w: rebase parent %s trigger_source mismatch (parent %q, child %q)",
			ErrAssignmentConflict, rebasedFromID, parentTrigSrc, triggerSource)
	}
	if triggerEventID == parentTrigEventID {
		return "", fmt.Errorf("%w: rebase child trigger_event_id %q must differ from parent", ErrAssignmentConflict, triggerEventID)
	}
	parentRootEventID := baseTriggerEventID(parentTrigEventID)
	if parentHasAssign && parentAssign.LogicalParentEventID != "" && parentAssign.LogicalParentEventID != parentRootEventID {
		return "", fmt.Errorf("%w: rebase parent %s has inconsistent logical_parent %q vs root %q",
			ErrMalformedCandidateState, rebasedFromID, parentAssign.LogicalParentEventID, parentRootEventID)
	}
	if baseTriggerEventID(triggerEventID) != parentRootEventID {
		return "", fmt.Errorf("%w: rebase child trigger %q does not match parent %s root lineage %q",
			ErrAssignmentConflict, triggerEventID, rebasedFromID, parentRootEventID)
	}

	// Verify immutable epoch, pins, request digest, and logical_parent binding.
	if parentHasAssign {
		if parentAssign.OwnerEpoch != effectiveAssign.OwnerEpoch {
			return "", fmt.Errorf("%w: rebase parent %s owner_epoch mismatch (parent %d, child %d)",
				ErrAssignmentConflict, rebasedFromID, parentAssign.OwnerEpoch, effectiveAssign.OwnerEpoch)
		}
		if parentAssign.GraphPin != effectiveAssign.GraphPin || parentAssign.ProfilePin != effectiveAssign.ProfilePin {
			return "", fmt.Errorf("%w: rebase parent %s pin mismatch", ErrAssignmentConflict, rebasedFromID)
		}
		if parentAssign.RequestDigest != effectiveAssign.RequestDigest {
			return "", fmt.Errorf("%w: rebase parent %s request_digest mismatch", ErrAssignmentConflict, rebasedFromID)
		}
		if effectiveAssign.LogicalParentEventID != parentRootEventID {
			return "", fmt.Errorf("%w: rebase child logical_parent %q does not match parent %s root %q",
				ErrAssignmentConflict, effectiveAssign.LogicalParentEventID, rebasedFromID, parentRootEventID)
		}
	} else if effectiveAssign != nil && effectiveAssign.LogicalParentEventID != "" && effectiveAssign.LogicalParentEventID != parentRootEventID {
		return "", fmt.Errorf("%w: rebase child logical_parent %q does not match historical parent %s root %q",
			ErrAssignmentConflict, effectiveAssign.LogicalParentEventID, rebasedFromID, parentRootEventID)
	}
	return expectedParentStatus, nil
}
