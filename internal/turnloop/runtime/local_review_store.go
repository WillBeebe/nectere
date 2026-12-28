package runtime

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func deriveLocalReviewDutyKey(swarmID, taskName string, gen uint64, witness string) string {
	return fmt.Sprintf("local-review:%s:%s:%d:%s",
		strings.TrimSpace(swarmID), strings.TrimSpace(taskName), gen, strings.TrimSpace(witness))
}

func computeLocalReviewScopeDigest(swarmID, taskName string, gen uint64, witness, witnessConv string) string {
	h := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%d|%s|%s", swarmID, taskName, gen, witness, witnessConv)))
	return hex.EncodeToString(h[:])
}

// ExpectedLocalReviewClientMessageID returns the canonical transport
// client_message_id bound to materOpID.
func ExpectedLocalReviewClientMessageID(materOpID string) string {
	return "nectere-n04-" + materOpID
}

// ComputeLocalReviewReceiptDigest returns the canonical length-prefixed SHA-256
// digest over the immutable identity, client_message_id, status, and
// receipt_ref of rc. It always hashes rc's fields and never returns a
// caller-supplied rc.ReceiptDigest unchecked.
func ComputeLocalReviewReceiptDigest(rc LocalReviewReceipt) string {
	h := sha256.New()
	writeField := func(v string) {
		_, _ = fmt.Fprintf(h, "%d:%s|", len(v), v)
	}
	writeField(rc.MaterOpID)
	writeField(rc.DecisionID)
	writeField(rc.ActionID)
	writeField(rc.SwarmID)
	writeField(rc.TaskName)
	writeField(fmt.Sprintf("%d", rc.TaskGeneration))
	writeField(rc.WitnessName)
	writeField(rc.WitnessConvID)
	writeField(fmt.Sprintf("%d", rc.WitnessEnrollmentNs))
	writeField(rc.ClientMessageID)
	writeField(string(rc.Status))
	writeField(rc.ReceiptRef)
	return hex.EncodeToString(h.Sum(nil))
}

func hasNonEmptyExact(v string) bool {
	return v != "" && strings.TrimSpace(v) == v
}

func isTerminalBindingState(st string) bool {
	return st == localReviewBindingApplied || st == localReviewBindingRejected || st == localReviewBindingStale
}

func isTerminalMappingState(st ActionMappingState) bool {
	return st == MappingApplied || st == MappingRejected || st == MappingStale || st == MappingUnknown
}

func validateLocalReviewBindingIdentity(b LocalReviewBinding) error {
	if !hasNonEmptyExact(b.MaterOpID) || !hasNonEmptyExact(b.DecisionID) ||
		!hasNonEmptyExact(b.ActionID) || !hasNonEmptyExact(b.SwarmID) ||
		!hasNonEmptyExact(b.TaskName) || b.TaskGeneration == 0 ||
		!hasNonEmptyExact(b.WitnessName) || !hasNonEmptyExact(b.WitnessConvID) ||
		b.WitnessEnrollmentNs <= 0 {
		return fmt.Errorf("%w: incomplete local review binding identity for %s", ErrMalformedCandidateState, b.MaterOpID)
	}
	if b.MaterOpID != DeriveMaterOperationID(b.SwarmID, b.DecisionID, b.ActionID) {
		return fmt.Errorf("%w: local review binding mater_op_id mismatch for %s", ErrMalformedCandidateState, b.MaterOpID)
	}
	return nil
}

func validateLocalReviewReceiptShape(rc LocalReviewReceipt) error {
	if !hasNonEmptyExact(rc.MaterOpID) || !hasNonEmptyExact(rc.DecisionID) ||
		!hasNonEmptyExact(rc.ActionID) || !hasNonEmptyExact(rc.SwarmID) ||
		!hasNonEmptyExact(rc.TaskName) || rc.TaskGeneration == 0 ||
		!hasNonEmptyExact(rc.WitnessName) || !hasNonEmptyExact(rc.WitnessConvID) ||
		rc.WitnessEnrollmentNs <= 0 || !hasNonEmptyExact(rc.ClientMessageID) ||
		!hasNonEmptyExact(rc.ReceiptRef) || !hasNonEmptyExact(rc.ReceiptDigest) {
		return fmt.Errorf("%w: receipt missing required immutable identity, client_message_id, receipt_ref, or receipt_digest", ErrReceiptConflict)
	}
	if rc.MaterOpID != DeriveMaterOperationID(rc.SwarmID, rc.DecisionID, rc.ActionID) {
		return fmt.Errorf("%w: receipt mater_op_id does not match (swarm,decision,action) tuple", ErrReceiptConflict)
	}
	if rc.ClientMessageID != ExpectedLocalReviewClientMessageID(rc.MaterOpID) {
		return fmt.Errorf("%w: receipt client_message_id mismatch for %s", ErrReceiptConflict, rc.MaterOpID)
	}
	if rc.Status != contract.ApplyApplied && rc.Status != contract.ApplyRejected && rc.Status != contract.ApplyStale {
		return fmt.Errorf("%w: verified terminal receipt status must be applied, rejected, or stale (got %q)", ErrReceiptConflict, rc.Status)
	}
	if !rc.Reason.Valid() {
		return fmt.Errorf("%w: receipt reason %q is invalid for %s", ErrReceiptConflict, rc.Reason, rc.MaterOpID)
	}
	if rc.ReceiptDigest != ComputeLocalReviewReceiptDigest(rc) {
		return fmt.Errorf("%w: receipt_digest mismatch for %s", ErrReceiptConflict, rc.MaterOpID)
	}
	return nil
}

func validateReceiptMatchesBinding(rc LocalReviewReceipt, b LocalReviewBinding) error {
	if b.MaterOpID != rc.MaterOpID ||
		b.DecisionID != rc.DecisionID ||
		b.ActionID != rc.ActionID ||
		b.SwarmID != rc.SwarmID ||
		b.TaskName != rc.TaskName ||
		b.TaskGeneration != rc.TaskGeneration ||
		b.WitnessName != rc.WitnessName ||
		b.WitnessConvID != rc.WitnessConvID ||
		b.WitnessEnrollmentNs != rc.WitnessEnrollmentNs ||
		rc.ClientMessageID != ExpectedLocalReviewClientMessageID(b.MaterOpID) {
		return fmt.Errorf("%w: receipt tuple mismatch against binding %s (%s/%s gen=%d witness=%s)",
			ErrReceiptConflict, b.MaterOpID, b.SwarmID, b.TaskName, b.TaskGeneration, b.WitnessName)
	}
	return nil
}

func receiptsEqualExact(a, b LocalReviewReceipt) bool {
	return a.MaterOpID == b.MaterOpID &&
		a.DecisionID == b.DecisionID &&
		a.ActionID == b.ActionID &&
		a.SwarmID == b.SwarmID &&
		a.TaskName == b.TaskName &&
		a.TaskGeneration == b.TaskGeneration &&
		a.WitnessName == b.WitnessName &&
		a.WitnessConvID == b.WitnessConvID &&
		a.WitnessEnrollmentNs == b.WitnessEnrollmentNs &&
		a.ClientMessageID == b.ClientMessageID &&
		a.Status == b.Status &&
		a.Reason == b.Reason &&
		a.ReceiptRef == b.ReceiptRef &&
		a.ReceiptDigest == b.ReceiptDigest
}

func (s *OutboxStore) recordLocalReviewOptInCutover(ctx context.Context, nowUTC time.Time) (int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrServiceClosed
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, wrapStorageErr("begin local review cutover tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()
	if _, err := tx.ExecContext(ctx, `
INSERT INTO turnloop_local_review_cutover (id, cutover_decision_seq, created_at_ns)
SELECT 1, COALESCE((SELECT MAX(seq_order) FROM decisions), 0), ?
ON CONFLICT(id) DO NOTHING`, nowUTC.UTC().UnixNano()); err != nil {
		return 0, wrapStorageErr("insert local review cutover", err)
	}
	var seq int64
	if err := tx.QueryRowContext(ctx, `SELECT cutover_decision_seq FROM turnloop_local_review_cutover WHERE id = 1`).Scan(&seq); err != nil {
		return 0, wrapStorageErr("read local review cutover", err)
	}
	if err := tx.Commit(); err != nil {
		return 0, wrapStorageErr("commit local review cutover", err)
	}
	tx = nil
	return seq, nil
}

func (s *OutboxStore) isSwarmEligibleForNewLocalReview(ctx context.Context, swarmID string) (bool, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, "", ErrServiceClosed
	}
	var cutoverSeq sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT cutover_decision_seq FROM turnloop_local_review_cutover WHERE id = 1`).Scan(&cutoverSeq); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, "", wrapStorageErr("query local review cutover", err)
	}
	if cutoverSeq.Valid && cutoverSeq.Int64 > 0 {
		var priorCnt int
		if err := s.db.QueryRowContext(ctx, `
SELECT COUNT(1) FROM decisions WHERE swarm_id = ? AND seq_order <= ?`,
			swarmID, cutoverSeq.Int64).Scan(&priorCnt); err != nil {
			return false, "", wrapStorageErr("query pre-cutover swarm decisions", err)
		}
		if priorCnt > 0 {
			return false, "pre-existing swarm predates local review opt-in cutover", nil
		}
	}
	var legacyVerifyCnt int
	if err := s.db.QueryRowContext(ctx, `
SELECT COUNT(1)
FROM action_outbox a
LEFT JOIN execution_assignments ea
  ON ea.swarm_id = (SELECT d.swarm_id FROM decisions d WHERE d.decision_id = a.decision_id)
 AND ea.trigger_source = (SELECT d.trigger_source FROM decisions d WHERE d.decision_id = a.decision_id)
 AND ea.trigger_event_id = (SELECT d.trigger_event_id FROM decisions d WHERE d.decision_id = a.decision_id)
WHERE a.swarm_id = ?
  AND (ea.owner_path IS NULL OR ea.owner_path = 'legacy')
  AND a.action_json LIKE '%"kind":"start_verification"%'`,
		swarmID).Scan(&legacyVerifyCnt); err != nil {
		return false, "", wrapStorageErr("query prior legacy verifications", err)
	}
	if legacyVerifyCnt > 0 {
		return false, "swarm already ran legacy verification", nil
	}
	var openLegacyCnt int
	if err := s.db.QueryRowContext(ctx, `
SELECT COUNT(1)
FROM decisions d
LEFT JOIN execution_assignments ea
  ON ea.swarm_id = d.swarm_id AND ea.trigger_source = d.trigger_source AND ea.trigger_event_id = d.trigger_event_id
WHERE d.swarm_id = ?
  AND (ea.owner_path IS NULL OR ea.owner_path = 'legacy')
  AND d.status IN ('committed', 'stale_pending_rebase')`,
		swarmID).Scan(&openLegacyCnt); err != nil {
		return false, "", wrapStorageErr("query open legacy decisions", err)
	}
	if openLegacyCnt > 0 {
		return false, "swarm has open legacy decisions", nil
	}
	return true, "", nil
}

func (s *OutboxStore) LoadLocalReviewBinding(ctx context.Context, decisionID, actionID string) (LocalReviewBinding, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return LocalReviewBinding{}, false, ErrServiceClosed
	}
	return loadLocalReviewBindingQuery(ctx, s.db, decisionID, actionID)
}

func loadLocalReviewBindingQuery(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, decisionID, actionID string) (LocalReviewBinding, bool, error) {
	var (
		b         LocalReviewBinding
		taskGen   int64
		createdNs int64
		updatedNs int64
	)
	err := q.QueryRowContext(ctx, `
SELECT decision_id, action_id, mater_op_id, swarm_id, duty_key,
	task_name, task_generation, task_report_hash, author_member,
	witness_name, witness_conv_id, witness_enrollment_ns,
	policy_version, actor_role, scope_digest, state, blocked_reason,
	receipt_ref, receipt_digest, attempt_count, created_at_ns, updated_at_ns
FROM turnloop_local_review_bindings
WHERE decision_id = ? AND action_id = ?`, decisionID, actionID).Scan(
		&b.DecisionID, &b.ActionID, &b.MaterOpID, &b.SwarmID, &b.DutyKey,
		&b.TaskName, &taskGen, &b.TaskReportHash, &b.AuthorMember,
		&b.WitnessName, &b.WitnessConvID, &b.WitnessEnrollmentNs,
		&b.PolicyVersion, &b.ActorRole, &b.ScopeDigest, &b.State, &b.BlockedReason,
		&b.ReceiptRef, &b.ReceiptDigest, &b.AttemptCount, &createdNs, &updatedNs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return LocalReviewBinding{}, false, nil
	}
	if err != nil {
		return LocalReviewBinding{}, false, wrapStorageErr("load local review binding", err)
	}
	b.TaskGeneration = uint64(max(0, taskGen))
	b.CreatedAtUTC = time.Unix(0, createdNs).UTC()
	b.UpdatedAtUTC = time.Unix(0, updatedNs).UTC()
	return b, true, nil
}

func (s *OutboxStore) loadLocalReviewBindingByMaterOp(ctx context.Context, materOpID string) (LocalReviewBinding, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return LocalReviewBinding{}, false, ErrServiceClosed
	}
	return loadLocalReviewBindingByMaterOpQuery(ctx, s.db, materOpID)
}

func loadLocalReviewBindingByMaterOpQuery(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, materOpID string) (LocalReviewBinding, bool, error) {
	var decID, actID string
	err := q.QueryRowContext(ctx, `
SELECT decision_id, action_id FROM turnloop_local_review_bindings WHERE mater_op_id = ?`,
		materOpID).Scan(&decID, &actID)
	if errors.Is(err, sql.ErrNoRows) {
		return LocalReviewBinding{}, false, nil
	}
	if err != nil {
		return LocalReviewBinding{}, false, wrapStorageErr("lookup local review binding by mater_op_id", err)
	}
	return loadLocalReviewBindingQuery(ctx, q, decID, actID)
}

func loadLocalReviewReceiptQuery(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, materOpID string) (LocalReviewReceipt, bool, error) {
	var (
		prev            LocalReviewReceipt
		prevGen, prevNs int64
	)
	err := q.QueryRowContext(ctx, `
SELECT mater_op_id, decision_id, action_id, swarm_id, task_name, task_generation,
	witness_name, witness_conv_id, witness_enrollment_ns, client_message_id,
	status, reason, receipt_ref, receipt_digest, recorded_at_ns
FROM turnloop_local_review_receipts WHERE mater_op_id = ?`, materOpID).Scan(
		&prev.MaterOpID, &prev.DecisionID, &prev.ActionID, &prev.SwarmID, &prev.TaskName, &prevGen,
		&prev.WitnessName, &prev.WitnessConvID, &prev.WitnessEnrollmentNs, &prev.ClientMessageID,
		&prev.Status, &prev.Reason, &prev.ReceiptRef, &prev.ReceiptDigest, &prevNs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return LocalReviewReceipt{}, false, nil
	}
	if err != nil {
		return LocalReviewReceipt{}, false, wrapStorageErr("query prior local review receipt", err)
	}
	prev.TaskGeneration = uint64(max(0, prevGen))
	prev.RecordedAtUTC = time.Unix(0, prevNs).UTC()
	return prev, true, nil
}

func hasLocalReviewBindingTx(ctx context.Context, tx *sql.Tx, decisionID, actionID string) (bool, error) {
	var cnt int
	if err := tx.QueryRowContext(ctx, `
SELECT COUNT(1) FROM turnloop_local_review_bindings WHERE decision_id = ? AND action_id = ?`,
		decisionID, actionID).Scan(&cnt); err != nil {
		return false, wrapStorageErr("check local review binding existence", err)
	}
	return cnt > 0, nil
}

func hasDecisionLocalReviewBindingTx(ctx context.Context, tx *sql.Tx, decisionID string) (bool, error) {
	var cnt int
	if err := tx.QueryRowContext(ctx, `
SELECT COUNT(1) FROM turnloop_local_review_bindings WHERE decision_id = ?`,
		decisionID).Scan(&cnt); err != nil {
		return false, wrapStorageErr("check decision local review binding existence", err)
	}
	return cnt > 0, nil
}

func findOpenDutyBindingConflictTx(ctx context.Context, tx *sql.Tx, swarmID, taskName string, taskGen uint64, excludeDecisionID, excludeActionID string) (LocalReviewBinding, bool, error) {
	var (
		conflictDecID string
		conflictActID string
	)
	var err error
	if taskGen > 0 {
		err = tx.QueryRowContext(ctx, `
SELECT decision_id, action_id
FROM turnloop_local_review_bindings
WHERE swarm_id = ? AND task_name = ? AND task_generation = ?
  AND state IN ('admitted', 'sending', 'held', 'blocked')
  AND NOT (decision_id = ? AND action_id = ?)
LIMIT 1`, swarmID, taskName, int64(taskGen), excludeDecisionID, excludeActionID).Scan(&conflictDecID, &conflictActID)
	} else {
		err = tx.QueryRowContext(ctx, `
SELECT decision_id, action_id
FROM turnloop_local_review_bindings
WHERE swarm_id = ? AND task_name = ?
  AND state IN ('admitted', 'sending', 'held', 'blocked')
  AND NOT (decision_id = ? AND action_id = ?)
LIMIT 1`, swarmID, taskName, excludeDecisionID, excludeActionID).Scan(&conflictDecID, &conflictActID)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return LocalReviewBinding{}, false, nil
	}
	if err != nil {
		return LocalReviewBinding{}, false, wrapStorageErr("query conflicting open local review duty", err)
	}
	return loadLocalReviewBindingQuery(ctx, tx, conflictDecID, conflictActID)
}

func (s *OutboxStore) HasOpenLocalReviewDuty(ctx context.Context, swarmID, taskName string, taskGen uint64, excludeDecisionID, excludeActionID string) (LocalReviewBinding, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return LocalReviewBinding{}, false, ErrServiceClosed
	}
	var (
		decID string
		actID string
		err   error
	)
	if taskGen > 0 {
		err = s.db.QueryRowContext(ctx, `
SELECT decision_id, action_id
FROM turnloop_local_review_bindings
WHERE swarm_id = ? AND task_name = ? AND task_generation = ?
  AND state IN ('admitted', 'sending', 'held', 'blocked')
  AND NOT (decision_id = ? AND action_id = ?)
LIMIT 1`, swarmID, taskName, int64(taskGen), excludeDecisionID, excludeActionID).Scan(&decID, &actID)
	} else {
		err = s.db.QueryRowContext(ctx, `
SELECT decision_id, action_id
FROM turnloop_local_review_bindings
WHERE swarm_id = ? AND task_name = ?
  AND state IN ('admitted', 'sending', 'held', 'blocked')
  AND NOT (decision_id = ? AND action_id = ?)
LIMIT 1`, swarmID, taskName, excludeDecisionID, excludeActionID).Scan(&decID, &actID)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return LocalReviewBinding{}, false, nil
	}
	if err != nil {
		return LocalReviewBinding{}, false, wrapStorageErr("query open local review duty", err)
	}
	return loadLocalReviewBindingQuery(ctx, s.db, decID, actID)
}

// ListOpenLocalReviewDuties returns all open (admitted, sending, held, blocked)
// candidate local-review bindings for swarmID, excluding (excludeDecisionID,
// excludeActionID).
func (s *OutboxStore) ListOpenLocalReviewDuties(ctx context.Context, swarmID, excludeDecisionID, excludeActionID string) ([]LocalReviewBinding, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrServiceClosed
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT decision_id, action_id
FROM turnloop_local_review_bindings
WHERE swarm_id = ?
  AND state IN ('admitted', 'sending', 'held', 'blocked')
  AND NOT (decision_id = ? AND action_id = ?)
ORDER BY created_at_ns ASC, decision_id ASC, action_id ASC`,
		swarmID, excludeDecisionID, excludeActionID)
	if err != nil {
		return nil, wrapStorageErr("list open local review duties", err)
	}
	type pair struct{ decID, actID string }
	var pairs []pair
	for rows.Next() {
		var p pair
		if sErr := rows.Scan(&p.decID, &p.actID); sErr != nil {
			_ = rows.Close()
			return nil, wrapStorageErr("scan open local review duty", sErr)
		}
		pairs = append(pairs, p)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, wrapStorageErr("iterate open local review duties", err)
	}
	_ = rows.Close()
	out := make([]LocalReviewBinding, 0, len(pairs))
	for _, p := range pairs {
		b, found, lErr := loadLocalReviewBindingQuery(ctx, s.db, p.decID, p.actID)
		if lErr != nil {
			return nil, lErr
		}
		if found {
			out = append(out, b)
		}
	}
	return out, nil
}

func insertLocalReviewBindingTx(ctx context.Context, tx *sql.Tx, b LocalReviewBinding) error {
	if b.State != localReviewBindingBlocked {
		if conflict, hasConf, cErr := findOpenDutyBindingConflictTx(ctx, tx, b.SwarmID, b.TaskName, b.TaskGeneration, b.DecisionID, b.ActionID); cErr != nil {
			return cErr
		} else if hasConf {
			return fmt.Errorf("%w: duty %s/%s (gen %d) already locked by %s/%s (state=%s)",
				ErrDutyLockedByPendingOp, b.SwarmID, b.TaskName, b.TaskGeneration, conflict.DecisionID, conflict.ActionID, conflict.State)
		}
	}
	ts := b.UpdatedAtUTC.UTC().UnixNano()
	if ts == 0 {
		ts = time.Now().UTC().UnixNano()
	}
	cts := b.CreatedAtUTC.UTC().UnixNano()
	if cts == 0 {
		cts = ts
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO turnloop_local_review_bindings (
	decision_id, action_id, mater_op_id, swarm_id, duty_key,
	task_name, task_generation, task_report_hash, author_member,
	witness_name, witness_conv_id, witness_enrollment_ns,
	policy_version, actor_role, scope_digest, state, blocked_reason,
	receipt_ref, receipt_digest, attempt_count, created_at_ns, updated_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(decision_id, action_id) DO NOTHING`,
		b.DecisionID, b.ActionID, b.MaterOpID, b.SwarmID, b.DutyKey,
		b.TaskName, int64(b.TaskGeneration), b.TaskReportHash, b.AuthorMember,
		b.WitnessName, b.WitnessConvID, b.WitnessEnrollmentNs,
		b.PolicyVersion, b.ActorRole, b.ScopeDigest, b.State, b.BlockedReason,
		b.ReceiptRef, b.ReceiptDigest, b.AttemptCount, cts, ts); err != nil {
		return wrapStorageErr("insert local review binding", err)
	}
	existing, found, err := loadLocalReviewBindingQuery(ctx, tx, b.DecisionID, b.ActionID)
	if err != nil {
		return err
	}
	if !found || existing.ScopeDigest != b.ScopeDigest || existing.MaterOpID != b.MaterOpID || existing.DutyKey != b.DutyKey {
		return fmt.Errorf("%w: binding mismatch for %s/%s", ErrMappingConflict, b.DecisionID, b.ActionID)
	}
	return nil
}

func markLocalReviewDutyBlockedTx(ctx context.Context, tx *sql.Tx, decisionID, actionID, reason string, ts int64) error {
	if _, err := tx.ExecContext(ctx, `
UPDATE turnloop_local_review_bindings
SET state = 'blocked', blocked_reason = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?`, reason, ts, decisionID, actionID); err != nil {
		return wrapStorageErr("mark local review binding blocked", err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE action_operation_mappings
SET state = 'held', updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?`, ts, decisionID, actionID); err != nil {
		return wrapStorageErr("mark mapping held on blocked duty", err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE action_outbox
SET status = ?, reason = ?, receipt_ref = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?
  AND status NOT IN ('applied', 'rejected', 'stale', 'unknown')`,
		string(OutboxCandidateSending), string(contract.ReasonAuthorityExceeded),
		"blocked:"+sanitizeReasonRef(reason), ts, decisionID, actionID); err != nil {
		return wrapStorageErr("mark outbox sending on blocked duty", err)
	}
	return nil
}

func holdUnresolvedLocalReviewTx(
	ctx context.Context,
	tx *sql.Tx,
	b LocalReviewBinding,
	curOutStatus string,
	mapping ActionOperationMapping,
	hasMap bool,
	hasPrev bool,
	why string,
	ts int64,
	includeAdmitted bool,
) error {
	if b.State == localReviewBindingBlocked ||
		isTerminalBindingState(b.State) ||
		OutboxActionStatus(curOutStatus).IsTerminal() ||
		(hasMap && isTerminalMappingState(mapping.State)) ||
		hasPrev {
		return nil
	}
	if !includeAdmitted && b.State == localReviewBindingAdmitted {
		return nil
	}
	reason := sanitizeReasonRef(why)
	if includeAdmitted {
		if _, err := tx.ExecContext(ctx, `
UPDATE turnloop_local_review_bindings
SET state = 'held', blocked_reason = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?
  AND state IN ('admitted', 'sending', 'held')`, reason, ts, b.DecisionID, b.ActionID); err != nil {
			return wrapStorageErr("hold unresolved local review binding", err)
		}
		if hasMap {
			if _, err := tx.ExecContext(ctx, `
UPDATE action_operation_mappings
SET state = 'held', updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?
  AND state IN ('admitted', 'sending', 'held')`, ts, b.DecisionID, b.ActionID); err != nil {
				return wrapStorageErr("hold unresolved local review mapping", err)
			}
		}
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE turnloop_local_review_bindings
SET state = 'held', blocked_reason = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?
  AND state IN ('sending', 'held')`, reason, ts, b.DecisionID, b.ActionID); err != nil {
		return wrapStorageErr("hold in-flight local review binding", err)
	}
	if hasMap {
		if _, err := tx.ExecContext(ctx, `
UPDATE action_operation_mappings
SET state = 'held', updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?
  AND state IN ('sending', 'held')`, ts, b.DecisionID, b.ActionID); err != nil {
			return wrapStorageErr("hold in-flight local review mapping", err)
		}
	}
	return nil
}

func (s *OutboxStore) holdUnresolvedLocalReview(ctx context.Context, materOpID, why string, nowUTC time.Time, includeAdmitted bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !hasNonEmptyExact(materOpID) {
		return nil
	}
	ts := nowUTC.UTC().UnixNano()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrServiceClosed
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return wrapStorageErr("begin hold unresolved local review tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()
	b, found, err := loadLocalReviewBindingByMaterOpQuery(ctx, tx, materOpID)
	if err != nil || !found {
		return err
	}
	var curOutStatus string
	if err := tx.QueryRowContext(ctx, `
SELECT status FROM action_outbox WHERE decision_id = ? AND action_id = ?`,
		b.DecisionID, b.ActionID).Scan(&curOutStatus); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return wrapStorageErr("read outbox status for hold", err)
	}
	mapping, hasMap, err := loadActionOperationMappingQuery(ctx, tx, b.DecisionID, b.ActionID)
	if err != nil {
		return err
	}
	_, hasPrev, err := loadLocalReviewReceiptQuery(ctx, tx, materOpID)
	if err != nil {
		return err
	}
	if err := holdUnresolvedLocalReviewTx(ctx, tx, b, curOutStatus, mapping, hasMap, hasPrev, why, ts, includeAdmitted); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return wrapStorageErr("commit hold unresolved local review tx", err)
	}
	tx = nil
	return nil
}

// settleVerifiedLocalReviewReceipt atomically persists a receiver-verified
// terminal receipt against its durable local review binding. It is intentionally
// unexported so callers cannot bypass Service-level receiver verification.
// Exact duplicate repeats return (false, nil). Conflicting, incomplete, or
// mismatched receipts preserve verified terminal accounting untouched (zero
// writes) and hold unresolved records before returning ErrReceiptConflict.
func (s *OutboxStore) settleVerifiedLocalReviewReceipt(ctx context.Context, rc LocalReviewReceipt) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !hasNonEmptyExact(rc.MaterOpID) {
		return false, fmt.Errorf("%w: mater_op_id is required", ErrReceiptConflict)
	}
	if rc.RecordedAtUTC.IsZero() {
		rc.RecordedAtUTC = time.Now().UTC()
	}
	ts := rc.RecordedAtUTC.UTC().UnixNano()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, ErrServiceClosed
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, wrapStorageErr("begin settle verified local review receipt tx", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	b, found, err := loadLocalReviewBindingByMaterOpQuery(ctx, tx, rc.MaterOpID)
	if err != nil {
		return false, err
	}
	if !found {
		return false, fmt.Errorf("%w: unknown mater_op_id %s", ErrReceiptConflict, rc.MaterOpID)
	}
	if b.State == localReviewBindingBlocked {
		return false, fmt.Errorf("%w: cannot settle blocked local review duty %s", ErrCandidateDutyBlocked, b.MaterOpID)
	}

	var curOutStatus string
	var curOutAttempts int
	if err := tx.QueryRowContext(ctx, `
SELECT status, attempts FROM action_outbox WHERE decision_id = ? AND action_id = ?`,
		b.DecisionID, b.ActionID).Scan(&curOutStatus, &curOutAttempts); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, fmt.Errorf("%w: missing outbox row for local review binding %s", ErrMalformedCandidateState, rc.MaterOpID)
		}
		return false, wrapStorageErr("read outbox row for local review settlement", err)
	}
	mapping, hasMap, err := loadActionOperationMappingQuery(ctx, tx, b.DecisionID, b.ActionID)
	if err != nil {
		return false, err
	}
	prev, hasPrev, err := loadLocalReviewReceiptQuery(ctx, tx, rc.MaterOpID)
	if err != nil {
		return false, err
	}
	alreadyTerminal := isTerminalBindingState(b.State) ||
		OutboxActionStatus(curOutStatus).IsTerminal() ||
		(hasMap && isTerminalMappingState(mapping.State)) ||
		hasPrev

	rejectConflict := func(whyErr error) (bool, error) {
		if alreadyTerminal {
			// Preserve verified terminal accounting untouched; defer rolls back.
			return false, whyErr
		}
		if hErr := holdUnresolvedLocalReviewTx(ctx, tx, b, curOutStatus, mapping, hasMap, hasPrev, whyErr.Error(), ts, true); hErr != nil {
			return false, hErr
		}
		if cErr := tx.Commit(); cErr != nil {
			return false, wrapStorageErr("commit hold on receipt conflict", cErr)
		}
		tx = nil
		return false, whyErr
	}

	if shapeErr := validateLocalReviewReceiptShape(rc); shapeErr != nil {
		return rejectConflict(shapeErr)
	}
	if bErr := validateLocalReviewBindingIdentity(b); bErr != nil {
		return false, bErr
	}
	if matchErr := validateReceiptMatchesBinding(rc, b); matchErr != nil {
		return rejectConflict(matchErr)
	}

	if hasPrev {
		if receiptsEqualExact(prev, rc) {
			return false, nil
		}
		return false, fmt.Errorf("%w: contradictory receipt for %s: have (%s,%s,%s,%s) got (%s,%s,%s,%s)",
			ErrReceiptConflict, rc.MaterOpID,
			prev.Status, prev.Reason, prev.ReceiptRef, prev.ReceiptDigest,
			rc.Status, rc.Reason, rc.ReceiptRef, rc.ReceiptDigest)
	}
	if alreadyTerminal {
		return false, fmt.Errorf("%w: local review %s already terminal (binding=%s outbox=%s)",
			ErrReceiptConflict, rc.MaterOpID, b.State, curOutStatus)
	}
	if curOutAttempts <= 0 || curOutStatus != string(OutboxCandidateSending) ||
		(b.State != localReviewBindingSending && b.State != localReviewBindingHeld) {
		return rejectConflict(fmt.Errorf("%w: cannot settle unsent local review %s (binding=%s outbox=%s attempts=%d)",
			ErrReceiptConflict, rc.MaterOpID, b.State, curOutStatus, curOutAttempts))
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO turnloop_local_review_receipts (
	mater_op_id, decision_id, action_id, swarm_id, task_name, task_generation,
	witness_name, witness_conv_id, witness_enrollment_ns, client_message_id,
	status, reason, receipt_ref, receipt_digest, recorded_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rc.MaterOpID, b.DecisionID, b.ActionID, b.SwarmID, b.TaskName, int64(b.TaskGeneration),
		b.WitnessName, b.WitnessConvID, b.WitnessEnrollmentNs, rc.ClientMessageID,
		string(rc.Status), string(rc.Reason), rc.ReceiptRef, rc.ReceiptDigest, ts); err != nil {
		return false, wrapStorageErr("insert verified local review receipt", err)
	}

	res := contract.ActionResult{
		DecisionID: b.DecisionID,
		ActionID:   b.ActionID,
		Status:     rc.Status,
		Reason:     rc.Reason,
		ReceiptRef: rc.ReceiptRef,
		RecordedAt: rc.RecordedAtUTC,
	}
	resJSON, err := jsonMarshalCompact(res)
	if err != nil {
		return false, fmt.Errorf("%w: marshal late receipt result: %v", ErrStorageFailure, err)
	}
	outStatus := mapApplyStatusToOutbox(rc.Status)
	mapState := mapApplyStatusToMappingState(rc.Status)
	bindState := mapApplyStatusToBindingState(rc.Status)

	outTag, err := tx.ExecContext(ctx, `
UPDATE action_outbox
SET status = ?, reason = ?, receipt_ref = ?, result_json = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ? AND status = ?`,
		string(outStatus), string(rc.Reason), rc.ReceiptRef, resJSON, ts,
		b.DecisionID, b.ActionID, string(OutboxCandidateSending))
	if err != nil {
		return false, wrapStorageErr("settle outbox from verified receipt", err)
	}
	if n, _ := outTag.RowsAffected(); n != 1 {
		return false, fmt.Errorf("%w: outbox settlement affected %d rows for %s", ErrReceiptConflict, n, rc.MaterOpID)
	}
	if hasMap {
		mTag, err := tx.ExecContext(ctx, `
UPDATE action_operation_mappings
SET state = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ? AND state IN ('admitted', 'sending', 'held')`,
			string(mapState), ts, b.DecisionID, b.ActionID)
		if err != nil {
			return false, wrapStorageErr("settle mapping from verified receipt", err)
		}
		if n, _ := mTag.RowsAffected(); n != 1 {
			return false, fmt.Errorf("%w: mapping settlement affected %d rows for %s", ErrReceiptConflict, n, rc.MaterOpID)
		}
	}
	bTag, err := tx.ExecContext(ctx, `
UPDATE turnloop_local_review_bindings
SET state = ?, blocked_reason = '', receipt_ref = ?, receipt_digest = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ? AND state IN ('sending', 'held')`,
		bindState, rc.ReceiptRef, rc.ReceiptDigest, ts, b.DecisionID, b.ActionID)
	if err != nil {
		return false, wrapStorageErr("settle local review binding", err)
	}
	if n, _ := bTag.RowsAffected(); n != 1 {
		return false, fmt.Errorf("%w: binding settlement affected %d rows for %s", ErrReceiptConflict, n, rc.MaterOpID)
	}
	decStatus := DecisionSettled
	if rc.Status == contract.ApplyRejected {
		decStatus = DecisionPartialFailure
	} else if rc.Status == contract.ApplyStale {
		decStatus = DecisionStaleExhausted
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE decisions SET status = ?, updated_at_ns = ?
WHERE decision_id = ? AND status IN (?, ?)`,
		string(decStatus), ts, b.DecisionID,
		string(DecisionCandidateCommitted), string(DecisionCandidateStalePendingRebase)); err != nil {
		return false, wrapStorageErr("settle decision from verified receipt", err)
	}

	if err := tx.Commit(); err != nil {
		return false, wrapStorageErr("commit settled verified receipt tx", err)
	}
	tx = nil
	return true, nil
}

func mapApplyStatusToBindingState(st contract.ActionApplyStatus) string {
	switch st {
	case contract.ApplyApplied:
		return localReviewBindingApplied
	case contract.ApplyRejected:
		return localReviewBindingRejected
	case contract.ApplyStale:
		return localReviewBindingStale
	case contract.ApplyPending:
		return localReviewBindingSending
	default:
		return localReviewBindingHeld
	}
}

func sanitizeReasonRef(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) > 120 {
		s = s[:120]
	}
	return s
}

func jsonMarshalCompact(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// claimLocalReviewBindingTx enforces duty locking and advances any N04 local
// review binding row to 'sending' inside the same atomic claim/reclaim tx.
func claimLocalReviewBindingTx(ctx context.Context, tx *sql.Tx, decisionID, actionID string, attempts int, ts int64) error {
	b, hasB, err := loadLocalReviewBindingQuery(ctx, tx, decisionID, actionID)
	if err != nil || !hasB {
		return err
	}
	if b.State == localReviewBindingBlocked {
		return fmt.Errorf("%w: %s", ErrCandidateDutyBlocked, b.BlockedReason)
	}
	if conflict, hasConf, cErr := findOpenDutyBindingConflictTx(ctx, tx, b.SwarmID, b.TaskName, b.TaskGeneration, decisionID, actionID); cErr != nil {
		return cErr
	} else if hasConf {
		return fmt.Errorf("%w: open candidate duty %s (%s)", ErrDutyLockedByPendingOp, conflict.MaterOpID, conflict.State)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE turnloop_local_review_bindings
SET state = 'sending', attempt_count = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ?`, attempts, ts, decisionID, actionID); err != nil {
		return wrapStorageErr("advance local review binding on claim", err)
	}
	return nil
}

// syncLocalReviewOutcomeTx keeps N04 candidate local-review outbox/mapping/binding
// rows non-terminal ('candidate_sending' + 'held') on ApplyUnknown/ApplyPending,
// and synchronizes terminal settlements on the binding table in the same SQL tx.
func syncLocalReviewOutcomeTx(
	ctx context.Context,
	tx *sql.Tx,
	res contract.ActionResult,
	curStatus string,
	ts int64,
) (*OutboxActionStatus, *ActionMappingState, error) {
	b, hasB, err := loadLocalReviewBindingQuery(ctx, tx, res.DecisionID, res.ActionID)
	if err != nil || !hasB {
		return nil, nil, err
	}
	if isTerminalBindingState(b.State) {
		return nil, nil, fmt.Errorf("%w: local review binding %s/%s already terminal (%s)", ErrStaleOutcomeWrite, res.DecisionID, res.ActionID, b.State)
	}
	var (
		outSt  OutboxActionStatus
		mapSt  ActionMappingState
		bindSt = mapApplyStatusToBindingState(res.Status)
		setOut bool
		setMap bool
	)
	if (res.Status == contract.ApplyPending || res.Status == contract.ApplyUnknown) &&
		(curStatus == string(OutboxCandidatePending) || curStatus == string(OutboxCandidateSending)) {
		outSt = OutboxCandidateSending
		setOut = true
		if res.Status == contract.ApplyUnknown {
			mapSt = MappingHeld
			setMap = true
			bindSt = localReviewBindingHeld
		} else {
			mapSt = MappingSending
			setMap = true
			bindSt = localReviewBindingSending
		}
	}
	if b.State == localReviewBindingBlocked {
		if res.Status == contract.ApplyUnknown || res.Status == contract.ApplyPending {
			bindSt = localReviewBindingBlocked
			mapSt = MappingHeld
			setMap = true
		} else {
			return nil, nil, fmt.Errorf("%w: cannot record terminal outcome for blocked duty %s", ErrCandidateDutyBlocked, b.MaterOpID)
		}
	}
	isTerminal := res.Status == contract.ApplyApplied || res.Status == contract.ApplyRejected || res.Status == contract.ApplyStale
	var (
		clientMsgID string
		dig         string
	)
	if isTerminal {
		clientMsgID = ExpectedLocalReviewClientMessageID(b.MaterOpID)
		rc := LocalReviewReceipt{
			MaterOpID:           b.MaterOpID,
			DecisionID:          res.DecisionID,
			ActionID:            res.ActionID,
			SwarmID:             b.SwarmID,
			TaskName:            b.TaskName,
			TaskGeneration:      b.TaskGeneration,
			WitnessName:         b.WitnessName,
			WitnessConvID:       b.WitnessConvID,
			WitnessEnrollmentNs: b.WitnessEnrollmentNs,
			ClientMessageID:     clientMsgID,
			Status:              res.Status,
			Reason:              res.Reason,
			ReceiptRef:          res.ReceiptRef,
			RecordedAtUTC:       res.RecordedAt,
		}
		dig = ComputeLocalReviewReceiptDigest(rc)
		if _, iErr := tx.ExecContext(ctx, `
INSERT INTO turnloop_local_review_receipts (
	mater_op_id, decision_id, action_id, swarm_id, task_name, task_generation,
	witness_name, witness_conv_id, witness_enrollment_ns, client_message_id,
	status, reason, receipt_ref, receipt_digest, recorded_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(mater_op_id) DO NOTHING`,
			b.MaterOpID, res.DecisionID, res.ActionID, b.SwarmID, b.TaskName, int64(b.TaskGeneration),
			b.WitnessName, b.WitnessConvID, b.WitnessEnrollmentNs, clientMsgID,
			string(res.Status), string(res.Reason), res.ReceiptRef, dig, ts); iErr != nil {
			return nil, nil, wrapStorageErr("record local review receipt on outcome sync", iErr)
		}
		if _, uErr := tx.ExecContext(ctx, `
UPDATE turnloop_local_review_bindings
SET state = ?, blocked_reason = '', receipt_ref = CASE WHEN ? <> '' THEN ? ELSE receipt_ref END, receipt_digest = ?, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ? AND state NOT IN ('applied', 'rejected', 'stale')`,
			bindSt, res.ReceiptRef, res.ReceiptRef, dig, ts, res.DecisionID, res.ActionID); uErr != nil {
			return nil, nil, wrapStorageErr("sync terminal local review binding outcome", uErr)
		}
	} else {
		if _, uErr := tx.ExecContext(ctx, `
UPDATE turnloop_local_review_bindings
SET state = ?, receipt_ref = CASE WHEN ? <> '' THEN ? ELSE receipt_ref END, updated_at_ns = ?
WHERE decision_id = ? AND action_id = ? AND state NOT IN ('applied', 'rejected', 'stale')`,
			bindSt, res.ReceiptRef, res.ReceiptRef, ts, res.DecisionID, res.ActionID); uErr != nil {
			return nil, nil, wrapStorageErr("sync local review binding outcome", uErr)
		}
	}
	var outPtr *OutboxActionStatus
	var mapPtr *ActionMappingState
	if setOut {
		outPtr = &outSt
	}
	if setMap {
		mapPtr = &mapSt
	}
	return outPtr, mapPtr, nil
}
