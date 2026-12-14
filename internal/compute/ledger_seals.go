package compute

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/fabrica"
)

type signedDecisionPayload struct {
	Domain  string    `json:"domain"`
	Request Request   `json:"request"`
	State   string    `json:"state"`
	Fence   int64     `json:"fence"`
	Unit    string    `json:"unit"`
	Expires time.Time `json:"expires"`
	Cost    int64     `json:"cost"`
	Reason  string    `json:"reason,omitempty"`
	Result  []byte    `json:"result,omitempty"`
}

type recordSealPayload struct {
	Domain            string                     `json:"domain"`
	RequestID         string                     `json:"request_id"`
	EffectiveSec      int64                      `json:"effective_duration_sec"`
	Accelerators      []fabrica.AcceleratorGrant `json:"granted_accelerators,omitempty"`
	PaidBaseUsedFloor int64                      `json:"paid_base_used_floor,omitempty"`
	PaidCreatedAtNS   int64                      `json:"paid_created_at_ns,omitempty"`
	DecisionSig       []byte                     `json:"decision_signature"`
}

type metaSealPayload struct {
	Domain        string `json:"domain"`
	MachineDigest string `json:"machine_digest"`
	PublicKey     []byte `json:"public_key"`
	CanonicalPath string `json:"canonical_path"`
	LastFence     int64  `json:"last_fence"`
	StateDigest   string `json:"state_digest"`
}

type stateDecisionDigestItem struct {
	RequestID  string `json:"request_id"`
	State      string `json:"state"`
	Fence      int64  `json:"fence"`
	Signature  []byte `json:"signature"`
	RecordSeal []byte `json:"record_seal"`
}

type stateChargeDigestItem struct {
	RequestID  string `json:"request_id"`
	Owner      string `json:"owner"`
	TaskID     string `json:"task_id"`
	Generation uint64 `json:"generation"`
	Fence      int64  `json:"fence"`
	Amount     int64  `json:"amount"`
}

type ledgerStateDigestPayload struct {
	Domain    string                    `json:"domain"`
	Decisions []stateDecisionDigestItem `json:"decisions"`
	Charges   []stateChargeDigestItem   `json:"charges"`
}

type verifiedRecord struct {
	dec               Decision
	reqBytes          []byte
	reqDigest         string
	effSec            int64
	accelerators      []fabrica.AcceleratorGrant
	paidBaseUsedFloor int64
	paidCreatedAtNS   int64
	recordSeal        []byte
}

type verifiedCharge struct {
	requestID  string
	owner      string
	taskID     string
	generation uint64
	fence      int64
	amount     int64
}

type paidBaselineRatchet struct {
	recordIdx int
	requestID string
	newFloor  int64
}

// VerifyDecision verifies the Ed25519 signature over the canonical Decision
// payload using pub.
func VerifyDecision(d Decision, pub ed25519.PublicKey) error {
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: invalid Ed25519 public key length %d", ErrInvalidSignature, len(pub))
	}
	if len(d.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid Ed25519 signature length %d", ErrInvalidSignature, len(d.Signature))
	}
	if !utf8.ValidString(d.Reason) || !utf8.ValidString(d.Unit) || validateRequestUTF8(d.Request) != nil {
		return fmt.Errorf("%w: decision contains invalid UTF-8", ErrInvalidSignature)
	}
	switch d.State {
	case Granted, Denied, Running, Released:
	default:
		return fmt.Errorf("%w: unknown decision state %q", ErrInvalidSignature, d.State)
	}
	payload, err := decisionSigningBytes(d)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSignature, err)
	}
	if !ed25519.Verify(pub, payload, d.Signature) {
		return ErrInvalidSignature
	}
	return nil
}

func (l *Ledger) signDecision(d Decision) (Decision, error) {
	d = normalizeDecision(d)
	payload, err := decisionSigningBytes(d)
	if err != nil {
		return Decision{}, fmt.Errorf("marshal decision for signing: %w", err)
	}
	d.Signature = ed25519.Sign(l.key, payload)
	if err := VerifyDecision(d, l.pub); err != nil {
		return Decision{}, fmt.Errorf("self-verify signed decision: %w", err)
	}
	return d, nil
}

func (l *Ledger) signRecordSeal(requestID string, effSec int64, accels []fabrica.AcceleratorGrant, paidBaseUsedFloor, paidCreatedAtNS int64, decisionSig []byte) ([]byte, error) {
	payload, err := recordSealBytes(requestID, effSec, accels, paidBaseUsedFloor, paidCreatedAtNS, decisionSig)
	if err != nil {
		return nil, fmt.Errorf("marshal record seal: %w", err)
	}
	return ed25519.Sign(l.key, payload), nil
}

func (l *Ledger) verifyRecordSeal(requestID string, effSec int64, accels []fabrica.AcceleratorGrant, paidBaseUsedFloor, paidCreatedAtNS int64, decisionSig, seal []byte) error {
	if len(seal) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid record seal length %d for %q", ErrCorruptLedger, len(seal), requestID)
	}
	payload, err := recordSealBytes(requestID, effSec, accels, paidBaseUsedFloor, paidCreatedAtNS, decisionSig)
	if err != nil {
		return fmt.Errorf("%w: marshal record seal for %q: %v", ErrCorruptLedger, requestID, err)
	}
	if !ed25519.Verify(l.pub, payload, seal) {
		return fmt.Errorf("%w: invalid record seal signature for %q", ErrCorruptLedger, requestID)
	}
	return nil
}

func recordSealBytes(requestID string, effSec int64, accels []fabrica.AcceleratorGrant, paidBaseUsedFloor, paidCreatedAtNS int64, decisionSig []byte) ([]byte, error) {
	normAccels := canonicalAcceleratorGrants(accels)
	return json.Marshal(recordSealPayload{
		Domain:            recordSealDomain,
		RequestID:         requestID,
		EffectiveSec:      effSec,
		Accelerators:      normAccels,
		PaidBaseUsedFloor: paidBaseUsedFloor,
		PaidCreatedAtNS:   paidCreatedAtNS,
		DecisionSig:       decisionSig,
	})
}

func (l *Ledger) signMetaSeal(machineDigest string, pub []byte, canonicalPath string, lastFence int64, stateDigest string) ([]byte, error) {
	payload, err := json.Marshal(metaSealPayload{
		Domain:        metaSealDomain,
		MachineDigest: machineDigest,
		PublicKey:     pub,
		CanonicalPath: canonicalPath,
		LastFence:     lastFence,
		StateDigest:   stateDigest,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal meta seal: %w", err)
	}
	return ed25519.Sign(l.key, payload), nil
}

func (l *Ledger) verifyMetaSeal(machineDigest string, pub []byte, canonicalPath string, lastFence int64, stateDigest string, seal []byte) error {
	if len(seal) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid ledger_meta seal length %d", ErrCorruptLedger, len(seal))
	}
	payload, err := json.Marshal(metaSealPayload{
		Domain:        metaSealDomain,
		MachineDigest: machineDigest,
		PublicKey:     pub,
		CanonicalPath: canonicalPath,
		LastFence:     lastFence,
		StateDigest:   stateDigest,
	})
	if err != nil {
		return fmt.Errorf("%w: marshal ledger_meta seal: %v", ErrCorruptLedger, err)
	}
	if !ed25519.Verify(l.pub, payload, seal) {
		return fmt.Errorf("%w: invalid ledger_meta seal signature", ErrCorruptLedger)
	}
	return nil
}

func computeLedgerStateDigest(records []verifiedRecord, charges []verifiedCharge) (string, error) {
	decItems := make([]stateDecisionDigestItem, len(records))
	for i, rec := range records {
		decItems[i] = stateDecisionDigestItem{
			RequestID:  rec.dec.Request.Job.Request.RequestID,
			State:      rec.dec.State,
			Fence:      rec.dec.Fence,
			Signature:  rec.dec.Signature,
			RecordSeal: rec.recordSeal,
		}
	}
	slices.SortFunc(decItems, func(a, b stateDecisionDigestItem) int {
		return strings.Compare(a.RequestID, b.RequestID)
	})

	chargeItems := make([]stateChargeDigestItem, len(charges))
	for i, ch := range charges {
		chargeItems[i] = stateChargeDigestItem{
			RequestID:  ch.requestID,
			Owner:      ch.owner,
			TaskID:     ch.taskID,
			Generation: ch.generation,
			Fence:      ch.fence,
			Amount:     ch.amount,
		}
	}
	slices.SortFunc(chargeItems, func(a, b stateChargeDigestItem) int {
		return strings.Compare(a.RequestID, b.RequestID)
	})

	b, err := json.Marshal(ledgerStateDigestPayload{
		Domain:    ledgerStateDomain,
		Decisions: decItems,
		Charges:   chargeItems,
	})
	if err != nil {
		return "", fmt.Errorf("marshal ledger state digest: %w", err)
	}
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func (l *Ledger) updateMetaStateTx(ctx context.Context, tx *sql.Tx, records []verifiedRecord, charges []verifiedCharge, expectedPrevFence, nextFence int64) error {
	return l.updateMetaStateOnTx(ctx, stdSQLTx{tx}, records, charges, expectedPrevFence, nextFence)
}

func (l *Ledger) updateMetaStateOnTx(ctx context.Context, tx sqlTxRunner, records []verifiedRecord, charges []verifiedCharge, expectedPrevFence, nextFence int64) error {
	stateDigest, err := computeLedgerStateDigest(records, charges)
	if err != nil {
		return err
	}
	seal, err := l.signMetaSeal(l.machineDigest, l.pub, l.realPath, nextFence, stateDigest)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE ledger_meta SET last_fence = ?, state_digest = ?, meta_seal = ? WHERE id = 1 AND last_fence = ?`,
		nextFence, stateDigest, seal, expectedPrevFence,
	)
	if err != nil {
		return fmt.Errorf("update ledger_meta state: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil || affected != 1 {
		return fmt.Errorf("%w: concurrent ledger_meta state mutation", ErrCorruptLedger)
	}
	return nil
}

func decisionSigningBytes(d Decision) ([]byte, error) {
	norm := normalizeDecision(d)
	payload := signedDecisionPayload{
		Domain:  decisionSigningDomain,
		Request: norm.Request,
		State:   norm.State,
		Fence:   norm.Fence,
		Unit:    norm.Unit,
		Expires: norm.Expires,
		Cost:    norm.Cost,
		Reason:  norm.Reason,
		Result:  norm.Result,
	}
	return json.Marshal(payload)
}

func (l *Ledger) ratchetPaidBaselines(ctx context.Context) ([]verifiedRecord, error) {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, cerr
		}
		return nil, fmt.Errorf("begin baseline ratchet tx: %w", err)
	}
	defer tx.Rollback()

	records, charges, lastFence, ratchets, err := l.loadVerifiedStateTx(ctx, tx, true)
	if err != nil {
		return nil, err
	}
	if len(ratchets) > 0 {
		if err := l.applyPaidBaselineRatchetsTx(ctx, tx, records, charges, lastFence, ratchets); err != nil {
			return nil, err
		}
		if err := tx.Commit(); err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return nil, cerr
			}
			return nil, fmt.Errorf("commit baseline ratchet tx: %w", err)
		}
	}
	return records, nil
}

func (l *Ledger) applyPaidBaselineRatchetsTx(
	ctx context.Context,
	tx *sql.Tx,
	records []verifiedRecord,
	charges []verifiedCharge,
	lastFence int64,
	ratchets []paidBaselineRatchet,
) error {
	return l.applyPaidBaselineRatchetsOnTx(ctx, stdSQLTx{tx}, records, charges, lastFence, ratchets)
}

func (l *Ledger) applyPaidBaselineRatchetsOnTx(
	ctx context.Context,
	tx sqlTxRunner,
	records []verifiedRecord,
	charges []verifiedCharge,
	lastFence int64,
	ratchets []paidBaselineRatchet,
) error {
	for _, r := range ratchets {
		rec := &records[r.recordIdx]
		if r.newFloor <= rec.paidBaseUsedFloor {
			continue
		}
		newSeal, err := l.signRecordSeal(
			r.requestID,
			rec.effSec,
			rec.accelerators,
			r.newFloor,
			rec.paidCreatedAtNS,
			rec.dec.Signature,
		)
		if err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx,
			`UPDATE decisions SET paid_base_used_floor = ?, record_seal = ? WHERE request_id = ? AND typeof(request_id) = 'text'`,
			r.newFloor, newSeal, r.requestID,
		)
		if err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return cerr
			}
			return fmt.Errorf("ratchet paid baseline floor for %q: %w", r.requestID, err)
		}
		affected, err := res.RowsAffected()
		if err != nil || affected != 1 {
			return fmt.Errorf("%w: unable to ratchet paid baseline floor for %q", ErrCorruptLedger, r.requestID)
		}
		rec.paidBaseUsedFloor = r.newFloor
		rec.recordSeal = newSeal
	}
	return l.updateMetaStateOnTx(ctx, tx, records, charges, lastFence, lastFence)
}

func (l *Ledger) loadVerifiedStateTx(ctx context.Context, tx *sql.Tx, checkQuota bool) ([]verifiedRecord, []verifiedCharge, int64, []paidBaselineRatchet, error) {
	return l.loadVerifiedStateOnTx(ctx, stdSQLTx{tx}, checkQuota)
}

func (l *Ledger) loadVerifiedStateOnTx(ctx context.Context, tx sqlTxRunner, checkQuota bool) ([]verifiedRecord, []verifiedCharge, int64, []paidBaselineRatchet, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, nil, err
	}
	var (
		storedDigest      string
		tStoredDigest     string
		storedPub         []byte
		tStoredPub        string
		storedPath        string
		tStoredPath       string
		lastFence         int64
		tLastFence        string
		storedStateDigest string
		tStateDigest      string
		storedSeal        []byte
		tStoredSeal       string
	)
	if err := tx.QueryRowContext(ctx,
		`SELECT machine_digest, typeof(machine_digest),
		        public_key, typeof(public_key),
		        canonical_path, typeof(canonical_path),
		        last_fence, typeof(last_fence),
		        state_digest, typeof(state_digest),
		        meta_seal, typeof(meta_seal)
		 FROM ledger_meta WHERE id = 1`,
	).Scan(
		&storedDigest, &tStoredDigest,
		&storedPub, &tStoredPub,
		&storedPath, &tStoredPath,
		&lastFence, &tLastFence,
		&storedStateDigest, &tStateDigest,
		&storedSeal, &tStoredSeal,
	); err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, nil, 0, nil, cerr
		}
		return nil, nil, 0, nil, fmt.Errorf("%w: load ledger_meta: %v", ErrCorruptLedger, err)
	}
	if tStoredDigest != "text" || tStoredPub != "blob" || tStoredPath != "text" ||
		tLastFence != "integer" || tStateDigest != "text" || tStoredSeal != "blob" {
		return nil, nil, 0, nil, fmt.Errorf("%w: non-canonical SQLite storage class in ledger_meta", ErrCorruptLedger)
	}
	if storedDigest != l.machineDigest || !bytes.Equal(storedPub, l.pub) || storedPath != l.realPath || lastFence < 0 {
		return nil, nil, 0, nil, fmt.Errorf("%w: ledger_meta identity mismatch", ErrCorruptLedger)
	}
	if err := l.verifyMetaSeal(storedDigest, storedPub, storedPath, lastFence, storedStateDigest, storedSeal); err != nil {
		return nil, nil, 0, nil, err
	}

	rows, err := tx.QueryContext(ctx,
		`SELECT request_id, typeof(request_id),
		        request_digest, typeof(request_digest),
		        request_json, typeof(request_json),
		        owner, typeof(owner),
		        task_id, typeof(task_id),
		        generation, typeof(generation),
		        state, typeof(state),
		        fence, typeof(fence),
		        unit, typeof(unit),
		        effective_duration_sec, typeof(effective_duration_sec),
		        granted_accelerators_json, typeof(granted_accelerators_json),
		        paid_base_used_floor, typeof(paid_base_used_floor),
		        paid_created_at_ns, typeof(paid_created_at_ns),
		        cost, typeof(cost),
		        reason, typeof(reason),
		        result, typeof(result),
		        signature, typeof(signature),
		        record_seal, typeof(record_seal),
		        decision_json, typeof(decision_json)
		 FROM decisions
		 ORDER BY fence ASC, created_at_ns ASC, request_id ASC`,
	)
	if err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, nil, 0, nil, cerr
		}
		return nil, nil, 0, nil, fmt.Errorf("query persisted decisions: %w", err)
	}
	defer rows.Close()

	var records []verifiedRecord
	byID := make(map[string]Decision)
	remainingReleased := make(map[string]Decision)
	remainingPaid := make(map[string]int)
	var expectedFence int64 = 1
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, nil, 0, nil, err
		}
		rec, err := l.scanAndVerifyRecord(rows)
		if err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return nil, nil, 0, nil, cerr
			}
			return nil, nil, 0, nil, err
		}
		reqID := rec.dec.Request.Job.Request.RequestID
		if _, dup := byID[reqID]; dup {
			return nil, nil, 0, nil, fmt.Errorf("%w: duplicate decision request_id %q", ErrCorruptLedger, reqID)
		}
		if rec.dec.State == Denied {
			if rec.dec.Fence != 0 {
				return nil, nil, 0, nil, fmt.Errorf("%w: denied decision %q has non-zero fence %d", ErrCorruptLedger, reqID, rec.dec.Fence)
			}
		} else {
			if rec.dec.Fence != expectedFence {
				return nil, nil, 0, nil, fmt.Errorf("%w: missing or out-of-sequence fence (got %d, want %d)", ErrCorruptLedger, rec.dec.Fence, expectedFence)
			}
			expectedFence++
			if rec.dec.State == Released {
				remainingReleased[reqID] = rec.dec
			}
			if rec.dec.Request.Job.Paid != nil {
				remainingPaid[reqID] = len(records)
			}
		}
		byID[reqID] = rec.dec
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, nil, 0, nil, cerr
		}
		return nil, nil, 0, nil, fmt.Errorf("iterate persisted decisions: %w", err)
	}
	if expectedFence-1 != lastFence {
		return nil, nil, 0, nil, fmt.Errorf("%w: incomplete fence sequence (verified 1..%d, ledger_meta.last_fence=%d)", ErrCorruptLedger, expectedFence-1, lastFence)
	}

	chargeRows, err := tx.QueryContext(ctx,
		`SELECT request_id, typeof(request_id),
		        owner, typeof(owner),
		        task_id, typeof(task_id),
		        generation, typeof(generation),
		        fence, typeof(fence),
		        amount, typeof(amount)
		 FROM charges
		 ORDER BY request_id ASC`,
	)
	if err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, nil, 0, nil, cerr
		}
		return nil, nil, 0, nil, fmt.Errorf("query persisted charges: %w", err)
	}
	defer chargeRows.Close()

	var charges []verifiedCharge
	for chargeRows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, nil, 0, nil, err
		}
		var (
			reqID   string
			tReqID  string
			owner   string
			tOwner  string
			taskID  string
			tTaskID string
			genInt  int64
			tGenInt string
			fence   int64
			tFence  string
			amount  int64
			tAmount string
		)
		if err := chargeRows.Scan(
			&reqID, &tReqID,
			&owner, &tOwner,
			&taskID, &tTaskID,
			&genInt, &tGenInt,
			&fence, &tFence,
			&amount, &tAmount,
		); err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return nil, nil, 0, nil, cerr
			}
			return nil, nil, 0, nil, fmt.Errorf("scan persisted charge: %w", err)
		}
		if tReqID != "text" || tOwner != "text" || tTaskID != "text" ||
			tGenInt != "integer" || tFence != "integer" || tAmount != "integer" {
			return nil, nil, 0, nil, fmt.Errorf("%w: non-canonical SQLite storage class in charges for %q", ErrCorruptLedger, reqID)
		}
		dec, ok := remainingReleased[reqID]
		if !ok {
			return nil, nil, 0, nil, fmt.Errorf("%w: duplicate, orphaned, or non-released charge row for %q", ErrCorruptLedger, reqID)
		}
		delete(remainingReleased, reqID)
		if genInt < 0 ||
			dec.Request.Job.Request.Owner != owner ||
			dec.Request.Job.TaskID != taskID ||
			dec.Request.Job.Generation != uint64(genInt) ||
			dec.Fence != fence ||
			dec.Cost != amount {
			return nil, nil, 0, nil, fmt.Errorf("%w: charge row disagrees with released decision %q", ErrCorruptLedger, reqID)
		}
		charges = append(charges, verifiedCharge{
			requestID:  reqID,
			owner:      owner,
			taskID:     taskID,
			generation: uint64(genInt),
			fence:      fence,
			amount:     amount,
		})
	}
	if err := chargeRows.Err(); err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, nil, 0, nil, cerr
		}
		return nil, nil, 0, nil, fmt.Errorf("iterate persisted charges: %w", err)
	}
	if len(remainingReleased) != 0 {
		return nil, nil, 0, nil, fmt.Errorf("%w: missing %d charge row(s) for released decisions", ErrCorruptLedger, len(remainingReleased))
	}

	// Enforce an exact 1-to-1 bijection between quota_reservations and signed
	// paid grants using canonical SQLite storage classes (TEXT/INTEGER),
	// consuming each verified grant ID strictly once, authenticating immutable
	// (account, bucket, reset_ns, units, created_at_ns), enforcing the durable
	// base_used floor, and recording any legitimate monotonic base_used increases
	// to be persisted and sealed into decisions + ledger_meta.
	var ratchets []paidBaselineRatchet
	if checkQuota {
		qRows, err := tx.QueryContext(ctx,
			`SELECT reservation_id, typeof(reservation_id),
			        account, typeof(account),
			        bucket, typeof(bucket),
			        reset_ns, typeof(reset_ns),
			        units, typeof(units),
			        base_used, typeof(base_used),
			        created_at_ns, typeof(created_at_ns)
			 FROM quota_reservations
			 ORDER BY reservation_id ASC`,
		)
		if err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return nil, nil, 0, nil, cerr
			}
			return nil, nil, 0, nil, fmt.Errorf("query persisted quota reservations: %w", err)
		}
		defer qRows.Close()

		for qRows.Next() {
			if err := ctx.Err(); err != nil {
				return nil, nil, 0, nil, err
			}
			var (
				resID        string
				tResID       string
				qAccount     string
				tAccount     string
				qBucket      string
				tBucket      string
				qResetNS     int64
				tResetNS     string
				qUnits       int64
				tUnits       string
				qBaseUsed    int64
				tBaseUsed    string
				qCreatedAtNS int64
				tCreatedAtNS string
			)
			if err := qRows.Scan(
				&resID, &tResID,
				&qAccount, &tAccount,
				&qBucket, &tBucket,
				&qResetNS, &tResetNS,
				&qUnits, &tUnits,
				&qBaseUsed, &tBaseUsed,
				&qCreatedAtNS, &tCreatedAtNS,
			); err != nil {
				if cerr := contextErr(ctx, err); cerr != nil {
					return nil, nil, 0, nil, cerr
				}
				return nil, nil, 0, nil, fmt.Errorf("scan persisted quota reservation: %w", err)
			}
			if tResID != "text" || tAccount != "text" || tBucket != "text" ||
				tResetNS != "integer" || tUnits != "integer" ||
				tBaseUsed != "integer" || tCreatedAtNS != "integer" {
				return nil, nil, 0, nil, fmt.Errorf("%w: non-canonical SQLite storage class in quota_reservations for %q", ErrCorruptLedger, resID)
			}
			recIdx, exists := remainingPaid[resID]
			if !exists {
				return nil, nil, 0, nil, fmt.Errorf("%w: orphan or duplicate quota_reservations row %q", ErrCorruptLedger, resID)
			}
			delete(remainingPaid, resID)
			rec := records[recIdx]
			paid := rec.dec.Request.Job.Paid
			if qAccount != paid.Account ||
				qBucket != paid.Bucket ||
				qResetNS != paid.Reset.UTC().UnixNano() ||
				qUnits != paid.Units ||
				qCreatedAtNS != rec.paidCreatedAtNS ||
				qBaseUsed < rec.paidBaseUsedFloor {
				return nil, nil, 0, nil, fmt.Errorf("%w: quota_reservations integrity mismatch for paid grant %q", ErrCorruptLedger, resID)
			}
			if qBaseUsed > rec.paidBaseUsedFloor {
				ratchets = append(ratchets, paidBaselineRatchet{
					recordIdx: recIdx,
					requestID: resID,
					newFloor:  qBaseUsed,
				})
			}
		}
		if err := qRows.Err(); err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return nil, nil, 0, nil, cerr
			}
			return nil, nil, 0, nil, fmt.Errorf("iterate persisted quota reservations: %w", err)
		}
		if len(remainingPaid) != 0 {
			return nil, nil, 0, nil, fmt.Errorf("%w: missing %d quota_reservations row(s) for paid grants", ErrCorruptLedger, len(remainingPaid))
		}
	}

	gotStateDigest, err := computeLedgerStateDigest(records, charges)
	if err != nil {
		return nil, nil, 0, nil, err
	}
	if gotStateDigest != storedStateDigest {
		return nil, nil, 0, nil, fmt.Errorf("%w: ledger state digest mismatch (record rollback, deletion, or charge tampering detected)", ErrCorruptLedger)
	}

	return records, charges, lastFence, ratchets, nil
}

func (l *Ledger) reconstructSchedulerFromRecords(records []verifiedRecord) (*fabrica.Scheduler, error) {
	// Pin Fabrica's clock to a fixed anchor so expired holds remain reserved in
	// Fabrica until Finish transitions them to Released.
	sched, err := fabrica.NewScheduler(
		fabrica.Inventory{Machines: []fabrica.Machine{cloneMachine(l.machine)}},
		fabrica.WithClock(fabrica.NewManualClock(time.Unix(0, 0).UTC())),
	)
	if err != nil {
		return nil, err
	}

	for _, rec := range records {
		if rec.dec.State != Granted && rec.dec.State != Running {
			continue
		}
		effSec := rec.effSec
		if effSec <= 0 {
			effSec = rec.dec.Request.Job.Request.DurationSeconds
		}
		holdReq := cloneReserveRequest(rec.dec.Request.Job.Request)
		holdReq.TTL = 0
		holdReq.DurationSeconds = effSec
		if len(rec.accelerators) > 0 {
			exact := make([]fabrica.AcceleratorRequirement, len(rec.accelerators))
			for i, g := range rec.accelerators {
				exact[i] = fabrica.AcceleratorRequirement{
					Model:      g.Model,
					Count:      g.Count,
					MinVRAMMiB: g.VRAMMiB,
				}
			}
			holdReq.Accelerators = exact
		}
		if _, err := sched.Reserve(holdReq); err != nil {
			return nil, fmt.Errorf("%w: replay active hold %q into fabrica: %v", ErrCorruptLedger, rec.dec.Request.Job.Request.RequestID, err)
		}
	}
	return sched, nil
}

func maxVerifiedGeneration(records []verifiedRecord, owner, taskID string) (uint64, bool) {
	var maxGen uint64
	var found bool
	for _, rec := range records {
		if rec.dec.State == Denied {
			continue
		}
		if rec.dec.Request.Job.Request.Owner != owner || rec.dec.Request.Job.TaskID != taskID {
			continue
		}
		if !found || rec.dec.Request.Job.Generation > maxGen {
			maxGen = rec.dec.Request.Job.Generation
			found = true
		}
	}
	return maxGen, found
}

type rowScanner interface {
	Scan(dest ...any) error
}

func (l *Ledger) scanAndVerifyRecord(s rowScanner) (verifiedRecord, error) {
	var (
		requestID         string
		tRequestID        string
		requestDigest     string
		tRequestDigest    string
		requestJSON       string
		tRequestJSON      string
		owner             string
		tOwner            string
		taskID            string
		tTaskID           string
		generation        int64
		tGeneration       string
		state             string
		tState            string
		fence             int64
		tFence            string
		unit              string
		tUnit             string
		effSec            int64
		tEffSec           string
		accelsJSON        string
		tAccelsJSON       string
		paidBaseUsedFloor int64
		tPaidBaseFloor    string
		paidCreatedAtNS   int64
		tPaidCreatedNS    string
		cost              int64
		tCost             string
		reason            string
		tReason           string
		result            []byte
		tResult           string
		signature         []byte
		tSignature        string
		recordSeal        []byte
		tRecordSeal       string
		decisionJSON      string
		tDecisionJSON     string
	)
	if err := s.Scan(
		&requestID, &tRequestID,
		&requestDigest, &tRequestDigest,
		&requestJSON, &tRequestJSON,
		&owner, &tOwner,
		&taskID, &tTaskID,
		&generation, &tGeneration,
		&state, &tState,
		&fence, &tFence,
		&unit, &tUnit,
		&effSec, &tEffSec,
		&accelsJSON, &tAccelsJSON,
		&paidBaseUsedFloor, &tPaidBaseFloor,
		&paidCreatedAtNS, &tPaidCreatedNS,
		&cost, &tCost,
		&reason, &tReason,
		&result, &tResult,
		&signature, &tSignature,
		&recordSeal, &tRecordSeal,
		&decisionJSON, &tDecisionJSON,
	); err != nil {
		return verifiedRecord{}, err
	}
	if tRequestID != "text" || tRequestDigest != "text" || tRequestJSON != "text" ||
		tOwner != "text" || tTaskID != "text" || tGeneration != "integer" ||
		tState != "text" || tFence != "integer" || tUnit != "text" ||
		tEffSec != "integer" || tAccelsJSON != "text" ||
		tPaidBaseFloor != "integer" || tPaidCreatedNS != "integer" ||
		tCost != "integer" || tReason != "text" ||
		(tResult != "null" && tResult != "blob") ||
		tSignature != "blob" || tRecordSeal != "blob" || tDecisionJSON != "text" {
		return verifiedRecord{}, fmt.Errorf("%w: non-canonical SQLite storage class in decisions for %q", ErrCorruptLedger, requestID)
	}

	var dec Decision
	if err := json.Unmarshal([]byte(decisionJSON), &dec); err != nil {
		return verifiedRecord{}, fmt.Errorf("%w: unmarshal decision %q: %v", ErrCorruptLedger, requestID, err)
	}
	if err := VerifyDecision(dec, l.pub); err != nil {
		return verifiedRecord{}, fmt.Errorf("%w: verify decision %q: %v", ErrCorruptLedger, requestID, err)
	}
	dec = normalizeDecision(dec)

	genMatch := generation >= 0 && dec.Request.Job.Generation == uint64(generation)
	if dec.State == Denied && dec.Request.Job.Generation > math.MaxInt64 {
		genMatch = generation == -1
	}
	if dec.Request.Job.Request.RequestID != requestID ||
		dec.Request.Job.Request.Owner != owner ||
		dec.Request.Job.TaskID != taskID ||
		!genMatch ||
		dec.State != state ||
		dec.Fence != fence ||
		dec.Unit != unit ||
		dec.Cost != cost ||
		dec.Reason != reason ||
		!bytes.Equal(dec.Result, result) ||
		!bytes.Equal(dec.Signature, signature) {
		return verifiedRecord{}, fmt.Errorf("%w: row columns disagree with signed decision %q", ErrCorruptLedger, requestID)
	}
	_, decReqBytes, decReqDigest, err := canonicalizeRequest(dec.Request)
	if err != nil || decReqDigest != requestDigest || !bytes.Equal(decReqBytes, []byte(requestJSON)) {
		return verifiedRecord{}, fmt.Errorf("%w: stored request mismatch for %q", ErrCorruptLedger, requestID)
	}
	if dec.State != Denied && (!isValidUnit(dec.Unit) || dec.Fence <= 0) {
		return verifiedRecord{}, fmt.Errorf("%w: invalid fence/unit on non-denied decision %q", ErrCorruptLedger, requestID)
	}
	if dec.State != Denied && dec.Request.Job.Paid != nil {
		if paidBaseUsedFloor < 0 || paidCreatedAtNS <= 0 {
			return verifiedRecord{}, fmt.Errorf("%w: missing sealed paid quota metadata for %q", ErrCorruptLedger, requestID)
		}
	} else if paidBaseUsedFloor != 0 || paidCreatedAtNS != 0 {
		return verifiedRecord{}, fmt.Errorf("%w: unexpected paid quota metadata on non-paid decision %q", ErrCorruptLedger, requestID)
	}

	var accels []fabrica.AcceleratorGrant
	if strings.TrimSpace(accelsJSON) != "" {
		if err := json.Unmarshal([]byte(accelsJSON), &accels); err != nil {
			return verifiedRecord{}, fmt.Errorf("%w: unmarshal granted accelerators for %q: %v", ErrCorruptLedger, requestID, err)
		}
	}
	accels = canonicalAcceleratorGrants(accels)
	if err := l.verifyRecordSeal(requestID, effSec, accels, paidBaseUsedFloor, paidCreatedAtNS, dec.Signature, recordSeal); err != nil {
		return verifiedRecord{}, err
	}

	return verifiedRecord{
		dec:               dec,
		reqBytes:          []byte(requestJSON),
		reqDigest:         requestDigest,
		effSec:            effSec,
		accelerators:      accels,
		paidBaseUsedFloor: paidBaseUsedFloor,
		paidCreatedAtNS:   paidCreatedAtNS,
		recordSeal:        slices.Clone(recordSeal),
	}, nil
}

func insertDecisionTx(
	ctx context.Context,
	tx *sql.Tx,
	d Decision,
	reqBytes []byte,
	reqDigest string,
	effSec int64,
	accels []fabrica.AcceleratorGrant,
	paidBaseUsedFloor int64,
	paidCreatedAtNS int64,
	recordSeal []byte,
	now time.Time,
) error {
	decJSON, err := json.Marshal(d)
	if err != nil {
		return fmt.Errorf("marshal decision: %w", err)
	}
	normAccels := canonicalAcceleratorGrants(accels)
	accelsJSON := "[]"
	if len(normAccels) > 0 {
		b, err := json.Marshal(normAccels)
		if err != nil {
			return fmt.Errorf("marshal granted accelerators: %w", err)
		}
		accelsJSON = string(b)
	}
	var expiresNS int64
	if !d.Expires.IsZero() {
		expiresNS = d.Expires.UTC().UnixNano()
	}
	var genInt int64 = -1
	if d.Request.Job.Generation <= math.MaxInt64 {
		genInt = int64(d.Request.Job.Generation)
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO decisions (
			request_id, request_digest, request_json, owner, task_id, generation,
			state, fence, unit, expires_ns, effective_duration_sec, granted_accelerators_json,
			paid_base_used_floor, paid_created_at_ns,
			cost, reason, result, signature, record_seal, decision_json, created_at_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		d.Request.Job.Request.RequestID,
		reqDigest,
		string(reqBytes),
		d.Request.Job.Request.Owner,
		d.Request.Job.TaskID,
		genInt,
		d.State,
		d.Fence,
		d.Unit,
		expiresNS,
		effSec,
		accelsJSON,
		paidBaseUsedFloor,
		paidCreatedAtNS,
		d.Cost,
		d.Reason,
		d.Result,
		d.Signature,
		recordSeal,
		string(decJSON),
		now.UTC().UnixNano(),
	)
	if err != nil {
		return fmt.Errorf("insert decision %q: %w", d.Request.Job.Request.RequestID, err)
	}
	return nil
}
