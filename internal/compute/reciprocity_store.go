package compute

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strings"

	"github.com/WillBeebe/nexum/v3/chargeledger"
)

const reciprocitySchemaSQL = `
CREATE TABLE IF NOT EXISTS reciprocity_meta (
	id          INTEGER PRIMARY KEY CHECK (id = 1),
	local_party TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS reciprocity_peers (
	peer_party          TEXT PRIMARY KEY,
	resource            TEXT NOT NULL,
	local_credit_limit  INTEGER NOT NULL CHECK (local_credit_limit >= 0),
	peer_credit_limit   INTEGER NOT NULL CHECK (peer_credit_limit >= 0),
	seq                 INTEGER NOT NULL CHECK (seq >= 0),
	receipt_head        TEXT NOT NULL,
	state_root          TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS reciprocity_receipts (
	peer_party    TEXT NOT NULL,
	seq           INTEGER NOT NULL CHECK (seq > 0),
	receipt_hash  TEXT NOT NULL,
	receipt_json  TEXT NOT NULL,
	PRIMARY KEY (peer_party, seq),
	FOREIGN KEY (peer_party) REFERENCES reciprocity_peers(peer_party)
);

CREATE TABLE IF NOT EXISTS reciprocity_reservations (
	peer_party            TEXT NOT NULL,
	request_id            TEXT NOT NULL,
	amount                INTEGER NOT NULL CHECK (amount > 0),
	consumed              INTEGER NOT NULL DEFAULT 0 CHECK (consumed >= 0),
	state                 TEXT NOT NULL CHECK (state IN ('reserved', 'committed', 'released')),
	reserve_receipt_json  TEXT NOT NULL,
	settle_receipt_json   TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (peer_party, request_id),
	FOREIGN KEY (peer_party) REFERENCES reciprocity_peers(peer_party)
);

CREATE TABLE IF NOT EXISTS reciprocity_settlements (
	peer_party          TEXT NOT NULL,
	settlement_digest   TEXT NOT NULL,
	amount              INTEGER NOT NULL CHECK (amount > 0),
	local_receipt_seq   INTEGER NOT NULL CHECK (local_receipt_seq > 0),
	local_receipt_hash  TEXT NOT NULL,
	countersigned_json  TEXT NOT NULL,
	PRIMARY KEY (peer_party, settlement_digest),
	FOREIGN KEY (peer_party) REFERENCES reciprocity_peers(peer_party)
);

CREATE TABLE IF NOT EXISTS reciprocity_settlement_receipts (
	peer_party         TEXT NOT NULL,
	peer_receipt_hash  TEXT NOT NULL,
	settlement_digest  TEXT NOT NULL,
	PRIMARY KEY (peer_party, peer_receipt_hash),
	FOREIGN KEY (peer_party, settlement_digest) REFERENCES reciprocity_settlements(peer_party, settlement_digest)
);
`

// EnsureReciprocitySchema creates the SQLite tables required by ReciprocityLedger
// if they do not already exist.
func EnsureReciprocitySchema(db *sql.DB) error {
	if db == nil {
		return fmt.Errorf("%w: nil db", ErrInvalidConfig)
	}
	if _, err := db.Exec(reciprocitySchemaSQL); err != nil {
		return fmt.Errorf("compute: ensure reciprocity schema: %w", err)
	}
	return nil
}

type reciprocityPeerRow struct {
	PeerParty   string
	Resource    string
	LocalLimit  int64
	PeerLimit   int64
	Seq         int64
	ReceiptHead string
	StateRoot   string
}

type reciprocityReceiptRow struct {
	Seq         int64
	ReceiptHash string
	ReceiptJSON string
}

type reciprocityReservationRow struct {
	RequestID          string
	Amount             int64
	Consumed           int64
	State              string
	ReserveReceiptJSON string
	SettleReceiptJSON  string
}

type reciprocitySettlementRow struct {
	SettlementDigest  string
	Amount            int64
	LocalReceiptSeq   int64
	LocalReceiptHash  string
	CountersignedJSON string
}

type reciprocitySettlementReceiptRow struct {
	PeerReceiptHash  string
	SettlementDigest string
}

func (r *ReciprocityLedger) loadAndVerifyAll(ctx context.Context) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("compute: begin reciprocity init tx: %w", err)
	}
	defer tx.Rollback()

	peerRows, err := loadPeerRowsTx(ctx, tx)
	if err != nil {
		return err
	}
	if len(peerRows) > 0 {
		if err := verifyMetaTx(ctx, tx, r.localParty); err != nil {
			return err
		}
	} else {
		if err := ensureOrVerifyMetaTx(ctx, tx, r.localParty); err != nil {
			return err
		}
	}
	knownPeers := make(map[string]struct{}, len(peerRows))
	loaded := make(map[string]*reciprocityPeerState, len(peerRows))
	for _, pr := range peerRows {
		knownPeers[pr.PeerParty] = struct{}{}
		state, err := loadAndVerifyPeerTx(ctx, tx, r.localParty, pr)
		if err != nil {
			return err
		}
		loaded[pr.PeerParty] = state
	}
	if err := checkOrphanPeerRowsTx(ctx, tx, knownPeers); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("compute: commit reciprocity init tx: %w", err)
	}
	r.peers = loaded
	return nil
}

func (r *ReciprocityLedger) loadAndVerifyPeerFromDB(ctx context.Context, peerParty string) (*reciprocityPeerState, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("compute: begin peer verify tx: %w", err)
	}
	defer tx.Rollback()

	if err := verifyMetaTx(ctx, tx, r.localParty); err != nil {
		return nil, err
	}
	pr, found, err := loadPeerRowTx(ctx, tx, peerParty)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("%w: peer %q missing from sqlite", ErrCorruptLedger, peerParty)
	}
	return loadAndVerifyPeerTx(ctx, tx, r.localParty, pr)
}

func (r *ReciprocityLedger) rollbackAndResyncLocked(tx *sql.Tx, peerParty string) {
	if tx != nil {
		_ = tx.Rollback()
	}
	state, err := r.loadAndVerifyPeerFromDB(context.Background(), peerParty)
	if err == nil && state != nil {
		r.peers[peerParty] = state
	}
}

func verifyMetaTx(ctx context.Context, tx *sql.Tx, localParty string) error {
	var stored string
	err := tx.QueryRowContext(ctx, `SELECT local_party FROM reciprocity_meta WHERE id = 1`).Scan(&stored)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return fmt.Errorf("%w: reciprocity metadata missing", ErrCorruptLedger)
	case err != nil:
		return fmt.Errorf("compute: query reciprocity meta: %w", err)
	case stored != localParty:
		return fmt.Errorf("%w: reciprocity local_party mismatch %q != %q", ErrCorruptLedger, stored, localParty)
	default:
		return nil
	}
}

func ensureOrVerifyMetaTx(ctx context.Context, tx *sql.Tx, localParty string) error {
	var stored string
	err := tx.QueryRowContext(ctx, `SELECT local_party FROM reciprocity_meta WHERE id = 1`).Scan(&stored)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if _, err := tx.ExecContext(ctx, `INSERT INTO reciprocity_meta (id, local_party) VALUES (1, ?)`, localParty); err != nil {
			return fmt.Errorf("compute: store reciprocity meta: %w", err)
		}
		return nil
	case err != nil:
		return fmt.Errorf("compute: query reciprocity meta: %w", err)
	case stored != localParty:
		return fmt.Errorf("%w: reciprocity local_party mismatch %q != %q", ErrCorruptLedger, stored, localParty)
	default:
		return nil
	}
}

func checkOrphanPeerRowsTx(ctx context.Context, tx *sql.Tx, knownPeers map[string]struct{}) error {
	tables := []string{
		"reciprocity_receipts",
		"reciprocity_reservations",
		"reciprocity_settlements",
		"reciprocity_settlement_receipts",
	}
	for _, tbl := range tables {
		rows, err := tx.QueryContext(ctx, fmt.Sprintf(`SELECT DISTINCT peer_party FROM %s`, tbl))
		if err != nil {
			return fmt.Errorf("compute: scan %s peers: %w", tbl, err)
		}
		for rows.Next() {
			var p string
			if err := rows.Scan(&p); err != nil {
				_ = rows.Close()
				return fmt.Errorf("compute: scan %s peer: %w", tbl, err)
			}
			if _, ok := knownPeers[p]; !ok {
				_ = rows.Close()
				return fmt.Errorf("%w: orphan rows in %s for unknown peer %q", ErrCorruptLedger, tbl, p)
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("compute: iterate %s peers: %w", tbl, err)
		}
		_ = rows.Close()
	}
	return nil
}

func loadPeerRowsTx(ctx context.Context, tx *sql.Tx) ([]reciprocityPeerRow, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT peer_party, resource, local_credit_limit, peer_credit_limit, seq, receipt_head, state_root
		FROM reciprocity_peers
		ORDER BY peer_party ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("compute: query reciprocity peers: %w", err)
	}
	defer rows.Close()

	var out []reciprocityPeerRow
	for rows.Next() {
		var pr reciprocityPeerRow
		if err := rows.Scan(&pr.PeerParty, &pr.Resource, &pr.LocalLimit, &pr.PeerLimit, &pr.Seq, &pr.ReceiptHead, &pr.StateRoot); err != nil {
			return nil, fmt.Errorf("compute: scan reciprocity peer: %w", err)
		}
		out = append(out, pr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("compute: iterate reciprocity peers: %w", err)
	}
	return out, nil
}

func loadPeerRowTx(ctx context.Context, tx *sql.Tx, peerParty string) (reciprocityPeerRow, bool, error) {
	var pr reciprocityPeerRow
	err := tx.QueryRowContext(ctx, `
		SELECT peer_party, resource, local_credit_limit, peer_credit_limit, seq, receipt_head, state_root
		FROM reciprocity_peers
		WHERE peer_party = ?
	`, peerParty).Scan(&pr.PeerParty, &pr.Resource, &pr.LocalLimit, &pr.PeerLimit, &pr.Seq, &pr.ReceiptHead, &pr.StateRoot)
	if errors.Is(err, sql.ErrNoRows) {
		return reciprocityPeerRow{}, false, nil
	}
	if err != nil {
		return reciprocityPeerRow{}, false, fmt.Errorf("compute: query reciprocity peer: %w", err)
	}
	return pr, true, nil
}

func loadAndVerifyPeerTx(ctx context.Context, tx *sql.Tx, localParty string, pr reciprocityPeerRow) (*reciprocityPeerState, error) {
	receipts, err := loadReceiptsTx(ctx, tx, pr.PeerParty)
	if err != nil {
		return nil, err
	}
	reservations, err := loadReservationsTx(ctx, tx, pr.PeerParty)
	if err != nil {
		return nil, err
	}
	settlements, err := loadSettlementsTx(ctx, tx, pr.PeerParty)
	if err != nil {
		return nil, err
	}
	sReceipts, err := loadSettlementReceiptsTx(ctx, tx, pr.PeerParty)
	if err != nil {
		return nil, err
	}
	return replayAndVerifyPeer(localParty, pr, receipts, reservations, settlements, sReceipts)
}

func loadReceiptsTx(ctx context.Context, tx *sql.Tx, peerParty string) ([]reciprocityReceiptRow, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT seq, receipt_hash, receipt_json
		FROM reciprocity_receipts
		WHERE peer_party = ?
		ORDER BY seq ASC
	`, peerParty)
	if err != nil {
		return nil, fmt.Errorf("compute: query reciprocity receipts: %w", err)
	}
	defer rows.Close()

	var out []reciprocityReceiptRow
	for rows.Next() {
		var rr reciprocityReceiptRow
		if err := rows.Scan(&rr.Seq, &rr.ReceiptHash, &rr.ReceiptJSON); err != nil {
			return nil, fmt.Errorf("compute: scan reciprocity receipt: %w", err)
		}
		out = append(out, rr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("compute: iterate reciprocity receipts: %w", err)
	}
	return out, nil
}

func loadReservationsTx(ctx context.Context, tx *sql.Tx, peerParty string) ([]reciprocityReservationRow, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT request_id, amount, consumed, state, reserve_receipt_json, settle_receipt_json
		FROM reciprocity_reservations
		WHERE peer_party = ?
		ORDER BY request_id ASC
	`, peerParty)
	if err != nil {
		return nil, fmt.Errorf("compute: query reciprocity reservations: %w", err)
	}
	defer rows.Close()

	var out []reciprocityReservationRow
	for rows.Next() {
		var rr reciprocityReservationRow
		if err := rows.Scan(&rr.RequestID, &rr.Amount, &rr.Consumed, &rr.State, &rr.ReserveReceiptJSON, &rr.SettleReceiptJSON); err != nil {
			return nil, fmt.Errorf("compute: scan reciprocity reservation: %w", err)
		}
		out = append(out, rr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("compute: iterate reciprocity reservations: %w", err)
	}
	return out, nil
}

func loadSettlementsTx(ctx context.Context, tx *sql.Tx, peerParty string) ([]reciprocitySettlementRow, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT settlement_digest, amount, local_receipt_seq, local_receipt_hash, countersigned_json
		FROM reciprocity_settlements
		WHERE peer_party = ?
		ORDER BY local_receipt_seq ASC
	`, peerParty)
	if err != nil {
		return nil, fmt.Errorf("compute: query reciprocity settlements: %w", err)
	}
	defer rows.Close()

	var out []reciprocitySettlementRow
	for rows.Next() {
		var sr reciprocitySettlementRow
		if err := rows.Scan(&sr.SettlementDigest, &sr.Amount, &sr.LocalReceiptSeq, &sr.LocalReceiptHash, &sr.CountersignedJSON); err != nil {
			return nil, fmt.Errorf("compute: scan reciprocity settlement: %w", err)
		}
		out = append(out, sr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("compute: iterate reciprocity settlements: %w", err)
	}
	return out, nil
}

func loadSettlementReceiptsTx(ctx context.Context, tx *sql.Tx, peerParty string) ([]reciprocitySettlementReceiptRow, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT peer_receipt_hash, settlement_digest
		FROM reciprocity_settlement_receipts
		WHERE peer_party = ?
	`, peerParty)
	if err != nil {
		return nil, fmt.Errorf("compute: query reciprocity settlement receipts: %w", err)
	}
	defer rows.Close()

	var out []reciprocitySettlementReceiptRow
	for rows.Next() {
		var sr reciprocitySettlementReceiptRow
		if err := rows.Scan(&sr.PeerReceiptHash, &sr.SettlementDigest); err != nil {
			return nil, fmt.Errorf("compute: scan reciprocity settlement receipt: %w", err)
		}
		out = append(out, sr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("compute: iterate reciprocity settlement receipts: %w", err)
	}
	return out, nil
}

func replayAndVerifyPeer(
	localParty string,
	pr reciprocityPeerRow,
	receipts []reciprocityReceiptRow,
	reservations []reciprocityReservationRow,
	settlements []reciprocitySettlementRow,
	sReceipts []reciprocitySettlementReceiptRow,
) (*reciprocityPeerState, error) {
	if err := validateReciprocityParty("peer_party", pr.PeerParty); err != nil || pr.PeerParty == localParty {
		return nil, fmt.Errorf("%w: invalid persisted peer %q", ErrCorruptLedger, pr.PeerParty)
	}
	if err := validateReciprocityIdentifier("resource", pr.Resource); err != nil {
		return nil, fmt.Errorf("%w: invalid persisted resource %q", ErrCorruptLedger, pr.Resource)
	}
	if pr.LocalLimit < 0 || pr.PeerLimit < 0 || pr.Seq < 0 {
		return nil, fmt.Errorf("%w: negative persisted peer counters", ErrCorruptLedger)
	}
	localLim := uint64(pr.LocalLimit)
	peerLim := uint64(pr.PeerLimit)
	totalSupply, carry := bits.Add64(localLim, peerLim, 0)
	if carry != 0 || totalSupply == 0 || totalSupply > chargeledger.MaxChargeAmount {
		return nil, fmt.Errorf("%w: invalid persisted supply", ErrCorruptLedger)
	}
	if uint64(len(receipts)) != uint64(pr.Seq) {
		return nil, fmt.Errorf("%w: receipt count %d != peer seq %d", ErrCorruptLedger, len(receipts), pr.Seq)
	}

	netID := bilateralNetworkID(localParty, pr.PeerParty, pr.Resource)
	resID := reciprocityResourceID(pr.Resource)
	sl, err := chargeledger.NewScopeLedger(localParty, totalSupply, netID, resID)
	if err != nil {
		return nil, fmt.Errorf("%w: init replay ledger: %v", ErrCorruptLedger, err)
	}

	if peerLim > 0 && len(receipts) == 0 {
		return nil, fmt.Errorf("%w: missing genesis credit receipt for peer %q", ErrCorruptLedger, pr.PeerParty)
	}

	receiptByHash := make(map[string]chargeledger.SignedScopeReceipt, len(receipts))
	receiptBySeq := make(map[uint64]chargeledger.SignedScopeReceipt, len(receipts))
	reservedIDsFromReceipts := make(map[string]struct{})
	settlementSeqsFromReceipts := make(map[uint64]struct{})

	for i, rr := range receipts {
		wantSeq := uint64(i + 1)
		if rr.Seq != int64(wantSeq) {
			return nil, fmt.Errorf("%w: receipt seq %d want %d", ErrCorruptLedger, rr.Seq, wantSeq)
		}
		var sr chargeledger.SignedScopeReceipt
		if err := json.Unmarshal([]byte(rr.ReceiptJSON), &sr); err != nil {
			return nil, fmt.Errorf("%w: decode receipt seq %d: %v", ErrCorruptLedger, wantSeq, err)
		}
		if sr.Receipt.Seq != wantSeq || sr.Receipt.NetworkID != netID || sr.Receipt.ResourceID != resID {
			return nil, fmt.Errorf("%w: receipt seq %d header mismatch", ErrCorruptLedger, wantSeq)
		}
		if sr.Receipt.PrevHash != sl.Snapshot().ReceiptHead {
			return nil, fmt.Errorf("%w: broken prev_hash at seq %d", ErrCorruptLedger, wantSeq)
		}
		hHex := hexHash(sr.Receipt.Hash())
		if rr.ReceiptHash != hHex {
			return nil, fmt.Errorf("%w: receipt hash mismatch at seq %d", ErrCorruptLedger, wantSeq)
		}

		isGenesis := i == 0 && peerLim > 0
		if isGenesis {
			if sr.Receipt.Action != chargeledger.ScopeTransfer ||
				sr.Receipt.FromScope != localParty ||
				sr.Receipt.ToScope != pr.PeerParty ||
				sr.Receipt.Amount != peerLim {
				return nil, fmt.Errorf("%w: invalid genesis receipt for peer %q", ErrCorruptLedger, pr.PeerParty)
			}
			if sr.Signer != "" || len(sr.Signature) > 0 {
				if err := verifyReceiptSelfSignature(sr); err != nil {
					return nil, fmt.Errorf("%w: invalid genesis signature: %v", ErrCorruptLedger, err)
				}
			}
		} else {
			if sr.Signer == "" || len(sr.Signature) != ed25519.SignatureSize {
				return nil, fmt.Errorf("%w: unsigned receipt at seq %d", ErrCorruptLedger, wantSeq)
			}
			if err := verifyReceiptSelfSignature(sr); err != nil {
				return nil, fmt.Errorf("%w: bad receipt signature at seq %d: %v", ErrCorruptLedger, wantSeq, err)
			}
		}

		var replayed chargeledger.SignedScopeReceipt
		switch sr.Receipt.Action {
		case chargeledger.ScopeTransfer:
			replayed, err = sl.Transfer(sr.Receipt.FromScope, sr.Receipt.ToScope, sr.Receipt.Amount, nil)
		case chargeledger.ScopeReclaim:
			replayed, err = sl.Reclaim(sr.Receipt.FromScope, sr.Receipt.ToScope, sr.Receipt.Amount, nil)
		default:
			return nil, fmt.Errorf("%w: unsupported receipt action %q at seq %d", ErrCorruptLedger, sr.Receipt.Action, wantSeq)
		}
		if err != nil {
			return nil, fmt.Errorf("%w: replay receipt seq %d failed: %v", ErrCorruptLedger, wantSeq, err)
		}
		if replayed.Receipt != sr.Receipt {
			return nil, fmt.Errorf("%w: replayed receipt mismatch (state_root or fields) at seq %d", ErrCorruptLedger, wantSeq)
		}

		receiptByHash[hHex] = sr
		receiptBySeq[wantSeq] = sr
		if sr.Receipt.Action == chargeledger.ScopeTransfer && sr.Receipt.FromScope == pr.PeerParty && strings.HasPrefix(sr.Receipt.ToScope, escrowScopePrefix) {
			reservedIDsFromReceipts[strings.TrimPrefix(sr.Receipt.ToScope, escrowScopePrefix)] = struct{}{}
		}
		if !isGenesis && sr.Receipt.Action == chargeledger.ScopeTransfer && sr.Receipt.FromScope == localParty && sr.Receipt.ToScope == pr.PeerParty {
			settlementSeqsFromReceipts[wantSeq] = struct{}{}
		}
	}

	snap := sl.Snapshot()
	if snap.Seq != uint64(pr.Seq) || hexHash(snap.ReceiptHead) != pr.ReceiptHead || hexHash(snap.StateRoot) != pr.StateRoot {
		return nil, fmt.Errorf("%w: persisted peer head/state_root mismatch for %q", ErrCorruptLedger, pr.PeerParty)
	}
	if err := sl.VerifyConservation(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptLedger, err)
	}
	if err := sl.VerifyReceiptChain(nil); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptLedger, err)
	}

	if err := verifyPersistedReservations(localParty, pr.PeerParty, snap, reservations, receiptByHash, reservedIDsFromReceipts); err != nil {
		return nil, err
	}
	if err := verifyPersistedSettlements(localParty, pr.PeerParty, settlements, sReceipts, receiptBySeq, settlementSeqsFromReceipts); err != nil {
		return nil, err
	}

	return &reciprocityPeerState{
		peerParty: pr.PeerParty,
		policy: ReciprocityPolicy{
			LocalCreditLimit: localLim,
			PeerCreditLimit:  peerLim,
			Resource:         pr.Resource,
		},
		netID: netID,
		resID: resID,
		sl:    sl,
	}, nil
}

func verifyPersistedReservations(
	localParty, peerParty string,
	snap chargeledger.ScopeSnapshot,
	reservations []reciprocityReservationRow,
	receiptByHash map[string]chargeledger.SignedScopeReceipt,
	reservedIDsFromReceipts map[string]struct{},
) error {
	expectedEscrows := make(map[string]uint64)
	seenReqIDs := make(map[string]struct{}, len(reservations))

	for _, res := range reservations {
		if err := validateReciprocityIdentifier("request_id", res.RequestID); err != nil {
			return fmt.Errorf("%w: invalid reservation id %q", ErrCorruptLedger, res.RequestID)
		}
		if res.Amount <= 0 || res.Consumed < 0 || res.Consumed > res.Amount {
			return fmt.Errorf("%w: invalid reservation amounts for %q", ErrCorruptLedger, res.RequestID)
		}
		seenReqIDs[res.RequestID] = struct{}{}

		var resBR BilateralReceipt
		if err := json.Unmarshal([]byte(res.ReserveReceiptJSON), &resBR); err != nil || len(resBR.Receipts) != 1 {
			return fmt.Errorf("%w: invalid reserve receipt json for %q", ErrCorruptLedger, res.RequestID)
		}
		r0 := resBR.Receipts[0]
		stored0, ok := receiptByHash[hexHash(r0.Receipt.Hash())]
		if !ok || !signedReceiptsEqual(stored0, r0) ||
			r0.Receipt.Action != chargeledger.ScopeTransfer ||
			r0.Receipt.FromScope != peerParty ||
			r0.Receipt.ToScope != escrowScope(res.RequestID) ||
			r0.Receipt.Amount != uint64(res.Amount) {
			return fmt.Errorf("%w: reserve receipt mismatch for %q", ErrCorruptLedger, res.RequestID)
		}

		escrow := escrowScope(res.RequestID)
		switch res.State {
		case reservationStateReserved:
			if res.Consumed != 0 || res.SettleReceiptJSON != "" {
				return fmt.Errorf("%w: reserved row %q carries settlement data", ErrCorruptLedger, res.RequestID)
			}
			expectedEscrows[escrow] = uint64(res.Amount)
		case reservationStateCommitted:
			var setBR BilateralReceipt
			if err := json.Unmarshal([]byte(res.SettleReceiptJSON), &setBR); err != nil || len(setBR.Receipts) == 0 || len(setBR.Receipts) > 2 {
				return fmt.Errorf("%w: invalid commit receipt json for %q", ErrCorruptLedger, res.RequestID)
			}
			var gotConsumed, gotReleased uint64
			for _, sr := range setBR.Receipts {
				stored, ok := receiptByHash[hexHash(sr.Receipt.Hash())]
				if !ok || !signedReceiptsEqual(stored, sr) || sr.Receipt.FromScope != escrow {
					return fmt.Errorf("%w: commit receipt missing from chain for %q", ErrCorruptLedger, res.RequestID)
				}
				switch sr.Receipt.Action {
				case chargeledger.ScopeTransfer:
					if sr.Receipt.ToScope != localParty || gotConsumed != 0 {
						return fmt.Errorf("%w: invalid commit transfer receipt for %q", ErrCorruptLedger, res.RequestID)
					}
					gotConsumed = sr.Receipt.Amount
				case chargeledger.ScopeReclaim:
					if sr.Receipt.ToScope != peerParty || gotReleased != 0 {
						return fmt.Errorf("%w: invalid commit reclaim receipt for %q", ErrCorruptLedger, res.RequestID)
					}
					gotReleased = sr.Receipt.Amount
				default:
					return fmt.Errorf("%w: invalid commit action %q for %q", ErrCorruptLedger, sr.Receipt.Action, res.RequestID)
				}
			}
			if gotConsumed != uint64(res.Consumed) || gotConsumed+gotReleased != uint64(res.Amount) {
				return fmt.Errorf("%w: commit amounts disagree for %q", ErrCorruptLedger, res.RequestID)
			}
		case reservationStateReleased:
			if res.Consumed != 0 {
				return fmt.Errorf("%w: released row %q has non-zero consumed", ErrCorruptLedger, res.RequestID)
			}
			var relBR BilateralReceipt
			if err := json.Unmarshal([]byte(res.SettleReceiptJSON), &relBR); err != nil || len(relBR.Receipts) != 1 {
				return fmt.Errorf("%w: invalid release receipt json for %q", ErrCorruptLedger, res.RequestID)
			}
			sr := relBR.Receipts[0]
			stored, ok := receiptByHash[hexHash(sr.Receipt.Hash())]
			if !ok || !signedReceiptsEqual(stored, sr) ||
				sr.Receipt.Action != chargeledger.ScopeReclaim ||
				sr.Receipt.FromScope != escrow ||
				sr.Receipt.ToScope != peerParty ||
				sr.Receipt.Amount != uint64(res.Amount) {
				return fmt.Errorf("%w: release receipt mismatch for %q", ErrCorruptLedger, res.RequestID)
			}
		default:
			return fmt.Errorf("%w: unknown reservation state %q", ErrCorruptLedger, res.State)
		}
	}

	for reqID := range reservedIDsFromReceipts {
		if _, ok := seenReqIDs[reqID]; !ok {
			return fmt.Errorf("%w: missing reservation row for receipt request %q", ErrCorruptLedger, reqID)
		}
	}

	activeEscrows := 0
	for name, acct := range snap.Scopes {
		if name == localParty || name == peerParty {
			continue
		}
		if !strings.HasPrefix(name, escrowScopePrefix) {
			return fmt.Errorf("%w: unexpected scope %q", ErrCorruptLedger, name)
		}
		if acct.Available > 0 {
			activeEscrows++
			if expectedEscrows[name] != acct.Available {
				return fmt.Errorf("%w: escrow %q available %d != expected %d", ErrCorruptLedger, name, acct.Available, expectedEscrows[name])
			}
		}
	}
	if activeEscrows != len(expectedEscrows) {
		return fmt.Errorf("%w: active escrow count %d != expected %d", ErrCorruptLedger, activeEscrows, len(expectedEscrows))
	}
	return nil
}

func verifyPersistedSettlements(
	localParty, peerParty string,
	settlements []reciprocitySettlementRow,
	sReceipts []reciprocitySettlementReceiptRow,
	receiptBySeq map[uint64]chargeledger.SignedScopeReceipt,
	settlementSeqsFromReceipts map[uint64]struct{},
) error {
	hashesByDigest := make(map[string]map[string]struct{}, len(settlements))
	for _, sr := range sReceipts {
		set := hashesByDigest[sr.SettlementDigest]
		if set == nil {
			set = make(map[string]struct{})
			hashesByDigest[sr.SettlementDigest] = set
		}
		set[sr.PeerReceiptHash] = struct{}{}
	}

	seenSettlementSeqs := make(map[uint64]struct{}, len(settlements))
	seenDigests := make(map[string]struct{}, len(settlements))

	for _, st := range settlements {
		if st.Amount <= 0 || st.LocalReceiptSeq <= 0 {
			return fmt.Errorf("%w: invalid settlement row amounts", ErrCorruptLedger)
		}
		localSeq := uint64(st.LocalReceiptSeq)
		seenSettlementSeqs[localSeq] = struct{}{}
		seenDigests[st.SettlementDigest] = struct{}{}

		localSR, ok := receiptBySeq[localSeq]
		if !ok || hexHash(localSR.Receipt.Hash()) != st.LocalReceiptHash ||
			localSR.Receipt.Action != chargeledger.ScopeTransfer ||
			localSR.Receipt.FromScope != localParty ||
			localSR.Receipt.ToScope != peerParty ||
			localSR.Receipt.Amount != uint64(st.Amount) {
			return fmt.Errorf("%w: settlement local receipt mismatch at seq %d", ErrCorruptLedger, localSeq)
		}

		var br BilateralReceipt
		if err := json.Unmarshal([]byte(st.CountersignedJSON), &br); err != nil {
			return fmt.Errorf("%w: decode countersigned settlement: %v", ErrCorruptLedger, err)
		}
		if hexHash(bilateralCountersignDigest(br.Receipts)) != st.SettlementDigest {
			return fmt.Errorf("%w: settlement digest mismatch", ErrCorruptLedger)
		}
		localPub, err := hex.DecodeString(string(localSR.Signer))
		if err != nil || len(localPub) != ed25519.PublicKeySize {
			return fmt.Errorf("%w: invalid local receipt signer", ErrCorruptLedger)
		}
		if err := VerifyBilateralReceipt(br, nil, ed25519.PublicKey(localPub)); err != nil {
			return fmt.Errorf("%w: invalid settlement countersignature: %v", ErrCorruptLedger, err)
		}

		gotHashes := hashesByDigest[st.SettlementDigest]
		if len(gotHashes) != len(br.Receipts) {
			return fmt.Errorf("%w: settlement receipt index count mismatch", ErrCorruptLedger)
		}
		for _, pr := range br.Receipts {
			if _, ok := gotHashes[hexHash(pr.Receipt.Hash())]; !ok {
				return fmt.Errorf("%w: settlement receipt index missing peer receipt", ErrCorruptLedger)
			}
		}
	}

	if len(seenSettlementSeqs) != len(settlementSeqsFromReceipts) {
		return fmt.Errorf("%w: settlement receipt count mismatch", ErrCorruptLedger)
	}
	for seq := range settlementSeqsFromReceipts {
		if _, ok := seenSettlementSeqs[seq]; !ok {
			return fmt.Errorf("%w: missing settlement row for seq %d", ErrCorruptLedger, seq)
		}
	}
	for digest := range hashesByDigest {
		if _, ok := seenDigests[digest]; !ok {
			return fmt.Errorf("%w: orphan settlement receipt digest %s", ErrCorruptLedger, digest)
		}
	}
	return nil
}

func verifyPeerHeadTx(ctx context.Context, tx *sql.Tx, entry *reciprocityPeerState) error {
	pr, found, err := loadPeerRowTx(ctx, tx, entry.peerParty)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: peer %q missing from sqlite", ErrCorruptLedger, entry.peerParty)
	}
	snap := entry.sl.Snapshot()
	if pr.Resource != entry.policy.Resource ||
		pr.LocalLimit != int64(entry.policy.LocalCreditLimit) ||
		pr.PeerLimit != int64(entry.policy.PeerCreditLimit) ||
		pr.Seq != int64(snap.Seq) ||
		pr.ReceiptHead != hexHash(snap.ReceiptHead) ||
		pr.StateRoot != hexHash(snap.StateRoot) {
		return fmt.Errorf("%w: sqlite peer state diverges from verified ledger for %q", ErrCorruptLedger, entry.peerParty)
	}
	return nil
}

func insertPeerTx(ctx context.Context, tx *sql.Tx, peerParty string, policy ReciprocityPolicy, snap chargeledger.ScopeSnapshot) error {
	if snap.Seq > math.MaxInt64 {
		return fmt.Errorf("%w: sequence overflow", ErrInvalidRequest)
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO reciprocity_peers (peer_party, resource, local_credit_limit, peer_credit_limit, seq, receipt_head, state_root)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`, peerParty, policy.Resource, int64(policy.LocalCreditLimit), int64(policy.PeerCreditLimit), int64(snap.Seq), hexHash(snap.ReceiptHead), hexHash(snap.StateRoot))
	if err != nil {
		return fmt.Errorf("compute: insert reciprocity peer: %w", err)
	}
	return nil
}

func updatePeerHeadTx(ctx context.Context, tx *sql.Tx, peerParty string, snap chargeledger.ScopeSnapshot) error {
	if snap.Seq > math.MaxInt64 {
		return fmt.Errorf("%w: sequence overflow", ErrInvalidRequest)
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE reciprocity_peers
		SET seq = ?, receipt_head = ?, state_root = ?
		WHERE peer_party = ?
	`, int64(snap.Seq), hexHash(snap.ReceiptHead), hexHash(snap.StateRoot), peerParty)
	if err != nil {
		return fmt.Errorf("compute: update reciprocity peer head: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		return fmt.Errorf("%w: peer row missing during update for %q", ErrCorruptLedger, peerParty)
	}
	return nil
}

func insertReceiptsTx(ctx context.Context, tx *sql.Tx, peerParty string, receipts []chargeledger.SignedScopeReceipt) error {
	for _, sr := range receipts {
		if sr.Receipt.Seq == 0 || sr.Receipt.Seq > math.MaxInt64 {
			return fmt.Errorf("%w: receipt seq out of range", ErrInvalidRequest)
		}
		raw, err := json.Marshal(sr)
		if err != nil {
			return fmt.Errorf("compute: marshal receipt: %w", err)
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO reciprocity_receipts (peer_party, seq, receipt_hash, receipt_json)
			VALUES (?, ?, ?, ?)
		`, peerParty, int64(sr.Receipt.Seq), hexHash(sr.Receipt.Hash()), string(raw))
		if err != nil {
			return fmt.Errorf("compute: insert reciprocity receipt: %w", err)
		}
	}
	return nil
}

func loadReservationTx(ctx context.Context, tx *sql.Tx, peerParty, requestID string) (reciprocityReservationRow, bool, error) {
	var rr reciprocityReservationRow
	rr.RequestID = requestID
	err := tx.QueryRowContext(ctx, `
		SELECT amount, consumed, state, reserve_receipt_json, settle_receipt_json
		FROM reciprocity_reservations
		WHERE peer_party = ? AND request_id = ?
	`, peerParty, requestID).Scan(&rr.Amount, &rr.Consumed, &rr.State, &rr.ReserveReceiptJSON, &rr.SettleReceiptJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return reciprocityReservationRow{}, false, nil
	}
	if err != nil {
		return reciprocityReservationRow{}, false, fmt.Errorf("compute: load reservation: %w", err)
	}
	if rr.Amount <= 0 || rr.Consumed < 0 || rr.Consumed > rr.Amount {
		return reciprocityReservationRow{}, false, fmt.Errorf("%w: invalid reservation row for %q", ErrCorruptLedger, requestID)
	}
	return rr, true, nil
}

func insertReservationTx(ctx context.Context, tx *sql.Tx, peerParty, requestID string, amount uint64, reserveReceiptJSON string) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO reciprocity_reservations (peer_party, request_id, amount, consumed, state, reserve_receipt_json, settle_receipt_json)
		VALUES (?, ?, ?, 0, ?, ?, '')
	`, peerParty, requestID, int64(amount), reservationStateReserved, reserveReceiptJSON)
	if err != nil {
		return fmt.Errorf("compute: insert reciprocity reservation: %w", err)
	}
	return nil
}

func settleReservationTx(ctx context.Context, tx *sql.Tx, peerParty, requestID, state string, consumed uint64, settleReceiptJSON string) error {
	res, err := tx.ExecContext(ctx, `
		UPDATE reciprocity_reservations
		SET state = ?, consumed = ?, settle_receipt_json = ?
		WHERE peer_party = ? AND request_id = ? AND state = ?
	`, state, int64(consumed), settleReceiptJSON, peerParty, requestID, reservationStateReserved)
	if err != nil {
		return fmt.Errorf("compute: update reciprocity reservation: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		return fmt.Errorf("%w: reservation %q state transition failed", ErrCorruptLedger, requestID)
	}
	return nil
}

func loadSettlementByDigestTx(ctx context.Context, tx *sql.Tx, peerParty, digest string) (BilateralReceipt, bool, error) {
	var raw string
	err := tx.QueryRowContext(ctx, `
		SELECT countersigned_json
		FROM reciprocity_settlements
		WHERE peer_party = ? AND settlement_digest = ?
	`, peerParty, digest).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return BilateralReceipt{}, false, nil
	}
	if err != nil {
		return BilateralReceipt{}, false, fmt.Errorf("compute: load settlement: %w", err)
	}
	var br BilateralReceipt
	if err := json.Unmarshal([]byte(raw), &br); err != nil {
		return BilateralReceipt{}, false, fmt.Errorf("%w: decode settlement: %v", ErrCorruptLedger, err)
	}
	return br, true, nil
}

func settlementReceiptExistsTx(ctx context.Context, tx *sql.Tx, peerParty, receiptHash string) (bool, error) {
	var dummy int
	err := tx.QueryRowContext(ctx, `
		SELECT 1
		FROM reciprocity_settlement_receipts
		WHERE peer_party = ? AND peer_receipt_hash = ?
	`, peerParty, receiptHash).Scan(&dummy)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("compute: lookup settlement receipt: %w", err)
	}
	return true, nil
}

func insertSettlementTx(
	ctx context.Context,
	tx *sql.Tx,
	peerParty, settlementDigest string,
	amount uint64,
	localSR chargeledger.SignedScopeReceipt,
	countersignedJSON string,
	peerHashes []string,
) error {
	if localSR.Receipt.Seq == 0 || localSR.Receipt.Seq > math.MaxInt64 {
		return fmt.Errorf("%w: local receipt seq out of range", ErrInvalidRequest)
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO reciprocity_settlements (peer_party, settlement_digest, amount, local_receipt_seq, local_receipt_hash, countersigned_json)
		VALUES (?, ?, ?, ?, ?, ?)
	`, peerParty, settlementDigest, int64(amount), int64(localSR.Receipt.Seq), hexHash(localSR.Receipt.Hash()), countersignedJSON)
	if err != nil {
		return fmt.Errorf("compute: insert reciprocity settlement: %w", err)
	}
	for _, h := range peerHashes {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO reciprocity_settlement_receipts (peer_party, peer_receipt_hash, settlement_digest)
			VALUES (?, ?, ?)
		`, peerParty, h, settlementDigest)
		if err != nil {
			return fmt.Errorf("compute: insert reciprocity settlement receipt: %w", err)
		}
	}
	return nil
}

func signedReceiptsEqual(a, b chargeledger.SignedScopeReceipt) bool {
	return a.Receipt == b.Receipt && a.Signer == b.Signer && bytes.Equal(a.Signature, b.Signature)
}
