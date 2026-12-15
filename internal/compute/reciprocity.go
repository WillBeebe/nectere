package compute

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/chargeledger"
)

const (
	reciprocityNetworkDomain     = "nectere/compute/reciprocity/network/v1"
	reciprocityResourceDomain    = "nectere/compute/reciprocity/resource/v1"
	reciprocityCountersignDomain = "nectere/compute/reciprocity/bilateral-receipt/v1"
	defaultReciprocityResource   = "compute"
	escrowScopePrefix            = "escrow:"
	maxReciprocityIDLen          = 256

	reservationStateReserved  = "reserved"
	reservationStateCommitted = "committed"
	reservationStateReleased  = "released"
)

var (
	// ErrCreditExceeded indicates insufficient available peer or local credit
	// under the configured bilateral reciprocity policy.
	ErrCreditExceeded = errors.New("compute: reciprocity credit limit exceeded")
	// ErrCreditConflict indicates an immutable reservation, policy, or
	// settlement identifier was reused with conflicting parameters.
	ErrCreditConflict = errors.New("compute: reciprocity request conflict")
)

// ReciprocityPolicy defines the initial bilateral credit limits and unit
// resource name for a peer relationship. Total conserved supply equals
// LocalCreditLimit + PeerCreditLimit.
type ReciprocityPolicy struct {
	LocalCreditLimit uint64 `json:"local_credit_limit"`
	PeerCreditLimit  uint64 `json:"peer_credit_limit"`
	Resource         string `json:"resource"`
}

// ReciprocityBalance reports the current zero-sum credit state for one peer.
type ReciprocityBalance struct {
	PeerParty         string `json:"peer_party"`
	Resource          string `json:"resource"`
	LocalAvailable    uint64 `json:"local_available"`
	PeerAvailable     uint64 `json:"peer_available"`
	Reserved          uint64 `json:"reserved"`
	InitialLocalLimit uint64 `json:"initial_local_limit"`
	InitialPeerLimit  uint64 `json:"initial_peer_limit"`
	NetBalance        int64  `json:"net_balance"`
	Seq               uint64 `json:"seq"`
	ReceiptHead       string `json:"receipt_head"`
	StateRoot         string `json:"state_root"`
}

// BilateralReceipt bundles one or more hash-chained SignedScopeReceipts along
// with an optional Ed25519 countersignature over the domain-separated digest
// of the receipt hashes.
type BilateralReceipt struct {
	Receipts         []chargeledger.SignedScopeReceipt `json:"receipts"`
	CounterSigner    string                            `json:"counter_signer,omitempty"`
	CounterSignature []byte                            `json:"counter_signature,omitempty"`
}

type reciprocityPeerState struct {
	peerParty string
	policy    ReciprocityPolicy
	netID     chargeledger.Hash
	resID     chargeledger.Hash
	sl        *chargeledger.ScopeLedger
}

// ReciprocityLedger manages persistent, crash-safe bilateral credit lines per
// (localParty, peerParty, resource) backed by SQLite and chargeledger.ScopeLedger.
type ReciprocityLedger struct {
	mu         sync.Mutex
	db         *sql.DB
	localParty string
	peers      map[string]*reciprocityPeerState
}

// NewReciprocityLedger initializes the reciprocity schema if needed, replays
// all persisted receipts from db, verifies hash chains, signatures,
// conservation, and StateRoots, and returns a ready ReciprocityLedger.
func NewReciprocityLedger(db *sql.DB, localParty string) (*ReciprocityLedger, error) {
	if db == nil {
		return nil, fmt.Errorf("%w: nil db", ErrInvalidConfig)
	}
	if err := validateReciprocityParty("local_party", localParty); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if err := EnsureReciprocitySchema(db); err != nil {
		return nil, err
	}
	r := &ReciprocityLedger{
		db:         db,
		localParty: localParty,
		peers:      make(map[string]*reciprocityPeerState),
	}
	if err := r.loadAndVerifyAll(context.Background()); err != nil {
		return nil, err
	}
	return r, nil
}

// ConfigurePeer registers or verifies an immutable bilateral credit policy for
// peerParty. Initial balances start at localParty=LocalCreditLimit and
// peerParty=PeerCreditLimit. Re-calling with an identical policy is a no-op;
// re-calling with a conflicting policy returns ErrCreditConflict.
func (r *ReciprocityLedger) ConfigurePeer(ctx context.Context, peerParty string, policy ReciprocityPolicy) error {
	if err := checkReciprocityCtx(ctx); err != nil {
		return err
	}
	if err := validateReciprocityParty("peer_party", peerParty); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if peerParty == r.localParty {
		return fmt.Errorf("%w: peer_party must differ from local_party %q", ErrInvalidConfig, r.localParty)
	}
	norm, totalSupply, err := normalizeReciprocityPolicy(policy)
	if err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if existing, ok := r.peers[peerParty]; ok {
		if existing.policy == norm {
			return nil
		}
		return fmt.Errorf("%w: peer %q already configured with conflicting policy", ErrCreditConflict, peerParty)
	}

	netID := bilateralNetworkID(r.localParty, peerParty, norm.Resource)
	resID := reciprocityResourceID(norm.Resource)
	sl, err := chargeledger.NewScopeLedger(r.localParty, totalSupply, netID, resID)
	if err != nil {
		return fmt.Errorf("%w: init scope ledger: %v", ErrInvalidConfig, err)
	}
	var initReceipts []chargeledger.SignedScopeReceipt
	if norm.PeerCreditLimit > 0 {
		sr, err := sl.Transfer(r.localParty, peerParty, norm.PeerCreditLimit, nil)
		if err != nil {
			return fmt.Errorf("%w: init peer credit: %v", ErrInvalidConfig, err)
		}
		initReceipts = append(initReceipts, sr)
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("compute: begin configure peer tx: %w", err)
	}
	defer tx.Rollback()

	snap := sl.Snapshot()
	if err := insertPeerTx(ctx, tx, peerParty, norm, snap); err != nil {
		return err
	}
	if err := insertReceiptsTx(ctx, tx, peerParty, initReceipts); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("compute: commit configure peer tx: %w", err)
	}

	r.peers[peerParty] = &reciprocityPeerState{
		peerParty: peerParty,
		policy:    norm,
		netID:     netID,
		resID:     resID,
		sl:        sl,
	}
	return nil
}

// Reserve locks amount from peerParty's available credit into escrow:<requestID>.
// It is idempotent on exact replay of (peerParty, requestID, amount), returns
// ErrCreditExceeded if peerParty lacks credit, and returns ErrCreditConflict
// if requestID was already used with a different amount or settled state.
func (r *ReciprocityLedger) Reserve(ctx context.Context, peerParty, requestID string, amount uint64, signer ed25519.PrivateKey) (BilateralReceipt, error) {
	if err := checkReciprocityCtx(ctx); err != nil {
		return BilateralReceipt{}, err
	}
	if err := validateReciprocityParty("peer_party", peerParty); err != nil {
		return BilateralReceipt{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if err := validateReciprocityIdentifier("request_id", requestID); err != nil {
		return BilateralReceipt{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if amount == 0 || amount > chargeledger.MaxChargeAmount {
		return BilateralReceipt{}, fmt.Errorf("%w: %w", ErrInvalidRequest, chargeledger.ErrChargeAmount)
	}
	if _, err := validatePrivateSigner(signer); err != nil {
		return BilateralReceipt{}, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.peers[peerParty]
	if !ok {
		return BilateralReceipt{}, fmt.Errorf("%w: peer %q not configured", ErrNotFound, peerParty)
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return BilateralReceipt{}, fmt.Errorf("compute: begin reserve tx: %w", err)
	}
	defer tx.Rollback()

	if err := verifyPeerHeadTx(ctx, tx, entry); err != nil {
		return BilateralReceipt{}, err
	}

	resRow, found, err := loadReservationTx(ctx, tx, peerParty, requestID)
	if err != nil {
		return BilateralReceipt{}, err
	}
	if found {
		if resRow.Amount != int64(amount) || resRow.State != reservationStateReserved {
			return BilateralReceipt{}, fmt.Errorf("%w: request %q already exists with conflicting state or amount", ErrCreditConflict, requestID)
		}
		escrowAcct, ok := entry.sl.ScopeBalance(escrowScope(requestID))
		if !ok || escrowAcct.Available != amount {
			return BilateralReceipt{}, fmt.Errorf("%w: escrow mismatch for reserved request %q", ErrCorruptLedger, requestID)
		}
		var prev BilateralReceipt
		if err := json.Unmarshal([]byte(resRow.ReserveReceiptJSON), &prev); err != nil {
			return BilateralReceipt{}, fmt.Errorf("%w: decode reservation receipt: %v", ErrCorruptLedger, err)
		}
		return cloneBilateralReceipt(prev), nil
	}

	peerAcct, ok := entry.sl.ScopeBalance(peerParty)
	if !ok || peerAcct.Available < amount {
		return BilateralReceipt{}, fmt.Errorf("%w: %w: peer %q available %d < requested %d", ErrCreditExceeded, chargeledger.ErrBudgetCapacity, peerParty, peerAcct.Available, amount)
	}

	sr, err := entry.sl.Transfer(peerParty, escrowScope(requestID), amount, signer)
	if err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, fmt.Errorf("compute: reserve transfer: %w", err)
	}
	br := BilateralReceipt{Receipts: []chargeledger.SignedScopeReceipt{sr}}
	brJSON, err := json.Marshal(br)
	if err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, fmt.Errorf("compute: marshal reserve receipt: %w", err)
	}

	snap := entry.sl.Snapshot()
	if err := insertReceiptsTx(ctx, tx, peerParty, br.Receipts); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := insertReservationTx(ctx, tx, peerParty, requestID, amount, string(brJSON)); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := updatePeerHeadTx(ctx, tx, peerParty, snap); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := tx.Commit(); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, fmt.Errorf("compute: commit reserve tx: %w", err)
	}
	return cloneBilateralReceipt(br), nil
}

// Commit settles an active escrow reservation by moving consumed units from
// escrow:<requestID> to localParty and reclaiming any remainder back to
// peerParty. All balances stay in Available so reciprocal compute remains
// zero-sum and reusable. Replay with matching consumed returns the persisted
// receipt idempotently.
func (r *ReciprocityLedger) Commit(ctx context.Context, peerParty, requestID string, consumed uint64, signer ed25519.PrivateKey) (BilateralReceipt, error) {
	if err := checkReciprocityCtx(ctx); err != nil {
		return BilateralReceipt{}, err
	}
	if err := validateReciprocityParty("peer_party", peerParty); err != nil {
		return BilateralReceipt{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if err := validateReciprocityIdentifier("request_id", requestID); err != nil {
		return BilateralReceipt{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if consumed > chargeledger.MaxChargeAmount {
		return BilateralReceipt{}, fmt.Errorf("%w: %w", ErrInvalidRequest, chargeledger.ErrChargeAmount)
	}
	if _, err := validatePrivateSigner(signer); err != nil {
		return BilateralReceipt{}, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.peers[peerParty]
	if !ok {
		return BilateralReceipt{}, fmt.Errorf("%w: peer %q not configured", ErrNotFound, peerParty)
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return BilateralReceipt{}, fmt.Errorf("compute: begin commit tx: %w", err)
	}
	defer tx.Rollback()

	if err := verifyPeerHeadTx(ctx, tx, entry); err != nil {
		return BilateralReceipt{}, err
	}

	resRow, found, err := loadReservationTx(ctx, tx, peerParty, requestID)
	if err != nil {
		return BilateralReceipt{}, err
	}
	if !found {
		return BilateralReceipt{}, fmt.Errorf("%w: %w: request %q", ErrNotFound, chargeledger.ErrReservationNotFnd, requestID)
	}
	switch resRow.State {
	case reservationStateCommitted:
		if resRow.Consumed != int64(consumed) {
			return BilateralReceipt{}, fmt.Errorf("%w: request %q already committed with %d", ErrCreditConflict, requestID, resRow.Consumed)
		}
		var prev BilateralReceipt
		if err := json.Unmarshal([]byte(resRow.SettleReceiptJSON), &prev); err != nil {
			return BilateralReceipt{}, fmt.Errorf("%w: decode commit receipt: %v", ErrCorruptLedger, err)
		}
		return cloneBilateralReceipt(prev), nil
	case reservationStateReleased:
		return BilateralReceipt{}, fmt.Errorf("%w: request %q already released", ErrCreditConflict, requestID)
	case reservationStateReserved:
		escrowAcct, ok := entry.sl.ScopeBalance(escrowScope(requestID))
		if !ok || escrowAcct.Available != uint64(resRow.Amount) {
			return BilateralReceipt{}, fmt.Errorf("%w: escrow mismatch for reserved request %q", ErrCorruptLedger, requestID)
		}
	default:
		return BilateralReceipt{}, fmt.Errorf("%w: unknown reservation state %q", ErrCorruptLedger, resRow.State)
	}

	reservedAmt := uint64(resRow.Amount)
	if consumed > reservedAmt {
		return BilateralReceipt{}, fmt.Errorf("%w: %w: consumed %d > reserved %d", ErrCreditConflict, chargeledger.ErrChargeAmount, consumed, reservedAmt)
	}

	escrow := escrowScope(requestID)
	remainder := reservedAmt - consumed
	var receipts []chargeledger.SignedScopeReceipt
	if consumed > 0 {
		sr, err := entry.sl.Transfer(escrow, r.localParty, consumed, signer)
		if err != nil {
			r.rollbackAndResyncLocked(tx, peerParty)
			return BilateralReceipt{}, fmt.Errorf("compute: commit transfer: %w", err)
		}
		receipts = append(receipts, sr)
	}
	if remainder > 0 {
		sr, err := entry.sl.Reclaim(escrow, peerParty, remainder, signer)
		if err != nil {
			r.rollbackAndResyncLocked(tx, peerParty)
			return BilateralReceipt{}, fmt.Errorf("compute: commit reclaim: %w", err)
		}
		receipts = append(receipts, sr)
	}

	br := BilateralReceipt{Receipts: receipts}
	brJSON, err := json.Marshal(br)
	if err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, fmt.Errorf("compute: marshal commit receipt: %w", err)
	}

	snap := entry.sl.Snapshot()
	if err := insertReceiptsTx(ctx, tx, peerParty, br.Receipts); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := settleReservationTx(ctx, tx, peerParty, requestID, reservationStateCommitted, consumed, string(brJSON)); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := updatePeerHeadTx(ctx, tx, peerParty, snap); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := tx.Commit(); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, fmt.Errorf("compute: commit settle tx: %w", err)
	}
	return cloneBilateralReceipt(br), nil
}

// Release cancels an active reservation, reclaiming 100% of the escrowed
// balance back to peerParty. Replay of an already-released reservation returns
// the persisted receipt idempotently.
func (r *ReciprocityLedger) Release(ctx context.Context, peerParty, requestID string, signer ed25519.PrivateKey) (BilateralReceipt, error) {
	if err := checkReciprocityCtx(ctx); err != nil {
		return BilateralReceipt{}, err
	}
	if err := validateReciprocityParty("peer_party", peerParty); err != nil {
		return BilateralReceipt{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if err := validateReciprocityIdentifier("request_id", requestID); err != nil {
		return BilateralReceipt{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if _, err := validatePrivateSigner(signer); err != nil {
		return BilateralReceipt{}, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.peers[peerParty]
	if !ok {
		return BilateralReceipt{}, fmt.Errorf("%w: peer %q not configured", ErrNotFound, peerParty)
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return BilateralReceipt{}, fmt.Errorf("compute: begin release tx: %w", err)
	}
	defer tx.Rollback()

	if err := verifyPeerHeadTx(ctx, tx, entry); err != nil {
		return BilateralReceipt{}, err
	}

	resRow, found, err := loadReservationTx(ctx, tx, peerParty, requestID)
	if err != nil {
		return BilateralReceipt{}, err
	}
	if !found {
		return BilateralReceipt{}, fmt.Errorf("%w: %w: request %q", ErrNotFound, chargeledger.ErrReservationNotFnd, requestID)
	}
	switch resRow.State {
	case reservationStateReleased:
		var prev BilateralReceipt
		if err := json.Unmarshal([]byte(resRow.SettleReceiptJSON), &prev); err != nil {
			return BilateralReceipt{}, fmt.Errorf("%w: decode release receipt: %v", ErrCorruptLedger, err)
		}
		return cloneBilateralReceipt(prev), nil
	case reservationStateCommitted:
		return BilateralReceipt{}, fmt.Errorf("%w: request %q already committed", ErrCreditConflict, requestID)
	case reservationStateReserved:
		escrowAcct, ok := entry.sl.ScopeBalance(escrowScope(requestID))
		if !ok || escrowAcct.Available != uint64(resRow.Amount) {
			return BilateralReceipt{}, fmt.Errorf("%w: escrow mismatch for reserved request %q", ErrCorruptLedger, requestID)
		}
	default:
		return BilateralReceipt{}, fmt.Errorf("%w: unknown reservation state %q", ErrCorruptLedger, resRow.State)
	}

	reservedAmt := uint64(resRow.Amount)
	sr, err := entry.sl.Reclaim(escrowScope(requestID), peerParty, reservedAmt, signer)
	if err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, fmt.Errorf("compute: release reclaim: %w", err)
	}
	br := BilateralReceipt{Receipts: []chargeledger.SignedScopeReceipt{sr}}
	brJSON, err := json.Marshal(br)
	if err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, fmt.Errorf("compute: marshal release receipt: %w", err)
	}

	snap := entry.sl.Snapshot()
	if err := insertReceiptsTx(ctx, tx, peerParty, br.Receipts); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := settleReservationTx(ctx, tx, peerParty, requestID, reservationStateReleased, 0, string(brJSON)); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := updatePeerHeadTx(ctx, tx, peerParty, snap); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := tx.Commit(); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, fmt.Errorf("compute: commit release tx: %w", err)
	}
	return cloneBilateralReceipt(br), nil
}

// RecordRemoteSettlement verifies a peer's signed ScopeReceipts via
// chargeledger.VerifySignedScopeReceipt, validates chain continuity and
// conservation, applies a reciprocal localParty -> peerParty transfer on the
// local ledger to replenish peerParty's credit line, and returns the
// countersigned BilateralReceipt.
func (r *ReciprocityLedger) RecordRemoteSettlement(
	ctx context.Context,
	peerParty string,
	receipt BilateralReceipt,
	peerPub ed25519.PublicKey,
	localSigner ed25519.PrivateKey,
) (BilateralReceipt, error) {
	if err := checkReciprocityCtx(ctx); err != nil {
		return BilateralReceipt{}, err
	}
	if err := validateReciprocityParty("peer_party", peerParty); err != nil {
		return BilateralReceipt{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if len(peerPub) != ed25519.PublicKeySize {
		return BilateralReceipt{}, fmt.Errorf("%w: %w", ErrInvalidSignature, chargeledger.ErrChargeSignature)
	}
	localPub, err := validatePrivateSigner(localSigner)
	if err != nil {
		return BilateralReceipt{}, err
	}
	if len(receipt.Receipts) == 0 {
		return BilateralReceipt{}, fmt.Errorf("%w: empty settlement receipts", ErrInvalidRequest)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.peers[peerParty]
	if !ok {
		return BilateralReceipt{}, fmt.Errorf("%w: peer %q not configured", ErrNotFound, peerParty)
	}

	settlementAmt, peerHashes, err := verifyRemoteSettlementReceipts(r.localParty, peerParty, entry.netID, entry.resID, receipt.Receipts, peerPub)
	if err != nil {
		return BilateralReceipt{}, err
	}
	settlementDigest := hexHash(bilateralCountersignDigest(receipt.Receipts))

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return BilateralReceipt{}, fmt.Errorf("compute: begin settlement tx: %w", err)
	}
	defer tx.Rollback()

	if err := verifyPeerHeadTx(ctx, tx, entry); err != nil {
		return BilateralReceipt{}, err
	}

	if existing, found, err := loadSettlementByDigestTx(ctx, tx, peerParty, settlementDigest); err != nil {
		return BilateralReceipt{}, err
	} else if found {
		if len(receipt.CounterSignature) > 0 || receipt.CounterSigner != "" {
			if receipt.CounterSigner != existing.CounterSigner || !bytes.Equal(receipt.CounterSignature, existing.CounterSignature) {
				return BilateralReceipt{}, fmt.Errorf("%w: conflicting countersignature on replayed settlement", ErrCreditConflict)
			}
		}
		if err := VerifyBilateralReceipt(existing, peerPub, localPub); err != nil {
			return BilateralReceipt{}, fmt.Errorf("%w: %v", ErrCorruptLedger, err)
		}
		return cloneBilateralReceipt(existing), nil
	}

	for _, h := range peerHashes {
		used, err := settlementReceiptExistsTx(ctx, tx, peerParty, h)
		if err != nil {
			return BilateralReceipt{}, err
		}
		if used {
			return BilateralReceipt{}, fmt.Errorf("%w: peer receipt %s already settled", ErrCreditConflict, h)
		}
	}

	localAcct, ok := entry.sl.ScopeBalance(r.localParty)
	if !ok || localAcct.Available < settlementAmt {
		return BilateralReceipt{}, fmt.Errorf("%w: %w: local available %d < settlement %d", ErrCreditExceeded, chargeledger.ErrBudgetCapacity, localAcct.Available, settlementAmt)
	}

	countersigned, err := CountersignBilateralReceipt(receipt, localSigner)
	if err != nil {
		return BilateralReceipt{}, err
	}
	csJSON, err := json.Marshal(countersigned)
	if err != nil {
		return BilateralReceipt{}, fmt.Errorf("compute: marshal countersigned receipt: %w", err)
	}

	localSR, err := entry.sl.Transfer(r.localParty, peerParty, settlementAmt, localSigner)
	if err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, fmt.Errorf("compute: settlement transfer: %w", err)
	}

	snap := entry.sl.Snapshot()
	if err := insertReceiptsTx(ctx, tx, peerParty, []chargeledger.SignedScopeReceipt{localSR}); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := insertSettlementTx(ctx, tx, peerParty, settlementDigest, settlementAmt, localSR, string(csJSON), peerHashes); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := updatePeerHeadTx(ctx, tx, peerParty, snap); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, err
	}
	if err := tx.Commit(); err != nil {
		r.rollbackAndResyncLocked(tx, peerParty)
		return BilateralReceipt{}, fmt.Errorf("compute: commit settlement tx: %w", err)
	}
	return cloneBilateralReceipt(countersigned), nil
}

// Balance returns the current zero-sum credit balance snapshot for peerParty.
func (r *ReciprocityLedger) Balance(ctx context.Context, peerParty string) (ReciprocityBalance, error) {
	if err := checkReciprocityCtx(ctx); err != nil {
		return ReciprocityBalance{}, err
	}
	if err := validateReciprocityParty("peer_party", peerParty); err != nil {
		return ReciprocityBalance{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.peers[peerParty]
	if !ok {
		return ReciprocityBalance{}, fmt.Errorf("%w: peer %q not configured", ErrNotFound, peerParty)
	}
	return balanceFromState(r.localParty, entry), nil
}

// AllBalances returns balances for all configured peers sorted by PeerParty.
func (r *ReciprocityLedger) AllBalances(ctx context.Context) ([]ReciprocityBalance, error) {
	if err := checkReciprocityCtx(ctx); err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	names := make([]string, 0, len(r.peers))
	for name := range r.peers {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]ReciprocityBalance, 0, len(names))
	for _, name := range names {
		out = append(out, balanceFromState(r.localParty, r.peers[name]))
	}
	return out, nil
}

// Verify runs chargeledger.ScopeLedger.VerifyConservation and VerifyReceiptChain
// on peerParty's in-memory ledger and verifies all persisted SQLite rows,
// receipt signatures, StateRoots, reservations, and settlements match.
func (r *ReciprocityLedger) Verify(ctx context.Context, peerParty string) error {
	if err := checkReciprocityCtx(ctx); err != nil {
		return err
	}
	if err := validateReciprocityParty("peer_party", peerParty); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.peers[peerParty]
	if !ok {
		return fmt.Errorf("%w: peer %q not configured", ErrNotFound, peerParty)
	}
	if err := entry.sl.VerifyConservation(); err != nil {
		return fmt.Errorf("%w: %v", ErrCorruptLedger, err)
	}
	if err := entry.sl.VerifyReceiptChain(nil); err != nil {
		return fmt.Errorf("%w: %v", ErrCorruptLedger, err)
	}
	replayed, err := r.loadAndVerifyPeerFromDB(ctx, peerParty)
	if err != nil {
		return err
	}
	liveSnap := entry.sl.Snapshot()
	repSnap := replayed.sl.Snapshot()
	if liveSnap.Seq != repSnap.Seq || liveSnap.ReceiptHead != repSnap.ReceiptHead || liveSnap.StateRoot != repSnap.StateRoot {
		return fmt.Errorf("%w: in-memory state diverged from persisted sqlite state", ErrCorruptLedger)
	}
	return nil
}

// CountersignBilateralReceipt signs the domain-separated SHA-256 digest of
// r.Receipts' hashes using signer and returns a deep-copied BilateralReceipt.
func CountersignBilateralReceipt(r BilateralReceipt, signer ed25519.PrivateKey) (BilateralReceipt, error) {
	if len(r.Receipts) == 0 {
		return BilateralReceipt{}, fmt.Errorf("%w: cannot countersign empty bilateral receipt", ErrInvalidRequest)
	}
	pub, err := validatePrivateSigner(signer)
	if err != nil {
		return BilateralReceipt{}, err
	}
	digest := bilateralCountersignDigest(r.Receipts)
	sig := ed25519.Sign(signer, digest[:])

	out := cloneBilateralReceipt(r)
	out.CounterSigner = string(chargeledger.ChargeParty(pub))
	out.CounterSignature = sig
	return out, nil
}

// VerifyBilateralReceipt verifies every receipt in r.Receipts (against
// signerPub when non-nil, or against each receipt's embedded Signer when nil)
// and verifies r.CounterSignature against counterPub over the domain-separated
// digest of receipt hashes.
func VerifyBilateralReceipt(r BilateralReceipt, signerPub, counterPub ed25519.PublicKey) error {
	if len(r.Receipts) == 0 {
		return fmt.Errorf("%w: empty bilateral receipt", ErrInvalidRequest)
	}
	if signerPub != nil {
		if len(signerPub) != ed25519.PublicKeySize {
			return fmt.Errorf("%w: %w", ErrInvalidSignature, chargeledger.ErrChargeSignature)
		}
		for _, sr := range r.Receipts {
			if err := chargeledger.VerifySignedScopeReceipt(sr, signerPub); err != nil {
				return fmt.Errorf("%w: %w", ErrInvalidSignature, err)
			}
		}
	} else {
		for _, sr := range r.Receipts {
			if sr.Signer != "" || len(sr.Signature) > 0 {
				if err := verifyReceiptSelfSignature(sr); err != nil {
					return fmt.Errorf("%w: %w", ErrInvalidSignature, err)
				}
			}
		}
	}
	if len(counterPub) != ed25519.PublicKeySize || len(r.CounterSignature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: %w", ErrInvalidSignature, chargeledger.ErrChargeSignature)
	}
	if r.CounterSigner != string(chargeledger.ChargeParty(counterPub)) {
		return fmt.Errorf("%w: %w", ErrInvalidSignature, chargeledger.ErrChargeSignature)
	}
	digest := bilateralCountersignDigest(r.Receipts)
	if !ed25519.Verify(counterPub, digest[:], r.CounterSignature) {
		return fmt.Errorf("%w: %w", ErrInvalidSignature, chargeledger.ErrChargeSignature)
	}
	return nil
}

func verifyRemoteSettlementReceipts(
	localParty, peerParty string,
	wantNetID, wantResID chargeledger.Hash,
	receipts []chargeledger.SignedScopeReceipt,
	peerPub ed25519.PublicKey,
) (uint64, []string, error) {
	hashes := make([]string, 0, len(receipts))
	var prevHash chargeledger.Hash
	for i, sr := range receipts {
		if err := chargeledger.VerifySignedScopeReceipt(sr, peerPub); err != nil {
			return 0, nil, fmt.Errorf("%w: %w", ErrInvalidSignature, err)
		}
		if sr.Receipt.Seq == 0 {
			return 0, nil, fmt.Errorf("%w: zero receipt sequence", ErrCreditConflict)
		}
		if sr.Receipt.Amount == 0 || sr.Receipt.Amount > chargeledger.MaxChargeAmount ||
			sr.Receipt.Consumed > chargeledger.MaxChargeAmount || sr.Receipt.Released > chargeledger.MaxChargeAmount {
			return 0, nil, fmt.Errorf("%w: %w", ErrCreditConflict, chargeledger.ErrChargeAmount)
		}
		if sr.Receipt.NetworkID != wantNetID || sr.Receipt.ResourceID != wantResID {
			return 0, nil, fmt.Errorf("%w: receipt network/resource mismatch", ErrCreditConflict)
		}
		if i == 0 {
			if sr.Receipt.Seq == 1 && sr.Receipt.PrevHash != (chargeledger.Hash{}) {
				return 0, nil, fmt.Errorf("%w: seq 1 must have zero prev_hash", ErrCreditConflict)
			}
		} else {
			if sr.Receipt.Seq != receipts[i-1].Receipt.Seq+1 || sr.Receipt.PrevHash != prevHash {
				return 0, nil, fmt.Errorf("%w: broken receipt hash chain at index %d", ErrCreditConflict, i)
			}
		}
		h := sr.Receipt.Hash()
		prevHash = h
		hashes = append(hashes, hexHash(h))
	}

	amt, err := extractConservedSettlementAmount(localParty, peerParty, receipts)
	if err != nil {
		return 0, nil, err
	}
	return amt, hashes, nil
}

func extractConservedSettlementAmount(localParty, peerParty string, receipts []chargeledger.SignedScopeReceipt) (uint64, error) {
	// Pattern B: direct single ScopeTransfer localParty -> peerParty.
	if len(receipts) == 1 && receipts[0].Receipt.Action == chargeledger.ScopeTransfer &&
		receipts[0].Receipt.FromScope == localParty && receipts[0].Receipt.ToScope == peerParty {
		return receipts[0].Receipt.Amount, nil
	}

	// Pattern C: native ScopeLedger Reserve/Commit transitions.
	if isScopeCommitSequence(localParty, receipts) {
		return extractScopeCommitAmount(receipts)
	}

	// Pattern A: escrow Reserve (optional) + Commit transfer(escrow -> peerParty) + reclaim(escrow -> localParty).
	var (
		escrow      string
		hasReserve  bool
		reservedAmt uint64
		hasConsumed bool
		consumedAmt uint64
		hasReleased bool
		releasedAmt uint64
	)
	bindEscrow := func(s string) bool {
		if !strings.HasPrefix(s, escrowScopePrefix) || len(s) <= len(escrowScopePrefix) {
			return false
		}
		if escrow == "" {
			escrow = s
		}
		return escrow == s
	}

	for _, sr := range receipts {
		rec := sr.Receipt
		switch rec.Action {
		case chargeledger.ScopeTransfer:
			switch {
			case rec.FromScope == localParty && bindEscrow(rec.ToScope):
				if hasReserve || hasConsumed || hasReleased {
					return 0, fmt.Errorf("%w: out-of-order reserve receipt", ErrCreditConflict)
				}
				hasReserve = true
				reservedAmt = rec.Amount
			case bindEscrow(rec.FromScope) && rec.ToScope == peerParty:
				if hasConsumed {
					return 0, fmt.Errorf("%w: duplicate settlement transfer", ErrCreditConflict)
				}
				hasConsumed = true
				consumedAmt = rec.Amount
			default:
				return 0, fmt.Errorf("%w: unexpected transfer %s -> %s", ErrCreditConflict, rec.FromScope, rec.ToScope)
			}
		case chargeledger.ScopeReclaim:
			if !bindEscrow(rec.FromScope) || rec.ToScope != localParty {
				return 0, fmt.Errorf("%w: unexpected reclaim %s -> %s", ErrCreditConflict, rec.FromScope, rec.ToScope)
			}
			if hasReleased {
				return 0, fmt.Errorf("%w: duplicate settlement reclaim", ErrCreditConflict)
			}
			hasReleased = true
			releasedAmt = rec.Amount
		default:
			return 0, fmt.Errorf("%w: unsupported settlement action %q", ErrCreditConflict, rec.Action)
		}
	}

	if !hasConsumed || consumedAmt == 0 {
		return 0, fmt.Errorf("%w: settlement contains no peer credit transfer", ErrCreditConflict)
	}
	totalSettled, carry := bits.Add64(consumedAmt, releasedAmt, 0)
	if carry != 0 || totalSettled > chargeledger.MaxChargeAmount {
		return 0, fmt.Errorf("%w: %w", ErrCreditConflict, chargeledger.ErrConservation)
	}
	if hasReserve && reservedAmt != totalSettled {
		return 0, fmt.Errorf("%w: %w: reserved %d != consumed %d + released %d", ErrCreditConflict, chargeledger.ErrConservation, reservedAmt, consumedAmt, releasedAmt)
	}
	return consumedAmt, nil
}

func isScopeCommitSequence(localParty string, receipts []chargeledger.SignedScopeReceipt) bool {
	for _, sr := range receipts {
		if sr.Receipt.FromScope != localParty {
			return false
		}
		if sr.Receipt.Action != chargeledger.ScopeReserve && sr.Receipt.Action != chargeledger.ScopeCommit {
			return false
		}
	}
	return true
}

func extractScopeCommitAmount(receipts []chargeledger.SignedScopeReceipt) (uint64, error) {
	var (
		refID       string
		hasReserve  bool
		reservedAmt uint64
		hasCommit   bool
		consumedAmt uint64
	)
	for _, sr := range receipts {
		rec := sr.Receipt
		if rec.RefID == "" {
			return 0, fmt.Errorf("%w: missing ref_id in scope receipt", ErrCreditConflict)
		}
		if refID == "" {
			refID = rec.RefID
		} else if refID != rec.RefID {
			return 0, fmt.Errorf("%w: mismatched ref_id in scope receipts", ErrCreditConflict)
		}
		switch rec.Action {
		case chargeledger.ScopeReserve:
			if hasReserve || hasCommit {
				return 0, fmt.Errorf("%w: out-of-order scope reserve", ErrCreditConflict)
			}
			hasReserve = true
			reservedAmt = rec.Amount
		case chargeledger.ScopeCommit:
			if hasCommit {
				return 0, fmt.Errorf("%w: duplicate scope commit", ErrCreditConflict)
			}
			sum, carry := bits.Add64(rec.Consumed, rec.Released, 0)
			if carry != 0 || sum != rec.Amount {
				return 0, fmt.Errorf("%w: %w", ErrCreditConflict, chargeledger.ErrConservation)
			}
			if hasReserve && reservedAmt != rec.Amount {
				return 0, fmt.Errorf("%w: %w", ErrCreditConflict, chargeledger.ErrConservation)
			}
			hasCommit = true
			consumedAmt = rec.Consumed
		}
	}
	if !hasCommit || consumedAmt == 0 {
		return 0, fmt.Errorf("%w: settlement contains no committed consumption", ErrCreditConflict)
	}
	return consumedAmt, nil
}

func balanceFromState(localParty string, entry *reciprocityPeerState) ReciprocityBalance {
	snap := entry.sl.Snapshot()
	localAvail := snap.Scopes[localParty].Available
	peerAvail := snap.Scopes[entry.peerParty].Available
	var reserved uint64
	for name, acct := range snap.Scopes {
		if strings.HasPrefix(name, escrowScopePrefix) {
			reserved += acct.Available
		}
	}
	return ReciprocityBalance{
		PeerParty:         entry.peerParty,
		Resource:          entry.policy.Resource,
		LocalAvailable:    localAvail,
		PeerAvailable:     peerAvail,
		Reserved:          reserved,
		InitialLocalLimit: entry.policy.LocalCreditLimit,
		InitialPeerLimit:  entry.policy.PeerCreditLimit,
		NetBalance:        int64(localAvail) - int64(entry.policy.LocalCreditLimit),
		Seq:               snap.Seq,
		ReceiptHead:       hexHash(snap.ReceiptHead),
		StateRoot:         hexHash(snap.StateRoot),
	}
}

func bilateralNetworkID(partyA, partyB, resource string) chargeledger.Hash {
	if partyA > partyB {
		partyA, partyB = partyB, partyA
	}
	var buf []byte
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(partyA)))
	buf = append(buf, partyA...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(partyB)))
	buf = append(buf, partyB...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(resource)))
	buf = append(buf, resource...)
	return chargeledger.ChargeDigest(reciprocityNetworkDomain, buf)
}

func reciprocityResourceID(resource string) chargeledger.Hash {
	return chargeledger.ChargeDigest(reciprocityResourceDomain, []byte(resource))
}

func bilateralCountersignDigest(receipts []chargeledger.SignedScopeReceipt) chargeledger.Hash {
	buf := make([]byte, 0, 4+len(receipts)*32)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(receipts)))
	for _, sr := range receipts {
		h := sr.Receipt.Hash()
		buf = append(buf, h[:]...)
	}
	return chargeledger.ChargeDigest(reciprocityCountersignDomain, buf)
}

func escrowScope(requestID string) string {
	return escrowScopePrefix + requestID
}

func hexHash(h chargeledger.Hash) string {
	return hex.EncodeToString(h[:])
}

func checkReciprocityCtx(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil context", ErrInvalidRequest)
	}
	return ctx.Err()
}

func validateReciprocityParty(field, val string) error {
	if err := validateReciprocityIdentifier(field, val); err != nil {
		return err
	}
	if strings.HasPrefix(val, escrowScopePrefix) {
		return fmt.Errorf("%s cannot use reserved prefix %q", field, escrowScopePrefix)
	}
	return nil
}

func validateReciprocityIdentifier(field, val string) error {
	if val == "" || strings.TrimSpace(val) != val {
		return fmt.Errorf("%s must be non-empty without surrounding whitespace", field)
	}
	if len(val) > maxReciprocityIDLen {
		return fmt.Errorf("%s exceeds %d bytes", field, maxReciprocityIDLen)
	}
	if !utf8.ValidString(val) || strings.ContainsRune(val, '\x00') {
		return fmt.Errorf("%s contains invalid characters", field)
	}
	return nil
}

func normalizeReciprocityPolicy(p ReciprocityPolicy) (ReciprocityPolicy, uint64, error) {
	resource := p.Resource
	if resource == "" {
		resource = defaultReciprocityResource
	}
	if err := validateReciprocityIdentifier("resource", resource); err != nil {
		return ReciprocityPolicy{}, 0, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	total, carry := bits.Add64(p.LocalCreditLimit, p.PeerCreditLimit, 0)
	if carry != 0 || total == 0 || total > chargeledger.MaxChargeAmount {
		return ReciprocityPolicy{}, 0, fmt.Errorf("%w: %w: total credit supply out of range", ErrInvalidConfig, chargeledger.ErrChargeAmount)
	}
	if p.LocalCreditLimit > math.MaxInt64 || p.PeerCreditLimit > math.MaxInt64 {
		return ReciprocityPolicy{}, 0, fmt.Errorf("%w: %w", ErrInvalidConfig, chargeledger.ErrChargeAmount)
	}
	return ReciprocityPolicy{
		LocalCreditLimit: p.LocalCreditLimit,
		PeerCreditLimit:  p.PeerCreditLimit,
		Resource:         resource,
	}, total, nil
}

func validatePrivateSigner(key ed25519.PrivateKey) (ed25519.PublicKey, error) {
	if len(key) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSignature, chargeledger.ErrChargeSignature)
	}
	pub, ok := key.Public().(ed25519.PublicKey)
	if !ok || len(pub) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSignature, chargeledger.ErrChargeSignature)
	}
	return pub, nil
}

func verifyReceiptSelfSignature(sr chargeledger.SignedScopeReceipt) error {
	pk, err := hex.DecodeString(string(sr.Signer))
	if err != nil || len(pk) != ed25519.PublicKeySize {
		return chargeledger.ErrChargeSignature
	}
	return chargeledger.VerifySignedScopeReceipt(sr, ed25519.PublicKey(pk))
}

func cloneBilateralReceipt(r BilateralReceipt) BilateralReceipt {
	out := BilateralReceipt{
		CounterSigner:    r.CounterSigner,
		CounterSignature: slices.Clone(r.CounterSignature),
	}
	if len(r.Receipts) > 0 {
		out.Receipts = make([]chargeledger.SignedScopeReceipt, len(r.Receipts))
		for i, sr := range r.Receipts {
			sr.Signature = slices.Clone(sr.Signature)
			out.Receipts[i] = sr
		}
	}
	return out
}
