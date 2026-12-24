package exchange

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"math/bits"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nexum/v3/chargeledger"
)

const remoteSettlementDigestDomain = "nectere/compute/exchange-settlement/v1\x00"

func ensureRemoteSettlementSchema(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("ledger database unavailable for remote settlement tracking")
	}
	_, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS exchange_remote_settlements (
			peer_party TEXT NOT NULL,
			request_id TEXT NOT NULL,
			receipt_digest TEXT NOT NULL,
			amount INTEGER NOT NULL,
			PRIMARY KEY (peer_party, request_id)
		)
	`)
	return err
}

func settlementReceiptDigest(receipts []chargeledger.SignedScopeReceipt) string {
	h := sha256.New()
	h.Write([]byte(remoteSettlementDigestDomain))
	for _, sr := range receipts {
		rh := sr.Receipt.Hash()
		h.Write(rh[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func verifyProviderSignedReceipts(r compute.BilateralReceipt, peerPub ed25519.PublicKey) error {
	if len(r.Receipts) == 0 {
		return fmt.Errorf("%w: empty bilateral receipt", compute.ErrInvalidRequest)
	}
	if len(r.CounterSignature) != 0 || r.CounterSigner != "" {
		return fmt.Errorf("%w: unexpected countersignature on provider receipt", compute.ErrInvalidSignature)
	}
	if len(peerPub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: invalid provider signing key", compute.ErrInvalidSignature)
	}
	for _, sr := range r.Receipts {
		if err := chargeledger.VerifySignedScopeReceipt(sr, peerPub); err != nil {
			return fmt.Errorf("%w: %v", compute.ErrInvalidSignature, err)
		}
	}
	return nil
}

func validateBoundSettlementReceipt(r compute.BilateralReceipt, requestID, localParty, peerParty string, wantConsumed, maxCharge uint64, peerPub ed25519.PublicKey) (string, error) {
	if err := verifyProviderSignedReceipts(r, peerPub); err != nil {
		return "", err
	}
	wantEscrow := "escrow:" + requestID
	var (
		hasTransfer bool
		consumed    uint64
		hasReclaim  bool
		reclaimed   uint64
	)
	for _, sr := range r.Receipts {
		rec := sr.Receipt
		if rec.FromScope != wantEscrow {
			return "", fmt.Errorf("%w: receipt from_scope %q does not match %q", compute.ErrCreditConflict, rec.FromScope, wantEscrow)
		}
		switch rec.Action {
		case chargeledger.ScopeTransfer:
			if rec.ToScope != peerParty || hasTransfer || rec.Amount == 0 {
				return "", fmt.Errorf("%w: invalid settlement transfer receipt for %q", compute.ErrCreditConflict, requestID)
			}
			hasTransfer = true
			consumed = rec.Amount
		case chargeledger.ScopeReclaim:
			if rec.ToScope != localParty || hasReclaim || rec.Amount == 0 {
				return "", fmt.Errorf("%w: invalid settlement reclaim receipt for %q", compute.ErrCreditConflict, requestID)
			}
			hasReclaim = true
			reclaimed = rec.Amount
		default:
			return "", fmt.Errorf("%w: unsupported settlement receipt action %q", compute.ErrCreditConflict, rec.Action)
		}
	}
	if wantConsumed == 0 {
		if hasTransfer || reclaimed > maxCharge {
			return "", fmt.Errorf("%w: zero-cost settlement receipt mismatch for %q", compute.ErrCreditConflict, requestID)
		}
		return settlementReceiptDigest(r.Receipts), nil
	}
	if !hasTransfer || consumed != wantConsumed {
		return "", fmt.Errorf("%w: settlement receipt amount %d does not match expected %d for %q", compute.ErrCreditConflict, consumed, wantConsumed, requestID)
	}
	total, carry := bits.Add64(consumed, reclaimed, 0)
	if carry != 0 || total > maxCharge {
		return "", fmt.Errorf("%w: settlement receipt total %d exceeds max_charge %d for %q", compute.ErrCreditConflict, total, maxCharge, requestID)
	}
	return settlementReceiptDigest(r.Receipts), nil
}

func validateBoundReserveReceipt(r compute.BilateralReceipt, requestID, localParty string, maxCharge uint64, peerPub ed25519.PublicKey) error {
	if err := verifyProviderSignedReceipts(r, peerPub); err != nil {
		return err
	}
	wantEscrow := "escrow:" + requestID
	if len(r.Receipts) != 1 {
		return fmt.Errorf("%w: unexpected reserve receipt count %d", compute.ErrCreditConflict, len(r.Receipts))
	}
	rec := r.Receipts[0].Receipt
	if rec.Action != chargeledger.ScopeTransfer || rec.FromScope != localParty || rec.ToScope != wantEscrow || rec.Amount != maxCharge {
		return fmt.Errorf("%w: reserve receipt does not match request %q", compute.ErrCreditConflict, requestID)
	}
	return nil
}

func validateBoundReleaseReceipt(r compute.BilateralReceipt, requestID, localParty string, maxCharge uint64, peerPub ed25519.PublicKey) error {
	if err := verifyProviderSignedReceipts(r, peerPub); err != nil {
		return err
	}
	wantEscrow := "escrow:" + requestID
	if len(r.Receipts) != 1 {
		return fmt.Errorf("%w: unexpected release receipt count %d", compute.ErrCreditConflict, len(r.Receipts))
	}
	rec := r.Receipts[0].Receipt
	if rec.Action != chargeledger.ScopeReclaim || rec.FromScope != wantEscrow || rec.ToScope != localParty || rec.Amount == 0 || rec.Amount > maxCharge {
		return fmt.Errorf("%w: release receipt does not match request %q", compute.ErrCreditConflict, requestID)
	}
	return nil
}

func (e *endpoint) recordBoundRemoteSettlement(ctx context.Context, peerParty, requestID string, receipt compute.BilateralReceipt, receiptDigest string, wantConsumed uint64, peerPub ed25519.PublicKey) (compute.BilateralReceipt, error) {
	db := e.ledgerDB()
	if db == nil {
		return compute.BilateralReceipt{}, errors.New("ledger database unavailable for remote settlement tracking")
	}
	e.settleMu.Lock()
	defer e.settleMu.Unlock()

	if err := ensureRemoteSettlementSchema(ctx, db); err != nil {
		return compute.BilateralReceipt{}, err
	}

	var existingDigest string
	var existingAmount int64
	err := db.QueryRowContext(ctx,
		`SELECT receipt_digest, amount FROM exchange_remote_settlements WHERE peer_party = ? AND request_id = ?`,
		peerParty, requestID,
	).Scan(&existingDigest, &existingAmount)
	inserted := false
	switch {
	case err == nil:
		if existingDigest != receiptDigest || existingAmount < 0 || uint64(existingAmount) != wantConsumed {
			return compute.BilateralReceipt{}, fmt.Errorf("%w: conflicting settlement receipt for (%s, %s)", compute.ErrCreditConflict, peerParty, requestID)
		}
	case errors.Is(err, sql.ErrNoRows):
		if _, insErr := db.ExecContext(ctx,
			`INSERT INTO exchange_remote_settlements (peer_party, request_id, receipt_digest, amount) VALUES (?, ?, ?, ?)`,
			peerParty, requestID, receiptDigest, int64(wantConsumed),
		); insErr != nil {
			return compute.BilateralReceipt{}, fmt.Errorf("record remote settlement guard: %w", insErr)
		}
		inserted = true
	default:
		return compute.BilateralReceipt{}, fmt.Errorf("query remote settlement guard: %w", err)
	}

	cs, err := e.reciprocity.RecordRemoteSettlement(ctx, peerParty, receipt, peerPub, e.keys.Grant)
	if err != nil {
		if inserted {
			rbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = db.ExecContext(rbCtx,
				`DELETE FROM exchange_remote_settlements WHERE peer_party = ? AND request_id = ? AND receipt_digest = ?`,
				peerParty, requestID, receiptDigest,
			)
			cancel()
		}
		return compute.BilateralReceipt{}, err
	}
	return cs, nil
}

func (e *endpoint) settleReciprocity(ctx context.Context, d compute.Decision) (compute.BilateralReceipt, bool) {
	if e.reciprocity == nil || d.State != compute.Released {
		return compute.BilateralReceipt{}, false
	}
	j := d.Request.Job
	if j.MaxCharge <= 0 {
		return compute.BilateralReceipt{}, false
	}
	pc, ok := e.config.peerByParty(j.Request.Owner)
	if !ok || e.config.reciprocityFor(pc) == nil {
		return compute.BilateralReceipt{}, false
	}
	var (
		br  compute.BilateralReceipt
		err error
	)
	if d.Reason == "" {
		var consumed uint64
		if d.Cost > 0 {
			consumed = min(uint64(d.Cost), uint64(j.MaxCharge))
		}
		br, err = e.reciprocity.Commit(ctx, pc.Pins.Party.PartyID, j.Request.RequestID, consumed, e.keys.Grant)
	} else {
		br, err = e.reciprocity.Release(ctx, pc.Pins.Party.PartyID, j.Request.RequestID, e.keys.Grant)
	}
	if err != nil {
		if !errors.Is(err, compute.ErrNotFound) {
			log.Printf("compute reciprocity settle %s (reason=%q): %v", j.Request.RequestID, d.Reason, err)
		}
		return compute.BilateralReceipt{}, false
	}
	return br, true
}

func (e *endpoint) localBalances(ctx context.Context, target string, cmd Command) (Response, error) {
	if cmd.ID != "" || cmd.Fence != 0 || cmd.Job != nil || cmd.Profile != "" || cmd.SHA256 != "" || cmd.Offset != 0 || cmd.Length != 0 {
		return Response{}, errors.New("unexpected balances parameters")
	}
	if target != "" {
		pc, err := e.config.ResolvePeer(target)
		if err != nil {
			return Response{}, err
		}
		if e.reciprocity == nil {
			return Response{Balances: []compute.ReciprocityBalance{}}, nil
		}
		bal, err := e.reciprocity.Balance(ctx, pc.Pins.Party.PartyID)
		if err != nil {
			if errors.Is(err, compute.ErrNotFound) {
				return Response{Balances: []compute.ReciprocityBalance{}}, nil
			}
			return Response{}, err
		}
		return Response{Balances: []compute.ReciprocityBalance{bal}}, nil
	}
	if e.reciprocity == nil {
		return Response{Balances: []compute.ReciprocityBalance{}}, nil
	}
	bals, err := e.reciprocity.AllBalances(ctx)
	if err != nil {
		return Response{}, err
	}
	if bals == nil {
		bals = []compute.ReciprocityBalance{}
	}
	return Response{Balances: bals}, nil
}

func (e *endpoint) localProfiles(target, wantProfile string, cmd Command) (Response, error) {
	if cmd.ID != "" || cmd.Fence != 0 || cmd.Job != nil || cmd.SHA256 != "" || cmd.Offset != 0 || cmd.Length != 0 {
		return Response{}, errors.New("unexpected profiles parameters")
	}
	isLocalTarget := target == "" || target == "local" || target == e.config.Machine.ID
	var resolvedPeer PeerConfig
	havePeerTarget := false
	if target != "" && target != "local" && target != e.config.Machine.ID {
		pc, err := e.config.ResolvePeer(target)
		if err != nil {
			return Response{}, err
		}
		resolvedPeer = pc
		havePeerTarget = true
	}

	profiles := make(map[string][]compute.ProfileQuote)
	if isLocalTarget && e.config.Machine.ID != "" {
		localQuotes := filterProfileQuotes(profileQuotesFrom(e.config.AllProfiles()), wantProfile)
		if len(localQuotes) > 0 {
			profiles[e.config.Machine.ID] = localQuotes
		}
	}
	if target == "" || havePeerTarget {
		var peers []PeerConfig
		if havePeerTarget {
			peers = []PeerConfig{resolvedPeer}
		} else {
			peers = e.config.AllPeers()
		}
		for _, pc := range peers {
			_, call, err := e.circuitFor(pc)
			if err != nil || !e.readyFor(pc.Peer, call) {
				continue
			}
			q, ok := e.peerQuote(pc.Peer)
			if !ok || q.Provider != pc.Pins.Party.PartyID {
				continue
			}
			matched := filterProfileQuotes(q.Profiles, wantProfile)
			if len(matched) > 0 {
				profiles[pc.Pins.Party.PartyID] = matched
			}
		}
	}
	return Response{Available: len(profiles) > 0, Profiles: profiles}, nil
}

func filterProfileQuotes(in []compute.ProfileQuote, want string) []compute.ProfileQuote {
	if len(in) == 0 {
		return nil
	}
	var out []compute.ProfileQuote
	for _, pq := range in {
		if want != "" && pq.Name != want {
			continue
		}
		cp := pq
		cp.Outputs = slices.Clone(pq.Outputs)
		out = append(out, cp)
	}
	return out
}

func quoteHasProfile(q compute.Quote, name string) bool {
	for _, pq := range q.Profiles {
		if pq.Name == name {
			return true
		}
	}
	return false
}

func findProfileQuote(q compute.Quote, name string) (compute.ProfileQuote, bool) {
	for _, pq := range q.Profiles {
		if pq.Name == name {
			return pq, true
		}
	}
	return compute.ProfileQuote{}, false
}

type scoredPeer struct {
	pc        PeerConfig
	quote     compute.Quote
	freeSlots int
	freeCPU   int64
	freeMem   int64
	credit    uint64
}

func (e *endpoint) selectAutoPeer(ctx context.Context, wantProfile string, reqJob *compute.Job) (PeerConfig, compute.Quote, error) {
	if !e.config.Enabled {
		return PeerConfig{}, compute.Quote{}, errUnavailable
	}
	peers := e.config.AllPeers()
	if len(peers) == 0 {
		return PeerConfig{}, compute.Quote{}, errors.New("no compute peers configured")
	}
	if wantProfile == "" && reqJob != nil {
		wantProfile = strings.TrimSpace(reqJob.Profile)
	}
	var pinnedProvider string
	if reqJob != nil && reqJob.Provider != "" && reqJob.Provider != "auto" {
		pinnedProvider = reqJob.Provider
	}

	var (
		candidates      []scoredPeer
		offline         int
		noQuote         int
		missingProfile  int
		noCapacity      int
		creditExhausted int
	)

	for _, pc := range peers {
		partyID := pc.Pins.Party.PartyID
		if pinnedProvider != "" && partyID != pinnedProvider {
			continue
		}
		_, call, err := e.circuitFor(pc)
		if err != nil || !e.readyFor(pc.Peer, call) {
			offline++
			continue
		}
		q, ok := e.peerQuote(pc.Peer)
		if !ok || q.Provider != partyID {
			noQuote++
			continue
		}
		if q.TotalSlots > 0 && q.FreeSlots <= 0 {
			noCapacity++
			continue
		}

		var needCPU, needMem, needCharge int64
		if wantProfile != "" {
			pq, found := findProfileQuote(q, wantProfile)
			if !found {
				missingProfile++
				continue
			}
			needCPU = pq.CPUMilli
			needMem = pq.MemoryMiB
			needCharge = pq.MaxCharge
		}
		if reqJob != nil {
			needCPU = max(needCPU, reqJob.Request.CPUMilli)
			needMem = max(needMem, reqJob.Request.MemoryMiB)
			needCharge = max(needCharge, reqJob.MaxCharge)
		}
		if wantProfile == "" && reqJob == nil {
			if len(q.Profiles) > 0 {
				fitsAny := false
				for _, pq := range q.Profiles {
					if q.FreeCPU >= pq.CPUMilli && q.FreeMemory >= pq.MemoryMiB {
						fitsAny = true
						break
					}
				}
				if !fitsAny {
					noCapacity++
					continue
				}
			} else if q.FreeCPU <= 0 || q.FreeMemory <= 0 {
				noCapacity++
				continue
			}
		} else if q.FreeCPU < needCPU || q.FreeMemory < needMem {
			noCapacity++
			continue
		}

		var credit uint64
		if e.reciprocity != nil && e.config.reciprocityFor(pc) != nil {
			bal, berr := e.reciprocity.Balance(ctx, partyID)
			if berr != nil {
				if !errors.Is(berr, compute.ErrNotFound) {
					creditExhausted++
					continue
				}
			} else {
				if (needCharge > 0 && bal.LocalAvailable < uint64(needCharge)) || (needCharge == 0 && bal.LocalAvailable == 0) {
					creditExhausted++
					continue
				}
				credit = bal.LocalAvailable
			}
		}

		slots := q.FreeSlots
		if q.TotalSlots == 0 {
			slots = 1
		}
		candidates = append(candidates, scoredPeer{
			pc:        pc,
			quote:     q,
			freeSlots: slots,
			freeCPU:   q.FreeCPU,
			freeMem:   q.FreeMemory,
			credit:    credit,
		})
	}

	if len(candidates) == 0 {
		return PeerConfig{}, compute.Quote{}, fmt.Errorf(
			"no eligible compute peer matched (profile=%q, checked=%d, offline=%d, no_quote=%d, missing_profile=%d, insufficient_capacity=%d, credit_exhausted=%d)",
			wantProfile, len(peers), offline, noQuote, missingProfile, noCapacity, creditExhausted,
		)
	}

	slices.SortFunc(candidates, func(a, b scoredPeer) int {
		if c := cmp.Compare(b.freeSlots, a.freeSlots); c != 0 {
			return c
		}
		if c := cmp.Compare(b.freeCPU, a.freeCPU); c != 0 {
			return c
		}
		if c := cmp.Compare(b.freeMem, a.freeMem); c != 0 {
			return c
		}
		if c := cmp.Compare(b.credit, a.credit); c != 0 {
			return c
		}
		if c := cmp.Compare(a.pc.Pins.Party.PartyID, b.pc.Pins.Party.PartyID); c != 0 {
			return c
		}
		return cmp.Compare(a.pc.Peer, b.pc.Peer)
	})
	best := candidates[0]
	return best.pc, best.quote, nil
}
