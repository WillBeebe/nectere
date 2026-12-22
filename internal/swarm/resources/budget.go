package resources

import (
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/chargeledger"
	"slices"
)

const (
	chargeLedgerNetworkDomain  = "nectere/charge/network/v1"
	chargeLedgerResourceDomain = "nectere/charge/resource/v1"
)

// BudgetSigner is a scoped signing capability. Calls run under the resource leaf
// lock and must not acquire an aggregate/Manager lock or invoke notifications.
type BudgetSigner interface {
	Transfer(*chargeledger.ScopeLedger, string, string, uint64) (chargeledger.SignedScopeReceipt, error)
	Reclaim(*chargeledger.ScopeLedger, string, string, uint64) (chargeledger.SignedScopeReceipt, error)
	ReclaimAll(*chargeledger.ScopeLedger, string, string) (chargeledger.SignedScopeReceipt, error)
}

func newScopeLedgerForRoot(rootSwarmID string, maxTokens uint64) (*chargeledger.ScopeLedger, error) {
	if rootSwarmID == "" || maxTokens == 0 {
		return nil, nil
	}
	return chargeledger.NewScopeLedger(
		rootSwarmID, maxTokens,
		chargeledger.ChargeDigest(chargeLedgerNetworkDomain, []byte(rootSwarmID)),
		chargeledger.ChargeDigest(chargeLedgerResourceDomain, []byte("tokens")),
	)
}

func (t *RootResources) ensureScopeLedgerLocked() (*chargeledger.ScopeLedger, error) {
	if t == nil {
		return nil, errors.New("RootResources unavailable")
	}
	if t.scopeLedger != nil {
		return t.scopeLedger, nil
	}
	if t.budget.MaxTokens == 0 {
		return nil, fmt.Errorf("%w: root swarm %q has no max_tokens budget configured for chargeledger", chargeledger.ErrBudgetCapacity, t.rootSwarmID)
	}
	sl, err := newScopeLedgerForRoot(t.rootSwarmID, t.budget.MaxTokens)
	if err != nil {
		return nil, err
	}
	t.scopeLedger = sl
	return sl, nil
}

func (t *RootResources) syncBudgetLedgerFieldsLocked() {
	if t == nil || t.scopeLedger == nil {
		return
	}
	snap := t.scopeLedger.Snapshot()
	t.budget.LedgerSeq, t.budget.AllocatedTokens = snap.Seq, t.scopeLedger.ChildGrantsTotal()
	t.budget.LedgerReceiptHead = hex.EncodeToString(snap.ReceiptHead[:])
	t.budget.LedgerStateRoot = hex.EncodeToString(snap.StateRoot[:])
}

func (t *RootResources) adjustChildCapLocked(scopeID string, amt uint64, add bool) {
	if t == nil || scopeID == "" || scopeID == t.rootSwarmID {
		return
	}
	capRec := t.childCaps[scopeID]
	if add {
		if capRec == nil {
			capRec = &childBudgetCap{Convs: make(map[string]struct{})}
			t.childCaps[scopeID] = capRec
		}
		capRec.OptionalCapTokens += amt
		return
	}
	if capRec != nil {
		if capRec.OptionalCapTokens > amt {
			capRec.OptionalCapTokens -= amt
		} else {
			capRec.OptionalCapTokens = 0
		}
	}
}

func (t *RootResources) walkUpLocked(startID string, visit func(string) bool) {
	for cur, steps := startID, 0; steps <= model.HardMaxRecursionDepth+2 && cur != ""; cur, steps = t.parentID[cur], steps+1 {
		if !visit(cur) || cur == t.rootSwarmID {
			return
		}
	}
}

func (t *RootResources) scopeKnownLocked(id string) bool {
	if id == "" {
		return false
	}
	_, ok := t.parentID[id]
	return id == t.rootSwarmID || ok
}

func (t *RootResources) IsInSubtree(ancestorID, candidateID string) bool {
	if t == nil || ancestorID == "" || candidateID == "" {
		return false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if !t.scopeKnownLocked(ancestorID) || !t.scopeKnownLocked(candidateID) {
		return false
	}
	found := false
	t.walkUpLocked(candidateID, func(cur string) bool {
		if cur == ancestorID {
			found = true
			return false
		}
		return true
	})
	return found
}

func (t *RootResources) AncestorChain(swarmID string) []string {
	if t == nil || swarmID == "" {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if !t.scopeKnownLocked(swarmID) {
		return nil
	}
	var chain []string
	t.walkUpLocked(swarmID, func(cur string) bool { chain = append(chain, cur); return true })
	slices.Reverse(chain)
	return chain
}

func (t *RootResources) nearestFundedScopeLocked(startSwarmID string) string {
	found := t.rootSwarmID
	if t == nil || t.scopeLedger == nil {
		return found
	}
	t.walkUpLocked(startSwarmID, func(cur string) bool {
		if _, ok := t.scopeLedger.ScopeBalance(cur); ok {
			found = cur
			return false
		}
		return true
	})
	return found
}

func (t *RootResources) finishLedgerOpLocked(sl *chargeledger.ScopeLedger, action, fromScope, toScope string, sr chargeledger.SignedScopeReceipt, signerPub ed25519.PublicKey, adjustCaps bool) error {
	if signerPub != nil {
		if err := chargeledger.VerifySignedScopeReceipt(sr, signerPub); err != nil {
			return fmt.Errorf("chargeledger %s signature verification failed: %w", action, err)
		}
	}
	if adjustCaps {
		t.adjustChildCapLocked(fromScope, sr.Receipt.Amount, false)
		t.adjustChildCapLocked(toScope, sr.Receipt.Amount, true)
	}
	if err := sl.VerifyConservation(); err != nil {
		return fmt.Errorf("chargeledger conservation check failed: %w", err)
	}
	t.syncBudgetLedgerFieldsLocked()
	return nil
}

func (t *RootResources) AllocateChildBudget(parentSwarmID, childSwarmID string, amount uint64, signer BudgetSigner) (*chargeledger.SignedScopeReceipt, error) {
	if t == nil || childSwarmID == "" || amount == 0 {
		return nil, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.budget.MaxTokens == 0 {
		return nil, nil
	}
	sl, err := t.ensureScopeLedgerLocked()
	if err != nil {
		return nil, err
	}
	fromScope := t.nearestFundedScopeLocked(parentSwarmID)
	sr, err := signer.Transfer(sl, fromScope, childSwarmID, amount)
	if err != nil {
		if errors.Is(err, chargeledger.ErrBudgetCapacity) {
			return nil, fmt.Errorf("%w: child grant %d for %s exceeds remaining root/parent budget on %s (%v)",
				chargeledger.ErrConservation, amount, childSwarmID, fromScope, err)
		}
		return nil, err
	}
	if err := t.finishLedgerOpLocked(sl, "allocate", "", "", sr, nil, false); err != nil {
		return nil, err
	}
	return &sr, nil
}

func (t *RootResources) ReclaimChildBudget(childSwarmID, targetSwarmID string, signer BudgetSigner) (*chargeledger.SignedScopeReceipt, error) {
	if t == nil || childSwarmID == "" {
		return nil, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.scopeLedger == nil {
		return nil, nil
	}
	if targetSwarmID == "" || targetSwarmID == childSwarmID {
		targetSwarmID = t.rootSwarmID
	}
	if acct, ok := t.scopeLedger.ScopeBalance(childSwarmID); !ok || acct.Available == 0 {
		return nil, nil
	}
	if targetSwarmID = t.nearestFundedScopeLocked(targetSwarmID); targetSwarmID == childSwarmID {
		return nil, nil
	}
	sr, err := signer.ReclaimAll(t.scopeLedger, childSwarmID, targetSwarmID)
	if err != nil {
		return nil, err
	}
	if err := t.finishLedgerOpLocked(t.scopeLedger, "reclaim", childSwarmID, "", sr, nil, true); err != nil {
		return nil, err
	}
	return &sr, nil
}

func (t *RootResources) ExecuteBudgetTransfer(action, fromScope, toScope string, amount uint64, signer BudgetSigner, signerPub ed25519.PublicKey) (emitted *chargeledger.SignedScopeReceipt, snap chargeledger.ScopeSnapshot, childTotal uint64, allReceipts []chargeledger.SignedScopeReceipt, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	sl, err := t.ensureScopeLedgerLocked()
	if err != nil {
		return nil, snap, 0, nil, err
	}
	if action == "transfer" || action == "reclaim" {
		if action == "transfer" && amount == 0 {
			return nil, snap, 0, nil, fmt.Errorf("%w: transfer amount must be > 0", chargeledger.ErrChargeAmount)
		}
		var sr chargeledger.SignedScopeReceipt
		if action == "transfer" {
			if sr, err = signer.Transfer(sl, fromScope, toScope, amount); errors.Is(err, chargeledger.ErrBudgetCapacity) {
				return nil, snap, 0, nil, fmt.Errorf("%w: cannot transfer %d tokens from %s to %s (%v)", chargeledger.ErrConservation, amount, fromScope, toScope, err)
			}
		} else if amount > 0 {
			sr, err = signer.Reclaim(sl, fromScope, toScope, amount)
		} else {
			sr, err = signer.ReclaimAll(sl, fromScope, toScope)
		}
		if err != nil {
			return nil, snap, 0, nil, err
		}
		if err := t.finishLedgerOpLocked(sl, action, fromScope, toScope, sr, signerPub, true); err != nil {
			return nil, snap, 0, nil, err
		}
		emitted = &sr
	} else if err := sl.VerifyConservation(); err != nil {
		return nil, snap, 0, nil, fmt.Errorf("chargeledger conservation check failed: %w", err)
	}
	if err := sl.VerifyReceiptChain(nil); err != nil {
		return nil, snap, 0, nil, fmt.Errorf("chargeledger receipt chain check failed: %w", err)
	}
	return emitted, sl.Snapshot(), sl.ChildGrantsTotal(), sl.Receipts(), nil
}
