package swarm

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/chargeledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// subleaseDeciderVaultKey is the dedicated per-child-swarm Ed25519 key in KeyVault
	// granted PermitDecide on NX-5 SubLease child task protocols so the child swarm's
	// coordinator (who holds ParentWorkerID) never violates Nexum lineage SoD.
	subleaseDeciderVaultKey = "_sublease_decider"

	chargeLedgerNetworkDomain  = "nectere/charge/network/v1"
	chargeLedgerResourceDomain = "nectere/charge/resource/v1"
)

// --- NX-4: ChargeLedger Conservation + nex_budget_transfer ---

// BudgetTransferRequest drives Manager.BudgetTransfer (exposed via nex_budget_transfer).
type BudgetTransferRequest struct {
	SwarmID      string `json:"swarm_id,omitempty"`
	CallerConvID string `json:"caller_conv_id,omitempty"`
	Action       string `json:"action,omitempty"` // transfer | reclaim | status
	FromSwarmID  string `json:"from_swarm_id,omitempty"`
	ToSwarmID    string `json:"to_swarm_id,omitempty"`
	Amount       uint64 `json:"amount,omitempty"`
	Reason       string `json:"reason,omitempty"`
}

// BudgetTransferReceiptSummary is a JSON-friendly projection of chargeledger.SignedScopeReceipt.
type BudgetTransferReceiptSummary struct {
	Seq        uint64                   `json:"seq"`
	Action     chargeledger.ScopeAction `json:"action"`
	FromScope  string                   `json:"from_scope"`
	ToScope    string                   `json:"to_scope,omitempty"`
	RefID      string                   `json:"ref_id,omitempty"`
	Amount     uint64                   `json:"amount"`
	Consumed   uint64                   `json:"consumed,omitempty"`
	Released   uint64                   `json:"released,omitempty"`
	Hash       string                   `json:"hash"`
	PrevHash   string                   `json:"prev_hash"`
	StateRoot  string                   `json:"state_root"`
	Signer     string                   `json:"signer,omitempty"`
	Signed     bool                     `json:"signed"`
	RawReceipt chargeledger.SignedScopeReceipt `json:"raw_receipt"`
}

// BudgetTransferResult is returned by Manager.BudgetTransfer.
type BudgetTransferResult struct {
	Action           string                         `json:"action"`
	RootSwarmID      string                         `json:"root_swarm_id"`
	RootMaxTokens    uint64                         `json:"root_max_tokens"`
	ChildGrantsTotal uint64                         `json:"child_grants_total"`
	ConservationOK   bool                           `json:"conservation_ok"`
	ReceiptChainOK   bool                           `json:"receipt_chain_ok"`
	Seq              uint64                         `json:"seq"`
	ReceiptHead      string                         `json:"receipt_head"`
	StateRoot        string                         `json:"state_root"`
	Receipt          *BudgetTransferReceiptSummary  `json:"receipt,omitempty"`
	Scopes           map[string]chargeledger.ScopeAccount `json:"scopes,omitempty"`
	Receipts         []BudgetTransferReceiptSummary `json:"receipts,omitempty"`
}

func summarizeScopeReceipt(sr chargeledger.SignedScopeReceipt) BudgetTransferReceiptSummary {
	h := sr.Receipt.Hash()
	return BudgetTransferReceiptSummary{
		Seq:        sr.Receipt.Seq,
		Action:     sr.Receipt.Action,
		FromScope:  sr.Receipt.FromScope,
		ToScope:    sr.Receipt.ToScope,
		RefID:      sr.Receipt.RefID,
		Amount:     sr.Receipt.Amount,
		Consumed:   sr.Receipt.Consumed,
		Released:   sr.Receipt.Released,
		Hash:       hex.EncodeToString(h[:]),
		PrevHash:   hex.EncodeToString(sr.Receipt.PrevHash[:]),
		StateRoot:  hex.EncodeToString(sr.Receipt.StateRoot[:]),
		Signer:     string(sr.Signer),
		Signed:     len(sr.Signature) == ed25519.SignatureSize,
		RawReceipt: sr,
	}
}

func newScopeLedgerForRoot(rootSwarmID string, maxTokens uint64) (*chargeledger.ScopeLedger, error) {
	if rootSwarmID == "" || maxTokens == 0 {
		return nil, nil
	}
	netID := chargeledger.ChargeDigest(chargeLedgerNetworkDomain, []byte(rootSwarmID))
	resID := chargeledger.ChargeDigest(chargeLedgerResourceDomain, []byte("tokens"))
	return chargeledger.NewScopeLedger(rootSwarmID, maxTokens, netID, resID)
}

func (t *rootTreeTracker) ensureScopeLedgerLocked() (*chargeledger.ScopeLedger, error) {
	if t == nil {
		return nil, errors.New("rootTreeTracker unavailable")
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

func (t *rootTreeTracker) syncBudgetLedgerFieldsLocked() {
	if t == nil || t.scopeLedger == nil {
		return
	}
	snap := t.scopeLedger.Snapshot()
	t.budget.LedgerSeq = snap.Seq
	t.budget.LedgerReceiptHead = hex.EncodeToString(snap.ReceiptHead[:])
	t.budget.LedgerStateRoot = hex.EncodeToString(snap.StateRoot[:])
	t.budget.AllocatedTokens = t.scopeLedger.ChildGrantsTotal()
}

func (t *rootTreeTracker) isKnownSwarmLocked(swarmID string) bool {
	if t == nil || swarmID == "" {
		return false
	}
	if swarmID == t.rootSwarmID {
		return true
	}
	_, ok := t.parentID[swarmID]
	return ok
}

// isInSubtreeLocked reports whether both ancestorID and candidateID are registered swarms
// in this tree and candidateID is equal to or a strict descendant of ancestorID.
func (t *rootTreeTracker) isInSubtreeLocked(ancestorID, candidateID string) bool {
	if !t.isKnownSwarmLocked(ancestorID) || !t.isKnownSwarmLocked(candidateID) {
		return false
	}
	if candidateID == ancestorID {
		return true
	}
	cur := candidateID
	for steps := 0; steps <= HardMaxRecursionDepth+2; steps++ {
		parent, ok := t.parentID[cur]
		if !ok || parent == "" {
			return false
		}
		if parent == ancestorID {
			return true
		}
		cur = parent
	}
	return false
}

// IsInSubtree reports whether candidateID is a registered swarm equal to or descended from ancestorID.
func (t *rootTreeTracker) IsInSubtree(ancestorID, candidateID string) bool {
	if t == nil || ancestorID == "" || candidateID == "" {
		return false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.isInSubtreeLocked(ancestorID, candidateID)
}

// AncestorChain returns the registered swarm lineage from root down to swarmID (shallowest first).
func (t *rootTreeTracker) AncestorChain(swarmID string) []string {
	if t == nil || swarmID == "" {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if !t.isKnownSwarmLocked(swarmID) {
		return nil
	}
	var rev []string
	cur := swarmID
	for steps := 0; steps <= HardMaxRecursionDepth+2 && cur != ""; steps++ {
		rev = append(rev, cur)
		if cur == t.rootSwarmID {
			break
		}
		parent, ok := t.parentID[cur]
		if !ok || parent == "" {
			break
		}
		cur = parent
	}
	slices.Reverse(rev)
	return rev
}

// nearestFundedScopeLocked walks from startSwarmID upward to rootSwarmID and returns
// the nearest ancestor-or-self that holds a dedicated ScopeLedger account (never skipping
// a funded parent back to root when the parent's balance is insufficient).
func (t *rootTreeTracker) nearestFundedScopeLocked(startSwarmID string) string {
	if t == nil || t.scopeLedger == nil {
		return t.rootSwarmID
	}
	cur := startSwarmID
	for steps := 0; steps <= HardMaxRecursionDepth+2 && cur != ""; steps++ {
		if _, ok := t.scopeLedger.ScopeBalance(cur); ok {
			return cur
		}
		if cur == t.rootSwarmID {
			break
		}
		cur = t.parentID[cur]
	}
	return t.rootSwarmID
}

// AllocateChildBudget enforces deterministic budget conservation via chargeledger.ScopeLedger
// when sprouting a child swarm with an explicit OptionalCapTokens grant:
// sum(child_grants) <= parent/root available budget, emitting a signed ScopeReceipt.
// When parentSwarmID (or an ancestor) holds a dedicated funded scope, the grant is debited
// strictly from that nearest funded ancestor and NEVER falls back to root on insufficiency.
func (t *rootTreeTracker) AllocateChildBudget(parentSwarmID, childSwarmID string, amount uint64, signer ed25519.PrivateKey) (*chargeledger.SignedScopeReceipt, error) {
	if t == nil || childSwarmID == "" || amount == 0 {
		return nil, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.budget.MaxTokens == 0 {
		// Unbounded root tree: no finite conservation ceiling configured.
		return nil, nil
	}
	sl, err := t.ensureScopeLedgerLocked()
	if err != nil {
		return nil, err
	}
	fromScope := t.nearestFundedScopeLocked(parentSwarmID)
	sr, err := sl.Transfer(fromScope, childSwarmID, amount, signer)
	if err != nil {
		if errors.Is(err, chargeledger.ErrBudgetCapacity) {
			return nil, fmt.Errorf("%w: child grant %d for %s exceeds remaining root/parent budget on %s (%v)",
				chargeledger.ErrConservation, amount, childSwarmID, fromScope, err)
		}
		return nil, err
	}
	if err := sl.VerifyConservation(); err != nil {
		return nil, err
	}
	t.syncBudgetLedgerFieldsLocked()
	return &sr, nil
}

// ReclaimChildBudget returns any unused Available balance from childSwarmID back to
// parentSwarmID (or rootSwarmID) when a child swarm completes or is pruned.
func (t *rootTreeTracker) ReclaimChildBudget(childSwarmID, targetSwarmID string, signer ed25519.PrivateKey) (*chargeledger.SignedScopeReceipt, error) {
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
	acct, ok := t.scopeLedger.ScopeBalance(childSwarmID)
	if !ok || acct.Available == 0 {
		return nil, nil
	}
	targetSwarmID = t.nearestFundedScopeLocked(targetSwarmID)
	if targetSwarmID == childSwarmID {
		return nil, nil
	}
	sr, err := t.scopeLedger.ReclaimAll(childSwarmID, targetSwarmID, signer)
	if err != nil {
		return nil, err
	}
	if capRec := t.childCaps[childSwarmID]; capRec != nil {
		if capRec.OptionalCapTokens > sr.Receipt.Amount {
			capRec.OptionalCapTokens -= sr.Receipt.Amount
		} else {
			capRec.OptionalCapTokens = 0
		}
	}
	t.syncBudgetLedgerFieldsLocked()
	return &sr, nil
}

// ScopeLedger returns the rootTreeTracker's underlying chargeledger.ScopeLedger (may be nil if MaxTokens==0).
func (t *rootTreeTracker) ScopeLedger() *chargeledger.ScopeLedger {
	if t == nil {
		return nil
	}
	t.mu.RLock()
	sl := t.scopeLedger
	t.mu.RUnlock()
	return sl
}

func canOperateBudgetTransfer(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleCoordinator, RoleBroker, RoleOperator:
		return true
	default:
		return false
	}
}

// BudgetTransfer executes a conservation-checked, subtree-scoped chargeledger budget operation
// ("transfer", "reclaim", or "status") gated to RoleCoordinator / RoleBroker / RoleOperator.
//
// Strict subtree authority invariants (fail-closed):
//   - Caller's authority anchor (authSwarmID) is the shallowest ancestor-or-self of the target
//     swarm where callerConvID holds an active coordinator, broker, or operator role.
//   - Defaults are strictly scoped to authSwarmID (never silently widening to root):
//     transfer defaults from_swarm_id=authSwarmID; reclaim defaults to_swarm_id=authSwarmID.
//   - For transfer: BOTH from_swarm_id and to_swarm_id MUST be registered swarms inside
//     authSwarmID's subtree (IsInSubtree(authSwarmID, scope)). A child swarm can NEVER debit
//     its parent/root or any sibling subtree, nor raise its own budget above its parent grant.
//   - For reclaim: from_swarm_id MUST be a registered swarm inside authSwarmID's subtree, and
//     to_swarm_id MUST be inside authSwarmID's subtree (or a strict ancestor when from_swarm_id
//     == authSwarmID for voluntary upward return of the caller's own unused budget).
func (m *Manager) BudgetTransfer(req BudgetTransferRequest) (*BudgetTransferResult, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	if action == "" {
		if req.Amount > 0 && strings.TrimSpace(req.ToSwarmID) != "" {
			action = "transfer"
		} else {
			action = "status"
		}
	}
	switch action {
	case "transfer", "reclaim", "status":
	default:
		return nil, fmt.Errorf("unsupported budget_transfer action %q (want transfer, reclaim, or status)", req.Action)
	}

	swarmID := strings.TrimSpace(req.SwarmID)
	if swarmID == "" {
		swarmID = nonEmpty(strings.TrimSpace(req.FromSwarmID), strings.TrimSpace(req.ToSwarmID))
	}
	ls, callerName, callerRole, err := m.resolveBudgetCaller(swarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}

	ls.mu.RLock()
	rootID := ls.swarmID
	if ls.state != nil && ls.state.Lineage != nil && ls.state.Lineage.RootSwarmID != "" {
		rootID = ls.state.Lineage.RootSwarmID
	}
	tracker := ls.treeTracker
	ls.mu.RUnlock()

	rootLS, rErr := m.getLiveShallow(rootID)
	if rErr == nil && rootLS != nil {
		if tracker == nil {
			rootLS.mu.RLock()
			tracker = rootLS.treeTracker
			rootLS.mu.RUnlock()
		}
	}
	if tracker == nil {
		return nil, fmt.Errorf("swarm %q missing rootTreeTracker", ls.swarmID)
	}

	// Resolve caller's shallowest authorized ancestor-or-self swarm in this tree.
	authLS, authSwarmID, authName, authRole, authErr := m.resolveAuthorizedBudgetAnchor(ls, tracker, req.CallerConvID)
	if authErr != nil {
		return nil, fmt.Errorf("unauthorized: nex_budget_transfer requires coordinator, broker, or operator role in %s or an ancestor swarm (caller @%s has role=%s): %w",
			ls.swarmID, callerName, callerRole, authErr)
	}
	callerName = authName
	callerRole = authRole

	// Obtain caller's Ed25519 signing key strictly from authLS's vault (the swarm granting authority).
	var signerKey ed25519.PrivateKey
	var signerPub ed25519.PublicKey
	if id, pub, ok, idErr := m.resolveSigningIdentity(authLS, nil, callerName); idErr == nil && ok {
		signerKey = ed25519.PrivateKey(id.Signing)
		signerPub = ed25519.PublicKey(pub.Signing)
	}

	// Scope defaults strictly to authSwarmID (NEVER silently escalating to rootID!).
	fromScope := strings.TrimSpace(req.FromSwarmID)
	toScope := strings.TrimSpace(req.ToSwarmID)
	if action == "transfer" && fromScope == "" {
		fromScope = authSwarmID
	}
	if action == "reclaim" && toScope == "" {
		toScope = authSwarmID
	}

	// Enforce fail-closed subtree authority boundaries BEFORE mutating chargeledger.
	switch action {
	case "transfer":
		if fromScope == "" || toScope == "" {
			return nil, fmt.Errorf("%w: transfer requires from_swarm_id and to_swarm_id", chargeledger.ErrScopeInvalid)
		}
		if !tracker.IsInSubtree(authSwarmID, fromScope) {
			return nil, fmt.Errorf("unauthorized: source swarm %q is outside caller @%s's authorized subtree %q",
				fromScope, callerName, authSwarmID)
		}
		if !tracker.IsInSubtree(authSwarmID, toScope) {
			return nil, fmt.Errorf("unauthorized: destination swarm %q is outside caller @%s's authorized subtree %q",
				toScope, callerName, authSwarmID)
		}
	case "reclaim":
		if fromScope == "" || toScope == "" {
			return nil, fmt.Errorf("%w: reclaim requires from_swarm_id and to_swarm_id", chargeledger.ErrScopeInvalid)
		}
		if !tracker.IsInSubtree(authSwarmID, fromScope) {
			return nil, fmt.Errorf("unauthorized: reclaim source swarm %q is outside caller @%s's authorized subtree %q",
				fromScope, callerName, authSwarmID)
		}
		inSubtree := tracker.IsInSubtree(authSwarmID, toScope)
		voluntaryUpwardReturn := fromScope == authSwarmID && tracker.IsInSubtree(toScope, authSwarmID)
		if !inSubtree && !voluntaryUpwardReturn {
			return nil, fmt.Errorf("unauthorized: reclaim target swarm %q is outside caller @%s's authorized subtree %q",
				toScope, callerName, authSwarmID)
		}
	}

	var emitted *chargeledger.SignedScopeReceipt
	var snap chargeledger.ScopeSnapshot
	var childTotal uint64
	var consOK, chainOK bool
	var allReceipts []chargeledger.SignedScopeReceipt

	tracker.mu.Lock()
	sl, slErr := tracker.ensureScopeLedgerLocked()
	if slErr != nil {
		tracker.mu.Unlock()
		return nil, slErr
	}
	switch action {
	case "transfer":
		if req.Amount == 0 {
			tracker.mu.Unlock()
			return nil, fmt.Errorf("%w: transfer amount must be > 0", chargeledger.ErrChargeAmount)
		}
		sr, tErr := sl.Transfer(fromScope, toScope, req.Amount, signerKey)
		if tErr != nil {
			tracker.mu.Unlock()
			if errors.Is(tErr, chargeledger.ErrBudgetCapacity) {
				return nil, fmt.Errorf("%w: cannot transfer %d tokens from %s to %s (%v)",
					chargeledger.ErrConservation, req.Amount, fromScope, toScope, tErr)
			}
			return nil, tErr
		}
		if signerPub != nil {
			if vErr := chargeledger.VerifySignedScopeReceipt(sr, signerPub); vErr != nil {
				tracker.mu.Unlock()
				return nil, fmt.Errorf("chargeledger receipt signature verification failed: %w", vErr)
			}
		}
		emitted = &sr
		// Update childCaps so TreeBudget enforcement mirrors the ledger allocation.
		if toScope != rootID {
			capRec := tracker.childCaps[toScope]
			if capRec == nil {
				capRec = &childBudgetCap{Convs: make(map[string]struct{})}
				tracker.childCaps[toScope] = capRec
			}
			capRec.OptionalCapTokens += req.Amount
		}
		if fromScope != rootID {
			if capRec := tracker.childCaps[fromScope]; capRec != nil {
				if capRec.OptionalCapTokens > req.Amount {
					capRec.OptionalCapTokens -= req.Amount
				} else {
					capRec.OptionalCapTokens = 0
				}
			}
		}
		tracker.syncBudgetLedgerFieldsLocked()

	case "reclaim":
		var sr chargeledger.SignedScopeReceipt
		var rErr error
		if req.Amount > 0 {
			sr, rErr = sl.Reclaim(fromScope, toScope, req.Amount, signerKey)
		} else {
			sr, rErr = sl.ReclaimAll(fromScope, toScope, signerKey)
		}
		if rErr != nil {
			tracker.mu.Unlock()
			return nil, rErr
		}
		if signerPub != nil {
			if vErr := chargeledger.VerifySignedScopeReceipt(sr, signerPub); vErr != nil {
				tracker.mu.Unlock()
				return nil, fmt.Errorf("chargeledger reclaim signature verification failed: %w", vErr)
			}
		}
		emitted = &sr
		reclaimedAmt := sr.Receipt.Amount
		if fromScope != rootID {
			if capRec := tracker.childCaps[fromScope]; capRec != nil {
				if capRec.OptionalCapTokens > reclaimedAmt {
					capRec.OptionalCapTokens -= reclaimedAmt
				} else {
					capRec.OptionalCapTokens = 0
				}
			}
		}
		if toScope != rootID {
			capRec := tracker.childCaps[toScope]
			if capRec == nil {
				capRec = &childBudgetCap{Convs: make(map[string]struct{})}
				tracker.childCaps[toScope] = capRec
			}
			capRec.OptionalCapTokens += reclaimedAmt
		}
		tracker.syncBudgetLedgerFieldsLocked()

	case "status":
		// Read-only status & conservation/chain proof.
	}

	consErr := sl.VerifyConservation()
	consOK = consErr == nil
	chainErr := sl.VerifyReceiptChain(nil)
	chainOK = chainErr == nil
	snap = sl.Snapshot()
	childTotal = sl.ChildGrantsTotal()
	allReceipts = sl.Receipts()
	tracker.mu.Unlock()

	if !consOK {
		return nil, fmt.Errorf("chargeledger conservation check failed: %w", consErr)
	}
	if !chainOK {
		return nil, fmt.Errorf("chargeledger receipt chain check failed: %w", chainErr)
	}

	// Sync TreeBudget metadata onto affected liveSwarms and append a board commitment entry.
	now := m.nowForLineage().UTC()
	receiptHeadHex := hex.EncodeToString(snap.ReceiptHead[:])
	stateRootHex := hex.EncodeToString(snap.StateRoot[:])
	if emitted != nil {
		updateSwarmBudget := func(targetID string) {
			if targetID == "" {
				return
			}
			tls, err := m.getLiveShallow(targetID)
			if err != nil || tls == nil {
				return
			}
			tls.mu.Lock()
			if tls.state != nil {
				if tls.state.Budget == nil {
					tls.state.Budget = &TreeBudget{}
				}
				tls.state.Budget.LedgerSeq = snap.Seq
				tls.state.Budget.LedgerReceiptHead = receiptHeadHex
				tls.state.Budget.LedgerStateRoot = stateRootHex
				if targetID == rootID {
					tls.state.Budget.AllocatedTokens = childTotal
				} else if acct, ok := snap.Scopes[targetID]; ok {
					tls.state.Budget.OptionalCapTokens = acct.Available + acct.Reserved + acct.Spent
					tls.state.Budget.AllocatedTokens = acct.Available
				}
				tls.state.UpdatedAt = now
				tls.dirtySet.MarkMeta()
				_ = tls.flushDirtyLocked()
			}
			tls.mu.Unlock()
		}
		updateSwarmBudget(rootID)
		if fromScope != rootID {
			updateSwarmBudget(fromScope)
		}
		if toScope != rootID && toScope != fromScope {
			updateSwarmBudget(toScope)
		}

		rs := summarizeScopeReceipt(*emitted)
		authLS.mu.Lock()
		_, _ = authLS.appendBoardLocked(BoardEntry{
			Kind:        BoardKindCommitment,
			Action:      "budget_" + action,
			Author:      callerName,
			ReceiptHash: rs.Hash,
			Head:        rs.StateRoot,
			Text: fmt.Sprintf("ChargeLedger %s %d tokens: %s -> %s (seq=%d, child_grants=%d/%d, conservation=ok)%s",
				action, rs.Amount, rs.FromScope, rs.ToScope, rs.Seq, childTotal, snap.RootMax,
				formatOptionalReason(req.Reason)),
			Meta: map[string]string{
				"from_swarm_id": rs.FromScope,
				"to_swarm_id":   rs.ToScope,
				"amount":        fmt.Sprintf("%d", rs.Amount),
				"state_root":    rs.StateRoot,
				"auth_swarm_id": authSwarmID,
			},
		})
		authLS.dirtySet.MarkMeta()
		_ = authLS.flushDirtyLocked()
		authLS.mu.Unlock()
	}

	// Restrict returned scopes/receipts to authSwarmID's subtree for non-root callers.
	visibleScopes := snap.Scopes
	if authSwarmID != rootID {
		filtered := make(map[string]chargeledger.ScopeAccount, len(snap.Scopes))
		for scID, acct := range snap.Scopes {
			if tracker.IsInSubtree(authSwarmID, scID) {
				filtered[scID] = acct
			}
		}
		visibleScopes = filtered
	}

	res := &BudgetTransferResult{
		Action:           action,
		RootSwarmID:      snap.RootScope,
		RootMaxTokens:    snap.RootMax,
		ChildGrantsTotal: childTotal,
		ConservationOK:   consOK,
		ReceiptChainOK:   chainOK,
		Seq:              snap.Seq,
		ReceiptHead:      receiptHeadHex,
		StateRoot:        stateRootHex,
		Scopes:           visibleScopes,
	}
	if emitted != nil {
		rs := summarizeScopeReceipt(*emitted)
		res.Receipt = &rs
	}
	if action == "status" && len(allReceipts) > 0 {
		res.Receipts = make([]BudgetTransferReceiptSummary, 0, len(allReceipts))
		for _, r := range allReceipts {
			if authSwarmID != rootID &&
				!tracker.IsInSubtree(authSwarmID, r.Receipt.FromScope) &&
				!tracker.IsInSubtree(authSwarmID, r.Receipt.ToScope) {
				continue
			}
			res.Receipts = append(res.Receipts, summarizeScopeReceipt(r))
		}
	}
	return res, nil
}

// resolveAuthorizedBudgetAnchor finds the shallowest ancestor-or-self swarm along ls's
// lineage chain in which callerConvID is an active coordinator, broker, or operator.
func (m *Manager) resolveAuthorizedBudgetAnchor(ls *liveSwarm, tracker *rootTreeTracker, callerConvID string) (*liveSwarm, string, string, string, error) {
	convID := strings.TrimSpace(callerConvID)
	if ls == nil || tracker == nil || convID == "" {
		return nil, "", "", "", errors.New("missing swarm or caller conversation")
	}
	chain := tracker.AncestorChain(ls.swarmID)
	if len(chain) == 0 {
		chain = []string{ls.swarmID}
	}
	for _, ancID := range chain {
		ancLS, err := m.getLiveShallow(ancID)
		if err != nil || ancLS == nil {
			continue
		}
		ancLS.mu.RLock()
		var matchedName, matchedRole string
		if ancLS.state != nil {
			for _, mem := range ancLS.state.Members {
				if mem != nil && mem.State != MemberStateKilled && mem.ConversationID == convID && canOperateBudgetTransfer(mem.Role) {
					matchedName = mem.Name
					matchedRole = mem.Role
					break
				}
			}
		}
		ancLS.mu.RUnlock()
		if matchedName != "" {
			return ancLS, ancID, matchedName, matchedRole, nil
		}
	}
	return nil, "", "", "", errors.New("caller lacks budget authority in target swarm lineage")
}

func formatOptionalReason(reason string) string {
	r := strings.TrimSpace(reason)
	if r == "" {
		return ""
	}
	return " — " + r
}

func (m *Manager) resolveBudgetCaller(swarmID, callerConvID string) (*liveSwarm, string, string, error) {
	ls, member, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err == nil {
		ls.mu.RLock()
		role := ""
		if mem := ls.state.Members[member]; mem != nil {
			role = mem.Role
		}
		ls.mu.RUnlock()
		return ls, member, role, nil
	}
	// Allow ancestor coordinator operating on a child swarm in the same tree.
	if strings.TrimSpace(swarmID) != "" && strings.TrimSpace(callerConvID) != "" {
		if targetLS, gErr := m.getLiveShallow(swarmID); gErr == nil && targetLS != nil {
			if m.isCoordinatorOrAncestor(targetLS, callerConvID) {
				return targetLS, RoleCoordinator, RoleCoordinator, nil
			}
		}
	}
	return nil, "", "", err
}

func (m *Manager) resolveSigningIdentity(ls, rootLS *liveSwarm, memberName string) (nex.Identity, nex.Public, bool, error) {
	if ls != nil && ls.vault != nil {
		if id, pub, ok, err := ls.vault.Identity(memberName); err == nil && ok {
			return id, pub, true, nil
		}
	}
	if rootLS != nil && rootLS != ls && rootLS.vault != nil {
		if id, pub, ok, err := rootLS.vault.Identity(memberName); err == nil && ok {
			return id, pub, true, nil
		}
		if id, pub, ok, err := rootLS.vault.Identity(RoleCoordinator); err == nil && ok {
			return id, pub, true, nil
		}
	}
	return nex.Identity{}, nex.Public{}, false, nil
}

// --- NX-4: Signed Steering L0-L5 + ErrConstitutionalLock + nex_steer ---

// PersistedSteerDirective stores one cryptographically signed L1-L5 SteerDirective
// alongside its SHA-256-verified UTF-8 content payload on SwarmSnapshot.
type PersistedSteerDirective struct {
	Signed    nex.SignedSteerDirective `json:"signed"`
	Content   string                   `json:"content,omitempty"`
	Author    string                   `json:"author,omitempty"`
	CreatedAt time.Time                `json:"created_at"`
}

// SteerSelectorInput is a snake_case JSON input adapter for nex.SteerSelector.
type SteerSelectorInput struct {
	Roles         []string `json:"roles,omitempty"`
	MicroRoles    []string `json:"micro_roles,omitempty"`
	Subsystems    []string `json:"subsystems,omitempty"`
	ModelFamilies []string `json:"model_families,omitempty"`
	Tags          []string `json:"tags,omitempty"`
	AgentIDs      []string `json:"agent_ids,omitempty"`
	Shards        []int    `json:"shards,omitempty"`
	MinFailStreak int      `json:"min_fail_streak,omitempty"`
}

// ToNex converts SteerSelectorInput into a canonical nex.SteerSelector.
func (s SteerSelectorInput) ToNex() nex.SteerSelector {
	return nex.SteerSelector{
		Roles:         slices.Clone(s.Roles),
		MicroRoles:    slices.Clone(s.MicroRoles),
		Subsystems:    slices.Clone(s.Subsystems),
		ModelFamilies: slices.Clone(s.ModelFamilies),
		Tags:          slices.Clone(s.Tags),
		AgentIDs:      slices.Clone(s.AgentIDs),
		Shards:        slices.Clone(s.Shards),
		MinFailStreak: s.MinFailStreak,
	}
}

// AgentProfileInput is a snake_case JSON input adapter for nex.AgentProfile.
type AgentProfileInput struct {
	AgentID     string   `json:"agent_id,omitempty"`
	Role        string   `json:"role,omitempty"`
	MicroRole   string   `json:"micro_role,omitempty"`
	Subsystem   string   `json:"subsystem,omitempty"`
	ModelFamily string   `json:"model_family,omitempty"`
	Shard       int      `json:"shard,omitempty"`
	Tags        []string `json:"tags,omitempty"`
	FailStreak  int      `json:"fail_streak,omitempty"`
}

// ToNex converts AgentProfileInput into nex.AgentProfile.
func (p AgentProfileInput) ToNex() nex.AgentProfile {
	return nex.AgentProfile{
		AgentID:     strings.TrimSpace(p.AgentID),
		Role:        strings.TrimSpace(p.Role),
		MicroRole:   strings.TrimSpace(p.MicroRole),
		Subsystem:   strings.TrimSpace(p.Subsystem),
		ModelFamily: strings.TrimSpace(p.ModelFamily),
		Shard:       p.Shard,
		Tags:        slices.Clone(p.Tags),
		FailStreak:  p.FailStreak,
	}
}

// SteerRequest drives Manager.Steer (exposed via nex_steer).
type SteerRequest struct {
	SwarmID                string              `json:"swarm_id,omitempty"`
	CallerConvID           string              `json:"caller_conv_id,omitempty"`
	Action                 string              `json:"action,omitempty"` // set | revoke | compose | list
	DirectiveID            string              `json:"directive_id,omitempty"`
	Layer                  *int                `json:"layer,omitempty"`
	Op                     string              `json:"op,omitempty"` // append | replace | revoke
	Selector               *SteerSelectorInput `json:"selector,omitempty"`
	Content                string              `json:"content,omitempty"`
	Priority               int                 `json:"priority,omitempty"`
	TTLTurns               int                 `json:"ttl_turns,omitempty"`
	ExpiresHeight          uint64              `json:"expires_height,omitempty"`
	Reason                 string              `json:"reason,omitempty"`
	RatificationProtocolID string              `json:"ratification_protocol_id,omitempty"`
	Member                 string              `json:"member,omitempty"`
	Profile                *AgentProfileInput  `json:"profile,omitempty"`
}

// ComposedSteerLayer pairs a verified nex.ContextLayer with its verified UTF-8 content.
type ComposedSteerLayer struct {
	Layer         int    `json:"layer"`
	DirectiveID   string `json:"directive_id"`
	PayloadSHA256 string `json:"payload_sha256"`
	Priority      int    `json:"priority"`
	Content       string `json:"content"`
}

// SteerDirectiveStatusEntry summarizes one persisted directive during action="list".
type SteerDirectiveStatusEntry struct {
	DirectiveID   string `json:"directive_id"`
	Epoch         uint64 `json:"epoch"`
	Layer         int    `json:"layer"`
	Op            string `json:"op"`
	Priority      int    `json:"priority"`
	PayloadSHA256 string `json:"payload_sha256,omitempty"`
	Issuer        string `json:"issuer"`
	Author        string `json:"author,omitempty"`
	Reason        string `json:"reason,omitempty"`
	ExpiresHeight uint64 `json:"expires_height,omitempty"`
	Verified      bool   `json:"verified"`
	VerifyError   string `json:"verify_error,omitempty"`
	Content       string `json:"content,omitempty"`
}

// SteerResult is returned by Manager.Steer.
type SteerResult struct {
	Action               string                      `json:"action"`
	SwarmID              string                      `json:"swarm_id"`
	ConstitutionalL0Hash string                      `json:"constitutional_l0_hash"`
	ConstitutionalL0     string                      `json:"constitutional_l0,omitempty"`
	SteeringEpoch        uint64                      `json:"steering_epoch"`
	Directive            *PersistedSteerDirective    `json:"directive,omitempty"`
	Directives           []SteerDirectiveStatusEntry `json:"directives,omitempty"`
	Profile              *nex.AgentProfile           `json:"profile,omitempty"`
	Layers               []ComposedSteerLayer        `json:"layers,omitempty"`
	EffectiveContextHash string                      `json:"effective_context_hash,omitempty"`
	RenderedContext      string                      `json:"rendered_context,omitempty"`
}

func sha256HexString(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func buildConstitutionalL0(swarmID, goalPurpose, constraints, explicitL0 string) (string, string) {
	if trimmed := strings.TrimSpace(explicitL0); trimmed != "" {
		return trimmed, sha256HexString(trimmed)
	}
	text := fmt.Sprintf("L0 CONSTITUTIONAL LOCK [swarm=%s]\nGoal: %s\nConstraints: %s\nInvariants: Cryptographic Separation of Duties, immutable L0 rules, verifiable SHA-256 artifacts.",
		strings.TrimSpace(swarmID), strings.TrimSpace(goalPurpose), strings.TrimSpace(constraints))
	return text, sha256HexString(text)
}

func ensureConstitutionalL0Locked(st *SwarmSnapshot) (string, string) {
	if st == nil {
		return "", ""
	}
	if st.ConstitutionalL0Hash != "" && st.ConstitutionalL0 != "" {
		return st.ConstitutionalL0, st.ConstitutionalL0Hash
	}
	text, h := buildConstitutionalL0(st.SwarmID, st.GoalPurpose, st.Constraints, st.ConstitutionalL0)
	st.ConstitutionalL0 = text
	st.ConstitutionalL0Hash = h
	return text, h
}

func clonePersistedSteerDirectives(in []PersistedSteerDirective) []PersistedSteerDirective {
	if len(in) == 0 {
		return nil
	}
	out := make([]PersistedSteerDirective, len(in))
	for i, p := range in {
		cp := p
		cp.Signed.Signature = slices.Clone(p.Signed.Signature)
		sel := p.Signed.Directive.Selector
		sel.Roles = slices.Clone(sel.Roles)
		sel.MicroRoles = slices.Clone(sel.MicroRoles)
		sel.Subsystems = slices.Clone(sel.Subsystems)
		sel.ModelFamilies = slices.Clone(sel.ModelFamilies)
		sel.Tags = slices.Clone(sel.Tags)
		sel.AgentIDs = slices.Clone(sel.AgentIDs)
		sel.Shards = slices.Clone(sel.Shards)
		cp.Signed.Directive.Selector = sel
		out[i] = cp
	}
	return out
}

func canIssueSteerDirective(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleCoordinator, RoleOperator:
		return true
	default:
		return false
	}
}

// collectSteerAuthoritiesLocked builds the pinned nex.SteerAuthority slice for all
// authorized steering keys in ls (RoleCoordinator + RoleOperator members, MaxLayer=5).
func (ls *liveSwarm) collectSteerAuthoritiesLocked() []nex.SteerAuthority {
	if ls == nil || ls.state == nil || ls.vault == nil {
		return nil
	}
	var out []nex.SteerAuthority
	seen := make(map[string]bool)
	addMember := func(name string) {
		if name == "" || seen[name] {
			return
		}
		pub, ok, err := ls.vault.PublicKey(name)
		if err != nil || !ok {
			return
		}
		seen[name] = true
		out = append(out, nex.SteerAuthority{
			Key:      pub,
			MaxLayer: 5,
		})
	}
	addMember(RoleCoordinator)
	for name, mem := range ls.state.Members {
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		if canIssueSteerDirective(mem.Role) {
			addMember(name)
		}
	}
	return out
}

func buildMemberAgentProfile(mem *MemberRecord, override *AgentProfileInput) nex.AgentProfile {
	var p nex.AgentProfile
	if mem != nil {
		p.AgentID = mem.Name
		p.Role = mem.Role
		p.MicroRole = mem.Agent
		p.ModelFamily = mem.ModelFamily
		p.Tags = slices.Clone(mem.CapabilityTags)
		p.FailStreak = mem.EscalationRung
	}
	if override != nil {
		ov := override.ToNex()
		if ov.AgentID != "" {
			p.AgentID = ov.AgentID
		}
		if ov.Role != "" {
			p.Role = ov.Role
		}
		if ov.MicroRole != "" {
			p.MicroRole = ov.MicroRole
		}
		if ov.Subsystem != "" {
			p.Subsystem = ov.Subsystem
		}
		if ov.ModelFamily != "" {
			p.ModelFamily = ov.ModelFamily
		}
		if ov.Shard != 0 {
			p.Shard = ov.Shard
		}
		if len(ov.Tags) > 0 {
			p.Tags = ov.Tags
		}
		if ov.FailStreak != 0 {
			p.FailStreak = ov.FailStreak
		}
	}
	return p
}

func (ls *liveSwarm) composeVerifiedStackLocked(profile nex.AgentProfile) (l0Text, l0Hash, effHash string, layers []ComposedSteerLayer, rendered string) {
	l0Text, l0Hash = ensureConstitutionalL0Locked(ls.state)
	authorities := ls.collectSteerAuthoritiesLocked()
	currentHeight := ls.state.Height

	verified := make([]nex.SteerDirective, 0, len(ls.state.SteeringDirectives))
	contentByKey := make(map[string]string, len(ls.state.SteeringDirectives))
	for _, entry := range ls.state.SteeringDirectives {
		var payload []byte
		if entry.Signed.Directive.Op != nex.SteerRevoke {
			payload = []byte(entry.Content)
		}
		if err := nex.VerifySteerDirective(entry.Signed, authorities, currentHeight, payload); err != nil {
			continue
		}
		d := entry.Signed.Directive
		verified = append(verified, d)
		if d.Op != nex.SteerRevoke {
			contentByKey[d.DirectiveID+"|"+d.PayloadSHA256] = entry.Content
		}
	}

	rawLayers, effectiveHash := nex.ComposeContextStack(l0Hash, verified, profile)
	out := make([]ComposedSteerLayer, 0, len(rawLayers))
	var b strings.Builder
	if len(rawLayers) > 0 {
		fmt.Fprintf(&b, "[Nectere Steering Context L0=%.12s eff=%.12s]\n", l0Hash, effectiveHash)
	}
	for _, cl := range rawLayers {
		content := contentByKey[cl.DirectiveID+"|"+cl.PayloadSHA256]
		out = append(out, ComposedSteerLayer{
			Layer:         cl.Layer,
			DirectiveID:   cl.DirectiveID,
			PayloadSHA256: cl.PayloadSHA256,
			Priority:      cl.Priority,
			Content:       content,
		})
		fmt.Fprintf(&b, "- [L%d pri=%d id=%s] %s\n", cl.Layer, cl.Priority, cl.DirectiveID, content)
	}
	return l0Text, l0Hash, effectiveHash, out, strings.TrimRight(b.String(), "\n")
}

// Steer executes a signed L0-L5 steering operation ("set", "revoke", "compose", "list").
// Any attempt to mutate Layer 0 fails closed with nex.ErrConstitutionalLock.
func (m *Manager) Steer(req SteerRequest) (*SteerResult, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	if action == "" {
		action = "list"
	}
	switch action {
	case "set", "revoke", "compose", "list":
	default:
		return nil, fmt.Errorf("unsupported nex_steer action %q (want set, revoke, compose, or list)", req.Action)
	}

	// Fail closed immediately on any Layer 0 steering attempt (even before role/payload checks).
	if (action == "set" || action == "revoke") && req.Layer != nil && *req.Layer == 0 {
		return nil, fmt.Errorf("%w: Layer 0 constitutional rules are immutable", nex.ErrConstitutionalLock)
	}

	ls, callerName, callerRole, err := m.resolveBudgetCaller(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}

	now := m.nowForLineage().UTC()
	ls.mu.Lock()
	defer ls.mu.Unlock()

	l0Text, l0Hash := ensureConstitutionalL0Locked(ls.state)

	switch action {
	case "set":
		if !canIssueSteerDirective(callerRole) {
			return nil, fmt.Errorf("%w: caller @%s (role=%s) is not an authorized steering authority", nex.ErrSteerUnauthorized, callerName, callerRole)
		}
		if req.Layer == nil {
			return nil, fmt.Errorf("%w: layer (1..5) is required for nex_steer set", nex.ErrSteerDirective)
		}
		layer := *req.Layer
		if layer == 0 {
			return nil, fmt.Errorf("%w: Layer 0 constitutional rules are immutable", nex.ErrConstitutionalLock)
		}
		op := strings.ToLower(strings.TrimSpace(req.Op))
		if op == "" {
			op = nex.SteerAppend
		}
		if op != nex.SteerAppend && op != nex.SteerReplace {
			return nil, fmt.Errorf("%w: op for set must be %q or %q (got %q)", nex.ErrSteerDirective, nex.SteerAppend, nex.SteerReplace, op)
		}
		if strings.TrimSpace(req.Content) == "" {
			return nil, fmt.Errorf("%w: content is required for nex_steer set", nex.ErrSteerPayload)
		}

		signerID, _, ok, idErr := ls.vault.Identity(callerName)
		if idErr != nil || !ok {
			if callerRole == RoleCoordinator {
				signerID, _, ok, idErr = ls.vault.Identity(RoleCoordinator)
			}
		}
		if idErr != nil || !ok {
			return nil, fmt.Errorf("%w: signing identity missing for @%s", nex.ErrSteerUnauthorized, callerName)
		}

		nextEpoch := ls.state.SteeringEpoch + 1
		dirID := sanitizeName(req.DirectiveID)
		if dirID == "" {
			dirID = fmt.Sprintf("steer-l%d-e%d", layer, nextEpoch)
		}
		var sel nex.SteerSelector
		if req.Selector != nil {
			sel = req.Selector.ToNex()
		}
		payloadBytes := []byte(req.Content)
		payloadSum := sha256.Sum256(payloadBytes)
		directive := nex.SteerDirective{
			DirectiveID:            dirID,
			Epoch:                  nextEpoch,
			Layer:                  layer,
			Op:                     op,
			Selector:               sel,
			Priority:               req.Priority,
			PayloadSHA256:          hex.EncodeToString(payloadSum[:]),
			TTLTurns:               req.TTLTurns,
			ExpiresHeight:          req.ExpiresHeight,
			Reason:                 strings.TrimSpace(req.Reason),
			RatificationProtocolID: strings.TrimSpace(req.RatificationProtocolID),
		}

		signed, sErr := nex.SignSteerDirective(signerID, directive)
		if sErr != nil {
			return nil, sErr
		}
		authorities := ls.collectSteerAuthoritiesLocked()
		if vErr := nex.VerifySteerDirective(signed, authorities, ls.state.Height, payloadBytes); vErr != nil {
			return nil, vErr
		}

		persisted := PersistedSteerDirective{
			Signed:    signed,
			Content:   req.Content,
			Author:    callerName,
			CreatedAt: now,
		}
		ls.state.SteeringDirectives = append(ls.state.SteeringDirectives, persisted)
		ls.state.SteeringEpoch = nextEpoch
		ls.state.UpdatedAt = now
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:   BoardKindCommitment,
			Action: "steer_set",
			Author: callerName,
			Digest: signed.Directive.PayloadSHA256,
			Text: fmt.Sprintf("Signed steering directive `%s` (L%d op=%s epoch=%d pri=%d): %s",
				dirID, layer, op, nextEpoch, req.Priority, truncateText(req.Content, 140)),
			Meta: map[string]string{
				"directive_id": dirID,
				"layer":        fmt.Sprintf("%d", layer),
				"op":           op,
				"epoch":        fmt.Sprintf("%d", nextEpoch),
			},
		})
		ls.dirtySet.MarkMeta()
		if fErr := ls.flushDirtyLocked(); fErr != nil {
			return nil, fErr
		}
		return &SteerResult{
			Action:               "set",
			SwarmID:              ls.swarmID,
			ConstitutionalL0Hash: l0Hash,
			SteeringEpoch:        nextEpoch,
			Directive:            &persisted,
		}, nil

	case "revoke":
		if !canIssueSteerDirective(callerRole) {
			return nil, fmt.Errorf("%w: caller @%s (role=%s) is not an authorized steering authority", nex.ErrSteerUnauthorized, callerName, callerRole)
		}
		dirID := sanitizeName(req.DirectiveID)
		if dirID == "" {
			return nil, fmt.Errorf("%w: directive_id is required for nex_steer revoke", nex.ErrSteerDirective)
		}
		layer := 0
		if req.Layer != nil {
			layer = *req.Layer
			if layer == 0 {
				return nil, fmt.Errorf("%w: Layer 0 constitutional rules are immutable", nex.ErrConstitutionalLock)
			}
		} else {
			for i := len(ls.state.SteeringDirectives) - 1; i >= 0; i-- {
				d := ls.state.SteeringDirectives[i].Signed.Directive
				if d.DirectiveID == dirID && d.Layer > 0 {
					layer = d.Layer
					break
				}
			}
		}
		if layer == 0 {
			return nil, fmt.Errorf("%w: layer (1..5) could not be inferred for directive_id %q", nex.ErrSteerDirective, dirID)
		}
		signerID, _, ok, idErr := ls.vault.Identity(callerName)
		if idErr != nil || !ok {
			if callerRole == RoleCoordinator {
				signerID, _, ok, idErr = ls.vault.Identity(RoleCoordinator)
			}
		}
		if idErr != nil || !ok {
			return nil, fmt.Errorf("%w: signing identity missing for @%s", nex.ErrSteerUnauthorized, callerName)
		}

		nextEpoch := ls.state.SteeringEpoch + 1
		var sel nex.SteerSelector
		if req.Selector != nil {
			sel = req.Selector.ToNex()
		}
		directive := nex.SteerDirective{
			DirectiveID:            dirID,
			Epoch:                  nextEpoch,
			Layer:                  layer,
			Op:                     nex.SteerRevoke,
			Selector:               sel,
			Reason:                 strings.TrimSpace(req.Reason),
			RatificationProtocolID: strings.TrimSpace(req.RatificationProtocolID),
		}
		signed, sErr := nex.SignSteerDirective(signerID, directive)
		if sErr != nil {
			return nil, sErr
		}
		authorities := ls.collectSteerAuthoritiesLocked()
		if vErr := nex.VerifySteerDirective(signed, authorities, ls.state.Height, nil); vErr != nil {
			return nil, vErr
		}

		persisted := PersistedSteerDirective{
			Signed:    signed,
			Author:    callerName,
			CreatedAt: now,
		}
		ls.state.SteeringDirectives = append(ls.state.SteeringDirectives, persisted)
		ls.state.SteeringEpoch = nextEpoch
		ls.state.UpdatedAt = now
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:   BoardKindCommitment,
			Action: "steer_revoke",
			Author: callerName,
			Text:   fmt.Sprintf("Revoked steering directive `%s` (L%d epoch=%d)%s", dirID, layer, nextEpoch, formatOptionalReason(req.Reason)),
			Meta: map[string]string{
				"directive_id": dirID,
				"layer":        fmt.Sprintf("%d", layer),
				"epoch":        fmt.Sprintf("%d", nextEpoch),
			},
		})
		ls.dirtySet.MarkMeta()
		if fErr := ls.flushDirtyLocked(); fErr != nil {
			return nil, fErr
		}
		return &SteerResult{
			Action:               "revoke",
			SwarmID:              ls.swarmID,
			ConstitutionalL0Hash: l0Hash,
			SteeringEpoch:        nextEpoch,
			Directive:            &persisted,
		}, nil

	case "compose":
		targetName := normalizeMemberName(req.Member)
		if targetName == "" && req.Profile == nil {
			targetName = callerName
		}
		var targetMem *MemberRecord
		if targetName != "" {
			targetMem = ls.state.Members[targetName]
		}
		profile := buildMemberAgentProfile(targetMem, req.Profile)
		_, _, effHash, layers, rendered := ls.composeVerifiedStackLocked(profile)
		return &SteerResult{
			Action:               "compose",
			SwarmID:              ls.swarmID,
			ConstitutionalL0Hash: l0Hash,
			ConstitutionalL0:     l0Text,
			SteeringEpoch:        ls.state.SteeringEpoch,
			Profile:              &profile,
			Layers:               layers,
			EffectiveContextHash: effHash,
			RenderedContext:      rendered,
		}, nil

	default: // "list"
		authorities := ls.collectSteerAuthoritiesLocked()
		entries := make([]SteerDirectiveStatusEntry, 0, len(ls.state.SteeringDirectives))
		for _, p := range ls.state.SteeringDirectives {
			var payload []byte
			if p.Signed.Directive.Op != nex.SteerRevoke {
				payload = []byte(p.Content)
			}
			vErr := nex.VerifySteerDirective(p.Signed, authorities, ls.state.Height, payload)
			item := SteerDirectiveStatusEntry{
				DirectiveID:   p.Signed.Directive.DirectiveID,
				Epoch:         p.Signed.Directive.Epoch,
				Layer:         p.Signed.Directive.Layer,
				Op:            p.Signed.Directive.Op,
				Priority:      p.Signed.Directive.Priority,
				PayloadSHA256: p.Signed.Directive.PayloadSHA256,
				Issuer:        p.Signed.Directive.Issuer,
				Author:        p.Author,
				Reason:        p.Signed.Directive.Reason,
				ExpiresHeight: p.Signed.Directive.ExpiresHeight,
				Verified:      vErr == nil,
				Content:       p.Content,
			}
			if vErr != nil {
				item.VerifyError = vErr.Error()
			}
			entries = append(entries, item)
		}
		return &SteerResult{
			Action:               "list",
			SwarmID:              ls.swarmID,
			ConstitutionalL0Hash: l0Hash,
			ConstitutionalL0:     l0Text,
			SteeringEpoch:        ls.state.SteeringEpoch,
			Directives:           entries,
		}, nil
	}
}

// ComposeMemberContextStack returns the verified L0-L5 effective context stack for memberName.
func (m *Manager) ComposeMemberContextStack(swarmID, memberName string) (*SteerResult, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if ls.state == nil {
		return nil, fmt.Errorf("swarm %q has nil state", swarmID)
	}
	mem := ls.state.Members[normalizeMemberName(memberName)]
	if mem == nil {
		return nil, fmt.Errorf("member @%s not found in swarm %q", memberName, swarmID)
	}
	profile := buildMemberAgentProfile(mem, nil)
	l0Text, l0Hash := ls.state.ConstitutionalL0, ls.state.ConstitutionalL0Hash
	if l0Hash == "" {
		l0Text, l0Hash = buildConstitutionalL0(ls.state.SwarmID, ls.state.GoalPurpose, ls.state.Constraints, l0Text)
	}
	authorities := ls.collectSteerAuthoritiesLocked()
	verified := make([]nex.SteerDirective, 0, len(ls.state.SteeringDirectives))
	contentByKey := make(map[string]string, len(ls.state.SteeringDirectives))
	for _, entry := range ls.state.SteeringDirectives {
		var payload []byte
		if entry.Signed.Directive.Op != nex.SteerRevoke {
			payload = []byte(entry.Content)
		}
		if err := nex.VerifySteerDirective(entry.Signed, authorities, ls.state.Height, payload); err != nil {
			continue
		}
		d := entry.Signed.Directive
		verified = append(verified, d)
		if d.Op != nex.SteerRevoke {
			contentByKey[d.DirectiveID+"|"+d.PayloadSHA256] = entry.Content
		}
	}
	rawLayers, effHash := nex.ComposeContextStack(l0Hash, verified, profile)
	layers := make([]ComposedSteerLayer, 0, len(rawLayers))
	var b strings.Builder
	if len(rawLayers) > 0 {
		fmt.Fprintf(&b, "[Nectere Steering Context L0=%.12s eff=%.12s]\n", l0Hash, effHash)
	}
	for _, cl := range rawLayers {
		content := contentByKey[cl.DirectiveID+"|"+cl.PayloadSHA256]
		layers = append(layers, ComposedSteerLayer{
			Layer:         cl.Layer,
			DirectiveID:   cl.DirectiveID,
			PayloadSHA256: cl.PayloadSHA256,
			Priority:      cl.Priority,
			Content:       content,
		})
		fmt.Fprintf(&b, "- [L%d pri=%d id=%s] %s\n", cl.Layer, cl.Priority, cl.DirectiveID, content)
	}
	return &SteerResult{
		Action:               "compose",
		SwarmID:              ls.swarmID,
		ConstitutionalL0Hash: l0Hash,
		ConstitutionalL0:     l0Text,
		SteeringEpoch:        ls.state.SteeringEpoch,
		Profile:              &profile,
		Layers:               layers,
		EffectiveContextHash: effHash,
		RenderedContext:      strings.TrimRight(b.String(), "\n"),
	}, nil
}

// buildMemberSteeringWakeContext returns the verified L1-L5 steering context block
// injected into wakeRouter prompts whenever matching steering directives are active.
func (m *Manager) buildMemberSteeringWakeContext(swarmID, memberName string) string {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return ""
	}
	ls.mu.RLock()
	hasDirectives := ls.state != nil && len(ls.state.SteeringDirectives) > 0
	ls.mu.RUnlock()
	if !hasDirectives {
		return ""
	}
	res, err := m.ComposeMemberContextStack(swarmID, memberName)
	if err != nil || res == nil || len(res.Layers) == 0 {
		return ""
	}
	return res.RenderedContext
}

// --- NX-5: Kernel-Enforced Attenuated SubLease Helpers ---

func cloneNexParentLeaseRef(in *nex.ParentLeaseRef) *nex.ParentLeaseRef {
	if in == nil {
		return nil
	}
	cp := *in
	cp.AncestorWorkers = slices.Clone(in.AncestorWorkers)
	cp.AncestorWitnesses = slices.Clone(in.AncestorWitnesses)
	return &cp
}

func cloneNexAttenuatedEnvelope(in *nex.AttenuatedEnvelope) *nex.AttenuatedEnvelope {
	if in == nil {
		return nil
	}
	cp := *in
	cp.PathPrefixes = slices.Clone(in.PathPrefixes)
	cp.ParentPathPrefixes = slices.Clone(in.ParentPathPrefixes)
	return &cp
}

func cloneNexTaskLease(in *nex.TaskLease) *nex.TaskLease {
	if in == nil {
		return nil
	}
	cp := *in
	cp.ParentLease = cloneNexParentLeaseRef(in.ParentLease)
	cp.Envelope = cloneNexAttenuatedEnvelope(in.Envelope)
	return &cp
}

// canonicalSubLeasePaths sanitizes raw Nectere path/glob patterns into deduplicated
// canonical POSIX prefixes accepted by nex.CanonicalSubLeasePath.
func canonicalSubLeasePaths(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	sanitized, err := SanitizePathList(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", nex.ErrSubLease, err)
	}
	if len(sanitized) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(sanitized))
	seen := make(map[string]bool, len(sanitized))
	for _, p := range sanitized {
		c, cErr := nex.CanonicalSubLeasePath(p)
		if cErr != nil {
			return nil, cErr
		}
		if !seen[c] {
			seen[c] = true
			out = append(out, c)
		}
	}
	return out, nil
}

func effectiveBudgetUnitsForEnvelope(b *TreeBudget) uint64 {
	if b == nil {
		return 0
	}
	if b.OptionalCapTokens > 0 {
		return b.OptionalCapTokens
	}
	if b.MaxTokens > 0 {
		return b.MaxTokens
	}
	if b.OptionalCapUnits > 0 {
		return b.OptionalCapUnits
	}
	if b.MaxWeightedUnits > 0 {
		return b.MaxWeightedUnits
	}
	return 0
}

func isSubLeaseHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == 32 && hex.EncodeToString(b) == s
}

// deriveChildSubLeaseContext builds the kernel-verified ParentLeaseRef and narrowed
// AttenuatedEnvelope when a leased worker sprouts a nested child swarm in initNestedChildSwarm.
func deriveChildSubLeaseContext(
	parentLease nex.TaskLease,
	parentWitnessPubIDs []string,
	childPathsRaw []string,
	childBudget TreeBudget,
	childPolicy RecursionPolicy,
) (*nex.ParentLeaseRef, *nex.AttenuatedEnvelope, error) {
	var validWitnesses []string
	seen := make(map[string]bool, len(parentWitnessPubIDs))
	for _, w := range parentWitnessPubIDs {
		w = strings.TrimSpace(w)
		if isSubLeaseHex64(w) && !seen[w] {
			seen[w] = true
			validWitnesses = append(validWitnesses, w)
		}
	}
	parentRef, err := nex.DeriveParentLeaseRef(parentLease, validWitnesses)
	if err != nil {
		return nil, nil, err
	}

	childPaths, err := canonicalSubLeasePaths(childPathsRaw)
	if err != nil {
		return nil, nil, err
	}
	var parentEnv *nex.AttenuatedEnvelope
	if parentLease.Envelope != nil {
		parentEnv = cloneNexAttenuatedEnvelope(parentLease.Envelope)
	}
	// If parent enforced PathPrefixes and childPaths is empty, inherit parent's PathPrefixes
	// rather than silently dropping the restriction.
	if len(childPaths) == 0 && parentEnv != nil && len(parentEnv.PathPrefixes) > 0 {
		childPaths = slices.Clone(parentEnv.PathPrefixes)
	}
	childMaxBudget := effectiveBudgetUnitsForEnvelope(&childBudget)
	// When parent has a finite MaxBudgetUnits and child draws from the shared pool
	// (OptionalCapTokens==0), inherit the parent ceiling rather than dropping it to 0.
	if childMaxBudget == 0 && parentEnv != nil && parentEnv.MaxBudgetUnits > 0 {
		childMaxBudget = parentEnv.MaxBudgetUnits
	}
	childMaxDepth := childPolicy.MaxDepth
	if parentEnv != nil && parentEnv.MaxDepth > 0 && (childMaxDepth == 0 || childMaxDepth > parentEnv.MaxDepth) {
		childMaxDepth = parentEnv.MaxDepth
	}
	env, err := nex.NarrowAttenuatedEnvelope(parentEnv, childPaths, childMaxBudget, childMaxDepth)
	if err != nil {
		return nil, nil, err
	}
	return parentRef, env, nil
}

// buildTaskSubLeaseForClaim builds the optional ParentLeaseRef and AttenuatedEnvelope
// attached to ClaimRequest inside claimTaskLocked.
//   - Root tasks (depth==0): ParentLease==nil; Envelope carries root path/budget/depth bounds (CurrentDepth=0).
//   - Child tasks (depth>=1): ParentLease & narrowed Envelope derived from SwarmLineage and task OwnedPaths,
//     validated fail-closed against SwarmLineage.SubLeaseEnvelope and kernel checkAttempt.
func buildTaskSubLeaseForClaim(st *SwarmSnapshot, rec *TaskRecord) (*nex.ParentLeaseRef, *nex.AttenuatedEnvelope, error) {
	if st == nil || rec == nil {
		return nil, nil, nil
	}
	if st.Lineage != nil && st.Lineage.ParentLease != nil {
		parentRef := cloneNexParentLeaseRef(st.Lineage.ParentLease)
		env := cloneNexAttenuatedEnvelope(st.Lineage.SubLeaseEnvelope)
		if env == nil {
			childPaths, err := canonicalSubLeasePaths(nonEmptyPathSlice(rec.OwnedPaths, st.Lineage.PathEnvelope))
			if err != nil {
				return nil, nil, err
			}
			pol := effectiveRecursionPolicy(st.Recursion)
			env = &nex.AttenuatedEnvelope{
				PathPrefixes:   childPaths,
				MaxBudgetUnits: effectiveBudgetUnitsForEnvelope(st.Budget),
				MaxDepth:       pol.MaxDepth,
				CurrentDepth:   max(1, st.Lineage.Depth),
				ParentMaxDepth: pol.MaxDepth,
			}
		} else if len(rec.OwnedPaths) > 0 {
			taskPaths, err := canonicalSubLeasePaths(rec.OwnedPaths)
			if err != nil {
				return nil, nil, err
			}
			// Enforce task paths stay strictly within the child swarm's narrowed PathPrefixes.
			if len(env.PathPrefixes) > 0 {
				for _, tp := range taskPaths {
					contained := false
					for _, ep := range env.PathPrefixes {
						if nex.SubLeasePathContained(tp, ep) {
							contained = true
							break
						}
					}
					if !contained {
						return nil, nil, fmt.Errorf("%w: task %q owned_path %q escapes child swarm sublease path_prefixes %v",
							nex.ErrSubLease, rec.Name, tp, env.PathPrefixes)
					}
				}
			}
			if len(taskPaths) > 0 {
				env.PathPrefixes = taskPaths
			}
		}
		if err := nex.ValidateAttenuatedEnvelope(env, true); err != nil {
			return nil, nil, err
		}
		return parentRef, env, nil
	}

	// Root swarm (depth 0): attach root AttenuatedEnvelope (CurrentDepth=0, Parent* zero)
	// so any child swarm sprouted from this task inherits authoritative root bounds.
	var rootPathsRaw []string
	if len(rec.OwnedPaths) > 0 {
		rootPathsRaw = rec.OwnedPaths
	} else if st.Lineage != nil && len(st.Lineage.PathEnvelope) > 0 {
		rootPathsRaw = st.Lineage.PathEnvelope
	}
	rootPaths, err := canonicalSubLeasePaths(rootPathsRaw)
	if err != nil {
		return nil, nil, err
	}
	pol := effectiveRecursionPolicy(st.Recursion)
	rootBudget := effectiveBudgetUnitsForEnvelope(st.Budget)
	env := &nex.AttenuatedEnvelope{
		PathPrefixes:   rootPaths,
		MaxBudgetUnits: rootBudget,
		MaxDepth:       pol.MaxDepth,
		CurrentDepth:   0,
	}
	if err := nex.ValidateAttenuatedEnvelope(env, false); err != nil {
		return nil, nil, err
	}
	return nil, env, nil
}

func nonEmptyPathSlice(a, b []string) []string {
	if len(a) > 0 {
		return a
	}
	return b
}

// --- Deliverable 4: AllowPrefixStealAfterSec helper ---

func (ls *liveSwarm) isPrefixTaskStealableLocked(t *TaskRecord, now time.Time) bool {
	if ls == nil || ls.state == nil || t == nil || ls.state.AllowPrefixStealAfterSec <= 0 {
		return false
	}
	readySince := t.CreatedAt
	if t.FirstReadyAt != nil && !t.FirstReadyAt.IsZero() {
		readySince = *t.FirstReadyAt
	} else if t.PhaseEnteredAt != nil && !t.PhaseEnteredAt.IsZero() {
		readySince = *t.PhaseEnteredAt
	}
	if readySince.IsZero() {
		return false
	}
	if now.IsZero() {
		if ls.mgr != nil {
			now = ls.mgr.nowForLineage().UTC()
		} else {
			now = time.Now().UTC()
		}
	}
	return now.Sub(readySince) >= time.Duration(ls.state.AllowPrefixStealAfterSec)*time.Second
}
