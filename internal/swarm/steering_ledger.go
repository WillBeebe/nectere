package swarm

import (
	"cmp"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/chargeledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	subleaseDeciderVaultKey    = "_sublease_decider"
	chargeLedgerNetworkDomain  = "nectere/charge/network/v1"
	chargeLedgerResourceDomain = "nectere/charge/resource/v1"
	maxCachedSteerSwarms       = 512
)

// --- NX-4: ChargeLedger Conservation + nex_budget_transfer ---

type BudgetTransferRequest struct {
	SwarmID      string `json:"swarm_id,omitempty"`
	CallerConvID string `json:"caller_conv_id,omitempty"`
	Action       string `json:"action,omitempty"`
	FromSwarmID  string `json:"from_swarm_id,omitempty"`
	ToSwarmID    string `json:"to_swarm_id,omitempty"`
	Amount       uint64 `json:"amount,omitempty"`
	Reason       string `json:"reason,omitempty"`
}

type BudgetTransferReceiptSummary struct {
	Seq        uint64                          `json:"seq"`
	Action     chargeledger.ScopeAction        `json:"action"`
	FromScope  string                          `json:"from_scope"`
	ToScope    string                          `json:"to_scope,omitempty"`
	RefID      string                          `json:"ref_id,omitempty"`
	Amount     uint64                          `json:"amount"`
	Consumed   uint64                          `json:"consumed,omitempty"`
	Released   uint64                          `json:"released,omitempty"`
	Hash       string                          `json:"hash"`
	PrevHash   string                          `json:"prev_hash"`
	StateRoot  string                          `json:"state_root"`
	Signer     string                          `json:"signer,omitempty"`
	Signed     bool                            `json:"signed"`
	RawReceipt chargeledger.SignedScopeReceipt `json:"raw_receipt"`
}

type BudgetTransferResult struct {
	Action           string                               `json:"action"`
	RootSwarmID      string                               `json:"root_swarm_id"`
	RootMaxTokens    uint64                               `json:"root_max_tokens"`
	ChildGrantsTotal uint64                               `json:"child_grants_total"`
	ConservationOK   bool                                 `json:"conservation_ok"`
	ReceiptChainOK   bool                                 `json:"receipt_chain_ok"`
	Seq              uint64                               `json:"seq"`
	ReceiptHead      string                               `json:"receipt_head"`
	StateRoot        string                               `json:"state_root"`
	Receipt          *BudgetTransferReceiptSummary        `json:"receipt,omitempty"`
	Scopes           map[string]chargeledger.ScopeAccount `json:"scopes,omitempty"`
	Receipts         []BudgetTransferReceiptSummary       `json:"receipts,omitempty"`
}

func summarizeScopeReceipt(sr chargeledger.SignedScopeReceipt) BudgetTransferReceiptSummary {
	h := sr.Receipt.Hash()
	return BudgetTransferReceiptSummary{
		Seq: sr.Receipt.Seq, Action: sr.Receipt.Action, FromScope: sr.Receipt.FromScope, ToScope: sr.Receipt.ToScope,
		RefID: sr.Receipt.RefID, Amount: sr.Receipt.Amount, Consumed: sr.Receipt.Consumed, Released: sr.Receipt.Released,
		Hash: hex.EncodeToString(h[:]), PrevHash: hex.EncodeToString(sr.Receipt.PrevHash[:]),
		StateRoot: hex.EncodeToString(sr.Receipt.StateRoot[:]), Signer: string(sr.Signer),
		Signed: len(sr.Signature) == ed25519.SignatureSize, RawReceipt: sr,
	}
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
	t.budget.LedgerSeq, t.budget.AllocatedTokens = snap.Seq, t.scopeLedger.ChildGrantsTotal()
	t.budget.LedgerReceiptHead = hex.EncodeToString(snap.ReceiptHead[:])
	t.budget.LedgerStateRoot = hex.EncodeToString(snap.StateRoot[:])
}

func (t *rootTreeTracker) adjustChildCapLocked(scopeID string, amt uint64, add bool) {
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

func (t *rootTreeTracker) walkUpLocked(startID string, visit func(string) bool) {
	for cur, steps := startID, 0; steps <= HardMaxRecursionDepth+2 && cur != ""; cur, steps = t.parentID[cur], steps+1 {
		if !visit(cur) || cur == t.rootSwarmID {
			return
		}
	}
}

func (t *rootTreeTracker) scopeKnownLocked(id string) bool {
	if id == "" {
		return false
	}
	_, ok := t.parentID[id]
	return id == t.rootSwarmID || ok
}

func (t *rootTreeTracker) IsInSubtree(ancestorID, candidateID string) bool {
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

func (t *rootTreeTracker) AncestorChain(swarmID string) []string {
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

func (t *rootTreeTracker) nearestFundedScopeLocked(startSwarmID string) string {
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

func (t *rootTreeTracker) finishLedgerOpLocked(sl *chargeledger.ScopeLedger, action, fromScope, toScope string, sr chargeledger.SignedScopeReceipt, signerPub ed25519.PublicKey, adjustCaps bool) error {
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

func (t *rootTreeTracker) AllocateChildBudget(parentSwarmID, childSwarmID string, amount uint64, signer ed25519.PrivateKey) (*chargeledger.SignedScopeReceipt, error) {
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
	sr, err := sl.Transfer(fromScope, childSwarmID, amount, signer)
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
	if acct, ok := t.scopeLedger.ScopeBalance(childSwarmID); !ok || acct.Available == 0 {
		return nil, nil
	}
	if targetSwarmID = t.nearestFundedScopeLocked(targetSwarmID); targetSwarmID == childSwarmID {
		return nil, nil
	}
	sr, err := t.scopeLedger.ReclaimAll(childSwarmID, targetSwarmID, signer)
	if err != nil {
		return nil, err
	}
	if err := t.finishLedgerOpLocked(t.scopeLedger, "reclaim", childSwarmID, "", sr, nil, true); err != nil {
		return nil, err
	}
	return &sr, nil
}

func (t *rootTreeTracker) ScopeLedger() *chargeledger.ScopeLedger {
	if t == nil {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.scopeLedger
}

func canOperateBudgetTransfer(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleCoordinator, RoleBroker, RoleOperator:
		return true
	}
	return false
}

func (t *rootTreeTracker) execBudgetTransferLocked(action, fromScope, toScope string, amount uint64, signerKey ed25519.PrivateKey, signerPub ed25519.PublicKey) (emitted *chargeledger.SignedScopeReceipt, snap chargeledger.ScopeSnapshot, childTotal uint64, allReceipts []chargeledger.SignedScopeReceipt, err error) {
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
			if sr, err = sl.Transfer(fromScope, toScope, amount, signerKey); errors.Is(err, chargeledger.ErrBudgetCapacity) {
				return nil, snap, 0, nil, fmt.Errorf("%w: cannot transfer %d tokens from %s to %s (%v)", chargeledger.ErrConservation, amount, fromScope, toScope, err)
			}
		} else if amount > 0 {
			sr, err = sl.Reclaim(fromScope, toScope, amount, signerKey)
		} else {
			sr, err = sl.ReclaimAll(fromScope, toScope, signerKey)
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

func (m *Manager) syncBudgetSnapshotTargets(rootID, fromScope, toScope string, snap chargeledger.ScopeSnapshot, childTotal uint64, receiptHeadHex, stateRootHex string, now time.Time) {
	seen := map[string]bool{}
	for _, targetID := range []string{rootID, fromScope, toScope} {
		if targetID == "" || seen[targetID] {
			continue
		}
		seen[targetID] = true
		tls, err := m.getLiveShallow(targetID)
		if err != nil || tls == nil {
			continue
		}
		tls.mu.Lock()
		if tls.state != nil {
			if tls.state.Budget == nil {
				tls.state.Budget = &TreeBudget{}
			}
			tls.state.Budget.LedgerSeq, tls.state.Budget.LedgerReceiptHead, tls.state.Budget.LedgerStateRoot = snap.Seq, receiptHeadHex, stateRootHex
			if targetID == rootID {
				tls.state.Budget.AllocatedTokens = childTotal
			} else if acct, ok := snap.Scopes[targetID]; ok {
				tls.state.Budget.OptionalCapTokens, tls.state.Budget.AllocatedTokens = acct.Available+acct.Reserved+acct.Spent, acct.Available
			}
			tls.state.UpdatedAt = now
			tls.dirtySet.MarkMeta()
			_ = tls.flushDirtyLocked()
		}
		tls.mu.Unlock()
	}
}

func (m *Manager) BudgetTransfer(req BudgetTransferRequest) (*BudgetTransferResult, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	if action == "" {
		action = "status"
		if req.Amount > 0 && strings.TrimSpace(req.ToSwarmID) != "" {
			action = "transfer"
		}
	}
	if action != "transfer" && action != "reclaim" && action != "status" {
		return nil, fmt.Errorf("unsupported budget_transfer action %q (want transfer, reclaim, or status)", req.Action)
	}
	swarmID := cmp.Or(strings.TrimSpace(req.SwarmID), strings.TrimSpace(req.FromSwarmID), strings.TrimSpace(req.ToSwarmID))
	ls, callerName, callerRole, err := m.resolveBudgetCaller(swarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	rootID, tracker := ls.swarmID, ls.treeTracker
	if ls.state != nil && ls.state.Lineage != nil && ls.state.Lineage.RootSwarmID != "" {
		rootID = ls.state.Lineage.RootSwarmID
	}
	ls.mu.RUnlock()
	if tracker == nil {
		if rootLS, rErr := m.getLiveShallow(rootID); rErr == nil && rootLS != nil {
			rootLS.mu.RLock()
			tracker = rootLS.treeTracker
			rootLS.mu.RUnlock()
		}
	}
	if tracker == nil {
		return nil, fmt.Errorf("swarm %q missing rootTreeTracker", ls.swarmID)
	}
	authLS, authSwarmID, authName, _, authErr := m.resolveAuthorizedBudgetAnchor(ls, tracker, req.CallerConvID)
	if authErr != nil {
		return nil, fmt.Errorf("unauthorized: nex_budget_transfer requires coordinator, broker, or operator role in %s or an ancestor swarm (caller @%s has role=%s): %w",
			ls.swarmID, callerName, callerRole, authErr)
	}
	var signerKey ed25519.PrivateKey
	var signerPub ed25519.PublicKey
	if id, pub, ok, idErr := m.resolveSigningIdentity(authLS, nil, authName); idErr == nil && ok {
		signerKey, signerPub = ed25519.PrivateKey(id.Signing), ed25519.PublicKey(pub.Signing)
	}
	fromScope, toScope := strings.TrimSpace(req.FromSwarmID), strings.TrimSpace(req.ToSwarmID)
	if action == "transfer" && fromScope == "" {
		fromScope = authSwarmID
	} else if action == "reclaim" && toScope == "" {
		toScope = authSwarmID
	}
	switch action {
	case "transfer", "reclaim":
		if fromScope == "" || toScope == "" {
			return nil, fmt.Errorf("%w: %s requires from_swarm_id and to_swarm_id", chargeledger.ErrScopeInvalid, action)
		}
		if !tracker.IsInSubtree(authSwarmID, fromScope) {
			noun := "source"
			if action == "reclaim" {
				noun = "reclaim source"
			}
			return nil, fmt.Errorf("unauthorized: %s swarm %q is outside caller @%s's authorized subtree %q", noun, fromScope, authName, authSwarmID)
		}
		inSubtree := tracker.IsInSubtree(authSwarmID, toScope)
		voluntaryUpwardReturn := action == "reclaim" && fromScope == authSwarmID && tracker.IsInSubtree(toScope, authSwarmID)
		if !inSubtree && !voluntaryUpwardReturn {
			label := "destination"
			if action == "reclaim" {
				label = "reclaim target"
			}
			return nil, fmt.Errorf("unauthorized: %s swarm %q is outside caller @%s's authorized subtree %q", label, toScope, authName, authSwarmID)
		}
	}
	emitted, snap, childTotal, allReceipts, err := tracker.execBudgetTransferLocked(action, fromScope, toScope, req.Amount, signerKey, signerPub)
	if err != nil {
		return nil, err
	}
	now := m.nowForLineage().UTC()
	receiptHeadHex, stateRootHex := hex.EncodeToString(snap.ReceiptHead[:]), hex.EncodeToString(snap.StateRoot[:])
	if emitted != nil {
		m.syncBudgetSnapshotTargets(rootID, fromScope, toScope, snap, childTotal, receiptHeadHex, stateRootHex, now)
		rs := summarizeScopeReceipt(*emitted)
		reasonSuffix := ""
		if r := strings.TrimSpace(req.Reason); r != "" {
			reasonSuffix = " — " + r
		}
		authLS.mu.Lock()
		_, _ = authLS.appendBoardLocked(BoardEntry{
			Kind: BoardKindCommitment, Action: "budget_" + action, Author: authName, ReceiptHash: rs.Hash, Head: rs.StateRoot,
			Text: fmt.Sprintf("ChargeLedger %s %d tokens: %s -> %s (seq=%d, child_grants=%d/%d, conservation=ok)%s",
				action, rs.Amount, rs.FromScope, rs.ToScope, rs.Seq, childTotal, snap.RootMax, reasonSuffix),
			Meta: map[string]string{
				"from_swarm_id": rs.FromScope, "to_swarm_id": rs.ToScope, "amount": fmt.Sprintf("%d", rs.Amount), "state_root": rs.StateRoot, "auth_swarm_id": authSwarmID,
			},
		})
		authLS.dirtySet.MarkMeta()
		_ = authLS.flushDirtyLocked()
		authLS.mu.Unlock()
	}

	visibleScopes := snap.Scopes
	if authSwarmID != rootID {
		visibleScopes = make(map[string]chargeledger.ScopeAccount, len(snap.Scopes))
		for scID, acct := range snap.Scopes {
			if tracker.IsInSubtree(authSwarmID, scID) {
				visibleScopes[scID] = acct
			}
		}
	}
	res := &BudgetTransferResult{
		Action: action, RootSwarmID: snap.RootScope, RootMaxTokens: snap.RootMax, ChildGrantsTotal: childTotal,
		ConservationOK: true, ReceiptChainOK: true, Seq: snap.Seq, ReceiptHead: receiptHeadHex, StateRoot: stateRootHex, Scopes: visibleScopes,
	}
	if emitted != nil {
		rs := summarizeScopeReceipt(*emitted)
		res.Receipt = &rs
	}
	if action == "status" && len(allReceipts) > 0 {
		for _, r := range allReceipts {
			if authSwarmID == rootID || tracker.IsInSubtree(authSwarmID, r.Receipt.FromScope) || tracker.IsInSubtree(authSwarmID, r.Receipt.ToScope) {
				res.Receipts = append(res.Receipts, summarizeScopeReceipt(r))
			}
		}
	}
	return res, nil
}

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
					matchedName, matchedRole = mem.Name, mem.Role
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
	if strings.TrimSpace(swarmID) != "" && strings.TrimSpace(callerConvID) != "" {
		if targetLS, gErr := m.getLiveShallow(swarmID); gErr == nil && targetLS != nil && m.isCoordinatorOrAncestor(targetLS, callerConvID) {
			return targetLS, RoleCoordinator, RoleCoordinator, nil
		}
	}
	return nil, "", "", err
}

func (m *Manager) resolveSigningIdentity(ls, rootLS *liveSwarm, memberName string) (nex.Identity, nex.Public, bool, error) {
	for _, s := range []*liveSwarm{ls, rootLS} {
		if s == nil || s.vault == nil {
			continue
		}
		if id, pub, ok, err := s.vault.Identity(memberName); err == nil && ok {
			return id, pub, true, nil
		}
		if s == rootLS && rootLS != ls {
			if id, pub, ok, err := s.vault.Identity(RoleCoordinator); err == nil && ok {
				return id, pub, true, nil
			}
		}
	}
	return nex.Identity{}, nex.Public{}, false, nil
}

// --- NX-4: Signed Steering L0-L5 + ErrConstitutionalLock + nex_steer ---

type PersistedSteerDirective struct {
	Signed    nex.SignedSteerDirective `json:"signed"`
	Content   string                   `json:"content,omitempty"`
	Author    string                   `json:"author,omitempty"`
	CreatedAt time.Time                `json:"created_at"`
}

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

func (s SteerSelectorInput) ToNex() nex.SteerSelector {
	return nex.SteerSelector{
		Roles: slices.Clone(s.Roles), MicroRoles: slices.Clone(s.MicroRoles), Subsystems: slices.Clone(s.Subsystems),
		ModelFamilies: slices.Clone(s.ModelFamilies), Tags: slices.Clone(s.Tags), AgentIDs: slices.Clone(s.AgentIDs),
		Shards: slices.Clone(s.Shards), MinFailStreak: s.MinFailStreak,
	}
}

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

func (p AgentProfileInput) ToNex() nex.AgentProfile {
	return nex.AgentProfile{
		AgentID: strings.TrimSpace(p.AgentID), Role: strings.TrimSpace(p.Role), MicroRole: strings.TrimSpace(p.MicroRole),
		Subsystem: strings.TrimSpace(p.Subsystem), ModelFamily: strings.TrimSpace(p.ModelFamily), Shard: p.Shard,
		Tags: slices.Clone(p.Tags), FailStreak: p.FailStreak,
	}
}

type SteerRequest struct {
	SwarmID                string              `json:"swarm_id,omitempty"`
	CallerConvID           string              `json:"caller_conv_id,omitempty"`
	Action                 string              `json:"action,omitempty"`
	DirectiveID            string              `json:"directive_id,omitempty"`
	Layer                  *int                `json:"layer,omitempty"`
	Op                     string              `json:"op,omitempty"`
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

type ComposedSteerLayer struct {
	Layer         int    `json:"layer"`
	DirectiveID   string `json:"directive_id"`
	PayloadSHA256 string `json:"payload_sha256"`
	Priority      int    `json:"priority"`
	Content       string `json:"content"`
}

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

func buildConstitutionalL0(swarmID, goalPurpose, constraints, explicitL0 string) (string, string) {
	text := strings.TrimSpace(explicitL0)
	if text == "" {
		text = fmt.Sprintf("L0 CONSTITUTIONAL LOCK [swarm=%s]\nGoal: %s\nConstraints: %s\nInvariants: Cryptographic Separation of Duties, immutable L0 rules, verifiable SHA-256 artifacts.",
			strings.TrimSpace(swarmID), strings.TrimSpace(goalPurpose), strings.TrimSpace(constraints))
	}
	sum := sha256.Sum256([]byte(text))
	return text, hex.EncodeToString(sum[:])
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
		sel.Roles, sel.MicroRoles, sel.Subsystems = slices.Clone(sel.Roles), slices.Clone(sel.MicroRoles), slices.Clone(sel.Subsystems)
		sel.ModelFamilies, sel.Tags, sel.AgentIDs = slices.Clone(sel.ModelFamilies), slices.Clone(sel.Tags), slices.Clone(sel.AgentIDs)
		sel.Shards = slices.Clone(sel.Shards)
		cp.Signed.Directive.Selector = sel
		out[i] = cp
	}
	return out
}

func canIssueSteerDirective(role string) bool {
	r := strings.ToLower(strings.TrimSpace(role))
	return r == RoleCoordinator || r == RoleOperator
}

func (ls *liveSwarm) collectSteerAuthoritiesLocked() []nex.SteerAuthority {
	if ls == nil || ls.state == nil || ls.vault == nil {
		return nil
	}
	var out []nex.SteerAuthority
	seen := make(map[string]bool)
	add := func(name string) {
		if name != "" && !seen[name] {
			if pub, ok, err := ls.vault.PublicKey(name); err == nil && ok {
				seen[name] = true
				out = append(out, nex.SteerAuthority{Key: pub, MaxLayer: 5})
			}
		}
	}
	add(RoleCoordinator)
	for name, mem := range ls.state.Members {
		if mem != nil && mem.State != MemberStateKilled && canIssueSteerDirective(mem.Role) {
			add(name)
		}
	}
	return out
}

func buildMemberAgentProfile(mem *MemberRecord, override *AgentProfileInput) nex.AgentProfile {
	var p nex.AgentProfile
	if mem != nil {
		p = nex.AgentProfile{AgentID: mem.Name, Role: mem.Role, MicroRole: mem.Agent, ModelFamily: mem.ModelFamily, Tags: slices.Clone(mem.CapabilityTags), FailStreak: mem.EscalationRung}
	}
	if override != nil {
		ov := override.ToNex()
		p.AgentID, p.Role, p.MicroRole = cmp.Or(ov.AgentID, p.AgentID), cmp.Or(ov.Role, p.Role), cmp.Or(ov.MicroRole, p.MicroRole)
		p.Subsystem, p.ModelFamily = cmp.Or(ov.Subsystem, p.Subsystem), cmp.Or(ov.ModelFamily, p.ModelFamily)
		p.Shard, p.FailStreak = cmp.Or(ov.Shard, p.Shard), cmp.Or(ov.FailStreak, p.FailStreak)
		if len(ov.Tags) > 0 {
			p.Tags = ov.Tags
		}
	}
	return p
}

type cachedSteerStack struct {
	effHash, rendered string
	layers            []ComposedSteerLayer
}

type cachedSteerEpoch struct {
	swarmID, l0Hash                           string
	epoch, maxExpiredHeight, nextExpiryHeight uint64
	dirsFingerprint, authFingerprint          [32]byte
	verified                                  []nex.SteerDirective
	contentByKey                              map[string]string
	memberStacks                              map[string]cachedSteerStack
}

func (ce *cachedSteerEpoch) matches(swarmID string, epoch uint64, l0Hash string, dirsFP, authFP [32]byte, h uint64) bool {
	return ce != nil && ce.swarmID == swarmID && ce.epoch == epoch && ce.l0Hash == l0Hash &&
		ce.dirsFingerprint == dirsFP && ce.authFingerprint == authFP &&
		(ce.maxExpiredHeight == 0 || h > ce.maxExpiredHeight) && (ce.nextExpiryHeight == 0 || h <= ce.nextExpiryHeight)
}

var steerStackCache = struct {
	mu      sync.Mutex
	bySwarm map[*liveSwarm]*cachedSteerEpoch
}{bySwarm: make(map[*liveSwarm]*cachedSteerEpoch)}

type sha256FieldWriter struct {
	h   hash.Hash
	buf [8]byte
}

func (w *sha256FieldWriter) u64(v uint64) {
	binary.LittleEndian.PutUint64(w.buf[:], v)
	w.h.Write(w.buf[:])
}
func (w *sha256FieldWriter) bytes(b []byte) { w.u64(uint64(len(b))); w.h.Write(b) }
func (w *sha256FieldWriter) str(s string)   { w.u64(uint64(len(s))); w.h.Write([]byte(s)) }

func fingerprintSteerDirectives(dirs []PersistedSteerDirective, currentHeight uint64) (fp [32]byte, maxExpired, nextExpiry uint64) {
	if len(dirs) == 0 {
		return fp, 0, 0
	}
	w := &sha256FieldWriter{h: sha256.New()}
	w.u64(uint64(len(dirs)))
	for _, entry := range dirs {
		d := entry.Signed.Directive
		if exp := d.ExpiresHeight; exp > 0 {
			if exp < currentHeight {
				maxExpired = max(maxExpired, exp)
			} else if nextExpiry == 0 || exp < nextExpiry {
				nextExpiry = exp
			}
		}
		for _, s := range []string{d.DirectiveID, string(d.Op), d.PayloadSHA256, d.Reason, d.RatificationProtocolID, d.Issuer, entry.Content} {
			w.str(s)
		}
		for _, v := range []uint64{d.Epoch, uint64(d.Layer), uint64(d.Selector.MinFailStreak), uint64(d.Priority), uint64(d.TTLTurns), d.ExpiresHeight} {
			w.u64(v)
		}
		for _, xs := range [][]string{d.Selector.Roles, d.Selector.MicroRoles, d.Selector.Subsystems, d.Selector.ModelFamilies, d.Selector.Tags, d.Selector.AgentIDs} {
			w.u64(uint64(len(xs)))
			for _, s := range xs {
				w.str(s)
			}
		}
		w.u64(uint64(len(d.Selector.Shards)))
		for _, sh := range d.Selector.Shards {
			w.u64(uint64(sh))
		}
		w.bytes(entry.Signed.Signature)
	}
	copy(fp[:], w.h.Sum(nil))
	return fp, maxExpired, nextExpiry
}

func fingerprintSteerAuthoritiesLocked(ls *liveSwarm) (out [32]byte) {
	if ls == nil || ls.state == nil || ls.vault == nil {
		return out
	}
	var names []string
	for name, mem := range ls.state.Members {
		if mem != nil && mem.State != MemberStateKilled && canIssueSteerDirective(mem.Role) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	w := &sha256FieldWriter{h: sha256.New()}
	if pub, ok, err := ls.vault.PublicKey(RoleCoordinator); err == nil && ok {
		w.str(RoleCoordinator)
		w.str(pub.ID())
	}
	for _, name := range names {
		w.str(name)
		w.str(ls.state.Members[name].Role)
		if pub, ok, err := ls.vault.PublicKey(name); err == nil && ok {
			w.str(pub.ID())
		} else {
			w.str("")
		}
	}
	copy(out[:], w.h.Sum(nil))
	return out
}

func verifySteerDirectives(dirs []PersistedSteerDirective, authorities []nex.SteerAuthority, height uint64, each func(PersistedSteerDirective, error)) {
	for _, entry := range dirs {
		var payload []byte
		if entry.Signed.Directive.Op != nex.SteerRevoke {
			payload = []byte(entry.Content)
		}
		each(entry, nex.VerifySteerDirective(entry.Signed, authorities, height, payload))
	}
}

// composeVerifiedStackReadOnlyLocked composes and caches verified L0-L5 context stacks under ls.mu.RLock.
func (ls *liveSwarm) composeVerifiedStackReadOnlyLocked(l0Text, l0Hash string, profile nex.AgentProfile) (effHash string, layers []ComposedSteerLayer, rendered string) {
	if ls == nil || ls.state == nil {
		return "", nil, ""
	}
	curH, epoch := ls.state.Height, ls.state.SteeringEpoch
	dirsFP, maxExpH, nextExpH := fingerprintSteerDirectives(ls.state.SteeringDirectives, curH)
	authFP := fingerprintSteerAuthoritiesLocked(ls)
	profKey := strings.Join(append([]string{
		profile.AgentID, profile.Role, profile.MicroRole, profile.Subsystem, profile.ModelFamily,
		fmt.Sprintf("%d", profile.Shard), fmt.Sprintf("%d", profile.FailStreak),
	}, profile.Tags...), "\x00")

	var verified []nex.SteerDirective
	var contentByKey map[string]string
	var haveVerified bool
	steerStackCache.mu.Lock()
	if ce := steerStackCache.bySwarm[ls]; ce.matches(ls.swarmID, epoch, l0Hash, dirsFP, authFP, curH) {
		if stack, ok := ce.memberStacks[profKey]; ok {
			steerStackCache.mu.Unlock()
			return stack.effHash, slices.Clone(stack.layers), stack.rendered
		}
		verified, contentByKey, haveVerified = ce.verified, ce.contentByKey, true
	}
	steerStackCache.mu.Unlock()

	if !haveVerified {
		verified = make([]nex.SteerDirective, 0, len(ls.state.SteeringDirectives))
		contentByKey = make(map[string]string, len(ls.state.SteeringDirectives))
		verifySteerDirectives(ls.state.SteeringDirectives, ls.collectSteerAuthoritiesLocked(), curH, func(entry PersistedSteerDirective, err error) {
			if err != nil {
				return
			}
			d := entry.Signed.Directive
			verified = append(verified, d)
			if d.Op != nex.SteerRevoke {
				contentByKey[d.DirectiveID+"|"+d.PayloadSHA256] = entry.Content
			}
		})
	}

	rawLayers, effHash := nex.ComposeContextStack(l0Hash, verified, profile)
	out := make([]ComposedSteerLayer, 0, len(rawLayers))
	var b strings.Builder
	if len(rawLayers) > 0 {
		fmt.Fprintf(&b, "[Nectere Steering Context L0=%.12s eff=%.12s]\n", l0Hash, effHash)
	}
	for _, cl := range rawLayers {
		content := contentByKey[cl.DirectiveID+"|"+cl.PayloadSHA256]
		out = append(out, ComposedSteerLayer{Layer: cl.Layer, DirectiveID: cl.DirectiveID, PayloadSHA256: cl.PayloadSHA256, Priority: cl.Priority, Content: content})
		fmt.Fprintf(&b, "- [L%d pri=%d id=%s] %s\n", cl.Layer, cl.Priority, cl.DirectiveID, content)
	}
	rendered = strings.TrimRight(b.String(), "\n")

	steerStackCache.mu.Lock()
	if len(steerStackCache.bySwarm) >= maxCachedSteerSwarms {
		clear(steerStackCache.bySwarm)
	}
	ce := steerStackCache.bySwarm[ls]
	if !ce.matches(ls.swarmID, epoch, l0Hash, dirsFP, authFP, curH) {
		ce = &cachedSteerEpoch{
			swarmID: ls.swarmID, epoch: epoch, l0Hash: l0Hash, dirsFingerprint: dirsFP, authFingerprint: authFP,
			maxExpiredHeight: maxExpH, nextExpiryHeight: nextExpH, verified: verified, contentByKey: contentByKey,
			memberStacks: make(map[string]cachedSteerStack, 8),
		}
		steerStackCache.bySwarm[ls] = ce
	}
	if len(ce.memberStacks) >= 128 {
		clear(ce.memberStacks)
	}
	ce.memberStacks[profKey] = cachedSteerStack{effHash: effHash, layers: slices.Clone(out), rendered: rendered}
	steerStackCache.mu.Unlock()
	return effHash, out, rendered
}

func (ls *liveSwarm) applySignedSteerLocked(req SteerRequest, action, callerName, callerRole, l0Hash string, now time.Time) (*SteerResult, error) {
	if !canIssueSteerDirective(callerRole) {
		return nil, fmt.Errorf("%w: caller @%s (role=%s) is not an authorized steering authority", nex.ErrSteerUnauthorized, callerName, callerRole)
	}
	var layer int
	var op, dirID, content, payloadSHA string
	var payloadBytes []byte
	nextEpoch := ls.state.SteeringEpoch + 1

	if action == "set" {
		if req.Layer == nil {
			return nil, fmt.Errorf("%w: layer (1..5) is required for nex_steer set", nex.ErrSteerDirective)
		}
		if layer = *req.Layer; layer == 0 {
			return nil, fmt.Errorf("%w: Layer 0 constitutional rules are immutable", nex.ErrConstitutionalLock)
		}
		op = cmp.Or(strings.ToLower(strings.TrimSpace(req.Op)), nex.SteerAppend)
		if op != nex.SteerAppend && op != nex.SteerReplace {
			return nil, fmt.Errorf("%w: op for set must be %q or %q (got %q)", nex.ErrSteerDirective, nex.SteerAppend, nex.SteerReplace, op)
		}
		if strings.TrimSpace(req.Content) == "" {
			return nil, fmt.Errorf("%w: content is required for nex_steer set", nex.ErrSteerPayload)
		}
		dirID = cmp.Or(sanitizeName(req.DirectiveID), fmt.Sprintf("steer-l%d-e%d", layer, nextEpoch))
		content, payloadBytes = req.Content, []byte(req.Content)
		sum := sha256.Sum256(payloadBytes)
		payloadSHA = hex.EncodeToString(sum[:])
	} else {
		op, dirID = nex.SteerRevoke, sanitizeName(req.DirectiveID)
		if dirID == "" {
			return nil, fmt.Errorf("%w: directive_id is required for nex_steer revoke", nex.ErrSteerDirective)
		}
		if req.Layer != nil {
			layer = *req.Layer
		} else {
			for i := len(ls.state.SteeringDirectives) - 1; i >= 0; i-- {
				if d := ls.state.SteeringDirectives[i].Signed.Directive; d.DirectiveID == dirID && d.Layer > 0 {
					layer = d.Layer
					break
				}
			}
		}
		if layer == 0 {
			return nil, fmt.Errorf("%w: layer (1..5) could not be inferred for directive_id %q", nex.ErrSteerDirective, dirID)
		}
	}

	signerID, _, ok, idErr := ls.vault.Identity(callerName)
	if (idErr != nil || !ok) && callerRole == RoleCoordinator {
		signerID, _, ok, idErr = ls.vault.Identity(RoleCoordinator)
	}
	if idErr != nil || !ok {
		return nil, fmt.Errorf("%w: signing identity missing for @%s", nex.ErrSteerUnauthorized, callerName)
	}
	var sel nex.SteerSelector
	if req.Selector != nil {
		sel = req.Selector.ToNex()
	}
	d := nex.SteerDirective{
		DirectiveID: dirID, Epoch: nextEpoch, Layer: layer, Op: op, Selector: sel,
		Reason: strings.TrimSpace(req.Reason), RatificationProtocolID: strings.TrimSpace(req.RatificationProtocolID),
	}
	if action == "set" {
		d.Priority, d.PayloadSHA256, d.TTLTurns, d.ExpiresHeight = req.Priority, payloadSHA, req.TTLTurns, req.ExpiresHeight
	}
	signed, err := nex.SignSteerDirective(signerID, d)
	if err != nil {
		return nil, err
	}
	if err := nex.VerifySteerDirective(signed, ls.collectSteerAuthoritiesLocked(), ls.state.Height, payloadBytes); err != nil {
		return nil, err
	}
	persisted := PersistedSteerDirective{Signed: signed, Content: content, Author: callerName, CreatedAt: now}
	ls.state.SteeringDirectives = append(ls.state.SteeringDirectives, persisted)
	ls.state.SteeringEpoch, ls.state.UpdatedAt = nextEpoch, now
	boardText := fmt.Sprintf("Revoked steering directive `%s` (L%d epoch=%d)", dirID, layer, nextEpoch)
	if action == "set" {
		boardText = fmt.Sprintf("Signed steering directive `%s` (L%d op=%s epoch=%d pri=%d): %s", dirID, layer, op, nextEpoch, req.Priority, truncateText(content, 140))
	} else if r := strings.TrimSpace(req.Reason); r != "" {
		boardText += " — " + r
	}
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind: BoardKindCommitment, Action: "steer_" + action, Author: callerName, Digest: payloadSHA, Text: boardText,
		Meta: map[string]string{"directive_id": dirID, "layer": fmt.Sprintf("%d", layer), "epoch": fmt.Sprintf("%d", nextEpoch)},
	})
	ls.dirtySet.MarkMeta()
	if fErr := ls.flushDirtyLocked(); fErr != nil {
		return nil, fErr
	}
	return &SteerResult{Action: action, SwarmID: ls.swarmID, ConstitutionalL0Hash: l0Hash, SteeringEpoch: nextEpoch, Directive: &persisted}, nil
}

func (ls *liveSwarm) buildComposedSteerResultLocked(l0Text, l0Hash string, profile nex.AgentProfile) *SteerResult {
	effHash, layers, rendered := ls.composeVerifiedStackReadOnlyLocked(l0Text, l0Hash, profile)
	profile.Tags = slices.Clone(profile.Tags)
	return &SteerResult{
		Action: "compose", SwarmID: ls.swarmID, ConstitutionalL0Hash: l0Hash, ConstitutionalL0: l0Text,
		SteeringEpoch: ls.state.SteeringEpoch, Profile: &profile, Layers: layers, EffectiveContextHash: effHash, RenderedContext: rendered,
	}
}

func (m *Manager) Steer(req SteerRequest) (*SteerResult, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	action := cmp.Or(strings.ToLower(strings.TrimSpace(req.Action)), "list")
	if action != "set" && action != "revoke" && action != "compose" && action != "list" {
		return nil, fmt.Errorf("unsupported nex_steer action %q (want set, revoke, compose, or list)", req.Action)
	}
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
	if ls.state.ConstitutionalL0Hash == "" || ls.state.ConstitutionalL0 == "" {
		ls.state.ConstitutionalL0, ls.state.ConstitutionalL0Hash = buildConstitutionalL0(ls.state.SwarmID, ls.state.GoalPurpose, ls.state.Constraints, ls.state.ConstitutionalL0)
	}
	l0Text, l0Hash := ls.state.ConstitutionalL0, ls.state.ConstitutionalL0Hash

	switch action {
	case "set", "revoke":
		return ls.applySignedSteerLocked(req, action, callerName, callerRole, l0Hash, now)
	case "compose":
		targetName := cmp.Or(normalizeMemberName(req.Member), func() string {
			if req.Profile == nil {
				return callerName
			}
			return ""
		}())
		return ls.buildComposedSteerResultLocked(l0Text, l0Hash, buildMemberAgentProfile(ls.state.Members[targetName], req.Profile)), nil
	default:
		entries := make([]SteerDirectiveStatusEntry, 0, len(ls.state.SteeringDirectives))
		verifySteerDirectives(ls.state.SteeringDirectives, ls.collectSteerAuthoritiesLocked(), ls.state.Height, func(p PersistedSteerDirective, vErr error) {
			d := p.Signed.Directive
			item := SteerDirectiveStatusEntry{
				DirectiveID: d.DirectiveID, Epoch: d.Epoch, Layer: d.Layer, Op: d.Op, Priority: d.Priority,
				PayloadSHA256: d.PayloadSHA256, Issuer: d.Issuer, Author: p.Author, Reason: d.Reason,
				ExpiresHeight: d.ExpiresHeight, Verified: vErr == nil, Content: p.Content,
			}
			if vErr != nil {
				item.VerifyError = vErr.Error()
			}
			entries = append(entries, item)
		})
		return &SteerResult{
			Action: "list", SwarmID: ls.swarmID, ConstitutionalL0Hash: l0Hash,
			ConstitutionalL0: l0Text, SteeringEpoch: ls.state.SteeringEpoch, Directives: entries,
		}, nil
	}
}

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
	l0Text, l0Hash := ls.state.ConstitutionalL0, ls.state.ConstitutionalL0Hash
	if l0Hash == "" {
		l0Text, l0Hash = buildConstitutionalL0(ls.state.SwarmID, ls.state.GoalPurpose, ls.state.Constraints, l0Text)
	}
	return ls.buildComposedSteerResultLocked(l0Text, l0Hash, buildMemberAgentProfile(mem, nil)), nil
}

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
	if res, err := m.ComposeMemberContextStack(swarmID, memberName); err == nil && res != nil && len(res.Layers) > 0 {
		return res.RenderedContext
	}
	return ""
}

// --- NX-5: Kernel-Enforced Attenuated SubLease Helpers ---

func cloneNexParentLeaseRef(in *nex.ParentLeaseRef) *nex.ParentLeaseRef {
	if in == nil {
		return nil
	}
	cp := *in
	cp.AncestorWorkers, cp.AncestorWitnesses = slices.Clone(in.AncestorWorkers), slices.Clone(in.AncestorWitnesses)
	return &cp
}

func cloneNexAttenuatedEnvelope(in *nex.AttenuatedEnvelope) *nex.AttenuatedEnvelope {
	if in == nil {
		return nil
	}
	cp := *in
	cp.PathPrefixes, cp.ParentPathPrefixes = slices.Clone(in.PathPrefixes), slices.Clone(in.ParentPathPrefixes)
	return &cp
}

func cloneNexTaskLease(in *nex.TaskLease) *nex.TaskLease {
	if in == nil {
		return nil
	}
	cp := *in
	cp.ParentLease, cp.Envelope = cloneNexParentLeaseRef(in.ParentLease), cloneNexAttenuatedEnvelope(in.Envelope)
	return &cp
}

func canonicalSubLeasePaths(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	sanitized, err := SanitizePathList(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", nex.ErrSubLease, err)
	}
	var out []string
	for _, p := range sanitized {
		c, cErr := nex.CanonicalSubLeasePath(p)
		if cErr != nil {
			return nil, cErr
		}
		if !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	return out, nil
}

func effectiveBudgetUnitsForEnvelope(b *TreeBudget) uint64 {
	if b == nil {
		return 0
	}
	return cmp.Or(b.OptionalCapTokens, b.MaxTokens, b.OptionalCapUnits, b.MaxWeightedUnits)
}

func deriveChildSubLeaseContext(parentLease nex.TaskLease, parentWitnessPubIDs, childPathsRaw []string, childBudget TreeBudget, childPolicy RecursionPolicy) (*nex.ParentLeaseRef, *nex.AttenuatedEnvelope, error) {
	var validWitnesses []string
	for _, w := range parentWitnessPubIDs {
		w = strings.TrimSpace(w)
		if b, err := hex.DecodeString(w); len(w) == 64 && err == nil && len(b) == 32 && hex.EncodeToString(b) == w && !slices.Contains(validWitnesses, w) {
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
	parentEnv := cloneNexAttenuatedEnvelope(parentLease.Envelope)
	if len(childPaths) == 0 && parentEnv != nil && len(parentEnv.PathPrefixes) > 0 {
		childPaths = slices.Clone(parentEnv.PathPrefixes)
	}
	childMaxBudget := effectiveBudgetUnitsForEnvelope(&childBudget)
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

func buildTaskSubLeaseForClaim(st *SwarmSnapshot, rec *TaskRecord) (*nex.ParentLeaseRef, *nex.AttenuatedEnvelope, error) {
	if st == nil || rec == nil {
		return nil, nil, nil
	}
	pol := effectiveRecursionPolicy(st.Recursion)
	var linePathEnv []string
	var parentRef *nex.ParentLeaseRef
	var env *nex.AttenuatedEnvelope
	hasParent := st.Lineage != nil && st.Lineage.ParentLease != nil
	if st.Lineage != nil {
		linePathEnv = st.Lineage.PathEnvelope
		if hasParent {
			parentRef, env = cloneNexParentLeaseRef(st.Lineage.ParentLease), cloneNexAttenuatedEnvelope(st.Lineage.SubLeaseEnvelope)
		}
	}
	if env == nil {
		fallback := rec.OwnedPaths
		if len(fallback) == 0 {
			fallback = linePathEnv
		}
		paths, err := canonicalSubLeasePaths(fallback)
		if err != nil {
			return nil, nil, err
		}
		env = &nex.AttenuatedEnvelope{PathPrefixes: paths, MaxBudgetUnits: effectiveBudgetUnitsForEnvelope(st.Budget), MaxDepth: pol.MaxDepth}
		if hasParent {
			env.CurrentDepth, env.ParentMaxDepth = max(1, st.Lineage.Depth), pol.MaxDepth
		}
	} else if len(rec.OwnedPaths) > 0 {
		taskPaths, err := canonicalSubLeasePaths(rec.OwnedPaths)
		if err != nil {
			return nil, nil, err
		}
		if len(env.PathPrefixes) > 0 {
			for _, tp := range taskPaths {
				if !slices.ContainsFunc(env.PathPrefixes, func(ep string) bool { return nex.SubLeasePathContained(tp, ep) }) {
					return nil, nil, fmt.Errorf("%w: task %q owned_path %q escapes child swarm sublease path_prefixes %v",
						nex.ErrSubLease, rec.Name, tp, env.PathPrefixes)
				}
			}
		}
		if len(taskPaths) > 0 {
			env.PathPrefixes = taskPaths
		}
	}
	if err := nex.ValidateAttenuatedEnvelope(env, hasParent); err != nil {
		return nil, nil, err
	}
	return parentRef, env, nil
}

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
		now = time.Now().UTC()
		if ls.mgr != nil {
			now = ls.mgr.nowForLineage().UTC()
		}
	}
	return now.Sub(readySince) >= time.Duration(ls.state.AllowPrefixStealAfterSec)*time.Second
}
