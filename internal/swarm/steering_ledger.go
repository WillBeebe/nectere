package swarm

import (
	"cmp"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lineage"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/chargeledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

const subleaseDeciderVaultKey = "_sublease_decider"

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

type budgetLedgerSigner struct{ key ed25519.PrivateKey }

func (s budgetLedgerSigner) Transfer(l *chargeledger.ScopeLedger, from, to string, amount uint64) (chargeledger.SignedScopeReceipt, error) {
	return l.Transfer(from, to, amount, s.key)
}
func (s budgetLedgerSigner) Reclaim(l *chargeledger.ScopeLedger, from, to string, amount uint64) (chargeledger.SignedScopeReceipt, error) {
	return l.Reclaim(from, to, amount, s.key)
}
func (s budgetLedgerSigner) ReclaimAll(l *chargeledger.ScopeLedger, from, to string) (chargeledger.SignedScopeReceipt, error) {
	return l.ReclaimAll(from, to, s.key)
}
func (t *rootTreeTracker) AllocateChildBudget(parent, child string, amount uint64, key ed25519.PrivateKey) (*chargeledger.SignedScopeReceipt, error) {
	if t == nil {
		return nil, nil
	}
	return t.RootResources.AllocateChildBudget(parent, child, amount, budgetLedgerSigner{key})
}
func (t *rootTreeTracker) ReclaimChildBudget(child, target string, key ed25519.PrivateKey) (*chargeledger.SignedScopeReceipt, error) {
	if t == nil {
		return nil, nil
	}
	return t.RootResources.ReclaimChildBudget(child, target, budgetLedgerSigner{key})
}
func (t *rootTreeTracker) execBudgetTransferLocked(action, from, to string, amount uint64, key ed25519.PrivateKey, pub ed25519.PublicKey) (*chargeledger.SignedScopeReceipt, chargeledger.ScopeSnapshot, uint64, []chargeledger.SignedScopeReceipt, error) {
	return t.ExecuteBudgetTransfer(action, from, to, amount, budgetLedgerSigner{key}, pub)
}

func canOperateBudgetTransfer(role string) bool {
	result, err := SwarmAuthorityBudgetTransfer(SwarmAuthorityBudgetTransferInput{Role: faritext.Keyword(role)})
	return err == nil && result.Allowed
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
		if tls.aggregate.Hydrated() {
			receipt := lifecycle.BudgetReceipt{Seq: snap.Seq, Head: receiptHeadHex, StateRoot: stateRootHex}
			if targetID == rootID {
				receipt.Allocated = &childTotal
			} else if acct, ok := snap.Scopes[targetID]; ok {
				cap := acct.Available + acct.Reserved + acct.Spent
				receipt.Allocated, receipt.Cap = &acct.Available, &cap
			}
			if tls.aggregate.RecordBudgetReceipt(receipt, now) {
				tls.dirtySet.MarkMeta()
				_ = tls.flushDirtyLocked()
			}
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
	if ls.aggregate.Hydrated() && ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().RootSwarmID != "" {
		rootID = ls.aggregate.Lineage().RootSwarmID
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
		_, _ = m.appendBoardLocked(authLS, BoardEntry{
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
		if ancLS.aggregate.Hydrated() {
			for _, mem := range ancLS.aggregate.Members() {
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
		if mem := ls.aggregate.Member(member); mem != nil {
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

type PersistedSteerDirective = model.PersistedSteerDirective

type SteerSelectorInput = collaboration.SteerSelectorInput

type AgentProfileInput = collaboration.AgentProfileInput

type SteerRequest = collaboration.SteerRequest

type ComposedSteerLayer = collaboration.ComposedSteerLayer

type SteerDirectiveStatusEntry = collaboration.SteerDirectiveStatusEntry

type SteerResult = collaboration.SteerResult

func buildConstitutionalL0(swarmID, goalPurpose, constraints, explicitL0 string) (string, string) {
	return collaboration.BuildConstitutionalL0(swarmID, goalPurpose, constraints, explicitL0)
}

func clonePersistedSteerDirectives(in []PersistedSteerDirective) []PersistedSteerDirective {
	return model.ClonePersistedSteerDirectives(in)
}

func canIssueSteerDirective(mem *MemberRecord) bool {
	return collaboration.CanIssueSteerDirective(mem)
}

func (ls *liveSwarm) collectSteerAuthoritiesLocked() []nex.SteerAuthority {
	if ls == nil || !ls.aggregate.Hydrated() || ls.vault == nil {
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
	for name, mem := range ls.aggregate.Members() {
		if canIssueSteerDirective(mem) {
			add(name)
		}
	}
	return out
}

func (ls *liveSwarm) coordinatorSteerIssuerIDLocked() string {
	if ls == nil || ls.vault == nil {
		return ""
	}
	if pub, ok, err := ls.vault.PublicKey(RoleCoordinator); err == nil && ok {
		return pub.ID()
	}
	return ""
}

func buildMemberAgentProfile(mem *MemberRecord, override *AgentProfileInput) nex.AgentProfile {
	return collaboration.BuildMemberAgentProfile(mem, override)
}

func fingerprintSteerAuthoritiesLocked(ls *liveSwarm) (out [32]byte) {
	if ls == nil || !ls.aggregate.Hydrated() || ls.vault == nil {
		return out
	}
	var names []string
	for name, mem := range ls.aggregate.Members() {
		if canIssueSteerDirective(mem) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	var fields []string
	if pub, ok, err := ls.vault.PublicKey(RoleCoordinator); err == nil && ok {
		fields = append(fields, RoleCoordinator)
		fields = append(fields, pub.ID())
	}
	for _, name := range names {
		mem := ls.aggregate.Member(name)
		fields = append(fields, name)
		fields = append(fields, mem.Role)
		fields = append(fields, fmt.Sprintf("%d", len(mem.Permissions)))
		fields = append(fields, mem.Permissions...)
		if pub, ok, err := ls.vault.PublicKey(name); err == nil && ok {
			fields = append(fields, pub.ID())
		} else {
			fields = append(fields, "")
		}
	}
	out = collaboration.FingerprintFields(fields...)
	return out
}

func verifySteerDirectives(dirs []PersistedSteerDirective, authorities []nex.SteerAuthority, coordIssuerID string, height uint64, each func(PersistedSteerDirective, error)) {
	collaboration.VerifySteerDirectivesWithCoordinator(dirs, authorities, coordIssuerID, height, each)
}

type (
	SteerShadowedDirective = collaboration.SteerShadowedDirective
	SteerLayerBudgetStats  = collaboration.SteerLayerBudgetStats
	SteerTelemetry         = collaboration.SteerTelemetry
	SteeringComposeReport  = collaboration.SteeringComposeReport
)

// composeVerifiedStackReadOnlyLocked composes and caches verified L0-L5 context stacks under ls.mu.RLock.
var sharedSteeringComposer = collaboration.NewSteeringComposer()

func (ls *liveSwarm) composeVerifiedStackReadOnlyLocked(l0Text, l0Hash string, profile nex.AgentProfile) (string, []ComposedSteerLayer, string) {
	rep := ls.composeVerifiedStackReportReadOnlyLocked(l0Text, l0Hash, profile)
	return rep.EffHash, rep.Layers, rep.Rendered
}

func (ls *liveSwarm) composeVerifiedStackReportReadOnlyLocked(l0Text, l0Hash string, profile nex.AgentProfile) SteeringComposeReport {
	if ls == nil || !ls.aggregate.Hydrated() {
		return SteeringComposeReport{}
	}
	dirs := ls.aggregate.SteeringDirectives()
	var filteredL12 []SteerShadowedDirective
	if coordID := ls.coordinatorSteerIssuerIDLocked(); coordID != "" && len(dirs) > 0 {
		filtered := make([]PersistedSteerDirective, 0, len(dirs))
		for _, entry := range dirs {
			d := entry.Signed.Directive
			if d.Issuer != coordID && (d.Layer < 3 || d.Layer > 5) {
				if d.Op != nex.SteerRevoke && d.Selector.Matches(profile) {
					filteredL12 = append(filteredL12, SteerShadowedDirective{
						DirectiveID:  d.DirectiveID,
						Layer:        d.Layer,
						Op:           d.Op,
						Priority:     d.Priority,
						HighPriority: d.Priority >= 100,
						Reason:       "non_coordinator_protected_layer",
					})
				}
				continue
			}
			filtered = append(filtered, entry)
		}
		dirs = filtered
	}
	rep := sharedSteeringComposer.ComposeReport(collaboration.SteeringFacts{SwarmID: ls.swarmID, Height: ls.aggregate.Height(), Epoch: ls.aggregate.SteeringEpoch(), Directives: dirs, Authorities: ls.collectSteerAuthoritiesLocked(), AuthorityFingerprint: fingerprintSteerAuthoritiesLocked(ls)}, l0Text, l0Hash, profile)
	if len(filteredL12) > 0 && rep.Telemetry != nil {
		for _, sw := range filteredL12 {
			rep.Telemetry.ShadowedDirectives = append(rep.Telemetry.ShadowedDirectives, sw)
			rep.Telemetry.ShadowedCount++
			if sw.HighPriority {
				rep.Telemetry.HighPriorityShadowed++
			}
			rep.Warnings = append(rep.Warnings, collaboration.FormatSteerTelemetryWarning(sw))
		}
	}
	return rep
}

func syntheticSteerProfileForSelector(sel nex.SteerSelector) nex.AgentProfile {
	p := nex.AgentProfile{FailStreak: sel.MinFailStreak}
	if len(sel.AgentIDs) > 0 {
		p.AgentID = sel.AgentIDs[0]
	}
	if len(sel.Roles) > 0 {
		p.Role = sel.Roles[0]
	} else {
		p.Role = RoleWorker
	}
	if len(sel.MicroRoles) > 0 {
		p.MicroRole = sel.MicroRoles[0]
	}
	if len(sel.Subsystems) > 0 {
		p.Subsystem = sel.Subsystems[0]
	}
	if len(sel.ModelFamilies) > 0 {
		p.ModelFamily = sel.ModelFamilies[0]
	}
	if len(sel.Shards) > 0 {
		p.Shard = sel.Shards[0]
	}
	if len(sel.Tags) > 0 {
		p.Tags = slices.Clone(sel.Tags)
	}
	return p
}

func (ls *liveSwarm) evaluateSteerSetReportLocked(l0Text, l0Hash string, req SteerRequest, d nex.SteerDirective) SteeringComposeReport {
	var profiles []nex.AgentProfile
	if norm := normalizeMemberName(req.Member); norm != "" || req.Profile != nil {
		profiles = append(profiles, buildMemberAgentProfile(ls.aggregate.Member(norm), req.Profile))
	} else {
		var matching []*MemberRecord
		for _, mem := range ls.aggregate.Members() {
			if mem == nil || mem.State == MemberStateKilled {
				continue
			}
			prof := buildMemberAgentProfile(mem, nil)
			if d.Selector.Matches(prof) {
				matching = append(matching, mem)
			}
		}
		slices.SortFunc(matching, func(a, b *MemberRecord) int {
			return strings.Compare(a.Name, b.Name)
		})
		for _, mem := range matching {
			profiles = append(profiles, buildMemberAgentProfile(mem, nil))
		}
		if len(profiles) == 0 {
			profiles = append(profiles, syntheticSteerProfileForSelector(d.Selector))
		}
	}

	var primary SteeringComposeReport
	seenShadow := make(map[string]bool)
	seenWarn := make(map[string]bool)
	var allShadowed []SteerShadowedDirective
	var mergedWarnings []string
	var maxRenderedBytes, softByteBudget, batchInputCap int
	var totalPersisted, activeDirectives, expiredDirectives int
	composedIDs := make(map[string]bool)
	matchedIDs := make(map[string]bool)
	var layerComposedMax, layerBytesMax, layerMaxPri, layerShadowedCount [6]int

	for i, prof := range profiles {
		rep := ls.composeVerifiedStackReportReadOnlyLocked(l0Text, l0Hash, prof)
		if i == 0 {
			primary = rep
		}
		for _, cl := range rep.Layers {
			composedIDs[cl.DirectiveID] = true
			matchedIDs[cl.DirectiveID] = true
		}
		if rep.Telemetry != nil {
			tel := rep.Telemetry
			if tel.TotalPersistedDirectives > totalPersisted {
				totalPersisted = tel.TotalPersistedDirectives
			}
			if tel.ActiveDirectives > activeDirectives {
				activeDirectives = tel.ActiveDirectives
			}
			if tel.ExpiredDirectives > expiredDirectives {
				expiredDirectives = tel.ExpiredDirectives
			}
			if tel.SoftByteBudget > 0 {
				softByteBudget = tel.SoftByteBudget
			}
			if tel.BatchInputCap > 0 {
				batchInputCap = tel.BatchInputCap
			}
			if tel.RenderedBytes > maxRenderedBytes {
				maxRenderedBytes = tel.RenderedBytes
			}
			for _, st := range tel.LayerStats {
				if st.Layer < 1 || st.Layer > 5 {
					continue
				}
				if st.DirectiveCount > layerComposedMax[st.Layer] {
					layerComposedMax[st.Layer] = st.DirectiveCount
				}
				if st.Bytes > layerBytesMax[st.Layer] {
					layerBytesMax[st.Layer] = st.Bytes
				}
				if st.MaxPriority > layerMaxPri[st.Layer] {
					layerMaxPri[st.Layer] = st.MaxPriority
				}
			}
			for _, sw := range tel.ShadowedDirectives {
				matchedIDs[sw.DirectiveID] = true
				k := fmt.Sprintf("%d|%s|%s|%s", sw.Layer, sw.DirectiveID, sw.Reason, sw.ShadowedByDirectiveID)
				if !seenShadow[k] {
					seenShadow[k] = true
					allShadowed = append(allShadowed, sw)
					if sw.Layer >= 1 && sw.Layer <= 5 {
						layerShadowedCount[sw.Layer]++
					}
				}
			}
		}
		for _, w := range rep.Warnings {
			if !seenWarn[w] {
				seenWarn[w] = true
				mergedWarnings = append(mergedWarnings, w)
			}
		}
	}

	slices.SortFunc(allShadowed, func(a, b SteerShadowedDirective) int {
		if a.Layer != b.Layer {
			if a.Layer < b.Layer {
				return -1
			}
			return 1
		}
		if a.Priority != b.Priority {
			if a.Priority > b.Priority {
				return -1
			}
			return 1
		}
		return strings.Compare(a.DirectiveID, b.DirectiveID)
	})
	highPriShadowed := 0
	for _, sw := range allShadowed {
		if sw.HighPriority {
			highPriShadowed++
		}
	}
	layerStats := make([]SteerLayerBudgetStats, 0, 5)
	for layer := 1; layer <= 5; layer++ {
		if layerComposedMax[layer] == 0 && layerShadowedCount[layer] == 0 {
			continue
		}
		layerStats = append(layerStats, SteerLayerBudgetStats{
			Layer:          layer,
			DirectiveCount: layerComposedMax[layer],
			ShadowedCount:  layerShadowedCount[layer],
			Bytes:          layerBytesMax[layer],
			MaxPriority:    layerMaxPri[layer],
		})
	}
	if softByteBudget <= 0 {
		softByteBudget = collaboration.DefaultSteeringSoftBudgetBytes
	}
	overBudget := maxRenderedBytes > softByteBudget
	// Keep composed/matched counts consistent even when multiple distinct
	// member profiles see different slices of active directives.
	matchedCount := len(matchedIDs)
	composedCount := len(composedIDs)
	if len(profiles) == 1 && primary.Telemetry != nil {
		matchedCount = primary.Telemetry.MatchedDirectives
		composedCount = primary.Telemetry.ComposedDirectives
	}
	primary.Telemetry = &SteerTelemetry{
		TotalPersistedDirectives: totalPersisted,
		ActiveDirectives:         activeDirectives,
		MatchedDirectives:        matchedCount,
		ComposedDirectives:       composedCount,
		ShadowedCount:            len(allShadowed),
		HighPriorityShadowed:     highPriShadowed,
		ExpiredDirectives:        expiredDirectives,
		RenderedBytes:            maxRenderedBytes,
		SoftByteBudget:           softByteBudget,
		OverByteBudget:           overBudget,
		BatchInputCap:            batchInputCap,
		LayerStats:               layerStats,
		ShadowedDirectives:       allShadowed,
	}
	primary.Warnings = mergedWarnings
	return primary
}

func (m *Manager) applySignedSteerLocked(ls *liveSwarm, req SteerRequest, action, callerName, callerRole, l0Hash string, now time.Time) (*SteerResult, error) {
	prepared, err := collaboration.PrepareMemberSteer(req, action, ls.aggregate.Member(callerName), callerName, callerRole, ls.aggregate.SteeringEpoch(), ls.aggregate.SteeringDirectives())
	if err != nil {
		return nil, err
	}
	signed, err := ls.vault.SignSteeringDirective(callerName, callerRole == RoleCoordinator, prepared.Directive)
	if err != nil {
		return nil, err
	}
	applied, err := collaboration.ApplySteer(ls.aggregate.Metadata(), prepared, signed, ls.collectSteerAuthoritiesLocked(), callerName, now)
	if err != nil {
		return nil, err
	}
	if err := ls.aggregate.AppendVerifiedDirective(prepared.ExpectedEpoch, *applied); err != nil {
		return nil, err
	}
	persisted := *applied
	layer, op, dirID, content, payloadSHA, nextEpoch := prepared.Directive.Layer, prepared.Directive.Op, prepared.Directive.DirectiveID, prepared.Content, prepared.Directive.PayloadSHA256, prepared.Directive.Epoch

	boardText := fmt.Sprintf("Revoked steering directive `%s` (L%d epoch=%d)", dirID, layer, nextEpoch)
	if action == "set" {
		boardText = fmt.Sprintf("Signed steering directive `%s` (L%d op=%s epoch=%d pri=%d): %s", dirID, layer, op, nextEpoch, req.Priority, truncateText(content, 140))
	} else if r := strings.TrimSpace(req.Reason); r != "" {
		boardText += " — " + r
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind: BoardKindCommitment, Action: "steer_" + action, Author: callerName, Digest: payloadSHA, Text: boardText,
		Meta: map[string]string{"directive_id": dirID, "layer": fmt.Sprintf("%d", layer), "epoch": fmt.Sprintf("%d", nextEpoch)},
	})
	ls.dirtySet.MarkMeta()
	if fErr := ls.flushDirtyLocked(); fErr != nil {
		return nil, fErr
	}
	outRes := &SteerResult{Action: action, SwarmID: ls.swarmID, ConstitutionalL0Hash: l0Hash, SteeringEpoch: nextEpoch, Directive: &persisted}
	if action == "set" {
		l0Text := ls.aggregate.ConstitutionalL0()
		rep := ls.evaluateSteerSetReportLocked(l0Text, l0Hash, req, prepared.Directive)
		outRes.Layers = rep.Layers
		outRes.EffectiveContextHash = rep.EffHash
		outRes.Telemetry = rep.Telemetry
		outRes.Warnings = rep.Warnings
	}
	return outRes, nil
}

func (ls *liveSwarm) buildComposedSteerResultLocked(l0Text, l0Hash string, profile nex.AgentProfile) *SteerResult {
	rep := ls.composeVerifiedStackReportReadOnlyLocked(l0Text, l0Hash, profile)
	profile.Tags = slices.Clone(profile.Tags)
	return &SteerResult{
		Action: "compose", SwarmID: ls.swarmID, ConstitutionalL0Hash: l0Hash, ConstitutionalL0: l0Text,
		SteeringEpoch: ls.aggregate.SteeringEpoch(), Profile: &profile, Layers: rep.Layers, EffectiveContextHash: rep.EffHash, RenderedContext: rep.Rendered,
		Telemetry: rep.Telemetry, Warnings: rep.Warnings,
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
	if ls.aggregate.ConstitutionalL0Hash() == "" || ls.aggregate.ConstitutionalL0() == "" {
		ls.aggregate.InitializeConstitution(buildConstitutionalL0(ls.aggregate.SwarmID(), ls.aggregate.GoalPurpose(), ls.aggregate.Constraints(), ls.aggregate.ConstitutionalL0()))
	}
	l0Text, l0Hash := ls.aggregate.ConstitutionalL0(), ls.aggregate.ConstitutionalL0Hash()

	switch action {
	case "set", "revoke":
		return m.applySignedSteerLocked(ls, req, action, callerName, callerRole, l0Hash, now)
	case "compose":
		targetName := cmp.Or(normalizeMemberName(req.Member), func() string {
			if req.Profile == nil {
				return callerName
			}
			return ""
		}())
		return ls.buildComposedSteerResultLocked(l0Text, l0Hash, buildMemberAgentProfile(ls.aggregate.Member(targetName), req.Profile)), nil
	default:
		entries := make([]SteerDirectiveStatusEntry, 0, len(ls.aggregate.SteeringDirectives()))
		verifySteerDirectives(ls.aggregate.SteeringDirectives(), ls.collectSteerAuthoritiesLocked(), ls.coordinatorSteerIssuerIDLocked(), ls.aggregate.Height(), func(p PersistedSteerDirective, vErr error) {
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
			ConstitutionalL0: l0Text, SteeringEpoch: ls.aggregate.SteeringEpoch(), Directives: entries,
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
	if !ls.aggregate.Hydrated() {
		return nil, fmt.Errorf("swarm %q has nil state", swarmID)
	}
	mem := ls.aggregate.Member(normalizeMemberName(memberName))
	if mem == nil {
		return nil, fmt.Errorf("member @%s not found in swarm %q", memberName, swarmID)
	}
	l0Text, l0Hash := ls.aggregate.ConstitutionalL0(), ls.aggregate.ConstitutionalL0Hash()
	if l0Hash == "" {
		l0Text, l0Hash = buildConstitutionalL0(ls.aggregate.SwarmID(), ls.aggregate.GoalPurpose(), ls.aggregate.Constraints(), l0Text)
	}
	return ls.buildComposedSteerResultLocked(l0Text, l0Hash, buildMemberAgentProfile(mem, nil)), nil
}

func (m *Manager) buildMemberSteeringWakeContext(swarmID, memberName string) string {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return ""
	}
	ls.mu.RLock()
	hasDirectives := ls.aggregate.Hydrated() && len(ls.aggregate.SteeringDirectives()) > 0
	ls.mu.RUnlock()
	if !hasDirectives {
		return ""
	}
	if res, err := m.ComposeMemberContextStack(swarmID, memberName); err == nil && res != nil {
		if len(res.Warnings) > 0 {
			log.Printf("[swarm] steering compose warning for %s/%s: %s", swarmID, memberName, strings.Join(res.Warnings, "; "))
		}
		if len(res.Layers) > 0 {
			return res.RenderedContext
		}
	}
	return ""
}

// --- NX-5: Kernel-Enforced Attenuated SubLease Helpers ---

func cloneNexParentLeaseRef(in *nex.ParentLeaseRef) *nex.ParentLeaseRef {
	return model.CloneNexParentLeaseRef(in)
}

func cloneNexAttenuatedEnvelope(in *nex.AttenuatedEnvelope) *nex.AttenuatedEnvelope {
	return model.CloneNexAttenuatedEnvelope(in)
}

func cloneNexTaskLease(in *nex.TaskLease) *nex.TaskLease { return model.CloneNexTaskLease(in) }

func canonicalSubLeasePaths(raw []string) ([]string, error) {
	return lineage.CanonicalSubLeasePaths(raw)
}

func effectiveBudgetUnitsForEnvelope(b *TreeBudget) uint64 {
	return lineage.EffectiveBudgetUnitsForEnvelope(b)
}

func deriveChildSubLeaseContext(parentLease nex.TaskLease, parentWitnessPubIDs, childPathsRaw []string, childBudget TreeBudget, childPolicy RecursionPolicy) (*nex.ParentLeaseRef, *nex.AttenuatedEnvelope, error) {
	return lineage.DeriveChildSubLeaseContext(parentLease, parentWitnessPubIDs, childPathsRaw, childBudget, childPolicy)
}

func buildTaskSubLeaseForClaim(st *SwarmSnapshot, rec *TaskRecord) (*nex.ParentLeaseRef, *nex.AttenuatedEnvelope, error) {
	return lineage.BuildTaskSubLeaseForClaim(st, rec)
}

func (m *Manager) isPrefixTaskStealableLocked(ls *liveSwarm, t *TaskRecord, now time.Time) bool {
	if ls == nil || !ls.aggregate.Hydrated() || t == nil || ls.aggregate.AllowPrefixStealAfterSec() <= 0 {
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
		if m != nil {
			now = m.nowForLineage().UTC()
		}
	}
	return now.Sub(readySince) >= time.Duration(ls.aggregate.AllowPrefixStealAfterSec())*time.Second
}
