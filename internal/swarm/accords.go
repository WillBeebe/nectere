package swarm

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// maxAccordVoters is Nexum's NX-3 maxAccordParticipants (256) minus 1 independent @coordinator resolver.
	maxAccordVoters = MaxAccordVoters
	// maxAccordOptions is Nexum's hard ceiling on Accord options.
	maxAccordOptions = 32
	// maxAccordEvents matches Nexum's NX-3 raised maxAccordEvents ceiling (4096).
	maxAccordEvents = MaxAccordEvents

	sealedRationaleHashDomain = "nectere/sealed-rationale/v1"
	accordPromotionHashDomain = v3.AccordPromotionHashDomain
)

// Pin under the aggregate lock before waiting for the per-gate protocol lock.
// Waiting operations also retain residency; neither lock is held while taking
// the other. This prevents terminal LRU eviction during off-lock commitment I/O.
func (m *Manager) lockAccordOperation(ls *liveSwarm, gateID string) (func(), error) {
	if err := m.lockHydrated(ls); err != nil {
		return nil, err
	}
	lease := ls.aggregate.ReserveAccordOperation()
	ls.mu.Unlock()
	releaseProtocol := v3.DefaultAccordSupport().Acquire(ls.swarmID, gateID)
	var once sync.Once
	return func() {
		once.Do(func() { releaseProtocol(); ls.mu.Lock(); ls.aggregate.ReleaseAccordOperation(lease); ls.mu.Unlock() })
	}, nil
}

func (ls *liveSwarm) persistAccordDirtyLocked(gateID string) error {
	if gID := sanitizeName(gateID); gID != "" {
		ls.dirtySet.MarkAccord(gID)
	}
	ls.dirtySet.MarkMeta()
	return ls.flushDirtyLocked()
}

// ComputeSealedRationaleHash computes the domain-separated 32-byte-salted commitment
// stored inside RecordedSealedBallot.RationaleHash so unsalted preimage joins are impossible.
func ComputeSealedRationaleHash(salt32Hex, text string) string {
	return v3.ComputeSealedRationaleHash(salt32Hex, text)
}

// ComputeAccordPromotionPolicyHash computes the canonical offline-verifiable AccordSpec.PolicyHash
// committing a Stage-2 promoted Accord to its Stage-1 source Accord lineage and frozen option IDs.
func ComputeAccordPromotionPolicyHash(sourceAccordID, sourceHead, sourceOutcomeHash string, optionIDs []string) string {
	return v3.ComputeAccordPromotionPolicyHash(sourceAccordID, sourceHead, sourceOutcomeHash, optionIDs)
}

func newSealedRationaleSalt() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate 32-byte rationale salt: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

func cryptoShuffleReleasedRationales(items []ReleasedRationale) error {
	for i := len(items) - 1; i > 0; i-- {
		nBig, err := rand.Int(rand.Reader, big.NewInt(int64(i+1)))
		if err != nil {
			return err
		}
		j := int(nBig.Int64())
		items[i], items[j] = items[j], items[i]
	}
	return nil
}

// Unexported local task-status aliases matching types.go values to avoid
// cross-worktree constant redeclaration collisions with TaskStatusWaitingGate / TaskStatusBlocked.
const (
	accordTaskStatusWaitingGate = "waiting_gate"
	accordTaskStatusBlocked     = "blocked"
)

type PaillierKeyPoolStats = v3.PaillierKeyPoolStats
type paillierKeyPool = v3.PaillierKeyPool

func newPaillierKeyPool(size, maxConcurrent int) *paillierKeyPool {
	return v3.NewPaillierKeyPool(size, maxConcurrent)
}
func getDefaultPaillierPool() *paillierKeyPool          { return v3.DefaultPaillierPool() }
func PaillierKeyPoolSizeFromEnv() int                   { return v3.PaillierKeyPoolSizeFromEnv() }
func ConfigurePaillierKeyPool(size int) int             { return v3.ConfigurePaillierKeyPool(size) }
func DefaultPaillierKeyPoolStats() PaillierKeyPoolStats { return v3.DefaultPaillierKeyPoolStats() }
func WarmPaillierKeyPool()                              { v3.WarmPaillierKeyPool() }

const maxAccordCacheEntries = v3.DefaultMaxAccordCacheEntries

func accordCacheKey(swarmID, accordID string) string {
	return v3.AccordCacheKey(swarmID, accordID)
}

// rehydrateAccordProposalPolicies restores persisted ProposalPolicy records into
// AccordSupport on daemon startup so AllowProposals Accords never fail open
// across process restarts (bb-22c).
func rehydrateAccordProposalPolicies(swarmID string, accords map[string]*AccordRecord) {
	v3.RehydrateProposalPolicies(v3.DefaultAccordSupport(), swarmID, accords)
}

func cacheAccordSpec(swarmID, accordID string, spec nex.AccordSpec) {
	if swarmID == "" || accordID == "" {
		return
	}
	v3.DefaultAccordSupport().StoreSpec(accordCacheKey(swarmID, accordID), spec)
}

func loadAccordSpecFromStores(stores *NexumStores, accordID string) (nex.AccordSpec, error) {
	if stores == nil || stores.Accords == nil || accordID == "" {
		return nex.AccordSpec{}, errors.New("accord store unavailable")
	}
	bundle, err := stores.Accords.Export(accordID)
	if err != nil {
		return nex.AccordSpec{}, err
	}
	return bundle.Spec, nil
}

func loadAccordSpecOffLock(swarmID string, stores *NexumStores, accordID string) (nex.AccordSpec, error) {
	key := accordCacheKey(swarmID, accordID)
	if cached, ok := v3.DefaultAccordSupport().Spec(key); ok {
		return cached, nil
	}
	spec, err := loadAccordSpecFromStores(stores, accordID)
	if err != nil {
		return nex.AccordSpec{}, err
	}
	v3.DefaultAccordSupport().StoreSpec(key, spec)
	return spec, nil
}

func (m *Manager) loadAccordSpecLocked(ls *liveSwarm, accordID string) (nex.AccordSpec, error) {
	key := accordCacheKey(ls.aggregate.SwarmID(), accordID)
	if cached, ok := v3.DefaultAccordSupport().Spec(key); ok {
		return cached, nil
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return nex.AccordSpec{}, err
	}
	defer releaseStores()
	bundle, err := stores.Accords.Export(accordID)
	if err != nil {
		return nex.AccordSpec{}, err
	}
	v3.DefaultAccordSupport().StoreSpec(key, bundle.Spec)
	return bundle.Spec, nil
}

func newAccordCommand(accordID, head, actor, grant, scope, action, reqID string, height uint64) nex.AccordCommand {
	return nex.AccordCommand{
		RequestID: reqID,
		AccordID:  accordID,
		Head:      head,
		Actor:     actor,
		GrantID:   grant,
		Scope:     scope,
		Action:    action,
		Height:    height,
	}
}

func (ls *liveSwarm) buildAccordOptionLocked(
	gateID string,
	coordPub nex.Public,
	in AccordOptionSpec,
	priority uint32,
	richGuard *nex.OptionGuard,
	customBinding *nex.OptionBinding,
	richExtraRoles []nex.RoleRequirement,
) (nex.AccordOption, AccordOptionSpec, error) {
	id := sanitizeName(in.ID)
	if id == "" {
		return nex.AccordOption{}, AccordOptionSpec{}, errors.New("option id is required")
	}
	title := nonEmpty(in.Title, "Option: "+id)
	disp := strings.ToLower(strings.TrimSpace(in.Disposition))
	if disp == "" {
		disp = mapDisposition(id)
	}

	// Build OptionGuard: legacy RequireEvidenceTasks shorthands + full 12-GuardOp AllOf/AnyOf predicates.
	var guard nex.OptionGuard
	for _, evTask := range in.RequireEvidenceTasks {
		evID := sanitizeName(evTask)
		if evID == "" {
			continue
		}
		if in.RequireAccepted {
			guard.AllOf = append(guard.AllOf, nex.EvidencePredicate{
				EvidenceID: evID,
				Op:         nex.GuardOutcomeIn,
				Outcomes:   []nex.TaskOutcome{nex.TaskAccepted},
			})
		}
		if in.RequireNoWitnessDissent {
			guard.AllOf = append(guard.AllOf, nex.EvidencePredicate{
				EvidenceID: evID,
				Op:         nex.GuardNoWitnessDissent,
			})
		}
	}
	if richGuard != nil {
		for _, p := range richGuard.AllOf {
			np, err := ls.normalizeEvidencePredicateLocked(p)
			if err != nil {
				return nex.AccordOption{}, AccordOptionSpec{}, err
			}
			guard.AllOf = append(guard.AllOf, np)
		}
		for _, p := range richGuard.AnyOf {
			np, err := ls.normalizeEvidencePredicateLocked(p)
			if err != nil {
				return nex.AccordOption{}, AccordOptionSpec{}, err
			}
			guard.AnyOf = append(guard.AnyOf, np)
		}
	}

	// Merge ExtraMandatoryRoles from both AccordOptionSpec ([]string) and rich RoleRequirements.
	roleMap := make(map[string]nex.RoleRequirement)
	for _, r := range in.ExtraMandatoryRoles {
		if clean := sanitizeName(r); clean != "" {
			roleMap[clean] = nex.RoleRequirement{Role: clean, MinApprovals: 1}
		}
	}
	for _, req := range normalizeRoleRequirements(richExtraRoles) {
		if cur, ok := roleMap[req.Role]; ok {
			if req.MinApprovals > cur.MinApprovals {
				cur.MinApprovals = req.MinApprovals
			}
			if req.MinWeight > cur.MinWeight {
				cur.MinWeight = req.MinWeight
			}
			roleMap[req.Role] = cur
		} else {
			roleMap[req.Role] = req
		}
	}
	var extraRoles []nex.RoleRequirement
	if len(roleMap) > 0 {
		extraRoles = make([]nex.RoleRequirement, 0, len(roleMap))
		for _, r := range roleMap {
			extraRoles = append(extraRoles, r)
		}
		slices.SortFunc(extraRoles, func(a, b nex.RoleRequirement) int {
			return strings.Compare(a.Role, b.Role)
		})
	}

	// Wire OptionBinding: supports BindingTaskSpec, BindingProtocolSpec, and BindingDisposition.
	binding, err := ls.normalizeOptionBindingLocked(gateID, id, disp, coordPub, customBinding)
	if err != nil {
		return nex.AccordOption{}, AccordOptionSpec{}, err
	}

	cleanSpec := in
	cleanSpec.ID = id
	cleanSpec.Title = title
	cleanSpec.Disposition = disp
	return nex.AccordOption{
		ID:                  id,
		Title:               title,
		Priority:            priority,
		Guard:               guard,
		ExtraMandatoryRoles: extraRoles,
		Binding:             binding,
	}, cleanSpec, nil
}

func (ls *liveSwarm) normalizeEvidencePredicateLocked(p nex.EvidencePredicate) (nex.EvidencePredicate, error) {
	out := nex.EvidencePredicate{
		EvidenceID:    sanitizeName(p.EvidenceID),
		Op:            p.Op,
		Outcomes:      slices.Clone(p.Outcomes),
		Slot:          sanitizeName(p.Slot),
		Digest:        strings.ToLower(strings.TrimSpace(p.Digest)),
		Dispositions:  slices.Clone(p.Dispositions),
		MinGeneration: p.MinGeneration,
	}
	if out.EvidenceID == "" {
		return nex.EvidencePredicate{}, errors.New("guard predicate requires evidence_id")
	}
	if strings.TrimSpace(p.ActorID) != "" {
		resolved, err := ls.resolvePredicateActorIDLocked(p.ActorID)
		if err != nil {
			return nex.EvidencePredicate{}, err
		}
		out.ActorID = resolved
	}
	return out, nil
}

func (ls *liveSwarm) resolvePredicateActorIDLocked(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if isHex64(trimmed) {
		return strings.ToLower(trimmed), nil
	}
	member := normalizeMemberName(trimmed)
	if member == "" {
		return "", fmt.Errorf("invalid actor_id %q in guard predicate", raw)
	}
	_, pub, ok, err := ls.vault.Identity(member)
	if err != nil || !ok {
		return "", fmt.Errorf("guard predicate actor %q not found in swarm vault", raw)
	}
	return pub.ID(), nil
}

func (ls *liveSwarm) normalizeOptionBindingLocked(
	gateID, optID, disp string,
	coordPub nex.Public,
	custom *nex.OptionBinding,
) (nex.OptionBinding, error) {
	if custom == nil || custom.Kind == "" {
		return nex.OptionBinding{
			Kind:           nex.BindingDisposition,
			Disposition:    disp,
			ActionHash:     nex.Hash(gateID + ":" + optID),
			ParametersHash: nex.Hash(fmt.Sprintf(`{"gate":%q,"option":%q}`, gateID, optID)),
		}, nil
	}
	switch custom.Kind {
	case nex.BindingDisposition:
		d := strings.ToLower(strings.TrimSpace(custom.Disposition))
		if d == "" {
			d = disp
		}
		actionHash := custom.ActionHash
		if actionHash == "" {
			actionHash = nex.Hash(gateID + ":" + optID)
		}
		paramsHash := custom.ParametersHash
		if paramsHash == "" {
			paramsHash = nex.Hash(fmt.Sprintf(`{"gate":%q,"option":%q}`, gateID, optID))
		}
		return nex.OptionBinding{
			Kind:           nex.BindingDisposition,
			Disposition:    d,
			ActionHash:     actionHash,
			ParametersHash: paramsHash,
		}, nil

	case nex.BindingTaskSpec:
		if custom.TaskSpec == nil {
			return nex.OptionBinding{}, errors.New("binding kind task_spec requires task_spec")
		}
		ts := *custom.TaskSpec
		if ts.GoalID == "" {
			ts.GoalID = ls.aggregate.NexumGoalID()
		}
		if len(ts.Authority.Signing) == 0 && len(ts.Authority.Encryption) == 0 {
			ts.Authority = coordPub
		}
		if ts.Nonce == "" {
			ts.Nonce = sanitizeName("bound-" + gateID + "-" + optID)
		}
		if ts.Purpose == "" {
			ts.Purpose = truncateText(fmt.Sprintf("Execute bound task for %s:%s", gateID, optID), 240)
		}
		if ts.Scope == "" {
			ts.Scope = "swarm/bound/" + sanitizeName(optID)
		}
		if ts.SpecificationHash == "" {
			ts.SpecificationHash = nex.Hash(ts.Purpose)
		}
		if ts.AcceptanceHash == "" {
			ts.AcceptanceHash = nex.Hash("Satisfy bound task acceptance criteria for " + optID)
		}
		if ts.FailurePolicyHash == "" {
			ts.FailurePolicyHash = nex.Hash("Preserve partial evidence and close honestly as incomplete or rejected")
		}
		if len(ts.Outputs) == 0 {
			ts.Outputs = []string{"output"}
		}
		if len(ts.FailureOutputs) == 0 {
			ts.FailureOutputs = []string{"partial"}
		}
		return nex.OptionBinding{
			Kind:     nex.BindingTaskSpec,
			TaskSpec: &ts,
		}, nil

	case nex.BindingProtocolSpec:
		if custom.ProtocolSpec == nil {
			return nex.OptionBinding{}, errors.New("binding kind protocol_spec requires protocol_spec")
		}
		ps := cloneNexProtocolSpec(*custom.ProtocolSpec)
		if ps.Version == 0 {
			ps.Version = nex.ProtocolVersionV2
		}
		if ps.Initiator == "" {
			ps.Initiator = coordPub.ID()
		}
		return nex.OptionBinding{
			Kind:         nex.BindingProtocolSpec,
			ProtocolSpec: &ps,
		}, nil

	default:
		return nex.OptionBinding{}, fmt.Errorf("unsupported option binding kind %q", custom.Kind)
	}
}

func normalizeRoleRequirements(in []nex.RoleRequirement) []nex.RoleRequirement {
	if len(in) == 0 {
		return nil
	}
	merged := make(map[string]nex.RoleRequirement, len(in))
	for _, r := range in {
		role := sanitizeName(r.Role)
		if role == "" {
			continue
		}
		minApp := r.MinApprovals
		if minApp == 0 {
			minApp = 1
		}
		if cur, ok := merged[role]; ok {
			if minApp > cur.MinApprovals {
				cur.MinApprovals = minApp
			}
			if r.MinWeight > cur.MinWeight {
				cur.MinWeight = r.MinWeight
			}
			merged[role] = cur
		} else {
			merged[role] = nex.RoleRequirement{
				Role:         role,
				MinApprovals: minApp,
				MinWeight:    r.MinWeight,
			}
		}
	}
	if len(merged) == 0 {
		return nil
	}
	out := make([]nex.RoleRequirement, 0, len(merged))
	for _, r := range merged {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b nex.RoleRequirement) int {
		return strings.Compare(a.Role, b.Role)
	})
	return out
}

func hasRoleIntersection(a, b []string) bool {
	for _, x := range a {
		if slices.Contains(b, x) {
			return true
		}
	}
	return false
}

func lookupOptionGuard(m map[string]nex.OptionGuard, rawID, cleanID string) (nex.OptionGuard, bool) {
	if len(m) == 0 {
		return nex.OptionGuard{}, false
	}
	if g, ok := m[cleanID]; ok {
		return g, true
	}
	if rawID != cleanID {
		if g, ok := m[rawID]; ok {
			return g, true
		}
	}
	return nex.OptionGuard{}, false
}

func lookupOptionBinding(m map[string]nex.OptionBinding, rawID, cleanID string) (nex.OptionBinding, bool) {
	if len(m) == 0 {
		return nex.OptionBinding{}, false
	}
	if b, ok := m[cleanID]; ok {
		return b, true
	}
	if rawID != cleanID {
		if b, ok := m[rawID]; ok {
			return b, true
		}
	}
	return nex.OptionBinding{}, false
}

func lookupOptionExtraRoles(m map[string][]nex.RoleRequirement, rawID, cleanID string) []nex.RoleRequirement {
	if len(m) == 0 {
		return nil
	}
	if r, ok := m[cleanID]; ok {
		return r
	}
	if rawID != cleanID {
		if r, ok := m[rawID]; ok {
			return r
		}
	}
	return nil
}

func mapDisposition(opt string) string {
	low := strings.ToLower(opt)
	switch {
	case strings.Contains(low, "revis"), strings.Contains(low, "remediat"), strings.Contains(low, "fix"):
		return "remediate"
	case strings.Contains(low, "retry"):
		return "retry"
	case strings.Contains(low, "hold"), strings.Contains(low, "pause"):
		return "hold"
	case strings.Contains(low, "refus"), strings.Contains(low, "reject"), strings.Contains(low, "block"), strings.Contains(low, "abort"):
		return "refuse"
	case strings.Contains(low, "renegotiat"):
		return "renegotiate"
	default:
		return "continue"
	}
}

func sanitizeIDs(in []string) []string {
	var out []string
	for _, s := range in {
		if clean := sanitizeName(s); clean != "" && !slices.Contains(out, clean) {
			out = append(out, clean)
		}
	}
	return out
}
