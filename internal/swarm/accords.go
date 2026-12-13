package swarm

import (
	"container/list"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"math/big"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/adapter"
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
	accordPromotionHashDomain = "nectere/accord-promote/v1"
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
	return nex.Hash(struct {
		Domain string `json:"domain"`
		Salt   string `json:"salt"`
		Text   string `json:"text"`
	}{
		Domain: sealedRationaleHashDomain,
		Salt:   salt32Hex,
		Text:   text,
	})
}

// ComputeAccordPromotionPolicyHash computes the canonical offline-verifiable AccordSpec.PolicyHash
// committing a Stage-2 promoted Accord to its Stage-1 source Accord lineage and frozen option IDs.
func ComputeAccordPromotionPolicyHash(sourceAccordID, sourceHead, sourceOutcomeHash string, optionIDs []string) string {
	return nex.Hash(struct {
		Domain            string   `json:"domain"`
		SourceAccordID    string   `json:"source_accord_id"`
		SourceHead        string   `json:"source_head"`
		SourceOutcomeHash string   `json:"source_outcome_hash"`
		OptionIDs         []string `json:"option_ids"`
	}{
		Domain:            accordPromotionHashDomain,
		SourceAccordID:    sourceAccordID,
		SourceHead:        sourceHead,
		SourceOutcomeHash: sourceOutcomeHash,
		OptionIDs:         optionIDs,
	})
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

const maxAccordCacheEntries = 64

type boundedSyncLRUEntry[V any] struct {
	key string
	val V
}

type boundedSyncLRU[V any] struct {
	mu       sync.Mutex
	maxSize  int
	canEvict func(V) bool
	onEvict  func(string)
	ll       *list.List
	entries  map[string]*list.Element
}

func newBoundedSyncLRU[V any](maxSize int) *boundedSyncLRU[V] {
	return &boundedSyncLRU[V]{
		maxSize: maxSize,
		ll:      list.New(),
		entries: make(map[string]*list.Element),
	}
}

func (c *boundedSyncLRU[V]) Load(key string) (any, bool) {
	if c == nil || key == "" {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[key]; ok {
		c.ll.MoveToFront(el)
		return el.Value.(*boundedSyncLRUEntry[V]).val, true
	}
	return nil, false
}

func (c *boundedSyncLRU[V]) Store(key string, val V) {
	if c == nil || key == "" {
		return
	}
	var evictedKeys []string
	var onEvict func(string)
	c.mu.Lock()
	if c.entries == nil {
		c.ll = list.New()
		c.entries = make(map[string]*list.Element)
	}
	if el, ok := c.entries[key]; ok {
		el.Value.(*boundedSyncLRUEntry[V]).val = val
		c.ll.MoveToFront(el)
		c.mu.Unlock()
		return
	}
	el := c.ll.PushFront(&boundedSyncLRUEntry[V]{key: key, val: val})
	c.entries[key] = el
	limit := c.maxSize
	if limit <= 0 {
		limit = maxAccordCacheEntries
	}
	onEvict = c.onEvict
	for len(c.entries) > limit {
		var victim *list.Element
		if c.canEvict == nil {
			victim = c.ll.Back()
		} else {
			for cur := c.ll.Back(); cur != nil; cur = cur.Prev() {
				if c.canEvict(cur.Value.(*boundedSyncLRUEntry[V]).val) {
					victim = cur
					break
				}
			}
		}
		if victim == nil {
			break
		}
		vKey := victim.Value.(*boundedSyncLRUEntry[V]).key
		c.ll.Remove(victim)
		delete(c.entries, vKey)
		if onEvict != nil {
			evictedKeys = append(evictedKeys, vKey)
		}
	}
	c.mu.Unlock()
	for _, k := range evictedKeys {
		onEvict(k)
	}
}

func (c *boundedSyncLRU[V]) Delete(key string) {
	if c == nil || key == "" {
		return
	}
	c.mu.Lock()
	onEvict := c.onEvict
	removed := false
	if el, ok := c.entries[key]; ok {
		c.ll.Remove(el)
		delete(c.entries, key)
		removed = true
	}
	c.mu.Unlock()
	if removed && onEvict != nil {
		onEvict(key)
	}
}

func (c *boundedSyncLRU[V]) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

type accordProposalPolicy struct {
	mu             sync.Mutex
	requireClose   bool
	minProposals   int
	deadline       time.Time
	genesisOptions int
	closed         bool
}

// Package-level immutable AccordSpec LRU cache keyed by swarmID + ":" + accordID,
// mirroring evictions into v3.DefaultAccordSupport() so neither cache grows unboundedly.
var accordSpecCache = &boundedSyncLRU[nex.AccordSpec]{
	maxSize: maxAccordCacheEntries,
	onEvict: func(key string) { v3.DefaultAccordSupport().ForgetSpec(key) },
	ll:      list.New(),
	entries: make(map[string]*list.Element),
}

// Package-level proposal-phase metadata LRU cache keyed by swarmID + ":" + accordID.
// Bounded at maxAccordCacheEntries for closed/evictable entries while NEVER evicting
// active unclosed proposal policies so bb-22c fail-open can never re-occur.
var accordProposalMeta = &boundedSyncLRU[*accordProposalPolicy]{
	maxSize: maxAccordCacheEntries,
	canEvict: func(pol *accordProposalPolicy) bool {
		if pol == nil {
			return true
		}
		pol.mu.Lock()
		closed := pol.closed
		pol.mu.Unlock()
		return closed
	},
	onEvict: func(key string) { v3.DefaultAccordSupport().ForgetProposal(key) },
	ll:      list.New(),
	entries: make(map[string]*list.Element),
}

func accordCacheKey(swarmID, accordID string) string {
	return swarmID + ":" + accordID
}

// rehydrateAccordProposalPolicies restores persisted ProposalPolicy records into
// the commitment proposal cache on daemon startup so AllowProposals Accords never fail open
// across process restarts (bb-22c).
func rehydrateAccordProposalPolicies(swarmID string, accords map[string]*AccordRecord) {
	if swarmID == "" || len(accords) == 0 {
		return
	}
	for _, ac := range accords {
		if ac == nil || ac.AccordID == "" || ac.ProposalPolicy == nil {
			continue
		}
		pp := ac.ProposalPolicy
		if ac.Phase != "" && ac.Phase != nex.AccordPhaseOpen && pp.Closed {
			continue
		}
		key := accordCacheKey(swarmID, ac.AccordID)
		accordProposalMeta.Store(key, &accordProposalPolicy{
			requireClose:   pp.RequireClose,
			minProposals:   pp.MinProposals,
			deadline:       pp.Deadline,
			genesisOptions: pp.GenesisOptions,
			closed:         pp.Closed,
		})
		v3.DefaultAccordSupport().StoreProposal(key, v3.ProposalPolicy{
			RequireClose:   pp.RequireClose,
			MinProposals:   pp.MinProposals,
			Deadline:       pp.Deadline,
			GenesisOptions: pp.GenesisOptions,
			Closed:         pp.Closed,
		})
	}
}

func cacheAccordSpec(swarmID, accordID string, spec nex.AccordSpec) {
	if swarmID == "" || accordID == "" {
		return
	}
	key := accordCacheKey(swarmID, accordID)
	accordSpecCache.Store(key, spec)
	v3.DefaultAccordSupport().StoreSpec(key, spec)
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
		_, _ = accordSpecCache.Load(key)
		return cached, nil
	}
	spec, err := loadAccordSpecFromStores(stores, accordID)
	if err != nil {
		return nex.AccordSpec{}, err
	}
	accordSpecCache.Store(key, spec)
	v3.DefaultAccordSupport().StoreSpec(key, spec)
	return spec, nil
}

func (m *Manager) loadAccordSpecLocked(ls *liveSwarm, accordID string) (nex.AccordSpec, error) {
	key := accordCacheKey(ls.aggregate.SwarmID(), accordID)
	if cached, ok := v3.DefaultAccordSupport().Spec(key); ok {
		_, _ = accordSpecCache.Load(key)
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
	accordSpecCache.Store(key, bundle.Spec)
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

// OpenAccordRequest creates a public (optionally dynamic-proposal) or Paillier
// sealed-ballot Accord, attests pinned (or declares deferred) upstream TaskHandoffs,
// and registers an AccordGate on the swarm's signed GoalPlan.
type OpenAccordRequest struct {
	SwarmID                 string                           `json:"swarm_id"`
	CallerConvID            string                           `json:"caller_conv_id"`
	GateID                  string                           `json:"gate_id"`
	Purpose                 string                           `json:"purpose"`
	Domain                  string                           `json:"domain,omitempty"`
	Privacy                 nex.BallotPrivacy                `json:"privacy,omitempty"` // public (default) | sealed_paillier | two_phase_sealed | threshold_paillier
	BallotMode              nex.BallotMode                   `json:"ballot_mode,omitempty"`
	AllowProposals          bool                             `json:"allow_proposals,omitempty"`
	RequireProposalClose    bool                             `json:"require_proposal_close,omitempty"`
	MinProposals            int                              `json:"min_proposals,omitempty"`
	ProposalDeadlineSeconds int                              `json:"proposal_deadline_seconds,omitempty"`
	ProposalCloseAt         int64                            `json:"proposal_close_at,omitempty"`
	ThresholdEnabled        bool                             `json:"threshold_enabled,omitempty"`
	Threshold               int                              `json:"threshold,omitempty"`
	ThresholdAuthorities    []string                         `json:"threshold_authorities,omitempty"`
	ThresholdBits           int                              `json:"threshold_bits,omitempty"`
	ThresholdPublicBundle   *ThresholdPublicBundle           `json:"threshold_public_bundle,omitempty"`
	PaillierBits            int                              `json:"paillier_bits,omitempty"`
	AllowVeto               bool                             `json:"allow_veto,omitempty"`
	VetoOverridable         bool                             `json:"veto_overridable,omitempty"`
	OverrideWeight          uint64                           `json:"override_weight,omitempty"`
	VetoAllowedRoles        []string                         `json:"veto_allowed_roles,omitempty"`
	VetoRequireEvidence     *bool                            `json:"veto_require_evidence,omitempty"`
	MaxVetoesPerActor       uint32                           `json:"max_vetoes_per_actor,omitempty"`
	AutoResolve             *bool                            `json:"auto_resolve,omitempty"`
	Voters                  []string                         `json:"voters"`
	SubcommitteeMembers     []string                         `json:"subcommittee_members,omitempty"`
	DeriveFromTasks         []string                         `json:"derive_from_tasks,omitempty"`
	RevealRationaleAuthors  bool                             `json:"reveal_rationale_authors,omitempty"`
	Weights                 map[string]uint64                `json:"weights,omitempty"`
	VoterRoles              map[string][]string              `json:"voter_roles,omitempty"`
	MandatoryRoles          []nex.RoleRequirement            `json:"mandatory_roles,omitempty"`
	EvidenceTasks           []string                         `json:"evidence_tasks,omitempty"`
	EvidenceProtocols       []EvidenceProtocolSpec           `json:"evidence_protocols,omitempty"`
	AutoActuateBinding      bool                             `json:"auto_actuate_binding,omitempty"`
	AllowSuccessors         bool                             `json:"allow_successors,omitempty"`
	SuccessorSpecs          []nex.ProtocolSpec               `json:"successor_specs,omitempty"`
	Options                 []AccordOptionSpec               `json:"options"`
	OptionGuards            map[string]nex.OptionGuard       `json:"option_guards,omitempty"`
	OptionBindings          map[string]nex.OptionBinding     `json:"option_bindings,omitempty"`
	OptionExtraRoles        map[string][]nex.RoleRequirement `json:"option_extra_mandatory_roles,omitempty"`
	Quorum                  uint64                           `json:"quorum,omitempty"`
	MinParticipationWeight  uint64                           `json:"min_participation_weight,omitempty"`
	MinApprovalCount        uint64                           `json:"min_approval_count,omitempty"`
	MinApprovalW            uint64                           `json:"min_approval_weight,omitempty"`
	MinApprovalMarginWeight uint64                           `json:"min_approval_margin_weight,omitempty"`
	TieBreak                nex.TieBreakPolicy               `json:"tie_break,omitempty"`

	// Internal lineage metadata populated by PromoteAccord (never caller-supplied over JSON).
	policyHashOverride      string
	promotedFromGateID      string
	promotedFromAccordID    string
	promotedFromHead        string
	promotedFromOutcomeHash string
}

// OpenAccord initializes a live Nexum Accord, attests finalized upstream evidence
// (or registers deferred EvidenceSlots with RequiredAttester for in-flight tasks),
// registers the AccordGate on GoalStore, and wakes all voter members.
func (m *Manager) OpenAccord(req OpenAccordRequest) (*AccordRecord, error) {
	// Strip internal promotion overrides on public OpenAccord entrypoints.
	req.policyHashOverride = ""
	req.promotedFromGateID = ""
	req.promotedFromAccordID = ""
	req.promotedFromHead = ""
	req.promotedFromOutcomeHash = ""
	return m.openAccordInternal(req)
}

func (m *Manager) openAccordInternal(req OpenAccordRequest) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may open an Accord")
	}
	gateID := sanitizeName(req.GateID)
	if gateID == "" {
		return nil, errors.New("gate_id is required")
	}
	if len(req.Voters) == 0 && len(req.SubcommitteeMembers) == 0 && len(req.DeriveFromTasks) == 0 {
		return nil, errors.New("voters must be non-empty (provide voters, subcommittee_members, or derive_from_tasks)")
	}
	privacy := req.Privacy
	if privacy == "" {
		if req.ThresholdEnabled || req.Threshold >= 2 || len(req.ThresholdAuthorities) >= 2 || req.ThresholdPublicBundle != nil {
			privacy = BallotPrivacyThresholdPaillier
		} else {
			privacy = nex.BallotPrivacyPublic
		}
	}
	if IsV3AccordPrivacy(privacy) {
		return m.openV3AccordInternal(ls, gateID, privacy, req)
	}
	if req.ThresholdEnabled || req.Threshold >= 2 || len(req.ThresholdAuthorities) >= 2 || req.ThresholdPublicBundle != nil {
		return nil, fmt.Errorf("threshold Paillier DKG requires privacy %q or %q (got %q)", BallotPrivacyThresholdPaillier, BallotPrivacyTwoPhaseSealed, privacy)
	}
	if privacy != nex.BallotPrivacyPublic && privacy != nex.BallotPrivacySealedPaillier {
		return nil, fmt.Errorf("invalid privacy %q (want public, sealed_paillier, two_phase_sealed, or threshold_paillier)", privacy)
	}
	if privacy == nex.BallotPrivacySealedPaillier && req.AllowProposals {
		return nil, errors.New("sealed_paillier Accords require fixed genesis options (allow_proposals must be false)")
	}
	if !req.AllowProposals && len(req.Options) < 1 {
		return nil, errors.New("at least one option is required when allow_proposals is false")
	}
	if len(req.Options) > maxAccordOptions {
		return nil, fmt.Errorf("accord supports at most %d options (got %d)", maxAccordOptions, len(req.Options))
	}

	// Acquire 3072-bit Paillier key COMPLETELY OUTSIDE ls.mu using the lazy-warmed async pool.
	var tallyKey *nex.SealedTallyKey
	tallyKeyUsed := false
	if privacy == nex.BallotPrivacySealedPaillier {
		pool := getDefaultPaillierPool()
		tk, err := pool.Acquire()
		if err != nil {
			return nil, fmt.Errorf("generate Paillier tally key: %w", err)
		}
		tallyKey = tk
		defer func() {
			if !tallyKeyUsed {
				pool.Release(tallyKey)
			}
		}()
	}

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for OpenAccord: %w", sErr)
	}
	defer releaseStores()

	ls.mu.Lock()
	if ls.aggregate.Accords().Has(gateID) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord gate %q already exists", gateID)
	}

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		ls.mu.Unlock()
		return nil, errors.New("coordinator identity missing")
	}

	accordScope := "swarm/accord/" + gateID
	inputs, inErr := m.resolveAccordInputsLocked(ls, stores, gateID, coordPub, req)
	if inErr != nil {
		ls.mu.Unlock()
		return nil, inErr
	}
	swarmID := ls.aggregate.SwarmID()
	ls.mu.Unlock()
	evidenceSlots := inputs.evidenceSlots
	normEvidenceTasks := inputs.normEvidenceTasks
	deferredEvidence := inputs.deferredEvidence
	attestHandoffs := inputs.attestHandoffs
	normEvidenceProtocols := inputs.normEvidenceProtocols
	attestProtocols := inputs.attestProtocols
	normSubcommittee := inputs.normSubcommittee
	normDeriveTasks := inputs.normDeriveTasks
	normVoters := inputs.normVoters
	voterEntries := inputs.voterEntries
	participants := inputs.participants
	voterWeights := inputs.voterWeights
	voterRoles := inputs.voterRoles
	totalWeight := inputs.totalWeight
	normSuccessorSpecs := inputs.normSuccessorSpecs
	nexOptions := inputs.nexOptions
	normOpts := inputs.normOpts
	mandatoryRoles := inputs.mandatoryRoles

	// Dynamically scale Accord height windows and MaxEvents for up to 255 voters +
	// evidence attestations (immediate & deferred) + proposals + optional vetoes (NX-3 ceiling: 4096 events).
	attestCount := uint64(len(evidenceSlots))
	voterSlots := uint64(len(normVoters))
	voteWindow := voterSlots*2 + attestCount + 32
	if voteWindow < 50 {
		voteWindow = 50
	}
	proposalBy := uint64(0)
	var voteBy, resolveBy uint64
	if req.AllowProposals {
		proposalWindow := voterSlots + 20
		if proposalWindow < 20 {
			proposalWindow = 20
		}
		proposalBy = attestCount + proposalWindow
		voteBy = proposalBy + voteWindow
		resolveBy = voteBy + 40
	} else {
		voteBy = attestCount + voteWindow
		resolveBy = voteBy + 40
	}
	maxEvents := resolveBy + 32
	if maxEvents < 128 {
		maxEvents = 128
	}
	if maxEvents > maxAccordEvents {
		maxEvents = maxAccordEvents
	}

	vetoEnabled := req.AllowVeto || req.VetoOverridable
	vetoAllowedRoles := sanitizeIDs(req.VetoAllowedRoles)

	coordPerms := []nex.AccordPermission{nex.AccordPermitResolve}
	if len(evidenceSlots) > 0 {
		coordPerms = append([]nex.AccordPermission{nex.AccordPermitAttest}, coordPerms...)
	}
	roles := make([]nex.AccordRoleGrant, 0, len(voterEntries)+1)
	roles = append(roles, nex.AccordRoleGrant{
		ID:              "coordinator",
		Actor:           coordPub.ID(),
		Scope:           accordScope,
		Permissions:     coordPerms,
		ExpiresAtHeight: resolveBy,
		LimitsHash:      nex.Hash("swarm accord coordinator:" + gateID),
	})
	for _, ve := range voterEntries {
		perms := []nex.AccordPermission{nex.AccordPermitVote}
		if req.AllowProposals {
			perms = append(perms, nex.AccordPermitPropose)
		}
		if vetoEnabled && (len(vetoAllowedRoles) == 0 || hasRoleIntersection(ve.dRoles, vetoAllowedRoles)) {
			perms = append(perms, nex.AccordPermitVeto)
		}
		roles = append(roles, nex.AccordRoleGrant{
			ID:              "voter-" + sanitizeName(ve.name),
			Actor:           ve.pub.ID(),
			Scope:           accordScope,
			DomainRoles:     ve.dRoles,
			Permissions:     perms,
			Weight:          ve.weight,
			ExpiresAtHeight: voteBy,
			LimitsHash:      nex.Hash("voter:" + ve.name),
		})
	}

	quorum, minPartWeight, minAppCount, minAppW, ballotMode, tieBreak := resolveAccordQuorumDefaults(req, len(normVoters), totalWeight, nex.TieBreakDeadlock)

	rules := nex.DecisionRules{
		BallotMode:                 ballotMode,
		BallotPrivacy:              privacy,
		MinParticipationCount:      quorum,
		MinParticipationWeight:     minPartWeight,
		MinApprovalCount:           minAppCount,
		MinApprovalWeight:          minAppW,
		MinApprovalMarginWeight:    req.MinApprovalMarginWeight,
		MandatoryRoles:             mandatoryRoles,
		TieBreak:                   tieBreak,
		RequireIndependentResolver: true,
	}
	if vetoEnabled {
		mode := nex.VetoBlocking
		overrideW := uint64(0)
		if req.VetoOverridable {
			mode = nex.VetoOverridable
			overrideW = req.OverrideWeight
			if overrideW == 0 {
				overrideW = totalWeight
			}
			if overrideW <= minAppW || overrideW > totalWeight {
				return nil, fmt.Errorf("veto override_weight (%d) must be strictly greater than min_approval_weight (%d) and <= total voter weight (%d)", overrideW, minAppW, totalWeight)
			}
		}
		maxVetoes := req.MaxVetoesPerActor
		if maxVetoes == 0 {
			maxVetoes = 1
		}
		reqEvidence := len(evidenceSlots) > 0
		if req.VetoRequireEvidence != nil {
			reqEvidence = *req.VetoRequireEvidence
		}
		if reqEvidence && len(evidenceSlots) == 0 {
			return nil, errors.New("allow_veto with veto_require_evidence=true requires at least one evidence_tasks or evidence_protocols slot")
		}
		rules.Veto = nex.VetoPolicy{
			Mode:               mode,
			MaxVetoesPerActor:  maxVetoes,
			OverrideWeight:     overrideW,
			RequireEvidence:    reqEvidence,
			AllowedDomainRoles: vetoAllowedRoles,
		}
	} else {
		rules.Veto = nex.VetoPolicy{Mode: nex.VetoDisabled}
	}

	var sealedCfg *nex.SealedTallyConfig
	if tallyKey != nil {
		sealedCfg = &nex.SealedTallyConfig{
			PublicKey:      tallyKey.PublicKey(),
			TallyAuthority: coordPub.ID(),
		}
	}

	policyHash := strings.TrimSpace(req.policyHashOverride)
	if policyHash == "" {
		policyHash = nex.Hash(fmt.Sprintf("%s:%s:%s", gateID, privacy, ballotMode))
	}
	spec := nex.AccordSpec{
		Version:          nex.AccordVersion,
		Nonce:            sanitizeName("accord-" + gateID),
		Purpose:          truncateText(nonEmpty(req.Purpose, "Collective decision "+gateID), 240),
		Scope:            accordScope,
		PolicyHash:       policyHash,
		Participants:     participants,
		Roles:            roles,
		Evidence:         evidenceSlots,
		Options:          nexOptions,
		AllowProposals:   req.AllowProposals,
		ProposalByHeight: proposalBy,
		VoteByHeight:     voteBy,
		ResolveByHeight:  resolveBy,
		Rules:            rules,
		SealedTally:      sealedCfg,
		MaxEvents:        uint32(maxEvents),
	}

	accordID, err := stores.Accords.Create(spec)
	if err != nil {
		return nil, fmt.Errorf("nexum AccordStore.Create(%q): %w", gateID, err)
	}
	tallyKeyUsed = true
	cacheAccordSpec(swarmID, accordID, spec)

	if tallyKey != nil {
		if err := ls.vault.PutTallyKey(accordID, tallyKey); err != nil {
			return nil, fmt.Errorf("vault Paillier tally key: %w", err)
		}
	}

	// Attest all already-finalized upstream TaskHandoffs and EvidenceProtocolBundles atomically in ONE AccordStore.Transact!
	h := uint64(1)
	head := accordID
	var guardStatuses []nex.OptionGuardStatus
	if len(attestHandoffs) > 0 || len(attestProtocols) > 0 {
		steps := make([]nex.AccordStep, 0, len(attestHandoffs)+len(attestProtocols))
		for _, ah := range attestHandoffs {
			slotID := ah.slotID
			ho := ah.handoff
			steps = append(steps, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
				cmd := newAccordCommand(accordID, view.Head, coordPub.ID(), "coordinator", accordScope, "attest", sanitizeName("attest-"+slotID), 1)
				hoCopy := ho
				cmd.Attest = &nex.AttestPayload{EvidenceID: slotID, Handoff: &hoCopy}
				sig, err := nex.SignAccordCommand(coordID, cmd)
				if err != nil {
					return nex.AccordCommand{}, nil, false, err
				}
				return cmd, sig, true, nil
			})
		}
		for _, ap := range attestProtocols {
			slotID := ap.slotID
			pb := ap.bundle
			steps = append(steps, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
				cmd := newAccordCommand(accordID, view.Head, coordPub.ID(), "coordinator", accordScope, "attest", sanitizeName("attest-proto-"+slotID), 1)
				pbCopy := pb
				cmd.Attest = &nex.AttestPayload{EvidenceID: slotID, Protocol: &pbCopy}
				sig, err := nex.SignAccordCommand(coordID, cmd)
				if err != nil {
					return nex.AccordCommand{}, nil, false, err
				}
				return cmd, sig, true, nil
			})
		}
		txView, err := stores.Accords.Transact(accordID, 1, steps...)
		if err != nil {
			return nil, fmt.Errorf("nexum Accord attest batch: %w", err)
		}
		head = txView.Head
		h = 2
		guardStatuses = evaluateOptionGuardsFromView(txView)
	} else {
		guardStatuses, _ = evaluateAccordGuardsFromStore(stores, accordID, head)
	}

	// Register the AccordGate on GoalPlan under ls.mu (fast memory + GoalStore update).
	ls.mu.Lock()
	if ls.aggregate.Accords().Has(gateID) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord gate %q already exists", gateID)
	}
	var allowedOpts []string
	if !req.AllowProposals {
		for _, o := range nexOptions {
			allowedOpts = append(allowedOpts, o.ID)
		}
	}
	planRev := nex.PlanRevision{
		GoalID:    ls.aggregate.NexumGoalID(),
		Head:      ls.aggregate.NexumPlanHead(),
		Planner:   coordPub.ID(),
		RequestID: sanitizeName("add-gate-" + gateID),
		Gates: []nex.AccordGate{
			{
				ID:             gateID,
				GoalID:         ls.aggregate.NexumGoalID(),
				AccordID:       accordID,
				Purpose:        spec.Purpose,
				AllowedOptions: allowedOpts,
			},
		},
	}
	newPlanHead, err := stores.Goals.Apply(planRev, nex.Sign(coordID, nex.PlanSignatureDomain, planRev))
	if err != nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("register AccordGate %q on GoalPlan: %w", gateID, err)
	}
	ls.aggregate.InstallPlanHead(newPlanHead)

	autoResolve := true
	if req.AutoResolve != nil {
		autoResolve = *req.AutoResolve
	}
	now := time.Now().UTC()
	normDomain := normalizeChannelName(req.Domain)
	rec := &AccordRecord{
		GateID:                  gateID,
		AccordID:                accordID,
		Purpose:                 spec.Purpose,
		Domain:                  normDomain,
		Privacy:                 privacy,
		BallotMode:              ballotMode,
		AllowProposals:          req.AllowProposals,
		AllowVeto:               vetoEnabled,
		AutoResolve:             autoResolve,
		Voters:                  normVoters,
		SubcommitteeMembers:     normSubcommittee,
		DeriveFromTasks:         normDeriveTasks,
		RevealRationaleAuthors:  req.RevealRationaleAuthors,
		PolicyHash:              spec.PolicyHash,
		PromotedFromGateID:      req.promotedFromGateID,
		PromotedFromAccordID:    req.promotedFromAccordID,
		PromotedFromHead:        req.promotedFromHead,
		PromotedFromOutcomeHash: req.promotedFromOutcomeHash,
		Weights:                 voterWeights,
		VoterRoles:              voterRoles,
		MandatoryRoles:          mandatoryRoles,
		EvidenceTasks:           normEvidenceTasks,
		EvidenceProtocols:       normEvidenceProtocols,
		AutoActuateBinding:      req.AutoActuateBinding,
		AllowSuccessors:         req.AllowSuccessors,
		SuccessorSpecs:          normSuccessorSpecs,
		Options:                 normOpts,
		GuardStatuses:           guardStatuses,
		Phase:                   nex.AccordPhaseOpen,
		Head:                    head,
		Height:                  h,
		ProposalByHeight:        proposalBy,
		VoteByHeight:            voteBy,
		ResolveByHeight:         resolveBy,
		CreatedAt:               now,
		UpdatedAt:               now,
	}
	ls.aggregate.Touch(now)

	proposalGuarded := ls.applyAccordProposalPolicyLocked(rec, req, len(normOpts), now)
	if err := ls.aggregate.Accords().Open(rec); err != nil {
		ls.mu.Unlock()
		return nil, err
	}

	var optNames []string
	for _, o := range normOpts {
		optNames = append(optNames, o.ID)
	}
	privacyLabel := "public"
	if privacy == nex.BallotPrivacySealedPaillier {
		privacyLabel = "SEALED Paillier (CDS94 anti-groupthink)"
	}
	openText := fmt.Sprintf("Opened %s Accord %q — options=[%s], voters=[@%s]: %s",
		privacyLabel, gateID, strings.Join(optNames, ", "), strings.Join(normVoters, ", @"), spec.Purpose)
	if len(deferredEvidence) > 0 {
		openText += fmt.Sprintf(" (deferred evidence pending: [%s])", strings.Join(deferredEvidence, ", "))
	}
	meta := map[string]string{
		"accord_id": shortStr(accordID, 16),
		"privacy":   string(privacy),
	}
	if normDomain != "" {
		meta["domain"] = normDomain
		meta["channel"] = "domain:" + normDomain
	}
	if req.promotedFromGateID != "" {
		meta["promoted_from_gate"] = req.promotedFromGateID
		meta["policy_hash"] = shortStr(spec.PolicyHash, 16)
	}
	if len(deferredEvidence) > 0 {
		meta["deferred_evidence"] = strings.Join(deferredEvidence, ",")
	}
	accordChannel := ""
	if normDomain != "" {
		accordChannel = "domain:" + normDomain
	}
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_opened",
		Author:       caller,
		Mentions:     normVoters,
		AccordGateID: gateID,
		Channel:      accordChannel,
		Text:         openText,
		ReceiptHash:  head,
		Head:         head,
		Meta:         meta,
	})
	_ = ls.persistAccordDirtyLocked(gateID)
	cp := cloneAccord(rec)
	wakes := ls.collectAccordWakeTargetsLocked(normVoters)
	ls.mu.Unlock()

	wakeReason := formatAccordOpenWake(privacyLabel, gateID, optNames, req.AllowProposals, proposalGuarded)
	for _, wp := range wakes {
		m.waker.Schedule(swarmID, wp.name, wp.conv, wp.model, entry.Seq, wakeReason)
	}
	return cp, nil
}

type accordVoterEntry struct {
	name   string
	pub    nex.Public
	weight uint64
	dRoles []string
}

type accordWakeTarget struct {
	name  string
	conv  string
	model string
}

type attestedHandoffItem struct {
	slotID  string
	handoff nex.TaskHandoff
}

type resolvedAccordInputs struct {
	evidenceSlots         []nex.EvidenceSlot
	normEvidenceTasks     []string
	deferredEvidence      []string
	attestHandoffs        []attestedHandoffItem
	normEvidenceProtocols []EvidenceProtocolSpec
	attestProtocols       []pendingProtocolAttest
	normVoters            []string
	normSubcommittee      []string
	normDeriveTasks       []string
	voterEntries          []accordVoterEntry
	participants          []nex.Public
	voterWeights          map[string]uint64
	voterRoles            map[string][]string
	totalWeight           uint64
	successorCommitment   string
	normSuccessorSpecs    []nex.ProtocolSpec
	nexOptions            []nex.AccordOption
	normOpts              []AccordOptionSpec
	mandatoryRoles        []nex.RoleRequirement
}

func resolveAccordQuorumDefaults(
	req OpenAccordRequest,
	voterCount int,
	totalWeight uint64,
	defaultTieBreak nex.TieBreakPolicy,
) (quorum, minPartWeight, minAppCount, minAppW uint64, ballotMode nex.BallotMode, tieBreak nex.TieBreakPolicy) {
	vc := uint64(voterCount)
	quorum = req.Quorum
	if quorum == 0 || quorum > vc {
		quorum = vc
	}
	minPartWeight = req.MinParticipationWeight
	if minPartWeight == 0 {
		minPartWeight = quorum
	}
	if minPartWeight > totalWeight {
		minPartWeight = totalWeight
	}
	minAppCount = req.MinApprovalCount
	if minAppCount == 0 {
		minAppCount = 1
	}
	if minAppCount > vc {
		minAppCount = vc
	}
	minAppW = req.MinApprovalW
	if minAppW == 0 {
		minAppW = (totalWeight / 2) + 1
	}
	if minAppW > totalWeight {
		minAppW = totalWeight
	}
	ballotMode = req.BallotMode
	if ballotMode == "" {
		ballotMode = nex.BallotSingleChoice
	}
	tieBreak = req.TieBreak
	if tieBreak == "" {
		tieBreak = defaultTieBreak
	}
	return quorum, minPartWeight, minAppCount, minAppW, ballotMode, tieBreak
}

// resolveAccordInputsLocked validates and resolves evidence slots, voters, options,
// guards, bindings, and mandatory roles for both v2 and v3 Accords. Caller must hold ls.mu.
func (m *Manager) resolveAccordInputsLocked(ls *liveSwarm,
	stores *NexumStores,
	gateID string,
	coordPub nex.Public,
	req OpenAccordRequest,
) (*resolvedAccordInputs, error) {
	out := &resolvedAccordInputs{
		participants: []nex.Public{coordPub},
		voterWeights: make(map[string]uint64, len(req.Voters)),
		voterRoles:   make(map[string][]string, len(req.Voters)),
	}

	seenEvidence := make(map[string]bool, len(req.EvidenceTasks))
	for _, rawTN := range req.EvidenceTasks {
		tn := sanitizeName(rawTN)
		if tn == "" || seenEvidence[tn] {
			continue
		}
		seenEvidence[tn] = true
		tRec, exists := ls.aggregate.LookupTask(tn)
		if !exists {
			return nil, fmt.Errorf("evidence task %q not found", tn)
		}
		out.normEvidenceTasks = append(out.normEvidenceTasks, tn)
		if tRec.Result != nil {
			claimReq, claimSig, ok := ls.vault.Claim(tRec.ProtocolID)
			if !ok {
				return nil, fmt.Errorf("missing claim signature for evidence task %q", tn)
			}
			ho, err := stores.Coordination.ExportHandoff(claimReq, claimSig)
			if err != nil {
				return nil, fmt.Errorf("export handoff for %q: %w", tn, err)
			}
			out.evidenceSlots = append(out.evidenceSlots, nex.EvidenceSlot{
				ID:                 tn,
				Kind:               nex.EvidenceTaskHandoff,
				GoalID:             ls.aggregate.NexumGoalID(),
				TaskID:             tRec.TaskID,
				ExpectedAuthority:  coordPub.ID(),
				ExpectedResultHash: nex.Hash(*tRec.Result),
				MinGeneration:      1,
				RequiredAttester:   coordPub.ID(),
			})
			out.attestHandoffs = append(out.attestHandoffs, attestedHandoffItem{slotID: tn, handoff: ho})
		} else {
			if !tRec.PlanRegistered || tRec.TaskID == "" {
				_ = m.tryRegisterTaskInPlanLocked(ls, tRec)
			}
			if tRec.TaskID == "" {
				return nil, fmt.Errorf("deferred evidence task %q is not yet anchored in GoalPlan (blocked on upstream dependencies)", tn)
			}
			out.evidenceSlots = append(out.evidenceSlots, nex.EvidenceSlot{
				ID:                 tn,
				Kind:               nex.EvidenceTaskHandoff,
				GoalID:             ls.aggregate.NexumGoalID(),
				TaskID:             tRec.TaskID,
				ExpectedAuthority:  coordPub.ID(),
				ExpectedResultHash: "",
				MinGeneration:      1,
				RequiredAttester:   coordPub.ID(),
			})
			out.deferredEvidence = append(out.deferredEvidence, tn)
		}
	}

	protoSlots, normProtos, immediateProtos, deferredProtos, pSlotErr := ls.resolveEvidenceProtocolsLocked(stores, coordPub, req.EvidenceProtocols, seenEvidence)
	if pSlotErr != nil {
		return nil, pSlotErr
	}
	out.evidenceSlots = append(out.evidenceSlots, protoSlots...)
	out.normEvidenceProtocols = normProtos
	out.attestProtocols = immediateProtos
	out.deferredEvidence = append(out.deferredEvidence, deferredProtos...)

	explicitVoters := make([]string, 0, len(req.Voters)+len(req.SubcommitteeMembers))
	explicitVoters = append(explicitVoters, req.Voters...)
	for _, rawSub := range req.SubcommitteeMembers {
		vn := normalizeMemberName(rawSub)
		if vn == "" || vn == RoleCoordinator {
			return nil, fmt.Errorf("invalid subcommittee member %q (independent resolver @coordinator cannot vote)", rawSub)
		}
		if !slices.Contains(out.normSubcommittee, vn) {
			out.normSubcommittee = append(out.normSubcommittee, vn)
		}
		explicitVoters = append(explicitVoters, rawSub)
	}

	addVoter := func(rawVoter, vn string) error {
		if slices.Contains(out.normVoters, vn) {
			return nil
		}
		mem, exists := ls.aggregate.LookupMember(vn)
		if !exists || mem.State == MemberStateKilled {
			return fmt.Errorf("voter @%s is not an active swarm member", vn)
		}
		vVault := ls.memberVaultLocked(vn)
		vPub, ok, err := vVault.PublicKey(vn)
		if err != nil || !ok {
			return fmt.Errorf("voter @%s identity missing", vn)
		}
		w := uint64(1)
		if req.Weights != nil && req.Weights[vn] > 0 {
			w = req.Weights[vn]
		}
		out.voterWeights[vn] = w
		out.totalWeight += w

		dRoles := []string{"reviewer"}
		if req.VoterRoles != nil {
			rawRoles := req.VoterRoles[vn]
			if len(rawRoles) == 0 && rawVoter != "" {
				rawRoles = req.VoterRoles[rawVoter]
			}
			if len(rawRoles) > 0 {
				dRoles = sanitizeIDs(rawRoles)
			}
		}
		if len(dRoles) == 0 {
			dRoles = []string{"reviewer"}
		}
		out.voterRoles[vn] = dRoles
		out.participants = append(out.participants, vPub)
		out.voterEntries = append(out.voterEntries, accordVoterEntry{
			name:   vn,
			pub:    vPub,
			weight: w,
			dRoles: dRoles,
		})
		out.normVoters = append(out.normVoters, vn)
		return nil
	}

	for _, rawVoter := range explicitVoters {
		vn := normalizeMemberName(rawVoter)
		if vn == "" || vn == RoleCoordinator {
			return nil, fmt.Errorf("invalid voter %q (independent resolver @coordinator cannot vote)", rawVoter)
		}
		if err := addVoter(rawVoter, vn); err != nil {
			return nil, err
		}
	}
	if len(out.normVoters) > maxAccordVoters {
		return nil, fmt.Errorf("accord supports at most %d non-coordinator voters (got %d)", maxAccordVoters, len(out.normVoters))
	}

	for _, rawTN := range req.DeriveFromTasks {
		tn := sanitizeName(rawTN)
		if tn == "" || slices.Contains(out.normDeriveTasks, tn) {
			continue
		}
		tRec, exists := ls.aggregate.LookupTask(tn)
		if !exists || tRec == nil {
			return nil, fmt.Errorf("derive_from_tasks task %q not found", rawTN)
		}
		out.normDeriveTasks = append(out.normDeriveTasks, tn)
		candidates := make([]string, 0, 1+len(tRec.RequiredWitnesses)+len(tRec.Reviews))
		if tRec.Assignee != "" {
			candidates = append(candidates, tRec.Assignee)
		}
		candidates = append(candidates, tRec.RequiredWitnesses...)
		for _, r := range tRec.Reviews {
			if r.Witness != "" {
				candidates = append(candidates, r.Witness)
			}
		}
		for _, cand := range candidates {
			if len(out.normVoters) >= maxAccordVoters {
				break
			}
			vn := normalizeMemberName(cand)
			if vn == "" || vn == RoleCoordinator || slices.Contains(out.normVoters, vn) {
				continue
			}
			mem, ok := ls.aggregate.LookupMember(vn)
			if !ok || mem == nil || mem.State == MemberStateKilled {
				continue
			}
			vVault := ls.memberVaultLocked(vn)
			if vVault == nil {
				continue
			}
			if _, hasID, _ := vVault.PublicKey(vn); !hasID {
				continue
			}
			if err := addVoter(cand, vn); err != nil {
				return nil, err
			}
		}
	}
	if len(out.normVoters) == 0 {
		return nil, fmt.Errorf("voters resolved to empty set (need 1..%d active non-coordinator members)", maxAccordVoters)
	}

	if req.AllowSuccessors && len(req.SuccessorSpecs) > 0 {
		out.normSuccessorSpecs = cloneProtocolSpecs(req.SuccessorSpecs)
		for i := range out.normSuccessorSpecs {
			if out.normSuccessorSpecs[i].Version == 0 {
				out.normSuccessorSpecs[i].Version = nex.ProtocolVersionV2
			}
		}
		comm, cErr := nex.SuccessorSpecsCommitment(out.normSuccessorSpecs)
		if cErr != nil {
			return nil, fmt.Errorf("invalid successor_specs: %w", cErr)
		}
		out.successorCommitment = comm
	}

	for i, o := range req.Options {
		optID := sanitizeName(o.ID)
		guardOpt, hasGuard := lookupOptionGuard(req.OptionGuards, o.ID, optID)
		bindingOpt, hasBinding := lookupOptionBinding(req.OptionBindings, o.ID, optID)
		extraRolesOpt := lookupOptionExtraRoles(req.OptionExtraRoles, o.ID, optID)
		var guardPtr *nex.OptionGuard
		if hasGuard {
			guardPtr = &guardOpt
		}
		var bindingPtr *nex.OptionBinding
		if hasBinding {
			bindingPtr = &bindingOpt
		} else if out.successorCommitment != "" {
			disp := strings.ToLower(strings.TrimSpace(o.Disposition))
			if disp == "" {
				disp = mapDisposition(optID)
			}
			if disp == "continue" || disp == "retry" {
				bindingPtr = &nex.OptionBinding{
					Kind:        nex.BindingDisposition,
					Disposition: disp,
					ActionHash:  out.successorCommitment,
				}
			}
		}
		if bindingPtr != nil && bindingPtr.Kind == nex.BindingDisposition && bindingPtr.ActionHash == "" && out.successorCommitment != "" {
			d := strings.ToLower(strings.TrimSpace(bindingPtr.Disposition))
			if d == "" {
				d = strings.ToLower(strings.TrimSpace(o.Disposition))
				if d == "" {
					d = mapDisposition(optID)
				}
			}
			if d == "continue" || d == "retry" {
				bCopy := *bindingPtr
				bCopy.ActionHash = out.successorCommitment
				bindingPtr = &bCopy
			}
		}
		opt, cleanSpec, err := ls.buildAccordOptionLocked(gateID, coordPub, o, uint32(i+1), guardPtr, bindingPtr, extraRolesOpt)
		if err != nil {
			return nil, fmt.Errorf("option %q: %w", o.ID, err)
		}
		out.nexOptions = append(out.nexOptions, opt)
		out.normOpts = append(out.normOpts, cleanSpec)
	}
	out.mandatoryRoles = normalizeRoleRequirements(req.MandatoryRoles)
	return out, nil
}

func (ls *liveSwarm) applyAccordProposalPolicyLocked(rec *AccordRecord, req OpenAccordRequest, genesisCount int, now time.Time) bool {
	if rec == nil || !req.AllowProposals {
		return false
	}
	var deadline time.Time
	if req.ProposalDeadlineSeconds > 0 {
		deadline = now.Add(time.Duration(req.ProposalDeadlineSeconds) * time.Second)
	}
	requireClose := req.RequireProposalClose || IsV3AccordPrivacy(rec.Privacy)
	if !requireClose && req.MinProposals <= 0 && deadline.IsZero() && !IsV3AccordPrivacy(rec.Privacy) {
		return false
	}
	rec.ProposalPolicy = &AccordProposalPolicy{
		RequireClose:           requireClose,
		MinProposals:           req.MinProposals,
		Deadline:               deadline,
		GenesisOptions:         genesisCount,
		Closed:                 false,
		FreezePhase:            rec.FreezePhase,
		FreezeCommitmentDigest: rec.FreezeCommitmentDigest,
		ThresholdT:             rec.ThresholdT,
		ThresholdN:             rec.ThresholdN,
	}
	key := accordCacheKey(ls.aggregate.SwarmID(), rec.AccordID)
	accordProposalMeta.Store(key, &accordProposalPolicy{
		requireClose:   requireClose,
		minProposals:   req.MinProposals,
		deadline:       deadline,
		genesisOptions: genesisCount,
	})
	v3.DefaultAccordSupport().StoreProposal(key, v3.ProposalPolicy{
		RequireClose:   requireClose,
		MinProposals:   req.MinProposals,
		Deadline:       deadline,
		GenesisOptions: genesisCount,
	})
	return true
}

func (ls *liveSwarm) collectAccordWakeTargetsLocked(voters []string) []accordWakeTarget {
	var wakes []accordWakeTarget
	for _, vn := range voters {
		if vm := ls.aggregate.Member(vn); vm != nil && vm.State != MemberStateKilled {
			wakes = append(wakes, accordWakeTarget{vn, vm.ConversationID, vm.ModelEnum})
		}
	}
	return wakes
}

func (ls *liveSwarm) resolveV3ThresholdAuthoritiesNamedLocked(raw []string, voters []accordVoterEntry, coordPub nex.Public) ([]nex.Public, map[string]string, error) {
	seen := make(map[string]bool)
	var pubs []nex.Public
	actorToMember := make(map[string]string)
	addPub := func(memberName string, p nex.Public) {
		id := p.ID()
		if !seen[id] {
			seen[id] = true
			pubs = append(pubs, p)
			actorToMember[id] = memberName
		}
	}
	if len(raw) > 0 {
		for _, entry := range raw {
			mn := normalizeMemberName(entry)
			if mn == "" {
				return nil, nil, fmt.Errorf("invalid threshold authority %q", entry)
			}
			var (
				pub nex.Public
				ok  bool
				err error
			)
			if mn == RoleCoordinator {
				_, pub, ok, err = ls.vault.Identity(RoleCoordinator)
			} else {
				mem := ls.aggregate.Member(mn)
				if mem == nil || mem.State == MemberStateKilled {
					return nil, nil, fmt.Errorf("threshold authority @%s is not an active swarm member", mn)
				}
				pub, ok, err = ls.memberVaultLocked(mn).PublicKey(mn)
			}
			if err != nil || !ok {
				return nil, nil, fmt.Errorf("threshold authority @%s identity missing", mn)
			}
			addPub(mn, pub)
		}
	} else {
		for _, ve := range voters {
			addPub(ve.name, ve.pub)
		}
		if len(pubs) < 2 {
			addPub(RoleCoordinator, coordPub)
		}
	}
	if len(pubs) < 2 {
		return nil, nil, errors.New("threshold_paillier requires at least 2 distinct threshold authorities")
	}
	return pubs, actorToMember, nil
}

// openV3AccordInternal initializes a Nexum v3 TwoPhaseSealedAccord or (t,n)-Threshold
// Paillier Accord, either from a pre-distributed external pure-public ThresholdPublicBundle
// (zero single-host private-key custody) or via split per-member local custodians, registers
// its AccordGate on GoalPlan, persists AccordRecord, and wakes voters.
func (m *Manager) openV3AccordInternal(ls *liveSwarm, gateID string, privacy nex.BallotPrivacy, req OpenAccordRequest) (*AccordRecord, error) {
	if !req.AllowProposals && len(req.Options) < 1 {
		return nil, errors.New("at least one option is required when allow_proposals is false")
	}
	if len(req.Options) > maxAccordOptions {
		return nil, fmt.Errorf("accord supports at most %d options (got %d)", maxAccordOptions, len(req.Options))
	}
	if req.AllowVeto || req.VetoOverridable {
		return nil, fmt.Errorf("v3 %s Accords do not support blocking vetoes (use NXOR01 dissent ballots)", privacy)
	}

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for OpenAccord: %w", sErr)
	}
	defer releaseStores()

	ls.mu.Lock()
	if ls.aggregate.Accords().Has(gateID) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord gate %q already exists", gateID)
	}
	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		ls.mu.Unlock()
		return nil, errors.New("coordinator identity missing")
	}
	inputs, inErr := m.resolveAccordInputsLocked(ls, stores, gateID, coordPub, req)
	if inErr != nil {
		ls.mu.Unlock()
		return nil, inErr
	}
	swarmID := ls.aggregate.SwarmID()
	goalID := ls.aggregate.NexumGoalID()
	_, _, minAppCount, minAppW, ballotMode, tieBreak := resolveAccordQuorumDefaults(req, len(inputs.normVoters), inputs.totalWeight, nex.TieBreakDeadlock)

	thresholdEnabled := privacy == BallotPrivacyThresholdPaillier || req.ThresholdEnabled || req.Threshold >= 2 || len(req.ThresholdAuthorities) >= 2 || req.ThresholdPublicBundle != nil
	var (
		threshPubs          []nex.Public
		actorToMember       map[string]string
		externalPubBundle   *ThresholdPublicBundle
		localSwarmSplitMode bool
	)
	if thresholdEnabled {
		if req.ThresholdPublicBundle != nil {
			externalPubBundle = req.ThresholdPublicBundle.Clone()
			if len(externalPubBundle.Authorities) < 2 {
				ls.mu.Unlock()
				return nil, fmt.Errorf("%w: ThresholdPublicBundle requires at least 2 authorities", ErrV3ThresholdBundleRequired)
			}
			threshPubs = make([]nex.Public, len(externalPubBundle.Authorities))
			for i, ta := range externalPubBundle.Authorities {
				threshPubs[i] = nex.Public{
					Signing:    slices.Clone(ta.Public.Signing),
					Encryption: slices.Clone(ta.Public.Encryption),
				}
			}
			localSwarmSplitMode = false
		} else {
			var tErr error
			threshPubs, actorToMember, tErr = ls.resolveV3ThresholdAuthoritiesNamedLocked(req.ThresholdAuthorities, inputs.voterEntries, coordPub)
			if tErr != nil {
				ls.mu.Unlock()
				return nil, tErr
			}
			localSwarmSplitMode = true
		}
	}

	v3Voters := make([]nex.TwoPhaseVoter, len(inputs.voterEntries))
	proposers := make([]string, len(inputs.voterEntries))
	participants := slices.Clone(inputs.participants)
	seenPart := make(map[string]bool, len(participants))
	for _, p := range participants {
		seenPart[p.ID()] = true
	}
	for _, tp := range threshPubs {
		if !seenPart[tp.ID()] {
			seenPart[tp.ID()] = true
			participants = append(participants, tp)
		}
	}
	for i, ve := range inputs.voterEntries {
		id := ve.pub.ID()
		v3Voters[i] = nex.TwoPhaseVoter{
			Actor:       id,
			Weight:      ve.weight,
			DomainRoles: ve.dRoles,
		}
		proposers[i] = id
	}
	maxOpts := len(inputs.nexOptions)
	if req.AllowProposals {
		maxOpts = maxAccordOptions
	}
	purpose := truncateText(nonEmpty(req.Purpose, "Collective decision "+gateID), 240)
	v3Req := V3AccordOpenRequest{
		SwarmID:               swarmID,
		GateID:                gateID,
		Nonce:                 sanitizeName("accord-" + gateID),
		Purpose:               purpose,
		Scope:                 "swarm/accord/" + gateID,
		Privacy:               privacy,
		ThresholdEnabled:      thresholdEnabled,
		Threshold:             req.Threshold,
		ThresholdBits:         req.ThresholdBits,
		ThresholdPublicBundle: externalPubBundle,
		LocalSwarmSplitMode:   localSwarmSplitMode,
		PaillierBits:          req.PaillierBits,
		Participants:          participants,
		AuthorizedProposers:   proposers,
		AuthorizedAttesters:   []string{coordPub.ID()},
		FreezeAuthority:       coordPub.ID(),
		TallyAuthority:        coordPub.ID(),
		ThresholdAuthorities:  threshPubs,
		Voters:                v3Voters,
		Evidence:              inputs.evidenceSlots,
		GenesisOptions:        inputs.nexOptions,
		MinProposals:          req.MinProposals,
		MaxOptions:            maxOpts,
		ProposalCloseAt:       req.ProposalCloseAt,
		BallotMode:            ballotMode,
		TieBreak:              tieBreak,
		MinApprovalCount:      minAppCount,
		MinApprovalWeight:     minAppW,
		MandatoryRoles:        inputs.mandatoryRoles,
	}
	ls.mu.Unlock()

	v3Committed := false
	defer func() {
		if !v3Committed {
			m.wipeLocalAuthorityCustodians(swarmID, gateID)
		}
	}()

	if thresholdEnabled && externalPubBundle == nil {
		if req.ThresholdBits > 0 && req.ThresholdBits < 3072 {
			return nil, fmt.Errorf("threshold_bits (%d) must be >= 3072 for TwoPhaseSealedAccord", req.ThresholdBits)
		}
		dkg, dErr := NewThresholdDKGCustody(req.ThresholdBits, req.Threshold, threshPubs)
		if dErr != nil {
			return nil, fmt.Errorf("threshold Paillier DKG: %w", dErr)
		}
		defer dkg.WipeUndetached()

		pubBundle, bErr := dkg.PublicBundle()
		if bErr != nil {
			return nil, fmt.Errorf("threshold public bundle: %w", bErr)
		}
		detached := make(map[string]*ThresholdAuthorityCustodian, len(pubBundle.Authorities))
		for _, ta := range pubBundle.Authorities {
			mn, ok := actorToMember[ta.Actor]
			if !ok {
				return nil, fmt.Errorf("threshold authority %s has no local member mapping", ta.Actor)
			}
			cust, taken := dkg.TakeCustodian(ta.Actor)
			if !taken || cust == nil {
				for _, dc := range detached {
					dc.Wipe()
				}
				return nil, fmt.Errorf("threshold DKG missing custodian for @%s", mn)
			}
			detached[mn] = cust
		}
		dkg.WipeUndetached()
		m.storeLocalAuthorityCustodians(swarmID, gateID, detached)
		v3Req.ThresholdPublicBundle = pubBundle
		v3Req.Threshold = pubBundle.Threshold
	}

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	v3Mgr := m.V3Accords()
	v3Rec, oErr := v3Mgr.OpenAccord(v3Req)
	if oErr != nil {
		return nil, oErr
	}
	defer func() {
		if !v3Committed {
			v3Mgr.DeleteAccord(swarmID, gateID)
		}
	}()
	h := uint64(1)
	for _, ah := range inputs.attestHandoffs {
		ho := ah.handoff
		if updated, _, aErr := v3Mgr.AttestEvidence(swarmID, gateID, coordID, nex.AttestPayload{EvidenceID: ah.slotID, Handoff: &ho}, h); aErr != nil {
			return nil, fmt.Errorf("v3 attest evidence %q: %w", ah.slotID, aErr)
		} else {
			v3Rec = updated
			h++
		}
	}
	for _, ap := range inputs.attestProtocols {
		pb := ap.bundle
		if updated, _, aErr := v3Mgr.AttestEvidence(swarmID, gateID, coordID, nex.AttestPayload{EvidenceID: ap.slotID, Protocol: &pb}, h); aErr != nil {
			return nil, fmt.Errorf("v3 attest protocol evidence %q: %w", ap.slotID, aErr)
		} else {
			v3Rec = updated
			h++
		}
	}
	if !req.AllowProposals {
		updated, _, fErr := v3Mgr.FreezeProposals(swarmID, gateID, coordID, 0)
		if fErr != nil {
			return nil, fmt.Errorf("freeze fixed genesis options on v3 accord %q: %w", gateID, fErr)
		}
		v3Rec = updated
		h++
	}

	ls.mu.Lock()
	if ls.aggregate.Accords().Has(gateID) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord gate %q already exists", gateID)
	}
	var allowedOpts []string
	if !req.AllowProposals {
		for _, o := range v3Rec.Options {
			allowedOpts = append(allowedOpts, o.ID)
		}
	}
	planRev := nex.PlanRevision{
		GoalID:    goalID,
		Head:      ls.aggregate.NexumPlanHead(),
		Planner:   coordPub.ID(),
		RequestID: sanitizeName("add-gate-" + gateID),
		Gates: []nex.AccordGate{
			{
				ID:             gateID,
				GoalID:         goalID,
				AccordID:       v3Rec.AccordID,
				Purpose:        purpose,
				AllowedOptions: allowedOpts,
			},
		},
	}
	newPlanHead, gErr := stores.Goals.Apply(planRev, nex.Sign(coordID, nex.PlanSignatureDomain, planRev))
	if gErr != nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("register AccordGate %q on GoalPlan: %w", gateID, gErr)
	}
	ls.aggregate.InstallPlanHead(newPlanHead)

	autoResolve := true
	if req.AutoResolve != nil {
		autoResolve = *req.AutoResolve
	}
	now := time.Now().UTC()
	normDomain := normalizeChannelName(req.Domain)
	head := v3Rec.SpecDigest
	freezeDigest := ""
	if v3Rec.Freeze != nil && v3Rec.Freeze.CommitmentDigest != "" {
		freezeDigest = v3Rec.Freeze.CommitmentDigest
		head = freezeDigest
	}
	consensusMode := "two_phase_sealed"
	if v3Rec.ThresholdEnabled {
		if v3Rec.ZeroSingleHostCustody {
			consensusMode = "threshold_paillier"
		} else {
			consensusMode = "threshold_paillier_local_split"
		}
	}
	policyHash := strings.TrimSpace(req.policyHashOverride)
	if policyHash == "" {
		policyHash = v3Rec.SpecDigest
	}
	guardStatuses := v3GuardStatusesFromFacts(v3Rec.Options, v3Rec.AttestedEvidence)
	normOpts := v3RecordToAccordOptionSpecs(v3Rec.Options)
	if len(normOpts) == 0 && len(inputs.normOpts) > 0 {
		normOpts = inputs.normOpts
	}

	attestCount := uint64(len(inputs.evidenceSlots))
	voterSlots := uint64(len(inputs.normVoters))
	voteWindow := voterSlots*2 + attestCount + 32
	if voteWindow < 50 {
		voteWindow = 50
	}
	proposalBy := uint64(0)
	if req.AllowProposals {
		proposalBy = attestCount + max(voterSlots+20, 20)
	}
	voteBy := max(proposalBy, attestCount) + voteWindow
	resolveBy := voteBy + 40

	rec := &AccordRecord{
		GateID:                  gateID,
		AccordID:                v3Rec.AccordID,
		Purpose:                 purpose,
		Domain:                  normDomain,
		Privacy:                 privacy,
		BallotMode:              ballotMode,
		AllowProposals:          req.AllowProposals,
		AllowVeto:               false,
		AutoResolve:             autoResolve,
		Voters:                  inputs.normVoters,
		SubcommitteeMembers:     inputs.normSubcommittee,
		DeriveFromTasks:         inputs.normDeriveTasks,
		RevealRationaleAuthors:  req.RevealRationaleAuthors,
		PolicyHash:              policyHash,
		PromotedFromGateID:      req.promotedFromGateID,
		PromotedFromAccordID:    req.promotedFromAccordID,
		PromotedFromHead:        req.promotedFromHead,
		PromotedFromOutcomeHash: req.promotedFromOutcomeHash,
		Weights:                 inputs.voterWeights,
		VoterRoles:              inputs.voterRoles,
		MandatoryRoles:          inputs.mandatoryRoles,
		EvidenceTasks:           inputs.normEvidenceTasks,
		EvidenceProtocols:       inputs.normEvidenceProtocols,
		AutoActuateBinding:      req.AutoActuateBinding,
		AllowSuccessors:         req.AllowSuccessors,
		SuccessorSpecs:          inputs.normSuccessorSpecs,
		Options:                 normOpts,
		GuardStatuses:           guardStatuses,
		Phase:                   nex.AccordPhaseOpen,
		Head:                    head,
		Height:                  h,
		ProposalByHeight:        proposalBy,
		VoteByHeight:            voteBy,
		ResolveByHeight:         resolveBy,
		ProtocolVersion:         nex.ProtocolVersionV3,
		ConsensusMode:           consensusMode,
		ThresholdT:              v3Rec.Threshold,
		ThresholdN:              v3Rec.TotalAuthorities,
		MinProposals:            req.MinProposals,
		FreezePhase:             v3Rec.Phase,
		FreezeCommitmentDigest:  freezeDigest,
		CreatedAt:               now,
		UpdatedAt:               now,
	}
	ls.aggregate.Touch(now)

	proposalGuarded := ls.applyAccordProposalPolicyLocked(rec, req, len(normOpts), now)
	if err := ls.aggregate.Accords().Open(rec); err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	var optNames []string
	for _, o := range normOpts {
		optNames = append(optNames, o.ID)
	}
	privacyLabel := "v3 TwoPhase SEALED Paillier (NXOR01 CDS94)"
	if v3Rec.ThresholdEnabled {
		if v3Rec.ZeroSingleHostCustody {
			privacyLabel = fmt.Sprintf("v3 (%d,%d)-Threshold Paillier DKG (zero single-host custody)", v3Rec.Threshold, v3Rec.TotalAuthorities)
		} else {
			privacyLabel = fmt.Sprintf("v3 (%d,%d)-Threshold Paillier (split local authority shares; requires %d independent authority partials)", v3Rec.Threshold, v3Rec.TotalAuthorities, v3Rec.Threshold)
		}
	}
	openText := fmt.Sprintf("Opened %s Accord %q — options=[%s], voters=[@%s]: %s",
		privacyLabel, gateID, strings.Join(optNames, ", "), strings.Join(inputs.normVoters, ", @"), purpose)
	if len(inputs.deferredEvidence) > 0 {
		openText += fmt.Sprintf(" (deferred evidence pending: [%s])", strings.Join(inputs.deferredEvidence, ", "))
	}
	meta := map[string]string{
		"accord_id":        shortStr(v3Rec.AccordID, 16),
		"privacy":          string(privacy),
		"protocol_version": fmt.Sprintf("%d", nex.ProtocolVersionV3),
		"freeze_phase":     string(v3Rec.Phase),
	}
	if v3Rec.ThresholdEnabled {
		meta["threshold"] = fmt.Sprintf("%d/%d", v3Rec.Threshold, v3Rec.TotalAuthorities)
		meta["custody_mode"] = v3Rec.CustodyMode
		meta["zero_single_host_custody"] = fmt.Sprintf("%t", v3Rec.ZeroSingleHostCustody)
	}
	if normDomain != "" {
		meta["domain"] = normDomain
		meta["channel"] = "domain:" + normDomain
	}
	if len(inputs.deferredEvidence) > 0 {
		meta["deferred_evidence"] = strings.Join(inputs.deferredEvidence, ",")
	}
	accordChannel := ""
	if normDomain != "" {
		accordChannel = "domain:" + normDomain
	}
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_opened",
		Author:       RoleCoordinator,
		Mentions:     inputs.normVoters,
		AccordGateID: gateID,
		Channel:      accordChannel,
		Text:         openText,
		ReceiptHash:  head,
		Head:         head,
		Meta:         meta,
	})
	_ = ls.persistAccordDirtyLocked(gateID)
	v3Committed = true
	cp := cloneAccord(rec)
	wakes := ls.collectAccordWakeTargetsLocked(inputs.normVoters)
	ls.mu.Unlock()

	wakeReason := formatAccordOpenWake(privacyLabel, gateID, optNames, req.AllowProposals, proposalGuarded)
	for _, wp := range wakes {
		m.waker.Schedule(swarmID, wp.name, wp.conv, wp.model, entry.Seq, wakeReason)
	}
	return cp, nil
}

func formatAccordOpenWake(privacyLabel, gateID string, optNames []string, allowProposals, proposalGuarded bool) string {
	optsStr := strings.Join(optNames, ", ")
	if allowProposals && proposalGuarded {
		return fmt.Sprintf(
			"propose options on %s Accord %q (options=[%s]) via nex_accord_propose(gate_id=%q, id=\"<slug>\", title=\"...\"); voting via nex_accord_vote(gate_id=%q, option_id=\"<choice>\", rationale=\"...\") opens once proposals close",
			privacyLabel, gateID, optsStr, gateID, gateID,
		)
	}
	msg := fmt.Sprintf(
		"cast %s ballot on Accord %q (options=[%s]) via nex_accord_vote(gate_id=%q, option_id=\"<choice>\", rationale=\"...\")",
		privacyLabel, gateID, optsStr, gateID,
	)
	if allowProposals {
		msg += fmt.Sprintf(" or propose first via nex_accord_propose(gate_id=%q, id=\"<slug>\", title=\"...\")", gateID)
	}
	return msg
}

// AttestAccordEvidence attests a finalized upstream TaskHandoff onto an open Accord
// whose EvidenceSlot was declared upfront with RequiredAttester (deferred attestation).
// Runs heavy verification, AccordStore.Transact, and AutoResolve off ls.mu under a per-accord lock.
func (m *Manager) AttestAccordEvidence(swarmID, callerConvID, gateID, taskName string) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may attest deferred Accord evidence")
	}
	gID := sanitizeName(gateID)
	tn := sanitizeName(taskName)
	if gID == "" || tn == "" {
		return nil, errors.New("gate_id and task_name are required")
	}

	releaseOperation, operationErr := m.lockAccordOperation(ls, gID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	ls.mu.RLock()
	rec, ok := ls.aggregate.Accords().Lookup(gID)
	if !ok {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q not found", gID)
	}
	isV3 := IsV3AccordPrivacy(rec.Privacy)
	phase := rec.Phase
	accordID := rec.AccordID
	isTaskSlot := slices.Contains(rec.EvidenceTasks, tn)
	protoEp, isProto := ls.findEvidenceProtocolSlotLocked(rec, taskName)
	cpInitial := cloneAccord(rec)
	ls.mu.RUnlock()

	if isV3 {
		targetSlot := tn
		if isProto {
			targetSlot = protoEp.ID
		}
		if phase != nex.AccordPhaseOpen {
			if v3Rec, vErr := m.V3Accords().Record(ls.swarmID, gID); vErr == nil {
				for _, ev := range v3Rec.AttestedEvidence {
					if ev.EvidenceID == targetSlot || ev.EvidenceID == tn {
						return cpInitial, nil
					}
				}
			}
		}
		applied, wakes, wakeSeq, wakeReason, aErr := m.attestV3AccordEvidenceOffLock(ls, gID, taskName)
		if applied {
			ls.mu.Lock()
			_ = ls.persistAccordDirtyLocked(gID)
			ls.mu.Unlock()
		}
		if aErr != nil {
			return nil, aErr
		}
		for _, wp := range wakes {
			m.waker.Schedule(ls.swarmID, wp.name, wp.conv, wp.model, wakeSeq, wakeReason)
		}
		ls.mu.RLock()
		cur := ls.aggregate.Accords().Record(gID)
		if cur == nil {
			ls.mu.RUnlock()
			return cpInitial, nil
		}
		cp := cloneAccord(cur)
		ls.mu.RUnlock()
		return cp, nil
	}

	if phase != nex.AccordPhaseOpen && (isTaskSlot || isProto) {
		if stores, _, releaseStores, sErr := ls.residency.Acquire(); sErr == nil {
			view, vErr := stores.Accords.View(accordID)
			releaseStores()
			if vErr == nil {
				targetSlot := tn
				if isProto {
					targetSlot = protoEp.ID
				}
				for _, ev := range view.Evidence {
					if ev.EvidenceID == targetSlot || ev.EvidenceID == tn {
						return cpInitial, nil
					}
				}
			}
		}
	}

	var applied bool
	if isTaskSlot {
		applied, err = m.attestAccordEvidenceOffLock(ls, gID, tn)
	} else if isProto {
		applied, err = m.attestProtocolBundleEvidenceOffLock(ls, gID, taskName)
	} else {
		applied, err = m.attestAccordEvidenceOffLock(ls, gID, tn)
	}
	if applied {
		ls.mu.Lock()
		_ = ls.persistAccordDirtyLocked(gID)
		ls.mu.Unlock()
	}
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	cur := ls.aggregate.Accords().Record(gID)
	if cur == nil {
		ls.mu.RUnlock()
		return cpInitial, nil
	}
	cp := cloneAccord(cur)
	ls.mu.RUnlock()
	return cp, nil
}

// attestDeferredAccordsForTaskLocked scans open Accords for any deferred EvidenceSlot
// matching taskName, then releases ls.mu so AccordStore.Transact and optional quorum
// AutoResolve execute under per-accord mutexes without stalling unrelated swarm ops.
// Caller MUST hold ls.mu on entry; ls.mu is held on return.
func (m *Manager) attestDeferredAccordsForTaskLocked(ls *liveSwarm, taskName string) ([]string, error) {
	tn := sanitizeName(taskName)
	if tn == "" || !ls.aggregate.Accords().HasOpen() {
		return nil, nil
	}
	tRec := ls.aggregate.Task(tn)
	taskProtoID := ""
	if tRec != nil {
		taskProtoID = strings.ToLower(strings.TrimSpace(tRec.ProtocolID))
	}
	type deferredSlot struct {
		slotKey string
		isTask  bool
	}
	type deferredGate struct {
		gateID string
		isV3   bool
		slots  []deferredSlot
	}
	var targets []deferredGate
	for _, gid := range ls.aggregate.Accords().Order() {
		rec := ls.aggregate.Accords().Record(gid)
		if rec == nil || rec.Phase != nex.AccordPhaseOpen {
			continue
		}
		var slots []deferredSlot
		if slices.Contains(rec.EvidenceTasks, tn) {
			slots = append(slots, deferredSlot{slotKey: tn, isTask: true})
		}
		for _, ep := range rec.EvidenceProtocols {
			if ep.TaskName == tn || (taskProtoID != "" && strings.ToLower(ep.ProtocolID) == taskProtoID) {
				slots = append(slots, deferredSlot{slotKey: ep.ID, isTask: false})
			}
		}
		if len(slots) > 0 {
			targets = append(targets, deferredGate{
				gateID: rec.GateID,
				isV3:   IsV3AccordPrivacy(rec.Privacy),
				slots:  slots,
			})
		}
	}
	if len(targets) == 0 {
		return nil, nil
	}

	ls.mu.Unlock()
	defer ls.mu.Lock()

	var attestedGates []string
	var firstErr error
	for _, tg := range targets {
		releaseOperation, operationErr := m.lockAccordOperation(ls, tg.gateID)
		if operationErr != nil {
			return attestedGates, operationErr
		}
		gateAttested := false
		for _, sl := range tg.slots {
			ls.mu.RLock()
			cur := ls.aggregate.Accords().Record(tg.gateID)
			isOpen := cur != nil && cur.Phase == nex.AccordPhaseOpen
			ls.mu.RUnlock()
			if !isOpen {
				break
			}
			var (
				applied bool
				err     error
			)
			if tg.isV3 {
				var wakes []accordWakeTarget
				var wakeSeq uint64
				var wakeReason string
				applied, wakes, wakeSeq, wakeReason, err = m.attestV3AccordEvidenceOffLock(ls, tg.gateID, sl.slotKey)
				if len(wakes) > 0 && m != nil {
					swarmID := ls.swarmID
					waker := m.waker
					go func() {
						for _, wp := range wakes {
							waker.Schedule(swarmID, wp.name, wp.conv, wp.model, wakeSeq, wakeReason)
						}
					}()
				}
			} else if sl.isTask {
				applied, err = m.attestAccordEvidenceOffLock(ls, tg.gateID, sl.slotKey)
			} else {
				applied, err = m.attestProtocolBundleEvidenceOffLock(ls, tg.gateID, sl.slotKey)
			}
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
			} else if applied {
				gateAttested = true
			}
		}
		if gateAttested {
			ls.mu.Lock()
			_ = ls.persistAccordDirtyLocked(tg.gateID)
			ls.mu.Unlock()
			attestedGates = append(attestedGates, tg.gateID)
		}
		releaseOperation()
	}
	return attestedGates, firstErr
}

// attestAccordEvidenceOffLock attests a single finalized task onto an open Accord via
// AccordStore.Transact completely off ls.mu, then updates state & runs AutoResolve off ls.mu.
// Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (m *Manager) attestAccordEvidenceOffLock(ls *liveSwarm, gateID, taskName string) (bool, error) {
	gID := sanitizeName(gateID)
	tn := sanitizeName(taskName)

	ls.mu.RLock()
	rec, ok := ls.aggregate.Accords().Lookup(gID)
	if !ok || rec == nil {
		ls.mu.RUnlock()
		return false, fmt.Errorf("accord %q not found", gID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		phase := rec.Phase
		ls.mu.RUnlock()
		return false, fmt.Errorf("accord %q is already %s", rec.GateID, phase)
	}
	if !slices.Contains(rec.EvidenceTasks, tn) {
		ls.mu.RUnlock()
		return false, fmt.Errorf("task %q is not a declared evidence slot on accord %q", tn, rec.GateID)
	}
	tRec, exists := ls.aggregate.LookupTask(tn)
	if !exists || tRec.Result == nil {
		ls.mu.RUnlock()
		return false, fmt.Errorf("evidence task %q is not finalized yet", tn)
	}
	protoID := tRec.ProtocolID
	tOutcome := tRec.Outcome
	accordID := rec.AccordID
	h := rec.Height
	voteByHeight := rec.VoteByHeight
	totalEvidenceSlots := len(rec.EvidenceTasks) + len(rec.EvidenceProtocols)
	ls.mu.RUnlock()

	claimReq, claimSig, ok := ls.vault.Claim(protoID)
	if !ok {
		return false, fmt.Errorf("missing claim signature for evidence task %q", tn)
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return false, fmt.Errorf("acquire swarm stores for attest %q: %w", tn, err)
	}
	defer releaseStores()

	ho, err := stores.Coordination.ExportHandoff(claimReq, claimSig)
	if err != nil {
		return false, fmt.Errorf("export handoff for %q: %w", tn, err)
	}
	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return false, errors.New("coordinator identity missing")
	}

	if h < 1 {
		h = 1
	}
	if h >= voteByHeight {
		return false, fmt.Errorf("accord %q voting window closed; cannot attest %q", gID, tn)
	}

	accordScope := "swarm/accord/" + gID
	didApply := false
	txView, err := stores.Accords.Transact(accordID, h, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		for _, ev := range view.Evidence {
			if ev.EvidenceID == tn {
				return nex.AccordCommand{}, nil, false, nil
			}
		}
		cmd := newAccordCommand(accordID, view.Head, coordPub.ID(), "coordinator", accordScope, "attest", sanitizeName("attest-"+tn), h)
		hoCopy := ho
		cmd.Attest = &nex.AttestPayload{EvidenceID: tn, Handoff: &hoCopy}
		sig, err := nex.SignAccordCommand(coordID, cmd)
		if err != nil {
			return nex.AccordCommand{}, nil, false, err
		}
		didApply = true
		return cmd, sig, true, nil
	})
	if err != nil {
		return false, fmt.Errorf("nexum Accord attest %q on %q: %w", tn, gID, err)
	}
	if !didApply {
		return false, nil
	}

	guards := evaluateOptionGuardsFromView(txView)

	ls.mu.Lock()
	cur := ls.aggregate.Accords().Record(gID)
	if cur == nil {
		ls.mu.Unlock()
		return true, fmt.Errorf("accord %q disappeared during attest", gID)
	}
	now := time.Now().UTC()
	cur.Head = txView.Head
	if cur.Height < h+1 {
		cur.Height = h + 1
	}
	cur.UpdatedAt = now
	cur.GuardStatuses = guards
	ls.aggregate.Accords().RecordEvidence(gID, cur.Head, cur.Height, cur.GuardStatuses, now)
	ls.aggregate.Touch(now)
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_evidence_attested",
		Author:       RoleCoordinator,
		TaskName:     tn,
		AccordGateID: cur.GateID,
		Text:         fmt.Sprintf("Attested deferred verified TaskHandoff %q (outcome=%s) onto Accord %q", tn, tOutcome, cur.GateID),
		ReceiptHash:  txView.Head,
		Head:         txView.Head,
		Meta: map[string]string{
			"task_name": tn,
			"outcome":   string(tOutcome),
			"attested":  fmt.Sprintf("%d/%d", len(txView.Evidence), totalEvidenceSlots),
		},
	})
	shouldAutoResolve := false
	if cur.AutoResolve && cur.Phase == nex.AccordPhaseOpen {
		votedActors := make(map[string]bool, len(cur.Ballots))
		for _, b := range cur.Ballots {
			votedActors[b.Voter] = true
		}
		if len(votedActors) >= len(cur.Voters) {
			shouldAutoResolve = true
		}
	}
	ls.mu.Unlock()

	if shouldAutoResolve {
		spec, specErr := loadAccordSpecOffLock(ls.swarmID, stores, accordID)
		allEvidenceReady := len(txView.Evidence) >= totalEvidenceSlots
		if specErr == nil {
			allEvidenceReady = !hasPendingDeferredEvidence(spec, txView)
		}
		if allEvidenceReady {
			if err := m.resolveAccordOffLock(ls, gID, "automatic resolution once all ballots and deferred evidence were attested"); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}

// ProposeOptionRequest dynamically adds a candidate option on a public Accord before ProposalByHeight.
type ProposeOptionRequest struct {
	SwarmID             string                `json:"swarm_id"`
	CallerConvID        string                `json:"caller_conv_id"`
	GateID              string                `json:"gate_id"`
	Option              AccordOptionSpec      `json:"option"`
	Guard               *nex.OptionGuard      `json:"guard,omitempty"`
	Binding             *nex.OptionBinding    `json:"binding,omitempty"`
	ExtraMandatoryRoles []nex.RoleRequirement `json:"extra_mandatory_roles,omitempty"`
}

// ProposeAccordOption commits a signed proposal command on an open public Accord via AccordStore.Transact off ls.mu.
func (m *Manager) ProposeAccordOption(req ProposeOptionRequest) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	gateID := sanitizeName(req.GateID)

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	ls.mu.Lock()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if !slices.Contains(rec.Voters, caller) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("@%s is not an authorized proposer/voter on accord %q", caller, gateID)
	}
	if callerRec := ls.aggregate.Member(caller); callerRec == nil || callerRec.State == MemberStateKilled {
		ls.mu.Unlock()
		return nil, fmt.Errorf("proposer @%s is not an active swarm member", caller)
	}
	if !rec.AllowProposals {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q does not allow dynamic proposals", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q is already %s", gateID, rec.Phase)
	}
	vVault := ls.memberVaultLocked(caller)
	vPub, ok, err := vVault.PublicKey(caller)
	if err != nil || !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("proposer @%s identity missing", caller)
	}
	_, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		ls.mu.Unlock()
		return nil, errors.New("coordinator identity missing")
	}

	h := rec.Height
	if h < 2 {
		h = 2
	}
	if h >= rec.ProposalByHeight {
		ls.mu.Unlock()
		return nil, fmt.Errorf("proposal window closed for accord %q", gateID)
	}
	if rec.ProposalPolicy != nil && rec.ProposalPolicy.Closed {
		ls.mu.Unlock()
		return nil, fmt.Errorf("proposal window closed for accord %q", gateID)
	}
	propKey := accordCacheKey(ls.aggregate.SwarmID(), rec.AccordID)
	if rawPol, ok := accordProposalMeta.Load(propKey); ok {
		pol := rawPol.(*accordProposalPolicy)
		pol.mu.Lock()
		closed := pol.closed
		pol.mu.Unlock()
		if closed {
			ls.mu.Unlock()
			return nil, fmt.Errorf("proposal window closed for accord %q", gateID)
		}
	} else if pol, ok := v3.DefaultAccordSupport().Proposal(propKey); ok && pol.Closed {
		ls.mu.Unlock()
		return nil, fmt.Errorf("proposal window closed for accord %q", gateID)
	}

	opt, cleanSpec, err := ls.buildAccordOptionLocked(gateID, coordPub, req.Option, uint32(len(rec.Options)+1), req.Guard, req.Binding, req.ExtraMandatoryRoles)
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	if IsV3AccordPrivacy(rec.Privacy) {
		vID, _, ok, idErr := vVault.Identity(caller)
		if idErr != nil || !ok {
			ls.mu.Unlock()
			return nil, fmt.Errorf("proposer @%s identity missing", caller)
		}
		swarmID := ls.aggregate.SwarmID()
		ls.mu.Unlock()

		v3Rec, prop, pErr := m.V3Accords().ProposeOption(swarmID, gateID, vID, opt, 0)
		if pErr != nil {
			return nil, fmt.Errorf("nexum v3 Accord propose: %w", pErr)
		}

		ls.mu.Lock()
		defer ls.mu.Unlock()
		cur, exists := ls.aggregate.Accords().Lookup(gateID)
		if !exists {
			return nil, fmt.Errorf("accord %q disappeared during propose", gateID)
		}
		now := time.Now().UTC()
		rcpt := nex.Hash(prop)
		cur.Height = h + 1
		cur.Head = rcpt
		cur.FreezePhase = v3Rec.Phase
		cur.Options = append(cur.Options, cleanSpec)
		cur.GuardStatuses = v3GuardStatusesFromFacts(v3Rec.Options, v3Rec.AttestedEvidence)
		cur.UpdatedAt = now
		ls.aggregate.Accords().Propose(gateID, cleanSpec, cur.FreezePhase, cur.Head, cur.Height, cur.GuardStatuses, now)
		ls.aggregate.Touch(now)
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:         BoardKindCommitment,
			Action:       "accord_proposed",
			Author:       caller,
			AccordGateID: gateID,
			Text:         fmt.Sprintf("@%s proposed option %q (%s) on Accord %q", caller, cleanSpec.ID, cleanSpec.Title, gateID),
			ReceiptHash:  rcpt,
			Head:         rcpt,
		})
		_ = ls.persistAccordDirtyLocked(gateID)
		return cloneAccord(cur), nil
	}

	accordID := rec.AccordID
	ls.mu.Unlock()

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for propose: %w", sErr)
	}
	accordScope := "swarm/accord/" + gateID
	txView, err := stores.Accords.Transact(accordID, h, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		cmd := newAccordCommand(accordID, view.Head, vPub.ID(), "voter-"+sanitizeName(caller), accordScope, "propose", sanitizeName("propose-"+caller+"-"+opt.ID), h)
		cmd.Propose = &nex.ProposePayload{Option: opt}
		sig, err := vVault.SignAccordCommand(caller, cmd)
		if err != nil {
			return nex.AccordCommand{}, nil, false, err
		}
		return cmd, sig, true, nil
	})
	releaseStores()
	if err != nil {
		return nil, fmt.Errorf("nexum Accord propose: %w", err)
	}
	guards := evaluateOptionGuardsFromView(txView)

	ls.mu.Lock()
	defer ls.mu.Unlock()
	cur, exists := ls.aggregate.Accords().Lookup(gateID)
	if !exists {
		return nil, fmt.Errorf("accord %q disappeared during propose", gateID)
	}
	now := time.Now().UTC()
	cur.Height = h + 1
	cur.Head = txView.Head
	cur.Options = append(cur.Options, cleanSpec)
	cur.GuardStatuses = guards
	cur.UpdatedAt = now
	ls.aggregate.Accords().Propose(gateID, cleanSpec, cur.FreezePhase, cur.Head, cur.Height, cur.GuardStatuses, now)
	ls.aggregate.Touch(now)
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_proposed",
		Author:       caller,
		AccordGateID: gateID,
		Text:         fmt.Sprintf("@%s proposed option %q (%s) on Accord %q", caller, cleanSpec.ID, cleanSpec.Title, gateID),
		ReceiptHash:  txView.Head,
		Head:         txView.Head,
	})
	_ = ls.persistAccordDirtyLocked(gateID)
	return cloneAccord(cur), nil
}

// CloseProposalsRequest explicitly transitions an AllowProposals public Accord
// from its proposal phase to its voting phase (height >= ProposalByHeight) and
// wakes all voters with the finalized candidate option list.
type CloseProposalsRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id"`
	GateID       string `json:"gate_id"`
	Reason       string `json:"reason,omitempty"`
}

// CloseAccordProposals closes the dynamic proposal window on a public Accord and
// opens voting with the complete list of genesis + proposed options.
func (m *Manager) CloseAccordProposals(req CloseProposalsRequest) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may close Accord proposals")
	}
	gateID := sanitizeName(req.GateID)

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	ls.mu.Lock()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if !rec.AllowProposals {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q does not have a dynamic proposal window", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q is already %s", gateID, rec.Phase)
	}
	if len(rec.Options) == 0 {
		ls.mu.Unlock()
		return nil, fmt.Errorf("cannot close proposals for accord %q with zero options", gateID)
	}
	if IsV3AccordPrivacy(rec.Privacy) {
		coordID, _, ok, idErr := ls.vault.Identity(RoleCoordinator)
		if idErr != nil || !ok {
			ls.mu.Unlock()
			return nil, errors.New("coordinator identity missing")
		}
		swarmID := ls.aggregate.SwarmID()
		ls.mu.Unlock()
		v3Rec, freeze, fErr := m.V3Accords().FreezeProposals(swarmID, gateID, coordID, 0)
		ls.mu.Lock()
		if fErr != nil {
			ls.mu.Unlock()
			return nil, fmt.Errorf("freeze v3 accord proposals: %w", fErr)
		}
		cur, exists := ls.aggregate.Accords().Lookup(gateID)
		if !exists {
			ls.mu.Unlock()
			return nil, fmt.Errorf("accord %q not found", gateID)
		}
		rec = cur
		rec.Options = v3RecordToAccordOptionSpecs(v3Rec.Options)
		rec.GuardStatuses = v3GuardStatusesFromFacts(v3Rec.Options, v3Rec.AttestedEvidence)
		rec.FreezePhase = v3Rec.Phase
		rec.FreezeCommitmentDigest = freeze.CommitmentDigest
		rec.Head = freeze.CommitmentDigest
	}

	if rec.ProposalPolicy != nil {
		rec.ProposalPolicy.Closed = true
		rec.ProposalPolicy.FreezePhase = rec.FreezePhase
		rec.ProposalPolicy.FreezeCommitmentDigest = rec.FreezeCommitmentDigest
	} else {
		rec.ProposalPolicy = &AccordProposalPolicy{
			Closed:                 true,
			FreezePhase:            rec.FreezePhase,
			FreezeCommitmentDigest: rec.FreezeCommitmentDigest,
		}
	}
	closeKey := accordCacheKey(ls.aggregate.SwarmID(), rec.AccordID)
	if rawPol, ok := accordProposalMeta.Load(closeKey); ok {
		pol := rawPol.(*accordProposalPolicy)
		pol.mu.Lock()
		pol.closed = true
		pol.mu.Unlock()
	}
	v3.DefaultAccordSupport().CloseProposal(closeKey)
	if rec.Height < rec.ProposalByHeight {
		rec.Height = rec.ProposalByHeight
	}
	now := time.Now().UTC()
	rec.UpdatedAt = now
	ls.aggregate.Accords().CloseProposals(rec)
	ls.aggregate.Touch(now)

	var optNames []string
	for _, o := range rec.Options {
		optNames = append(optNames, o.ID)
	}
	reasonNote := strings.TrimSpace(req.Reason)
	text := fmt.Sprintf("Closed proposal window on Accord %q — voting now open on options=[%s]", gateID, strings.Join(optNames, ", "))
	if reasonNote != "" {
		text += fmt.Sprintf(" (%s)", reasonNote)
	}
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_proposals_closed",
		Author:       caller,
		Mentions:     rec.Voters,
		AccordGateID: gateID,
		Text:         text,
		Head:         rec.Head,
	})
	_ = ls.persistAccordDirtyLocked(gateID)
	cp := cloneAccord(rec)
	swarmID := ls.aggregate.SwarmID()
	type wakePair struct{ name, conv, model string }
	var wakes []wakePair
	for _, vn := range rec.Voters {
		if vm := ls.aggregate.Member(vn); vm != nil && vm.State != MemberStateKilled {
			wakes = append(wakes, wakePair{vn, vm.ConversationID, vm.ModelEnum})
		}
	}
	ls.mu.Unlock()

	wakeMsg := fmt.Sprintf("proposal window closed on Accord %q — cast ballot (options=[%s]) via nex_accord_vote(gate_id=%q, option_id=\"<choice>\", rationale=\"...\")",
		gateID, strings.Join(optNames, ", "), gateID)
	for _, wp := range wakes {
		m.waker.Schedule(swarmID, wp.name, wp.conv, wp.model, entry.Seq, wakeMsg)
	}
	return cp, nil
}

// CastBallotRequest submits a voter's ballot (plaintext or Paillier CDS94 sealed)
// and/or an optional bounded evidence-cited veto.
type CastBallotRequest struct {
	SwarmID         string                        `json:"swarm_id"`
	CallerConvID    string                        `json:"caller_conv_id"`
	GateID          string                        `json:"gate_id"`
	OptionID        string                        `json:"option_id,omitempty"` // shorthand single approval/dissent
	Position        nex.BallotPosition            `json:"position,omitempty"`  // approve (default) | dissent | abstain
	Choices         map[string]nex.BallotPosition `json:"choices,omitempty"`   // full per-option map (optional)
	FinalizeBallot  *bool                         `json:"finalize_ballot,omitempty"`
	VetoOptionID    string                        `json:"veto_option_id,omitempty"`
	VetoEvidenceIDs []string                      `json:"veto_evidence_ids,omitempty"`
	VetoReason      string                        `json:"veto_reason,omitempty"`
	Rationale       string                        `json:"rationale"`
}

// CastAccordBallot applies a voter's signed vote (and optional veto) atomically via
// AccordStore.Transact using the cached immutable AccordSpec (zero multi-MB disk
// Export/Prepare decrypts under ls.mu), keeping sealed Paillier ballot positions
// opaque until homomorphic resolution.
func (m *Manager) CastAccordBallot(req CastBallotRequest) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	gateID := sanitizeName(req.GateID)

	ls.mu.Lock()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q is already %s", gateID, rec.Phase)
	}
	if !slices.Contains(rec.Voters, caller) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("@%s is not an authorized voter on accord %q", caller, gateID)
	}
	if IsV3AccordPrivacy(rec.Privacy) {
		return m.castV3AccordBallotLocked(ls, rec, caller, gateID, req)
	}
	vVault := ls.memberVaultLocked(caller)
	vPub, ok, err := vVault.PublicKey(caller)
	if err != nil || !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("voter @%s identity missing", caller)
	}

	// Guard against premature ProposalByHeight closure on AllowProposals Accords.
	if err := checkProposalWindowBeforeVoteLocked(ls.aggregate.SwarmID(), rec); err != nil {
		ls.mu.Unlock()
		return nil, err
	}

	h := rec.Height
	if rec.ProposalByHeight > 0 && h < rec.ProposalByHeight {
		h = rec.ProposalByHeight
	}
	if h < 1 {
		h = 1
	}
	if h >= rec.VoteByHeight {
		ls.mu.Unlock()
		return nil, fmt.Errorf("voting window closed for accord %q", gateID)
	}

	// Load immutable AccordSpec from in-memory sync.Map cache (zero disk decrypts!).
	spec, err := m.loadAccordSpecLocked(ls, rec.AccordID)
	if err != nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("load accord spec: %w", err)
	}

	accordScope := "swarm/accord/" + gateID
	grantID := "voter-" + sanitizeName(caller)
	rationale := nonEmpty(req.Rationale, "voter ballot")
	rationaleSalt := ""
	rationaleHash := nex.Hash(rationale)
	var vetoReason string
	if rec.Privacy == nex.BallotPrivacySealedPaillier {
		saltHex, saltErr := newSealedRationaleSalt()
		if saltErr != nil {
			ls.mu.Unlock()
			return nil, saltErr
		}
		rationaleSalt = saltHex
		rationaleHash = ComputeSealedRationaleHash(rationaleSalt, rationale)
		vetoReason = strings.TrimSpace(req.VetoReason)
		if vetoReason == "" {
			vetoReason = "sealed accord veto"
		}
	} else {
		vetoReason = nonEmpty(req.VetoReason, rationale)
	}
	vetoReasonHash := nex.Hash(vetoReason)
	now := time.Now().UTC()

	// Build normalized choices map.
	explicitChoicesMap := len(req.Choices) > 0
	choices := make(map[string]nex.BallotPosition)
	for k, v := range req.Choices {
		if nk := sanitizeName(k); nk != "" {
			choices[nk] = v
		}
	}
	if opt := sanitizeName(req.OptionID); opt != "" {
		pos := req.Position
		if pos == "" {
			pos = nex.BallotApprove
		}
		choices[opt] = pos
	}
	vetoOpt := sanitizeName(req.VetoOptionID)
	if vetoOpt != "" && rec.Privacy == nex.BallotPrivacySealedPaillier {
		choices[vetoOpt] = nex.BallotDissent
	}
	finalizeOnly := false
	if len(choices) == 0 && vetoOpt == "" {
		if req.FinalizeBallot != nil && *req.FinalizeBallot &&
			rec.BallotMode == nex.BallotApproval &&
			slices.ContainsFunc(rec.Ballots, func(b AccordBallotRecord) bool { return b.Voter == caller }) {
			finalizeOnly = true
		} else {
			ls.mu.Unlock()
			return nil, errors.New("ballot requires option_id, choices, or veto_option_id")
		}
	}

	voterFinalized := true
	if rec.Privacy != nex.BallotPrivacySealedPaillier && rec.BallotMode == nex.BallotApproval && len(rec.Options) > 1 {
		if req.FinalizeBallot != nil {
			voterFinalized = *req.FinalizeBallot
		} else {
			voterFinalized = explicitChoicesMap
		}
	}

	// Snapshot Accord metadata and release ls.mu BEFORE CDS94 encryption, AccordStore.Transact,
	// KeyVault persistence, and any quorum AutoResolve so concurrent voters/workers never stall on ls.mu.
	accordID := rec.AccordID
	privacy := rec.Privacy
	allowVeto := rec.AllowVeto
	evidenceTasks := slices.Clone(rec.EvidenceTasks)
	prevPartCount, prevPartWeight := countAccordParticipation(rec)
	minPartCount := spec.Rules.MinParticipationCount
	if minPartCount == 0 {
		minPartCount = uint64(len(rec.Voters))
	}
	minPartWeight := spec.Rules.MinParticipationWeight
	quorumMetBefore := prevPartCount > 0 && prevPartCount >= minPartCount && prevPartWeight >= minPartWeight
	ls.mu.Unlock()

	var preSealed *nex.SealedBallotPayload
	var preOpenings map[string][]byte
	if privacy == nex.BallotPrivacySealedPaillier && len(choices) > 0 {
		encStart := time.Now()
		preSealed, preOpenings, err = nex.EncryptSealedBallotWithOpenings(spec, accordID, vPub.ID(), choices, nil, rationaleHash)
		if err != nil {
			return nil, fmt.Errorf("encrypt sealed ballot: %w", err)
		}
		telemetry.Default().Nexum.ObservePaillierEncrypt(time.Since(encStart))
	}

	// Acquire per-accord opLock AFTER parallelizable CDS94 encryption so concurrent voters
	// on the same Accord encrypt simultaneously without serializing on opLock or ls.mu.
	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	ls.mu.RLock()
	cur, stillOK := ls.aggregate.Accords().Lookup(gateID)
	if !stillOK {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if cur.Phase != nex.AccordPhaseOpen {
		phase := cur.Phase
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q is already %s", gateID, phase)
	}
	if cur.Height > h {
		h = cur.Height
	}
	if cur.ProposalByHeight > 0 && h < cur.ProposalByHeight {
		h = cur.ProposalByHeight
	}
	if h >= cur.VoteByHeight {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("voting window closed for accord %q", gateID)
	}
	ls.mu.RUnlock()

	// Build atomic AccordStore.Transact steps directly off ls.mu.
	var steps []nex.AccordStep
	type appliedKind struct {
		kind     string // "sealed_vote" | "public_vote" | "veto"
		optionID string
		pos      nex.BallotPosition
		evIDs    []string
	}
	var stepKinds []appliedKind
	var stepReceipts []string
	var vetoEvIDs []string

	if privacy == nex.BallotPrivacySealedPaillier {
		if preSealed != nil {
			sealedCopy := preSealed
			steps = append(steps, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
				cmd := newAccordCommand(accordID, view.Head, vPub.ID(), grantID, accordScope, "vote", sanitizeName("sealed-vote-"+caller), h)
				cmd.Vote = &nex.VotePayload{Sealed: sealedCopy}
				sig, err := vVault.SignAccordCommand(caller, cmd)
				if err != nil {
					return nex.AccordCommand{}, nil, false, err
				}
				return cmd, sig, true, nil
			})
			stepKinds = append(stepKinds, appliedKind{kind: "sealed_vote"})
		}
		if vetoOpt != "" {
			if !allowVeto {
				return nil, fmt.Errorf("vetoes are disabled on accord %q", gateID)
			}
			var dissentRand []byte
			var hasOpening bool
			if preOpenings != nil {
				dissentRand, hasOpening = preOpenings[vetoOpt]
			}
			if !hasOpening {
				dissentRand, hasOpening = ls.vault.DissentOpening(accordID, caller, vetoOpt)
			}
			if !hasOpening {
				return nil, fmt.Errorf("missing dissent opening to veto %q on sealed accord %q (must dissent on vetoed option)", vetoOpt, gateID)
			}
			vetoEvIDs = sanitizeIDs(req.VetoEvidenceIDs)
			if len(vetoEvIDs) == 0 && len(evidenceTasks) > 0 && spec.Rules.Veto.RequireEvidence {
				vetoEvIDs = slices.Clone(evidenceTasks)
			}
			evIDsCopy := slices.Clone(vetoEvIDs)
			randCopy := slices.Clone(dissentRand)
			hadPrior := len(steps) > 0
			steps = append(steps, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
				if hadPrior {
					stepReceipts = append(stepReceipts, view.Head)
				}
				cmd := newAccordCommand(accordID, view.Head, vPub.ID(), grantID, accordScope, "veto", sanitizeName("veto-"+caller+"-"+vetoOpt), h)
				cmd.Veto = &nex.VetoPayload{
					OptionID:          vetoOpt,
					ReasonHash:        vetoReasonHash,
					EvidenceIDs:       evIDsCopy,
					DissentRandomness: randCopy,
				}
				sig, err := vVault.SignAccordCommand(caller, cmd)
				if err != nil {
					return nex.AccordCommand{}, nil, false, err
				}
				return cmd, sig, true, nil
			})
			stepKinds = append(stepKinds, appliedKind{kind: "veto", optionID: vetoOpt, evIDs: evIDsCopy})
		}
	} else {
		optIDs := make([]string, 0, len(choices))
		for optID := range choices {
			optIDs = append(optIDs, optID)
		}
		slices.Sort(optIDs)

		for idx, optID := range optIDs {
			pos := choices[optID]
			oID := optID
			p := pos
			stepIdx := idx
			steps = append(steps, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
				if stepIdx > 0 {
					stepReceipts = append(stepReceipts, view.Head)
				}
				cmd := newAccordCommand(accordID, view.Head, vPub.ID(), grantID, accordScope, "vote", sanitizeName(fmt.Sprintf("vote-%s-%s", caller, oID)), h)
				cmd.Vote = &nex.VotePayload{
					OptionID:      oID,
					Position:      p,
					RationaleHash: rationaleHash,
				}
				sig, err := vVault.SignAccordCommand(caller, cmd)
				if err != nil {
					return nex.AccordCommand{}, nil, false, err
				}
				return cmd, sig, true, nil
			})
			stepKinds = append(stepKinds, appliedKind{kind: "public_vote", optionID: oID, pos: p})
		}
		if vetoOpt != "" {
			if !allowVeto {
				return nil, fmt.Errorf("vetoes are disabled on accord %q", gateID)
			}
			vetoEvIDs = sanitizeIDs(req.VetoEvidenceIDs)
			if len(vetoEvIDs) == 0 && len(evidenceTasks) > 0 && spec.Rules.Veto.RequireEvidence {
				vetoEvIDs = slices.Clone(evidenceTasks)
			}
			evIDsCopy := slices.Clone(vetoEvIDs)
			hadPrior := len(steps) > 0
			steps = append(steps, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
				if hadPrior {
					stepReceipts = append(stepReceipts, view.Head)
				}
				cmd := newAccordCommand(accordID, view.Head, vPub.ID(), grantID, accordScope, "veto", sanitizeName("veto-"+caller+"-"+vetoOpt), h)
				cmd.Veto = &nex.VetoPayload{
					OptionID:    vetoOpt,
					ReasonHash:  vetoReasonHash,
					EvidenceIDs: evIDsCopy,
				}
				sig, err := vVault.SignAccordCommand(caller, cmd)
				if err != nil {
					return nex.AccordCommand{}, nil, false, err
				}
				return cmd, sig, true, nil
			})
			stepKinds = append(stepKinds, appliedKind{kind: "veto", optionID: vetoOpt, evIDs: evIDsCopy})
		}
	}

	var txView nex.AccordView
	if finalizeOnly {
		stores, _, releaseStores, sErr := ls.residency.Acquire()
		if sErr != nil {
			return nil, fmt.Errorf("acquire swarm stores for finalize ballot: %w", sErr)
		}
		txView, err = stores.Accords.View(accordID)
		releaseStores()
		if err != nil {
			return nil, fmt.Errorf("load accord view for finalize ballot: %w", err)
		}
	} else {
		stores, _, releaseStores, sErr := ls.residency.Acquire()
		if sErr != nil {
			return nil, fmt.Errorf("acquire swarm stores for ballot: %w", sErr)
		}
		txView, err = stores.Accords.Transact(accordID, h, steps...)
		releaseStores()
		if err != nil {
			return nil, fmt.Errorf("nexum apply ballot: %w", err)
		}
		stepReceipts = append(stepReceipts, txView.Head)
	}

	// Coalesce DissentOpenings + SealedRationale into 1 atomic KeyVault encryption + fsync strictly OFF ls.mu.
	if privacy == nex.BallotPrivacySealedPaillier && preSealed != nil {
		if vErr := ls.vault.PutSealedBallotSecrets(accordID, caller, rationaleSalt, rationaleHash, rationale, preOpenings); vErr != nil {
			return nil, fmt.Errorf("vault sealed rationale: %w", vErr)
		}
	}

	// Acquire ls.mu ONLY for microseconds to record ballot metadata & persist dirty accord.
	ls.mu.Lock()
	rec, ok = ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}

	vetoApplied := false
	for i, sk := range stepKinds {
		rcpt := txView.Head
		if i < len(stepReceipts) {
			rcpt = stepReceipts[i]
		}
		switch sk.kind {
		case "sealed_vote":
			rec.Ballots = append(rec.Ballots, AccordBallotRecord{
				Voter:       caller,
				Sealed:      true,
				Finalized:   true,
				ReceiptHash: rcpt,
				Timestamp:   now,
			})
			_, _ = m.appendBoardLocked(ls, BoardEntry{
				Kind:         BoardKindCommitment,
				Action:       "accord_ballot_sealed",
				Author:       caller,
				AccordGateID: gateID,
				Text:         fmt.Sprintf("@%s cast an encrypted Paillier sealed ballot on Accord %q [CDS94 proof verified; choice hidden until tally]", caller, gateID),
				ReceiptHash:  rcpt,
				Head:         rcpt,
				Meta:         map[string]string{"sealed": "true"},
			})
		case "public_vote":
			rec.Ballots = append(rec.Ballots, AccordBallotRecord{
				Voter:       caller,
				Sealed:      false,
				OptionID:    sk.optionID,
				Position:    string(sk.pos),
				Rationale:   rationale,
				Finalized:   voterFinalized,
				ReceiptHash: rcpt,
				Timestamp:   now,
			})
			_, _ = m.appendBoardLocked(ls, BoardEntry{
				Kind:         BoardKindCommitment,
				Action:       "accord_vote",
				Author:       caller,
				AccordGateID: gateID,
				Text:         fmt.Sprintf("@%s voted %s on %q (Accord %q): %s", caller, strings.ToUpper(string(sk.pos)), sk.optionID, gateID, rationale),
				ReceiptHash:  rcpt,
				Head:         rcpt,
			})
		case "veto":
			vetoApplied = true
			rec.Vetoes = append(rec.Vetoes, AccordVetoRecord{
				Voter:       caller,
				OptionID:    sk.optionID,
				Reason:      vetoReason,
				EvidenceIDs: sk.evIDs,
				ReceiptHash: rcpt,
				Timestamp:   now,
			})
			vetoLabel := "blocking VETO"
			if spec.Rules.Veto.Mode == nex.VetoOverridable {
				vetoLabel = fmt.Sprintf("overridable VETO (override_weight=%d)", spec.Rules.Veto.OverrideWeight)
			}
			suffix := ""
			if rec.Privacy == nex.BallotPrivacySealedPaillier {
				suffix = " (non-equivocation opening verified)"
			}
			_, _ = m.appendBoardLocked(ls, BoardEntry{
				Kind:         BoardKindCommitment,
				Action:       "accord_veto",
				Author:       caller,
				AccordGateID: gateID,
				Text:         fmt.Sprintf("@%s issued %s on option %q of Accord %q%s: %s", caller, vetoLabel, sk.optionID, gateID, suffix, vetoReason),
				ReceiptHash:  rcpt,
				Head:         rcpt,
			})
		}
	}

	if voterFinalized {
		if rec.FinalizedVoters == nil {
			rec.FinalizedVoters = make(map[string]bool)
		}
		rec.FinalizedVoters[caller] = true
		if finalizeOnly {
			for i := range rec.Ballots {
				if rec.Ballots[i].Voter == caller {
					rec.Ballots[i].Finalized = true
				}
			}
		}
	} else if req.FinalizeBallot != nil && !*req.FinalizeBallot {
		if rec.FinalizedVoters != nil {
			delete(rec.FinalizedVoters, caller)
		}
		for i := range rec.Ballots {
			if rec.Ballots[i].Voter == caller {
				rec.Ballots[i].Finalized = false
			}
		}
	}

	if !finalizeOnly {
		rec.Height = h + 1
	}
	if txView.Head != "" {
		rec.Head = txView.Head
	}
	rec.UpdatedAt = now
	ls.aggregate.Accords().RecordBallots(rec)
	ls.aggregate.Touch(now)
	_ = ls.persistAccordDirtyLocked(gateID)

	curPartCount, curPartWeight := countAccordParticipation(rec)
	quorumMetAfter := curPartCount > 0 && curPartCount >= minPartCount && curPartWeight >= minPartWeight
	quorumJustReached := !quorumMetBefore && quorumMetAfter
	allVoted := curPartCount >= uint64(len(rec.Voters))
	allEvidenceAttested := !hasPendingDeferredEvidence(spec, txView)
	shouldAutoResolve := allVoted && rec.AutoResolve && allEvidenceAttested && rec.Phase == nex.AccordPhaseOpen

	cp := cloneAccord(rec)
	swarmID := ls.aggregate.SwarmID()
	var coordConv, coordModel string
	if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled {
		coordConv = coordMem.ConversationID
		coordModel = coordMem.ModelEnum
	}
	seq := ls.aggregate.BoardSeq()
	castBlockingVeto := vetoApplied && spec.Rules.Veto.Mode == nex.VetoBlocking
	ls.mu.Unlock()

	// Decouple quorum AutoResolve cleanly off ls.mu so concurrent voters on other Accords
	// and non-Accord task/board operations never wait behind a multi-second Paillier resolve!
	if shouldAutoResolve {
		if autoErr := m.resolveAccordOffLock(ls, gateID, "automatic resolution once all voters cast ballots"); autoErr != nil {
			ls.mu.RLock()
			if cur := ls.aggregate.Accords().Record(gateID); cur != nil {
				cp = cloneAccord(cur)
			}
			ls.mu.RUnlock()
			return cp, autoErr
		}
		ls.mu.RLock()
		if cur := ls.aggregate.Accords().Record(gateID); cur != nil {
			cp = cloneAccord(cur)
		}
		seq = ls.aggregate.BoardSeq()
		ls.mu.RUnlock()
	}

	shouldWakeCoord := cp.Phase != nex.AccordPhaseOpen ||
		allVoted ||
		(!cp.AutoResolve && quorumJustReached) ||
		castBlockingVeto
	if coordConv != "" && shouldWakeCoord {
		var reason string
		switch {
		case cp.Phase != nex.AccordPhaseOpen && cp.Outcome != nil:
			reason = fmt.Sprintf("Accord %q resolved -> %s (winner=%q)", gateID, cp.Phase, cp.Outcome.WinningOptionID)
		case castBlockingVeto:
			reason = fmt.Sprintf("@%s issued a blocking VETO on option %q of Accord %q", caller, vetoOpt, gateID)
		case allVoted && !allEvidenceAttested:
			reason = fmt.Sprintf("All %d voters cast ballots on Accord %q; waiting for deferred evidence attestation", len(cp.Voters), gateID)
		case allVoted:
			reason = fmt.Sprintf("All %d voters cast ballots on Accord %q (ready for nex_accord_resolve)", len(cp.Voters), gateID)
		default:
			reason = fmt.Sprintf("Quorum reached (%d/%d voters) on Accord %q (ready for nex_accord_resolve)", curPartCount, len(cp.Voters), gateID)
		}
		m.waker.Schedule(swarmID, RoleCoordinator, coordConv, coordModel, seq, reason)
	}
	return cp, nil
}

func checkProposalWindowBeforeVoteLocked(swarmID string, rec *AccordRecord) error {
	if rec == nil || !rec.AllowProposals {
		return nil
	}
	if len(rec.Options) == 0 {
		return fmt.Errorf("proposal window for accord %q has zero options; submit options via nex_accord_propose first", rec.GateID)
	}
	if rec.Height >= rec.ProposalByHeight {
		return nil
	}
	var (
		requireClose   bool
		minProposals   int
		deadline       time.Time
		genesisOptions int
		closed         bool
		hasPolicy      bool
	)
	if rec.ProposalPolicy != nil {
		hasPolicy = true
		requireClose = rec.ProposalPolicy.RequireClose
		minProposals = rec.ProposalPolicy.MinProposals
		deadline = rec.ProposalPolicy.Deadline
		genesisOptions = rec.ProposalPolicy.GenesisOptions
		closed = rec.ProposalPolicy.Closed
		if swarmID != "" && rec.AccordID != "" && !closed {
			key := accordCacheKey(swarmID, rec.AccordID)
			if _, ok := accordProposalMeta.Load(key); !ok {
				accordProposalMeta.Store(key, &accordProposalPolicy{
					requireClose:   requireClose,
					minProposals:   minProposals,
					deadline:       deadline,
					genesisOptions: genesisOptions,
					closed:         closed,
				})
				v3.DefaultAccordSupport().StoreProposal(key, v3.ProposalPolicy{
					RequireClose:   requireClose,
					MinProposals:   minProposals,
					Deadline:       deadline,
					GenesisOptions: genesisOptions,
					Closed:         closed,
				})
			}
		}
	} else if rawPol, ok := accordProposalMeta.Load(accordCacheKey(swarmID, rec.AccordID)); ok {
		hasPolicy = true
		pol := rawPol.(*accordProposalPolicy)
		pol.mu.Lock()
		requireClose = pol.requireClose
		minProposals = pol.minProposals
		deadline = pol.deadline
		genesisOptions = pol.genesisOptions
		closed = pol.closed
		pol.mu.Unlock()
	} else if pol, ok := v3.DefaultAccordSupport().Proposal(accordCacheKey(swarmID, rec.AccordID)); ok {
		hasPolicy = true
		requireClose = pol.RequireClose
		minProposals = pol.MinProposals
		deadline = pol.Deadline
		genesisOptions = pol.GenesisOptions
		closed = pol.Closed
	}
	if !hasPolicy || closed {
		return nil
	}
	if requireClose {
		return fmt.Errorf("proposal window for accord %q is still open; submit options via nex_accord_propose or have @coordinator close proposals before voting", rec.GateID)
	}
	dynamicCount := len(rec.Options) - genesisOptions
	if minProposals > 0 && dynamicCount < minProposals {
		return fmt.Errorf("proposal window for accord %q requires at least %d dynamic proposals before voting (have %d)", rec.GateID, minProposals, dynamicCount)
	}
	if !deadline.IsZero() && time.Now().UTC().Before(deadline) {
		return fmt.Errorf("proposal window for accord %q is open until %s; wait or have @coordinator close proposals before voting", rec.GateID, deadline.Format(time.RFC3339))
	}
	return nil
}

func countAccordParticipation(rec *AccordRecord) (count uint64, weight uint64) {
	if rec == nil {
		return 0, 0
	}
	seen := make(map[string]bool, len(rec.Ballots))
	addVoter := func(voter string) {
		if voter == "" || seen[voter] {
			return
		}
		seen[voter] = true
		count++
		w := uint64(1)
		if rec.Weights != nil && rec.Weights[voter] > 0 {
			w = rec.Weights[voter]
		}
		weight += w
	}
	if rec.BallotMode != nex.BallotApproval || len(rec.Options) <= 1 {
		for _, b := range rec.Ballots {
			addVoter(b.Voter)
		}
		return count, weight
	}
	// BallotApproval (>1 options, bb-23a): a voter counts complete only when:
	// (a) they cast a sealed ballot (full encrypted vector), OR
	// (b) they finalized their ballot (atomic choices{} map or finalize_ballot=true), OR
	// (c) their recorded ballots cover all len(rec.Options) canonical options.
	validOpts := make(map[string]bool, len(rec.Options))
	for _, o := range rec.Options {
		validOpts[o.ID] = true
	}
	voterOpts := make(map[string]map[string]bool)
	for _, b := range rec.Ballots {
		if b.Voter == "" {
			continue
		}
		if b.Sealed || b.Finalized || (rec.FinalizedVoters != nil && rec.FinalizedVoters[b.Voter]) {
			addVoter(b.Voter)
			continue
		}
		if b.OptionID != "" && validOpts[b.OptionID] {
			m := voterOpts[b.Voter]
			if m == nil {
				m = make(map[string]bool, len(rec.Options))
				voterOpts[b.Voter] = m
			}
			m[b.OptionID] = true
		}
	}
	for voter, optSet := range voterOpts {
		if len(optSet) >= len(validOpts) {
			addVoter(voter)
		}
	}
	return count, weight
}

// hasPendingDeferredEvidence reports whether spec declares any EvidenceSlot that
// has not yet been attested in view AND is not intentionally guarded by GuardNotAttested.
func hasPendingDeferredEvidence(spec nex.AccordSpec, view nex.AccordView) bool {
	if len(spec.Evidence) == 0 {
		return false
	}
	attested := make(map[string]bool, len(view.Evidence))
	for _, ev := range view.Evidence {
		attested[ev.EvidenceID] = true
	}
	allowUnattested := make(map[string]bool)
	for _, ro := range view.Options {
		for _, p := range ro.Option.Guard.AllOf {
			if p.Op == nex.GuardNotAttested {
				allowUnattested[p.EvidenceID] = true
			}
		}
		for _, p := range ro.Option.Guard.AnyOf {
			if p.Op == nex.GuardNotAttested {
				allowUnattested[p.EvidenceID] = true
			}
		}
	}
	for _, slot := range spec.Evidence {
		if !attested[slot.ID] && !allowUnattested[slot.ID] {
			return true
		}
	}
	return false
}

// ResolveAccordRequest explicitly resolves an open Accord at VoteByHeight.
type ResolveAccordRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id"`
	GateID       string `json:"gate_id"`
	Reason       string `json:"reason,omitempty"`
}

// ResolveAccord tallies (homomorphically for Paillier sealed Accords), verifies
// the AccordBundle offline, records GateResolution, and unlocks gated tasks.
func (m *Manager) ResolveAccord(req ResolveAccordRequest) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may resolve an Accord")
	}
	gateID := sanitizeName(req.GateID)

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	ls.mu.RLock()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		cp := cloneAccord(rec)
		ls.mu.RUnlock()
		return cp, nil
	}
	ls.mu.RUnlock()

	if err := m.resolveAccordOffLock(ls, gateID, nonEmpty(req.Reason, "coordinator accord resolution")); err != nil {
		return nil, err
	}
	ls.mu.RLock()
	cp := ls.aggregate.Accords().Record(gateID)
	ls.mu.RUnlock()
	return cp, nil
}

// resolveAccordOffLock completes Homomorphic/Public Accord resolution, GoalStore
// persistence, and bound actuation off ls.mu. Caller must hold accordOpLock(gateID)
// and MUST NOT hold ls.mu.
func (m *Manager) resolveAccordOffLock(ls *liveSwarm, gateID, reason string) error {
	gID := sanitizeName(gateID)
	ls.mu.RLock()
	rec, ok := ls.aggregate.Accords().Lookup(gID)
	if !ok || rec == nil {
		ls.mu.RUnlock()
		return fmt.Errorf("accord %q not found", gID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		ls.mu.RUnlock()
		return nil
	}
	if IsV3AccordPrivacy(rec.Privacy) {
		ls.mu.RUnlock()
		return m.resolveV3AccordOffLock(ls, gID, reason)
	}
	accordID := rec.AccordID
	privacy := rec.Privacy
	voteByHeight := rec.VoteByHeight
	height := rec.Height
	resolveByHeight := rec.ResolveByHeight
	goalID := ls.aggregate.NexumGoalID()
	ls.mu.RUnlock()

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return errors.New("coordinator identity missing")
	}

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return fmt.Errorf("acquire swarm stores for resolveAccord(%q): %w", gID, sErr)
	}
	defer releaseStores()

	var sealedProof *nex.SealedTallyProof
	if privacy == nex.BallotPrivacySealedPaillier {
		tallyKey, err := ls.vault.RestoreTallyKey(accordID)
		if err != nil {
			return fmt.Errorf("restore vaulted Paillier tally key: %w", err)
		}
		bundle, err := stores.Accords.Export(accordID)
		if err != nil {
			return fmt.Errorf("export sealed accord bundle: %w", err)
		}
		tallyStart := time.Now()
		proof, tallyErr := tallyKey.TallyAccord(bundle)
		if tallyErr == nil {
			telemetry.Default().Nexum.ObservePaillierTally(time.Since(tallyStart))
		}
		if tallyErr != nil {
			return fmt.Errorf("homomorphic Paillier TallyAccord: %w", tallyErr)
		}
		ls.mu.RLock()
		cur, exists := ls.aggregate.Accords().Lookup(gID)
		if !exists {
			ls.mu.RUnlock()
			return fmt.Errorf("accord %q disappeared during tally", gID)
		}
		if cur.Phase != nex.AccordPhaseOpen {
			ls.mu.RUnlock()
			return nil
		}
		voteByHeight = cur.VoteByHeight
		height = cur.Height
		resolveByHeight = cur.ResolveByHeight
		ls.mu.RUnlock()
		sealedProof = proof
	}

	resolveH := voteByHeight
	if height > resolveH {
		resolveH = height
	}
	if resolveByHeight > 0 && resolveH >= resolveByHeight {
		resolveH = resolveByHeight - 1
	}

	accordScope := "swarm/accord/" + gID
	verifiedView, err := stores.Accords.Transact(accordID, resolveH, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		cmd := newAccordCommand(accordID, view.Head, coordPub.ID(), "coordinator", accordScope, "resolve", sanitizeName("resolve-"+gID), resolveH)
		cmd.Resolve = &nex.ResolvePayload{
			ReasonHash:  nex.Hash(reason),
			SealedTally: sealedProof,
		}
		sig, err := nex.SignAccordCommand(coordID, cmd)
		if err != nil {
			return nex.AccordCommand{}, nil, false, err
		}
		return cmd, sig, true, nil
	})
	if err != nil {
		return fmt.Errorf("nexum AccordStore.Transact(resolve): %w", err)
	}
	head := verifiedView.Head

	bundle, err := stores.Accords.Export(accordID)
	if err != nil {
		return fmt.Errorf("export resolved accord bundle: %w", err)
	}

	// CoordinationStore.RecordAccord independently executes full offline VerifyAccordBundle;
	// evaluate option guards directly from Transact's verifiedView (zero duplicate bundle replay).
	gateRes, recErr := stores.Coordination.RecordAccord(goalID, gID, bundle, head)
	if recErr != nil {
		return fmt.Errorf("CoordinationStore.RecordAccord(%q): %w", gID, recErr)
	}
	evaluatedGuards := evaluateOptionGuardsFromView(verifiedView)

	ls.mu.Lock()
	rec, exists := ls.aggregate.Accords().Lookup(gID)
	if !exists {
		ls.mu.Unlock()
		return fmt.Errorf("accord %q disappeared during resolve", gID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		ls.mu.Unlock()
		return nil
	}

	now := time.Now().UTC()
	next, projectionErr := ls.aggregate.Accords().Resolve(lifecycle.AccordResolution{Expected: lifecycle.AccordVersionOf(rec), GateID: rec.GateID, AccordID: accordID, Head: head, Height: resolveH, Phase: verifiedView.Phase, Outcome: verifiedView.Outcome, Gate: gateRes, Guards: evaluatedGuards, SealedProofOK: rec.Privacy == nex.BallotPrivacySealedPaillier, Now: now})
	if projectionErr != nil {
		ls.mu.Unlock()
		return projectionErr
	}
	*rec = *next
	if rec.Privacy == nex.BallotPrivacySealedPaillier {
		ls.releaseSealedRationalesLocked(rec, verifiedView)
	}
	rec.UpdatedAt = now
	ls.aggregate.Accords().RecordRationales(rec)
	ls.aggregate.Touch(now)

	// Scan tasks with GateDeps matching rec.GateID: unlock satisfied tasks to unclaimed,
	// mark terminal gate mismatches blocked, then auto-bypass dead Accord branches with
	// signed TaskLifecycleReceipts so losing tasks do not linger as waiting_gate/blocked.
	unlockedTasks, blockedTasks := m.reconcileGateDependentTasksLocked(ls, rec.GateID, now)
	bypassedTasks, bypassCompleteWake := m.bypassAccordDeadBranchesLocked(ls, rec, blockedTasks, now)

	var (
		needActuate    bool
		hasEffects     bool
		fencedActuated bool
		actuationErr   error
		recSnapshot    AccordRecord
		actSwarmID     = ls.aggregate.SwarmID()
		actGateID      = rec.GateID
		actAccordID    = rec.AccordID
		actHead        = rec.Head
		actWinOpt      string
		actWinCommit   string
		actBinding     *nex.OptionBinding
	)
	if rec.Phase == nex.AccordPhaseDecided && rec.AutoActuateBinding {
		needActuate = true
		if cp := cloneAccord(rec); cp != nil {
			recSnapshot = *cp
		}
		if m != nil && m.effects != nil && rec.Outcome != nil && rec.Outcome.WinningBinding != nil {
			hasEffects = true
			clonedOutcome := cloneAccordOutcome(rec.Outcome)
			actWinOpt = clonedOutcome.WinningOptionID
			actWinCommit = nonEmpty(clonedOutcome.WinningCommitment, clonedOutcome.WinningBinding.Commitment())
			actBinding = clonedOutcome.WinningBinding
		}
	}
	if needActuate {
		ls.mu.Unlock()
		if hasEffects {
			var innerErr error
			_, fenceErr := m.ActuateAccordBindingFenced(context.Background(), AccordBindingActuationRequest{
				SwarmID:           actSwarmID,
				GateID:            actGateID,
				AccordID:          actAccordID,
				Head:              actHead,
				WinningOptionID:   actWinOpt,
				WinningCommitment: actWinCommit,
				Binding:           actBinding,
			}, func(fnCtx context.Context, act AccordBindingActuation) error {
				ls.mu.RLock()
				curRec := ls.aggregate.Accords().Record(actGateID)
				curSnap := recSnapshot
				if curRec != nil {
					if cp := cloneAccord(curRec); cp != nil {
						curSnap = *cp
					}
				}
				ls.mu.RUnlock()
				_, aErr := m.actuateDecidedAccordOffLock(ls, actGateID, curSnap, stores, bundle, &verifiedView, head, now)
				if aErr != nil {
					innerErr = aErr
					return fmt.Errorf("%w: %v", adapter.ErrEffectRejected, aErr)
				}
				m.effects.mu.Lock()
				defaultFn := m.effects.accordActHandler
				m.effects.mu.Unlock()
				if defaultFn != nil {
					return defaultFn(fnCtx, act)
				}
				return nil
			})
			fencedActuated = true
			if innerErr != nil {
				actuationErr = innerErr
			} else if fenceErr != nil {
				actuationErr = fenceErr
			}
		} else {
			_, actuationErr = m.actuateDecidedAccordOffLock(ls, actGateID, recSnapshot, stores, bundle, &verifiedView, head, now)
		}
		ls.mu.Lock()
		cur, exists := ls.aggregate.Accords().Lookup(gID)
		if !exists || cur == nil {
			ls.mu.Unlock()
			return fmt.Errorf("accord %q disappeared during actuation", gID)
		}
		rec = cur
	}

	// Build actor public-ID -> @member display map for rich tally/dissent rendering.
	actorNames := ls.accordActorNamesLocked(rec.Voters)

	summary, meta := formatAccordResolvedCard(rec, gateRes, unlockedTasks, blockedTasks, actorNames)
	if len(bypassedTasks) > 0 {
		meta["bypassed_tasks"] = strings.Join(bypassedTasks, ",")
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_resolved",
		Author:       RoleCoordinator,
		Mentions:     rec.Voters,
		AccordGateID: rec.GateID,
		Text:         summary,
		ReceiptHash:  head,
		Head:         head,
		Meta:         meta,
	})
	m.recordAccordDeadlockAttentionLocked(ls, rec, gateRes, summary, now)
	_ = ls.persistAccordDirtyLocked(rec.GateID)

	shouldActuateOnResolve := !fencedActuated && rec.Phase == nex.AccordPhaseDecided && rec.Outcome != nil && rec.Outcome.WinningBinding != nil && m != nil
	if shouldActuateOnResolve {
		actSwarmID = ls.aggregate.SwarmID()
		actGateID = rec.GateID
		actAccordID = rec.AccordID
		actHead = rec.Head
		clonedOutcome := cloneAccordOutcome(rec.Outcome)
		actWinOpt = clonedOutcome.WinningOptionID
		actWinCommit = nonEmpty(clonedOutcome.WinningCommitment, clonedOutcome.WinningBinding.Commitment())
		actBinding = clonedOutcome.WinningBinding
	}
	ls.mu.Unlock()

	if len(bypassedTasks) > 0 && m != nil {
		m.DrainWaitingPathsForSwarms([]string{ls.swarmID})
		if bypassCompleteWake != nil && m.waker != nil {
			m.waker.ScheduleEvent(*bypassCompleteWake)
		}
	}
	if shouldActuateOnResolve {
		m.actuateResolvedAccordOnResolve(actSwarmID, actGateID, actAccordID, actHead, actWinOpt, actWinCommit, actBinding)
	}
	if actuationErr != nil {
		return fmt.Errorf("auto_actuate_binding on Accord %q: %w", actGateID, actuationErr)
	}
	return nil
}

func (ls *liveSwarm) accordActorNamesLocked(voters []string) map[string]string {
	actorNames := make(map[string]string, len(voters))
	for _, vn := range voters {
		if vPub, ok, err := ls.memberVaultLocked(vn).PublicKey(vn); err == nil && ok {
			actorNames[vPub.ID()] = "@" + vn
		}
	}
	return actorNames
}

func (m *Manager) recordAccordDeadlockAttentionLocked(ls *liveSwarm, rec *AccordRecord, gateRes nex.GateResolution, summary string, now time.Time) {
	if rec == nil || rec.Phase != nex.AccordPhaseDeadlocked || m == nil {
		return
	}
	evID := fmt.Sprintf("accord-deadlock-%s-%d", rec.GateID, ls.aggregate.BoardSeq())
	ls.aggregate.AppendAttention(AttentionEvent{
		ID:        evID,
		Timestamp: now,
		GateID:    rec.GateID,
		Kind:      "accord_deadlocked",
		Summary:   fmt.Sprintf("Accord %q deadlocked (%s)", rec.GateID, gateRes.DeadlockReason),
		Detail:    summary,
		Pending:   true,
	})

	m.notifyEscalation(EscalationEvent{
		SwarmID: ls.aggregate.SwarmID(),
		EventID: evID,
		Kind:    "accord_deadlocked",
		GateID:  rec.GateID,
		Summary: fmt.Sprintf("Accord %q deadlocked (%s)", rec.GateID, gateRes.DeadlockReason),
		Detail:  summary,
	})
}

// reconcileGateDependentTasksLocked evaluates every waiting_gate / unclaimed task that
// depends on resolvedGateID, transitioning newly satisfied tasks to unclaimed and
// terminally mismatched tasks to blocked. Caller must hold ls.mu.
func (m *Manager) reconcileGateDependentTasksLocked(ls *liveSwarm, resolvedGateID string, now time.Time) (unlocked []string, blocked []string) {
	for _, name := range ls.aggregate.TaskOrder() {
		// A lifecycle command owns its detached task until its commitment has
		// returned. Do not replace that projection or register a competing plan.
		if ls.aggregate.TaskOperationToken(name) != 0 {
			continue
		}
		task := ls.aggregate.Task(name)
		decision := ls.aggregate.Accords().EvaluateTask(task, resolvedGateID)
		if decision == lifecycle.GateUnchanged {
			continue
		}
		if decision == lifecycle.GateReady && !task.PlanRegistered {
			_ = m.tryRegisterTaskInPlanLocked(ls, task)
		}
		decision, err := ls.aggregate.ReconcileGateTask(name, resolvedGateID, now)
		if err != nil || decision == lifecycle.GateUnchanged {
			continue
		}
		ls.dirtySet.MarkTask(task.Name)
		if decision == lifecycle.GateReady {
			unlocked = append(unlocked, task.Name)
		}
		if decision == lifecycle.GateBlocked {
			blocked = append(blocked, task.Name)
		}
	}
	return unlocked, blocked
}

func formatAccordResolvedCard(
	rec *AccordRecord,
	gateRes nex.GateResolution,
	unlockedTasks, blockedTasks []string,
	actorNames map[string]string,
) (string, map[string]string) {
	var b strings.Builder
	fmt.Fprintf(&b, "Accord %q RESOLVED -> %s", rec.GateID, strings.ToUpper(string(rec.Phase)))
	if rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
		fmt.Fprintf(&b, " (winner=%q", rec.Outcome.WinningOptionID)
		if rec.SealedProofOK {
			b.WriteString(", GMR Paillier homomorphic proof verified offline")
		}
		b.WriteString(")")
	} else if rec.Outcome != nil && rec.Outcome.DeadlockReason != "" {
		fmt.Fprintf(&b, " (deadlock=%s", rec.Outcome.DeadlockReason)
		if len(rec.Outcome.TiedOptionIDs) > 0 {
			fmt.Fprintf(&b, ", tied=[%s]", strings.Join(rec.Outcome.TiedOptionIDs, ", "))
		}
		b.WriteString(")")
	}

	meta := map[string]string{
		"phase":  string(rec.Phase),
		"winner": gateRes.WinningOptionID,
		"sealed": fmt.Sprintf("%t", rec.SealedProofOK),
	}

	var guardFailures []string
	if rec.Outcome != nil && len(rec.Outcome.Tallies) > 0 {
		var tallyParts []string
		for _, tl := range rec.Outcome.Tallies {
			part := fmt.Sprintf("%s: approve=%d(w=%d) dissent=%d(w=%d) abstain=%d(w=%d)",
				tl.OptionID, tl.ApproveCount, tl.ApproveWeight, tl.DissentCount, tl.DissentWeight, tl.AbstainCount, tl.AbstainWeight)
			if !tl.GuardPassed {
				var fps []string
				for _, fp := range tl.FailedPredicates {
					fStr := fmt.Sprintf("%s[%d]:%s/%s:%s", fp.Clause, fp.Index, fp.EvidenceID, fp.Op, fp.Reason)
					fps = append(fps, fStr)
					guardFailures = append(guardFailures, tl.OptionID+":"+fStr)
				}
				part += fmt.Sprintf(" guard=FAIL(%s)", strings.Join(fps, ","))
			}
			if len(tl.MissingRoles) > 0 {
				part += fmt.Sprintf(" missing_roles=[%s]", strings.Join(tl.MissingRoles, ","))
			}
			if tl.Vetoed {
				if tl.VetoOverridden {
					part += " veto=OVERRIDDEN"
				} else if tl.VetoEffective {
					part += " veto=BLOCKING"
				}
			}
			if len(tl.DisqualificationReasons) > 0 {
				part += fmt.Sprintf(" disqualified=[%s]", strings.Join(tl.DisqualificationReasons, ","))
			}
			tallyParts = append(tallyParts, part)
		}
		fmt.Fprintf(&b, " | tallies=[%s]", strings.Join(tallyParts, "; "))
		meta["tallies"] = strings.Join(tallyParts, "; ")
	}
	if len(guardFailures) > 0 {
		meta["failed_predicates"] = strings.Join(guardFailures, "; ")
	}

	if rec.Outcome != nil && len(rec.Outcome.WinningOptionDissents) > 0 {
		var dissents []string
		for _, dv := range rec.Outcome.WinningOptionDissents {
			who := actorNames[dv.Actor]
			if who == "" {
				who = shortStr(dv.Actor, 12)
			}
			dissents = append(dissents, fmt.Sprintf("%s(w=%d)", who, dv.Weight))
		}
		fmt.Fprintf(&b, " | winning_dissents=[%s]", strings.Join(dissents, ", "))
		meta["winning_dissents"] = strings.Join(dissents, ",")
	} else if rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
		// On sealed Accords individual dissenters stay private, but homomorphic dissent counts are public.
		for _, tl := range rec.Outcome.Tallies {
			if tl.OptionID == rec.Outcome.WinningOptionID && tl.DissentCount > 0 {
				fmt.Fprintf(&b, " | winning_dissents=%d(w=%d,sealed)", tl.DissentCount, tl.DissentWeight)
				meta["winning_dissents"] = fmt.Sprintf("%d(w=%d,sealed)", tl.DissentCount, tl.DissentWeight)
				break
			}
		}
	}

	if rec.Outcome != nil && len(rec.Outcome.WinningOptionVetoes) > 0 {
		var vetoes []string
		for _, vt := range rec.Outcome.WinningOptionVetoes {
			who := actorNames[vt.Actor]
			if who == "" {
				who = shortStr(vt.Actor, 12)
			}
			vetoes = append(vetoes, who)
		}
		fmt.Fprintf(&b, " | overridden_vetoes=[%s]", strings.Join(vetoes, ", "))
		meta["overridden_vetoes"] = strings.Join(vetoes, ",")
	}

	if rec.Outcome != nil && rec.Outcome.WinningBinding != nil {
		meta["binding_kind"] = string(rec.Outcome.WinningBinding.Kind)
		if rec.Outcome.WinningCommitment != "" {
			meta["winning_commitment"] = shortStr(rec.Outcome.WinningCommitment, 16)
		}
	}
	if len(rec.ActuatedResults) > 0 {
		last := rec.ActuatedResults[len(rec.ActuatedResults)-1]
		meta["binding_actuated"] = fmt.Sprintf("%t", last.Actuated)
		if last.CreatedTaskName != "" {
			fmt.Fprintf(&b, " | actuated_task=%q", last.CreatedTaskName)
			meta["actuated_task"] = last.CreatedTaskName
		}
		if len(last.ProtocolIDs) > 0 {
			fmt.Fprintf(&b, " | actuated_protocols=%d", len(last.ProtocolIDs))
			meta["actuated_protocols"] = strings.Join(last.ProtocolIDs, ",")
		}
		if last.AppliedDisposition != "" {
			fmt.Fprintf(&b, " | actuated_disposition=%s", last.AppliedDisposition)
			meta["actuated_disposition"] = last.AppliedDisposition
		}
	}

	if len(unlockedTasks) > 0 {
		fmt.Fprintf(&b, " | unlocked_tasks=[%s]", strings.Join(unlockedTasks, ", "))
		meta["unlocked_tasks"] = strings.Join(unlockedTasks, ",")
	}
	if len(blockedTasks) > 0 {
		fmt.Fprintf(&b, " | blocked_tasks=[%s]", strings.Join(blockedTasks, ", "))
		meta["blocked_tasks"] = strings.Join(blockedTasks, ",")
	}
	if len(rec.ReleasedRationales) > 0 {
		meta["released_rationales"] = fmt.Sprintf("%d", len(rec.ReleasedRationales))
	}
	if rec.TamperedRationales > 0 {
		meta["tampered_rationales"] = fmt.Sprintf("%d", rec.TamperedRationales)
	}
	if rec.RationaleReleaseSuppressedReason != "" {
		meta["rationales_suppressed"] = rec.RationaleReleaseSuppressedReason
	}
	return b.String(), meta
}

// releaseSealedRationalesLocked verifies and releases vaulted salted rationales for a resolved
// sealed_paillier Accord ONLY when terminal phase is decided/deadlocked AND ParticipatingCount >= 2.
// Tampered records failing recomputed salted hash equality against RecordedSealedBallot.RationaleHash
// are discarded and flagged via rec.TamperedRationales. When RevealRationaleAuthors == false,
// Author, RationaleHash, and Salt are omitted and output is CSPRNG-shuffled.
func (ls *liveSwarm) releaseSealedRationalesLocked(rec *AccordRecord, view nex.AccordView) {
	partCount := uint64(len(view.SealedBallots))
	if view.Outcome != nil && view.Outcome.ParticipatingCount > partCount {
		partCount = view.Outcome.ParticipatingCount
	}
	committedByActor := make(map[string]string, len(view.SealedBallots))
	for _, sb := range view.SealedBallots {
		committedByActor[sb.Actor] = sb.RationaleHash
	}
	ls.releaseSealedRationalesFromCommitmentsLocked(rec, partCount, committedByActor)
}

func (ls *liveSwarm) releaseSealedRationalesFromCommitmentsLocked(rec *AccordRecord, partCount uint64, committedByActor map[string]string) {
	rec.ReleasedRationales = nil
	rec.TamperedRationales = 0
	rec.RationaleReleaseSuppressedReason = ""

	if rec.Phase != nex.AccordPhaseDecided && rec.Phase != nex.AccordPhaseDeadlocked {
		rec.RationaleReleaseSuppressedReason = fmt.Sprintf("suppressed: accord phase is %s (requires decided or deadlocked)", rec.Phase)
		return
	}
	if partCount < 2 {
		rec.RationaleReleaseSuppressedReason = fmt.Sprintf("suppressed: participating_count=%d < 2 (anonymity set too small)", partCount)
		return
	}

	vaulted := ls.vault.SealedRationales(rec.AccordID)
	if len(vaulted) == 0 {
		return
	}
	voters := make([]string, 0, len(vaulted))
	for voter := range vaulted {
		voters = append(voters, voter)
	}
	slices.Sort(voters)

	released := make([]ReleasedRationale, 0, len(voters))
	tampered := 0
	for _, voter := range voters {
		vr := vaulted[voter]
		vVault := ls.memberVaultLocked(voter)
		if vVault == nil {
			tampered++
			continue
		}
		vPub, ok, err := vVault.PublicKey(voter)
		if err != nil || !ok {
			tampered++
			continue
		}
		expectedHash, found := committedByActor[vPub.ID()]
		if !found || !isHex64(vr.Salt) {
			tampered++
			continue
		}
		recomputed := ComputeSealedRationaleHash(vr.Salt, vr.Plaintext)
		if recomputed != expectedHash || (vr.RationaleHash != "" && vr.RationaleHash != expectedHash) {
			tampered++
			continue
		}
		if rec.RevealRationaleAuthors {
			released = append(released, ReleasedRationale{
				Author:        voter,
				Text:          vr.Plaintext,
				RationaleHash: expectedHash,
				Salt:          vr.Salt,
				Verified:      true,
			})
		} else {
			released = append(released, ReleasedRationale{
				Text:     vr.Plaintext,
				Verified: true,
			})
		}
	}
	if !rec.RevealRationaleAuthors && len(released) > 1 {
		_ = cryptoShuffleReleasedRationales(released)
	}
	rec.ReleasedRationales = released
	rec.TamperedRationales = tampered
}

// attestV3AccordEvidenceOffLock attests deferred TaskHandoff or ProtocolBundle
// evidence onto a v3 Accord off ls.mu. Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (m *Manager) attestV3AccordEvidenceOffLock(ls *liveSwarm, gateID, rawSlotKey string) (bool, []accordWakeTarget, uint64, string, error) {
	gID := sanitizeName(gateID)
	tn := sanitizeName(rawSlotKey)

	ls.mu.RLock()
	rec, ok := ls.aggregate.Accords().Lookup(gID)
	if !ok || rec == nil {
		ls.mu.RUnlock()
		return false, nil, 0, "", errors.New("accord record is nil")
	}
	if rec.Phase != nex.AccordPhaseOpen {
		phase := rec.Phase
		recGateID := rec.GateID
		ls.mu.RUnlock()
		return false, nil, 0, "", fmt.Errorf("accord %q is already %s", recGateID, phase)
	}
	swarmID := ls.aggregate.SwarmID()
	recGateID := rec.GateID
	h := rec.Height
	totalEvidenceSlots := len(rec.EvidenceTasks) + len(rec.EvidenceProtocols)
	isTaskSlot := slices.Contains(rec.EvidenceTasks, tn)
	var (
		taskProtoID string
		taskOutcome nex.TaskOutcome
		hasTaskRes  bool
		ep          *EvidenceProtocolSpec
		isProtoSlot bool
	)
	if isTaskSlot {
		if tRec, exists := ls.aggregate.LookupTask(tn); exists && tRec.Result != nil {
			hasTaskRes = true
			taskProtoID = tRec.ProtocolID
			taskOutcome = tRec.Outcome
		}
	} else {
		if foundEp, found := ls.findEvidenceProtocolSlotLocked(rec, rawSlotKey); found {
			epCopy := *foundEp
			ep = &epCopy
			isProtoSlot = true
		}
	}
	ls.mu.RUnlock()

	if isTaskSlot && !hasTaskRes {
		return false, nil, 0, "", fmt.Errorf("evidence task %q is not finalized yet", tn)
	}
	if !isTaskSlot && !isProtoSlot {
		return false, nil, 0, "", fmt.Errorf("task %q is not a declared evidence slot on accord %q", tn, recGateID)
	}

	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return false, nil, 0, "", fmt.Errorf("acquire swarm stores for v3 attest %q: %w", rawSlotKey, err)
	}
	defer releaseStores()

	coordID, _, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return false, nil, 0, "", errors.New("coordinator identity missing")
	}

	var (
		slotID  string
		payload nex.AttestPayload
		summary string
	)
	if isTaskSlot {
		slotID = tn
		claimReq, claimSig, hasClaim := ls.vault.Claim(taskProtoID)
		if !hasClaim {
			return false, nil, 0, "", fmt.Errorf("missing claim signature for evidence task %q", tn)
		}
		ho, expErr := stores.Coordination.ExportHandoff(claimReq, claimSig)
		if expErr != nil {
			return false, nil, 0, "", fmt.Errorf("export handoff for %q: %w", tn, expErr)
		}
		payload = nex.AttestPayload{EvidenceID: slotID, Handoff: &ho}
		summary = fmt.Sprintf("Attested deferred verified TaskHandoff %q (outcome=%s) onto Accord %q", tn, taskOutcome, recGateID)
	} else {
		slotID = ep.ID
		pBundle, pErr := stores.Protocols.Export(ep.ProtocolID)
		if pErr != nil || len(pBundle.Events) == 0 {
			return false, nil, 0, "", fmt.Errorf("export protocol bundle %s for slot %q: %v", ep.ProtocolID, ep.ID, pErr)
		}
		payload = nex.AttestPayload{EvidenceID: slotID, Protocol: &pBundle}
		summary = fmt.Sprintf("Attested deferred verified ProtocolBundle %q onto Accord %q", ep.ID, recGateID)
	}

	v3Mgr := m.V3Accords()
	curV3, vErr := v3Mgr.Record(swarmID, recGateID)
	if vErr != nil {
		return false, nil, 0, "", vErr
	}
	for _, ev := range curV3.AttestedEvidence {
		if ev.EvidenceID == slotID {
			return false, nil, 0, "", nil
		}
	}

	if h < 1 {
		h = 1
	}
	v3Rec, fact, aErr := v3Mgr.AttestEvidence(swarmID, recGateID, coordID, payload, h)
	if aErr != nil {
		return false, nil, 0, "", fmt.Errorf("nexum v3 Accord attest %q on %q: %w", slotID, recGateID, aErr)
	}

	now := time.Now().UTC()
	rcpt := nex.Hash(fact)

	ls.mu.Lock()
	cur, exists := ls.aggregate.Accords().Lookup(gID)
	if !exists || cur == nil {
		ls.mu.Unlock()
		return true, nil, 0, "", fmt.Errorf("accord %q disappeared during v3 attest", gID)
	}
	cur.Head = rcpt
	cur.Height = h + 1
	cur.UpdatedAt = now
	cur.GuardStatuses = v3GuardStatusesFromFacts(v3Rec.Options, v3Rec.AttestedEvidence)
	ls.aggregate.Accords().RecordEvidence(gID, cur.Head, cur.Height, cur.GuardStatuses, now)
	ls.aggregate.Touch(now)
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_evidence_attested",
		Author:       RoleCoordinator,
		TaskName:     tn,
		AccordGateID: cur.GateID,
		Text:         summary,
		ReceiptHash:  rcpt,
		Head:         rcpt,
		Meta: map[string]string{
			"attested": fmt.Sprintf("%d/%d", len(v3Rec.AttestedEvidence), totalEvidenceSlots),
		},
	})
	_ = ls.persistAccordDirtyLocked(cur.GateID)
	ls.mu.Unlock()

	_, authWakes, wakeSeq, wakeReason, err := m.handleV3CompletionAfterEventOffLock(ls, gID, "automatic resolution once all ballots and deferred evidence were attested")
	if err != nil {
		return true, nil, 0, "", err
	}
	return true, authWakes, wakeSeq, wakeReason, nil
}

func (m *Manager) castV3AccordBallotLocked(ls *liveSwarm, rec *AccordRecord, caller, gateID string, req CastBallotRequest) (*AccordRecord, error) {
	if sanitizeName(req.VetoOptionID) != "" {
		ls.mu.Unlock()
		return nil, fmt.Errorf("v3 %s Accords do not support blocking vetoes (vote dissent instead)", rec.Privacy)
	}
	if err := checkProposalWindowBeforeVoteLocked(ls.aggregate.SwarmID(), rec); err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	vVault := ls.memberVaultLocked(caller)
	vID, vPub, ok, err := vVault.Identity(caller)
	if err != nil || !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("voter @%s identity missing", caller)
	}
	choices := make(map[string]nex.BallotPosition)
	for k, v := range req.Choices {
		if nk := sanitizeName(k); nk != "" {
			choices[nk] = v
		}
	}
	if opt := sanitizeName(req.OptionID); opt != "" {
		pos := req.Position
		if pos == "" {
			pos = nex.BallotApprove
		}
		choices[opt] = pos
	}
	if len(choices) == 0 {
		ls.mu.Unlock()
		return nil, errors.New("ballot requires option_id or choices")
	}

	rationale := nonEmpty(req.Rationale, "voter ballot")
	rationaleSalt, saltErr := newSealedRationaleSalt()
	if saltErr != nil {
		ls.mu.Unlock()
		return nil, saltErr
	}
	rationaleHash := ComputeSealedRationaleHash(rationaleSalt, rationale)

	prevPartCount, prevPartWeight := countAccordParticipation(rec)
	swarmID := ls.aggregate.SwarmID()
	accordID := rec.AccordID
	minAppCount, _, _, _, _, _ := resolveAccordQuorumDefaults(OpenAccordRequest{
		Quorum:                 uint64(len(rec.Voters)),
		MinParticipationWeight: uint64(len(rec.Voters)),
	}, len(rec.Voters), uint64(len(rec.Voters)), nex.TieBreakDeadlock)
	_ = minAppCount
	var totalVoterWeight uint64
	for _, vn := range rec.Voters {
		w := uint64(1)
		if rec.Weights != nil && rec.Weights[vn] > 0 {
			w = rec.Weights[vn]
		}
		totalVoterWeight += w
	}
	quorumMetBefore := prevPartCount > 0 && prevPartCount >= uint64(len(rec.Voters)) && prevPartWeight >= totalVoterWeight
	ls.mu.Unlock()

	v3Mgr := m.V3Accords()
	v3Pre, preErr := v3Mgr.Record(swarmID, gateID)
	if preErr != nil {
		return nil, preErr
	}
	if v3Pre.Phase != nex.TwoPhaseSealedVoting {
		return nil, fmt.Errorf("proposal window for accord %q is still open (phase=%s); close proposals first", gateID, v3Pre.Phase)
	}

	v3Rec, castErr := v3Mgr.CastSealedBallot(swarmID, gateID, vID, choices, rationaleHash, 0)
	if castErr != nil {
		return nil, fmt.Errorf("nexum v3 sealed ballot: %w", castErr)
	}
	if vErr := ls.vault.PutSealedBallotSecrets(accordID, caller, rationaleSalt, rationaleHash, rationale, nil); vErr != nil {
		return nil, fmt.Errorf("vault sealed rationale: %w", vErr)
	}

	ls.mu.Lock()
	cur, exists := ls.aggregate.Accords().Lookup(gateID)
	if !exists {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q disappeared during sealed ballot", gateID)
	}
	rec = cur

	now := time.Now().UTC()
	rcpt := nex.Hash(struct {
		AccordID      string `json:"accord_id"`
		VoterID       string `json:"voter_id"`
		RationaleHash string `json:"rationale_hash"`
	}{
		AccordID:      accordID,
		VoterID:       vPub.ID(),
		RationaleHash: rationaleHash,
	})
	rec.Ballots = append(rec.Ballots, AccordBallotRecord{
		Voter:       caller,
		Sealed:      true,
		Finalized:   true,
		ReceiptHash: rcpt,
		Timestamp:   now,
	})
	if rec.FinalizedVoters == nil {
		rec.FinalizedVoters = make(map[string]bool)
	}
	rec.FinalizedVoters[caller] = true
	rec.Height++
	rec.Head = rcpt
	rec.UpdatedAt = now
	ls.aggregate.Accords().RecordBallots(rec)
	ls.aggregate.Touch(now)
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_ballot_sealed",
		Author:       caller,
		AccordGateID: gateID,
		Text:         fmt.Sprintf("@%s cast a v3 NXOR01 CDS94 sealed ballot on Accord %q [choice hidden until tally]", caller, gateID),
		ReceiptHash:  rcpt,
		Head:         rcpt,
		Meta:         map[string]string{"sealed": "true", "protocol_version": fmt.Sprintf("%d", nex.ProtocolVersionV3)},
	})
	_ = ls.persistAccordDirtyLocked(gateID)

	curPartCount, curPartWeight := countAccordParticipation(rec)
	quorumMetAfter := curPartCount > 0 && curPartCount >= uint64(len(rec.Voters)) && curPartWeight >= totalVoterWeight
	quorumJustReached := !quorumMetBefore && quorumMetAfter
	allVoted := curPartCount >= uint64(len(rec.Voters))
	allEvidenceAttested := !v3HasPendingDeferredEvidence(rec, v3Rec)
	shouldHandleCompletion := allVoted && rec.AutoResolve && allEvidenceAttested

	cp := cloneAccord(rec)
	var coordConv, coordModel string
	if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled {
		coordConv = coordMem.ConversationID
		coordModel = coordMem.ModelEnum
	}
	seq := ls.aggregate.BoardSeq()
	ls.mu.Unlock()

	var (
		autoErr          error
		awaitingPartials bool
		authWakes        []accordWakeTarget
		authWakeSeq      uint64
		authWakeReason   string
	)
	if shouldHandleCompletion {
		releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
		if operationErr != nil {
			return nil, operationErr
		}
		awaitingPartials, authWakes, authWakeSeq, authWakeReason, autoErr = m.handleV3CompletionAfterEventOffLock(ls, gateID, "automatic resolution once all voters cast ballots")
		releaseOperation()
		ls.mu.RLock()
		if cur := ls.aggregate.Accords().Record(gateID); cur != nil {
			cp = cloneAccord(cur)
		}
		seq = ls.aggregate.BoardSeq()
		ls.mu.RUnlock()
	}

	if autoErr != nil {
		return cp, autoErr
	}
	for _, wp := range authWakes {
		m.waker.Schedule(swarmID, wp.name, wp.conv, wp.model, authWakeSeq, authWakeReason)
	}
	shouldWakeCoord := cp.Phase != nex.AccordPhaseOpen || allVoted || (!cp.AutoResolve && quorumJustReached)
	if coordConv != "" && shouldWakeCoord {
		var reason string
		switch {
		case cp.Phase != nex.AccordPhaseOpen && cp.Outcome != nil:
			reason = fmt.Sprintf("Accord %q resolved -> %s (winner=%q)", gateID, cp.Phase, cp.Outcome.WinningOptionID)
		case awaitingPartials:
			reason = fmt.Sprintf("All %d voters cast ballots on threshold Accord %q; waiting for >= t authority partial decryptions", len(cp.Voters), gateID)
		case allVoted && !allEvidenceAttested:
			reason = fmt.Sprintf("All %d voters cast ballots on Accord %q; waiting for deferred evidence attestation", len(cp.Voters), gateID)
		case allVoted:
			reason = fmt.Sprintf("All %d voters cast ballots on Accord %q (ready for nex_accord_resolve)", len(cp.Voters), gateID)
		default:
			reason = fmt.Sprintf("Quorum reached (%d/%d voters) on Accord %q (ready for nex_accord_resolve)", curPartCount, len(cp.Voters), gateID)
		}
		m.waker.Schedule(swarmID, RoleCoordinator, coordConv, coordModel, seq, reason)
	}
	return cp, nil
}

// resolveV3AccordOffLock completes v3 single-authority or threshold Accord tallying
// and state transition off ls.mu. Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (m *Manager) resolveV3AccordOffLock(ls *liveSwarm, gateID, _ string) error {
	gID := sanitizeName(gateID)
	coordID, _, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return errors.New("coordinator identity missing")
	}
	ls.mu.RLock()
	rec, exists := ls.aggregate.Accords().Lookup(gID)
	if !exists || rec == nil {
		ls.mu.RUnlock()
		return fmt.Errorf("accord %q not found", gID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		ls.mu.RUnlock()
		return nil
	}
	swarmID := ls.aggregate.SwarmID()
	goalID := ls.aggregate.NexumGoalID()
	accordID := rec.AccordID
	recGateID := rec.GateID
	resolveH := max(rec.VoteByHeight, rec.Height)
	if rec.ResolveByHeight > 0 && resolveH >= rec.ResolveByHeight {
		resolveH = rec.ResolveByHeight - 1
	}
	ls.mu.RUnlock()

	v3Mgr := m.V3Accords()
	v3Rec, vErr := v3Mgr.Record(swarmID, recGateID)
	if vErr != nil {
		return vErr
	}
	if v3Rec.Phase == nex.TwoPhaseOpenProposals {
		return fmt.Errorf("cannot resolve v3 accord %q while in phase %s (close proposals first)", recGateID, v3Rec.Phase)
	}
	if v3Rec.ThresholdEnabled && v3Rec.PartialCount < v3Rec.Threshold {
		return fmt.Errorf("%w: need %d verified authority partial decryptions on Accord %q (have %d)", nex.ErrThresholdQuorum, v3Rec.Threshold, recGateID, v3Rec.PartialCount)
	}

	var (
		baseBundle nex.TwoPhaseSealedAccordBundle
		tallies    []nex.OptionTally
		winnerID   string
		deadlock   nex.DeadlockReason
		finalHead  string
	)
	if v3Rec.ThresholdEnabled {
		var thBundle nex.TwoPhaseThresholdAccordBundle
		v3Rec, thBundle, err = v3Mgr.FinalizeThresholdTally(swarmID, recGateID, 0)
		if err != nil {
			return fmt.Errorf("finalize threshold tally: %w", err)
		}
		m.wipeLocalAuthorityCustodians(swarmID, recGateID)
		baseBundle = thBundle.Accord
		if thBundle.ThresholdTally != nil {
			tallies = thBundle.ThresholdTally.OptionTallies
			winnerID = thBundle.ThresholdTally.WinningOptionID
			deadlock = thBundle.ThresholdTally.DeadlockReason
			finalHead = thBundle.ThresholdTally.TallyDigest
		}
		if !isHex64(finalHead) {
			finalHead = nex.Hash(thBundle.ThresholdTally)
		}
	} else {
		var singleBundle nex.TwoPhaseSealedAccordBundle
		v3Rec, singleBundle, err = v3Mgr.TallySingleAuthority(swarmID, recGateID, coordID, 0)
		if err != nil {
			return fmt.Errorf("v3 single-authority tally: %w", err)
		}
		baseBundle = singleBundle
		if singleBundle.Tally != nil {
			tallies = singleBundle.Tally.OptionTallies
			winnerID = singleBundle.Tally.WinningOptionID
			deadlock = singleBundle.Tally.DeadlockReason
			finalHead = nex.Hash(singleBundle.Tally)
		}
	}

	weightByVoter := make(map[string]uint64, len(baseBundle.Spec.Voters))
	for _, v := range baseBundle.Spec.Voters {
		weightByVoter[v.Actor] = v.Weight
	}
	var partCount, partWeight uint64
	committedByActor := make(map[string]string, len(baseBundle.Ballots))
	for _, sb := range baseBundle.Ballots {
		partCount++
		partWeight += weightByVoter[sb.VoterID]
		committedByActor[sb.VoterID] = sb.Ballot.RationaleHash
	}
	var frozenOpts []nex.AccordOption
	if baseBundle.Freeze != nil {
		frozenOpts = baseBundle.Freeze.Options
	} else {
		frozenOpts = v3Rec.Options
	}
	outcome := v3OutcomeToAccordOutcome(baseBundle.Spec, frozenOpts, partCount, partWeight, tallies, winnerID, deadlock, v3Rec.AttestedEvidence, resolveH)
	gateRes := nex.GateResolution{
		GoalID:            goalID,
		GateID:            recGateID,
		AccordID:          accordID,
		Head:              finalHead,
		Phase:             outcome.Phase,
		WinningOptionID:   outcome.WinningOptionID,
		WinningCommitment: outcome.WinningCommitment,
		DeadlockReason:    outcome.DeadlockReason,
		OutcomeHash:       nex.Hash(outcome),
		ResolvedAtHeight:  outcome.ResolvedAtHeight,
	}

	ls.mu.Lock()
	cur, exists := ls.aggregate.Accords().Lookup(gID)
	if !exists || cur == nil {
		ls.mu.Unlock()
		return fmt.Errorf("accord %q disappeared during resolve", gID)
	}
	if cur.Phase != nex.AccordPhaseOpen {
		ls.mu.Unlock()
		return nil
	}
	rec = cur
	now := time.Now().UTC()
	next, projectionErr := ls.aggregate.Accords().Resolve(lifecycle.AccordResolution{Expected: lifecycle.AccordVersionOf(rec), GateID: recGateID, AccordID: accordID, Head: finalHead, Height: resolveH, Phase: outcome.Phase, Outcome: outcome, Gate: gateRes, Guards: v3GuardStatusesFromFacts(frozenOpts, v3Rec.AttestedEvidence), SealedProofOK: true, OutcomeHashStyle: lifecycle.ProjectedV3OutcomeHash, UpdateFreeze: true, FreezePhase: v3Rec.Phase, Now: now})
	if projectionErr != nil {
		ls.mu.Unlock()
		return projectionErr
	}
	*rec = *next
	ls.releaseSealedRationalesFromCommitmentsLocked(rec, partCount, committedByActor)
	rec.UpdatedAt = now
	ls.aggregate.Accords().RecordRationales(rec)
	ls.aggregate.Touch(now)

	unlockedTasks, blockedTasks := m.reconcileGateDependentTasksLocked(ls, rec.GateID, now)
	bypassedTasks, bypassCompleteWake := m.bypassAccordDeadBranchesLocked(ls, rec, blockedTasks, now)
	summary, meta := formatAccordResolvedCard(rec, gateRes, unlockedTasks, blockedTasks, ls.accordActorNamesLocked(rec.Voters))
	if len(bypassedTasks) > 0 {
		meta["bypassed_tasks"] = strings.Join(bypassedTasks, ",")
	}
	meta["protocol_version"] = fmt.Sprintf("%d", nex.ProtocolVersionV3)
	if v3Rec.ThresholdEnabled {
		meta["threshold"] = fmt.Sprintf("%d/%d", v3Rec.Threshold, v3Rec.TotalAuthorities)
		meta["custody_mode"] = v3Rec.CustodyMode
		meta["zero_single_host_custody"] = fmt.Sprintf("%t", v3Rec.ZeroSingleHostCustody)
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_resolved",
		Author:       RoleCoordinator,
		Mentions:     rec.Voters,
		AccordGateID: rec.GateID,
		Text:         summary,
		ReceiptHash:  finalHead,
		Head:         finalHead,
		Meta:         meta,
	})
	m.recordAccordDeadlockAttentionLocked(ls, rec, gateRes, summary, now)
	_ = ls.persistAccordDirtyLocked(rec.GateID)
	ls.mu.Unlock()
	if len(bypassedTasks) > 0 && m != nil {
		m.DrainWaitingPathsForSwarms([]string{ls.swarmID})
		if bypassCompleteWake != nil && m.waker != nil {
			m.waker.ScheduleEvent(*bypassCompleteWake)
		}
	}
	return nil
}

// bypassAccordDeadBranchesLocked invokes autoBypassDeadBranchesErrLocked after
// reconcileGateDependentTasksLocked so tasks gated on a losing Accord option or
// mismatched terminal phase transition cleanly into terminal TaskStatusBypassed
// (with BypassedByGate and signed TaskLifecycleReceipt) plus downstream cascade.
func (m *Manager) bypassAccordDeadBranchesLocked(ls *liveSwarm, rec *AccordRecord, _ []string, now time.Time) ([]string, *wakeRequest) {
	if ls == nil || !ls.aggregate.Hydrated() || rec == nil || rec.Phase == nex.AccordPhaseOpen {
		return nil, nil
	}
	reason := fmt.Sprintf("accord %q resolved -> %s", rec.GateID, rec.Phase)
	if rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
		reason = fmt.Sprintf("accord %q resolved -> %s (winner=%q)", rec.GateID, rec.Phase, rec.Outcome.WinningOptionID)
	}
	byp, bErr := m.autoBypassDeadBranchesErrLocked(ls, RoleCoordinator, reason, now, true)
	if bErr != nil || len(byp) == 0 {
		return nil, nil
	}
	if ls.aggregate.AutoSettle() && allTasksTerminalWithSurgeryLocked(ls) && !ls.hasOpenAccordsLocked() {
		wakes := ls.appendSwarmCompleteWakeIfDoneLocked(nil, byp[len(byp)-1])
		if len(wakes) > 0 {
			return byp, &wakes[0]
		}
	}
	return byp, nil
}

func (ls *liveSwarm) collectV3AuthorityTargetsLocked(authorities []nex.ThresholdAuthority) ([]string, []accordWakeTarget, map[string]string) {
	actorToMember := make(map[string]string)
	if coordPub, ok, err := ls.vault.PublicKey(RoleCoordinator); err == nil && ok {
		actorToMember[coordPub.ID()] = RoleCoordinator
	}
	for name, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		if pub, ok, err := ls.memberVaultLocked(name).PublicKey(name); err == nil && ok {
			actorToMember[pub.ID()] = name
		}
	}
	var names []string
	var wakes []accordWakeTarget
	seen := make(map[string]bool)
	for _, ta := range authorities {
		mn, ok := actorToMember[ta.Actor]
		if !ok || seen[mn] {
			continue
		}
		seen[mn] = true
		names = append(names, mn)
		if mem := ls.aggregate.Member(mn); mem != nil && mem.State != MemberStateKilled {
			wakes = append(wakes, accordWakeTarget{mn, mem.ConversationID, mem.ModelEnum})
		}
	}
	return names, wakes, actorToMember
}

// handleV3CompletionAfterEventOffLock checks quorum/evidence completion for a v3 Accord
// and runs PrepareThresholdSnapshot or resolveAccordOffLock completely off ls.mu.
// Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (m *Manager) handleV3CompletionAfterEventOffLock(ls *liveSwarm, gateID, autoReason string) (awaitingPartials bool, authWakes []accordWakeTarget, wakeSeq uint64, wakeReason string, err error) {
	gID := sanitizeName(gateID)
	ls.mu.RLock()
	rec := ls.aggregate.Accords().Record(gID)
	if rec == nil || rec.Phase != nex.AccordPhaseOpen || !rec.AutoResolve || m == nil {
		ls.mu.RUnlock()
		return false, nil, 0, "", nil
	}
	votedActors := make(map[string]bool, len(rec.Ballots))
	for _, b := range rec.Ballots {
		votedActors[b.Voter] = true
	}
	if len(votedActors) < len(rec.Voters) {
		ls.mu.RUnlock()
		return false, nil, 0, "", nil
	}
	swarmID := ls.aggregate.SwarmID()
	recGateID := rec.GateID
	recSnap := *cloneAccord(rec)
	ls.mu.RUnlock()

	v3Rec, vErr := m.V3Accords().Record(swarmID, recGateID)
	if vErr != nil || v3Rec.Phase != nex.TwoPhaseSealedVoting || v3HasPendingDeferredEvidence(&recSnap, v3Rec) {
		return false, nil, 0, "", nil
	}
	if !v3Rec.ThresholdEnabled || v3Rec.PartialCount >= v3Rec.Threshold {
		return false, nil, 0, "", m.resolveAccordOffLock(ls, recGateID, autoReason)
	}

	snap, sErr := m.V3Accords().PrepareThresholdSnapshot(swarmID, recGateID)
	if sErr != nil {
		return true, nil, 0, "", sErr
	}

	ls.mu.Lock()
	cur := ls.aggregate.Accords().Record(gID)
	if cur == nil || cur.Phase != nex.AccordPhaseOpen {
		ls.mu.Unlock()
		return false, nil, 0, "", nil
	}
	now := time.Now().UTC()
	cur.UpdatedAt = now
	ls.aggregate.Accords().RecordThresholdActivity(cur.GateID, now)
	ls.aggregate.Touch(now)
	authNames, wakes, _ := ls.collectV3AuthorityTargetsLocked(v3Rec.ThresholdAuthorities)
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_threshold_awaiting_partials",
		Author:       RoleCoordinator,
		Mentions:     authNames,
		AccordGateID: cur.GateID,
		Text: fmt.Sprintf(
			"Threshold Accord %q snapshot prepared (%s); awaiting %d/%d verified authority partial decryptions (%s)",
			cur.GateID, shortStr(snap.AggregateDigest, 12), v3Rec.PartialCount, v3Rec.Threshold, v3Rec.CustodyMode,
		),
		ReceiptHash: snap.AggregateDigest,
		Head:        cur.Head,
		Meta: map[string]string{
			"aggregate_digest":         snap.AggregateDigest,
			"partials":                 fmt.Sprintf("%d/%d", v3Rec.PartialCount, v3Rec.Threshold),
			"custody_mode":             v3Rec.CustodyMode,
			"zero_single_host_custody": fmt.Sprintf("%t", v3Rec.ZeroSingleHostCustody),
		},
	})
	_ = ls.persistAccordDirtyLocked(cur.GateID)
	ls.mu.Unlock()
	wakeReason = fmt.Sprintf(
		"threshold Accord %q voting complete (aggregate=%s); submit your independent (%d,%d)-Threshold partial decryption via SubmitAccordThresholdPartial / ContributeAccordThresholdPartial (%d/%d submitted)",
		recGateID, shortStr(snap.AggregateDigest, 12), v3Rec.Threshold, v3Rec.TotalAuthorities, v3Rec.PartialCount, v3Rec.Threshold,
	)
	return true, wakes, entry.Seq, wakeReason, nil
}

// PrepareThresholdSnapshotRequest freezes the public homomorphic aggregate snapshot
// of a v3 threshold Accord so off-host authorities can compute verifiable partials.
type PrepareThresholdSnapshotRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id,omitempty"`
	GateID       string `json:"gate_id"`
}

// PrepareAccordThresholdSnapshot computes and freezes the public aggregate ciphertext
// snapshot for a v3 threshold Accord using only public key material.
func (m *Manager) PrepareAccordThresholdSnapshot(req PrepareThresholdSnapshotRequest) (nex.TwoPhaseThresholdSnapshot, error) {
	ls, _, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nex.TwoPhaseThresholdSnapshot{}, err
	}
	gateID := sanitizeName(req.GateID)
	if gateID == "" {
		return nex.TwoPhaseThresholdSnapshot{}, errors.New("gate_id is required")
	}
	ls.mu.Lock()
	swarmID := ls.aggregate.SwarmID()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.Unlock()
		return nex.TwoPhaseThresholdSnapshot{}, fmt.Errorf("accord %q not found", gateID)
	}
	if !IsV3AccordPrivacy(rec.Privacy) {
		ls.mu.Unlock()
		return nex.TwoPhaseThresholdSnapshot{}, ErrV3ThresholdDisabled
	}
	ls.mu.Unlock()
	return m.V3Accords().PrepareThresholdSnapshot(swarmID, gateID)
}

// SubmitThresholdPartialRequest submits an externally signed (t,n)-Threshold Paillier
// Chaum-Pedersen partial decryption computed off-host by a threshold authority.
type SubmitThresholdPartialRequest struct {
	SwarmID      string                                 `json:"swarm_id"`
	CallerConvID string                                 `json:"caller_conv_id,omitempty"`
	GateID       string                                 `json:"gate_id"`
	Partial      nex.TwoPhaseThresholdPartialDecryption `json:"partial"`
}

// ContributeThresholdPartialRequest directs an individual threshold authority member
// (authenticated strictly via CallerConvID) to compute and submit ONLY its own
// Chaum-Pedersen partial decryption using its own isolated custodian share.
type ContributeThresholdPartialRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id"`
	GateID       string `json:"gate_id"`
}

// SubmitAccordThresholdPartial verifies and records an off-host threshold authority's
// signed Chaum-Pedersen partial decryption, auto-resolving only once >= t valid
// partials have been contributed and all ballots/evidence are satisfied.
func (m *Manager) SubmitAccordThresholdPartial(req SubmitThresholdPartialRequest) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	gateID := sanitizeName(req.GateID)
	if gateID == "" {
		return nil, errors.New("gate_id is required")
	}

	ls.mu.RLock()
	swarmID := ls.aggregate.SwarmID()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		phase := rec.Phase
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q is already %s", gateID, phase)
	}
	if !IsV3AccordPrivacy(rec.Privacy) {
		ls.mu.RUnlock()
		return nil, ErrV3ThresholdDisabled
	}
	ls.mu.RUnlock()

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()
	return m.submitAccordThresholdPartialAndMaybeResolve(ls, swarmID, gateID, caller, req.Partial)
}

// ContributeAccordThresholdPartial authenticates CallerConvID, retrieves ONLY that
// caller's own isolated ThresholdAuthorityCustodian share and KeyVault Identity (never
// permitting coordinator unilateral share collection), computes and verifies its partial
// decryption, and records it toward the (t,n) threshold quorum.
func (m *Manager) ContributeAccordThresholdPartial(req ContributeThresholdPartialRequest) (*AccordRecord, nex.TwoPhaseThresholdPartialDecryption, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, err
	}
	gateID := sanitizeName(req.GateID)
	if gateID == "" {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, errors.New("gate_id is required")
	}

	ls.mu.RLock()
	swarmID := ls.aggregate.SwarmID()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.RUnlock()
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		phase := rec.Phase
		ls.mu.RUnlock()
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("accord %q is already %s", gateID, phase)
	}
	if !IsV3AccordPrivacy(rec.Privacy) {
		ls.mu.RUnlock()
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, ErrV3ThresholdDisabled
	}
	var (
		callerID nex.Identity
		hasID    bool
		idErr    error
	)
	if caller == RoleCoordinator {
		callerID, _, hasID, idErr = ls.vault.Identity(RoleCoordinator)
	} else {
		mem := ls.aggregate.Member(caller)
		if mem == nil || mem.State == MemberStateKilled {
			ls.mu.RUnlock()
			return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("threshold authority @%s is not an active swarm member", caller)
		}
		callerID, _, hasID, idErr = ls.memberVaultLocked(caller).Identity(caller)
	}
	ls.mu.RUnlock()
	if idErr != nil || !hasID {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("threshold authority @%s identity missing", caller)
	}

	custodian, hasShare := m.getLocalAuthorityCustodian(swarmID, gateID, caller)
	if !hasShare || custodian == nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("%w: @%s holds no local threshold share custodian on Accord %q", nex.ErrTwoPhaseAuthority, caller, gateID)
	}

	// Compute Chaum-Pedersen partial decryption outside opLock/ls.mu so authorities compute concurrently.
	v3Mgr := m.V3Accords()
	v3Rec, rErr := v3Mgr.Record(swarmID, gateID)
	if rErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, rErr
	}
	if !v3Rec.ThresholdEnabled {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, ErrV3ThresholdDisabled
	}
	snap, sErr := v3Mgr.PrepareThresholdSnapshot(swarmID, gateID)
	if sErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, sErr
	}
	ts, tErr := v3Mgr.NextPartialTimestamp(swarmID, gateID)
	if tErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, tErr
	}
	partial, pErr := custodian.ComputePartial(v3Rec.ThresholdAuthorities, snap, callerID, ts)
	if pErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, pErr
	}

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, operationErr
	}
	updated, subErr := m.submitAccordThresholdPartialAndMaybeResolve(ls, swarmID, gateID, caller, partial)
	releaseOperation()
	if subErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, subErr
	}
	return updated, partial, nil
}

// submitAccordThresholdPartialAndMaybeResolve must be called with accordOpLock(gateID) held and ls.mu NOT held.
func (m *Manager) submitAccordThresholdPartialAndMaybeResolve(
	ls *liveSwarm,
	swarmID, gateID, submitter string,
	partial nex.TwoPhaseThresholdPartialDecryption,
) (*AccordRecord, error) {
	v3Rec, sErr := m.V3Accords().SubmitThresholdPartial(swarmID, gateID, partial)
	if sErr != nil {
		return nil, sErr
	}

	ls.mu.Lock()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		cp := cloneAccord(rec)
		ls.mu.Unlock()
		return cp, nil
	}
	_, _, actorToMember := ls.collectV3AuthorityTargetsLocked(v3Rec.ThresholdAuthorities)
	authorLabel := submitter
	if authMem, found := actorToMember[partial.AuthorityActor]; found {
		authorLabel = authMem
	}
	now := time.Now().UTC()
	rec.UpdatedAt = now
	ls.aggregate.Accords().RecordThresholdActivity(rec.GateID, now)
	ls.aggregate.Touch(now)
	rcpt := nex.Hash(partial)
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_threshold_partial",
		Author:       authorLabel,
		AccordGateID: gateID,
		Text: fmt.Sprintf(
			"@%s contributed verified (%d,%d)-Threshold Chaum-Pedersen partial decryption #%d on Accord %q (%d/%d quorum)",
			authorLabel, v3Rec.Threshold, v3Rec.TotalAuthorities, partial.AuthorityIndex, gateID, v3Rec.PartialCount, v3Rec.Threshold,
		),
		ReceiptHash: rcpt,
		Head:        rec.Head,
		Meta: map[string]string{
			"authority_index": fmt.Sprintf("%d", partial.AuthorityIndex),
			"authority_actor": partial.AuthorityActor,
			"partials":        fmt.Sprintf("%d/%d", v3Rec.PartialCount, v3Rec.Threshold),
		},
	})

	votedActors := make(map[string]bool, len(rec.Ballots))
	for _, b := range rec.Ballots {
		votedActors[b.Voter] = true
	}
	allVoted := len(votedActors) >= len(rec.Voters)
	allEvidenceAttested := !v3HasPendingDeferredEvidence(rec, v3Rec)
	thresholdMet := v3Rec.PartialCount >= v3Rec.Threshold
	shouldAutoResolve := thresholdMet && rec.AutoResolve && allVoted && allEvidenceAttested && v3Rec.Phase == nex.TwoPhaseSealedVoting

	_ = ls.persistAccordDirtyLocked(gateID)
	cp := cloneAccord(rec)
	var coordConv, coordModel string
	if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled {
		coordConv = coordMem.ConversationID
		coordModel = coordMem.ModelEnum
	}
	seq := ls.aggregate.BoardSeq()
	ls.mu.Unlock()

	var resolveErr error
	if shouldAutoResolve {
		resolveErr = m.resolveAccordOffLock(ls, gateID, fmt.Sprintf("automatic threshold resolution once %d/%d authority partials verified", v3Rec.PartialCount, v3Rec.Threshold))
		ls.mu.RLock()
		if cur := ls.aggregate.Accords().Record(gateID); cur != nil {
			cp = cloneAccord(cur)
		}
		seq = ls.aggregate.BoardSeq()
		ls.mu.RUnlock()
	}

	if resolveErr != nil {
		return cp, resolveErr
	}
	if coordConv != "" {
		var reason string
		switch {
		case cp.Phase != nex.AccordPhaseOpen && cp.Outcome != nil:
			reason = fmt.Sprintf("Threshold Accord %q resolved -> %s (winner=%q)", gateID, cp.Phase, cp.Outcome.WinningOptionID)
		case thresholdMet && !cp.AutoResolve:
			reason = fmt.Sprintf("Threshold quorum reached (%d/%d partials) on Accord %q (ready for nex_accord_resolve)", v3Rec.PartialCount, v3Rec.Threshold, gateID)
		}
		if reason != "" {
			m.waker.Schedule(swarmID, RoleCoordinator, coordConv, coordModel, seq, reason)
		}
	}
	return cp, nil
}

func v3HasPendingDeferredEvidence(rec *AccordRecord, v3Rec *V3AccordRecord) bool {
	if rec == nil || (len(rec.EvidenceTasks) == 0 && len(rec.EvidenceProtocols) == 0) {
		return false
	}
	attested := make(map[string]bool)
	var frozenOpts []nex.AccordOption
	if v3Rec != nil {
		for _, f := range v3Rec.AttestedEvidence {
			attested[f.EvidenceID] = true
		}
		if v3Rec.Freeze != nil {
			frozenOpts = v3Rec.Freeze.Options
		} else {
			frozenOpts = v3Rec.Options
		}
	}
	allowUnattested := make(map[string]bool)
	for _, opt := range frozenOpts {
		for _, p := range opt.Guard.AllOf {
			if p.Op == nex.GuardNotAttested {
				allowUnattested[p.EvidenceID] = true
			}
		}
		for _, p := range opt.Guard.AnyOf {
			if p.Op == nex.GuardNotAttested {
				allowUnattested[p.EvidenceID] = true
			}
		}
	}
	for _, tn := range rec.EvidenceTasks {
		clean := sanitizeName(tn)
		if clean != "" && !attested[clean] && !allowUnattested[clean] {
			return true
		}
	}
	for _, ep := range rec.EvidenceProtocols {
		if ep.ID != "" && !attested[ep.ID] && !allowUnattested[ep.ID] {
			return true
		}
	}
	return false
}

func (m *Manager) expireV3AccordLocked(ls *liveSwarm, rec *AccordRecord) (*AccordRecord, []string, *wakeRequest) {
	if m != nil {
		m.wipeLocalAuthorityCustodians(ls.aggregate.SwarmID(), rec.GateID)
	}
	now := time.Now().UTC()
	head := nonEmpty(rec.Head, rec.AccordID)
	rec.Phase = nex.AccordPhaseExpired
	rec.Height = max(rec.ResolveByHeight, rec.Height)
	rec.Head = head
	rec.Outcome = &nex.AccordOutcome{
		Phase:            nex.AccordPhaseExpired,
		ResolvedAtHeight: rec.Height,
	}
	gateRes := nex.GateResolution{
		GoalID:           ls.aggregate.NexumGoalID(),
		GateID:           rec.GateID,
		AccordID:         rec.AccordID,
		Head:             head,
		Phase:            nex.AccordPhaseExpired,
		OutcomeHash:      nex.Hash(rec.Outcome),
		ResolvedAtHeight: rec.Height,
	}
	rec.GateResolution = &gateRes
	rec.SealedProofOK = false
	rec.ReleasedRationales = nil
	rec.TamperedRationales = 0
	rec.RationaleReleaseSuppressedReason = fmt.Sprintf("suppressed: accord phase is %s (requires decided or deadlocked)", rec.Phase)
	rec.UpdatedAt = now
	ls.aggregate.Accords().Expire(rec)
	ls.aggregate.Touch(now)

	unlockedTasks, blockedTasks := m.reconcileGateDependentTasksLocked(ls, rec.GateID, now)
	bypassedTasks, bypassWake := m.bypassAccordDeadBranchesLocked(ls, rec, blockedTasks, now)
	summary, meta := formatAccordResolvedCard(rec, gateRes, unlockedTasks, blockedTasks, ls.accordActorNamesLocked(rec.Voters))
	if len(bypassedTasks) > 0 {
		meta["bypassed_tasks"] = strings.Join(bypassedTasks, ",")
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_resolved",
		Author:       RoleCoordinator,
		Mentions:     rec.Voters,
		AccordGateID: rec.GateID,
		Text:         summary,
		ReceiptHash:  head,
		Head:         head,
		Meta:         meta,
	})
	_ = ls.persistAccordDirtyLocked(rec.GateID)
	return cloneAccord(rec), bypassedTasks, bypassWake
}

// ExpireAccord transitions an open Accord to terminal AccordPhaseExpired at ResolveByHeight
// (coordinator-only), suppressing any sealed rationale release.
func (m *Manager) ExpireAccord(req ResolveAccordRequest) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may expire an Accord")
	}
	gateID := sanitizeName(req.GateID)

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for ExpireAccord(%q): %w", gateID, sErr)
	}
	defer releaseStores()

	ls.mu.Lock()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		cp := cloneAccord(rec)
		ls.mu.Unlock()
		return cp, nil
	}
	if IsV3AccordPrivacy(rec.Privacy) {
		cp, bTasks, bWake := m.expireV3AccordLocked(ls, rec)
		ls.mu.Unlock()
		if len(bTasks) > 0 {
			m.DrainWaitingPathsForSwarms([]string{ls.swarmID})
			if bWake != nil && m.waker != nil {
				m.waker.ScheduleEvent(*bWake)
			}
		}
		return cp, nil
	}
	expireH := rec.ResolveByHeight
	if rec.Height > expireH {
		expireH = rec.Height
	}
	accordID := rec.AccordID
	goalID := ls.aggregate.NexumGoalID()
	ls.mu.Unlock()

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return nil, errors.New("coordinator identity missing")
	}
	accordScope := "swarm/accord/" + gateID
	reason := nonEmpty(req.Reason, "accord expired at resolution deadline")

	verifiedView, err := stores.Accords.Transact(accordID, expireH, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		cmd := newAccordCommand(accordID, view.Head, coordPub.ID(), "coordinator", accordScope, "expire", sanitizeName("expire-"+gateID), expireH)
		cmd.Expire = &nex.ExpirePayload{ReasonHash: nex.Hash(reason)}
		sig, err := nex.SignAccordCommand(coordID, cmd)
		if err != nil {
			return nex.AccordCommand{}, nil, false, err
		}
		return cmd, sig, true, nil
	})
	if err != nil {
		return nil, fmt.Errorf("nexum AccordStore.Transact(expire): %w", err)
	}
	head := verifiedView.Head
	bundle, err := stores.Accords.Export(accordID)
	if err != nil {
		return nil, fmt.Errorf("export expired accord bundle: %w", err)
	}

	gateRes, recErr := stores.Coordination.RecordAccord(goalID, gateID, bundle, head)
	if recErr != nil {
		return nil, fmt.Errorf("CoordinationStore.RecordAccord(%q): %w", gateID, recErr)
	}

	ls.mu.Lock()
	rec, exists := ls.aggregate.Accords().Lookup(gateID)
	if !exists {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q disappeared during expire", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		cp := cloneAccord(rec)
		ls.mu.Unlock()
		return cp, nil
	}
	now := time.Now().UTC()
	rec.Phase = verifiedView.Phase
	rec.Head = head
	rec.Height = expireH
	rec.Outcome = verifiedView.Outcome
	rec.GateResolution = &gateRes
	rec.SealedProofOK = false
	if rec.Privacy == nex.BallotPrivacySealedPaillier {
		ls.releaseSealedRationalesLocked(rec, verifiedView)
	}
	rec.UpdatedAt = now
	ls.aggregate.Accords().Expire(rec)
	ls.aggregate.Touch(now)

	unlockedTasks, blockedTasks := m.reconcileGateDependentTasksLocked(ls, rec.GateID, now)
	bypassedTasks, bypassWake := m.bypassAccordDeadBranchesLocked(ls, rec, blockedTasks, now)
	summary, meta := formatAccordResolvedCard(rec, gateRes, unlockedTasks, blockedTasks, ls.accordActorNamesLocked(rec.Voters))
	if len(bypassedTasks) > 0 {
		meta["bypassed_tasks"] = strings.Join(bypassedTasks, ",")
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_resolved",
		Author:       RoleCoordinator,
		Mentions:     rec.Voters,
		AccordGateID: rec.GateID,
		Text:         summary,
		ReceiptHash:  head,
		Head:         head,
		Meta:         meta,
	})
	_ = ls.persistAccordDirtyLocked(rec.GateID)
	cp := cloneAccord(rec)
	ls.mu.Unlock()
	if len(bypassedTasks) > 0 {
		m.DrainWaitingPathsForSwarms([]string{ls.swarmID})
		if bypassWake != nil && m.waker != nil {
			m.waker.ScheduleEvent(*bypassWake)
		}
	}
	return cp, nil
}

// PromoteAccordRequest configures two-stage promotion of a verified terminal public
// brainstorm Accord (Stage 1) into a fixed-option Stage-2 Accord (default: sealed_paillier)
// whose AccordSpec.PolicyHash commits the Stage-1 lineage and frozen option IDs.
type PromoteAccordRequest struct {
	SwarmID                 string                `json:"swarm_id,omitempty"`
	CallerConvID            string                `json:"caller_conv_id,omitempty"`
	SourceGateID            string                `json:"source_gate_id"`
	TargetGateID            string                `json:"target_gate_id"`
	Title                   string                `json:"title,omitempty"`
	Purpose                 string                `json:"purpose,omitempty"`
	Domain                  string                `json:"domain,omitempty"`
	TopK                    int                   `json:"top_k,omitempty"`
	OptionIDs               []string              `json:"option_ids,omitempty"`
	Privacy                 nex.BallotPrivacy     `json:"privacy,omitempty"` // default sealed_paillier
	BallotMode              nex.BallotMode        `json:"ballot_mode,omitempty"`
	Voters                  []string              `json:"voters,omitempty"`
	SubcommitteeMembers     []string              `json:"subcommittee_members,omitempty"`
	DeriveFromTasks         []string              `json:"derive_from_tasks,omitempty"`
	Weights                 map[string]uint64     `json:"weights,omitempty"`
	VoterRoles              map[string][]string   `json:"voter_roles,omitempty"`
	MandatoryRoles          []nex.RoleRequirement `json:"mandatory_roles,omitempty"`
	EvidenceTasks           []string              `json:"evidence_tasks,omitempty"`
	CarryGuards             bool                  `json:"carry_guards,omitempty"`
	AllowVeto               bool                  `json:"allow_veto,omitempty"`
	VetoOverridable         bool                  `json:"veto_overridable,omitempty"`
	OverrideWeight          uint64                `json:"override_weight,omitempty"`
	VetoAllowedRoles        []string              `json:"veto_allowed_roles,omitempty"`
	VetoRequireEvidence     *bool                 `json:"veto_require_evidence,omitempty"`
	MaxVetoesPerActor       uint32                `json:"max_vetoes_per_actor,omitempty"`
	AutoResolve             *bool                 `json:"auto_resolve,omitempty"`
	RevealRationaleAuthors  bool                  `json:"reveal_rationale_authors,omitempty"`
	Quorum                  uint64                `json:"quorum,omitempty"`
	Threshold               uint64                `json:"threshold,omitempty"`
	MinParticipationWeight  uint64                `json:"min_participation_weight,omitempty"`
	MinApprovalCount        uint64                `json:"min_approval_count,omitempty"`
	MinApprovalW            uint64                `json:"min_approval_weight,omitempty"`
	MinApprovalMarginWeight uint64                `json:"min_approval_margin_weight,omitempty"`
	TieBreak                nex.TieBreakPolicy    `json:"tie_break,omitempty"`
}

// PromoteAccord offline-verifies a terminal decided public brainstorm Accord (Stage 1)
// via nex.VerifyAccordBundle, freezes 1..32 canonical options with deterministic top_k
// tie-breaking, commits Stage-1 lineage into Stage-2 AccordSpec.PolicyHash, forces
// AllowProposals=false, atomically carries over or clears coupled guards/roles/bindings,
// and opens the Stage-2 Accord (default: sealed_paillier). Coordinator-only.
func (m *Manager) PromoteAccord(_ context.Context, swarmID, callerConvID string, req PromoteAccordRequest) (*AccordRecord, error) {
	swarmID = nonEmpty(swarmID, req.SwarmID)
	callerConvID = nonEmpty(callerConvID, req.CallerConvID)
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may promote an Accord")
	}
	sourceGateID := sanitizeName(req.SourceGateID)
	targetGateID := sanitizeName(req.TargetGateID)
	if sourceGateID == "" || targetGateID == "" {
		return nil, errors.New("source_gate_id and target_gate_id are required")
	}
	if sourceGateID == targetGateID {
		return nil, fmt.Errorf("target_gate_id %q must differ from source_gate_id", targetGateID)
	}
	if req.TopK < 0 {
		return nil, fmt.Errorf("top_k must be >= 0 (got %d)", req.TopK)
	}

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for PromoteAccord(%q): %w", sourceGateID, sErr)
	}

	ls.mu.RLock()
	src, ok := ls.aggregate.Accords().Lookup(sourceGateID)
	if !ok || src == nil {
		ls.mu.RUnlock()
		releaseStores()
		return nil, fmt.Errorf("source accord %q not found", sourceGateID)
	}
	if ls.aggregate.Accords().Has(targetGateID) {
		ls.mu.RUnlock()
		releaseStores()
		return nil, fmt.Errorf("target accord gate %q already exists", targetGateID)
	}
	if src.Privacy != nex.BallotPrivacyPublic {
		priv := src.Privacy
		ls.mu.RUnlock()
		releaseStores()
		return nil, fmt.Errorf("source accord %q must be a public Accord (got privacy=%s)", sourceGateID, priv)
	}
	srcIsTieDeadlock := src.Phase == nex.AccordPhaseDeadlocked && src.Outcome != nil && src.Outcome.DeadlockReason == nex.DeadlockTie
	if src.Phase != nex.AccordPhaseDecided && !srcIsTieDeadlock {
		ph := src.Phase
		var dlReason nex.DeadlockReason
		if src.Outcome != nil {
			dlReason = src.Outcome.DeadlockReason
		}
		ls.mu.RUnlock()
		releaseStores()
		if dlReason != "" {
			return nil, fmt.Errorf("source accord %q must be terminal decided or deadlocked(unbroken_tie) before promotion (got phase=%s reason=%s)", sourceGateID, ph, dlReason)
		}
		return nil, fmt.Errorf("source accord %q must be terminal decided or deadlocked(unbroken_tie) before promotion (got phase=%s)", sourceGateID, ph)
	}
	srcAccordID := src.AccordID
	srcHead := src.Head
	srcPurpose := src.Purpose
	srcDomain := src.Domain
	srcEvidenceTasks := slices.Clone(src.EvidenceTasks)
	srcMandatoryRoles := slices.Clone(src.MandatoryRoles)
	srcWeights := make(map[string]uint64, len(src.Weights))
	for k, v := range src.Weights {
		srcWeights[k] = v
	}
	srcVoterRoles := make(map[string][]string, len(src.VoterRoles))
	for k, v := range src.VoterRoles {
		srcVoterRoles[k] = slices.Clone(v)
	}
	var activeSrcVoters []string
	for _, vn := range src.Voters {
		if vn == "" || vn == RoleCoordinator || slices.Contains(activeSrcVoters, vn) {
			continue
		}
		if mem := ls.aggregate.Member(vn); mem != nil && mem.State != MemberStateKilled {
			activeSrcVoters = append(activeSrcVoters, vn)
			if len(activeSrcVoters) >= maxAccordVoters {
				break
			}
		}
	}
	ls.mu.RUnlock()

	// Offline verify Stage-1 bundle completely outside ls.mu before trusting its options/outcome.
	srcBundle, err := stores.Accords.Export(srcAccordID)
	releaseStores()
	if err != nil {
		return nil, fmt.Errorf("export source accord %q bundle: %w", sourceGateID, err)
	}
	verifiedView, err := VerifyAccordBundleCached(DefaultProofCache(), srcBundle, srcAccordID, srcHead)
	if err != nil {
		return nil, fmt.Errorf("offline verify source accord %q failed: %w", sourceGateID, err)
	}
	if srcBundle.Spec.Rules.BallotPrivacy != nex.BallotPrivacyPublic {
		return nil, fmt.Errorf("verified source accord %q is not public (got %s)", sourceGateID, srcBundle.Spec.Rules.BallotPrivacy)
	}
	verifiedIsTieDeadlock := verifiedView.Phase == nex.AccordPhaseDeadlocked &&
		verifiedView.Outcome != nil &&
		verifiedView.Outcome.DeadlockReason == nex.DeadlockTie
	if (verifiedView.Phase != nex.AccordPhaseDecided && !verifiedIsTieDeadlock) || verifiedView.Outcome == nil {
		return nil, fmt.Errorf("verified source accord %q is not terminal decided or deadlocked(unbroken_tie) (phase=%s)", sourceGateID, verifiedView.Phase)
	}
	srcOutcomeHash := nex.Hash(*verifiedView.Outcome)

	optByID := make(map[string]nex.AccordOption, len(verifiedView.Options))
	for _, ro := range verifiedView.Options {
		optByID[ro.Option.ID] = ro.Option
	}
	tallyByID := make(map[string]nex.OptionTally, len(verifiedView.Outcome.Tallies))
	for _, tl := range verifiedView.Outcome.Tallies {
		tallyByID[tl.OptionID] = tl
	}

	var frozenOpts []nex.AccordOption
	if len(req.OptionIDs) > 0 {
		seen := make(map[string]bool, len(req.OptionIDs))
		for _, rawID := range req.OptionIDs {
			oid := sanitizeName(rawID)
			if oid == "" || seen[oid] {
				continue
			}
			opt, exists := optByID[oid]
			if !exists {
				return nil, fmt.Errorf("requested option %q not found in verified source accord %q", rawID, sourceGateID)
			}
			seen[oid] = true
			frozenOpts = append(frozenOpts, opt)
		}
		if len(frozenOpts) == 0 {
			return nil, errors.New("option_ids resolved to zero valid options")
		}
		if len(frozenOpts) > maxAccordOptions {
			return nil, fmt.Errorf("cannot promote more than %d options (got %d)", maxAccordOptions, len(frozenOpts))
		}
	} else {
		tiedSet := make(map[string]bool, len(verifiedView.Outcome.TiedOptionIDs))
		for _, tid := range verifiedView.Outcome.TiedOptionIDs {
			if tid != "" {
				tiedSet[tid] = true
			}
		}
		candidates := make([]nex.AccordOption, 0, len(verifiedView.Options))
		for _, ro := range verifiedView.Options {
			candidates = append(candidates, ro.Option)
		}
		winnerID := verifiedView.Outcome.WinningOptionID
		slices.SortFunc(candidates, func(a, b nex.AccordOption) int {
			aWin := a.ID == winnerID
			bWin := b.ID == winnerID
			if aWin != bWin {
				if aWin {
					return -1
				}
				return 1
			}
			aTied := tiedSet[a.ID]
			bTied := tiedSet[b.ID]
			if aTied != bTied {
				if aTied {
					return -1
				}
				return 1
			}
			ta := tallyByID[a.ID]
			tb := tallyByID[b.ID]
			if ta.Eligible != tb.Eligible {
				if ta.Eligible {
					return -1
				}
				return 1
			}
			if ta.ApproveWeight != tb.ApproveWeight {
				if ta.ApproveWeight > tb.ApproveWeight {
					return -1
				}
				return 1
			}
			if ta.ApproveCount != tb.ApproveCount {
				if ta.ApproveCount > tb.ApproveCount {
					return -1
				}
				return 1
			}
			if ta.DissentWeight != tb.DissentWeight {
				if ta.DissentWeight < tb.DissentWeight {
					return -1
				}
				return 1
			}
			if ta.DissentCount != tb.DissentCount {
				if ta.DissentCount < tb.DissentCount {
					return -1
				}
				return 1
			}
			if a.Priority != b.Priority {
				if a.Priority < b.Priority {
					return -1
				}
				return 1
			}
			return strings.Compare(a.ID, b.ID)
		})
		if verifiedIsTieDeadlock && req.TopK == 0 && len(tiedSet) > 0 {
			var tiedFinalists []nex.AccordOption
			for _, c := range candidates {
				if tiedSet[c.ID] {
					tiedFinalists = append(tiedFinalists, c)
					if len(tiedFinalists) >= maxAccordOptions {
						break
					}
				}
			}
			if len(tiedFinalists) > 0 {
				frozenOpts = tiedFinalists
			}
		}
		if len(frozenOpts) == 0 {
			limit := len(candidates)
			if req.TopK > 0 && req.TopK < limit {
				limit = req.TopK
			}
			if limit > maxAccordOptions {
				limit = maxAccordOptions
			}
			if limit == 0 {
				return nil, fmt.Errorf("source accord %q has zero options to promote", sourceGateID)
			}
			frozenOpts = candidates[:limit]
		}
	}

	frozenIDs := make([]string, len(frozenOpts))
	stage2Specs := make([]AccordOptionSpec, len(frozenOpts))
	stage2Bindings := make(map[string]nex.OptionBinding, len(frozenOpts))
	var stage2Guards map[string]nex.OptionGuard
	var stage2ExtraRoles map[string][]nex.RoleRequirement
	if req.CarryGuards {
		stage2Guards = make(map[string]nex.OptionGuard, len(frozenOpts))
		stage2ExtraRoles = make(map[string][]nex.RoleRequirement, len(frozenOpts))
	}

	for i, opt := range frozenOpts {
		frozenIDs[i] = opt.ID
		disp := opt.Binding.Disposition
		if disp == "" {
			disp = mapDisposition(opt.ID)
		}
		// Map ONLY real nex.AccordOption fields (no Description field exists on nex.AccordOption).
		stage2Specs[i] = AccordOptionSpec{
			ID:          opt.ID,
			Title:       opt.Title,
			Disposition: disp,
		}
		stage1MetaDigest := nex.Hash(struct {
			SourceAccordID string `json:"source_accord_id"`
			SourceHead     string `json:"source_head"`
			OptionID       string `json:"option_id"`
			Title          string `json:"title"`
			Priority       uint32 `json:"priority"`
		}{
			SourceAccordID: srcAccordID,
			SourceHead:     srcHead,
			OptionID:       opt.ID,
			Title:          opt.Title,
			Priority:       opt.Priority,
		})
		if req.CarryGuards {
			if len(opt.Guard.AllOf) > 0 || len(opt.Guard.AnyOf) > 0 {
				stage2Guards[opt.ID] = nex.OptionGuard{
					AllOf: slices.Clone(opt.Guard.AllOf),
					AnyOf: slices.Clone(opt.Guard.AnyOf),
				}
			}
			if len(opt.ExtraMandatoryRoles) > 0 {
				stage2ExtraRoles[opt.ID] = slices.Clone(opt.ExtraMandatoryRoles)
			}
			bCopy := opt.Binding
			if bCopy.Kind == "" {
				bCopy = nex.OptionBinding{
					Kind:           nex.BindingDisposition,
					Disposition:    disp,
					ActionHash:     nex.Hash(targetGateID + ":" + opt.ID),
					ParametersHash: stage1MetaDigest,
				}
			}
			stage2Bindings[opt.ID] = bCopy
		} else {
			// Clear coupled guards/extra roles/bindings atomically; emit clean BindingDisposition
			// committing Stage-1 option metadata digest in ParametersHash.
			stage2Bindings[opt.ID] = nex.OptionBinding{
				Kind:           nex.BindingDisposition,
				Disposition:    disp,
				ActionHash:     nex.Hash(targetGateID + ":" + opt.ID),
				ParametersHash: stage1MetaDigest,
			}
		}
	}

	// Atomically carry over or clear EvidenceTasks / MandatoryRoles / VoterRoles.
	var evidenceTasks []string
	var mandatoryRoles []nex.RoleRequirement
	voterRoles := req.VoterRoles
	if req.CarryGuards {
		seenEv := make(map[string]bool)
		for _, tn := range append(slices.Clone(srcEvidenceTasks), req.EvidenceTasks...) {
			clean := sanitizeName(tn)
			if clean != "" && !seenEv[clean] {
				seenEv[clean] = true
				evidenceTasks = append(evidenceTasks, clean)
			}
		}
		if len(req.MandatoryRoles) > 0 {
			mandatoryRoles = req.MandatoryRoles
		} else {
			mandatoryRoles = srcMandatoryRoles
		}
		if len(voterRoles) == 0 && len(srcVoterRoles) > 0 {
			voterRoles = srcVoterRoles
		}
	} else {
		evidenceTasks = slices.Clone(req.EvidenceTasks)
		mandatoryRoles = slices.Clone(req.MandatoryRoles)
	}

	privacy := req.Privacy
	if privacy == "" {
		privacy = nex.BallotPrivacySealedPaillier
	}
	voters := slices.Clone(req.Voters)
	if len(voters) == 0 && len(req.SubcommitteeMembers) == 0 && len(req.DeriveFromTasks) == 0 {
		voters = activeSrcVoters
	}
	weights := req.Weights
	if len(weights) == 0 && len(srcWeights) > 0 && len(req.Voters) == 0 && len(req.SubcommitteeMembers) == 0 && len(req.DeriveFromTasks) == 0 {
		weights = srcWeights
	}
	minAppW := req.MinApprovalW
	if minAppW == 0 && req.Threshold > 0 {
		minAppW = req.Threshold
	}
	domain := nonEmpty(req.Domain, srcDomain)
	purpose := nonEmpty(req.Purpose, nonEmpty(req.Title, fmt.Sprintf("Stage-2 promoted decision from %q: %s", sourceGateID, srcPurpose)))
	policyHash := ComputeAccordPromotionPolicyHash(srcAccordID, srcHead, srcOutcomeHash, frozenIDs)

	openReq := OpenAccordRequest{
		SwarmID:                 swarmID,
		CallerConvID:            callerConvID,
		GateID:                  targetGateID,
		Purpose:                 purpose,
		Domain:                  domain,
		Privacy:                 privacy,
		BallotMode:              req.BallotMode,
		AllowProposals:          false, // Mandatory for Stage-2 promoted & sealed_paillier Accords.
		AllowVeto:               req.AllowVeto,
		VetoOverridable:         req.VetoOverridable,
		OverrideWeight:          req.OverrideWeight,
		VetoAllowedRoles:        req.VetoAllowedRoles,
		VetoRequireEvidence:     req.VetoRequireEvidence,
		MaxVetoesPerActor:       req.MaxVetoesPerActor,
		AutoResolve:             req.AutoResolve,
		Voters:                  voters,
		SubcommitteeMembers:     req.SubcommitteeMembers,
		DeriveFromTasks:         req.DeriveFromTasks,
		RevealRationaleAuthors:  req.RevealRationaleAuthors,
		Weights:                 weights,
		VoterRoles:              voterRoles,
		MandatoryRoles:          mandatoryRoles,
		EvidenceTasks:           evidenceTasks,
		Options:                 stage2Specs,
		OptionGuards:            stage2Guards,
		OptionBindings:          stage2Bindings,
		OptionExtraRoles:        stage2ExtraRoles,
		Quorum:                  req.Quorum,
		MinParticipationWeight:  req.MinParticipationWeight,
		MinApprovalCount:        req.MinApprovalCount,
		MinApprovalW:            minAppW,
		MinApprovalMarginWeight: req.MinApprovalMarginWeight,
		TieBreak:                req.TieBreak,
		policyHashOverride:      policyHash,
		promotedFromGateID:      sourceGateID,
		promotedFromAccordID:    srcAccordID,
		promotedFromHead:        srcHead,
		promotedFromOutcomeHash: srcOutcomeHash,
	}
	return m.openAccordInternal(openReq)
}

// VerifySwarmProofs replays every finalized TaskHandoff (+ artifact SHA-256 bytes)
// and every terminal AccordBundle completely offline using zero private keys.
// Uses ref-counted acquireSwarmStores so terminal child DBs lazily reopen and
// release cleanly on return.
func (m *Manager) VerifySwarmProofs(swarmID string, includeRawJSON bool) (*SwarmProofReport, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, err
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return nil, fmt.Errorf("acquire swarm stores for VerifySwarmProofs(%s): %w", swarmID, err)
	}
	defer releaseStores()
	verifyStart := time.Now()
	defer func() {
		telemetry.Default().Nexum.ObserveVerifySwarmProofs(time.Since(verifyStart))
	}()

	// Snapshot immutable verification metadata under lock, then run CPU-heavy offline
	// Ed25519 / SHA-256 / Paillier GMR proof verification completely lock-free.
	ls.mu.Lock()
	snap := ls.snapshotLocked()
	vault := ls.vault
	arts := ls.artifacts
	vaultTrusted := ls.trustedLifecycleAuthoritiesLocked()
	ls.mu.Unlock()

	report := &SwarmProofReport{
		SwarmID:       snap.SwarmID,
		GoalID:        snap.NexumGoalID,
		PlanHead:      snap.NexumPlanHead,
		AllVerified:   true,
		VerifiedAtUTC: time.Now().UTC(),
	}

	var finalizedTasks []*TaskRecord
	for _, tn := range snap.TaskOrder {
		if t := snap.Tasks[tn]; t != nil && t.Result != nil {
			finalizedTasks = append(finalizedTasks, t)
		}
	}
	taskItems := make([]ProofVerificationItem, len(finalizedTasks))
	if len(finalizedTasks) > 0 {
		// Step 1: Export raw TaskHandoffs (skipping serial per-item re-verification).
		type exportedEntry struct {
			idx     int
			task    *TaskRecord
			handoff nex.TaskHandoff
		}
		var exported []exportedEntry
		var handoffs []nex.TaskHandoff
		var taskIDs []string
		var resultHashes []string
		for idx, t := range finalizedTasks {
			item := ProofVerificationItem{
				Kind:    "task_handoff",
				Name:    t.Name,
				ID:      t.TaskID,
				Head:    t.Result.Head,
				Outcome: string(t.Result.Outcome),
			}
			claimReq, claimSig, ok := vault.Claim(t.ProtocolID)
			if !ok {
				item.Error = "missing claim signature in vault"
				taskItems[idx] = item
				continue
			}
			ho, err := stores.Coordination.ExportHandoffRaw(claimReq, claimSig)
			if err != nil {
				item.Error = err.Error()
				taskItems[idx] = item
				continue
			}
			taskItems[idx] = item
			exported = append(exported, exportedEntry{idx: idx, task: t, handoff: ho})
			handoffs = append(handoffs, ho)
			taskIDs = append(taskIDs, t.TaskID)
			resultHashes = append(resultHashes, nex.Hash(*t.Result))
		}

		// Step 2: Cache-aware multi-core parallel offline Ed25519 + SHA-256 verification.
		if len(handoffs) > 0 {
			proofCache := DefaultProofCache()
			workers := runtime.GOMAXPROCS(0)
			batchResults, batchErrs := VerifyTaskHandoffsPerItemCached(proofCache, handoffs, taskIDs, resultHashes, workers)

			uniqueDigestsMap := make(map[string]struct{})
			var uniqueDigests []string
			for j := range exported {
				if batchErrs[j] != nil {
					continue
				}
				for _, art := range batchResults[j].Artifacts {
					if _, seen := uniqueDigestsMap[art.Digest]; !seen {
						uniqueDigestsMap[art.Digest] = struct{}{}
						uniqueDigests = append(uniqueDigests, art.Digest)
					}
				}
			}
			artErrByDigest := make(map[string]error, len(uniqueDigests))
			if len(uniqueDigests) > 0 {
				artErrs := make([]error, len(uniqueDigests))
				runParallelRange(len(uniqueDigests), workers, func(i int) {
					artErrs[i] = VerifyArtifactStoreCached(proofCache, arts, uniqueDigests[i])
				})
				for i, d := range uniqueDigests {
					artErrByDigest[d] = artErrs[i]
				}
			}

			for j, exp := range exported {
				item := taskItems[exp.idx]
				if batchErrs[j] != nil {
					item.Error = batchErrs[j].Error()
					taskItems[exp.idx] = item
					continue
				}
				res := batchResults[j]
				artOK := true
				for _, art := range res.Artifacts {
					if err := artErrByDigest[art.Digest]; err != nil {
						artOK = false
						item.Error = fmt.Sprintf("artifact %s (%s) failed verification: %v", art.Slot, art.Digest, err)
						break
					}
					item.Artifacts++
				}
				// Extract signed ExecutionAttestations verified inside the ProtocolBundle.
				for _, ev := range exp.handoff.Protocol.Events {
					if ev.Command.Report != nil && ev.Command.Report.Attestation != nil {
						if item.Attestations == nil {
							item.Attestations = make(map[string]*nex.ExecutionAttestation)
						}
						attCopy := *ev.Command.Report.Attestation
						item.Attestations["worker"] = &attCopy
					}
					if ev.Command.Review != nil && ev.Command.Review.Attestation != nil {
						if item.Attestations == nil {
							item.Attestations = make(map[string]*nex.ExecutionAttestation)
						}
						attCopy := *ev.Command.Review.Attestation
						item.Attestations["witness:"+ev.Command.GrantID] = &attCopy
					}
				}
				item.Verified = artOK
				if includeRawJSON {
					if raw, err := json.Marshal(exp.handoff); err == nil {
						item.ExportJSON = string(raw)
					}
				}
				taskItems[exp.idx] = item
			}
		}
	}
	for _, item := range taskItems {
		if !item.Verified {
			report.AllVerified = false
		}
		report.Items = append(report.Items, item)
		report.TotalChecked++
	}

	var terminalAccords []*AccordRecord
	for _, gid := range snap.AccordOrder {
		if ac := snap.Accords[gid]; ac != nil && ac.Phase != nex.AccordPhaseOpen {
			terminalAccords = append(terminalAccords, ac)
		}
	}
	if len(terminalAccords) > 0 {
		proofCache := DefaultProofCache()
		accordItems := make([]ProofVerificationItem, len(terminalAccords))
		runParallelRange(len(terminalAccords), runtime.GOMAXPROCS(0), func(i int) {
			ac := terminalAccords[i]
			item := ProofVerificationItem{
				Kind:    "accord_bundle",
				Name:    ac.GateID,
				ID:      ac.AccordID,
				Head:    ac.Head,
				Outcome: string(ac.Phase),
				Sealed:  ac.Privacy == nex.BallotPrivacySealedPaillier || IsV3AccordPrivacy(ac.Privacy),
			}
			if ac.Outcome != nil && ac.Outcome.WinningOptionID != "" {
				item.Outcome = fmt.Sprintf("%s:%s", ac.Phase, ac.Outcome.WinningOptionID)
			}
			if IsV3AccordPrivacy(ac.Privacy) {
				if ac.Phase == nex.AccordPhaseExpired {
					item.Verified = true
				} else if err := m.V3Accords().VerifyAccord(snap.SwarmID, ac.GateID); err != nil {
					item.Error = err.Error()
				} else {
					item.Verified = true
					if includeRawJSON {
						if ac.Privacy == BallotPrivacyThresholdPaillier || ac.ThresholdT > 0 {
							if b, bErr := m.V3Accords().ExportThresholdBundle(snap.SwarmID, ac.GateID); bErr == nil {
								if raw, mErr := json.Marshal(b); mErr == nil {
									item.ExportJSON = string(raw)
								}
							}
						} else if b, bErr := m.V3Accords().ExportBundle(snap.SwarmID, ac.GateID); bErr == nil {
							if raw, mErr := json.Marshal(b); mErr == nil {
								item.ExportJSON = string(raw)
							}
						}
					}
				}
				accordItems[i] = item
				return
			}
			if bundle, err := stores.Accords.Export(ac.AccordID); err != nil {
				item.Error = err.Error()
			} else if _, err := VerifyAccordBundleCached(proofCache, bundle, ac.AccordID, ac.Head); err != nil {
				item.Error = err.Error()
			} else {
				item.Verified = true
				if includeRawJSON {
					if raw, err := json.Marshal(bundle); err == nil {
						item.ExportJSON = string(raw)
					}
				}
			}
			accordItems[i] = item
		})
		for _, item := range accordItems {
			if !item.Verified {
				report.AllVerified = false
			}
			report.Items = append(report.Items, item)
			report.TotalChecked++
		}
	}

	lifecycleItems := verifySwarmLifecycleItems(snap, stores, vaultTrusted, includeRawJSON)
	for _, item := range lifecycleItems {
		if !item.Verified {
			report.AllVerified = false
		}
		report.Items = append(report.Items, item)
		report.TotalChecked++
	}

	planItem := verifySwarmGoalPlan(stores, snap)
	if !planItem.Verified {
		report.AllVerified = false
	} else {
		report.GoalPlanVerified = true
	}
	report.Items = append(report.Items, planItem)
	report.TotalChecked++

	return report, nil
}

func verifySwarmGoalPlan(stores *NexumStores, snap *SwarmSnapshot) ProofVerificationItem {
	item := ProofVerificationItem{
		Kind:    "goal_plan",
		Name:    "goal_plan",
		ID:      snap.NexumGoalID,
		Head:    snap.NexumPlanHead,
		Outcome: snap.Status,
	}
	if snap.NexumGoalID == "" || snap.NexumPlanHead == "" {
		item.Error = "missing NexumGoalID or NexumPlanHead in swarm snapshot"
		return item
	}
	plan, err := stores.Goals.View(snap.NexumGoalID)
	if err != nil {
		item.Error = fmt.Sprintf("load GoalPlan %s: %v", snap.NexumGoalID, err)
		return item
	}
	if err := nex.VerifyGoalPlan(plan, snap.NexumGoalID, snap.NexumPlanHead); err != nil {
		item.Error = fmt.Sprintf("VerifyGoalPlan failed: %v", err)
		return item
	}
	coordPubID := ""
	if coordMem := snap.Members[RoleCoordinator]; coordMem != nil {
		coordPubID = coordMem.PublicID
	}
	if coordPubID == "" {
		item.Error = "missing @coordinator PublicID in swarm snapshot"
		return item
	}
	plannerFound := false
	for _, p := range plan.Spec.Planners {
		if p.ID() == coordPubID {
			plannerFound = true
			break
		}
	}
	if !plannerFound {
		item.Error = fmt.Sprintf("@coordinator public ID %s not found in GoalSpec.Planners", coordPubID)
		return item
	}

	planTaskIDs := make(map[string]bool)
	planAccordIDs := make(map[string]bool)
	for _, signedRev := range plan.Revisions {
		for _, ts := range signedRev.Revision.Tasks {
			planTaskIDs[ts.ID()] = true
		}
		for _, gate := range signedRev.Revision.Gates {
			planAccordIDs[gate.AccordID] = true
		}
	}
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		if t.PlanRegistered || t.TaskID != "" || t.Result != nil {
			if t.TaskID == "" || !planTaskIDs[t.TaskID] {
				item.Error = fmt.Sprintf("task %q (%s) not anchored in GoalPlan revisions", t.Name, t.TaskID)
				return item
			}
		}
	}
	for _, gid := range snap.AccordOrder {
		ac := snap.Accords[gid]
		if ac == nil {
			continue
		}
		if ac.AccordID == "" || !planAccordIDs[ac.AccordID] {
			item.Error = fmt.Sprintf("accord %q (%s) not anchored in GoalPlan revisions", ac.GateID, ac.AccordID)
			return item
		}
	}
	item.Verified = true
	return item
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
