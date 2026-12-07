package swarm

import (
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v2/nex"
)

// Unexported local task-status aliases matching types.go values to avoid
// cross-worktree constant redeclaration collisions with TaskStatusWaitingGate / TaskStatusBlocked.
const (
	accordTaskStatusWaitingGate = "waiting_gate"
	accordTaskStatusBlocked     = "blocked"
)

// paillierKeyPool provides a lightweight 1-key asynchronous pre-generator for
// 2048-bit Paillier SealedTallyKeys so OpenAccord(sealed_paillier) never holds
// ls.mu during key generation and can obtain a pre-warmed key immediately.
type paillierKeyPool struct {
	ch        chan *nex.SealedTallyKey
	refillMu  sync.Mutex
	refilling bool
}

var defaultPaillierPool = &paillierKeyPool{
	ch: make(chan *nex.SealedTallyKey, 1),
}

// WarmPaillierKeyPool triggers asynchronous pre-generation of one 2048-bit
// Paillier SealedTallyKey if the pool is currently empty.
func WarmPaillierKeyPool() {
	defaultPaillierPool.triggerRefill()
}

func (p *paillierKeyPool) triggerRefill() {
	p.refillMu.Lock()
	if p.refilling || len(p.ch) > 0 {
		p.refillMu.Unlock()
		return
	}
	p.refilling = true
	p.refillMu.Unlock()

	go func() {
		tk, err := nex.NewSealedTallyKey(2048)
		p.refillMu.Lock()
		p.refilling = false
		p.refillMu.Unlock()
		if err != nil || tk == nil {
			return
		}
		select {
		case p.ch <- tk:
		default:
		}
	}()
}

// Acquire returns a freshly generated 2048-bit Paillier SealedTallyKey (using
// the pre-generated key when available, otherwise generating synchronously
// outside any swarm lock) and asynchronously pre-warms the next key.
func (p *paillierKeyPool) Acquire() (*nex.SealedTallyKey, error) {
	select {
	case tk := <-p.ch:
		p.triggerRefill()
		return tk, nil
	default:
	}
	tk, err := nex.NewSealedTallyKey(2048)
	if err != nil {
		return nil, err
	}
	p.triggerRefill()
	return tk, nil
}

// Release returns an unused key to the 1-slot pool if OpenAccord aborts before
// creating the AccordSpec. Never call Release on a key whose public key was exposed.
func (p *paillierKeyPool) Release(tk *nex.SealedTallyKey) {
	if tk == nil {
		return
	}
	select {
	case p.ch <- tk:
	default:
	}
}

// Package-level immutable AccordSpec cache keyed by swarmID + ":" + accordID so
// sealed ballot encryption, quorum checks, and veto policy checks never perform
// redundant multi-MB disk decrypts under ls.mu (and require zero types.go/engine.go edits).
var accordSpecCache sync.Map

// Package-level proposal-phase metadata keyed by swarmID + ":" + accordID so
// AllowProposals Accords with explicit closure / minimum proposals / deadline
// never prematurely slam the proposal window shut on an early ballot.
var accordProposalMeta sync.Map

type accordProposalPolicy struct {
	mu             sync.Mutex
	requireClose   bool
	minProposals   int
	deadline       time.Time
	genesisOptions int
	closed         bool
}

func accordCacheKey(swarmID, accordID string) string {
	return swarmID + ":" + accordID
}

func cacheAccordSpec(swarmID, accordID string, spec nex.AccordSpec) {
	if swarmID == "" || accordID == "" {
		return
	}
	accordSpecCache.Store(accordCacheKey(swarmID, accordID), spec)
}

func loadAccordSpecLocked(ls *liveSwarm, accordID string) (nex.AccordSpec, error) {
	key := accordCacheKey(ls.state.SwarmID, accordID)
	if cached, ok := accordSpecCache.Load(key); ok {
		return cached.(nex.AccordSpec), nil
	}
	stores, _, releaseStores, err := ls.mgr.acquireSwarmStores(ls)
	if err != nil {
		return nex.AccordSpec{}, err
	}
	defer releaseStores()
	bundle, err := stores.Accords.Export(accordID)
	if err != nil {
		return nex.AccordSpec{}, err
	}
	accordSpecCache.Store(key, bundle.Spec)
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
	Privacy                 nex.BallotPrivacy                `json:"privacy,omitempty"` // public (default) | sealed_paillier
	BallotMode              nex.BallotMode                   `json:"ballot_mode,omitempty"`
	AllowProposals          bool                             `json:"allow_proposals,omitempty"`
	RequireProposalClose    bool                             `json:"require_proposal_close,omitempty"`
	MinProposals            int                              `json:"min_proposals,omitempty"`
	ProposalDeadlineSeconds int                              `json:"proposal_deadline_seconds,omitempty"`
	AllowVeto               bool                             `json:"allow_veto,omitempty"`
	VetoOverridable         bool                             `json:"veto_overridable,omitempty"`
	OverrideWeight          uint64                           `json:"override_weight,omitempty"`
	VetoAllowedRoles        []string                         `json:"veto_allowed_roles,omitempty"`
	VetoRequireEvidence     *bool                            `json:"veto_require_evidence,omitempty"`
	MaxVetoesPerActor       uint32                           `json:"max_vetoes_per_actor,omitempty"`
	AutoResolve             *bool                            `json:"auto_resolve,omitempty"`
	Voters                  []string                         `json:"voters"`
	Weights                 map[string]uint64                `json:"weights,omitempty"`
	VoterRoles              map[string][]string              `json:"voter_roles,omitempty"`
	MandatoryRoles          []nex.RoleRequirement            `json:"mandatory_roles,omitempty"`
	EvidenceTasks           []string                         `json:"evidence_tasks,omitempty"`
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
}

// OpenAccord initializes a live Nexum Accord, attests finalized upstream evidence
// (or registers deferred EvidenceSlots with RequiredAttester for in-flight tasks),
// registers the AccordGate on GoalStore, and wakes all voter members.
func (m *Manager) OpenAccord(req OpenAccordRequest) (*AccordRecord, error) {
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
	if len(req.Voters) == 0 {
		return nil, errors.New("voters must be non-empty")
	}
	privacy := req.Privacy
	if privacy == "" {
		privacy = nex.BallotPrivacyPublic
	}
	if privacy != nex.BallotPrivacyPublic && privacy != nex.BallotPrivacySealedPaillier {
		return nil, fmt.Errorf("invalid privacy %q (want public or sealed_paillier)", privacy)
	}
	if privacy == nex.BallotPrivacySealedPaillier && req.AllowProposals {
		return nil, errors.New("sealed_paillier Accords require fixed genesis options (allow_proposals must be false)")
	}
	if !req.AllowProposals && len(req.Options) < 1 {
		return nil, errors.New("at least one option is required when allow_proposals is false")
	}

	// Acquire 2048-bit Paillier key COMPLETELY OUTSIDE ls.mu using the 1-key async pool.
	var tallyKey *nex.SealedTallyKey
	tallyKeyUsed := false
	if privacy == nex.BallotPrivacySealedPaillier {
		tk, err := defaultPaillierPool.Acquire()
		if err != nil {
			return nil, fmt.Errorf("generate Paillier tally key: %w", err)
		}
		tallyKey = tk
		defer func() {
			if !tallyKeyUsed {
				defaultPaillierPool.Release(tallyKey)
			}
		}()
	}

	stores, _, releaseStores, sErr := m.acquireSwarmStores(ls)
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for OpenAccord: %w", sErr)
	}
	defer releaseStores()

	ls.mu.Lock()
	if _, dup := ls.state.Accords[gateID]; dup {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord gate %q already exists", gateID)
	}

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		ls.mu.Unlock()
		return nil, errors.New("coordinator identity missing")
	}

	accordScope := "swarm/accord/" + gateID

	// Validate voters (strictly distinct from independent resolver @coordinator).
	var normVoters []string
	participants := []nex.Public{coordPub}
	var totalWeight uint64
	voterWeights := make(map[string]uint64, len(req.Voters))
	voterRoles := make(map[string][]string, len(req.Voters))
	type voterEntry struct {
		name   string
		pub    nex.Public
		weight uint64
		dRoles []string
	}
	var voterEntries []voterEntry

	// Resolve evidence slots: finalized tasks are pinned and attested immediately;
	// non-finalized (anchored) tasks are declared as deferred EvidenceSlots with
	// ExpectedResultHash="" and RequiredAttester=coordPub.ID() for upfront AccordGates!
	var evidenceSlots []nex.EvidenceSlot
	var normEvidenceTasks []string
	var deferredEvidence []string
	var attestHandoffs []struct {
		slotID  string
		handoff nex.TaskHandoff
	}
	seenEvidence := make(map[string]bool, len(req.EvidenceTasks))
	for _, rawTN := range req.EvidenceTasks {
		tn := sanitizeName(rawTN)
		if tn == "" || seenEvidence[tn] {
			continue
		}
		seenEvidence[tn] = true
		tRec, exists := ls.state.Tasks[tn]
		if !exists {
			ls.mu.Unlock()
			return nil, fmt.Errorf("evidence task %q not found", tn)
		}
		normEvidenceTasks = append(normEvidenceTasks, tn)
		if tRec.Result != nil {
			claimReq, claimSig, ok := ls.vault.Claim(tRec.ProtocolID)
			if !ok {
				ls.mu.Unlock()
				return nil, fmt.Errorf("missing claim signature for evidence task %q", tn)
			}
			ho, err := stores.Coordination.ExportHandoff(claimReq, claimSig)
			if err != nil {
				ls.mu.Unlock()
				return nil, fmt.Errorf("export handoff for %q: %w", tn, err)
			}
			evidenceSlots = append(evidenceSlots, nex.EvidenceSlot{
				ID:                 tn,
				Kind:               nex.EvidenceTaskHandoff,
				GoalID:             ls.state.NexumGoalID,
				TaskID:             tRec.TaskID,
				ExpectedAuthority:  coordPub.ID(),
				ExpectedResultHash: nex.Hash(*tRec.Result),
				MinGeneration:      1,
				RequiredAttester:   coordPub.ID(),
			})
			attestHandoffs = append(attestHandoffs, struct {
				slotID  string
				handoff nex.TaskHandoff
			}{slotID: tn, handoff: ho})
		} else {
			// Deferred upfront EvidenceSlot: ensure the task is anchored in GoalPlan so TaskID is pinned.
			if !tRec.PlanRegistered || tRec.TaskID == "" {
				_ = ls.tryRegisterTaskInPlanLocked(tRec)
			}
			if tRec.TaskID == "" {
				ls.mu.Unlock()
				return nil, fmt.Errorf("deferred evidence task %q is not yet anchored in GoalPlan (blocked on upstream dependencies)", tn)
			}
			evidenceSlots = append(evidenceSlots, nex.EvidenceSlot{
				ID:                 tn,
				Kind:               nex.EvidenceTaskHandoff,
				GoalID:             ls.state.NexumGoalID,
				TaskID:             tRec.TaskID,
				ExpectedAuthority:  coordPub.ID(),
				ExpectedResultHash: "",
				MinGeneration:      1,
				RequiredAttester:   coordPub.ID(),
			})
			deferredEvidence = append(deferredEvidence, tn)
		}
	}

	for _, rawVoter := range req.Voters {
		vn := normalizeMemberName(rawVoter)
		if vn == "" || vn == RoleCoordinator {
			ls.mu.Unlock()
			return nil, fmt.Errorf("invalid voter %q (independent resolver @coordinator cannot vote)", rawVoter)
		}
		if slices.Contains(normVoters, vn) {
			continue
		}
		mem, exists := ls.state.Members[vn]
		if !exists || mem.State == MemberStateKilled {
			ls.mu.Unlock()
			return nil, fmt.Errorf("voter @%s is not an active swarm member", vn)
		}
		vVault := ls.memberVaultLocked(vn)
		vPub, ok, err := vVault.PublicKey(vn)
		if err != nil || !ok {
			ls.mu.Unlock()
			return nil, fmt.Errorf("voter @%s identity missing", vn)
		}
		w := uint64(1)
		if req.Weights != nil && req.Weights[vn] > 0 {
			w = req.Weights[vn]
		}
		voterWeights[vn] = w
		totalWeight += w

		dRoles := []string{"reviewer"}
		if req.VoterRoles != nil {
			rawRoles := req.VoterRoles[vn]
			if len(rawRoles) == 0 {
				rawRoles = req.VoterRoles[rawVoter]
			}
			if len(rawRoles) > 0 {
				dRoles = sanitizeIDs(rawRoles)
			}
		}
		if len(dRoles) == 0 {
			dRoles = []string{"reviewer"}
		}
		voterRoles[vn] = dRoles
		participants = append(participants, vPub)
		voterEntries = append(voterEntries, voterEntry{
			name:   vn,
			pub:    vPub,
			weight: w,
			dRoles: dRoles,
		})
		normVoters = append(normVoters, vn)
	}

	// Dynamically scale Accord height windows and MaxEvents for up to 63 voters +
	// evidence attestations (immediate & deferred) + proposals + optional vetoes (Nexum ceiling: 1024 events).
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
	if maxEvents > 1024 {
		maxEvents = 1024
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

	var nexOptions []nex.AccordOption
	var normOpts []AccordOptionSpec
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
		}
		opt, cleanSpec, err := ls.buildAccordOptionLocked(gateID, coordPub, o, uint32(i+1), guardPtr, bindingPtr, extraRolesOpt)
		if err != nil {
			ls.mu.Unlock()
			return nil, fmt.Errorf("option %q: %w", o.ID, err)
		}
		nexOptions = append(nexOptions, opt)
		normOpts = append(normOpts, cleanSpec)
	}

	quorum := req.Quorum
	if quorum == 0 || quorum > uint64(len(normVoters)) {
		quorum = uint64(len(normVoters))
	}
	minPartWeight := req.MinParticipationWeight
	if minPartWeight == 0 {
		minPartWeight = quorum
	}
	if minPartWeight > totalWeight {
		minPartWeight = totalWeight
	}
	minAppCount := req.MinApprovalCount
	if minAppCount == 0 {
		minAppCount = 1
	}
	if minAppCount > uint64(len(normVoters)) {
		minAppCount = uint64(len(normVoters))
	}
	minAppW := req.MinApprovalW
	if minAppW == 0 {
		minAppW = (totalWeight / 2) + 1
	}
	if minAppW > totalWeight {
		minAppW = totalWeight
	}
	ballotMode := req.BallotMode
	if ballotMode == "" {
		ballotMode = nex.BallotSingleChoice
	}
	tieBreak := req.TieBreak
	if tieBreak == "" {
		tieBreak = nex.TieBreakDeadlock
	}
	mandatoryRoles := normalizeRoleRequirements(req.MandatoryRoles)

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
				ls.mu.Unlock()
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

	spec := nex.AccordSpec{
		Version:          nex.AccordVersion,
		Nonce:            sanitizeName("accord-" + gateID),
		Purpose:          truncateText(nonEmpty(req.Purpose, "Collective decision "+gateID), 240),
		Scope:            accordScope,
		PolicyHash:       nex.Hash(fmt.Sprintf("%s:%s:%s", gateID, privacy, ballotMode)),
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
		ls.mu.Unlock()
		return nil, fmt.Errorf("nexum AccordStore.Create(%q): %w", gateID, err)
	}
	tallyKeyUsed = true
	cacheAccordSpec(ls.state.SwarmID, accordID, spec)

	if tallyKey != nil {
		if err := ls.vault.PutTallyKey(accordID, tallyKey); err != nil {
			ls.mu.Unlock()
			return nil, fmt.Errorf("vault Paillier tally key: %w", err)
		}
	}

	// Attest all already-finalized upstream TaskHandoffs atomically in ONE AccordStore.Transact!
	h := uint64(1)
	head := accordID
	if len(attestHandoffs) > 0 {
		steps := make([]nex.AccordStep, 0, len(attestHandoffs))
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
		txView, err := stores.Accords.Transact(accordID, 1, steps...)
		if err != nil {
			ls.mu.Unlock()
			return nil, fmt.Errorf("nexum Accord attest batch: %w", err)
		}
		head = txView.Head
		h = 2
	}

	// Register the AccordGate on GoalPlan so downstream tasks can gate on it.
	var allowedOpts []string
	if !req.AllowProposals {
		for _, o := range nexOptions {
			allowedOpts = append(allowedOpts, o.ID)
		}
	}
	planRev := nex.PlanRevision{
		GoalID:    ls.state.NexumGoalID,
		Head:      ls.state.NexumPlanHead,
		Planner:   coordPub.ID(),
		RequestID: sanitizeName("add-gate-" + gateID),
		Gates: []nex.AccordGate{
			{
				ID:             gateID,
				GoalID:         ls.state.NexumGoalID,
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
	ls.state.NexumPlanHead = newPlanHead

	autoResolve := true
	if req.AutoResolve != nil {
		autoResolve = *req.AutoResolve
	}
	now := time.Now().UTC()
	rec := &AccordRecord{
		GateID:           gateID,
		AccordID:         accordID,
		Purpose:          spec.Purpose,
		Privacy:          privacy,
		BallotMode:       ballotMode,
		AllowProposals:   req.AllowProposals,
		AllowVeto:        vetoEnabled,
		AutoResolve:      autoResolve,
		Voters:           normVoters,
		Weights:          voterWeights,
		VoterRoles:       voterRoles,
		MandatoryRoles:   mandatoryRoles,
		EvidenceTasks:    normEvidenceTasks,
		Options:          normOpts,
		Phase:            nex.AccordPhaseOpen,
		Head:             head,
		Height:           h,
		ProposalByHeight: proposalBy,
		VoteByHeight:     voteBy,
		ResolveByHeight:  resolveBy,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	if ls.state.Accords == nil {
		ls.state.Accords = make(map[string]*AccordRecord)
	}
	ls.state.Accords[gateID] = rec
	ls.state.AccordOrder = append(ls.state.AccordOrder, gateID)
	ls.state.UpdatedAt = now

	proposalGuarded := false
	if req.AllowProposals {
		var deadline time.Time
		if req.ProposalDeadlineSeconds > 0 {
			deadline = now.Add(time.Duration(req.ProposalDeadlineSeconds) * time.Second)
		}
		if req.RequireProposalClose || req.MinProposals > 0 || !deadline.IsZero() {
			proposalGuarded = true
			accordProposalMeta.Store(accordCacheKey(ls.state.SwarmID, accordID), &accordProposalPolicy{
				requireClose:   req.RequireProposalClose,
				minProposals:   req.MinProposals,
				deadline:       deadline,
				genesisOptions: len(normOpts),
			})
		}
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
	if len(deferredEvidence) > 0 {
		meta["deferred_evidence"] = strings.Join(deferredEvidence, ",")
	}
	entry, _ := ls.appendBoardLocked(BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_opened",
		Author:       caller,
		Mentions:     normVoters,
		AccordGateID: gateID,
		Text:         openText,
		ReceiptHash:  head,
		Head:         head,
		Meta:         meta,
	})
	_ = ls.persistStateLocked()
	cp := cloneAccord(rec)
	swarmID := ls.state.SwarmID
	type wakePair struct{ name, conv, model string }
	var wakes []wakePair
	for _, vn := range normVoters {
		if vm := ls.state.Members[vn]; vm != nil && vm.State != MemberStateKilled {
			wakes = append(wakes, wakePair{vn, vm.ConversationID, vm.ModelEnum})
		}
	}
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
// If AutoResolve is enabled and all voters have already cast ballots, resolution runs automatically.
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

	ls.mu.Lock()
	rec, ok := ls.state.Accords[gID]
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gID)
	}
	if rec.Phase != nex.AccordPhaseOpen && slices.Contains(rec.EvidenceTasks, tn) {
		if stores, _, releaseStores, sErr := m.acquireSwarmStores(ls); sErr == nil {
			view, vErr := stores.Accords.View(rec.AccordID)
			releaseStores()
			if vErr == nil {
				for _, ev := range view.Evidence {
					if ev.EvidenceID == tn {
						cp := cloneAccord(rec)
						ls.mu.Unlock()
						return cp, nil
					}
				}
			}
		}
	}
	applied, err := ls.attestAccordEvidenceLocked(rec, tn)
	if applied {
		_ = ls.persistStateLocked()
	}
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	cp := cloneAccord(rec)
	ls.mu.Unlock()
	return cp, nil
}

// attestDeferredAccordsForTaskLocked scans open Accords for any deferred EvidenceSlot
// matching taskName and attests the finalized TaskHandoff via AccordStore.Transact.
// Returns the gate IDs attested. Caller must hold ls.mu.
func (ls *liveSwarm) attestDeferredAccordsForTaskLocked(taskName string) ([]string, error) {
	tn := sanitizeName(taskName)
	if tn == "" {
		return nil, nil
	}
	var attestedGates []string
	var firstErr error
	for _, gid := range ls.state.AccordOrder {
		rec := ls.state.Accords[gid]
		if rec == nil || rec.Phase != nex.AccordPhaseOpen {
			continue
		}
		if !slices.Contains(rec.EvidenceTasks, tn) {
			continue
		}
		applied, err := ls.attestAccordEvidenceLocked(rec, tn)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if applied {
			attestedGates = append(attestedGates, rec.GateID)
		}
	}
	return attestedGates, firstErr
}

// attestAccordEvidenceLocked attests a single finalized task onto an open Accord via
// AccordStore.Transact. Returns applied=false if the evidence slot was already attested.
// Caller must hold ls.mu.
func (ls *liveSwarm) attestAccordEvidenceLocked(rec *AccordRecord, taskName string) (bool, error) {
	if rec == nil {
		return false, errors.New("accord record is nil")
	}
	if rec.Phase != nex.AccordPhaseOpen {
		return false, fmt.Errorf("accord %q is already %s", rec.GateID, rec.Phase)
	}
	tn := sanitizeName(taskName)
	if !slices.Contains(rec.EvidenceTasks, tn) {
		return false, fmt.Errorf("task %q is not a declared evidence slot on accord %q", tn, rec.GateID)
	}
	tRec, exists := ls.state.Tasks[tn]
	if !exists || tRec.Result == nil {
		return false, fmt.Errorf("evidence task %q is not finalized yet", tn)
	}
	claimReq, claimSig, ok := ls.vault.Claim(tRec.ProtocolID)
	if !ok {
		return false, fmt.Errorf("missing claim signature for evidence task %q", tn)
	}
	stores, _, releaseStores, err := ls.mgr.acquireSwarmStores(ls)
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

	h := rec.Height
	if h < 1 {
		h = 1
	}
	if h >= rec.VoteByHeight {
		return false, fmt.Errorf("accord %q voting window closed; cannot attest %q", rec.GateID, tn)
	}

	accordScope := "swarm/accord/" + rec.GateID
	didApply := false
	txView, err := stores.Accords.Transact(rec.AccordID, h, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		for _, ev := range view.Evidence {
			if ev.EvidenceID == tn {
				return nex.AccordCommand{}, nil, false, nil
			}
		}
		cmd := newAccordCommand(rec.AccordID, view.Head, coordPub.ID(), "coordinator", accordScope, "attest", sanitizeName("attest-"+tn), h)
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
		return false, fmt.Errorf("nexum Accord attest %q on %q: %w", tn, rec.GateID, err)
	}
	if !didApply {
		return false, nil
	}

	now := time.Now().UTC()
	rec.Head = txView.Head
	rec.Height = h + 1
	rec.UpdatedAt = now
	ls.state.UpdatedAt = now
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_evidence_attested",
		Author:       RoleCoordinator,
		TaskName:     tn,
		AccordGateID: rec.GateID,
		Text:         fmt.Sprintf("Attested deferred verified TaskHandoff %q (outcome=%s) onto Accord %q", tn, tRec.Outcome, rec.GateID),
		ReceiptHash:  txView.Head,
		Head:         txView.Head,
		Meta: map[string]string{
			"task_name": tn,
			"outcome":   string(tRec.Outcome),
			"attested":  fmt.Sprintf("%d/%d", len(txView.Evidence), len(rec.EvidenceTasks)),
		},
	})

	// If all voters had already cast ballots while waiting on this deferred evidence
	// and AutoResolve is enabled, trigger deterministic resolution now!
	if rec.AutoResolve {
		spec, specErr := loadAccordSpecLocked(ls, rec.AccordID)
		allEvidenceReady := len(txView.Evidence) >= len(rec.EvidenceTasks)
		if specErr == nil {
			allEvidenceReady = !hasPendingDeferredEvidence(spec, txView)
		}
		if allEvidenceReady {
			votedActors := make(map[string]bool, len(rec.Ballots))
			for _, b := range rec.Ballots {
				votedActors[b.Voter] = true
			}
			if len(votedActors) >= len(rec.Voters) {
				if err := ls.resolveAccordLocked(rec, "automatic resolution once all ballots and deferred evidence were attested"); err != nil {
					return true, err
				}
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

// ProposeAccordOption commits a signed proposal command on an open public Accord via AccordStore.Transact.
func (m *Manager) ProposeAccordOption(req ProposeOptionRequest) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	gateID := sanitizeName(req.GateID)

	ls.mu.Lock()
	defer ls.mu.Unlock()
	rec, ok := ls.state.Accords[gateID]
	if !ok {
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if !slices.Contains(rec.Voters, caller) {
		return nil, fmt.Errorf("@%s is not an authorized proposer/voter on accord %q", caller, gateID)
	}
	if callerRec := ls.state.Members[caller]; callerRec == nil || callerRec.State == MemberStateKilled {
		return nil, fmt.Errorf("proposer @%s is not an active swarm member", caller)
	}
	if !rec.AllowProposals {
		return nil, fmt.Errorf("accord %q does not allow dynamic proposals", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		return nil, fmt.Errorf("accord %q is already %s", gateID, rec.Phase)
	}
	vVault := ls.memberVaultLocked(caller)
	vPub, ok, err := vVault.PublicKey(caller)
	if err != nil || !ok {
		return nil, fmt.Errorf("proposer @%s identity missing", caller)
	}
	_, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return nil, errors.New("coordinator identity missing")
	}

	h := rec.Height
	if h < 2 {
		h = 2
	}
	if h >= rec.ProposalByHeight {
		return nil, fmt.Errorf("proposal window closed for accord %q", gateID)
	}
	if rawPol, ok := accordProposalMeta.Load(accordCacheKey(ls.state.SwarmID, rec.AccordID)); ok {
		pol := rawPol.(*accordProposalPolicy)
		pol.mu.Lock()
		closed := pol.closed
		pol.mu.Unlock()
		if closed {
			return nil, fmt.Errorf("proposal window closed for accord %q", gateID)
		}
	}

	opt, cleanSpec, err := ls.buildAccordOptionLocked(gateID, coordPub, req.Option, uint32(len(rec.Options)+1), req.Guard, req.Binding, req.ExtraMandatoryRoles)
	if err != nil {
		return nil, err
	}
	stores, _, releaseStores, sErr := m.acquireSwarmStores(ls)
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for propose: %w", sErr)
	}
	defer releaseStores()
	accordScope := "swarm/accord/" + gateID
	txView, err := stores.Accords.Transact(rec.AccordID, h, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		cmd := newAccordCommand(rec.AccordID, view.Head, vPub.ID(), "voter-"+sanitizeName(caller), accordScope, "propose", sanitizeName("propose-"+caller+"-"+opt.ID), h)
		cmd.Propose = &nex.ProposePayload{Option: opt}
		sig, err := vVault.SignAccordCommand(caller, cmd)
		if err != nil {
			return nex.AccordCommand{}, nil, false, err
		}
		return cmd, sig, true, nil
	})
	if err != nil {
		return nil, fmt.Errorf("nexum Accord propose: %w", err)
	}

	now := time.Now().UTC()
	rec.Height = h + 1
	rec.Head = txView.Head
	rec.Options = append(rec.Options, cleanSpec)
	rec.UpdatedAt = now
	ls.state.UpdatedAt = now
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_proposed",
		Author:       caller,
		AccordGateID: gateID,
		Text:         fmt.Sprintf("@%s proposed option %q (%s) on Accord %q", caller, cleanSpec.ID, cleanSpec.Title, gateID),
		ReceiptHash:  txView.Head,
		Head:         txView.Head,
	})
	_ = ls.persistStateLocked()
	return cloneAccord(rec), nil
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

	ls.mu.Lock()
	rec, ok := ls.state.Accords[gateID]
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

	if rawPol, ok := accordProposalMeta.Load(accordCacheKey(ls.state.SwarmID, rec.AccordID)); ok {
		pol := rawPol.(*accordProposalPolicy)
		pol.mu.Lock()
		pol.closed = true
		pol.mu.Unlock()
	}
	if rec.Height < rec.ProposalByHeight {
		rec.Height = rec.ProposalByHeight
	}
	now := time.Now().UTC()
	rec.UpdatedAt = now
	ls.state.UpdatedAt = now

	var optNames []string
	for _, o := range rec.Options {
		optNames = append(optNames, o.ID)
	}
	reasonNote := strings.TrimSpace(req.Reason)
	text := fmt.Sprintf("Closed proposal window on Accord %q — voting now open on options=[%s]", gateID, strings.Join(optNames, ", "))
	if reasonNote != "" {
		text += fmt.Sprintf(" (%s)", reasonNote)
	}
	entry, _ := ls.appendBoardLocked(BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_proposals_closed",
		Author:       caller,
		Mentions:     rec.Voters,
		AccordGateID: gateID,
		Text:         text,
		Head:         rec.Head,
	})
	_ = ls.persistStateLocked()
	cp := cloneAccord(rec)
	swarmID := ls.state.SwarmID
	type wakePair struct{ name, conv, model string }
	var wakes []wakePair
	for _, vn := range rec.Voters {
		if vm := ls.state.Members[vn]; vm != nil && vm.State != MemberStateKilled {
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
	VetoOptionID    string                        `json:"veto_option_id,omitempty"`
	VetoEvidenceIDs []string                      `json:"veto_evidence_ids,omitempty"`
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
	rec, ok := ls.state.Accords[gateID]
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
	vVault := ls.memberVaultLocked(caller)
	vPub, ok, err := vVault.PublicKey(caller)
	if err != nil || !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("voter @%s identity missing", caller)
	}

	// Guard against premature ProposalByHeight closure on AllowProposals Accords.
	if err := checkProposalWindowBeforeVoteLocked(ls.state.SwarmID, rec); err != nil {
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
	spec, err := loadAccordSpecLocked(ls, rec.AccordID)
	if err != nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("load accord spec: %w", err)
	}

	accordScope := "swarm/accord/" + gateID
	grantID := "voter-" + sanitizeName(caller)
	rationale := nonEmpty(req.Rationale, "voter ballot")
	rationaleHash := nex.Hash(rationale)
	now := time.Now().UTC()

	// Build normalized choices map.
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
		// Non-equivocation: a vetoed option must have BallotDissent in the sealed ballot.
		choices[vetoOpt] = nex.BallotDissent
	}
	if len(choices) == 0 && vetoOpt == "" {
		ls.mu.Unlock()
		return nil, errors.New("ballot requires option_id, choices, or veto_option_id")
	}

	// For sealed Paillier Accords, release ls.mu during 2048-bit CDS94 encryption
	// using the cached immutable AccordSpec (zero Export() disk decrypt!).
	var preSealed *nex.SealedBallotPayload
	var preOpenings map[string][]byte
	if rec.Privacy == nex.BallotPrivacySealedPaillier && len(choices) > 0 {
		accordID := rec.AccordID
		ls.mu.Unlock()
		preSealed, preOpenings, err = nex.EncryptSealedBallotWithOpenings(spec, accordID, vPub.ID(), choices, nil, rationaleHash)
		if err != nil {
			return nil, fmt.Errorf("encrypt sealed ballot: %w", err)
		}
		ls.mu.Lock()
		rec, ok = ls.state.Accords[gateID]
		if !ok {
			ls.mu.Unlock()
			return nil, fmt.Errorf("accord %q not found", gateID)
		}
		if rec.Phase != nex.AccordPhaseOpen {
			ls.mu.Unlock()
			return nil, fmt.Errorf("accord %q is already %s", gateID, rec.Phase)
		}
		h = rec.Height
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
	}

	// Measure participation BEFORE applying this ballot so we detect quorumJustReached accurately.
	prevPartCount, prevPartWeight := countAccordParticipation(rec)
	minPartCount := spec.Rules.MinParticipationCount
	if minPartCount == 0 {
		minPartCount = uint64(len(rec.Voters))
	}
	minPartWeight := spec.Rules.MinParticipationWeight
	quorumMetBefore := prevPartCount > 0 && prevPartCount >= minPartCount && prevPartWeight >= minPartWeight

	// Build atomic AccordStore.Transact steps directly from view.Head (zero Prepare() disk decrypts!).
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

	if rec.Privacy == nex.BallotPrivacySealedPaillier {
		if preSealed != nil {
			if err := ls.vault.PutDissentOpenings(rec.AccordID, caller, preOpenings); err != nil {
				ls.mu.Unlock()
				return nil, err
			}
			sealedCopy := preSealed
			steps = append(steps, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
				cmd := newAccordCommand(rec.AccordID, view.Head, vPub.ID(), grantID, accordScope, "vote", sanitizeName("sealed-vote-"+caller), h)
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
			if !rec.AllowVeto {
				ls.mu.Unlock()
				return nil, fmt.Errorf("vetoes are disabled on accord %q", gateID)
			}
			dissentRand, ok := ls.vault.DissentOpening(rec.AccordID, caller, vetoOpt)
			if !ok {
				ls.mu.Unlock()
				return nil, fmt.Errorf("missing dissent opening to veto %q on sealed accord %q (must dissent on vetoed option)", vetoOpt, gateID)
			}
			vetoEvIDs = sanitizeIDs(req.VetoEvidenceIDs)
			if len(vetoEvIDs) == 0 && len(rec.EvidenceTasks) > 0 && spec.Rules.Veto.RequireEvidence {
				vetoEvIDs = slices.Clone(rec.EvidenceTasks)
			}
			evIDsCopy := slices.Clone(vetoEvIDs)
			randCopy := slices.Clone(dissentRand)
			hadPrior := len(steps) > 0
			steps = append(steps, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
				// Record receipt of preceding step if any.
				if hadPrior {
					stepReceipts = append(stepReceipts, view.Head)
				}
				cmd := newAccordCommand(rec.AccordID, view.Head, vPub.ID(), grantID, accordScope, "veto", sanitizeName("veto-"+caller+"-"+vetoOpt), h)
				cmd.Veto = &nex.VetoPayload{
					OptionID:          vetoOpt,
					ReasonHash:        rationaleHash,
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
		// Deterministic sorted order for public choices.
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
				cmd := newAccordCommand(rec.AccordID, view.Head, vPub.ID(), grantID, accordScope, "vote", sanitizeName(fmt.Sprintf("vote-%s-%s", caller, oID)), h)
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
			if !rec.AllowVeto {
				ls.mu.Unlock()
				return nil, fmt.Errorf("vetoes are disabled on accord %q", gateID)
			}
			vetoEvIDs = sanitizeIDs(req.VetoEvidenceIDs)
			if len(vetoEvIDs) == 0 && len(rec.EvidenceTasks) > 0 && spec.Rules.Veto.RequireEvidence {
				vetoEvIDs = slices.Clone(rec.EvidenceTasks)
			}
			evIDsCopy := slices.Clone(vetoEvIDs)
			hadPrior := len(steps) > 0
			steps = append(steps, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
				if hadPrior {
					stepReceipts = append(stepReceipts, view.Head)
				}
				cmd := newAccordCommand(rec.AccordID, view.Head, vPub.ID(), grantID, accordScope, "veto", sanitizeName("veto-"+caller+"-"+vetoOpt), h)
				cmd.Veto = &nex.VetoPayload{
					OptionID:    vetoOpt,
					ReasonHash:  rationaleHash,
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

	stores, _, releaseStores, sErr := m.acquireSwarmStores(ls)
	if sErr != nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("acquire swarm stores for ballot: %w", sErr)
	}
	txView, err := stores.Accords.Transact(rec.AccordID, h, steps...)
	releaseStores()
	if err != nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("nexum apply ballot: %w", err)
	}
	stepReceipts = append(stepReceipts, txView.Head)

	// Record all committed ballots, vetoes, and board entries after atomic Transact commit.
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
				ReceiptHash: rcpt,
				Timestamp:   now,
			})
			_, _ = ls.appendBoardLocked(BoardEntry{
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
				ReceiptHash: rcpt,
				Timestamp:   now,
			})
			_, _ = ls.appendBoardLocked(BoardEntry{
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
				Reason:      rationale,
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
			_, _ = ls.appendBoardLocked(BoardEntry{
				Kind:         BoardKindCommitment,
				Action:       "accord_veto",
				Author:       caller,
				AccordGateID: gateID,
				Text:         fmt.Sprintf("@%s issued %s on option %q of Accord %q%s: %s", caller, vetoLabel, sk.optionID, gateID, suffix, rationale),
				ReceiptHash:  rcpt,
				Head:         rcpt,
			})
		}
	}

	rec.Height = h + 1
	if txView.Head != "" {
		rec.Head = txView.Head
	}
	rec.UpdatedAt = now
	ls.state.UpdatedAt = now

	// Check participation, quorum transition, and AutoResolve (deferring AutoResolve if
	// any upfront deferred evidence slots have not been attested yet!).
	curPartCount, curPartWeight := countAccordParticipation(rec)
	quorumMetAfter := curPartCount > 0 && curPartCount >= minPartCount && curPartWeight >= minPartWeight
	quorumJustReached := !quorumMetBefore && quorumMetAfter
	allVoted := curPartCount >= uint64(len(rec.Voters))
	allEvidenceAttested := !hasPendingDeferredEvidence(spec, txView)

	var autoErr error
	if allVoted && rec.AutoResolve && allEvidenceAttested {
		autoErr = ls.resolveAccordLocked(rec, "automatic resolution once all voters cast ballots")
	}

	_ = ls.persistStateLocked()
	cp := cloneAccord(rec)
	swarmID := ls.state.SwarmID
	var coordConv, coordModel string
	if coordMem := ls.state.Members[RoleCoordinator]; coordMem != nil && coordMem.State != MemberStateKilled {
		coordConv = coordMem.ConversationID
		coordModel = coordMem.ModelEnum
	}
	seq := ls.state.BoardSeq
	castBlockingVeto := vetoApplied && spec.Rules.Veto.Mode == nex.VetoBlocking
	ls.mu.Unlock()

	if autoErr != nil {
		return cp, autoErr
	}

	// Suppress intermediate ballot wakes to @coordinator!
	// Wake @coordinator ONLY when:
	// (a) Accord resolved (cp.Phase != open), OR
	// (b) all voters have voted, OR
	// (c) !AutoResolve && quorumJustReached, OR
	// (d) a blocking veto was cast.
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
	if !rec.AllowProposals {
		return nil
	}
	if len(rec.Options) == 0 {
		return fmt.Errorf("proposal window for accord %q has zero options; submit options via nex_accord_propose first", rec.GateID)
	}
	if rec.Height >= rec.ProposalByHeight {
		return nil
	}
	rawPol, ok := accordProposalMeta.Load(accordCacheKey(swarmID, rec.AccordID))
	if !ok {
		return nil
	}
	pol := rawPol.(*accordProposalPolicy)
	pol.mu.Lock()
	defer pol.mu.Unlock()
	if pol.closed {
		return nil
	}
	if pol.requireClose {
		return fmt.Errorf("proposal window for accord %q is still open; submit options via nex_accord_propose or have @coordinator close proposals before voting", rec.GateID)
	}
	dynamicCount := len(rec.Options) - pol.genesisOptions
	if pol.minProposals > 0 && dynamicCount < pol.minProposals {
		return fmt.Errorf("proposal window for accord %q requires at least %d dynamic proposals before voting (have %d)", rec.GateID, pol.minProposals, dynamicCount)
	}
	if !pol.deadline.IsZero() && time.Now().UTC().Before(pol.deadline) {
		return fmt.Errorf("proposal window for accord %q is open until %s; wait or have @coordinator close proposals before voting", rec.GateID, pol.deadline.Format(time.RFC3339))
	}
	return nil
}

func countAccordParticipation(rec *AccordRecord) (count uint64, weight uint64) {
	seen := make(map[string]bool, len(rec.Ballots))
	for _, b := range rec.Ballots {
		if seen[b.Voter] {
			continue
		}
		seen[b.Voter] = true
		count++
		w := uint64(1)
		if rec.Weights != nil && rec.Weights[b.Voter] > 0 {
			w = rec.Weights[b.Voter]
		}
		weight += w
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

	ls.mu.Lock()
	rec, ok := ls.state.Accords[gateID]
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		cp := cloneAccord(rec)
		ls.mu.Unlock()
		return cp, nil
	}
	if err := ls.resolveAccordLocked(rec, nonEmpty(req.Reason, "coordinator accord resolution")); err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	_ = ls.persistStateLocked()
	cp := cloneAccord(rec)
	ls.mu.Unlock()
	return cp, nil
}

func (ls *liveSwarm) resolveAccordLocked(rec *AccordRecord, reason string) error {
	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return errors.New("coordinator identity missing")
	}
	gateID := rec.GateID
	accordID := rec.AccordID
	privacy := rec.Privacy
	goalID := ls.state.NexumGoalID

	stores, _, releaseStores, sErr := ls.mgr.acquireSwarmStores(ls)
	if sErr != nil {
		return fmt.Errorf("acquire swarm stores for resolveAccord(%q): %w", gateID, sErr)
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
		// Compute the homomorphic Paillier tally lock-free so watchdog, wakes, and UI stay responsive.
		ls.mu.Unlock()
		proof, tallyErr := tallyKey.TallyAccord(bundle)
		ls.mu.Lock()
		if tallyErr != nil {
			return fmt.Errorf("homomorphic Paillier TallyAccord: %w", tallyErr)
		}
		cur, exists := ls.state.Accords[gateID]
		if !exists {
			return fmt.Errorf("accord %q disappeared during tally", gateID)
		}
		if cur.Phase != nex.AccordPhaseOpen {
			return nil
		}
		rec = cur
		sealedProof = proof
	}

	resolveH := rec.VoteByHeight
	if rec.Height > resolveH {
		resolveH = rec.Height
	}
	if resolveH >= rec.ResolveByHeight {
		resolveH = rec.ResolveByHeight - 1
	}

	accordScope := "swarm/accord/" + gateID
	verifiedView, err := stores.Accords.Transact(accordID, resolveH, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		cmd := newAccordCommand(accordID, view.Head, coordPub.ID(), "coordinator", accordScope, "resolve", sanitizeName("resolve-"+gateID), resolveH)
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
	// run it lock-free while ref-counted stores handle remains pinned.
	ls.mu.Unlock()
	gateRes, recErr := stores.Coordination.RecordAccord(goalID, gateID, bundle, head)
	ls.mu.Lock()
	if recErr != nil {
		return fmt.Errorf("CoordinationStore.RecordAccord(%q): %w", gateID, recErr)
	}
	if cur, exists := ls.state.Accords[gateID]; exists {
		rec = cur
	}

	now := time.Now().UTC()
	rec.Phase = verifiedView.Phase
	rec.Head = head
	rec.Height = resolveH
	rec.Outcome = verifiedView.Outcome
	rec.GateResolution = &gateRes
	rec.SealedProofOK = rec.Privacy == nex.BallotPrivacySealedPaillier
	rec.UpdatedAt = now
	ls.state.UpdatedAt = now

	// Scan tasks with GateDeps matching rec.GateID: unlock satisfied tasks to unclaimed
	// and mark tasks with terminal gate mismatches as blocked!
	unlockedTasks, blockedTasks := ls.reconcileGateDependentTasksLocked(rec.GateID, now)

	// Build actor public-ID -> @member display map for rich tally/dissent rendering.
	actorNames := make(map[string]string, len(rec.Voters))
	for _, vn := range rec.Voters {
		if vPub, ok, err := ls.memberVaultLocked(vn).PublicKey(vn); err == nil && ok {
			actorNames[vPub.ID()] = "@" + vn
		}
	}

	summary, meta := formatAccordResolvedCard(rec, gateRes, unlockedTasks, blockedTasks, actorNames)
	_, _ = ls.appendBoardLocked(BoardEntry{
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
	if rec.Phase == nex.AccordPhaseDeadlocked && ls.mgr != nil {
		evID := fmt.Sprintf("accord-deadlock-%s-%d", rec.GateID, ls.state.BoardSeq)
		ls.state.Attention = append(ls.state.Attention, AttentionEvent{
			ID:        evID,
			Timestamp: now,
			Kind:      "accord_deadlocked",
			Summary:   fmt.Sprintf("Accord %q deadlocked (%s)", rec.GateID, gateRes.DeadlockReason),
			Detail:    summary,
			Pending:   true,
		})
		if len(ls.state.Attention) > maxAttentionEvents {
			ls.state.Attention = ls.state.Attention[len(ls.state.Attention)-maxAttentionEvents:]
		}
		ls.mgr.notifyEscalation(EscalationEvent{
			SwarmID: ls.state.SwarmID,
			EventID: evID,
			Kind:    "accord_deadlocked",
			GateID:  rec.GateID,
			Summary: fmt.Sprintf("Accord %q deadlocked (%s)", rec.GateID, gateRes.DeadlockReason),
			Detail:  summary,
		})
	}
	return nil
}

// reconcileGateDependentTasksLocked evaluates every waiting_gate / unclaimed task that
// depends on resolvedGateID, transitioning newly satisfied tasks to unclaimed and
// terminally mismatched tasks to blocked. Caller must hold ls.mu.
func (ls *liveSwarm) reconcileGateDependentTasksLocked(resolvedGateID string, now time.Time) (unlocked []string, blocked []string) {
	for _, tn := range ls.state.TaskOrder {
		t := ls.state.Tasks[tn]
		if t == nil || len(t.GateDeps) == 0 {
			continue
		}
		if t.Status != accordTaskStatusWaitingGate && t.Status != TaskStatusUnclaimed {
			continue
		}
		referencesGate := false
		for _, gd := range t.GateDeps {
			if sanitizeName(gd.GateID) == resolvedGateID {
				referencesGate = true
				break
			}
		}
		if !referencesGate {
			continue
		}

		anyPending := false
		anyMismatch := false
		for _, gd := range t.GateDeps {
			gID := sanitizeName(gd.GateID)
			reqPhase := gd.RequiredPhase
			if reqPhase == "" {
				reqPhase = nex.AccordPhaseDecided
			}
			reqOpt := sanitizeName(gd.OptionID)

			gRec := ls.state.Accords[gID]
			if gRec == nil || gRec.Phase == nex.AccordPhaseOpen {
				anyPending = true
				continue
			}
			winnerOpt := ""
			if gRec.Outcome != nil {
				winnerOpt = gRec.Outcome.WinningOptionID
			} else if gRec.GateResolution != nil {
				winnerOpt = gRec.GateResolution.WinningOptionID
			}
			if gRec.Phase != reqPhase || (reqOpt != "" && winnerOpt != reqOpt) {
				anyMismatch = true
				break
			}
		}

		switch {
		case anyMismatch:
			t.Status = accordTaskStatusBlocked
			t.UpdatedAt = now
			blocked = append(blocked, t.Name)
		case !anyPending:
			if !t.PlanRegistered {
				_ = ls.tryRegisterTaskInPlanLocked(t)
			}
			if t.PlanRegistered {
				t.Status = TaskStatusUnclaimed
				t.UpdatedAt = now
				unlocked = append(unlocked, t.Name)
			}
		default:
			t.Status = accordTaskStatusWaitingGate
			t.UpdatedAt = now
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

	if len(unlockedTasks) > 0 {
		fmt.Fprintf(&b, " | unlocked_tasks=[%s]", strings.Join(unlockedTasks, ", "))
		meta["unlocked_tasks"] = strings.Join(unlockedTasks, ",")
	}
	if len(blockedTasks) > 0 {
		fmt.Fprintf(&b, " | blocked_tasks=[%s]", strings.Join(blockedTasks, ", "))
		meta["blocked_tasks"] = strings.Join(blockedTasks, ",")
	}
	return b.String(), meta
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
	stores, _, releaseStores, err := m.acquireSwarmStores(ls)
	if err != nil {
		return nil, fmt.Errorf("acquire swarm stores for VerifySwarmProofs(%s): %w", swarmID, err)
	}
	defer releaseStores()

	// Snapshot immutable verification metadata under lock, then run CPU-heavy offline
	// Ed25519 / SHA-256 / Paillier GMR proof verification completely lock-free.
	ls.mu.Lock()
	snap := cloneSwarmSnapshot(ls.state)
	vault := ls.vault
	arts := ls.artifacts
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

		// Step 2: Multi-core parallel offline Ed25519 + SHA-256 verification via nex.VerifyTaskHandoffs.
		if len(handoffs) > 0 {
			batchResults, batchErr := nex.VerifyTaskHandoffs(handoffs, taskIDs, resultHashes, runtime.GOMAXPROCS(0))
			for j, exp := range exported {
				item := taskItems[exp.idx]
				var res nex.TaskResult
				if batchErr == nil {
					res = batchResults[j]
				} else {
					var itemErr error
					res, itemErr = nex.VerifyTaskHandoff(handoffs[j], taskIDs[j], resultHashes[j])
					if itemErr != nil {
						item.Error = itemErr.Error()
						taskItems[exp.idx] = item
						continue
					}
				}
				artOK := true
				for _, art := range res.Artifacts {
					if _, err := arts.GetByDigest(art.Digest); err != nil {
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

	for _, gid := range snap.AccordOrder {
		ac := snap.Accords[gid]
		if ac == nil || ac.Phase == nex.AccordPhaseOpen {
			continue
		}
		item := ProofVerificationItem{
			Kind:    "accord_bundle",
			Name:    ac.GateID,
			ID:      ac.AccordID,
			Head:    ac.Head,
			Outcome: string(ac.Phase),
			Sealed:  ac.Privacy == nex.BallotPrivacySealedPaillier,
		}
		if ac.Outcome != nil && ac.Outcome.WinningOptionID != "" {
			item.Outcome = fmt.Sprintf("%s:%s", ac.Phase, ac.Outcome.WinningOptionID)
		}
		if bundle, err := stores.Accords.Export(ac.AccordID); err != nil {
			item.Error = err.Error()
			report.AllVerified = false
		} else if _, err := nex.VerifyAccordBundle(bundle, ac.AccordID, ac.Head); err != nil {
			item.Error = err.Error()
			report.AllVerified = false
		} else {
			item.Verified = true
			if includeRawJSON {
				if raw, err := json.Marshal(bundle); err == nil {
					item.ExportJSON = string(raw)
				}
			}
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
			ts.GoalID = ls.state.NexumGoalID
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
		ps := *custom.ProtocolSpec
		if ps.Version == 0 {
			ps.Version = nex.ProtocolVersionV2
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
