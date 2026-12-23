package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/custody"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

// OpenAccordRequest creates a native V3 public, two_phase_sealed, or threshold_paillier
// Accord, attests pinned (or declares deferred) upstream TaskHandoffV3s,
// and registers an AccordGate on the swarm's signed GoalPlan.
type OpenAccordRequest struct {
	SwarmID                 string                           `json:"swarm_id"`
	CallerConvID            string                           `json:"caller_conv_id"`
	GateID                  string                           `json:"gate_id"`
	Purpose                 string                           `json:"purpose"`
	Domain                  string                           `json:"domain,omitempty"`
	Privacy                 nex.BallotPrivacy                `json:"privacy,omitempty"` // public (default) | two_phase_sealed | threshold_paillier
	ProviderID              string                           `json:"provider_id,omitempty"`
	LocalVoterEncrypt       bool                             `json:"local_voter_encrypt,omitempty"`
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
	SuccessorSpecs          []nex.ProtocolSpecV3             `json:"successor_specs,omitempty"`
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

// Sign the requested policy with the resolved electorate before either
// Accord implementation creates its store entry.
func (ls *liveSwarm) coordinateAccordOpenLocked(req OpenAccordRequest, gateID string, privacy nex.BallotPrivacy, voters []string) (localReceipt, error) {
	req.SwarmID, req.GateID, req.Privacy, req.Voters = ls.swarmID, gateID, privacy, voters
	return ls.coordinateLocked(&ls.mu, localCommand{
		Op: "accord_open", From: RoleCoordinator, Request: req,
	}, req.CallerConvID, nil)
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
	if privacy == nex.BallotPrivacy("sealed_paillier") {
		return nil, fmt.Errorf("%w: sealed_paillier is retired; use two_phase_sealed, threshold_paillier, or public", custody.ErrUnsupportedPrivacyMode)
	}
	if privacy != nex.BallotPrivacyPublic {
		return nil, fmt.Errorf("%w: invalid privacy %q (want public, two_phase_sealed, or threshold_paillier)", custody.ErrUnsupportedPrivacyMode, privacy)
	}
	if !req.AllowProposals && len(req.Options) < 1 {
		return nil, errors.New("at least one option is required when allow_proposals is false")
	}
	if len(req.Options) > maxAccordOptions {
		return nil, fmt.Errorf("accord supports at most %d options (got %d)", maxAccordOptions, len(req.Options))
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
	goalID := ls.aggregate.NexumGoalID()
	baseHeight := ls.aggregate.Height()
	delivery, err := ls.coordinateAccordOpenLocked(req, gateID, privacy, inputs.normVoters)
	ls.mu.Unlock()
	if err != nil {
		return nil, err
	}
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

	host, err := m.CustodyHost()
	if err != nil {
		return nil, fmt.Errorf("init custody host: %w", err)
	}
	scopeRef, gatePin, err := m.evaluateAndBeginCustodyScope(host, swarmID, gateID, privacy, false, false, 0, 0, 0, "")
	if err != nil {
		return nil, fmt.Errorf("fari custody public accord admission: %w", err)
	}
	scopeCommitted := false
	defer func() {
		if !scopeCommitted {
			_ = host.RevokeAndCloseScope(scopeRef, custody.CloseReasonSetupAborted)
		}
	}()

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

	vetoEnabled := req.AllowVeto || req.VetoOverridable
	vetoAllowedRoles := sanitizeIDs(req.VetoAllowedRoles)
	var authVetoers []string
	if vetoEnabled && len(vetoAllowedRoles) > 0 {
		for _, ve := range voterEntries {
			if hasRoleIntersection(ve.dRoles, vetoAllowedRoles) {
				authVetoers = append(authVetoers, ve.pub.ID())
			}
		}
	}

	quorum, minPartWeight, minAppCount, minAppW, ballotMode, tieBreak := resolveAccordQuorumDefaults(req, len(normVoters), totalWeight, nex.TieBreakDeadlock)

	vetoPolicy := nex.VetoPolicy{Mode: nex.VetoDisabled}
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
		vetoPolicy = nex.VetoPolicy{
			Mode:               mode,
			MaxVetoesPerActor:  maxVetoes,
			OverrideWeight:     overrideW,
			RequireEvidence:    reqEvidence,
			AllowedDomainRoles: vetoAllowedRoles,
		}
	}

	policyHash := strings.TrimSpace(req.policyHashOverride)
	if policyHash == "" {
		policyHash = v3.ComputeDefaultAccordPolicyHash(gateID, privacy, ballotMode)
	}
	v3Voters := make([]nex.TwoPhaseVoter, len(voterEntries))
	proposers := make([]string, 0, len(voterEntries))
	for i, ve := range voterEntries {
		v3Voters[i] = nex.TwoPhaseVoter{
			Actor:       ve.pub.ID(),
			Weight:      ve.weight,
			DomainRoles: ve.dRoles,
		}
		if req.AllowProposals {
			proposers = append(proposers, ve.pub.ID())
		}
	}
	maxOpts := len(nexOptions)
	if req.AllowProposals {
		maxOpts = maxAccordOptions
	}
	nowUnix := time.Now().Unix()
	if nowUnix <= 0 {
		nowUnix = 1
	}
	proposalCloseAt := req.ProposalCloseAt
	if proposalCloseAt <= 0 && req.AllowProposals && req.ProposalDeadlineSeconds > 0 {
		proposalCloseAt = nowUnix + int64(req.ProposalDeadlineSeconds)
	}
	resolveByAt := nowUnix + 86400*365
	if proposalCloseAt > 0 && proposalCloseAt >= resolveByAt {
		resolveByAt = proposalCloseAt + 86400
	}
	accordID := nex.Hash(struct {
		GoalID     string
		GateID     string
		PolicyHash string
		Height     uint64
		Nonce      string
	}{
		GoalID:     goalID,
		GateID:     gateID,
		PolicyHash: policyHash,
		Height:     baseHeight,
		Nonce:      sanitizeName("accord-" + gateID),
	})
	var freezeAuth string
	if req.AllowProposals {
		freezeAuth = coordPub.ID()
	}
	spec := nex.PublicAccordV3Spec{
		WireGeneration:             nex.WireGenerationV3,
		WireSchema:                 nex.WireSchemaV3,
		WireKind:                   nex.WireKindAccordPublicV3,
		AccordID:                   accordID,
		Nonce:                      sanitizeName("accord-" + gateID),
		Purpose:                    truncateText(nonEmpty(req.Purpose, "Collective decision "+gateID), 240),
		Scope:                      accordScope,
		PolicyHash:                 policyHash,
		Privacy:                    nex.BallotPrivacyPublic,
		Participants:               participants,
		AuthorizedProposers:        proposers,
		AuthorizedAttesters:        []string{coordPub.ID()},
		AuthorizedVetoers:          authVetoers,
		FreezeAuthority:            freezeAuth,
		ResolveAuthorities:         []string{coordPub.ID()},
		Voters:                     v3Voters,
		Evidence:                   evidenceSlots,
		GenesisOptions:             nexOptions,
		AllowProposals:             req.AllowProposals,
		MinProposals:               req.MinProposals,
		MaxOptions:                 maxOpts,
		ProposalCloseAt:            proposalCloseAt,
		ResolveByAt:                resolveByAt,
		BallotMode:                 ballotMode,
		AllowBallotRevision:        ballotMode == nex.BallotApproval || req.AllowProposals,
		MinParticipationCount:      quorum,
		MinParticipationWeight:     minPartWeight,
		MinApprovalCount:           minAppCount,
		MinApprovalWeight:          minAppW,
		MinApprovalMarginWeight:    req.MinApprovalMarginWeight,
		MandatoryRoles:             mandatoryRoles,
		Veto:                       vetoPolicy,
		TieBreak:                   tieBreak,
		RequireIndependentResolver: true,
	}

	pubAccord, err := nex.NewPublicAccordV3(spec)
	if err != nil {
		return nil, fmt.Errorf("nexum NewPublicAccordV3(%q): %w", gateID, err)
	}

	h := uint64(1)
	var attestedFacts []nex.VerifiedEvidenceFact
	for _, ah := range attestHandoffs {
		hoCopy := ah.handoff
		fact, aErr := pubAccord.AttestEvidence(coordID, nex.AttestPayload{EvidenceID: ah.slotID, HandoffV3: &hoCopy}, h)
		if aErr != nil {
			return nil, fmt.Errorf("nexum PublicAccordV3 attest %q: %w", ah.slotID, aErr)
		}
		attestedFacts = append(attestedFacts, fact)
		h++
	}
	for _, ap := range attestProtocols {
		pbCopy := ap.bundle
		fact, aErr := pubAccord.AttestEvidence(coordID, nex.AttestPayload{EvidenceID: ap.slotID, ProtocolV3: &pbCopy}, h)
		if aErr != nil {
			return nil, fmt.Errorf("nexum PublicAccordV3 attest protocol %q: %w", ap.slotID, aErr)
		}
		attestedFacts = append(attestedFacts, fact)
		h++
	}

	pubBundle := pubAccord.Bundle()
	exportBundle := nex.NewV3PublicAccordExportBundle(pubBundle)
	if pErr := persistV3AccordBundleToStore(stores, exportBundle, nex.TrustedSoDContextV3{}); pErr != nil {
		return nil, fmt.Errorf("nexum AccordV3Store.PutVerified(%q): %w", gateID, pErr)
	}
	m.storePublicAccordV3(swarmID, accordID, pubAccord)
	cacheAccordSpec(swarmID, accordID, spec)
	pubView, _ := nex.VerifyPublicAccordV3(pubBundle, nex.TrustedSoDContextV3{})
	head := firstNonEmptyStr(pubView.Head, pubView.SpecDigest, accordID)
	guardStatuses := evaluateOptionGuardsFromBundleAndFacts(exportBundle, attestedFacts)

	// Register the AccordGate on GoalPlan under ls.mu (fast memory + GoalStore update).
	ls.mu.Lock()
	if ls.aggregate.Accords().Has(gateID) {
		ls.mu.Unlock()
		m.deletePublicAccordV3(swarmID, accordID)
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
		m.deletePublicAccordV3(swarmID, accordID)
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
		ProtocolVersion:         nex.ProtocolVersionV3,
		ConsensusMode:           "public_v3",
		MinProposals:            req.MinProposals,
		GatePin:                 custodyPinToModel(gatePin),
		CreatedAt:               now,
		UpdatedAt:               now,
	}
	ls.aggregate.Touch(now)

	proposalGuarded := ls.applyAccordProposalPolicyLocked(rec, req, len(normOpts), now)
	if err := ls.aggregate.Accords().Open(rec); err != nil {
		ls.mu.Unlock()
		m.deletePublicAccordV3(swarmID, accordID)
		return nil, err
	}
	if _, bindErr := host.BindScope(scopeRef, accordID); bindErr != nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("bind fari custody scope: %w", bindErr)
	}
	scopeCommitted = true
	m.setCustodyGateEntry(swarmID, gateID, &custodyGateEntry{scope: scopeRef, pin: gatePin})

	var optNames []string
	for _, o := range normOpts {
		optNames = append(optNames, o.ID)
	}
	privacyLabel := "public"
	openText := fmt.Sprintf("Opened %s Accord %q — options=[%s], voters=[@%s]: %s",
		privacyLabel, gateID, strings.Join(optNames, ", "), strings.Join(normVoters, ", @"), spec.Purpose)
	if len(deferredEvidence) > 0 {
		openText += fmt.Sprintf(" (deferred evidence pending: [%s])", strings.Join(deferredEvidence, ", "))
	}
	meta := map[string]string{
		"accord_id":        shortStr(accordID, 16),
		"privacy":          string(privacy),
		"protocol_version": fmt.Sprintf("%d", nex.ProtocolVersionV3),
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
		Meta:         delivery.meta(meta),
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
	handoff nex.TaskHandoffV3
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
	normSuccessorSpecs    []nex.ProtocolSpecV3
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
			claimV3, ok := ls.vault.ClaimV3(tRec.ProtocolID)
			if !ok {
				return nil, fmt.Errorf("missing V3 claim proof for evidence task %q", tn)
			}
			ho, err := stores.Coordination.ExportHandoffV3(claimV3, tRec.Result.Head, nex.TrustedSoDContextV3{RequireCausalSoD: claimV3.RequireCausalSoD})
			if err != nil {
				return nil, fmt.Errorf("export V3 handoff for %q: %w", tn, err)
			}
			out.evidenceSlots = append(out.evidenceSlots, nex.EvidenceSlot{
				ID:                 tn,
				Kind:               nex.EvidenceTaskHandoffV3,
				GoalID:             ls.aggregate.NexumGoalID(),
				TaskID:             tRec.TaskID,
				ExpectedAuthority:  coordPub.ID(),
				ExpectedSpecDigest: claimV3.SpecDigest,
				ExpectedResultHash: nex.Hash(*tRec.Result),
				MinGeneration:      1,
				RequireCausalSoD:   claimV3.RequireCausalSoD,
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
				Kind:               nex.EvidenceTaskHandoffV3,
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
		if err := checkAccordVoterCapabilityLocked(mem); err != nil {
			return err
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
				out.normSuccessorSpecs[i].Version = nex.ProtocolVersionV3
			}
		}
		comm, cErr := nex.SuccessorV3SpecsCommitment(out.normSuccessorSpecs)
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
	if rec == nil {
		return false
	}
	persisted, cached, ok := v3.BuildProposalPolicy(v3.ProposalPolicyInput{
		AllowProposals:          req.AllowProposals,
		IsV3Privacy:             IsV3AccordPrivacy(rec.Privacy),
		RequireProposalClose:    req.RequireProposalClose,
		MinProposals:            req.MinProposals,
		ProposalDeadlineSeconds: req.ProposalDeadlineSeconds,
		GenesisOptions:          genesisCount,
		FreezePhase:             rec.FreezePhase,
		FreezeCommitmentDigest:  rec.FreezeCommitmentDigest,
		ThresholdT:              rec.ThresholdT,
		ThresholdN:              rec.ThresholdN,
	}, now)
	if !ok {
		return false
	}
	rec.ProposalPolicy = persisted
	v3.DefaultAccordSupport().StoreProposal(accordCacheKey(ls.aggregate.SwarmID(), rec.AccordID), cached)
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
