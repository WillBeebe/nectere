package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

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
	delivery, err := ls.coordinateAccordOpenLocked(req, gateID, privacy, inputs.normVoters)
	ls.mu.Unlock()
	if err != nil {
		return nil, err
	}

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
		Meta:         delivery.meta(meta),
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
	delivery, err := ls.coordinateLocked(&ls.mu, accordBallotCommand(caller, rec, req), req.CallerConvID, nil)
	ls.mu.Unlock()
	if err != nil {
		return nil, err
	}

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
		Meta:         delivery.meta(map[string]string{"sealed": "true", "protocol_version": fmt.Sprintf("%d", nex.ProtocolVersionV3)}),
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
func (m *Manager) resolveV3AccordOffLock(ls *liveSwarm, gateID, _ string, delivery localReceipt) error {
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
		Meta:         delivery.meta(meta),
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
