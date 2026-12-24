package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/custody"
	v3 "github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/governance"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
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
func evalV3OpenParams(req OpenAccordRequest, privThresh, reqThresh bool, optCount, reqThreshVal, reqAuthLen int, hasExtPub bool, extAuthCnt int64, extThreshVal, threshPubLen, extBits int, customGate, enforceMode bool) (governance.F5V3OpenParamsOut, error) {
	return governance.TryAppEvalV3OpenParams(
		req.AllowProposals, int64(optCount), maxAccordOptions, req.AllowVeto, req.VetoOverridable,
		privThresh, reqThresh, int64(reqThreshVal), int64(reqAuthLen), hasExtPub, extAuthCnt,
		int64(extThreshVal), int64(threshPubLen), int64(req.PaillierBits), int64(req.ThresholdBits),
		int64(extBits), customGate, enforceMode,
	)
}

func (m *Manager) openV3AccordInternal(ls *liveSwarm, gateID string, privacy nex.BallotPrivacy, req OpenAccordRequest) (*AccordRecord, error) {
	extAuthCnt := int64(0)
	if req.ThresholdPublicBundle != nil {
		extAuthCnt = int64(len(req.ThresholdPublicBundle.Authorities))
	}
	preParams, opErr := evalV3OpenParams(req, privacy == BallotPrivacyThresholdPaillier, req.ThresholdEnabled, len(req.Options), req.Threshold, len(req.ThresholdAuthorities), req.ThresholdPublicBundle != nil, extAuthCnt, 0, 0, 0, m.hasCustomProviderGate(), false)
	if opErr != nil {
		return nil, opErr
	}
	if err := v3OpenParamsErr(preParams.ErrCode, len(req.Options), req.ThresholdBits, privacy); err != nil {
		return nil, err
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
	swarmID, goalID := ls.aggregate.SwarmID(), ls.aggregate.NexumGoalID()
	_, _, minAppCount, minAppW, ballotMode, tieBreak := resolveAccordQuorumDefaults(req, len(inputs.normVoters), inputs.totalWeight, nex.TieBreakDeadlock)
	thresholdEnabled := privacy == BallotPrivacyThresholdPaillier || req.ThresholdEnabled || req.Threshold >= 2 || len(req.ThresholdAuthorities) >= 2 || req.ThresholdPublicBundle != nil
	threshPubs, actorToMember, externalPubBundle, localSwarmSplitMode, thErr := resolveV3ThresholdSetupLocked(ls, thresholdEnabled, req.ThresholdPublicBundle, req.ThresholdAuthorities, inputs.voterEntries, coordPub)
	if thErr != nil {
		ls.mu.Unlock()
		return nil, thErr
	}
	v3Voters, proposers, participants := buildV3VotersAndParticipants(inputs.voterEntries, inputs.participants, threshPubs)
	openParams, opErr := evalV3OpenParams(req, privacy == BallotPrivacyThresholdPaillier, req.ThresholdEnabled, len(inputs.nexOptions), req.Threshold, len(req.ThresholdAuthorities), externalPubBundle != nil, extAuthCnt, extThresholdVal(externalPubBundle), len(threshPubs), extPubKeyBits(externalPubBundle), m.hasCustomProviderGate(), false)
	if opErr != nil {
		ls.mu.Unlock()
		return nil, opErr
	}
	purpose := truncateText(nonEmpty(req.Purpose, "Collective decision "+gateID), 240)
	v3Req := V3AccordOpenRequest{
		SwarmID: swarmID, GateID: gateID, Nonce: sanitizeName("accord-" + gateID), Purpose: purpose, Scope: "swarm/accord/" + gateID,
		PolicyHash: strings.TrimSpace(req.policyHashOverride), Privacy: privacy, ThresholdEnabled: thresholdEnabled,
		Threshold: int(openParams.EffThreshold), ThresholdBits: req.ThresholdBits, ThresholdPublicBundle: externalPubBundle,
		LocalSwarmSplitMode: localSwarmSplitMode, PaillierBits: req.PaillierBits, Participants: participants,
		AuthorizedProposers: proposers, AuthorizedAttesters: []string{coordPub.ID()}, FreezeAuthority: coordPub.ID(),
		TallyAuthority: coordPub.ID(), ThresholdAuthorities: threshPubs, Voters: v3Voters, Evidence: inputs.evidenceSlots,
		GenesisOptions: inputs.nexOptions, MinProposals: req.MinProposals, MaxOptions: int(openParams.MaxOpts),
		ProposalCloseAt: req.ProposalCloseAt, BallotMode: ballotMode, TieBreak: tieBreak,
		MinApprovalCount: minAppCount, MinApprovalWeight: minAppW, MandatoryRoles: inputs.mandatoryRoles,
	}
	localCustody, effThreshold, bits := openParams.LocalCustody, int(openParams.EffThreshold), int(openParams.EffBits)
	delivery, err := ls.coordinateAccordOpenLocked(req, gateID, privacy, inputs.normVoters)
	ls.mu.Unlock()
	if err != nil {
		return nil, err
	}
	providerIDForGate := strings.TrimSpace(req.ProviderID)
	if !m.hasCustomProviderGate() && localCustody && providerIDForGate == "" {
		providerIDForGate = custody.ProviderIDReferenceMathBig
	}
	host, hErr := m.CustodyHost()
	if hErr != nil {
		return nil, fmt.Errorf("init custody host: %w", hErr)
	}
	scopeRef, gatePin, cErr := m.evaluateAndBeginCustodyScope(host, swarmID, gateID, privacy, localCustody, req.LocalVoterEncrypt, bits, effThreshold, len(threshPubs), providerIDForGate)
	if cErr != nil {
		return nil, fmt.Errorf("fari custody v3 accord admission: %w", cErr)
	}
	scopeCommitted := false
	defer func() {
		if !scopeCommitted {
			_ = host.RevokeAndCloseScope(scopeRef, custody.CloseReasonSetupAborted)
		}
	}()
	dkgProvider, enforceDKG := nex.HEProviderIDReferenceMathBig, false
	gateParams, gpErr := evalV3OpenParams(OpenAccordRequest{AllowProposals: true, Options: make([]AccordOptionSpec, 1), Threshold: req.Threshold, ThresholdAuthorities: req.ThresholdAuthorities, PaillierBits: req.PaillierBits, ThresholdBits: req.ThresholdBits}, thresholdEnabled, req.ThresholdEnabled, 1, req.Threshold, len(req.ThresholdAuthorities), externalPubBundle != nil, extAuthCnt, effThreshold, len(threshPubs), bits, m.hasCustomProviderGate(), host.RuntimeMode() == custody.ModeEnforce)
	if gpErr != nil {
		return nil, gpErr
	}
	if err := v3OpenParamsErr(gateParams.ErrCode, len(req.Options), req.ThresholdBits, privacy); err != nil {
		return nil, err
	}
	if gateParams.EnforceCustody {
		dkgProvider, enforceDKG = nonEmpty(providerIDForGate, gatePin.Provider.ID), true
	} else if !m.hasCustomProviderGate() {
		dkgProvider = nonEmpty(providerIDForGate, gatePin.Provider.ID)
	}
	v3Req.ProviderID, v3Req.EnforceCustody = dkgProvider, enforceDKG

	var sg *custody.SetupGuard
	if localCustody {
		if sg, err = host.NewSetupGuard(scopeRef); err != nil {
			return nil, fmt.Errorf("new fari custody setup guard: %w", err)
		}
		defer sg.Close()
	}
	v3Committed := false
	defer func() {
		if !v3Committed {
			m.wipeLocalAuthorityCustodians(swarmID, gateID)
		}
	}()
	if thresholdEnabled && externalPubBundle == nil {
		if err := setupV3ThresholdDKGCustody(sg, gatePin.Provider, dkgProvider, req.ThresholdBits, effThreshold, threshPubs, enforceDKG, actorToMember, &v3Req); err != nil {
			return nil, err
		}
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
	v3Rec, h, aErr := m.attestAndFreezeV3OnOpen(v3Mgr, sg, gatePin.Provider, swarmID, gateID, coordID, bits, thresholdEnabled, !req.AllowProposals, inputs, v3Rec)
	if aErr != nil {
		return nil, aErr
	}
	var cp *AccordRecord
	var optNames []string
	var privacyLabel string
	var proposalGuarded bool
	var wakeSeq uint64
	var wakes []accordWakeTarget
	acceptRegistry := func(detached map[string]custody.ShareCustodian) error {
		ls.mu.Lock()
		if ls.aggregate.Accords().Has(gateID) {
			ls.mu.Unlock()
			return fmt.Errorf("accord gate %q already exists", gateID)
		}
		var allowedOpts []string
		if !req.AllowProposals {
			for _, o := range v3Rec.Options {
				allowedOpts = append(allowedOpts, o.ID)
			}
		}
		planRev := nex.PlanRevision{
			GoalID: goalID, Head: ls.aggregate.NexumPlanHead(), Planner: coordPub.ID(), RequestID: sanitizeName("add-gate-" + gateID),
			Gates: []nex.AccordGate{{ID: gateID, GoalID: goalID, AccordID: v3Rec.AccordID, Purpose: purpose, AllowedOptions: allowedOpts}},
		}
		newPlanHead, gErr := stores.Goals.Apply(planRev, nex.Sign(coordID, nex.PlanSignatureDomain, planRev))
		if gErr != nil {
			ls.mu.Unlock()
			return fmt.Errorf("register AccordGate %q on GoalPlan: %w", gateID, gErr)
		}
		ls.aggregate.InstallPlanHead(newPlanHead)
		sched, _ := governance.TryAppEvalV3OpenSchedule(v3Rec.ThresholdEnabled, v3Rec.ZeroSingleHostCustody, req.AllowProposals, int64(len(inputs.evidenceSlots)), int64(len(inputs.normVoters)))
		autoResolve, now, normDomain := req.AutoResolve == nil || *req.AutoResolve, time.Now().UTC(), normalizeChannelName(req.Domain)
		head, freezeDigest := v3Rec.SpecDigest, ""
		if v3Rec.Freeze != nil && v3Rec.Freeze.CommitmentDigest != "" {
			freezeDigest, head = v3Rec.Freeze.CommitmentDigest, v3Rec.Freeze.CommitmentDigest
		}
		finalOpts := v3RecordToAccordOptionSpecs(v3Rec.Options)
		if len(finalOpts) == 0 && len(inputs.normOpts) > 0 {
			finalOpts = inputs.normOpts
		}
		rec := &AccordRecord{
			GateID: gateID, AccordID: v3Rec.AccordID, Purpose: purpose, Domain: normDomain, Privacy: privacy, BallotMode: ballotMode,
			AllowProposals: req.AllowProposals, AutoResolve: autoResolve, Voters: inputs.normVoters, SubcommitteeMembers: inputs.normSubcommittee,
			DeriveFromTasks: inputs.normDeriveTasks, RevealRationaleAuthors: req.RevealRationaleAuthors, PolicyHash: nonEmpty(strings.TrimSpace(req.policyHashOverride), v3Rec.SpecDigest),
			PromotedFromGateID: req.promotedFromGateID, PromotedFromAccordID: req.promotedFromAccordID, PromotedFromHead: req.promotedFromHead, PromotedFromOutcomeHash: req.promotedFromOutcomeHash,
			Weights: inputs.voterWeights, VoterRoles: inputs.voterRoles, MandatoryRoles: inputs.mandatoryRoles, EvidenceTasks: inputs.normEvidenceTasks, EvidenceProtocols: inputs.normEvidenceProtocols,
			AutoActuateBinding: req.AutoActuateBinding, AllowSuccessors: req.AllowSuccessors, SuccessorSpecs: inputs.normSuccessorSpecs, Options: finalOpts,
			GuardStatuses: v3GuardStatusesFromFacts(v3Rec.Options, v3Rec.AttestedEvidence), Phase: nex.AccordPhaseOpen, Head: head, Height: h,
			ProposalByHeight: uint64(sched.ProposalBy), VoteByHeight: uint64(sched.VoteBy), ResolveByHeight: uint64(sched.ResolveBy), ProtocolVersion: nex.ProtocolVersionV3,
			ConsensusMode: sched.ConsensusMode, ThresholdT: v3Rec.Threshold, ThresholdN: v3Rec.TotalAuthorities, MinProposals: req.MinProposals,
			FreezePhase: v3Rec.Phase, FreezeCommitmentDigest: freezeDigest, GatePin: custodyPinToModel(gatePin), CreatedAt: now, UpdatedAt: now,
		}
		ls.aggregate.Touch(now)
		proposalGuarded = ls.applyAccordProposalPolicyLocked(rec, req, len(finalOpts), now)
		if err := ls.aggregate.Accords().Open(rec); err != nil {
			ls.mu.Unlock()
			return err
		}
		if len(detached) > 0 {
			custodians := make(map[string]*ThresholdAuthorityCustodian, len(detached))
			for mn, sc := range detached {
				if sa, ok := sc.(*custodyShareAdapter); ok && sa.cust != nil {
					custodians[mn] = sa.cust
				}
			}
			if len(custodians) > 0 {
				m.storeLocalAuthorityCustodians(swarmID, gateID, custodians)
			}
		}
		for _, o := range finalOpts {
			optNames = append(optNames, o.ID)
		}
		privacyLabel = "v3 TwoPhase SEALED Paillier (NXOR01 CDS94)"
		if v3Rec.ThresholdEnabled {
			if v3Rec.ZeroSingleHostCustody {
				privacyLabel = fmt.Sprintf("v3 (%d,%d)-Threshold Paillier DKG (zero single-host custody)", v3Rec.Threshold, v3Rec.TotalAuthorities)
			} else {
				privacyLabel = fmt.Sprintf("v3 (%d,%d)-Threshold Paillier (split local authority shares; requires %d independent authority partials)", v3Rec.Threshold, v3Rec.TotalAuthorities, v3Rec.Threshold)
			}
		}
		openText := fmt.Sprintf("Opened %s Accord %q — options=[%s], voters=[@%s]: %s", privacyLabel, gateID, strings.Join(optNames, ", "), strings.Join(inputs.normVoters, ", @"), purpose)
		meta := map[string]string{"accord_id": shortStr(v3Rec.AccordID, 16), "privacy": string(privacy), "protocol_version": fmt.Sprintf("%d", nex.ProtocolVersionV3), "freeze_phase": string(v3Rec.Phase)}
		if v3Rec.ThresholdEnabled {
			meta["threshold"], meta["custody_mode"], meta["zero_single_host_custody"] = fmt.Sprintf("%d/%d", v3Rec.Threshold, v3Rec.TotalAuthorities), v3Rec.CustodyMode, fmt.Sprintf("%t", v3Rec.ZeroSingleHostCustody)
		}
		accordChannel := ""
		if normDomain != "" {
			accordChannel = "domain:" + normDomain
			meta["domain"], meta["channel"] = normDomain, accordChannel
		}
		if len(inputs.deferredEvidence) > 0 {
			openText += fmt.Sprintf(" (deferred evidence pending: [%s])", strings.Join(inputs.deferredEvidence, ", "))
			meta["deferred_evidence"] = strings.Join(inputs.deferredEvidence, ",")
		}
		entry := m.emitBoardLocked(ls, BoardKindCommitment, "accord_opened", RoleCoordinator, "", gateID, accordChannel, "", head, head, openText, delivery.meta(meta), inputs.normVoters...)
		_ = ls.persistAccordDirtyLocked(gateID)
		cp, wakeSeq, wakes = cloneAccord(rec), entry.Seq, ls.collectAccordWakeTargetsLocked(inputs.normVoters)
		ls.mu.Unlock()
		return nil
	}

	var shareLeases map[string]custody.ShareLeaseRef
	var tkRef custody.TallyKeyRef
	if sg != nil {
		shareLeases, tkRef, err = sg.Commit(v3Rec.AccordID, acceptRegistry)
		if err != nil {
			return nil, err
		}
	} else {
		if err := acceptRegistry(nil); err != nil {
			return nil, err
		}
		if _, bindErr := host.BindScope(scopeRef, v3Rec.AccordID); bindErr != nil {
			return nil, fmt.Errorf("bind fari custody scope: %w", bindErr)
		}
	}
	scopeCommitted, v3Committed = true, true
	m.setCustodyGateEntry(swarmID, gateID, &custodyGateEntry{scope: scopeRef, pin: gatePin, shareLeases: shareLeases, tallyKey: tkRef})
	wakeReason := formatAccordOpenWake(privacyLabel, gateID, optNames, req.AllowProposals, proposalGuarded)
	for _, wp := range wakes {
		m.waker.Schedule(swarmID, wp.name, wp.conv, wp.model, wakeSeq, wakeReason)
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
	recSnap := cloneAccord(rec)
	swarmID := ls.aggregate.SwarmID()
	recGateID := rec.GateID
	h := rec.Height
	totalEvidenceSlots := len(rec.EvidenceTasks) + len(rec.EvidenceProtocols)
	isTaskSlot := slices.Contains(rec.EvidenceTasks, tn)
	var (
		taskProtoID string
		taskHead    string
		taskOutcome nex.TaskOutcome
		hasTaskRes  bool
		ep          *EvidenceProtocolSpec
		isProtoSlot bool
	)
	if isTaskSlot {
		if tRec, exists := ls.aggregate.LookupTask(tn); exists && tRec.Result != nil {
			hasTaskRes = true
			taskProtoID = tRec.ProtocolID
			taskHead = tRec.Result.Head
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

	if _, _, gErr := m.verifyAndRecoverCustodyGate(ls, recSnap); gErr != nil {
		return false, nil, 0, "", fmt.Errorf("verify custody gate for accord attest(%q): %w", recGateID, gErr)
	}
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
		ho, hasClaim, expErr := exportTaskHandoffV3(ls.vault, stores, taskProtoID, taskHead)
		if !hasClaim {
			return false, nil, 0, "", fmt.Errorf("missing V3 claim signature for evidence task %q", tn)
		}
		if expErr != nil {
			return false, nil, 0, "", fmt.Errorf("export V3 handoff for %q: %w", tn, expErr)
		}
		payload = nex.AttestPayload{EvidenceID: slotID, HandoffV3: &ho}
		summary = fmt.Sprintf("Attested deferred verified TaskHandoffV3 %q (outcome=%s) onto Accord %q", tn, taskOutcome, recGateID)
	} else {
		slotID = ep.ID
		pBundle, pErr := stores.Protocols.ExportBundle(ep.ProtocolID)
		if pErr != nil || pBundle.Terminal.ProtocolID == "" {
			return false, nil, 0, "", fmt.Errorf("export V3 protocol bundle %s for slot %q: %v", ep.ProtocolID, ep.ID, pErr)
		}
		payload = nex.AttestPayload{EvidenceID: slotID, ProtocolV3: &pBundle}
		summary = fmt.Sprintf("Attested deferred verified ProtocolV3EvidenceBundle %q onto Accord %q", ep.ID, recGateID)
	}

	if !IsV3AccordPrivacy(recSnap.Privacy) {
		return m.attestPublicV3AccordEvidenceOffLock(ls, recSnap, stores, coordID, slotID, tn, isProtoSlot, ep, payload, summary, h, totalEvidenceSlots)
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
	m.emitBoardLocked(ls, BoardKindCommitment, "accord_evidence_attested", RoleCoordinator, tn, cur.GateID, "", "", rcpt, rcpt, summary,
		map[string]string{"attested": fmt.Sprintf("%d/%d", len(v3Rec.AttestedEvidence), totalEvidenceSlots)})
	_ = ls.persistAccordDirtyLocked(cur.GateID)
	ls.mu.Unlock()

	_, authWakes, wakeSeq, wakeReason, err := m.handleV3CompletionAfterEventOffLock(ls, gID, "automatic resolution once all ballots and deferred evidence were attested")
	if err != nil {
		return true, nil, 0, "", err
	}
	return true, authWakes, wakeSeq, wakeReason, nil
}

func (m *Manager) castV3AccordBallotLocked(ls *liveSwarm, rec *AccordRecord, caller, gateID string, req CastBallotRequest) (*AccordRecord, error) {
	propErr := checkProposalWindowBeforeVoteLocked(ls.aggregate.SwarmID(), rec)
	vID, vPub, hasVID := nex.Identity{}, nex.Public{}, false
	if propErr == nil && sanitizeName(req.VetoOptionID) == "" {
		if id, pub, ok, idErr := ls.memberVaultLocked(caller).Identity(caller); idErr == nil && ok {
			vID, vPub, hasVID = id, pub, true
		}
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
	if preCode, pcErr := governance.TryAppEvalV3BallotPrecheck(sanitizeName(req.VetoOptionID) != "", propErr != nil, hasVID, int64(len(choices)), true); pcErr != nil || preCode != 0 {
		ls.mu.Unlock()
		if pcErr != nil {
			return nil, pcErr
		}
		return nil, v3BallotPrecheckErr(preCode, propErr, rec, caller)
	}
	rationale := nonEmpty(req.Rationale, "voter ballot")
	rationaleSalt, saltErr := newSealedRationaleSalt()
	if saltErr != nil {
		ls.mu.Unlock()
		return nil, saltErr
	}
	rationaleHash := ComputeSealedRationaleHash(rationaleSalt, rationale)
	prevPartCount, prevPartWeight := countAccordParticipation(rec)
	swarmID, accordID, recSnap := ls.aggregate.SwarmID(), rec.AccordID, cloneAccord(rec)
	resolveAccordQuorumDefaults(OpenAccordRequest{Quorum: uint64(len(rec.Voters)), MinParticipationWeight: uint64(len(rec.Voters))}, len(rec.Voters), uint64(len(rec.Voters)), nex.TieBreakDeadlock)
	var totalVoterWeight uint64
	for _, vn := range rec.Voters {
		w := uint64(1)
		if rec.Weights != nil && rec.Weights[vn] > 0 {
			w = rec.Weights[vn]
		}
		totalVoterWeight += w
	}
	delivery, err := ls.coordinateLocked(&ls.mu, accordBallotCommand(caller, rec, req), req.CallerConvID, nil)
	ls.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if _, _, gErr := m.verifyAndRecoverCustodyGate(ls, recSnap); gErr != nil {
		return nil, fmt.Errorf("verify custody gate for sealed ballot(%q): %w", gateID, gErr)
	}
	v3Mgr := m.V3Accords()
	v3Pre, preErr := v3Mgr.Record(swarmID, gateID)
	if preErr != nil {
		return nil, preErr
	}
	if code, _ := governance.TryAppEvalV3BallotPrecheck(false, false, true, 1, v3Pre.Phase == nex.TwoPhaseSealedVoting); code == 5 {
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
	rec, now := cur, time.Now().UTC()
	rcpt := nex.Hash(struct{ AccordID, VoterID, RationaleHash string }{accordID, vPub.ID(), rationaleHash})
	rec.Ballots = append(rec.Ballots, AccordBallotRecord{Voter: caller, Sealed: true, Finalized: true, ReceiptHash: rcpt, Timestamp: now})
	if rec.FinalizedVoters == nil {
		rec.FinalizedVoters = make(map[string]bool)
	}
	rec.FinalizedVoters[caller], rec.Height, rec.Head, rec.UpdatedAt = true, rec.Height+1, rcpt, now
	ls.aggregate.Accords().RecordBallots(rec)
	ls.aggregate.Touch(now)
	m.emitBoardLocked(ls, BoardKindCommitment, "accord_ballot_sealed", caller, "", gateID, "", "", rcpt, rcpt,
		fmt.Sprintf("@%s cast a v3 NXOR01 CDS94 sealed ballot on Accord %q [choice hidden until tally]", caller, gateID),
		delivery.meta(map[string]string{"sealed": "true", "protocol_version": fmt.Sprintf("%d", nex.ProtocolVersionV3)}))
	_ = ls.persistAccordDirtyLocked(gateID)
	curPartCount, curPartWeight := countAccordParticipation(rec)
	preComp, pcErr := governance.TryAppEvalV3BallotCompletion(
		int64(len(rec.Voters)), int64(totalVoterWeight), int64(prevPartCount), int64(prevPartWeight),
		int64(curPartCount), int64(curPartWeight), rec.AutoResolve, v3HasPendingDeferredEvidence(rec, v3Rec), true, false, false,
	)
	if pcErr != nil {
		ls.mu.Unlock()
		return nil, pcErr
	}
	quorumJustReached, allEvidenceAttested, shouldHandleCompletion, cp := preComp.QuorumJustReached, !v3HasPendingDeferredEvidence(rec, v3Rec), preComp.ShouldHandleCompletion, cloneAccord(rec)
	var coordConv, coordModel string
	if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled {
		coordConv, coordModel = coordMem.ConversationID, coordMem.ModelEnum
	}
	seq := ls.aggregate.BoardSeq()
	ls.mu.Unlock()
	var autoErr error
	var awaitingPartials bool
	var authWakes []accordWakeTarget
	var authWakeSeq uint64
	var authWakeReason string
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
	m.maybeWakeCoordAfterV3Ballot(cp, swarmID, gateID, coordConv, coordModel, seq, totalVoterWeight, prevPartCount, prevPartWeight, curPartCount, curPartWeight, allEvidenceAttested, awaitingPartials, quorumJustReached)
	return cp, nil
}

func v3BallotPrecheckErr(code int64, propErr error, rec *AccordRecord, caller string) error {
	switch code {
	case 1:
		return fmt.Errorf("v3 %s Accords do not support blocking vetoes (vote dissent instead)", rec.Privacy)
	case 2:
		return propErr
	case 3:
		return fmt.Errorf("voter @%s identity missing", caller)
	default:
		return errors.New("ballot requires option_id or choices")
	}
}

func (m *Manager) maybeWakeCoordAfterV3Ballot(cp *AccordRecord, swarmID, gateID, coordConv, coordModel string, seq, totalVoterWeight, prevCount, prevWeight, curCount, curWeight uint64, allEvAttested, awaitingPartials, quorumJustReached bool) {
	if coordConv == "" {
		return
	}
	postComp, err := governance.TryAppEvalV3BallotCompletion(
		int64(len(cp.Voters)), int64(totalVoterWeight), int64(prevCount), int64(prevWeight), int64(curCount), int64(curWeight),
		cp.AutoResolve, !allEvAttested, cp.Phase == nex.AccordPhaseOpen, cp.Outcome != nil, awaitingPartials,
	)
	if err != nil || (!postComp.ShouldWakeCoord && (cp.AutoResolve || !quorumJustReached)) {
		return
	}
	reasons := map[string]string{
		"awaiting_partials": fmt.Sprintf("All %d voters cast ballots on threshold Accord %q; waiting for >= t authority partial decryptions", len(cp.Voters), gateID),
		"awaiting_evidence": fmt.Sprintf("All %d voters cast ballots on Accord %q; waiting for deferred evidence attestation", len(cp.Voters), gateID),
		"all_voted":         fmt.Sprintf("All %d voters cast ballots on Accord %q (ready for nex_accord_resolve)", len(cp.Voters), gateID),
	}
	if postComp.WakeMode == "resolved" && cp.Outcome != nil {
		reasons["resolved"] = fmt.Sprintf("Accord %q resolved -> %s (winner=%q)", gateID, cp.Phase, cp.Outcome.WinningOptionID)
	}
	reason := nonEmpty(reasons[postComp.WakeMode], fmt.Sprintf("Quorum reached (%d/%d voters) on Accord %q (ready for nex_accord_resolve)", curCount, len(cp.Voters), gateID))
	m.waker.Schedule(swarmID, RoleCoordinator, coordConv, coordModel, seq, reason)
}

// resolveV3AccordOffLock completes v3 single-authority or threshold Accord tallying
// and state transition off ls.mu. Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (m *Manager) resolveV3AccordOffLock(ls *liveSwarm, gateID, _ string, delivery localReceipt) error {
	gID := sanitizeName(gateID)
	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return errors.New("coordinator identity missing")
	}
	ls.mu.RLock()
	rec, exists := ls.aggregate.Accords().Lookup(gID)
	var recSnap *AccordRecord
	var swarmID, goalID, accordID, recGateID string
	var rHeight, rVoteBy, rResolveBy uint64
	if exists && rec != nil {
		recSnap = cloneAccord(rec)
		swarmID, goalID, accordID, recGateID = ls.aggregate.SwarmID(), ls.aggregate.NexumGoalID(), rec.AccordID, rec.GateID
		rHeight, rVoteBy, rResolveBy = rec.Height, rec.VoteByHeight, rec.ResolveByHeight
	}
	rg, rgErr := governance.TryAppEvalV3ResolveGate(exists && rec != nil, rec != nil && rec.Phase == nex.AccordPhaseOpen, false, false, 0, 0, int64(rHeight), int64(rVoteBy), int64(rResolveBy))
	ls.mu.RUnlock()
	if rgErr != nil {
		return rgErr
	}
	switch rg.ErrCode {
	case 1:
		return fmt.Errorf("accord %q not found", gID)
	case 2:
		return nil
	}
	resolveH := uint64(rg.ResolveHeight)
	host, _, gErr := m.verifyAndRecoverCustodyGate(ls, recSnap)
	if gErr != nil {
		return fmt.Errorf("verify custody gate for ResolveAccord(%q): %w", recGateID, gErr)
	}
	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return fmt.Errorf("acquire swarm stores for resolveV3Accord(%q): %w", gID, sErr)
	}
	defer releaseStores()
	v3Mgr := m.V3Accords()
	v3Rec, vErr := v3Mgr.Record(swarmID, recGateID)
	if vErr != nil {
		return vErr
	}
	rg2, rg2Err := governance.TryAppEvalV3ResolveGate(true, true, v3Rec.Phase == nex.TwoPhaseOpenProposals, v3Rec.ThresholdEnabled, int64(v3Rec.PartialCount), int64(v3Rec.Threshold), int64(resolveH), 0, 0)
	if rg2Err != nil {
		return rg2Err
	}
	switch rg2.ErrCode {
	case 3:
		return fmt.Errorf("cannot resolve v3 accord %q while in phase %s (close proposals first)", recGateID, v3Rec.Phase)
	case 4:
		return fmt.Errorf("%w: need %d verified authority partial decryptions on Accord %q (have %d)", nex.ErrThresholdQuorum, v3Rec.Threshold, recGateID, v3Rec.PartialCount)
	}

	scopeRef, _, tkRef, hasCustodyScope := m.getCustodyScopeAndKey(swarmID, recGateID)
	v3Rec, expBundle, baseBundle, tallies, winnerID, deadlock, finalHead, tErr := runV3TallyRelease(v3Mgr, host, hasCustodyScope, scopeRef, tkRef, v3Rec, coordPub, swarmID, recGateID, accordID, coordID)
	if tErr != nil {
		return tErr
	}

	if pErr := persistV3AccordBundleToStore(stores, expBundle, nex.TrustedSoDContextV3{}); pErr != nil {
		return fmt.Errorf("persist resolved v3 accord bundle(%q): %w", recGateID, pErr)
	}
	gateRes, recErr := stores.Coordination.RecordAccord(goalID, recGateID, expBundle, finalHead, nex.TrustedSoDContextV3{})
	if recErr != nil {
		return fmt.Errorf("CoordinationStore.RecordAccord(%q): %w", recGateID, recErr)
	}
	verifiedView, vErr := nex.VerifyV3AccordBundle(expBundle, accordID, finalHead, nex.TrustedSoDContextV3{})
	if vErr != nil {
		return fmt.Errorf("VerifyV3AccordBundle(%q): %w", recGateID, vErr)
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
	if !isHex64(gateRes.OutcomeHash) {
		gateRes.OutcomeHash = nex.Hash(outcome)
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

	extraMeta := map[string]string{"protocol_version": fmt.Sprintf("%d", nex.ProtocolVersionV3)}
	if v3Rec.ThresholdEnabled {
		extraMeta["threshold"], extraMeta["custody_mode"], extraMeta["zero_single_host_custody"] = fmt.Sprintf("%d/%d", v3Rec.Threshold, v3Rec.TotalAuthorities), v3Rec.CustodyMode, fmt.Sprintf("%t", v3Rec.ZeroSingleHostCustody)
	}
	summary, bypassedTasks, bypassCompleteWake := m.finishAccordTerminalBoardLocked(ls, rec, gateRes, finalHead, extraMeta, delivery.meta, now)
	m.recordAccordDeadlockAttentionLocked(ls, rec, gateRes, summary, now)
	_ = ls.persistAccordDirtyLocked(rec.GateID)
	needActuate := rec.Phase == nex.AccordPhaseDecided && rec.AutoActuateBinding
	var recSnapAct AccordRecord
	if needActuate {
		if cp := cloneAccord(rec); cp != nil {
			recSnapAct = *cp
		}
	}
	ls.mu.Unlock()

	var actErr error
	if needActuate {
		actErr = m.autoActuateDecidedAccordOffLock(ls, recGateID, recSnapAct, stores, expBundle, &verifiedView, finalHead, now)
	}
	// Persist-before-wipe: wipe custody keys/shares and close custody scope ONLY after bundle/state persistence.
	m.closeCustodyScope(swarmID, recGateID, custody.CloseReasonCompleted)
	if v3Rec.ThresholdEnabled {
		m.wipeLocalAuthorityCustodians(swarmID, recGateID)
	}
	if len(bypassedTasks) > 0 && m != nil {
		m.DrainWaitingPathsForSwarms([]string{ls.swarmID})
		if bypassCompleteWake != nil && m.waker != nil {
			m.waker.ScheduleEvent(*bypassCompleteWake)
		}
	}
	if actErr != nil {
		return fmt.Errorf("auto_actuate_binding on Accord %q: %w", recGateID, actErr)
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

func extThresholdVal(b *ThresholdPublicBundle) int {
	if b != nil {
		return b.Threshold
	}
	return 0
}
func extPubKeyBits(b *ThresholdPublicBundle) int {
	if b != nil && len(b.PublicKey) > 0 {
		if pkHandle, err := nex.ParseThresholdPublicKeyJSON(b.PublicKey); err == nil {
			return pkHandle.Bits()
		}
	}
	return 0
}

func runV3CustodyRelease(host *custody.Host, scopeRef *custody.ScopeRef, v3Rec *V3AccordRecord, aggDigest string, coordPub nex.Public, recGateID, accordID, opPrefix, reqTag string, freezeFn func() (any, error), releaseFn func(*custody.ScopeRef, custody.SnapshotRef, custody.BundleRef, custody.OperationContext) (*custody.PublishedTallyResult, error)) (*custody.PublishedTallyResult, error) {
	pubBRef, bErr := host.RegisterPublicBundle(scopeRef, v3Rec)
	if bErr != nil {
		return nil, fmt.Errorf("custody register bundle: %w", bErr)
	}
	snapRef, fErr := host.FreezeSnapshot(scopeRef, aggDigest, freezeFn)
	if fErr != nil {
		return nil, fmt.Errorf("custody freeze snapshot: %w", fErr)
	}
	opCtx := custody.OperationContext{
		CallerID:      coordPub.ID(),
		OperationID:   sanitizeName(opPrefix + recGateID + "-" + accordID),
		RequestDigest: nex.Hash([]string{accordID, aggDigest, reqTag}),
	}
	return releaseFn(scopeRef, snapRef, pubBRef, opCtx)
}

func v3HasPendingDeferredEvidence(rec *AccordRecord, v3Rec *V3AccordRecord) bool {
	if rec == nil || (len(rec.EvidenceTasks) == 0 && len(rec.EvidenceProtocols) == 0) {
		return false
	}
	var attested, allowUnattested, evTasks, evProtos []string
	if v3Rec != nil {
		for _, f := range v3Rec.AttestedEvidence {
			attested = append(attested, f.EvidenceID)
		}
		frozenOpts := v3Rec.Options
		if v3Rec.Freeze != nil {
			frozenOpts = v3Rec.Freeze.Options
		}
		for _, opt := range frozenOpts {
			for _, p := range append(slices.Clone(opt.Guard.AllOf), opt.Guard.AnyOf...) {
				if p.Op == nex.GuardNotAttested {
					allowUnattested = append(allowUnattested, p.EvidenceID)
				}
			}
		}
	}
	for _, tn := range rec.EvidenceTasks {
		evTasks = append(evTasks, sanitizeName(tn))
	}
	for _, ep := range rec.EvidenceProtocols {
		evProtos = append(evProtos, ep.ID)
	}
	out, err := governance.TryAppHasPendingDeferredEvidence(evTasks, evProtos, attested, allowUnattested)
	if err != nil || out.ErrCode != 0 {
		return true // fail closed
	}
	return out.Pending
}

func (m *Manager) expireV3AccordLocked(ls *liveSwarm, rec *AccordRecord) (*AccordRecord, []string, *wakeRequest) {
	now, head := time.Now().UTC(), nonEmpty(rec.Head, rec.AccordID)
	rec.Phase, rec.Height, rec.Head = nex.AccordPhaseExpired, max(rec.ResolveByHeight, rec.Height), head
	rec.Outcome = &model.AccordOutcome{Phase: nex.AccordPhaseExpired, ResolvedAtHeight: rec.Height}
	gateRes := nex.GateResolution{GoalID: ls.aggregate.NexumGoalID(), GateID: rec.GateID, AccordID: rec.AccordID, Head: head, Phase: nex.AccordPhaseExpired, OutcomeHash: nex.Hash(rec.Outcome), ResolvedAtHeight: rec.Height}
	rec.GateResolution, rec.SealedProofOK, rec.ReleasedRationales, rec.TamperedRationales = &gateRes, false, nil, 0
	rec.RationaleReleaseSuppressedReason = fmt.Sprintf("suppressed: accord phase is %s (requires decided or deadlocked)", rec.Phase)
	rec.UpdatedAt = now
	ls.aggregate.Accords().Expire(rec)
	ls.aggregate.Touch(now)
	_, bypassedTasks, bypassWake := m.finishAccordTerminalBoardLocked(ls, rec, gateRes, head, nil, nil, now)
	_ = ls.persistAccordDirtyLocked(rec.GateID)
	if m != nil {
		m.wipeLocalAuthorityCustodians(ls.aggregate.SwarmID(), rec.GateID)
	}
	return cloneAccord(rec), bypassedTasks, bypassWake
}

func v3OpenParamsErr(code int64, optCount, thresholdBits int, privacy nex.BallotPrivacy) error {
	return map[int64]error{
		1: errors.New("at least one option is required when allow_proposals is false"),
		2: fmt.Errorf("accord supports at most %d options (got %d)", maxAccordOptions, optCount),
		3: fmt.Errorf("v3 %s Accords do not support blocking vetoes (use NXOR01 dissent ballots)", privacy),
		5: fmt.Errorf("threshold_bits (%d) must be >= 3072 for TwoPhaseSealedAccord", thresholdBits),
	}[code]
}

func resolveV3ThresholdSetupLocked(ls *liveSwarm, enabled bool, bundle *ThresholdPublicBundle, authNames []string, voters []accordVoterEntry, coordPub nex.Public) ([]nex.Public, map[string]string, *ThresholdPublicBundle, bool, error) {
	if !enabled {
		return nil, nil, nil, false, nil
	}
	if bundle != nil {
		cp := bundle.Clone()
		if len(cp.Authorities) < 2 {
			return nil, nil, nil, false, fmt.Errorf("%w: ThresholdPublicBundle requires at least 2 authorities", ErrV3ThresholdBundleRequired)
		}
		pubs := make([]nex.Public, len(cp.Authorities))
		for i, ta := range cp.Authorities {
			pubs[i] = nex.Public{Signing: slices.Clone(ta.Public.Signing), Encryption: slices.Clone(ta.Public.Encryption)}
		}
		return pubs, nil, cp, false, nil
	}
	pubs, a2m, err := ls.resolveV3ThresholdAuthoritiesNamedLocked(authNames, voters, coordPub)
	return pubs, a2m, nil, true, err
}

func buildV3VotersAndParticipants(entries []accordVoterEntry, baseParts, threshPubs []nex.Public) ([]nex.TwoPhaseVoter, []string, []nex.Public) {
	parts := slices.Clone(baseParts)
	seen := make(map[string]bool, len(parts))
	for _, p := range parts {
		seen[p.ID()] = true
	}
	for _, tp := range threshPubs {
		if !seen[tp.ID()] {
			seen[tp.ID()] = true
			parts = append(parts, tp)
		}
	}
	voters, proposers := make([]nex.TwoPhaseVoter, len(entries)), make([]string, len(entries))
	for i, ve := range entries {
		id := ve.pub.ID()
		voters[i], proposers[i] = nex.TwoPhaseVoter{Actor: id, Weight: ve.weight, DomainRoles: ve.dRoles}, id
	}
	return voters, proposers, parts
}

func setupV3ThresholdDKGCustody(sg *custody.SetupGuard, provider custody.ProviderIdentity, dkgProvider string, bits, effThreshold int, threshPubs []nex.Public, enforce bool, actorToMember map[string]string, req *V3AccordOpenRequest) error {
	dkg, err := v3.NewThresholdDKGCustodyWithProvider(dkgProvider, bits, effThreshold, threshPubs, enforce)
	if err != nil {
		return fmt.Errorf("threshold Paillier DKG: %w", err)
	}
	defer dkg.WipeUndetached()
	pubBundle, err := dkg.PublicBundle()
	if err != nil {
		return fmt.Errorf("threshold public bundle: %w", err)
	}
	m2id := make(map[string]string, len(pubBundle.Authorities))
	for _, ta := range pubBundle.Authorities {
		mn, ok := actorToMember[ta.Actor]
		if !ok {
			return fmt.Errorf("threshold authority %s has no local member mapping", ta.Actor)
		}
		m2id[mn] = ta.Actor
	}
	if err := sg.AttachDealer(&custodyDealerAdapter{dkg: dkg, provider: provider, actorToPubID: m2id, authorities: pubBundle.Authorities, publicBundle: pubBundle}); err != nil {
		return fmt.Errorf("attach custody dealer: %w", err)
	}
	for _, ta := range pubBundle.Authorities {
		if _, err := sg.DetachShare(actorToMember[ta.Actor]); err != nil {
			return fmt.Errorf("detach custody share for @%s: %w", actorToMember[ta.Actor], err)
		}
	}
	dkg.WipeUndetached()
	req.ThresholdPublicBundle, req.Threshold = pubBundle, pubBundle.Threshold
	return nil
}

func (m *Manager) attestAndFreezeV3OnOpen(v3Mgr *V3AccordManager, sg *custody.SetupGuard, provider custody.ProviderIdentity, swarmID, gateID string, coordID nex.Identity, bits int, thresholdEnabled, freeze bool, inputs *resolvedAccordInputs, rec *V3AccordRecord) (*V3AccordRecord, uint64, error) {
	h := uint64(1)
	attest := func(slotID, kind string, pl nex.AttestPayload) error {
		updated, _, err := v3Mgr.AttestEvidence(swarmID, gateID, coordID, pl, h)
		if err != nil {
			return fmt.Errorf("v3 attest %s %q: %w", kind, slotID, err)
		}
		rec, h = updated, h+1
		return nil
	}
	for _, ah := range inputs.attestHandoffs {
		ho := ah.handoff
		if err := attest(ah.slotID, "evidence", nex.AttestPayload{EvidenceID: ah.slotID, HandoffV3: &ho}); err != nil {
			return nil, 0, err
		}
	}
	for _, ap := range inputs.attestProtocols {
		pb := ap.bundle
		if err := attest(ap.slotID, "protocol evidence", nex.AttestPayload{EvidenceID: ap.slotID, ProtocolV3: &pb}); err != nil {
			return nil, 0, err
		}
	}
	if freeze {
		updated, _, err := v3Mgr.FreezeProposals(swarmID, gateID, coordID, 0)
		if err != nil {
			return nil, 0, fmt.Errorf("freeze fixed genesis options on v3 accord %q: %w", gateID, err)
		}
		rec, h = updated, h+1
	}
	if !thresholdEnabled && sg != nil {
		var pPub any
		if exp, err := v3Mgr.ExportBundle(swarmID, gateID); err == nil {
			pPub = exp.Spec.PaillierPublicKey
		}
		if err := sg.AttachTallyKey(&custodyTallyKeyAdapter{swarmID: swarmID, gateID: gateID, accordID: rec.AccordID, bits: bits, provider: provider, pubKey: pPub, m: m}); err != nil {
			return nil, 0, fmt.Errorf("attach custody tally key: %w", err)
		}
	}
	return rec, h, nil
}

func releaseV3TallyBundle[T any](v3Mgr *V3AccordManager, host *custody.Host, scope *custody.ScopeRef, useHost bool, v3Rec *V3AccordRecord, agg string, coordPub nex.Public, gateID, accordID, prefix, label, directErrFmt string, swarmID string, directFn func() (*V3AccordRecord, T, error), releaseFn func(*custody.ScopeRef, custody.SnapshotRef, custody.BundleRef, custody.OperationContext) (*custody.PublishedTallyResult, error)) (*V3AccordRecord, T, error) {
	outRec := v3Rec
	var bundle T
	if useHost {
		pubRes, err := runV3CustodyRelease(host, scope, v3Rec, agg, coordPub, gateID, accordID, prefix, label, func() (any, error) { _, b, e := directFn(); return b, e }, releaseFn)
		if err != nil {
			return outRec, bundle, err
		}
		casted, ok := pubRes.Published.(T)
		if !ok {
			return outRec, bundle, fmt.Errorf("unexpected %s bundle type %T from custody host", label, pubRes.Published)
		}
		bundle = casted
	} else if r, b, err := directFn(); err != nil {
		return outRec, bundle, fmt.Errorf(directErrFmt, err)
	} else {
		outRec, bundle = r, b
	}
	if updated, uErr := v3Mgr.Record(swarmID, gateID); uErr == nil && updated != nil {
		outRec = updated
	}
	return outRec, bundle, nil
}

func runV3TallyRelease(v3Mgr *V3AccordManager, host *custody.Host, hasScope bool, scope *custody.ScopeRef, tkRef custody.TallyKeyRef, v3Rec *V3AccordRecord, coordPub nex.Public, swarmID, gateID, accordID string, coordID nex.Identity) (outRec *V3AccordRecord, expBundle nex.V3AccordExportBundle, baseBundle nex.TwoPhaseSealedAccordBundle, tallies []nex.OptionTally, winnerID string, deadlock nex.DeadlockReason, finalHead string, err error) {
	useHost := host != nil && hasScope && scope != nil
	if v3Rec.ThresholdEnabled {
		agg := nex.Hash([]any{v3Rec.SpecDigest, accordID, v3Rec.PartialCount})
		if v3Rec.Snapshot != nil && v3Rec.Snapshot.AggregateDigest != "" {
			agg = v3Rec.Snapshot.AggregateDigest
		}
		var th nex.TwoPhaseThresholdAccordBundle
		outRec, th, err = releaseV3TallyBundle(v3Mgr, host, scope, useHost, v3Rec, agg, coordPub, gateID, accordID, "combine-tally-", "threshold-tally", "finalize threshold tally: %w", swarmID,
			func() (*V3AccordRecord, nex.TwoPhaseThresholdAccordBundle, error) {
				return v3Mgr.FinalizeThresholdTally(swarmID, gateID, 0)
			},
			func(s *custody.ScopeRef, snap custody.SnapshotRef, pub custody.BundleRef, ctx custody.OperationContext) (*custody.PublishedTallyResult, error) {
				return host.CombineAndReleaseThresholdTally(s, snap, pub, RoleCoordinator, ctx)
			})
		if err != nil {
			return
		}
		expBundle, baseBundle = nex.NewV3ThresholdAccordExportBundle(th), th.Accord
		if th.ThresholdTally != nil {
			tallies, winnerID, deadlock, finalHead = th.ThresholdTally.OptionTallies, th.ThresholdTally.WinningOptionID, th.ThresholdTally.DeadlockReason, th.ThresholdTally.TallyDigest
		}
		if !isHex64(finalHead) {
			finalHead = nex.Hash(th.ThresholdTally)
		}
		return
	}
	var sb nex.TwoPhaseSealedAccordBundle
	outRec, sb, err = releaseV3TallyBundle(v3Mgr, host, scope, useHost && !tkRef.IsZero(), v3Rec, nex.Hash([]any{v3Rec.SpecDigest, accordID, v3Rec.BallotCount}), coordPub, gateID, accordID, "decrypt-tally-", "single-tally", "v3 single-authority tally: %w", swarmID,
		func() (*V3AccordRecord, nex.TwoPhaseSealedAccordBundle, error) {
			return v3Mgr.TallySingleAuthority(swarmID, gateID, coordID, 0)
		},
		func(s *custody.ScopeRef, snap custody.SnapshotRef, pub custody.BundleRef, ctx custody.OperationContext) (*custody.PublishedTallyResult, error) {
			return host.DecryptAndReleaseSingleTally(s, tkRef, snap, pub, RoleCoordinator, ctx)
		})
	if err != nil {
		return
	}
	expBundle, baseBundle = nex.NewV3TwoPhaseSealedAccordExportBundle(sb), sb
	if sb.Tally != nil {
		tallies, winnerID, deadlock = sb.Tally.OptionTallies, sb.Tally.WinningOptionID, sb.Tally.DeadlockReason
	}
	if finalHead, err = nex.TwoPhaseSealedAccordHead(sb); err != nil || !isHex64(finalHead) {
		finalHead, err = nex.Hash(sb.Tally), nil
	}
	return
}

func (m *Manager) finishAccordTerminalBoardLocked(ls *liveSwarm, rec *AccordRecord, gateRes nex.GateResolution, head string, extraMeta map[string]string, wrapMeta func(map[string]string) map[string]string, now time.Time) (string, []string, *wakeRequest) {
	unlockedTasks, blockedTasks := m.reconcileGateDependentTasksLocked(ls, rec.GateID, now)
	bypassedTasks, bypassWake := m.bypassAccordDeadBranchesLocked(ls, rec, blockedTasks, now)
	summary, meta := formatAccordResolvedCard(rec, gateRes, unlockedTasks, blockedTasks, ls.accordActorNamesLocked(rec.Voters))
	if len(bypassedTasks) > 0 {
		meta["bypassed_tasks"] = strings.Join(bypassedTasks, ",")
	}
	for k, v := range extraMeta {
		meta[k] = v
	}
	if wrapMeta != nil {
		meta = wrapMeta(meta)
	}
	m.emitBoardLocked(ls, BoardKindCommitment, "accord_resolved", RoleCoordinator, "", rec.GateID, "", "", head, head, summary, meta, rec.Voters...)
	return summary, bypassedTasks, bypassWake
}
