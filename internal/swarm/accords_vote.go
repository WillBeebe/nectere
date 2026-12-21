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

// CastBallotRequest submits a voter's ballot (plaintext V3 public or V3 sealed)
// and/or an optional bounded evidence-cited veto (on public Accords).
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

// Only a public ballot may carry the vote itself. For every sealed mode,
// the signed request and its receipt cover the intent to vote on this gate.
// Choices, rationale, vetoes, and their commitments stay outside Fari.
func accordBallotCommand(caller string, rec *AccordRecord, req CastBallotRequest) localCommand {
	cmd := localCommand{Op: "accord_vote", From: caller, ProtocolID: rec.AccordID}
	if rec.Privacy == nex.BallotPrivacyPublic {
		req.GateID = rec.GateID
		cmd.Request = req
	} else {
		cmd.Request = struct {
			GateID  string            `json:"gate_id"`
			Privacy nex.BallotPrivacy `json:"privacy"`
		}{rec.GateID, rec.Privacy}
	}
	return cmd
}

// CastAccordBallot applies a voter's signed V3 ballot (and optional bounded veto on
// public Accords), routing sealed/threshold ballots through TwoPhaseSealedAccord
// and public ballots through PublicAccordV3, while persisting into AccordV3Store.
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
	if rec.Privacy == nex.BallotPrivacy("sealed_paillier") {
		ls.mu.Unlock()
		return nil, fmt.Errorf("%w: sealed_paillier is retired; use two_phase_sealed, threshold_paillier, or public", custody.ErrUnsupportedPrivacyMode)
	}
	if IsV3AccordPrivacy(rec.Privacy) {
		return m.castV3AccordBallotLocked(ls, rec, caller, gateID, req)
	}
	if rec.Privacy != nex.BallotPrivacyPublic {
		priv := rec.Privacy
		ls.mu.Unlock()
		return nil, fmt.Errorf("%w: unsupported privacy mode %q", custody.ErrUnsupportedPrivacyMode, priv)
	}
	if _, _, gErr := m.verifyAndRecoverCustodyGateLocked(ls, rec); gErr != nil {
		ls.mu.Unlock()
		return nil, gErr
	}

	vVault := ls.memberVaultLocked(caller)
	vID, vPub, ok, err := vVault.Identity(caller)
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

	rationale := nonEmpty(req.Rationale, "voter ballot")
	rationaleHash := nex.Hash(rationale)
	vetoReason := nonEmpty(req.VetoReason, rationale)
	vetoReasonHash := nex.Hash(vetoReason)
	now := time.Now().UTC()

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
	if rec.BallotMode == nex.BallotApproval && len(rec.Options) > 1 {
		if req.FinalizeBallot != nil {
			voterFinalized = *req.FinalizeBallot
		} else {
			voterFinalized = explicitChoicesMap
		}
	}

	accordID := rec.AccordID
	allowVeto := rec.AllowVeto
	evidenceTasks := slices.Clone(rec.EvidenceTasks)
	prevPartCount, prevPartWeight := countAccordParticipation(rec)
	ls.mu.Unlock()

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
	curSnap := cloneAccord(cur)
	ls.mu.RUnlock()
	if _, _, gErr := m.verifyAndRecoverCustodyGate(ls, curSnap); gErr != nil {
		return nil, gErr
	}
	ls.mu.RLock()
	cur, stillOK = ls.aggregate.Accords().Lookup(gateID)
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
	var coordID nex.Identity
	if cur.AllowProposals {
		var cOK bool
		var cErr error
		coordID, _, cOK, cErr = ls.vault.Identity(RoleCoordinator)
		if cErr != nil || !cOK {
			ls.mu.RUnlock()
			return nil, errors.New("coordinator identity missing")
		}
	}
	delivery, err := ls.coordinateLocked(ls.mu.RLocker(), accordBallotCommand(caller, cur, req), req.CallerConvID, nil)
	ls.mu.RUnlock()
	if err != nil {
		return nil, err
	}

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for ballot: %w", sErr)
	}
	pa, paErr := m.getOrRecoverPublicAccordV3(ls, stores, accordID)
	if paErr != nil {
		releaseStores()
		return nil, fmt.Errorf("load PublicAccordV3 for ballot: %w", paErr)
	}
	failRollback := func() {
		m.deletePublicAccordV3(ls.aggregate.SwarmID(), accordID)
		releaseStores()
	}
	pubBundle := pa.Bundle()
	pubSpec := pubBundle.Spec
	propStateDigest := pa.ProposalStateDigest()
	var autoFreeze *nex.PublicAccordV3Freeze
	if propStateDigest == "" && pubSpec.AllowProposals {
		freezeTS := time.Now().Unix()
		if freezeTS <= 0 {
			freezeTS = 1
		}
		for _, prop := range pubBundle.Proposals {
			if prop.ProposedAt > freezeTS {
				freezeTS = prop.ProposedAt
			}
		}
		fz, fErr := pa.FreezeProposals(coordID, freezeTS)
		if fErr != nil {
			failRollback()
			return nil, fmt.Errorf("auto-freeze public v3 accord proposals: %w", fErr)
		}
		autoFreeze = &fz
		pubBundle = pa.Bundle()
		pubSpec = pubBundle.Spec
		propStateDigest = pa.ProposalStateDigest()
	}

	minPartCount := pubSpec.MinParticipationCount
	if minPartCount == 0 {
		minPartCount = uint64(len(pubSpec.Voters))
	}
	minPartWeight := pubSpec.MinParticipationWeight
	quorumMetBefore := prevPartCount > 0 && prevPartCount >= minPartCount && prevPartWeight >= minPartWeight

	type appliedKind struct {
		kind     string // "public_vote" | "veto"
		optionID string
		pos      nex.BallotPosition
		evIDs    []string
	}
	var stepKinds []appliedKind
	var newHead string

	if !finalizeOnly {
		revision := uint64(1)
		mergedChoices := make(map[string]nex.BallotPosition, len(choices))
		castTS := time.Now().Unix()
		if castTS <= 0 {
			castTS = 1
		}
		if pubBundle.Freeze != nil && pubBundle.Freeze.FreezeTimestamp > castTS {
			castTS = pubBundle.Freeze.FreezeTimestamp
		}
		for _, prevB := range pubBundle.Ballots {
			if prevB.CastAt > castTS {
				castTS = prevB.CastAt
			}
			if prevB.VoterID == vPub.ID() {
				if prevB.Revision >= revision {
					revision = prevB.Revision + 1
				}
				for _, pc := range prevB.Choices {
					mergedChoices[pc.OptionID] = pc.Position
				}
			}
		}
		for k, pos := range choices {
			mergedChoices[k] = pos
		}
		for _, optID := range sortedMapKeys(choices) {
			stepKinds = append(stepKinds, appliedKind{kind: "public_vote", optionID: optID, pos: choices[optID]})
		}
		if len(mergedChoices) > 0 {
			signedBallot, bErr := nex.SignPublicAccordV3Ballot(vID, pubSpec, propStateDigest, revision, mergedChoices, rationaleHash, castTS)
			if bErr != nil {
				failRollback()
				return nil, fmt.Errorf("sign PublicAccordV3 ballot: %w", bErr)
			}
			if cErr := pa.CastBallot(signedBallot); cErr != nil {
				failRollback()
				return nil, fmt.Errorf("nexum PublicAccordV3 CastBallot: %w", cErr)
			}
		}
		if vetoOpt != "" {
			if !allowVeto || pubSpec.Veto.Mode == nex.VetoDisabled {
				failRollback()
				return nil, fmt.Errorf("vetoes are disabled on accord %q", gateID)
			}
			vetoEvIDs := sanitizeIDs(req.VetoEvidenceIDs)
			if len(vetoEvIDs) == 0 && len(evidenceTasks) > 0 && pubSpec.Veto.RequireEvidence {
				vetoEvIDs = slices.Clone(evidenceTasks)
			}
			signedVeto, vErr := nex.SignPublicAccordV3Veto(vID, pubSpec, propStateDigest, vetoOpt, vetoReasonHash, vetoEvIDs, castTS)
			if vErr != nil {
				failRollback()
				return nil, fmt.Errorf("sign PublicAccordV3 veto: %w", vErr)
			}
			if cErr := pa.CastVeto(signedVeto); cErr != nil {
				failRollback()
				return nil, fmt.Errorf("nexum PublicAccordV3 CastVeto: %w", cErr)
			}
			stepKinds = append(stepKinds, appliedKind{kind: "veto", optionID: vetoOpt, evIDs: slices.Clone(vetoEvIDs)})
		}
		pubBundle = pa.Bundle()
		expBundle := nex.NewV3PublicAccordExportBundle(pubBundle)
		if pErr := persistV3AccordBundleToStore(stores, expBundle, nex.TrustedSoDContextV3{}); pErr != nil {
			failRollback()
			return nil, fmt.Errorf("persist PublicAccordV3 ballot: %w", pErr)
		}
	}

	pubView, viewErr := nex.VerifyPublicAccordV3(pubBundle, nex.TrustedSoDContextV3{})
	releaseStores()
	if viewErr != nil {
		return nil, fmt.Errorf("verify PublicAccordV3 after ballot: %w", viewErr)
	}
	newHead = nonEmpty(pubView.Head, pubView.SpecDigest)

	ls.mu.Lock()
	rec, ok = ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if autoFreeze != nil {
		rec.Options = v3RecordToAccordOptionSpecs(autoFreeze.Options)
		rec.GuardStatuses = evaluateOptionGuardsFromBundleAndFacts(nex.NewV3PublicAccordExportBundle(pubBundle), pubView.Evidence)
		rec.FreezePhase = nex.TwoPhaseSealedVoting
		rec.FreezeCommitmentDigest = autoFreeze.CommitmentDigest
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
		v3.DefaultAccordSupport().CloseProposal(accordCacheKey(ls.aggregate.SwarmID(), rec.AccordID))
		if rec.Height < rec.ProposalByHeight {
			rec.Height = rec.ProposalByHeight
		}
		rec.UpdatedAt = now
		ls.aggregate.Accords().CloseProposals(rec)
	}

	vetoApplied := false
	for _, sk := range stepKinds {
		rcpt := newHead
		switch sk.kind {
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
				Meta:         delivery.meta(nil),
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
			if pubSpec.Veto.Mode == nex.VetoOverridable {
				vetoLabel = fmt.Sprintf("overridable VETO (override_weight=%d)", pubSpec.Veto.OverrideWeight)
			}
			_, _ = m.appendBoardLocked(ls, BoardEntry{
				Kind:         BoardKindCommitment,
				Action:       "accord_veto",
				Meta:         delivery.meta(nil),
				Author:       caller,
				AccordGateID: gateID,
				Text:         fmt.Sprintf("@%s issued %s on option %q of Accord %q: %s", caller, vetoLabel, sk.optionID, gateID, vetoReason),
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
	if newHead != "" {
		rec.Head = newHead
	}
	rec.UpdatedAt = now
	ls.aggregate.Accords().RecordBallots(rec)
	ls.aggregate.Touch(now)
	_ = ls.persistAccordDirtyLocked(gateID)

	curPartCount, curPartWeight := countAccordParticipation(rec)
	quorumMetAfter := curPartCount > 0 && curPartCount >= minPartCount && curPartWeight >= minPartWeight
	quorumJustReached := !quorumMetBefore && quorumMetAfter
	allVoted := curPartCount >= uint64(len(rec.Voters))
	allEvidenceAttested := !hasPendingPublicV3Evidence(pubSpec, pubView.Evidence, pubView.Options)
	shouldAutoResolve := allVoted && rec.AutoResolve && allEvidenceAttested && rec.Phase == nex.AccordPhaseOpen

	cp := cloneAccord(rec)
	swarmID := ls.aggregate.SwarmID()
	var coordConv, coordModel string
	if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled {
		coordConv = coordMem.ConversationID
		coordModel = coordMem.ModelEnum
	}
	seq := ls.aggregate.BoardSeq()
	castBlockingVeto := vetoApplied && pubSpec.Veto.Mode == nex.VetoBlocking
	ls.mu.Unlock()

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

func sortedMapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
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
