package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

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
	delivery, err := ls.coordinateLocked(ls.mu.RLocker(), accordBallotCommand(caller, cur, req), req.CallerConvID, nil)
	ls.mu.RUnlock()
	if err != nil {
		return nil, err
	}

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
				Meta:         delivery.meta(map[string]string{"sealed": "true"}),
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
				Meta:         delivery.meta(nil),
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
