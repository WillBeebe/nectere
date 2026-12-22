package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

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

// ProposeAccordOption commits a signed proposal on an open V3 public or V3 Accord off ls.mu.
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
	if err := v3.ValidateProposeEligibility(gateID, rec); err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	vVault := ls.memberVaultLocked(caller)
	vID, _, ok, err := vVault.Identity(caller)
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
	if err := v3.ValidateProposalWindowOpen(ls.aggregate.SwarmID(), gateID, rec, h, v3.DefaultAccordSupport()); err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	recSnapshot := cloneAccord(rec)
	if _, _, cErr := m.verifyAndRecoverCustodyGateLocked(ls, recSnapshot); cErr != nil {
		ls.mu.Unlock()
		return nil, cErr
	}

	opt, cleanSpec, err := ls.buildAccordOptionLocked(gateID, coordPub, req.Option, uint32(len(rec.Options)+1), req.Guard, req.Binding, req.ExtraMandatoryRoles)
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	req.SwarmID, req.GateID, req.Option = ls.swarmID, gateID, cleanSpec
	delivery, err := ls.coordinateLocked(&ls.mu, localCommand{
		Op: "accord_propose", From: caller, ProtocolID: rec.AccordID, Request: req,
	}, req.CallerConvID, nil)
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	if IsV3AccordPrivacy(rec.Privacy) {
		swarmID := ls.aggregate.SwarmID()
		accordID := rec.AccordID
		ls.mu.Unlock()

		v3Rec, prop, pErr := m.V3Accords().ProposeOption(swarmID, gateID, vID, opt, 0)
		if pErr != nil {
			return nil, fmt.Errorf("nexum v3 Accord propose: %w", pErr)
		}
		if stores, _, rel, sErr := ls.residency.Acquire(); sErr == nil {
			if v3Rec.ThresholdEnabled {
				if tb, bErr := m.V3Accords().ExportThresholdBundle(swarmID, gateID); bErr == nil {
					_ = persistV3AccordBundleToStore(stores, nex.NewV3ThresholdAccordExportBundle(tb), nex.TrustedSoDContextV3{})
				}
			} else if b, bErr := m.V3Accords().ExportBundle(swarmID, gateID); bErr == nil {
				_ = persistV3AccordBundleToStore(stores, nex.NewV3TwoPhaseSealedAccordExportBundle(b), nex.TrustedSoDContextV3{})
			}
			rel()
		}
		_ = accordID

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
			Meta:         delivery.meta(nil),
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
	defer releaseStores()

	pa, pErr := m.getOrRecoverPublicAccordV3(ls, stores, accordID)
	if pErr != nil {
		return nil, fmt.Errorf("load PublicAccordV3 for propose: %w", pErr)
	}
	nowTS := time.Now().Unix()
	if nowTS <= 0 {
		nowTS = 1
	}
	for _, existingProp := range pa.Bundle().Proposals {
		if existingProp.ProposedAt > nowTS {
			nowTS = existingProp.ProposedAt
		}
	}
	prop, err := pa.ProposeOption(vID, opt, nowTS)
	if err != nil {
		return nil, fmt.Errorf("nexum PublicAccordV3 propose: %w", err)
	}
	bundle := pa.Bundle()
	expBundle := nex.NewV3PublicAccordExportBundle(bundle)
	if pErr := persistV3AccordBundleToStore(stores, expBundle, nex.TrustedSoDContextV3{}); pErr != nil {
		return nil, fmt.Errorf("persist PublicAccordV3 proposal: %w", pErr)
	}
	view, _ := nex.VerifyPublicAccordV3(bundle, nex.TrustedSoDContextV3{})
	head := nonEmpty(nex.Hash(prop), view.Head)
	guards := evaluateOptionGuardsFromBundleAndFacts(expBundle, view.Evidence)

	ls.mu.Lock()
	defer ls.mu.Unlock()
	cur, exists := ls.aggregate.Accords().Lookup(gateID)
	if !exists {
		return nil, fmt.Errorf("accord %q disappeared during propose", gateID)
	}
	now := time.Now().UTC()
	cur.Height = h + 1
	cur.Head = head
	cur.Options = append(cur.Options, cleanSpec)
	cur.GuardStatuses = guards
	cur.UpdatedAt = now
	ls.aggregate.Accords().Propose(gateID, cleanSpec, cur.FreezePhase, cur.Head, cur.Height, cur.GuardStatuses, now)
	ls.aggregate.Touch(now)
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_proposed",
		Meta:         delivery.meta(nil),
		Author:       caller,
		AccordGateID: gateID,
		Text:         fmt.Sprintf("@%s proposed option %q (%s) on Accord %q", caller, cleanSpec.ID, cleanSpec.Title, gateID),
		ReceiptHash:  head,
		Head:         head,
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
	if err := v3.ValidateCloseProposals(gateID, rec); err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	req.SwarmID, req.GateID = ls.swarmID, gateID
	delivery, err := ls.coordinateLocked(&ls.mu, localCommand{
		Op: "accord_propose", From: caller, ProtocolID: rec.AccordID,
		Request: struct {
			CloseProposalsRequest
			Close bool `json:"close_proposals"`
		}{req, true},
	}, req.CallerConvID, nil)
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	coordID, _, ok, idErr := ls.vault.Identity(RoleCoordinator)
	if idErr != nil || !ok {
		ls.mu.Unlock()
		return nil, errors.New("coordinator identity missing")
	}
	if _, _, cErr := m.verifyAndRecoverCustodyGateLocked(ls, rec); cErr != nil {
		ls.mu.Unlock()
		return nil, cErr
	}
	if IsV3AccordPrivacy(rec.Privacy) {
		swarmID := ls.aggregate.SwarmID()
		ls.mu.Unlock()
		v3Rec, freeze, fErr := m.V3Accords().FreezeProposals(swarmID, gateID, coordID, 0)
		if fErr == nil {
			if stores, _, rel, sErr := ls.residency.Acquire(); sErr == nil {
				if v3Rec.ThresholdEnabled {
					if tb, bErr := m.V3Accords().ExportThresholdBundle(swarmID, gateID); bErr == nil {
						_ = persistV3AccordBundleToStore(stores, nex.NewV3ThresholdAccordExportBundle(tb), nex.TrustedSoDContextV3{})
					}
				} else if b, bErr := m.V3Accords().ExportBundle(swarmID, gateID); bErr == nil {
					_ = persistV3AccordBundleToStore(stores, nex.NewV3TwoPhaseSealedAccordExportBundle(b), nex.TrustedSoDContextV3{})
				}
				rel()
			}
		}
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
	} else {
		accordID := rec.AccordID
		ls.mu.Unlock()
		stores, _, rel, sErr := ls.residency.Acquire()
		if sErr != nil {
			return nil, fmt.Errorf("acquire swarm stores for freeze proposals: %w", sErr)
		}
		pa, pErr := m.getOrRecoverPublicAccordV3(ls, stores, accordID)
		if pErr != nil {
			rel()
			return nil, pErr
		}
		freezeTS := time.Now().Unix()
		if freezeTS <= 0 {
			freezeTS = 1
		}
		for _, prop := range pa.Bundle().Proposals {
			if prop.ProposedAt > freezeTS {
				freezeTS = prop.ProposedAt
			}
		}
		freeze, fErr := pa.FreezeProposals(coordID, freezeTS)
		if fErr != nil {
			rel()
			return nil, fmt.Errorf("freeze public v3 accord proposals: %w", fErr)
		}
		expBundle := nex.NewV3PublicAccordExportBundle(pa.Bundle())
		_ = persistV3AccordBundleToStore(stores, expBundle, nex.TrustedSoDContextV3{})
		view, _ := nex.VerifyPublicAccordV3(pa.Bundle(), nex.TrustedSoDContextV3{})
		guards := evaluateOptionGuardsFromBundleAndFacts(expBundle, view.Evidence)
		rel()

		ls.mu.Lock()
		cur, exists := ls.aggregate.Accords().Lookup(gateID)
		if !exists {
			ls.mu.Unlock()
			return nil, fmt.Errorf("accord %q not found", gateID)
		}
		rec = cur
		rec.Options = v3RecordToAccordOptionSpecs(freeze.Options)
		rec.GuardStatuses = guards
		rec.FreezePhase = nex.TwoPhaseSealedVoting
		rec.FreezeCommitmentDigest = freeze.CommitmentDigest
		rec.Head = nonEmpty(freeze.CommitmentDigest, view.Head)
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
	v3.DefaultAccordSupport().CloseProposal(accordCacheKey(ls.aggregate.SwarmID(), rec.AccordID))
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
		Meta:         delivery.meta(nil),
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

func checkProposalWindowBeforeVoteLocked(swarmID string, rec *AccordRecord) error {
	return v3.ValidateProposalWindowBeforeVote(swarmID, rec, v3.DefaultAccordSupport(), time.Now().UTC())
}
