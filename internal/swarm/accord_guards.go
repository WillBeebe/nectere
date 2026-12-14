package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func evaluateEvidencePredicateFromView(p nex.EvidencePredicate, facts map[string]nex.VerifiedEvidenceFact) (passed bool, attestedRef bool, reason string) {
	fact, ok := facts[p.EvidenceID]
	switch p.Op {
	case nex.GuardAttested:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		return true, true, ""
	case nex.GuardNotAttested:
		if ok {
			return false, false, "evidence_already_attested"
		}
		return true, false, ""
	case nex.GuardOutcomeIn:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if slices.Contains(p.Outcomes, fact.Outcome) {
			return true, true, ""
		}
		return false, false, "outcome_mismatch"
	case nex.GuardArtifactSlot:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if !slices.Contains(p.Outcomes, fact.Outcome) {
			return false, false, "outcome_mismatch"
		}
		for _, a := range fact.Artifacts {
			if a.Slot == p.Slot && (p.Digest == "" || a.Digest == p.Digest) {
				return true, true, ""
			}
		}
		return false, false, "artifact_slot_missing"
	case nex.GuardNoWitnessDissent:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if fact.ProtocolPhase != "complete" {
			return false, false, "protocol_not_complete"
		}
		if len(fact.MissingWitnesses) > 0 {
			return false, false, "missing_witnesses"
		}
		if fact.HasWitnessDissent {
			return false, false, "witness_dissent_present"
		}
		return true, true, ""
	case nex.GuardHasWitnessDissent:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if fact.HasWitnessDissent {
			return true, true, ""
		}
		return false, false, "no_witness_dissent"
	case nex.GuardWitnessReviewed:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if slices.Contains(fact.ReviewingWitnesses, p.ActorID) {
			return true, true, ""
		}
		return false, false, "witness_did_not_review"
	case nex.GuardWitnessApproved:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if !slices.Contains(fact.ReviewingWitnesses, p.ActorID) {
			return false, false, "witness_did_not_review"
		}
		if slices.Contains(fact.DissentingWitnesses, p.ActorID) {
			return false, false, "witness_dissented"
		}
		return true, true, ""
	case nex.GuardParticipantPresent:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if slices.Contains(fact.Participants, p.ActorID) {
			return true, true, ""
		}
		return false, false, "participant_not_present"
	case nex.GuardAuthorityMatch:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if fact.AuthorityID == p.ActorID {
			return true, true, ""
		}
		return false, false, "authority_mismatch"
	case nex.GuardDispositionIn:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if fact.Disposition != "" && slices.Contains(p.Dispositions, fact.Disposition) {
			return true, true, ""
		}
		return false, false, "disposition_mismatch"
	case nex.GuardMinGeneration:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if fact.Generation >= p.MinGeneration {
			return true, true, ""
		}
		return false, false, "generation_below_minimum"
	default:
		return false, false, "evidence_not_attested"
	}
}

// evaluateOptionGuardsFromView computes deterministic OptionGuardStatus slices
// directly from an already-verified or transactional nex.AccordView without replaying events.
func evaluateOptionGuardsFromView(view nex.AccordView) []nex.OptionGuardStatus {
	if len(view.Options) == 0 {
		return nil
	}
	facts := make(map[string]nex.VerifiedEvidenceFact, len(view.Evidence))
	for _, f := range view.Evidence {
		facts[f.EvidenceID] = f
	}
	out := make([]nex.OptionGuardStatus, len(view.Options))
	for idx, ro := range view.Options {
		opt := ro.Option
		status := nex.OptionGuardStatus{
			OptionID: opt.ID,
			Passed:   true,
		}
		satisfiedSet := make(map[string]bool)
		for i, p := range opt.Guard.AllOf {
			ok, attestedRef, reason := evaluateEvidencePredicateFromView(p, facts)
			if ok {
				if attestedRef {
					satisfiedSet[p.EvidenceID] = true
				}
			} else {
				status.Passed = false
				status.FailedPredicates = append(status.FailedPredicates, nex.PredicateFailure{
					Clause:     "all_of",
					Index:      i,
					EvidenceID: p.EvidenceID,
					Op:         p.Op,
					Reason:     reason,
				})
			}
		}
		if len(opt.Guard.AnyOf) > 0 {
			anyPassed := false
			var anyFailures []nex.PredicateFailure
			for i, p := range opt.Guard.AnyOf {
				ok, attestedRef, reason := evaluateEvidencePredicateFromView(p, facts)
				if ok {
					anyPassed = true
					if attestedRef {
						satisfiedSet[p.EvidenceID] = true
					}
				} else {
					anyFailures = append(anyFailures, nex.PredicateFailure{
						Clause:     "any_of",
						Index:      i,
						EvidenceID: p.EvidenceID,
						Op:         p.Op,
						Reason:     reason,
					})
				}
			}
			if !anyPassed {
				status.Passed = false
				status.FailedPredicates = append(status.FailedPredicates, anyFailures...)
			}
		}
		if len(satisfiedSet) > 0 {
			status.SatisfiedEvidenceIDs = make([]string, 0, len(satisfiedSet))
			for id := range satisfiedSet {
				status.SatisfiedEvidenceIDs = append(status.SatisfiedEvidenceIDs, id)
			}
			slices.Sort(status.SatisfiedEvidenceIDs)
		}
		if len(status.FailedPredicates) == 0 {
			status.FailedPredicates = nil
		}
		out[idx] = status
	}
	return out
}

// EvaluateAccordBundleGuards verifies an exported AccordBundle offline via
// VerifyAccordBundleCached and evaluates OptionGuards directly from the verified AccordView.
func EvaluateAccordBundleGuards(bundle nex.AccordBundle, expectedAccordID, expectedHead string) ([]nex.OptionGuardStatus, error) {
	if expectedAccordID != "" && !isHex64(expectedAccordID) {
		return nil, nex.ErrAccordStale
	}
	if expectedHead != "" && !isHex64(expectedHead) {
		return nil, nex.ErrAccordStale
	}
	view, err := VerifyAccordBundleCached(DefaultProofCache(), bundle, expectedAccordID, expectedHead)
	if err != nil {
		return nil, err
	}
	return evaluateOptionGuardsFromView(view), nil
}

func evaluateAccordGuardsFromStore(stores *NexumStores, accordID, expectedHead string) ([]nex.OptionGuardStatus, error) {
	if stores == nil || stores.Accords == nil || accordID == "" {
		return nil, errors.New("accord store unavailable")
	}
	view, err := stores.Accords.View(accordID)
	if err != nil {
		return nil, err
	}
	if expectedHead != "" && view.Head != expectedHead {
		return nil, nex.ErrAccordStale
	}
	return evaluateOptionGuardsFromView(view), nil
}

// EvaluateAccordGuards reads the durable AccordView for gateID and evaluates OptionGuards.
func (m *Manager) EvaluateAccordGuards(swarmID, gateID string) ([]nex.OptionGuardStatus, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	gID := sanitizeName(gateID)
	if gID == "" {
		return nil, errors.New("gate_id is required")
	}
	ls.mu.RLock()
	rec, ok := ls.aggregate.Accords().Lookup(gID)
	if !ok || rec == nil {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q not found", gID)
	}
	accordID := rec.AccordID
	head := rec.Head
	ls.mu.RUnlock()

	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return nil, fmt.Errorf("acquire swarm stores for EvaluateAccordGuards(%q): %w", gID, err)
	}
	defer releaseStores()
	return evaluateAccordGuardsFromStore(stores, accordID, head)
}

// resolveEvidenceProtocolsLocked resolves declared EvidenceProtocolBundle slots on OpenAccord.
// Terminal protocols are pinned and queued for immediate attestation; active/in-flight protocols
// are declared as deferred slots with RequiredAttester=coordPub.ID(). Caller must hold ls.mu.
func (ls *liveSwarm) resolveEvidenceProtocolsLocked(
	stores *NexumStores,
	coordPub nex.Public,
	raw []EvidenceProtocolSpec,
	seen map[string]bool,
) (slots []nex.EvidenceSlot, norm []EvidenceProtocolSpec, immediate []pendingProtocolAttest, deferred []string, err error) {
	for _, ep := range raw {
		protoID := strings.ToLower(strings.TrimSpace(ep.ProtocolID))
		taskName := sanitizeName(ep.TaskName)
		if protoID == "" && taskName != "" {
			tRec, exists := ls.aggregate.LookupTask(taskName)
			if !exists || tRec == nil {
				return nil, nil, nil, nil, fmt.Errorf("evidence protocol task %q not found", ep.TaskName)
			}
			if tRec.ProtocolID == "" {
				return nil, nil, nil, nil, fmt.Errorf("evidence protocol task %q has no active or finalized protocol yet", taskName)
			}
			protoID = strings.ToLower(strings.TrimSpace(tRec.ProtocolID))
		}
		if !isHex64(protoID) {
			return nil, nil, nil, nil, fmt.Errorf("evidence protocol requires a valid 64-char hex protocol_id or claimed task_name (got id=%q protocol_id=%q task_name=%q)", ep.ID, ep.ProtocolID, ep.TaskName)
		}

		slotID := sanitizeName(ep.ID)
		if slotID == "" {
			if taskName != "" && !seen[taskName] {
				slotID = taskName
			} else if taskName != "" {
				slotID = sanitizeName("proto-" + taskName)
			} else {
				slotID = "proto-" + protoID[:12]
			}
		}
		if slotID == "" {
			return nil, nil, nil, nil, fmt.Errorf("evidence protocol slot id is empty for protocol %s", protoID)
		}
		if seen[slotID] {
			continue
		}
		seen[slotID] = true

		expectedAuth := strings.TrimSpace(ep.ExpectedAuthority)
		if expectedAuth != "" {
			resolvedAuth, authErr := ls.resolvePredicateActorIDLocked(expectedAuth)
			if authErr != nil {
				return nil, nil, nil, nil, fmt.Errorf("evidence protocol %q expected_authority: %w", slotID, authErr)
			}
			expectedAuth = resolvedAuth
		}
		expectedHead := strings.ToLower(strings.TrimSpace(ep.ExpectedHead))
		if expectedHead != "" && !isHex64(expectedHead) {
			return nil, nil, nil, nil, fmt.Errorf("evidence protocol %q expected_head must be 64-char hex (got %q)", slotID, ep.ExpectedHead)
		}

		var exported *nex.ProtocolBundle
		var terminalHead string
		if stores != nil && stores.Protocols != nil {
			if pBundle, expErr := stores.Protocols.Export(protoID); expErr == nil {
				if expectedAuth == "" {
					expectedAuth = pBundle.Spec.Initiator
				}
				if len(pBundle.Events) > 0 {
					lastHead := pBundle.Events[len(pBundle.Events)-1].ReceiptHash
					if pView, vErr := nex.VerifyProtocolBundle(pBundle, protoID, lastHead); vErr == nil &&
						(pView.Phase == "complete" || pView.Phase == "incomplete") {
						if expectedHead == "" || expectedHead == lastHead {
							pbCopy := pBundle
							exported = &pbCopy
							terminalHead = lastHead
						}
					}
				}
			}
		}
		if expectedAuth == "" {
			expectedAuth = coordPub.ID()
		}

		cleanSpec := EvidenceProtocolSpec{
			ID:                slotID,
			ProtocolID:        protoID,
			TaskName:          taskName,
			ExpectedHead:      expectedHead,
			ExpectedAuthority: expectedAuth,
		}
		if exported != nil {
			cleanSpec.ExpectedHead = terminalHead
			slots = append(slots, nex.EvidenceSlot{
				ID:                slotID,
				Kind:              nex.EvidenceProtocolBundle,
				ProtocolID:        protoID,
				ExpectedAuthority: expectedAuth,
				ExpectedHead:      terminalHead,
				RequiredAttester:  coordPub.ID(),
			})
			immediate = append(immediate, pendingProtocolAttest{slotID: slotID, bundle: *exported})
		} else {
			slots = append(slots, nex.EvidenceSlot{
				ID:                slotID,
				Kind:              nex.EvidenceProtocolBundle,
				ProtocolID:        protoID,
				ExpectedAuthority: expectedAuth,
				ExpectedHead:      expectedHead,
				RequiredAttester:  coordPub.ID(),
			})
			deferred = append(deferred, slotID)
		}
		norm = append(norm, cleanSpec)
	}
	return slots, norm, immediate, deferred, nil
}

func (ls *liveSwarm) findEvidenceProtocolSlotLocked(rec *AccordRecord, rawKey string) (*EvidenceProtocolSpec, bool) {
	if rec == nil || len(rec.EvidenceProtocols) == 0 {
		return nil, false
	}
	trimmed := strings.TrimSpace(rawKey)
	clean := sanitizeName(trimmed)
	low := strings.ToLower(trimmed)
	for i := range rec.EvidenceProtocols {
		ep := &rec.EvidenceProtocols[i]
		if (clean != "" && (ep.ID == clean || ep.TaskName == clean)) || (low != "" && strings.ToLower(ep.ProtocolID) == low) {
			return ep, true
		}
	}
	return nil, false
}

// attestProtocolBundleEvidenceOffLock attests a finalized ProtocolBundle onto an open
// Accord whose EvidenceProtocolBundle slot was declared upfront, keeping stores.Accords.Transact
// and quorum AutoResolve off ls.mu. Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (m *Manager) attestProtocolBundleEvidenceOffLock(ls *liveSwarm, gateID, slotKey string) (bool, error) {
	gID := sanitizeName(gateID)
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
	ep, found := ls.findEvidenceProtocolSlotLocked(rec, slotKey)
	accordID := rec.AccordID
	h := rec.Height
	voteByHeight := rec.VoteByHeight
	totalSlots := len(rec.EvidenceTasks) + len(rec.EvidenceProtocols)
	ls.mu.RUnlock()

	if !found {
		return false, fmt.Errorf("protocol evidence slot %q is not declared on accord %q", slotKey, gID)
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return false, fmt.Errorf("acquire swarm stores for protocol attest %q: %w", ep.ID, err)
	}
	defer releaseStores()

	pBundle, err := stores.Protocols.Export(ep.ProtocolID)
	if err != nil {
		return false, fmt.Errorf("export protocol bundle %s for slot %q: %w", ep.ProtocolID, ep.ID, err)
	}
	if len(pBundle.Events) == 0 {
		return false, fmt.Errorf("protocol %s for slot %q has no events yet", ep.ProtocolID, ep.ID)
	}
	pHead := pBundle.Events[len(pBundle.Events)-1].ReceiptHash
	pView, err := VerifyProtocolBundleCached(DefaultProofCache(), pBundle, ep.ProtocolID, pHead)
	if err != nil {
		return false, fmt.Errorf("verify protocol bundle %s for slot %q: %w", ep.ProtocolID, ep.ID, err)
	}
	if pView.Phase != "complete" && pView.Phase != "incomplete" {
		return false, fmt.Errorf("protocol %s for slot %q is not terminal yet (phase=%s)", ep.ProtocolID, ep.ID, pView.Phase)
	}

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return false, errors.New("coordinator identity missing")
	}
	if h < 1 {
		h = 1
	}
	if h >= voteByHeight {
		return false, fmt.Errorf("accord %q voting window closed; cannot attest protocol slot %q", gID, ep.ID)
	}

	accordScope := "swarm/accord/" + gID
	didApply := false
	txView, err := stores.Accords.Transact(accordID, h, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		for _, ev := range view.Evidence {
			if ev.EvidenceID == ep.ID {
				return nex.AccordCommand{}, nil, false, nil
			}
		}
		cmd := newAccordCommand(accordID, view.Head, coordPub.ID(), "coordinator", accordScope, "attest", sanitizeName("attest-proto-"+ep.ID), h)
		pbCopy := pBundle
		cmd.Attest = &nex.AttestPayload{EvidenceID: ep.ID, Protocol: &pbCopy}
		sig, sErr := nex.SignAccordCommand(coordID, cmd)
		if sErr != nil {
			return nex.AccordCommand{}, nil, false, sErr
		}
		didApply = true
		return cmd, sig, true, nil
	})
	if err != nil {
		return false, fmt.Errorf("nexum Accord attest protocol %q on %q: %w", ep.ID, gID, err)
	}
	if !didApply {
		return false, nil
	}

	guards := evaluateOptionGuardsFromView(txView)

	ls.mu.Lock()
	cur := ls.aggregate.Accords().Record(gID)
	if cur == nil {
		ls.mu.Unlock()
		return true, fmt.Errorf("accord %q disappeared during protocol attest", gID)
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
		TaskName:     ep.TaskName,
		AccordGateID: cur.GateID,
		Text:         fmt.Sprintf("Attested verified EvidenceProtocolBundle %q (protocol=%.12s, phase=%s) onto Accord %q", ep.ID, ep.ProtocolID, pView.Phase, cur.GateID),
		ReceiptHash:  txView.Head,
		Head:         txView.Head,
		Meta: map[string]string{
			"evidence_id": ep.ID,
			"kind":        string(nex.EvidenceProtocolBundle),
			"protocol_id": shortStr(ep.ProtocolID, 16),
			"phase":       pView.Phase,
			"attested":    fmt.Sprintf("%d/%d", len(txView.Evidence), totalSlots),
		},
	})
	ls.dirtySet.MarkAccord(cur.GateID)
	ls.dirtySet.MarkMeta()
	_ = ls.flushDirtyLocked()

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
		spec, specErr := loadAccordSpecFromStores(stores, accordID)
		allEvidenceReady := len(txView.Evidence) >= totalSlots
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
