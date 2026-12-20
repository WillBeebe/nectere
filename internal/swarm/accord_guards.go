package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"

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

// evaluateOptionGuardsFromOptionsAndFacts computes deterministic OptionGuardStatus
// slices directly from options and native V3 VerifiedEvidenceFacts without replaying bundles.
func evaluateOptionGuardsFromOptionsAndFacts(opts []nex.AccordOption, evidence []nex.VerifiedEvidenceFact) []nex.OptionGuardStatus {
	if len(opts) == 0 {
		return nil
	}
	facts := make(map[string]nex.VerifiedEvidenceFact, len(evidence))
	for _, f := range evidence {
		facts[f.EvidenceID] = f
	}
	out := make([]nex.OptionGuardStatus, len(opts))
	for idx, opt := range opts {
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

// EvaluateAccordBundleGuards verifies an exported V3AccordExportBundle offline via
// VerifyV3AccordBundleCached and evaluates OptionGuards across all native V3 modes.
func EvaluateAccordBundleGuards(bundle nex.V3AccordExportBundle, expectedAccordID, expectedHead string) ([]nex.OptionGuardStatus, error) {
	if expectedAccordID != "" && !isHex64(expectedAccordID) {
		return nil, nex.ErrAccordStale
	}
	if expectedHead != "" && !isHex64(expectedHead) {
		return nil, nex.ErrAccordStale
	}
	res, err := VerifyV3AccordBundleCached(DefaultProofCache(), bundle, expectedAccordID, expectedHead, nex.TrustedSoDContextV3{})
	if err != nil {
		return nil, err
	}
	return evaluateOptionGuardsFromBundleAndFacts(bundle, res.Evidence), nil
}

func evaluateOptionGuardsFromBundleAndFacts(bundle nex.V3AccordExportBundle, evidence []nex.VerifiedEvidenceFact) []nex.OptionGuardStatus {
	var opts []nex.AccordOption
	switch bundle.WireKind {
	case nex.WireKindAccordPublicV3:
		if bundle.Public != nil {
			if bundle.Public.Freeze != nil && len(bundle.Public.Freeze.Options) > 0 {
				opts = bundle.Public.Freeze.Options
			} else {
				opts = slices.Clone(bundle.Public.Spec.GenesisOptions)
				for _, p := range bundle.Public.Proposals {
					opts = append(opts, p.Option)
				}
			}
		}
	case nex.WireKindAccordTwoPhaseSealedV3:
		if bundle.TwoPhaseSealed != nil {
			if bundle.TwoPhaseSealed.Freeze != nil && len(bundle.TwoPhaseSealed.Freeze.Options) > 0 {
				opts = bundle.TwoPhaseSealed.Freeze.Options
			} else {
				opts = slices.Clone(bundle.TwoPhaseSealed.Spec.GenesisOptions)
				for _, p := range bundle.TwoPhaseSealed.Proposals {
					opts = append(opts, p.Option)
				}
			}
		}
	case nex.WireKindAccordThresholdV3:
		if bundle.Threshold != nil {
			if bundle.Threshold.Accord.Freeze != nil && len(bundle.Threshold.Accord.Freeze.Options) > 0 {
				opts = bundle.Threshold.Accord.Freeze.Options
			} else {
				opts = slices.Clone(bundle.Threshold.Accord.Spec.GenesisOptions)
				for _, p := range bundle.Threshold.Accord.Proposals {
					opts = append(opts, p.Option)
				}
			}
		}
	}
	return evaluateOptionGuardsFromOptionsAndFacts(opts, evidence)
}

func evaluateAccordGuardsFromStore(stores *NexumStores, accordID, expectedHead string) ([]nex.OptionGuardStatus, error) {
	if stores == nil || stores.Accords == nil || accordID == "" {
		return nil, errors.New("accord store unavailable")
	}
	bundle, err := stores.Accords.ExportBundle(accordID)
	if err != nil {
		return nil, err
	}
	return EvaluateAccordBundleGuards(bundle, accordID, expectedHead)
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

		var exported *nex.ProtocolV3EvidenceBundle
		var terminalHead string
		if stores != nil && stores.Protocols != nil {
			if pBundle, expErr := stores.Protocols.ExportBundle(protoID); expErr == nil {
				if expectedAuth == "" {
					expectedAuth = pBundle.Authority.ID()
				}
				lastHead := pBundle.Terminal.TranscriptDigest
				if idx, idxErr := stores.Protocols.View(protoID); idxErr == nil && idx.TerminalHead != "" {
					lastHead = idx.TerminalHead
				}
				pins := nex.ProtocolV3EvidencePins{
					ExpectedProtocolID: protoID,
					ExpectedAuthority:  expectedAuth,
					ExpectedHead:       expectedHead,
					SoDContext:         nex.TrustedSoDContextV3{RequireCausalSoD: pBundle.Terminal.RequireCausalSoD},
				}
				if pFact, vErr := nex.VerifyProtocolV3EvidenceBundle(pBundle, pins); vErr == nil &&
					(pFact.ProtocolPhase == "complete" || pFact.ProtocolPhase == "incomplete" || pFact.ProtocolPhase == "terminal") {
					pbCopy := pBundle
					exported = &pbCopy
					terminalHead = pFact.ProtocolHead
					if terminalHead == "" {
						terminalHead = lastHead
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
				Kind:              nex.EvidenceProtocolV3,
				ProtocolID:        protoID,
				ExpectedAuthority: expectedAuth,
				ExpectedHead:      terminalHead,
				RequireCausalSoD:  exported.Terminal.RequireCausalSoD,
				RequiredAttester:  coordPub.ID(),
			})
			immediate = append(immediate, pendingProtocolAttest{slotID: slotID, bundle: *exported})
		} else {
			slots = append(slots, nex.EvidenceSlot{
				ID:                slotID,
				Kind:              nex.EvidenceProtocolV3,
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

// attestProtocolBundleEvidenceOffLock attests a finalized native V3 ProtocolV3EvidenceBundle
// onto an open Accord whose EvidenceProtocolV3 slot was declared upfront, keeping stores off ls.mu.
// Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (m *Manager) attestProtocolBundleEvidenceOffLock(ls *liveSwarm, gateID, slotKey string) (bool, error) {
	return m.attestV3AccordEvidenceSlotOffLock(ls, gateID, slotKey)
}
