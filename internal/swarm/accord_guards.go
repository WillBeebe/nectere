package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
)

func guardBoundedStrings[T ~string](xs []T, target string, maxItems, maxBytes int) (out []string, targetClamped string) {
	exactFits := len(xs) <= maxItems && len(target) <= maxBytes && utf8.ValidString(target)
	if exactFits {
		for _, x := range xs {
			if len(x) > maxBytes || !utf8.ValidString(string(x)) {
				exactFits = false
				break
			}
		}
	}
	if exactFits {
		out = make([]string, len(xs))
		for i, x := range xs {
			out[i] = string(x)
		}
		return out, target
	}
	for _, x := range xs {
		if string(x) == target {
			return []string{"match"}, "match"
		}
	}
	return nil, "miss"
}

// evaluateOptionGuardsFromOptionsAndFacts computes deterministic OptionGuardStatus
// slices via Fari 5 AppEvalGuardPredicate without panicking on large/arbitrary inputs.
func evaluateOptionGuardsFromOptionsAndFacts(opts []nex.AccordOption, evidence []nex.VerifiedEvidenceFact) []nex.OptionGuardStatus {
	if len(opts) == 0 {
		return nil
	}
	factByID := make(map[string]nex.VerifiedEvidenceFact, len(evidence))
	for _, f := range evidence {
		factByID[f.EvidenceID] = f
	}
	evalOne := func(p nex.EvidencePredicate) F5PredEvalOut {
		f, found := factByID[p.EvidenceID]
		in := F5GuardPredEvalIn{
			Op:            swarmClampUTF8(string(p.Op), 64),
			MinGeneration: p.MinGeneration,
			FactFound:     found,
		}
		if found {
			in.ProtocolPhase = swarmClampUTF8(f.ProtocolPhase, 32)
			in.HasMissingWitnesses = len(f.MissingWitnesses) > 0
			in.HasWitnessDissent = f.HasWitnessDissent
			in.Generation = f.Generation
			in.Outcomes, in.Outcome = guardBoundedStrings(p.Outcomes, string(f.Outcome), 64, 64)
			if f.Disposition != "" {
				in.Dispositions, in.Disposition = guardBoundedStrings(p.Dispositions, string(f.Disposition), 64, 64)
			}
			switch string(p.Op) {
			case "witness_reviewed", "witness_approved":
				in.ReviewingWitnesses, in.ActorId = guardBoundedStrings(f.ReviewingWitnesses, p.ActorID, 256, 128)
				if string(p.Op) == "witness_approved" {
					var da string
					in.DissentingWitnesses, da = guardBoundedStrings(f.DissentingWitnesses, p.ActorID, 256, 128)
					if da != in.ActorId {
						if slices.Contains(f.DissentingWitnesses, p.ActorID) {
							in.DissentingWitnesses = []string{in.ActorId}
						} else {
							in.DissentingWitnesses = nil
						}
					}
				}
			case "participant_present":
				in.Participants, in.ActorId = guardBoundedStrings(f.Participants, p.ActorID, 256, 128)
			case "authority_match":
				if len(f.AuthorityID) <= 128 && len(p.ActorID) <= 128 && utf8.ValidString(f.AuthorityID) && utf8.ValidString(p.ActorID) {
					in.AuthorityId, in.ActorId = f.AuthorityID, p.ActorID
				} else if f.AuthorityID == p.ActorID {
					in.AuthorityId, in.ActorId = "match", "match"
				} else {
					in.AuthorityId, in.ActorId = "a", "b"
				}
			case "artifact_slot":
				fits := len(f.Artifacts) <= 256 && len(p.Slot) <= 64 && len(p.Digest) <= 128 && utf8.ValidString(p.Slot) && utf8.ValidString(p.Digest)
				if fits {
					for _, a := range f.Artifacts {
						if len(a.Slot) > 64 || len(a.Digest) > 128 || !utf8.ValidString(a.Slot) || !utf8.ValidString(a.Digest) {
							fits = false
							break
						}
					}
				}
				if fits {
					in.Slot, in.Digest = p.Slot, p.Digest
					in.Artifacts = make([]F5EvidenceArtifactIn, len(f.Artifacts))
					for j, a := range f.Artifacts {
						in.Artifacts[j] = F5EvidenceArtifactIn{Slot: a.Slot, Digest: a.Digest}
					}
				} else {
					in.Slot = "slot"
					for _, a := range f.Artifacts {
						if a.Slot == p.Slot && (p.Digest == "" || a.Digest == p.Digest) {
							in.Artifacts = []F5EvidenceArtifactIn{{Slot: "slot"}}
							break
						}
					}
				}
			}
		}
		res, err := TryAppEvalGuardPredicate(in)
		if err != nil {
			return F5PredEvalOut{Reason: "evidence_not_attested"}
		}
		return res
	}
	out := make([]nex.OptionGuardStatus, len(opts))
	for i, opt := range opts {
		allOK := true
		satSet := make(map[string]struct{})
		var fails []nex.PredicateFailure
		for j, p := range opt.Guard.AllOf {
			ev := evalOne(p)
			if ev.Passed && ev.SatisfiesEvidence {
				satSet[p.EvidenceID] = struct{}{}
			}
			if !ev.Passed {
				allOK = false
				fails = append(fails, nex.PredicateFailure{Clause: "all_of", Index: j, EvidenceID: p.EvidenceID, Op: p.Op, Reason: ev.Reason})
			}
		}
		anyOK := len(opt.Guard.AnyOf) == 0
		var anyFails []nex.PredicateFailure
		for j, p := range opt.Guard.AnyOf {
			ev := evalOne(p)
			if ev.Passed && ev.SatisfiesEvidence {
				satSet[p.EvidenceID] = struct{}{}
			}
			if ev.Passed {
				anyOK = true
			} else {
				anyFails = append(anyFails, nex.PredicateFailure{Clause: "any_of", Index: j, EvidenceID: p.EvidenceID, Op: p.Op, Reason: ev.Reason})
			}
		}
		if len(opt.Guard.AnyOf) > 0 && !anyOK {
			fails = append(fails, anyFails...)
		}
		var sat []string
		if len(satSet) > 0 {
			sat = make([]string, 0, len(satSet))
			for id := range satSet {
				sat = append(sat, id)
			}
			slices.Sort(sat)
		}
		out[i] = nex.OptionGuardStatus{OptionID: opt.ID, Passed: allOK && anyOK, SatisfiedEvidenceIDs: sat, FailedPredicates: fails}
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
