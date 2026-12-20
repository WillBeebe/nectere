package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// AttestAccordEvidence attests a finalized upstream TaskHandoffV3 or ProtocolV3EvidenceBundle
// onto an open Accord whose EvidenceSlot was declared upfront with RequiredAttester.
// Runs verification, store updates, and AutoResolve off ls.mu under a per-accord lock.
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

	releaseOperation, operationErr := m.lockAccordOperation(ls, gID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	ls.mu.RLock()
	rec, ok := ls.aggregate.Accords().Lookup(gID)
	if !ok {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q not found", gID)
	}
	isV3Sealed := IsV3AccordPrivacy(rec.Privacy)
	phase := rec.Phase
	accordID := rec.AccordID
	isTaskSlot := slices.Contains(rec.EvidenceTasks, tn)
	protoEp, isProto := ls.findEvidenceProtocolSlotLocked(rec, taskName)
	cpInitial := cloneAccord(rec)
	ls.mu.RUnlock()

	targetSlot := tn
	if isProto {
		targetSlot = protoEp.ID
	}
	if phase != nex.AccordPhaseOpen && (isTaskSlot || isProto) {
		if isV3Sealed {
			if v3Rec, vErr := m.V3Accords().Record(ls.swarmID, gID); vErr == nil {
				for _, ev := range v3Rec.AttestedEvidence {
					if ev.EvidenceID == targetSlot || ev.EvidenceID == tn {
						return cpInitial, nil
					}
				}
			}
		} else if stores, _, releaseStores, sErr := ls.residency.Acquire(); sErr == nil {
			bundle, bErr := stores.Accords.ExportBundle(accordID)
			releaseStores()
			if bErr == nil {
				if view, vErr := VerifyV3AccordBundleCached(DefaultProofCache(), bundle, accordID, "", nex.TrustedSoDContextV3{}); vErr == nil {
					for _, ev := range view.Evidence {
						if ev.EvidenceID == targetSlot || ev.EvidenceID == tn {
							return cpInitial, nil
						}
					}
				}
			}
		}
	}

	applied, wakes, wakeSeq, wakeReason, aErr := m.attestV3AccordEvidenceOffLock(ls, gID, taskName)
	if applied {
		ls.mu.Lock()
		_ = ls.persistAccordDirtyLocked(gID)
		ls.mu.Unlock()
	}
	if aErr != nil {
		return nil, aErr
	}
	for _, wp := range wakes {
		m.waker.Schedule(ls.swarmID, wp.name, wp.conv, wp.model, wakeSeq, wakeReason)
	}
	ls.mu.RLock()
	cur := ls.aggregate.Accords().Record(gID)
	if cur == nil {
		ls.mu.RUnlock()
		return cpInitial, nil
	}
	cp := cloneAccord(cur)
	ls.mu.RUnlock()
	return cp, nil
}

// attestTaskEvidenceIfDeferred is invoked when a task reaches a terminal settled
// state to unlock any open Accords waiting on its TaskHandoffV3 (or EvidenceProtocolV3)
// evidence slot and trigger AutoResolve if satisfied.
func (m *Manager) attestTaskEvidenceIfDeferred(ls *liveSwarm, taskName string) {
	if ls == nil || !ls.aggregate.Hydrated() {
		return
	}
	tn := sanitizeName(taskName)
	if tn == "" {
		return
	}
	type pendingTarget struct {
		gateID   string
		protoID  string
		isProto  bool
		taskSlot string
	}
	var targets []pendingTarget
	ls.mu.RLock()
	tRec, hasTask := ls.aggregate.LookupTask(tn)
	for _, gateID := range ls.aggregate.Accords().Order() {
		ac := ls.aggregate.Accords().Record(gateID)
		if ac == nil || ac.Phase != nex.AccordPhaseOpen {
			continue
		}
		if slices.Contains(ac.EvidenceTasks, tn) {
			targets = append(targets, pendingTarget{gateID: ac.GateID, taskSlot: tn})
			continue
		}
		if hasTask && tRec != nil && tRec.ProtocolID != "" && len(ac.EvidenceProtocols) > 0 {
			for _, ep := range ac.EvidenceProtocols {
				if ep.TaskName == tn || (ep.ProtocolID != "" && strings.EqualFold(ep.ProtocolID, tRec.ProtocolID)) {
					targets = append(targets, pendingTarget{gateID: ac.GateID, protoID: ep.ID, isProto: true, taskSlot: tn})
					break
				}
			}
		}
	}
	ls.mu.RUnlock()

	for _, target := range targets {
		releaseOp, opErr := m.lockAccordOperation(ls, target.gateID)
		if opErr != nil {
			continue
		}
		slotKey := target.taskSlot
		if target.isProto {
			slotKey = target.protoID
		}
		applied, authWakes, authSeq, authReason, attestErr := m.attestV3AccordEvidenceOffLock(ls, target.gateID, slotKey)
		if applied {
			ls.mu.Lock()
			_ = ls.persistAccordDirtyLocked(target.gateID)
			ls.mu.Unlock()
		}
		releaseOp()
		if attestErr == nil {
			for _, wp := range authWakes {
				m.waker.Schedule(ls.swarmID, wp.name, wp.conv, wp.model, authSeq, authReason)
			}
		}
	}
}

func (m *Manager) attestTaskHandoffEvidenceOffLock(ls *liveSwarm, gateID, taskName string) (bool, error) {
	applied, authWakes, authSeq, authReason, err := m.attestV3AccordEvidenceOffLock(ls, gateID, taskName)
	for _, wp := range authWakes {
		m.waker.Schedule(ls.swarmID, wp.name, wp.conv, wp.model, authSeq, authReason)
	}
	return applied, err
}

func (m *Manager) attestV3AccordEvidenceSlotOffLock(ls *liveSwarm, gateID, slotKey string) (bool, error) {
	applied, authWakes, authSeq, authReason, err := m.attestV3AccordEvidenceOffLock(ls, gateID, slotKey)
	for _, wp := range authWakes {
		m.waker.Schedule(ls.swarmID, wp.name, wp.conv, wp.model, authSeq, authReason)
	}
	return applied, err
}

// attestPublicV3AccordEvidenceOffLock attests deferred TaskHandoffV3 or ProtocolV3EvidenceBundle
// onto an open PublicAccordV3, persists to AccordV3Store, updates guards, and auto-resolves if satisfied.
// Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (m *Manager) attestPublicV3AccordEvidenceOffLock(
	ls *liveSwarm,
	rec *AccordRecord,
	stores *NexumStores,
	coordID nex.Identity,
	slotID string,
	taskName string,
	isProtoSlot bool,
	ep *EvidenceProtocolSpec,
	payload nex.AttestPayload,
	summary string,
	h uint64,
	totalEvidenceSlots int,
) (bool, []accordWakeTarget, uint64, string, error) {
	gID := sanitizeName(rec.GateID)
	accordID := rec.AccordID
	pa, err := m.getOrRecoverPublicAccordV3(ls, stores, accordID)
	if err != nil {
		return false, nil, 0, "", err
	}
	if h < 1 {
		h = 1
	}
	for _, existing := range pa.Bundle().Attests {
		if existing.Payload.EvidenceID == slotID {
			return false, nil, 0, "", nil
		}
		if existing.Height >= h {
			h = existing.Height + 1
		}
	}
	fact, err := pa.AttestEvidence(coordID, payload, h)
	if err != nil {
		return false, nil, 0, "", fmt.Errorf("nexum PublicAccordV3 attest %q on %q: %w", slotID, rec.GateID, err)
	}
	pubBundle := pa.Bundle()
	expBundle := nex.NewV3PublicAccordExportBundle(pubBundle)
	if pErr := persistV3AccordBundleToStore(stores, expBundle, nex.TrustedSoDContextV3{}); pErr != nil {
		return false, nil, 0, "", pErr
	}
	view, vErr := nex.VerifyPublicAccordV3(pubBundle, nex.TrustedSoDContextV3{})
	if vErr != nil {
		return false, nil, 0, "", vErr
	}
	guards := evaluateOptionGuardsFromBundleAndFacts(expBundle, view.Evidence)
	head := nonEmpty(view.Head, nex.Hash(fact))
	now := time.Now().UTC()

	ls.mu.Lock()
	cur, exists := ls.aggregate.Accords().Lookup(gID)
	if !exists || cur == nil {
		ls.mu.Unlock()
		return true, nil, 0, "", fmt.Errorf("accord %q disappeared during attest", gID)
	}
	cur.Head = head
	if cur.Height < h+1 {
		cur.Height = h + 1
	}
	cur.UpdatedAt = now
	cur.GuardStatuses = guards
	ls.aggregate.Accords().RecordEvidence(gID, cur.Head, cur.Height, cur.GuardStatuses, now)
	ls.aggregate.Touch(now)
	meta := map[string]string{
		"attested": fmt.Sprintf("%d/%d", len(view.Evidence), totalEvidenceSlots),
	}
	if isProtoSlot && ep != nil {
		meta["evidence_id"] = ep.ID
		meta["kind"] = string(nex.EvidenceProtocolV3)
		meta["protocol_id"] = shortStr(ep.ProtocolID, 16)
	} else {
		meta["task_name"] = taskName
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_evidence_attested",
		Author:       RoleCoordinator,
		TaskName:     taskName,
		AccordGateID: cur.GateID,
		Text:         summary,
		ReceiptHash:  head,
		Head:         head,
		Meta:         meta,
	})
	_ = ls.persistAccordDirtyLocked(cur.GateID)
	shouldAutoResolve := false
	if cur.AutoResolve && cur.Phase == nex.AccordPhaseOpen && !view.ProposalsOpen {
		votedActors := make(map[string]bool, len(cur.Ballots))
		for _, b := range cur.Ballots {
			votedActors[b.Voter] = true
		}
		if len(votedActors) >= len(cur.Voters) && !hasPendingPublicV3Evidence(pubBundle.Spec, view.Evidence, view.Options) {
			shouldAutoResolve = true
		}
	}
	ls.mu.Unlock()

	if shouldAutoResolve {
		if rErr := m.resolveAccordOffLock(ls, cur.GateID, "automatic resolution once all ballots and deferred evidence were attested"); rErr != nil {
			return true, nil, 0, "", rErr
		}
	}
	return true, nil, 0, "", nil
}

func hasPendingPublicV3Evidence(spec nex.PublicAccordV3Spec, evidence []nex.VerifiedEvidenceFact, opts []nex.AccordOption) bool {
	if len(spec.Evidence) == 0 {
		return false
	}
	attested := make(map[string]bool, len(evidence))
	for _, ev := range evidence {
		attested[ev.EvidenceID] = true
	}
	allowUnattested := make(map[string]bool)
	for _, opt := range opts {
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
	for _, slot := range spec.Evidence {
		if !attested[slot.ID] && !allowUnattested[slot.ID] {
			return true
		}
	}
	return false
}
