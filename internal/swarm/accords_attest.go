package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// AttestAccordEvidence attests a finalized upstream TaskHandoff onto an open Accord
// whose EvidenceSlot was declared upfront with RequiredAttester (deferred attestation).
// Runs heavy verification, AccordStore.Transact, and AutoResolve off ls.mu under a per-accord lock.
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
	isV3 := IsV3AccordPrivacy(rec.Privacy)
	phase := rec.Phase
	accordID := rec.AccordID
	isTaskSlot := slices.Contains(rec.EvidenceTasks, tn)
	protoEp, isProto := ls.findEvidenceProtocolSlotLocked(rec, taskName)
	cpInitial := cloneAccord(rec)
	ls.mu.RUnlock()

	if isV3 {
		targetSlot := tn
		if isProto {
			targetSlot = protoEp.ID
		}
		if phase != nex.AccordPhaseOpen {
			if v3Rec, vErr := m.V3Accords().Record(ls.swarmID, gID); vErr == nil {
				for _, ev := range v3Rec.AttestedEvidence {
					if ev.EvidenceID == targetSlot || ev.EvidenceID == tn {
						return cpInitial, nil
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

	if phase != nex.AccordPhaseOpen && (isTaskSlot || isProto) {
		if stores, _, releaseStores, sErr := ls.residency.Acquire(); sErr == nil {
			view, vErr := stores.Accords.View(accordID)
			releaseStores()
			if vErr == nil {
				targetSlot := tn
				if isProto {
					targetSlot = protoEp.ID
				}
				for _, ev := range view.Evidence {
					if ev.EvidenceID == targetSlot || ev.EvidenceID == tn {
						return cpInitial, nil
					}
				}
			}
		}
	}

	var applied bool
	if isTaskSlot {
		applied, err = m.attestAccordEvidenceOffLock(ls, gID, tn)
	} else if isProto {
		applied, err = m.attestProtocolBundleEvidenceOffLock(ls, gID, taskName)
	} else {
		applied, err = m.attestAccordEvidenceOffLock(ls, gID, tn)
	}
	if applied {
		ls.mu.Lock()
		_ = ls.persistAccordDirtyLocked(gID)
		ls.mu.Unlock()
	}
	if err != nil {
		return nil, err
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

// attestDeferredAccordsForTaskLocked scans open Accords for any deferred EvidenceSlot
// matching taskName, then releases ls.mu so AccordStore.Transact and optional quorum
// AutoResolve execute under per-accord mutexes without stalling unrelated swarm ops.
// Caller MUST hold ls.mu on entry; ls.mu is held on return.
func (m *Manager) attestDeferredAccordsForTaskLocked(ls *liveSwarm, taskName string) ([]string, error) {
	tn := sanitizeName(taskName)
	if tn == "" || !ls.aggregate.Accords().HasOpen() {
		return nil, nil
	}
	tRec := ls.aggregate.Task(tn)
	taskProtoID := ""
	if tRec != nil {
		taskProtoID = strings.ToLower(strings.TrimSpace(tRec.ProtocolID))
	}
	type deferredSlot struct {
		slotKey string
		isTask  bool
	}
	type deferredGate struct {
		gateID string
		isV3   bool
		slots  []deferredSlot
	}
	var targets []deferredGate
	for _, gid := range ls.aggregate.Accords().Order() {
		rec := ls.aggregate.Accords().Record(gid)
		if rec == nil || rec.Phase != nex.AccordPhaseOpen {
			continue
		}
		var slots []deferredSlot
		if slices.Contains(rec.EvidenceTasks, tn) {
			slots = append(slots, deferredSlot{slotKey: tn, isTask: true})
		}
		for _, ep := range rec.EvidenceProtocols {
			if ep.TaskName == tn || (taskProtoID != "" && strings.ToLower(ep.ProtocolID) == taskProtoID) {
				slots = append(slots, deferredSlot{slotKey: ep.ID, isTask: false})
			}
		}
		if len(slots) > 0 {
			targets = append(targets, deferredGate{
				gateID: rec.GateID,
				isV3:   IsV3AccordPrivacy(rec.Privacy),
				slots:  slots,
			})
		}
	}
	if len(targets) == 0 {
		return nil, nil
	}

	ls.mu.Unlock()
	defer ls.mu.Lock()

	var attestedGates []string
	var firstErr error
	for _, tg := range targets {
		releaseOperation, operationErr := m.lockAccordOperation(ls, tg.gateID)
		if operationErr != nil {
			return attestedGates, operationErr
		}
		gateAttested := false
		for _, sl := range tg.slots {
			ls.mu.RLock()
			cur := ls.aggregate.Accords().Record(tg.gateID)
			isOpen := cur != nil && cur.Phase == nex.AccordPhaseOpen
			ls.mu.RUnlock()
			if !isOpen {
				break
			}
			var (
				applied bool
				err     error
			)
			if tg.isV3 {
				var wakes []accordWakeTarget
				var wakeSeq uint64
				var wakeReason string
				applied, wakes, wakeSeq, wakeReason, err = m.attestV3AccordEvidenceOffLock(ls, tg.gateID, sl.slotKey)
				if len(wakes) > 0 && m != nil {
					swarmID := ls.swarmID
					waker := m.waker
					go func() {
						for _, wp := range wakes {
							waker.Schedule(swarmID, wp.name, wp.conv, wp.model, wakeSeq, wakeReason)
						}
					}()
				}
			} else if sl.isTask {
				applied, err = m.attestAccordEvidenceOffLock(ls, tg.gateID, sl.slotKey)
			} else {
				applied, err = m.attestProtocolBundleEvidenceOffLock(ls, tg.gateID, sl.slotKey)
			}
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
			} else if applied {
				gateAttested = true
			}
		}
		if gateAttested {
			ls.mu.Lock()
			_ = ls.persistAccordDirtyLocked(tg.gateID)
			ls.mu.Unlock()
			attestedGates = append(attestedGates, tg.gateID)
		}
		releaseOperation()
	}
	return attestedGates, firstErr
}

// attestAccordEvidenceOffLock attests a single finalized task onto an open Accord via
// AccordStore.Transact completely off ls.mu, then updates state & runs AutoResolve off ls.mu.
// Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (m *Manager) attestAccordEvidenceOffLock(ls *liveSwarm, gateID, taskName string) (bool, error) {
	gID := sanitizeName(gateID)
	tn := sanitizeName(taskName)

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
	if !slices.Contains(rec.EvidenceTasks, tn) {
		ls.mu.RUnlock()
		return false, fmt.Errorf("task %q is not a declared evidence slot on accord %q", tn, rec.GateID)
	}
	tRec, exists := ls.aggregate.LookupTask(tn)
	if !exists || tRec.Result == nil {
		ls.mu.RUnlock()
		return false, fmt.Errorf("evidence task %q is not finalized yet", tn)
	}
	protoID := tRec.ProtocolID
	tOutcome := tRec.Outcome
	accordID := rec.AccordID
	h := rec.Height
	voteByHeight := rec.VoteByHeight
	totalEvidenceSlots := len(rec.EvidenceTasks) + len(rec.EvidenceProtocols)
	ls.mu.RUnlock()

	claimReq, claimSig, ok := ls.vault.Claim(protoID)
	if !ok {
		return false, fmt.Errorf("missing claim signature for evidence task %q", tn)
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return false, fmt.Errorf("acquire swarm stores for attest %q: %w", tn, err)
	}
	defer releaseStores()

	ho, err := stores.Coordination.ExportHandoff(claimReq, claimSig)
	if err != nil {
		return false, fmt.Errorf("export handoff for %q: %w", tn, err)
	}
	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return false, errors.New("coordinator identity missing")
	}

	if h < 1 {
		h = 1
	}
	if h >= voteByHeight {
		return false, fmt.Errorf("accord %q voting window closed; cannot attest %q", gID, tn)
	}

	accordScope := "swarm/accord/" + gID
	didApply := false
	txView, err := stores.Accords.Transact(accordID, h, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		for _, ev := range view.Evidence {
			if ev.EvidenceID == tn {
				return nex.AccordCommand{}, nil, false, nil
			}
		}
		cmd := newAccordCommand(accordID, view.Head, coordPub.ID(), "coordinator", accordScope, "attest", sanitizeName("attest-"+tn), h)
		hoCopy := ho
		cmd.Attest = &nex.AttestPayload{EvidenceID: tn, Handoff: &hoCopy}
		sig, err := nex.SignAccordCommand(coordID, cmd)
		if err != nil {
			return nex.AccordCommand{}, nil, false, err
		}
		didApply = true
		return cmd, sig, true, nil
	})
	if err != nil {
		return false, fmt.Errorf("nexum Accord attest %q on %q: %w", tn, gID, err)
	}
	if !didApply {
		return false, nil
	}

	guards := evaluateOptionGuardsFromView(txView)

	ls.mu.Lock()
	cur := ls.aggregate.Accords().Record(gID)
	if cur == nil {
		ls.mu.Unlock()
		return true, fmt.Errorf("accord %q disappeared during attest", gID)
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
		TaskName:     tn,
		AccordGateID: cur.GateID,
		Text:         fmt.Sprintf("Attested deferred verified TaskHandoff %q (outcome=%s) onto Accord %q", tn, tOutcome, cur.GateID),
		ReceiptHash:  txView.Head,
		Head:         txView.Head,
		Meta: map[string]string{
			"task_name": tn,
			"outcome":   string(tOutcome),
			"attested":  fmt.Sprintf("%d/%d", len(txView.Evidence), totalEvidenceSlots),
		},
	})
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
		spec, specErr := loadAccordSpecOffLock(ls.swarmID, stores, accordID)
		allEvidenceReady := len(txView.Evidence) >= totalEvidenceSlots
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
