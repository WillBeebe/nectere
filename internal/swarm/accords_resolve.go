package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ResolveAccordRequest explicitly resolves an open Accord at VoteByHeight.
type ResolveAccordRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id"`
	GateID       string `json:"gate_id"`
	Reason       string `json:"reason,omitempty"`
}

// ResolveAccord tallies (homomorphically for Paillier sealed Accords), verifies
// the AccordBundle offline, records GateResolution, and unlocks gated tasks.
func (m *Manager) ResolveAccord(req ResolveAccordRequest) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may resolve an Accord")
	}
	gateID := sanitizeName(req.GateID)

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	ls.mu.RLock()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		cp := cloneAccord(rec)
		ls.mu.RUnlock()
		return cp, nil
	}
	ls.mu.RUnlock()

	if err := m.resolveAccordOffLock(ls, gateID, nonEmpty(req.Reason, "coordinator accord resolution")); err != nil {
		return nil, err
	}
	ls.mu.RLock()
	cp := ls.aggregate.Accords().Record(gateID)
	ls.mu.RUnlock()
	return cp, nil
}

// resolveAccordOffLock completes Homomorphic/Public Accord resolution, GoalStore
// persistence, and bound actuation off ls.mu. Caller must hold accordOpLock(gateID)
// and MUST NOT hold ls.mu.
func (m *Manager) resolveAccordOffLock(ls *liveSwarm, gateID, reason string) error {
	gID := sanitizeName(gateID)
	ls.mu.RLock()
	rec, ok := ls.aggregate.Accords().Lookup(gID)
	if !ok || rec == nil {
		ls.mu.RUnlock()
		return fmt.Errorf("accord %q not found", gID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		ls.mu.RUnlock()
		return nil
	}
	if IsV3AccordPrivacy(rec.Privacy) {
		ls.mu.RUnlock()
		return m.resolveV3AccordOffLock(ls, gID, reason)
	}
	accordID := rec.AccordID
	privacy := rec.Privacy
	voteByHeight := rec.VoteByHeight
	height := rec.Height
	resolveByHeight := rec.ResolveByHeight
	goalID := ls.aggregate.NexumGoalID()
	ls.mu.RUnlock()

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return errors.New("coordinator identity missing")
	}

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return fmt.Errorf("acquire swarm stores for resolveAccord(%q): %w", gID, sErr)
	}
	defer releaseStores()

	var sealedProof *nex.SealedTallyProof
	if privacy == nex.BallotPrivacySealedPaillier {
		tallyKey, err := ls.vault.RestoreTallyKey(accordID)
		if err != nil {
			return fmt.Errorf("restore vaulted Paillier tally key: %w", err)
		}
		bundle, err := stores.Accords.Export(accordID)
		if err != nil {
			return fmt.Errorf("export sealed accord bundle: %w", err)
		}
		tallyStart := time.Now()
		proof, tallyErr := tallyKey.TallyAccord(bundle)
		if tallyErr == nil {
			telemetry.Default().Nexum.ObservePaillierTally(time.Since(tallyStart))
		}
		if tallyErr != nil {
			return fmt.Errorf("homomorphic Paillier TallyAccord: %w", tallyErr)
		}
		ls.mu.RLock()
		cur, exists := ls.aggregate.Accords().Lookup(gID)
		if !exists {
			ls.mu.RUnlock()
			return fmt.Errorf("accord %q disappeared during tally", gID)
		}
		if cur.Phase != nex.AccordPhaseOpen {
			ls.mu.RUnlock()
			return nil
		}
		voteByHeight = cur.VoteByHeight
		height = cur.Height
		resolveByHeight = cur.ResolveByHeight
		ls.mu.RUnlock()
		sealedProof = proof
	}

	resolveH := voteByHeight
	if height > resolveH {
		resolveH = height
	}
	if resolveByHeight > 0 && resolveH >= resolveByHeight {
		resolveH = resolveByHeight - 1
	}

	accordScope := "swarm/accord/" + gID
	verifiedView, err := stores.Accords.Transact(accordID, resolveH, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		cmd := newAccordCommand(accordID, view.Head, coordPub.ID(), "coordinator", accordScope, "resolve", sanitizeName("resolve-"+gID), resolveH)
		cmd.Resolve = &nex.ResolvePayload{
			ReasonHash:  nex.Hash(reason),
			SealedTally: sealedProof,
		}
		sig, err := nex.SignAccordCommand(coordID, cmd)
		if err != nil {
			return nex.AccordCommand{}, nil, false, err
		}
		return cmd, sig, true, nil
	})
	if err != nil {
		return fmt.Errorf("nexum AccordStore.Transact(resolve): %w", err)
	}
	head := verifiedView.Head

	bundle, err := stores.Accords.Export(accordID)
	if err != nil {
		return fmt.Errorf("export resolved accord bundle: %w", err)
	}

	// CoordinationStore.RecordAccord independently executes full offline VerifyAccordBundle;
	// evaluate option guards directly from Transact's verifiedView (zero duplicate bundle replay).
	gateRes, recErr := stores.Coordination.RecordAccord(goalID, gID, bundle, head)
	if recErr != nil {
		return fmt.Errorf("CoordinationStore.RecordAccord(%q): %w", gID, recErr)
	}
	evaluatedGuards := evaluateOptionGuardsFromView(verifiedView)

	ls.mu.Lock()
	rec, exists := ls.aggregate.Accords().Lookup(gID)
	if !exists {
		ls.mu.Unlock()
		return fmt.Errorf("accord %q disappeared during resolve", gID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		ls.mu.Unlock()
		return nil
	}

	now := time.Now().UTC()
	next, projectionErr := ls.aggregate.Accords().Resolve(lifecycle.AccordResolution{Expected: lifecycle.AccordVersionOf(rec), GateID: rec.GateID, AccordID: accordID, Head: head, Height: resolveH, Phase: verifiedView.Phase, Outcome: verifiedView.Outcome, Gate: gateRes, Guards: evaluatedGuards, SealedProofOK: rec.Privacy == nex.BallotPrivacySealedPaillier, Now: now})
	if projectionErr != nil {
		ls.mu.Unlock()
		return projectionErr
	}
	*rec = *next
	if rec.Privacy == nex.BallotPrivacySealedPaillier {
		ls.releaseSealedRationalesLocked(rec, verifiedView)
	}
	rec.UpdatedAt = now
	ls.aggregate.Accords().RecordRationales(rec)
	ls.aggregate.Touch(now)

	// Scan tasks with GateDeps matching rec.GateID: unlock satisfied tasks to unclaimed,
	// mark terminal gate mismatches blocked, then auto-bypass dead Accord branches with
	// signed TaskLifecycleReceipts so losing tasks do not linger as waiting_gate/blocked.
	unlockedTasks, blockedTasks := m.reconcileGateDependentTasksLocked(ls, rec.GateID, now)
	bypassedTasks, bypassCompleteWake := m.bypassAccordDeadBranchesLocked(ls, rec, blockedTasks, now)

	var (
		needActuate    bool
		hasEffects     bool
		fencedActuated bool
		actuationErr   error
		recSnapshot    AccordRecord
		actSwarmID     = ls.aggregate.SwarmID()
		actGateID      = rec.GateID
		actAccordID    = rec.AccordID
		actHead        = rec.Head
		actWinOpt      string
		actWinCommit   string
		actBinding     *nex.OptionBinding
	)
	if rec.Phase == nex.AccordPhaseDecided && rec.AutoActuateBinding {
		needActuate = true
		if cp := cloneAccord(rec); cp != nil {
			recSnapshot = *cp
		}
		if m != nil && m.effects != nil && rec.Outcome != nil && rec.Outcome.WinningBinding != nil {
			hasEffects = true
			clonedOutcome := cloneAccordOutcome(rec.Outcome)
			actWinOpt = clonedOutcome.WinningOptionID
			actWinCommit = nonEmpty(clonedOutcome.WinningCommitment, clonedOutcome.WinningBinding.Commitment())
			actBinding = clonedOutcome.WinningBinding
		}
	}
	if needActuate {
		ls.mu.Unlock()
		if hasEffects {
			var innerErr error
			_, fenceErr := m.ActuateAccordBindingFenced(context.Background(), AccordBindingActuationRequest{
				SwarmID:           actSwarmID,
				GateID:            actGateID,
				AccordID:          actAccordID,
				Head:              actHead,
				WinningOptionID:   actWinOpt,
				WinningCommitment: actWinCommit,
				Binding:           actBinding,
			}, func(fnCtx context.Context, act AccordBindingActuation) error {
				ls.mu.RLock()
				curRec := ls.aggregate.Accords().Record(actGateID)
				curSnap := recSnapshot
				if curRec != nil {
					if cp := cloneAccord(curRec); cp != nil {
						curSnap = *cp
					}
				}
				ls.mu.RUnlock()
				_, aErr := m.actuateDecidedAccordOffLock(ls, actGateID, curSnap, stores, bundle, &verifiedView, head, now)
				if aErr != nil {
					innerErr = aErr
					return fmt.Errorf("%w: %v", adapter.ErrEffectRejected, aErr)
				}
				m.effects.mu.Lock()
				defaultFn := m.effects.accordActHandler
				m.effects.mu.Unlock()
				if defaultFn != nil {
					return defaultFn(fnCtx, act)
				}
				return nil
			})
			fencedActuated = true
			if innerErr != nil {
				actuationErr = innerErr
			} else if fenceErr != nil {
				actuationErr = fenceErr
			}
		} else {
			_, actuationErr = m.actuateDecidedAccordOffLock(ls, actGateID, recSnapshot, stores, bundle, &verifiedView, head, now)
		}
		ls.mu.Lock()
		cur, exists := ls.aggregate.Accords().Lookup(gID)
		if !exists || cur == nil {
			ls.mu.Unlock()
			return fmt.Errorf("accord %q disappeared during actuation", gID)
		}
		rec = cur
	}

	// Build actor public-ID -> @member display map for rich tally/dissent rendering.
	actorNames := ls.accordActorNamesLocked(rec.Voters)

	summary, meta := formatAccordResolvedCard(rec, gateRes, unlockedTasks, blockedTasks, actorNames)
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
	m.recordAccordDeadlockAttentionLocked(ls, rec, gateRes, summary, now)
	_ = ls.persistAccordDirtyLocked(rec.GateID)

	shouldActuateOnResolve := !fencedActuated && rec.Phase == nex.AccordPhaseDecided && rec.Outcome != nil && rec.Outcome.WinningBinding != nil && m != nil
	if shouldActuateOnResolve {
		actSwarmID = ls.aggregate.SwarmID()
		actGateID = rec.GateID
		actAccordID = rec.AccordID
		actHead = rec.Head
		clonedOutcome := cloneAccordOutcome(rec.Outcome)
		actWinOpt = clonedOutcome.WinningOptionID
		actWinCommit = nonEmpty(clonedOutcome.WinningCommitment, clonedOutcome.WinningBinding.Commitment())
		actBinding = clonedOutcome.WinningBinding
	}
	ls.mu.Unlock()

	if len(bypassedTasks) > 0 && m != nil {
		m.DrainWaitingPathsForSwarms([]string{ls.swarmID})
		if bypassCompleteWake != nil && m.waker != nil {
			m.waker.ScheduleEvent(*bypassCompleteWake)
		}
	}
	if shouldActuateOnResolve {
		m.actuateResolvedAccordOnResolve(actSwarmID, actGateID, actAccordID, actHead, actWinOpt, actWinCommit, actBinding)
	}
	if actuationErr != nil {
		return fmt.Errorf("auto_actuate_binding on Accord %q: %w", actGateID, actuationErr)
	}
	return nil
}

func (ls *liveSwarm) accordActorNamesLocked(voters []string) map[string]string {
	actorNames := make(map[string]string, len(voters))
	for _, vn := range voters {
		if vPub, ok, err := ls.memberVaultLocked(vn).PublicKey(vn); err == nil && ok {
			actorNames[vPub.ID()] = "@" + vn
		}
	}
	return actorNames
}

func (m *Manager) recordAccordDeadlockAttentionLocked(ls *liveSwarm, rec *AccordRecord, gateRes nex.GateResolution, summary string, now time.Time) {
	if rec == nil || rec.Phase != nex.AccordPhaseDeadlocked || m == nil {
		return
	}
	evID := fmt.Sprintf("accord-deadlock-%s-%d", rec.GateID, ls.aggregate.BoardSeq())
	ls.aggregate.AppendAttention(AttentionEvent{
		ID:        evID,
		Timestamp: now,
		GateID:    rec.GateID,
		Kind:      "accord_deadlocked",
		Summary:   fmt.Sprintf("Accord %q deadlocked (%s)", rec.GateID, gateRes.DeadlockReason),
		Detail:    summary,
		Pending:   true,
	})

	m.notifyEscalation(EscalationEvent{
		SwarmID: ls.aggregate.SwarmID(),
		EventID: evID,
		Kind:    "accord_deadlocked",
		GateID:  rec.GateID,
		Summary: fmt.Sprintf("Accord %q deadlocked (%s)", rec.GateID, gateRes.DeadlockReason),
		Detail:  summary,
	})
}

// reconcileGateDependentTasksLocked evaluates every waiting_gate / unclaimed task that
// depends on resolvedGateID, transitioning newly satisfied tasks to unclaimed and
// terminally mismatched tasks to blocked. Caller must hold ls.mu.
func (m *Manager) reconcileGateDependentTasksLocked(ls *liveSwarm, resolvedGateID string, now time.Time) (unlocked []string, blocked []string) {
	for _, name := range ls.aggregate.TaskOrder() {
		// A lifecycle command owns its detached task until its commitment has
		// returned. Do not replace that projection or register a competing plan.
		if ls.aggregate.TaskOperationToken(name) != 0 {
			continue
		}
		task := ls.aggregate.Task(name)
		decision := ls.aggregate.Accords().EvaluateTask(task, resolvedGateID)
		if decision == lifecycle.GateUnchanged {
			continue
		}
		if decision == lifecycle.GateReady && !task.PlanRegistered {
			_ = m.tryRegisterTaskInPlanLocked(ls, task)
		}
		decision, err := ls.aggregate.ReconcileGateTask(name, resolvedGateID, now)
		if err != nil || decision == lifecycle.GateUnchanged {
			continue
		}
		ls.dirtySet.MarkTask(task.Name)
		if decision == lifecycle.GateReady {
			unlocked = append(unlocked, task.Name)
		}
		if decision == lifecycle.GateBlocked {
			blocked = append(blocked, task.Name)
		}
	}
	return unlocked, blocked
}

func formatAccordResolvedCard(
	rec *AccordRecord,
	gateRes nex.GateResolution,
	unlockedTasks, blockedTasks []string,
	actorNames map[string]string,
) (string, map[string]string) {
	var b strings.Builder
	fmt.Fprintf(&b, "Accord %q RESOLVED -> %s", rec.GateID, strings.ToUpper(string(rec.Phase)))
	if rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
		fmt.Fprintf(&b, " (winner=%q", rec.Outcome.WinningOptionID)
		if rec.SealedProofOK {
			b.WriteString(", GMR Paillier homomorphic proof verified offline")
		}
		b.WriteString(")")
	} else if rec.Outcome != nil && rec.Outcome.DeadlockReason != "" {
		fmt.Fprintf(&b, " (deadlock=%s", rec.Outcome.DeadlockReason)
		if len(rec.Outcome.TiedOptionIDs) > 0 {
			fmt.Fprintf(&b, ", tied=[%s]", strings.Join(rec.Outcome.TiedOptionIDs, ", "))
		}
		b.WriteString(")")
	}

	meta := map[string]string{
		"phase":  string(rec.Phase),
		"winner": gateRes.WinningOptionID,
		"sealed": fmt.Sprintf("%t", rec.SealedProofOK),
	}

	var guardFailures []string
	if rec.Outcome != nil && len(rec.Outcome.Tallies) > 0 {
		var tallyParts []string
		for _, tl := range rec.Outcome.Tallies {
			part := fmt.Sprintf("%s: approve=%d(w=%d) dissent=%d(w=%d) abstain=%d(w=%d)",
				tl.OptionID, tl.ApproveCount, tl.ApproveWeight, tl.DissentCount, tl.DissentWeight, tl.AbstainCount, tl.AbstainWeight)
			if !tl.GuardPassed {
				var fps []string
				for _, fp := range tl.FailedPredicates {
					fStr := fmt.Sprintf("%s[%d]:%s/%s:%s", fp.Clause, fp.Index, fp.EvidenceID, fp.Op, fp.Reason)
					fps = append(fps, fStr)
					guardFailures = append(guardFailures, tl.OptionID+":"+fStr)
				}
				part += fmt.Sprintf(" guard=FAIL(%s)", strings.Join(fps, ","))
			}
			if len(tl.MissingRoles) > 0 {
				part += fmt.Sprintf(" missing_roles=[%s]", strings.Join(tl.MissingRoles, ","))
			}
			if tl.Vetoed {
				if tl.VetoOverridden {
					part += " veto=OVERRIDDEN"
				} else if tl.VetoEffective {
					part += " veto=BLOCKING"
				}
			}
			if len(tl.DisqualificationReasons) > 0 {
				part += fmt.Sprintf(" disqualified=[%s]", strings.Join(tl.DisqualificationReasons, ","))
			}
			tallyParts = append(tallyParts, part)
		}
		fmt.Fprintf(&b, " | tallies=[%s]", strings.Join(tallyParts, "; "))
		meta["tallies"] = strings.Join(tallyParts, "; ")
	}
	if len(guardFailures) > 0 {
		meta["failed_predicates"] = strings.Join(guardFailures, "; ")
	}

	if rec.Outcome != nil && len(rec.Outcome.WinningOptionDissents) > 0 {
		var dissents []string
		for _, dv := range rec.Outcome.WinningOptionDissents {
			who := actorNames[dv.Actor]
			if who == "" {
				who = shortStr(dv.Actor, 12)
			}
			dissents = append(dissents, fmt.Sprintf("%s(w=%d)", who, dv.Weight))
		}
		fmt.Fprintf(&b, " | winning_dissents=[%s]", strings.Join(dissents, ", "))
		meta["winning_dissents"] = strings.Join(dissents, ",")
	} else if rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
		// On sealed Accords individual dissenters stay private, but homomorphic dissent counts are public.
		for _, tl := range rec.Outcome.Tallies {
			if tl.OptionID == rec.Outcome.WinningOptionID && tl.DissentCount > 0 {
				fmt.Fprintf(&b, " | winning_dissents=%d(w=%d,sealed)", tl.DissentCount, tl.DissentWeight)
				meta["winning_dissents"] = fmt.Sprintf("%d(w=%d,sealed)", tl.DissentCount, tl.DissentWeight)
				break
			}
		}
	}

	if rec.Outcome != nil && len(rec.Outcome.WinningOptionVetoes) > 0 {
		var vetoes []string
		for _, vt := range rec.Outcome.WinningOptionVetoes {
			who := actorNames[vt.Actor]
			if who == "" {
				who = shortStr(vt.Actor, 12)
			}
			vetoes = append(vetoes, who)
		}
		fmt.Fprintf(&b, " | overridden_vetoes=[%s]", strings.Join(vetoes, ", "))
		meta["overridden_vetoes"] = strings.Join(vetoes, ",")
	}

	if rec.Outcome != nil && rec.Outcome.WinningBinding != nil {
		meta["binding_kind"] = string(rec.Outcome.WinningBinding.Kind)
		if rec.Outcome.WinningCommitment != "" {
			meta["winning_commitment"] = shortStr(rec.Outcome.WinningCommitment, 16)
		}
	}
	if len(rec.ActuatedResults) > 0 {
		last := rec.ActuatedResults[len(rec.ActuatedResults)-1]
		meta["binding_actuated"] = fmt.Sprintf("%t", last.Actuated)
		if last.CreatedTaskName != "" {
			fmt.Fprintf(&b, " | actuated_task=%q", last.CreatedTaskName)
			meta["actuated_task"] = last.CreatedTaskName
		}
		if len(last.ProtocolIDs) > 0 {
			fmt.Fprintf(&b, " | actuated_protocols=%d", len(last.ProtocolIDs))
			meta["actuated_protocols"] = strings.Join(last.ProtocolIDs, ",")
		}
		if last.AppliedDisposition != "" {
			fmt.Fprintf(&b, " | actuated_disposition=%s", last.AppliedDisposition)
			meta["actuated_disposition"] = last.AppliedDisposition
		}
	}

	if len(unlockedTasks) > 0 {
		fmt.Fprintf(&b, " | unlocked_tasks=[%s]", strings.Join(unlockedTasks, ", "))
		meta["unlocked_tasks"] = strings.Join(unlockedTasks, ",")
	}
	if len(blockedTasks) > 0 {
		fmt.Fprintf(&b, " | blocked_tasks=[%s]", strings.Join(blockedTasks, ", "))
		meta["blocked_tasks"] = strings.Join(blockedTasks, ",")
	}
	if len(rec.ReleasedRationales) > 0 {
		meta["released_rationales"] = fmt.Sprintf("%d", len(rec.ReleasedRationales))
	}
	if rec.TamperedRationales > 0 {
		meta["tampered_rationales"] = fmt.Sprintf("%d", rec.TamperedRationales)
	}
	if rec.RationaleReleaseSuppressedReason != "" {
		meta["rationales_suppressed"] = rec.RationaleReleaseSuppressedReason
	}
	return b.String(), meta
}

// releaseSealedRationalesLocked verifies and releases vaulted salted rationales for a resolved
// sealed_paillier Accord ONLY when terminal phase is decided/deadlocked AND ParticipatingCount >= 2.
// Tampered records failing recomputed salted hash equality against RecordedSealedBallot.RationaleHash
// are discarded and flagged via rec.TamperedRationales. When RevealRationaleAuthors == false,
// Author, RationaleHash, and Salt are omitted and output is CSPRNG-shuffled.
func (ls *liveSwarm) releaseSealedRationalesLocked(rec *AccordRecord, view nex.AccordView) {
	partCount := uint64(len(view.SealedBallots))
	if view.Outcome != nil && view.Outcome.ParticipatingCount > partCount {
		partCount = view.Outcome.ParticipatingCount
	}
	committedByActor := make(map[string]string, len(view.SealedBallots))
	for _, sb := range view.SealedBallots {
		committedByActor[sb.Actor] = sb.RationaleHash
	}
	ls.releaseSealedRationalesFromCommitmentsLocked(rec, partCount, committedByActor)
}

func (ls *liveSwarm) releaseSealedRationalesFromCommitmentsLocked(rec *AccordRecord, partCount uint64, committedByActor map[string]string) {
	rec.ReleasedRationales = nil
	rec.TamperedRationales = 0
	rec.RationaleReleaseSuppressedReason = ""

	if rec.Phase != nex.AccordPhaseDecided && rec.Phase != nex.AccordPhaseDeadlocked {
		rec.RationaleReleaseSuppressedReason = fmt.Sprintf("suppressed: accord phase is %s (requires decided or deadlocked)", rec.Phase)
		return
	}
	if partCount < 2 {
		rec.RationaleReleaseSuppressedReason = fmt.Sprintf("suppressed: participating_count=%d < 2 (anonymity set too small)", partCount)
		return
	}

	vaulted := ls.vault.SealedRationales(rec.AccordID)
	if len(vaulted) == 0 {
		return
	}
	voters := make([]string, 0, len(vaulted))
	for voter := range vaulted {
		voters = append(voters, voter)
	}
	slices.Sort(voters)

	released := make([]ReleasedRationale, 0, len(voters))
	tampered := 0
	for _, voter := range voters {
		vr := vaulted[voter]
		vVault := ls.memberVaultLocked(voter)
		if vVault == nil {
			tampered++
			continue
		}
		vPub, ok, err := vVault.PublicKey(voter)
		if err != nil || !ok {
			tampered++
			continue
		}
		expectedHash, found := committedByActor[vPub.ID()]
		if !found || !isHex64(vr.Salt) {
			tampered++
			continue
		}
		recomputed := ComputeSealedRationaleHash(vr.Salt, vr.Plaintext)
		if recomputed != expectedHash || (vr.RationaleHash != "" && vr.RationaleHash != expectedHash) {
			tampered++
			continue
		}
		if rec.RevealRationaleAuthors {
			released = append(released, ReleasedRationale{
				Author:        voter,
				Text:          vr.Plaintext,
				RationaleHash: expectedHash,
				Salt:          vr.Salt,
				Verified:      true,
			})
		} else {
			released = append(released, ReleasedRationale{
				Text:     vr.Plaintext,
				Verified: true,
			})
		}
	}
	if !rec.RevealRationaleAuthors && len(released) > 1 {
		_ = cryptoShuffleReleasedRationales(released)
	}
	rec.ReleasedRationales = released
	rec.TamperedRationales = tampered
}

// ExpireAccord transitions an open Accord to terminal AccordPhaseExpired at ResolveByHeight
// (coordinator-only), suppressing any sealed rationale release.
func (m *Manager) ExpireAccord(req ResolveAccordRequest) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may expire an Accord")
	}
	gateID := sanitizeName(req.GateID)

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for ExpireAccord(%q): %w", gateID, sErr)
	}
	defer releaseStores()

	ls.mu.Lock()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		cp := cloneAccord(rec)
		ls.mu.Unlock()
		return cp, nil
	}
	if IsV3AccordPrivacy(rec.Privacy) {
		cp, bTasks, bWake := m.expireV3AccordLocked(ls, rec)
		ls.mu.Unlock()
		if len(bTasks) > 0 {
			m.DrainWaitingPathsForSwarms([]string{ls.swarmID})
			if bWake != nil && m.waker != nil {
				m.waker.ScheduleEvent(*bWake)
			}
		}
		return cp, nil
	}
	expireH := rec.ResolveByHeight
	if rec.Height > expireH {
		expireH = rec.Height
	}
	accordID := rec.AccordID
	goalID := ls.aggregate.NexumGoalID()
	ls.mu.Unlock()

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return nil, errors.New("coordinator identity missing")
	}
	accordScope := "swarm/accord/" + gateID
	reason := nonEmpty(req.Reason, "accord expired at resolution deadline")

	verifiedView, err := stores.Accords.Transact(accordID, expireH, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		cmd := newAccordCommand(accordID, view.Head, coordPub.ID(), "coordinator", accordScope, "expire", sanitizeName("expire-"+gateID), expireH)
		cmd.Expire = &nex.ExpirePayload{ReasonHash: nex.Hash(reason)}
		sig, err := nex.SignAccordCommand(coordID, cmd)
		if err != nil {
			return nex.AccordCommand{}, nil, false, err
		}
		return cmd, sig, true, nil
	})
	if err != nil {
		return nil, fmt.Errorf("nexum AccordStore.Transact(expire): %w", err)
	}
	head := verifiedView.Head
	bundle, err := stores.Accords.Export(accordID)
	if err != nil {
		return nil, fmt.Errorf("export expired accord bundle: %w", err)
	}

	gateRes, recErr := stores.Coordination.RecordAccord(goalID, gateID, bundle, head)
	if recErr != nil {
		return nil, fmt.Errorf("CoordinationStore.RecordAccord(%q): %w", gateID, recErr)
	}

	ls.mu.Lock()
	rec, exists := ls.aggregate.Accords().Lookup(gateID)
	if !exists {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q disappeared during expire", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		cp := cloneAccord(rec)
		ls.mu.Unlock()
		return cp, nil
	}
	now := time.Now().UTC()
	rec.Phase = verifiedView.Phase
	rec.Head = head
	rec.Height = expireH
	rec.Outcome = verifiedView.Outcome
	rec.GateResolution = &gateRes
	rec.SealedProofOK = false
	if rec.Privacy == nex.BallotPrivacySealedPaillier {
		ls.releaseSealedRationalesLocked(rec, verifiedView)
	}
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
	cp := cloneAccord(rec)
	ls.mu.Unlock()
	if len(bypassedTasks) > 0 {
		m.DrainWaitingPathsForSwarms([]string{ls.swarmID})
		if bypassWake != nil && m.waker != nil {
			m.waker.ScheduleEvent(*bypassWake)
		}
	}
	return cp, nil
}
