package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/custody"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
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
	req.SwarmID, req.GateID = ls.swarmID, gateID
	req.Reason = nonEmpty(req.Reason, "coordinator accord resolution")
	delivery, err := ls.coordinateLocked(ls.mu.RLocker(), localCommand{
		Op: "accord_resolve", From: caller, ProtocolID: rec.AccordID, Request: req,
	}, req.CallerConvID, nil)
	ls.mu.RUnlock()
	if err != nil {
		return nil, err
	}

	if err := m.resolveAccordWithReceiptOffLock(ls, gateID, req.Reason, delivery); err != nil {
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
	// Automatic resolution has no new caller to authorize.
	return m.resolveAccordWithReceiptOffLock(ls, gateID, reason, localReceipt{})
}

func (m *Manager) resolveAccordWithReceiptOffLock(ls *liveSwarm, gateID, reason string, delivery localReceipt) error {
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
		return m.resolveV3AccordOffLock(ls, gID, reason, delivery)
	}
	if rec.Privacy == nex.BallotPrivacy("sealed_paillier") {
		ls.mu.RUnlock()
		return fmt.Errorf("%w: sealed_paillier is retired; use two_phase_sealed or threshold_paillier", custody.ErrUnsupportedPrivacyMode)
	}
	recSnap := cloneAccord(rec)
	accordID := rec.AccordID
	voteByHeight := rec.VoteByHeight
	height := rec.Height
	resolveByHeight := rec.ResolveByHeight
	goalID := ls.aggregate.NexumGoalID()
	ls.mu.RUnlock()

	if _, _, cErr := m.verifyAndRecoverCustodyGate(ls, recSnap); cErr != nil {
		return fmt.Errorf("verify custody gate for ResolveAccord(%q): %w", gID, cErr)
	}

	coordID, _, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return errors.New("coordinator identity missing")
	}

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return fmt.Errorf("acquire swarm stores for resolveAccord(%q): %w", gID, sErr)
	}
	defer releaseStores()

	pa, paErr := m.getOrRecoverPublicAccordV3(ls, stores, accordID)
	if paErr != nil {
		return fmt.Errorf("load PublicAccordV3 for resolveAccord(%q): %w", gID, paErr)
	}
	curB := pa.Bundle()
	resolveTS := time.Now().Unix()
	if resolveTS < 1 {
		resolveTS = 1
	}
	if curB.Freeze != nil && curB.Freeze.FreezeTimestamp > resolveTS {
		resolveTS = curB.Freeze.FreezeTimestamp
	}
	for _, b := range curB.Ballots {
		if b.CastAt > resolveTS {
			resolveTS = b.CastAt
		}
	}
	for _, vt := range curB.Vetoes {
		if vt.VetoedAt > resolveTS {
			resolveTS = vt.VetoedAt
		}
	}
	if curB.Spec.ResolveByAt > 0 && resolveTS >= curB.Spec.ResolveByAt {
		return fmt.Errorf("public accord %q exceeded resolve_by_at deadline (%d >= %d)", gID, resolveTS, curB.Spec.ResolveByAt)
	}

	resolveH := voteByHeight
	if height > resolveH {
		resolveH = height
	}
	if resolveByHeight > 0 && resolveH >= resolveByHeight {
		resolveH = resolveByHeight - 1
	}

	pubOut, err := pa.Resolve(coordID, nex.Hash(reason), resolveTS)
	if err != nil {
		return fmt.Errorf("nexum PublicAccordV3 Resolve(%q): %w", gID, err)
	}
	head := nonEmpty(pubOut.Head, pubOut.OutcomeHash)
	bundle := nex.NewV3PublicAccordExportBundle(pa.Bundle())
	if pErr := persistV3AccordBundleToStore(stores, bundle, nex.TrustedSoDContextV3{}); pErr != nil {
		return fmt.Errorf("persist resolved accord bundle(%q): %w", gID, pErr)
	}

	gateRes, recErr := stores.Coordination.RecordAccord(goalID, gID, bundle, head, nex.TrustedSoDContextV3{})
	if recErr != nil {
		return fmt.Errorf("CoordinationStore.RecordAccord(%q): %w", gID, recErr)
	}
	verifiedView, vErr := nex.VerifyV3AccordBundle(bundle, accordID, head, nex.TrustedSoDContextV3{})
	if vErr != nil {
		return fmt.Errorf("VerifyV3AccordBundle(%q): %w", gID, vErr)
	}
	evaluatedGuards := evaluateOptionGuardsFromBundleAndFacts(bundle, verifiedView.Evidence)
	outcome := publicV3OutcomeToModel(&pubOut, resolveH)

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
	next, projectionErr := ls.aggregate.Accords().Resolve(lifecycle.AccordResolution{Expected: lifecycle.AccordVersionOf(rec), GateID: rec.GateID, AccordID: accordID, Head: head, Height: resolveH, Phase: pubOut.Phase, Outcome: outcome, Gate: gateRes, Guards: evaluatedGuards, SealedProofOK: false, OutcomeHashStyle: lifecycle.ProjectedV3OutcomeHash, Now: now})
	if projectionErr != nil {
		ls.mu.Unlock()
		return projectionErr
	}
	*rec = *next
	rec.UpdatedAt = now
	ls.aggregate.Accords().RecordRationales(rec)
	ls.aggregate.Touch(now)

	// Scan tasks with GateDeps matching rec.GateID: unlock satisfied tasks to unclaimed,
	// mark terminal gate mismatches blocked, then auto-bypass dead Accord branches with
	// signed TaskLifecycleReceipts so losing tasks do not linger as waiting_gate/blocked.
	unlockedTasks, blockedTasks, reanchorErr := m.reconcileGateDependentTasksWithErrLocked(ls, rec.GateID, now)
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
	// Engine deadlock FallbackWinner does NOT execute AutoActuateBinding:
	// fenced effect actuation and authorizeAccordBindingFromView fail closed unless
	// the signed Accord outcome itself reached AccordPhaseDecided with an intact
	// WinningBinding, and fallback metadata never rewrites signed tallies or Outcomes.
	// Dependent gate tasks still unlock via FallbackWinner metadata, while explicit
	// side-effect bindings stay coordinator-managed.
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
	if reanchorErr != nil {
		meta["fallback_reanchor_error"] = reanchorErr.Error()
		summary += " | fallback_reanchor_error=" + reanchorErr.Error()
	}
	resolvedEntry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_resolved",
		Author:       RoleCoordinator,
		Mentions:     rec.Voters,
		AccordGateID: rec.GateID,
		Text:         summary,
		ReceiptHash:  head,
		Head:         head,
		Meta:         delivery.meta(meta),
	})
	deadlockCoordWake := m.recordAccordDeadlockLocked(ls, rec, gateRes, summary, resolvedEntry.Seq, reanchorErr, now)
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
	if deadlockCoordWake != nil && m != nil && m.waker != nil {
		m.waker.ScheduleEvent(*deadlockCoordWake)
	}
	if shouldActuateOnResolve {
		m.actuateResolvedAccordOnResolve(actSwarmID, actGateID, actAccordID, actHead, actWinOpt, actWinCommit, actBinding)
	}
	if m != nil {
		m.closeCustodyScope(actSwarmID, gID, custody.CloseReasonCompleted)
		m.deletePublicAccordV3(actSwarmID, accordID)
	}
	if actuationErr != nil {
		return fmt.Errorf("auto_actuate_binding on Accord %q: %w", actGateID, actuationErr)
	}
	if reanchorErr != nil {
		return fmt.Errorf("re-anchor fallback tasks on Accord %q: %w", actGateID, reanchorErr)
	}
	return nil
}

// autoActuateDecidedAccordOffLock executes fenced effect actuation and V3 successor
// protocol creation for an already-persisted decided Accord when AutoActuateBinding is enabled.
// Caller MUST NOT hold ls.mu.
func (m *Manager) autoActuateDecidedAccordOffLock(
	ls *liveSwarm,
	gateID string,
	recSnapshot AccordRecord,
	stores *NexumStores,
	bundle nex.V3AccordExportBundle,
	preVerified *nex.V3AccordVerifiedResult,
	head string,
	now time.Time,
) error {
	if m != nil && m.effects != nil && recSnapshot.Outcome != nil && recSnapshot.Outcome.WinningBinding != nil {
		clonedOutcome := cloneAccordOutcome(recSnapshot.Outcome)
		winOpt := clonedOutcome.WinningOptionID
		winCommit := nonEmpty(clonedOutcome.WinningCommitment, clonedOutcome.WinningBinding.Commitment())
		var innerErr error
		_, fenceErr := m.ActuateAccordBindingFenced(context.Background(), AccordBindingActuationRequest{
			SwarmID:           ls.aggregate.SwarmID(),
			GateID:            recSnapshot.GateID,
			AccordID:          recSnapshot.AccordID,
			Head:              nonEmpty(recSnapshot.Head, head),
			WinningOptionID:   winOpt,
			WinningCommitment: winCommit,
			Binding:           clonedOutcome.WinningBinding,
		}, func(fnCtx context.Context, act AccordBindingActuation) error {
			ls.mu.RLock()
			curRec := ls.aggregate.Accords().Record(gateID)
			curSnap := recSnapshot
			if curRec != nil {
				if cp := cloneAccord(curRec); cp != nil {
					curSnap = *cp
				}
			}
			ls.mu.RUnlock()
			if _, aErr := m.actuateDecidedAccordOffLock(ls, gateID, curSnap, stores, bundle, preVerified, head, now); aErr != nil {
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
		if innerErr != nil {
			return innerErr
		}
		return fenceErr
	}
	_, err := m.actuateDecidedAccordOffLock(ls, gateID, recSnapshot, stores, bundle, preVerified, head, now)
	return err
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
	if wk := m.recordAccordDeadlockLocked(ls, rec, gateRes, summary, ls.aggregate.BoardSeq(), nil, now); wk != nil && m.waker != nil {
		w := *wk
		_ = m.launchAsync(func() { m.waker.ScheduleEvent(w) })
	}
}

func (m *Manager) buildCoordinatorWakeLocked(ls *liveSwarm, seq uint64, reason, actionPrompt string) *wakeRequest {
	if ls == nil || m == nil {
		return nil
	}
	if seq == 0 {
		seq = ls.aggregate.BoardSeq()
	}
	coordMem := ls.aggregate.Member(RoleCoordinator)
	if coordMem == nil || coordMem.State == MemberStateKilled {
		return nil
	}
	if coordMem.ConversationID == "" && (m.waker == nil || !m.waker.extSet.Load()) {
		return nil
	}
	return &wakeRequest{
		swarmID:      ls.aggregate.SwarmID(),
		memberName:   RoleCoordinator,
		convID:       coordMem.ConversationID,
		modelEnum:    coordMem.ModelEnum,
		seq:          seq,
		reason:       reason,
		actionPrompt: actionPrompt,
		urgent:       true,
		commitment:   true,
	}
}

func (m *Manager) recordAccordDeadlockLocked(ls *liveSwarm, rec *AccordRecord, gateRes nex.GateResolution, summary string, seqHint uint64, reanchorErr error, now time.Time) *wakeRequest {
	if rec == nil || rec.Phase != nex.AccordPhaseDeadlocked || m == nil {
		return nil
	}
	evID := fmt.Sprintf("accord-deadlock-%s-%d", rec.GateID, ls.aggregate.BoardSeq())
	attSummary := fmt.Sprintf("Accord %q deadlocked (%s)", rec.GateID, gateRes.DeadlockReason)
	if rec.FallbackWinner != "" {
		attSummary = fmt.Sprintf("Accord %q deadlocked (%s); engine non-tally fallback=%q", rec.GateID, gateRes.DeadlockReason, rec.FallbackWinner)
	}
	// Fail-fast policy: never create a blocking Pending=true attention item or external
	// user escalation on Accord deadlock; record an informational history entry only.
	ls.aggregate.AppendAttention(AttentionEvent{
		ID:        evID,
		Timestamp: now,
		GateID:    rec.GateID,
		Kind:      "accord_deadlocked",
		Summary:   attSummary,
		Detail:    summary,
		Pending:   false,
	})

	if rec.FallbackWinner != "" {
		auditMeta := map[string]string{
			"phase":                     string(rec.Phase),
			"deadlock_reason":           string(gateRes.DeadlockReason),
			"fallback_winner":           rec.FallbackWinner,
			"fallback_reason":           rec.FallbackReason,
			"engine_fallback_non_tally": "true",
			"silent":                    "true",
		}
		auditText := fmt.Sprintf(
			"[engine non-tally fallback] Accord %q remained cryptographically %s (%s); selected fallback winner %q (%s). Dependent gate tasks unlocked without rewriting signed tallies.",
			rec.GateID, rec.Phase, gateRes.DeadlockReason, rec.FallbackWinner, rec.FallbackReason,
		)
		if rec.AutoActuateBinding {
			auditMeta["auto_actuate_binding"] = "skipped_deadlocked_fallback"
			auditText += " AutoActuateBinding skipped because signed Accord phase is deadlocked rather than decided."
		}
		if reanchorErr != nil {
			auditMeta["fallback_reanchor_error"] = reanchorErr.Error()
			auditText += " Fallback GoalStore re-anchor incomplete: " + reanchorErr.Error()
		}
		fbEntry, _ := m.appendBoardLocked(ls, BoardEntry{
			Kind:         BoardKindSystem,
			Action:       "accord_deadlock_fallback",
			Author:       RoleCoordinator,
			AccordGateID: rec.GateID,
			Channel:      DefaultChannelContracts,
			Intent:       BoardIntentFYI,
			Text:         auditText,
			ReceiptHash:  rec.Head,
			Head:         rec.Head,
			Meta:         auditMeta,
		})
		if reanchorErr == nil {
			return nil
		}
		seq := max(seqHint, fbEntry.Seq)
		actionPrompt := fmt.Sprintf(
			"Accord %q deadlocked (%s) with fallback winner %q, but GoalStore fallback re-anchor returned error (%v). Check waiting/held tasks and rewire or resume them before claiming.",
			rec.GateID, gateRes.DeadlockReason, rec.FallbackWinner, reanchorErr,
		)
		return m.buildCoordinatorWakeLocked(ls, seq, fmt.Sprintf("accord %q fallback re-anchor incomplete: %v", rec.GateID, reanchorErr), actionPrompt)
	}

	actionPrompt := fmt.Sprintf(
		"Accord %q deadlocked (%s) with zero approvals (no fallback winner). Keep gate deadlocked and re-propose or promote a runoff via nex_accord_open or nex_accord_promote (swarm_id=%s, gate_id=%s).",
		rec.GateID, gateRes.DeadlockReason, ls.aggregate.SwarmID(), rec.GateID,
	)
	sysEntry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindSystem,
		Action:       "accord_deadlock_repropose",
		Author:       RoleCoordinator,
		Mentions:     []string{RoleCoordinator},
		AccordGateID: rec.GateID,
		Channel:      DefaultChannelHazards,
		Intent:       BoardIntentRequestReply,
		Text:         actionPrompt,
		ReceiptHash:  rec.Head,
		Head:         rec.Head,
		Meta: map[string]string{
			"phase":                     string(rec.Phase),
			"deadlock_reason":           string(gateRes.DeadlockReason),
			"engine_fallback_non_tally": "false",
			"requires_repropose":        "true",
			"silent":                    "true",
		},
	})
	return m.buildCoordinatorWakeLocked(ls, max(seqHint, sysEntry.Seq), fmt.Sprintf("accord %q deadlocked with zero approvals; coordinator re-propose required", rec.GateID), actionPrompt)
}

func taskReferencesGate(task *TaskRecord, gateID string) bool {
	if task == nil {
		return false
	}
	for _, dep := range task.GateDeps {
		if sanitizeName(dep.GateID) == gateID {
			return true
		}
	}
	return false
}

func isFallbackReanchorCandidateStatus(status string) bool {
	out, err := DecideFallbackReanchorStatus(DecideFallbackReanchorStatusInput{Status: waveAExactASCII(status)})
	return err == nil && out == "yes"
}

// reconcileGateDependentTasksLocked preserves the 2-value signature for v3/expire
// callers while surfacing any fallback GoalStore re-anchor error via hazard audit + wake.
func (m *Manager) reconcileGateDependentTasksLocked(ls *liveSwarm, resolvedGateID string, now time.Time) (unlocked []string, blocked []string) {
	unlocked, blocked, err := m.reconcileGateDependentTasksWithErrLocked(ls, resolvedGateID, now)
	if err != nil && m != nil {
		reason := fmt.Sprintf("accord %q fallback re-anchor incomplete: %v", resolvedGateID, err)
		actionPrompt := fmt.Sprintf(
			"Accord %q fallback GoalStore re-anchor returned error (%v). Check waiting/held tasks and rewire or resume them before claiming.",
			resolvedGateID, err,
		)
		sysEntry, _ := m.appendBoardLocked(ls, BoardEntry{
			Kind:         BoardKindSystem,
			Action:       "accord_fallback_reanchor_failed",
			Author:       RoleCoordinator,
			Mentions:     []string{RoleCoordinator},
			AccordGateID: resolvedGateID,
			Channel:      DefaultChannelHazards,
			Intent:       BoardIntentRequestReply,
			Text:         actionPrompt,
			Meta: map[string]string{
				"fallback_reanchor_error": err.Error(),
				"silent":                  "true",
			},
		})
		if wk := m.buildCoordinatorWakeLocked(ls, sysEntry.Seq, reason, actionPrompt); wk != nil && m.waker != nil {
			w := *wk
			_ = m.launchAsync(func() { m.waker.ScheduleEvent(w) })
		}
	}
	return unlocked, blocked
}

// reconcileGateDependentTasksWithErrLocked evaluates every waiting_gate / unclaimed task that
// depends on resolvedGateID, transitioning newly satisfied tasks to unclaimed and
// terminally mismatched tasks to blocked. When a task relies on a deadlocked Accord's
// non-tally FallbackWinner, its GoalStore TaskSpec (and PlanRegistered downstream, including
// waiting_hold tasks) is registered or re-anchored with RequiredPhase=deadlocked so GoalStore
// Claim/Verify pass without orphaning downstreams or silently unlocking un-anchored tasks.
// Caller must hold ls.mu.
func (m *Manager) reconcileGateDependentTasksWithErrLocked(ls *liveSwarm, resolvedGateID string, now time.Time) (unlocked []string, blocked []string, reanchorErr error) {
	var (
		reanchored         map[string]bool
		unanchoredFallback = make(map[string]bool)
		reanchorErrs       []error
	)
	resolvedAc, _ := ls.aggregate.Accords().Lookup(resolvedGateID)
	if m != nil && ls.vault != nil && ls.residency != nil {
		var fallbackRoots []string
		for _, name := range ls.aggregate.TaskOrder() {
			task := ls.aggregate.Task(name)
			if task == nil || !taskReferencesGate(task, resolvedGateID) {
				continue
			}
			needsAnchor := false
			if task.PlanRegistered {
				needsAnchor = lifecycle.TaskUsesFallbackWinnerOnGate(task, resolvedAc) && isFallbackReanchorCandidateStatus(task.Status)
			} else {
				needsAnchor = ls.aggregate.Accords().TaskUsesFallbackWinner(task) &&
					task.Status != TaskStatusWaitingHold &&
					ls.aggregate.Accords().EvaluateTask(task, resolvedGateID) == lifecycle.GateReady
			}
			if needsAnchor {
				fallbackRoots = append(fallbackRoots, name)
			}
		}
		if len(fallbackRoots) > 0 {
			candNames := make([]string, 0, len(fallbackRoots))
			candSeen := make(map[string]bool, len(fallbackRoots))
			reanchorMap := make(map[string]bool, len(fallbackRoots))
			preStatus := make(map[string]string, len(fallbackRoots))
			for _, root := range fallbackRoots {
				comp := ls.aggregate.CollectDownstreamReanchorSet([]string{root})
				var busyMember string
				compCands := make([]string, 0, len(comp))
				compReanchor := make(map[string]bool, len(comp))
				compPreStatus := make(map[string]string, len(comp))
				for _, name := range comp {
					if ls.aggregate.TaskOperationToken(name) != 0 {
						busyMember = name
						break
					}
					cur := ls.aggregate.Task(name)
					if cur == nil || !isFallbackReanchorCandidateStatus(cur.Status) {
						busyMember = name
						break
					}
					compCands = append(compCands, name)
					compPreStatus[name] = cur.Status
					if cur.PlanRegistered {
						compReanchor[name] = true
					}
				}
				if busyMember != "" {
					reanchorErrs = append(reanchorErrs, fmt.Errorf("cannot re-anchor fallback task %q: task %q is busy or in non-reanchorable state", root, busyMember))
					for _, name := range comp {
						unanchoredFallback[name] = true
					}
					continue
				}
				for _, name := range compCands {
					if !candSeen[name] {
						candSeen[name] = true
						candNames = append(candNames, name)
						preStatus[name] = compPreStatus[name]
					}
					if compReanchor[name] {
						reanchorMap[name] = true
					}
				}
			}
			if len(candNames) > 0 {
				appliedNames, _, revErr := m.applySurgeryPlanRevisionsLocked(ls, candNames, reanchorMap, "accord-fallback")
				reanchored = make(map[string]bool, len(appliedNames))
				for _, name := range appliedNames {
					reanchored[name] = true
					ls.dirtySet.MarkTask(name)
					cur := ls.aggregate.Task(name)
					if cur != nil && taskReferencesGate(cur, resolvedGateID) && cur.Status == TaskStatusUnclaimed &&
						(preStatus[name] == TaskStatusWaitingGate || preStatus[name] == TaskStatusUnclaimed) {
						unlocked = append(unlocked, cur.Name)
					}
				}
				for _, name := range candNames {
					if !reanchored[name] {
						unanchoredFallback[name] = true
					}
				}
				if revErr != nil {
					reanchorErrs = append(reanchorErrs, revErr)
				}
			}
		}
	}

	for _, name := range ls.aggregate.TaskOrder() {
		if reanchored[name] || unanchoredFallback[name] {
			continue
		}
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
		if decision == lifecycle.GateReady && m != nil && ls.vault != nil && ls.residency != nil &&
			((task.PlanRegistered && lifecycle.TaskUsesFallbackWinnerOnGate(task, resolvedAc)) ||
				(!task.PlanRegistered && ls.aggregate.Accords().TaskUsesFallbackWinner(task))) {
			reanchorErrs = append(reanchorErrs, fmt.Errorf("fallback task %q was not anchored in GoalStore", name))
			continue
		}
		if decision == lifecycle.GateReady && !task.PlanRegistered && m != nil && ls.vault != nil && ls.residency != nil {
			if regErr := m.tryRegisterTaskInPlanLocked(ls, task); regErr != nil {
				reanchorErrs = append(reanchorErrs, fmt.Errorf("register gate task %q: %w", name, regErr))
				continue
			}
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
	return unlocked, blocked, errors.Join(reanchorErrs...)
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
	if rec.Phase == nex.AccordPhaseDeadlocked && rec.FallbackWinner != "" {
		fmt.Fprintf(&b, " | engine_fallback(non_tally)=%q reason=%q", rec.FallbackWinner, rec.FallbackReason)
		if rec.AutoActuateBinding {
			b.WriteString(" | auto_actuate_binding=skipped_deadlocked_fallback")
		}
	}

	meta := map[string]string{
		"phase":  string(rec.Phase),
		"winner": gateRes.WinningOptionID,
		"sealed": fmt.Sprintf("%t", rec.SealedProofOK),
	}
	if rec.Phase == nex.AccordPhaseDeadlocked && rec.FallbackWinner != "" {
		meta["fallback_winner"] = rec.FallbackWinner
		meta["fallback_reason"] = rec.FallbackReason
		meta["engine_fallback_non_tally"] = "true"
		if rec.AutoActuateBinding {
			meta["auto_actuate_binding"] = "skipped_deadlocked_fallback"
		}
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

// releaseSealedRationalesFromCommitmentsLocked verifies and releases vaulted salted rationales
// for a resolved sealed Accord ONLY when terminal phase is decided/deadlocked AND ParticipatingCount >= 2.
// Tampered records failing recomputed salted hash equality against committed RationaleHash
// are discarded and flagged via rec.TamperedRationales. When RevealRationaleAuthors == false,
// Author, RationaleHash, and Salt are omitted and output is CSPRNG-shuffled.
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
	if rec.Privacy == nex.BallotPrivacy("sealed_paillier") {
		ls.mu.Unlock()
		return nil, fmt.Errorf("%w: sealed_paillier is retired; use two_phase_sealed or threshold_paillier", custody.ErrUnsupportedPrivacyMode)
	}
	recSnap := cloneAccord(rec)
	if IsV3AccordPrivacy(rec.Privacy) {
		ls.mu.Unlock()
		if _, _, cErr := m.verifyAndRecoverCustodyGate(ls, recSnap); cErr != nil {
			return nil, fmt.Errorf("verify custody gate for ExpireAccord(%q): %w", gateID, cErr)
		}
		ls.mu.Lock()
		rec, ok = ls.aggregate.Accords().Lookup(gateID)
		if !ok {
			ls.mu.Unlock()
			return nil, fmt.Errorf("accord %q disappeared during expire", gateID)
		}
		if rec.Phase != nex.AccordPhaseOpen {
			cp := cloneAccord(rec)
			ls.mu.Unlock()
			return cp, nil
		}
		cp, bTasks, bWake := m.expireV3AccordLocked(ls, rec)
		swarmID := ls.aggregate.SwarmID()
		ls.mu.Unlock()
		m.closeCustodyScope(swarmID, gateID, custody.CloseReasonExpired)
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

	if _, _, cErr := m.verifyAndRecoverCustodyGate(ls, recSnap); cErr != nil {
		return nil, fmt.Errorf("verify custody gate for ExpireAccord(%q): %w", gateID, cErr)
	}

	coordID, _, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return nil, errors.New("coordinator identity missing")
	}
	reason := nonEmpty(req.Reason, "accord expired at resolution deadline")

	pa, paErr := m.getOrRecoverPublicAccordV3(ls, stores, accordID)
	if paErr != nil {
		return nil, fmt.Errorf("load PublicAccordV3 for ExpireAccord(%q): %w", gateID, paErr)
	}
	curB := pa.Bundle()
	expireTS := max(time.Now().Unix(), curB.Spec.ResolveByAt)
	if expireTS < 1 {
		expireTS = 1
	}
	if curB.Freeze != nil && curB.Freeze.FreezeTimestamp > expireTS {
		expireTS = curB.Freeze.FreezeTimestamp
	}
	for _, b := range curB.Ballots {
		if b.CastAt > expireTS {
			expireTS = b.CastAt
		}
	}
	for _, vt := range curB.Vetoes {
		if vt.VetoedAt > expireTS {
			expireTS = vt.VetoedAt
		}
	}

	pubOut, err := pa.Expire(coordID, nex.Hash(reason), expireTS)
	if err != nil {
		return nil, fmt.Errorf("nexum PublicAccordV3 Expire(%q): %w", gateID, err)
	}
	head := nonEmpty(pubOut.Head, pubOut.OutcomeHash)
	bundle := nex.NewV3PublicAccordExportBundle(pa.Bundle())
	if pErr := persistV3AccordBundleToStore(stores, bundle, nex.TrustedSoDContextV3{}); pErr != nil {
		return nil, fmt.Errorf("persist expired accord bundle(%q): %w", gateID, pErr)
	}

	gateRes, recErr := stores.Coordination.RecordAccord(goalID, gateID, bundle, head, nex.TrustedSoDContextV3{})
	if recErr != nil {
		return nil, fmt.Errorf("CoordinationStore.RecordAccord(%q): %w", gateID, recErr)
	}
	outcome := publicV3OutcomeToModel(&pubOut, expireH)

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
	rec.Phase = pubOut.Phase
	rec.Head = head
	rec.Height = expireH
	rec.Outcome = outcome
	rec.GateResolution = &gateRes
	rec.SealedProofOK = false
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
	swarmID := ls.aggregate.SwarmID()
	cp := cloneAccord(rec)
	ls.mu.Unlock()
	m.closeCustodyScope(swarmID, gateID, custody.CloseReasonExpired)
	m.deletePublicAccordV3(swarmID, accordID)
	if len(bypassedTasks) > 0 {
		m.DrainWaitingPathsForSwarms([]string{ls.swarmID})
		if bypassWake != nil && m.waker != nil {
			m.waker.ScheduleEvent(*bypassWake)
		}
	}
	return cp, nil
}
