package runtime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// ReconcileOutbox recovers all incomplete decisions (pending or ambiguous
// dispatched actions) for one swarm from durable SQLite WAL storage under that
// swarm's serialized writer lock.
func (s *Service) ReconcileOutbox(ctx context.Context, swarmID string) (RecoverySummary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.checkOpen(); err != nil {
		return RecoverySummary{}, err
	}
	if strings.TrimSpace(swarmID) == "" {
		return RecoverySummary{}, fmt.Errorf("%w: swarm_id is required", ErrInvalidConfig)
	}

	unlock := s.lockSwarm(swarmID)
	defer unlock()

	summary, err := s.reconcileSwarmLocked(ctx, swarmID)
	if err == nil && s.ownership.OwnerPath != OwnerPathCandidate && s.localReviewEnabled() {
		cand, cErr := s.reconcileSwarmForOwnerLocked(ctx, swarmID, OwnerPathCandidate)
		mergeRecoverySummary(&summary, cand)
		err = cErr
	}
	return summary, err
}

// DrainCandidateOutbox reconciles and drains pre-existing candidate-owned
// outbox work under its original immutable assignment during rollback. It
// requires CandidateDrainOnly or OwnerPathCandidate and never admits new
// candidate work.
func (s *Service) DrainCandidateOutbox(ctx context.Context, swarmID string) (RecoverySummary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.checkOpen(); err != nil {
		return RecoverySummary{}, err
	}
	if !s.ownership.CandidateDrainOnly && s.ownership.OwnerPath != OwnerPathCandidate {
		return RecoverySummary{}, fmt.Errorf("%w: candidate drain requires CandidateDrainOnly or candidate owner", ErrOwnershipConflict)
	}
	if strings.TrimSpace(swarmID) == "" {
		return RecoverySummary{}, fmt.Errorf("%w: swarm_id is required", ErrInvalidConfig)
	}
	unlock := s.lockSwarm(swarmID)
	defer unlock()
	return s.reconcileSwarmForOwnerLocked(ctx, swarmID, OwnerPathCandidate)
}

// RecoverAll reconciles every swarm that has incomplete (pending or in-flight
// dispatched) outbox actions in SQLite WAL storage for this service's owner
// path, acquiring each swarm's serialized writer lock one swarm at a time.
func (s *Service) RecoverAll(ctx context.Context) (RecoverySummary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.checkOpen(); err != nil {
		return RecoverySummary{}, err
	}

	incomplete, err := s.outbox.LoadIncompleteDecisionsForOwner(ctx, "", s.ownership.OwnerPath)
	if err != nil {
		return RecoverySummary{}, err
	}
	swarmSet := make(map[string]struct{})
	var swarms []string
	for _, dec := range incomplete {
		if _, ok := swarmSet[dec.SwarmID]; !ok {
			swarmSet[dec.SwarmID] = struct{}{}
			swarms = append(swarms, dec.SwarmID)
		}
	}

	var total RecoverySummary
	for _, swarmID := range swarms {
		sub, err := s.ReconcileOutbox(ctx, swarmID)
		total.DecisionsReconciled += sub.DecisionsReconciled
		total.ActionsReconciledByID += sub.ActionsReconciledByID
		total.ActionsDispatched += sub.ActionsDispatched
		total.ActionsMarkedStale += sub.ActionsMarkedStale
		total.ActionsMarkedUnknown += sub.ActionsMarkedUnknown
		total.ActionsHeld += sub.ActionsHeld
		total.ActionsFailed += sub.ActionsFailed
		total.RebasedDecisions += sub.RebasedDecisions
		total.SwarmsRecovered = append(total.SwarmsRecovered, sub.SwarmsRecovered...)
		if err != nil {
			return total, err
		}
	}
	if s.ownership.OwnerPath != OwnerPathCandidate && s.localReviewEnabled() {
		cand, cErr := s.ReconcileLocalReviews(ctx)
		mergeRecoverySummary(&total, cand)
		if cErr != nil {
			return total, cErr
		}
	}
	return total, nil
}

func (s *Service) dispatchAndSettleDecisionLocked(
	ctx context.Context,
	dec CommittedDecision,
	triggerEv contract.TurnEvent,
	currentRebaseCount int,
) (TurnCycleResult, error) {
	rows, err := s.outbox.LoadOutboxActions(ctx, dec.DecisionID)
	if err != nil {
		return TurnCycleResult{}, err
	}

	// N03: Verify durable ownership assignment before any dispatch/reconciliation.
	decAssign, hasAssign, err := s.outbox.LookupExecutionAssignment(ctx, dec.SwarmID, dec.TriggerSource, dec.TriggerEventID)
	if err != nil {
		return TurnCycleResult{}, err
	}
	isCandidateDec := dec.Status == DecisionCandidateCommitted || dec.Status == DecisionCandidateStalePendingRebase ||
		(hasAssign && decAssign.OwnerPath == OwnerPathCandidate)
	if !isCandidateDec {
		for _, r := range rows {
			if r.Status == OutboxCandidatePending || r.Status == OutboxCandidateSending {
				isCandidateDec = true
				break
			}
		}
	}
	if isCandidateDec {
		if !hasAssign {
			return TurnCycleResult{}, fmt.Errorf("%w: candidate decision %s missing execution assignment", ErrMalformedCandidateState, dec.DecisionID)
		}
		if err := decAssign.Validate(); err != nil {
			return TurnCycleResult{}, err
		}
		if decAssign.OwnerPath != OwnerPathCandidate {
			return TurnCycleResult{}, fmt.Errorf("%w: candidate decision %s has non-candidate assignment %s", ErrMalformedCandidateState, dec.DecisionID, decAssign.OwnerPath)
		}
		if s.ownership.OwnerPath != OwnerPathCandidate && !s.ownership.CandidateDrainOnly && !s.localReviewEnabled() {
			return TurnCycleResult{}, fmt.Errorf("%w: legacy service cannot dispatch candidate decision %s", ErrOwnershipConflict, dec.DecisionID)
		}
	} else if hasAssign && decAssign.OwnerPath != s.ownership.OwnerPath {
		return TurnCycleResult{}, fmt.Errorf("%w: decision %s owned by %s (service owner %s)", ErrOwnershipConflict, dec.DecisionID, decAssign.OwnerPath, s.ownership.OwnerPath)
	}

	claimOwner := s.ownership.OwnerPath
	claimEpoch := s.ownership.OwnerEpoch
	if hasAssign {
		claimOwner = decAssign.OwnerPath
		claimEpoch = decAssign.OwnerEpoch
	}

	// Ensure Package H evidence.Store has the decision card before attaching
	// action results (important when recovering directly from a post-commit crash).
	_ = s.evidence.RecordDecision(ctx, dec.Snapshot, dec.Batch)

	// Reconstruct intra-batch self-advanced revision baselines and failed
	// dependency tracking from any already-settled actions in this decision.
	tracker := newBatchRevisionTracker(dec.Snapshot)
	actionStatus := make(map[string]contract.ActionApplyStatus, len(rows))
	var results []contract.ActionResult

	for _, row := range rows {
		if row.Status.IsTerminal() && row.Result != nil {
			actionStatus[row.ActionID] = row.Result.Status
			results = append(results, *row.Result)
			if row.Result.Status == contract.ApplyApplied {
				tracker.recordApplied(*row.Result)
			}
		}
	}

	var (
		anyStale    bool
		anyRejected bool
		anyUnknown  bool
		anyPending  bool
	)

	for _, row := range rows {
		if row.Status.IsTerminal() {
			switch row.Status {
			case OutboxStale:
				anyStale = true
			case OutboxRejected:
				anyRejected = true
			case OutboxUnknown:
				anyUnknown = true
			}
			continue
		}

		// Acquire enforceable cross-connection / cross-process exclusive
		// dispatch lease for the entire reconcile -> claim -> send -> persist
		// window (zero SQLite lock held over I/O). If another live sender
		// already holds the lease, conservatively hold without touching the
		// receiver, reservation, or outbox row.
		actionLease, leaseErr := s.outbox.AcquireActionDispatchLease(ctx, dec.DecisionID, row.ActionID)
		if leaseErr != nil {
			if errors.Is(leaseErr, ErrSenderActive) {
				anyPending = true
				continue
			}
			return TurnCycleResult{}, leaseErr
		}

		stepDone, stepCycleRes, stepErr := s.dispatchLeasedActionStepLocked(
			ctx, dec, triggerEv, currentRebaseCount, rows, row,
			claimOwner, claimEpoch, actionLease,
			tracker, actionStatus, &results,
			&anyStale, &anyRejected, &anyUnknown, &anyPending,
		)
		if stepErr != nil {
			return stepCycleRes, stepErr
		}
		if stepDone {
			return stepCycleRes, nil
		}
	}

	willRebase := anyStale && currentRebaseCount < s.maxRebases && triggerEv.EventID != ""
	finalStatus := DecisionSettled
	if anyStale {
		if willRebase {
			if isCandidateDec {
				finalStatus = DecisionCandidateStalePendingRebase
			} else {
				finalStatus = DecisionStalePendingRebase
			}
		} else {
			finalStatus = DecisionStaleExhausted
		}
	} else if anyPending {
		if isCandidateDec {
			finalStatus = DecisionCandidateCommitted
		} else {
			finalStatus = DecisionCommitted
		}
	} else if anyRejected || anyUnknown {
		finalStatus = DecisionPartialFailure
		s.partialFailures.Add(1)
	}
	if err := s.outbox.updateDecisionStatus(ctx, dec.DecisionID, finalStatus, s.nowUTC(dec.Snapshot.ObservedAt), true); err != nil {
		return TurnCycleResult{}, err
	}

	// If dispatch-time staleness was detected and we still have rebase budget,
	// evaluate and commit a fresh rebased decision against current live state.
	if willRebase {
		s.staleRebases.Add(1)
		var rebaseParent *ExecutionAssignment
		if hasAssign {
			cp := decAssign
			rebaseParent = &cp
		}
		rebasedRes, err := s.evaluateCommitAndDispatchLocked(ctx, triggerEv, currentRebaseCount+1, dec.DecisionID, nil, rebaseParent)
		if err != nil {
			if errors.Is(err, ErrSwarmInactive) {
				_ = s.outbox.updateDecisionStatus(ctx, dec.DecisionID, DecisionStaleExhausted, s.nowUTC(dec.Snapshot.ObservedAt), true)
				return TurnCycleResult{
					SwarmID:        dec.SwarmID,
					TriggerEventID: triggerEv.EventID,
					TriggerPhase:   triggerEv.Phase,
					NonTurnTrigger: triggerEv.Phase.IsNonTurnTrigger(),
					RebaseCount:    currentRebaseCount,
					DecisionStatus: DecisionStaleExhausted,
					Snapshot:       dec.Snapshot,
					Batch:          dec.Batch,
					ActionResults:  results,
					StaleDetected:  true,
				}, nil
			}
			return rebasedRes, err
		}
		rebasedRes.StaleDetected = true
		return rebasedRes, nil
	}

	cycleRes := TurnCycleResult{
		SwarmID:        dec.SwarmID,
		TriggerEventID: triggerEv.EventID,
		TriggerPhase:   triggerEv.Phase,
		NonTurnTrigger: triggerEv.Phase.IsNonTurnTrigger(),
		RebaseCount:    currentRebaseCount,
		DecisionStatus: finalStatus,
		Snapshot:       dec.Snapshot,
		Batch:          dec.Batch,
		ActionResults:  results,
		PartialFailure: anyRejected || anyUnknown,
		StaleDetected:  anyStale,
	}
	if anyStale {
		return cycleRes, fmt.Errorf("%w: post-commit dispatch staleness after %d rebases", ErrRebaseLimitExceeded, currentRebaseCount)
	}
	return cycleRes, nil
}

func (s *Service) dispatchLeasedActionStepLocked(
	ctx context.Context,
	dec CommittedDecision,
	triggerEv contract.TurnEvent,
	currentRebaseCount int,
	rows []OutboxActionRecord,
	initialRow OutboxActionRecord,
	claimOwner ExecutionOwnerPath,
	claimEpoch uint64,
	actionLease *ActionDispatchLease,
	tracker *batchRevisionTracker,
	actionStatus map[string]contract.ActionApplyStatus,
	results *[]contract.ActionResult,
	anyStale *bool,
	anyRejected *bool,
	anyUnknown *bool,
	anyPending *bool,
) (bool, TurnCycleResult, error) {
	// Always release the per-action dispatch lease on step exit, including
	// recovered panics inside hooks or actuators.
	defer func() { _ = actionLease.Release() }()

	// Re-read the row strictly AFTER acquiring the exclusive ActionDispatchLease
	// so we observe the latest durable state left by any prior sender.
	row, foundRow, err := s.outbox.LoadOutboxAction(ctx, dec.DecisionID, initialRow.ActionID)
	if err != nil {
		return false, TurnCycleResult{}, err
	}
	if !foundRow {
		return false, TurnCycleResult{}, fmt.Errorf("%w: outbox action %s/%s disappeared", ErrStorageFailure, dec.DecisionID, initialRow.ActionID)
	}
	if row.Status.IsTerminal() {
		if row.Result != nil {
			actionStatus[row.ActionID] = row.Result.Status
			*results = append(*results, *row.Result)
			if row.Result.Status == contract.ApplyApplied {
				tracker.recordApplied(*row.Result)
			}
		}
		switch row.Status {
		case OutboxStale:
			*anyStale = true
		case OutboxRejected:
			*anyRejected = true
		case OutboxUnknown:
			*anyUnknown = true
		}
		return false, TurnCycleResult{}, nil
	}

	// Reconcile ambiguous in-flight ("dispatched" / "candidate_sending") rows
	// via ActionID lookup BEFORE considering dispatch (Revision 5 §5:263:
	// never retry an ambiguous spawn blindly). Because actionLease is held
	// exclusively here, no live sender exists for (decision_id, action_id).
	reclaimAfterAbsence := false
	priorAttempts := row.Attempts
	priorReservationID := ""
	var absenceProof ReceiverAbsenceProof
	if row.Status == OutboxDispatched || row.Status == OutboxCandidateSending {
		if m, hasM, mErr := s.outbox.LoadActionOperationMapping(ctx, dec.DecisionID, row.ActionID); mErr != nil {
			return false, TurnCycleResult{}, mErr
		} else if hasM {
			priorReservationID = m.ReservationID
		}
		reconciled, proof, resolved, err := s.reconcileAmbiguousActionWithProofLocked(ctx, dec, row, priorAttempts, priorReservationID, actionLease)
		if err != nil {
			return false, TurnCycleResult{
				SwarmID:        dec.SwarmID,
				TriggerEventID: baseTriggerEventID(dec.TriggerEventID),
				TriggerPhase:   dec.Snapshot.TriggerPhase,
				NonTurnTrigger: triggerEv.Phase.IsNonTurnTrigger(),
				RebaseCount:    currentRebaseCount,
				DecisionStatus: dec.Status,
				Snapshot:       dec.Snapshot,
				Batch:          dec.Batch,
				ActionResults:  *results,
				PartialFailure: *anyRejected || *anyUnknown,
				StaleDetected:  *anyStale,
			}, err
		}
		if resolved {
			actionStatus[row.ActionID] = reconciled.Status
			*results = append(*results, reconciled)
			switch reconciled.Status {
			case contract.ApplyApplied:
				tracker.recordApplied(reconciled)
			case contract.ApplyPending:
				*anyPending = true
			case contract.ApplyRejected:
				*anyRejected = true
			case contract.ApplyStale:
				*anyStale = true
			case contract.ApplyUnknown:
				if isCandidateRowStatus(row.Status) {
					*anyPending = true
				} else {
					*anyUnknown = true
				}
			}
			return false, TurnCycleResult{}, nil
		}
		reclaimAfterAbsence = true
		absenceProof = proof
	}

	// Dependency check.
	if depFailed, failedDepID, depStatus := failedDependency(row.Action.DependsOnActions, actionStatus); depFailed {
		if depStatus == contract.ApplyPending {
			*anyPending = true
			return false, TurnCycleResult{}, nil
		}
		var res contract.ActionResult
		if depStatus == contract.ApplyStale {
			staleReason := contract.ReasonStaleWorkforceRev
			if liveRevs, rErr := s.state.ReadLiveRevisions(ctx, dec.SwarmID); rErr == nil {
				if preErr := contract.CheckActionPreconditions(tracker.adjustPreconditions(row.Action), liveRevs); preErr != nil {
					staleReason = reasonForPreconditionError(preErr)
				}
			}
			res = contract.ActionResult{
				DecisionID: dec.DecisionID,
				ActionID:   row.ActionID,
				Status:     contract.ApplyStale,
				Reason:     staleReason,
				ReceiptRef: "dep-stale:" + failedDepID,
				RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
			}
			*anyStale = true
		} else {
			res = contract.ActionResult{
				DecisionID: dec.DecisionID,
				ActionID:   row.ActionID,
				Status:     contract.ApplyRejected,
				Reason:     contract.ReasonWaitingDependency,
				ReceiptRef: "dep-failed:" + failedDepID,
				RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
			}
			*anyRejected = true
		}
		if err := s.persistAndRecordActionResultLocked(ctx, dec, row.Action, res); err != nil {
			return false, TurnCycleResult{}, err
		}
		actionStatus[row.ActionID] = res.Status
		*results = append(*results, res)
		return false, TurnCycleResult{}, nil
	}

	// Live revision check right before dispatching.
	liveRevs, err := s.state.ReadLiveRevisions(ctx, dec.SwarmID)
	if err != nil {
		if errors.Is(err, ErrSwarmInactive) {
			now := s.nowUTC(dec.Snapshot.ObservedAt)
			for _, rem := range rows {
				if rem.Status.IsTerminal() {
					continue
				}
				if _, done := actionStatus[rem.ActionID]; done {
					continue
				}
				res := contract.ActionResult{
					DecisionID: dec.DecisionID,
					ActionID:   rem.ActionID,
					Status:     contract.ApplyStale,
					Reason:     contract.ReasonStalePlanHead,
					ReceiptRef: "swarm-inactive",
					RecordedAt: now,
				}
				if pErr := s.persistAndRecordActionResultLocked(ctx, dec, rem.Action, res); pErr != nil {
					return false, TurnCycleResult{}, pErr
				}
				actionStatus[rem.ActionID] = res.Status
				*results = append(*results, res)
			}
			if uErr := s.outbox.updateDecisionStatus(ctx, dec.DecisionID, DecisionStaleExhausted, now, true); uErr != nil {
				return false, TurnCycleResult{}, uErr
			}
			return true, TurnCycleResult{
				SwarmID:        dec.SwarmID,
				TriggerEventID: triggerEv.EventID,
				TriggerPhase:   triggerEv.Phase,
				NonTurnTrigger: triggerEv.Phase.IsNonTurnTrigger(),
				RebaseCount:    currentRebaseCount,
				DecisionStatus: DecisionStaleExhausted,
				Snapshot:       dec.Snapshot,
				Batch:          dec.Batch,
				ActionResults:  *results,
				StaleDetected:  true,
			}, nil
		}
		return false, TurnCycleResult{}, err
	}

	// Authority check.
	if authErr := s.authorizeActionLocked(ctx, dec.SwarmID, dec.Snapshot, row.Action, liveRevs); authErr != nil {
		reason := contract.ReasonAuthorityExceeded
		ref := ""
		if errors.Is(authErr, ErrDutyLockedByPendingOp) {
			reason = contract.ReasonRequestConflict
			ref = "duty-locked:" + sanitizeReasonRef(authErr.Error())
		}
		res := contract.ActionResult{
			DecisionID: dec.DecisionID,
			ActionID:   row.ActionID,
			Status:     contract.ApplyRejected,
			Reason:     reason,
			ReceiptRef: ref,
			RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
		}
		if err := s.persistAndRecordActionResultLocked(ctx, dec, row.Action, res); err != nil {
			return false, TurnCycleResult{}, err
		}
		actionStatus[row.ActionID] = res.Status
		*results = append(*results, res)
		*anyRejected = true
		if errors.Is(authErr, ErrDutyLockedByPendingOp) {
			return false, TurnCycleResult{}, authErr
		}
		return false, TurnCycleResult{}, nil
	}

	adjusted := tracker.adjustPreconditions(row.Action)
	if preErr := contract.CheckActionPreconditions(adjusted, liveRevs); preErr != nil {
		res := contract.ActionResult{
			DecisionID: dec.DecisionID,
			ActionID:   row.ActionID,
			Status:     contract.ApplyStale,
			Reason:     reasonForPreconditionError(preErr),
			RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
		}
		if err := s.persistAndRecordActionResultLocked(ctx, dec, row.Action, res); err != nil {
			return false, TurnCycleResult{}, err
		}
		actionStatus[row.ActionID] = res.Status
		*results = append(*results, res)
		*anyStale = true
		return false, TurnCycleResult{}, nil
	}

	if _, hasBinding, blkRes, blkErr := s.verifyLocalReviewBindingLiveLocked(ctx, dec, row.Action, liveRevs, row.Status == OutboxCandidatePending); blkErr != nil || blkRes != nil {
		if blkRes != nil {
			if !errors.Is(blkErr, ErrCandidateDutyBlocked) && !(errors.Is(blkErr, ErrReceiptConflict) && row.Status == OutboxCandidatePending) {
				if pErr := s.persistAndRecordActionResultLocked(ctx, dec, row.Action, *blkRes); pErr != nil {
					return false, TurnCycleResult{}, pErr
				}
			}
			actionStatus[row.ActionID] = blkRes.Status
			*results = append(*results, *blkRes)
			if blkRes.Status == contract.ApplyStale {
				*anyStale = true
			} else if blkRes.Status == contract.ApplyUnknown && isCandidateRowStatus(row.Status) {
				*anyPending = true
			} else {
				*anyRejected = true
			}
		}
		if blkErr != nil && (hasBinding || errors.Is(blkErr, ErrDutyLockedByPendingOp) || errors.Is(blkErr, ErrCandidateDutyBlocked) || errors.Is(blkErr, ErrMalformedCandidateState)) {
			return false, TurnCycleResult{}, blkErr
		}
		return false, TurnCycleResult{}, nil
	}

	if s.faults != nil && s.faults.BeforeActionDispatch != nil {
		if err := s.faults.BeforeActionDispatch(ctx, dec.DecisionID, row.Action); err != nil {
			return false, TurnCycleResult{}, fmt.Errorf("%w: %v", ErrInterruptedInFlight, err)
		}
	}

	// Durably claim and mark sending/dispatched under the held ActionDispatchLease.
	claimNow := s.nowUTC(dec.Snapshot.ObservedAt)
	expectedDigest, err := ComputeActionBindingDigest(dec.SwarmID, dec.DecisionID, row.Action)
	if err != nil {
		return false, TurnCycleResult{}, err
	}
	var claimReceipt ActionClaimReceipt
	if reclaimAfterAbsence {
		claimReceipt, err = s.outbox.ReclaimActionAfterProvenAbsence(ctx, ActionReclaimRequest{
			DecisionID:            dec.DecisionID,
			ActionID:              row.ActionID,
			OwnerPath:             claimOwner,
			OwnerEpoch:            claimEpoch,
			ClaimantID:            s.ownership.ClaimantID,
			ExpectedBindingDigest: expectedDigest,
			PriorReservationID:    priorReservationID,
			PriorAttempts:         priorAttempts,
			Lease:                 actionLease,
			AbsenceProof:          absenceProof,
			NowUTC:                claimNow,
		})
	} else {
		claimReceipt, err = s.outbox.ClaimActionForDispatch(ctx, ActionClaimRequest{
			DecisionID:            dec.DecisionID,
			ActionID:              row.ActionID,
			OwnerPath:             claimOwner,
			OwnerEpoch:            claimEpoch,
			ClaimantID:            s.ownership.ClaimantID,
			ExpectedBindingDigest: expectedDigest,
			Lease:                 actionLease,
			NowUTC:                claimNow,
		})
	}
	if err != nil {
		return false, TurnCycleResult{}, err
	}

	if s.faults != nil && s.faults.AfterMarkDispatched != nil {
		if err := s.faults.AfterMarkDispatched(ctx, dec.DecisionID, row.Action); err != nil {
			return false, TurnCycleResult{}, fmt.Errorf("%w: %v", ErrInterruptedInFlight, err)
		}
	}

	_, hasLocalBinding, bErr := s.outbox.LoadLocalReviewBinding(ctx, dec.DecisionID, row.ActionID)
	if bErr != nil {
		return false, TurnCycleResult{}, bErr
	}
	execRes, execErr := s.actuator.ExecuteAction(ctx, dec.SwarmID, dec.DecisionID, row.Action)
	if execErr != nil {
		if lookedUp, ok, lErr := s.actuator.LookupActionResult(ctx, dec.SwarmID, dec.DecisionID, row.ActionID); lErr == nil && ok {
			execRes = normalizeActionResult(dec.DecisionID, row.ActionID, lookedUp, s.nowUTC(dec.Snapshot.ObservedAt))
		} else {
			holdReason := contract.ReasonUnknownResult
			holdRef := ""
			if hasLocalBinding {
				holdRef = "held:execute-error-uncertain"
				if lErr != nil {
					holdReason = contract.ReasonOwnerUnavailable
					holdRef = "held:lookup-unavailable"
				}
			}
			execRes = contract.ActionResult{
				DecisionID: dec.DecisionID,
				ActionID:   row.ActionID,
				Status:     contract.ApplyUnknown,
				Reason:     holdReason,
				ReceiptRef: holdRef,
				RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
			}
		}
	} else {
		execRes = normalizeActionResult(dec.DecisionID, row.ActionID, execRes, s.nowUTC(dec.Snapshot.ObservedAt))
	}

	if s.faults != nil && s.faults.AfterActuatorBeforePersist != nil {
		if err := s.faults.AfterActuatorBeforePersist(ctx, execRes); err != nil {
			return false, TurnCycleResult{}, fmt.Errorf("%w: %v", ErrInterruptedInFlight, err)
		}
	}

	if err := s.persistAndRecordFencedActionResultLocked(ctx, dec, row.Action, execRes, claimReceipt.Attempts, claimReceipt.ReservationID); err != nil {
		return false, TurnCycleResult{}, err
	}

	actionStatus[row.ActionID] = execRes.Status
	*results = append(*results, execRes)
	switch execRes.Status {
	case contract.ApplyApplied:
		tracker.recordApplied(execRes)
	case contract.ApplyPending:
		*anyPending = true
	case contract.ApplyRejected:
		*anyRejected = true
	case contract.ApplyStale:
		*anyStale = true
	case contract.ApplyUnknown:
		if hasLocalBinding {
			*anyPending = true
		} else {
			*anyUnknown = true
		}
	}
	return false, TurnCycleResult{}, nil
}

func (s *Service) reconcileAmbiguousActionLocked(
	ctx context.Context,
	dec CommittedDecision,
	row OutboxActionRecord,
) (contract.ActionResult, bool, error) {
	lookedUp, found, err := s.actuator.LookupActionResult(ctx, dec.SwarmID, dec.DecisionID, row.ActionID)
	return s.reconcileLookupWithMaterLocked(ctx, dec, row, lookedUp, found, err)
}

func (s *Service) reconcileAmbiguousActionWithProofLocked(
	ctx context.Context,
	dec CommittedDecision,
	row OutboxActionRecord,
	priorAttempts int,
	priorReservationID string,
	actionLease *ActionDispatchLease,
) (contract.ActionResult, ReceiverAbsenceProof, bool, error) {
	proof, lookedUp, found, lookupErr := ProveReceiverAbsence(
		ctx, s.actuator, dec.SwarmID, dec.DecisionID, row.ActionID, priorAttempts, priorReservationID, actionLease,
	)
	reconciled, resolved, rErr := s.reconcileLookupWithMaterLocked(ctx, dec, row, lookedUp, found, lookupErr)
	if rErr != nil || resolved {
		return reconciled, ReceiverAbsenceProof{}, resolved, rErr
	}
	if !proof.Matches(actionLease, dec.SwarmID, dec.DecisionID, row.ActionID, priorAttempts, priorReservationID) {
		return contract.ActionResult{}, ReceiverAbsenceProof{}, false, fmt.Errorf("%w: receiver absence lookup did not yield a valid lease-bound proof", ErrClaimLost)
	}
	return contract.ActionResult{}, proof, false, nil
}

func (s *Service) reconcileSwarmLocked(ctx context.Context, swarmID string) (RecoverySummary, error) {
	return s.reconcileSwarmForOwnerLocked(ctx, swarmID, s.ownership.OwnerPath)
}

func (s *Service) reconcileSwarmForOwnerLocked(ctx context.Context, swarmID string, owner ExecutionOwnerPath) (RecoverySummary, error) {
	var summary RecoverySummary
	incomplete, err := s.outbox.LoadIncompleteDecisionsForOwner(ctx, swarmID, owner)
	if err != nil {
		return summary, err
	}
	if len(incomplete) == 0 {
		return summary, nil
	}
	summary.SwarmsRecovered = append(summary.SwarmsRecovered, swarmID)

	for _, dec := range incomplete {
		s.outboxRecoveries.Add(1)
		beforeRows, err := s.outbox.LoadOutboxActions(ctx, dec.DecisionID)
		if err != nil {
			return summary, err
		}
		wasDispatched := make(map[string]bool, len(beforeRows))
		beforeAttempts := make(map[string]int, len(beforeRows))
		wasPending := make(map[string]bool, len(beforeRows))
		for _, r := range beforeRows {
			beforeAttempts[r.ActionID] = r.Attempts
			if r.Status == OutboxDispatched || r.Status == OutboxCandidateSending {
				wasDispatched[r.ActionID] = true
			} else if r.Status == OutboxPending || r.Status == OutboxCandidatePending {
				wasPending[r.ActionID] = true
			}
		}

		origTrigID := baseTriggerEventID(dec.TriggerEventID)
		triggerEv := contract.TurnEvent{
			SchemaVersion: contract.SchemaVersion,
			EventID:       origTrigID,
			Source:        dec.TriggerSource,
			SwarmID:       dec.SwarmID,
			RootSwarmID:   dec.Snapshot.RootSwarmID,
			Phase:         dec.Snapshot.TriggerPhase,
			ObservedAt:    s.nowUTC(dec.Snapshot.ObservedAt),
			BootElapsed:   s.clock.BootElapsed(),
		}

		if len(beforeRows) > 0 && s.decisionAllBlockedForLocalReview(ctx, dec.DecisionID, beforeRows) {
			summary.DecisionsReconciled++
			summary.ActionsHeld += len(beforeRows)
			continue
		}

		res, err := s.dispatchAndSettleDecisionLocked(ctx, dec, triggerEv, dec.RebaseCount)
		if err != nil {
			return summary, err
		}
		summary.DecisionsReconciled++
		if res.RebasedFromID == dec.DecisionID {
			summary.RebasedDecisions++
		}

		afterRows, err := s.outbox.LoadOutboxActions(ctx, dec.DecisionID)
		if err != nil {
			return summary, err
		}
		for _, r := range afterRows {
			if wasDispatched[r.ActionID] {
				if r.Status == OutboxUnknown {
					summary.ActionsMarkedUnknown++
				} else if r.Status == OutboxCandidateSending {
					b, hasB, bErr := s.outbox.LoadLocalReviewBinding(ctx, dec.DecisionID, r.ActionID)
					if bErr != nil {
						return summary, bErr
					}
					if hasB && (b.State == localReviewBindingHeld || b.State == localReviewBindingBlocked) {
						summary.ActionsHeld++
					}
				} else if r.Status == OutboxStale {
					summary.ActionsMarkedStale++
				} else if r.Attempts == beforeAttempts[r.ActionID] && (r.Status == OutboxApplied || r.Status == OutboxRejected) {
					summary.ActionsReconciledByID++
				} else if r.Attempts > beforeAttempts[r.ActionID] {
					summary.ActionsDispatched++
				}
				if r.Status == OutboxRejected {
					summary.ActionsFailed++
				}
			} else if wasPending[r.ActionID] {
				switch r.Status {
				case OutboxApplied:
					summary.ActionsDispatched++
				case OutboxStale:
					summary.ActionsMarkedStale++
				case OutboxUnknown:
					summary.ActionsMarkedUnknown++
				case OutboxRejected:
					summary.ActionsFailed++
				}
			}
		}
	}
	return summary, nil
}

func (s *Service) persistAndRecordActionResultLocked(ctx context.Context, dec CommittedDecision, action contract.Action, res contract.ActionResult) error {
	if err := s.outbox.recordActionOutcome(ctx, res, s.nowUTC(res.RecordedAt), true); err != nil {
		return err
	}
	_ = s.index.ReconcileActionResult(dec.SwarmID, res)
	s.recordWakeOutcomeInIndex(dec, action, res)
	s.receiptAdvice.record(dec, action, res, s.nowUTC(res.RecordedAt))
	_ = s.evidence.RecordActionResult(ctx, res)
	return nil
}

func (s *Service) persistAndRecordFencedActionResultLocked(ctx context.Context, dec CommittedDecision, action contract.Action, res contract.ActionResult, expectedAttempts int, expectedReservationID string) error {
	if err := s.outbox.recordActionOutcomeFenced(ctx, res, expectedAttempts, expectedReservationID, s.nowUTC(res.RecordedAt), true); err != nil {
		return err
	}
	_ = s.index.ReconcileActionResult(dec.SwarmID, res)
	s.recordWakeOutcomeInIndex(dec, action, res)
	s.receiptAdvice.record(dec, action, res, s.nowUTC(res.RecordedAt))
	_ = s.evidence.RecordActionResult(ctx, res)
	return nil
}

func (s *Service) recordWakeOutcomeInIndex(dec CommittedDecision, action contract.Action, res contract.ActionResult) {
	if s.index == nil {
		return
	}
	if (action.Kind != contract.ActionWakeMember && action.Kind != contract.ActionAssignMember) ||
		action.Subject.GroupID == "reviewers-main" || len(action.Params.ReviewTaskNames) > 0 {
		return
	}
	planHead := strings.TrimSpace(dec.Batch.ExpectedPlanHead)
	if planHead == "" {
		planHead = strings.TrimSpace(dec.Snapshot.PlanHead)
	}
	if planHead == "" {
		return
	}
	targets := action.Params.AssignTaskNames
	if len(targets) == 0 && action.Subject.TaskName != "" {
		targets = []string{action.Subject.TaskName}
	}
	_, gens := collective.WakeSignatureForTasks(dec.Snapshot, targets)
	_ = s.index.RecordWakeOutcome(dec.SwarmID, planHead, gens, res)
}

func (s *Service) authorizeActionLocked(
	ctx context.Context,
	swarmID string,
	snap contract.DecisionSnapshot,
	action contract.Action,
	live contract.LiveRevisionState,
) error {
	// Mirror collective/deterministic.go: distinguish explicitly configured 0%
	// budget/quota exhaustion from an unconfigured zero-value QuotaSnapshot.
	quotaConfigured := snap.QuotaRev > 0 || snap.Quota.QuotaRev > 0 ||
		snap.Quota.BudgetRemainingPct > 0 || snap.Quota.QuotaRemainingPct > 0
	budgetExhausted := quotaConfigured && snap.Quota.BudgetRemainingPct == 0
	quotaExhausted := quotaConfigured && snap.Quota.QuotaRemainingPct == 0
	withinBudget := !budgetExhausted && !quotaExhausted
	withinScope := true
	s.extrasMu.RLock()
	if ex, ok := s.evalExtras[swarmID]; ok {
		withinScope = ex.withinScope
	}
	s.extrasMu.RUnlock()

	activeRewrite := isActionRewritingActiveLease(action, live)
	grantedMode, err := contract.CheckActionAuthority(action.Kind, s.actorRole, withinBudget, withinScope, activeRewrite)
	if err != nil {
		return err
	}
	if grantedMode == contract.AuthorityProposalOnly && action.AuthorityMode == contract.AuthorityAutoApply {
		return fmt.Errorf("%w: action %s (%s) requires proposal_only authority", contract.ErrAuthorityDenied, action.ActionID, action.Kind)
	}
	if s.authorizer != nil {
		if err := s.authorizer.AuthorizeAction(ctx, swarmID, s.actorRole, snap, action, live); err != nil {
			return err
		}
	}
	if s.ownership.LocalReview != nil && s.ownership.LocalReview.AuthorizeGate != nil {
		if err := s.ownership.LocalReview.AuthorizeGate(ctx, swarmID, action, snap); err != nil {
			return err
		}
	}
	return nil
}

// batchRevisionTracker tracks revisions legitimately advanced by earlier
// ApplyApplied actions inside the SAME serialized DecisionBatch so sequential
// actions in Phase 1..7 do not falsely trip staleness while external concurrent
// drift is still caught immediately.
type batchRevisionTracker struct {
	basePlanHead     string
	curPlanHead      string
	baseWorkforceRev uint64
	curWorkforceRev  uint64
	baseDemandRev    uint64
	curDemandRev     uint64
}

func newBatchRevisionTracker(snap contract.DecisionSnapshot) *batchRevisionTracker {
	return &batchRevisionTracker{
		basePlanHead:     snap.PlanHead,
		curPlanHead:      snap.PlanHead,
		baseWorkforceRev: snap.WorkforceRev,
		curWorkforceRev:  snap.WorkforceRev,
		baseDemandRev:    snap.DemandRev,
		curDemandRev:     snap.DemandRev,
	}
}

func (t *batchRevisionTracker) recordApplied(res contract.ActionResult) {
	if res.ResultingPlanHead != "" {
		t.curPlanHead = res.ResultingPlanHead
	}
	if res.ResultingWorkforceRev > t.curWorkforceRev {
		t.curWorkforceRev = res.ResultingWorkforceRev
	}
	if res.ResultingDemandRev > t.curDemandRev {
		t.curDemandRev = res.ResultingDemandRev
	}
}

func (t *batchRevisionTracker) adjustPreconditions(a contract.Action) contract.Action {
	cp := a
	if cp.Preconditions.ExpectedPlanHead != "" && cp.Preconditions.ExpectedPlanHead == t.basePlanHead && t.curPlanHead != "" {
		cp.Preconditions.ExpectedPlanHead = t.curPlanHead
	}
	if cp.Preconditions.ExpectedWorkforceRev > 0 && cp.Preconditions.ExpectedWorkforceRev == t.baseWorkforceRev && t.curWorkforceRev > 0 {
		cp.Preconditions.ExpectedWorkforceRev = t.curWorkforceRev
	}
	if cp.Preconditions.ExpectedDemandRev > 0 && cp.Preconditions.ExpectedDemandRev == t.baseDemandRev && t.curDemandRev > 0 {
		cp.Preconditions.ExpectedDemandRev = t.curDemandRev
	}
	return cp
}

func mergeSplitHints(existing []contract.SplitCandidateHint, cog *contract.CogitoObservation) []contract.SplitCandidateHint {
	out := slices.Clone(existing)
	if cog == nil || len(cog.SplitCandidates) == 0 {
		return out
	}
	seen := make(map[string]struct{}, len(out))
	for _, sc := range out {
		seen[sc.CandidateID] = struct{}{}
	}
	for _, sc := range cog.SplitCandidates {
		if sc.CandidateID == "" {
			continue
		}
		if _, dup := seen[sc.CandidateID]; !dup {
			seen[sc.CandidateID] = struct{}{}
			out = append(out, sc)
		}
	}
	return out
}

func failedDependency(deps []string, status map[string]contract.ActionApplyStatus) (bool, string, contract.ActionApplyStatus) {
	for _, dep := range deps {
		if st, ok := status[dep]; ok && st != contract.ApplyApplied {
			return true, dep, st
		}
	}
	return false, "", ""
}

func isActionRewritingActiveLease(action contract.Action, live contract.LiveRevisionState) bool {
	if action.Preconditions.RequiresLeaseStopped && action.Subject.TaskName != "" && live.ActiveLeases[action.Subject.TaskName] {
		return true
	}
	if action.Kind == contract.ActionSplitTask && action.Params.Split != nil {
		if action.Params.Split.RewritesActiveLease || live.ActiveLeases[action.Params.Split.ParentTaskName] {
			return true
		}
	}
	if action.Kind == contract.ActionMergeTasks && action.Params.Merge != nil {
		for _, src := range action.Params.Merge.SourceTaskNames {
			if live.ActiveLeases[src] {
				return true
			}
		}
	}
	return false
}

func reasonForPreconditionError(err error) contract.ReasonCode {
	switch {
	case errors.Is(err, contract.ErrStalePlanHead):
		return contract.ReasonStalePlanHead
	case errors.Is(err, contract.ErrStaleWorkforceRevision):
		return contract.ReasonStaleWorkforceRev
	case errors.Is(err, contract.ErrStaleDemandRevision):
		return contract.ReasonStaleDemandRevision
	case errors.Is(err, contract.ErrStalePoolRevision):
		return contract.ReasonStalePoolRevision
	case errors.Is(err, contract.ErrStaleTaskGeneration):
		return contract.ReasonStaleLeaseGeneration
	case errors.Is(err, contract.ErrActiveLeaseRewrite):
		return contract.ReasonAuthorityExceeded
	default:
		return contract.ReasonStaleAuthority
	}
}

func normalizeActionResult(decisionID, actionID string, res contract.ActionResult, nowUTC time.Time) contract.ActionResult {
	if res.DecisionID == "" {
		res.DecisionID = decisionID
	}
	if res.ActionID == "" {
		res.ActionID = actionID
	}
	if res.RecordedAt.IsZero() {
		res.RecordedAt = nowUTC
	}
	if !res.Status.Valid() {
		res.Status = contract.ApplyUnknown
	}
	if !res.Reason.Valid() {
		if res.Status == contract.ApplyApplied {
			res.Reason = contract.ReasonOK
		} else {
			res.Reason = contract.ReasonUnknownResult
		}
	}
	return res
}

func committedDirectionOf(actions []contract.Action) string {
	dir := ""
	for _, a := range actions {
		switch a.Kind {
		case contract.ActionContract, contract.ActionRetireMember:
			return "contract"
		case contract.ActionExpand, contract.ActionWakeMember, contract.ActionAssignMember, contract.ActionStartVerification:
			if dir == "" {
				dir = "expand"
			}
		case contract.ActionYield:
			if dir == "" {
				dir = "yield"
			}
		}
	}
	return dir
}

func rebaseTriggerEventID(baseEventID string, rebaseIdx int) string {
	return fmt.Sprintf("%s#rebase:%d", baseEventID, rebaseIdx)
}

func baseTriggerEventID(triggerEventID string) string {
	if idx := strings.Index(triggerEventID, "#rebase:"); idx > 0 {
		return triggerEventID[:idx]
	}
	return triggerEventID
}

func buildCycleResultFromOutbox(
	dec CommittedDecision,
	rows []OutboxActionRecord,
	dup bool,
	recovered bool,
	nonTurn bool,
	rebasedFromID string,
) TurnCycleResult {
	results := make([]contract.ActionResult, 0, len(rows))
	partial := false
	stale := dec.Status == DecisionStaleRebased || dec.Status == DecisionStalePendingRebase || dec.Status == DecisionStaleExhausted
	for _, r := range rows {
		if r.Result != nil {
			results = append(results, *r.Result)
			if r.Result.Status == contract.ApplyRejected || r.Result.Status == contract.ApplyUnknown {
				partial = true
			}
			if r.Result.Status == contract.ApplyStale {
				stale = true
			}
		}
	}
	return TurnCycleResult{
		SwarmID:        dec.SwarmID,
		TriggerEventID: baseTriggerEventID(dec.TriggerEventID),
		TriggerPhase:   dec.Snapshot.TriggerPhase,
		Duplicate:      dup,
		Recovered:      recovered,
		NonTurnTrigger: nonTurn,
		RebaseCount:    dec.RebaseCount,
		DecisionStatus: dec.Status,
		Snapshot:       dec.Snapshot,
		Batch:          dec.Batch,
		ActionResults:  results,
		PartialFailure: partial,
		StaleDetected:  stale,
		RebasedFromID:  rebasedFromID,
	}
}
