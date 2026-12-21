package commons

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// AuthorizeStart is the sole one-time start-intent visibility boundary
// (Revision 5 §§4, 6). Only CallerSupervisor may invoke it; it rechecks live
// owner epoch, grant tuple, boot identity, suspend-inclusive deadlines, live
// Fabrica fence, and unsealed gate, then durably commits held -> starting
// before returning a single-use StartAuthorization nonce.
func (s *Service) AuthorizeStart(ctx context.Context, req contract.StartAuthorizationRequest) (contract.StartAuthorization, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := contract.CheckCallerAuthority(req.Caller, contract.OpConsumeStart); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonAuthorityExceeded}, err
	}
	canonKey, err := req.Key.CanonicalKey()
	if err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonOwnerUnavailable},
			fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	if s.storageFault || s.meta.Cordoned {
		reason := s.effectiveCordonReasonLocked()
		return contract.StartAuthorization{Authorized: false, Reason: reason},
			fmt.Errorf("%w: cannot authorize start on cordoned pool (%s)", contract.ErrPoolCordoned, reason)
	}
	if s.meta.ReconcileRequired {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonOwnerUnavailable},
			fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrReconcileRequired)
	}

	row, found, err := loadExecByCanonKey(ctx, s.db, canonKey)
	if err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonOwnerUnavailable}, err
	}
	if !found || row.Grant == nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: unknown or ungranted execution key", contract.ErrStaleAuthority)
	}

	// Strict live-epoch and full grant tuple validation (never bare reservation ID).
	if req.OwnerEpoch != s.meta.OwnerEpoch || row.Grant.OwnerEpoch != s.meta.OwnerEpoch {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: stale owner epoch %d (grant=%d live=%d)", contract.ErrStaleAuthority, req.OwnerEpoch, row.Grant.OwnerEpoch, s.meta.OwnerEpoch)
	}
	if row.PoolIncarnation != s.meta.PoolIncarnation {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: stale pool incarnation %q (live=%q)", contract.ErrStaleAuthority, row.PoolIncarnation, s.meta.PoolIncarnation)
	}
	if req.ReservationID != row.Grant.ReservationID || req.FenceToken != row.Grant.FenceToken || req.ScopeName != row.Grant.ScopeName {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: grant authority tuple mismatch", contract.ErrStaleAuthority)
	}

	// Gate seal / one-time start enforcement serialized against Cancel.
	if row.GateSealed {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonSponsorRevoked},
			fmt.Errorf("%w: launch gate sealed before start", contract.ErrLaunchGateSealed)
	}
	if row.StartConsumed || row.State != contract.ExecHeld {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: start already consumed or state=%s", contract.ErrLaunchGateSealed, row.State)
	}

	nowUTC := s.clock.NowUTC()
	bootID := s.clock.BootID()
	bootElapsed := s.clock.BootElapsed()
	if req.BootID != bootID {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: request boot_id=%q live=%q", contract.ErrRebootInvalidated, req.BootID, bootID)
	}
	if err := row.Grant.CheckStartWindow(nowUTC, bootID, bootElapsed); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonDeadlineUnreachable}, err
	}
	if row.Key.Authority.AuthKind == contract.AuthBoundedLocalRun && !nowUTC.Before(row.Key.Authority.RunExpiresAt) {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonDeadlineUnreachable},
			fmt.Errorf("%w: bounded_local_run expired", contract.ErrStaleAuthority)
	}

	// Verify live Fabrica reservation & fence token before authorizing start.
	stagedCheck, err := s.stageSchedulerLocked()
	if err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonOwnerUnavailable}, err
	}
	res, err := stagedCheck.CheckCurrent(row.Grant.ReservationID, row.Grant.FenceToken)
	if err != nil || res.Status != fabrica.StatusActive {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: fabrica reservation %q not current: %v", contract.ErrStaleAuthority, row.Grant.ReservationID, err)
	}

	// Re-verify concrete Fabrica assignments and physical device visibility
	// mapping at the start visibility boundary; fail closed on missing,
	// mismatched, or ambiguous physical mapping under strict launch.
	concreteFromRes, assignErr := concreteAssignmentsFromReservation(res, s.meta.PoolID)
	if assignErr != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonPoolCordoned}, assignErr
	}
	if len(row.Grant.GrantedVector.Accelerators) > 0 || len(concreteFromRes) > 0 {
		if err := validateConcreteAssignments(row.AccelAssignments, s.meta.PoolID, row.Grant.GrantedVector); err != nil {
			return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonPoolCordoned}, err
		}
		if !concreteAssignmentsEqual(row.AccelAssignments, concreteFromRes) {
			return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonPoolCordoned},
				fmt.Errorf("%w: persisted concrete accelerator assignments mismatch live fabrica reservation %q", contract.ErrInvalidGrant, res.ID)
		}
		wantVis, visErr := resolveVisibleDevices(concreteFromRes, s.meta.DeviceMap, isStrictEnforcementMode(s.enforcementMode))
		if visErr != nil {
			return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonImpossibleProfile}, visErr
		}
		if !slices.Equal(row.Grant.VisibleDevices, wantVis) {
			return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonImpossibleProfile},
				fmt.Errorf("%w: %w: grant visible_devices %v does not match resolved mapping %v", contract.ErrInvalidGrant, ErrDeviceMappingAmbiguous, row.Grant.VisibleDevices, wantVis)
		}
	} else if len(row.Grant.VisibleDevices) > 0 {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonImpossibleProfile},
			fmt.Errorf("%w: %w: CPU-only grant carries unexpected visible_devices %v", contract.ErrInvalidGrant, ErrDeviceMappingAmbiguous, row.Grant.VisibleDevices)
	}

	if err := contract.ValidateExecutionTransition(row.State, contract.ExecStarting, contract.TransitionEvidence{GateSealed: false}); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority}, err
	}

	nextMeta := s.meta
	nextMeta.NextNonceSeq++
	nextMeta.PoolRev++
	nonce := fmt.Sprintf("start-nonce-%d-%d-%s", nextMeta.OwnerEpoch, nextMeta.NextNonceSeq, canonKey[:16])

	startingAt := nowUTC
	nextRow := *row
	nextRow.State = contract.ExecStarting
	nextRow.StartConsumed = true
	nextRow.StartNonce = nonce
	nextRow.StartingAtUTC = &startingAt

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonOwnerUnavailable},
			fmt.Errorf("%w: begin authorize_start tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()

	if err := upsertExecRow(ctx, tx, &nextRow); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonOwnerUnavailable}, err
	}
	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "start_authorized", canonKey, contract.ExecStarting, contract.ReasonOK, nowUTC, nil); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonOwnerUnavailable}, err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonOwnerUnavailable}, err
	}
	if err := s.commitTxLocked(ctx, "authorize_start", tx, nextMeta, nil); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonOwnerUnavailable}, err
	}

	return contract.StartAuthorization{
		Authorized:     true,
		Grant:          *cloneGrantPtr(nextRow.Grant),
		Nonce:          nonce,
		AuthorizedAt:   nowUTC,
		AuthorizedBoot: bootElapsed,
		Reason:         contract.ReasonOK,
	}, nil
}

// Cancel idempotently cancels a queued request or seals the launch gate on an
// admitted hold, serialized against AuthorizeStart. Only the owning subscriber
// matching key's authority (PoolID, OperatorPrincipal, RunnerID, RootSwarmID)
// may cancel via Cancel; pool-owner-initiated cancellation uses CancelAsOwner
// with verified CallerPoolOwner authority (Revision 5 §4:189,224).
func (s *Service) Cancel(ctx context.Context, auth contract.CallerAuthority, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := auth.Validate(); err != nil {
		return contract.CancelReceipt{}, fmt.Errorf("%w: invalid cancel caller authority: %v", contract.ErrAuthorityDenied, err)
	}
	if err := key.Validate(); err != nil {
		return contract.CancelReceipt{}, err
	}
	if reason == "" {
		reason = contract.ReasonSponsorRevoked
	}
	if !reason.Valid() {
		return contract.CancelReceipt{}, fmt.Errorf("%w: invalid cancel reason %q", contract.ErrInvalidDecision, reason)
	}
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return contract.CancelReceipt{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return contract.CancelReceipt{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	if !canCancelExecution(auth, key.Authority, s.meta.PoolID) {
		return contract.CancelReceipt{}, fmt.Errorf("%w: caller runner %q cannot cancel key owned by %q", contract.ErrAuthorityDenied, auth.RunnerID, key.Authority.RunnerID)
	}
	return s.cancelLocked(ctx, canonKey, key, reason)
}

// CancelAsOwner performs an owner-initiated cancellation verified strictly
// against CallerKind == CallerPoolOwner and the Fari caller authority matrix.
func (s *Service) CancelAsOwner(ctx context.Context, caller contract.CallerKind, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if caller != contract.CallerPoolOwner {
		return contract.CancelReceipt{}, fmt.Errorf("%w: caller %q cannot perform owner cancel", contract.ErrAuthorityDenied, caller)
	}
	if err := contract.CheckCallerAuthority(caller, contract.OpCancel); err != nil {
		return contract.CancelReceipt{}, err
	}
	if err := key.Validate(); err != nil {
		return contract.CancelReceipt{}, err
	}
	if reason == "" {
		reason = contract.ReasonSponsorRevoked
	}
	if !reason.Valid() {
		return contract.CancelReceipt{}, fmt.Errorf("%w: invalid cancel reason %q", contract.ErrInvalidDecision, reason)
	}
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return contract.CancelReceipt{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return contract.CancelReceipt{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	if key.Authority.PoolID != s.meta.PoolID {
		return contract.CancelReceipt{}, fmt.Errorf("%w: %w: got %q want %q", contract.ErrAuthorityDenied, ErrPoolMismatch, key.Authority.PoolID, s.meta.PoolID)
	}
	return s.cancelLocked(ctx, canonKey, key, reason)
}

func (s *Service) cancelLocked(ctx context.Context, canonKey string, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error) {

	row, found, err := loadExecByCanonKey(ctx, s.db, canonKey)
	if err != nil {
		return contract.CancelReceipt{}, err
	}
	if !found {
		return contract.CancelReceipt{
			ExecutionKey: canonKey,
			State:        contract.ExecClosed,
			GateSealed:   true,
			WasStarted:   false,
			Reason:       reason,
		}, nil
	}

	switch row.State {
	case contract.ExecClosed, contract.ExecQuarantined:
		return contract.CancelReceipt{
			ExecutionKey: canonKey,
			State:        row.State,
			GateSealed:   true,
			WasStarted:   row.StartConsumed,
			Reason:       reason,
		}, nil

	case contract.ExecQueued:
		if err := contract.ValidateExecutionTransition(contract.ExecQueued, contract.ExecClosed, contract.TransitionEvidence{}); err != nil {
			return contract.CancelReceipt{}, err
		}
		nowUTC := s.clock.NowUTC()
		nowBoot := s.clock.BootElapsed()
		closedAt := nowUTC
		closedBoot := nowBoot
		rcpt := contract.TerminalReceipt{
			SchemaVersion: contract.SchemaVersion,
			ReceiptID:     "rcpt-cancel-" + row.TicketID,
			Key:           row.Key,
			RequestDigest: row.RequestDigest,
			HadGrant:      false,
			FinalState:    contract.ExecClosed,
			Lifecycle: contract.LifecycleTimestamps{
				QueuedAtUTC:  row.QueuedAtUTC,
				ClosedAtUTC:  closedAt,
				ClosedAtBoot: closedBoot,
			},
			TerminationReason:      contract.TerminationCancelled,
			Disposition:            reason,
			Usage:                  contract.ObservedResourceUsage{Known: false},
			TaskAcceptanceSeparate: true,
		}
		if err := rcpt.Validate(); err != nil {
			return contract.CancelReceipt{}, err
		}

		nextRow := *row
		nextRow.State = contract.ExecClosed
		nextRow.GateSealed = true
		nextRow.WaitReason = reason
		nextRow.ClosedAtUTC = &closedAt
		nextRow.ClosedAtBoot = &closedBoot
		nextRow.TerminalReceipt = &rcpt
		nextRow.DedupeExpiresUTC = nowUTC.Add(s.limits.DedupeRetentionWindow)

		nextMeta := s.meta
		nextMeta.PoolRev++
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return contract.CancelReceipt{}, fmt.Errorf("%w: begin cancel tx: %v", ErrStorageFailure, err)
		}
		defer tx.Rollback()

		if err := upsertExecRow(ctx, tx, &nextRow); err != nil {
			return contract.CancelReceipt{}, err
		}
		// Follower cancellation only detaches the follower; sponsor revocation
		// closes attached followers with ReasonSponsorRevoked so they may
		// resubmit under new authority (Revision 5 §4:191).
		if row.SponsorCanonKey == "" {
			if err := s.settleFollowersTx(ctx, tx, &nextMeta, canonKey, contract.TerminationRevoked, contract.ReasonSponsorRevoked, nowUTC, nowBoot); err != nil {
				return contract.CancelReceipt{}, err
			}
		}
		if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "cancelled", canonKey, contract.ExecClosed, reason, nowUTC, &rcpt); err != nil {
			return contract.CancelReceipt{}, err
		}
		if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
			return contract.CancelReceipt{}, err
		}
		if err := s.commitTxLocked(ctx, "cancel_queued", tx, nextMeta, nil); err != nil {
			return contract.CancelReceipt{}, err
		}
		return contract.CancelReceipt{
			ExecutionKey: canonKey,
			State:        contract.ExecClosed,
			GateSealed:   true,
			WasStarted:   false,
			Reason:       reason,
		}, nil

	case contract.ExecDraining:
		if row.GateSealed {
			return contract.CancelReceipt{
				ExecutionKey: canonKey,
				State:        contract.ExecDraining,
				GateSealed:   true,
				WasStarted:   row.StartConsumed,
				Reason:       reason,
			}, nil
		}
		// Ensure gate is durably sealed.
		nowUTC := s.clock.NowUTC()
		nextRow := *row
		nextRow.GateSealed = true
		nextMeta := s.meta
		nextMeta.PoolRev++
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return contract.CancelReceipt{}, fmt.Errorf("%w: begin seal draining tx: %v", ErrStorageFailure, err)
		}
		defer tx.Rollback()
		if err := upsertExecRow(ctx, tx, &nextRow); err != nil {
			return contract.CancelReceipt{}, err
		}
		if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "cancel_requested", canonKey, contract.ExecDraining, reason, nowUTC, nil); err != nil {
			return contract.CancelReceipt{}, err
		}
		if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
			return contract.CancelReceipt{}, err
		}
		if err := s.commitTxLocked(ctx, "cancel_draining", tx, nextMeta, nil); err != nil {
			return contract.CancelReceipt{}, err
		}
		return contract.CancelReceipt{
			ExecutionKey: canonKey,
			State:        contract.ExecDraining,
			GateSealed:   true,
			WasStarted:   row.StartConsumed,
			Reason:       reason,
		}, nil

	default:
		// ExecHeld, ExecStarting, ExecRunning: seal gate and enter ExecDraining.
		// Physical capacity is NEVER freed until supervisor proves ScopeEmptyEvidence
		// via CloseHold.
		if err := contract.ValidateExecutionTransition(row.State, contract.ExecDraining, contract.TransitionEvidence{GateSealed: true}); err != nil {
			return contract.CancelReceipt{}, err
		}
		nowUTC := s.clock.NowUTC()
		nowBoot := s.clock.BootElapsed()
		drainingAt := nowUTC
		nextRow := *row
		nextRow.State = contract.ExecDraining
		nextRow.GateSealed = true
		if nextRow.DrainingAtUTC == nil {
			nextRow.DrainingAtUTC = &drainingAt
		}

		nextMeta := s.meta
		nextMeta.PoolRev++
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return contract.CancelReceipt{}, fmt.Errorf("%w: begin cancel active tx: %v", ErrStorageFailure, err)
		}
		defer tx.Rollback()
		if err := upsertExecRow(ctx, tx, &nextRow); err != nil {
			return contract.CancelReceipt{}, err
		}
		if row.SponsorCanonKey == "" {
			if err := s.settleFollowersTx(ctx, tx, &nextMeta, canonKey, contract.TerminationRevoked, contract.ReasonSponsorRevoked, nowUTC, nowBoot); err != nil {
				return contract.CancelReceipt{}, err
			}
		}
		if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "cancel_requested", canonKey, contract.ExecDraining, reason, nowUTC, nil); err != nil {
			return contract.CancelReceipt{}, err
		}
		if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
			return contract.CancelReceipt{}, err
		}
		if err := s.commitTxLocked(ctx, "cancel_active", tx, nextMeta, nil); err != nil {
			return contract.CancelReceipt{}, err
		}
		return contract.CancelReceipt{
			ExecutionKey: canonKey,
			State:        contract.ExecDraining,
			GateSealed:   true,
			WasStarted:   row.StartConsumed,
			Reason:       reason,
		}, nil
	}
}

// ReportScopeState records supervisor lifecycle transitions (starting -> running,
// held|starting|running -> draining, or -> quarantined).
func (s *Service) ReportScopeState(ctx context.Context, update contract.ScopeStateUpdate) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := contract.CheckCallerAuthority(update.Caller, contract.OpReportScopeState); err != nil {
		return err
	}
	if !update.State.Valid() {
		return fmt.Errorf("%w: unknown execution state %q", contract.ErrIllegalTransition, update.State)
	}
	if update.State == contract.ExecClosed {
		return fmt.Errorf("%w: closing a hold requires CloseHold with ScopeEmptyEvidence", contract.ErrScopeNotEmpty)
	}
	canonKey, err := update.Key.CanonicalKey()
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}

	row, found, err := loadExecByCanonKey(ctx, s.db, canonKey)
	if err != nil {
		return err
	}
	if !found || row.Grant == nil {
		return fmt.Errorf("%w: unknown execution or missing grant", contract.ErrStaleAuthority)
	}
	if update.OwnerEpoch != row.Grant.OwnerEpoch ||
		update.ReservationID != row.Grant.ReservationID ||
		update.FenceToken != row.Grant.FenceToken ||
		update.ScopeName != row.Grant.ScopeName {
		return fmt.Errorf("%w: scope state update grant tuple mismatch", contract.ErrStaleAuthority)
	}
	if row.State == update.State {
		return nil
	}

	ev := contract.TransitionEvidence{
		GateSealed: row.GateSealed,
	}
	switch update.State {
	case contract.ExecDraining:
		ev.GateSealed = true
	case contract.ExecQuarantined:
		ev.UnresolvedHold = true
	}
	if err := contract.ValidateExecutionTransition(row.State, update.State, ev); err != nil {
		return err
	}

	observedAt := update.ObservedAtUTC.UTC()
	if observedAt.IsZero() {
		observedAt = s.clock.NowUTC()
	}

	nextRow := *row
	nextRow.State = update.State
	switch update.State {
	case contract.ExecRunning:
		if nextRow.StartedAtUTC == nil {
			t := observedAt
			nextRow.StartedAtUTC = &t
		}
	case contract.ExecDraining:
		nextRow.GateSealed = true
		if nextRow.DrainingAtUTC == nil {
			t := observedAt
			nextRow.DrainingAtUTC = &t
		}
	case contract.ExecQuarantined:
		nextRow.GateSealed = true
	}

	reason := update.Reason
	if reason == "" || !reason.Valid() {
		reason = contract.ReasonOK
		if update.State == contract.ExecQuarantined {
			reason = contract.ReasonQuarantined
		}
	}

	nextMeta := s.meta
	nextMeta.PoolRev++
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%w: begin report_scope_state tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()
	if err := upsertExecRow(ctx, tx, &nextRow); err != nil {
		return err
	}
	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "scope_state", canonKey, update.State, reason, observedAt, nil); err != nil {
		return err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return err
	}
	return s.commitTxLocked(ctx, "report_scope_state", tx, nextMeta, nil)
}

// CloseHold settles a post-reservation hold ONLY when submitted by the trusted
// supervisor. With verified ScopeEmptyEvidence (gate sealed AND scope empty),
// it releases the fenced Fabrica reservation (reconciling already-expired
// leases cleanly), commits the immutable TerminalReceipt, frees union capacity,
// and immediately wakes waiting work. Without valid ScopeEmptyEvidence, it
// transitions the hold to ExecQuarantined without freeing capacity.
func (s *Service) CloseHold(ctx context.Context, req contract.CloseHoldRequest) (contract.TerminalReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := contract.CheckCallerAuthority(req.Caller, contract.OpCloseHold); err != nil {
		return contract.TerminalReceipt{}, err
	}
	if !req.TerminationReason.Valid() {
		return contract.TerminalReceipt{}, fmt.Errorf("%w: invalid termination_reason %q", contract.ErrInvalidReceipt, req.TerminationReason)
	}
	if !req.Disposition.Valid() {
		return contract.TerminalReceipt{}, fmt.Errorf("%w: invalid disposition %q", contract.ErrInvalidReceipt, req.Disposition)
	}
	if err := req.Usage.Validate(); err != nil {
		return contract.TerminalReceipt{}, err
	}
	canonKey, err := req.Key.CanonicalKey()
	if err != nil {
		return contract.TerminalReceipt{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return contract.TerminalReceipt{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	return s.closeHoldLocked(ctx, canonKey, req, true)
}

func (s *Service) closeHoldLocked(ctx context.Context, canonKey string, req contract.CloseHoldRequest, triggerAdmit bool) (contract.TerminalReceipt, error) {
	row, found, err := loadExecByCanonKey(ctx, s.db, canonKey)
	if err != nil {
		return contract.TerminalReceipt{}, err
	}
	if !found || row.Grant == nil {
		return contract.TerminalReceipt{}, fmt.Errorf("%w: unknown execution or missing grant", contract.ErrStaleAuthority)
	}

	// Match the grant's own authority tuple (including its OwnerEpoch, so
	// draining jobs from a prior epoch can still close cleanly after restart).
	if req.OwnerEpoch != row.Grant.OwnerEpoch ||
		req.ReservationID != row.Grant.ReservationID ||
		req.FenceToken != row.Grant.FenceToken {
		return contract.TerminalReceipt{}, fmt.Errorf("%w: close_hold authority tuple mismatch", contract.ErrStaleAuthority)
	}

	// Idempotent replay for already-closed executions.
	if row.State == contract.ExecClosed && row.TerminalReceipt != nil {
		return *cloneReceiptPtr(row.TerminalReceipt), nil
	}

	if req.ScopeEvidence != nil && req.ScopeEvidence.ScopeName != row.Grant.ScopeName {
		return contract.TerminalReceipt{}, fmt.Errorf("%w: scope evidence %q does not match grant scope %q", contract.ErrInvalidReceipt, req.ScopeEvidence.ScopeName, row.Grant.ScopeName)
	}

	nowUTC := s.clock.NowUTC()
	nowBoot := s.clock.BootElapsed()
	if nowUTC.IsZero() || nowBoot < 0 {
		return contract.TerminalReceipt{}, contract.ErrClockJumpDetected
	}

	safeClose := req.ScopeEvidence != nil && req.ScopeEvidence.ProvesSafeReuse() && req.TerminationReason != contract.TerminationQuarantined

	// Unresolved hold -> quarantine, retaining capacity in the admission union.
	if !safeClose {
		if row.State != contract.ExecQuarantined {
			if err := contract.ValidateExecutionTransition(row.State, contract.ExecQuarantined, contract.TransitionEvidence{UnresolvedHold: true}); err != nil {
				return contract.TerminalReceipt{}, err
			}
		}
		termReason := req.TerminationReason
		if termReason == contract.TerminationSucceeded {
			termReason = contract.TerminationQuarantined
		}
		var evCopy *contract.ScopeEmptyEvidence
		if req.ScopeEvidence != nil {
			cp := *req.ScopeEvidence
			evCopy = &cp
		}
		closedAt := nowUTC
		closedBoot := nowBoot
		rcpt := contract.TerminalReceipt{
			SchemaVersion: contract.SchemaVersion,
			ReceiptID:     "rcpt-quarantine-" + row.TicketID,
			Key:           row.Key,
			RequestDigest: row.RequestDigest,
			HadGrant:      true,
			Grant:         cloneGrantPtr(row.Grant),
			FinalState:    contract.ExecQuarantined,
			Lifecycle: contract.LifecycleTimestamps{
				QueuedAtUTC:   row.QueuedAtUTC,
				HeldAtUTC:     row.HeldAtUTC,
				StartingAtUTC: row.StartingAtUTC,
				StartedAtUTC:  row.StartedAtUTC,
				DrainingAtUTC: row.DrainingAtUTC,
				ClosedAtUTC:   closedAt,
				ClosedAtBoot:  closedBoot,
			},
			TerminationReason:      termReason,
			Disposition:            contract.ReasonQuarantined,
			Usage:                  req.Usage,
			ScopeEvidence:          evCopy,
			ExecutionReceiptRef:    req.ExecutionReceiptRef,
			TaskAcceptanceSeparate: true,
		}
		if err := rcpt.Validate(); err != nil {
			return contract.TerminalReceipt{}, err
		}

		nextRow := *row
		nextRow.State = contract.ExecQuarantined
		nextRow.GateSealed = true
		nextRow.TerminalReceipt = &rcpt

		nextMeta := s.meta
		nextMeta.PoolRev++
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return contract.TerminalReceipt{}, fmt.Errorf("%w: begin quarantine tx: %v", ErrStorageFailure, err)
		}
		defer tx.Rollback()
		if err := upsertExecRow(ctx, tx, &nextRow); err != nil {
			return contract.TerminalReceipt{}, err
		}
		if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "hold_quarantined", canonKey, contract.ExecQuarantined, contract.ReasonQuarantined, nowUTC, &rcpt); err != nil {
			return contract.TerminalReceipt{}, err
		}
		if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
			return contract.TerminalReceipt{}, err
		}
		if err := s.commitTxLocked(ctx, "close_hold_quarantine", tx, nextMeta, nil); err != nil {
			return contract.TerminalReceipt{}, err
		}
		return rcpt, nil
	}

	// Gate sealed AND scope verified empty -> validate Fari transitions.
	nextRow := *row
	if nextRow.State == contract.ExecStarting || nextRow.State == contract.ExecRunning {
		if err := contract.ValidateExecutionTransition(nextRow.State, contract.ExecDraining, contract.TransitionEvidence{GateSealed: true}); err != nil {
			return contract.TerminalReceipt{}, err
		}
		if err := contract.ValidateExecutionTransition(contract.ExecDraining, contract.ExecClosed, contract.TransitionEvidence{GateSealed: true, ScopeEmpty: true}); err != nil {
			return contract.TerminalReceipt{}, err
		}
		if nextRow.DrainingAtUTC == nil {
			t := nowUTC
			nextRow.DrainingAtUTC = &t
		}
	} else {
		if err := contract.ValidateExecutionTransition(nextRow.State, contract.ExecClosed, contract.TransitionEvidence{GateSealed: true, ScopeEmpty: true}); err != nil {
			return contract.TerminalReceipt{}, err
		}
	}

	// Stage Fabrica release on an isolated copy. Gracefully reconcile
	// reservations that already expired in Fabrica while the scope was draining.
	staged, err := s.stageSchedulerLocked()
	if err != nil {
		return contract.TerminalReceipt{}, err
	}
	var finalCost, refunded int64
	relRes, relErr := staged.ReleaseFenced(row.Grant.ReservationID, row.Grant.FenceToken)
	switch {
	case relErr == nil:
		finalCost = relRes.FinalCost
		refunded = relRes.Refunded
	case errors.Is(relErr, fabrica.ErrAlreadyExpired) || errors.Is(relErr, fabrica.ErrAlreadyReleased):
		existingRes, ok := staged.Get(row.Grant.ReservationID)
		if !ok || existingRes.FenceToken != row.Grant.FenceToken {
			return contract.TerminalReceipt{}, fmt.Errorf("%w: fabrica reservation %q fence mismatch during terminal reconcile", contract.ErrStaleAuthority, row.Grant.ReservationID)
		}
		finalCost = existingRes.FinalCost
		refunded = existingRes.Refunded
	case errors.Is(relErr, fabrica.ErrFenced):
		return contract.TerminalReceipt{}, fmt.Errorf("%w: %v", contract.ErrStaleAuthority, relErr)
	default:
		return contract.TerminalReceipt{}, fmt.Errorf("%w: release fabrica reservation %q: %v", ErrStorageFailure, row.Grant.ReservationID, relErr)
	}

	closedAt := nowUTC
	if closedAt.Before(row.QueuedAtUTC) {
		// Guard against backward wall-clock jumps while preserving receipt invariants.
		closedAt = row.QueuedAtUTC
	}
	closedBoot := nowBoot
	evCopy := *req.ScopeEvidence
	rcpt := contract.TerminalReceipt{
		SchemaVersion: contract.SchemaVersion,
		ReceiptID:     "rcpt-" + row.TicketID,
		Key:           row.Key,
		RequestDigest: row.RequestDigest,
		HadGrant:      true,
		Grant:         cloneGrantPtr(row.Grant),
		FinalState:    contract.ExecClosed,
		Lifecycle: contract.LifecycleTimestamps{
			QueuedAtUTC:   row.QueuedAtUTC,
			HeldAtUTC:     nextRow.HeldAtUTC,
			StartingAtUTC: nextRow.StartingAtUTC,
			StartedAtUTC:  nextRow.StartedAtUTC,
			DrainingAtUTC: nextRow.DrainingAtUTC,
			ClosedAtUTC:   closedAt,
			ClosedAtBoot:  closedBoot,
		},
		TerminationReason:      req.TerminationReason,
		Disposition:            req.Disposition,
		Usage:                  req.Usage,
		ReservationCost:        finalCost,
		ReservationRefund:      refunded,
		ScopeEvidence:          &evCopy,
		ExecutionReceiptRef:    req.ExecutionReceiptRef,
		TaskAcceptanceSeparate: true,
	}
	if err := rcpt.Validate(); err != nil {
		return contract.TerminalReceipt{}, err
	}

	stateBytes, err := json.Marshal(staged.ExportState())
	if err != nil {
		return contract.TerminalReceipt{}, fmt.Errorf("%w: marshal closed fabrica state: %v", ErrStorageFailure, err)
	}

	nextRow.State = contract.ExecClosed
	nextRow.GateSealed = true
	nextRow.ClosedAtUTC = &closedAt
	nextRow.ClosedAtBoot = &closedBoot
	nextRow.TerminalReceipt = &rcpt
	nextRow.DedupeExpiresUTC = closedAt.Add(s.limits.DedupeRetentionWindow)

	nextMeta := s.meta
	nextMeta.PoolRev++
	nextMeta.FabricaStateJSON = string(stateBytes)
	nextMeta.FabricaSnapshotBytes = len(stateBytes)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contract.TerminalReceipt{}, fmt.Errorf("%w: begin close_hold tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()

	if err := upsertExecRow(ctx, tx, &nextRow); err != nil {
		return contract.TerminalReceipt{}, err
	}
	// Update single-charge row with final settled cost/refund; charge_count stays 1.
	if _, err := tx.ExecContext(ctx, `UPDATE charges SET refund = ?, final_cost = ? WHERE canon_key = ?`, refunded, finalCost, canonKey); err != nil {
		return contract.TerminalReceipt{}, fmt.Errorf("%w: settle single charge: %v", ErrStorageFailure, err)
	}
	if row.SponsorCanonKey == "" {
		followerDisp := contract.ReasonCoalescedFollower
		if req.TerminationReason == contract.TerminationRevoked {
			followerDisp = contract.ReasonSponsorRevoked
		}
		if err := s.settleFollowersTx(ctx, tx, &nextMeta, canonKey, req.TerminationReason, followerDisp, closedAt, closedBoot); err != nil {
			return contract.TerminalReceipt{}, err
		}
	}
	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "capacity_release", canonKey, contract.ExecClosed, req.Disposition, closedAt, &rcpt); err != nil {
		return contract.TerminalReceipt{}, err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return contract.TerminalReceipt{}, err
	}
	// CloseHold is NEVER blocked by StorageHighWater (space reserved for closes).
	if err := s.commitTxLocked(ctx, "close_hold", tx, nextMeta, staged); err != nil {
		return contract.TerminalReceipt{}, err
	}

	// Capacity release immediately reconsiders parked/waiting work without
	// requiring any agent turn (Revision 5 §5:246).
	if triggerAdmit && s.autoAdmit && !s.pressure.PauseStarts && !s.isAdmissionBlockedLocked() {
		_, _ = s.admitLoopLocked(ctx)
	}

	return rcpt, nil
}

func (s *Service) settleFollowersTx(
	ctx context.Context,
	tx sqlQueryer,
	meta *poolMetaRow,
	sponsorCanonKey string,
	termReason contract.TerminationReason,
	disp contract.ReasonCode,
	closedAt time.Time,
	closedBoot time.Duration,
) error {
	followers, err := loadExecsByQuery(ctx, tx, `WHERE sponsor_canon_key = ? AND state != 'closed'`, sponsorCanonKey)
	if err != nil {
		return err
	}
	for _, f := range followers {
		if err := contract.ValidateExecutionTransition(f.State, contract.ExecClosed, contract.TransitionEvidence{}); err != nil {
			return err
		}
		ct := closedAt
		if ct.Before(f.QueuedAtUTC) {
			ct = f.QueuedAtUTC
		}
		cb := closedBoot
		rcpt := contract.TerminalReceipt{
			SchemaVersion: contract.SchemaVersion,
			ReceiptID:     "rcpt-follower-" + f.TicketID,
			Key:           f.Key,
			RequestDigest: f.RequestDigest,
			HadGrant:      false,
			FinalState:    contract.ExecClosed,
			Lifecycle: contract.LifecycleTimestamps{
				QueuedAtUTC:  f.QueuedAtUTC,
				ClosedAtUTC:  ct,
				ClosedAtBoot: cb,
			},
			TerminationReason:      termReason,
			Disposition:            disp,
			Usage:                  contract.ObservedResourceUsage{Known: false},
			ReservationCost:        0,
			ReservationRefund:      0,
			TaskAcceptanceSeparate: true,
		}
		if err := rcpt.Validate(); err != nil {
			return err
		}
		f.State = contract.ExecClosed
		f.GateSealed = true
		f.WaitReason = disp
		f.ClosedAtUTC = &ct
		f.ClosedAtBoot = &cb
		f.TerminalReceipt = &rcpt
		f.DedupeExpiresUTC = ct.Add(s.limits.DedupeRetentionWindow)
		if err := upsertExecRow(ctx, tx, f); err != nil {
			return err
		}
		if _, err := appendEventTx(ctx, tx, meta, s.limits.MaxOutboxEvents, "follower_settled", f.CanonKey, contract.ExecClosed, disp, ct, &rcpt); err != nil {
			return err
		}
	}
	return nil
}

func canCancelExecution(auth, target contract.CallerAuthority, poolID string) bool {
	if auth.PoolID != poolID || target.PoolID != poolID {
		return false
	}
	if auth.OperatorPrincipal == "" || auth.OperatorPrincipal != target.OperatorPrincipal {
		return false
	}
	if auth.RunnerID == "" || auth.RunnerID != target.RunnerID {
		return false
	}
	if auth.RootSwarmID == "" || auth.RootSwarmID != target.RootSwarmID {
		return false
	}
	return true
}
