package commons

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Reconcile enumerates live OS scopes via sup (without holding any DB lock),
// invalidates and drains stale prior-epoch or prior-boot holds, quarantines
// scopes with escaped processes, cordons the pool on unknown scopes or
// accounting mismatches, and resumes admission once state is consistent
// (Revision 5 §6:307,316-321).
func (s *Service) Reconcile(ctx context.Context, sup contract.LaunchSupervisor) (ReconcileReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if sup == nil {
		return ReconcileReport{}, fmt.Errorf("%w: launch supervisor is required for reconciliation", ErrInvalidConfig)
	}

	// Phase 1: capture authoritative snapshot under lock, then release before
	// invoking supervisor I/O (never hold DB/service lock across supervisor calls).
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ReconcileReport{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	poolID := s.meta.PoolID
	incarnation := s.meta.PoolIncarnation
	ownerEpoch := s.meta.OwnerEpoch
	liveBootID := s.clock.BootID()
	deviceMap := cloneDeviceMap(s.meta.DeviceMap)

	unsettled, err := loadExecsByQuery(ctx, s.db, `WHERE state IN ('held','starting','running','draining','quarantined') ORDER BY enqueued_seq ASC`)
	if err != nil {
		s.mu.Unlock()
		return ReconcileReport{}, err
	}
	allScopeRows, err := loadExecsByQuery(ctx, s.db, `WHERE scope_name != ''`)
	if err != nil {
		s.mu.Unlock()
		return ReconcileReport{}, err
	}
	stagedCheck, err := s.stageSchedulerLocked()
	if err != nil {
		s.mu.Unlock()
		return ReconcileReport{}, err
	}
	stagedCheck.Expire()
	activeRes := stagedCheck.ListReservations(true)
	s.mu.Unlock()

	knownByScope := make(map[string]*execRow, len(allScopeRows))
	for _, r := range allScopeRows {
		knownByScope[r.ScopeName] = r
	}
	unsettledByRes := make(map[string]*execRow, len(unsettled))
	for _, r := range unsettled {
		if r.ReservationID != "" {
			unsettledByRes[r.ReservationID] = r
		}
	}

	report := ReconcileReport{
		PoolID:          poolID,
		PoolIncarnation: incarnation,
		OwnerEpoch:      ownerEpoch,
		BootID:          liveBootID,
	}

	// Phase 2: enumerate and drain via supervisor WITHOUT holding s.mu or DB tx.
	liveScopes, err := sup.EnumerateScopes(ctx, poolID)
	if err != nil {
		s.mu.Lock()
		_ = s.cordonLocked(ctx, contract.ReasonPoolCordoned)
		s.mu.Unlock()
		report.PoolCordoned = true
		report.CordonReason = contract.ReasonPoolCordoned
		return report, fmt.Errorf("%w: enumerate supervisor scopes: %v", contract.ErrPoolCordoned, err)
	}

	scopeByName := make(map[string]contract.ScopeInspection, len(liveScopes))
	for _, sc := range liveScopes {
		scopeByName[sc.ScopeName] = sc
		_, known := knownByScope[sc.ScopeName]
		if !sc.OwnerKnown || !known {
			report.UnknownScopes = append(report.UnknownScopes, sc.ScopeName)
		}
	}

	for _, res := range activeRes {
		row, known := unsettledByRes[res.ID]
		if !known {
			report.AccountingMismatches = append(report.AccountingMismatches, "fabrica_orphan:"+res.ID)
			continue
		}
		if row.Grant == nil || !resourceVectorsEqual(row.Grant.GrantedVector, fabricaReservationVector(res)) {
			report.AccountingMismatches = append(report.AccountingMismatches, "vector_mismatch:"+res.ID)
		}
		if len(res.Accelerators) > 0 {
			wantAssigns, assignErr := concreteAssignmentsFromReservation(res, poolID)
			if assignErr != nil || !concreteAssignmentsEqual(row.AccelAssignments, wantAssigns) {
				report.AccountingMismatches = append(report.AccountingMismatches, "accel_assignment_mismatch:"+res.ID)
			}
		}
	}
	for _, row := range unsettled {
		if row.Grant == nil {
			continue
		}
		if len(row.Grant.GrantedVector.Accelerators) == 0 {
			if len(row.AccelAssignments) > 0 || len(row.Grant.VisibleDevices) > 0 {
				report.AccountingMismatches = append(report.AccountingMismatches, "unexpected_accel_state:"+row.CanonKey)
			}
			continue
		}
		if err := validateConcreteAssignments(row.AccelAssignments, poolID, row.Grant.GrantedVector); err != nil {
			report.AccountingMismatches = append(report.AccountingMismatches, "missing_accel_assignment:"+row.CanonKey)
			continue
		}
		if len(deviceMap) > 0 {
			wantVis, visErr := resolveVisibleDevices(row.AccelAssignments, deviceMap, false)
			if visErr != nil || !slices.Equal(row.Grant.VisibleDevices, wantVis) {
				report.AccountingMismatches = append(report.AccountingMismatches, "visible_device_mismatch:"+row.CanonKey)
			}
		} else if len(row.Grant.VisibleDevices) > 0 && row.Grant.OwnerEpoch == ownerEpoch {
			report.AccountingMismatches = append(report.AccountingMismatches, "unmapped_visible_devices:"+row.CanonKey)
		}
	}
	report.AccountingMismatches = append(report.AccountingMismatches, findDuplicateUnsettledAssignments(poolID, unsettled)...)

	type reconcileAction struct {
		row         *execRow
		termReason  contract.TerminationReason
		disposition contract.ReasonCode
		evidence    *contract.ScopeEmptyEvidence
		noStart     bool
	}
	var actions []reconcileAction

	for _, row := range unsettled {
		if row.Grant == nil {
			report.AccountingMismatches = append(report.AccountingMismatches, "missing_grant:"+row.CanonKey)
			continue
		}
		bootMismatch := row.Grant.BootID != liveBootID
		if bootMismatch {
			report.RebootDetected = true
		}
		priorEpoch := row.Grant.OwnerEpoch < ownerEpoch
		needsReconcile := priorEpoch || bootMismatch || row.State == contract.ExecDraining || row.State == contract.ExecQuarantined
		if !needsReconcile {
			continue
		}

		insp, inspErr := sup.InspectScope(ctx, row.ScopeName)
		if inspErr != nil {
			// Cannot inspect scope -> quarantine hold safely.
			actions = append(actions, reconcileAction{
				row:         row,
				termReason:  contract.TerminationQuarantined,
				disposition: contract.ReasonQuarantined,
			})
			continue
		}

		neverStarted := row.State == contract.ExecHeld && !row.StartConsumed && !insp.Active && insp.RemainingProcs == 0
		termReason := contract.TerminationResultUnknown
		disp := contract.ReasonUnknownResult
		if neverStarted {
			termReason = contract.TerminationRevoked
			disp = contract.ReasonStaleAuthority
		}

		// Minimal recovery PreparedScope (aligned with Package G).
		ps := contract.PreparedScope{
			ScopeName:       row.ScopeName,
			PoolID:          poolID,
			PoolIncarnation: row.PoolIncarnation,
			BootID:          row.Grant.BootID,
			EnforcementMode: row.Grant.EnforcementMode,
			VerifiedLimits:  row.Grant.GrantedVector.Clone(),
			Grant:           *row.Grant,
		}

		// If the scope never existed in the supervisor (e.g., crash after
		// reservation commit before PrepareScope, or post-reboot when old boot
		// scopes are gone), SealAndDrain may return ErrInvalidGrant (not found).
		// On boot mismatch or unstarted pre-prepare crash with zero remaining
		// procs, verify absence via InspectScope + live epoch bump!
		ev, drainErr := sup.SealAndDrain(ctx, ps, termReason)
		if drainErr == nil && ev.ProvesSafeReuse() {
			evCopy := ev
			actions = append(actions, reconcileAction{
				row:         row,
				termReason:  termReason,
				disposition: disp,
				evidence:    &evCopy,
				noStart:     neverStarted,
			})
			continue
		}

		// Check if scope simply does not exist on host (crash before PrepareScope
		// or post-reboot) and owner epoch already invalidated any delayed start.
		_, listed := scopeByName[row.ScopeName]
		if !listed && !insp.Active && insp.RemainingProcs == 0 && (neverStarted || bootMismatch) {
			method := "reconciled_absent_epoch_fenced"
			if bootMismatch {
				method = "reconciled_post_reboot_absent"
			}
			synth := contract.ScopeEmptyEvidence{
				ScopeName:          row.ScopeName,
				BootID:             liveBootID,
				LaunchGateSealed:   true,
				ScopeEmpty:         true,
				RemainingProcs:     0,
				VerifiedAtUTC:      s.clock.NowUTC(),
				VerifiedAtBoot:     s.clock.BootElapsed(),
				VerificationMethod: method,
			}
			actions = append(actions, reconcileAction{
				row:         row,
				termReason:  termReason,
				disposition: disp,
				evidence:    &synth,
				noStart:     neverStarted,
			})
			continue
		}

		// Escaped cleanup or unverified scope -> quarantine hold.
		var partialEv *contract.ScopeEmptyEvidence
		if ev.ScopeName != "" {
			evCopy := ev
			partialEv = &evCopy
		}
		actions = append(actions, reconcileAction{
			row:         row,
			termReason:  contract.TerminationQuarantined,
			disposition: contract.ReasonQuarantined,
			evidence:    partialEv,
		})
	}

	// Phase 3: apply reconciliation settlements atomically under lock.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return report, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}

	for _, act := range actions {
		closeReq := contract.CloseHoldRequest{
			Caller:            contract.CallerSupervisor,
			Key:               act.row.Key,
			OwnerEpoch:        act.row.Grant.OwnerEpoch,
			ReservationID:     act.row.Grant.ReservationID,
			FenceToken:        act.row.Grant.FenceToken,
			TerminationReason: act.termReason,
			Disposition:       act.disposition,
			Usage:             contract.ObservedResourceUsage{Known: false},
			ScopeEvidence:     act.evidence,
		}
		rcpt, closeErr := s.closeHoldLocked(ctx, act.row.CanonKey, closeReq, false)
		if closeErr != nil {
			return report, closeErr
		}
		switch rcpt.FinalState {
		case contract.ExecClosed:
			if act.noStart {
				report.SealedNoStart = append(report.SealedNoStart, act.row.CanonKey)
			} else {
				report.DrainedAndClosed = append(report.DrainedAndClosed, act.row.CanonKey)
			}
		case contract.ExecQuarantined:
			report.Quarantined = append(report.Quarantined, act.row.CanonKey)
		}
	}

	nowUTC := s.clock.NowUTC()
	nextMeta := s.meta
	nextMeta.ReconcileRequired = false
	nextMeta.LastReconcileAtUTC = nowUTC
	nextMeta.PoolRev++

	if len(report.UnknownScopes) > 0 || len(report.AccountingMismatches) > 0 {
		nextMeta.Cordoned = true
		nextMeta.CordonReason = contract.ReasonPoolCordoned
		report.PoolCordoned = true
		report.CordonReason = contract.ReasonPoolCordoned
	} else {
		// Clean reconciliation clears stale cordon & storage-fault flags.
		nextMeta.Cordoned = false
		nextMeta.CordonReason = ""
		report.PoolCordoned = false
		report.CordonReason = ""
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return report, fmt.Errorf("%w: begin reconcile finalize tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()
	evReason := contract.ReasonOK
	if report.PoolCordoned {
		evReason = contract.ReasonPoolCordoned
	}
	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "reconciled", "", "", evReason, nowUTC, nil); err != nil {
		return report, err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return report, err
	}
	if err := s.commitTxLocked(ctx, "reconcile", tx, nextMeta, nil); err != nil {
		return report, err
	}

	if !report.PoolCordoned && s.autoAdmit && !s.pressure.PauseStarts && !s.isAdmissionBlockedLocked() {
		_, _ = s.admitLoopLocked(ctx)
	}
	return report, nil
}

// RotateIncarnation archives the sealed Fabrica state at a fully drained
// boundary, advances PoolIncarnation and OwnerEpoch, resets the bounded active
// Fabrica snapshot, clears any StorageHighWater cutoff, and retains recent
// terminal execution deduplication keys through DedupeRetentionWindow
// (Revision 5 §6:311). Never silently resets a live pool or erases debt.
func (s *Service) RotateIncarnation(ctx context.Context, newIncarnation string) (RotationResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateIncarnationID(newIncarnation); err != nil {
		return RotationResult{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return RotationResult{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	if newIncarnation == s.meta.PoolIncarnation {
		return RotationResult{}, fmt.Errorf("%w: new incarnation %q matches current incarnation", ErrInvalidConfig, newIncarnation)
	}

	// Refuse rotation unless the pool is completely drained (zero queued or
	// post-reservation executions, zero active Fabrica reservations).
	var nonClosed int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM executions WHERE state != 'closed'`).Scan(&nonClosed); err != nil {
		return RotationResult{}, fmt.Errorf("%w: count non-closed executions: %v", ErrStorageFailure, err)
	}
	if nonClosed > 0 {
		return RotationResult{}, fmt.Errorf("%w: %d non-closed execution(s) remain", ErrNotDrained, nonClosed)
	}

	stagedOld, err := s.stageSchedulerLocked()
	if err != nil {
		return RotationResult{}, err
	}
	stagedOld.Expire()
	if active := stagedOld.ListReservations(true); len(active) > 0 {
		return RotationResult{}, fmt.Errorf("%w: %d active fabrica reservation(s) remain", ErrNotDrained, len(active))
	}

	oldState := stagedOld.ExportState()
	oldStateBytes, err := json.Marshal(oldState)
	if err != nil {
		return RotationResult{}, fmt.Errorf("%w: marshal archived fabrica state: %v", ErrStorageFailure, err)
	}
	sum := sha256.Sum256(oldStateBytes)
	archiveSHA := hex.EncodeToString(sum[:])

	newEnv, err := contract.DerivePoolEnvelope(
		s.meta.PoolID,
		newIncarnation,
		s.meta.Envelope.OperatorCaps,
		s.meta.Envelope.ParentLimits,
	)
	if err != nil {
		return RotationResult{}, err
	}
	freshInv := envelopeToFabricaInventory(newEnv, s.costModel, s.ownerBudgets, s.totalBudget)
	// Preserve strictly monotonic Fabrica sequence/fence numbers across
	// incarnation rotations so prior-incarnation reservation IDs and fence
	// tokens can never collide with new grants.
	freshSched, err := fabrica.RestoreScheduler(fabrica.State{
		Schema:    fabrica.StateSchema,
		Inventory: freshInv,
		NextSeq:   oldState.NextSeq,
	}, fabrica.WithClock(s.clock))
	if err != nil {
		return RotationResult{}, fmt.Errorf("%w: create fresh incarnation scheduler: %v", ErrInvalidConfig, err)
	}
	freshBytes, err := json.Marshal(freshSched.ExportState())
	if err != nil {
		return RotationResult{}, fmt.Errorf("%w: marshal fresh fabrica state: %v", ErrStorageFailure, err)
	}

	nowUTC := s.clock.NowUTC()
	oldInc := s.meta.PoolIncarnation
	nextMeta := s.meta
	nextMeta.PoolIncarnation = newIncarnation
	nextMeta.OwnerEpoch++
	nextMeta.PoolRev++
	nextMeta.Envelope = newEnv
	nextMeta.DeviceMap = cloneDeviceMap(s.meta.DeviceMap)
	nextMeta.StorageHighWater = false
	nextMeta.FabricaStateJSON = string(freshBytes)
	nextMeta.FabricaSnapshotBytes = len(freshBytes)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RotationResult{}, fmt.Errorf("%w: begin rotate tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO incarnation_archives (
			incarnation, owner_epoch, archived_at_utc_ns,
			fabrica_state_json, fabrica_sha256, total_reservations, total_spent
		) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		oldInc, int64(s.meta.OwnerEpoch), nowUTC.UnixNano(),
		string(oldStateBytes), archiveSHA, len(oldState.Reservations), oldState.TotalSpent,
	); err != nil {
		return RotationResult{}, fmt.Errorf("%w: archive incarnation %q: %v", ErrStorageFailure, oldInc, err)
	}

	// Prune only terminal dedupe records whose retention window has expired;
	// keep in-window terminal keys so late retries still replay idempotently.
	pruneRes, err := tx.ExecContext(ctx,
		`DELETE FROM executions WHERE state = 'closed' AND dedupe_expires_utc_ns > 0 AND dedupe_expires_utc_ns <= ?`,
		nowUTC.UnixNano())
	if err != nil {
		return RotationResult{}, fmt.Errorf("%w: prune expired dedupe records: %v", ErrStorageFailure, err)
	}
	prunedRows, _ := pruneRes.RowsAffected()

	var retainedRows int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM executions WHERE state = 'closed'`).Scan(&retainedRows); err != nil {
		return RotationResult{}, fmt.Errorf("%w: count retained dedupe records: %v", ErrStorageFailure, err)
	}

	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "incarnation_rotated", "", "", contract.ReasonOK, nowUTC, nil); err != nil {
		return RotationResult{}, err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return RotationResult{}, err
	}
	if err := s.commitTxLocked(ctx, "rotate_incarnation", tx, nextMeta, freshSched); err != nil {
		return RotationResult{}, err
	}

	return RotationResult{
		PoolID:               nextMeta.PoolID,
		OldIncarnation:       oldInc,
		NewIncarnation:       newIncarnation,
		NewOwnerEpoch:        nextMeta.OwnerEpoch,
		ArchivedStateSHA256:  archiveSHA,
		ArchivedReservations: len(oldState.Reservations),
		ArchivedTotalSpent:   oldState.TotalSpent,
		RetainedDedupeKeys:   retainedRows,
		PrunedDedupeKeys:     int(prunedRows),
		RotatedAtUTC:         nowUTC,
	}, nil
}
