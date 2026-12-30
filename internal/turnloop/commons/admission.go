package commons

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Submit authenticates, deduplicates, validates, queues, and (when AutoAdmit is
// enabled) immediately attempts to admit one physical execution request.
func (s *Service) Submit(ctx context.Context, req contract.ExecutionRequest) (contract.SubmitReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := req.Validate(); err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonImpossibleProfile}, err
	}
	canonKey, err := req.Key.CanonicalKey()
	if err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonStaleAuthority}, err
	}
	reqDigest, err := req.NormalizedDigest()
	if err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonImpossibleProfile}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonOwnerUnavailable},
			fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	if req.Key.Authority.PoolID != s.meta.PoolID {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, EventCursor: s.meta.NextEventSeq, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: %w: got %q want %q", contract.ErrStaleAuthority, ErrPoolMismatch, req.Key.Authority.PoolID, s.meta.PoolID)
	}

	// Idempotent replay / conflict detection MUST run before deadline,
	// incarnation, or capacity checks so lost replies and terminal replays
	// always return the authoritative committed record or ErrRequestConflict.
	if existing, found, err := loadExecByCanonKey(ctx, s.db, canonKey); err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonOwnerUnavailable}, err
	} else if found {
		if err := req.CheckIdempotentOrConflict(existing.RequestDigest); err != nil {
			return contract.SubmitReceipt{
				Status:      contract.SubmitDenied,
				TicketID:    existing.TicketID,
				State:       existing.State,
				EventCursor: s.meta.NextEventSeq,
				Reason:      contract.ReasonRequestConflict,
			}, err
		}
		reason := existing.WaitReason
		if reason == "" {
			reason = contract.ReasonOK
		}
		return contract.SubmitReceipt{
			Status:      contract.SubmitExisting,
			TicketID:    existing.TicketID,
			State:       existing.State,
			EventCursor: s.meta.NextEventSeq,
			Reason:      reason,
			Grant:       cloneGrantPtr(existing.Grant),
			Terminal:    cloneReceiptPtr(existing.TerminalReceipt),
		}, nil
	}

	if req.Key.Authority.PoolIncarnation != s.meta.PoolIncarnation {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, EventCursor: s.meta.NextEventSeq, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: %w: got %q want %q", contract.ErrStaleAuthority, ErrIncarnationMismatch, req.Key.Authority.PoolIncarnation, s.meta.PoolIncarnation)
	}
	if s.storageFault || s.meta.Cordoned {
		reason := s.effectiveCordonReasonLocked()
		return contract.SubmitReceipt{Status: contract.SubmitDenied, EventCursor: s.meta.NextEventSeq, Reason: reason},
			fmt.Errorf("%w: pool cordoned (%s)", contract.ErrPoolCordoned, reason)
	}
	if s.meta.ReconcileRequired {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, EventCursor: s.meta.NextEventSeq, Reason: contract.ReasonOwnerUnavailable},
			fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrReconcileRequired)
	}
	if s.meta.StorageHighWater {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, EventCursor: s.meta.NextEventSeq, Reason: contract.ReasonPoolCordoned},
			fmt.Errorf("%w: %w", contract.ErrPoolCordoned, ErrStorageHighWater)
	}

	// Validate against registered operator-reviewed profiles when configured.
	if len(s.profiles) > 0 {
		if err := s.validateAgainstProfilesLocked(req); err != nil {
			return contract.SubmitReceipt{Status: contract.SubmitDenied, EventCursor: s.meta.NextEventSeq, Reason: contract.ReasonImpossibleProfile}, err
		}
	}

	// Reject profiles that can never fit the pool envelope.
	if fits, _ := req.Vector.FitsIn(s.meta.Envelope.Effective); !fits {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, EventCursor: s.meta.NextEventSeq, Reason: contract.ReasonImpossibleProfile},
			fmt.Errorf("%w: request vector exceeds pool effective envelope", contract.ErrInvalidProfile)
	}

	// Strict enforcement modes require an explicit physical accelerator device
	// mapping before issuing any accelerator grant; commons never fabricates
	// host physical ordinals from model-local Fabrica DeviceIDs.
	if isStrictEnforcementMode(s.enforcementMode) && len(req.Vector.Accelerators) > 0 && !s.hasCompleteDeviceMapLocked() {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, EventCursor: s.meta.NextEventSeq, Reason: contract.ReasonImpossibleProfile},
			fmt.Errorf("%w: %w: strict enforcement mode %q requires explicit accelerator_device_map for accelerator requests", contract.ErrInvalidGrant, ErrDeviceMappingAmbiguous, s.enforcementMode)
	}

	nowUTC := s.clock.NowUTC()
	nowBoot := s.clock.BootElapsed()
	if nowUTC.IsZero() || nowBoot < 0 {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, EventCursor: s.meta.NextEventSeq, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: invalid live clock reading", contract.ErrClockJumpDetected)
	}
	if !deadlineReachable(req, nowUTC, nowBoot) {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, EventCursor: s.meta.NextEventSeq, Reason: contract.ReasonDeadlineUnreachable},
			fmt.Errorf("%w: execution request deadline already unreachable", contract.ErrStaleAuthority)
	}

	// Enforce bounded queue depth.
	var queuedCount int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM executions WHERE state = 'queued'`).Scan(&queuedCount); err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonOwnerUnavailable},
			fmt.Errorf("%w: count queued: %v", ErrStorageFailure, err)
	}
	if queuedCount >= s.limits.MaxQueueDepth {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, EventCursor: s.meta.NextEventSeq, Reason: contract.ReasonQueueFull},
			fmt.Errorf("%w: queue depth %d reached limit %d", contract.ErrOwnerUnavailable, queuedCount, s.limits.MaxQueueDepth)
	}

	// Single-flight coalescing ONLY within the same authenticated runner,
	// principal, root, scope, recipe, input snapshot, and profile (never
	// cross-runner sharing in v1 per Revision 5 §4:191).
	sponsorKey := ""
	waitReason := contract.ReasonWaitingCapacity
	if req.CacheEligible && strings.TrimSpace(req.SingleFlightKey) != "" {
		sponsor, err := s.findSingleFlightSponsorLocked(ctx, req)
		if err != nil {
			return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonOwnerUnavailable}, err
		}
		if sponsor != nil {
			sponsorKey = sponsor.CanonKey
			waitReason = contract.ReasonCoalescedFollower
		}
	}

	nextMeta := s.meta
	nextMeta.NextQueueSeq++
	nextMeta.PoolRev++
	ticketID := fmt.Sprintf("tkt-%010d", nextMeta.NextQueueSeq)

	swarmID := req.Key.Authority.SwarmID
	if swarmID == "" {
		swarmID = req.Key.Authority.RootSwarmID
	}

	row := &execRow{
		CanonKey:        canonKey,
		TicketID:        ticketID,
		PoolIncarnation: nextMeta.PoolIncarnation,
		Key:             req.Key,
		RequestDigest:   reqDigest,
		Request:         req,
		RunnerID:        req.Key.Authority.RunnerID,
		RootSwarmID:     req.Key.Authority.RootSwarmID,
		SwarmID:         swarmID,
		SingleFlightKey: strings.TrimSpace(req.SingleFlightKey),
		SponsorCanonKey: sponsorKey,
		State:           contract.ExecQueued,
		WaitReason:      waitReason,
		EnqueuedSeq:     nextMeta.NextQueueSeq,
		QueuedAtUTC:     nowUTC,
		QueuedAtBoot:    nowBoot,
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonOwnerUnavailable},
			fmt.Errorf("%w: begin submit tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()

	if err := upsertExecRow(ctx, tx, row); err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonOwnerUnavailable}, err
	}
	evKind := "submitted"
	if sponsorKey != "" {
		evKind = "coalesced_follower"
	}
	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, evKind, canonKey, contract.ExecQueued, waitReason, nowUTC, nil); err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonOwnerUnavailable}, err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonOwnerUnavailable}, err
	}
	if err := s.commitTxLocked(ctx, "submit", tx, nextMeta, nil); err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonOwnerUnavailable}, err
	}

	// If not a coalesced follower and auto-admit is enabled, run admission immediately.
	if sponsorKey == "" && s.autoAdmit && !s.pressure.PauseStarts && !s.isAdmissionBlockedLocked() {
		if _, admitErr := s.admitLoopLocked(ctx); admitErr != nil {
			// If admission hit a terminal replay or cordon/storage error, reload
			// our row and surface the error clearly if our own request failed.
			if errors.Is(admitErr, ErrTerminalReplay) || errors.Is(admitErr, ErrStorageFailure) || errors.Is(admitErr, contract.ErrPoolCordoned) {
				return contract.SubmitReceipt{
					Status:      contract.SubmitPending,
					TicketID:    ticketID,
					State:       contract.ExecQueued,
					EventCursor: s.meta.NextEventSeq,
					Reason:      s.effectiveCordonReasonLocked(),
				}, admitErr
			}
		}
	}

	updated, found, err := loadExecByCanonKey(ctx, s.db, canonKey)
	if err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitPending, TicketID: ticketID, State: contract.ExecQueued, EventCursor: s.meta.NextEventSeq, Reason: waitReason}, err
	}
	if !found {
		return contract.SubmitReceipt{Status: contract.SubmitPending, TicketID: ticketID, State: contract.ExecQueued, EventCursor: s.meta.NextEventSeq, Reason: waitReason}, nil
	}
	rReason := updated.WaitReason
	if updated.State == contract.ExecHeld || rReason == "" {
		rReason = contract.ReasonOK
	}
	return contract.SubmitReceipt{
		Status:      contract.SubmitPending,
		TicketID:    updated.TicketID,
		State:       updated.State,
		EventCursor: s.meta.NextEventSeq,
		Reason:      rReason,
		Grant:       cloneGrantPtr(updated.Grant),
		Terminal:    cloneReceiptPtr(updated.TerminalReceipt),
	}, nil
}

// PublishDemand updates a swarm's monotonic desired concurrency target without
// reserving physical capacity. Contracting a target immediately stops excess
// refills, seals obsolete unstarted holds, and marks excess running jobs as
// draining until individually released (Revision 5 §5:228-235).
func (s *Service) PublishDemand(ctx context.Context, spec contract.DemandSpec) (contract.DemandRevisionOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := spec.Validate(); err != nil {
		return contract.DemandRevisionOutcome{}, err
	}
	digest, err := spec.Digest()
	if err != nil {
		return contract.DemandRevisionOutcome{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return contract.DemandRevisionOutcome{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	if spec.PoolID != s.meta.PoolID {
		return contract.DemandRevisionOutcome{}, fmt.Errorf("%w: %w: got %q want %q", contract.ErrInvalidDecision, ErrPoolMismatch, spec.PoolID, s.meta.PoolID)
	}

	demands, err := loadAllDemands(ctx, s.db)
	if err != nil {
		return contract.DemandRevisionOutcome{}, err
	}
	var current *contract.DemandSpec
	if existing, ok := demands[spec.SwarmID]; ok {
		cp := existing.Clone()
		current = &cp
	}
	outcome, err := contract.CheckDemandRevision(current, spec)
	if err != nil {
		return outcome, err
	}
	if outcome.Status == contract.DemandIdempotentReplay {
		return outcome, nil
	}

	// The controller bumps DemandRev on every cycle. Announce only a change in
	// what is asked for: the poller turns "demand_updated" into a new cycle, so
	// announcing a bare revision bump feeds itself forever.
	changed := true
	if current != nil {
		same := current.Clone()
		same.DemandRev = spec.DemandRev
		sameDigest, err := same.Digest()
		if err != nil {
			return contract.DemandRevisionOutcome{}, err
		}
		changed = sameDigest != digest
	}

	specBytes, err := json.Marshal(spec)
	if err != nil {
		return contract.DemandRevisionOutcome{}, fmt.Errorf("%w: marshal demand: %v", ErrStorageFailure, err)
	}

	nowUTC := s.clock.NowUTC()
	nextMeta := s.meta
	nextMeta.PoolRev++

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contract.DemandRevisionOutcome{}, fmt.Errorf("%w: begin demand tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO demands (swarm_id, pool_id, root_swarm_id, demand_rev, demand_digest, demand_json)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(swarm_id) DO UPDATE SET
			root_swarm_id = excluded.root_swarm_id,
			demand_rev = excluded.demand_rev,
			demand_digest = excluded.demand_digest,
			demand_json = excluded.demand_json`,
		spec.SwarmID, spec.PoolID, spec.RootSwarmID, int64(spec.DemandRev), digest, string(specBytes),
	); err != nil {
		return contract.DemandRevisionOutcome{}, fmt.Errorf("%w: persist demand: %v", ErrStorageFailure, err)
	}

	// Enforce contraction immediately: seal excess unstarted held launches and
	// mark excess running/starting jobs as draining.
	activeRows, err := loadExecsByQuery(ctx, tx,
		`WHERE swarm_id = ? AND state IN ('held','starting','running') ORDER BY enqueued_seq DESC`,
		spec.SwarmID)
	if err != nil {
		return contract.DemandRevisionOutcome{}, err
	}
	if len(activeRows) > spec.DesiredSlots {
		excess := len(activeRows) - spec.DesiredSlots
		// Pass 1: seal unstarted held launches first.
		for _, r := range activeRows {
			if excess == 0 {
				break
			}
			if r.State != contract.ExecHeld {
				continue
			}
			if err := contract.ValidateExecutionTransition(r.State, contract.ExecDraining, contract.TransitionEvidence{GateSealed: true}); err != nil {
				return contract.DemandRevisionOutcome{}, err
			}
			t := nowUTC
			r.GateSealed = true
			r.State = contract.ExecDraining
			r.DrainingAtUTC = &t
			if err := upsertExecRow(ctx, tx, r); err != nil {
				return contract.DemandRevisionOutcome{}, err
			}
			if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "demand_contracted", r.CanonKey, contract.ExecDraining, contract.ReasonOK, nowUTC, nil); err != nil {
				return contract.DemandRevisionOutcome{}, err
			}
			excess--
		}
		// Pass 2: count excess running/starting jobs as draining.
		for _, r := range activeRows {
			if excess == 0 {
				break
			}
			if r.State != contract.ExecRunning && r.State != contract.ExecStarting {
				continue
			}
			if err := contract.ValidateExecutionTransition(r.State, contract.ExecDraining, contract.TransitionEvidence{GateSealed: true}); err != nil {
				return contract.DemandRevisionOutcome{}, err
			}
			t := nowUTC
			r.GateSealed = true
			r.State = contract.ExecDraining
			r.DrainingAtUTC = &t
			if err := upsertExecRow(ctx, tx, r); err != nil {
				return contract.DemandRevisionOutcome{}, err
			}
			if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "demand_contracted", r.CanonKey, contract.ExecDraining, contract.ReasonOK, nowUTC, nil); err != nil {
				return contract.DemandRevisionOutcome{}, err
			}
			excess--
		}
	}

	if changed {
		if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "demand_updated", "", "", contract.ReasonOK, nowUTC, nil); err != nil {
			return contract.DemandRevisionOutcome{}, err
		}
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return contract.DemandRevisionOutcome{}, err
	}
	if err := s.commitTxLocked(ctx, "publish_demand", tx, nextMeta, nil); err != nil {
		return contract.DemandRevisionOutcome{}, err
	}

	if s.autoAdmit && !s.pressure.PauseStarts && !s.isAdmissionBlockedLocked() {
		_, _ = s.admitLoopLocked(ctx)
	}
	return outcome, nil
}

// AdmitNext explicitly runs the deterministic admission pump against all
// eligible queued work that fits currently available union capacity.
func (s *Service) AdmitNext(ctx context.Context) ([]contract.ComputeGrant, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	if s.storageFault || s.meta.Cordoned {
		return nil, fmt.Errorf("%w: pool cordoned (%s)", contract.ErrPoolCordoned, s.effectiveCordonReasonLocked())
	}
	if s.meta.ReconcileRequired {
		return nil, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrReconcileRequired)
	}
	if s.meta.StorageHighWater {
		return nil, fmt.Errorf("%w: %w", contract.ErrPoolCordoned, ErrStorageHighWater)
	}
	if s.pressure.PauseStarts {
		return nil, nil
	}
	return s.admitLoopLocked(ctx)
}

func (s *Service) admitLoopLocked(ctx context.Context) ([]contract.ComputeGrant, error) {
	var grants []contract.ComputeGrant
	for {
		if s.isAdmissionBlockedLocked() || s.pressure.PauseStarts {
			return grants, nil
		}

		queued, err := loadExecsByQuery(ctx, s.db, `WHERE state = 'queued' AND sponsor_canon_key = '' ORDER BY enqueued_seq ASC`)
		if err != nil {
			return grants, err
		}
		if len(queued) == 0 {
			return grants, nil
		}

		nowUTC := s.clock.NowUTC()
		nowBoot := s.clock.BootElapsed()
		if nowUTC.IsZero() || nowBoot < 0 {
			return grants, contract.ErrClockJumpDetected
		}

		// Close any queued entries whose deadlines already elapsed.
		var liveQueued []*execRow
		for _, q := range queued {
			if !deadlineReachable(q.Request, nowUTC, nowBoot) {
				if err := s.closeQueuedExpiredLocked(ctx, q, nowUTC, nowBoot); err != nil {
					return grants, err
				}
				continue
			}
			liveQueued = append(liveQueued, q)
		}
		if len(liveQueued) == 0 {
			return grants, nil
		}

		unsettled, err := loadExecsByQuery(ctx, s.db, `WHERE state IN ('held','starting','running','draining','quarantined')`)
		if err != nil {
			return grants, err
		}
		demands, err := loadAllDemands(ctx, s.db)
		if err != nil {
			return grants, err
		}

		stagedCheck, err := s.stageSchedulerLocked()
		if err != nil {
			return grants, err
		}
		stagedCheck.Expire()
		activeRes := stagedCheck.ListReservations(true)

		fabricaActive, unsettledHolds, buildErr := buildHeldEntriesFromSlice(activeRes, unsettled)
		if buildErr != nil {
			_ = s.cordonLocked(ctx, contract.ReasonPoolCordoned)
			return grants, buildErr
		}
		heldUnion, unionErr := contract.ComputeHeldUnion(fabricaActive, unsettledHolds)
		if unionErr != nil {
			_ = s.cordonLocked(ctx, contract.ReasonPoolCordoned)
			return grants, unionErr
		}

		// Compute per-swarm hold counts, active flags, and per-root usage fractions.
		swarmTotalHolds := make(map[string]int)
		swarmActiveNonDraining := make(map[string]int)
		swarmProfileHolds := make(map[string]map[string]int)
		rootCPU := make(map[string]int64)
		rootMem := make(map[string]int64)
		hasExpiredUnsettled := false
		for _, u := range unsettled {
			swarmTotalHolds[u.SwarmID]++
			if u.State == contract.ExecHeld || u.State == contract.ExecStarting || u.State == contract.ExecRunning {
				swarmActiveNonDraining[u.SwarmID]++
			}
			if swarmProfileHolds[u.SwarmID] == nil {
				swarmProfileHolds[u.SwarmID] = make(map[string]int)
			}
			swarmProfileHolds[u.SwarmID][u.Request.ProfileID]++
			if u.Grant != nil {
				rootCPU[u.RootSwarmID] += u.Grant.GrantedVector.CPUMilli
				rootMem[u.RootSwarmID] += u.Grant.GrantedVector.MemoryMiB
			}
		}
		for _, h := range unsettledHolds {
			if h.FabricaExpired {
				hasExpiredUnsettled = true
				break
			}
		}

		// Filter to eligible fitting candidates without head-of-line blocking
		// (Revision 5 §§1.5, 5:230, 6:307 — zero future withholding).
		var candidates []contract.AdmissionCandidate
		rowByKey := make(map[string]*execRow, len(liveQueued))
		waitUpdates := make(map[string]contract.ReasonCode)
		var strictUnmappedErr error

		for _, q := range liveQueued {
			rowByKey[q.CanonKey] = q

			if isStrictEnforcementMode(s.enforcementMode) && len(q.Request.Vector.Accelerators) > 0 && !s.hasCompleteDeviceMapLocked() {
				if q.WaitReason != contract.ReasonImpossibleProfile {
					waitUpdates[q.CanonKey] = contract.ReasonImpossibleProfile
				}
				if strictUnmappedErr == nil {
					strictUnmappedErr = fmt.Errorf("%w: %w: strict enforcement mode %q requires explicit accelerator_device_map for accelerator requests", contract.ErrInvalidGrant, ErrDeviceMappingAmbiguous, s.enforcementMode)
				}
				continue
			}

			if d, hasDemand := demands[q.SwarmID]; hasDemand {
				if d.InputBlocked {
					if q.WaitReason != contract.ReasonWaitingInput {
						waitUpdates[q.CanonKey] = contract.ReasonWaitingInput
					}
					continue
				}
				if swarmTotalHolds[q.SwarmID] >= d.DesiredSlots {
					if q.WaitReason != contract.ReasonWaitingCapacity {
						waitUpdates[q.CanonKey] = contract.ReasonWaitingCapacity
					}
					continue
				}
				if len(d.ProfileCounts) > 0 && swarmProfileHolds[q.SwarmID][q.Request.ProfileID] >= d.ProfileCounts[q.Request.ProfileID] {
					if q.WaitReason != contract.ReasonWaitingCapacity {
						waitUpdates[q.CanonKey] = contract.ReasonWaitingCapacity
					}
					continue
				}
			}

			fits, limiting, _, fitErr := contract.CheckAdmissionFit(s.meta.Envelope.Effective, fabricaActive, unsettledHolds, q.Request.Vector)
			if fitErr != nil {
				_ = s.cordonLocked(ctx, contract.ReasonPoolCordoned)
				return grants, fitErr
			}
			if !fits {
				wr := waitReasonForLimiting(limiting, hasExpiredUnsettled, s.meta.Envelope.Effective, fabricaActive, q.Request.Vector)
				if q.WaitReason != wr {
					waitUpdates[q.CanonKey] = wr
				}
				continue
			}

			cpuFrac := float64(rootCPU[q.RootSwarmID]) / float64(s.meta.Envelope.Effective.CPUMilli)
			memFrac := float64(rootMem[q.RootSwarmID]) / float64(s.meta.Envelope.Effective.MemoryMiB)
			candidates = append(candidates, contract.AdmissionCandidate{
				Request:             q.Request,
				SwarmBlockedCompute: swarmActiveNonDraining[q.SwarmID] == 0,
				InputBlocked:        false,
				RootCPUUsedFrac:     cpuFrac,
				RootMemUsedFrac:     memFrac,
				WaitingSinceBoot:    q.QueuedAtBoot,
				EnqueuedSeq:         q.EnqueuedSeq,
			})
		}

		if len(waitUpdates) > 0 {
			_ = s.persistWaitReasonsLocked(ctx, waitUpdates)
		}
		if len(candidates) == 0 {
			return grants, strictUnmappedErr
		}

		var ranked []contract.AdmissionCandidate
		if s.arbitrator != nil {
			freeVec := subtractVectorsNonNegative(s.meta.Envelope.Effective, heldUnion)
			capSnap := contract.PoolCapacitySnapshot{
				PoolID:          s.meta.PoolID,
				PoolIncarnation: s.meta.PoolIncarnation,
				OwnerEpoch:      s.meta.OwnerEpoch,
				Envelope:        s.meta.Envelope.Effective.Clone(),
				Used:            sumFabricaActiveVector(activeRes),
				HeldUnsettled:   subtractVectorsNonNegative(heldUnion, sumFabricaActiveVector(activeRes)),
				Free:            freeVec,
				Pressure:        s.pressure,
			}
			ranked = s.arbitrator.RankEligibleRequests(capSnap, candidates, s.contention, nowBoot)
		} else {
			ranked = rankEligibleCandidates(candidates, s.contention, nowBoot)
		}

		admittedOne := false
		for _, cand := range ranked {
			ck, err := cand.Request.Key.CanonicalKey()
			if err != nil {
				continue
			}
			row := rowByKey[ck]
			if row == nil {
				continue
			}
			grant, ok, admitErr := s.tryAdmitOneLocked(ctx, row, unsettled, nowUTC, nowBoot)
			if admitErr != nil {
				return grants, admitErr
			}
			if ok {
				grants = append(grants, grant)
				admittedOne = true
				break
			}
		}
		if !admittedOne {
			return grants, strictUnmappedErr
		}
	}
}

func (s *Service) tryAdmitOneLocked(
	ctx context.Context,
	row *execRow,
	unsettled []*execRow,
	nowUTC time.Time,
	nowBoot time.Duration,
) (contract.ComputeGrant, bool, error) {
	// Stage every Fabrica mutation on an isolated scheduler copy so any error
	// or commit failure leaves s.sched completely untouched (Revision 5 §6:309).
	staged, err := s.stageSchedulerLocked()
	if err != nil {
		return contract.ComputeGrant{}, false, err
	}
	staged.Expire()

	fabricaActive, unsettledHolds, buildErr := buildHeldEntriesFromSlice(staged.ListReservations(true), unsettled)
	if buildErr != nil {
		_ = s.cordonLocked(ctx, contract.ReasonPoolCordoned)
		return contract.ComputeGrant{}, false, buildErr
	}
	fits, _, _, fitErr := contract.CheckAdmissionFit(s.meta.Envelope.Effective, fabricaActive, unsettledHolds, row.Request.Vector)
	if fitErr != nil {
		_ = s.cordonLocked(ctx, contract.ReasonPoolCordoned)
		return contract.ComputeGrant{}, false, fitErr
	}
	if !fits {
		return contract.ComputeGrant{}, false, nil
	}

	effTTL, stopUTC, stopBoot, startByUTC, startByBoot, ok := computeGrantWindows(row.Request, nowUTC, nowBoot, s.startWindow)
	if !ok {
		if err := s.closeQueuedExpiredLocked(ctx, row, nowUTC, nowBoot); err != nil {
			return contract.ComputeGrant{}, false, err
		}
		return contract.ComputeGrant{}, false, nil
	}

	fReq := fabrica.ReserveRequest{
		RequestID:       row.CanonKey,
		Owner:           row.RootSwarmID,
		CPUMilli:        row.Request.Vector.CPUMilli,
		MemoryMiB:       row.Request.Vector.MemoryMiB,
		Accelerators:    contractAccelReqsToFabrica(row.Request.Vector.Accelerators),
		TTL:             effTTL,
		AllowedMachines: []string{s.meta.PoolID},
		Preemptible:     false,
	}

	stagedAfter, res, err := reserveExcludingUnsettled(staged, s.meta.PoolID, s.clock, fReq, unsettled, nowUTC)
	if err != nil {
		switch {
		case errors.Is(err, contract.ErrPoolCordoned):
			_ = s.cordonLocked(ctx, contract.ReasonPoolCordoned)
			return contract.ComputeGrant{}, false, err
		case errors.Is(err, fabrica.ErrInsufficientCapacity):
			return contract.ComputeGrant{}, false, nil
		case errors.Is(err, fabrica.ErrBudgetExceeded):
			_ = s.persistWaitReasonsLocked(ctx, map[string]contract.ReasonCode{row.CanonKey: contract.ReasonBudgetExhausted})
			return contract.ComputeGrant{}, false, nil
		case errors.Is(err, fabrica.ErrRequestConflict):
			return contract.ComputeGrant{}, false, fmt.Errorf("%w: fabrica conflict: %v", contract.ErrRequestConflict, err)
		default:
			return contract.ComputeGrant{}, false, fmt.Errorf("%w: fabrica reserve: %v", ErrStorageFailure, err)
		}
	}

	// CRITICAL Revision 5 §2:128 guard: Fabrica Reserve can replay a terminal
	// reservation with Replayed=true and err=nil. NEVER interpret a replayed or
	// non-active reservation as permission to grant or launch!
	if res.Replayed || res.Status != fabrica.StatusActive || res.FenceToken == 0 {
		return contract.ComputeGrant{}, false, fmt.Errorf(
			"%w: %w: reservation %q status=%s replayed=%v",
			contract.ErrStaleAuthority, ErrTerminalReplay, res.ID, res.Status, res.Replayed,
		)
	}
	staged = stagedAfter

	// Extract concrete Fabrica assignments (PoolID, Model, DeviceIDs) —
	// never wildcard demand and never naked VisibleDevices.
	concreteAssigns, assignErr := concreteAssignmentsFromReservation(res, s.meta.PoolID)
	if assignErr != nil {
		_ = s.cordonLocked(ctx, contract.ReasonPoolCordoned)
		return contract.ComputeGrant{}, false, assignErr
	}
	visDevices, visErr := resolveVisibleDevices(concreteAssigns, s.meta.DeviceMap, isStrictEnforcementMode(s.enforcementMode))
	if visErr != nil {
		_ = s.persistWaitReasonsLocked(ctx, map[string]contract.ReasonCode{row.CanonKey: contract.ReasonImpossibleProfile})
		return contract.ComputeGrant{}, false, visErr
	}
	// Guard against concrete (PoolID, Model, DeviceID) or physical ordinal
	// overlap with unsettled holds (including expired-yet-draining scopes).
	overlap, overlapErr := hasConcreteDeviceOverlap(s.meta.PoolID, concreteAssigns, visDevices, unsettled, staged)
	if overlapErr != nil {
		_ = s.cordonLocked(ctx, contract.ReasonPoolCordoned)
		return contract.ComputeGrant{}, false, overlapErr
	}
	if overlap {
		_ = s.persistWaitReasonsLocked(ctx, map[string]contract.ReasonCode{row.CanonKey: contract.ReasonWaitingCleanup})
		return contract.ComputeGrant{}, false, nil
	}

	// Tighten stop window to Fabrica's committed ExpiresAt.
	if res.ExpiresAt.Before(stopUTC) {
		stopUTC = res.ExpiresAt.UTC()
	}
	if startByUTC.After(stopUTC) {
		startByUTC = stopUTC
	}
	if startByBoot > stopBoot {
		startByBoot = stopBoot
	}

	nextState := staged.ExportState()
	stateBytes, err := json.Marshal(nextState)
	if err != nil {
		return contract.ComputeGrant{}, false, fmt.Errorf("%w: marshal staged fabrica state: %v", ErrStorageFailure, err)
	}

	// Bounded storage high-water mark: stop NEW admissions before exceeding
	// snapshot/reservation limits while preserving space for closes & rotation.
	if len(stateBytes) > s.limits.MaxFabricaSnapshotBytes || len(nextState.Reservations) > s.limits.MaxFabricaReservations {
		if hwErr := s.markStorageHighWaterLocked(ctx, nowUTC); hwErr != nil {
			return contract.ComputeGrant{}, false, hwErr
		}
		return contract.ComputeGrant{}, false, nil
	}

	if err := contract.ValidateExecutionTransition(row.State, contract.ExecHeld, contract.TransitionEvidence{}); err != nil {
		return contract.ComputeGrant{}, false, err
	}

	scopeName := s.scopeNamer(s.meta.PoolID, s.meta.PoolIncarnation, s.meta.OwnerEpoch, row.CanonKey, res.ID, res.FenceToken)
	grant := contract.ComputeGrant{
		SchemaVersion:   contract.SchemaVersion,
		Key:             row.Key,
		RequestDigest:   row.RequestDigest,
		OwnerEpoch:      s.meta.OwnerEpoch,
		ReservationID:   res.ID,
		FenceToken:      res.FenceToken,
		GrantedVector:   fabricaReservationVector(res),
		VisibleDevices:  visDevices,
		StartByUTC:      startByUTC,
		StopByUTC:       stopUTC,
		StartByBoot:     startByBoot,
		StopByBoot:      stopBoot,
		BootID:          s.clock.BootID(),
		EnforcementMode: s.enforcementMode,
		ProfileDigest:   row.Request.ProfileDigest,
		ScopeName:       scopeName,
	}
	if err := grant.Validate(); err != nil {
		return contract.ComputeGrant{}, false, err
	}

	heldAt := nowUTC
	nextRow := *row
	nextRow.State = contract.ExecHeld
	nextRow.WaitReason = contract.ReasonOK
	nextRow.OwnerEpoch = s.meta.OwnerEpoch
	nextRow.ReservationID = res.ID
	nextRow.FenceToken = res.FenceToken
	nextRow.ScopeName = scopeName
	nextRow.Grant = &grant
	nextRow.AccelAssignments = concreteAssigns
	nextRow.HeldAtUTC = &heldAt

	nextMeta := s.meta
	nextMeta.PoolRev++
	nextMeta.FabricaStateJSON = string(stateBytes)
	nextMeta.FabricaSnapshotBytes = len(stateBytes)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return contract.ComputeGrant{}, false, fmt.Errorf("%w: begin admit tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()

	if err := upsertExecRow(ctx, tx, &nextRow); err != nil {
		return contract.ComputeGrant{}, false, err
	}
	// Single-charge invariant enforced structurally via PRIMARY KEY(canon_key)
	// and UNIQUE(pool_incarnation, reservation_id) + CHECK(charge_count = 1).
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO charges (
			canon_key, pool_incarnation, reservation_id, root_swarm_id, single_flight_key,
			cost, refund, final_cost, charge_count, charged_at_utc_ns
		) VALUES (?, ?, ?, ?, ?, ?, 0, ?, 1, ?)`,
		nextRow.CanonKey, nextMeta.PoolIncarnation, res.ID, nextRow.RootSwarmID, nextRow.SingleFlightKey,
		res.Cost, res.FinalCost, nowUTC.UnixNano(),
	); err != nil {
		return contract.ComputeGrant{}, false, fmt.Errorf("%w: insert single charge: %v", ErrStorageFailure, err)
	}
	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "grant_issued", nextRow.CanonKey, contract.ExecHeld, contract.ReasonOK, nowUTC, nil); err != nil {
		return contract.ComputeGrant{}, false, err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return contract.ComputeGrant{}, false, err
	}
	if err := s.commitTxLocked(ctx, "admit", tx, nextMeta, staged); err != nil {
		return contract.ComputeGrant{}, false, err
	}
	return grant, true, nil
}

func (s *Service) markStorageHighWaterLocked(ctx context.Context, nowUTC time.Time) error {
	if s.meta.StorageHighWater {
		return nil
	}
	nextMeta := s.meta
	nextMeta.StorageHighWater = true
	nextMeta.PoolRev++
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%w: begin high-water tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()
	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "storage_high_water", "", "", contract.ReasonPoolCordoned, nowUTC, nil); err != nil {
		return err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return err
	}
	return s.commitTxLocked(ctx, "storage_high_water", tx, nextMeta, nil)
}

func (s *Service) closeQueuedExpiredLocked(ctx context.Context, row *execRow, nowUTC time.Time, nowBoot time.Duration) error {
	if err := contract.ValidateExecutionTransition(row.State, contract.ExecClosed, contract.TransitionEvidence{}); err != nil {
		return err
	}
	closedAt := nowUTC
	closedBoot := nowBoot
	rcpt := contract.TerminalReceipt{
		SchemaVersion: contract.SchemaVersion,
		ReceiptID:     "rcpt-expired-" + row.TicketID,
		Key:           row.Key,
		RequestDigest: row.RequestDigest,
		HadGrant:      false,
		FinalState:    contract.ExecClosed,
		Lifecycle: contract.LifecycleTimestamps{
			QueuedAtUTC:  row.QueuedAtUTC,
			ClosedAtUTC:  closedAt,
			ClosedAtBoot: closedBoot,
		},
		TerminationReason:      contract.TerminationNoStart,
		Disposition:            contract.ReasonDeadlineUnreachable,
		Usage:                  contract.ObservedResourceUsage{Known: false},
		TaskAcceptanceSeparate: true,
	}
	if err := rcpt.Validate(); err != nil {
		return err
	}

	nextRow := *row
	nextRow.State = contract.ExecClosed
	nextRow.GateSealed = true
	nextRow.WaitReason = contract.ReasonDeadlineUnreachable
	nextRow.ClosedAtUTC = &closedAt
	nextRow.ClosedAtBoot = &closedBoot
	nextRow.TerminalReceipt = &rcpt
	nextRow.DedupeExpiresUTC = nowUTC.Add(s.limits.DedupeRetentionWindow)

	nextMeta := s.meta
	nextMeta.PoolRev++
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%w: begin expire queued tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()
	if err := upsertExecRow(ctx, tx, &nextRow); err != nil {
		return err
	}
	if err := s.settleFollowersTx(ctx, tx, &nextMeta, row.CanonKey, contract.TerminationNoStart, contract.ReasonDeadlineUnreachable, nowUTC, nowBoot); err != nil {
		return err
	}
	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "queued_expired", row.CanonKey, contract.ExecClosed, contract.ReasonDeadlineUnreachable, nowUTC, &rcpt); err != nil {
		return err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return err
	}
	return s.commitTxLocked(ctx, "expire_queued", tx, nextMeta, nil)
}

func (s *Service) persistWaitReasonsLocked(ctx context.Context, updates map[string]contract.ReasonCode) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for ck, reason := range updates {
		if _, err := tx.ExecContext(ctx, `UPDATE executions SET wait_reason = ? WHERE canon_key = ? AND state = 'queued'`, string(reason), ck); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Service) validateAgainstProfilesLocked(req contract.ExecutionRequest) error {
	prof, ok := s.profiles[req.ProfileID]
	if !ok {
		return fmt.Errorf("%w: %w: unknown profile_id %q", contract.ErrInvalidProfile, ErrProfileMismatch, req.ProfileID)
	}
	if req.ProfileRevision != prof.ProfileRevision {
		return fmt.Errorf("%w: %w: profile %q revision %d != %d", contract.ErrInvalidProfile, ErrProfileMismatch, req.ProfileID, req.ProfileRevision, prof.ProfileRevision)
	}
	wantDigest, err := prof.CanonicalDigest()
	if err != nil {
		return err
	}
	if req.ProfileDigest != wantDigest {
		return fmt.Errorf("%w: %w: profile %q digest mismatch", contract.ErrInvalidProfile, ErrProfileMismatch, req.ProfileID)
	}
	if req.WorkClass != prof.WorkClass {
		return fmt.Errorf("%w: %w: work_class %q != profile %q", contract.ErrInvalidProfile, ErrProfileMismatch, req.WorkClass, prof.WorkClass)
	}
	if !resourceVectorsEqual(req.Vector, prof.Vector) {
		return fmt.Errorf("%w: %w: request vector differs from profile %q", contract.ErrInvalidProfile, ErrProfileMismatch, req.ProfileID)
	}
	if req.MaxRuntime > prof.MaxRuntime {
		return fmt.Errorf("%w: %w: max_runtime %v exceeds profile %q limit %v", contract.ErrInvalidProfile, ErrProfileMismatch, req.MaxRuntime, req.ProfileID, prof.MaxRuntime)
	}
	return nil
}

func (s *Service) findSingleFlightSponsorLocked(ctx context.Context, req contract.ExecutionRequest) (*execRow, error) {
	rows, err := loadExecsByQuery(ctx, s.db,
		`WHERE single_flight_key = ? AND sponsor_canon_key = '' AND state IN ('queued','held','starting','running','draining') ORDER BY enqueued_seq ASC`,
		strings.TrimSpace(req.SingleFlightKey))
	if err != nil {
		return nil, err
	}
	for _, cand := range rows {
		// Strictly same-runner, same-principal, same-root, and exact
		// equivalence digests (no cross-runner result sharing in v1).
		if cand.RunnerID == req.Key.Authority.RunnerID &&
			cand.Key.Authority.OperatorPrincipal == req.Key.Authority.OperatorPrincipal &&
			cand.RootSwarmID == req.Key.Authority.RootSwarmID &&
			cand.Request.PermittedScopeDigest == req.PermittedScopeDigest &&
			cand.Request.RecipeDigest == req.RecipeDigest &&
			cand.Request.InputSnapshotDigest == req.InputSnapshotDigest &&
			cand.Request.ProfileDigest == req.ProfileDigest {
			return cand, nil
		}
	}
	return nil, nil
}

func deadlineReachable(req contract.ExecutionRequest, nowUTC time.Time, nowBoot time.Duration) bool {
	if !nowUTC.Before(req.HardStopUTC) {
		return false
	}
	if !req.LatestStartUTC.IsZero() && !nowUTC.Before(req.LatestStartUTC) {
		return false
	}
	if nowBoot >= req.BootDeadline {
		return false
	}
	if req.Key.Authority.AuthKind == contract.AuthBoundedLocalRun && !nowUTC.Before(req.Key.Authority.RunExpiresAt) {
		return false
	}
	return true
}

func computeGrantWindows(
	req contract.ExecutionRequest,
	nowUTC time.Time,
	nowBoot time.Duration,
	defaultStartWindow time.Duration,
) (effTTL time.Duration, stopUTC time.Time, stopBoot time.Duration, startByUTC time.Time, startByBoot time.Duration, ok bool) {
	if !deadlineReachable(req, nowUTC, nowBoot) {
		return 0, time.Time{}, 0, time.Time{}, 0, false
	}
	remUTC := req.HardStopUTC.Sub(nowUTC)
	if req.Key.Authority.AuthKind == contract.AuthBoundedLocalRun {
		if runRem := req.Key.Authority.RunExpiresAt.Sub(nowUTC); runRem < remUTC {
			remUTC = runRem
		}
	}
	remBoot := req.BootDeadline - nowBoot
	effTTL = min(req.MaxRuntime, min(remUTC, remBoot))
	if effTTL <= 0 {
		return 0, time.Time{}, 0, time.Time{}, 0, false
	}
	// Fabrica requires positive duration (ceiled to >= 1s).
	if effTTL < time.Second {
		effTTL = time.Second
	}
	stopUTC = nowUTC.Add(effTTL)
	if stopUTC.After(req.HardStopUTC) {
		stopUTC = req.HardStopUTC.UTC()
	}
	if req.Key.Authority.AuthKind == contract.AuthBoundedLocalRun && stopUTC.After(req.Key.Authority.RunExpiresAt) {
		stopUTC = req.Key.Authority.RunExpiresAt.UTC()
	}
	stopBoot = nowBoot + effTTL
	if stopBoot > req.BootDeadline {
		stopBoot = req.BootDeadline
	}
	if !nowUTC.Before(stopUTC) || nowBoot >= stopBoot {
		return 0, time.Time{}, 0, time.Time{}, 0, false
	}

	sw := min(defaultStartWindow, effTTL)
	startByUTC = nowUTC.Add(sw)
	if !req.LatestStartUTC.IsZero() && req.LatestStartUTC.Before(startByUTC) {
		startByUTC = req.LatestStartUTC.UTC()
	}
	if startByUTC.After(stopUTC) {
		startByUTC = stopUTC
	}
	startByBoot = nowBoot + sw
	if startByBoot > stopBoot {
		startByBoot = stopBoot
	}
	if !nowUTC.Before(startByUTC) || nowBoot >= startByBoot {
		return 0, time.Time{}, 0, time.Time{}, 0, false
	}
	return effTTL, stopUTC, stopBoot, startByUTC, startByBoot, true
}

func waitReasonForLimiting(limiting string, hasExpiredUnsettled bool, envelope contract.ResourceVector, fabricaActive []contract.HeldEntry, demand contract.ResourceVector) contract.ReasonCode {
	if hasExpiredUnsettled {
		if fitsWithoutExpired, _, _, err := contract.CheckAdmissionFit(envelope, fabricaActive, nil, demand); err == nil && fitsWithoutExpired {
			return contract.ReasonWaitingCleanup
		}
	}
	switch {
	case limiting == "cpu_milli":
		return contract.ReasonWaitingCPU
	case limiting == "memory_mib":
		return contract.ReasonWaitingMemory
	case strings.HasPrefix(limiting, "accelerator"):
		return contract.ReasonWaitingAccelerator
	default:
		return contract.ReasonWaitingCapacity
	}
}

// rankEligibleCandidates implements Revision 5 §5:281-283 deterministic
// progress-based contention ranking when no external WorkforceArbitrator is
// injected.
func rankEligibleCandidates(candidates []contract.AdmissionCandidate, policy contract.ContentionPolicy, nowBoot time.Duration) []contract.AdmissionCandidate {
	type scored struct {
		cand  contract.AdmissionCandidate
		rank  int
		score float64
	}
	items := make([]scored, 0, len(candidates))
	for _, c := range candidates {
		wait := max(time.Duration(0), nowBoot-c.WaitingSinceBoot)
		effBand, err := policy.EffectiveBand(c.Request.PriorityBand, wait, c.InputBlocked)
		if err != nil {
			effBand = c.Request.PriorityBand
		}
		expScore, err := policy.ExpansionScore(c.RootCPUUsedFrac, c.RootMemUsedFrac, effBand)
		if err != nil {
			expScore = 1e9
		}
		items = append(items, scored{
			cand:  c,
			rank:  effBand.Rank(),
			score: expScore,
		})
	}
	slices.SortFunc(items, func(a, b scored) int {
		if a.cand.Request.DependencyUnlocking != b.cand.Request.DependencyUnlocking {
			if a.cand.Request.DependencyUnlocking {
				return -1
			}
			return 1
		}
		if a.cand.SwarmBlockedCompute != b.cand.SwarmBlockedCompute {
			if a.cand.SwarmBlockedCompute {
				return -1
			}
			return 1
		}
		if a.rank != b.rank {
			if a.rank > b.rank {
				return -1
			}
			return 1
		}
		if a.score != b.score {
			if a.score < b.score {
				return -1
			}
			return 1
		}
		if a.cand.EnqueuedSeq < b.cand.EnqueuedSeq {
			return -1
		}
		if a.cand.EnqueuedSeq > b.cand.EnqueuedSeq {
			return 1
		}
		return 0
	})
	out := make([]contract.AdmissionCandidate, len(items))
	for i, it := range items {
		out[i] = it.cand
	}
	return out
}
