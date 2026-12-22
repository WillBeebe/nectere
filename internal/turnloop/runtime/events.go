package runtime

import (
	"context"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// TriggerNonTurn explicitly triggers one event-driven opportunity cycle between
// model turns (capacity release, demand change, deadline aging, pressure
// change, or cancellation). It enforces ev.Phase.IsNonTurnTrigger() so parked
// swarms reconsider work without minting model turns or polling loops.
func (s *Service) TriggerNonTurn(ctx context.Context, ev contract.TurnEvent) (TurnCycleResult, error) {
	if !ev.Phase.IsNonTurnTrigger() {
		return TurnCycleResult{}, fmt.Errorf("%w: phase %q is a model turn phase", ErrNonTurnTriggerRequired, ev.Phase)
	}
	return s.ObserveTurnWithResult(ctx, ev)
}

// PollPoolOnce consumes new durable PoolEvents from cfg.PoolOwner.Watch since
// the persisted SQLite cursor for poolID, updates Package H evidence.Store with
// terminal receipts and pool status snapshots, and triggers non-turn
// opportunity cycles for affected parked/active swarms with zero model turns.
//
// MonotonicSeq is allocated strictly per contract.TurnStreamKey
// (Runtime, SessionIncarnation, SwarmID, MemberName) from durable
// turn_observations so multi-swarm fanout and pool OwnerEpoch transitions never
// fabricate false sequence gaps.
func (s *Service) PollPoolOnce(ctx context.Context, poolID string) (PoolPollResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.checkOpen(); err != nil {
		return PoolPollResult{}, err
	}
	if s.poolOwner == nil {
		return PoolPollResult{}, fmt.Errorf("%w: pool owner not configured", ErrInvalidConfig)
	}
	if strings.TrimSpace(poolID) == "" {
		return PoolPollResult{}, fmt.Errorf("%w: pool_id is required", ErrInvalidConfig)
	}

	sinceSeq, _, err := s.outbox.LoadPoolCursor(ctx, poolID)
	if err != nil {
		return PoolPollResult{}, err
	}

	batch, err := s.poolOwner.Watch(ctx, poolID, sinceSeq)
	if err != nil {
		return PoolPollResult{}, err
	}

	res := PoolPollResult{
		PoolID:         poolID,
		SinceSeq:       sinceSeq,
		NextSeq:        batch.NextSeq,
		EventsConsumed: len(batch.Events),
	}

	statusSnap, err := s.poolOwner.Status(ctx)
	if err != nil {
		return res, fmt.Errorf("read pool %q status: %w", poolID, err)
	}
	if err := s.evidence.RecordPoolStatus(ctx, statusSnap); err != nil {
		return res, fmt.Errorf("record pool %q status: %w", poolID, err)
	}
	baseInc := "pool:" + poolID
	if statusSnap.PoolIncarnation != "" {
		baseInc = statusSnap.PoolIncarnation
	}
	defaultEpoch := statusSnap.OwnerEpoch

	var targets []SwarmTarget
	if s.lister != nil {
		targets, err = s.lister.ListSwarmsForPool(ctx, poolID)
		if err != nil {
			return res, err
		}
	}

	if batch.GapSnapshot != nil {
		res.GapSnapshotSeen = true
		if err := s.evidence.RecordPoolStatus(ctx, *batch.GapSnapshot); err != nil {
			return res, fmt.Errorf("record pool %q gap snapshot: %w", poolID, err)
		}
		gapBase := baseInc
		if batch.GapSnapshot.PoolIncarnation != "" {
			gapBase = batch.GapSnapshot.PoolIncarnation
		}
		gapEpoch := defaultEpoch
		if batch.GapSnapshot.OwnerEpoch > 0 {
			gapEpoch = batch.GapSnapshot.OwnerEpoch
		}
		gapInc := formatPoolSessionIncarnation(gapBase, gapEpoch)
		for _, target := range targets {
			ev, bErr := s.buildPoolTurnEvent(
				ctx,
				poolID,
				gapInc,
				batch.NextSeq,
				true,
				contract.PhaseCapacityRelease,
				target,
				"pool_gap_resync",
			)
			if bErr != nil {
				return res, bErr
			}
			cycle, cErr := s.TriggerNonTurn(ctx, ev)
			if cErr != nil {
				return res, cErr
			}
			res.TriggeredCycles = append(res.TriggeredCycles, cycle)
		}
	}

	for _, pev := range batch.Events {
		if pev.Receipt != nil {
			if err := s.evidence.RecordTerminalReceipt(ctx, *pev.Receipt); err != nil {
				return res, fmt.Errorf("record pool %q terminal receipt (seq=%d): %w", poolID, pev.Seq, err)
			}
			res.ReceiptsRecorded++
		}
		phase, relevant := mapPoolEventKindToPhase(pev.Kind)
		if !relevant {
			continue
		}
		epoch := defaultEpoch
		if pev.OwnerEpoch > 0 {
			epoch = pev.OwnerEpoch
		}
		evInc := formatPoolSessionIncarnation(baseInc, epoch)
		for _, target := range targets {
			ev, bErr := s.buildPoolTurnEvent(
				ctx,
				poolID,
				evInc,
				pev.Seq,
				false,
				phase,
				target,
				pev.Kind,
			)
			if bErr != nil {
				return res, bErr
			}
			if !pev.OccurredAtUTC.IsZero() {
				ev.ObservedAt = pev.OccurredAtUTC.UTC()
			}
			cycle, cErr := s.TriggerNonTurn(ctx, ev)
			if cErr != nil {
				return res, cErr
			}
			res.TriggeredCycles = append(res.TriggeredCycles, cycle)
		}
	}

	if batch.NextSeq > sinceSeq || batch.GapSnapshot != nil {
		if err := s.outbox.SavePoolCursor(ctx, poolID, batch.NextSeq, 0, s.nowUTC(s.clock.NowUTC())); err != nil {
			return res, err
		}
	}
	return res, nil
}

func formatPoolSessionIncarnation(base string, ownerEpoch uint64) string {
	if ownerEpoch > 0 {
		return fmt.Sprintf("%s:e%d", base, ownerEpoch)
	}
	return base
}

func (s *Service) buildPoolTurnEvent(
	ctx context.Context,
	poolID string,
	sessionIncarnation string,
	poolEventSeq uint64,
	isGap bool,
	phase contract.TurnPhase,
	target SwarmTarget,
	kind string,
) (contract.TurnEvent, error) {
	root := target.RootSwarmID
	if root == "" {
		root = target.SwarmID
	}
	var eventID string
	if isGap {
		eventID = fmt.Sprintf("pool:%s:%s:gap:%d:%s", poolID, sessionIncarnation, poolEventSeq, target.SwarmID)
	} else {
		eventID = fmt.Sprintf("pool:%s:%s:%d:%s", poolID, sessionIncarnation, poolEventSeq, target.SwarmID)
	}

	streamKey := contract.TurnStreamKey{
		Runtime:            contract.RuntimeLeaseWorker,
		SessionIncarnation: sessionIncarnation,
		SwarmID:            target.SwarmID,
	}

	var monotonicSeq uint64
	if existing, found, err := s.outbox.LookupTurnObservation(ctx, contract.SourcePoolOwner, eventID); err != nil {
		return contract.TurnEvent{}, err
	} else if found && existing.Event.MonotonicSeq > 0 {
		monotonicSeq = existing.Event.MonotonicSeq
	} else {
		nextSeq, err := s.outbox.NextStreamMonotonicSeq(ctx, streamKey)
		if err != nil {
			return contract.TurnEvent{}, err
		}
		monotonicSeq = nextSeq
	}

	return contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            eventID,
		Source:             contract.SourcePoolOwner,
		Runtime:            contract.RuntimeLeaseWorker,
		SessionIncarnation: sessionIncarnation,
		SwarmID:            target.SwarmID,
		RootSwarmID:        root,
		LogicalTurnID:      fmt.Sprintf("pool:%s:%d", poolID, poolEventSeq),
		Phase:              phase,
		MonotonicSeq:       monotonicSeq,
		ObservedAt:         s.nowUTC(s.clock.NowUTC()),
		BootElapsed:        s.clock.BootElapsed(),
		EvidenceRefs: []contract.EvidenceRef{
			{
				Kind:  "pool_event",
				RefID: fmt.Sprintf("%s:%d:%s", poolID, poolEventSeq, sanitizeRefToken(kind)),
			},
		},
	}, nil
}

func mapPoolEventKindToPhase(kind string) (contract.TurnPhase, bool) {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "capacity_release", "hold_closed", "closed", "reconciled", "grant_released", "terminal_receipt":
		return contract.PhaseCapacityRelease, true
	case "demand_updated", "demand_contracted", "demand_change":
		return contract.PhaseDemandChange, true
	case "pool_cordoned", "pool_uncordoned", "pressure_change", "hold_quarantined", "storage_pressure":
		return contract.PhasePressureChange, true
	case "cancelled", "canceled", "revoked", "cancellation":
		return contract.PhaseCancellation, true
	case "deadline_aging", "starvation_warning":
		return contract.PhaseDeadlineAging, true
	default:
		return "", false
	}
}

func sanitizeRefToken(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "event"
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "event"
	}
	return b.String()
}
