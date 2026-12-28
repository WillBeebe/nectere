package admission

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// AwaitGrant resolves a ComputeGrant for a queued ExecutionRequest without busy
// polling (using EventWaiter.WaitForEvent in-process or sequence-tracked Watch
// over Unix-domain sockets).
//
// Visibility-boundary safety: if ctx cancels while waiting, AwaitGrant cancels
// the request on owner; if a grant ALREADY committed concurrently right before
// cancellation won (State == ExecDraining), AwaitGrant retrieves that committed
// grant idempotently and seals/drains/closes it via sup so zero held capacity
// ever leaks on waiter timeout or cancellation.
func AwaitGrant(
	ctx context.Context,
	owner contract.PoolOwner,
	sup *supervisor.Supervisor,
	req contract.ExecutionRequest,
	initial contract.SubmitReceipt,
) (contract.ComputeGrant, error) {
	if owner == nil {
		return contract.ComputeGrant{}, fmt.Errorf("%w: non-nil PoolOwner required", ErrInvalidConfig)
	}
	if initial.Terminal != nil || initial.State == contract.ExecClosed || initial.State == contract.ExecQuarantined {
		return contract.ComputeGrant{}, errorForTerminal(initial.Terminal)
	}
	if initial.State == contract.ExecDraining {
		if initial.Grant != nil && sup != nil {
			_, _, _, _ = settleUnstartedGrant(sup, *initial.Grant, contract.TerminationCancelled, contract.ReasonNoChange)
		}
		return contract.ComputeGrant{}, fmt.Errorf("%w: execution sealed/draining before start", context.Canceled)
	}
	if initial.Grant != nil {
		return *initial.Grant, nil
	}
	if initial.Status == contract.SubmitDenied {
		return contract.ComputeGrant{}, fmt.Errorf("%w: submission denied (%s)", contract.ErrAuthorityDenied, initial.Reason)
	}

	canonKey, err := req.Key.CanonicalKey()
	if err != nil {
		return contract.ComputeGrant{}, err
	}
	poolID := req.Key.Authority.PoolID
	cursor := initial.EventCursor

	lookupState := func(checkCtx context.Context) (contract.ExecutionState, *contract.ComputeGrant, *contract.TerminalReceipt, error) {
		var svc *commons.Service
		switch o := owner.(type) {
		case *commons.Service:
			svc = o
		case *Coordinator:
			svc = o.owner
		case *brokerTrackingOwner:
			svc = o.Service
		}
		if svc != nil {
			rec, found, gErr := svc.GetExecution(checkCtx, req.Key)
			if gErr != nil {
				return "", nil, nil, gErr
			}
			if !found {
				return contract.ExecClosed, nil, nil, fmt.Errorf("%w: execution record disappeared", ErrGrantWaitAborted)
			}
			return rec.State, rec.Grant, rec.TerminalReceipt, nil
		}
		// Generic/RPC PoolOwner: idempotent Submit replay returns live state,
		// committed Grant, or TerminalReceipt without double-charging.
		sub, sErr := owner.Submit(checkCtx, req)
		if sErr != nil {
			return "", nil, nil, sErr
		}
		return sub.State, sub.Grant, sub.Terminal, nil
	}

	settleOnCancel := func(waitErr error) (contract.ComputeGrant, error) {
		bgCtx, bgCancel := context.WithTimeout(context.Background(), DefaultDrainTimeout)
		defer bgCancel()

		if sup != nil {
			_, _, _ = sup.Gate().CancelOrSeal(bgCtx, req.Key, contract.TerminationCancelled)
		}
		cancelRec, cErr := owner.Cancel(bgCtx, req.Key.Authority, req.Key, contract.ReasonNoChange)
		if cErr == nil && cancelRec.State == contract.ExecDraining && sup != nil {
			// Race: a grant committed just before cancellation won! Retrieve
			// the committed grant idempotently and settle cleanly via SealAndDrain
			// + CloseHold so zero capacity leaks.
			if _, grant, _, lErr := lookupState(bgCtx); lErr == nil && grant != nil {
				_, _, _, _ = settleUnstartedGrant(sup, *grant, contract.TerminationCancelled, contract.ReasonNoChange)
			}
		}
		return contract.ComputeGrant{}, fmt.Errorf("%w: %w", ErrGrantWaitAborted, waitErr)
	}

	waiter, hasWaiter := owner.(EventWaiter)

	for {
		state, grant, term, lErr := lookupState(ctx)
		if lErr != nil {
			if ctx.Err() != nil {
				return settleOnCancel(ctx.Err())
			}
			return contract.ComputeGrant{}, lErr
		}
		if term != nil || state == contract.ExecClosed || state == contract.ExecQuarantined {
			return contract.ComputeGrant{}, errorForTerminal(term)
		}
		if state == contract.ExecDraining {
			if grant != nil && sup != nil {
				_, _, _, _ = settleUnstartedGrant(sup, *grant, contract.TerminationCancelled, contract.ReasonNoChange)
			}
			return contract.ComputeGrant{}, fmt.Errorf("%w: execution sealed/draining before start", context.Canceled)
		}
		if grant != nil {
			if ctx.Err() != nil {
				return settleOnCancel(ctx.Err())
			}
			return *grant, nil
		}

		if hasWaiter {
			batch, wErr := waiter.WaitForEvent(ctx, poolID, cursor)
			if wErr != nil {
				if ctx.Err() != nil {
					return settleOnCancel(ctx.Err())
				}
				return contract.ComputeGrant{}, wErr
			}
			if batch.NextSeq > cursor {
				cursor = batch.NextSeq
			}
			continue
		}

		batch, wErr := owner.Watch(ctx, poolID, cursor)
		if wErr != nil {
			if ctx.Err() != nil {
				return settleOnCancel(ctx.Err())
			}
			return contract.ComputeGrant{}, wErr
		}
		matched := false
		if batch.NextSeq > cursor {
			cursor = batch.NextSeq
		}
		for _, ev := range batch.Events {
			if ev.ExecutionKey == canonKey || ev.Kind == "grant_issued" || ev.Kind == "capacity_release" || ev.Kind == "reconciled" {
				matched = true
				break
			}
		}
		if matched || batch.GapSnapshot != nil {
			continue
		}
		timer := time.NewTimer(DefaultWatchPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return settleOnCancel(ctx.Err())
		case <-timer.C:
		}
	}
}

func errorForTerminal(term *contract.TerminalReceipt) error {
	if term == nil {
		return fmt.Errorf("%w: execution closed before grant", ErrGrantWaitAborted)
	}
	switch term.TerminationReason {
	case contract.TerminationTimeout:
		return fmt.Errorf("%w: queued execution expired (%s)", context.DeadlineExceeded, term.Disposition)
	case contract.TerminationRevoked:
		return fmt.Errorf("%w: execution revoked (%s)", supervisor.ErrSponsorRevoked, term.Disposition)
	case contract.TerminationCancelled, contract.TerminationNoStart:
		if term.Disposition == contract.ReasonDeadlineUnreachable {
			return fmt.Errorf("%w: %w: deadline unreachable before admission", ErrGrantWaitAborted, context.DeadlineExceeded)
		}
		return fmt.Errorf("%w: execution closed without start (%s)", context.Canceled, term.Disposition)
	case contract.TerminationQuarantined:
		return fmt.Errorf("%w: execution quarantined (%s)", contract.ErrScopeNotEmpty, term.Disposition)
	default:
		return fmt.Errorf("%w: execution terminated (%s/%s)", ErrGrantWaitAborted, term.TerminationReason, term.Disposition)
	}
}

// EventBridgeConfig configures EventBridge.
type EventBridgeConfig struct {
	PoolID       string
	Owner        contract.PoolOwner
	Clock        contract.Clock
	Runtime      contract.RuntimeKind
	TurnObserver contract.TurnObserver
	EvidenceSink contract.EvidenceSink
}

type waitingSwarmTarget struct {
	SwarmID     string
	RootSwarmID string
}

// poolStatusRecorder is an optional extension implemented by *evidence.Store
// alongside contract.EvidenceSink to record read-only pool status projections.
type poolStatusRecorder interface {
	RecordPoolStatus(ctx context.Context, snap contract.PoolStatusSnapshot) error
}

// EventBridge converts durable Package F PoolEvents into validated non-turn
// contract.TurnEvents (PhaseCapacityRelease / PhaseDemandChange /
// PhaseCancellation) and dispatches them to TurnObserver (i_loop) and
// BlockedReevalHandlers so parked/blocked swarms re-evaluate on release,
// contraction, or reconciliation without spending model turns or polling.
type EventBridge struct {
	poolID       string
	owner        contract.PoolOwner
	clock        contract.Clock
	runtime      contract.RuntimeKind
	turnObserver contract.TurnObserver
	evidence     contract.EvidenceSink

	// deliverMu strictly serializes all TurnEvent sequence allocation, observer
	// delivery, handler invocation, and cursor advancement across PumpOnce,
	// RunPump, and NotifyPressureChange so TurnEvents never arrive out of order.
	deliverMu sync.Mutex

	mu                sync.Mutex
	cursor            uint64
	pressureSeq       uint64
	streamSeq         map[contract.TurnStreamKey]uint64
	observerDelivered map[string]contract.TurnEvent
	fullyDelivered    map[string]bool
	waitingSwarms     map[string]waitingSwarmTarget
	handlers          []BlockedReevalHandler
	deliveredTurns    []contract.TurnEvent
}

// NewEventBridge creates an EventBridge anchored at sequence 0.
func NewEventBridge(cfg EventBridgeConfig) *EventBridge {
	rt := cfg.Runtime
	if !rt.Valid() {
		rt = contract.RuntimeLeaseWorker
	}
	return &EventBridge{
		poolID:            cfg.PoolID,
		owner:             cfg.Owner,
		clock:             cfg.Clock,
		runtime:           rt,
		turnObserver:      cfg.TurnObserver,
		evidence:          cfg.EvidenceSink,
		streamSeq:         make(map[contract.TurnStreamKey]uint64),
		observerDelivered: make(map[string]contract.TurnEvent),
		fullyDelivered:    make(map[string]bool),
		waitingSwarms:     make(map[string]waitingSwarmTarget),
	}
}

// RegisterWaitingSwarm registers a parked or blocked swarm that should receive
// non-turn TurnEvents whenever capacity releases, demand changes, or pool
// reconciliation opens capacity.
func (b *EventBridge) RegisterWaitingSwarm(swarmID, rootSwarmID string) {
	swarmID = strings.TrimSpace(swarmID)
	rootSwarmID = strings.TrimSpace(rootSwarmID)
	if swarmID == "" {
		return
	}
	if rootSwarmID == "" {
		rootSwarmID = swarmID
	}
	b.mu.Lock()
	b.waitingSwarms[swarmID] = waitingSwarmTarget{SwarmID: swarmID, RootSwarmID: rootSwarmID}
	b.mu.Unlock()
}

// UnregisterWaitingSwarm removes a swarm from blocked re-evaluation fan-out.
func (b *EventBridge) UnregisterWaitingSwarm(swarmID string) {
	b.mu.Lock()
	delete(b.waitingSwarms, strings.TrimSpace(swarmID))
	b.mu.Unlock()
}

// OnBlockedReeval registers a callback invoked on every bridged non-turn event.
func (b *EventBridge) OnBlockedReeval(fn BlockedReevalHandler) {
	if fn == nil {
		return
	}
	b.mu.Lock()
	b.handlers = append(b.handlers, fn)
	b.mu.Unlock()
}

// DeliveredTurnEvents returns a snapshot copy of all bridged TurnEvents emitted
// so far (useful for operator diagnostics and deterministic tests).
func (b *EventBridge) DeliveredTurnEvents() []contract.TurnEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.deliveredTurns)
}

// PumpOnce reads all unread PoolEvents since the last cursor, translates
// re-evaluation triggers into validated non-turn contract.TurnEvents, forwards
// them to TurnObserver and registered BlockedReevalHandlers, and advances the
// cursor strictly AFTER dispatch succeeds so transient errors never drop events.
func (b *EventBridge) PumpOnce(ctx context.Context) ([]contract.TurnEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	b.deliverMu.Lock()
	defer b.deliverMu.Unlock()

	b.mu.Lock()
	since := b.cursor
	b.mu.Unlock()

	batch, err := b.owner.Watch(ctx, b.poolID, since)
	if err != nil {
		return nil, err
	}
	return b.processBatchLocked(ctx, batch)
}

// RunPump blocks on EventWaiter.WaitForEvent (no busy polling) until ctx is
// cancelled, forwarding every PoolEvent batch into TurnObserver and handlers.
func (b *EventBridge) RunPump(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	waiter, hasWaiter := b.owner.(EventWaiter)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		b.mu.Lock()
		since := b.cursor
		b.mu.Unlock()

		var (
			batch contract.WatchBatch
			err   error
		)
		if hasWaiter {
			batch, err = waiter.WaitForEvent(ctx, b.poolID, since)
		} else {
			batch, err = b.owner.Watch(ctx, b.poolID, since)
			if err == nil && len(batch.Events) == 0 && batch.GapSnapshot == nil {
				timer := time.NewTimer(DefaultWatchPollInterval)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
				continue
			}
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		if _, err := b.processBatch(ctx, batch); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
	}
}

// NotifyPressureChange emits a validated non-turn PhasePressureChange TurnEvent
// to TurnObserver and BlockedReevalHandlers whenever host pressure updates.
// Serialized with pool event delivery so TurnEvent sequences never interleave.
func (b *EventBridge) NotifyPressureChange(ctx context.Context, p contract.ResourcePressure) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b.deliverMu.Lock()
	defer b.deliverMu.Unlock()

	st, err := b.owner.Status(ctx)
	if err != nil {
		return err
	}
	b.mu.Lock()
	b.pressureSeq++
	pSeq := b.pressureSeq
	b.mu.Unlock()

	obsAt := time.Now().UTC()
	if b.clock != nil {
		obsAt = b.clock.NowUTC()
	}
	pe := contract.PoolEvent{
		Seq:           pSeq,
		PoolID:        b.poolID,
		OwnerEpoch:    st.OwnerEpoch,
		Kind:          "pressure_updated",
		Reason:        contract.ReasonOK,
		OccurredAtUTC: obsAt.UTC(),
	}
	if p.PauseStarts {
		pe.Reason = contract.ReasonWaitingCapacity
	}
	_, emitErr := b.emitPoolEventsLocked(ctx, []contract.PoolEvent{pe}, st, true, "pool-pressure", false, false)
	return emitErr
}

func (b *EventBridge) processBatch(ctx context.Context, batch contract.WatchBatch) ([]contract.TurnEvent, error) {
	b.deliverMu.Lock()
	defer b.deliverMu.Unlock()
	return b.processBatchLocked(ctx, batch)
}

func (b *EventBridge) recordPoolStatus(ctx context.Context, snap contract.PoolStatusSnapshot) error {
	if b.evidence == nil {
		return nil
	}
	if sr, ok := b.evidence.(poolStatusRecorder); ok {
		return sr.RecordPoolStatus(ctx, snap)
	}
	return nil
}

func (b *EventBridge) processBatchLocked(ctx context.Context, batch contract.WatchBatch) ([]contract.TurnEvent, error) {
	var statusSnap contract.PoolStatusSnapshot
	hasStatus := false
	if batch.GapSnapshot != nil {
		statusSnap = *batch.GapSnapshot
		hasStatus = true
		if err := b.recordPoolStatus(ctx, statusSnap); err != nil {
			return nil, err
		}
	}

	events := batch.Events
	isGap := false
	if batch.GapSnapshot != nil && len(events) == 0 {
		obsAt := batch.GapSnapshot.LastReconcileAt
		if b.clock != nil {
			obsAt = b.clock.NowUTC()
		}
		events = []contract.PoolEvent{{
			Seq:           batch.NextSeq,
			PoolID:        b.poolID,
			OwnerEpoch:    batch.GapSnapshot.OwnerEpoch,
			Kind:          "reconciled",
			Reason:        contract.ReasonOK,
			OccurredAtUTC: obsAt.UTC(),
		}}
		isGap = true
	}

	emitted, err := b.emitPoolEventsLocked(ctx, events, statusSnap, hasStatus, "pool", isGap, true)
	if err != nil {
		return emitted, err
	}

	// Visibility boundary: advance watch cursor strictly AFTER all evidence
	// recordings and TurnEvents in this batch succeed.
	b.mu.Lock()
	if batch.NextSeq > b.cursor {
		b.cursor = batch.NextSeq
	}
	b.mu.Unlock()
	return emitted, nil
}

func (b *EventBridge) emitPoolEventsLocked(
	ctx context.Context,
	events []contract.PoolEvent,
	statusSnap contract.PoolStatusSnapshot,
	hasStatus bool,
	idPrefix string,
	isGap bool,
	advanceCursorPerEvent bool,
) ([]contract.TurnEvent, error) {
	b.mu.Lock()
	targets := make([]waitingSwarmTarget, 0, len(b.waitingSwarms))
	for _, t := range b.waitingSwarms {
		targets = append(targets, t)
	}
	slices.SortFunc(targets, func(a, c waitingSwarmTarget) int {
		return strings.Compare(a.SwarmID, c.SwarmID)
	})
	handlers := slices.Clone(b.handlers)
	b.mu.Unlock()

	if hasStatus && !isGap {
		if err := b.recordPoolStatus(ctx, statusSnap); err != nil {
			return nil, err
		}
	}

	var emitted []contract.TurnEvent
	for _, pe := range events {
		if pe.Receipt != nil && b.evidence != nil {
			if err := b.evidence.RecordTerminalReceipt(ctx, *pe.Receipt); err != nil {
				return emitted, err
			}
		}

		phase, relevant := mapPoolEventToTurnPhase(pe.Kind)
		if !relevant || len(targets) == 0 {
			if relevant && !hasStatus && b.evidence != nil {
				st, sErr := b.owner.Status(ctx)
				if sErr != nil {
					return emitted, sErr
				}
				statusSnap = st
				hasStatus = true
				if err := b.recordPoolStatus(ctx, statusSnap); err != nil {
					return emitted, err
				}
			}
			if advanceCursorPerEvent {
				b.mu.Lock()
				if pe.Seq > b.cursor {
					b.cursor = pe.Seq
				}
				b.mu.Unlock()
			}
			continue
		}
		if !hasStatus {
			st, sErr := b.owner.Status(ctx)
			if sErr != nil {
				return emitted, sErr
			}
			statusSnap = st
			hasStatus = true
			if err := b.recordPoolStatus(ctx, statusSnap); err != nil {
				return emitted, err
			}
		}
		poolID := pe.PoolID
		if poolID == "" {
			poolID = b.poolID
		}
		inc := statusSnap.PoolIncarnation
		if inc == "" {
			return emitted, fmt.Errorf("%w: pool status missing pool_incarnation", contract.ErrInvalidSnapshot)
		}
		epoch := pe.OwnerEpoch
		if epoch == 0 {
			epoch = statusSnap.OwnerEpoch
		}
		sessInc := fmt.Sprintf("%s:e%d", inc, epoch)

		for _, tgt := range targets {
			var eventID string
			if isGap {
				eventID = fmt.Sprintf("%s:%s:%s:gap:%d:%s", idPrefix, poolID, sessInc, pe.Seq, tgt.SwarmID)
			} else {
				eventID = fmt.Sprintf("%s:%s:%s:%d:%s", idPrefix, poolID, sessInc, pe.Seq, tgt.SwarmID)
			}

			b.mu.Lock()
			if b.fullyDelivered[eventID] {
				b.mu.Unlock()
				continue
			}
			prevObserved, alreadyObserved := b.observerDelivered[eventID]
			streamKey := contract.TurnStreamKey{
				Runtime:            b.runtime,
				SessionIncarnation: sessInc,
				SwarmID:            tgt.SwarmID,
			}
			candidateSeq := b.streamSeq[streamKey] + 1
			b.mu.Unlock()

			var turnEv contract.TurnEvent
			if alreadyObserved {
				turnEv = prevObserved
			} else {
				obsAt := pe.OccurredAtUTC
				if obsAt.IsZero() && b.clock != nil {
					obsAt = b.clock.NowUTC()
				}
				var bootElapsed time.Duration
				if b.clock != nil {
					bootElapsed = b.clock.BootElapsed()
				}
				evRefs := []contract.EvidenceRef{{
					Kind:  "pool_event",
					RefID: fmt.Sprintf("%s:%d", pe.Kind, pe.Seq),
				}}
				if pe.Receipt != nil && pe.Receipt.ReceiptID != "" {
					evRefs = append(evRefs, contract.EvidenceRef{
						Kind:  "terminal_receipt",
						RefID: pe.Receipt.ReceiptID,
					})
				}

				turnEv = contract.TurnEvent{
					SchemaVersion:      contract.SchemaVersion,
					EventID:            eventID,
					Source:             contract.SourcePoolOwner,
					Runtime:            b.runtime,
					SessionIncarnation: sessInc,
					SwarmID:            tgt.SwarmID,
					RootSwarmID:        tgt.RootSwarmID,
					LogicalTurnID:      fmt.Sprintf("%s:%s:%d", idPrefix, poolID, pe.Seq),
					Phase:              phase,
					MonotonicSeq:       candidateSeq,
					ObservedAt:         obsAt.UTC(),
					BootElapsed:        bootElapsed,
					EvidenceRefs:       evRefs,
				}
				if err := turnEv.Validate(); err != nil {
					return emitted, err
				}

				if b.turnObserver != nil {
					if err := b.turnObserver.ObserveTurn(ctx, turnEv); err != nil {
						return emitted, err
					}
				}
				// Commit monotonic sequence ONLY after TurnObserver accepted turnEv.
				b.mu.Lock()
				b.streamSeq[streamKey] = candidateSeq
				b.observerDelivered[eventID] = turnEv
				b.mu.Unlock()
			}

			for _, h := range handlers {
				if err := h(ctx, BlockedReevalEvent{
					PoolEvent: pe,
					TurnEvent: turnEv,
					Status:    statusSnap,
				}); err != nil {
					return emitted, err
				}
			}

			b.mu.Lock()
			b.fullyDelivered[eventID] = true
			delete(b.observerDelivered, eventID)
			b.deliveredTurns = append(b.deliveredTurns, turnEv)
			b.mu.Unlock()

			emitted = append(emitted, turnEv)
		}

		if advanceCursorPerEvent {
			b.mu.Lock()
			if pe.Seq > b.cursor {
				b.cursor = pe.Seq
			}
			b.mu.Unlock()
		}
	}
	return emitted, nil
}

func mapPoolEventToTurnPhase(kind string) (contract.TurnPhase, bool) {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "capacity_release", "hold_closed", "closed", "reconciled", "grant_released", "terminal_receipt", "incarnation_rotated":
		return contract.PhaseCapacityRelease, true
	case "demand_updated", "demand_contracted", "demand_change":
		return contract.PhaseDemandChange, true
	case "pressure_updated", "pressure_change", "pool_cordoned", "pool_uncordoned", "hold_quarantined", "storage_high_water", "storage_pressure":
		return contract.PhasePressureChange, true
	case "queued_expired", "deadline_aging", "starvation_warning":
		return contract.PhaseDeadlineAging, true
	case "cancelled", "canceled", "cancel_requested", "revoked", "cancellation":
		return contract.PhaseCancellation, true
	default:
		return "", false
	}
}
