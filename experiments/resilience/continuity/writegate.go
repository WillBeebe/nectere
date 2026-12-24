package continuity

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
)

type writeTicket struct {
	id         uint64
	epoch      uint64
	gen        uint64
	actorTier  Tier
	actorID    string
	actorGen   uint64
	admittedAt time.Time
	ctrlLink   *coordCtrlLink
	ncID       string
	mcID       string
}

func (c *Cluster) recordStaleAttempt(tier Tier, instanceID string, gen uint64, details string) {
	c.metrics.recordStaleRejection(tier)
	c.mu.Lock()
	defer c.mu.Unlock()
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  c.now(),
		Generation: gen,
		Epoch:      c.currentEpoch,
		EventKind:  EventStaleRejected,
		Tier:       tier,
		InstanceID: instanceID,
		Details:    details,
	})
}

func (c *Cluster) verifyActiveCoordinator(tier Tier, id string, gen, epoch uint64) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClusterClosed
	}
	retired := c.retiredIDs[id]
	var isOwner bool
	switch tier {
	case TierNectereCoordinator:
		isOwner = c.activeNC != nil && c.activeNC.id == id && c.activeNC.State() == StateActive
	case TierMemoriaCoordinator:
		isOwner = c.activeMC != nil && c.activeMC.id == id && c.activeMC.State() == StateActive
	}
	curEpoch := c.currentEpoch
	fenced := c.fencedEpochs[epoch]
	c.mu.Unlock()

	if retired || !isOwner || fenced || epoch > curEpoch {
		c.recordStaleAttempt(tier, id, gen, fmt.Sprintf("stale coordinator %s (epoch=%d cur=%d)", id, epoch, curEpoch))
		return fmt.Errorf("%w: coordinator %s (gen=%d) is retired or fenced", ErrStaleOwner, id, gen)
	}
	return nil
}

func (c *Cluster) verifyActiveWorker(w *WorkerHandle) error {
	if w == nil {
		return ErrStaleOwner
	}
	c.mu.Lock()
	closed := c.closed
	retired := c.retiredIDs[w.id]
	cur, exists := c.workers[w.id]
	c.mu.Unlock()

	if closed {
		return ErrClusterClosed
	}
	if retired || !exists || cur != w || w.State() != StateActive {
		c.recordStaleAttempt(TierWorker, w.id, w.gen, "stale worker rejected")
		return fmt.Errorf("%w: worker %s (gen=%d, state=%s)", ErrStaleOwner, w.id, w.gen, w.State())
	}
	return nil
}

func (c *Cluster) admitWrite(tier Tier, actorID string, actorGen, actorEpoch uint64, worker *WorkerHandle, room string) (writeTicket, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return writeTicket{}, ErrClusterClosed
	}

	stale := false
	switch tier {
	case TierNectereCoordinator:
		stale = c.retiredIDs[actorID] || c.activeNC == nil || c.activeNC.id != actorID ||
			c.activeNC.State() != StateActive || c.fencedEpochs[actorEpoch]
	case TierMemoriaCoordinator:
		stale = c.retiredIDs[actorID] || c.activeMC == nil || c.activeMC.id != actorID ||
			c.activeMC.State() != StateActive || c.fencedEpochs[actorEpoch]
	case TierWorker:
		stale = worker == nil || c.retiredIDs[worker.id] || c.workers[worker.id] != worker || worker.State() != StateActive
	default:
		stale = true
	}
	if stale {
		curEpoch := c.currentEpoch
		c.mu.Unlock()
		c.recordStaleAttempt(tier, actorID, actorGen, fmt.Sprintf("late write rejected (cur_epoch=%d)", curEpoch))
		return writeTicket{}, fmt.Errorf("%w: %s %s (gen=%d) is stale or retired", ErrStaleOwner, tier, actorID, actorGen)
	}

	if worker != nil && room != "" && !worker.allRooms && !slices.Contains(worker.allowedRooms, room) {
		c.mu.Unlock()
		return writeTicket{}, fmt.Errorf("%w: worker %s not granted room %q", bridge.ErrScopeMismatch, worker.id, room)
	}

	if c.writesSuspended {
		c.metrics.recordRejectedWrite()
		c.mu.Unlock()
		return writeTicket{}, ErrWritesSuspended
	}

	c.nextInFlightID++
	tid := c.nextInFlightID
	c.inFlightCount++
	c.inFlightEpochs[tid] = c.currentEpoch
	ticket := writeTicket{
		id:         tid,
		epoch:      c.currentEpoch,
		gen:        c.activeMC.gen,
		actorTier:  tier,
		actorID:    actorID,
		actorGen:   actorGen,
		admittedAt: c.now(),
		ctrlLink:   c.ctrlLink,
		ncID:       c.activeNC.id,
		mcID:       c.activeMC.id,
	}
	c.mu.Unlock()
	return ticket, nil
}

func (c *Cluster) releaseInFlight(tid uint64) {
	c.mu.Lock()
	c.releaseInFlightLocked(tid)
	c.mu.Unlock()
}

func (c *Cluster) releaseInFlightLocked(tid uint64) {
	if _, ok := c.inFlightEpochs[tid]; !ok {
		return
	}
	delete(c.inFlightEpochs, tid)
	if c.inFlightCount > 0 {
		c.inFlightCount--
		c.drainedInWindow++
	}
	if c.inFlightCount == 0 && c.drainNotify != nil {
		close(c.drainNotify)
		c.drainNotify = nil
	}
}

func (c *Cluster) syncActiveReplicasLocked(snap StoreSnapshot, epoch uint64) error {
	for _, r := range c.replicas {
		if r.State() == StateActive {
			if err := r.SyncFrom(snap, epoch); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Cluster) commitFactAs(ctx context.Context, nc *NectereCoordinatorHandle, factID, room, text string) (CommitRecord, error) {
	ticket, err := c.admitWrite(TierNectereCoordinator, nc.id, nc.gen, nc.Epoch(), nil, room)
	if err != nil {
		return CommitRecord{}, err
	}
	return c.executeCommit(ctx, ticket, factID, room, text)
}

func (c *Cluster) commitFactAsMemoria(ctx context.Context, mc *MemoriaCoordinatorHandle, factID, room, text string) (CommitRecord, error) {
	ticket, err := c.admitWrite(TierMemoriaCoordinator, mc.id, mc.gen, mc.Epoch(), nil, room)
	if err != nil {
		return CommitRecord{}, err
	}
	return c.executeCommit(ctx, ticket, factID, room, text)
}

func (c *Cluster) commitFactAsWorker(ctx context.Context, w *WorkerHandle, factID, room, text string) (CommitRecord, error) {
	ticket, err := c.admitWrite(TierWorker, w.id, w.gen, c.CurrentEpoch(), w, room)
	if err != nil {
		return CommitRecord{}, err
	}
	return c.executeCommit(ctx, ticket, factID, room, text)
}

func (c *Cluster) executeCommit(ctx context.Context, ticket writeTicket, factID, room, text string) (CommitRecord, error) {
	if c.cfg.BeforeCommitHook != nil {
		c.cfg.BeforeCommitHook(ctx, "commit", factID)
	}
	if err := ctx.Err(); err != nil {
		c.releaseInFlight(ticket.id)
		return CommitRecord{}, err
	}

	if ticket.ctrlLink != nil {
		payload := encodeControlEnvelope(controlEnvelope{Kind: "commit", FactID: factID, Room: room})
		ticket.ctrlLink.opMu.Lock()
		reply, qErr := ticket.ctrlLink.hostSess.Query(ctx, c.scope, fmt.Sprintf("commit-%d-%s", ticket.id, factID), payload)
		if qErr == nil {
			ticket.ctrlLink.factSeqs[factID] = reply.RefSeq
		}
		ticket.ctrlLink.opMu.Unlock()
		if qErr != nil && !errors.Is(qErr, fari.ErrSessionClosed) {
			c.releaseInFlight(ticket.id)
			return CommitRecord{}, qErr
		}
	}

	c.mu.Lock()
	if c.fencedEpochs[ticket.epoch] || ticket.epoch != c.currentEpoch || c.closed ||
		c.retiredIDs[ticket.actorID] || c.retiredIDs[ticket.ncID] || c.retiredIDs[ticket.mcID] {
		c.releaseInFlightLocked(ticket.id)
		curEpoch := c.currentEpoch
		c.mu.Unlock()
		c.recordStaleAttempt(ticket.actorTier, ticket.actorID, ticket.actorGen, fmt.Sprintf("late commit fenced (ticket=%d cur=%d)", ticket.epoch, curEpoch))
		return CommitRecord{}, fmt.Errorf("%w: ticket epoch %d or owner %s fenced (current=%d)", ErrStaleOwner, ticket.epoch, ticket.actorID, curEpoch)
	}

	now := c.now()
	rec, err := c.store.Commit(factID, room, text, ticket.mcID, ticket.ncID, ticket.gen, ticket.epoch, ticket.admittedAt, now)
	if err != nil {
		c.releaseInFlightLocked(ticket.id)
		c.mu.Unlock()
		return CommitRecord{}, err
	}
	if err := c.syncActiveReplicasLocked(c.store.Snapshot(), ticket.epoch); err != nil {
		c.releaseInFlightLocked(ticket.id)
		c.mu.Unlock()
		return CommitRecord{}, err
	}
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: ticket.gen,
		Epoch:      ticket.epoch,
		EventKind:  EventFactCommitted,
		Tier:       TierMemoriaCoordinator,
		InstanceID: ticket.mcID,
		TargetSeq:  rec.LogSeq,
		FactID:     factID,
		Details:    "room=" + room,
	})
	c.mu.Unlock()

	refErr := c.refreshRecallLink(ctx)
	c.releaseInFlight(ticket.id)
	if refErr != nil {
		return CommitRecord{}, refErr
	}
	return rec, nil
}

func (c *Cluster) withdrawFactAs(ctx context.Context, nc *NectereCoordinatorHandle, factID, reason string) (CommitRecord, error) {
	ticket, err := c.admitWrite(TierNectereCoordinator, nc.id, nc.gen, nc.Epoch(), nil, "")
	if err != nil {
		return CommitRecord{}, err
	}
	if c.cfg.BeforeCommitHook != nil {
		c.cfg.BeforeCommitHook(ctx, "withdraw", factID)
	}
	if err := ctx.Err(); err != nil {
		c.releaseInFlight(ticket.id)
		return CommitRecord{}, err
	}

	if ticket.ctrlLink != nil {
		ticket.ctrlLink.opMu.Lock()
		refSeq := ticket.ctrlLink.factSeqs[factID]
		if refSeq == 0 {
			payload := encodeControlEnvelope(controlEnvelope{Kind: "withdraw-anchor", FactID: factID, Reason: reason})
			if rep, qErr := ticket.ctrlLink.hostSess.Query(ctx, c.scope, fmt.Sprintf("withdraw-anchor-%d-%s", ticket.id, factID), payload); qErr == nil {
				refSeq = rep.RefSeq
			}
		}
		var rErr error
		if refSeq > 0 {
			_, rErr = ticket.ctrlLink.hostSess.Retract(ctx, refSeq, c.scope, fmt.Sprintf("retract-%d-%s", ticket.id, factID), []byte(reason))
		}
		ticket.ctrlLink.opMu.Unlock()
		if rErr != nil && !errors.Is(rErr, fari.ErrSessionClosed) {
			c.releaseInFlight(ticket.id)
			return CommitRecord{}, rErr
		}
	}

	c.mu.Lock()
	if c.fencedEpochs[ticket.epoch] || ticket.epoch != c.currentEpoch || c.closed ||
		c.retiredIDs[ticket.actorID] || c.retiredIDs[ticket.ncID] || c.retiredIDs[ticket.mcID] {
		c.releaseInFlightLocked(ticket.id)
		curEpoch := c.currentEpoch
		c.mu.Unlock()
		c.recordStaleAttempt(ticket.actorTier, ticket.actorID, ticket.actorGen, fmt.Sprintf("late withdraw fenced (ticket=%d cur=%d)", ticket.epoch, curEpoch))
		return CommitRecord{}, fmt.Errorf("%w: ticket epoch %d or owner %s fenced", ErrStaleOwner, ticket.epoch, ticket.actorID)
	}
	now := c.now()
	rec, err := c.store.Withdraw(factID, reason, ticket.mcID, ticket.ncID, ticket.gen, ticket.epoch, ticket.admittedAt, now)
	if err != nil {
		c.releaseInFlightLocked(ticket.id)
		c.mu.Unlock()
		return CommitRecord{}, err
	}
	if err := c.syncActiveReplicasLocked(c.store.Snapshot(), ticket.epoch); err != nil {
		c.releaseInFlightLocked(ticket.id)
		c.mu.Unlock()
		return CommitRecord{}, err
	}
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: ticket.gen,
		Epoch:      ticket.epoch,
		EventKind:  EventFactWithdrawn,
		Tier:       TierMemoriaCoordinator,
		InstanceID: ticket.mcID,
		TargetSeq:  rec.LogSeq,
		FactID:     factID,
		Details:    reason,
	})
	c.mu.Unlock()

	refErr := c.refreshRecallLink(ctx)
	c.releaseInFlight(ticket.id)
	if refErr != nil {
		return CommitRecord{}, refErr
	}
	return rec, nil
}

func (c *Cluster) createCheckpointAs(ctx context.Context, nc *NectereCoordinatorHandle, checkpointID string) (Checkpoint, error) {
	if err := ctx.Err(); err != nil {
		return Checkpoint{}, err
	}
	if err := c.verifyActiveCoordinator(TierNectereCoordinator, nc.id, nc.gen, nc.Epoch()); err != nil {
		return Checkpoint{}, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return Checkpoint{}, ErrClusterClosed
	}
	if c.retiredIDs[nc.id] || c.activeNC != nc || nc.State() != StateActive {
		c.mu.Unlock()
		c.recordStaleAttempt(TierNectereCoordinator, nc.id, nc.gen, "stale coordinator rejected on checkpoint")
		return Checkpoint{}, fmt.Errorf("%w: coordinator %s (gen=%d) is retired or fenced", ErrStaleOwner, nc.id, nc.gen)
	}
	now := c.now()
	cp, err := c.store.CreateCheckpoint(checkpointID, c.currentGen, c.currentEpoch, now)
	if err == nil {
		if c.ctrlLink != nil {
			c.ctrlLink.opMu.Lock()
			c.ctrlLink.cpSeqs[cp.LogSeq] = c.ctrlLink.hostSess.Binding().Seq
			c.ctrlLink.opMu.Unlock()
		}
		_, _ = c.ledger.Append(LedgerEntry{
			Timestamp:  now,
			Generation: c.currentGen,
			Epoch:      c.currentEpoch,
			EventKind:  EventCheckpointCreated,
			Tier:       TierNectereCoordinator,
			InstanceID: nc.id,
			TargetSeq:  cp.LogSeq,
			Details:    checkpointID,
		})
	}
	c.mu.Unlock()
	return cp, err
}

func (c *Cluster) rollbackAs(ctx context.Context, nc *NectereCoordinatorHandle, targetLogSeq uint64, reason string) (CommitRecord, error) {
	ticket, err := c.admitWrite(TierNectereCoordinator, nc.id, nc.gen, nc.Epoch(), nil, "")
	if err != nil {
		return CommitRecord{}, err
	}
	if c.cfg.BeforeCommitHook != nil {
		c.cfg.BeforeCommitHook(ctx, "rollback", fmt.Sprintf("seq-%d", targetLogSeq))
	}
	if err := ctx.Err(); err != nil {
		c.releaseInFlight(ticket.id)
		return CommitRecord{}, err
	}

	if ticket.ctrlLink != nil {
		ticket.ctrlLink.opMu.Lock()
		ctrlRefSeq := ticket.ctrlLink.cpSeqs[targetLogSeq]
		if ctrlRefSeq > ticket.ctrlLink.hostSess.Binding().Seq {
			ctrlRefSeq = 0
		}
		_, rbErr := ticket.ctrlLink.hostSess.Rollback(ctx, ctrlRefSeq, c.scope, encodeControlEnvelope(controlEnvelope{
			Kind:      "rollback",
			TargetSeq: targetLogSeq,
			Reason:    reason,
		}))
		ticket.ctrlLink.opMu.Unlock()
		if rbErr != nil && !errors.Is(rbErr, fari.ErrSessionClosed) {
			c.releaseInFlight(ticket.id)
			return CommitRecord{}, rbErr
		}
	}

	c.mu.Lock()
	if c.fencedEpochs[ticket.epoch] || ticket.epoch != c.currentEpoch || c.closed ||
		c.retiredIDs[ticket.actorID] || c.retiredIDs[ticket.ncID] || c.retiredIDs[ticket.mcID] {
		c.releaseInFlightLocked(ticket.id)
		curEpoch := c.currentEpoch
		c.mu.Unlock()
		c.recordStaleAttempt(ticket.actorTier, ticket.actorID, ticket.actorGen, fmt.Sprintf("late rollback fenced (ticket=%d cur=%d)", ticket.epoch, curEpoch))
		return CommitRecord{}, fmt.Errorf("%w: ticket epoch %d or owner %s fenced", ErrStaleOwner, ticket.epoch, ticket.actorID)
	}

	oldEpoch := c.currentEpoch
	c.fencedEpochs[oldEpoch] = true
	c.currentEpoch++
	newEpoch := c.currentEpoch
	c.activeNC.mu.Lock()
	c.activeNC.epoch = newEpoch
	c.activeNC.mu.Unlock()
	c.activeMC.mu.Lock()
	c.activeMC.epoch = newEpoch
	c.activeMC.mu.Unlock()

	now := c.now()
	rec, err := c.store.RollbackTo(targetLogSeq, reason, ticket.mcID, ticket.ncID, ticket.gen, newEpoch, ticket.admittedAt, now)
	if err != nil {
		c.releaseInFlightLocked(ticket.id)
		c.mu.Unlock()
		return CommitRecord{}, err
	}
	if err := c.syncActiveReplicasLocked(c.store.Snapshot(), newEpoch); err != nil {
		c.releaseInFlightLocked(ticket.id)
		c.mu.Unlock()
		return CommitRecord{}, err
	}
	c.metrics.recordRollback()
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: nc.gen,
		Epoch:      newEpoch,
		EventKind:  EventRollbackExecuted,
		Tier:       TierNectereCoordinator,
		InstanceID: nc.id,
		TargetSeq:  targetLogSeq,
		Details:    reason,
	})
	c.mu.Unlock()

	refErr := c.refreshRecallLink(ctx)
	c.releaseInFlight(ticket.id)
	if refErr != nil {
		return CommitRecord{}, refErr
	}
	return rec, nil
}

func (c *Cluster) sendCoordinatorControlQuery(ctx context.Context, nc *NectereCoordinatorHandle, scope, callID string, payload []byte) error {
	_ = nc
	c.mu.Lock()
	link := c.ctrlLink
	c.mu.Unlock()
	if link == nil {
		return fari.ErrSessionClosed
	}
	link.opMu.Lock()
	defer link.opMu.Unlock()
	_, err := link.hostSess.Query(ctx, scope, callID, payload)
	return err
}

func (c *Cluster) workerHasActiveFactsLocked(w *WorkerHandle) bool {
	grant, ok := c.store.BuildGrant(c.scope, 1)
	if !ok {
		return false
	}
	if w == nil || w.allRooms {
		return true
	}
	for _, rm := range grant.Rooms {
		if slices.Contains(w.allowedRooms, rm.Name) {
			return true
		}
	}
	return false
}

func (c *Cluster) workerRecall(ctx context.Context, w *WorkerHandle, q memread.Query) (bridge.RecallResponse, error) {
	if err := c.verifyActiveWorker(w); err != nil {
		return bridge.RecallResponse{}, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return bridge.RecallResponse{}, ErrClusterClosed
	}
	if c.retiredIDs[w.id] || c.workers[w.id] != w || w.State() != StateActive {
		c.mu.Unlock()
		c.recordStaleAttempt(TierWorker, w.id, w.gen, "stale worker rejected during recall")
		return bridge.RecallResponse{}, fmt.Errorf("%w: worker %s (gen=%d, state=%s)", ErrStaleOwner, w.id, w.gen, w.State())
	}
	link := c.recallLink
	w.mu.RLock()
	reader := w.reader
	w.mu.RUnlock()
	if link == nil || reader == nil {
		suspended := c.writesSuspended
		hasFacts := c.workerHasActiveFactsLocked(w)
		c.mu.Unlock()
		if suspended || hasFacts {
			return bridge.RecallResponse{}, bridge.ErrRunEnded
		}
		return bridge.RecallResponse{}, ErrNoActiveFacts
	}
	link.wg.Add(1)
	c.mu.Unlock()
	defer link.wg.Done()

	return reader.Recall(ctx, q)
}

func (c *Cluster) suspendAndDrain(ctx context.Context, reason string, targetTier Tier, fromGen, toGen uint64) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClusterClosed
	}
	if c.writesSuspended {
		c.mu.Unlock()
		return ErrWritesSuspended
	}

	c.windowSeq++
	winID := c.windowSeq
	c.writesSuspended = true
	c.drainedInWindow = 0
	start := c.now()
	c.metrics.startSuspension(winID, reason, targetTier, fromGen, toGen, c.currentEpoch, start)
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  start,
		Generation: fromGen,
		Epoch:      c.currentEpoch,
		EventKind:  EventWriteSuspended,
		Tier:       targetTier,
		Details:    reason,
	})

	if c.inFlightCount == 0 {
		c.metrics.markDrainComplete(start, 0, false)
		c.mu.Unlock()
		return nil
	}

	drainCh := make(chan struct{})
	c.drainNotify = drainCh
	deadline := start.Add(c.cfg.DrainTimeout)
	c.mu.Unlock()

	for {
		now := c.now()
		if !now.Before(deadline) {
			c.handleDrainTimeout(fromGen, targetTier)
			return ErrDrainTimeout
		}

		var changedCh <-chan struct{}
		var fallbackTimer *time.Timer
		var fallbackCh <-chan time.Time
		if c.clockChanged != nil {
			changedCh = c.clockChanged()
			// Re-check clock after subscribing to avoid missing an Advance/Set
			// that occurred before Changed() was registered.
			now = c.now()
			if !now.Before(deadline) {
				c.handleDrainTimeout(fromGen, targetTier)
				return ErrDrainTimeout
			}
		} else {
			rem := deadline.Sub(now)
			if rem < time.Millisecond {
				rem = time.Millisecond
			}
			fallbackTimer = time.NewTimer(rem)
			fallbackCh = fallbackTimer.C
		}

		select {
		case <-drainCh:
			if fallbackTimer != nil {
				fallbackTimer.Stop()
			}
			c.mu.Lock()
			c.drainNotify = nil
			c.metrics.markDrainComplete(c.now(), c.drainedInWindow, false)
			c.mu.Unlock()
			return nil
		case <-ctx.Done():
			if fallbackTimer != nil {
				fallbackTimer.Stop()
			}
			c.handleDrainTimeout(fromGen, targetTier)
			return fmt.Errorf("%w: %v", ErrDrainTimeout, ctx.Err())
		case <-changedCh:
			if fallbackTimer != nil {
				fallbackTimer.Stop()
			}
		case <-fallbackCh:
		}
	}
}

func (c *Cluster) handleDrainTimeout(gen uint64, tier Tier) {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()

	c.drainNotify = nil
	oldEpoch := c.currentEpoch
	c.fencedEpochs[oldEpoch] = true
	c.metrics.markDrainComplete(now, c.drainedInWindow, true)
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: gen,
		Epoch:      oldEpoch,
		EventKind:  EventDrainTimeout,
		Tier:       tier,
		Details:    fmt.Sprintf("fenced epoch %d on drain timeout", oldEpoch),
	})
	c.currentEpoch++
	if c.activeNC != nil {
		c.activeNC.mu.Lock()
		c.activeNC.epoch = c.currentEpoch
		c.activeNC.mu.Unlock()
	}
	if c.activeMC != nil {
		c.activeMC.mu.Lock()
		c.activeMC.epoch = c.currentEpoch
		c.activeMC.mu.Unlock()
	}
	c.writesSuspended = false
	c.metrics.endSuspension(now, gen, c.currentEpoch)
	_, _ = c.ledger.Append(LedgerEntry{
		Timestamp:  now,
		Generation: gen,
		Epoch:      c.currentEpoch,
		EventKind:  EventWriteResumed,
		Tier:       tier,
		Details:    "resumed after drain timeout fence",
	})
}
