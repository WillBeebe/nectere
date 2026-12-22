package collective

import (
	"context"
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// CommitStatus reports the outcome of crossing the atomic visibility boundary
// in CommitCoordinator.
type CommitStatus string

const (
	CommitCommitted           CommitStatus = "committed"
	CommitNoOp                CommitStatus = "no_op"
	CommitRecoveredIdempotent CommitStatus = "recovered_idempotent"
	CommitStaleRequiresRebase CommitStatus = "stale_requires_rebase"
)

// CommitHooks allows deterministic fault injection on BOTH sides of the atomic
// visibility boundary (before state becomes visible vs after state becomes
// visible, before the caller receives the reply).
type CommitHooks struct {
	BeforeVisible func(batch contract.DecisionBatch) error
	AfterVisible  func(rec CommittedDecisionRecord) error
}

// CommitResult reports the exact visibility-point result of EvaluateAndCommit.
type CommitResult struct {
	Status        CommitStatus               `json:"status"`
	Record        CommittedDecisionRecord    `json:"record"`
	StaleActions  []string                   `json:"stale_actions,omitempty"`
	StaleErr      error                      `json:"-"`
	LiveRevisions contract.LiveRevisionState `json:"live_revisions"`
	RebaseCount   int                        `json:"rebase_count"`
}

// RebaseResult reports how a stale DecisionBatch was reconciled against live
// authoritative revisions and re-evaluated on a fresh snapshot.
type RebaseResult struct {
	WasStale          bool                   `json:"was_stale"`
	InvalidatedIDs    []string               `json:"invalidated_ids,omitempty"`
	PreservedIDs      []string               `json:"preserved_ids,omitempty"`
	StaleReason       error                  `json:"-"`
	RebasedBatch      contract.DecisionBatch `json:"rebased_batch"`
	AdditionalPlanned int                    `json:"additional_planned"`
}

// CheckBatchFreshness checks batch-level and action-level optimistic
// concurrency preconditions against live authoritative state.
func CheckBatchFreshness(batch contract.DecisionBatch, live contract.LiveRevisionState) ([]string, error) {
	var staleIDs []string
	var firstErr error

	if batch.ExpectedPlanHead != "" && live.PlanHead != "" && batch.ExpectedPlanHead != live.PlanHead {
		firstErr = fmt.Errorf("%w: batch %s expected plan %q, live %q",
			contract.ErrStalePlanHead, batch.DecisionID, batch.ExpectedPlanHead, live.PlanHead)
	}
	if batch.ExpectedWorkforceRev > 0 && live.WorkforceRev > 0 && batch.ExpectedWorkforceRev != live.WorkforceRev && firstErr == nil {
		firstErr = fmt.Errorf("%w: batch %s expected workforce_rev %d, live %d",
			contract.ErrStaleWorkforceRevision, batch.DecisionID, batch.ExpectedWorkforceRev, live.WorkforceRev)
	}
	if batch.ExpectedDemandRev > 0 && live.DemandRev > 0 && batch.ExpectedDemandRev != live.DemandRev && firstErr == nil {
		firstErr = fmt.Errorf("%w: batch %s expected demand_rev %d, live %d",
			contract.ErrStaleDemandRevision, batch.DecisionID, batch.ExpectedDemandRev, live.DemandRev)
	}

	for _, a := range batch.Actions {
		if err := contract.CheckActionPreconditions(a, live); err != nil {
			staleIDs = append(staleIDs, a.ActionID)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return staleIDs, firstErr
}

// RebaseBatch validates stale against freshSnap's live revisions; if stale, it
// partitions invalidated vs unaffected actions and re-evaluates freshSnap so
// concurrent turns observing the same opening never duplicate launches
// (Revision 5 §1.1 row 5 and §5:263).
func RebaseBatch(
	ctx context.Context,
	eval contract.NativeLoopEvaluator,
	stale contract.DecisionBatch,
	freshSnap contract.DecisionSnapshot,
) (RebaseResult, error) {
	if eval == nil {
		return RebaseResult{}, fmt.Errorf("%w: nil evaluator", contract.ErrInvalidDecision)
	}
	if err := freshSnap.Validate(); err != nil {
		return RebaseResult{}, err
	}

	activeMap := make(map[string]bool, len(freshSnap.Frontier.ActiveLeases))
	for _, al := range freshSnap.Frontier.ActiveLeases {
		activeMap[al.TaskName] = true
	}
	live := contract.LiveRevisionState{
		PlanHead:        freshSnap.PlanHead,
		TaskGenerations: freshSnap.TaskGenerations,
		ActiveLeases:    activeMap,
		DemandRev:       freshSnap.DemandRev,
		WorkforceRev:    freshSnap.WorkforceRev,
		PoolRev:         freshSnap.PoolRev,
	}

	staleIDs, staleErr := CheckBatchFreshness(stale, live)
	if staleErr == nil && len(staleIDs) == 0 {
		return RebaseResult{
			WasStale:          false,
			RebasedBatch:      stale,
			AdditionalPlanned: totalPlannedStarts(stale.Actions),
		}, nil
	}

	staleSet := make(map[string]struct{}, len(staleIDs))
	for _, id := range staleIDs {
		staleSet[id] = struct{}{}
	}
	var preserved []string
	for _, a := range stale.Actions {
		if _, isStale := staleSet[a.ActionID]; !isStale {
			preserved = append(preserved, a.ActionID)
		}
	}

	rebased, err := eval.Evaluate(ctx, freshSnap)
	if err != nil {
		return RebaseResult{}, err
	}
	return RebaseResult{
		WasStale:          true,
		InvalidatedIDs:    staleIDs,
		PreservedIDs:      preserved,
		StaleReason:       staleErr,
		RebasedBatch:      rebased,
		AdditionalPlanned: totalPlannedStarts(rebased.Actions),
	}, nil
}

// CommitCoordinator serializes visibility-boundary commits of DecisionBatch
// intents against a FrontierIndex so concurrent turns and crash/interruption
// recovery leave one consistent result (Revision 5 §1.1 row 5 and §5:263).
//
// Invariant at the visibility boundary:
//   - Before the index lock commit executes, zero pending launches or revision
//     increments are visible; interruption before this point leaves the prior
//     revision intact and retries cleanly.
//   - At the index lock commit, precondition freshness, pending launch
//     accounting, revision bumps, and idempotency records become visible
//     atomically as one unit.
//   - After the visibility point, interruption before the caller receives the
//     reply is recovered idempotently by TriggerEventID (or via stale rebase),
//     producing zero duplicate launches.
type CommitCoordinator struct {
	index *FrontierIndex
	eval  contract.NativeLoopEvaluator
	clock contract.Clock
}

// NewCommitCoordinator constructs a serialized decision commit coordinator.
func NewCommitCoordinator(index *FrontierIndex, eval contract.NativeLoopEvaluator, clock contract.Clock) *CommitCoordinator {
	if index == nil {
		index = NewFrontierIndex()
	}
	return &CommitCoordinator{
		index: index,
		eval:  eval,
		clock: clock,
	}
}

// EvaluateAndCommit evaluates snap and attempts one atomic visibility-point
// commit into the FrontierIndex without hidden automatic retries.
func (c *CommitCoordinator) EvaluateAndCommit(
	ctx context.Context,
	snap contract.DecisionSnapshot,
	hooks CommitHooks,
) (CommitResult, error) {
	if err := ctx.Err(); err != nil {
		return CommitResult{}, err
	}
	if err := snap.Validate(); err != nil {
		return CommitResult{}, err
	}

	// Idempotent recovery check before evaluation: if this exact TriggerEventID
	// already crossed the visibility boundary before a crash/lost reply, return
	// the exact committed record without duplicating launches or bumping revisions.
	if rec, ok := c.index.LookupCommittedByTrigger(snap.SwarmID, snap.TriggerEventID); ok {
		live, _ := c.index.LiveRevisionState(snap.SwarmID)
		return CommitResult{
			Status:        CommitRecoveredIdempotent,
			Record:        rec,
			LiveRevisions: live,
		}, nil
	}

	batch, err := c.eval.Evaluate(ctx, snap)
	if err != nil {
		return CommitResult{}, err
	}

	if hooks.BeforeVisible != nil {
		if err := hooks.BeforeVisible(batch); err != nil {
			return CommitResult{}, err
		}
	}

	nowUTC := snap.ObservedAt
	if c.clock != nil {
		if t := c.clock.NowUTC(); !t.IsZero() {
			nowUTC = t
		}
	}

	// Single atomic visibility boundary under FrontierIndex mutex.
	res := c.commitBatchAtomically(snap, batch, nowUTC)
	if res.Status == CommitStaleRequiresRebase {
		return res, res.StaleErr
	}

	if hooks.AfterVisible != nil && (res.Status == CommitCommitted || res.Status == CommitNoOp) {
		if err := hooks.AfterVisible(res.Record); err != nil {
			// State is ALREADY visible and durable in index; return err so
			// caller experiences the lost reply and recovers via idempotent lookup.
			return CommitResult{}, err
		}
	}
	return res, nil
}

// EvaluateAndCommitWithRebase evaluates snap and, if a concurrent turn advanced
// revisions before commit, refreshes the snapshot via refreshSnap and rebases
// up to maxRebases times (bounded, default 2).
func (c *CommitCoordinator) EvaluateAndCommitWithRebase(
	ctx context.Context,
	initialSnap contract.DecisionSnapshot,
	refreshSnap func(live contract.LiveRevisionState, stats FrontierStats) (contract.DecisionSnapshot, error),
	hooks CommitHooks,
	maxRebases int,
) (CommitResult, error) {
	if maxRebases <= 0 {
		maxRebases = 2
	}
	curSnap := initialSnap
	for attempt := 0; attempt <= maxRebases; attempt++ {
		res, err := c.EvaluateAndCommit(ctx, curSnap, hooks)
		res.RebaseCount = attempt
		if err == nil {
			return res, nil
		}
		if res.Status != CommitStaleRequiresRebase || refreshSnap == nil || attempt == maxRebases {
			return res, err
		}
		stats, _ := c.index.Summary(curSnap.SwarmID)
		nextSnap, refErr := refreshSnap(res.LiveRevisions, stats)
		if refErr != nil {
			return res, refErr
		}
		curSnap = nextSnap
	}
	return CommitResult{}, fmt.Errorf("%w: exceeded max rebase attempts", contract.ErrStaleWorkforceRevision)
}

func (c *CommitCoordinator) commitBatchAtomically(
	snap contract.DecisionSnapshot,
	batch contract.DecisionBatch,
	committedAt time.Time,
) CommitResult {
	c.index.mu.Lock()
	defer c.index.mu.Unlock()

	s := c.index.getOrCreateLocked(snap.SwarmID)
	// Seed initial revisions if this swarm was not previously seeded.
	if s.indexEpoch == 0 {
		s.planHead = snap.PlanHead
		s.workforceRev = snap.WorkforceRev
		s.demandRev = snap.DemandRev
		s.poolRev = snap.PoolRev
		s.capabilityRev = snap.CapabilityRev
		s.quotaRev = snap.QuotaRev
		s.pendingLaunches = snap.Frontier.PendingLaunches
		s.desiredSlots = snap.Workforce.Desired
		s.indexEpoch = 1
	}

	// Re-check idempotency inside lock.
	if prevID, ok := s.committedByTrigger[snap.TriggerEventID]; ok {
		if prevRec, found := s.committedByDecision[prevID]; found {
			return CommitResult{
				Status:        CommitRecoveredIdempotent,
				Record:        prevRec,
				LiveRevisions: s.statsLocked().LiveRevisions,
			}
		}
	}

	live := s.statsLocked().LiveRevisions
	staleIDs, staleErr := CheckBatchFreshness(batch, live)
	if staleErr != nil || len(staleIDs) > 0 {
		return CommitResult{
			Status:        CommitStaleRequiresRebase,
			StaleActions:  staleIDs,
			StaleErr:      staleErr,
			LiveRevisions: live,
		}
	}

	plannedNew := totalPlannedStarts(batch.Actions)
	if plannedNew > 0 {
		// Enforce MaxMemberSlots headroom invariant at the visibility point too
		// without double-counting Workforce.Starting and PendingLaunches.
		if snap.Workforce.MaxMemberSlots > 0 {
			occupied := snap.Workforce.Active + max(snap.Workforce.Starting, s.pendingLaunches)
			maxAllowed := max(0, snap.Workforce.MaxMemberSlots-occupied)
			if plannedNew > maxAllowed {
				return CommitResult{
					Status:        CommitStaleRequiresRebase,
					StaleErr:      fmt.Errorf("%w: planned starts %d exceed remaining slot headroom %d", contract.ErrStaleWorkforceRevision, plannedNew, maxAllowed),
					LiveRevisions: live,
				}
			}
		}
		s.pendingLaunches += plannedNew
	}

	bumpedWorkforce := false
	bumpedPool := false
	committedDir := ""
	for _, a := range batch.Actions {
		switch a.Kind {
		case contract.ActionExpand, contract.ActionWakeMember, contract.ActionAssignMember, contract.ActionStartVerification:
			bumpedWorkforce = true
			if committedDir == "" {
				committedDir = "expand"
			}
		case contract.ActionContract, contract.ActionRetireMember:
			bumpedWorkforce = true
			committedDir = "contract"
			if a.Kind == contract.ActionContract && a.Params.DeltaSlots < 0 {
				cancelPending := min(s.pendingLaunches, -a.Params.DeltaSlots)
				s.pendingLaunches -= cancelPending
			}
		case contract.ActionYield:
			bumpedWorkforce = true
			if committedDir == "" {
				committedDir = "yield"
			}
		}
		if a.Preconditions.ExpectedPoolRev > 0 {
			bumpedPool = true
		}
	}
	if bumpedWorkforce {
		s.workforceRev++
		s.demandRev++
		if committedDir == "expand" || committedDir == "contract" {
			s.desiredSlots = batch.TargetActive
		}
	}
	if bumpedPool {
		s.poolRev++
	}
	if committedDir != "" {
		s.lastDirection = committedDir
		s.lastMaterial = materialStateKey{
			planHead:            s.planHead,
			workforceRev:        s.workforceRev,
			demandRev:           s.demandRev,
			poolRev:             s.poolRev,
			readyCount:          len(snap.Frontier.ReadyTasks),
			eligibleReviewCount: len(snap.Frontier.EligibleReviews),
			blockedCount:        len(snap.Frontier.BlockedTasks),
			activeLeaseCount:    len(snap.Frontier.ActiveLeases),
			pendingLaunches:     s.pendingLaunches,
		}
	}

	rec := CommittedDecisionRecord{
		DecisionID:       batch.DecisionID,
		TriggerEventID:   batch.TriggerEventID,
		SnapshotDigest:   batch.SnapshotDigest,
		PolicyVersion:    batch.PolicyVersion,
		TargetActive:     batch.TargetActive,
		PendingAdded:     plannedNew,
		ResultingWorkRev: s.workforceRev,
		ResultingDemRev:  s.demandRev,
		ResultingPoolRev: s.poolRev,
		ResultingPlan:    s.planHead,
		CommittedAt:      committedAt,
		Batch:            cloneBatch(batch),
	}

	// Bounded history eviction.
	if _, exists := s.committedByDecision[rec.DecisionID]; !exists {
		if len(s.committedOrder) >= maxCommittedRecordsPerSwarm {
			evictID := s.committedOrder[0]
			s.committedOrder = s.committedOrder[1:]
			if old, ok := s.committedByDecision[evictID]; ok {
				delete(s.committedByTrigger, old.TriggerEventID)
				delete(s.committedByDecision, evictID)
			}
		}
		s.committedOrder = append(s.committedOrder, rec.DecisionID)
	}
	s.committedByDecision[rec.DecisionID] = rec
	s.committedByTrigger[rec.TriggerEventID] = rec.DecisionID
	s.indexEpoch++

	status := CommitCommitted
	if len(batch.Actions) == 0 {
		status = CommitNoOp
	}
	return CommitResult{
		Status:        status,
		Record:        rec,
		LiveRevisions: s.statsLocked().LiveRevisions,
	}
}

// ReconcileActionResult updates FrontierIndex pending launch accounting and
// revisions when an ActionResult returns from runtime dispatch (Revision 5 §5:260).
func (f *FrontierIndex) ReconcileActionResult(swarmID string, res contract.ActionResult) error {
	if err := res.Validate(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	s := f.getOrCreateLocked(swarmID)
	if res.ResultingPlanHead != "" {
		s.planHead = res.ResultingPlanHead
	}
	if res.ResultingWorkforceRev > s.workforceRev {
		s.workforceRev = res.ResultingWorkforceRev
	}
	if res.ResultingDemandRev > s.demandRev {
		s.demandRev = res.ResultingDemandRev
	}
	switch res.Status {
	case contract.ApplyPending:
		if res.PendingLaunchCount > s.pendingLaunches {
			s.pendingLaunches = res.PendingLaunchCount
		}
	case contract.ApplyApplied, contract.ApplyRejected, contract.ApplyStale:
		if res.PendingLaunchCount >= 0 && res.PendingLaunchCount <= s.pendingLaunches {
			s.pendingLaunches = res.PendingLaunchCount
		}
	}
	if rec, ok := s.committedByDecision[res.DecisionID]; ok {
		for _, a := range rec.Batch.Actions {
			if a.ActionID != res.ActionID {
				continue
			}
			if (a.Kind == contract.ActionWakeMember || a.Kind == contract.ActionAssignMember) &&
				a.Subject.GroupID != "reviewers-main" && len(a.Params.ReviewTaskNames) == 0 {
				planHead := rec.Batch.ExpectedPlanHead
				if planHead == "" {
					planHead = s.planHead
				}
				targets := a.Params.AssignTaskNames
				if len(targets) == 0 && a.Subject.TaskName != "" {
					targets = []string{a.Subject.TaskName}
				}
				gens := make(map[string]uint64, len(targets))
				for _, tn := range targets {
					gens[tn] = s.taskGens[tn]
				}
				if len(gens) == 0 {
					for tn, rt := range s.ready {
						gen := s.taskGens[tn]
						if gen == 0 {
							gen = rt.Generation
						}
						gens[tn] = gen
					}
				}
				s.recordWakeOutcomeLocked(planHead, gens, res)
			}
			break
		}
	}
	s.indexEpoch++
	return nil
}
