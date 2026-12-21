package elastic

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// PlanWorkforce implements contract.WorkforceArbitrator. It deterministically
// computes Expand, Contract, Consolidate, or Yield staffing actions from a
// trusted DecisionSnapshot and ContentionPolicy without launching any work.
func (a *Arbitrator) PlanWorkforce(snap contract.DecisionSnapshot, policy contract.ContentionPolicy) (contract.WorkforcePlan, error) {
	eval, err := a.EvaluateWorkforce(snap, policy, nil)
	if err != nil {
		return contract.WorkforcePlan{}, err
	}
	return eval.Plan, nil
}

// RebasePlan validates a previously evaluated plan's preconditions against live
// authoritative revisions and, when stale or updated with pending starts,
// deterministically recomputes a fresh WorkforceEvaluation so concurrent turns
// never exceed available openings or duplicate launches (Revision 5 §1.1 row 5).
func (a *Arbitrator) RebasePlan(
	snap contract.DecisionSnapshot,
	live contract.LiveRevisionState,
	additionalPendingStarts int,
	policy contract.ContentionPolicy,
	opts *PlanOptions,
) (WorkforceEvaluation, bool, error) {
	if additionalPendingStarts < 0 {
		return WorkforceEvaluation{}, false, fmt.Errorf("%w: negative pending starts %d", contract.ErrInvalidSnapshot, additionalPendingStarts)
	}
	initial, err := a.EvaluateWorkforce(snap, policy, opts)
	if err != nil {
		return WorkforceEvaluation{}, false, err
	}

	stale := false
	for _, act := range initial.Plan.Actions {
		if preErr := contract.CheckActionPreconditions(act, live); preErr != nil {
			stale = true
			break
		}
	}
	if !stale && additionalPendingStarts == 0 &&
		(live.WorkforceRev == 0 || live.WorkforceRev == snap.WorkforceRev) &&
		(live.DemandRev == 0 || live.DemandRev == snap.DemandRev) &&
		(live.PoolRev == 0 || live.PoolRev == snap.PoolRev) &&
		(live.PlanHead == "" || live.PlanHead == snap.PlanHead) {
		return initial, false, nil
	}

	rebased := snap.Clone()
	if live.PlanHead != "" {
		rebased.PlanHead = live.PlanHead
	}
	if live.WorkforceRev > 0 {
		rebased.WorkforceRev = live.WorkforceRev
	}
	if live.DemandRev > 0 {
		rebased.DemandRev = live.DemandRev
	}
	if live.PoolRev > 0 {
		rebased.PoolRev = live.PoolRev
	}
	if len(live.TaskGenerations) > 0 {
		if rebased.TaskGenerations == nil {
			rebased.TaskGenerations = make(map[string]uint64, len(live.TaskGenerations))
		}
		for k, v := range live.TaskGenerations {
			rebased.TaskGenerations[k] = v
		}
	}
	if additionalPendingStarts > 0 {
		rebased.Workforce.Starting += additionalPendingStarts
		rebased.Frontier.PendingLaunches += additionalPendingStarts
		if rebased.Workforce.AdditionalOpenings >= additionalPendingStarts {
			rebased.Workforce.AdditionalOpenings -= additionalPendingStarts
		} else {
			rebased.Workforce.AdditionalOpenings = 0
		}
		if rebased.Workforce.MaxMemberSlots > 0 && rebased.Workforce.Active+rebased.Workforce.Starting > rebased.Workforce.MaxMemberSlots {
			rebased.Workforce.Starting = max(0, rebased.Workforce.MaxMemberSlots-rebased.Workforce.Active)
		}
		if occupied := rebased.Workforce.Active + rebased.Workforce.Starting; rebased.Workforce.Desired < occupied {
			rebased.Workforce.Desired = occupied
		}
	}
	// Remove tasks that have already become actively leased on live state.
	if len(live.ActiveLeases) > 0 && len(rebased.Frontier.ReadyTasks) > 0 {
		filtered := rebased.Frontier.ReadyTasks[:0]
		for _, rt := range rebased.Frontier.ReadyTasks {
			if !live.ActiveLeases[rt.TaskName] {
				filtered = append(filtered, rt)
			}
		}
		rebased.Frontier.ReadyTasks = filtered
	}

	eval, err := a.EvaluateWorkforce(rebased, policy, opts)
	if err != nil {
		return WorkforceEvaluation{}, true, err
	}
	return eval, true, nil
}

// EvaluateWorkforce performs full deterministic workforce elasticity planning
// using the compiled Fari 2 policy, contract resource packing, and existing
// placement dispatch/pin/witness rules.
func (a *Arbitrator) EvaluateWorkforce(
	snap contract.DecisionSnapshot,
	policy contract.ContentionPolicy,
	opts *PlanOptions,
) (WorkforceEvaluation, error) {
	if err := snap.Validate(); err != nil {
		return WorkforceEvaluation{}, err
	}
	if err := policy.Validate(); err != nil {
		return WorkforceEvaluation{}, err
	}
	if opts == nil {
		opts = &PlanOptions{}
	}

	actorRole := opts.ActorRole
	if actorRole == "" {
		actorRole = contract.RoleCoordinator
	}
	if !actorRole.Valid() {
		return WorkforceEvaluation{}, fmt.Errorf("%w: invalid actor role %q", contract.ErrAuthorityDenied, actorRole)
	}
	withinScope := true
	if opts.WithinScope != nil {
		withinScope = *opts.WithinScope
	}
	withinBudget := snap.Quota.BudgetRemainingPct > 0 && snap.Quota.QuotaRemainingPct > 0

	// Account for pending starts immediately: issued spawns count against
	// occupancy and openings right away, never as free slots or confirmed active.
	pending := max(snap.Workforce.Starting, snap.Frontier.PendingLaunches)
	occupied := snap.Workforce.Active + pending

	// Effective remaining member openings, strictly honoring MaxMemberSlots and
	// deducting any PendingLaunches not yet reflected in Workforce.Starting.
	openings := snap.Workforce.AdditionalOpenings
	if snap.Frontier.PendingLaunches > snap.Workforce.Starting {
		unaccounted := snap.Frontier.PendingLaunches - snap.Workforce.Starting
		if unaccounted >= openings {
			openings = 0
		} else {
			openings -= unaccounted
		}
	}
	if snap.Workforce.MaxMemberSlots > 0 {
		capRem := max(0, snap.Workforce.MaxMemberSlots-occupied)
		if capRem < openings {
			openings = capRem
		}
	}

	// Determine whether contraction is required (target < active + pending).
	hasExcessActive := false
	desiredTarget := occupied
	if opts.ExplicitTargetSlots != nil {
		if *opts.ExplicitTargetSlots < 0 {
			return WorkforceEvaluation{}, fmt.Errorf("%w: explicit target slots cannot be negative", contract.ErrInvalidDecision)
		}
		if *opts.ExplicitTargetSlots < occupied {
			hasExcessActive = true
			desiredTarget = *opts.ExplicitTargetSlots
		}
	} else if snap.Workforce.Desired < occupied &&
		(snap.Workforce.Desired > 0 || (openings == 0 && len(snap.Frontier.ReadyTasks) == 0 && len(snap.Frontier.EligibleReviews) == 0)) {
		hasExcessActive = true
		desiredTarget = snap.Workforce.Desired
	}

	// Separate active-lease tasks so we never dispatch an already-active task.
	activeLeaseTasks := make(map[string]contract.ActiveLeaseView, len(snap.Frontier.ActiveLeases))
	hasSafeYieldLease := false
	var safeYieldLeaseMembers []string
	for _, al := range snap.Frontier.ActiveLeases {
		activeLeaseTasks[al.TaskName] = al
		if al.SafeYieldPoint {
			hasSafeYieldLease = true
			if al.MemberName != "" {
				safeYieldLeaseMembers = append(safeYieldLeaseMembers, al.MemberName)
			}
		}
	}
	slices.Sort(safeYieldLeaseMembers)

	// Collect eligible independent reviews (quorum not yet met, deduplicated).
	eligibleReviews := collectEligibleReviews(snap.Frontier.EligibleReviews)
	// Collect assignable ready tasks (excluding already-active leases), ordered
	// by dependency-unlocking first, then critical-path weight, then stable name.
	readyTasks := collectOrderedReadyTasks(snap.Frontier.ReadyTasks, activeLeaseTasks)

	// Pending starts already in flight cover part of the unclaimed frontier so
	// we never launch duplicate workers for the same unclaimed tasks.
	uncoveredTotal := max(0, len(eligibleReviews)+len(readyTasks)-pending)
	hasReadyWork := uncoveredTotal > 0

	// Determine whether all ready work is optional parallel refill vs critical
	// progress (dependency-unlocking or independent verification).
	hasDepUnlock := false
	for _, rt := range readyTasks {
		if rt.DependencyUnlocking {
			hasDepUnlock = true
			break
		}
	}
	hasEligibleReviews := len(eligibleReviews) > 0
	onlyOptionalRefill := (hasReadyWork && !hasDepUnlock && !hasEligibleReviews && snap.Workforce.Active > 0) ||
		(!hasReadyWork && hasSafeYieldLease)
	hasSafeYield := hasSafeYieldLease || (hasReadyWork && onlyOptionalRefill)

	otherSwarmBlocked := snap.Pool.Contention.BlockedSwarmCount > 0 ||
		(opts.VoluntaryYieldRequested && snap.Pool.Contention.WaitingSwarmCount > 0)
	hasConsolidation := opts.Consolidation != nil &&
		(len(opts.Consolidation.Merges) > 0 || len(opts.Consolidation.RetireCandidates) > 0)

	// Jointly pack eligible reviews + ready tasks against pool.Free & openings.
	// Note: independent reviews and worker tasks share ONE pool with zero
	// reviewer carve-out and zero future withholding (Revision 5 §§1.5, 5).
	fitLimit := min(openings, uncoveredTotal)
	packRes := packFrontierJointly(snap.Pool.Free, eligibleReviews, readyTasks, fitLimit)
	anyFits := len(packRes.fittingReviews)+len(packRes.fittingTasks) > 0

	// Evaluate the compiled Fari 2 elasticity_mode decision.
	modeRes, err := ElasticPolicyElasticityMode(ElasticPolicyElasticityModeInput{
		PoolCordoned:       snap.Pool.Cordoned,
		PauseStarts:        snap.Pool.Pressure.PauseStarts,
		BudgetExhausted:    snap.Quota.BudgetRemainingPct == 0,
		QuotaExhausted:     snap.Quota.QuotaRemainingPct == 0,
		HasExcessActive:    hasExcessActive,
		StalledNoProgress:  opts.StalledNoProgress,
		HasReadyWork:       hasReadyWork,
		HasOpenings:        openings > 0,
		SerialFrontier:     snap.Frontier.SerialFrontier,
		AnyFits:            anyFits,
		OtherSwarmBlocked:  otherSwarmBlocked,
		OnlyOptionalRefill: onlyOptionalRefill,
		HasSafeYield:       hasSafeYield,
		HasConsolidation:   hasConsolidation,
	})
	if err != nil || modeRes.Ruling != "grant" {
		return WorkforceEvaluation{}, fmt.Errorf("%w: elasticity_mode fari error: %v (%s)", contract.ErrInvalidDecision, err, modeRes.Reason)
	}

	eval := WorkforceEvaluation{
		Mode:                   modeRes.Value,
		PendingStartsAccounted: pending,
		LimitingDimension:      packRes.limitingDim,
		UnfitTaskCount:         packRes.unfitTasks,
		UnfitReviewCount:       packRes.unfitReviews,
		Plan: contract.WorkforcePlan{
			TargetActive: occupied,
		},
		WorkforceDisposition: contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "workforce aligned",
		},
		ResourcesDisposition: contract.DimensionDisposition{
			Dimension: contract.DimResources,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonOK,
			Summary:   "pool capacity checked",
		},
		VerificationDisposition: contract.DimensionDisposition{
			Dimension: contract.DimVerification,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "no pending reviews",
		},
		CooperationDisposition: contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "no peer yield required",
		},
	}

	snapTok := sanitizeActionToken(snap.SnapshotID)
	basePrecond := contract.ActionPreconditions{
		ExpectedWorkforceRev: snap.WorkforceRev,
		ExpectedDemandRev:    snap.DemandRev,
	}

	switch modeRes.Value {
	case "contract":
		excess := occupied - desiredTarget
		cancelPending := min(pending, excess)
		drainRunning := excess - cancelPending
		authMode, authErr := contract.CheckActionAuthority(contract.ActionContract, actorRole, true, withinScope, false)
		if authErr != nil {
			return WorkforceEvaluation{}, authErr
		}
		eval.Plan.TargetActive = desiredTarget
		eval.Plan.DrainExcessCount = drainRunning
		eval.CancelPendingCount = cancelPending
		eval.DrainRunningCount = drainRunning
		eval.Plan.Actions = []contract.Action{
			{
				ActionID:      "elastic-contract-" + snapTok,
				Kind:          contract.ActionContract,
				Dimension:     contract.DimWorkforce,
				Subject:       contract.ActionSubject{GroupID: GroupWorkersMain},
				AuthorityMode: authMode,
				Preconditions: basePrecond,
				Reason:        contract.ReasonOK,
				Params: contract.ActionParams{
					TargetSlots: desiredTarget,
					DeltaSlots:  -excess,
				},
			},
		}
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("contract target to %d: cancel %d pending starts and drain %d running", desiredTarget, cancelPending, drainRunning),
		}

	case "blocked_cordoned":
		reason := snap.Pool.CordonReason
		if reason == "" || !reason.Valid() {
			reason = contract.ReasonPoolCordoned
		}
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionBlocked,
			Reason:    reason,
			Summary:   "new launches blocked while pool is cordoned",
		}
		eval.ResourcesDisposition = contract.DimensionDisposition{
			Dimension: contract.DimResources,
			Status:    contract.DispositionBlocked,
			Reason:    reason,
			Summary:   "pool cordoned pending reconciliation",
		}
		if openings > 0 {
			eval.Plan.UnusedSlotsExplanation = fmt.Sprintf("%d additional openings held back because pool is cordoned", openings)
		}

	case "blocked_pressure":
		limitDim := "memory_mib"
		reason := contract.ReasonWaitingMemory
		if !snap.Pool.Pressure.MemoryPressureHigh && snap.Pool.Pressure.CPUPressureHigh {
			limitDim = "cpu_milli"
			reason = contract.ReasonWaitingCPU
		} else if !snap.Pool.Pressure.MemoryPressureHigh {
			limitDim = ""
			reason = contract.ReasonWaitingCapacity
		}
		eval.LimitingDimension = limitDim
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension:         contract.DimWorkforce,
			Status:            contract.DispositionBlocked,
			Reason:            reason,
			LimitingDimension: limitDim,
			Summary:           "starts paused due to resource pressure",
		}
		eval.ResourcesDisposition = contract.DimensionDisposition{
			Dimension:         contract.DimResources,
			Status:            contract.DispositionBlocked,
			Reason:            reason,
			LimitingDimension: limitDim,
			Summary:           "resource pressure paused new starts without enlarging envelope",
		}
		if openings > 0 {
			eval.Plan.UnusedSlotsExplanation = fmt.Sprintf("%d additional openings held back because resource pressure paused starts", openings)
		}

	case "blocked_budget":
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionBlocked,
			Reason:    contract.ReasonBudgetExhausted,
			Summary:   "cannot expand because remaining budget is exhausted",
		}
		if openings > 0 {
			eval.Plan.UnusedSlotsExplanation = fmt.Sprintf("%d additional openings held back because budget is exhausted", openings)
		}

	case "blocked_quota":
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionBlocked,
			Reason:    contract.ReasonQuotaExhausted,
			Summary:   "cannot expand because remaining model quota is exhausted",
		}
		if openings > 0 {
			eval.Plan.UnusedSlotsExplanation = fmt.Sprintf("%d additional openings held back because model quota is exhausted", openings)
		}

	case "yield":
		// Voluntary yield: preserve long-term desired target (unlike Contract),
		// never force-stop non-yieldable running jobs, and never pair ActionYield
		// with ActionExpand on workers-main.
		longTermTarget := max(snap.Workforce.Desired, occupied)
		eval.Plan.TargetActive = longTermTarget
		authMode, authErr := contract.CheckActionAuthority(contract.ActionYield, actorRole, withinBudget, withinScope, false)
		if authErr != nil {
			return WorkforceEvaluation{}, authErr
		}
		yieldAction := contract.Action{
			ActionID:      "elastic-yield-" + snapTok,
			Kind:          contract.ActionYield,
			Dimension:     contract.DimCooperation,
			Subject:       contract.ActionSubject{GroupID: GroupWorkersMain},
			AuthorityMode: authMode,
			Preconditions: basePrecond,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				TargetSlots: longTermTarget,
				DeltaSlots:  0,
			},
		}
		eval.Plan.Actions = []contract.Action{yieldAction}
		eval.YieldedMembers = slices.Clone(safeYieldLeaseMembers)
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonOK,
			Summary:   "voluntarily skipped optional refill while keeping long-term target",
		}
		eval.CooperationDisposition = contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "voluntarily yielding optional refill or safe checkpoint to unblock waiting peer",
		}
		if openings > 0 {
			eval.Plan.UnusedSlotsExplanation = fmt.Sprintf("%d additional openings voluntarily yielded so a compute-blocked peer can progress", openings)
		}

	case "keep_stalled":
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "incumbent stalled without verified progress; withholding optional parallel refill",
		}
		if openings > 0 {
			eval.Plan.UnusedSlotsExplanation = fmt.Sprintf("%d additional openings unused because stalled incumbent will not receive extra optional parallelism", openings)
		}

	case "consolidate":
		consPlan, consErr := a.PlanConsolidation(snap, *opts.Consolidation)
		if consErr != nil {
			return WorkforceEvaluation{}, consErr
		}
		eval.Plan.TargetActive = consPlan.TargetActive
		eval.Plan.Actions = consPlan.Actions
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   consPlan.Explanation,
		}
		if openings > 0 {
			eval.Plan.UnusedSlotsExplanation = fmt.Sprintf("%d additional openings unused while consolidating pending work", openings)
		}

	case "keep_serial":
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonSerialFrontier,
			Summary:   fmt.Sprintf("stay at %d; serial frontier cannot use an extra worker", occupied),
		}
		if openings > 0 {
			eval.Plan.UnusedSlotsExplanation = fmt.Sprintf("%d member openings intentionally unused on serial frontier", openings)
		}

	case "keep_no_ready":
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoReadyWork,
			Summary:   fmt.Sprintf("stay at %d; no additional ready tasks or eligible reviews", occupied),
		}
		if openings > 0 {
			eval.Plan.UnusedSlotsExplanation = buildUnusedSlotsExplanation(openings, 0, 0, snap.Frontier, "", false)
		}

	case "keep_at_cap":
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   fmt.Sprintf("at member concurrency cap (%d occupied including %d pending starts)", occupied, pending),
		}

	case "blocked_capacity":
		reason := reasonForLimitingDimension(packRes.limitingDim)
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension:         contract.DimWorkforce,
			Status:            contract.DispositionBlocked,
			Reason:            reason,
			LimitingDimension: packRes.limitingDim,
			Summary:           fmt.Sprintf("zero fitting profiles in pool (%s); reconsider on capacity release", packRes.limitingDim),
		}
		eval.ResourcesDisposition = contract.DimensionDisposition{
			Dimension:         contract.DimResources,
			Status:            contract.DispositionBlocked,
			Reason:            reason,
			LimitingDimension: packRes.limitingDim,
			Summary:           fmt.Sprintf("limiting dimension %s blocks all %d ready items", packRes.limitingDim, uncoveredTotal),
		}
		if openings > 0 {
			eval.Plan.UnusedSlotsExplanation = fmt.Sprintf("%d member openings held back because %s fits 0 profiles; reconsider on capacity release without waiting for a turn", openings, nonEmptyDim(packRes.limitingDim))
		}

	case "expand":
		if err := a.buildExpandPlan(snap, opts, actorRole, withinBudget, withinScope, occupied, openings, packRes, snapTok, basePrecond, &eval); err != nil {
			return WorkforceEvaluation{}, err
		}
	}

	// Sort and verify compatibility across all emitted actions before returning.
	if len(eval.Plan.Actions) > 0 {
		sorted, sortErr := contract.SortActionsForExecution(eval.Plan.Actions)
		if sortErr != nil {
			return WorkforceEvaluation{}, sortErr
		}
		eval.Plan.Actions = sorted
	}
	if eval.Plan.UnusedSlotsExplanation != "" {
		if err := contract.ValidatePublicText("unused_slots_explanation", eval.Plan.UnusedSlotsExplanation); err != nil {
			return WorkforceEvaluation{}, err
		}
	}
	return eval, nil
}

func (a *Arbitrator) buildExpandPlan(
	snap contract.DecisionSnapshot,
	opts *PlanOptions,
	actorRole contract.MemberRole,
	withinBudget, withinScope bool,
	occupied, openings int,
	packRes frontierPackResult,
	snapTok string,
	basePrecond contract.ActionPreconditions,
	eval *WorkforceEvaluation,
) error {
	pinnedNames := make(map[string]struct{}, len(snap.Quota.PinnedMembers)+len(snap.Frontier.ActiveLeases))
	for _, p := range snap.Quota.PinnedMembers {
		pinnedNames[p] = struct{}{}
	}
	for _, al := range snap.Frontier.ActiveLeases {
		if al.ModelPinned {
			pinnedNames[al.MemberName] = struct{}{}
		}
	}

	// Separate concrete idle/parked members (if supplied) from aggregate Parked count.
	hasRoster := len(opts.Members) > 0
	var workerMatch memberMatchResult
	var reviewMatch memberMatchResult
	if hasRoster {
		reviewMatch = matchReviewersFromRoster(packRes.fittingReviews, opts, pinnedNames)
		workerMatch = matchWorkersFromRoster(packRes.fittingTasks, opts, pinnedNames, reviewMatch.usedMembers)
		eval.SkippedPinnedMembers = uniqueSortedStrings(append(reviewMatch.skippedPinned, workerMatch.skippedPinned...))
		eval.SkippedAuthorReviewers = uniqueSortedStrings(reviewMatch.skippedAuthors)
	} else {
		// Aggregate-only snapshot mode (e.g., DecisionSnapshot golden fixtures):
		// wake parked members first for ready worker tasks, then batch-spawn remainder.
		// Reviewers are never substituted with generic parked workers when roles are unknown.
		workerWake := min(snap.Workforce.Parked, len(packRes.fittingTasks))
		workerMatch = memberMatchResult{
			wakeCount:     workerWake,
			spawnCount:    len(packRes.fittingTasks) - workerWake,
			wakeTaskNames: taskNamesOf(packRes.fittingTasks[:workerWake]),
			spawnTasks:    taskNamesOf(packRes.fittingTasks[workerWake:]),
		}
		reviewMatch = memberMatchResult{
			spawnCount:  len(packRes.fittingReviews),
			reviewTasks: reviewTaskNamesOf(packRes.fittingReviews),
		}
	}

	totalNewWorkers := workerMatch.reuseCount + workerMatch.wakeCount + workerMatch.spawnCount
	totalNewReviews := reviewMatch.reuseCount + reviewMatch.wakeCount + reviewMatch.spawnCount
	totalAdded := totalNewWorkers + totalNewReviews
	targetActive := occupied + totalAdded

	eval.Plan.TargetActive = targetActive
	eval.Plan.ReuseIdleMembers = uniqueSortedStrings(append(workerMatch.reuseMembers, reviewMatch.reuseMembers...))
	eval.Plan.WakeParkedMembers = uniqueSortedStrings(append(workerMatch.wakeMembers, reviewMatch.wakeMembers...))
	eval.Plan.SpawnMissingWorkers = workerMatch.spawnCount
	eval.Plan.SpawnMissingReviewers = reviewMatch.spawnCount
	eval.ReuseIdleCount = workerMatch.reuseCount + reviewMatch.reuseCount
	eval.WakeParkedCount = workerMatch.wakeCount + reviewMatch.wakeCount
	eval.DispatchedTasks = taskNamesOf(packRes.fittingTasks)
	eval.DispatchedReviews = reviewTaskNamesOf(packRes.fittingReviews)

	expandReason := contract.ReasonOK
	if packRes.unfitTasks > 0 || packRes.unfitReviews > 0 {
		expandReason = reasonForLimitingDimension(packRes.limitingDim)
	}

	poolPrecond := basePrecond
	poolPrecond.ExpectedPoolRev = snap.PoolRev

	var actions []contract.Action
	var workerDeps []string

	// If another swarm is compute-blocked and this swarm already has active work,
	// voluntarily yield optional non-dependency-unlocking worker refills while
	// still allowing independent verification reviews to run in parallel.
	yieldOptionalWorkers := (snap.Pool.Contention.BlockedSwarmCount > 0 ||
		(opts.VoluntaryYieldRequested && snap.Pool.Contention.WaitingSwarmCount > 0)) &&
		snap.Workforce.Active > 0 &&
		totalNewWorkers > 0 &&
		!anyDependencyUnlocking(packRes.fittingTasks)
	if yieldOptionalWorkers {
		workerMatch = memberMatchResult{}
		totalNewWorkers = 0
		totalAdded = totalNewReviews
		targetActive = max(snap.Workforce.Desired, occupied+totalNewReviews)
		eval.Plan.TargetActive = targetActive
		eval.Plan.ReuseIdleMembers = uniqueSortedStrings(reviewMatch.reuseMembers)
		eval.Plan.WakeParkedMembers = uniqueSortedStrings(reviewMatch.wakeMembers)
		eval.Plan.SpawnMissingWorkers = 0
		eval.ReuseIdleCount = reviewMatch.reuseCount
		eval.WakeParkedCount = reviewMatch.wakeCount
		eval.DispatchedTasks = nil

		yMode, yErr := contract.CheckActionAuthority(contract.ActionYield, actorRole, withinBudget, withinScope, false)
		if yErr != nil {
			return yErr
		}
		actions = append(actions, contract.Action{
			ActionID:      "elastic-yield-" + snapTok,
			Kind:          contract.ActionYield,
			Dimension:     contract.DimCooperation,
			Subject:       contract.ActionSubject{GroupID: GroupWorkersMain},
			AuthorityMode: yMode,
			Preconditions: basePrecond,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				TargetSlots: targetActive,
				DeltaSlots:  0,
			},
		})
		eval.CooperationDisposition = contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "voluntarily yielding optional worker refill while starting independent reviews",
		}
	}

	// Phase 4 (before spawn): reuse eligible idle members.
	if workerMatch.reuseCount > 0 {
		mode, err := contract.CheckActionAuthority(contract.ActionAssignMember, actorRole, withinBudget, withinScope, false)
		if err != nil {
			return err
		}
		actID := "elastic-assign-" + snapTok
		actions = append(actions, contract.Action{
			ActionID:      actID,
			Kind:          contract.ActionAssignMember,
			Dimension:     contract.DimWorkforce,
			Subject:       contract.ActionSubject{GroupID: GroupWorkersMain},
			AuthorityMode: mode,
			Preconditions: basePrecond,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				ReuseIdleCount:  workerMatch.reuseCount,
				AssignTaskNames: workerMatch.reuseTaskNames,
			},
		})
		workerDeps = append(workerDeps, actID)
	}
	if workerMatch.wakeCount > 0 {
		mode, err := contract.CheckActionAuthority(contract.ActionWakeMember, actorRole, withinBudget, withinScope, false)
		if err != nil {
			return err
		}
		actID := "elastic-wake-" + snapTok
		actions = append(actions, contract.Action{
			ActionID:      actID,
			Kind:          contract.ActionWakeMember,
			Dimension:     contract.DimWorkforce,
			Subject:       contract.ActionSubject{GroupID: GroupWorkersMain},
			AuthorityMode: mode,
			Preconditions: basePrecond,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				ReuseIdleCount:  workerMatch.wakeCount,
				AssignTaskNames: workerMatch.wakeTaskNames,
			},
		})
		workerDeps = append(workerDeps, actID)
	}
	if reviewMatch.wakeCount > 0 {
		mode, err := contract.CheckActionAuthority(contract.ActionWakeMember, actorRole, withinBudget, withinScope, false)
		if err != nil {
			return err
		}
		actions = append(actions, contract.Action{
			ActionID:      "elastic-wake-reviewers-" + snapTok,
			Kind:          contract.ActionWakeMember,
			Dimension:     contract.DimVerification,
			Subject:       contract.ActionSubject{GroupID: GroupReviewersMain},
			AuthorityMode: mode,
			Preconditions: basePrecond,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				ReuseIdleCount:  reviewMatch.wakeCount,
				ReviewTaskNames: reviewMatch.wakeTaskNames,
			},
		})
	}

	// Phase 3: start independent verification in parallel with worker expansion.
	if totalNewReviews > 0 {
		mode, err := contract.CheckActionAuthority(contract.ActionStartVerification, actorRole, withinBudget, withinScope, false)
		if err != nil {
			return err
		}
		actions = append(actions, contract.Action{
			ActionID:      "elastic-verify-" + snapTok,
			Kind:          contract.ActionStartVerification,
			Dimension:     contract.DimVerification,
			Subject:       contract.ActionSubject{GroupID: GroupReviewersMain},
			AuthorityMode: mode,
			Preconditions: poolPrecond,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				ReuseIdleCount:  reviewMatch.reuseCount + reviewMatch.wakeCount,
				SpawnBatchCount: reviewMatch.spawnCount,
				ReviewTaskNames: reviewTaskNamesOf(packRes.fittingReviews),
				ProfileID:       commonReviewProfileID(packRes.fittingReviews),
			},
		})
		eval.VerificationDisposition = contract.DimensionDisposition{
			Dimension: contract.DimVerification,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("start %d eligible independent reviews in parallel", totalNewReviews),
		}
	}

	// Phase 5: batch-spawn missing worker roles (single batch, zero artificial ramp).
	if workerMatch.spawnCount > 0 {
		mode, err := contract.CheckActionAuthority(contract.ActionExpand, actorRole, withinBudget, withinScope, false)
		if err != nil {
			return err
		}
		actions = append(actions, contract.Action{
			ActionID:         "elastic-expand-" + snapTok,
			Kind:             contract.ActionExpand,
			Dimension:        contract.DimWorkforce,
			Subject:          contract.ActionSubject{GroupID: GroupWorkersMain},
			AuthorityMode:    mode,
			Preconditions:    poolPrecond,
			DependsOnActions: workerDeps,
			Reason:           expandReason,
			Params: contract.ActionParams{
				TargetSlots:     targetActive,
				DeltaSlots:      totalAdded,
				ReuseIdleCount:  workerMatch.reuseCount + workerMatch.wakeCount,
				SpawnBatchCount: workerMatch.spawnCount,
				AssignTaskNames: workerMatch.spawnTasks,
				ProfileID:       commonTaskProfileID(packRes.fittingTasks),
			},
		})
	}

	eval.Plan.Actions = actions

	// Populate Workforce & Resources dispositions cleanly.
	if packRes.unfitTasks > 0 || packRes.unfitReviews > 0 {
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension:         contract.DimWorkforce,
			Status:            contract.DispositionAct,
			Reason:            expandReason,
			LimitingDimension: packRes.limitingDim,
			Summary:           fmt.Sprintf("launch %d fitting jobs; %d deferred on %s", totalAdded, packRes.unfitTasks+packRes.unfitReviews, nonEmptyDim(packRes.limitingDim)),
		}
		eval.ResourcesDisposition = contract.DimensionDisposition{
			Dimension:         contract.DimResources,
			Status:            contract.DispositionBlocked,
			Reason:            expandReason,
			LimitingDimension: packRes.limitingDim,
			Summary:           fmt.Sprintf("%s fits %d profiles; %d deferred until capacity release", nonEmptyDim(packRes.limitingDim), totalAdded, packRes.unfitTasks+packRes.unfitReviews),
		}
	} else {
		eval.WorkforceDisposition = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("expand to %d in one batch: reuse %d, wake %d, spawn %d workers and %d reviewers", targetActive, eval.ReuseIdleCount, eval.WakeParkedCount, workerMatch.spawnCount, reviewMatch.spawnCount),
		}
		eval.ResourcesDisposition = contract.DimensionDisposition{
			Dimension: contract.DimResources,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("all %d selected profiles fit in local pool", totalAdded),
		}
	}

	if unused := openings - totalAdded; unused > 0 {
		eval.Plan.UnusedSlotsExplanation = buildUnusedSlotsExplanation(
			unused, totalNewWorkers, totalNewReviews, snap.Frontier, packRes.limitingDim, packRes.unfitTasks+packRes.unfitReviews > 0,
		)
	}
	return nil
}

type frontierPackResult struct {
	fittingReviews []contract.EligibleReviewView
	fittingTasks   []contract.ReadyTaskView
	unfitReviews   int
	unfitTasks     int
	limitingDim    string
	allocated      contract.ResourceVector
}

func collectEligibleReviews(reviews []contract.EligibleReviewView) []contract.EligibleReviewView {
	if len(reviews) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(reviews))
	out := make([]contract.EligibleReviewView, 0, len(reviews))
	for _, r := range reviews {
		// Never lower quorum or double-schedule already-covered reviews.
		if r.RequiredWitness > 0 && r.ActiveWitness >= r.RequiredWitness {
			continue
		}
		key := r.ReviewID
		if key == "" {
			key = r.TaskName
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, r)
	}
	slices.SortStableFunc(out, func(a, b contract.EligibleReviewView) int {
		if c := strings.Compare(a.TaskName, b.TaskName); c != 0 {
			return c
		}
		return strings.Compare(a.ReviewID, b.ReviewID)
	})
	return out
}

func collectOrderedReadyTasks(tasks []contract.ReadyTaskView, activeLeases map[string]contract.ActiveLeaseView) []contract.ReadyTaskView {
	if len(tasks) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(tasks))
	out := make([]contract.ReadyTaskView, 0, len(tasks))
	for _, t := range tasks {
		if _, active := activeLeases[t.TaskName]; active {
			continue
		}
		if _, dup := seen[t.TaskName]; dup {
			continue
		}
		seen[t.TaskName] = struct{}{}
		out = append(out, t)
	}
	slices.SortStableFunc(out, func(a, b contract.ReadyTaskView) int {
		if a.DependencyUnlocking != b.DependencyUnlocking {
			if a.DependencyUnlocking {
				return -1
			}
			return 1
		}
		if a.CriticalPathWeight != b.CriticalPathWeight {
			if a.CriticalPathWeight > b.CriticalPathWeight {
				return -1
			}
			return 1
		}
		return strings.Compare(a.TaskName, b.TaskName)
	})
	return out
}

// packFrontierJointly selects a jointly feasible set of eligible independent
// reviews and ready worker tasks against poolFree and slotLimit using exact
// multi-dimensional ResourceVector.Add + FitsIn (CPU, RAM, exact+wildcard GPUs).
// No future withholding: a larger non-fitting item never blocks a smaller
// fitting item behind it.
func packFrontierJointly(
	poolFree contract.ResourceVector,
	reviews []contract.EligibleReviewView,
	tasks []contract.ReadyTaskView,
	slotLimit int,
) frontierPackResult {
	var res frontierPackResult
	if slotLimit <= 0 {
		return res
	}
	selectedCount := 0

	// Safety & independent verification prioritized alongside dependency-unlocking work
	// from the same shared pool (no reviewer carve-out, no future withholding).
	for _, r := range reviews {
		if selectedCount >= slotLimit {
			break
		}
		next, err := res.allocated.Add(r.Vector)
		if err != nil {
			res.unfitReviews++
			if res.limitingDim == "" {
				res.limitingDim = "capacity"
			}
			continue
		}
		if fits, lim := next.FitsIn(poolFree); fits {
			res.allocated = next
			res.fittingReviews = append(res.fittingReviews, r)
			selectedCount++
		} else {
			res.unfitReviews++
			if res.limitingDim == "" {
				res.limitingDim = lim
			}
		}
	}

	for _, t := range tasks {
		if selectedCount >= slotLimit {
			break
		}
		next, err := res.allocated.Add(t.Vector)
		if err != nil {
			res.unfitTasks++
			if res.limitingDim == "" {
				res.limitingDim = "capacity"
			}
			continue
		}
		if fits, lim := next.FitsIn(poolFree); fits {
			res.allocated = next
			res.fittingTasks = append(res.fittingTasks, t)
			selectedCount++
		} else {
			res.unfitTasks++
			if res.limitingDim == "" {
				res.limitingDim = lim
			}
		}
	}
	return res
}

type memberMatchResult struct {
	reuseMembers   []string
	wakeMembers    []string
	reuseCount     int
	wakeCount      int
	spawnCount     int
	reuseTaskNames []string
	wakeTaskNames  []string
	spawnTasks     []string
	reviewTasks    []string
	usedMembers    map[string]bool
	skippedPinned  []string
	skippedAuthors []string
}

func matchReviewersFromRoster(
	reviews []contract.EligibleReviewView,
	opts *PlanOptions,
	pinnedNames map[string]struct{},
) memberMatchResult {
	res := memberMatchResult{usedMembers: make(map[string]bool)}
	if len(reviews) == 0 {
		return res
	}

	for _, rev := range reviews {
		authorFam := ""
		if opts.ReviewAuthorFamilies != nil {
			authorFam = placement.NormalizeCrossFamily(opts.ReviewAuthorFamilies[rev.AuthorMember])
		}
		preferredFam := ""
		if authorFam != "" {
			preferredFam = placement.CrossFamilyOpposite(authorFam)
		}

		// Try idle verifiers first, then parked verifiers (wake before spawn).
		picked, found := pickBestVerifier(opts.Members, rev, authorFam, preferredFam, opts.RequireStrictCrossFamily, pinnedNames, res.usedMembers, &res)
		if !found {
			res.spawnCount++
			res.reviewTasks = append(res.reviewTasks, rev.TaskName)
			continue
		}
		res.usedMembers[picked.Name] = true
		if picked.State == MemberStateIdle {
			res.reuseCount++
			res.reuseMembers = append(res.reuseMembers, picked.Name)
			res.reuseTaskNames = append(res.reuseTaskNames, rev.TaskName)
		} else {
			res.wakeCount++
			res.wakeMembers = append(res.wakeMembers, picked.Name)
			res.wakeTaskNames = append(res.wakeTaskNames, rev.TaskName)
		}
		res.reviewTasks = append(res.reviewTasks, rev.TaskName)
	}
	return res
}

func pickBestVerifier(
	members []MemberCandidate,
	rev contract.EligibleReviewView,
	authorFam, preferredFam string,
	requireStrictCrossFamily bool,
	pinnedNames map[string]struct{},
	used map[string]bool,
	res *memberMatchResult,
) (MemberCandidate, bool) {
	bestIdx := -1
	bestStateRank := 99 // 0 = idle, 1 = parked
	bestFamRank := 99   // 0 = opposite family, 1 = distinct family, 2 = other
	for i, m := range members {
		if used[m.Name] || (m.State != MemberStateIdle && m.State != MemberStateParked) {
			continue
		}
		isAuthor := rev.AuthorMember != "" && m.Name == rev.AuthorMember
		memFam := m.NormalizedFamily()
		sameFam := authorFam != "" && memFam != "" && memFam == authorFam

		fariRes, err := ElasticPolicyMemberReuseEligible(ElasticPolicyMemberReuseEligibleInput{
			MemberHealthy:       m.IsHealthy(),
			MemberRole:          exactASCII(string(m.Role)),
			TargetKind:          "review",
			RoleMatchesRequired: true,
			IsTaskAuthor:        isAuthor,
			MemberStrictPin:     m.IsStrictlyPinned(pinnedNames),
			RequiresModelChange: false,
			SameModelFamily:     sameFam,
			RequireCrossFamily:  requireStrictCrossFamily,
		})
		if err != nil || fariRes.Ruling != "grant" {
			if isAuthor {
				res.skippedAuthors = append(res.skippedAuthors, m.Name)
			}
			continue
		}
		stateRank := 1
		if m.State == MemberStateIdle {
			stateRank = 0
		}
		famRank := 2
		if preferredFam != "" && memFam == preferredFam {
			famRank = 0
		} else if authorFam != "" && memFam != "" && memFam != authorFam {
			famRank = 1
		}
		if bestIdx < 0 ||
			stateRank < bestStateRank ||
			(stateRank == bestStateRank && famRank < bestFamRank) ||
			(stateRank == bestStateRank && famRank == bestFamRank && m.Name < members[bestIdx].Name) {
			bestIdx = i
			bestStateRank = stateRank
			bestFamRank = famRank
		}
	}
	if bestIdx < 0 {
		return MemberCandidate{}, false
	}
	return members[bestIdx], true
}

func matchWorkersFromRoster(
	tasks []contract.ReadyTaskView,
	opts *PlanOptions,
	pinnedNames map[string]struct{},
	alreadyUsed map[string]bool,
) memberMatchResult {
	res := memberMatchResult{usedMembers: make(map[string]bool, len(alreadyUsed))}
	for k, v := range alreadyUsed {
		res.usedMembers[k] = v
	}
	if len(tasks) == 0 {
		return res
	}

	// Track all active/available dedicated worker prefixes (mirroring task_dispatch.go).
	var allPrefixes []string
	for _, m := range opts.Members {
		if (m.Role == contract.RoleWorker || m.Role == contract.RoleExec) && m.TaskPrefix != "" && !slices.Contains(allPrefixes, m.TaskPrefix) {
			allPrefixes = append(allPrefixes, m.TaskPrefix)
		}
	}

	for _, t := range tasks {
		meta := opts.TaskMeta[t.TaskName]
		reqRank := placement.CostTierRank(t.CostTier)

		// Determine if any qualifying (rank >= reqRank) worker exists in roster.
		hasQualifying := false
		if reqRank > 0 {
			for _, m := range opts.Members {
				if (m.Role == contract.RoleWorker || m.Role == contract.RoleExec) && m.IsHealthy() && m.EffectiveCostRank() >= reqRank && m.hasCapabilities(meta.CapabilityTags) {
					hasQualifying = true
					break
				}
			}
		}

		picked, found := pickBestWorker(opts.Members, t, meta, reqRank, hasQualifying, allPrefixes, pinnedNames, res.usedMembers, &res)
		if !found {
			res.spawnCount++
			res.spawnTasks = append(res.spawnTasks, t.TaskName)
			continue
		}
		res.usedMembers[picked.Name] = true
		if picked.State == MemberStateIdle {
			res.reuseCount++
			res.reuseMembers = append(res.reuseMembers, picked.Name)
			res.reuseTaskNames = append(res.reuseTaskNames, t.TaskName)
		} else {
			res.wakeCount++
			res.wakeMembers = append(res.wakeMembers, picked.Name)
			res.wakeTaskNames = append(res.wakeTaskNames, t.TaskName)
		}
	}
	return res
}

func pickBestWorker(
	members []MemberCandidate,
	t contract.ReadyTaskView,
	meta TaskMetadata,
	reqRank int,
	hasQualifying bool,
	allPrefixes []string,
	pinnedNames map[string]struct{},
	used map[string]bool,
	res *memberMatchResult,
) (MemberCandidate, bool) {
	hasDedicatedPool := false
	for _, pfx := range allPrefixes {
		if strings.HasPrefix(t.TaskName, pfx) {
			hasDedicatedPool = true
			break
		}
	}

	bestIdx := -1
	bestStateRank := 99 // 0 = idle, 1 = parked
	bestPfxLen := -99   // longer prefix match wins; -1 = unprefixed
	bestGap := 999      // smallest non-negative (memberRank - reqRank) wins

	for i, m := range members {
		if used[m.Name] || (m.State != MemberStateIdle && m.State != MemberStateParked) {
			continue
		}
		if !m.hasCapabilities(meta.CapabilityTags) {
			continue
		}
		prefixMatched := m.TaskPrefix != "" && strings.HasPrefix(t.TaskName, m.TaskPrefix)
		if m.TaskPrefix != "" && !prefixMatched && !meta.AllowPrefixSteal {
			continue
		}
		if m.TaskPrefix == "" && hasDedicatedPool && !meta.AllowPrefixSteal {
			continue
		}

		roleMatches := t.RequiredRole == "" || m.Role == t.RequiredRole
		strictPin := m.IsStrictlyPinned(pinnedNames)
		requiresModelChange := meta.RequiredModel != "" && m.ModelRequested != "" &&
			!strings.EqualFold(strings.TrimSpace(meta.RequiredModel), strings.TrimSpace(m.ModelRequested))

		fariRes, err := ElasticPolicyMemberReuseEligible(ElasticPolicyMemberReuseEligibleInput{
			MemberHealthy:       m.IsHealthy(),
			MemberRole:          exactASCII(string(m.Role)),
			TargetKind:          "task",
			RoleMatchesRequired: roleMatches,
			IsTaskAuthor:        false,
			MemberStrictPin:     strictPin,
			RequiresModelChange: requiresModelChange,
			MemberPriorReadonly: m.PriorReadOnly,
			TaskReadonly:        meta.ReadOnly,
			PrefixMatched:       prefixMatched,
		})
		if err != nil || fariRes.Ruling != "grant" {
			if strictPin && requiresModelChange {
				res.skippedPinned = append(res.skippedPinned, m.Name)
			}
			continue
		}

		memRank := m.EffectiveCostRank()
		if reqRank > 0 && memRank < reqRank && hasQualifying {
			continue
		}
		gap := 0
		if reqRank > 0 {
			gap = memRank - reqRank
			if gap < 0 {
				gap = 100 - gap
			}
		} else {
			// When task has no explicit tier, prefer lower-cost rank to avoid wasting critical models.
			gap = memRank
		}

		stateRank := 1
		if m.State == MemberStateIdle {
			stateRank = 0
		}
		pfxLen := -1
		if prefixMatched {
			pfxLen = len(m.TaskPrefix)
		}

		better := false
		switch {
		case bestIdx < 0:
			better = true
		case stateRank != bestStateRank:
			better = stateRank < bestStateRank
		case pfxLen != bestPfxLen:
			better = pfxLen > bestPfxLen
		case gap != bestGap:
			better = gap < bestGap
		default:
			better = m.Name < members[bestIdx].Name
		}
		if better {
			bestIdx = i
			bestStateRank = stateRank
			bestPfxLen = pfxLen
			bestGap = gap
		}
	}
	if bestIdx < 0 {
		return MemberCandidate{}, false
	}
	return members[bestIdx], true
}

func anyDependencyUnlocking(tasks []contract.ReadyTaskView) bool {
	for _, t := range tasks {
		if t.DependencyUnlocking {
			return true
		}
	}
	return false
}

func taskNamesOf(tasks []contract.ReadyTaskView) []string {
	if len(tasks) == 0 {
		return nil
	}
	out := make([]string, len(tasks))
	for i, t := range tasks {
		out[i] = t.TaskName
	}
	return out
}

func reviewTaskNamesOf(reviews []contract.EligibleReviewView) []string {
	if len(reviews) == 0 {
		return nil
	}
	out := make([]string, len(reviews))
	for i, r := range reviews {
		out[i] = r.TaskName
	}
	return out
}

func commonTaskProfileID(tasks []contract.ReadyTaskView) string {
	if len(tasks) == 0 {
		return ""
	}
	first := tasks[0].ProfileID
	for _, t := range tasks[1:] {
		if t.ProfileID != first {
			return ""
		}
	}
	return first
}

func commonReviewProfileID(reviews []contract.EligibleReviewView) string {
	if len(reviews) == 0 {
		return ""
	}
	first := reviews[0].ProfileID
	for _, r := range reviews[1:] {
		if r.ProfileID != first {
			return ""
		}
	}
	return first
}

func nonEmptyDim(dim string) string {
	if dim == "" {
		return "capacity"
	}
	return dim
}

func buildUnusedSlotsExplanation(
	unused int,
	assignedWorkers, assignedReviews int,
	frontier contract.FrontierSummary,
	limitingDim string,
	capacityLimited bool,
) string {
	if unused <= 0 {
		return ""
	}
	if capacityLimited {
		return fmt.Sprintf("%d additional openings held back because %s fits only %d profiles; reconsider on capacity release without waiting for a turn",
			unused, nonEmptyDim(limitingDim), assignedWorkers+assignedReviews)
	}
	var parts []string
	parts = append(parts, fmt.Sprintf("%d additional openings remain idle because only %d independent tasks and %d eligible reviews are ready", unused, assignedWorkers, assignedReviews))
	if len(frontier.BlockedTasks) > 0 {
		counts := make(map[contract.ReasonCode]int)
		var reasons []contract.ReasonCode
		for _, bt := range frontier.BlockedTasks {
			if counts[bt.Reason] == 0 {
				reasons = append(reasons, bt.Reason)
			}
			counts[bt.Reason]++
		}
		slices.Sort(reasons)
		var bParts []string
		for _, rc := range reasons {
			bParts = append(bParts, fmt.Sprintf("%d %s", counts[rc], rc))
		}
		parts = append(parts, "blocked: "+strings.Join(bParts, ", "))
	}
	if len(frontier.SplitCandidates) > 0 {
		parts = append(parts, fmt.Sprintf("%d split candidates not counted before approval", len(frontier.SplitCandidates)))
	}
	return strings.Join(parts, "; ")
}
