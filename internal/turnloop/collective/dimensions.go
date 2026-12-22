package collective

import (
	"fmt"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func (e *DeterministicEvaluator) willProposeSpeculativeOrSettlement(
	snap contract.DecisionSnapshot,
	cov contract.ScopedCoverageAssessment,
	hasVerified bool,
) bool {
	noReady := len(snap.Frontier.ReadyTasks) == 0
	noReviews := len(snap.Frontier.EligibleReviews) == 0
	noBlocked := len(snap.Frontier.BlockedTasks) == 0
	noActive := len(snap.Frontier.ActiveLeases) == 0 && snap.Workforce.Active == 0 &&
		snap.Workforce.Starting == 0 && snap.Workforce.Draining == 0 && snap.Frontier.PendingLaunches == 0
	if noReady && noReviews && noBlocked && noActive {
		// Swarm-wide settlement always requires complete swarm coverage.
		return true
	}
	if snap.Pool.Contention.CoalescableWorkHint {
		return true
	}
	// Speculative graph splits/merges without verified progress require full
	// coverage; once verified progress is recorded on the turn, authorized
	// GraphValidator-checked splits/merges proceed while settlement and
	// explicit Speculation specs remain blocked under any coverage gap.
	if !hasVerified {
		if e.cfg.CandidateSplits != nil && len(e.cfg.CandidateSplits(snap)) > 0 {
			return true
		}
		if e.cfg.CandidateMerges != nil && len(e.cfg.CandidateMerges(snap)) > 0 {
			return true
		}
	}
	return false
}

func eventHasVerifiedProgress(idxCtx indexContextSnapshot) bool {
	if idxCtx.latestEvent == nil {
		return false
	}
	if idxCtx.latestEvent.Progress.HasVerifiedProgress() {
		return true
	}
	return idxCtx.latestEvent.Cogito != nil && idxCtx.latestEvent.Cogito.Progress.HasVerifiedProgress()
}

func (e *DeterministicEvaluator) evaluateProgress(snap contract.DecisionSnapshot, idxCtx indexContextSnapshot) contract.DimensionDisposition {
	cov := contract.AssessScopedCoverage(snap.TriggerPhase, idxCtx.latestEvent, snap.DriverCoverage)
	hasVerified := eventHasVerifiedProgress(idxCtx)
	proposedSpecOrSettle := false
	if cov.ScopedCoverageGap || cov.GlobalCoverageGap {
		proposedSpecOrSettle = e.willProposeSpeculativeOrSettlement(snap, cov, hasVerified)
	}
	return e.evaluateProgressWithScope(snap, idxCtx, cov, proposedSpecOrSettle)
}

func (e *DeterministicEvaluator) evaluateProgressWithScope(
	snap contract.DecisionSnapshot,
	idxCtx indexContextSnapshot,
	cov contract.ScopedCoverageAssessment,
	proposedSpeculativeOrSettlement bool,
) contract.DimensionDisposition {
	hasVerified := false
	if idxCtx.latestEvent != nil {
		hasVerified = idxCtx.latestEvent.Progress.HasVerifiedProgress()
		if idxCtx.latestEvent.Cogito != nil && idxCtx.latestEvent.Cogito.Progress.HasVerifiedProgress() {
			hasVerified = true
		}
	}

	blockerPresent := false
	blockerReason := contract.ReasonOK
	blockerKind := contract.BlockerNone
	var missingFactRef string
	var blockerOverlay *contract.BlockerOverlay

	if idxCtx.latestEvent != nil && idxCtx.latestEvent.Cogito != nil {
		c := idxCtx.latestEvent.Cogito
		if c.HasBlocker() {
			blockerPresent = true
			blockerKind = c.Blocker
			blockerReason = mapBlockerToReason(c.Blocker, c.BlockerReason)
			blockerOverlay = c.ToBlockerOverlay(blockerReason, cov.ScopedCoverageGap, cov.EventCoverageKnown)
		}
		if c.MissingFactRef != "" {
			missingFactRef = c.MissingFactRef
		}
	}
	if !blockerPresent && len(snap.Frontier.ActiveLeases) == 0 && len(snap.Frontier.ReadyTasks) == 0 &&
		len(snap.Frontier.EligibleReviews) == 0 && len(snap.Frontier.BlockedTasks) > 0 {
		bt := snap.Frontier.BlockedTasks[0]
		if bt.Blocker.Valid() && bt.Blocker != contract.BlockerNone {
			blockerPresent = true
			blockerKind = bt.Blocker
			blockerReason = mapBlockerToReason(bt.Blocker, bt.Reason)
			blockerOverlay = &contract.BlockerOverlay{
				Blocker:            blockerKind,
				Reason:             blockerReason,
				ScopedCoverageGap:  cov.ScopedCoverageGap,
				EventCoverageKnown: cov.EventCoverageKnown,
			}
		}
	}

	failedOrInterrupted := snap.TriggerPhase == contract.PhaseFailed || snap.TriggerPhase == contract.PhaseInterrupted
	stalledChatter := false
	if idxCtx.present && idxCtx.turnsSinceProgress >= e.cfg.StallTurnThreshold && !hasVerified {
		stalledChatter = true
	}
	if idxCtx.latestEvent != nil && !hasVerified && idxCtx.latestEvent.Progress.Retries >= e.cfg.StallTurnThreshold {
		stalledChatter = true
	}

	scopedDec, err := contract.EvaluateScopedProgressStatus(contract.DeliberationPolicyScopedProgressStatusInput{
		IsNonTurnTrigger:                cov.IsNonTurnTrigger,
		EventCoverageKnown:              cov.EventCoverageKnown,
		ScopedCoverageGap:               cov.ScopedCoverageGap,
		GlobalCoverageGap:               cov.GlobalCoverageGap,
		ProposedSpeculativeOrSettlement: proposedSpeculativeOrSettlement,
		HasVerifiedProgress:             hasVerified,
		BlockerPresent:                  blockerPresent,
		FailedOrInterrupted:             failedOrInterrupted,
		StalledChatter:                  stalledChatter,
	})
	if err != nil {
		// Fail closed to unknown while preserving any explicit local blocker overlay.
		return contract.DimensionDisposition{
			Dimension:      contract.DimProgress,
			Status:         contract.DispositionUnknown,
			Reason:         contract.ReasonMissingEvidence,
			Summary:        "progress policy unavailable; abstaining from speculative changes",
			BlockerOverlay: blockerOverlay.Clone(),
		}
	}

	gapReason := cov.GapReason
	if !gapReason.Valid() {
		gapReason = contract.ReasonMissingEvidence
	}

	switch scopedDec.Outcome {
	case contract.ScopedProgressUnknownWithBlocker:
		summary := "driver hook coverage gap or missing turn evidence; abstaining from speculative changes"
		if blockerOverlay != nil {
			summary = fmt.Sprintf("driver hook coverage gap with explicit local blocker %s (%s) preserved in overlay; abstaining from speculative changes",
				blockerOverlay.Blocker, blockerOverlay.Reason)
		}
		return contract.DimensionDisposition{
			Dimension:      contract.DimProgress,
			Status:         contract.DispositionUnknown,
			Reason:         gapReason,
			Summary:        summary,
			BlockerOverlay: blockerOverlay.Clone(),
		}
	case contract.ScopedProgressUnknown:
		return contract.DimensionDisposition{
			Dimension: contract.DimProgress,
			Status:    contract.DispositionUnknown,
			Reason:    gapReason,
			Summary:   "driver hook coverage gap or missing turn evidence; abstaining from speculative changes",
		}
	case contract.ScopedProgressBlocked:
		if blockerPresent {
			summary := fmt.Sprintf("progress blocked by %s (%s)", blockerKind, blockerReason)
			if missingFactRef != "" {
				summary = fmt.Sprintf("progress blocked by %s; one missing fact identified", blockerKind)
			}
			return contract.DimensionDisposition{
				Dimension:      contract.DimProgress,
				Status:         contract.DispositionBlocked,
				Reason:         blockerReason,
				Summary:        summary,
				BlockerOverlay: blockerOverlay.Clone(),
			}
		}
		if failedOrInterrupted {
			return contract.DimensionDisposition{
				Dimension: contract.DimProgress,
				Status:    contract.DispositionBlocked,
				Reason:    contract.ReasonUnknownResult,
				Summary:   fmt.Sprintf("turn %s without verified progress; preserving valid ready work", snap.TriggerPhase),
			}
		}
		return contract.DimensionDisposition{
			Dimension: contract.DimProgress,
			Status:    contract.DispositionBlocked,
			Reason:    contract.ReasonMissingEvidence,
			Summary:   "repeated turns or retries without verified progress; messages and heartbeats are not progress",
		}
	default:
		summary := "verified progress active"
		if snap.TriggerPhase == contract.PhaseStartup || snap.TriggerPhase == contract.PhasePreTurn {
			summary = "planning frontier evaluated with no progress blockers"
		} else if snap.TriggerPhase.IsNonTurnTrigger() {
			summary = "non-turn trigger evaluated without spending model turns"
		}
		return contract.DimensionDisposition{
			Dimension: contract.DimProgress,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonOK,
			Summary:   summary,
		}
	}
}

func (e *DeterministicEvaluator) evaluateResources(
	snap contract.DecisionSnapshot,
	pack PackingResult,
	budgetExhausted, quotaExhausted, hasHelpers, contracting bool,
) (contract.DimensionDisposition, string, contract.ReasonCode) {
	hasDemand := !contracting && pack.EligibleDemandCount > 0 && pack.EffectiveOpenings > 0
	fitZero := pack.TotalFitting() == 0
	partialFit := pack.TotalFitting() > 0 && pack.TotalDeferred() > 0 && pack.LimitingDimension != ""

	fariRes, _ := CollectivePolicyResourceDisposition(CollectivePolicyResourceDispositionInput{
		Cordoned:          snap.Pool.Cordoned,
		PauseStarts:       snap.Pool.Pressure.PauseStarts,
		BudgetExhausted:   budgetExhausted && !hasHelpers,
		QuotaExhausted:    quotaExhausted && !hasHelpers,
		ImpossibleProfile: pack.HasImpossibleProfiles,
		HasDemand:         hasDemand,
		FitCountZero:      fitZero,
		PartialFit:        partialFit,
	})

	switch fariRes.Value {
	case "blocked_cordoned":
		reason := contract.ReasonPoolCordoned
		if snap.Pool.CordonReason.Valid() {
			reason = snap.Pool.CordonReason
		}
		return contract.DimensionDisposition{
			Dimension:         contract.DimResources,
			Status:            contract.DispositionBlocked,
			Reason:            reason,
			LimitingDimension: "pool_cordoned",
			Summary:           "pool cordoned pending reconciliation; new physical starts stopped",
		}, "pool_cordoned", reason
	case "blocked_pressure":
		return contract.DimensionDisposition{
			Dimension:         contract.DimResources,
			Status:            contract.DispositionBlocked,
			Reason:            contract.ReasonWaitingCapacity,
			LimitingDimension: "pressure_pause",
			Summary:           "host resource pressure paused new starts without enlarging envelope",
		}, "pressure_pause", contract.ReasonWaitingCapacity
	case "blocked_budget":
		return contract.DimensionDisposition{
			Dimension:         contract.DimResources,
			Status:            contract.DispositionBlocked,
			Reason:            contract.ReasonBudgetExhausted,
			LimitingDimension: "budget",
			Summary:           "swarm budget exhausted; blocking new billable launches",
		}, "budget", contract.ReasonBudgetExhausted
	case "blocked_quota":
		return contract.DimensionDisposition{
			Dimension:         contract.DimResources,
			Status:            contract.DispositionBlocked,
			Reason:            contract.ReasonQuotaExhausted,
			LimitingDimension: "quota",
			Summary:           "model quota exhausted; blocking new billable launches",
		}, "quota", contract.ReasonQuotaExhausted
	case "blocked_impossible":
		return contract.DimensionDisposition{
			Dimension:         contract.DimResources,
			Status:            contract.DispositionBlocked,
			Reason:            contract.ReasonImpossibleProfile,
			LimitingDimension: "impossible_profile",
			Summary:           fmt.Sprintf("%d profile(s) exceed pool envelope", len(pack.ImpossibleProfiles)),
		}, "impossible_profile", contract.ReasonImpossibleProfile
	case "blocked_capacity":
		limDim := pack.LimitingDimension
		if limDim == "" {
			limDim = "capacity"
		}
		limReason := pack.LimitingReason
		if !limReason.Valid() {
			limReason = contract.ReasonWaitingCapacity
		}
		return contract.DimensionDisposition{
			Dimension:         contract.DimResources,
			Status:            contract.DispositionBlocked,
			Reason:            limReason,
			LimitingDimension: limDim,
			Summary:           fmt.Sprintf("zero ready profiles fit free pool capacity (%s binding); reconsider on release", limDim),
		}, limDim, limReason
	case "blocked_partial":
		limDim := pack.LimitingDimension
		limReason := pack.LimitingReason
		if !limReason.Valid() {
			limReason = contract.ReasonWaitingCapacity
		}
		return contract.DimensionDisposition{
			Dimension:         contract.DimResources,
			Status:            contract.DispositionBlocked,
			Reason:            limReason,
			LimitingDimension: limDim,
			Summary:           fmt.Sprintf("%s fits %d profiles; %d deferred until capacity release", limDim, pack.TotalFitting(), pack.TotalDeferred()),
		}, limDim, limReason
	case "act_fit":
		return contract.DimensionDisposition{
			Dimension: contract.DimResources,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("all %d selected profiles fit in local pool", pack.TotalFitting()),
		}, "", contract.ReasonOK
	default:
		return contract.DimensionDisposition{
			Dimension: contract.DimResources,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonOK,
			Summary:   "capacity fits",
		}, "", contract.ReasonOK
	}
}

func (e *DeterministicEvaluator) integrateWorkforcePlan(
	snap contract.DecisionSnapshot,
	pack PackingResult,
	plan contract.WorkforcePlan,
	poolBlocked bool,
	resLimitingDim string,
	resLimitingReason contract.ReasonCode,
	snapTag string,
) (int, string, contract.DimensionDisposition, contract.DimensionDisposition, string, bool, []contract.Action) {
	actions := make([]contract.Action, 0, len(plan.Actions)+1)
	hasExpand := false
	hasContract := false
	hasYield := false
	hasVerify := false
	hasWakeOrAssign := false

	for _, a := range plan.Actions {
		if err := a.Validate(); err != nil {
			continue
		}
		if poolBlocked {
			switch a.Kind {
			case contract.ActionExpand, contract.ActionWakeMember, contract.ActionAssignMember, contract.ActionStartVerification:
				continue
			}
		}
		actions = append(actions, a)
		switch a.Kind {
		case contract.ActionExpand:
			hasExpand = true
		case contract.ActionContract:
			hasContract = true
		case contract.ActionYield:
			hasYield = true
		case contract.ActionStartVerification:
			hasVerify = true
		case contract.ActionWakeMember, contract.ActionAssignMember:
			hasWakeOrAssign = true
		}
	}

	pending := max(snap.Workforce.Starting, snap.Frontier.PendingLaunches)
	occupied := snap.Workforce.Active + pending

	// Synthesize compatible actions when a lightweight WorkforceArbitrator
	// populates structured plan counts without pre-building plan.Actions.
	// Contraction takes precedence over pool blocks and new launches (policy.fari:21).
	if len(actions) == 0 {
		if plan.DrainExcessCount > 0 {
			excess := plan.DrainExcessCount
			if plan.TargetActive >= 0 && occupied > plan.TargetActive {
				excess = occupied - plan.TargetActive
			}
			actions = append(actions, contract.Action{
				ActionID:      "collective-contract-" + snapTag,
				Kind:          contract.ActionContract,
				Dimension:     contract.DimWorkforce,
				Subject:       contract.ActionSubject{GroupID: "workers-main"},
				AuthorityMode: contract.AuthorityAutoApply,
				Preconditions: contract.ActionPreconditions{
					ExpectedWorkforceRev: snap.WorkforceRev,
					ExpectedDemandRev:    snap.DemandRev,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{
					TargetSlots: max(0, plan.TargetActive),
					DeltaSlots:  -excess,
				},
			})
			hasContract = true
		} else if !poolBlocked {
			wakeCnt := len(plan.WakeParkedMembers) + len(plan.ReuseIdleMembers)
			if plan.SpawnMissingReviewers > 0 {
				actions = append(actions, contract.Action{
					ActionID:      "collective-verify-" + snapTag,
					Kind:          contract.ActionStartVerification,
					Dimension:     contract.DimVerification,
					Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
					AuthorityMode: contract.AuthorityAutoApply,
					Preconditions: contract.ActionPreconditions{
						ExpectedWorkforceRev: snap.WorkforceRev,
						ExpectedDemandRev:    snap.DemandRev,
						ExpectedPoolRev:      snap.PoolRev,
					},
					Reason: contract.ReasonOK,
					Params: contract.ActionParams{
						SpawnBatchCount: plan.SpawnMissingReviewers,
						ProfileID:       pack.PrimaryReviewProfile,
					},
				})
				hasVerify = true
			}
			if wakeCnt > 0 || plan.SpawnMissingWorkers > 0 {
				var deps []string
				if wakeCnt > 0 {
					wakeID := "collective-wake-" + snapTag
					actions = append(actions, contract.Action{
						ActionID:      wakeID,
						Kind:          contract.ActionWakeMember,
						Dimension:     contract.DimWorkforce,
						Subject:       contract.ActionSubject{GroupID: "workers-main"},
						AuthorityMode: contract.AuthorityAutoApply,
						Preconditions: contract.ActionPreconditions{
							ExpectedWorkforceRev: snap.WorkforceRev,
							ExpectedDemandRev:    snap.DemandRev,
						},
						Reason: contract.ReasonOK,
						Params: contract.ActionParams{ReuseIdleCount: wakeCnt},
					})
					deps = []string{wakeID}
					hasWakeOrAssign = true
				}
				delta := wakeCnt + plan.SpawnMissingWorkers + plan.SpawnMissingReviewers
				if plan.SpawnMissingWorkers > 0 || delta > 0 {
					actions = append(actions, contract.Action{
						ActionID:         "collective-expand-" + snapTag,
						Kind:             contract.ActionExpand,
						Dimension:        contract.DimWorkforce,
						Subject:          contract.ActionSubject{GroupID: "workers-main"},
						AuthorityMode:    contract.AuthorityAutoApply,
						DependsOnActions: deps,
						Preconditions: contract.ActionPreconditions{
							ExpectedWorkforceRev: snap.WorkforceRev,
							ExpectedDemandRev:    snap.DemandRev,
							ExpectedPoolRev:      snap.PoolRev,
						},
						Reason: contract.ReasonOK,
						Params: contract.ActionParams{
							TargetSlots:     plan.TargetActive,
							DeltaSlots:      delta,
							ReuseIdleCount:  wakeCnt,
							SpawnBatchCount: plan.SpawnMissingWorkers,
							ProfileID:       pack.PrimaryTaskProfileID,
						},
					})
					hasExpand = true
				}
			}
		}
	}

	contracting := hasContract || plan.DrainExcessCount > 0

	// Never append reviewer launches while contracting (or when pool-blocked).
	if !hasVerify && !contracting && !poolBlocked && len(pack.FittingReviews) > 0 && plan.SpawnMissingReviewers == 0 {
		reviewNames := make([]string, len(pack.FittingReviews))
		for i, rv := range pack.FittingReviews {
			reviewNames[i] = rv.TaskName
		}
		actions = append(actions, contract.Action{
			ActionID:      "collective-verify-" + snapTag,
			Kind:          contract.ActionStartVerification,
			Dimension:     contract.DimVerification,
			Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: contract.ActionPreconditions{
				ExpectedWorkforceRev: snap.WorkforceRev,
				ExpectedDemandRev:    snap.DemandRev,
				ExpectedPoolRev:      snap.PoolRev,
			},
			Reason: contract.ReasonOK,
			Params: contract.ActionParams{
				SpawnBatchCount: len(pack.FittingReviews),
				ReviewTaskNames: reviewNames,
				ProfileID:       pack.PrimaryReviewProfile,
			},
		})
		hasVerify = true
	}

	targetActive := plan.TargetActive
	if targetActive < 0 || (poolBlocked && !contracting) {
		targetActive = occupied
	}

	var wfDisp contract.DimensionDisposition
	var dir string
	switch {
	case contracting:
		excess := max(0, occupied-targetActive)
		if excess == 0 {
			excess = plan.DrainExcessCount
		}
		cancelPending := min(pending, excess)
		drainRunning := max(0, excess-cancelPending)
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("contract target from %d to %d: cancel %d pending starts and drain %d running", occupied, targetActive, cancelPending, drainRunning),
		}
		dir = "contract"
	case poolBlocked && (len(snap.Frontier.ReadyTasks) > 0 || len(snap.Frontier.EligibleReviews) > 0):
		wfDisp = contract.DimensionDisposition{
			Dimension:         contract.DimWorkforce,
			Status:            contract.DispositionBlocked,
			Reason:            resLimitingReason,
			LimitingDimension: resLimitingDim,
			Summary:           fmt.Sprintf("workforce expansion blocked by %s", resLimitingDim),
		}
	case hasExpand || hasWakeOrAssign || plan.SpawnMissingWorkers > 0 || plan.SpawnMissingReviewers > 0:
		reason := contract.ReasonOK
		if resLimitingDim != "" && pack.TotalDeferred() > 0 {
			reason = resLimitingReason
		}
		wfDisp = contract.DimensionDisposition{
			Dimension:         contract.DimWorkforce,
			Status:            contract.DispositionAct,
			Reason:            reason,
			LimitingDimension: resLimitingDim,
			Summary:           fmt.Sprintf("workforce target %d via arbitrator plan", targetActive),
		}
		dir = "expand"
	case hasYield:
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "voluntarily yield refill opportunity",
		}
		dir = "yield"
	case snap.Frontier.SerialFrontier && len(snap.Frontier.ReadyTasks) == 0 && len(snap.Frontier.EligibleReviews) == 0:
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonSerialFrontier,
			Summary:   fmt.Sprintf("stay at %d; serial frontier cannot use additional members", occupied),
		}
	default:
		reason := contract.ReasonNoChange
		if len(snap.Frontier.ReadyTasks) == 0 && len(snap.Frontier.EligibleReviews) == 0 {
			reason = contract.ReasonNoReadyWork
		}
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    reason,
			Summary:   "workforce aligned",
		}
	}

	verifyDisp := buildVerificationDisposition(snap, pack, poolBlocked, resLimitingDim, resLimitingReason, hasVerify, contracting)
	return targetActive, plan.UnusedSlotsExplanation, wfDisp, verifyDisp, dir, hasExpand, actions
}

func (e *DeterministicEvaluator) planWorkforceBuiltin(
	snap contract.DecisionSnapshot,
	pack PackingResult,
	poolBlocked bool,
	resLimitingDim string,
	resLimitingReason contract.ReasonCode,
	snapTag string,
	advice *InferenceAdvice,
) (int, string, contract.DimensionDisposition, contract.DimensionDisposition, string, bool, []contract.Action) {
	pending := max(snap.Workforce.Starting, snap.Frontier.PendingLaunches)
	occupied := snap.Workforce.Active + pending

	hasReady := len(snap.Frontier.ReadyTasks) > 0 && pack.EligibleDemandCount > 0
	hasReviews := len(snap.Frontier.EligibleReviews) > 0 && pack.EligibleDemandCount > 0
	hasOpenings := pack.EffectiveOpenings > 0
	hasFit := pack.TotalFitting() > 0

	// Contraction triggers when demanded target (Workforce.Desired) is lower than
	// current occupancy (Active + max(Starting, PendingLaunches)), matching
	// Package E elastic/workforce.go:165-180 and Revision 5 §5:231.
	overTarget := isContractionRequested(snap, pack.EffectiveOpenings)
	desiredTarget := occupied
	if overTarget {
		desiredTarget = snap.Workforce.Desired
	}

	yieldPreferred := advice != nil && advice.PreferYield && !hasReady && !hasReviews

	wfModeRes, _ := CollectivePolicyWorkforceMode(CollectivePolicyWorkforceModeInput{
		SerialFrontier: snap.Frontier.SerialFrontier,
		PoolBlocked:    poolBlocked,
		HasReady:       hasReady,
		HasReviews:     hasReviews,
		HasOpenings:    hasOpenings,
		HasFit:         hasFit,
		OverTarget:     overTarget,
		YieldPreferred: yieldPreferred,
	})

	var actions []contract.Action
	targetActive := occupied
	var wfDisp contract.DimensionDisposition
	var dir string
	expandingWorkers := false
	startedVerify := false
	unusedExpl := ""

	switch wfModeRes.Value {
	case "expand":
		newReviews := len(pack.FittingReviews)
		newWorkers := len(pack.FittingTasks)
		totalNew := newReviews + newWorkers
		targetActive = occupied + totalNew

		if newReviews > 0 {
			reviewNames := make([]string, newReviews)
			for i, rv := range pack.FittingReviews {
				reviewNames[i] = rv.TaskName
			}
			actions = append(actions, contract.Action{
				ActionID:      "collective-verify-" + snapTag,
				Kind:          contract.ActionStartVerification,
				Dimension:     contract.DimVerification,
				Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
				AuthorityMode: contract.AuthorityAutoApply,
				Preconditions: contract.ActionPreconditions{
					ExpectedWorkforceRev: snap.WorkforceRev,
					ExpectedDemandRev:    snap.DemandRev,
					ExpectedPoolRev:      snap.PoolRev,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{
					SpawnBatchCount: newReviews,
					ReviewTaskNames: reviewNames,
					ProfileID:       pack.PrimaryReviewProfile,
				},
			})
			startedVerify = true
		}

		if newWorkers > 0 {
			wakeCount := min(snap.Workforce.Parked, newWorkers)
			spawnWorkers := newWorkers - wakeCount
			taskNames := make([]string, newWorkers)
			for i, rt := range pack.FittingTasks {
				taskNames[i] = rt.TaskName
			}
			var deps []string
			if wakeCount > 0 {
				wakeID := "collective-wake-" + snapTag
				actions = append(actions, contract.Action{
					ActionID:      wakeID,
					Kind:          contract.ActionWakeMember,
					Dimension:     contract.DimWorkforce,
					Subject:       contract.ActionSubject{GroupID: "workers-main"},
					AuthorityMode: contract.AuthorityAutoApply,
					Preconditions: contract.ActionPreconditions{
						ExpectedWorkforceRev: snap.WorkforceRev,
						ExpectedDemandRev:    snap.DemandRev,
					},
					Reason: contract.ReasonOK,
					Params: contract.ActionParams{
						ReuseIdleCount:  wakeCount,
						AssignTaskNames: taskNames[:wakeCount],
					},
				})
				deps = []string{wakeID}
			}

			expandReason := contract.ReasonOK
			if pack.TotalDeferred() > 0 && resLimitingReason.Valid() && resLimitingReason != contract.ReasonOK {
				expandReason = resLimitingReason
			}
			actions = append(actions, contract.Action{
				ActionID:         "collective-expand-" + snapTag,
				Kind:             contract.ActionExpand,
				Dimension:        contract.DimWorkforce,
				Subject:          contract.ActionSubject{GroupID: "workers-main"},
				AuthorityMode:    contract.AuthorityAutoApply,
				DependsOnActions: deps,
				Preconditions: contract.ActionPreconditions{
					ExpectedWorkforceRev: snap.WorkforceRev,
					ExpectedDemandRev:    snap.DemandRev,
					ExpectedPoolRev:      snap.PoolRev,
				},
				Reason: expandReason,
				Params: contract.ActionParams{
					TargetSlots:     targetActive,
					DeltaSlots:      totalNew,
					ReuseIdleCount:  wakeCount,
					SpawnBatchCount: spawnWorkers,
					AssignTaskNames: taskNames,
					ProfileID:       pack.PrimaryTaskProfileID,
				},
			})
			expandingWorkers = true
		}

		wfReason := contract.ReasonOK
		wfLimDim := ""
		var wfSummary string
		if pack.TotalDeferred() > 0 && resLimitingDim != "" {
			wfReason = resLimitingReason
			wfLimDim = resLimitingDim
			wfSummary = fmt.Sprintf("launch %d fitting jobs instead of %d blocked workers (%s binding)",
				totalNew, pack.EligibleDemandCount, resLimitingDim)
		} else if newReviews > 0 && newWorkers > 0 {
			wfSummary = fmt.Sprintf("activate %d workers and %d independent reviewers for %d active",
				newWorkers, newReviews, targetActive)
		} else if newWorkers > 0 {
			wakeCount := min(snap.Workforce.Parked, newWorkers)
			wfSummary = fmt.Sprintf("expand to %d in one batch: reuse %d parked and spawn %d",
				targetActive, wakeCount, newWorkers-wakeCount)
		} else {
			wfSummary = fmt.Sprintf("activate %d independent reviewers for %d active", newReviews, targetActive)
		}

		wfDisp = contract.DimensionDisposition{
			Dimension:         contract.DimWorkforce,
			Status:            contract.DispositionAct,
			Reason:            wfReason,
			LimitingDimension: wfLimDim,
			Summary:           wfSummary,
		}
		dir = "expand"
		unusedExpl = buildUnusedSlotsExplanation(snap, pack, totalNew)

	case "contract":
		excess := occupied - desiredTarget
		cancelPending := min(pending, excess)
		drainRunning := excess - cancelPending
		targetActive = desiredTarget
		actions = append(actions, contract.Action{
			ActionID:      "collective-contract-" + snapTag,
			Kind:          contract.ActionContract,
			Dimension:     contract.DimWorkforce,
			Subject:       contract.ActionSubject{GroupID: "workers-main"},
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: contract.ActionPreconditions{
				ExpectedWorkforceRev: snap.WorkforceRev,
				ExpectedDemandRev:    snap.DemandRev,
			},
			Reason: contract.ReasonOK,
			Params: contract.ActionParams{
				TargetSlots: desiredTarget,
				DeltaSlots:  -excess,
			},
		})
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("contract target from %d to %d: cancel %d pending starts and drain %d running", occupied, desiredTarget, cancelPending, drainRunning),
		}
		dir = "contract"

	case "serial_restraint":
		targetActive = occupied
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonSerialFrontier,
			Summary:   fmt.Sprintf("stay at %d; serial frontier cannot use additional members", occupied),
		}
		if snap.Workforce.AdditionalOpenings > 0 {
			unusedExpl = fmt.Sprintf("%d member openings intentionally unused on serial frontier", snap.Workforce.AdditionalOpenings)
		}

	case "blocked":
		targetActive = occupied
		limReason := resLimitingReason
		if !limReason.Valid() || limReason == contract.ReasonOK {
			limReason = contract.ReasonWaitingCapacity
		}
		wfDisp = contract.DimensionDisposition{
			Dimension:         contract.DimWorkforce,
			Status:            contract.DispositionBlocked,
			Reason:            limReason,
			LimitingDimension: resLimitingDim,
			Summary:           fmt.Sprintf("cannot expand %d ready items; blocked on %s", pack.EligibleDemandCount, nonEmpty(resLimitingDim, string(limReason))),
		}
		unusedExpl = buildUnusedSlotsExplanation(snap, pack, 0)

	case "at_capacity":
		targetActive = occupied
		if snap.Workforce.MaxMemberSlots > 0 && targetActive > snap.Workforce.MaxMemberSlots {
			targetActive = snap.Workforce.MaxMemberSlots
		}
		summary := "member slots fully occupied"
		if pending > 0 {
			summary = fmt.Sprintf("%d pending launches cover available openings; zero duplicate spawns", pending)
		}
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   summary,
		}

	default:
		targetActive = occupied
		reason := contract.ReasonNoChange
		summary := "workforce aligned"
		if len(snap.Frontier.ReadyTasks) == 0 && len(snap.Frontier.EligibleReviews) == 0 {
			if pending > 0 {
				summary = fmt.Sprintf("awaiting %d pending launches", pending)
			} else if len(snap.Frontier.BlockedTasks) > 0 {
				reason = snap.Frontier.BlockedTasks[0].Reason
				summary = fmt.Sprintf("stay at %d; remaining %d tasks are blocked", occupied, len(snap.Frontier.BlockedTasks))
			} else {
				reason = contract.ReasonNoReadyWork
				summary = "no additional unassigned ready work"
			}
		} else if pack.EligibleDemandCount == 0 && pending > 0 {
			summary = fmt.Sprintf("all %d ready items already covered by %d pending launches",
				len(snap.Frontier.ReadyTasks)+len(snap.Frontier.EligibleReviews), pending)
		}
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    reason,
			Summary:   summary,
		}
		unusedExpl = buildUnusedSlotsExplanation(snap, pack, 0)
	}

	verifyDisp := buildVerificationDisposition(snap, pack, poolBlocked, resLimitingDim, resLimitingReason, startedVerify, overTarget)
	return targetActive, unusedExpl, wfDisp, verifyDisp, dir, expandingWorkers, actions
}

func isContractionRequested(snap contract.DecisionSnapshot, effectiveOpenings int) bool {
	pending := max(snap.Workforce.Starting, snap.Frontier.PendingLaunches)
	occupied := snap.Workforce.Active + pending
	return snap.Workforce.Desired < occupied &&
		(snap.Workforce.Desired > 0 || (effectiveOpenings == 0 && len(snap.Frontier.ReadyTasks) == 0 && len(snap.Frontier.EligibleReviews) == 0))
}

func buildVerificationDisposition(
	snap contract.DecisionSnapshot,
	pack PackingResult,
	poolBlocked bool,
	resLimitingDim string,
	resLimitingReason contract.ReasonCode,
	startedVerify bool,
	contracting bool,
) contract.DimensionDisposition {
	if len(snap.Frontier.EligibleReviews) == 0 {
		return contract.DimensionDisposition{
			Dimension: contract.DimVerification,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "no pending reviews",
		}
	}
	if contracting {
		return contract.DimensionDisposition{
			Dimension: contract.DimVerification,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "contraction active; deferring new reviewer launches",
		}
	}
	if startedVerify || len(pack.FittingReviews) > 0 {
		return contract.DimensionDisposition{
			Dimension: contract.DimVerification,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("start %d eligible independent reviews in parallel without lowering quorum", len(pack.FittingReviews)),
		}
	}
	if poolBlocked || pack.DeferredReviewCount > 0 {
		reason := resLimitingReason
		if !reason.Valid() || reason == contract.ReasonOK {
			reason = contract.ReasonWaitingCapacity
		}
		return contract.DimensionDisposition{
			Dimension:         contract.DimVerification,
			Status:            contract.DispositionBlocked,
			Reason:            reason,
			LimitingDimension: resLimitingDim,
			Summary:           fmt.Sprintf("%d eligible reviews deferred pending capacity (%s)", len(snap.Frontier.EligibleReviews), nonEmpty(resLimitingDim, string(reason))),
		}
	}
	return contract.DimensionDisposition{
		Dimension: contract.DimVerification,
		Status:    contract.DispositionKeep,
		Reason:    contract.ReasonNoChange,
		Summary:   "eligible reviews already covered by pending starts",
	}
}

func (e *DeterministicEvaluator) evaluateModels(
	snap contract.DecisionSnapshot,
	idxCtx indexContextSnapshot,
	budgetExhausted, quotaExhausted, budgetTight, quotaTight, hasHelpers bool,
	snapTag string,
	advice *InferenceAdvice,
) (contract.DimensionDisposition, []contract.Action) {
	pinnedSet := make(map[string]bool, len(snap.Quota.PinnedMembers))
	for _, m := range snap.Quota.PinnedMembers {
		pinnedSet[m] = true
	}

	smallerFeasible := false
	suggestedProfile := ""
	targetMember := ""
	pinProtected := false

	if idxCtx.latestEvent != nil && idxCtx.latestEvent.Cogito != nil && idxCtx.latestEvent.Cogito.SmallerProfileFeasible {
		smallerFeasible = true
		suggestedProfile = idxCtx.latestEvent.Cogito.SuggestedProfileID
		targetMember = idxCtx.latestEvent.MemberName
		if pinnedSet[targetMember] {
			pinProtected = true
		}
		for _, al := range snap.Frontier.ActiveLeases {
			if al.MemberName == targetMember && al.ModelPinned {
				pinProtected = true
				break
			}
		}
	}

	if advice != nil && advice.SuggestTaper && !smallerFeasible {
		smallerFeasible = true
		suggestedProfile = advice.SuggestedProfileID
	}

	if (smallerFeasible || budgetTight || quotaTight) && targetMember == "" {
		allPinned := len(snap.Frontier.ActiveLeases) > 0
		for _, al := range snap.Frontier.ActiveLeases {
			if !al.ModelPinned && !pinnedSet[al.MemberName] {
				targetMember = al.MemberName
				allPinned = false
				break
			}
		}
		if allPinned || (len(snap.Frontier.ActiveLeases) == 0 && len(snap.Quota.PinnedMembers) > 0) {
			pinProtected = true
		}
	}

	fariRes, _ := CollectivePolicyModelDisposition(CollectivePolicyModelDispositionInput{
		BudgetExhausted:    budgetExhausted,
		QuotaExhausted:     quotaExhausted,
		PinProtected:       pinProtected,
		SmallerFeasible:    smallerFeasible,
		HasHelper:          hasHelpers,
		TightBudgetOrQuota: budgetTight || quotaTight,
	})

	switch fariRes.Value {
	case "invoke_helper":
		helper := snap.Quota.AvailableHelpers[0]
		act := contract.Action{
			ActionID:      "collective-helper-" + snapTag,
			Kind:          contract.ActionInvokeHelper,
			Dimension:     contract.DimModels,
			Subject:       contract.ActionSubject{GroupID: "helpers-main", MemberName: targetMember},
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: contract.ActionPreconditions{ExpectedWorkforceRev: snap.WorkforceRev},
			Reason:        contract.ReasonOK,
			Params:        contract.ActionParams{HelperName: helper},
		}
		return contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "route eligible check to zero-model executable helper",
		}, []contract.Action{act}
	case "blocked_budget":
		return contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionBlocked,
			Reason:    contract.ReasonBudgetExhausted,
			Summary:   "swarm budget exhausted; no zero-model helper available",
		}, nil
	case "blocked_quota":
		return contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionBlocked,
			Reason:    contract.ReasonQuotaExhausted,
			Summary:   "model quota exhausted; no zero-model helper available",
		}, nil
	case "pin_keep":
		return contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonPinProtected,
			Summary:   "explicit model pins preserved without override",
		}, nil
	case "taper":
		subj := contract.ActionSubject{GroupID: "models-main"}
		if targetMember != "" {
			subj = contract.ActionSubject{MemberName: targetMember}
		}
		act := contract.Action{
			ActionID:      "collective-taper-" + snapTag,
			Kind:          contract.ActionTaperModel,
			Dimension:     contract.DimModels,
			Subject:       subj,
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: contract.ActionPreconditions{ExpectedWorkforceRev: snap.WorkforceRev},
			Reason:        contract.ReasonOK,
			Params:        contract.ActionParams{ProfileID: suggestedProfile, TargetModel: "taper-down"},
		}
		return contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "suggest permitted downward model taper for unpinned work",
		}, []contract.Action{act}
	default:
		return contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "model tiers fit",
		}, nil
	}
}

func (e *DeterministicEvaluator) evaluateCooperation(
	snap contract.DecisionSnapshot,
	idxCtx indexContextSnapshot,
	pack PackingResult,
	expandingWorkers bool,
	fallback, hasUnknown bool,
	snapTag string,
	advice *InferenceAdvice,
) (contract.DimensionDisposition, []contract.Action, bool) {
	c := snap.Pool.Contention
	blockedSiblings := c.BlockedSwarmCount > 0
	highPriWaiting := c.WaitingSwarmCount > 0 && c.HighestWaitingBand.Rank() >= contract.PriorityHigh.Rank()

	safeYieldMember := ""
	hasSafeYield := false
	for _, al := range snap.Frontier.ActiveLeases {
		if al.SafeYieldPoint {
			hasSafeYield = true
			safeYieldMember = al.MemberName
			break
		}
	}
	if !hasSafeYield && idxCtx.latestEvent != nil && idxCtx.latestEvent.Cogito != nil && idxCtx.latestEvent.Cogito.SafeYieldPoint {
		hasSafeYield = true
		safeYieldMember = idxCtx.latestEvent.MemberName
	}
	if !hasSafeYield && advice != nil && advice.PreferYield && len(snap.Frontier.ReadyTasks) == 0 {
		hasSafeYield = true
	}

	starvationRisk := blockedSiblings && c.OldestEligibleWait >= e.cfg.StarvationWaitThreshold

	fariRes, _ := CollectivePolicyCooperationDisposition(CollectivePolicyCooperationDispositionInput{
		BlockedSiblings:     blockedSiblings,
		HighPriorityWaiting: highPriWaiting,
		HasSafeYield:        hasSafeYield,
		ExpandingWorkers:    expandingWorkers,
		StarvationRisk:      starvationRisk,
		CoalescableHint:     c.CoalescableWorkHint,
		FallbackOrUnknown:   fallback || hasUnknown,
	})

	switch fariRes.Value {
	case "yield":
		subj := contract.ActionSubject{GroupID: "workers-main"}
		if safeYieldMember != "" {
			subj.MemberName = safeYieldMember
		}
		act := contract.Action{
			ActionID:      "collective-yield-" + snapTag,
			Kind:          contract.ActionYield,
			Dimension:     contract.DimCooperation,
			Subject:       subj,
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: contract.ActionPreconditions{
				ExpectedWorkforceRev: snap.WorkforceRev,
				ExpectedDemandRev:    snap.DemandRev,
				ExpectedPoolRev:      snap.PoolRev,
			},
			Reason: contract.ReasonOK,
			Params: contract.ActionParams{
				TargetSlots: snap.Workforce.Desired,
				DeltaSlots:  0,
			},
		}
		return contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("voluntarily yield at safe boundary for %d waiting sibling swarm(s)", max(c.BlockedSwarmCount, c.WaitingSwarmCount)),
		}, []contract.Action{act}, true

	case "starvation_warn":
		return contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionBlocked,
			Reason:    contract.ReasonStarvationRisk,
			Summary:   fmt.Sprintf("%d sibling swarm(s) blocked past wait threshold with no safe yield boundary", c.BlockedSwarmCount),
		}, nil, false

	case "coalesce_proposal":
		act := contract.Action{
			ActionID:      "collective-coalesce-" + snapTag,
			Kind:          contract.ActionEmitProposal,
			Dimension:     contract.DimCooperation,
			Subject:       contract.ActionSubject{GroupID: "cooperation-main"},
			AuthorityMode: contract.AuthorityProposalOnly,
			Preconditions: contract.ActionPreconditions{ExpectedPlanHead: snap.PlanHead},
			Reason:        contract.ReasonOK,
		}
		return contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "propose scoped coalescing with equivalent authorized work",
		}, []contract.Action{act}, false

	default:
		summary := "no waiting sibling swarms"
		if c.WaitingSwarmCount > 0 || c.BlockedSwarmCount > 0 {
			summary = fmt.Sprintf("%d waiting sibling swarm(s) noted; no safe voluntary yield available", max(c.WaitingSwarmCount, c.BlockedSwarmCount))
		}
		_ = pack
		return contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   summary,
		}, nil, false
	}
}

func (e *DeterministicEvaluator) evaluateGraph(
	snap contract.DecisionSnapshot,
	idxCtx indexContextSnapshot,
	fallback, hasUnknown, withinBudget bool,
	snapTag string,
	advice *InferenceAdvice,
) (contract.DimensionDisposition, []contract.Action) {
	var actions []contract.Action
	activeLeaseTasks := make(map[string]bool, len(snap.Frontier.ActiveLeases))
	for _, al := range snap.Frontier.ActiveLeases {
		activeLeaseTasks[al.TaskName] = true
	}

	rejectedMutations := 0
	var lastRejectReason contract.ReasonCode

	if !fallback && !hasUnknown && e.cfg.CandidateSplits != nil {
		splits := e.cfg.CandidateSplits(snap)
		for i, sp := range splits {
			if advice != nil && advice.SuppressGraphSplits {
				break
			}
			if sp.RewritesActiveLease || activeLeaseTasks[sp.ParentTaskName] {
				rejectedMutations++
				lastRejectReason = contract.ReasonStaleLeaseGeneration
				continue
			}
			if sp.ParentPlanHead != snap.PlanHead {
				rejectedMutations++
				lastRejectReason = contract.ReasonStalePlanHead
				continue
			}
			if err := sp.Validate(); err != nil {
				rejectedMutations++
				lastRejectReason = mapGraphErrToReason(err)
				continue
			}
			if e.cfg.GraphValidator != nil {
				if err := e.cfg.GraphValidator.ValidateSplit(snap, sp); err != nil {
					rejectedMutations++
					lastRejectReason = mapGraphErrToReason(err)
					continue
				}
			}
			authMode, err := contract.CheckActionAuthority(contract.ActionSplitTask, e.cfg.ActorRole, withinBudget, true, false)
			if err != nil {
				rejectedMutations++
				lastRejectReason = contract.ReasonAuthorityExceeded
				continue
			}
			spCopy := sp
			actions = append(actions, contract.Action{
				ActionID:      fmt.Sprintf("collective-split-%s-%d", snapTag, i+1),
				Kind:          contract.ActionSplitTask,
				Dimension:     contract.DimGraph,
				Subject:       contract.ActionSubject{TaskName: sp.ParentTaskName},
				AuthorityMode: authMode,
				Preconditions: contract.ActionPreconditions{
					ExpectedPlanHead:     snap.PlanHead,
					ExpectedTaskGen:      snap.TaskGenerations[sp.ParentTaskName],
					RequiresLeaseStopped: true,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{Split: &spCopy},
			})
		}
	}

	if !fallback && !hasUnknown && e.cfg.CandidateMerges != nil {
		merges := e.cfg.CandidateMerges(snap)
		for i, mg := range merges {
			if err := mg.Validate(); err != nil {
				rejectedMutations++
				lastRejectReason = mapGraphErrToReason(err)
				continue
			}
			activeConflict := false
			for _, src := range mg.SourceTaskNames {
				if activeLeaseTasks[src] {
					activeConflict = true
					break
				}
			}
			if activeConflict {
				rejectedMutations++
				lastRejectReason = contract.ReasonStaleLeaseGeneration
				continue
			}
			if e.cfg.GraphValidator != nil {
				if err := e.cfg.GraphValidator.ValidateMerge(snap, mg); err != nil {
					rejectedMutations++
					lastRejectReason = mapGraphErrToReason(err)
					continue
				}
			}
			authMode, err := contract.CheckActionAuthority(contract.ActionMergeTasks, e.cfg.ActorRole, withinBudget, true, false)
			if err != nil {
				rejectedMutations++
				lastRejectReason = contract.ReasonAuthorityExceeded
				continue
			}
			mgCopy := mg
			actions = append(actions, contract.Action{
				ActionID:      fmt.Sprintf("collective-merge-%s-%d", snapTag, i+1),
				Kind:          contract.ActionMergeTasks,
				Dimension:     contract.DimGraph,
				Subject:       contract.ActionSubject{TaskName: mg.MergedTaskName},
				AuthorityMode: authMode,
				Preconditions: contract.ActionPreconditions{
					ExpectedPlanHead:     snap.PlanHead,
					RequiresLeaseStopped: true,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{Merge: &mgCopy},
			})
		}
	}

	if len(actions) > 0 {
		return contract.DimensionDisposition{
			Dimension: contract.DimGraph,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("propose %d validated graph revision(s); children not counted before commit", len(actions)),
		}, actions
	}

	if len(snap.Frontier.SplitCandidates) > 0 {
		safeCount := 0
		unsafeCount := 0
		for _, sc := range snap.Frontier.SplitCandidates {
			if sc.IsParallelSafe() {
				safeCount++
			} else {
				unsafeCount++
			}
		}
		if safeCount > 0 {
			summary := fmt.Sprintf("%d split candidates noted; children not counted before commit", safeCount)
			if unsafeCount > 0 {
				summary = fmt.Sprintf("%d parallel-safe and %d unsafe split candidates noted; children not counted before commit", safeCount, unsafeCount)
			}
			return contract.DimensionDisposition{
				Dimension: contract.DimGraph,
				Status:    contract.DispositionKeep,
				Reason:    contract.ReasonNoChange,
				Summary:   summary,
			}, nil
		}
		return contract.DimensionDisposition{
			Dimension: contract.DimGraph,
			Status:    contract.DispositionBlocked,
			Reason:    contract.ReasonWorkspaceConflict,
			Summary:   fmt.Sprintf("%d split candidate(s) rejected for shared mutable output without isolated merge", unsafeCount),
		}, nil
	}

	if rejectedMutations > 0 {
		if !lastRejectReason.Valid() {
			lastRejectReason = contract.ReasonNoChange
		}
		return contract.DimensionDisposition{
			Dimension: contract.DimGraph,
			Status:    contract.DispositionBlocked,
			Reason:    lastRejectReason,
			Summary:   fmt.Sprintf("%d graph mutation candidate(s) failed safety validation; unrelated work preserved", rejectedMutations),
		}, nil
	}

	if idxCtx.ownerConflictCount > 0 {
		return contract.DimensionDisposition{
			Dimension: contract.DimGraph,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonWorkspaceConflict,
			Summary:   fmt.Sprintf("%d workspace ownership conflict(s) tracked in frontier index", idxCtx.ownerConflictCount),
		}, nil
	}

	return contract.DimensionDisposition{
		Dimension: contract.DimGraph,
		Status:    contract.DispositionKeep,
		Reason:    contract.ReasonNoChange,
		Summary:   "graph unchanged",
	}, nil
}

func (e *DeterministicEvaluator) evaluateCompletion(
	snap contract.DecisionSnapshot,
	fallback, hasUnknown bool,
	snapTag string,
) (contract.DimensionDisposition, []contract.Action) {
	noReady := len(snap.Frontier.ReadyTasks) == 0
	noReviews := len(snap.Frontier.EligibleReviews) == 0
	noBlocked := len(snap.Frontier.BlockedTasks) == 0
	noActive := len(snap.Frontier.ActiveLeases) == 0 && snap.Workforce.Active == 0 &&
		snap.Workforce.Starting == 0 && snap.Workforce.Draining == 0 && snap.Frontier.PendingLaunches == 0

	allWorkDone := noReady && noReviews && noBlocked && noActive
	onlyBlockedRemain := noReady && noReviews && !noBlocked && noActive

	fariRes, _ := CollectivePolicyCompletionDisposition(CollectivePolicyCompletionDispositionInput{
		AllWorkDone:       allWorkDone,
		OnlyBlockedRemain: onlyBlockedRemain,
		ActorRole:         string(e.cfg.ActorRole),
		FallbackOrUnknown: fallback || hasUnknown,
	})

	switch fariRes.Value {
	case "propose_settlement":
		act := contract.Action{
			ActionID:      "collective-settle-" + snapTag,
			Kind:          contract.ActionProposeSettlement,
			Dimension:     contract.DimCompletion,
			Subject:       contract.ActionSubject{GroupID: "settlement-main"},
			AuthorityMode: contract.AuthorityProposalOnly,
			Preconditions: contract.ActionPreconditions{
				ExpectedPlanHead:     snap.PlanHead,
				ExpectedWorkforceRev: snap.WorkforceRev,
				ExpectedDemandRev:    snap.DemandRev,
			},
			Reason: contract.ReasonOK,
		}
		return contract.DimensionDisposition{
			Dimension: contract.DimCompletion,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "all work and reviews settled; emit coordinator settlement proposal",
		}, []contract.Action{act}

	case "defer_degraded":
		return contract.DimensionDisposition{
			Dimension: contract.DimCompletion,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonFallbackDeterministic,
			Summary:   "settlement proposal deferred while degraded or evidence unknown",
		}, nil

	case "authority_exceeded":
		return contract.DimensionDisposition{
			Dimension: contract.DimCompletion,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonAuthorityExceeded,
			Summary:   "all work settled; only coordinator authority may propose settlement",
		}, nil

	case "blocked":
		primaryReason := snap.Frontier.BlockedTasks[0].Reason
		return contract.DimensionDisposition{
			Dimension: contract.DimCompletion,
			Status:    contract.DispositionBlocked,
			Reason:    primaryReason,
			Summary:   fmt.Sprintf("goal blocked with %d blocked task(s) and zero active leases", len(snap.Frontier.BlockedTasks)),
		}, nil

	default:
		return contract.DimensionDisposition{
			Dimension: contract.DimCompletion,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "goal work in progress",
		}, nil
	}
}
