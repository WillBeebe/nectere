package shadow

import (
	"fmt"
	"time"

	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func wtBuildVerificationDisposition(
	demand WTDemandInput,
	pack collective.PackingResult,
	poolBlocked bool,
	resLimitingDim string,
	resLimitingReason contract.ReasonCode,
	startedVerify bool,
	contracting bool,
) contract.DimensionDisposition {
	m := collective.AppVerificationDispMeta(
		int64(len(demand.Frontier.EligibleReviews)), contracting, startedVerify, int64(len(pack.FittingReviews)),
		poolBlocked, int64(pack.DeferredReviewCount), clampUTF8(resLimitingDim, 128),
		clampUTF8(string(resLimitingReason), 64), resLimitingReason.Valid(),
	)
	summary := m.F3
	if summary == "__fmt_start_rev" {
		summary = fmt.Sprintf("start %d eligible independent reviews in parallel without lowering quorum", len(pack.FittingReviews))
	} else if summary == "__fmt_def_rev" {
		summary = fmt.Sprintf("%d eligible reviews deferred pending capacity (%s)", len(demand.Frontier.EligibleReviews), wtNonEmpty(resLimitingDim, m.F1))
	}
	return contract.DimensionDisposition{
		Dimension:         contract.DimVerification,
		Status:            contract.DispositionStatus(m.F0),
		Reason:            contract.ReasonCode(m.F1),
		LimitingDimension: m.F2,
		Summary:           summary,
	}
}

// Stage 2 (Derive): workforce and verification planning (arbitrator success,
// arbitrator error fallback, and builtin).
func reduceWTWorkforce(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var (
		demand   WTDemandInput
		packView WTPackingView
		qr       WTQuotaResourcesView
		advice   WTAdviceInput
	)
	for _, pair := range []struct {
		name string
		dst  any
	}{
		{"demand", &demand},
		{"packing", &packView},
		{"quota_resources", &qr},
		{"advice", &advice},
	} {
		if err := findNamedPort(inputs, pair.name, pair.dst); err != nil {
			return kernel.ReducerOutput{}, err
		}
	}
	snapTag := sanitizeSnapToken(demand.SnapshotID)
	pack := packView.Packing

	var out WTWorkforceView
	if advice.Arbitrator.Present && !advice.Arbitrator.Errored && advice.Arbitrator.Plan != nil {
		out = wtIntegrateArbitratorPlan(demand, pack, *advice.Arbitrator.Plan, qr.PoolRev, qr.PoolBlocked, qr.ResLimitingDim, qr.ResLimitingReason, snapTag)
		out.ArbitratorMode = "success"
	} else {
		var advPtr *collective.InferenceAdvice
		if advice.HasInferenceAdvice {
			advPtr = advice.Advice
		}
		out = wtPlanWorkforceBuiltin(demand, pack, qr.PoolRev, qr.PoolBlocked, qr.ResLimitingDim, qr.ResLimitingReason, snapTag, advPtr)
		if advice.Arbitrator.Present && advice.Arbitrator.Errored {
			out.ArbitratorMode = "fallback"
		} else {
			out.ArbitratorMode = "builtin"
		}
	}
	out.FormatVersion = WholeTurnFormatVersion
	return wtValueOutput(WTSchemaWorkforceViewV1, out)
}

func wtIntegrateArbitratorPlan(
	demand WTDemandInput,
	pack collective.PackingResult,
	plan contract.WorkforcePlan,
	poolRev uint64,
	poolBlocked bool,
	resLimitingDim string,
	resLimitingReason contract.ReasonCode,
	snapTag string,
) WTWorkforceView {
	actions := make([]contract.Action, 0, len(plan.Actions)+1)
	var hasExpand, hasContract, hasYield, hasVerify, hasWakeOrAssign bool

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

	pending := max(demand.Workforce.Starting, demand.Frontier.PendingLaunches)
	occupied := demand.Workforce.Active + pending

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
					ExpectedWorkforceRev: demand.WorkforceRev,
					ExpectedDemandRev:    demand.DemandRev,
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
						ExpectedWorkforceRev: demand.WorkforceRev,
						ExpectedDemandRev:    demand.DemandRev,
						ExpectedPoolRev:      poolRev,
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
							ExpectedWorkforceRev: demand.WorkforceRev,
							ExpectedDemandRev:    demand.DemandRev,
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
							ExpectedWorkforceRev: demand.WorkforceRev,
							ExpectedDemandRev:    demand.DemandRev,
							ExpectedPoolRev:      poolRev,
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
				ExpectedWorkforceRev: demand.WorkforceRev,
				ExpectedDemandRev:    demand.DemandRev,
				ExpectedPoolRev:      poolRev,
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
	case poolBlocked && (len(demand.Frontier.ReadyTasks) > 0 || len(demand.Frontier.EligibleReviews) > 0):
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
	case demand.Frontier.SerialFrontier && len(demand.Frontier.ReadyTasks) == 0 && len(demand.Frontier.EligibleReviews) == 0:
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonSerialFrontier,
			Summary:   fmt.Sprintf("stay at %d; serial frontier cannot use additional members", occupied),
		}
	default:
		reason := contract.ReasonNoChange
		if len(demand.Frontier.ReadyTasks) == 0 && len(demand.Frontier.EligibleReviews) == 0 {
			reason = contract.ReasonNoReadyWork
		}
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    reason,
			Summary:   "workforce aligned",
		}
	}

	return WTWorkforceView{
		TargetActive:           targetActive,
		UnusedSlotsExplanation: plan.UnusedSlotsExplanation,
		WorkforceDisp:          wfDisp,
		VerificationDisp:       wtBuildVerificationDisposition(demand, pack, poolBlocked, resLimitingDim, resLimitingReason, hasVerify, contracting),
		Direction:              dir,
		ExpandingWorkers:       hasExpand,
		Actions:                actions,
	}
}

func wtPlanWorkforceBuiltin(
	demand WTDemandInput,
	pack collective.PackingResult,
	poolRev uint64,
	poolBlocked bool,
	resLimitingDim string,
	resLimitingReason contract.ReasonCode,
	snapTag string,
	advice *collective.InferenceAdvice,
) WTWorkforceView {
	pending := max(demand.Workforce.Starting, demand.Frontier.PendingLaunches)
	occupied := demand.Workforce.Active + pending
	hasReady := len(demand.Frontier.ReadyTasks) > 0 && pack.EligibleDemandCount > 0
	hasReviews := len(demand.Frontier.EligibleReviews) > 0 && pack.EligibleDemandCount > 0
	hasOpenings := pack.EffectiveOpenings > 0
	hasFit := pack.TotalFitting() > 0

	overTarget := wtIsContractionRequested(demand, pack.EffectiveOpenings)
	desiredTarget := occupied
	if overTarget {
		desiredTarget = demand.Workforce.Desired
	}
	yieldPreferred := advice != nil && advice.PreferYield && !hasReady && !hasReviews

	wfModeRes, _ := collective.CollectivePolicyWorkforceMode(collective.CollectivePolicyWorkforceModeInput{
		SerialFrontier: demand.Frontier.SerialFrontier,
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
					ExpectedWorkforceRev: demand.WorkforceRev,
					ExpectedDemandRev:    demand.DemandRev,
					ExpectedPoolRev:      poolRev,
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
			wakeCount := min(demand.Workforce.Parked, newWorkers)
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
						ExpectedWorkforceRev: demand.WorkforceRev,
						ExpectedDemandRev:    demand.DemandRev,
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
					ExpectedWorkforceRev: demand.WorkforceRev,
					ExpectedDemandRev:    demand.DemandRev,
					ExpectedPoolRev:      poolRev,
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
			wakeCount := min(demand.Workforce.Parked, newWorkers)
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
		unusedExpl = wtBuildUnusedSlotsExplanation(demand, pack, totalNew)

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
				ExpectedWorkforceRev: demand.WorkforceRev,
				ExpectedDemandRev:    demand.DemandRev,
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
		if demand.Workforce.AdditionalOpenings > 0 {
			unusedExpl = fmt.Sprintf("%d member openings intentionally unused on serial frontier", demand.Workforce.AdditionalOpenings)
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
			Summary:           fmt.Sprintf("cannot expand %d ready items; blocked on %s", pack.EligibleDemandCount, wtNonEmpty(resLimitingDim, string(limReason))),
		}
		unusedExpl = wtBuildUnusedSlotsExplanation(demand, pack, 0)

	case "at_capacity":
		targetActive = occupied
		if demand.Workforce.MaxMemberSlots > 0 && targetActive > demand.Workforce.MaxMemberSlots {
			targetActive = demand.Workforce.MaxMemberSlots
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
		if len(demand.Frontier.ReadyTasks) == 0 && len(demand.Frontier.EligibleReviews) == 0 {
			if pending > 0 {
				summary = fmt.Sprintf("awaiting %d pending launches", pending)
			} else if len(demand.Frontier.BlockedTasks) > 0 {
				reason = demand.Frontier.BlockedTasks[0].Reason
				summary = fmt.Sprintf("stay at %d; remaining %d tasks are blocked", occupied, len(demand.Frontier.BlockedTasks))
			} else {
				reason = contract.ReasonNoReadyWork
				summary = "no additional unassigned ready work"
			}
		} else if pack.EligibleDemandCount == 0 && pending > 0 {
			summary = fmt.Sprintf("all %d ready items already covered by %d pending launches",
				len(demand.Frontier.ReadyTasks)+len(demand.Frontier.EligibleReviews), pending)
		}
		wfDisp = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    reason,
			Summary:   summary,
		}
		unusedExpl = wtBuildUnusedSlotsExplanation(demand, pack, 0)
	}

	return WTWorkforceView{
		TargetActive:           targetActive,
		UnusedSlotsExplanation: unusedExpl,
		WorkforceDisp:          wfDisp,
		VerificationDisp:       wtBuildVerificationDisposition(demand, pack, poolBlocked, resLimitingDim, resLimitingReason, startedVerify, overTarget),
		Direction:              dir,
		ExpandingWorkers:       expandingWorkers,
		Actions:                actions,
	}
}

// Stage 2 (Derive): models disposition (helper routing, pin protection, taper).
func reduceWTModels(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var (
		demand   WTDemandInput
		quota    WTQuotaInput
		qr       WTQuotaResourcesView
		priorCtx WTPriorContextInput
		advice   WTAdviceInput
	)
	for _, pair := range []struct {
		name string
		dst  any
	}{
		{"demand", &demand},
		{"quota", &quota},
		{"quota_resources", &qr},
		{"prior_context", &priorCtx},
		{"advice", &advice},
	} {
		if err := findNamedPort(inputs, pair.name, pair.dst); err != nil {
			return kernel.ReducerOutput{}, err
		}
	}

	pinnedSet := make(map[string]bool, len(quota.Quota.PinnedMembers))
	for _, m := range quota.Quota.PinnedMembers {
		pinnedSet[m] = true
	}

	smallerFeasible := false
	suggestedProfile := ""
	targetMember := ""
	pinProtected := false

	if priorCtx.LatestEvent != nil && priorCtx.LatestEvent.Cogito != nil && priorCtx.LatestEvent.Cogito.SmallerProfileFeasible {
		smallerFeasible = true
		suggestedProfile = priorCtx.LatestEvent.Cogito.SuggestedProfileID
		targetMember = priorCtx.LatestEvent.MemberName
		if pinnedSet[targetMember] {
			pinProtected = true
		}
		for _, al := range demand.Frontier.ActiveLeases {
			if al.MemberName == targetMember && al.ModelPinned {
				pinProtected = true
				break
			}
		}
	}

	if advice.HasInferenceAdvice && advice.Advice != nil && advice.Advice.SuggestTaper && !smallerFeasible {
		smallerFeasible = true
		suggestedProfile = advice.Advice.SuggestedProfileID
	}

	if (smallerFeasible || qr.BudgetTight || qr.QuotaTight) && targetMember == "" {
		allPinned := len(demand.Frontier.ActiveLeases) > 0
		for _, al := range demand.Frontier.ActiveLeases {
			if !al.ModelPinned && !pinnedSet[al.MemberName] {
				targetMember = al.MemberName
				allPinned = false
				break
			}
		}
		if allPinned || (len(demand.Frontier.ActiveLeases) == 0 && len(quota.Quota.PinnedMembers) > 0) {
			pinProtected = true
		}
	}

	fariRes, _ := collective.CollectivePolicyModelDisposition(collective.CollectivePolicyModelDispositionInput{
		BudgetExhausted:    qr.BudgetExhausted,
		QuotaExhausted:     qr.QuotaExhausted,
		PinProtected:       pinProtected,
		SmallerFeasible:    smallerFeasible,
		HasHelper:          qr.HasHelpers,
		TightBudgetOrQuota: qr.BudgetTight || qr.QuotaTight,
	})

	snapTag := sanitizeSnapToken(demand.SnapshotID)
	var out WTModelsView
	out.FormatVersion = WholeTurnFormatVersion
	switch fariRes.Value {
	case "invoke_helper":
		helper := quota.Quota.AvailableHelpers[0]
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "route eligible check to zero-model executable helper",
		}
		out.Actions = []contract.Action{{
			ActionID:      "collective-helper-" + snapTag,
			Kind:          contract.ActionInvokeHelper,
			Dimension:     contract.DimModels,
			Subject:       contract.ActionSubject{GroupID: "helpers-main", MemberName: targetMember},
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: contract.ActionPreconditions{ExpectedWorkforceRev: demand.WorkforceRev},
			Reason:        contract.ReasonOK,
			Params:        contract.ActionParams{HelperName: helper},
		}}
	case "blocked_budget":
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionBlocked,
			Reason:    contract.ReasonBudgetExhausted,
			Summary:   "swarm budget exhausted; no zero-model helper available",
		}
	case "blocked_quota":
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionBlocked,
			Reason:    contract.ReasonQuotaExhausted,
			Summary:   "model quota exhausted; no zero-model helper available",
		}
	case "pin_keep":
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonPinProtected,
			Summary:   "explicit model pins preserved without override",
		}
	case "taper":
		subj := contract.ActionSubject{GroupID: "models-main"}
		if targetMember != "" {
			subj = contract.ActionSubject{MemberName: targetMember}
		}
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "suggest permitted downward model taper for unpinned work",
		}
		out.Actions = []contract.Action{{
			ActionID:      "collective-taper-" + snapTag,
			Kind:          contract.ActionTaperModel,
			Dimension:     contract.DimModels,
			Subject:       subj,
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: contract.ActionPreconditions{ExpectedWorkforceRev: demand.WorkforceRev},
			Reason:        contract.ReasonOK,
			Params:        contract.ActionParams{ProfileID: suggestedProfile, TargetModel: "taper-down"},
		}}
	default:
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "model tiers fit",
		}
	}
	return wtValueOutput(WTSchemaModelsViewV1, out)
}

// Stage 2 (Derive): cross-swarm cooperation (yield, starvation warning, coalesce).
func reduceWTCooperation(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var (
		demand    WTDemandInput
		resources WTResourcesInput
		packView  WTPackingView
		progView  WTProgressView
		wfView    WTWorkforceView
		priorCtx  WTPriorContextInput
		advice    WTAdviceInput
		cfg       WTEvalConfigInput
	)
	for _, pair := range []struct {
		name string
		dst  any
	}{
		{"demand", &demand},
		{"resources", &resources},
		{"packing", &packView},
		{"progress", &progView},
		{"workforce", &wfView},
		{"prior_context", &priorCtx},
		{"advice", &advice},
		{"eval_config", &cfg},
	} {
		if err := findNamedPort(inputs, pair.name, pair.dst); err != nil {
			return kernel.ReducerOutput{}, err
		}
	}
	_ = packView
	c := resources.Pool.Contention
	blockedSiblings := c.BlockedSwarmCount > 0
	highPriWaiting := c.WaitingSwarmCount > 0 && c.HighestWaitingBand.Rank() >= contract.PriorityHigh.Rank()

	safeYieldMember := ""
	hasSafeYield := false
	for _, al := range demand.Frontier.ActiveLeases {
		if al.SafeYieldPoint {
			hasSafeYield = true
			safeYieldMember = al.MemberName
			break
		}
	}
	if !hasSafeYield && priorCtx.LatestEvent != nil && priorCtx.LatestEvent.Cogito != nil && priorCtx.LatestEvent.Cogito.SafeYieldPoint {
		hasSafeYield = true
		safeYieldMember = priorCtx.LatestEvent.MemberName
	}
	if !hasSafeYield && advice.HasInferenceAdvice && advice.Advice != nil && advice.Advice.PreferYield && len(demand.Frontier.ReadyTasks) == 0 {
		hasSafeYield = true
	}

	starvationRisk := blockedSiblings && c.OldestEligibleWait >= time.Duration(cfg.StarvationWaitThresholdNs)
	fariRes, _ := collective.CollectivePolicyCooperationDisposition(collective.CollectivePolicyCooperationDispositionInput{
		BlockedSiblings:     blockedSiblings,
		HighPriorityWaiting: highPriWaiting,
		HasSafeYield:        hasSafeYield,
		ExpandingWorkers:    wfView.ExpandingWorkers,
		StarvationRisk:      starvationRisk,
		CoalescableHint:     c.CoalescableWorkHint,
		FallbackOrUnknown:   advice.Fallback || progView.Disposition.Status == contract.DispositionUnknown,
	})

	snapTag := sanitizeSnapToken(demand.SnapshotID)
	out := WTCooperationView{FormatVersion: WholeTurnFormatVersion}
	switch fariRes.Value {
	case "yield":
		subj := contract.ActionSubject{GroupID: "workers-main"}
		if safeYieldMember != "" {
			subj.MemberName = safeYieldMember
		}
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("voluntarily yield at safe boundary for %d waiting sibling swarm(s)", max(c.BlockedSwarmCount, c.WaitingSwarmCount)),
		}
		out.Actions = []contract.Action{{
			ActionID:      "collective-yield-" + snapTag,
			Kind:          contract.ActionYield,
			Dimension:     contract.DimCooperation,
			Subject:       subj,
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: contract.ActionPreconditions{
				ExpectedWorkforceRev: demand.WorkforceRev,
				ExpectedDemandRev:    demand.DemandRev,
				ExpectedPoolRev:      resources.PoolRev,
			},
			Reason: contract.ReasonOK,
			Params: contract.ActionParams{
				TargetSlots: demand.Workforce.Desired,
				DeltaSlots:  0,
			},
		}}
		out.Yielded = true
	case "starvation_warn":
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionBlocked,
			Reason:    contract.ReasonStarvationRisk,
			Summary:   fmt.Sprintf("%d sibling swarm(s) blocked past wait threshold with no safe yield boundary", c.BlockedSwarmCount),
		}
	case "coalesce_proposal":
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "propose scoped coalescing with equivalent authorized work",
		}
		out.Actions = []contract.Action{{
			ActionID:      "collective-coalesce-" + snapTag,
			Kind:          contract.ActionEmitProposal,
			Dimension:     contract.DimCooperation,
			Subject:       contract.ActionSubject{GroupID: "cooperation-main"},
			AuthorityMode: contract.AuthorityProposalOnly,
			Preconditions: contract.ActionPreconditions{ExpectedPlanHead: demand.PlanHead},
			Reason:        contract.ReasonOK,
		}}
	default:
		summary := "no waiting sibling swarms"
		if c.WaitingSwarmCount > 0 || c.BlockedSwarmCount > 0 {
			summary = fmt.Sprintf("%d waiting sibling swarm(s) noted; no safe voluntary yield available", max(c.WaitingSwarmCount, c.BlockedSwarmCount))
		}
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   summary,
		}
	}
	return wtValueOutput(WTSchemaCooperationViewV1, out)
}
