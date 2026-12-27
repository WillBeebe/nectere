package shadow

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow/internal/wholeturnf5"
)

// Stage 3 (Check): graph mutations evaluated using pre-graph unknowns.
func reduceWTGraph(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var (
		demand   WTDemandInput
		auth     WTAuthorityInput
		advice   WTAdviceInput
		priorCtx WTPriorContextInput
		gc       WTGraphCandidatesInput
		progView WTProgressView
		wfView   WTWorkforceView
		qr       WTQuotaResourcesView
		modView  WTModelsView
		coopView WTCooperationView
	)
	for _, pair := range []struct {
		name string
		dst  any
	}{
		{"demand", &demand},
		{"authority", &auth},
		{"advice", &advice},
		{"prior_context", &priorCtx},
		{"graph_candidates", &gc},
		{"progress", &progView},
		{"workforce", &wfView},
		{"quota_resources", &qr},
		{"models", &modView},
		{"cooperation", &coopView},
	} {
		if err := findNamedPort(inputs, pair.name, pair.dst); err != nil {
			return kernel.ReducerOutput{}, err
		}
	}

	preCascade, err := wholeturnf5.TryClassifyUnknownCascade(
		progView.Disposition.Status == contract.DispositionUnknown,
		wfView.WorkforceDisp.Status == contract.DispositionUnknown,
		qr.ResourceDisp.Status == contract.DispositionUnknown,
		modView.Disposition.Status == contract.DispositionUnknown,
		wfView.VerificationDisp.Status == contract.DispositionUnknown,
		coopView.Disposition.Status == contract.DispositionUnknown,
		false,
		false,
		advice.Fallback,
	)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}
	hasUnknownPreGraph := preCascade.HasUnknownPreGraph
	withinScope := wtWithinScope(auth)
	snapTag := sanitizeSnapToken(demand.SnapshotID)

	activeLeaseTasks := make(map[string]bool, len(demand.Frontier.ActiveLeases))
	for _, al := range demand.Frontier.ActiveLeases {
		activeLeaseTasks[al.TaskName] = true
	}

	var actions []contract.Action
	rejectedMutations := 0
	var lastRejectReason contract.ReasonCode

	if !advice.Fallback && !hasUnknownPreGraph && gc.HasCandidateSplits {
		for i, cand := range gc.Splits {
			if advice.HasInferenceAdvice && advice.Advice != nil && advice.Advice.SuppressGraphSplits {
				break
			}
			sp := cand.Spec
			if sp.RewritesActiveLease || activeLeaseTasks[sp.ParentTaskName] {
				rejectedMutations++
				lastRejectReason = contract.ReasonStaleLeaseGeneration
				continue
			}
			if sp.ParentPlanHead != demand.PlanHead {
				rejectedMutations++
				lastRejectReason = contract.ReasonStalePlanHead
				continue
			}
			if err := sp.Validate(); err != nil {
				rejectedMutations++
				lastRejectReason = MapGraphErrorToReason(err)
				continue
			}
			if cand.ValidatorRejected {
				rejectedMutations++
				lastRejectReason = cand.ValidatorRejectReason
				if !lastRejectReason.Valid() {
					lastRejectReason = contract.ReasonNoChange
				}
				continue
			}
			authMode, err := contract.CheckActionAuthority(contract.ActionSplitTask, auth.ActorRole, qr.WithinBudget, withinScope, false)
			if err != nil {
				rejectedMutations++
				lastRejectReason = contract.ReasonAuthorityExceeded
				continue
			}
			spCopy := sp
			spCopy.Children = slices.Clone(sp.Children)
			for j := range spCopy.Children {
				spCopy.Children[j].WritePaths = slices.Clone(sp.Children[j].WritePaths)
			}
			actions = append(actions, contract.Action{
				ActionID:      fmt.Sprintf("collective-split-%s-%d", snapTag, i+1),
				Kind:          contract.ActionSplitTask,
				Dimension:     contract.DimGraph,
				Subject:       contract.ActionSubject{TaskName: sp.ParentTaskName},
				AuthorityMode: authMode,
				Preconditions: contract.ActionPreconditions{
					ExpectedPlanHead:     demand.PlanHead,
					ExpectedTaskGen:      demand.TaskGenerations[sp.ParentTaskName],
					RequiresLeaseStopped: true,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{Split: &spCopy},
			})
		}
	}

	if !advice.Fallback && !hasUnknownPreGraph && gc.HasCandidateMerges {
		for i, cand := range gc.Merges {
			mg := cand.Spec
			if err := mg.Validate(); err != nil {
				rejectedMutations++
				lastRejectReason = MapGraphErrorToReason(err)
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
			if cand.ValidatorRejected {
				rejectedMutations++
				lastRejectReason = cand.ValidatorRejectReason
				if !lastRejectReason.Valid() {
					lastRejectReason = contract.ReasonNoChange
				}
				continue
			}
			authMode, err := contract.CheckActionAuthority(contract.ActionMergeTasks, auth.ActorRole, qr.WithinBudget, withinScope, false)
			if err != nil {
				rejectedMutations++
				lastRejectReason = contract.ReasonAuthorityExceeded
				continue
			}
			mgCopy := mg
			mgCopy.SourceTaskNames = slices.Clone(mg.SourceTaskNames)
			actions = append(actions, contract.Action{
				ActionID:      fmt.Sprintf("collective-merge-%s-%d", snapTag, i+1),
				Kind:          contract.ActionMergeTasks,
				Dimension:     contract.DimGraph,
				Subject:       contract.ActionSubject{TaskName: mg.MergedTaskName},
				AuthorityMode: authMode,
				Preconditions: contract.ActionPreconditions{
					ExpectedPlanHead:     demand.PlanHead,
					RequiresLeaseStopped: true,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{Merge: &mgCopy},
			})
		}
	}

	var disp contract.DimensionDisposition
	switch {
	case len(actions) > 0:
		disp = contract.DimensionDisposition{
			Dimension: contract.DimGraph,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("propose %d validated graph revision(s); children not counted before commit", len(actions)),
		}
	case len(demand.Frontier.SplitCandidates) > 0:
		safeCount := 0
		unsafeCount := 0
		for _, sc := range demand.Frontier.SplitCandidates {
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
			disp = contract.DimensionDisposition{
				Dimension: contract.DimGraph,
				Status:    contract.DispositionKeep,
				Reason:    contract.ReasonNoChange,
				Summary:   summary,
			}
		} else {
			disp = contract.DimensionDisposition{
				Dimension: contract.DimGraph,
				Status:    contract.DispositionBlocked,
				Reason:    contract.ReasonWorkspaceConflict,
				Summary:   fmt.Sprintf("%d split candidate(s) rejected for shared mutable output without isolated merge", unsafeCount),
			}
		}
	case rejectedMutations > 0:
		if !lastRejectReason.Valid() {
			lastRejectReason = contract.ReasonNoChange
		}
		disp = contract.DimensionDisposition{
			Dimension: contract.DimGraph,
			Status:    contract.DispositionBlocked,
			Reason:    lastRejectReason,
			Summary:   fmt.Sprintf("%d graph mutation candidate(s) failed safety validation; unrelated work preserved", rejectedMutations),
		}
	case priorCtx.OwnerConflictCount > 0:
		disp = contract.DimensionDisposition{
			Dimension: contract.DimGraph,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonWorkspaceConflict,
			Summary:   fmt.Sprintf("%d workspace ownership conflict(s) tracked in frontier index", priorCtx.OwnerConflictCount),
		}
	default:
		disp = contract.DimensionDisposition{
			Dimension: contract.DimGraph,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "graph unchanged",
		}
	}

	postCascade, err := wholeturnf5.TryClassifyUnknownCascade(
		progView.Disposition.Status == contract.DispositionUnknown,
		wfView.WorkforceDisp.Status == contract.DispositionUnknown,
		qr.ResourceDisp.Status == contract.DispositionUnknown,
		modView.Disposition.Status == contract.DispositionUnknown,
		wfView.VerificationDisp.Status == contract.DispositionUnknown,
		coopView.Disposition.Status == contract.DispositionUnknown,
		disp.Status == contract.DispositionUnknown,
		false,
		advice.Fallback,
	)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}
	return wtValueOutput(WTSchemaGraphViewV1, WTGraphView{
		FormatVersion:      WholeTurnFormatVersion,
		Disposition:        disp,
		Actions:            actions,
		HasUnknownPreGraph: postCascade.HasUnknownPreGraph,
		HasUnknown:         postCascade.HasUnknownPostGraph,
	})
}

// Stage 3 (Check): completion evaluated with resulting post-graph unknowns.
func reduceWTCompletion(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var (
		demand    WTDemandInput
		auth      WTAuthorityInput
		advice    WTAdviceInput
		graphView WTGraphView
	)
	for _, pair := range []struct {
		name string
		dst  any
	}{
		{"demand", &demand},
		{"authority", &auth},
		{"advice", &advice},
		{"graph", &graphView},
	} {
		if err := findNamedPort(inputs, pair.name, pair.dst); err != nil {
			return kernel.ReducerOutput{}, err
		}
	}

	noReady := len(demand.Frontier.ReadyTasks) == 0
	noReviews := len(demand.Frontier.EligibleReviews) == 0
	noBlocked := len(demand.Frontier.BlockedTasks) == 0
	noActive := len(demand.Frontier.ActiveLeases) == 0 && demand.Workforce.Active == 0 &&
		demand.Workforce.Starting == 0 && demand.Workforce.Draining == 0 && demand.Frontier.PendingLaunches == 0

	fariRes, _ := collective.CollectivePolicyCompletionDisposition(collective.CollectivePolicyCompletionDispositionInput{
		AllWorkDone:       noReady && noReviews && noBlocked && noActive,
		OnlyBlockedRemain: noReady && noReviews && !noBlocked && noActive,
		ActorRole:         string(auth.ActorRole),
		FallbackOrUnknown: advice.Fallback || graphView.HasUnknown,
	})

	snapTag := sanitizeSnapToken(demand.SnapshotID)
	out := WTCompletionView{FormatVersion: WholeTurnFormatVersion}
	switch fariRes.Value {
	case "propose_settlement":
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimCompletion,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "all work and reviews settled; emit coordinator settlement proposal",
		}
		out.Actions = []contract.Action{{
			ActionID:      "collective-settle-" + snapTag,
			Kind:          contract.ActionProposeSettlement,
			Dimension:     contract.DimCompletion,
			Subject:       contract.ActionSubject{GroupID: "settlement-main"},
			AuthorityMode: contract.AuthorityProposalOnly,
			Preconditions: contract.ActionPreconditions{
				ExpectedPlanHead:     demand.PlanHead,
				ExpectedWorkforceRev: demand.WorkforceRev,
				ExpectedDemandRev:    demand.DemandRev,
			},
			Reason: contract.ReasonOK,
		}}
	case "defer_degraded":
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimCompletion,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonFallbackDeterministic,
			Summary:   "settlement proposal deferred while degraded or evidence unknown",
		}
	case "authority_exceeded":
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimCompletion,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonAuthorityExceeded,
			Summary:   "all work settled; only coordinator authority may propose settlement",
		}
	case "blocked":
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimCompletion,
			Status:    contract.DispositionBlocked,
			Reason:    demand.Frontier.BlockedTasks[0].Reason,
			Summary:   fmt.Sprintf("goal blocked with %d blocked task(s) and zero active leases", len(demand.Frontier.BlockedTasks)),
		}
	default:
		out.Disposition = contract.DimensionDisposition{
			Dimension: contract.DimCompletion,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "goal work in progress",
		}
	}
	return wtValueOutput(WTSchemaCompletionViewV1, out)
}

func wtFilterOutElasticityActions(actions []contract.Action) []contract.Action {
	out := make([]contract.Action, 0, len(actions))
	for _, a := range actions {
		switch a.Kind {
		case contract.ActionExpand, contract.ActionContract, contract.ActionYield, contract.ActionWakeMember:
			continue
		default:
			out = append(out, a)
		}
	}
	return out
}

func wtHasSpeculativeOrSettlementAction(actions []contract.Action) bool {
	for _, a := range actions {
		if a.Params.Speculation != nil ||
			a.Kind == contract.ActionSplitTask ||
			a.Kind == contract.ActionMergeTasks ||
			a.Kind == contract.ActionProposeSettlement {
			return true
		}
	}
	return false
}

func wtHasStrictSpeculationOrSettlementAction(actions []contract.Action) bool {
	for _, a := range actions {
		if a.Params.Speculation != nil || a.Kind == contract.ActionProposeSettlement {
			return true
		}
	}
	return false
}

// Stage 3 (Check): oscillation damping guard and speculative/settlement scoped
// coverage re-check.
func reduceWTDampingCoverage(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var (
		demand    WTDemandInput
		resources WTResourcesInput
		priorCtx  WTPriorContextInput
		cfg       WTEvalConfigInput
		progView  WTProgressView
		wfView    WTWorkforceView
		modView   WTModelsView
		coopView  WTCooperationView
		graphView WTGraphView
		compView  WTCompletionView
	)
	for _, pair := range []struct {
		name string
		dst  any
	}{
		{"demand", &demand},
		{"resources", &resources},
		{"prior_context", &priorCtx},
		{"eval_config", &cfg},
		{"progress", &progView},
		{"workforce", &wfView},
		{"models", &modView},
		{"cooperation", &coopView},
		{"graph", &graphView},
		{"completion", &compView},
	} {
		if err := findNamedPort(inputs, pair.name, pair.dst); err != nil {
			return kernel.ReducerOutput{}, err
		}
	}

	actions := make([]contract.Action, 0, len(wfView.Actions)+len(modView.Actions)+len(coopView.Actions)+len(graphView.Actions)+len(compView.Actions))
	actions = append(actions, wfView.Actions...)
	actions = append(actions, modView.Actions...)
	actions = append(actions, coopView.Actions...)
	actions = append(actions, graphView.Actions...)
	actions = append(actions, compView.Actions...)

	direction := wfView.Direction
	if coopView.Yielded && direction == "" {
		direction = "yield"
	}
	wfDisp := wfView.WorkforceDisp
	progDisp := progView.Disposition
	targetActive := wfView.TargetActive
	dampened := false
	coverageCorrected := false

	matKey := collective.MaterialStateSnapshot{
		PlanHead:            demand.PlanHead,
		WorkforceRev:        demand.WorkforceRev,
		DemandRev:           demand.DemandRev,
		PoolRev:             resources.PoolRev,
		ReadyCount:          len(demand.Frontier.ReadyTasks),
		EligibleReviewCount: len(demand.Frontier.EligibleReviews),
		BlockedCount:        len(demand.Frontier.BlockedTasks),
		ActiveLeaseCount:    len(demand.Frontier.ActiveLeases),
		PendingLaunches:     demand.Frontier.PendingLaunches,
	}
	if !cfg.DisableDamping && priorCtx.IndexAttached && priorCtx.Present && direction != "" && priorCtx.LastDirection != "" {
		dampRes, dampErr := collective.CollectivePolicyDampingGuard(collective.CollectivePolicyDampingGuardInput{
			PrevDirection:  priorCtx.LastDirection,
			NextDirection:  direction,
			MaterialChange: matKey != priorCtx.LastMaterial,
		})
		if dampErr == nil && dampRes.Ruling != "grant" {
			actions = wtFilterOutElasticityActions(actions)
			targetActive = demand.Workforce.Active
			wfDisp = contract.DimensionDisposition{
				Dimension: contract.DimWorkforce,
				Status:    contract.DispositionKeep,
				Reason:    contract.ReasonNoChange,
				Summary:   "dampened repeated target change under unchanged frontier and capacity",
			}
			direction = ""
			dampened = true
		}
	}

	if progDisp.Status != contract.DispositionUnknown && wtHasSpeculativeOrSettlementAction(actions) {
		cov := contract.AssessScopedCoverage(demand.TriggerPhase, priorCtx.LatestEvent, demand.DriverCoverage)
		hasVerified := wtEventHasVerifiedProgress(priorCtx.LatestEvent)
		if (cov.ScopedCoverageGap || cov.GlobalCoverageGap) &&
			(!hasVerified || wtHasStrictSpeculationOrSettlementAction(actions)) {
			nextProg := wtEvaluateProgressWithScope(demand, priorCtx, cfg.StallTurnThreshold, cov, true)
			if nextProg.Status != progDisp.Status || nextProg.Reason != progDisp.Reason {
				coverageCorrected = true
			}
			progDisp = nextProg
		}
	}

	return wtValueOutput(WTSchemaDampingCovViewV1, WTDampingCoverageView{
		FormatVersion:     WholeTurnFormatVersion,
		WorkforceDisp:     wfDisp,
		ProgressDisp:      progDisp,
		TargetActive:      targetActive,
		Direction:         direction,
		Dampened:          dampened,
		CoverageCorrected: coverageCorrected,
		RawActions:        actions,
	})
}

func wtHasSubjectConflict(existing []contract.Action, cand contract.Action) bool {
	candKeys := cand.Subject.ConflictKeys()
	if len(candKeys) == 0 {
		return false
	}
	for _, a := range existing {
		for _, ak := range a.Subject.ConflictKeys() {
			if slices.Contains(candKeys, ak) {
				if err := contract.CheckActionPairCompatible(a.Kind, cand.Kind); err != nil {
					return true
				}
			}
		}
	}
	return false
}

// Stage 3 (Check): action deduplication, degraded stripping, authority check,
// phase-rank ordering, dependency pruning, subject conflict filtering, and
// canonical SortActionsForExecution.
func reduceWTActionFilter(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var (
		demand    WTDemandInput
		auth      WTAuthorityInput
		advice    WTAdviceInput
		qr        WTQuotaResourcesView
		dcView    WTDampingCoverageView
		wfView    WTWorkforceView
		modView   WTModelsView
		coopView  WTCooperationView
		graphView WTGraphView
		compView  WTCompletionView
		cfg       WTEvalConfigInput
	)
	for _, pair := range []struct {
		name string
		dst  any
	}{
		{"demand", &demand},
		{"authority", &auth},
		{"advice", &advice},
		{"quota_resources", &qr},
		{"damping_coverage", &dcView},
		{"workforce", &wfView},
		{"models", &modView},
		{"cooperation", &coopView},
		{"graph", &graphView},
		{"completion", &compView},
		{"eval_config", &cfg},
	} {
		if err := findNamedPort(inputs, pair.name, pair.dst); err != nil {
			return kernel.ReducerOutput{}, err
		}
	}

	cascade, err := wholeturnf5.TryClassifyUnknownCascade(
		dcView.ProgressDisp.Status == contract.DispositionUnknown,
		dcView.WorkforceDisp.Status == contract.DispositionUnknown,
		qr.ResourceDisp.Status == contract.DispositionUnknown,
		modView.Disposition.Status == contract.DispositionUnknown,
		wfView.VerificationDisp.Status == contract.DispositionUnknown,
		coopView.Disposition.Status == contract.DispositionUnknown,
		graphView.Disposition.Status == contract.DispositionUnknown,
		compView.Disposition.Status == contract.DispositionUnknown,
		advice.Fallback,
	)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}

	raw := dcView.RawActions
	if len(raw) == 0 {
		return wtValueOutput(WTSchemaActionFilterViewV1, WTActionFilterView{
			FormatVersion:      WholeTurnFormatVersion,
			StripDegraded:      cascade.StripDegraded,
			ActionsWithinBound: true,
		})
	}

	activeLeaseTasks := make(map[string]bool, len(demand.Frontier.ActiveLeases))
	for _, al := range demand.Frontier.ActiveLeases {
		activeLeaseTasks[al.TaskName] = true
	}
	withinScope := wtWithinScope(auth)

	filtered := make([]contract.Action, 0, len(raw))
	seenIDs := make(map[string]struct{}, len(raw))
	for _, a := range raw {
		if _, dup := seenIDs[a.ActionID]; dup {
			continue
		}
		if cascade.StripDegraded {
			if a.Params.Speculation != nil || a.Kind == contract.ActionSplitTask ||
				a.Kind == contract.ActionMergeTasks || a.Kind == contract.ActionProposeSettlement {
				continue
			}
		}
		activeRewrite := (a.Kind == contract.ActionSplitTask || a.Kind == contract.ActionMergeTasks) &&
			a.Subject.TaskName != "" && activeLeaseTasks[a.Subject.TaskName]
		mode, err := contract.CheckActionAuthority(a.Kind, auth.ActorRole, qr.WithinBudget, withinScope, activeRewrite)
		if err != nil {
			continue
		}
		a.AuthorityMode = mode
		if err := a.Validate(); err != nil {
			continue
		}
		seenIDs[a.ActionID] = struct{}{}
		filtered = append(filtered, a)
	}

	slices.SortStableFunc(filtered, func(a, b contract.Action) int {
		ra, _ := a.Kind.PhaseRank()
		rb, _ := b.Kind.PhaseRank()
		if ra != rb {
			if ra < rb {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ActionID, b.ActionID)
	})

	accepted := make([]contract.Action, 0, len(filtered))
	acceptedIDs := make(map[string]struct{}, len(filtered))
	for _, cand := range filtered {
		depsOK := true
		for _, dep := range cand.DependsOnActions {
			if _, ok := seenIDs[dep]; !ok {
				depsOK = false
				break
			}
		}
		if !depsOK || wtHasSubjectConflict(accepted, cand) {
			continue
		}
		accepted = append(accepted, cand)
		acceptedIDs[cand.ActionID] = struct{}{}
	}

	for i := range accepted {
		if len(accepted[i].DependsOnActions) == 0 {
			continue
		}
		cleanDeps := make([]string, 0, len(accepted[i].DependsOnActions))
		for _, dep := range accepted[i].DependsOnActions {
			if _, ok := acceptedIDs[dep]; ok {
				cleanDeps = append(cleanDeps, dep)
			}
		}
		accepted[i].DependsOnActions = cleanDeps
	}

	sorted, err := contract.SortActionsForExecution(accepted)
	if err != nil {
		sorted = nil
	}
	withinBound := len(sorted) <= cfg.MaxActions
	outActions := sorted
	if !withinBound {
		outActions = nil
	}
	return wtValueOutput(WTSchemaActionFilterViewV1, WTActionFilterView{
		FormatVersion:      WholeTurnFormatVersion,
		StripDegraded:      cascade.StripDegraded,
		ActionsWithinBound: withinBound,
		UnboundedCount:     len(sorted),
		Actions:            outActions,
	})
}

// Stage 4 (Finalize): assemble all eight dispositions in contract.AllDimensions()
// order, apply dimension reuse, build & validate DecisionBatch, and emit typed
// proposal data with zero effect slots.
func reduceWTDecision(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var (
		readCtx    WTReadContextView
		demand     WTDemandInput
		resources  WTResourcesInput
		quota      WTQuotaInput
		auth       WTAuthorityInput
		advice     WTAdviceInput
		priorCtx   WTPriorContextInput
		priorCache WTPriorCacheInput
		clk        WTClockInput
		packView   WTPackingView
		qr         WTQuotaResourcesView
		wfView     WTWorkforceView
		modView    WTModelsView
		coopView   WTCooperationView
		graphView  WTGraphView
		compView   WTCompletionView
		dcView     WTDampingCoverageView
		filtView   WTActionFilterView
	)
	for _, pair := range []struct {
		name string
		dst  any
	}{
		{"read_context", &readCtx},
		{"demand", &demand},
		{"resources", &resources},
		{"quota", &quota},
		{"authority", &auth},
		{"advice", &advice},
		{"prior_context", &priorCtx},
		{"prior_cache", &priorCache},
		{"clock", &clk},
		{"packing", &packView},
		{"quota_resources", &qr},
		{"workforce", &wfView},
		{"models", &modView},
		{"cooperation", &coopView},
		{"graph", &graphView},
		{"completion", &compView},
		{"damping_coverage", &dcView},
		{"action_filter", &filtView},
	} {
		if err := findNamedPort(inputs, pair.name, pair.dst); err != nil {
			return kernel.ReducerOutput{}, err
		}
	}

	actionsWithinBound := filtView.ActionsWithinBound
	if readCtx.CoalescedHit {
		actionsWithinBound = true
	}
	gate, err := wholeturnf5.TryClassifyWholeTurnGate(
		readCtx.OK,
		clampUTF8(readCtx.DenyReason, 64),
		clampUTF8(string(auth.ActorRole), 32),
		actionsWithinBound,
	)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}
	if gate.Deny {
		return kernel.ReducerOutput{
			Outcome: kernel.OutcomeDeny,
			Reason:  gate.DenyReason,
		}, nil
	}

	nowUTC := wtNowUTC(demand, clk)
	if readCtx.CoalescedHit && readCtx.CoalescedBatch != nil {
		cp := collective.CloneDecisionBatch(*readCtx.CoalescedBatch)
		cp.EvaluatedAt = nowUTC
		cp.EvaluationLatency = 0
		if err := cp.Validate(); err != nil {
			return kernel.ReducerOutput{}, fmt.Errorf("shadow: invalid coalesced batch: %w", err)
		}
		if _, err := contract.SortActionsForExecution(cp.Actions); err != nil {
			return kernel.ReducerOutput{}, fmt.Errorf("shadow: sort coalesced actions: %w", err)
		}
		return wtValueOutput(WTSchemaDecisionV1, WholeTurnDecision{
			FormatVersion:          WholeTurnFormatVersion,
			PolicyPin:              WholeTurnPolicyPin(),
			EffectivePolicyVersion: readCtx.EffectivePolicyVersion,
			ActorRole:              auth.ActorRole,
			SnapshotDigest:         readCtx.SnapDigest,
			IndexEpoch:             priorCtx.IndexEpoch,
			Coalesced:              true,
			ArbitratorMode:         wfView.ArbitratorMode,
			MemoryAbstained:        readCtx.MemoryAbstained,
			MemoryAbstainReason:    readCtx.MemoryAbstainReason,
			ShouldStoreBatch:       false,
			ShouldStoreDims:        false,
			Batch:                  cp,
		})
	}

	byDim := map[contract.Dimension]contract.DimensionDisposition{
		contract.DimWorkforce:    dcView.WorkforceDisp,
		contract.DimGraph:        graphView.Disposition,
		contract.DimProgress:     dcView.ProgressDisp,
		contract.DimResources:    qr.ResourceDisp,
		contract.DimModels:       modView.Disposition,
		contract.DimVerification: wfView.VerificationDisp,
		contract.DimCooperation:  coopView.Disposition,
		contract.DimCompletion:   compView.Disposition,
	}
	dims := contract.AllDimensions()
	ordered := make([]contract.DimensionDisposition, len(dims))
	for i, d := range dims {
		ordered[i] = byDim[d]
	}

	var dimDigests [8]string
	var reusedDims []contract.Dimension
	if readCtx.StoreDimsEligible {
		dimDigests = wtComputeDimensionDigests(demand, resources, quota, priorCtx, wfView.ExpandingWorkers, auth.ActorRole, advice.Fallback)
		for i, d := range dims {
			for _, entry := range priorCache.Dimensions {
				if entry.PolicyVersion == readCtx.EffectivePolicyVersion &&
					entry.Dimension == d &&
					entry.InputDigest == dimDigests[i] {
					if entry.Disposition.Status == ordered[i].Status &&
						entry.Disposition.Reason == ordered[i].Reason &&
						entry.Disposition.LimitingDimension == ordered[i].LimitingDimension &&
						blockerOverlayEqual(entry.Disposition.BlockerOverlay, ordered[i].BlockerOverlay) {
						ordered[i].ReusedFromSnapshotID = entry.SnapshotID
						reusedDims = append(reusedDims, d)
					}
					break
				}
			}
		}
	}

	dispositions := contract.EightDispositions{
		Workforce:    ordered[0],
		Graph:        ordered[1],
		Progress:     ordered[2],
		Resources:    ordered[3],
		Models:       ordered[4],
		Verification: ordered[5],
		Cooperation:  ordered[6],
		Completion:   ordered[7],
	}

	actions := cloneActions(filtView.Actions)
	sortedActions, err := contract.SortActionsForExecution(actions)
	if err != nil {
		return kernel.ReducerOutput{}, fmt.Errorf("shadow: sort finalized actions: %w", err)
	}

	batch := contract.DecisionBatch{
		SchemaVersion:          contract.SchemaVersion,
		VocabularyVersion:      contract.VocabularyVersion,
		VocabularyDigest:       wtCachedVocabDigest(),
		DecisionID:             wtMakeDecisionID(readCtx.EffectivePolicyVersion, demand.SnapshotID, demand.TriggerEventID),
		SnapshotID:             demand.SnapshotID,
		SnapshotDigest:         readCtx.SnapDigest,
		TriggerEventID:         demand.TriggerEventID,
		SwarmID:                demand.SwarmID,
		PolicyVersion:          readCtx.EffectivePolicyVersion,
		Fallback:               advice.Fallback,
		FallbackReason:         advice.FallbackReason,
		Dispositions:           dispositions,
		TargetActive:           dcView.TargetActive,
		ExpectedWorkforceRev:   demand.WorkforceRev,
		ExpectedDemandRev:      demand.DemandRev,
		ExpectedPlanHead:       demand.PlanHead,
		Actions:                sortedActions,
		UnusedSlotsExplanation: wfView.UnusedSlotsExplanation,
		EvaluatedAt:            nowUTC,
		EvaluationLatency:      0,
	}

	if len(batch.Actions) == 0 {
		batch.NoChangeReason, batch.NoChangeExplanation = wtBuildNoChangeExplanation(demand, packView.Packing, dispositions)
	}
	if batch.UnusedSlotsExplanation == "" {
		if expl := wtBuildUnusedSlotsExplanation(demand, packView.Packing, wtTotalPlannedStarts(batch.Actions)); expl != "" {
			batch.UnusedSlotsExplanation = expl
		}
	}
	if err := batch.Validate(); err != nil {
		return kernel.ReducerOutput{}, fmt.Errorf("shadow: finalized batch invalid: %w", err)
	}

	return wtValueOutput(WTSchemaDecisionV1, WholeTurnDecision{
		FormatVersion:          WholeTurnFormatVersion,
		PolicyPin:              WholeTurnPolicyPin(),
		EffectivePolicyVersion: readCtx.EffectivePolicyVersion,
		ActorRole:              auth.ActorRole,
		SnapshotDigest:         readCtx.SnapDigest,
		IndexEpoch:             priorCtx.IndexEpoch,
		Coalesced:              false,
		Dampened:               dcView.Dampened,
		CoverageCorrected:      dcView.CoverageCorrected,
		ArbitratorMode:         wfView.ArbitratorMode,
		MemoryAbstained:        readCtx.MemoryAbstained,
		MemoryAbstainReason:    readCtx.MemoryAbstainReason,
		ReusedDimensions:       reusedDims,
		ComputedDimDigests:     dimDigests,
		ShouldStoreBatch:       readCtx.StoreBatchEligible,
		ShouldStoreDims:        readCtx.StoreDimsEligible,
		Batch:                  batch,
	})
}

func wtComputeDimensionDigests(
	demand WTDemandInput,
	resources WTResourcesInput,
	quota WTQuotaInput,
	priorCtx WTPriorContextInput,
	expandingWorkers bool,
	actorRole contract.MemberRole,
	fallback bool,
) [8]string {
	var out [8]string
	out[0] = wtHashCanonical(struct {
		W       contract.WorkforceCounts
		Ready   int
		Rev     int
		Active  int
		Pending int
		Serial  bool
		Free    contract.ResourceVector
		Cord    bool
		Pause   bool
		WRev    uint64
		DRev    uint64
		PRev    uint64
	}{
		demand.Workforce, len(demand.Frontier.ReadyTasks), len(demand.Frontier.EligibleReviews),
		len(demand.Frontier.ActiveLeases), demand.Frontier.PendingLaunches, demand.Frontier.SerialFrontier,
		resources.Pool.Free, resources.Pool.Cordoned, resources.Pool.Pressure.PauseStarts,
		demand.WorkforceRev, demand.DemandRev, resources.PoolRev,
	})
	out[1] = wtHashCanonical(struct {
		Plan    string
		Splits  []contract.SplitCandidateHint
		Blocked []contract.BlockedTaskView
		Serial  bool
		Conf    int
	}{
		demand.PlanHead, demand.Frontier.SplitCandidates, demand.Frontier.BlockedTasks,
		demand.Frontier.SerialFrontier, priorCtx.OwnerConflictCount,
	})
	var evRuntime contract.RuntimeKind
	var evRole contract.MemberRole
	var evMissingHook bool
	var evVerified bool
	var evBlocker contract.BlockerKind
	var evBlockerReason contract.ReasonCode
	var evMissingFact string
	if priorCtx.LatestEvent != nil {
		evRuntime = priorCtx.LatestEvent.Runtime
		evRole = priorCtx.LatestEvent.MemberRole
		evMissingHook = priorCtx.LatestEvent.MissingHook
		evVerified = priorCtx.LatestEvent.Progress.HasVerifiedProgress()
		if priorCtx.LatestEvent.Cogito != nil {
			if priorCtx.LatestEvent.Cogito.Progress.HasVerifiedProgress() {
				evVerified = true
			}
			evBlocker = priorCtx.LatestEvent.Cogito.Blocker
			evBlockerReason = priorCtx.LatestEvent.Cogito.BlockerReason
			evMissingFact = priorCtx.LatestEvent.Cogito.MissingFactRef
		}
	}
	out[2] = wtHashCanonical(struct {
		Phase      contract.TurnPhase
		Blocked    []contract.BlockedTaskView
		Active     int
		Cov        []contract.DriverCoverageStatus
		Stall      int
		Missing    uint64
		EvRuntime  contract.RuntimeKind
		EvRole     contract.MemberRole
		EvMissHook bool
		EvVerified bool
		EvBlocker  contract.BlockerKind
		EvBReason  contract.ReasonCode
		EvMissFact string
	}{
		demand.TriggerPhase, demand.Frontier.BlockedTasks, len(demand.Frontier.ActiveLeases),
		demand.DriverCoverage, priorCtx.TurnsSinceProgress, priorCtx.MissingEvents,
		evRuntime, evRole, evMissingHook, evVerified, evBlocker, evBlockerReason, evMissingFact,
	})
	out[3] = wtHashCanonical(struct {
		Pool    contract.PoolCapacitySnapshot
		Budget  int
		Quota   int
		Ready   []contract.ReadyTaskView
		Reviews []contract.EligibleReviewView
		Pending int
		Open    int
	}{
		resources.Pool, quota.Quota.BudgetRemainingPct, quota.Quota.QuotaRemainingPct,
		demand.Frontier.ReadyTasks, demand.Frontier.EligibleReviews,
		demand.Frontier.PendingLaunches, demand.Workforce.AdditionalOpenings,
	})
	pinned := 0
	safeYield := 0
	for _, al := range demand.Frontier.ActiveLeases {
		if al.ModelPinned {
			pinned++
		}
		if al.SafeYieldPoint {
			safeYield++
		}
	}
	out[4] = wtHashCanonical(struct {
		Quota contract.QuotaSnapshot
		Pins  int
	}{
		quota.Quota, pinned,
	})
	out[5] = wtHashCanonical(struct {
		Reviews []contract.EligibleReviewView
		Open    int
		Pending int
		Free    contract.ResourceVector
		Cord    bool
	}{
		demand.Frontier.EligibleReviews, demand.Workforce.AdditionalOpenings,
		demand.Frontier.PendingLaunches, resources.Pool.Free, resources.Pool.Cordoned,
	})
	out[6] = wtHashCanonical(struct {
		Cont   contract.DemandPressureSummary
		Yields int
		Expand bool
	}{
		resources.Pool.Contention, safeYield, expandingWorkers,
	})
	out[7] = wtHashCanonical(struct {
		Ready    int
		Rev      int
		Blocked  int
		Active   int
		Pending  int
		Starting int
		Draining int
		Role     contract.MemberRole
		Fallback bool
	}{
		len(demand.Frontier.ReadyTasks), len(demand.Frontier.EligibleReviews), len(demand.Frontier.BlockedTasks),
		len(demand.Frontier.ActiveLeases) + demand.Workforce.Active, demand.Frontier.PendingLaunches,
		demand.Workforce.Starting, demand.Workforce.Draining, actorRole, fallback,
	})
	return out
}

func wtMakeDecisionID(policyVer, snapshotID, triggerEventID string) string {
	h := sha256.New()
	h.Write([]byte(policyVer))
	h.Write([]byte{0})
	h.Write([]byte(snapshotID))
	h.Write([]byte{0})
	h.Write([]byte(triggerEventID))
	var sum [sha256.Size]byte
	return "dec-" + hex.EncodeToString(h.Sum(sum[:0])[:8])
}

func wtBuildNoChangeExplanation(demand WTDemandInput, pack collective.PackingResult, disps contract.EightDispositions) (contract.ReasonCode, string) {
	if demand.Frontier.SerialFrontier && len(demand.Frontier.ReadyTasks) == 0 && len(demand.Frontier.EligibleReviews) == 0 {
		return contract.ReasonSerialFrontier,
			fmt.Sprintf("all %d active tasks are serial with no safe split, independent review, or bounded experiment; adding another member would not advance the goal", demand.Workforce.Active)
	}
	if disps.Resources.Status == contract.DispositionBlocked {
		return disps.Resources.Reason, disps.Resources.Summary
	}
	if disps.Workforce.Status == contract.DispositionBlocked {
		return disps.Workforce.Reason, disps.Workforce.Summary
	}
	if disps.Progress.Status == contract.DispositionUnknown {
		return disps.Progress.Reason, disps.Progress.Summary
	}
	if demand.Frontier.PendingLaunches > 0 {
		return contract.ReasonNoChange,
			fmt.Sprintf("%d pending launches already cover eligible frontier openings; zero duplicate starts emitted", demand.Frontier.PendingLaunches)
	}
	if len(demand.Frontier.BlockedTasks) > 0 && len(demand.Frontier.ReadyTasks) == 0 && len(demand.Frontier.EligibleReviews) == 0 {
		return demand.Frontier.BlockedTasks[0].Reason,
			fmt.Sprintf("no runnable ready tasks or reviews; %d tasks blocked (%s)", len(demand.Frontier.BlockedTasks), wtFormatBlockerSummary(demand.Frontier.BlockedTasks))
	}
	if disps.Workforce.Reason == contract.ReasonNoReadyWork {
		return contract.ReasonNoReadyWork, "no unassigned ready tasks, eligible reviews, or target adjustments required"
	}
	_ = pack
	return contract.ReasonNoChange, "observed no-change: current workforce, graph, and capacity allocation already aligned"
}

func wtBuildUnusedSlotsExplanation(demand WTDemandInput, pack collective.PackingResult, plannedNew int) string {
	openings := pack.EffectiveOpenings
	unused := openings - plannedNew
	if unused <= 0 {
		return ""
	}
	if demand.Frontier.SerialFrontier && len(demand.Frontier.ReadyTasks) == 0 && len(demand.Frontier.EligibleReviews) == 0 {
		return fmt.Sprintf("%d member openings intentionally unused on serial frontier", unused)
	}
	if pack.TotalDeferred() > 0 && pack.LimitingDimension != "" {
		return fmt.Sprintf("%d of %d member openings held back because %s fits only %d new profiles; reconsider on capacity release without waiting for a turn",
			unused, openings, pack.LimitingDimension, plannedNew)
	}
	base := fmt.Sprintf("%d additional openings remain idle because only %d independent tasks and %d eligible reviews are ready",
		unused, len(demand.Frontier.ReadyTasks), len(demand.Frontier.EligibleReviews))
	if len(demand.Frontier.BlockedTasks) > 0 {
		base += "; " + wtFormatBlockerSummary(demand.Frontier.BlockedTasks)
	}
	if len(base) > 500 {
		base = base[:500]
	}
	return base
}

func wtFormatBlockerSummary(blocked []contract.BlockedTaskView) string {
	counts := make(map[contract.ReasonCode]int)
	for _, b := range blocked {
		counts[b.Reason]++
	}
	reasons := make([]contract.ReasonCode, 0, len(counts))
	for r := range counts {
		reasons = append(reasons, r)
	}
	slices.Sort(reasons)
	parts := make([]string, 0, len(reasons))
	for _, r := range reasons {
		parts = append(parts, fmt.Sprintf("%d %s", counts[r], r))
	}
	return strings.Join(parts, ", ")
}

func wtTotalPlannedStarts(actions []contract.Action) int {
	expandDelta := 0
	workerDelta := 0
	verifyCount := 0
	wakeCount := 0
	hasExpand := false
	for _, a := range actions {
		switch a.Kind {
		case contract.ActionExpand:
			hasExpand = true
			workerDelta += a.Params.ReuseIdleCount + a.Params.SpawnBatchCount
			if a.Params.DeltaSlots > 0 {
				expandDelta += a.Params.DeltaSlots
			} else {
				expandDelta += a.Params.ReuseIdleCount + a.Params.SpawnBatchCount
			}
		case contract.ActionStartVerification:
			verifyCount += a.Params.SpawnBatchCount + a.Params.ReuseIdleCount
		case contract.ActionWakeMember, contract.ActionAssignMember:
			wakeCount += a.Params.ReuseIdleCount
		}
	}
	if hasExpand {
		return max(expandDelta, workerDelta+verifyCount)
	}
	return wakeCount + verifyCount
}
