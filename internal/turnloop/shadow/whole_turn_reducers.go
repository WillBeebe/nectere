package shadow

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow/internal/shadowf5"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow/internal/wholeturnf5"
)

var wtCachedVocabDigest = sync.OnceValue(contract.VocabularyDigest)

func wtValueOutput(schema string, payload any) (kernel.ReducerOutput, error) {
	raw, err := encodeCanonical(payload)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}
	return kernel.ReducerOutput{
		Outcome: kernel.OutcomeValue,
		Reason:  "ok",
		Value:   kernel.NewDataValue(schema, raw),
	}, nil
}

func wtNowUTC(demand WTDemandInput, clk WTClockInput) time.Time {
	if clk.HasClock && !clk.EvaluatedAt.IsZero() {
		return clk.EvaluatedAt
	}
	return demand.ObservedAt
}

func wtWithinScope(auth WTAuthorityInput) bool {
	if !auth.WithinScopeSpecified {
		return true
	}
	return auth.WithinScope
}

func wtEventHasVerifiedProgress(ev *contract.TurnEvent) bool {
	if ev == nil {
		return false
	}
	if ev.Progress.HasVerifiedProgress() {
		return true
	}
	return ev.Cogito != nil && ev.Cogito.Progress.HasVerifiedProgress()
}

func wtIsContractionRequested(demand WTDemandInput, effectiveOpenings int) bool {
	pending := max(demand.Workforce.Starting, demand.Frontier.PendingLaunches)
	occupied := demand.Workforce.Active + pending
	return demand.Workforce.Desired < occupied &&
		(demand.Workforce.Desired > 0 || (effectiveOpenings == 0 && len(demand.Frontier.ReadyTasks) == 0 && len(demand.Frontier.EligibleReviews) == 0))
}

func wtHashCanonical(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func wtNonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) != "" {
		return v
	}
	return fallback
}

// Stage 1 (Read): validate snapshot & policy pins, resolve effective policy
// version, check advisory Memoria pin, and preserve early coalescing eligibility.
func reduceWTReadContext(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var (
		demand     WTDemandInput
		resources  WTResourcesInput
		quota      WTQuotaInput
		auth       WTAuthorityInput
		advice     WTAdviceInput
		priorCtx   WTPriorContextInput
		priorCache WTPriorCacheInput
		cfg        WTEvalConfigInput
		clk        WTClockInput
	)
	for _, pair := range []struct {
		name string
		dst  any
	}{
		{"demand", &demand},
		{"resources", &resources},
		{"quota", &quota},
		{"authority", &auth},
		{"advice", &advice},
		{"prior_context", &priorCtx},
		{"prior_cache", &priorCache},
		{"eval_config", &cfg},
		{"clock", &clk},
	} {
		if err := findNamedPort(inputs, pair.name, pair.dst); err != nil {
			return kernel.ReducerOutput{}, err
		}
	}

	snap := rebuildWholeTurnSnapshot(demand, resources, quota, advice)
	snapValid := snap.Validate() == nil
	computedDigest := ""
	digestMatches := false
	if snapValid {
		if d, err := snap.CanonicalDigest(); err == nil {
			computedDigest = d
			digestMatches = demand.SnapshotDigest != "" && d == demand.SnapshotDigest
		}
	}

	policyPinMatches := cfg.ExpectedPolicyPin == WholeTurnPolicyPin()
	collectivePinMatches := cfg.ExpectedCollectiveSHA == collective.PolicySourceSHA256()

	gate, err := wholeturnf5.TryCheckPinAndCoalesce(
		snapValid,
		digestMatches,
		policyPinMatches,
		collectivePinMatches,
		cfg.DisableCoalescing,
		priorCtx.IndexAttached,
		advice.HasInferenceAdvice && advice.Advice != nil,
		advice.Fallback,
	)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}

	policyVer := cfg.PolicyVersion
	if advice.HasInferenceAdvice && advice.Advice != nil && advice.PolicyVersionOverride != "" {
		policyVer = advice.PolicyVersionOverride
	}
	nowUTC := wtNowUTC(demand, clk)
	memAbstained, memReason := advice.MemoryPin.ShouldAbstain(nowUTC)

	out := WTReadContextView{
		FormatVersion:          WholeTurnFormatVersion,
		OK:                     gate.Ok,
		DenyReason:             gate.DenyReason,
		EffectivePolicyVersion: policyVer,
		SnapDigest:             computedDigest,
		SnapTag:                sanitizeSnapToken(demand.SnapshotID),
		MemoryAbstained:        memAbstained,
		MemoryAbstainReason:    memReason,
		CoalesceEligible:       gate.CoalesceEligible,
		StoreBatchEligible:     gate.StoreBatchEligible,
		StoreDimsEligible:      gate.StoreDimsEligible,
	}

	if gate.Ok && gate.CoalesceEligible {
		for _, entry := range priorCache.Batches {
			if entry.PolicyVersion == policyVer &&
				entry.ActorRole == auth.ActorRole &&
				entry.SnapshotDigest == computedDigest &&
				entry.IndexEpoch == priorCtx.IndexEpoch {
				cp := collective.CloneDecisionBatch(entry.Batch)
				cp.EvaluatedAt = nowUTC
				cp.EvaluationLatency = 0
				out.CoalescedHit = true
				out.CoalescedBatch = &cp
				break
			}
		}
	}
	return wtValueOutput(WTSchemaReadContextViewV1, out)
}

// Stage 1 (Read): pure frontier packing over demand and pool resources.
func reduceWTPacking(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var demand WTDemandInput
	var resources WTResourcesInput
	if err := findNamedPort(inputs, "demand", &demand); err != nil {
		return kernel.ReducerOutput{}, err
	}
	if err := findNamedPort(inputs, "resources", &resources); err != nil {
		return kernel.ReducerOutput{}, err
	}
	snap := rebuildWholeTurnSnapshot(demand, resources, WTQuotaInput{}, WTAdviceInput{})
	pack := collective.PackFrontier(snap)
	contracting := wtIsContractionRequested(demand, pack.EffectiveOpenings)
	pending := max(demand.Workforce.Starting, demand.Frontier.PendingLaunches)
	occupied := demand.Workforce.Active + pending
	out := WTPackingView{
		FormatVersion: WholeTurnFormatVersion,
		Packing:       pack,
		Contracting:   contracting,
		Pending:       pending,
		Occupied:      occupied,
		HasDemand:     !contracting && pack.EligibleDemandCount > 0,
	}
	return wtValueOutput(WTSchemaPackingViewV1, out)
}

func wtWillProposeSpeculativeOrSettlement(
	demand WTDemandInput,
	resources WTResourcesInput,
	gc WTGraphCandidatesInput,
	hasVerified bool,
) bool {
	noReady := len(demand.Frontier.ReadyTasks) == 0
	noReviews := len(demand.Frontier.EligibleReviews) == 0
	noBlocked := len(demand.Frontier.BlockedTasks) == 0
	noActive := len(demand.Frontier.ActiveLeases) == 0 && demand.Workforce.Active == 0 &&
		demand.Workforce.Starting == 0 && demand.Workforce.Draining == 0 && demand.Frontier.PendingLaunches == 0
	if noReady && noReviews && noBlocked && noActive {
		return true
	}
	if resources.Pool.Contention.CoalescableWorkHint {
		return true
	}
	if !hasVerified {
		hasSplits := gc.HasCandidateSplits && len(gc.Splits) > 0
		if gc.ProbeHasSplits != nil {
			hasSplits = *gc.ProbeHasSplits
		}
		if hasSplits {
			return true
		}
		hasMerges := gc.HasCandidateMerges && len(gc.Merges) > 0
		if gc.ProbeHasMerges != nil {
			hasMerges = *gc.ProbeHasMerges
		}
		if hasMerges {
			return true
		}
	}
	return false
}

func wtEvaluateProgressWithScope(
	demand WTDemandInput,
	priorCtx WTPriorContextInput,
	stallThreshold int,
	cov contract.ScopedCoverageAssessment,
	proposedSpeculativeOrSettlement bool,
) contract.DimensionDisposition {
	hasVerified := wtEventHasVerifiedProgress(priorCtx.LatestEvent)

	blockerPresent := false
	blockerReason := contract.ReasonOK
	blockerKind := contract.BlockerNone
	var missingFactRef string
	var blockerOverlay *contract.BlockerOverlay

	if priorCtx.LatestEvent != nil && priorCtx.LatestEvent.Cogito != nil {
		c := priorCtx.LatestEvent.Cogito
		if c.HasBlocker() {
			blockerPresent = true
			blockerKind = c.Blocker
			blockerReason = mapPureBlockerToReason(c.Blocker, c.BlockerReason)
			blockerOverlay = c.ToBlockerOverlay(blockerReason, cov.ScopedCoverageGap, cov.EventCoverageKnown)
		}
		if c.MissingFactRef != "" {
			missingFactRef = c.MissingFactRef
		}
	}
	if !blockerPresent && len(demand.Frontier.ActiveLeases) == 0 && len(demand.Frontier.ReadyTasks) == 0 &&
		len(demand.Frontier.EligibleReviews) == 0 && len(demand.Frontier.BlockedTasks) > 0 {
		bt := demand.Frontier.BlockedTasks[0]
		if bt.Blocker.Valid() && bt.Blocker != contract.BlockerNone {
			blockerPresent = true
			blockerKind = bt.Blocker
			blockerReason = mapPureBlockerToReason(bt.Blocker, bt.Reason)
			blockerOverlay = &contract.BlockerOverlay{
				Blocker:            blockerKind,
				Reason:             blockerReason,
				ScopedCoverageGap:  cov.ScopedCoverageGap,
				EventCoverageKnown: cov.EventCoverageKnown,
			}
		}
	}

	failedOrInterrupted := demand.TriggerPhase == contract.PhaseFailed || demand.TriggerPhase == contract.PhaseInterrupted
	stalledChatter := false
	if priorCtx.Present && priorCtx.TurnsSinceProgress >= stallThreshold && !hasVerified {
		stalledChatter = true
	}
	if priorCtx.LatestEvent != nil && !hasVerified && priorCtx.LatestEvent.Progress.Retries >= stallThreshold {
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
				Summary:   fmt.Sprintf("turn %s without verified progress; preserving valid ready work", demand.TriggerPhase),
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
		if demand.TriggerPhase == contract.PhaseStartup || demand.TriggerPhase == contract.PhasePreTurn {
			summary = "planning frontier evaluated with no progress blockers"
		} else if demand.TriggerPhase.IsNonTurnTrigger() {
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

// Stage 2 (Derive): progress disposition with scoped driver coverage.
func reduceWTProgress(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var (
		demand    WTDemandInput
		resources WTResourcesInput
		priorCtx  WTPriorContextInput
		gc        WTGraphCandidatesInput
		cfg       WTEvalConfigInput
	)
	for _, pair := range []struct {
		name string
		dst  any
	}{
		{"demand", &demand},
		{"resources", &resources},
		{"prior_context", &priorCtx},
		{"graph_candidates", &gc},
		{"eval_config", &cfg},
	} {
		if err := findNamedPort(inputs, pair.name, pair.dst); err != nil {
			return kernel.ReducerOutput{}, err
		}
	}
	cov := contract.AssessScopedCoverage(demand.TriggerPhase, priorCtx.LatestEvent, demand.DriverCoverage)
	hasVerified := wtEventHasVerifiedProgress(priorCtx.LatestEvent)
	proposedSpecOrSettle := false
	if cov.ScopedCoverageGap || cov.GlobalCoverageGap {
		proposedSpecOrSettle = wtWillProposeSpeculativeOrSettlement(demand, resources, gc, hasVerified)
	}
	disp := wtEvaluateProgressWithScope(demand, priorCtx, cfg.StallTurnThreshold, cov, proposedSpecOrSettle)
	return wtValueOutput(WTSchemaProgressViewV1, WTProgressView{
		FormatVersion: WholeTurnFormatVersion,
		Disposition:   disp,
	})
}

// Stage 2 (Derive): quota classification and resource disposition reusing
// shadowf5 and collective Fari-compiled policy functions.
func reduceWTQuotaResources(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
	var (
		demand    WTDemandInput
		resources WTResourcesInput
		quota     WTQuotaInput
		packView  WTPackingView
	)
	for _, pair := range []struct {
		name string
		dst  any
	}{
		{"demand", &demand},
		{"resources", &resources},
		{"quota", &quota},
		{"packing", &packView},
	} {
		if err := findNamedPort(inputs, pair.name, pair.dst); err != nil {
			return kernel.ReducerOutput{}, err
		}
	}
	_ = demand
	hasHelpers := len(quota.Quota.AvailableHelpers) > 0
	qState, err := shadowf5.TryClassifyQuotaState(
		quota.Configured,
		int64(quota.Quota.BudgetRemainingPct),
		int64(quota.Quota.QuotaRemainingPct),
		int64(quota.BudgetTightPct),
		int64(quota.QuotaTightPct),
		hasHelpers,
		packView.Contracting,
		packView.HasDemand,
		packView.Packing.PoolBlocked,
	)
	if err != nil {
		return kernel.ReducerOutput{}, err
	}

	pack := packView.Packing
	resHasDemand := !packView.Contracting && pack.EligibleDemandCount > 0 && pack.EffectiveOpenings > 0
	fitZero := pack.TotalFitting() == 0
	partialFit := pack.TotalFitting() > 0 && pack.TotalDeferred() > 0 && pack.LimitingDimension != ""

	fariRes, _ := collective.CollectivePolicyResourceDisposition(collective.CollectivePolicyResourceDispositionInput{
		Cordoned:          resources.Pool.Cordoned,
		PauseStarts:       resources.Pool.Pressure.PauseStarts,
		BudgetExhausted:   qState.BudgetExhausted && !hasHelpers,
		QuotaExhausted:    qState.QuotaExhausted && !hasHelpers,
		ImpossibleProfile: pack.HasImpossibleProfiles,
		HasDemand:         resHasDemand,
		FitCountZero:      fitZero,
		PartialFit:        partialFit,
	})
	m := collective.AppResourceDispMeta(
		clampUTF8(fariRes.Value, 32),
		clampUTF8(string(resources.Pool.CordonReason), 64),
		resources.Pool.CordonReason.Valid(),
		clampUTF8(pack.LimitingDimension, 128),
		clampUTF8(string(pack.LimitingReason), 64),
		pack.LimitingReason.Valid(),
	)
	summary := m.F3
	switch summary {
	case "__fmt_impossible":
		summary = fmt.Sprintf("%d profile(s) exceed pool envelope", len(pack.ImpossibleProfiles))
	case "__fmt_capacity":
		summary = fmt.Sprintf("zero ready profiles fit free pool capacity (%s binding); reconsider on release", m.F2)
	case "__fmt_partial":
		summary = fmt.Sprintf("%s fits %d profiles; %d deferred until capacity release", m.F2, pack.TotalFitting(), pack.TotalDeferred())
	case "__fmt_act_fit":
		summary = fmt.Sprintf("all %d selected profiles fit in local pool", pack.TotalFitting())
	}
	resDisp := contract.DimensionDisposition{
		Dimension:         contract.DimResources,
		Status:            contract.DispositionStatus(m.F0),
		Reason:            contract.ReasonCode(m.F1),
		LimitingDimension: m.F2,
		Summary:           summary,
	}
	return wtValueOutput(WTSchemaQuotaResViewV1, WTQuotaResourcesView{
		FormatVersion:     WholeTurnFormatVersion,
		PoolRev:           resources.PoolRev,
		QuotaConfigured:   quota.Configured,
		BudgetExhausted:   qState.BudgetExhausted,
		QuotaExhausted:    qState.QuotaExhausted,
		BudgetTight:       qState.BudgetTight,
		QuotaTight:        qState.QuotaTight,
		HasHelpers:        hasHelpers,
		WithinBudget:      qState.WithinBudget,
		PoolBlocked:       qState.PoolBlocked,
		ResourceDisp:      resDisp,
		ResLimitingDim:    m.F2,
		ResLimitingReason: contract.ReasonCode(m.F1),
	})
}
