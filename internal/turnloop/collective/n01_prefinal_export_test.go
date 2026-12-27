package collective

import (
	"context"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// PreFinalVerificationForTest holds the raw verification disposition and raw
// action list captured at deterministic.go:215 immediately after
// integrateWorkforcePlan or planWorkforceBuiltin, prior to downstream
// dimensions, oscillation damping, finalizeActions, and applyDimensionReuse.
type PreFinalVerificationForTest struct {
	Verification contract.DimensionDisposition
	Actions      []contract.Action
	WithinBudget bool
}

// EvaluatePreFinalVerificationForTest invokes the exact unexported
// integrateWorkforcePlan / planWorkforceBuiltin path from deterministic.go:168-215
// as a strictly test-only oracle bridge (zero production changes).
func (e *DeterministicEvaluator) EvaluatePreFinalVerificationForTest(
	ctx context.Context,
	snap contract.DecisionSnapshot,
	advice *InferenceAdvice,
) (PreFinalVerificationForTest, error) {
	if err := ctx.Err(); err != nil {
		return PreFinalVerificationForTest{}, err
	}
	if err := snap.Validate(); err != nil {
		return PreFinalVerificationForTest{}, err
	}
	pack := PackFrontier(snap)
	snapTag := sanitizeToken(snap.SnapshotID)

	quotaConfigured := snap.QuotaRev > 0 || snap.Quota.QuotaRev > 0 ||
		snap.Quota.BudgetRemainingPct > 0 || snap.Quota.QuotaRemainingPct > 0
	budgetExhausted := quotaConfigured && snap.Quota.BudgetRemainingPct == 0
	quotaExhausted := quotaConfigured && snap.Quota.QuotaRemainingPct == 0
	hasHelpers := len(snap.Quota.AvailableHelpers) > 0
	withinBudget := !budgetExhausted && !quotaExhausted

	contracting := isContractionRequested(snap, pack.EffectiveOpenings)
	hasDemand := !contracting && pack.EligibleDemandCount > 0
	poolBlocked := pack.PoolBlocked || ((budgetExhausted || quotaExhausted) && !hasHelpers && hasDemand)
	_, resLimitingDim, resLimitingReason := e.evaluateResources(snap, pack, budgetExhausted, quotaExhausted, hasHelpers, contracting)

	var (
		verifyDisp contract.DimensionDisposition
		actions    []contract.Action
	)
	if e.cfg.WorkforceArbitrator != nil {
		plan, arbErr := e.cfg.WorkforceArbitrator.PlanWorkforce(snap, e.cfg.ContentionPolicy)
		if arbErr == nil {
			_, _, _, verifyDisp, _, _, actions =
				e.integrateWorkforcePlan(snap, pack, plan, poolBlocked, resLimitingDim, resLimitingReason, snapTag)
		} else {
			_, _, _, verifyDisp, _, _, actions =
				e.planWorkforceBuiltin(snap, pack, poolBlocked, resLimitingDim, resLimitingReason, snapTag, advice)
		}
	} else {
		_, _, _, verifyDisp, _, _, actions =
			e.planWorkforceBuiltin(snap, pack, poolBlocked, resLimitingDim, resLimitingReason, snapTag, advice)
	}
	return PreFinalVerificationForTest{
		Verification: verifyDisp,
		Actions:      actions,
		WithinBudget: withinBudget,
	}, nil
}
