package collective

import (
	"context"
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// FixedPlanEvaluator implements the Revision 5 §8.5 fixed-plan baseline:
// it never expands worker count or splits tasks, only waking already-parked
// members when ready tasks fit, while still returning all eight validated
// dispositions so replay comparisons quantify elastic gains honestly.
type FixedPlanEvaluator struct {
	det *DeterministicEvaluator
}

// NewFixedPlanEvaluator creates a fixed-plan baseline evaluator.
func NewFixedPlanEvaluator(cfg Config) *FixedPlanEvaluator {
	cfg = normalizeConfig(cfg, DefaultFixedPlanPolicyVersion)
	return &FixedPlanEvaluator{det: NewDeterministicEvaluator(cfg)}
}

// PolicyVersion returns the baseline policy identifier.
func (f *FixedPlanEvaluator) PolicyVersion() string {
	return f.det.cfg.PolicyVersion
}

// Evaluate runs all eight checks under fixed-plan rules (zero elastic spawns).
func (f *FixedPlanEvaluator) Evaluate(ctx context.Context, snap contract.DecisionSnapshot) (contract.DecisionBatch, error) {
	if err := ctx.Err(); err != nil {
		return contract.DecisionBatch{}, err
	}
	start := time.Now()
	if err := snap.Validate(); err != nil {
		return contract.DecisionBatch{}, err
	}
	snapDigest, err := snap.CanonicalDigest()
	if err != nil {
		return contract.DecisionBatch{}, err
	}
	nowUTC := snap.ObservedAt
	if f.det.cfg.Clock != nil {
		if clkUTC := f.det.cfg.Clock.NowUTC(); !clkUTC.IsZero() {
			nowUTC = clkUTC
		}
	}

	// Restrict openings strictly to already-parked members (no batch spawns).
	fixedSnap := snap.Clone()
	if fixedSnap.Workforce.AdditionalOpenings > fixedSnap.Workforce.Parked {
		fixedSnap.Workforce.AdditionalOpenings = fixedSnap.Workforce.Parked
	}
	pack := PackFrontier(fixedSnap)
	idxCtx := f.det.cfg.Index.readEvalContext(snap.SwarmID)
	snapTag := sanitizeToken(snap.SnapshotID)

	quotaConfigured := snap.QuotaRev > 0 || snap.Quota.QuotaRev > 0 ||
		snap.Quota.BudgetRemainingPct > 0 || snap.Quota.QuotaRemainingPct > 0
	budgetExhausted := quotaConfigured && snap.Quota.BudgetRemainingPct == 0
	quotaExhausted := quotaConfigured && snap.Quota.QuotaRemainingPct == 0
	hasHelpers := len(snap.Quota.AvailableHelpers) > 0

	progressDisp := f.det.evaluateProgress(snap, idxCtx)
	resDisp, limDim, limReason := f.det.evaluateResources(fixedSnap, pack, budgetExhausted, quotaExhausted, hasHelpers, false)
	poolBlocked := pack.PoolBlocked || ((budgetExhausted || quotaExhausted) && !hasHelpers && pack.EligibleDemandCount > 0)

	var actions []contract.Action
	wakeCount := 0
	if !poolBlocked && len(pack.FittingTasks) > 0 && snap.Workforce.Parked > 0 {
		wakeCount = min(snap.Workforce.Parked, len(pack.FittingTasks))
		taskNames := make([]string, wakeCount)
		for i := 0; i < wakeCount; i++ {
			taskNames[i] = pack.FittingTasks[i].TaskName
		}
		actions = append(actions, contract.Action{
			ActionID:      "fixed-wake-" + snapTag,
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
				AssignTaskNames: taskNames,
			},
		})
	}

	targetActive := snap.Workforce.Active + wakeCount
	wfDisp := contract.DimensionDisposition{
		Dimension: contract.DimWorkforce,
		Status:    contract.DispositionKeep,
		Reason:    contract.ReasonNoChange,
		Summary:   fmt.Sprintf("fixed-plan baseline holds target at %d (no elastic spawn)", targetActive),
	}
	if wakeCount > 0 {
		wfDisp.Status = contract.DispositionAct
		wfDisp.Reason = contract.ReasonOK
		wfDisp.Summary = fmt.Sprintf("fixed-plan baseline wakes %d parked member(s) without spawning", wakeCount)
	} else if snap.Frontier.SerialFrontier && len(snap.Frontier.ReadyTasks) == 0 && len(snap.Frontier.EligibleReviews) == 0 {
		wfDisp.Reason = contract.ReasonSerialFrontier
	}

	verifyDisp := contract.DimensionDisposition{
		Dimension: contract.DimVerification,
		Status:    contract.DispositionKeep,
		Reason:    contract.ReasonNoChange,
		Summary:   "fixed-plan baseline leaves elastic reviewer expansion disabled",
	}
	if len(snap.Frontier.EligibleReviews) > 0 && poolBlocked {
		verifyDisp.Status = contract.DispositionBlocked
		verifyDisp.Reason = limReason
		verifyDisp.LimitingDimension = limDim
	}

	disps := contract.EightDispositions{
		Workforce: wfDisp,
		Graph: contract.DimensionDisposition{
			Dimension: contract.DimGraph,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "fixed-plan baseline keeps initial graph unchanged",
		},
		Progress:  progressDisp,
		Resources: resDisp,
		Models: contract.DimensionDisposition{
			Dimension: contract.DimModels,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "fixed-plan baseline preserves existing model routing",
		},
		Verification: verifyDisp,
		Cooperation: contract.DimensionDisposition{
			Dimension: contract.DimCooperation,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "fixed-plan baseline performs no voluntary yield",
		},
		Completion: contract.DimensionDisposition{
			Dimension: contract.DimCompletion,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "goal work in progress under fixed plan",
		},
	}

	actions = f.det.finalizeActions(snap, actions, !budgetExhausted && !quotaExhausted, false)
	batch := contract.DecisionBatch{
		SchemaVersion:        contract.SchemaVersion,
		VocabularyVersion:    contract.VocabularyVersion,
		VocabularyDigest:     cachedVocabDigest(),
		DecisionID:           makeDecisionID(f.det.cfg.PolicyVersion, snap.SnapshotID, snap.TriggerEventID),
		SnapshotID:           snap.SnapshotID,
		SnapshotDigest:       snapDigest,
		TriggerEventID:       snap.TriggerEventID,
		SwarmID:              snap.SwarmID,
		PolicyVersion:        f.det.cfg.PolicyVersion,
		Dispositions:         disps,
		TargetActive:         targetActive,
		ExpectedWorkforceRev: snap.WorkforceRev,
		ExpectedDemandRev:    snap.DemandRev,
		ExpectedPlanHead:     snap.PlanHead,
		Actions:              actions,
		EvaluatedAt:          nowUTC,
		EvaluationLatency:    time.Since(start),
	}
	if len(batch.Actions) == 0 {
		batch.NoChangeReason = contract.ReasonNoChange
		if snap.Frontier.SerialFrontier && len(snap.Frontier.ReadyTasks) == 0 && len(snap.Frontier.EligibleReviews) == 0 {
			batch.NoChangeReason = contract.ReasonSerialFrontier
		}
		batch.NoChangeExplanation = "fixed-plan baseline maintains current staffing without elastic spawning"
	}
	unused := snap.Workforce.AdditionalOpenings - wakeCount
	if unused > 0 {
		batch.UnusedSlotsExplanation = fmt.Sprintf("%d additional openings unused under fixed-plan baseline", unused)
	}
	if err := batch.Validate(); err != nil {
		return contract.DecisionBatch{}, err
	}
	return batch, nil
}
