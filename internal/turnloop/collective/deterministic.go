package collective

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

var cachedVocabDigest = sync.OnceValue(contract.VocabularyDigest)

const (
	// DefaultDeterministicPolicyVersion matches Package B's canonical golden
	// fixtures ("deterministic-elastic/v1").
	DefaultDeterministicPolicyVersion = "deterministic-elastic/v1"

	// DefaultFixedPlanPolicyVersion identifies the Revision 5 §8.5 fixed-plan
	// control baseline used for A/B replay comparisons.
	DefaultFixedPlanPolicyVersion = "fixed-plan/v1"

	// DefaultCogitamusPolicyVersion identifies the native bounded Cogitamus
	// collective evaluator.
	DefaultCogitamusPolicyVersion = "cogitamus-collective/v1"

	defaultBudgetTightPct     = 20
	defaultQuotaTightPct      = 20
	defaultStarvationWait     = 60 * time.Second
	defaultStallTurnThreshold = 3
)

// Config configures DeterministicEvaluator, FixedPlanEvaluator, and
// CogitamusEvaluator. All optional dependencies use frozen Package B contract
// interfaces so Package I can wire E (WorkforceArbitrator) and D-graph
// (GraphMutationValidator) without circular imports.
type Config struct {
	ActorRole               contract.MemberRole
	Clock                   contract.Clock
	PolicyVersion           string
	ContentionPolicy        contract.ContentionPolicy
	WorkforceArbitrator     contract.WorkforceArbitrator
	GraphValidator          contract.GraphMutationValidator
	Index                   *FrontierIndex
	DisableCoalescing       bool
	DisableDamping          bool
	BudgetTightPct          int
	QuotaTightPct           int
	StarvationWaitThreshold time.Duration
	StallTurnThreshold      int
	CandidateSplits         func(contract.DecisionSnapshot) []contract.SplitSpec
	CandidateMerges         func(contract.DecisionSnapshot) []contract.MergeSpec
}

func normalizeConfig(cfg Config, defaultPolicy string) Config {
	if !cfg.ActorRole.Valid() {
		cfg.ActorRole = contract.RoleCoordinator
	}
	if strings.TrimSpace(cfg.PolicyVersion) == "" {
		cfg.PolicyVersion = defaultPolicy
	}
	if err := cfg.ContentionPolicy.Validate(); err != nil {
		cfg.ContentionPolicy = contract.DefaultContentionPolicy()
	}
	if cfg.BudgetTightPct <= 0 {
		cfg.BudgetTightPct = defaultBudgetTightPct
	}
	if cfg.QuotaTightPct <= 0 {
		cfg.QuotaTightPct = defaultQuotaTightPct
	}
	if cfg.StarvationWaitThreshold <= 0 {
		cfg.StarvationWaitThreshold = defaultStarvationWait
	}
	if cfg.StallTurnThreshold <= 0 {
		cfg.StallTurnThreshold = defaultStallTurnThreshold
	}
	return cfg
}

// PolicySourceSHA256 returns the exact SHA-256 digest of collective/policy.fari
// compiled into policy_gen.go.
func PolicySourceSHA256() string {
	return (CollectivePolicyWorkforceModeResult{}).SourceSHA256()
}

// DeterministicEvaluator implements contract.NativeLoopEvaluator using pure
// in-process Go + compiled Fari 2 policy rules (CollectivePolicy*). It makes
// zero external provider calls and serves both as the Revision 5 §2/§8.5
// deterministic elastic control and as CogitamusEvaluator's automatic degraded
// fallback.
type DeterministicEvaluator struct {
	cfg Config
}

// NewDeterministicEvaluator constructs a deterministic Go/Fari collective evaluator.
func NewDeterministicEvaluator(cfg Config) *DeterministicEvaluator {
	return &DeterministicEvaluator{
		cfg: normalizeConfig(cfg, DefaultDeterministicPolicyVersion),
	}
}

// PolicyVersion returns the immutable policy identifier for this evaluator.
func (e *DeterministicEvaluator) PolicyVersion() string {
	return e.cfg.PolicyVersion
}

// Settings returns a copy of the normalized evaluator configuration.
func (e *DeterministicEvaluator) Settings() Config {
	return e.cfg
}

// Evaluate evaluates all eight Revision 5 dimensions on snap and returns a
// validated, compatibility-checked, deterministically sorted DecisionBatch.
func (e *DeterministicEvaluator) Evaluate(ctx context.Context, snap contract.DecisionSnapshot) (contract.DecisionBatch, error) {
	return e.evaluate(ctx, snap, nil, nil, false, "", nil)
}

// EvaluateWithTrace behaves identically to Evaluate while recording deep-cloned
// outputs of optional host callbacks (WorkforceArbitrator, CandidateSplits,
// CandidateMerges, and GraphMutationValidator) invoked during the pass so a
// read-only shadow runner can observe them without making extra callback calls.
func (e *DeterministicEvaluator) EvaluateWithTrace(ctx context.Context, snap contract.DecisionSnapshot) (contract.DecisionBatch, EvaluationTrace, error) {
	var trace EvaluationTrace
	batch, err := e.evaluate(ctx, snap, nil, nil, false, "", &trace)
	return batch, trace, err
}

// evaluate is shared by DeterministicEvaluator and CogitamusEvaluator (with
// optional precomputed packing, bounded local advice, or degraded-fallback flags).
func (e *DeterministicEvaluator) evaluate(
	ctx context.Context,
	snap contract.DecisionSnapshot,
	precomputedPack *PackingResult,
	advice *InferenceAdvice,
	fallback bool,
	fallbackReason contract.ReasonCode,
	trace *EvaluationTrace,
) (contract.DecisionBatch, error) {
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
	if e.cfg.Clock != nil {
		if clkUTC := e.cfg.Clock.NowUTC(); !clkUTC.IsZero() {
			nowUTC = clkUTC
		}
	}

	// Memoria is strictly advisory and fail-closed on missing/stale/untrusted/tied pins.
	_, _ = snap.MemoryPin.ShouldAbstain(nowUTC)

	idxCtx := e.cfg.Index.readEvalContext(snap.SwarmID)
	policyVer := e.cfg.PolicyVersion
	if advice != nil && advice.PolicyVersionOverride != "" {
		policyVer = advice.PolicyVersionOverride
	}

	// Snapshot coalescing: identical snapshots at the same index epoch reuse the
	// validated decision keyed by snap.CanonicalDigest() (Revision 5 §5:247,
	// contract.DecisionSnapshot.CanonicalDigest) without re-running packing or
	// policy checks.
	if !e.cfg.DisableCoalescing && e.cfg.Index != nil && advice == nil && !fallback {
		if cached, ok := e.cfg.Index.lookupCachedBatch(snap.SwarmID, policyVer, e.cfg.ActorRole, snapDigest, idxCtx.indexEpoch); ok {
			cached.EvaluatedAt = nowUTC
			cached.EvaluationLatency = time.Since(start)
			if trace != nil {
				trace.CoalescedHit = true
			}
			return cached, nil
		}
	}

	var pack PackingResult
	if precomputedPack != nil {
		pack = *precomputedPack
	} else {
		pack = PackFrontier(snap)
	}
	snapTag := sanitizeToken(snap.SnapshotID)

	// Quota/budget accounting distinguishes explicitly configured 0% exhaustion
	// (QuotaRev > 0) from an unconfigured zero-value QuotaSnapshot.
	quotaConfigured := snap.QuotaRev > 0 || snap.Quota.QuotaRev > 0 ||
		snap.Quota.BudgetRemainingPct > 0 || snap.Quota.QuotaRemainingPct > 0
	budgetExhausted := quotaConfigured && snap.Quota.BudgetRemainingPct == 0
	quotaExhausted := quotaConfigured && snap.Quota.QuotaRemainingPct == 0
	budgetTight := quotaConfigured && snap.Quota.BudgetRemainingPct > 0 && snap.Quota.BudgetRemainingPct <= e.cfg.BudgetTightPct
	quotaTight := quotaConfigured && snap.Quota.QuotaRemainingPct > 0 && snap.Quota.QuotaRemainingPct <= e.cfg.QuotaTightPct
	hasHelpers := len(snap.Quota.AvailableHelpers) > 0
	withinBudget := !budgetExhausted && !quotaExhausted

	// Evaluate all eight dimensions in dependency-safe order.
	progressDisp := e.evaluateProgressWithTrace(snap, idxCtx, trace)

	contracting := isContractionRequested(snap, pack.EffectiveOpenings)
	hasDemand := !contracting && pack.EligibleDemandCount > 0
	poolBlocked := pack.PoolBlocked || ((budgetExhausted || quotaExhausted) && !hasHelpers && hasDemand)
	resDisp, resLimitingDim, resLimitingReason := e.evaluateResources(snap, pack, budgetExhausted, quotaExhausted, hasHelpers, contracting)

	var actions []contract.Action
	var workforceDisp contract.DimensionDisposition
	var verifyDisp contract.DimensionDisposition
	var targetActive int
	var unusedExplanation string
	var direction string
	var expandingWorkers bool

	if e.cfg.WorkforceArbitrator != nil {
		plan, arbErr := e.cfg.WorkforceArbitrator.PlanWorkforce(snap, e.cfg.ContentionPolicy)
		if trace != nil {
			trace.ArbitratorCalled = true
			if arbErr != nil {
				trace.ArbitratorErrored = true
			} else {
				trace.ArbitratorPlan = cloneWorkforcePlan(plan)
			}
		}
		if arbErr == nil {
			targetActive, unusedExplanation, workforceDisp, verifyDisp, direction, expandingWorkers, actions =
				e.integrateWorkforcePlan(snap, pack, plan, poolBlocked, resLimitingDim, resLimitingReason, snapTag)
		} else {
			targetActive, unusedExplanation, workforceDisp, verifyDisp, direction, expandingWorkers, actions =
				e.planWorkforceBuiltin(snap, pack, poolBlocked, resLimitingDim, resLimitingReason, snapTag, advice)
		}
	} else {
		targetActive, unusedExplanation, workforceDisp, verifyDisp, direction, expandingWorkers, actions =
			e.planWorkforceBuiltin(snap, pack, poolBlocked, resLimitingDim, resLimitingReason, snapTag, advice)
	}

	modelDisp, modelActions := e.evaluateModels(snap, idxCtx, budgetExhausted, quotaExhausted, budgetTight, quotaTight, hasHelpers, snapTag, advice)
	actions = append(actions, modelActions...)

	coopDisp, coopActions, coopYielded := e.evaluateCooperation(snap, idxCtx, pack, expandingWorkers, fallback, progressDisp.Status == contract.DispositionUnknown, snapTag, advice)
	actions = append(actions, coopActions...)
	if coopYielded && direction == "" {
		direction = "yield"
	}

	hasUnknownPreGraph := progressDisp.Status == contract.DispositionUnknown ||
		workforceDisp.Status == contract.DispositionUnknown ||
		resDisp.Status == contract.DispositionUnknown ||
		modelDisp.Status == contract.DispositionUnknown ||
		verifyDisp.Status == contract.DispositionUnknown ||
		coopDisp.Status == contract.DispositionUnknown

	graphDisp, graphActions := e.evaluateGraph(snap, idxCtx, fallback, hasUnknownPreGraph, withinBudget, snapTag, advice, trace)
	actions = append(actions, graphActions...)

	hasUnknown := hasUnknownPreGraph || graphDisp.Status == contract.DispositionUnknown
	completionDisp, completionActions := e.evaluateCompletion(snap, fallback, hasUnknown, snapTag)
	actions = append(actions, completionActions...)

	dispositions := contract.EightDispositions{
		Workforce:    workforceDisp,
		Graph:        graphDisp,
		Progress:     progressDisp,
		Resources:    resDisp,
		Models:       modelDisp,
		Verification: verifyDisp,
		Cooperation:  coopDisp,
		Completion:   completionDisp,
	}

	// Oscillation damping & recursive self-trigger guard (Fari damping_guard).
	matKey := materialStateKey{
		planHead:            snap.PlanHead,
		workforceRev:        snap.WorkforceRev,
		demandRev:           snap.DemandRev,
		poolRev:             snap.PoolRev,
		readyCount:          len(snap.Frontier.ReadyTasks),
		eligibleReviewCount: len(snap.Frontier.EligibleReviews),
		blockedCount:        len(snap.Frontier.BlockedTasks),
		activeLeaseCount:    len(snap.Frontier.ActiveLeases),
		pendingLaunches:     snap.Frontier.PendingLaunches,
	}
	if !e.cfg.DisableDamping && e.cfg.Index != nil && idxCtx.present && direction != "" && idxCtx.lastDirection != "" {
		materialChanged := matKey != idxCtx.lastMaterial
		dampRes, dampErr := CollectivePolicyDampingGuard(CollectivePolicyDampingGuardInput{
			PrevDirection:  idxCtx.lastDirection,
			NextDirection:  direction,
			MaterialChange: materialChanged,
		})
		if dampErr == nil && dampRes.Ruling != "grant" {
			actions = filterOutElasticityActions(actions)
			targetActive = snap.Workforce.Active
			dispositions.Workforce = contract.DimensionDisposition{
				Dimension: contract.DimWorkforce,
				Status:    contract.DispositionKeep,
				Reason:    contract.ReasonNoChange,
				Summary:   "dampened repeated target change under unchanged frontier and capacity",
			}
			direction = ""
		}
	}

	// Guard against speculative/settlement actions emitted by custom arbitrators
	// while any host/scoped coverage gap exists: re-evaluate Progress with
	// proposedSpeculativeOrSettlement=true so HasUnknown() blocks them cleanly.
	if dispositions.Progress.Status != contract.DispositionUnknown && hasSpeculativeOrSettlementAction(actions) {
		cov := contract.AssessScopedCoverage(snap.TriggerPhase, idxCtx.latestEvent, snap.DriverCoverage)
		hasVerified := eventHasVerifiedProgress(idxCtx)
		if (cov.ScopedCoverageGap || cov.GlobalCoverageGap) &&
			(!hasVerified || hasStrictSpeculationOrSettlementAction(actions)) {
			dispositions.Progress = e.evaluateProgressWithScope(snap, idxCtx, cov, true)
		}
	}

	actions = e.finalizeActions(snap, actions, withinBudget, fallback || dispositions.HasUnknown())

	if e.cfg.Index != nil && !fallback {
		dimDigests := computeDimensionDigests(snap, idxCtx, expandingWorkers, e.cfg.ActorRole, fallback)
		dispositions = e.applyDimensionReuse(snap.SwarmID, policyVer, dimDigests, dispositions)
		e.cfg.Index.storeDimensionCache(snap.SwarmID, policyVer, snap.SnapshotID, dimDigests, dispositions)
	}

	batch := contract.DecisionBatch{
		SchemaVersion:          contract.SchemaVersion,
		VocabularyVersion:      contract.VocabularyVersion,
		VocabularyDigest:       cachedVocabDigest(),
		DecisionID:             makeDecisionID(policyVer, snap.SnapshotID, snap.TriggerEventID),
		SnapshotID:             snap.SnapshotID,
		SnapshotDigest:         snapDigest,
		TriggerEventID:         snap.TriggerEventID,
		SwarmID:                snap.SwarmID,
		PolicyVersion:          policyVer,
		Fallback:               fallback,
		FallbackReason:         fallbackReason,
		Dispositions:           dispositions,
		TargetActive:           targetActive,
		ExpectedWorkforceRev:   snap.WorkforceRev,
		ExpectedDemandRev:      snap.DemandRev,
		ExpectedPlanHead:       snap.PlanHead,
		Actions:                actions,
		UnusedSlotsExplanation: unusedExplanation,
		EvaluatedAt:            nowUTC,
		EvaluationLatency:      time.Since(start),
	}

	if len(batch.Actions) == 0 {
		batch.NoChangeReason, batch.NoChangeExplanation = buildNoChangeExplanation(snap, pack, dispositions)
	}
	if batch.UnusedSlotsExplanation == "" {
		if expl := buildUnusedSlotsExplanation(snap, pack, totalPlannedStarts(batch.Actions)); expl != "" {
			batch.UnusedSlotsExplanation = expl
		}
	}

	if err := batch.Validate(); err != nil {
		return contract.DecisionBatch{}, fmt.Errorf("collective evaluator produced invalid batch: %w", err)
	}

	if e.cfg.Index != nil && !e.cfg.DisableCoalescing && advice == nil && !fallback {
		e.cfg.Index.storeCachedBatch(snap.SwarmID, policyVer, e.cfg.ActorRole, snapDigest, idxCtx.indexEpoch, batch)
	}

	return batch, nil
}

func (e *DeterministicEvaluator) finalizeActions(
	snap contract.DecisionSnapshot,
	raw []contract.Action,
	withinBudget bool,
	stripDegraded bool,
) []contract.Action {
	if len(raw) == 0 {
		return nil
	}
	activeLeaseTasks := make(map[string]bool, len(snap.Frontier.ActiveLeases))
	for _, al := range snap.Frontier.ActiveLeases {
		activeLeaseTasks[al.TaskName] = true
	}

	filtered := make([]contract.Action, 0, len(raw))
	seenIDs := make(map[string]struct{}, len(raw))
	for _, a := range raw {
		if _, dup := seenIDs[a.ActionID]; dup {
			continue
		}
		if stripDegraded {
			if a.Params.Speculation != nil || a.Kind == contract.ActionSplitTask ||
				a.Kind == contract.ActionMergeTasks || a.Kind == contract.ActionProposeSettlement {
				continue
			}
		}
		activeRewrite := (a.Kind == contract.ActionSplitTask || a.Kind == contract.ActionMergeTasks) &&
			a.Subject.TaskName != "" && activeLeaseTasks[a.Subject.TaskName]
		mode, err := contract.CheckActionAuthority(a.Kind, e.cfg.ActorRole, withinBudget, true, activeRewrite)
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
		if !depsOK || hasSubjectConflict(accepted, cand) {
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
		return nil
	}
	return sorted
}

func hasSubjectConflict(existing []contract.Action, cand contract.Action) bool {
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

func filterOutElasticityActions(actions []contract.Action) []contract.Action {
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

func (e *DeterministicEvaluator) applyDimensionReuse(
	swarmID, policyVer string,
	digests [8]string,
	disps contract.EightDispositions,
) contract.EightDispositions {
	items := disps.Slice()
	dims := contract.AllDimensions()
	for i, d := range dims {
		if origSnap, cached, ok := e.cfg.Index.lookupDimensionCache(swarmID, policyVer, d, digests[i]); ok {
			if cached.Status == items[i].Status && cached.Reason == items[i].Reason &&
				cached.LimitingDimension == items[i].LimitingDimension &&
				blockerOverlayEqual(cached.BlockerOverlay, items[i].BlockerOverlay) {
				items[i].ReusedFromSnapshotID = origSnap
			}
		}
	}
	return contract.EightDispositions{
		Workforce:    items[0],
		Graph:        items[1],
		Progress:     items[2],
		Resources:    items[3],
		Models:       items[4],
		Verification: items[5],
		Cooperation:  items[6],
		Completion:   items[7],
	}
}

func blockerOverlayEqual(a, b *contract.BlockerOverlay) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func hasSpeculativeOrSettlementAction(actions []contract.Action) bool {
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

func hasStrictSpeculationOrSettlementAction(actions []contract.Action) bool {
	for _, a := range actions {
		if a.Params.Speculation != nil || a.Kind == contract.ActionProposeSettlement {
			return true
		}
	}
	return false
}

func computeDimensionDigests(
	snap contract.DecisionSnapshot,
	idxCtx indexContextSnapshot,
	expandingWorkers bool,
	actorRole contract.MemberRole,
	fallback bool,
) [8]string {
	var out [8]string
	out[0] = hashCanonical(struct {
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
		snap.Workforce, len(snap.Frontier.ReadyTasks), len(snap.Frontier.EligibleReviews),
		len(snap.Frontier.ActiveLeases), snap.Frontier.PendingLaunches, snap.Frontier.SerialFrontier,
		snap.Pool.Free, snap.Pool.Cordoned, snap.Pool.Pressure.PauseStarts,
		snap.WorkforceRev, snap.DemandRev, snap.PoolRev,
	})
	out[1] = hashCanonical(struct {
		Plan    string
		Splits  []contract.SplitCandidateHint
		Blocked []contract.BlockedTaskView
		Serial  bool
		Conf    int
	}{
		snap.PlanHead, snap.Frontier.SplitCandidates, snap.Frontier.BlockedTasks,
		snap.Frontier.SerialFrontier, idxCtx.ownerConflictCount,
	})
	var evRuntime contract.RuntimeKind
	var evRole contract.MemberRole
	var evMissingHook bool
	var evVerified bool
	var evBlocker contract.BlockerKind
	var evBlockerReason contract.ReasonCode
	var evMissingFact string
	if idxCtx.latestEvent != nil {
		evRuntime = idxCtx.latestEvent.Runtime
		evRole = idxCtx.latestEvent.MemberRole
		evMissingHook = idxCtx.latestEvent.MissingHook
		evVerified = idxCtx.latestEvent.Progress.HasVerifiedProgress()
		if idxCtx.latestEvent.Cogito != nil {
			if idxCtx.latestEvent.Cogito.Progress.HasVerifiedProgress() {
				evVerified = true
			}
			evBlocker = idxCtx.latestEvent.Cogito.Blocker
			evBlockerReason = idxCtx.latestEvent.Cogito.BlockerReason
			evMissingFact = idxCtx.latestEvent.Cogito.MissingFactRef
		}
	}
	out[2] = hashCanonical(struct {
		Phase       contract.TurnPhase
		Blocked     []contract.BlockedTaskView
		Active      int
		Cov         []contract.DriverCoverageStatus
		Stall       int
		Missing     uint64
		EvRuntime   contract.RuntimeKind
		EvRole      contract.MemberRole
		EvMissHook  bool
		EvVerified  bool
		EvBlocker   contract.BlockerKind
		EvBReason   contract.ReasonCode
		EvMissFact  string
	}{
		snap.TriggerPhase, snap.Frontier.BlockedTasks, len(snap.Frontier.ActiveLeases),
		snap.DriverCoverage, idxCtx.turnsSinceProgress, idxCtx.missingEvents,
		evRuntime, evRole, evMissingHook, evVerified, evBlocker, evBlockerReason, evMissingFact,
	})
	out[3] = hashCanonical(struct {
		Pool    contract.PoolCapacitySnapshot
		Budget  int
		Quota   int
		Ready   []contract.ReadyTaskView
		Reviews []contract.EligibleReviewView
		Pending int
		Open    int
	}{
		snap.Pool, snap.Quota.BudgetRemainingPct, snap.Quota.QuotaRemainingPct,
		snap.Frontier.ReadyTasks, snap.Frontier.EligibleReviews,
		snap.Frontier.PendingLaunches, snap.Workforce.AdditionalOpenings,
	})
	out[4] = hashCanonical(struct {
		Quota contract.QuotaSnapshot
		Pins  int
	}{
		snap.Quota, countPinnedLeases(snap.Frontier.ActiveLeases),
	})
	out[5] = hashCanonical(struct {
		Reviews []contract.EligibleReviewView
		Open    int
		Pending int
		Free    contract.ResourceVector
		Cord    bool
	}{
		snap.Frontier.EligibleReviews, snap.Workforce.AdditionalOpenings,
		snap.Frontier.PendingLaunches, snap.Pool.Free, snap.Pool.Cordoned,
	})
	out[6] = hashCanonical(struct {
		Cont   contract.DemandPressureSummary
		Yields int
		Expand bool
	}{
		snap.Pool.Contention, countSafeYieldLeases(snap.Frontier.ActiveLeases), expandingWorkers,
	})
	out[7] = hashCanonical(struct {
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
		len(snap.Frontier.ReadyTasks), len(snap.Frontier.EligibleReviews), len(snap.Frontier.BlockedTasks),
		len(snap.Frontier.ActiveLeases) + snap.Workforce.Active, snap.Frontier.PendingLaunches,
		snap.Workforce.Starting, snap.Workforce.Draining, actorRole, fallback,
	})
	return out
}

func countPinnedLeases(leases []contract.ActiveLeaseView) int {
	n := 0
	for _, al := range leases {
		if al.ModelPinned {
			n++
		}
	}
	return n
}

func countSafeYieldLeases(leases []contract.ActiveLeaseView) int {
	n := 0
	for _, al := range leases {
		if al.SafeYieldPoint {
			n++
		}
	}
	return n
}

func buildNoChangeExplanation(snap contract.DecisionSnapshot, pack PackingResult, disps contract.EightDispositions) (contract.ReasonCode, string) {
	if snap.Frontier.SerialFrontier && len(snap.Frontier.ReadyTasks) == 0 && len(snap.Frontier.EligibleReviews) == 0 {
		return contract.ReasonSerialFrontier,
			fmt.Sprintf("all %d active tasks are serial with no safe split, independent review, or bounded experiment; adding another member would not advance the goal", snap.Workforce.Active)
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
	if snap.Frontier.PendingLaunches > 0 {
		return contract.ReasonNoChange,
			fmt.Sprintf("%d pending launches already cover eligible frontier openings; zero duplicate starts emitted", snap.Frontier.PendingLaunches)
	}
	if len(snap.Frontier.BlockedTasks) > 0 && len(snap.Frontier.ReadyTasks) == 0 && len(snap.Frontier.EligibleReviews) == 0 {
		return snap.Frontier.BlockedTasks[0].Reason,
			fmt.Sprintf("no runnable ready tasks or reviews; %d tasks blocked (%s)", len(snap.Frontier.BlockedTasks), formatBlockerSummary(snap.Frontier.BlockedTasks))
	}
	if disps.Workforce.Reason == contract.ReasonNoReadyWork {
		return contract.ReasonNoReadyWork, "no unassigned ready tasks, eligible reviews, or target adjustments required"
	}
	_ = pack
	return contract.ReasonNoChange, "observed no-change: current workforce, graph, and capacity allocation already aligned"
}

func buildUnusedSlotsExplanation(snap contract.DecisionSnapshot, pack PackingResult, plannedNew int) string {
	openings := pack.EffectiveOpenings
	unused := openings - plannedNew
	if unused <= 0 {
		return ""
	}
	if snap.Frontier.SerialFrontier && len(snap.Frontier.ReadyTasks) == 0 && len(snap.Frontier.EligibleReviews) == 0 {
		return fmt.Sprintf("%d member openings intentionally unused on serial frontier", unused)
	}
	if pack.TotalDeferred() > 0 && pack.LimitingDimension != "" {
		return fmt.Sprintf("%d of %d member openings held back because %s fits only %d new profiles; reconsider on capacity release without waiting for a turn",
			unused, openings, pack.LimitingDimension, plannedNew)
	}
	base := fmt.Sprintf("%d additional openings remain idle because only %d independent tasks and %d eligible reviews are ready",
		unused, len(snap.Frontier.ReadyTasks), len(snap.Frontier.EligibleReviews))
	if len(snap.Frontier.BlockedTasks) > 0 {
		base += "; " + formatBlockerSummary(snap.Frontier.BlockedTasks)
	}
	if len(base) > 500 {
		base = base[:500]
	}
	return base
}

func formatBlockerSummary(blocked []contract.BlockedTaskView) string {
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

func totalPlannedStarts(actions []contract.Action) int {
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

func mapBlockerToReason(b contract.BlockerKind, explicit contract.ReasonCode) contract.ReasonCode {
	if explicit.Valid() {
		return explicit
	}
	switch b {
	case contract.BlockerCompute:
		return contract.ReasonWaitingCapacity
	case contract.BlockerEvidence:
		return contract.ReasonMissingEvidence
	case contract.BlockerDependency:
		return contract.ReasonWaitingDependency
	case contract.BlockerPermission:
		return contract.ReasonAuthorityExceeded
	case contract.BlockerInput:
		return contract.ReasonWaitingInput
	case contract.BlockerQuota:
		return contract.ReasonQuotaExhausted
	case contract.BlockerWorkspaceConflict:
		return contract.ReasonWorkspaceConflict
	default:
		return contract.ReasonNoChange
	}
}

func mapGraphErrToReason(err error) contract.ReasonCode {
	switch {
	case errors.Is(err, contract.ErrStalePlanHead):
		return contract.ReasonStalePlanHead
	case errors.Is(err, contract.ErrStaleTaskGeneration):
		return contract.ReasonStaleLeaseGeneration
	case errors.Is(err, contract.ErrActiveLeaseRewrite):
		return contract.ReasonStaleLeaseGeneration
	case errors.Is(err, contract.ErrAuthorityDenied):
		return contract.ReasonAuthorityExceeded
	case errors.Is(err, contract.ErrIncompatibleActions):
		return contract.ReasonWorkspaceConflict
	case errors.Is(err, contract.ErrActionDependencyCycle):
		return contract.ReasonWaitingDependency
	default:
		return contract.ReasonNoChange
	}
}

func makeDecisionID(policyVer, snapshotID, triggerEventID string) string {
	h := sha256.New()
	h.Write([]byte(policyVer))
	h.Write([]byte{0})
	h.Write([]byte(snapshotID))
	h.Write([]byte{0})
	h.Write([]byte(triggerEventID))
	var sum [sha256.Size]byte
	return "dec-" + hex.EncodeToString(h.Sum(sum[:0])[:8])
}

func sanitizeToken(s string) string {
	var b strings.Builder
	for i := 0; i < len(s) && b.Len() < 48; i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		}
	}
	if b.Len() == 0 {
		return "snap"
	}
	return b.String()
}

func nonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) != "" {
		return v
	}
	return fallback
}
