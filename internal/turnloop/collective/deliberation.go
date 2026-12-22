package collective

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Compile-time check that *DeliberativeEvaluator satisfies contract.NativeLoopEvaluator.
var _ contract.NativeLoopEvaluator = (*DeliberativeEvaluator)(nil)

const (
	// DefaultDeliberativePolicyVersion identifies the adaptive Propose -> Challenge
	// -> Single Commit collective evaluator.
	DefaultDeliberativePolicyVersion = "cogitamus-deliberative/v1"

	// DefaultLiveMaxDepth bounds live deliberation to Pass 1 (Propose) plus at
	// most one targeted Pass 2 (Challenge), committing once.
	DefaultLiveMaxDepth = 2

	// MaxOfflineDeliberationDepth is the hard upper bound for bounded read-only
	// offline multi-candidate exploration.
	MaxOfflineDeliberationDepth = 10

	// DefaultDeliberationDeadline bounds wall-clock time spent after Pass 1 before
	// stopping cleanly via Fari stop_deadline and committing the best valid batch.
	DefaultDeliberationDeadline = 3 * time.Millisecond
)

// DeliberationCandidate represents one read-only alternative decision proposal
// evaluated during bounded offline multi-candidate search (depth <= 10).
// Candidate builders MUST NOT mutate swarm state, leases, outbox, or clocks.
type DeliberationCandidate struct {
	Build          func(ctx context.Context, snap contract.DecisionSnapshot, baseline contract.DecisionBatch) (contract.DecisionBatch, error)
	QuestionKind   string
	NewEvidenceRef string
	ScoreDelta     float64
}

// OfflineCandidateProvider supplies distinct read-only alternatives for bounded
// offline exploration mode (OfflineSearch == true, max depth 10).
type OfflineCandidateProvider interface {
	Candidates(ctx context.Context, snap contract.DecisionSnapshot, baseline contract.DecisionBatch) ([]DeliberationCandidate, error)
}

// OfflineCandidateProviderFunc adapts a function into an OfflineCandidateProvider.
type OfflineCandidateProviderFunc func(ctx context.Context, snap contract.DecisionSnapshot, baseline contract.DecisionBatch) ([]DeliberationCandidate, error)

// Candidates calls fn.
func (fn OfflineCandidateProviderFunc) Candidates(ctx context.Context, snap contract.DecisionSnapshot, baseline contract.DecisionBatch) ([]DeliberationCandidate, error) {
	return fn(ctx, snap, baseline)
}

// DeliberationMetrics tracks adaptive depth pass counts, probe outcomes, and
// guarantees zero extra external provider/LLM calls.
type DeliberationMetrics struct {
	TotalEvaluations      uint64 `json:"total_evaluations"`
	SinglePassCount       uint64 `json:"single_pass_count"`
	ChallengePassCount    uint64 `json:"challenge_pass_count"`
	ChallengeChangedCount uint64 `json:"challenge_changed_count"`
	RevertedToRuleCount   uint64 `json:"reverted_to_rule_count"`
	OfflineSearchCount    uint64 `json:"offline_search_count"`
	EmptyReleaseSkips     uint64 `json:"empty_release_skips"`
	ProbeCalls            uint64 `json:"probe_calls"`
	ProbeErrors           uint64 `json:"probe_errors"`
	ExtraProviderCalls    uint64 `json:"extra_provider_calls"`
}

// DeliberativeConfig configures DeliberativeEvaluator.
type DeliberativeConfig struct {
	Base                *CogitamusEvaluator
	Index               *FrontierIndex
	Prober              contract.EligibilityProber
	CandidateProvider   OfflineCandidateProvider
	Clock               contract.Clock
	PolicyVersion       string
	Cogitamus           CogitamusConfig
	ChallengeDeadline   time.Duration
	MaxDepth            int
	MaxPassBudget       int
	DisableDeliberation bool
	OfflineSearch       bool
	ProbeAllWakes       bool
}

// DeliberativeEvaluator wraps CogitamusEvaluator with adaptive Propose ->
// Challenge -> Single Commit deliberation gated by Fari 2 deliberation_trigger
// and deliberation_stop policies.
//
// Invariants:
//   - Healthy ordinary turns and empty non-turn capacity_release turns complete
//     in 1 pass with zero EligibilityProber calls.
//   - Suspect wake/assign proposals (prior ZeroClaimNoOp on the same swarm/plan
//     head/task-generation set, path conflicts, role mismatch, or starter wake
//     risk) and masked explicit blockers spend at most 1 targeted Challenge pass
//     in live mode (depth <= 2) and commit ONCE.
//   - OfflineSearch mode explores at most MaxOfflineDeliberationDepth (10)
//     distinct read-only candidates and halts immediately on repeated candidate
//     hashes, unchanged evidence with no alternative, deadline, or budget.
//   - A successful eligibility probe never substitutes for authoritative claim
//     checks, and deliberation never makes extra LLM calls or weakens HasUnknown
//     safety guards.
type DeliberativeEvaluator struct {
	base              *CogitamusEvaluator
	index             *FrontierIndex
	prober            contract.EligibilityProber
	candidateProvider OfflineCandidateProvider
	clock             contract.Clock
	policyVersion     string
	challengeDeadline time.Duration
	maxDepth          int
	passBudget        int
	disabled          bool
	offlineSearch     bool
	probeAllWakes     bool

	mu      sync.Mutex
	metrics DeliberationMetrics
}

// NewDeliberativeEvaluator constructs an adaptive Propose -> Challenge -> Single
// Commit collective evaluator wrapping CogitamusEvaluator.
func NewDeliberativeEvaluator(cfg DeliberativeConfig) *DeliberativeEvaluator {
	policyVer := strings.TrimSpace(cfg.PolicyVersion)
	base := cfg.Base
	if base == nil {
		cogCfg := cfg.Cogitamus
		if cogCfg.Index == nil && cfg.Index != nil {
			cogCfg.Index = cfg.Index
		}
		if cogCfg.Clock == nil && cfg.Clock != nil {
			cogCfg.Clock = cfg.Clock
		}
		if strings.TrimSpace(cogCfg.PolicyVersion) == "" {
			if policyVer != "" {
				cogCfg.PolicyVersion = policyVer
			} else {
				cogCfg.PolicyVersion = DefaultDeliberativePolicyVersion
			}
		}
		base = NewCogitamusEvaluator(cogCfg)
	}
	if policyVer == "" {
		policyVer = base.PolicyVersion()
	}

	idx := cfg.Index
	if idx == nil {
		idx = base.det.cfg.Index
	}
	clk := cfg.Clock
	if clk == nil {
		clk = base.det.cfg.Clock
	}

	capDepth := DefaultLiveMaxDepth
	if cfg.OfflineSearch {
		capDepth = MaxOfflineDeliberationDepth
	}
	maxDepth := cfg.MaxDepth
	if maxDepth <= 0 || maxDepth > capDepth {
		maxDepth = capDepth
	}
	passBudget := cfg.MaxPassBudget
	if passBudget <= 0 || passBudget > maxDepth {
		passBudget = maxDepth
	}
	deadline := cfg.ChallengeDeadline
	if deadline <= 0 {
		deadline = DefaultDeliberationDeadline
	}

	return &DeliberativeEvaluator{
		base:              base,
		index:             idx,
		prober:            cfg.Prober,
		candidateProvider: cfg.CandidateProvider,
		clock:             clk,
		policyVersion:     policyVer,
		challengeDeadline: deadline,
		maxDepth:          maxDepth,
		passBudget:        passBudget,
		disabled:          cfg.DisableDeliberation,
		offlineSearch:     cfg.OfflineSearch,
		probeAllWakes:     cfg.ProbeAllWakes,
	}
}

// PolicyVersion returns the immutable policy identifier for this evaluator.
func (d *DeliberativeEvaluator) PolicyVersion() string {
	return d.policyVersion
}

// Base returns the wrapped CogitamusEvaluator.
func (d *DeliberativeEvaluator) Base() *CogitamusEvaluator {
	return d.base
}

// Metrics returns a concurrency-safe snapshot of deliberation counters.
// ExtraProviderCalls is structurally invariant at 0.
func (d *DeliberativeEvaluator) Metrics() DeliberationMetrics {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.metrics
}

// Evaluate runs Pass 1 (Propose) via CogitamusEvaluator, gates Pass 2 (Challenge)
// or bounded offline search via Fari deliberation_trigger / deliberation_stop,
// and emits ONE validated DecisionBatch with DeliberationSummary attached.
func (d *DeliberativeEvaluator) Evaluate(ctx context.Context, snap contract.DecisionSnapshot) (contract.DecisionBatch, error) {
	if err := ctx.Err(); err != nil {
		return contract.DecisionBatch{}, err
	}
	if err := snap.Validate(); err != nil {
		return contract.DecisionBatch{}, err
	}

	evalStart := time.Now()
	pass1Start := evalStart
	proposed, err := d.base.Evaluate(ctx, snap)
	if err != nil {
		return contract.DecisionBatch{}, err
	}
	if proposed.PolicyVersion != d.policyVersion {
		proposed.PolicyVersion = d.policyVersion
		proposed.DecisionID = makeDecisionID(d.policyVersion, snap.SnapshotID, snap.TriggerEventID)
	}
	pass1Lat := time.Since(pass1Start).Nanoseconds()
	pass1Hash := canonicalCandidateHash(proposed)

	nowUTC := snap.ObservedAt
	if d.clock != nil {
		if t := d.clock.NowUTC(); !t.IsZero() {
			nowUTC = t
		}
	}

	isEmptyRelease := snap.TriggerPhase == contract.PhaseCapacityRelease &&
		len(snap.Frontier.ReadyTasks) == 0 && len(snap.Frontier.EligibleReviews) == 0

	idxCtx := d.index.readEvalContext(snap.SwarmID)
	wakeTaskNames, hasWorkerWakeOrAssign := extractWorkerWakeOrAssignTasks(snap, proposed.Actions)
	_, wakeTaskGens := WakeSignatureForTasks(snap, wakeTaskNames)

	priorZeroSameHead := false
	if hasWorkerWakeOrAssign && d.index != nil {
		_, priorZeroSameHead = d.index.HasPriorZeroClaimWake(snap.SwarmID, snap.PlanHead, wakeTaskGens)
	}

	starterWakeRisk := false
	if hasWorkerWakeOrAssign && !isEmptyRelease && !d.disabled && d.prober != nil &&
		!priorZeroSameHead && !d.probeAllWakes && idxCtx.ownerConflictCount == 0 &&
		!hasSpecializedRoleTarget(snap, wakeTaskNames) && d.base.starterConfigured {
		wakeRes := evaluateStarterWakeOnly(
			d.base.starterBundle, d.base.starterEnv, d.base.starterBlendCfg,
			d.base.starterLocalCounts, snap, idxCtx, nowUTC,
		)
		if !wakeRes.Abstained && wakeRes.UsedStarter &&
			len(wakeRes.Probabilities) >= 2 && wakeRes.Probabilities[1] < 0.50 {
			starterWakeRisk = true
		}
	}

	hasSuspectWake := hasWorkerWakeOrAssign && (priorZeroSameHead || d.probeAllWakes ||
		idxCtx.ownerConflictCount > 0 || hasSpecializedRoleTarget(snap, wakeTaskNames) || starterWakeRisk)
	hasBlockerConflict := hasMaskedOrConflictingBlocker(proposed)

	var offlineCandidates []DeliberationCandidate
	var offlineFetchTimedOut bool
	if d.offlineSearch && !d.disabled && !proposed.Fallback && !isEmptyRelease && d.maxDepth > 1 && d.passBudget > 1 {
		offlineCandidates, offlineFetchTimedOut = d.collectOfflineCandidates(ctx, evalStart, snap, proposed, idxCtx, wakeTaskNames, hasWorkerWakeOrAssign, hasBlockerConflict)
		if offlineFetchTimedOut || d.challengeDeadlineExceeded(evalStart, ctx) {
			return d.finishSinglePass(proposed, evalStart, pass1Lat, pass1Hash, string(contract.DeliberationStopDeadline), false, false)
		}
	}
	hasCompetingCandidates := d.offlineSearch && len(offlineCandidates) > 0

	trigDec, trigErr := contract.EvaluateDeliberationTrigger(contract.DeliberationPolicyDeliberationTriggerInput{
		Enabled:                !d.disabled,
		Fallback:               proposed.Fallback,
		IsEmptyCapacityRelease: isEmptyRelease,
		HasSuspectWakeOrAssign: hasSuspectWake,
		PriorZeroClaimSameHead: priorZeroSameHead,
		HasEligibilityProbe:    d.prober != nil,
		HasBlockerConflict:     hasBlockerConflict,
		HasCompetingCandidates: hasCompetingCandidates,
	})
	if trigErr != nil {
		return d.finishSinglePass(proposed, evalStart, pass1Lat, pass1Hash, "skip_fallback", true, isEmptyRelease)
	}

	if !trigDec.Action.ShouldChallenge() || d.maxDepth < 2 || d.passBudget < 2 {
		stopReason := string(trigDec.Action)
		if trigDec.Action.ShouldChallenge() {
			if d.passBudget < 2 {
				stopReason = string(contract.DeliberationStopBudget)
			} else {
				stopReason = string(contract.DeliberationStopMaxDepth)
			}
		}
		return d.finishSinglePass(proposed, evalStart, pass1Lat, pass1Hash, stopReason, proposed.Fallback, trigDec.Action == contract.DeliberationTriggerSkipEmptyRelease)
	}

	if d.offlineSearch {
		return d.runOfflineSearch(ctx, evalStart, pass1Lat, pass1Hash, snap, proposed, trigDec.Action, offlineCandidates)
	}

	// Live Propose -> Challenge -> Single Commit path (depth <= 2).
	preStop, _ := contract.EvaluateDeliberationStop(contract.DeliberationPolicyDeliberationStopInput{
		DeadlineExceeded:       d.challengeDeadlineExceeded(evalStart, ctx),
		BudgetExhausted:        d.passBudget < d.maxDepth && 1 >= d.passBudget,
		MaxDepthReached:        1 >= d.maxDepth,
		HasNewEvidence:         true,
		HasDistinctAlternative: true,
	})
	if preStop.Action.ShouldStop() {
		return d.finishSinglePass(proposed, evalStart, pass1Lat, pass1Hash, string(preStop.Action), false, false)
	}

	switch trigDec.Action {
	case contract.DeliberationTriggerChallengePriorZeroClaim, contract.DeliberationTriggerChallengeEligibility:
		return d.runEligibilityChallenge(ctx, evalStart, pass1Lat, pass1Hash, snap, proposed, wakeTaskNames, trigDec.Action)
	case contract.DeliberationTriggerChallengeBlocker:
		return d.runBlockerChallenge(ctx, evalStart, pass1Lat, pass1Hash, snap, proposed, idxCtx, wakeTaskNames, hasWorkerWakeOrAssign, trigDec.Action)
	default:
		return d.finishSinglePass(proposed, evalStart, pass1Lat, pass1Hash, string(trigDec.Action), proposed.Fallback, false)
	}
}

func (d *DeliberativeEvaluator) finishSinglePass(
	proposed contract.DecisionBatch,
	evalStart time.Time,
	pass1Lat int64,
	pass1Hash string,
	reason string,
	reverted bool,
	emptyReleaseSkip bool,
) (contract.DecisionBatch, error) {
	reasonTok := sanitizeOpaqueToken(reason, "single_pass")
	proposed.Deliberation = &contract.DeliberationSummary{
		Depth:            1,
		TriggeredBy:      reasonTok,
		StoppedBecause:   reasonTok,
		RevertedToRule:   reverted,
		ChallengeChanged: false,
		Passes: []contract.DeliberationPassTrace{
			{
				PassIndex:     1,
				QuestionKind:  "propose",
				CandidateHash: pass1Hash,
				StopReason:    reasonTok,
				ChangedAction: false,
				LatencyNs:     max(int64(0), pass1Lat),
			},
		},
	}
	proposed.EvaluationLatency = time.Since(evalStart)
	if err := proposed.Validate(); err != nil {
		return contract.DecisionBatch{}, fmt.Errorf("deliberative evaluator single-pass batch invalid: %w", err)
	}

	d.mu.Lock()
	d.metrics.TotalEvaluations++
	d.metrics.SinglePassCount++
	if emptyReleaseSkip {
		d.metrics.EmptyReleaseSkips++
	}
	if reverted {
		d.metrics.RevertedToRuleCount++
	}
	d.mu.Unlock()
	return proposed, nil
}

func (d *DeliberativeEvaluator) runEligibilityChallenge(
	ctx context.Context,
	evalStart time.Time,
	pass1Lat int64,
	pass1Hash string,
	snap contract.DecisionSnapshot,
	proposed contract.DecisionBatch,
	wakeTaskNames []string,
	trigger contract.DeliberationTriggerAction,
) (contract.DecisionBatch, error) {
	pass2Start := time.Now()
	eligs, probeErr := d.safeProbeEligibility(ctx, evalStart, snap, wakeTaskNames)
	pass2Lat := time.Since(pass2Start).Nanoseconds()

	if ctx.Err() != nil {
		return contract.DecisionBatch{}, ctx.Err()
	}

	if probeErr != nil {
		stopAction := contract.DeliberationStopNoAlternative
		if errors.Is(probeErr, context.DeadlineExceeded) || d.challengeDeadlineExceeded(evalStart, ctx) {
			stopAction = contract.DeliberationStopDeadline
		}
		return d.finishChallengePass(
			evalStart, pass1Lat, pass1Hash, proposed, proposed,
			trigger, "eligibility_challenge", "", pass1Hash, stopAction,
			true, false, pass2Lat,
		)
	}

	evRef := "probe:" + hashEligibilityList(eligs)
	challenged, allRaceWon, changed, ok := d.applyEligibilityChallenge(snap, proposed, wakeTaskNames, eligs)
	if !ok {
		return d.finishChallengePass(
			evalStart, pass1Lat, pass1Hash, proposed, proposed,
			trigger, "eligibility_challenge", evRef, pass1Hash, contract.DeliberationStopNoAlternative,
			true, false, pass2Lat,
		)
	}

	pass2Hash := canonicalCandidateHash(challenged)
	repeated := pass2Hash == pass1Hash
	if repeated {
		changed = false
		challenged = proposed
	}

	stopDec, _ := contract.EvaluateDeliberationStop(contract.DeliberationPolicyDeliberationStopInput{
		DeadlineExceeded:  d.challengeDeadlineExceeded(evalStart, ctx),
		BudgetExhausted:   d.passBudget < d.maxDepth && 2 >= d.passBudget && !allRaceWon && !repeated,
		MaxDepthReached:   2 >= d.maxDepth && !allRaceWon && !repeated,
		RaceWonElsewhere:  allRaceWon,
		RepeatedCandidate: repeated,
		HasNewEvidence:    true,
	})
	stopAction := stopDec.Action
	if !stopAction.ShouldStop() {
		stopAction = contract.DeliberationStopMaxDepth
	}

	return d.finishChallengePass(
		evalStart, pass1Lat, pass1Hash, proposed, challenged,
		trigger, "eligibility_challenge", evRef, pass2Hash, stopAction,
		false, changed, pass2Lat,
	)
}

func (d *DeliberativeEvaluator) runBlockerChallenge(
	ctx context.Context,
	evalStart time.Time,
	pass1Lat int64,
	pass1Hash string,
	snap contract.DecisionSnapshot,
	proposed contract.DecisionBatch,
	idxCtx indexContextSnapshot,
	wakeTaskNames []string,
	hasWorkerWakeOrAssign bool,
	trigger contract.DeliberationTriggerAction,
) (contract.DecisionBatch, error) {
	pass2Start := time.Now()
	overlay := proposed.Dispositions.Progress.BlockerOverlay
	if overlay == nil {
		return d.finishSinglePass(proposed, evalStart, pass1Lat, pass1Hash, string(contract.DeliberationTriggerSinglePass), proposed.Fallback, false)
	}

	evRef := sanitizeOpaqueToken(fmt.Sprintf("blocker:%s:%s", overlay.Blocker, overlay.Reason), "blocker:explicit")
	challenged := cloneBatch(proposed)

	if overlay.Blocker == contract.BlockerWorkspaceConflict && hasWorkerWakeOrAssign && d.prober != nil {
		if eligs, err := d.safeProbeEligibility(ctx, evalStart, snap, wakeTaskNames); err == nil {
			evRef = "probe:" + hashEligibilityList(eligs)
			if refined, _, _, ok := d.applyEligibilityChallenge(snap, challenged, wakeTaskNames, eligs); ok {
				challenged = refined
			}
		}
	}

	d.refineBatchForBlockerOverlay(snap, idxCtx, overlay, &challenged)
	pass2Lat := time.Since(pass2Start).Nanoseconds()

	if err := d.validateChallengeCandidate(snap, proposed, challenged); err != nil {
		return d.finishChallengePass(
			evalStart, pass1Lat, pass1Hash, proposed, proposed,
			trigger, "blocker_challenge", evRef, pass1Hash, contract.DeliberationStopNoAlternative,
			true, false, pass2Lat,
		)
	}

	pass2Hash := canonicalCandidateHash(challenged)
	repeated := pass2Hash == pass1Hash
	if repeated {
		challenged = proposed
	}

	stopDec, _ := contract.EvaluateDeliberationStop(contract.DeliberationPolicyDeliberationStopInput{
		DeadlineExceeded:  d.challengeDeadlineExceeded(evalStart, ctx),
		MaxDepthReached:   !repeated && 2 >= d.maxDepth,
		BudgetExhausted:   !repeated && d.passBudget < d.maxDepth && 2 >= d.passBudget,
		RepeatedCandidate: repeated,
		HasNewEvidence:    true,
	})
	stopAction := stopDec.Action
	if !stopAction.ShouldStop() {
		stopAction = contract.DeliberationStopMaxDepth
	}

	return d.finishChallengePass(
		evalStart, pass1Lat, pass1Hash, proposed, challenged,
		trigger, "blocker_challenge", evRef, pass2Hash, stopAction,
		false, !repeated, pass2Lat,
	)
}

func (d *DeliberativeEvaluator) finishChallengePass(
	evalStart time.Time,
	pass1Lat int64,
	pass1Hash string,
	baseline contract.DecisionBatch,
	chosen contract.DecisionBatch,
	trigger contract.DeliberationTriggerAction,
	questionKind string,
	evRef string,
	pass2Hash string,
	stopAction contract.DeliberationStopAction,
	reverted bool,
	changed bool,
	pass2Lat int64,
) (contract.DecisionBatch, error) {
	trigTok := sanitizeOpaqueToken(string(trigger), "challenge")
	stopTok := sanitizeOpaqueToken(string(stopAction), string(contract.DeliberationStopMaxDepth))
	qTok := sanitizeOpaqueToken(questionKind, "challenge")
	evTok := ""
	if evRef != "" {
		evTok = sanitizeOpaqueToken(evRef, "evidence")
	}

	chosen.Deliberation = &contract.DeliberationSummary{
		Depth:            2,
		TriggeredBy:      trigTok,
		StoppedBecause:   stopTok,
		RevertedToRule:   reverted,
		ChallengeChanged: changed,
		Passes: []contract.DeliberationPassTrace{
			{
				PassIndex:     1,
				QuestionKind:  "propose",
				CandidateHash: pass1Hash,
				ChangedAction: false,
				LatencyNs:     max(int64(0), pass1Lat),
			},
			{
				PassIndex:      2,
				QuestionKind:   qTok,
				NewEvidenceRef: evTok,
				CandidateHash:  pass2Hash,
				StopReason:     stopTok,
				ChangedAction:  changed,
				LatencyNs:      max(int64(0), pass2Lat),
			},
		},
	}
	chosen.EvaluationLatency = time.Since(evalStart)

	if err := chosen.Validate(); err != nil {
		fallback := cloneBatch(baseline)
		fallback.Deliberation = &contract.DeliberationSummary{
			Depth:            2,
			TriggeredBy:      trigTok,
			StoppedBecause:   string(contract.DeliberationStopNoAlternative),
			RevertedToRule:   true,
			ChallengeChanged: false,
			Passes: []contract.DeliberationPassTrace{
				{
					PassIndex:     1,
					QuestionKind:  "propose",
					CandidateHash: pass1Hash,
					LatencyNs:     max(int64(0), pass1Lat),
				},
				{
					PassIndex:      2,
					QuestionKind:   qTok,
					NewEvidenceRef: evTok,
					CandidateHash:  pass1Hash,
					StopReason:     string(contract.DeliberationStopNoAlternative),
					ChangedAction:  false,
					LatencyNs:      max(int64(0), pass2Lat),
				},
			},
		}
		fallback.EvaluationLatency = time.Since(evalStart)
		if valErr := fallback.Validate(); valErr != nil {
			return contract.DecisionBatch{}, fmt.Errorf("deliberative fallback invalid: %w", valErr)
		}
		chosen = fallback
		reverted = true
		changed = false
	}

	d.mu.Lock()
	d.metrics.TotalEvaluations++
	d.metrics.ChallengePassCount++
	if changed {
		d.metrics.ChallengeChangedCount++
	}
	if reverted {
		d.metrics.RevertedToRuleCount++
	}
	d.mu.Unlock()
	return chosen, nil
}

func (d *DeliberativeEvaluator) runOfflineSearch(
	ctx context.Context,
	evalStart time.Time,
	pass1Lat int64,
	pass1Hash string,
	snap contract.DecisionSnapshot,
	proposed contract.DecisionBatch,
	trigger contract.DeliberationTriggerAction,
	candidates []DeliberationCandidate,
) (contract.DecisionBatch, error) {
	passes := make([]contract.DeliberationPassTrace, 0, min(d.maxDepth, d.passBudget))
	passes = append(passes, contract.DeliberationPassTrace{
		PassIndex:     1,
		QuestionKind:  "propose",
		CandidateHash: pass1Hash,
		ChangedAction: false,
		LatencyNs:     max(int64(0), pass1Lat),
	})

	seenHashes := map[string]struct{}{pass1Hash: {}}
	seenEvidence := make(map[string]struct{})
	bestBatch := cloneBatch(proposed)
	bestHash := pass1Hash
	bestScore := 0.0
	stoppedBecause := string(contract.DeliberationStopNoAlternative)
	reverted := false
	admissibleEvaluated := 0
	// Pass 1 (propose) already consumed 1 attempt; every candidate evaluation
	// charges an attempt BEFORE calling safeBuildCandidate so errors/invalid
	// batches still count strictly toward MaxPassBudget and MaxDepth (<=10).
	attempts := 1

	for candIdx := 0; ; candIdx++ {
		hasNext := candIdx < len(candidates)
		nextHasNewEvidence := false
		if hasNext && candidates[candIdx].NewEvidenceRef != "" {
			if _, seen := seenEvidence[candidates[candIdx].NewEvidenceRef]; !seen {
				nextHasNewEvidence = true
			}
		}

		stopDec, _ := contract.EvaluateDeliberationStop(contract.DeliberationPolicyDeliberationStopInput{
			DeadlineExceeded:        d.challengeDeadlineExceeded(evalStart, ctx),
			BudgetExhausted:         d.passBudget < d.maxDepth && attempts >= d.passBudget,
			MaxDepthReached:         attempts >= d.maxDepth,
			UnchangedEvidence:       !nextHasNewEvidence,
			NoAdmissibleAlternative: !hasNext,
			HasNewEvidence:          nextHasNewEvidence,
			HasDistinctAlternative:  hasNext,
		})
		if stopDec.Action.ShouldStop() {
			stoppedBecause = string(stopDec.Action)
			break
		}

		attempts++
		cand := candidates[candIdx]
		passStart := time.Now()
		qTok := sanitizeOpaqueToken(cand.QuestionKind, "offline_alternative")
		evTok := ""
		if cand.NewEvidenceRef != "" {
			evTok = sanitizeOpaqueToken(cand.NewEvidenceRef, "alt_evidence")
		}

		candBatch, buildErr := d.safeBuildCandidate(ctx, evalStart, cand, snap, proposed)
		passLat := time.Since(passStart).Nanoseconds()
		if ctx.Err() != nil {
			return contract.DecisionBatch{}, ctx.Err()
		}

		if buildErr != nil || d.validateChallengeCandidate(snap, proposed, candBatch) != nil {
			passes = append(passes, contract.DeliberationPassTrace{
				PassIndex:      attempts,
				QuestionKind:   qTok,
				NewEvidenceRef: evTok,
				ChangedAction:  false,
				LatencyNs:      max(int64(0), passLat),
			})

			nextIdx := candIdx + 1
			moreCands := nextIdx < len(candidates)
			timedOut := errors.Is(buildErr, context.DeadlineExceeded) || d.challengeDeadlineExceeded(evalStart, ctx)
			failStop, _ := contract.EvaluateDeliberationStop(contract.DeliberationPolicyDeliberationStopInput{
				DeadlineExceeded:        timedOut,
				BudgetExhausted:         d.passBudget < d.maxDepth && attempts >= d.passBudget,
				MaxDepthReached:         attempts >= d.maxDepth,
				NoAdmissibleAlternative: !moreCands,
				HasDistinctAlternative:  moreCands,
			})
			if failStop.Action.ShouldStop() {
				stoppedBecause = string(failStop.Action)
				passes[len(passes)-1].StopReason = stoppedBecause
				if admissibleEvaluated == 0 {
					reverted = true
				}
				break
			}
			continue
		}
		admissibleEvaluated++

		candHash := canonicalCandidateHash(candBatch)
		if _, dup := seenHashes[candHash]; dup {
			repStop, _ := contract.EvaluateDeliberationStop(contract.DeliberationPolicyDeliberationStopInput{
				RepeatedCandidate: true,
			})
			stoppedBecause = string(repStop.Action)
			passes = append(passes, contract.DeliberationPassTrace{
				PassIndex:      attempts,
				QuestionKind:   qTok,
				NewEvidenceRef: evTok,
				CandidateHash:  candHash,
				StopReason:     stoppedBecause,
				ChangedAction:  false,
				LatencyNs:      max(int64(0), passLat),
			})
			break
		}
		seenHashes[candHash] = struct{}{}
		if cand.NewEvidenceRef != "" {
			seenEvidence[cand.NewEvidenceRef] = struct{}{}
		}

		changedThisPass := false
		if cand.ScoreDelta > bestScore {
			bestBatch = candBatch
			bestHash = candHash
			bestScore = cand.ScoreDelta
			changedThisPass = true
		}

		passes = append(passes, contract.DeliberationPassTrace{
			PassIndex:      attempts,
			QuestionKind:   qTok,
			NewEvidenceRef: evTok,
			CandidateHash:  candHash,
			ChangedAction:  changedThisPass,
			LatencyNs:      max(int64(0), passLat),
		})

		nextIdx := candIdx + 1
		moreCands := nextIdx < len(candidates)
		postStop, _ := contract.EvaluateDeliberationStop(contract.DeliberationPolicyDeliberationStopInput{
			DeadlineExceeded:        d.challengeDeadlineExceeded(evalStart, ctx),
			BudgetExhausted:         d.passBudget < d.maxDepth && attempts >= d.passBudget,
			MaxDepthReached:         attempts >= d.maxDepth,
			UnchangedEvidence:       !moreCands,
			NoAdmissibleAlternative: !moreCands,
			HasDistinctAlternative:  moreCands,
		})
		if postStop.Action.ShouldStop() {
			stoppedBecause = string(postStop.Action)
			passes[len(passes)-1].StopReason = stoppedBecause
			break
		}
	}

	if len(passes) > 0 && passes[len(passes)-1].StopReason == "" {
		passes[len(passes)-1].StopReason = sanitizeOpaqueToken(stoppedBecause, string(contract.DeliberationStopMaxDepth))
	}

	changed := bestHash != pass1Hash && len(passes) >= 2
	trigTok := sanitizeOpaqueToken(string(trigger), string(contract.DeliberationTriggerChallengeAlternatives))
	stopTok := sanitizeOpaqueToken(stoppedBecause, string(contract.DeliberationStopMaxDepth))

	bestBatch.Deliberation = &contract.DeliberationSummary{
		Depth:            len(passes),
		TriggeredBy:      trigTok,
		StoppedBecause:   stopTok,
		RevertedToRule:   reverted,
		ChallengeChanged: changed,
		Passes:           passes,
	}
	bestBatch.EvaluationLatency = time.Since(evalStart)

	if err := bestBatch.Validate(); err != nil {
		return d.finishSinglePass(proposed, evalStart, pass1Lat, pass1Hash, string(contract.DeliberationStopNoAlternative), true, false)
	}

	d.mu.Lock()
	d.metrics.TotalEvaluations++
	d.metrics.OfflineSearchCount++
	if len(passes) > 1 {
		d.metrics.ChallengePassCount++
	} else {
		d.metrics.SinglePassCount++
	}
	if changed {
		d.metrics.ChallengeChangedCount++
	}
	if reverted {
		d.metrics.RevertedToRuleCount++
	}
	d.mu.Unlock()
	return bestBatch, nil
}

func (d *DeliberativeEvaluator) collectOfflineCandidates(
	ctx context.Context,
	evalStart time.Time,
	snap contract.DecisionSnapshot,
	proposed contract.DecisionBatch,
	idxCtx indexContextSnapshot,
	wakeTaskNames []string,
	hasWorkerWakeOrAssign bool,
	hasBlockerConflict bool,
) ([]DeliberationCandidate, bool) {
	if d.candidateProvider != nil {
		cands, err := d.safeFetchCandidates(ctx, evalStart, snap, proposed)
		if err != nil {
			return nil, errors.Is(err, context.DeadlineExceeded)
		}
		return cands, false
	}

	var builtIn []DeliberationCandidate
	if hasWorkerWakeOrAssign && d.prober != nil {
		builtIn = append(builtIn, DeliberationCandidate{
			QuestionKind:   "eligibility_challenge",
			NewEvidenceRef: "probe:offline",
			ScoreDelta:     1.0,
			Build: func(bCtx context.Context, s contract.DecisionSnapshot, base contract.DecisionBatch) (contract.DecisionBatch, error) {
				eligs, err := d.safeProbeEligibility(bCtx, evalStart, s, wakeTaskNames)
				if err != nil {
					return contract.DecisionBatch{}, err
				}
				refined, _, _, ok := d.applyEligibilityChallenge(s, base, wakeTaskNames, eligs)
				if !ok {
					return contract.DecisionBatch{}, errors.New("eligibility refinement produced invalid batch")
				}
				return refined, nil
			},
		})
	}
	if hasBlockerConflict && proposed.Dispositions.Progress.BlockerOverlay != nil {
		overlay := proposed.Dispositions.Progress.BlockerOverlay.Clone()
		builtIn = append(builtIn, DeliberationCandidate{
			QuestionKind:   "blocker_challenge",
			NewEvidenceRef: sanitizeOpaqueToken(fmt.Sprintf("blocker:%s:%s", overlay.Blocker, overlay.Reason), "blocker:offline"),
			ScoreDelta:     0.5,
			Build: func(_ context.Context, s contract.DecisionSnapshot, base contract.DecisionBatch) (contract.DecisionBatch, error) {
				cp := cloneBatch(base)
				d.refineBatchForBlockerOverlay(s, idxCtx, overlay, &cp)
				return cp, nil
			},
		})
	}
	return builtIn, false
}

func (d *DeliberativeEvaluator) safeFetchCandidates(
	ctx context.Context,
	evalStart time.Time,
	snap contract.DecisionSnapshot,
	proposed contract.DecisionBatch,
) (cands []DeliberationCandidate, err error) {
	rem := d.remainingDeadline(evalStart)
	if rem <= 0 {
		return nil, context.DeadlineExceeded
	}
	cCtx, cancel := context.WithTimeout(ctx, rem)
	defer cancel()

	defer func() {
		if r := recover(); r != nil {
			cands = nil
			err = fmt.Errorf("candidate provider panic: %v", r)
		}
	}()
	res, callErr := d.candidateProvider.Candidates(cCtx, snap.Clone(), cloneBatch(proposed))
	if callErr != nil {
		return nil, callErr
	}
	if cErr := cCtx.Err(); cErr != nil {
		return nil, cErr
	}
	if d.remainingDeadline(evalStart) <= 0 {
		return nil, context.DeadlineExceeded
	}
	return res, nil
}

func (d *DeliberativeEvaluator) safeBuildCandidate(
	ctx context.Context,
	evalStart time.Time,
	cand DeliberationCandidate,
	snap contract.DecisionSnapshot,
	proposed contract.DecisionBatch,
) (out contract.DecisionBatch, err error) {
	if cand.Build == nil {
		return contract.DecisionBatch{}, errors.New("nil candidate builder")
	}
	rem := d.remainingDeadline(evalStart)
	if rem <= 0 {
		return contract.DecisionBatch{}, context.DeadlineExceeded
	}
	cCtx, cancel := context.WithTimeout(ctx, rem)
	defer cancel()

	defer func() {
		if r := recover(); r != nil {
			out = contract.DecisionBatch{}
			err = fmt.Errorf("candidate builder panic: %v", r)
		}
	}()

	res, callErr := cand.Build(cCtx, snap.Clone(), cloneBatch(proposed))
	if callErr != nil {
		return contract.DecisionBatch{}, callErr
	}
	if cErr := cCtx.Err(); cErr != nil {
		return contract.DecisionBatch{}, cErr
	}
	if d.remainingDeadline(evalStart) <= 0 {
		return contract.DecisionBatch{}, context.DeadlineExceeded
	}
	if res.PolicyVersion != d.policyVersion {
		res.PolicyVersion = d.policyVersion
		res.DecisionID = makeDecisionID(d.policyVersion, snap.SnapshotID, snap.TriggerEventID)
	}
	return res, nil
}

func (d *DeliberativeEvaluator) safeProbeEligibility(
	ctx context.Context,
	evalStart time.Time,
	snap contract.DecisionSnapshot,
	taskNames []string,
) (out []contract.CandidateEligibility, err error) {
	if d.prober == nil {
		return nil, errors.New("nil eligibility prober")
	}
	rem := d.remainingDeadline(evalStart)
	if rem <= 0 {
		d.mu.Lock()
		d.metrics.ProbeErrors++
		d.mu.Unlock()
		return nil, context.DeadlineExceeded
	}
	probeCtx, cancel := context.WithTimeout(ctx, rem)
	defer cancel()

	d.mu.Lock()
	d.metrics.ProbeCalls++
	d.mu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			out = nil
			err = fmt.Errorf("eligibility prober panic: %v", r)
			d.mu.Lock()
			d.metrics.ProbeErrors++
			d.mu.Unlock()
		}
	}()

	res, callErr := d.prober.ProbeEligibility(probeCtx, snap.Clone(), slices.Clone(taskNames))
	if callErr != nil {
		d.mu.Lock()
		d.metrics.ProbeErrors++
		d.mu.Unlock()
		return nil, callErr
	}
	if probeCtx.Err() != nil || d.remainingDeadline(evalStart) <= 0 {
		d.mu.Lock()
		d.metrics.ProbeErrors++
		d.mu.Unlock()
		if err := probeCtx.Err(); err != nil {
			return nil, err
		}
		return nil, context.DeadlineExceeded
	}
	cleaned := make([]contract.CandidateEligibility, 0, len(res))
	for _, ce := range res {
		if vErr := ce.Validate(); vErr != nil {
			d.mu.Lock()
			d.metrics.ProbeErrors++
			d.mu.Unlock()
			return nil, vErr
		}
		cleaned = append(cleaned, ce.Clone())
	}
	return cleaned, nil
}

func (d *DeliberativeEvaluator) challengeDeadlineExceeded(evalStart time.Time, ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	return d.remainingDeadline(evalStart) <= 0
}

func (d *DeliberativeEvaluator) remainingDeadline(evalStart time.Time) time.Duration {
	if d.challengeDeadline <= 0 {
		return DefaultDeliberationDeadline
	}
	elapsed := time.Since(evalStart)
	if elapsed >= d.challengeDeadline {
		return 0
	}
	return d.challengeDeadline - elapsed
}
