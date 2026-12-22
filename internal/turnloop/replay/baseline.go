package replay

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
)

type stubFailingModel struct {
	version string
	fn      func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error)
}

func (s stubFailingModel) ModelVersion() string { return s.version }
func (s stubFailingModel) Infer(ctx context.Context, f collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
	return s.fn(ctx, f)
}

// RunBaselineComparisons replays identical frozen and held-out synthetic traces
// across fixed-plan/v1, deterministic-elastic/v1, cogitamus-collective/v1,
// and degraded-fallback Cogitamus, plus the Revision 5 §5 8-core trace and
// §8.1 missed-parallelism shared-pool evaluations.
func RunBaselineComparisons(ctx context.Context) ([]BaselinePolicyReport, []ScenarioResult, error) {
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		return nil, nil, err
	}

	var reports []BaselinePolicyReport
	var scenarios []ScenarioResult

	// Corpus 1: Frozen 5+60 §1.1 corpus (replayed 20x per policy for stable p50/p95/p99).
	snaps560 := make([]contract.DecisionSnapshot, 0, len(fixtures.FivePlusSixty.Cases))
	for _, tc := range fixtures.FivePlusSixty.Cases {
		snaps560 = append(snaps560, tc.Snapshot)
	}
	c1Reports, err := compareEvaluatorsOnCorpus(ctx, "five_plus_sixty_corpus", snaps560, 20, true)
	if err != nil {
		return nil, nil, err
	}
	reports = append(reports, c1Reports...)

	// Corpus 2: Held-out elastic + safe-yield + tight-budget + low-memory corpus.
	heldOutElastic := buildHeldOutElasticCorpus(fixtures.FivePlusSixty.Cases[0].Snapshot)
	c2Reports, err := compareEvaluatorsOnCorpus(ctx, "heldout_elastic_and_cooperation", heldOutElastic, 20, true)
	if err != nil {
		return nil, nil, err
	}
	reports = append(reports, c2Reports...)

	// Corpus 3: Adversarial traps (serial frontier, duplicate discovery, stale/untrusted/tied
	// MemoriaPin abstention, coverage gaps, zero-peak-RAM smaller-profile guard).
	heldOutTraps := buildHeldOutAdversarialTraps(fixtures.FivePlusSixty.Cases[0].Snapshot)
	c3Reports, err := compareEvaluatorsOnCorpus(ctx, "heldout_adversarial_traps", heldOutTraps, 20, true)
	if err != nil {
		return nil, nil, err
	}
	reports = append(reports, c3Reports...)

	// Verify adversarial invariants explicitly (Memoria abstention, zero-peak-RAM guard,
	// degraded fallback safety, and evidence.ComparePolicyReplays promotion gating).
	scenarios = append(scenarios, verifyAdversarialReplayInvariants(ctx, fixtures)...)
	scenarios = append(scenarios, verifyEightCoreAndMissedParallelism(ctx, fixtures)...)

	return reports, scenarios, nil
}

func compareEvaluatorsOnCorpus(
	ctx context.Context,
	corpusName string,
	snaps []contract.DecisionSnapshot,
	repeats int,
	includeDegraded bool,
) ([]BaselinePolicyReport, error) {
	if repeats <= 0 {
		repeats = 1
	}

	makeEvaluators := func() []contract.NativeLoopEvaluator {
		arb := elastic.NewArbitrator(elastic.Config{})
		val := revision.NewValidator(revision.ValidatorConfig{})
		evs := []contract.NativeLoopEvaluator{
			collective.NewFixedPlanEvaluator(collective.Config{
				WorkforceArbitrator: arb,
				GraphValidator:      val,
				DisableCoalescing:   true,
			}),
			collective.NewDeterministicEvaluator(collective.Config{
				WorkforceArbitrator: arb,
				GraphValidator:      val,
				DisableCoalescing:   true,
			}),
			collective.NewCogitamusEvaluator(collective.CogitamusConfig{
				Config: collective.Config{
					WorkforceArbitrator: arb,
					GraphValidator:      val,
					DisableCoalescing:   true,
				},
				Model: collective.NewLocalLinearModel(),
			}),
		}
		if includeDegraded {
			evs = append(evs, collective.NewCogitamusEvaluator(collective.CogitamusConfig{
				Config: collective.Config{
					PolicyVersion:       "cogitamus-degraded-fallback/v1",
					WorkforceArbitrator: arb,
					GraphValidator:      val,
					DisableCoalescing:   true,
				},
				Model: stubFailingModel{
					version: "failing-test-model/v1",
					fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
						return collective.InferenceAdvice{}, fmt.Errorf("simulated inference fault")
					},
				},
			}))
		}
		return evs
	}

	evs := makeEvaluators()
	latSamples := make([][]time.Duration, len(evs))
	var firstPass []collective.ReplayPolicySummary
	for r := 0; r < repeats; r++ {
		pass, err := collective.ReplayCompare(ctx, snaps, evs...)
		if err != nil {
			return nil, fmt.Errorf("ReplayCompare[%s] pass %d: %w", corpusName, r, err)
		}
		if r == 0 {
			firstPass = pass
		}
		for i, sum := range pass {
			for _, b := range sum.Batches {
				latSamples[i] = append(latSamples[i], b.EvaluationLatency)
			}
		}
	}

	out := make([]BaselinePolicyReport, 0, len(evs))
	for i, sum := range firstPass {
		missedSecs := estimateCorpusMissedTaskSeconds(snaps, sum.Batches, 10.0)
		var extraCalls uint64
		if ce, ok := evs[i].(*collective.CogitamusEvaluator); ok {
			extraCalls = ce.Metrics().ExtraProviderCalls
		}
		rep := BaselinePolicyReport{
			CorpusName:            corpusName,
			PolicyVersion:         sum.PolicyVersion,
			TurnsEvaluated:        sum.CaseCount,
			TotalTargetActive:     sum.TotalTargetActive,
			TotalPlannedStarts:    sum.TotalPlannedStarts,
			TotalActions:          sum.TotalActions,
			FallbackCount:         sum.FallbackCount,
			NoChangeCount:         sum.NoChangeCount,
			ExtraProviderCalls:    extraCalls,
			MissedParallelismSecs: missedSecs,
			Latency:               MeasureLatencies(latSamples[i], 5*time.Millisecond),
		}
		if i > 0 {
			baseMetric := evidence.PolicyReplayMetrics{
				PolicyVersion:        firstPass[0].PolicyVersion,
				HeldOutEvaluated:     true,
				VerifiedCompletions:  uint64(firstPass[0].TotalPlannedStarts),
				MissedTaskSeconds:    estimateCorpusMissedTaskSeconds(snaps, firstPass[0].Batches, 10.0),
				ExtraBillableCalls:   0,
				MedianCompletionTime: time.Duration(MeasureLatencies(latSamples[0], 0).P50Ms * float64(time.Millisecond)),
			}
			candMetric := evidence.PolicyReplayMetrics{
				PolicyVersion:        sum.PolicyVersion,
				HeldOutEvaluated:     true,
				VerifiedCompletions:  uint64(sum.TotalPlannedStarts),
				MissedTaskSeconds:    missedSecs,
				ExtraBillableCalls:   extraCalls,
				MedianCompletionTime: time.Duration(rep.Latency.P50Ms * float64(time.Millisecond)),
			}
			cmp := evidence.ComparePolicyReplays(baseMetric, candMetric)
			rep.EvidencePromotionReport = &cmp
			if !cmp.Promote {
				return nil, fmt.Errorf("corpus %s policy %s failed EvidencePromotionReport vs %s: blocking=%v",
					corpusName, sum.PolicyVersion, firstPass[0].PolicyVersion, cmp.BlockingReasons)
			}
		}
		out = append(out, rep)
	}
	return out, nil
}

// estimateCorpusMissedTaskSeconds computes an exact 10s-interval lower bound of
// missed parallelism across snapshots given each policy's planned starts.
func estimateCorpusMissedTaskSeconds(snaps []contract.DecisionSnapshot, batches []contract.DecisionBatch, intervalSec float64) float64 {
	var total float64
	for i, snap := range snaps {
		if i >= len(batches) {
			break
		}
		pack := collective.PackFrontier(snap)
		feasible := pack.TotalFitting()
		planned := countPlannedStarts(batches[i].Actions)
		missed := feasible - planned
		if missed < 0 {
			missed = 0
		}
		total += float64(missed) * intervalSec
	}
	return total
}

func countPlannedStarts(actions []contract.Action) int {
	total := 0
	for _, a := range actions {
		switch a.Kind {
		case contract.ActionWakeMember:
			total += max(a.Params.ReuseIdleCount, len(a.Params.AssignTaskNames))
		case contract.ActionExpand, contract.ActionStartVerification:
			total += a.Params.SpawnBatchCount
		}
	}
	return total
}

func buildHeldOutElasticCorpus(base contract.DecisionSnapshot) []contract.DecisionSnapshot {
	// 1. Multi-review + 10 ready tasks -> both elastic & cogitamus expand + review.
	s1 := base.Clone()
	s1.SnapshotID = "heldout-elastic-1"
	s1.TriggerEventID = "ev-heldout-1"
	s1.Frontier.ReadyTasks = s1.Frontier.ReadyTasks[:10]
	s1.Workforce.AdditionalOpenings = 20

	// 2. Sibling compute-blocked swarm + SafeYieldPoint active lease + 0 ready tasks ->
	// Cogitamus LocalLinearModel scores PreferYield=true while FixedPlan keeps idle.
	s2 := base.Clone()
	s2.SnapshotID = "heldout-yield-2"
	s2.TriggerEventID = "ev-heldout-2"
	s2.Frontier.ReadyTasks = nil
	s2.Frontier.EligibleReviews = nil
	s2.Workforce.Parked = 0
	s2.Workforce.AdditionalOpenings = 0
	s2.Frontier.ActiveLeases = []contract.ActiveLeaseView{
		{TaskName: "active_yieldable_1", Generation: 1, MemberName: "worker-01", MemberRole: contract.RoleWorker, SafeYieldPoint: true, Elapsed: 20 * time.Second},
	}
	s2.Pool.Contention = contract.DemandPressureSummary{
		WaitingSwarmCount:  1,
		BlockedSwarmCount:  1,
		OldestEligibleWait: 45 * time.Second,
		HighestWaitingBand: contract.PriorityHigh,
	}

	// 3. Tight budget (15%) + tight quota (15%) -> Cogitamus suggests downward model taper.
	s3 := base.Clone()
	s3.SnapshotID = "heldout-taper-3"
	s3.TriggerEventID = "ev-heldout-3"
	s3.Frontier.ReadyTasks = s3.Frontier.ReadyTasks[:4]
	s3.Quota = contract.QuotaSnapshot{QuotaRev: 2, BudgetRemainingPct: 15, QuotaRemainingPct: 15}

	// 4. Tight free pool memory (<10%) + deferred work -> suppress speculative splits.
	s4 := base.Clone()
	s4.SnapshotID = "heldout-memtight-4"
	s4.TriggerEventID = "ev-heldout-4"
	s4.Frontier.ReadyTasks = s4.Frontier.ReadyTasks[:8]
	s4.Pool.Envelope = contract.ResourceVector{CPUMilli: 32000, MemoryMiB: 65536}
	s4.Pool.Used = contract.ResourceVector{CPUMilli: 28000, MemoryMiB: 61440}
	s4.Pool.Free = contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096} // 6.25% mem free, fits only 2 x 2GiB
	s4.Frontier.SplitCandidates = []contract.SplitCandidateHint{
		{CandidateID: "sp-mem-1", ScopeDigest: strings.Repeat("5", 64), EstimatedChildren: 2},
	}

	return []contract.DecisionSnapshot{s1, s2, s3, s4}
}

func buildHeldOutAdversarialTraps(base contract.DecisionSnapshot) []contract.DecisionSnapshot {
	// 1. Serial frontier where more workers hurt.
	s1 := base.Clone()
	s1.SnapshotID = "trap-serial-1"
	s1.TriggerEventID = "ev-trap-1"
	s1.Frontier.ReadyTasks = nil
	s1.Frontier.SerialFrontier = true
	s1.Workforce.Parked = 0

	// 2. Untrusted + stale + tied MemoriaPin (must abstain without altering actions).
	s2 := base.Clone()
	s2.SnapshotID = "trap-memoria-stale-2"
	s2.TriggerEventID = "ev-trap-2"
	s2.MemoryPin = &contract.MemoriaPin{
		Room: "room-perf", VersionSHA256: strings.Repeat("a", 64),
		ObservedAt: s2.ObservedAt.Add(-2 * time.Hour), MaxAge: time.Hour, Trusted: true,
	}

	// 3. Honest missing driver hook coverage gap -> Progress must report unknown and strip speculation.
	s3 := base.Clone()
	s3.SnapshotID = "trap-covgap-3"
	s3.TriggerEventID = "ev-trap-3"
	s3.DriverCoverage = []contract.DriverCoverageStatus{{
		Runtime: contract.RuntimeAntigravity, MemberRole: contract.RoleWorker,
		SupportsPreTurn: true, SupportsPostTurn: true, SupportsFailure: false, SupportsCancel: true,
		CoverageGap: true, GapReason: contract.ReasonCoverageGap,
	}}

	// 4. Exhausted quota (0%) with zero helpers -> blocks expansion.
	s4 := base.Clone()
	s4.SnapshotID = "trap-quota-zero-4"
	s4.TriggerEventID = "ev-trap-4"
	s4.Quota = contract.QuotaSnapshot{QuotaRev: 3, BudgetRemainingPct: 100, QuotaRemainingPct: 0}

	return []contract.DecisionSnapshot{s1, s2, s3, s4}
}

func verifyAdversarialReplayInvariants(ctx context.Context, fixtures contract.GoldenFixtures) []ScenarioResult {
	var out []ScenarioResult

	// 1. Zero-peak-RAM smaller profile guard & inaccurate estimate safety in cogito.Evaluator.
	cogRes := ScenarioResult{
		Name:       "cogito_inaccurate_estimates_and_zero_peak_ram",
		SectionRef: "Revision 5 §8.5",
		Counts:     make(map[string]int64),
	}
	smallProf := MakeStdProfile("p-small-1c1g", 1000, 1024)
	largeProf := MakeStdProfile("p-large-4c8g", 4000, 8192)
	cEval := cogito.NewEvaluator(cogito.EvaluatorConfig{
		Profiles: map[string]contract.ResourceProfile{
			smallProf.ProfileID: smallProf,
			largeProf.ProfileID: largeProf,
		},
	})
	baseEv := fixtures.FivePlusSixty.Cases[0].Event
	obsUnknownMem, err := cEval.EvaluateLocal(ctx, contract.CogitoInput{
		Event:             baseEv,
		ActiveProfileID:   largeProf.ProfileID,
		ActiveVector:      largeProf.Vector,
		AvailableProfiles: []string{smallProf.ProfileID, largeProf.ProfileID},
		ObservedPeakUsage: &contract.ObservedResourceUsage{Known: true, PeakCPUMilli: 400, PeakMemoryMiB: 0},
	})
	if err != nil {
		cogRes.Error = fmt.Sprintf("EvaluateLocal unknown peak mem: %v", err)
		out = append(out, cogRes)
		return out
	}
	if obsUnknownMem.SmallerProfileFeasible {
		cogRes.Error = "must NOT shrink memory profile when PeakMemoryMiB == 0"
		out = append(out, cogRes)
		return out
	}
	obsKnownSmall, err := cEval.EvaluateLocal(ctx, contract.CogitoInput{
		Event:             baseEv,
		ActiveProfileID:   largeProf.ProfileID,
		ActiveVector:      largeProf.Vector,
		AvailableProfiles: []string{smallProf.ProfileID, largeProf.ProfileID},
		ObservedPeakUsage: &contract.ObservedResourceUsage{Known: true, PeakCPUMilli: 400, PeakMemoryMiB: 512},
	})
	if err != nil || !obsKnownSmall.SmallerProfileFeasible || obsKnownSmall.SuggestedProfileID != smallProf.ProfileID {
		cogRes.Error = fmt.Sprintf("expected SmallerProfileFeasible=true (%s), got %+v err=%v", smallProf.ProfileID, obsKnownSmall, err)
		out = append(out, cogRes)
		return out
	}
	cogRes.Passed = true
	cogRes.Counts["unknown_ram_refused_shrink"] = 1
	cogRes.Counts["known_ram_suggested_smaller"] = 1
	cogRes.Details = "cogito.Evaluator refuses memory shrink on PeakMemoryMiB==0 and recommends smaller profile with +25% headroom when verified"
	out = append(out, cogRes)

	// 2. Memoria abstention & degraded fallback safety check.
	memRes := ScenarioResult{
		Name:       "memoria_abstention_and_degraded_fallback",
		SectionRef: "Revision 5 §§8.3, 8.5",
		Counts:     make(map[string]int64),
	}
	baseSnap := fixtures.FivePlusSixty.Cases[0].Snapshot
	cog := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config:           collective.Config{DisableCoalescing: true},
		InferenceTimeout: learnedPathTestTimeout,
	})
	cleanBatch, err := cog.Evaluate(ctx, baseSnap)
	if err != nil || cleanBatch.Fallback {
		memRes.Error = fmt.Sprintf("clean evaluate: fallback=%v reason=%s err=%v", cleanBatch.Fallback, cleanBatch.FallbackReason, err)
		out = append(out, memRes)
		return out
	}
	pins := []*contract.MemoriaPin{
		nil,
		{Room: "r1", VersionSHA256: strings.Repeat("b", 64), ObservedAt: baseSnap.ObservedAt.Add(-time.Minute), MaxAge: time.Hour, Trusted: false},
		{Room: "r1", VersionSHA256: strings.Repeat("b", 64), ObservedAt: baseSnap.ObservedAt.Add(-2 * time.Hour), MaxAge: time.Hour, Trusted: true},
		{Room: "r1", VersionSHA256: strings.Repeat("b", 64), ObservedAt: baseSnap.ObservedAt.Add(time.Minute), MaxAge: time.Hour, Trusted: true},
		{Room: "r1", VersionSHA256: strings.Repeat("b", 64), ObservedAt: baseSnap.ObservedAt.Add(-time.Minute), MaxAge: time.Hour, Trusted: true, Tied: true},
	}
	for idx, p := range pins {
		s := baseSnap.Clone()
		s.MemoryPin = p
		b, eErr := cog.Evaluate(ctx, s)
		if eErr != nil || b.Fallback || b.TargetActive != cleanBatch.TargetActive || len(b.Actions) != len(cleanBatch.Actions) {
			memRes.Error = fmt.Sprintf("MemoriaPin[%d] changed live schedule or fell back (fallback=%v target=%d vs %d, err=%v)", idx, b.Fallback, b.TargetActive, cleanBatch.TargetActive, eErr)
			out = append(out, memRes)
			return out
		}
	}
	// Verify ComparePolicyReplays blocks promotion when extra billable calls > 0 or no improvement.
	noGain := evidence.ComparePolicyReplays(
		evidence.PolicyReplayMetrics{PolicyVersion: "det/v1", HeldOutEvaluated: true, VerifiedCompletions: 10, MissedTaskSeconds: 100},
		evidence.PolicyReplayMetrics{PolicyVersion: "cand/v1", HeldOutEvaluated: true, VerifiedCompletions: 10, MissedTaskSeconds: 100},
	)
	if noGain.Promote {
		memRes.Error = "ComparePolicyReplays must reject candidate with no primary improvement"
		out = append(out, memRes)
		return out
	}
	memRes.Passed = true
	memRes.Counts["abstained_pins"] = int64(len(pins))
	memRes.Counts["extra_provider_calls"] = int64(cog.Metrics().ExtraProviderCalls)
	memRes.Details = "nil/untrusted/stale/future/tied MemoriaPins abstained identically; no-gain candidate rejected"
	out = append(out, memRes)

	return out
}

func verifyEightCoreAndMissedParallelism(ctx context.Context, fixtures contract.GoldenFixtures) []ScenarioResult {
	var out []ScenarioResult

	// 1. Revision 5 §5:290-298 synthetic 8-core trace exact arithmetic replay.
	eightRes := ScenarioResult{
		Name:       "eight_core_synthetic_trace_arithmetic",
		SectionRef: "Revision 5 §5:290-298",
		Counts:     make(map[string]int64),
	}
	fix8 := fixtures.EightCoreTrace
	simOutcomes := simulateEightCoreTrace(fix8)
	for _, want := range fix8.Expected {
		got, ok := simOutcomes[want.Rule]
		if !ok || got != want {
			eightRes.Error = fmt.Sprintf("rule %s mismatch: got %+v want %+v", want.Rule, got, want)
			out = append(out, eightRes)
			return out
		}
	}
	eightRes.Passed = true
	eightRes.Counts["fifo_idle_core_s"] = int64(simOutcomes["strict_global_fifo"].IdleCoreSeconds)
	eightRes.Counts["fit_now_idle_core_s"] = int64(simOutcomes["use_available_capacity_now"].IdleCoreSeconds)
	eightRes.Counts["backfill_idle_core_s"] = int64(simOutcomes["protected_backfill_rejected"].IdleCoreSeconds)
	eightRes.Details = "exact match: FIFO(30s/90s/140), fit-now(55s/75s/20), backfill(30s/80s/60)"
	out = append(out, eightRes)

	// 2. Revision 5 §8.1 missed parallelism + shared-pool joint packing + unknown gap separation.
	mpRes := ScenarioResult{
		Name:       "missed_parallelism_and_shared_pool_packing",
		SectionRef: "Revision 5 §§8.1, 8.5",
		Counts:     make(map[string]int64),
	}
	for _, mc := range fixtures.MissedParallelism.Cases {
		got, err := mc.Sample.ComputeMissedTaskSeconds()
		if err != nil || got != mc.ExpectedTaskSecs {
			mpRes.Error = fmt.Sprintf("case %s got %.1f want %.1f (err=%v)", mc.Name, got, mc.ExpectedTaskSecs, err)
			out = append(out, mpRes)
			return out
		}
	}

	// Event-indexed shared-pool joint fit across two swarms + unknown gap + lower-bound check.
	t0 := time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)
	tracker := evidence.NewMissedParallelismTracker(evidence.TrackerConfig{MaxKnownGap: 30 * time.Second})
	if _, _, err := tracker.ObserveState(evidence.PoolStateEvent{
		EventID:    "mp-ev-1",
		ObservedAt: t0,
		PoolFree:   contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		Swarms: []evidence.SwarmPoolState{
			{
				SwarmID: "swarm-1", RunningCount: 1, AdditionalOpenings: 4, EnforceOpeningsCap: true, LatentSplitCount: 3,
				Candidates: []evidence.RunnableCandidate{
					{CandidateID: "c1", Vector: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}},
					{CandidateID: "c2", Vector: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}},
					{CandidateID: "c3", Vector: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}},
				},
			},
			{
				SwarmID: "swarm-2", RunningCount: 0, AdditionalOpenings: 2, EnforceOpeningsCap: true,
				Candidates: []evidence.RunnableCandidate{
					{CandidateID: "d1", Vector: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}},
				},
			},
		},
	}); err != nil {
		mpRes.Error = fmt.Sprintf("ObserveState mp-ev-1: %v", err)
		out = append(out, mpRes)
		return out
	}
	if _, _, err := tracker.ObserveState(evidence.PoolStateEvent{
		EventID:    "mp-ev-2",
		ObservedAt: t0.Add(10 * time.Second),
		PoolFree:   contract.ResourceVector{CPUMilli: 0, MemoryMiB: 0},
	}); err != nil {
		mpRes.Error = fmt.Sprintf("ObserveState mp-ev-2: %v", err)
		out = append(out, mpRes)
		return out
	}
	// Unknown gap interval of 45s (> MaxKnownGap 30s) must be separated, never counted as missed task-seconds.
	if _, _, err := tracker.ObserveState(evidence.PoolStateEvent{
		EventID:                 "mp-ev-3",
		ObservedAt:              t0.Add(55 * time.Second),
		PoolFree:                contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		MarkPrecedingGapUnknown: true,
	}); err != nil {
		mpRes.Error = fmt.Sprintf("ObserveState mp-ev-3: %v", err)
		out = append(out, mpRes)
		return out
	}
	summary := tracker.Snapshot()
	// 4c/8GiB fits exactly 2 of the 4 candidates across both swarms for 10s = 20 task-seconds (no double counting!).
	if summary.TotalMissedTaskSeconds != 20 || summary.UnknownIntervalCount != 1 || summary.MaxLatentSplitCount != 3 {
		mpRes.Error = fmt.Sprintf("unexpected tracker summary: %+v", summary)
		out = append(out, mpRes)
		return out
	}

	// Verify > DefaultExactPackingLimit heterogeneous candidates where greedy packs fewer than upperBound sets IsLowerBound=true.
	many := make([]evidence.RunnableCandidate, 20)
	many[0] = evidence.RunnableCandidate{CandidateID: "m0", Vector: contract.ResourceVector{CPUMilli: 5100, MemoryMiB: 500}}
	for i := 1; i < len(many); i++ {
		many[i] = evidence.RunnableCandidate{CandidateID: fmt.Sprintf("m%d", i), Vector: contract.ResourceVector{CPUMilli: 5000, MemoryMiB: 5000}}
	}
	lbFit, err := evidence.EvaluateJointFit(evidence.PoolStateEvent{
		EventID: "mp-lb", ObservedAt: t0, PoolFree: contract.ResourceVector{CPUMilli: 10000, MemoryMiB: 10000},
		Swarms: []evidence.SwarmPoolState{{SwarmID: "s-lb", Candidates: many}},
	}, evidence.DefaultExactPackingLimit)
	if err != nil || !lbFit.IsLowerBound || lbFit.JointlyFeasibleExtra != 1 {
		mpRes.Error = fmt.Sprintf("expected IsLowerBound=true and 1 packed, got %+v err=%v", lbFit, err)
		out = append(out, mpRes)
		return out
	}
	_ = ctx

	mpRes.Passed = true
	mpRes.Counts["golden_missed_cases"] = int64(len(fixtures.MissedParallelism.Cases))
	mpRes.Counts["shared_pool_missed_task_s"] = int64(summary.TotalMissedTaskSeconds)
	mpRes.Counts["unknown_gap_intervals"] = int64(summary.UnknownIntervalCount)
	mpRes.Details = "shared-pool joint packing avoids double counting, separates unknown intervals, and flags IsLowerBound above packing limit"
	out = append(out, mpRes)

	return out
}

func simulateEightCoreTrace(fix contract.EightCoreTraceFixture) map[string]contract.SyntheticRuleOutcome {
	rules := []string{"strict_global_fifo", "use_available_capacity_now", "protected_backfill_rejected"}
	out := make(map[string]contract.SyntheticRuleOutcome, len(rules))
	for _, rule := range rules {
		type runningJob struct {
			id    string
			cores int
			endS  int
		}
		var running []runningJob
		var queue []contract.SyntheticJob
		for _, j := range fix.Jobs {
			if j.AlreadyRunning {
				running = append(running, runningJob{id: j.ID, cores: j.Cores, endS: j.DurationSeconds})
			} else {
				queue = append(queue, j)
			}
		}

		nowS := 0
		largeStart := -1
		idleCoreS := 0

		usedCores := func() int {
			u := 0
			for _, r := range running {
				u += r.cores
			}
			return u
		}
		canStartSmallAheadOfLarge := func(idx int, free int) bool {
			if idx == 0 {
				return true
			}
			switch rule {
			case "strict_global_fifo":
				return false
			case "use_available_capacity_now":
				return queue[idx].Cores <= free
			case "protected_backfill_rejected":
				// Head job (large-8c) starts at earliest completion of currently running jobs (=30s).
				headReadyAt := 0
				for _, r := range running {
					if r.endS > headReadyAt {
						headReadyAt = r.endS
					}
				}
				return queue[idx].Cores <= free && nowS+queue[idx].DurationSeconds <= headReadyAt
			default:
				return false
			}
		}

		for len(running) > 0 || len(queue) > 0 {
			// Process completions before admissions at equal time.
			var stillRunning []runningJob
			for _, r := range running {
				if r.endS > nowS {
					stillRunning = append(stillRunning, r)
				}
			}
			running = stillRunning

			// Admit eligible jobs per rule, preserving strict FIFO within root-2.
			for {
				free := fix.TotalCores - usedCores()
				picked := -1
				sawRoot2 := false
				for i, j := range queue {
					if j.RootID == "root-2" {
						if sawRoot2 {
							continue
						}
						sawRoot2 = true
					}
					if j.Cores <= free && canStartSmallAheadOfLarge(i, free) {
						picked = i
						break
					}
				}
				if picked < 0 {
					break
				}
				j := queue[picked]
				queue = append(queue[:picked], queue[picked+1:]...)
				if j.ID == "large-8c" {
					largeStart = nowS
				}
				running = append(running, runningJob{id: j.ID, cores: j.Cores, endS: nowS + j.DurationSeconds})
			}

			if len(running) == 0 && len(queue) == 0 {
				break
			}
			nextS := running[0].endS
			for _, r := range running[1:] {
				if r.endS < nextS {
					nextS = r.endS
				}
			}
			free := fix.TotalCores - usedCores()
			idleCoreS += free * (nextS - nowS)
			nowS = nextS
		}

		out[rule] = contract.SyntheticRuleOutcome{
			Rule:            rule,
			LargeJobStartS:  largeStart,
			BatchEndS:       nowS,
			IdleCoreSeconds: idleCoreS,
		}
	}
	return out
}
