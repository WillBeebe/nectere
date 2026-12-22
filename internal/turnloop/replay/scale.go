package replay

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// RunScaleTier measures actual latency percentiles, memory growth, and
// invariant counts at 5, 65, or 256 logical members across:
//   - Hot-path local evaluation (Cogitamus + Deterministic + FixedPlan)
//   - Serialized SQLite-backed runtime.Service turn cycles across member streams
//   - Bounded concurrent admission.Coordinator + commons.Service + TestDoubleBackend runs
func RunScaleTier(ctx context.Context, workDir string, members int) (ScaleTierReport, error) {
	if members <= 0 {
		return ScaleTierReport{}, fmt.Errorf("invalid members count %d", members)
	}
	rep := ScaleTierReport{Members: members}

	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		return rep, err
	}
	baseSnap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	stdProf := MakeStdProfile("profile-std-1c2g", 1000, 2048)

	// Scale snapshot to N logical members + N ready tasks + proportional reviews/blocks.
	snap := buildScaledSnapshot(baseSnap, members, stdProf)

	// 1. Hot-path evaluation across three cleanly separated passes:
	//    1A. Deterministic learned-path conformance (explicit bounded test-only
	//        InferenceTimeout=100ms, zero fallbacks allowed, zero retries).
	//        Never used to claim production latency or production timeout reliability.
	//    1B. Realistic production-default 2ms CogitamusEvaluator hot-path run
	//        (InferenceTimeout=0 -> untouched 2ms default, zero dropped samples,
	//        zero retries, 5ms p95 target, strictly failing on any non-timeout
	//        policy/model fallback or 0 learned successes).
	//    1C. Separate Deterministic and FixedPlan baseline hot-path loops.
	samples := 100
	if members >= 256 {
		samples = 60
	}
	preSnaps := make([]contract.DecisionSnapshot, samples)
	preDeltas := make([]collective.FrontierDelta, samples)
	for i := 0; i < samples; i++ {
		taskName := fmt.Sprintf("ready_scale_%03d", (i%members)+1)
		preDeltas[i] = collective.FrontierDelta{
			UpsertReady: []contract.ReadyTaskView{{
				TaskName: taskName, Generation: uint64(i + 2), RequiredRole: contract.RoleWorker,
				ProfileID: stdProf.ProfileID, Vector: stdProf.Vector, DependencyUnlocking: i%4 == 0,
			}},
		}
		s := snap.Clone()
		s.SnapshotID = fmt.Sprintf("snap-%d-%03d", members, i)
		s.TriggerEventID = fmt.Sprintf("ev-%d-%03d", members, i)
		preSnaps[i] = s
	}

	arb := elastic.NewArbitrator(elastic.Config{})
	val := revision.NewValidator(revision.ValidatorConfig{})

	// 1A. Deterministic learned-path conformance (explicit test-only 100ms timeout, 0 fallbacks, 0 retries).
	learnedIdx := collective.NewFrontierIndex()
	if err := learnedIdx.SeedFromSnapshot(snap); err != nil {
		return rep, fmt.Errorf("tier %d learned SeedFromSnapshot: %w", members, err)
	}
	learnedObs := newObservingInferenceModel(collective.NewLocalLinearModel())
	learnedEval := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config: collective.Config{
			Index:               learnedIdx,
			WorkforceArbitrator: arb,
			GraphValidator:      val,
			DisableCoalescing:   true,
		},
		Model:            learnedObs,
		InferenceTimeout: learnedPathTestTimeout,
	})
	minLearnedConf := 1.0
	learnedDispositions := 0
	learnedTargetActive := 0
	for i := 0; i < samples; i++ {
		if _, dErr := learnedIdx.ApplyDelta(snap.SwarmID, preDeltas[i]); dErr != nil {
			return rep, fmt.Errorf("tier %d learned-path iter=%d ApplyDelta: %w", members, i, dErr)
		}
		learnedObs.ResetLast()
		t0 := time.Now()
		b, trace, eErr := learnedEval.EvaluateWithInferenceTrace(ctx, preSnaps[i])
		evalDur := time.Since(t0)
		if eErr != nil {
			return rep, fmt.Errorf("tier %d learned-path iter=%d Evaluate: %w", members, i, eErr)
		}
		if b.Fallback {
			_, _, cause := classifyScaleFallback(learnedObs.Last(), trace, learnedPathTestTimeout, defaultCogitamusMinConfidence)
			return rep, fmt.Errorf("tier %d learned-path conformance iter=%d unexpected fallback (%s; cause=%s evalDur=%v %s)",
				members, i, b.FallbackReason, cause, evalDur, learnedObs.Last().formatDiag())
		}
		if c := learnedObs.Last().advice.Confidence; c < minLearnedConf {
			minLearnedConf = c
		}
		learnedDispositions += len(b.Dispositions.Slice())
		learnedTargetActive = b.TargetActive
	}
	lm := learnedEval.Metrics()
	if lm.FallbackCount != 0 || lm.InferenceSuccessCount != uint64(samples) || lm.ExtraProviderCalls != 0 {
		return rep, fmt.Errorf("tier %d learned-path conformance metric mismatch: %+v (want %d successes, 0 fallbacks)",
			members, lm, samples)
	}
	rep.LearnedPathConformance = LearnedPathConformanceReport{
		TestOnlyInferenceTimeoutMs: float64(learnedPathTestTimeout) / float64(time.Millisecond),
		Samples:                    samples,
		InferenceSuccessCount:      lm.InferenceSuccessCount,
		FallbackCount:              lm.FallbackCount,
		ExtraProviderCalls:         lm.ExtraProviderCalls,
		MinObservedConfidence:      minLearnedConf,
		TargetActiveObserved:       learnedTargetActive,
		DispositionsVerified:       learnedDispositions,
	}

	// 1B. Realistic production-default 2ms hot-path run (InferenceTimeout=0 -> untouched 2ms default).
	// Warmup on an isolated evaluator before opening fresh production metrics.
	warmIdx := collective.NewFrontierIndex()
	if err := warmIdx.SeedFromSnapshot(snap); err != nil {
		return rep, fmt.Errorf("tier %d warmup SeedFromSnapshot: %w", members, err)
	}
	warmEval := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config: collective.Config{
			Index:               warmIdx,
			WorkforceArbitrator: arb,
			GraphValidator:      val,
			DisableCoalescing:   true,
		},
		Model: collective.NewLocalLinearModel(),
	})
	for w := 0; w < 3; w++ {
		if _, err := warmEval.Evaluate(ctx, snap.Clone()); err != nil {
			return rep, fmt.Errorf("tier %d warmup cogitamus: %w", members, err)
		}
	}

	prodIdx := collective.NewFrontierIndex()
	if err := prodIdx.SeedFromSnapshot(snap); err != nil {
		return rep, fmt.Errorf("tier %d prod SeedFromSnapshot: %w", members, err)
	}
	prodObs := newObservingInferenceModel(collective.NewLocalLinearModel())
	prodEval := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config: collective.Config{
			Index:               prodIdx,
			WorkforceArbitrator: arb,
			GraphValidator:      val,
			DisableCoalescing:   true,
		},
		Model: prodObs, // InferenceTimeout=0 -> untouched production default 2ms
	})

	cogLat := make([]time.Duration, 0, samples)
	var (
		timeoutFallbacks    uint64
		preEntryTimeouts    uint64
		midCallTimeouts     uint64
		nonTimeoutFallbacks uint64
		maxInferDur         time.Duration
	)
	memHot, err := MeasureMemory(samples, func() error {
		for i := 0; i < samples; i++ {
			if _, dErr := prodIdx.ApplyDelta(snap.SwarmID, preDeltas[i]); dErr != nil {
				return fmt.Errorf("iter=%d ApplyDelta: %w", i, dErr)
			}
			prodObs.ResetLast()
			t0 := time.Now()
			b, trace, eErr := prodEval.EvaluateWithInferenceTrace(ctx, preSnaps[i])
			evalDur := time.Since(t0)
			cogLat = append(cogLat, evalDur)
			if eErr != nil {
				return fmt.Errorf("iter=%d Evaluate: %w", i, eErr)
			}
			obs := prodObs.Last()
			if obs.inferDur > maxInferDur {
				maxInferDur = obs.inferDur
			}
			if b.Fallback {
				isTimeout, preEntry, cause := classifyScaleFallback(obs, trace, productionDefaultInferenceTimeout, defaultCogitamusMinConfidence)
				if !isTimeout {
					nonTimeoutFallbacks++
					return fmt.Errorf("unexpected non-timeout fallback at member tier %d iter=%d (%s; cause=%s evalDur=%v %s)",
						members, i, b.FallbackReason, cause, evalDur, obs.formatDiag())
				}
				if b.FallbackReason != contract.ReasonFallbackDeterministic {
					return fmt.Errorf("tier %d iter=%d unexpected fallback reason %q", members, i, b.FallbackReason)
				}
				if b.TargetActive != learnedTargetActive {
					return fmt.Errorf("tier %d iter=%d fallback target_active=%d diverged from learned %d",
						members, i, b.TargetActive, learnedTargetActive)
				}
				timeoutFallbacks++
				if preEntry {
					preEntryTimeouts++
				} else {
					midCallTimeouts++
				}
			} else if b.TargetActive != learnedTargetActive {
				return fmt.Errorf("tier %d iter=%d prod target_active=%d diverged from learned %d",
					members, i, b.TargetActive, learnedTargetActive)
			}
			rep.DispositionsVerified += len(b.Dispositions.Slice())
			rep.TargetActiveObserved = b.TargetActive
		}
		return nil
	})
	if err != nil {
		return rep, fmt.Errorf("hot-path prod-2ms scale(%d): %w", members, err)
	}
	pm := prodEval.Metrics()
	if pm.TotalEvaluations != uint64(samples) || pm.ExtraProviderCalls != 0 || pm.FallbackCount != timeoutFallbacks {
		return rep, fmt.Errorf("hot-path prod-2ms scale(%d) metric mismatch: metrics=%+v classifiedTimeouts=%d",
			members, pm, timeoutFallbacks)
	}
	if pm.InferenceSuccessCount == 0 {
		return rep, fmt.Errorf("hot-path prod-2ms scale(%d): 0/%d learned successes (all %d timed out at 2ms; maxInferDur=%v)",
			members, samples, timeoutFallbacks, maxInferDur)
	}

	rep.HotPathCogitamus = MeasureLatencies(cogLat, 5*time.Millisecond)
	rep.HotPathMemory = memHot
	rep.ExtraProviderCalls = pm.ExtraProviderCalls
	rep.FallbackCount = pm.FallbackCount
	rep.ProductionDefaultHotPath = ProductionDefaultHotPathReport{
		ProductionTimeoutMs:     float64(productionDefaultInferenceTimeout) / float64(time.Millisecond),
		Samples:                 samples,
		InferenceSuccessCount:   pm.InferenceSuccessCount,
		TimeoutFallbackCount:    timeoutFallbacks,
		PreEntryTimeoutCount:    preEntryTimeouts,
		MidCallTimeoutCount:     midCallTimeouts,
		TimeoutFallbackRate:     float64(timeoutFallbacks) / float64(samples),
		NonTimeoutFallbackCount: nonTimeoutFallbacks,
		ExtraProviderCalls:      pm.ExtraProviderCalls,
		MaxObservedInferMs:      float64(maxInferDur) / float64(time.Millisecond),
		MeetsTarget5MsP95:       rep.HotPathCogitamus.MeetsTarget,
	}

	// 1C. Separate Deterministic and FixedPlan hot-path baseline loops.
	detIdx := collective.NewFrontierIndex()
	if err := detIdx.SeedFromSnapshot(snap); err != nil {
		return rep, fmt.Errorf("tier %d det SeedFromSnapshot: %w", members, err)
	}
	detEval := collective.NewDeterministicEvaluator(collective.Config{
		Index:               detIdx,
		WorkforceArbitrator: arb,
		GraphValidator:      val,
		DisableCoalescing:   true,
	})
	detLat := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		if _, dErr := detIdx.ApplyDelta(snap.SwarmID, preDeltas[i]); dErr != nil {
			return rep, fmt.Errorf("tier %d det iter=%d ApplyDelta: %w", members, i, dErr)
		}
		t1 := time.Now()
		if _, eErr := detEval.Evaluate(ctx, preSnaps[i]); eErr != nil {
			return rep, fmt.Errorf("tier %d det iter=%d Evaluate: %w", members, i, eErr)
		}
		detLat = append(detLat, time.Since(t1))
	}

	fixIdx := collective.NewFrontierIndex()
	if err := fixIdx.SeedFromSnapshot(snap); err != nil {
		return rep, fmt.Errorf("tier %d fixed SeedFromSnapshot: %w", members, err)
	}
	fixedEval := collective.NewFixedPlanEvaluator(collective.Config{
		Index:               fixIdx,
		WorkforceArbitrator: arb,
		GraphValidator:      val,
		DisableCoalescing:   true,
	})
	fixLat := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		if _, dErr := fixIdx.ApplyDelta(snap.SwarmID, preDeltas[i]); dErr != nil {
			return rep, fmt.Errorf("tier %d fixed iter=%d ApplyDelta: %w", members, i, dErr)
		}
		t2 := time.Now()
		if _, eErr := fixedEval.Evaluate(ctx, preSnaps[i]); eErr != nil {
			return rep, fmt.Errorf("tier %d fixed iter=%d Evaluate: %w", members, i, eErr)
		}
		fixLat = append(fixLat, time.Since(t2))
	}

	rep.HotPathDeterministic = MeasureLatencies(detLat, 5*time.Millisecond)
	rep.HotPathFixedPlan = MeasureLatencies(fixLat, 5*time.Millisecond)

	// 2. Full runtime.Service SQLite WAL turn pipeline across N member streams.
	rtDir := filepath.Join(workDir, fmt.Sprintf("rt_%d", members))
	clk := contract.NewFakeClock(baseSnap.ObservedAt, fmt.Sprintf("boot-rt-%d", members))
	state := NewFakeStateProvider(clk)
	swarmsCount := max(1, min(16, (members+15)/16))
	for sw := 0; sw < swarmsCount; sw++ {
		swSnap := buildScaledSnapshot(baseSnap, max(1, members/swarmsCount), stdProf)
		swSnap.SwarmID = fmt.Sprintf("swarm-scale-%d-%02d", members, sw)
		swSnap.RootSwarmID = swSnap.SwarmID
		state.SeedFromSnapshot(swSnap)
	}

	rtSvc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(rtDir, "runtime.db"),
		StateProvider: state,
		Actuator:      state,
		Clock:         clk,
	})
	if err != nil {
		return rep, fmt.Errorf("OpenService(%d): %w", members, err)
	}

	turnLat := make([]time.Duration, members)
	memSvc, err := MeasureMemory(members, func() error {
		concurrency := min(members, 8)
		ch := make(chan int, members)
		for m := 0; m < members; m++ {
			ch <- m
		}
		close(ch)

		var wg sync.WaitGroup
		var firstErr atomic.Value
		for w := 0; w < concurrency; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for m := range ch {
					swIdx := m % swarmsCount
					swID := fmt.Sprintf("swarm-scale-%d-%02d", members, swIdx)
					ev := contract.TurnEvent{
						SchemaVersion:      contract.SchemaVersion,
						EventID:            fmt.Sprintf("ev-scale-%d-%03d", members, m),
						Source:             contract.SourceDriver,
						Runtime:            contract.RuntimeCodex,
						SessionIncarnation: fmt.Sprintf("sess-%d", m),
						SwarmID:            swID,
						RootSwarmID:        swID,
						MemberName:         fmt.Sprintf("member-%03d", m+1),
						MemberRole:         contract.RoleWorker,
						LogicalTurnID:      fmt.Sprintf("turn-%03d", m+1),
						Phase:              contract.PhasePostTurn,
						MonotonicSeq:       1,
						ObservedAt:         clk.NowUTC(),
						BootElapsed:        clk.BootElapsed(),
						Progress:           contract.ProgressDelta{VerifiedCheckpoints: 1},
					}
					t0 := time.Now()
					_, oErr := rtSvc.ObserveTurnWithResult(ctx, ev)
					turnLat[m] = time.Since(t0)
					if oErr != nil {
						firstErr.CompareAndSwap(nil, oErr)
						return
					}
				}
			}()
		}
		wg.Wait()
		if v := firstErr.Load(); v != nil {
			return v.(error)
		}
		return nil
	})
	svcStats := rtSvc.Stats()
	_ = rtSvc.Close()
	if err != nil {
		return rep, fmt.Errorf("service turns(%d): %w", members, err)
	}
	rep.ServiceTurnLatency = MeasureLatencies(turnLat, 0)
	rep.ServiceTurnMemory = memSvc
	rep.ExtraInferenceCalls += svcStats.ExtraInferenceCalls
	rep.ExtraProviderCalls += svcStats.Collective.ExtraProviderCalls

	// 3a. Sequential uncontended Submit latency sample (Revision 5 §8.5 <50ms target, excluding launch).
	uncontendedN := min(members, 20)
	uncontendedDir := filepath.Join(workDir, fmt.Sprintf("uncontended_%d", members))
	uStack, err := OpenWiredStack(
		ctx, uncontendedDir,
		fmt.Sprintf("pool-uncontended-%d", members), "inc-1",
		contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		map[string]contract.ResourceProfile{stdProf.ProfileID: stdProf},
		false,
	)
	if err != nil {
		return rep, fmt.Errorf("OpenWiredStack uncontended(%d): %w", members, err)
	}
	uncontendedLat := make([]time.Duration, 0, uncontendedN)
	for i := 0; i < uncontendedN; i++ {
		auth := MakeLeaseAuth(
			fmt.Sprintf("pool-uncontended-%d", members), "inc-1",
			"runner-seq", "swarm-seq", "swarm-seq",
			fmt.Sprintf("task-seq-%03d", i), fmt.Sprintf("lease-seq-%03d", i),
		)
		req, rErr := MakeExecReq(uStack.Clock, auth, fmt.Sprintf("inv-seq-%d-%03d", members, i), 1, stdProf, contract.PriorityNormal, false)
		if rErr != nil {
			uStack.Close(ctx)
			return rep, fmt.Errorf("MakeExecReq uncontended(%d): %w", members, rErr)
		}
		t0 := time.Now()
		sub, sErr := uStack.Coord.Submit(ctx, req)
		uncontendedLat = append(uncontendedLat, time.Since(t0))
		if sErr != nil || sub.Grant == nil {
			uStack.Close(ctx)
			return rep, fmt.Errorf("uncontended Submit(%d)[%d]: %+v err=%v", members, i, sub, sErr)
		}
		if _, cErr := uStack.Coord.CleanupAndClose(ctx, *sub.Grant, contract.TerminationSucceeded); cErr != nil {
			uStack.Close(ctx)
			return rep, fmt.Errorf("uncontended Close(%d)[%d]: %w", members, i, cErr)
		}
	}
	uStack.Close(ctx)
	rep.UncontendedSubmitLatency = MeasureLatencies(uncontendedLat, 50*time.Millisecond)

	// 3b. Bounded concurrent admission.Coordinator + commons.Service + TestDoubleBackend scale run.
	admDir := filepath.Join(workDir, fmt.Sprintf("adm_%d", members))
	caps := contract.ResourceVector{
		CPUMilli:  int64(members) * 1000,
		MemoryMiB: int64(members) * 2048,
	}
	stack, err := OpenWiredStack(
		ctx, admDir,
		fmt.Sprintf("pool-scale-%d", members), "inc-1",
		caps,
		map[string]contract.ResourceProfile{stdProf.ProfileID: stdProf},
		false,
	)
	if err != nil {
		return rep, fmt.Errorf("OpenWiredStack(%d): %w", members, err)
	}
	defer stack.Close(ctx)

	subLat := make([]time.Duration, members)
	e2eLat := make([]time.Duration, members)
	var closedReceipts atomic.Int64
	memAdm, err := MeasureMemory(members, func() error {
		concurrency := min(members, 16)
		ch := make(chan int, members)
		for m := 0; m < members; m++ {
			ch <- m
		}
		close(ch)

		var wg sync.WaitGroup
		var firstErr atomic.Value
		for w := 0; w < concurrency; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for m := range ch {
					swID := fmt.Sprintf("swarm-adm-%d-%02d", members, m%swarmsCount)
					auth := MakeLeaseAuth(
						fmt.Sprintf("pool-scale-%d", members), "inc-1",
						fmt.Sprintf("runner-%02d", m%4), swID, swID,
						fmt.Sprintf("task-%03d", m), fmt.Sprintf("lease-%03d", m),
					)
					t0 := time.Now()
					lwRes, lwErr := stack.Coord.RunLeaseWorker(ctx, admission.LeaseWorkerRunRequest{
						Authority:    auth,
						InvocationID: fmt.Sprintf("inv-scale-%d-%03d", members, m),
						Attempt:      1,
						Profile:      stdProf,
						Spec:         MakeLeaseSpec(admDir, 100, 2048*1024*1024, 60),
						Workspace:    admDir,
					})
					e2eLat[m] = time.Since(t0)
					subLat[m] = lwRes.SubmitLatency
					if lwErr != nil {
						firstErr.CompareAndSwap(nil, lwErr)
						return
					}
					if lwRes.TerminalReceipt == nil || lwRes.TerminalReceipt.FinalState != contract.ExecClosed {
						firstErr.CompareAndSwap(nil, fmt.Errorf("member %d did not close cleanly: %+v", m, lwRes.TerminalReceipt))
						return
					}
					closedReceipts.Add(1)
				}
			}()
		}
		wg.Wait()
		if v := firstErr.Load(); v != nil {
			return v.(error)
		}
		return nil
	})
	if err != nil {
		return rep, fmt.Errorf("admission scale(%d): %w", members, err)
	}

	stEnd, err := stack.Coord.Status(ctx)
	if err != nil {
		return rep, fmt.Errorf("Status(%d): %w", members, err)
	}
	charges, err := stack.Coord.Owner().ListCharges(ctx)
	if err != nil {
		return rep, fmt.Errorf("ListCharges(%d): %w", members, err)
	}
	for _, chg := range charges {
		if chg.ChargeCount != 1 {
			return rep, fmt.Errorf("expected single charge ChargeCount==1, got %d on %s", chg.ChargeCount, chg.CanonKey)
		}
	}

	rep.AdmissionSubmitLatency = MeasureLatencies(subLat, 50*time.Millisecond)
	rep.AdmissionEndToEnd = MeasureLatencies(e2eLat, 0)
	rep.AdmissionMemory = memAdm
	rep.PhysicalLaunches = stack.Backend.TotalExecCount()
	rep.ClosedReceipts = int(closedReceipts.Load())
	rep.SingleChargeCount = len(charges)
	rep.RemainingHeldAfterClose = stEnd.HeldCount + stEnd.RunningCount + stEnd.DrainingCount + stEnd.QuarantinedCount
	rep.Notes = fmt.Sprintf(
		"swarms=%d, prod_2ms_hot_path_target_5ms_met=%t, prod_2ms_timeout_fallbacks=%d/%d (pre_entry=%d mid_call=%d non_timeout=%d), learned_100ms_fallbacks=%d/%d, uncontended_submit_50ms_met=%t, contended_submit_50ms_met=%t",
		swarmsCount, rep.HotPathCogitamus.MeetsTarget,
		rep.ProductionDefaultHotPath.TimeoutFallbackCount, rep.ProductionDefaultHotPath.Samples,
		rep.ProductionDefaultHotPath.PreEntryTimeoutCount, rep.ProductionDefaultHotPath.MidCallTimeoutCount,
		rep.ProductionDefaultHotPath.NonTimeoutFallbackCount,
		rep.LearnedPathConformance.FallbackCount, rep.LearnedPathConformance.Samples,
		rep.UncontendedSubmitLatency.MeetsTarget, rep.AdmissionSubmitLatency.MeetsTarget,
	)

	if rep.PhysicalLaunches != members || rep.ClosedReceipts != members || rep.SingleChargeCount != members || rep.RemainingHeldAfterClose != 0 {
		return rep, fmt.Errorf("scale(%d) accounting mismatch: launches=%d closed=%d charges=%d held=%d",
			members, rep.PhysicalLaunches, rep.ClosedReceipts, rep.SingleChargeCount, rep.RemainingHeldAfterClose)
	}
	return rep, nil
}

func buildScaledSnapshot(base contract.DecisionSnapshot, members int, prof contract.ResourceProfile) contract.DecisionSnapshot {
	s := base.Clone()
	s.SnapshotID = fmt.Sprintf("snap-scale-%d", members)
	s.TriggerEventID = fmt.Sprintf("ev-scale-%d", members)
	s.Workforce = contract.WorkforceCounts{
		Desired:            members,
		Admitted:           members,
		Starting:           0,
		Active:             members,
		Parked:             min(4, members),
		Draining:           0,
		AdditionalOpenings: members,
		MaxMemberSlots:     members*2 + 8,
	}
	s.Pool.Envelope = contract.ResourceVector{
		CPUMilli:  int64(members*2+16) * 1000,
		MemoryMiB: int64(members*2+16) * 2048,
	}
	s.Pool.Used = contract.ResourceVector{
		CPUMilli:  int64(members) * 1000,
		MemoryMiB: int64(members) * 2048,
	}
	s.Pool.Free = contract.ResourceVector{
		CPUMilli:  int64(members+16) * 1000,
		MemoryMiB: int64(members+16) * 2048,
	}

	s.Frontier.ActiveLeases = make([]contract.ActiveLeaseView, members)
	s.Frontier.ReadyTasks = make([]contract.ReadyTaskView, members)
	for i := 0; i < members; i++ {
		s.Frontier.ActiveLeases[i] = contract.ActiveLeaseView{
			TaskName: fmt.Sprintf("active_scale_%03d", i+1), Generation: 1,
			MemberName: fmt.Sprintf("worker-%03d", i+1), MemberRole: contract.RoleWorker,
			SafeYieldPoint: i%10 == 0, Elapsed: 5 * time.Second,
		}
		s.Frontier.ReadyTasks[i] = contract.ReadyTaskView{
			TaskName: fmt.Sprintf("ready_scale_%03d", i+1), Generation: 1,
			RequiredRole: contract.RoleWorker, ProfileID: prof.ProfileID, Vector: prof.Vector,
			DependencyUnlocking: i%8 == 0, CriticalPathWeight: 10 + (i % 5),
		}
	}
	revCount := min(members/4, 16)
	s.Frontier.EligibleReviews = make([]contract.EligibleReviewView, revCount)
	for i := 0; i < revCount; i++ {
		s.Frontier.EligibleReviews[i] = contract.EligibleReviewView{
			ReviewID: fmt.Sprintf("rev-scale-%02d", i+1), TaskName: fmt.Sprintf("rep_task_%02d", i+1),
			Generation: 1, AuthorMember: fmt.Sprintf("worker-%03d", (i%members)+1),
			ProfileID: prof.ProfileID, Vector: prof.Vector, RequiredWitness: 2,
		}
	}
	return s
}

// RunConcurrentDuplicateStress hammers runtime.Service and admission.Coordinator
// (over UDS RunnerClient + in-process) with concurrent duplicate events,
// sequence gaps, out-of-order deliveries, conflicting digests, and start/cancel
// races, verifying zero duplicate launches or double charges.
func RunConcurrentDuplicateStress(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "concurrent_duplicate_event_and_request_stress",
		SectionRef: "Revision 5 §§4, 5, 8.5, 8.6",
		Counts:     make(map[string]int64),
		Latencies:  make(map[string]LatencySummary),
	}

	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		res.Error = fmt.Sprintf("LoadGoldenFixtures: %v", err)
		return res
	}
	stdProf := MakeStdProfile("p-1c-2g", 1000, 2048)

	stack, err := OpenWiredStack(
		ctx, filepath.Join(workDir, "dupstress"),
		"pool-dup-1", "inc-1",
		contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 32768},
		map[string]contract.ResourceProfile{stdProf.ProfileID: stdProf},
		true,
	)
	if err != nil {
		res.Error = fmt.Sprintf("OpenWiredStack: %v", err)
		return res
	}
	defer stack.Close(ctx)

	// Part A: 16 goroutines concurrently deliver duplicate copies of 4 unique TurnEvents
	// plus an out-of-order & gap sequence stream.
	baseSnap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	baseSnap.SwarmID = "swarm-dup-a"
	baseSnap.RootSwarmID = "swarm-dup-a"
	stack.State.SeedFromSnapshot(baseSnap)

	snapB := baseSnap.Clone()
	snapB.SwarmID = "swarm-dup-b"
	snapB.RootSwarmID = "swarm-dup-b"
	stack.State.SeedFromSnapshot(snapB)

	uniqueEvents := make([]contract.TurnEvent, 4)
	for i := 0; i < 4; i++ {
		swID := "swarm-dup-a"
		if i%2 == 1 {
			swID = "swarm-dup-b"
		}
		uniqueEvents[i] = contract.TurnEvent{
			SchemaVersion:      contract.SchemaVersion,
			EventID:            fmt.Sprintf("ev-dup-uniq-%d", i),
			Source:             contract.SourceDriver,
			Runtime:            contract.RuntimeClaude,
			SessionIncarnation: "sess-dup-1",
			SwarmID:            swID,
			RootSwarmID:        swID,
			MemberName:         fmt.Sprintf("worker-%d", i%2),
			MemberRole:         contract.RoleWorker,
			LogicalTurnID:      fmt.Sprintf("turn-%d", i),
			Phase:              contract.PhasePostTurn,
			MonotonicSeq:       uint64(i/2 + 1),
			ObservedAt:         stack.Clock.NowUTC(),
			BootElapsed:        stack.Clock.BootElapsed(),
			Progress:           contract.ProgressDelta{VerifiedCheckpoints: 1},
		}
	}

	const dupRounds = 8 // 4 unique x 8 = 32 concurrent deliveries
	dupLat := make([]time.Duration, 0, len(uniqueEvents)*dupRounds)
	var latMu sync.Mutex
	var wg sync.WaitGroup
	startCh := make(chan struct{})
	var firstErr atomic.Value

	for r := 0; r < dupRounds; r++ {
		for eIdx := range uniqueEvents {
			wg.Add(1)
			go func(ev contract.TurnEvent) {
				defer wg.Done()
				<-startCh
				t0 := time.Now()
				_, oErr := stack.Runtime.ObserveTurnWithResult(ctx, ev)
				d := time.Since(t0)
				latMu.Lock()
				dupLat = append(dupLat, d)
				latMu.Unlock()
				if oErr != nil {
					firstErr.CompareAndSwap(nil, oErr)
				}
			}(uniqueEvents[eIdx])
		}
	}
	close(startCh)
	wg.Wait()
	if v := firstErr.Load(); v != nil {
		res.Error = fmt.Sprintf("concurrent duplicate ObserveTurn failed: %v", v)
		return res
	}

	// Verify gap detection & out-of-order accounting on stream ("claude", "sess-dup-1", "swarm-dup-a", "worker-0").
	gapEv := uniqueEvents[0]
	gapEv.EventID = "ev-dup-gap-6"
	gapEv.MonotonicSeq = 6 // skipped at least 3,4,5 -> >=3 missing events regardless of seq=1 vs seq=2 race order!
	if _, err := stack.Runtime.ObserveTurnWithResult(ctx, gapEv); err != nil {
		res.Error = fmt.Sprintf("gap event failed: %v", err)
		return res
	}
	oooEv := uniqueEvents[0]
	oooEv.EventID = "ev-dup-ooo-3"
	oooEv.MonotonicSeq = 3
	if _, err := stack.Runtime.ObserveTurnWithResult(ctx, oooEv); err != nil {
		res.Error = fmt.Sprintf("out-of-order event failed: %v", err)
		return res
	}

	rtStats := stack.Runtime.Stats()
	if rtStats.DuplicatesSuppressed < uint64(len(uniqueEvents)*(dupRounds-1)) {
		res.Error = fmt.Sprintf("expected >=%d suppressed duplicates, got %d", len(uniqueEvents)*(dupRounds-1), rtStats.DuplicatesSuppressed)
		return res
	}
	if rtStats.Observer.TotalMissingEvents < 3 || rtStats.Observer.OutOfOrderEvents < 1 {
		res.Error = fmt.Sprintf("expected >=3 missing and >=1 out-of-order events, got %+v", rtStats.Observer)
		return res
	}
	for _, rec := range stack.State.Executed() {
		if cnt := stack.State.ExecutionCount(rec.SwarmID, rec.DecisionID, rec.Action.ActionID); cnt != 1 {
			res.Error = fmt.Sprintf("duplicate execution count=%d for %s/%s", cnt, rec.DecisionID, rec.Action.ActionID)
			return res
		}
	}

	// Part B: Two independent UDS RunnerClients slam duplicate identical Submit + conflicting Submit + Cancel vs Start race.
	sockPath := stack.Coord.SocketPath()
	rcA, err := admission.NewRunnerClient(admission.RunnerClientConfig{
		SocketPath: sockPath, RunnerID: "runner-a", Supervisor: stack.Coord.Supervisor(), Clock: stack.Clock,
	})
	if err != nil {
		res.Error = fmt.Sprintf("NewRunnerClient A: %v", err)
		return res
	}
	defer rcA.Close()

	authA := MakeLeaseAuth("pool-dup-1", "inc-1", "runner-a", "swarm-dup-a", "swarm-dup-a", "t-dup-1", "l-dup-1")
	reqDup, err := MakeExecReq(stack.Clock, authA, "inv-dup-1", 1, stdProf, contract.PriorityNormal, false)
	if err != nil {
		res.Error = fmt.Sprintf("MakeExecReq dup: %v", err)
		return res
	}
	reqConflict := reqDup
	reqConflict.RecipeDigest = "9999999999999999999999999999999999999999999999999999999999999999"

	// 1. Concurrent identical Submit storm (12 goroutines at barrier) -> exactly 1 unique ReservationID.
	const subWorkers = 12
	var subWG sync.WaitGroup
	subStart := make(chan struct{})
	grantsSeen := make(chan string, subWorkers)
	var dupSubErr atomic.Value
	for i := 0; i < subWorkers; i++ {
		subWG.Add(1)
		go func() {
			defer subWG.Done()
			<-subStart
			s, sErr := rcA.Owner().Submit(ctx, reqDup)
			if sErr != nil || s.Grant == nil {
				dupSubErr.CompareAndSwap(nil, fmt.Errorf("dup submit failed: sub=%+v err=%v", s, sErr))
				return
			}
			grantsSeen <- s.Grant.ReservationID
		}()
	}
	close(subStart)
	subWG.Wait()
	close(grantsSeen)
	if v := dupSubErr.Load(); v != nil {
		res.Error = v.(error).Error()
		return res
	}

	uniqueRes := make(map[string]struct{})
	grantCount := 0
	for rID := range grantsSeen {
		uniqueRes[rID] = struct{}{}
		grantCount++
	}
	if len(uniqueRes) != 1 || grantCount != subWorkers {
		res.Error = fmt.Sprintf("expected 1 unique reservation across %d concurrent submits, got res=%d count=%d", subWorkers, len(uniqueRes), grantCount)
		return res
	}

	// 2. Concurrent conflicting Submit storm (4 goroutines) + idempotent replay (4 goroutines) -> 4 ErrRequestConflict, same ReservationID.
	var confWG sync.WaitGroup
	confStart := make(chan struct{})
	var conflictCount atomic.Int64
	var replayCount atomic.Int64
	for i := 0; i < 8; i++ {
		confWG.Add(1)
		go func(idx int) {
			defer confWG.Done()
			<-confStart
			if idx%2 == 0 {
				if _, cErr := rcA.Owner().Submit(ctx, reqConflict); errors.Is(cErr, contract.ErrRequestConflict) {
					conflictCount.Add(1)
				}
				return
			}
			if s, sErr := rcA.Owner().Submit(ctx, reqDup); sErr == nil && s.Grant != nil {
				if _, same := uniqueRes[s.Grant.ReservationID]; same {
					replayCount.Add(1)
				}
			}
		}(i)
	}
	close(confStart)
	confWG.Wait()
	if conflictCount.Load() != 4 || replayCount.Load() != 4 {
		res.Error = fmt.Sprintf("expected 4 ErrRequestConflict and 4 idempotent replays, got conflicts=%d replays=%d", conflictCount.Load(), replayCount.Load())
		return res
	}

	// Race TryConsumeStart vs CancelOrSeal across 8 goroutines -> at most 1 launch!
	var raceGrant contract.ComputeGrant
	for rID := range uniqueRes {
		_ = rID
	}
	rec, found, err := stack.Coord.Owner().GetExecution(ctx, reqDup.Key)
	if err != nil || !found || rec.Grant == nil {
		res.Error = fmt.Sprintf("GetExecution failed: found=%v err=%v", found, err)
		return res
	}
	raceGrant = *rec.Grant
	ps, err := stack.Coord.Supervisor().PrepareScope(ctx, raceGrant)
	if err != nil {
		res.Error = fmt.Sprintf("PrepareScope race: %v", err)
		return res
	}

	var raceWG sync.WaitGroup
	raceStart := make(chan struct{})
	var authSuccess atomic.Int64
	var authStart contract.StartAuthorization
	var authStartMu sync.Mutex
	for i := 0; i < 8; i++ {
		raceWG.Add(1)
		go func(idx int) {
			defer raceWG.Done()
			<-raceStart
			if idx%2 == 0 {
				a, aErr := stack.Coord.Supervisor().Gate().TryConsumeStart(ctx, contract.StartAuthorizationRequest{
					Caller: contract.CallerSupervisor, Key: raceGrant.Key,
					OwnerEpoch: raceGrant.OwnerEpoch, ReservationID: raceGrant.ReservationID,
					FenceToken: raceGrant.FenceToken, ScopeName: raceGrant.ScopeName, BootID: raceGrant.BootID,
				})
				if aErr == nil && a.Authorized {
					authSuccess.Add(1)
					authStartMu.Lock()
					authStart = a
					authStartMu.Unlock()
				}
			} else {
				_, _, _ = stack.Coord.Supervisor().Gate().CancelOrSeal(ctx, raceGrant.Key, contract.TerminationCancelled)
			}
		}(i)
	}
	close(raceStart)
	raceWG.Wait()
	if authSuccess.Load() > 1 {
		res.Error = fmt.Sprintf("one-time start consumed %d times (>1)", authSuccess.Load())
		return res
	}
	if authSuccess.Load() == 1 {
		_, _ = stack.Coord.Supervisor().Launch(ctx, ps, authStart)
	}
	if _, err := stack.Coord.CleanupAndClose(ctx, raceGrant, contract.TerminationSucceeded); err != nil {
		res.Error = fmt.Sprintf("CleanupAndClose after race: %v", err)
		return res
	}
	if stack.Backend.ExecCount(raceGrant.ScopeName) > 1 {
		res.Error = fmt.Sprintf("expected <=1 physical launch, got %d", stack.Backend.ExecCount(raceGrant.ScopeName))
		return res
	}
	if charges, cErr := stack.Coord.Owner().ListCharges(ctx); cErr != nil || len(charges) != 1 || charges[0].ChargeCount != 1 {
		res.Error = fmt.Sprintf("expected exact 1 single charge, got %+v err=%v", charges, cErr)
		return res
	}

	res.Passed = true
	res.Counts["concurrent_turn_deliveries"] = int64(len(uniqueEvents) * dupRounds)
	res.Counts["duplicates_suppressed"] = int64(rtStats.DuplicatesSuppressed)
	res.Counts["missing_events_detected"] = int64(rtStats.Observer.TotalMissingEvents)
	res.Counts["conflict_rejections"] = conflictCount.Load()
	res.Counts["physical_launches"] = int64(stack.Backend.ExecCount(raceGrant.ScopeName))
	res.Latencies["concurrent_duplicate_turn"] = MeasureLatencies(dupLat, 0)
	res.Details = "concurrent duplicate turns/submits, conflict detection, gap detection, and start-vs-cancel race enforced at-most-once launch & single charge"
	return res
}

// Keep unused import check happy if supervisor is referenced only via TestDoubleBackend.
var _ = supervisor.NewTestDoubleBackend
