package swarm

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestJevBenchmarkIsolationHelpers(t *testing.T) {
	if !isBenchmarkSoakTitle("[BENCHMARK-SOAK] 400-agent burst") {
		t.Fatal("expected [BENCHMARK-SOAK] prefix to be detected")
	}
	if !isBenchmarkSoakTitle("  [BENCHMARK-SOAK] padded") {
		t.Fatal("expected trimmed [BENCHMARK-SOAK] prefix to be detected")
	}
	if isBenchmarkSoakTitle("normal production swarm") {
		t.Fatal("did not expect normal title to be detected as benchmark soak")
	}
	if isBenchmarkSoakTitle("Benchmark flood and churn in production") {
		t.Fatal("did not expect ordinary Benchmark word without [BENCHMARK-SOAK] prefix to be detected")
	}

	t.Setenv("NECTERE_JEV_SOURCE", "benchmark")
	if !isBenchmarkJevEnv() {
		t.Fatal("expected NECTERE_JEV_SOURCE=benchmark to be detected")
	}
	t.Setenv("NECTERE_JEV_SOURCE", "BENCHMARK")
	if !isBenchmarkJevEnv() {
		t.Fatal("expected case-insensitive NECTERE_JEV_SOURCE=BENCHMARK to be detected")
	}
	t.Setenv("NECTERE_JEV_SOURCE", "  benchmark  ")
	if !isBenchmarkJevEnv() {
		t.Fatal("expected trimmed NECTERE_JEV_SOURCE=benchmark to be detected")
	}
	t.Setenv("NECTERE_JEV_SOURCE", "live")
	if isBenchmarkJevEnv() {
		t.Fatal("did not expect NECTERE_JEV_SOURCE=live to be detected as benchmark")
	}
	t.Setenv("NECTERE_JEV_SOURCE", "")
	if isBenchmarkJevEnv() {
		t.Fatal("did not expect empty NECTERE_JEV_SOURCE to be detected as benchmark")
	}
}

func TestJevOnInitSwarmSkipsLiveForBenchmarkSoakTitle(t *testing.T) {
	t.Setenv("NECTERE_JEV_SOURCE", "")

	m := &Manager{}
	liveState := &jevHookState{
		mgr:    m,
		events: make(chan jevAsyncEvent, 8),
	}
	m.jevState.Store(liveState)

	m.jevOnInitSwarm(&SwarmSnapshot{
		SwarmID:     "swm-bench-1",
		Title:       "[BENCHMARK-SOAK] 400-agent burst",
		GoalPurpose: "soak test",
		Tasks:       map[string]*TaskRecord{"t1": {Name: "t1"}},
	})

	if got := len(liveState.events); got != 0 {
		t.Fatalf("expected 0 events enqueued to live jevState, got %d", got)
	}

	tel := m.telemetryStore().snapshot(DissentTriageTrialConfig{})
	if got := tel.BySource[DecisionTrafficSourceLive].Eligible; got != 0 {
		t.Fatalf("expected 0 live eligible decisions, got %d", got)
	}
	stressCounters := tel.BySource[DecisionTrafficSourceStress]
	if stressCounters.Eligible != 1 || stressCounters.Isolated != 1 {
		t.Fatalf("expected stress eligible=1 isolated=1, got %+v", stressCounters)
	}
	if _, src := m.lookupSwarmSourceState("swm-bench-1"); src != DecisionTrafficSourceStress {
		t.Fatalf("expected cached swarm source %q, got %q", DecisionTrafficSourceStress, src)
	}
}

func TestJevOnInitSwarmSkipsLiveForBenchmarkEnv(t *testing.T) {
	t.Setenv("NECTERE_JEV_SOURCE", "benchmark")

	m := &Manager{}
	liveState := &jevHookState{
		mgr:    m,
		events: make(chan jevAsyncEvent, 8),
	}
	m.jevState.Store(liveState)

	m.jevOnInitSwarm(&SwarmSnapshot{
		SwarmID:     "swm-bench-env-1",
		Title:       "ordinary title",
		GoalPurpose: "soak test",
		Tasks:       map[string]*TaskRecord{"t1": {Name: "t1"}},
	})

	if got := len(liveState.events); got != 0 {
		t.Fatalf("expected 0 events enqueued to live jevState, got %d", got)
	}

	tel := m.telemetryStore().snapshot(DissentTriageTrialConfig{})
	if got := tel.BySource[DecisionTrafficSourceLive].Eligible; got != 0 {
		t.Fatalf("expected 0 live eligible decisions, got %d", got)
	}
	stressCounters := tel.BySource[DecisionTrafficSourceStress]
	if stressCounters.Eligible != 1 || stressCounters.Isolated != 1 {
		t.Fatalf("expected stress eligible=1 isolated=1, got %+v", stressCounters)
	}
	if _, src := m.lookupSwarmSourceState("swm-bench-env-1"); src != DecisionTrafficSourceStress {
		t.Fatalf("expected cached swarm source %q, got %q", DecisionTrafficSourceStress, src)
	}
}

func TestJevEvaluationSkipsNonIsolatedBenchmarkDispatch(t *testing.T) {
	t.Setenv("NECTERE_JEV_SOURCE", "")

	var liveCalls atomic.Int32
	runner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(_ context.Context, _ decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			liveCalls.Add(1)
			return choiceResp("action", "none", 0.90, nil), nil
		},
	}, nil)

	st := &jevHookState{
		runner:         runner,
		isolated:       false,
		swarmPlans:     make(map[string][]*jevPlanLintEntry),
		batchPlans:     make(map[string][]*jevBatchPlanEntry),
		costRouters:    make(map[jevTaskKey]*jevCostRouterEntry),
		dagReflexes:    make(map[jevTaskKey][]*jevDAGReflexEntry),
		bbHazards:      make(map[string][]*jevDAGReflexEntry),
		dissentTriages: make(map[jevTaskKey]*jevDissentEntry),
		branchByTask:   make(map[jevTaskKey]*jevBranchEntry),
		branchByChild:  make(map[string]*jevBranchEntry),
		childInfo:      make(map[string]*jevChildMeta),
		memberTasks:    make(map[string]string),
		taskAssignees:  make(map[jevTaskKey]string),
		specWinners:    make(map[string]string),
	}

	// 1. [BENCHMARK-SOAK] title skipped across init and create_tasks on non-isolated state.
	st.handleInitSwarm(&jevInitSwarmPayload{
		swarmID:        "swm-bench-eval-1",
		title:          "[BENCHMARK-SOAK] eval guard",
		nodeCount:      3,
		depth:          1,
		parentSwarmID:  "swm-parent",
		parentTaskName: "p1",
	}, DecisionTrafficSourceLive)
	if len(st.swarmPlans["swm-bench-eval-1"]) != 0 || st.childInfo["swm-bench-eval-1"] != nil {
		t.Fatalf("expected handleInitSwarm to skip non-isolated benchmark dispatch")
	}

	st.handleCreateTasks(&jevCreateTasksPayload{
		ctx: jevBatchContext{
			swarmID: "swm-bench-eval-1",
			title:   "[BENCHMARK-SOAK] eval guard",
		},
		tasks: []jevTaskCreateItem{{name: "t1"}},
	}, DecisionTrafficSourceLive)
	if len(st.batchPlans["swm-bench-eval-1"]) != 0 || len(st.costRouters) != 0 {
		t.Fatalf("expected handleCreateTasks to skip non-isolated benchmark dispatch")
	}

	// 2. NECTERE_JEV_SOURCE=benchmark skipped across report, witness, and blackboard handlers.
	t.Setenv("NECTERE_JEV_SOURCE", "benchmark")
	st.handleReportWork(&jevReportSignal{
		swarmID:     "swm-bench-eval-env",
		taskName:    "t1",
		caller:      "w1",
		workOutcome: nex.WorkCompleted,
	}, DecisionTrafficSourceLive)
	if len(st.dagReflexes) != 0 || len(st.memberTasks) != 0 {
		t.Fatalf("expected handleReportWork to skip non-isolated benchmark env dispatch")
	}

	st.handleWitnessReview(&jevWitnessSignal{
		swarmID:          "swm-bench-eval-env",
		taskName:         "t1",
		witness:          "v1",
		effectiveDissent: true,
		isBlockPolicy:    true,
	}, DecisionTrafficSourceLive)
	if len(st.dissentTriages) != 0 {
		t.Fatalf("expected handleWitnessReview to skip non-isolated benchmark env dispatch")
	}

	st.handleBlackboardPut(&BlackboardEntry{
		ID:      "bb-1",
		SwarmID: "swm-bench-eval-env",
		Kind:    BlackboardKindHazard,
		Title:   "hazard",
		Body:    "test",
	}, DecisionTrafficSourceLive)
	if len(st.bbHazards) != 0 {
		t.Fatalf("expected handleBlackboardPut to skip non-isolated benchmark env dispatch")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	noErr(t, runner.Flush(ctx), "runner.Flush")
	wantEq(t, liveCalls.Load(), int32(0), "non-isolated runner must receive 0 calls for benchmark dispatch")

	// 3. Isolated jevHookState DOES execute under NECTERE_JEV_SOURCE=benchmark and [BENCHMARK-SOAK].
	var isoCalls atomic.Int32
	isoRunner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(_ context.Context, _ decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			isoCalls.Add(1)
			return choiceResp("action", "none", 0.90, nil), nil
		},
	}, nil)
	isoSt := &jevHookState{
		runner:         isoRunner,
		isolated:       true,
		swarmPlans:     make(map[string][]*jevPlanLintEntry),
		batchPlans:     make(map[string][]*jevBatchPlanEntry),
		costRouters:    make(map[jevTaskKey]*jevCostRouterEntry),
		dagReflexes:    make(map[jevTaskKey][]*jevDAGReflexEntry),
		bbHazards:      make(map[string][]*jevDAGReflexEntry),
		dissentTriages: make(map[jevTaskKey]*jevDissentEntry),
		branchByTask:   make(map[jevTaskKey]*jevBranchEntry),
		branchByChild:  make(map[string]*jevBranchEntry),
		childInfo:      make(map[string]*jevChildMeta),
		memberTasks:    make(map[string]string),
		taskAssignees:  make(map[jevTaskKey]string),
		specWinners:    make(map[string]string),
	}
	isoSt.handleInitSwarm(&jevInitSwarmPayload{
		swarmID:   "swm-bench-iso-1",
		title:     "[BENCHMARK-SOAK] isolated eval",
		nodeCount: 2,
	}, DecisionTrafficSourceStress)
	if len(isoSt.swarmPlans["swm-bench-iso-1"]) != 1 {
		t.Fatalf("expected isolated handleInitSwarm to enqueue plan_lint")
	}
	noErr(t, isoRunner.Flush(ctx), "isoRunner.Flush")
	wantTrue(t, isoCalls.Load() > 0, "expected isolated runner to process benchmark dispatch")
}

type fastBreakerMockTransport struct {
	*jevMockTransport
}

func (f *fastBreakerMockTransport) IsFast() bool { return true }

func newTestJevRunnerWithBreaker(t *testing.T, calls *atomic.Int32, failWith error, activeHooks ...string) *decisions.ShadowRunner {
	t.Helper()
	inner := &fastBreakerMockTransport{
		jevMockTransport: &jevMockTransport{
			fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
				if calls != nil {
					calls.Add(1)
				}
				if failWith != nil {
					return decisions.CreateDecisionResponse{}, failWith
				}
				return defaultJevAnswerTransport(nil, nil).CreateDecision(ctx, req)
			},
		},
	}
	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.DBPath = filepath.Join(t.TempDir(), decisions.ShadowDBFileName)
	cfg.Transport = decisions.NewCircuitBreakerTransport(inner, 1, time.Minute)
	cfg.MaxQPS = -1
	cfg.MaxConcurrency = 2
	cfg.QueueCap = 512
	cfg.ABSampleRate = 0.20
	cfg.CallTimeout = 2 * time.Second
	if len(activeHooks) > 0 {
		cfg.ActiveHooksSet = true
		cfg.ActiveHooks = activeHooks
	}
	r, err := decisions.NewShadowRunner(cfg)
	noErr(t, err, "NewShadowRunner")
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func TestJevBenchmarkIsolation_AllEntrypointsAndLiveDBCircuitBreaker(t *testing.T) {
	clearDecisionsPolicyEnv(t)
	t.Setenv(EnvTaperMode, TaperModeOff)
	t.Setenv(EnvTaperStartRoutingEnabled, "false")

	t.Run("BenchmarkSoakTitle_IsolatedWithoutIsolatedRunner", func(t *testing.T) {
		t.Setenv("NECTERE_JEV_SOURCE", "")

		var liveCalls atomic.Int32
		liveRunner := newTestJevRunnerWithBreaker(t, &liveCalls, errors.New("injected live breaker failure"), decisions.HookCostRouter)
		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()

		// Create [BENCHMARK-SOAK] swarm BEFORE SetJevRunner and also clear detected source cache
		// to verify uncached title detection across all jev_events.go entrypoints.
		fBench := h.initSwarm("conv-coord-bsoak-noiso", "[BENCHMARK-SOAK] 400-agent burst", "Synthetic soak load")
		bw := fBench.spawn("w1", RoleWorker, "")
		bv := fBench.spawn("v1", RoleVerifier, "")
		if st := h.mgr.lookupDecisionsState(); st != nil {
			st.mu.Lock()
			delete(st.swarmDetectedSources, fBench.id)
			st.mu.Unlock()
		}

		h.mgr.SetJevRunner(liveRunner)
		h.mgr.SetDecisionsRunner(liveRunner)

		wantTrue(t, !h.mgr.CanJevRouteCostTier(fBench.id), "CanJevRouteCostTier must be false for [BENCHMARK-SOAK] without isolated runner")
		fBench.task("tb1", "Soak task 1")
		fBench.task("tb2", "Soak task 2")
		fBench.task("tb3", "Soak task 3")
		fBench.claim("tb1", bw.Name)
		fBench.report(bw.Name, "tb1", "soak output")
		fBench.review(bv.Name, "tb1", true, "soak blocking dissent")
		_, err := h.mgr.PutBlackboardEntry(context.Background(), PutBlackboardRequest{
			SwarmID: fBench.id, CallerConvID: bw.ConversationID,
			Kind: BlackboardKindHazard, Domain: "soak", Title: "Soak hazard", Body: "Synthetic hazard",
		})
		noErr(t, err, "PutBlackboardEntry benchmark")

		// Cover jevOnAttentionResolved, jevEnqueueAttentionResolvedLocked, and jevEnqueueBypassedLocked.
		h.mgr.jevOnAttentionResolved(fBench.id, "ev-attn-1", EscalationKindReworkExhausted, "tb1", true, true)
		ls := fBench.live()
		ls.mu.Lock()
		h.mgr.jevEnqueueAttentionResolvedLocked(ls, "ev-attn-2", EscalationKindReworkExhausted, "tb1", false)
		h.mgr.jevEnqueueBypassedLocked(ls, "tb1", []string{"tb2"})
		ls.mu.Unlock()

		fBench.resolve("tb1", "incomplete", "blocking dissent")
		fBench.resolve("tb2", "skip", "skipped soak task")
		fBench.claim("tb3", bw.Name)
		fBench.complete("tb3", bw.Name, bv.Name, "clean soak task")
		fBench.finish(SwarmStatusCompleted, true)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks benchmark")
		noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories benchmark")
		noErr(t, liveRunner.Flush(ctx), "liveRunner.Flush benchmark")

		wantEq(t, liveCalls.Load(), int32(0), "live CircuitBreakerTransport must see 0 calls from [BENCHMARK-SOAK]")
		wantTrue(t, !liveRunner.CircuitOpen(), "live CircuitBreakerTransport must remain closed")
		stats := liveRunner.Stats()
		wantEq(t, stats.Enqueued, uint64(0), "live runner queue untouched")

		liveRows, err := liveRunner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
		noErr(t, err, "live ListJoinedEvaluations")
		wantEq(t, len(liveRows), 0, "live jev_shadow.db must have 0 rows from [BENCHMARK-SOAK]")

		tel := h.mgr.DecisionsTelemetry()
		wantEq(t, tel.BySource[DecisionTrafficSourceLive].Eligible, uint64(0), "live telemetry eligible must stay 0")
		stressC := tel.BySource[DecisionTrafficSourceStress]
		wantTrue(t, stressC.Eligible > 0 && stressC.Isolated > 0 && stressC.Submitted == 0,
			"expected stress eligible>0 isolated>0 submitted=0, got %+v", stressC)
	})

	t.Run("BenchmarkEnv_IsolatedToStressRunnerAndDB", func(t *testing.T) {
		t.Setenv("NECTERE_JEV_SOURCE", "benchmark")

		var liveCalls atomic.Int32
		var isoCalls atomic.Int32
		liveRunner := newTestJevRunnerWithBreaker(t, &liveCalls, errors.New("live breaker must not trip"), decisions.HookCostRouter)
		isoRunner := newTestJevRunnerWithBreaker(t, &isoCalls, nil, decisions.HookCostRouter)

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()

		h.mgr.SetJevRunner(liveRunner)
		h.mgr.SetDecisionsRunner(liveRunner)
		h.mgr.SetIsolatedDecisionsRunner(isoRunner)

		// Ordinary title under NECTERE_JEV_SOURCE=benchmark must isolate completely to Stress lane.
		fEnv := h.initSwarm("conv-coord-benv-iso", "Ordinary Feature Title", "Normal goal under benchmark env")
		w := fEnv.spawn("w1", RoleWorker, "")
		v := fEnv.spawn("v1", RoleVerifier, "")

		wantTrue(t, h.mgr.CanJevRouteCostTier(fEnv.id), "CanJevRouteCostTier true when isoRunner has cost_router active")
		fEnv.task("t1", "Benchmark env task 1")
		fEnv.task("t2", "Benchmark env task 2")
		fEnv.task("t3", "Benchmark env task 3")
		fEnv.claim("t1", w.Name)
		fEnv.report(w.Name, "t1", "completed work")
		fEnv.review(v.Name, "t1", true, "blocking defect")
		_, err := h.mgr.PutBlackboardEntry(context.Background(), PutBlackboardRequest{
			SwarmID: fEnv.id, CallerConvID: w.ConversationID,
			Kind: BlackboardKindHazard, Domain: "bench", Title: "Hazard", Body: "Detail",
		})
		noErr(t, err, "PutBlackboardEntry benchmark env")

		h.mgr.jevOnAttentionResolved(fEnv.id, "ev-env-1", EscalationKindReworkExhausted, "t1", true, true)
		ls := fEnv.live()
		ls.mu.Lock()
		h.mgr.jevEnqueueAttentionResolvedLocked(ls, "ev-env-2", EscalationKindReworkExhausted, "t1", false)
		h.mgr.jevEnqueueBypassedLocked(ls, "t1", []string{"t2"})
		ls.mu.Unlock()

		fEnv.resolve("t1", "incomplete", "blocking defect")
		fEnv.resolve("t2", "skip", "skipped benchmark env task")
		fEnv.claim("t3", w.Name)
		fEnv.complete("t3", w.Name, v.Name, "clean benchmark env task")
		fEnv.finish(SwarmStatusCompleted, true)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks benchmark env")
		noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories benchmark env")
		noErr(t, liveRunner.Flush(ctx), "liveRunner.Flush benchmark env")
		noErr(t, isoRunner.Flush(ctx), "isoRunner.Flush benchmark env")

		wantEq(t, liveCalls.Load(), int32(0), "live CircuitBreakerTransport must receive 0 calls under NECTERE_JEV_SOURCE=benchmark")
		wantTrue(t, !liveRunner.CircuitOpen(), "live CircuitBreakerTransport must remain closed")
		wantEq(t, liveRunner.Stats().Enqueued, uint64(0), "live runner queue untouched")

		liveRows, err := liveRunner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
		noErr(t, err, "live ListJoinedEvaluations")
		wantEq(t, len(liveRows), 0, "live jev_shadow.db must remain empty")

		wantTrue(t, isoCalls.Load() > 0, "isolated Stress runner must handle benchmark env traffic")
		isoRows, err := isoRunner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
		noErr(t, err, "iso ListJoinedEvaluations")
		wantTrue(t, len(isoRows) > 0, "expected rows in isolated jev_shadow.db")
		var sawStressTag bool
		for _, row := range isoRows {
			if row.Observation.SwarmID != fEnv.id {
				t.Fatalf("unexpected swarmID in isolated db: %s", row.Observation.SwarmID)
			}
			if row.Outcome != nil && strings.Contains(row.Outcome.Notes, "source=stress") && strings.Contains(row.Outcome.Notes, "traffic_source=stress") {
				sawStressTag = true
			}
		}
		wantTrue(t, sawStressTag, "expected source=stress traffic_source=stress in isolated outcomes")

		tel := h.mgr.DecisionsTelemetry()
		wantEq(t, tel.BySource[DecisionTrafficSourceLive].Eligible, uint64(0), "live telemetry eligible must stay 0")
		stressC := tel.BySource[DecisionTrafficSourceStress]
		wantTrue(t, stressC.Eligible > 0 && stressC.Isolated > 0 && stressC.Submitted > 0 && stressC.Labeled > 0,
			"expected stress eligible/isolated/submitted/labeled > 0, got %+v", stressC)
	})

	t.Run("OrdinaryBenchmarkWordWithoutPrefixStaysLive", func(t *testing.T) {
		t.Setenv("NECTERE_JEV_SOURCE", "")

		var liveCalls atomic.Int32
		var isoCalls atomic.Int32
		liveRunner := newTestJevRunnerWithBreaker(t, &liveCalls, nil, decisions.HookCostRouter)
		isoRunner := newTestJevRunnerWithBreaker(t, &isoCalls, nil, decisions.HookCostRouter)

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetJevRunner(liveRunner)
		h.mgr.SetDecisionsRunner(liveRunner)
		h.mgr.SetIsolatedDecisionsRunner(isoRunner)

		fLive := h.initSwarm("conv-coord-live-benchword", "Benchmark flood and churn in production", "Live performance work")
		w := fLive.spawn("w1", RoleWorker, "")
		v := fLive.spawn("v1", RoleVerifier, "")
		fLive.task("tl1", "Optimize handler")
		fLive.claim("tl1", w.Name)
		fLive.complete("tl1", w.Name, v.Name, "done")
		fLive.finish(SwarmStatusCompleted, true)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks live")
		noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories live")
		noErr(t, liveRunner.Flush(ctx), "liveRunner.Flush")
		noErr(t, isoRunner.Flush(ctx), "isoRunner.Flush")

		wantTrue(t, liveCalls.Load() > 0, "ordinary title mentioning Benchmark must stay on live runner")
		wantEq(t, isoCalls.Load(), int32(0), "ordinary title mentioning Benchmark must not hit isolated runner")

		tel := h.mgr.DecisionsTelemetry()
		wantTrue(t, tel.BySource[DecisionTrafficSourceLive].Eligible > 0, "expected live telemetry > 0")
		wantEq(t, tel.BySource[DecisionTrafficSourceStress].Eligible, uint64(0), "expected stress telemetry == 0")
	})
}
