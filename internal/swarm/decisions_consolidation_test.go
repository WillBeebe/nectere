package swarm

import (
	"context"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func clearDecisionsPolicyEnv(t *testing.T) {
	t.Helper()
	t.Setenv(decisions.EnvActiveHooks, "")
	t.Setenv("NECTERE_DECISIONS_ACTIVE_HOOKS", "")
	t.Setenv(decisions.EnvDissentRejectMinConf, "")
	t.Setenv("NECTERE_DECISIONS_DISSENT_REJECT_MIN_CONF", "")
	t.Setenv(decisions.EnvDAGReflexMinConf, "")
	t.Setenv("NECTERE_DECISIONS_DAG_REFLEX_MIN_CONF", "")
	t.Setenv(EnvDissentShadowTrial, "")
	t.Setenv(EnvDecisionsDissentShadowTrial, "")
}

func countDissentBoardNotices(t *testing.T, f *swarmFixture) (jevCount, bridgeCount int) {
	t.Helper()
	board, _, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 500)
	noErr(t, err, "ReadBoard")
	for _, e := range board {
		if e.Action == jevAdvisoryAction && e.Meta["hook"] == decisions.HookDissentTriage {
			jevCount++
		}
		if e.Action == DecisionAdvisoryAction && e.Meta["hook"] == decisions.HookDissentTriage {
			bridgeCount++
		}
	}
	return jevCount, bridgeCount
}

func TestDecisionsPolicy_ClassifyDecisionTrafficSource(t *testing.T) {
	cases := []struct {
		name string
		ctx  DecisionTrafficContext
		want string
	}{
		{
			name: "live_normal",
			ctx: DecisionTrafficContext{
				SwarmID:     "swm-prod-42",
				Title:       "Consolidate Nectere Decisions",
				GoalPurpose: "Isolate stress bursts and track outcomes",
			},
			want: DecisionTrafficSourceLive,
		},
		{
			name: "live_avoids_substring_false_positives",
			ctx: DecisionTrafficContext{
				SwarmID:     "swm-workbench-1",
				Title:       "Brainstorm workbench UI and replay log docs",
				GoalPurpose: "Document audio replay buffer and stormproof layout",
			},
			want: DecisionTrafficSourceLive,
		},
		{
			name: "replay_by_run_id",
			ctx: DecisionTrafficContext{
				SwarmID: "swm-prod-1",
				RunID:   "replay:batch-2026-12-14",
			},
			want: DecisionTrafficSourceReplay,
		},
		{
			name: "replay_by_decision_id",
			ctx: DecisionTrafficContext{
				SwarmID:    "swm-prod-1",
				DecisionID: "jev-replay-cost_router-7",
			},
			want: DecisionTrafficSourceReplay,
		},
		{
			name: "replay_by_swarm_id",
			ctx: DecisionTrafficContext{
				SwarmID: "swm-replay-srv-1",
				Title:   "Server Replay Swarm",
			},
			want: DecisionTrafficSourceReplay,
		},
		{
			name: "stress_by_saturation_title",
			ctx: DecisionTrafficContext{
				SwarmID: "swm-abc",
				Title:   "[stress] Full Saturation 420x",
			},
			want: DecisionTrafficSourceStress,
		},
		{
			name: "stress_by_soak_goal",
			ctx: DecisionTrafficContext{
				SwarmID:     "swm-def",
				Title:       "Wave 2 Gate",
				GoalPurpose: "[decisions:soak] Depth-8 recursive soak gate",
			},
			want: DecisionTrafficSourceStress,
		},
		{
			name: "stress_by_explicit_source",
			ctx: DecisionTrafficContext{
				SwarmID:     "swm-ghi",
				GoalPurpose: "Run scale_test fanout traffic_source=stress",
			},
			want: DecisionTrafficSourceStress,
		},
		{
			name: "large_project_with_ordinary_stress_vocabulary_is_live",
			ctx: DecisionTrafficContext{
				SwarmID:   "swm-fanout",
				Title:     "Benchmark flood and churn in production",
				TaskCount: 420,
			},
			want: DecisionTrafficSourceLive,
		},
		{
			name: "explicit_live_overrides_stress_keywords",
			ctx: DecisionTrafficContext{
				ExplicitSource: DecisionTrafficSourceLive,
				SwarmID:        "swm-stress-01",
				Title:          "Stress Benchmark 420x",
				TaskCount:      420,
			},
			want: DecisionTrafficSourceLive,
		},
		{
			name: "explicit_stress_overrides_normal_title",
			ctx: DecisionTrafficContext{
				ExplicitSource: DecisionTrafficSourceStress,
				SwarmID:        "swm-normal-1",
				Title:          "Normal Feature",
			},
			want: DecisionTrafficSourceStress,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyDecisionTrafficSource(tc.ctx)
			wantEq(t, got, tc.want, tc.name)
		})
	}
}

func TestDecisionsIsolation_ReplayAndStressNeverConsumeLiveQueueQuotaOrBreaker(t *testing.T) {
	clearDecisionsPolicyEnv(t)

	var liveTransportCalls atomic.Int32
	var remoteCalls atomic.Int32

	liveTr := &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			liveTransportCalls.Add(1)
			if _, ok := req.Questions["cost_tier"]; ok {
				return choiceResp("cost_tier", CostTierComplex, 0.91, nil), nil
			}
			if _, ok := req.Questions["triage_action"]; ok {
				return choiceResp("triage_action", "reject_or_abort", 0.88, nil), nil
			}
			if _, ok := req.Questions["action"]; ok {
				return choiceResp("action", "rewire", 0.85, nil), nil
			}
			return choiceResp("route", "fast", 0.90, nil), nil
		},
	}
	liveRunner := newTestDecisionRunner(t, liveTr, func(cfg *decisions.Config) {
		cfg.ActiveHooksSet = true
		cfg.ActiveHooks = []string{decisions.HookCostRouter, decisions.HookDAGReflex}
		cfg.QueueCap = 8
		cfg.CircuitBreakerFailures = 1
	})

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	taperNoStart := DefaultDynamicModelPolicy()
	taperNoStart.StartRoutingEnabled = false
	h.mgr.SetDynamicModelPolicy(&taperNoStart)

	h.mgr.SetJevRunner(liveRunner)
	h.mgr.SetDecisionsRunner(liveRunner)
	h.mgr.SetRemoteDecisionEvaluator(&mockRemoteDecisionEval{
		fn: func(_ context.Context, _ string, _ decisions.PromptSpec, _ decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
			remoteCalls.Add(1)
			return decisions.SyncDecisionResult{
				Response:   choiceResp("cost_tier", CostTierCritical, 0.90, nil),
				DecisionID: "rem-1",
				UsedModel:  decisions.DefaultModel,
			}, "peer-remote", nil
		},
	})

	// 1. Stress swarm isolated before live queue, QPS limiter, or circuit breaker.
	stressSwarm := h.initSwarm("conv-coord-stress", "[stress] Full Saturation Stress 420x", "Synthetic burst")
	sw := stressSwarm.spawn("w1", RoleWorker, "")
	sv := stressSwarm.spawn("v1", RoleVerifier, "")
	stressSwarm.task("ts1", "Synthetic stress task")
	stressSwarm.claim("ts1", sw.Name)
	stressSwarm.report(sw.Name, "ts1", "stress output")
	stressSwarm.review(sv.Name, "ts1", true, "stress dissent")
	_, err := h.mgr.PutBlackboardEntry(context.Background(), PutBlackboardRequest{
		SwarmID: stressSwarm.id, CallerConvID: sw.ConversationID,
		Kind: BlackboardKindHazard, Domain: "stress", Title: "Burst hazard", Body: "Synthetic hazard",
	})
	noErr(t, err, "PutBlackboardEntry stress")

	wantTrue(t, !h.mgr.CanJevRouteCostTier(stressSwarm.id), "CanJevRouteCostTier must be false for isolated stress swarm")

	stressCost := h.mgr.EvaluateCostTier(context.Background(), stressSwarm.id, decisions.CostRouterInput{
		TaskName:    "ts_direct",
		Purpose:     "Direct cost check on stress swarm",
		CurrentTier: CostTierStandard,
	})
	wantTrue(t, !stressCost.Applied && stressCost.CostTier == CostTierStandard && stressCost.Source == "isolated:stress",
		"expected isolated stress cost_tier fail-open, got %+v", stressCost)
	wantTrue(t, !h.mgr.TriggerDAGReflexAsync(stressSwarm.id, decisions.DAGReflexInput{NodeID: "ts1", TriggerEvent: "task_failed"}),
		"stress dag_reflex must not launch on live runner")
	wantTrue(t, !h.mgr.TriggerDissentTriageAsync(stressSwarm.id, decisions.DissentTriageInput{TaskName: "ts1", Witness: sv.Name}),
		"stress dissent_triage must not launch on live runner")

	// 2. Explicit replay swarm & replay DecisionEvalRequest also isolated before live capacity.
	replaySwarm := h.initSwarm("conv-coord-replay", "[replay] Historical Audit", "Inspect historical swarm")
	h.mgr.SetSwarmDecisionSource(replaySwarm.id, DecisionTrafficSourceReplay)
	wantEq(t, h.mgr.SwarmDecisionSource(replaySwarm.id), DecisionTrafficSourceReplay, "explicit replay source")
	wantTrue(t, !h.mgr.CanJevRouteCostTier(replaySwarm.id), "CanJevRouteCostTier must be false for isolated replay swarm")

	replayCost := h.mgr.EvaluateCostTier(context.Background(), replaySwarm.id, decisions.CostRouterInput{
		TaskName:    "tr1",
		Purpose:     "Replay task",
		CurrentTier: CostTierStandard,
	})
	wantTrue(t, !replayCost.Applied && replayCost.Source == "isolated:replay", "expected isolated:replay, got %+v", replayCost)

	replayEval, err := h.mgr.EvaluateDecision(context.Background(), DecisionEvalRequest{
		Hook:  "custom_route",
		Input: "Route replay decision",
		Meta:  decisions.ShadowMeta{RunID: "replay", DecisionID: "replay-custom-1"},
		Questions: map[string]decisions.Question{
			"route": {Choice: &decisions.ChoiceQuestion{Criteria: map[string]string{"fast": "fast", "deep": "deep"}}},
		},
	})
	noErr(t, err, "EvaluateDecision replay")
	wantTrue(t, !replayEval.OK && replayEval.Source == "isolated:replay", "expected isolated:replay eval, got %+v", replayEval)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after non-live")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after non-live")
	noErr(t, h.mgr.flushDecisionAdvisories(ctx), "flushDecisionAdvisories after non-live")
	noErr(t, liveRunner.Flush(ctx), "liveRunner.Flush after non-live")

	// Live runner and remote evaluator must have consumed ZERO capacity from stress or replay.
	wantEq(t, liveTransportCalls.Load(), int32(0), "live transport calls must stay 0 for stress/replay")
	wantEq(t, remoteCalls.Load(), int32(0), "remote calls must stay 0 for stress/replay")
	stats := liveRunner.Stats()
	wantEq(t, stats.Enqueued, uint64(0), "live runner queue untouched")
	wantEq(t, stats.Completed, uint64(0), "live runner completed untouched")
	wantEq(t, stats.Errors, uint64(0), "live runner errors untouched")

	telBeforeLive := h.mgr.DecisionsTelemetry()
	wantTrue(t, telBeforeLive.BySource[DecisionTrafficSourceStress].Eligible > 0, "stress eligible > 0: %+v", telBeforeLive.BySource)
	wantTrue(t, telBeforeLive.BySource[DecisionTrafficSourceStress].Isolated > 0, "stress isolated > 0: %+v", telBeforeLive.BySource)
	wantEq(t, telBeforeLive.BySource[DecisionTrafficSourceStress].Submitted, uint64(0), "stress submitted == 0 without isolated runner")
	wantTrue(t, telBeforeLive.BySource[DecisionTrafficSourceReplay].Eligible > 0, "replay eligible > 0: %+v", telBeforeLive.BySource)
	wantTrue(t, telBeforeLive.BySource[DecisionTrafficSourceReplay].Isolated > 0, "replay isolated > 0: %+v", telBeforeLive.BySource)
	wantEq(t, telBeforeLive.BySource[DecisionTrafficSourceReplay].Submitted, uint64(0), "replay submitted == 0 without isolated runner")

	// 3. Normal live swarm runs cleanly with full capacity intact.
	liveSwarm := h.initSwarm("conv-coord-live", "Production Feature Swarm", "Normal live task execution")
	wantTrue(t, h.mgr.CanJevRouteCostTier(liveSwarm.id), "CanJevRouteCostTier true for live swarm")
	lw := liveSwarm.spawn("lw1", RoleWorker, "")
	lv := liveSwarm.spawn("lv1", RoleVerifier, "")
	liveSwarm.task("tl1", "Implement live feature")
	liveSwarm.claim("tl1", lw.Name)
	liveSwarm.report(lw.Name, "tl1", "live implementation")
	liveSwarm.review(lv.Name, "tl1", false, "verified clean")
	liveSwarm.resolve("tl1", "accept", "accepted")

	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after live")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after live")
	noErr(t, liveRunner.Flush(ctx), "liveRunner.Flush after live")

	wantTrue(t, liveTransportCalls.Load() > 0, "live swarm must reach live runner")
	telAfterLive := h.mgr.DecisionsTelemetry()
	liveCounts := telAfterLive.BySource[DecisionTrafficSourceLive]
	wantTrue(t, liveCounts.Eligible > 0 && liveCounts.Submitted > 0 && liveCounts.Applied > 0 && liveCounts.Labeled > 0,
		"expected live eligible/submitted/applied/labeled > 0, got %+v", liveCounts)
}

func TestDecisionsIsolation_DedicatedIsolatedRunnerAndOutcomeTrackingBySource(t *testing.T) {
	clearDecisionsPolicyEnv(t)

	var liveCalls atomic.Int32
	var isoCalls atomic.Int32

	liveRunner := newTestJevRunner(t, &jevMockTransport{
		fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			liveCalls.Add(1)
			return defaultJevAnswerTransport(nil, nil).CreateDecision(ctx, req)
		},
	})
	defer func() { _ = liveRunner.Close() }()

	isoRunner := newTestJevRunner(t, &jevMockTransport{
		fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			isoCalls.Add(1)
			return defaultJevAnswerTransport(nil, nil).CreateDecision(ctx, req)
		},
	})
	defer func() { _ = isoRunner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()

	h.mgr.SetJevRunner(liveRunner)
	h.mgr.SetDecisionsRunner(liveRunner)
	h.mgr.SetIsolatedDecisionsRunner(isoRunner)
	wantTrue(t, h.mgr.IsolatedDecisionsRunner() == isoRunner, "IsolatedDecisionsRunner getter mismatch")

	// Live swarm -> liveRunner only.
	fLive := h.initSwarm("conv-coord-iso-live", "Live Feature Delivery", "Normal work")
	lw := fLive.spawn("w1", RoleWorker, "")
	lv := fLive.spawn("v1", RoleVerifier, "")
	fLive.task("tl1", "Deliver endpoint")
	fLive.claim("tl1", lw.Name)
	fLive.report(lw.Name, "tl1", "done")
	fLive.review(lv.Name, "tl1", false, "ok")
	fLive.resolve("tl1", "accept", "accepted")
	fLive.finish(SwarmStatusCompleted, true)

	// Stress swarm -> isoRunner only (never touches liveRunner).
	fStress := h.initSwarm("conv-coord-iso-stress", "[soak] Soak Benchmark Swarm", "Synthetic soak load")
	sw := fStress.spawn("w1", RoleWorker, "")
	sv := fStress.spawn("v1", RoleVerifier, "")
	fStress.task("ts1", "Soak unit")
	fStress.claim("ts1", sw.Name)
	fStress.report(sw.Name, "ts1", "soak done")
	fStress.review(sv.Name, "ts1", false, "soak ok")
	fStress.resolve("ts1", "accept", "soak accepted")
	fStress.finish(SwarmStatusCompleted, true)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories")
	noErr(t, liveRunner.Flush(ctx), "liveRunner.Flush")
	noErr(t, isoRunner.Flush(ctx), "isoRunner.Flush")

	wantTrue(t, liveCalls.Load() > 0, "expected liveRunner calls > 0")
	wantTrue(t, isoCalls.Load() > 0, "expected isoRunner calls > 0")

	// Verify SQLite stores are strictly segregated by source and outcomes carry traffic_source tags.
	liveEvals, err := liveRunner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
	noErr(t, err, "live ListJoinedEvaluations")
	wantTrue(t, len(liveEvals) > 0, "expected live store rows")
	var sawLiveOutcomeTag bool
	for _, ev := range liveEvals {
		wantTrue(t, ev.Observation.SwarmID != fStress.id, "stress swarm must never appear in liveRunner store: %+v", ev.Observation)
		if ev.Outcome != nil && strings.Contains(ev.Outcome.Notes, "traffic_source=live") {
			sawLiveOutcomeTag = true
		}
	}
	wantTrue(t, sawLiveOutcomeTag, "expected traffic_source=live in live outcomes")

	isoEvals, err := isoRunner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
	noErr(t, err, "iso ListJoinedEvaluations")
	wantTrue(t, len(isoEvals) > 0, "expected iso store rows")
	var sawStressOutcomeTag bool
	for _, ev := range isoEvals {
		wantTrue(t, ev.Observation.SwarmID == fStress.id, "only stress swarm expected in isoRunner store, got %s", ev.Observation.SwarmID)
		if ev.Outcome != nil && strings.Contains(ev.Outcome.Notes, "source=stress") && strings.Contains(ev.Outcome.Notes, "traffic_source=stress") {
			sawStressOutcomeTag = true
		}
	}
	wantTrue(t, sawStressOutcomeTag, "expected source=stress traffic_source=stress in isolated outcomes")

	// Verify per-source funnel accounting (eligible, isolated, submitted, labeled).
	tel := h.mgr.DecisionsTelemetry()
	liveC := tel.BySource[DecisionTrafficSourceLive]
	stressC := tel.BySource[DecisionTrafficSourceStress]
	wantTrue(t, liveC.Eligible > 0 && liveC.Submitted > 0 && liveC.Labeled > 0 && liveC.Isolated == 0,
		"unexpected live funnel counters: %+v", liveC)
	wantTrue(t, stressC.Eligible > 0 && stressC.Isolated > 0 && stressC.Submitted > 0 && stressC.Labeled > 0,
		"unexpected stress funnel counters: %+v", stressC)

	// Clearing isolated runner stops isolated hook worker cleanly.
	h.mgr.SetIsolatedDecisionsRunner(nil)
	wantTrue(t, h.mgr.IsolatedDecisionsRunner() == nil, "expected nil after clearing isolated runner")
}

// The runner must opt in before the manager can allow a live triage notice.
// DefaultConfig leaves dissent in shadow mode.
func enableDissentForTrial(cfg *decisions.Config) {
	cfg.ActiveHooks = append(cfg.ActiveHooks, decisions.HookDissentTriage)
	cfg.ActiveHooksSet = true
}

func TestDecisionsDissent_ConsistentRoutineReworkSuppressionAcrossBothPaths(t *testing.T) {
	clearDecisionsPolicyEnv(t)

	for _, mode := range []string{"jev_hooks_local", "decisions_bridge_remote_only"} {
		t.Run(mode, func(t *testing.T) {
			clearDecisionsPolicyEnv(t)
			t.Setenv(EnvDissentShadowTrial, "0")
			var mu sync.Mutex
			nextAction := "rework"
			nextConf := 0.94

			h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
			defer h.mgr.Close()

			if mode == "jev_hooks_local" {
				r := newTestDecisionRunner(t, &mockDecisionTransport{
					fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
						if _, ok := req.Questions["triage_action"]; ok {
							mu.Lock()
							act, conf := nextAction, nextConf
							mu.Unlock()
							return choiceResp("triage_action", act, conf, nil), nil
						}
						return choiceResp("action", "none", 0.90, nil), nil
					},
				}, enableDissentForTrial)
				h.mgr.SetJevRunner(r)
				h.mgr.SetDecisionsRunner(r)
			} else {
				h.mgr.SetRemoteDecisionEvaluator(&mockRemoteDecisionEval{
					fn: func(_ context.Context, _ string, spec decisions.PromptSpec, _ decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
						if spec.Hook == decisions.HookDissentTriage {
							mu.Lock()
							act, conf := nextAction, nextConf
							mu.Unlock()
							return decisions.SyncDecisionResult{
								Response: choiceResp("triage_action", act, conf, nil),
								Observation: decisions.Observation{
									Hook:           decisions.HookDissentTriage,
									PredictedLabel: act,
									Confidence:     conf,
								},
								DecisionID: "rem-dissent",
								UsedModel:  decisions.DefaultModel,
							}, "peer-dissent", nil
						}
						return decisions.SyncDecisionResult{
							Response:   choiceResp("action", "none", 0.90, nil),
							DecisionID: "rem-reflex",
							UsedModel:  decisions.DefaultModel,
						}, "peer-reflex", nil
					},
				})
			}

			f := h.initSwarm("conv-coord-rework-"+mode, "Rework Suppression "+mode, "Verify consistent routine rework suppression")
			w := f.spawn("w1", RoleWorker, "")
			v := f.spawn("v1", RoleVerifier, "")

			runDissent := func(taskName, action string, conf float64) {
				mu.Lock()
				nextAction, nextConf = action, conf
				mu.Unlock()
				f.task(taskName, "Task "+taskName)
				f.claim(taskName, w.Name)
				f.report(w.Name, taskName, "report "+taskName)
				f.review(v.Name, taskName, true, "defect on "+taskName)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
				noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories")
				noErr(t, h.mgr.flushDecisionAdvisories(ctx), "flushDecisionAdvisories")
			}

			// 1. Routine "rework" at high confidence must be suppressed on BOTH paths.
			runDissent("t_rework", "rework", 0.95)
			jevN, bridgeN := countDissentBoardNotices(t, f)
			wantEq(t, jevN+bridgeN, 0, "routine rework must emit 0 coordinator notices")

			// 2. "override_accept" and "escalate_witness" (by default) must also be suppressed consistently.
			runDissent("t_override", "override_accept", 0.95)
			runDissent("t_escalate", "escalate_witness", 0.95)
			jevN, bridgeN = countDissentBoardNotices(t, f)
			wantEq(t, jevN+bridgeN, 0, "override_accept and default escalate_witness must emit 0 notices")

			// 3. Qualifying "reject_or_abort" emits exactly 1 coordinator notice.
			runDissent("t_reject", "reject_or_abort", 0.84)
			jevN, bridgeN = countDissentBoardNotices(t, f)
			wantEq(t, jevN+bridgeN, 1, "reject_or_abort must emit exactly 1 coordinator notice")

			dm := h.mgr.DecisionsTelemetry().DissentBySrc[DecisionTrafficSourceLive]
			wantEq(t, dm.EligibleDissents, uint64(4), "eligible dissents")
			wantEq(t, dm.EvaluationCalls, uint64(4), "evaluation calls")
			wantEq(t, dm.CoordinatorNotices, uint64(1), "coordinator notices")
			wantEq(t, dm.SuppressedRoutineRework, uint64(1), "suppressed routine rework")
			wantEq(t, dm.SuppressedOtherAction, uint64(2), "suppressed other actions")
			wantTrue(t, math.Abs(dm.EvalCallsPerDissent-1.0) < 1e-9, "eval calls per dissent: %v", dm.EvalCallsPerDissent)
			wantTrue(t, math.Abs(dm.NoticesPerDissent-0.25) < 1e-9, "notices per dissent: %v", dm.NoticesPerDissent)
		})
	}
}

func TestDecisionsDissent_DefaultShadowTrialAndOverridesAcrossLocalRemoteDisabled(t *testing.T) {
	t.Run("LocalMode_DefaultShadowTrial", func(t *testing.T) {
		clearDecisionsPolicyEnv(t)

		var dissentCalls atomic.Int32
		r := newTestDecisionRunner(t, &mockDecisionTransport{
			fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
				if _, ok := req.Questions["triage_action"]; ok {
					dissentCalls.Add(1)
					return choiceResp("triage_action", "reject_or_abort", 0.93, nil), nil
				}
				return choiceResp("action", "none", 0.90, nil), nil
			},
		}, nil)

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetJevRunner(r)
		h.mgr.SetDecisionsRunner(r)

		f := h.initSwarm("conv-coord-trial-local", "Local Shadow Trial", "Verify default shadow trial")
		w := f.spawn("w1", RoleWorker, "")
		v := f.spawn("v1", RoleVerifier, "")
		f.task("t1", "Work item")
		f.claim("t1", w.Name)
		f.report(w.Name, "t1", "impl")
		f.review(v.Name, "t1", true, "critical invariant issue")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
		noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories")
		noErr(t, r.Flush(ctx), "runner.Flush")

		wantEq(t, dissentCalls.Load(), int32(1), "shadow trial still records 1 shadow evaluation call")
		jevN, bridgeN := countDissentBoardNotices(t, f)
		wantEq(t, jevN+bridgeN, 0, "shadow trial must suppress coordinator notices")

		dm := h.mgr.DecisionsTelemetry().DissentBySrc[DecisionTrafficSourceLive]
		wantEq(t, dm.EligibleDissents, uint64(1), "eligible dissents")
		wantEq(t, dm.EvaluationCalls, uint64(1), "eval calls")
		wantEq(t, dm.ShadowSubmissions, uint64(1), "accepted observation")
		wantEq(t, dm.CoordinatorNotices, uint64(0), "notices")
		wantEq(t, dm.SuppressedShadowTrial, uint64(1), "suppressed shadow trial")
		wantTrue(t, math.Abs(dm.EvalCallsPerDissent-1.0) < 1e-9, "eval calls per dissent")
		wantTrue(t, dm.NoticesPerDissent == 0, "notices per dissent")
	})

	t.Run("LocalMode_ProgrammaticOptInAndForceActiveOverride", func(t *testing.T) {
		clearDecisionsPolicyEnv(t)

		r := newTestDecisionRunner(t, &mockDecisionTransport{
			fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
				if _, ok := req.Questions["triage_action"]; ok {
					return choiceResp("triage_action", "reject_or_abort", 0.91, nil), nil
				}
				return choiceResp("action", "none", 0.90, nil), nil
			},
		}, enableDissentForTrial)

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetJevRunner(r)
		h.mgr.SetDecisionsRunner(r)
		h.mgr.SetDissentTriageTrialConfig(DissentTriageTrialConfig{ShadowOnly: true})

		f := h.initSwarm("conv-coord-trial-prog", "Programmatic Shadow Trial", "Verify ShadowOnly and ForceActive")
		w := f.spawn("w1", RoleWorker, "")
		v := f.spawn("v1", RoleVerifier, "")
		f.task("t1", "Task 1")
		f.task("t2", "Task 2")

		// Under ShadowOnly: 0 notices.
		f.claim("t1", w.Name)
		f.report(w.Name, "t1", "impl 1")
		f.review(v.Name, "t1", true, "defect 1")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks t1")
		noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories t1")
		jevN, bridgeN := countDissentBoardNotices(t, f)
		wantEq(t, jevN+bridgeN, 0, "ShadowOnly must emit 0 notices")

		// ForceActive overrides ShadowOnly: emits 1 notice on t2.
		h.mgr.SetDissentTriageTrialConfig(DissentTriageTrialConfig{ShadowOnly: true, ForceActive: true})
		f.claim("t2", w.Name)
		f.report(w.Name, "t2", "impl 2")
		f.review(v.Name, "t2", true, "defect 2")
		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks t2")
		noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories t2")
		jevN, bridgeN = countDissentBoardNotices(t, f)
		wantEq(t, jevN+bridgeN, 1, "ForceActive override must emit 1 notice")
	})

	t.Run("LocalMode_ExistingActiveHooksEnvOverrideWinsOverShadowTrial", func(t *testing.T) {
		clearDecisionsPolicyEnv(t)
		t.Setenv(EnvDissentShadowTrial, "1")
		t.Setenv(decisions.EnvActiveHooks, "cost_router,dag_reflex,dissent_triage")

		r := newTestDecisionRunner(t, &mockDecisionTransport{
			fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
				if _, ok := req.Questions["triage_action"]; ok {
					return choiceResp("triage_action", "reject_or_abort", 0.89, nil), nil
				}
				return choiceResp("action", "none", 0.90, nil), nil
			},
		}, enableDissentForTrial)

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetJevRunner(r)
		h.mgr.SetDecisionsRunner(r)

		f := h.initSwarm("conv-coord-trial-env-override", "Env Override", "Verify NECTERE_JEV_ACTIVE_HOOKS override")
		w := f.spawn("w1", RoleWorker, "")
		v := f.spawn("v1", RoleVerifier, "")
		f.task("t1", "Task 1")
		f.claim("t1", w.Name)
		f.report(w.Name, "t1", "impl")
		f.review(v.Name, "t1", true, "severe defect")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
		noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories")

		jevN, bridgeN := countDissentBoardNotices(t, f)
		wantEq(t, jevN+bridgeN, 1, "explicit NECTERE_JEV_ACTIVE_HOOKS override must re-enable notice")
	})

	t.Run("LocalMode_RunnerActiveHooksDisableAlwaysRespected", func(t *testing.T) {
		clearDecisionsPolicyEnv(t)

		var dissentCalls atomic.Int32
		r := newTestDecisionRunner(t, &mockDecisionTransport{
			fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
				if _, ok := req.Questions["triage_action"]; ok {
					dissentCalls.Add(1)
					return choiceResp("triage_action", "reject_or_abort", 0.95, nil), nil
				}
				return choiceResp("action", "none", 0.90, nil), nil
			},
		}, func(cfg *decisions.Config) {
			cfg.ActiveHooksSet = true
			cfg.ActiveHooks = []string{decisions.HookCostRouter, decisions.HookDAGReflex}
		})

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetJevRunner(r)
		h.mgr.SetDecisionsRunner(r)
		h.mgr.SetDissentTriageTrialConfig(DissentTriageTrialConfig{ForceActive: true})

		f := h.initSwarm("conv-coord-trial-runner-off", "Runner Hook Off", "Verify runner ActiveHooks disable wins")
		w := f.spawn("w1", RoleWorker, "")
		v := f.spawn("v1", RoleVerifier, "")
		f.task("t1", "Task 1")
		f.claim("t1", w.Name)
		f.report(w.Name, "t1", "impl")
		f.review(v.Name, "t1", true, "severe defect")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
		noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories")
		noErr(t, r.Flush(ctx), "runner.Flush")

		wantEq(t, dissentCalls.Load(), int32(1), "runner hook disable keeps shadow observation")
		jevN, bridgeN := countDissentBoardNotices(t, f)
		wantEq(t, jevN+bridgeN, 0, "runner hook disable suppresses coordinator notice")
	})

	t.Run("RemoteOnlyMode_ShadowTrialAndOverrides", func(t *testing.T) {
		clearDecisionsPolicyEnv(t)

		var remoteDissentCalls atomic.Int32
		var mu sync.Mutex
		nextAction := "reject_or_abort"
		nextConf := 0.85

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetRemoteDecisionEvaluator(&mockRemoteDecisionEval{
			fn: func(_ context.Context, _ string, spec decisions.PromptSpec, _ decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
				if spec.Hook == decisions.HookDissentTriage {
					remoteDissentCalls.Add(1)
					mu.Lock()
					act, conf := nextAction, nextConf
					mu.Unlock()
					return decisions.SyncDecisionResult{
						Response:   choiceResp("triage_action", act, conf, nil),
						DecisionID: "rem-dissent-trial",
						UsedModel:  decisions.DefaultModel,
					}, "peer-trial", nil
				}
				return decisions.SyncDecisionResult{
					Response:   choiceResp("action", "none", 0.90, nil),
					DecisionID: "rem-reflex",
					UsedModel:  decisions.DefaultModel,
				}, "peer-trial", nil
			},
		})

		f := h.initSwarm("conv-coord-trial-remote", "Remote Shadow Trial", "Verify remote-only trial & overrides")
		w := f.spawn("w1", RoleWorker, "")
		v := f.spawn("v1", RoleVerifier, "")
		f.task("t1", "Task 1")
		f.task("t2", "Task 2")
		f.task("t3", "Task 3")

		// 1. Remote-only + shadow trial -> evaluates remotely without posting coordinator notice.
		f.claim("t1", w.Name)
		f.report(w.Name, "t1", "impl 1")
		f.review(v.Name, "t1", true, "defect 1")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		noErr(t, h.mgr.flushDecisionAdvisories(ctx), "flushDecisionAdvisories t1")

		wantEq(t, remoteDissentCalls.Load(), int32(1), "remote shadow call executed")
		jevN, bridgeN := countDissentBoardNotices(t, f)
		wantEq(t, jevN+bridgeN, 0, "remote shadow trial must emit 0 notices")
		dm := h.mgr.DecisionsTelemetry().DissentBySrc[DecisionTrafficSourceLive]
		wantEq(t, dm.SuppressedShadowTrial, uint64(1), "remote shadow trial suppression counter")

		// 2. Explicit NECTERE_JEV_ACTIVE_HOOKS override + high NECTERE_JEV_DISSENT_REJECT_MIN_CONF=0.90 -> 0.85 suppressed.
		t.Setenv(decisions.EnvActiveHooks, "dissent_triage")
		t.Setenv(decisions.EnvDissentRejectMinConf, "0.90")
		f.claim("t2", w.Name)
		f.report(w.Name, "t2", "impl 2")
		f.review(v.Name, "t2", true, "defect 2")
		noErr(t, h.mgr.flushDecisionAdvisories(ctx), "flushDecisionAdvisories t2")
		jevN, bridgeN = countDissentBoardNotices(t, f)
		wantEq(t, jevN+bridgeN, 0, "remote-only must honor NECTERE_JEV_DISSENT_REJECT_MIN_CONF")

		// 3. Lower threshold back -> active remote override emits 1 notice.
		t.Setenv(decisions.EnvDissentRejectMinConf, "0.50")
		f.claim("t3", w.Name)
		f.report(w.Name, "t3", "impl 3")
		f.review(v.Name, "t3", true, "defect 3")
		noErr(t, h.mgr.flushDecisionAdvisories(ctx), "flushDecisionAdvisories t3")
		jevN, bridgeN = countDissentBoardNotices(t, f)
		wantEq(t, jevN+bridgeN, 1, "remote-only active override must emit 1 notice")

		dm = h.mgr.DecisionsTelemetry().DissentBySrc[DecisionTrafficSourceLive]
		wantEq(t, dm.EligibleDissents, uint64(3), "remote eligible dissents")
		wantEq(t, dm.EvaluationCalls, uint64(3), "remote eval calls")
		wantEq(t, dm.CoordinatorNotices, uint64(1), "remote notices")
	})

	t.Run("DisabledMode_TracksEligibleWithZeroCallsAndZeroNotices", func(t *testing.T) {
		clearDecisionsPolicyEnv(t)

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()

		f := h.initSwarm("conv-coord-trial-disabled", "Disabled Decisions", "Verify disabled mode metrics")
		w := f.spawn("w1", RoleWorker, "")
		v := f.spawn("v1", RoleVerifier, "")
		f.task("t1", "Task 1")
		f.claim("t1", w.Name)
		f.report(w.Name, "t1", "impl")
		f.review(v.Name, "t1", true, "blocking defect")

		jevN, bridgeN := countDissentBoardNotices(t, f)
		wantEq(t, jevN+bridgeN, 0, "disabled mode emits 0 notices")
		dm := h.mgr.DecisionsTelemetry().DissentBySrc[DecisionTrafficSourceLive]
		wantEq(t, dm.EligibleDissents, uint64(1), "disabled mode still tracks eligible dissent")
		wantEq(t, dm.EvaluationCalls, uint64(0), "disabled mode makes 0 evaluation calls")
		wantEq(t, dm.CoordinatorNotices, uint64(0), "disabled mode emits 0 coordinator notices")
		wantTrue(t, dm.EvalCallsPerDissent == 0 && dm.NoticesPerDissent == 0, "disabled ratios must be 0: %+v", dm)
	})
}

func TestDecisionsDissent_ShadowSubmissionsCanExpireWithoutEvaluation(t *testing.T) {
	clearDecisionsPolicyEnv(t)
	var calls atomic.Int32
	r := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			calls.Add(1)
			return choiceResp("triage_action", "reject_or_abort", 0.95, nil), nil
		},
	}, func(c *decisions.Config) {
		c.MaxConcurrency = 1
		c.MaxQPS = 0.01
		c.CallTimeout = 50 * time.Millisecond
	})
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetDecisionsRunner(r)
	for _, name := range []string{"first", "rate-limited"} {
		if h.mgr.TriggerDissentTriageAsync("swm-live", decisions.DissentTriageInput{TaskName: name}) {
			t.Fatal("default shadow trial launched a live advisory")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	noErr(t, r.Flush(ctx), "flush rate-limited runner")
	dm := h.mgr.DecisionsTelemetry().DissentBySrc[DecisionTrafficSourceLive]
	wantEq(t, dm.ShadowSubmissions, uint64(2), "accepted shadow requests")
	wantEq(t, calls.Load(), int32(1), "only one call passed the limiter")
	wantEq(t, dm.EvaluationCalls, uint64(1), "count admitted calls only")
	wantEq(t, dm.EvalCallsPerDissent, 0.5, "evaluations per dissent")
	wantEq(t, dm.CoordinatorNotices, uint64(0), "no live notices")
}
