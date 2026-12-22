package swarm

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

type mockDecisionTransport struct {
	name string
	fn   func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error)
}

func (m *mockDecisionTransport) Name() string {
	if m.name != "" {
		return m.name
	}
	return "mock"
}

func (m *mockDecisionTransport) CreateDecision(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	return m.fn(ctx, req)
}

type mockRemoteDecisionEval struct {
	fn func(ctx context.Context, peer string, spec decisions.PromptSpec, meta decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error)
}

func (m *mockRemoteDecisionEval) EvaluateRemoteDecision(ctx context.Context, peer string, spec decisions.PromptSpec, meta decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
	return m.fn(ctx, peer, spec, meta)
}

func newTestDecisionRunner(t *testing.T, tr decisions.Transport, mutate func(*decisions.Config)) *decisions.ShadowRunner {
	t.Helper()
	cfg := decisions.DefaultConfig("")
	cfg.Mode = decisions.ModeShadow
	cfg.DBPath = ""
	cfg.Transport = tr
	cfg.ABSampleRate = 0
	cfg.MaxQPS = 1000
	cfg.FallbackModel = cfg.Model
	if mutate != nil {
		mutate(&cfg)
	}
	r, err := decisions.NewShadowRunner(cfg)
	noErr(t, err, "NewShadowRunner")
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func choiceResp(qid, choice string, conf float64, extra map[string]decisions.Answer) decisions.CreateDecisionResponse {
	ans := map[string]decisions.Answer{
		qid: {
			Confidence:    conf,
			Applicability: 1.0,
			Choice: &decisions.ChoiceAnswer{
				Choice:        choice,
				Probabilities: map[string]float64{choice: conf},
			},
		},
	}
	for k, v := range extra {
		ans[k] = v
	}
	return decisions.CreateDecisionResponse{
		Answers: ans,
		Usage:   &decisions.Usage{TotalInputTokens: 42},
	}
}

func waitForAdvisory(t *testing.T, f *swarmFixture, substr string, timeout time.Duration) BoardEntry {
	t.Helper()
	deadline := time.Now().Add(timeout)
	unreadFalse := false
	for time.Now().Before(deadline) {
		res, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			UnreadOnly:   &unreadFalse,
			Kinds:        []string{BoardKindSystem},
			Actions:      []string{DecisionAdvisoryAction},
		})
		if err == nil {
			for _, e := range res.Entries {
				if strings.Contains(e.Text, substr) {
					return e
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for decision advisory containing %q", substr)
	return BoardEntry{}
}

func countAdvisories(t *testing.T, f *swarmFixture) int {
	t.Helper()
	unreadFalse := false
	res, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		UnreadOnly:   &unreadFalse,
		Kinds:        []string{BoardKindSystem},
		Actions:      []string{DecisionAdvisoryAction},
	})
	noErr(t, err, "ReadBoardWithOptions")
	return len(res.Entries)
}

func TestDecisionsBridge_EvaluateCostTier_LocalRemoteAndFailOpen(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "0") // Exercise the transport backend.
	ctx := context.Background()
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	mgr := h.mgr

	// Nil and unconfigured manager fail open while preserving baseline tier.
	var nilMgr *Manager
	gotNil := nilMgr.EvaluateCostTier(ctx, "sw-1", decisions.CostRouterInput{TaskName: "t0", CurrentTier: "standard"})
	wantTrue(t, !gotNil.Applied && gotNil.Source == "fail_open" && gotNil.CostTier == CostTierStandard, "nil mgr: %+v", gotNil)

	gotEmpty := mgr.EvaluateCostTier(ctx, "sw-1", decisions.CostRouterInput{TaskName: "t0", CurrentTier: "complex"})
	wantTrue(t, !gotEmpty.Applied && gotEmpty.Source == "fail_open" && gotEmpty.CostTier == CostTierComplex, "unconfigured mgr: %+v", gotEmpty)

	// Local-first success skips remote evaluator (explicitly enable cost_router hook per Q7).
	var remoteCalls atomic.Int32
	enableCostRouter := func(c *decisions.Config) {
		c.ActiveHooksSet = true
		c.ActiveHooks = []string{decisions.HookCostRouter}
	}
	localRunner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			return choiceResp("cost_tier", "complex", 0.91, map[string]decisions.Answer{
				"needs_escalation": {Confidence: 0.88, Noul: &decisions.NoulAnswer{Value: true, Noul: 0.88}},
				"complexity":       {Confidence: 0.80, Score: &decisions.ScoreAnswer{Score: 3.0, MostLikelyLevel: 3}},
			}), nil
		},
	}, enableCostRouter)
	remoteEval := &mockRemoteDecisionEval{
		fn: func(context.Context, string, decisions.PromptSpec, decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
			remoteCalls.Add(1)
			resp := choiceResp("cost_tier", "trivial", 0.87, nil)
			return decisions.SyncDecisionResult{Response: resp, DecisionID: "rem-1", UsedModel: decisions.DefaultModel}, "peer-remote", nil
		},
	}
	mgr.SetDecisionsRunner(localRunner)
	mgr.SetRemoteDecisionEvaluator(remoteEval)
	wantTrue(t, mgr.DecisionsRunner() == localRunner && mgr.RemoteDecisionEvaluator() == remoteEval, "getters mismatch")

	gotLocal := mgr.EvaluateCostTier(ctx, "sw-1", decisions.CostRouterInput{TaskName: "t1", Purpose: "Fix race", CurrentTier: "standard"})
	wantTrue(t, gotLocal.Applied && gotLocal.CostTier == CostTierComplex && gotLocal.Source == "decisions" && gotLocal.NeedsEscalation && gotLocal.HasEscalation && gotLocal.Complexity == 3 && gotLocal.HasComplexity, "local cost_tier: %+v", gotLocal)
	wantEq(t, remoteCalls.Load(), int32(0), "remote should not be called on local hit")

	// Local failure falls back to remote decisions_api peer.
	errRunner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			return decisions.CreateDecisionResponse{}, decisions.ErrDecisionsUnavailable
		},
	}, enableCostRouter)
	mgr.SetDecisionsRunner(errRunner)
	gotRemote := mgr.EvaluateCostTier(ctx, "sw-1", decisions.CostRouterInput{TaskName: "t2", Purpose: "Read README", CurrentTier: "standard"})
	wantTrue(t, gotRemote.Applied && gotRemote.CostTier == CostTierTrivial && gotRemote.Source == "remote:peer-remote" && gotRemote.Peer == "peer-remote", "remote fallback: %+v", gotRemote)
	wantEq(t, remoteCalls.Load(), int32(1), "remote call count")

	// Unrecognized tier fails open preserving baseline.
	badChoiceRunner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			return choiceResp("cost_tier", "galaxy_brain", 0.99, nil), nil
		},
	}, enableCostRouter)
	mgr.SetDecisionsRunner(badChoiceRunner)
	gotBad := mgr.EvaluateCostTier(ctx, "sw-1", decisions.CostRouterInput{TaskName: "t3", CurrentTier: "standard"})
	wantTrue(t, !gotBad.Applied && gotBad.Source == "fail_open" && gotBad.CostTier == CostTierStandard, "invalid tier: %+v", gotBad)

	// Sync timeout fails open promptly without invoking remote after deadline expiry.
	slowRunner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(callCtx context.Context, _ decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			<-callCtx.Done()
			return decisions.CreateDecisionResponse{}, callCtx.Err()
		},
	}, func(c *decisions.Config) {
		enableCostRouter(c)
		c.CostRouterTimeout = 60 * time.Millisecond
	})
	mgr.SetDecisionsRunner(slowRunner)
	start := time.Now()
	gotTO := mgr.EvaluateCostTier(ctx, "sw-1", decisions.CostRouterInput{TaskName: "t4", CurrentTier: "standard"})
	elapsed := time.Since(start)
	wantTrue(t, !gotTO.Applied && gotTO.Source == "fail_open" && gotTO.CostTier == CostTierStandard, "timeout: %+v", gotTO)
	wantTrue(t, elapsed < 500*time.Millisecond, "timeout took too long: %v", elapsed)
	wantEq(t, remoteCalls.Load(), int32(1), "remote must not run after deadline expired")

	// Inactive hook drops to shadow_only and enqueues async shadow telemetry.
	var shadowSeen atomic.Int32
	shadowRunner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			shadowSeen.Add(1)
			return choiceResp("cost_tier", "trivial", 0.95, nil), nil
		},
	}, func(c *decisions.Config) {
		c.ActiveHooksSet = true
		c.ActiveHooks = nil
	})
	mgr.SetDecisionsRunner(shadowRunner)
	gotShadow := mgr.EvaluateCostTier(ctx, "sw-1", decisions.CostRouterInput{TaskName: "t5", CurrentTier: "standard"})
	wantTrue(t, !gotShadow.Applied && gotShadow.Source == "shadow_only" && gotShadow.CostTier == CostTierStandard, "shadow_only: %+v", gotShadow)
	flushCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	noErr(t, shadowRunner.Flush(flushCtx), "shadowRunner.Flush")
	wantEq(t, shadowSeen.Load(), int32(1), "shadow request should still be submitted")

	// Non-fast local transport (Stubby) delegates to remote when present, else shadow_only.
	stubbyRunner := newTestDecisionRunner(t, decisions.NewStubbyTransport(decisions.StubbyConfig{StubbyBin: "/nonexistent-stubby"}), enableCostRouter)
	mgr.SetDecisionsRunner(stubbyRunner)
	gotStubbyRemote := mgr.EvaluateCostTier(ctx, "sw-1", decisions.CostRouterInput{TaskName: "t6", CurrentTier: "standard"})
	wantTrue(t, gotStubbyRemote.Applied && gotStubbyRemote.CostTier == CostTierTrivial && gotStubbyRemote.Source == "remote:peer-remote", "stubby remote fallback: %+v", gotStubbyRemote)

	mgr.SetRemoteDecisionEvaluator(nil)
	gotStubbyShadow := mgr.EvaluateCostTier(ctx, "sw-1", decisions.CostRouterInput{TaskName: "t7", CurrentTier: "standard"})
	wantTrue(t, !gotStubbyShadow.Applied && gotStubbyShadow.Source == "shadow_only" && gotStubbyShadow.CostTier == CostTierStandard, "stubby shadow_only: %+v", gotStubbyShadow)
	mgr.SetDecisionsRunner(nil)
	wantTrue(t, mgr.DecisionsRunner() == nil && mgr.RemoteDecisionEvaluator() == nil, "cleared getters should be nil")
}

func TestDecisionsBridge_TriggerDAGReflexAsync_GatingAndBoardAdvisory(t *testing.T) {
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-reflex", "Reflex Swarm", "Test dag_reflex")

	called := make(chan string, 8)
	var mu sync.Mutex
	nextAction := "split_task"
	nextConf := 0.55 // below default 0.70
	var nextErr error

	r := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(_ context.Context, _ decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			mu.Lock()
			act, conf, err := nextAction, nextConf, nextErr
			mu.Unlock()
			defer func() { called <- act }()
			if err != nil {
				return decisions.CreateDecisionResponse{}, err
			}
			return choiceResp("action", act, conf, map[string]decisions.Answer{
				"should_mutate": {Confidence: conf, Noul: &decisions.NoulAnswer{Value: act != "none", Noul: conf}},
				"edit_urgency":  {Confidence: conf, Score: &decisions.ScoreAnswer{Score: 2, MostLikelyLevel: 2}},
			}), nil
		},
	}, func(c *decisions.Config) {
		c.ActiveHooksSet = true
		c.ActiveHooks = []string{decisions.HookDAGReflex}
		c.DAGReflexMinConf = 0.70
	})
	f.mgr.SetDecisionsRunner(r)

	// 1. Below confidence threshold -> suppressed.
	wantTrue(t, f.mgr.TriggerDAGReflexAsync(f.id, decisions.DAGReflexInput{NodeID: "t_low", TriggerEvent: "task_failed"}), "expected launch")
	<-called

	// 2. High confidence "none" -> suppressed.
	mu.Lock()
	nextAction, nextConf = "none", 0.96
	mu.Unlock()
	wantTrue(t, f.mgr.TriggerDAGReflexAsync(f.id, decisions.DAGReflexInput{NodeID: "t_none", TriggerEvent: "task_completed"}), "expected launch")
	<-called

	// 3. Transport error -> fails open without posting.
	mu.Lock()
	nextErr = errors.New("backend 503")
	mu.Unlock()
	wantTrue(t, f.mgr.TriggerDAGReflexAsync(f.id, decisions.DAGReflexInput{NodeID: "t_err", TriggerEvent: "task_failed"}), "expected launch")
	<-called

	time.Sleep(40 * time.Millisecond)
	wantEq(t, countAdvisories(t, f), 0, "expected 0 suppressed advisories")

	// 4. High confidence actionable edit -> posts [decision:dag_reflex] notifying @coordinator.
	mu.Lock()
	nextAction, nextConf, nextErr = "split_task", 0.86, nil
	mu.Unlock()
	wantTrue(t, f.mgr.TriggerDAGReflexAsync(f.id, decisions.DAGReflexInput{NodeID: "t_big", NodeName: "Big Task", TriggerEvent: "task_failed"}), "expected launch")
	entry := waitForAdvisory(t, f, "[decision:dag_reflex]", 2*time.Second)
	wantContains(t, entry.Text, "@coordinator", "mentions coordinator")
	wantContains(t, entry.Text, "action=split_task", "action field")
	wantContains(t, entry.Text, "conf=0.86", "confidence field")
	wantContains(t, entry.Text, "urgency=2/3", "urgency field")
	wantEq(t, entry.Meta["hook"], decisions.HookDAGReflex, "meta hook")
	wantEq(t, entry.Meta["action"], "split_task", "meta action")
	wantTrue(t, len(entry.Mentions) == 1 && entry.Mentions[0] == RoleCoordinator, "mentions: %v", entry.Mentions)

	// 5. Remote fallback when local runner fails.
	mu.Lock()
	nextErr = decisions.ErrDecisionsUnavailable
	mu.Unlock()
	f.mgr.SetRemoteDecisionEvaluator(&mockRemoteDecisionEval{
		fn: func(context.Context, string, decisions.PromptSpec, decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
			return decisions.SyncDecisionResult{
				Response:   choiceResp("action", "add_followup", 0.81, nil),
				DecisionID: "rem-reflex-1",
				UsedModel:  decisions.DefaultModel,
			}, "peer-reflex", nil
		},
	})
	wantTrue(t, f.mgr.TriggerDAGReflexAsync(f.id, decisions.DAGReflexInput{NodeID: "t_rem", TriggerEvent: "finding"}), "expected remote reflex launch")
	remEntry := waitForAdvisory(t, f, "action=add_followup", 2*time.Second)
	wantContains(t, remEntry.Text, "source=remote:peer-reflex", "remote source tag")
}

func TestDecisionsBridge_TriggerDissentTriageAsync_GatingAndBoardAdvisory(t *testing.T) {
	t.Setenv(decisions.EnvActiveHooks, "cost_router,dag_reflex,dissent_triage")
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-dissent", "Dissent Swarm", "Test dissent_triage")

	called := make(chan struct{}, 4)
	var mu sync.Mutex
	nextAction := "reject_or_abort"
	nextConf := 0.40 // below 0.50 threshold

	r := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			mu.Lock()
			act, conf := nextAction, nextConf
			mu.Unlock()
			defer func() { called <- struct{}{} }()
			return choiceResp("triage_action", act, conf, map[string]decisions.Answer{
				"is_blocking_defect": {Confidence: conf, Noul: &decisions.NoulAnswer{Value: true, Noul: conf}},
				"severity":           {Confidence: conf, Score: &decisions.ScoreAnswer{Score: 3, MostLikelyLevel: 3}},
			}), nil
		},
	}, func(c *decisions.Config) {
		c.ActiveHooksSet = true
		c.ActiveHooks = []string{decisions.HookDissentTriage}
		c.DissentRejectMinConf = 0.50
	})
	f.mgr.SetDecisionsRunner(r)

	// Below DissentRejectMinConf -> suppressed.
	wantTrue(t, f.mgr.TriggerDissentTriageAsync(f.id, decisions.DissentTriageInput{
		TaskName:   "t_auth",
		Witness:    "ver-a",
		Generation: 1,
		Assessment: "minor concern",
	}), "expected launch")
	<-called
	time.Sleep(40 * time.Millisecond)
	wantEq(t, countAdvisories(t, f), 0, "expected low-conf dissent advisory suppressed")

	// At/above DissentRejectMinConf -> posts [decision:dissent_triage] notifying @coordinator.
	mu.Lock()
	nextAction, nextConf = "reject_or_abort", 0.78
	mu.Unlock()
	wantTrue(t, f.mgr.TriggerDissentTriageAsync(f.id, decisions.DissentTriageInput{
		TaskName:   "t_auth",
		Witness:    "ver-a",
		Generation: 2,
		Assessment: "missing signature check",
	}), "expected launch")
	entry := waitForAdvisory(t, f, "[decision:dissent_triage]", 2*time.Second)
	wantContains(t, entry.Text, "@coordinator", "mentions coordinator")
	wantContains(t, entry.Text, "action=reject_or_abort", "triage action")
	wantContains(t, entry.Text, "witness=ver-a", "witness tag")
	wantContains(t, entry.Text, "gen=2", "generation tag")
	wantContains(t, entry.Text, "severity=3/3", "severity tag")
	wantEq(t, entry.Meta["hook"], decisions.HookDissentTriage, "meta hook")
	wantTrue(t, len(entry.Mentions) == 1 && entry.Mentions[0] == RoleCoordinator, "mentions: %v", entry.Mentions)
}

func TestDecisionsBridge_EvaluateDecision_AndConcurrency(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-eval", "Eval Swarm", "Test EvaluateDecision")
	mgr := h.mgr

	// Invalid request returns error.
	if _, err := mgr.EvaluateDecision(ctx, DecisionEvalRequest{}); err == nil {
		t.Fatal("expected validation error for empty DecisionEvalRequest")
	}

	var failLocal atomic.Bool
	var blockLocal atomic.Bool
	var lastInput atomic.Value
	localRunner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if len(req.Input) > 0 && req.Input[0].Text != nil {
				lastInput.Store(req.Input[0].Text.Text)
			}
			if failLocal.Load() {
				return decisions.CreateDecisionResponse{}, errors.New("local down")
			}
			if blockLocal.Load() {
				return decisions.CreateDecisionResponse{
					PromptFeedback: &decisions.PromptFeedback{BlockReason: "SAFETY"},
				}, nil
			}
			return choiceResp("route", "fast", 0.93, nil), nil
		},
	}, nil)
	remoteEval := &mockRemoteDecisionEval{
		fn: func(_ context.Context, peer string, _ decisions.PromptSpec, _ decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
			if peer == "" {
				peer = "peer-auto"
			}
			return decisions.SyncDecisionResult{
				Response:   choiceResp("route", "deep", 0.84, nil),
				DecisionID: "rem-eval-1",
				UsedModel:  decisions.DefaultModel,
			}, peer, nil
		},
	}
	mgr.SetDecisionsRunner(localRunner)
	mgr.SetRemoteDecisionEvaluator(remoteEval)

	baseReq := DecisionEvalRequest{
		Hook:    "custom_route",
		SwarmID: f.id,
		Input:   "api_key=sk-secretvalue1234567890 route this task",
		Questions: map[string]decisions.Question{
			"route": {Choice: &decisions.ChoiceQuestion{Criteria: map[string]string{"fast": "fast", "deep": "deep"}}},
		},
	}

	// Local-first hit + input redaction.
	res, err := mgr.EvaluateDecision(ctx, baseReq)
	noErr(t, err, "EvaluateDecision local")
	wantTrue(t, res.OK && res.Source == "decisions" && res.PredictedLabel == "fast", "local eval: %+v", res)
	seen, _ := lastInput.Load().(string)
	wantTrue(t, !strings.Contains(seen, "sk-secretvalue1234567890") && strings.Contains(seen, "[REDACTED]"), "expected secret redacted, got %q", seen)

	// Explicit peer bypasses local runner.
	expReq := baseReq
	expReq.Peer = "peer-explicit"
	resExp, err := mgr.EvaluateDecision(ctx, expReq)
	noErr(t, err, "EvaluateDecision explicit peer")
	wantTrue(t, resExp.OK && resExp.Source == "remote:peer-explicit" && resExp.Peer == "peer-explicit" && resExp.PredictedLabel == "deep", "explicit peer: %+v", resExp)

	// LocalOnly conflicts with explicit peer -> fail-open.
	expReq.LocalOnly = true
	resConflict, err := mgr.EvaluateDecision(ctx, expReq)
	noErr(t, err, "EvaluateDecision conflict fail-open")
	wantTrue(t, !resConflict.OK && resConflict.Source == "fail_open", "conflict: %+v", resConflict)

	// Local failure falls back to auto-selected remote peer.
	failLocal.Store(true)
	resRem, err := mgr.EvaluateDecision(ctx, baseReq)
	noErr(t, err, "EvaluateDecision remote fallback")
	wantTrue(t, resRem.OK && resRem.Source == "remote:peer-auto" && resRem.PredictedLabel == "deep", "remote fallback: %+v", resRem)

	// LocalOnly suppresses remote fallback and fails open.
	loReq := baseReq
	loReq.LocalOnly = true
	resLO, err := mgr.EvaluateDecision(ctx, loReq)
	noErr(t, err, "EvaluateDecision local_only fail-open")
	wantTrue(t, !resLO.OK && resLO.Source == "fail_open" && strings.Contains(resLO.Error, "local down"), "local_only: %+v", resLO)

	// Blocked local response with LocalOnly reports Blocked=true and fails open.
	failLocal.Store(false)
	blockLocal.Store(true)
	resBlk, err := mgr.EvaluateDecision(ctx, loReq)
	noErr(t, err, "EvaluateDecision blocked fail-open")
	wantTrue(t, !resBlk.OK && resBlk.Blocked && resBlk.Source == "fail_open", "blocked: %+v", resBlk)
	blockLocal.Store(false)

	// Concurrent reads/writes/evaluations remain race-free.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%2 == 0 {
				mgr.SetDecisionsRunner(localRunner)
				mgr.SetRemoteDecisionEvaluator(remoteEval)
			}
			_ = mgr.EvaluateCostTier(ctx, f.id, decisions.CostRouterInput{TaskName: "t_race", Purpose: "race check"})
			_, _ = mgr.EvaluateDecision(ctx, baseReq)
			_ = mgr.TriggerDAGReflexAsync(f.id, decisions.DAGReflexInput{NodeID: "t_race"})
			_ = mgr.TriggerDissentTriageAsync(f.id, decisions.DissentTriageInput{TaskName: "t_race", Witness: "ver-a"})
		}(i)
	}
	wg.Wait()
}
