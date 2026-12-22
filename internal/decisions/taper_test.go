package decisions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"math"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTaperHooks_AppendedToAllHooksAndPromptRubrics(t *testing.T) {
	if HookTaskStartRouter != "task_start_router" {
		t.Fatalf("HookTaskStartRouter=%q want %q", HookTaskStartRouter, "task_start_router")
	}
	if HookModelTaper != "model_taper" {
		t.Fatalf("HookModelTaper=%q want %q", HookModelTaper, "model_taper")
	}
	if n := len(AllHooks); n != 8 {
		t.Fatalf("expected 8 hooks in AllHooks, got %d (%v)", n, AllHooks)
	}
	if !slices.Contains(AllHooks, HookTaskStartRouter) || !slices.Contains(AllHooks, HookModelTaper) || AllHooks[len(AllHooks)-1] != HookContextCompact {
		t.Fatalf("expected HookTaskStartRouter, HookModelTaper, and trailing HookContextCompact in AllHooks, got %v", AllHooks)
	}

	secret := "Authorization: Bearer super_secret_taper_tok_99999\napi_key=AIzaSyTaperSecretKey1234567890\nnexexec1.secret_exec_sig_xyz"

	startSpec := BuildTaskStartRouterPrompt(TaskStartRouterInput{
		SwarmID:              "swm-1",
		TaskName:             "t4_controller",
		Purpose:              "Implement taper controller " + secret,
		AcceptanceCriteria:   "race-free tests",
		Role:                 "worker",
		DefaultModel:         "MODEL_SYNTH_ALPHA_XHIGH",
		ExperimentCategory:   CategoryThinkingEffort,
		CheckpointGroup:      "alpha",
		CostTier:             "critical",
		OwnedPaths:           []string{"internal/swarm/taper.go"},
		DependsOn:            []string{"t1_loc_decisions_taper"},
		UpstreamContext:      strings.Repeat("upstream finding ", 400),
		GraphDifficultyPrior: 2,
		Generation:           1,
		DownstreamCount:      3,
		BudgetRemainingPct:   75.0,
	})
	if startSpec.Hook != HookTaskStartRouter || startSpec.PrimaryQuestionID != "start_profile" {
		t.Fatalf("unexpected startSpec header: hook=%q primary=%q", startSpec.Hook, startSpec.PrimaryQuestionID)
	}
	if got := startSpec.Request.Input[0].Text.Text; len(got) > DefaultCompactInputBytes ||
		strings.Contains(got, "super_secret_taper_tok") ||
		strings.Contains(got, "AIzaSyTaperSecretKey") ||
		strings.Contains(got, "secret_exec_sig_xyz") {
		t.Fatalf("start_profile prompt leaked secret or exceeded compact limit (len=%d)", len(got))
	}
	spQ := startSpec.Request.Questions["start_profile"]
	if spQ.Choice == nil || !slices.Equal(spQ.Choice.OrderedIDs, []string{"frontier_heavy", "reasoning_high", "fast_standard", "lite_mechanical"}) {
		t.Fatalf("unexpected start_profile choice options: %+v", spQ.Choice)
	}
	if emQ := startSpec.Request.Questions["expect_mid_task_taper"]; emQ.Noul == nil || emQ.Noul.Criteria == nil ||
		strings.TrimSpace(emQ.Noul.Criteria.TrueDescription) == "" || strings.TrimSpace(emQ.Noul.Criteria.FalseDescription) == "" {
		t.Fatalf("expect_mid_task_taper missing contrastive Noul criteria")
	}
	if idQ := startSpec.Request.Questions["initial_difficulty"]; idQ.Score == nil || len(idQ.Score.Criteria) != 5 {
		t.Fatalf("initial_difficulty must be Score 0..4 (5 levels), got %+v", idQ.Score)
	}
	if _, err := MarshalCreateDecisionTextproto(startSpec.Request); err != nil {
		t.Fatalf("MarshalCreateDecisionTextproto(startSpec): %v", err)
	}

	taperSpec := BuildModelTaperPrompt(ModelTaperInput{
		SwarmID:            "swm-1",
		TaskName:           "t4_controller",
		Purpose:            "Finish tests " + secret,
		AcceptanceCriteria: "all pass",
		CurrentModel:       "MODEL_SYNTH_PRO_NEXT",
		CurrentModelLabel:  "Gemini Pro Next",
		ExperimentCategory: CategoryModelTier,
		CheckpointGroup:    "next-tier",
		Strategy:           "model_tier",
		PhaseSummary:       strings.Repeat("mechanical edit step ", 400),
		RecentErrors:       "none",
		OwnedPaths:         []string{"internal/swarm/taper.go"},
		RecentTools:        []string{"edit_file", "run_command"},
		StepCount:          18,
		ModelCalls:         7,
		EditCount:          5,
		TestRunCount:       2,
		ElapsedSeconds:     120,
		ThinkingTokens:     3200,
		TotalTokens:        22000,
		CanTaperModel:      true,
		CanEscalate:        false,
		MaxInputBytes:      2048,
	})
	if taperSpec.Hook != HookModelTaper || taperSpec.PrimaryQuestionID != "taper_action" {
		t.Fatalf("unexpected taperSpec header: hook=%q primary=%q", taperSpec.Hook, taperSpec.PrimaryQuestionID)
	}
	if got := taperSpec.Request.Input[0].Text.Text; len(got) > 2048 ||
		strings.Contains(got, "super_secret_taper_tok") ||
		strings.Contains(got, "AIzaSyTaperSecretKey") ||
		strings.Contains(got, "secret_exec_sig_xyz") {
		t.Fatalf("model_taper prompt leaked secret or exceeded MaxInputBytes=2048 (len=%d)", len(got))
	}
	taQ := taperSpec.Request.Questions["taper_action"]
	if taQ.Choice == nil || !slices.Equal(taQ.Choice.OrderedIDs, []string{"keep", "taper_thinking", "taper_model", "escalate"}) {
		t.Fatalf("unexpected taper_action choice options: %+v", taQ.Choice)
	}
	if shQ := taperSpec.Request.Questions["still_hard"]; shQ.Noul == nil || shQ.Noul.Criteria == nil ||
		strings.TrimSpace(shQ.Noul.Criteria.TrueDescription) == "" || strings.TrimSpace(shQ.Noul.Criteria.FalseDescription) == "" {
		t.Fatalf("still_hard missing contrastive Noul criteria")
	}
	if rdQ := taperSpec.Request.Questions["remaining_difficulty"]; rdQ.Score == nil || len(rdQ.Score.Criteria) != 5 {
		t.Fatalf("remaining_difficulty must be Score 0..4 (5 levels), got %+v", rdQ.Score)
	}
	if _, err := MarshalCreateDecisionTextproto(taperSpec.Request); err != nil {
		t.Fatalf("MarshalCreateDecisionTextproto(taperSpec): %v", err)
	}
}

func TestEvaluateSync_PrimarySecondaryAnswersAndAsyncStorePersist(t *testing.T) {
	tr := &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			return CreateDecisionResponse{
				Answers: map[string]Answer{
					"taper_action": {
						Confidence:    0.92,
						Applicability: 1.0,
						Choice: &ChoiceAnswer{
							Choice: "taper_thinking",
							Probabilities: map[string]float64{
								"keep":           0.05,
								"taper_thinking": 0.92,
								"taper_model":    0.02,
								"escalate":       0.01,
							},
						},
					},
					"still_hard": {
						Confidence:    0.88,
						Applicability: 1.0,
						Noul: &NoulAnswer{
							Value:            false,
							Noul:             0.12,
							TrueProbability:  0.12,
							FalseProbability: 0.88,
						},
					},
					"remaining_difficulty": {
						Confidence:    0.81,
						Applicability: 1.0,
						Score: &ScoreAnswer{
							Score:           1.15,
							MostLikelyLevel: 1,
							Probabilities:   map[int]float64{0: 0.10, 1: 0.72, 2: 0.15, 3: 0.03},
						},
					},
				},
				Usage: &Usage{TotalInputTokens: 312},
			}, nil
		},
	}

	cfg := DefaultConfig(t.TempDir())
	cfg.Mode = ModeShadow
	cfg.Transport = tr
	cfg.MaxQPS = -1
	cfg.ABSampleRate = 0
	r, err := NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = r.Close() }()

	spec := BuildModelTaperPrompt(ModelTaperInput{
		SwarmID:            "swm-sync",
		TaskName:           "t1",
		CurrentModel:       "MODEL_SYNTH_ALPHA_XHIGH",
		ExperimentCategory: CategoryThinkingEffort,
		CheckpointGroup:    "alpha",
		CanTaperThinking:   true,
	})
	res, err := r.EvaluateSync(context.Background(), spec, ShadowMeta{
		SwarmID:       "swm-sync",
		TaskName:      "t1",
		BaselineLabel: "taper_thinking",
	})
	if err != nil {
		t.Fatalf("EvaluateSync: %v", err)
	}
	if res.DecisionID == "" || res.UsedModel != DefaultModel || res.FallbackUsed || res.Blocked {
		t.Fatalf("unexpected SyncDecisionResult header: %+v", res)
	}
	if res.Observation.PredictedLabel != "taper_thinking" || res.Observation.PredictedBool != nil {
		t.Fatalf("unexpected primary observation: %+v", res.Observation)
	}

	// Verify both primary and secondary answers are accessible.
	if ch, conf, ok := res.ChoiceAnswer("taper_action"); !ok || ch != "taper_thinking" || math.Abs(conf-0.92) > 1e-9 {
		t.Fatalf("ChoiceAnswer got (%q, %v, %v)", ch, conf, ok)
	}
	if val, prob, conf, ok := res.NoulAnswer("still_hard"); !ok || val || math.Abs(prob-0.12) > 1e-9 || math.Abs(conf-0.88) > 1e-9 {
		t.Fatalf("NoulAnswer got (%v, %v, %v, %v)", val, prob, conf, ok)
	}
	if sc, lvl, conf, ok := res.ScoreAnswer("remaining_difficulty"); !ok || lvl != 1 || math.Abs(sc-1.15) > 1e-9 || math.Abs(conf-0.81) > 1e-9 {
		t.Fatalf("ScoreAnswer got (%v, %d, %v, %v)", sc, lvl, conf, ok)
	}

	// Flush waits for the async persistence worker to commit Observation + baseline Outcome.
	flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.Flush(flushCtx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	evals, err := r.Store().ListJoinedEvaluations(flushCtx, ScorecardFilter{Hook: HookModelTaper})
	if err != nil {
		t.Fatalf("ListJoinedEvaluations: %v", err)
	}
	if len(evals) != 1 {
		t.Fatalf("expected 1 persisted sync observation, got %d", len(evals))
	}
	if evals[0].Observation.DecisionID != res.DecisionID || evals[0].Observation.InputTokens != 312 {
		t.Fatalf("persisted observation mismatch: %+v", evals[0].Observation)
	}
	if evals[0].Outcome == nil || evals[0].Outcome.BaselineLabel != "taper_thinking" {
		t.Fatalf("expected persisted baseline outcome, got %+v", evals[0].Outcome)
	}
}

func TestEvaluateSync_TimeoutFailOpenRateLimitFallbackABAndNoLeak(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	// 1) Timeout fail-open: transport blocks until ctx done; fallback MUST NOT fire after deadline.
	var calls atomic.Int32
	slowTr := &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			calls.Add(1)
			select {
			case <-time.After(600 * time.Millisecond):
				return CreateDecisionResponse{}, nil
			case <-ctx.Done():
				return CreateDecisionResponse{}, ctx.Err()
			}
		},
	}
	cfg := DefaultConfig(t.TempDir())
	cfg.Mode = ModeShadow
	cfg.Transport = slowTr
	cfg.MaxQPS = -1
	rSlow, err := NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner slow: %v", err)
	}

	spec := BuildTaskStartRouterPrompt(TaskStartRouterInput{TaskName: "t-timeout", Purpose: "timeout test"})
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	start := time.Now()
	res, err := rSlow.EvaluateSync(shortCtx, spec, ShadowMeta{DecisionID: "sync-timeout-1"})
	shortCancel()
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed > 250*time.Millisecond {
		t.Fatalf("EvaluateSync exceeded bounded deadline: %v", elapsed)
	}
	if calls.Load() != 1 {
		t.Fatalf("fallback must NOT fire after ctx deadline expired, transport calls=%d", calls.Load())
	}
	if res.DecisionID != "sync-timeout-1" || res.Observation.ErrorText == "" {
		t.Fatalf("expected error observation metadata on timeout, got %+v", res)
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = rSlow.Flush(flushCtx)
	cancel()
	if st := rSlow.Stats(); st.Errors != 1 || st.Fallbacks != 0 {
		t.Fatalf("unexpected timeout stats: %+v", st)
	}
	_ = rSlow.Close()

	// 2) QPS rate limit respected + ctx deadline aborts limiter wait promptly.
	fastTr := &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			return CreateDecisionResponse{
				Answers: map[string]Answer{
					"start_profile": {
						Confidence: 0.9,
						Choice:     &ChoiceAnswer{Choice: "fast_standard"},
					},
				},
			}, nil
		},
	}
	qpsCfg := DefaultConfig(t.TempDir())
	qpsCfg.Mode = ModeShadow
	qpsCfg.Transport = fastTr
	qpsCfg.MaxQPS = 4.0 // 250ms per slot
	rQPS, err := NewShadowRunner(qpsCfg)
	if err != nil {
		t.Fatalf("NewShadowRunner qps: %v", err)
	}
	t0 := time.Now()
	for i := 0; i < 3; i++ {
		if _, err := rQPS.EvaluateSync(context.Background(), spec, ShadowMeta{}); err != nil {
			t.Fatalf("EvaluateSync qps call %d: %v", i, err)
		}
	}
	if d := time.Since(t0); d < 420*time.Millisecond {
		t.Fatalf("expected 3 sync calls at 4 QPS to take >=420ms, took %v", d)
	}
	// 4th call with 25ms deadline must fail open during limiter wait.
	limCtx, limCancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	_, limErr := rQPS.EvaluateSync(limCtx, spec, ShadowMeta{})
	limCancel()
	if !errors.Is(limErr, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded during limiter wait, got %v", limErr)
	}
	_ = rQPS.Close()

	// 3) A/B sampling + transient fallback + blocked prompt + nil/closed guards.
	var failFirst atomic.Bool
	failFirst.Store(true)
	var blockNext atomic.Bool
	abTr := &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			if blockNext.CompareAndSwap(true, false) {
				return CreateDecisionResponse{
					PromptFeedback: &PromptFeedback{BlockReason: "SAFETY"},
				}, nil
			}
			if req.Model == DefaultModel && failFirst.CompareAndSwap(true, false) {
				return CreateDecisionResponse{}, errors.New("transient 503")
			}
			return CreateDecisionResponse{
				Answers: map[string]Answer{
					"start_profile": {
						Confidence: 0.86,
						Choice:     &ChoiceAnswer{Choice: "reasoning_high"},
					},
				},
			}, nil
		},
	}
	abCfg := DefaultConfig(t.TempDir())
	abCfg.Mode = ModeShadow
	abCfg.Transport = abTr
	abCfg.MaxQPS = -1
	abCfg.ABSampleRate = 0.10
	rAB, err := NewShadowRunner(abCfg)
	if err != nil {
		t.Fatalf("NewShadowRunner ab: %v", err)
	}
	var sawFallback bool
	for i := 0; i < 20; i++ {
		got, evalErr := rAB.EvaluateSync(context.Background(), spec, ShadowMeta{})
		if evalErr != nil {
			t.Fatalf("EvaluateSync ab %d: %v", i, evalErr)
		}
		if got.FallbackUsed {
			sawFallback = true
			if got.UsedModel != FallbackModel {
				t.Fatalf("fallback UsedModel=%q want %q", got.UsedModel, FallbackModel)
			}
		}
	}
	if !sawFallback {
		t.Fatalf("expected fallback on first primary transient error")
	}
	blockNext.Store(true)
	blockedRes, blockErr := rAB.EvaluateSync(context.Background(), spec, ShadowMeta{})
	if blockErr != nil || !blockedRes.Blocked {
		t.Fatalf("expected blocked=true err=nil, got blocked=%v err=%v", blockedRes.Blocked, blockErr)
	}
	st := rAB.Stats()
	if st.ABSampled != 2 || st.Fallbacks != 1 || st.Completed != 21 {
		t.Fatalf("unexpected A/B + fallback stats: %+v", st)
	}
	if err := rAB.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := rAB.EvaluateSync(context.Background(), spec, ShadowMeta{}); err == nil {
		t.Fatalf("expected error on closed ShadowRunner")
	}
	var nilRunner *ShadowRunner
	if _, err := nilRunner.EvaluateSync(context.Background(), spec, ShadowMeta{}); err == nil {
		t.Fatalf("expected error on nil ShadowRunner")
	}

	// 4) Concurrent EvaluateSync + Close under -race.
	raceCfg := DefaultConfig(t.TempDir())
	raceCfg.Mode = ModeShadow
	raceCfg.Transport = fastTr
	raceCfg.MaxQPS = -1
	rRace, err := NewShadowRunner(raceCfg)
	if err != nil {
		t.Fatalf("NewShadowRunner race: %v", err)
	}
	var raceWG sync.WaitGroup
	for g := 0; g < 4; g++ {
		raceWG.Add(1)
		go func() {
			defer raceWG.Done()
			for i := 0; i < 6; i++ {
				_, _ = rRace.EvaluateSync(context.Background(), spec, ShadowMeta{BaselineLabel: "fast_standard"})
			}
		}()
	}
	raceWG.Add(1)
	go func() {
		defer raceWG.Done()
		time.Sleep(2 * time.Millisecond)
		_ = rRace.Close()
	}()
	raceWG.Wait()
	if err := rRace.Close(); err != nil {
		t.Fatalf("idempotent race Close: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseGoroutines+2 {
		t.Fatalf("goroutine leak after EvaluateSync + Close(): base=%d now=%d", baseGoroutines, got)
	}
}

func TestTaperStore_IdempotentSchemaCRUDUpsertAndConcurrentRace(t *testing.T) {
	st, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	ctx := context.Background()

	// Reading before any write MUST create jev_taper_trials idempotently and return empty list.
	empty, err := st.ListTaperTrials(ctx, TaperExperimentFilter{})
	if err != nil {
		t.Fatalf("ListTaperTrials before write: %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("expected 0 trials initially, got %d", len(empty))
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	trial := TaperTrial{
		TrialID:         "trial-h-1",
		ExperimentID:    "exp-alpha-v1",
		Category:        CategoryThinkingEffort,
		CheckpointGroup: "alpha",
		Arm:             "treatment",
		SwarmID:         "swm-1",
		TaskName:        "t1",
		Mode:            "ab",
		Strategy:        "thinking_only",
		StartProfile:    "frontier_heavy",
		InitialModel:    "MODEL_SYNTH_ALPHA_XHIGH",
		FinalModel:      "MODEL_SYNTH_ALPHA_MED",
		StartDecisionID: "jev-start-1",
		OutcomeStatus:   "accepted",
		Notes:           "stepped down after design settled",
		Switches: []TaperSwitchEvent{
			{
				At:                  now.Add(10 * time.Second),
				Action:              "taper_thinking",
				FromModel:           "MODEL_SYNTH_ALPHA_XHIGH",
				ToModel:             "MODEL_SYNTH_ALPHA_MED",
				Reason:              "mechanical test phase",
				DecisionID:          "jev-taper-1",
				Confidence:          0.91,
				StepCount:           12,
				ModelCalls:          5,
				InterruptOverheadMs: 420,
			},
		},
		StartedAt:            now,
		CompletedAt:          now.Add(45 * time.Second),
		CreatedAt:            now.Add(45 * time.Second),
		CostEstimateUSD:      0.42,
		InitialDifficulty:    3.1,
		InterruptOverheadMs:  420,
		DurationMs:           45000,
		TotalTokens:          24000,
		InputTokens:          18000,
		OutputTokens:         6000,
		ThinkingTokens:       3500,
		TotalModelCalls:      10,
		HeavyModelCalls:      4,
		LightModelCalls:      6,
		ShadowSwitchCount:    0,
		EscalationCount:      0,
		Generation:           1,
		DissentCount:         0,
		ReworkCount:          0,
		GraphDifficultyPrior: 1,
		Accepted:             true,
		Gen1Accepted:         true,
	}
	if err := st.RecordTaperTrial(ctx, trial); err != nil {
		t.Fatalf("RecordTaperTrial: %v", err)
	}

	// Idempotent upsert on same TrialID updates values cleanly.
	trial.Notes = "updated note"
	trial.CostEstimateUSD = 0.38
	if err := st.RecordTaperTrial(ctx, trial); err != nil {
		t.Fatalf("RecordTaperTrial upsert: %v", err)
	}

	got, err := st.ListTaperTrials(ctx, TaperExperimentFilter{
		ExperimentID:    "exp-alpha-v1",
		Category:        CategoryThinkingEffort,
		CheckpointGroup: "alpha",
		Arm:             "treatment",
		SwarmID:         "swm-1",
		Mode:            "ab",
		Since:           now,
		Limit:           10,
	})
	if err != nil {
		t.Fatalf("ListTaperTrials: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 trial after upsert, got %d", len(got))
	}
	g := got[0]
	if g.Notes != "updated note" || math.Abs(g.CostEstimateUSD-0.38) > 1e-9 || g.SwitchCount != 1 || len(g.Switches) != 1 {
		t.Fatalf("round-trip mismatch: %+v", g)
	}
	if g.Switches[0].FromModel != "MODEL_SYNTH_ALPHA_XHIGH" || g.Switches[0].ToModel != "MODEL_SYNTH_ALPHA_MED" || g.Switches[0].StepCount != 12 || g.Switches[0].InterruptOverheadMs != 420 {
		t.Fatalf("switch event mismatch: %+v", g.Switches[0])
	}
	if !g.Accepted || !g.Gen1Accepted || g.GraphDifficultyPrior != 1 || g.ThinkingTokens != 3500 {
		t.Fatalf("scalar field mismatch: %+v", g)
	}

	// Concurrent reads/writes/report/close race check.
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for i := 0; i < 6; i++ {
				_ = st.RecordTaperTrial(ctx, TaperTrial{
					ExperimentID:    "race-exp",
					Category:        CategoryModelTier,
					CheckpointGroup: "next-tier",
					Arm:             "control",
					SwarmID:         fmt.Sprintf("swm-%d", wid),
					TaskName:        fmt.Sprintf("task-%d", i),
					InitialModel:    "MODEL_SYNTH_PRO_NEXT",
					FinalModel:      "MODEL_SYNTH_PRO_NEXT",
					Accepted:        true,
					Gen1Accepted:    true,
					Generation:      1,
				})
				_, _ = st.ListTaperTrials(ctx, TaperExperimentFilter{Category: CategoryModelTier})
				_, _ = ComputeTaperExperimentReport(ctx, st, TaperExperimentFilter{})
			}
		}(w)
	}
	wg.Wait()
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestTaperStore_StrictCategoryIsolation(t *testing.T) {
	st, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = st.Close() }()
	ctx := context.Background()

	// Valid trials across every allowed intra-checkpoint thinking_effort ladder and model_tier ladder.
	validTrials := []TaperTrial{
		{TrialID: "ok-a", ExperimentID: "e1", Category: CategoryThinkingEffort, CheckpointGroup: "alpha", Arm: "treatment", InitialModel: "MODEL_SYNTH_ALPHA_XHIGH", FinalModel: "MODEL_SYNTH_ALPHA_MED", Switches: []TaperSwitchEvent{{FromModel: "MODEL_SYNTH_ALPHA_XHIGH", ToModel: "MODEL_SYNTH_ALPHA_HIGH"}, {FromModel: "MODEL_SYNTH_ALPHA_HIGH", ToModel: "MODEL_SYNTH_ALPHA_MED"}}},
		{TrialID: "ok-b", ExperimentID: "e1", Category: CategoryThinkingEffort, CheckpointGroup: "beta", Arm: "treatment", InitialModel: "MODEL_SYNTH_BETA_XHIGH", FinalModel: "MODEL_SYNTH_BETA_LOW"},
		{TrialID: "ok-o", ExperimentID: "e1", Category: CategoryThinkingEffort, CheckpointGroup: "opus", Arm: "treatment", InitialModel: "MODEL_SYNTH_OPUS_MAX", FinalModel: "MODEL_SYNTH_OPUS_MED"},
		{TrialID: "ok-p", ExperimentID: "e1", Category: CategoryThinkingEffort, CheckpointGroup: "peer2", Arm: "treatment", InitialModel: "MODEL_SYNTH_PEER2_HIGH", FinalModel: "MODEL_SYNTH_PEER2_LOW"},
		{TrialID: "ok-m", ExperimentID: "e1", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: "treatment", InitialModel: "MODEL_SYNTH_PRO_NEXT", FinalModel: "MODEL_SYNTH_FLASH_NEXT", Switches: []TaperSwitchEvent{{FromModel: "MODEL_SYNTH_PRO_NEXT", ToModel: "MODEL_SYNTH_FLASH_NEXT"}, {FromModel: "MODEL_SYNTH_FLASH_NEXT", ToModel: "MODEL_SYNTH_LITE"}}},
	}
	for _, tr := range validTrials {
		if err := st.RecordTaperTrial(ctx, tr); err != nil {
			t.Fatalf("expected valid trial %s to succeed, got: %v", tr.TrialID, err)
		}
	}

	// Cross-category / cross-checkpoint violations MUST be hard-rejected.
	invalidTrials := []struct {
		name  string
		trial TaperTrial
	}{
		{"unknown_category", TaperTrial{TrialID: "bad-1", ExperimentID: "e1", Category: "hybrid", CheckpointGroup: "alpha", Arm: "treatment"}},
		{"empty_checkpoint", TaperTrial{TrialID: "bad-2", ExperimentID: "e1", Category: CategoryThinkingEffort, CheckpointGroup: "", Arm: "treatment"}},
		{"thinking_with_next_tier_group", TaperTrial{TrialID: "bad-3", ExperimentID: "e1", Category: CategoryThinkingEffort, CheckpointGroup: "next-tier", Arm: "treatment"}},
		{"thinking_enrolls_pro_next_code", TaperTrial{TrialID: "bad-4", ExperimentID: "e1", Category: CategoryThinkingEffort, CheckpointGroup: "alpha", Arm: "treatment", InitialModel: "MODEL_SYNTH_PRO_NEXT", FinalModel: "MODEL_SYNTH_ALPHA_MED"}},
		{"thinking_enrolls_pro_next_label", TaperTrial{TrialID: "bad-5", ExperimentID: "e1", Category: CategoryThinkingEffort, CheckpointGroup: "alpha", Arm: "treatment", InitialModel: "Gemini Pro Next", FinalModel: "alpha-medium"}},
		{"thinking_enrolls_flash_next_code", TaperTrial{TrialID: "bad-6", ExperimentID: "e1", Category: CategoryThinkingEffort, CheckpointGroup: "beta", Arm: "treatment", InitialModel: "MODEL_SYNTH_BETA_XHIGH", FinalModel: "MODEL_SYNTH_FLASH_NEXT"}},
		{"thinking_cross_checkpoint_alpha_to_beta", TaperTrial{TrialID: "bad-7", ExperimentID: "e1", Category: CategoryThinkingEffort, CheckpointGroup: "alpha", Arm: "treatment", InitialModel: "MODEL_SYNTH_ALPHA_XHIGH", FinalModel: "MODEL_SYNTH_BETA_HIGH"}},
		{"thinking_cross_checkpoint_in_switch", TaperTrial{TrialID: "bad-8", ExperimentID: "e1", Category: CategoryThinkingEffort, CheckpointGroup: "opus", Arm: "treatment", InitialModel: "MODEL_SYNTH_OPUS_MAX", FinalModel: "MODEL_SYNTH_OPUS_MED", Switches: []TaperSwitchEvent{{FromModel: "MODEL_SYNTH_OPUS_MAX", ToModel: "MODEL_SYNTH_PEER2_LOW"}}}},
		{"model_tier_with_alpha_group", TaperTrial{TrialID: "bad-9", ExperimentID: "e1", Category: CategoryModelTier, CheckpointGroup: "alpha", Arm: "treatment"}},
		{"model_tier_with_beta_group", TaperTrial{TrialID: "bad-10", ExperimentID: "e1", Category: CategoryModelTier, CheckpointGroup: "beta", Arm: "treatment"}},
		{"model_tier_mixes_alpha_model", TaperTrial{TrialID: "bad-11", ExperimentID: "e1", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: "treatment", InitialModel: "MODEL_SYNTH_PRO_NEXT", FinalModel: "MODEL_SYNTH_ALPHA_MED"}},
		{"model_tier_mixes_opus_in_switch", TaperTrial{TrialID: "bad-12", ExperimentID: "e1", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: "treatment", InitialModel: "MODEL_SYNTH_PRO_NEXT", FinalModel: "MODEL_SYNTH_FLASH_NEXT", Switches: []TaperSwitchEvent{{FromModel: "MODEL_SYNTH_PRO_NEXT", ToModel: "Claude Opus (Medium)"}}}},
		{"empty_arm", TaperTrial{TrialID: "bad-13", ExperimentID: "e1", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: ""}},
	}
	for _, tc := range invalidTrials {
		if err := st.RecordTaperTrial(ctx, tc.trial); err == nil {
			t.Fatalf("case %s: expected category/checkpoint isolation error, got nil", tc.name)
		}
	}
}

func TestComputeTaperExperimentReport_CohortPartitioningAndVerdicts(t *testing.T) {
	st, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = st.Close() }()
	ctx := context.Background()
	base := time.Now().UTC().Add(-time.Hour)

	recordCohort := func(expID, cat, grp, initCtrl, initTreat, finalTreat string, n int,
		ctrlCost, treatCost float64,
		ctrlHeavy, treatHeavy int,
		ctrlThink, treatThink int64,
		ctrlGen1, treatGen1 int,
	) {
		for i := 0; i < n; i++ {
			cGen1 := i < ctrlGen1
			if err := st.RecordTaperTrial(ctx, TaperTrial{
				TrialID:         fmt.Sprintf("%s-%s-%s-ctrl-%02d", expID, cat, grp, i),
				ExperimentID:    expID,
				Category:        cat,
				CheckpointGroup: grp,
				Arm:             "control",
				InitialModel:    initCtrl,
				FinalModel:      initCtrl,
				CostEstimateUSD: ctrlCost,
				HeavyModelCalls: ctrlHeavy,
				TotalModelCalls: ctrlHeavy,
				ThinkingTokens:  ctrlThink,
				DurationMs:      40000,
				Generation:      1,
				Accepted:        cGen1,
				Gen1Accepted:    cGen1,
				CreatedAt:       base.Add(time.Duration(i) * time.Second),
			}); err != nil {
				t.Fatalf("record control %s/%s: %v", cat, grp, err)
			}
			tGen1 := i < treatGen1
			if err := st.RecordTaperTrial(ctx, TaperTrial{
				TrialID:             fmt.Sprintf("%s-%s-%s-treat-%02d", expID, cat, grp, i),
				ExperimentID:        expID,
				Category:            cat,
				CheckpointGroup:     grp,
				Arm:                 "treatment",
				InitialModel:        initTreat,
				FinalModel:          finalTreat,
				CostEstimateUSD:     treatCost,
				HeavyModelCalls:     treatHeavy,
				LightModelCalls:     ctrlHeavy - treatHeavy,
				TotalModelCalls:     ctrlHeavy,
				ThinkingTokens:      treatThink,
				DurationMs:          32000,
				SwitchCount:         1,
				InterruptOverheadMs: 350,
				Generation:          1,
				Accepted:            tGen1,
				Gen1Accepted:        tGen1,
				CreatedAt:           base.Add(time.Duration(i) * time.Second),
			}); err != nil {
				t.Fatalf("record treatment %s/%s: %v", cat, grp, err)
			}
		}
	}

	// Same experiment_id ("exp-shared") has FOUR distinct cohorts that MUST NEVER mix:
	// 1) (exp-shared, model_tier, next-tier) -> KEEP: 40% cost saved, 50% heavy call cut, 0pp gen1 delta.
	recordCohort("exp-shared", CategoryModelTier, "next-tier", "MODEL_SYNTH_PRO_NEXT", "MODEL_SYNTH_PRO_NEXT", "MODEL_SYNTH_FLASH_NEXT", 6,
		1.00, 0.60, 10, 5, 1000, 900, 6, 6)
	// 2) (exp-shared, thinking_effort, alpha) -> KEEP: 25% cost saved, 40% thinking saved, 0pp gen1 delta.
	recordCohort("exp-shared", CategoryThinkingEffort, "alpha", "MODEL_SYNTH_ALPHA_XHIGH", "MODEL_SYNTH_ALPHA_XHIGH", "MODEL_SYNTH_ALPHA_MED", 6,
		0.80, 0.60, 8, 4, 5000, 3000, 6, 6)
	// 3) (exp-shared, thinking_effort, beta) -> TOSS: -50pp gen1 accept drop despite token savings.
	recordCohort("exp-shared", CategoryThinkingEffort, "beta", "MODEL_SYNTH_BETA_XHIGH", "MODEL_SYNTH_BETA_XHIGH", "MODEL_SYNTH_BETA_LOW", 6,
		0.50, 0.35, 8, 3, 4000, 2000, 6, 3)
	// 4) (exp-shared, thinking_effort, opus) -> INSUFFICIENT_DATA (only 2 per arm < 5).
	recordCohort("exp-shared", CategoryThinkingEffort, "opus", "MODEL_SYNTH_OPUS_MAX", "MODEL_SYNTH_OPUS_MAX", "MODEL_SYNTH_OPUS_MED", 2,
		1.20, 0.90, 8, 4, 6000, 3600, 2, 2)
	// 5) Separate experiment_id ("exp-tune") -> TUNE (modest 5% cost savings, <10% keep bar, quality preserved).
	recordCohort("exp-tune", CategoryModelTier, "next-tier", "MODEL_SYNTH_PRO_NEXT", "MODEL_SYNTH_PRO_NEXT", "MODEL_SYNTH_FLASH_NEXT", 5,
		1.00, 0.95, 10, 9, 1000, 1000, 5, 5)

	rep, err := ComputeTaperExperimentReport(ctx, st, TaperExperimentFilter{})
	if err != nil {
		t.Fatalf("ComputeTaperExperimentReport: %v", err)
	}
	if !rep.CategoryIsolated {
		t.Fatalf("expected CategoryIsolated=true")
	}
	if len(rep.Cohorts) != 5 {
		t.Fatalf("expected 5 strictly isolated cohorts, got %d", len(rep.Cohorts))
	}
	if rep.CategoryCounts[CategoryModelTier] != 22 || rep.CategoryCounts[CategoryThinkingEffort] != 28 {
		t.Fatalf("unexpected category counts: %+v", rep.CategoryCounts)
	}

	// Deterministic sort order by (ExperimentID, Category, CheckpointGroup).
	byKey := make(map[string]TaperCohortReport, len(rep.Cohorts))
	for _, c := range rep.Cohorts {
		k := fmt.Sprintf("%s|%s|%s", c.ExperimentID, c.Category, c.CheckpointGroup)
		byKey[k] = c
	}

	// Verify model_tier/next-tier cohort metrics are untouched by thinking_effort cohorts.
	mt := byKey["exp-shared|model_tier|next-tier"]
	if mt.TotalTrials != 12 || mt.Control.N != 6 || len(mt.Treatments) != 1 {
		t.Fatalf("unexpected model_tier cohort shape: %+v", mt)
	}
	mtTr := mt.Treatments[0]
	if math.Abs(mtTr.CostSavedPct-40.0) > 1e-6 || math.Abs(mtTr.HeavyCallReductionPct-50.0) > 1e-6 ||
		math.Abs(mtTr.ThinkingTokenSavedPct-10.0) > 1e-6 || math.Abs(mtTr.Gen1AcceptDeltaPct) > 1e-6 {
		t.Fatalf("unexpected model_tier deltas (possible cross-category bleed!): %+v", mtTr)
	}
	if mtTr.Verdict != VerdictKeep || mt.Verdict != VerdictKeep {
		t.Fatalf("expected KEEP for model_tier/next-tier, got arm=%q cohort=%q", mtTr.Verdict, mt.Verdict)
	}

	// Verify thinking_effort/alpha cohort metrics are untouched by beta/opus/next-tier.
	hy := byKey["exp-shared|thinking_effort|alpha"]
	hyTr := hy.Treatments[0]
	if math.Abs(hyTr.CostSavedPct-25.0) > 1e-6 || math.Abs(hyTr.ThinkingTokenSavedPct-40.0) > 1e-6 ||
		math.Abs(hyTr.HeavyCallReductionPct-50.0) > 1e-6 || math.Abs(hyTr.Gen1AcceptDeltaPct) > 1e-6 {
		t.Fatalf("unexpected alpha deltas: %+v", hyTr)
	}
	if hyTr.Verdict != VerdictKeep || hy.Verdict != VerdictKeep {
		t.Fatalf("expected KEEP for thinking_effort/alpha, got arm=%q cohort=%q", hyTr.Verdict, hy.Verdict)
	}

	// Verify thinking_effort/beta cohort gets TOSS on quality regression.
	ne := byKey["exp-shared|thinking_effort|beta"]
	if ne.Treatments[0].Verdict != VerdictToss || ne.Verdict != VerdictToss || math.Abs(ne.Treatments[0].Gen1AcceptDeltaPct-(-50.0)) > 1e-6 {
		t.Fatalf("expected TOSS (-50pp gen1 delta) for beta, got %+v", ne.Treatments[0])
	}

	// Verify thinking_effort/opus gets INSUFFICIENT_DATA.
	op := byKey["exp-shared|thinking_effort|opus"]
	if op.Treatments[0].Verdict != VerdictInsufficientData || op.Verdict != VerdictInsufficientData {
		t.Fatalf("expected INSUFFICIENT_DATA for opus, got arm=%q cohort=%q", op.Treatments[0].Verdict, op.Verdict)
	}

	// Verify exp-tune gets TUNE.
	tu := byKey["exp-tune|model_tier|next-tier"]
	if tu.Treatments[0].Verdict != VerdictTune || tu.Verdict != VerdictTune {
		t.Fatalf("expected TUNE for exp-tune, got arm=%q cohort=%q (%s)", tu.Treatments[0].Verdict, tu.Verdict, tu.Treatments[0].VerdictReason)
	}

	// Category filter returns ONLY that category's cohorts.
	onlyThinking, err := ComputeTaperExperimentReport(ctx, st, TaperExperimentFilter{Category: CategoryThinkingEffort})
	if err != nil {
		t.Fatalf("ComputeTaperExperimentReport filtered: %v", err)
	}
	if len(onlyThinking.Cohorts) != 3 {
		t.Fatalf("expected 3 thinking_effort cohorts, got %d", len(onlyThinking.Cohorts))
	}
	for _, c := range onlyThinking.Cohorts {
		if c.Category != CategoryThinkingEffort {
			t.Fatalf("category filter leaked %q cohort", c.Category)
		}
	}

	// In-memory aggregation explicitly rejects contaminated synthetic trials without poisoning cohorts.
	dirtyRep := ComputeTaperExperimentReportFromTrials([]TaperTrial{
		{ExperimentID: "e", Category: CategoryThinkingEffort, CheckpointGroup: "next-tier", Arm: "treatment"},
		{ExperimentID: "e", Category: CategoryModelTier, CheckpointGroup: "alpha", Arm: "treatment"},
		{ExperimentID: "e", Category: CategoryThinkingEffort, CheckpointGroup: "alpha", Arm: "control", InitialModel: "MODEL_SYNTH_ALPHA_XHIGH", FinalModel: "MODEL_SYNTH_ALPHA_XHIGH"},
	}, TaperExperimentFilter{}, DefaultTaperReportThresholds())
	if dirtyRep.CrossCategoryRejected != 2 || dirtyRep.TotalTrials != 1 || len(dirtyRep.Cohorts) != 1 {
		t.Fatalf("expected 2 rejected contaminated trials and 1 clean trial, got %+v", dirtyRep)
	}

	// Nil store fails safely.
	nilRep, err := ComputeTaperExperimentReport(ctx, nil, TaperExperimentFilter{})
	if err != nil || !nilRep.CategoryIsolated || len(nilRep.Cohorts) != 0 {
		t.Fatalf("nil store report mismatch: rep=%+v err=%v", nilRep, err)
	}
}

func TestTaperTypes_PointerGroupingAndZeroSQLiteDriverImports(t *testing.T) {
	// 1) Verify ZERO SQLite driver imports in ANY non-test file in internal/decisions.
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.ToLower(strings.Trim(imp.Path.Value, `"`))
			if strings.Contains(p, "sqlite") {
				t.Fatalf("production file %s MUST NOT import SQLite driver %q (use database/sql only)", name, p)
			}
		}
	}

	// 2) Verify strict pointer-field grouping on all new exported structs (all pointer fields before scalar tail).
	var containsPtr func(reflect.Type) bool
	containsPtr = func(rt reflect.Type) bool {
		switch rt.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
			return true
		case reflect.Array:
			return rt.Len() > 0 && containsPtr(rt.Elem())
		case reflect.Struct:
			for i := 0; i < rt.NumField(); i++ {
				if containsPtr(rt.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}

	for _, tc := range []struct {
		name string
		typ  reflect.Type
	}{
		{"SyncDecisionResult", reflect.TypeOf(SyncDecisionResult{})},
		{"TaskStartRouterInput", reflect.TypeOf(TaskStartRouterInput{})},
		{"ModelTaperInput", reflect.TypeOf(ModelTaperInput{})},
		{"TaperSwitchEvent", reflect.TypeOf(TaperSwitchEvent{})},
		{"TaperTrial", reflect.TypeOf(TaperTrial{})},
		{"TaperExperimentFilter", reflect.TypeOf(TaperExperimentFilter{})},
		{"TaperArmStats", reflect.TypeOf(TaperArmStats{})},
		{"TaperCohortReport", reflect.TypeOf(TaperCohortReport{})},
		{"TaperExperimentReport", reflect.TypeOf(TaperExperimentReport{})},
	} {
		seenScalar := false
		for i := 0; i < tc.typ.NumField(); i++ {
			f := tc.typ.Field(i)
			isPtr := containsPtr(f.Type)
			if !isPtr {
				seenScalar = true
			} else if seenScalar {
				t.Fatalf("struct %s has pointer-containing field %s (%s) after scalar field", tc.name, f.Name, f.Type)
			}
		}
	}
}

func TestTaperStore_SwitchTelemetryRoundTripAndOmitEmpty(t *testing.T) {
	st, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = st.Close() }()

	// Zero optional telemetry fields (including nil CachePreserved) are omitted from JSON.
	emptyEv := TaperSwitchEvent{Action: "taper_thinking", FromModel: "a", ToModel: "b"}
	rawEmpty, err := json.Marshal(emptyEv)
	if err != nil {
		t.Fatalf("marshal empty switch: %v", err)
	}
	for _, omitted := range []string{
		"cache_preserved", "context_tokens", "cache_bust_tokens", "canceled_calls",
		"cache_cold_before", "deferred_for_planner", "is_single_jump",
		"estimated_bust_usd", "estimated_savings_usd",
		"direction", "switch_kind", "from_rank", "to_rank",
	} {
		if strings.Contains(string(rawEmpty), `"`+omitted+`"`) {
			t.Fatalf("expected %q to be omitted from empty switch JSON: %s", omitted, rawEmpty)
		}
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	trial := TaperTrial{
		TrialID:         "sw-telemetry-1",
		ExperimentID:    "exp-sw",
		Category:        CategoryThinkingEffort,
		CheckpointGroup: "alpha",
		Arm:             "treatment",
		InitialModel:    "MODEL_SYNTH_ALPHA_XHIGH",
		FinalModel:      "MODEL_SYNTH_ALPHA_LOW",
		Switches: []TaperSwitchEvent{
			{
				CachePreserved:      boolPtr(false),
				At:                  now,
				Action:              "taper_thinking",
				FromModel:           "MODEL_SYNTH_ALPHA_XHIGH",
				ToModel:             "MODEL_SYNTH_ALPHA_MED",
				Direction:           TaperDirectionDown,
				SwitchKind:          TaperSwitchKindMidtaskTaper,
				ContextTokens:       84_000,
				CacheBustTokens:     84_000,
				CanceledCalls:       1,
				FromRank:            4,
				ToRank:              2,
				CacheColdBefore:     true,
				DeferredForPlanner:  true,
				IsSingleJump:        true,
				EstimatedBustUSD:    0.0378,
				EstimatedSavingsUSD: 0.125,
			},
			{
				CachePreserved: boolPtr(true),
				At:             now.Add(time.Second),
				Action:         "taper_thinking",
				FromModel:      "MODEL_SYNTH_ALPHA_MED",
				ToModel:        "MODEL_SYNTH_ALPHA_LOW",
				ContextTokens:  92_000,
			},
			{
				At:        now.Add(2 * time.Second),
				Action:    "escalate",
				FromModel: "MODEL_SYNTH_ALPHA_LOW",
				ToModel:   "MODEL_SYNTH_ALPHA_MED",
			},
		},
		CreatedAt: now,
	}
	ctx := context.Background()
	if err := st.RecordTaperTrial(ctx, trial); err != nil {
		t.Fatalf("RecordTaperTrial: %v", err)
	}
	rows, err := st.ListTaperTrials(ctx, TaperExperimentFilter{ExperimentID: "exp-sw"})
	if err != nil || len(rows) != 1 || len(rows[0].Switches) != 3 {
		t.Fatalf("ListTaperTrials = %+v, err=%v", rows, err)
	}
	sw0 := rows[0].Switches[0]
	if sw0.CachePreserved == nil || *sw0.CachePreserved ||
		sw0.ContextTokens != 84_000 || sw0.CacheBustTokens != 84_000 || sw0.CanceledCalls != 1 ||
		sw0.Direction != TaperDirectionDown || sw0.SwitchKind != TaperSwitchKindMidtaskTaper ||
		sw0.FromRank != 4 || sw0.ToRank != 2 ||
		!sw0.CacheColdBefore || !sw0.DeferredForPlanner || !sw0.IsSingleJump ||
		math.Abs(sw0.EstimatedBustUSD-0.0378) > 1e-9 || math.Abs(sw0.EstimatedSavingsUSD-0.125) > 1e-9 {
		t.Fatalf("sw0 round-trip mismatch: %+v", sw0)
	}
	if rows[0].Switches[1].CachePreserved == nil || !*rows[0].Switches[1].CachePreserved {
		t.Fatalf("sw1 expected CachePreserved=true, got %+v", rows[0].Switches[1])
	}
	if rows[0].Switches[2].CachePreserved != nil {
		t.Fatalf("sw2 expected CachePreserved=nil, got %v", *rows[0].Switches[2].CachePreserved)
	}
}
