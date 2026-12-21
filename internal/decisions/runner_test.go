package decisions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

type mockTransport struct {
	fn func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error)
}

func (m *mockTransport) Name() string { return "mock" }
func (m *mockTransport) CreateDecision(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
	return m.fn(ctx, req)
}

func TestNewShadowRunnerFromEnv_OffAndDefaults(t *testing.T) {
	restorePub := modelprofile.SetActiveForTest(modelprofile.PublicDefault())
	defer restorePub()

	t.Setenv("NECTERE_JEV_MODE", "")
	t.Setenv("NECTERE_DECISIONS_MODE", "")
	t.Setenv("NECTERE_JEV_QUOTA_BUCKET", "")
	t.Setenv("NECTERE_DECISIONS_QUOTA_BUCKET", "")
	t.Setenv("NECTERE_JEV_STUBBY_TARGET", "")
	t.Setenv("NECTERE_DECISIONS_TARGET", "")
	t.Setenv("NECTERE_JEV_LOCAL_PROXY_URL", "")
	t.Setenv("NECTERE_DECISIONS_LOCAL_PROXY_URL", "")

	pubCfg := DefaultConfig(t.TempDir())
	if pubCfg.Mode != ModeOff || pubCfg.QuotaBucket != "" || pubCfg.StubbyTarget != "" || pubCfg.LocalProxyURL != "" {
		t.Fatalf("expected public DefaultConfig off with empty endpoints, got %+v", pubCfg)
	}
	if r := NewShadowRunnerFromEnv(t.TempDir()); r != nil {
		_ = r.Close()
		t.Fatalf("expected nil ShadowRunner on public default when mode env is unset")
	}

	overlay := modelprofile.PublicDefault()
	overlay.DecisionsDefaultMode = ModeShadow
	overlay.DecisionsQuotaBucket = "team-a/bucket-b"
	overlay.DecisionsStubbyTarget = "rpc://decisions-test"
	overlay.DecisionsLocalProxyURL = "http://127.0.0.1:18775/v1beta/decisions"
	restoreOverlay := modelprofile.SetActiveForTest(overlay)
	defer restoreOverlay()

	t.Setenv("NECTERE_JEV_MODE", "off")
	t.Setenv("NECTERE_DECISIONS_MODE", "")
	if r := NewShadowRunnerFromEnv(t.TempDir()); r != nil {
		_ = r.Close()
		t.Fatalf("expected nil ShadowRunner when NECTERE_JEV_MODE=off overrides profile")
	}

	t.Setenv("NECTERE_JEV_MODE", "")
	t.Setenv("NECTERE_DECISIONS_MODE", "off")
	if r := NewShadowRunnerFromEnv(t.TempDir()); r != nil {
		_ = r.Close()
		t.Fatalf("expected nil ShadowRunner when NECTERE_DECISIONS_MODE=off overrides profile")
	}

	t.Setenv("NECTERE_DECISIONS_MODE", "")
	dir := t.TempDir()
	ovCfg := ConfigFromEnv(dir)
	if ovCfg.StubbyTarget != overlay.DecisionsStubbyTarget || ovCfg.LocalProxyURL != overlay.DecisionsLocalProxyURL {
		t.Fatalf("expected profile endpoint defaults, got %+v", ovCfg)
	}
	r := NewShadowRunnerFromEnv(dir)
	if r == nil {
		t.Fatalf("expected non-nil ShadowRunner when active profile enables shadow mode")
	}
	defer func() { _ = r.Close() }()

	if r.model != DefaultModel || r.fallbackModel != FallbackModel || r.abModel != DefaultABModel {
		t.Fatalf("unexpected models: model=%q fallback=%q ab=%q", r.model, r.fallbackModel, r.abModel)
	}
	if r.abSampleRate != DefaultABSampleRate || r.quotaBucket != overlay.DecisionsQuotaBucket {
		t.Fatalf("unexpected abRate=%v bucket=%q", r.abSampleRate, r.quotaBucket)
	}
	if r.maxConcurrency != DefaultMaxConcurrency || r.queueCap != DefaultQueueCap {
		t.Fatalf("unexpected conc=%d cap=%d", r.maxConcurrency, r.queueCap)
	}
	if r.Store() == nil || r.Store().DBPath() != filepath.Join(dir, ShadowDBFileName) {
		t.Fatalf("expected jev_shadow.db in %s, got %v", dir, r.Store())
	}
}

func TestShadowRunner_ABSamplingAndFallback(t *testing.T) {
	var mu sync.Mutex
	modelCounts := make(map[string]int)
	var failFirstV5 atomic.Bool
	failFirstV5.Store(true)

	tr := &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			mu.Lock()
			modelCounts[req.Model]++
			mu.Unlock()
			if req.Model == DefaultModel && failFirstV5.CompareAndSwap(true, false) {
				return CreateDecisionResponse{}, errors.New("simulated v5xs transient error")
			}
			choice := "retry"
			if req.Model == FallbackModel {
				choice = "escalate_model"
			}
			return CreateDecisionResponse{
				Answers: map[string]Answer{
					"action": {
						Confidence:    0.90,
						Applicability: 1.0,
						Choice: &ChoiceAnswer{
							Choice:        choice,
							Probabilities: map[string]float64{"retry": 0.90, "escalate_model": 0.10},
						},
					},
				},
				Usage: &Usage{TotalInputTokens: 120},
			}, nil
		},
	}

	cfg := DefaultConfig(t.TempDir())
	cfg.Mode = ModeShadow
	cfg.Transport = tr
	cfg.MaxQPS = -1   // no artificial rate delay for 50-call A/B verification
	cfg.QueueCap = 64 // 50-call burst exceeds DefaultQueueCap (15)
	r, err := NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = r.Close() }()

	for i := 0; i < 50; i++ {
		spec := BuildDAGReflexPrompt(DAGReflexInput{
			RunID:        "r1",
			NodeID:       "n1",
			ErrorMessage: "timeout",
		})
		ok := r.SubmitPrompt(spec, ShadowMeta{
			DecisionID:    "dec-" + string(rune('a'+i%26)) + "-" + time.Now().Format("150405.000000000"),
			BaselineLabel: "retry",
		})
		if !ok {
			t.Fatalf("SubmitPrompt %d dropped unexpectedly", i)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	st := r.Stats()
	if st.Completed != 50 || st.Errors != 0 {
		t.Fatalf("expected 50 completed with 0 errors after fallback, got %+v", st)
	}
	if st.Fallbacks != 1 {
		t.Fatalf("expected 1 fallback on simulated v5xs error, got %d", st.Fallbacks)
	}
	if st.ABSampled != 5 {
		t.Fatalf("expected exact 10%% (5/50) A/B samples, got %d", st.ABSampled)
	}

	// Verify persisted observations keep PredictedBool == nil for Choice questions.
	evals, err := r.Store().ListJoinedEvaluations(ctx, ScorecardFilter{})
	if err != nil {
		t.Fatalf("ListJoinedEvaluations: %v", err)
	}
	if len(evals) != 50 {
		t.Fatalf("expected 50 stored observations, got %d", len(evals))
	}
	var sawFallback bool
	for _, ev := range evals {
		if ev.Observation.PredictedBool != nil {
			t.Fatalf("Choice observation %s must have PredictedBool == nil, got %v", ev.Observation.DecisionID, *ev.Observation.PredictedBool)
		}
		if ev.Observation.FallbackUsed {
			sawFallback = true
			if ev.Observation.Model != FallbackModel {
				t.Fatalf("fallback observation recorded model %q instead of %q", ev.Observation.Model, FallbackModel)
			}
		}
	}
	if !sawFallback {
		t.Fatalf("expected fallback_used=true persisted in SQLite")
	}
}

func TestShadowRunner_QueueCap128DropNewestAndConcurrency4(t *testing.T) {
	entered := make(chan struct{}, 16)
	release := make(chan struct{})
	var curConc, maxConc atomic.Int32

	tr := &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			c := curConc.Add(1)
			for {
				prev := maxConc.Load()
				if c <= prev || maxConc.CompareAndSwap(prev, c) {
					break
				}
			}
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-ctx.Done():
			}
			curConc.Add(-1)
			return CreateDecisionResponse{
				Answers: map[string]Answer{
					"cost_tier": {Confidence: 0.9, Choice: &ChoiceAnswer{Choice: "standard"}},
				},
			}, nil
		},
	}

	const testQueueCap = 128
	cfg := DefaultConfig(t.TempDir())
	cfg.Mode = ModeShadow
	cfg.Transport = tr
	cfg.MaxQPS = -1
	cfg.QueueCap = testQueueCap
	r, err := NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() {
		close(release)
		_ = r.Close()
	}()

	spec := BuildCostRouterPrompt(CostRouterInput{TaskName: "t1", Purpose: "route task"})

	// Saturate all 4 workers at the barrier.
	for i := 0; i < DefaultMaxConcurrency; i++ {
		if !r.SubmitPrompt(spec, ShadowMeta{}) {
			t.Fatalf("initial worker slot %d should enqueue", i)
		}
	}
	for i := 0; i < DefaultMaxConcurrency; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for worker %d to enter transport", i)
		}
	}

	// Fill all 128 bounded queue slots without blocking.
	startFill := time.Now()
	for i := 0; i < testQueueCap; i++ {
		if !r.SubmitPrompt(spec, ShadowMeta{}) {
			t.Fatalf("queue slot %d/%d should not drop while workers blocked", i, testQueueCap)
		}
	}
	// Next 10 items MUST drop immediately (drop-newest, never blocks caller).
	for i := 0; i < 10; i++ {
		if r.SubmitPrompt(spec, ShadowMeta{}) {
			t.Fatalf("overflow item %d should have been dropped when queue full", i)
		}
	}
	if elapsed := time.Since(startFill); elapsed > 200*time.Millisecond {
		t.Fatalf("non-blocking Submit took too long: %v", elapsed)
	}

	st := r.Stats()
	if st.Enqueued != uint64(DefaultMaxConcurrency+testQueueCap) || st.Dropped != 10 {
		t.Fatalf("unexpected stats before release: %+v", st)
	}
	if maxConc.Load() != int32(DefaultMaxConcurrency) {
		t.Fatalf("expected max concurrency=%d, got %d", DefaultMaxConcurrency, maxConc.Load())
	}
}

func TestShadowRunner_RateLimit2QPSAndZeroGoroutineLeak(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	tr := &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			return CreateDecisionResponse{
				Answers: map[string]Answer{
					"triage_action": {Confidence: 0.85, Choice: &ChoiceAnswer{Choice: "rework"}},
				},
			}, nil
		},
	}

	cfg := DefaultConfig(t.TempDir())
	cfg.Mode = ModeShadow
	cfg.Transport = tr
	// Default MaxQPS = 2.0 (1 call / 500ms). 4 calls => >= ~1.5s elapsed.
	r, err := NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}

	spec := BuildDissentTriagePrompt(DissentTriageInput{SwarmID: "s1", TaskName: "t1", Assessment: "bug"})
	start := time.Now()
	for i := 0; i < 4; i++ {
		if !r.SubmitPrompt(spec, ShadowMeta{}) {
			t.Fatalf("submit %d failed", i)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 1300*time.Millisecond {
		t.Fatalf("expected 4 calls at 2.0 QPS to take >=1.3s, took %v", elapsed)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify background goroutines terminate cleanly after Close().
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseGoroutines+2 {
		t.Fatalf("goroutine leak after Close(): base=%d now=%d", baseGoroutines, got)
	}
}

func TestBuildObservation_ChoiceLeavesPredictedBoolNil(t *testing.T) {
	for _, tc := range []struct {
		hook   string
		spec   PromptSpec
		choice string
	}{
		{
			hook:   HookDAGReflex,
			spec:   BuildDAGReflexPrompt(DAGReflexInput{NodeID: "n1", ErrorMessage: "err"}),
			choice: "retry",
		},
		{
			hook:   HookBranchPrune,
			spec:   BuildBranchPrunePrompt(BranchPruneInput{ParentSwarmID: "s1", ChildSwarmID: "c1", Hypothesis: "h1"}),
			choice: "keep",
		},
		{
			hook:   HookDissentTriage,
			spec:   BuildDissentTriagePrompt(DissentTriageInput{SwarmID: "s1", TaskName: "t1", Assessment: "defect"}),
			choice: "override_accept",
		},
	} {
		obs := buildObservation(
			ShadowRequest{Spec: tc.spec, Meta: ShadowMeta{DecisionID: "d-" + tc.hook}},
			CreateDecisionResponse{
				Answers: map[string]Answer{
					tc.spec.PrimaryQuestionID: {
						Confidence:    0.91,
						Applicability: 1.0,
						Choice: &ChoiceAnswer{
							Choice:        tc.choice,
							Probabilities: map[string]float64{tc.choice: 0.91},
						},
					},
				},
				Usage: &Usage{TotalInputTokens: 64},
			},
			42,
			DefaultModel,
			"v5xs",
			false,
			nil,
			time.Now().UTC(),
		)
		if obs.PredictedBool != nil {
			t.Fatalf("%s Choice observation must have nil PredictedBool, got %v", tc.hook, *obs.PredictedBool)
		}
		if !strings.EqualFold(obs.PredictedLabel, tc.choice) {
			t.Fatalf("%s PredictedLabel=%q want %q", tc.hook, obs.PredictedLabel, tc.choice)
		}
	}

	// Noul question SHOULD populate PredictedBool.
	lintSpec := BuildPlanLintPrompt(PlanLintInput{PipelineName: "p1", NodeCount: 2})
	noulObs := buildObservation(
		ShadowRequest{Spec: lintSpec, Meta: ShadowMeta{DecisionID: "d-noul"}},
		CreateDecisionResponse{
			Answers: map[string]Answer{
				lintSpec.PrimaryQuestionID: {
					Confidence:    0.88,
					Applicability: 1.0,
					Noul: &NoulAnswer{
						Value:            true,
						Noul:             0.88,
						TrueProbability:  0.88,
						FalseProbability: 0.12,
					},
				},
			},
		},
		25,
		DefaultModel,
		"v5xs",
		false,
		nil,
		time.Now().UTC(),
	)
	if noulObs.PredictedBool == nil || !*noulObs.PredictedBool {
		t.Fatalf("Noul observation must populate PredictedBool=true, got %v", noulObs.PredictedBool)
	}
}

func TestShadowRunner_BlockedFeedbackAsyncOutcomesAndEnvOverrides(t *testing.T) {
	t.Setenv("NECTERE_JEV_MODE", "shadow")
	t.Setenv("NECTERE_JEV_TRANSPORT", "http")
	t.Setenv("NECTERE_JEV_QUOTA_BUCKET", "custom-team/custom-bucket")
	t.Setenv("NECTERE_JEV_AB_RATE", "0.25")
	t.Setenv("NECTERE_JEV_MAX_QPS", "5.0")
	t.Setenv("NECTERE_JEV_MAX_CONCURRENCY", "2")
	t.Setenv("NECTERE_JEV_QUEUE_CAP", "64")

	envCfg := ConfigFromEnv(t.TempDir())
	if envCfg.TransportKind != TransportHTTP || envCfg.QuotaBucket != "custom-team/custom-bucket" ||
		envCfg.ABSampleRate != 0.25 || envCfg.MaxQPS != 5.0 || envCfg.MaxConcurrency != 2 || envCfg.QueueCap != 64 {
		t.Fatalf("unexpected ConfigFromEnv overrides: %+v", envCfg)
	}

	tr := &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			return CreateDecisionResponse{
				PromptFeedback: &PromptFeedback{
					BlockReason:        "SAFETY",
					BlockReasonMessage: "blocked by policy",
				},
				Usage: &Usage{TotalInputTokens: 55},
			}, nil
		},
	}
	cfg := DefaultConfig(t.TempDir())
	cfg.Mode = ModeShadow
	cfg.Transport = tr
	cfg.MaxQPS = -1
	r, err := NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() {
		_ = r.Close()
		_ = r.Close() // idempotent second close
	}()

	spec := BuildCostRouterPrompt(CostRouterInput{TaskName: "t1", Purpose: "route task"})
	if !r.SubmitPrompt(spec, ShadowMeta{DecisionID: "dec-blocked-1", BaselineLabel: "standard"}) {
		t.Fatalf("SubmitPrompt blocked case failed")
	}
	if !r.RecordOutcomeAsync(Outcome{
		DecisionID:  "dec-blocked-1",
		Hook:        HookCostRouter,
		ActualLabel: "standard",
	}) {
		t.Fatalf("RecordOutcomeAsync failed")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	sc, err := r.Scorecard(ctx, ScorecardFilter{Hook: HookCostRouter})
	if err != nil {
		t.Fatalf("Scorecard: %v", err)
	}
	if sc.N != 1 || sc.BlockedCount != 1 {
		t.Fatalf("expected N=1 BlockedCount=1, got %+v", sc)
	}
}

func TestAutoTransport_LocalProxyAndUnavailableFailOpen(t *testing.T) {
	var hits atomic.Int32
	var return502 atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true,"raw_decisions":true,"backend":"beyond_client"}`))
		case "/v1beta/decisions":
			hits.Add(1)
			if return502.Load() {
				http.Error(w, `{"error":"upstream rate limit"}`, http.StatusBadGateway)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"answers": map[string]any{
					"cost_tier": map[string]any{
						"confidence":    0.94,
						"applicability": 1.0,
						"choice": map[string]any{
							"choice":        "complex",
							"probabilities": map[string]float64{"complex": 0.94, "standard": 0.06},
						},
					},
				},
				"usage": map[string]any{"total_input_tokens": 99},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	at := NewAutoTransport(AutoTransportConfig{
		LocalProxyURL: srv.URL + "/v1beta/decisions",
		LookPath:      func(string) (string, error) { return "", errors.New("not found") },
		Timeout:       2 * time.Second,
	})
	defer func() { _ = at.Close() }()

	if !at.IsFast() {
		t.Fatal("expected AutoTransport.IsFast() == true for healthy local proxy")
	}
	spec := BuildCostRouterPrompt(CostRouterInput{TaskName: "t_race", Purpose: "Fix mutex race"})
	resp, err := at.CreateDecision(context.Background(), spec.Request)
	if err != nil {
		t.Fatalf("CreateDecision via local proxy: %v", err)
	}
	if resp.Answers["cost_tier"].Choice == nil || resp.Answers["cost_tier"].Choice.Choice != "complex" || hits.Load() != 1 {
		t.Fatalf("unexpected proxy response=%+v hits=%d", resp, hits.Load())
	}

	// Upstream HTTP 502 must NOT demote a reachable local proxy back to stubby CLI.
	return502.Store(true)
	if _, err := at.CreateDecision(context.Background(), spec.Request); err == nil {
		t.Fatal("expected error on HTTP 502")
	}
	if !at.IsFast() {
		t.Fatal("expected AutoTransport to remain on local proxy after upstream HTTP 502")
	}
	return502.Store(false)

	// Without raw_decisions=true or stubby on PATH, fail open immediately with ErrDecisionsUnavailable.
	legacySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true,"backend":"beyond_client"}`))
	}))
	defer legacySrv.Close()

	atUnavail := NewAutoTransport(AutoTransportConfig{
		LocalProxyURL: legacySrv.URL + "/v1beta/decisions",
		StubbyTarget:  "rpc://decisions-test",
		LookPath:      func(string) (string, error) { return "", errors.New("missing stubby") },
		Timeout:       time.Second,
	})
	defer func() { _ = atUnavail.Close() }()

	if atUnavail.IsFast() {
		t.Fatal("expected IsFast() == false when proxy lacks raw_decisions")
	}
	if _, err := atUnavail.CreateDecision(context.Background(), spec.Request); !errors.Is(err, ErrDecisionsUnavailable) {
		t.Fatalf("expected ErrDecisionsUnavailable, got %v", err)
	}

	// Without LocalProxyURL or StubbyTarget, fail open with zero LookPath probing.
	lookPathCalled := false
	atEmpty := NewAutoTransport(AutoTransportConfig{
		LookPath: func(string) (string, error) {
			lookPathCalled = true
			return "/usr/bin/stubby", nil
		},
		Timeout: time.Second,
	})
	defer func() { _ = atEmpty.Close() }()
	if _, err := atEmpty.CreateDecision(context.Background(), spec.Request); !errors.Is(err, ErrDecisionsUnavailable) {
		t.Fatalf("expected ErrDecisionsUnavailable when unconfigured, got %v", err)
	}
	if lookPathCalled {
		t.Fatal("expected AutoTransport not to call LookPath when StubbyTarget is empty")
	}
}

func TestCircuitBreakerAndFallbackDecider(t *testing.T) {
	now := time.Now()
	var calls atomic.Int32
	shouldFail := atomic.Bool{}
	shouldFail.Store(true)
	inner := &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			calls.Add(1)
			if shouldFail.Load() {
				return CreateDecisionResponse{}, errors.New("connection refused")
			}
			return CreateDecisionResponse{
				Answers: map[string]Answer{
					"cost_tier": {Confidence: 0.9, Choice: &ChoiceAnswer{Choice: "standard"}},
				},
			}, nil
		},
	}
	cb := NewCircuitBreakerTransport(inner, 2, 30*time.Second).(*CircuitBreakerTransport)
	cb.nowFn = func() time.Time { return now }

	spec := BuildCostRouterPrompt(CostRouterInput{TaskName: "t1", Purpose: "impl helper"})
	_, _ = cb.CreateDecision(context.Background(), spec.Request)
	_, _ = cb.CreateDecision(context.Background(), spec.Request)
	if !cb.CircuitOpen() {
		t.Fatal("expected circuit breaker open after 2 consecutive failures")
	}
	if _, err := cb.CreateDecision(context.Background(), spec.Request); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected breaker to short-circuit 3rd call, inner calls=%d", calls.Load())
	}

	// Half-open probe after cooldown resets breaker on success.
	now = now.Add(31 * time.Second)
	shouldFail.Store(false)
	resp, err := cb.CreateDecision(context.Background(), spec.Request)
	if err != nil || resp.Answers["cost_tier"].Choice.Choice != "standard" || cb.CircuitOpen() {
		t.Fatalf("expected half-open recovery, resp=%+v err=%v open=%v", resp, err, cb.CircuitOpen())
	}

	// EvaluateWithFallback delegates to FallbackDecider when primary fails.
	cfg := DefaultConfig(t.TempDir())
	cfg.Mode = ModeShadow
	cfg.Transport = &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			return CreateDecisionResponse{}, ErrDecisionsUnavailable
		},
	}
	cfg.FallbackDecider = FallbackDeciderFunc{
		Label: "test-llm",
		Fn: func(ctx context.Context, s PromptSpec, cause error) (CreateDecisionResponse, error) {
			return CreateDecisionResponse{
				Answers: map[string]Answer{
					"cost_tier": {Confidence: 0.77, Choice: &ChoiceAnswer{Choice: "critical"}},
				},
			}, nil
		},
	}
	cfg.MaxQPS = -1
	r, err := NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = r.Close() }()

	if !slices.Equal(cfg.ActiveHooks, []string{HookCostRouter, HookDAGReflex}) {
		t.Fatalf("expected DefaultConfig.ActiveHooks=[cost_router dag_reflex], got %v", cfg.ActiveHooks)
	}
	if !r.IsHookActive(HookCostRouter) || !r.IsHookActive(HookDAGReflex) {
		t.Fatalf("expected cost_router and dag_reflex active by default")
	}
	for _, shadowHook := range []string{HookPlanLint, HookDissentTriage, HookBranchPrune, HookTaskStartRouter, HookModelTaper, HookContextCompact} {
		if r.IsHookActive(shadowHook) {
			t.Fatalf("expected %s to remain shadow-only by default", shadowHook)
		}
	}
	// Verify zero-value ActiveHooks fallback in NewShadowRunner matches DefaultConfig.
	fallbackRunner, err := NewShadowRunner(Config{
		Mode:      ModeShadow,
		Transport: cfg.Transport,
		MaxQPS:    -1,
	})
	if err != nil {
		t.Fatalf("NewShadowRunner default ActiveHooks fallback: %v", err)
	}
	defer func() { _ = fallbackRunner.Close() }()
	if !fallbackRunner.IsHookActive(HookCostRouter) || !fallbackRunner.IsHookActive(HookDAGReflex) {
		t.Fatalf("expected zero-value ActiveHooks fallback to activate cost_router and dag_reflex")
	}
	if fallbackRunner.IsHookActive(HookDissentTriage) {
		t.Fatalf("expected dissent_triage to remain shadow-only in zero-value ActiveHooks fallback")
	}
	if r.DAGReflexMinConf() != DefaultDAGReflexMinConf || r.DissentRejectMinConf() != DefaultDissentRejectMinConf {
		t.Fatalf("unexpected default advisory thresholds: dag=%v dissent=%v", r.DAGReflexMinConf(), r.DissentRejectMinConf())
	}
	res, src, err := r.EvaluateWithFallback(context.Background(), spec, ShadowMeta{BaselineLabel: "standard"})
	if err != nil || src != "fallback:test-llm" || res.Observation.PredictedLabel != "critical" {
		t.Fatalf("unexpected fallback result: res=%+v src=%q err=%v", res, src, err)
	}
}

func TestConfigFromEnv_HTTPURLAutoSelectsHTTPAndActiveHooks(t *testing.T) {
	t.Setenv("NECTERE_JEV_TRANSPORT", "")
	t.Setenv("NECTERE_JEV_HTTP_URL", "http://127.0.0.1:18080/v1beta/decisions")
	t.Setenv("NECTERE_JEV_ACTIVE_HOOKS", "shadow")
	t.Setenv("NECTERE_JEV_COST_ROUTER_TIMEOUT_MS", "900")
	t.Setenv(EnvDAGReflexMinConf, "0.65")
	t.Setenv(EnvDissentRejectMinConf, "0.55")

	cfg := ConfigFromEnv(t.TempDir())
	if cfg.TransportKind != TransportHTTP {
		t.Fatalf("expected NECTERE_JEV_HTTP_URL to auto-select http transport, got %q", cfg.TransportKind)
	}
	if len(cfg.ActiveHooks) != 0 || !cfg.ActiveHooksSet {
		t.Fatalf("expected shadow override to clear ActiveHooks, got %v (set=%v)", cfg.ActiveHooks, cfg.ActiveHooksSet)
	}
	if cfg.CostRouterTimeout != 900*time.Millisecond {
		t.Fatalf("expected CostRouterTimeout=900ms, got %v", cfg.CostRouterTimeout)
	}
	if cfg.DAGReflexMinConf != 0.65 || cfg.DissentRejectMinConf != 0.55 {
		t.Fatalf("unexpected min conf overrides: dag=%v dissent=%v", cfg.DAGReflexMinConf, cfg.DissentRejectMinConf)
	}
}

func TestBuildDAGReflexPrompt_OrganicGraphEditLabels(t *testing.T) {
	spec := BuildDAGReflexPrompt(DAGReflexInput{
		RunID:        "swm-1",
		TriggerEvent: "work_reported",
		SwarmGoal:    "Ship auth refactor",
		NodeID:       "t1",
		NodeName:     "t1_auth",
		TaskSummary:  "Refactor token verifier",
		TotalNodes:   6,
		ActiveNodes:  2,
		DAGDepth:     3,
	})
	q := spec.Request.Questions["action"]
	want := []string{"none", "add_followup", "split_task", "prune_branch", "rewire", "sprout_subswarm"}
	if q.Choice == nil || !slices.Equal(q.Choice.OrderedIDs, want) {
		t.Fatalf("unexpected dag_reflex choices: %+v want %v", q.Choice, want)
	}
	if _, ok := spec.Request.Questions["should_mutate"]; !ok {
		t.Fatal("expected should_mutate noul question")
	}
	if _, ok := spec.Request.Questions["edit_urgency"]; !ok {
		t.Fatal("expected edit_urgency score question")
	}
}

func TestShadowRunner_CostRouterAccuracyGate(t *testing.T) {
	ctx := context.Background()
	st, err := OpenStore(filepath.Join(t.TempDir(), ShadowDBFileName))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer st.Close()

	cfg := DefaultConfig("")
	cfg.Mode = ModeShadow
	cfg.Store = st
	cfg.CostRouterMinAccuracyPct = 75.0
	cfg.CostRouterGateWindow = 48 * time.Hour
	cfg.CostRouterGateMinSamples = 10
	cfg.Transport = &mockTransport{fn: func(context.Context, CreateDecisionRequest) (CreateDecisionResponse, error) {
		return CreateDecisionResponse{}, nil
	}}
	r, err := NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer r.Close()

	now := time.Now().UTC()
	record := func(id, runID, pred, act string, age time.Duration) {
		ts := now.Add(-age)
		_ = st.RecordObservation(ctx, Observation{
			DecisionID: id, Hook: HookCostRouter, QuestionID: "cost_tier", QuestionType: string(QuestionTypeChoice),
			Model: DefaultModel, ABGroup: "v5xs", RunID: runID, PredictedLabel: pred,
			Confidence: 0.85, Applicability: 1.0, LatencyMs: 10, InputTokens: 50, CreatedAt: ts,
		})
		_ = st.RecordOutcome(ctx, Outcome{
			DecisionID: id, Hook: HookCostRouter, ActualLabel: act, CreatedAt: ts,
		})
	}

	// Below minSamples (5/5 wrong) -> fail open (cold start).
	for i := 0; i < 5; i++ {
		record("low-n-"+string(rune('a'+i)), "swm-live", "standard", "complex", time.Hour)
	}
	if open, _, matched := r.CostRouterAccuracyGate(ctx); !open || matched != 5 {
		t.Fatalf("cold-start gate = (%t, matched=%d), want (true, 5)", open, matched)
	}

	// Add stale (>48h) and replay correct rows; they must NOT save the drifting live window.
	for i := 0; i < 10; i++ {
		record("old-"+string(rune('a'+i)), "swm-old", "standard", "standard", 72*time.Hour)
		record("rep-"+string(rune('a'+i)), "replay:batch", "standard", "standard", time.Hour)
	}
	// Add 5 more live rows (4 correct, 1 wrong -> 4/10 = 40% < 75%) -> gate closes.
	for i := 0; i < 4; i++ {
		record("ok-"+string(rune('a'+i)), "swm-live", "standard", "standard", 30*time.Minute)
	}
	record("bad-extra", "swm-live", "trivial", "complex", 30*time.Minute)
	r.InvalidateCostRouterAccuracyGateCache()
	if open, acc, matched := r.CostRouterAccuracyGate(ctx); open || matched != 10 || acc >= 75.0 {
		t.Fatalf("drifted gate = (%t, acc=%.1f%%, matched=%d), want closed <75%%", open, acc, matched)
	}

	// Add 14 correct live rows -> 18/24 = 75.0% -> gate re-opens.
	for i := 0; i < 14; i++ {
		record("rec-"+string(rune('a'+i)), "swm-live", "complex", "complex", 5*time.Minute)
	}
	r.InvalidateCostRouterAccuracyGateCache()
	if open, acc, matched := r.CostRouterAccuracyGate(ctx); !open || matched != 24 || acc < 75.0 {
		t.Fatalf("recovered gate = (%t, acc=%.1f%%, matched=%d), want open >=75%%", open, acc, matched)
	}

	// Env var = 0 disables the gate.
	t.Setenv(EnvCostRouterMinAccuracyPct, "0")
	t.Setenv(EnvCostRouterGateWindowHours, "24")
	t.Setenv(EnvCostRouterGateMinSamples, "5")
	envCfg := ConfigFromEnv("")
	if !envCfg.CostRouterGateDisabled || envCfg.CostRouterGateWindow != 24*time.Hour || envCfg.CostRouterGateMinSamples != 5 {
		t.Fatalf("unexpected env gate config: %+v", envCfg)
	}
}
