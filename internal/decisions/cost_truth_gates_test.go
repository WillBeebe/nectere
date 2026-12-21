package decisions

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

func TestDefaultQueueCap15_DropNewestAndEnvelope(t *testing.T) {
	if DefaultQueueCap != 15 {
		t.Fatalf("DefaultQueueCap=%d want 15", DefaultQueueCap)
	}
	cfg := DefaultConfig(t.TempDir())
	if cfg.QueueCap != 15 {
		t.Fatalf("DefaultConfig().QueueCap=%d want 15", cfg.QueueCap)
	}
	worstDrain := time.Duration(DefaultQueueCap) * DefaultCallTimeout / time.Duration(DefaultMaxConcurrency)
	if worstDrain >= DefaultCircuitBreakerCooldown {
		t.Fatalf("worst-case queue drain %v must be < circuit breaker cooldown %v", worstDrain, DefaultCircuitBreakerCooldown)
	}

	entered := make(chan struct{}, 16)
	release := make(chan struct{})
	tr := &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return CreateDecisionResponse{
				Answers: map[string]Answer{
					"action": {Confidence: 0.9, Choice: &ChoiceAnswer{Choice: "none"}},
				},
			}, nil
		},
	}

	cfg.Mode = ModeShadow
	cfg.Transport = tr
	cfg.MaxQPS = -1
	r, err := NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() {
		close(release)
		_ = r.Close()
	}()

	spec := BuildDAGReflexPrompt(DAGReflexInput{RunID: "swm-cap", NodeID: "t1", TriggerEvent: "work_reported"})
	for i := 0; i < DefaultMaxConcurrency; i++ {
		if !r.SubmitPrompt(spec, ShadowMeta{}) {
			t.Fatalf("initial worker slot %d should enqueue", i)
		}
	}
	for i := 0; i < DefaultMaxConcurrency; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for worker %d", i)
		}
	}

	for i := 0; i < 15; i++ {
		if !r.SubmitPrompt(spec, ShadowMeta{}) {
			t.Fatalf("default queue slot %d/15 dropped unexpectedly", i)
		}
	}
	for i := 0; i < 5; i++ {
		if r.SubmitPrompt(spec, ShadowMeta{}) {
			t.Fatalf("overflow item %d should drop once DefaultQueueCap=15 is full", i)
		}
	}
	st := r.Stats()
	if st.Enqueued != uint64(DefaultMaxConcurrency+15) || st.Dropped != 5 {
		t.Fatalf("unexpected stats: %+v", st)
	}
}

func TestCircuitBreakerTransport_Counts401And403SkipsOther4xxAndCanceled(t *testing.T) {
	spec := BuildCostRouterPrompt(CostRouterInput{TaskName: "t-auth", Purpose: "check breaker auth"})

	for _, tc := range []struct {
		name string
		code int
	}{
		{"http_401_unauthorized", http.StatusUnauthorized},
		{"http_403_forbidden", http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			var statusCode atomic.Int32
			statusCode.Store(int32(tc.code))

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				code := int(statusCode.Load())
				if code != http.StatusOK {
					http.Error(w, `{"error":"auth denied"}`, code)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"answers":{"cost_tier":{"confidence":0.9,"choice":{"choice":"standard"}}}}`))
			}))
			defer srv.Close()

			httpTr := NewHTTPTransport(HTTPConfig{
				BaseURL: srv.URL,
				Timeout: 2 * time.Second,
			})
			defer func() { _ = httpTr.Close() }()

			now := time.Now()
			cb := NewCircuitBreakerTransport(httpTr, 2, 30*time.Second).(*CircuitBreakerTransport)
			cb.nowFn = func() time.Time { return now }

			if _, err := cb.CreateDecision(context.Background(), spec.Request); err == nil {
				t.Fatalf("expected HTTP %d error on call 1", tc.code)
			}
			if cb.CircuitOpen() {
				t.Fatalf("breaker should stay closed after 1/%d failure", 2)
			}
			if _, err := cb.CreateDecision(context.Background(), spec.Request); err == nil {
				t.Fatalf("expected HTTP %d error on call 2", tc.code)
			}
			if !cb.CircuitOpen() {
				t.Fatalf("expected HTTP %d to trip circuit breaker after 2 failures", tc.code)
			}
			if _, err := cb.CreateDecision(context.Background(), spec.Request); !errors.Is(err, ErrCircuitOpen) {
				t.Fatalf("expected ErrCircuitOpen on call 3, got %v", err)
			}
			if hits.Load() != 2 {
				t.Fatalf("expected 3rd call short-circuited, hits=%d want 2", hits.Load())
			}

			// Half-open probe recovers once auth succeeds after cooldown.
			now = now.Add(31 * time.Second)
			statusCode.Store(http.StatusOK)
			resp, err := cb.CreateDecision(context.Background(), spec.Request)
			if err != nil || cb.CircuitOpen() || resp.Answers["cost_tier"].Choice == nil {
				t.Fatalf("expected half-open recovery, resp=%+v err=%v open=%v", resp, err, cb.CircuitOpen())
			}
		})
	}

	t.Run("other_4xx_and_context_canceled_skip_breaker", func(t *testing.T) {
		var calls atomic.Int32
		errs := []error{
			&httpStatusError{statusCode: http.StatusBadRequest, snippet: "bad request"},
			&httpStatusError{statusCode: http.StatusNotFound, snippet: "not found"},
			&httpStatusError{statusCode: http.StatusUnprocessableEntity, snippet: "unprocessable"},
			fmt.Errorf("wrapped cancel: %w", context.Canceled),
			&httpStatusError{statusCode: http.StatusBadRequest, snippet: "bad request 2"},
		}
		var idx atomic.Int32
		inner := &mockTransport{
			fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
				calls.Add(1)
				i := int(idx.Add(1)) - 1
				return CreateDecisionResponse{}, errs[i]
			},
		}
		cb := NewCircuitBreakerTransport(inner, 2, 30*time.Second).(*CircuitBreakerTransport)

		for i := range errs {
			_, err := cb.CreateDecision(context.Background(), spec.Request)
			if err == nil {
				t.Fatalf("call %d expected error", i)
			}
			if errors.Is(err, ErrCircuitOpen) {
				t.Fatalf("call %d unexpectedly opened circuit breaker", i)
			}
			if cb.CircuitOpen() {
				t.Fatalf("breaker must NOT open on 400/404/422/context.Canceled (after call %d)", i)
			}
		}
		if int(calls.Load()) != len(errs) {
			t.Fatalf("expected all %d calls to reach inner transport, got %d", len(errs), calls.Load())
		}
	})
}

func TestTaperStore_CostValidMigrationIdempotentAndRoundTrip(t *testing.T) {
	// Verify pointer-before-scalar layout on updated exported structs.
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
		{"ScorecardFilter", reflect.TypeOf(ScorecardFilter{})},
		{"TaperTrial", reflect.TypeOf(TaperTrial{})},
		{"TaperArmStats", reflect.TypeOf(TaperArmStats{})},
		{"TaperCohortReport", reflect.TypeOf(TaperCohortReport{})},
	} {
		seenScalar := false
		for i := 0; i < tc.typ.NumField(); i++ {
			f := tc.typ.Field(i)
			if !containsPtr(f.Type) {
				seenScalar = true
			} else if seenScalar {
				t.Fatalf("struct %s has pointer-containing field %s (%s) after scalar field", tc.name, f.Name, f.Type)
			}
		}
	}

	// Create a legacy DB with jev_taper_trials WITHOUT cost_valid column and seed 1 row.
	dbPath := filepath.Join(t.TempDir(), ShadowDBFileName)
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open legacy db: %v", err)
	}
	legacyDDL := `
CREATE TABLE jev_taper_trials (
	trial_id TEXT PRIMARY KEY,
	experiment_id TEXT NOT NULL,
	category TEXT NOT NULL,
	checkpoint_group TEXT NOT NULL,
	arm TEXT NOT NULL,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	mode TEXT NOT NULL DEFAULT '',
	strategy TEXT NOT NULL DEFAULT '',
	start_profile TEXT NOT NULL DEFAULT '',
	initial_model TEXT NOT NULL DEFAULT '',
	final_model TEXT NOT NULL DEFAULT '',
	start_decision_id TEXT NOT NULL DEFAULT '',
	outcome_status TEXT NOT NULL DEFAULT '',
	notes TEXT NOT NULL DEFAULT '',
	switches_json TEXT NOT NULL DEFAULT '',
	cost_estimate_usd REAL NOT NULL DEFAULT 0,
	interrupt_overhead_ms INTEGER NOT NULL DEFAULT 0,
	duration_ms INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	thinking_tokens INTEGER NOT NULL DEFAULT 0,
	total_model_calls INTEGER NOT NULL DEFAULT 0,
	heavy_model_calls INTEGER NOT NULL DEFAULT 0,
	light_model_calls INTEGER NOT NULL DEFAULT 0,
	switch_count INTEGER NOT NULL DEFAULT 0,
	shadow_switch_count INTEGER NOT NULL DEFAULT 0,
	escalation_count INTEGER NOT NULL DEFAULT 0,
	generation INTEGER NOT NULL DEFAULT 0,
	dissent_count INTEGER NOT NULL DEFAULT 0,
	rework_count INTEGER NOT NULL DEFAULT 0,
	graph_difficulty_prior INTEGER NOT NULL DEFAULT 0,
	initial_difficulty REAL NOT NULL DEFAULT 0,
	accepted INTEGER NOT NULL DEFAULT 0,
	gen1_accepted INTEGER NOT NULL DEFAULT 0,
	started_at_ns INTEGER NOT NULL DEFAULT 0,
	completed_at_ns INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL
);`
	if _, err := rawDB.Exec(legacyDDL); err != nil {
		_ = rawDB.Close()
		t.Fatalf("create legacy table: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	if _, err := rawDB.Exec(`INSERT INTO jev_taper_trials (
		trial_id, experiment_id, category, checkpoint_group, arm,
		initial_model, final_model, cost_estimate_usd, heavy_model_calls, total_model_calls,
		generation, accepted, gen1_accepted, created_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"legacy-1", "exp-mig", CategoryModelTier, "next-tier", "control",
		"MODEL_SYNTH_PRO_NEXT", "MODEL_SYNTH_PRO_NEXT", 0.75, 5, 5,
		1, 1, 1, now.UnixNano(),
	); err != nil {
		_ = rawDB.Close()
		t.Fatalf("seed legacy row: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close legacy db: %v", err)
	}

	ctx := context.Background()
	st, err := OpenStore(dbPath)
	if err != nil {
		t.Fatalf("OpenStore on legacy db: %v", err)
	}

	// Reading before any write must migrate idempotently and return legacy row with CostValid == nil.
	rows, err := st.ListTaperTrials(ctx, TaperExperimentFilter{ExperimentID: "exp-mig"})
	if err != nil {
		_ = st.Close()
		t.Fatalf("ListTaperTrials after migration: %v", err)
	}
	if len(rows) != 1 || rows[0].TrialID != "legacy-1" || rows[0].CostValid != nil || math.Abs(rows[0].CostEstimateUSD-0.75) > 1e-9 {
		_ = st.Close()
		t.Fatalf("unexpected legacy row after migration: %+v", rows)
	}

	// Write explicit CostValid=false, CostValid=true, and CostValid=nil rows.
	for _, tr := range []TaperTrial{
		{
			TrialID: "cv-false", ExperimentID: "exp-mig", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: "treatment",
			InitialModel: "MODEL_SYNTH_PRO_NEXT", FinalModel: "MODEL_SYNTH_FLASH_NEXT", CostValid: boolPtr(false),
			CostEstimateUSD: 0, CreatedAt: now.Add(time.Second),
		},
		{
			TrialID: "cv-true", ExperimentID: "exp-mig", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: "treatment",
			InitialModel: "MODEL_SYNTH_PRO_NEXT", FinalModel: "MODEL_SYNTH_FLASH_NEXT", CostValid: boolPtr(true),
			CostEstimateUSD: 0.40, CreatedAt: now.Add(2 * time.Second),
		},
		{
			TrialID: "cv-nil", ExperimentID: "exp-mig", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: "control",
			InitialModel: "MODEL_SYNTH_PRO_NEXT", FinalModel: "MODEL_SYNTH_PRO_NEXT", CostValid: nil,
			CostEstimateUSD: 0.80, CreatedAt: now.Add(3 * time.Second),
		},
	} {
		if err := st.RecordTaperTrial(ctx, tr); err != nil {
			_ = st.Close()
			t.Fatalf("RecordTaperTrial %s: %v", tr.TrialID, err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close store 1: %v", err)
	}

	// Reopen DB to verify second schema check / migration is completely idempotent.
	st2, err := OpenStore(dbPath)
	if err != nil {
		t.Fatalf("OpenStore reopen: %v", err)
	}
	defer func() { _ = st2.Close() }()

	// Also invoke ensureTaperCostValidColumn directly to guarantee idempotency even when called twice.
	if err := st2.ensureTaperCostValidColumn(ctx); err != nil {
		t.Fatalf("direct second ensureTaperCostValidColumn: %v", err)
	}

	got, err := st2.ListTaperTrials(ctx, TaperExperimentFilter{ExperimentID: "exp-mig"})
	if err != nil {
		t.Fatalf("ListTaperTrials reopen: %v", err)
	}
	byID := make(map[string]TaperTrial, len(got))
	for _, r := range got {
		byID[r.TrialID] = r
	}
	if len(byID) != 4 {
		t.Fatalf("expected 4 rows after reopen, got %d", len(byID))
	}
	if byID["legacy-1"].CostValid != nil {
		t.Fatalf("legacy-1 expected CostValid=nil, got %v", *byID["legacy-1"].CostValid)
	}
	if byID["cv-false"].CostValid == nil || *byID["cv-false"].CostValid {
		t.Fatalf("cv-false expected CostValid=false, got %v", byID["cv-false"].CostValid)
	}
	if byID["cv-true"].CostValid == nil || !*byID["cv-true"].CostValid {
		t.Fatalf("cv-true expected CostValid=true, got %v", byID["cv-true"].CostValid)
	}
	if byID["cv-nil"].CostValid != nil {
		t.Fatalf("cv-nil expected CostValid=nil, got %v", *byID["cv-nil"].CostValid)
	}
}

func TestTaperReport_CostInvalidExclusionAndExactNoteTokens(t *testing.T) {
	base := time.Now().UTC().Add(-time.Hour)
	mkTrial := func(id, arm string, cost float64, heavy, total int, costValid *bool, notes string) TaperTrial {
		return TaperTrial{
			TrialID:         id,
			ExperimentID:    "exp-remote",
			Category:        CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             arm,
			Mode:            "ab",
			InitialModel:    "MODEL_SYNTH_PRO_NEXT",
			FinalModel:      "MODEL_SYNTH_PRO_NEXT",
			CostValid:       costValid,
			Notes:           notes,
			CostEstimateUSD: cost,
			HeavyModelCalls: heavy,
			TotalModelCalls: total,
			DurationMs:      20000,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       base,
		}
	}

	// 1) Mixed valid + remote $0 rows (CostValid=false, remote_tokens_unavailable, remote_aggregate_only)
	// plus control arm with inflated $65 remote_aggregate_only row, plus substring non-token note.
	trials := []TaperTrial{
		// Control: 5 cost-valid ($1.00, 10 heavy) + 1 inflated remote_aggregate_only ($65.00, 0 heavy).
		mkTrial("c1", "control", 1.00, 10, 10, nil, ""),
		mkTrial("c2", "control", 1.00, 10, 10, boolPtr(true), "not_remote_aggregate_only"),    // substring non-token -> VALID
		mkTrial("c3", "control", 1.00, 10, 10, nil, "resolved remote_tokens_unavailable bug"), // prose non-token -> VALID
		mkTrial("c4", "control", 1.00, 10, 10, nil, ""),
		mkTrial("c5", "control", 1.00, 10, 10, nil, ""),
		mkTrial("c6-bad", "control", 65.00, 0, 1, nil, "remote_aggregate_only"),
		// Treatment: 3 cost-valid ($1.00, 10 heavy) + 3 cost-invalid remote $0 rows.
		mkTrial("t1", "treatment", 1.00, 10, 10, boolPtr(true), ""),
		mkTrial("t2", "treatment", 1.00, 10, 10, nil, ""),
		mkTrial("t3", "treatment", 1.00, 10, 10, nil, "ok; healthy"),
		mkTrial("t4-bad-flag", "treatment", 0.00, 0, 0, boolPtr(false), ""),
		mkTrial("t5-bad-tok", "treatment", 0.00, 0, 0, nil, "worker_ok; remote_tokens_unavailable; done"),
		mkTrial("t6-bad-agg", "treatment", 0.00, 0, 0, boolPtr(true), "remote_aggregate_only"), // OR semantics: note wins!
	}

	rep := ComputeTaperExperimentReportFromTrials(trials, TaperExperimentFilter{}, DefaultTaperReportThresholds())
	if len(rep.Cohorts) != 1 {
		t.Fatalf("expected 1 cohort, got %d", len(rep.Cohorts))
	}
	c := rep.Cohorts[0]
	if c.Control.N != 6 || c.Control.CostValidCount != 5 {
		t.Fatalf("control N=%d CostValidCount=%d want 6, 5", c.Control.N, c.Control.CostValidCount)
	}
	if math.Abs(c.Control.MeanCostUSD-1.00) > 1e-9 || math.Abs(c.Control.MeanHeavyCalls-10.0) > 1e-9 {
		t.Fatalf("control remote_aggregate_only polluted mean: cost=%v heavy=%v", c.Control.MeanCostUSD, c.Control.MeanHeavyCalls)
	}
	tr := c.Treatments[0]
	if tr.N != 6 || tr.CostValidCount != 3 {
		t.Fatalf("treatment N=%d CostValidCount=%d want 6, 3", tr.N, tr.CostValidCount)
	}
	if math.Abs(tr.MeanCostUSD-1.00) > 1e-9 || math.Abs(tr.TotalCostUSD-3.00) > 1e-9 || math.Abs(tr.MeanHeavyCalls-10.0) > 1e-9 {
		t.Fatalf("remote $0 rows diluted treatment means: meanCost=%v totalCost=%v meanHeavy=%v", tr.MeanCostUSD, tr.TotalCostUSD, tr.MeanHeavyCalls)
	}
	if math.Abs(tr.CostSavedPct) > 1e-9 || math.Abs(tr.HeavyCallReductionPct) > 1e-9 {
		t.Fatalf("remote $0 rows inflated savings: costSaved=%v%% heavyCut=%v%%", tr.CostSavedPct, tr.HeavyCallReductionPct)
	}
	if tr.Verdict != VerdictTune {
		t.Fatalf("expected TUNE (no real savings), got %q (%s)", tr.Verdict, tr.VerdictReason)
	}

	// 2) ALL treatment trials cost-invalid ($0 remote rows) must NOT compute 100% CostSavedPct or HeavyCallReductionPct.
	allBadTreat := []TaperTrial{
		mkTrial("c1", "control", 1.00, 8, 8, nil, ""),
		mkTrial("c2", "control", 1.00, 8, 8, nil, ""),
		mkTrial("c3", "control", 1.00, 8, 8, nil, ""),
		mkTrial("c4", "control", 1.00, 8, 8, nil, ""),
		mkTrial("c5", "control", 1.00, 8, 8, nil, ""),
		mkTrial("t1", "treatment", 0.00, 0, 0, nil, "remote_tokens_unavailable"),
		mkTrial("t2", "treatment", 0.00, 0, 0, nil, "remote_tokens_unavailable"),
		mkTrial("t3", "treatment", 0.00, 0, 0, boolPtr(false), ""),
		mkTrial("t4", "treatment", 0.00, 0, 0, nil, "remote_aggregate_only"),
		mkTrial("t5", "treatment", 0.00, 0, 0, boolPtr(false), ""),
	}
	repAllBad := ComputeTaperExperimentReportFromTrials(allBadTreat, TaperExperimentFilter{}, DefaultTaperReportThresholds())
	trBad := repAllBad.Cohorts[0].Treatments[0]
	if trBad.CostValidCount != 0 || trBad.CostSavedPct != 0 || trBad.HeavyCallReductionPct != 0 {
		t.Fatalf("all-cost-invalid arm must report 0 savings, got costValid=%d costSaved=%v heavyCut=%v",
			trBad.CostValidCount, trBad.CostSavedPct, trBad.HeavyCallReductionPct)
	}
	if trBad.Verdict == VerdictKeep {
		t.Fatalf("all-cost-invalid arm must NOT be promoted to KEEP: %+v", trBad)
	}
}

func TestTaperReport_EvaluateArmRemovesHeavyCallShortcut(t *testing.T) {
	base := time.Now().UTC().Add(-time.Hour)
	makePair := func(cat, grp, model string, ctrlCost, treatCost float64, ctrlHeavy, treatHeavy int, ctrlThink, treatThink int64) TaperArmStats {
		var trials []TaperTrial
		for i := 0; i < 5; i++ {
			trials = append(trials,
				TaperTrial{
					TrialID: fmt.Sprintf("c-%d", i), ExperimentID: "exp-cut", Category: cat, CheckpointGroup: grp, Arm: "control",
					InitialModel: model, FinalModel: model, CostEstimateUSD: ctrlCost, HeavyModelCalls: ctrlHeavy, TotalModelCalls: ctrlHeavy,
					ThinkingTokens: ctrlThink, Generation: 1, Accepted: true, Gen1Accepted: true, CreatedAt: base,
				},
				TaperTrial{
					TrialID: fmt.Sprintf("t-%d", i), ExperimentID: "exp-cut", Category: cat, CheckpointGroup: grp, Arm: "treatment",
					InitialModel: model, FinalModel: model, CostEstimateUSD: treatCost, HeavyModelCalls: treatHeavy, TotalModelCalls: ctrlHeavy,
					ThinkingTokens: treatThink, Generation: 1, Accepted: true, Gen1Accepted: true, CreatedAt: base,
				},
			)
		}
		rep := ComputeTaperExperimentReportFromTrials(trials, TaperExperimentFilter{}, DefaultTaperReportThresholds())
		return rep.Cohorts[0].Treatments[0]
	}

	// model_tier: 60% HeavyCallReductionPct alone with 0% CostSavedPct MUST NOT KEEP.
	mtHeavyOnly := makePair(CategoryModelTier, "next-tier", "MODEL_SYNTH_PRO_NEXT", 1.00, 1.00, 10, 4, 1000, 1000)
	if math.Abs(mtHeavyOnly.HeavyCallReductionPct-60.0) > 1e-6 || mtHeavyOnly.Verdict != VerdictTune {
		t.Fatalf("model_tier heavy-call shortcut must be removed: heavyCut=%.1f%% verdict=%q (%s)",
			mtHeavyOnly.HeavyCallReductionPct, mtHeavyOnly.Verdict, mtHeavyOnly.VerdictReason)
	}
	// model_tier: >=10% CostSavedPct DOES KEEP.
	mtCostSaved := makePair(CategoryModelTier, "next-tier", "MODEL_SYNTH_PRO_NEXT", 1.00, 0.85, 10, 10, 1000, 1000)
	if mtCostSaved.Verdict != VerdictKeep {
		t.Fatalf("model_tier with 15%% cost saved should KEEP, got %q (%s)", mtCostSaved.Verdict, mtCostSaved.VerdictReason)
	}

	// thinking_effort: 60% HeavyCallReductionPct alone with 0% CostSavedPct and 0% ThinkingTokenSavedPct MUST NOT KEEP.
	teHeavyOnly := makePair(CategoryThinkingEffort, "alpha", "MODEL_SYNTH_ALPHA_XHIGH", 1.00, 1.00, 10, 4, 4000, 4000)
	if math.Abs(teHeavyOnly.HeavyCallReductionPct-60.0) > 1e-6 || teHeavyOnly.Verdict != VerdictTune {
		t.Fatalf("thinking_effort heavy-call shortcut must be removed: heavyCut=%.1f%% verdict=%q (%s)",
			teHeavyOnly.HeavyCallReductionPct, teHeavyOnly.Verdict, teHeavyOnly.VerdictReason)
	}
	// thinking_effort: >=15% ThinkingTokenSavedPct with 0% CostSavedPct DOES KEEP.
	teThinkSaved := makePair(CategoryThinkingEffort, "alpha", "MODEL_SYNTH_ALPHA_XHIGH", 1.00, 1.00, 10, 10, 4000, 3000)
	if teThinkSaved.Verdict != VerdictKeep {
		t.Fatalf("thinking_effort with 25%% thinking token cut should KEEP, got %q (%s)", teThinkSaved.Verdict, teThinkSaved.VerdictReason)
	}
}

func TestTaperReport_CohortKeyIsolatesModeAndGen1DissentAware(t *testing.T) {
	base := time.Now().UTC().Add(-time.Hour)
	var trials []TaperTrial
	// Same (ExperimentID, Category, CheckpointGroup), distinct Modes: "ab" (30% savings -> KEEP) vs "shadow" (0% savings -> TUNE).
	for i := 0; i < 5; i++ {
		trials = append(trials,
			TaperTrial{
				TrialID: fmt.Sprintf("ab-c-%d", i), ExperimentID: "exp-mode", Category: CategoryModelTier, CheckpointGroup: "next-tier",
				Mode: "ab", Arm: "control", InitialModel: "MODEL_SYNTH_PRO_NEXT", FinalModel: "MODEL_SYNTH_PRO_NEXT",
				CostEstimateUSD: 1.00, Generation: 1, Accepted: true, CreatedAt: base,
			},
			TaperTrial{
				TrialID: fmt.Sprintf("ab-t-%d", i), ExperimentID: "exp-mode", Category: CategoryModelTier, CheckpointGroup: "next-tier",
				Mode: "ab", Arm: "treatment", InitialModel: "MODEL_SYNTH_PRO_NEXT", FinalModel: "MODEL_SYNTH_FLASH_NEXT",
				CostEstimateUSD: 0.70, Generation: 1, Accepted: true, CreatedAt: base,
			},
			TaperTrial{
				TrialID: fmt.Sprintf("sh-c-%d", i), ExperimentID: "exp-mode", Category: CategoryModelTier, CheckpointGroup: "next-tier",
				Mode: "shadow", Arm: "control", InitialModel: "MODEL_SYNTH_PRO_NEXT", FinalModel: "MODEL_SYNTH_PRO_NEXT",
				CostEstimateUSD: 1.00, Generation: 1, Accepted: true, CreatedAt: base,
			},
			TaperTrial{
				TrialID: fmt.Sprintf("sh-t-%d", i), ExperimentID: "exp-mode", Category: CategoryModelTier, CheckpointGroup: "next-tier",
				Mode: "shadow", Arm: "treatment", InitialModel: "MODEL_SYNTH_PRO_NEXT", FinalModel: "MODEL_SYNTH_PRO_NEXT",
				CostEstimateUSD: 1.00, Generation: 1, Accepted: true, CreatedAt: base,
			},
		)
	}

	rep := ComputeTaperExperimentReportFromTrials(trials, TaperExperimentFilter{}, DefaultTaperReportThresholds())
	if len(rep.Cohorts) != 2 {
		t.Fatalf("expected 2 mode-isolated cohorts (ab, shadow), got %d", len(rep.Cohorts))
	}
	abCohort, shCohort := rep.Cohorts[0], rep.Cohorts[1]
	if abCohort.Mode != "ab" || shCohort.Mode != "shadow" {
		t.Fatalf("expected sorted cohort modes [ab, shadow], got [%q, %q]", abCohort.Mode, shCohort.Mode)
	}
	if abCohort.Verdict != VerdictKeep || math.Abs(abCohort.Treatments[0].CostSavedPct-30.0) > 1e-6 {
		t.Fatalf("ab cohort mismatch: verdict=%q saved=%.1f%%", abCohort.Verdict, abCohort.Treatments[0].CostSavedPct)
	}
	if shCohort.Verdict != VerdictTune || math.Abs(shCohort.Treatments[0].CostSavedPct) > 1e-6 {
		t.Fatalf("shadow cohort mismatch: verdict=%q saved=%.1f%%", shCohort.Verdict, shCohort.Treatments[0].CostSavedPct)
	}

	// Gen1Accepted dissent/rework/escalation awareness + explicit t.Gen1Accepted preservation.
	gen1Trials := []TaperTrial{
		{TrialID: "g1-clean", ExperimentID: "exp-g1", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: "control", InitialModel: "MODEL_SYNTH_PRO_NEXT", Generation: 1, Accepted: true},
		{TrialID: "g1-dissent", ExperimentID: "exp-g1", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: "control", InitialModel: "MODEL_SYNTH_PRO_NEXT", Generation: 1, Accepted: true, DissentCount: 1},
		{TrialID: "g1-rework", ExperimentID: "exp-g1", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: "control", InitialModel: "MODEL_SYNTH_PRO_NEXT", Generation: 1, Accepted: true, ReworkCount: 1},
		{TrialID: "g1-esc", ExperimentID: "exp-g1", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: "control", InitialModel: "MODEL_SYNTH_PRO_NEXT", Generation: 1, Accepted: true, EscalationCount: 1},
		{TrialID: "g1-explicit", ExperimentID: "exp-g1", Category: CategoryModelTier, CheckpointGroup: "next-tier", Arm: "control", InitialModel: "MODEL_SYNTH_PRO_NEXT", Generation: 1, Accepted: true, DissentCount: 2, Gen1Accepted: true},
	}
	g1Rep := ComputeTaperExperimentReportFromTrials(gen1Trials, TaperExperimentFilter{}, DefaultTaperReportThresholds())
	ctrl := g1Rep.Cohorts[0].Control
	if ctrl.AcceptedCount != 5 || ctrl.Gen1AcceptedCount != 2 || math.Abs(ctrl.Gen1AcceptRatePct-40.0) > 1e-6 {
		t.Fatalf("unexpected dissent-aware Gen1 stats: accepted=%d gen1=%d gen1Pct=%.1f%%",
			ctrl.AcceptedCount, ctrl.Gen1AcceptedCount, ctrl.Gen1AcceptRatePct)
	}
}

func TestScorecard_ExcludeRunIDsAndBaselineFallbackGate(t *testing.T) {
	ctx := context.Background()
	st, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = st.Close() }()

	base := time.Now().UTC().Add(-5 * time.Minute)
	// Seed 12 baseline-only rows (no ActualLabel/ActualBool) across live + stress RunIDs.
	for i := 0; i < 12; i++ {
		id := fmt.Sprintf("base-only-%02d", i)
		runID := "run-live"
		if i < 4 {
			runID = "run-stress-1"
		} else if i < 6 {
			runID = "run-stress-2"
		} else if i == 11 {
			runID = "" // empty RunID must never be accidentally excluded
		}
		ts := base.Add(time.Duration(i) * time.Second)
		if err := st.RecordObservation(ctx, Observation{
			DecisionID:     id,
			Hook:           HookDissentTriage,
			QuestionID:     "verdict",
			QuestionType:   string(QuestionTypeChoice),
			Model:          DefaultModel,
			ABGroup:        "v5xs",
			RunID:          runID,
			PredictedLabel: "ACCEPT",
			Confidence:     0.95,
			Applicability:  1.0,
			LatencyMs:      40,
			InputTokens:    100,
			CreatedAt:      ts,
		}); err != nil {
			t.Fatalf("RecordObservation %d: %v", i, err)
		}
		if err := st.RecordOutcome(ctx, Outcome{
			DecisionID:    id,
			Hook:          HookDissentTriage,
			BaselineLabel: "ACCEPT",
			CreatedAt:     ts,
		}); err != nil {
			t.Fatalf("RecordOutcome %d: %v", i, err)
		}
	}

	// 1) ExcludeRunIDs skips stress runs while keeping live and empty RunIDs.
	exclSC, err := ComputeScorecard(ctx, st, ScorecardFilter{
		Hook:          HookDissentTriage,
		ExcludeRunIDs: []string{"run-stress-1", " run-stress-2 ", ""},
	})
	if err != nil {
		t.Fatalf("ComputeScorecard ExcludeRunIDs: %v", err)
	}
	if exclSC.N != 6 || exclSC.AB.V5XS.N != 6 {
		t.Fatalf("expected 6 non-excluded observations, got N=%d v5xs=%d", exclSC.N, exclSC.AB.V5XS.N)
	}

	// 2) Default IncludeBaselineFallback=false MUST NOT use BaselineLabel for calibration/Brier/verdict.
	defaultSC, err := ComputeScorecard(ctx, st, ScorecardFilter{Hook: HookDissentTriage})
	if err != nil {
		t.Fatalf("ComputeScorecard default: %v", err)
	}
	if defaultSC.N != 12 || defaultSC.MatchedBaselineCount != 12 || math.Abs(defaultSC.AgreementPct-100.0) > 1e-9 {
		t.Fatalf("baseline agreement must stay intact: N=%d matchedBase=%d agree=%.1f%%",
			defaultSC.N, defaultSC.MatchedBaselineCount, defaultSC.AgreementPct)
	}
	if defaultSC.MatchedOutcomeCount != 0 || defaultSC.Brier != 0 || defaultSC.ECE != 0 || len(defaultSC.ECEBins) != 0 ||
		defaultSC.HiConfCount != 0 || defaultSC.PrecisionHiConf != 0 || defaultSC.AB.V5XS.Brier != 0 || defaultSC.AB.V5XS.ECE != 0 {
		t.Fatalf("baseline-only rows must NOT populate calibration/Brier/HiConf by default: %+v", defaultSC)
	}
	if defaultSC.Verdict != VerdictInsufficientData {
		t.Fatalf("baseline-only rows must NOT promote KEEP when IncludeBaselineFallback=false, got %q (%s)",
			defaultSC.Verdict, defaultSC.VerdictReason)
	}

	// 3) Explicit IncludeBaselineFallback=true opts into baseline fallback for calibration/Brier/verdict.
	fallbackSC, err := ComputeScorecard(ctx, st, ScorecardFilter{
		Hook:                    HookDissentTriage,
		IncludeBaselineFallback: true,
	})
	if err != nil {
		t.Fatalf("ComputeScorecard fallback: %v", err)
	}
	wantBrier := (0.95 - 1.0) * (0.95 - 1.0) // 0.0025
	if math.Abs(fallbackSC.Brier-wantBrier) > 1e-9 || len(fallbackSC.ECEBins) != 10 || fallbackSC.HiConfCount != 12 {
		t.Fatalf("expected opted-in baseline fallback calibration: brier=%v bins=%d hiConf=%d",
			fallbackSC.Brier, len(fallbackSC.ECEBins), fallbackSC.HiConfCount)
	}
	if fallbackSC.Verdict != VerdictKeep {
		t.Fatalf("expected KEEP when IncludeBaselineFallback=true on 12 matching baseline rows, got %q (%s)",
			fallbackSC.Verdict, fallbackSC.VerdictReason)
	}

	// 4) Mixed Actual + Baseline-only rows: calibration/Brier reflect ONLY Actual rows by default.
	for i := 0; i < 2; i++ {
		id := fmt.Sprintf("actual-wrong-%d", i)
		ts := base.Add(time.Duration(20+i) * time.Second)
		_ = st.RecordObservation(ctx, Observation{
			DecisionID: id, Hook: HookDissentTriage, QuestionID: "verdict", QuestionType: string(QuestionTypeChoice),
			Model: DefaultModel, ABGroup: "v5xs", RunID: "run-live",
			PredictedLabel: "ACCEPT", Confidence: 0.90, Applicability: 1.0, LatencyMs: 40, InputTokens: 100, CreatedAt: ts,
		})
		_ = st.RecordOutcome(ctx, Outcome{
			DecisionID: id, Hook: HookDissentTriage, BaselineLabel: "ACCEPT", ActualLabel: "REJECT", CreatedAt: ts,
		})
	}
	mixedSC, err := ComputeScorecard(ctx, st, ScorecardFilter{Hook: HookDissentTriage})
	if err != nil {
		t.Fatalf("ComputeScorecard mixed: %v", err)
	}
	// Only the 2 Actual-labeled wrong rows (conf=0.90, y=0.0 -> Brier = 0.81) should enter Brier & FalseAcceptCount.
	if mixedSC.MatchedOutcomeCount != 2 || mixedSC.MatchedBaselineCount != 14 {
		t.Fatalf("unexpected mixed counts: out=%d base=%d", mixedSC.MatchedOutcomeCount, mixedSC.MatchedBaselineCount)
	}
	if math.Abs(mixedSC.Brier-0.81) > 1e-9 || mixedSC.HiConfCount != 2 || mixedSC.FalseAcceptCount != 2 {
		t.Fatalf("baseline-only rows polluted mixed calibration: brier=%v hiConf=%d fa=%d",
			mixedSC.Brier, mixedSC.HiConfCount, mixedSC.FalseAcceptCount)
	}
}

func TestComputeTaperTrialCostValid_ClassifyABArm_AndProfileIsolation(t *testing.T) {
	// 1. ComputeTaperTrialCostValid & remote_total_tokens_only.
	if !ComputeTaperTrialCostValid(TaperTrial{CostEstimateUSD: 0.25}) {
		t.Fatal("positive clean trial must be cost-valid")
	}
	if !ComputeTaperTrialCostValid(TaperTrial{CostEstimateUSD: 0.25, Notes: "not_remote_total_tokens_only"}) {
		t.Fatal("non-token substring note must remain cost-valid")
	}
	for _, bad := range []TaperTrial{
		{CostEstimateUSD: 0},
		{CostEstimateUSD: -0.1},
		{CostEstimateUSD: math.NaN()},
		{CostEstimateUSD: 1.5, Notes: "remote_total_tokens_only"},
		{CostEstimateUSD: 1.5, Notes: "ok; remote_aggregate_only"},
		{CostEstimateUSD: 1.5, Notes: "remote_tokens_unavailable"},
	} {
		if ComputeTaperTrialCostValid(bad) {
			t.Fatalf("expected cost-invalid for %+v", bad)
		}
	}
	if isTaperTrialCostValid(TaperTrial{CostEstimateUSD: 1.0, Notes: "remote_total_tokens_only"}) {
		t.Fatal("isTaperTrialCostValid must exclude exact remote_total_tokens_only token")
	}

	// 2. classifyABArm separates v4xs fallback from v5xs.
	if got := classifyABArm(Observation{Model: FallbackModel, ABGroup: "v5xs", FallbackUsed: true}); got != "v4xs_fallback" {
		t.Fatalf("classifyABArm(fallback) = %q, want v4xs_fallback", got)
	}
	if got := classifyABArm(Observation{Model: FallbackModel, ABGroup: "v5xs", FallbackUsed: false}); got != "v4xs" {
		t.Fatalf("classifyABArm(v4xs model) = %q, want v4xs", got)
	}
	if got := classifyABArm(Observation{Model: DefaultModel, ABGroup: "v5xs"}); got != "v5xs" {
		t.Fatalf("classifyABArm(v5xs model) = %q, want v5xs", got)
	}

	// 3. Profile-aware ValidateTaperTrialIsolation & off-ladder escalation allowance.
	prof := modelprofile.Profile{
		Name: "synth-test",
		Buckets: []modelprofile.BucketSpec{
			{BucketID: "b-next", Roles: []string{"next"}},
			{BucketID: "b-zeta", Roles: []string{"secondary"}},
		},
		Models: []modelprofile.ModelSpec{
			{Code: "MODEL_SYNTH_FN", Alias: "q-flash", Checkpoint: "zeta", Rank: 2, BucketID: "b-next"},
			{Code: "MODEL_SYNTH_PN", Alias: "q-pro", Checkpoint: "q-pro", Rank: 4, BucketID: "b-next"},
			{Code: "MODEL_SYNTH_ZLO", Alias: "zeta-low", Checkpoint: "zeta", Rank: 2, BucketID: "b-zeta"},
			{Code: "MODEL_SYNTH_ZHI", Alias: "zeta-high", Checkpoint: "zeta", Rank: 3, BucketID: "b-zeta"},
		},
	}
	defer modelprofile.SetActiveForTest(prof)()

	if err := ValidateTaperTrialIsolation(TaperTrial{
		Category: CategoryThinkingEffort, CheckpointGroup: "zeta",
		InitialModel: "MODEL_SYNTH_ZHI", FinalModel: "MODEL_SYNTH_ZLO",
	}); err != nil {
		t.Fatalf("same-checkpoint zeta taper rejected: %v", err)
	}
	if err := ValidateTaperTrialIsolation(TaperTrial{
		Category: CategoryThinkingEffort, CheckpointGroup: "zeta",
		InitialModel: "MODEL_SYNTH_ZHI", FinalModel: "MODEL_SYNTH_PN", EscalationCount: 1,
	}); err != nil {
		t.Fatalf("escalated off-ladder final_model rejected: %v", err)
	}
	if err := ValidateTaperTrialIsolation(TaperTrial{
		Category: CategoryModelTier, CheckpointGroup: "next-tier",
		InitialModel: "MODEL_SYNTH_FN", FinalModel: "MODEL_SYNTH_ZHI", EscalationCount: 0,
	}); err == nil {
		t.Fatal("unescalated cross-category mix must be rejected")
	}
}

func TestTaperReport_OutlierRobustVerdictsAndSwitchTelemetry(t *testing.T) {
	base := time.Now().UTC().Add(-time.Hour)
	mk := func(exp, arm string, idx int, cost float64, inputTok, durMs int64, switches []TaperSwitchEvent) TaperTrial {
		return TaperTrial{
			TrialID:         fmt.Sprintf("%s-%s-%02d", exp, arm, idx),
			ExperimentID:    exp,
			Category:        CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             arm,
			Mode:            "ab",
			InitialModel:    "MODEL_SYNTH_PRO_NEXT",
			FinalModel:      "MODEL_SYNTH_PRO_NEXT",
			CostEstimateUSD: cost,
			InputTokens:     inputTok,
			DurationMs:      durMs,
			Switches:        switches,
			HeavyModelCalls: 5,
			TotalModelCalls: 5,
			ThinkingTokens:  1000,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       base.Add(time.Duration(idx) * time.Second),
		}
	}

	// 1. N=10 control with a single $75.59 outlier MUST NOT flip verdict to KEEP.
	var trials []TaperTrial
	for i := 0; i < 10; i++ {
		cCost := 1.00
		if i == 9 {
			cCost = 75.59
		}
		trials = append(trials,
			mk("exp-outlier-ctrl-10", "control", i, cCost, 1000, 10000, nil),
			mk("exp-outlier-ctrl-10", "treatment", i, 1.00, 1000, 10000, nil),
		)
	}
	rep10 := ComputeTaperExperimentReportFromTrials(trials, TaperExperimentFilter{}, DefaultTaperReportThresholds())
	c10 := rep10.Cohorts[0]
	if math.Abs(c10.Control.MeanCostUSD-8.459) > 1e-6 || math.Abs(c10.Control.MedianCostUSD-1.00) > 1e-9 ||
		math.Abs(c10.Control.TrimmedMeanCostUSD-1.00) > 1e-9 {
		t.Fatalf("unexpected N=10 control stats: %+v", c10.Control)
	}
	tr10 := c10.Treatments[0]
	if tr10.CostSavedPct < 88.0 || math.Abs(tr10.MedianCostSavedPct) > 1e-9 || math.Abs(tr10.TrimmedCostSavedPct) > 1e-9 {
		t.Fatalf("unexpected N=10 treatment savings: mean=%.2f med=%.2f trim=%.2f", tr10.CostSavedPct, tr10.MedianCostSavedPct, tr10.TrimmedCostSavedPct)
	}
	if tr10.Verdict != VerdictTune {
		t.Fatalf("single $75.59 control outlier must NOT promote KEEP: got %q (%s)", tr10.Verdict, tr10.VerdictReason)
	}

	// 2. N=10 treatment with a single $75.59 outlier MUST NOT flip verdict to TOSS.
	trials = nil
	for i := 0; i < 10; i++ {
		tCost := 1.00
		if i == 0 {
			tCost = 75.59
		}
		trials = append(trials,
			mk("exp-outlier-treat-10", "control", i, 1.00, 1000, 10000, nil),
			mk("exp-outlier-treat-10", "treatment", i, tCost, 1000, 10000, nil),
		)
	}
	repRev := ComputeTaperExperimentReportFromTrials(trials, TaperExperimentFilter{}, DefaultTaperReportThresholds())
	if got := repRev.Cohorts[0].Treatments[0]; got.CostSavedPct > -700 || got.Verdict != VerdictTune {
		t.Fatalf("single $75.59 treatment outlier must NOT trigger TOSS: %+v", got)
	}

	// 3. N=10 genuine 20% trimmed savings promotes KEEP, and genuine 20% trimmed regression triggers TOSS.
	trials = nil
	ctrlVals := []float64{0.10, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 75.59}  // trimmed mean = 1.0
	treatVals := []float64{0.10, 0.8, 0.8, 0.8, 0.8, 0.8, 0.8, 0.8, 0.8, 99.00} // trimmed mean = 0.8 (mean higher than ctrl!)
	worseVals := []float64{0.01, 1.2, 1.2, 1.2, 1.2, 1.2, 1.2, 1.2, 1.2, 1.20}  // trimmed mean = 1.2
	for i := 0; i < 10; i++ {
		trials = append(trials,
			mk("exp-trim-real", "control", i, ctrlVals[i], 1000, 10000, nil),
			mk("exp-trim-real", "treat-good", i, treatVals[i], 1000, 10000, nil),
			mk("exp-trim-real", "treat-worse", i, worseVals[i], 1000, 10000, nil),
		)
	}
	repReal := ComputeTaperExperimentReportFromTrials(trials, TaperExperimentFilter{}, DefaultTaperReportThresholds())
	for _, tr := range repReal.Cohorts[0].Treatments {
		switch tr.Arm {
		case "treat-good":
			if math.Abs(tr.TrimmedCostSavedPct-20.0) > 1e-6 || tr.Verdict != VerdictKeep {
				t.Fatalf("treat-good expected KEEP at 20%% trimmed savings, got %+v", tr)
			}
		case "treat-worse":
			if math.Abs(tr.TrimmedCostSavedPct-(-20.0)) > 1e-6 || tr.Verdict != VerdictToss {
				t.Fatalf("treat-worse expected TOSS at -20%% trimmed savings, got %+v", tr)
			}
		}
	}

	// 4. Small cohort N=6 (<10) falls back to median so a $75.59 outlier cannot flip KEEP.
	trials = nil
	for i := 0; i < 6; i++ {
		cCost := 1.00
		if i == 5 {
			cCost = 75.59
		}
		trials = append(trials,
			mk("exp-small-6", "control", i, cCost, int64((i+1)*1000), int64((i+1)*100), nil),
			mk("exp-small-6", "treatment", i, 1.00, int64((i+1)*500), int64((i+1)*200), nil),
		)
	}
	rep6 := ComputeTaperExperimentReportFromTrials(trials, TaperExperimentFilter{}, DefaultTaperReportThresholds())
	c6 := rep6.Cohorts[0]
	if c6.Control.TrimmedMeanCostUSD != c6.Control.MedianCostUSD || math.Abs(c6.Control.MedianCostUSD-1.00) > 1e-9 {
		t.Fatalf("N=6 TrimmedMeanCostUSD must mirror median: %+v", c6.Control)
	}
	if math.Abs(c6.Control.MedianInputTokens-3500) > 1e-9 || math.Abs(c6.Control.MedianDurationMs-350) > 1e-9 ||
		c6.Control.MedianDurationMs != c6.Control.P50DurationMs {
		t.Fatalf("unexpected N=6 medians: input=%v dur=%v p50=%v", c6.Control.MedianInputTokens, c6.Control.MedianDurationMs, c6.Control.P50DurationMs)
	}
	if tr6 := c6.Treatments[0]; tr6.CostSavedPct < 90.0 || tr6.TrimmedCostSavedPct != 0 || tr6.Verdict != VerdictTune {
		t.Fatalf("N=6 outlier must NOT promote KEEP: %+v", tr6)
	}

	// 5. Asymmetric arms (10 control vs 6 treatment) do not mix trimmed mean with median.
	trials = nil
	asymCtrl := []float64{1, 1, 1, 1, 1, 1, 1, 1, 5, 100} // median=1.0, trimmed=1.5
	for i, v := range asymCtrl {
		trials = append(trials, mk("exp-asym", "control", i, v, 1000, 1000, nil))
	}
	for i := 0; i < 6; i++ {
		trials = append(trials, mk("exp-asym", "treatment", i, 1.0, 1000, 1000, nil))
	}
	repAsym := ComputeTaperExperimentReportFromTrials(trials, TaperExperimentFilter{}, DefaultTaperReportThresholds())
	if trAsym := repAsym.Cohorts[0].Treatments[0]; math.Abs(trAsym.TrimmedCostSavedPct) > 1e-9 || trAsym.Verdict != VerdictTune {
		t.Fatalf("asymmetric arms must compare median vs median (0%%, TUNE), got %+v", trAsym)
	}

	// 6. Switch KV/defer/cancel telemetry aggregation ignores nil CachePreserved in CacheObservedCount.
	swTrials := []TaperTrial{
		mk("exp-kv", "treatment", 0, 0.5, 1000, 500, []TaperSwitchEvent{
			{CachePreserved: boolPtr(true), DeferredForPlanner: true},
			{CachePreserved: boolPtr(false), CacheBustTokens: 50_000, CanceledCalls: 2},
			{CachePreserved: nil, DeferredForPlanner: true, CanceledCalls: 1},
		}),
		mk("exp-kv", "treatment", 1, 0.5, 2000, 700, []TaperSwitchEvent{
			{CachePreserved: boolPtr(true), CacheBustTokens: 10_000},
		}),
	}
	repKV := ComputeTaperExperimentReportFromTrials(swTrials, TaperExperimentFilter{}, DefaultTaperReportThresholds())
	kv := repKV.Cohorts[0].Treatments[0]
	wantHit := 200.0 / 3.0
	if kv.CacheObservedCount != 3 || kv.CachePreservedCount != 2 || math.Abs(kv.CacheHitPct-wantHit) > 1e-9 ||
		kv.TotalCacheBustTokens != 60_000 || kv.DeferredSwitchCount != 2 || kv.CanceledCallCount != 3 {
		t.Fatalf("unexpected switch KV telemetry: %+v", kv)
	}
}
