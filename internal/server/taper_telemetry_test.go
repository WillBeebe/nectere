package server

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func seedTaperTrialsForHTTPTest(t *testing.T, st *decisions.Store, base time.Time) {
	t.Helper()
	ctx := context.Background()

	// Thinking-effort cohort: exp-alpha / thinking_effort / alpha (5 control + 5 treatment).
	for i := 0; i < 5; i++ {
		if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         fmt.Sprintf("te-ctrl-%d", i),
			ExperimentID:    "exp-alpha",
			Category:        decisions.CategoryThinkingEffort,
			CheckpointGroup: "alpha",
			Arm:             "control",
			SwarmID:         "swm-te-1",
			TaskName:        fmt.Sprintf("t-te-c-%d", i),
			Mode:            "active",
			InitialModel:    "MODEL_SYNTH_ALPHA_XHIGH",
			FinalModel:      "MODEL_SYNTH_ALPHA_XHIGH",
			CostEstimateUSD: 0.10,
			ThinkingTokens:  4000,
			TotalTokens:     12000,
			TotalModelCalls: 10,
			HeavyModelCalls: 10,
			DurationMs:      30000,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       base.Add(time.Duration(i) * time.Minute),
		}); err != nil {
			t.Fatalf("RecordTaperTrial te-ctrl-%d: %v", i, err)
		}
		if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         fmt.Sprintf("te-treat-%d", i),
			ExperimentID:    "exp-alpha",
			Category:        decisions.CategoryThinkingEffort,
			CheckpointGroup: "alpha",
			Arm:             "treatment",
			SwarmID:         "swm-te-1",
			TaskName:        fmt.Sprintf("t-te-t-%d", i),
			Mode:            "active",
			InitialModel:    "MODEL_SYNTH_ALPHA_XHIGH",
			FinalModel:      "MODEL_SYNTH_ALPHA_MED",
			CostEstimateUSD: 0.06,
			ThinkingTokens:  1800,
			TotalTokens:     9000,
			TotalModelCalls: 10,
			HeavyModelCalls: 4,
			LightModelCalls: 6,
			SwitchCount:     1,
			DurationMs:      25000,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       base.Add(time.Duration(10+i) * time.Minute),
		}); err != nil {
			t.Fatalf("RecordTaperTrial te-treat-%d: %v", i, err)
		}
	}

	// Model-tier cohort: exp-beta / model_tier / next-tier (5 control + 5 treatment).
	for i := 0; i < 5; i++ {
		if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         fmt.Sprintf("mt-ctrl-%d", i),
			ExperimentID:    "exp-beta",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             "control",
			SwarmID:         "swm-mt-1",
			TaskName:        fmt.Sprintf("t-mt-c-%d", i),
			Mode:            "shadow",
			InitialModel:    "MODEL_SYNTH_PRO_NEXT",
			FinalModel:      "MODEL_SYNTH_PRO_NEXT",
			CostEstimateUSD: 0.08,
			ThinkingTokens:  1000,
			TotalTokens:     8000,
			TotalModelCalls: 8,
			HeavyModelCalls: 8,
			DurationMs:      20000,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       base.Add(time.Duration(20+i) * time.Minute),
		}); err != nil {
			t.Fatalf("RecordTaperTrial mt-ctrl-%d: %v", i, err)
		}
		if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         fmt.Sprintf("mt-treat-%d", i),
			ExperimentID:    "exp-beta",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             "treatment",
			SwarmID:         "swm-mt-1",
			TaskName:        fmt.Sprintf("t-mt-t-%d", i),
			Mode:            "shadow",
			InitialModel:    "MODEL_SYNTH_PRO_NEXT",
			FinalModel:      "MODEL_SYNTH_FLASH_NEXT",
			CostEstimateUSD: 0.05,
			ThinkingTokens:  800,
			TotalTokens:     7500,
			TotalModelCalls: 8,
			HeavyModelCalls: 3,
			LightModelCalls: 5,
			SwitchCount:     1,
			DurationMs:      18000,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       base.Add(time.Duration(30+i) * time.Minute),
		}); err != nil {
			t.Fatalf("RecordTaperTrial mt-treat-%d: %v", i, err)
		}
	}
}

func TestTelemetryJevExperimentsEndpoint_AuthValidationAndNilSafety(t *testing.T) {
	hNil := newServerTestHarness(t, false, func(c *Config) { c.Token = "taper-tok" })

	// Auth and method enforcement.
	if rec := hNil.doRec(http.MethodGet, "/api/telemetry/jev/experiments", nil, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth GET /api/telemetry/jev/experiments want 401, got %d", rec.Code)
	}
	if rec := hNil.doRec(http.MethodGet, "/api/telemetry/jev/experiments", nil, "wrong-tok"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token GET /api/telemetry/jev/experiments want 401, got %d", rec.Code)
	}
	if rec := hNil.doRec(http.MethodPost, "/api/telemetry/jev/experiments", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /api/telemetry/jev/experiments want 405, got %d", rec.Code)
	}

	// Nil Swarms + nil Jev returns empty CategoryIsolated=true report with non-nil [] cohorts and creates no DB.
	recEmpty := hNil.doRec(http.MethodGet, "/api/telemetry/jev/experiments", nil)
	if recEmpty.Code != http.StatusOK {
		t.Fatalf("empty GET /api/telemetry/jev/experiments status=%d body=%s", recEmpty.Code, recEmpty.Body.String())
	}
	if !strings.Contains(recEmpty.Body.String(), `"cohorts":[]`) {
		t.Fatalf("expected non-nil empty cohorts array in JSON, got %s", recEmpty.Body.String())
	}
	var emptyRep decisions.TaperExperimentReport
	if err := json.Unmarshal(recEmpty.Body.Bytes(), &emptyRep); err != nil {
		t.Fatalf("unmarshal empty report: %v", err)
	}
	if !emptyRep.CategoryIsolated || emptyRep.Cohorts == nil || len(emptyRep.Cohorts) != 0 || emptyRep.TotalTrials != 0 {
		t.Fatalf("unexpected empty report: %+v", emptyRep)
	}
	if _, statErr := os.Stat(decisions.ResolveShadowDBPath(hNil.DataDir)); !os.IsNotExist(statErr) {
		t.Fatalf("GET /api/telemetry/jev/experiments with nil Jev must not create jev_shadow.db, statErr=%v", statErr)
	}

	// Query parameter validation -> HTTP 400.
	for _, badPath := range []string{
		"/api/telemetry/jev/experiments?category=bogus",
		"/api/telemetry/jev/experiments?category=mixed",
		"/api/telemetry/jev/experiments?since=not-a-timestamp",
		"/api/telemetry/jev/experiments?since=2026-13-45T00:00:00Z",
		"/api/telemetry/jev/experiments?limit=-1",
		"/api/telemetry/jev/experiments?limit=notanint",
	} {
		if rec := hNil.doRec(http.MethodGet, badPath, nil); rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s want 400, got %d (body=%s)", badPath, rec.Code, rec.Body.String())
		}
	}
}

func TestTelemetryJevExperimentsEndpoint_SwarmsRunnerFiltersAndIsolation(t *testing.T) {
	tr := &telMockDecisionTransport{}
	dataDir := t.TempDir()
	cfg := decisions.DefaultConfig(dataDir)
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = tr
	cfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	base := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	seedTaperTrialsForHTTPTest(t, runner.Store(), base)

	// Wire both Swarms (with attached JevRunner) and Server.Config.Jev.
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "taper-live-tok"
		c.DataDir = dataDir
		c.Jev = runner
	})
	h.Swarms.SetJevRunner(runner)

	// Unfiltered returns strictly category-isolated cohorts for both thinking_effort and model_tier.
	var allRep decisions.TaperExperimentReport
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev/experiments", nil, &allRep); code != http.StatusOK {
		t.Fatalf("GET /api/telemetry/jev/experiments status=%d", code)
	}
	if !allRep.CategoryIsolated || allRep.TotalTrials != 20 || len(allRep.Cohorts) != 2 ||
		allRep.CategoryCounts[decisions.CategoryThinkingEffort] != 10 ||
		allRep.CategoryCounts[decisions.CategoryModelTier] != 10 {
		t.Fatalf("unexpected unfiltered report: %+v", allRep)
	}
	for _, c := range allRep.Cohorts {
		if c.Verdict != decisions.VerdictKeep {
			t.Fatalf("expected KEEP verdict for cohort %s/%s, got %s (%s)", c.Category, c.CheckpointGroup, c.Verdict, c.VerdictReason)
		}
		if c.Category == decisions.CategoryThinkingEffort && c.CheckpointGroup != "alpha" {
			t.Fatalf("thinking_effort cohort mixed with unexpected group %q", c.CheckpointGroup)
		}
		if c.Category == decisions.CategoryModelTier && c.CheckpointGroup != "next-tier" {
			t.Fatalf("model_tier cohort mixed with unexpected group %q", c.CheckpointGroup)
		}
	}

	// Category filter: thinking_effort only.
	var teRep decisions.TaperExperimentReport
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev/experiments?category=thinking_effort", nil, &teRep); code != http.StatusOK {
		t.Fatalf("category=thinking_effort status=%d", code)
	}
	if !teRep.CategoryIsolated || teRep.TotalTrials != 10 || len(teRep.Cohorts) != 1 ||
		teRep.Cohorts[0].Category != decisions.CategoryThinkingEffort || teRep.Cohorts[0].CheckpointGroup != "alpha" {
		t.Fatalf("unexpected thinking_effort filtered report: %+v", teRep)
	}

	// Category filter: model_tier only.
	var mtRep decisions.TaperExperimentReport
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev/experiments?category=model_tier", nil, &mtRep); code != http.StatusOK {
		t.Fatalf("category=model_tier status=%d", code)
	}
	if !mtRep.CategoryIsolated || mtRep.TotalTrials != 10 || len(mtRep.Cohorts) != 1 ||
		mtRep.Cohorts[0].Category != decisions.CategoryModelTier || mtRep.Cohorts[0].CheckpointGroup != "next-tier" {
		t.Fatalf("unexpected model_tier filtered report: %+v", mtRep)
	}

	// Compound filters: experiment_id, checkpoint_group, arm, swarm_id, mode, since, limit.
	q := url.Values{}
	q.Set("experiment_id", "exp-alpha")
	q.Set("checkpoint_group", "alpha")
	q.Set("arm", "treatment")
	q.Set("swarm_id", "swm-te-1")
	q.Set("mode", "active")
	q.Set("since", base.Add(12*time.Minute).Format(time.RFC3339))
	q.Set("limit", "2")
	var filtRep decisions.TaperExperimentReport
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev/experiments?"+q.Encode(), nil, &filtRep); code != http.StatusOK {
		t.Fatalf("compound filter status=%d", code)
	}
	if !filtRep.CategoryIsolated || filtRep.TotalTrials != 2 || len(filtRep.Cohorts) != 1 ||
		len(filtRep.Cohorts[0].Treatments) != 1 || filtRep.Cohorts[0].Treatments[0].N != 2 || filtRep.Cohorts[0].Control.N != 0 {
		t.Fatalf("unexpected compound-filtered report: %+v", filtRep)
	}

	// Fallback to existing jev_shadow.db on disk when both Swarms and Jev are nil.
	hDisk := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "taper-disk-tok"
		c.DataDir = dataDir
	})
	var diskRep decisions.TaperExperimentReport
	if code := hDisk.recJSON(t, http.MethodGet, "/api/telemetry/jev/experiments?category=model_tier", nil, &diskRep); code != http.StatusOK ||
		!diskRep.CategoryIsolated || diskRep.TotalTrials != 10 || len(diskRep.Cohorts) != 1 {
		t.Fatalf("disk fallback report failed: code=%d rep=%+v", code, diskRep)
	}

	// Concurrent reads under -race.
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r := h.doRec(http.MethodGet, "/api/telemetry/jev/experiments?category=thinking_effort", nil); r.Code != http.StatusOK {
				t.Errorf("concurrent /api/telemetry/jev/experiments status=%d", r.Code)
			}
		}()
	}
	wg.Wait()
}

func TestTelemetryJevExperimentsEndpoint_V2MetricsAndOutlierRobustness(t *testing.T) {
	dataDir := t.TempDir()
	st, err := decisions.OpenStore(dataDir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	ctx := context.Background()
	base := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	boolP := func(v bool) *bool { return &v }

	// Seed 10 control + 10 treatment trials with one $75.59 control outlier and KV/defer switch telemetry.
	for i := 0; i < 10; i++ {
		ctrlCost := 0.10
		if i == 9 {
			ctrlCost = 75.59
		}
		if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         fmt.Sprintf("v2-ctrl-%02d", i),
			ExperimentID:    "exp-v2-robust",
			Category:        decisions.CategoryThinkingEffort,
			CheckpointGroup: "alpha",
			Arm:             "control",
			Mode:            "ab",
			InitialModel:    "MODEL_SYNTH_ALPHA_XHIGH",
			FinalModel:      "MODEL_SYNTH_ALPHA_XHIGH",
			CostEstimateUSD: ctrlCost,
			InputTokens:     20000,
			ThinkingTokens:  4000,
			TotalTokens:     26000,
			TotalModelCalls: 8,
			HeavyModelCalls: 8,
			DurationMs:      30000,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       base.Add(time.Duration(i) * time.Minute),
		}); err != nil {
			t.Fatalf("record v2 ctrl %d: %v", i, err)
		}

		esc := 0
		if i == 0 || i == 1 {
			esc = 1
		}
		if err := st.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         fmt.Sprintf("v2-treat-%02d", i),
			ExperimentID:    "exp-v2-robust",
			Category:        decisions.CategoryThinkingEffort,
			CheckpointGroup: "alpha",
			Arm:             "treatment",
			Mode:            "ab",
			InitialModel:    "MODEL_SYNTH_ALPHA_XHIGH",
			FinalModel:      "MODEL_SYNTH_ALPHA_MED",
			CostEstimateUSD: 0.10,
			InputTokens:     18000,
			ThinkingTokens:  3800,
			TotalTokens:     23800,
			TotalModelCalls: 8,
			HeavyModelCalls: 4,
			LightModelCalls: 4,
			SwitchCount:     1,
			EscalationCount: esc,
			Switches: []decisions.TaperSwitchEvent{
				{
					CachePreserved:      boolP(i%2 == 0),
					At:                  base.Add(time.Duration(20+i) * time.Minute),
					Action:              "taper_thinking",
					FromModel:           "MODEL_SYNTH_ALPHA_XHIGH",
					ToModel:             "MODEL_SYNTH_ALPHA_MED",
					ContextTokens:       16000,
					CacheBustTokens:     16000,
					DeferredForPlanner:  i < 4,
					IsSingleJump:        true,
					CanceledCalls:       0,
					EstimatedBustUSD:    0.0072,
					EstimatedSavingsUSD: 0.025,
				},
			},
			DurationMs:   25000,
			Generation:   1,
			Accepted:     true,
			Gen1Accepted: true,
			CreatedAt:    base.Add(time.Duration(20+i) * time.Minute),
		}); err != nil {
			t.Fatalf("record v2 treat %d: %v", i, err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close store: %v", err)
	}

	h := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "v2-tok"
		c.DataDir = dataDir
	})
	var rep decisions.TaperExperimentReport
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev/experiments?experiment_id=exp-v2-robust", nil, &rep); code != http.StatusOK {
		t.Fatalf("GET /api/telemetry/jev/experiments status=%d", code)
	}
	if len(rep.Cohorts) != 1 {
		t.Fatalf("expected 1 cohort, got %d", len(rep.Cohorts))
	}
	c := rep.Cohorts[0]
	if c.Mode != "ab" || c.Verdict != decisions.VerdictTune {
		t.Fatalf("expected mode=ab and verdict=TUNE (outlier must not promote KEEP), got mode=%q verdict=%q (%s)", c.Mode, c.Verdict, c.VerdictReason)
	}
	if math.Abs(c.Control.MedianCostUSD-0.10) > 1e-9 || math.Abs(c.Control.TrimmedMeanCostUSD-0.10) > 1e-9 || c.Control.MeanCostUSD < 7.0 {
		t.Fatalf("unexpected v2 control cost metrics: %+v", c.Control)
	}
	tr := c.Treatments[0]
	if math.Abs(tr.TrimmedCostSavedPct) > 1e-6 || math.Abs(tr.MedianCostSavedPct) > 1e-6 || tr.CostSavedPct < 90.0 {
		t.Fatalf("unexpected v2 treatment cost savings: %+v", tr)
	}
	if tr.CacheObservedCount != 10 || tr.CachePreservedCount != 5 || math.Abs(tr.CacheHitPct-50.0) > 1e-9 ||
		tr.TotalCacheBustTokens != 160000 || tr.DeferredSwitchCount != 4 || math.Abs(tr.EscalationRatePct-20.0) > 1e-9 {
		t.Fatalf("unexpected v2 treatment KV/defer/esc telemetry: %+v", tr)
	}
}
