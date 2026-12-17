package server

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/decisions"
)

func TestTelemetryExperiments_AuthEmptyNoCreateAndValidation(t *testing.T) {
	dataDir := t.TempDir()
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "exp-api-tok"
		c.DataDir = dataDir
	})

	// 1. Auth required on all 8 routes.
	routes := [][2]string{
		{http.MethodGet, "/api/telemetry/experiments"},
		{http.MethodPost, "/api/telemetry/experiments"},
		{http.MethodGet, "/api/telemetry/experiments/epochs"},
		{http.MethodPost, "/api/telemetry/experiments/epochs/bump"},
		{http.MethodPost, "/api/telemetry/experiments/evaluate"},
		{http.MethodGet, "/api/telemetry/experiments/exp-1"},
		{http.MethodPost, "/api/telemetry/experiments/exp-1/pct"},
		{http.MethodPost, "/api/telemetry/experiments/exp-1/state"},
	}
	for _, rt := range routes {
		req := httptest.NewRequest(rt[0], rt[1], bytes.NewReader([]byte(`{}`)))
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauth %s %s got %d, want 401", rt[0], rt[1], rec.Code)
		}
	}

	// 2. Method not allowed.
	if rec := h.doRec(http.MethodDelete, "/api/telemetry/experiments", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE /api/telemetry/experiments got %d, want 405", rec.Code)
	}

	// 3. Reads and missing-target /pct /state /evaluate do not create jev_shadow.db on disk.
	var listResp struct {
		Experiments  []decisions.ExperimentSpec `json:"experiments"`
		CurrentEpoch decisions.RuntimeEpoch     `json:"current_epoch"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments", nil, &listResp); code != http.StatusOK {
		t.Fatalf("GET empty list status=%d", code)
	}
	if len(listResp.Experiments) != 0 || listResp.CurrentEpoch.Epoch != 1 {
		t.Fatalf("unexpected empty list: %+v", listResp)
	}
	if rec := h.doRec(http.MethodGet, "/api/telemetry/experiments/missing", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("GET missing got %d, want 404", rec.Code)
	}
	if rec := h.doRec(http.MethodPost, "/api/telemetry/experiments/missing/pct", map[string]any{"treatment_pct": 10}); rec.Code != http.StatusNotFound {
		t.Fatalf("POST missing pct got %d, want 404", rec.Code)
	}
	if rec := h.doRec(http.MethodPost, "/api/telemetry/experiments/missing/state", map[string]any{"state": "paused"}); rec.Code != http.StatusNotFound {
		t.Fatalf("POST missing state got %d, want 404", rec.Code)
	}
	var epochsResp struct {
		CurrentEpoch decisions.RuntimeEpoch   `json:"current_epoch"`
		Epochs       []decisions.RuntimeEpoch `json:"epochs"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments/epochs", nil, &epochsResp); code != http.StatusOK || epochsResp.CurrentEpoch.Epoch != 1 {
		t.Fatalf("GET empty epochs code=%d resp=%+v", code, epochsResp)
	}
	if _, statErr := os.Stat(decisions.ResolveShadowDBPath(dataDir)); !os.IsNotExist(statErr) {
		t.Fatalf("read-only / 404 requests must not create jev_shadow.db, statErr=%v", statErr)
	}

	// 4. Strict JSON decoding (unknown fields, missing required fields, trailing JSON, >1MiB body).
	badPosts := [][2]string{
		{"/api/telemetry/experiments", ``},
		{"/api/telemetry/experiments", `{"experiment_id":"e1","flag_key":"f1","bogus":1}`},
		{"/api/telemetry/experiments", `{"experiment_id":"e1","flag_key":"f1"}{}`},
		{"/api/telemetry/experiments", `{"experiment_id":"","flag_key":"f1"}`},
		{"/api/telemetry/experiments", `{"experiment_id":"e1","flag_key":"f1","config":{"unknown_cfg":true}}`},
		{"/api/telemetry/experiments/epochs/bump", `{}`},
		{"/api/telemetry/experiments/epochs/bump", `{"reason":"ok","extra":1}`},
		{"/api/telemetry/experiments/evaluate", `{"bogus":true}`},
		{"/api/telemetry/experiments/e1/pct", `{}`},
		{"/api/telemetry/experiments/e1/pct", `{"treatment_pct":10,"extra":1}`},
		{"/api/telemetry/experiments/e1/state", `{}`},
		{"/api/telemetry/experiments/e1/state", `{"state":"bogus"}`},
	}
	for i, tc := range badPosts {
		req := httptest.NewRequest(http.MethodPost, tc[0], strings.NewReader(tc[1]))
		req.Header.Set("X-Sidecar-Token", "exp-api-tok")
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("bad case %d (%s %s) got %d, want 400 (body=%s)", i, tc[0], tc[1], rec.Code, rec.Body.String())
		}
	}
	if rec := h.doRec(http.MethodGet, "/api/telemetry/experiments?state=bogus", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("GET invalid state got %d, want 400", rec.Code)
	}
	oversize := `{"experiment_id":"e1","flag_key":"f1","description":"` + strings.Repeat("a", maxExperimentBodyBytes) + `"}`
	reqBig := httptest.NewRequest(http.MethodPost, "/api/telemetry/experiments", strings.NewReader(oversize))
	reqBig.Header.Set("X-Sidecar-Token", "exp-api-tok")
	recBig := httptest.NewRecorder()
	h.Handler.ServeHTTP(recBig, reqBig)
	if recBig.Code != http.StatusBadRequest {
		t.Fatalf("oversize body got %d, want 400", recBig.Code)
	}
}

func TestTelemetryExperiments_CRUDConflictAuditEvaluateEpochsAndRace(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "exp-crud-tok"
		c.DataDir = dataDir
	})

	// 1. Create exclusive experiment [0, 50) -> 201 Created.
	var created struct {
		Experiment decisions.ExperimentSpec `json:"experiment"`
	}
	reqApproval := false
	code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments", map[string]any{
		"experiment_id":  "exp-a",
		"flag_key":       "flag-a",
		"layer":          "routing",
		"layer_mode":     "exclusive",
		"bucket_start":   0,
		"bucket_end":     50,
		"treatment_pct":  50,
		"state":          "running",
		"primary_metric": "trimmed_mean_cost_usd",
		"config": map[string]any{
			"ramp_steps":                    []int{50, 75, 100},
			"min_trials_per_arm":            20,
			"require_approval_for_graduate": reqApproval,
		},
	}, &created)
	if code != http.StatusCreated || created.Experiment.ID != "exp-a" || created.Experiment.BucketEnd != 50 || created.Experiment.Config.RequireApproval() {
		t.Fatalf("POST create code=%d resp=%+v", code, created)
	}

	// 2. Overlapping exclusive experiment -> 409 Conflict; layer mode conflict -> 409 Conflict.
	if rec := h.doRec(http.MethodPost, "/api/telemetry/experiments", map[string]any{
		"experiment_id": "exp-overlap", "flag_key": "flag-b", "layer": "routing",
		"layer_mode": "exclusive", "bucket_start": 40, "bucket_end": 80, "state": "running",
	}); rec.Code != http.StatusConflict {
		t.Fatalf("overlap POST got %d, want 409 (body=%s)", rec.Code, rec.Body.String())
	}
	if rec := h.doRec(http.MethodPost, "/api/telemetry/experiments", map[string]any{
		"experiment_id": "exp-mix", "flag_key": "flag-c", "layer": "routing",
		"layer_mode": "orthogonal", "state": "draft",
	}); rec.Code != http.StatusConflict {
		t.Fatalf("layer mode conflict got %d, want 409 (body=%s)", rec.Code, rec.Body.String())
	}

	// 3. Adjacent exclusive [50, 100) succeeds; filtering works.
	if rec := h.doRec(http.MethodPost, "/api/telemetry/experiments", map[string]any{
		"experiment_id": "exp-b", "flag_key": "flag-b", "layer": "routing",
		"layer_mode": "exclusive", "bucket_start": 50, "bucket_end": 100, "state": "running",
	}); rec.Code != http.StatusCreated {
		t.Fatalf("adjacent POST got %d, want 201", rec.Code)
	}
	var filtered struct {
		Experiments []decisions.ExperimentSpec `json:"experiments"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments?layer=routing&flag_key=flag-b&state=running", nil, &filtered); code != http.StatusOK || len(filtered.Experiments) != 1 || filtered.Experiments[0].ID != "exp-b" {
		t.Fatalf("filtered GET code=%d resp=%+v", code, filtered)
	}

	// 4. Manual /pct and /state record audit transitions ONLY when state/pct changes; overlap widening -> 409 with no audit row.
	var pctResp struct {
		Experiment decisions.ExperimentSpec        `json:"experiment"`
		Transition *decisions.ExperimentTransition `json:"transition"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/exp-b/pct", map[string]any{
		"treatment_pct": 25, "reason": "canary", "actor": "ops",
	}, &pctResp); code != http.StatusOK || pctResp.Experiment.TreatmentPct != 25 || pctResp.Transition == nil || pctResp.Transition.FromPct != 0 || pctResp.Transition.ToPct != 25 {
		t.Fatalf("POST pct code=%d resp=%+v", code, pctResp)
	}
	// Repeating identical pct returns transition=nil.
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/exp-b/pct", map[string]any{
		"treatment_pct": 25, "reason": "noop",
	}, &pctResp); code != http.StatusOK || pctResp.Transition != nil {
		t.Fatalf("POST noop pct code=%d resp=%+v", code, pctResp)
	}
	// Widening into exp-a [0, 50) -> 409.
	if rec := h.doRec(http.MethodPost, "/api/telemetry/experiments/exp-b/pct", map[string]any{
		"treatment_pct": 25, "bucket_start": 30,
	}); rec.Code != http.StatusConflict {
		t.Fatalf("widen pct got %d, want 409", rec.Code)
	}
	// Pause -> audit row; pause again -> transition=nil.
	var stResp struct {
		Experiment decisions.ExperimentSpec        `json:"experiment"`
		Transition *decisions.ExperimentTransition `json:"transition"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/exp-b/state", map[string]any{
		"state": "paused", "reason": "hold", "actor": "ops",
	}, &stResp); code != http.StatusOK || stResp.Experiment.State != decisions.ExperimentStatePaused || stResp.Transition == nil || stResp.Transition.Action != "manual_paused" {
		t.Fatalf("POST pause code=%d resp=%+v", code, stResp)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/exp-b/state", map[string]any{
		"state": "paused",
	}, &stResp); code != http.StatusOK || stResp.Transition != nil {
		t.Fatalf("POST noop pause code=%d resp=%+v", code, stResp)
	}

	// 5. Evaluate dry-run vs apply with winning trials on exp-a.
	st, err := decisions.OpenStore(dataDir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	baseNs := time.Now().UTC().Add(-2 * time.Hour).UnixNano()
	for i := range 40 {
		delta := -0.005
		if i%2 == 1 {
			delta = 0.005
		}
		if err := st.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
			ExperimentID: "exp-a", Arm: decisions.ArmControl, SwarmID: "s1", TaskName: fmt.Sprintf("c-%d", i),
			Accepted: true, Gen1Accepted: true, CostUSD: 0.10 + delta, CostValid: true, DurationMs: 1000, CreatedAtNs: baseNs + int64(i),
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
			ExperimentID: "exp-a", Arm: decisions.ArmTreatment, SwarmID: "s1", TaskName: fmt.Sprintf("t-%d", i),
			Accepted: true, Gen1Accepted: true, CostUSD: 0.07 + delta, CostValid: true, DurationMs: 1000, CreatedAtNs: baseNs + int64(i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	_ = st.Close()

	var evalResp struct {
		DryRun       bool                     `json:"dry_run"`
		CurrentEpoch decisions.RuntimeEpoch   `json:"current_epoch"`
		Results      []experimentEvaluateItem `json:"results"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/evaluate", map[string]any{
		"experiment_id": "exp-a", "apply": false,
	}, &evalResp); code != http.StatusOK || !evalResp.DryRun || len(evalResp.Results) != 1 || evalResp.Results[0].Evaluation.Action != decisions.ExperimentActionRampUp || evalResp.Results[0].Applied {
		t.Fatalf("dry-run evaluate code=%d resp=%+v", code, evalResp)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/evaluate", map[string]any{
		"experiment_id": "exp-a", "apply": true, "actor": "experimenter",
	}, &evalResp); code != http.StatusOK || evalResp.DryRun || len(evalResp.Results) != 1 || !evalResp.Results[0].Applied || evalResp.Results[0].Experiment.TreatmentPct != 75 {
		t.Fatalf("apply evaluate code=%d resp=%+v", code, evalResp)
	}

	// 6. GET /{id} returns experiment, stats, evaluation, transitions, current_epoch.
	var detail struct {
		Experiment   decisions.ExperimentSpec         `json:"experiment"`
		Stats        decisions.ExperimentStats        `json:"stats"`
		Evaluation   decisions.ExperimentEvaluation   `json:"evaluation"`
		Transitions  []decisions.ExperimentTransition `json:"transitions"`
		CurrentEpoch decisions.RuntimeEpoch           `json:"current_epoch"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments/exp-a", nil, &detail); code != http.StatusOK ||
		detail.Experiment.TreatmentPct != 75 || detail.Stats.TotalTrials != 80 || len(detail.Transitions) != 1 {
		t.Fatalf("GET detail code=%d resp=%+v", code, detail)
	}

	// 7. Epoch bump and list.
	var bumpResp struct {
		Epoch decisions.RuntimeEpoch `json:"epoch"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/epochs/bump", map[string]any{
		"reason": "graduate exp-a", "runtime_version": "v1.14.0", "git_sha": "abc123", "graduated_experiment_id": "exp-a", "actor": "ops",
	}, &bumpResp); code != http.StatusOK || bumpResp.Epoch.Epoch != 2 {
		t.Fatalf("POST epoch bump code=%d resp=%+v", code, bumpResp)
	}
	var epList struct {
		CurrentEpoch decisions.RuntimeEpoch   `json:"current_epoch"`
		Epochs       []decisions.RuntimeEpoch `json:"epochs"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments/epochs", nil, &epList); code != http.StatusOK || epList.CurrentEpoch.Epoch != 2 || len(epList.Epochs) != 2 {
		t.Fatalf("GET epochs code=%d resp=%+v", code, epList)
	}

	// 8. Concurrent GET + POST /pct remain race-free and keep exact before->after chain under expMu.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%2 == 0 {
				if rec := h.doRec(http.MethodGet, "/api/telemetry/experiments", nil); rec.Code != http.StatusOK {
					t.Errorf("concurrent GET got %d", rec.Code)
				}
			} else {
				if rec := h.doRec(http.MethodPost, "/api/telemetry/experiments/exp-b/pct", map[string]any{"treatment_pct": idx * 10}); rec.Code != http.StatusOK {
					t.Errorf("concurrent POST pct got %d", rec.Code)
				}
			}
		}(i)
	}
	wg.Wait()

	var detailB struct {
		Experiment  decisions.ExperimentSpec         `json:"experiment"`
		Transitions []decisions.ExperimentTransition `json:"transitions"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments/exp-b", nil, &detailB); code != http.StatusOK {
		t.Fatalf("GET exp-b detail code=%d", code)
	}
	// 1 initial pct (0->25) + 1 pause + 4 concurrent distinct pcts (10,30,50,70); no-ops & 409 widen excluded.
	if len(detailB.Transitions) != 6 {
		t.Fatalf("exp-b transitions len=%d, want 6: %+v", len(detailB.Transitions), detailB.Transitions)
	}
	wantState, wantPct := decisions.ExperimentStateRunning, 0
	for i := len(detailB.Transitions) - 1; i >= 0; i-- {
		tr := detailB.Transitions[i]
		if tr.FromState != wantState || tr.FromPct != wantPct {
			t.Fatalf("transition[%d] (#%d %s) broke chain: got from %s@%d%%, want %s@%d%%",
				i, tr.ID, tr.Action, tr.FromState, tr.FromPct, wantState, wantPct)
		}
		wantState, wantPct = tr.ToState, tr.ToPct
	}
	if wantState != detailB.Experiment.State || wantPct != detailB.Experiment.TreatmentPct {
		t.Fatalf("transition chain tail %s@%d%% != current %s@%d%%",
			wantState, wantPct, detailB.Experiment.State, detailB.Experiment.TreatmentPct)
	}

	// Bucket-slice shrink with unchanged pct still writes an audit row noting the bucket change.
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/exp-b/pct", map[string]any{
		"treatment_pct": detailB.Experiment.TreatmentPct, "bucket_start": 60, "reason": "shrink",
	}, &pctResp); code != http.StatusOK || pctResp.Transition == nil || !strings.Contains(pctResp.Transition.Reason, "buckets [50,100)->[60,100)") {
		t.Fatalf("shrink pct code=%d resp=%+v", code, pctResp)
	}
}

func TestTelemetryExperiments_StoreResolution503AndAuditCancelSafety(t *testing.T) {
	// 1. Empty DataDir + no runner -> 503 on mutating routes, 200 empty on reads and empty-body dry-run evaluate.
	hEmpty := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "exp-empty-tok"
		c.DataDir = ""
	})
	for _, tc := range [][2]string{
		{"/api/telemetry/experiments", `{"experiment_id":"e1","flag_key":"f1"}`},
		{"/api/telemetry/experiments/epochs/bump", `{"reason":"r"}`},
		{"/api/telemetry/experiments/e1/pct", `{"treatment_pct":10}`},
		{"/api/telemetry/experiments/e1/state", `{"state":"paused"}`},
		{"/api/telemetry/experiments/evaluate", `{"apply":true}`},
	} {
		req := httptest.NewRequest(http.MethodPost, tc[0], strings.NewReader(tc[1]))
		req.Header.Set("X-Sidecar-Token", "exp-empty-tok")
		rec := httptest.NewRecorder()
		hEmpty.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("empty store POST %s got %d, want 503 (body=%s)", tc[0], rec.Code, rec.Body.String())
		}
	}
	reqEval := httptest.NewRequest(http.MethodPost, "/api/telemetry/experiments/evaluate", nil)
	reqEval.Header.Set("X-Sidecar-Token", "exp-empty-tok")
	recEval := httptest.NewRecorder()
	hEmpty.Handler.ServeHTTP(recEval, reqEval)
	if recEval.Code != http.StatusOK || !strings.Contains(recEval.Body.String(), `"dry_run":true`) {
		t.Fatalf("empty-body dry-run evaluate got %d body=%s", recEval.Code, recEval.Body.String())
	}

	// 2. s.cfg.Swarms.JevRunner().Store() takes precedence over s.cfg.DataDir without creating fallback DB or closing runner store.
	runnerDir := t.TempDir()
	fallbackDir := t.TempDir()
	rcfg := decisions.DefaultConfig(runnerDir)
	rcfg.Mode = decisions.ModeShadow
	rcfg.Transport = &telMockDecisionTransport{}
	rcfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(rcfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	hSwarm := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "exp-runner-tok"
		c.DataDir = fallbackDir
	})
	hSwarm.Swarms.SetJevRunner(runner)

	if rec := hSwarm.doRec(http.MethodPost, "/api/telemetry/experiments", map[string]any{
		"experiment_id": "exp-runner", "flag_key": "flag-r", "state": "running",
	}); rec.Code != http.StatusCreated {
		t.Fatalf("POST via runner store got %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if _, statErr := os.Stat(decisions.ResolveShadowDBPath(fallbackDir)); !os.IsNotExist(statErr) {
		t.Fatalf("fallback jev_shadow.db must not be created when runner store is attached, statErr=%v", statErr)
	}
	if got, gErr := runner.Store().GetExperiment(context.Background(), "exp-runner"); gErr != nil || got.ID != "exp-runner" {
		t.Fatalf("runner store missing exp-runner (or closed): got=%+v err=%v", got, gErr)
	}

	// 3. Interruption after mutation commits: canceled parent context does not drop the manual transition audit row.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	tr, aErr := recordManualTransitionAudit(canceledCtx, runner.Store(), decisions.ExperimentTransition{
		ExperimentID: "exp-runner", Action: "manual_paused",
		FromState: decisions.ExperimentStateRunning, ToState: decisions.ExperimentStatePaused,
		FromPct: 0, ToPct: 0, Actor: "ops", Reason: "disconnect test",
	})
	if aErr != nil || tr == nil || tr.ID <= 0 || tr.RuntimeEpoch < 1 {
		t.Fatalf("recordManualTransitionAudit with canceled ctx failed: tr=%+v err=%v", tr, aErr)
	}

	// 4. Stale optimistic-CAS conflict maps to 409 Conflict.
	recConflict := httptest.NewRecorder()
	writeExperimentStoreErr(recConflict, "experiments_eval_apply", decisions.ErrExperimentStateConflict)
	if recConflict.Code != http.StatusConflict {
		t.Fatalf("ErrExperimentStateConflict got %d, want 409", recConflict.Code)
	}
}
