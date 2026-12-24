package server

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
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

func TestTelemetryScheduleAndQuota_AuthEmptyValidationAndFlow(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "sched-quota-tok"
		c.DataDir = dataDir
	})

	// 1. Auth required on all 10 new routes.
	newRoutes := [][2]string{
		{http.MethodGet, "/api/telemetry/experiments/schedule"},
		{http.MethodPost, "/api/telemetry/experiments/schedule/sync"},
		{http.MethodGet, "/api/telemetry/experiments/schedule/history"},
		{http.MethodPost, "/api/telemetry/experiments/schedule/replay"},
		{http.MethodGet, "/api/telemetry/quota/routing"},
		{http.MethodGet, "/api/telemetry/quota/overshoots"},
		{http.MethodGet, "/api/telemetry/quota/cycles"},
		{http.MethodGet, "/api/telemetry/quota/burn"},
		{http.MethodPost, "/api/telemetry/quota/burn"},
		{http.MethodGet, "/api/telemetry/fari/candidates"},
	}
	for _, rt := range newRoutes {
		req := httptest.NewRequest(rt[0], rt[1], bytes.NewReader([]byte(`{}`)))
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauth %s %s got %d, want 401", rt[0], rt[1], rec.Code)
		}
	}

	// 2. Read-only schedule & telemetry routes return 200 empty without creating jev_shadow.db.
	var schedResp struct {
		ScheduleSHA256 string                               `json:"schedule_sha256"`
		NowUTC         string                               `json:"now_utc"`
		Experiments    []decisions.ScheduledExperimentEntry `json:"experiments"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments/schedule", nil, &schedResp); code != http.StatusOK ||
		schedResp.ScheduleSHA256 != decisions.ExperimentScheduleSHA256() || len(schedResp.Experiments) != 7 {
		t.Fatalf("GET schedule code=%d resp=%+v", code, schedResp)
	}
	// Use the handler's timestamp so a rollout during the request cannot change the expectation.
	asOf, err := time.Parse(time.RFC3339, schedResp.NowUTC)
	if err != nil {
		t.Fatalf("GET schedule now_utc: %v", err)
	}
	wantSchedule, err := decisions.EvaluateExperimentSchedule(asOf)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(schedResp.Experiments, wantSchedule) {
		t.Fatalf("GET schedule at %s: got %+v, want %+v", schedResp.NowUTC, schedResp.Experiments, wantSchedule)
	}

	for _, emptyGet := range []string{
		"/api/telemetry/experiments/schedule/history",
		"/api/telemetry/quota/routing",
		"/api/telemetry/quota/overshoots",
		"/api/telemetry/quota/cycles",
		"/api/telemetry/quota/burn",
		"/api/telemetry/fari/candidates",
	} {
		if rec := h.doRec(http.MethodGet, emptyGet, nil); rec.Code != http.StatusOK {
			t.Fatalf("empty GET %s got %d, want 200 (body=%s)", emptyGet, rec.Code, rec.Body.String())
		}
	}
	if _, statErr := os.Stat(decisions.ResolveShadowDBPath(dataDir)); !os.IsNotExist(statErr) {
		t.Fatalf("read-only schedule/telemetry GETs must not create jev_shadow.db, statErr=%v", statErr)
	}

	// 3. Strict JSON & query validation.
	for _, bad := range [][2]string{
		{"/api/telemetry/experiments/schedule/sync", `{"bogus":true}`},
		{"/api/telemetry/experiments/schedule/replay", `{}`},
		{"/api/telemetry/experiments/schedule/replay", `{"experiment_id":"exp-3p-verifier-tiering","extra":1}`},
		{"/api/telemetry/quota/burn", `{}`},
		{"/api/telemetry/quota/burn", `{"bucket_id":"b1","extra":1}`},
	} {
		req := httptest.NewRequest(http.MethodPost, bad[0], strings.NewReader(bad[1]))
		req.Header.Set("X-Sidecar-Token", "sched-quota-tok")
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("bad POST %s %s got %d, want 400 (body=%s)", bad[0], bad[1], rec.Code, rec.Body.String())
		}
	}
	for _, badGet := range []string{
		"/api/telemetry/experiments/schedule/history?limit=-1",
		"/api/telemetry/quota/routing?since_ns=-5",
		"/api/telemetry/quota/overshoots?limit=abc",
		"/api/telemetry/fari/candidates?min_score=101",
	} {
		if rec := h.doRec(http.MethodGet, badGet, nil); rec.Code != http.StatusBadRequest {
			t.Fatalf("bad GET %s got %d, want 400", badGet, rec.Code)
		}
	}

	// 4. Sync Fari schedule -> populates 7 experiments + appends hash-chained history.
	var syncResp decisions.ExperimentScheduleSyncResult
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/schedule/sync", map[string]any{"force": false}, &syncResp); code != http.StatusOK ||
		syncResp.AppliedCount != 7 || !syncResp.HistoryAppended || syncResp.HistorySeq != 1 {
		t.Fatalf("POST schedule sync code=%d resp=%+v", code, syncResp)
	}
	var histResp struct {
		History  []decisions.ExperimentScheduleHistoryEntry `json:"history"`
		Verified bool                                       `json:"verified"`
		Count    int                                        `json:"count"`
		Error    string                                     `json:"error"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments/schedule/history?limit=10", nil, &histResp); code != http.StatusOK ||
		!histResp.Verified || histResp.Count != 1 || len(histResp.History) != 1 || histResp.Error != "" {
		t.Fatalf("GET schedule history code=%d resp=%+v", code, histResp)
	}

	// 5. Deterministic replay: match, different_source, unavailable, unknown.
	var replayResp struct {
		Status             string                             `json:"status"`
		CurrentScheduleSHA string                             `json:"current_schedule_sha256"`
		Error              string                             `json:"error"`
		Entry              decisions.ScheduledExperimentEntry `json:"entry"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/schedule/replay", map[string]any{
		"experiment_id":   "exp-dual-google-verify-std",
		"now_sec":         1797552000,
		"schedule_sha256": decisions.ExperimentScheduleSHA256(),
	}, &replayResp); code != http.StatusOK || replayResp.Status != decisions.ScheduleReplayMatch || replayResp.Entry.State != decisions.ExperimentStateRunning {
		t.Fatalf("replay match code=%d resp=%+v", code, replayResp)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/schedule/replay", map[string]any{
		"experiment_id":   "exp-3p-verifier-tiering",
		"now_sec":         1797552000,
		"schedule_sha256": decisions.ExperimentScheduleSHA256(),
	}, &replayResp); code != http.StatusOK || replayResp.Status != decisions.ScheduleReplayMatch || replayResp.Entry.State != decisions.ExperimentStateKilled {
		t.Fatalf("replay killed code=%d resp=%+v", code, replayResp)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/schedule/replay", map[string]any{
		"experiment_id":   "exp-3p-verifier-tiering",
		"now_sec":         0,
		"schedule_sha256": "deadbeef",
	}, &replayResp); code != http.StatusOK || replayResp.Status != decisions.ScheduleReplayDifferentSource {
		t.Fatalf("replay different_source code=%d resp=%+v", code, replayResp)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/schedule/replay", map[string]any{
		"experiment_id":   "missing-exp",
		"now_sec":         1797552000,
		"schedule_sha256": decisions.ExperimentScheduleSHA256(),
	}, &replayResp); code != http.StatusOK || replayResp.Status != decisions.ScheduleReplayUnknown || replayResp.Error == "" {
		t.Fatalf("replay unknown code=%d resp=%+v", code, replayResp)
	}

	// 6. Quota telemetry & Fari candidates + POST /quota/burn + WTU stats on GET /experiments/{id}.
	st, err := decisions.OpenStore(dataDir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	if err := st.RecordRoutingEvent(ctx, decisions.RoutingEvent{
		SwarmID: "s1", TaskName: "t1", RequestedModel: "opus-high", ChosenModel: "opus-low",
		BucketID: "anthropic_opus", BucketPct: 65, Reason: "verifier_tiering",
		ExperimentID: "exp-3p-verifier-tiering", Arm: decisions.ArmTreatment, WTUAvoidedEst: 0.6, CreatedAtNs: 5000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordQuotaOvershoot(ctx, decisions.QuotaOvershoot{
		BucketID: "anthropic_opus", Family: "anthropic", BucketPct: 8, FreezeFloorPct: 10,
		Origin: "stale_quota_poll", StalePollAgeSec: 650, WTUEst: 0.4, CreatedAtNs: 5000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordQuotaCycleSummary(ctx, decisions.QuotaCycleSummary{
		BucketID: "anthropic_opus", Family: "anthropic", CycleStartNs: 1000, CycleEndNs: 5000,
		ExpiredUnusedPct: 11.5, ResetToPct: 100, SampleCount: 40, CreatedAtNs: 5000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordFariCandidate(ctx, decisions.FariCandidate{
		SwarmID: "s1", TaskName: "t1", FilePath: "internal/swarm/policy.go", FuncName: "pickTier",
		Line: 18, BranchCount: 6, ParamCount: 2, Score: 86, Reasons: []string{"pure_no_io_or_concurrency"}, CreatedAtNs: 5000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
		ExperimentID: "exp-3p-verifier-tiering", Arm: decisions.ArmTreatment, SwarmID: "s1", TaskName: "t1",
		Accepted: true, Gen1Accepted: true, BucketID: "anthropic_opus", WTUConsumedEst: 0.4,
		FlashPrecheckCaught: true, WTUAvoidedEst: 0.6, FariScheduleSHA256: decisions.ExperimentScheduleSHA256(), CreatedAtNs: 5000,
	}); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	var burnPostResp struct {
		Tick decisions.QuotaBurnTick `json:"tick"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/quota/burn", map[string]any{
		"bucket_id": "anthropic_opus", "remaining_pct": 62.5, "total_delta_pct": -2.5, "total_delta_wtu_est": 1.2,
	}, &burnPostResp); code != http.StatusOK || burnPostResp.Tick.BucketID != "anthropic_opus" || burnPostResp.Tick.TotalDeltaWTUEst != 1.2 {
		t.Fatalf("POST quota burn code=%d resp=%+v", code, burnPostResp)
	}

	var routingResp struct {
		Summary decisions.RoutingEventSummary `json:"summary"`
		Events  []decisions.RoutingEvent      `json:"events"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/quota/routing?bucket_id=anthropic_opus&reason=verifier_tiering", nil, &routingResp); code != http.StatusOK ||
		routingResp.Summary.Total != 1 || len(routingResp.Events) != 1 {
		t.Fatalf("GET quota routing code=%d resp=%+v", code, routingResp)
	}
	var ovResp struct {
		Summary    decisions.QuotaOvershootSummary `json:"summary"`
		Overshoots []decisions.QuotaOvershoot      `json:"overshoots"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/quota/overshoots?origin=stale_quota_poll", nil, &ovResp); code != http.StatusOK ||
		ovResp.Summary.Total != 1 || len(ovResp.Overshoots) != 1 {
		t.Fatalf("GET quota overshoots code=%d resp=%+v", code, ovResp)
	}
	var cycResp struct {
		Cycles []decisions.QuotaCycleSummary `json:"cycles"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/quota/cycles?bucket_id=anthropic_opus", nil, &cycResp); code != http.StatusOK || len(cycResp.Cycles) != 1 {
		t.Fatalf("GET quota cycles code=%d resp=%+v", code, cycResp)
	}
	var burnResp struct {
		Ticks []decisions.QuotaBurnTick `json:"ticks"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/quota/burn?bucket_id=anthropic_opus", nil, &burnResp); code != http.StatusOK || len(burnResp.Ticks) != 1 {
		t.Fatalf("GET quota burn code=%d resp=%+v", code, burnResp)
	}
	var candResp struct {
		Candidates []decisions.FariCandidate `json:"candidates"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/fari/candidates?min_score=80", nil, &candResp); code != http.StatusOK ||
		len(candResp.Candidates) != 1 || candResp.Candidates[0].Score != 86 {
		t.Fatalf("GET fari candidates code=%d resp=%+v", code, candResp)
	}
	var detailResp struct {
		Stats              decisions.ExperimentStats `json:"stats"`
		FariScheduleSHA256 string                    `json:"fari_schedule_sha256"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments/exp-3p-verifier-tiering", nil, &detailResp); code != http.StatusOK ||
		detailResp.FariScheduleSHA256 != decisions.ExperimentScheduleSHA256() ||
		detailResp.Stats.Treatment.WTUValidN != 1 || detailResp.Stats.Treatment.FlashPrecheckCaught != 1 {
		t.Fatalf("GET experiment detail WTU stats code=%d resp=%+v", code, detailResp)
	}
}
