package server

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

type noopShadowTransport struct{}

func (noopShadowTransport) Name() string { return "noop" }
func (noopShadowTransport) CreateDecision(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	return decisions.CreateDecisionResponse{}, nil
}

func attachTestJevRunner(t *testing.T, h *serverTestHarness) *decisions.ShadowRunner {
	t.Helper()
	cfg := decisions.DefaultConfig(h.DataDir)
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = noopShadowTransport{}
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	t.Cleanup(func() { _ = runner.Close() })
	h.Swarms.SetJevRunner(runner)
	h.Srv.SetJev(runner)
	return runner
}

func TestScheduledWakesAndBanditAPI_AuthEmptyNoCreateAndValidation(t *testing.T) {
	dataDir := t.TempDir()
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "wake-api-tok"
		c.DataDir = dataDir
	})

	// 1. Auth required on all 6 new routes.
	routes := [][2]string{
		{http.MethodGet, "/api/swarms/swm-1/schedules"},
		{http.MethodPost, "/api/swarms/swm-1/schedules"},
		{http.MethodDelete, "/api/swarms/swm-1/schedules/sched-1"},
		{http.MethodPost, "/api/swarms/swm-1/schedules/sched-1/fire"},
		{http.MethodGet, "/api/telemetry/experiments/bandit"},
		{http.MethodPost, "/api/telemetry/experiments/bandit/retrain"},
	}
	for _, rt := range routes {
		req := httptest.NewRequest(rt[0], rt[1], bytes.NewReader([]byte(`{}`)))
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauth %s %s got %d, want 401", rt[0], rt[1], rec.Code)
		}
	}

	// 2. Reads and 404 delete/fire must NOT create jev_shadow.db on disk.
	var listResp struct {
		Schedules []decisions.ScheduledWake `json:"schedules"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/swarms/swm-1/schedules", nil, &listResp); code != http.StatusOK || len(listResp.Schedules) != 0 {
		t.Fatalf("GET empty schedules code=%d resp=%+v", code, listResp)
	}
	var banditResp struct {
		Model     *decisions.BanditModel         `json:"model"`
		Snapshots []decisions.BanditSnapshotMeta `json:"snapshots"`
		Loaded    bool                           `json:"loaded"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments/bandit", nil, &banditResp); code != http.StatusOK || banditResp.Model != nil || len(banditResp.Snapshots) != 0 || banditResp.Loaded {
		t.Fatalf("GET empty bandit code=%d resp=%+v", code, banditResp)
	}
	if rec := h.doRec(http.MethodDelete, "/api/swarms/swm-1/schedules/missing", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("DELETE missing got %d, want 404", rec.Code)
	}
	if rec := h.doRec(http.MethodPost, "/api/swarms/swm-1/schedules/missing/fire", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("POST fire missing got %d, want 404", rec.Code)
	}
	if _, statErr := os.Stat(decisions.ResolveShadowDBPath(dataDir)); !os.IsNotExist(statErr) {
		t.Fatalf("read-only / 404 requests must not create jev_shadow.db, statErr=%v", statErr)
	}

	// 3. Strict JSON validation and invalid query parameters -> 400.
	badReqs := [][3]string{
		{http.MethodGet, "/api/swarms/swm-1/schedules?all=notabool", ""},
		{http.MethodGet, "/api/swarms/swm-1/schedules?enabled_only=nope", ""},
		{http.MethodGet, "/api/telemetry/experiments/bandit?limit=-5", ""},
		{http.MethodPost, "/api/swarms/swm-1/schedules", ``},
		{http.MethodPost, "/api/swarms/swm-1/schedules", `{"trigger_kind":"on_quota_reset","unknown_field":1}`},
		{http.MethodPost, "/api/swarms/swm-1/schedules", `{"trigger_kind":"on_quota_reset"}{}`},
		{http.MethodPost, "/api/swarms/swm-1/schedules", `{"trigger_kind":"bogus"}`},
		{http.MethodPost, "/api/swarms/swm-1/schedules", `{"trigger_kind":"cron","trigger_expr":"99 * * * *"}`},
		{http.MethodPost, "/api/swarms/swm-1/schedules/s1/fire", `{"extra":1}`},
		{http.MethodPost, "/api/telemetry/experiments/bandit/retrain", `{"reason":"ok","extra":1}`},
	}
	for i, tc := range badReqs {
		req := httptest.NewRequest(tc[0], tc[1], strings.NewReader(tc[2]))
		req.Header.Set("X-Sidecar-Token", "wake-api-tok")
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("bad case %d (%s %s) got %d, want 400 (body=%s)", i, tc[0], tc[1], rec.Code, rec.Body.String())
		}
	}

	// Oversized (>1 MiB) body -> 400.
	huge := `{"reason":"` + strings.Repeat("a", maxExperimentBodyBytes+32) + `"}`
	reqHuge := httptest.NewRequest(http.MethodPost, "/api/telemetry/experiments/bandit/retrain", strings.NewReader(huge))
	reqHuge.Header.Set("X-Sidecar-Token", "wake-api-tok")
	recHuge := httptest.NewRecorder()
	h.Handler.ServeHTTP(recHuge, reqHuge)
	if recHuge.Code != http.StatusBadRequest {
		t.Fatalf("oversized body got %d, want 400", recHuge.Code)
	}
}

func TestScheduledWakesAndBanditAPI_RunnerFirstCRUDFireAndRetrain(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "wake-live-tok"
	})
	runner := attachTestJevRunner(t, h)
	st := runner.Store()
	ctx := context.Background()

	// Seed experiment trials so retrain produces real learned weights.
	now := time.Now().UTC()
	for i := range 6 {
		for _, arm := range []string{decisions.ArmControl, decisions.ArmTreatment} {
			if err := st.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
				ExperimentID:    "exp-api-bandit",
				Arm:             arm,
				SwarmID:         "swm-live",
				TaskName:        "t-" + arm + "-" + string(rune('a'+i)),
				Role:            "worker",
				CostTier:        "standard",
				QuotaPctAtClaim: 60.0,
				Accepted:        arm == decisions.ArmTreatment,
				WTUConsumedEst:  100_000,
				DurationMs:      10_000,
				CreatedAtNs:     now.Add(time.Duration(i) * time.Second).UnixNano(),
			}); err != nil {
				t.Fatalf("RecordExperimentTrial: %v", err)
			}
		}
	}

	// 1. Create scheduled wake -> 201 Created.
	var createResp struct {
		Schedule decisions.ScheduledWake `json:"schedule"`
	}
	code := h.recJSON(t, http.MethodPost, "/api/swarms/swm-live/schedules", map[string]any{
		"schedule_id":         "sched-quota-eval",
		"trigger_kind":        "on_quota_reset",
		"bucket_id":           "*",
		"action_kind":         "evaluate_and_retrain",
		"member_name":         "coordinator",
		"apply_eval":          true,
		"min_fari_candidates": 4,
		"prompt":              "auto retrain",
	}, &createResp)
	if code != http.StatusCreated || createResp.Schedule.ScheduleID != "sched-quota-eval" ||
		createResp.Schedule.SwarmID != "swm-live" || !createResp.Schedule.Enabled ||
		createResp.Schedule.ActionKind != "evaluate_and_retrain" || createResp.Schedule.MinFariCandidates != 4 {
		t.Fatalf("POST create schedule code=%d resp=%+v", code, createResp)
	}

	// 2. List schedules (enabled only & ?all=true).
	var listResp struct {
		Schedules []decisions.ScheduledWake `json:"schedules"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/swarms/swm-live/schedules", nil, &listResp); code != http.StatusOK || len(listResp.Schedules) != 1 {
		t.Fatalf("GET schedules code=%d resp=%+v", code, listResp)
	}

	// 3. Cross-swarm isolation: swm-other cannot fire or delete swm-live's schedule.
	if rec := h.doRec(http.MethodPost, "/api/swarms/swm-other/schedules/sched-quota-eval/fire", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross-swarm fire got %d, want 404", rec.Code)
	}
	if rec := h.doRec(http.MethodDelete, "/api/swarms/swm-other/schedules/sched-quota-eval", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross-swarm delete got %d, want 404", rec.Code)
	}

	// 4. Fire schedule immediately -> executes evaluate_and_retrain & updates bandit model!
	var fireResp struct {
		Status string `json:"status"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/swm-live/schedules/sched-quota-eval/fire", map[string]any{}, &fireResp); code != http.StatusOK || !strings.Contains(fireResp.Status, "bandit_snap=1") {
		t.Fatalf("POST fire code=%d resp=%+v", code, fireResp)
	}

	// 5. GET /api/telemetry/experiments/bandit reflects snapshot #1 and loaded model.
	var banditGet struct {
		Model     *decisions.BanditModel         `json:"model"`
		Snapshot  *decisions.BanditSnapshotMeta  `json:"snapshot"`
		Snapshots []decisions.BanditSnapshotMeta `json:"snapshots"`
		Loaded    bool                           `json:"loaded"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments/bandit", nil, &banditGet); code != http.StatusOK ||
		!banditGet.Loaded || banditGet.Model == nil || banditGet.Model.TotalTrials != 12 ||
		len(banditGet.Snapshots) != 1 || len(banditGet.Model.WeightsSHA256) != 64 {
		t.Fatalf("GET bandit code=%d resp=%+v", code, banditGet)
	}

	// 6. POST /api/telemetry/experiments/bandit/retrain creates snapshot #2.
	var banditRetrain struct {
		Model    *decisions.BanditModel        `json:"model"`
		Snapshot *decisions.BanditSnapshotMeta `json:"snapshot"`
		Loaded   bool                          `json:"loaded"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/bandit/retrain", map[string]any{
		"reason": "api_manual_check",
	}, &banditRetrain); code != http.StatusOK || !banditRetrain.Loaded ||
		banditRetrain.Snapshot == nil || banditRetrain.Snapshot.SnapshotID != 2 ||
		banditRetrain.Snapshot.Reason != "api_manual_check" {
		t.Fatalf("POST bandit retrain code=%d resp=%+v", code, banditRetrain)
	}

	// ?limit=1 caps returned snapshots list.
	var banditLim struct {
		Snapshots []decisions.BanditSnapshotMeta `json:"snapshots"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments/bandit?limit=1", nil, &banditLim); code != http.StatusOK ||
		len(banditLim.Snapshots) != 1 || banditLim.Snapshots[0].SnapshotID != 2 {
		t.Fatalf("GET bandit limit=1 code=%d resp=%+v", code, banditLim)
	}

	// 7. Disable schedule, verify enabled_only hides it while ?all=true shows it, then delete it.
	if err := st.DisableScheduledWake(ctx, "sched-quota-eval"); err != nil {
		t.Fatalf("DisableScheduledWake: %v", err)
	}
	if code := h.recJSON(t, http.MethodGet, "/api/swarms/swm-live/schedules", nil, &listResp); code != http.StatusOK || len(listResp.Schedules) != 0 {
		t.Fatalf("GET enabled schedules after disable code=%d len=%d", code, len(listResp.Schedules))
	}
	if code := h.recJSON(t, http.MethodGet, "/api/swarms/swm-live/schedules?all=true", nil, &listResp); code != http.StatusOK || len(listResp.Schedules) != 1 {
		t.Fatalf("GET all schedules after disable code=%d len=%d", code, len(listResp.Schedules))
	}

	var delResp struct {
		Deleted bool `json:"deleted"`
	}
	if code := h.recJSON(t, http.MethodDelete, "/api/swarms/swm-live/schedules/sched-quota-eval", nil, &delResp); code != http.StatusOK || !delResp.Deleted {
		t.Fatalf("DELETE schedule code=%d resp=%+v", code, delResp)
	}
	if rec := h.doRec(http.MethodDelete, "/api/swarms/swm-live/schedules/sched-quota-eval", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("repeat DELETE got %d, want 404", rec.Code)
	}
}

func TestScheduledWakesAndBanditAPI_FallbackStorePath(t *testing.T) {
	dataDir := t.TempDir()
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "wake-fallback-tok"
		c.DataDir = dataDir
	})

	// Create schedule without an attached JevRunner -> opens DB lazily via resolveExperimentStore.
	var createResp struct {
		Schedule decisions.ScheduledWake `json:"schedule"`
	}
	code := h.recJSON(t, http.MethodPost, "/api/swarms/swm-fb/schedules", map[string]any{
		"schedule_id":  "sched-fb-1",
		"trigger_kind": "cron",
		"trigger_expr": "0 * * * *",
		"action_kind":  "wake_member",
	}, &createResp)
	if code != http.StatusCreated || createResp.Schedule.ScheduleID != "sched-fb-1" {
		t.Fatalf("fallback create code=%d resp=%+v", code, createResp)
	}

	var listResp struct {
		Schedules []decisions.ScheduledWake `json:"schedules"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/swarms/swm-fb/schedules", nil, &listResp); code != http.StatusOK || len(listResp.Schedules) != 1 {
		t.Fatalf("fallback list code=%d resp=%+v", code, listResp)
	}

	// Cross-swarm 404 and fire without attached runner -> 503.
	if rec := h.doRec(http.MethodPost, "/api/swarms/swm-other/schedules/sched-fb-1/fire", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("fallback cross-swarm fire got %d, want 404", rec.Code)
	}
	if rec := h.doRec(http.MethodPost, "/api/swarms/swm-fb/schedules/sched-fb-1/fire", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("fallback fire without runner got %d, want 503", rec.Code)
	}

	// Bandit retrain & get via fallback store return uniform keys including snapshots.
	var retrainResp struct {
		Model     *decisions.BanditModel         `json:"model"`
		Snapshot  *decisions.BanditSnapshotMeta  `json:"snapshot"`
		Snapshots []decisions.BanditSnapshotMeta `json:"snapshots"`
		Loaded    bool                           `json:"loaded"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/experiments/bandit/retrain", map[string]any{"reason": "fallback_test"}, &retrainResp); code != http.StatusOK ||
		!retrainResp.Loaded || retrainResp.Snapshot == nil || len(retrainResp.Snapshots) != 1 {
		t.Fatalf("fallback retrain code=%d resp=%+v", code, retrainResp)
	}
	var getResp struct {
		Model     *decisions.BanditModel         `json:"model"`
		Snapshot  *decisions.BanditSnapshotMeta  `json:"snapshot"`
		Snapshots []decisions.BanditSnapshotMeta `json:"snapshots"`
		Loaded    bool                           `json:"loaded"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/experiments/bandit", nil, &getResp); code != http.StatusOK ||
		!getResp.Loaded || getResp.Snapshot == nil || len(getResp.Snapshots) != 1 {
		t.Fatalf("fallback bandit get code=%d resp=%+v", code, getResp)
	}

	// Delete via fallback store.
	if rec := h.doRec(http.MethodDelete, "/api/swarms/swm-other/schedules/sched-fb-1", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("fallback cross-swarm delete got %d, want 404", rec.Code)
	}
	if rec := h.doRec(http.MethodDelete, "/api/swarms/swm-fb/schedules/sched-fb-1", nil); rec.Code != http.StatusOK {
		t.Fatalf("fallback delete got %d, want 200", rec.Code)
	}
}
