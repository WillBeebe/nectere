package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/latent"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestTelemetryJevLatent_AuthProbeAndTaintEndpoints(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "latent-tok"
		c.DataDir = t.TempDir()
	})

	// 1. Auth required on GET/POST latent endpoints.
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/api/telemetry/jev/latent/probe"},
		{http.MethodPost, "/api/telemetry/jev/latent/probe"},
		{http.MethodGet, "/api/telemetry/jev/latent/taint"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, bytes.NewReader([]byte(`{}`)))
		rec := httptest.NewRecorder()
		h.Srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauth %s %s: want 401, got %d", tc.method, tc.path, rec.Code)
		}
	}

	// 2. Default mode is shadow; high defect_risk defers escalate_witness with Shadow=true.
	var adv latent.ProbeAdvisory
	code := h.recJSON(t, http.MethodPost, "/api/telemetry/jev/latent/probe", map[string]any{
		"swarm_id":      "swm-1",
		"member_name":   "w1",
		"ctx_fill":      0.7,
		"calls_elapsed": 6,
		"sample_count":  40,
		"scores":        map[string]float64{"uncertainty": 0.4, "stall": 0.2, "defect_risk": 0.9},
	}, &adv)
	if code != http.StatusOK || adv.Action != "escalate_witness" || adv.Ruling != "defer" || !adv.Shadow {
		t.Fatalf("shadow POST: code=%d adv=%+v", code, adv)
	}

	// 3. Switch to advisory mode and install a verified ridge probe model, then score hidden vector.
	xs := make([][]float64, 24)
	ys := make([][3]float64, 24)
	for i := range xs {
		v := 0.1
		if i%2 == 0 {
			v = 0.9
		}
		xs[i] = []float64{v, 1 - v, v * 0.5, 0.25}
		ys[i] = [3]float64{v, 0.1, v}
	}
	model, err := latent.FitRidge(xs, ys, 0.1, latent.ProbeMeta{ModelFingerprint: "qwen3-32b-mlx", LayerIndex: 20})
	if err != nil {
		t.Fatalf("FitRidge: %v", err)
	}
	var cfgSnap latent.ProbeStoreSnapshot
	code = h.recJSON(t, http.MethodPost, "/api/telemetry/jev/latent/probe", map[string]any{
		"config": map[string]any{"mode": "advisory", "min_samples": 12},
		"model":  model,
	}, &cfgSnap)
	if code != http.StatusOK || cfgSnap.Config.Mode != "advisory" || cfgSnap.WeightsSHA256 != model.WeightsSHA256 {
		t.Fatalf("config+model POST: code=%d snap=%+v", code, cfgSnap)
	}

	var advHidden latent.ProbeAdvisory
	code = h.recJSON(t, http.MethodPost, "/api/telemetry/jev/latent/probe", map[string]any{
		"swarm_id":      "swm-1",
		"member_name":   "w1",
		"ctx_fill":      0.8,
		"calls_elapsed": 8,
		"hidden":        []float64{0.95, 0.05, 0.48, 0.25},
	}, &advHidden)
	if code != http.StatusOK || advHidden.Ruling != "grant" || advHidden.Shadow || advHidden.Action == "" {
		t.Fatalf("advisory hidden POST: code=%d adv=%+v", code, advHidden)
	}

	// 4. Tampered probe model fails closed with 400.
	badRaw, _ := json.Marshal(model)
	var badModel latent.ProbeModel
	_ = json.Unmarshal(badRaw, &badModel)
	badModel.Weights[0][0] += 1.0
	if rec := h.doRec(http.MethodPost, "/api/telemetry/jev/latent/probe", map[string]any{"model": badModel}); rec.Code != http.StatusBadRequest {
		t.Fatalf("tampered model: want 400, got %d", rec.Code)
	}

	// 5. GET probe snapshot reports 2 recorded advisories and GET taint returns codified roadmap.
	var snap latent.ProbeStoreSnapshot
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev/latent/probe?swarm_id=swm-1&limit=10", nil, &snap); code != http.StatusOK || snap.TotalRecorded != 2 || len(snap.Recent) != 2 {
		t.Fatalf("GET probe snapshot: code=%d snap=%+v", code, snap)
	}
	var taintSnap swarm.LatentSwarmSnapshot
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev/latent/taint", nil, &taintSnap); code != http.StatusOK || taintSnap.ActiveRung != 2 || len(taintSnap.Roadmap) != 10 {
		t.Fatalf("GET taint snapshot: code=%d snap=%+v", code, taintSnap)
	}
}
