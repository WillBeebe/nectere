package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	guidepolicy "github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/policyopt"
)

func TestPolicyOptimizerAndEventsAPI(t *testing.T) {
	prevTaper := modeltaper.Active()
	prevGuide := modelguide.Active()
	t.Cleanup(func() {
		modeltaper.SetActive(prevTaper)
		modelguide.SetActive(prevGuide)
	})

	dataDir := t.TempDir()
	store, err := codevents.OpenStore(dataDir, nil)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	sink := codevents.NewSink(store, 64)
	t.Cleanup(sink.Close)

	taperPath := filepath.Join(dataDir, "model-tapers", "bundle.json")
	guidePath := filepath.Join(dataDir, "model-guides", "bundle.json")
	opt := policyopt.New(policyopt.Config{
		DataDir:          dataDir,
		SwarmsDir:        filepath.Join(dataDir, "swarms"),
		TaperOverlayPath: taperPath,
		GuideOverlayPath: guidePath,
		Events:           store,
		AutoApply:        false,
		ActivateLive:     false,
	})

	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "policy-opt-tok"
		c.DataDir = dataDir
		c.Events = store
		c.EventSink = sink
		c.Optimizer = opt
	})

	routes := [][2]string{
		{http.MethodGet, "/api/telemetry/events"},
		{http.MethodGet, "/api/telemetry/events/verify"},
		{http.MethodGet, "/api/telemetry/optimizer/status"},
		{http.MethodPost, "/api/telemetry/optimizer/run"},
		{http.MethodGet, "/api/telemetry/tapers/history"},
		{http.MethodPost, "/api/telemetry/tapers/rollback"},
		{http.MethodGet, "/api/telemetry/guides/history"},
		{http.MethodPost, "/api/telemetry/guides/rollback"},
	}
	for _, rt := range routes {
		req := httptest.NewRequest(rt[0], rt[1], bytes.NewReader([]byte(`{}`)))
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauth %s %s = %d, want 401", rt[0], rt[1], rec.Code)
		}
	}

	if rec := h.doRec(http.MethodGet, "/api/telemetry/events?since_ms=-1", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("negative since_ms = %d, want 400", rec.Code)
	}
	if rec := h.doRec(http.MethodGet, "/api/telemetry/events?limit=nope", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid limit = %d, want 400", rec.Code)
	}

	if _, err := store.Append(codevents.Record{
		Component:    "swarm",
		Kind:         "observation",
		Action:       "taper_trial_settled",
		Outcome:      "win",
		CodifyTarget: codevents.TargetModelTaper,
		Attrs:        map[string]string{"pair": "pro-max->flash"},
		Metrics:      map[string]int64{"saved_pct": 18},
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}

	var listResp struct {
		Events []codevents.Envelope `json:"events"`
		Count  int                  `json:"count"`
		Author string               `json:"author"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/events", nil, &listResp); code != http.StatusOK {
		t.Fatalf("GET events = %d", code)
	}
	if listResp.Count != 1 || len(listResp.Events) != 1 || listResp.Author == "" {
		t.Fatalf("unexpected events list: %+v", listResp)
	}

	rec := h.doRec(http.MethodGet, "/api/telemetry/events?format=fari", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET events?format=fari = %d", rec.Code)
	}
	fariBody := rec.Body.String()
	if !strings.HasPrefix(fariBody, "fari 2\n") || !strings.Contains(fariBody, "taper_trial_settled") {
		t.Fatalf("unexpected fari export:\n%s", fariBody)
	}

	var verifyResp struct {
		Verified bool   `json:"verified"`
		Count    int    `json:"count"`
		Author   string `json:"author"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/events/verify", nil, &verifyResp); code != http.StatusOK {
		t.Fatalf("GET events/verify = %d", code)
	}
	if !verifyResp.Verified || verifyResp.Count != 1 || verifyResp.Author == "" {
		t.Fatalf("unexpected verify response: %+v", verifyResp)
	}

	var statusResp struct {
		Enabled bool             `json:"enabled"`
		Status  policyopt.Status `json:"status"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/optimizer/status", nil, &statusResp); code != http.StatusOK {
		t.Fatalf("GET optimizer/status = %d", code)
	}
	if !statusResp.Enabled || statusResp.Status.TaperOverlayPath != taperPath || statusResp.Status.GuideOverlayPath != guidePath {
		t.Fatalf("unexpected optimizer status: %+v", statusResp)
	}

	var runResp struct {
		Result policyopt.RunResult `json:"result"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/optimizer/run", map[string]any{"reason": "api_test"}, &runResp); code != http.StatusOK {
		t.Fatalf("POST optimizer/run = %d", code)
	}

	var taperBundle taperpolicy.Bundle
	if err := json.Unmarshal(modeltaper.Builtin(), &taperBundle); err != nil {
		t.Fatalf("unmarshal builtin taper: %v", err)
	}
	if _, _, err := modeltaper.ApplyOverlay(taperPath, taperBundle, []string{"opus"}, "test", "seed"); err != nil {
		t.Fatalf("ApplyOverlay taper: %v", err)
	}
	var taperHist struct {
		Verified bool                       `json:"verified"`
		Count    int                        `json:"count"`
		Entries  []modeltaper.SnapshotEntry `json:"entries"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/tapers/history", nil, &taperHist); code != http.StatusOK {
		t.Fatalf("GET tapers/history = %d", code)
	}
	if !taperHist.Verified || taperHist.Count != 1 {
		t.Fatalf("unexpected taper history: %+v", taperHist)
	}
	var taperRB struct {
		Entry modeltaper.SnapshotEntry `json:"entry"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/tapers/rollback", map[string]any{"actor": "test", "reason": "revert"}, &taperRB); code != http.StatusOK {
		t.Fatalf("POST tapers/rollback = %d", code)
	}
	if taperRB.Entry.Kind != "rollback" {
		t.Fatalf("expected rollback entry, got %+v", taperRB.Entry)
	}

	var guideBundle guidepolicy.Bundle
	if err := json.Unmarshal(modelguide.Builtin(), &guideBundle); err != nil {
		t.Fatalf("unmarshal builtin guide: %v", err)
	}
	if _, _, err := modelguide.ApplyOverlay(guidePath, guideBundle, []string{"opus"}, "test", "seed"); err != nil {
		t.Fatalf("ApplyOverlay guide: %v", err)
	}
	var guideHist struct {
		Verified bool                       `json:"verified"`
		Count    int                        `json:"count"`
		Entries  []modelguide.SnapshotEntry `json:"entries"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/guides/history", nil, &guideHist); code != http.StatusOK {
		t.Fatalf("GET guides/history = %d", code)
	}
	if !guideHist.Verified || guideHist.Count != 1 {
		t.Fatalf("unexpected guide history: %+v", guideHist)
	}
	var guideRB struct {
		Entry modelguide.SnapshotEntry `json:"entry"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/guides/rollback", map[string]any{"actor": "test", "reason": "revert"}, &guideRB); code != http.StatusOK {
		t.Fatalf("POST guides/rollback = %d", code)
	}
	if guideRB.Entry.Kind != "rollback" {
		t.Fatalf("expected guide rollback entry, got %+v", guideRB.Entry)
	}
}
