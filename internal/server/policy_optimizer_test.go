package server

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	guidepolicy "github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/policyopt"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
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

func makeSignedOverlayBundleForServerTest(t *testing.T, version, keyID string, priv ed25519.PrivateKey, bias float64) overlay.Bundle {
	t.Helper()
	rw := rework.DefaultModelV2()
	rw.CalibrationBias = bias
	now := time.Now().UTC().Unix()
	b := overlay.Bundle{
		Payload: overlay.Payload{
			SchemaVersion: overlay.SchemaVersion,
			BundleVersion: version,
			Source:        overlay.SourceSignedLocalOverlay,
			KeyID:         keyID,
			CompatEnv:     startermemoria.DefaultCompatEnv(),
			CreatedAtUnix: now,
			ExpiresAtUnix: now + 86400,
			ReworkV2:      &rw,
		},
	}
	if err := overlay.SignBundle(&b, priv, keyID); err != nil {
		t.Fatalf("overlay.SignBundle: %v", err)
	}
	return b
}

func TestCogitoOverlayEndpointsAndRedaction(t *testing.T) {
	prevTaper := modeltaper.Active()
	prevOverlay := overlay.Active()
	t.Cleanup(func() {
		_, _ = overlay.Reload("", overlay.WithForceBuiltin(false))
		if prevTaper != nil {
			modeltaper.SetActive(prevTaper)
		}
		if prevOverlay != nil {
			overlay.SetActive(prevOverlay)
		}
	})

	dataDir := t.TempDir()
	taperPath := filepath.Join(dataDir, "model-tapers", "bundle.json")
	overlayPath := filepath.Join(dataDir, "cogitos", "bundle.json")
	t.Setenv("NECTERE_MODEL_TAPERS", taperPath)
	t.Setenv(overlay.EnvOverlayPath, overlayPath)

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	pubHex := hex.EncodeToString(pub)

	var taperBundle taperpolicy.Bundle
	if err := json.Unmarshal(modeltaper.Builtin(), &taperBundle); err != nil {
		t.Fatalf("unmarshal builtin taper: %v", err)
	}
	tp := taperBundle.Tapers["default"]
	tp.Params.ReworkV2Mode = taperpolicy.ModelModeShadow
	tp.Params.EvidenceCriticMode = taperpolicy.ModelModeActive
	tp.Params.CogitoTrustPubkeyHex = pubHex
	tp.Params.CogitoTrustKeyID = "srv-k1"
	taperBundle.Tapers["default"] = tp
	if _, taperCat, err := modeltaper.ApplyOverlay(taperPath, taperBundle, []string{"default"}, "test", "seed"); err != nil {
		t.Fatalf("ApplyOverlay taper: %v", err)
	} else {
		modeltaper.SetActive(taperCat)
	}

	b1 := makeSignedOverlayBundleForServerTest(t, "srv-v1", "srv-k1", priv, 0.25)
	b2 := makeSignedOverlayBundleForServerTest(t, "srv-v2", "srv-k1", priv, 0.55)
	anchorOpt := overlay.WithTrustedKeyHex("srv-k1", pubHex)
	if _, _, err := overlay.ApplyOverlay(overlayPath, b1, "op", "apply-v1", anchorOpt); err != nil {
		t.Fatalf("ApplyOverlay v1: %v", err)
	}
	if _, cat2, err := overlay.ApplyOverlay(overlayPath, b2, "op", "apply-v2", anchorOpt); err != nil {
		t.Fatalf("ApplyOverlay v2: %v", err)
	} else {
		overlay.SetActive(cat2)
	}

	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "cogito-tok"
		c.DataDir = dataDir
	})

	// Unauthenticated requests must fail with 401.
	for _, rt := range [][2]string{
		{http.MethodGet, "/api/cogito-overlay/status"},
		{http.MethodGet, "/api/cogito-overlay/history"},
		{http.MethodPost, "/api/cogito-overlay/reload"},
		{http.MethodPost, "/api/cogito-overlay/rollback"},
	} {
		req := httptest.NewRequest(rt[0], rt[1], bytes.NewReader([]byte(`{}`)))
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauth %s %s = %d, want 401", rt[0], rt[1], rec.Code)
		}
	}

	// Status & optimizer status expose redacted cogito_overlay with zero paths or raw pubkey.
	for _, ep := range []string{"/api/cogito-overlay/status", "/api/telemetry/optimizer/status"} {
		rec := h.doRec(http.MethodGet, ep, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s = %d body=%s", ep, rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, dataDir) || strings.Contains(body, pubHex) {
			t.Fatalf("%s leaked private path or pubkey hex: %s", ep, body)
		}
		var decoded struct {
			CogitoOverlay *CogitoOverlayView `json:"cogito_overlay"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
			t.Fatalf("decode %s: %v", ep, err)
		}
		if decoded.CogitoOverlay == nil || !decoded.CogitoOverlay.UsingOverlay || decoded.CogitoOverlay.BundleVersion != "srv-v2" {
			t.Fatalf("unexpected %s cogito_overlay: %+v", ep, decoded.CogitoOverlay)
		}
		if !decoded.CogitoOverlay.TrustKeyConfigured || !decoded.CogitoOverlay.ConfigValid || decoded.CogitoOverlay.ReworkV2Mode != "shadow" {
			t.Fatalf("unexpected config flags on %s: %+v", ep, decoded.CogitoOverlay)
		}
		if err := evidence.AuditPublicPayload(decoded.CogitoOverlay); err != nil {
			t.Fatalf("AuditPublicPayload failed on %s: %v", ep, err)
		}
	}

	// History endpoint returns verified chain with zero paths.
	var histResp struct {
		Verified bool                    `json:"verified"`
		Count    int                     `json:"count"`
		Entries  []overlay.SnapshotEntry `json:"entries"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/cogito-overlay/history", nil, &histResp); code != http.StatusOK {
		t.Fatalf("GET /api/cogito-overlay/history = %d", code)
	}
	if !histResp.Verified || histResp.Count != 2 {
		t.Fatalf("unexpected cogito history: %+v", histResp)
	}
	if err := evidence.AuditPublicPayload(histResp); err != nil {
		t.Fatalf("AuditPublicPayload failed on history: %v", err)
	}

	// Rollback endpoint reverts to seq 1 (srv-v1) atomically.
	var rbResp struct {
		Entry         overlay.SnapshotEntry `json:"entry"`
		CogitoOverlay *CogitoOverlayView    `json:"cogito_overlay"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/cogito-overlay/rollback", map[string]any{"seq": 1, "actor": "op", "reason": "revert_v2"}, &rbResp); code != http.StatusOK {
		t.Fatalf("POST /api/cogito-overlay/rollback = %d", code)
	}
	if rbResp.Entry.Kind != "rollback" || rbResp.CogitoOverlay == nil || rbResp.CogitoOverlay.BundleVersion != "srv-v1" {
		t.Fatalf("unexpected cogito rollback response: %+v", rbResp)
	}

	// Reload with force_builtin=true forces embedded public baseline; reload without reverts to overlay.
	var reloadResp struct {
		Reloaded      bool               `json:"reloaded"`
		CogitoOverlay *CogitoOverlayView `json:"cogito_overlay"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/cogito-overlay/reload", map[string]any{"force_builtin": true}, &reloadResp); code != http.StatusOK {
		t.Fatalf("POST reload force_builtin=true = %d", code)
	}
	if !reloadResp.Reloaded || reloadResp.CogitoOverlay == nil || reloadResp.CogitoOverlay.UsingOverlay || !reloadResp.CogitoOverlay.ForcedBuiltin {
		t.Fatalf("expected forced builtin status, got %+v", reloadResp)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/cogito-overlay/reload", map[string]any{"force_builtin": false}, &reloadResp); code != http.StatusOK {
		t.Fatalf("POST reload force_builtin=false = %d", code)
	}
	if !reloadResp.Reloaded || !reloadResp.CogitoOverlay.UsingOverlay || reloadResp.CogitoOverlay.ForcedBuiltin {
		t.Fatalf("expected restored overlay after force_builtin=false, got %+v", reloadResp)
	}

	// Invalid trust anchor fails closed on status and rejects rollback.
	t.Setenv(decisions.EnvCogitoTrustPubkey, "not-hex")
	var badStatus struct {
		CogitoOverlay *CogitoOverlayView `json:"cogito_overlay"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/cogito-overlay/status", nil, &badStatus); code != http.StatusOK {
		t.Fatalf("GET status with bad env = %d", code)
	}
	if badStatus.CogitoOverlay.ConfigValid || badStatus.CogitoOverlay.UsingOverlay {
		t.Fatalf("broken anchor must fail closed to builtin: %+v", badStatus.CogitoOverlay)
	}
	if rec := h.doRec(http.MethodPost, "/api/cogito-overlay/rollback", map[string]any{"seq": 1}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 rollback on broken anchor, got %d", rec.Code)
	}
}
