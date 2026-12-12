package server

import (
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
)

func testModelEnum(code string) string { return "MODEL_PLACEHOLDER_" + code }

func TestServer_HandleModelsEnrichedWithAndWithoutSwarms(t *testing.T) {
	pickerPath := filepath.Join(t.TempDir(), "picker.json")
	payload := fmt.Sprintf(`{"generated_at":%d,"pools":{"Gemini 4 Hydrogen (High)":{"name":"Gemini 4 Hydrogen (High)","enum_short":"M483","bucket":"healthy","reroll_mode":"healthy","recipe_used":"hydrogen-pool"},"Claude Opus 5.5 (High)":{"name":"Claude Opus 5.5 (High)","enum_short":"M370","bucket":"degraded","reroll_mode":"fast","is_3p":true,"recipe_used":"opus-pool"}}}`, time.Now().UTC().Unix())
	mustWriteTestFile(t, pickerPath, []byte(payload))
	t.Setenv(swarm.EnvCongestionPickerPath, pickerPath)

	future := time.Now().Add(6 * time.Hour).UTC().Format(time.RFC3339)
	catalog := []lsclient.ModelInfo{
		{Label: "Gemini 4 Hydrogen (High)", ModelEnum: testModelEnum("M483"), QuotaKnown: true, QuotaPct: 82.5, ResetTime: future, IsDefault: true, AliasHints: []string{"hydrogen-high"}},
		{Label: "Claude Opus 5.5 (High)", ModelEnum: testModelEnum("M370"), QuotaKnown: true, QuotaPct: 1.5, ResetTime: future, AliasHints: []string{"opus-high"}},
	}

	assertEnrichedResponse := func(t *testing.T, h *serverTestHarness) {
		t.Helper()
		ts := mustLiveServer(t, h.Handler)
		var parsed struct {
			Models []map[string]any `json:"models"`
		}
		if code := h.liveJSON(t, ts.URL, http.MethodGet, "/api/models", nil, &parsed); code != http.StatusOK || len(parsed.Models) != 2 {
			t.Fatalf("unexpected /api/models code=%d len=%d", code, len(parsed.Models))
		}
		byEnum := make(map[string]map[string]any, len(parsed.Models))
		for _, m := range parsed.Models {
			enum, _ := m["model_enum"].(string)
			byEnum[enum] = m
		}
		hyd := byEnum[testModelEnum("M483")]
		if hyd == nil || hyd["label"] != "Gemini 4 Hydrogen (High)" || hyd["quota_pct"] != 82.5 || hyd["quota_known"] != true || hyd["is_default"] != true {
			t.Fatalf("M483 fields mismatch: %+v", hyd)
		}
		if bid, _ := hyd["bucket_id"].(string); bid == "" || hyd["unit"] != "calls" || hyd["serving_pool"] != "hydrogen-pool" || hyd["congestion_bucket"] != "healthy" {
			t.Fatalf("M483 enriched fields mismatch: %+v", hyd)
		}
		opus := byEnum[testModelEnum("M370")]
		if opus == nil || opus["label"] != "Claude Opus 5.5 (High)" || opus["quota_pct"] != 1.5 || opus["quota_known"] != true {
			t.Fatalf("M370 fields mismatch: %+v", opus)
		}
		if opus["bucket_id"] == "" || opus["unit"] != "WTU" || opus["frozen"] != true || opus["verifier_reserve_active"] != true ||
			opus["serving_pool"] != "opus-pool" || opus["congestion_bucket"] != "degraded" {
			t.Fatalf("M370 enriched/congestion fields mismatch: %+v", opus)
		}
	}

	for _, tc := range []struct {
		name       string
		withSwarms bool
	}{
		{"with_swarms_wired", true},
		{"with_swarms_nil", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newServerTestHarness(t, tc.withSwarms, func(c *Config) { c.LS = &tkStubLS{models: catalog} })
			assertEnrichedResponse(t, h)
		})
	}

	t.Run("error_status_codes_preserved", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			ls         lsclient.API
			withSwarms bool
			wantCode   int
		}{
			{"503_ls_nil", nil, false, http.StatusServiceUnavailable},
			{"502_ls_err_nil_swarms", &tkStubLS{modelsErr: errors.New("rpc unavailable")}, false, http.StatusBadGateway},
			{"502_ls_err_with_swarms", &tkStubLS{modelsErr: errors.New("rpc unavailable")}, true, http.StatusBadGateway},
		} {
			h := newServerTestHarness(t, tc.withSwarms, func(c *Config) { c.LS = tc.ls })
			ts := mustLiveServer(t, h.Handler)
			if code, _, _ := h.doLive(t, ts.URL, http.MethodGet, "/api/models", nil); code != tc.wantCode {
				t.Fatalf("%s: expected %d, got %d", tc.name, tc.wantCode, code)
			}
		}
	})
}
