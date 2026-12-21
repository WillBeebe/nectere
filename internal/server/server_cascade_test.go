package server

import (
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func testModelEnum(code string) string { return "MODEL_" + code }

func TestServer_HandleModelsEnrichedWithAndWithoutSwarms(t *testing.T) {
	pickerPath := filepath.Join(t.TempDir(), "picker.json")
	payload := fmt.Sprintf(`{"generated_at":%d,"pools":{"Gemini Pro (High)":{"name":"Gemini Pro (High)","enum_short":"GEMINI_PRO_HIGH","bucket":"healthy","reroll_mode":"healthy","recipe_used":"pro-pool"},"Claude Opus (High)":{"name":"Claude Opus (High)","enum_short":"CLAUDE_OPUS_HIGH","bucket":"degraded","reroll_mode":"fast","is_3p":true,"recipe_used":"opus-pool"}}}`, time.Now().UTC().Unix())
	mustWriteTestFile(t, pickerPath, []byte(payload))
	t.Setenv(swarm.EnvCongestionPickerPath, pickerPath)

	future := time.Now().Add(6 * time.Hour).UTC().Format(time.RFC3339)
	catalog := []lsclient.ModelInfo{
		{Label: "Gemini Pro (High)", ModelEnum: testModelEnum("GEMINI_PRO_HIGH"), QuotaKnown: true, QuotaPct: 82.5, ResetTime: future, IsDefault: true, AliasHints: []string{"pro-high"}, BucketID: "google-pro", QuotaUnit: "calls"},
		{Label: "Claude Opus (High)", ModelEnum: testModelEnum("CLAUDE_OPUS_HIGH"), QuotaKnown: true, QuotaPct: 1.5, ResetTime: future, AliasHints: []string{"opus-high"}, BucketID: "anthropic-3p", QuotaUnit: "WTU"},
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
		pro := byEnum[testModelEnum("GEMINI_PRO_HIGH")]
		if pro == nil || pro["label"] != "Gemini Pro (High)" || pro["quota_pct"] != 82.5 || pro["quota_known"] != true || pro["is_default"] != true {
			t.Fatalf("GEMINI_PRO_HIGH fields mismatch: %+v", pro)
		}
		if bid, _ := pro["bucket_id"].(string); bid == "" || pro["unit"] != "calls" || pro["serving_pool"] != "pro-pool" || pro["congestion_bucket"] != "healthy" {
			t.Fatalf("GEMINI_PRO_HIGH enriched fields mismatch: %+v", pro)
		}
		opus := byEnum[testModelEnum("CLAUDE_OPUS_HIGH")]
		if opus == nil || opus["label"] != "Claude Opus (High)" || opus["quota_pct"] != 1.5 || opus["quota_known"] != true {
			t.Fatalf("CLAUDE_OPUS_HIGH fields mismatch: %+v", opus)
		}
		if opus["bucket_id"] == "" || opus["unit"] != "WTU" || opus["frozen"] != true || opus["verifier_reserve_active"] != true ||
			opus["serving_pool"] != "opus-pool" || opus["congestion_bucket"] != "degraded" {
			t.Fatalf("CLAUDE_OPUS_HIGH enriched/congestion fields mismatch: %+v", opus)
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
