package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type cascadeModelsStubLS struct {
	stubLS
	models []lsclient.ModelInfo
	err    error
}

func (c *cascadeModelsStubLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	if c.err != nil {
		return nil, c.err
	}
	return append([]lsclient.ModelInfo(nil), c.models...), nil
}

func TestServer_HandleModelsEnrichedWithAndWithoutSwarms(t *testing.T) {
	dir := t.TempDir()
	pickerPath := filepath.Join(dir, "picker.json")
	payload := fmt.Sprintf(`{
		"generated_at": %d,
		"pools": {
			"Gemini 4 Hydrogen (High)": {
				"name": "Gemini 4 Hydrogen (High)",
				"enum_short": "MODEL_TEST_HYDROGEN_HIGH",
				"bucket": "healthy",
				"reroll_mode": "healthy",
				"recipe_used": "hydrogen-pool"
			},
			"Claude Opus 5.5 (High)": {
				"name": "Claude Opus 5.5 (High)",
				"enum_short": "MODEL_TEST_OPUS_HIGH",
				"bucket": "degraded",
				"reroll_mode": "fast",
				"is_3p": true,
				"recipe_used": "opus-pool"
			}
		}
	}`, time.Now().UTC().Unix())
	if err := os.WriteFile(pickerPath, []byte(payload), 0o600); err != nil {
		t.Fatalf("WriteFile picker: %v", err)
	}
	t.Setenv(swarm.EnvCongestionPickerPath, pickerPath)

	future := time.Now().Add(6 * time.Hour).UTC().Format(time.RFC3339)
	catalog := []lsclient.ModelInfo{
		{
			Label:         "Gemini 4 Hydrogen (High)",
			ModelEnum:     "MODEL_TEST_HYDROGEN_HIGH",
			BucketID:      "bucket-hydrogen",
			QuotaUnit:     "calls",
			QuotaCapacity: 20000,
			Disabled:      false,
			QuotaKnown:    true,
			QuotaPct:      82.5,
			ResetTime:     future,
			IsDefault:     true,
			AliasHints:    []string{"hydrogen-high"},
		},
		{
			Label:         "Claude Opus 5.5 (High)",
			ModelEnum:     "MODEL_TEST_OPUS_HIGH",
			BucketID:      "bucket-anthropic-wtu",
			QuotaUnit:     "WTU",
			QuotaCapacity: 100000000,
			Disabled:      false,
			QuotaKnown:    true,
			QuotaPct:      1.5,
			ResetTime:     future,
			AliasHints:    []string{"opus-high"},
		},
	}

	assertEnrichedResponse := func(t *testing.T, ts *httptest.Server, token string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/models", nil)
		req.Header.Set("X-Sidecar-Token", token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET /api/models: %v", err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /api/models status=%d body=%s", resp.StatusCode, string(body))
		}

		var parsed struct {
			Models []map[string]any `json:"models"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			t.Fatalf("json.Unmarshal: %v body=%s", err, string(body))
		}
		if len(parsed.Models) != 2 {
			t.Fatalf("expected 2 models, got %d: %s", len(parsed.Models), string(body))
		}

		byEnum := make(map[string]map[string]any, len(parsed.Models))
		for _, m := range parsed.Models {
			enum, _ := m["model_enum"].(string)
			byEnum[enum] = m
		}

		hyd := byEnum["MODEL_TEST_HYDROGEN_HIGH"]
		if hyd == nil {
			t.Fatalf("missing MODEL_TEST_HYDROGEN_HIGH in response: %s", string(body))
		}
		if hyd["label"] != "Gemini 4 Hydrogen (High)" || hyd["quota_pct"] != 82.5 || hyd["quota_known"] != true || hyd["is_default"] != true {
			t.Fatalf("MODEL_TEST_HYDROGEN_HIGH lsclient.ModelInfo fields not preserved: %+v", hyd)
		}
		if bid, _ := hyd["bucket_id"].(string); bid != "bucket-hydrogen" {
			t.Fatalf("MODEL_TEST_HYDROGEN_HIGH expected bucket-hydrogen, got %+v", hyd)
		}
		if hyd["unit"] != "calls" || hyd["serving_pool"] != "hydrogen-pool" || hyd["congestion_bucket"] != "healthy" {
			t.Fatalf("MODEL_TEST_HYDROGEN_HIGH enriched fields mismatch: %+v", hyd)
		}

		opus := byEnum["MODEL_TEST_OPUS_HIGH"]
		if opus == nil {
			t.Fatalf("missing MODEL_TEST_OPUS_HIGH in response: %s", string(body))
		}
		if opus["label"] != "Claude Opus 5.5 (High)" || opus["quota_pct"] != 1.5 || opus["quota_known"] != true {
			t.Fatalf("MODEL_TEST_OPUS_HIGH lsclient.ModelInfo fields not preserved: %+v", opus)
		}
		if opus["bucket_id"] != "bucket-anthropic-wtu" || opus["unit"] != "WTU" {
			t.Fatalf("MODEL_TEST_OPUS_HIGH expected resolved WTU bucket_id/unit: %+v", opus)
		}
		if opus["frozen"] != true || opus["verifier_reserve_active"] != true {
			t.Fatalf("MODEL_TEST_OPUS_HIGH expected frozen=true and verifier_reserve_active=true at 1.5%%: %+v", opus)
		}
		if opus["serving_pool"] != "opus-pool" || opus["congestion_bucket"] != "degraded" {
			t.Fatalf("MODEL_TEST_OPUS_HIGH congestion fields mismatch: %+v", opus)
		}
	}

	t.Run("with_swarms_wired", func(t *testing.T) {
		ls := &cascadeModelsStubLS{models: catalog}
		swDir := t.TempDir()
		sm, err := swarm.NewManager(ls, swDir, swDir, nil)
		if err != nil {
			t.Fatalf("swarm.NewManager: %v", err)
		}
		defer sm.Close()

		srv := New(Config{
			PluginRoot: t.TempDir(),
			DataDir:    swDir,
			Token:      "tok-sw",
			LS:         ls,
			Swarms:     sm,
		})
		ts := httptest.NewServer(srv.Handler())
		defer ts.Close()
		assertEnrichedResponse(t, ts, "tok-sw")
	})

	t.Run("with_swarms_nil", func(t *testing.T) {
		ls := &cascadeModelsStubLS{models: catalog}
		srv := New(Config{
			PluginRoot: t.TempDir(),
			DataDir:    t.TempDir(),
			Token:      "tok-nil",
			LS:         ls,
			Swarms:     nil,
		})
		ts := httptest.NewServer(srv.Handler())
		defer ts.Close()
		assertEnrichedResponse(t, ts, "tok-nil")
	})

	t.Run("error_status_codes_preserved", func(t *testing.T) {
		// 503 when LS == nil
		srvNoLS := New(Config{
			PluginRoot: t.TempDir(),
			DataDir:    t.TempDir(),
			Token:      "tok-err",
			LS:         nil,
		})
		tsNoLS := httptest.NewServer(srvNoLS.Handler())
		defer tsNoLS.Close()
		req, _ := http.NewRequest(http.MethodGet, tsNoLS.URL+"/api/models", nil)
		req.Header.Set("X-Sidecar-Token", "tok-err")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 when LS == nil, got %d", resp.StatusCode)
		}

		// 502 on GetModels error with Swarms nil
		errLS := &cascadeModelsStubLS{err: errors.New("rpc unavailable")}
		srvErr := New(Config{
			PluginRoot: t.TempDir(),
			DataDir:    t.TempDir(),
			Token:      "tok-err",
			LS:         errLS,
		})
		tsErr := httptest.NewServer(srvErr.Handler())
		defer tsErr.Close()
		req, _ = http.NewRequest(http.MethodGet, tsErr.URL+"/api/models", nil)
		req.Header.Set("X-Sidecar-Token", "tok-err")
		resp, err = http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("expected 502 when GetModels fails (Swarms nil), got %d", resp.StatusCode)
		}

		// 502 on GetModels error with Swarms wired
		swDir := t.TempDir()
		sm, err := swarm.NewManager(errLS, swDir, swDir, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer sm.Close()
		srvSwErr := New(Config{
			PluginRoot: t.TempDir(),
			DataDir:    swDir,
			Token:      "tok-err",
			LS:         errLS,
			Swarms:     sm,
		})
		tsSwErr := httptest.NewServer(srvSwErr.Handler())
		defer tsSwErr.Close()
		req, _ = http.NewRequest(http.MethodGet, tsSwErr.URL+"/api/models", nil)
		req.Header.Set("X-Sidecar-Token", "tok-err")
		resp, err = http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("expected 502 when GetModels fails (Swarms wired), got %d", resp.StatusCode)
		}
	})
}
