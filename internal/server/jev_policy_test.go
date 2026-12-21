package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestTelemetryJevPolicy_AuthMethodValidationAndLifecycle(t *testing.T) {
	t.Setenv(swarm.EnvTaperMode, swarm.TaperModeAB)
	t.Setenv(swarm.EnvTaperTreatmentPct, "50")
	t.Setenv(swarm.EnvTaperStartRoutingEnabled, "true")
	t.Setenv(swarm.EnvCompactMode, swarm.TaperModeShadow)

	dataDir := t.TempDir()
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "jev-policy-tok"
		c.DataDir = dataDir
	})
	if _, _, _, _, err := swarm.ApplyRuntimePolicyOverride(h.Swarms, dataDir); err != nil {
		t.Fatalf("ApplyRuntimePolicyOverride: %v", err)
	}

	// 1. Auth required on GET and POST.
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		req := httptest.NewRequest(method, "/api/telemetry/jev/policy", bytes.NewReader([]byte(`{"reset":true}`)))
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauth %s /api/telemetry/jev/policy got %d, want 401", method, rec.Code)
		}
	}

	// 2. Unsupported method returns 405.
	if rec := h.doRec(http.MethodDelete, "/api/telemetry/jev/policy", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE /api/telemetry/jev/policy got %d, want 405", rec.Code)
	}

	// 3. Initial GET reflects env baseline with no persisted override yet.
	var initial JevRuntimePolicyResponse
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev/policy", nil, &initial); code != http.StatusOK {
		t.Fatalf("GET /api/telemetry/jev/policy status=%d", code)
	}
	if initial.HasOverride || !initial.Persisted || !strings.HasSuffix(initial.PolicyPath, swarm.RuntimePolicyOverrideFileName) {
		t.Fatalf("unexpected initial metadata: %+v", initial)
	}
	if initial.Taper.Mode != swarm.TaperModeAB || initial.Taper.TreatmentPct != 50 || !initial.Taper.StartRoutingEnabled {
		t.Fatalf("unexpected initial taper policy: %+v", initial.Taper)
	}
	if !initial.Taper.CacheBreakEvenGate || !initial.Taper.SingleJumpOnCacheBust || !initial.Taper.CrossTierEscalation || initial.Taper.EscalationAllRoles {
		t.Fatalf("unexpected initial taper v2 defaults: %+v", initial.Taper)
	}
	// Verify raw GET JSON explicitly includes false booleans (such as escalation_all_roles=false).
	rawGet := h.doRec(http.MethodGet, "/api/telemetry/jev/policy", nil)
	if rawGet.Code != http.StatusOK {
		t.Fatalf("raw GET /api/telemetry/jev/policy status=%d", rawGet.Code)
	}
	for _, wantJSON := range []string{
		`"cache_break_even_gate":true`,
		`"single_jump_on_cache_bust":true`,
		`"cross_tier_escalation":true`,
		`"escalation_all_roles":false`,
	} {
		if !strings.Contains(rawGet.Body.String(), wantJSON) {
			t.Fatalf("GET /api/telemetry/jev/policy missing %s in body: %s", wantJSON, rawGet.Body.String())
		}
	}
	if initial.Compact.Mode != swarm.TaperModeShadow {
		t.Fatalf("unexpected initial compact policy: %+v", initial.Compact)
	}

	// 4. Validation rejects invalid payloads with 400.
	badBodies := []string{
		``,
		`{}`,
		`{"taper":{}}`,
		`{"tapper":{"mode":"active"}}`,
		`{"taper":{"mde":"active"}}`,
		`{"taper":{"mode":"invalid"}}`,
		`{"taper":{"treatment_pct":-1}}`,
		`{"taper":{"treatment_pct":101}}`,
		`{"taper":{"min_conf_thinking":0}}`,
		`{"compact":{"mode":"bad"}}`,
		`{"compact":{"experiment_id":"  "}}`,
		`{"taper":{"cache_break_even_gate":"false"}}`,
		`{"taper":{"single_jump_on_cache_bust":1}}`,
		`{"taper":{"cross_tier_escalation":"true"}}`,
		`{"taper":{"escalation_all_roles":0}}`,
		`{"reset":true}{"reset":true}`,
	}
	for i, raw := range badBodies {
		req := httptest.NewRequest(http.MethodPost, "/api/telemetry/jev/policy", bytes.NewBufferString(raw))
		req.Header.Set("X-Sidecar-Token", "jev-policy-tok")
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("bad body case %d (%s) got %d, want 400 (body=%s)", i, raw, rec.Code, rec.Body.String())
		}
	}

	// 5. Partial POST updates accumulate cleanly without dropping previous overrides.
	// Step 5a: switch taper.mode=active without treatment_pct -> auto sets 100.
	var step1 JevRuntimePolicyResponse
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/jev/policy", map[string]any{
		"taper": map[string]any{"mode": "active"},
	}, &step1); code != http.StatusOK {
		t.Fatalf("POST step1 status=%d", code)
	}
	if !step1.HasOverride || step1.Taper.Mode != swarm.TaperModeActive || step1.Taper.TreatmentPct != 100 || !step1.Taper.StartRoutingEnabled {
		t.Fatalf("unexpected step1 policy: %+v", step1)
	}
	if gotMgr := h.Swarms.DynamicModelPolicy(); gotMgr == nil || gotMgr.Mode != swarm.TaperModeActive || gotMgr.TreatmentPct != 100 {
		t.Fatalf("live Manager DynamicModelPolicy not updated: %+v", gotMgr)
	}

	// Step 5b: patch start_routing_enabled=false + taper v2 flags + compact.mode=ab in a separate POST.
	var step2 JevRuntimePolicyResponse
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/jev/policy", map[string]any{
		"taper": map[string]any{
			"start_routing_enabled":     false,
			"cache_break_even_gate":     false,
			"single_jump_on_cache_bust": false,
			"cross_tier_escalation":     false,
			"escalation_all_roles":      true,
		},
		"compact": map[string]any{"mode": "ab"},
	}, &step2); code != http.StatusOK {
		t.Fatalf("POST step2 status=%d", code)
	}
	if step2.Taper.Mode != swarm.TaperModeActive || step2.Taper.TreatmentPct != 100 || step2.Taper.StartRoutingEnabled {
		t.Fatalf("step2 dropped prior taper override or failed patch: %+v", step2.Taper)
	}
	if step2.Taper.CacheBreakEvenGate || step2.Taper.SingleJumpOnCacheBust || step2.Taper.CrossTierEscalation || !step2.Taper.EscalationAllRoles {
		t.Fatalf("step2 failed taper v2 flag patch: %+v", step2.Taper)
	}
	if step2.Compact.Mode != swarm.TaperModeAB || step2.Compact.TreatmentPct != 50 {
		t.Fatalf("step2 compact unexpected: %+v", step2.Compact)
	}
	if h.Swarms.ContextCompactPolicy().Mode != swarm.TaperModeAB || h.Swarms.ContextCompactPolicy().TreatmentPct != 50 {
		t.Fatalf("live Manager ContextCompactPolicy not updated: %+v", h.Swarms.ContextCompactPolicy())
	}

	// 6. Simulate daemon restart against the same DataDir while process env stays stale.
	restartedMgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("restarted NewManager: %v", err)
	}
	defer restartedMgr.Close()
	if _, _, _, _, err := swarm.ApplyRuntimePolicyOverride(restartedMgr, dataDir); err != nil {
		t.Fatalf("restarted ApplyRuntimePolicyOverride: %v", err)
	}
	hRestarted := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "jev-policy-tok-2"
		c.DataDir = dataDir
		c.Swarms = restartedMgr
	})
	var afterRestart JevRuntimePolicyResponse
	if code := hRestarted.recJSON(t, http.MethodGet, "/api/telemetry/jev/policy", nil, &afterRestart); code != http.StatusOK {
		t.Fatalf("restarted GET status=%d", code)
	}
	if !afterRestart.HasOverride || afterRestart.Taper.Mode != swarm.TaperModeActive ||
		afterRestart.Taper.TreatmentPct != 100 || afterRestart.Taper.StartRoutingEnabled ||
		afterRestart.Taper.CacheBreakEvenGate || afterRestart.Taper.SingleJumpOnCacheBust ||
		afterRestart.Taper.CrossTierEscalation || !afterRestart.Taper.EscalationAllRoles ||
		afterRestart.Compact.Mode != swarm.TaperModeAB || afterRestart.Compact.TreatmentPct != 50 {
		t.Fatalf("restarted daemon lost runtime override: %+v", afterRestart)
	}
	// Verify raw JSON on restart explicitly reports false booleans on Taper.
	rawRestart := hRestarted.doRec(http.MethodGet, "/api/telemetry/jev/policy", nil)
	if rawRestart.Code != http.StatusOK {
		t.Fatalf("restarted raw GET status=%d", rawRestart.Code)
	}
	for _, wantJSON := range []string{
		`"cache_break_even_gate":false`,
		`"single_jump_on_cache_bust":false`,
		`"cross_tier_escalation":false`,
		`"escalation_all_roles":true`,
	} {
		if !strings.Contains(rawRestart.Body.String(), wantJSON) {
			t.Fatalf("restarted GET JSON missing %s in body: %s", wantJSON, rawRestart.Body.String())
		}
	}
	if afterRestart.EnvTaper.Mode != swarm.TaperModeAB || afterRestart.EnvTaper.TreatmentPct != 50 {
		t.Fatalf("env baseline altered unexpectedly: %+v", afterRestart.EnvTaper)
	}

	// 7. Reset works even if override file on disk was corrupted, and reverts to env defaults.
	if err := os.WriteFile(filepath.Join(dataDir, swarm.RuntimePolicyOverrideFileName), []byte("{corrupt"), 0o600); err != nil {
		t.Fatalf("write corrupt override: %v", err)
	}
	var resetResp JevRuntimePolicyResponse
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/jev/policy", map[string]any{"reset": true}, &resetResp); code != http.StatusOK {
		t.Fatalf("POST reset status=%d", code)
	}
	if !resetResp.Reset || resetResp.HasOverride || resetResp.Taper.Mode != swarm.TaperModeAB || resetResp.Taper.TreatmentPct != 50 || !resetResp.Taper.StartRoutingEnabled ||
		!resetResp.Taper.CacheBreakEvenGate || !resetResp.Taper.SingleJumpOnCacheBust || !resetResp.Taper.CrossTierEscalation || resetResp.Taper.EscalationAllRoles {
		t.Fatalf("unexpected reset response: %+v", resetResp)
	}
	if _, err := os.Stat(swarm.RuntimePolicyOverridePath(dataDir)); !os.IsNotExist(err) {
		t.Fatalf("expected override file removed on reset, err=%v", err)
	}
}

func TestTelemetryJevPolicy_ApplyActiveSwarmsAndRace(t *testing.T) {
	dataDir := t.TempDir()
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "jev-active-tok"
		c.DataDir = dataDir
	})

	explicitSnap, err := h.Swarms.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		CoordinatorConvID: "conv-exp",
		Title:             "Explicit",
		GoalPurpose:       "Test explicit per-swarm dynamic model policy propagation",
		DynamicModelPolicy: &swarm.DynamicModelPolicy{
			Mode:                swarm.TaperModeAB,
			TreatmentPct:        50,
			StartRoutingEnabled: true,
		},
	})
	if err != nil {
		t.Fatalf("InitSwarm explicit: %v", err)
	}
	inheritedSnap, err := h.Swarms.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		CoordinatorConvID: "conv-inh",
		Title:             "Inherited",
		GoalPurpose:       "Test inherited dynamic model policy behavior",
	})
	if err != nil {
		t.Fatalf("InitSwarm inherited: %v", err)
	}

	var resp JevRuntimePolicyResponse
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/jev/policy", map[string]any{
		"apply_to_active_swarms": true,
		"taper": map[string]any{
			"mode":                      "active",
			"treatment_pct":             100,
			"start_routing_enabled":     false,
			"cache_break_even_gate":     false,
			"single_jump_on_cache_bust": false,
			"cross_tier_escalation":     false,
			"escalation_all_roles":      true,
		},
	}, &resp); code != http.StatusOK {
		t.Fatalf("POST apply_to_active_swarms status=%d", code)
	}
	if !resp.ApplyToActiveSwarms || resp.AppliedActiveSwarms != 1 || len(resp.UpdatedSwarmIDs) != 1 || resp.UpdatedSwarmIDs[0] != explicitSnap.SwarmID {
		t.Fatalf("unexpected active swarm propagation report: %+v", resp)
	}

	gotExp, _ := h.Swarms.GetSwarm(explicitSnap.SwarmID)
	if gotExp.DynamicModelPolicy == nil || gotExp.DynamicModelPolicy.Mode != swarm.TaperModeActive || gotExp.DynamicModelPolicy.StartRoutingEnabled ||
		gotExp.DynamicModelPolicy.CacheBreakEvenGate || gotExp.DynamicModelPolicy.SingleJumpOnCacheBust ||
		gotExp.DynamicModelPolicy.CrossTierEscalation || !gotExp.DynamicModelPolicy.EscalationAllRoles {
		t.Fatalf("explicit swarm not updated: %+v", gotExp.DynamicModelPolicy)
	}
	gotInh, _ := h.Swarms.GetSwarm(inheritedSnap.SwarmID)
	if gotInh.DynamicModelPolicy != nil {
		t.Fatalf("inherited swarm must remain nil, got: %+v", gotInh.DynamicModelPolicy)
	}

	// Concurrent GET/POST under -race.
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%2 == 0 {
				if r := h.doRec(http.MethodGet, "/api/telemetry/jev/policy", nil); r.Code != http.StatusOK {
					t.Errorf("concurrent GET status=%d: %s", r.Code, r.Body.String())
				}
				return
			}
			body, _ := json.Marshal(map[string]any{"taper": map[string]any{"allow_lite_tail": idx%4 == 1}})
			req := httptest.NewRequest(http.MethodPost, "/api/telemetry/jev/policy", bytes.NewReader(body))
			req.Header.Set("X-Sidecar-Token", "jev-active-tok")
			rec := httptest.NewRecorder()
			h.Handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("concurrent POST status=%d: %s", rec.Code, rec.Body.String())
			}
		}(i)
	}
	wg.Wait()
}

func TestTelemetryJevPolicy_UnavailableAndInMemoryFallback(t *testing.T) {
	// Neither Swarms nor DataDir configured -> POST 503.
	hEmpty := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "empty-tok"
		c.DataDir = ""
	})
	if rec := hEmpty.doRec(http.MethodPost, "/api/telemetry/jev/policy", map[string]any{"reset": true}); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("empty server POST status=%d, want 503", rec.Code)
	}

	// In-memory Swarms without Server DataDir still updates live Manager cleanly.
	memDir := t.TempDir()
	memMgr, err := swarm.NewManager(nil, memDir, memDir, nil)
	if err != nil {
		t.Fatalf("mem Swarm.NewManager: %v", err)
	}
	defer memMgr.Close()
	hMem := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "mem-tok"
		c.DataDir = ""
		c.Swarms = memMgr
	})
	var memResp JevRuntimePolicyResponse
	if code := hMem.recJSON(t, http.MethodPost, "/api/telemetry/jev/policy", map[string]any{
		"taper": map[string]any{"mode": "active"},
	}, &memResp); code != http.StatusOK {
		t.Fatalf("in-memory POST status=%d", code)
	}
	if memResp.Persisted || !memResp.HasOverride || memResp.Taper.Mode != swarm.TaperModeActive || hMem.Swarms.DynamicModelPolicy().Mode != swarm.TaperModeActive {
		t.Fatalf("unexpected in-memory response: %+v", memResp)
	}

	// Disk-only DataDir without Swarms also reads/persists cleanly.
	diskDir := t.TempDir()
	hDisk := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "disk-tok"
		c.DataDir = diskDir
	})
	var diskResp JevRuntimePolicyResponse
	if code := hDisk.recJSON(t, http.MethodPost, "/api/telemetry/jev/policy", map[string]any{
		"compact": map[string]any{"mode": "active"},
	}, &diskResp); code != http.StatusOK {
		t.Fatalf("disk-only POST status=%d", code)
	}
	if !diskResp.Persisted || !diskResp.HasOverride || diskResp.Compact.Mode != swarm.TaperModeActive || diskResp.Compact.TreatmentPct != 100 {
		t.Fatalf("unexpected disk-only response: %+v", diskResp)
	}

	// Taper experiment_id round-trips on wire JSON and rejects invalid values with 400.
	var expResp JevRuntimePolicyResponse
	if code := hDisk.recJSON(t, http.MethodPost, "/api/telemetry/jev/policy", map[string]any{
		"taper": map[string]any{"experiment_id": "  taper-wire-v2  "},
	}, &expResp); code != http.StatusOK {
		t.Fatalf("POST taper.experiment_id status=%d", code)
	}
	if expResp.Taper.ExperimentID != "taper-wire-v2" {
		t.Fatalf("Taper.ExperimentID = %q, want taper-wire-v2", expResp.Taper.ExperimentID)
	}
	rawExp := hDisk.doRec(http.MethodGet, "/api/telemetry/jev/policy", nil)
	if !strings.Contains(rawExp.Body.String(), `"experiment_id":"taper-wire-v2"`) {
		t.Fatalf("GET missing taper experiment_id in body: %s", rawExp.Body.String())
	}
	for _, bad := range []string{strings.Repeat("x", 129), "bad\nid"} {
		rec := hDisk.doRec(http.MethodPost, "/api/telemetry/jev/policy", map[string]any{
			"taper": map[string]any{"experiment_id": bad},
		})
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("invalid taper.experiment_id %q got %d, want 400", bad, rec.Code)
		}
	}
}
