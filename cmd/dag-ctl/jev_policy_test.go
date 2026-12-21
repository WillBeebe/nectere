package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func TestJevPolicyCLI_ShowSetResetAndValidation(t *testing.T) {
	var (
		gotMethods []string
		gotTokens  []string
		gotBodies  []map[string]any
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/telemetry/jev/policy" {
			http.NotFound(w, r)
			return
		}
		gotMethods = append(gotMethods, r.Method)
		gotTokens = append(gotTokens, r.Header.Get("X-Sidecar-Token"))

		raw, _ := io.ReadAll(r.Body)
		if len(bytes.TrimSpace(raw)) > 0 {
			var decoded map[string]any
			if err := json.Unmarshal(raw, &decoded); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			gotBodies = append(gotBodies, decoded)
		}

		switch r.Method {
		case http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"has_override": false,
				"persisted":    true,
				"policy_path":  "/tmp/nectere/jev_runtime_policy.json",
				"taper": map[string]any{
					"mode":                      "ab",
					"treatment_pct":             50,
					"start_routing_enabled":     true,
					"cache_break_even_gate":     true,
					"single_jump_on_cache_bust": true,
					"cross_tier_escalation":     true,
					"escalation_all_roles":      false,
				},
				"env_taper": map[string]any{
					"mode":                      "ab",
					"treatment_pct":             50,
					"start_routing_enabled":     true,
					"cache_break_even_gate":     true,
					"single_jump_on_cache_bust": true,
					"cross_tier_escalation":     true,
					"escalation_all_roles":      false,
				},
				"compact": map[string]any{
					"mode":          "shadow",
					"treatment_pct": 0,
					"experiment_id": "context-compact-v1",
				},
				"env_compact": map[string]any{
					"mode":          "shadow",
					"treatment_pct": 0,
					"experiment_id": "context-compact-v1",
				},
			})
		case http.MethodPost:
			last := gotBodies[len(gotBodies)-1]
			isReset, _ := last["reset"].(bool)
			mode := "active"
			pct := 100
			startRouting := false
			compactMode := "ab"
			if isReset {
				mode = "ab"
				pct = 50
				startRouting = true
				compactMode = "shadow"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"has_override":           !isReset,
				"reset":                  isReset,
				"persisted":              true,
				"policy_path":            "/tmp/nectere/jev_runtime_policy.json",
				"apply_to_active_swarms": true,
				"applied_active_swarms":  1,
				"updated_swarm_ids":      []string{"swm-1"},
				"override": map[string]any{
					"updated_by":     "dag-ctl",
					"updated_at_utc": "2026-12-16T07:45:00Z",
				},
				"taper": map[string]any{
					"mode":                      mode,
					"treatment_pct":             pct,
					"start_routing_enabled":     startRouting,
					"cache_break_even_gate":     isReset,
					"single_jump_on_cache_bust": isReset,
					"cross_tier_escalation":     isReset,
					"escalation_all_roles":      !isReset,
				},
				"env_taper": map[string]any{
					"mode":                      "ab",
					"treatment_pct":             50,
					"start_routing_enabled":     true,
					"cache_break_even_gate":     true,
					"single_jump_on_cache_bust": true,
					"cross_tier_escalation":     true,
					"escalation_all_roles":      false,
				},
				"compact": map[string]any{
					"mode":          compactMode,
					"treatment_pct": 50,
					"experiment_id": "context-compact-v1",
				},
				"env_compact": map[string]any{
					"mode":          "shadow",
					"treatment_pct": 0,
					"experiment_id": "context-compact-v1",
				},
			})
		}
	}))
	defer srv.Close()

	rt := runtimeForTestServer(t, srv, "tok-jev-policy")
	deps := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rt, nil },
		httpClient:  srv.Client(),
	}

	// 1. Default show (no extra sub-arg).
	var out bytes.Buffer
	if err := runJev([]string{"policy"}, &out, deps); err != nil {
		t.Fatalf("runJev policy: %v", err)
	}
	if !strings.Contains(out.String(), "mode=ab (50% treatment)") || !strings.Contains(out.String(), "start_routing=true") ||
		!strings.Contains(out.String(), "cache_break_even_gate=true") || !strings.Contains(out.String(), "single_jump_on_cache_bust=true") ||
		!strings.Contains(out.String(), "cross_tier_escalation=true") || !strings.Contains(out.String(), "escalation_all_roles=false") {
		t.Fatalf("unexpected rendered show output:\n%s", out.String())
	}

	// 2. Explicit show --json.
	out.Reset()
	if err := runJev([]string{"policy", "show", "--json"}, &out, deps); err != nil {
		t.Fatalf("runJev policy show --json: %v", err)
	}
	if !strings.Contains(out.String(), `"has_override": false`) {
		t.Fatalf("expected show --json output, got:\n%s", out.String())
	}

	// 3. set submits ONLY explicitly provided flags.
	out.Reset()
	if err := runJev([]string{
		"policy", "set",
		"--taper-mode", "active",
		"--treatment-pct", "100",
		"--start-routing=false",
		"--cache-break-even=false",
		"--single-jump-cache-bust=false",
		"--cross-tier-escalation=false",
		"--escalation-all-roles=true",
		"--compact-mode", "ab",
		"--compact-adaptive=false",
		"--apply-active",
	}, &out, deps); err != nil {
		t.Fatalf("runJev policy set: %v", err)
	}
	if !strings.Contains(out.String(), "override_active") || !strings.Contains(out.String(), "updated_explicit=1 (swm-1)") ||
		!strings.Contains(out.String(), "cache_break_even_gate=false (env=true)") ||
		!strings.Contains(out.String(), "single_jump_on_cache_bust=false (env=true)") ||
		!strings.Contains(out.String(), "cross_tier_escalation=false (env=true)") ||
		!strings.Contains(out.String(), "escalation_all_roles=true (env=false)") {
		t.Fatalf("unexpected rendered set output:\n%s", out.String())
	}
	if len(gotBodies) != 1 {
		t.Fatalf("expected 1 POST body after set, got %d", len(gotBodies))
	}
	taperReq, _ := gotBodies[0]["taper"].(map[string]any)
	compactReq, _ := gotBodies[0]["compact"].(map[string]any)
	if taperReq["mode"] != "active" || taperReq["treatment_pct"] != float64(100) || taperReq["start_routing_enabled"] != false ||
		taperReq["cache_break_even_gate"] != false || taperReq["single_jump_on_cache_bust"] != false ||
		taperReq["cross_tier_escalation"] != false || taperReq["escalation_all_roles"] != true {
		t.Fatalf("unexpected taper payload: %+v", taperReq)
	}
	if _, leaked := taperReq["allow_lite_tail"]; leaked {
		t.Fatalf("unset flag allow_lite_tail leaked into taper patch: %+v", taperReq)
	}
	if compactReq["mode"] != "ab" || compactReq["adaptive"] != false || gotBodies[0]["apply_to_active_swarms"] != true {
		t.Fatalf("unexpected compact/apply payload: %+v", gotBodies[0])
	}

	// 4. reset sends reset=true.
	out.Reset()
	if err := runJev([]string{"policy", "reset", "--apply-active", "--json"}, &out, deps); err != nil {
		t.Fatalf("runJev policy reset: %v", err)
	}
	if !strings.Contains(out.String(), `"reset": true`) {
		t.Fatalf("expected reset --json output, got:\n%s", out.String())
	}
	if gotBodies[1]["reset"] != true || gotBodies[1]["apply_to_active_swarms"] != true {
		t.Fatalf("unexpected reset payload: %+v", gotBodies[1])
	}

	if len(gotMethods) != 4 || gotMethods[0] != "GET" || gotMethods[1] != "GET" || gotMethods[2] != "POST" || gotMethods[3] != "POST" {
		t.Fatalf("unexpected HTTP methods: %v", gotMethods)
	}
	for _, tok := range gotTokens {
		if tok != "tok-jev-policy" {
			t.Fatalf("expected X-Sidecar-Token tok-jev-policy, got %q", tok)
		}
	}

	// 5. Validation & offline errors.
	badArgs := [][]string{
		{"policy", "bogus"},
		{"policy", "show", "extra"},
		{"policy", "reset", "extra"},
		{"policy", "set"},
		{"policy", "set", "--taper-mode", "turbo"},
		{"policy", "set", "--treatment-pct", "105"},
		{"policy", "set", "--compact-mode", "bad"},
		{"policy", "set", "--min-conf-thinking", "0"},
		{"policy", "set", "--min-model-calls", "0"},
		{"policy", "set", "--compact-experiment-id", "  "},
	}
	for _, args := range badArgs {
		out.Reset()
		if err := runJev(args, &out, deps); err == nil {
			t.Fatalf("expected error for runJev(%v)", args)
		}
	}

	offlineDeps := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return nil, errors.New("no runtime.json") },
	}
	out.Reset()
	if err := runJev([]string{"policy"}, &out, offlineDeps); err == nil || !strings.Contains(err.Error(), "dag-ctl daemon start") {
		t.Fatalf("expected offline actionable error, got %v", err)
	}
}

func TestJevPolicyCLI_TaperExperimentID(t *testing.T) {
	var gotTaper map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotTaper, _ = body["taper"].(map[string]any)
		expID, _ := gotTaper["experiment_id"].(string)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"has_override": true,
			"persisted":    true,
			"taper":        map[string]any{"mode": "ab", "treatment_pct": 50, "experiment_id": expID},
			"env_taper":    map[string]any{"mode": "ab", "treatment_pct": 50, "experiment_id": ""},
			"compact":      map[string]any{"mode": "shadow", "experiment_id": "context-compact-v1"},
			"env_compact":  map[string]any{"mode": "shadow", "experiment_id": "context-compact-v1"},
		})
	}))
	defer srv.Close()

	rt := runtimeForTestServer(t, srv, "tok-exp")
	deps := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rt, nil },
		httpClient:  srv.Client(),
	}

	var out bytes.Buffer
	if err := runJev([]string{"policy", "set", "--taper-experiment-id", "  taper-cli-v2  "}, &out, deps); err != nil {
		t.Fatalf("runJev set --taper-experiment-id: %v", err)
	}
	if gotTaper["experiment_id"] != "taper-cli-v2" {
		t.Fatalf("payload experiment_id = %v, want taper-cli-v2", gotTaper["experiment_id"])
	}
	if !strings.Contains(out.String(), "experiment_id=taper-cli-v2") {
		t.Fatalf("expected experiment_id=taper-cli-v2 in rendered output:\n%s", out.String())
	}

	out.Reset()
	if err := runJev([]string{"policy", "set", "--taper-experiment-id", ""}, &out, deps); err != nil {
		t.Fatalf("runJev clear --taper-experiment-id: %v", err)
	}
	if gotTaper["experiment_id"] != "" {
		t.Fatalf("payload experiment_id = %v, want empty string", gotTaper["experiment_id"])
	}
	taperSection := strings.Split(out.String(), "[ContextCompactPolicy")[0]
	if strings.Contains(taperSection, "experiment_id=") {
		t.Fatalf("empty taper experiment_id must be omitted from rendered output:\n%s", taperSection)
	}

	for _, bad := range []string{strings.Repeat("a", 129), "bad\nid", "bad\x00id"} {
		out.Reset()
		if err := runJev([]string{"policy", "set", "--taper-experiment-id", bad}, &out, deps); err == nil {
			t.Fatalf("expected error for --taper-experiment-id=%q", bad)
		}
	}
}
